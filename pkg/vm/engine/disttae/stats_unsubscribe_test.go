// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/stretchr/testify/require"
)

func newUnsubscribeStats() *GlobalStats {
	gs := &GlobalStats{}
	gs.mu.statsInfoMap = make(statsByTable[*pb.StatsInfo])
	gs.mu.cond = sync.NewCond(&gs.mu)
	return gs
}

// Inspect presence separately because a completed lookup may cache nil.
func unsubscribeStatsEntry(gs *GlobalStats, key pb.StatsInfoKey) (*pb.StatsInfo, bool) {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	info, ok := gs.mu.statsInfoMap.lookup(key)
	return info, ok
}

func TestStatsUnsubscribeKeys(t *testing.T) {
	gs := newUnsubscribeStats()
	keys := []pb.StatsInfoKey{
		{TableID: 1},
		{TableID: 1, DatabaseID: 2},
		{TableID: 1, AccId: 3},
		{TableID: 1, DbName: "db"},
		{TableID: 1, TableName: "t"},
	}
	other := pb.StatsInfoKey{TableID: 2}
	require.NoError(t, gs.PatchStats(other, &PatchArgs{}))
	keep, ok := unsubscribeStatsEntry(gs, other)
	require.True(t, ok)
	require.NotNil(t, keep)
	for round := 0; round < 2; round++ {
		for i, k := range keys {
			n := float64(i + 1)
			require.NoError(t, gs.PatchStats(k, &PatchArgs{TableCnt: &n}))
		}
		missing := pb.StatsInfoKey{TableID: 1, TableName: "empty"}
		gs.mu.Lock()
		gs.mu.statsInfoMap.set(missing, nil)
		gs.mu.tableDefVersions = map[pb.StatsInfoKey]uint32{keys[0]: 7, keys[1]: 8, other: 9}
		gs.mu.Unlock()
		gs.RemoveTid(99)
		require.Equal(t, map[pb.StatsInfoKey]uint32{keys[0]: 7, keys[1]: 8, other: 9}, gs.mu.tableDefVersions)
		for i, k := range keys {
			info, ok := unsubscribeStatsEntry(gs, k)
			require.True(t, ok)
			require.NotNil(t, info)
			require.Equal(t, float64(i+1), info.TableCnt)
		}
		info, ok := unsubscribeStatsEntry(gs, missing)
		require.True(t, ok)
		require.Nil(t, info)
		gs.RemoveTid(1)
		require.Equal(t, map[pb.StatsInfoKey]uint32{other: 9}, gs.mu.tableDefVersions)
		for _, k := range append(keys, missing) {
			_, ok := unsubscribeStatsEntry(gs, k)
			require.False(t, ok, "retained %v", k)
		}
		gs.RemoveTid(1)
		info, ok = unsubscribeStatsEntry(gs, other)
		require.True(t, ok)
		require.Same(t, keep, info)
	}
}

func TestStatsUnsubscribeWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gs := newUnsubscribeStats()
		for _, id := range []uint64{1, 99} {
			if id == 1 {
				require.NoError(t, gs.PatchStats(pb.StatsInfoKey{TableID: id}, &PatchArgs{}))
			}
			woke := make(chan struct{})
			go func() {
				gs.mu.Lock()
				gs.mu.cond.Wait()
				gs.mu.Unlock()
				close(woke)
			}()
			synctest.Wait()
			gs.RemoveTid(id)
			synctest.Wait()
			select {
			case <-woke:
			default:
				gs.mu.cond.Broadcast()
				<-woke
				t.Fatalf("RemoveTid(%d) did not wake stats waiter", id)
			}
		}
	})
}

func TestStatsUnsubscribeConcurrentPatch(t *testing.T) {
	gs := newUnsubscribeStats()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range []uint64{1, 2} {
		wg.Go(func() {
			<-start
			for i := range 64 {
				key := pb.StatsInfoKey{TableID: id, AccId: uint32(i)}
				if err := gs.PatchStats(key, &PatchArgs{}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	close(start)
	for range 64 {
		gs.RemoveTid(1)
	}
	wg.Wait()
	// A racing patch may legally reinstall the entry. Order one final removal
	// after both writers and check the independent writer lost no entries.
	gs.RemoveTid(1)
	for i := range 64 {
		for _, id := range []uint64{1, 2} {
			_, ok := unsubscribeStatsEntry(gs, pb.StatsInfoKey{TableID: id, AccId: uint32(i)})
			require.Equal(t, id == 2, ok)
		}
	}
}

func BenchmarkStatsUnsubscribe(b *testing.B) {
	const active = 45000
	for _, burst := range []int{553, 1392, 1342} {
		b.Run(fmt.Sprintf("active=%d/burst=%d", active, burst), func(b *testing.B) {
			b.StopTimer()
			gs := newUnsubscribeStats()
			e := &Engine{globalStats: gs}
			e.partitions = make(map[[2]uint64]*logtailreplay.Partition, active)
			s := &subscribedTable{eng: e, m: make(map[uint64]*subEntry, active)}
			// Keep survivors across iterations. Only membership matters for partition deletion.
			fill := active
			for range b.N {
				for id := uint64(1); id <= uint64(fill); id++ {
					e.partitions[[2]uint64{1, id}] = &logtailreplay.Partition{}
					s.m[id] = &subEntry{dbID: 1, state: Unsubscribing}
					if err := gs.PatchStats(pb.StatsInfoKey{DatabaseID: 1, TableID: id}, &PatchArgs{}); err != nil {
						b.Fatal(err)
					}
				}
				fill = burst
				b.StartTimer()
				for id := uint64(1); id <= uint64(burst); id++ {
					s.setTableUnsubscribeFromClient(1, id, nil)
				}
				b.StopTimer()
				require.Len(b, s.m, active-burst)
				require.Len(b, e.partitions, active-burst)
				for id := uint64(1); id <= uint64(burst+1); id++ {
					_, ok := unsubscribeStatsEntry(gs, pb.StatsInfoKey{DatabaseID: 1, TableID: id})
					if ok != (id > uint64(burst)) {
						b.Fatalf("unexpected stats membership for table %d", id)
					}
				}
			}
		})
	}
}
