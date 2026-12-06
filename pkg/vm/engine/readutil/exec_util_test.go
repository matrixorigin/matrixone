// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readutil

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/stretchr/testify/require"
)

func filterTestObject(t *testing.T, id byte) objectio.ObjectStats {
	t.Helper()
	objID := types.Objectid{id}
	stats := objectio.NewObjectStatsWithObjectID(&objID, false, true, true)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 2))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, objectio.BlockMaxRows+1))
	return *stats
}

func TestFilterObjectsUncommittedOwnership(t *testing.T) {
	uncommitted := filterTestObject(t, 11)
	extra := filterTestObject(t, 22)
	committed := filterTestObject(t, 33)
	node := &plan.Node{Stats: plan2.DefaultStats()}
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash

	for _, cnCount := range []int32{1, 2, 3} {
		t.Run(fmt.Sprintf("cn-count=%d", cnCount), func(t *testing.T) {
			owner := int32(shuffle.SimpleCharHashToRange(uncommitted.ObjectName().ObjectId()[:], uint64(cnCount)))
			localCN := (owner + 1) % cnCount
			seen := make(map[types.Blockid]int)
			for cn := int32(0); cn < cnCount; cn++ {
				rsp := &engine.RangesShuffleParam{Node: node, CNCNT: cnCount, CNIDX: cn, IsLocalCN: cn == localCN}
				var workspace []objectio.ObjectStats
				if cn == localCN {
					workspace = []objectio.ObjectStats{uncommitted}
					if cnCount > 1 {
						require.True(t, shuffle.ShouldSkipObject(rsp, &uncommitted), "must exercise a different object's bucket")
					}
				}
				nextCalled := false
				next := func() (objectio.ObjectStats, error) {
					if nextCalled {
						return objectio.ZeroObjectStats, ErrNoMore
					}
					nextCalled = true
					return committed, nil
				}
				var blocks objectio.BlockInfoSlice
				_, _, _, _, _, _, _, _, err := FilterObjects(
					context.Background(), engine.RangesParam{Rsp: rsp}, nil, nil, nil, nil, nil,
					next, workspace, []objectio.ObjectStats{extra}, &blocks, false, nil, nil,
				)
				require.NoError(t, err)
				var want []types.Blockid
				for i, obj := range []objectio.ObjectStats{uncommitted, extra, committed} {
					if (i == 0 && cn != localCN) || (i != 0 && shuffle.ShouldSkipObject(rsp, &obj)) {
						continue
					}
					for blk := uint16(0); blk < 2; blk++ {
						want = append(want, obj.ConstructBlockInfo(blk).BlockID)
					}
				}
				var got []types.Blockid
				for i := 0; i < blocks.Len(); i++ {
					id := blocks.Get(i).BlockID
					got = append(got, id)
					seen[id]++
				}
				require.Equal(t, want, got)
			}
			require.Len(t, seen, 6)
			for _, count := range seen {
				require.Equal(t, 1, count, "every block must have exactly one reader")
			}
		})
	}
}

func TestFilterObjectsUncommittedStillFiltered(t *testing.T) {
	obj := filterTestObject(t, 11)
	node := &plan.Node{Stats: plan2.DefaultStats()}
	owner := int32(shuffle.SimpleCharHashToRange(obj.ObjectName().ObjectId()[:], 2))
	rsp := &engine.RangesShuffleParam{Node: node, CNCNT: 2, CNIDX: 1 - owner, IsLocalCN: true}
	require.True(t, shuffle.ShouldSkipObject(rsp, &obj))
	wantErr := errors.New("filter failed")
	for _, tc := range []struct {
		name string
		keep bool
		err  error
	}{
		{name: "match", keep: true},
		{name: "reject"},
		{name: "error", err: wantErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			filter := func(stats *objectio.ObjectStats) (bool, error) {
				calls++
				require.Equal(t, obj, *stats)
				return tc.keep, tc.err
			}
			var blocks objectio.BlockInfoSlice
			_, _, _, _, _, _, _, _, err := FilterObjects(
				context.Background(), engine.RangesParam{Rsp: rsp}, filter, nil, nil, nil, nil,
				nil, []objectio.ObjectStats{obj}, nil, &blocks, false, nil, nil,
			)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, 1, calls)
			want := 0
			if tc.keep {
				want = 2
			}
			require.Equal(t, want, blocks.Len())
		})
	}
}

func TestFilterObjectsLoadsMetadataConcurrentlyInOrder(t *testing.T) {
	objects := make([]objectio.ObjectStats, 20)
	for i := range objects {
		objects[i] = filterTestObject(t, byte(i+1))
	}
	started := make(chan struct{}, len(objects))
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	var active, peak atomic.Int32
	load := func(ctx context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		current := active.Add(1)
		for old := peak.Load(); current > old && !peak.CompareAndSwap(old, current); old = peak.Load() {
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			active.Add(-1)
			return nil, nil, ctx.Err()
		}
		active.Add(-1)
		return nil, nil, nil
	}
	var blocks objectio.BlockInfoSlice
	done := make(chan error, 1)
	go func() {
		_, _, _, _, _, _, _, _, err := FilterObjects(
			context.Background(), engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		done <- err
	}()
	for i := 0; i < 16; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("metadata loads did not start concurrently")
		}
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("metadata batch did not finish")
	}
	require.Equal(t, int32(16), peak.Load())
	require.Equal(t, 40, blocks.Len())
	for i := range objects {
		for blk := uint16(0); blk < 2; blk++ {
			require.Equal(t, objects[i].ConstructBlockInfo(blk).BlockID, blocks.Get(i*2+int(blk)).BlockID)
		}
	}
}

func TestFilterObjectsCancelsPeerMetadataLoadsOnError(t *testing.T) {
	objects := make([]objectio.ObjectStats, 16)
	for i := range objects {
		objects[i] = filterTestObject(t, byte(i+1))
	}
	started := make(chan struct{}, len(objects))
	releaseFailure := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseFailure) }) })
	wantErr := errors.New("metadata read failed")
	var active atomic.Int32
	load := func(ctx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		active.Add(1)
		defer active.Add(-1)
		started <- struct{}{}
		if stats.ObjectName().ObjectId()[0] == 1 {
			select {
			case <-releaseFailure:
				return nil, nil, wantErr
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	var blocks objectio.BlockInfoSlice
	done := make(chan error, 1)
	go func() {
		_, _, _, _, _, _, _, _, err := FilterObjects(
			context.Background(), engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		done <- err
	}()
	for range objects {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("metadata loads did not start")
		}
	}
	releaseOnce.Do(func() { close(releaseFailure) })
	select {
	case err := <-done:
		require.ErrorIs(t, err, wantErr)
	case <-time.After(5 * time.Second):
		t.Fatal("peer metadata loads were not canceled")
	}
	require.Zero(t, active.Load())
	require.Zero(t, blocks.Len())
}
