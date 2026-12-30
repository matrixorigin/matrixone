// Copyright 2022 Matrix Origin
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

package cache

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func TestTableIDSnapshotVisibility(t *testing.T) {
	cc := NewCatalog()
	put := func(account uint32, db, id uint64, name string, ts int64, deleted bool) *TableItem {
		item := &TableItem{AccountId: account, DatabaseId: db, Id: id, Name: name, Ts: timestamp.Timestamp{PhysicalTime: ts}, deleted: deleted}
		cc.setTableItem(item, false)
		return item
	}
	// Install history out of order. Rename, then truncate and replace the
	// insertion at the same timestamp (as when publishing columns).
	put(1, 10, 40, "a", 20, true)
	a := put(1, 10, 40, "a", 10, false)
	b := put(1, 10, 40, "b", 20, false)
	put(1, 10, 41, "b", 30, false)
	put(1, 10, 40, "b", 30, true)
	put(1, 10, 42, "b", 30, false)
	current := put(1, 10, 42, "b", 30, false)
	otherDB := put(1, 11, 40, "a", 15, false)
	otherAccount := put(2, 10, 40, "a", 10, false)
	// A newer ID shadows the old name even without a matching tombstone.
	put(1, 11, 43, "a", 40, false)
	for _, tc := range []struct {
		account uint32
		db, id  uint64
		ts      int64
		want    *TableItem
	}{
		{1, 0, 40, 9, nil}, {1, 0, 40, 10, a}, {1, 0, 40, 19, a}, {1, 0, 40, 20, b},
		{1, 10, 40, 30, nil}, {1, 0, 40, 30, otherDB}, {1, 0, 40, 40, nil},
		{1, 11, 40, 19, otherDB}, {1, 0, 41, 30, nil}, {1, 10, 42, 29, nil},
		{1, 0, 42, 30, current}, {2, 0, 40, 30, otherAccount}, {3, 0, 40, 30, nil},
	} {
		got := cc.GetTableByIdAndTime(tc.account, tc.db, tc.id, timestamp.Timestamp{PhysicalTime: tc.ts})
		require.Same(t, tc.want, got, "account=%d db=%d id=%d ts=%d", tc.account, tc.db, tc.id, tc.ts)
	}
	require.Equal(t, 6, cc.tables.byID.Len())
	cc.GC(timestamp.Timestamp{PhysicalTime: 50})
	require.Equal(t, 3, cc.tables.byID.Len())
	require.Same(t, current, cc.GetTableByIdAndTime(1, 0, 42, timestamp.Timestamp{PhysicalTime: 50}))
	require.Nil(t, cc.GetTableByIdAndTime(1, 0, 40, timestamp.Timestamp{PhysicalTime: 50}))
}

func TestDeleteTableMarkerIsolation(t *testing.T) {
	t.Run("whole", func(t *testing.T) { checkDeleteTableMarkers(t, NewCatalog()) })
	t.Run("on-demand", func(t *testing.T) {
		cc := NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		cc.LoadAccountsOnDemand(func(context.Context, uint32, timestamp.Timestamp) (AccountRows, error) {
			return AccountRows{}, nil
		}, nil)
		for _, account := range []uint32{1, 2, 1 + tableChangeBucketCount} {
			pin, err := cc.AcquireAccount(t.Context(), account)
			require.NoError(t, err)
			defer pin.Release()
		}
		checkDeleteTableMarkers(t, cc)
	})
}

func checkDeleteTableMarkers(t *testing.T, cc *CatalogCache) {
	t.Helper()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(3)
	defer bat.Clean(mp)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType())
	before := timestamp.Timestamp{PhysicalTime: 1}
	accounts := []uint32{1, 2, 1, 1 + tableChangeBucketCount}
	for i, account := range accounts {
		name := fmt.Sprintf("t%d", i)
		key := tablePrimaryKey(account, TableName{Database: "db", Table: name})
		cc.setTableItem(&TableItem{AccountId: account, DatabaseId: 10, Id: uint64(40 + i), Name: name, CPKey: key, Ts: before}, true)
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(10, uint32(i)), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[2], key, false, mp))
	}
	bat.SetRowCount(len(accounts))
	// Hold the first mutation. Once both buckets are reserved, an unrelated
	// account must be able to check its marker before any delete can finish.
	done := make(chan struct{})
	func() {
		cc.tables.idMu.RLock()
		defer func() { cc.tables.idMu.RUnlock(); <-done }()
		go func() { defer close(done); cc.DeleteTable(bat) }()
		deadline := time.After(10 * time.Second)
		for _, account := range []uint32{1, 2} {
			bucket := &cc.tableChange.byAccount[tableChangeBucket(account)]
			for bucket.TryRLock() {
				bucket.RUnlock()
				select {
				case <-deadline:
					t.Fatal("writer did not reserve marker buckets")
				default:
					runtime.Gosched()
				}
			}
		}
		unrelated := make(chan bool, 1)
		go func() { unrelated <- cc.HasNewerVersion(&TableChangeQuery{AccountId: 3, Ts: before}) }()
		select {
		case changed := <-unrelated:
			require.False(t, changed)
		case <-deadline:
			t.Fatal("unrelated marker blocked behind batch")
		}
	}()
	for i, account := range accounts {
		require.NotNil(t, cc.GetTableByIdAndTime(account, 0, uint64(40+i), before))
		require.Nil(t, cc.GetTableByIdAndTime(account, 0, uint64(40+i), types.BuildTS(10, uint32(i)).ToTimestamp()))
		require.True(t, cc.HasNewerVersion(&TableChangeQuery{AccountId: account, Ts: before}))
	}
	// A collision shares the largest logical timestamp, even after older replay.
	cc.setTableItem(&TableItem{AccountId: 1, Name: "older", Ts: before}, false)
	for _, id := range []uint32{1, 1 + tableChangeBucketCount, 1 + 2*tableChangeBucketCount} {
		require.True(t, cc.HasNewerVersion(&TableChangeQuery{AccountId: id, Ts: types.BuildTS(10, 2).ToTimestamp()}))
		require.False(t, cc.HasNewerVersion(&TableChangeQuery{AccountId: id, Ts: types.BuildTS(10, 3).ToTimestamp()}))
	}
}

func TestTableIDConcurrentPublicationAndGC(t *testing.T) {
	cc := NewCatalog()
	put := func(ts int64) {
		cc.setTableItem(&TableItem{AccountId: 1, DatabaseId: 2, Id: 40, Name: "x", Ts: timestamp.Timestamp{PhysicalTime: ts}}, false)
	}
	put(1)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			<-start
			for range 128 {
				item := cc.GetTableByIdAndTime(1, 0, 40, timestamp.Timestamp{PhysicalTime: 1000})
				if item == nil || item.Name != "x" || item.Id != 40 {
					t.Error("lost visible version during publication")
					return
				}
			}
		})
	}
	close(start)
	for i := int64(2); i <= 64; i++ {
		put(i)
		put(i)
		cc.GC(timestamp.Timestamp{PhysicalTime: i + 1})
	}
	wg.Wait()
	require.Equal(t, 1, cc.tables.byID.Len())
}

func BenchmarkGetTableByIdAndTime(b *testing.B) {
	const tables = 4096
	cc := NewCatalog()
	for i := range tables {
		name := fmt.Sprintf("t%04d", i)
		for v := 1; v <= 4; v++ {
			cc.setTableItem(&TableItem{
				AccountId: 1, DatabaseId: 10, Id: uint64(i + 100), Name: name,
				Ts: timestamp.Timestamp{PhysicalTime: int64(v)},
			}, false)
		}
	}
	snapshot := timestamp.Timestamp{PhysicalTime: 2}
	for _, tc := range []struct {
		name string
		base uint64
	}{
		{"hit", 100},
		{"miss", 100 + tables},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var i uint64
			for b.Loop() {
				cc.GetTableByIdAndTime(1, 10, tc.base+i%tables, snapshot)
				i += 7919 // Walk all IDs in the same order as #35935.
			}
		})
	}
}
