// Copyright 2024 Matrix Origin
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

package logtailreplay

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestGetVisibleDataObjectHistoricalLookup(t *testing.T) {
	state := NewPartitionState("", false, 0, false)
	state.start = types.BuildTS(5, 0)
	var stats objectio.ObjectStats
	require.NoError(t, objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("historical")))
	entry := objectio.ObjectEntry{
		ObjectStats: stats,
		CreateTime:  types.BuildTS(10, 0),
		DeleteTime:  types.BuildTS(20, 0),
	}
	state.dataObjectsNameIndex.Set(entry)
	name := *entry.ObjectShortName()
	for _, tc := range []struct {
		at      int64
		visible bool
	}{
		{9, false},
		{10, true},
		{19, true},
		{20, false},
	} {
		got, visible, err := state.GetVisibleDataObject(name, types.BuildTS(tc.at, 0))
		require.NoError(t, err)
		require.Equal(t, tc.visible, visible)
		if visible {
			require.Equal(t, entry, got)
		}
	}
	_, visible, err := state.GetVisibleDataObject(objectio.ObjectNameShort{}, types.BuildTS(15, 0))
	require.NoError(t, err)
	require.False(t, visible)
	_, _, err = state.GetVisibleDataObject(name, types.BuildTS(4, 0))
	require.Error(t, err, "a lookup before retained history must fail")
}

func TestVisitChangedDataObjectsProjection(t *testing.T) {
	state := NewPartitionState("", false, 0, false)
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	for _, life := range []struct {
		name             string
		created, deleted types.TS
	}{
		{"old-deleted", ts(5), ts(15)},
		{"at-begin-deleted", ts(10), ts(20)},
		{"transient", ts(11), ts(15)},
		{"same-time", ts(12), ts(12)},
		{"live", ts(13), types.TS{}},
		{"deleted-after-end", ts(14), ts(21)},
		{"created-at-end", ts(20), types.TS{}},
		{"created-after-end", ts(21), types.TS{}},
	} {
		var stats objectio.ObjectStats
		require.NoError(t, objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName(life.name)))
		obj := objectio.ObjectEntry{ObjectStats: stats, CreateTime: life.created, DeleteTime: life.deleted}
		state.dataObjectsNameIndex.Set(obj)
		state.dataObjectTSIndex.Set(ObjectIndexByTSEntry{Time: life.created, ShortObjName: *obj.ObjectShortName()})
		if !life.deleted.IsEmpty() {
			state.dataObjectTSIndex.Set(ObjectIndexByTSEntry{Time: life.deleted, ShortObjName: *obj.ObjectShortName(), IsDelete: true})
		}
	}
	// An index entry without an object is ignored by the old caller as well.
	var missing objectio.ObjectStats
	require.NoError(t, objectio.SetObjectStatsObjectName(&missing, objectio.ObjectName("missing")))
	state.dataObjectTSIndex.Set(ObjectIndexByTSEntry{Time: ts(16), ShortObjName: *missing.ObjectShortName()})
	boundary := ts(10)
	times := []types.TS{ts(5), boundary, boundary.Next(), ts(12), ts(15), ts(20), ts(21), types.MaxTs()}
	for i, begin := range times {
		for _, end := range times[i:] {
			t.Run(fmt.Sprintf("%s_%s", begin.ToString(), end.ToString()), func(t *testing.T) {
				deleted, inserted := state.GetChangedObjsBetween(begin, end)
				want := make(map[objectio.ObjectNameShort]bool)
				for name := range inserted {
					if _, ok := state.GetObject(name); ok {
						want[name] = false
					}
				}
				for name := range deleted {
					if _, ok := state.GetObject(name); ok {
						want[name] = true
					}
				}
				got := make(map[objectio.ObjectNameShort]bool)
				err := state.VisitChangedDataObjects(context.Background(), begin, end, func(obj objectio.ObjectEntry, isDelete bool) (bool, error) {
					name := *obj.ObjectShortName()
					require.NotContains(t, got, name)
					got[name] = isDelete
					return true, nil
				})
				require.NoError(t, err)
				require.Equal(t, want, got)
			})
		}
	}

	t.Run("stop-error-cancel", func(t *testing.T) {
		calls := 0
		err := state.VisitChangedDataObjects(context.Background(), ts(5), types.MaxTs(), func(objectio.ObjectEntry, bool) (bool, error) {
			calls++
			return false, nil
		})
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		failure := errors.New("injected visitor error")
		err = state.VisitChangedDataObjects(context.Background(), ts(5), types.MaxTs(), func(objectio.ObjectEntry, bool) (bool, error) {
			return false, failure
		})
		require.ErrorIs(t, err, failure)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = state.VisitChangedDataObjects(ctx, ts(5), types.MaxTs(), func(objectio.ObjectEntry, bool) (bool, error) {
			t.Fatal("cancelled visitor called")
			return false, nil
		})
		require.ErrorIs(t, err, context.Canceled)
		empty := NewPartitionState("", false, 0, false)
		err = empty.VisitChangedDataObjects(ctx, ts(5), types.MaxTs(), func(objectio.ObjectEntry, bool) (bool, error) {
			t.Fatal("empty visitor called")
			return false, nil
		})
		require.ErrorIs(t, err, context.Canceled)
		ctx, cancel = context.WithCancel(context.Background())
		err = state.VisitChangedDataObjects(ctx, ts(5), types.MaxTs(), func(objectio.ObjectEntry, bool) (bool, error) {
			cancel()
			return true, nil
		})
		require.ErrorIs(t, err, context.Canceled)
		ctx, cancel = context.WithCancel(context.Background())
		defer cancel()
		err = state.VisitChangedDataObjects(ctx, ts(5), types.MaxTs(), func(objectio.ObjectEntry, bool) (bool, error) {
			cancel()
			return false, nil // a result was already selected by the visitor
		})
		require.NoError(t, err)
	})
}

func TestPartitionState_CollectObjectsBetweenInProgress(t *testing.T) {
	pState := NewPartitionState("", false, 0x3fff, false)

	//       t1			t2		   t3		  t4           t4         t5		 t5			t6		   t6
	// ---- obj1 ----- obj2 ----- obj3 ----- d-obj1 ----- obj4 ---- d-obj2 ---- obj5 ---- d-obj3 ---- obj6
	ts := types.TimestampToTS(timestamp.Timestamp{
		PhysicalTime: 10,
		LogicalTime:  00,
	})

	var (
		stats objectio.ObjectStats
		t1    = ts
		t2    = ts.Next()
		t3    = t2.Next()
		t4    = t3.Next()
		t5    = t4.Next()
		t6    = t5.Next()

		obj1, obj2, obj3, obj4, obj5, obj6 objectio.ObjectEntry
	)

	// t1: insert obj1
	{
		objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("obj1"))
		obj1 = objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  t1,
		}

		pState.dataObjectsNameIndex.Set(obj1)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj1.CreateTime,
			ShortObjName: *obj1.ObjectShortName(),
			IsDelete:     false,
		})
	}

	// t2: insert obj2
	{
		objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("obj2"))
		obj2 = objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  t2,
		}

		pState.dataObjectsNameIndex.Set(obj2)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj2.CreateTime,
			ShortObjName: *obj2.ObjectShortName(),
			IsDelete:     false,
		})
	}

	// t3: insert obj3
	{
		objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("obj3"))
		obj3 = objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  t3,
		}

		pState.dataObjectsNameIndex.Set(obj3)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj3.CreateTime,
			ShortObjName: *obj3.ObjectShortName(),
			IsDelete:     false,
		})
	}

	// t4: delete obj1, insert obj4
	{
		obj1.DeleteTime = t4
		pState.dataObjectsNameIndex.Set(obj1)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj1.DeleteTime,
			ShortObjName: *obj1.ObjectShortName(),
			IsDelete:     true,
		})

		objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("obj4"))
		obj4 = objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  t4,
		}

		pState.dataObjectsNameIndex.Set(obj4)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj4.CreateTime,
			ShortObjName: *obj4.ObjectShortName(),
			IsDelete:     false,
		})
	}

	// check 1
	{
		inserted, deleted := pState.CollectObjectsBetween(t1, t3)
		require.Nil(t, deleted)

		require.Equal(t, inserted,
			[]objectio.ObjectStats{
				obj2.ObjectStats,
				obj3.ObjectStats,
			})
	}

	// check 2
	{
		inserted, deleted := pState.CollectObjectsBetween(t1, t4)
		// obj1 is visible at the start boundary and is deleted in the
		// transfer window, so tombstones created at t1 can reference it.
		require.Equal(t, deleted, []objectio.ObjectStats{obj1.ObjectStats})
		require.Equal(t, inserted,
			[]objectio.ObjectStats{obj2.ObjectStats, obj3.ObjectStats, obj4.ObjectStats})
	}

	// check 3
	{
		inserted, deleted := pState.CollectObjectsBetween(t2, t4)
		require.Equal(t, deleted, []objectio.ObjectStats{obj1.ObjectStats})
		require.Equal(t, inserted,
			[]objectio.ObjectStats{obj3.ObjectStats, obj4.ObjectStats})
	}

	// The in-memory and persisted tombstone transfer paths must use the same
	// (start, end] boundary. obj1 is visible at t1, while obj2-4 are created
	// after it; the create event for obj1 at the boundary must not cancel its
	// later delete event.
	{
		deleted, inserted := pState.GetChangedObjsBetween(t1, t4)
		require.Equal(t, map[objectio.ObjectNameShort]struct{}{
			*obj1.ObjectShortName(): {},
		}, deleted)
		require.Equal(t, map[objectio.ObjectNameShort]struct{}{
			*obj2.ObjectShortName(): {},
			*obj3.ObjectShortName(): {},
			*obj4.ObjectShortName(): {},
		}, inserted)
	}

	// t5: delete obj2, insert obj5
	{
		obj2.DeleteTime = t5
		pState.dataObjectsNameIndex.Set(obj2)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj2.DeleteTime,
			ShortObjName: *obj2.ObjectShortName(),
			IsDelete:     true,
		})

		objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("obj5"))
		obj5 = objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  t5,
		}

		pState.dataObjectsNameIndex.Set(obj5)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj5.CreateTime,
			ShortObjName: *obj5.ObjectShortName(),
			IsDelete:     false,
		})
	}

	// t6: delete obj3, insert obj6
	{
		obj3.DeleteTime = t6
		pState.dataObjectsNameIndex.Set(obj3)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj3.DeleteTime,
			ShortObjName: *obj3.ObjectShortName(),
			IsDelete:     true,
		})

		objectio.SetObjectStatsObjectName(&stats, objectio.ObjectName("obj6"))
		obj6 = objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  t6,
		}

		pState.dataObjectsNameIndex.Set(obj6)
		pState.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         obj6.CreateTime,
			ShortObjName: *obj6.ObjectShortName(),
			IsDelete:     false,
		})
	}

	// Six timestamps have only 21 ordered windows, including empty windows.
	// Exhaust them instead of drawing the same 20 windows 100,000 times (the
	// old random start excluded t6). Check complete sets, not just predicates
	// on returned objects: silently omitting an object must also fail.
	tss := []types.TS{t1, t2, t3, t4, t5, t6}
	objects := []objectio.ObjectEntry{obj1, obj2, obj3, obj4, obj5, obj6}
	for x, tx := range tss {
		for y := x; y < len(tss); y++ {
			t.Run(fmt.Sprintf("window_t%d_t%d", x+1, y+1), func(t *testing.T) {
				ty := tss[y]
				var wantInserted, wantDeleted []objectio.ObjectStats
				for _, obj := range objects {
					if obj.CreateTime.GT(&tx) && obj.CreateTime.LE(&ty) &&
						(obj.DeleteTime.IsEmpty() || obj.DeleteTime.GT(&ty)) {
						wantInserted = append(wantInserted, obj.ObjectStats)
					}
					if obj.CreateTime.LE(&tx) && !obj.DeleteTime.IsEmpty() &&
						obj.DeleteTime.GT(&tx) && obj.DeleteTime.LE(&ty) {
						wantDeleted = append(wantDeleted, obj.ObjectStats)
					}
				}
				inserted, deleted := pState.CollectObjectsBetween(tx, ty)
				require.ElementsMatch(t, wantInserted, inserted)
				require.ElementsMatch(t, wantDeleted, deleted)
			})
		}
	}
}

func TestPartitionState_TransferObjectWindowBoundaries(t *testing.T) {
	state := NewPartitionState("", false, 0x3fff, false)
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)

	type objectLifecycle struct {
		name       string
		createTime types.TS
		deleteTime types.TS
	}
	lifecycles := []objectLifecycle{
		// Already invisible at start: not a transfer source.
		{name: "deleted-at-start", createTime: types.BuildTS(5, 0), deleteTime: start},
		// Visible at start, including the equality boundary: transfer sources.
		{name: "deleted-at-successor", createTime: types.BuildTS(5, 0), deleteTime: start.Next()},
		{name: "created-before-start", createTime: types.BuildTS(5, 0), deleteTime: types.BuildTS(15, 0)},
		{name: "created-at-start", createTime: start, deleteTime: types.BuildTS(15, 0)},
		// Created after the snapshot and gone before end: neither source nor target.
		{name: "transient-in-window", createTime: types.BuildTS(11, 0), deleteTime: types.BuildTS(15, 0)},
		// New objects that survive through end: transfer targets.
		{name: "created-at-successor", createTime: start.Next()},
		{name: "created-after-start", createTime: types.BuildTS(11, 0)},
		{name: "deleted-after-end", createTime: types.BuildTS(12, 0), deleteTime: types.BuildTS(21, 0)},
		{name: "created-at-end", createTime: end},
		// Existing live state and future state are outside the change window.
		{name: "live-at-start", createTime: start},
		{name: "created-after-end", createTime: types.BuildTS(21, 0)},
	}

	entries := make(map[string]objectio.ObjectEntry, len(lifecycles))
	for _, lifecycle := range lifecycles {
		var stats objectio.ObjectStats
		require.NoError(t, objectio.SetObjectStatsObjectName(
			&stats, objectio.ObjectName(lifecycle.name)))
		entry := objectio.ObjectEntry{
			ObjectStats: stats,
			CreateTime:  lifecycle.createTime,
			DeleteTime:  lifecycle.deleteTime,
		}
		entries[lifecycle.name] = entry
		state.dataObjectsNameIndex.Set(entry)
		state.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
			Time:         entry.CreateTime,
			ShortObjName: *entry.ObjectShortName(),
		})
		if !entry.DeleteTime.IsEmpty() {
			state.dataObjectTSIndex.Set(ObjectIndexByTSEntry{
				Time:         entry.DeleteTime,
				ShortObjName: *entry.ObjectShortName(),
				IsDelete:     true,
			})
		}
	}

	toNameSet := func(stats []objectio.ObjectStats) map[objectio.ObjectNameShort]struct{} {
		result := make(map[objectio.ObjectNameShort]struct{}, len(stats))
		for i := range stats {
			result[*stats[i].ObjectShortName()] = struct{}{}
		}
		return result
	}
	shortName := func(name string) objectio.ObjectNameShort {
		entry := entries[name]
		return *entry.ObjectShortName()
	}
	objectID := func(name string) *types.Objectid {
		entry := entries[name]
		return entry.ObjectName().ObjectId()
	}
	// Prove the reachability behind the equality case rather than treating it
	// as a theoretical timestamp permutation.
	require.True(t, state.IsDataObjectVisible(objectID("created-at-start"), start))
	require.False(t, state.IsDataObjectVisible(objectID("deleted-at-start"), start))
	require.False(t, state.IsDataObjectVisible(objectID("transient-in-window"), start))

	wantDeleted := map[objectio.ObjectNameShort]struct{}{
		shortName("deleted-at-successor"): {},
		shortName("created-before-start"): {},
		shortName("created-at-start"):     {},
	}
	wantInserted := map[objectio.ObjectNameShort]struct{}{
		shortName("created-at-successor"): {},
		shortName("created-after-start"):  {},
		shortName("deleted-after-end"):    {},
		shortName("created-at-end"):       {},
	}

	insertedStats, deletedStats := state.CollectObjectsBetween(start, end)
	require.Equal(t, wantInserted, toNameSet(insertedStats))
	require.Equal(t, wantDeleted, toNameSet(deletedStats))

	deletedNames, insertedNames := state.GetChangedObjsBetween(start, end)
	require.Equal(t, wantInserted, insertedNames)
	require.Equal(t, wantDeleted, deletedNames)

	// A retained in-memory RowID can have moved into the intermediate object
	// before rollback. Persisted source selection and PK checks stay unchanged.
	deletedNames, insertedNames = state.GetChangedObjsBetweenForTombstoneTransfer(start, end)
	require.Equal(t, wantInserted, insertedNames)
	wantDeleted[shortName("transient-in-window")] = struct{}{}
	require.Equal(t, wantDeleted, deletedNames)

	// A zero-width snapshot interval contains no transitions: objects at the
	// boundary already belong to the observed snapshot state.
	insertedStats, deletedStats = state.CollectObjectsBetween(start, start)
	require.Empty(t, insertedStats)
	require.Empty(t, deletedStats)
	deletedNames, insertedNames = state.GetChangedObjsBetween(start, start)
	require.Empty(t, insertedNames)
	require.Empty(t, deletedNames)
	deletedNames, insertedNames = state.GetChangedObjsBetweenForTombstoneTransfer(start, start)
	require.Empty(t, insertedNames)
	require.Empty(t, deletedNames)
}

func TestPartitionState_NewBlocksIter(t *testing.T) {
	pState := NewPartitionState("", false, 0x3fff, false)
	pState.start = types.BuildTS(100, 0)
	_, err := pState.NewObjectsIter(types.BuildTS(99, 0), false, true)
	require.Error(t, err)
}

func TestFilterBatchCase2InsertThenDelete(t *testing.T) {
	mp := mpool.MustNewZero()

	// Test scenario: For the same primary key:
	// 1. Insert at ts=100 (first operation)
	// 2. Delete at ts=200 (last operation)
	//
	// Expected behavior after fix:
	// - Insert should be removed (it's not the last operation)
	// - Delete should be KEPT (to ensure downstream consistency in CDC restart)

	pkValue := int32(999)
	primarySeqnum := 0
	// Create data batch with 1 insert operation
	dataBatch := batch.NewWithSize(3)
	dataBatch.Vecs = make([]*vector.Vector, 3)

	// Primary key column
	pkVec := vector.NewVec(types.T_int32.ToType(), mp)
	vector.AppendFixed(pkVec, pkValue, false, mp) // Insert at ts=100
	dataBatch.Vecs[0] = pkVec

	// Data column
	col1Vec := vector.NewVec(types.T_int64.ToType(), mp)
	vector.AppendFixed(col1Vec, int64(100), false, mp)
	dataBatch.Vecs[1] = col1Vec

	// Timestamp column (last column)
	tsVec := vector.NewVec(types.T_TS.ToType(), mp)
	vector.AppendFixed(tsVec, types.BuildTS(100, 0), false, mp) // Insert at ts=100
	dataBatch.Vecs[2] = tsVec
	dataBatch.SetRowCount(1)

	// Create tombstone batch with 1 delete operation
	tombstoneBatch := batch.NewWithSize(2)
	tombstoneBatch.Vecs = make([]*vector.Vector, 2)

	// Primary key column
	tombstonePkVec := vector.NewVec(types.T_int32.ToType(), mp)
	vector.AppendFixed(tombstonePkVec, pkValue, false, mp) // Delete at ts=200
	tombstoneBatch.Vecs[0] = tombstonePkVec

	// Timestamp column
	tombstoneTsVec := vector.NewVec(types.T_TS.ToType(), mp)
	vector.AppendFixed(tombstoneTsVec, types.BuildTS(200, 0), false, mp) // Delete at ts=200 (last)
	tombstoneBatch.Vecs[1] = tombstoneTsVec
	tombstoneBatch.SetRowCount(1)

	// Call filterBatch with skipDeletes=true (CDC scenario)
	err := filterBatch(dataBatch, tombstoneBatch, primarySeqnum, true, true, mp)
	require.NoError(t, err)

	// Verify the fix:
	// OLD behavior (BUG): Both data and tombstone were empty (data=0, tombstone=0)
	// NEW behavior (FIX): Delete is preserved (data=0, tombstone=1)

	// Data batch should be empty (insert is removed because delete is the last operation)
	assert.Equal(t, 0, dataBatch.Vecs[0].Length(),
		"Data batch should be empty because the delete is the last operation")

	// Tombstone batch should contain the delete (THIS IS THE FIX)
	assert.Equal(t, 1, tombstoneBatch.Vecs[0].Length(),
		"Tombstone batch should contain the delete to ensure downstream consistency in CDC restart")

	// Verify the remaining delete has the correct timestamp
	if tombstoneBatch.Vecs[0].Length() > 0 {
		remainingDeleteTs := vector.MustFixedColWithTypeCheck[types.TS](tombstoneBatch.Vecs[1])
		assert.Equal(t, types.BuildTS(200, 0), remainingDeleteTs[0],
			"The remaining delete should be at ts=200")

		remainingDeletePk := vector.MustFixedColWithTypeCheck[int32](tombstoneBatch.Vecs[0])
		assert.Equal(t, pkValue, remainingDeletePk[0],
			"The remaining delete should have the correct primary key")
	}
}

// TestFilterBatchCase2InsertThenDeleteMultiple tests Case 2.2 with multiple operations:
// Insert -> Insert -> Delete -> Delete
// Only the last delete should be preserved.
func TestFilterBatchCase2InsertThenDeleteMultiple(t *testing.T) {
	mp := mpool.MustNewZero()

	// Test scenario: For the same primary key:
	// 1. Insert at ts=100 (first operation)
	// 2. Insert at ts=200 (middle operation)
	// 3. Delete at ts=300 (middle operation)
	// 4. Delete at ts=400 (last operation)
	//
	// Expected behavior after fix:
	// - All inserts should be removed
	// - Only the last delete (ts=400) should be kept

	pkValue := int32(888)
	primarySeqnum := 0

	// Create data batch with 2 insert operations
	dataBatch := batch.NewWithSize(3)
	dataBatch.Vecs = make([]*vector.Vector, 3)

	pkVec := vector.NewVec(types.T_int32.ToType(), mp)
	vector.AppendFixed(pkVec, pkValue, false, mp) // Insert at ts=100
	vector.AppendFixed(pkVec, pkValue, false, mp) // Insert at ts=200
	dataBatch.Vecs[0] = pkVec

	col1Vec := vector.NewVec(types.T_int64.ToType(), mp)
	vector.AppendFixed(col1Vec, int64(100), false, mp)
	vector.AppendFixed(col1Vec, int64(200), false, mp)
	dataBatch.Vecs[1] = col1Vec

	tsVec := vector.NewVec(types.T_TS.ToType(), mp)
	vector.AppendFixed(tsVec, types.BuildTS(100, 0), false, mp)
	vector.AppendFixed(tsVec, types.BuildTS(200, 0), false, mp)
	dataBatch.Vecs[2] = tsVec
	dataBatch.SetRowCount(2)

	// Create tombstone batch with 2 delete operations
	tombstoneBatch := batch.NewWithSize(2)
	tombstoneBatch.Vecs = make([]*vector.Vector, 2)

	tombstonePkVec := vector.NewVec(types.T_int32.ToType(), mp)
	vector.AppendFixed(tombstonePkVec, pkValue, false, mp) // Delete at ts=300
	vector.AppendFixed(tombstonePkVec, pkValue, false, mp) // Delete at ts=400
	tombstoneBatch.Vecs[0] = tombstonePkVec

	tombstoneTsVec := vector.NewVec(types.T_TS.ToType(), mp)
	vector.AppendFixed(tombstoneTsVec, types.BuildTS(300, 0), false, mp)
	vector.AppendFixed(tombstoneTsVec, types.BuildTS(400, 0), false, mp) // Last operation
	tombstoneBatch.Vecs[1] = tombstoneTsVec
	tombstoneBatch.SetRowCount(2)

	// Call filterBatch with skipDeletes=true
	err := filterBatch(dataBatch, tombstoneBatch, primarySeqnum, true, true, mp)
	require.NoError(t, err)

	// Verify: data should be empty, tombstone should have 1 row (last delete)
	assert.Equal(t, 0, dataBatch.Vecs[0].Length(),
		"Data batch should be empty")
	assert.Equal(t, 1, tombstoneBatch.Vecs[0].Length(),
		"Tombstone batch should contain only the last delete")

	// Verify the remaining delete is the last one (ts=400)
	if tombstoneBatch.Vecs[0].Length() > 0 {
		remainingDeleteTs := vector.MustFixedColWithTypeCheck[types.TS](tombstoneBatch.Vecs[1])
		assert.Equal(t, types.BuildTS(400, 0), remainingDeleteTs[0],
			"The remaining delete should be at ts=400 (the last one)")
	}
}

func TestChangeHandlerCoalesceBatchPreservesAllVersions(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	data := batch.NewWithSize(2)
	data.Vecs = []*vector.Vector{
		vector.NewVec(types.T_int32.ToType(), mp),
		vector.NewVec(types.T_TS.ToType(), mp),
	}
	require.NoError(t, vector.AppendFixed(data.Vecs[0], int32(7), false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[0], int32(7), false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[1], types.BuildTS(10, 0), false, mp))
	require.NoError(t, vector.AppendFixed(data.Vecs[1], types.BuildTS(30, 0), false, mp))
	data.SetRowCount(2)
	defer data.Clean(mp)

	tombstone := batch.NewWithSize(2)
	tombstone.Vecs = []*vector.Vector{
		vector.NewVec(types.T_int32.ToType(), mp),
		vector.NewVec(types.T_TS.ToType(), mp),
	}
	require.NoError(t, vector.AppendFixed(tombstone.Vecs[0], int32(7), false, mp))
	require.NoError(t, vector.AppendFixed(tombstone.Vecs[1], types.BuildTS(20, 0), false, mp))
	tombstone.SetRowCount(1)
	defer tombstone.Clean(mp)

	h := &ChangeHandler{primarySeqnum: 0, preserveAllVersions: true}
	require.NoError(t, h.coalesceBatch(data, tombstone, mp))
	require.Equal(t, 2, data.RowCount())
	require.Equal(t, 1, tombstone.RowCount())
}

func TestFilterBatchPreservesReplacementAtSameCommit(t *testing.T) {
	for _, skipDeletes := range []bool{false, true} {
		t.Run(fmt.Sprintf("skipDeletes=%t", skipDeletes), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			data := batch.NewWithSize(3)
			deletes := batch.NewWithSize(3)
			defer data.Clean(mp)
			defer deletes.Clean(mp)

			oldRow := types.Rowid{1}
			newRow := types.Rowid{2}
			otherRow := types.Rowid{3}
			ts := types.BuildTS(100, 0)
			key := []byte("customer-long-primary-key")
			otherKey := []byte("another-long-primary-key")
			for _, b := range []*batch.Batch{data, deletes} {
				b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
				b.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
				b.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
			}
			for _, row := range []struct {
				id  types.Rowid
				key []byte
			}{{newRow, key}, {otherRow, otherKey}} {
				require.NoError(t, vector.AppendFixed(data.Vecs[0], row.id, false, mp))
				require.NoError(t, vector.AppendBytes(data.Vecs[1], row.key, false, mp))
				require.NoError(t, vector.AppendFixed(data.Vecs[2], ts, false, mp))
			}
			data.SetRowCount(2)
			require.NoError(t, vector.AppendFixed(deletes.Vecs[0], oldRow, false, mp))
			require.NoError(t, vector.AppendBytes(deletes.Vecs[1], key, false, mp))
			require.NoError(t, vector.AppendFixed(deletes.Vecs[2], ts, false, mp))
			deletes.SetRowCount(1)

			require.NoError(t, filterBatch(data, deletes, 0, skipDeletes, false, mp))
			require.Equal(t, []types.Rowid{newRow, otherRow}, vector.MustFixedColWithTypeCheck[types.Rowid](data.Vecs[0]))
			require.Equal(t, key, data.Vecs[1].GetBytesAt(0))
			if skipDeletes {
				require.Empty(t, vector.MustFixedColWithTypeCheck[types.Rowid](deletes.Vecs[0]))
			} else {
				require.Equal(t, []types.Rowid{oldRow}, vector.MustFixedColWithTypeCheck[types.Rowid](deletes.Vecs[0]))
				require.Equal(t, key, deletes.Vecs[1].GetBytesAt(0))
				require.Equal(t, ts, vector.GetFixedAtNoTypeCheck[types.TS](deletes.Vecs[2], 0))
			}
		})
	}
}
