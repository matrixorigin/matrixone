// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCloneRewriteMergesWorkspaceRowDeletes(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()
	name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
	blockA := types.NewBlockidWithObjectID(name.ObjectId(), 0)
	blockB := types.NewBlockidWithObjectID(name.ObjectId(), 1)
	unrelated := types.RandomRowid()
	deleted := func(rows ...types.Rowid) *batch.Batch {
		b := batch.New([]string{catalog.Row_ID})
		t.Cleanup(func() { b.Clean(mp) })
		b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
		require.NoError(t, vector.AppendFixedList(b.Vecs[0], rows, nil, mp))
		b.SetRowCount(len(rows))
		return b
	}
	rowA := func(offset uint32) types.Rowid { return types.NewRowid(&blockA, offset) }
	inherited := deleted(rowA(1), rowA(3), types.NewRowid(&blockB, 2), unrelated)
	sibling := deleted(rowA(0))
	selected := deleted(rowA(4), rowA(5))
	ignored := deleted(rowA(6))
	txn := &Transaction{
		writes: []Entry{
			{typ: DELETE, tableId: 42, bat: inherited},
			{typ: DELETE, tableId: 43, bat: sibling},
			{typ: DELETE, tableId: 42, bat: selected},
			{typ: DELETE, tableId: 44, bat: ignored},
			{typ: INSERT, tableId: 42, bat: ignored},
			{typ: DELETE, tableId: 42, fileName: "flushed", bat: ignored},
			{typ: DELETE, tableId: 42}, // released/rolled-back entry
			{typ: DELETE, tableId: 42, bat: deleted()},
		},
		batchSelectList: map[*batch.Batch][]int64{selected: {0}},
	}
	// The original offsets are transaction-owned. A failed rewrite must not
	// mutate them while constructing the union, including spare capacity.
	pending := []int64{3, 1, 3, 99}
	first := cnObjectKey{tableID: 42, objectID: *name.ObjectId()}
	second := cnObjectKey{tableID: 43, objectID: *name.ObjectId()}
	objects := map[cnObjectKey]map[objectio.Blockid][]int64{
		first:  {blockA: pending[:3]},
		second: {blockA: {2}},
	}
	txn.mergeCloneRowDeletesLocked(objects)
	require.Equal(t, map[cnObjectKey]map[objectio.Blockid][]int64{
		first:  {blockA: {1, 3, 5}, blockB: {2}},
		second: {blockA: {0, 2}},
	}, objects,
		"identical physical RowIDs in sibling tables must retain separate visibility")
	require.Equal(t, []int64{3, 1, 3, 99}, pending)
	require.Equal(t, []types.Rowid{rowA(1), rowA(3), types.NewRowid(&blockB, 2), unrelated},
		vector.MustFixedColWithTypeCheck[types.Rowid](inherited.Vecs[0]))
	require.Equal(t, []int64{0}, txn.batchSelectList[selected])
}

func TestCloneRewriteRetirementAllocationFailureIsAtomic(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	proc := testutil.NewProcessWithMPool(t, "", mp)
	txn := &Transaction{proc: proc, batchSelectList: make(map[*batch.Batch][]int64)}
	var building, pinned *batch.Batch
	t.Cleanup(func() {
		if building != nil {
			building.Clean(mp)
		}
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		if pinned != nil {
			pinned.Clean(mp)
		}
	})
	original, other := types.RandomRowid(), types.RandomRowid()
	for _, rows := range [][]types.Rowid{{original}, {original, other}} {
		b := batch.NewOffHeap([]string{catalog.Row_ID, "pk"})
		building = b
		b.Vecs[0] = vector.NewOffHeapVecWithType(types.T_Rowid.ToType())
		b.Vecs[1] = vector.NewOffHeapVecWithType(types.T_int32.ToType())
		require.NoError(t, vector.AppendFixedList(b.Vecs[0], rows, nil, mp))
		for i := range rows {
			require.NoError(t, vector.AppendFixed(b.Vecs[1], int32(i), false, mp))
		}
		b.SetRowCount(len(rows))
		txn.appendWorkspaceEntryLocked(Entry{typ: DELETE, tableId: 42, bat: b})
		building = nil
	}
	full, mixed := txn.writes[0].bat, txn.writes[1].bat
	pinned = mixed
	txn.statementKeyPins.Store(&statementKeyPins{batches: map[*batch.Batch]*statementBatchPin{mixed: {refs: 1}}})
	// Leave less headroom than even the RowID column needs. The earlier
	// fully consumed entry must not retire before this pinned copy succeeds.
	filler, err := mp.Alloc(int(mp.Cap()-mp.CurrNB()-1), true)
	require.NoError(t, err)
	defer func() {
		if filler != nil {
			mp.Free(filler)
		}
	}()
	before := mp.CurrNB()
	objects := map[cnObjectKey]struct{}{{tableID: 42, objectID: *original.BorrowObjectID()}: {}}
	err = txn.retireCloneRowDeletesLocked(objects)
	require.Equal(t, mpool.AllocationFailureCapacity, mpool.AllocationFailureReasonOf(err))
	require.Same(t, full, txn.writes[0].bat)
	require.Same(t, mixed, txn.writes[1].bat)
	require.Equal(t, []types.Rowid{original, other}, vector.MustFixedColWithTypeCheck[types.Rowid](mixed.Vecs[0]))
	require.False(t, txn.statementKeyPins.Load().batches[mixed].detached)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
	require.Equal(t, before, mp.CurrNB(), "failed staging must release every temporary copy")
	mp.Free(filler)
	filler = nil
	require.NoError(t, txn.retireCloneRowDeletesLocked(objects))
	require.Nil(t, txn.writes[0].bat)
	require.Equal(t, []types.Rowid{other}, vector.MustFixedColWithTypeCheck[types.Rowid](txn.writes[1].bat.Vecs[0]))
	require.Equal(t, []int32{1}, vector.MustFixedColWithTypeCheck[int32](txn.writes[1].bat.Vecs[1]))
	require.Equal(t, []types.Rowid{original, other}, vector.MustFixedColWithTypeCheck[types.Rowid](mixed.Vecs[0]))
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
}

func TestCloneRewriteRetiresOnlyMaterializedRowDeletes(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned=%t", pinned), func(t *testing.T) {
			proc := testutil.NewProc(t)
			mp := proc.Mp()
			txn := &Transaction{proc: proc, batchSelectList: make(map[*batch.Batch][]int64)}
			var building *batch.Batch
			var pinnedBatches []*batch.Batch
			defer func() {
				if building != nil {
					building.Clean(mp)
				}
				for i := range txn.writes {
					txn.releaseWorkspaceEntryBatchLocked(i)
				}
				for _, b := range pinnedBatches {
					b.Clean(mp)
				}
				require.Zero(t, mp.CurrNB())
			}()
			original := types.RandomRowid()
			unrelated := types.RandomRowid()
			row := func(base types.Rowid, offset uint32) types.Rowid {
				return types.NewRowid(base.BorrowBlockID(), offset)
			}
			write := func(table uint64, rows ...types.Rowid) *batch.Batch {
				b := batch.New([]string{catalog.Row_ID, "pk"})
				building = b
				b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
				b.Vecs[1] = vector.NewVec(types.T_int32.ToType())
				require.NoError(t, vector.AppendFixedList(b.Vecs[0], rows, nil, mp))
				for _, r := range rows {
					require.NoError(t, vector.AppendFixed(b.Vecs[1], int32(r.GetRowOffset()), false, mp))
				}
				b.SetRowCount(len(rows))
				txn.appendWorkspaceEntryLocked(Entry{typ: DELETE, tableId: table, bat: b})
				building = nil
				return b
			}
			full := write(42, row(original, 1))
			mixedRows := []types.Rowid{row(original, 3), row(unrelated, 7), row(unrelated, 4), row(unrelated, 9)}
			mixed := write(42, mixedRows...)
			sibling := write(43, row(original, 5))
			txn.batchSelectList[mixed] = []int64{2}
			if pinned {
				txn.statementKeyPins.Store(&statementKeyPins{batches: map[*batch.Batch]*statementBatchPin{
					full: {refs: 1}, mixed: {refs: 1},
				}})
				// Simulate the last reader releasing its detached snapshots.
				pinnedBatches = []*batch.Batch{full, mixed}
			}
			objects := map[cnObjectKey]struct{}{{tableID: 42, objectID: *original.BorrowObjectID()}: {}}
			require.NoError(t, txn.retireCloneRowDeletesLocked(objects))
			require.Nil(t, txn.writes[0].bat)
			remaining := txn.writes[1].bat
			require.Equal(t, []types.Rowid{row(unrelated, 7), row(unrelated, 9)},
				vector.MustFixedColWithTypeCheck[types.Rowid](remaining.Vecs[0]),
				"remaining delete RowIDs must not be renumbered")
			require.Equal(t, []int32{7, 9}, vector.MustFixedColWithTypeCheck[int32](remaining.Vecs[1]))
			require.Same(t, sibling, txn.writes[2].bat)
			require.Equal(t, []types.Rowid{row(original, 5)}, vector.MustFixedColWithTypeCheck[types.Rowid](sibling.Vecs[0]))
			require.Empty(t, txn.batchSelectList)
			require.NoError(t, txn.checkWorkspaceAccountingLocked())
			require.Equal(t, 3, txn.approximateInMemDeleteCnt)
			if pinned {
				require.NotSame(t, mixed, remaining)
				require.Equal(t, mixedRows, vector.MustFixedColWithTypeCheck[types.Rowid](mixed.Vecs[0]))
				require.Equal(t, []types.Rowid{row(original, 1)}, vector.MustFixedColWithTypeCheck[types.Rowid](full.Vecs[0]))
				require.True(t, txn.statementKeyPins.Load().batches[full].detached)
				require.True(t, txn.statementKeyPins.Load().batches[mixed].detached)
			} else {
				require.Same(t, mixed, remaining)
			}
			// Repeated maintenance must neither consume unrelated rows nor
			// change accounting after the old object has been retired.
			require.NoError(t, txn.retireCloneRowDeletesLocked(objects))
			require.NoError(t, txn.checkWorkspaceAccountingLocked())
			require.Equal(t, 3, txn.approximateInMemDeleteCnt)
		})
	}
}
