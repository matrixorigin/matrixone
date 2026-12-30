// Copyright 2026 Matrix Origin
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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/stretchr/testify/require"
)

func TestTableMetaReaderCloneTailOwnership(t *testing.T) {
	for _, cancelDelivery := range []bool{false, true} {
		name := "close before delivery"
		if cancelDelivery {
			name = "cancelled delivery"
		}
		t.Run(name, func(t *testing.T) {
			txn, _, fs, table := newCloneTailFixture(t)
			mp := txn.proc.Mp()
			state := newTestMaterializedSnapshotPartitionState(t, mp, []testMaterializedSnapshotRow{
				{rowID: buildTestMaterializedSnapshotRowID(t, 0), ts: types.BuildTS(1, 0), id: 1, payload: 10},
				{rowID: buildTestMaterializedSnapshotRowID(t, 1), ts: types.BuildTS(3, 0), id: 2, payload: 20},
			})
			reader := &TableMetaReader{table: table, fs: fs, snapshot: types.BuildTS(2, 0),
				txnOffset: len(txn.writes), pState: state}
			defer reader.Close()
			out := colexec.AllocCNS3ResultBat(false)
			defer out.Clean(mp)
			before := mp.CurrNB()
			_, err := reader.ReadForClone(t.Context(), mp, out)
			require.NoError(t, err)
			keys, payloads := make([]int64, 0, 1), make([]int64, 0, 1)
			for _, bat := range reader.cloneTail.data {
				keys = append(keys, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
				payloads = append(payloads, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[1])...)
			}
			require.Equal(t, []int64{1}, keys)
			require.Equal(t, []int64{10}, payloads)
			require.True(t, out.IsEmpty(), "small rows are held for transaction delivery, not encoded as object stats")
			if cancelDelivery {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, reader.FlushCloneTail(ctx, table), context.Canceled)
			} else {
				require.NoError(t, reader.Close())
			}
			require.Equal(t, before, mp.CurrNB(), "unpublished row batches retain no memory after close/cancel")
		})
	}
}

func TestClonedTombstoneRowsRetainRegisteredObjectReferences(t *testing.T) {
	txn, _, _, table := newCloneTailFixture(t)
	defer func() {
		txn.Lock()
		defer txn.Unlock()
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		txn.writes = nil
	}()
	table.extraInfo = &api.SchemaExtra{}
	mp := txn.proc.Mp()
	shared, rewritten := types.RandomRowid(), types.RandomRowid()
	input := newDeleteBatchForTest(t, txn.proc, []int64{10, 20})
	defer input.Clean(mp)
	input.Vecs[0].Free(mp)
	input.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	require.NoError(t, vector.AppendFixed(input.Vecs[0], shared, false, mp))
	require.NoError(t, vector.AppendFixed(input.Vecs[0], rewritten, false, mp))
	require.ErrorContains(t, table.writeClonedTombstoneRows(t.Context(), input), "requires a clone transaction")
	txn.SetCloneTxn(1)
	txn.registerCNObjects(*shared.BorrowObjectID(), 1, table.tableId,
		nil, table.db.databaseName, table.tableName, 0, false)
	// An identically named object in another table does not authorize its delete.
	txn.registerCNObjects(*rewritten.BorrowObjectID(), 1, table.tableId+1,
		nil, table.db.databaseName, "other", 0, false)
	require.NoError(t, table.writeClonedTombstoneRows(t.Context(), input))
	var deleted []types.Rowid
	txn.ForEachTableWrites(table.db.databaseId, table.tableId, len(txn.writes), func(entry Entry) {
		if entry.typ == DELETE && entry.fileName == "" {
			deleted = append(deleted, vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.Vecs[0])...)
		}
	})
	require.Equal(t, []types.Rowid{shared}, deleted)
	require.Equal(t, []types.Rowid{shared, rewritten}, vector.MustFixedColWithTypeCheck[types.Rowid](input.Vecs[0]),
		"workspace filtering must not mutate the caller's rows")
}

func TestCloneImportedObjectsPrecedeRowDeletes(t *testing.T) {
	for _, clone := range []bool{false, true} {
		name := "ordinary DML"
		if clone {
			name = "clone"
		}
		t.Run(name, func(t *testing.T) {
			txn := &Transaction{statementID: 1,
				writes: []Entry{
					{typ: INSERT, databaseId: 7, fileName: "new rows"},
					{typ: DELETE, databaseId: 7, fileName: "row deletes"},
					{typ: INSERT, databaseId: 7, fileName: "source", cloneSourceObjects: clone},
					{typ: ALTER, databaseId: 7, fileName: "schema"},
					{typ: INSERT, databaseId: 1, tableId: 1, fileName: "catalog"},
				}}
			txn.isCloneTxn.Store(clone)
			require.NoError(t, txn.adjustUpdateOrderLocked(0))
			var sequence []string
			for _, entry := range txn.writes {
				sequence = append(sequence, entry.fileName)
			}
			if clone {
				require.Equal(t, []string{"catalog", "schema", "source", "row deletes", "new rows"}, sequence)
			} else {
				require.Equal(t, []string{"catalog", "schema", "row deletes", "new rows", "source"}, sequence)
			}
		})
	}
}

func newCloneTailFixture(t *testing.T) (*Transaction, *Engine, fileservice.FileService, *txnTable) {
	t.Helper()
	colexec.NewServer("")
	txn := newTransactionWithActivePKTableForTest(t, "a")
	t.Cleanup(txn.proc.Free)
	t.Cleanup(func() {
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		txn.writes = nil
	})
	e := txn.engine
	e.cloneTxnCache = newCloneTxnCache()
	fs, err := colexec.GetSharedFSFromProc(txn.proc)
	require.NoError(t, err)
	e.fs = fs
	txn.tnStores = []DNStore{{}}
	txn.cnObjsSummary = make(map[uint64]map[types.Objectid]Summary)
	txn.deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
	db := txn.databaseOps.existAndActive(genDatabaseKey(1, "db"))
	table := &txnTable{accountId: 1, tableId: 46, tableName: "clone_tail", db: db, eng: e,
		tableDef: &pbplan.TableDef{Cols: []*pbplan.ColDef{
			{Name: "a", Seqnum: 0, Typ: pbplan.Type{Id: int32(types.T_int64)}, Primary: true},
			{Name: "v", Seqnum: 1, Typ: pbplan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.Row_ID, Seqnum: 2, Typ: pbplan.Type{Id: int32(types.T_Rowid)}},
		}, Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "a"}},
	}
	table.proc.Store(txn.proc)
	txn.tableOps.addCreateTable(genTableKey(1, "clone_tail", 7, "db"), 0, table)
	op := txn.op.(*mock_frontend.MockTxnOperator)
	op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	op.EXPECT().IsSnapOp().Return(false).AnyTimes()
	return txn, e, fs, table
}

// The final commit ordering is deliberately different from Adjust for a
// single UPDATE statement. It must preserve the chronology of catalog DDL
// and old-schema writes while admitting any late imported source objects.
func cloneCommitLiveTestBatch() *batch.Batch {
	b := batch.NewWithSize(0)
	b.SetRowCount(1)
	return b
}

func TestCloneCommitAttachmentOrder(t *testing.T) {
	txn := &Transaction{statementID: 3, writes: []Entry{
		{typ: INSERT, tableId: 1, fileName: "create source"},
		{typ: INSERT, accountId: 0, databaseId: 7, tableId: 8, fileName: "old schema rows"},
		{typ: ALTER, accountId: 0, databaseId: 7, tableId: 8, fileName: "rename column"},
		{typ: DELETE, tableId: 1, fileName: "rename old name"},
		{typ: INSERT, tableId: 1, fileName: "reuse old name"},
		{typ: DELETE, accountId: 0, databaseId: 7, tableId: 9, fileName: "inherited delete"},
		{typ: INSERT, accountId: 1, databaseId: 7, tableId: 9, cloneSourceObjects: true, fileName: "other tenant attachment"},
		{typ: INSERT, accountId: 0, databaseId: 7, tableId: 9, cloneSourceObjects: true, fileName: "late attachment"},
		{typ: INSERT, accountId: 0, databaseId: 7, tableId: 9, fileName: "new rows"},
	}}
	for i := range txn.writes {
		txn.writes[i].bat = cloneCommitLiveTestBatch()
	}
	txn.orderCloneCommitAttachmentsLocked()
	names := func() []string {
		v := make([]string, 0, len(txn.writes))
		for _, e := range txn.writes {
			v = append(v, e.fileName)
		}
		return v
	}
	want := []string{"create source", "old schema rows", "rename column", "rename old name", "reuse old name", "late attachment", "inherited delete", "other tenant attachment", "new rows"}
	require.Equal(t, want, names())
	// The operation is idempotent once attachments precede their deletes.
	txn.orderCloneCommitAttachmentsLocked()
	require.Equal(t, want, names())
}

func TestCloneCommitAttachmentOrderPermutations(t *testing.T) {
	entries := []Entry{
		{typ: INSERT, tableId: 1, fileName: "catalog insert"},
		{typ: DELETE, tableId: 1, fileName: "catalog delete"},
		{typ: ALTER, accountId: 0, databaseId: 7, tableId: 8, fileName: "alter"},
		{typ: INSERT, accountId: 0, databaseId: 7, tableId: 8, cloneSourceObjects: true, fileName: "source A"},
		{typ: DELETE, accountId: 0, databaseId: 7, tableId: 8, fileName: "delete A"},
		{typ: INSERT, accountId: 0, databaseId: 7, tableId: 9, cloneSourceObjects: true, fileName: "source B"},
		{typ: DELETE, accountId: 0, databaseId: 7, tableId: 9, fileName: "delete B"},
	}
	cases := 0
	var permute func(int)
	permute = func(n int) {
		if n < len(entries) {
			for j := n; j < len(entries); j++ {
				entries[n], entries[j] = entries[j], entries[n]
				permute(n + 1)
				entries[n], entries[j] = entries[j], entries[n]
			}
			return
		}
		cases++
		txn := &Transaction{statementID: 3, writes: append([]Entry(nil), entries...)}
		for i := range txn.writes {
			txn.writes[i].bat = cloneCommitLiveTestBatch()
		}
		txn.orderCloneCommitAttachmentsLocked()

		// Independently check conservation, required object dependency, and
		// the unchanged relative order of every non-moved entry.
		positions := make(map[string]int)
		for i, e := range txn.writes {
			_, duplicate := positions[e.fileName]
			require.False(t, duplicate)
			positions[e.fileName] = i
		}
		require.Len(t, positions, len(entries))
		require.Less(t, positions["source A"], positions["delete A"])
		require.Less(t, positions["source B"], positions["delete B"])
		original := make(map[string]int)
		for i, e := range entries {
			original[e.fileName] = i
		}
		isMoved := func(e Entry) bool {
			return e.fileName == "source A" && original["source A"] > original["delete A"] ||
				e.fileName == "source B" && original["source B"] > original["delete B"]
		}
		previous := -1
		for _, e := range entries {
			if !isMoved(e) {
				require.Greater(t, positions[e.fileName], previous)
				previous = positions[e.fileName]
			}
		}

		before := append([]Entry(nil), txn.writes...)
		txn.orderCloneCommitAttachmentsLocked()
		require.Equal(t, before, txn.writes)
	}
	permute(0)
	require.Equal(t, 5040, cases)
}

func TestCloneCommitSpilledDeletesOrder(t *testing.T) {
	oldDelete := cloneCommitLiveTestBatch()
	txn := &Transaction{statementID: 3, writes: []Entry{
		{typ: INSERT, tableId: 1, fileName: "create source"},
		{typ: INSERT, databaseId: 7, tableId: 8, note: "old rows"},
		{typ: ALTER, databaseId: 7, tableId: 8, note: "rename"},
		{typ: DELETE, tableId: 1, note: "catalog remove"},
		{typ: INSERT, tableId: 1, note: "catalog reuse"},
		{typ: INSERT, databaseId: 7, tableId: 8, note: "new rows A"},
		{typ: INSERT, databaseId: 7, tableId: 8, fileName: "attachment", cloneSourceObjects: true},
		{typ: INSERT, databaseId: 7, tableId: 9, note: "new rows B"},
		{typ: INSERT, accountId: 1, databaseId: 7, tableId: 8, note: "other tenant"},
		{typ: DELETE, databaseId: 7, tableId: 8, fileName: "old delete", bat: oldDelete},
		{typ: DELETE, databaseId: 7, tableId: 8, fileName: "new delete A", bat: cloneCommitLiveTestBatch()},
		{typ: DELETE, databaseId: 7, tableId: 9, fileName: "new delete B", bat: cloneCommitLiveTestBatch()},
	}}
	for i := range txn.writes {
		if txn.writes[i].bat == nil {
			txn.writes[i].bat = cloneCommitLiveTestBatch()
		}
	}
	old := map[*batch.Batch]struct{}{oldDelete: {}}
	names := func() []string {
		var result []string
		for _, e := range txn.writes {
			if e.note != "" {
				result = append(result, e.note)
			} else {
				result = append(result, e.fileName)
			}
		}
		return result
	}
	txn.orderCloneCommitSpilledDeletesLocked(old)
	require.Equal(t, []string{"create source", "old rows", "rename", "catalog remove", "catalog reuse", "new delete A", "new rows A", "attachment", "new delete B", "new rows B", "other tenant", "old delete"}, names())
	txn.orderCloneCommitAttachmentsLocked()
	require.Equal(t, []string{"create source", "old rows", "rename", "catalog remove", "catalog reuse", "attachment", "new delete A", "new rows A", "new delete B", "new rows B", "other tenant", "old delete"}, names())
}

func TestCloneCommitSpilledDeletesOrderPermutations(t *testing.T) {
	prefix := []Entry{
		{typ: INSERT, databaseId: 7, tableId: 8, note: "row A1"},
		{typ: ALTER, databaseId: 7, tableId: 8, note: "alter A"},
		{typ: INSERT, databaseId: 7, tableId: 8, note: "row A2"},
		{typ: INSERT, tableId: 1, note: "catalog insert"},
		{typ: DELETE, tableId: 1, note: "catalog delete"},
		{typ: INSERT, databaseId: 7, tableId: 8, cloneSourceObjects: true, note: "source A"},
		{typ: INSERT, accountId: 1, databaseId: 7, tableId: 8, note: "row B"},
	}
	a := Entry{typ: DELETE, databaseId: 7, tableId: 8, fileName: "tomb A", note: "tomb A", bat: cloneCommitLiveTestBatch()}
	b := Entry{typ: DELETE, accountId: 1, databaseId: 7, tableId: 8, fileName: "tomb B", note: "tomb B", bat: cloneCommitLiveTestBatch()}
	cases := 0
	var permute func(int)
	permute = func(n int) {
		if n < len(prefix) {
			for j := n; j < len(prefix); j++ {
				prefix[n], prefix[j] = prefix[j], prefix[n]
				permute(n + 1)
				prefix[n], prefix[j] = prefix[j], prefix[n]
			}
			return
		}
		for _, suffix := range [][]Entry{{a, b}, {b, a}} {
			cases++
			writes := append(append([]Entry(nil), prefix...), suffix...)
			txn := &Transaction{statementID: 4, writes: writes}
			for i := range txn.writes {
				if txn.writes[i].bat == nil {
					txn.writes[i].bat = cloneCommitLiveTestBatch()
				}
			}
			txn.orderCloneCommitSpilledDeletesLocked(nil)

			positions := make(map[string]int, len(writes))
			for i, e := range txn.writes {
				_, duplicate := positions[e.note]
				require.False(t, duplicate)
				positions[e.note] = i
			}
			require.Len(t, positions, len(writes))
			// Every entry in the old workspace keeps relative order,
			// including both catalog changes and the prior ALTER.
			last := -1
			for _, e := range prefix {
				require.Greater(t, positions[e.note], last)
				last = positions[e.note]
			}
			// The final-schema tombstone cannot move across the ALTER,
			// and it must precede every ordinary final-schema INSERT.
			require.Greater(t, positions["tomb A"], positions["alter A"])
			for _, name := range []string{"row A1", "row A2"} {
				if positions[name] > positions["alter A"] {
					require.Less(t, positions["tomb A"], positions[name])
				}
			}
			require.Less(t, positions["tomb B"], positions["row B"])
		}
	}
	permute(0)
	require.Equal(t, 10080, cases)
}

// Unlike main, 4.2 retains nil and zero-row batches for retired workspace slots. They
// must neither introduce a dependency nor reset a live relation's barrier.
func TestCloneCommitRetiredWorkspaceSlots(t *testing.T) {
	live := func(typ int, note string) Entry {
		return Entry{typ: typ, databaseId: 7, tableId: 8, note: note, bat: cloneCommitLiveTestBatch()}
	}
	retired := func(e Entry) Entry {
		e.bat = nil
		return e
	}
	empty := func(e Entry) Entry {
		e.bat = batch.NewWithSize(0)
		return e
	}
	attach := live(INSERT, "attachment")
	attach.cloneSourceObjects = true
	row := live(INSERT, "row")
	deleteRow := live(DELETE, "delete")
	alter := live(ALTER, "alter")
	tomb := live(DELETE, "tomb")
	tomb.fileName = "new tombstone"
	for _, tc := range []struct {
		name     string
		in, want []Entry
		spill    bool
	}{
		{"retired delete", []Entry{retired(deleteRow), row, attach}, []Entry{retired(deleteRow), row, attach}, false},
		{"retired attachment", []Entry{deleteRow, row, retired(attach)}, []Entry{deleteRow, row, retired(attach)}, false},
		{"retired alter", []Entry{row, retired(alter), tomb}, []Entry{tomb, row, retired(alter)}, true},
		{"retired insert", []Entry{retired(row), tomb}, []Entry{retired(row), tomb}, true},
		{"empty retired delete", []Entry{empty(deleteRow), row, attach}, []Entry{empty(deleteRow), row, attach}, false},
		{"empty retired attachment", []Entry{deleteRow, row, empty(attach)}, []Entry{deleteRow, row, empty(attach)}, false},
		{"empty retired alter", []Entry{row, empty(alter), tomb}, []Entry{tomb, row, empty(alter)}, true},
		{"empty retired insert", []Entry{empty(row), tomb}, []Entry{empty(row), tomb}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := &Transaction{writes: append([]Entry(nil), tc.in...)}
			if tc.spill {
				txn.orderCloneCommitSpilledDeletesLocked(nil)
			} else {
				txn.orderCloneCommitAttachmentsLocked()
			}
			require.Equal(t, tc.want, txn.writes)
		})
	}
}
