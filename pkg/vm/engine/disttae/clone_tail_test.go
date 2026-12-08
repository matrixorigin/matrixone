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
