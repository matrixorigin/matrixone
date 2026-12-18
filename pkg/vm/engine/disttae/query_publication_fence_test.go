// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mocklock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/stretchr/testify/require"
)

type queryPublicationFenceExecutor struct {
	executor.SQLExecutor
	read func(context.Context, string, executor.Options) (executor.Result, error)
}

func (e queryPublicationFenceExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	return e.read(ctx, sql, opts)
}

func TestQueryPublicationSourceFence(t *testing.T) {
	const owner = 7
	const logicalID = 1101
	ctx := defines.AttachAccountId(t.Context(), owner)

	for _, test := range []struct {
		name       string
		rows       int
		wrongOwner bool
		keyTable   string
		nullRowID  bool
		nullKey    bool
		advance    bool
		readError  error
		writeError bool
		write      bool
		wantFound  bool
		wantError  uint16
	}{
		{name: "legacy row absent"},
		{name: "probe different owner", rows: 1, wrongOwner: true},
		{name: "probe different table", rows: 1, keyTable: "other_table"},
		{name: "probe duplicates across batches", rows: 2},
		{name: "probe null physical row ID", rows: 1, nullRowID: true},
		{name: "probe null full primary key", rows: 1, nullKey: true},
		{name: "register different owner", rows: 1, wrongOwner: true, write: true, wantError: moerr.ErrTxnNeedRetryWithDefChanged},
		{name: "register different table", rows: 1, keyTable: "other_table", write: true, wantError: moerr.ErrTxnNeedRetryWithDefChanged},
		{name: "register duplicates across batches", rows: 2, write: true, wantError: moerr.ErrTxnNeedRetryWithDefChanged},
		{name: "register null physical row ID", rows: 1, nullRowID: true, write: true, wantError: moerr.ErrTxnNeedRetryWithDefChanged},
		{name: "register null full primary key", rows: 1, nullKey: true, write: true, wantError: moerr.ErrTxnNeedRetryWithDefChanged},
		{name: "snapshot advanced during read", rows: 1, advance: true, wantError: moerr.ErrTxnNeedRetry},
		{name: "read failure", readError: errors.New("index read failed")},
		{name: "write failure", rows: 1, write: true, writeError: true},
		{name: "probe uses no writes", rows: 1, wantFound: true},
		{name: "backfill an absent source key", write: true, wantFound: true},
		{name: "register exact tuple", rows: 1, write: true, wantFound: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			service := t.Name()
			rt := runtime.DefaultRuntime()
			runtime.SetupServiceBasedRuntime(service, rt)
			colexec.NewServer(service)
			eng := &Engine{service: service, packerPool: fileservice.NewPool(1, types.NewPacker, (*types.Packer).Reset, (*types.Packer).Close)}
			eng.catalog.Store(cache.NewCatalog())
			op, txn := newResetTxnForTest(t, eng)
			initial := timestamp.Timestamp{PhysicalTime: 5}
			op.SetSnapshotTS(initial)
			t.Cleanup(func() { cleanTxnWritesForTest(txn) })
			locks := mocklock.NewMockLockService(gomock.NewController(t))
			locks.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
			txn.proc.Base.LockService = locks
			txn.tnStores = []DNStore{catalogCreateTNStoreForTest()}
			systemDB := &txnDatabase{op: op, databaseId: catalog.MO_CATALOG_ID, databaseName: catalog.MO_CATALOG}
			txn.databaseOps.addCreateDatabase(genDatabaseKey(0, catalog.MO_CATALOG), 0, systemDB)
			txn.tableCache.Store(genTableKey(0, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME, catalog.MO_CATALOG_ID, catalog.MO_CATALOG),
				&txnTableDelegate{origin: &txnTable{db: systemDB}})
			db := &txnDatabase{op: op, databaseId: 10, databaseName: "same_db"}
			rowID := types.Rowid{1, 2, 3}
			key := types.NewPacker()
			defer key.Close()
			if test.wrongOwner {
				key.EncodeUint32(owner + 1)
			} else {
				key.EncodeUint32(owner)
			}
			key.EncodeStringType([]byte(db.databaseName))
			keyTable := test.keyTable
			if keyTable == "" {
				keyTable = "same_table"
			}
			key.EncodeStringType([]byte(keyTable))
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, queryPublicationFenceExecutor{
				read: func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
					account, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Zero(t, account)
					require.Equal(t, op, opts.Txn())
					require.True(t, opts.DisableIncrStatement())
					require.Equal(t, "select __mo_rowid, __mo_index_pri_col from mo_catalog.__mo_index_unique_mo_tables_logical_id where __mo_index_idx_col between 1101 and 1101 limit 2", sql)
					if test.readError != nil {
						return executor.Result{}, test.readError
					}
					if test.advance {
						op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: 10})
					}
					res := executor.NewResult(txn.proc.Mp())
					for range test.rows {
						b := batch.NewWithSize(2)
						b.Vecs[0], b.Vecs[1] = vector.NewVec(types.T_Rowid.ToType()), vector.NewVec(types.T_varchar.ToType())
						require.NoError(t, vector.AppendFixed(b.Vecs[0], rowID, test.nullRowID, res.Mp))
						require.NoError(t, vector.AppendBytes(b.Vecs[1], key.Bytes(), test.nullKey, res.Mp))
						b.SetRowCount(1)
						res.Batches = append(res.Batches, b)
					}
					return res, nil
				},
			})
			if test.writeError {
				writeCtx, cancel := context.WithCancel(txn.proc.Ctx)
				cancel()
				txn.proc.Ctx = writeCtx
			}
			found, err := QueryPublicationSourceFence(ctx, db, "same_table", logicalID, test.write)
			require.Equal(t, test.wantFound, found)
			switch {
			case test.wantError != 0:
				require.True(t, moerr.IsMoErrCode(err, test.wantError), "%v", err)
			case test.readError != nil:
				require.ErrorIs(t, err, test.readError)
			case test.writeError:
				require.ErrorIs(t, err, context.Canceled)
			default:
				require.NoError(t, err)
			}
			if !test.write || err != nil {
				require.Empty(t, txn.writes)
				require.True(t, txn.queryPublicationSnapshot.IsEmpty())
				return
			}
			require.Len(t, txn.writes, test.rows+1)
			if test.rows == 1 {
				old := txn.writes[0]
				require.Equal(t, DELETE, old.typ)
				require.Equal(t, rowID, vector.GetFixedAtNoTypeCheck[types.Rowid](old.bat.Vecs[0], 0))
			}
			updated := txn.writes[test.rows]
			require.Equal(t, INSERT, updated.typ)
			for _, entry := range txn.writes {
				require.Equal(t, uint64(catalog.MO_TABLES_LOGICAL_ID_INDEX_ID), entry.tableId)
				require.Equal(t, 1, entry.bat.RowCount())
				require.Equal(t, uint64(logicalID), vector.GetFixedAtNoTypeCheck[uint64](entry.bat.Vecs[1], 0))
			}
			require.Equal(t, key.Bytes(), updated.bat.Vecs[2].GetBytesAt(0))
			require.True(t, txn.queryPublicationSnapshot.Equal(initial))
			require.NoError(t, txn.transferTombstonesByCommit(ctx))
			op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: 8})
			require.True(t, moerr.IsMoErrCode(txn.transferTombstonesByCommit(ctx), moerr.ErrTxnNeedRetryWithDefChanged))
		})
	}
}

func TestDropTableLogicalIdIndexOwnership(t *testing.T) {
	const owner, logicalID, databaseID = 7, 1101, 10
	const database, tableA, tableB = "app_db", "table_a", "table_b"
	const tableAID, tableBID = 10001, 10002
	indexSQL := "select __mo_rowid, __mo_index_pri_col from mo_catalog.__mo_index_unique_mo_tables_logical_id where __mo_index_idx_col between 1101 and 1101 limit 2"
	rowA, rowB := types.Rowid{1, 2, 3}, types.Rowid{4, 5, 6}
	for _, test := range []struct {
		name      string
		indexRows []string
		rowID     types.Rowid
		nullID    bool
		nullKey   bool
		wantError bool
	}{
		{name: "unique foreign owner", indexRows: []string{tableB}, rowID: rowB},
		{name: "missing key"},
		{name: "duplicates with mixed owners", indexRows: []string{tableB, tableA}, rowID: rowB, wantError: true},
		{name: "null row ID", indexRows: []string{tableA}, rowID: rowA, nullID: true, wantError: true},
		{name: "zero row ID", indexRows: []string{tableA}, wantError: true},
		{name: "null full primary key", indexRows: []string{tableA}, rowID: rowA, nullKey: true, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			service := t.Name()
			rt := runtime.DefaultRuntime()
			runtime.SetupServiceBasedRuntime(service, rt)
			colexec.NewServer(service)
			eng := &Engine{service: service, packerPool: fileservice.NewPool(1, types.NewPacker, (*types.Packer).Reset, (*types.Packer).Close)}
			eng.catalog.Store(cache.NewCatalog())
			op, txn := newResetTxnForTest(t, eng)
			t.Cleanup(func() { cleanTxnWritesForTest(txn) })
			txn.tablesInVain = make(map[uint64]int)
			txn.tnStores = []DNStore{catalogCreateTNStoreForTest()}
			locks := mocklock.NewMockLockService(gomock.NewController(t))
			locks.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
			txn.proc.Base.LockService = locks
			systemDB := &txnDatabase{op: op, databaseId: catalog.MO_CATALOG_ID, databaseName: catalog.MO_CATALOG}
			txn.databaseOps.addCreateDatabase(genDatabaseKey(0, catalog.MO_CATALOG), 0, systemDB)
			for _, table := range []string{catalog.MO_TABLES, catalog.MO_COLUMNS, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME} {
				txn.tableCache.Store(genTableKey(0, table, catalog.MO_CATALOG_ID, catalog.MO_CATALOG),
					&txnTableDelegate{origin: &txnTable{db: systemDB}})
			}
			db := &txnDatabase{op: op, databaseId: databaseID, databaseName: database}
			for _, table := range []struct {
				name string
				id   uint64
			}{{tableA, tableAID}, {tableB, tableBID}} {
				txn.tableCache.Store(genTableKey(owner, table.name, databaseID, database), &txnTableDelegate{
					origin: &txnTable{db: db, tableName: table.name, tableId: table.id, logicalId: logicalID,
						tableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", OriginName: "id"}}}},
				})
			}

			appTableRows := map[string]types.Rowid{
				fmt.Sprintf(catalog.MoTablesRowidQueryFormat, owner, "'"+database+"'", "'"+tableA+"'"):             rowA,
				fmt.Sprintf(catalog.MoTablesRowidQueryFormat, owner, "'"+database+"'", "'"+tableB+"'"):             rowB,
				fmt.Sprintf(catalog.MoColumnsRowidsQueryFormat, owner, "'"+database+"'", "'"+tableA+"'", tableAID): {7},
				fmt.Sprintf(catalog.MoColumnsRowidsQueryFormat, owner, "'"+database+"'", "'"+tableB+"'", tableBID): {8},
			}
			key := types.NewPacker()
			defer key.Close()
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, queryPublicationFenceExecutor{
				read: func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
					require.Equal(t, op, opts.Txn())
					res := executor.NewResult(txn.proc.Mp())
					if sql == indexSQL {
						for _, indexTable := range test.indexRows {
							b := batch.NewWithSize(2)
							res.Batches = append(res.Batches, b)
							b.Vecs[0], b.Vecs[1] = vector.NewVec(types.T_Rowid.ToType()), vector.NewVec(types.T_varchar.ToType())
							key.Reset()
							key.EncodeUint32(owner)
							key.EncodeStringType([]byte(database))
							key.EncodeStringType([]byte(indexTable))
							require.NoError(t, vector.AppendFixed(b.Vecs[0], test.rowID, test.nullID, res.Mp))
							require.NoError(t, vector.AppendBytes(b.Vecs[1], key.Bytes(), test.nullKey, res.Mp))
							b.SetRowCount(1)
						}
						return res, nil
					}
					row, ok := appTableRows[sql]
					require.True(t, ok, "unexpected query: %s", sql)
					b := batch.NewWithSize(1)
					res.Batches = append(res.Batches, b)
					b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
					require.NoError(t, vector.AppendFixed(b.Vecs[0], row, false, res.Mp))
					b.SetRowCount(1)
					return res, nil
				},
			})
			ctx := defines.AttachAccountId(t.Context(), owner)
			err := db.Delete(ctx, tableA)
			if test.wantError {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
				require.Empty(t, txn.writes)
				require.Empty(t, txn.tablesInVain)
				return
			}
			require.NoError(t, err)
			require.Len(t, txn.writes, 2)
			require.Equal(t, uint64(catalog.MO_TABLES_ID), txn.writes[0].tableId)
			require.Equal(t, uint64(catalog.MO_COLUMNS_ID), txn.writes[1].tableId)
			if len(test.indexRows) == 0 {
				return
			}
			// The former foreign mapping can still be cleaned up by its owner.
			require.NoError(t, db.Delete(ctx, tableB))
			require.Len(t, txn.writes, 5)
			tombstone := txn.writes[4]
			require.Equal(t, DELETE, tombstone.typ)
			require.Equal(t, uint64(catalog.MO_TABLES_LOGICAL_ID_INDEX_ID), tombstone.tableId)
			require.Equal(t, rowB, vector.GetFixedAtNoTypeCheck[types.Rowid](tombstone.bat.Vecs[0], 0))
			require.Equal(t, uint64(logicalID), vector.GetFixedAtNoTypeCheck[uint64](tombstone.bat.Vecs[1], 0))
		})
	}
}
