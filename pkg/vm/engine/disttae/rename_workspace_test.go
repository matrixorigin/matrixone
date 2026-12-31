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
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func newWorkspaceRenameFixture(t *testing.T) (*Transaction, *Engine, *issue25590PostPersistFailFS, *txnTable) {
	t.Helper()
	rt := moruntime.ServiceRuntime("")
	previous, present := rt.GetGlobalVariables(moruntime.ColexecServer)
	// Capture the fixture's server even if a later setup assertion fails.
	defer func() {
		server, _ := rt.GetGlobalVariables(moruntime.ColexecServer)
		t.Cleanup(func() {
			if present {
				rt.SetGlobalVariables(moruntime.ColexecServer, previous)
			} else {
				rt.CompareAndDeleteGlobalVariables(moruntime.ColexecServer, server)
			}
		})
	}()
	return newR32MaterializingFixture(t)
}

func prepareWorkspaceRename(t *testing.T, txn *Transaction, table *txnTable, catalogError *error) {
	t.Helper()
	table.db.accountId = table.accountId
	table.eng = txn.engine
	table.logicalId = table.tableId
	table.relKind = catalog.SystemOrdinaryRel
	table.extraInfo = &api.SchemaExtra{}
	primary := &engine.ConstraintDef{Cts: []engine.Constraint{
		&engine.PrimaryKeyDef{Pkey: table.tableDef.Pkey},
	}}
	var err error
	table.constraint, err = primary.MarshalBinary()
	require.NoError(t, err)
	table.defs = append(engine.PlanColsToExeCols(table.tableDef.Cols[:2]), primary,
		&engine.PropertiesDef{Properties: []engine.Property{{Key: catalog.SystemRelAttr_Kind, Value: table.relKind}}})
	txn.engine.packerPool = fileservice.NewPool(1, types.NewPacker, (*types.Packer).Reset, (*types.Packer).Close)
	t.Cleanup(func() {
		txn.Lock()
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		txn.Unlock()
		txn.closeWorkspaceAllocation()
	})

	// Serve catalog row IDs at the internal SQL boundary. The real ALTER
	// publishes the catalog operations, writes, and rollback callbacks.
	resultMP := newResultOwnershipMPool(t)
	exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "`"+catalog.MO_TABLES+"`"):
			return newRowIDResult(t, resultMP, types.RandomRowid()), nil
		case strings.Contains(sql, "`"+catalog.MO_COLUMNS+"`"):
			return newRowIDResult(t, resultMP, types.RandomRowid(), types.RandomRowid(), types.RandomRowid()), nil
		case strings.Contains(sql, "`"+catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME+"`"):
			return executor.Result{}, *catalogError
		default:
			t.Fatalf("unexpected catalog query %q", sql)
			return executor.Result{}, nil
		}
	})
	rt := moruntime.ServiceRuntime(txn.proc.GetService())
	previous, present := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	t.Cleanup(func() {
		if present {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
		}
	})
}

func alterWorkspaceTableName(ctx context.Context, txn *Transaction, table *txnTable, name string) error {
	catalogDB := &txnDatabase{op: txn.op, databaseId: catalog.MO_CATALOG_ID, databaseName: catalog.MO_CATALOG}
	txn.tableCache.Store(genTableKey(catalog.System_Account, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
		catalog.MO_CATALOG_ID, catalog.MO_CATALOG), &txnTableDelegate{origin: &txnTable{
		db: catalogDB, tableId: catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
	}})
	req := api.NewRenameTableReq(table.db.databaseId, table.tableId, table.tableName, name)
	return table.AlterTable(ctx, nil, []*api.AlterTableReq{req})
}

func TestRenameWorkspaceWritesAndRollback(t *testing.T) {
	txn, _, _, table := newWorkspaceRenameFixture(t)
	var catalogError error
	prepareWorkspaceRename(t, txn, table, &catalogError)
	ctx := defines.AttachAccountId(t.Context(), table.accountId)
	const middle, final = "middle", "renamed"
	oldName := table.tableName

	issue25590AdmitBoundary(t, txn, ctx)
	base := Entry{accountId: table.accountId, databaseId: table.db.databaseId, tableId: table.tableId,
		databaseName: table.db.databaseName, tableName: oldName, autoIncrEpoch: 7, autoIncrEpochKnown: true}
	for _, kind := range []int{INSERT, DELETE} {
		for _, file := range []string{"", "object"} {
			entry := base
			entry.typ, entry.fileName = kind, file
			switch {
			case file == "" && kind == INSERT:
				entry.bat = newInsertBatchWithRowIDForTest(t, txn.proc, []int64{1})
				entry.attrs = []string{objectio.PhysicalAddr_Attr, "a"}
			case file == "":
				entry.bat = newDeleteBatchForTest(t, txn.proc, []int64{2})
				entry.attrs = []string{objectio.PhysicalAddr_Attr, "a"}
			default:
				id := types.NewObjectid()
				stats := objectio.NewObjectStatsWithObjectID(&id, false, true, false)
				require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
				require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 1))
				entry.fileName = stats.ObjectName().String()
				entry.bat = colexec.AllocCNS3ResultBat(kind == DELETE, txn.proc.Mp())
				require.NoError(t, colexec.ExpandObjectStatsToBatch(txn.proc.Mp(), kind == DELETE, entry.bat, true, *stats))
				if kind == INSERT {
					entry.attrs = catalog.ObjectInsertAttrs
				} else {
					entry.attrs = []string{catalog.ObjectMeta_ObjectStats}
				}
			}
			appendWorkspaceEntryForTest(t, txn, entry)
		}
	}
	keyOffsets := &insertKeyOffsets{offsets: map[string][]uint32{"pk": {0}}}
	txn.writes[0].keyOffsets = keyOffsets
	txn.accountInsertKeyOffsetsLocked(&txn.writes[0], 64)
	for _, change := range []func(*Entry){
		func(e *Entry) { e.accountId++ },
		func(e *Entry) { e.databaseId++ },
		func(e *Entry) { e.tableId++ },
		func(e *Entry) { e.tableName = "other" },
		func(e *Entry) { e.typ = ALTER },
		func(e *Entry) {
			e.typ = DELETE
			e.tableId, e.databaseId = catalog.MO_COLUMNS_ID, catalog.MO_CATALOG_ID
			e.tableName = catalog.MO_COLUMNS_UPDATE
		},
	} {
		entry := base
		entry.typ = INSERT
		entry.bat = batch.NewWithSize(0)
		change(&entry)
		appendWorkspaceEntryForTest(t, txn, entry)
	}
	objectID := types.NewObjectid()
	summary := Summary{objBat: txn.writes[1].bat, accountId: base.accountId, databaseId: base.databaseId,
		tableId: base.tableId, dbName: base.databaseName, tbName: oldName, autoIncrEpoch: 7, autoIncrEpochKnown: true}
	txn.cnObjsSummary[base.tableId] = map[types.Objectid]Summary{objectID: summary}
	initial := slices.Clone(txn.writes)
	txn.EndStatement()

	lookup := func(name string) *txnTable {
		t.Helper()
		rel, err := table.db.Relation(ctx, name, nil)
		require.NoError(t, err)
		require.Equal(t, base.tableId, rel.GetTableID(ctx))
		return unwrapTxnTable(rel)
	}
	check := func(name string) {
		t.Helper()
		for i, want := range initial {
			if i < 4 {
				want.tableName = name
			}
			require.Equal(t, want, txn.writes[i], "workspace entry %d", i)
			if want.bat != nil {
				require.Same(t, want.bat, txn.writes[i].bat)
			}
		}
		require.Same(t, keyOffsets, txn.writes[0].keyOffsets)
		want := summary
		want.tbName = name
		got := txn.cnObjsSummary[base.tableId][objectID]
		require.Equal(t, want, got)
		require.Same(t, want.objBat, got.objBat)
		require.NoError(t, txn.checkWorkspaceAccountingLocked())
	}
	checkDeletes := func(current *txnTable, name string) {
		t.Helper()
		txn.Lock()
		defer txn.Unlock()
		key := tombstoneTransferKey{base.accountId, base.databaseId, base.tableId}
		deletes, ok := txn.collectTombstoneTransferTablesLocked()[key]
		require.True(t, ok)
		for _, kind := range []int{0, 1} {
			tables := map[tombstoneTransferKey]tombstoneTransferTable{key: deletes}
			var calls int
			require.NoError(t, txn.forEachTableHasDeletesLocked(tables, kind, func(tbl *txnTable, writeName string) error {
				calls++
				require.Same(t, current, tbl)
				require.Equal(t, name, writeName)
				return nil
			}))
			require.Equal(t, 1, calls)
		}
	}
	rollback := func() {
		t.Helper()
		require.NoError(t, txn.RollbackLastStatement(ctx))
		txn.EndStatement()
		require.Empty(t, txn.restoreTxnTableFunc)
	}

	issue25590AdmitBoundary(t, txn, ctx)
	require.NoError(t, alterWorkspaceTableName(ctx, txn, table, middle))
	current := lookup(middle)
	checkDeletes(current, middle)
	require.NoError(t, alterWorkspaceTableName(ctx, txn, current, final))
	check(final)
	rollback()
	require.Len(t, txn.writes, len(initial))
	require.Same(t, table, lookup(oldName))
	check(oldName)

	issue25590AdmitBoundary(t, txn, ctx)
	require.NoError(t, alterWorkspaceTableName(ctx, txn, table, middle))
	txn.EndStatement()

	// Fail catalog recreation after the earlier statement's successful rename.
	issue25590AdmitBoundary(t, txn, ctx)
	catalogError = errors.New("logical index lookup failed")
	require.ErrorIs(t, alterWorkspaceTableName(ctx, txn, lookup(middle), final), catalogError)
	check(middle)
	rollback()
	check(middle)
	catalogError = nil

	issue25590AdmitBoundary(t, txn, ctx)
	require.NoError(t, alterWorkspaceTableName(ctx, txn, lookup(middle), oldName))
	check(oldName)
	rollback()
	check(middle)
	checkDeletes(lookup(middle), middle)
}

func TestRenameWorkspaceSpillKeepsPhysicalTable(t *testing.T) {
	txn, eng, fs, table := newWorkspaceRenameFixture(t)
	defer issue25590FreezeUnpublishedDrainScheduling(t, eng)()
	var catalogError error
	prepareWorkspaceRename(t, txn, table, &catalogError)
	ctx := defines.AttachAccountId(t.Context(), table.accountId)
	const renamed, compacted = "renamed", "compacted"
	oldName := table.tableName
	oldID, reusedID := table.tableId, table.tableId+1

	appendRows := func(name string, id uint64, keys []int64) {
		t.Helper()
		bat := newInsertBatchWithRowIDForTest(t, txn.proc, keys)
		payload := vector.NewVec(types.T_int64.ToType(), txn.proc.Mp())
		require.NoError(t, vector.AppendFixedList(payload, keys, nil, txn.proc.Mp()))
		bat.Vecs = append(bat.Vecs, payload)
		appendWorkspaceEntryForTest(t, txn, Entry{typ: INSERT, accountId: table.accountId, databaseId: table.db.databaseId,
			tableId: id, databaseName: table.db.databaseName, tableName: name, bat: bat,
			attrs: []string{objectio.PhysicalAddr_Attr, "a", "v"}})
	}
	assertSpill := func(name string, keys []int64) objectio.ObjectStats {
		t.Helper()
		var file, memory *Entry
		for i := range txn.writes {
			entry := &txn.writes[i]
			if entry.bat == nil || entry.typ != INSERT || (entry.tableId != oldID && entry.tableId != reusedID) {
				continue
			}
			if entry.fileName == "" {
				require.Nil(t, memory)
				memory = entry
			} else {
				require.Nil(t, file)
				file = entry
			}
		}
		require.NotNil(t, memory)
		require.Equal(t, reusedID, memory.tableId)
		require.Equal(t, oldName, memory.tableName)
		require.Equal(t, []int64{9}, vector.MustFixedColWithTypeCheck[int64](memory.bat.Vecs[1]))

		require.NotNil(t, file)
		require.Equal(t, oldID, file.tableId)
		require.Equal(t, name, file.tableName)
		stats := objectio.ObjectStats(file.bat.Vecs[1].GetBytesAt(0))
		summary := txn.cnObjsSummary[oldID][*stats.ObjectName().ObjectId()]
		require.Equal(t, name, summary.tbName)
		require.Same(t, file.bat, summary.objBat)
		reader, err := ioutil.NewObjectReader(fs, stats.ObjectLocation())
		require.NoError(t, err)
		rows, release, err := reader.LoadColumns(ctx, []uint16{0, 1}, nil, 0, txn.proc.Mp())
		require.NoError(t, err)
		defer release()
		for _, col := range rows.Vecs {
			require.Equal(t, keys, vector.MustFixedColWithTypeCheck[int64](col))
		}
		require.NoError(t, txn.checkWorkspaceAccountingLocked())
		return stats
	}

	appendRows(oldName, oldID, []int64{1, 2})
	require.NoError(t, alterWorkspaceTableName(ctx, txn, table, renamed))
	// The rename's logical-ID index write stays below the two-row spill threshold.
	reused := &txnTable{accountId: table.accountId, tableId: reusedID, tableName: oldName,
		db: table.db, eng: eng, tableDef: table.tableDef, extraInfo: &api.SchemaExtra{}}
	txn.tableOps.addCreateTable(genTableKey(table.accountId, oldName, table.db.databaseId, table.db.databaseName), txn.statementID, reused)
	appendRows(oldName, reusedID, []int64{9})
	txn.engine.config.insertEntryMaxCount = 2
	txn.Lock()
	err := txn.dumpBatchLocked(ctx, -1)
	txn.Unlock()
	require.NoError(t, err)
	stats := assertSpill(renamed, []int64{1, 2})

	rel, err := table.db.Relation(ctx, renamed, nil)
	require.NoError(t, err)
	require.NoError(t, alterWorkspaceTableName(ctx, txn, unwrapTxnTable(rel), compacted))
	block := stats.ConstructBlockId(0)
	txn.deletedBlocks.addDeletedBlocks(oldID, &block, []int64{1})
	txn.Lock()
	err = txn.compactDeletionOnObjsLocked(ctx)
	txn.Unlock()
	require.NoError(t, err)
	assertSpill(compacted, []int64{1})
}
