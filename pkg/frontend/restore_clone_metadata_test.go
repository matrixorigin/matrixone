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

package frontend

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestRecordRestoredBranchOriginWithUnavailableHistory(t *testing.T) {
	const graphSQL = "select table_id,p_table_id,level,clone_ts from mo_catalog.mo_branch_metadata {MO_TS = 123}"
	const targetSQL = "select coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables where account_id = 42 and reldatabase = 'app' and relname = 't'"
	originSQL := fmt.Sprintf("select logical_id,root_logical_id from mo_catalog.%s {MO_TS = '%s'} where logical_id in (200)",
		catalog.MO_BRANCH_ORIGIN, types.BuildTS(123, 0).ToString())
	missing := moerr.NewFileNotFound(t.Context(), "historical branch catalog object")
	failure := moerr.NewInternalErrorNoCtx("unexpected catalog error")
	for _, tc := range []struct {
		name      string
		graphErr  error
		originErr error
		prior     [][]interface{}
		wantRoot  uint64
		writeErr  error
	}{
		{name: "lost branch graph", graphErr: missing},
		{name: "lost origin history", originErr: missing},
		{name: "known prior origin", graphErr: missing, prior: [][]interface{}{{uint64(200), uint64(100)}}, wantRoot: 100},
		{name: "unknown prior origin", prior: [][]interface{}{{uint64(200), uint64(0)}}},
		{name: "independent table", originErr: moerr.NewNoSuchTableNoCtx(catalog.MO_CATALOG, catalog.MO_BRANCH_ORIGIN), wantRoot: 200},
		{name: "unexpected graph error", graphErr: failure},
		{name: "unexpected origin error", originErr: failure},
		{name: "current origin write error", graphErr: missing, writeErr: missing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), 42)
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2err[graphSQL] = tc.graphErr
			bh.sql2err[originSQL] = tc.originErr
			bh.sql2result[graphSQL] = newMrsForRestoreStringRows([]string{"table_id", "p_table_id", "level", "clone_ts"}, nil)
			bh.sql2result[targetSQL] = newMrsForRestoreStringRows([]string{"logical_id"}, [][]interface{}{{"300"}})
			bh.sql2result[originSQL] = newMrsForRestoreStringRows([]string{"logical_id", "root_logical_id"}, tc.prior)
			recordSQL := fmt.Sprintf("insert into mo_catalog.%s (logical_id,root_logical_id) values (300,%d)",
				catalog.MO_BRANCH_ORIGIN, tc.wantRoot)
			bh.sql2err[recordSQL] = tc.writeErr

			ctx, err := withRestoreBranchHistory(ctx, bh, 123)
			if tc.graphErr == failure {
				require.ErrorIs(t, err, failure)
				require.Equal(t, []string{graphSQL}, bh.executedSQLs)
				return
			}
			require.NoError(t, err)
			receipt := &compile.RestoreCloneReceipt{SourcePhysicalID: 201, SourceLogicalID: 200}
			require.NoError(t, recordRestoredBranchOrigin(ctx, bh, 42, "app", "t", receipt))
			err = flushRestoredBranchOrigins(ctx, bh)
			if tc.originErr == failure {
				require.ErrorIs(t, err, failure)
				require.Equal(t, []string{graphSQL, targetSQL, originSQL}, bh.executedSQLs)
				return
			}
			require.ErrorIs(t, err, tc.writeErr)
			require.Equal(t, []string{graphSQL, targetSQL, originSQL, recordSQL}, bh.executedSQLs)
			require.Equal(t, []uint32{0, 42, 0, 0}, bh.executionAccountIDs)
		})
	}
}

func TestRestoreHistoryFullBatchAndTail(t *testing.T) {
	// Keep the real catalog query and insert boundaries covered independently
	// of the small-batch RESTORE/PICK integration tests.
	bh := &backgroundExecTest{}
	bh.init()
	state := &restoreBranchHistory{snapshot: types.BuildTS(123, 0), dag: databranchutils.NewDAG(nil)}
	var ids, values []string
	for i := 1; i <= 257; i++ {
		state.tables = append(state.tables, restoredBranchTable{
			source: restoreTableIdentity{logical: uint64(i)}, target: uint64(1000 + i),
		})
		ids = append(ids, fmt.Sprint(i))
		values = append(values, fmt.Sprintf("(%d,%d)", 1000+i, i))
	}
	read := fmt.Sprintf("select logical_id,root_logical_id from mo_catalog.%s {MO_TS = '%s'} where logical_id in (",
		catalog.MO_BRANCH_ORIGIN, state.snapshot.ToString())
	write := fmt.Sprintf("insert into mo_catalog.%s (logical_id,root_logical_id) values ", catalog.MO_BRANCH_ORIGIN)
	first := read + strings.Join(ids[:256], ",") + ")"
	last := read + "257)"
	bh.sql2result[first] = newMrsForRestoreStringRows([]string{"logical_id", "root_logical_id"}, [][]interface{}{{"1", "501"}})
	bh.sql2err[last] = moerr.NewFileNotFound(t.Context(), "historical origin catalog")
	ctx := context.WithValue(t.Context(), restoreBranchHistoryKey{}, state)
	require.NoError(t, flushRestoredBranchOrigins(ctx, bh))
	values[0] = "(1001,501)"
	require.Equal(t, []string{first, last, write + strings.Join(values[:256], ","), write + "(1257,0)"}, bh.executedSQLs)
}

func TestRestoredForkOriginsRetainCompletedParentBatch(t *testing.T) {
	ctx := t.Context()
	bh := &backgroundExecTest{}
	bh.init()
	snapshot := types.BuildTS(123, 0)
	ids := make([]uint64, restoreHistoryBatchSize+1)
	forks := make(map[restoreBranchFork][]int, len(ids))
	for i := range ids {
		ids[i] = uint64(i + 1)
		forks[restoreBranchFork{parent: ids[i]}] = nil
	}
	for chunk := range slices.Chunk(ids, restoreHistoryBatchSize) {
		sql := fmt.Sprintf("select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables {MO_TS = '%s'} where rel_id in (%s)", snapshot.ToString(), restoreHistoryIDList(chunk))
		if chunk[0] == ids[0] {
			bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"rel_id", "logical_id"}, [][]interface{}{{"1", "501"}})
		} else {
			bh.sql2err[sql] = moerr.NewFileNotFound(ctx, "historical catalog object")
		}
	}
	priorSQL := fmt.Sprintf("select logical_id,root_logical_id from mo_catalog.%s {MO_TS = '%s'} where logical_id in (501)", catalog.MO_BRANCH_ORIGIN, snapshot.ToString())
	bh.sql2result[priorSQL] = newMrsForRestoreStringRows([]string{"logical_id", "root_logical_id"}, [][]interface{}{{"501", "701"}})

	roots, err := resolveRestoredForkOrigins(ctx, bh, &restoreBranchHistory{snapshot: snapshot}, forks)
	require.NoError(t, err)
	require.Equal(t, map[restoreBranchFork]uint64{{parent: 1}: 701}, roots)
}

func TestRestoredForkOriginsShareCreationReplay(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 42)
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	catalogRel := mock_frontend.NewMockRelation(ctrl)
	ses.txnHandler = &TxnHandler{txnOp: txn, storage: storage}

	snapshot := types.BuildTS(123, 0)
	forked := types.BuildTS(100, 0)
	created := types.BuildTS(101, 0)
	mp := ses.proc.Mp()
	ses.SetMemPool(mp)
	timesColumn := catalog.MO_TABLES_VERSION_IDX + 1
	changes := batch.NewWithSize(timesColumn + 1)
	ids := catalog.MO_TABLES_REL_ID_IDX
	versions := catalog.MO_TABLES_VERSION_IDX
	changes.Vecs[ids] = vector.NewVec(types.T_uint64.ToType(), mp)
	changes.Vecs[versions] = vector.NewVec(types.T_uint32.ToType(), mp)
	changes.Vecs[timesColumn] = vector.NewVec(types.T_TS.ToType(), mp)
	for _, child := range []uint64{10, 20} {
		require.NoError(t, vector.AppendFixed(changes.Vecs[ids], child, false, mp))
		require.NoError(t, vector.AppendFixed(changes.Vecs[versions], uint32(0), false, mp))
		require.NoError(t, vector.AppendFixed(changes.Vecs[timesColumn], created, false, mp))
	}
	changes.SetRowCount(2)
	storage.EXPECT().GetRelationById(gomock.Any(), txn, uint64(catalog.MO_TABLES_ID)).
		Return(catalog.MO_CATALOG, catalog.MO_TABLES, catalogRel, nil)
	catalogRel.EXPECT().CollectChanges(gomock.Any(), forked.Next(), snapshot, true, mp).
		Return(&stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{data: changes}}}, nil)

	bh := &backgroundExecTest{}
	bh.init()
	parentSQL := func(at types.TS) string {
		return fmt.Sprintf("select rel_id,coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables {MO_TS = '%s'} where rel_id in (1,2)", at.ToString())
	}
	columns := []string{"rel_id", "logical_id"}
	bh.sql2err[parentSQL(snapshot)] = moerr.NewFileNotFound(ctx, "historical catalog object")
	bh.sql2err[parentSQL(forked)] = moerr.NewErrStaleReadNoCtx(created.ToString(), forked.ToString())
	bh.sql2result[parentSQL(created)] = newMrsForRestoreStringRows(columns, [][]interface{}{{"1", "101"}, {"2", "202"}})
	priorSQL := fmt.Sprintf("select logical_id,root_logical_id from mo_catalog.%s {MO_TS = '%s'} where logical_id in (101,202)",
		catalog.MO_BRANCH_ORIGIN, created.ToString())
	bh.sql2result[priorSQL] = newMrsForRestoreStringRows([]string{"logical_id", "root_logical_id"}, [][]interface{}{{"101", "0"}})

	f1 := restoreBranchFork{parent: 1, child: 10, at: forked}
	f2 := restoreBranchFork{parent: 2, child: 20, at: forked}
	state := &restoreBranchHistory{session: ses, snapshot: snapshot}
	roots, err := resolveRestoredForkOrigins(ctx, bh, state, map[restoreBranchFork][]int{f1: {0}, f2: {1}})
	require.NoError(t, err)
	require.Equal(t, map[restoreBranchFork]uint64{f1: 0, f2: 202}, roots)
	require.Equal(t, []string{parentSQL(snapshot), parentSQL(forked), parentSQL(created), priorSQL}, bh.executedSQLs)
}

func TestRestoreForkCreationReplayRetainsUnresolvedForks(t *testing.T) {
	first, second, snapshot := types.BuildTS(10, 0), types.BuildTS(20, 0), types.BuildTS(30, 0)
	stale := moerr.NewErrStaleReadNoCtx(second.ToString(), first.ToString())
	failure := moerr.NewInternalErrorNoCtx("unexpected replay error")
	for _, tc := range []struct {
		name    string
		lastErr error
	}{
		{name: "earlier fork commits in a retained range"},
		{name: "all ranges expired", lastErr: stale},
		{name: "abort on unexpected error", lastErr: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ses := newValidateSession(t)
			ctrl := gomock.NewController(t)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			ses.txnHandler = &TxnHandler{txnOp: txn, storage: storage}
			mp := ses.proc.Mp()
			ses.SetMemPool(mp)
			storage.EXPECT().GetRelationById(gomock.Any(), txn, uint64(catalog.MO_TABLES_ID)).
				Return(catalog.MO_CATALOG, catalog.MO_TABLES, rel, nil)

			initial := rel.EXPECT().CollectChanges(gomock.Any(), first.Next(), snapshot, true, mp).Return(nil, stale)
			older := rel.EXPECT().CollectChanges(gomock.Any(), first.Next(), second, true, mp).Return(nil, stale)
			retained := rel.EXPECT().CollectChanges(gomock.Any(), second.Next(), snapshot, true, mp)
			want := map[uint64]types.TS{}
			if tc.lastErr != nil {
				gomock.InOrder(initial, older, retained.Return(nil, tc.lastErr))
			} else {
				handle := mock_frontend.NewMockChangesHandle(ctrl)
				created := second.Next()
				want[1] = created
				gomock.InOrder(initial, older, retained.Return(handle, nil),
					handle.EXPECT().Next(gomock.Any(), mp).Return(restoreCreationBatch(t, ses, 1, created), nil, engine.ChangesHandle_Tail_done, nil),
					handle.EXPECT().Next(gomock.Any(), mp).Return(nil, nil, engine.ChangesHandle_Snapshot, nil),
					handle.EXPECT().Close().Return(nil))
			}
			found, err := collectRestoreForkCreationTimes(ctx, ses, snapshot, map[uint64]types.TS{1: first, 2: second})
			if tc.lastErr == failure {
				require.ErrorIs(t, err, failure)
				require.Nil(t, found)
				return
			}
			require.NoError(t, err)
			require.Equal(t, want, found)
		})
	}
}

func restoreCreationBatch(t *testing.T, ses *Session, id uint64, at types.TS) *batch.Batch {
	t.Helper()
	mp := ses.proc.Mp()
	versionIdx := catalog.MO_TABLES_VERSION_IDX
	bat := batch.NewWithSize(versionIdx + 2)
	bat.Vecs[catalog.MO_TABLES_REL_ID_IDX] = vector.NewVec(types.T_uint64.ToType(), mp)
	bat.Vecs[versionIdx] = vector.NewVec(types.T_uint32.ToType(), mp)
	bat.Vecs[versionIdx+1] = vector.NewVec(types.T_TS.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[catalog.MO_TABLES_REL_ID_IDX], id, false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[versionIdx], uint32(0), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[versionIdx+1], at, false, mp))
	bat.SetRowCount(1)
	return bat
}

func TestRestoreForkCreationReplayIsolatesReadErrors(t *testing.T) {
	ctx := t.Context()
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	ses.txnHandler = &TxnHandler{txnOp: txn, storage: storage}
	mp := ses.proc.Mp()
	ses.SetMemPool(mp)
	storage.EXPECT().GetRelationById(gomock.Any(), txn, uint64(catalog.MO_TABLES_ID)).
		Return(catalog.MO_CATALOG, catalog.MO_TABLES, rel, nil)

	first, middle, last, snapshot := types.BuildTS(10, 0), types.BuildTS(20, 0), types.BuildTS(30, 0), types.BuildTS(40, 0)
	missing := moerr.NewFileNotFound(ctx, "historical catalog object")
	firstCreated, middleCreated, lastCreated := first.Next(), middle.Next(), last.Next()
	firstReplay := mock_frontend.NewMockChangesHandle(ctrl)
	middleRange := mock_frontend.NewMockChangesHandle(ctrl)
	lastRange := mock_frontend.NewMockChangesHandle(ctrl)
	open := func(start, end types.TS, handle engine.ChangesHandle) *gomock.Call {
		return rel.EXPECT().CollectChanges(gomock.Any(), start.Next(), end, true, mp).Return(handle, nil)
	}
	next := func(handle *mock_frontend.MockChangesHandle, data *batch.Batch, err error) *gomock.Call {
		return handle.EXPECT().Next(gomock.Any(), mp).Return(data, nil, engine.ChangesHandle_Tail_done, err)
	}
	gomock.InOrder(
		open(first, snapshot, firstReplay),
		next(firstReplay, restoreCreationBatch(t, ses, 1, firstCreated), nil),
		next(firstReplay, nil, missing),
		firstReplay.EXPECT().Close().Return(nil),
		open(middle, last, middleRange),
		next(middleRange, restoreCreationBatch(t, ses, 2, middleCreated), nil),
		next(middleRange, nil, missing),
		middleRange.EXPECT().Close().Return(nil),
		open(last, snapshot, lastRange),
		next(lastRange, restoreCreationBatch(t, ses, 3, lastCreated), nil),
		next(lastRange, restoreCreationBatch(t, ses, 4, lastCreated), nil),
		next(lastRange, nil, nil),
		lastRange.EXPECT().Close().Return(nil),
	)
	// Both children forked in the missing range. Only child 4 commits later.
	times, err := collectRestoreForkCreationTimes(ctx, ses, snapshot, map[uint64]types.TS{1: first, 2: middle, 3: last, 4: middle, 5: middle})
	require.NoError(t, err)
	require.Equal(t, map[uint64]types.TS{1: firstCreated, 2: middleCreated, 3: lastCreated, 4: lastCreated}, times)
}

func TestRestoredBranchRootDistinguishesMissingAndIncompletePaths(t *testing.T) {
	// Model physical replacements so a complete path needs no fork lookup.
	const maxPathNodes = 1024
	rows := make([]databranchutils.DataBranchMetadata, 0, maxPathNodes+1)
	for id := uint64(2); id <= maxPathNodes+1; id++ {
		rows = append(rows, databranchutils.DataBranchMetadata{
			TableID: id, PTableID: id - 1, LineageOnly: true,
		})
	}
	state := restoreBranchHistory{dag: databranchutils.NewDAG(rows)}
	for _, tc := range []struct {
		name   string
		source restoreTableIdentity
		root   uint64
	}{
		{"both identities absent", restoreTableIdentity{physical: 3000, logical: 2000}, 2000},
		{"complete physical path at limit", restoreTableIdentity{physical: maxPathNodes, logical: 1}, 1},
		{"incomplete physical path with known logical ID", restoreTableIdentity{physical: maxPathNodes + 1, logical: 1}, 0},
		{"complete logical fallback", restoreTableIdentity{physical: 3000, logical: maxPathNodes}, maxPathNodes},
		{"incomplete logical fallback", restoreTableIdentity{physical: 3000, logical: maxPathNodes + 1}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, fork := restoredBranchRoot(state.dag, tc.source)
			require.Zero(t, fork)
			require.Equal(t, tc.root, root)
		})
	}
}

func TestCatalogRestoreMetadataOwnership(t *testing.T) {
	for _, family := range []struct {
		name    string
		restore func(context.Context, BackgroundExec) error
	}{
		{"snapshot", func(ctx context.Context, bh BackgroundExec) error {
			return restoreSystemDatabase(ctx, "", bh, "snap", 42, 123, 42)
		}},
		{"pitr", func(ctx context.Context, bh BackgroundExec) error {
			return restoreSystemDatabaseWithPitr(ctx, "", bh, "p", 123, 42)
		}},
		{"cross-account timestamp", func(ctx context.Context, bh BackgroundExec) error {
			return restoreSystemDatabaseFromTS(ctx, "", bh, 123, 42, 43, false)
		}},
	} {
		t.Run(family.name, func(t *testing.T) {
			for _, scenario := range []string{"enumeration failure", "canceled after enumeration", "clone failure", "sequence read failure", "ordinary and UDF"} {
				t.Run(scenario, func(t *testing.T) {
					ctx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), 42))
					defer cancel()
					bh := &backgroundExecTest{}
					bh.init()
					kind := catalog.SystemOrdinaryRel
					if scenario == "sequence read failure" {
						kind = catalog.SystemSequenceRel
					}
					list := buildTableInfoListSQL(moCatalog, "", timestamp.Timestamp{PhysicalTime: 123}, 42)
					bh.sql2result[list] = newMrsForRestoreStringRows([]string{"name", "type", "kind", "view"}, [][]interface{}{
						{"mo_user", "BASE TABLE", kind, ""},
						{"mo_user_defined_function", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
						{"mo_tables", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
					})
					// Routine-catalog restore obtains the source schema before copying
					// rows. The three restore families use slightly different SHOW
					// CREATE forms, so provide the historical DDL for each form.
					sourceDDL := newMrsForRestoreStringRows([]string{"table", "create"}, [][]interface{}{
						{"mo_user_defined_function", MoCatalogMoUserDefinedFunctionDDL},
					})
					bh.sql2result[fmt.Sprintf("show create table %s.%s {MO_TS = 123}",
						quoteIdentifierForSQL(moCatalog), quoteIdentifierForSQL("mo_user_defined_function"))] = sourceDDL
					bh.sql2result[showCreateTableSQL(moCatalog, "mo_user_defined_function")+" {MO_TS = 123}"] = sourceDDL
					if scenario == "enumeration failure" {
						failure := moerr.NewInternalErrorNoCtx("catalog enumeration failed")
						bh.sql2err[list] = failure
						require.ErrorIs(t, family.restore(ctx, bh), failure)
						require.Equal(t, []string{list}, bh.executedSQLs)
						return
					}
					if scenario == "canceled after enumeration" {
						// The shared result boundary covers both Exec and ExecRestore.
						canceling := &cancelRestoreResults{BackgroundExec: bh, cancel: cancel}
						require.ErrorIs(t, family.restore(ctx, canceling), context.Canceled)
						require.Equal(t, []string{list}, bh.executedSQLs)
						return
					}
					master := fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(moCatalog), quoteSQLStringLiteral("mo_user"))
					bh.sql2result[master] = newMrsForRestoreStringRows([]string{"db", "table"}, nil)
					clone := restoreTableDataByTsSQL(moCatalog, "mo_user", 123)
					if scenario == "ordinary and UDF" {
						modeQuery := "select attname from mo_catalog.mo_columns {MO_TS = 123} where account_id = 42 and att_database = 'mo_catalog' and att_relname = 'mo_user_defined_function' and attname = 'sql_mode' limit 2"
						bh.sql2result[modeQuery] = newMrsForRestoreStringRows([]string{"attname"}, [][]interface{}{{"sql_mode"}})
						require.NoError(t, family.restore(ctx, bh))
						require.Contains(t, bh.executedSQLs, clone)
						require.Contains(t, bh.executedSQLs, MoCatalogMoUserDefinedFunctionDDL)
						sourceQuery := showCreateTableSQL(moCatalog, "mo_user_defined_function") + " {MO_TS = 123}"
						if family.name == "snapshot" {
							sourceQuery = fmt.Sprintf("show create table %s.%s {MO_TS = 123}",
								quoteIdentifierForSQL(moCatalog), quoteIdentifierForSQL("mo_user_defined_function"))
						}
						require.Contains(t, bh.executedSQLs, sourceQuery)
						require.NotContains(t, bh.executedSQLs, restoreTableDataByTsSQL(moCatalog, "mo_tables", 123))
					} else {
						failureSQL := clone
						failure := moerr.NewNoSuchTableNoCtx("missing_db", "dependency")
						if scenario == "sequence read failure" {
							failureSQL = showCreateTableSQL(moCatalog, "mo_user") + " {MO_TS = 123}"
						}
						bh.sql2err[failureSQL] = failure
						require.ErrorIs(t, family.restore(ctx, bh), failure)
						require.Equal(t, failureSQL, bh.executedSQLs[len(bh.executedSQLs)-1])
						require.NotContains(t, bh.executedSQLs, MoCatalogMoUserDefinedFunctionDDL)
						if scenario == "sequence read failure" {
							require.Equal(t, []string{list, failureSQL}, bh.executedSQLs)
						}
					}
					if scenario != "sequence read failure" && scenario != "ordinary and UDF" {
						for _, sql := range bh.executedSQLs {
							require.NotContains(t, sql, "show create")
						}
					}
				})
			}
		})
	}
}

func TestSnapshotUserDependencyToleranceIsPreserved(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 42)
	bh := &backgroundExecTest{}
	bh.init()
	master := fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral("user_db"), quoteSQLStringLiteral("child"))
	bh.sql2result[master] = newMrsForRestoreStringRows([]string{"db", "table"}, nil)
	bh.sql2err[restoreTableDataByTsSQL("user_db", "child", 123)] = moerr.NewNoSuchTableNoCtx("user_db", "parent")
	require.NoError(t, recreateTable(ctx, "", bh, "snap", &tableInfo{dbName: "user_db", tblName: "child"}, 42, 123, false))
}

func TestClusterTableCleanup(t *testing.T) {
	deps := fmt.Sprintf("delete from %s.%s where true", moCatalog, catalog.MO_VIEW_DEPENDENCIES)
	refresh := fmt.Sprintf("delete from %s.%s where true", moCatalog, catalog.MO_VIEW_REFRESH)
	for _, tc := range []struct {
		name      string
		account   uint32
		failTable string
		mutations []string
	}{
		{"system", 0, "", []string{deps, refresh, dropTableIfExistsSQL(moCatalog, "custom_cluster")}},
		{"ordinary account", 42, "", nil},
		{"dependency delete failure", 0, catalog.MO_VIEW_DEPENDENCIES, []string{deps}},
		{"refresh delete failure", 0, catalog.MO_VIEW_REFRESH, []string{deps, refresh}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), tc.account)
			bh := &backgroundExecTest{}
			bh.init()
			list := buildTableInfoListSQL(moCatalog, "", timestamp.Timestamp{}, tc.account)
			bh.sql2result[list] = newMrsForRestoreStringRows([]string{"name", "type", "kind", "view"}, [][]interface{}{
				{"mo_user", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
				{catalog.MO_VIEW_DEPENDENCIES, "CLUSTER TABLE", catalog.SystemClusterRel, ""},
				{catalog.MO_VIEW_REFRESH, "CLUSTER TABLE", catalog.SystemClusterRel, ""},
				{"custom_cluster", "CLUSTER TABLE", catalog.SystemClusterRel, ""},
			})
			var failure error
			if tc.failTable != "" {
				failure = moerr.NewNoSuchTableNoCtx(moCatalog, tc.failTable)
				bh.sql2err[tc.mutations[len(tc.mutations)-1]] = failure
			}
			err := dropClusterTable(ctx, "", bh, "snap", tc.account)
			if failure != nil {
				require.ErrorIs(t, err, failure)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, append([]string{list}, tc.mutations...), bh.executedSQLs)
		})
	}
}

// Cancel after a successful enumeration returns its metadata, independently of
// whether the restore family reads through Exec or cross-account ExecRestore.
type cancelRestoreResults struct {
	BackgroundExec
	cancel context.CancelFunc
}

func (e *cancelRestoreResults) GetExecResultSet() []interface{} {
	result := e.BackgroundExec.GetExecResultSet()
	e.cancel()
	return result
}
