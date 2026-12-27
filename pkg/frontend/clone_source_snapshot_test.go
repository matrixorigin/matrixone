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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type cloneHintCompilerContext struct {
	*sqlplan.MockCompilerContext
	snapshot *plan.Snapshot
}

type cloneSnapshotReadExecForTest struct {
	*backgroundExecTest
	beforeExec func(string)
}

func (bh *cloneSnapshotReadExecForTest) Exec(ctx context.Context, sql string) error {
	if bh.beforeExec != nil {
		bh.beforeExec(sql)
	}
	return bh.backgroundExecTest.Exec(ctx, sql)
}
func (bh *cloneSnapshotReadExecForTest) ExecRestore(ctx context.Context, sql string, from, to uint32) error {
	if bh.beforeExec != nil {
		bh.beforeExec(sql)
	}
	return bh.backgroundExecTest.ExecRestore(ctx, sql, from, to)
}

var catalogSnapshotHintForTest = regexp.MustCompile(`(?i)\{MO_TS\s*=\s*[^}]+\}`)

// Resolve the emitted SQL through the real parser/resolver: a numeric physical
// hint is a different read boundary from an HLC string with a logical component.
func requireCatalogSnapshotSQL(t *testing.T, sql string, want timestamp.Timestamp) {
	t.Helper()
	hints := catalogSnapshotHintForTest.FindAllString(sql, -1)
	if want.IsEmpty() {
		require.Empty(t, hints, sql)
		return
	}
	require.NotEmpty(t, hints, sql)
	for _, hint := range hints {
		statement, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table target.copy_t clone source.src "+hint, 1)
		require.NoError(t, err, sql)
		func() {
			defer statement.Free()
			compiler := &cloneHintCompilerContext{
				MockCompilerContext: sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t)),
			}
			resolved, err := sqlplan.NewQueryBuilder(plan.Query_INSERT, compiler, false, true).ResolveTsHint(statement.(*tree.CloneTable).SrcTable.AtTsExpr)
			require.NoError(t, err, sql)
			require.Equal(t, want, *resolved.TS, sql)
		}()
	}
}

func TestCloneCatalogSnapshotReadBoundary(t *testing.T) {
	physical := time.Now().Add(-time.Minute).UnixNano()
	for _, readTS := range []timestamp.Timestamp{{}, {PhysicalTime: physical}, {PhysicalTime: physical, LogicalTime: 7}} {
		t.Run(readTS.DebugString(), func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), 7)
			snapshot := &plan.Snapshot{Tenant: &plan.SnapshotTenant{TenantID: 17}}
			if !readTS.IsEmpty() {
				snapshot.TS = &readTS
			}
			bh := &cloneSnapshotReadExecForTest{backgroundExecTest: &backgroundExecTest{}}
			bh.init()
			bh.beforeExec = func(sql string) {
				requireCatalogSnapshotSQL(t, sql, readTS)
				switch {
				case strings.HasPrefix(sql, "select relname,"):
					bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"name", "type", "kind", "view"}, [][]interface{}{{"src", "BASE TABLE", catalog.SystemOrdinaryRel, ""}})
				case strings.HasPrefix(sql, "select viewdef, owner"):
					bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"viewdef", "owner"}, [][]interface{}{{"", int64(42)}})
				case strings.HasPrefix(sql, "show create table"):
					bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"name", "ddl"}, [][]interface{}{{"src", "create table source.src(id int primary key)"}})
				case strings.HasPrefix(sql, "select db_name,"):
					bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"db", "table", "ref_db", "ref_table"}, [][]interface{}{{"source", "src", "source", "parent"}})
				default:
					t.Fatalf("unexpected catalog query: %s", sql)
				}
			}
			tables, err := getTableInfos(ctx, "", bh, snapshot, "source", "")
			require.NoError(t, err)
			require.Equal(t, "create table source.src(id int primary key)", tables[0].createSql)
			deps, err := getFkDeps(ctx, bh, snapshot, "source", "")
			require.NoError(t, err)
			require.Equal(t, map[string][]string{genKey("source", "src"): {genKey("source", "parent")}}, deps)
			info, found, err := getViewSecurityInfoWithSnapshot(ctx, bh, "source", "view_src", snapshot)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(42), info.definerRoleId)
			for _, account := range bh.executionAccountIDs {
				require.Equal(t, uint32(17), account, fmt.Sprint(bh.executedSQLs))
			}
		})
	}
}

func TestCloneSequenceSnapshotReadBoundary(t *testing.T) {
	physical := time.Now().Add(-time.Minute).UnixNano()
	for _, readTS := range []timestamp.Timestamp{{}, {PhysicalTime: physical}, {PhysicalTime: physical, LogicalTime: 7}} {
		t.Run(readTS.DebugString(), func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), 17)
			createSQL, err := getCreateSequenceSQL(ctx, readTS, "source", "seq", func(_ context.Context, sql string, _ ...uint64) ([][]string, error) {
				requireCatalogSnapshotSQL(t, sql, readTS)
				if strings.Contains(sql, "mo_columns") {
					return [][]string{{"BIGINT"}}, nil
				}
				return [][]string{{"1", "100", "7", "3", "0"}}, nil
			})
			require.NoError(t, err)
			require.Equal(t, "create sequence `source`.`seq` as BIGINT increment by 3 minvalue 1 maxvalue 100 start with 7 no cycle", createSQL)
			bh := &cloneSnapshotReadExecForTest{backgroundExecTest: &backgroundExecTest{}}
			bh.init()
			bh.beforeExec = func(sql string) {
				if strings.HasPrefix(sql, "insert into") {
					requireCatalogSnapshotSQL(t, sql, readTS)
				} else {
					requireCatalogSnapshotSQL(t, sql, timestamp.Timestamp{})
				}
				if strings.HasPrefix(sql, "select relname,") {
					bh.sql2result[sql] = newMrsForRestoreStringRows([]string{"name", "type", "kind", "view"}, nil)
				}
			}
			require.NoError(t, restoreSequence(ctx, bh, "create sequence target.seq as bigint", "source", "seq", "target", "seq", readTS, 17, 7))
		})
	}
}

func TestCloneRoutineSnapshotReadBoundary(t *testing.T) {
	physical := time.Now().Add(-time.Minute).UnixNano()
	for _, readTS := range []timestamp.Timestamp{{}, {PhysicalTime: physical}, {PhysicalTime: physical, LogicalTime: 7}} {
		t.Run(readTS.DebugString(), func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), 7)
			snapshot := &plan.Snapshot{Tenant: &plan.SnapshotTenant{TenantID: 17}}
			if !readTS.IsEmpty() {
				snapshot.TS = &readTS
			}
			bh := &cloneSnapshotReadExecForTest{backgroundExecTest: &backgroundExecTest{}}
			bh.init()
			bh.beforeExec = func(sql string) {
				requireCatalogSnapshotSQL(t, sql, readTS)
				switch {
				case strings.HasPrefix(sql, "select attname"):
					bh.sql2result[sql] = newMrsForSqlForShowDatabases([][]interface{}{{"sql_mode"}})
				case strings.HasPrefix(sql, "select name, args, retType"):
					bh.sql2result[sql] = newUserDefinedFunctionMetadataResultSet([][]interface{}{{"f_answer", "[]", "int", "select 42", "sql", "PIPES_AS_CONCAT"}})
				case strings.HasPrefix(sql, "select dat_id"):
					bh.sql2result[sql] = newMrsForCheckDatabase([][]interface{}{{uint64(21)}})
				case strings.HasPrefix(sql, "SELECT 1"):
					bh.sql2result[sql] = newMrsForCheckDatabase([][]interface{}{{1}})
				default:
					t.Fatalf("unexpected source query: %s", sql)
				}
			}
			exists, err := checkDatabaseExistsAtSnapshot(ctx, bh, snapshot, "source")
			require.NoError(t, err)
			require.True(t, exists)
			functions, err := getUserDefinedFunctionInfos(ctx, bh, snapshot, "source")
			require.NoError(t, err)
			require.Equal(t, []userDefinedFunctionDefinition{{name: "f_answer", args: "[]", retType: "int", body: "select 42", lang: "sql", sqlMode: "PIPES_AS_CONCAT", dbName: "source"}}, functions)
			sourceCtx, lookup := udfCatalogLookup(ctx, snapshot, "f_answer", "source")
			requireCatalogSnapshotSQL(t, lookup, readTS)
			account, err := defines.GetAccountId(sourceCtx)
			require.NoError(t, err)
			require.Equal(t, uint32(17), account)
			id, err := routineCatalogDatabaseID(sourceCtx, bh, "source", 17, snapshot)
			require.NoError(t, err)
			require.Equal(t, uint64(21), id)
			requireCatalogSnapshotSQL(t, pythonRevisionCatalogSQL(snapshot, 41), readTS)
			requireCatalogSnapshotSQL(t, routineNamespacesSQL([]uint64{41}, snapshot), readTS)
			for _, account := range bh.executionAccountIDs {
				require.Equal(t, uint32(17), account)
			}
		})
	}
}

func (c *cloneHintCompilerContext) GetContext() context.Context { return context.Background() }
func (c *cloneHintCompilerContext) GetSnapshot() *plan.Snapshot { return c.snapshot }

func TestCloneSourceSnapshotRoundTrip(t *testing.T) {
	physical := time.Now().Add(-time.Minute).UnixNano()
	callerTS := timestamp.Timestamp{PhysicalTime: physical, LogicalTime: 7}
	ownerTS := timestamp.Timestamp{PhysicalTime: physical + 100, LogicalTime: 9}
	for _, test := range []struct {
		name       string
		dataBranch bool
		optionBits uint32
		want       timestamp.Timestamp
	}{
		{name: "SI autocommit retains logical source boundary", want: callerTS},
		{name: "SI BEGIN retains shared workspace", optionBits: OPTION_BEGIN},
		{name: "SI autocommit disabled retains shared workspace", optionBits: OPTION_NOT_AUTOCOMMIT},
		{name: "DATA BRANCH retains RC owner fence", dataBranch: true, want: timestamp.Timestamp{PhysicalTime: ownerTS.PhysicalTime}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			caller, owner := mock_frontend.NewMockTxnOperator(ctrl), mock_frontend.NewMockTxnOperator(ctrl)
			caller.EXPECT().Txn().Return(pbtxn.TxnMeta{Isolation: pbtxn.TxnIsolation_SI}).AnyTimes()
			caller.EXPECT().SnapshotTS().Return(callerTS).AnyTimes()
			owner.EXPECT().Txn().Return(pbtxn.TxnMeta{Isolation: pbtxn.TxnIsolation_RC}).AnyTimes()
			owner.EXPECT().SnapshotTS().Return(ownerTS).AnyTimes()
			ses := newFeatureLimitTestSession(t)
			ses.proc.Base.TxnOperator = caller
			ses.txnHandler = &TxnHandler{optionBits: test.optionBits}
			bh := &backExec{backSes: &backSession{
				feSessionImpl:      feSessionImpl{txnHandler: &TxnHandler{txnOp: owner}},
				forcePessimisticRC: true, cloneSnapshotUsesBackgroundTxn: true,
			}}
			ctx := context.WithValue(context.Background(), dataBranchCloneLockCtxKey{}, test.dataBranch)
			readTS, err := readCloneSourceSnapshot(ctx, ses, bh)
			require.NoError(t, err)
			restoreTS := generatedCloneRestoreSnapshotTS(ses, readTS)
			require.Equal(t, test.want, restoreTS)
			original, err := parsers.ParseOne(ctx, dialect.MYSQL, "create table target.copy_t clone source.src", 1)
			require.NoError(t, err)
			defer original.Free()
			rendered := cloneTableRestoreSQL(original.(*tree.CloneTable), restoreTS)
			parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, rendered, 1)
			require.NoError(t, err)
			defer parsed.Free()
			hint := parsed.(*tree.CloneTable).SrcTable.AtTsExpr
			if restoreTS.IsEmpty() {
				require.Nil(t, hint, "shared source reads must not create a separate snapshot operator")
				return
			}
			compiler := &cloneHintCompilerContext{
				MockCompilerContext: sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t)),
				snapshot:            &plan.Snapshot{TS: &restoreTS, Tenant: &plan.SnapshotTenant{TenantID: 17}},
			}
			resolved, err := sqlplan.NewQueryBuilder(plan.Query_INSERT, compiler, false, true).ResolveTsHint(hint)
			require.NoError(t, err)
			require.Equal(t, test.want, *resolved.TS)
			require.Equal(t, uint32(17), resolved.Tenant.TenantID)
		})
	}
}
