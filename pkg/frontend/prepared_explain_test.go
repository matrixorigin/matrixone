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

package frontend

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planPb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

func TestPreparedExplainUsesBinaryParameterValues(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 104, "explain select ?")
	defer prepareStmt.Close()

	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("42"), false, cw.proc.Mp()))

	_, queryPlan, savedStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.IsType(t, &tree.ExplainStmt{}, savedStmt)
	require.Equal(t, []any{plan2.ParamValue{
		Value: "42", IsBin: false, IsBinaryProtocol: true, EnableNumericPrefix: true,
	}}, paramValuesOf(cw.ParamVals()))

	cw.plan = queryPlan
	cw.ifIsExeccute = true
	filled, err := preparedExplainPlan(execCtx.reqCtx, cw)
	require.NoError(t, err)
	require.NotSame(t, queryPlan, filled, "parameter substitution must not mutate the reusable prepared plan")
	require.NotNil(t, filled.GetQuery())
}

func TestUnwrapExecutableExplainStatement(t *testing.T) {
	tests := []struct {
		name string
		wrap func(tree.Statement) tree.Statement
	}{
		{
			name: "explain",
			wrap: func(stmt tree.Statement) tree.Statement {
				return tree.NewExplainStmt(stmt, "text")
			},
		},
		{
			name: "explain analyze",
			wrap: func(stmt tree.Statement) tree.Statement {
				return tree.NewExplainAnalyze(stmt, "text")
			},
		},
		{
			name: "explain phyplan",
			wrap: func(stmt tree.Statement) tree.Statement {
				return tree.NewExplainPhyPlan(stmt, "text")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inner := &tree.Select{}
			wrapped := tc.wrap(inner)
			require.Same(t, inner, unwrapExecutableExplainStatement(wrapped))
			wrapped.Free()
			inner.Free()
		})
	}

	inner := &tree.Select{}
	child := tree.NewExplainAnalyze(inner, "text")
	nested := tree.NewExplainStmt(child, "text")
	require.Same(t, inner, unwrapExecutableExplainStatement(nested))
	nested.Free()
	child.Free()
	inner.Free()

	plain := &tree.Select{}
	require.Same(t, plain, unwrapExecutableExplainStatement(plain))
	plain.Free()
}

// preparedAuthorizationBackgroundExec returns an empty result for privilege
// lookups that are not explicitly configured.  This keeps the test focused on
// the execute-time authorization boundary instead of the catalog query list.
type preparedAuthorizationBackgroundExec struct {
	backgroundExecTest
}

func (bh *preparedAuthorizationBackgroundExec) GetExecResultSet() []interface{} {
	if result, ok := bh.sql2result[bh.currentSql]; ok && result != nil {
		return []interface{}{result}
	}
	return []interface{}{newMrsForWithGrantOptionPrivilege(nil)}
}

func preparedTableScanPlan(tableName string) *planPb.Plan {
	return &planPb.Plan{
		Plan: &planPb.Plan_Query{
			Query: &planPb.Query{
				StmtType: planPb.Query_SELECT,
				Steps:    []int32{0},
				Nodes: []*planPb.Node{
					{
						NodeType: planPb.Node_TABLE_SCAN,
						ObjRef: &planPb.ObjectRef{
							SchemaName: "db1",
							ObjName:    tableName,
						},
					},
				},
			},
		},
	}
}

func installPreparedTableScanPlan(
	t *testing.T,
	ses *Session,
	prepareStmt *PrepareStmt,
	innerPlan *planPb.Plan,
) {
	t.Helper()
	prepareStmt.PreparePlan = &planPb.Plan{
		Plan: &planPb.Plan_Dcl{
			Dcl: &planPb.DataControl{
				DclType: planPb.DataControl_PREPARE,
				Control: &planPb.DataControl_Prepare{
					Prepare: &planPb.Prepare{
						Name: prepareStmt.Name,
						Plan: innerPlan,
					},
				},
			},
		},
	}
	prepareStmt.compiles.first = compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		ses.GetProc(), prepareStmt.PrepareStmt, false, nil, time.Now())
}

func configurePreparedAuthorizationSession(
	t *testing.T,
	ses *Session,
	execCtx *ExecCtx,
) {
	t.Helper()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "tenant1",
		User:          "alice",
		DefaultRole:   "analyst",
		TenantID:      1,
		UserID:        2,
		DefaultRoleID: 3,
	})
	ses.SetAccountId(1)
	if ses.cache == nil {
		ses.cache = &privilegeCache{}
	}
	execCtx.reqCtx = defines.AttachAccount(execCtx.reqCtx, 1, 2, 3)
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
}

func newPreparedAuthorizationWrapper(
	ses *Session,
	prepareStmt *PrepareStmt,
	innerPlan *planPb.Plan,
	binary bool,
) (*TxnComputationWrapper, *ExecCtx) {
	proc := ses.GetProc()
	ctx := statistic.ContextWithStatsInfo(context.Background(), statistic.NewStatsInfo())
	ctx = defines.AttachAccount(ctx, 1, 2, 3)
	var stmt tree.Statement
	var wrapperPlan *planPb.Plan
	if binary {
		stmt = prepareStmt.PrepareStmt
		wrapperPlan = innerPlan
	} else {
		stmt = tree.NewExecute(tree.Identifier(prepareStmt.Name))
		wrapperPlan = &planPb.Plan{
			Plan: &planPb.Plan_Dcl{
				Dcl: &planPb.DataControl{
					DclType: planPb.DataControl_EXECUTE,
					Control: &planPb.DataControl_Execute{
						Execute: &planPb.Execute{Name: prepareStmt.Name},
					},
				},
			},
		}
	}
	cw := InitTxnComputationWrapper(ses, stmt, proc)
	cw.plan = wrapperPlan
	cw.binaryPrepare = binary
	cw.stmtBorrowed = binary
	execCtx := &ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		proc:   proc,
		resper: ses.GetResponser(),
		input: &UserInput{
			stmtName:            prepareStmt.Name,
			isBinaryProtExecute: binary,
		},
	}
	return cw, execCtx
}

func newPreparedAuthorizationFixture(
	t *testing.T,
	stmtSQL string,
) (*Session, *PrepareStmt, *planPb.Plan, *preparedAuthorizationBackgroundExec) {
	t.Helper()
	// Build the fixture with a catalog-independent statement, then replace its
	// prepared AST with the real table-scan SQL.  The plan is supplied below so
	// this test does not need a live catalog while still exercising the parser's
	// SELECT/EXPLAIN statement shape.
	ses, prepareStmt, _, _ := newPreparedExecuteEnvForSQL(t, 120, "select 1")
	parsed, err := mysql.Parse(context.Background(), stmtSQL, 1)
	require.NoError(t, err)
	prepareStmt.PrepareStmt.Free()
	prepareStmt.PrepareStmt = parsed[0]
	prepareStmt.Sql = stmtSQL
	innerPlan := preparedTableScanPlan("t1")
	installPreparedTableScanPlan(t, ses, prepareStmt, innerPlan)
	bh := &preparedAuthorizationBackgroundExec{}
	bh.init()
	return ses, prepareStmt, innerPlan, bh
}

func runPreparedAuthorizationCompile(
	t *testing.T,
	ses *Session,
	prepareStmt *PrepareStmt,
	innerPlan *planPb.Plan,
	binary bool,
	allowed bool,
	bh *preparedAuthorizationBackgroundExec,
) error {
	t.Helper()
	cw, execCtx := newPreparedAuthorizationWrapper(ses, prepareStmt, innerPlan, binary)
	configurePreparedAuthorizationSession(t, ses, execCtx)
	query, err := getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(execCtx.reqCtx, objectTypeTable, 3, PrivilegeTypeSelect, "db1", "t1")
	require.NoError(t, err)
	var rows [][]interface{}
	if allowed {
		rows = [][]interface{}{{int64(3), false}}
	}
	bh.sql2result[query] = newMrsForCheckRoleHasPrivilege(rows)
	_, err = cw.Compile(execCtx, nil)
	return err
}

func TestPreparedExplainAuthorizationRechecksExecutionPrivilege(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	for _, tc := range []struct {
		name   string
		sql    string
		binary bool
	}{
		{name: "text execute select", sql: "select * from db1.t1", binary: false},
		{name: "text execute explain analyze", sql: "explain analyze select * from db1.t1", binary: false},
		{name: "text execute explain phyplan", sql: "explain phyplan select * from db1.t1", binary: false},
		{name: "binary execute select", sql: "select * from db1.t1", binary: true},
		{name: "binary explain analyze", sql: "explain analyze select * from db1.t1", binary: true},
		{name: "binary explain phyplan", sql: "explain phyplan select * from db1.t1", binary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, prepareStmt, innerPlan, bh := newPreparedAuthorizationFixture(t, tc.sql)
			defer prepareStmt.Close()
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(3, 2)] = newMrsForCheckUserGrant(
				[][]interface{}{{int64(3), int64(2), false}})

			err := runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, tc.binary, true, bh)
			require.NoError(t, err, "a granted prepared statement must reach the compile path")

			// Revoke the table privilege without clearing the session cache. A fresh
			// wrapper models a second EXECUTE/COM_STMT_EXECUTE using the same
			// prepared handle after the revoke.
			err = runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, tc.binary, false, bh)
			require.Error(t, err, "a revoked prepared statement must be rejected")

			// Re-granting the table privilege makes the same prepared handle
			// executable again after rereading committed catalog grants.
			err = runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, tc.binary, true, bh)
			require.NoError(t, err, "a re-granted prepared statement must be executable again")
		})
	}
}

func TestPreparedAuthorizationRejectsRevokedActiveRole(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	for _, tc := range []struct {
		name   string
		binary bool
	}{
		{name: "text execute", binary: false},
		{name: "binary execute", binary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, prepareStmt, innerPlan, bh := newPreparedAuthorizationFixture(t, "select * from db1.t1")
			defer prepareStmt.Close()
			var forcedPessimisticRC bool
			stub := gostub.Stub(&NewBackgroundExec, func(
				_ context.Context,
				_ FeSession,
				opts ...*BackgroundExecOption,
			) BackgroundExec {
				forcedPessimisticRC = len(opts) == 1 && opts[0] != nil && opts[0].forcePessimisticRC
				return bh
			})
			defer stub.Reset()

			roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
			bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant([][]interface{}{{int64(3), int64(2), false}})
			require.NoError(t, runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, tc.binary, true, bh))
			require.True(t, forcedPessimisticRC)

			// Revoking the active role leaves the role's table privilege intact. The
			// same prepared handle must be rejected even with a warm session cache
			// because the user no longer owns the active role.
			bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(nil)
			err := runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, tc.binary, true, bh)
			require.Error(t, err)

			// A committed re-grant restores the same
			// session and prepared handle.
			bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant([][]interface{}{{int64(3), int64(2), false}})
			require.NoError(t, runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, tc.binary, true, bh))
		})
	}
}

func TestPreparedAuthorizationActiveRoleGrantCacheBoundaries(t *testing.T) {
	t.Run("catalog error is not cached", func(t *testing.T) {
		cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
			return true, nil
		})
		defer cacheEnabledStub.Reset()

		ses, prepareStmt, innerPlan, bh := newPreparedAuthorizationFixture(t, "select * from db1.t1")
		defer prepareStmt.Close()
		stub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer stub.Reset()

		roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
		catalogErr := errors.New("role grant catalog unavailable")
		bh.sql2err[roleGrantSQL] = catalogErr
		err := runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, false, true, bh)
		require.ErrorIs(t, err, catalogErr)
		_, cached := ses.GetPrivilegeCache().getActiveRoleGrant(2, 3)
		require.False(t, cached)

		delete(bh.sql2err, roleGrantSQL)
		bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant([][]interface{}{{int64(3), int64(2), false}})
		require.NoError(t, runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, false, true, bh))
	})

	t.Run("disabled cache rechecks every execution", func(t *testing.T) {
		cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
			return false, nil
		})
		defer cacheEnabledStub.Reset()

		ses, prepareStmt, innerPlan, bh := newPreparedAuthorizationFixture(t, "select * from db1.t1")
		defer prepareStmt.Close()
		stub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer stub.Reset()

		roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
		bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant([][]interface{}{{int64(3), int64(2), false}})
		tablePrivilegeSQL := getSqlForCheckRoleHasTableLevelForStarStarWithObjType(
			objectTypeTable, 3, PrivilegeTypeSelect)
		bh.sql2result[tablePrivilegeSQL] = newMrsForCheckRoleHasPrivilege(
			[][]interface{}{{int64(3), false}})
		require.NoError(t, runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, false, true, bh))

		bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(nil)
		require.Error(t, runPreparedAuthorizationCompile(t, ses, prepareStmt, innerPlan, false, true, bh))

		var roleGrantChecks int
		for _, sql := range bh.executedSQLs {
			if sql == roleGrantSQL {
				roleGrantChecks++
			}
		}
		require.Equal(t, 2, roleGrantChecks)
	})
}

func TestHandlePreparedExplainDoesNotRebuildUnderlyingStatement(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 106, "explain select ?")
	defer prepareStmt.Close()

	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("42"), false, cw.proc.Mp()))
	_, queryPlan, savedStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)

	explainStmt := savedStmt.(*tree.ExplainStmt)
	cw.plan = queryPlan
	cw.ifIsExeccute = true
	execCtx.cw = cw
	ses.SetMysqlResultSet(&MysqlResultSet{})

	originalBuild := buildPlanWithAuthorization
	defer func() { buildPlanWithAuthorization = originalBuild }()
	buildPlanWithAuthorization = func(context.Context, FeSession, plan2.CompilerContext, tree.Statement, *plan2.PlanningInput, *tree.Select) (*planPb.Plan, error) {
		return nil, errors.New("prepared EXPLAIN must consume the initialized plan")
	}

	require.NoError(t, handleExplainStmt(ses, execCtx, explainStmt))
	require.Greater(t, ses.GetMysqlResultSet().GetRowCount(), uint64(0))
}

func TestSendPrepareResponseForExplainUsesExplainColumn(t *testing.T) {
	ctx := context.Background()
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())

	testCases := []struct {
		name          string
		sql           string
		expectedTitle func(*planPb.Query) string
	}{
		{
			name: "explain",
			sql:  "explain select ?",
			expectedTitle: func(query *planPb.Query) string {
				return plan2.GetPlanTitle(query, false)
			},
		},
		{
			name: "explain analyze",
			sql:  "explain analyze select ?",
			expectedTitle: func(query *planPb.Query) string {
				return plan2.GetPlanTitle(query, false)
			},
		},
		{
			name: "explain phyplan",
			sql:  "explain phyplan select ?",
			expectedTitle: func(query *planPb.Query) string {
				return plan2.GetPhyPlanTitle(query, false)
			},
		},
		{
			name: "explain json",
			sql:  "explain format=json select ?",
			expectedTitle: func(_ *planPb.Query) string {
				return "EXPLAIN"
			},
		},
	}

	for i, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			conn := &prepareResponseCaptureConn{}
			ioses, err := NewIOSession(conn, pu, "")
			require.NoError(t, err)
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			proto.capability &^= CLIENT_DEPRECATE_EOF
			proto.SetSession(&Session{feSessionImpl: feSessionImpl{txnHandler: &TxnHandler{}}})

			prepare := tree.NewPrepareString(tree.Identifier(getPrepareStmtName(uint32(105+i))), tc.sql)
			stmts, err := mysql.Parse(ctx, prepare.Sql, 1)
			require.NoError(t, err)
			preparePlan, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t)), prepare)
			require.NoError(t, err)
			prepareStmt := &PrepareStmt{
				Name:        preparePlan.GetDcl().GetPrepare().GetName(),
				PreparePlan: preparePlan,
				PrepareStmt: stmts[0],
			}
			defer prepareStmt.Close()

			require.NoError(t, proto.SendPrepareResponse(ctx, prepareStmt))
			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, 5)
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][5:]), "EXPLAIN returns one result column")
			require.Equal(t, uint16(1), binary.LittleEndian.Uint16(packets[0][7:]), "the inner SELECT keeps its parameter")

			resultColumn := parsePrepareColumnDefinition(t, packets[3])
			expectedTitle := tc.expectedTitle(preparePlan.GetDcl().GetPrepare().GetPlan().GetQuery())
			require.Equal(t, expectedTitle, resultColumn.name)
			require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, resultColumn.typ)
		})
	}
}

func TestRebuildPreparedExplainAnalyzeKeepsExplainColumn(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 108, "explain analyze select 1")
	defer prepareStmt.Close()

	var rebuiltColumns []*planPb.ColDef
	w := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	w.makeColumnDefDataFunc = func(_ context.Context, columns []*planPb.ColDef) ([][]byte, error) {
		rebuiltColumns = columns
		return [][]byte{[]byte("explain-column")}, nil
	}

	ses.AddTempTable("db1", "unrelated", "temp-unrelated")
	_, rebuiltPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Len(t, rebuiltColumns, 1)
	require.Equal(t, int32(types.T_varchar), rebuiltColumns[0].Typ.Id)
	require.Equal(t, plan2.GetPlanTitle(rebuiltPlan.GetQuery(), false), rebuiltColumns[0].Name)
	require.Equal(t, rebuiltColumns[0].Name, rebuiltColumns[0].OriginName)
}

func TestRebuildPreparedExplainJSONKeepsExplainColumn(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 109, "explain format=json select 1")
	defer prepareStmt.Close()

	var rebuiltColumns []*planPb.ColDef
	w := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	w.makeColumnDefDataFunc = func(_ context.Context, columns []*planPb.ColDef) ([][]byte, error) {
		rebuiltColumns = columns
		return [][]byte{[]byte("explain-column")}, nil
	}

	ses.AddTempTable("db1", "unrelated", "temp-unrelated")
	_, rebuiltPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Len(t, rebuiltColumns, 1)
	require.Equal(t, int32(types.T_varchar), rebuiltColumns[0].Typ.Id)
	require.Equal(t, "EXPLAIN", rebuiltColumns[0].Name)
	require.Equal(t, rebuiltColumns[0].Name, rebuiltColumns[0].OriginName)
	require.NotNil(t, rebuiltPlan.GetQuery())
}

func TestCompileOutputCallbackSuppressesExplainPipelineRows(t *testing.T) {
	testCases := []struct {
		name       string
		stmt       tree.Statement
		wantCalled bool
	}{
		{name: "select", stmt: &tree.Select{}, wantCalled: true},
		{name: "explain analyze", stmt: &tree.ExplainAnalyze{}, wantCalled: false},
		{name: "explain phyplan", stmt: &tree.ExplainPhyPlan{}, wantCalled: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			execCtx := &ExecCtx{reqCtx: context.Background()}
			called := false
			fill := func(*batch.Batch, *perfcounter.CounterSet) error {
				called = true
				return nil
			}
			require.NoError(t, compileOutputCallback(execCtx, nil, tc.stmt, fill)(nil, nil))
			require.Equal(t, tc.wantCalled, called)
		})
	}
}

func TestCompileOutputCallbackCapturesSelectIntoUserVariables(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ses := &Session{userDefinedVars: make(map[string]*UserDefinedVar)}
	execCtx := &ExecCtx{reqCtx: ctx}
	stmt := &tree.Select{IntoVars: []*tree.VarExpr{{Name: "out"}}}
	called := false
	fill := func(*batch.Batch, *perfcounter.CounterSet) error {
		called = true
		return nil
	}

	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(5), false, mp))
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	require.NoError(t, compileOutputCallback(execCtx, ses, stmt, fill)(bat, nil))
	require.False(t, called)
	require.NotNil(t, execCtx.selectInto)
	require.NoError(t, execCtx.selectInto.apply(ctx, ses, "select abs(-5) into @out", nil))
	variable, err := ses.GetUserDefinedVar("out")
	require.NoError(t, err)
	require.Equal(t, int64(5), variable.Value)
}

// The real frontend EXPLAIN child-planning boundary must thread the NEUTRAL
// ownership identity: the diagnostic route never owns the session's export
// executor. A reachable export-bearing paginated child is parsed and driven
// through the actual frontend EXPLAIN handler chain while the authorization
// boundary stub captures the threaded identity and delegates every check to
// the original planner: the exported paginated query composes into its
// explain plan with the captured owner exactly nil, while a nested
// export keeps the plain duplicate-owner rejection.
func TestExplainChildPlanningKeepsNeutralExportOwner(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnvForSQL(t, 107, "select 1")
	defer prepareStmt.Close()
	explainTarget := t.TempDir() + "/p137-owner-guard.csv"
	sql := "explain with q as (select 1 as a union all select 2 as a) (select a from q limit 2) order by a limit 1 offset 1 into outfile '" + explainTarget + "'"
	ses.GetTxnCompileCtx().SetContext(execCtx.reqCtx)
	stmts, err := mysql.Parse(execCtx.reqCtx, sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	explain, ok := stmts[0].(*tree.ExplainStmt)
	require.True(t, ok, "the probe must parse as the frontend EXPLAIN statement")
	ses.SetMysqlResultSet(&MysqlResultSet{})

	originalBuild := buildPlanWithAuthorization
	defer func() { buildPlanWithAuthorization = originalBuild }()
	var capturedOwner *tree.Select
	buildPlanWithAuthorization = func(reqCtx context.Context, innerSes FeSession, compiler plan2.CompilerContext, innerStmt tree.Statement, input *plan2.PlanningInput, owner *tree.Select) (*planPb.Plan, error) {
		capturedOwner = owner
		return originalBuild(reqCtx, innerSes, compiler, innerStmt, input, owner)
	}

	require.Nil(t, capturedOwner, "the neutral diagnostic threads no planning owner before planning")
	err = handleExplainStmt(ses, execCtx, explain)
	require.NoErrorf(t, err, "EXPLAIN composes the valid two-page WITH export and returns its plan under the neutral owner")
	require.Nil(t, capturedOwner, "the actual frontend EXPLAIN child planning stays ownership-neutral")
	require.NoFileExists(t, explainTarget, "explain-only composition shows the plan but leaves the export target absent")
	// The executable route stays distinct: the very statement EXPLAIN just
	// composed runs through the executor's export owner on the execution
	// path (covered by the outfile-audit and lazy-broadcast execution
	// witnesses), so this probe pins only the explain-only side. A nested
	// INTO OUTFILE authored inside the parenthesized child is not a proper
	// root and keeps its rejection.
	nestedTarget := t.TempDir() + "/p137-nested-guard.csv"
	nestedSQL := "explain with q as (select 1 as a union all select 2 as a) (select a from q limit 2 into outfile '" + nestedTarget + "') order by a limit 1"
	nestedStmts, nerr := mysql.Parse(execCtx.reqCtx, nestedSQL, 1)
	require.NoError(t, nerr, "the nested-export control parses")
	nestedExplain, nestedOK := nestedStmts[0].(*tree.ExplainStmt)
	require.Truef(t, nestedOK, "the nested-export control is an EXPLAIN statement")
	nestedErr := handleExplainStmt(ses, execCtx, nestedExplain)
	require.ErrorContainsf(t, nestedErr, "multiple LIMIT",
		"a nested INTO OUTFILE inside the parenthesized child keeps the plain duplicate-owner rejection")
	require.NoFileExists(t, nestedTarget,
		"the nested control's isolated target stays absent alongside its planning rejection")
}
