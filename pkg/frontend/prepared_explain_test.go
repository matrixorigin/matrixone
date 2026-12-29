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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planPb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestDoExplainStmtBuildsOrdinarySelect(t *testing.T) {
	ses, prepared, _, execCtx := newPreparedExecuteEnv(t, 701)
	defer prepared.Close()
	ses.SetTenantInfo(&TenantInfo{Tenant: "fixture", TenantID: 47})
	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, 47)
	execCtx.clientSQLRequest = true

	stmt, err := mysql.ParseOne(execCtx.reqCtx, "explain select 42 as answer", 1)
	require.NoError(t, err)
	defer stmt.Free()
	execCtx.stmt = stmt

	result := &MysqlResultSet{}
	ses.SetMysqlResultSet(result)
	require.NoError(t, doExplainStmt(execCtx.reqCtx, ses, stmt.(*tree.ExplainStmt)))
	lines := make([]string, 0, len(result.Data))
	for _, row := range result.Data {
		require.Len(t, row, 1)
		lines = append(lines, row[0].(string))
	}
	require.Contains(t, strings.Join(lines, "\n"), "Values Scan")
}

func TestPreparedExplainUsesBinaryParameterValues(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 104, "explain select ?")
	defer prepareStmt.Close()

	prepareStmt.params = vector.NewVec(types.T_text.ToType())
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("42"), false, cw.proc.Mp()))

	_, queryPlan, savedStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.IsType(t, &tree.ExplainStmt{}, savedStmt)
	require.Equal(t, []any{plan2.ParamValue{Value: "42", IsBin: false}}, cw.ParamVals())

	cw.plan = queryPlan
	cw.ifIsExeccute = true
	filled, err := preparedExplainPlan(execCtx.reqCtx, cw)
	require.NoError(t, err)
	require.NotSame(t, queryPlan, filled, "parameter substitution must not mutate the reusable prepared plan")
	require.NotNil(t, filled.GetQuery())
}

func TestHandlePreparedExplainDoesNotRebuildUnderlyingStatement(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 106, "explain select ?")
	defer prepareStmt.Close()

	prepareStmt.params = vector.NewVec(types.T_text.ToType())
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
	buildPlanWithAuthorization = func(context.Context, FeSession, plan2.CompilerContext, tree.Statement) (*planPb.Plan, error) {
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
				return "EXPLAIN"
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
			preparePlan, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(), prepare)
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

func TestPreparedExplainRechecksSubscriptionOnExecute(t *testing.T) {
	for i, tc := range []struct {
		name, sql    string
		subscription bool
		wantRebuild  bool
	}{
		{name: "logical subscription", sql: "explain select 1", subscription: true, wantRebuild: true},
		{name: "analyze subscription", sql: "explain analyze select 1", subscription: true, wantRebuild: true},
		{name: "physical subscription", sql: "explain phyplan analyze select 1", subscription: true, wantRebuild: true},
		{name: "logical local", sql: "explain select 1"},
		{name: "select subscription", sql: "select 1", subscription: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, uint32(700+i), tc.sql)
			defer prepared.Close()

			old := prepared.PreparePlan.GetDcl().GetPrepare()
			if tc.subscription {
				// Real subscription schemas are exercised in the BVT. This
				// fixture isolates the EXECUTE refresh from schema changes.
				old.Schemas = []*planPb.ObjectRef{{SchemaName: "src", ObjName: "v", SubscriptionName: "sub"}}
			}
			_, p, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
			require.NoError(t, err)
			if tc.wantRebuild {
				require.NotSame(t, old.Plan, p)
				require.Empty(t, prepared.PreparePlan.GetDcl().GetPrepare().GetSchemas())
			} else {
				require.Same(t, old.Plan, p)
			}
		})
	}
}

func TestPreparedExplainSubscriptionRefreshRequiresSelect(t *testing.T) {
	for _, sql := range []string{"explain execute other", "explain update t set k = 1"} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			schemas := []*planPb.ObjectRef{{SubscriptionName: "sub"}}
			require.False(t, preparedExplainNeedsSubscriptionRefresh(stmt, schemas))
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
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Len(t, rebuiltColumns, 1)
	require.Equal(t, int32(types.T_varchar), rebuiltColumns[0].Typ.Id)
	require.Equal(t, "EXPLAIN", rebuiltColumns[0].Name)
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

func TestPreparedExplainJSONResultColumnIsExplainForEveryExplainKind(t *testing.T) {
	jsonOptions := []tree.OptionElem{{Name: tree.FormatOption, Value: "json"}}
	preparedQuery := &planPb.Plan{Plan: &planPb.Plan_Query{Query: &planPb.Query{}}}

	analyze := tree.NewExplainAnalyze(&tree.Select{}, "json")
	analyze.Options = jsonOptions
	phyPlan := tree.NewExplainPhyPlan(&tree.Select{}, "json")
	phyPlan.Options = jsonOptions
	textPhyPlan := tree.NewExplainPhyPlan(&tree.Select{}, "text")

	for _, tc := range []struct {
		name string
		stmt tree.Statement
		want string
	}{
		{name: "explain analyze format=json", stmt: analyze, want: "EXPLAIN"},
		{name: "explain phyplan format=json", stmt: phyPlan, want: "EXPLAIN"},
		{name: "explain phyplan text keeps phyplan title", stmt: textPhyPlan, want: plan2.GetPhyPlanTitle(preparedQuery.GetQuery(), false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cols := getPreparedResultColumnsFor(tc.stmt, preparedQuery, false)
			require.Len(t, cols, 1)
			require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
			require.Equal(t, tc.want, cols[0].Name)
			require.Equal(t, tc.want, cols[0].OriginName)
		})
	}
}

func TestGetExplainOptionRejectsInvalidPhyPlanAndCheckValues(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		option  tree.OptionElem
		message string
	}{
		{
			name:    "phyplan value is not a boolean",
			option:  tree.OptionElem{Name: tree.PhyPlanOption, Value: "maybe"},
			message: "invalid explain option 'phyplan', valud 'maybe'",
		},
		{
			name:    "check value is not JSON",
			option:  tree.OptionElem{Name: tree.CheckOption, Value: "[not-json"},
			message: "invalid explain option 'check', valud '[not-json':",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			es, err := getExplainOption(ctx, []tree.OptionElem{tc.option})
			require.Nil(t, es)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
			require.ErrorContains(t, err, tc.message)
		})
	}
}
