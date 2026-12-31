// Copyright 2021 Matrix Origin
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

package frontend

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	util2 "github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockCompile struct {
	runFunc     func(uint64) (*util2.RunResult, error)
	getPlanFunc func() *plan.Plan
	releaseFunc func()
}

func TestShowResultMetadata(t *testing.T) {
	compiler := plan2.NewMockOptimizer(false).CurrentContext()
	ctx := compiler.GetContext()
	build := func(sql string) *TxnComputationWrapper {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		p, err := plan2.BuildPlan(compiler, stmt, false)
		require.NoError(t, err)
		return &TxnComputationWrapper{stmt: stmt, plan: p}
	}

	for _, tc := range []struct {
		sql   string
		names []string
	}{
		{"show columns from nation", []string{"Field", "Type", "Null", "Key", "Default", "Extra"}},
		{"show full columns from nation", []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}},
	} {
		cw := build(tc.sql)
		cols, err := cw.GetColumns(ctx)
		require.NoError(t, err)
		for _, col := range cols {
			require.Equal(t, defines.MYSQL_TYPE_STRING, col.(*MysqlColumn).ColumnType())
		}
		defs := getPreparedResultColumnsFor(cw.stmt, cw.plan, false)
		prepared, err := columnsToMysqlColumns(ctx, defs, cw.plan.GetQuery())
		require.NoError(t, err)
		for _, result := range [][]any{cols, prepared} {
			require.Len(t, result, len(tc.names))
			for i, name := range tc.names {
				col := result[i].(*MysqlColumn)
				require.Equal(t, name, col.Name())
				require.Equal(t, name, col.OrgName())
				require.Empty(t, col.Schema())
				require.Empty(t, col.Table())
				require.Empty(t, col.OrgTable())
			}
		}
	}

	// SHOW TABLES uses a separate rewrite for catalog visibility.
	cw := build("show tables from tpch")
	cols, err := cw.GetColumns(ctx)
	require.NoError(t, err)
	col := cols[0].(*MysqlColumn)
	require.Equal(t, "Tables_in_tpch", col.OrgName())
	require.Equal(t, "tbl", col.OrgTable())

	// A client selecting the same catalog column still gets its origin.
	cw = build("select col.attname as `Field` from mo_catalog.mo_columns col")
	cols, err = cw.GetColumns(ctx)
	require.NoError(t, err)
	col = cols[0].(*MysqlColumn)
	require.Equal(t, "mo_catalog", col.Schema())
	require.Equal(t, "col", col.Table())
	require.Equal(t, "mo_columns", col.OrgTable())
	require.Equal(t, "attname", col.OrgName())
}

func TestResourceAttemptOwnerEligible(t *testing.T) {
	require.True(t, resourceAttemptOwnerEligible(&Session{}))
	require.False(t, resourceAttemptOwnerEligible(&backSession{}))
	derived := &Session{}
	derived.ReplaceDerivedStmt(true)
	require.False(t, resourceAttemptOwnerEligible(derived))
}

func (m *mockCompile) Run(ts uint64) (*util2.RunResult, error) { return m.runFunc(ts) }
func (m *mockCompile) GetPlan() *plan.Plan                     { return m.getPlanFunc() }
func (m *mockCompile) Release()                                { m.releaseFunc() }
func (m *mockCompile) SetOriginSQL(s string)                   {}

func TestTxnComputationWrapper_Run(t *testing.T) {
	expectedResult := &util2.RunResult{AffectRows: 10}
	expectedPlan := &plan.Plan{}

	mockComp := &mockCompile{
		runFunc: func(ts uint64) (*util2.RunResult, error) {
			return expectedResult, nil
		},
		getPlanFunc: func() *plan.Plan {
			return expectedPlan
		},
		releaseFunc: func() {},
	}

	cwft := &TxnComputationWrapper{
		compile: mockComp,
	}

	// Test successful run
	res, err := cwft.Run(100)
	assert.NoError(t, err)
	assert.Equal(t, expectedResult, res)
	assert.Equal(t, expectedPlan, cwft.plan)
	assert.Equal(t, expectedResult, cwft.runResult)
	assert.Nil(t, cwft.compile) // Should be cleared after Run
}

func TestTxnComputationWrapper_Run_Error(t *testing.T) {
	expectedErr := assert.AnError
	expectedPlan := &plan.Plan{}

	mockComp := &mockCompile{
		runFunc: func(ts uint64) (*util2.RunResult, error) {
			return nil, expectedErr
		},
		getPlanFunc: func() *plan.Plan {
			return expectedPlan
		},
		releaseFunc: func() {},
	}

	cwft := &TxnComputationWrapper{
		compile: mockComp,
	}

	// Test error run
	res, err := cwft.Run(100)
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
	assert.Nil(t, res)
	assert.Equal(t, expectedPlan, cwft.plan)
	assert.Nil(t, cwft.compile)
}

// newPreparedExecuteEnv sets up a session holding a prepared "select 1" and a
// computation wrapper that executes it through the binary protocol, so tests
// can drive cw.Compile through initExecuteStmtParam.
func newPreparedExecuteEnv(t testing.TB, stmtID uint32) (*Session, *PrepareStmt, *TxnComputationWrapper, *ExecCtx) {
	return newPreparedExecuteEnvForSQL(t, stmtID, "select 1")
}

func newPreparedExecuteEnvForSQL(t testing.TB, stmtID uint32, sql string) (*Session, *PrepareStmt, *TxnComputationWrapper, *ExecCtx) {
	ctx := statistic.ContextWithStatsInfo(context.Background(), statistic.NewStatsInfo())
	ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	proc := ses.GetProc()
	require.NotNil(t, proc)
	proc.Base.SessionInfo.StorageEngine = &disttae.Engine{}

	stmtName := getPrepareStmtName(stmtID)
	prepareString := tree.NewPrepareString(tree.Identifier(stmtName), sql)
	stmts, err := mysql.Parse(ctx, prepareString.Sql, 1)
	require.NoError(t, err)
	preparePlan, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(), prepareString)
	require.NoError(t, err)

	prepareStmt := &PrepareStmt{
		Name:                stmtName,
		Sql:                 prepareString.Sql,
		PreparePlan:         preparePlan,
		PrepareStmt:         stmts[0],
		NativeMode:          ses.sqlModeHasMatrixOneNative(),
		OnlyFullGroupBy:     ses.sqlModeHasOnlyFullGroupBy(),
		onlyFullGroupBySet:  true,
		getFromSendLongData: make(map[int]struct{}),
		protocolVersion:     currentProtocolVersion(proc),
		timeZone:            ses.GetTimeZone(),
	}
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, prepareStmt))

	cw := InitTxnComputationWrapper(ses, stmts[0], proc)
	cw.plan = preparePlan.GetDcl().GetPrepare().Plan
	cw.binaryPrepare = true
	cw.stmtBorrowed = true
	execCtx := &ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		proc:   proc,
		resper: ses.GetResponser(),
		input: &UserInput{
			stmtName:            stmtName,
			isBinaryProtExecute: true,
		},
	}
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	proc.SetResolveVariableFunc(ses.txnCompileCtx.ResolveVariable)
	proc.SetResolveVariableIsBinFunc(ses.txnCompileCtx.ResolveVariableIsBin)
	proc.SetResolveVariablePrepareParamKindFunc(ses.txnCompileCtx.ResolveVariablePrepareParamKind)
	return ses, prepareStmt, cw, execCtx
}

func TestInitExecuteStmtParamPreservesBinaryFlagPerUserVariable(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 102, "select ?, ?")
	defer prepareStmt.Close()

	require.NoError(t, ses.setUserDefinedVar("binary_param", "AB\x00\x00", "", true))
	require.NoError(t, ses.SetUserDefinedVar("text_param", "text", ""))
	isBin, err := ses.txnCompileCtx.ResolveVariableIsBin("binary_param", false, false)
	require.NoError(t, err)
	require.True(t, isBin)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("text_param", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("system_var", true, false)
	require.NoError(t, err)
	require.False(t, isBin)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("missing", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	cw.proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		variable, err := ses.GetUserDefinedVar(name)
		if err != nil {
			return nil, err
		}
		return variable.Value, nil
	})
	execPlan := &plan.Execute{
		Name: prepareStmt.Name,
		Args: []*plan.Expr{
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "binary_param"}}},
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "text_param"}}},
		},
	}

	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, execPlan, "")
	require.NoError(t, err)
	require.True(t, cw.proc.GetPrepareParamIsBin(0))
	require.False(t, cw.proc.GetPrepareParamIsBin(1))
	require.Equal(t, plan2.ParamValue{Value: "AB\x00\x00", IsBin: true}, cw.paramVals[0])
	require.Equal(t, plan2.ParamValue{Value: "text", IsBin: false}, cw.paramVals[1])

	params := cw.proc.GetPrepareParams()
	require.NoError(t, ses.SetUserDefinedVar("binary_param", "now-text", ""))
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, execPlan, "")
	require.NoError(t, err)
	require.Zero(t, params.Length(), "the previous owned params must be released on successful replacement")
	require.Nil(t, params.GetData())
	require.False(t, cw.proc.GetPrepareParamIsBin(0))
	require.Equal(t, "now-text", cw.proc.GetPrepareParams().GetStringAt(0))

	current := cw.proc.GetPrepareParams()
	cw.proc.SetPrepareParams(vector.NewVec(types.T_text.ToType()))
	require.Zero(t, current.Length())
	require.Nil(t, current.GetData())
	require.False(t, cw.proc.GetPrepareParamIsBin(0), "binary metadata must not leak into the next execution")
	cw.proc.GetPrepareParams().Free(cw.proc.Mp())
	cw.proc.SetPrepareParams(nil)
}

func TestInitExecuteStmtParamPreservesNumericProtocolProvenance(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 104, "select ?, ?, ?, ?, ?, ?, ?, ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	prepareStmt.params = vector.NewVec(types.T_text.ToType())
	for _, value := range []string{
		"5", "18446744073709551615", "2024", "5.5", "5.5", "5.9", "5.9", "5",
	} {
		require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte(value), false, cw.proc.Mp()))
	}
	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_LONGLONG), 0,
		byte(defines.MYSQL_TYPE_LONGLONG), 0x80,
		byte(defines.MYSQL_TYPE_YEAR), 0,
		byte(defines.MYSQL_TYPE_FLOAT), 0,
		byte(defines.MYSQL_TYPE_DOUBLE), 0,
		byte(defines.MYSQL_TYPE_DECIMAL), 0,
		byte(defines.MYSQL_TYPE_NEWDECIMAL), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
	}

	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	for i, want := range []vector.PrepareParamKind{
		vector.PrepareParamInteger,
		vector.PrepareParamInteger,
		vector.PrepareParamInteger,
		vector.PrepareParamFloat32,
		vector.PrepareParamFloat,
		vector.PrepareParamDecimal,
		vector.PrepareParamDecimal,
		vector.PrepareParamNone,
	} {
		require.Equal(t, want, cw.proc.GetPrepareParamKind(i), "parameter %d", i)
	}
	require.Equal(t, vector.PrepareParamNone, cw.proc.GetPrepareParamKind(8))
	// An invalid parameter index must not bleed into another packed section.
	require.False(t, cw.proc.GetPrepareParamIsBin(8))

	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
	}
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	for i := 0; i < prepareStmt.params.Length(); i++ {
		require.Equal(t, vector.PrepareParamNone, cw.proc.GetPrepareParamKind(i),
			"parameter %d retained stale numeric metadata", i)
	}
}

func TestInitExecuteStmtJSONArrayInsertParameterKinds(t *testing.T) {
	const query = "select json_array_insert('[0]', ?, ?, ?, ?)"
	ses, stmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 105, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		stmt.Close()
	}()

	stmt.params = vector.NewVec(types.T_text.ToType())
	for _, value := range []string{"$[0]", "0.1", "$[last]", "9"} {
		require.NoError(t, vector.AppendBytes(stmt.params, []byte(value), false, cw.proc.Mp()))
	}
	stmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_FLOAT), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_LONGLONG), 0,
	}
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, stmt.Name)
	require.NoError(t, err)
	for i, want := range []vector.PrepareParamKind{
		vector.PrepareParamNone, vector.PrepareParamFloat32, vector.PrepareParamNone, vector.PrepareParamInteger,
	} {
		require.Equal(t, want, cw.proc.GetPrepareParamKind(i), "parameter %d", i)
	}
}

func TestBinaryProtocolPrepareParamKind(t *testing.T) {
	for _, test := range []struct {
		mysqlType defines.MysqlType
		want      vector.PrepareParamKind
	}{
		{defines.MYSQL_TYPE_TINY, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_SHORT, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_INT24, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_LONG, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_LONGLONG, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_YEAR, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_BIT, vector.PrepareParamInteger},
		{defines.MYSQL_TYPE_FLOAT, vector.PrepareParamFloat32},
		{defines.MYSQL_TYPE_DOUBLE, vector.PrepareParamFloat},
		{defines.MYSQL_TYPE_DECIMAL, vector.PrepareParamDecimal},
		{defines.MYSQL_TYPE_NEWDECIMAL, vector.PrepareParamDecimal},
		{defines.MYSQL_TYPE_BLOB, vector.PrepareParamBinaryString},
		{defines.MYSQL_TYPE_TINY_BLOB, vector.PrepareParamBinaryString},
		{defines.MYSQL_TYPE_MEDIUM_BLOB, vector.PrepareParamBinaryString},
		{defines.MYSQL_TYPE_LONG_BLOB, vector.PrepareParamBinaryString},
		{defines.MYSQL_TYPE_TEXT, vector.PrepareParamNone},
		{defines.MYSQL_TYPE_VAR_STRING, vector.PrepareParamNone},
	} {
		require.Equal(t, test.want, binaryProtocolPrepareParamKind(test.mysqlType), "type %v", test.mysqlType)
	}
}

func TestSQLVariablePrepareParamKind(t *testing.T) {
	for _, test := range []struct {
		oid  types.T
		want vector.PrepareParamKind
	}{
		{types.T_bool, vector.PrepareParamBoolean},
		{types.T_bit, vector.PrepareParamInteger},
		{types.T_int64, vector.PrepareParamInteger},
		{types.T_uint64, vector.PrepareParamInteger},
		{types.T_year, vector.PrepareParamInteger},
		{types.T_float32, vector.PrepareParamFloat32},
		{types.T_float64, vector.PrepareParamFloat},
		{types.T_decimal128, vector.PrepareParamDecimal},
		{types.T_varchar, vector.PrepareParamNone},
		{types.T_binary, vector.PrepareParamBinaryString},
		{types.T_varbinary, vector.PrepareParamBinaryString},
		{types.T_blob, vector.PrepareParamBinaryString},
	} {
		require.Equal(t, test.want, prepareParamKindFromType(test.oid), "type %v", test.oid)
	}
	require.Equal(t, vector.PrepareParamBoolean, prepareParamKindFromValue(true))
	require.Equal(t, vector.PrepareParamInteger, prepareParamKindFromValue(uint64(5)))
	require.Equal(t, vector.PrepareParamFloat32, prepareParamKindFromValue(float32(5)))
	require.Equal(t, vector.PrepareParamFloat, prepareParamKindFromValue(float64(5)))
	require.Equal(t, vector.PrepareParamNone, prepareParamKindFromValue("5"))
}

func TestPreparedSetExpressionParamsAfterInit(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 108, "set @prepared_set_value = ? + 1")
	defer prepareStmt.Close()

	install := func(value string) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.params = params

		_, _, stmt, _, _, err := initExecuteStmtParam(
			execCtx, ses, cw, nil, prepareStmt.Name)
		require.NoError(t, err)
		require.IsType(t, &tree.SetVar{}, stmt)
		require.Equal(t, value, cw.proc.GetPrepareParams().GetStringAt(0))
		return params
	}

	first := install("41")
	second := install("9")
	first.Free(cw.proc.Mp())
	require.Equal(t, "9", cw.proc.GetPrepareParams().GetStringAt(0))
	require.Same(t, second, prepareStmt.params)
}

func TestExecuteWithUndefinedUserVariable(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 103, "select ?")
	defer prepareStmt.Close()

	arg := &plan.Expr{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "unassigned"}}}
	params, values, binary, kinds, err := buildExecuteUserParams(cw.proc, []*plan.Expr{arg})
	require.NoError(t, err)
	defer params.Free(cw.proc.Mp())
	require.True(t, params.IsNull(0))
	require.Equal(t, []any{plan2.ParamValue{Value: nil}}, values)
	require.Equal(t, []bool{false}, binary)
	require.Equal(t, []vector.PrepareParamKind{vector.PrepareParamNone}, kinds)

	// SQL reads must not create a variable or change strict internal lookups.
	_, err = ses.GetUserDefinedVar("unassigned")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
}

func TestSQLExecuteUnknownStatement(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 104, "select 1")
	defer prepared.Close()
	name := "missing_stmt"
	_, err := ses.GetPrepareStmt(execCtx.reqCtx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))

	check := func(err error) {
		t.Helper()
		var sqlErr *moerr.Error
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, moerr.ErrUnknownStmtHandler, sqlErr.ErrorCode())
		require.Equal(t, moerr.ER_UNKNOWN_STMT_HANDLER, sqlErr.MySQLCode())
		require.Equal(t, "HY000", sqlErr.SqlState())
	}
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, &plan.Execute{Name: name}, "")
	check(err)
	can, err := statementCanBeExecutedInUncommittedTransaction(execCtx.reqCtx, ses, tree.NewExecute(tree.Identifier(name)))
	require.False(t, can)
	check(err)

	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
}

func TestInitExecuteStmtParamFreesParamsOnResolveError(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 103, "select ?, ?")
	defer prepareStmt.Close()
	require.NoError(t, ses.SetUserDefinedVar("first", "allocated", ""))
	cw.proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "second" {
			return nil, assert.AnError
		}
		variable, err := ses.GetUserDefinedVar(name)
		if err != nil {
			return nil, err
		}
		return variable.Value, nil
	})
	execPlan := &plan.Execute{
		Name: prepareStmt.Name,
		Args: []*plan.Expr{
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "first"}}},
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "second"}}},
		},
	}
	params, _, _, _, err := buildExecuteUserParams(cw.proc, execPlan.Args)
	require.ErrorIs(t, err, assert.AnError)
	require.Zero(t, params.Length())
	require.Nil(t, params.GetData())
	require.Nil(t, params.GetArea())
}

func TestResolveVariableIsBinHonorsStoredProcedureScope(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 104)
	defer prepareStmt.Close()
	require.NoError(t, ses.setUserDefinedVar("v1", "session-binary", "", true))
	require.NoError(t, ses.setUserDefinedVar("session_only", "session-binary", "", true))
	scopes := []map[string]interface{}{
		{"v1": int64(10)},
		{"v1": int64(20), "inner": int64(30)},
	}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.VarScopeKey{}, &scopes)
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.InSp{}, true)

	value, err := ses.txnCompileCtx.ResolveVariable("V1", false, false)
	require.NoError(t, err)
	require.Equal(t, int64(20), value)
	isBin, err := ses.txnCompileCtx.ResolveVariableIsBin("V1", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	kind, err := ses.txnCompileCtx.ResolveVariablePrepareParamKind("V1", false, false)
	require.NoError(t, err)
	require.Equal(t, vector.PrepareParamInteger, kind)

	value, err = ses.txnCompileCtx.ResolveVariable("session_only", false, false)
	require.NoError(t, err)
	require.Equal(t, "session-binary", value)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("session_only", false, false)
	require.NoError(t, err)
	require.True(t, isBin)
	kind, err = ses.txnCompileCtx.ResolveVariablePrepareParamKind("session_only", false, false)
	require.NoError(t, err)
	require.Equal(t, vector.PrepareParamBinaryString, kind)
}

func TestResolveVariableSystemScopeIgnoresStoredProcedureLocal(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 106)
	defer prepareStmt.Close()
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "optimizer_hints", ""))
	scopes := []map[string]interface{}{{"optimizer_hints": "applyIndices=1"}}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.VarScopeKey{}, &scopes)
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.InSp{}, true)

	for _, local := range []interface{}{"applyIndices=1", nil} {
		scopes[0]["optimizer_hints"] = local
		value, err := ses.txnCompileCtx.ResolveVariable("OPTIMIZER_HINTS", false, false)
		require.NoError(t, err)
		require.Equal(t, local, value, "ordinary lookup still reads the procedure local")
		value, err = ses.txnCompileCtx.ResolveVariable("OPTIMIZER_HINTS", true, false)
		require.NoError(t, err)
		require.Equal(t, "", value, "system lookup must read the session value")
	}

	scopes[0]["autocommit"] = int64(0)
	wantGlobal, err := ses.GetGlobalSysVar("autocommit")
	require.NoError(t, err)
	value, err := ses.txnCompileCtx.ResolveVariable("AUTOCOMMIT", true, true)
	require.NoError(t, err)
	require.Equal(t, wantGlobal, value, "global lookup must also bypass procedure locals")
}

func TestBuildExecuteUserParamsHonorsStoredProcedureScope(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 105)
	defer prepareStmt.Close()
	require.NoError(t, ses.setUserDefinedVar("local_shadow", "session-binary", "", true))
	require.NoError(t, ses.setUserDefinedVar("session_only", "session-binary", "", true))
	scopes := []map[string]interface{}{
		{"local_only": int64(10), "local_shadow": int64(20)},
	}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.VarScopeKey{}, &scopes)
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.InSp{}, true)

	args := []*plan.Expr{
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "local_only"}}},
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "local_shadow"}}},
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "session_only"}}},
	}
	params, paramVals, paramIsBin, paramKinds, err := buildExecuteUserParams(cw.proc, args)
	require.NoError(t, err)
	defer params.Free(cw.proc.Mp())

	require.Equal(t, []bool{false, false, true}, paramIsBin)
	require.Equal(t, []vector.PrepareParamKind{
		vector.PrepareParamInteger,
		vector.PrepareParamInteger,
		vector.PrepareParamNone,
	}, paramKinds)
	require.Equal(t, []any{
		plan2.ParamValue{Value: int64(10), IsBin: false},
		plan2.ParamValue{Value: int64(20), IsBin: false},
		plan2.ParamValue{Value: "session-binary", IsBin: true},
	}, paramVals)
	require.Equal(t, "10", params.GetStringAt(0))
	require.Equal(t, "20", params.GetStringAt(1))
	require.Equal(t, "session-binary", params.GetStringAt(2))
}

// A nil cached compile means the statement was rejected for prepare-time
// compile (e.g. AP query hitting ErrCantCompileForPrepare). Execute must not
// retry that doomed compile on every run; the cache stays nil and the regular
// compile path (isPrepare=false) takes over.
func TestPreparedDDLNeedsCatalogRefresh(t *testing.T) {
	testCases := []struct {
		sql      string
		expected bool
	}{
		{sql: "create pitr p for account range 1 'd'", expected: true},
		{sql: "create database db", expected: false},
		{sql: "create database sub from pub publication p", expected: true},
		{sql: "drop database db", expected: true},
		{sql: "create table dst clone src", expected: true},
		{sql: "alter table t add partition (partition p1 values in (null))", expected: true},
		{sql: "alter table t add partition (partition p2 values less than (10))", expected: true},
		{sql: "alter table t add column c int", expected: false},
		{sql: "alter table t rename to u", expected: false},
		{sql: "alter table a.t rename to u", expected: false},
		{sql: "alter table t rename to db2.u", expected: true},
		{sql: "alter table a.t rename to b.u", expected: true},
		{sql: "alter table a.t add column c int, rename to b.u", expected: true},
		{sql: "truncate table t", expected: false},
	}
	for _, testCase := range testCases {
		statements, err := mysql.Parse(context.Background(), testCase.sql, 1)
		require.NoError(t, err)
		require.Len(t, statements, 1)
		require.Equal(t, testCase.expected, preparedDDLNeedsCatalogRefresh(statements[0]))
		statements[0].Free()
	}
}

func TestPreparedShowNeedsCatalogRefresh(t *testing.T) {
	for _, stmt := range []tree.Statement{
		&tree.ShowCreateDatabase{}, &tree.ShowCreateTable{}, &tree.ShowCreateView{},
		&tree.ShowStatus{}, &tree.ShowTables{}, &tree.ShowColumns{}, &tree.ShowTableStatus{}, &tree.ShowIndex{},
		&tree.ShowTableNumber{}, &tree.ShowColumnNumber{}, &tree.ShowTableValues{},
	} {
		require.True(t, preparedShowNeedsCatalogRefresh(stmt), "%T", stmt)
	}
	require.False(t, preparedShowNeedsCatalogRefresh(&tree.ShowDatabases{}))
	require.False(t, preparedShowNeedsCatalogRefresh(&tree.Select{}))
}

func TestPrepareSchemaAccountID(t *testing.T) {
	require.Equal(t, uint32(7), prepareSchemaAccountID(7, &plan.ObjectRef{SchemaName: "db", ObjName: "t"}))
	require.Equal(t, uint32(11), prepareSchemaAccountID(7, &plan.ObjectRef{
		SchemaName: "db", ObjName: "t", PubInfo: &plan.PubInfo{TenantId: 11},
	}))
	require.Equal(t, uint32(sysAccountID), prepareSchemaAccountID(7, &plan.ObjectRef{
		SchemaName: catalog.MO_SYSTEM, ObjName: catalog.MO_STATEMENT,
	}))
}

func TestPreparedSubscriptionSchemaChanged(t *testing.T) {
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	resolve := func(
		ref *plan.ObjectRef,
		def *plan.TableDef,
		err error,
	) preparedSchemaResolver {
		return func(databaseName, tableName string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
			require.Equal(t, "sub", databaseName)
			require.Equal(t, "src", tableName)
			return ref, def, err
		}
	}
	stableRef := &plan.ObjectRef{
		Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	stableDef := &plan.TableDef{DbId: 2, TblId: 3, Version: 4}
	stableResolver := resolve(stableRef, stableDef, nil)

	changed, err := preparedSubscriptionSchemaChanged(stableResolver, expected)
	require.NoError(t, err)
	require.False(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(stableResolver, &plan.ObjectRef{
		SubscriptionName: "sub",
		ObjName:          "src",
	})
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(nil, nil, nil), expected)
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(
		&plan.ObjectRef{
			Obj: 3, SchemaName: "publisher_db", ObjName: "src",
			SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 12},
		},
		stableDef,
		nil,
	), expected)
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(
		stableRef,
		&plan.TableDef{DbId: 2, TblId: 3, Version: 5},
		nil,
	), expected)
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(
		nil,
		nil,
		assert.AnError,
	), expected)
	require.ErrorIs(t, err, assert.AnError)
	require.False(t, changed)
}

func TestPreparedSubscriptionSchemaChangedUsesLogicalName(t *testing.T) {
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	changed, err := preparedSubscriptionSchemaChanged(func(
		databaseName, tableName string, _ *plan.Snapshot,
	) (*plan.ObjectRef, *plan.TableDef, error) {
		require.Equal(t, "sub", databaseName)
		require.Equal(t, "src", tableName)
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}, expected)
	require.NoError(t, err)
	require.False(t, changed)
}

func TestPreparedSubscriptionSchemaChangedUsesDependencySnapshot(t *testing.T) {
	snapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 7},
	}
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
		Snapshot: snapshot,
	}
	calls := 0
	changed, err := preparedSubscriptionSchemaChanged(func(
		databaseName, tableName string, gotSnapshot *plan.Snapshot,
	) (*plan.ObjectRef, *plan.TableDef, error) {
		calls++
		if calls == 1 {
			require.Nil(t, gotSnapshot)
		} else {
			require.Equal(t, snapshot, gotSnapshot)
		}
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}, expected)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, 2, calls)
}

func TestPreparedSubscriptionsNeedValidation(t *testing.T) {
	require.False(t, preparedSubscriptionsNeedValidation(
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{},
	))
	require.True(t, preparedSubscriptionsNeedValidation(
		timestamp.Timestamp{PhysicalTime: 200},
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{},
	))
	require.False(t, preparedSubscriptionsNeedValidation(
		timestamp.Timestamp{PhysicalTime: 200},
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{PhysicalTime: 200},
	))
}

func TestPreparedNamedSnapshotsNeedValidation(t *testing.T) {
	namedSnapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{
			Name: "snap",
		},
	}
	unnamedSnapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
	}
	metadataTS := timestamp.Timestamp{PhysicalTime: 200}
	prepareTS := timestamp.Timestamp{PhysicalTime: 100}

	require.True(t, preparedNamedSnapshotsNeedValidation(
		[]*plan.ObjectRef{{Snapshot: namedSnapshot}},
		metadataTS,
		prepareTS,
		timestamp.Timestamp{},
	))
	require.False(t, preparedNamedSnapshotsNeedValidation(
		[]*plan.ObjectRef{{Snapshot: unnamedSnapshot}},
		metadataTS,
		prepareTS,
		timestamp.Timestamp{},
	))
	require.False(t, preparedNamedSnapshotsNeedValidation(
		[]*plan.ObjectRef{{Snapshot: namedSnapshot}},
		metadataTS,
		prepareTS,
		metadataTS,
	))
}

func TestCurrentTxnSnapshotTS(t *testing.T) {
	ses, prepareStmt, _, _ := newPreparedExecuteEnv(t, 100)
	defer prepareStmt.Close()

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7}
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().SnapshotTS().Return(snapshot)
	ses.proc.Base.TxnOperator = txnOperator

	require.Equal(t, snapshot, currentTxnSnapshotTS(ses))
}

func TestInitExecuteStmtParamUsesTxnSnapshotAfterRebuild(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7}
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().SnapshotTS().Return(snapshot)
	txnOperator.EXPECT().NextSequence().Return(uint64(1)).AnyTimes()
	ses.proc.Base.TxnOperator = txnOperator
	ses.advanceDDLVersion()

	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Equal(t, snapshot, prepareStmt.Ts)
	require.Equal(t, ses.getDDLVersion(), prepareStmt.ddlVersion)
}

func TestTimedPreparedRebuildDiscardsStaleCompile(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepared.Close()
	oldPlan := prepared.PreparePlan
	prepared.compile = compile.NewCompile("", "", prepared.Sql, "", "", nil,
		cw.proc, prepared.PrepareStmt, false, nil, time.Now())
	prepared.needsRebuild = true

	limit := &selectExecutionLimit{
		deadline:        time.Now().Add(-time.Second),
		timeoutErr:      moerr.NewQueryTimeout(execCtx.reqCtx),
		deferUntilBound: true,
	}
	execCtx.selectExecutionLimit = limit
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, moerr.IsMoErrCode(limit.finish(err), moerr.ErrQueryTimeout))
	execCtx.selectExecutionLimit = nil
	require.NotSame(t, oldPlan, prepared.PreparePlan)
	require.Nil(t, prepared.compile)

	cached, bound, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.NoError(t, err)
	require.Nil(t, cached)
	require.Same(t, prepared.PreparePlan.GetDcl().GetPrepare().Plan, bound)
}

func TestInitExecuteStmtParamRetriesStalePreparedPlan(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepared.Close()
	original := prepared.PreparePlan

	prepared.needsRebuild = true
	prepared.cloneSQL = "select from"
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.Error(t, err)
	require.True(t, prepared.needsRebuild)
	require.Same(t, original, prepared.PreparePlan)

	prepared.cloneSQL = ""
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.NoError(t, err)
	require.False(t, prepared.needsRebuild)
	refreshed := prepared.PreparePlan
	require.NotSame(t, original, refreshed)

	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.NoError(t, err)
	require.Same(t, refreshed, prepared.PreparePlan)
}

func TestInitExecuteStmtParamSkipsPrepareCompileWithoutCache(t *testing.T) {
	_, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 100)
	defer prepareStmt.Close()

	ret, err := cw.Compile(execCtx, nil)
	require.NoError(t, err)
	require.NotNil(t, ret)
	require.Nil(t, prepareStmt.compile)
}

// Without a schema change the cached compile must be reused as-is instead of
// being released and rebuilt on every execute: the per-execution recompilation
// regressed TPCC by 25%. Stale pipeline state is cleared by Compile.Reset
// (see Scope.resetForReuse) before the reused compile runs.
// See https://github.com/matrixorigin/matrixone/issues/25614.
func TestInitExecuteStmtParamReusesCachedCompileWhenNoSchemaChange(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	// The sentinel cached compile carries no plan; a recompilation would
	// replace it with a freshly built compile.
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compile = sentinel

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Same(t, sentinel, retComp)
	require.Same(t, sentinel, prepareStmt.compile)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
}

func TestInitExecuteStmtParamTransfersFreshCloneOwnership(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	prepareStmt.cloneSQL = preparedCloneSQL(clone, "prepare_db")

	_, _, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.True(t, owned)

	executionClone := executionStmt.(*tree.CloneTable)
	require.Equal(t, tree.Identifier("prepare_db"), executionClone.SrcTable.SchemaName)
	cw.stmt = executionStmt
	cw.stmtBorrowed = !owned
	cw.Free()

	require.Empty(t, executionClone.SrcTable.SchemaName)
	require.Empty(t, executionClone.SrcTable.ObjectName)
	require.Empty(t, executionClone.CreateTable.Table.SchemaName)
	require.Empty(t, executionClone.CreateTable.Table.ObjectName)
}

func TestTxnComputationWrapperKeepsSharedPreparedStatement(t *testing.T) {
	stmt := &trackedStatement{}
	cw := &TxnComputationWrapper{
		stmt:         stmt,
		stmtBorrowed: true,
	}

	cw.Free()
	require.Zero(t, stmt.freed)
}

func TestGetComputationWrapperMarksBinaryPreparedStatementBorrowed(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	stmt := &trackedStatement{}
	execCtx.input.stmt = stmt
	execCtx.input.preparePlan = prepareStmt.PreparePlan

	wrappers, err := GetComputationWrapper(execCtx, "", "root", nil, execCtx.proc, ses)
	require.NoError(t, err)
	require.Len(t, wrappers, 1)

	wrapper := wrappers[0].(*TxnComputationWrapper)
	require.True(t, wrapper.stmtBorrowed)
	wrapper.Free()
	require.Zero(t, stmt.freed, "an early binary EXECUTE error must not free the shared prepared AST")
}

func TestTxnComputationWrapperResetTransfersStatementOwnership(t *testing.T) {
	borrowed := &trackedStatement{}
	replanned := &trackedStatement{}
	wrapper := &TxnComputationWrapper{
		stmt:         borrowed,
		stmtBorrowed: true,
	}

	wrapper.ResetPlanAndStmt(replanned)
	require.Zero(t, borrowed.freed)
	require.False(t, wrapper.stmtBorrowed)

	wrapper.Free()
	require.Equal(t, 1, replanned.freed)
}

func TestCompilerContextReleasesFreshCloneForExplainExecute(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()
	ses.GetTxnCompileCtx().tcw = cw

	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	prepareStmt.cloneSQL = preparedCloneSQL(clone, "prepare_db")

	_, stmt, err := ses.GetTxnCompileCtx().InitExecuteStmtParam(
		&plan.Execute{Name: prepareStmt.Name},
	)
	require.NoError(t, err)
	require.Nil(t, stmt, "EXPLAIN consumes only the prepared plan and must release its fresh CLONE AST")
}

func TestInitExecuteStmtParamReusesStableSubscriptionSelect(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Schemas = []*plan.ObjectRef{expected}
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compile = sentinel

	retComp, _, _, _, _, err := initExecuteStmtParamWithResolver(
		execCtx, ses, cw, nil, prepareStmt.Name,
		func(string, string, *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
			return &plan.ObjectRef{
					Obj: 3, SchemaName: "publisher_db", ObjName: "src",
					SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
				},
				&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
		},
	)
	require.NoError(t, err)
	require.Same(t, sentinel, retComp)
	require.Same(t, sentinel, prepareStmt.compile)
}

func BenchmarkInitExecuteStmtParamReusesStableSubscriptionSelect(b *testing.B) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(b, 101)
	defer prepareStmt.Close()

	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Schemas = []*plan.ObjectRef{expected}
	resolve := func(string, string, *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _, _, _, err := initExecuteStmtParamWithResolver(
			execCtx, ses, cw, nil, prepareStmt.Name, resolve)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestInitExecuteStmtParamRebuildsWhenTempTableMappingChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 102)
	defer prepareStmt.Close()

	oldColDefData := [][]byte{[]byte("old-int-column")}
	newColDefData := [][]byte{[]byte("new-varchar-column")}
	prepareStmt.ColDefData = oldColDefData
	execCtx.prepareColDef = oldColDefData
	w := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	w.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		return newColDefData, nil
	}

	oldPlan := prepareStmt.PreparePlan
	ses.AddTempTable("db1", "unrelated", "temp-unrelated")

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, oldPlan, prepareStmt.PreparePlan)
	require.Same(t, prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan, retPlan)
	require.NotNil(t, retStmt)
	require.Equal(t, ses.GetTempTableVersion(), prepareStmt.tempTableVersion)
	require.Equal(t, newColDefData, prepareStmt.ColDefData)
	require.Equal(t, newColDefData, execCtx.prepareColDef)
}

func TestPreparedGroupConcatRejectedExecuteDoesNotPublishFloor(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 28677, "select group_concat(?) as gc")
	defer prepared.Close()

	prepared.groupConcatMaxLen = 64
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "group_concat_max_len", int64(1024)))
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.ErrorContains(t, err, "Incorrect arguments to EXECUTE")
	require.Equal(t, uint64(64), prepared.groupConcatMaxLen)
}

func TestPreparedGroupConcatRebuildRejectedExecuteRefreshesWireMetadata(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 28680, "select group_concat(?) as gc")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepared.Close()
	}()

	prepared.groupConcatMaxLen = 64
	oldMetadata := [][]byte{[]byte("old")}
	newMetadata := [][]byte{[]byte("new")}
	prepared.ColDefData = oldMetadata
	execCtx.prepareColDef = oldMetadata
	metadataCalls := 0
	writer := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	writer.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		metadataCalls++
		return newMetadata, nil
	}

	ses.AddTempTable("db1", "unrelated", "temp-unrelated")
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "group_concat_max_len", int64(1024)))
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.ErrorContains(t, err, "Incorrect arguments to EXECUTE")
	require.True(t, prepared.needsRebuild)
	require.Equal(t, 1, metadataCalls)
	require.Equal(t, uint64(64), prepared.groupConcatMaxLen)
	require.Equal(t, oldMetadata, prepared.ColDefData)
	require.Equal(t, oldMetadata, execCtx.prepareColDef)

	proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
	require.NoError(t, proto.ParseExecuteData(execCtx.reqCtx, cw.proc, prepared,
		buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "abcdef"), 0))
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "group_concat_max_len", int64(64)))
	_, _, stmt, _, owned, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.NoError(t, err)
	if owned && stmt != nil {
		stmt.Free()
	}
	require.False(t, prepared.needsRebuild)
	require.Equal(t, 2, metadataCalls)
	require.Equal(t, uint64(64), prepared.groupConcatMaxLen)
	require.Equal(t, newMetadata, prepared.ColDefData)
	require.Equal(t, newMetadata, execCtx.prepareColDef)
}

func TestInitExecuteStmtParamRebuildsWhenProtocolVersionChanges(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)

	for i, test := range []struct {
		name string
		from int64
		to   int64
	}{
		{name: "existing upgrade", from: defines.MORPCVersion4, to: defines.MORPCVersion5},
		{name: "existing rollback", from: defines.MORPCVersion5, to: defines.MORPCVersion4},
		{name: "upgrade", from: defines.MORPCVersion7, to: defines.MORPCVersion8},
		{name: "rollback", from: defines.MORPCVersion8, to: defines.MORPCVersion7},
	} {
		t.Run(test.name, func(t *testing.T) {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.from)
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, uint32(107+i))
			defer prepareStmt.Close()
			require.Equal(t, test.from, prepareStmt.protocolVersion)
			oldPlan := prepareStmt.PreparePlan
			execCtx.cw = cw
			cw.protocolVersion = test.from
			cw.indexStats = []indexPrefixDependency{{}}

			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.to)
			retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			require.Nil(t, retComp)
			require.NotNil(t, retPlan)
			require.NotNil(t, retStmt)
			require.NotSame(t, oldPlan, prepareStmt.PreparePlan)
			require.Equal(t, test.to, prepareStmt.protocolVersion)
			require.Equal(t, test.to, cw.protocolVersion)
			require.Empty(t, cw.indexStats)
		})
	}
}

func TestInitExecuteStmtParamKeepsOldStateWhenColumnMetadataRefreshFails(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 103)
	defer prepareStmt.Close()

	oldPlan := prepareStmt.PreparePlan
	oldColDefData := [][]byte{[]byte("old-int-column")}
	prepareStmt.ColDefData = oldColDefData
	execCtx.prepareColDef = oldColDefData
	w := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	w.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		return nil, errors.New("column metadata refresh failed")
	}

	ses.AddTempTable("db1", "unrelated", "temp-unrelated")
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.EqualError(t, err, "column metadata refresh failed")
	require.Same(t, oldPlan, prepareStmt.PreparePlan)
	require.Equal(t, oldColDefData, prepareStmt.ColDefData)
	require.Equal(t, oldColDefData, execCtx.prepareColDef)
	require.NotEqual(t, ses.GetTempTableVersion(), prepareStmt.tempTableVersion)
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenSQLModePresenceChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 106)
	defer prepareStmt.Close()

	originalPlan := prepareStmt.PreparePlan
	require.False(t, prepareStmt.NativeMode)

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "MATRIXONE_NATIVE"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.NativeMode)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenOnlyFullGroupByChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 109)
	defer prepareStmt.Close()

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", ""))
	prepareStmt.OnlyFullGroupBy = false
	prepareStmt.onlyFullGroupBySet = true
	originalPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.OnlyFullGroupBy)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)

	rebuiltPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", ""))
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.False(t, prepareStmt.OnlyFullGroupBy)
	require.NotSame(t, rebuiltPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamRebuildsWhenTimeZoneChanges(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 107)
	scalarSQL(t, ses, wire, "set time_zone = '+00:00'")
	scalarSQL(t, ses, wire, "prepare s from 'select 1'")
	prepareStmt, err := ses.GetPrepareStmt(t.Context(), "s")
	require.NoError(t, err)
	require.Same(t, ses.GetTimeZone(), prepareStmt.timeZone)

	for _, tc := range []struct {
		sql  string
		zone string
	}{
		{"set time_zone = '+08:00'", "+08:00"},
		{"set @@time_zone = '+00:00'", "+00:00"},
		{"set session time_zone = default", "SYSTEM"},
	} {
		oldPlan := prepareStmt.PreparePlan
		cached := &trackedStatement{}
		ses.cacheTestPlan("cached-time-zone", []tree.Statement{cached}, []*plan.Plan{{}})
		scalarSQL(t, ses, wire, tc.sql)
		zone, err := ses.GetSessionSysVar("time_zone")
		require.NoError(t, err)
		require.Equal(t, tc.zone, zone, tc.sql)
		require.False(t, ses.planCache.isCached("cached-time-zone"), tc.sql)
		require.Equal(t, 1, cached.freed, tc.sql)

		requireScalarText(t, scalarSQL(t, ses, wire, "execute s"), "1")
		require.NotSame(t, oldPlan, prepareStmt.PreparePlan, tc.sql)
		require.Same(t, ses.GetTimeZone(), prepareStmt.timeZone, tc.sql)
		require.Same(t, ses.GetTimeZone(), ses.GetProc().GetSessionInfo().TimeZone, tc.sql)

		rebuilt := prepareStmt.PreparePlan
		requireScalarText(t, scalarSQL(t, ses, wire, "execute s"), "1")
		require.Same(t, rebuilt, prepareStmt.PreparePlan, tc.sql)
	}
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenNoUnsignedSubtractionChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 112)
	defer prepareStmt.Close()

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	prepareStmt.NoUnsignedSubtraction = false
	originalPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY,NO_UNSIGNED_SUBTRACTION"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.NoUnsignedSubtraction)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)

	rebuiltPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.False(t, prepareStmt.NoUnsignedSubtraction)
	require.NotSame(t, rebuiltPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamBypassesButRetainsCachedTopologyForExplicitSchedulingIntent(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 102)
	defer prepareStmt.Close()

	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compile = sentinel
	require.NoError(t, ses.SetSessionSysVar(context.Background(), queryMaxWorkers, int64(2)))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.Same(t, sentinel, prepareStmt.compile)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
}

func TestRebuildPreparePlanUsesPreparedRootSQL(t *testing.T) {
	const preparedSQL = "create view v as select 1"
	const executeSQL = "execute prepared_view"
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnvForSQL(t, 106, preparedSQL)
	defer prepareStmt.Close()
	prepareStmt.Name = "prepared_view"
	prepareStmt.schedulingSQLMode = "ANSI_QUOTES"
	ses.SetSql(executeSQL)
	ses.GetTxnCompileCtx().SetDatabase("execute_db")

	rebuilt, err := rebuildPreparePlan(
		execCtx,
		ses,
		prepareStmt,
		func(_ context.Context, _ FeSession, compilerCtx plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
			require.Equal(t, prepareStmt.defaultDatabase, compilerCtx.DefaultDatabase())
			return plan2.BuildPlan(&preparedViewCompilerContext{CompilerContext: compilerCtx}, stmt, false)
		},
	)
	require.NoError(t, err)
	prepareStmt.PreparePlan = rebuilt
	requirePreparedViewRootSQL(t, prepareStmt, preparedSQL)
	require.Equal(t, executeSQL, ses.GetSql())
	require.Equal(t, executeSQL, ses.GetTxnCompileCtx().GetRootSql())
	require.Equal(t, "execute_db", ses.GetTxnCompileCtx().GetDatabase())
}

func TestRebuildPreparePlanRetainsUnusedParameters(t *testing.T) {
	ses, prepared, _, execCtx := newPreparedExecuteEnvForSQL(t, 109,
		"with c as (select ? as v) select ?")
	defer prepared.Close()
	prepared.parameters = &tree.ParameterRange{First: 1, Count: 2}

	rebuilt, err := rebuildPreparePlan(execCtx, ses, prepared,
		func(_ context.Context, _ FeSession, _ plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
			return plan2.BuildPlan(plan2.NewEmptyCompilerContext(), stmt, false)
		})
	require.NoError(t, err)
	prepare := rebuilt.GetDcl().GetPrepare()
	require.Len(t, prepare.ParamTypes, 2)
	filled, err := plan2.FillValuesOfParamsInPlan(context.Background(), prepare.Plan, []any{"unused", "selected"})
	require.NoError(t, err)
	query := filled.GetQuery()
	root := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, "selected", root.ProjectList[0].GetLit().GetSval())
}

func TestCompileRetryPreservesPreparedParameterPositions(t *testing.T) {
	for _, tc := range []struct {
		name, executeSQL string
	}{
		{"execute", "execute prepared_retry"},
		{"cloud execute", "/* cloud_nonuser */execute prepared_retry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 110,
				"with c as (select ? as v) select ?")
			defer prepared.Close()
			prepared.parameters = &tree.ParameterRange{First: 1, Count: 2}
			execCtx.prepareStmt = prepared
			execCtx.cw = cw
			cw.hasPreparedSchedulingSQLMode = true
			ses.SetSql(tc.executeSQL)

			retry, err := buildCurrentPlanForCompileRetry(execCtx.reqCtx, ses, prepared.PrepareStmt, false)
			require.NoError(t, err)
			filled, err := plan2.FillValuesOfParamsInPlan(execCtx.reqCtx, retry, []any{"unused", "selected"})
			require.NoError(t, err)
			query := filled.GetQuery()
			root := query.Nodes[query.Steps[len(query.Steps)-1]]
			require.Equal(t, "selected", root.ProjectList[0].GetLit().GetSval())
		})
	}
}

func TestCompileRetryPreservesInlinePreparedParameterRange(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnv(t, 111)
	defer prepared.Close()
	execCtx.prepareStmt = prepared
	execCtx.cw = cw
	cw.hasPreparedSchedulingSQLMode = true
	ses.SetSql("execute prepared_retry")

	stmts, err := mysql.Parse(execCtx.reqCtx,
		"prepare a from select ?; prepare b from with c as (select ? as v) select ?", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	require.Len(t, stmts, 2)
	inline := stmts[1].(*tree.PrepareStmt)
	require.Equal(t, &tree.ParameterRange{First: 2, Count: 2}, inline.Parameters)
	prepared.parameters = inline.Parameters

	retry, err := buildCurrentPlanForCompileRetry(execCtx.reqCtx, ses, inline.Stmt, false)
	require.NoError(t, err)
	filled, err := plan2.FillValuesOfParamsInPlan(execCtx.reqCtx, retry, []any{"unused", "selected"})
	require.NoError(t, err)
	query := filled.GetQuery()
	root := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Equal(t, "selected", root.ProjectList[0].GetLit().GetSval())

	prepared.parameters = &tree.ParameterRange{First: 2, Count: 1}
	_, err = buildCurrentPlanForCompileRetry(execCtx.reqCtx, ses, inline.Stmt, false)
	require.ErrorContains(t, err, "parameter marker does not belong to the prepared statement")
}

func TestRebuildPreparePlanUsesFreshCloneStatement(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 108)
	defer prepareStmt.Close()
	prepareStmt.PrepareStmt.Free()
	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	prepareStmt.PrepareStmt = clone
	prepareStmt.cloneSQL = preparedCloneSQL(clone, "prepare_db")
	prepareStmt.defaultDatabase = "prepare_db"

	buildCount := 0
	buildFn := func(
		_ context.Context,
		_ FeSession,
		_ plan2.CompilerContext,
		stmt tree.Statement,
	) (*plan2.Plan, error) {
		buildCount++
		inner := stmt.(*tree.PrepareStmt).Stmt.(*tree.CloneTable)
		require.Equal(t, tree.Identifier("prepare_db"), inner.SrcTable.SchemaName)
		require.Equal(t, tree.Identifier("prepare_db"), inner.CreateTable.Table.SchemaName)
		inner.SrcTable.SchemaName = "planner_mutation"
		inner.CreateTable.Table.SchemaName = "planner_mutation"
		return &plan2.Plan{}, nil
	}

	_, err := rebuildPreparePlan(execCtx, ses, prepareStmt, buildFn)
	require.NoError(t, err)
	_, err = rebuildPreparePlan(execCtx, ses, prepareStmt, buildFn)
	require.NoError(t, err)
	require.Equal(t, 2, buildCount)
	require.Empty(t, clone.SrcTable.SchemaName)
	require.Empty(t, clone.CreateTable.Table.SchemaName)
}

func TestModeMismatchRebuildsPreparedViewWithPreparedRootSQL(t *testing.T) {
	const preparedSQL = "create view v as select 1"
	const executeSQL = "execute prepared_view"
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnvForSQL(t, 107, preparedSQL)
	defer prepareStmt.Close()
	ses.SetSql(executeSQL)
	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "MATRIXONE_NATIVE"))
	modeMismatch := prepareStmt.NativeMode != ses.sqlModeHasMatrixOneNative()
	require.True(t, modeMismatch)
	require.True(t, preparePlanNeedsRebuild(false, modeMismatch, false))
	require.True(t, preparePlanNeedsRebuild(false, false, true))

	rebuilt, err := rebuildPreparePlan(
		execCtx,
		ses,
		prepareStmt,
		func(_ context.Context, _ FeSession, compilerCtx plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
			return plan2.BuildPlan(&preparedViewCompilerContext{CompilerContext: compilerCtx}, stmt, false)
		},
	)
	require.NoError(t, err)
	prepareStmt.PreparePlan = rebuilt
	requirePreparedViewRootSQL(t, prepareStmt, preparedSQL)
	require.Equal(t, executeSQL, ses.GetSql())
	require.Equal(t, executeSQL, ses.GetTxnCompileCtx().GetRootSql())
}

func TestTxnComputationWrapperRunPanicStillReleases(t *testing.T) {
	var released bool
	mockComp := &mockCompile{
		runFunc: func(uint64) (*util2.RunResult, error) {
			panic("run panic")
		},
		getPlanFunc: func() *plan.Plan {
			return nil
		},
		releaseFunc: func() {
			released = true
		},
	}
	cwft := &TxnComputationWrapper{compile: mockComp}

	assert.PanicsWithValue(t, "run panic", func() {
		_, _ = cwft.Run(100)
	})
	assert.True(t, released)
	assert.Nil(t, cwft.compile)
}

func TestTxnComputationWrapperPreservesSchedulingTraceOnCompileError(t *testing.T) {
	const failureCategory = "candidate-discovery"
	stmt := &motrace.StatementInfo{
		RequestAt:     time.Now(),
		Status:        motrace.StatementStatusSuccess,
		StatementType: "Select",
		SqlSourceType: "external_sql",
	}
	assert.True(t, motrace.StatementInfoFilter(stmt))
	ses := &Session{}
	ses.SetTStmt(stmt)
	cwft := &TxnComputationWrapper{ses: ses}
	attempt := cwft.schedulingTrace.StartAttempt()
	cwft.schedulingTrace.RecordFailure(attempt, failureCategory, schedule.Worker{})

	cwft.recordSchedulingTraceOnCompileError(context.Background())
	if assert.NotNil(t, stmt.ExecPlan) {
		defer stmt.ExecPlan.Free()
		jsonBytes := stmt.ExecPlan.Marshal(context.Background())
		var payload struct {
			Scheduling schedule.Trace `json:"scheduling"`
		}
		assert.NoError(t, json.Unmarshal(jsonBytes, &payload))
		assert.Equal(t, failureCategory, payload.Scheduling.Attempts[0].Failures[0].Category)
		assert.Nil(t, payload.Scheduling.Attempts[0].Failures[0].Worker)
	}
	assert.True(t, stmt.ResponseAt.IsZero())
	assert.False(t, motrace.StatementInfoFilter(stmt))
}

func TestTxnComputationWrapperDoesNotPersistNormalLocalTraceOnCompileError(t *testing.T) {
	stmt := &motrace.StatementInfo{
		RequestAt:     time.Now(),
		Status:        motrace.StatementStatusSuccess,
		StatementType: "Select",
		SqlSourceType: "external_sql",
	}
	assert.True(t, motrace.StatementInfoFilter(stmt))
	ses := &Session{}
	ses.SetTStmt(stmt)
	cwft := &TxnComputationWrapper{ses: ses}
	attempt := cwft.schedulingTrace.StartAttempt()
	cwft.schedulingTrace.RecordQuery(attempt, schedule.QueryDecision{
		ExecKind:  schedule.QueryExecTP,
		CurrentCN: schedule.Worker{ID: "local"},
		Workers:   schedule.Workers{{ID: "local"}},
		Reason:    schedule.ReasonLocalExecType,
		CandidateResolution: schedule.CandidateResolution{
			DiscoverySource: schedule.CandidateSourceNotRequired,
			PoolResolution:  schedule.PoolResolutionNotRequired,
		},
		CurrentCNPolicy: schedule.CurrentCNAllowed,
		Satisfied:       true,
	})

	cwft.recordSchedulingTraceOnCompileError(context.Background())
	assert.Nil(t, stmt.ExecPlan)
	assert.True(t, motrace.StatementInfoFilter(stmt))
}

func TestRebuildPreparedShowRefreshesAdmission(t *testing.T) {
	ses, prepared, _, execCtx := newPreparedExecuteEnv(t, 107)
	prepared.PrepareStmt.Free()
	prepared.PrepareStmt = tree.NewShowTables(false, false, "db", nil, nil)
	prepared.Sql = "show tables from db"
	defer prepared.Close()
	show := prepared.PrepareStmt.(*tree.ShowTables)
	show.Admission = tree.ShowTablesDatabaseAdmitted
	for range 2 {
		_, err := rebuildPreparePlan(execCtx, ses, prepared, func(_ context.Context, _ FeSession, _ plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
			inner := stmt.(*tree.PrepareStmt).Stmt.(*tree.ShowTables)
			require.Equal(t, tree.ShowTablesUnadmitted, inner.Admission)
			inner.Admission = tree.ShowTablesObjectAdmitted
			return &plan2.Plan{}, nil
		})
		require.NoError(t, err)
	}
}

func TestSessionShowFieldsIndependent(t *testing.T) {
	first, second := &Session{}, &Session{}
	compiler := &TxnCompilerContext{execCtx: &ExecCtx{ses: first}}
	require.Zero(t, compiler.SessionShowFields())
	first.showFields.Add(3)
	require.Equal(t, uint64(3), compiler.SessionShowFields())
	compiler.execCtx.ses = second
	require.Zero(t, compiler.SessionShowFields())
}
