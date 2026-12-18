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

package frontend

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestStoredProcedureDecimalVariableEvaluation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	scopes := []map[string]interface{}{{
		"n1": nil,
		"p1": "10.00",
		"v1": "6.00",
	}}
	declaredType := plan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}
	typeScopes := []map[string]plan.Type{{
		"n1": declaredType,
		"p1": declaredType,
		"v1": declaredType,
	}}
	ctx := context.WithValue(context.Background(), defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.VarScopeTypeKey{}, &typeScopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	execCtx := &ExecCtx{
		reqCtx: ctx,
		proc:   testutil.NewProcess(t),
		ses:    ses,
	}
	ses.GetTxnCompileCtx().execCtx = execCtx
	execCtx.proc.SetResolveVariableFunc(ses.GetTxnCompileCtx().ResolveVariable)
	execCtx.proc.SetResolveVariableIsBinFunc(ses.GetTxnCompileCtx().ResolveVariableIsBin)

	tests := []struct {
		sql  string
		want interface{}
	}{
		{sql: "select v1 > p1", want: false},
		{sql: "select n1 is null", want: true},
	}
	for _, test := range tests {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, test.sql, 1)
		require.NoError(t, err)
		expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr

		value, err := GetSimpleExprValue(ctx, expr, ses)
		require.NoError(t, err)
		require.Equal(t, test.want, value)
		stmt.Free()
	}
}

func TestInterpreterCoercesDecimalDeclarationAndAssignment(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	proc := testutil.NewProcess(t)
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
	proc.SetResolveVariableFunc(ses.GetTxnCompileCtx().ResolveVariable)
	proc.SetResolveVariableIsBinFunc(ses.GetTxnCompileCtx().ResolveVariableIsBin)

	stmt, err := parsers.ParseOne(
		ctx,
		dialect.MYSQL,
		"begin declare v1 decimal(10,2) default 6; declare n1 decimal(10,2) default null; set v1 = 10; end",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()
	statements := stmt.(*tree.CompoundStmt).Stmts

	back := &backgroundExecTest{}
	back.init()
	valueScopes := []map[string]interface{}{{}}
	typeScopes := []map[string]plan.Type{{}}
	interpreter := &Interpreter{
		ctx:          ctx,
		ses:          ses,
		bh:           back,
		varScope:     &valueScopes,
		varTypeScope: &typeScopes,
		fmtctx:       tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
	}

	status, err := interpreter.interpret(statements[0])
	require.NoError(t, err)
	require.Equal(t, SpOk, status)
	require.Equal(t, "6.00", valueScopes[0]["v1"])
	decimalType := typeScopes[0]["v1"]
	require.Equal(t, int32(types.T_decimal64), decimalType.Id)
	require.Equal(t, int32(10), decimalType.Width)
	require.Equal(t, int32(2), decimalType.Scale)

	status, err = interpreter.interpret(statements[1])
	require.NoError(t, err)
	require.Equal(t, SpOk, status)
	require.Nil(t, valueScopes[0]["n1"])
	require.Equal(t, decimalType, typeScopes[0]["n1"])

	status, err = interpreter.interpret(statements[2])
	require.NoError(t, err)
	require.Equal(t, SpOk, status)
	require.Equal(t, "10.00", valueScopes[0]["v1"])
}

func TestInterpreterCoercesDecimalParameters(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	decimalType := plan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}
	callerValueScopes := []map[string]interface{}{{"outer_p": "10.00"}}
	callerTypeScopes := []map[string]plan.Type{{"outer_p": decimalType}}
	ctx := context.WithValue(context.Background(), defines.VarScopeKey{}, &callerValueScopes)
	ctx = context.WithValue(ctx, defines.VarScopeTypeKey{}, &callerTypeScopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	proc := testutil.NewProcess(t)
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
	proc.SetResolveVariableFunc(ses.GetTxnCompileCtx().ResolveVariable)
	proc.SetResolveVariableIsBinFunc(ses.GetTxnCompileCtx().ResolveVariableIsBin)
	require.NoError(t, ses.SetUserDefinedVar("io", "1.10", ""))

	callStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "call p(outer_p, @io, @ov)", 1)
	require.NoError(t, err)
	defer callStmt.Free()
	callArgs := callStmt.(*tree.CallStmt).Args
	body, err := parsers.ParseOne(ctx, dialect.MYSQL, "begin set io = io + 0.25; set ov = 12.3; end", 1)
	require.NoError(t, err)
	defer body.Free()

	valueScopes := []map[string]interface{}{}
	typeScopes := []map[string]plan.Type{}
	interpreter := &Interpreter{
		ctx:          ctx,
		ses:          ses,
		bh:           &evalCondBackgroundExec{},
		varScope:     &valueScopes,
		varTypeScope: &typeScopes,
		fmtctx:       tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
		argsMap: map[string]tree.Expr{
			"p1": callArgs[0],
			"io": callArgs[1],
			"ov": callArgs[2],
		},
		argsAttr: map[string]tree.InOutArgType{
			"p1": tree.TYPE_IN,
			"io": tree.TYPE_INOUT,
			"ov": tree.TYPE_OUT,
		},
		argsType: map[string]plan.Type{
			"p1": decimalType,
			"io": decimalType,
			"ov": decimalType,
		},
		outParamMap: make(map[string]interface{}),
	}

	require.NoError(t, interpreter.ExecuteSp(body, "db", false))
	ioValue, err := ses.GetUserDefinedVar("io")
	require.NoError(t, err)
	require.Equal(t, "1.35", ioValue.Value)
	outValue, err := ses.GetUserDefinedVar("ov")
	require.NoError(t, err)
	require.Equal(t, "12.30", outValue.Value)
	require.Equal(t, "10.00", valueScopes[0]["p1"])
}

func TestInterpreterSetUserVariable(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: ctx,
		proc:   testutil.NewProcess(t),
		ses:    ses,
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "begin set @sql = 'select 60 as prep_sum'; end", 1)
	require.NoError(t, err)
	defer stmt.Free()

	back := &backgroundExecTest{}
	back.init()
	varScope := []map[string]interface{}{}
	interpreter := &Interpreter{
		ctx:      ctx,
		ses:      ses,
		bh:       back,
		varScope: &varScope,
		fmtctx:   tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
	}
	interpreter.setAffectedRows(7)

	status, err := interpreter.interpret(stmt)
	require.NoError(t, err)
	require.Equal(t, SpOk, status)
	require.Empty(t, back.executedSQLs)
	userVar, err := ses.GetUserDefinedVar("sql")
	require.NoError(t, err)
	require.Equal(t, "select 60 as prep_sum", userVar.Value)
	require.Equal(t, "set @sql = \"select 60 as prep_sum\"", userVar.Sql)
	require.Zero(t, interpreter.lastAffectedRows)
}

func TestInterpreterMultiAssignmentSet(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		a, b      int64
		wantError bool
	}{
		{name: "prior value", sql: "set @a=1, @b=@a", a: 1, b: 5},
		{name: "swap", sql: "set @a=@b, @b=@a", a: 7, b: 5},
		{name: "later expression fails", sql: "set @a=99, @b=(select 1 union all select 2)", a: 5, b: 7, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ses := newTestSession(t, gomock.NewController(t))
			defer ses.Close()
			proc := testutil.NewProcess(t)
			compiler := ses.GetTxnCompileCtx()
			compiler.execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
			proc.SetResolveVariableFunc(compiler.ResolveVariable)
			proc.SetResolveVariableIsBinFunc(compiler.ResolveVariableIsBin)
			require.NoError(t, ses.SetUserDefinedVar("a", int64(5), ""))
			require.NoError(t, ses.SetUserDefinedVar("b", int64(7), ""))

			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "begin "+tc.sql+"; end", 1)
			require.NoError(t, err)
			defer stmt.Free()
			back := &backgroundExecTest{}
			back.init()
			interpreter := &Interpreter{
				ctx:    ctx,
				ses:    ses,
				bh:     back,
				fmtctx: tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
			}

			status, err := interpreter.interpret(stmt)
			if tc.wantError {
				require.Error(t, err)
				require.Equal(t, SpNotOk, status)
			} else {
				require.NoError(t, err)
				require.Equal(t, SpOk, status)
			}
			a, err := ses.GetUserDefinedVar("a")
			require.NoError(t, err)
			b, err := ses.GetUserDefinedVar("b")
			require.NoError(t, err)
			require.Equal(t, tc.a, a.Value)
			require.Equal(t, tc.b, b.Value)
		})
	}
}

func TestBackgroundPreparedStatementUsesClientRegistry(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.Background()
	owner := newTestSession(t, ctrl)
	defer owner.Close()
	prepared := &PrepareStmt{Name: "inside_proc", Sql: "select 1"}
	require.NoError(t, owner.SetPrepareStmt(ctx, prepared.Name, prepared))

	backSes := &backSession{feSessionImpl: feSessionImpl{upstream: owner}}
	require.NoError(t, backSes.SetUserDefinedVar("sql", "select 1", "set @sql = 'select 1'"))
	userVar, err := owner.GetUserDefinedVar("sql")
	require.NoError(t, err)
	require.Equal(t, "select 1", userVar.Value)
	prepareVar := tree.NewPrepareVar("inside_proc", tree.NewVarExpr("sql", false, false, nil))
	defer prepareVar.Free()
	canExecute, err := statementCanBeExecutedInUncommittedTransaction(ctx, backSes, prepareVar)
	require.NoError(t, err)
	require.True(t, canExecute)
	resolvedOwner, err := preparedStatementOwner(ctx, backSes)
	require.NoError(t, err)
	require.Same(t, owner, resolvedOwner)
	got, err := backSes.GetPrepareStmt(ctx, prepared.Name)
	require.NoError(t, err)
	require.Same(t, prepared, got)
	require.True(t, backSes.RemovePrepareStmt(prepared.Name))
	_, err = owner.GetPrepareStmt(ctx, prepared.Name)
	require.Error(t, err)
}

func TestProcedurePreparedTransactionAdmissionUsesSavedMode(t *testing.T) {
	ctx := context.Background()
	owner := newTestSession(t, gomock.NewController(t))
	defer owner.Close()
	require.NoError(t, owner.SetSessionSysVar(ctx, "sql_mode", ""))
	back := &backSession{feSessionImpl: feSessionImpl{upstream: owner},
		procedure: &procedureExecutionScope{sqlMode: "ANSI_QUOTES"}}
	sql := `create table "quoted name" (id int)`
	literal := tree.NewPrepareString("literal", sql)
	defer literal.Free()
	allowed, err := statementCanBeExecutedInUncommittedTransaction(ctx, back, literal)
	require.NoError(t, err)
	require.True(t, allowed)

	require.NoError(t, back.SetUserDefinedVar("sql", sql, ""))
	variable := tree.NewPrepareVar("variable", tree.NewVarExpr("sql", false, false, nil))
	defer variable.Free()
	allowed, err = statementCanBeExecutedInUncommittedTransaction(ctx, back, variable)
	require.NoError(t, err)
	require.True(t, allowed)

	// The reverse direction must not borrow ANSI_QUOTES from the caller.
	require.NoError(t, owner.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES"))
	back.procedure.sqlMode = ""
	_, err = statementCanBeExecutedInUncommittedTransaction(ctx, back, literal)
	require.Error(t, err)
	blocked := tree.NewPrepareString("blocked", "use role moadmin")
	defer blocked.Free()
	allowed, err = statementCanBeExecutedInUncommittedTransaction(ctx, back, blocked)
	require.NoError(t, err)
	require.False(t, allowed)
}

func TestProcedureExplicitSessionAndBackgroundDo(t *testing.T) {
	owner, wire := newScalarSQLTestSession(t, 65)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	scalarSQL(t, owner, wire, "set session lock_wait_timeout=17")
	scalarSQL(t, owner, wire, "set autocommit=0")
	requireScalarText(t, scalarSQL(t, owner, wire, "select 1"), "1")
	txn := owner.GetTxnHandler().GetTxn()
	require.NotNil(t, txn)
	back := owner.InitBackExec(txn, "", fakeDataSetFetcher2)
	defer back.Close()
	owner.GetTxnCompileCtx().SetExecCtx(&ExecCtx{reqCtx: ctx, ses: owner, proc: owner.GetProc()})
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"begin declare lock_wait_timeout int default 3; set session lock_wait_timeout=19; "+
			"set @local_copy=lock_wait_timeout; do @effect:=7; end", 1)
	require.NoError(t, err)
	defer stmt.Free()
	interpreter := &Interpreter{ctx: ctx, ses: owner, bh: back, fmtctx: tree.NewFmtCtx(dialect.MYSQL)}
	status, err := interpreter.interpret(stmt)
	require.NoError(t, err)
	require.Equal(t, SpOk, status)
	timeout, err := owner.GetSessionSysVar("lock_wait_timeout")
	require.NoError(t, err)
	require.Equal(t, int64(19), timeout)
	local, err := owner.GetUserDefinedVar("local_copy")
	require.NoError(t, err)
	require.EqualValues(t, 3, local.Value)
	effect, err := owner.GetUserDefinedVar("effect")
	require.NoError(t, err)
	require.EqualValues(t, 7, effect.Value)
	require.Same(t, txn, owner.GetTxnHandler().GetTxn())
}
