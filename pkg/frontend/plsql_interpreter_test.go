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
		name, sql  string
		a, b, c, n int64
		wantError  bool
	}{
		{name: "earlier assignment is visible", sql: "set @a = 1, @b = @a", a: 1, b: 1},
		{name: "local and user assignments are ordered", sql: "set @a = 2, n = @a, @b = n, n = n + 1, @c = n", a: 2, b: 2, c: 3, n: 3},
		{name: "a failed RHS publishes no variables", sql: "set @a = 99, n = 12, @b = cast('invalid_json' as json)", a: 5, b: 7, wantError: true},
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
			require.NoError(t, ses.SetUserDefinedVar("c", int64(0), ""))

			back := &backgroundExecTest{}
			back.init()
			scopes := []map[string]interface{}{{"n": int64(0)}}
			typeScopes := []map[string]plan.Type{{"n": {Id: int32(types.T_int64)}}}
			interpreter := &Interpreter{
				ctx: ctx, ses: ses, bh: back,
				varScope: &scopes, varTypeScope: &typeScopes,
				fmtctx: tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
			}
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			status, err := interpreter.interpret(stmt)
			if tc.wantError {
				require.Error(t, err)
				require.Equal(t, SpNotOk, status)
			} else {
				require.NoError(t, err)
				require.Equal(t, SpOk, status)
			}
			for name, want := range map[string]int64{"a": tc.a, "b": tc.b, "c": tc.c} {
				variable, err := ses.GetUserDefinedVar(name)
				require.NoError(t, err)
				require.Equal(t, want, variable.Value, name)
			}
			require.Equal(t, tc.n, scopes[0]["n"])
			require.Nil(t, compiler.execCtx.setVariables)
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

func TestInterpreterProcedureDoStrictResolution(t *testing.T) {
	newInterpreter := func(t *testing.T, callerFoundRows, procFoundRows uint64) (*Session, *Interpreter) {
		t.Helper()
		ctx := t.Context()
		ses := newTestSession(t, gomock.NewController(t))
		t.Cleanup(func() { ses.Close() })
		proc := testutil.NewProcess(t)
		proc.SetFoundRows(callerFoundRows)
		compiler := ses.GetTxnCompileCtx()
		compiler.execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
		proc.SetResolveVariableFunc(compiler.ResolveVariable)
		proc.SetResolveVariableIsBinFunc(compiler.ResolveVariableIsBin)
		require.NoError(t, ses.SetUserDefinedVar("seen", "untouched", ""))

		back := &backgroundExecTest{}
		back.init()
		scopes := []map[string]interface{}{{"local_v": int64(40)}}
		typeScopes := []map[string]plan.Type{{"local_v": {Id: int32(types.T_int64)}}}
		interpreter := &Interpreter{
			ctx:          ctx,
			ses:          ses,
			bh:           back,
			varScope:     &scopes,
			varTypeScope: &typeScopes,
			procedure:    &procedureExecutionScope{foundRows: procFoundRows},
			fmtctx:       tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
		}
		return ses, interpreter
	}

	t.Run("undeclared bare name fails without mutating user var or caller count", func(t *testing.T) {
		for _, sql := range []string{
			"do @seen := missing_local",
			"do missing_local",
		} {
			ses, interpreter := newInterpreter(t, 6, 3)
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			status, err := interpreter.interpret(stmt)
			require.Error(t, err, sql)
			require.Equal(t, SpNotOk, status, sql)

			seen, err := ses.GetUserDefinedVar("seen")
			require.NoError(t, err)
			require.Equal(t, "untouched", seen.Value)
			require.Equal(t, uint64(6), ses.GetTxnCompileCtx().GetProcess().GetFoundRows())
		}
	})

	t.Run("declared local and found_rows succeed", func(t *testing.T) {
		ses, interpreter := newInterpreter(t, 6, 3)
		interpreter.setAffectedRows(9)
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "do @seen := local_v, @fr := found_rows()", 1)
		require.NoError(t, err)
		defer stmt.Free()

		status, err := interpreter.interpret(stmt)
		require.NoError(t, err)
		require.Equal(t, SpOk, status)

		seen, err := ses.GetUserDefinedVar("seen")
		require.NoError(t, err)
		require.Equal(t, int64(40), seen.Value)
		fr, err := ses.GetUserDefinedVar("fr")
		require.NoError(t, err)
		require.Equal(t, uint64(3), fr.Value)
		require.Equal(t, uint64(6), ses.GetTxnCompileCtx().GetProcess().GetFoundRows())
		require.Zero(t, interpreter.lastAffectedRows)
	})
}
