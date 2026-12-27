// Copyright 2022 Matrix Origin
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

package plan

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestMissingColumnWithStaleAliasUsesBadFieldError(t *testing.T) {
	ctx := NewBindContext(nil, nil)
	ctx.aliasMap["missing_col"] = &aliasItem{idx: 0}
	binder := &baseBinder{sysCtx: context.Background(), ctx: ctx}

	_, err := binder.baseBindColRef(tree.NewUnresolvedColName("missing_col"), 0, false)
	require.Error(t, err)
	moErr, ok := err.(*moerr.Error)
	require.True(t, ok, "unexpected error type %T: %v", err, err)
	require.Equal(t, moerr.ErrBadFieldError, moErr.ErrorCode())
	require.Equal(t, uint16(moerr.ER_BAD_FIELD_ERROR), moErr.MySQLCode())
	require.Equal(t, "42S22", moErr.SqlState())
	require.EqualError(t, moErr, "invalid input: column missing_col does not exist")
}

func TestSerialExtractBinaryAssignment(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select serial_extract(serial(x'4142'),0 as binary(255))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	require.True(t, valuesExprIsFuncCall(ast))
	require.True(t, valuesExprIsFuncCall(&tree.ParenExpr{Expr: ast}))
	binder := NewDefaultBinder(t.Context(), nil, nil, plan.Type{}, nil)
	bound, err := binder.BindExpr(ast, 0, false)
	require.NoError(t, err)
	target := types.New(types.T_binary, 255, 0).PlanType()
	require.Equal(t, target, bound.Typ)
	assigned, err := forceAssignmentCastExpr(t.Context(), bound, target)
	require.NoError(t, err)
	require.NotNil(t, assigned.GetF(), "same binary type must retain the capacity assignment")
	require.Equal(t, "cast_assign", assigned.GetF().Func.ObjName)
	require.Same(t, bound, assigned.GetF().Args[0])
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_TRANS_TABLES", nil })
	exec, err := colexec.NewExpressionExecutor(proc, assigned)
	require.NoError(t, err)
	t.Cleanup(func() { exec.Free() })
	value, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	// Typed physical replay validates the declared capacity without padding.
	want := []byte{0x41, 0x42}
	got, isNull := vector.GenerateFunctionStrParameter(value).GetStrValue(0)
	require.False(t, isNull)
	require.Equal(t, want, got)
}

func TestStoredProcedureVariablesUseDeclaredDecimalType(t *testing.T) {
	scopes := []map[string]interface{}{{
		"p1": "10.00",
		"v1": "6.00",
	}}
	declaredType := plan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}
	typeScopes := []map[string]plan.Type{{
		"p1": declaredType,
		"v1": declaredType,
	}}
	ctx := context.WithValue(context.Background(), defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.VarScopeTypeKey{}, &typeScopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select v1 > p1", 1)
	require.NoError(t, err)
	defer stmt.Free()

	comparison := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	binder := NewDefaultBinder(ctx, nil, nil, plan.Type{}, nil)
	bound, err := binder.BindExpr(comparison, 0, false)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_bool), bound.Typ.Id)

	args := bound.GetF().Args
	require.Len(t, args, 2)
	for _, arg := range args {
		require.Equal(t, declaredType.Id, arg.Typ.Id)
		require.Equal(t, declaredType.Width, arg.Typ.Width)
		require.Equal(t, declaredType.Scale, arg.Typ.Scale)
		require.Equal(t, "cast", arg.GetF().GetFunc().GetObjName())
		require.NotNil(t, arg.GetF().Args[0].GetV())
	}
}

func TestStoredProcedureVariableQualification(t *testing.T) {
	scopes := []map[string]any{{"x": int64(2)}}
	ctx := context.WithValue(t.Context(), defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)
	bindCtx := NewBindContext(nil, nil)
	binder := NewDefaultBinder(ctx, nil, bindCtx, plan.Type{}, nil)
	bindCtx.binder = binder
	table := &Binding{
		tag: 1, db: "db", table: "t", cols: []string{"x"},
		colIdByName: map[string]int32{"x": 0}, types: []*plan.Type{{Id: int32(types.T_int32)}},
	}
	bindCtx.bindingByCol["x"] = table
	bindCtx.bindingByTable["t"] = table

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select x, t.x, db.t.x from t", 1)
	require.NoError(t, err)
	defer stmt.Free()
	for i, item := range stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs {
		qualified, err := bindCtx.qualifyColumnNames(item.Expr, NoAlias)
		require.NoError(t, err)
		bound, err := binder.BindExpr(qualified, 0, true)
		require.NoError(t, err)
		if i == 0 {
			require.Equal(t, StoredProcedureVariablePrefix+"x", bound.GetV().GetName())
		} else {
			require.NotNil(t, bound.GetCol())
			require.Equal(t, table.tag, bound.GetCol().RelPos)
			require.Zero(t, bound.GetCol().ColPos)
		}
	}
}

func TestFullTextPatternRequiresStoredProcedureVariable(t *testing.T) {
	scopes := []map[string]interface{}{{"q": "outer"}, {"q": "engine"}}
	typeScopes := []map[string]plan.Type{{"q": {Id: int32(types.T_varchar)}}, {"q": {Id: int32(types.T_varchar)}}}
	ctx := context.WithValue(context.Background(), defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.VarScopeTypeKey{}, &typeScopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)

	name := tree.NewUnresolvedColName("q")
	binder := NewDefaultBinder(ctx, nil, nil, plan.Type{}, nil)
	bound, err := binder.BindExpr(name, 0, false)
	require.NoError(t, err)
	require.True(t, isStoredProcedureFullTextPattern(ctx, name, bound))

	column := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	require.False(t, isStoredProcedureFullTextPattern(ctx, name, column))
	require.False(t, isStoredProcedureFullTextPattern(ctx, tree.NewUnresolvedName(tree.NewCStr("t", 1), tree.NewCStr("q", 1)), bound))
	require.False(t, isStoredProcedureFullTextPattern(context.Background(), name, bound))

	otherScopes := []map[string]interface{}{{"body": "engine"}}
	noVariable := context.WithValue(ctx, defines.VarScopeKey{}, &otherScopes)
	require.False(t, isStoredProcedureFullTextPattern(noVariable, name, bound))
}

func TestIgnoreSpaceGenericFunctionsDoNotUseBuiltins(t *testing.T) {
	tests := []struct {
		name    string
		query   string
		mode    string
		wantErr bool
	}{
		{name: "spaced now uses stored function path", query: "select now ()", mode: "STRICT_TRANS_TABLES", wantErr: true},
		{name: "spaced substring uses stored function path", query: "select substring ('abcdef', 2, 3)", mode: "STRICT_TRANS_TABLES", wantErr: true},
		{name: "spaced date add uses stored function path", query: "select date_add ('2024-01-01', interval 1 day)", mode: "STRICT_TRANS_TABLES", wantErr: true},
		{name: "spaced trim string uses stored function path", query: "select trim (' x ') as trimmed", mode: "STRICT_TRANS_TABLES", wantErr: true},
		{name: "spaced trim numeric uses stored function path", query: "select trim (0) as trimmed", mode: "STRICT_TRANS_TABLES", wantErr: true},
		{name: "spaced group concat uses stored function path", query: "select group_concat (1) as grouped", mode: "STRICT_TRANS_TABLES", wantErr: true},
		{name: "native now remains builtin", query: "select now()", mode: "STRICT_TRANS_TABLES"},
		{name: "ignore space makes spaced now builtin", query: "select now ()", mode: "STRICT_TRANS_TABLES,IGNORE_SPACE"},
		{name: "ignore space makes spaced trim string builtin", query: "select trim (' x ') as trimmed", mode: "STRICT_TRANS_TABLES,IGNORE_SPACE"},
		{name: "ignore space makes spaced trim numeric builtin", query: "select trim (0) as trimmed", mode: "STRICT_TRANS_TABLES,IGNORE_SPACE"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmt, err := parsers.ParseOneWithSQLMode(context.Background(), dialect.MYSQL, test.query, 1, test.mode)
			require.NoError(t, err)
			defer stmt.Free()

			_, err = BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, false, nil)
			if test.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "function '")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestBindFuncExprImplByPlanExpr_PowAlias tests that "pow" is correctly
// remapped to "power" (line ~1781 in base_binder.go:
// case "pow": name = "power").
func TestBindFuncExprImplByPlanExpr_PowAlias(t *testing.T) {
	ctx := context.Background()

	t.Run("pow with two int args", func(t *testing.T) {
		x := makeInt64ConstPlanExpr(2)
		y := makeInt64ConstPlanExpr(10)
		result, err := BindFuncExprImplByPlanExpr(ctx, "pow", []*plan.Expr{x, y})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f, "result should be a function")
		// "pow" is remapped to "power"
		require.Equal(t, "power", f.Func.GetObjName())
		require.Equal(t, function.EncodeOverloadID(149, 1), f.Func.GetObj())
	})

	t.Run("power with two int args", func(t *testing.T) {
		x := makeInt64ConstPlanExpr(3)
		y := makeInt64ConstPlanExpr(4)
		result, err := BindFuncExprImplByPlanExpr(ctx, "power", []*plan.Expr{x, y})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f)
		require.Equal(t, "power", f.Func.GetObjName())
		require.Equal(t, function.EncodeOverloadID(149, 1), f.Func.GetObj())
	})
}

func TestBindFuncExprImplByPlanExpr_OctKeepsNumericConsumersNumeric(t *testing.T) {
	ctx := context.Background()
	makeOct := func(value int64) *plan.Expr {
		oct, err := BindFuncExprImplByPlanExpr(ctx, "oct", []*plan.Expr{
			makePlan2Int64ConstExprWithType(value),
		})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_varchar), oct.Typ.Id)
		return oct
	}

	result, err := BindFuncExprImplByPlanExpr(ctx, "+", []*plan.Expr{
		makeOct(8),
		makeOct(1),
	})
	require.NoError(t, err)
	require.Equal(t, "+", result.GetF().GetFunc().GetObjName())
	require.Equal(t, int32(types.T_float64), result.Typ.Id)
	for _, arg := range result.GetF().Args {
		require.Equal(t, "cast", arg.GetF().GetFunc().GetObjName())
		require.Equal(t, int32(types.T_float64), arg.Typ.Id)
	}

	ordinaryText, err := BindFuncExprImplByPlanExpr(ctx, "+", []*plan.Expr{
		makePlan2StringConstExprWithType("1"),
		makePlan2StringConstExprWithType("2"),
	})
	require.NoError(t, err)
	require.Equal(t, "concat", ordinaryText.GetF().GetFunc().GetObjName())
}

func TestOctExactDecimal(t *testing.T) {
	ctx := context.Background()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range []struct{ input, want string }{
		{"cast('9007199254740991' as decimal(18,0))", "377777777777777777"},
		{"cast('9007199254740993' as decimal(18,0))", "400000000000000001"},
		{"cast('9223372036854775807' as decimal(38,0))", "777777777777777777777"},
		{"cast('9223372036854775808' as decimal(38,0))", "1000000000000000000000"},
		{"cast('18446744073709551615' as decimal(38,0))", "1777777777777777777777"},
		{"cast('18446744073709551616' as decimal(38,0))", "1777777777777777777777"},
		{"cast('-18446744073709551615' as decimal(38,0))", "1"},
		{"cast('-18446744073709551616' as decimal(38,0))", "0"},
		{"cast('9007199254740993.9' as decimal(38,1))", "400000000000000001"},
		{"cast('-1.9' as decimal(18,1))", "1777777777777777777777"},
		{"cast('0.9' as decimal(18,1))", "0"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select oct("+tc.input+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			bound, err := NewDefaultBinder(ctx, nil, nil, plan.Type{}, nil).BindExpr(ast, 0, false)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_varchar), bound.GetF().Args[0].Typ.Id)
			folded, err := ConstantFold(batch.EmptyForConstFoldBatch, bound, proc, false, true)
			require.NoError(t, err)
			require.NotNil(t, folded.GetLit())
			require.Equal(t, tc.want, folded.GetLit().GetSval())
		})
	}
}

func TestOctDecimalColumnBinding(t *testing.T) {
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, notNullable := range []bool{false, true} {
			input := &plan.Expr{
				Typ:  plan.Type{Id: int32(oid), Scale: 1, NotNullable: notNullable},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{}},
			}
			bound, err := BindFuncExprImplByPlanExpr(context.Background(), "oct", []*plan.Expr{input})
			require.NoError(t, err)
			cast := bound.GetF().Args[0]
			require.Equal(t, int32(types.T_varchar), cast.Typ.Id)
			require.GreaterOrEqual(t, cast.Typ.Width, int32(78))
			require.Equal(t, notNullable, cast.Typ.NotNullable)
			require.Equal(t, input.Typ, cast.GetF().Args[0].Typ)
		}
	}
}

func TestJSONTemporalCastNullability(t *testing.T) {
	for _, target := range []types.T{types.T_date, types.T_time, types.T_datetime, types.T_timestamp} {
		t.Run(target.String(), func(t *testing.T) {
			src := &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_json), NotNullable: true},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{}},
			}
			cast, err := appendExplicitCastBeforeExpr(t.Context(), src, target.ToType().PlanType())
			require.NoError(t, err)
			require.False(t, cast.Typ.NotNullable)
			require.False(t, cast.GetF().Args[1].Typ.NotNullable)

			// Recompute from non-null inputs without relying on the bound target flag.
			cast.Typ.NotNullable = true
			cast.GetF().Args[1].Typ.NotNullable = true
			refreshExprNullabilityFromInputs(cast, []*plan.Expr{src})
			require.True(t, src.Typ.NotNullable)
			require.False(t, cast.Typ.NotNullable)
		})
	}
}

func TestIsPositiveIntegerLiteral(t *testing.T) {
	tests := []struct {
		name string
		lit  *plan.Literal
		want bool
	}{
		{"int8 positive", &plan.Literal{Value: &plan.Literal_I8Val{I8Val: 1}}, true},
		{"int8 zero", &plan.Literal{Value: &plan.Literal_I8Val{I8Val: 0}}, false},
		{"int16 positive", &plan.Literal{Value: &plan.Literal_I16Val{I16Val: 1}}, true},
		{"int16 negative", &plan.Literal{Value: &plan.Literal_I16Val{I16Val: -1}}, false},
		{"int32 positive", &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 1}}, true},
		{"int32 zero", &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 0}}, false},
		{"int64 positive", &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}, true},
		{"int64 negative", &plan.Literal{Value: &plan.Literal_I64Val{I64Val: -1}}, false},
		{"uint8 positive", &plan.Literal{Value: &plan.Literal_U8Val{U8Val: 1}}, true},
		{"uint8 zero", &plan.Literal{Value: &plan.Literal_U8Val{U8Val: 0}}, false},
		{"uint16 positive", &plan.Literal{Value: &plan.Literal_U16Val{U16Val: 1}}, true},
		{"uint16 zero", &plan.Literal{Value: &plan.Literal_U16Val{U16Val: 0}}, false},
		{"uint32 positive", &plan.Literal{Value: &plan.Literal_U32Val{U32Val: 1}}, true},
		{"uint32 zero", &plan.Literal{Value: &plan.Literal_U32Val{U32Val: 0}}, false},
		{"uint64 positive", &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}, true},
		{"uint64 zero", &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 0}}, false},
		{"non-integer literal", &plan.Literal{}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isPositiveIntegerLiteral(tc.lit))
		})
	}
}

func TestValidateNthValueArgsRejectsInvalidShape(t *testing.T) {
	err := validateNthValueArgs(context.Background(), nil, nil)
	require.Error(t, err)
	require.Equal(t, moerr.ER_WRONG_ARGUMENTS, err.(*moerr.Error).MySQLCode())
}

func TestValidateNthValueArgsAllowsParamWithoutProcess(t *testing.T) {
	args := []*plan.Expr{
		makePlan2Int64ConstExprWithType(1),
		{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 1}},
		},
	}

	require.NoError(t, validateNthValueArgs(context.Background(), nil, args))
	require.Equal(t, int32(types.T_text), args[1].Typ.Id)
	require.Equal(t, int32(1), args[1].GetP().Pos)
}

func TestValidateNthValueArgsAllowsUserVariableWithoutProcess(t *testing.T) {
	variable := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_V{V: &plan.VarRef{Name: "n"}},
	}
	args := []*plan.Expr{makePlan2Int64ConstExprWithType(1), variable}

	require.NoError(t, validateNthValueArgs(context.Background(), nil, args))
	require.Same(t, variable, args[1])
}

func TestNthValueOffsetUsesCurrentUserVariableType(t *testing.T) {
	for _, tc := range []struct {
		name     string
		variable string
		current  types.T
	}{
		{name: "integer prepare text execute", variable: "int_var", current: types.T_text},
		{name: "text prepare integer execute", variable: "str_var", current: types.T_int64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			sql := "select ?,n_nationkey,nth_value(n_nationkey,@" + tc.variable + ") over " +
				"(order by n_nationkey rows between unbounded preceding and unbounded following) from nation"
			seed, err := runOneStmt(optimizer, t, "prepare seed from '"+sql+"'")
			require.NoError(t, err)
			prepared := seed.GetDcl().GetPrepare().GetPlan()
			require.NotNil(t, prepared)

			optimizer.ctxt.ResolveVariableTypeFunc = func(name string, _, _ bool) (Type, error) {
				if strings.EqualFold(name, tc.variable) {
					return makeSimplePlan2Type(tc.current), nil
				}
				return Type{}, nil
			}
			optimizer.CurrentContext().SetContext(
				WithPreparedUserVariableBindings(context.Background(), prepared))
			stmt, err := parsers.ParseOne(optimizer.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			bound, err := BuildPreparedExecutionPlan(optimizer.CurrentContext(), stmt,
				[]PreparedSourceBinding{{Position: 0, Type: types.T_int64.ToType()}},
				[]any{&ParamValue{Value: int64(7), IsBinaryProtocol: true}})
			require.NoError(t, err)
			require.True(t, bound.ValueDependent)
			spec := firstWindowSpec(t, bound.Plan)
			offset := spec.WindowFunc.GetF().Args[1]
			require.NotNil(t, offset.GetV())
			require.Equal(t, int32(tc.current), offset.Typ.Id)
		})
	}
}

func TestBindSQLUDFUsesStoredParserMode(t *testing.T) {
	binder := NewDefaultBinder(context.Background(), nil, nil, plan.Type{}, nil)

	t.Run("legacy UDF uses historical pipe concat mode", func(t *testing.T) {
		expr, err := bindFuncExprImplUdf(&binder.baseBinder, "legacy_pipe", &function.Udf{
			Body:     "0 || 1",
			Language: string(tree.SQL),
		}, nil, nil, 0, zeroScalarArgumentScope{})
		require.NoError(t, err)
		require.Equal(t, "concat", expr.GetF().GetFunc().GetObjName())
	})

	t.Run("stored empty mode keeps logical or semantics", func(t *testing.T) {
		emptyMode := ""
		expr, err := bindFuncExprImplUdf(&binder.baseBinder, "logical_or", &function.Udf{
			Body:     "0 || 1",
			Language: string(tree.SQL),
			SQLMode:  &emptyMode,
		}, nil, nil, 0, zeroScalarArgumentScope{})
		require.NoError(t, err)
		require.Equal(t, "or", expr.GetF().GetFunc().GetObjName())
	})
}

type sqlUdfMockCompilerContext struct {
	*MockCompilerContext
}

func (c *sqlUdfMockCompilerContext) ResolveUdf(name string, _ []*plan.Expr) (*function.Udf, error) {
	switch name {
	case "f_identity":
		return &function.Udf{Body: "$1", Language: string(tree.SQL)}, nil
	case "f_discard":
		return &function.Udf{Body: "1", Language: string(tree.SQL)}, nil
	case "f_hex":
		return &function.Udf{Body: "X'31'", Language: string(tree.SQL)}, nil
	case "f_values_constant":
		return &function.Udf{
			Body:     "1 + 1",
			Language: string(tree.SQL),
		}, nil
	case "f_increment":
		return &function.Udf{
			Body:     "$1 + 1",
			Language: string(tree.SQL),
		}, nil
	case "f_values_lookup":
		return &function.Udf{
			Body:     "select max(n_nationkey) from nation",
			Language: string(tree.SQL),
		}, nil
	case "f_values_nested_lookup":
		return &function.Udf{
			Body:     "f_values_lookup()",
			Language: string(tree.SQL),
		}, nil
	case "f_values_upper_lookup":
		return &function.Udf{Body: "(SELECT max(n_nationkey) FROM nation)", Language: string(tree.SQL)}, nil
	case "f_values_wrapped_lookup":
		return &function.Udf{Body: "coalesce((SELECT max(n_nationkey) FROM nation),0)", Language: string(tree.SQL)}, nil
	case "f_values_mixed_lookup":
		return &function.Udf{Body: "(SeLeCt max(n_nationkey) FrOm nation)", Language: string(tree.SQL)}, nil
	case "f_values_nested_upper_lookup":
		return &function.Udf{Body: "f_values_upper_lookup()", Language: string(tree.SQL)}, nil
	case "f_lookup":
		return &function.Udf{
			Body:     "select n_regionkey from nation where n_nationkey = $1",
			Language: string(tree.SQL),
		}, nil
	case "f_keep_second":
		return &function.Udf{Body: "$2", Language: string(tree.SQL)}, nil
	case "f_constant_query":
		return &function.Udf{Body: "select 1", Language: string(tree.SQL)}, nil
	case "f_identity_query":
		return &function.Udf{Body: "select $1", Language: string(tree.SQL)}, nil
	case "f_forward":
		return &function.Udf{Body: "f_add_argument_twice($1)", Language: string(tree.SQL)}, nil
	case "f_add_argument_twice":
		return &function.Udf{Body: "$1 + $1", Language: string(tree.SQL)}, nil
	case "f_repeat_other_argument":
		return &function.Udf{Body: "$1 + $2 + $2", Language: string(tree.SQL)}, nil
	case "f_ansi_quotes":
		mode := "ANSI_QUOTES"
		return &function.Udf{
			Body:     `select 1 from (select 1) as "a\" where $1 = 2`,
			Language: string(tree.SQL),
			SQLMode:  &mode,
		}, nil
	case "f_ansi":
		mode := "ANSI"
		return &function.Udf{
			Body:     `select 1 from (select 1) as "a\" where $1 = 2`,
			Language: string(tree.SQL),
			SQLMode:  &mode,
		}, nil
	case "f_executable_comment":
		return &function.Udf{
			Body:     "/*! $1 + */ 1",
			Language: string(tree.SQL),
		}, nil
	case "f_slash_comment":
		return &function.Udf{
			Body:     "select 1 // '\n + $1",
			Language: string(tree.SQL),
		}, nil
	case "f_qualified_begin":
		return &function.Udf{
			Body:     "select t.begin + $1 from (select 7 as `begin`) t",
			Language: string(tree.SQL),
		}, nil
	case "f_qualified_begin_comment":
		return &function.Udf{
			Body:     "select t. /* component */ begin + $1 from (select 7 as `begin`) t",
			Language: string(tree.SQL),
		}, nil
	default:
		return nil, nil
	}
}

func TestSQLUDFRetainsNestedZeroScalarRewriteSources(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_discard((select (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) from nation n union all select 1))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	retained := make(map[string]bool)
	for _, node := range built.GetQuery().Nodes {
		if IsValidationPrivilegeCarrier(node) && node.ObjRef != nil {
			retained[node.ObjRef.ObjName] = true
		}
	}
	require.True(t, retained["region"], "discarded UDF argument must retain its source for privilege checks")
}

func TestSQLIdentityUDFKeepsNestedZeroScalarSources(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_identity((select (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) from nation n limit 1))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	require.NoError(t, err)
	require.NotNil(t, query.Correlation)
	require.GreaterOrEqual(t, len(query.Correlation.Programs), 2,
		"the wrapper and nested scalar must remain separate invocation-local programs")
	programScans := make(map[string]bool)
	for _, program := range query.Correlation.Programs {
		seen := make(map[int32]bool)
		pending := []int32{program.RootNode}
		for len(pending) != 0 {
			nodeID := pending[len(pending)-1]
			pending = pending[:len(pending)-1]
			if nodeID < 0 || int(nodeID) >= len(query.Nodes) || seen[nodeID] || query.Nodes[nodeID] == nil {
				continue
			}
			seen[nodeID] = true
			node := query.Nodes[nodeID]
			if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil {
				programScans[node.TableDef.GetName()] = true
			}
			pending = append(pending, node.Children...)
		}
	}
	require.True(t, programScans["nation"], "the identity UDF must retain its wrapper table source")
	require.True(t, programScans["region"], "the nested LIMIT 0 program must retain its table source")
}

func TestBuiltinRetainsNestedZeroScalarRewriteSources(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select null + (select (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) from nation n limit 1)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	retained := make(map[string]bool)
	for _, node := range built.GetQuery().Nodes {
		if IsValidationPrivilegeCarrier(node) && node.ObjRef != nil {
			retained[node.ObjRef.ObjName] = true
		}
	}
	require.True(t, retained["region"], "folded expression must retain the nested source for privilege checks")
	require.True(t, retained["nation"], "folded expression must retain the wrapper source for privilege checks")
}

func TestBuiltinFoldedZeroScalarRetainsSources(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		sources []string
	}{
		{"direct", "select null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) from nation n", []string{"region"}},
		{"nested wrapper", "select null + (select null + (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1) from nation n", []string{"region", "customer"}},
		{"deduplicated inner source", "select null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0), null + (select null + (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1) from nation n", []string{"region", "customer"}},
		{"folded wrapper argument to UDF", "select f_identity(null + (select (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1)) from nation n", []string{"region", "customer"}},
		{"folded argument to UDF", "select f_identity(null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0)) from nation n", []string{"region"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			retained := make(map[string]bool)
			for _, node := range query.Nodes {
				if IsValidationPrivilegeCarrier(node) && node.ObjRef != nil {
					retained[node.ObjRef.ObjName] = true
					require.NotNil(t, node.TableDef, "carrier must retain catalog identity")
				}
			}
			for _, source := range tc.sources {
				require.True(t, retained[source], "folded scalar must retain %s for authorization and catalog validation", source)
				if tc.name != "folded wrapper argument to UDF" && source == "region" {
					require.False(t, queryHasReachableTable(query, source), "the root LIMIT 0 source must not execute")
				}
			}
		})
	}
}

func TestSQLUDFDiscardsFoldedWrapperAndRetainsSources(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_discard(null + (select null + (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	require.NoError(t, err)
	retained := make(map[string]bool)
	for _, node := range query.Nodes {
		if IsValidationPrivilegeCarrier(node) && node.ObjRef != nil {
			retained[node.ObjRef.ObjName] = true
		}
	}
	require.True(t, retained["region"])
	require.True(t, retained["customer"])
	require.False(t, queryHasReachableTable(query, "region"))
	require.False(t, queryHasReachableTable(query, "customer"))
}

type zeroScalarSavedResultContext struct{ *MockCompilerContext }

func (c *zeroScalarSavedResultContext) ResolveVariable(name string, system, global bool) (interface{}, error) {
	if name == "save_query_result" {
		return int8(1), nil
	}
	return c.MockCompilerContext.ResolveVariable(name, system, global)
}

func (c *zeroScalarSavedResultContext) GetQueryResultMeta(string) ([]*plan.ColDef, string, error) {
	return []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}}}, "saved-result", nil
}

func TestZeroScalarSavedResultAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source string
		column string
	}{
		{"result_scan", "result_scan('00000000-0000-0000-0000-000000000001')", "a"},
		{"meta_scan", "meta_scan('00000000-0000-0000-0000-000000000001')", "account_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, folded := range []bool{false, true} {
				ctx := &zeroScalarSavedResultContext{NewMockCompilerContext(true, newPlanTestProcess(t))}
				wrapper := fmt.Sprintf("(select (select q.%s from region r where r.r_regionkey > q.%s limit 0) from %s q limit 1)", tc.column, tc.column, tc.source)
				if folded {
					wrapper = "null + " + wrapper
				}
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select "+wrapper, 1)
				require.NoError(t, err)
				query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
				stmt.Free()
				if folded {
					require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")
					continue
				}
				require.NoError(t, err)
				var found bool
				require.NoError(t, plan.WalkQueryNodes(query, func(_ int32, node *plan.Node) error {
					found = found || zeroScalarNodeLiveRequirements(node)&zeroScalarLiveSavedResult != 0
					return nil
				}))
				require.True(t, found, "live source must reach frontend authorization")
			}
			ctx := &zeroScalarSavedResultContext{NewMockCompilerContext(true, newPlanTestProcess(t))}
			windowSQL := fmt.Sprintf("select n.n_nationkey from nation n window w as (order by (select null + (select q.%s from region r where r.r_regionkey > q.%s limit 0) from %s q limit 1))", tc.column, tc.column, tc.source)
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, windowSQL, 1)
			require.NoError(t, err)
			_, err = BuildPlan(ctx, stmt, false, nil)
			stmt.Free()
			require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")

			ctx = &zeroScalarSavedResultContext{NewMockCompilerContext(true, newPlanTestProcess(t))}
			windowSQL = fmt.Sprintf("select n.n_nationkey from nation n window w as (order by null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0), (select q.%s from %s q limit 1))", tc.column, tc.source)
			stmt, err = parsers.ParseOne(t.Context(), dialect.MYSQL, windowSQL, 1)
			require.NoError(t, err)
			_, err = BuildPlan(ctx, stmt, false, nil)
			stmt.Free()
			require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")
		})
	}
}

func TestZeroScalarControlAuthorization(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, expr := range []string{
		"(select mo_ctl('cn', 'GetProtocolVersion', '') limit 0)",
		"exists(select mo_ctl('cn', 'GetProtocolVersion', '') limit 0)",
		"(select mo_ctl('cn', 'GetProtocolVersion', '') from nation n where (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) is null limit 0)",
	} {
		t.Run(expr, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select "+expr, 1)
			require.NoError(t, err)
			defer stmt.Free()
			query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			var retained bool
			for _, node := range query.Nodes {
				retained = retained || NodeHasMoCtrl(node)
			}
			require.True(t, retained, "the frontend still needs to authorize the control function")
		})
	}

	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select n.n_nationkey from nation n window w as (order by null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0), mo_ctl('cn', 'GetProtocolVersion', ''))", 1)
	require.NoError(t, err)
	_, err = BuildPlan(ctx, stmt, false, nil)
	stmt.Free()
	require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")

	stmt, err = parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select null + (select mo_ctl('cn', 'GetProtocolVersion', '') from nation n where (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) is null limit 1) from nation", 1)
	require.NoError(t, err)
	_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	stmt.Free()
	require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")

	stmt, err = parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select (select null + mo_ctl('cn', 'GetProtocolVersion', '') from nation n where (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) is null limit 0)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")
}

func TestZeroScalarRetentionIgnoresLiteralSourceMetadata(t *testing.T) {
	required := map[int32]struct{}{7: {}}
	subquery := &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{
		NodeId: 7,
		Typ:    plan.SubqueryRef_SCALAR,
	}}}
	constant := makePlan2Int64ConstExprWithType(1)
	constant.GetLit().Src = subquery
	require.False(t, exprRetainsZeroScalarRoots(constant, required),
		"provenance on a literal is not an executable source dependency")
	window := &plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{Frame: &plan.FrameClause{
		Start: &plan.FrameBound{Val: subquery},
	}}}}
	require.False(t, exprRetainsZeroScalarRoots(window, required),
		"window frame metadata is not an executable expression operand for this rewrite")

	call := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{subquery}}}}
	require.True(t, exprRetainsZeroScalarRoots(call, required),
		"an executable function argument keeps the source dependency")
}

func TestSQLIdentityUDFKeepsZeroScalarDependentProgram(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_identity((select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0)) from nation n", 1)
	require.NoError(t, err)
	defer stmt.Free()

	query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	require.NoError(t, err)
	require.NotNil(t, query.Correlation)
	require.Len(t, query.Correlation.Programs, 1)
	programRoot := query.Correlation.Programs[0].RootNode
	foundScan := false
	err = plan.WalkQueryNodes(query, func(_ int32, node *plan.Node) error {
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.GetName() == "region" {
			foundScan = true
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, foundScan, "the identity UDF must retain the authorized table scan")
	require.GreaterOrEqual(t, programRoot, int32(0))
}

type powerUdfCompilerContext struct {
	*MockCompilerContext
	bodies map[string]function.Udf
}

func (c *powerUdfCompilerContext) ResolveUdf(name string, _ []*plan.Expr) (*function.Udf, error) {
	udf, ok := c.bodies[name]
	if !ok {
		return nil, nil
	}
	udf.Language = string(tree.SQL)
	return &udf, nil
}

func TestSQLUDFBindsPowerInDefinitionScope(t *testing.T) {
	for _, tc := range []struct {
		name, expression string
		callerLegacy     bool
		overloads        []int32
	}{
		{"old scalar under current caller", "old_scalar(n_nationkey)", false, []int32{0}},
		{"old query under current caller", "old_query(n_nationkey)", false, []int32{0}},
		{"new scalar under old caller", "new_scalar(n_nationkey)", true, []int32{1}},
		{"new query under old caller", "new_query(n_nationkey)", true, []int32{1}},
		{"old parenthesized set query", "old_set(10 + n_nationkey)", false, []int32{0}},
		{"new parenthesized set query", "new_set(10 + n_nationkey)", true, []int32{1}},
		{"current callee inside old query", "mixed_old(n_nationkey)", false, []int32{0, 1}},
		{"old callee inside current scalar", "mixed_new(n_nationkey)", true, []int32{0, 1}},
		{"old argument inside new body", "new_scalar(pow(n_nationkey,0.5))", true, []int32{0, 1}},
		{"new argument inside old body", "old_query(pow(n_nationkey,0.5))", false, []int32{0, 1}},
		{"unmarked forwarding routine selects callee mode", "unmarked_forward(n_nationkey)", true, []int32{1}},
		{"argument inside CASE CAST and child SELECT", "new_wrapped(pow(n_nationkey,0.5))", true, []int32{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &powerUdfCompilerContext{
				MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)),
				bodies: map[string]function.Udf{
					"old_scalar":       {Body: "power($1,0.5)", LegacyPower: true},
					"old_query":        {Body: "select power($1,0.5)", LegacyPower: true},
					"new_scalar":       {Body: "pow($1,0.5)"},
					"new_query":        {Body: "SELECT POWER($1,0.5)"},
					"old_set":          {Body: "(select cast(null as double) where 1=0) union all select pow($1,0.5)", LegacyPower: true},
					"new_set":          {Body: "(select cast(null as double) where 1=0) union all select pow($1,0.5)"},
					"unmarked_forward": {Body: "new_scalar($1)", LegacyPower: true},
					"new_wrapped":      {Body: "SELECT cast(case when $1 > 0 then (select power($1,0.5)) else 0 end as double)"},
					"mixed_old":        {Body: "select new_scalar($1)+pow($1,0.5)", LegacyPower: true},
					"mixed_new":        {Body: "old_query($1)+pow($1,0.5)"},
				},
			}
			caller := function.WithPersistedPowerBinding(t.Context(), tc.callerLegacy)
			ctx.SetContext(caller)
			stmt, err := parsers.ParseOne(caller, dialect.MYSQL, "select "+tc.expression+" from nation", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			seen := make(map[int32]struct{})
			require.NoError(t, plan.VisitExpressionsInOwner(built.GetQuery(), func(expr *plan.Expr) error {
				return plan.VisitExprTree(expr, func(e *plan.Expr) error {
					if ref := e.GetF().GetFunc(); ref != nil {
						id, ordinal := function.DecodeOverloadID(ref.Obj)
						if id == function.POW {
							seen[ordinal] = struct{}{}
						}
					}
					return nil
				})
			}))
			require.Len(t, seen, len(tc.overloads))
			for _, ordinal := range tc.overloads {
				require.Contains(t, seen, ordinal)
			}
			require.Same(t, caller, ctx.GetContext())
		})
	}
}

func TestPreparedSQLUDFRetainsBoundPowerSemantics(t *testing.T) {
	for _, tc := range []struct {
		name, call    string
		executeLegacy bool
		overloads     []int32
		negativeError bool
		positive      float64
	}{
		{"released", "released_pow(?)", false, []int32{0}, true, 4},
		{"current", "current_pow(?)", true, []int32{1}, false, 4},
		{"ordinary alias", "POW(?, 0.5)", true, []int32{1}, false, 4},
		{"legacy wraps current", "released_outer(?)", false, []int32{0, 1}, false, 2},
		{"current wraps legacy", "current_outer(?)", true, []int32{1, 0}, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			compiler := &powerUdfCompilerContext{
				MockCompilerContext: NewMockCompilerContext(false, proc),
				bodies: map[string]function.Udf{
					"released_pow":   {Body: "power($1,0.5)", LegacyPower: true},
					"current_pow":    {Body: "pow($1,0.5)"},
					"released_outer": {Body: "power(current_pow($1),0.5)", LegacyPower: true},
					"current_outer":  {Body: "pow(released_pow($1),0.5)"},
				},
			}
			// Prepared SET takes the parameter-fill path at execution even
			// when a pure SELECT could use its cached compile or rebind its AST.
			sql := "prepare p from 'set @answer = " + tc.call + "'"
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			prepared, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			preparePlan := prepared.GetDcl().GetPrepare().GetPlan()
			original := preparePlan.GetDcl().GetSetVariables().Items[0].Value

			checkPower := func(t *testing.T, expr *plan.Expr) {
				t.Helper()
				var overloads []int32
				require.NoError(t, plan.VisitExprTree(expr, func(current *plan.Expr) error {
					fn := current.GetF()
					if id, overload := function.DecodeOverloadID(fn.GetFunc().GetObj()); id == function.POW {
						overloads = append(overloads, overload)
						require.Equal(t, "power", fn.Func.GetObjName())
						require.Equal(t, types.T_float64, types.T(current.Typ.Id))
					}
					return nil
				}))
				require.Equal(t, tc.overloads, overloads)
			}
			checkPower(t, original)
			require.Equal(t, int32(0), findFirstParamPos(original))

			execCtx := function.WithPersistedPowerBinding(t.Context(), tc.executeLegacy)
			for _, values := range []struct {
				name  string
				arg   ParamValue
				valid bool
			}{
				{"negative", sqlIntParam(-4), false},
				{"positive text", ParamValue{Value: "16", SourceType: types.T_varchar.ToType(), HasSourceType: true}, true},
				{"negative reused", sqlIntParam(-4), false},
			} {
				t.Run(values.name, func(t *testing.T) {
					filled, err := FillValuesOfParamsInPlan(execCtx, preparePlan, []any{values.arg})
					require.NoError(t, err)
					bound := filled.GetDcl().GetSetVariables().Items[0].Value
					checkPower(t, bound)
					exec, err := colexec.NewExpressionExecutor(proc, bound)
					require.NoError(t, err)
					defer exec.Free()
					result, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
					if !values.valid && tc.negativeError {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
						return
					}
					require.NoError(t, err)
					got, isNull := vector.GenerateFunctionFixedTypeParameter[float64](result).GetValue(0)
					require.Equal(t, !values.valid, isNull)
					if values.valid {
						require.Equal(t, tc.positive, got)
					}
				})
			}
			cached := preparePlan.GetDcl().GetSetVariables().Items[0].Value
			checkPower(t, cached)
			require.Equal(t, int32(0), findFirstParamPos(cached))
		})
	}
}

func TestSQLUDFBindsTableAndValuesQueryTerms(t *testing.T) {
	mode := "ANSI_QUOTES"
	for _, tc := range []struct {
		name, body string
		wantScan   bool
	}{
		{"table left term", `TABLE "bvt_test2"."t3" UNION ALL SELECT $1 LIMIT 1`, true},
		{"parenthesized values left term", "(VALUES ROW($1) UNION ALL SELECT 2 WHERE 1=0)", false},
		{"leading empty query", "; SELECT $1; SELECT 3;", false},
		{"leading empty set query", "; (SELECT 1 WHERE 1=0) UNION ALL SELECT $1;", false},
		{"PERFORM projection", "perform select $1", false},
		{"PERFORM parenthesized set", "; perform (select 1 where 1=0) union all select $1; select 3", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &powerUdfCompilerContext{
				MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)),
				bodies: map[string]function.Udf{
					"query_term": {Body: tc.body, SQLMode: &mode},
				},
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"select query_term(cast(? as signed))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, true, nil)
			require.NoError(t, err)

			query := built.GetQuery()
			require.NotNil(t, query)
			var foundScan, foundParam bool
			for _, node := range query.Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					require.Equal(t, "bvt_test2", node.TableDef.GetDbName())
					require.Equal(t, "t3", node.TableDef.GetName())
					foundScan = true
				}
			}
			require.NoError(t, plan.VisitExpressionsInOwner(query, func(root *plan.Expr) error {
				return plan.VisitExprTree(root, func(e *plan.Expr) error {
					if param := e.GetP(); param != nil {
						require.Equal(t, int32(1), param.Pos)
						foundParam = true
					}
					return nil
				})
			}))
			require.Equal(t, tc.wantScan, foundScan)
			require.True(t, foundParam, "the query term must retain the caller's prepared argument")
		})
	}
}

func TestBindSQLUDFPerformIdentifiers(t *testing.T) {
	ctx := &powerUdfCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)),
		bodies: map[string]function.Udf{
			"bare_column":      {Body: "perform + $1"},
			"qualified_column": {Body: "perform.perform + $1"},
		},
	}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, `select bare_column(2), qualified_column(3)
		from (select n_nationkey as perform from nation) as perform`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	require.NotNil(t, built.GetQuery())
}

func TestSQLUDFReportsInvalidBody(t *testing.T) {
	ctx := &powerUdfCompilerContext{
		MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)),
		bodies: map[string]function.Udf{
			"incomplete_query": {Body: "(select 1) union all"},
		},
	}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select incomplete_query()", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(ctx, stmt, false, nil)
	require.Error(t, err)
}

func TestBindSQLUDFTableReadCorrelatesColumnArgument(t *testing.T) {
	stmts, err := parsers.Parse(
		context.Background(),
		dialect.MYSQL,
		"select n_nationkey, f_lookup(n_nationkey) from nation",
		1,
	)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()

	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	built, err := BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)

	query := built.GetQuery()
	require.NotNil(t, query)
	require.True(t, queryContainsCrossRelationEquality(query), "SQL UDF parameter must bind to the outer scan column")
}

func TestBindSQLUDFRetainsDiscardedSetOperationZeroLimitSource(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL,
		"select f_keep_second((select (select o.r_regionkey from region i where i.r_regionkey > o.r_regionkey limit 0) from region o union all select 5 limit 1), n.n_nationkey) from nation n", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	built, err := BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)
	retained := false
	for _, node := range built.GetQuery().Nodes {
		retained = retained || IsValidationPrivilegeCarrier(node) &&
			node.ObjRef != nil && node.ObjRef.ObjName == "region"
	}
	require.True(t, retained, "discarded UNION argument must retain its source for privilege checks")
}

func TestCollectUDFArgumentAuthorizationSourcesIncludesNonTableScans(t *testing.T) {
	builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN},
		{NodeType: plan.Node_EXTERNAL_SCAN, ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_MONGODB_TB)}},
		{NodeType: plan.Node_FUNCTION_SCAN, TableDef: &plan.TableDef{TblFunc: &plan.TableFunction{Name: "table_changes"}}},
		{NodeType: plan.Node_EXTERNAL_SCAN, ExternScan: &plan.ExternScan{}},
		{NodeType: plan.Node_FUNCTION_SCAN, TableDef: &plan.TableDef{TblFunc: &plan.TableFunction{Name: "json_table"}}},
	}}}
	args := make([]*plan.Expr, len(builder.qry.Nodes))
	for i := range args {
		args[i] = &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{NodeId: int32(i)}}}
	}
	sources, err := collectUDFArgumentAuthorizationSources(builder, args, nil)
	require.NoError(t, err)
	require.Equal(t, map[int32]struct{}{0: {}, 1: {}, 2: {}}, sources)
}

func TestRetainUDFArgumentExternalSourceCapturesCatalogDependency(t *testing.T) {
	inner := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		ObjRef:   &plan.ObjectRef{SchemaName: "test", ObjName: "inner"},
		TableDef: &plan.TableDef{
			DbName: "test", Name: "inner", DbId: 7, TblId: 10, Version: 12,
		},
	}
	external := &plan.Node{
		NodeType: plan.Node_EXTERNAL_SCAN,
		ObjRef:   &plan.ObjectRef{SchemaName: "test", ObjName: "external_rows"},
		TableDef: &plan.TableDef{
			DbName: "test", Name: "external_rows", DbId: 7, TblId: 11, Version: 13,
			TableType: catalog.SystemExternalRel,
		},
		ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_EXTERNAL_TB)},
	}
	rootNode := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{0, 1}}
	builder := &QueryBuilder{
		isPrepareStatement: true,
		qry:                &plan.Query{Nodes: []*plan.Node{inner, external, rootNode}},
	}

	sources, err := collectUDFArgumentAuthorizationSources(
		builder, nil, []int32{2})
	require.NoError(t, err)
	require.Equal(t, map[int32]struct{}{0: {}, 1: {}}, sources)
	builder.appendValidationCarrier(validationPrivilegeCarrier(external))
	require.NoError(t, builder.retainZeroScalarAuthorizationSources(sources))

	var externalCarrier *plan.Node
	for _, carrier := range builder.validationPrivilegeCarriers {
		if carrier.GetNodeType() == plan.Node_EXTERNAL_SCAN {
			externalCarrier = carrier
			break
		}
	}
	require.NotNil(t, externalCarrier)
	require.Equal(t, int32(plan.ExternType_EXTERNAL_TB), externalCarrier.GetExternScan().GetType())
	require.Equal(t, catalog.SystemExternalRel, externalCarrier.GetTableDef().GetTableType())
	require.Equal(t, "external_rows", externalCarrier.GetObjRef().GetObjName())

	foundDependency := false
	for _, dependency := range builder.qry.GetCatalogDependencies() {
		if dependency.GetObjName() == "external_rows" {
			foundDependency = true
			require.Equal(t, int64(13), dependency.GetServer())
			require.Equal(t, int64(7), dependency.GetDb())
			require.Equal(t, int64(11), dependency.GetObj())
		}
	}
	require.True(t, foundDependency, "retained external scans must invalidate prepared catalog dependencies")
}

func TestValidateUDFArgumentAuthorizationSourcesSkipsRetainedPlanWalk(t *testing.T) {
	builder := &QueryBuilder{qry: &plan.Query{
		Nodes: []*plan.Node{{NodeType: plan.Node_TABLE_SCAN}},
		Steps: []int32{-1},
	}}
	result := &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{NodeId: 0}}}
	require.NoError(t, validateUDFArgumentAuthorizationSources(builder, map[int32]struct{}{0: {}}, result))
}

func TestBindSQLUDFIdentityRetainsZeroLimitSource(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL,
		"select f_identity((select (select o.r_regionkey from region i limit 0) from region o limit 1)) from nation n", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	_, err = BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)
}

func TestBindSQLUDFDirectIdentityRetainsZeroLimitSource(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL,
		"select f_identity((select n2.n_nationkey from nation n2 where n2.n_nationkey > n.n_nationkey limit 0)) from nation n", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	_, err = BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)
}

func TestBindSQLUDFQueryBodyIdentityFailsClosedForZeroLimitSource(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL,
		"select f_identity_query((select n.n_nationkey from nation n2 where n2.n_nationkey > n.n_nationkey limit 0)) from nation n", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	_, err = BuildPlan(ctx, stmts[0], false, nil)
	require.ErrorContains(t, err, "SQL UDF query body with a correlated scalar LIMIT 0 argument")
}

func TestBindSQLUDFRepeatedArgumentFailsClosedForZeroLimitSource(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL,
		"select f_add_argument_twice((select n.n_nationkey from nation n2 where n2.n_nationkey > n.n_nationkey limit 0)) from nation n", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	_, err = BuildPlan(ctx, stmts[0], false, nil)
	require.ErrorContains(t, err, "SQL UDF with a repeated correlated scalar LIMIT 0 argument")
}

func TestBindSQLUDFRepeatedUnrelatedArgument(t *testing.T) {
	for _, projection := range []string{"n2.n_nationkey", "n.n_nationkey"} {
		t.Run(projection, func(t *testing.T) {
			sql := "select f_repeat_other_argument((select " + projection + " from nation n2 where n2.n_nationkey > n.n_nationkey limit 0), 1) from nation n"
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
			_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
		})
	}
}

func TestBindSQLUDFArgumentMarkersFollowLexerSemantics(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{name: "ANSI_QUOTES identifier", query: "select f_ansi_quotes(2)"},
		{name: "ANSI composite mode identifier", query: "select f_ansi(2)"},
		{name: "executable comment", query: "select f_executable_comment(2)"},
		{name: "slash line comment", query: "select f_slash_comment(2)"},
		{name: "qualified BEGIN", query: "select f_qualified_begin(2)"},
		{name: "comment separated qualified BEGIN", query: "select f_qualified_begin_comment(2)"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, test.query, 1)
			require.NoError(t, err)
			defer func() {
				for _, stmt := range stmts {
					stmt.Free()
				}
			}()

			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
			_, err = BuildPlan(ctx, stmts[0], false, nil)
			require.NoError(t, err)
		})
	}
}

func TestExpandSQLUdfArgumentsAvoidsIdentifierCollision(t *testing.T) {
	const userColumn = "__mo_sql_udf_1_arg_1"

	builder := &QueryBuilder{}
	bindCtx := NewBindContext(nil, nil)
	binder := NewDefaultBinder(
		context.Background(),
		builder,
		bindCtx,
		plan.Type{Id: int32(types.T_int64)},
		[]string{userColumn},
	)
	arg := makeInt64ConstPlanExpr(42)
	body := "select " + userColumn + ", $1"
	rewritten, markers, err := binder.expandSQLUdfArguments(body, []*plan.Expr{arg}, "", false)
	require.NoError(t, err)

	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, rewritten, 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()

	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	require.Len(t, selectClause.Exprs, 2)
	originalName := selectClause.Exprs[0].Expr.(*tree.UnresolvedName)
	argumentName := selectClause.Exprs[1].Expr.(*tree.UnresolvedName)
	require.Equal(t, userColumn, originalName.ColName())
	require.NotEqual(t, originalName.ColName(), argumentName.ColName())
	require.NotContains(t, strings.ToLower(body), strings.ToLower(argumentName.ColName()))
	require.NotContains(t, markers, originalName.ColName())
	require.Contains(t, markers, argumentName.ColName())

	restore := binder.pushSQLUdfArguments(markers)
	defer restore()
	boundOriginal, err := binder.BindExpr(originalName, 0, false)
	require.NoError(t, err)
	require.NotNil(t, boundOriginal.GetCol(), "user-authored identifier must retain normal column binding")
	boundArgument, err := binder.BindExpr(argumentName, 0, false)
	require.NoError(t, err)
	require.Equal(t, int64(42), boundArgument.GetLit().GetI64Val())
	// A default binder may own arguments before a query binder is installed.
	// Descendant lookup must retain that scope even though it has no binder.
	nested := NewDefaultBinder(context.Background(), builder, &BindContext{parent: bindCtx}, plan.Type{}, nil)
	nestedArgument, err := nested.BindExpr(argumentName, 0, false)
	require.NoError(t, err)
	require.Equal(t, int64(42), nestedArgument.GetLit().GetI64Val())

}

func TestReplaceSQLUdfArgMarkers(t *testing.T) {
	marker := func(ordinal int) string { return fmt.Sprintf("<arg%d>", ordinal) }
	tests := []struct {
		name    string
		sql     string
		sqlMode string
		want    string
	}{
		{
			name: "repeated parameter",
			sql:  "select $1 + $1, $2",
			want: "select <arg1> + <arg1>, <arg2>",
		},
		{
			name: "quoted text and identifiers",
			sql:  "select '$1', \"$1\", `$1`, $1",
			want: "select '$1', \"$1\", `$1`, <arg1>",
		},
		{
			name: "comments",
			sql:  "select $1 -- $2\n, $2 /* $1 */ # $1\n",
			want: "select <arg1> -- $2\n, <arg2> /* $1 */ # $1\n",
		},
		{
			name: "double minus without comment whitespace",
			sql:  "select 1--$1",
			want: "select 1--<arg1>",
		},
		{
			name: "out of range parameter",
			sql:  "select $0, $3, $1",
			want: "select $0, $3, <arg1>",
		},
		{
			name: "parameter-like identifier",
			sql:  "select $1suffix, $1",
			want: "select $1suffix, <arg1>",
		},
		{
			name: "qualified BEGIN",
			sql:  "select t.begin + $1 from t",
			want: "select t.begin + <arg1> from t",
		},
		{
			name: "qualification across ordinary comment",
			sql:  "select t. /* component */ begin + $1 from t",
			want: "select t. /* component */ begin + <arg1> from t",
		},
		{
			name: "quoted BEGIN control",
			sql:  "select t.`begin` + $1 from t",
			want: "select t.`begin` + <arg1> from t",
		},
		{
			name: "qualified RANK control",
			sql:  "select t.rank + $1 from t",
			want: "select t.rank + <arg1> from t",
		},
		{
			name: "parameters before and after qualified keyword",
			sql:  "select $1, t.begin + $2 from t",
			want: "select <arg1>, t.begin + <arg2> from t",
		},
		{
			name: "comment marker after qualified keyword",
			sql:  "select t.begin/* '$1 */ + $2 from t",
			want: "select t.begin/* '$1 */ + <arg2> from t",
		},
		{
			name: "qualified keyword inside executable comment",
			sql:  "/*! select t.begin + $1 from t */",
			want: "/*! select t.begin + <arg1> from t */",
		},
		{
			name: "genuine lexical error retains remainder",
			sql:  "select $1, t.begin, 'unterminated $2",
			want: "select <arg1>, t.begin, 'unterminated $2",
		},
		{
			name: "unqualified BEGIN retains lexical rules",
			sql:  "select begin + $1",
			want: "select begin + $1",
		},
		{
			name:    "ANSI_QUOTES identifiers retain bytes",
			sql:     `select t."begin" + $1 from t`,
			sqlMode: "ANSI_QUOTES",
			want:    `select t."begin" + <arg1> from t`,
		},
		{
			name: "default backslash escape keeps unterminated string",
			sql:  `select t.begin, 'x\', $1`,
			want: `select t.begin, 'x\', $1`,
		},
		{
			name:    "NO_BACKSLASH_ESCAPES string before parameter",
			sql:     `select t.begin, 'x\', $1`,
			sqlMode: "NO_BACKSLASH_ESCAPES",
			want:    `select t.begin, 'x\', <arg1>`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, replaceSQLUdfArgMarkers(test.sql, 2, test.sqlMode, marker))
		})
	}
}

func TestCorrelateSQLUdfArgumentTraversesNestedExpressions(t *testing.T) {
	column := func(relPos, colPos int32) *plan.Expr {
		return &plan.Expr{
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: relPos, ColPos: colPos}},
		}
	}

	original := &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
			nil,
			{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1, ColPos: 2, Depth: 3}}},
			{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Src: column(2, 3)}}},
			{Expr: &plan.Expr_W{W: &plan.WindowSpec{
				WindowFunc:  column(3, 4),
				PartitionBy: []*plan.Expr{column(4, 5)},
				OrderBy: []*plan.OrderBySpec{
					nil,
					{Expr: column(5, 6)},
				},
				Frame: &plan.FrameClause{
					Start: &plan.FrameBound{Val: column(6, 7)},
					End:   &plan.FrameBound{Val: column(7, 8)},
				},
			}}},
			{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{Child: column(8, 9)}}},
			{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{column(9, 10)}}}},
		}}},
	}

	correlatedExpr, correlated := correlateSQLUdfArgument(original, 2)
	require.True(t, correlated)
	require.NotSame(t, original, correlatedExpr)
	require.Equal(t, int32(3), original.GetF().Args[1].GetCorr().Depth, "the caller-owned expression must not be mutated")

	args := correlatedExpr.GetF().Args
	require.Nil(t, args[0])
	require.Equal(t, int32(5), args[1].GetCorr().Depth)
	require.Equal(t, int32(2), args[2].GetLit().Src.GetCorr().Depth)

	window := args[3].GetW()
	require.Equal(t, int32(2), window.WindowFunc.GetCorr().Depth)
	require.Equal(t, int32(2), window.PartitionBy[0].GetCorr().Depth)
	require.Nil(t, window.OrderBy[0])
	require.Equal(t, int32(2), window.OrderBy[1].Expr.GetCorr().Depth)
	require.Equal(t, int32(2), window.Frame.Start.Val.GetCorr().Depth)
	require.Equal(t, int32(2), window.Frame.End.Val.GetCorr().Depth)
	require.Equal(t, int32(2), args[4].GetSub().Child.GetCorr().Depth)
	require.Equal(t, int32(2), args[5].GetList().List[0].GetCorr().Depth)

	localOriginal := column(10, 11)
	localExpr, correlated := correlateSQLUdfArgument(localOriginal, 0)
	require.False(t, correlated)
	require.NotSame(t, localOriginal, localExpr)
	require.Equal(t, int32(10), localExpr.GetCol().RelPos)
	require.Equal(t, int32(11), localExpr.GetCol().ColPos)
	for frames := 0; frames <= 2; frames++ {
		t.Run(fmt.Sprintf("declaration_frames_%d", frames), func(t *testing.T) {
			outer := NewBindContext(nil, nil)
			outer.binder = NewDefaultBinder(context.Background(), nil, outer, plan.Type{}, nil)
			outer.sqlUdfArgs = map[string]*plan.Expr{"arg": column(10, 11)}
			parent := outer
			for range frames {
				parent = &BindContext{parent: parent} // declaration-only frame
			}
			inner := &BindContext{parent: parent}
			binder := NewDefaultBinder(context.Background(), nil, inner, plan.Type{}, nil)
			expr, ok := binder.bindSQLUdfArgument(tree.NewUnresolvedColName("arg"))
			require.True(t, ok)
			require.NotNil(t, expr.GetCorr())
			require.Equal(t, int32(1), expr.GetCorr().Depth)
			require.Same(t, outer, binder.corrColRefTargetContext(expr.GetCorr()))
			require.NotNil(t, outer.sqlUdfArgs["arg"].GetCol(), "the caller-owned argument stays local")
		})
	}
}

func queryContainsCrossRelationEquality(query *plan.Query) bool {
	for _, node := range query.Nodes {
		for _, exprs := range [][]*plan.Expr{
			node.ProjectList,
			node.OnList,
			node.FilterList,
			node.BlockFilterList,
		} {
			for _, expr := range exprs {
				if exprContainsCrossRelationEquality(expr) {
					return true
				}
			}
		}
	}
	return false
}

func exprContainsCrossRelationEquality(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func.GetObjName() == "=" && len(fn.Args) == 2 {
		left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
		if left != nil && right != nil && left.RelPos != right.RelPos {
			return true
		}
	}
	for _, arg := range fn.Args {
		if exprContainsCrossRelationEquality(arg) {
			return true
		}
	}
	return false
}

func TestCombinePlanExprsBalancedHasLogarithmicDepth(t *testing.T) {
	const leafCount = 1024

	exprs := make([]*plan.Expr, leafCount)
	for i := range exprs {
		exprs[i] = &plan.Expr{
			Typ: plan.Type{
				Id:          int32(types.T_bool),
				NotNullable: true,
			},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 0,
					ColPos: int32(i),
				},
			},
		}
	}

	combined, err := combinePlanExprsBalanced(context.Background(), "or", exprs)
	require.NoError(t, err)

	depth, leaves := planExprDepthAndLeaves(combined)
	require.Equal(t, leafCount, leaves)
	require.LessOrEqual(t, depth, 11)
}

func TestHandleTupleInBuildsBalancedTree(t *testing.T) {
	const tupleCount = 1024

	left := &plan.Expr_List{
		List: &plan.ExprList{
			List: []*plan.Expr{
				makeTupleInTestColumn(0),
				makeTupleInTestColumn(1),
			},
		},
	}
	right := &plan.ExprList{List: make([]*plan.Expr, tupleCount)}
	for i := range right.List {
		right.List[i] = &plan.Expr{
			Expr: &plan.Expr_List{
				List: &plan.ExprList{
					List: []*plan.Expr{
						MakePlan2Int64ConstExprWithType(int64(i)),
						MakePlan2Int64ConstExprWithType(int64(i + 1)),
					},
				},
			},
		}
	}

	combined, err := handleTupleIn(context.Background(), "in", left, right)
	require.NoError(t, err)

	depth, leaves := planExprDepthAndLeaves(combined)
	require.Equal(t, tupleCount*4, leaves)
	require.LessOrEqual(t, depth, 13)
}

func makeTupleInTestColumn(colPos int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: 0,
				ColPos: colPos,
			},
		},
	}
}

func planExprDepthAndLeaves(expr *plan.Expr) (int, int) {
	f := expr.GetF()
	if f == nil {
		return 1, 1
	}

	maxChildDepth := 0
	leaves := 0
	for _, arg := range f.Args {
		childDepth, childLeaves := planExprDepthAndLeaves(arg)
		maxChildDepth = max(maxChildDepth, childDepth)
		leaves += childLeaves
	}
	return maxChildDepth + 1, leaves
}

func TestBindSerialFunctionMapsExprListItems(t *testing.T) {
	ctx := context.Background()

	for _, name := range []string{function.SerialFunctionName, function.SerialFullFunctionName} {
		t.Run(name, func(t *testing.T) {
			arg := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_List{
					List: &plan.ExprList{
						List: []*plan.Expr{
							MakePlan2Int64ConstExprWithType(1),
							MakePlan2Int64ConstExprWithType(2),
						},
					},
				},
			}

			result, err := BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{arg})
			require.NoError(t, err)
			require.Same(t, arg, result)
			require.Equal(t, int32(types.T_varchar), result.Typ.Id)

			list := result.GetList()
			require.NotNil(t, list)
			require.Len(t, list.List, 2)
			for i, item := range list.List {
				f := item.GetF()
				require.NotNil(t, f)
				require.Equal(t, name, f.Func.GetObjName())
				require.Len(t, f.Args, 1)
				require.Equal(t, int64(i+1), f.Args[0].GetLit().GetI64Val())
			}
		})
	}
}

func TestBindScoreBinaryHexnumKeepsBinarySemanticsExceptNumericCast(t *testing.T) {
	binder := &baseBinder{sysCtx: context.Background()}
	hex := tree.NewNumVal("0x3132", "0x3132", false, tree.P_ScoreBinaryHexnum)

	rawExpr, err := binder.bindNumVal(hex, plan.Type{})
	require.NoError(t, err)
	require.Equal(t, "12", rawExpr.GetLit().GetSval())
	require.Equal(t, int32(types.T_varbinary), rawExpr.Typ.Id)
	require.False(t, rawExpr.GetLit().GetIsBin())
	require.Equal(t, plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
		rawExpr.GetLit().GetLiteralForm())

	testCases := []struct {
		name  string
		typ   plan.Type
		isBin bool
	}{
		{name: "integer numeric cast parses text", typ: plan.Type{Id: int32(types.T_uint64)}, isBin: false},
		{name: "decimal numeric cast parses text", typ: plan.Type{Id: int32(types.T_decimal128)}, isBin: false},
		{name: "float numeric cast parses text", typ: plan.Type{Id: int32(types.T_float64)}, isBin: false},
		{name: "binary cast keeps binary string type", typ: plan.Type{Id: int32(types.T_binary)}, isBin: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			castExpr, err := binder.bindNumVal(hex, tc.typ)
			require.NoError(t, err)
			castFunc := castExpr.GetF()
			require.NotNil(t, castFunc)
			require.Len(t, castFunc.Args, 2)
			require.Equal(t, "12", castFunc.Args[0].GetLit().GetSval())
			require.Equal(t, tc.isBin, castFunc.Args[0].GetLit().GetIsBin())
		})
	}

	target := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_T{
			T: &plan.TargetType{},
		},
	}
	explicitCast, err := BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{rawExpr, target})
	require.NoError(t, err)
	explicitCastFunc := explicitCast.GetF()
	require.NotNil(t, explicitCastFunc)
	require.Equal(t, int32(types.T_varbinary), explicitCastFunc.Args[0].Typ.Id)
	require.False(t, explicitCastFunc.Args[0].GetLit().GetIsBin())

	plainHex := tree.NewNumVal("0x3132", "0x3132", false, tree.P_hexnum)
	plainHexExpr, err := binder.bindNumVal(plainHex, plan.Type{})
	require.NoError(t, err)
	require.True(t, plainHexExpr.GetLit().GetIsBin())
	require.Equal(t, plan.StringLiteralForm_STRING_LITERAL_HEX,
		plainHexExpr.GetLit().GetLiteralForm())
	bit := tree.NewNumVal("0b1", "0b1", false, tree.P_bit)
	bitExpr, err := binder.bindNumVal(bit, plan.Type{})
	require.NoError(t, err)
	require.Equal(t, plan.StringLiteralForm_STRING_LITERAL_BIT,
		bitExpr.GetLit().GetLiteralForm())

	bitOrExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "|", []*plan.Expr{rawExpr, plainHexExpr})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_varbinary), bitOrExpr.Typ.Id)

	bitCountExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "bit_count", []*plan.Expr{rawExpr})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_uint64), bitCountExpr.Typ.Id)
	require.Equal(t, int32(types.T_varbinary), bitCountExpr.GetF().Args[0].Typ.Id)
}

func TestBindScoreBinaryStringUsesBinaryStringSemantics(t *testing.T) {
	binder := &baseBinder{sysCtx: context.Background()}
	binStr := tree.NewNumVal("1", "1", false, tree.P_ScoreBinary)

	rawExpr, err := binder.bindNumVal(binStr, plan.Type{})
	require.NoError(t, err)
	require.Equal(t, "1", rawExpr.GetLit().GetSval())
	require.Equal(t, int32(types.T_varbinary), rawExpr.Typ.Id)
	require.False(t, rawExpr.GetLit().GetIsBin())
	require.Equal(t, plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
		rawExpr.GetLit().GetLiteralForm())

	castExpr, err := binder.bindNumVal(binStr, plan.Type{Id: int32(types.T_uint64)})
	require.NoError(t, err)
	castFunc := castExpr.GetF()
	require.NotNil(t, castFunc)
	require.Len(t, castFunc.Args, 2)
	require.Equal(t, "1", castFunc.Args[0].GetLit().GetSval())
	require.Equal(t, int32(types.T_varbinary), castFunc.Args[0].Typ.Id)
	require.False(t, castFunc.Args[0].GetLit().GetIsBin())
}

func TestBinaryLiteralComparisonKeepsVarbinaryColumnUncast(t *testing.T) {
	testCases := []struct {
		name   string
		filter string
	}{
		{name: "column on left", filter: "a = binary x'41'"},
		{name: "column on right", filter: "binary x'41' = a"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			mock.ctxt.tables["bind_select"].Cols[0].Typ = plan.Type{
				Id:      int32(types.T_varbinary),
				Width:   8,
				Charset: uint32(types.CharsetBinary),
			}

			p, err := runOneStmt(mock, t,
				"select a from select_test.bind_select where "+tc.filter)
			require.NoError(t, err)

			var filter *plan.Expr
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.Name == "bind_select" {
					require.Len(t, node.FilterList, 1)
					filter = node.FilterList[0]
					break
				}
			}
			require.NotNil(t, filter)
			eq := filter.GetF()
			require.NotNil(t, eq)
			require.Equal(t, "=", eq.Func.ObjName)
			require.Len(t, eq.Args, 2)
			require.NotNil(t, eq.Args[0].GetCol(),
				"the indexed VARBINARY column must not be wrapped in a cast")
			require.Equal(t, int32(types.T_varbinary), eq.Args[0].Typ.Id)
			require.Equal(t, int32(8), eq.Args[0].Typ.Width)
			require.Equal(t, uint32(types.CharsetBinary), eq.Args[0].Typ.Charset)
			require.Equal(t, int32(types.T_varbinary), eq.Args[1].Typ.Id)
		})
	}
}

func TestMinMaxSerialExpressionsKeepBinaryCollation(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t,
		"select min(serial(a, b)), max(serial(a, b)), "+
			"min(serial_full(a, b)), max(serial_full(a, b)) "+
			"from select_test.bind_select")
	require.NoError(t, err)

	var aggregates []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggregates = node.AggList
			break
		}
	}
	require.Len(t, aggregates, 4)
	for _, aggregate := range aggregates {
		fn := aggregate.GetF()
		require.NotNil(t, fn)
		require.Contains(t, []string{"min", "max"}, fn.Func.ObjName)
		require.Equal(t, uint32(types.CharsetBinary), aggregate.Typ.Charset)
		require.Len(t, fn.Args, 1)
		require.Equal(t, uint32(types.CharsetBinary), fn.Args[0].Typ.Charset)
	}
}

func TestMinMaxConcatExpressionsKeepBinaryCollation(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	mock.ctxt.tables["bind_select"].Cols[2].Typ = plan.Type{
		Id:      int32(types.T_varchar),
		Width:   10,
		Charset: uint32(types.CharsetUTF8MB4Bin),
	}

	p, err := runOneStmt(mock, t,
		"select min(concat(c, c)), max(concat_ws('-', c, c)) "+
			"from select_test.bind_select")
	require.NoError(t, err)

	var aggregates []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggregates = node.AggList
			break
		}
	}
	require.Len(t, aggregates, 2)
	for _, aggregate := range aggregates {
		aggregateFunction := aggregate.GetF()
		require.NotNil(t, aggregateFunction)
		require.Equal(t, uint32(types.CharsetUTF8MB4Bin), aggregate.Typ.Charset)
		require.Len(t, aggregateFunction.Args, 1)
		concat := aggregateFunction.Args[0]
		concatFunction := concat.GetF()
		require.NotNil(t, concatFunction)
		require.NotNil(t, concatFunction.Func)
		require.Contains(t, []string{"concat", "concat_ws"}, concatFunction.Func.ObjName)
		require.Equal(t, uint32(types.CharsetUTF8MB4Bin), concat.Typ.Charset)
	}
}

func TestMinMaxCastTextUsesExplicitGeneralCICollation(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t,
		"select min(cast(c as char)), max(cast(c as varchar(20))), "+
			"min(cast(c as text)) from select_test.bind_select")
	require.NoError(t, err)

	var aggregates []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggregates = node.AggList
			break
		}
	}
	require.Len(t, aggregates, 3)
	for _, aggregate := range aggregates {
		aggregateFunction := aggregate.GetF()
		require.NotNil(t, aggregateFunction)
		require.Equal(t, uint32(types.CharsetUTF8), aggregate.Typ.Charset)
		require.Len(t, aggregateFunction.Args, 1)
		cast := aggregateFunction.Args[0]
		require.NotNil(t, cast.GetF())
		require.Equal(t, uint32(types.CharsetUTF8), cast.Typ.Charset)
	}
}

func TestMinMaxDerivedStringExpressionsKeepCollation(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	mock.ctxt.tables["bind_select"].Cols[2].Typ = plan.Type{
		Id:      int32(types.T_varchar),
		Width:   10,
		Charset: uint32(types.CharsetUTF8MB4Bin),
	}

	p, err := runOneStmt(mock, t,
		"select min(convert(c using binary)), max(convert(c using utf8mb4)), "+
			"min(substring(c, 1)), max(left(c, 1)), min(right(c, 1)), "+
			"max(replace(c, 'x', 'y')), min(trim(c)), max(ltrim(c)), min(rtrim(c)) "+
			"from select_test.bind_select")
	require.NoError(t, err)

	var aggregates []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggregates = node.AggList
			break
		}
	}
	require.Len(t, aggregates, 9)
	expectedCharsets := []uint32{
		uint32(types.CharsetBinary),
		uint32(types.CharsetUTF8),
		uint32(types.CharsetUTF8MB4Bin),
		uint32(types.CharsetUTF8MB4Bin),
		uint32(types.CharsetUTF8MB4Bin),
		uint32(types.CharsetUTF8MB4Bin),
		uint32(types.CharsetUTF8MB4Bin),
		uint32(types.CharsetUTF8MB4Bin),
		uint32(types.CharsetUTF8MB4Bin),
	}
	for i, aggregate := range aggregates {
		aggregateFunction := aggregate.GetF()
		require.NotNil(t, aggregateFunction)
		require.Len(t, aggregateFunction.Args, 1)
		argumentFunction := aggregateFunction.Args[0].GetF()
		require.NotNil(t, argumentFunction)
		require.NotNil(t, argumentFunction.Func)
		require.Equalf(t, expectedCharsets[i], aggregateFunction.Args[0].Typ.Charset,
			"aggregate %d argument function %s", i, argumentFunction.Func.ObjName)
		require.Equalf(t, expectedCharsets[i], aggregate.Typ.Charset,
			"aggregate %d result", i)
	}
}

func TestMinMaxConditionalStringExpressionsKeepCollation(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	mock.ctxt.tables["bind_select"].Cols[1].Typ = plan.Type{
		Id:      int32(types.T_varchar),
		Width:   80,
		Charset: uint32(types.CharsetUTF8MB4Bin),
	}
	mock.ctxt.tables["bind_select"].Cols[2].Typ = plan.Type{
		Id:      int32(types.T_varchar),
		Width:   10,
		Charset: uint32(types.CharsetUTF8MB4Bin),
	}

	p, err := runOneStmt(mock, t,
		"select min(case when a > 0 then c else c end), min(coalesce(c, c)), min(if(a > 0, c, c)), "+
			"max(case when a > 0 then c else b end), max(coalesce(c, b)), max(if(a > 0, c, b)) "+
			"from select_test.bind_select")
	require.NoError(t, err)

	var aggregates []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggregates = node.AggList
			break
		}
	}
	require.Len(t, aggregates, 6)
	for i, aggregate := range aggregates {
		aggregateFunction := aggregate.GetF()
		require.NotNil(t, aggregateFunction)
		require.Equal(t, uint32(types.CharsetUTF8MB4Bin), aggregate.Typ.Charset)
		require.Len(t, aggregateFunction.Args, 1)
		conditional := aggregateFunction.Args[0]
		require.NotNil(t, conditional.GetF())
		require.Contains(t, []string{"case", "coalesce", "if"}, conditional.GetF().Func.ObjName)
		require.Equal(t, uint32(types.CharsetUTF8MB4Bin), conditional.Typ.Charset)
		if i < 3 {
			require.Equal(t, int32(10), conditional.Typ.Width)
		} else {
			require.Equal(t, int32(80), conditional.Typ.Width)
		}
	}
}

func TestMinMaxParseJSONLStringUsesExplicitGeneralCICollation(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t,
		"select min(col0), max(col0) from parse_jsonl_data($$[\"a\"]\n[\"B\"]$$, 's') t")
	require.NoError(t, err)

	var aggregates []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_AGG {
			aggregates = node.AggList
			break
		}
	}
	require.Len(t, aggregates, 2)
	for _, aggregate := range aggregates {
		aggregateFunction := aggregate.GetF()
		require.NotNil(t, aggregateFunction)
		require.Len(t, aggregateFunction.Args, 1)
		require.Equal(t, uint32(types.CharsetUTF8), aggregateFunction.Args[0].Typ.Charset)
		require.Equal(t, uint32(types.CharsetUTF8), aggregate.Typ.Charset)
	}
}

func TestMinMaxGeneratedTableFunctionStringsUseExplicitGeneralCICollation(t *testing.T) {
	tests := []struct {
		name     string
		query    string
		aggCount int
	}{
		{
			name:     "unnest key and path",
			query:    "select min(`key`), max(path) from unnest('{\"a\":1,\"B\":2}') u",
			aggCount: 2,
		},
		{
			name:     "current account names",
			query:    "select min(account_name), max(user_name), min(role_name) from current_account() a",
			aggCount: 3,
		},
		{
			name:     "stage list file",
			query:    "select min(file), max(file) from stage_list('stage://s/') s",
			aggCount: 2,
		},
		{
			name:     "desc file name",
			query:    "select min(file), max(file) from desc_file('stage://s/') d where not is_dir and size > 0",
			aggCount: 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, test.query)
			require.NoError(t, err)

			var aggregates []*plan.Expr
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == plan.Node_AGG {
					aggregates = node.AggList
					break
				}
			}
			require.Len(t, aggregates, test.aggCount)
			for _, aggregate := range aggregates {
				fn := aggregate.GetF()
				require.NotNil(t, fn)
				require.Len(t, fn.Args, 1)
				require.Equal(t, uint32(types.CharsetUTF8), fn.Args[0].Typ.Charset)
				require.Equal(t, uint32(types.CharsetUTF8), aggregate.Typ.Charset)
			}
		})
	}
}

func TestMinOverUnionTreatsPureNullAsCollationNeutral(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	mock.ctxt.tables["bind_select"].Cols[2].Typ = plan.Type{
		Id:      int32(types.T_varchar),
		Width:   1,
		Charset: uint32(types.CharsetUTF8),
	}

	tests := []struct {
		name        string
		query       string
		wantCharset uint32
	}{
		{
			name:        "trailing pure null",
			query:       "select min(x) from (select c as x from select_test.bind_select union all select null as x) s",
			wantCharset: uint32(types.CharsetUTF8),
		},
		{
			name:        "leading pure null",
			query:       "select min(x) from (select null as x union all select c as x from select_test.bind_select) s",
			wantCharset: uint32(types.CharsetUTF8),
		},
		{
			name:        "pure null through derived table",
			query:       "select min(x) from (select c as x from select_test.bind_select union all select x from (select null as x) n) s",
			wantCharset: uint32(types.CharsetUTF8),
		},
		{
			name:        "pure null through cte",
			query:       "with n as (select null as x) select min(x) from (select c as x from select_test.bind_select union all select x from n) s",
			wantCharset: uint32(types.CharsetUTF8),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p, err := runOneStmt(mock, t, test.query)
			require.NoError(t, err)

			var minExpr *plan.Expr
			for _, node := range p.GetQuery().Nodes {
				for _, aggregate := range node.AggList {
					if aggregate.GetF().GetFunc().GetObjName() == "min" {
						minExpr = aggregate
					}
				}
			}
			require.NotNil(t, minExpr)
			require.Equal(t, test.wantCharset, minExpr.Typ.Charset)
			require.Len(t, minExpr.GetF().Args, 1)
			require.Equal(t, test.wantCharset, minExpr.GetF().Args[0].Typ.Charset)
			require.Equal(t, int32(1), minExpr.GetF().Args[0].Typ.Width)
		})
	}

	p, err := runOneStmt(mock, t,
		"select min(x) from (select null as x union all select null as x) s")
	require.NoError(t, err)
	for _, node := range p.GetQuery().Nodes {
		for _, aggregate := range node.AggList {
			if aggregate.GetF().GetFunc().GetObjName() == "min" {
				require.Equal(t, uint32(types.CharsetLegacy), aggregate.Typ.Charset)
				return
			}
		}
	}
	t.Fatal("min aggregate not found")
}

func TestMinOverGroupConcatPreservesTextShapedBinaryCollation(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	mock.ctxt.tables["bind_select"].Cols[2].Typ = plan.Type{
		Id:      int32(types.T_varchar),
		Width:   10,
		Charset: uint32(types.CharsetUTF8MB4Bin),
	}

	p, err := runOneStmt(mock, t,
		"select min(binary_gc), min(bin_gc) from ("+
			"select group_concat(convert(c using binary)) as binary_gc, group_concat(c) as bin_gc "+
			"from select_test.bind_select group by a) s")
	require.NoError(t, err)

	var groupConcatCharsets []uint32
	var minCharsets []uint32
	for _, node := range p.GetQuery().Nodes {
		for _, aggregate := range node.AggList {
			switch aggregate.GetF().GetFunc().GetObjName() {
			case "group_concat":
				groupConcatCharsets = append(groupConcatCharsets, aggregate.Typ.Charset)
			case "min":
				minCharsets = append(minCharsets, aggregate.Typ.Charset)
				require.Len(t, aggregate.GetF().Args, 1)
				require.Equal(t, aggregate.Typ.Charset, aggregate.GetF().Args[0].Typ.Charset)
			}
		}
	}
	require.ElementsMatch(t,
		[]uint32{uint32(types.CharsetBinary), uint32(types.CharsetUTF8MB4Bin)},
		groupConcatCharsets)
	require.ElementsMatch(t,
		[]uint32{uint32(types.CharsetBinary), uint32(types.CharsetUTF8MB4Bin)},
		minCharsets)
}

func TestConvertUsingCharsetAdmissionMatchesEvaluator(t *testing.T) {
	for _, charset := range []string{"utf32", "UTF32", "latin1", "ascii", "gbk"} {
		for _, prefix := range []string{"", "create view select_test.c01_convert_view as "} {
			sql := prefix + "select convert(c using " + charset + ") as c from select_test.bind_select"
			t.Run(sql, func(t *testing.T) {
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, false, nil)
				require.ErrorContains(t, err, "for CONVERT USING")
				if charset == "latin1" {
					require.ErrorContains(t, err, "unsupported character set 'latin1' for CONVERT USING")
				} else {
					require.ErrorContains(t, err, "unsupported character set")
				}
				require.Nil(t, p, "unsupported conversion must not publish a SELECT or durable view plan")
			})
		}
	}
	for _, charset := range []string{"utf8", "utf8mb3", "utf8mb4", "binary"} {
		for _, prefix := range []string{"", "create view select_test.c01_convert_view as "} {
			sql := prefix + "select convert(c using " + charset + ") as c from select_test.bind_select"
			t.Run(sql, func(t *testing.T) {
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, false, nil)
				require.NoError(t, err)
				require.NotNil(t, p)
			})
		}
	}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table c01_utf32_ddl(c varchar(1)) default charset=utf32", 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(NewMockCompilerContext(false, newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	require.Equal(t, uint32(types.CharsetUTF8), p.GetDdl().GetCreateTable().GetTableDef().DefaultCharset)
}

func TestBindSerialFunctionOverEmptyExprListDoesNotPanic(t *testing.T) {
	ctx := context.Background()

	for _, name := range []string{function.SerialFunctionName, function.SerialFullFunctionName} {
		t.Run(name, func(t *testing.T) {
			arg := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_List{
					List: &plan.ExprList{},
				},
			}

			result, err := BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{arg})
			require.NoError(t, err)
			require.Same(t, arg, result)
			require.NotNil(t, result.GetList())
			require.Empty(t, result.GetList().List)
		})
	}
}

func TestBindUnaryMinusUint64MinInt64Boundary(t *testing.T) {
	testBindUnaryMinusMinInt64Boundary(t)
}

func testBindUnaryMinusMinInt64Boundary(t *testing.T) {
	t.Helper()
	builder, bindCtx := genBuilderAndCtx(t)
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name       string
		sql        string
		checkValue func(t *testing.T, expr *plan.Expr)
	}{
		{
			name: "min int64 boundary",
			sql:  "-9223372036854775808",
			checkValue: func(t *testing.T, expr *plan.Expr) {
				require.Equal(t, int32(types.T_int64), expr.Typ.Id)
				require.Equal(t, int64(math.MinInt64), expr.GetLit().GetI64Val())
			},
		},
		{
			name: "below min int64 keeps decimal",
			sql:  "-9223372036854775809",
			checkValue: func(t *testing.T, expr *plan.Expr) {
				require.Equal(t, int32(types.T_decimal128), expr.Typ.Id)
				require.NotNil(t, expr.GetLit().GetDecimal128Val())
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select "+tc.sql+" from bind_select", 1)
			require.NoError(t, err)

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			unaryExpr, ok := selectClause.Exprs[0].Expr.(*tree.UnaryExpr)
			require.True(t, ok)

			expr, err := whereBinder.bindUnaryExpr(unaryExpr, 0, false)
			require.NoError(t, err)
			require.NotNil(t, expr.GetLit())
			tc.checkValue(t, expr)
		})
	}
}

// TestBindFuncExprImplByPlanExpr_JsonValid tests that json_valid binds
// correctly with string and json inputs.
func TestBindFuncExprImplByPlanExpr_JsonValid(t *testing.T) {
	ctx := context.Background()

	t.Run("json_valid with varchar literal", func(t *testing.T) {
		arg := makePlan2StringConstExprWithType(`{"a":1}`)
		result, err := BindFuncExprImplByPlanExpr(ctx, "json_valid", []*plan.Expr{arg})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f, "should be a function expression")
		require.Equal(t, "json_valid", f.Func.GetObjName())
		require.Equal(t, 1, len(f.Args))
		require.Equal(t, int32(types.T_bool), result.Typ.Id, "return type should be bool")
	})

	t.Run("json_valid with json column ref", func(t *testing.T) {
		arg := &plan.Expr{
			Typ: plan.Type{
				Id:          int32(types.T_json),
				NotNullable: true,
			},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{ColPos: 0, Name: "a"},
			},
		}
		result, err := BindFuncExprImplByPlanExpr(ctx, "json_valid", []*plan.Expr{arg})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f)
		require.Equal(t, int32(types.T_bool), result.Typ.Id)
	})
}

func TestBindMemberOfOperator(t *testing.T) {
	stmt, err := parsers.ParseOne(
		context.Background(), dialect.MYSQL, "select 1 member of ('[1]')", 1)
	require.NoError(t, err)
	defer stmt.Free()

	selectStmt := stmt.(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	binder := NewDefaultBinder(context.Background(), nil, nil, plan.Type{}, nil)
	bound, err := binder.BindExpr(selectClause.Exprs[0].Expr, 0, false)
	require.NoError(t, err)
	require.NotNil(t, bound.GetF())
	require.Equal(t, "member of", bound.GetF().Func.GetObjName())
	require.Equal(t, int32(types.T_int64), bound.Typ.Id)
}

func TestBindFuncExprImplByPlanExpr_DatetimeTimestampComparisonRemainsCrossTyped(t *testing.T) {
	datetimeColumn := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{ColPos: 0, Name: "request_at"},
		},
	}
	timestampValue, err := BindFuncExprImplByPlanExpr(context.Background(), "now", nil)
	require.NoError(t, err)

	comparison, err := BindFuncExprImplByPlanExpr(context.Background(), ">", []*plan.Expr{
		datetimeColumn,
		timestampValue,
	})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_bool), comparison.Typ.Id)
	require.Len(t, comparison.GetF().Args, 2)
	require.NotNil(t, comparison.GetF().Args[0].GetCol())
	require.Equal(t, int32(types.T_datetime), comparison.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(types.T_timestamp), comparison.GetF().Args[1].Typ.Id)
}

func TestBindFuncExprImplByPlanExpr_NonConstantTemporalComparisonUsesCommonKeyType(t *testing.T) {
	datetimeColumn := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "d"},
		},
	}
	timestampColumn := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_timestamp), Scale: 3},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: "t"},
		},
	}

	comparison, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{
		datetimeColumn,
		timestampColumn,
	})
	require.NoError(t, err)
	require.Len(t, comparison.GetF().Args, 2)
	cast := comparison.GetF().Args[0].GetF()
	require.NotNil(t, cast)
	require.Equal(t, "cast", cast.Func.ObjName)
	require.Equal(t, int32(types.T_timestamp), comparison.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(3), comparison.GetF().Args[0].Typ.Scale)
	require.NotNil(t, comparison.GetF().Args[1].GetCol())
	require.Equal(t, int32(types.T_timestamp), comparison.GetF().Args[1].Typ.Id)
}

func TestBuildPlan_DatetimeTimestampComparisonIsZonemappable(t *testing.T) {
	compilerCtx := NewMockCompilerContext(true, newPlanTestProcess(t))
	compilerCtx.dbs["system"] = true
	compilerCtx.objects["statement_info"] = &plan.ObjectRef{
		SchemaName: "system",
		ObjName:    "statement_info",
	}
	compilerCtx.tables["statement_info"] = &plan.TableDef{
		Name: "statement_info",
		Cols: []*plan.ColDef{{
			Name: "request_at",
			Typ:  plan.Type{Id: int32(types.T_datetime), Scale: 6},
		}},
	}

	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select request_at from system.statement_info where request_at > date_sub(now(), interval 1 hour)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	queryPlan, err := BuildPlan(compilerCtx, stmt, false, nil)
	require.NoError(t, err)

	var scan *plan.Node
	for _, node := range queryPlan.GetQuery().GetNodes() {
		if node.GetNodeType() == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "statement_info" {
			scan = node
			break
		}
	}
	require.NotNil(t, scan)
	require.Len(t, scan.FilterList, 1)
	filterArgs := scan.FilterList[0].GetF().GetArgs()
	require.Len(t, filterArgs, 2)
	require.NotNil(t, filterArgs[0].GetCol())
	require.Equal(t, int32(types.T_datetime), filterArgs[0].Typ.Id)
	require.Equal(t, int32(types.T_datetime), filterArgs[1].Typ.Id)
	require.True(t, ExprIsZonemappable(compilerCtx.GetContext(), scan.FilterList[0]))
}

func TestBindFuncExprImplByPlanExpr_JsonComparisonWithDynamicParam(t *testing.T) {
	ctx := context.Background()

	makeJsonExpr := func() *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_json)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{ColPos: 0, Name: "j"},
			},
		}
	}
	makeParamExpr := func(pos int32) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{
				P: &plan.ParamRef{Pos: pos},
			},
		}
	}

	t.Run("string literal remains rejected", func(t *testing.T) {
		_, err := BindFuncExprImplByPlanExpr(ctx, ">=", []*plan.Expr{makeJsonExpr(), makePlan2StringConstExprWithType("1")})
		require.Error(t, err)
	})

	t.Run("member of preserves the direct prepared parameter type", func(t *testing.T) {
		result, err := BindFuncExprImplByPlanExpr(ctx, "member of", []*plan.Expr{
			makeParamExpr(0), makePlan2StringConstExprWithType("[1]"),
		})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_int64), result.Typ.Id)
		require.Len(t, result.GetF().Args, 2)
		// MEMBER OF owns its scalar conversion. A generic JSON adapter here
		// would eagerly convert/reject an operand before NULL/domain checks.
		paramArg := result.GetF().Args[0]
		require.Equal(t, int32(types.T_text), paramArg.Typ.Id)
		require.NotNil(t, paramArg.GetP())
	})

	for _, operator := range []string{"=", "!="} {
		t.Run("mixed JSON boolean "+operator+" expansion retains protocol-visible types", func(t *testing.T) {
			result, err := bindMixedInListComparison(
				ctx, operator, makeJsonExpr(), makePlan2BoolConstExprWithType(true), true)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_json), result.GetF().Args[0].Typ.Id)
			require.Equal(t, int32(types.T_bool), result.GetF().Args[1].Typ.Id)

			required, err := plan.RequiresMORPCVersion36MixedJSONBooleanEquality(result)
			require.NoError(t, err)
			require.True(t, required)
		})
	}
}

func TestBindNameConstConstArgs(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "collated string literal",
			sql:  "select name_const('myname', _utf8mb4'Á' collate utf8mb4_unicode_ci)",
		},
		{
			name: "collated numeric literal",
			sql:  "select name_const('myname', 1 collate utf8mb4_unicode_ci)",
		},
		{
			name: "derived collated literal",
			sql:  "select sub.myname from (select name_const('myname', ('Á') collate utf8mb4_unicode_ci)) sub",
		},
		{
			name: "string name and int value",
			sql:  "select name_const('myname', 14)",
		},
		{
			name: "numeric name and negative value",
			sql:  "select name_const(123, -456)",
		},
		{
			name: "parenthesized literals",
			sql:  "select name_const(('myname'), (14))",
		},
		{
			name: "null value",
			sql:  "select name_const('myname', null)",
		},
		{
			name: "decimal value",
			sql:  "select name_const('myname', 12.34)",
		},
		{
			name: "negative decimal value",
			sql:  "select name_const('myname', -12.34)",
		},
		{
			name: "positive signed integer value",
			sql:  "select name_const('myname', +1)",
		},
		{
			name: "positive signed decimal value",
			sql:  "select name_const('myname', +12.34)",
		},
		{
			name: "string value with backslash",
			sql:  `select name_const('myname', 'a\\b')`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, bindNameConstSelect(t, tc.sql))
		})
	}
}

func TestBindNameConstInvalidArgs(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "collated name",
			sql:  "select name_const('myname' collate utf8mb4_unicode_ci, 'a')",
		},
		{
			name: "collated function value",
			sql:  "select name_const('myname', lower('A') collate utf8mb4_unicode_ci)",
		},
		{
			name: "collated explicit cast value",
			sql:  "select name_const('myname', cast('a' as char) collate utf8mb4_unicode_ci)",
		},
		{
			name: "collated column value",
			sql:  "select name_const('myname', a collate utf8mb4_unicode_ci) from t",
		},
		{
			name: "wrong arg count",
			sql:  "select name_const('myname')",
		},
		{
			name: "null name",
			sql:  "select name_const(null, 1)",
		},
		{
			name: "unary minus name",
			sql:  "select name_const(-123, -456)",
		},
		{
			name: "column name",
			sql:  "select name_const(a, 1) from t",
		},
		{
			name: "column value",
			sql:  "select name_const('myname', a) from t",
		},
		{
			name: "cast function value",
			sql:  "select name_const('myname', cast(14 as signed))",
		},
		{
			name: "decimal cast function value",
			sql:  "select name_const('myname', cast('12.34' as decimal(10,2)))",
		},
		{
			name: "cast hex name",
			sql:  "select name_const(cast(0x61 as varchar), 1)",
		},
		{
			name: "cast hex value",
			sql:  "select name_const('x', cast(0x31 as varchar))",
		},
		{
			name: "foldable function value",
			sql:  "select name_const('myname', abs(-1))",
		},
		{
			name: "non-foldable function value",
			sql:  "select name_const('myname', now())",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, bindNameConstSelect(t, tc.sql))
		})
	}
}

func TestBindNameConstNilProcReturnsError(t *testing.T) {
	args := []*plan.Expr{
		makePlan2StringConstExprWithType("myname"),
		makePlan2Int64ConstExprWithType(14),
	}

	require.NotPanics(t, func() {
		_, err := bindFuncExprAndConstFold(context.Background(), nil, "name_const", args)
		require.Error(t, err)
		require.Contains(t, err.Error(), "name_const")
	})
}

func TestGeneratedColBinderRejectsNameConstColumnValue(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, "select name_const('x', a)", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	funcExpr := selectClause.Exprs[0].Expr

	binder := NewGeneratedColBinder(
		context.Background(),
		[]string{"a"},
		[]plan.Type{{Id: int32(types.T_int64), Width: 64}},
	)
	_, err = binder.BindExpr(funcExpr, 0, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "NAME_CONST")
}

func TestGeneratedColBinderAcceptsNameConstUnaryPlusLiteral(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, "select name_const('x', +1)", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	funcExpr := selectClause.Exprs[0].Expr

	binder := NewGeneratedColBinder(context.Background(), nil, nil)
	_, err = binder.BindExpr(funcExpr, 0, false)
	require.NoError(t, err)
}

func bindNameConstSelect(t testing.TB, sql string) error {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	if err != nil {
		return err
	}
	_, err = BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmts[0], false, nil)
	return err
}

func TestBindFuncExprImplByAstExpr_IntervalDisambiguation(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx(t)
	whereBinder := NewWhereBinder(builder, bindCtx)

	t.Run("function style keeps interval builtin", func(t *testing.T) {
		args := []tree.Expr{
			tree.NewNumVal(int64(5), "5", false, tree.P_int64),
			tree.NewNumVal("day", "day", false, tree.P_char),
		}
		result, err := whereBinder.bindFuncExprImplByAstExpr("interval", args, 0)
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f, "interval(5, 'day') should bind to the interval builtin")
		require.Equal(t, "interval", f.Func.GetObjName())
		require.Len(t, f.Args, 2)
		require.NotEqual(t, int32(types.T_interval), result.Typ.Id)
	})

	t.Run("interval expression rewrites to interval list", func(t *testing.T) {
		args := []tree.Expr{
			tree.NewNumVal(int64(5), "5", false, tree.P_int64),
			tree.NewTimeUnitExpr("day"),
		}
		result, err := whereBinder.bindFuncExprImplByAstExpr("interval", args, 0)
		require.NoError(t, err)
		require.NotNil(t, result)

		require.Equal(t, int32(types.T_interval), result.Typ.Id)
		list := result.GetList()
		require.NotNil(t, list, "INTERVAL 5 DAY should bind as an interval expression list")
		require.Len(t, list.List, 2)
		require.Equal(t, "day", list.List[1].GetLit().GetSval())
	})
}

func TestNormalizeDecimalParamInArgsUsesFloatForMixedApproximateList(t *testing.T) {
	args := []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}},
		{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 0}},
			{Typ: plan.Type{Id: int32(types.T_float64)}},
		}}}},
	}
	require.NoError(t, normalizeDecimalParamInArgs(context.Background(), "in", args))
	require.Equal(t, int32(types.T_float64), args[0].Typ.Id)
	require.Equal(t, "cast", args[0].GetF().GetFunc().GetObjName())
}

func TestSQLUDFDiscardedPredicateOnlyCorrelatedArgument(t *testing.T) {
	for _, name := range []string{"f_constant_query", "f_keep_second"} {
		t.Run(name, func(t *testing.T) {
			args := "(select n2.n_nationkey from nation n2 where n2.n_nationkey > n.n_nationkey limit 0)"
			if name == "f_keep_second" {
				args += ", 1"
			}
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "select "+name+"("+args+") from nation n", 1)
			require.NoError(t, err)
			defer stmt.Free()
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
			_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
		})
	}
}

func TestSQLUDFForwardedRepeatedZeroScalarArgument(t *testing.T) {
	sql := "select f_forward((select (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1)) from nation n"
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
	_, err = NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	require.ErrorContains(t, err, "SQL UDF with a repeated correlated scalar LIMIT 0 argument")
}

func TestSQLUDFDiscardedZeroScalarKeepsTableDependency(t *testing.T) {
	for _, call := range []string{"f_discard(%s)", "f_constant_query(%s)", "f_keep_second(%s, 1)"} {
		t.Run(call, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
				"select "+strings.Replace(call, "%s", "(select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0)", 1)+" from nation n", 1)
			require.NoError(t, err)
			defer stmt.Free()
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
			query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			found := false
			for _, node := range query.Nodes {
				if node.GetObjRef().GetObjName() == "region" {
					require.True(t, IsValidationPrivilegeCarrier(node))
					found = true
				}
			}
			require.True(t, found)
		})
	}
}

func TestSQLUDFFoldedZeroScalarRetainsValidationSources(t *testing.T) {
	const wrapped = "f_identity(null + (select (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1))"
	build := func(t *testing.T, sql string) *plan.Plan {
		t.Helper()
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
		built, err := BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, err)
		return built
	}

	t.Run("view dependencies", func(t *testing.T) {
		built := build(t, "create view v as select "+wrapped+" as x")
		table := built.GetDdl().GetCreateView().GetTableDef()
		var data ViewData
		require.NoError(t, json.Unmarshal([]byte(table.GetViewSql().GetView()), &data))
		names := make([]string, len(data.Dependencies))
		for i, dep := range data.Dependencies {
			names[i] = dep.RelationName
		}
		require.ElementsMatch(t, []string{"customer", "region"}, names)
	})

	t.Run("unused window dependencies", func(t *testing.T) {
		query := build(t, "select n_nationkey from nation window unused_w as (order by "+wrapped+")").GetQuery()
		var privileges []string
		for _, node := range query.Nodes {
			if IsValidationPrivilegeCarrier(node) {
				privileges = append(privileges, node.GetObjRef().GetObjName())
			}
		}
		dependencies := make([]string, len(query.CatalogDependencies))
		for i, dep := range query.CatalogDependencies {
			dependencies[i] = dep.ObjName
		}
		require.ElementsMatch(t, []string{"customer", "region"}, privileges)
		require.ElementsMatch(t, []string{"nation", "customer", "region"}, dependencies)
		require.False(t, queryHasReachableTable(query, "customer"))
		require.False(t, queryHasReachableTable(query, "region"))
	})
}

func TestSQLUDFArgumentDemand(t *testing.T) {
	const arg = "(select r_regionkey from region)"
	for _, tc := range []struct {
		name, sql string
		demand    string
	}{
		{"expression", "select f_keep_second(" + arg + ", 1)", "direct"},
		{"query", "select f_constant_query(" + arg + ")", "direct"},
		{"nested", "select f_discard(f_identity(" + arg + "))", "direct"},
		{"exists", "select exists(select f_keep_second(" + arg + ", 1) from nation)", "discarded"},
		{"exists query", "select exists(select f_constant_query(" + arg + ") from nation)", "discarded"},
		{"exists referenced", "select exists(select f_identity(" + arg + ") from nation)", "discarded"},
		{"false arm", "select if(false, f_discard(" + arg + "), 42)", "conditional"},
		{"selected arm", "select if(true, f_discard(" + arg + "), 42)", "conditional"},
		{"iff false arm", "select iff(false, f_discard(" + arg + "), 42)", "conditional"},
		{"iff selected arm", "select iff(true, f_discard(" + arg + "), 42)", "conditional"},
		{"conditional omitted argument", "select f_discard(if(false, " + arg + ", 42))", "conditional"},
		{"iff omitted argument", "select f_discard(iff(true, " + arg + ", 42))", "conditional"},
		{"case omitted argument", "select f_discard(case when false then " + arg + " else 42 end)", "conditional"},
		{"demanded condition in omitted argument", "select f_discard(if(" + arg + " = 1, 42, 0))", "direct"},
		{"ifnull demanded source", "select f_discard(ifnull(" + arg + ", 42))", "direct"},
		{"ifnull conditional source", "select f_discard(ifnull(if(false, " + arg + ", 42), 0))", "conditional"},
		{"ifnull conditional fallback", "select f_discard(ifnull(42, " + arg + "))", "conditional"},
		{"later arm", "select case when true then 42 when false then 0 else f_discard(" + arg + ") end", "conditional"},
		{"exists predicate", "select exists(select 1 from nation where f_discard(" + arg + ") = 1)", "direct"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t))}
			q, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			require.True(t, hasExistsPrivilegeCarrier(q, "region"))
			if tc.demand == "conditional" {
				// The program remains available for selected rows. The SQL tests
				// distinguish selected and skipped invocations at execution.
				require.Len(t, q.GetCorrelation().GetPrograms(), 1)
				require.NoError(t, q.ValidateCorrelation())
			} else {
				require.Equal(t, tc.demand == "direct", queryHasReachableTable(q, "region"))
				require.Empty(t, q.GetCorrelation().GetPrograms())
			}
		})
	}
}

func TestSQLUDFGuardedLiteralPreparation(t *testing.T) {
	proc := newPlanTestProcess(t)
	for _, version := range []int64{defines.MORPCVersion134, defines.MORPCVersion135} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			databaseDefaultsProtocol(t, version)
			for _, tc := range []struct {
				sql     string
				guarded bool
			}{
				{"select bin(f_hex(4))", false},
				{"select bin(f_hex((select r_regionkey from region)))", true},
				{"select cast(f_keep_second(4, ?) as double)", false},
				{"select cast(f_keep_second((select r_regionkey from region), ?) as double)", true},
			} {
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
				require.NoError(t, err)
				ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, proc)}
				q, err := NewBaseOptimizer(ctx).Optimize(stmt, true, nil)
				stmt.Free()
				if tc.guarded && version == defines.MORPCVersion134 {
					require.ErrorContains(t, err, "protocol version 135")
					continue
				}
				require.NoError(t, err)
				features, err := plan.RequiredRemoteExpressionFeatures(q)
				require.NoError(t, err)
				require.Equal(t, tc.guarded, features.GuardedLiteralCase)
			}
		})
	}
}

func TestSQLUDFGuardedMakeTimePrecision(t *testing.T) {
	proc := newPlanTestProcess(t)
	databaseDefaultsProtocol(t, defines.MORPCVersion135)
	for _, sql := range []string{
		"select maketime(1, 1, f_hex(4))",
		"select maketime(1, 1, f_hex((select r_regionkey from region)))",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, proc)}
			q, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			projections := q.Nodes[q.Steps[q.MainOutputStep()]].ProjectList
			require.Len(t, projections, 1)
			require.Equal(t, int32(types.T_time), projections[0].Typ.Id)
			require.Zero(t, projections[0].Typ.Scale)
			require.Zero(t, projections[0].Typ.Width)
		})
	}
}
