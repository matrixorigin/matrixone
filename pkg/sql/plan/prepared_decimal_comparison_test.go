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

package plan

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func makePreparedDecimalComparisonColumn(typ types.Type) *planpb.Expr {
	return GetColExpr(makePlan2Type(&typ), 0, 0)
}

func makePreparedDecimalComparisonParam(pos int32) *planpb.Expr {
	return &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_text)},
		Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: pos}},
	}
}

func requirePreparedDecimalComparisonArgs(
	t *testing.T,
	expr *planpb.Expr,
	want types.Type,
	paramPos int,
) {
	t.Helper()
	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Len(t, fn.Args, 2)
	for _, arg := range fn.Args {
		require.Equal(t, int32(want.Oid), arg.Typ.Id)
		require.Equal(t, want.Width, arg.Typ.Width)
		require.Equal(t, want.Scale, arg.Typ.Scale)
	}

	cast := fn.Args[paramPos].GetF()
	require.NotNil(t, cast)
	require.Equal(t, "cast", cast.Func.GetObjName())
	require.Len(t, cast.Args, 2)
	require.NotNil(t, cast.Args[0].GetP())
}

func TestPreparedDecimalBinaryComparisonsDeriveParamType(t *testing.T) {
	ctx := context.Background()
	decimalTypes := []types.Type{
		types.New(types.T_decimal64, 18, 2),
		types.New(types.T_decimal128, 20, 4),
	}
	operators := []string{"=", "<=>", "<>", "<", "<=", ">", ">="}

	for _, decimalType := range decimalTypes {
		for _, operator := range operators {
			for _, paramLeft := range []bool{false, true} {
				name := fmt.Sprintf("%s/%s/param_left=%t", decimalType.Oid.String(), operator, paramLeft)
				t.Run(name, func(t *testing.T) {
					column := makePreparedDecimalComparisonColumn(decimalType)
					param := makePreparedDecimalComparisonParam(0)
					args := []*planpb.Expr{column, param}
					paramPos := 1
					if paramLeft {
						args = []*planpb.Expr{param, column}
						paramPos = 0
					}

					expr := mustBindFunction(t, ctx, operator, args)
					requirePreparedDecimalComparisonArgs(t, expr, decimalType, paramPos)
				})
			}
		}
	}
}

func TestDecimalStringLiteralComparisonsUseExactCoercion(t *testing.T) {
	ctx := context.Background()
	decimalTypes := []types.Type{
		types.New(types.T_decimal64, 18, 2),
		types.New(types.T_decimal128, 20, 4),
		types.New(types.T_decimal256, 40, 4),
	}
	operators := []string{"=", "<=>", "!=", "<>", "<", "<=", ">", ">="}

	for _, decimalType := range decimalTypes {
		value := "9007199254740992.0001"
		if decimalType.Oid == types.T_decimal64 {
			value = "9007199254740992.01"
		}
		for _, operator := range operators {
			for _, literalLeft := range []bool{false, true} {
				name := fmt.Sprintf("%s/%s/literal_left=%t", decimalType.Oid.String(), operator, literalLeft)
				t.Run(name, func(t *testing.T) {
					args := []*planpb.Expr{
						makePreparedDecimalComparisonColumn(decimalType),
						makePlan2StringConstExprWithType(value),
					}
					if literalLeft {
						args[0], args[1] = args[1], args[0]
					}

					expr := mustBindFunction(t, ctx, operator, args)
					require.NotNil(t, expr.GetF())
					for _, arg := range expr.GetF().Args {
						require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
						require.Equal(t, decimalType.Scale, arg.Typ.Scale)
					}
				})
			}
		}
	}
}

func TestFoldableDecimalStringComparisonUsesExactCoercion(t *testing.T) {
	ctx := newTestCompiler(t, true)
	decimalType := types.New(types.T_decimal128, 20, 4)
	makeConcat := func(parts ...string) *planpb.Expr {
		args := make([]*planpb.Expr, len(parts))
		for i, part := range parts {
			args[i] = makePlan2StringConstExprWithType(part)
		}
		expr := mustBindFunction(t, ctx.GetContext(), "concat", args)
		return expr
	}

	for _, stringLeft := range []bool{false, true} {
		t.Run(fmt.Sprintf("scalar/string_left=%t", stringLeft), func(t *testing.T) {
			decimal := makePreparedDecimalComparisonColumn(decimalType)
			constant := makeConcat("9007199254740992.", "0001")
			left, right := decimal, constant
			if stringLeft {
				left, right = constant, decimal
			}
			expr, err := bindFuncExprAndConstFold(
				ctx.GetContext(), ctx.GetProcess(), "=", []*planpb.Expr{left, right})
			require.NoError(t, err)
			for _, arg := range expr.GetF().Args {
				require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
			}
		})
	}

	t.Run("text between decimal columns", func(t *testing.T) {
		expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "between", []*Expr{
			makeConcat("9007199254740992.", "0001"),
			GetColExpr(makePlan2Type(&decimalType), 0, 0),
			GetColExpr(makePlan2Type(&decimalType), 0, 1),
		})
		require.NoError(t, err)
		for _, op := range []string{">=", "<="} {
			comparison := findPreparedDecimalComparisonFunction(expr, op)
			require.NotNil(t, comparison)
			for _, arg := range comparison.GetF().Args {
				require.Equal(t, decimalType.Oid, types.T(arg.Typ.Id))
			}
		}
	})

	for _, name := range []string{"in", "not_in"} {
		for _, stringLeft := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/string_left=%t", name, stringLeft), func(t *testing.T) {
				decimal := makePreparedDecimalComparisonColumn(decimalType)
				constant := makeConcat("9007199254740992.", "0001")
				left, right := decimal, constant
				if stringLeft {
					left, right = constant, decimal
				}
				expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), name, []*planpb.Expr{
					left,
					{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{right}}}},
				})
				require.NoError(t, err)
				operator := "="
				if name == "not_in" {
					operator = "!="
				}
				comparison := findPreparedDecimalComparisonFunction(expr, operator)
				require.NotNil(t, comparison)
				for _, arg := range comparison.GetF().Args {
					require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
				}
			})
		}
	}

	t.Run("runtime varchar", func(t *testing.T) {
		varcharColumn := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 1)
		concat := mustBindFunction(t, ctx.GetContext(), "concat", []*planpb.Expr{
			varcharColumn,
			makePlan2StringConstExprWithType(""),
		})
		expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "=", []*planpb.Expr{
			makePreparedDecimalComparisonColumn(decimalType),
			concat,
		})
		require.NoError(t, err)
		for _, arg := range expr.GetF().Args {
			require.Equal(t, int32(types.T_float64), arg.Typ.Id)
		}
	})

	t.Run("real-time function", func(t *testing.T) {
		realTime := mustBindFunction(t, ctx.GetContext(), "charset", []*planpb.Expr{
			makePlan2StringConstExprWithType("100"),
		})
		expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "=", []*planpb.Expr{
			makePreparedDecimalComparisonColumn(decimalType),
			realTime,
		})
		require.NoError(t, err)
		for _, arg := range expr.GetF().Args {
			require.Equal(t, int32(types.T_float64), arg.Typ.Id)
		}
	})

	t.Run("folded suffix preserves runtime lexeme", func(t *testing.T) {
		expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "=", []*planpb.Expr{
			makePreparedDecimalComparisonColumn(decimalType),
			makeConcat("1e2", "suffix"),
		})
		require.NoError(t, err)
		for _, arg := range expr.GetF().Args {
			require.Equal(t, int32(types.T_float64), arg.Typ.Id)
		}
		value, ok := decimalComparisonStringLiteral(expr)
		require.True(t, ok)
		require.Equal(t, "1e2suffix", value)
	})
}

func TestDecimalStringLiteralComparisonPreservesNaturalScale(t *testing.T) {
	ctx := context.Background()
	expr := mustBindFunction(t, ctx, "<", []*planpb.Expr{
		makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 4)),
		makePlan2StringConstExprWithType("1.23456"),
	})
	require.NotNil(t, expr.GetF())
	require.Len(t, expr.GetF().Args, 2)
	for _, arg := range expr.GetF().Args {
		require.Equal(t, int32(5), arg.Typ.Scale)
		require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
	}
}

func TestDecimalStringLiteralPromotesPeerToDecimal256(t *testing.T) {
	ctx := context.Background()
	value := "12345678.0000000000000000000000000000001"
	expr := mustBindFunction(t, ctx, "<", []*planpb.Expr{
		makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 38, 30)),
		makePlan2StringConstExprWithType(value),
	})
	require.NotNil(t, expr.GetF())
	for _, arg := range expr.GetF().Args {
		require.Equal(t, int32(types.T_decimal256), arg.Typ.Id, "type: %+v", arg.Typ)
		require.Equal(t, int32(31), arg.Typ.Scale)
	}
}

func TestDecimalStringBetweenUsesExactBounds(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name  string
		upper string
		want  types.Type
	}{
		{"preserve column", "9007199254740993", types.New(types.T_decimal128, 20, 0)},
		{"fractional upper bound", "9007199254740993.0000000000000000001", types.New(types.T_decimal128, 20, 0)},
		{"wider integer part", "100000000000000000000.1", types.New(types.T_decimal128, 22, 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			col := makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 0))
			expr := mustBindFunction(t, ctx, "between", []*planpb.Expr{
				col, makePlan2StringConstExprWithType("9007199254740992"), makePlan2StringConstExprWithType(test.upper),
			})
			fn := expr.GetF()
			require.Equal(t, "between", fn.GetFunc().GetObjName())
			for _, arg := range fn.Args {
				require.Equal(t, test.want.Oid, types.T(arg.Typ.Id))
				require.Equal(t, test.want.Scale, arg.Typ.Scale)
			}
			if test.want.Scale == 0 {
				require.NotNil(t, fn.Args[0].GetCol())
			}
		})
	}
}

func TestDecimalStringPredicatesKeepColumnScale(t *testing.T) {
	for _, name := range []string{"in", "not_in", "between"} {
		t.Run(name, func(t *testing.T) {
			col := makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 23, 4))
			lo := makePlan2StringConstExprWithType("-13.1250000000000001")
			hi := makePlan2StringConstExprWithType("15.12500000000000000000000000001")
			args := []*Expr{col, lo, hi}
			if name != "between" {
				items := []*Expr{lo, makePlan2StringConstExprWithType("444"), hi}
				args = []*Expr{col, {Expr: &planpb.Expr_List{List: &planpb.ExprList{List: items}}}}
			}
			fn := mustBindFunction(t, context.Background(), name, args).GetF()
			require.NotNil(t, fn)
			require.NotNil(t, fn.Args[0].GetCol())
			for _, arg := range fn.Args {
				require.Equal(t, col.Typ.Id, arg.Typ.Id)
				require.Equal(t, col.Typ.Scale, arg.Typ.Scale)
			}
		})
	}
}

func TestDecimalStringBetweenPreservesPreparedBounds(t *testing.T) {
	for _, pos := range []int{1, 2} {
		args := []*Expr{
			makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 0)),
			makePlan2StringConstExprWithType("41"),
			makePlan2StringConstExprWithType("42"),
		}
		args[pos] = makePreparedDecimalComparisonParam(0)
		expr := mustBindFunction(t, context.Background(), "between", args)
		require.Equal(t, "between", expr.GetF().GetFunc().GetObjName(), "parameter at %d", pos)
	}
}

func TestDecimalStringBetweenWithTypedParameter(t *testing.T) {
	ctx := context.Background()
	decimalType := types.New(types.T_decimal128, 20, 0)
	left, err := appendSyntaxExplicitCastBeforeExpr(ctx, makePreparedDecimalComparisonParam(0), makePlan2Type(&decimalType))
	require.NoError(t, err)
	expr := mustBindFunction(t, ctx, "between", []*Expr{
		left, makePlan2StringConstExprWithType("9007199254740993"), makePlan2StringConstExprWithType("9007199254740994"),
	})
	require.Equal(t, "between", expr.GetF().GetFunc().GetObjName())
	for _, arg := range expr.GetF().Args {
		require.Equal(t, int32(types.T_decimal128), arg.Typ.Id)
	}
}

func TestDecimalStringBetweenSharesVolatileOperand(t *testing.T) {
	p := mustPlanSQL(t, "select cast(nextval('decimal_range_seq') as decimal(20,0)) between '3' and '1'")
	expanded := findPlanFunctionExpr(p, "and")
	require.NotNil(t, expanded)
	lower, upper := requireBetweenExpansion(t, expanded)
	require.Equal(t, requireSingleNegativeAuxID(t, lower.GetF().Args[0]), requireSingleNegativeAuxID(t, upper.GetF().Args[0]))
}

func TestDecimalStringSingleInUsesExactCoercion(t *testing.T) {
	ctx := context.Background()
	decimalType := types.New(types.T_decimal128, 20, 4)
	for _, name := range []string{"in", "not_in"} {
		for _, literalLeft := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/literal_left=%t", name, literalLeft), func(t *testing.T) {
				decimal := makePreparedDecimalComparisonColumn(decimalType)
				literal := makePlan2StringConstExprWithType("9007199254740992.0001")
				left, right := decimal, literal
				if literalLeft {
					left, right = literal, decimal
				}
				expr := mustBindFunction(t, ctx, name, []*planpb.Expr{
					left,
					{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{right}}}},
				})
				operator := "="
				if name == "not_in" {
					operator = "!="
				}
				comparison := findPreparedDecimalComparisonFunction(expr, operator)
				require.NotNil(t, comparison)
				for _, arg := range comparison.GetF().Args {
					require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
				}
			})
		}
	}
}

func TestDecimalStringInNullabilityInViewAndCTAS(t *testing.T) {
	const projection = ` as select
		n_nationkey in ('1','2') as hit,
		n_nationkey not in ('1','2') as miss,
		n_nationkey in ('1','2',null) as unknown_hit,
		n_nationkey not in ('1',null,'2') as unknown_miss,
		n_regionkey in ('1','2') as nullable_hit,
		n_regionkey not in ('1','2') as nullable_miss
		from nation`
	for _, kind := range []string{"view", "table"} {
		t.Run(kind, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			for _, col := range ctx.tables["nation"].Cols {
				if col.Name != "n_nationkey" && col.Name != "n_regionkey" {
					continue
				}
				nullable := col.Name == "n_regionkey"
				col.Typ = planpb.Type{Id: int32(types.T_decimal128), Width: 20, NotNullable: !nullable}
				col.Default = &planpb.Default{NullAbility: nullable}
			}
			sql := "create " + kind + " decimal_flags" + projection
			stmt := mustParseStmt(t, t.Context(), sql)
			defer stmt.Free()
			ddl := mustBuildPlan(t, &rootSQLCompilerContext{MockCompilerContext: ctx, rootSQL: sql}, stmt).GetDdl()
			def := ddl.GetCreateView().GetTableDef()
			if kind == "table" {
				def = ddl.GetCreateTable().GetTableDef()
			}
			wantNullable := []bool{false, false, true, true, true, true}
			require.GreaterOrEqual(t, len(def.GetCols()), len(wantNullable))
			for i, want := range wantNullable {
				col := def.Cols[i]
				require.NotNil(t, col.Default, col.Name)
				require.Equal(t, want, col.Default.NullAbility, col.Name)
			}
		})
	}
}

func TestDecimalStringMultiInUsesOneExactType(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"in", "not_in"} {
		t.Run(name, func(t *testing.T) {
			list := []*Expr{
				makePlan2StringConstExprWithType("9007199254740992.0001"),
				makePlan2StringConstExprWithType("9007199254740992.9999"),
				makePlan2NullConstExprWithType(),
			}
			expr := mustBindFunction(t, ctx, name, []*Expr{
				makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 4)),
				{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: list}}},
			})
			fn := expr.GetF()
			require.Equal(t, name, fn.GetFunc().GetObjName())
			require.NotNil(t, fn.Args[0].GetCol())
			items := fn.Args[1].GetList().GetList()
			require.Len(t, items, len(list))
			for _, item := range items {
				require.Equal(t, int32(types.T_decimal128), item.Typ.Id)
				require.Equal(t, int32(4), item.Typ.Scale)
			}
		})
	}
}

func TestDecimalStringMultiInAtMaximumScale(t *testing.T) {
	ctx := context.Background()
	scale := types.T_decimal256.ToType().Width
	fraction := makePlan2StringConstExprWithType(fmt.Sprintf("1e-%d", scale))
	zero := makePlan2StringConstExprWithType("0")
	for _, test := range []struct {
		name  string
		a, b  *Expr
		exact bool
	}{
		{"zero first", zero, fraction, true},
		{"zero last", fraction, zero, true},
		{"zero at scale limit", fraction, makePlan2StringConstExprWithType("0e-76"), true},
		{"zero beyond scale limit", fraction, makePlan2StringConstExprWithType("0.0e-76"), true},
		{"nonzero beyond scale limit", fraction, makePlan2StringConstExprWithType("0.1e-76"), false},
		{"incomplete exponent", fraction, makePlan2StringConstExprWithType("0e-"), false},
		{"integer zero", fraction, makePlan2Int64ConstExprWithType(0), true},
		{"nonzero integral digit", fraction, makePlan2StringConstExprWithType("1"), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			left := makePreparedDecimalComparisonColumn(types.New(types.T_decimal256, scale, scale))
			set, err := exactDecimalSet(ctx, nil, "in", left, []*Expr{test.a, test.b})
			require.NoError(t, err)
			if !test.exact {
				require.Nil(t, set)
				return
			}
			require.Len(t, set, 3)
			for _, arg := range set {
				require.Equal(t, types.T_decimal256, types.T(arg.Typ.Id))
				require.Equal(t, scale, arg.Typ.Width)
				require.Equal(t, scale, arg.Typ.Scale)
			}
		})
	}
}

func TestDecimalStringMultiInRequiresExactList(t *testing.T) {
	ctx := context.Background()
	for _, peer := range []*Expr{
		makePlan2StringConstExprWithType("42suffix"),
		makePlan2VarBinaryConstExprWithType("42"),
		GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 1),
		makePlan2Float64ConstExprWithType(0.1),
		makePlan2StringConstExprWithType("1e-70"),
	} {
		list := []*Expr{makePlan2StringConstExprWithType("9007199254740993"), peer}
		expr := mustBindFunction(t, ctx, "in", []*Expr{
			makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 0)),
			{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: list}}},
		})
		comparison := findPreparedDecimalComparisonFunction(expr, "=")
		require.NotNil(t, comparison)
		require.Equal(t, int32(types.T_float64), comparison.GetF().Args[0].Typ.Id)
	}
}

func TestDecimalBinaryStringDomainsKeepRealCoercion(t *testing.T) {
	ctx := newTestCompiler(t, true)
	decimalType := types.New(types.T_decimal128, 20, 4)
	value := "9007199254740992.0001"

	binaryIntroducer := makePlan2StringConstExprWithType(value)
	binaryIntroducer.Typ.Charset = uint32(types.CharsetBinary)
	binaryIntroducer.GetLit().LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER

	rawBit := makePlan2StringConstExprWithType(value, true)
	rawBit.GetLit().LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_BIT

	binaryCharset := makePlan2StringConstExprWithType(value)
	binaryCharset.Typ.Charset = uint32(types.CharsetBinary)
	binaryCharset.GetLit().LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_NONE

	makeBinaryCast := func(oid types.T) *planpb.Expr {
		target := types.New(oid, int32(len(value)), 0)
		expr, err := appendExplicitCastBeforeExpr(
			ctx.GetContext(), makePlan2StringConstExprWithType(value), makePlan2Type(&target))
		require.NoError(t, err)
		return expr
	}

	controls := []struct {
		name string
		expr *planpb.Expr
	}{
		{name: "binary introducer", expr: binaryIntroducer},
		{name: "raw hex", expr: makePlan2StringConstExprWithType(value, true)},
		{name: "raw bit", expr: rawBit},
		{name: "binary charset", expr: binaryCharset},
		{name: "static varbinary literal", expr: makePlan2VarBinaryConstExprWithType(value)},
		{name: "cast as binary", expr: makeBinaryCast(types.T_binary)},
		{name: "cast as varbinary", expr: makeBinaryCast(types.T_varbinary)},
		{name: "cast as blob", expr: makeBinaryCast(types.T_blob)},
	}
	for _, tc := range controls {
		t.Run(tc.name, func(t *testing.T) {
			expr := mustBindFunction(t, ctx.GetContext(), "<=>", []*planpb.Expr{
				makePreparedDecimalComparisonColumn(decimalType),
				DeepCopyExpr(tc.expr),
			})
			for _, arg := range expr.GetF().Args {
				require.Equal(t, int32(types.T_float64), arg.Typ.Id)
			}
		})
	}

	t.Run("folded binary expression", func(t *testing.T) {
		concat := mustBindFunction(t, ctx.GetContext(), "concat", []*planpb.Expr{
			makePlan2StringConstExprWithType("9007199254740992."),
			makePlan2StringConstExprWithType("0001"),
		})
		target := types.New(types.T_varbinary, int32(len(value)), 0)
		binaryExpr, err := appendExplicitCastBeforeExpr(ctx.GetContext(), concat, makePlan2Type(&target))
		require.NoError(t, err)
		folded, err := ConstantFold(
			batch.EmptyForConstFoldBatch, DeepCopyExpr(binaryExpr), ctx.GetProcess(), false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.Equal(t, types.StringDomainBinary, types.StaticStringDomain(makeTypeByPlan2Expr(folded)))
		require.Equal(t, planpb.StringLiteralForm_STRING_LITERAL_NONE, folded.GetLit().LiteralForm)

		expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "<=>", []*planpb.Expr{
			makePreparedDecimalComparisonColumn(decimalType),
			binaryExpr,
		})
		require.NoError(t, err)
		for _, arg := range expr.GetF().Args {
			require.Equal(t, int32(types.T_float64), arg.Typ.Id)
		}
	})

	t.Run("text override on binary static type", func(t *testing.T) {
		textOverride := makePlan2VarBinaryConstExprWithType(value)
		textOverride.GetLit().LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_TEXT
		expr := mustBindFunction(t, ctx.GetContext(), "<=>", []*planpb.Expr{
			makePreparedDecimalComparisonColumn(decimalType),
			textOverride,
		})
		for _, arg := range expr.GetF().Args {
			require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
		}
	})
}

func TestDecimalStringComparisonUsesFinalTextCastValue(t *testing.T) {
	ctx := newTestCompiler(t, true)
	decimalType := types.New(types.T_decimal128, 20, 4)
	const finalValue = "9007199254740992.0001"
	const sourceValue = finalValue + "x"

	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		t.Run(oid.String(), func(t *testing.T) {
			target := types.New(oid, int32(len(finalValue)), 0)
			stringCast, err := appendExplicitCastBeforeExpr(
				ctx.GetContext(), makePlan2StringConstExprWithType(sourceValue), makePlan2Type(&target))
			require.NoError(t, err)

			unfolded := mustBindFunction(t, ctx.GetContext(), "<=>", []*planpb.Expr{
				makePreparedDecimalComparisonColumn(decimalType),
				DeepCopyExpr(stringCast),
			})
			for _, arg := range unfolded.GetF().Args {
				require.Equal(t, int32(types.T_float64), arg.Typ.Id)
			}

			folded, err := ConstantFold(
				batch.EmptyForConstFoldBatch, DeepCopyExpr(stringCast), ctx.GetProcess(), false, true)
			require.NoError(t, err)
			require.NotNil(t, folded.GetLit())
			require.Equal(t, finalValue, folded.GetLit().GetSval())
			require.Equal(t, types.StringDomainText, decimalStringEffectiveDomain(folded))

			expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "<=>", []*planpb.Expr{
				makePreparedDecimalComparisonColumn(decimalType),
				stringCast,
			})
			require.NoError(t, err)
			for _, arg := range expr.GetF().Args {
				require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
			}
			require.True(t, containsExplicitDecimalComparisonStringCast(expr))
		})
	}

	t.Run("remaining suffix", func(t *testing.T) {
		target := types.New(types.T_varchar, int32(len(finalValue)+1), 0)
		stringCast, err := appendExplicitCastBeforeExpr(
			ctx.GetContext(), makePlan2StringConstExprWithType(finalValue+"xy"), makePlan2Type(&target))
		require.NoError(t, err)
		expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "<=>", []*planpb.Expr{
			makePreparedDecimalComparisonColumn(decimalType),
			stringCast,
		})
		require.NoError(t, err)
		for _, arg := range expr.GetF().Args {
			require.Equal(t, int32(types.T_float64), arg.Typ.Id)
		}
		value, ok := decimalComparisonStringLiteral(expr)
		require.True(t, ok)
		require.Equal(t, finalValue+"x", value)
	})
}

func containsExplicitDecimalComparisonStringCast(expr *planpb.Expr) bool {
	if expr == nil || expr.GetF() == nil {
		return false
	}
	if isExplicitPreparedCast(expr) && types.T(expr.Typ.Id).IsMySQLString() {
		return true
	}
	for _, arg := range expr.GetF().Args {
		if containsExplicitDecimalComparisonStringCast(arg) {
			return true
		}
	}
	return false
}

func TestDecimalStringLiteralCastUsesExactCoercion(t *testing.T) {
	ctx := newTestCompiler(t, true)
	target := types.T_varchar.ToType()
	target.Width = 21
	stringCast, err := appendExplicitCastBeforeExpr(
		ctx.GetContext(),
		makePlan2StringConstExprWithType("9007199254740992.0001"),
		makePlan2Type(&target),
	)
	require.NoError(t, err)

	expr, err := bindFuncExprAndConstFold(ctx.GetContext(), ctx.GetProcess(), "<=>", []*planpb.Expr{
		makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 4)),
		stringCast,
	})
	require.NoError(t, err)
	for _, arg := range expr.GetF().Args {
		require.True(t, types.T(arg.Typ.Id).IsDecimal(), "type: %+v", arg.Typ)
	}
	require.True(t, containsDecimalComparisonStringCast(expr))
	require.True(t, containsExplicitDecimalComparisonStringCast(expr))
}

func containsDecimalComparisonStringCast(expr *planpb.Expr) bool {
	if expr == nil || expr.GetF() == nil {
		return false
	}
	if expr.GetF().Func.GetObjName() == "cast" && types.T(expr.Typ.Id).IsMySQLString() {
		return true
	}
	for _, arg := range expr.GetF().Args {
		if containsDecimalComparisonStringCast(arg) {
			return true
		}
	}
	return false
}

func TestDecimalStringPrefixKeepsOriginalCoercion(t *testing.T) {
	ctx := context.Background()
	for _, value := range []string{"1e2suffix", "0x10", "0x10foo", "\u00a01\u00a0"} {
		t.Run(value, func(t *testing.T) {
			expr := mustBindFunction(t, ctx, "=", []*planpb.Expr{
				makePreparedDecimalComparisonColumn(types.New(types.T_decimal128, 20, 4)),
				makePlan2StringConstExprWithType(value),
			})
			for _, arg := range expr.GetF().Args {
				require.Equal(t, int32(types.T_float64), arg.Typ.Id)
			}
			actual, ok := decimalComparisonStringLiteral(expr)
			require.True(t, ok)
			require.Equal(t, value, actual)
		})
	}
}

func decimalComparisonStringLiteral(expr *planpb.Expr) (string, bool) {
	if expr == nil {
		return "", false
	}
	if literal := expr.GetLit(); literal != nil {
		value, ok := literal.Value.(*planpb.Literal_Sval)
		if ok {
			return value.Sval, true
		}
	}
	if expr.GetF() != nil {
		for _, arg := range expr.GetF().Args {
			if value, ok := decimalComparisonStringLiteral(arg); ok {
				return value, true
			}
		}
	}
	return "", false
}

func TestExactDecimalStringDomain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		oid   types.T
		width int32
		scale int32
	}{
		{name: "zero", value: "-0.00e+4", oid: types.T_decimal64, width: 0, scale: 0},
		{name: "scientific", value: "1e2", oid: types.T_decimal64, width: 3, scale: 0},
		{name: "leading and trailing zeros", value: "0001.20", oid: types.T_decimal64, width: 2, scale: 1},
		{name: "decimal128", value: strings.Repeat("9", 38), oid: types.T_decimal128, width: 38, scale: 0},
		{
			name:  "decimal256",
			value: "12345678.0000000000000000000000000000001",
			oid:   types.T_decimal256,
			width: 39,
			scale: 31,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain, _, exact := decimalTextDomain(tc.value)
			require.True(t, exact)
			require.Equal(t, int32(tc.oid), domain.Id)
			require.Equal(t, tc.width, domain.Width)
			require.Equal(t, tc.scale, domain.Scale)
		})
	}
}

func TestDecimalStringLiteralOutOfExactDomainKeepsRealCoercion(t *testing.T) {
	ctx := context.Background()
	decimalType := types.New(types.T_decimal128, 20, 4)
	for _, value := range []string{
		"1e10000",
		"1e-10000",
		"0." + strings.Repeat("0", 79) + "1",
	} {
		t.Run(value, func(t *testing.T) {
			expr := mustBindFunction(t, ctx, "=", []*planpb.Expr{
				makePreparedDecimalComparisonColumn(decimalType),
				makePlan2StringConstExprWithType(value),
			})
			for _, arg := range expr.GetF().Args {
				require.Equal(t, int32(types.T_float64), arg.Typ.Id)
			}
		})
	}
}

func TestDecimalStringLiteralWithoutCommonExactDomainKeepsRealCoercion(t *testing.T) {
	ctx := context.Background()
	value := "0." + strings.Repeat("0", 75) + "1"
	expr := mustBindFunction(t, ctx, "=", []*planpb.Expr{
		makePreparedDecimalComparisonColumn(types.New(types.T_decimal256, 76, 0)),
		makePlan2StringConstExprWithType(value),
	})
	for _, arg := range expr.GetF().Args {
		require.Equal(t, int32(types.T_float64), arg.Typ.Id)
	}
}

func TestDecimalRuntimeStringComparisonsKeepRealCoercion(t *testing.T) {
	ctx := context.Background()
	decimalType := types.New(types.T_decimal128, 20, 4)
	controls := []struct {
		name string
		expr *planpb.Expr
	}{
		{name: "non-numeric literal", expr: makePlan2StringConstExprWithType("not-a-number")},
		{name: "null literal", expr: MakePlan2NullTextConstExprWithType("")},
		{name: "raw binary literal", expr: makePlan2StringConstExprWithType("9007199254740992.0001", true)},
		{name: "varchar column", expr: GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 1)},
	}

	for _, tc := range controls {
		t.Run(tc.name, func(t *testing.T) {
			expr := mustBindFunction(t, ctx, "<=>", []*planpb.Expr{
				makePreparedDecimalComparisonColumn(decimalType),
				DeepCopyExpr(tc.expr),
			})
			for _, arg := range expr.GetF().Args {
				require.Equal(t, int32(types.T_float64), arg.Typ.Id)
			}
		})
	}
}

func findPreparedDecimalComparisonFunction(expr *planpb.Expr, name string) *planpb.Expr {
	if expr == nil {
		return nil
	}
	if fn := expr.GetF(); fn != nil {
		if fn.Func.GetObjName() == name {
			return expr
		}
		for _, arg := range fn.Args {
			if found := findPreparedDecimalComparisonFunction(arg, name); found != nil {
				return found
			}
		}
	}
	return nil
}

func findPreparedDecimalComparisonInPlan(queryPlan *planpb.Plan, name string) *planpb.Expr {
	query := queryPlan.GetQuery()
	if query == nil {
		return nil
	}
	for _, node := range query.Nodes {
		for _, exprs := range [][]*planpb.Expr{
			node.ProjectList,
			node.FilterList,
			node.OnList,
			node.AggList,
			node.GroupBy,
		} {
			for _, expr := range exprs {
				if found := findPreparedDecimalComparisonFunction(expr, name); found != nil {
					return found
				}
			}
		}
	}
	return nil
}

func planExprContainsPreparedDecimalParam(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.GetP() != nil {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if planExprContainsPreparedDecimalParam(arg) {
				return true
			}
		}
	}
	return false
}

func firstPreparedDecimalComparisonLiteral(expr *planpb.Expr) *planpb.Literal {
	if expr == nil {
		return nil
	}
	if literal := expr.GetLit(); literal != nil {
		return literal
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if literal := firstPreparedDecimalComparisonLiteral(arg); literal != nil {
				return literal
			}
		}
	}
	return nil
}

func TestPreparedDecimalComparisonPlannerReplacementAndReuse(t *testing.T) {
	mock := newTestOptimizer(t)
	decimalType := types.New(types.T_decimal128, 20, 4)
	mock.ctxt.tables["part"].Cols[7].Typ = makePlan2Type(&decimalType)

	logicPlan := mustPlan(t, mock, "prepare decimal_cmp from 'select p_partkey from part where p_retailprice <=> ?'")
	prepare := logicPlan.GetDcl().GetPrepare()
	require.NotNil(t, prepare)
	original := findPreparedDecimalComparisonInPlan(prepare.Plan, "<=>")
	require.NotNil(t, original)
	requirePreparedDecimalComparisonArgs(t, original, decimalType, 1)

	for _, value := range []any{
		nil,
		"9007199254740992.0001",
		"9007199254740993.0001",
	} {
		filled, err := FillValuesOfParamsInPlan(context.Background(), prepare.Plan, []any{value})
		require.NoError(t, err)
		require.NotSame(t, prepare.Plan, filled)

		comparison := findPreparedDecimalComparisonInPlan(filled, "<=>")
		require.NotNil(t, comparison)
		for _, arg := range comparison.GetF().Args {
			require.Equal(t, int32(decimalType.Oid), arg.Typ.Id)
			require.Equal(t, decimalType.Width, arg.Typ.Width)
			require.Equal(t, decimalType.Scale, arg.Typ.Scale)
		}
		require.False(t, planExprContainsPreparedDecimalParam(comparison))

		literal := firstPreparedDecimalComparisonLiteral(comparison.GetF().Args[1])
		require.NotNil(t, literal)
		if value == nil {
			require.True(t, literal.Isnull)
		} else {
			require.False(t, literal.Isnull)
			require.Equal(t, value, literal.GetSval())
		}

		require.True(t, planExprContainsPreparedDecimalParam(original))
	}
}
