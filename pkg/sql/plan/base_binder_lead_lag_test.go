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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// makeDecimal128ConstExpr creates a DECIMAL128 constant expression with the given value and scale.
func makeDecimal128ConstExpr(val string, width int32, scale int32) *plan.Expr {
	dec, _, err := types.Parse128(val)
	if err != nil {
		panic(err)
	}
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_decimal128),
			Width:       width,
			Scale:       scale,
			NotNullable: true,
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_Decimal128Val{
					Decimal128Val: &plan.Decimal128{
						A: int64(dec.B0_63),
						B: int64(dec.B64_127),
					},
				},
			},
		},
	}
}

// makeInt64ConstPlanExpr creates an int64 constant plan.Expr.
func makeInt64ConstPlanExpr(val int64) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_I64Val{
					I64Val: val,
				},
			},
		},
	}
}

// makeInt32ConstPlanExpr creates an int32 constant plan.Expr.
func makeInt32ConstPlanExpr(val int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_int32),
			NotNullable: true,
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value: &plan.Literal_I32Val{
					I32Val: val,
				},
			},
		},
	}
}

// isCastExpr checks if an expression is a cast function wrapping.
func isCastExpr(expr *plan.Expr) bool {
	if f := expr.GetF(); f != nil {
		return f.Func.GetObjName() == "cast"
	}
	return false
}

// TestBindFuncExprImplByPlanExpr_LeadLagDefaultCast tests that the default value
// (3rd argument) of lead/lag window functions is cast to match the type of the
// value expression (1st argument). This fixes decimal scaling issues where
// e.g., default -1 with DECIMAL(10,4) is stored as raw -1 (displaying as -0.0001)
// instead of -10000 (representing -1.0000).
func TestBindFuncExprImplByPlanExpr_LeadLagDefaultCast(t *testing.T) {
	ctx := context.Background()

	// Test lead with DECIMAL value and INT default
	t.Run("lead decimal(10,4) with int default -1", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeInt64ConstPlanExpr(-1)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr, "result should be a function expression")
		require.Equal(t, 3, len(funcExpr.Args), "lead should have 3 arguments")

		// The default argument should be cast to DECIMAL128
		arg2 := funcExpr.Args[2]
		require.True(t, isCastExpr(arg2), "default value should be wrapped in a cast expression")
		require.Equal(t, int32(types.T_decimal128), arg2.Typ.Id, "default type should be DECIMAL128")
		require.Equal(t, int32(4), arg2.Typ.Scale, "default scale should match value scale")
	})

	// Test lag with DECIMAL value and INT default
	t.Run("lag decimal(10,4) with int default -1", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeInt64ConstPlanExpr(-1)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lag", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr, "result should be a function expression")
		require.Equal(t, 3, len(funcExpr.Args), "lag should have 3 arguments")

		arg2 := funcExpr.Args[2]
		require.True(t, isCastExpr(arg2), "default value should be wrapped in a cast expression")
		require.Equal(t, int32(types.T_decimal128), arg2.Typ.Id, "default type should be DECIMAL128")
		require.Equal(t, int32(4), arg2.Typ.Scale, "default scale should match value scale")
	})

	// Test lead with DECIMAL and default 0 (zero is unaffected by scaling, but should still be cast)
	t.Run("lead decimal(10,4) with int default 0", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeInt64ConstPlanExpr(0)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 3, len(funcExpr.Args))

		arg2 := funcExpr.Args[2]
		require.True(t, isCastExpr(arg2), "default 0 should also be cast for consistency")
		require.Equal(t, int32(types.T_decimal128), arg2.Typ.Id)
		require.Equal(t, int32(4), arg2.Typ.Scale)
	})

	// Test lead with no default value (2 args) — should not panic
	t.Run("lead decimal(10,4) with no default", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)
		offsetExpr := makeInt64ConstPlanExpr(1)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 2, len(funcExpr.Args), "lead should have 2 arguments when no default")
	})

	// Test lead with only 1 arg — should not panic
	t.Run("lead decimal(10,4) with only value", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 1, len(funcExpr.Args))
	})
}

func TestBindFuncExprImplByPlanExpr_LagLeadOffsetParamCastError(t *testing.T) {
	for _, name := range []string{"lag", "lead"} {
		t.Run(name, func(t *testing.T) {
			args := []*plan.Expr{
				makeInt64ConstPlanExpr(1),
				{
					Typ:  plan.Type{Id: int32(types.T_tuple)},
					Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
				},
			}

			_, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
			require.Error(t, err)
		})
	}
}

// TestBindFuncExprImplByPlanExpr_LeadLagDefaultNoCast tests that the cast is
// NOT applied when the default value type already matches the value type.
func TestBindFuncExprImplByPlanExpr_LeadLagDefaultNoCast(t *testing.T) {
	ctx := context.Background()

	// Test lead with integer value and matching integer default
	t.Run("lead int64 with int64 default", func(t *testing.T) {
		valueExpr := makeInt64ConstPlanExpr(100)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeInt64ConstPlanExpr(-1)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 3, len(funcExpr.Args))

		arg2 := funcExpr.Args[2]
		require.False(t, isCastExpr(arg2), "default value should NOT be wrapped in a cast when types match")
		require.Equal(t, int32(types.T_int64), arg2.Typ.Id, "default type should remain int64")
	})

	// Test lag with integer value and matching integer default
	t.Run("lag int64 with int64 default", func(t *testing.T) {
		valueExpr := makeInt64ConstPlanExpr(100)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeInt64ConstPlanExpr(0)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lag", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 3, len(funcExpr.Args))

		arg2 := funcExpr.Args[2]
		require.False(t, isCastExpr(arg2), "default value should NOT be wrapped in a cast when types match")
		require.Equal(t, int32(types.T_int64), arg2.Typ.Id)
	})

	// Test lead with DECIMAL value and DECIMAL default — should not cast
	t.Run("lead decimal(10,4) with decimal default", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeDecimal128ConstExpr("-1.0000", 10, 4)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 3, len(funcExpr.Args))

		arg2 := funcExpr.Args[2]
		require.False(t, isCastExpr(arg2), "default should NOT be cast when already DECIMAL")
		require.Equal(t, int32(types.T_decimal128), arg2.Typ.Id)
		require.Equal(t, int32(4), arg2.Typ.Scale)
	})

	// Test lead with INT32 value and INT64 default — reconciled to the common
	// int64 type instead of narrowing the default to int32 (#29974)
	t.Run("lead int32 with int64 default", func(t *testing.T) {
		valueExpr := makeInt32ConstPlanExpr(100)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeInt64ConstPlanExpr(-1)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 3, len(funcExpr.Args))

		// The result type and the value argument are widened to int64; the
		// default already matches and must NOT be narrowed back to int32.
		require.Equal(t, int32(types.T_int64), result.Typ.Id)
		arg0 := funcExpr.Args[0]
		require.True(t, isCastExpr(arg0), "value int32 should be widened to int64")
		require.Equal(t, int32(types.T_int64), arg0.Typ.Id)
		arg2 := funcExpr.Args[2]
		require.False(t, isCastExpr(arg2), "default int64 should NOT be narrowed to int32")
		require.Equal(t, int32(types.T_int64), arg2.Typ.Id)
	})
}

// TestBindFuncExprImplByPlanExpr_LeadLagDefaultCastDifferentDecimalScale tests
// that when the value and default are both DECIMAL but with different scales,
// the default is cast to match the value's scale (important for accurate scaling).
func TestBindFuncExprImplByPlanExpr_LeadLagDefaultCastDifferentDecimalScale(t *testing.T) {
	ctx := context.Background()

	// DECIMAL(10,4) value with DECIMAL(10,2) default → should cast default to scale 4
	t.Run("lead decimal(10,4) with decimal(10,2) default", func(t *testing.T) {
		valueExpr := makeDecimal128ConstExpr("100.1234", 10, 4)
		offsetExpr := makeInt64ConstPlanExpr(1)
		defaultExpr := makeDecimal128ConstExpr("-1.00", 10, 2) // DECIMAL(10,2)

		result, err := BindFuncExprImplByPlanExpr(ctx, "lead", []*plan.Expr{valueExpr, offsetExpr, defaultExpr})
		require.NoError(t, err)
		require.NotNil(t, result)

		funcExpr := result.GetF()
		require.NotNil(t, funcExpr)
		require.Equal(t, 3, len(funcExpr.Args))

		arg2 := funcExpr.Args[2]
		require.True(t, isCastExpr(arg2), "default should be cast when scale differs")
		require.Equal(t, int32(types.T_decimal128), arg2.Typ.Id)
		require.Equal(t, int32(4), arg2.Typ.Scale, "default scale should match value scale (4)")
	})
}

func TestLeadLagDomainlessNullValueUsesDefaultDomain(t *testing.T) {
	nullExpr := func(typ types.Type) *plan.Expr {
		return &plan.Expr{Typ: makePlan2Type(&typ), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	}
	for _, name := range []string{"lag", "lead"} {
		for _, tc := range []struct {
			name       string
			defaultArg *plan.Expr
			want       types.Type
		}{
			{"domainless default", nullExpr(types.T_any.ToType()), types.T_text.ToType()},
			{"integer default", makeInt64ConstPlanExpr(7), types.T_int64.ToType()},
			{"typed integer NULL default", nullExpr(types.T_int64.ToType()), types.T_int64.ToType()},
			{"date default", nullExpr(types.T_date.ToType()), types.T_date.ToType()},
			{"decimal default", nullExpr(types.New(types.T_decimal128, 10, 2)), types.New(types.T_decimal128, 10, 2)},
			{"time default", nullExpr(types.New(types.T_time, 6, 6)), types.New(types.T_time, 6, 6)},
			{"text default", MakePlan2NullTextConstExprWithType(""), types.New(types.T_text, types.MaxLongTextLen, 0)},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				result, err := BindFuncExprImplByPlanExpr(t.Context(), name, []*plan.Expr{
					nullExpr(types.T_any.ToType()), makeInt64ConstPlanExpr(1), tc.defaultArg,
				})
				require.NoError(t, err)
				require.Equal(t, int32(tc.want.Oid), result.Typ.Id)
				require.Equal(t, tc.want.Width, result.Typ.Width)
				require.Equal(t, tc.want.Scale, result.Typ.Scale)
				for _, idx := range []int{0, 2} {
					require.Equal(t, result.Typ.Id, result.GetF().Args[idx].Typ.Id)
					require.Equal(t, result.Typ.Width, result.GetF().Args[idx].Typ.Width)
					require.Equal(t, result.Typ.Scale, result.GetF().Args[idx].Typ.Scale)
				}
			})
		}
		t.Run(name+"/two arguments keep NULL transport", func(t *testing.T) {
			result, err := BindFuncExprImplByPlanExpr(t.Context(), name, []*plan.Expr{
				nullExpr(types.T_any.ToType()), makeInt64ConstPlanExpr(1),
			})
			require.NoError(t, err)
			require.Equal(t, int32(types.T_text), result.Typ.Id)
		})
	}
}

func TestLeadLagJSONBinaryDefaultDomain(t *testing.T) {
	for _, name := range []string{"lag", "lead"} {
		for _, tc := range []struct {
			name              string
			value, defaultArg types.Type
			jsonIndex         int
		}{
			{"JSON value VARBINARY default", types.T_json.ToType(), types.New(types.T_varbinary, 20, 0), 0},
			{"VARBINARY value JSON default", types.New(types.T_varbinary, 20, 0), types.T_json.ToType(), 2},
			{"JSON value BINARY default", types.T_json.ToType(), types.New(types.T_binary, 20, 0), 0},
			{"BLOB value JSON default", types.T_blob.ToType(), types.T_json.ToType(), 2},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				result, err := BindFuncExprImplByPlanExpr(t.Context(), name, []*plan.Expr{
					{Typ: makePlan2Type(&tc.value)}, makeInt64ConstPlanExpr(0), {Typ: makePlan2Type(&tc.defaultArg)},
				})
				require.NoError(t, err)
				require.Equal(t, int32(types.T_blob), result.Typ.Id)
				for _, idx := range []int{0, 2} {
					arg := result.GetF().Args[idx]
					require.Equal(t, result.Typ.Id, arg.Typ.Id)
					if idx == tc.jsonIndex {
						require.True(t, isCastExpr(arg))
						require.True(t, isCastOverload(arg, 1), "JSON must use explicit serialization, not an opaque binary payload or an unquoted implicit string cast")
					}
				}
			})
		}
		t.Run(name+"/same domain controls", func(t *testing.T) {
			for _, typ := range []types.Type{types.T_json.ToType(), types.New(types.T_varbinary, 20, 0)} {
				result, err := BindFuncExprImplByPlanExpr(t.Context(), name, []*plan.Expr{
					{Typ: makePlan2Type(&typ)}, makeInt64ConstPlanExpr(0), {Typ: makePlan2Type(&typ)},
				})
				require.NoError(t, err)
				require.Equal(t, int32(typ.Oid), result.Typ.Id)
			}
		})
	}
}
