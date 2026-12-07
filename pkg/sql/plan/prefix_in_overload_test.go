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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestPrefixInSerializedCandidatesUseTupleOverload(t *testing.T) {
	ctx := context.Background()
	expected, err := function.GetFunctionByName(ctx, "prefix_in", []types.Type{
		types.T_varchar.ToType(), {Oid: types.T_tuple},
	})
	require.NoError(t, err)

	t.Run("binder_preserves_original_vector_expression", func(t *testing.T) {
		left := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 0)
		right := &planpb.Expr{
			Typ:  left.Typ,
			Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{}},
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, right})
		require.NoError(t, err)
		require.Equal(t, expected.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.Equal(t, int32(types.T_tuple), expr.GetF().Args[1].Typ.Id)
		require.Equal(t, int32(types.T_varchar), right.Typ.Id)
	})
	t.Run("folded_list_remains_a_set", func(t *testing.T) {
		left := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 0)
		right := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_tuple)},
			Expr: &planpb.Expr_Fold{Fold: &planpb.FoldVal{}},
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, right})
		require.NoError(t, err)
		require.Equal(t, expected.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.Equal(t, int32(types.T_tuple), expr.GetF().Args[1].Typ.Id)
	})
}

func TestPrefixInRowDependentListUsesRowFunction(t *testing.T) {
	ctx := context.Background()
	rowFunction, err := function.GetFunctionByName(ctx, "prefix_in_row", []types.Type{
		types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
	})
	require.NoError(t, err)
	scalar, err := function.GetFunctionByName(ctx, "prefix_in", []types.Type{
		types.T_varchar.ToType(), types.T_varchar.ToType(),
	})
	require.NoError(t, err)
	tuple, err := function.GetFunctionByName(ctx, "prefix_in", []types.Type{
		types.T_varchar.ToType(), {Oid: types.T_tuple},
	})
	require.NoError(t, err)
	left := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 0)
	candidate := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 1)

	t.Run("two_elements_use_row_function", func(t *testing.T) {
		rhs := &planpb.Expr{
			Typ: left.Typ,
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
				candidate, MakePlan2StringConstExprWithType("never"),
			}}},
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, rhs})
		require.NoError(t, err)
		require.Equal(t, "prefix_in_row", expr.GetF().Func.ObjName)
		require.Len(t, expr.GetF().Args, 3)
		require.Equal(t, rowFunction.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.False(t, ExprIsZonemappable(ctx, expr), "row-dependent prefix predicates cannot be evaluated from column extrema")
	})

	t.Run("row_list_coerces_literal_without_mutating_input", func(t *testing.T) {
		numeric := makePlan2Int64ConstExprWithType(1)
		rhs := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_tuple)},
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{candidate, numeric}}},
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, rhs})
		require.NoError(t, err)
		require.Equal(t, "prefix_in_row", expr.GetF().Func.ObjName)
		require.Equal(t, int32(types.T_varchar), expr.GetF().Args[2].Typ.Id)
		require.Same(t, numeric, rhs.GetList().List[1])
		require.Equal(t, int32(types.T_int64), numeric.Typ.Id)
	})

	t.Run("row_list_rejects_dynamic_numeric", func(t *testing.T) {
		numeric := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 0, 2)
		rhs := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_tuple)},
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{candidate, numeric}}},
		}
		_, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, rhs})
		require.Error(t, err)
	})

	t.Run("single_element_uses_row_function", func(t *testing.T) {
		rhs := &planpb.Expr{
			Typ:  left.Typ,
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{candidate}}},
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, rhs})
		require.NoError(t, err)
		require.Equal(t, "prefix_in_row", expr.GetF().Func.ObjName)
		require.Len(t, expr.GetF().Args, 2)
		require.Equal(t, rowFunction.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.False(t, ExprIsZonemappable(ctx, expr), "row-dependent prefix predicates cannot be evaluated from column extrema")
	})

	t.Run("scalar_uses_row_function", func(t *testing.T) {
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, candidate})
		require.NoError(t, err)
		require.Equal(t, "prefix_in_row", expr.GetF().Func.ObjName)
		require.Equal(t, rowFunction.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.False(t, ExprIsZonemappable(ctx, expr), "row-dependent prefix predicates cannot be evaluated from column extrema")
	})

	t.Run("row_string_types", func(t *testing.T) {
		for _, oid := range []types.T{types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob} {
			t.Run(oid.String(), func(t *testing.T) {
				candidate := GetColExpr(planpb.Type{Id: int32(oid)}, 0, 1)
				expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, candidate})
				require.NoError(t, err)
				require.Equal(t, rowFunction.GetEncodedOverloadID(), expr.GetF().Func.Obj)
				require.Equal(t, int32(oid), expr.GetF().Args[1].Typ.Id)
				require.False(t, ExprIsZonemappable(ctx, expr))
			})
		}
		for _, oid := range []types.T{types.T_int64, types.T_json} {
			candidate := GetColExpr(planpb.Type{Id: int32(oid)}, 0, 1)
			_, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, candidate})
			require.Error(t, err, "non-string %s must not be read as varlena text", oid)
		}
	})

	t.Run("constant_scalar_keeps_prefix_in", func(t *testing.T) {
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, MakePlan2StringConstExprWithType("a")})
		require.NoError(t, err)
		require.Equal(t, "prefix_in", expr.GetF().Func.ObjName)
		require.Equal(t, scalar.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.True(t, ExprIsZonemappable(ctx, expr))
	})

	t.Run("fixed_literals_keep_shared_set", func(t *testing.T) {
		rhs := &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_tuple)},
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
				MakePlan2StringConstExprWithType("a"), MakePlan2StringConstExprWithType("z"),
			}}},
		}
		expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in", []*Expr{left, rhs})
		require.NoError(t, err)
		require.Equal(t, "prefix_in", expr.GetF().Func.ObjName)
		require.Equal(t, tuple.GetEncodedOverloadID(), expr.GetF().Func.Obj)
	})
}
