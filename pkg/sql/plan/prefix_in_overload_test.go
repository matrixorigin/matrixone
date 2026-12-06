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

	t.Run("make_in_expr_marks_serialized_candidates_as_tuple", func(t *testing.T) {
		left := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 0, 0)
		expr := MakeInExpr(ctx, left, 0, nil, true)
		require.Equal(t, expected.GetEncodedOverloadID(), expr.GetF().Func.Obj)
		require.Equal(t, int32(types.T_tuple), expr.GetF().Args[1].Typ.Id)
	})
}
