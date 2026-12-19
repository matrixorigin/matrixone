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

package filter

import (
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// WHERE x IS NOT NULL AND f(x) = (10, 2): the binder's f(x).1 = 10 AND
// f(x).2 = 2, as one conjunct or split in two, shares evaluations of f, never
// on the NULL row the first conjunct removed (the handler fails on NULL), on
// the compacting and the selection path.
func TestFilterValuePicksSkipRemovedRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	body := starlarkudf.NewBody("", "def main(a): return (a * 10, a + 1)")
	body.Returns = []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.T_int64.ToType()),
	}
	raw, err := starlarkudf.EncodeBody(body)
	require.NoError(t, err)
	i64 := types.T_int64.ToType().PlanType()
	x := &plan.Expr{Typ: i64, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	pick := func(k int32) *plan.Expr {
		return &plan.Expr{
			Typ: i64,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STARLARK_UDF, 0), ObjName: "__mo_starlark_udf"},
				Args: []*plan.Expr{x},
				RoutineCall: &plan.RoutineCall{
					Language:       udf.LanguageStarlark,
					ArgumentTypes:  []*plan.Type{&i64},
					ReturnType:     i64,
					Implementation: &plan.RoutineCall_Sql{Sql: &plan.SqlRoutineImplementation{Body: raw}},
				},
				ReturnTypes: []*plan.Type{&i64, &i64},
				ValueIndex:  k,
			}},
		}
	}
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		e, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), name, args)
		require.NoError(t, err)
		return e
	}
	lit := func(v int64) *plan.Expr {
		return &plan.Expr{Typ: i64, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}}}
	}
	for _, exprs := range [][]*plan.Expr{
		{bind("isnotnull", x), bind("and", bind("=", pick(1), lit(10)), bind("=", pick(2), lit(2)))},
		{bind("isnotnull", x), bind("=", pick(1), lit(10)), bind("=", pick(2), lit(2))},
	} {
		for _, selection := range []bool{false, true} {
			arg := &Filter{FilterExprs: exprs}
			arg.SetSelectionOutput(selection)
			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int64{1, 0, 2, 1}, []bool{false, true, false, false}, proc.Mp()))
			input.SetRowCount(4)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
			require.NoError(t, arg.Prepare(proc))
			result, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.Equal(t, 2, result.Batch.RowCount())

			for _, child := range arg.Children {
				child.Free(proc, false, nil)
			}
			arg.Free(proc, false, nil)
		}
	}
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}
