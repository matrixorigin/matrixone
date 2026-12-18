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

package group

import (
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// group by f(x).1, f(x).2 with count(distinct f(x).1): the keys and the
// argument are bound to share one evaluation of f, and group correctly.
func TestGroupByValuePicks(t *testing.T) {
	proc := testutil.NewProcess(t)
	body := starlarkudf.NewBody("", "def main(a): return (a * 10, a + 1)")
	body.Returns = []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.T_int64.ToType()),
	}
	raw, err := starlarkudf.EncodeBody(body)
	require.NoError(t, err)
	i64 := types.T_int64.ToType().PlanType()
	pick := func(k int32) *plan.Expr {
		return &plan.Expr{
			Typ: i64,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STARLARK_UDF, 0), ObjName: "__mo_starlark_udf"},
				Args: []*plan.Expr{colExpr(0, types.T_int64)},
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
	countDistinct := aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountColumn, true, []*plan.Expr{pick(1)}, nil)
	g := newGroupOp(proc, []*plan.Expr{pick(1), pick(2)}, []aggexec.AggFuncExecExpression{countDistinct})
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int64{1, 2, 1, 3, 2, 1}, nil, proc.Mp()))
	input.SetRowCount(6)
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))
	require.NotNil(t, g.ctr.valuePicks)

	groups := make(map[[2]int64]int64)
	for _, result := range collectBatches(t, g, proc) {
		for i := range result.RowCount() {
			key := [2]int64{
				vector.GetFixedAtNoTypeCheck[int64](result.Vecs[0], i),
				vector.GetFixedAtNoTypeCheck[int64](result.Vecs[1], i),
			}
			groups[key] = vector.GetFixedAtNoTypeCheck[int64](result.Vecs[2], i)
		}
	}
	require.Equal(t, map[[2]int64]int64{{10, 2}: 1, {20, 3}: 1, {30, 4}: 1}, groups)

	g.Free(proc, false, nil)
	for _, child := range g.Children {
		child.Free(proc, false, nil)
	}
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}
