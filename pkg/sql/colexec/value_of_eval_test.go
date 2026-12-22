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

package colexec

import (
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// f(x).k evaluates the call once per row for all its values and yields
// value k; the other values' results are the executor's and are freed with it.
func TestValueOfExpressionExecutor(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	body := starlarkudf.NewBody("", "def main(a): return (a * 2, str(a))")
	body.Returns = []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.T_varchar.ToType()),
	}
	raw, err := starlarkudf.EncodeBody(body)
	require.NoError(t, err)

	returnTypes := []*plan.Type{{Id: int32(types.T_int64)}, {Id: int32(types.T_varchar), Width: 65535}}
	call := func(k int32) *plan.Expr {
		pick := *returnTypes[k-1]
		return &plan.Expr{
			Typ: pick,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STARLARK_UDF, 0), ObjName: "__mo_starlark_udf"},
				Args: []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}},
				RoutineCall: &plan.RoutineCall{
					Language:       udf.LanguageStarlark,
					ArgumentTypes:  []*plan.Type{{Id: int32(types.T_int64)}},
					ReturnType:     pick,
					Implementation: &plan.RoutineCall_Sql{Sql: &plan.SqlRoutineImplementation{Body: raw}},
				},
				ReturnTypes: returnTypes,
				ValueIndex:  k,
			}},
		}
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int64{1, 2, 3}, nil, proc.Mp()))
	input.SetRowCount(3)

	first, err := NewExpressionExecutor(proc, call(1))
	require.NoError(t, err)
	second, err := NewExpressionExecutor(proc, call(2))
	require.NoError(t, err)
	for i := range 4 { // results are reused across batches and queries
		if i == 2 {
			// a reused plan (EXECUTE of a prepared statement) resets the
			// executors: they must still yield their value
			first.ResetForNextQuery()
			second.ResetForNextQuery()
		}
		v, err := first.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []int64{2, 4, 6}, vector.MustFixedColWithTypeCheck[int64](v))
		v, err = second.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"1", "2", "3"}, vector.InefficientMustStrCol(v))
	}
	first.Free()
	second.Free()
	input.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())

	// value k of a function that returns one value has no execution
	bad := call(1)
	bad.GetF().Func.Obj = function.EncodeOverloadID(function.JQ_UDF, 0)
	bad.GetF().Func.ObjName = "__mo_jq_udf"
	bad.GetF().ValueIndex = 3
	_, err = NewExpressionExecutor(proc, bad)
	require.Error(t, err)
}
