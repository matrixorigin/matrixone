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

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"
	"github.com/stretchr/testify/require"
)

// A partition expression stored before script calls were routine calls holds
// a call of the language's built-in, built-in(body, NULL of the return type,
// args): it still runs, on the language's runtime, after a round trip
// through its serialized form.
func TestStoredScriptBuiltinCall(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	i64 := types.T_int64.ToType().PlanType()
	vc := plan.Type{Id: int32(types.T_varchar), Width: 65535}
	stored := func(fid int32, name, raw string, ret plan.Type, returnTypes []*plan.Type, k int32) *plan.Expr {
		e := &plan.Expr{
			Typ: ret,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: name},
				Args: []*plan.Expr{
					{Typ: vc, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: raw}}}},
					{Typ: ret, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
					{Typ: i64, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}},
				},
				ReturnTypes: returnTypes,
				ValueIndex:  k,
			}},
		}
		data, err := e.Marshal()
		require.NoError(t, err)
		decoded := &plan.Expr{}
		require.NoError(t, decoded.Unmarshal(data))
		return decoded
	}
	starlarkBody, err := starlarkudf.EncodeBody(starlarkudf.NewBody("", "def main(a): return a % 3"))
	require.NoError(t, err)
	jq := jqudf.NewBody("[$a * 10, $a + 1]", []string{"a"})
	jq.Returns = []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.T_int64.ToType()),
	}
	jqBody, err := jqudf.EncodeBody(jq)
	require.NoError(t, err)

	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int64{1, 2, 3, 4}, nil, proc.Mp()))
	input.SetRowCount(4)
	for _, c := range []struct {
		expr *plan.Expr
		want []int64
	}{
		{stored(function.STARLARK_UDF, function.StarlarkUdfFunctionName, starlarkBody, i64, nil, 0), []int64{1, 2, 0, 1}},
		{stored(function.JQ_UDF, function.JqUdfFunctionName, jqBody, i64, []*plan.Type{&i64, &i64}, 2), []int64{2, 3, 4, 5}},
	} {
		executor, err := NewExpressionExecutor(proc, c.expr)
		require.NoError(t, err)
		for range 2 {
			v, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, c.want, vector.MustFixedColWithTypeCheck[int64](v))
			executor.ResetForNextQuery()
		}
		executor.Free()
	}
	input.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}
