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

	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	nativeudf "github.com/matrixorigin/matrixone/pkg/udf/native"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"
	"github.com/stretchr/testify/require"
)

// strictScriptCall is a RETURNS NULL ON NULL INPUT call of a function of
// language with catalog body raw, over column 0 (bigint), returning values
// bigints; k picks a value of a multi-value function.
func strictScriptCall(language, raw string, fid int32, values int, k int32) *plan.Expr {
	i64 := types.T_int64.ToType().PlanType()
	f := &plan.Function{
		Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0)},
		Args: []*plan.Expr{{Typ: i64, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}},
		RoutineCall: &plan.RoutineCall{
			Language:       language,
			ArgumentTypes:  []*plan.Type{&i64},
			ReturnType:     i64,
			NullPolicy:     udf.NullReturnNull,
			Implementation: &plan.RoutineCall_Sql{Sql: &plan.SqlRoutineImplementation{Body: raw}},
		},
		ValueIndex: k,
	}
	if values > 1 {
		for i := 0; i < values; i++ {
			f.ReturnTypes = append(f.ReturnTypes, &i64)
		}
	}
	return &plan.Expr{Typ: i64, Expr: &plan.Expr_F{F: f}}
}

// TestStrictScriptCalls: a STRICT Starlark function, single- and
// multi-value, never sees a NULL (its handler fails on one) and returns NULL
// for those rows; f(x).1 + f(x).2 calls it once per value.
func TestStrictScriptCalls(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()

	single := starlarkudf.NewBody("", "def main(a): return a * 10")
	single.NullPolicy = udf.NullReturnNull
	rawSingle, err := starlarkudf.EncodeBody(single)
	require.NoError(t, err)
	multi := starlarkudf.NewBody("", "def main(a): return (a * 10, a + 1)")
	multi.NullPolicy = udf.NullReturnNull
	multi.Returns = []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.T_int64.ToType()),
	}
	rawMulti, err := starlarkudf.EncodeBody(multi)
	require.NoError(t, err)

	bat := valueCallTestBatch(t, proc, []int64{1, 0, 3, 0}, []bool{false, true, false, true})
	for _, c := range []struct {
		expr *plan.Expr
		want []any
	}{
		{strictScriptCall(udf.LanguageStarlark, rawSingle, function.STARLARK_UDF, 1, 0), []any{int64(10), nil, int64(30), nil}},
		{dependentFunction(t, proc, "+",
			strictScriptCall(udf.LanguageStarlark, rawMulti, function.STARLARK_UDF, 2, 1),
			strictScriptCall(udf.LanguageStarlark, rawMulti, function.STARLARK_UDF, 2, 2)),
			[]any{int64(12), nil, int64(34), nil}},
	} {
		executor, err := NewExpressionExecutor(proc, c.expr)
		require.NoError(t, err)
		v, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		require.Equal(t, c.want, int64sOf(t, v))
		executor.Free()
	}
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// TestStrictNativeCall: a STRICT C SCALAR function answers its NULL rows in
// its wrapper, and its result is its own output, read without a copy.
func TestStrictNativeCall(t *testing.T) {
	require.NoError(t, xcall.Load(xcall.SourceTreeSDKPath()), "build the SDK with make")
	require.NoError(t, xcall.JitAvailable(), "build thirdparties (libtcc) and the SDK")
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()

	body := nativeudf.NewBody(udf.LanguageC, "times10", "int64_t times10(int64_t a) { return a * 10; }")
	body.NullPolicy = udf.NullReturnNull
	raw, err := nativeudf.EncodeBody(udf.LanguageC, body)
	require.NoError(t, err)
	executor, err := NewExpressionExecutor(proc, strictScriptCall(udf.LanguageC, raw, function.NATIVE_UDF, 1, 0))
	require.NoError(t, err)
	fe := executor.(*FunctionExpressionExecutor)
	require.True(t, fe.strict)
	require.False(t, fe.skipNullRows)
	require.NotNil(t, fe.outputFn)

	bat := valueCallTestBatch(t, proc, []int64{1, 0, 3, 0}, []bool{false, true, false, true})
	v, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, []any{int64(10), nil, int64(30), nil}, int64sOf(t, v))
	require.NotSame(t, fe.resultVector.GetResultVector(), v) // the callable's own output
	executor.Free()
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}
