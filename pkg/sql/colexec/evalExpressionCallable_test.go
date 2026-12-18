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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const callableTestDim = 4

func callableTestColumn(col int32) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_array_float32), Width: callableTestDim},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: col}},
	}
}

// callableTestBatch holds three vecf32(4) columns: a, NULL on every 7th row,
// b, and a constant NULL.
func callableTestBatch(t *testing.T, proc *process.Process, n int) *batch.Batch {
	typ := types.New(types.T_array_float32, callableTestDim, 0)
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(typ, proc.Mp())
	bat.Vecs[1] = vector.NewVec(typ, proc.Mp())
	for i := 0; i < n; i++ {
		a := []float32{float32(i), 1, 2, float32(i % 5)}
		b := []float32{0, float32(i % 3), 2, 1}
		require.NoError(t, vector.AppendArray(bat.Vecs[0], a, i%7 == 0, proc.Mp()))
		require.NoError(t, vector.AppendArray(bat.Vecs[1], b, false, proc.Mp()))
	}
	bat.Vecs[2] = vector.NewConstNull(typ, n, proc.Mp())
	bat.SetRowCount(n)
	return bat
}

// requireCallableRows checks got against want on the rows sel selects (all
// rows when sel is nil).
func requireCallableRows(t *testing.T, want, got *vector.Vector, sel []bool) {
	t.Helper()
	require.Equal(t, want.Length(), got.Length())
	for i := 0; i < want.Length(); i++ {
		if sel != nil && !sel[i] {
			continue
		}
		require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "row %d", i)
		if !want.IsNull(uint64(i)) {
			w := vector.GetFixedAtNoTypeCheck[float64](want, i)
			g := vector.GetFixedAtNoTypeCheck[float64](got, i)
			require.InDelta(t, w, g, 1e-6*math.Max(1, math.Abs(w)), "row %d", i)
		}
	}
}

// A builtin that calls an xcall.Callable runs inside the builtin executor:
// on every row it returns the callable's own output without a copy, and it
// keeps the executor's partial selection, CASE, result-taking (transfer
// mode), NULLs, constant folding of the call and of its parent, across
// statements, with no memory left behind.
func TestCallableBuiltinInExecutor(t *testing.T) {
	require.NoError(t, xcall.Load(xcall.SourceTreeSDKPath()), "build the SDK with make")
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "C", nil })
	before := proc.Mp().CurrNB()

	const n = 50
	bat := callableTestBatch(t, proc, n)
	batches := []*batch.Batch{bat}
	a, b := callableTestColumn(0), callableTestColumn(1)
	xc := dependentFunction(t, proc, "l2_distance_xc", a, b)
	ref := dependentFunction(t, proc, "l2_distance", a, b)

	xcExec, err := NewExpressionExecutor(proc, xc)
	require.NoError(t, err)
	refExec, err := NewExpressionExecutor(proc, ref)
	require.NoError(t, err)
	_, isFunction := xcExec.(*FunctionExpressionExecutor)
	require.True(t, isFunction, "the builtin executor runs the callable")

	sel := make([]bool, n)
	for i := range sel {
		sel[i] = i%3 != 1
	}
	for stmt := 0; stmt < 2; stmt++ {
		want, err := refExec.Eval(proc, batches, nil)
		require.NoError(t, err)

		// every row: the callable's read-only output
		got, err := xcExec.Eval(proc, batches, nil)
		require.NoError(t, err)
		require.True(t, got.IsReadOnly(), "every row returns the kernel's output")
		requireCallableRows(t, want, got, nil)

		// a partial selection evaluates only the selected rows into the
		// executor's own vector
		part, err := xcExec.Eval(proc, batches, boolSelection(sel))
		require.NoError(t, err)
		require.False(t, part.IsReadOnly())
		requireCallableRows(t, want, part, sel)

		// a caller that takes the result gets a copy it owns
		owned, err := xcExec.EvalWithoutResultReusing(proc, batches, nil)
		require.NoError(t, err)
		require.False(t, owned.IsReadOnly())
		requireCallableRows(t, want, owned, nil)
		owned.Free(proc.Mp())

		xcExec.ResetForNextQuery()
		refExec.ResetForNextQuery()
	}
	xcExec.Free()
	refExec.Free()

	// A constant NULL argument makes every row NULL: the executor answers it
	// for a strict callable, without a call.
	nullExec, err := NewExpressionExecutor(proc, dependentFunction(t, proc, "l2_distance_xc", a, callableTestColumn(2)))
	require.NoError(t, err)
	got, err := nullExec.Eval(proc, batches, nil)
	require.NoError(t, err)
	require.Equal(t, n, got.GetNulls().Count())
	require.False(t, got.IsReadOnly(), "the executor's NULL result, not the kernel's output")
	nullExec.Free()

	// Under CASE, the call sees only the rows its branch selects.
	when := dependentFunction(t, proc, "isnotnull", a)
	caseXC, err := NewExpressionExecutor(proc, dependentFunction(t, proc, "case", when, xc))
	require.NoError(t, err)
	caseRef, err := NewExpressionExecutor(proc, dependentFunction(t, proc, "case", when, ref))
	require.NoError(t, err)
	want, err := caseRef.Eval(proc, batches, nil)
	require.NoError(t, err)
	got, err = caseXC.Eval(proc, batches, nil)
	require.NoError(t, err)
	requireCallableRows(t, want, got, nil)
	caseXC.Free()
	caseRef.Free()

	// Constant arguments fold to a constant through the executor's folding.
	typ := types.New(types.T_array_float32, callableTestDim, 0)
	lit := func(s string) *plan.Expr {
		return binaryLiteralTestCast(t, proc, &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: s}}},
		}, typ)
	}
	constCall := dependentFunction(t, proc, "l2_distance_xc", lit("[1,2,3,4]"), lit("[1,2,3,0]"))
	folded, err := NewExpressionExecutor(proc, constCall)
	require.NoError(t, err)
	// and a parent folds over the folded call: (call + call) is constant too
	parent, err := NewExpressionExecutor(proc, dependentFunction(t, proc, "+", constCall, constCall))
	require.NoError(t, err)
	for stmt := 0; stmt < 2; stmt++ {
		for _, tc := range []struct {
			exec ExpressionExecutor
			want float64
		}{{folded, 4}, {parent, 8}} {
			got, err = tc.exec.Eval(proc, batches, nil)
			require.NoError(t, err)
			require.True(t, got.IsConst())
			require.Equal(t, n, got.Length())
			require.InDelta(t, tc.want, vector.GetFixedAtNoTypeCheck[float64](got, 0), 1e-9)
			tc.exec.ResetForNextQuery()
		}
	}
	folded.Free()
	parent.Free()

	// A constant NULL argument folds to NULL without the call, as in Eval:
	// the kernel is not bound, so a runtime the session cannot bind is no
	// error.
	asked := false
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		asked = true
		return "no-such-runtime", nil
	})
	nullLit := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_array_float32), Width: callableTestDim},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
	}
	nullFold, err := NewExpressionExecutor(proc, dependentFunction(t, proc, "l2_distance_xc", nullLit, lit("[1,2,3,0]")))
	require.NoError(t, err)
	for stmt := 0; stmt < 2; stmt++ {
		got, err = nullFold.Eval(proc, batches, nil)
		require.NoError(t, err)
		require.True(t, got.IsConstNull())
		require.Equal(t, n, got.Length())
		nullFold.ResetForNextQuery()
	}
	require.False(t, asked, "the kernel is not bound")
	nullFold.Free()

	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}
