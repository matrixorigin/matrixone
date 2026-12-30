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
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func CountSiblingRepeats(t *testing.T, execs []ExpressionExecutor) *int {
	calls := 0
	for _, e := range execs {
		root := e.(*FunctionExpressionExecutor)
		f := root.parameterExecutor[0].(*FunctionExpressionExecutor)
		require.EqualValues(t, function.REPEAT, f.fid)
		orig := f.evalFn
		f.evalFn = func(a []*vector.Vector, r vector.FunctionResultWrapper, p *process.Process, l int) error {
			calls++
			return orig(a, r, p, l)
		}
	}
	return &calls
}

func TestProjectionSiblingDiagnostics(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetBaseProcessRunningStatus(true)
	sink := &decimalCastWarningSink{}
	proc.WarningSink = sink
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = testutil.MakeInt64Vector([]int64{1000}, nil, proc.Mp())
	input.SetRowCount(1)
	cast := bindTestCast(t, proc, 1, projectionSiblingColumn(0, types.T_int64), types.New(types.T_decimal64, 5, 2))
	p := Projection{ProjectList: []*plan.Expr{cast, cast}}
	require.NoError(t, p.PrepareProjection(proc))
	defer p.FreeProjection(proc)
	_, err := p.EvalProjection(input, proc)
	require.NoError(t, err)
	require.Equal(t, []uint16{1264, 1264}, sink.codes)
}

func TestProjectionSiblingIndependent(t *testing.T) {
	proc := testutil.NewProcess(t)
	col := projectionSiblingColumn(0, types.T_varchar)
	length := bindTestFunction(t, proc, "length", col)
	other := bindTestFunction(t, proc, "length", projectionSiblingColumn(1, types.T_varchar))
	wider := bindTestFunction(t, proc, "length", col)
	wider.Typ.Width++
	scaled := bindTestFunction(t, proc, "length", col)
	scaled.Typ.Scale++
	random := bindTestFunction(t, proc, "rand")
	nested := bindTestFunction(t, proc, "+", random, projectionSiblingColumn(2, types.T_float64))
	for _, pair := range [][]*plan.Expr{{length, other}, {length, wider}, {length, scaled}, {random, random}, {nested, nested}} {
		p := Projection{ProjectList: pair}
		require.NoError(t, p.PrepareProjection(proc))
		t.Cleanup(func() { p.FreeProjection(proc) })
		require.Nil(t, p.siblings)
	}
}

func TestProjectionSiblingSelected(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	baseline := mp.CurrNB()
	t.Cleanup(func() { require.Equal(t, baseline, mp.CurrNB()) })
	input := batch.NewWithSize(1)
	defer input.Clean(mp)
	input.Vecs[0] = testutil.MakeVarcharVector([]string{"a", "bb", "ccc"}, []uint64{2}, mp)
	input.SetRowCount(3)
	length := func() *plan.Expr {
		return bindTestFunction(t, proc, "length", projectionSiblingColumn(0, types.T_varchar))
	}
	p := Projection{ProjectList: []*plan.Expr{length(), projectionSiblingColumn(0, types.T_varchar), length()}}
	require.NoError(t, p.PrepareProjection(proc))
	defer p.FreeProjection(proc)
	var selection bitmap.Bitmap
	selection.Init(bitmapTestMP)
	mustBitmapOK(selection.InitWithSize(3, bitmapTestMP))
	defer selection.Reset()
	defer input.ClearSelection()
	for _, row := range []uint64{0, 1, 2} {
		selection.Clear()
		selection.Add(row)
		input.SetSelection(&selection)
		var physical batch.Batch
		input.PhysicalView(&physical)
		out, err := p.EvalProjectionSelected(input, &physical, input.Selection(), proc)
		require.NoError(t, err)
		require.Same(t, out.Vecs[0], out.Vecs[2])
		require.Same(t, input.Selection(), out.Selection())
		require.Equal(t, types.T_int64, out.Vecs[2].GetType().Oid)
		require.Equal(t, row == 2, out.Vecs[2].IsNull(uint64(row)))
		if row != 2 {
			require.Equal(t, int64(row+1), vector.GetFixedAtNoTypeCheck[int64](out.Vecs[2], int(row)))
			require.Equal(t, []string{"a", "bb"}[row], string(out.Vecs[1].GetBytesAt(int(row))))
		}
		p.ResetProjection(proc)
	}
}

func projectionSiblingColumn(pos int32, typ types.T) *plan.Expr {
	return plan.NewColExpr(typ.ToType().PlanType(), 0, pos, "")
}

func TestProjectionSiblingEffectsAndRetry(t *testing.T) {
	proc := testutil.NewProcess(t)
	input := batch.NewWithSize(2)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = testutil.MakeVarcharVector([]string{"xy"}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeFloat64Vector([]float64{0}, nil, proc.Mp())
	input.SetRowCount(1)
	length := bindTestFunction(t, proc, "length", projectionSiblingColumn(0, types.T_varchar))
	sleep := bindTestFunction(t, proc, "sleep", projectionSiblingColumn(1, types.T_float64))
	p := Projection{ProjectList: []*plan.Expr{length, sleep, length, sleep}}
	require.NoError(t, p.PrepareProjection(proc))
	defer p.FreeProjection(proc)
	var order []int
	failure := errors.New("interrupted")
	for i, exec := range p.ProjectExecutors {
		fn := exec.(*FunctionExpressionExecutor)
		original := fn.evalFn
		fn.evalFn = func(a []*vector.Vector, r vector.FunctionResultWrapper, proc *process.Process, l int) error {
			order = append(order, i)
			if i == 1 && len(order) == 2 {
				return failure
			}
			return original(a, r, proc, l)
		}
	}
	out, err := p.EvalProjection(input, proc)
	require.ErrorIs(t, err, failure)
	require.Nil(t, out)
	require.Equal(t, []int{0, 1}, order)
	out, err = p.EvalProjection(input, proc)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 0, 1, 3}, order)
	require.Same(t, out.Vecs[0], out.Vecs[2])
}
