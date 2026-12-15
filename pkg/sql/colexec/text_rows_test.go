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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestSelectedTextRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	before := mp.CurrNB()
	defer func() { require.Equal(t, before, mp.CurrNB()) }()
	text := types.New(types.T_varchar, 128, 0)
	binary := types.New(types.T_varbinary, 128, 0)
	column := func(typ types.Type, pos int32) *plan.Expr {
		return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	source := bindTestFunction(t, proc, "coalesce", bindTestCast(t, proc, 0, column(text, 0), binary), column(binary, 1))
	source.AuxId = -1
	fn := func(name string, args ...*plan.Expr) *plan.Expr { return bindTestFunction(t, proc, name, args...) }
	// Read the same memo through both a forwarder and a length expression.
	value := fn("left", fn("upper", source), fn("char_length", source))
	exec, err := NewExpressionExecutor(proc, value)
	require.NoError(t, err)
	defer exec.Free()
	input := batch.NewWithSize(2)
	defer input.Clean(mp)
	long := strings.Repeat("中a", 10)
	input.Vecs[0] = testutil.MakeVarcharVector([]string{"中a", "", long, "", ""}, []uint64{1, 3, 4}, mp)
	input.Vecs[1] = testutil.MakeVarcharVector([]string{"xy", "中a", "xy", "", long}, []uint64{3}, mp)
	input.Vecs[1].SetType(binary)
	input.SetRowCount(5)
	for round, sel := range [][]bool{nil, {false, true, true, true, false}, {true, false, true, false, false}, {false, true, false, false, true}, nil} {
		mask := boolSelection(sel)
		if mask != nil {
			defer mask.Free()
		}
		out, err := exec.Eval(proc, []*batch.Batch{input}, mask)
		require.NoError(t, err)
		require.Equal(t, types.T_varbinary, out.GetType().Oid)
		for i, want := range []string{"中a", "中a", long, "", long} {
			if i == 3 || sel != nil && !sel[i] {
				require.True(t, out.IsNull(uint64(i)))
				continue
			}
			require.Equal(t, want, out.GetStringAt(i))
		}
		if round == 2 {
			exec.ResetForNextQuery()
		}
	}
	// A real declaration or an all-binary source stays on the original path.
	for _, arg := range []*plan.Expr{column(binary, 1), bindTestCast(t, proc, 1, source, binary)} {
		length, err := NewExpressionExecutor(proc, fn("char_length", arg))
		require.NoError(t, err)
		defer length.Free()
		root := length
		if memo, ok := length.(*memoRootExpressionExecutor); ok {
			root = memo.executor
		}
		require.Nil(t, root.(*FunctionExpressionExecutor).textRows)
		out, err := length.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, int64(4), vector.GetFixedAtNoTypeCheck[int64](out, 1))
		if arg.GetF() != nil {
			require.Equal(t, int64(4), vector.GetFixedAtNoTypeCheck[int64](out, 0))
		}
	}
}

func TestSelectedTextFoldBroadcast(t *testing.T) {
	proc := testutil.NewProcess(t)
	binary := types.New(types.T_varbinary, 32, 0)
	text := bindTestCast(t, proc, 0, binaryLiteralTestText("中a", false), binary)
	bytes := bindTestCast(t, proc, 1, binaryLiteralTestText("中a", false), binary)
	for _, tc := range []struct {
		arg  *plan.Expr
		want string
	}{{text, "中"}, {bytes, "\xe4"}} {
		source := bindTestFunction(t, proc, "coalesce", tc.arg, bytes)
		left := bindTestFunction(t, proc, "left", source, makePlan2Int64ConstExprWithType(1))
		exec, err := NewExpressionExecutor(proc, left)
		require.NoError(t, err)
		defer exec.Free()
		b := batch.NewWithSize(0)
		b.SetRowCount(65)
		out, err := exec.Eval(proc, []*batch.Batch{b}, nil)
		require.NoError(t, err)
		require.True(t, out.IsConst())
		require.Equal(t, tc.want, out.GetStringAt(64))
		r, _ := executorTextRows(exec)
		require.Equal(t, tc.arg == text, r.contains(64))
	}
}

// Force a bounded binary result wrapper. The text kernel can emit more
// than MaxVarcharLen bytes even though the character count fits.
func TestSelectedTextOutputCapacity(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.New(types.T_varbinary, types.MaxVarcharLen, 0)
	text := bindTestCast(t, proc, 0, binaryLiteralTestText("中a", false), typ)
	bin := bindTestCast(t, proc, 1, binaryLiteralTestText("中a", false), typ)
	source := bindTestFunction(t, proc, "coalesce", text, bin)
	one := makePlan2Int64ConstExprWithType(1)
	const count = 24000
	large := strings.Repeat("中", count)
	for _, name := range []string{"rpad", "lpad", "insert"} {
		t.Run(name, func(t *testing.T) {
			var expr *plan.Expr
			var want string
			if name == "insert" {
				expr = bindTestFunction(t, proc, name, source, one, one, binaryLiteralTestText(large, false))
				want = large + "a"
			} else {
				expr = bindTestFunction(t, proc, name, source, makePlan2Int64ConstExprWithType(count+2), binaryLiteralTestText("中", false))
				want = "中a" + large
				if name == "lpad" {
					want = large + "中a"
				}
			}
			expr.Typ = typ.PlanType()
			exec, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer exec.Free()
			out, err := exec.Eval(proc, nil, nil)
			require.NoError(t, err)
			require.Equal(t, types.T_varbinary, out.GetType().Oid)
			require.False(t, out.IsNull(0))
			require.Equal(t, want, out.GetStringAt(0))
			r, _ := executorTextRows(exec)
			require.Equal(t, name != "lpad", r.contains(0))
		})
	}
}

func TestTextRowsProjectionRoundTrip(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	before := mp.CurrNB()
	defer func() { require.Equal(t, before, mp.CurrNB()) }()
	col := func(typ types.Type, pos int32) *plan.Expr {
		return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	bin := types.New(types.T_varbinary, 20, 0)
	text := bindTestCast(t, proc, 0, col(types.T_varchar.ToType(), 0), bin)
	value := bindTestFunction(t, proc, "coalesce", text, col(bin, 1))
	one := makePlan2Int64ConstExprWithType(1)
	repeat := bindTestFunction(t, proc, "repeat", value, one)
	hidden := makePlan2BoolConstExprWithType(false)
	sibling := col(types.T_bool.ToType(), 0)
	sibling.GetCol().RelPos = function.TextRowsRef
	hidden.PreparedNumeric = &plan.PreparedNumericMetadata{StringDomainSource: sibling}
	execs, _, err := NewProjectionExecutors(proc, []*plan.Expr{repeat, hidden}, nil)
	require.NoError(t, err)
	for _, e := range execs {
		defer e.Free()
	}
	// Count the actual kernel work. Reading the mask must never re-enter
	// REPEAT, even if it has non-deterministic arguments.
	producer := execs[0].(*FunctionExpressionExecutor)
	run := producer.evalFn
	var rows int
	producer.evalFn = func(args []*vector.Vector, out vector.FunctionResultWrapper, p *process.Process, n int) error {
		rows += n
		return run(args, out, p, n)
	}
	const n = 129
	input := batch.NewWithSize(2)
	defer input.Clean(mp)
	values := make([]string, n)
	for i := range values {
		values[i] = "中a"
	}
	input.Vecs[0] = testutil.MakeVarcharVector(values, []uint64{0, 63, 64, 128}, mp)
	input.Vecs[1] = testutil.MakeVarcharVector(values, []uint64{128}, mp)
	input.Vecs[1].SetType(bin)
	input.SetRowCount(n)
	projected := batch.NewWithSize(2)
	projected.SetRowCount(n)
	for i, e := range execs {
		projected.Vecs[i], err = e.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
	}
	require.Equal(t, n, rows)
	data, err := projected.MarshalBinary()
	require.NoError(t, err)
	var decoded batch.Batch
	require.NoError(t, decoded.UnmarshalBinaryWithAnyMp(data, mp))
	defer decoded.Clean(mp)
	src := col(*decoded.Vecs[0].GetType(), 0)
	mask := col(types.T_bool.ToType(), 1)
	mask.GetCol().RelPos = function.TextRowsRef
	src.PreparedNumeric = &plan.PreparedNumericMetadata{StringDomainSource: mask}
	left := bindTestFunction(t, proc, "left", src, one)
	consumer, err := NewExpressionExecutor(proc, left)
	require.NoError(t, err)
	defer consumer.Free()
	out, err := consumer.Eval(proc, []*batch.Batch{&decoded}, nil)
	require.NoError(t, err)
	for i := range values {
		switch i {
		case 0, 63, 64:
			require.Equal(t, "\xe4", out.GetStringAt(i))
		case 128:
			require.True(t, out.IsNull(uint64(i)))
		default:
			require.Equal(t, "中", out.GetStringAt(i))
		}
	}

	// Dependent execution captures one row of the same projection.
	p, allocation, _ := dependentTestAllocation(t)
	program, err := CompileDependentExpressions(p.Ctx, []*plan.Expr{left})
	require.NoError(t, err)
	budget, err := p.GetExecutionResourceBudget()
	require.NoError(t, err)
	for i, want := range []string{"\xe4", "中"} {
		frame, err := program.NewFrame(p, []DependentInput{{Batch: &decoded, Row: i}}, nil, allocation)
		require.NoError(t, err)
		defer frame.Close()
		_, task, err := frame.ValueOrTask(0)
		require.NoError(t, err)
		require.NoError(t, vm.RunContinuation(p.Ctx, budget, task, nil))
		value, err := frame.Value(0)
		require.NoError(t, err)
		require.Equal(t, want, value.GetStringAt(0))
		frame.Close()
	}
	require.Zero(t, budget.Used())
}

func TestTextKernelRestoresBinaryArgument(t *testing.T) {
	proc := testutil.NewProcess(t)
	literal, err := NewExpressionExecutor(proc, binaryLiteralTestText("a", true))
	require.NoError(t, err)
	defer literal.Free()
	input, err := literal.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	args := []*vector.Vector{input}
	out := vector.NewFunctionResultWrapper(types.T_varbinary.ToType(), proc.Mp())
	defer out.Free()
	require.NoError(t, out.PreExtendAndReset(1))
	typ := *out.GetResultVector().GetType()
	e := &FunctionExpressionExecutor{
		parameterExecutor: []ExpressionExecutor{literal},
		parameterResults:  args,
	}
	e.publishArgumentIsBin(out)
	require.True(t, out.ArgumentIsBin(0))
	for _, failure := range []error{errors.New("kernel failure"), nil} {
		e.evalFn = func(params []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, n int) error {
			require.False(t, result.ArgumentIsBin(0))
			require.NotSame(t, input, params[0])
			require.Equal(t, types.T_varchar, result.GetResultVector().GetType().Oid)
			return failure
		}
		require.ErrorIs(t, e.runTextKernel(args, out, proc, 1), failure)
		require.True(t, e.argumentIsBin[0])
		require.True(t, out.ArgumentIsBin(0))
		require.Same(t, input, args[0])
		require.Equal(t, typ, *out.GetResultVector().GetType())
	}
}
