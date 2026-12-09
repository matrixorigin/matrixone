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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// shareTestExecutors builds one fresh executor per expression.
func shareTestExecutors(t *testing.T, proc *process.Process, exprs []*plan.Expr) ([]ExpressionExecutor, []*ExpressionExecutor) {
	executors := make([]ExpressionExecutor, len(exprs))
	slots := make([]*ExpressionExecutor, len(exprs))
	for i, e := range exprs {
		ex, err := NewExpressionExecutor(proc, e)
		require.NoError(t, err)
		executors[i] = ex
	}
	for i := range executors {
		slots[i] = &executors[i]
	}
	return executors, slots
}

// shareTestStrings evaluates every root and renders each result row, so a
// shared evaluation can be compared with independent ones.
func shareTestStrings(t *testing.T, proc *process.Process, executors []ExpressionExecutor, input *batch.Batch) [][]string {
	out := make([][]string, len(executors))
	for i, ex := range executors {
		vec, err := ex.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		for row := 0; row < input.RowCount(); row++ {
			if vec.IsNull(uint64(row)) {
				out[i] = append(out[i], "NULL")
				continue
			}
			r := row
			if vec.IsConst() {
				r = 0
			}
			out[i] = append(out[i], vec.RowToString(r))
		}
	}
	return out
}

func int64ShareBatch(t *testing.T, proc *process.Process, cols [][]int64, nulls [][]bool) *batch.Batch {
	input := batch.NewWithSize(len(cols))
	for i, values := range cols {
		input.Vecs[i] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixedList(input.Vecs[i], values, nulls[i], proc.Mp()))
	}
	input.SetRowCount(len(cols[0]))
	return input
}

func TestShareCommonSubexpressions(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	col := func(i int32) *plan.Expr {
		return &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: i}}}
	}
	ab := func() *plan.Expr { return bindTestFunction(t, proc, "*", col(0), col(1)) }
	abc := func() *plan.Expr { return bindTestFunction(t, proc, "*", ab(), col(2)) }
	explicit := func() *plan.Expr {
		e := bindTestCast(t, proc, 0, col(0), types.New(types.T_decimal128, 20, 2))
		e.GetF().SyntaxExplicitCast = true
		return bindTestFunction(t, proc, "+", e, e)
	}
	exprs := []*plan.Expr{
		ab(), // 0: shared a*b
		bindTestFunction(t, proc, "+", ab(), col(2)), // 1: a*b inside
		abc(), // 2: shared (a*b)*c, holding a*b
		abc(), // 3: same as 2, freed
		bindTestFunction(t, proc, "coalesce", ab(), col(2)), // 4: a*b on a subset of rows
		bindTestFunction(t, proc, "+", col(0), col(2)),      // 5: unique
		explicit(), // 6: explicit casts evaluate per row
		explicit(), // 7
	}
	executors, slots := shareTestExecutors(t, proc, exprs)
	shared := ShareCommonSubexpressions(exprs, slots)
	require.NotNil(t, shared)
	require.Len(t, shared.states, 2)
	memo := func(ex ExpressionExecutor) *memoExpressionState {
		m, ok := ex.(*memoExpressionExecutor)
		require.True(t, ok, "%T", ex)
		return m.state
	}
	paramOf := func(ex ExpressionExecutor, i int) ExpressionExecutor {
		return ex.(*FunctionExpressionExecutor).parameterExecutor[i]
	}
	big, small := memo(executors[2]), memo(executors[0])
	require.Same(t, big, memo(executors[3]))
	require.Same(t, small, memo(paramOf(executors[1], 0)))
	// The kept occurrence of (a*b)*c shares its own a*b.
	require.Same(t, small, memo(paramOf(big.executor, 0)))
	require.IsType(t, &FunctionExpressionExecutor{}, paramOf(executors[4], 0))
	require.IsType(t, &FunctionExpressionExecutor{}, executors[5])
	require.IsType(t, &FunctionExpressionExecutor{}, executors[6])
	require.IsType(t, &FunctionExpressionExecutor{}, executors[7])

	reference, _ := shareTestExecutors(t, proc, exprs)
	for _, data := range []struct {
		cols  [][]int64
		nulls [][]bool
	}{
		{[][]int64{{1, 2, 3, 4}, {5, 6, 7, 8}, {0, 1, 0, 2}}, [][]bool{nil, nil, nil}},
		{[][]int64{{-3, 9}, {7, -1}, {4, 4}}, [][]bool{nil, {false, true}, {true, false}}},
	} {
		input := int64ShareBatch(t, proc, data.cols, data.nulls)
		shared.NewBatch()
		require.Equal(t, shareTestStrings(t, proc, reference, input), shareTestStrings(t, proc, executors, input))
		input.Clean(proc.Mp())
	}
	shared.ResetForNextQuery()
	for _, ex := range append(executors, reference...) {
		ex.Free()
	}
	require.Zero(t, proc.Mp().CurrNB())
}

func TestShareCommonSubexpressionsNothingShared(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	col := func(i int32) *plan.Expr {
		return &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: i}}}
	}
	ab := bindTestFunction(t, proc, "*", col(0), col(1))
	memoized := proto.Clone(ab).(*plan.Expr)
	memoized.AuxId = -1
	one := &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}}
	for name, exprs := range map[string][]*plan.Expr{
		"distinct":      {ab, bindTestFunction(t, proc, "+", col(0), col(1))},
		"planner memo":  {memoized, memoized},
		"no column":     {bindTestFunction(t, proc, "+", one, one), bindTestFunction(t, proc, "+", one, one)},
		"case branches": {bindTestFunction(t, proc, "coalesce", ab, col(2)), bindTestFunction(t, proc, "coalesce", ab, col(1))},
	} {
		executors, slots := shareTestExecutors(t, proc, exprs)
		require.Nil(t, ShareCommonSubexpressions(exprs, slots), name)
		for _, ex := range executors {
			ex.Free()
		}
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// TestShareCommonSubexpressionsDecimalChain shares revenue, x * (1 - y),
// between SUM(revenue) and SUM(revenue * (1 + z)): the shared executor and
// the chain reading it both run in int64, and every way of reading the two
// results agrees with independent evaluation, including a chunk that leaves
// int64 and a batch with a NULL.
func TestShareCommonSubexpressionsDecimalChain(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	exprs := []*plan.Expr{mulSubTestPlan(t, proc, false), decimalChargeTestPlan(t, proc)}
	executors, slots := shareTestExecutors(t, proc, exprs)
	shared := ShareCommonSubexpressions(exprs, slots)
	require.NotNil(t, shared)
	require.Len(t, shared.states, 1)
	shared.Specialize(FuseDecimalAggregateArgument)
	for i := range executors {
		executors[i] = FuseDecimalAggregateArgument(exprs[i], executors[i])
	}
	revenue, ok := shared.states[0].executor.(*decimalChainExecutor)
	require.True(t, ok, "%T", shared.states[0].executor)
	require.NotNil(t, revenue.narrow)
	charge, ok := executors[1].(*decimalChainExecutor)
	require.True(t, ok, "%T", executors[1])
	require.NotNil(t, charge.narrow)
	require.Len(t, charge.nodes, 2)
	reference, _ := shareTestExecutors(t, proc, exprs)

	const rows = 2*decimalChainRows + 9
	decimalBatch := func(wide, null bool) *batch.Batch {
		input := batch.NewWithSize(3)
		for col := range 3 {
			input.Vecs[col] = vector.NewVec(types.New(types.T_decimal64, 15, 2), proc.Mp())
			for row := 0; row < rows; row++ {
				v := int64((row*7919+col*104729)%200001) - 100000
				if wide && row == decimalChainRows+3 {
					v = 999_999_999_999_999 * int64(1-col%2*2)
				}
				isNull := null && col == 2 && row == 5
				require.NoError(t, vector.AppendFixed(input.Vecs[col], types.Decimal64(v), isNull, proc.Mp()))
			}
		}
		input.SetRowCount(rows)
		return input
	}
	for _, tc := range []struct {
		name       string
		wide, null bool
		narrowOK   bool
	}{
		{"int64", false, false, true},
		{"wide chunk", true, false, false},
		{"null", false, true, false},
	} {
		input := decimalBatch(tc.wide, tc.null)
		want := shareTestStrings(t, proc, reference, input)
		// Read as int64 first, as SUM does, then as vectors.
		shared.NewBatch()
		narrow := make([][]int64, 0, len(executors))
		for _, ex := range executors {
			vals, ok, err := ex.(NarrowDecimalEvaluator).EvalNarrow(proc, []*batch.Batch{input})
			require.NoError(t, err)
			if tc.name == "null" && ex == executors[0] {
				// revenue does not read z, which holds the NULL.
				require.True(t, ok)
			} else {
				require.Equal(t, tc.narrowOK, ok, tc.name)
			}
			narrow = append(narrow, append([]int64(nil), vals...))
		}
		require.Equal(t, want, shareTestStrings(t, proc, executors, input), tc.name)
		for i, vals := range narrow {
			if vals == nil {
				continue
			}
			scale := exprs[i].Typ.Scale
			for row, v := range vals {
				got := types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}.Format(scale)
				require.Equal(t, want[i][row], got, "%s root %d row %d", tc.name, i, row)
			}
		}
		// Vectors only.
		shared.NewBatch()
		require.Equal(t, want, shareTestStrings(t, proc, executors, input), tc.name)
		input.Clean(proc.Mp())
	}
	for _, ex := range append(executors, reference...) {
		ex.Free()
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// A shared executor fused for an aggregate argument stays row-aligned for a
// generic parent evaluating a partial selection.
func TestSharedFusedExecutorRowAligned(t *testing.T) {
	chain := &decimalChainExecutor{root: &FunctionExpressionExecutor{}}
	state := &memoExpressionState{executor: chain, refs: 1}
	require.True(t, isRowAlignedExpressionExecutor(&memoExpressionExecutor{state: state}))
}
