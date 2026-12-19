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
	"slices"
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// valueCallTestPick is f(x).k of a Starlark function of one bigint that
// returns (a * 10, a + 1). The handler fails on NULL, so a test sees any
// evaluation of a NULL row.
func valueCallTestPick(t *testing.T, k int32) *plan.Expr {
	t.Helper()
	body := starlarkudf.NewBody("", "def main(a): return (a * 10, a + 1)")
	body.Returns = []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.T_int64.ToType()),
	}
	raw, err := starlarkudf.EncodeBody(body)
	require.NoError(t, err)
	i64 := types.T_int64.ToType().PlanType()
	return &plan.Expr{
		Typ: i64,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STARLARK_UDF, 0), ObjName: "__mo_starlark_udf"},
			Args: []*plan.Expr{{Typ: i64, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}},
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

func valueCallTestColumn() *plan.Expr {
	return &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
}

// valueCallCounter counts what the shared evaluations of an executor tree
// do: evaluations, the rows each evaluated, and argument evaluations.
type valueCallCounter struct {
	evals int
	rows  []int
	// inputs are the values of x each evaluation read, in order.
	inputs    []int64
	arguments int
}

type countingArgumentExecutor struct {
	ExpressionExecutor
	counter *valueCallCounter
}

func (e *countingArgumentExecutor) Eval(proc *process.Process, batches []*batch.Batch, sel *bitmap.Bitmap) (*vector.Vector, error) {
	e.counter.arguments++
	return e.ExpressionExecutor.Eval(proc, batches, sel)
}

func valueCallStates(executor ExpressionExecutor, states map[*valueCallState]bool) {
	switch e := executor.(type) {
	case *memoRootExpressionExecutor:
		valueCallStates(e.executor, states)
	case *valuePickExecutor:
		if !states[e.state] {
			states[e.state] = true
			valueCallStates(e.state.leader, states)
		}
	case *FunctionExpressionExecutor:
		for _, p := range e.parameterExecutor {
			valueCallStates(p, states)
		}
	}
}

// countValueCalls instruments the shared evaluations of executors; every
// value pick in them must be shared. With arguments, it counts the
// evaluations of their argument x too; its counting executor is not
// row-aligned, so only for evaluations of every row.
func countValueCalls(t *testing.T, arguments bool, executors ...ExpressionExecutor) *valueCallCounter {
	t.Helper()
	states := make(map[*valueCallState]bool)
	for _, e := range executors {
		valueCallStates(e, states)
	}
	require.NotEmpty(t, states)
	counter := &valueCallCounter{}
	for state := range states {
		eval := state.leader.evalFn
		state.leader.evalFn = func(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
			counter.evals++
			counter.rows = append(counter.rows, length)
			counter.inputs = append(counter.inputs, vector.MustFixedColNoTypeCheck[int64](params[0])[:length]...)
			return eval(params, result, proc, length)
		}
		if arguments {
			state.leader.parameterExecutor[0] = &countingArgumentExecutor{ExpressionExecutor: state.leader.parameterExecutor[0], counter: counter}
		}
	}
	return counter
}

func valueCallTestBatch(t *testing.T, proc *process.Process, values []int64, nulls []bool) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], values, nulls, proc.Mp()))
	bat.SetRowCount(len(values))
	return bat
}

// refill gives bat new contents, as an operator reusing its batch does.
func refill(t *testing.T, proc *process.Process, bat *batch.Batch, values []int64) {
	t.Helper()
	bat.Vecs[0].CleanOnlyData()
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], values, nil, proc.Mp()))
	bat.SetRowCount(len(values))
}

func int64sOf(t *testing.T, v *vector.Vector) []any {
	t.Helper()
	out := make([]any, v.Length())
	for i := range out {
		if v.IsNull(uint64(i)) {
			out[i] = nil
		} else {
			out[i] = vector.GetFixedAtNoTypeCheck[int64](v, i)
		}
	}
	return out
}

// f(x).1 + f(x).2 in one root evaluates f and x once per batch, and a reused
// batch with new contents is evaluated again.
func TestValueCallSharedInRoot(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	expr := dependentFunction(t, proc, "+", valueCallTestPick(t, 1), valueCallTestPick(t, 2))
	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	counter := countValueCalls(t, true, executor)
	bat := valueCallTestBatch(t, proc, []int64{1, 2, 3}, nil)
	for i, values := range [][]int64{{1, 2, 3}, {4, 5, 6}, {7, 8}} {
		if i == 2 {
			executor.ResetForNextQuery()
		}
		refill(t, proc, bat, values)
		v, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		want := make([]any, len(values))
		for j, x := range values {
			want[j] = x*10 + x + 1
		}
		require.Equal(t, want, int64sOf(t, v))
		require.Equal(t, i+1, counter.evals)
		require.Equal(t, i+1, counter.arguments)
	}
	executor.Free()
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// select f(x).1, f(x).2, f(x).1: one evaluation per batch across the list.
func TestValueCallSharedInProjection(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	projection := &Projection{ProjectList: []*plan.Expr{valueCallTestPick(t, 1), valueCallTestPick(t, 2), valueCallTestPick(t, 1)}}
	require.NoError(t, projection.PrepareProjection(proc))
	counter := countValueCalls(t, true, projection.ProjectExecutors...)
	bat := valueCallTestBatch(t, proc, nil, nil)
	for i, values := range [][]int64{{1, 2}, {3, 4, 5}} {
		if i == 1 {
			projection.ResetProjection(proc)
		}
		refill(t, proc, bat, values)
		out, err := projection.EvalProjection(bat, proc)
		require.NoError(t, err)
		for j, x := range values {
			require.Equal(t, x*10, vector.GetFixedAtNoTypeCheck[int64](out.Vecs[0], j))
			require.Equal(t, x+1, vector.GetFixedAtNoTypeCheck[int64](out.Vecs[1], j))
			require.Equal(t, x*10, vector.GetFixedAtNoTypeCheck[int64](out.Vecs[2], j))
		}
		require.Equal(t, i+1, counter.evals)
		require.Equal(t, i+1, counter.arguments)
	}
	projection.FreeProjection(proc)
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

func valueCallTestCase(t *testing.T, proc *process.Process, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	return dependentFunction(t, proc, "case", args...)
}

// Under CASE, a request for a subset of the evaluated rows reuses them, one
// with other rows evaluates those rows alone, and no NULL row (which the
// handler fails on) is evaluated.
func TestValueCallSubsets(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	x := valueCallTestColumn()
	cases := []struct {
		name  string
		expr  *plan.Expr
		evals []int
		// inputs: the x each round evaluates, each row once
		inputs []int64
		want   []any
	}{
		{
			// x is not null: both picks under one selection, NULL rows skipped
			name: "one branch",
			expr: valueCallTestCase(t, proc,
				dependentFunction(t, proc, "isnotnull", x),
				dependentFunction(t, proc, "+", valueCallTestPick(t, 1), valueCallTestPick(t, 2))),
			evals:  []int{3},
			inputs: []int64{1, 2, 3},
			want:   []any{12, nil, 23, nil, 34},
		},
		{
			// disjoint branches: the second evaluates its own rows, and the
			// first branch's result stays intact for CASE
			name: "disjoint",
			expr: valueCallTestCase(t, proc,
				dependentFunction(t, proc, ">", x, dependentInt(2)),
				valueCallTestPick(t, 1),
				dependentFunction(t, proc, "isnotnull", x),
				valueCallTestPick(t, 2)),
			evals:  []int{1, 2},
			inputs: []int64{3, 1, 2},
			want:   []any{2, nil, 3, nil, 30},
		},
		{
			// overlapping requests: the second evaluates only the rows the
			// first did not, and reads the first's results for the others
			name: "overlap",
			expr: dependentFunction(t, proc, "+",
				valueCallTestCase(t, proc, dependentFunction(t, proc, ">", x, dependentInt(2)), valueCallTestPick(t, 1)),
				valueCallTestCase(t, proc, dependentFunction(t, proc, "isnotnull", x), valueCallTestPick(t, 2))),
			evals:  []int{1, 2},
			inputs: []int64{3, 1, 2},
			want:   []any{nil, nil, nil, nil, 34},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			executor, err := NewExpressionExecutor(proc, c.expr)
			require.NoError(t, err)
			counter := countValueCalls(t, false, executor)
			bat := valueCallTestBatch(t, proc, []int64{1, 0, 2, 0, 3}, []bool{false, true, false, true, false})
			for round := 1; round <= 2; round++ {
				v, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
				require.NoError(t, err)
				want := make([]any, len(c.want))
				for i, w := range c.want {
					if w != nil {
						want[i] = int64(w.(int))
					}
				}
				require.Equal(t, want, int64sOf(t, v))
				require.Equal(t, round*len(c.evals), counter.evals)
				require.Equal(t, c.evals, counter.rows[(round-1)*len(c.evals):])
				require.Equal(t, c.inputs, counter.inputs[(round-1)*len(c.inputs):])
			}
			executor.Free()
			bat.Clean(proc.Mp())
		})
	}

	// subset: CASE WHEN x > 0 THEN (CASE WHEN f(x).1 > 15 THEN f(x).2 END) END
	expr := valueCallTestCase(t, proc,
		dependentFunction(t, proc, ">", x, dependentInt(0)),
		valueCallTestCase(t, proc,
			dependentFunction(t, proc, ">", valueCallTestPick(t, 1), dependentInt(15)),
			valueCallTestPick(t, 2)))
	executor, err := NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	counter := countValueCalls(t, false, executor)
	bat := valueCallTestBatch(t, proc, []int64{1, 0, 2, 3}, []bool{false, true, false, false})
	v, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, []any{nil, nil, int64(3), int64(4)}, int64sOf(t, v))
	require.Equal(t, 1, counter.evals)
	require.Equal(t, []int{3}, counter.rows)
	executor.Free()
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// A non-deterministic function: the picks of a row come from one call.
func TestValueCallNonDeterministic(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	projection := &Projection{ProjectList: []*plan.Expr{
		dependentFunction(t, proc, "-", valueCallTestPick(t, 1), valueCallTestPick(t, 2)),
		valueCallTestPick(t, 2),
	}}
	require.NoError(t, projection.PrepareProjection(proc))
	states := make(map[*valueCallState]bool)
	for _, e := range projection.ProjectExecutors {
		valueCallStates(e, states)
	}
	require.Len(t, states, 1)
	calls := int64(0)
	for state := range states {
		eval := state.leader.evalFn
		// every value of call n is n: different calls disagree
		state.leader.evalFn = func(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
			if err := eval(params, result, proc, length); err != nil {
				return err
			}
			calls++
			for i := range state.types {
				vec := result.GetResultVector()
				if i != state.pick {
					vec = state.call.Result(i)
				}
				for j := range length {
					vector.SetFixedAtNoTypeCheck(vec, j, calls)
				}
			}
			return nil
		}
	}
	bat := valueCallTestBatch(t, proc, []int64{1, 2, 3}, nil)
	for round := int64(1); round <= 3; round++ {
		out, err := projection.EvalProjection(bat, proc)
		require.NoError(t, err)
		require.Equal(t, []any{int64(0), int64(0), int64(0)}, int64sOf(t, out.Vecs[0]))
		require.Equal(t, []any{round, round, round}, int64sOf(t, out.Vecs[1]))
	}
	projection.FreeProjection(proc)
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// select case when x > 2 then f(x).1 end, f(x).2 with a non-deterministic
// f: the second pick evaluates only the rows the first did not, so each row
// is evaluated once and its picks agree.
func TestValueCallProjectionEvaluatesRowsOnce(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	x := valueCallTestColumn()
	projection := &Projection{ProjectList: []*plan.Expr{
		valueCallTestCase(t, proc, dependentFunction(t, proc, ">", x, dependentInt(2)), valueCallTestPick(t, 1)),
		valueCallTestPick(t, 2),
	}}
	require.NoError(t, projection.PrepareProjection(proc))
	counter := countValueCalls(t, false, projection.ProjectExecutors...)
	states := make(map[*valueCallState]bool)
	for _, e := range projection.ProjectExecutors {
		valueCallStates(e, states)
	}
	require.Len(t, states, 1)
	calls := int64(0)
	for state := range states {
		eval := state.leader.evalFn
		// every value of call n is n
		state.leader.evalFn = func(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
			if err := eval(params, result, proc, length); err != nil {
				return err
			}
			calls++
			for i := range state.types {
				vec := result.GetResultVector()
				if i != state.pick {
					vec = state.call.Result(i)
				}
				for j := range length {
					require.NoError(t, vector.SetFixedAtNoTypeCheck(vec, j, calls))
				}
			}
			return nil
		}
	}
	bat := valueCallTestBatch(t, proc, []int64{1, 2, 3, 4}, nil)
	for round := int64(0); round < 2; round++ {
		out, err := projection.EvalProjection(bat, proc)
		require.NoError(t, err)
		first, second := 2*round+1, 2*round+2
		require.Equal(t, []any{nil, nil, first, first}, int64sOf(t, out.Vecs[0]))
		require.Equal(t, []any{second, second, first, first}, int64sOf(t, out.Vecs[1]))
	}
	require.Equal(t, []int{2, 2, 2, 2}, counter.rows)
	require.Equal(t, []int64{3, 4, 1, 2, 3, 4, 1, 2}, counter.inputs)
	projection.FreeProjection(proc)
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// NewFilterExecutors shares the picks across a filter's predicates: under
// the narrowing masks of the selection path they evaluate once; after a
// compaction (NewBatch) they evaluate the surviving rows again.
func TestValueCallSharedInFilter(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	x := valueCallTestColumn()
	exprs := []*plan.Expr{
		dependentFunction(t, proc, "isnotnull", x),
		dependentFunction(t, proc, ">", valueCallTestPick(t, 1), dependentInt(10)),
		dependentFunction(t, proc, "<", valueCallTestPick(t, 2), dependentInt(5)),
	}
	executors, picks, err := NewFilterExecutors(proc, exprs, nil, false)
	require.NoError(t, err)
	require.NotNil(t, picks)
	counter := countValueCalls(t, false, executors...)
	bat := valueCallTestBatch(t, proc, []int64{1, 0, 2, 3, 4}, []bool{false, true, false, false, false})

	// selection path: each predicate sees the rows the earlier ones kept
	picks.NewBatch()
	var rows bitmap.Bitmap
	var mask *bitmap.Bitmap
	for _, e := range executors {
		v, err := e.Eval(proc, []*batch.Batch{bat}, mask)
		require.NoError(t, err)
		var keep bitmap.Bitmap
		require.NoError(t, keep.InitWithSize(int64(bat.RowCount()), proc.Mp()))
		for i, b := range vector.MustFixedColNoTypeCheck[bool](v)[:bat.RowCount()] {
			if b && !v.IsNull(uint64(i)) && (mask == nil || mask.Contains(uint64(i))) {
				keep.Add(uint64(i))
			}
		}
		require.NoError(t, rows.InitWith(&keep, proc.Mp()))
		keep.Free()
		mask = &rows
	}
	require.Equal(t, 1, counter.evals)
	require.Equal(t, []int64{1, 2, 3, 4}, counter.inputs)
	// x = 2: (20, 3) and x = 3: (30, 4)
	require.Equal(t, 2, rows.Count())
	require.True(t, rows.Contains(2) && rows.Contains(3))
	rows.Free()

	// a new batch evaluates again
	picks.NewBatch()
	_, err = executors[1].Eval(proc, []*batch.Batch{bat}, nil)
	require.Error(t, err) // f fails on the NULL row the first predicate would drop
	for _, e := range executors {
		e.Free()
	}
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// The compacting filter path: after a predicate drops rows, the picks'
// results are compacted with the batch, so the later predicates read them
// and f runs once per row.
func TestValueCallFilterCompaction(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	exprs := []*plan.Expr{
		dependentFunction(t, proc, ">", valueCallTestPick(t, 1), dependentInt(10)),
		valueCallTestPick(t, 2),
	}
	executors, picks, err := NewFilterExecutors(proc, exprs, nil, false)
	require.NoError(t, err)
	counter := countValueCalls(t, false, executors...)
	bat := valueCallTestBatch(t, proc, []int64{1, 2, 3, 4}, nil)
	for round := 1; round <= 2; round++ {
		picks.NewBatch()
		v, err := executors[0].Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		var rows bitmap.Bitmap
		require.NoError(t, rows.InitWithBools(vector.MustFixedColNoTypeCheck[bool](v)[:4], nil, proc.Mp()))
		compacted := batch.NewWithSize(1)
		compacted.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, compacted.Vecs[0].UnionByMask(bat.Vecs[0], &rows, proc.Mp()))
		compacted.SetRowCount(rows.Count())
		require.NoError(t, picks.Compact(&rows))
		rows.Free()
		v, err = executors[1].Eval(proc, []*batch.Batch{compacted}, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(3), int64(4), int64(5)}, int64sOf(t, v))
		require.Equal(t, round, counter.evals)
		compacted.Clean(proc.Mp())
	}
	require.Equal(t, []int64{1, 2, 3, 4, 1, 2, 3, 4}, counter.inputs)
	for _, e := range executors {
		e.Free()
	}
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// An owner that compacts its batch between roots, as a callback table
// function does when some invocations end, keeps one evaluation of f per
// batch with SharedSubexpressions.Compact, and the shared subexpression
// x + 1 is evaluated again on the compacted rows.
func TestSharedSubexpressionsCompact(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	exprs := []*plan.Expr{
		dependentFunction(t, proc, "and",
			dependentFunction(t, proc, ">", valueCallTestPick(t, 1), dependentInt(10)),
			dependentFunction(t, proc, ">", dependentFunction(t, proc, "+", valueCallTestColumn(), dependentInt(1)), dependentInt(0))),
		valueCallTestPick(t, 2),
		dependentFunction(t, proc, "+", valueCallTestColumn(), dependentInt(1)),
	}
	picks := BindValuePicks(exprs...)
	executors, err := NewExpressionExecutorsSharingValues(proc, exprs, nil, picks)
	require.NoError(t, err)
	slots := make([]*ExpressionExecutor, len(executors))
	for i := range executors {
		slots[i] = &executors[i]
	}
	shared := ShareCommonSubexpressions(exprs, slots).WithValuePicks(picks)
	require.NotNil(t, shared)
	require.NotEmpty(t, shared.states)
	counter := countValueCalls(t, false, executors...)
	bat := valueCallTestBatch(t, proc, []int64{1, 2, 3, 4}, nil)
	for round := 1; round <= 2; round++ {
		shared.NewBatch()
		v, err := executors[0].Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		var rows bitmap.Bitmap
		require.NoError(t, rows.InitWithBools(vector.MustFixedColNoTypeCheck[bool](v)[:4], nil, proc.Mp()))
		compacted := batch.NewWithSize(1)
		compacted.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, compacted.Vecs[0].UnionByMask(bat.Vecs[0], &rows, proc.Mp()))
		compacted.SetRowCount(rows.Count())
		require.NoError(t, shared.Compact(&rows))
		rows.Free()
		v, err = executors[1].Eval(proc, []*batch.Batch{compacted}, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(3), int64(4), int64(5)}, int64sOf(t, v))
		v, err = executors[2].Eval(proc, []*batch.Batch{compacted}, nil)
		require.NoError(t, err)
		require.Equal(t, []any{int64(3), int64(4), int64(5)}, int64sOf(t, v))
		require.Equal(t, round, counter.evals)
		compacted.Clean(proc.Mp())
	}
	require.Equal(t, []int64{1, 2, 3, 4, 1, 2, 3, 4}, counter.inputs)
	shared.ResetForNextQuery()
	for _, e := range executors {
		e.Free()
	}
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// A group's keys and aggregate arguments, lists built with one ValuePicks,
// evaluate f once per batch: group by f(x).1, f(x).2 with count(distinct
// f(x).*).
func TestValueCallSharedAcrossLists(t *testing.T) {
	proc := testutil.NewProcess(t)
	before := proc.Mp().CurrNB()
	keys := []*plan.Expr{valueCallTestPick(t, 1), valueCallTestPick(t, 2)}
	args := []*plan.Expr{valueCallTestPick(t, 1), valueCallTestPick(t, 2)}
	picks := BindValuePicks(append(slices.Clone(keys), args...)...)
	keyEval, err := MakeEvalVectorSharingValues(proc, keys, nil, picks)
	require.NoError(t, err)
	argEval, err := MakeEvalVectorSharingValues(proc, args, nil, picks)
	require.NoError(t, err)
	counter := countValueCalls(t, true, append(slices.Clone(keyEval.Executor), argEval.Executor...)...)
	bat := valueCallTestBatch(t, proc, nil, nil)
	for round, values := range [][]int64{{1, 2}, {3}} {
		refill(t, proc, bat, values)
		picks.NewBatch()
		for _, e := range append(slices.Clone(keyEval.Executor), argEval.Executor...) {
			v, err := e.Eval(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			require.Equal(t, len(values), v.Length())
		}
		require.Equal(t, round+1, counter.evals)
		require.Equal(t, round+1, counter.arguments)
	}
	keyEval.Free()
	argEval.Free()
	bat.Clean(proc.Mp())
	require.Equal(t, before, proc.Mp().CurrNB())
}

// Picks whose arguments call a volatile function are separate calls; so is
// a pick whose arguments hold another pick (a script call is volatile).
func TestValueCallVolatileArguments(t *testing.T) {
	proc := testutil.NewProcess(t)
	withArg := func(k int32, arg *plan.Expr) *plan.Expr {
		e := valueCallTestPick(t, k)
		e.GetF().Args[0] = arg
		return e
	}
	rand := dependentFunction(t, proc, "rand")
	require.Nil(t, bindValueCalls(nil, withArg(1, rand), withArg(2, rand)))
	inner1, inner2 := valueCallTestPick(t, 1), valueCallTestPick(t, 1)
	outer1, outer2 := withArg(1, inner1), withArg(2, inner2)
	groups := bindValueCalls(nil, outer1, outer2)
	require.Len(t, groups, 2)
	require.NotNil(t, groups[inner1.GetF()])
	require.Nil(t, groups[outer1.GetF()])
}

// The shared results allocate from the expression's allocation, not the
// process's pool.
func TestValueCallAllocation(t *testing.T) {
	proc := testutil.NewProcess(t)
	allocation := mpool.MustNewZero()
	bat := valueCallTestBatch(t, proc, []int64{1, 2, 3}, nil)
	before := proc.Mp().CurrNB()
	expr := dependentFunction(t, proc, "+", valueCallTestPick(t, 1), valueCallTestPick(t, 2))
	executor, err := NewExpressionExecutorWithAllocation(proc, expr, allocation)
	require.NoError(t, err)
	for _, sel := range []*bitmap.Bitmap{nil, boolSelection([]bool{true, false, true})} {
		v, err := executor.Eval(proc, []*batch.Batch{bat}, sel)
		require.NoError(t, err)
		require.Equal(t, int64(12), vector.GetFixedAtNoTypeCheck[int64](v, 0))
		require.Equal(t, before, proc.Mp().CurrNB())
		require.NotZero(t, allocation.CurrNB())
	}
	executor.Free()
	require.Zero(t, allocation.CurrNB())
	bat.Clean(proc.Mp())
}

// Picks of different calls, or of one call in different roots, are not
// shared; a lone pick is a plain function executor.
func TestValueCallGrouping(t *testing.T) {
	proc := testutil.NewProcess(t)
	other := valueCallTestPick(t, 2)
	other.GetF().Args[0] = dependentInt(5)
	groups := bindValueCalls(nil, dependentFunction(t, proc, "+", valueCallTestPick(t, 1), other))
	require.Nil(t, groups)
	// the picked value's type is not compared
	second := valueCallTestPick(t, 2)
	second.GetF().RoutineCall.ReturnType = types.T_varchar.ToType().PlanType()
	groups = bindValueCalls(nil, valueCallTestPick(t, 1), second)
	require.Len(t, groups, 2)

	executors, err := NewExpressionExecutorsFromPlanExpressions(proc, []*plan.Expr{valueCallTestPick(t, 1), valueCallTestPick(t, 2)})
	require.NoError(t, err)
	for _, e := range executors {
		_, ok := e.(*FunctionExpressionExecutor)
		require.True(t, ok)
		e.Free()
	}
}
