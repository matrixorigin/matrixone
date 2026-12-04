// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package colexec

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// quietCaseExecutor returns a fixed vector from every evaluation without
// recording anything, so a benchmark measures the flow-control evaluator
// itself rather than spy bookkeeping.
type quietCaseExecutor struct {
	result *vector.Vector
}

func (q *quietCaseExecutor) Eval(_ *process.Process, _ []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	return q.result, nil
}

func (q *quietCaseExecutor) EvalWithoutResultReusing(_ *process.Process, _ []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	return q.result, nil
}

func (q *quietCaseExecutor) ResetForNextQuery() {}

func (q *quietCaseExecutor) Free() {}

func (q *quietCaseExecutor) IsColumnExpr() bool { return false }

func (q *quietCaseExecutor) TypeName() string { return "quiet" }

// buildCapturedCase wires a searched-CASE FunctionExpressionExecutor with
// whens conditions, each followed by its THEN arm, plus an optional ELSE arm.
// Every executor records the selection it is handed and returns whatever
// vector is assigned to it, so a test can assert both the routing masks and
// that no arm is skipped.
func buildCapturedCase(t testing.TB, proc *process.Process, whens int, withElse bool) (
	expr *FunctionExpressionExecutor,
	conds []*captureSelectExecutor,
	arms []*captureSelectExecutor,
	els *captureSelectExecutor,
) {
	t.Helper()
	var executors []ExpressionExecutor
	for i := 0; i < whens; i++ {
		cond := &captureSelectExecutor{}
		arm := &captureSelectExecutor{}
		executors = append(executors, cond, arm)
		conds = append(conds, cond)
		arms = append(arms, arm)
	}
	if withElse {
		els = &captureSelectExecutor{}
		executors = append(executors, els)
	}
	expr = &FunctionExpressionExecutor{
		m:                 proc.Mp(),
		parameterResults:  make([]*vector.Vector, len(executors)),
		parameterExecutor: executors,
	}
	expr.fid = function.CASE
	expr.resultType = types.T_int64.ToType()
	t.Cleanup(func() { expr.branchRows.Free(); expr.branchScratch.Free() })
	return expr, conds, arms, els
}

// lastSeen returns the selection mask an executor observed in its most recent
// evaluation and fails when the executor was never evaluated at all.
func lastSeen(t testing.TB, name string, exec *captureSelectExecutor) []bool {
	t.Helper()
	require.NotNil(t, exec, name)
	require.NotEmpty(t, exec.seen, name+" must be evaluated")
	return exec.seen[len(exec.seen)-1]
}

func newBoolConditionVector(t testing.TB, proc *process.Process, values, nulls []bool) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	t.Cleanup(func() { vec.Free(proc.Mp()) })
	for i := range values {
		require.NoError(t, vector.AppendFixed(vec, values[i], nulls[i], proc.Mp()))
	}
	return vec
}

func newInt64ArmVector(t testing.TB, proc *process.Process, rows int, value int64) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	t.Cleanup(func() { vec.Free(proc.Mp()) })
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(vec, value, false, proc.Mp()))
	}
	return vec
}

func newJSONConditionVector(t testing.TB, proc *process.Process, texts []string, nulls []bool) *vector.Vector {
	t.Helper()
	vec := vector.NewVec(types.T_json.ToType(), proc.Mp())
	t.Cleanup(func() { vec.Free(proc.Mp()) })
	for i, text := range texts {
		bj, err := types.ParseStringToByteJson(text)
		require.NoError(t, err)
		packed, err := bj.Marshal()
		require.NoError(t, err)
		require.NoError(t, vector.AppendBytes(vec, packed, nulls[i], proc.Mp()))
	}
	return vec
}

func setInputVectorBatch(t testing.TB, proc *process.Process, rows int) *batch.Batch {
	t.Helper()
	input := batch.NewWithSize(1)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, proc.Mp()))
	}
	input.SetRowCount(rows)
	return input
}

// TestEvalCaseExhaustedFirstBranchFillsEveryLaterArm pins the exhaustion
// closure: once the first WHEN has consumed every remaining row, every later
// WHEN arm and the ELSE arm must still be evaluated exactly once with an
// exactly-empty selection, so the CASE consumer keeps positionally complete,
// initialized parameter vectors and no branch is skipped with stale state.
// The second round reuses the same evaluator with live consumption and a
// NULL fall-through to prove ordinary branch masks stay intact.
func TestEvalCaseExhaustedFirstBranchFillsEveryLaterArm(t *testing.T) {
	proc := testutil.NewProcess(t)
	expr, conds, arms, els := buildCapturedCase(t, proc, 3, true)
	const rows = 8
	input := setInputVectorBatch(t, proc, rows)

	// Round 1: the first condition is true for every row, so branches 2 and 3
	// and the ELSE are unreachable.
	conds[0].result = newBoolConditionVector(t, proc,
		[]bool{true, true, true, true, true, true, true, true}, make([]bool, rows))
	arms[0].result = newInt64ArmVector(t, proc, rows, 10)
	conds[1].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))
	arms[1].result = newInt64ArmVector(t, proc, rows, 20)
	conds[2].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))
	arms[2].result = newInt64ArmVector(t, proc, rows, 30)
	els.result = newInt64ArmVector(t, proc, rows, -1)

	require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

	allRows := []bool{true, true, true, true, true, true, true, true}
	noRows := []bool{false, false, false, false, false, false, false, false}
	require.Equal(t, allRows, lastSeen(t, "condition 1", conds[0]))
	require.Equal(t, allRows, lastSeen(t, "arm 1", arms[0]))
	// Dead arms: exactly one evaluation each, with an exactly-empty mask.
	require.Len(t, conds[1].seen, 1, "a dead condition must keep its parameter filled")
	require.Len(t, conds[2].seen, 1, "a dead condition must keep its parameter filled")
	require.Equal(t, noRows, lastSeen(t, "condition 2", conds[1]))
	require.Equal(t, noRows, lastSeen(t, "arm 2", arms[1]))
	require.Equal(t, noRows, lastSeen(t, "condition 3", conds[2]))
	require.Equal(t, noRows, lastSeen(t, "arm 3", arms[2]))
	require.Equal(t, noRows, lastSeen(t, "else", els))

	// Round 2 on the same evaluator: the first arm consumes rows {0,1}, row 4
	// has a typed NULL condition that falls through, and everything else
	// reaches ELSE. Masks must reflect the fresh batch and the varied rows.
	nulls := make([]bool, rows)
	nulls[4] = true
	conds[0].result = newBoolConditionVector(t, proc,
		[]bool{true, true, false, false, false, false, false, false}, nulls)
	conds[1].result = newBoolConditionVector(t, proc, make([]bool, rows), nulls)
	conds[2].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))

	require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

	require.Len(t, conds[0].seen, 2, "each evaluation must reach every condition arm")
	require.Len(t, conds[2].seen, 2, "each evaluation must reach every condition arm")
	require.Equal(t, allRows, lastSeen(t, "condition 1", conds[0]))
	require.Equal(t, []bool{true, true, false, false, false, false, false, false},
		lastSeen(t, "arm 1", arms[0]))
	require.Equal(t, []bool{false, false, true, true, true, true, true, true},
		lastSeen(t, "condition 2", conds[1]))
	require.Equal(t, noRows, lastSeen(t, "arm 2", arms[1]))
	require.Equal(t, []bool{false, false, true, true, true, true, true, true},
		lastSeen(t, "condition 3", conds[2]))
	require.Equal(t, noRows, lastSeen(t, "arm 3", arms[2]))
	require.Equal(t, []bool{false, false, true, true, true, true, true, true},
		lastSeen(t, "else", els))
}

// TestEvalCaseExhaustedAfterTwoBranchesAcrossReusedExecutions covers
// exhaustion after two branches plus executor reuse across batches with
// changing row counts, as production prepared statements re-execute CASE.
func TestEvalCaseExhaustedAfterTwoBranchesAcrossReusedExecutions(t *testing.T) {
	proc := testutil.NewProcess(t)
	expr, conds, arms, els := buildCapturedCase(t, proc, 3, true)

	// Round 1: two branches split all rows; branch 3 and ELSE run exhausted.
	{
		const rows = 8
		input := setInputVectorBatch(t, proc, rows)
		noRows := []bool{false, false, false, false, false, false, false, false}
		conds[0].result = newBoolConditionVector(t, proc,
			[]bool{true, true, true, true, false, false, false, false}, make([]bool, rows))
		arms[0].result = newInt64ArmVector(t, proc, rows, 10)
		conds[1].result = newBoolConditionVector(t, proc,
			[]bool{false, false, false, false, true, true, true, true}, make([]bool, rows))
		arms[1].result = newInt64ArmVector(t, proc, rows, 20)
		conds[2].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))
		arms[2].result = newInt64ArmVector(t, proc, rows, 30)
		els.result = newInt64ArmVector(t, proc, rows, -1)

		require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

		require.Equal(t, []bool{true, true, true, true, true, true, true, true},
			lastSeen(t, "condition 1", conds[0]))
		require.Equal(t, []bool{true, true, true, true, false, false, false, false},
			lastSeen(t, "arm 1", arms[0]))
		require.Equal(t, []bool{false, false, false, false, true, true, true, true},
			lastSeen(t, "condition 2", conds[1]))
		require.Equal(t, []bool{false, false, false, false, true, true, true, true},
			lastSeen(t, "arm 2", arms[1]))
		// Exhausted after two branches.
		require.Equal(t, noRows, lastSeen(t, "condition 3", conds[2]))
		require.Equal(t, noRows, lastSeen(t, "arm 3", arms[2]))
		require.Equal(t, noRows, lastSeen(t, "else", els))
	}

	// Round 2: a smaller batch on the same evaluator, exhausted by two
	// branches again. Covers scratch reuse at a different row count.
	{
		const rows = 5
		input := setInputVectorBatch(t, proc, rows)
		noRows := []bool{false, false, false, false, false}
		conds[0].result = newBoolConditionVector(t, proc,
			[]bool{true, false, false, false, true}, make([]bool, rows))
		conds[1].result = newBoolConditionVector(t, proc,
			[]bool{false, true, true, true, false}, make([]bool, rows))
		conds[2].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))

		require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

		require.Equal(t, []bool{true, true, true, true, true},
			lastSeen(t, "condition 1", conds[0]))
		require.Equal(t, []bool{true, false, false, false, true},
			lastSeen(t, "arm 1", arms[0]))
		require.Equal(t, []bool{false, true, true, true, false},
			lastSeen(t, "condition 2", conds[1]))
		require.Equal(t, []bool{false, true, true, true, false},
			lastSeen(t, "arm 2", arms[1]))
		require.Equal(t, noRows, lastSeen(t, "condition 3", conds[2]))
		require.Equal(t, noRows, lastSeen(t, "arm 3", arms[2]))
		require.Equal(t, noRows, lastSeen(t, "else", els))
	}

	// Round 3: back to the larger row count with a live third branch and rows
	// left for ELSE, proving the reused scratch carries no state over between
	// executions.
	{
		const rows = 8
		input := setInputVectorBatch(t, proc, rows)
		noRows := []bool{false, false, false, false, false, false, false, false}
		conds[0].result = newBoolConditionVector(t, proc,
			[]bool{true, true, false, false, false, false, false, false}, make([]bool, rows))
		nulls := make([]bool, rows)
		nulls[5] = true
		conds[1].result = newBoolConditionVector(t, proc, make([]bool, rows), nulls)
		conds[2].result = newBoolConditionVector(t, proc,
			[]bool{false, false, true, true, false, false, false, false}, make([]bool, rows))

		require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

		require.Equal(t, []bool{true, true, true, true, true, true, true, true},
			lastSeen(t, "condition 1", conds[0]))
		require.Equal(t, []bool{true, true, false, false, false, false, false, false},
			lastSeen(t, "arm 1", arms[0]))
		require.Equal(t, []bool{false, false, true, true, true, true, true, true},
			lastSeen(t, "condition 2", conds[1]))
		require.Equal(t, noRows, lastSeen(t, "arm 2", arms[1]))
		require.Equal(t, []bool{false, false, true, true, true, true, true, true},
			lastSeen(t, "condition 3", conds[2]))
		require.Equal(t, []bool{false, false, true, true, false, false, false, false},
			lastSeen(t, "arm 3", arms[2]))
		require.Equal(t, []bool{false, false, false, false, true, true, true, true},
			lastSeen(t, "else", els))
	}
}

// TestEvalCaseExhaustedUnderDiversePartialSelections covers parent partial
// selections of several shapes: the first branch consumes every selected row
// and later arms must observe exactly-empty masks without losing evaluation.
func TestEvalCaseExhaustedUnderDiversePartialSelections(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, selection := range []struct {
		name string
		mask []bool
	}{
		{name: "contiguous head", mask: []bool{true, true, true, true, false, false, false, false}},
		{name: "sparse alternating", mask: []bool{false, true, false, true, false, true, false, true}},
		{name: "single row", mask: []bool{false, false, true, false, false, false, false, false}},
		{name: "empty selection", mask: []bool{false, false, false, false, false, false, false, false}},
	} {
		t.Run(selection.name, func(t *testing.T) {
			expr, conds, arms, els := buildCapturedCase(t, proc, 2, true)
			const rows = 8
			input := setInputVectorBatch(t, proc, rows)
			noRows := []bool{false, false, false, false, false, false, false, false}
			conds[0].result = newBoolConditionVector(t, proc,
				[]bool{true, true, true, true, true, true, true, true}, make([]bool, rows))
			arms[0].result = newInt64ArmVector(t, proc, rows, 10)
			conds[1].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))
			arms[1].result = newInt64ArmVector(t, proc, rows, 20)
			els.result = newInt64ArmVector(t, proc, rows, -1)

			require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, boolSelection(selection.mask)))

			require.Len(t, conds[1].seen, 1, "a dead condition under a partial mask must keep its parameter filled")
			require.Equal(t, selection.mask, lastSeen(t, "condition 1", conds[0]))
			require.Equal(t, selection.mask, lastSeen(t, "arm 1", arms[0]))
			require.Equal(t, noRows, lastSeen(t, "condition 2", conds[1]))
			require.Equal(t, noRows, lastSeen(t, "arm 2", arms[1]))
			require.Equal(t, noRows, lastSeen(t, "else", els))
		})
	}
}

// TestEvalCaseNullConditionsFallThroughUntilExhaustion covers typed NULL
// conditions: a NULL consumes no row, later arms see it, and once the third
// branch takes everything the ELSE runs on an exhausted mask. The second
// round keeps SQL-NULL and never-matching rows flowing into ELSE.
func TestEvalCaseNullConditionsFallThroughUntilExhaustion(t *testing.T) {
	proc := testutil.NewProcess(t)
	expr, conds, arms, els := buildCapturedCase(t, proc, 3, true)
	const rows = 8
	input := setInputVectorBatch(t, proc, rows)

	// Round 1: NULL rows {2,3} fall through branch 1, branch 2 takes {3,4,5}
	// while its own row 2 NULL falls through too, branch 3 takes everything
	// that is left.
	conds[0].result = newBoolConditionVector(t, proc,
		[]bool{true, true, false, false, false, false, false, false},
		[]bool{false, false, true, true, false, false, false, false})
	arms[0].result = newInt64ArmVector(t, proc, rows, 10)
	conds[1].result = newBoolConditionVector(t, proc,
		[]bool{false, false, true, true, true, true, false, false},
		[]bool{false, false, true, false, false, false, false, false})
	arms[1].result = newInt64ArmVector(t, proc, rows, 20)
	conds[2].result = newBoolConditionVector(t, proc,
		[]bool{false, false, true, false, false, false, true, true}, make([]bool, rows))
	arms[2].result = newInt64ArmVector(t, proc, rows, 30)
	els.result = newInt64ArmVector(t, proc, rows, -1)

	require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

	require.Equal(t, []bool{true, true, true, true, true, true, true, true},
		lastSeen(t, "condition 1", conds[0]))
	require.Equal(t, []bool{true, true, false, false, false, false, false, false},
		lastSeen(t, "arm 1", arms[0]))
	require.Equal(t, []bool{false, false, true, true, true, true, true, true},
		lastSeen(t, "condition 2", conds[1]))
	require.Equal(t, []bool{false, false, false, true, true, true, false, false},
		lastSeen(t, "arm 2", arms[1]))
	require.Equal(t, []bool{false, false, true, false, false, false, true, true},
		lastSeen(t, "condition 3", conds[2]))
	require.Equal(t, []bool{false, false, true, false, false, false, true, true},
		lastSeen(t, "arm 3", arms[2]))
	require.Equal(t, []bool{false, false, false, false, false, false, false, false},
		lastSeen(t, "else", els))

	// Round 2: an all-NULL first condition consumes nothing; branch 2 takes
	// the even rows; the typed NULL row 5 and the odd rows reach ELSE.
	nullsFirst := make([]bool, rows)
	nullsSecond := make([]bool, rows)
	nullsSecond[3] = true
	conds[0].result = newBoolConditionVector(t, proc, make([]bool, rows), nullsFirst)
	conds[1].result = newBoolConditionVector(t, proc,
		[]bool{true, false, true, false, true, false, true, false}, nullsSecond)
	conds[2].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))

	require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

	require.Equal(t, []bool{true, true, true, true, true, true, true, true},
		lastSeen(t, "condition 1", conds[0]))
	require.Equal(t, []bool{false, false, false, false, false, false, false, false},
		lastSeen(t, "arm 1", arms[0]))
	require.Equal(t, []bool{true, true, true, true, true, true, true, true},
		lastSeen(t, "condition 2", conds[1]))
	require.Equal(t, []bool{true, false, true, false, true, false, true, false},
		lastSeen(t, "arm 2", arms[1]))
	require.Equal(t, []bool{false, true, false, true, false, true, false, true},
		lastSeen(t, "condition 3", conds[2]))
	require.Equal(t, []bool{false, false, false, false, false, false, false, false},
		lastSeen(t, "arm 3", arms[2]))
	require.Equal(t, []bool{false, true, false, true, false, true, false, true},
		lastSeen(t, "else", els))
}

// TestEvalCaseExhaustedNativeJsonConditionStillFailsClosed protects the
// persisted cross-mode contract: a native-mode session handed a JSON CASE
// condition must fail closed with the typed error even when the parent already
// selected nothing, so an exhausted remaining mask can never bypass the
// cross-mode error.
func TestEvalCaseExhaustedNativeJsonConditionStillFailsClosed(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().MatrixOneNativeMode = true
	expr, conds, arms, els := buildCapturedCase(t, proc, 1, true)
	const rows = 4
	input := setInputVectorBatch(t, proc, rows)
	conds[0].result = newJSONConditionVector(t, proc, []string{`2`, `2`, `2`, `2`}, make([]bool, rows))
	arms[0].result = newInt64ArmVector(t, proc, rows, 1)
	els.result = newInt64ArmVector(t, proc, rows, -1)

	err := expr.EvalCase(proc, []*batch.Batch{input}, boolSelection(make([]bool, rows)))
	require.Error(t, err, "an exhausted mask must not bypass the native-mode JSON condition refusal")
	require.ErrorContains(t, err, "MySQL conditional boolean contracts")
	require.Empty(t, arms[0].seen, "the THEN arm must not be evaluated for a refused condition")
	require.Empty(t, els.seen, "the ELSE arm must not be evaluated for a refused condition")
}

// TestEvalCaseExhaustedMysqlJsonArmsStayEvaluated keeps the MySQL JSON lane
// intact around the ordinary-BOOL exhaustion handling: two JSON conditions
// consume all rows, and the following dead ordinary-BOOL branch plus ELSE
// still see exactly-empty masks while being evaluated once each.
func TestEvalCaseExhaustedMysqlJsonArmsStayEvaluated(t *testing.T) {
	proc := testutil.NewProcess(t)
	expr, conds, arms, els := buildCapturedCase(t, proc, 3, true)
	const rows = 5
	input := setInputVectorBatch(t, proc, rows)
	noRows := []bool{false, false, false, false, false}

	// MySQL conditional numeric truth: the strings "2" and " 12" select their
	// rows, the strings "abc" and "true" do not.
	conds[0].result = newJSONConditionVector(t, proc,
		[]string{`"2"`, `"abc"`, `"abc"`, `" 12"`, `"true"`}, make([]bool, rows))
	arms[0].result = newInt64ArmVector(t, proc, rows, 10)
	conds[1].result = newJSONConditionVector(t, proc,
		[]string{`2`, `2`, `2`, `2`, `2`}, make([]bool, rows))
	arms[1].result = newInt64ArmVector(t, proc, rows, 20)
	conds[2].result = newBoolConditionVector(t, proc, make([]bool, rows), make([]bool, rows))
	arms[2].result = newInt64ArmVector(t, proc, rows, 30)
	els.result = newInt64ArmVector(t, proc, rows, -1)

	require.NoError(t, expr.EvalCase(proc, []*batch.Batch{input}, nil))

	require.Equal(t, []bool{true, true, true, true, true}, lastSeen(t, "condition 1", conds[0]))
	require.Equal(t, []bool{true, false, false, true, false}, lastSeen(t, "arm 1", arms[0]))
	require.Equal(t, []bool{false, true, true, false, true}, lastSeen(t, "condition 2", conds[1]))
	require.Equal(t, []bool{false, true, true, false, true}, lastSeen(t, "arm 2", arms[1]))
	// The exhausted ordinary-BOOL branch is still evaluated and sees an empty mask.
	require.Len(t, conds[2].seen, 1, "the dead ordinary-BOOL condition must keep its parameter filled")
	require.Equal(t, noRows, lastSeen(t, "condition 3", conds[2]))
	require.Equal(t, noRows, lastSeen(t, "arm 3", arms[2]))
	require.Equal(t, noRows, lastSeen(t, "else", els))
}

// BenchmarkEvalCaseOrdinaryBoolExhaustedRemaining measures the searched-CASE
// flow-control cost once the first WHEN has already consumed every row: the
// unreachable ordinary-BOOL branches must not rescan all physical rows. Dead
// branches still evaluate their parameters; only the residual physical member
// scan differs, so symmetric runs of the same benchmark on the unfixed base
// and this tree give the scan-skip evidence without any wall-time gate.
func BenchmarkEvalCaseOrdinaryBoolExhaustedRemaining(b *testing.B) {
	proc := testutil.NewProcess(b)
	const (
		rows     = 4096
		branches = 24
	)
	input := setInputVectorBatch(b, proc, rows)
	condTrue := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	b.Cleanup(func() { condTrue.Free(proc.Mp()) })
	for i := 0; i < rows; i++ {
		require.NoError(b, vector.AppendFixed(condTrue, true, false, proc.Mp()))
	}
	condFalse := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	b.Cleanup(func() { condFalse.Free(proc.Mp()) })
	for i := 0; i < rows; i++ {
		require.NoError(b, vector.AppendFixed(condFalse, false, false, proc.Mp()))
	}
	armValue := newInt64ArmVector(b, proc, rows, 7)

	var executors []ExpressionExecutor
	for i := 0; i < branches; i++ {
		cond := &quietCaseExecutor{result: condFalse}
		arm := &quietCaseExecutor{result: armValue}
		if i == 0 {
			cond.result = condTrue
		}
		executors = append(executors, cond, arm)
	}
	expr := &FunctionExpressionExecutor{
		m:                 proc.Mp(),
		parameterResults:  make([]*vector.Vector, len(executors)),
		parameterExecutor: executors,
	}
	expr.fid = function.CASE
	expr.resultType = types.T_int64.ToType()
	b.Cleanup(func() { expr.branchRows.Free(); expr.branchScratch.Free() })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := expr.EvalCase(proc, []*batch.Batch{input}, nil); err != nil {
			b.Fatal(err)
		}
	}
}
