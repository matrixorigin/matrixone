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

package filter

import (
	"math"
	"math/rand"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// big is the largest BIGINT, on which v + 1 overflows.
const big = math.MaxInt64

func retryTestExprs(t *testing.T, proc *process.Process) (overflowV, overflowW, idNot2, idNot3, idOver9, constant, fixed *plan.Expr) {
	bigint := types.T_int64.ToType().PlanType()
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{Typ: bigint, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	lit := func(v int64) *plan.Expr {
		return &plan.Expr{Typ: bigint, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}}}
	}
	overflow := func(arg *plan.Expr) *plan.Expr {
		return orLikeOperatorBind(t, proc, ">", orLikeOperatorBind(t, proc, "+", arg, lit(1)), lit(0))
	}
	return overflow(col(1)), overflow(col(2)), orLikeOperatorBind(t, proc, "<>", col(0), lit(2)),
		orLikeOperatorBind(t, proc, "<>", col(0), lit(3)), orLikeOperatorBind(t, proc, ">", col(0), lit(9)), overflow(lit(big)),
		orLikeOperatorBind(t, proc, "<", col(0), orLikeOperatorBind(t, proc, "+", lit(big), lit(1)))
}

func retryTestBatch(t *testing.T, mp *mpool.MPool, rows [][3]int64) *batch.Batch {
	bat := batch.NewWithSize(3)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
		for _, row := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[i], row[i], false, mp))
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

type retryTestCase struct {
	name    string
	filters []*plan.Expr
	blocks  [][][3]int64
	want    [][]int64 // the ids kept per block; nil: the query fails
}

func retryTestCases(t *testing.T, proc *process.Process) []retryTestCase {
	v, w, not2, not3, over9, constant, fixed := retryTestExprs(t, proc)
	bad2 := [][3]int64{{1, 1, 1}, {2, big, 1}, {3, 1, 1}, {4, 1, 1}}
	bad23 := [][3]int64{{1, 1, 1}, {2, big, 1}, {3, 1, big}, {4, 1, 1}}
	good := [][3]int64{{2, 5, 5}, {5, 5, 5}}
	return []retryTestCase{
		{"no row fails", []*plan.Expr{v, not2}, [][][3]int64{good}, [][]int64{{5}}},
		{"a later filter drops the row", []*plan.Expr{v, not2}, [][][3]int64{bad2, good, bad2}, [][]int64{{1, 3, 4}, {5}, {1, 3, 4}}},
		{"the last of three drops the row", []*plan.Expr{v, not3, not2}, [][][3]int64{bad2}, [][]int64{{1, 4}}},
		{"in the middle", []*plan.Expr{not3, v, not2}, [][][3]int64{bad2}, [][]int64{{1, 4}}},
		{"two filters fail", []*plan.Expr{v, w, not2, not3}, [][][3]int64{bad23, good}, [][]int64{{1, 4}, {5}}},
		{"no row is left", []*plan.Expr{v, over9}, [][][3]int64{bad2, bad2}, [][]int64{{}, {}}},
		{"the row passes the others", []*plan.Expr{v, not3}, [][][3]int64{bad2}, nil},
		{"the others drop nothing", []*plan.Expr{v, over9}, [][][3]int64{{{10, big, 1}}}, nil},
		{"one of two rows stays", []*plan.Expr{v, w, not2}, [][][3]int64{bad23}, nil},
		{"alone", []*plan.Expr{v}, [][][3]int64{bad2}, nil},
		{"a fixed part fails", []*plan.Expr{fixed, not2}, [][][3]int64{{{2, 1, 1}}}, nil},
		{"no column", []*plan.Expr{constant, not2}, [][][3]int64{bad2}, nil},
	}
}

// A filter fails the query only for a row that passes all other filters.
func TestFilterRetriesFailedFilter(t *testing.T) {
	for _, selected := range []bool{false, true} {
		proc := testutil.NewProc(t)
		for _, tc := range retryTestCases(t, proc) {
			name := tc.name + map[bool]string{false: ", compacted", true: ", selected"}[selected]
			t.Run(name, func(t *testing.T) {
				inputs := make([]*batch.Batch, len(tc.blocks))
				for i, rows := range tc.blocks {
					inputs[i] = retryTestBatch(t, proc.Mp(), rows)
				}
				arg := &Filter{FilterExprs: tc.filters}
				// Twice: a second execution starts with the given order again.
				for range 2 {
					arg.Children = nil
					arg.AppendChild(colexec.NewMockOperator().WithBatchs(inputs))
					require.NoError(t, arg.Prepare(proc))
					arg.SetSelectionOutput(selected)
					for i, rows := range tc.blocks {
						res, err := vm.Exec(arg, proc)
						if tc.want == nil {
							require.Error(t, err)
							break
						}
						require.NoError(t, err)
						kept := rowsOf(res.Batch)
						got := make([]int64, 0, len(kept))
						for _, row := range kept {
							id, err := strconv.ParseInt(row[0], 10, 64)
							require.NoError(t, err)
							got = append(got, id)
						}
						require.Equal(t, tc.want[i], got)
						require.Equal(t, len(rows), inputs[i].RowCount(), "the input is unchanged")
						require.False(t, inputs[i].HasSelection())
					}
					arg.Reset(proc, tc.want == nil, nil)
				}
				arg.Free(proc, false, nil)
				for _, bat := range inputs {
					bat.Clean(proc.Mp())
				}
			})
		}
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

// An assertion's error is its result: no later one may hide it.
func TestAssertFilterIsNotRetried(t *testing.T) {
	proc := testutil.NewProc(t)
	v, _, not2, _, _, _, _ := retryTestExprs(t, proc)
	bat := retryTestBatch(t, proc.Mp(), [][3]int64{{1, 1, 1}, {2, big, 1}})
	arg := &Filter{FilterExprs: []*plan.Expr{v, not2}, IsAssert: true}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, arg.Prepare(proc))
	_, err := vm.Exec(arg, proc)
	require.Error(t, err)
	arg.Free(proc, true, err)
	bat.Clean(proc.Mp())
}

// Against the plain order, for random filters: a batch without an error keeps
// the same rows after the same evaluations, and the first batch with one either
// fails with the same error or loses only rows that another filter drops.
func TestFilterRetryAgainstPlainOrder(t *testing.T) {
	proc := testutil.NewProc(t)
	rnd := rand.New(rand.NewSource(1))
	outcomes := map[bool]map[bool]int{false: {}, true: {}} // by plain order, operator: failed?
	for run := range 20000 {
		selected := run%2 == 1
		chain := &testutil.FilterChain{Filters: 1 + rnd.Intn(4)}
		arg := &Filter{FilterExprs: chain.Exprs()}
		source := colexec.NewMockOperator()
		arg.AppendChild(source)
		require.NoError(t, arg.Prepare(proc))
		arg.SetSelectionOutput(selected)
		arg.ctr.subjectReuseAdmissionDone = true // keep the executors below
		executors := make([]*testutil.FilterChainExecutor, chain.Filters)
		for i := range executors {
			executors[i] = chain.Executor(i)
			arg.ctr.allExecutors[i] = executors[i]
		}
		failed := false
		for range 3 {
			rows := chain.NewBatch(rnd)
			input, err := chain.Batch(rows, proc.Mp())
			require.NoError(t, err)
			var sel bitmap.Bitmap
			if selected && len(rows) > 1 && rnd.Intn(2) == 0 {
				// The first row is not one of the batch.
				sel.InitWithSize(int64(len(rows)), proc.Mp())
				sel.AddRange(1, uint64(len(rows)))
				input.SetSelection(&sel)
				rows = rows[1:]
			}
			source.WithBatchs([]*batch.Batch{input})
			res, err := vm.Exec(arg, proc)
			var kept []int64
			if err == nil {
				for _, row := range rowsOf(res.Batch) {
					id, err := strconv.ParseInt(row[0], 10, 64)
					require.NoError(t, err)
					kept = append(kept, id)
				}
			}
			plainFailed, wrong := chain.Check(rows, kept, err, failed)
			require.NoError(t, wrong, "run %d", run)
			outcomes[plainFailed][err != nil]++
			failed = failed || plainFailed
			input.Clean(proc.Mp())
			sel.Free()
			if err != nil {
				break
			}
		}
		for _, executor := range executors {
			executor.Free()
		}
		arg.Free(proc, false, nil)
	}
	require.True(t, outcomes[false][false] > 1000 && outcomes[true][false] > 1000 && outcomes[true][true] > 1000,
		"no error, repaired and failing batches: %v", outcomes)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}
