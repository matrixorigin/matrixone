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

package table_scan

import (
	"math"
	"math/rand"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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

// A filter fails the query only for a row that passes all other filters, in
// each way a scan evaluates its filters.
func TestTableScanRetriesFailedFilter(t *testing.T) {
	bigint := types.T_int64.ToType().PlanType()
	for _, mode := range []string{"eager", "late", "select"} {
		proc := testutil.NewProc(t)
		for _, tc := range retryTestCases(t, proc) {
			t.Run(tc.name+", "+mode, func(t *testing.T) {
				scan := &TableScan{Attrs: []string{"id", "v", "w"}, Types: []plan.Type{bigint, bigint, bigint}, FilterExprs: tc.filters}
				for range 2 {
					require.NoError(t, scan.Prepare(proc))
					for i, rows := range tc.blocks {
						bat := retryTestBatch(t, scan.mp(proc), rows)
						var res engine.ReaderFilterResult
						var err error
						switch mode {
						case "eager":
							_, err = scan.evalFilter(proc, bat, nil)
						case "late":
							res, err = scan.evalFilter(proc, bat, []int{0, 1, 2})
						case "select":
							res, err = scan.selectPredicateMask(proc, bat, []int{0, 1, 2})
						}
						if tc.want == nil {
							require.Error(t, err)
						} else {
							require.NoError(t, err)
							got := []int64{}
							if mode == "eager" {
								if !bat.IsEmpty() {
									got = append(got, vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
								}
							} else if require.False(t, res.All); true {
								for _, row := range res.RowList(nil) {
									got = append(got, rows[row][0])
								}
							}
							if mode == "select" {
								require.Equal(t, len(rows), bat.RowCount(), "the input is unchanged")
							}
							require.Equal(t, tc.want[i], got)
						}
						bat.Clean(scan.mp(proc))
						if err != nil {
							break
						}
					}
					scan.Reset(proc, tc.want == nil, nil)
				}
				scan.Free(proc, false, nil)
			})
		}
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

// Against the plain order, for random filters, in each way a scan evaluates its
// filters; see TestFilterRetryAgainstPlainOrder in package filter.
func TestTableScanRetryAgainstPlainOrder(t *testing.T) {
	proc := testutil.NewProc(t)
	rnd := rand.New(rand.NewSource(1))
	outcomes := map[bool]map[bool]int{false: {}, true: {}} // by plain order, operator: failed?
	for run := range 30000 {
		chain := &testutil.FilterChain{Filters: 1 + rnd.Intn(4)}
		scan := &TableScan{FilterExprs: chain.Exprs()}
		loaded := make([]int, chain.Filters+1)
		for i := range loaded {
			loaded[i] = i
			scan.Attrs = append(scan.Attrs, strconv.Itoa(i))
			scan.Types = append(scan.Types, types.T_int64.ToType().PlanType())
		}
		require.NoError(t, scan.Prepare(proc))
		scan.ctr.subjectReuseAdmissionDone = true // keep the executors below
		executors := make([]*testutil.FilterChainExecutor, chain.Filters)
		for i := range executors {
			executors[i] = chain.Executor(i)
			scan.ctr.allFilterExecutors[i] = executors[i]
		}
		failed := false
		for range 3 {
			rows := chain.NewBatch(rnd)
			bat, err := chain.Batch(rows, scan.mp(proc))
			require.NoError(t, err)
			var res engine.ReaderFilterResult
			switch run % 3 {
			case 0:
				_, err = scan.evalFilter(proc, bat, nil)
			case 1:
				res, err = scan.evalFilter(proc, bat, loaded)
			case 2:
				res, err = scan.selectPredicateMask(proc, bat, loaded)
			}
			var kept []int64
			switch {
			case err != nil:
			case run%3 == 0:
				if !bat.IsEmpty() {
					kept = append(kept, vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
				}
			case res.All:
				for _, row := range rows {
					kept = append(kept, row[0])
				}
			default:
				for _, row := range res.RowList(nil) {
					kept = append(kept, rows[row][0])
				}
			}
			plainFailed, wrong := chain.Check(rows, kept, err, failed)
			require.NoError(t, wrong, "run %d", run)
			outcomes[plainFailed][err != nil]++
			failed = failed || plainFailed
			bat.Clean(scan.mp(proc))
			if err != nil {
				break
			}
		}
		for _, executor := range executors {
			executor.Free()
		}
		scan.Free(proc, false, nil)
	}
	require.True(t, outcomes[false][false] > 1000 && outcomes[true][false] > 1000 && outcomes[true][true] > 1000,
		"no error, repaired and failing batches: %v", outcomes)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}
