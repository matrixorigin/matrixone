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

package group

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var derivedAvgDecimal = types.New(types.T_decimal64, 15, 2)

// derivedAvgInput is a batch with an INT key in column 0, a DECIMAL(15,2)
// in column 1, and in column 2 a DECIMAL(15,2) that is NULL in every third
// row and in every row of key 6. first is the number of its first row.
func derivedAvgInput(t *testing.T, proc *process.Process, first, rows int) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(derivedAvgDecimal, proc.Mp())
	bat.Vecs[2] = vector.NewVec(derivedAvgDecimal, proc.Mp())
	for i := first; i < first+rows; i++ {
		key := int32(i % 7)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.Decimal64(i*7919%100003-50000), false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], types.Decimal64(i*31%9973), i%3 == 0 || key == 6, proc.Mp()))
	}
	bat.SetRowCount(rows)
	return bat
}

func derivedAvgAgg(id int64, pos int32) aggexec.AggFuncExecExpression {
	return derivedAvgAggOf(id, pos, pos == 1)
}

// derivedAvgAggOf is an aggregate over column pos, whose argument is
// declared NOT NULL when notNull is set. Column 1 holds no NULLs, so
// derivedAvgAgg declares it NOT NULL; declaring column 2 NOT NULL describes
// a column that holds NULLs anyway, as the outer side of a join can.
func derivedAvgAggOf(id int64, pos int32, notNull bool) aggexec.AggFuncExecExpression {
	arg := colExprWithType(pos, derivedAvgDecimal)
	arg.Typ.NotNullable = notNull
	return aggexec.MakeAggFunctionExpression(id, false, []*plan.Expr{arg}, nil)
}

// derivedAvgRows renders the output rows, sorted, as text: one string per
// row with every column's type and value.
func derivedAvgRows(t *testing.T, batches []*batch.Batch, columns int) []string {
	t.Helper()
	var rows []string
	for _, bat := range batches {
		// A spilling operator also returns batches with no rows and no
		// vectors, as it does for the aggregates as they are.
		if bat.RowCount() == 0 {
			continue
		}
		require.GreaterOrEqual(t, len(bat.Vecs), columns)
		for row := 0; row < bat.RowCount(); row++ {
			text := ""
			for _, vec := range bat.Vecs[:columns] {
				value := "NULL"
				if !vec.IsNull(uint64(row)) {
					value = fmt.Sprint(vec.GetRawBytesAt(row))
				}
				typ := vec.GetType()
				text += fmt.Sprintf("%s(%d,%d)=%s ", typ.String(), typ.Width, typ.Scale, value)
			}
			rows = append(rows, text)
		}
	}
	sort.Strings(rows)
	return rows
}

// TestGroupDerivesAvgFromSumAndCount: the operator runs SUM and COUNT once
// for a column and finishes AVG from them, and runs two or more counts of
// arguments declared NOT NULL as one count of rows and the NULL rows of each
// column. Its output must be the output of running the query's aggregates as
// they are, which a DISTINCT aggregate in the list makes it do: with and
// without GROUP BY, in one stage and through partial states into a merge.
// Column 2 has NULLs, column 1 none and is declared NOT NULL.
func TestGroupDerivesAvgFromSumAndCount(t *testing.T) {
	// Initialize the shared runtime before parallel subtests create processes.
	testutil.SetupAutoIncrService("")
	avgs := []aggexec.AggFuncExecExpression{
		derivedAvgAgg(aggexec.AggIdOfAvg, 2),
		derivedAvgAgg(aggexec.AggIdOfSum, 1),
		derivedAvgAgg(aggexec.AggIdOfMin, 2),
		derivedAvgAgg(aggexec.AggIdOfAvg, 1),
		derivedAvgAgg(aggexec.AggIdOfCountColumn, 2),
		derivedAvgAgg(aggexec.AggIdOfAvg, 1),
	}
	for _, tc := range []struct {
		name  string
		query []aggexec.AggFuncExecExpression
		run   int
	}{
		// One count of a column declared NOT NULL: nothing to share.
		{"avgs", avgs, 5},
		// The query's COUNT(*) is the count of rows for the count of column
		// 1; column 2 may be NULL and keeps its COUNT.
		{"avgs and counts", append(append([]aggexec.AggFuncExecExpression{}, avgs...),
			derivedAvgAgg(aggexec.AggIdOfCountStar, 1), derivedAvgAgg(aggexec.AggIdOfCountColumn, 1)), 6},
		{"counts", []aggexec.AggFuncExecExpression{
			derivedAvgAgg(aggexec.AggIdOfCountColumn, 2), derivedAvgAgg(aggexec.AggIdOfCountStar, 2), derivedAvgAgg(aggexec.AggIdOfCountColumn, 1),
		}, 3},
		// Column 2 declared NOT NULL though it holds NULLs: both counts of
		// the AVGs count NULL rows beside a count of rows the operator adds,
		// and the results still count the NULLs.
		{"avgs of a column declared not null that holds nulls", []aggexec.AggFuncExecExpression{
			derivedAvgAggOf(aggexec.AggIdOfAvg, 2, true), derivedAvgAggOf(aggexec.AggIdOfCountColumn, 2, true), derivedAvgAgg(aggexec.AggIdOfAvg, 1),
		}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkGroupDerivesAggregates(t, tc.query, tc.run, tc.name == "avgs")
		})
	}
}

func checkGroupDerivesAggregates(t *testing.T, query []aggexec.AggFuncExecExpression, runs int, fullSizeSpill bool) {
	const largeInputRows = 5000
	asIs := append(append([]aggexec.AggFuncExecExpression{}, query...), countDistinctAgg(0))
	require.True(t, aggexec.PlanGroupAggregates(query, colexec.RepeatableExpression).Derived())
	require.Len(t, aggexec.PlanGroupAggregates(query, colexec.RepeatableExpression).Run, runs)
	require.False(t, aggexec.PlanGroupAggregates(asIs, colexec.RepeatableExpression).Derived())

	// "spill" groups by column 1, a key for nearly every row, and spills
	// the operator that outputs the groups.
	for _, grouped := range []string{"no", "yes", "spill"} {
		for _, stages := range []int{1, 2} {
			rowCounts := []int{0, 1, largeInputRows}
			if grouped == "spill" {
				// Hundreds of near-unique groups exercise repartitioning. Keep
				// one full-size two-stage control for the maximum spill depth.
				rowCounts = []int{0, 1, 512}
				if fullSizeSpill && stages == 2 {
					rowCounts = append(rowCounts, largeInputRows)
				}
			}
			for _, rows := range rowCounts {
				t.Run(fmt.Sprintf("grouped=%s/stages=%d/rows=%d", grouped, stages, rows), func(t *testing.T) {
					proc := testutil.NewProcess(t)
					var groupBy []*plan.Expr
					keys := 0
					switch grouped {
					case "yes":
						groupBy, keys = []*plan.Expr{colExpr(0, types.T_int32)}, 1
					case "spill":
						groupBy, keys = []*plan.Expr{colExprWithType(1, derivedAvgDecimal)}, 1
					}
					// Use fewer tiny files while retaining the original spill depth.
					spillGroups := int64(spillNumBuckets)
					if grouped == "spill" && rows == largeInputRows {
						spillGroups /= 2
					}
					spilled := func(stats *process.OperatorStats) {
						if grouped == "spill" && rows > 1 {
							require.Positive(t, stats.SpillRows)
							require.Positive(t, stats.ExtraStats["GroupSpillReloadBuckets"])
							minLevel := int64(2)
							if rows == largeInputRows {
								minLevel = int64(spillMaxPass)
							}
							require.GreaterOrEqual(t, stats.ExtraStats["GroupSpillMaxLevel"], minLevel)
						}
					}
					run := func(aggs []aggexec.AggFuncExecExpression) []string {
						// Two inputs: one operator sees both, or each a partial of its own.
						inputs := []*batch.Batch{derivedAvgInput(t, proc, 0, rows), derivedAvgInput(t, proc, rows, rows/2)}
						var final []*batch.Batch
						if stages == 1 {
							op := newGroupOp(proc, groupBy, aggs)
							if grouped == "spill" {
								op.SpillMem = spillGroups
							}
							child := colexec.NewMockOperator().WithBatchs(inputs)
							op.AppendChild(child)
							require.NoError(t, op.Prepare(proc))
							final = collectBatches(t, op, proc)
							spilled(op.OpAnalyzer.GetOpStats())
							defer op.Free(proc, false, nil)
							defer child.Free(proc, false, nil)
						} else {
							partials := make([]*batch.Batch, 0, len(inputs))
							var producer *Group
							for _, input := range inputs {
								partial := newGroupOp(proc, groupBy, aggs)
								producer = partial
								partial.NeedEval = false
								child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
								partial.AppendChild(child)
								require.NoError(t, partial.Prepare(proc))
								for _, bat := range collectBatches(t, partial, proc) {
									partials = append(partials, cloneBatch(t, proc, bat))
								}
								partial.Free(proc, false, nil)
								child.Free(proc, false, nil)
							}
							merge := newMergeGroupOf(producer, aggs)
							if grouped == "spill" {
								merge.SpillMem = spillGroups
							}
							child := colexec.NewMockOperator().WithBatchs(partials)
							merge.AppendChild(child)
							require.NoError(t, merge.Prepare(proc))
							final = collectBatches(t, merge, proc)
							spilled(merge.OpAnalyzer.GetOpStats())
							defer merge.Free(proc, false, nil)
							defer child.Free(proc, false, nil)
						}
						return derivedAvgRows(t, final, keys+len(query))
					}
					got := run(query)
					want := run(asIs)
					require.Equal(t, want, got)
					switch {
					case grouped == "yes" && rows > 0:
						require.Len(t, got, min(rows+rows/2, 7))
					case grouped == "no":
						require.Len(t, got, 1)
					}
					proc.Free()
					require.Zero(t, proc.Mp().CurrNB())
				})
			}
		}
	}
}

// TestGroupEvaluatesArgumentsThatAreNotRepeatableApart: in
// `sum(rand()), max(rand()), avg(rand())` each aggregate draws its own random
// values, as it does when the operator runs the query's aggregates as they
// are, while the SUM and the COUNT the AVG is finished from share the AVG's
// own draws. The same aggregates over a column share one evaluation of it.
func TestGroupEvaluatesArgumentsThatAreNotRepeatableApart(t *testing.T) {
	double := types.T_float64.ToType()
	random := func() *plan.Expr {
		f, err := function.GetFunctionByName(context.Background(), "rand", nil)
		require.NoError(t, err)
		return &plan.Expr{
			Typ:  f.GetReturnType().PlanType(),
			Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: f.GetEncodedOverloadID(), ObjName: "rand"}}},
		}
	}
	// Every argument is declared NOT NULL, so the two COUNTs share a count of
	// rows: rand() never returns NULL, and column 0 holds none.
	agg := func(id int64, arg *plan.Expr) aggexec.AggFuncExecExpression {
		arg.Typ.NotNullable = true
		return aggexec.MakeAggFunctionExpression(id, false, []*plan.Expr{arg}, nil)
	}
	query := []aggexec.AggFuncExecExpression{
		agg(aggexec.AggIdOfSum, random()), agg(aggexec.AggIdOfMax, random()), agg(aggexec.AggIdOfAvg, random()),
		agg(aggexec.AggIdOfSum, colExprWithType(0, double)), agg(aggexec.AggIdOfMax, colExprWithType(0, double)), agg(aggexec.AggIdOfAvg, colExprWithType(0, double)),
	}
	// sum(rand()) max(rand()) sum(rand()) count(rand()) sum(0) max(0) count(0)
	// count(*): the AVG's COUNT uses the AVG's SUM's draws, MAX and COUNT of
	// the column use the SUM's evaluation of it. The two COUNTs count NULL
	// rows and share the count of rows, which uses the first COUNT's draws.
	sources := []int{0, 1, 2, 2, 4, 4, 4, 2}
	requireSources := func(plan aggexec.GroupAggregates, evaluations []colexec.ExprEvalVector) {
		require.Len(t, plan.Run, len(sources))
		for i, source := range sources {
			require.Equal(t, source, plan.ArgumentSource(i), "aggregate %d of the run", i)
			// Only an aggregate that evaluates its arguments has executors.
			require.Equal(t, source == i, len(evaluations[i].Executor) == 1, "aggregate %d of the run", i)
		}
	}
	for _, stages := range []int{1, 2} {
		t.Run(fmt.Sprintf("stages=%d", stages), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(double, proc.Mp())
			require.NoError(t, vector.AppendFixed(input.Vecs[0], 0.5, false, proc.Mp()))
			input.SetRowCount(1)

			var final []*batch.Batch
			if stages == 1 {
				op := newGroupOp(proc, nil, query)
				child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
				op.AppendChild(child)
				require.NoError(t, op.Prepare(proc))
				final = collectBatches(t, op, proc)
				requireSources(op.ctr.aggPlan, op.ctr.aggArgEvaluate)
				defer op.Free(proc, false, nil)
				defer child.Free(proc, false, nil)
			} else {
				partial := newGroupOp(proc, nil, query)
				partial.NeedEval = false
				child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
				partial.AppendChild(child)
				require.NoError(t, partial.Prepare(proc))
				outputs := collectBatches(t, partial, proc)
				partials := make([]*batch.Batch, 0, len(outputs))
				for _, bat := range outputs {
					partials = append(partials, cloneBatch(t, proc, bat))
				}
				requireSources(partial.ctr.aggPlan, partial.ctr.aggArgEvaluate)
				partial.Free(proc, false, nil)
				child.Free(proc, false, nil)
				merge := newMergeGroupOf(partial, query)
				mergeChild := colexec.NewMockOperator().WithBatchs(partials)
				merge.AppendChild(mergeChild)
				require.NoError(t, merge.Prepare(proc))
				final = collectBatches(t, merge, proc)
				require.Equal(t, len(sources), len(merge.ctr.aggPlan.Run))
				defer merge.Free(proc, false, nil)
				defer mergeChild.Free(proc, false, nil)
			}

			var row []float64
			for _, bat := range final {
				for _, vec := range bat.Vecs[:len(query)] {
					require.Equal(t, 1, vec.Length())
					row = append(row, vector.MustFixedColNoTypeCheck[float64](vec)[0])
				}
			}
			require.Len(t, row, len(query))
			// Three draws from [0, 1): equal only by an improbable accident.
			require.NotEqual(t, row[0], row[1])
			require.NotEqual(t, row[0], row[2])
			require.NotEqual(t, row[1], row[2])
			require.Equal(t, []float64{0.5, 0.5, 0.5}, row[3:])
			proc.Free()
		})
	}
}
