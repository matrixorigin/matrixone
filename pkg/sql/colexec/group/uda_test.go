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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// udaSumAgg is a user-defined SUM of column pos: a strict '+' without
// INITCOND, with or without a COMBINEFUNC.
func udaSumAgg(t *testing.T, pos int32, combine bool) aggexec.AggFuncExecExpression {
	plus, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "+",
		[]*plan.Expr{colExpr(0, types.T_int64), colExpr(1, types.T_int64)})
	require.NoError(t, err)
	def := &plan.UdaDefinition{
		Name:        "uda_sum",
		StateTypes:  []*plan.Type{{Id: int32(types.T_int64)}},
		Sfunc:       []*plan.Expr{plus},
		SfuncStrict: true,
	}
	if combine {
		def.Combinefunc, def.CombinefuncStrict = []*plan.Expr{plus}, true
	}
	encoded, err := def.Marshal()
	require.NoError(t, err)
	config, err := (&plan.UdaConfig{Definition: encoded}).Marshal()
	require.NoError(t, err)
	return aggexec.MakeAggFunctionExpression(aggexec.AggIdOfUda, false,
		[]*plan.Expr{colExpr(pos, types.T_int64)}, config)
}

func udaInput(proc *process.Process, groups []int32, values []int64) *batch.Batch {
	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector(groups, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt64Vector(values, nil, proc.Mp())
	input.SetRowCount(len(groups))
	return input
}

// sums reads a (group, sum) result. Collect it with
// collectSortRollupBatches: the operator reuses its output batch.
func sums(bats []*batch.Batch) map[int32]int64 {
	out := map[int32]int64{}
	for _, b := range bats {
		groups := vector.MustFixedColNoTypeCheck[int32](b.Vecs[0])
		for i, g := range groups {
			out[g] = vector.GetFixedAtNoTypeCheck[int64](b.Vecs[1], i)
		}
	}
	return out
}

// A partial group of a user-defined aggregate with COMBINEFUNC hands its
// states to a merge group, which combines them; a reset group runs again
// with the same programs.
func TestUdaPartialAndMerge(t *testing.T) {
	proc := testutil.NewProcess(t)
	partial := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{udaSumAgg(t, 1, true)})
	partial.NeedEval = false
	partials := make([]*batch.Batch, 0, 2)
	for run := range 2 {
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			udaInput(proc, []int32{1, 2, 1}, []int64{1, 10, 2}),
			udaInput(proc, []int32{2, 1}, []int64{20, int64(4 * (run + 1))}),
		})
		partial.Children = nil
		partial.AppendChild(child)
		require.NoError(t, partial.Prepare(proc))
		require.True(t, partial.ctr.canSpill())
		partials = append(partials, collectSortRollupBatches(t, partial, proc)...)
		partial.Reset(proc, false, nil)
		child.Free(proc, false, nil)
	}
	partial.Free(proc, false, nil)

	mergeChild := colexec.NewMockOperator().WithBatchs(partials)
	merge := newMergeGroupOf(partial, []aggexec.AggFuncExecExpression{udaSumAgg(t, 1, true)})
	merge.AppendChild(mergeChild)
	t.Cleanup(func() {
		merge.Free(proc, false, nil)
		mergeChild.Free(proc, false, nil)
		proc.Free()
	})
	require.NoError(t, merge.Prepare(proc))
	require.Equal(t, map[int32]int64{1: 3 + 4 + 3 + 8, 2: 60}, sums(collectSortRollupBatches(t, merge, proc)))
}

// Under a tiny memory limit the group spills an aggregate with COMBINEFUNC,
// whose states merge when they reload, and keeps one without COMBINEFUNC
// resident; both sum right.
func TestUdaSpillNeedsCombine(t *testing.T) {
	const rows, groups = 2000, 50
	keys := make([]int32, rows)
	values := make([]int64, rows)
	want := map[int32]int64{}
	for i := range keys {
		keys[i], values[i] = int32(i%groups), int64(i)
		want[keys[i]] += values[i]
	}
	for _, combine := range []bool{true, false} {
		t.Run(map[bool]string{true: "combine", false: "single-stage"}[combine], func(t *testing.T) {
			proc := testutil.NewProcess(t)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{udaInput(proc, keys, values)})
			g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
				[]aggexec.AggFuncExecExpression{udaSumAgg(t, 1, combine)})
			g.SpillMem = 2
			g.AppendChild(child)
			t.Cleanup(func() {
				g.Free(proc, false, nil)
				child.Free(proc, false, nil)
				proc.Free()
			})
			require.NoError(t, g.Prepare(proc))
			require.Equal(t, want, sums(collectSortRollupBatches(t, g, proc)))
			if combine {
				require.Positive(t, g.OpAnalyzer.GetOpStats().SpillRows)
			} else {
				require.Zero(t, g.OpAnalyzer.GetOpStats().SpillRows)
			}
		})
	}
}

// udaConcatAgg concatenates text column pos in row order: a varlena state,
// whose growth the executor reserves from the current state.
func udaConcatAgg(t *testing.T, pos int32) aggexec.AggFuncExecExpression {
	concat, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "concat",
		[]*plan.Expr{colExpr(0, types.T_text), colExpr(1, types.T_text)})
	require.NoError(t, err)
	def := &plan.UdaDefinition{
		Name:        "uda_concat",
		StateTypes:  []*plan.Type{{Id: int32(types.T_text)}},
		Initcond:    []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: ""}}}}},
		Sfunc:       []*plan.Expr{concat},
		SfuncStrict: true,
	}
	encoded, err := def.Marshal()
	require.NoError(t, err)
	config, err := (&plan.UdaConfig{Definition: encoded}).Marshal()
	require.NoError(t, err)
	return aggexec.MakeAggFunctionExpression(aggexec.AggIdOfUda, false,
		[]*plan.Expr{colExpr(pos, types.T_text)}, config)
}

// The ordered ROLLUP keeps a user-defined aggregate's buffered rows (it does
// not reuse the state as a single group), and fills one that reserves its
// growth from its state a unit at a time.
func TestUdaSortRollup(t *testing.T) {
	const rows, per = 700, 100
	keys := make([]int32, rows)
	nums := make([]int64, rows)
	strs := make([]string, rows)
	sum, cat := map[int32]int64{}, map[int32]string{}
	var total int64
	var all string
	for i := range keys {
		keys[i], nums[i], strs[i] = int32(i/per), int64(i), fmt.Sprint(i%10)
		sum[keys[i]] += nums[i]
		cat[keys[i]] += strs[i]
		total += nums[i]
		all += strs[i]
	}
	for _, text := range []bool{false, true} {
		t.Run(fmt.Sprintf("text=%v", text), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			input := batch.NewWithSize(2)
			input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
			agg := udaSumAgg(t, 1, false)
			if text {
				input.Vecs[1] = testutil.MakeTextVector(strs, nil, proc.Mp())
				agg = udaConcatAgg(t, 1)
			} else {
				input.Vecs[1] = testutil.MakeInt64Vector(nums, nil, proc.Mp())
			}
			input.SetRowCount(rows)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{agg})
			g.SortRollup = true
			g.AppendChild(child)
			var allocation groupTestAllocation
			if text {
				allocation = installGroupTestAllocation(t, g, proc, 64<<20)
			}
			defer func() {
				g.Free(proc, false, nil)
				child.Free(proc, false, nil)
				if text {
					finalizeGroupTestAllocation(t, g, allocation)
				}
				proc.Free()
			}()
			require.NoError(t, g.Prepare(proc))
			require.Equal(t, text, g.ctr.sortRollup.reservesFromState)
			got := map[string]string{}
			for _, b := range collectSortRollupBatches(t, g, proc) {
				for i := range b.RowCount() {
					key := "total"
					if !b.Vecs[0].IsNull(uint64(i)) {
						key = fmt.Sprint(vector.GetFixedAtNoTypeCheck[int32](b.Vecs[0], i))
					}
					if text {
						got[key] = b.Vecs[1].GetStringAt(i)
					} else {
						got[key] = fmt.Sprint(vector.GetFixedAtNoTypeCheck[int64](b.Vecs[1], i))
					}
				}
			}
			want := map[string]string{}
			for k := range sum {
				if text {
					want[fmt.Sprint(k)] = cat[k]
				} else {
					want[fmt.Sprint(k)] = fmt.Sprint(sum[k])
				}
			}
			want["total"] = fmt.Sprint(total)
			if text {
				want["total"] = all
			}
			require.Equal(t, want, got)
		})
	}
}

// With room for more allocations but less than the early spill margin,
// only aggregates whose states can be combined should request a spill.
func TestUdaAdaptiveSpillNeedsCombine(t *testing.T) {
	const capacity, safety = 64 << 20, 4 << 20
	for _, combine := range []bool{true, false} {
		t.Run(map[bool]string{true: "combine", false: "single-stage"}[combine], func(t *testing.T) {
			available := uint64(capacity)
			budget := process.NewMemoryHeadroomBudgetForTesting(capacity, safety,
				func() (uint64, bool) { return available, true })
			generation, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer generation.Close()
			proc := testutil.NewProcess(t)
			defer proc.Free()
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
			g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
				[]aggexec.AggFuncExecExpression{udaSumAgg(t, 1, combine)})
			g.SpillMem = 0
			allocation := installGroupTestAllocation(t, g, proc, capacity, generation)
			defer func() {
				g.Free(proc, false, nil)
				finalizeGroupTestAllocation(t, g, allocation)
			}()
			require.NoError(t, g.Prepare(proc))
			require.NoError(t, g.ctr.ensureMemoryGrowthParticipant(1))
			require.NotNil(t, g.ctr.memoryGrowthParticipant)
			input := udaInput(proc, []int32{1, 2, 1}, []int64{1, 10, 2})
			defer input.Clean(proc.Mp())
			_, err = g.buildOneBatch(proc, input)
			require.NoError(t, err)
			require.Equal(t, combine, g.ctr.canSpill())
			spill, err := g.ctr.needAdaptiveSpillForGrowth(g.OpAnalyzer, 0)
			require.NoError(t, err)
			require.False(t, spill)

			// The test account uses a separate registry, so its outstanding
			// charges are subtracted from the sample as unbacked growth.
			used := uint64(g.ctr.memUsed())
			headroom := min(used/16, uint64(safety/2))
			require.Positive(t, headroom)
			available = safety + generation.Used() + headroom
			limit, err := g.ctr.memoryGrowthParticipant.RetainedLimit(used)
			require.NoError(t, err)
			require.Greater(t, limit, used)
			// Refresh the advisory limit as on a new batch, rather than
			// reusing the ample sample cached by the previous chunk.
			g.ctr.adaptiveLimit = 0
			spill, err = g.ctr.needAdaptiveSpillForChunk(g.OpAnalyzer, 0)
			require.NoError(t, err)
			require.Equal(t, combine, spill)

			// A finite allocation that still fits the ordinary share must not
			// reject a single-stage UDA. Crossing that share must still trigger
			// capacity handling for both variants, even without the margin.
			remaining := limit - used
			require.Greater(t, remaining, uint64(1))
			spill, err = g.ctr.needAdaptiveSpillForChunk(g.OpAnalyzer, remaining-1)
			require.NoError(t, err)
			require.Equal(t, combine, spill)
			spill, err = g.ctr.needAdaptiveSpillForChunk(g.OpAnalyzer, remaining+1)
			require.NoError(t, err)
			require.True(t, spill)
			if !combine {
				retried, err := g.retryBuildBatchAfterCapacity(proc, mpool.ErrAllocationAccountCapacity)
				require.False(t, retried)
				require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
			}
		})
	}
}
