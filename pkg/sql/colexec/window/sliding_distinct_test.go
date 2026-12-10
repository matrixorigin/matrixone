// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package window

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func distinctTestWindow(id int64, name string, typ types.Type, frame *plan.FrameClause) *Window {
	spec := makeAggWindowSpec(name)
	spec.GetW().Frame = frame
	return &Window{
		WinSpecList: []*plan.Expr{spec},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(id, true, []*plan.Expr{newColExprWithType(0, typ)}, nil),
		},
	}
}

func evalDistinctTestWindow(w *Window, proc *process.Process, vec *vector.Vector, start, end int) (*vector.Vector, error) {
	ctr := &w.ctr
	in := batch.NewWithSize(0)
	in.SetRowCount(vec.Length())
	ctr.bat = in
	ctr.aggVecs = []colexec.ExprEvalVector{{Vec: []*vector.Vector{vec}}}
	defer func() { ctr.bat, ctr.aggVecs = nil, nil }()
	return ctr.processAggregateFuncRange(0, w, proc, start, end)
}

func expectedDistinctFrames(t *testing.T, id int64, interval [][2]int, vec *vector.Vector, mp *mpool.MPool) *vector.Vector {
	t.Helper()
	exec, err := aggexec.MakeAgg(mp, id, true, *vec.GetType())
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, aggexec.GrowWindowGroups(exec, len(interval)))
	fill, err := aggexec.BindWindowFill(exec, []*vector.Vector{vec})
	require.NoError(t, err)
	for group, bounds := range interval {
		for row := bounds[0]; row < bounds[1]; row++ {
			require.NoError(t, fill(group, row))
		}
	}
	vecs, err := aggexec.FlushWithContext(t.Context(), exec)
	require.NoError(t, err)
	expected, err := aggexec.MergeSplitResult(vecs)
	require.NoError(t, err)
	t.Cleanup(func() { expected.Free(mp) })
	return expected
}

func rowsDistinctFrame(start plan.FrameBound_BoundType, preceding uint64, end plan.FrameBound_BoundType, following uint64) *plan.FrameClause {
	bound := func(kind plan.FrameBound_BoundType, offset uint64) *plan.FrameBound {
		return &plan.FrameBound{Type: kind, Val: &plan.Expr{
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: offset}}},
		}}
	}
	return &plan.FrameClause{
		Type: plan.FrameClause_ROWS, Start: bound(start, preceding), End: bound(end, following),
	}
}

func TestSlidingDistinctWindowFrames(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		proc.Free()
	})
	// The first two rows are equal under the scaled FLOAT key. The second
	// becomes the representative after the first exits. Infinity also exits
	// without corrupting the next finite result.
	typ := types.T_float32.ToType()
	typ.Scale = 1
	in := vector.NewVec(typ, mp)
	t.Cleanup(func() { in.Free(mp) })
	require.NoError(t, vector.AppendFixedList(in,
		[]float32{1.21, 1.22, float32(math.Inf(1)), 0, 4.2, 1.21, 1.22, 2.3},
		[]bool{false, false, false, true, false, false, false, false}, mp))
	order := testutil.MakeInt32Vector([]int32{1, 1, 2, 4, 4, 1, 1, 6}, nil, mp)
	t.Cleanup(func() { order.Free(mp) })

	for _, frame := range []struct {
		name     string
		spec     *plan.FrameClause
		interval [][2]int
	}{
		{"rows", rowsDistinctFrame(plan.FrameBound_PRECEDING, 1, plan.FrameBound_CURRENT_ROW, 0),
			[][2]int{{0, 1}, {0, 2}, {1, 3}, {2, 4}, {3, 5}, {5, 6}, {5, 7}, {6, 8}}},
		{"following and empty", rowsDistinctFrame(plan.FrameBound_FOLLOWING, 1, plan.FrameBound_FOLLOWING, 2),
			[][2]int{{1, 3}, {2, 4}, {3, 5}, {4, 5}, {5, 5}, {6, 8}, {7, 8}, {8, 8}}},
		{"range", &plan.FrameClause{
			Type:  plan.FrameClause_RANGE,
			Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, Val: intervalInt64(1)},
			End:   &plan.FrameBound{Type: plan.FrameBound_CURRENT_ROW},
		}, [][2]int{{0, 2}, {0, 2}, {0, 3}, {3, 5}, {3, 5}, {5, 7}, {5, 7}, {7, 8}}},
	} {
		for _, fn := range []struct {
			id   int64
			name string
		}{{aggexec.AggIdOfCountColumn, "count"}, {aggexec.AggIdOfSum, "sum"}, {aggexec.AggIdOfAvg, "avg"}} {
			t.Run(frame.name+"/"+fn.name, func(t *testing.T) {
				w := distinctTestWindow(fn.id, fn.name, typ, frame.spec)
				t.Cleanup(func() { w.Free(proc, false, nil) })
				w.ctr.ps = []int64{0, 5}
				if frame.spec.Type == plan.FrameClause_RANGE {
					w.ctr.os = []int64{0, 2, 3, 5, 7}
					w.ctr.orderVecs = []colexec.ExprEvalVector{{Vec: []*vector.Vector{order}}}
					t.Cleanup(func() { w.ctr.orderVecs = nil })
				}
				want := expectedDistinctFrames(t, fn.id, frame.interval, in, mp)
				for _, chunk := range [][2]int{{0, 1}, {1, 4}, {4, 8}} {
					got, err := evalDistinctTestWindow(w, proc, in, chunk[0], chunk[1])
					require.NoError(t, err)
					t.Cleanup(func() { w.ctr.allocation.FreeVector(proc, got) })
					require.Equal(t, *want.GetType(), *got.GetType())
					require.Equal(t, chunk[1]-chunk[0], got.Length())
					for i := 0; i < got.Length(); i++ {
						row := chunk[0] + i
						require.Equal(t, want.IsNull(uint64(row)), got.IsNull(uint64(i)), "row %d", row)
						if !got.IsNull(uint64(i)) {
							require.Equal(t, want.GetRawBytesAt(row), got.GetRawBytesAt(i), "row %d", row)
						}
					}
					if chunk[1] < in.Length() {
						require.NotNil(t, w.ctr.runningDistinct)
					}
				}
				require.Nil(t, w.ctr.runningDistinct)
			})
		}
	}
}

func TestSlidingDistinctWindowAccountCleanup(t *testing.T) {
	const limit = 1 << 20
	proc, budget, account := localRankTestBudget(t, limit)
	typ := types.T_varchar.ToType()
	in := vector.NewVec(typ, proc.Mp())
	t.Cleanup(func() { in.Free(proc.Mp()) })
	for _, val := range []string{"a", "a", "b", "a", "c"} {
		require.NoError(t, vector.AppendBytes(in, []byte(val), false, proc.Mp()))
	}
	w := distinctTestWindow(aggexec.AggIdOfCountColumn, "count", typ,
		rowsDistinctFrame(plan.FrameBound_PRECEDING, 1, plan.FrameBound_CURRENT_ROW, 0))
	require.NoError(t, w.SetAllocationAccount(account))
	t.Cleanup(func() { w.Free(proc, false, nil) })
	start := func() {
		t.Helper()
		out, err := evalDistinctTestWindow(w, proc, in, 0, 2)
		require.NoError(t, err)
		defer w.ctr.allocation.FreeVector(proc, out)
		require.Equal(t, []int64{1, 1}, vector.MustFixedColWithTypeCheck[int64](out))
	}
	start()
	require.Positive(t, budget.Used(), "member keys and table remain charged across chunks")
	func() {
		saturation := uint64(limit) - budget.Used()
		require.NoError(t, budget.AcquireAllocationCapacity(saturation))
		defer budget.ReleaseAllocationCapacity(saturation)
		out, err := evalDistinctTestWindow(w, proc, in, 2, 4)
		require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
		require.Nil(t, out)
		require.Nil(t, w.ctr.runningDistinct)
	}()
	require.Zero(t, budget.Used())
	w.Reset(proc, true, mpool.ErrAllocationAccountCapacity)

	start()
	func() {
		old := proc.Ctx
		ctx, cancel := context.WithCancel(old)
		cancel()
		proc.Ctx = ctx
		defer func() { proc.Ctx = old }()
		out, err := evalDistinctTestWindow(w, proc, in, 2, 5)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, out)
	}()
	require.Zero(t, budget.Used())
	w.Reset(proc, true, context.Canceled)

	start()
	w.Reset(proc, false, nil)
	require.Zero(t, budget.Used(), "early stop releases the current frame")
	out, err := evalDistinctTestWindow(w, proc, in, 0, 5)
	require.NoError(t, err)
	defer w.ctr.allocation.FreeVector(proc, out)
	require.Equal(t, []int64{1, 1, 2, 2, 2}, vector.MustFixedColWithTypeCheck[int64](out))
}

func TestSlidingDistinctWindowGrowth(t *testing.T) {
	proc, budget, account := localRankTestBudget(t, 1<<20)
	mp := proc.Mp()
	values := []int32{3, 3, 1, 2, 4, 5, 6, 6, 8, 9, 8, 3, 3, 3, 90, 2, 2}
	in := testutil.MakeInt32Vector(values, nil, mp)
	t.Cleanup(func() { in.Free(mp) })
	w := distinctTestWindow(aggexec.AggIdOfSum, "sum", *in.GetType(),
		rowsDistinctFrame(plan.FrameBound_PRECEDING, 5, plan.FrameBound_CURRENT_ROW, 0))
	require.NoError(t, w.SetAllocationAccount(account))
	t.Cleanup(func() { w.Free(proc, false, nil) })
	out, err := evalDistinctTestWindow(w, proc, in, 0, in.Length())
	require.NoError(t, err)
	defer func() {
		w.ctr.allocation.FreeVector(proc, out)
		require.Zero(t, budget.Used(), "completed window releases its grown metadata")
	}()
	for row := range values {
		members := make(map[int32]struct{})
		var want int64
		for _, v := range values[max(0, row-5) : row+1] {
			if _, ok := members[v]; !ok {
				members[v] = struct{}{}
				want += int64(v)
			}
		}
		require.Equal(t, types.Decimal128FromInt64(want),
			vector.GetFixedAtNoTypeCheck[types.Decimal128](out, row), "frame ending at row %d", row)
	}
}

func TestSlidingDistinctWindowDecimalError(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	t.Cleanup(proc.Free)
	typ := types.New(types.T_decimal256, 65, 0)
	in := vector.NewVec(typ, mp)
	t.Cleanup(func() { in.Free(mp) })
	maxValue, err := types.ParseDecimal256(strings.Repeat("9", 65), 65, 0)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixedList(in, []types.Decimal256{
		maxValue, types.Decimal256FromInt64(1), maxValue,
	}, nil, mp))
	w := distinctTestWindow(aggexec.AggIdOfSum, "sum", typ,
		rowsDistinctFrame(plan.FrameBound_PRECEDING, 1, plan.FrameBound_CURRENT_ROW, 0))
	t.Cleanup(func() { w.Free(proc, false, nil) })

	// The first frame can be published without computing the second.
	first, err := evalDistinctTestWindow(w, proc, in, 0, 1)
	require.NoError(t, err)
	defer w.ctr.allocation.FreeVector(proc, first)
	require.Equal(t, maxValue, vector.GetFixedAtNoTypeCheck[types.Decimal256](first, 0))

	exec, err := aggexec.MakeAgg(mp, aggexec.AggIdOfSum, true, typ)
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, aggexec.GrowWindowGroups(exec, 1))
	require.NoError(t, exec.Fill(0, 0, []*vector.Vector{in}))
	require.NoError(t, exec.Fill(0, 1, []*vector.Vector{in}))
	_, wantErr := aggexec.FlushWithContext(t.Context(), exec)
	require.Error(t, wantErr)
	out, err := evalDistinctTestWindow(w, proc, in, 1, 3)
	require.EqualError(t, err, wantErr.Error())
	require.Nil(t, out)
	require.Nil(t, w.ctr.runningDistinct)
}
