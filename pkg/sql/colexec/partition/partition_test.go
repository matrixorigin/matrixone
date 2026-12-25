// Copyright 2021 Matrix Origin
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

package partition

import (
	"bytes"
	"context"
	"math"
	"math/bits"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// add unit tests for cases
type partitionTestCase struct {
	arg  *Partition
	proc *process.Process
}

func makeTestCases(t *testing.T) []partitionTestCase {
	return []partitionTestCase{
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			arg: &Partition{
				OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32), Flag: 0}},
			},
		},
	}
}

func TestString(t *testing.T) {
	buf := new(bytes.Buffer)
	for _, tc := range makeTestCases(t) {
		tc.arg.String(buf)
	}
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
	}
}

func TestPartition(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		resetChildren(tc.arg, tc.proc.Mp())
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)

		tc.arg.Reset(tc.proc, false, nil)

		resetChildren(tc.arg, tc.proc.Mp())
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		tc.arg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		colexec.FreeMockChildren(tc.arg)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestPartitionOutputHonorsCancellation(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &Partition{
		OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32)}},
	}
	require.NoError(t, arg.Prepare(proc))

	bat := testbatch.Partition(1, proc.Mp())
	arg.ctr.batchList = append(arg.ctr.batchList, bat)
	require.NoError(t, arg.ctr.evaluateOrderColumn(proc, 0))
	arg.ctr.indexList = []int64{0}
	arg.ctr.status = eval

	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	cancel()

	_, err := arg.Call(proc)
	require.ErrorIs(t, err, context.Canceled)

	arg.Free(proc, true, err)
	colexec.FreeMockChildren(arg)
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

// countComparisons makes compares[0] count its calls.
func countComparisons(compares vector.SQLCompares) *int {
	count, compare := new(int), compares[0]
	compares[0] = func(a vector.SQLColumn, i int64, b vector.SQLColumn, j int64) int {
		*count++
		return compare(a, i, b, j)
	}
	return count
}

func TestPartitionHeapMergeScalesWithRunCount(t *testing.T) {
	const runs, rowsPerRun = 32, 16
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &Partition{OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32)}}}
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, arg.Prepare(proc))
	for run := 0; run < runs; run++ {
		keys := make([]int32, rowsPerRun)
		payload := make([]int64, rowsPerRun)
		for row := range keys {
			keys[row] = int32(row*runs + run)
			payload[row] = int64(keys[row])
		}
		arg.ctr.batchList = append(arg.ctr.batchList, makeHashPartitionBatch(t, proc, keys, nil, payload))
		require.NoError(t, arg.ctr.evaluateOrderColumn(proc, run))
		require.Same(t, arg.ctr.batchList[run].Vecs[0], arg.ctr.orderKeys[run][0].Vector())
	}
	arg.ctr.indexList = make([]int64, runs)
	comparisons := countComparisons(arg.ctr.compares)
	for key := 0; key < runs*rowsPerRun; key++ {
		result := vm.NewCallResult()
		done, err := arg.ctr.pickAndSend(proc, &result)
		require.NoError(t, err)
		require.Equal(t, []int64{int64(key)}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
		require.Equal(t, key == runs*rowsPerRun-1, done)
	}
	// Count comparisons, not elapsed time: each singleton group needs at most
	// two comparisons per heap level plus bounded initialization/boundary work.
	require.Less(t, *comparisons, runs*rowsPerRun*(2*bits.Len(uint(runs))+4))
	require.Empty(t, arg.ctr.batchList)
	require.Empty(t, arg.ctr.mergeHeap)
}

func TestPartitionHeapMergeCompleteLargeGroupAndCancellation(t *testing.T) {
	for _, cancelDuringCopy := range []bool{false, true} {
		name := "complete_group"
		if cancelDuringCopy {
			name = "cancel_during_group"
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			arg := &Partition{OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32)}}}
			var child *colexec.MockOperator
			t.Cleanup(func() {
				// Free must also release partially consumed heap inputs without Reset.
				arg.Free(proc, cancelDuringCopy, nil)
				colexec.FreeMockChildren(arg)
				if child != nil {
					child.Free(proc, false, nil)
					colexec.FreeMockChildren(child)
				}
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			const rows = colexec.DefaultBatchSize
			keys := make([]int32, rows)
			payload := make([]int64, rows, rows+1)
			for row := range keys {
				keys[row], payload[row] = 1, int64(row)
			}
			first := makeHashPartitionBatch(t, proc, keys, nil, payload)
			second := makeHashPartitionBatch(t, proc, []int32{1, 2}, nil, []int64{rows, rows + 1})
			child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
			arg.AppendChild(child)
			require.NoError(t, arg.Prepare(proc))
			if cancelDuringCopy {
				// Child/expression calls also check cancellation, so enter the merge
				// directly to make this oracle about cancellation during group copying.
				for i, input := range []*batch.Batch{first, second} {
					owned, err := input.Dup(proc.Mp())
					require.NoError(t, err)
					arg.ctr.batchList = append(arg.ctr.batchList, owned)
					require.NoError(t, arg.ctr.evaluateOrderColumn(proc, i))
				}
				arg.ctr.indexList = []int64{0, 0}
				proc.Ctx = newCancelAfterDoneChecksContext(5)
				result := vm.NewCallResult()
				_, err := arg.ctr.pickAndSend(proc, &result)
				require.ErrorIs(t, err, context.Canceled)
				require.NotEmpty(t, arg.ctr.mergeHeap)
				require.NotNil(t, arg.ctr.buf)
				require.Greater(t, arg.ctr.buf.Vecs[0].Length(), 0)
				require.Less(t, arg.ctr.buf.Vecs[0].Length(), rows)
				return
			}
			result, err := arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, rows+1, result.Batch.RowCount(), "a Window consumer requires one complete group, even above the ordinary batch size")
			require.Equal(t, append(payload, rows), vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
			result, err = arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, []int64{rows + 1}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
			require.Equal(t, vm.ExecStop, result.Status)
		})
	}
}

func TestPartitionHeapMergeComparatorDomain(t *testing.T) {
	for _, tc := range []struct {
		typ     types.T
		enabled bool
	}{
		{types.T_int32, true},
		{types.T_varchar, true},
		{types.T_float64, false},
		{types.T_json, false}, // not a strict ordering for every value
	} {
		ctr := container{}
		require.NoError(t, ctr.generateCompares([]*plan.OrderBySpec{{Expr: newExpression(0, tc.typ)}}))
		require.Equal(t, tc.enabled, ctr.useMergeHeap, tc.typ.String())
	}
}

func BenchmarkPartitionGroupMerge(b *testing.B) {
	for _, mode := range []string{"linear", "heap"} {
		b.Run(mode, func(b *testing.B) {
			const runs, rowsPerRun = 64, 128
			proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
			arg := &Partition{OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32)}}}
			inputs := make([]*batch.Batch, 0, runs)
			b.Cleanup(func() {
				arg.Free(proc, false, nil)
				colexec.FreeMockChildren(arg)
				for _, input := range inputs {
					input.Clean(proc.Mp())
				}
				proc.Free()
				require.Zero(b, proc.Mp().CurrNB())
			})
			for run := 0; run < runs; run++ {
				keys := make([]int32, rowsPerRun)
				payload := make([]int64, rowsPerRun)
				for row := range keys {
					keys[row] = int32((row/8)*runs + run)
					payload[row] = int64(row*runs + run)
				}
				inputs = append(inputs, makeHashPartitionBatch(b, proc, keys, nil, payload))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				b.StopTimer()
				require.NoError(b, arg.Prepare(proc))
				arg.ctr.useMergeHeap = mode == "heap"
				for i, input := range inputs {
					owned, err := input.Dup(proc.Mp())
					require.NoError(b, err)
					arg.ctr.batchList = append(arg.ctr.batchList, owned)
					require.NoError(b, arg.ctr.evaluateOrderColumn(proc, i))
				}
				arg.ctr.indexList = make([]int64, runs)
				b.StartTimer()
				rows := 0
				for len(arg.ctr.batchList) != 0 {
					result := vm.NewCallResult()
					_, err := arg.ctr.pickAndSend(proc, &result)
					require.NoError(b, err)
					rows += result.Batch.RowCount()
				}
				b.StopTimer()
				require.Equal(b, runs*rowsPerRun, rows)
				arg.Reset(proc, false, nil)
				b.StartTimer()
			}
		})
	}
}

func TestPartitionGroupSearchDoesNotRevisitEarlierHeads(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &Partition{OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32)}}}
	t.Cleanup(func() {
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, arg.Prepare(proc))
	for i := 0; i < 2; i++ {
		arg.ctr.batchList = append(arg.ctr.batchList,
			makeHashPartitionBatch(t, proc, []int32{2}, nil, []int64{20 + int64(i)}))
	}
	arg.ctr.batchList = append(arg.ctr.batchList, makeHashPartitionBatch(t, proc,
		[]int32{1, 1, 1, 1, 1, 1, 1, 1, 3}, nil,
		[]int64{0, 1, 2, 3, 4, 5, 6, 7, 30}))
	for i := range arg.ctr.batchList {
		require.NoError(t, arg.ctr.evaluateOrderColumn(proc, i))
	}
	arg.ctr.indexList = make([]int64, len(arg.ctr.batchList))
	comparisons := countComparisons(arg.ctr.compares)
	result := vm.NewCallResult()
	done, err := arg.ctr.pickAndSend(proc, &result)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7},
		vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
	// Fixed initialization/final checks plus linear work within this group.
	// Earlier heads remain 2 throughout: rechecking both for every 1 is waste.
	require.LessOrEqual(t, *comparisons, 2*result.Batch.RowCount()+2*len(arg.ctr.batchList))
}

func TestPartitionGroupSearchPreservesGroupsAndReset(t *testing.T) {
	nullKey := &plan.OrderBySpec{Expr: &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_any)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
	}}
	literalKey := &plan.OrderBySpec{Expr: &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 7}}},
	}}
	idKey := &plan.OrderBySpec{Expr: newExpression(0, types.T_int32)}
	for _, tc := range []struct {
		name     string
		flag     plan.OrderBySpec_OrderByFlag
		keys     [][]int32
		nulls    [][]bool
		labels   [][]string
		specs    []*plan.OrderBySpec
		oneGroup bool
		want     [][]int64
	}{
		{name: "ascending", keys: [][]int32{{2, 2, 4}, {2, 3}, {1, 1, 1, 2, 4}}},
		{name: "null_before_id", keys: [][]int32{{2, 2, 4}, {2, 3}, {1, 1, 1, 2, 4}}, specs: []*plan.OrderBySpec{nullKey, idKey}},
		{name: "literals_after_id", keys: [][]int32{{2, 2, 4}, {2, 3}, {1, 1, 1, 2, 4}}, specs: []*plan.OrderBySpec{idKey, literalKey, nullKey}},
		{name: "only_literals", keys: [][]int32{{2, 2, 4}, {2, 3}, {1, 1, 1, 2, 4}}, specs: []*plan.OrderBySpec{nullKey, literalKey}, oneGroup: true},
		{
			name: "composite_string", keys: [][]int32{{2, 2, 4}, {2, 3}, {1, 1, 1, 2, 4}},
			labels: [][]string{{"a", "b", "z"}, {"a", "x"}, {"z", "z", "z", "b", "z"}},
			specs:  []*plan.OrderBySpec{idKey, {Expr: newExpression(2, types.T_varchar)}},
			want:   [][]int64{{5, 6, 7}, {0, 3}, {1, 8}, {4}, {2, 9}},
		},
		{
			name: "descending_nulls_last", flag: plan.OrderBySpec_DESC | plan.OrderBySpec_NULLS_LAST,
			keys:  [][]int32{{2, 2, 0}, {2, 1}, {3, 3, 3, 2, 0}},
			nulls: [][]bool{{false, false, true}, nil, {false, false, false, false, true}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			specs := tc.specs
			if specs == nil {
				specs = []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32), Flag: tc.flag}}
			}
			arg := &Partition{OrderBySpecs: specs}
			t.Cleanup(func() {
				arg.Reset(proc, false, nil)
				arg.Free(proc, false, nil)
				colexec.FreeMockChildren(arg)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			for run := 0; run < 2; run++ {
				require.NoError(t, arg.Prepare(proc))
				payloads := [][]int64{{0, 1, 2}, {3, 4}, {5, 6, 7, 8, 9}}
				for i, keys := range tc.keys {
					var ns []bool
					if tc.nulls != nil {
						ns = tc.nulls[i]
					}
					input := makeHashPartitionBatch(t, proc, keys, ns, payloads[i])
					arg.ctr.batchList = append(arg.ctr.batchList, input)
					if tc.labels != nil {
						labels := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
						input.Vecs = append(input.Vecs, labels)
						for _, label := range tc.labels[i] {
							require.NoError(t, vector.AppendBytes(labels, []byte(label), false, proc.Mp()))
						}
					}
					require.NoError(t, arg.ctr.evaluateOrderColumn(proc, i))
				}
				arg.ctr.indexList = make([]int64, len(arg.ctr.batchList))
				var groups [][]int64
				for len(arg.ctr.batchList) != 0 {
					result := vm.NewCallResult()
					_, err := arg.ctr.pickAndSend(proc, &result)
					require.NoError(t, err)
					groups = append(groups, append([]int64(nil), vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1])...))
				}
				if tc.oneGroup {
					require.Equal(t, [][]int64{{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}}, groups)
				} else if tc.want != nil {
					require.Equal(t, tc.want, groups)
				} else {
					require.Equal(t, [][]int64{{5, 6, 7}, {0, 1, 3, 8}, {4}, {2, 9}}, groups)
				}
				arg.Reset(proc, false, nil)
			}
		})
	}
}

func newExpression(pos int32, typeID types.T) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: pos,
			},
		},
		Typ: plan.Type{
			Id: int32(typeID),
		},
	}
}

func resetChildren(arg *Partition, m *mpool.MPool) {
	colexec.FreeMockChildren(arg)
	bat1 := testbatch.Partition(1, m)
	bat2 := testbatch.Partition(2, m)
	bat3 := testbatch.Partition(3, m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat2, bat3})
	arg.Children = nil
	arg.AppendChild(op)
}

// NaNs are one group, and a NaN at the head of one run does not split the
// group of a number that several runs hold.
func TestPartitionMergeNaN(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &Partition{OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_float64)}}}
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, arg.Prepare(proc))
	nan := math.NaN()
	for i, keys := range [][]float64{{3, 5}, {nan, nan}, {5, 5, nan}} {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_float64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixedList(bat.Vecs[0], keys, nil, proc.Mp()))
		bat.SetRowCount(len(keys))
		arg.ctr.batchList = append(arg.ctr.batchList, bat)
		require.NoError(t, arg.ctr.evaluateOrderColumn(proc, i))
	}
	arg.ctr.indexList = make([]int64, 3)
	for i, want := range []struct {
		key  float64
		rows int
	}{{3, 1}, {5, 3}, {nan, 3}} {
		result := vm.NewCallResult()
		done, err := arg.ctr.pickAndSend(proc, &result)
		require.NoError(t, err)
		require.Equal(t, i == 2, done)
		require.Equal(t, want.rows, result.Batch.RowCount())
		for _, key := range vector.MustFixedColWithTypeCheck[float64](result.Batch.Vecs[0]) {
			require.True(t, key == want.key || math.IsNaN(key) && math.IsNaN(want.key))
		}
	}
}
