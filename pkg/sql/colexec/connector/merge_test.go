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

package connector

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// mergeTestBatch holds rows next, next+1, ... as an int64 and a varchar
// column. A constant batch repeats one value in a constant int64 column.
func mergeTestBatch(t *testing.T, proc *process.Process, next, rows int, constant bool) *batch.Batch {
	bat := batch.NewWithSize(2)
	if constant {
		var err error
		bat.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(next), rows, proc.Mp())
		require.NoError(t, err)
	} else {
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	}
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for i := 0; i < rows; i++ {
		if !constant {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(next+i), false, proc.Mp()))
		}
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(fmt.Sprintf("row-%d", next+i)), false, proc.Mp()))
	}
	bat.SetRowCount(rows)
	return bat
}

type mergeTestOutput struct {
	sizes []int
	ints  []int64
	strs  []string
}

// runMergeTest runs a connector over inputs and returns what its receiver got.
// failAfter > 0 stops the pipeline after that many Calls and resets it as failed.
func runMergeTest(t *testing.T, merge bool, inputs []*batch.Batch, failAfter int) (mergeTestOutput, *Connector) {
	return runMergeTestWith(t, merge, inputs, failAfter, false)
}

// stopWithLastOperator returns its last batch with ExecStop, as a source may:
// the pipeline then makes no further Call.
type stopWithLastOperator struct {
	*colexec.MockOperator
	left int
}

func (op *stopWithLastOperator) Call(proc *process.Process) (vm.CallResult, error) {
	result, err := op.MockOperator.Call(proc)
	if op.left--; op.left == 0 {
		result.Status = vm.ExecStop
	}
	return result, err
}

// runMergeTestWith is runMergeTest; stopWithLast makes the child return its
// last batch with ExecStop.
func runMergeTestWith(t *testing.T, merge bool, inputs []*batch.Batch, failAfter int, stopWithLast bool) (mergeTestOutput, *Connector) {
	proc := testutil.NewProcess(t)
	mock := colexec.NewMockOperator().WithBatchs(inputs)
	t.Cleanup(func() { mock.Free(proc, false, nil) })
	var child vm.Operator = mock
	if stopWithLast {
		child = &stopWithLastOperator{MockOperator: mock, left: len(inputs)}
	}
	reg := process.NewPipelineEdge(len(inputs)+1, 1)
	conn := NewArgument().WithReg(reg)
	conn.MergeSmallBatches = merge
	conn.AppendChild(child)
	require.NoError(t, conn.Prepare(proc))

	receiver := process.InitPipelineSignalReceiver(context.Background(), []*process.WaitRegister{reg})
	got := make(chan mergeTestOutput, 1)
	go func() {
		var out mergeTestOutput
		for {
			bat, err := receiver.GetNextBatch(nil)
			if err != nil || bat == nil {
				got <- out
				return
			}
			if bat.IsEmpty() {
				continue
			}
			out.sizes = append(out.sizes, bat.RowCount())
			for i := 0; i < bat.RowCount(); i++ {
				out.ints = append(out.ints, vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[0], i))
				out.strs = append(out.strs, bat.Vecs[1].GetStringAt(i))
			}
		}
	}()
	for calls := 1; ; calls++ {
		result, err := conn.Call(proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop {
			conn.Reset(proc, false, nil)
			break
		}
		if calls == failAfter {
			conn.Reset(proc, true, moerr.NewInternalErrorNoCtx("stop"))
			break
		}
	}
	out := <-got
	conn.CleanupDeferredSpool()
	conn.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB(), "pending rows and spool copies are released")
	return out, conn
}

func TestConnectorMergeSmallBatches(t *testing.T) {
	big := mergeRows
	// Each run owns its inputs: the child frees them.
	inputs := func(t *testing.T) []*batch.Batch {
		proc := testutil.NewProcess(t)
		recursive := mergeTestBatch(t, proc, 11000, 3, false)
		recursive.Recursive = 1
		return []*batch.Batch{
			mergeTestBatch(t, proc, 0, 3, false),
			mergeTestBatch(t, proc, 3, 5, false),
			mergeTestBatch(t, proc, 8, 2, true), // constant column
			mergeTestBatch(t, proc, 10, big, false),
			mergeTestBatch(t, proc, 10+big, 2, false),
			mergeTestBatch(t, proc, 12+big, 4000, false),
			mergeTestBatch(t, proc, 4012+big, 5000, false),
			mergeTestBatch(t, proc, 9012+big, 7, false),
			recursive,
			mergeTestBatch(t, proc, 11003, 1, false),
		}
	}
	var want mergeTestOutput
	for _, bat := range inputs(t) {
		for i := 0; i < bat.RowCount(); i++ {
			want.ints = append(want.ints, vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[0], i))
			want.strs = append(want.strs, bat.Vecs[1].GetStringAt(i))
		}
	}

	t.Run("off", func(t *testing.T) {
		out, _ := runMergeTest(t, false, inputs(t), 0)
		require.Equal(t, []int{3, 5, 2, big, 2, 4000, 5000, 7, 3, 1}, out.sizes)
		require.Equal(t, want.ints, out.ints)
		require.Equal(t, want.strs, out.strs)
	})
	t.Run("on", func(t *testing.T) {
		out, conn := runMergeTest(t, true, inputs(t), 0)
		// 3+5+2 merged until the full batch; 2+4000 sent before 5000, which is
		// over half a batch and goes out as it is; 7 sent before the recursive
		// batch, which is never merged; the last row sent when the input ends.
		require.Equal(t, []int{10, big, 4002, 5000, 7, 3, 1}, out.sizes)
		require.Equal(t, want.ints, out.ints)
		require.Equal(t, want.strs, out.strs)
		require.Nil(t, conn.ctr.pending)
	})
}

// A merged batch never exceeds the usual batch size. A hash build adds each
// batch to its local domain, which stops filtering the probe side for good
// once one batch is larger than LocalDomainBatchRows.
func TestConnectorMergedBatchSizeBound(t *testing.T) {
	require.LessOrEqual(t, mergeRows, runtimefilter.LocalDomainBatchRows)
	half := mergeRows / 2
	for _, tc := range []struct{ rows, want []int }{
		{[]int{3000, 3000, 3000, 3000, 3000}, []int{6000, 6000, 3000}},
		{[]int{half, half, 1}, []int{mergeRows, 1}},
		{[]int{half, half - 1, 2}, []int{mergeRows - 1, 2}},
		{[]int{half + 1, half + 1, 1}, []int{half + 1, half + 1, 1}},
		{[]int{1, half + 1, 1, 1}, []int{1, half + 1, 2}},
	} {
		// The last batch comes alone, or with ExecStop: both send all rows.
		for _, stopWithLast := range []bool{false, true} {
			t.Run(fmt.Sprint(tc.rows, stopWithLast), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				inputs := make([]*batch.Batch, 0, len(tc.rows))
				next := 0
				for _, n := range tc.rows {
					inputs = append(inputs, mergeTestBatch(t, proc, next, n, false))
					next += n
				}
				out, _ := runMergeTestWith(t, true, inputs, 0, stopWithLast)
				require.Equal(t, tc.want, out.sizes)
				require.Len(t, out.ints, next)
				for i, v := range out.ints {
					require.EqualValues(t, i, v)
				}
			})
		}
	}
}

// Rows merged but not sent when the pipeline fails are freed by Reset.
func TestConnectorMergeSmallBatchesFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []*batch.Batch{
		mergeTestBatch(t, proc, 0, 3, false),
		mergeTestBatch(t, proc, 3, 5, false),
		mergeTestBatch(t, proc, 8, 2, false),
	}
	out, conn := runMergeTest(t, true, inputs, 2)
	require.Empty(t, out.sizes, "nothing reached the batch size")
	require.Nil(t, conn.ctr.pending)
	require.False(t, conn.ctr.ended)
}

// A child that returns its last rows with ExecStop ends the pipeline at once:
// the rows merged so far, that batch included, are sent before it ends.
func TestConnectorMergeSmallBatchesStopWithLast(t *testing.T) {
	for _, rows := range [][]int{{1}, {3, 5}, {3, 0}} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			inputs := make([]*batch.Batch, 0, len(rows))
			next, total := 0, 0
			for _, n := range rows {
				inputs = append(inputs, mergeTestBatch(t, proc, next, n, false))
				next += n
				total += n
			}
			out, conn := runMergeTestWith(t, true, inputs, 0, true)
			require.Equal(t, []int{total}, out.sizes)
			require.Len(t, out.ints, total)
			require.Nil(t, conn.ctr.pending)
		})
	}
}
