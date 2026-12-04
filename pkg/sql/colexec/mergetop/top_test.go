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

package mergetop

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/top"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	Rows          = 10     // default rows
	BenchmarkRows = 100000 // default rows for benchmark
)

// add unit tests for cases
type testCase struct {
	arg   *MergeTop
	types []types.Type
	proc  *process.Process
}

func genTestCases(t *testing.T) []testCase {
	return []testCase{
		newTestCase(t, []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
		newTestCase(t, []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}}),
		newTestCase(t, []types.Type{types.T_int8.ToType(), types.T_int64.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
		newTestCase(t, []types.Type{types.T_int8.ToType(), types.T_int64.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}}),
		newTestCase(t, []types.Type{types.T_int8.ToType(), types.T_int64.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}, {Expr: newExpression(1), Flag: 0}}),
	}
}

func TestString(t *testing.T) {
	buf := new(bytes.Buffer)
	for _, tc := range genTestCases(t) {
		tc.arg.String(buf)
	}
}

func TestPrepare(t *testing.T) {
	for _, tc := range genTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		tc.arg.Free(tc.proc, false, nil)
	}
}

func TestTop(t *testing.T) {
	for _, tc := range genTestCases(t) {
		tc.proc.Mp().EnableDetailRecording()

		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)

		bats := []*batch.Batch{
			newBatch(tc.types, tc.proc, Rows),
			batch.EmptyBatch,
			newBatch(tc.types, tc.proc, Rows),
		}
		resetChildren(tc.arg, bats)

		for {
			ok, err := vm.Exec(tc.arg, tc.proc)
			if ok.Status == vm.ExecStop || err != nil {
				break
			}
		}

		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.arg.Reset(tc.proc, false, nil)

		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)

		bats = []*batch.Batch{
			newBatch(tc.types, tc.proc, Rows),
			batch.EmptyBatch,
			newBatch(tc.types, tc.proc, Rows),
		}
		resetChildren(tc.arg, bats)

		for {
			ok, err := vm.Exec(tc.arg, tc.proc)
			if ok.Status == vm.ExecStop || err != nil {
				break
			}
		}

		tc.arg.Free(tc.proc, false, nil)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)

		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestMergeTopMaxUint64LimitReturnsAllRows(t *testing.T) {
	batchRows := 7
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()}, 1,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	tc.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(^uint64(0))

	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)

	bats := []*batch.Batch{
		newBatch(tc.types, tc.proc, int64(batchRows)),
	}
	resetChildren(tc.arg, bats)

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, batchRows, result.Batch.RowCount())
	require.Equal(t, vm.ExecStop, result.Status)

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func TestMergeTopOrderedStreamsMergesWithoutRetainingLimitRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Reg.MergeReceivers = []*process.WaitRegister{
		process.NewPipelineEdge(4, 1),
		process.NewPipelineEdge(4, 1),
	}

	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(4)).
		WithFs([]*plan.OrderBySpec{{Expr: newExpression(0)}}).
		WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	t.Cleanup(func() {
		if t.Failed() {
			for _, reg := range proc.Reg.MergeReceivers {
				reg.Abort(context.Canceled)
			}
		}
		arg.Reset(proc, t.Failed(), nil)
		arg.Free(proc, t.Failed(), nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	// Exercise the actual producer/consumer boundary, including resident Top
	// output: an ordered edge must not depend on the producer's storage mode.
	for i, values := range [][]int64{{5, 1, 3}, {6, 2, 4}} {
		func() {
			bat := batch.NewWithSize(1)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
			defer child.Free(proc, false, nil)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for _, value := range values {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, proc.Mp()))
			}
			bat.SetRowCount(len(values))
			producer := top.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(3)).
				WithFs(arg.Fs).WithOrderedOutput()
			producer.AppendChild(child)
			defer producer.Release()
			defer producer.Free(proc, false, nil)
			require.NoError(t, producer.Prepare(proc))
			result, err := producer.Call(proc)
			require.NoError(t, err)
			copied, err := result.Batch.Dup(proc.Mp())
			require.NoError(t, err)
			require.True(t, proc.Reg.MergeReceivers[i].SendDataDirect(proc.Ctx, copied, proc.Mp()))
			require.True(t, proc.Reg.MergeReceivers[i].SendEnd())
		}()
	}
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4},
		vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
	require.Less(t, result.Batch.Size(), mergeTopStreamBatchBytes)
}

func TestMergeTopOrderedStreamsAcrossBatchBoundariesDescending(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Reg.MergeReceivers = []*process.WaitRegister{
		process.NewPipelineEdge(4, 1),
		process.NewPipelineEdge(4, 1),
		process.NewPipelineEdge(1, 1),
	}
	sendInt64Stream(t, proc, proc.Reg.MergeReceivers[0], []int64{9, 7}, []int64{5, 1})
	sendInt64Stream(t, proc, proc.Reg.MergeReceivers[1], []int64{10, 8, 6}, []int64{4, 2})
	require.True(t, proc.Reg.MergeReceivers[2].SendEnd())

	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(7)).
		WithFs([]*plan.OrderBySpec{{Expr: newExpression(0), Flag: plan.OrderBySpec_DESC}}).
		WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 9, 8, 7, 6, 5, 4},
		vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))

	arg.Reset(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeTopOrderedStreamsChunksOutputRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	reg := process.NewPipelineEdge(2, 1)
	proc.Reg.MergeReceivers = []*process.WaitRegister{reg}
	values := make([]int64, mergeTopStreamBatchRows+17)
	for i := range values {
		values[i] = int64(i)
	}
	sendInt64Stream(t, proc, reg, values)

	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(uint64(len(values)))).
		WithFs([]*plan.OrderBySpec{{Expr: newExpression(0)}}).
		WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	first, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, mergeTopStreamBatchRows, first.Batch.RowCount())
	second, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 17, second.Batch.RowCount())
	require.Equal(t, int64(mergeTopStreamBatchRows),
		vector.MustFixedColWithTypeCheck[int64](second.Batch.Vecs[0])[0])

	arg.Reset(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeTopOrderedStreamsVarlenNullsFirst(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Reg.MergeReceivers = []*process.WaitRegister{
		process.NewPipelineEdge(2, 1),
		process.NewPipelineEdge(2, 1),
	}
	sendStringStream(t, proc, proc.Reg.MergeReceivers[0],
		[]string{"", "a", "c"}, []bool{true, false, false})
	sendStringStream(t, proc, proc.Reg.MergeReceivers[1],
		[]string{"", "b", "d"}, []bool{true, false, false})

	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(6)).
		WithFs([]*plan.OrderBySpec{{
			Expr: newStringExpression(0),
			Flag: plan.OrderBySpec_NULLS_FIRST,
		}}).
		WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 6, result.Batch.RowCount())
	require.True(t, result.Batch.Vecs[0].IsNull(0))
	require.True(t, result.Batch.Vecs[0].IsNull(1))
	for row, expected := range []string{"a", "b", "c", "d"} {
		require.Equal(t, expected,
			string(result.Batch.Vecs[0].GetBytesAt(row+2)))
	}

	arg.Reset(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeTopOrderedStreamsVarlenByteBoundary(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Reg.MergeReceivers = []*process.WaitRegister{
		process.NewPipelineEdge(2, 1), process.NewPipelineEdge(2, 1),
	}
	const byteLimit = 1024
	expected := make([]string, 20)
	for i := range expected {
		expected[i] = fmt.Sprintf("%04d%s", i, bytes.Repeat([]byte("x"), 130+i))
	}
	// An indivisible valid row may exceed the normal output window.
	expected[19] += string(bytes.Repeat([]byte("y"), 2*byteLimit))
	for parity := range 2 {
		var values []string
		for i := parity; i < len(expected); i += 2 {
			values = append(values, expected[i])
		}
		sendStringStream(t, proc, proc.Reg.MergeReceivers[parity], values, make([]bool, len(values)))
	}
	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(uint64(len(expected)))).
		WithFs([]*plan.OrderBySpec{{Expr: newStringExpression(0)}}).WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	arg.ctr.stream.outputByteLimit = byteLimit
	var got []string
	batches := 0
	for {
		result, err := arg.Call(proc)
		require.NoError(t, err)
		if result.Batch == nil {
			break
		}
		batches++
		if result.Batch.Size() > byteLimit {
			require.Equal(t, 1, result.Batch.RowCount())
		}
		for row := range result.Batch.RowCount() {
			got = append(got, string(result.Batch.Vecs[0].GetBytesAt(row)))
		}
	}
	require.Greater(t, batches, 2)
	require.Equal(t, expected, got)
	arg.Reset(proc, false, nil)
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeTopOrderedStreamsPropagatesTerminalError(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Reg.MergeReceivers = []*process.WaitRegister{
		process.NewPipelineEdge(1, 1),
		process.NewPipelineEdge(1, 1),
	}
	require.True(t, proc.Reg.MergeReceivers[0].SendError(context.Canceled))
	require.True(t, proc.Reg.MergeReceivers[1].SendEnd())

	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).
		WithFs([]*plan.OrderBySpec{{Expr: newExpression(0)}}).
		WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	_, err := arg.Call(proc)
	require.ErrorIs(t, err, context.Canceled)

	arg.Reset(proc, true, err)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeTopOrderedStreamsPreservesQueryTerminalOverLateEdgeFailure(t *testing.T) {
	tests := []struct {
		name         string
		buildContext func(*process.Process) (context.Context, func())
		wantErr      error
	}{
		{
			name: "query cancellation",
			buildContext: func(proc *process.Process) (context.Context, func()) {
				queryCtx := proc.Base.GetContextBase().BuildQueryCtx(proc.GetTopContext())
				_, cancel := process.GetQueryCtxFromProc(proc)
				return queryCtx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "query deadline",
			buildContext: func(proc *process.Process) (context.Context, func()) {
				parentCtx, cancel := context.WithDeadline(
					proc.GetTopContext(), time.Now().Add(-time.Second))
				return proc.Base.GetContextBase().BuildQueryCtx(parentCtx), cancel
			},
			wantErr: context.DeadlineExceeded,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			queryCtx, cancelQuery := test.buildContext(proc)
			proc.BuildPipelineContext(queryCtx)
			edge := process.NewPipelineEdge(1, 1)
			proc.Reg.MergeReceivers = []*process.WaitRegister{edge}
			arg := NewArgument().
				WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).
				WithFs([]*plan.OrderBySpec{{Expr: newExpression(0)}}).
				WithOrderedStreams()
			var callErr error
			t.Cleanup(func() {
				arg.Reset(proc, callErr != nil, callErr)
				arg.Release()
				proc.Cancel(nil)
				cancelQuery()
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})

			require.NoError(t, arg.Prepare(proc))
			edge.Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, nil)
			cancelQuery()
			lateErr := moerr.NewDuplicateEntryNoCtx("ordered-top", "primary")
			require.False(t, edge.SendError(lateErr))

			_, callErr = arg.Call(proc)
			require.ErrorIs(t, callErr, test.wantErr)
			require.NotErrorIs(t, callErr, lateErr)
		})
	}
}

func TestMergeTopOrderedStreamsRejectsInvalidOrderColumn(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	reg := process.NewPipelineEdge(2, 1)
	proc.Reg.MergeReceivers = []*process.WaitRegister{reg}
	sendInt64Stream(t, proc, reg, []int64{1})

	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).
		WithFs([]*plan.OrderBySpec{{Expr: newExpression(1)}}).
		WithOrderedStreams()
	require.NoError(t, arg.Prepare(proc))
	_, err := arg.Call(proc)
	require.ErrorContains(t, err, "column 1 out of range")

	arg.Reset(proc, true, err)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func sendInt64Stream(
	t *testing.T,
	proc *process.Process,
	reg *process.WaitRegister,
	batches ...[]int64,
) {
	t.Helper()
	for _, values := range batches {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		for _, value := range values {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, proc.Mp()))
		}
		bat.SetRowCount(len(values))
		require.True(t, reg.SendDataDirect(proc.Ctx, bat, proc.Mp()))
	}
	require.True(t, reg.SendEnd())
}

func sendStringStream(
	t *testing.T,
	proc *process.Process,
	reg *process.WaitRegister,
	values []string,
	nulls []bool,
) {
	t.Helper()
	require.Len(t, nulls, len(values))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for i, value := range values {
		require.NoError(t,
			vector.AppendBytes(bat.Vecs[0], []byte(value), nulls[i], proc.Mp()))
	}
	bat.SetRowCount(len(values))
	require.True(t, reg.SendDataDirect(proc.Ctx, bat, proc.Mp()))
	require.True(t, reg.SendEnd())
}

func TestMergeTopEmitsFinalBatchOnce(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()}, 1,
		[]*plan.OrderBySpec{{Expr: newExpression(0)}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	resetChildren(tc.arg, []*batch.Batch{newBatch(tc.types, tc.proc, 3)})

	t.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, vm.ExecStop, result.Status)

	for range 2 {
		result, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch)
		require.Equal(t, vm.ExecStop, result.Status)
	}
}

func TestMergeTopEmptyResultRemainsTerminal(t *testing.T) {
	testCases := []struct {
		name  string
		limit int64
		rows  int64
	}{
		{name: "empty input", limit: 1},
		{name: "zero limit", rows: 3},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			tc := newTestCase(t, []types.Type{types.T_int64.ToType()}, testCase.limit,
				[]*plan.OrderBySpec{{Expr: newExpression(0)}})
			require.NoError(t, tc.arg.Prepare(tc.proc))
			var bats []*batch.Batch
			if testCase.rows > 0 {
				bats = []*batch.Batch{newBatch(tc.types, tc.proc, testCase.rows)}
			}
			resetChildren(tc.arg, bats)

			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.arg.GetChildren(0).Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})

			for range 2 {
				result, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.Nil(t, result.Batch)
				require.Equal(t, vm.ExecStop, result.Status)
			}
		})
	}
}

func TestMergeTopResetStartsNewGeneration(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()}, 1,
		[]*plan.OrderBySpec{{Expr: newExpression(0)}})
	var children []vm.Operator
	t.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		for _, child := range children {
			child.Free(tc.proc, false, nil)
		}
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	newValuesBatch := func(values []int64) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
		require.NoError(t, vector.AppendFixedList(bat.Vecs[0], values, nil, tc.proc.Mp()))
		bat.SetRowCount(len(values))
		return bat
	}
	runGeneration := func(values []int64, expected int64) {
		require.NoError(t, tc.arg.Prepare(tc.proc))
		resetChildren(tc.arg, []*batch.Batch{newValuesBatch(values)})
		children = append(children, tc.arg.GetChildren(0))

		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.NotNil(t, result.Batch)
		require.Equal(t, []int64{expected},
			vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
		require.Equal(t, vm.ExecStop, result.Status)

		result, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch)
		require.Equal(t, vm.ExecStop, result.Status)
	}

	runGeneration([]int64{3, 1, 2}, 1)
	tc.arg.Reset(tc.proc, false, nil)
	runGeneration([]int64{9, 8}, 8)
}

func TestMergeTopFloatNaNLastAndPeerTieBreak(t *testing.T) {
	tc := newTestCase(t, []types.Type{types.T_float64.ToType(), types.T_int64.ToType()}, 5,
		[]*plan.OrderBySpec{{Expr: newExpression(0)}, {Expr: newExpression(1)}})
	require.NoError(t, tc.arg.Prepare(tc.proc))

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_float64.ToType(), tc.proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []float64{
		math.Float64frombits(0x7ff8000000000001), 1, math.Inf(-1),
		math.Float64frombits(0x7ff8000000000002), -1, math.Inf(1),
	}, nil, tc.proc.Mp()))
	require.NoError(t, vector.AppendFixedList(bat.Vecs[1], []int64{2, 40, 10, 1, 20, 60}, nil, tc.proc.Mp()))
	bat.SetRowCount(6)
	resetChildren(tc.arg, []*batch.Batch{bat})

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, []int64{10, 20, 40, 60, 1}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestMergeTopRepeatedKeyOrderPrefixes(t *testing.T) {
	for _, order := range []struct {
		name string
		flag plan.OrderBySpec_OrderByFlag
		want []int64
	}{
		{"ascending", 0, []int64{1, 2, 5, 7, 3, 4, 6, 8}},
		{"descending", plan.OrderBySpec_DESC, []int64{8, 6, 4, 3, 7, 5, 2, 1}},
	} {
		for _, limit := range []int64{3, 6, 9} {
			t.Run(fmt.Sprintf("%s/limit=%d", order.name, limit), func(t *testing.T) {
				tc := newTestCase(t,
					[]types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, limit,
					[]*plan.OrderBySpec{
						{Expr: newExpression(0), Flag: order.flag},
						{Expr: newExpression(1), Flag: order.flag},
						{Expr: newExpression(0), Flag: order.flag ^ plan.OrderBySpec_DESC},
					})
				t.Cleanup(func() {
					tc.arg.Free(tc.proc, false, nil)
					if len(tc.arg.Children) > 0 {
						tc.arg.GetChildren(0).Free(tc.proc, false, nil)
					}
					tc.proc.Free()
					require.Zero(t, tc.proc.Mp().CurrNB())
					require.Zero(t, tc.proc.Mp().OnHeapCurrNB())
				})
				require.NoError(t, tc.arg.Prepare(tc.proc))

				bats := []*batch.Batch{batch.NewWithSize(2), batch.NewWithSize(2)}
				resetChildren(tc.arg, bats)
				for i, ids := range [][]int64{{7, 2, 8, 3}, {5, 1, 6, 4}} {
					bat := bats[i]
					bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
					bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
					require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []int64{1, 1, 2, 2}, nil, tc.proc.Mp()))
					require.NoError(t, vector.AppendFixedList(bat.Vecs[1], ids, nil, tc.proc.Mp()))
					bat.SetRowCount(len(ids))
				}

				// 收集式归并也必须保留显式全序，不能只依赖局部 Top 的顺序。
				result, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.NotNil(t, result.Batch)
				require.Len(t, result.Batch.Vecs, 2)
				want := order.want[:min(int(limit), len(order.want))]
				require.Equal(t, len(want), result.Batch.RowCount())
				require.Equal(t, want, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
			})
		}
	}
}

func TestMergeTopReevaluatesPreparedOrderExpressionForEachBatch(t *testing.T) {
	paramExpr := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()}, 4,
		[]*plan.OrderBySpec{{Expr: paramExpr}})

	params := vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("same-key"), false, tc.proc.Mp()))
	tc.proc.SetPrepareParams(params)
	defer func() {
		tc.proc.SetPrepareParams(nil)
		params.Free(tc.proc.Mp())
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}()

	require.NoError(t, tc.arg.Prepare(tc.proc))
	resetChildren(tc.arg, []*batch.Batch{
		newBatch(tc.types, tc.proc, 2),
		newBatch(tc.types, tc.proc, 2),
	})
	defer tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	defer tc.arg.Free(tc.proc, false, nil)

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 4, result.Batch.RowCount())
}

func BenchmarkTop(b *testing.B) {
	tcs := []testCase{
		newTestCase(b, []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
		newTestCase(b, []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}}),
	}
	for _, tc := range tcs {
		b.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(b, tc.proc.Mp().CurrNB())
			require.Zero(b, tc.proc.Mp().OnHeapCurrNB())
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, tc := range tcs {
			func() {
				bats := []*batch.Batch{
					newBatch(tc.types, tc.proc, Rows),
					batch.EmptyBatch,
					newBatch(tc.types, tc.proc, Rows),
				}
				resetChildren(tc.arg, bats)
				child := tc.arg.GetChildren(0)
				defer func() {
					tc.arg.Reset(tc.proc, false, nil)
					child.Free(tc.proc, false, nil)
				}()
				require.NoError(b, tc.arg.Prepare(tc.proc))
				rows := 0
				for {
					result, err := vm.Exec(tc.arg, tc.proc)
					require.NoError(b, err)
					if result.Batch != nil {
						rows += result.Batch.RowCount()
					}
					if result.Status == vm.ExecStop {
						break
					}
				}
				require.Equal(b, 3, rows)
			}()
		}
	}
}

func newTestCase(t testing.TB, ts []types.Type, limit int64, fs []*plan.OrderBySpec) testCase {
	proc := testutil.NewProcess(t)
	proc.Reg.MergeReceivers = make([]*process.WaitRegister, 2)
	proc.Reg.MergeReceivers[0] = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 3),
	}
	proc.Reg.MergeReceivers[1] = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 3),
	}
	return testCase{
		types: ts,
		proc:  proc,
		arg: &MergeTop{
			Fs:    fs,
			Limit: plan2.MakePlan2Uint64ConstExprWithType(uint64(limit)),
		},
	}
}

func newExpression(pos int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: pos,
			},
		},
		Typ: plan.Type{
			Id: int32(types.T_int64),
		},
	}
}

func newStringExpression(pos int32) *plan.Expr {
	expr := newExpression(pos)
	expr.Typ.Id = int32(types.T_varchar)
	return expr
}

// create a new block based on the type information, ds[i] == true: in descending order
func newBatch(ts []types.Type, proc *process.Process, rows int64) *batch.Batch {
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func resetChildren(arg *MergeTop, bats []*batch.Batch) {
	op := colexec.NewMockOperator().WithBatchs(bats)
	arg.Children = nil
	arg.AppendChild(op)
}

// A column that is not a key needs no order: GEOMETRY32 payloads and keys work.
func TestMergeTopGeometry32(t *testing.T) {
	typs := []types.Type{types.T_int64.ToType(), types.T_geometry32.ToType()}
	for _, key := range []int32{0, 1} {
		expr := newExpression(key)
		expr.Typ = plan.Type{Id: int32(typs[key].Oid), NotNullable: true}
		tc := newTestCase(t, typs, 2, []*plan.OrderBySpec{{Expr: expr}})
		child := colexec.NewMockOperator()
		tc.arg.Children = nil
		tc.arg.AppendChild(child)
		for _, row := range []int64{3, 1, 2} {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(typs[0], tc.proc.Mp())
			bat.Vecs[1] = vector.NewVec(typs[1], tc.proc.Mp())
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], row, false, tc.proc.Mp()))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], bytes.Repeat([]byte{byte(row)}, 40), false, tc.proc.Mp()))
			bat.SetRowCount(1)
			child.WithBatchs([]*batch.Batch{bat})
		}
		require.NoError(t, tc.arg.Prepare(tc.proc))
		var got []int64
		for {
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if result.Batch == nil {
				break
			}
			got = append(got, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])...)
		}
		require.Equal(t, []int64{1, 2}, got)
		tc.arg.Free(tc.proc, false, nil)
		child.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}
}
