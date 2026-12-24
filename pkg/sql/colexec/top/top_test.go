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

package top

import (
	"bytes"
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	Rows          = 10     // default rows
	BenchmarkRows = 100000 // default rows for benchmark
)

// add unit tests for cases
type testCase struct {
	arg   *Top
	types []types.Type
	proc  *process.Process
}

type cancelOnDoneCheckContext struct {
	context.Context
	remaining int
	done      chan struct{}
}

func newCancelOnDoneCheckContext(parent context.Context, checks int) *cancelOnDoneCheckContext {
	return &cancelOnDoneCheckContext{
		Context:   parent,
		remaining: checks,
		done:      make(chan struct{}),
	}
}

func (ctx *cancelOnDoneCheckContext) Done() <-chan struct{} {
	if ctx.remaining > 0 {
		ctx.remaining--
		if ctx.remaining == 0 {
			close(ctx.done)
		}
	}
	return ctx.done
}

func (ctx *cancelOnDoneCheckContext) Err() error {
	select {
	case <-ctx.done:
		return context.Canceled
	default:
		return nil
	}
}

func genTestCases(t *testing.T) []testCase {
	return []testCase{
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}}),
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int8.ToType(), types.T_int64.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}, {Expr: newExpression(1), Flag: 0}}),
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
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		bats := []*batch.Batch{
			newBatch(tc.types, tc.proc, Rows),
			newBatch(tc.types, tc.proc, Rows),
			batch.EmptyBatch,
		}
		resetChildren(tc.arg, bats)
		_, _ = vm.Exec(tc.arg, tc.proc)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.arg.Reset(tc.proc, false, nil)

		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		bats = []*batch.Batch{
			newBatch(tc.types, tc.proc, Rows),
			newBatch(tc.types, tc.proc, Rows),
			batch.EmptyBatch,
		}
		resetChildren(tc.arg, bats)
		_, _ = vm.Exec(tc.arg, tc.proc)
		tc.arg.Free(tc.proc, false, nil)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestTopMultiKeyThresholdAndReset(t *testing.T) {
	first, second := newExpression(0), newExpression(1)
	first.Typ = plan.Type{Id: int32(types.T_int64), NotNullable: true}
	second.Typ = first.Typ
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, 2,
		[]*plan.OrderBySpec{{Expr: first, Flag: plan.OrderBySpec_DESC}, {Expr: second, Flag: plan.OrderBySpec_DESC}})
	tc.arg.TopValueTag = 42
	tc.proc.SetMessageBoard(message.NewMessageBoard())
	t.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})
	receiver := message.NewMessageReceiver([]int32{42}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
	for generation := range 2 {
		func() {
			require.NoError(t, tc.arg.Prepare(tc.proc))
			child := colexec.NewMockOperator()
			defer child.Free(tc.proc, false, nil)
			tc.arg.Children = nil
			tc.arg.AppendChild(child)
			base := int64(5 - generation*4)
			var bats []*batch.Batch
			for _, row := range [][2]int64{{base, 1}, {base, 2}, {base, 9}, {base + 1, 1}} {
				bat := batch.NewWithSize(2)
				bats = append(bats, bat)
				child.WithBatchs(bats)
				for col, value := range row {
					bat.Vecs[col] = vector.NewVec(types.T_int64.ToType())
					require.NoError(t, vector.AppendFixed(bat.Vecs[col], value, false, tc.proc.Mp()))
				}
				bat.SetRowCount(1)
			}
			child.WithBatchCallback(func(i int) {
				msgs, _, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
				require.NoError(t, err)
				if i == 2 {
					require.Len(t, msgs, 1, "满 K 后才可发布阈值")
					zm := msgs[0].(message.TopValueMessage).TopValueZM
					require.Equal(t, base, types.DecodeInt64(zm.GetMaxBuf()))
				} else {
					require.Empty(t, msgs, "K 未满或首键阈值未变时不能发布新阈值")
				}
			})
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			require.Equal(t, []int64{base + 1, base}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0]))
			require.Equal(t, []int64{1, 9}, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1]))
			tc.arg.Reset(tc.proc, false, nil)
			require.Nil(t, tc.arg.ctr.topValueZM)
		}()
	}
}

func TestTopCopiesNullVarlenaRow(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
		1,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}},
	)
	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	err = vector.AppendFixedList(bat.Vecs[0], []int64{2, 1}, nil, tc.proc.Mp())
	require.NoError(t, err)

	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
	err = vector.AppendBytes(bat.Vecs[1], []byte("seed"), false, tc.proc.Mp())
	require.NoError(t, err)
	err = vector.AppendBytes(bat.Vecs[1], nil, true, tc.proc.Mp())
	require.NoError(t, err)
	ws := vector.MustFixedColNoTypeCheck[types.Varlena](bat.Vecs[1])
	ws[1].SetOffsetLen(25, 8)
	bat.SetRowCount(2)

	resetChildren(tc.arg, []*batch.Batch{bat, batch.EmptyBatch})
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, int64(1), vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])[0])
	require.True(t, result.Batch.Vecs[1].GetNulls().Contains(0))

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func TestTopOrdersFloatNaNLastAndUsesSecondaryKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag plan.OrderBySpec_OrderByFlag
		want []int64
	}{
		{
			name: "ascending",
			want: []int64{10, 20, 1},
		},
		{
			name: "descending",
			flag: plan.OrderBySpec_DESC,
			want: []int64{20, 10, 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testCase := newTestCase(
				t,
				mpool.MustNewZero(),
				[]types.Type{types.T_float64.ToType(), types.T_int64.ToType()},
				3,
				[]*plan.OrderBySpec{
					{Expr: newExpression(0), Flag: tc.flag},
					{Expr: newExpression(1)},
				},
			)
			require.NoError(t, testCase.arg.Prepare(testCase.proc))

			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_float64.ToType())
			for _, value := range []float64{
				math.Float64frombits(0x7ff8000000000002), 1, -1,
				math.Float64frombits(0x7ff8000000000001),
			} {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, testCase.proc.Mp()))
			}
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType())
			require.NoError(t, vector.AppendFixedList(bat.Vecs[1], []int64{2, 20, 10, 1}, nil, testCase.proc.Mp()))
			bat.SetRowCount(4)
			resetChildren(testCase.arg, []*batch.Batch{bat, batch.EmptyBatch})

			result, err := vm.Exec(testCase.arg, testCase.proc)
			require.NoError(t, err)
			require.NotNil(t, result.Batch)
			got := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1])
			require.Equal(t, tc.want, got)

			testCase.arg.Free(testCase.proc, false, nil)
			testCase.arg.GetChildren(0).Free(testCase.proc, false, nil)
			testCase.proc.Free()
			require.Zero(t, testCase.proc.Mp().CurrNB())
		})
	}
}

func TestTopSpill(t *testing.T) {
	limit := int64(topSpillThreshold + 1000)
	batchRows := 8192

	tcs := []testCase{
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
			[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
			[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: plan.OrderBySpec_DESC}}),
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType(), types.T_int32.ToType()}, limit,
			[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}, {Expr: newExpression(1), Flag: plan.OrderBySpec_DESC}}),
	}

	for _, tc := range tcs {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		require.True(t, tc.arg.ctr.spilling)

		inputBats := []*batch.Batch{
			newBatch(tc.types, tc.proc, int64(batchRows)),
			newBatch(tc.types, tc.proc, int64(batchRows)),
			newBatch(tc.types, tc.proc, int64(batchRows)),
			batch.EmptyBatch,
		}
		resetChildren(tc.arg, inputBats)

		var totalRows int
		for {
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if result.Batch == nil || result.Status == vm.ExecStop {
				break
			}
			totalRows += result.Batch.RowCount()
		}
		require.Equal(t, int(limit), totalRows)

		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.arg.Reset(tc.proc, false, nil)

		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		inputBats = []*batch.Batch{
			newBatch(tc.types, tc.proc, int64(batchRows)),
			newBatch(tc.types, tc.proc, int64(batchRows)),
			newBatch(tc.types, tc.proc, int64(batchRows)),
			batch.EmptyBatch,
		}
		resetChildren(tc.arg, inputBats)

		totalRows = 0
		for {
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if result.Batch == nil || result.Status == vm.ExecStop {
				break
			}
			totalRows += result.Batch.RowCount()
		}
		require.Equal(t, int(limit), totalRows)

		tc.arg.Free(tc.proc, false, nil)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestTopSpillUsesLocalFileService(t *testing.T) {
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()},
		int64(topSpillThreshold+1), []*plan.OrderBySpec{{Expr: newExpression(0)}})
	tc.arg.ctr.n = 1
	src := newBatch(tc.types, tc.proc, 32)
	t.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		src.Clean(tc.proc.Mp())
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	analyzer := process.NewAnalyzer(0, false, false, "top-local-spill")
	require.NoError(t, tc.arg.ctr.spillBatch(src, tc.proc, analyzer))
	spillFile := tc.arg.ctr.spillFile
	require.NotNil(t, spillFile)
	require.Equal(t, defines.SpillFileServiceName, filepath.Base(filepath.Dir(spillFile.Name())))
	require.NoFileExists(t, spillFile.Name(), "spill file should be unlinked while open")
	info, err := spillFile.Stat()
	require.NoError(t, err)
	require.Positive(t, info.Size())
}

func TestTopSpillWithoutLocalFileService(t *testing.T) {
	ctx := context.Background()
	fs, err := fileservice.NewLocalFS(ctx, "other", t.TempDir(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	proc := &process.Process{
		Base: &process.BaseProcess{FileService: fs},
		Ctx:  ctx,
	}
	ctr := new(container)
	err = ctr.spillBatch(nil, proc, process.NewAnalyzer(0, false, false, "top-missing-local-spill"))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoService), "unexpected error: %v", err)
	require.Nil(t, ctr.spillFile)
	require.Empty(t, ctr.spillIndex)
}

func TestTopSpillEvalHonorsCancellationAfterInput(t *testing.T) {
	limit := int64(topSpillThreshold + 1)
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)

	baseCtx := tc.proc.Ctx
	ctx, cancel := context.WithCancel(tc.proc.Ctx)
	tc.proc.Ctx = ctx
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newBatch(tc.types, tc.proc, 8192),
		newBatch(tc.types, tc.proc, 8192),
		newBatch(tc.types, tc.proc, 8192),
	}).WithEndOfDataCallback(cancel)
	tc.arg.AppendChild(child)

	t.Cleanup(func() {
		tc.proc.Ctx = baseCtx
		tc.arg.Free(tc.proc, false, nil)
		child.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NotNil(t, tc.arg.ctr.spillFile)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)

	tc.arg.Reset(tc.proc, true, context.Canceled)
	require.Nil(t, tc.arg.ctr.spillFile)
	require.Nil(t, tc.arg.ctr.orderedRefs)
	child.Free(tc.proc, true, context.Canceled)

	tc.proc.Ctx = baseCtx
	require.NoError(t, tc.arg.Prepare(tc.proc))
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newBatch(tc.types, tc.proc, 4),
	})
	tc.arg.Children = nil
	tc.arg.AppendChild(child)

	var outputRows int
	for {
		result, execErr := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, execErr)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		outputRows += result.Batch.RowCount()
	}
	require.Equal(t, 4, outputRows)
}

func TestTopSpillWriteHonorsCancellationAfterInputBatch(t *testing.T) {
	limit := int64(topSpillThreshold + 1)
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)

	baseCtx := tc.proc.Ctx
	ctx, cancel := context.WithCancel(baseCtx)
	tc.proc.Ctx = ctx
	child := colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{newBatch(tc.types, tc.proc, 32)}).
		WithBatchCallback(func(int) { cancel() })
	tc.arg.AppendChild(child)

	t.Cleanup(func() {
		tc.proc.Ctx = baseCtx
		tc.arg.Free(tc.proc, true, context.Canceled)
		child.Free(tc.proc, true, context.Canceled)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	result, err := vm.Exec(tc.arg, tc.proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Nil(t, tc.arg.ctr.spillFile)
	require.Empty(t, tc.arg.ctr.spillIndex)
}

func TestTopSpillBatchCancellationBeforeWrite(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	baseCtx := proc.Ctx
	arg := &Top{}
	arg.ctr.n = 1
	src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 32)
	analyzer := process.NewAnalyzer(0, false, false, "top-cancel-write")

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		arg.Free(proc, true, context.Canceled)
		src.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	// The entry check passes. Cancellation is then observed after
	// serialization but before the first file write.
	proc.Ctx = newCancelOnDoneCheckContext(baseCtx, 2)
	err := arg.ctr.spillBatch(src, proc, analyzer)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, arg.ctr.spillFile)
	info, statErr := arg.ctr.spillFile.Stat()
	require.NoError(t, statErr)
	require.Zero(t, info.Size())
	require.Empty(t, arg.ctr.spillIndex)
}

func TestTopSpillBatchCancellationAfterWrite(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	baseCtx := proc.Ctx
	arg := &Top{}
	arg.ctr.n = 1
	src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 32)
	analyzer := process.NewAnalyzer(0, false, false, "top-cancel-after-write")

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		arg.Free(proc, true, context.Canceled)
		src.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	// Entry and pre-write checks pass. The post-write boundary observes
	// cancellation before the spill index or heap state is published.
	proc.Ctx = newCancelOnDoneCheckContext(baseCtx, 3)
	err := arg.ctr.spillBatch(src, proc, analyzer)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, arg.ctr.spillFile)
	info, statErr := arg.ctr.spillFile.Stat()
	require.NoError(t, statErr)
	require.Positive(t, info.Size())
	require.Empty(t, arg.ctr.spillIndex)
	require.Zero(t, arg.ctr.spillBatIdx)
}

func TestTopSpillEvalCancellationCheckpoints(t *testing.T) {
	tests := []struct {
		name          string
		cancelAtCheck int
	}{
		{name: "before evaluation", cancelAtCheck: 1},
		{name: "before spill read", cancelAtCheck: 2},
		{name: "before result publish", cancelAtCheck: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
			arg := &Top{}
			arg.ctr.n = 1
			arg.ctr.orderedRefs = []rowRef{{batchIdx: 0, rowIdx: 0}}
			analyzer := process.NewAnalyzer(0, false, false, "top-cancel-eval")
			src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 1)
			require.NoError(t, arg.ctr.spillBatch(src, proc, analyzer))
			src.Clean(proc.Mp())
			baseCtx := proc.Ctx

			t.Cleanup(func() {
				proc.Ctx = baseCtx
				arg.Free(proc, true, context.Canceled)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})

			proc.Ctx = newCancelOnDoneCheckContext(baseCtx, test.cancelAtCheck)
			var result vm.CallResult
			done, err := arg.ctr.evalSpill(1, 1, proc, &result)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, done)
			require.Nil(t, result.Batch)
			require.Nil(t, arg.ctr.spillOutBat)
		})
	}
}

func TestTopSpillHeapCancellationCheckpoint(t *testing.T) {
	limit := int64(topSpillThreshold + 1)
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)

	src := newBatch(tc.types, tc.proc, limit)
	tc.arg.ctr.n = len(src.Vecs)
	require.NoError(t, tc.arg.ctr.build(tc.arg, src, tc.proc, tc.arg.OpAnalyzer))
	src.Clean(tc.proc.Mp())
	require.Greater(t, len(tc.arg.ctr.sels), evalSpillChunkSize)
	originalRefs := len(tc.arg.ctr.sels)
	baseCtx := tc.proc.Ctx

	t.Cleanup(func() {
		tc.proc.Ctx = baseCtx
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	// Entry and i=0 pass; cancellation is observed at i=8192 after a
	// partially completed heap-to-order transfer.
	tc.proc.Ctx = newCancelOnDoneCheckContext(baseCtx, 3)
	var result vm.CallResult
	done, err := tc.arg.ctr.evalSpill(uint64(limit), tc.arg.ctr.n, tc.proc, &result)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, done)
	require.Nil(t, result.Batch)
	require.Len(t, tc.arg.ctr.orderedRefs, originalRefs)
	require.Len(t, tc.arg.ctr.sels, originalRefs-evalSpillChunkSize)

	tc.arg.Reset(tc.proc, true, context.Canceled)
	require.Nil(t, tc.arg.ctr.spillFile)
	require.Nil(t, tc.arg.ctr.orderedRefs)
}

func TestTopSpillInsufficientRows(t *testing.T) {
	limit := int64(topSpillThreshold + 1000)
	batchRows := 4096

	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})

	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)

	inputBats := []*batch.Batch{
		newBatch(tc.types, tc.proc, int64(batchRows)),
		newBatch(tc.types, tc.proc, int64(batchRows)),
		batch.EmptyBatch,
	}
	resetChildren(tc.arg, inputBats)

	var totalRows int
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		totalRows += result.Batch.RowCount()
	}
	require.Equal(t, batchRows*2, totalRows)

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func TestTopSpillMaxUint64LimitReturnsAllRows(t *testing.T) {
	batchRows := 7
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, 1,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	tc.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(^uint64(0))

	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)
	require.True(t, tc.arg.ctr.spilling)

	inputBats := []*batch.Batch{
		newBatch(tc.types, tc.proc, int64(batchRows)),
		batch.EmptyBatch,
	}
	resetChildren(tc.arg, inputBats)

	var totalRows int
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		totalRows += result.Batch.RowCount()
	}
	require.Equal(t, batchRows, totalRows)

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func BenchmarkTop(b *testing.B) {
	for i := 0; i < b.N; i++ {
		tcs := []testCase{
			newTestCase(b, mpool.MustNewZero(), []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
			newTestCase(b, mpool.MustNewZero(), []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}}),
		}
		for _, tc := range tcs {
			err := tc.arg.Prepare(tc.proc)
			require.NoError(b, err)

			bats := []*batch.Batch{
				newBatch(tc.types, tc.proc, BenchmarkRows),
				newBatch(tc.types, tc.proc, BenchmarkRows),
				batch.EmptyBatch,
			}
			resetChildren(tc.arg, bats)
			_, _ = vm.Exec(tc.arg, tc.proc)
			tc.arg.Free(tc.proc, false, nil)
			tc.arg.GetChildren(0).Free(tc.proc, false, nil)
			tc.proc.Free()
		}
	}
}

func newTestCase(t testing.TB, m *mpool.MPool, ts []types.Type, limit int64, fs []*plan.OrderBySpec) testCase {
	return testCase{
		types: ts,
		proc:  testutil.NewProcessWithMPool(t, "", m),
		arg: &Top{
			Fs:    fs,
			Limit: plan2.MakePlan2Uint64ConstExprWithType(uint64(limit)),
			OperatorBase: vm.OperatorBase{
				OperatorInfo: vm.OperatorInfo{
					Idx:     0,
					IsFirst: false,
					IsLast:  false,
				},
			},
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
		Typ: plan.Type{},
	}
}

// create a new block based on the type information
func newBatch(ts []types.Type, proc *process.Process, rows int64) *batch.Batch {
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func resetChildren(arg *Top, bats []*batch.Batch) {
	op := colexec.NewMockOperator().WithBatchs(bats)
	arg.Children = nil
	arg.AppendChild(op)
}

// A NULL heap root is not a numeric TopValue bound, including in spill mode.
func TestTopValueSkipsNullHeapRoot(t *testing.T) {
	for _, tc := range []struct {
		name       string
		limit      int64
		flag       plan.OrderBySpec_OrderByFlag
		bound      int64
		firstValue int64
	}{
		{name: "desc_resident", limit: 2, flag: plan.OrderBySpec_DESC, bound: -10, firstValue: 100},
		{name: "desc_spill", limit: int64(topSpillThreshold + 1), flag: plan.OrderBySpec_DESC, bound: -10, firstValue: 100},
		{name: "asc_nulls_last_resident", limit: 2, flag: plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_LAST, bound: 100, firstValue: -10},
		{name: "asc_nulls_last_spill", limit: int64(topSpillThreshold + 1), flag: plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_LAST, bound: 100, firstValue: -10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, child := newTopLayoutFixture(t, types.T_int64.ToType(), tc.limit)
			fixture.arg.Fs[0].Flag = tc.flag
			fixture.arg.TopValueTag = 42
			fixture.proc.SetMessageBoard(message.NewMessageBoard())
			receiver := message.NewMessageReceiver([]int32{42}, message.AddrBroadCastOnCurrentCN(), fixture.proc.GetMessageBoard())

			first := batch.NewWithSize(1)
			first.Vecs[0] = vector.NewVec(types.T_int64.ToType())
			child.WithBatchs([]*batch.Batch{first})
			for i := int64(1); i < tc.limit; i++ {
				require.NoError(t, vector.AppendFixed(first.Vecs[0], int64(-10), false, fixture.proc.Mp()))
			}
			require.NoError(t, vector.AppendFixed(first.Vecs[0], int64(0), true, fixture.proc.Mp()))
			first.SetRowCount(int(tc.limit))
			appendTopLayoutBatch(t, fixture, child, int64(100))
			child.WithBatchs([]*batch.Batch{batch.EmptyBatch})
			child.WithBatchCallback(func(i int) {
				msgs, _, err := receiver.ReceiveMessage(false, fixture.proc.Ctx)
				require.NoError(t, err)
				switch i {
				case 1:
					require.Empty(t, msgs, "NULL heap root must not publish a numeric bound")
				case 2:
					require.Len(t, msgs, 1)
					zm := msgs[0].(message.TopValueMessage).TopValueZM
					require.Equal(t, tc.bound, types.DecodeInt64(zm.GetMaxBuf()))
				}
			})
			require.NoError(t, fixture.arg.Prepare(fixture.proc))
			result, err := vm.Exec(fixture.arg, fixture.proc)
			require.NoError(t, err)
			require.NotNil(t, result.Batch)
			require.Equal(t, tc.firstValue, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])[0])
		})
	}
}

func TestTopValueSkipsNullVarlenaHeapRoot(t *testing.T) {
	fixture, child := newTopLayoutFixture(t, types.T_varchar.ToType(), 1)
	fixture.arg.TopValueTag = 42
	fixture.proc.SetMessageBoard(message.NewMessageBoard())
	receiver := message.NewMessageReceiver([]int32{42}, message.AddrBroadCastOnCurrentCN(), fixture.proc.GetMessageBoard())
	appendTopLayoutBatch(t, fixture, child, nil)
	appendTopLayoutBatch(t, fixture, child, "z")
	child.WithBatchs([]*batch.Batch{batch.EmptyBatch})
	child.WithBatchCallback(func(i int) {
		msgs, _, err := receiver.ReceiveMessage(false, fixture.proc.Ctx)
		require.NoError(t, err)
		switch i {
		case 1:
			require.Empty(t, msgs)
		case 2:
			require.Len(t, msgs, 1)
			require.True(t, msgs[0].(message.TopValueMessage).TopValueZM.IsInited())
		}
	})
	require.NoError(t, fixture.arg.Prepare(fixture.proc))
	result, err := vm.Exec(fixture.arg, fixture.proc)
	require.NoError(t, err)
	require.Equal(t, "z", string(result.Batch.Vecs[0].GetBytesAt(0)))
}

func TestTopLegacyNullPayload(t *testing.T) {
	for _, tt := range []struct {
		name    string
		limit   int64
		invalid bool
	}{
		{"replace", 2, false}, {"spill", int64(topSpillThreshold + 1), false}, {"reject later non-null", 2, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ts := []types.Type{types.T_int64.ToType(), types.T_any.ToType()}
			tc := newTestCase(t, mpool.MustNewZero(), ts, tt.limit, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: plan.OrderBySpec_DESC}})
			require.NoError(t, tc.arg.Prepare(tc.proc))
			makeInput := func(ids ...int64) *batch.Batch {
				b := batch.NewWithSize(2)
				b.Vecs[0] = vector.NewVec(ts[0])
				require.NoError(t, vector.AppendFixedList(b.Vecs[0], ids, nil, tc.proc.Mp()))
				b.Vecs[1] = vector.NewVec(ts[1])
				b.Vecs[1].SetLength(len(ids))
				b.Vecs[1].SetAllNulls(len(ids))
				b.SetRowCount(len(ids))
				return b
			}
			first, last := makeInput(1, 2), makeInput(3)
			if tt.invalid {
				last.Vecs[1].GetNulls().Del(0)
			}
			resetChildren(tc.arg, []*batch.Batch{first, last, batch.EmptyBatch})
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.arg.GetChildren(0).Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			result, err := vm.Exec(tc.arg, tc.proc)
			if tt.invalid {
				require.ErrorContains(t, err, "non-NULL ANY")
				return
			}
			require.NoError(t, err)
			want := []int64{3, 2}
			if tt.limit > 2 {
				want = append(want, 1)
			}
			require.Equal(t, want, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
			require.Equal(t, len(want), result.Batch.Vecs[1].Length())
			require.True(t, result.Batch.Vecs[1].IsNullOnlyAny())
		})
	}
}
