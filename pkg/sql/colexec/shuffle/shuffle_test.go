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

package shuffle

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"

	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/pipeline"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const (
	Rows = 8192 // default rows
)

func TestCompleteKeyShufflePreservesEqualityAndReuse(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	t.Cleanup(proc.Free)
	arg := NewArgument()
	t.Cleanup(func() { arg.Reset(proc, true, context.Canceled); arg.Free(proc, false, nil); arg.Release() })
	arg.BucketNum, arg.ShuffleType = 4, int32(plan.ShuffleType_Hash)
	arg.ShuffleKeyColumns, arg.DrainAllBuckets = []int32{0, 1}, true
	for round := 0; round < 2; round++ {
		func() {
			inputs := make([]*batch.Batch, 2)
			want := make(map[string]int)
			tuple := func(b *batch.Batch, row int) string {
				first := "null"
				if !b.Vecs[0].IsNull(uint64(row)) {
					first = fmt.Sprintf("v%d", vector.GetFixedAtNoTypeCheck[int64](b.Vecs[0], row))
				}
				return fmt.Sprintf("%s/%d", first, vector.GetFixedAtNoTypeCheck[int64](b.Vecs[1], row))
			}
			for i := range inputs {
				b := batch.NewWithSize(2)
				inputs[i] = b
				defer b.Clean(mp)
				b.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
				b.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
				for row := 0; row < 32; row++ {
					require.NoError(t, vector.AppendFixed(b.Vecs[0], int64(7), row%8 != 0, mp))
					require.NoError(t, vector.AppendFixed(b.Vecs[1], int64(row%16), false, mp))
				}
				b.SetRowCount(32)
				for row := 0; row < 32; row++ {
					want[tuple(b, row)]++
				}
			}
			source := colexec.NewMockOperator().WithBatchs(inputs)
			defer source.ResetBatchs()
			arg.ResetChildren()
			arg.AppendChild(source)
			require.NoError(t, vm.Prepare(arg, proc))
			got, owners := make(map[string]int), make(map[string]int32)
			buckets := make(map[int32]bool)
			for {
				res, err := vm.Exec(arg, proc)
				require.NoError(t, err)
				if res.Batch == nil || res.Status == vm.ExecStop {
					break
				}
				b := res.Batch
				if b.RowCount() == 0 {
					continue
				}
				buckets[b.ShuffleIDX] = true
				for row := 0; row < b.RowCount(); row++ {
					key := tuple(b, row)
					if prev, exists := owners[key]; exists {
						require.Equal(t, prev, b.ShuffleIDX)
					}
					owners[key] = b.ShuffleIDX
					got[key]++
				}
			}
			require.Equal(t, want, got)
			require.Greater(t, len(buckets), 1, "a constant first column must not collapse complete-key routing")
			for _, v := range arg.ctr.keyVectors {
				require.Nil(t, v)
			}
			arg.Reset(proc, false, nil)
			require.Nil(t, arg.ctr.keyHashes)
			arg.Free(proc, false, nil)
		}()
		require.Zero(t, mp.CurrNB())
	}
}

func TestCompleteKeyShuffleRejectsInvalidMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	arg := NewArgument()
	defer arg.Release()
	defer arg.Free(proc, true, context.Canceled)
	defer arg.Reset(proc, true, context.Canceled)
	arg.ShuffleKeyColumns, arg.BucketNum = []int32{1}, 2
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	require.Error(t, arg.Prepare(proc), "fixed-bucket mode is outside the local complete-key contract")
	arg.DrainAllBuckets = true
	require.NoError(t, arg.Prepare(proc))
	b := batch.NewWithSize(1)
	defer b.Clean(proc.Mp())
	b.Vecs[0] = vector.NewConstNull(types.T_int64.ToType(), 1, proc.Mp())
	b.SetRowCount(1)
	_, err := arg.shuffleCompleteKey(b, proc)
	require.Error(t, err)
	require.Nil(t, arg.ctr.keyVectors[0])
}

func TestCompleteKeyShuffleScratchFailureAndAbort(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), mpool.MB, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	t.Cleanup(proc.Free)
	arg := NewArgument()
	t.Cleanup(func() { arg.Reset(proc, true, context.Canceled); arg.Free(proc, true, context.Canceled); arg.Release() })
	arg.BucketNum, arg.ShuffleType = 4, int32(plan.ShuffleType_Hash)
	arg.ShuffleKeyColumns, arg.DrainAllBuckets = []int32{0}, true
	b := batch.NewWithSize(1)
	t.Cleanup(func() { b.Clean(mp) })
	b.Vecs[0] = vector.NewConstNull(types.T_int64.ToType(), 1<<18, mp)
	b.SetRowCount(1 << 18)
	require.NoError(t, arg.Prepare(proc))
	_, err = arg.shuffleCompleteKey(b, proc)
	require.Error(t, err, "2 MiB hash scratch cannot fit the 1 MiB pool")
	require.Nil(t, arg.ctr.keyVectors[0])
	arg.Reset(proc, true, err)
	require.Zero(t, mp.CurrNB())

	// The next generation can allocate normally and release live scratch on abort.
	b.Vecs[0].SetLength(16)
	b.SetRowCount(16)
	require.NoError(t, arg.Prepare(proc))
	_, err = arg.shuffleCompleteKey(b, proc)
	require.NoError(t, err)
	require.Positive(t, mp.CurrNB())
	arg.Reset(proc, true, context.Canceled)
	arg.Free(proc, true, context.Canceled)
	require.Nil(t, arg.ctr.keyHashes)
	require.Zero(t, mp.CurrNB())
}

func TestShufflePreparePreservesEarlierAbortCause(t *testing.T) {
	for _, drainAll := range []bool{false, true} {
		for _, cause := range []error{context.Canceled, context.DeadlineExceeded, errors.New("upstream execution failure")} {
			t.Run(fmt.Sprintf("drain-all=%t/%v", drainAll, cause), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()
				pool := NewShufflePool(2, 2, drainAll)
				first, late := NewArgument(), NewArgument()
				defer first.Release()
				defer late.Release()
				first.DrainAllBuckets, late.DrainAllBuckets = drainAll, drainAll
				first.BucketNum, late.BucketNum = 2, 2
				first.SetShufflePool(pool)
				late.SetShufflePool(pool)
				// A sibling can be retired before another scope reaches Prepare.
				// Keep cancellation distinguishable from a substantive query error.
				first.Reset(proc, true, cause)
				defer late.Reset(proc, true, cause)
				err := late.Prepare(proc)
				require.ErrorIs(t, err, cause)
				require.False(t, late.ctr.held)
			})
		}
	}
}

func TestShuffleFailedAdmissionCleanup(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.BuildPipelineContext(context.Background())

	cause := errors.New("upstream execution failed")
	pool := NewShufflePool(1, 1, true)
	pool.abortWithError(proc.Mp(), cause)

	arg := NewArgument()
	defer arg.Release()
	arg.BucketNum = 1
	arg.DrainAllBuckets = true
	arg.SetShufflePool(pool)

	err := vm.Prepare(arg, proc)
	require.ErrorIs(t, err, cause)
	require.False(t, arg.ctr.held)
	require.Zero(t, pool.holders)
	require.Zero(t, pool.stoppers)
	require.Zero(t, pool.finished)

	// A failed admission still has to pass through the normal operator-tree
	// cleanup. It owns no pool holder, so cleanup must not publish a
	// stop-writing completion for it.
	require.NotPanics(t, func() {
		pipeline.NewMerge(arg).Cleanup(proc, false, true, nil)
	})
	require.Zero(t, pool.holders)
	require.Zero(t, pool.stoppers)
	require.Zero(t, pool.finished)
	require.ErrorIs(t, pool.abortErr, cause)
	require.Nil(t, arg.GetShufflePool())
	require.False(t, arg.ctr.held)

	// Cleanup is allowed to be retried after a partially prepared operator.
	require.NotPanics(t, func() {
		pipeline.NewMerge(arg).Cleanup(proc, false, true, nil)
	})
}

// add unit tests for cases
type shuffleTestCase struct {
	arg   *Shuffle
	types []types.Type
	proc  *process.Process
}

type failingShuffleChild struct {
	*colexec.MockOperator
	err error
}

func (child *failingShuffleChild) Call(*process.Process) (vm.CallResult, error) {
	return vm.CancelResult, child.err
}

type preparedContextShuffleChild struct {
	*colexec.MockOperator
	preparedCtx context.Context
	prepareErr  error
}

func (child *preparedContextShuffleChild) Prepare(proc *process.Process) error {
	child.preparedCtx = proc.Ctx
	if child.prepareErr != nil {
		return child.prepareErr
	}
	return child.MockOperator.Prepare(proc)
}

type blockingShuffleChild struct {
	*colexec.MockOperator
	started         chan struct{}
	exited          chan struct{}
	resetBeforeExit bool
}

func (child *blockingShuffleChild) Call(proc *process.Process) (vm.CallResult, error) {
	close(child.started)
	<-proc.Ctx.Done()
	if child.exited != nil {
		close(child.exited)
	}
	return vm.CancelResult, context.Cause(proc.Ctx)
}

func (child *blockingShuffleChild) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if child.exited != nil {
		select {
		case <-child.exited:
		default:
			child.resetBeforeExit = true
		}
	}
	child.MockOperator.Reset(proc, pipelineFailed, err)
}

type handoffThenBlockingShuffleChild struct {
	*colexec.MockOperator
	bat     *batch.Batch
	blocked chan struct{}
	calls   int
}

func (child *handoffThenBlockingShuffleChild) Call(proc *process.Process) (vm.CallResult, error) {
	if child.calls == 0 {
		child.calls++
		result := vm.NewCallResult()
		result.Batch = child.bat
		return result, nil
	}
	close(child.blocked)
	<-proc.Ctx.Done()
	return vm.CancelResult, context.Cause(proc.Ctx)
}

func makeTestCases(t *testing.T) []shuffleTestCase {
	return []shuffleTestCase{
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int16.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Range),
				BucketNum:     5,
				ShuffleColMin: 1,
				ShuffleColMax: 1000000,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int32.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Range),
				BucketNum:     4,
				ShuffleColMin: 1,
				ShuffleColMax: 1000000,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int64.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Range),
				BucketNum:     8,
				ShuffleColMin: 1,
				ShuffleColMax: 8888888,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint16.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Range),
				BucketNum:     5,
				ShuffleColMin: 1,
				ShuffleColMax: 1000000,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint32.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Range),
				BucketNum:     3,
				ShuffleColMin: 1,
				ShuffleColMax: 1000000,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint64.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Range),
				BucketNum:     8,
				ShuffleColMin: 1,
				ShuffleColMax: 999999,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int16.ToType(),
			},
			arg: &Shuffle{
				ctr:               container{},
				ShuffleColIdx:     0,
				ShuffleType:       int32(plan.ShuffleType_Range),
				BucketNum:         5,
				ShuffleRangeInt64: []int64{1, 100, 10000, 100000},
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int32.ToType(),
			},
			arg: &Shuffle{
				ctr:               container{},
				ShuffleColIdx:     0,
				ShuffleType:       int32(plan.ShuffleType_Range),
				BucketNum:         4,
				ShuffleRangeInt64: []int64{100, 10000, 100000},
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int64.ToType(),
			},
			arg: &Shuffle{
				ctr:               container{},
				ShuffleColIdx:     0,
				ShuffleType:       int32(plan.ShuffleType_Range),
				BucketNum:         8,
				ShuffleRangeInt64: []int64{1, 100, 10000, 100000, 200000, 300000, 400000},
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint16.ToType(),
			},
			arg: &Shuffle{
				ctr:                container{},
				ShuffleColIdx:      0,
				ShuffleType:        int32(plan.ShuffleType_Range),
				BucketNum:          5,
				ShuffleRangeUint64: []uint64{1, 100, 10000, 100000},
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint32.ToType(),
			},
			arg: &Shuffle{
				ctr:                container{},
				ShuffleColIdx:      0,
				ShuffleType:        int32(plan.ShuffleType_Range),
				BucketNum:          3,
				ShuffleRangeUint64: []uint64{100, 10000},
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint64.ToType(),
			},
			arg: &Shuffle{
				ctr:                container{},
				ShuffleColIdx:      0,
				ShuffleType:        int32(plan.ShuffleType_Range),
				BucketNum:          5,
				ShuffleRangeUint64: []uint64{1, 100, 10000, 100000},
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int64.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Hash),
				BucketNum:     3,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint64.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Hash),
				BucketNum:     4,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int32.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Hash),
				BucketNum:     5,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint32.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Hash),
				BucketNum:     6,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int16.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Hash),
				BucketNum:     7,
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_uint16.ToType(),
			},
			arg: &Shuffle{
				ctr:           container{},
				ShuffleColIdx: 0,
				ShuffleType:   int32(plan.ShuffleType_Hash),
				BucketNum:     8,
			},
		},
	}
}

func TestFixedBucketShufflePreparesChildWithQueryScopedProducerContext(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	queryCtx := proc.Base.GetContextBase().BuildQueryCtx(proc.Ctx)
	proc.BuildPipelineContext(queryCtx)
	consumerCtx := proc.Ctx

	child := &preparedContextShuffleChild{MockOperator: colexec.NewMockOperator()}
	arg := NewArgument()
	arg.BucketNum = 1
	arg.CurrentShuffleIdx = 0
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(NewShufflePool(1, 1, false))
	arg.AppendChild(child)

	require.NoError(t, vm.Prepare(arg, proc))
	require.NotNil(t, child.preparedCtx)
	require.False(t, consumerCtx == child.preparedCtx)

	proc.Cancel(nil)
	select {
	case <-child.preparedCtx.Done():
		t.Fatal("consumer pipeline cancellation reached the producer child")
	default:
	}

	proc.ResetQueryContext()
	select {
	case <-child.preparedCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("query cancellation did not reach the producer child")
	}

	arg.Reset(proc, false, nil)
	child.Reset(proc, false, nil)
	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestFixedBucketShufflePrepareFailureCancelsPreparedProducerProcess(t *testing.T) {
	sentinel := errors.New("prepare failed")
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	queryCtx := proc.Base.GetContextBase().BuildQueryCtx(proc.Ctx)
	proc.BuildPipelineContext(queryCtx)

	child := &preparedContextShuffleChild{
		MockOperator: colexec.NewMockOperator(),
		prepareErr:   sentinel,
	}
	arg := NewArgument()
	arg.BucketNum = 1
	arg.CurrentShuffleIdx = 0
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(NewShufflePool(1, 1, false))
	arg.AppendChild(child)
	p := pipeline.NewMerge(arg)

	_, err := p.Run(proc)
	require.ErrorIs(t, err, sentinel)
	producerCtx := child.preparedCtx
	require.NotNil(t, producerCtx)
	p.Cleanup(proc, true, true, err)
	select {
	case <-producerCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("prepare failure leaked the producer process context")
	}

	arg.Free(proc, true, sentinel)
	child.Free(proc, true, sentinel)
	arg.Release()
	proc.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func runShuffleCase(t *testing.T, tc shuffleTestCase, hasnull bool) {
	var result vm.CallResult
	var count int
	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)
	resetChildren(tc.arg, getInputBats(tc, hasnull))
	for {
		result, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		count += result.Batch.RowCount()
	}
	require.Equal(t, 32*Rows, count)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.arg.Reset(tc.proc, false, nil)
}

func TestShuffleStandaloneDrainsAllBucketsAndPreservesRows(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		runShuffleCase(t, tc, true)
		// second run
		runShuffleCase(t, tc, false)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
	}
}

func TestShuffleDrainsBufferedRowsAfterChildExecStop(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()

	valueForBucket := func(target uint64) int64 {
		for value := int64(0); ; value++ {
			if routing.SimpleInt64HashToRange(uint64(value), 2) == target {
				return value
			}
		}
	}
	bucket0 := valueForBucket(0)
	bucket1 := valueForBucket(1)
	newInput := func(values []int64) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.NewInt64Vector(len(values), types.T_int64.ToType(), mp, false, nil, values)
		bat.SetRowCount(len(values))
		return bat
	}

	source := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInput([]int64{bucket0, bucket1, bucket0, bucket1}),
		newInput([]int64{bucket0, bucket0, bucket1, bucket1}),
	})
	limitArg := limit.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(6))
	limitArg.AppendChild(source)
	arg := NewArgument()
	arg.BucketNum = 2
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.ShuffleExpr = plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, "")
	arg.DrainAllBuckets = true
	arg.AppendChild(limitArg)
	defer func() {
		source.Free(proc, false, nil)
		limitArg.Reset(proc, false, nil)
		limitArg.Free(proc, false, nil)
		limitArg.Release()
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		arg.Release()
		require.Equal(t, int64(0), mp.CurrNB())
	}()

	require.NoError(t, vm.Prepare(arg, proc))
	rows := 0
	for {
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		if result.Batch != nil && !result.Batch.IsEmpty() {
			rows += result.Batch.RowCount()
		}
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
	}
	require.Equal(t, 6, rows)
}

func TestShuffleMetadata(t *testing.T) {
	arg := NewArgument()
	defer arg.Release()
	buf := new(bytes.Buffer)
	arg.String(buf)
	require.Equal(t, opName, arg.TypeName())
	require.Equal(t, opName, buf.String())
}

// TestEvalAndShuffle covers expression-based hash and range shuffles.
func TestEvalAndShuffle(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		tc.arg.ShuffleExpr = plan.NewColExpr(plan.Type{Id: int32(tc.types[0].Oid)}, 0, 0, "")
		runShuffleCase(t, tc, true)
		runShuffleCase(t, tc, false)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
	}
}

// TestEvalAndShuffleConst exercises the IsConst / IsConstNull branches of
// expression-based hash and range shuffles for every supported constant type.
func TestEvalAndShuffleConst(t *testing.T) {
	type constCase struct {
		name        string
		shuffleType plan.ShuffleType
		expr        *plan.Expr
		colType     types.Type
		bucketNum   int32
		colMin      int64
		colMax      int64
		rangeI64    []int64
		rangeU64    []uint64
	}
	mkInt64 := func(v int64) *plan.Expr { return plan2.MakePlan2Int64ConstExprWithType(v) }
	mkInt32 := func(v int32) *plan.Expr { return plan2.MakePlan2Int32ConstExprWithType(v) }
	mkInt16 := func(v int16) *plan.Expr { return plan2.MakePlan2Int16ConstExprWithType(v) }
	mkU64 := func(v uint64) *plan.Expr { return plan2.MakePlan2Uint64ConstExprWithType(v) }
	mkU32 := func(v uint32) *plan.Expr { return plan2.MakePlan2Uint32ConstExprWithType(v) }
	mkU16 := func(v uint16) *plan.Expr { return plan2.MakePlan2Uint16ConstExprWithType(v) }
	mkVarchar := func(s string) *plan.Expr {
		return &plan.Expr{
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: s}}},
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(s) + 8)},
		}
	}
	nullExpr := plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64)}, &plan.Literal{Isnull: true})

	cases := []constCase{
		{"hash_int64", plan.ShuffleType_Hash, mkInt64(42), types.T_int64.ToType(), 8, 0, 0, nil, nil},
		{"hash_int32", plan.ShuffleType_Hash, mkInt32(42), types.T_int32.ToType(), 8, 0, 0, nil, nil},
		{"hash_int16", plan.ShuffleType_Hash, mkInt16(42), types.T_int16.ToType(), 8, 0, 0, nil, nil},
		{"hash_uint64", plan.ShuffleType_Hash, mkU64(42), types.T_uint64.ToType(), 8, 0, 0, nil, nil},
		{"hash_uint32", plan.ShuffleType_Hash, mkU32(42), types.T_uint32.ToType(), 8, 0, 0, nil, nil},
		{"hash_uint16", plan.ShuffleType_Hash, mkU16(42), types.T_uint16.ToType(), 8, 0, 0, nil, nil},
		{"hash_varchar", plan.ShuffleType_Hash, mkVarchar("hello"), types.T_varchar.ToType(), 8, 0, 0, nil, nil},
		{"hash_const_null", plan.ShuffleType_Hash, nullExpr, types.T_int64.ToType(), 8, 0, 0, nil, nil},
		{"range_int64_minmax", plan.ShuffleType_Range, mkInt64(50), types.T_int64.ToType(), 8, 1, 1000000, []int64{}, nil},
		{"range_int32_minmax", plan.ShuffleType_Range, mkInt32(50), types.T_int32.ToType(), 8, 1, 1000000, nil, nil},
		{"range_int16_minmax", plan.ShuffleType_Range, mkInt16(50), types.T_int16.ToType(), 8, 1, 1000000, nil, nil},
		{"range_uint64_minmax", plan.ShuffleType_Range, mkU64(50), types.T_uint64.ToType(), 8, 1, 1000000, nil, []uint64{}},
		{"range_uint32_minmax", plan.ShuffleType_Range, mkU32(50), types.T_uint32.ToType(), 8, 1, 1000000, nil, nil},
		{"range_uint16_minmax", plan.ShuffleType_Range, mkU16(50), types.T_uint16.ToType(), 8, 1, 1000000, nil, nil},
		{"range_varchar_minmax", plan.ShuffleType_Range, mkVarchar("abc"), types.T_varchar.ToType(), 8, 0, 1 << 60, nil, nil},
		{"range_int64_slice", plan.ShuffleType_Range, mkInt64(50), types.T_int64.ToType(), 5, 0, 0, []int64{1, 100, 10000, 100000}, nil},
		{"range_int32_slice", plan.ShuffleType_Range, mkInt32(50), types.T_int32.ToType(), 5, 0, 0, []int64{1, 100, 10000, 100000}, nil},
		{"range_int16_slice", plan.ShuffleType_Range, mkInt16(50), types.T_int16.ToType(), 5, 0, 0, []int64{1, 100, 10000, 100000}, nil},
		{"range_uint64_slice", plan.ShuffleType_Range, mkU64(50), types.T_uint64.ToType(), 5, 0, 0, nil, []uint64{1, 100, 10000, 100000}},
		{"range_uint32_slice", plan.ShuffleType_Range, mkU32(50), types.T_uint32.ToType(), 5, 0, 0, nil, []uint64{1, 100, 10000, 100000}},
		{"range_uint16_slice", plan.ShuffleType_Range, mkU16(50), types.T_uint16.ToType(), 5, 0, 0, nil, []uint64{1, 100, 10000, 100000}},
		{"range_varchar_slice", plan.ShuffleType_Range, mkVarchar("abc"), types.T_varchar.ToType(), 5, 0, 0, nil, []uint64{1, 100, 10000, 100000}},
		{"range_const_null", plan.ShuffleType_Range, nullExpr, types.T_int64.ToType(), 8, 1, 1000000, nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			arg := &Shuffle{
				ctr:                container{},
				ShuffleColIdx:      0,
				ShuffleType:        int32(c.shuffleType),
				BucketNum:          c.bucketNum,
				ShuffleColMin:      c.colMin,
				ShuffleColMax:      c.colMax,
				ShuffleRangeInt64:  c.rangeI64,
				ShuffleRangeUint64: c.rangeU64,
				ShuffleExpr:        c.expr,
			}
			require.NoError(t, arg.Prepare(proc))
			defer func() {
				arg.Reset(proc, false, nil)
				arg.Free(proc, false, nil)
			}()

			bat := testutil.NewBatch([]types.Type{c.colType}, false, 4, proc.Mp())
			defer bat.Clean(proc.Mp())
			out, err := arg.evalAndShuffle(bat, proc)
			require.NoError(t, err)
			require.NotNil(t, out)
			require.True(t, out.ShuffleIDX >= 0 && out.ShuffleIDX < c.bucketNum)
		})
	}
}

func TestEvalAndShuffleConstRoutesForeignBucketThroughPool(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()
	arg := NewArgument()
	defer arg.Release()
	arg.BucketNum = 2
	arg.CurrentShuffleIdx = 1
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.ShuffleExpr = plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64)}, &plan.Literal{Isnull: true})
	arg.SetShufflePool(NewShufflePool(arg.BucketNum, 1, false))
	require.NoError(t, arg.Prepare(proc))
	defer func() {
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		require.Equal(t, int64(0), mp.CurrNB())
	}()

	input := testutil.NewBatch([]types.Type{types.T_int64.ToType()}, false, 4, mp)
	defer input.Clean(mp)
	output, err := arg.evalAndShuffle(input, proc)
	require.NoError(t, err)
	require.Nil(t, output)
	require.Empty(t, arg.ctr.sels[0], "whole-bucket routing must not construct identity indices")
	pooled := arg.ctr.shufflePool.getLastBatch(0, nil)
	require.NotNil(t, pooled)
	require.Equal(t, int32(0), pooled.ShuffleIDX)
	require.Equal(t, input.RowCount(), pooled.RowCount())
	pooled.Clean(mp)
}

func TestBucketSelectionsDefersAndBackfills(t *testing.T) {
	for _, tc := range []struct {
		name    string
		buckets []uint64
		want    [][]int64
		mixed   bool
	}{
		{"single", []uint64{1, 1, 1, 1}, [][]int64{nil, nil}, false},
		{"early", []uint64{1, 0, 1, 0}, [][]int64{{1, 3}, {0, 2}}, true},
		{"middle", []uint64{1, 1, 0, 1}, [][]int64{{2}, {0, 1, 3}}, true},
		{"last", []uint64{1, 1, 1, 0}, [][]int64{{3}, {0, 1, 2}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			part := bucketSelections{sels: make([][]int64, 2)}
			var valuesForBucket [2]int64
			for bucket := range valuesForBucket {
				for value := int64(0); ; value++ {
					if routing.SimpleInt64HashToRange(uint64(value), 2) == uint64(bucket) {
						valuesForBucket[bucket] = value
						break
					}
				}
			}
			values := make([]int64, len(tc.buckets))
			for row, bucket := range tc.buckets {
				values[row] = valuesForBucket[bucket]
			}
			partitionIntegerHash(values, 2, &part)
			require.Equal(t, tc.mixed, part.mixed)
			require.Equal(t, tc.want, part.sels)
			require.Equal(t, uint64(1), part.first)
		})
	}
}

func TestEvalAndShuffleSingleBucketExpressionRoutesForeignBucketThroughPool(t *testing.T) {
	const value = int64(42)
	targetBucket := int32(routing.SimpleInt64HashToRange(uint64(value), 2))
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()
	arg := NewArgument()
	defer arg.Release()
	arg.BucketNum = 2
	arg.CurrentShuffleIdx = 1 - targetBucket
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.ShuffleExpr = plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, "")
	arg.SetShufflePool(NewShufflePool(arg.BucketNum, 1, false))
	require.NoError(t, arg.Prepare(proc))
	defer func() {
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		require.Equal(t, int64(0), mp.CurrNB())
	}()

	input := batch.NewWithSize(1)
	var err error
	input.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), value, 4, mp)
	require.NoError(t, err)
	input.SetRowCount(4)
	defer input.Clean(mp)
	output, err := arg.evalAndShuffle(input, proc)
	require.NoError(t, err)
	require.Nil(t, output)
	pooled := arg.ctr.shufflePool.getLastBatch(targetBucket, nil)
	require.NotNil(t, pooled)
	require.Equal(t, targetBucket, pooled.ShuffleIDX)
	require.Equal(t, input.RowCount(), pooled.RowCount())
	pooled.Clean(mp)
}

func TestShuffleResetAndFreeReleaseRuntimeState(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()
	arg := NewArgument()
	defer arg.Release()
	arg.BucketNum = 2
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.ShuffleExpr = plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, "")

	require.NoError(t, arg.Prepare(proc))
	require.NotNil(t, arg.ctr.exprExec)
	require.True(t, arg.ctr.held)
	arg.Reset(proc, false, nil)
	require.Nil(t, arg.ctr.shufflePool)
	require.Nil(t, arg.ctr.sels)
	require.False(t, arg.ctr.held)
	require.NotNil(t, arg.ctr.exprExec)
	arg.Free(proc, false, nil)
	require.Nil(t, arg.ctr.exprExec)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestStableStringHashUsesFrozenExecutionContract(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	arg := NewArgument()
	defer arg.Release()
	arg.BucketNum = 2

	// An absent field from an older coordinator is legacy by construction.
	require.NoError(t, arg.Prepare(proc))
	require.False(t, arg.ctr.stableStringHash)
	arg.Reset(proc, false, nil)

	// A new execution can select the complete-key mapping explicitly.
	proc.SetStringShuffleHashAlgorithm(process.StringShuffleHashComplete)
	require.NoError(t, arg.Prepare(proc))
	require.True(t, arg.ctr.stableStringHash)
	arg.Reset(proc, false, nil)

	// Pipelines already created for that execution keep its immutable value if
	// the coordinator admits the next execution under a rollback gate.
	frozenChild := proc.NewNoContextChildProc(0)
	proc.SetStringShuffleHashAlgorithm(process.StringShuffleHashLegacy)
	require.NoError(t, arg.Prepare(frozenChild))
	require.True(t, arg.ctr.stableStringHash)
	arg.Reset(frozenChild, false, nil)

	nextChild := proc.NewNoContextChildProc(0)
	require.NoError(t, arg.Prepare(nextChild))
	require.False(t, arg.ctr.stableStringHash)
	arg.Reset(nextChild, false, nil)
}

func TestEqualStringKeysKeepOneOwnerAcrossCoordinatorAndRemoteProcesses(t *testing.T) {
	coordinatorProc := testutil.NewProcess(t)
	remoteProc := testutil.NewProcess(t)
	defer coordinatorProc.Free()
	defer remoteProc.Free()
	coordinatorProc.SetStringShuffleHashAlgorithm(process.StringShuffleHashComplete)
	remoteProc.SetStringShuffleHashAlgorithm(process.StringShuffleHashComplete)

	coordinatorShuffle := NewArgument()
	remoteShuffle := NewArgument()
	defer func() {
		coordinatorShuffle.Reset(coordinatorProc, false, nil)
		coordinatorShuffle.Release()
	}()
	defer func() {
		remoteShuffle.Reset(remoteProc, false, nil)
		remoteShuffle.Release()
	}()
	coordinatorShuffle.BucketNum = 16
	remoteShuffle.BucketNum = 16
	require.NoError(t, coordinatorShuffle.Prepare(coordinatorProc))
	require.NoError(t, remoteShuffle.Prepare(remoteProc))

	// Find a deterministic counterexample for which changing algorithms would
	// split one equal key across two owners.
	var key []byte
	for i := 0; i < 1024; i++ {
		candidate := []byte(fmt.Sprintf("shared-prefix/%08d/shared-suffix", i))
		if routing.StableCharHashToRange(candidate, 16) !=
			routing.SimpleCharHashToRange(candidate, 16) {
			key = candidate
			break
		}
	}
	require.NotEmpty(t, key)

	// A rollout rollback after Prepare affects only the next execution. Both
	// running processes retain the complete-key contract carried on Process.
	coordinatorProc.SetStringShuffleHashAlgorithm(process.StringShuffleHashLegacy)
	remoteProc.SetStringShuffleHashAlgorithm(process.StringShuffleHashLegacy)
	coordinatorOwner := stringHashToRange(coordinatorShuffle, key, 16)
	remoteOwner := stringHashToRange(remoteShuffle, key, 16)
	require.Equal(t, coordinatorOwner, remoteOwner)
	require.Equal(t, routing.StableCharHashToRange(key, 16), coordinatorOwner)
	require.NotEqual(t, routing.SimpleCharHashToRange(key, 16), coordinatorOwner)
}

func TestAppendStringHashSelsCompleteKeysAndNulls(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_text.ToType(), mp)
	defer func() {
		vec.Free(mp)
		require.Equal(t, int64(0), mp.CurrNB())
	}()

	values := [][]byte{
		[]byte("common-prefix/00000000/common-suffix"),
		[]byte("common-prefix/00000001/common-suffix"),
		nil,
		{},
		[]byte("租户/共同前缀/00000002/共同后缀"),
		{0, 1, 2, 0, 255, 128},
	}
	for row, value := range values {
		require.NoError(t, vector.AppendBytes(vec, value, row == 2, mp))
	}

	const bucketNum = uint64(8)
	arg := &Shuffle{}
	arg.ctr.stableStringHash = true
	sels := make([][]int64, bucketNum)
	col, area := vector.MustVarlenaRawData(vec)
	appendStringHashSels(arg, sels, vec, col, area, bucketNum, true)

	for row, value := range values {
		expectedBucket := uint64(0)
		if row != 2 {
			expectedBucket = routing.StableCharHashToRange(value, bucketNum)
		}
		require.Contains(t, sels[expectedBucket], int64(row))
	}
}

func TestAppendStringHashSelsUsesUnicodeComparisonDomain(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI)
	vec := vector.NewVec(typ, mp)
	defer func() {
		vec.Free(mp)
		require.Equal(t, int64(0), mp.CurrNB())
	}()
	require.NoError(t, vector.AppendStringList(vec, []string{"A", "a"}, nil, mp))
	col, area := vector.MustVarlenaRawData(vec)

	for _, stable := range []bool{false, true} {
		t.Run(fmt.Sprintf("stable=%t", stable), func(t *testing.T) {
			arg := &Shuffle{}
			arg.ctr.stableStringHash = stable
			sels := make([][]int64, 8)
			appendStringHashSels(arg, sels, vec, col, area, uint64(len(sels)), false)
			seenBucket := -1
			for bucket, rows := range sels {
				if len(rows) == 0 {
					continue
				}
				if seenBucket >= 0 {
					t.Fatalf("equivalent keys routed to buckets %d and %d", seenBucket, bucket)
				}
				seenBucket = bucket
				require.Len(t, rows, 2)
				require.Equal(t, []int64{0, 1}, rows)
			}
			require.GreaterOrEqual(t, seenBucket, 0)
		})
	}
}

// A group compares CHAR values without their trailing spaces, so every
// spelling of one CHAR value must reach the same owner. VARCHAR keeps its
// trailing spaces in the key.
func TestStringHashShuffleUsesCharComparisonDomain(t *testing.T) {
	const buckets = 16
	keys := make([]string, 0, 64)
	for i := 0; i < 64; i++ {
		keys = append(keys, fmt.Sprintf("k%d", i))
	}
	for _, stable := range []bool{false, true} {
		t.Run(fmt.Sprintf("stable=%t", stable), func(t *testing.T) {
			arg := &Shuffle{}
			arg.ctr.stableStringHash = stable
			charType := types.T_char.ToType()
			varcharType := types.T_varchar.ToType()
			for _, key := range keys {
				want := stringHashToRange(arg, []byte(key), buckets)
				for _, padded := range []string{key, key + " ", key + "    "} {
					require.Equal(t, want, stringHashToRangeForType(arg, charType, []byte(padded), buckets),
						"CHAR %q", padded)
					require.Equal(t, stringHashToRange(arg, []byte(padded), buckets),
						stringHashToRangeForType(arg, varcharType, []byte(padded), buckets), "VARCHAR %q", padded)
				}
			}
			// All spaces is the empty CHAR value.
			require.Equal(t, stringHashToRange(arg, nil, buckets),
				stringHashToRangeForType(arg, charType, []byte("   "), buckets))
		})
	}

	// The batch path routes both spellings of each key to one bucket.
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_char.ToType(), mp)
	defer func() {
		vec.Free(mp)
		require.Equal(t, int64(0), mp.CurrNB())
	}()
	rows := make([]string, 0, 2*len(keys))
	for _, key := range keys {
		rows = append(rows, key, key+"  ")
	}
	require.NoError(t, vector.AppendStringList(vec, rows, nil, mp))
	col, area := vector.MustVarlenaRawData(vec)
	arg := &Shuffle{}
	arg.ctr.stableStringHash = true
	sels := make([][]int64, buckets)
	appendStringHashSels(arg, sels, vec, col, area, buckets, false)
	owner := make(map[int64]int, len(rows))
	used := 0
	for bucket, selected := range sels {
		if len(selected) > 0 {
			used++
		}
		for _, row := range selected {
			owner[row] = bucket
		}
	}
	require.Len(t, owner, len(rows))
	require.Greater(t, used, 1, "the keys must spread over several buckets")
	for i := 0; i < len(rows); i += 2 {
		require.Equal(t, owner[int64(i)], owner[int64(i+1)], "%q and %q", rows[i], rows[i+1])
	}
}

func BenchmarkAppendStringHashSelsByKeyLength(b *testing.B) {
	for _, keyLength := range []int{8, 32, 64, 1024, 64 << 10, 1 << 20} {
		rows := min(256, max(1, (4<<20)/keyLength))
		mp := mpool.MustNewZero()
		vec := vector.NewVec(types.T_text.ToType(), mp)
		for row := 0; row < rows; row++ {
			value := make([]byte, keyLength)
			for i := range value {
				value[i] = byte(i*131 + 17)
			}
			binary.LittleEndian.PutUint64(value[keyLength-8:], uint64(row))
			if err := vector.AppendBytes(vec, value, false, mp); err != nil {
				b.Fatal(err)
			}
		}
		col, area := vector.MustVarlenaRawData(vec)
		for _, mode := range []struct {
			name   string
			stable bool
		}{
			{name: "v32-sampled", stable: false},
			{name: "v33-complete", stable: true},
		} {
			arg := &Shuffle{}
			arg.ctr.stableStringHash = mode.stable
			sels := make([][]int64, 16)
			appendStringHashSels(arg, sels, vec, col, area, uint64(len(sels)), false)

			b.Run(fmt.Sprintf("%s/%dB/%drows", mode.name, keyLength, rows), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(rows * keyLength))
				for b.Loop() {
					for bucket := range sels {
						sels[bucket] = sels[bucket][:0]
					}
					appendStringHashSels(arg, sels, vec, col, area, uint64(len(sels)), false)
				}
			})
		}

		vec.Free(mp)
		if mp.CurrNB() != 0 {
			b.Fatalf("leaked %d bytes", mp.CurrNB())
		}
	}
}

func TestShuffleSharedPoolFixedBucketWorkersPreserveRows(t *testing.T) {
	const (
		bucketNum     = int32(2)
		rowsPerWorker = objectio.BlockMaxRows * 6
	)
	mp := mpool.MustNewZero()
	procs := []*process.Process{
		testutil.NewProcessWithMPool(t, "", mp),
		testutil.NewProcessWithMPool(t, "", mp),
	}
	pool := NewShufflePool(bucketNum, int32(len(procs)), false)
	args := make([]*Shuffle, len(procs))
	defer func() {
		for i, arg := range args {
			if arg != nil {
				arg.GetChildren(0).Free(procs[i], false, nil)
				arg.Reset(procs[i], false, nil)
				arg.Free(procs[i], false, nil)
				arg.Release()
			}
			procs[i].Free()
		}
		require.Equal(t, int64(0), mp.CurrNB())
	}()
	for i := range args {
		arg := NewArgument()
		arg.BucketNum = bucketNum
		arg.ShuffleColIdx = 0
		arg.ShuffleType = int32(plan.ShuffleType_Hash)
		arg.CurrentShuffleIdx = int32(i)
		arg.SetShufflePool(pool)

		values := make([]int64, rowsPerWorker)
		candidate := int64(i * rowsPerWorker * 4)
		for row := range values {
			target := uint64(row % int(bucketNum))
			for routing.SimpleInt64HashToRange(uint64(candidate), uint64(bucketNum)) != target {
				candidate++
			}
			values[row] = candidate
			candidate++
		}
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.NewInt64Vector(rowsPerWorker, types.T_int64.ToType(), mp, false, nil, values)
		input.SetRowCount(rowsPerWorker)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		args[i] = arg
		require.NoError(t, arg.Prepare(procs[i]))
	}

	type workerResult struct {
		rows       int
		wrongBatch bool
		err        error
	}
	results := make(chan workerResult, len(args))
	for i := range args {
		go func(arg *Shuffle, proc *process.Process) {
			result := workerResult{}
			for proc.Ctx.Err() == nil {
				callResult, err := vm.Exec(arg, proc)
				if err != nil {
					result.err = err
					break
				}
				if callResult.Batch == nil || callResult.Status == vm.ExecStop {
					break
				}
				if callResult.Batch.IsEmpty() {
					continue
				}
				result.rows += callResult.Batch.RowCount()
				result.wrongBatch = result.wrongBatch || callResult.Batch.ShuffleIDX != arg.CurrentShuffleIdx
			}
			if result.err == nil && proc.Ctx.Err() != nil {
				result.err = proc.Ctx.Err()
			}
			results <- result
		}(args[i], procs[i])
	}

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	workerResults := make([]workerResult, 0, len(args))
	timedOut := false
	for len(workerResults) < len(args) {
		select {
		case result := <-results:
			workerResults = append(workerResults, result)
		case <-timer.C:
			if timedOut {
				t.Fatal("fixed-bucket shuffle workers did not stop after cancellation")
			}
			for _, proc := range procs {
				proc.Cancel(context.DeadlineExceeded)
			}
			timedOut = true
			timer.Reset(time.Second)
		}
	}
	if timedOut {
		t.Fatal("fixed-bucket shuffle workers did not finish")
	}
	totalRows := 0
	for _, result := range workerResults {
		require.NoError(t, result.err)
		require.False(t, result.wrongBatch)
		totalRows += result.rows
	}
	require.Equal(t, rowsPerWorker*len(args), totalRows)
}

func TestNestedFixedBucketShufflesMakeProgressUnderBackpressure(t *testing.T) {
	const (
		bucketNum = int32(2)
		rows      = objectio.BlockMaxRows * 4
	)
	mp := mpool.MustNewZero()
	procs := []*process.Process{
		testutil.NewProcessWithMPool(t, "", mp),
		testutil.NewProcessWithMPool(t, "", mp),
	}
	innerPool := NewShufflePool(bucketNum, bucketNum, false)
	outerPool := NewShufflePool(bucketNum, bucketNum, false)
	inners := make([]*Shuffle, bucketNum)
	outers := make([]*Shuffle, bucketNum)

	valueForBucket := func(target uint64) int64 {
		for value := int64(0); ; value++ {
			if routing.SimpleInt64HashToRange(uint64(value), uint64(bucketNum)) == target {
				return value
			}
		}
	}
	innerKey := valueForBucket(0)
	outerKey := valueForBucket(1)

	for i := range outers {
		var inputs []*batch.Batch
		if i == 0 {
			input := batch.NewWithSize(2)
			innerValues := make([]int64, rows)
			outerValues := make([]int64, rows)
			for row := range rows {
				innerValues[row] = innerKey
				outerValues[row] = outerKey
			}
			input.Vecs[0] = testutil.NewInt64Vector(rows, types.T_int64.ToType(), mp, false, nil, innerValues)
			input.Vecs[1] = testutil.NewInt64Vector(rows, types.T_int64.ToType(), mp, false, nil, outerValues)
			input.SetRowCount(rows)
			inputs = []*batch.Batch{input}
		}

		inner := NewArgument()
		inner.BucketNum = bucketNum
		inner.CurrentShuffleIdx = int32(i)
		inner.ShuffleColIdx = 0
		inner.ShuffleType = int32(plan.ShuffleType_Hash)
		inner.SetShufflePool(innerPool)
		inner.AppendChild(colexec.NewMockOperator().WithBatchs(inputs))
		inners[i] = inner

		outer := NewArgument()
		outer.BucketNum = bucketNum
		outer.CurrentShuffleIdx = int32(i)
		outer.ShuffleColIdx = 1
		outer.ShuffleType = int32(plan.ShuffleType_Hash)
		outer.SetShufflePool(outerPool)
		outer.AppendChild(inner)
		outers[i] = outer
		require.NoError(t, vm.Prepare(outer, procs[i]))
	}

	type workerResult struct {
		rows int
		err  error
	}
	results := make(chan workerResult, len(outers))
	for i := range outers {
		go func(arg *Shuffle, proc *process.Process) {
			result := workerResult{}
			for {
				callResult, err := vm.Exec(arg, proc)
				if err != nil {
					result.err = err
					break
				}
				if callResult.Batch == nil || callResult.Status == vm.ExecStop {
					break
				}
				if !callResult.Batch.IsEmpty() {
					result.rows += callResult.Batch.RowCount()
				}
			}
			results <- result
		}(outers[i], procs[i])
	}

	totalRows := 0
	for range outers {
		select {
		case result := <-results:
			require.NoError(t, result.err)
			totalRows += result.rows
		case <-time.After(5 * time.Second):
			for _, proc := range procs {
				proc.Cancel(context.DeadlineExceeded)
			}
			t.Fatal("nested fixed-bucket shuffles deadlocked")
		}
	}
	require.Equal(t, rows, totalRows)

	for i := range outers {
		require.NoError(t, vm.HandleAllOp(outers[i], func(_ vm.Operator, op vm.Operator) error {
			op.Reset(procs[i], false, nil)
			return nil
		}))
	}
	for i := range outers {
		require.NoError(t, vm.HandleAllOp(outers[i], func(_ vm.Operator, op vm.Operator) error {
			op.Free(procs[i], false, nil)
			return nil
		}))
		inners[i].Release()
		outers[i].Release()
		procs[i].Free()
	}
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestFixedBucketShuffleDirectHandoffPreservesBatchOwnership(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	input := batch.NewWithSize(1)
	value := int64(0)
	for routing.SimpleInt64HashToRange(uint64(value), 2) != 0 {
		value++
	}
	var err error
	input.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), value, 4, mp)
	require.NoError(t, err)
	input.SetRowCount(4)
	source := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg := NewArgument()
	arg.BucketNum = 2
	arg.CurrentShuffleIdx = 0
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(NewShufflePool(2, 1, false))
	arg.AppendChild(source)
	require.NoError(t, vm.Prepare(arg, proc))

	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Same(t, input, result.Batch)
	result, err = vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)

	inputSize := int64(input.Size())
	arg.Reset(proc, false, nil)
	require.Equal(t, int64(4), arg.OpAnalyzer.GetOpStats().InputRows)
	require.Equal(t, inputSize, arg.OpAnalyzer.GetOpStats().InputSize)
	observed := arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Positive(t, observed["ShuffleRouteNanos"])
	require.Positive(t, observed["ShuffleInputWaitNanos"])
	require.Positive(t, observed["ShuffleOutputWaitNanos"])
	require.Zero(t, arg.ctr.routeTime)
	require.Zero(t, arg.ctr.inputWaitTime)
	require.Zero(t, arg.ctr.outputWaitTime)
	source.Reset(proc, false, nil)
	arg.Free(proc, false, nil)
	source.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestFixedBucketShuffleEarlyConsumerCloseDoesNotBlockOtherBuckets(t *testing.T) {
	t.Run("late prepare", func(t *testing.T) { checkLateShuffleConsumer(t, false) })
	t.Run("reset before prepare", func(t *testing.T) { checkLateShuffleConsumer(t, true) })
}

func checkLateShuffleConsumer(t *testing.T, skip bool) {
	const (
		bucketNum = int32(2)
		rows      = objectio.BlockMaxRows * 4
	)
	mp := mpool.MustNewZero()
	procs := []*process.Process{
		testutil.NewProcessWithMPool(t, "", mp),
		testutil.NewProcessWithMPool(t, "", mp),
	}
	pool := NewShufflePool(bucketNum, bucketNum, false)
	args := make([]*Shuffle, bucketNum)
	sources := make([]*colexec.MockOperator, bucketNum)
	value := int64(0)
	for routing.SimpleInt64HashToRange(uint64(value), uint64(bucketNum)) != 1 {
		value++
	}
	for i := range args {
		values := make([]int64, rows)
		for row := range rows {
			values[row] = value
		}
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.NewInt64Vector(rows, types.T_int64.ToType(), mp, false, nil, values)
		input.SetRowCount(rows)
		sources[i] = colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
		arg := NewArgument()
		arg.BucketNum = bucketNum
		arg.CurrentShuffleIdx = int32(i)
		arg.ShuffleColIdx = 0
		arg.ShuffleType = int32(plan.ShuffleType_Hash)
		arg.SetShufflePool(pool)
		arg.AppendChild(sources[i])
		args[i] = arg
	}

	require.NoError(t, vm.Prepare(args[0], procs[0]))
	args[0].startLocalProducer(procs[0])
	require.Eventually(t, func() bool {
		pool.readyLock.Lock()
		defer pool.readyLock.Unlock()
		return pool.bucketReadyCounts[1] == shuffleFixedBucketReadyLimit
	}, 5*time.Second, time.Millisecond)
	consumerDone := args[0].ctr.consumerDone
	resetDone := make(chan struct{})
	go func() {
		args[0].Reset(procs[0], false, nil)
		close(resetDone)
	}()

	select {
	case <-consumerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("first consumer did not close")
	}

	if skip {
		args[1].Reset(procs[1], false, nil)
	} else {
		require.NoError(t, vm.Prepare(args[1], procs[1]))
		received := 0
		for {
			result, err := vm.Exec(args[1], procs[1])
			require.NoError(t, err)
			if result.Batch == nil || result.Status == vm.ExecStop {
				break
			}
			if !result.Batch.IsEmpty() {
				received += result.Batch.RowCount()
			}
		}
		require.Equal(t, rows*2, received)
		args[1].Reset(procs[1], false, nil)
	}
	select {
	case <-resetDone:
	case <-time.After(5 * time.Second):
		pool.abort(mp)
		t.Fatal("closing one bucket left its producer blocked")
	}

	require.False(t, pool.aborted)
	require.True(t, pool.allStop())
	require.True(t, pool.cleaned)
	for i := range args {
		sources[i].Reset(procs[i], false, nil)
		args[i].Free(procs[i], false, nil)
		sources[i].Free(procs[i], false, nil)
		args[i].Release()
		procs[i].Free()
	}
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestFixedBucketShuffleStopsProducersWhenEveryConsumerCloses(t *testing.T) {
	mp := mpool.MustNewZero()
	procs := []*process.Process{
		testutil.NewProcessWithMPool(t, "", mp),
		testutil.NewProcessWithMPool(t, "", mp),
	}
	pool := NewShufflePool(2, 2, false)
	args := make([]*Shuffle, 2)
	children := make([]*handoffThenBlockingShuffleChild, 2)
	for i := range args {
		value := int64(0)
		for routing.SimpleInt64HashToRange(uint64(value), 2) != uint64(i) {
			value++
		}
		input := batch.NewWithSize(1)
		var err error
		input.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), value, 1, mp)
		require.NoError(t, err)
		input.SetRowCount(1)
		child := &handoffThenBlockingShuffleChild{
			MockOperator: colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}),
			bat:          input,
			blocked:      make(chan struct{}),
		}
		arg := NewArgument()
		arg.BucketNum = 2
		arg.CurrentShuffleIdx = int32(i)
		arg.ShuffleColIdx = 0
		arg.ShuffleType = int32(plan.ShuffleType_Hash)
		arg.SetShufflePool(pool)
		arg.AppendChild(child)
		children[i] = child
		args[i] = arg
		require.NoError(t, vm.Prepare(arg, procs[i]))
		result, err := vm.Exec(arg, procs[i])
		require.NoError(t, err)
		require.Same(t, input, result.Batch)
	}

	firstReset := make(chan struct{})
	go func() {
		args[0].Reset(procs[0], false, nil)
		close(firstReset)
	}()
	select {
	case <-children[0].blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not continue after its consumer closed")
	}
	select {
	case <-firstReset:
		t.Fatal("one closed consumer incorrectly stopped a producer needed by its sibling")
	default:
	}

	secondReset := make(chan struct{})
	go func() {
		args[1].Reset(procs[1], false, nil)
		close(secondReset)
	}()
	for _, done := range []chan struct{}{firstReset, secondReset} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("all closed consumers did not stop every producer")
		}
	}

	for i := range args {
		children[i].Reset(procs[i], false, nil)
		args[i].Free(procs[i], false, nil)
		children[i].Free(procs[i], false, nil)
		args[i].Release()
		procs[i].Free()
	}
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestFixedBucketShuffleProducerErrorWakesEveryConsumer(t *testing.T) {
	sentinel := errors.New("producer failed")
	mp := mpool.MustNewZero()
	procs := []*process.Process{
		testutil.NewProcessWithMPool(t, "", mp),
		testutil.NewProcessWithMPool(t, "", mp),
	}
	pool := NewShufflePool(2, 2, false)
	args := make([]*Shuffle, 2)
	for i := range args {
		arg := NewArgument()
		arg.BucketNum = 2
		arg.CurrentShuffleIdx = int32(i)
		arg.ShuffleColIdx = 0
		arg.ShuffleType = int32(plan.ShuffleType_Hash)
		arg.SetShufflePool(pool)
		if i == 0 {
			arg.AppendChild(&failingShuffleChild{MockOperator: colexec.NewMockOperator(), err: sentinel})
		} else {
			arg.AppendChild(colexec.NewMockOperator())
		}
		args[i] = arg
		require.NoError(t, vm.Prepare(arg, procs[i]))
	}

	results := make(chan error, len(args))
	for i := range args {
		go func(arg *Shuffle, proc *process.Process) {
			_, err := vm.Exec(arg, proc)
			results <- err
		}(args[i], procs[i])
	}
	for range args {
		select {
		case err := <-results:
			require.ErrorIs(t, err, sentinel)
		case <-time.After(5 * time.Second):
			t.Fatal("producer error did not wake every consumer")
		}
	}

	for i := range args {
		args[i].Reset(procs[i], true, sentinel)
		args[i].GetChildren(0).Reset(procs[i], true, sentinel)
		args[i].Free(procs[i], true, sentinel)
		args[i].GetChildren(0).Free(procs[i], true, sentinel)
		args[i].Release()
		procs[i].Free()
	}
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestFixedBucketShuffleFailedResetJoinsBlockedProducer(t *testing.T) {
	sentinel := errors.New("query failed")
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	proc.BuildPipelineContext(proc.Ctx)
	started := make(chan struct{})
	child := &blockingShuffleChild{MockOperator: colexec.NewMockOperator(), started: started}
	arg := NewArgument()
	arg.BucketNum = 1
	arg.CurrentShuffleIdx = 0
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(NewShufflePool(1, 1, false))
	arg.AppendChild(child)
	require.NoError(t, vm.Prepare(arg, proc))

	callDone := make(chan error, 1)
	go func() {
		_, err := vm.Exec(arg, proc)
		callDone <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("local producer did not start")
	}
	proc.Cancel(sentinel)
	select {
	case err := <-callDone:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("pipeline cancellation did not wake the local consumer")
	}

	resetDone := make(chan struct{})
	go func() {
		arg.Reset(proc, true, sentinel)
		close(resetDone)
	}()
	select {
	case <-resetDone:
	case <-time.After(5 * time.Second):
		t.Fatal("failed reset did not cancel and join the local producer")
	}
	// The child did not produce a batch. Its blocked execution must not be
	// charged as shuffle routing or producer backpressure.
	observed := arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Positive(t, observed["ShuffleInputWaitNanos"])
	require.Zero(t, observed["ShuffleRouteNanos"])
	require.Zero(t, observed["ShuffleOutputWaitNanos"])

	child.Reset(proc, true, sentinel)
	arg.Free(proc, true, sentinel)
	child.Free(proc, true, sentinel)
	arg.Release()
	proc.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestPipelineCleanupJoinsFixedBucketProducerBeforeResettingChild(t *testing.T) {
	sentinel := errors.New("query failed")
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	proc.BuildPipelineContext(proc.Ctx)
	started := make(chan struct{})
	exited := make(chan struct{})
	child := &blockingShuffleChild{
		MockOperator: colexec.NewMockOperator(),
		started:      started,
		exited:       exited,
	}
	arg := NewArgument()
	arg.BucketNum = 1
	arg.CurrentShuffleIdx = 0
	arg.ShuffleColIdx = 0
	arg.ShuffleType = int32(plan.ShuffleType_Hash)
	arg.SetShufflePool(NewShufflePool(1, 1, false))
	arg.AppendChild(child)
	require.NoError(t, vm.Prepare(arg, proc))

	callDone := make(chan error, 1)
	go func() {
		_, err := vm.Exec(arg, proc)
		callDone <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("local producer did not start")
	}
	proc.Cancel(sentinel)
	select {
	case <-callDone:
	case <-time.After(5 * time.Second):
		t.Fatal("pipeline call did not observe cancellation")
	}

	p := pipeline.New(0, nil, arg)
	p.Cleanup(proc, true, true, sentinel)
	require.False(t, child.resetBeforeExit)

	arg.Free(proc, true, sentinel)
	child.Free(proc, true, sentinel)
	arg.Release()
	proc.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func getInputBats(tc shuffleTestCase, hasnull bool) []*batch.Batch {
	return []*batch.Batch{
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatch(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		newBatchSorted(tc.types, tc.proc, Rows, hasnull),
		batch.EmptyBatch,
	}
}

// create a new block based on the type information
func newBatch(ts []types.Type, proc *process.Process, rows int64, hasNull bool) *batch.Batch {
	if hasNull {
		return testutil.NewBatchWithNulls(ts, true, int(rows), proc.Mp())
	}
	return testutil.NewBatch(ts, true, int(rows), proc.Mp())
}

func newBatchSorted(ts []types.Type, proc *process.Process, rows int64, hasNull bool) *batch.Batch {
	if hasNull {
		return testutil.NewBatchWithNulls(ts, false, int(rows), proc.Mp())
	}
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func resetChildren(arg *Shuffle, bats []*batch.Batch) {
	op := colexec.NewMockOperator().WithBatchs(bats)
	arg.Children = nil
	arg.AppendChild(op)
}

// Varbinary/binary/blob primary keys and UUID primary keys were previously
// absent from the hash shuffle dispatch, so LOAD DATA on such tables panicked
// with "unsupported shuffle type" (#30605). Assert the three dispatch entry
// points bucket these types deterministically (equal values share a bucket).
func TestHashShuffleSupportsVarbinaryFamilyAndUuid(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	newArg := func() *Shuffle {
		ap := &Shuffle{ShuffleColIdx: 0, BucketNum: 8}
		ap.ctr.sels = make([][]int64, ap.BucketNum)
		return ap
	}
	bucketOf := func(sels [][]int64, row int64) int {
		for b, sel := range sels {
			for _, r := range sel {
				if r == row {
					return b
				}
			}
		}
		return -1
	}

	t.Run("varbinary", func(t *testing.T) {
		vec := vector.NewVec(types.T_varbinary.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(vec, []byte("AB"), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(vec, []byte("ab"), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(vec, []byte("AB"), false, proc.Mp()))
		defer vec.Free(proc.Mp())

		ap := newArg()
		partition := bucketSelections{sels: ap.clearSels()}
		getShuffledSelsByHashWithoutNull(ap, vec, &partition)
		if !partition.mixed && vec.Length() > 0 {
			partition.startMixed(vec.Length())
		}
		sels := partition.sels
		require.Equal(t, bucketOf(sels, 0), bucketOf(sels, 2), "equal varbinary values must share a bucket")
		require.NotEqual(t, -1, bucketOf(sels, 1))
	})

	t.Run("varbinary with null", func(t *testing.T) {
		vec := vector.NewVec(types.T_varbinary.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(vec, []byte("AB"), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(vec, nil, true, proc.Mp()))
		require.NoError(t, vector.AppendBytes(vec, []byte("ab"), false, proc.Mp()))
		defer vec.Free(proc.Mp())

		ap := newArg()
		partition := bucketSelections{sels: ap.clearSels()}
		getShuffledSelsByHashWithNull(ap, vec, &partition)
		if !partition.mixed && vec.Length() > 0 {
			partition.startMixed(vec.Length())
		}
		sels := partition.sels
		require.Equal(t, 0, bucketOf(sels, 1), "null key routes to bucket 0")
		require.NotEqual(t, -1, bucketOf(sels, 0))
	})

	t.Run("binary and blob", func(t *testing.T) {
		for _, oid := range []types.T{types.T_binary, types.T_blob, types.T_datalink} {
			vec := vector.NewVec(oid.ToType(), proc.Mp())
			require.NoError(t, vector.AppendBytes(vec, []byte("AB"), false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(vec, []byte("ab"), false, proc.Mp()))

			ap := newArg()
			partition := bucketSelections{sels: ap.clearSels()}
			getShuffledSelsByHashWithoutNull(ap, vec, &partition)
			if !partition.mixed && vec.Length() > 0 {
				partition.startMixed(vec.Length())
			}
			sels := partition.sels
			require.NotEqual(t, -1, bucketOf(sels, 0), oid.String())
			vec.Free(proc.Mp())
		}
	})

	t.Run("uuid", func(t *testing.T) {
		mkUuid := func(lo, hi uint64) types.Uuid {
			var u types.Uuid
			binary.LittleEndian.PutUint64(u[0:8], lo)
			binary.LittleEndian.PutUint64(u[8:16], hi)
			return u
		}
		u1, u2 := mkUuid(1, 7), mkUuid(2, 8)
		vec := vector.NewVec(types.T_uuid.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(vec, u1, false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(vec, u2, false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(vec, u1, false, proc.Mp()))
		defer vec.Free(proc.Mp())

		ap := newArg()
		partition := bucketSelections{sels: ap.clearSels()}
		getShuffledSelsByHashWithoutNull(ap, vec, &partition)
		if !partition.mixed && vec.Length() > 0 {
			partition.startMixed(vec.Length())
		}
		sels := partition.sels
		require.Equal(t, bucketOf(sels, 0), bucketOf(sels, 2), "equal uuid values must share a bucket")
	})

	t.Run("uuid with null", func(t *testing.T) {
		var u1, u2 types.Uuid
		binary.LittleEndian.PutUint64(u1[0:8], 1)
		binary.LittleEndian.PutUint64(u1[8:16], 7)
		binary.LittleEndian.PutUint64(u2[0:8], 2)
		binary.LittleEndian.PutUint64(u2[8:16], 8)
		vec := vector.NewVec(types.T_uuid.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(vec, u1, false, proc.Mp()))
		require.NoError(t, vector.AppendFixed(vec, u1, true, proc.Mp()))
		require.NoError(t, vector.AppendFixed(vec, u2, false, proc.Mp()))
		defer vec.Free(proc.Mp())

		ap := newArg()
		partition := bucketSelections{sels: ap.clearSels()}
		getShuffledSelsByHashWithNull(ap, vec, &partition)
		if !partition.mixed && vec.Length() > 0 {
			partition.startMixed(vec.Length())
		}
		sels := partition.sels
		require.Equal(t, 0, bucketOf(sels, 1), "null uuid keys route to bucket 0")
		require.NotEqual(t, -1, bucketOf(sels, 0))
		require.NotEqual(t, -1, bucketOf(sels, 2))
	})

	t.Run("uuid const", func(t *testing.T) {
		var u types.Uuid
		binary.LittleEndian.PutUint64(u[0:8], 3)
		vec, err := vector.NewConstFixed(types.T_uuid.ToType(), u, 4, proc.Mp())
		require.NoError(t, err)
		defer vec.Free(proc.Mp())

		ap := newArg()
		require.Less(t, shuffleConstVectorByHash(ap, vec), uint64(ap.BucketNum))

		vb, err := vector.NewConstBytes(types.T_varbinary.ToType(), []byte("AB"), 4, proc.Mp())
		require.NoError(t, err)
		defer vb.Free(proc.Mp())
		require.Less(t, shuffleConstVectorByHash(ap, vb), uint64(ap.BucketNum))
	})
}

// Materialize the routing decision only for legacy selector-based test oracles.
func appendStringHashSels(ap *Shuffle, sels [][]int64, vec *vector.Vector, col []types.Varlena, area []byte, buckets uint64, withNull bool) {
	partition := bucketSelections{sels: sels}
	appendStringHashBuckets(ap, &partition, vec, col, area, buckets, withNull)
	if !partition.mixed && len(col) > 0 {
		partition.startMixed(len(col))
	}
}

// TestHashShuffleAgreesAcrossVectorShapes routes the same values through a
// plain vector, a vector that also holds a NULL, and one constant vector per
// value. An equal key must reach the same bucket whatever the vector's shape,
// or a DEDUP join sees its build and probe copies in different partitions.
func TestHashShuffleAgreesAcrossVectorShapes(t *testing.T) {
	mp := mpool.MustNewZero()
	const rows, bucketNum = 64, 16
	cases := []struct {
		typ   types.Type
		value func(i int) any
	}{
		{types.T_int8.ToType(), func(i int) any { return int8(i) }},
		{types.T_int64.ToType(), func(i int) any { return int64(i) * 7919 }},
		{types.T_uint16.ToType(), func(i int) any { return uint16(i) }},
		{types.New(types.T_decimal64, 18, 2), func(i int) any { return types.Decimal64(i * 100) }},
		{types.New(types.T_decimal128, 38, 2), func(i int) any {
			return types.Decimal128{B0_63: uint64(i) * 100, B64_127: uint64(i % 3)}
		}},
		{types.T_date.ToType(), func(i int) any { return types.Date(i) }},
		{types.T_uuid.ToType(), func(i int) any {
			var u types.Uuid
			binary.LittleEndian.PutUint64(u[:8], uint64(i))
			return u
		}},
		{types.T_varchar.ToType(), func(i int) any { return []byte(fmt.Sprintf("k%d", i)) }},
	}
	bucketsOf := func(t *testing.T, vec *vector.Vector) []uint64 {
		arg := NewArgument()
		arg.BucketNum = bucketNum
		part := bucketSelections{sels: make([][]int64, bucketNum)}
		if vec.HasNull() {
			getShuffledSelsByHashWithNull(arg, vec, &part)
		} else {
			getShuffledSelsByHashWithoutNull(arg, vec, &part)
		}
		got := make([]uint64, vec.Length())
		if !part.mixed {
			for i := range got {
				got[i] = part.first
			}
			return got
		}
		for b, sel := range part.sels {
			for _, row := range sel {
				got[row] = uint64(b)
			}
		}
		return got
	}
	for _, tc := range cases {
		t.Run(tc.typ.String(), func(t *testing.T) {
			plain := vector.NewVec(tc.typ, mp)
			nullable := vector.NewVec(tc.typ, mp)
			defer plain.Free(mp)
			defer nullable.Free(mp)
			for i := 0; i < rows; i++ {
				require.NoError(t, vector.AppendAny(plain, tc.value(i), false, mp))
				require.NoError(t, vector.AppendAny(nullable, tc.value(i), false, mp))
			}
			require.NoError(t, vector.AppendAny(nullable, tc.value(0), true, mp))

			want := bucketsOf(t, plain)
			got := bucketsOf(t, nullable)
			require.Equal(t, want, got[:rows], "nullable vector")
			require.Equal(t, uint64(0), got[rows], "NULL row")

			arg := NewArgument()
			arg.BucketNum = bucketNum
			for i := 0; i < rows; i++ {
				c := vector.NewVec(tc.typ, mp)
				require.NoError(t, vector.SetConstValue(c, vector.GetAny(plain, i, false), 1, mp))
				require.Equal(t, want[i], shuffleConstVectorByHash(arg, c), "const vector row %d", i)
				c.Free(mp)
			}
		})
	}
}

func TestGroupHashEarlyStopAndReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	s := NewArgument()
	defer s.Release()
	s.BucketNum, s.ShuffleType, s.GroupInputCols = 1, int32(plan.ShuffleType_Hash), 1
	for _, complete := range []bool{true, false} {
		proc.SetStringShuffleHashAlgorithm(process.StringShuffleHashLegacy)
		if complete {
			proc.SetStringShuffleHashAlgorithm(process.StringShuffleHashComplete)
		}
		b := batch.NewWithSize(1)
		b.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(b.Vecs[0], bytes.Repeat([]byte("k"), 128), false, proc.Mp()))
		b.SetRowCount(1)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{b})
		s.Children = []vm.Operator{child}
		s.SetShufflePool(NewShufflePool(1, 1, false))
		require.NoError(t, vm.Prepare(s, proc))
		r, err := vm.Exec(s, proc)
		require.NoError(t, err)
		require.Len(t, b.Vecs, 1)
		if complete {
			require.Len(t, r.Batch.Vecs, 2)
		} else {
			require.Len(t, r.Batch.Vecs, 1)
		}
		// Stop while the producer is waiting for the direct batch acknowledgement.
		s.Reset(proc, true, context.Canceled)
		child.Free(proc, false, nil)
		require.Zero(t, proc.Mp().CurrNB())
	}
	s.Free(proc, false, nil)
}

func TestGroupHashSharedDecision(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStringShuffleHashAlgorithm(process.StringShuffleHashComplete)
	pool := NewShufflePool(2, 2, false)
	// Each receiver gets its own first batch directly. They disagree on
	// width, but must use the same domain regardless of which producer wins.
	var ops [2]*Shuffle
	var inputs, outputs [2]*batch.Batch
	var errs [2]error
	for i, width := range []int{8, 128} {
		s := NewArgument()
		ops[i] = s
		s.GroupInputCols, s.BucketNum, s.CurrentShuffleIdx = 1, 2, int32(i)
		s.ShuffleType = int32(plan.ShuffleType_Hash)
		s.SetShufflePool(pool)
		require.NoError(t, s.Prepare(proc))
		key := bytes.Repeat([]byte("x"), width)
		for n := 0; n < 256; n++ {
			key[0] = byte(n)
			if routing.StableCharHashToRange(key, 2) == uint64(i) {
				break
			}
		}
		require.Equal(t, uint64(i), routing.StableCharHashToRange(key, 2))
		b := batch.NewWithSize(1)
		b.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(b.Vecs[0], key, false, proc.Mp()))
		b.SetRowCount(1)
		inputs[i] = b
	}
	var wg sync.WaitGroup
	for i := range ops {
		wg.Go(func() { outputs[i], errs[i] = hashShuffle(ops[i], inputs[i], proc) })
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Len(t, outputs[0].Vecs, 1)
	carried := len(outputs[1].Vecs) == 2
	for i, s := range ops {
		hashes, portable := s.GroupHashes(outputs[i])
		require.Equal(t, carried, portable)
		require.Equal(t, i == 1 && carried, hashes != nil)
		s.Reset(proc, false, nil)
		s.Free(proc, false, nil)
		s.Release()
		inputs[i].Clean(proc.Mp())
	}
	require.Zero(t, proc.Mp().CurrNB())
}
