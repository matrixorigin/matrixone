// Copyright 2024 Matrix Origin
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

package colexec

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

type testAppendCapacityController struct {
	limit atomic.Uint64
	used  atomic.Uint64
}

func (c *testAppendCapacityController) AcquireAllocationCapacity(size uint64) error {
	for {
		used := c.used.Load()
		limit := c.limit.Load()
		if size > limit || used > limit-size {
			return mpool.ErrAllocationAccountCapacity
		}
		if c.used.CompareAndSwap(used, used+size) {
			return nil
		}
	}
}

func (c *testAppendCapacityController) ReleaseAllocationCapacity(size uint64) {
	for {
		used := c.used.Load()
		if size > used {
			panic("test allocation capacity underflow")
		}
		if c.used.CompareAndSwap(used, used-size) {
			return
		}
	}
}

func BenchmarkCopyIntoBatchesPartialTail(b *testing.B) {
	const rowsPerInput = 128
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	input := testutil.NewBatch(
		[]types.Type{
			types.T_int64.ToType(),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
		},
		true,
		rowsPerInput,
		proc.Mp(),
	)
	defer input.Clean(proc.Mp())

	b.ResetTimer()
	for range b.N {
		var batches Batches
		for rows := 0; rows < DefaultBatchSize; rows += rowsPerInput {
			if err := batches.CopyIntoBatches(input, proc); err != nil {
				b.Fatal(err)
			}
		}
		batches.Clean(proc.Mp())
	}
}

// BenchmarkCopyIntoBatchesPartialInputs retains a build of several full
// batches from inputs smaller than a batch, the shape a filtered or joined
// build side delivers: every retained batch after the first fills from many
// inputs.
func BenchmarkCopyIntoBatchesPartialInputs(b *testing.B) {
	for _, rowsPerInput := range []int{1000, 3000} {
		b.Run(fmt.Sprintf("rows=%d", rowsPerInput), func(b *testing.B) {
			proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
			defer proc.Free()
			input := testutil.NewBatch(
				[]types.Type{
					types.T_int64.ToType(),
					types.T_int64.ToType(),
					types.T_int32.ToType(),
					types.T_varchar.ToType(),
				},
				true,
				rowsPerInput,
				proc.Mp(),
			)
			defer input.Clean(proc.Mp())

			const totalRows = 16 * DefaultBatchSize
			b.SetBytes(int64(totalRows) * 8)
			b.ResetTimer()
			for range b.N {
				var batches Batches
				for rows := 0; rows < totalRows; rows += rowsPerInput {
					if err := batches.CopyIntoBatches(input, proc); err != nil {
						b.Fatal(err)
					}
				}
				batches.Clean(proc.Mp())
			}
		})
	}
}

// TestCopyIntoBatchesSizesLaterBatchesWhole checks that a batch opened after
// the first is allocated for a whole batch, so the inputs that fill it never
// reallocate it, and that the copied rows keep their order.
func TestCopyIntoBatchesSizesLaterBatchesWhole(t *testing.T) {
	const rowsPerInput = 1000
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	input := batch.NewWithSize(2)
	defer input.Clean(proc.Mp())
	input.SetVector(0, vector.NewVec(types.T_int64.ToType(), proc.Mp()))
	input.SetVector(1, vector.NewVec(types.T_varchar.ToType(), proc.Mp()))

	var batches Batches
	defer batches.Clean(proc.Mp())
	next := int64(0)
	for range 2*DefaultBatchSize/rowsPerInput + 1 {
		for _, vec := range input.Vecs {
			vec.CleanOnlyData()
		}
		for range rowsPerInput {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], next, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte("v"), next%7 == 0, proc.Mp()))
			next++
		}
		input.SetRowCount(rowsPerInput)
		require.NoError(t, batches.CopyIntoBatches(input, proc))
		for _, bat := range batches.Buf[1:] {
			for _, vec := range bat.Vecs {
				require.Equal(t, DefaultBatchSize, vec.Capacity(),
					"a batch after the first holds a whole batch from its first input")
			}
		}
	}

	require.Len(t, batches.Buf, 3)
	want := int64(0)
	for _, bat := range batches.Buf {
		values := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		for row := range bat.RowCount() {
			require.Equal(t, want, values[row])
			require.Equal(t, want%7 == 0, bat.Vecs[1].IsNull(uint64(row)))
			want++
		}
	}
	require.Equal(t, next, want)
}

// TestCopyIntoBatchesWholeBatchReservationFallsBack checks that the
// whole-batch reservation after a full batch is speculative: a budget that
// admits the rows of the input, but not a whole batch, still retains them.
func TestCopyIntoBatchesWholeBatchReservationFallsBack(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	controller := &testAppendCapacityController{}
	controller.limit.Store(1 << 60)
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<60, controller)
	require.NoError(t, err)
	selection, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	typesInTail := []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
	full := testutil.NewBatch(typesInTail, true, DefaultBatchSize, proc.Mp())
	defer full.Clean(proc.Mp())
	var batches Batches
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(full, proc, selection))
	require.Len(t, batches.Buf, 1)

	// Leave room for one input's rows, but less than one column of a whole
	// batch.
	wholeColumn := DefaultBatchSize * types.T_int64.ToType().TypeSize()
	controller.limit.Store(controller.used.Load() + uint64(wholeColumn/2))
	const tailRows = 3
	tail := testutil.NewBatch(typesInTail, true, tailRows, proc.Mp())
	defer tail.Clean(proc.Mp())
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(tail, proc, selection))
	require.Len(t, batches.Buf, 2)
	require.Equal(t, DefaultBatchSize+tailRows, batches.RowCount())
	for _, vec := range batches.Buf[1].Vecs {
		require.Less(t, vec.Capacity(), DefaultBatchSize)
	}
	for i := range typesInTail {
		want := vector.MustFixedColNoTypeCheck[int64](tail.Vecs[i])
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[int64](batches.Buf[1].Vecs[i]))
	}

	batches.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, controller.used.Load())
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}

// TestBoundedCopyReservesWholeBatchOnlyAfterFullBatch checks a bounded copy
// whose variable-width area closes batches before DefaultBatchSize rows: only
// the batch after a full batch is reserved whole, and the batches after one
// closed early are sized for their rows.
func TestBoundedCopyReservesWholeBatchOnlyAfterFullBatch(t *testing.T) {
	const (
		limit     = 1 << 20
		valueSize = 100 << 10
		wideRows  = 35
	)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	makeInput := func(rows, size int) *batch.Batch {
		bat := batch.NewWithSize(2)
		bat.SetVector(0, vector.NewVec(types.T_int64.ToType(), proc.Mp()))
		bat.SetVector(1, vector.NewVec(types.T_varchar.ToType(), proc.Mp()))
		value := make([]byte, size)
		for row := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(row), false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], value, false, proc.Mp()))
		}
		bat.SetRowCount(rows)
		return bat
	}
	full := makeInput(DefaultBatchSize, 8)
	defer full.Clean(proc.Mp())
	wide := makeInput(wideRows, valueSize)
	defer wide.Clean(proc.Mp())

	var batches Batches
	defer batches.Clean(proc.Mp())
	require.NoError(t, batches.copyWithAllocation(full, proc, nil, limit))
	require.NoError(t, batches.copyWithAllocation(wide, proc, nil, limit))

	perBatch := limit / valueSize
	require.Len(t, batches.Buf, 1+(wideRows+perBatch-1)/perBatch)
	require.Equal(t, DefaultBatchSize, batches.Buf[0].RowCount())
	for _, vec := range batches.Buf[1].Vecs {
		require.Equal(t, DefaultBatchSize, vec.Capacity(),
			"the batch after a full batch is reserved whole")
	}
	rows := 0
	for i, bat := range batches.Buf[1:] {
		require.LessOrEqual(t, int64(len(bat.Vecs[1].GetArea())), int64(limit))
		if i > 0 {
			for _, vec := range bat.Vecs {
				require.Less(t, vec.Capacity(), DefaultBatchSize,
					"a batch after one closed early is sized for its rows")
			}
		}
		values := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		for row := range bat.RowCount() {
			require.Equal(t, int64(rows), values[row])
			rows++
		}
	}
	require.Equal(t, wideRows, rows)
}

func TestAppendableRowsReorderedVarlen(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	src := batch.NewWithSize(1)
	defer src.Clean(mp)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	src.SetVector(0, vec)
	for _, size := range []int{120, 4, 48, 0, 1} {
		require.NoError(t, vector.AppendBytes(vec, make([]byte, size), size == 0, mp))
	}
	require.NoError(t, vec.Permute([]int64{2, 1, 3, 0, 0}, mp))
	src.SetRowCount(vec.Length())

	// The selected range contains an inline value, NULL, and two references
	// to the same 120-byte payload. UnionBatch may copy both references.
	var rows int
	allocs := testing.AllocsPerRun(5, func() {
		rows = appendableRows(nil, src, 1, 4, 200)
	})
	require.Equal(t, 3, rows)
	require.Equal(t, 4, appendableRows(nil, src, 1, 4, 240))
	require.Zero(t, allocs, "sizing a range must not allocate a whole-vector sort buffer")
}

func TestBatches(t *testing.T) {
	var batches Batches
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	inputBatch := testutil.NewBatch([]types.Type{types.T_int32.ToType()}, true, int(100000), proc.Mp())
	err := batches.CopyIntoBatches(inputBatch, proc)
	inputBatch.Clean(proc.Mp())
	require.NoError(t, err)
	require.Equal(t, 13, len(batches.Buf))
	require.Equal(t, 8192, batches.Buf[0].RowCount())
	require.Equal(t, 8192, batches.Buf[8].RowCount())
	require.Equal(t, 8192, batches.Buf[11].RowCount())
	require.Equal(t, 1696, batches.Buf[12].RowCount())
	for _, bat := range batches.Buf {
		for _, vec := range bat.Vecs {
			require.LessOrEqual(t, vec.Capacity(), DefaultBatchSize)
		}
	}
	batches.Clean(proc.Mp())
	require.Equal(t, int64(0), proc.Mp().CurrNB())

	inputBatch = testutil.NewBatch([]types.Type{types.T_int32.ToType()}, true, int(10), proc.Mp())
	err = batches.CopyIntoBatches(inputBatch, proc)
	require.NoError(t, err)
	inputBatch.Clean(proc.Mp())
	inputBatch = testutil.NewBatch([]types.Type{types.T_int32.ToType()}, true, int(8192), proc.Mp())
	err = batches.CopyIntoBatches(inputBatch, proc)
	require.NoError(t, err)
	inputBatch.Clean(proc.Mp())
	inputBatch = testutil.NewBatch([]types.Type{types.T_int32.ToType()}, true, int(10), proc.Mp())
	err = batches.CopyIntoBatches(inputBatch, proc)
	require.NoError(t, err)
	inputBatch.Clean(proc.Mp())
	inputBatch = testutil.NewBatch([]types.Type{types.T_int32.ToType()}, true, int(8192), proc.Mp())
	err = batches.CopyIntoBatches(inputBatch, proc)
	require.NoError(t, err)
	inputBatch.Clean(proc.Mp())
	require.Equal(t, 3, len(batches.Buf))
	require.Equal(t, 8192, batches.Buf[0].RowCount())
	require.Equal(t, 8192, batches.Buf[1].RowCount())
	require.Equal(t, 20, batches.Buf[2].RowCount())

	rowCnt := batches.RowCount()
	bm := &bitmap.Bitmap{}
	bm.Init(bitmapTestMP)
	mustBitmapOK(bm.InitWithSize(int64(rowCnt), bitmapTestMP))
	bm.AddRange(1000, 11000)
	batches.Shrink(bm, proc)
	require.Equal(t, rowCnt-10000, batches.RowCount())

	batches.Clean(proc.Mp())
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestBatchesShrinkPreservesAllocationAndRollback(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	input := testutil.NewBatch(
		[]types.Type{types.T_int32.ToType()},
		true,
		DefaultBatchSize,
		proc.Mp(),
	)
	defer input.Clean(proc.Mp())

	measure := func(limit uint64, shrink bool) (uint64, error) {
		registry, err := mpool.NewAllocationAccountRegistry(1, 32)
		require.NoError(t, err)
		account, err := registry.Open(limit)
		require.NoError(t, err)
		selection, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
		require.NoError(t, err)
		var batches Batches
		require.NoError(t, batches.CopyIntoBatchesWithAllocation(input, proc, selection))
		before := account.Snapshot().Used
		require.Positive(t, before)
		var shrinkErr error
		if shrink {
			ignore := &bitmap.Bitmap{}
			ignore.Init(bitmapTestMP)
			mustBitmapOK(ignore.InitWithSize(DefaultBatchSize, bitmapTestMP))
			ignore.Add(0)
			shrinkErr = batches.Shrink(ignore, proc)
			if shrinkErr == nil {
				require.Equal(t, DefaultBatchSize-1, batches.RowCount())
				require.Same(t, selection, batches.Allocation())
				var allocated uint64
				for _, bat := range batches.Buf {
					for _, vec := range bat.Vecs {
						allocated += uint64(vec.Allocated())
					}
				}
				require.GreaterOrEqual(t, account.Snapshot().Used, allocated)
			} else {
				require.Equal(t, 1, ignore.Count(), "failed shrink restores ignore-row checkpoint")
				require.Equal(t, DefaultBatchSize, batches.RowCount())
				require.Equal(t, before, account.Snapshot().Used)
			}
		}
		batches.Clean(proc.Mp())
		require.Zero(t, account.Snapshot().Used)
		_, _, err = registry.CompleteTerminal(account)
		require.NoError(t, err)
		return before, shrinkErr
	}

	used, err := measure(1<<20, false)
	require.NoError(t, err)
	_, err = measure(used, true)
	require.Error(t, err)
	require.True(t, mpool.IsRetryableAllocationCapacity(err))
	_, err = measure(1<<20, true)
	require.NoError(t, err)
}

// An equivalent but distinct view is a different pool under the strict
// per-vector pool contract, so appending through it is rejected.
func TestCopyIntoBatchesRejectsEquivalentAllocationSelection(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 16)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	first, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	second, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	require.NotSame(t, first, second)
	input := testutil.NewBatch(
		[]types.Type{types.T_int64.ToType()},
		true,
		32,
		proc.Mp(),
	)
	defer input.Clean(proc.Mp())

	var batches Batches
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(input, proc, first))
	require.Error(t, batches.CopyIntoBatchesWithAllocation(input, proc, second))
	require.Len(t, batches.Buf, 1)
	require.Equal(t, 32, batches.RowCount())
	require.Same(t, first, batches.Allocation())

	batches.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}

func TestCopyIntoBatchesAllocationFailureRollsBackPartialTail(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	controller := &testAppendCapacityController{}
	controller.limit.Store(1 << 60)
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<60, controller)
	require.NoError(t, err)
	selection, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	typesInTail := []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
	initial := testutil.NewBatch(typesInTail, true, 1, proc.Mp())
	defer initial.Clean(proc.Mp())
	var batches Batches
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(initial, proc, selection))
	require.Len(t, batches.Buf, 1)
	require.Equal(t, 1, batches.RowCount())
	firstBefore := append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[0])...)
	secondBefore := append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[1])...)

	const appendRows = 128
	oldCapacity := cap(batches.Buf[0].Vecs[0].GetData())
	requiredBytes := (batches.RowCount() + appendRows) * types.T_int64.ToType().TypeSize()
	newCapacity, ok := mpool.GrowCapacity(int64(oldCapacity), int64(requiredBytes))
	require.True(t, ok)
	require.Greater(t, newCapacity, int64(oldCapacity))
	controller.limit.Store(controller.used.Load() + uint64(newCapacity))

	more := testutil.NewBatch(typesInTail, true, appendRows, proc.Mp())
	defer more.Clean(proc.Mp())
	err = batches.CopyIntoBatchesWithAllocation(more, proc, selection)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Len(t, batches.Buf, 1)
	require.Equal(t, 1, batches.RowCount())
	require.Equal(t, firstBefore, vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[0]))
	require.Equal(t, secondBefore, vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[1]))

	controller.limit.Store(1 << 60)
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(more, proc, selection))
	require.Equal(t, 1+appendRows, batches.RowCount())
	batches.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, controller.used.Load())
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}

func TestCopyIntoBatchesFailureRollsBackEarlierTailChunk(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	controller := &testAppendCapacityController{}
	controller.limit.Store(1 << 60)
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<60, controller)
	require.NoError(t, err)
	selection, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	typesInTail := []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
	initial := testutil.NewBatch(typesInTail, true, DefaultBatchSize-2, proc.Mp())
	defer initial.Clean(proc.Mp())
	var batches Batches
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(initial, proc, selection))
	firstBefore := append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[0])...)
	secondBefore := append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[1])...)

	// Filling the last two rows needs no growth. Reject creation of the next
	// batch, after that first chunk has already succeeded.
	controller.limit.Store(controller.used.Load())
	more := testutil.NewBatch(typesInTail, true, 128, proc.Mp())
	defer more.Clean(proc.Mp())
	err = batches.CopyIntoBatchesWithAllocation(more, proc, selection)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Len(t, batches.Buf, 1)
	require.Equal(t, DefaultBatchSize-2, batches.RowCount())
	require.Equal(t, firstBefore, vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[0]))
	require.Equal(t, secondBefore, vector.MustFixedColNoTypeCheck[int64](batches.Buf[0].Vecs[1]))

	controller.limit.Store(1 << 60)
	require.NoError(t, batches.CopyIntoBatchesWithAllocation(more, proc, selection))
	require.Equal(t, DefaultBatchSize-2+128, batches.RowCount())
	batches.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, controller.used.Load())
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}
