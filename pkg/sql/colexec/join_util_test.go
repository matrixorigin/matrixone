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
	peak  atomic.Uint64
}

func (c *testAppendCapacityController) AcquireAllocationCapacity(size uint64) error {
	for {
		used := c.used.Load()
		limit := c.limit.Load()
		if size > limit || used > limit-size {
			return mpool.ErrAllocationAccountCapacity
		}
		if c.used.CompareAndSwap(used, used+size) {
			for peak := c.peak.Load(); used+size > peak; peak = c.peak.Load() {
				if c.peak.CompareAndSwap(peak, used+size) {
					break
				}
			}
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

// accountedCopy is one Batches copying through an accounted pool view whose
// controller tracks the peak admitted capacity.
type accountedCopy struct {
	controller *testAppendCapacityController
	registry   *mpool.AllocationAccountRegistry
	account    *mpool.AllocationAccount
	selection  *mpool.MPool
	batches    Batches
}

func newAccountedCopy(t *testing.T, mp *mpool.MPool, noSpeculation bool) *accountedCopy {
	c := &accountedCopy{controller: &testAppendCapacityController{}}
	c.controller.limit.Store(1 << 60)
	var err error
	c.registry, err = mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	c.account, err = c.registry.OpenWithController(1<<60, c.controller)
	require.NoError(t, err)
	c.selection, err = mp.WithAccount(c.account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	c.batches.noSpeculation = noSpeculation
	return c
}

// close frees the batches and checks that every byte returns to the account.
func (c *accountedCopy) close(t *testing.T, mp *mpool.MPool) {
	c.batches.Clean(mp)
	require.Zero(t, c.account.Snapshot().Used)
	require.Zero(t, c.controller.used.Load())
	_, _, err := c.registry.CompleteTerminal(c.account)
	require.NoError(t, err)
}

// newKeyValueInput returns rows of (key int64, value varchar): keys count up
// from first, and every value is size bytes.
func newKeyValueInput(t *testing.T, mp *mpool.MPool, first int64, rows, size int) *batch.Batch {
	bat := batch.NewWithSize(2)
	bat.SetVector(0, vector.NewVec(types.T_int64.ToType(), mp))
	bat.SetVector(1, vector.NewVec(types.T_varchar.ToType(), mp))
	value := make([]byte, size)
	for row := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], first+int64(row), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], value, false, mp))
	}
	bat.SetRowCount(rows)
	return bat
}

// requireKeyValueRows checks that the retained keys count up from 0 and the
// value lengths follow sizes, one entry per input.
func requireKeyValueRows(t *testing.T, batches *Batches, inputs []*batch.Batch) {
	total := 0
	for _, in := range inputs {
		total += in.RowCount()
	}
	want := make([]int64, 0, total)
	wantSize := make([]int, 0, total)
	for _, in := range inputs {
		want = append(want, vector.MustFixedColNoTypeCheck[int64](in.Vecs[0])...)
		for row := range in.RowCount() {
			wantSize = append(wantSize, len(in.Vecs[1].GetBytesAt(row)))
		}
	}
	got := 0
	for _, bat := range batches.Buf {
		keys := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		for row := range bat.RowCount() {
			require.Equal(t, want[got], keys[row])
			require.Len(t, bat.Vecs[1].GetBytesAt(row), wantSize[got])
			got++
		}
	}
	require.Equal(t, len(want), got)
}

// TestCopyIntoBatchesSpeculationNeverRejectsAFittingCopy runs copies that
// fit a budget when every batch is sized for its rows, and checks that they
// also fit with whole-batch reservations: a refused copy withdraws them and
// retries, keeping its input and the rows retained before it.
func TestCopyIntoBatchesSpeculationNeverRejectsAFittingCopy(t *testing.T) {
	const wide = 8 << 10
	// One whole batch of (int64, varchar) descriptors.
	wholeBatch := uint64(DefaultBatchSize * (8 + 24))
	cases := []struct {
		name string
		// inputs are (rows, value size); the budget applies from tightenAt.
		inputs    [][2]int
		tightenAt int
	}{
		{
			// The whole batch opened for the second input fits, then its
			// out-of-line payload is refused.
			name:   "payload after a whole batch",
			inputs: [][2]int{{DefaultBatchSize, 8}, {40, wide}},
		},
		{
			// A whole batch retained from the second input holds the room
			// the third input's payload needs.
			name:      "tail from an earlier input",
			inputs:    [][2]int{{DefaultBatchSize, 8}, {10, 8}, {40, wide}},
			tightenAt: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			var inputs []*batch.Batch
			first := int64(0)
			for _, in := range tc.inputs {
				bat := newKeyValueInput(t, proc.Mp(), first, in[0], in[1])
				defer bat.Clean(proc.Mp())
				inputs = append(inputs, bat)
				first += int64(in[0])
			}
			run := func(c *accountedCopy, from int) error {
				for _, in := range inputs[from:] {
					if err := c.batches.CopyIntoBatchesWithAllocation(in, proc, c.selection); err != nil {
						return err
					}
				}
				return nil
			}

			// The peak with every batch sized for its rows is the budget.
			required := newAccountedCopy(t, proc.Mp(), true)
			require.NoError(t, run(required, 0))
			budget := required.controller.peak.Load()
			required.close(t, proc.Mp())

			// Unlimited, whole-batch reservations need more than the budget.
			unlimited := newAccountedCopy(t, proc.Mp(), false)
			require.NoError(t, run(unlimited, 0))
			require.Greater(t, unlimited.controller.peak.Load(), budget)
			unlimited.close(t, proc.Mp())

			c := newAccountedCopy(t, proc.Mp(), false)
			warm := max(tc.tightenAt, 1)
			for _, in := range inputs[:warm] {
				require.NoError(t, c.batches.CopyIntoBatchesWithAllocation(in, proc, c.selection))
			}
			if tc.tightenAt == 0 {
				// The whole batch fits the budget, so the refusal comes
				// after it opens.
				require.GreaterOrEqual(t, budget-c.controller.used.Load(), wholeBatch)
			} else {
				tail := c.batches.Buf[len(c.batches.Buf)-1]
				require.Less(t, tail.RowCount(), DefaultBatchSize)
				require.Equal(t, DefaultBatchSize, tail.Vecs[0].Capacity(),
					"the tail holds a whole batch when the budget applies")
			}
			c.controller.limit.Store(budget)
			require.NoError(t, run(c, warm))
			require.True(t, c.batches.noSpeculation)
			requireKeyValueRows(t, &c.batches, inputs)
			c.close(t, proc.Mp())
		})
	}
}

// TestBoundedCopyReservesOneBatchSpeculatively checks a bounded copy whose
// variable-width area closes batches before DefaultBatchSize rows, in the
// order early-closed, full, early-closed: only the batch reserved before the
// first early closure holds unused capacity.
func TestBoundedCopyReservesOneBatchSpeculatively(t *testing.T) {
	const (
		limit     = 1 << 20
		valueSize = 100 << 10
		wideRows  = 35
	)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	full := newKeyValueInput(t, proc.Mp(), 0, DefaultBatchSize, 8)
	defer full.Clean(proc.Mp())
	wide := newKeyValueInput(t, proc.Mp(), DefaultBatchSize, wideRows, valueSize)
	defer wide.Clean(proc.Mp())
	// Fills the last early-closed batch's successor to a full batch.
	perBatch := limit / valueSize
	tailRows := wideRows % perBatch
	fill := newKeyValueInput(t, proc.Mp(), DefaultBatchSize+wideRows, DefaultBatchSize-tailRows, 8)
	defer fill.Clean(proc.Mp())
	wideAgain := newKeyValueInput(t, proc.Mp(), int64(2*DefaultBatchSize+wideRows-tailRows), wideRows, valueSize)
	defer wideAgain.Clean(proc.Mp())

	var batches Batches
	defer batches.Clean(proc.Mp())
	inputs := []*batch.Batch{full, wide, fill, wideAgain}
	for _, in := range inputs {
		require.NoError(t, batches.copyWithAllocation(in, proc, nil, limit))
	}

	reserved := 0
	sawFull := false
	for i, bat := range batches.Buf {
		require.LessOrEqual(t, int64(len(bat.Vecs[1].GetArea())), int64(limit))
		if i > 0 && bat.RowCount() == DefaultBatchSize {
			sawFull = true
		}
		if bat.RowCount() < DefaultBatchSize && bat.Vecs[0].Capacity() == DefaultBatchSize {
			reserved++
		}
	}
	require.True(t, sawFull, "a full batch sits between the early-closed batches")
	require.Equal(t, 1, reserved, "only one batch holds a whole-batch reservation")
	requireKeyValueRows(t, &batches, inputs)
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
