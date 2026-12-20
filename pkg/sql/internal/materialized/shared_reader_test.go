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

package materialized

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// readShared drains one worker's part of a reader and releases the worker.
func readShared(source *Source, readerID int) (values []int64, err error) {
	defer source.ReleaseReader(readerID)
	for {
		bat, end, err := source.NextShared(context.Background(), readerID)
		if err != nil || end {
			return values, err
		}
		values = append(values, vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
		bat.Clean(source.ReaderMP())
		source.ReleaseBatch(bat)
	}
}

// The workers of one reader take every batch exactly once between them, also
// while the producer still writes and after it starts to spill. Another reader
// of the same source still sees all batches in order.
func TestSharedReaderWorkersTakeEachBatchOnce(t *testing.T) {
	const batches, workers = 500, 8
	for _, tc := range []struct {
		name        string
		memoryLimit int64
		spills      bool
	}{
		{"in memory", MaxSourceRetainedBytes, false},
		{"spilled after the first batches", 1 << 10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			budget := newTestSpillBudget(1<<30, 1<<30, 8)
			source := newSource(2, tc.memoryLimit)

			// A second generation must not inherit the first one's position or workers.
			for generation := 0; generation < 2; generation++ {
				require.NoError(t, source.Begin(mp, budget.config(testSpillFactory(t.TempDir()))))
				require.NoError(t, source.ShareReader(0, workers))

				var wg sync.WaitGroup
				parts, errs := make([][]int64, workers+1), make([]error, workers+1)
				for i := range parts {
					wg.Add(1)
					go func() {
						defer wg.Done()
						parts[i], errs[i] = readShared(source, i/workers)
					}()
				}
				var spilled int64
				for value := int64(0); value < batches; value++ {
					bat := testInt64Batch(t, mp, value)
					stats, err := source.AppendWithStats(bat)
					require.NoError(t, err)
					spilled += stats.SpilledRows
					bat.Clean(mp)
				}
				source.Finish(nil)
				wg.Wait()

				require.Equal(t, tc.spills, spilled > 0)
				require.NoError(t, errors.Join(errs...))
				all := make([]int64, batches)
				for i := range all {
					all[i] = int64(i)
				}
				require.Equal(t, all, parts[workers], "the only worker of a reader keeps the order")
				shared := slices.Concat(parts[:workers]...)
				slices.Sort(shared)
				require.Equal(t, all, shared)

				require.False(t, source.active, "the last release ends the generation")
				memory, disk, fd := budget.usage()
				require.Zero(t, memory+disk+fd)
			}
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestSharedReaderIsReleasedByItsLastWorker(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	source := NewSource(1)
	require.NoError(t, source.Begin(mp))
	require.NoError(t, source.ShareReader(0, 2))
	bat := testInt64Batch(t, mp, 7)
	require.NoError(t, source.Append(bat))
	bat.Clean(mp)
	source.Finish(nil)

	source.ReleaseReader(0)
	values, err := readShared(source, 0)
	require.NoError(t, err, "the other worker still reads")
	require.Equal(t, []int64{7}, values)
	require.Zero(t, mp.CurrNB())

	_, end, err := source.NextShared(context.Background(), 0)
	require.True(t, end)
	require.Error(t, err)
}

func TestSharedReaderWorkersSeeProducerError(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	source := NewSource(1)
	require.NoError(t, source.Begin(mp))
	require.NoError(t, source.ShareReader(0, 3))
	want := errors.New("producer failed")
	source.Finish(want)
	for range 3 {
		_, err := readShared(source, 0)
		require.ErrorIs(t, err, want)
	}
	require.False(t, source.active)
}

func TestShareReaderRejectsInvalidUse(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	source := NewSource(1)
	require.Error(t, source.ShareReader(0, 2), "not started")
	require.NoError(t, source.Begin(mp))
	require.Error(t, source.ShareReader(1, 2), "no such reader")
	require.Error(t, source.ShareReader(0, 0), "no workers")
	require.NoError(t, source.ShareReader(0, 2))
	require.Error(t, source.ShareReader(0, 2), "already shared")
	source.Close()
}

// Workers read spilled records one at a time, so a memory budget that fits one
// read is enough, as it is for a reader with one worker.
func TestSharedReaderWorkersReadSpilledRecordsInTurn(t *testing.T) {
	const records, workers = 64, 8
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	budget := newTestSpillBudget(1<<30, 1<<30, 8)
	source := newSource(1, sharedMaterializedSourceMaxBytes)
	source.memoryBatchLimit = 1
	require.NoError(t, source.Begin(mp, budget.config(testSpillFactory(t.TempDir()))))
	require.NoError(t, source.ShareReader(0, workers))
	for value := range int64(records) {
		bat := testInt64Batch(t, mp, value)
		require.NoError(t, source.Append(bat))
		bat.Clean(mp)
	}
	source.Finish(nil)
	require.Equal(t, records-1, source.spillBatchCount)
	// Every spilled record has the same size: allow one read buffer at a time.
	payload := uint64(source.spillBytes/int64(source.spillBatchCount)) - uint64(spillBatchHeaderSize)
	budget.setCap(testBudgetMemory, payload)

	parts, errs := make([][]int64, workers), make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			parts[i], errs[i] = readShared(source, 0)
		}()
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	got := slices.Concat(parts...)
	slices.Sort(got)
	require.Len(t, got, records)
	for i, value := range got {
		require.Equal(t, int64(i), value)
	}
	memory, disk, fd := budget.usage()
	require.Zero(t, memory+disk+fd)
}

// The workers take batches while the producer still writes: the producer
// finishes only after each worker has read one. A worker waits after its first
// batch, so that the others get one too.
func TestSharedReaderWorkersReadDuringProduction(t *testing.T) {
	const workers = 4
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	source := NewSource(1)
	require.NoError(t, source.Begin(mp))
	require.NoError(t, source.ShareReader(0, workers))

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // fails instead of hanging
	defer cancel()
	first, proceed := make(chan struct{}, workers), make(chan struct{})
	parts, errs := make([][]int64, workers), make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer source.ReleaseReader(0)
			for {
				bat, end, err := source.NextShared(ctx, 0)
				if err != nil || end {
					errs[i] = err
					return
				}
				parts[i] = append(parts[i], vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
				bat.Clean(source.ReaderMP())
				if len(parts[i]) == 1 {
					first <- struct{}{}
					select {
					case <-proceed:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}
	for value := range int64(workers) {
		bat := testInt64Batch(t, mp, value)
		require.NoError(t, source.Append(bat))
		bat.Clean(mp)
	}
	for range workers {
		select {
		case <-first:
		case <-ctx.Done():
			t.Fatal("a worker did not read while the producer was writing")
		}
	}
	source.Finish(nil)
	close(proceed)
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	for i := range parts {
		require.Len(t, parts[i], 1, "each worker took exactly one batch")
	}
}

// A worker whose read fails while another worker holds a spilled batch waits
// for that batch and tries again. A reader that holds nothing fails at once.
func TestSharedReaderWorkerWaitsForHeldSpilledBatch(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	budget := newTestSpillBudget(1<<30, 1<<30, 8)
	source := newSource(1, sharedMaterializedSourceMaxBytes)
	source.memoryBatchLimit = 1
	require.NoError(t, source.Begin(mp, budget.config(testSpillFactory(t.TempDir()))))
	require.NoError(t, source.ShareReader(0, 2))
	for value := range int64(4) {
		bat := testInt64Batch(t, mp, value)
		require.NoError(t, source.Append(bat))
		bat.Clean(mp)
	}
	source.Finish(nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // fails instead of hanging
	defer cancel()
	free := func(bat *batch.Batch) {
		bat.Clean(source.ReaderMP())
		source.ReleaseBatch(bat)
	}
	value := func(bat *batch.Batch) int64 { return vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])[0] }

	inMemory, _, err := source.NextShared(ctx, 0)
	require.NoError(t, err)
	free(inMemory)                            // a batch from memory: there is nothing to wait for
	held, _, err := source.NextShared(ctx, 0) // the first spilled record
	require.NoError(t, err)
	require.Equal(t, int64(1), value(held))

	// No memory is left: the other worker's read fails and waits for held.
	budget.rejected = make(chan testBudgetKind, 1)
	budget.setCap(testBudgetMemory, 0)
	type result struct {
		bat *batch.Batch
		err error
	}
	next := make(chan result, 1)
	go func() {
		bat, _, err := source.NextShared(ctx, 0)
		next <- result{bat, err}
	}()
	select {
	case <-budget.rejected:
	case <-ctx.Done():
		t.Fatal("the read was not tried")
	}
	budget.setCap(testBudgetMemory, 1<<30)
	free(held)
	r := <-next
	require.NoError(t, r.err)
	require.Equal(t, int64(2), value(r.bat))
	free(r.bat)

	// Nothing is held any more: a failing read fails without waiting.
	budget.setCap(testBudgetMemory, 0)
	_, _, err = source.NextShared(ctx, 0)
	require.Error(t, err)
	<-budget.rejected
	require.NoError(t, ctx.Err())
	source.ReleaseReader(0)
	source.ReleaseReader(0)
	memory, disk, fd := budget.usage()
	require.Zero(t, memory+disk+fd)
}

// The same holds for batches the source keeps in memory: a worker whose copy
// fails while another worker holds a batch waits for it, and the batch it
// failed to copy is not lost.
func TestSharedReaderWorkerWaitsForHeldCopy(t *testing.T) {
	const rows = 4096
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	wide := func(first int64) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		for i := range int64(rows) {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], first+i, false, mp))
		}
		bat.SetRowCount(rows)
		return bat
	}
	// run gives the reader two workers and the statement the given memory.
	run := func(limit uint64) (*Source, *mpool.AllocationAccount) {
		registry, err := mpool.NewAllocationAccountRegistry(1, math.MaxUint64)
		require.NoError(t, err)
		account, err := registry.Open(limit)
		require.NoError(t, err)
		budget := newTestSpillBudget(1<<30, 1<<30, 8)
		budget.account = account
		source := NewSource(1)
		require.NoError(t, source.Begin(mp, budget.config(testSpillFactory(t.TempDir()))))
		require.NoError(t, source.ShareReader(0, 2))
		for i := range int64(2) {
			bat := wide(i * rows)
			require.NoError(t, source.Append(bat))
			bat.Clean(mp)
		}
		source.Finish(nil)
		return source, account
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // fails instead of hanging
	defer cancel()

	// Measure what one copy costs.
	source, account := run(math.MaxInt64)
	base := account.Snapshot().Used
	first, _, err := source.NextShared(ctx, 0)
	require.NoError(t, err)
	copied := account.Snapshot().Used - base
	require.Positive(t, copied)
	first.Clean(source.ReaderMP())
	source.ReleaseBatch(first)
	source.ReleaseReader(0)
	source.ReleaseReader(0)

	// Now room for one copy and a half.
	source, _ = run(base + copied + copied/2)
	held, _, err := source.NextShared(ctx, 0)
	require.NoError(t, err)
	type result struct {
		bat *batch.Batch
		err error
	}
	next := make(chan result, 1)
	go func() {
		bat, _, err := source.NextShared(ctx, 0)
		next <- result{bat, err}
	}()
	// Wait until the second worker's copy failed and it waits for held.
	for {
		source.mu.Lock()
		waiting := source.readerFreedCh[0] != nil
		source.mu.Unlock()
		if waiting {
			break
		}
		require.NoError(t, ctx.Err(), "the second copy did not wait")
		time.Sleep(time.Millisecond)
	}
	got := make([]int64, 0, 2)
	got = append(got, vector.MustFixedColNoTypeCheck[int64](held.Vecs[0])[0])
	held.Clean(source.ReaderMP())
	source.ReleaseBatch(held)
	var r result
	select {
	case r = <-next:
	case <-ctx.Done():
		t.Fatal("the second copy did not finish")
	}
	require.NoError(t, r.err)
	bat := r.bat
	got = append(got, vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])[0])
	bat.Clean(source.ReaderMP())
	source.ReleaseBatch(bat)
	slices.Sort(got)
	require.Equal(t, []int64{0, rows}, got, "each batch once, none lost")
	_, end, err := source.NextShared(ctx, 0)
	require.NoError(t, err)
	require.True(t, end)
	source.ReleaseReader(0)
	source.ReleaseReader(0)
}
