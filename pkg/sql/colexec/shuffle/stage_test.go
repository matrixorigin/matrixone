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

package shuffle

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestShuffleStagesOnlyWhenProducersShareALane(t *testing.T) {
	for _, tc := range []struct {
		holders  int32
		drainAll bool
		staged   bool
	}{
		{holders: 2},
		{holders: shuffleProducerTailBlocksPerBucket},
		{holders: shuffleProducerTailBlocksPerBucket + 1, staged: true},
		{holders: 32, staged: true},
		{holders: 32, drainAll: true},
		// Too many buckets to share a producer's staging budget.
		{holders: 128},
	} {
		arg := NewArgument()
		arg.DrainAllBuckets = tc.drainAll
		arg.SetShufflePool(NewShufflePool(tc.holders, tc.holders, tc.drainAll))
		arg.initStages()
		if !tc.staged {
			require.Nil(t, arg.ctr.stages, "holders %d drainAll %v", tc.holders, tc.drainAll)
			continue
		}
		require.Len(t, arg.ctr.stages, int(tc.holders))
		// A stage holds no more than the pool's per-producer tail: it is written
		// before a small write could take it past that.
		tail := objectio.BlockMaxRows * shuffleProducerTailBlocksPerBucket / int(tc.holders)
		require.Equal(t, tail, arg.ctr.shufflePool.producerBatchMaxRows)
		require.Equal(t, min(tail, stageRows)-stageWriteRows, arg.ctr.stageFlushRows)
		// A stage below its flush size takes at most one more small write, so
		// a producer's stages stay within its budget.
		limit := arg.ctr.stageFlushBytes + arg.ctr.stageWriteBytes
		require.LessOrEqual(t, int(tc.holders)*limit, stageProducerBytes)
		require.GreaterOrEqual(t, limit, stageMinBytes)
		arg.freeStages(testutil.NewProcess(t))
	}
}

// Staged producers deliver every row once, to the consumer of its bucket.
func TestStagedFixedBucketShufflePreservesEveryRow(t *testing.T) {
	const (
		bucketNum = 8
		perBucket = 37
		times     = 300 // more than a staged batch per bucket
	)
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		keys := mixedKeys(bucketNum, perBucket, int64(i)<<32)
		return &repeatChild{MockOperator: colexec.NewMockOperator(), bat: newKeyBatch(mp, keys), times: times}
	})
	var mu sync.Mutex
	seen := make(map[int64]int)
	wrong := 0
	errs := w.consume(t, func(i int, bat *batch.Batch) {
		keys := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		mu.Lock()
		defer mu.Unlock()
		for _, k := range keys[:bat.RowCount()] {
			if routing.SimpleInt64HashToRange(uint64(k), bucketNum) != uint64(i) {
				wrong++
			}
			seen[k]++
		}
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Zero(t, wrong)
	require.Len(t, seen, bucketNum*bucketNum*perBucket)
	for k, n := range seen {
		require.Equal(t, times, n, "key %d", k)
	}
	w.close(t, false, nil)
}

// A recursive marker reaches the consumer only after the producer has written
// every row it read before the marker into the pool.
func TestStagedFixedBucketShuffleWritesRowsBeforeMarker(t *testing.T) {
	const (
		bucketNum = 8
		perBucket = 5
	)
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		c := &repeatChild{MockOperator: colexec.NewMockOperator()}
		if i == 0 {
			c.bat = newKeyBatch(mp, mixedKeys(bucketNum, perBucket, 0))
			c.times = 1
			c.last = newKeyBatch(mp, nil)
			c.last.Recursive = 1
		}
		return c
	})
	pool := w.args[0].GetShufflePool()
	inPool := -1
	errs := w.consume(t, func(i int, bat *batch.Batch) {
		if i == 0 && bat.Last() {
			// The producer waits for this marker's ack, so the pool is still.
			inPool = 0
			for b := range pool.batchSets {
				pool.batchLocks[b].Lock()
				for _, set := range pool.batchSets[b] {
					inPool += set.RowCount()
				}
				pool.batchLocks[b].Unlock()
			}
		}
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, bucketNum*perBucket, inPool)
	w.close(t, false, nil)
}

// A failed query frees the rows its producers had staged.
func TestStagedFixedBucketShuffleFreesStagesOnCancel(t *testing.T) {
	const bucketNum = 8
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		keys := mixedKeys(bucketNum, 3, int64(i)<<32)
		return &repeatChild{MockOperator: colexec.NewMockOperator(), bat: newKeyBatch(mp, keys), times: 1 << 30}
	})
	sentinel := context.DeadlineExceeded
	var once sync.Once
	errs := w.consume(t, func(int, *batch.Batch) {
		once.Do(func() {
			for _, proc := range w.procs {
				proc.Cancel(sentinel)
			}
		})
	})
	failed := false
	for _, err := range errs {
		failed = failed || err != nil
	}
	require.True(t, failed)
	w.close(t, true, sentinel)
}

// stagingShuffle returns a shuffle over a fresh pool of holders producers with
// its stages on, as its producer would have them.
func stagingShuffle(t *testing.T, holders int32, proc *process.Process) *Shuffle {
	arg := NewArgument()
	arg.BucketNum = holders
	arg.SetShufflePool(NewShufflePool(holders, holders, false))
	arg.ctr.sels = make([][]int64, holders)
	arg.initStages()
	require.NotNil(t, arg.ctr.stages)
	return arg
}

func rowRange(from, to int) []int64 {
	sels := make([]int64, 0, to-from)
	for i := from; i < to; i++ {
		sels = append(sels, int64(i))
	}
	return sels
}

// Only small writes are staged: a large one already amortizes its lock and
// goes to the pool as before. A closed bucket gets nothing, and staged rows
// count in the pool's memory until they are freed.
func TestStageSmallWritesKeepsLargeAndClosedOut(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 8, proc)
	sp := arg.ctr.shufflePool
	sp.closeConsumer(3, mp)

	keys := make([]int64, 2*stageWriteRows)
	bat := newKeyBatch(mp, keys)
	defer bat.Clean(mp)
	arg.ctr.sels[1] = rowRange(0, 10)
	arg.ctr.sels[2] = rowRange(10, 10+stageWriteRows)
	arg.ctr.sels[3] = rowRange(10+stageWriteRows, 20+stageWriteRows)

	remaining, err := arg.stageSmallWrites(bat, proc)
	require.NoError(t, err)
	arg.syncStagedMemory()
	require.True(t, remaining)
	require.Equal(t, 10, arg.ctr.stages[1].RowCount())
	require.Empty(t, arg.ctr.sels[1])
	require.Nil(t, arg.ctr.stages[2])
	require.Len(t, arg.ctr.sels[2], stageWriteRows)
	require.Nil(t, arg.ctr.stages[3])
	require.Empty(t, arg.ctr.sels[3])
	require.Positive(t, sp.current.Load())

	// Rows staged for a bucket that closes later are dropped, not written, and
	// the stage is freed at once, not when the producer ends.
	sp.closeConsumer(1, mp)
	arg.ctr.stageDrain = true
	arg.takeStagedBatch(proc)
	require.Nil(t, arg.ctr.pendingBat)
	require.Nil(t, arg.ctr.stages[1])
	require.Zero(t, sp.current.Load())
	require.Equal(t, int64(len(keys)*8), mp.CurrNB())

	arg.freeStages(proc)
	require.Zero(t, sp.current.Load())
	sp.abort(mp)
	require.Equal(t, int64(len(keys)*8), mp.CurrNB())
}

// A producer frees a closed bucket's stage before its next write, even one
// that goes to other buckets only.
func TestStageOfClosedBucketIsFreedBeforeNextWrite(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 8, proc)
	sp := arg.ctr.shufflePool
	require.True(t, sp.hold())

	small := newKeyBatch(mp, make([]int64, 10))
	defer small.Clean(mp)
	arg.ctr.sels[1] = rowRange(0, 10)
	_, err := arg.stageSmallWrites(small, proc)
	require.NoError(t, err)
	require.NotNil(t, arg.ctr.stages[1])

	sp.closeConsumer(1, mp)
	large := newKeyBatch(mp, make([]int64, stageWriteRows))
	defer large.Clean(mp)
	clear(arg.ctr.sels)
	arg.ctr.sels[2] = rowRange(0, stageWriteRows)
	require.NoError(t, arg.enqueueBySels(large, proc))
	require.Nil(t, arg.ctr.stages[1])
	require.Zero(t, arg.ctr.stagedMemory)
	require.Nil(t, arg.ctr.pendingBat)

	arg.freeStages(proc)
	sp.release(mp, true)
	require.Zero(t, mp.CurrNB()-int64(small.Allocated()+large.Allocated()))
}

// A batch with a constant column is written as before staging. The pool
// copies the constant value once per write; a stage would hold it once per
// row, and copying the stage into the pool would keep a copy per row.
func TestStagedShuffleKeepsConstantColumnsShared(t *testing.T) {
	const (
		bucketNum = 8
		perBucket = stageWriteRows / 2 // small enough to be staged
		times     = 2
		valueLen  = 1 << 10
	)
	w := newStagedWorkers(t, bucketNum, func(i int, mp *mpool.MPool) *repeatChild {
		keys := mixedKeys(bucketNum, perBucket, int64(i)<<32)
		bat := newKeyBatch(mp, keys)
		value, err := vector.NewConstBytes(types.T_varchar.ToType(), make([]byte, valueLen), len(keys), mp)
		require.NoError(t, err)
		bat.Vecs = append(bat.Vecs, value)
		return &repeatChild{MockOperator: colexec.NewMockOperator(), bat: bat, times: times}
	})
	var mu sync.Mutex
	rows, maxArea := 0, 0
	errs := w.consume(t, func(_ int, bat *batch.Batch) {
		mu.Lock()
		defer mu.Unlock()
		rows += bat.RowCount()
		maxArea = max(maxArea, len(bat.Vecs[1].GetArea()))
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, bucketNum*bucketNum*perBucket*times, rows)
	// At most one copy of the value per write: bucketNum producers write each
	// bucket times times. A copy per row would be perBucket times as much.
	require.LessOrEqual(t, maxArea, bucketNum*times*valueLen)
	w.close(t, false, nil)
}

// A stage is allocated once and reused across fills.
func TestStageReusesItsStorage(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 32, proc)
	defer arg.ctr.shufflePool.abort(mp)
	defer arg.freeStages(proc)

	row := newKeyBatch(mp, []int64{1})
	defer row.Clean(mp)
	require.True(t, arg.canStage(row))
	var first *batch.Batch
	for range 20 {
		for range arg.ctr.stageFlushRows + stageWriteRows {
			staged, err := arg.stageRows(1, row, nil, proc)
			require.NoError(t, err)
			require.True(t, staged)
			if arg.stageFull(arg.ctr.stages[1]) {
				break
			}
		}
		stage := arg.ctr.stages[1]
		require.True(t, arg.stageFull(stage))
		if first == nil {
			first = stage
		}
		require.Same(t, first, stage)
		arg.ctr.stageWriting = 1
		arg.stageWritten(proc)
	}
}

// A stage that is the pending write is dropped, not written, once its bucket
// closes, as a wait for pool space can end because of that close.
func TestPendingStageOfClosedBucketIsDropped(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 8, proc)
	sp := arg.ctr.shufflePool
	defer sp.abort(mp)

	small := newKeyBatch(mp, make([]int64, 10))
	defer small.Clean(mp)
	for _, bucket := range []int{1, 2} {
		staged, err := arg.stageRows(bucket, small, nil, proc)
		require.NoError(t, err)
		require.True(t, staged)
	}
	arg.ctr.stageDrain = true
	arg.takeStagedBatch(proc)
	require.Equal(t, 1, arg.ctr.stageWriting)
	require.Same(t, arg.ctr.stages[1], arg.ctr.pendingBat)

	sp.closeConsumer(1, mp)
	arg.releaseClosedStages(proc)
	arg.syncStagedMemory()
	require.Nil(t, arg.ctr.pendingBat)
	require.Equal(t, -1, arg.ctr.stageWriting)
	require.Nil(t, arg.ctr.stages[1])
	require.NotNil(t, arg.ctr.stages[2])
	require.Equal(t, arg.ctr.stagedMemory, sp.current.Load())

	arg.freeStages(proc)
	require.Zero(t, sp.current.Load())
}

// producerWaitsForSpace reports whether a local producer is blocked in its
// select on pool space.
func producerWaitsForSpace() bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "[select") && strings.Contains(g, "(*Shuffle).runLocalProducer(") &&
			!strings.Contains(g, "sendDirectBatch") {
			return true
		}
	}
	return false
}

// A consumer that closes its bucket while the producer waits to write that
// bucket's stage must not end the producer before it writes the other
// buckets' stages.
func TestClosingBucketDuringStageWaitKeepsOtherBuckets(t *testing.T) {
	const bucketNum = 8
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	pool := NewShufflePool(bucketNum, bucketNum, false)
	full := keysForBucket(1, bucketNum, objectio.BlockMaxRows)
	other := keysForBucket(2, bucketNum, 1)
	procs := make([]*process.Process, bucketNum)
	args := make([]*Shuffle, bucketNum)
	for i := range args {
		procs[i] = testutil.NewProcessWithMPool(t, "", mp)
		procs[i].BuildPipelineContext(procs[i].Ctx)
		child := colexec.NewMockOperator()
		if i == 0 {
			// Two full batches for bucket 1 use up its ready credits, one row
			// short of a third leaves a tail, and the last batch stages a row
			// for buckets 1 and 2. Writing bucket 1's stage then waits.
			child.WithBatchs([]*batch.Batch{
				newKeyBatch(mp, full),
				newKeyBatch(mp, full),
				newKeyBatch(mp, full[:len(full)-1]),
				newKeyBatch(mp, []int64{full[0], other[0]}),
			})
		}
		args[i] = newHashShuffle(bucketNum, int32(i), pool, child)
		require.NoError(t, vm.Prepare(args[i], procs[i]))
	}

	rows := make([]int, bucketNum)
	var wg sync.WaitGroup
	for i := range args {
		if i == 1 {
			continue // bucket 1 is never read; it is closed below
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for {
				result, err := vm.Exec(args[i], procs[i])
				require.NoError(t, err)
				if result.Batch == nil || result.Status == vm.ExecStop {
					return
				}
				rows[i] += result.Batch.RowCount()
			}
		}(i)
	}
	require.Eventually(t, producerWaitsForSpace, 10*time.Second, time.Millisecond)
	args[1].Reset(procs[1], false, nil)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("consumers did not finish")
	}
	require.Equal(t, 1, rows[2])

	for i, arg := range args {
		if i != 1 {
			arg.Reset(procs[i], false, nil)
		}
		arg.GetChildren(0).Free(procs[i], false, nil)
		arg.Free(procs[i], false, nil)
		arg.Release()
		procs[i].Free()
	}
	require.Zero(t, mp.CurrNB())
}

// Staging copies each column once more, so a batch wider than
// stageMaxColumns is written directly: its copy would cost more than the
// bucket lock it saves.
func TestStageSkipsWideBatches(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 32, proc)
	defer arg.ctr.shufflePool.abort(mp)

	keys := make([]int64, 2)
	for _, cols := range []int{stageMaxColumns, stageMaxColumns + 1} {
		bat := batch.NewWithSize(cols)
		for c := range cols {
			bat.Vecs[c] = testutil.NewInt64Vector(len(keys), types.T_int64.ToType(), mp, false, nil, keys)
		}
		bat.SetRowCount(len(keys))
		require.Equal(t, cols <= stageMaxColumns, arg.canStage(bat), "cols %d", cols)
		bat.Clean(mp)
	}
}

// The producer writes the stages listed as they filled, and looks at every
// stage only while it drains: a stage that did not change is not looked at
// again.
func TestStagesAreScannedOnlyWhenOneFills(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 8, proc)
	defer arg.ctr.shufflePool.abort(mp)
	defer arg.freeStages(proc)

	row := newKeyBatch(mp, []int64{1})
	defer row.Clean(mp)
	stage := func(bucket int) {
		staged, err := arg.stageRows(bucket, row, nil, proc)
		require.NoError(t, err)
		require.True(t, staged)
	}
	stage(1)
	require.Empty(t, arg.ctr.stagesFull)
	arg.takeStagedBatch(proc)
	require.Nil(t, arg.ctr.pendingBat)

	// A full stage that is not listed is not found.
	for range arg.ctr.stageFlushRows {
		stage(3)
	}
	require.True(t, arg.stageFull(arg.ctr.stages[3]))
	require.Equal(t, []int{3}, arg.ctr.stagesFull) // listed once, as it filled
	arg.ctr.stagesFull = nil
	arg.takeStagedBatch(proc)
	require.Nil(t, arg.ctr.pendingBat)
	arg.ctr.stagesFull = []int{3}
	arg.takeStagedBatch(proc)
	require.Same(t, arg.ctr.stages[3], arg.ctr.pendingBat)
	arg.ctr.pendingBat = nil
	arg.stageWritten(proc)
	arg.takeStagedBatch(proc)
	require.Nil(t, arg.ctr.pendingBat)

	// A hot bucket that fills again is found from the list alone.
	for range 3 {
		for len(arg.ctr.stagesFull) == 0 {
			stage(2)
		}
		arg.takeStagedBatch(proc)
		require.Same(t, arg.ctr.stages[2], arg.ctr.pendingBat)
		arg.ctr.pendingBat = nil
		arg.stageWritten(proc)
		require.Empty(t, arg.ctr.stagesFull)
	}

	arg.ctr.stageDrain = true
	arg.takeStagedBatch(proc)
	require.Same(t, arg.ctr.stages[1], arg.ctr.pendingBat)
	arg.ctr.pendingBat = nil
	arg.ctr.stageWriting = -1
}

// Only fixed-width batches are staged: a varlen value would be copied per
// row twice, for a lock that may not be contended. Admission reads no rows,
// so a NULL row with a stale descriptor is never read.
func TestStageAdmitsFixedWidthOnly(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	arg := stagingShuffle(t, 8, proc)
	defer arg.ctr.shufflePool.abort(mp)

	fixed := newKeyBatch(mp, []int64{1, 2})
	defer fixed.Clean(mp)
	require.True(t, arg.canStage(fixed))

	// A constant column, fixed-width too, is written directly.
	constant, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 2, mp)
	require.NoError(t, err)
	withConst := batch.NewWithSize(2)
	withConst.Vecs[0] = testutil.NewInt64Vector(2, types.T_int64.ToType(), mp, false, nil, []int64{1, 2})
	withConst.Vecs[1] = constant
	withConst.SetRowCount(2)
	defer withConst.Clean(mp)
	require.False(t, arg.canStage(withConst))

	text := batch.NewWithSize(2)
	text.Vecs[0] = testutil.NewInt64Vector(1, types.T_int64.ToType(), mp, false, nil, []int64{1})
	text.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(text.Vecs[1], []byte("short"), false, mp))
	text.SetRowCount(1)
	defer text.Clean(mp)
	require.False(t, arg.canStage(text))
	require.Equal(t, 8, stageWriteSize(fixed, 1))
}
