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
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	moerr "github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/remaplist"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "shuffle"

func (shuffle *Shuffle) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
}

func (shuffle *Shuffle) OpType() vm.OpType {
	return vm.Shuffle
}

// PrepareChildrenProcess creates the process that will execute the local
// Shuffle's child tree. It must exist before vm.Prepare descends into that
// tree, because children may retain the process context in Prepare.
func (shuffle *Shuffle) PrepareChildrenProcess(proc *process.Process) *process.Process {
	if shuffle.DrainAllBuckets || shuffle.GetShufflePool() == nil {
		return proc
	}
	if shuffle.ctr.producerProc == nil {
		parent, _ := process.GetQueryCtxFromProc(proc)
		if parent == nil {
			parent = proc.Ctx
		}
		producerProc := proc.NewNoContextChildProc(0)
		producerProc.Reg = proc.Reg
		producerProc.Session = proc.Session
		producerProc.BuildPipelineContext(parent)
		shuffle.ctr.producerProc = producerProc
	}
	return shuffle.ctr.producerProc
}

func (shuffle *Shuffle) Prepare(proc *process.Process) error {
	if len(shuffle.ShuffleKeyColumns) > 0 &&
		(!shuffle.DrainAllBuckets || shuffle.ShuffleExpr != nil ||
			shuffle.ShuffleType != int32(plan.ShuffleType_Hash) || shuffle.BucketNum < 1) {
		return moerr.NewInternalError(proc.Ctx, "complete-key shuffle requires synchronous hash routing")
	}
	if shuffle.OwnedOutput && (!shuffle.DrainAllBuckets || len(shuffle.ShuffleKeyColumns) == 0 ||
		shuffle.BucketNum > MaxOwnedBuckets || shuffle.OwnedColumnCount < 1 || shuffle.allocationAccount == nil || shuffle.outputAllocation == nil) {
		return moerr.NewInternalError(proc.Ctx, "owned shuffle requires an allocation account and synchronous complete-key routing")
	}
	if shuffle.OpAnalyzer == nil {
		shuffle.OpAnalyzer = process.NewAnalyzer(shuffle.GetIdx(), shuffle.IsFirst, shuffle.IsLast, opName)
	} else {
		shuffle.OpAnalyzer.Reset()
	}

	if shuffle.GetShufflePool() == nil {
		if shuffle.OwnedOutput {
			shuffle.SetShufflePool(NewOwnedShufflePool(shuffle.BucketNum, 1, shuffle.OwnedColumnCount))
		} else {
			shuffle.SetShufflePool(NewShufflePool(shuffle.BucketNum, 1, true))
		}
		shuffle.DrainAllBuckets = true
	}
	if shuffle.OwnedOutput {
		if !shuffle.ctr.shufflePool.ownedOutput || shuffle.ctr.shufflePool.bucketNum != shuffle.BucketNum ||
			shuffle.ctr.shufflePool.ownedColumns != shuffle.OwnedColumnCount {
			return mpool.ErrAllocationAccountMismatch
		}
		outputMP, err := shuffle.outputAllocation.MP(proc.Mp())
		if err != nil {
			return err
		}
		if err := shuffle.ctr.shufflePool.initOwned(proc, outputMP); err != nil {
			return err
		}
		if err := shuffle.ctr.shufflePool.ownedFailure(proc, nil); err != nil {
			return err
		}
		if shuffle.ctr.selectionMetadata == nil {
			// Covers the bounded bucket slices and key-vector references. The
			// row-sized backing arrays are charged directly to the account.
			if uint64(len(shuffle.ShuffleKeyColumns)) > (math.MaxUint64-(4<<10))/16 {
				return shuffle.ctr.shufflePool.ownedFailure(proc, mpool.ErrAllocationAccountInvalid)
			}
			reservation, err := shuffle.ctr.shufflePool.reserveOwnedMemory(proc, 4<<10+uint64(len(shuffle.ShuffleKeyColumns))*16)
			if err != nil {
				return err
			}
			shuffle.ctr.selectionMetadata = reservation
			shuffle.ctr.selectionOffsets = make([]int64, int(shuffle.BucketNum)+1)
		}
	}
	if shuffle.ctr.sels == nil {
		shuffle.ctr.sels = make([][]int64, shuffle.BucketNum)
	}

	if shuffle.ShuffleExpr != nil && shuffle.ctr.exprExec == nil {
		var err error
		shuffle.ctr.exprExec, err = colexec.NewExpressionExecutor(proc, shuffle.ShuffleExpr)
		if err != nil {
			return err
		}
	}
	if !shuffle.ctr.shufflePool.hold() {
		// Preserve cancellation and the primary execution failure for the
		// scope collector; a generic admission error would mask their cause.
		if err := shuffle.ctr.shufflePool.terminalError(); err != nil {
			return err
		}
		if err := process.PipelineContextError(proc.Ctx); err != nil {
			return err
		}
		return moerr.NewInternalError(proc.Ctx, "shuffle pool was aborted before prepare completed")
	}
	shuffle.ctr.held = true
	shuffle.ctr.ending = false
	shuffle.ctr.runtimeFilterHandled = false
	shuffle.ctr.stableStringHash = proc.UsesCompleteStringShuffleHash()
	if !shuffle.DrainAllBuckets {
		shuffle.ctr.producerDone = make(chan struct{})
		shuffle.ctr.directBatches = make(chan directHandoff)
		shuffle.ctr.consumerDone = make(chan struct{})
	}
	return nil
}

func (shuffle *Shuffle) Call(proc *process.Process) (vm.CallResult, error) {
	if !shuffle.DrainAllBuckets {
		return shuffle.callLocal(proc)
	}
	return shuffle.callSynchronous(proc)
}

func (shuffle *Shuffle) callSynchronous(proc *process.Process) (vm.CallResult, error) {
	analyzer := shuffle.OpAnalyzer
	defer func() {
		process.StopAnalyzerWaitDuration(analyzer, shuffle.takeLockWait(), resource.WaitOther)
	}()

	// Put old buf back to pool after cleaning data
	if shuffle.ctr.buf != nil {
		shuffle.ctr.buf.CleanOnlyData()
		shuffle.ctr.shufflePool.putBatchToPool(shuffle.ctr.buf, proc.Mp())
		shuffle.ctr.buf = nil
	}

	getFull := func() *batch.Batch { return shuffle.ctr.shufflePool.getAnyFullBatch(&shuffle.ctr.lockWait) }
	getLast := func() *batch.Batch { return shuffle.ctr.shufflePool.getAnyStoppedBatch(&shuffle.ctr.lockWait) }
	wait := func() {
		defer analyzer.WaitStop(time.Now())
		shuffle.ctr.shufflePool.waitAnyBatchOrEnd(proc)
	}

	for {
		result := vm.NewCallResult()
		if shuffle.ctr.rowMarkPending {
			// SendRowMark: "the list has a row", for bucket 0.
			shuffle.ctr.rowMarkPending = false
			if err := shuffle.handleRuntimeFilter(proc); err != nil {
				return vm.CancelResult, err
			}
			result.Batch = batch.NewListHasRowMark()
			return result, nil
		}
		tmpBat := getFull()
		if tmpBat != nil { // find a full batch
			shuffle.ctr.buf = tmpBat
			if err := shuffle.handleRuntimeFilter(proc); err != nil {
				return vm.CancelResult, err
			}
			result.Batch = tmpBat
			return result, nil
		}

		if shuffle.ctr.pendingBat != nil {
			done, spaceWaiter, err := shuffle.resumePending(proc)
			if err != nil {
				return vm.CancelResult, err
			}
			if done {
				continue
			}

			if tmpBat = getFull(); tmpBat != nil {
				shuffle.ctr.buf = tmpBat
				if err = shuffle.handleRuntimeFilter(proc); err != nil {
					return vm.CancelResult, err
				}
				result.Batch = tmpBat
				return result, nil
			}
			started := time.Now()
			if !shuffle.waitSpace(proc, spaceWaiter) {
				shuffle.ctr.outputWaitTime += time.Since(started)
				return vm.CancelResult, nil
			}
			shuffle.ctr.outputWaitTime += time.Since(started)
			continue
		}

		if shuffle.ctr.shufflePool.allStop() {
			shuffle.ctr.ending = true
			tmpBat = getLast()
			if tmpBat != nil {
				shuffle.ctr.buf = tmpBat
				if err := shuffle.handleRuntimeFilter(proc); err != nil {
					return vm.CancelResult, err
				}
				result.Batch = tmpBat
				return result, nil
			}
			return vm.CancelResult, nil
		}

		if shuffle.ctr.ending {
			started := time.Now()
			wait()
			shuffle.ctr.inputWaitTime += time.Since(started)
			result.Batch = batch.EmptyBatch
			return result, nil
		}

		// do input
		result, err := vm.ChildrenCall(shuffle.GetChildren(0), proc, analyzer)
		if err != nil {
			return result, err
		}
		// Child completion is not shuffle completion: buffered batches may remain.
		result.Status = vm.ExecNext
		bat := result.Batch
		if bat == nil {
			shuffle.ctr.ending = true
			shuffle.stopWritingOnce()
			result.Status = vm.ExecNext
			result.Batch = batch.EmptyBatch
			return result, nil
		} else if bat.Last() {
			return result, nil
		} else if !bat.IsEmpty() {
			if shuffle.SendRowMark && !shuffle.ctr.rowMarkSent {
				shuffle.ctr.rowMarkSent, shuffle.ctr.rowMarkPending = true, true
			}
			bat, err = shuffle.routeBatch(bat, proc)
			if err != nil {
				return result, err
			}
			if bat != nil {
				// can directly send this batch
				if err = shuffle.handleRuntimeFilter(proc); err != nil {
					return vm.CancelResult, err
				}
				return result, nil
			}
		}
	}
}

// waitSpace blocks until the pool has room for the pending batch or is ending.
// It returns false when the pipeline is canceled.
func (shuffle *Shuffle) waitSpace(proc *process.Process, spaceWaiter <-chan struct{}) bool {
	defer shuffle.OpAnalyzer.WaitStop(time.Now())
	select {
	case <-spaceWaiter:
	case <-shuffle.ctr.shufflePool.endingWaiter:
	case <-proc.Ctx.Done():
		return false
	}
	return true
}

// callLocal is the consumer half of the fixed-bucket local exchange. Its
// producer runs independently, so bounded pool writes cannot prevent this
// goroutine from draining its bucket, including when local shuffles nest.
func (shuffle *Shuffle) callLocal(proc *process.Process) (vm.CallResult, error) {
	// ctr.lockWait belongs to the producer goroutine.
	var lockWait time.Duration
	defer func() {
		process.StopAnalyzerWaitDuration(shuffle.OpAnalyzer, lockWait, resource.WaitOther)
	}()
	shuffle.releasePreviousLocalBatch(proc)
	shuffle.startLocalProducer(proc)

	for {
		if bat := shuffle.ctr.shufflePool.getFullBatch(shuffle.CurrentShuffleIdx, &lockWait); bat != nil {
			return shuffle.returnLocalBatch(proc, bat, true)
		}

		if shuffle.ctr.shufflePool.allStop() {
			if err := shuffle.ctr.shufflePool.terminalError(); err != nil {
				return vm.CancelResult, err
			}
			if bat := shuffle.ctr.shufflePool.getStoppedBatch(shuffle.CurrentShuffleIdx, &lockWait); bat != nil {
				return shuffle.returnLocalBatch(proc, bat, true)
			}
			return vm.CancelResult, nil
		}

		started := time.Now()
		handoff, stopped, err := shuffle.waitLocalBatch(proc)
		shuffle.ctr.inputWaitTime += time.Since(started)
		if stopped {
			return vm.CancelResult, err
		}
		if handoff.bat != nil {
			shuffle.ctr.directAck = handoff.ack
			return shuffle.returnLocalBatch(proc, handoff.bat, false)
		}
	}
}

// waitLocalBatch blocks until this bucket has a batch or the pool is ending.
// The producer runs concurrently, so the time spent here is wait time, not
// work of this operator. handoff is empty when the batch is in the pool.
func (shuffle *Shuffle) waitLocalBatch(proc *process.Process) (handoff directHandoff, stopped bool, err error) {
	defer shuffle.OpAnalyzer.WaitStop(time.Now())
	select {
	case handoff = <-shuffle.ctr.directBatches:
	case <-shuffle.ctr.shufflePool.batchWaiters[shuffle.CurrentShuffleIdx]:
	case <-shuffle.ctr.shufflePool.endingWaiters[shuffle.CurrentShuffleIdx]:
	case <-shuffle.ctr.consumerDone:
		return handoff, true, nil
	case <-proc.Ctx.Done():
		return handoff, true, context.Cause(proc.Ctx)
	}
	return handoff, false, nil
}

func (shuffle *Shuffle) returnLocalBatch(proc *process.Process, bat *batch.Batch, fromPool bool) (vm.CallResult, error) {
	shuffle.ctr.buf = bat
	shuffle.ctr.bufFromPool = fromPool
	if err := shuffle.handleRuntimeFilter(proc); err != nil {
		if !fromPool {
			shuffle.ackDirectBatch()
			shuffle.ctr.buf = nil
		}
		return vm.CancelResult, err
	}
	result := vm.NewCallResult()
	result.Batch = bat
	return result, nil
}

func (shuffle *Shuffle) releasePreviousLocalBatch(proc *process.Process) {
	shuffle.ackDirectBatch()
	if shuffle.ctr.buf == nil {
		return
	}
	if shuffle.ctr.bufFromPool {
		shuffle.ctr.buf.CleanOnlyData()
		shuffle.ctr.shufflePool.putBatchToPool(shuffle.ctr.buf, proc.Mp())
	}
	shuffle.ctr.buf = nil
	shuffle.ctr.bufFromPool = false
}

func (shuffle *Shuffle) ackDirectBatch() {
	if shuffle.ctr.directAck != nil {
		close(shuffle.ctr.directAck)
		shuffle.ctr.directAck = nil
	}
}

func (shuffle *Shuffle) startLocalProducer(proc *process.Process) {
	shuffle.ctr.producerOnce.Do(func() {
		producerProc := shuffle.PrepareChildrenProcess(proc)
		shuffle.ctr.producerStarted = true
		shuffle.ctr.shufflePool.registerProducer(shuffle.CurrentShuffleIdx, producerProc.Cancel)
		go shuffle.runLocalProducer(producerProc)
	})
}

func (shuffle *Shuffle) runLocalProducer(proc *process.Process) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err := moerr.ConvertPanic(proc.Ctx, recovered)
			shuffle.ctr.shufflePool.abortWithError(proc.Mp(), err)
		}
		shuffle.freeStages(proc)
		shuffle.stopWritingOnce()
		close(shuffle.ctr.producerDone)
	}()
	shuffle.initStages()

	for {
		if shuffle.ctr.pendingBat == nil && shuffle.ctr.stages != nil {
			shuffle.takeStagedBatch(proc)
		}
		if shuffle.ctr.pendingBat != nil && shuffle.ctr.stages != nil {
			// A wait for space can end because a consumer closed its bucket.
			shuffle.releaseClosedStages(proc)
			shuffle.syncStagedMemory()
			if shuffle.ctr.pendingBat == nil {
				// The pending write was a closed bucket's stage; other stages
				// may still hold rows, so pick the next write again.
				continue
			}
		}
		if shuffle.ctr.pendingBat != nil {
			start := time.Now()
			done, waiter, err := shuffle.flushPending(proc)
			elapsed := time.Since(start)
			shuffle.ctr.routeTime += elapsed
			shuffle.ctr.producerActive += elapsed - shuffle.takeLockWait()
			if err != nil {
				shuffle.failLocalProducer(proc, err)
				return
			}
			if !done {
				started := time.Now()
				select {
				case <-waiter:
				case <-shuffle.ctr.shufflePool.endingWaiter:
					shuffle.ctr.outputWaitTime += time.Since(started)
					return
				case <-proc.Ctx.Done():
					shuffle.ctr.outputWaitTime += time.Since(started)
					return
				}
				shuffle.ctr.outputWaitTime += time.Since(started)
				continue
			}
			if shuffle.ctr.stages != nil {
				shuffle.stageWritten(proc)
			}
			continue
		}
		// Every staged row is in the pool now.
		if last := shuffle.ctr.heldLast; last != nil {
			shuffle.ctr.heldLast = nil
			shuffle.ctr.stageDrain = false
			if !shuffle.sendDirectBatch(proc, last) {
				return
			}
			continue
		}
		if shuffle.ctr.childDone {
			return
		}

		result, err := vm.Exec(shuffle.GetChildren(0), proc)
		if err != nil {
			if proc.Ctx.Err() == nil {
				shuffle.failLocalProducer(proc, err)
			}
			return
		}
		bat := result.Batch
		if bat == nil {
			if shuffle.ctr.stages == nil {
				return
			}
			shuffle.ctr.childDone = true
			shuffle.ctr.stageDrain = true
			continue
		}
		shuffle.ctr.producerRows += int64(bat.RowCount())
		shuffle.ctr.producerSize += int64(bat.Size())
		if bat.Last() {
			if shuffle.ctr.stages != nil {
				// The marker follows the rows staged before it.
				shuffle.ctr.heldLast = bat
				shuffle.ctr.stageDrain = true
				continue
			}
			if !shuffle.sendDirectBatch(proc, bat) {
				return
			}
			continue
		}
		if bat.IsEmpty() {
			continue
		}

		start := time.Now()
		if scan, ok := shuffle.GetChildren(0).(colexec.SkippedGroupKeys); ok {
			if keys := scan.TakeSkippedGroupKeys(); keys != nil {
				shuffle.countSkippedGroups(keys)
				keys.Free(keys.MPool())
			}
		}
		if shuffle.ctr.exprExec != nil {
			bat, err = shuffle.evalAndShuffle(bat, proc)
		} else if shuffle.ShuffleType == int32(plan.ShuffleType_Hash) {
			bat, err = hashShuffle(shuffle, bat, proc)
		} else if shuffle.ShuffleType == int32(plan.ShuffleType_Range) {
			bat, err = rangeShuffle(shuffle, bat, proc)
		}
		elapsed := time.Since(start)
		shuffle.ctr.routeTime += elapsed
		shuffle.ctr.producerActive += elapsed - shuffle.takeLockWait()
		if err != nil {
			shuffle.failLocalProducer(proc, err)
			return
		}
		if bat != nil && !shuffle.sendDirectBatch(proc, bat) {
			return
		}
	}
}

// Staging limits. A stage takes only a small write of a narrow, fixed-width
// batch: at most stageMaxColumns columns, fewer than stageWriteRows rows, and
// at most 1/stageWritesPerLock of the stage's byte limit. Staging copies each
// column once more, so a wider or larger write would cost more than the
// bucket lock it saves; it goes to the pool directly. A stage is written once
// it could not take another small write within stageRows rows or its byte
// limit. The byte limit is a producer's stageProducerBytes shared by its
// buckets, at most stageBytes; below stageMinBytes staging stays off. So the
// stages of a pool hold at most stageProducerBytes of rows per producer (4 MiB
// at 32 producers), and a written stage keeps at most twice its limit in
// capacity, counted in the shuffle's memory. A bucket lock now moves tens to
// hundreds of rows where it moved a few.
const (
	stageMaxColumns    = 4
	stageWritesPerLock = 8
	stageWriteRows     = 64
	stageRows          = 256
	stageBytes         = 16 << 10
	stageMinBytes      = 2 << 10
	stageProducerBytes = 128 << 10
)

// initStages turns staging on when the pool's producers share one write lane
// per bucket (more producers than shuffleProducerTailBlocksPerBucket). A
// filtered input batch then spreads few rows over many buckets, and every
// bucket write took the bucket lock that all producers contend for.
func (shuffle *Shuffle) initStages() {
	sp := shuffle.ctr.shufflePool
	tail := sp.producerBatchMaxRows
	if shuffle.DrainAllBuckets || tail >= objectio.BlockMaxRows || tail < 2*stageWriteRows {
		return
	}
	buckets := len(sp.batchSets)
	limit := min(stageBytes, stageProducerBytes/buckets)
	if limit < stageMinBytes {
		return
	}
	shuffle.ctr.stages = make([]*batch.Batch, buckets)
	shuffle.ctr.stageAllocated = make([]int64, buckets)
	shuffle.ctr.stageFlushRows = min(tail, stageRows) - stageWriteRows
	shuffle.ctr.stageLimit = limit
	shuffle.ctr.stageWriteBytes = limit / stageWritesPerLock
	shuffle.ctr.stageFlushBytes = limit - limit/stageWritesPerLock
	shuffle.ctr.stageWriting = -1
}

// canStage reports whether rows of bat may be staged, in O(columns) and
// without reading rows. A batch wider than stageMaxColumns is written
// directly, and so is one with a varlen column. A constant vector is
// copied into a stage as rows sharing one value; copying those into the pool
// would expand the shared value once per row. A batch with a selection is
// not compacted. Both are written directly, as before staging.
func (shuffle *Shuffle) canStage(bat *batch.Batch) bool {
	if shuffle.ctr.stages == nil || bat.HasSelection() || len(bat.Vecs) > stageMaxColumns {
		return false
	}
	for _, vec := range bat.Vecs {
		if vec == nil || vec.IsConst() {
			return false
		}
		// Fixed-width rows only. A varlen value is copied per row, with its
		// descriptor and any area bytes, so staging copies it twice for a
		// lock that may not even be contended; and its area would grow, and
		// be kept or rebuilt, per column.
		if vec.GetType().IsVarlen() {
			return false
		}
	}
	return true
}

// stageWriteSize returns the bytes rows of bat take in a stage. canStage
// admits fixed-width columns only, so a row takes exactly their widths.
func stageWriteSize(bat *batch.Batch, rows int) int {
	size := 0
	for _, vec := range bat.Vecs {
		size += rows * vec.GetType().TypeSize()
	}
	return size
}

// releaseClosedStages frees the stages of buckets whose consumers have
// closed, before the producer stages or writes more, a stage that is the
// pending write included. It looks at the buckets only when one closed since
// its last look. A closed bucket takes no more rows, so its staged
// rows and capacity have no use.
func (shuffle *Shuffle) releaseClosedStages(proc *process.Process) {
	sp := shuffle.ctr.shufflePool
	closed := sp.closedCount.Load()
	if closed == shuffle.ctr.stageClosedSeen {
		return
	}
	shuffle.ctr.stageClosedSeen = closed
	for bucket, stage := range shuffle.ctr.stages {
		if stage == nil || !sp.bucketClosed(bucket) {
			continue
		}
		if bucket == shuffle.ctr.stageWriting {
			// The pending write is this stage: drop it, unwritten.
			shuffle.ctr.stageWriting = -1
			shuffle.ctr.pendingBat = nil
			shuffle.ctr.pendingPosition = 0
			shuffle.ctr.pendingOffset = 0
			shuffle.ctr.pendingWholeBucket = false
		}
		stage.Clean(proc.Mp())
		shuffle.ctr.stages[bucket] = nil
		shuffle.noteStage(bucket)
	}
}

// stageSmallWrites stages the small bucket writes of bat at ctr.sels and
// removes them from ctr.sels, leaving the others to be written directly. It
// takes no lock and never waits. It reports whether rows remain.
func (shuffle *Shuffle) stageSmallWrites(bat *batch.Batch, proc *process.Process) (remaining bool, err error) {
	sp := shuffle.ctr.shufflePool
	for bucket, sels := range shuffle.ctr.sels {
		if len(sels) == 0 {
			continue
		}
		if !sp.bucketClosed(bucket) {
			staged, err := shuffle.stageRows(bucket, bat, sels, proc)
			if err != nil {
				return remaining, err
			}
			if !staged {
				remaining = true
				continue
			}
		}
		shuffle.ctr.sels[bucket] = sels[:0]
	}
	return remaining, nil
}

// stageRows copies the rows of bat at sels, or all of them when sels is nil,
// into the stage of bucket. It stages nothing and reports false for a write
// that is not small, or for rows whose columns differ from those already
// staged; the caller writes those directly.
func (shuffle *Shuffle) stageRows(bucket int, bat *batch.Batch, sels []int64, proc *process.Process) (bool, error) {
	rows := len(sels)
	if sels == nil {
		rows = bat.RowCount()
	}
	if rows >= stageWriteRows {
		return false, nil
	}
	if stageWriteSize(bat, rows) > shuffle.ctr.stageWriteBytes {
		return false, nil
	}
	mp := proc.Mp()
	stage := shuffle.ctr.stages[bucket]
	if stage != nil && !sameColumns(stage, bat) {
		if stage.RowCount() > 0 {
			return false, nil
		}
		stage.Clean(mp)
		stage = nil
	}
	if stage == nil {
		var err error
		if stage, err = shuffle.newStage(bat, mp); err != nil {
			return false, err
		}
		shuffle.ctr.stages[bucket] = stage
	}
	defer shuffle.noteStage(bucket)
	wasFull := stage.RowCount() > 0 && shuffle.stageFull(stage)
	for i, vec := range stage.Vecs {
		var err error
		if sels == nil {
			err = vec.UnionBatch(bat.Vecs[i], 0, rows, nil, mp)
		} else {
			err = vec.Union(bat.Vecs[i], sels, mp)
		}
		if err != nil {
			return false, err
		}
		vec.SetSorted(false)
	}
	stage.AddRowCount(rows)
	if !wasFull && shuffle.stageFull(stage) {
		shuffle.ctr.stagesFull = append(shuffle.ctr.stagesFull, bucket)
	}
	return true, nil
}

// stageFull reports whether stage may not take another small write.
func (shuffle *Shuffle) stageFull(stage *batch.Batch) bool {
	return stage.RowCount() >= shuffle.ctr.stageFlushRows || stage.Size() >= shuffle.ctr.stageFlushBytes
}

// newStage returns an empty stage for rows of bat. Its fixed-width storage
// is allocated once for the rows the stage takes before it is written, at
// most its byte limit, rather than grown through several allocations.
func (shuffle *Shuffle) newStage(bat *batch.Batch, mp *mpool.MPool) (*batch.Batch, error) {
	rowBytes := 0
	for _, vec := range bat.Vecs {
		rowBytes += vec.GetType().TypeSize()
	}
	rows := shuffle.ctr.stageFlushRows + stageWriteRows
	if rowBytes > 0 {
		rows = min(rows, shuffle.ctr.stageLimit/rowBytes)
	}
	stage := batch.NewWithSize(len(bat.Vecs))
	for i, vec := range bat.Vecs {
		stage.Vecs[i] = vector.NewVec(*vec.GetType(), mp)
		if err := stage.Vecs[i].PreExtend(rows, mp); err != nil {
			stage.Clean(mp)
			return nil, err
		}
	}
	return stage, nil
}

// sameColumns reports whether rows of bat can be appended to stage.
func sameColumns(stage, bat *batch.Batch) bool {
	if len(stage.Vecs) != len(bat.Vecs) {
		return false
	}
	for i, vec := range stage.Vecs {
		if *vec.GetType() != *bat.Vecs[i].GetType() {
			return false
		}
	}
	return true
}

// takeStagedBatch makes the next stage to write the pending batch: one that
// filled, from the buckets stageRows listed as they filled, or, while
// draining, any nonempty one, visited round robin. Unchanged stages are not
// looked at again.
func (shuffle *Shuffle) takeStagedBatch(proc *process.Process) {
	if len(shuffle.ctr.stagesFull) == 0 && !shuffle.ctr.stageDrain {
		return
	}
	shuffle.releaseClosedStages(proc)
	shuffle.syncStagedMemory()
	stages := shuffle.ctr.stages
	for len(shuffle.ctr.stagesFull) > 0 {
		last := len(shuffle.ctr.stagesFull) - 1
		bucket := shuffle.ctr.stagesFull[last]
		shuffle.ctr.stagesFull = shuffle.ctr.stagesFull[:last]
		// A listed stage may have been freed since, its bucket closed.
		if stage := stages[bucket]; stage != nil && stage.RowCount() > 0 {
			shuffle.writeStage(bucket)
			return
		}
	}
	if !shuffle.ctr.stageDrain {
		return
	}
	for range len(stages) {
		bucket := shuffle.ctr.stageCursor
		if shuffle.ctr.stageCursor++; shuffle.ctr.stageCursor == len(stages) {
			shuffle.ctr.stageCursor = 0
		}
		if stage := stages[bucket]; stage != nil && stage.RowCount() > 0 {
			shuffle.writeStage(bucket)
			return
		}
	}
}

// writeStage makes the stage of bucket the pending batch.
func (shuffle *Shuffle) writeStage(bucket int) {
	stage := shuffle.ctr.stages[bucket]
	shuffle.ctr.stageWriting = bucket
	shuffle.ctr.pendingBat = stage
	shuffle.ctr.pendingPosition = bucket
	shuffle.ctr.pendingOffset = 0
	shuffle.ctr.pendingWholeBucket = true
}

// stageWritten empties the stage just written, keeping its vectors' capacity
// for the bucket's next rows, or frees it when that capacity is more than
// twice the stage's limit. Allocating a stage per fill would cost more than
// the bucket lock it saves.
func (shuffle *Shuffle) stageWritten(proc *process.Process) {
	bucket := shuffle.ctr.stageWriting
	if bucket < 0 {
		return
	}
	shuffle.ctr.stageWriting = -1
	stage := shuffle.ctr.stages[bucket]
	if stage.Allocated() > 2*shuffle.ctr.stageLimit {
		stage.Clean(proc.Mp())
		shuffle.ctr.stages[bucket] = nil
	} else {
		stage.CleanOnlyData()
	}
	shuffle.noteStage(bucket)
	shuffle.syncStagedMemory()
}

// noteStage records the stage of bucket's current allocation, for
// syncStagedMemory to count.
func (shuffle *Shuffle) noteStage(bucket int) {
	var allocated int64
	if stage := shuffle.ctr.stages[bucket]; stage != nil {
		allocated = int64(stage.Allocated())
	}
	shuffle.ctr.stagedMemory += allocated - shuffle.ctr.stageAllocated[bucket]
	shuffle.ctr.stageAllocated[bucket] = allocated
}

// syncStagedMemory counts the producer's stages in the pool's memory, once
// per call rather than once per stage change, so the shuffle's reported peak
// includes them.
func (shuffle *Shuffle) syncStagedMemory() {
	if delta := shuffle.ctr.stagedMemory - shuffle.ctr.stagedCounted; delta != 0 {
		shuffle.ctr.shufflePool.addMemory(delta)
		shuffle.ctr.stagedCounted = shuffle.ctr.stagedMemory
	}
}

// freeStages frees every stage, written or not. The producer calls it as it
// ends, so a canceled or failed producer leaves nothing behind.
func (shuffle *Shuffle) freeStages(proc *process.Process) {
	if shuffle.ctr.stages == nil {
		return
	}
	if shuffle.ctr.stageWriting >= 0 {
		shuffle.ctr.pendingBat = nil
	}
	for _, stage := range shuffle.ctr.stages {
		if stage != nil {
			stage.Clean(proc.Mp())
		}
	}
	shuffle.ctr.shufflePool.addMemory(-shuffle.ctr.stagedCounted)
	shuffle.ctr.stages = nil
	shuffle.ctr.stageAllocated = nil
	shuffle.ctr.stagedMemory = 0
	shuffle.ctr.stagedCounted = 0
	shuffle.ctr.stageWriting = -1
	shuffle.ctr.stageCursor = 0
	shuffle.ctr.stageDrain = false
	shuffle.ctr.stagesFull = nil
	shuffle.ctr.stageClosedSeen = 0
	shuffle.ctr.childDone = false
	shuffle.ctr.heldLast = nil
}

func (shuffle *Shuffle) sendDirectBatch(proc *process.Process, bat *batch.Batch) bool {
	ack := make(chan struct{})
	handoff := directHandoff{bat: bat, ack: ack}
	started := time.Now()
	defer func() { shuffle.ctr.outputWaitTime += time.Since(started) }()
	select {
	case shuffle.ctr.directBatches <- handoff:
	case <-shuffle.ctr.consumerDone:
		return true
	case <-shuffle.ctr.shufflePool.endingWaiter:
		return false
	case <-proc.Ctx.Done():
		return false
	}

	select {
	case <-ack:
		return true
	case <-shuffle.ctr.consumerDone:
		return true
	case <-shuffle.ctr.shufflePool.endingWaiter:
		return false
	case <-proc.Ctx.Done():
		return false
	}
}

// Routing timers belong to the caller performing the work (the producer for
// a fixed-bucket shuffle), not to the consumer's Call interval.
func (shuffle *Shuffle) routeBatch(bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	started := time.Now()
	defer func() { shuffle.ctr.routeTime += time.Since(started) }()
	if len(shuffle.ShuffleKeyColumns) > 0 {
		return shuffle.shuffleCompleteKey(bat, proc)
	}
	if shuffle.ctr.exprExec != nil {
		return shuffle.evalAndShuffle(bat, proc)
	}
	switch shuffle.ShuffleType {
	case int32(plan.ShuffleType_Hash):
		return hashShuffle(shuffle, bat, proc)
	case int32(plan.ShuffleType_Range):
		return rangeShuffle(shuffle, bat, proc)
	default:
		return bat, nil
	}
}

// Initial pool writes are part of routeBatch. Only retries are measured here,
// so the same work is not counted twice.
func (shuffle *Shuffle) resumePending(proc *process.Process) (bool, <-chan struct{}, error) {
	started := time.Now()
	defer func() { shuffle.ctr.routeTime += time.Since(started) }()
	return shuffle.flushPending(proc)
}

func (shuffle *Shuffle) failLocalProducer(proc *process.Process, err error) {
	shuffle.ctr.shufflePool.abortWithError(proc.Mp(), err)
}

func (shuffle *Shuffle) stopWritingOnce() {
	// Only a successfully admitted holder may publish pool completion.
	if !shuffle.ctr.held || shuffle.ctr.writingStopped || shuffle.ctr.shufflePool == nil {
		return
	}
	shuffle.ctr.writingStopped = true
	shuffle.ctr.shufflePool.stopWriting()
}

func (shuffle *Shuffle) flushPending(proc *process.Process) (bool, <-chan struct{}, error) {
	nextBucket, nextOffset, waiter, done, err := shuffle.ctr.shufflePool.tryWriteMode(
		shuffle.ctr.pendingBat,
		shuffle.ctr.sels,
		shuffle.CurrentShuffleIdx,
		shuffle.ctr.pendingPosition,
		shuffle.ctr.pendingOffset,
		shuffle.ctr.pendingWholeBucket,
		&shuffle.ctr.lockWait,
		proc,
	)
	shuffle.ctr.pendingPosition = nextBucket
	shuffle.ctr.pendingOffset = nextOffset
	if done || err != nil {
		shuffle.ctr.pendingBat = nil
		shuffle.ctr.pendingPosition = 0
		shuffle.ctr.pendingOffset = 0
		shuffle.ctr.pendingWholeBucket = false
	}
	return done, waiter, err
}

// takeLockWait returns the time added to ctr.lockWait since the last call.
func (shuffle *Shuffle) takeLockWait() time.Duration {
	wait := shuffle.ctr.lockWait
	shuffle.ctr.lockWait = 0
	return wait
}

var _ colexec.SkippedGroupCounter = (*Shuffle)(nil)

// TakeSkippedGroups implements colexec.SkippedGroupCounter for the bucket of this
// consumer.
func (shuffle *Shuffle) TakeSkippedGroups() int64 {
	pool := shuffle.ctr.shufflePool
	if pool == nil || int(shuffle.CurrentShuffleIdx) >= len(pool.skippedGroups) {
		return 0
	}
	// Mostly there is nothing: do not write to a shared cache line then.
	if skipped := &pool.skippedGroups[shuffle.CurrentShuffleIdx]; skipped.Load() != 0 {
		return skipped.Swap(0)
	}
	return 0
}

// countSkippedGroups counts the groups that the scan dropped for the buckets
// they belong to. It routes their keys as it routes rows, and it runs before
// the rows of their batch are published: with a row, a bucket's consumer can
// also take the count of all groups dropped before it.
func (shuffle *Shuffle) countSkippedGroups(keys *vector.Vector) {
	if keys.Length() == 0 {
		return
	}
	partition := bucketSelections{sels: shuffle.clearSels()}
	if shuffle.ShuffleType == int32(plan.ShuffleType_Range) {
		rangeShuffleVec(shuffle, &partition, keys)
	} else {
		getShuffledSelsByHashWithoutNull(shuffle, keys, &partition)
	}
	counts := shuffle.ctr.shufflePool.skippedGroups
	if !partition.mixed {
		counts[partition.first].Add(int64(keys.Length()))
		return
	}
	for bucket, sels := range partition.sels {
		if len(sels) > 0 {
			counts[bucket].Add(int64(len(sels)))
		}
	}
}

func (shuffle *Shuffle) enqueueBySels(bat *batch.Batch, proc *process.Process) error {
	if shuffle.ctr.stages != nil {
		shuffle.releaseClosedStages(proc)
		if shuffle.canStage(bat) {
			remaining, err := shuffle.stageSmallWrites(bat, proc)
			shuffle.syncStagedMemory()
			if err != nil || !remaining {
				return err
			}
		}
		shuffle.syncStagedMemory()
	}
	shuffle.ctr.pendingBat = bat
	shuffle.ctr.pendingPosition = 0
	shuffle.ctr.pendingOffset = 0
	_, _, err := shuffle.flushPending(proc)
	return err
}

// bucketSelections defers identity indices until a row differs from the first
// bucket. The source rows are visited in order and are never re-evaluated.
type bucketSelections struct {
	sels  [][]int64
	first uint64
	mixed bool
}

func (s *bucketSelections) startMixed(row int) {
	prefix := slices.Grow(s.sels[s.first], row)
	prefix = prefix[:row]
	for i := range prefix {
		prefix[i] = int64(i)
	}
	s.sels[s.first] = prefix
	s.mixed = true
}

// shuffleCompleteKey uses the same canonical partition hash as Group spill.
// Hash collisions only co-locate tuples: the receiving Group still compares
// every equality key. Borrowed vectors never outlive the call.
func (shuffle *Shuffle) shuffleCompleteKey(bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	if shuffle.OwnedOutput && len(bat.Vecs) != shuffle.OwnedColumnCount {
		return nil, moerr.NewInternalError(proc.Ctx, "owned shuffle input schema changed")
	}
	if len(shuffle.ctr.keyVectors) != len(shuffle.ShuffleKeyColumns) {
		shuffle.ctr.keyVectors = make([]*vector.Vector, len(shuffle.ShuffleKeyColumns))
	}
	defer clear(shuffle.ctr.keyVectors)
	for i, col := range shuffle.ShuffleKeyColumns {
		if col < 0 || int(col) >= len(bat.Vecs) || bat.Vecs[col] == nil ||
			bat.Vecs[col].Length() != bat.RowCount() {
			return nil, moerr.NewInternalError(proc.Ctx, "invalid complete-key shuffle column")
		}
		shuffle.ctr.keyVectors[i] = bat.Vecs[col]
	}
	hashes, err := shuffle.hashScratch(bat.RowCount(), proc)
	if err != nil {
		return nil, err
	}
	keycodec.ComputeXXHash(shuffle.ctr.keyVectors, hashes, 0)
	if shuffle.OwnedOutput {
		return nil, shuffle.enqueueOwnedKey(bat, hashes, proc)
	}
	return shuffle.routeHashes(bat, hashes, proc)
}

func (shuffle *Shuffle) hashScratch(rows int, proc *process.Process) ([]uint64, error) {
	hashMP := proc.Mp()
	if shuffle.OwnedOutput {
		var err error
		if hashMP, err = shuffle.outputAllocation.MP(proc.Mp()); err != nil {
			return nil, err
		}
	}
	if shuffle.ctr.keyHashes != nil && shuffle.ctr.keyHashesMP != hashMP {
		shuffle.ctr.keyHashes.Free(shuffle.ctr.keyHashesMP)
		shuffle.ctr.keyHashes, shuffle.ctr.keyHashesMP = nil, nil
	}
	if shuffle.ctr.keyHashes == nil {
		shuffle.ctr.keyHashes = vector.NewVec(types.T_uint64.ToType(), hashMP)
		shuffle.ctr.keyHashesMP = hashMP
	}
	shuffle.ctr.keyHashes.SetLength(0)
	if err := shuffle.ctr.keyHashes.PreExtend(rows, hashMP); err != nil {
		return nil, err
	}
	shuffle.ctr.keyHashes.SetLength(rows)
	return vector.MustFixedColNoTypeCheck[uint64](shuffle.ctr.keyHashes), nil
}

// Limit the extra 8 bytes to 10% of the variable payload.
const minGroupKeyBytes = 80

// GroupHashes reports the hash domain even when this batch has no hashes.
// The first producer to route data fixes the domain for the entire exchange.
// A receiver can see a different first batch, including an uncarried one.
func (shuffle *Shuffle) GroupHashes(bat *batch.Batch) ([]uint64, bool) {
	if shuffle.GroupInputCols == 0 || shuffle.ctr.shufflePool.groupHashMode.Load() != groupHashPortable {
		return nil, false
	}
	if len(bat.Vecs) != shuffle.GroupInputCols+1 {
		return nil, true
	}
	return vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[shuffle.GroupInputCols]), true
}

// Use a private view so the child retains its original schema. Pending writes
// and direct handoff both finish before the producer reads its next batch.
func (shuffle *Shuffle) shuffleGroupKey(bat *batch.Batch, key *vector.Vector, proc *process.Process) (*batch.Batch, error) {
	hashes, err := shuffle.hashScratch(bat.RowCount(), proc)
	if err != nil {
		return nil, err
	}
	values, area := vector.MustVarlenaRawData(key)
	payload := 0
	hasNull := key.HasNull()
	for i := range hashes {
		hashes[i] = 0
		if !hasNull || !key.IsNull(uint64(i)) {
			value := values[i].GetByteSlice(area)
			payload += len(value)
			hashes[i] = hashtable.StableBytesHash(value)
		}
	}
	// A sliced vector can retain a much larger backing area.
	if !shuffle.ctr.shufflePool.useGroupHash(payload >= minGroupKeyBytes*bat.RowCount()) {
		return shuffle.routeHashes(bat, hashes, proc)
	}
	if shuffle.ctr.groupInput == nil {
		shuffle.ctr.groupInput = batch.NewWithSize(len(bat.Vecs) + 1)
	}
	view := shuffle.ctr.groupInput
	copy(view.Vecs, bat.Vecs)
	view.Vecs[len(bat.Vecs)] = shuffle.ctr.keyHashes
	view.SetRowCount(bat.RowCount())
	return shuffle.routeHashes(view, hashes, proc)
}

func (shuffle *Shuffle) routeHashes(bat *batch.Batch, hashes []uint64, proc *process.Process) (*batch.Batch, error) {
	partition := bucketSelections{sels: shuffle.clearSels()}
	if len(hashes) > 0 {
		buckets := uint64(shuffle.BucketNum)
		partition.first = hashes[0] % buckets
		for row := 1; row < len(hashes); row++ {
			bucket := hashes[row] % buckets
			if bucket == partition.first {
				continue
			}
			partition.startMixed(row)
			partition.sels[bucket] = append(partition.sels[bucket], int64(row))
			for row++; row < len(hashes); row++ {
				bucket = hashes[row] % buckets
				partition.sels[bucket] = append(partition.sels[bucket], int64(row))
			}
			break
		}
	}
	if !partition.mixed && bat.RowCount() > 0 {
		return shuffle.routeSingleBucket(bat, int32(partition.first), proc)
	}
	return nil, shuffle.enqueueBySels(bat, proc)
}

// enqueueOwnedKey builds bucket views in a single charged row-index buffer
// with the shared counting sort. It overwrites hashes with bucket numbers.
// The input and these views remain live until flushPending finishes.
func (shuffle *Shuffle) enqueueOwnedKey(bat *batch.Batch, hashes []uint64, proc *process.Process) error {
	rows := bat.RowCount()
	if rows > math.MaxInt32 {
		return moerr.NewInternalError(proc.Ctx, "complete-key shuffle batch exceeds index range")
	}
	buckets := uint64(shuffle.BucketNum)
	if rows > 0 {
		// Replace each hash with its bucket, noting whether any row leaves the
		// first row's bucket.
		first := hashes[0] % buckets
		var diff uint64
		for i, hash := range hashes {
			bucket := hash % buckets
			hashes[i] = bucket
			diff |= bucket ^ first
		}
		if diff == 0 {
			return shuffle.enqueueWholeBucket(bat, int32(first), proc)
		}
	}
	if cap(shuffle.ctr.selectionBacking) < rows {
		next, err := mpool.MakeSliceAccounted[int64](rows, proc.Mp(), shuffle.allocationAccount, mpool.AllocationOwnerSet, 13)
		if err != nil {
			return err
		}
		if shuffle.ctr.selectionBacking != nil {
			mpool.FreeSlice(proc.Mp(), shuffle.ctr.selectionBacking)
		}
		shuffle.ctr.selectionBacking = next
	}
	backing := shuffle.ctr.selectionBacking[:rows]
	offs := shuffle.ctr.selectionOffsets
	if err := remaplist.SplitBuckets(hashes, backing, offs); err != nil {
		return err
	}
	for i := range shuffle.ctr.sels {
		start, end := offs[i], offs[i+1]
		shuffle.ctr.sels[i] = backing[start:end:end]
	}
	// Even a single bucket is copied, so the borrowed input is never relabelled
	// or retained as an accounted output.
	return shuffle.enqueueBySels(bat, proc)
}

// evalAndShuffle evaluates the ShuffleExpr on the batch, computes shuffle bucket assignments,
// and either returns the batch directly (single bucket) or splits it into the shuffle pool.
// The original batch is NOT modified — the expression result is used only for hashing.
func (shuffle *Shuffle) evalAndShuffle(bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	vec, err := shuffle.ctr.exprExec.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		return nil, err
	}

	if shuffle.nullKeyCopyPending(vec) {
		return shuffle.routeWithNullKeyCopy(bat, vec, true, proc)
	}
	if vec.IsConstNull() {
		return shuffle.routeSingleBucket(bat, 0, proc)
	}
	if vec.IsConst() {
		var shuffleIdx uint64
		if shuffle.ShuffleType == int32(plan.ShuffleType_Range) {
			shuffleIdx = rangeShuffleConstVec(shuffle, vec)
		} else {
			shuffleIdx = shuffleConstVectorByHash(shuffle, vec)
		}
		return shuffle.routeSingleBucket(bat, int32(shuffleIdx), proc)
	}

	partition := bucketSelections{sels: shuffle.clearSels()}
	if shuffle.ShuffleType == int32(plan.ShuffleType_Range) {
		rangeShuffleVec(shuffle, &partition, vec)
	} else {
		if vec.HasNull() {
			getShuffledSelsByHashWithNull(shuffle, vec, &partition)
		} else {
			getShuffledSelsByHashWithoutNull(shuffle, vec, &partition)
		}
	}

	if !partition.mixed && bat.RowCount() > 0 {
		return shuffle.routeSingleBucket(bat, int32(partition.first), proc)
	}

	err = shuffle.enqueueBySels(bat, proc)
	return nil, err
}

// nullKeyCopyPending reports whether this batch carries the producer's first
// row with a NULL key, which CopyNullKey sends to every bucket. A batch costs
// one flag test once the row is sent, and one NULL test before.
func (shuffle *Shuffle) nullKeyCopyPending(key *vector.Vector) bool {
	if !shuffle.CopyNullKey || shuffle.ctr.nullKeySent || key.Length() == 0 {
		return false
	}
	// Within the logical length: a vector shortened by SetLength (LIMIT) may
	// keep NULL bits past it.
	return key.IsConstNull() ||
		!key.IsConst() && key.GetNulls().GetBitmap().CountRange(0, uint64(key.Length())) > 0
}

// routeWithNullKeyCopy routes one batch by row lists, as the ordinary mixed
// route does, and adds its first NULL-key row to every bucket.
func (shuffle *Shuffle) routeWithNullKeyCopy(bat *batch.Batch, key *vector.Vector, byExpr bool, proc *process.Process) (*batch.Batch, error) {
	rows := bat.RowCount()
	partition := bucketSelections{sels: shuffle.clearSels()}
	rangeMode := shuffle.ShuffleType == int32(plan.ShuffleType_Range)
	switch {
	case key.IsConstNull():
		partition.first = 0
	case key.IsConst() && rangeMode:
		partition.first = rangeShuffleConstVec(shuffle, key)
	case key.IsConst():
		partition.first = shuffleConstVectorByHash(shuffle, key)
	case rangeMode && byExpr:
		rangeShuffleVec(shuffle, &partition, key)
	case rangeMode && key.HasNull():
		getShuffledSelsByRangeWithNull(shuffle, bat, &partition)
	case rangeMode:
		getShuffledSelsByRangeWithoutNull(shuffle, bat, &partition)
	case key.HasNull():
		getShuffledSelsByHashWithNull(shuffle, key, &partition)
	default:
		getShuffledSelsByHashWithoutNull(shuffle, key, &partition)
	}
	if !partition.mixed {
		partition.startMixed(rows)
	}
	null := int64(-1)
	if key.IsConstNull() {
		null = 0
	} else {
		for row := 0; row < rows; row++ {
			if key.GetNulls().Contains(uint64(row)) {
				null = int64(row)
				break
			}
		}
	}
	if null < 0 {
		return nil, shuffle.enqueueBySels(bat, proc)
	}
	for bucket, sels := range partition.sels {
		if at, found := slices.BinarySearch(sels, null); !found {
			partition.sels[bucket] = slices.Insert(sels, at, null)
		}
	}
	shuffle.ctr.nullKeySent = true
	return nil, shuffle.enqueueBySels(bat, proc)
}

func (shuffle *Shuffle) routeSingleBucket(bat *batch.Batch, shuffleIdx int32, proc *process.Process) (*batch.Batch, error) {
	bat.ShuffleIDX = shuffleIdx
	if shuffle.DrainAllBuckets || shuffleIdx == shuffle.CurrentShuffleIdx {
		return bat, nil
	}
	err := shuffle.enqueueWholeBucket(bat, shuffleIdx, proc)
	return nil, err
}

func (shuffle *Shuffle) enqueueWholeBucket(bat *batch.Batch, shuffleIdx int32, proc *process.Process) error {
	if shuffle.ctr.stages != nil {
		shuffle.releaseClosedStages(proc)
		if shuffle.canStage(bat) && !shuffle.ctr.shufflePool.bucketClosed(int(shuffleIdx)) {
			staged, err := shuffle.stageRows(int(shuffleIdx), bat, nil, proc)
			shuffle.syncStagedMemory()
			if err != nil || staged {
				return err
			}
		}
		shuffle.syncStagedMemory()
	}
	shuffle.ctr.pendingBat = bat
	shuffle.ctr.pendingPosition = int(shuffleIdx)
	shuffle.ctr.pendingOffset = 0
	shuffle.ctr.pendingWholeBucket = true
	_, _, err := shuffle.flushPending(proc)
	return err
}

func (shuffle *Shuffle) handleRuntimeFilter(proc *process.Process) error {
	if shuffle.ctr.runtimeFilterHandled || shuffle.RuntimeFilterSpec == nil {
		return nil
	}
	receiver := message.NewMessageReceiver(
		[]int32{shuffle.RuntimeFilterSpec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		proc.GetMessageBoard())
	msgs, ctxDone, err := receiver.ReceiveMessage(true, proc.Ctx)
	if ctxDone {
		shuffle.ctr.runtimeFilterHandled = true
		return nil
	}
	if err != nil {
		return err
	}
	for i := range msgs {
		msg, ok := msgs[i].(message.RuntimeFilterMessage)
		if !ok {
			continue
		}
		if msg.Typ == message.RuntimeFilter_PASS || msg.Typ == message.RuntimeFilter_DROP {
			shuffle.ctr.runtimeFilterHandled = true
		}
	}
	return nil
}

func (shuffle *Shuffle) clearSels() [][]int64 {
	for i := range shuffle.ctr.sels {
		if len(shuffle.ctr.sels[i]) > 0 {
			shuffle.ctr.sels[i] = shuffle.ctr.sels[i][:0]
		}
	}
	return shuffle.ctr.sels
}

// shuffleConstVectorByHash returns the bucket of a constant key vector.
func shuffleConstVectorByHash(ap *Shuffle, groupByVec *vector.Vector) uint64 {
	lenRegs := uint64(ap.BucketNum)
	// typeswitch:partial decimal256 has no numeric hash; it takes the raw-byte default in every vector shape
	switch groupByVec.GetType().Oid {
	case types.T_int64:
		groupByCol := vector.MustFixedColNoTypeCheck[int64](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_int32:
		groupByCol := vector.MustFixedColNoTypeCheck[int32](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_int16:
		groupByCol := vector.MustFixedColNoTypeCheck[int16](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_uint64:
		groupByCol := vector.MustFixedColNoTypeCheck[uint64](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_uint32:
		groupByCol := vector.MustFixedColNoTypeCheck[uint32](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_uint16:
		groupByCol := vector.MustFixedColNoTypeCheck[uint16](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_decimal64:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Decimal64](groupByVec)
		return routing.SimpleInt64HashToRange(uint64(groupByCol[0]), lenRegs)
	case types.T_decimal128:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Decimal128](groupByVec)
		return routing.SimpleInt64HashToRange(decimal128Hash(groupByCol[0]), lenRegs)
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_datalink:
		groupByCol, area := vector.MustVarlenaRawData(groupByVec)
		return stringHashToRangeForType(ap, *groupByVec.GetType(), groupByCol[0].GetByteSlice(area), lenRegs)
	case types.T_uuid:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Uuid](groupByVec)
		return routing.SimpleInt64HashToRange(uuidHash(groupByCol[0]), lenRegs)
	default:
		if !vector.SupportsAny(groupByVec.GetType().Oid) {
			panic("unsupported shuffle type, wrong plan!") //something got wrong here!
		}
		return stringHashToRange(ap, groupByVec.GetRawBytesAt(0), lenRegs)
	}
}

// getShuffledSelsByHashWithNull routes the rows of a key vector with NULLs.
func getShuffledSelsByHashWithNull(ap *Shuffle, groupByVec *vector.Vector, partition *bucketSelections) {
	lenRegs := uint64(ap.BucketNum)
	// typeswitch:partial decimal256 has no numeric hash; it takes the raw-byte default in every vector shape
	switch groupByVec.GetType().Oid {
	case types.T_int64:
		groupByCol := vector.MustFixedColNoTypeCheck[int64](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_int32:
		groupByCol := vector.MustFixedColNoTypeCheck[int32](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_int16:
		groupByCol := vector.MustFixedColNoTypeCheck[int16](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_uint64:
		groupByCol := vector.MustFixedColNoTypeCheck[uint64](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_uint32:
		groupByCol := vector.MustFixedColNoTypeCheck[uint32](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_uint16:
		groupByCol := vector.MustFixedColNoTypeCheck[uint16](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_datalink:
		groupByCol, area := vector.MustVarlenaRawData(groupByVec)
		appendStringHashBuckets(ap, partition, groupByVec, groupByCol, area, lenRegs, true)
	case types.T_decimal64:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Decimal64](groupByVec)
		partitionNullableIntegerHash(groupByCol, lenRegs, groupByVec, partition)
	case types.T_decimal128:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Decimal128](groupByVec)
		{
			routingRows := len(groupByCol)
			if routingRows > 0 {
				var routedBucket uint64
				{
					row := 0
					v := groupByCol[row]

					var regIndex uint64 = 0
					if !groupByVec.IsNull(uint64(row)) {
						regIndex = routing.SimpleInt64HashToRange(decimal128Hash(v), lenRegs)
					}
					routedBucket = regIndex

				}
				firstBucket := routedBucket
				partition.first = firstBucket
				row := 1
				for ; row < routingRows; row++ {
					v := groupByCol[row]

					var regIndex uint64 = 0
					if !groupByVec.IsNull(uint64(row)) {
						regIndex = routing.SimpleInt64HashToRange(decimal128Hash(v), lenRegs)
					}
					routedBucket = regIndex

					if routedBucket != firstBucket {
						break
					}
				}
				if row < routingRows {
					partition.startMixed(row)
					sels := partition.sels
					sels[routedBucket] = append(sels[routedBucket], int64(row))
					for row++; row < routingRows; row++ {
						v := groupByCol[row]

						var regIndex uint64 = 0
						if !groupByVec.IsNull(uint64(row)) {
							regIndex = routing.SimpleInt64HashToRange(decimal128Hash(v), lenRegs)
						}
						routedBucket = regIndex

						sels[routedBucket] = append(sels[routedBucket], int64(row))
					}
				}
			}
		}
	case types.T_uuid:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Uuid](groupByVec)
		{
			routingRows := len(groupByCol)
			if routingRows > 0 {
				var routedBucket uint64
				{
					row := 0
					v := groupByCol[row]

					var regIndex uint64 = 0
					if !groupByVec.IsNull(uint64(row)) {
						regIndex = routing.SimpleInt64HashToRange(uuidHash(v), lenRegs)
					}
					routedBucket = regIndex

				}
				firstBucket := routedBucket
				partition.first = firstBucket
				row := 1
				for ; row < routingRows; row++ {
					v := groupByCol[row]

					var regIndex uint64 = 0
					if !groupByVec.IsNull(uint64(row)) {
						regIndex = routing.SimpleInt64HashToRange(uuidHash(v), lenRegs)
					}
					routedBucket = regIndex

					if routedBucket != firstBucket {
						break
					}
				}
				if row < routingRows {
					partition.startMixed(row)
					sels := partition.sels
					sels[routedBucket] = append(sels[routedBucket], int64(row))
					for row++; row < routingRows; row++ {
						v := groupByCol[row]

						var regIndex uint64 = 0
						if !groupByVec.IsNull(uint64(row)) {
							regIndex = routing.SimpleInt64HashToRange(uuidHash(v), lenRegs)
						}
						routedBucket = regIndex

						sels[routedBucket] = append(sels[routedBucket], int64(row))
					}
				}
			}
		}
	default:
		appendRawHashBuckets(ap, partition, groupByVec, lenRegs, true)
	}
}

// getShuffledSelsByHashWithoutNull routes the rows of a key vector without NULLs.
func getShuffledSelsByHashWithoutNull(ap *Shuffle, groupByVec *vector.Vector, partition *bucketSelections) {
	bucketNum := uint64(ap.BucketNum)
	// typeswitch:partial decimal256 has no numeric hash; it takes the raw-byte default in every vector shape
	switch groupByVec.GetType().Oid {
	case types.T_int64:
		partitionIntegerHash(vector.MustFixedColNoTypeCheck[int64](groupByVec), bucketNum, partition)
	case types.T_int32:
		groupByCol := vector.MustFixedColNoTypeCheck[int32](groupByVec)
		partitionIntegerHash(groupByCol, bucketNum, partition)
	case types.T_int16:
		groupByCol := vector.MustFixedColNoTypeCheck[int16](groupByVec)
		partitionIntegerHash(groupByCol, bucketNum, partition)
	case types.T_uint64:
		groupByCol := vector.MustFixedColNoTypeCheck[uint64](groupByVec)
		partitionIntegerHash(groupByCol, bucketNum, partition)
	case types.T_uint32:
		groupByCol := vector.MustFixedColNoTypeCheck[uint32](groupByVec)
		partitionIntegerHash(groupByCol, bucketNum, partition)
	case types.T_uint16:
		groupByCol := vector.MustFixedColNoTypeCheck[uint16](groupByVec)
		partitionIntegerHash(groupByCol, bucketNum, partition)
	case types.T_decimal64:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Decimal64](groupByVec)
		partitionIntegerHash(groupByCol, bucketNum, partition)
	case types.T_decimal128:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Decimal128](groupByVec)
		{
			routingRows := len(groupByCol)
			if routingRows > 0 {
				var routedBucket uint64
				{
					row := 0
					v := groupByCol[row]

					regIndex := routing.SimpleInt64HashToRange(decimal128Hash(v), bucketNum)
					routedBucket = regIndex

				}
				firstBucket := routedBucket
				partition.first = firstBucket
				row := 1
				for ; row < routingRows; row++ {
					v := groupByCol[row]

					regIndex := routing.SimpleInt64HashToRange(decimal128Hash(v), bucketNum)
					routedBucket = regIndex

					if routedBucket != firstBucket {
						break
					}
				}
				if row < routingRows {
					partition.startMixed(row)
					sels := partition.sels
					sels[routedBucket] = append(sels[routedBucket], int64(row))
					for row++; row < routingRows; row++ {
						v := groupByCol[row]

						regIndex := routing.SimpleInt64HashToRange(decimal128Hash(v), bucketNum)
						routedBucket = regIndex

						sels[routedBucket] = append(sels[routedBucket], int64(row))
					}
				}
			}
		}
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_datalink:
		groupByCol, area := vector.MustVarlenaRawData(groupByVec)
		appendStringHashBuckets(ap, partition, groupByVec, groupByCol, area, bucketNum, false)
	case types.T_uuid:
		groupByCol := vector.MustFixedColNoTypeCheck[types.Uuid](groupByVec)
		{
			routingRows := len(groupByCol)
			if routingRows > 0 {
				var routedBucket uint64
				{
					row := 0
					v := groupByCol[row]

					regIndex := routing.SimpleInt64HashToRange(uuidHash(v), bucketNum)
					routedBucket = regIndex

				}
				firstBucket := routedBucket
				partition.first = firstBucket
				row := 1
				for ; row < routingRows; row++ {
					v := groupByCol[row]

					regIndex := routing.SimpleInt64HashToRange(uuidHash(v), bucketNum)
					routedBucket = regIndex

					if routedBucket != firstBucket {
						break
					}
				}
				if row < routingRows {
					partition.startMixed(row)
					sels := partition.sels
					sels[routedBucket] = append(sels[routedBucket], int64(row))
					for row++; row < routingRows; row++ {
						v := groupByCol[row]

						regIndex := routing.SimpleInt64HashToRange(uuidHash(v), bucketNum)
						routedBucket = regIndex

						sels[routedBucket] = append(sels[routedBucket], int64(row))
					}
				}
			}
		}
	default:
		appendRawHashBuckets(ap, partition, groupByVec, bucketNum, false)
	}
}

// appendRawHashBuckets routes the rows of a key type without its own loop
// above by the hash of the value's raw bytes; a NULL row goes to bucket 0
// when withNull is set.
func appendRawHashBuckets(ap *Shuffle, partition *bucketSelections, vec *vector.Vector, bucketNum uint64, withNull bool) {
	if !vector.SupportsAny(vec.GetType().Oid) {
		panic(fmt.Sprintf("unsupported shuffle type %v, wrong plan!", vec.GetType())) //something got wrong here!
	}
	bucketOf := func(row int) uint64 {
		if withNull && vec.IsNull(uint64(row)) {
			return 0
		}
		return stringHashToRange(ap, vec.GetRawBytesAt(row), bucketNum)
	}
	routingRows := vec.Length()
	if routingRows == 0 {
		return
	}
	firstBucket := bucketOf(0)
	partition.first = firstBucket
	row := 1
	for ; row < routingRows; row++ {
		if bucketOf(row) != firstBucket {
			break
		}
	}
	if row < routingRows {
		partition.startMixed(row)
		sels := partition.sels
		for ; row < routingRows; row++ {
			b := bucketOf(row)
			sels[b] = append(sels[b], int64(row))
		}
	}
}

// partitionIntegerHash computes each key once. After the first different bucket,
// the remaining rows use a straight selected loop with no detection flag.
func partitionIntegerHash[T shuffleInteger](values []T, buckets uint64, partition *bucketSelections) {
	if len(values) == 0 {
		return
	}
	first := routing.SimpleInt64HashToRange(uint64(values[0]), buckets)
	partition.first = first
	var bucket uint64
	row := 1
	for ; row < len(values); row++ {
		bucket = routing.SimpleInt64HashToRange(uint64(values[row]), buckets)
		if bucket != first {
			break
		}
	}
	if row == len(values) {
		return
	}
	partition.startMixed(row)
	sels := partition.sels
	sels[bucket] = append(sels[bucket], int64(row))
	for row++; row < len(values); row++ {
		bucket = routing.SimpleInt64HashToRange(uint64(values[row]), buckets)
		sels[bucket] = append(sels[bucket], int64(row))
	}
}

func hashShuffle(ap *Shuffle, bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	if ap.GroupInputCols > 0 && len(bat.Vecs) != ap.GroupInputCols {
		return nil, moerr.NewInternalError(proc.Ctx, "unexpected local group shuffle input width")
	}
	groupByVec := bat.Vecs[ap.ShuffleColIdx]
	if ap.GroupInputCols > 0 && ap.ctr.stableStringHash && !ap.DrainAllBuckets &&
		ap.ctr.shufflePool.groupHashMode.Load() != groupHashOrdinary {
		if !groupByVec.IsConst() && !groupByVec.IsDict() && bat.ExtraBuf() == nil &&
			bat.Recursive == 0 && !bat.HasSelection() && groupByVec.GetType().Oid == types.T_varchar &&
			!types.IsUnicodeCollation(groupByVec.GetType().Charset) &&
			len(groupByVec.GetArea()) >= minGroupKeyBytes*bat.RowCount() {
			return ap.shuffleGroupKey(bat, groupByVec, proc)
		}
		ap.ctr.shufflePool.useGroupHash(false)
	}
	if ap.nullKeyCopyPending(groupByVec) {
		return ap.routeWithNullKeyCopy(bat, groupByVec, false, proc)
	}
	if groupByVec.IsConstNull() {
		return ap.routeSingleBucket(bat, 0, proc)
	}
	if groupByVec.IsConst() {
		return ap.routeSingleBucket(bat, int32(shuffleConstVectorByHash(ap, groupByVec)), proc)
	}

	partition := bucketSelections{sels: ap.clearSels()}
	if groupByVec.HasNull() {
		getShuffledSelsByHashWithNull(ap, groupByVec, &partition)
	} else {
		getShuffledSelsByHashWithoutNull(ap, groupByVec, &partition)
	}
	if !partition.mixed && bat.RowCount() > 0 {
		return ap.routeSingleBucket(bat, int32(partition.first), proc)
	}

	err := ap.enqueueBySels(bat, proc)
	return nil, err
}

func allBatchInOneRange(ap *Shuffle, bat *batch.Batch) (bool, uint64) {
	bucketNum := uint64(ap.BucketNum)
	groupByVec := bat.Vecs[ap.ShuffleColIdx]
	if groupByVec.IsConstNull() {
		return true, 0
	}
	if groupByVec.HasNull() {
		return false, 0
	}

	var firstValueSigned, lastValueSigned int64
	var firstValueUnsigned, lastValueUnsigned uint64
	var signed bool
	switch groupByVec.GetType().Oid {
	case types.T_int64:
		signed = true
		groupByCol := vector.MustFixedColNoTypeCheck[int64](groupByVec)
		firstValueSigned = groupByCol[0]
		if groupByVec.IsConst() {
			lastValueSigned = firstValueSigned
		} else {
			lastValueSigned = groupByCol[groupByVec.Length()-1]
		}
	case types.T_int32:
		signed = true
		groupByCol := vector.MustFixedColNoTypeCheck[int32](groupByVec)
		firstValueSigned = int64(groupByCol[0])
		if groupByVec.IsConst() {
			lastValueSigned = firstValueSigned
		} else {
			lastValueSigned = int64(groupByCol[groupByVec.Length()-1])
		}
	case types.T_int16:
		signed = true
		groupByCol := vector.MustFixedColNoTypeCheck[int16](groupByVec)
		firstValueSigned = int64(groupByCol[0])
		if groupByVec.IsConst() {
			lastValueSigned = firstValueSigned
		} else {
			lastValueSigned = int64(groupByCol[groupByVec.Length()-1])
		}
	case types.T_uint64:
		groupByCol := vector.MustFixedColNoTypeCheck[uint64](groupByVec)
		firstValueUnsigned = groupByCol[0]
		if groupByVec.IsConst() {
			lastValueUnsigned = firstValueUnsigned
		} else {
			lastValueUnsigned = groupByCol[groupByVec.Length()-1]
		}
	case types.T_uint32:
		groupByCol := vector.MustFixedColNoTypeCheck[uint32](groupByVec)
		firstValueUnsigned = uint64(groupByCol[0])
		if groupByVec.IsConst() {
			lastValueUnsigned = firstValueUnsigned
		} else {
			lastValueUnsigned = uint64(groupByCol[groupByVec.Length()-1])
		}
	case types.T_uint16:
		groupByCol := vector.MustFixedColNoTypeCheck[uint16](groupByVec)
		firstValueUnsigned = uint64(groupByCol[0])
		if groupByVec.IsConst() {
			lastValueUnsigned = firstValueUnsigned
		} else {
			lastValueUnsigned = uint64(groupByCol[groupByVec.Length()-1])
		}
	case types.T_char, types.T_varchar, types.T_text:
		groupByCol, area := vector.MustVarlenaRawData(groupByVec)
		firstValueUnsigned = groupByCol[0].PrefixUint64(area)
		if groupByVec.IsConst() {
			lastValueUnsigned = firstValueUnsigned
		} else {
			lastValueUnsigned = groupByCol[groupByVec.Length()-1].PrefixUint64(area)
		}
	default:
		panic("unsupported shuffle type, wrong plan!") //something got wrong here!
	}

	var regIndexFirst, regIndexLast uint64
	if len(ap.ShuffleRangeInt64) > 0 {
		regIndexFirst = routing.BucketForBoundaries(ap.ShuffleRangeInt64, firstValueSigned)
		regIndexLast = routing.BucketForBoundaries(ap.ShuffleRangeInt64, lastValueSigned)
	} else if len(ap.ShuffleRangeUint64) > 0 {
		regIndexFirst = routing.BucketForBoundaries(ap.ShuffleRangeUint64, firstValueUnsigned)
		regIndexLast = routing.BucketForBoundaries(ap.ShuffleRangeUint64, lastValueUnsigned)
	} else if signed {
		regIndexFirst = routing.GetRangeShuffleIndexSignedMinMax(ap.ShuffleColMin, ap.ShuffleColMax, firstValueSigned, bucketNum)
		regIndexLast = routing.GetRangeShuffleIndexSignedMinMax(ap.ShuffleColMin, ap.ShuffleColMax, lastValueSigned, bucketNum)
	} else {
		regIndexFirst = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), firstValueUnsigned, bucketNum)
		regIndexLast = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), lastValueUnsigned, bucketNum)
	}

	if regIndexFirst == regIndexLast {
		return true, regIndexFirst
	} else {
		return false, 0
	}
}

func getShuffledSelsByRangeWithoutNull(ap *Shuffle, bat *batch.Batch, partition *bucketSelections) {
	bucketNum := uint64(ap.BucketNum)
	groupByVec := bat.Vecs[ap.ShuffleColIdx]
	switch groupByVec.GetType().Oid {
	case types.T_int64:
		groupByCol := vector.MustFixedColNoTypeCheck[int64](groupByVec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSlice(groupByCol, ap.ShuffleRangeInt64, partition)
		} else {
			partitionSignedRangeMinMax(groupByCol, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, partition)
		}
	case types.T_int32:
		groupByCol := vector.MustFixedColNoTypeCheck[int32](groupByVec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSlice(groupByCol, ap.ShuffleRangeInt64, partition)
		} else {
			partitionSignedRangeMinMax(groupByCol, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, partition)
		}
	case types.T_int16:
		groupByCol := vector.MustFixedColNoTypeCheck[int16](groupByVec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSlice(groupByCol, ap.ShuffleRangeInt64, partition)
		} else {
			partitionSignedRangeMinMax(groupByCol, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, partition)
		}
	case types.T_uint64:
		groupByCol := vector.MustFixedColNoTypeCheck[uint64](groupByVec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSlice(groupByCol, ap.ShuffleRangeUint64, partition)
		} else {
			partitionUnsignedRangeMinMax(groupByCol, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, partition)
		}
	case types.T_uint32:
		groupByCol := vector.MustFixedColNoTypeCheck[uint32](groupByVec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSlice(groupByCol, ap.ShuffleRangeUint64, partition)
		} else {
			partitionUnsignedRangeMinMax(groupByCol, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, partition)
		}
	case types.T_uint16:
		groupByCol := vector.MustFixedColNoTypeCheck[uint16](groupByVec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSlice(groupByCol, ap.ShuffleRangeUint64, partition)
		} else {
			partitionUnsignedRangeMinMax(groupByCol, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, partition)
		}
	case types.T_char, types.T_varchar, types.T_text:
		groupByCol, area := vector.MustVarlenaRawData(groupByVec)
		if area == nil {
			if len(ap.ShuffleRangeUint64) > 0 {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							v := groupByCol[row].InlinePrefixUint64()
							regIndex := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							v := groupByCol[row].InlinePrefixUint64()
							regIndex := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								v := groupByCol[row].InlinePrefixUint64()
								regIndex := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			} else {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							v := groupByCol[row].InlinePrefixUint64()
							regIndex := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							v := groupByCol[row].InlinePrefixUint64()
							regIndex := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								v := groupByCol[row].InlinePrefixUint64()
								regIndex := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			}
		} else {
			if len(ap.ShuffleRangeUint64) > 0 {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							v := groupByCol[row].PrefixUint64(area)
							regIndex := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							v := groupByCol[row].PrefixUint64(area)
							regIndex := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								v := groupByCol[row].PrefixUint64(area)
								regIndex := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			} else {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							v := groupByCol[row].PrefixUint64(area)
							regIndex := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							v := groupByCol[row].PrefixUint64(area)
							regIndex := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								v := groupByCol[row].PrefixUint64(area)
								regIndex := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			}
		}
	default:
		panic("unsupported shuffle type, wrong plan!") //something got wrong here!
	}
}

func getShuffledSelsByRangeWithNull(ap *Shuffle, bat *batch.Batch, partition *bucketSelections) {
	bucketNum := uint64(ap.BucketNum)
	groupByVec := bat.Vecs[ap.ShuffleColIdx]
	switch groupByVec.GetType().Oid {
	case types.T_int64:
		groupByCol := vector.MustFixedColNoTypeCheck[int64](groupByVec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSliceNullable(groupByCol, ap.ShuffleRangeInt64, groupByVec, partition)
		} else {
			partitionSignedRangeMinMaxNullable(groupByCol, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, groupByVec, partition)
		}
	case types.T_int32:
		groupByCol := vector.MustFixedColNoTypeCheck[int32](groupByVec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSliceNullable(groupByCol, ap.ShuffleRangeInt64, groupByVec, partition)
		} else {
			partitionSignedRangeMinMaxNullable(groupByCol, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, groupByVec, partition)
		}
	case types.T_int16:
		groupByCol := vector.MustFixedColNoTypeCheck[int16](groupByVec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSliceNullable(groupByCol, ap.ShuffleRangeInt64, groupByVec, partition)
		} else {
			partitionSignedRangeMinMaxNullable(groupByCol, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, groupByVec, partition)
		}
	case types.T_uint64:
		groupByCol := vector.MustFixedColNoTypeCheck[uint64](groupByVec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSliceNullable(groupByCol, ap.ShuffleRangeUint64, groupByVec, partition)
		} else {
			partitionUnsignedRangeMinMaxNullable(groupByCol, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, groupByVec, partition)
		}
	case types.T_uint32:
		groupByCol := vector.MustFixedColNoTypeCheck[uint32](groupByVec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSliceNullable(groupByCol, ap.ShuffleRangeUint64, groupByVec, partition)
		} else {
			partitionUnsignedRangeMinMaxNullable(groupByCol, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, groupByVec, partition)
		}
	case types.T_uint16:
		groupByCol := vector.MustFixedColNoTypeCheck[uint16](groupByVec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSliceNullable(groupByCol, ap.ShuffleRangeUint64, groupByVec, partition)
		} else {
			partitionUnsignedRangeMinMaxNullable(groupByCol, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, groupByVec, partition)
		}
	case types.T_char, types.T_varchar, types.T_text:
		groupByCol, area := vector.MustVarlenaRawData(groupByVec)
		if area == nil {
			if len(ap.ShuffleRangeUint64) > 0 {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].InlinePrefixUint64()
								regIndex = routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							}
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].InlinePrefixUint64()
								regIndex = routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							}
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								var regIndex uint64 = 0
								if !groupByVec.IsNull(uint64(row)) {
									v := groupByCol[row].InlinePrefixUint64()
									regIndex = routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								}
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			} else {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].InlinePrefixUint64()
								regIndex = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							}
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].InlinePrefixUint64()
								regIndex = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							}
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								var regIndex uint64 = 0
								if !groupByVec.IsNull(uint64(row)) {
									v := groupByCol[row].InlinePrefixUint64()
									regIndex = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								}
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			}
		} else {
			if len(ap.ShuffleRangeUint64) > 0 {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].PrefixUint64(area)
								regIndex = routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							}
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].PrefixUint64(area)
								regIndex = routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
							}
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								var regIndex uint64 = 0
								if !groupByVec.IsNull(uint64(row)) {
									v := groupByCol[row].PrefixUint64(area)
									regIndex = routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								}
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			} else {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].PrefixUint64(area)
								regIndex = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							}
							routedBucket = regIndex

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							var regIndex uint64 = 0
							if !groupByVec.IsNull(uint64(row)) {
								v := groupByCol[row].PrefixUint64(area)
								regIndex = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
							}
							routedBucket = regIndex

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								var regIndex uint64 = 0
								if !groupByVec.IsNull(uint64(row)) {
									v := groupByCol[row].PrefixUint64(area)
									regIndex = routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								}
								routedBucket = regIndex

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			}
		}
	default:
		panic("unsupported shuffle type, wrong plan!") //something got wrong here!
	}
}

func rangeShuffle(ap *Shuffle, bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	groupByVec := bat.Vecs[ap.ShuffleColIdx]
	if ap.nullKeyCopyPending(groupByVec) {
		return ap.routeWithNullKeyCopy(bat, groupByVec, false, proc)
	}
	if groupByVec.GetSorted() || groupByVec.IsConst() {
		ok, regIndex := allBatchInOneRange(ap, bat)
		if ok {
			return ap.routeSingleBucket(bat, int32(regIndex), proc)
		}
	}
	partition := bucketSelections{sels: ap.clearSels()}
	if groupByVec.HasNull() {
		getShuffledSelsByRangeWithNull(ap, bat, &partition)
	} else {
		getShuffledSelsByRangeWithoutNull(ap, bat, &partition)
	}
	if !partition.mixed && bat.RowCount() > 0 {
		return ap.routeSingleBucket(bat, int32(partition.first), proc)
	}
	err := ap.enqueueBySels(bat, proc)
	return nil, err
}

// rangeShuffleConstVec computes the range bucket index for a constant vector.
func rangeShuffleConstVec(ap *Shuffle, vec *vector.Vector) uint64 {
	bucketNum := uint64(ap.BucketNum)
	switch vec.GetType().Oid {
	case types.T_int64:
		v := vector.MustFixedColNoTypeCheck[int64](vec)[0]
		if len(ap.ShuffleRangeInt64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeInt64, v)
		}
		return routing.GetRangeShuffleIndexSignedMinMax(ap.ShuffleColMin, ap.ShuffleColMax, v, bucketNum)
	case types.T_int32:
		v := int64(vector.MustFixedColNoTypeCheck[int32](vec)[0])
		if len(ap.ShuffleRangeInt64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeInt64, v)
		}
		return routing.GetRangeShuffleIndexSignedMinMax(ap.ShuffleColMin, ap.ShuffleColMax, v, bucketNum)
	case types.T_int16:
		v := int64(vector.MustFixedColNoTypeCheck[int16](vec)[0])
		if len(ap.ShuffleRangeInt64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeInt64, v)
		}
		return routing.GetRangeShuffleIndexSignedMinMax(ap.ShuffleColMin, ap.ShuffleColMax, v, bucketNum)
	case types.T_uint64:
		v := vector.MustFixedColNoTypeCheck[uint64](vec)[0]
		if len(ap.ShuffleRangeUint64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
		}
		return routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
	case types.T_uint32:
		v := uint64(vector.MustFixedColNoTypeCheck[uint32](vec)[0])
		if len(ap.ShuffleRangeUint64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
		}
		return routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
	case types.T_uint16:
		v := uint64(vector.MustFixedColNoTypeCheck[uint16](vec)[0])
		if len(ap.ShuffleRangeUint64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
		}
		return routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
	case types.T_char, types.T_varchar, types.T_text:
		groupByCol, area := vector.MustVarlenaRawData(vec)
		v := groupByCol[0].PrefixUint64(area)
		if len(ap.ShuffleRangeUint64) > 0 {
			return routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
		}
		return routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
	default:
		panic("unsupported shuffle type, wrong plan!")
	}
}

// rangeShuffleVec computes range bucket assignments for each row of an expression result vector.
func rangeShuffleVec(ap *Shuffle, partition *bucketSelections, vec *vector.Vector) {
	bucketNum := uint64(ap.BucketNum)
	switch vec.GetType().Oid {
	case types.T_int64:
		col := vector.MustFixedColNoTypeCheck[int64](vec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSliceNullable(col, ap.ShuffleRangeInt64, vec, partition)
		} else {
			partitionSignedRangeMinMaxNullable(col, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, vec, partition)
		}
	case types.T_int32:
		col := vector.MustFixedColNoTypeCheck[int32](vec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSliceNullable(col, ap.ShuffleRangeInt64, vec, partition)
		} else {
			partitionSignedRangeMinMaxNullable(col, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, vec, partition)
		}
	case types.T_int16:
		col := vector.MustFixedColNoTypeCheck[int16](vec)
		if len(ap.ShuffleRangeInt64) > 0 {
			partitionSignedRangeSliceNullable(col, ap.ShuffleRangeInt64, vec, partition)
		} else {
			partitionSignedRangeMinMaxNullable(col, ap.ShuffleColMin, ap.ShuffleColMax, bucketNum, vec, partition)
		}
	case types.T_uint64:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSliceNullable(col, ap.ShuffleRangeUint64, vec, partition)
		} else {
			partitionUnsignedRangeMinMaxNullable(col, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, vec, partition)
		}
	case types.T_uint32:
		col := vector.MustFixedColNoTypeCheck[uint32](vec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSliceNullable(col, ap.ShuffleRangeUint64, vec, partition)
		} else {
			partitionUnsignedRangeMinMaxNullable(col, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, vec, partition)
		}
	case types.T_uint16:
		col := vector.MustFixedColNoTypeCheck[uint16](vec)
		if len(ap.ShuffleRangeUint64) > 0 {
			partitionUnsignedRangeSliceNullable(col, ap.ShuffleRangeUint64, vec, partition)
		} else {
			partitionUnsignedRangeMinMaxNullable(col, uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), bucketNum, vec, partition)
		}
	case types.T_char, types.T_varchar, types.T_text:
		groupByCol, area := vector.MustVarlenaRawData(vec)
		if area == nil {
			if len(ap.ShuffleRangeUint64) > 0 {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].InlinePrefixUint64()
								idx := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								routedBucket = idx
							}

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].InlinePrefixUint64()
								idx := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								routedBucket = idx
							}

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								if vec.IsNull(uint64(row)) {
									routedBucket = 0
								} else {
									v := groupByCol[row].InlinePrefixUint64()
									idx := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
									routedBucket = idx
								}

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			} else {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].InlinePrefixUint64()
								idx := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								routedBucket = idx
							}

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].InlinePrefixUint64()
								idx := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								routedBucket = idx
							}

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								if vec.IsNull(uint64(row)) {
									routedBucket = 0
								} else {
									v := groupByCol[row].InlinePrefixUint64()
									idx := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
									routedBucket = idx
								}

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			}
		} else {
			if len(ap.ShuffleRangeUint64) > 0 {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].PrefixUint64(area)
								idx := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								routedBucket = idx
							}

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].PrefixUint64(area)
								idx := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
								routedBucket = idx
							}

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								if vec.IsNull(uint64(row)) {
									routedBucket = 0
								} else {
									v := groupByCol[row].PrefixUint64(area)
									idx := routing.BucketForBoundaries(ap.ShuffleRangeUint64, v)
									routedBucket = idx
								}

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			} else {
				{
					routingRows := len(groupByCol)
					if routingRows > 0 {
						var routedBucket uint64
						{
							row := 0

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].PrefixUint64(area)
								idx := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								routedBucket = idx
							}

						}
						firstBucket := routedBucket
						partition.first = firstBucket
						row := 1
						for ; row < routingRows; row++ {

							if vec.IsNull(uint64(row)) {
								routedBucket = 0
							} else {
								v := groupByCol[row].PrefixUint64(area)
								idx := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
								routedBucket = idx
							}

							if routedBucket != firstBucket {
								break
							}
						}
						if row < routingRows {
							partition.startMixed(row)
							sels := partition.sels
							sels[routedBucket] = append(sels[routedBucket], int64(row))
							for row++; row < routingRows; row++ {

								if vec.IsNull(uint64(row)) {
									routedBucket = 0
								} else {
									v := groupByCol[row].PrefixUint64(area)
									idx := routing.GetRangeShuffleIndexUnsignedMinMax(uint64(ap.ShuffleColMin), uint64(ap.ShuffleColMax), v, bucketNum)
									routedBucket = idx
								}

								sels[routedBucket] = append(sels[routedBucket], int64(row))
							}
						}
					}
				}
			}
		}
	default:
		panic("unsupported shuffle type, wrong plan!")
	}
}

// uuidHash reduces a UUID to one uint64 for bucket selection, the same
// fold used for DECIMAL128 above. Bucketing only partitions rows.
// decimal128Hash folds a DECIMAL128 to one uint64 for bucket selection. Every
// vector shape (plain, nullable, constant) must route a value through it, or
// equal keys land in different buckets.
func decimal128Hash(v types.Decimal128) uint64 {
	return v.B0_63 ^ v.B64_127
}

func uuidHash(v types.Uuid) uint64 {
	return binary.LittleEndian.Uint64(v[0:8]) ^ binary.LittleEndian.Uint64(v[8:16])
}

func appendStringHashBuckets(
	ap *Shuffle,
	partition *bucketSelections,
	vec *vector.Vector,
	col []types.Varlena,
	area []byte,
	bucketNum uint64,
	withNull bool,
) {
	// The key's type picks its route once; rows only hash.
	route, charset := stringKeyRoute(*vec.GetType()), vec.GetType().Charset
	{
		routingRows := len(col)
		if routingRows > 0 {
			var routedBucket uint64
			{
				row := 0

				regIndex := uint64(0)
				if !withNull || !vec.IsNull(uint64(row)) {
					regIndex = route(ap, charset, col[row].GetByteSlice(area), bucketNum)
				}
				routedBucket = regIndex

			}
			firstBucket := routedBucket
			partition.first = firstBucket
			row := 1
			for ; row < routingRows; row++ {

				regIndex := uint64(0)
				if !withNull || !vec.IsNull(uint64(row)) {
					regIndex = route(ap, charset, col[row].GetByteSlice(area), bucketNum)
				}
				routedBucket = regIndex

				if routedBucket != firstBucket {
					break
				}
			}
			if row < routingRows {
				partition.startMixed(row)
				sels := partition.sels
				sels[routedBucket] = append(sels[routedBucket], int64(row))
				for row++; row < routingRows; row++ {

					regIndex := uint64(0)
					if !withNull || !vec.IsNull(uint64(row)) {
						regIndex = route(ap, charset, col[row].GetByteSlice(area), bucketNum)
					}
					routedBucket = regIndex

					sels[routedBucket] = append(sels[routedBucket], int64(row))
				}
			}
		}
	}
}

// stringHashToRangeForType hashes the value's equality identity, not its
// stored bytes: rows that a group or join hash table treats as one key must
// reach one owner. Loops over rows resolve stringKeyRoute once instead.
func stringHashToRangeForType(ap *Shuffle, typ types.Type, value []byte, bucketNum uint64) uint64 {
	return stringKeyRoute(typ)(ap, typ.Charset, value, bucketNum)
}

// stringKeyRoute picks how a string key type reaches the identity
// pkg/common/hashmap hashes: the collation key under a Unicode collation, a
// CHAR value without its trailing spaces, and otherwise the stored bytes.
func stringKeyRoute(typ types.Type) func(ap *Shuffle, charset uint8, value []byte, bucketNum uint64) uint64 {
	if types.IsUnicodeCollation(typ.Charset) {
		return routeCollationKey
	}
	if typ.Oid == types.T_char {
		return routeCharValue
	}
	return routeStoredBytes
}

func routeCollationKey(ap *Shuffle, charset uint8, value []byte, bucketNum uint64) uint64 {
	return stringHashToRange(ap, types.CollationKeyOrOriginal(charset, value), bucketNum)
}

func routeCharValue(ap *Shuffle, _ uint8, value []byte, bucketNum uint64) uint64 {
	for len(value) > 0 && value[len(value)-1] == ' ' {
		value = value[:len(value)-1]
	}
	return stringHashToRange(ap, value, bucketNum)
}

func routeStoredBytes(ap *Shuffle, _ uint8, value []byte, bucketNum uint64) uint64 {
	return stringHashToRange(ap, value, bucketNum)
}

func stringHashToRange(ap *Shuffle, value []byte, bucketNum uint64) uint64 {
	if ap.ctr.stableStringHash {
		return routing.StableCharHashToRange(value, bucketNum)
	}
	return routing.SimpleCharHashToRange(value, bucketNum)
}
