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
	"context"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Shuffle)

type Shuffle struct {
	// CopyNullKey is set on the shuffle of the list of a null-aware ANTI join
	// (x NOT IN (list)) whose list key may be NULL: each producer also sends
	// its first row with a NULL key to every bucket, so that every bucket sees
	// that the list has a NULL key. A NULL key enters no hash table, so the
	// copy costs no probe.
	CopyNullKey bool
	// SendRowMark sends batch.NewListHasRowMark to bucket 0 once this producer
	// has a row: "the list has a row" for a null-aware ANTI join whose outer
	// key may be NULL and whose buckets do not share one hashjoin.ListFacts
	// (a bucket on another CN). Outer rows with a NULL key go to bucket 0.
	SendRowMark        bool
	ctr                container
	CurrentShuffleIdx  int32
	ShuffleColIdx      int32
	ShuffleType        int32
	BucketNum          int32
	ShuffleColMin      int64
	ShuffleColMax      int64
	ShuffleRangeUint64 []uint64
	ShuffleRangeInt64  []int64
	RuntimeFilterSpec  *plan.RuntimeFilterSpec
	ShuffleExpr        *plan.Expr
	DrainAllBuckets    bool
	StringHashKey      bool
	// GroupInputCols is set only on a private local edge to a matching Group.
	GroupInputCols int
	// ShuffleKeyColumns selects a complete equality tuple for local-only
	// synchronous hash routing. It is not part of the remote pipeline format.
	ShuffleKeyColumns []int32
	// OwnedOutput selects statement-accounted local exchange buffers.
	OwnedOutput       bool
	OwnedColumnCount  int
	allocationAccount *mpool.AllocationAccount
	outputAllocation  *mpool.AccountBinding
	retiredOwnedPool  *ShufflePool
	vm.OperatorBase
}

func (shuffle *Shuffle) GetOperatorBase() *vm.OperatorBase {
	return &shuffle.OperatorBase
}

// ResetBeforeChildren reports that a local Shuffle owns an asynchronous task
// which may still be executing its child. Pipeline cleanup must join that task
// before resetting descendants.
func (shuffle *Shuffle) ResetBeforeChildren() bool {
	return !shuffle.DrainAllBuckets
}

func init() {
	reuse.CreatePool[Shuffle](
		func() *Shuffle {
			return &Shuffle{}
		},
		func(a *Shuffle) {
			*a = Shuffle{}
		},
		reuse.DefaultOptions[Shuffle]().
			WithEnableChecker(),
	)
}

func (shuffle *Shuffle) TypeName() string {
	return opName
}

func NewArgument() *Shuffle {
	return reuse.Alloc[Shuffle](nil)
}

func (shuffle *Shuffle) Release() {
	if shuffle != nil {
		reuse.Free[Shuffle](shuffle, nil)
	}
}

type container struct {
	ending             bool
	pendingWholeBucket bool
	sels               [][]int64
	buf                *batch.Batch
	pendingBat         *batch.Batch
	// Mixed input saves a visit ordinal; whole input saves its physical bucket.
	pendingPosition      int
	pendingOffset        int
	shufflePool          *ShufflePool
	runtimeFilterHandled bool
	nullKeySent          bool // CopyNullKey: this producer sent its NULL-key row
	rowMarkSent          bool // SendRowMark: the mark is queued or sent
	rowMarkPending       bool
	stableStringHash     bool
	exprExec             colexec.ExpressionExecutor
	held                 bool
	writingStopped       bool

	producerOnce    sync.Once
	producerStarted bool
	producerProc    *process.Process
	producerDone    chan struct{}
	producerRows    int64
	producerSize    int64
	// producerActive is the producer's own partitioning time. The analyzer
	// belongs to the consumer goroutine, so Reset adds it after the join.
	producerActive time.Duration
	// lockWait is the time a local shuffle's producer, or a synchronous
	// worker, was blocked on bucket locks, until takeLockWait accounts for it.
	lockWait time.Duration
	// The asynchronous producer owns route/output wait; the consumer owns
	// input wait. Reset reads all three only after the producer has joined.
	routeTime      time.Duration
	inputWaitTime  time.Duration
	outputWaitTime time.Duration

	directBatches chan directHandoff
	directAck     chan struct{}
	consumerDone  chan struct{}
	consumerOnce  sync.Once
	bufFromPool   bool
	keyVectors    []*vector.Vector
	keyHashes     *vector.Vector
	groupInput    *batch.Batch
	// keyHashesMP is the pool keyHashes was created with.
	keyHashesMP       *mpool.MPool
	selectionBacking  []int64
	selectionOffsets  []int64
	selectionMetadata *process.ExecutionTransientMemoryReservation

	// stages hold a local producer's small writes per destination bucket, one
	// batch per bucket reused for the producer's life, so the producer takes
	// a bucket lock once per staged batch rather than once per input batch
	// and bucket. Only the producer goroutine touches the stage fields, and it
	// frees them before it ends.
	stages []*batch.Batch
	// A stage is written at stageFlushRows rows or stageFlushBytes bytes; a
	// stage below both can take any small write, of at most stageWriteBytes.
	stageFlushRows  int
	stageFlushBytes int
	stageWriteBytes int
	// stageLimit is a stage's byte limit.
	stageLimit int
	// stageAllocated is each stage's allocation as last noted; stagedMemory
	// is their sum, and stagedCounted the part counted in the pool's memory.
	stageAllocated []int64
	stagedCounted  int64
	// stageWriting is the bucket whose stage is the pending batch, or -1.
	stageWriting int
	stageCursor  int
	stagedMemory int64
	// stageDrain writes partial stages too: the child has ended (childDone)
	// or a recursive marker (heldLast) waits behind the rows.
	stageDrain bool
	// stagesFull lists the buckets whose stages filled and are not written
	// yet, so the producer looks only at those.
	stagesFull []int
	// stageClosedSeen is the pool's closed-bucket count at the producer's
	// last look for closed stages.
	stageClosedSeen int32
	childDone       bool
	heldLast        *batch.Batch
}

type directHandoff struct {
	bat *batch.Batch
	ack chan struct{}
}

func (shuffle *Shuffle) SetShufflePool(sp *ShufflePool) {
	shuffle.ctr.shufflePool = sp
}

func (shuffle *Shuffle) GetShufflePool() *ShufflePool {
	return shuffle.ctr.shufflePool
}

func (shuffle *Shuffle) ActivatesAllocationAccountLifecycle() bool {
	return shuffle.OwnedOutput
}

func (shuffle *Shuffle) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if !shuffle.OwnedOutput {
		return nil
	}
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if shuffle.allocationAccount != nil && shuffle.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	selection, err := mpool.NewAccountBinding(account, mpool.AllocationOwnerSet, 9)
	if err != nil {
		return err
	}
	shuffle.allocationAccount, shuffle.outputAllocation = account, selection
	return nil
}

func (shuffle *Shuffle) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	if !shuffle.OwnedOutput || shuffle.allocationAccount == nil {
		return nil
	}
	if shuffle.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if shuffle.ctr.held || shuffle.ctr.keyHashes != nil ||
		shuffle.ctr.selectionBacking != nil || shuffle.ctr.selectionMetadata != nil {
		return mpool.ErrAllocationAccountLive
	}
	if shuffle.ctr.shufflePool != nil && shuffle.ctr.shufflePool.hasOwnedResources() {
		return mpool.ErrAllocationAccountLive
	}
	if shuffle.retiredOwnedPool != nil {
		if err := shuffle.retiredOwnedPool.releaseOwnedReservation(); err != nil {
			return err
		}
		shuffle.retiredOwnedPool = nil
	}
	shuffle.allocationAccount, shuffle.outputAllocation = nil, nil
	return nil
}

// ResolvePipelineError publishes a sender's first failure before Dispatch
// sends its terminal signal. Non-owned shuffles retain their existing result.
func (shuffle *Shuffle) ResolvePipelineError(err error) error {
	if !shuffle.OwnedOutput || shuffle.ctr.shufflePool == nil {
		return err
	}
	pool := shuffle.ctr.shufflePool
	pool.holderLock.Lock()
	defer pool.holderLock.Unlock()
	if pool.abortErr != nil {
		return pool.abortErr
	}
	if err != nil {
		pool.abortLocked(err)
	}
	return err
}

func (shuffle *Shuffle) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if (pipelineFailed || err != nil) && shuffle.ctr.shufflePool != nil {
		abortErr := err
		if abortErr == nil {
			abortErr = context.Canceled
		}
		shuffle.ctr.shufflePool.abortWithError(proc.Mp(), abortErr)
	} else if shuffle.OwnedOutput && !shuffle.ctr.held && shuffle.ctr.shufflePool != nil {
		// A runtime clone can be stopped before Prepare. It will never become
		// one of the expected producers, so wake its siblings rather than
		// leaving them waiting for a terminal event that cannot arrive.
		shuffle.ctr.shufflePool.abort(proc.Mp())
	}
	if !shuffle.DrainAllBuckets {
		// A successful early stop can reset a fixed bucket before Prepare.
		// Retire its reader and writer through the same pool accounting as
		// a prepared clone. Other buckets may still start and need their rows.
		if !shuffle.ctr.held && shuffle.ctr.shufflePool != nil && !pipelineFailed && err == nil {
			shuffle.ctr.held = shuffle.ctr.shufflePool.hold()
		}
		if shuffle.ctr.held {
			shuffle.ackDirectBatch()
			if shuffle.ctr.buf != nil && shuffle.ctr.bufFromPool && shuffle.ctr.shufflePool != nil {
				shuffle.ctr.shufflePool.discardBatch(shuffle.ctr.buf, proc.Mp())
			}
			shuffle.ctr.buf = nil
			shuffle.ctr.bufFromPool = false
			shuffle.closeLocalConsumer(proc)
		}
		shuffle.stopLocalProducer(pipelineFailed || err != nil, err)
		if shuffle.ctr.held && shuffle.OpAnalyzer != nil {
			stats := shuffle.OpAnalyzer.GetOpStats()
			stats.InputRows += shuffle.ctr.producerRows
			stats.InputSize += shuffle.ctr.producerSize
			stats.TimeConsumed += int64(shuffle.ctr.producerActive)
		}
	} else if !pipelineFailed && err == nil {
		shuffle.stopWritingOnce()
	}
	if shuffle.ctr.held && shuffle.OpAnalyzer != nil {
		stats := shuffle.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("ShuffleRouteNanos", shuffle.ctr.routeTime.Nanoseconds())
		stats.AddExtraStat("ShuffleInputWaitNanos", shuffle.ctr.inputWaitTime.Nanoseconds())
		stats.AddExtraStat("ShuffleOutputWaitNanos", shuffle.ctr.outputWaitTime.Nanoseconds())
	}

	shuffle.ackDirectBatch()
	if shuffle.ctr.buf != nil {
		if shuffle.DrainAllBuckets || shuffle.ctr.bufFromPool {
			shuffle.ctr.shufflePool.discardBatch(shuffle.ctr.buf, proc.Mp())
		}
		shuffle.ctr.buf = nil
	}
	if shuffle.ctr.shufflePool != nil {
		var peak int64
		var ownsStats bool
		if pipelineFailed || err != nil {
			if shuffle.ctr.held {
				peak, ownsStats = shuffle.ctr.shufflePool.release(proc.Mp(), true)
			} else {
				shuffle.ctr.shufflePool.abort(proc.Mp())
			}
		} else if shuffle.ctr.held {
			peak, ownsStats = shuffle.ctr.shufflePool.release(proc.Mp(), false)
		}
		if ownsStats && shuffle.OpAnalyzer != nil {
			shuffle.OpAnalyzer.SetMemUsed(peak)
		}
	}
	if shuffle.OwnedOutput && shuffle.ctr.shufflePool != nil {
		shuffle.retiredOwnedPool = shuffle.ctr.shufflePool
	}
	shuffle.ctr.shufflePool = nil
	shuffle.ctr.sels = nil
	shuffle.ctr.ending = false
	shuffle.ctr.pendingBat = nil
	shuffle.ctr.pendingPosition = 0
	shuffle.ctr.pendingOffset = 0
	shuffle.ctr.pendingWholeBucket = false
	shuffle.ctr.runtimeFilterHandled = false
	shuffle.ctr.nullKeySent = false
	shuffle.ctr.rowMarkSent, shuffle.ctr.rowMarkPending = false, false
	shuffle.ctr.stableStringHash = false
	shuffle.ctr.held = false
	shuffle.ctr.writingStopped = false
	shuffle.ctr.producerOnce = sync.Once{}
	shuffle.ctr.producerStarted = false
	shuffle.ctr.producerProc = nil
	shuffle.ctr.producerDone = nil
	shuffle.ctr.producerRows = 0
	shuffle.ctr.producerSize = 0
	shuffle.ctr.producerActive = 0
	shuffle.ctr.lockWait = 0
	shuffle.ctr.routeTime = 0
	shuffle.ctr.inputWaitTime = 0
	shuffle.ctr.outputWaitTime = 0
	shuffle.ctr.directBatches = nil
	shuffle.ctr.directAck = nil
	shuffle.ctr.consumerDone = nil
	shuffle.ctr.consumerOnce = sync.Once{}
	shuffle.ctr.bufFromPool = false
	shuffle.freeKeyScratch(proc)
}

func (shuffle *Shuffle) freeKeyScratch(proc *process.Process) {
	shuffle.ctr.groupInput = nil
	clear(shuffle.ctr.keyVectors)
	shuffle.ctr.keyVectors = nil
	if shuffle.ctr.keyHashes != nil {
		shuffle.ctr.keyHashes.Free(shuffle.ctr.keyHashesMP)
		shuffle.ctr.keyHashes, shuffle.ctr.keyHashesMP = nil, nil
	}
	if shuffle.ctr.selectionBacking != nil {
		mpool.FreeSlice(proc.Mp(), shuffle.ctr.selectionBacking)
		shuffle.ctr.selectionBacking = nil
	}
	shuffle.ctr.selectionOffsets = nil
	if shuffle.ctr.selectionMetadata != nil {
		shuffle.ctr.selectionMetadata.Release()
		shuffle.ctr.selectionMetadata = nil
	}
}

func (shuffle *Shuffle) closeLocalConsumer(proc *process.Process) {
	shuffle.ctr.consumerOnce.Do(func() {
		if shuffle.ctr.consumerDone != nil {
			close(shuffle.ctr.consumerDone)
		}
		if shuffle.ctr.shufflePool != nil {
			shuffle.ctr.shufflePool.closeConsumer(shuffle.CurrentShuffleIdx, proc.Mp())
		}
	})
}

func (shuffle *Shuffle) stopLocalProducer(failed bool, err error) {
	if !shuffle.ctr.producerStarted {
		shuffle.stopWritingOnce()
	}
	if shuffle.ctr.producerProc == nil {
		return
	}
	if failed {
		if err == nil {
			err = context.Canceled
		}
		shuffle.ctr.producerProc.Cancel(err)
	}
	if shuffle.ctr.producerStarted && shuffle.ctr.producerDone != nil {
		<-shuffle.ctr.producerDone
	}
	shuffle.ctr.producerProc.Cancel(nil)
}

func (shuffle *Shuffle) Free(proc *process.Process, pipelineFailed bool, err error) {
	shuffle.freeKeyScratch(proc)
	shuffle.ctr.buf = nil
	shuffle.ctr.pendingBat = nil
	shuffle.ctr.pendingPosition = 0
	shuffle.ctr.pendingOffset = 0
	shuffle.ctr.pendingWholeBucket = false
	shuffle.ctr.shufflePool = nil
	if shuffle.ctr.exprExec != nil {
		shuffle.ctr.exprExec.Free()
		shuffle.ctr.exprExec = nil
	}
}
