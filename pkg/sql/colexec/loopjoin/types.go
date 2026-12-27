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

package loopjoin

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(LoopJoin)

const (
	Build = iota
	Probe
	Finalize
	End
)

const (
	loopJoinAllocationSiteMatched mpool.AllocationSite = iota + 92
	loopJoinAllocationSiteBatchOffsets
)

const (
	loopJoinAllocationSiteResultData mpool.AllocationSite = iota + 106
	loopJoinAllocationSiteResultArea
	_ // reserved: was loopJoinAllocationSiteResultNulls
	_ // reserved: was loopJoinAllocationSiteResultGrouping
)

const (
	loopJoinAllocationSiteConditionData mpool.AllocationSite = iota + 118
	loopJoinAllocationSiteConditionArea
	_ // reserved: was loopJoinAllocationSiteConditionNulls
	_ // reserved: was loopJoinAllocationSiteConditionGrouping
)

const defaultLoopJoinResultBatchBytes = 64 * mpool.MB

const (
	// A non-equi condition returns a boolean vector. Cap it at one million rows
	// and also budget copied null/grouping bitmaps by bytes for unusually wide
	// batches. Ordinary batches stay on the original single-Eval fast path.
	loopJoinConditionMaxWindowRows   = 1 << 20
	loopJoinConditionWindowByteLimit = 8 * mpool.MB
)

type container struct {
	// conditionPending preserves the partially filled result across a same-lane
	// predicate suspension. It is distinct from an output batch boundary.
	conditionPending bool
	probeScanStarted bool
	probeScanBatch   int
	probeScanRow     int
	state            int
	probeIdx         int
	batIdx           int
	// batRowIdx is the next row to consume from batIdx. A JoinMap batch is not
	// required to fit in DefaultBatchSize, so loop join must be able to yield
	// in the middle of one instead of materializing the whole batch at once.
	batRowIdx int
	// resultBatchByteLimit complements DefaultBatchSize for wide rows. Prepare
	// installs the default unless the execution already has a tighter limit.
	resultBatchByteLimit int
	// probeMatched is part of the resume cursor. It cannot be inferred from the
	// batch/row cursor: a condition may have consumed an arbitrary number of
	// false rows before a result batch fills.
	probeMatched bool
	// condVec is the read-only result for exactly one
	// (probeIdx, batIdx, [condStart,condEnd)) window. Expression results stay
	// valid until the next Eval call, so retaining this pointer prevents a split
	// result batch from evaluating the same condition window again.
	condVec      *vector.Vector
	condMatcher  conditionMatcher
	condProbeIdx int
	condBatIdx   int
	condStart    int
	condEnd      int
	// condWindow is a copy of a build-batch range, each vector in its source
	// vector's pool. It must live as long as condVec because a column
	// expression may return one of the window vectors directly.
	condWindow   *batch.Batch
	condWindowMP *mpool.MPool
	// Bounded-cardinality joins scan the build before emitting their one result
	// row. Keep that completed scan across a byte-limit yield so admission never
	// causes the same condition to be evaluated again.
	probeScanValid      bool
	probeScanIdx        int
	probeScanMatches    int
	probeScanFirstBatch int
	probeScanFirstRow   int
	probeScanHasNull    bool
	// FULL OUTER finalization consumes an iterator. If the next right row does
	// not fit a non-empty result batch, keep it here rather than losing it.
	rightPendingRow bool
	rightPending    uint64
	// Copiers hold stateless functions, not input/lease ownership. The probe
	// binding refreshes on every input assignment; build batches are immutable
	// for the join-map lifetime and are rebound when that batch changes.
	probeCopy      vector.UnionMultiFunc
	buildCopy      vector.UnionBatchFunc
	buildCopyBatch *batch.Batch
	inBat          *batch.Batch
	resBat         *batch.Batch
	// resBatMP is the pool resBat was created with (the result view).
	resBatMP *mpool.MPool
	joinBat  *batch.Batch
	expr     colexec.ExpressionExecutor
	cfs      []func(*vector.Vector, *vector.Vector, int64, int) error
	// conditionProbeCols is nil when the expression shape is not known to be
	// safe for selective staging. A non-nil empty slice means no probe refs.
	conditionProbeCols []int
	mp                 *message.JoinMap

	// FULL OUTER JOIN bookkeeping. rightRowsMatched is a flat bitmap over
	// all build rows; bit i is set when build row i matched at least one
	// probe row. rightBatchOffset[k] is the flat index of build batch k's
	// first row. After probe drains, Negate() makes set bits = unmatched
	// build rows; finalize() walks the iterator to emit them.
	rightRowsMatched *bitmap.Bitmap
	rightBatchOffset []uint64
	rightMatchedIter bitmap.Iterator
	rightMatchedBat  int // monotonically advancing batIdx during finalize
	// matchesExchanged is set once this worker has taken its part in combining
	// the matches of all workers; otherwise Reset has to.
	matchesExchanged bool
}

type LoopJoin struct {
	// PairCondition evaluates one actual candidate pair. A nil result requests
	// ExecYield; the caller retains both inputs until the next Call resumes it.
	PairCondition                 func(*process.Process, *batch.Batch, int, *batch.Batch, int) (*vector.Vector, error)
	ctr                           container
	LeftTypes                     []types.Type
	RightTypes                    []types.Type
	NonEqCond                     *plan.Expr
	OwnsConstantFilterDiagnostics bool
	ResultCols                    []colexec.ResultPos
	JoinMapTag                    int32
	JoinType                      plan.Node_JoinType
	// NullAware, for ANTI: an UNKNOWN condition counts as a match, so a probe
	// row stays only when the condition is FALSE for every build row (NOT IN,
	// <op> ALL).
	NullAware bool
	// The workers of a parallel FULL OUTER JOIN send their matched build rows
	// to the merger, which emits the unmatched ones. NumCPU is 0 otherwise.
	Mailbox           *hashjoin.BitmapMailbox
	NumCPU            uint64
	IsMerger          bool
	MarkPos           int
	allocationAccount *mpool.AllocationAccount
	resultAllocation  *mpool.AccountBinding
	// recursiveProbe is derived from the operator tree during Prepare. An empty
	// INNER/SEMI build must still drain a recursive probe until its round marker.
	recursiveProbe bool
	// probeDecision, if set, learns once per run whether the join skips its probe.
	probeDecision func(skipped bool)

	vm.OperatorBase
}

// EmptyBuildSkipsProbe reports whether this join ends without reading its probe
// input when its build is empty. A recursive probe is still read.
func (loopJoin *LoopJoin) EmptyBuildSkipsProbe() bool {
	return loopJoin.JoinType == plan.Node_INNER || loopJoin.JoinType == plan.Node_SEMI
}

// OnProbeDecision sets the function that the join calls when its build is known,
// before it reads any probe input. A failed build is no decision.
func (loopJoin *LoopJoin) OnProbeDecision(f func(skipped bool)) { loopJoin.probeDecision = f }

func (loopJoin *LoopJoin) decideProbe(skipped bool) {
	if loopJoin.probeDecision != nil {
		loopJoin.probeDecision(skipped)
	}
}

func (loopJoin *LoopJoin) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if loopJoin.allocationAccount != nil &&
		loopJoin.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if loopJoin.allocationAccount == account {
		return nil
	}
	selection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		loopJoinAllocationSiteResultData,
	)
	if err != nil {
		return err
	}
	loopJoin.allocationAccount = account
	loopJoin.resultAllocation = selection
	return nil
}

func (loopJoin *LoopJoin) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if loopJoin.allocationAccount == nil {
		return nil
	}
	if loopJoin.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	ctr := &loopJoin.ctr
	if ctr.mp != nil || ctr.expr != nil || ctr.rightRowsMatched != nil ||
		len(ctr.rightBatchOffset) != 0 || ctr.resBat != nil ||
		ctr.condWindow != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if loopJoin.NumCPU > 1 && !loopJoin.Mailbox.Terminal() {
		return mpool.ErrAllocationAccountInvariant
	}
	loopJoin.allocationAccount = nil
	loopJoin.resultAllocation = nil
	return nil
}

// resultMP returns the pool result vectors grow through: the result account
// view when an account is bound, otherwise proc's pool.
func (loopJoin *LoopJoin) resultMP(proc *process.Process) (*mpool.MPool, error) {
	return loopJoin.resultAllocation.MP(proc.Mp())
}

func (loopJoin *LoopJoin) GetOperatorBase() *vm.OperatorBase {
	return &loopJoin.OperatorBase
}

func init() {
	reuse.CreatePool[LoopJoin](
		func() *LoopJoin {
			return &LoopJoin{}
		},
		func(a *LoopJoin) {
			*a = LoopJoin{}
		},
		reuse.DefaultOptions[LoopJoin]().
			WithEnableChecker(),
	)
}

func (loopJoin LoopJoin) TypeName() string {
	return opName
}

func NewArgument() *LoopJoin {
	return reuse.Alloc[LoopJoin](nil)
}

func (loopJoin *LoopJoin) Release() {
	if loopJoin != nil {
		reuse.Free[LoopJoin](loopJoin, nil)
	}
}

func (loopJoin *LoopJoin) Reset(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &loopJoin.ctr

	if loopJoin.NumCPU > 1 {
		if loopJoin.IsMerger {
			loopJoin.Mailbox.SealAndDrain(proc.Mp())
		} else if !ctr.matchesExchanged {
			loopJoin.Mailbox.Send(nil) // do not let the merger wait for this worker
		}
	}
	ctr.matchesExchanged = false
	ctr.clearProbeResume()
	// The executor owns allocations from this execution generation. Prepared
	// statements must rebuild it after the next account is installed instead
	// of carrying generation-bound storage across Reset.
	ctr.cleanNonEqCondExecutor()
	ctr.cleanHashMap()
	ctr.cleanBatch(proc.Mp())
	ctr.state = Build
	ctr.inBat = nil
	ctr.clearBulkCopy()
	ctr.probeIdx = 0
	ctr.batIdx = 0
	ctr.batRowIdx = 0
	ctr.cleanRightMatchState(proc)
	ctr.rightMatchedIter = nil
	ctr.rightMatchedBat = 0
}

func (loopJoin *LoopJoin) Free(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &loopJoin.ctr

	ctr.cleanBatch(proc.Mp())
	ctr.cleanNonEqCondExecutor()
	ctr.cleanRightMatchState(proc)
	ctr.cleanHashMap()

}

func (ctr *container) cleanRightMatchState(proc *process.Process) {
	ctr.rightRowsMatched.Free()
	ctr.rightRowsMatched = nil
	if cap(ctr.rightBatchOffset) > 0 {
		mpool.FreeSlice(proc.Mp(), ctr.rightBatchOffset)
	}
	ctr.rightBatchOffset = nil
	ctr.rightMatchedIter = nil
	ctr.rightMatchedBat = 0
	ctr.rightPendingRow = false
	ctr.rightPending = 0
}

func (ctr *container) setProbeBatch(input *batch.Batch) {
	ctr.inBat = input
	ctr.probeCopy = vector.GetUnionMultiFunction(input.Vecs)
	ctr.clearBulkCopyBuild()
}

func (ctr *container) clearBulkCopyBuild() {
	ctr.buildCopy, ctr.buildCopyBatch = nil, nil
}

func (ctr *container) clearBulkCopy() {
	ctr.probeCopy = nil
	ctr.clearBulkCopyBuild()
}

func (ctr *container) clearConditionResult() {
	if ctr.condWindow != nil {
		ctr.condWindow.FreeWindow()
	}
	ctr.condVec = nil
	ctr.condMatcher = conditionMatcher{}
	ctr.condProbeIdx = 0
	ctr.condBatIdx = 0
	ctr.condStart = 0
	ctr.condEnd = 0
	ctr.condWindow = nil
	ctr.condWindowMP = nil
}

func (ctr *container) clearProbeResume() {
	ctr.conditionPending = false
	ctr.probeScanStarted = false
	ctr.probeScanBatch = 0
	ctr.probeScanRow = 0
	ctr.probeMatched = false
	ctr.clearConditionResult()
	ctr.probeScanValid = false
	ctr.probeScanIdx = 0
	ctr.probeScanMatches = 0
	ctr.probeScanFirstBatch = 0
	ctr.probeScanFirstRow = 0
	ctr.probeScanHasNull = false
}

func (ctr *container) cleanBatch(mp *mpool.MPool) {
	ctr.clearProbeResume()
	ctr.clearBulkCopy()
	if ctr.resBat != nil {
		ctr.resBat.Clean(ctr.resBatMP)
		ctr.resBat = nil
		ctr.resBatMP = nil
	}
	if ctr.joinBat != nil {
		ctr.joinBat.Clean(mp)
		ctr.joinBat = nil
	}
	ctr.cfs = nil
}

func (ctr *container) cleanNonEqCondExecutor() {
	if ctr.expr != nil {
		ctr.expr.Free()
		ctr.expr = nil
	}
	ctr.expr = nil
	ctr.conditionProbeCols = nil
}

func (ctr *container) cleanHashMap() {
	if ctr.mp != nil {
		ctr.mp.Free()
		ctr.mp = nil
	}
}
