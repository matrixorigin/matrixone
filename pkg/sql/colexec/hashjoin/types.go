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

package hashjoin

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(HashJoin)

const (
	Build = iota
	Probe
	SyncBitmap
	Finalize
	End
)

type probeState int

const (
	psNextBatch probeState = iota
	psSelsForOneRow
	psBatchRow
)

const hashJoinAllocationSiteMatchedRows mpool.AllocationSite = 80

const (
	hashJoinAllocationSiteResultData mpool.AllocationSite = iota + 102
	hashJoinAllocationSiteResultArea
	hashJoinAllocationSiteResultNulls
	hashJoinAllocationSiteResultGrouping
)

// Only batched pair predicates need to retain more than one iterator block.
type pairLookups struct {
	values [colexec.DefaultBatchSize]uint64
	valid  [colexec.DefaultBatchSize]int64
}

type container struct {
	outputTarget, outputRowWidth, outputBytes int64
	state                                     int
	itr                                       hashmap.Iterator
	rightBats                                 []*batch.Batch
	rightRowCnt                               int64
	// globalBuildRowCnt is independent of the currently loaded spill bucket.
	// MARK join needs the global empty-build fact for SQL three-valued logic.
	globalBuildRowCnt int64

	leftBat          *batch.Batch
	resBat           *batch.Batch
	outputRowLimit   int
	buildAreaChecked bool
	checkBuildArea   bool
	checkProbeArea   bool
	pendingOutput    outputRow

	lastIdx int
	// process idx for zvs and vs, which returned by hashmap.Iterator.Find()
	// guarantee: vs[ctr.vsIdx] is the result of inbat[ctr.lastIdx]
	lookups *pairLookups
	vsIdx   int
	zvs     []int64
	vs      []uint64
	sels    []int32
	// gatherRows is allocated lazily and reused for bounded build-side gathers.
	gatherRows []int32

	leftRowMatched bool

	probeState probeState

	// Pre-computed per-query flags — avoid method calls in per-row probe loop.
	probeHashOnPK      bool // The built map has an identity group-to-row mapping.
	probeEmitUnmatched bool // EmitUnmatchedProbe()
	probeRightSemiAnti bool // !IsRightSemi() && !IsAnti()
	probeRightJoin     bool
	probeSingle        bool
	probeLeftSingle    bool
	probeLeftSemi      bool
	probeLeftAnti      bool
	probeMark          bool
	buildHasNullKey    bool

	nonEqCondExec colexec.ExpressionExecutor

	batchPairs bool
	pairCols   [2][]int32
	joinBats   []*batch.Batch
	cfs1       []func(*vector.Vector, *vector.Vector, int64, int) error
	cfs2       []func(*vector.Vector, *vector.Vector, int64, int) error

	eqCondExecs []colexec.ExpressionExecutor
	eqCondVecs  []*vector.Vector

	skipProbe bool

	mp *message.JoinMap

	rightRowsMatched *bitmap.Bitmap
	rightMatchedIter bitmap.Iterator
	bitmapSynced     bool

	maxAllocSize int64

	probeRows *distinctProbeRows

	// spill support
	spillEngine       *spillutil.SpillEngine
	spillThreshold    int64
	probeBucketActive bool // true while reading probe batches from a bucket
}

type HashJoin struct {
	ctr container

	JoinType    plan.Node_JoinType
	IsRightJoin bool

	ResultCols []colexec.ResultPos
	LeftTypes  []types.Type
	RightTypes []types.Type
	NonEqCond  *plan.Expr
	EqConds    [][]*plan.Expr
	// SingleDistinctKey is the one-based build column for left SINGLE.
	SingleDistinctKey int32

	Mailbox *BitmapMailbox
	NumCPU  uint64

	HashOnPK              bool
	CanSkipProbe          bool
	DuplicateWarningName  string
	DuplicateWarningTypes []plan.Type
	WarningOrdinal        int32
	DistinctProbe         bool // Local hint from an enclosing UNION DISTINCT, never required for correctness.

	IsShuffle  bool
	ShuffleIdx int32

	IsMerger           bool
	RuntimeFilterSpecs []*plan.RuntimeFilterSpec
	JoinMapTag         int32
	SpillThreshold     int64
	allocationAccount  *mpool.AllocationAccount
	resultAllocation   *vector.AllocationAccountSelection
	// recursiveProbe is derived from the operator tree during Prepare. An empty
	// build must still drain a recursive probe until its round marker.
	recursiveProbe bool

	vm.OperatorBase
}

func (hashJoin *HashJoin) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if hashJoin.allocationAccount != nil &&
		hashJoin.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if hashJoin.allocationAccount == account {
		return nil
	}
	selection, err := vector.NewAllocationAccountSelection(
		account,
		hashbuild.HashBuildAllocationOwner,
		hashJoinAllocationSiteResultData,
		hashJoinAllocationSiteResultArea,
		hashJoinAllocationSiteResultNulls,
		hashJoinAllocationSiteResultGrouping,
	)
	if err != nil {
		return err
	}
	hashJoin.allocationAccount = account
	hashJoin.resultAllocation = selection
	return nil
}

func (hashJoin *HashJoin) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if hashJoin.allocationAccount == nil {
		return nil
	}
	if hashJoin.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if hashJoin.ctr.mp != nil || hashJoin.ctr.spillEngine != nil ||
		len(hashJoin.ctr.eqCondExecs) != 0 ||
		hashJoin.ctr.nonEqCondExec != nil ||
		hashJoin.ctr.rightRowsMatched != nil ||
		hashJoin.ctr.resBat != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if hashJoin.NumCPU > 1 && !hashJoin.Mailbox.Terminal() {
		return mpool.ErrAllocationAccountInvariant
	}
	hashJoin.allocationAccount = nil
	hashJoin.resultAllocation = nil
	return nil
}

func (hashJoin *HashJoin) GetOperatorBase() *vm.OperatorBase {
	return &hashJoin.OperatorBase
}

func (hashJoin *HashJoin) NeedBuildBatches() bool {
	if hashJoin.NonEqCond != nil || hashJoin.SingleDistinctKey != 0 {
		return true
	}
	for _, rp := range hashJoin.ResultCols {
		if rp.Rel == 1 {
			return true
		}
	}
	return false
}

func init() {
	reuse.CreatePool[HashJoin](
		func() *HashJoin {
			return &HashJoin{}
		},
		func(a *HashJoin) {
			*a = HashJoin{}
		},
		reuse.DefaultOptions[HashJoin]().
			WithEnableChecker(),
	)
}

func (hashJoin HashJoin) TypeName() string {
	return opName
}

func NewArgument() *HashJoin {
	return reuse.Alloc[HashJoin](nil)
}

func (hashJoin *HashJoin) Release() {
	if hashJoin != nil {
		reuse.Free[HashJoin](hashJoin, nil)
	}
}

func (hashJoin *HashJoin) ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (hashJoin *HashJoin) Reset(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &hashJoin.ctr
	hashmap.IteratorClearOwner(ctr.itr)
	ctr.itr = nil
	if !ctr.bitmapSynced && hashJoin.NumCPU > 1 && !hashJoin.IsMerger {
		hashJoin.Mailbox.Send(nil)
	}
	if hashJoin.NumCPU > 1 && hashJoin.IsMerger {
		hashJoin.Mailbox.SealAndDrain(proc.Mp())
	}
	ctr.cleanBucketBatches(proc)
	ctr.cleanEqCondExecutors()
	ctr.cleanHashMap()
	ctr.cleanNonEqCondExecutor()
	if ctr.resBat != nil {
		ctr.resBat.Clean(proc.GetMPool())
		ctr.resBat = nil
	}
	ctr.freeRightRowsMatched(proc)
	ctr.rightMatchedIter = nil
	ctr.skipProbe = false
	ctr.bitmapSynced = false
	ctr.probeMark = false
	ctr.buildHasNullKey = false
	ctr.globalBuildRowCnt = 0
	ctr.state = Build
	ctr.probeState = psNextBatch
	ctr.lastIdx = 0
	if hashJoin.OpAnalyzer != nil {
		hashJoin.OpAnalyzer.Alloc(ctr.maxAllocSize)
	}
	ctr.leftBat = nil
	ctr.probeRows = nil
	ctr.maxAllocSize = 0
}

func (hashJoin *HashJoin) Free(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &hashJoin.ctr
	ctr.probeRows = nil
	ctr.cleanBatch(proc)
	ctr.cleanBucketBatches(proc)
	ctr.cleanEqCondExecutors()
	ctr.cleanHashMap()
	ctr.cleanNonEqCondExecutor()
}

func (ctr *container) cleanNonEqCondExecutor() {
	if ctr.nonEqCondExec != nil {
		ctr.nonEqCondExec.Free()
		ctr.nonEqCondExec = nil
	}
}

func (ctr *container) cleanBatch(proc *process.Process) {
	ctr.rightBats = nil
	if ctr.resBat != nil {
		ctr.resBat.Clean(proc.GetMPool())
		ctr.resBat = nil
	}
	for i := range ctr.joinBats {
		if ctr.joinBats[i] != nil {
			ctr.joinBats[i].Clean(proc.Mp())
			ctr.joinBats[i] = nil
		}
	}
	ctr.freeRightRowsMatched(proc)
}

func (ctr *container) freeRightRowsMatched(proc *process.Process) {
	colexec.FreeAccountedBitmap(ctr.rightRowsMatched, proc.Mp())
	ctr.rightRowsMatched = nil
}

func (ctr *container) cleanBucketBatches(proc *process.Process) {
	ctr.probeBucketActive = false
	if ctr.spillEngine != nil {
		ctr.spillEngine.Cleanup(proc)
		ctr.spillEngine = nil
	}
}

func (ctr *container) cleanHashMap() {
	// The remaining match group belongs to the current JoinMap.
	ctr.sels = nil
	ctr.gatherRows = nil
	ctr.lookups, ctr.vs, ctr.zvs = nil, nil, nil
	ctr.buildAreaChecked = false
	ctr.checkBuildArea = false
	ctr.checkProbeArea = false
	ctr.pendingOutput = outputRow{}
	hashmap.IteratorClearOwner(ctr.itr)
	ctr.itr = nil
	if ctr.mp != nil {
		ctr.mp.Free()
		ctr.mp = nil
	}
}

func (ctr *container) cleanEqCondExecutors() {
	for i := range ctr.eqCondExecs {
		if ctr.eqCondExecs[i] != nil {
			ctr.eqCondExecs[i].Free()
		}
	}
	ctr.eqCondExecs = nil
	ctr.eqCondVecs = nil
}

func (hashJoin *HashJoin) IsInner() bool {
	return hashJoin.JoinType == plan.Node_INNER
}

func (hashJoin *HashJoin) IsLeftOuter() bool {
	return hashJoin.JoinType == plan.Node_LEFT
}

func (hashJoin *HashJoin) IsRightOuter() bool {
	return hashJoin.JoinType == plan.Node_RIGHT
}

func (hashJoin *HashJoin) IsFullOuter() bool {
	return hashJoin.JoinType == plan.Node_OUTER
}

func (hashJoin *HashJoin) IsSemi() bool {
	return hashJoin.JoinType == plan.Node_SEMI
}

func (hashJoin *HashJoin) IsLeftSemi() bool {
	return !hashJoin.IsRightJoin && hashJoin.JoinType == plan.Node_SEMI
}

func (hashJoin *HashJoin) IsRightSemi() bool {
	return hashJoin.IsRightJoin && hashJoin.JoinType == plan.Node_SEMI
}

func (hashJoin *HashJoin) IsAnti() bool {
	return hashJoin.JoinType == plan.Node_ANTI
}

func (hashJoin *HashJoin) IsLeftAnti() bool {
	return !hashJoin.IsRightJoin && hashJoin.JoinType == plan.Node_ANTI
}

func (hashJoin *HashJoin) IsRightAnti() bool {
	return hashJoin.IsRightJoin && hashJoin.JoinType == plan.Node_ANTI
}

func (hashJoin *HashJoin) IsSingle() bool {
	return hashJoin.JoinType == plan.Node_SINGLE
}

func (hashJoin *HashJoin) IsMark() bool {
	return hashJoin.JoinType == plan.Node_MARK
}

func (hashJoin *HashJoin) IsLeftSingle() bool {
	return !hashJoin.IsRightJoin && hashJoin.JoinType == plan.Node_SINGLE
}

func (hashJoin *HashJoin) IsRightSingle() bool {
	return hashJoin.IsRightJoin && hashJoin.JoinType == plan.Node_SINGLE
}

// EmitUnmatchedProbe reports whether the join must emit unmatched rows from
// the probe (left) side. True for LEFT OUTER, LEFT SINGLE, LEFT ANTI, and
// FULL OUTER joins.
func (hashJoin *HashJoin) EmitUnmatchedProbe() bool {
	return hashJoin.IsLeftOuter() || hashJoin.IsLeftSingle() || hashJoin.IsLeftAnti() || hashJoin.IsFullOuter()
}

// EmitUnmatchedBuild reports whether the join must emit unmatched rows from
// the build (right) side. True when IsRightJoin is set (RIGHT-flavoured joins,
// including RIGHT OUTER / RIGHT SEMI / RIGHT ANTI / RIGHT SINGLE / RIGHT
// DEDUP), or for FULL OUTER which always needs both sides.
func (hashJoin *HashJoin) EmitUnmatchedBuild() bool {
	return hashJoin.IsRightJoin || hashJoin.IsFullOuter()
}

func (ctr *container) setSpillThreshold(threshold int64) {
	ctr.spillThreshold = colexec.ResolveSpillThreshold(threshold)
}
