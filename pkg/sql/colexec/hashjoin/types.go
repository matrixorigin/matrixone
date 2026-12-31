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
	"context"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"sync"
	"sync/atomic"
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
const hashJoinAllocationSiteAsofIndex mpool.AllocationSite = 106

const (
	hashJoinAllocationSiteResultData mpool.AllocationSite = iota + 102
	hashJoinAllocationSiteResultArea
	_ // reserved: was hashJoinAllocationSiteResultNulls
	_ // reserved: was hashJoinAllocationSiteResultGrouping
)

const (
	hashJoinAllocationSiteAsofCandidateData mpool.AllocationSite = iota + 107
	hashJoinAllocationSiteAsofCandidateArea
	_ // reserved: was hashJoinAllocationSiteAsofCandidateNulls
	_ // reserved: was hashJoinAllocationSiteAsofCandidateGrouping
	hashJoinAllocationSiteAsofCandidateState
)

type container struct {
	state       int
	itr         hashmap.Iterator
	rightBats   []*batch.Batch
	rightRowCnt int64
	// globalBuildRowCnt is independent of the currently loaded spill bucket.
	// MARK join needs the global empty-build fact for SQL three-valued logic.
	globalBuildRowCnt int64
	// Borrowed from eqCondExecs/nonEqCondExec; never freed independently.
	joinDiagnosticActivation []colexec.ExpressionExecutor
	joinDiagnosticActivated  bool

	leftBat *batch.Batch
	resBat  *batch.Batch
	// resBatMP is the pool resBat was created with (the result view).
	resBatMP         *mpool.MPool
	outputRowLimit   int
	buildAreaChecked bool
	checkBuildArea   bool
	checkProbeArea   bool
	pendingOutput    outputRow
	// Upper bound for one retained build value in the inner gather.
	gatherBuildRowBytes int64

	lastIdx int
	// process idx for zvs and vs, which returned by hashmap.Iterator.Find()
	// guarantee: vs[ctr.vsIdx] is the result of inbat[ctr.lastIdx]
	vsIdx int
	zvs   []int64
	vs    []uint64
	// memberHits tests the probe batch against a membership build map; memberVs and
	// memberZvs are its chunk in the vs and zvs form.
	memberHits []uint8
	memberVs   []uint64
	memberZvs  []int64
	sels       []int32

	leftRowMatched bool

	probeState probeState

	// Pre-computed per-query flags — avoid method calls in per-row probe loop.
	probeHashOnPK          bool // HashOnPK || mp.HashOnUnique()
	probeEmitUnmatched     bool // EmitUnmatchedProbe()
	probeRightSemiAnti     bool // !IsRightSemi() && !IsAnti()
	probeTrackBuildMatches bool // EmitUnmatchedBuild()
	probeSingle            bool
	probeLeftSingle        bool
	probeLeftSemi          bool
	probeLeftAnti          bool
	probeMark              bool
	// probeResidualMarks: check the residual of a RIGHT SEMI / RIGHT ANTI
	// join over a whole probe chunk (residual_marks.go).
	probeResidualMarks bool
	buildHasNullKey    bool
	// Null-aware ANTI join (HashJoin.NullAwareOuter, NullAwareList). The list
	// is the build of a left ANTI join and the probe of a RIGHT ANTI join.
	naLeftOuter          bool // left ANTI, outer key may be NULL: drop it while the list has rows
	naLeftList           bool // left ANTI, list key may be NULL: a NULL list key drops every row
	naRightOuter         bool // RIGHT ANTI, outer key may be NULL: match those build rows while the list has rows
	naRightList          bool // RIGHT ANTI, list key may be NULL: a NULL probe key matches every build row
	naProbeRows          bool // the list (probe of a RIGHT ANTI join) has a row
	naProbeNull          bool // ... and a NULL key
	naFactsDone          bool // this bucket told the others that its part of the list is complete
	naListHasRow         bool // the build got the mark: another bucket's part of the list has a row
	asofLeftCol          int
	asofResidualEquality bool
	asofStrict           bool
	asofIndexes          []asofIndex
	asofIndexCount       int
	// The build-left ASOF path retains the logical left input and scans the
	// logical right input once. Small actual equality groups keep candidate
	// slots aligned by materialized left-row ordinal. If any actual group is
	// larger than the direct-work bound, all groups share one range-update tree:
	// the leaves are ordered by equality group and logical-left timestamp, and
	// every retained candidate slot is one tree node.
	asofBuildLeftBestTimes []int64
	// Sequence breaks equal-timestamp ties across different range-tree nodes in
	// favor of the first row in the physical logical-right stream.
	asofBuildLeftBestSequences []uint64
	asofBuildLeftMatched       []uint8
	// Indexed candidates share one retained right payload across every tree
	// node updated by the same source row. Refcounts make superseded payload
	// slots reusable without copying a full right row O(log L) times.
	asofBuildLeftNodePayload      []int32
	asofBuildLeftPayloadRefs      []int32
	asofBuildLeftPayloadLive      []uint8
	asofBuildLeftFreePayloadSlots []int32
	asofBuildLeftFreePayloadCount int
	asofBuildLeftNextPayload      int
	// asofBuildLeftBatchRows records at most one source row per candidate slot
	// for the current physical-right input batch. touchedSlots avoids scanning
	// every slot after a small batch and is bounded by the slot count.
	asofBuildLeftBatchRows    []int32
	asofBuildLeftTouchedSlots []int32
	asofBuildLeftTouchedCount int
	// Indexed mode metadata is immutable for one JoinMap/spill generation.
	// groups are addressed by JoinMap group id; order stores logical-left row
	// ordinals sorted by timestamp inside each contiguous group range; leafPos
	// maps a materialized left ordinal back to its point-query position.
	asofBuildLeftGroups        []asofBuildLeftGroup
	asofBuildLeftOrder         []int32
	asofBuildLeftLeafPos       []int32
	asofBuildLeftIndexed       bool
	asofBuildLeftProbeSequence uint64
	asofBuildLeftBestRight     *batch.Batch
	// asofBuildLeftBestRightMP is the candidate-account view the retained
	// right payload grows through.
	asofBuildLeftBestRightMP *mpool.MPool
	asofBuildLeftInitialized bool
	asofBuildLeftFinalRow    int64
	asofBuildLeftLiveBytes   int64
	asofBuildLeftDeadBytes   int64

	nonEqCondExec colexec.ExpressionExecutor

	joinBats       []*batch.Batch
	residual       residualMarks
	uniqueResidual uniqueResiduals

	cfs1 []func(*vector.Vector, *vector.Vector, int64, int) error
	cfs2 []func(*vector.Vector, *vector.Vector, int64, int) error

	eqCondExecs []colexec.ExpressionExecutor
	eqCondVecs  []*vector.Vector

	skipProbe bool

	// probeLeftUnique: a LEFT, FULL or left SINGLE join whose result columns all
	// come from the probe or the build side (left_unique.go). With distinct
	// build keys and no other condition, each probe row gives one output row.
	probeLeftUnique bool
	// The probe rows of the current result batch in left_unique.go's path:
	// leftUniqueRows rows from leftUniqueFirst on.
	leftUniqueFirst, leftUniqueRows int
	// One-row NULL vectors per result column, the source of the rows
	// without a match in left_unique.go's gathers; freed with the result batch.
	leftUniqueNulls []*vector.Vector

	mp *message.JoinMap

	rightRowsMatched *bitmap.Bitmap
	rightMatchedIter bitmap.Iterator
	bitmapSynced     bool

	maxAllocSize int64

	// spill support
	spillEngine       *spillutil.SpillEngine
	spillCleanup      spillutil.PendingSpillCleanup
	spillThreshold    int64
	autoSpill         bool
	probeBucketActive bool // true while reading probe batches from a bucket

	exactKeySet *docfilter.CbitmapFilter // borrowed from mp until cleanHashMap
}

type asofIndexOrder uint8

const (
	asofIndexEmpty asofIndexOrder = iota
	asofIndexAscending
	asofIndexDescending
	asofIndexLinear
	asofIndexSorted
)

// asofIndexEntry is the cache-friendly representation used only after an
// unordered equality group proves hot enough to amortize sorting. Ordinal is
// the position in the immutable JoinMap selection; reverse ordinal order for
// equal timestamps preserves the first materialized row during predecessor
// search.
type asofIndexEntry struct {
	value   int64
	row     int32
	ordinal int32
}

// asofIndex keeps all equality-group metadata in an accounted open-addressed
// table. Time-ordered groups search the immutable JoinMap selection directly.
// An unordered group starts with one-best-row linear scans and owns a sorted
// entry slice only after repeated probes amortize its construction cost.
type asofIndex struct {
	key            uint64
	entries        []asofIndexEntry
	candidateCount int32
	validCount     int32
	linearProbes   uint32
	order          asofIndexOrder
	occupied       bool
}

// asofBuildLeftGroup identifies one half-open range in asofBuildLeftOrder.
// It is pointer-free because it is allocated from the off-heap query mpool.
type asofBuildLeftGroup struct {
	start  int32
	length int32
}

type HashJoin struct {
	siblingLookup lookupProbeState
	// ExistenceOnly emits a Boolean marker for a proven EXISTS consumer.
	// Ordinary MARK retains its three-valued comparison contract.
	ExistenceOnly bool
	// NullAwareOuter and NullAwareList make an ANTI join follow
	// x NOT IN (list) when the outer key, or the list key, may be NULL: no
	// row when the list has a NULL key, and a row with a NULL key only when
	// the list is empty.
	NullAwareOuter bool
	NullAwareList  bool
	// Facts is shared by the buckets of one shuffled null-aware ANTI join that
	// run in one process (NullAwareOuter only). Only a bucket that holds an
	// outer row with a NULL key reads it.
	Facts *ListFacts
	ctr   container

	JoinType    plan.Node_JoinType
	IsRightJoin bool

	ResultCols                    []colexec.ResultPos
	LeftTypes                     []types.Type
	RightTypes                    []types.Type
	NonEqCond                     *plan.Expr
	EqConds                       [][]*plan.Expr
	OwnsConstantFilterDiagnostics bool
	JoinDiagnostic                *colexec.DeferredJoinDiagnostic

	Mailbox *BitmapMailbox
	NumCPU  uint64

	HashOnPK     bool
	CanSkipProbe bool
	// EmitCompressedRowCount is an explicit planner/executor contract. It is
	// valid only when a scalar, single COUNT(*) directly consumes this join.
	EmitCompressedRowCount bool

	IsShuffle  bool
	ShuffleIdx int32

	IsMerger           bool
	RuntimeFilterSpecs []*plan.RuntimeFilterSpec
	JoinMapTag         int32
	SpillThreshold     int64
	AsofRightCol       int32
	// AsofBuildLeft selects the bounded-memory physical path for a memory-cheaper
	// logical left input: build/hash the left rows, stream the logical right,
	// retain bounded predecessor candidates, then finalize the left rows.
	AsofBuildLeft           bool
	allocationAccount       *mpool.AllocationAccount
	resultAllocation        *mpool.AccountBinding
	asofCandidateAllocation *mpool.AccountBinding
	// recursiveProbe is derived from the operator tree during Prepare. An empty
	// build must still drain a recursive probe until its round marker.
	recursiveProbe bool
	// probeDecision, if set, learns once per run whether the join skips its probe.
	probeDecision func(skipped bool)

	vm.OperatorBase

	extremum *ExtremumProbe

	// Fixed scratch for one Find chunk; every selected slot is overwritten.
	// Keep it last to preserve the locality of existing hot state/config fields.
	// Operator ownership avoids per-chunk heap escapes through Vector.Union.
	uniqueLeftRows  [hashmap.UnitLimit]int64
	uniqueRightRows [hashmap.UnitLimit]int64
}

// EmptyBuildSkipsProbe reports whether this join ends without reading its probe
// input when its build is empty. A recursive probe is still read.
func (hashJoin *HashJoin) EmptyBuildSkipsProbe() bool {
	if hashJoin.AsofBuildLeft {
		return true // the build is the preserved side; see callAsofBuildLeft
	}
	// TODO: early terminate the probe side for shuffle join
	return !hashJoin.EmitUnmatchedProbe() && !hashJoin.IsMark() && !hashJoin.IsShuffle
}

// OnProbeDecision sets the function that the join calls when its build is known,
// before it reads any probe input. A failed build is no decision.
func (hashJoin *HashJoin) OnProbeDecision(f func(skipped bool)) { hashJoin.probeDecision = f }

func (hashJoin *HashJoin) decideProbe(skipped bool) {
	if hashJoin.probeDecision != nil {
		hashJoin.probeDecision(skipped)
	}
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
	selection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		hashJoinAllocationSiteResultData,
	)
	if err != nil {
		return err
	}
	asofCandidateSelection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		hashJoinAllocationSiteAsofCandidateData,
	)
	if err != nil {
		return err
	}
	hashJoin.allocationAccount = account
	hashJoin.resultAllocation = selection
	hashJoin.asofCandidateAllocation = asofCandidateSelection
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
		len(hashJoin.ctr.asofIndexes) != 0 ||
		len(hashJoin.ctr.asofBuildLeftBestTimes) != 0 ||
		len(hashJoin.ctr.asofBuildLeftBestSequences) != 0 ||
		len(hashJoin.ctr.asofBuildLeftMatched) != 0 ||
		len(hashJoin.ctr.asofBuildLeftNodePayload) != 0 ||
		len(hashJoin.ctr.asofBuildLeftPayloadRefs) != 0 ||
		len(hashJoin.ctr.asofBuildLeftPayloadLive) != 0 ||
		len(hashJoin.ctr.asofBuildLeftFreePayloadSlots) != 0 ||
		len(hashJoin.ctr.asofBuildLeftBatchRows) != 0 ||
		len(hashJoin.ctr.asofBuildLeftTouchedSlots) != 0 ||
		len(hashJoin.ctr.asofBuildLeftGroups) != 0 ||
		len(hashJoin.ctr.asofBuildLeftOrder) != 0 ||
		len(hashJoin.ctr.asofBuildLeftLeafPos) != 0 ||
		hashJoin.ctr.asofBuildLeftBestRight != nil ||
		hashJoin.ctr.asofBuildLeftInitialized ||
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
	hashJoin.asofCandidateAllocation = nil
	return nil
}

// resultMP returns the pool result-batch vectors grow through: the result
// account view when an account is bound, otherwise proc's pool.
func (hashJoin *HashJoin) resultMP(proc *process.Process) (*mpool.MPool, error) {
	return hashJoin.resultAllocation.MP(proc.Mp())
}

func (hashJoin *HashJoin) GetOperatorBase() *vm.OperatorBase {
	return &hashJoin.OperatorBase
}

// ProbesBuildKeyOnly reports whether a hash hit alone decides a probe row's
// output. Duplicate build rows do not need to carry row selections in this case.
func (hashJoin *HashJoin) ProbesBuildKeyOnly() bool {
	if (!hashJoin.IsLeftSemi() && !hashJoin.IsLeftAnti()) || hashJoin.NonEqCond != nil {
		return false
	}
	for _, col := range hashJoin.ResultCols {
		if col.Rel != 0 {
			return false
		}
	}
	return true
}

func (hashJoin *HashJoin) NeedBuildBatches() bool {
	if hashJoin.IsAsof() {
		return true
	}
	if hashJoin.NonEqCond != nil {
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

func (hashJoin *HashJoin) Reset(proc *process.Process, pipelineFailed bool, err error) {
	hashJoin.siblingLookup = lookupProbeState{}
	if hashJoin.JoinDiagnostic != nil {
		hashJoin.JoinDiagnostic.Reset()
	}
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
	ctr.cleanAsofIndexes(proc)
	ctr.cleanAsofBuildLeftState(proc)
	ctr.cleanEqCondExecutors()
	ctr.cleanHashMap()
	ctr.cleanNonEqCondExecutor()
	ctr.joinDiagnosticActivation = nil
	ctr.joinDiagnosticActivated = false
	ctr.cleanBatch(proc)
	ctr.rightMatchedIter = nil
	ctr.skipProbe = false
	ctr.bitmapSynced = false
	ctr.probeMark = false
	ctr.probeResidualMarks = false
	ctr.uniqueResidual.valid = false
	ctr.buildHasNullKey = false
	ctr.asofLeftCol = -1
	ctr.asofStrict = false
	ctr.asofResidualEquality = false
	ctr.globalBuildRowCnt = 0
	ctr.state = Build
	ctr.probeState = psNextBatch
	ctr.lastIdx = 0
	if hashJoin.OpAnalyzer != nil {
		hashJoin.OpAnalyzer.Alloc(ctr.maxAllocSize)
	}
	ctr.leftBat = nil
	ctr.maxAllocSize = 0
}

func (hashJoin *HashJoin) Free(proc *process.Process, pipelineFailed bool, err error) {
	hashJoin.siblingLookup = lookupProbeState{}
	if hashJoin.JoinDiagnostic != nil {
		hashJoin.JoinDiagnostic.Reset()
	}
	ctr := &hashJoin.ctr
	ctr.cleanAsofIndexes(proc)
	ctr.cleanAsofBuildLeftState(proc)
	ctr.cleanBatch(proc)
	ctr.cleanBucketBatches(proc)
	ctr.cleanEqCondExecutors()
	ctr.cleanHashMap()
	ctr.cleanNonEqCondExecutor()
	ctr.joinDiagnosticActivation = nil
	ctr.joinDiagnosticActivated = false
}

func (ctr *container) cleanAsofIndexes(proc *process.Process) {
	if proc != nil {
		for _, index := range ctr.asofIndexes {
			mpool.FreeSlice(proc.Mp(), index.entries)
		}
		mpool.FreeSlice(proc.Mp(), ctr.asofIndexes)
	}
	ctr.asofIndexes = nil
	ctr.asofIndexCount = 0
}

func (ctr *container) cleanAsofBuildLeftState(proc *process.Process) {
	if ctr.asofBuildLeftBestRight != nil && proc != nil {
		ctr.asofBuildLeftBestRight.Clean(ctr.asofBuildLeftBestRightMP)
	}
	if proc != nil {
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftBestTimes)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftBestSequences)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftMatched)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftNodePayload)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftPayloadRefs)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftPayloadLive)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftFreePayloadSlots)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftBatchRows)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftTouchedSlots)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftGroups)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftOrder)
		mpool.FreeSlice(proc.Mp(), ctr.asofBuildLeftLeafPos)
	}
	ctr.asofBuildLeftBestTimes = nil
	ctr.asofBuildLeftBestSequences = nil
	ctr.asofBuildLeftMatched = nil
	ctr.asofBuildLeftNodePayload = nil
	ctr.asofBuildLeftPayloadRefs = nil
	ctr.asofBuildLeftPayloadLive = nil
	ctr.asofBuildLeftFreePayloadSlots = nil
	ctr.asofBuildLeftFreePayloadCount = 0
	ctr.asofBuildLeftNextPayload = 0
	ctr.asofBuildLeftBatchRows = nil
	ctr.asofBuildLeftTouchedSlots = nil
	ctr.asofBuildLeftTouchedCount = 0
	ctr.asofBuildLeftGroups = nil
	ctr.asofBuildLeftOrder = nil
	ctr.asofBuildLeftLeafPos = nil
	ctr.asofBuildLeftIndexed = false
	ctr.asofBuildLeftProbeSequence = 0
	ctr.asofBuildLeftBestRight = nil
	ctr.asofBuildLeftBestRightMP = nil
	ctr.asofBuildLeftInitialized = false
	ctr.asofBuildLeftFinalRow = 0
	ctr.asofBuildLeftLiveBytes = 0
	ctr.asofBuildLeftDeadBytes = 0
}

func (ctr *container) cleanNonEqCondExecutor() {
	if ctr.nonEqCondExec != nil {
		ctr.nonEqCondExec.Free()
		ctr.nonEqCondExec = nil
	}
}

func (ctr *container) cleanBatch(proc *process.Process) {
	ctr.rightBats = nil
	for i, null := range ctr.leftUniqueNulls {
		if null != nil {
			null.Free(ctr.resBatMP)
			ctr.leftUniqueNulls[i] = nil
		}
	}
	if ctr.resBat != nil {
		ctr.resBat.Clean(ctr.resBatMP)
		ctr.resBat = nil
		ctr.resBatMP = nil
	}
	for i := range ctr.joinBats {
		if ctr.joinBats[i] != nil {
			ctr.joinBats[i].Clean(proc.Mp())
			ctr.joinBats[i] = nil
		}
	}
	ctr.cfs1 = nil
	ctr.cfs2 = nil
	for i := range ctr.residual.bats {
		if ctr.residual.bats[i] != nil {
			ctr.residual.bats[i].Clean(proc.Mp())
			ctr.residual.bats[i] = nil
		}
	}
	ctr.residual.cols = [2][]int32{}
	ctr.freeRightRowsMatched(proc)
}

// newRightRowsMatched replaces the bitmap of matched build rows with an empty
// one for the current build. Each probe worker keeps its own, as large as the
// build, and those of workers that are done wait for the merger: they count
// against the statement's memory.
func (ctr *container) newRightRowsMatched(hashJoin *HashJoin, proc *process.Process) (err error) {
	ctr.rightRowsMatched.Free()
	ctr.rightRowsMatched = nil
	mp := proc.Mp()
	if hashJoin.allocationAccount != nil {
		mp, err = mp.WithAccount(
			hashJoin.allocationAccount,
			mpool.AllocationOwnerHashBuild,
			hashJoinAllocationSiteMatchedRows,
			mpool.AllocationCapacityClassDefault,
		)
		if err != nil {
			return err
		}
	}
	ctr.rightRowsMatched, err = colexec.NewRowBitmap(ctr.rightRowCnt, mp)
	return err
}

func (ctr *container) freeRightRowsMatched(proc *process.Process) {
	ctr.rightRowsMatched.Free()
	ctr.rightRowsMatched = nil
}

func (ctr *container) cleanBucketBatches(proc *process.Process) {
	ctr.probeBucketActive = false
	ctr.spillCleanup.CleanupEngine(proc, &ctr.spillEngine)
}

func (ctr *container) cleanHashMap() {
	ctr.exactKeySet = nil
	// The remaining match group belongs to the current JoinMap.
	ctr.sels = nil
	ctr.buildAreaChecked = false
	ctr.checkBuildArea = false
	ctr.gatherBuildRowBytes = 0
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

// CanPruneSpillMisses requires the same hash representation on both sides
// and no observable work for a row that has no matching build key.
func (hashJoin *HashJoin) CanPruneSpillMisses() bool {
	if hashJoin.IsRightJoin || hashJoin.ExistenceOnly || (!hashJoin.IsInner() && !hashJoin.IsLeftSemi()) || hashJoin.AsofBuildLeft ||
		hashJoin.NonEqCond != nil || hashJoin.JoinDiagnostic != nil || hashJoin.OwnsConstantFilterDiagnostics ||
		len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) == 0 || len(hashJoin.EqConds[0]) != len(hashJoin.EqConds[1]) {
		return false
	}
	for i, l := range hashJoin.EqConds[0] {
		r := hashJoin.EqConds[1][i]
		if l == nil || r == nil || l.GetCol() == nil || r.GetCol() == nil || l.Typ.Id != r.Typ.Id || !types.T(l.Typ.Id).IsInteger() {
			return false
		}
	}
	return true
}

func (hashJoin *HashJoin) IsInner() bool {
	return hashJoin.JoinType == plan.Node_INNER
}

func (hashJoin *HashJoin) IsLeftOuter() bool {
	return hashJoin.JoinType == plan.Node_LEFT || hashJoin.JoinType == plan.Node_ASOF_LEFT
}

func (hashJoin *HashJoin) IsAsof() bool {
	return hashJoin.JoinType == plan.Node_ASOF || hashJoin.JoinType == plan.Node_ASOF_LEFT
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
	ctr.autoSpill = threshold == 0
	ctr.spillThreshold = colexec.ResolveSpillThreshold(threshold)
}

// ListFacts tells the buckets of one shuffled null-aware
// ANTI join whether the whole list has a row. A bucket reports a row of its
// part of the list as soon as it sees one, and reports once when its part is
// complete. A reader waits until a row was reported or every bucket is done;
// in a join without an outer NULL key nobody reads.
type ListFacts struct {
	buckets int32
	rows    atomic.Bool
	done    atomic.Int32
	wake    chan struct{}
	once    sync.Once
}

func NewListFacts(buckets int) *ListFacts {
	return &ListFacts{buckets: int32(buckets), wake: make(chan struct{})}
}

func (f *ListFacts) SawRow() {
	if f != nil && f.rows.CompareAndSwap(false, true) {
		f.once.Do(func() { close(f.wake) })
	}
}

func (f *ListFacts) Done() {
	if f != nil && f.done.Add(1) >= f.buckets {
		f.once.Do(func() { close(f.wake) })
	}
}

// HasRows reports whether any bucket's part of the list has a row.
func (f *ListFacts) HasRows(ctx context.Context) bool {
	if f.rows.Load() {
		return true
	}
	select {
	case <-f.wake:
	case <-ctx.Done():
	}
	return f.rows.Load()
}

// keyHasNull reports whether a key vector has a NULL within its logical
// length. A vector shortened by SetLength (LIMIT) may keep NULL bits past it.
func keyHasNull(vec *vector.Vector) bool {
	if vec == nil || vec.Length() == 0 {
		return false
	}
	if vec.IsConstNull() {
		return true
	}
	if vec.IsConst() {
		return false
	}
	return vec.GetNulls().GetBitmap().CountRange(0, uint64(vec.Length())) > 0
}
