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

package hashbuild

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "hash_build"

func (hashBuild *HashBuild) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": hash build ")
}

func (hashBuild *HashBuild) OpType() vm.OpType {
	return vm.HashBuild
}

func (hashBuild *HashBuild) Prepare(proc *process.Process) (err error) {
	if hashBuild.DirectInput && (!hashBuild.NeedBatches || hashBuild.IsShuffle || hashBuild.RuntimeFilterSpec != nil) {
		return moerr.NewInternalError(proc.Ctx, "invalid direct hash build")
	}
	// A HashBuild can be reused after Reset.  The terminal gate belongs to the
	// new execution generation; the old MessageBoard is reset by the pipeline
	// before this generation's consumers are started.
	hashBuild.ctr.terminalMu.Lock()
	atomic.StoreUint32(&hashBuild.ctr.terminalPublished, 0)
	hashBuild.ctr.runtimeFilterDone = false
	hashBuild.ctr.diagnosticsLogged = false
	// spillFS is borrowed from the execution Process. Never carry that
	// generation-scoped service into a reused operator: the next Process may
	// resolve a different LOCAL service (or the old one may already be closed).
	hashBuild.ctr.spillFS = nil
	hashBuild.ctr.terminalMu.Unlock()

	if hashBuild.OpAnalyzer == nil {
		hashBuild.OpAnalyzer = process.NewAnalyzer(hashBuild.GetIdx(), hashBuild.IsFirst, hashBuild.IsLast, "hash build")
	} else {
		hashBuild.OpAnalyzer.Reset()
	}
	if err = hashBuild.beginLocalDomain(proc); err != nil {
		return err
	}

	hashBuild.ctr.setSpillThreshold(hashBuild.SpillThreshold)
	hashBuild.ctr.autoSpillTriggered = false
	hashBuild.ctr.autoSpillLimitAtTrigger = 0
	hashBuild.ctr.spillUUID = fmt.Sprintf("hb_%d", hashBuildSpillSequence.Add(1))

	var budget *process.ExecutionResourceGeneration
	spillable := hashBuild.canSpill()
	if spillable {
		budget, err = proc.GetExecutionResourceBudget()
		if err != nil {
			return TerminalBudgetError(proc.Ctx, err)
		}
	}
	hashBuild.ctr.hashmapBuilder.setBudget(budget)
	// Key-only consumers also stage input batches while building the hash map.
	hashBuild.ctr.hashmapBuilder.boundBatchAllocations = !hashBuild.IsShuffle &&
		hashBuild.NeedHashMap && !hashBuild.IsDedup
	if hashBuild.ctr.hashmapBuilder.mapAllocationAccount == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if hashBuild.IsShuffle && hashBuild.RuntimeFilterSpec == nil {
		return moerr.NewInternalError(proc.Ctx, "shuffle hash build must have runtime filter")
	}
	if !hashBuild.NeedHashMap {
		return nil
	}
	if spillable {
		if err = hashBuild.installRecoveryCapacity(budget); err != nil {
			return TerminalBudgetError(proc.Ctx, err)
		}
	}

	hashBuild.ctr.hashmapBuilder.IsDedup = hashBuild.IsDedup
	hashBuild.ctr.hashmapBuilder.DedupBuildKeepLast = hashBuild.DedupBuildKeepLast
	hashBuild.ctr.hashmapBuilder.OnDuplicateAction = hashBuild.OnDuplicateAction
	hashBuild.ctr.hashmapBuilder.DedupColName = hashBuild.DedupColName
	hashBuild.ctr.hashmapBuilder.DedupColTypes = hashBuild.DedupColTypes
	hashBuild.ctr.hashmapBuilder.DedupKeyExprs = hashBuild.DedupKeyExprs
	hashBuild.ctr.hashmapBuilder.AuxiliaryRowIdColIdx = hashBuild.AuxiliaryRowIdColIdx
	hashBuild.ctr.hashmapBuilder.TrackNullKeys = hashBuild.TrackNullKeys
	hashBuild.ctr.hashmapBuilder.RecordNullKeyRows = hashBuild.NullAwareOuter
	hashBuild.ctr.hashmapBuilder.joinDiagnostic = hashBuild.JoinDiagnostic
	if hashBuild.JoinDiagnostic != nil {
		hashBuild.JoinDiagnostic.Prepare(proc)
	}

	err = hashBuild.ctr.hashmapBuilder.Prepare(
		hashBuild.Conditions,
		hashBuild.DelColIdx,
		hashBuild.DedupDeleteMarkerColIdx,
		hashBuild.DedupDeleteKeepColIdxList,
		proc,
		hashBuild.OwnsConstantFilterDiagnostics,
	)
	return TerminalBudgetError(proc.Ctx, err)
}

func (hashBuild *HashBuild) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := hashBuild.OpAnalyzer
	result := vm.NewCallResult()
	ctr := &hashBuild.ctr
	for {
		switch ctr.state {
		case BuildHashMap:
			var err error
			if hashBuild.DirectInput {
				var done bool
				done, err = hashBuild.buildDirectBatches(proc, analyzer)
				if err == nil && !done {
					return vm.CallResult{Status: vm.ExecYield}, nil
				}
			} else {
				err = hashBuild.build(proc, analyzer)
			}
			if err == nil && hashBuild.NeedBatches && ctr.hashmapBuilder.boundBatchAllocations {
				err = ctr.hashmapBuilder.prepareBatchRowEnds(proc)
			}
			if err != nil {
				err = TerminalBudgetError(proc.Ctx, err)
				return vm.CancelResult, hashBuild.finalizeBuildFailure(proc, err)
			}

			ctr.state = HandleRuntimeFilter

		case HandleRuntimeFilter:
			if err := hashBuild.handleRuntimeFilter(proc); err != nil {
				err = TerminalBudgetError(proc.Ctx, err)
				return vm.CancelResult, hashBuild.finalizeBuildFailure(proc, err)
			}

			ctr.state = SendJoinMap

		case SendJoinMap:
			if err := hashBuild.sendJoinMap(proc); err != nil {
				return vm.CancelResult, hashBuild.finalizeBuildFailure(proc, err)
			}
			ctr.state = SendSucceed

		case SendSucceed:
			result.Batch = nil
			result.Status = vm.ExecStop
			return result, nil
		}
	}
}

// buildDirectBatches retains each input once in the existing HashmapBuilder.
// There is no terminal publication until the upstream has actually ended.
func (hashBuild *HashBuild) buildDirectBatches(proc *process.Process, analyzer process.Analyzer) (bool, error) {
	for {
		if err := checkHashBuildCanceled(proc); err != nil {
			return false, err
		}
		input, err := vm.ChildrenCall(hashBuild.GetChildren(0), proc, analyzer)
		if err != nil {
			return false, err
		}
		if input.Status == vm.ExecYield {
			return false, nil
		}
		if input.Batch == nil {
			hashBuild.completeLocalDomain(false)
			builder := &hashBuild.ctr.hashmapBuilder
			if err := builder.Batches.FinishCopies(); err != nil {
				return false, err
			}
			if !hashBuild.NeedHashMap {
				return true, nil
			}
			defer builder.FreeTemporaryVectors(proc)
			defer builder.FreeExecutors()
			err := builder.BuildHashmap(hashBuild.HashOnPK, hashBuild.NeedAllocateSels, false, proc)
			return err == nil, err
		}
		if input.Batch.IsListHasRowMark() {
			hashBuild.ctr.listHasRow = true
			continue
		}
		if input.Batch.IsEmpty() {
			continue
		}
		if err = checkHashBuildCanceled(proc); err != nil {
			return false, err
		}
		if err = hashBuild.addLocalDomainKeys(proc, input.Batch); err != nil {
			return false, err
		}
		if err = hashBuild.ctr.hashmapBuilder.copyBuildBatch(input.Batch, proc); err != nil {
			return false, err
		}
		hashBuild.ctr.hashmapBuilder.InputBatchRowCount += input.Batch.RowCount()
		analyzer.Alloc(int64(input.Batch.Size()))
	}
}

func evaluateMarkWitness(
	proc *process.Process,
	exec colexec.ExpressionExecutor,
	bat *batch.Batch,
) (bool, error) {
	if exec == nil || bat == nil || bat.RowCount() == 0 {
		return false, nil
	}
	vec, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		return false, err
	}
	if vec == nil || vec.GetType().Oid != types.T_bool {
		return false, nil
	}
	if vec.IsConst() {
		if vec.IsConstNull() {
			return false, nil
		}
		vals := vector.MustFixedColNoTypeCheck[bool](vec)
		return len(vals) > 0 && vals[0], nil
	}
	vals := vector.MustFixedColNoTypeCheck[bool](vec)
	nsp := vec.GetNulls()
	n := min(bat.RowCount(), len(vals))
	for i := 0; i < n; i++ {
		if !nsp.Contains(uint64(i)) && vals[i] {
			return true, nil
		}
	}
	return false, nil
}

// sendJoinMap serializes terminal publication with Reset and Free. The defer
// is part of the lifecycle contract: allocation, spill-payload, and message
// hooks may panic, and cleanup must never deadlock trying to reacquire this
// mutex while recovering the active statement.
func (hashBuild *HashBuild) sendJoinMap(proc *process.Process) error {
	ctr := &hashBuild.ctr
	ctr.terminalMu.Lock()
	defer ctr.terminalMu.Unlock()

	if hashBuild.JoinMapTag <= 0 {
		return moerr.NewInternalError(proc.Ctx, "wrong joinmap message tag!")
	}
	if hashBuild.JoinMapRefCnt <= 0 {
		return moerr.NewInternalErrorf(
			proc.Ctx,
			"invalid join map reference count: %d",
			hashBuild.JoinMapRefCnt,
		)
	}
	if atomic.LoadUint32(&ctr.terminalPublished) != 0 {
		if proc.Ctx.Err() != nil {
			return proc.Ctx.Err()
		}
		return moerr.NewQueryInterrupted(proc.Ctx)
	}

	var jm *message.JoinMap
	joinMapOwned := false
	spillPayloadInstalled := false
	defer func() {
		if joinMapOwned && jm != nil {
			if spillPayloadInstalled {
				// Publication did not transfer this map. Detach the files before
				// FreeMemory so failed removals can survive on the producer.
				if payload, err := jm.TakeSpillBuildPayload(); err == nil {
					ctr.retireUnpublishedSpillPayload(payload)
				}
			}
			jm.FreeMemory()
		}
	}()
	spillMode := ctr.spillBundle != nil
	if ctr.hashmapBuilder.InputBatchRowCount > 0 {
		if spillMode {
			jm = message.NewJoinMap(
				message.GroupSels{}, nil, nil, nil, nil, proc.Mp(),
			)
		} else {
			jm = ctr.hashmapBuilder.GetJoinMap(proc.Mp())
			if jm == nil {
				return process.ErrExecutionResourceInvalid
			}
			joinMapOwned = true
			jm.SetMembership(ctr.joinMembership)
			ctr.joinMembership = nil
			jm.SetPushedRuntimeFilterIn(ctr.runtimeFilterIn)
		}
		if spillMode {
			joinMapOwned = true
		}
		jm.SetRowCount(int64(ctr.hashmapBuilder.InputBatchRowCount))
		jm.SetHasNullKey(ctr.hashmapBuilder.HasNullKey)
		jm.IncRef(hashBuild.JoinMapRefCnt)
		if spillMode {
			if ctr.spillBundle == nil || ctr.hashmapBuilder.budget == nil {
				return process.ErrExecutionResourceInvalid
			}
			files, err := ctr.spillBundle.accountedFiles(
				proc.Ctx,
				ctr.hashmapBuilder.budget,
			)
			if err != nil {
				return err
			}
			payload := message.SpillBuildPayload{
				KeyFilter: ctr.spillBundle.keyFilter,
				Files:     files,
				BudgetRef: ctr.hashmapBuilder.budget,
			}
			ctr.spillBundle.keyFilter = nil
			ctr.spillBundle = nil
			if err := jm.SetSpillBuildPayload(payload); err != nil {
				ctr.retireUnpublishedSpillPayload(payload)
				return moerr.NewInternalError(proc.Ctx, err.Error())
			}
			spillPayloadInstalled = true
		}
	}

	if !hashBuild.publishJoinMap(proc, jm) {
		if proc.Ctx.Err() != nil {
			return proc.Ctx.Err()
		}
		return moerr.NewQueryInterrupted(proc.Ctx)
	}
	joinMapOwned = false
	hashBuild.offerLocalDomainTable(jm, spillMode)
	return nil
}

// finalizeBuildFailure publishes every producer-side dependency before Call
// returns. Consumers may already be blocked in ReceiveJoinMap/RuntimeFilter;
// deferring publication until Reset could deadlock a pipeline scheduler that
// waits for those consumers before cleanup.
func (hashBuild *HashBuild) finalizeBuildFailure(proc *process.Process, err error) error {
	hashBuild.ctr.terminalMu.Lock()
	defer hashBuild.ctr.terminalMu.Unlock()
	// A probe scan may be waiting for this build's keys.
	hashBuild.completeLocalDomain(true)
	queryCtx, _ := process.GetQueryCtxFromProc(proc)
	if queryCtx == nil {
		queryCtx = proc.GetTopContext()
	}
	normalized, _ := process.NormalizePipelineRunError(err, proc.Ctx, queryCtx)
	if normalized == nil {
		// A sibling can observe this terminal before ancestor cancellation
		// reaches it. Publish normal retirement at the producer boundary.
		// Keep the partial map/spill owned by cleanup: SendSucceed would transfer it.
		hashBuild.publishJoinMap(proc, nil)
		err = nil
	} else {
		hashBuild.publishBuildError(proc, normalized)
		err = normalized
	}
	hashBuild.finalizeFailedRuntimeFilter(proc, err)
	return err
}

func (hashBuild *HashBuild) finalizeFailedRuntimeFilter(proc *process.Process, err error) {
	spec := hashBuild.RuntimeFilterSpec
	if spec == nil || hashBuild.ctr.runtimeFilterDone {
		return
	}
	// A membership scan can open its reader before the join sees the
	// JoinMap error. Wake it with the same cause, not an ordinary PASS.
	rt := message.RuntimeFilterMessage{Tag: spec.Tag, Typ: message.RuntimeFilter_PASS}
	if spec.UseMembershipFilter && err != nil {
		rt.BuildError = message.NewJoinMapBuildError(err)
	}
	hashBuild.sendRuntimeFilter(rt, spec, proc)
}

func (hashBuild *HashBuild) build(
	proc *process.Process,
	analyzer process.Analyzer,
) (retErr error) {
	ctr := &hashBuild.ctr
	spillable := hashBuild.canSpill()
	if ctr.autoSpill && spillable {
		if ctr.memoryGrowthParticipant != nil {
			return process.ErrExecutionResourceInvalid
		}
		ctr.memoryGrowthParticipant, retErr =
			ctr.hashmapBuilder.budget.RegisterMemoryGrowthParticipant()
		if retErr != nil {
			return retErr
		}
		defer ctr.releaseMemoryGrowthParticipant()
	}
	ctr.spillConditions = hashBuild.Conditions
	spillMode := false
	var spillFiles []*os.File
	bundleTransferred := false

	defer func() {
		observeExecutionResourceBudget(analyzer, proc.ExecutionResourceSnapshot())
		for _, f := range spillFiles {
			if f != nil {
				f.Close()
			}
		}
		if !bundleTransferred {
			ctr.retireSpillBundle()
		}
		ctr.freeSpillExprExecs()
		ctr.spillConditions = nil
		// Build-key executors are producer scratch. No consumer reads them after
		// build() returns, so release their retained vectors here instead of
		// holding them until pipeline Reset.
		ctr.hashmapBuilder.FreeTemporaryVectors(proc)
		ctr.hashmapBuilder.FreeExecutors()
		ctr.dropSpillScratchBuffers()
		if err := hashBuild.releaseRecoveryCapacity(
			ctr.hashmapBuilder.mapAllocationAccount,
			true,
		); err != nil {
			retErr = errors.Join(retErr, err)
		}
	}()

	startSpill := func() error {
		if spillMode {
			return nil
		}
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		// The current spill protocol moves one physical build payload into one
		// SpillEngine. Shared JoinMaps have several consumers and
		// require a separate bucket/task exchange before they can spill safely.
		// Keep that unsupported topology fail-fast at the producer boundary.
		if hashBuild.JoinMapRefCnt != 1 {
			return moerr.NewInternalErrorf(
				proc.Ctx,
				"hash build spill requires exactly one consumer, got %d",
				hashBuild.JoinMapRefCnt,
			)
		}
		if spillFiles == nil {
			spillFiles = make([]*os.File, spillNumBuckets)
		}
		spillMode = true
		analyzer.GetOpStats().AddExtraStat("HashBuildSpillStarts", 1)
		if ctr.autoSpillTriggered {
			analyzer.GetOpStats().AddExtraStat("HashBuildAdaptiveSpillStarts", 1)
			analyzer.GetOpStats().SetMaxExtraStat(
				"HashBuildAdaptiveSpillLimitBytes",
				hashBuildStatInt64(ctr.autoSpillLimitAtTrigger),
			)
		}
		// Once spill starts this worker no longer competes for resident growth.
		// Removing it before draining turns its still-live retained batches into
		// fixed usage for every remaining participant until each physical free.
		ctr.releaseMemoryGrowthParticipant()
		if err := ctr.hashmapBuilder.Batches.FinishCopies(); err != nil {
			return err
		}
		// Start before draining ANY retained input. A later allocation
		// would miss earlier keys and could cause false negatives.
		if hashBuild.LocalSpillKeyFilter && ctr.autoSpillTriggered && hashBuild.IsShuffle && !hashBuild.IsDedup && hashBuild.JoinDiagnostic == nil {
			filter := message.NewSpillKeyFilter(proc.Mp(), ctr.hashmapBuilder.mapAllocationAccount,
				HashBuildSpillAllocationSiteKeyFilter, ctr.autoSpillLimitAtTrigger)
			if filter != nil {
				ctr.spillBundle = &spillFileBundle{writeWindow: ctr.spillWriteWindow(), keyFilter: filter}
				analyzer.GetOpStats().AddExtraStat("HashBuildSpillKeyFilters", 1)
			}
		}
		// Drain retained copies oldest-first.  Each successful partition is
		// followed immediately by reservation and mpool release, so the source
		// batch and one partition scratch are the only simultaneous peaks.
		execs := ctr.spillExprExecs
		if len(ctr.hashmapBuilder.Batches.Buf) > 0 {
			var err error
			execs, err = ctr.initSpillExprExecs(proc, hashBuild.Conditions)
			if err != nil {
				return err
			}
		}
		for len(ctr.hashmapBuilder.Batches.Buf) > 0 {
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
			bat := ctr.hashmapBuilder.Batches.Buf[0]
			if bat == nil {
				if err := ctr.hashmapBuilder.CleanCopiedBatchAt(0, proc); err != nil {
					return err
				}
				continue
			}
			if err := ctr.spillBatchWithPressure(proc, bat, spillFiles, execs, analyzer, true); err != nil {
				return err
			}
			if err := ctr.hashmapBuilder.CleanCopiedBatchAt(0, proc); err != nil {
				return err
			}
		}
		// The retained drain is not the end of this producer: later direct
		// inputs still need hash/selection/codec scratch. Return these borrowers
		// to the admitted floor, but keep the floor until build's deferred
		// cleanup so pressure cannot strand the next input's minimum allocation.
		ctr.dropMandatorySpillRecoveryScratch()
		v2.HashBuildSpillDepthCounter.WithLabelValues("spill", "1").Inc()
		return nil
	}
	spillDirect := func(bat *batch.Batch) error {
		if err := startSpill(); err != nil {
			return err
		}
		// Reuse any admitted recovery floor, growing it only at actual scratch
		// allocation sites. Do not apply the conservative retained-batch
		// projection as a query-fatal gate to an upstream-owned direct source.
		return ctr.spillBatchWithPressure(
			proc, bat, spillFiles, ctr.spillExprExecs, analyzer, false)
	}

	if err := hashBuild.startMembershipKeys(proc); err != nil {
		return err
	}
	// A MARK predicate is ordinarily evaluated by LoopJoin, and only if a
	// probe row exists. Borrow the execution context but keep speculative
	// warnings private. Both the executor and its sink live for one build.
	var witness colexec.ExpressionExecutor
	var witnessProc *process.Process
	if hashBuild.MarkWitnessCond != nil {
		witnessProc = proc.NewNoContextChildProc(0)
		witnessProc.Ctx = proc.Ctx
		witnessProc.WarningSink = &process.WarningProbe{}
		var err error
		witness, err = colexec.NewExpressionExecutor(witnessProc, hashBuild.MarkWitnessCond)
		if err != nil {
			return err
		}
		defer witness.Free()
	}
	for {
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		result, err := vm.ChildrenCall(hashBuild.GetChildren(0), proc, analyzer)
		if err != nil {
			return err
		}
		// A child can finish a Call after the pipeline was canceled. Do not copy
		// or spill the batch it returned after that cancellation.
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		if result.Batch == nil {
			break
		}
		if result.Batch.IsListHasRowMark() {
			hashBuild.ctr.listHasRow = true
		}
		if result.Batch.IsEmpty() {
			continue
		}
		if err := hashBuild.addLocalDomainKeys(proc, result.Batch); err != nil {
			return err
		}

		inputBatchSize := int64(result.Batch.Size())
		analyzer.Alloc(inputBatchSize)
		// Durable row accounting is advanced exactly once on ingress.  In
		// particular, a rejected retained-copy admission below must not add the
		// same upstream batch a second time when it is spilled directly.
		ctr.hashmapBuilder.InputBatchRowCount += result.Batch.RowCount()
		if err := hashBuild.collectMembershipKeys(result.Batch); err != nil {
			return err
		}
		if hashBuild.membershipOnly() {
			continue
		}
		// If in spill mode, append this batch to dormant named bucket files.
		if spillMode {
			if err := spillDirect(result.Batch); err != nil {
				return err
			}
			continue
		}
		// Decide on the same threshold before retaining the crossing batch. The
		// input size was already computed for analyzer accounting, so this keeps
		// speculative spill sizing and reservation off the resident hot path while
		// preserving enough budget headroom to drain the batches already retained.
		spillBeforeRetain, spillDecisionErr := hashBuild.shouldSpill(inputBatchSize)
		if spillDecisionErr != nil {
			return spillDecisionErr
		}
		if spillBeforeRetain {
			if err := spillDirect(result.Batch); err != nil {
				return err
			}
			continue
		}

		// Store original batch
		retainedMemBefore := ctr.hashmapBuilder.Batches.MemSize
		if spillable {
			var projection recoveryBatchProjection
			projection, err = ctr.hashmapBuilder.projectRetainedRecovery(result.Batch)
			if err == nil {
				err = ctr.ensureRecoveryCapacity(proc, hashBuild.Conditions, projection, analyzer)
			}
		}
		if err == nil {
			err = ctr.hashmapBuilder.copyBuildBatch(result.Batch, proc)
		}
		if err != nil {
			if spillable && IsRetryableMemoryCapacity(err) {
				// The source batch is still owned by the upstream operator.  Do
				// not retry CopyIntoBatches (or increment row count again); enter
				// spill recovery and write this batch directly.
				if err := spillDirect(result.Batch); err != nil {
					return err
				}
				continue
			}
			return err
		}
		// Representation expansion (including const sources) or completion of a
		// partial retained batch can increase MemSize by more than the source's
		// logical Size. Keep a cold post-copy fallback for that exceptional
		// under-prediction; ordinary full non-const batches pay only the pre-copy
		// threshold check above.
		if ctr.hashmapBuilder.Batches.MemSize-retainedMemBefore > inputBatchSize {
			spill, err := hashBuild.shouldSpill(0)
			if err != nil {
				return err
			}
			if spill {
				if err := startSpill(); err != nil {
					return err
				}
			}
		}
		if witness != nil {
			found, evalErr := evaluateMarkWitness(witnessProc, witness, result.Batch)
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
			if evalErr != nil {
				// Only LoopJoin can decide whether an evaluation error is observable.
				witness = nil
			} else if found {
				break
			}
		}
	}

	// A key-only local build can finish its scan filter and join map
	// together. Other builds still release scans before finishing copies.
	candidate := ctr.domainSource.WantsExactKeySet() && !spillMode && !hashBuild.IsShuffle &&
		hashBuild.HashOnPK && !hashBuild.NeedBatches && hashBuild.RuntimeFilterSpec == nil &&
		hashBuild.MembershipGroup == nil && !hashBuild.NeedAllocateSels
	if !candidate {
		hashBuild.completeLocalDomain(false)
	}
	if err := ctr.hashmapBuilder.Batches.FinishCopies(); err != nil {
		return err
	}
	if candidate {
		start := time.Now()
		var err error
		col := int(hashBuild.Conditions[0].GetCol().ColPos)
		ctr.joinMembership, err = ctr.domainSource.TryExactKeySet(proc.Ctx, ctr.hashmapBuilder.Batches.Buf, col)
		ctr.domainElapsed += time.Since(start)
		if err != nil {
			return err
		}
		hashBuild.completeLocalDomain(false)
		if ctr.joinMembership != nil {
			analyzer.GetOpStats().AddExtraStat("HashBuildExactKeySet", 1)
		}
	}
	if err := hashBuild.buildMembershipFromKeys(proc); err != nil {
		return err
	}
	replaced := ctr.joinMembership != nil || hashBuild.membershipReplacesHashMap()
	if !replaced && hashBuild.membershipOnly() {
		if err := hashBuild.emptyMembershipBuild(); err != nil {
			return err
		}
		replaced = true
	}
	if replaced {
		analyzer.GetOpStats().AddExtraStat("HashBuildMembershipProbe", 1)
	}

	// If we never entered spill mode, build the hashmap
	if !spillMode && hashBuild.NeedHashMap && !replaced {
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		needUniqueVec := false
		ctr.hashmapBuilder.uniqueKeySlots = nil
		ctr.hashmapBuilder.floatFilterSource = nil
		if !hashBuild.IsShuffle && hashBuild.RuntimeFilterSpec != nil &&
			(hashBuild.JoinDiagnostic == nil || hashBuild.RuntimeFilterSpec.MustApply) {
			// Membership-filter consumers own a separate typed-key contract.
			// Ordinary exact filters collect unique keys only when the plan
			// advertises every producer-side closure required by their payload
			// consumers. Serialized tuple filters additionally validate every
			// declared component slot before retaining the aligned unique-key
			// vectors needed to evaluate serial/serial_full.
			if hashBuild.RuntimeFilterSpec.UseMembershipFilter {
				// An integer column key whose membership is collected from the build keys
				// (membershipFromKeys) retains no unique keys; any other key does.
				needUniqueVec = hashBuild.RuntimeFilterSpec.Expr != nil &&
					hashBuild.RuntimeFilterSpec.Expr.GetF() == nil &&
					!hashBuild.membershipFromKeys()
			} else {
				encoding, ok := hashBuild.declaredRuntimeFilterEncoding(proc)
				needUniqueVec = ok &&
					encoding != keycodec.ExactRuntimeFilterUnsupported
				if needUniqueVec {
					ctr.hashmapBuilder.floatFilterSource = hashBuild.physicalFloatFilterSource()
				}
			}
		}
		if needUniqueVec {
			var ok bool
			ctr.hashmapBuilder.uniqueKeySlots, ok =
				runtimeFilterCollectionSlotMask(
					hashBuild.RuntimeFilterSpec,
					len(hashBuild.Conditions),
				)
			if !ok {
				needUniqueVec = false
				ctr.hashmapBuilder.uniqueKeySlots = nil
			}
		}

		runtimeFilterLimit := int32(-1)
		ctr.hashmapBuilder.runtimeFilterKeysRequired = needUniqueVec && hashBuild.RuntimeFilterSpec.MustApply
		ctr.hashmapBuilder.optionalRuntimeFilterMaxKeyBytes = hashBuild.OptionalRuntimeFilterMaxKeyBytes
		ctr.hashmapBuilder.optionalRuntimeFilterMaxKeys = 0
		if hashBuild.OptionalRuntimeFilterMaxKeyBytes > 0 && hashBuild.RuntimeFilterSpec != nil {
			ctr.hashmapBuilder.optionalRuntimeFilterMaxKeys = int(hashBuild.RuntimeFilterSpec.UpperLimit)
		}
		if needUniqueVec && !hashBuild.RuntimeFilterSpec.UseMembershipFilter {
			runtimeFilterLimit = hashBuild.RuntimeFilterSpec.UpperLimit
		}
		err := ctr.hashmapBuilder.buildHashmapWithRuntimeFilterLimit(
			hashBuild.HashOnPK,
			hashBuild.NeedAllocateSels,
			needUniqueVec,
			runtimeFilterLimit,
			proc,
		)
		ctr.hashmapBuilder.floatFilterSource = nil
		collectionFallback, _ :=
			ctr.hashmapBuilder.runtimeFilterFallbackState()
		if err != nil && ctr.hashmapBuilder.runtimeFilterKeysRequired {
			return err
		}
		rebuildSafe := ctr.hashmapBuilder.RetainedBatchRecoverySafe()
		if err != nil && needUniqueVec &&
			!collectionFallback && rebuildSafe &&
			runtimefilter.ClassifyOptionalFallback(err) ==
				runtimefilter.OptionalFallbackBudgetAdmission {
			// Unique-key retention exists only for the optional runtime filter.
			// A mandatory map allocation can still lose admission while the
			// optional owner is live. Rebuild only while HashmapBuilder proves
			// that no destructive Dedup batch rewrite has started.
			ctr.hashmapBuilder.FreeHashMapOnly(proc)
			err = ctr.hashmapBuilder.BuildHashmap(
				hashBuild.HashOnPK,
				hashBuild.NeedAllocateSels,
				false,
				proc,
			)
			// Count a collection fallback only after the mandatory rebuild
			// succeeds. A failed retry is a fatal build, not a downgrade.
			collectionFallback = err == nil
			rebuildSafe = ctr.hashmapBuilder.RetainedBatchRecoverySafe()
		}
		if collectionFallback && analyzer != nil {
			analyzer.GetOpStats().AddExtraStat(
				"HashBuildRuntimeFilterCollectionFallbacks", 1)
		}
		if err != nil {
			if !spillable || !IsRetryableMemoryCapacity(err) {
				return err
			}
			if !rebuildSafe {
				// Dedup may already have compacted Batches or be between
				// shrinking survivors and appending delete-only rows. Neither
				// replay nor spill can reconstruct the original input at this
				// point; return a controlled admission error instead of
				// publishing a semantically incomplete spill payload.
				return err
			}
			// Preserve the copied batches and discard only partial map state.
			// Scratch is admitted lazily while draining; failure remains a
			// controlled resource error rather than an allocation past the cap.
			ctr.hashmapBuilder.FreeHashMapOnly(proc)
			if err := startSpill(); err != nil {
				return err
			}
		}
	}

	// spillBatchBounded flushes each selected bucket immediately; no persistent
	// 32-bucket vectors remain here. Flush serialized records accumulated across
	// source batches before publishing the complete dormant named-file set,
	// including a spill entered after hard map-budget rejection.
	if spillMode {
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		if err := ctr.flushSpillBuffers(proc, spillFiles, analyzer); err != nil {
			return err
		}
		spillFiles = nil
		bundleTransferred = true
	}

	if !hashBuild.NeedBatches {
		ctr.hashmapBuilder.cleanBatches(proc)
	}

	analyzer.Alloc(ctr.hashmapBuilder.GetSize())
	return nil
}

func observeExecutionResourceBudget(analyzer process.Analyzer, snapshot process.ExecutionResourceGenerationSnapshot) {
	if analyzer == nil {
		return
	}
	stats := analyzer.GetOpStats()
	// These are query-CN generation snapshots, not operator-local sums. Keep
	// maxima so repeated sampling by one operator cannot double count them.
	stats.SetMaxExtraStat("QueryHashBudgetCapBytes", hashBuildStatInt64(snapshot.Cap))
	stats.SetMaxExtraStat("QueryHashBudgetPeakBytes", hashBuildStatInt64(snapshot.PeakUsed))
	stats.SetMaxExtraStat("QueryHashBudgetRejects", hashBuildStatInt64(snapshot.RejectCount))
	stats.SetMaxExtraStat("QueryHashBudgetReserves", hashBuildStatInt64(snapshot.ReserveCount))
	stats.SetMaxExtraStat("QueryHashBudgetReconciles", hashBuildStatInt64(snapshot.ReconcileCount))
	stats.SetMaxExtraStat("QuerySpillDiskUsedBytes", hashBuildStatInt64(snapshot.SpillDiskUsed))
	stats.SetMaxExtraStat("QuerySpillFDUsed", hashBuildStatInt64(snapshot.SpillFDUsed))
}

func hashBuildStatInt64(value uint64) int64 {
	if value > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(value)
}

func planExprType(expr *plan.Expr) (types.Type, bool) {
	if expr == nil {
		return types.Type{}, false
	}
	return types.New(
		types.T(expr.Typ.Id),
		expr.Typ.Width,
		expr.Typ.Scale,
	), true
}

func serializedRuntimeFilterSourceCol(expr *plan.Expr) *plan.ColRef {
	if expr == nil {
		return nil
	}
	if col := expr.GetCol(); col != nil {
		return col
	}
	fn := expr.GetF()
	if fn == nil || len(fn.Args) == 0 || fn.Args[0] == nil {
		return nil
	}
	return fn.Args[0].GetCol()
}

func serializedRuntimeFilterEvalArg(expr *plan.Expr) *plan.Expr {
	col := serializedRuntimeFilterSourceCol(expr)
	if expr == nil || col == nil {
		return nil
	}
	source := &plan.Expr{
		Typ: colExprType(expr),
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: 0,
			ColPos: col.ColPos,
			Name:   col.Name,
		}},
	}
	if expr.GetCol() != nil {
		source.Typ = expr.Typ
		return source
	}
	fn := expr.GetF()
	return &plan.Expr{
		Typ: expr.Typ,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: fn.Func,
			Args: []*plan.Expr{source, fn.Args[1]},
		}},
	}
}

func colExprType(expr *plan.Expr) plan.Type {
	if expr.GetCol() != nil {
		return expr.Typ
	}
	return expr.GetF().Args[0].Typ
}

func runtimeFilterComponentSlots(spec *plan.RuntimeFilterSpec) ([]int, bool) {
	buildExpr := runtimefilter.BuildKeyExpr(spec)
	if buildExpr == nil || buildExpr.GetF() == nil {
		return nil, false
	}
	args := buildExpr.GetF().Args
	if len(args) == 0 {
		return nil, false
	}
	slots := make([]int, len(args))
	for i, arg := range args {
		slot, _, ok := runtimefilter.TupleComponentSlot(arg)
		if !ok {
			return nil, false
		}
		slots[i] = slot
	}
	return slots, true
}

func runtimeFilterCollectionSlotMask(
	spec *plan.RuntimeFilterSpec,
	conditionCount int,
) ([]bool, bool) {
	if spec == nil || conditionCount <= 0 {
		return nil, false
	}
	mask := make([]bool, conditionCount)
	if spec.UseMembershipFilter {
		if spec.Expr == nil || spec.Expr.GetF() != nil {
			return nil, false
		}
		// The established membership payload is the first join condition.
		mask[0] = true
		return mask, true
	}
	buildExpr := runtimefilter.BuildKeyExpr(spec)
	if buildExpr == nil {
		return nil, false
	}
	if col := buildExpr.GetCol(); col != nil {
		slot := int(col.ColPos)
		if slot < 0 || slot >= conditionCount {
			return nil, false
		}
		mask[slot] = true
		return mask, true
	}
	slots, ok := runtimeFilterComponentSlots(spec)
	if !ok {
		return nil, false
	}
	for _, slot := range slots {
		if slot < 0 || slot >= conditionCount {
			return nil, false
		}
		mask[slot] = true
	}
	return mask, true
}

// The IVF row fetch hashes SERIAL(pk), but a finite candidate page can
// still prune base-table blocks with native floating-point keys.
func (hashBuild *HashBuild) physicalFloatFilterSource() *plan.Expr {
	spec := hashBuild.RuntimeFilterSpec
	if spec == nil || spec.MustApply || spec.UseMembershipFilter || len(hashBuild.Conditions) != 1 ||
		spec.KeyEncoding != plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_FLOAT_ZERO_CLOSED_V1 {
		return nil
	}
	expr := runtimefilter.BuildKeyExpr(spec)
	if expr.GetCol() == nil || expr.GetCol().ColPos != 0 {
		return nil
	}
	source := planfunction.SerialFloatColumn(hashBuild.Conditions[0])
	if source == nil || source.GetCol().ColPos < 0 {
		return nil
	}
	typ, ok := planExprType(source)
	if !ok || runtimefilter.ExactKeyEncoding(spec, typ) != keycodec.ExactRuntimeFilterFloatZeroClosed {
		return nil
	}
	return source
}

// declaredRuntimeFilterEncoding validates the plan contract against the
// HashBuild condition slots which will materialize it. It is used before map
// construction so an invalid/stale plan cannot retain unique-key vectors just
// to publish PASS.
func (hashBuild *HashBuild) declaredRuntimeFilterEncoding(
	proc *process.Process,
) (keycodec.ExactRuntimeFilterEncoding, bool) {
	spec := hashBuild.RuntimeFilterSpec
	buildExpr := runtimefilter.BuildKeyExpr(spec)
	if buildExpr == nil {
		return keycodec.ExactRuntimeFilterUnsupported, false
	}
	if buildExpr.GetCol() != nil {
		if hashBuild.physicalFloatFilterSource() != nil {
			return keycodec.ExactRuntimeFilterFloatZeroClosed, true
		}
		slot := int(buildExpr.GetCol().ColPos)
		if slot < 0 || slot >= len(hashBuild.Conditions) {
			return keycodec.ExactRuntimeFilterUnsupported, false
		}
		payloadType, ok := planExprType(hashBuild.Conditions[slot])
		if !ok {
			return keycodec.ExactRuntimeFilterUnsupported, false
		}
		return runtimefilter.ExactKeyEncoding(spec, payloadType), true
	}

	slots, ok := runtimeFilterComponentSlots(spec)
	if !ok {
		return keycodec.ExactRuntimeFilterUnsupported, false
	}
	componentTypes := make([]types.Type, len(slots))
	args := buildExpr.GetF().Args
	for i, slot := range slots {
		if slot >= len(hashBuild.Conditions) {
			return keycodec.ExactRuntimeFilterUnsupported, false
		}
		conditionType, valid := planExprType(hashBuild.Conditions[slot])
		_, sourceType, validSlot := runtimefilter.TupleComponentSlot(args[i])
		if !valid || !validSlot || conditionType != sourceType {
			return keycodec.ExactRuntimeFilterUnsupported, false
		}
		componentTypes[i], ok = planExprType(args[i])
		if !ok {
			return keycodec.ExactRuntimeFilterUnsupported, false
		}
	}
	payloadType, ok := planExprType(buildExpr)
	if !ok {
		return keycodec.ExactRuntimeFilterUnsupported, false
	}
	return runtimefilter.ExactKeyEncodingWithComponents(
		spec, payloadType, componentTypes), true
}

// materializedRuntimeFilterComponents resolves the tuple arguments against the
// actual unique-key vectors. It also proves that every referenced slot is
// present and row-aligned before expression evaluation.
func materializedRuntimeFilterComponents(
	spec *plan.RuntimeFilterSpec,
	keys []*vector.Vector,
) ([]types.Type, int, bool) {
	slots, ok := runtimeFilterComponentSlots(spec)
	if !ok {
		return nil, 0, false
	}
	componentTypes := make([]types.Type, len(slots))
	buildExpr := runtimefilter.BuildKeyExpr(spec)
	args := buildExpr.GetF().Args
	rowCount := -1
	for i, slot := range slots {
		if slot >= len(keys) || keys[slot] == nil {
			return nil, 0, false
		}
		_, sourceType, validSlot := runtimefilter.TupleComponentSlot(args[i])
		if !validSlot || *keys[slot].GetType() != sourceType {
			return nil, 0, false
		}
		var valid bool
		componentTypes[i], valid = planExprType(args[i])
		if !valid {
			return nil, 0, false
		}
		if rowCount == -1 {
			rowCount = keys[slot].Length()
		} else if keys[slot].Length() != rowCount {
			return nil, 0, false
		}
	}
	return componentTypes, rowCount, rowCount >= 0
}

func (hashBuild *HashBuild) handleRuntimeFilter(
	proc *process.Process,
) (retErr error) {
	ctr := &hashBuild.ctr
	if hashBuild.IsShuffle {
		//only support runtime filter pass for now in shuffle join
		var runtimeFilter message.RuntimeFilterMessage
		runtimeFilter.Tag = hashBuild.RuntimeFilterSpec.Tag
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, hashBuild.RuntimeFilterSpec, proc)
		return nil
	}

	if hashBuild.RuntimeFilterSpec == nil {
		return nil
	}
	if hashBuild.JoinDiagnostic != nil && !hashBuild.RuntimeFilterSpec.MustApply {
		// Probe input cardinality activates ON diagnostics. An optional filter
		// from this join must not erase every probe row before that point.
		runtimeFilter := message.RuntimeFilterMessage{
			Tag: hashBuild.RuntimeFilterSpec.Tag,
			Typ: message.RuntimeFilter_PASS,
		}
		hashBuild.sendRuntimeFilter(runtimeFilter, hashBuild.RuntimeFilterSpec, proc)
		return nil
	}

	var runtimeFilter message.RuntimeFilterMessage
	runtimeFilter.Tag = hashBuild.RuntimeFilterSpec.Tag

	spec := hashBuild.RuntimeFilterSpec
	if spec.ScalarPredicate {
		return hashBuild.handleScalarRuntimeFilter(proc, &runtimeFilter, spec)
	}
	// Unique keys are source state for an optional message, never transferred
	// with the message payload. Release them on every terminal path, including
	// malformed cached plans and contradictory empty/missing states.
	defer func() {
		if err := ctr.hashmapBuilder.releaseOptionalRuntimeFilterKeys(
			proc,
		); retErr == nil && err != nil {
			retErr = err
		}
		ctr.hashmapBuilder.uniqueKeySlots = nil
	}()
	if spec.UseMembershipFilter {
		return hashBuild.handleMembershipRuntimeFilter(proc, &runtimeFilter, spec)
	}
	// A spilled build has no resident unique-key vector. Treating that absence
	// as an empty build would publish DROP and incorrectly discard every probe
	// row, so spill always disables this optional optimization.
	if ctr.spillBundle != nil {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}

	buildExpr := runtimefilter.BuildKeyExpr(spec)
	if buildExpr == nil {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}

	declaredEncoding, declared := hashBuild.declaredRuntimeFilterEncoding(proc)
	if !declared || declaredEncoding == keycodec.ExactRuntimeFilterUnsupported {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}
	if ctr.hashmapBuilder.InputBatchRowCount == 0 {
		runtimeFilter.Typ = message.RuntimeFilter_DROP
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}

	if buildExpr.GetF() != nil {
		return hashBuild.handleSerializedRuntimeFilter(
			proc, &runtimeFilter, spec)
	}

	keySlot := int(buildExpr.GetCol().ColPos)
	if keySlot >= len(ctr.hashmapBuilder.uniqueKeys.first.vecs) ||
		ctr.hashmapBuilder.uniqueKeys.first.vecs[keySlot] == nil {
		// Missing payload state cannot prove that the probe is empty. Runtime
		// filters are optional, so fail open instead of silently discarding rows.
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}

	keyVec := ctr.hashmapBuilder.uniqueKeys.first.vecs[keySlot]
	keyType := keyVec.GetType()
	encoding := runtimefilter.ExactKeyEncoding(spec, *keyType)
	if encoding == keycodec.ExactRuntimeFilterUnsupported {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}
	if len(ctr.hashmapBuilder.uniqueKeys.rest) != 0 {
		return hashBuild.handleDirectRuntimeFilterRuns(proc, &runtimeFilter, spec, keySlot, encoding)
	}
	if keyVec.Length() == 0 {
		// A non-empty build may still have no joinable keys (for example, all
		// keys are NULL), but only a validated payload contract makes that empty
		// vector trustworthy evidence for DROP.
		runtimeFilter.Typ = message.RuntimeFilter_DROP
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}

	hashmapCount := ctr.hashmapBuilder.GetGroupCount()
	inFilterCardLimit := spec.UpperLimit
	if hashmapCount > uint64(inFilterCardLimit) {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}

	keyMP, err := ctr.hashmapBuilder.uniqueKeyMP(proc)
	if err != nil {
		return err
	}
	if encoding == keycodec.ExactRuntimeFilterFloatZeroClosed {
		if err := runtimefilter.CloseFloatSignedZero(
			keyVec,
			keyMP,
		); err != nil {
			if hashBuild.fallbackOptionalRuntimeFilter(err, &runtimeFilter, spec, proc) {
				return nil
			}
			return err
		}
	}
	rowCount := keyVec.Length()
	if rowCount > int(inFilterCardLimit) {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
		return nil
	}
	keyVec.GetNulls().Reset()
	if err := keyVec.InplaceSort(keyMP); err != nil {
		if hashBuild.fallbackOptionalRuntimeFilter(err, &runtimeFilter, spec, proc) {
			return nil
		}
		return err
	}
	data, release, err := ctr.hashmapBuilder.marshalRuntimeFilterVector(
		keyVec,
		proc.Mp(),
	)
	if err != nil {
		if hashBuild.fallbackOptionalRuntimeFilter(err, &runtimeFilter, spec, proc) {
			return nil
		}
		return err
	}

	runtimeFilter.Typ = message.RuntimeFilter_IN
	runtimeFilter.Card = int32(rowCount)
	runtimeFilter.Data = data
	runtimeFilter.SetMemoryRelease(release)
	hashBuild.sendRuntimeFilter(runtimeFilter, spec, proc)
	ctr.runtimeFilterIn = true
	return nil
}

// handleScalarRuntimeFilter publishes an optional early filter for a logical
// FILTER above an uncorrelated SINGLE join.  The retained build is the scalar
// subquery result itself, so only an actual cardinality of one can constrain
// the probe.  More than one row must fail open: the untouched SINGLE operator
// remains responsible for raising the cardinality error at its original scope.
func (hashBuild *HashBuild) handleScalarRuntimeFilter(
	proc *process.Process,
	runtimeFilter *message.RuntimeFilterMessage,
	spec *plan.RuntimeFilterSpec,
) error {
	ctr := &hashBuild.ctr
	buildExpr := runtimefilter.BuildKeyExpr(spec)
	if !hashBuild.NeedBatches ||
		spec.UseMembershipFilter || spec.MatchPrefix ||
		len(spec.KeyComponentProbeTypes) != 0 || spec.UpperLimit != 1 ||
		buildExpr == nil ||
		buildExpr.GetCol() == nil || buildExpr.GetCol().ColPos < 0 {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}

	switch ctr.hashmapBuilder.InputBatchRowCount {
	case 0:
		runtimeFilter.Typ = message.RuntimeFilter_DROP
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	case 1:
		// Continue below.
	default:
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}

	var keyVec *vector.Vector
	keySlot := int(buildExpr.GetCol().ColPos)
	for _, bat := range ctr.hashmapBuilder.Batches.Buf {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}
		if bat.RowCount() != 1 || keySlot >= len(bat.Vecs) ||
			bat.Vecs[keySlot] == nil || bat.Vecs[keySlot].Length() != 1 {
			runtimeFilter.Typ = message.RuntimeFilter_PASS
			hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
			return nil
		}
		keyVec = bat.Vecs[keySlot]
		break
	}
	if keyVec == nil {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	if keyVec.IsNull(0) {
		runtimeFilter.Typ = message.RuntimeFilter_DROP
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	if runtimefilter.ExactKeyEncoding(spec, *keyVec.GetType()) !=
		keycodec.ExactRuntimeFilterRaw {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}

	data, release, err := ctr.hashmapBuilder.marshalRuntimeFilterVector(
		keyVec, proc.Mp())
	if err != nil {
		if hashBuild.fallbackOptionalRuntimeFilter(
			err, runtimeFilter, spec, proc) {
			return nil
		}
		return err
	}
	runtimeFilter.Typ = message.RuntimeFilter_IN
	runtimeFilter.Card = 1
	runtimeFilter.Data = data
	runtimeFilter.SetMemoryRelease(release)
	hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
	ctr.runtimeFilterIn = true
	return nil
}

func (hashBuild *HashBuild) handleSerializedRuntimeFilter(
	proc *process.Process,
	runtimeFilter *message.RuntimeFilterMessage,
	spec *plan.RuntimeFilterSpec,
) error {
	ctr := &hashBuild.ctr
	componentTypes, rowCount, ok := materializedRuntimeFilterComponents(
		spec, ctr.hashmapBuilder.uniqueKeys.first.vecs)
	if !ok {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	declaredPayloadType, ok := planExprType(
		runtimefilter.BuildKeyExpr(spec))
	if !ok || runtimefilter.ExactKeyEncodingWithComponents(
		spec,
		declaredPayloadType,
		componentTypes,
	) != keycodec.ExactRuntimeFilterRaw {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	if rowCount == 0 {
		// The complete component triangle is valid, so an empty aligned
		// unique-key set is trustworthy evidence that no probe key can match.
		runtimeFilter.Typ = message.RuntimeFilter_DROP
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	if ctr.hashmapBuilder.GetGroupCount() > uint64(spec.UpperLimit) ||
		ctr.hashmapBuilder.uniqueKeys.count() > int(spec.UpperLimit) {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}

	var data []byte
	var release func()
	var outputRows int
	var usable bool
	var err error
	if len(ctr.hashmapBuilder.uniqueKeys.rest) == 0 {
		data, release, outputRows, usable, err = hashBuild.materializeSerializedRuntimeFilter(proc, spec, componentTypes, rowCount)
	} else {
		data, release, outputRows, usable, err = hashBuild.materializeSerializedRuntimeFilterRuns(proc, spec, componentTypes)
	}
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
			// A comparison key outside the narrower probe domain cannot match any
			// probe row. The optional tuple encoder may reject that narrowing;
			// publish PASS rather than changing the join's error semantics.
			runtimeFilter.Typ = message.RuntimeFilter_PASS
			hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
			return nil
		}
		if hashBuild.fallbackOptionalRuntimeFilter(
			err, runtimeFilter, spec, proc,
		) {
			return nil
		}
		return err
	}
	if !usable {
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	if outputRows == 0 {
		runtimeFilter.Typ = message.RuntimeFilter_DROP
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}
	if outputRows > int(spec.UpperLimit) {
		if release != nil {
			release()
		}
		runtimeFilter.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return nil
	}

	runtimeFilter.Typ = message.RuntimeFilter_IN
	runtimeFilter.Card = int32(outputRows)
	runtimeFilter.Data = data
	runtimeFilter.SetMemoryRelease(release)
	hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
	ctr.runtimeFilterIn = true
	return nil
}

// materializeSerializedRuntimeFilter evaluates one proven serial/serial_full
// contract under the same physical allocation account as the map and unique
// component vectors. It reuses the production component encoders and
// precomputes a tight output-area bound from the actual unique values. The
// account observes the actual vector growth rather than an estimated duplicate
// reservation.
func (hashBuild *HashBuild) materializeSerializedRuntimeFilter(
	proc *process.Process, spec *plan.RuntimeFilterSpec, componentTypes []types.Type, rowCount int,
) ([]byte, func(), int, bool, error) {
	executors, ok, err := hashBuild.serializedRuntimeFilterExecutors(proc, spec)
	if err != nil || !ok {
		return nil, nil, 0, false, err
	}
	defer freeRuntimeFilterExecutors(executors)
	// The chunk payload is created with the unique-key view of proc's pool
	// (cached by the binding, so the chunk gets this same pool).
	payloadMP, err := hashBuild.ctr.hashmapBuilder.uniqueKeyAllocation.MP(proc.Mp())
	if err != nil {
		return nil, nil, 0, false, err
	}
	payload, rows, usable, err := hashBuild.materializeSerializedRuntimeFilterChunk(proc, spec, componentTypes, rowCount, hashBuild.ctr.hashmapBuilder.uniqueKeys.first.vecs, executors)
	if payload != nil {
		defer payload.Free(payloadMP)
	}
	if err != nil || !usable || rows == 0 {
		return nil, nil, rows, usable, err
	}
	data, release, err := hashBuild.ctr.hashmapBuilder.marshalRuntimeFilterVector(payload, proc.Mp())
	return data, release, rows, usable, err
}

func freeRuntimeFilterExecutors(executors []colexec.ExpressionExecutor) {
	for _, executor := range executors {
		executor.Free()
	}
}

func (hashBuild *HashBuild) serializedRuntimeFilterExecutors(proc *process.Process, spec *plan.RuntimeFilterSpec) ([]colexec.ExpressionExecutor, bool, error) {
	args := runtimefilter.BuildKeyExpr(spec).GetF().Args
	if !slices.ContainsFunc(args, func(arg *plan.Expr) bool { return arg.GetF() != nil }) {
		return nil, true, nil
	}
	evalArgs := make([]*plan.Expr, len(args))
	for i, arg := range args {
		evalArgs[i] = serializedRuntimeFilterEvalArg(arg)
		if evalArgs[i] == nil {
			return nil, false, nil
		}
	}
	executors, err := NewExpressionExecutors(proc, evalArgs, hashBuild.ctr.hashmapBuilder.mapAllocationAccount)
	return executors, err == nil, runtimefilter.MarkOptionalAllocationError(err)
}

func (hashBuild *HashBuild) materializeSerializedRuntimeFilterChunk(
	proc *process.Process,
	spec *plan.RuntimeFilterSpec,
	componentTypes []types.Type,
	rowCount int,
	keys []*vector.Vector,
	executors []colexec.ExpressionExecutor,
) (
	result *vector.Vector,
	outputRows int,
	usable bool,
	err error,
) {
	slots, ok := runtimeFilterComponentSlots(spec)
	if !ok || len(slots) != len(componentTypes) {
		return nil, 0, false, nil
	}
	full := spec.KeyEncoding ==
		plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1

	components := keys
	componentSlots := append([]int(nil), slots...)
	if len(executors) != 0 {
		keyBatch := batch.NewWithSize(len(keys))
		keyBatch.Vecs = keys
		keyBatch.SetRowCount(rowCount)
		components = make([]*vector.Vector, len(executors))
		componentSlots = make([]int, len(executors))
		for i, executor := range executors {
			components[i], err = executor.Eval(proc, []*batch.Batch{keyBatch}, nil)
			if err != nil {
				return nil, 0, false,
					runtimefilter.MarkOptionalAllocationError(err)
			}
			componentSlots[i] = i
		}
	}

	encoders := make([]planfunction.SerialValueEncoder, len(componentSlots))
	for i, slot := range componentSlots {
		encoders[i], err = planfunction.NewSerialValueEncoder(components[slot])
		if err != nil {
			return nil, 0, false, err
		}
	}

	areaBound, maxRowBound, err := serializedRuntimeFilterBounds(
		proc, components, componentSlots, rowCount, full)
	if err != nil {
		return nil, 0, false, err
	}

	payloadType, ok := planExprType(
		runtimefilter.BuildKeyExpr(spec))
	if !ok || areaBound > uint64(math.MaxInt) ||
		maxRowBound > uint64(math.MaxInt) ||
		hashBuild.ctr.hashmapBuilder.uniqueKeyAllocation == nil {
		return nil, 0, false, nil
	}
	if areaBound+uint64(rowCount)*uint64(payloadType.TypeSize())+4096 > uint64(mpool.MaxAllocationSize()) {
		return nil, 0, false, runtimefilter.ErrOptionalKeySize
	}
	payloadMP, err := hashBuild.ctr.hashmapBuilder.uniqueKeyAllocation.MP(proc.Mp())
	if err != nil {
		return nil, 0, false, err
	}
	payload := vector.NewVec(payloadType, payloadMP)
	defer func() {
		if err != nil || !usable {
			payload.Free(payloadMP)
		}
	}()
	if err = payload.PreExtendWithArea(
		rowCount, int(areaBound), payloadMP,
	); err != nil {
		return nil, 0, false,
			runtimefilter.MarkOptionalAllocationError(err)
	}

	packerSize := maxRowBound
	if packerSize == 0 {
		packerSize = 1
	}
	scratch, err := mpool.NewAccountedBuffer(
		proc.Mp(),
		hashBuild.ctr.hashmapBuilder.mapAllocationAccount,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteRuntimeFilterScratch,
	)
	if err != nil {
		return nil, 0, false, err
	}
	defer scratch.Free()
	if err = scratch.Resize(int(packerSize)); err != nil {
		if mpool.IsRetryableAllocationCapacity(err) {
			err = runtimefilter.MarkOptionalAllocationError(err)
		}
		return nil, 0, false, err
	}
	packer := types.NewPackerWithFixedBuffer(scratch.Bytes())

	for row := 0; row < rowCount; row++ {
		if row&8191 == 0 {
			if err = checkHashBuildCanceled(proc); err != nil {
				return nil, 0, false, err
			}
		}
		packer.Reset()
		rowIsNull := false
		for i, slot := range componentSlots {
			component := components[slot]
			if component.IsNull(uint64(row)) {
				if !full {
					rowIsNull = true
					break
				}
				packer.EncodeNull()
				continue
			}
			encoders[i](component, row, packer)
		}
		if err = packer.Err(); err != nil {
			return nil, 0, false, errors.Join(
				mpool.ErrAllocationAccountInvariant,
				err,
			)
		}
		if rowIsNull {
			// serial is NULL if any component is NULL. NULL build keys never
			// match SQL equality, so omit them rather than turning a reset null
			// bitmap into an empty byte-string key.
			continue
		}
		// Bounds plus PreExtendWithArea reserved the complete data and area
		// capacities. An append error contradicts that oracle and must remain
		// an unmarked fatal invariant error.
		if err = vector.AppendBytes(
			payload, packer.GetBuf(), false, payloadMP,
		); err != nil {
			return nil, 0, false, err
		}
	}

	if runtimefilter.ExactKeyEncodingWithComponents(
		spec,
		*payload.GetType(),
		componentTypes,
	) != keycodec.ExactRuntimeFilterRaw {
		return nil, 0, false, nil
	}
	usable = true
	outputRows = payload.Length()
	if outputRows == 0 {
		return payload, 0, true, nil
	}
	if err := payload.InplaceSort(payloadMP); err != nil {
		return nil, 0, false, err
	}
	return payload, outputRows, true, nil
}

func serializedRuntimeFilterBounds(
	proc *process.Process,
	keys []*vector.Vector,
	slots []int,
	rowCount int,
	full bool,
) (areaBytes uint64, maxRowBytes uint64, err error) {
	for row := 0; row < rowCount; row++ {
		if row&8191 == 0 {
			if err = checkHashBuildCanceled(proc); err != nil {
				return 0, 0, err
			}
		}
		var rowBytes uint64
		rowIsNull := false
		for _, slot := range slots {
			component := keys[slot]
			var valueBytes uint64
			if component.IsNull(uint64(row)) {
				if !full {
					rowIsNull = true
					break
				}
				valueBytes = 1
			} else {
				valueBytes, err =
					planfunction.SerialEncodedValueSizeBound(component, row)
				if err != nil {
					return 0, 0, err
				}
			}
			if rowBytes > math.MaxUint64-valueBytes {
				return 0, 0, process.ErrExecutionResourceInvalid
			}
			rowBytes += valueBytes
		}
		if rowIsNull {
			continue
		}
		if rowBytes > maxRowBytes {
			maxRowBytes = rowBytes
		}
		if rowBytes > types.VarlenaInlineSize {
			if areaBytes > math.MaxUint64-rowBytes {
				return 0, 0, process.ErrExecutionResourceInvalid
			}
			areaBytes += rowBytes
		}
	}
	return areaBytes, maxRowBytes, nil
}

// Runtime filters are optional probe-side optimizations. Fail open only for a
// query/CN admission rejection or an allocation error marked at an exact
// optional payload/vector boundary. Cancellation, contract violations, and
// budget lifecycle/accounting errors remain fatal.
func (hashBuild *HashBuild) fallbackOptionalRuntimeFilter(
	err error,
	runtimeFilter *message.RuntimeFilterMessage,
	spec *plan.RuntimeFilterSpec,
	proc *process.Process,
) bool {
	kind := runtimefilter.ClassifyOptionalFallback(err)
	if kind == runtimefilter.OptionalFallbackNone {
		return false
	}
	if spec.MustApply {
		// Publish a terminal message so the probe side cannot remain blocked, but
		// preserve the admission/allocation error: a required semantic input must
		// never be converted into a successful optional PASS fallback.
		*runtimeFilter = message.RuntimeFilterMessage{
			Tag: spec.Tag,
			Typ: message.RuntimeFilter_PASS,
		}
		hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
		return false
	}

	if hashBuild.OpAnalyzer != nil {
		stats := hashBuild.OpAnalyzer.GetOpStats()
		if kind == runtimefilter.OptionalFallbackBudgetAdmission {
			var budgetErr *process.ExecutionResourceError
			if !errors.As(err, &budgetErr) {
				return false
			}
			stats.AddExtraStat("HashBuildRuntimeFilterBudgetFallbacks", 1)
			stats.SetMaxExtraStat("HashBuildRuntimeFilterBudgetFallbackRequestedBytes", hashBuildStatInt64(budgetErr.Requested))
			stats.SetMaxExtraStat("HashBuildRuntimeFilterBudgetFallbackUsedBytes", hashBuildStatInt64(budgetErr.Used))
			stats.SetMaxExtraStat("HashBuildRuntimeFilterBudgetFallbackCapBytes", hashBuildStatInt64(budgetErr.Cap))
		} else {
			stats.AddExtraStat(
				"HashBuildRuntimeFilterAllocationFallbacks", 1)
			if account := hashBuild.ctr.hashmapBuilder.mapAllocationAccount; account != nil {
				snapshot := account.Snapshot()
				stats.SetMaxExtraStat(
					"HashBuildRuntimeFilterBudgetFallbackUsedBytes",
					hashBuildStatInt64(snapshot.Used),
				)
				stats.SetMaxExtraStat(
					"HashBuildRuntimeFilterBudgetFallbackCapBytes",
					hashBuildStatInt64(snapshot.Limit),
				)
			}
		}
	}
	*runtimeFilter = message.RuntimeFilterMessage{
		Tag: spec.Tag,
		Typ: message.RuntimeFilter_PASS,
	}
	hashBuild.sendRuntimeFilter(*runtimeFilter, spec, proc)
	return true
}

func (hashBuild *HashBuild) sendRuntimeFilter(rt message.RuntimeFilterMessage, spec *plan.RuntimeFilterSpec, proc *process.Process) {
	message.SendRuntimeFilter(rt, spec, proc.GetMessageBoard())
	if spec != nil {
		hashBuild.ctr.runtimeFilterDone = true
	}
}
