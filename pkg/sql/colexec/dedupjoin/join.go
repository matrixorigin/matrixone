// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dedupjoin

import (
	"bytes"
	"context"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// receiveWorkerMsg blocks until the mailbox yields a complete worker status or
// the context is canceled. Channel closure and legacy nil messages are invalid:
// this protocol requires exactly one explicit status from every non-merger.
func receiveWorkerMsg(ctx context.Context, mailbox *WorkerJoinMailbox) (*WorkerJoinMsg, error) {
	if mailbox == nil {
		return nil, moerr.NewInternalErrorNoCtx("dedup join worker mailbox is not initialized")
	}
	if err := context.Cause(ctx); err != nil {
		// Prefer an already-published terminal status. It may carry the
		// worker's original error, which is more useful than a generic parent
		// cancellation. Never wait for one after cancellation.
		select {
		case msg, ok := <-mailbox.ch:
			if ok && msg != nil {
				return msg, nil
			}
		default:
		}
		return nil, err
	}
	roundDone, stopped := mailbox.receiveState()
	if stopped {
		return nil, moerr.NewInternalErrorNoCtx(
			"dedup join worker mailbox is stopped before all workers finalized",
		)
	}
	select {
	case <-ctx.Done():
		select {
		case msg, ok := <-mailbox.ch:
			if ok && msg != nil {
				return msg, nil
			}
		default:
		}
		return nil, context.Cause(ctx)
	case <-roundDone:
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		return nil, moerr.NewInternalErrorNoCtx(
			"dedup join worker mailbox stopped before all workers finalized",
		)
	case msg, ok := <-mailbox.ch:
		if !ok {
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			return nil, moerr.NewInternalErrorNoCtx(
				"dedup join worker channel closed before all workers finalized",
			)
		}
		if msg == nil {
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			return nil, moerr.NewInternalErrorNoCtx(
				"dedup join worker returned an empty finalize status",
			)
		}
		return msg, nil
	}
}

// mergeCaptured folds a non-merger worker's captured state into the merger's.
// For each bucket set in msg.captured that the merger has not yet captured,
// the merger copies the per-column values from the worker's capturedVecs into
// its own and marks the bucket. First-wins semantics across workers: the
// merger retains whichever worker's values arrive first.
func (ctr *container) mergeCaptured(ap *DedupJoin, msg *WorkerJoinMsg, proc *process.Process) error {
	if ctr.capturedVecs == nil || msg.capturedVecs == nil {
		return nil
	}
	itr := msg.captured.Iterator()
	for itr.HasNext() {
		bucket := itr.Next()
		if ctr.captured.Contains(bucket) {
			continue
		}
		for cIdx := range ctr.capturedVecs {
			if err := ctr.capturedVecs[cIdx].Copy(
				msg.capturedVecs[cIdx],
				int64(bucket), int64(bucket),
				proc.Mp(),
			); err != nil {
				return err
			}
		}
		ctr.captured.Add(bucket)
	}
	return nil
}

const opName = "dedup_join"

func (dedupJoin *DedupJoin) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": dedup join ")
}
func (dedupJoin *DedupJoin) OpType() vm.OpType {
	return vm.DedupJoin
}

func (dedupJoin *DedupJoin) Prepare(proc *process.Process) (err error) {
	if err := colexec.ValidateDedupAction(dedupJoin.OnDuplicateAction); err != nil {
		return err
	}
	if dedupJoin.allocationAccount == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if dedupJoin.OpAnalyzer == nil {
		dedupJoin.OpAnalyzer = process.NewAnalyzer(dedupJoin.GetIdx(), dedupJoin.IsFirst, dedupJoin.IsLast, "dedup join")
	} else {
		dedupJoin.OpAnalyzer.Reset()
	}
	dedupJoin.ctr.spillThreshold = colexec.ResolveSpillThreshold(dedupJoin.SpillThreshold)
	newEvalVectors := len(dedupJoin.ctr.vecs) == 0
	var evalExecs []colexec.ExpressionExecutor
	if newEvalVectors {
		evalExecs, err = hashbuild.NewExpressionExecutors(
			proc,
			dedupJoin.Conditions[0],
			dedupJoin.allocationAccount,
		)
		if err != nil {
			return err
		}
	}
	if newEvalVectors {
		evecs := make([]evalVector, len(evalExecs))
		for i := range evalExecs {
			evecs[i].executor = evalExecs[i]
		}
		dedupJoin.ctr.vecs = make([]*vector.Vector, len(evalExecs))
		dedupJoin.ctr.evecs = evecs
	}
	return nil
}
func (dedupJoin *DedupJoin) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := dedupJoin.OpAnalyzer
	ctr := &dedupJoin.ctr
	result := vm.NewCallResult()
	var err error
	for {
		switch ctr.state {
		case Build:
			err = dedupJoin.build(analyzer, proc)
			if err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}
			if ctr.mp == nil && !dedupJoin.IsShuffle && ctr.spillEngine == nil {
				ctr.state = End
			} else {
				ctr.state = Probe
			}
		case Probe:
			var bat *batch.Batch
			if ctr.spillEngine != nil && ctr.spillEngine.IsProbing() {
				var readErr error
				bat, readErr = ctr.spillEngine.NextProbeBatch(proc)
				if readErr != nil {
					return result, hashbuild.TerminalBudgetError(proc.Ctx, readErr)
				}
				if bat == nil {
					ctr.spillEngine.FinishBucket()
					ctr.state = Finalize
					ctr.cleanBuf(proc)
					continue
				}
			} else if ctr.spillEngine != nil {
				ctr.state = Finalize
				ctr.cleanBuf(proc)
				continue
			} else {
				result, err = vm.ChildrenCall(dedupJoin.GetChildren(0), proc, analyzer)
				if err != nil {
					return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
				}
				bat = result.Batch
				if bat == nil {
					ctr.state = Finalize
					ctr.cleanBuf(proc)
					continue
				}
				if bat.IsEmpty() {
					continue
				}
			}
			if ctr.batchRowCount == 0 {
				continue
			}
			if err := ctr.probe(bat, dedupJoin, proc, analyzer, &result); err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}
			return result, nil
		case Finalize:
			if dedupJoin.ctr.buf == nil {
				dedupJoin.ctr.lastPos = 0
				err := ctr.finalize(dedupJoin, proc)
				if err != nil {
					return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
				}
				if ctr.state == End {
					continue
				}
			}
			if dedupJoin.ctr.lastPos >= len(dedupJoin.ctr.buf) {
				if ctr.spillEngine != nil {
					ctr.cleanBuf(proc)
					// Clear previous bucket state before advancing.
					ctr.cleanBucketState(proc)
					var allocationErr error
					ok, bktErr := ctr.spillEngine.AdvanceToNextBucket(proc, analyzer,
						func(jm *message.JoinMap, res spillutil.BucketResult) {
							if res == spillutil.BucketReady {
								ctr.mp = jm
								ctr.batches = jm.GetBatches()
								ctr.batchRowCount = jm.GetRowCount()
								rows := ctr.batchRowCount
								ctr.matched, allocationErr = colexec.NewAccountedBitmap(
									rows, proc.Mp(), dedupJoin.allocationAccount,
									hashbuild.HashBuildAllocationOwner,
									dedupJoinAllocationSiteMatched,
								)
							}
						})
					if bktErr != nil {
						return result, hashbuild.TerminalBudgetError(proc.Ctx, bktErr)
					}
					if allocationErr != nil {
						return result, allocationErr
					}
					if ok && ctr.mp != nil {
						// BucketReady: init capture buffers for REPLACE spill path.
						if ctr.batchRowCount > 0 && len(dedupJoin.OldColCapturePlaceholderIdxList) > 0 {
							if err := ctr.initCaptureBuffers(dedupJoin, proc); err != nil {
								return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
							}
						}
						ctr.state = Probe
						continue
					}
					if ok {
						ctr.state = Probe
						continue
					}
				}
				ctr.state = End
				continue
			}

			result.Batch = dedupJoin.ctr.buf[dedupJoin.ctr.lastPos]
			dedupJoin.ctr.lastPos++
			result.Status = vm.ExecHasMore
			return result, nil
		default:
			result.Batch = nil
			result.Status = vm.ExecStop
			return result, nil
		}
	}
}

func (dedupJoin *DedupJoin) build(analyzer process.Analyzer, proc *process.Process) (err error) {
	ctr := &dedupJoin.ctr
	ctr.mp, err = process.MeasureWait(analyzer, resource.WaitOther, func() (*message.JoinMap, error) {
		return message.ReceiveJoinMap(dedupJoin.JoinMapTag, dedupJoin.IsShuffle, dedupJoin.ShuffleIdx, proc.GetMessageBoard(), proc.Ctx)
	})
	if err != nil {
		return
	}
	if ctr.mp != nil {
		ctr.maxAllocSize = max(ctr.maxAllocSize, ctr.mp.Size())
		if ctr.mp.IsSpilled() {
			payload, budget, takeErr := spillutil.TakeSpillBuildPayload(proc, ctr.mp)
			if takeErr != nil {
				return takeErr
			}
			if dedupJoin.allocationAccount == nil {
				_ = payload.Close()
				ctr.mp.Free()
				ctr.mp = nil
				return mpool.ErrAllocationAccountInvalid
			}
			engine, engineErr := spillutil.NewSpillEngine(spillutil.SpillEngineConfig{
				BuildKeyExprs:             dedupJoin.Conditions[1],
				ProbeKeyExprs:             dedupJoin.Conditions[0],
				SpillThreshold:            ctr.spillThreshold,
				NeedsBuildForEmptyProbe:   true,
				NeedBatches:               true,
				IsDedup:                   true,
				OnDuplicateAction:         dedupJoin.OnDuplicateAction,
				DedupBuildKeepLast:        dedupJoin.DedupBuildKeepLast,
				DedupColName:              dedupJoin.DedupColName,
				DedupColTypes:             dedupJoin.DedupColTypes,
				WarningOrdinal:            dedupJoin.WarningOrdinal,
				DelColIdx:                 dedupJoin.DelColIdx,
				DedupDeleteMarkerColIdx:   dedupJoin.DedupDeleteMarkerColIdx,
				DedupDeleteKeepColIdxList: dedupJoin.DedupDeleteKeepColIdxList,
				Budget:                    budget,
			}, dedupJoin.allocationAccount, hashbuild.HashBuildAllocationOwner)
			if engineErr != nil {
				_ = payload.Close()
				ctr.mp.Free()
				ctr.mp = nil
				ctr.cleanEvalVectors()
				return engineErr
			}
			engine.InitFromSpilledFiles(payload.Files)
			ctr.spillEngine = engine
			if err := engine.ScatterProbeTable(proc,
				func() (*batch.Batch, error) {
					input, err := vm.ChildrenCall(dedupJoin.GetChildren(0), proc, analyzer)
					return input.Batch, err
				},
				analyzer,
				func(bat *batch.Batch) ([]*vector.Vector, error) {
					if err := ctr.evalJoinCondition(bat, proc); err != nil {
						return nil, err
					}
					return ctr.vecs, nil
				},
			); err != nil {
				ctr.mp.Free()
				ctr.mp = nil
				engine.Cleanup(proc)
				ctr.spillEngine = nil
				return err
			}
			ctr.mp.Free()
			ctr.mp = nil
			return
		}
	}
	if ctr.mp == nil {
		return
	}
	ctr.batches = ctr.mp.GetBatches()
	ctr.batchRowCount = ctr.mp.GetRowCount()
	if ctr.batchRowCount > 0 {
		rows := ctr.batchRowCount
		ctr.matched, err = colexec.NewAccountedBitmap(
			rows,
			proc.Mp(),
			dedupJoin.allocationAccount,
			hashbuild.HashBuildAllocationOwner,
			dedupJoinAllocationSiteMatched,
		)
		if err != nil {
			return err
		}
	}
	if ctr.batchRowCount > 0 && len(dedupJoin.OldColCapturePlaceholderIdxList) > 0 {
		if err = ctr.initCaptureBuffers(dedupJoin, proc); err != nil {
			return err
		}
	}
	return
}

// initCaptureBuffers allocates per-capture-entry vectors pre-filled with NULL
// (one slot per build bucket) and pre-computes the Result→capture mapping.
// Only invoked when OldColCapturePlaceholderIdxList is non-empty, i.e. the
// REPLACE INTO merged main-table scan path.
func (ctr *container) initCaptureBuffers(ap *DedupJoin, proc *process.Process) error {
	if !ctr.mp.HashOnUnique() {
		// REPLACE INTO only issues capture when deduplicating on a unique key,
		// in which case every build row produces its own bucket. The non-unique
		// code path has a different bucket→row mapping and is intentionally not
		// supported here.
		return moerr.NewInternalError(proc.Ctx, "dedup join old-col capture requires hashOnUnique build")
	}
	n := len(ap.OldColCapturePlaceholderIdxList)
	ctr.capturedVecs = make([]*vector.Vector, n)
	for i, probePos := range ap.OldColCaptureProbeIdxList {
		typ := ap.LeftTypes[probePos]
		vec, err := vector.NewOffHeapVecWithTypeAndAllocation(
			typ,
			ap.stateAllocation,
		)
		if err != nil {
			return err
		}
		if err := vector.AppendMultiFixed(vec, 0, true, int(ctr.batchRowCount), proc.Mp()); err != nil {
			vec.Free(proc.Mp())
			ctr.capturedVecs[i] = nil
			return err
		}
		ctr.capturedVecs[i] = vec
	}
	var err error
	ctr.captured, err = colexec.NewAccountedBitmap(
		ctr.batchRowCount,
		proc.Mp(),
		ap.allocationAccount,
		hashbuild.HashBuildAllocationOwner,
		dedupJoinAllocationSiteCaptured,
	)
	if err != nil {
		ctr.cleanCaptured(proc)
		return err
	}
	ctr.captureResultIdx = make([]int32, len(ap.Result))
	for j := range ctr.captureResultIdx {
		ctr.captureResultIdx[j] = -1
	}
	for j, rp := range ap.Result {
		if rp.Rel != 1 {
			continue
		}
		for k, placeholderPos := range ap.OldColCapturePlaceholderIdxList {
			if rp.Pos == placeholderPos {
				ctr.captureResultIdx[j] = int32(k)
				break
			}
		}
	}
	return nil
}
func (ctr *container) finishProbe(ap *DedupJoin, proc *process.Process) error {
	if ap.needsFinalizeMerge() {
		if !ap.IsMerger {
			if ap.Mailbox == nil {
				return moerr.NewInternalErrorNoCtx("dedup join worker mailbox is not initialized")
			}
			msg := &WorkerJoinMsg{matched: ctr.matched}
			if len(ap.OldColCapturePlaceholderIdxList) > 0 {
				msg.captured = ctr.captured
				msg.capturedVecs = ctr.capturedVecs
			}
			if err := context.Cause(proc.Ctx); err != nil {
				return err
			}
			sent, stopped, roundDone := ap.Mailbox.trySend(msg)
			if stopped {
				// The merger already terminated this generation. Ownership
				// remains local and Free will release the capture vectors.
				ctr.state = End
				return nil
			}
			if !sent {
				return moerr.NewInternalErrorNoCtx(
					"dedup join worker mailbox is unexpectedly full",
				)
			}
			// Ownership transfers only after trySend succeeds. Before that
			// point Reset/Free still owns and releases these vectors.
			ctr.captured = nil
			ctr.capturedVecs = nil
			ctr.matched = nil
			// Publication, not acknowledgement, is the worker's single status
			// for this round. Mark it before waiting so concurrent cancellation
			// cannot make Reset enqueue a duplicate abort status.
			ctr.roundStatusPublished = true
			select {
			case <-roundDone:
				// completeRound closes this acknowledgement and installs the
				// next round under the same mailbox lock, before any later
				// trySend can enter. From this point Reset must publish an
				// abort for that next round: the merger may advance before this
				// worker resumes execution.
				ctr.roundStatusPublished = false
			case <-proc.Ctx.Done():
				return context.Cause(proc.Ctx)
			}
			return nil
		}

		for cnt := 1; cnt < int(ap.NumCPU); cnt++ {
			msg, err := receiveWorkerMsg(proc.Ctx, ap.Mailbox)
			if err != nil {
				freeWorkerJoinMsg(msg, proc)
				ap.Mailbox.stopAndDrain(proc)
				return err
			}

			if msg.aborted {
				freeWorkerJoinMsg(msg, proc)
				ap.Mailbox.stopAndDrain(proc)
				if msg.err != nil {
					return msg.err
				}
				if err := context.Cause(proc.Ctx); err != nil {
					return err
				}
				// A normal upper-operator early stop is not a query error, but
				// no partial unmatched-build output may escape.
				ctr.state = End
				return nil
			}
			if ctr.matched != nil && msg.matched != nil {
				ctr.matched.Or(msg.matched)
			}
			var mergeErr error
			if len(ap.OldColCapturePlaceholderIdxList) > 0 && msg.captured != nil {
				mergeErr = ctr.mergeCaptured(ap, msg, proc)
			}
			freeWorkerJoinMsg(msg, proc)
			if mergeErr != nil {
				ap.Mailbox.stopAndDrain(proc)
				return mergeErr
			}
		}
		if err := context.Cause(proc.Ctx); err != nil {
			ap.Mailbox.stopAndDrain(proc)
			return err
		}
		// Do not release a fast worker into the next spill bucket until every
		// worker's status for this bucket has been collected.
		ap.Mailbox.completeRound()
	}

	return nil
}
func (ctr *container) finalize(ap *DedupJoin, proc *process.Process) error {
	var err error
	if err := ctr.finishProbe(ap, proc); err != nil {
		return err
	}
	if ctr.state == End {
		return nil
	}

	if ctr.matched == nil {
		return nil
	}

	if ctr.matched.Count() == 0 {
		// constructDedupJoin copies node.ProjectList into ap.Result without
		// dedup, and the REPLACE planner can alias multiple projections onto
		// the same build column, so a non-capture build position may be
		// referenced more than once. Ownership transfer (steal the build
		// vector and nil it out) is only safe when a position is referenced
		// exactly once; duplicates must copy, otherwise the second reference
		// reads a nil vector. Count references first.
		buildPosRefCount := make(map[int32]int, len(ap.Result))
		for j, rp := range ap.Result {
			if rp.Rel != 1 {
				continue
			}
			if len(ctr.captureResultIdx) > 0 && ctr.captureResultIdx[j] >= 0 {
				continue
			}
			buildPosRefCount[rp.Pos]++
		}
		ap.ctr.buf = make([]*batch.Batch, len(ctr.batches))
		for i := range ap.ctr.buf {
			ap.ctr.buf[i] = batch.NewOffHeapWithSize(len(ap.Result))
			bat := ctr.batches[i]
			ap.ctr.buf[i].Attrs = bat.Attrs
			batSize := bat.RowCount()
			// Flat-index offset of this build batch in capturedVecs space.
			// hashOnUnique guarantees a 1:1 bucket↔flat-row mapping.
			capOffset := int64(i) * int64(colexec.DefaultBatchSize)
			for j, rp := range ap.Result {
				if rp.Rel == 1 {
					if len(ctr.captureResultIdx) > 0 && ctr.captureResultIdx[j] >= 0 {
						// Capture column: when matched==0, no probe hit any
						// bucket, so capturedVecs are still all-NULL. Emit a
						// pre-filled NULL vector directly instead of copying.
						cIdx := ctr.captureResultIdx[j]
						if ctr.captured != nil && ctr.captured.Count() > 0 {
							typ := ap.RightTypes[rp.Pos]
							ap.ctr.buf[i].Vecs[j], err = ap.newResultVector(typ)
							if err != nil {
								return err
							}
							if err := ap.ctr.buf[i].Vecs[j].UnionBatch(ctr.capturedVecs[cIdx], capOffset, batSize, nil, proc.Mp()); err != nil {
								return err
							}
						} else {
							ap.ctr.buf[i].Vecs[j], err = ap.newResultVector(ap.RightTypes[rp.Pos])
							if err != nil {
								return err
							}
							if err := vector.AppendMultiFixed(ap.ctr.buf[i].Vecs[j], 0, true, batSize, proc.Mp()); err != nil {
								return err
							}
						}
					} else if buildPosRefCount[rp.Pos] == 1 {
						// Non-capture build column referenced exactly once:
						// transfer ownership from the build batch to avoid a
						// full copy.
						ap.ctr.buf[i].Vecs[j] = bat.Vecs[rp.Pos]
						bat.Vecs[rp.Pos] = nil
					} else {
						// Non-capture build column referenced more than once
						// (aliased projections). Copy so every reference gets
						// its own valid vector; ownership transfer here would
						// leave later references reading a nil vector.
						typ := ap.RightTypes[rp.Pos]
						ap.ctr.buf[i].Vecs[j], err = ap.newResultVector(typ)
						if err != nil {
							return err
						}
						if err := vector.GetUnionAllFunction(typ, proc.Mp())(ap.ctr.buf[i].Vecs[j], bat.Vecs[rp.Pos]); err != nil {
							return err
						}
					}
				} else {
					ap.ctr.buf[i].Vecs[j], err = ap.newResultVector(ap.LeftTypes[rp.Pos])
					if err != nil {
						return err
					}
					if err := vector.AppendMultiFixed(ap.ctr.buf[i].Vecs[j], 0, true, batSize, proc.Mp()); err != nil {
						return err
					}
				}
			}
			ap.ctr.buf[i].SetRowCount(batSize)
		}
		return nil
	}
	if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil && proc.Base != nil && proc.GetStmtProfile().GetStatementIgnore() && ap.OnDuplicateAction == plan.Node_IGNORE {
		var keys []*plan.Expr
		if len(ap.Conditions) > 1 {
			keys = ap.Conditions[1]
		}
		itr := ctr.matched.Iterator()
		for itr.HasNext() {
			row := itr.Next()
			batchIndex, offset := int(row/colexec.DefaultBatchSize), int(row%colexec.DefaultBatchSize)
			var rejected *batch.Batch
			if batchIndex < len(ctr.batches) {
				rejected = ctr.batches[batchIndex]
			}
			colexec.RecordOrderedDuplicateWarningForBatch(warnings, rejected, offset, ap.WarningOrdinal, keys, ap.DedupColName, ap.DedupColTypes)
		}
	}
	count := int(ctr.batchRowCount) - ctr.matched.Count()
	if count == 0 {
		return nil
	}
	ctr.matched.Negate()
	sels, err := mpool.MakeSliceAccounted[int32](
		count,
		proc.Mp(),
		ap.allocationAccount,
		hashbuild.HashBuildAllocationOwner,
		dedupJoinAllocationSiteFinalizeSelections,
	)
	if err != nil {
		return err
	}
	sels = sels[:0]
	defer mpool.FreeSlice(proc.Mp(), sels)
	itr := ctr.matched.Iterator()
	for itr.HasNext() {
		r := itr.Next()
		sels = append(sels, int32(r))
	}
	batCnt := (count-1)/colexec.DefaultBatchSize + 1
	ap.ctr.buf = make([]*batch.Batch, batCnt)
	for i := range ap.ctr.buf {
		var newSels []int32
		if i+1 < batCnt {
			newSels = sels[i*colexec.DefaultBatchSize : (i+1)*colexec.DefaultBatchSize]
		} else {
			newSels = sels[i*colexec.DefaultBatchSize:]
		}
		ap.ctr.buf[i] = batch.NewOffHeapWithSize(len(ap.Result))
		for j, rp := range ap.Result {
			if rp.Rel == 1 {
				ap.ctr.buf[i].Vecs[j], err = ap.newResultVector(ap.RightTypes[rp.Pos])
				if err != nil {
					return err
				}
				if err := unionSelsByBatch(ap.ctr.buf[i].Vecs[j], ctr.batches, rp.Pos, newSels, proc); err != nil {
					return err
				}
			} else {
				ap.ctr.buf[i].Vecs[j], err = ap.newResultVector(ap.LeftTypes[rp.Pos])
				if err != nil {
					return err
				}
				if err := vector.AppendMultiFixed(ap.ctr.buf[i].Vecs[j], 0, true, len(newSels), proc.Mp()); err != nil {
					return err
				}
			}
		}
		ap.ctr.buf[i].SetRowCount(len(newSels))
	}

	return nil
}

func (ctr *container) probe(bat *batch.Batch, ap *DedupJoin, proc *process.Process, analyzer process.Analyzer, result *vm.CallResult) error {
	if err := ap.resetRBat(); err != nil {
		return err
	}
	err := ctr.evalJoinCondition(bat, proc)
	if err != nil {
		return err
	}

	count := bat.RowCount()
	if ctr.cachedItr == nil {
		ctr.cachedItr = ctr.mp.NewIterator()
	}
	itr := ctr.cachedItr
	isPessimistic := proc.GetTxnOperator().Txn().IsPessimistic()
	for i := 0; i < count; i += hashmap.UnitLimit {
		n := count - i
		if n > hashmap.UnitLimit {
			n = hashmap.UnitLimit
		}
		vals, zvals, err := itr.Find(i, n, ctr.vecs)
		if err != nil {
			return err
		}
		for k := 0; k < n; k++ {
			if zvals[k] == 0 || vals[k] == 0 {
				continue
			}
			if ctr.mp.IsDeleted(vals[k] - 1) {
				keys := ctr.mp.DeletedZeroKeys
				if keys == nil || !colexec.MayMatchBothZeroSigns(ctr.vecs[0], i+k) {
					continue
				}
				// The hash key can have lost the sign. Compare with the stored
				// column, never the result of _constraint_key.
				probe := ap.Conditions[0][0]
				if raw := function.ConstraintKeyInput(probe); raw != nil {
					probe = raw
				}
				col := probe.GetCol()
				if col == nil || col.ColPos < 0 || int(col.ColPos) >= len(bat.Vecs) {
					return moerr.NewInternalError(proc.Ctx, "missing physical UPDATE key")
				}
				raw := bat.Vecs[col.ColPos].GetRawBytesAt(i + k)
				idx := sort.Search(keys.Length(), func(j int) bool { return bytes.Compare(keys.GetBytesAt(j), raw) >= 0 })
				if idx < keys.Length() && bytes.Equal(keys.GetBytesAt(idx), raw) {
					continue
				}
			}
			switch ap.OnDuplicateAction {
			case plan.Node_FAIL:
				// REPLACE INTO merged-scan path: on bucket hit, capture the
				// probe-side old-column values into per-bucket buffers instead
				// of raising DuplicateEntry. The captured values are emitted
				// alongside the build row in finalize().
				if len(ap.OldColCapturePlaceholderIdxList) > 0 {
					bucket := uint64(vals[k] - 1)
					if !ctr.captured.Contains(bucket) {
						for cIdx, probePos := range ap.OldColCaptureProbeIdxList {
							if err := ctr.capturedVecs[cIdx].Copy(bat.Vecs[probePos], int64(bucket), int64(i+k), proc.Mp()); err != nil {
								return err
							}
						}
						ctr.captured.Add(bucket)
					}
					continue
				}
				// do nothing for txn.mode = Optimistic
				if !isPessimistic {
					continue
				}
				var rowStr string
				if len(ap.DedupColTypes) == 1 {
					if ap.DedupColName == catalog.IndexTableIndexColName {
						if ctr.vecs[0].GetType().Oid == types.T_varchar {
							t, _, schema, err := types.DecodeTuple(ctr.vecs[0].GetBytesAt(i + k))
							if err == nil && len(schema) > 1 {
								rowStr = t.ErrString(make([]int32, len(schema)))
							}
						}
					}
					if len(rowStr) == 0 {
						rowStr, err = colexec.FormatDedupKey(ctr.vecs[0], i+k, ap.DedupColTypes)
						if err != nil {
							return err
						}
					}
				} else {
					rowStr, err = colexec.FormatDedupKey(ctr.vecs[0], i+k, ap.DedupColTypes)
					if err != nil {
						return err
					}
				}
				return moerr.NewDuplicateEntry(proc.Ctx, rowStr, ap.DedupColName)
			case plan.Node_IGNORE:
				if sels := ctr.mp.GetSels(vals[k]); len(sels) > 0 {
					for _, sel := range sels {
						ctr.matched.Add(uint64(sel))
					}
				} else {
					// Compact unique maps omit GroupSels; in that representation
					// group g still maps directly to build row g-1.
					ctr.matched.Add(vals[k] - 1)
				}

			}
		}
	}

	result.Batch = ctr.rbat
	ap.ctr.lastPos = 0
	return nil
}
func (ctr *container) evalJoinCondition(bat *batch.Batch, proc *process.Process) error {
	for i := range ctr.evecs {
		vec, err := ctr.evecs[i].executor.Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return err
		}
		ctr.vecs[i] = vec
		ctr.evecs[i].vec = vec
	}
	return nil
}

func unionSelsByBatch(dst *vector.Vector, batches []*batch.Batch, colPos int32, sels []int32, proc *process.Process) error {
	if len(sels) <= 16 {
		for _, sel := range sels {
			idx1, idx2 := sel/colexec.DefaultBatchSize, sel%colexec.DefaultBatchSize
			if err := dst.UnionOne(batches[idx1].Vecs[colPos], int64(idx2), proc.Mp()); err != nil {
				return err
			}
		}
		return nil
	}
	offsets := make([]int64, 0, len(sels))
	prevIdx := int32(-1)
	for _, sel := range sels {
		idx1 := sel / colexec.DefaultBatchSize
		idx2 := int64(sel % colexec.DefaultBatchSize)
		if idx1 != prevIdx {
			if prevIdx >= 0 && len(offsets) > 0 {
				if err := dst.Union(batches[prevIdx].Vecs[colPos], offsets, proc.Mp()); err != nil {
					return err
				}
				offsets = offsets[:0]
			}
			prevIdx = idx1
		}
		offsets = append(offsets, idx2)
	}
	if len(offsets) > 0 {
		if err := dst.Union(batches[prevIdx].Vecs[colPos], offsets, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}
func (dedupJoin *DedupJoin) newResultVector(typ types.Type) (*vector.Vector, error) {
	return vector.NewOffHeapVecWithTypeAndAllocation(typ, dedupJoin.resultAllocation)
}

func (dedupJoin *DedupJoin) resetRBat() error {
	ctr := &dedupJoin.ctr
	if ctr.rbat != nil {
		ctr.rbat.CleanOnlyData()
	} else {
		ctr.rbat = batch.NewOffHeapWithSize(len(dedupJoin.Result))
		for i, rp := range dedupJoin.Result {
			if rp.Rel == 0 {
				ctr.rbat.Vecs[i] = vector.NewOffHeapVecWithType(dedupJoin.LeftTypes[rp.Pos])
			} else {
				ctr.rbat.Vecs[i] = vector.NewOffHeapVecWithType(dedupJoin.RightTypes[rp.Pos])
			}
		}
		if err := ctr.rbat.SetAllocationAccount(dedupJoin.resultAllocation); err != nil {
			ctr.rbat.Clean(nil)
			ctr.rbat = nil
			return err
		}
	}
	return nil
}
