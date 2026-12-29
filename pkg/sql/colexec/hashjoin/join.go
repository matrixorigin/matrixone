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
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "hash_join"

func (hashJoin *HashJoin) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	switch hashJoin.JoinType {
	case plan.Node_INNER:
		buf.WriteString(": inner join ")
	case plan.Node_LEFT:
		buf.WriteString(": left join ")
	case plan.Node_RIGHT:
		buf.WriteString(": right join ")
	case plan.Node_SEMI:
		if hashJoin.IsRightJoin {
			buf.WriteString(": right semi join ")
		} else {
			buf.WriteString(": semi join ")
		}
	case plan.Node_ANTI:
		if hashJoin.IsRightJoin {
			buf.WriteString(": right anti join ")
		} else {
			buf.WriteString(": anti join ")
		}
	case plan.Node_SINGLE:
		buf.WriteString(": single join ")
	case plan.Node_MARK:
		buf.WriteString(": hash mark join ")
	case plan.Node_OUTER:
		buf.WriteString(": full outer join ")
	}
}

func (hashJoin *HashJoin) OpType() vm.OpType {
	return vm.HashJoin
}

func (hashJoin *HashJoin) Prepare(proc *process.Process) (err error) {
	if key := hashJoin.SingleDistinctKey; key != 0 &&
		(key < 0 || int(key) > len(hashJoin.RightTypes) || !hashJoin.IsLeftSingle()) {
		return moerr.NewInternalError(proc.Ctx, "invalid hash SINGLE DISTINCT key")
	}
	if hashJoin.IsMark() {
		if err := hashJoin.validateMarkJoin(proc); err != nil {
			return err
		}
	}
	if hashJoin.allocationAccount == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	hashJoin.recursiveProbe = false
	if hashJoin.NumChildren() > 0 {
		_ = vm.HandleAllOp(hashJoin.GetChildren(0), func(_ vm.Operator, op vm.Operator) error {
			if op.OpType() == vm.MergeRecursive {
				hashJoin.recursiveProbe = true
			}
			return nil
		})
	}

	if hashJoin.OpAnalyzer == nil {
		hashJoin.OpAnalyzer = process.NewAnalyzer(hashJoin.GetIdx(), hashJoin.IsFirst, hashJoin.IsLast, opName)
	} else {
		hashJoin.OpAnalyzer.Reset()
	}

	ctr := &hashJoin.ctr
	ctr.outputTarget, ctr.outputRowWidth, ctr.outputBytes = 0, 0, 0
	if memory := proc.Base.ImportMemory; memory != nil {
		if memory.UnitBytes <= 0 {
			return moerr.NewInternalErrorf(proc.Ctx, "invalid join output memory unit %d", memory.UnitBytes)
		}
		ctr.outputTarget = memory.UnitBytes
		if width, fixed := hashJoin.fixedOutputRowWidth(); fixed {
			ctr.outputRowWidth = width
		}
	}
	ctr.setSpillThreshold(hashJoin.SpillThreshold)

	if hashJoin.NonEqCond != nil && len(ctr.joinBats) == 0 {
		ctr.joinBats = make([]*batch.Batch, 2)
		single := hashJoin.IsLeftSingle() && hashJoin.SingleDistinctKey == 0
		if single || hashJoin.IsLeftOuter() || hashJoin.IsRightOuter() {
			ctr.pairCols, ctr.batchPairs = plan2.BatchPairFilterColumns(hashJoin.NonEqCond, single)
		}
	}

	if len(ctr.eqCondVecs) == 0 {
		eqCondExecs, err := hashbuild.NewExpressionExecutors(
			proc,
			hashJoin.EqConds[0],
			hashJoin.allocationAccount,
		)
		if err != nil {
			return err
		}

		var nonEqCondExec colexec.ExpressionExecutor
		if hashJoin.NonEqCond != nil {
			var nonEqExecs []colexec.ExpressionExecutor
			nonEqExecs, err = hashbuild.NewExpressionExecutors(
				proc,
				[]*plan.Expr{hashJoin.NonEqCond},
				hashJoin.allocationAccount,
			)
			if err != nil {
				for _, exec := range eqCondExecs {
					exec.Free()
				}
				return err
			}
			nonEqCondExec = nonEqExecs[0]
		}

		ctr.eqCondVecs = make([]*vector.Vector, len(hashJoin.EqConds[0]))
		ctr.eqCondExecs = eqCondExecs
		ctr.nonEqCondExec = nonEqCondExec
	}

	return err
}

func (hashJoin *HashJoin) validateMarkJoin(proc *process.Process) error {
	if hashJoin.NonEqCond != nil {
		return moerr.NewInternalError(proc.Ctx, "hash MARK join does not support residual conditions")
	}
	if len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) == 0 || len(hashJoin.EqConds[0]) != len(hashJoin.EqConds[1]) {
		return moerr.NewInternalError(proc.Ctx, "hash MARK join requires matching non-empty probe and build keys")
	}
	if len(hashJoin.EqConds[0]) > 1 {
		for i := range hashJoin.EqConds[0] {
			if !hashJoin.EqConds[0][i].Typ.NotNullable || !hashJoin.EqConds[1][i].Typ.NotNullable {
				return moerr.NewInternalError(proc.Ctx, "hash MARK join requires composite keys to be not nullable")
			}
		}
	}
	for _, result := range hashJoin.ResultCols {
		if result.Rel != 0 && result.Rel != -1 {
			return moerr.NewInternalErrorf(proc.Ctx, "hash MARK join has unexpected result relation %d", result.Rel)
		}
	}
	return nil
}

func (hashJoin *HashJoin) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := hashJoin.OpAnalyzer

	ctr := &hashJoin.ctr
	input := vm.NewCallResult()
	result := vm.NewCallResult()
	var err error

	for {
		switch ctr.state {
		case Build:
			err = hashJoin.build(analyzer, proc)
			if err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}

			if ctr.mp == nil && ctr.spillEngine == nil && !hashJoin.EmitUnmatchedProbe() && !hashJoin.IsMark() && !hashJoin.recursiveProbe {
				// TODO: early terminate the probe side for shuffle join
				if !hashJoin.IsShuffle {
					ctr.state = End
					continue
				}
			}

			if hashJoin.CanSkipProbe && ctr.mp != nil && ctr.mp.PushedRuntimeFilterIn() && hashJoin.NonEqCond == nil {
				ctr.skipProbe = true
			}

			ctr.state = Probe

		case Probe:
			if ctr.leftBat == nil {
				input, err = hashJoin.getInputBatch(proc, analyzer)
				if err != nil {
					return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
				}
				bat := input.Batch

				if bat == nil {
					if hashJoin.EmitUnmatchedBuild() {
						ctr.state = SyncBitmap
					} else {
						ctr.state = End
					}

					continue
				}

				if bat.Last() {
					result.Batch = input.Batch
					return result, nil
				}

				if bat.IsEmpty() {
					continue
				}

				if ctr.mp == nil && !ctr.probeEmitUnmatched && !ctr.probeMark {
					continue
				}

				ctr.leftBat = bat
				ctr.lastIdx = 0
				// Spill buckets can reuse join map group IDs.
				if ctr.spillEngine != nil && ctr.probeRows != nil {
					ctr.probeRows.reset()
				}
				if !ctr.skipProbe {
					hashJoin.prepareBuildOutputAreaCheck()
				}
				// UnionMulti copies the probe value once for each unfiltered match group.
				copyProbeOnce := ctr.probeHashOnPK || hashJoin.NonEqCond == nil
				ctr.checkProbeArea = !hashJoin.IsShuffle && ctr.mp != nil && !ctr.skipProbe &&
					!ctr.checkBuildArea && needsOutputAreaCheck(hashJoin.ResultCols, bat, 0, copyProbeOnce)
			}

			if err = hashJoin.resetResultBat(); err != nil {
				return result, err
			}
			for i, rp := range hashJoin.ResultCols {
				if rp.Rel == 0 {
					ctr.resBat.Vecs[i].SetSorted(ctr.leftBat.Vecs[rp.Pos].GetSorted())
				}
			}

			if ctr.skipProbe && ctr.outputTarget > 0 {
				if err := ctr.emptyProbe(hashJoin, proc, &result); err != nil {
					return result, err
				}
				return result, nil
			}
			if ctr.skipProbe {
				rowCount := ctr.leftBat.RowCount()
				var srcVec *vector.Vector
				var targetVec *vector.Vector

				for i, rp := range hashJoin.ResultCols {
					srcVec = ctr.leftBat.Vecs[rp.Pos]
					targetVec = ctr.resBat.Vecs[i]
					err = targetVec.UnionBatch(srcVec, 0, rowCount, nil, proc.Mp())
					if err != nil {
						return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
					}
				}

				ctr.leftBat = nil
				ctr.resBat.SetRowCount(rowCount)
				result.Batch = ctr.resBat

				return result, nil
			}

			startRow := ctr.lastIdx

			if ctr.mp == nil {
				err = ctr.emptyProbe(hashJoin, proc, &result)
			} else {
				err = ctr.probe(hashJoin, proc, &result)
			}
			if err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}

			if hashJoin.IsRightSemi() || hashJoin.IsRightAnti() {
				continue
			}

			if ctr.lastIdx == startRow && ctr.leftBat != nil &&
				(result.Batch == nil || result.Batch.IsEmpty()) {
				return result, moerr.NewInternalErrorNoCtx("hash join hanging")
			}

			return result, nil

		case SyncBitmap:
			err := ctr.syncBitmap(hashJoin, proc)
			if err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}

			// Only enter Finalize when syncBitmap ran to completion and set
			// the iterator. It stays nil for non-merger workers, when there
			// is no bitmap at all, or when the merger observed teardown (a
			// worker sent a nil bitmap on Reset, or the context was
			// canceled) — in all these cases there is nothing to finalize.
			if ctr.rightMatchedIter == nil {
				ctr.state = End
			} else {
				ctr.state = Finalize
			}

			continue

		case Finalize:
			err := ctr.finalize(hashJoin, proc, &result)
			if err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}

			if result.Batch == nil {
				ctr.state = End

				// For spilled join, clean up current bucket and move to next
				if (ctr.spillEngine != nil) && (ctr.spillEngine.HasMoreBuckets() || ctr.spillEngine.IsProbing()) {
					ctr.freeRightRowsMatched(proc)
					ctr.cleanHashMap()
					ctr.state = Probe
				}
				continue
			}

			return result, nil

		default:
			result.Batch = nil
			result.Status = vm.ExecStop
			return result, nil
		}
	}
}

func (hashJoin *HashJoin) build(analyzer process.Analyzer, proc *process.Process) (err error) {
	ctr := &hashJoin.ctr
	dep, err := process.MeasureWait(analyzer, resource.WaitOther, func() (message.JoinMapResult, error) {
		return message.ReceiveJoinMapResult(hashJoin.JoinMapTag, hashJoin.IsShuffle, hashJoin.ShuffleIdx, proc.GetMessageBoard(), proc.Ctx)
	})
	if err != nil {
		return err
	}
	if buildErr := dep.BuildError(); buildErr != nil {
		// A terminal BuildError is a failed dependency, never an empty build.
		// Return before consuming probe input so no successful rows can escape.
		// AsError keeps cancellation identity so a build that merely observed the
		// pipeline cancel cannot mask the error that canceled it.
		return buildErr.AsError()
	}
	ctr.mp = dep.JoinMap()

	// Pre-compute per-query flags for the probe loop.
	ctr.probeEmitUnmatched = hashJoin.EmitUnmatchedProbe()
	ctr.probeRightSemiAnti = !hashJoin.IsRightSemi() && !hashJoin.IsAnti()
	ctr.probeRightJoin = hashJoin.IsRightJoin
	ctr.probeSingle = hashJoin.IsSingle()
	ctr.probeLeftSingle = hashJoin.IsLeftSingle()
	ctr.probeLeftSemi = hashJoin.IsLeftSemi()
	ctr.probeLeftAnti = hashJoin.IsLeftAnti()
	ctr.probeMark = hashJoin.IsMark()
	ctr.buildHasNullKey = false
	ctr.globalBuildRowCnt = 0

	if ctr.mp != nil {
		ctr.maxAllocSize = max(ctr.maxAllocSize, ctr.mp.Size())
		ctr.buildHasNullKey = ctr.mp.HasNullKey()
		ctr.globalBuildRowCnt = ctr.mp.GetRowCount()

		// Handle spilled build side
		if ctr.mp.IsSpilled() {
			payload, budget, takeErr := spillutil.TakeSpillBuildPayload(proc, ctr.mp)
			if takeErr != nil {
				return takeErr
			}
			if hashJoin.allocationAccount == nil {
				_ = payload.Close()
				ctr.mp.Free()
				ctr.mp = nil
				return mpool.ErrAllocationAccountInvalid
			}
			engine, engineErr := spillutil.NewSpillEngine(spillutil.SpillEngineConfig{
				BuildKeyExprs:           hashJoin.EqConds[1],
				ProbeKeyExprs:           hashJoin.EqConds[0],
				SpillThreshold:          ctr.spillThreshold,
				NeedsProbeForEmptyBuild: hashJoin.EmitUnmatchedProbe() || hashJoin.IsMark(),
				NeedsBuildForEmptyProbe: hashJoin.EmitUnmatchedBuild(),
				HashOnPK:                hashJoin.HashOnPK,
				NeedAllocateSels:        !hashJoin.HashOnPK,
				NeedBatches:             hashJoin.NeedBuildBatches(),
				Budget:                  budget,
			}, hashJoin.allocationAccount, hashbuild.HashBuildAllocationOwner)
			if engineErr != nil {
				_ = payload.Close()
				ctr.mp.Free()
				ctr.mp = nil
				ctr.cleanEqCondExecutors()
				return engineErr
			}
			engine.InitFromSpilledFiles(payload.Files)
			ctr.spillEngine = engine
			if err := engine.ScatterProbeTable(proc,
				func() (*batch.Batch, error) {
					input, err := vm.ChildrenCall(hashJoin.GetChildren(0), proc, analyzer)
					return input.Batch, err
				},
				analyzer,
				func(bat *batch.Batch) ([]*vector.Vector, error) {
					if err := ctr.evalJoinCondition(bat, proc); err != nil {
						return nil, err
					}
					return ctr.eqCondVecs, nil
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
			return nil
		}
	}

	if ctr.mp == nil {
		return
	}
	ctr.rightBats = ctr.mp.GetBatches()
	ctr.rightRowCnt = ctr.mp.GetRowCount()
	ctr.probeHashOnPK = ctr.mp.HashOnUnique()

	if hashJoin.EmitUnmatchedBuild() {
		if ctr.rightRowCnt > 0 {
			ctr.rightRowsMatched, err = colexec.NewAccountedBitmap(
				ctr.rightRowCnt,
				proc.Mp(),
				hashJoin.allocationAccount,
				hashbuild.HashBuildAllocationOwner,
				hashJoinAllocationSiteMatchedRows,
			)
			if err != nil {
				return err
			}
		}
	}

	return
}

func (hashJoin *HashJoin) getInputBatch(proc *process.Process, analyzer process.Analyzer) (vm.CallResult, error) {
	if hashJoin.ctr.spillEngine == nil {
		return vm.ChildrenCall(hashJoin.GetChildren(0), proc, analyzer)
	}
	return hashJoin.getSpilledInputBatch(proc, analyzer)
}

func (hashJoin *HashJoin) getSpilledInputBatch(proc *process.Process, analyzer process.Analyzer) (vm.CallResult, error) {
	var result vm.CallResult
	ctr := &hashJoin.ctr
	engine := ctr.spillEngine

	for {
		// Read next probe batch from current bucket.
		if ctr.probeBucketActive {
			bat, err := engine.NextProbeBatch(proc)
			if err != nil {
				return result, err
			}
			if bat != nil {
				result.Batch = bat
				return result, nil
			}
			// EOF on probe file.
			engine.FinishBucket()
			ctr.probeBucketActive = false
			if ctr.rightRowsMatched != nil {
				return result, nil // trigger Finalize for unmatched right rows
			}
			ctr.cleanHashMap()
		}

		// Load next bucket via engine convenience method.
		if ctr.mp == nil {
			var allocationErr error
			ok, err := engine.AdvanceToNextBucket(proc, analyzer,
				func(jm *message.JoinMap, res spillutil.BucketResult) {
					if res == spillutil.BucketReady {
						ctr.mp = jm
						ctr.rightBats = jm.GetBatches()
						ctr.rightRowCnt = jm.GetRowCount()
						ctr.probeHashOnPK = ctr.mp.HashOnUnique()
						if hashJoin.EmitUnmatchedBuild() && ctr.rightRowCnt > 0 {
							ctr.rightRowsMatched, allocationErr =
								colexec.NewAccountedBitmap(
									ctr.rightRowCnt,
									proc.Mp(),
									hashJoin.allocationAccount,
									hashbuild.HashBuildAllocationOwner,
									hashJoinAllocationSiteMatchedRows,
								)
							ctr.rightMatchedIter = nil
						}
					}
				})
			if err != nil {
				return result, err
			}
			if allocationErr != nil {
				return result, allocationErr
			}
			if !ok {
				return result, nil
			}
			hashmap.IteratorClearOwner(ctr.itr)
			ctr.itr = nil
			ctr.probeState = psNextBatch
			ctr.lastIdx = 0
			ctr.vsIdx = 0
			ctr.probeBucketActive = true
		}
	}
}

func (ctr *container) probe(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult) error {
	err := ctr.evalJoinCondition(ctr.leftBat, proc)
	if err != nil {
		return err
	}

	batchFilter := hashJoin.NonEqCond != nil && ctr.probeLeftSingle && hashJoin.SingleDistinctKey == 0 &&
		ctr.outputTarget == 0 && plan2.CanBatchProbeFilter(hashJoin.NonEqCond)
	residual := hashJoin.NonEqCond != nil && !batchFilter
	var probeFilter vector.FunctionParameterWrapper[bool]
	if residual {
		if ctr.joinBats[0] == nil {
			ctr.joinBats[0], ctr.cfs1 = colexec.NewJoinBatch(ctr.leftBat, proc.Mp())
		}
		if ctr.joinBats[1] == nil && ctr.rightRowCnt > 0 {
			ctr.joinBats[1], ctr.cfs2 = colexec.NewJoinBatch(ctr.rightBats[0], proc.Mp())
		}
	}

	if ctr.itr == nil {
		ctr.itr = ctr.mp.NewIterator()
	}
	leftRowCnt := ctr.leftBat.RowCount()
	resRowCnt := 0
	outputLimit := ctr.maxOutputRows()
	distinctKey := int(hashJoin.SingleDistinctKey) - 1
	// Resolve an ambiguous SINGLE group before emitting its only output.
	checkGroup := distinctKey >= 0 || ctr.probeLeftSingle && residual ||
		(hashJoin.DistinctProbe && hashJoin.IsInner() &&
			!hashJoin.IsRightJoin && hashJoin.NonEqCond == nil)
	probeColumnsCopied, err := ctr.copyUniqueLeftProbeColumns(hashJoin, proc, outputLimit)
	if err != nil {
		return err
	}
	var localAreas [8]outputArea
	areas := ctr.outputAreas(localAreas[:0], ctr.checkBuildArea || ctr.checkProbeArea)
	// Byte-limited output may suspend before consuming all generated values.
	batchPairs := ctr.batchPairs && ctr.outputTarget == 0 && len(areas) == 0
	var pairFilter vector.FunctionParameterWrapper[bool]
	var next, count int
	matches := func(row, idx1, idx2 int64) (bool, error) {
		if !batchPairs {
			return ctr.evalNonEqCondition(row, proc, idx1, idx2)
		}
		if next == count {
			if err := ctr.gatherPairs(row, idx1, idx2, outputLimit-resRowCnt, proc.Mp()); err != nil {
				return false, err
			}
			count = ctr.joinBats[0].RowCount()
			vec, err := ctr.nonEqCondExec.Eval(proc, ctr.joinBats, nil)
			if err != nil {
				return false, err
			}
			pairFilter = vector.GenerateFunctionFixedTypeParameter[bool](vec)
			next = 0
		}
		keep, null := pairFilter.GetValue(uint64(next))
		next++
		return keep && !null, nil
	}
	full := false
	emit := func(row outputRow) error {
		if len(areas) > 0 && !areas.reserve(hashJoin.ResultCols, row, outputRow{}, resRowCnt > 0) {
			// Predicate and bitmap work for this row is complete. Emit it first on the next Call.
			ctr.pendingOutput = row
			full = true
			return nil
		}

		resRowCnt++
		return ctr.appendOutputRow(hashJoin, proc, row)
	}
	if ctr.pendingOutput.left != nil {
		row := ctr.pendingOutput
		ctr.pendingOutput = outputRow{}
		if err := emit(row); err != nil {
			return err
		}
	}
	for !full && resRowCnt < outputLimit && !ctr.outputFull() {
		switch ctr.probeState {
		case psNextBatch:
			if ctr.lastIdx < leftRowCnt {
				remaining := leftRowCnt - ctr.lastIdx
				if batchPairs && remaining > hashmap.UnitLimit {
					err = ctr.findPairLookups(min(remaining, colexec.DefaultBatchSize))
				} else {
					ctr.vs, ctr.zvs, err = ctr.itr.Find(ctr.lastIdx, min(remaining, hashmap.UnitLimit), ctr.eqCondVecs)
				}
				if err != nil {
					return err
				}
				if probeColumnsCopied {
					if err := ctr.copyUniqueLeftBuildColumns(hashJoin, proc); err != nil {
						return err
					}
					ctr.lastIdx += len(ctr.vs)
					resRowCnt += len(ctr.vs)
					continue
				}
				ctr.vsIdx = 0
				ctr.probeState = psBatchRow
			} else {
				ctr.resBat.AddRowCount(resRowCnt)
				result.Batch = ctr.resBat
				ctr.lastIdx = 0
				ctr.leftBat = nil
				ctr.probeState = psNextBatch
				return nil
			}

		case psBatchRow:
			z, v := ctr.zvs[ctr.vsIdx], ctr.vs[ctr.vsIdx]
			row := int64(ctr.lastIdx)
			idx := int64(v) - 1

			ctr.lastIdx++
			ctr.vsIdx++

			if ctr.probeMark {
				markValue := z != 0 && v != 0
				markNull := !markValue && (z == 0 || ctr.buildHasNullKey)
				if err = emit(outputRow{left: ctr.leftBat, leftRow: row, markValue: markValue, markNull: markNull}); err != nil {
					return err
				}

				if ctr.vsIdx < len(ctr.vs) {
					ctr.probeState = psBatchRow
				} else {
					ctr.probeState = psNextBatch
				}
				continue
			}

			// A probe-only condition is identical for every match. Wait for
			// a real hit before evaluating any statement-wide parameter casts.
			if batchFilter && z != 0 && v != 0 {
				if probeFilter == nil {
					vec, err := ctr.nonEqCondExec.Eval(proc, []*batch.Batch{ctr.leftBat}, nil)
					if err != nil {
						return err
					}
					probeFilter = vector.GenerateFunctionFixedTypeParameter[bool](vec)
				}
				if keep, null := probeFilter.GetValue(uint64(row)); null || !keep {
					v = 0
				}
			}
			if z == 0 || v == 0 {
				if ctr.probeEmitUnmatched {
					if err = emit(outputRow{left: ctr.leftBat, leftRow: row}); err != nil {
						return err
					}
				}

				if ctr.vsIdx >= len(ctr.vs) {
					ctr.probeState = psNextBatch
				}

				continue
			}

			if ctr.probeLeftAnti && !residual && hashJoin.DuplicateWarningName != "" && proc.Base != nil && proc.GetStmtProfile().GetStatementIgnore() {
				colexec.RecordOrderedDuplicateWarningForBatch(proc.GetWarningDiagnosticBatch(), ctr.leftBat, int(row), hashJoin.WarningOrdinal, hashJoin.EqConds[0], hashJoin.DuplicateWarningName, hashJoin.DuplicateWarningTypes, ctr.eqCondVecs...)
			}
			if ctr.probeHashOnPK {
				idx1, idx2 := ctr.locateBuildRow(idx)
				if !residual {
					if ctr.probeRightSemiAnti {
						err = emit(outputRow{left: ctr.leftBat, leftRow: row, right: ctr.retainedOutputBatch(idx1), rightRow: idx2})
						if err != nil {
							return err
						}
					}

					if ctr.probeRightJoin {
						if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(idx)) {
							return moerr.NewErrSubqueryNo1Row(proc.Ctx)
						}

						ctr.rightRowsMatched.Add(uint64(idx))
					}
				} else {
					ok, err := matches(row, idx1, idx2)
					if err != nil {
						return err
					}

					if ok {
						if ctr.probeRightSemiAnti {
							err = emit(outputRow{left: ctr.leftBat, leftRow: row, right: ctr.retainedOutputBatch(idx1), rightRow: idx2})
							if err != nil {
								return err
							}
						}

						if ctr.probeRightJoin {
							if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(idx)) {
								return moerr.NewErrSubqueryNo1Row(proc.Ctx)
							}

							ctr.rightRowsMatched.Add(uint64(idx))
						}
					} else if ctr.probeEmitUnmatched {
						err = emit(outputRow{left: ctr.leftBat, leftRow: row})
						if err != nil {
							return err
						}
					}
				}
			} else {
				ctr.sels = ctr.mp.GetSels(uint64(idx))
				ctr.leftRowMatched = false

				if checkGroup && len(ctr.sels) > 1 {
					if ctr.probeLeftSingle {
						match, err := ctr.singleMatch(hashJoin, proc, row, distinctKey)
						if err != nil {
							return err
						}
						ctr.sels = nil
						if err = emit(match); err != nil {
							return err
						}
					} else if ctr.duplicateProbeRow(v, int(row)) {
						ctr.sels = nil
					}
				} else if !residual {
					if ctr.probeLeftSingle {
						if len(ctr.sels) > 1 {
							return moerr.NewErrSubqueryNo1Row(proc.Ctx)
						}
					} else if ctr.probeLeftSemi {
						if err = emit(outputRow{left: ctr.leftBat, leftRow: row}); err != nil {
							return err
						}

						ctr.sels = nil
					} else if ctr.probeLeftAnti {
						ctr.sels = nil
					}
				}
			}

			if len(ctr.sels) > 0 {
				ctr.probeState = psSelsForOneRow
			} else if ctr.vsIdx < len(ctr.vs) {
				ctr.probeState = psBatchRow
			} else {
				ctr.probeState = psNextBatch
			}

		case psSelsForOneRow:
			row := int64(ctr.lastIdx - 1)
			processCount := min(len(ctr.sels), outputLimit-resRowCnt)
			if !residual && ctr.probeRightSemiAnti {
				var bytes int64
				if ctr.outputTarget > 0 {
					processCount, bytes = ctr.boundedMatchCount(hashJoin, row, processCount)
				}
				if len(areas) > 0 {
					processCount, full = ctr.fitGroupOutput(hashJoin, areas, row, processCount, resRowCnt)
					if full && ctr.outputTarget > 0 {
						_, bytes = ctr.boundedMatchCount(hashJoin, row, processCount)
					}
				}
				ctr.outputBytes += bytes
			}
			sels := ctr.sels[:processCount]
			if !residual {
				ctr.sels = ctr.sels[processCount:]
				if ctr.probeRightJoin {
					for _, sel := range sels {
						if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(sel)) {
							return moerr.NewErrSubqueryNo1Row(proc.Ctx)
						}

						ctr.rightRowsMatched.Add(uint64(sel))
					}
				}

				if ctr.probeRightSemiAnti {
					for j, rp := range hashJoin.ResultCols {
						if rp.Rel == 0 {
							err = ctr.resBat.Vecs[j].UnionMulti(ctr.leftBat.Vecs[rp.Pos], row, processCount, proc.Mp())
							if err != nil {
								return err
							}
						} else if len(sels) >= minBuildGather {
							if err = ctr.appendBuildColumn(ctr.resBat.Vecs[j], rp.Pos, sels, proc.Mp()); err != nil {
								return err
							}
						} else {
							for _, sel := range sels {
								idx1, idx2 := ctr.locateBuildRow(int64(sel))
								if err = ctr.resBat.Vecs[j].UnionOne(ctr.rightBats[idx1].Vecs[rp.Pos], idx2, proc.Mp()); err != nil {
									return err
								}
							}
						}
					}
				}

				resRowCnt += processCount
			} else {
				for _, sel := range sels {
					ctr.sels = ctr.sels[1:]
					idx1, idx2 := ctr.locateBuildRow(int64(sel))
					ok, err := matches(row, idx1, idx2)
					if err != nil {
						return err
					}

					if ok {
						if ctr.probeRightJoin {
							if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(sel)) {
								return moerr.NewErrSubqueryNo1Row(proc.Ctx)
							}

							ctr.rightRowsMatched.Add(uint64(sel))
						}

						ctr.leftRowMatched = true

						if ctr.probeRightSemiAnti {
							if err = emit(outputRow{left: ctr.leftBat, leftRow: row, right: ctr.retainedOutputBatch(idx1), rightRow: idx2}); err != nil {
								return err
							}
						}

						if ctr.probeLeftSemi {
							ctr.sels = nil
							break
						}
						if full || ctr.outputFull() {
							break
						}
					}
				}

				if len(ctr.sels) == 0 &&
					!ctr.leftRowMatched && ctr.probeEmitUnmatched {
					if err = emit(outputRow{left: ctr.leftBat, leftRow: row}); err != nil {
						return err
					}
				}
			}

			if len(ctr.sels) > 0 {
				ctr.probeState = psSelsForOneRow
			} else if ctr.vsIdx < len(ctr.vs) {
				ctr.probeState = psBatchRow
			} else {
				ctr.probeState = psNextBatch
			}
		}
	}
	ctr.resBat.AddRowCount(resRowCnt)
	result.Batch = ctr.resBat
	return nil
}

// Complete the cardinality check before publishing a row. An enclosing LIMIT
// may stop the pipeline as soon as it receives that row.
func (ctr *container) singleMatch(join *HashJoin, proc *process.Process, row int64, key int) (outputRow, error) {
	match := outputRow{left: ctr.leftBat, leftRow: row}
	var firstKey keycodec.GroupValue
	for i, sel := range ctr.sels {
		if i%hashmap.UnitLimit == 0 {
			if err, canceled := vm.CancelCheck(proc); canceled {
				return outputRow{}, err
			}
		}
		batchIndex, buildRow := ctr.locateBuildRow(int64(sel))
		if join.NonEqCond != nil {
			ok, err := ctr.evalNonEqCondition(row, proc, batchIndex, buildRow)
			if err != nil {
				return outputRow{}, err
			}
			if !ok {
				continue
			}
		}
		build := ctr.rightBats[batchIndex]
		if match.right == nil {
			match.right, match.rightRow = build, buildRow
			if key >= 0 {
				firstKey = keycodec.ReadGroupValue(build.Vecs[key], int(buildRow))
			}
		} else if key < 0 || !firstKey.Equal(build.Vecs[key], int(buildRow)) {
			return outputRow{}, moerr.NewErrSubqueryNo1Row(proc.Ctx)
		}
	}
	return match, nil
}

func (ctr *container) emptyProbe(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult) error {
	if ctr.outputTarget == 0 {

		rowCnt := ctr.leftBat.RowCount()
		for i, rp := range hashJoin.ResultCols {
			if rp.Rel == 0 {
				err := ctr.resBat.Vecs[i].UnionBatch(ctr.leftBat.Vecs[rp.Pos], 0, rowCnt, nil, proc.Mp())
				if err != nil {
					return err
				}
			} else if hashJoin.IsMark() {
				if rp.Rel != -1 {
					return moerr.NewInternalErrorNoCtxf("hash mark join has unexpected result relation %d", rp.Rel)
				}
				if err := ctr.appendMarkForEmptyBuildBucket(ctr.resBat.Vecs[i], proc, rowCnt); err != nil {
					return err
				}
			} else {
				if err := vector.SetConstNull(ctr.resBat.Vecs[i], rowCnt, proc.Mp()); err != nil {
					return err
				}
			}
		}
		ctr.resBat.AddRowCount(rowCnt)
		result.Batch = ctr.resBat
		ctr.lastIdx = 0
		ctr.leftBat = nil
		return nil

	}
	rows := 0
	for ctr.lastIdx < ctr.leftBat.RowCount() {
		row := int64(ctr.lastIdx)
		for i, rp := range hashJoin.ResultCols {
			if rp.Rel == 0 {
				if ctr.outputTarget > 0 {
					bytes, err := preExtendJoinValue(ctr.resBat.Vecs[i], ctr.leftBat.Vecs[rp.Pos], row, proc)
					if err != nil {
						return err
					}
					ctr.outputBytes += bytes
				}
				if err := ctr.resBat.Vecs[i].UnionOne(ctr.leftBat.Vecs[rp.Pos], row, proc.Mp()); err != nil {
					return err
				}
			} else if ctr.outputTarget > 0 {
				ctr.outputBytes += int64(hashJoin.RightTypes[rp.Pos].TypeSize())
			}
		}
		ctr.lastIdx++
		rows++
		if rows >= colexec.DefaultBatchSize || ctr.outputFull() {
			break
		}
	}
	for i, rp := range hashJoin.ResultCols {
		if rp.Rel != 0 {
			if err := vector.SetConstNull(ctr.resBat.Vecs[i], rows, proc.Mp()); err != nil {
				return err
			}
		}
	}

	ctr.resBat.AddRowCount(rows)
	result.Batch = ctr.resBat
	if ctr.lastIdx == ctr.leftBat.RowCount() {
		ctr.lastIdx = 0
		ctr.leftBat = nil
	}

	return nil
}

// appendMarkForEmptyBuildBucket evaluates a MARK join when the current spill
// bucket has no build rows. A local empty bucket does not imply a globally
// empty build side: global build emptiness and global build NULLs still decide
// the SQL three-valued result.
func (ctr *container) appendMarkForEmptyBuildBucket(marker *vector.Vector, proc *process.Process, rowCnt int) error {
	if ctr.globalBuildRowCnt == 0 {
		return vector.SetConstFixed(marker, false, rowCnt, proc.Mp())
	}
	if ctr.buildHasNullKey {
		return vector.SetConstNull(marker, rowCnt, proc.Mp())
	}

	if err := ctr.evalJoinCondition(ctr.leftBat, proc); err != nil {
		return err
	}
	if err := vector.AppendMultiFixed(marker, false, false, rowCnt, proc.Mp()); err != nil {
		return err
	}
	for _, vec := range ctr.eqCondVecs {
		if vec.IsConstNull() {
			if err := marker.PreExtendNulls(rowCnt, proc.Mp()); err != nil {
				return err
			}
			marker.GetNulls().AddRange(0, uint64(rowCnt))
			return nil
		}
		if !vec.GetNulls().Any() {
			continue
		}
		if err := marker.PreExtendNulls(rowCnt, proc.Mp()); err != nil {
			return err
		}
		nulls.Or(marker.GetNulls(), vec.GetNulls(), marker.GetNulls())
	}
	return nil
}

func (ctr *container) syncBitmap(hashJoin *HashJoin, proc *process.Process) error {
	ctr.bitmapSynced = true

	if ctr.rightRowsMatched == nil {
		return nil
	}

	if hashJoin.NumCPU > 1 {
		if !hashJoin.IsMerger {
			if hashJoin.Mailbox.Send(ctr.rightRowsMatched) {
				ctr.rightRowsMatched = nil
			}
			return nil
		} else {
			matchedCnt := ctr.rightRowsMatched.Count()

			for cnt := 1; cnt < int(hashJoin.NumCPU); cnt++ {
				v, received := hashJoin.Mailbox.Receive(proc.Ctx)
				if !received || v == nil {
					// A worker was torn down before syncing (its Reset sends
					// nil) or the context was canceled. Sealing transfers all
					// already-published values to cleanup and makes late
					// publishers retain their own value. Bail out without initializing the
					// iterator — Call routes to End and nothing is finalized.
					hashJoin.Mailbox.SealAndDrain(proc.Mp())
					return nil
				}
				matchedCnt += v.Count()
				ctr.rightRowsMatched.Or(v)
				colexec.FreeAccountedBitmap(v, proc.Mp())
			}

			if ctr.probeSingle && matchedCnt > ctr.rightRowsMatched.Count() {
				return moerr.NewErrSubqueryNo1Row(proc.Ctx)
			}

			hashJoin.Mailbox.SealAndDrain(proc.Mp())
		}
	}

	if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil && hashJoin.IsRightAnti() && hashJoin.DuplicateWarningName != "" && proc.Base != nil && proc.GetStmtProfile().GetStatementIgnore() {
		var keys []*plan.Expr
		if len(hashJoin.EqConds) > 1 {
			keys = hashJoin.EqConds[1]
		}
		itr := ctr.rightRowsMatched.Iterator()
		for itr.HasNext() {
			idx, offset := ctr.locateBuildRow(int64(itr.Next()))
			var rejected *batch.Batch
			if idx >= 0 && idx < int64(len(ctr.rightBats)) {
				rejected = ctr.rightBats[idx]
			}
			colexec.RecordOrderedDuplicateWarningForBatch(warnings, rejected, int(offset), hashJoin.WarningOrdinal, keys, hashJoin.DuplicateWarningName, hashJoin.DuplicateWarningTypes)
		}
	}
	if !hashJoin.IsSemi() {
		ctr.rightRowsMatched.Negate()
	}

	ctr.rightMatchedIter = ctr.rightRowsMatched.Iterator()

	return nil
}

func (ctr *container) finalize(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult) error {
	if err := hashJoin.resetResultBat(); err != nil {
		return err
	}
	rowCnt := 0

	hashJoin.prepareBuildOutputAreaCheck()
	var localAreas [8]outputArea
	areas := ctr.outputAreas(localAreas[:0], ctr.checkBuildArea)
	for ; rowCnt < ctr.maxOutputRows() && !ctr.outputFull() && ctr.rightMatchedIter.HasNext(); rowCnt++ {
		ordinal := ctr.rightMatchedIter.PeekNext()
		idx1, idx2 := ctr.locateBuildRow(int64(ordinal))
		if len(areas) > 0 && !areas.reserve(hashJoin.ResultCols, outputRow{right: ctr.retainedOutputBatch(idx1), rightRow: idx2}, outputRow{}, rowCnt > 0) {
			break
		}
		ctr.rightMatchedIter.Next()
		if ctr.outputTarget > 0 {
			for _, rp := range hashJoin.ResultCols {
				if rp.Rel == 0 {
					ctr.outputBytes += int64(hashJoin.LeftTypes[rp.Pos].TypeSize())
				} else {
					ctr.outputBytes += ctr.rightBats[idx1].Vecs[rp.Pos].WindowSize(int(idx2), int(idx2)+1)
				}
			}
		}

		for i, rp := range hashJoin.ResultCols {
			if rp.Rel == 1 {
				err := ctr.resBat.Vecs[i].UnionOne(ctr.rightBats[idx1].Vecs[rp.Pos], int64(idx2), proc.Mp())
				if err != nil {
					return err
				}
			}
		}
	}

	if rowCnt == 0 {
		result.Batch = nil
		return nil
	}

	for i, rp := range hashJoin.ResultCols {
		if rp.Rel == 0 {
			err := vector.AppendMultiFixed(ctr.resBat.Vecs[i], 0, true, rowCnt, proc.Mp())
			if err != nil {
				return err
			}
		}
	}

	ctr.resBat.AddRowCount(rowCnt)
	result.Batch = ctr.resBat

	return nil
}

func (ctr *container) locateBuildRow(ordinal int64) (int64, int64) {
	if ctr.mp.HasBatchRowEnds() {
		return ctr.mp.LocateBatchRow(ordinal)
	}
	return ordinal / colexec.DefaultBatchSize, ordinal % colexec.DefaultBatchSize
}

// Find reuses its result slices and is limited to hashmap.UnitLimit rows.
// Collect a vector of lookups so that limit does not become the SQL function
// batch size. Only the lookup results are copied, never the input columns.
func (ctr *container) findPairLookups(n int) error {
	if ctr.lookups == nil {
		ctr.lookups = new(pairLookups)
	}
	ctr.vs, ctr.zvs = ctr.lookups.values[:n], ctr.lookups.valid[:n]
	for start := 0; start < n; start += hashmap.UnitLimit {
		v, z, err := ctr.itr.Find(ctr.lastIdx+start, min(n-start, hashmap.UnitLimit), ctr.eqCondVecs)
		if err != nil {
			return err
		}
		copy(ctr.vs[start:], v)
		copy(ctr.zvs[start:], z)
	}
	return nil
}

// Gather only referenced columns in the same order as probe. The current
// match has already been popped from sels. Misses reserve output capacity
// for NULL extension without consuming a generator value.
func (ctr *container) gatherPairs(row, block, offset int64, capacity int, mp *mpool.MPool) error {
	for side, cols := range ctr.pairCols {
		for _, col := range cols {
			ctr.joinBats[side].Vecs[col].ResetWithSameType()
		}
	}
	// Limit copied string payload across both sides. Always admit the first
	// pair so a single large value makes progress. A rejected pair has not
	// advanced the probe cursor and will start the next batch.
	remaining := min(int64(8*mpool.MB), mpool.MaxAllocationSize())
	n := 0
	add := func(block, offset int64) error {
		pair := outputRow{left: ctr.leftBat, leftRow: row, right: ctr.retainedOutputBatch(block), rightRow: offset}
		for side, cols := range ctr.pairCols {
			src, pos := pair.source(int32(side))
			for _, col := range cols {
				v := src.Vecs[col]
				if v.GetType().IsVarlen() {
					remaining -= vector.VarlenaPayloadSize(v, int(pos))
				}
			}
		}
		if remaining < 0 && n > 0 {
			capacity = n
			return nil
		}
		for side, cols := range ctr.pairCols {
			src, pos := pair.source(int32(side))
			for _, col := range cols {
				if err := ctr.joinBats[side].Vecs[col].UnionOne(src.Vecs[col], pos, mp); err != nil {
					return err
				}
			}
		}
		n++
		return nil
	}
	if err := add(block, offset); err != nil {
		return err
	}
	sels := ctr.sels
	for i := ctr.vsIdx; n < capacity; i++ {
		for _, sel := range sels {
			if n == capacity {
				break
			}
			if err := add(ctr.locateBuildRow(int64(sel))); err != nil {
				return err
			}
		}
		if n == capacity || i == len(ctr.vs) {
			break
		}
		row++
		if ctr.zvs[i] == 0 || ctr.vs[i] == 0 {
			capacity--
			sels = nil
		} else if ctr.probeHashOnPK {
			if err := add(ctr.locateBuildRow(int64(ctr.vs[i] - 1))); err != nil {
				return err
			}
		} else {
			sels = ctr.mp.GetSels(ctr.vs[i] - 1)
			// singleMatch owns the whole group. A later conversion
			// must not run ahead of its cardinality check.
			if ctr.probeLeftSingle && len(sels) > 1 {
				break
			}
		}
	}
	ctr.joinBats[0].SetRowCount(n)
	ctr.joinBats[1].SetRowCount(n)
	return nil
}

func (ctr *container) evalNonEqCondition(row int64, proc *process.Process, idx1, idx2 int64) (bool, error) {
	if ctr.batchPairs {
		// A one-pair check must also reset the flat vectors' NULL masks.
		// Constant setters assume the vectors have always been constants.
		if err := ctr.gatherPairs(row, idx1, idx2, 1, proc.Mp()); err != nil {
			return false, err
		}
	} else {
		if err := colexec.SetJoinBatchValues(ctr.joinBats[0], ctr.leftBat, row, 1, ctr.cfs1); err != nil {
			return false, err
		}
		if err := colexec.SetJoinBatchValues(ctr.joinBats[1], ctr.rightBats[idx1], idx2, 1, ctr.cfs2); err != nil {
			return false, err
		}
	}

	vec, err := ctr.nonEqCondExec.Eval(proc, ctr.joinBats, nil)
	if err != nil {
		return false, err
	}

	return !vec.IsConstNull() &&
		!vec.GetNulls().Contains(0) &&
		vector.MustFixedColWithTypeCheck[bool](vec)[0], nil
}

func (ctr *container) evalJoinCondition(bat *batch.Batch, proc *process.Process) error {
	bats := []*batch.Batch{bat}
	for i := range ctr.eqCondExecs {
		vec, err := ctr.eqCondExecs[i].Eval(proc, bats, nil)
		if err != nil {
			return err
		}
		ctr.eqCondVecs[i] = vec
	}
	return nil
}

func (hashJoin *HashJoin) resetResultBat() error {
	ctr := &hashJoin.ctr
	ctr.outputBytes = 0
	if ctr.resBat != nil {
		ctr.resBat.CleanOnlyData()
		for i := range ctr.resBat.Vecs {
			ctr.resBat.Vecs[i].SetClass(vector.FLAT)
			ctr.resBat.Vecs[i].SetLength(0)
		}
	} else {
		ctr.resBat = batch.NewOffHeapWithSize(len(hashJoin.ResultCols))
		ctr.outputRowLimit = colexec.DefaultBatchSize

		for i, rp := range hashJoin.ResultCols {
			switch rp.Rel {
			case 0:
				ctr.resBat.Vecs[i] = vector.NewOffHeapVecWithType(hashJoin.LeftTypes[rp.Pos])
			case 1:
				ctr.resBat.Vecs[i] = vector.NewOffHeapVecWithType(hashJoin.RightTypes[rp.Pos])
			case -1:
				ctr.resBat.Vecs[i] = vector.NewOffHeapVecWithType(types.T_bool.ToType())
			}
			if width := ctr.resBat.Vecs[i].GetType().TypeSize(); width > 0 {
				ctr.outputRowLimit = max(1, min(ctr.outputRowLimit, int(mpool.MaxAllocationSize()/int64(width))))
			}
		}
		if err := ctr.resBat.SetAllocationAccount(hashJoin.resultAllocation); err != nil {
			ctr.resBat.Clean(nil)
			ctr.resBat = nil
			return err
		}
	}
	return nil
}
