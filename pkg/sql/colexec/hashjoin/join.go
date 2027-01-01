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
	"math/bits"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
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
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	opName                       = "hash_join"
	asofLinearOnlyGroupSizeLimit = 4
)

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
	case plan.Node_ASOF:
		buf.WriteString(": asof join ")
	case plan.Node_ASOF_LEFT:
		buf.WriteString(": asof left join ")
	}
}

func (hashJoin *HashJoin) OpType() vm.OpType {
	return vm.HashJoin
}

func (hashJoin *HashJoin) Prepare(proc *process.Process) (err error) {
	if hashJoin.ExistenceOnly && !hashJoin.IsMark() {
		return moerr.NewInternalError(proc.Ctx, "existence mode requires MARK join")
	}
	hashJoin.ctr.asofResidualEquality = hashJoin.IsAsof() &&
		colexec.HasMixedJSONNumericEquality(hashJoin.NonEqCond)
	if hashJoin.AsofBuildLeft && hashJoin.ctr.asofResidualEquality {
		return moerr.NewInternalError(proc.Ctx, "ASOF mixed JSON/numeric equality requires build-right")
	}
	if hashJoin.IsAsof() {
		if hashJoin.NonEqCond == nil || len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) == 0 ||
			len(hashJoin.EqConds[0]) != len(hashJoin.EqConds[1]) || hashJoin.HashOnPK ||
			hashJoin.AsofRightCol < 0 || int(hashJoin.AsofRightCol) >= len(hashJoin.RightTypes) ||
			!isAsofTemporalType(hashJoin.RightTypes[hashJoin.AsofRightCol].Oid) {
			return moerr.NewInternalError(proc.Ctx, "invalid ASOF join physical contract")
		}
		leftCol, rightCol, strict := asofTemporalMetadata(hashJoin.NonEqCond)
		if leftCol < 0 || leftCol >= len(hashJoin.LeftTypes) ||
			rightCol != int(hashJoin.AsofRightCol) ||
			hashJoin.LeftTypes[leftCol].Oid != hashJoin.RightTypes[hashJoin.AsofRightCol].Oid {
			return moerr.NewInternalError(proc.Ctx, "invalid ASOF temporal predicate metadata")
		}
		hashJoin.ctr.asofLeftCol = leftCol
		hashJoin.ctr.asofStrict = strict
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
	hashJoin.siblingLookup = lookupProbeState{eligible: strictIntLookup(hashJoin)}
	hashJoin.initPayloadProbe()
	if hashJoin.AsofBuildLeft && hashJoin.recursiveProbe {
		return moerr.NewInternalError(proc.Ctx,
			"ASOF build-left does not support a recursive probe")
	}

	if hashJoin.OpAnalyzer == nil {
		hashJoin.OpAnalyzer = process.NewAnalyzer(hashJoin.GetIdx(), hashJoin.IsFirst, hashJoin.IsLast, opName)
	} else {
		hashJoin.OpAnalyzer.Reset()
	}

	ctr := &hashJoin.ctr
	ctr.setSpillThreshold(hashJoin.SpillThreshold)

	if hashJoin.NonEqCond != nil && len(ctr.joinBats) == 0 {
		ctr.joinBats = make([]*batch.Batch, 2)
	}

	if len(ctr.eqCondVecs) == 0 {
		probeConditions := hashJoin.EqConds[0]
		if hashJoin.AsofBuildLeft {
			// The physical probe is the logical right input in this mode.
			probeConditions = hashJoin.EqConds[1]
		}
		eqCondExecs, eqActivation, err := hashbuild.NewJoinProbeExpressionExecutors(
			proc,
			probeConditions,
			hashJoin.allocationAccount,
			hashJoin.JoinDiagnostic,
		)
		if err != nil {
			return err
		}

		var nonEqCondExec colexec.ExpressionExecutor
		activation := eqActivation
		if hashJoin.NonEqCond != nil {
			var nonEqExecs []colexec.ExpressionExecutor
			var nonEqActivation []colexec.ExpressionExecutor
			nonEqExecs, nonEqActivation, err = hashbuild.NewJoinProbeExpressionExecutors(
				proc,
				[]*plan.Expr{hashJoin.NonEqCond},
				hashJoin.allocationAccount,
				hashJoin.JoinDiagnostic,
			)
			if err != nil {
				for _, exec := range eqCondExecs {
					exec.Free()
				}
				return err
			}
			nonEqCondExec = nonEqExecs[0]
			activation = append(activation, nonEqActivation...)
		}

		ctr.eqCondVecs = make([]*vector.Vector, len(hashJoin.EqConds[0]))
		ctr.eqCondExecs = eqCondExecs
		ctr.nonEqCondExec = nonEqCondExec
		ctr.joinDiagnosticActivation = activation
	}

	return err
}

// dropRowsUnderNullList empties the result of a left ANTI join for x NOT IN
// (list) when the list has a NULL key: the predicate is then never TRUE. The
// probe has run exactly as for the plain join (key evaluation, diagnostics,
// errors, spilled buckets); only its rows are dropped. An empty batch is not
// the end of the join. A NULL that only stands in for a deferred diagnostic
// is no NULL key: the diagnostic fails the statement before any probe row.
func (hashJoin *HashJoin) dropRowsUnderNullList(result *vm.CallResult) {
	ctr := &hashJoin.ctr
	if !ctr.naLeftList || !ctr.buildHasNullKey || result.Batch == nil || result.Batch.IsEmpty() ||
		hashJoin.JoinDiagnostic.HasDeferredError() {
		return
	}
	result.Batch.CleanOnlyData()
}

func (hashJoin *HashJoin) activateJoinDiagnostic(proc *process.Process) error {
	ctr := &hashJoin.ctr
	if ctr.joinDiagnosticActivated {
		return nil
	}
	// These are the actual constant children of the probe and residual trees.
	// Evaluate them with one logical row before hash-match pruning, then use
	// their folded results if the ordinary residual expression later runs.
	for _, executor := range ctr.joinDiagnosticActivation {
		if _, err := executor.Eval(proc, nil, nil); err != nil {
			return err
		}
	}
	if err := hashJoin.JoinDiagnostic.Activate(proc); err != nil {
		return err
	}
	ctr.joinDiagnosticActivated = true
	return nil
}

func isAsofTemporalType(typeID types.T) bool {
	switch typeID {
	case types.T_date, types.T_datetime, types.T_timestamp, types.T_time:
		return true
	default:
		return false
	}
}

func (hashJoin *HashJoin) validateMarkJoin(proc *process.Process) error {
	if hashJoin.NonEqCond != nil {
		return moerr.NewInternalError(proc.Ctx, "hash MARK join does not support residual conditions")
	}
	if len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) == 0 || len(hashJoin.EqConds[0]) != len(hashJoin.EqConds[1]) {
		return moerr.NewInternalError(proc.Ctx, "hash MARK join requires matching non-empty probe and build keys")
	}
	if hashJoin.ExistenceOnly {
		if hashJoin.IsRightJoin || hashJoin.IsShuffle || hashJoin.HashOnPK || len(hashJoin.EqConds[0]) < 2 {
			return moerr.NewInternalError(proc.Ctx, "existence MARK requires composite left broadcast membership")
		}
		for i, left := range hashJoin.EqConds[0] {
			right := hashJoin.EqConds[1][i]
			if left.GetCol() == nil || right.GetCol() == nil || !types.T(left.Typ.Id).IsInteger() ||
				left.Typ.Id != right.Typ.Id || left.Typ.Width != right.Typ.Width || left.Typ.Scale != right.Typ.Scale {
				return moerr.NewInternalError(proc.Ctx, "existence MARK requires matching integer column keys")
			}
		}
	}
	if len(hashJoin.EqConds[0]) > 1 && !hashJoin.ExistenceOnly {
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
	if hashJoin.AsofBuildLeft {
		return hashJoin.callAsofBuildLeft(proc)
	}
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

			if ctr.mp == nil && ctr.spillEngine == nil && hashJoin.EmptyBuildSkipsProbe() && !hashJoin.recursiveProbe {
				hashJoin.decideProbe(true)
				ctr.state = End
				continue
			}
			if ctr.naLeftOuter && hashJoin.Facts != nil && !ctr.naFactsDone {
				if ctr.globalBuildRowCnt > 0 {
					hashJoin.Facts.SawRow()
				}
				hashJoin.Facts.Done()
				ctr.naFactsDone = true
			}
			hashJoin.decideProbe(false)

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
				if input.Status == vm.ExecYield {
					return input, nil
				}
				bat := input.Batch

				if bat == nil {
					if ctr.naRightOuter && hashJoin.Facts != nil && !ctr.naFactsDone {
						hashJoin.Facts.Done()
						ctr.naFactsDone = true
					}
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

				if bat.IsListHasRowMark() {
					ctr.naProbeRows = ctr.naProbeRows || ctr.naRightOuter
					continue
				}
				if bat.IsEmpty() {
					continue
				}
				if ctr.naRightOuter && !ctr.naProbeRows {
					ctr.naProbeRows = true
					hashJoin.Facts.SawRow()
				}
				if hashJoin.JoinDiagnostic != nil && ctr.globalBuildRowCnt > 0 {
					if err = hashJoin.activateJoinDiagnostic(proc); err != nil {
						return result, err
					}
				}

				if ctr.mp == nil && !ctr.probeEmitUnmatched && !ctr.probeMark {
					continue
				}

				ctr.leftBat = bat
				ctr.lastIdx = 0
				if !ctr.skipProbe {
					hashJoin.prepareBuildOutputAreaCheck()
				}
				// A unique build key selects the probe row at most once.
				// Without a residual, fan-out uses UnionMulti to copy a flat
				// probe payload once per group in each result batch.
				probePayloadCopiedOnce := ctr.probeHashOnPK || hashJoin.NonEqCond == nil
				ctr.checkProbeArea = !hashJoin.IsShuffle && !ctr.skipProbe &&
					!ctr.checkBuildArea && needsOutputAreaCheck(hashJoin.ResultCols, bat, 0, probePayloadCopiedOnce)
			}

			if ctr.skipProbe {
				forward := true
				for _, rp := range hashJoin.ResultCols {
					if rp.Rel != 0 || ctr.leftBat.Vecs[rp.Pos].IsDict() {
						forward = false
						break
					}
				}
				if forward {
					// Direct probe columns can be forwarded for the usual
					// until-next-Call lifetime. Dictionary vectors retain the copy
					// fallback because whole-column reads may flatten them in place.
					input := ctr.leftBat
					result.Batch = batch.NewWithSize(len(hashJoin.ResultCols))
					for i, rp := range hashJoin.ResultCols {
						result.Batch.Vecs[i] = input.Vecs[rp.Pos]
					}
					if input.HasSelection() {
						result.Batch.SetSelection(input.Selection())
					} else {
						result.Batch.SetRowCount(input.RowCount())
					}
					ctr.leftBat = nil
					return result, nil
				}
			}

			if err = hashJoin.resetResultBat(proc); err != nil {
				return result, err
			}
			for i, rp := range hashJoin.ResultCols {
				if rp.Rel == 0 {
					ctr.resBat.Vecs[i].SetSorted(ctr.leftBat.Vecs[rp.Pos].GetSorted())
				}
			}

			if hashJoin.canEmitMatchCountOnly() {
				err = ctr.probeMatchCountOnly(hashJoin, proc, &result)
				if err != nil {
					return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
				}
				return result, nil
			}

			if ctr.skipProbe {
				rowCount := ctr.leftBat.RowCount()
				var srcVec *vector.Vector
				var targetVec *vector.Vector

				resMP, err := hashJoin.resultMP(proc)
				if err != nil {
					return result, err
				}
				for i, rp := range hashJoin.ResultCols {
					srcVec = ctr.leftBat.Vecs[rp.Pos]
					targetVec = ctr.resBat.Vecs[i]
					err = targetVec.UnionBatch(srcVec, 0, rowCount, nil, resMP)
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
			hashJoin.siblingLookup.inputRows = ctr.leftBat.RowCount() - startRow
			if hashJoin.siblingLookup.borrow != nil {
				hashJoin.siblingLookup.borrow.siblingLookup.payload.saved = 0
			}

			if ctr.mp == nil {
				err = ctr.emptyProbe(hashJoin, proc, &result)
			} else if ctr.exactKeySet != nil {
				err = ctr.probeExactKeySet(hashJoin, proc, ctr.exactKeySet, &result)
			} else {
				err = ctr.probe(hashJoin, proc, &result)
			}
			if err != nil {
				return result, hashbuild.TerminalBudgetError(proc.Ctx, err)
			}

			if hashJoin.IsRightSemi() || hashJoin.IsRightAnti() {
				if hashJoin.rightSemiProbeExhausted() {
					ctr.leftBat = nil
					ctr.sels = nil
					ctr.state = SyncBitmap
				}
				continue
			}

			if hashJoin.siblingLookup.payload != nil && result.Batch != nil {
				hashJoin.observePayload(result.Batch.RowCount(), startRow == 0 && ctr.leftBat == nil)
			}
			if ctr.lastIdx == startRow && ctr.leftBat != nil &&
				(result.Batch == nil || result.Batch.IsEmpty()) {
				return result, moerr.NewInternalErrorNoCtx("hash join hanging")
			}
			hashJoin.dropRowsUnderNullList(&result)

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
				if ctr.rightMatchedIter.HasNext() {
					hashJoin.prepareBuildOutputAreaCheck()
				}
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
			// The unmatched build rows have been emitted: the bitmap is no
			// longer needed, and keeping it until Reset would hold its memory
			// while a parent in the same pipeline builds its own hash table.
			ctr.rightMatchedIter = nil
			ctr.freeRightRowsMatched(proc)
			// A local shuffle probe has consumed the last result, including
			// unmatched build rows. Do not pin the build through a blocking
			// parent (partition, sort or aggregation) until pipeline Reset.
			if hashJoin.IsShuffle && hashJoin.NumCPU <= 1 && ctr.spillEngine == nil && !hashJoin.IsAsof() && ctr.mp != nil {
				ctr.cleanHashMap()
			}
			result.Batch = nil
			result.Status = vm.ExecStop
			return result, nil
		}
	}
}

// canEmitMatchCountOnly checks the explicit planner/executor contract and the
// currently loaded hashmap. Spilled joins install one in-memory hashmap per
// ready bucket; empty spilled buckets never enter this path.
func (hashJoin *HashJoin) canEmitMatchCountOnly() bool {
	return hashJoin.EmitCompressedRowCount && hashJoin.IsInner() &&
		hashJoin.NonEqCond == nil && len(hashJoin.ResultCols) == 0 &&
		hashJoin.ctr.mp != nil
}

// probeMatchCountOnly emits one zero-column batch for the complete probe
// batch.  In particular, duplicate build keys no longer force one operator
// call per DefaultBatchSize matches.  A zero-column batch is the existing
// row-count carrier used after projection pruning.
func (ctr *container) probeMatchCountOnly(
	hashJoin *HashJoin,
	proc *process.Process,
	result *vm.CallResult,
) error {
	if err := ctr.evalJoinCondition(ctr.leftBat, proc); err != nil {
		return err
	}
	if ctr.itr == nil {
		ctr.itr = ctr.mp.NewIterator()
	}

	matchCount := 0
	rowCount := ctr.leftBat.RowCount()
	maxInt := int(^uint(0) >> 1)
	for offset := 0; offset < rowCount; offset += hashmap.UnitLimit {
		count := min(rowCount-offset, hashmap.UnitLimit)
		values, zValues, err := ctr.itr.Find(offset, count, ctr.eqCondVecs)
		if err != nil {
			return err
		}
		for i, value := range values {
			if zValues[i] == 0 || value == 0 {
				continue
			}
			matches := 1
			if !ctr.probeHashOnPK {
				matches = len(ctr.mp.GetSels(value - 1))
			}
			if matches > maxInt-matchCount {
				return moerr.NewInternalErrorNoCtx("hash join match count overflows int")
			}
			matchCount += matches
		}
	}

	ctr.resBat.SetRowCount(matchCount)
	result.Batch = ctr.resBat
	ctr.leftBat = nil
	ctr.lastIdx = 0
	ctr.probeState = psNextBatch
	return nil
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
		return buildErr.AsError()
	}
	// Close the previous metadata generation before adopting a different
	// JoinMap. Reset normally makes this empty; keeping the transition local
	// also makes restart and spill/error reuse fail-safe.
	ctr.cleanAsofIndexes(proc)
	ctr.cleanAsofBuildLeftState(proc)
	ctr.mp = dep.JoinMap()
	ctr.exactKeySet = nil
	if ctr.mp != nil {
		if set, ok := ctr.mp.Membership().(*docfilter.CbitmapFilter); ok && hashJoin.probesExactKeyOnly() {
			ctr.exactKeySet = set
		}
	}
	ctr.naListHasRow = dep.ListHasRow()

	// Pre-compute per-query flags for the probe loop.
	ctr.probeEmitUnmatched = hashJoin.EmitUnmatchedProbe()
	ctr.probeRightSemiAnti = !hashJoin.IsRightSemi() && !hashJoin.IsAnti()
	ctr.probeTrackBuildMatches = hashJoin.EmitUnmatchedBuild()
	ctr.probeSingle = hashJoin.IsSingle()
	ctr.probeLeftSingle = hashJoin.IsLeftSingle()
	ctr.probeLeftUnique = leftUniqueJoin(hashJoin)
	ctr.probeLeftSemi = hashJoin.IsLeftSemi()
	ctr.probeLeftAnti = hashJoin.IsLeftAnti()
	ctr.probeMark = hashJoin.IsMark()
	ctr.probeResidualMarks = hashJoin.usesResidualMarks()
	ctr.buildHasNullKey = false
	ctr.globalBuildRowCnt = 0
	ctr.naLeftOuter = hashJoin.NullAwareOuter && hashJoin.IsLeftAnti()
	ctr.naLeftList = hashJoin.NullAwareList && hashJoin.IsLeftAnti()
	ctr.naRightOuter = hashJoin.NullAwareOuter && hashJoin.IsRightAnti()
	ctr.naRightList = hashJoin.NullAwareList && hashJoin.IsRightAnti()
	ctr.naProbeRows, ctr.naProbeNull = false, false
	ctr.naFactsDone = false

	if ctr.mp != nil {
		ctr.maxAllocSize = max(ctr.maxAllocSize, ctr.mp.Size())
		ctr.buildHasNullKey = ctr.mp.HasNullKey()
		ctr.globalBuildRowCnt = ctr.mp.GetRowCount()
		if ctr.naLeftOuter && hashJoin.Facts != nil && !ctr.naFactsDone {
			// Report before any probe row is read. A spilled
			// build reads its whole probe input below; reporting after that
			// deadlocked with a bucket that waits for this report while a
			// producer waits to hand it a batch.
			if ctr.globalBuildRowCnt > 0 {
				hashJoin.Facts.SawRow()
			}
			hashJoin.Facts.Done()
			ctr.naFactsDone = true
		}

		// Handle spilled build side
		if ctr.mp.IsSpilled() {
			payload, budget, takeErr := ctr.spillCleanup.TakeSpillBuildPayload(proc, ctr.mp)
			if takeErr != nil {
				return takeErr
			}
			if hashJoin.allocationAccount == nil {
				ctr.spillCleanup.CleanupPayload(payload)
				ctr.mp.Free()
				ctr.mp = nil
				return mpool.ErrAllocationAccountInvalid
			}
			buildKeyExprs, probeKeyExprs := hashJoin.EqConds[1], hashJoin.EqConds[0]
			needsProbeForEmptyBuild := hashJoin.EmitUnmatchedProbe() || hashJoin.IsMark()
			needsBuildForEmptyProbe := hashJoin.EmitUnmatchedBuild()
			if hashJoin.AsofBuildLeft {
				buildKeyExprs, probeKeyExprs = hashJoin.EqConds[0], hashJoin.EqConds[1]
				needsProbeForEmptyBuild = false
				needsBuildForEmptyProbe = hashJoin.JoinType == plan.Node_ASOF_LEFT
			}
			engine, engineErr := spillutil.NewSpillEngine(spillutil.SpillEngineConfig{
				BuildKeyExprs:           buildKeyExprs,
				ProbeKeyExprs:           probeKeyExprs,
				SpillThreshold:          ctr.spillThreshold,
				AdaptiveMemory:          ctr.autoSpill,
				NeedsProbeForEmptyBuild: needsProbeForEmptyBuild,
				NeedsBuildForEmptyProbe: needsBuildForEmptyProbe,
				HashOnPK:                hashJoin.HashOnPK,
				NeedAllocateSels:        !hashJoin.HashOnPK && !hashJoin.ProbesBuildKeyOnly(),
				NeedBatches:             hashJoin.NeedBuildBatches(),
				RecordNullKeyRows:       ctr.naRightOuter,
				Budget:                  budget,
			}, hashJoin.allocationAccount, mpool.AllocationOwnerHashBuild)
			if engineErr != nil {
				ctr.spillCleanup.CleanupPayload(payload)
				ctr.mp.Free()
				ctr.mp = nil
				ctr.cleanEqCondExecutors()
				return engineErr
			}
			engine.InitFromSpillPayload(&payload, hashJoin.CanPruneSpillMisses())
			ctr.spillEngine = engine
			if err := engine.ScatterProbeTable(proc,
				func() (*batch.Batch, error) {
					input, err := vm.ChildrenCall(hashJoin.GetChildren(0), proc, analyzer)
					if err == nil && ctr.naRightOuter && !ctr.naProbeRows && input.Batch != nil && (!input.Batch.IsEmpty() || input.Batch.IsListHasRowMark()) && !input.Batch.Last() {
						ctr.naProbeRows = true
						hashJoin.Facts.SawRow()
					}
					return input.Batch, err
				},
				analyzer,
				func(bat *batch.Batch) ([]*vector.Vector, error) {
					if err := ctr.evalJoinCondition(bat, proc); err != nil {
						return nil, err
					}
					if ctr.naRightList && !ctr.naProbeNull {
						for _, vec := range ctr.eqCondVecs {
							if keyHasNull(vec) {
								ctr.naProbeNull = true
							}
						}
					}
					return ctr.eqCondVecs, nil
				},
			); err != nil {
				ctr.mp.Free()
				ctr.mp = nil
				ctr.spillCleanup.CleanupEngine(proc, &ctr.spillEngine)
				return err
			}
			if ctr.naRightOuter && hashJoin.Facts != nil && !ctr.naFactsDone {
				hashJoin.Facts.Done() // this bucket's part of the list is read
				ctr.naFactsDone = true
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
	ctr.buildAreaChecked = false
	ctr.checkBuildArea = false
	ctr.rightRowCnt = ctr.mp.GetRowCount()
	ctr.probeHashOnPK = hashJoin.HashOnPK || ctr.mp.HashOnUnique()

	if hashJoin.EmitUnmatchedBuild() {
		if ctr.rightRowCnt > 0 {
			if err = ctr.newRightRowsMatched(hashJoin, proc); err != nil {
				return err
			}
		}
	}

	return
}

func (hashJoin *HashJoin) getInputBatch(proc *process.Process, analyzer process.Analyzer) (vm.CallResult, error) {
	if hashJoin.ctr.spillEngine == nil {
		if hashJoin.siblingLookup.payload != nil && hashJoin.siblingLookup.payload.active && hashJoin.ctr.mp != nil && hashJoin.ctr.itr != nil && hashJoin.ctr.leftBat == nil && !hashJoin.ctr.skipProbe {
			if child, ok := hashJoin.GetChildren(0).(*HashJoin); ok && child.siblingLookup.borrow == nil && !child.recursiveProbe {
				child.siblingLookup.borrow = hashJoin
				defer func() { child.siblingLookup.borrow = nil }()
			}
		} else if hashJoin.siblingLookup.eligible && hashJoin.siblingLookup.parent == nil && hashJoin.ctr.itr != nil && !hashJoin.ctr.skipProbe {
			if child, ok := hashJoin.GetChildren(0).(*HashJoin); ok && hashJoin.lendLookup(child) {
				defer func() { child.siblingLookup.parent = nil }()
			}
		}
		return vm.ChildrenCall(hashJoin.GetChildren(0), proc, analyzer)
	}
	return hashJoin.getSpilledInputBatch(proc, analyzer)
}

func (ctr *container) locateBuildRow(ordinal int64) (int64, int64) {
	if !ctr.mp.HasBatchRowEnds() {
		return locateStandardBuildRow(ordinal)
	}
	return ctr.mp.LocateBatchRow(ordinal)
}

func locateStandardBuildRow(ordinal int64) (int64, int64) {
	return ordinal / colexec.DefaultBatchSize, ordinal % colexec.DefaultBatchSize
}

func (ctr *container) buildBatchRows(batchIndex int64) uint64 {
	if !ctr.mp.HasBatchRowEnds() {
		return colexec.DefaultBatchSize
	}
	return uint64(ctr.rightBats[batchIndex].RowCount())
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
			if hashJoin.AsofBuildLeft && ctr.asofBuildLeftInitialized {
				return result, nil // finalize this logical-left build bucket
			}
			if ctr.rightRowsMatched != nil {
				return result, nil // trigger Finalize for unmatched right rows
			}
			// The index contains ordinals into the completed bucket. Release it
			// before the spill engine allocates the next bucket's JoinMap so the
			// two generations cannot overlap in the query memory account.
			ctr.cleanAsofIndexes(proc)
			ctr.cleanAsofBuildLeftState(proc)
			ctr.cleanHashMap()
		}

		// Load next bucket via engine convenience method.
		if ctr.mp == nil {
			var allocationErr error
			ok, err := engine.AdvanceToNextBucket(proc, analyzer,
				func(jm *message.JoinMap, res spillutil.BucketResult) {
					if res == spillutil.BucketReady {
						ctr.cleanAsofIndexes(proc)
						ctr.cleanAsofBuildLeftState(proc)
						ctr.mp = jm
						ctr.rightBats = jm.GetBatches()
						ctr.rightRowCnt = jm.GetRowCount()
						ctr.probeHashOnPK = hashJoin.HashOnPK || ctr.mp.HashOnUnique()
						if hashJoin.EmitUnmatchedBuild() && ctr.rightRowCnt > 0 {
							allocationErr = ctr.newRightRowsMatched(hashJoin, proc)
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
			if hashJoin.AsofBuildLeft && ctr.mp != nil && !engine.IsProbing() {
				// A build-only spill bucket still owns logical-left rows for
				// ASOF LEFT. Return EOF to the build-left state machine so it can
				// initialize and finalize those rows instead of silently advancing
				// to the next bucket before candidate state exists.
				ctr.probeBucketActive = false
				return result, nil
			}
			ctr.probeBucketActive = true
		}
	}
}

// rightSemiProbeExhausted reports whether the complete, worker-local build
// match bitmap makes every later probe row unable to change the result.
func (hashJoin *HashJoin) rightSemiProbeExhausted() bool {
	ctr := &hashJoin.ctr
	return hashJoin.IsRightSemi() &&
		hashJoin.NumCPU == 1 &&
		!hashJoin.IsShuffle &&
		hashJoin.NonEqCond == nil &&
		!hashJoin.recursiveProbe &&
		ctr.spillEngine == nil &&
		ctr.mp != nil &&
		ctr.probeTrackBuildMatches &&
		ctr.rightRowsMatched != nil &&
		ctr.rightRowCnt > 0 &&
		int64(ctr.rightRowsMatched.Count()) == ctr.rightRowCnt
}

func (ctr *container) probe(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult) error {
	resMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return err
	}
	err = ctr.evalJoinCondition(ctr.leftBat, proc)
	if err != nil {
		return err
	}
	if ctr.naRightOuter || ctr.naRightList {
		ctr.naProbeRows = true
		if ctr.naRightList && !ctr.naProbeNull {
			for _, vec := range ctr.eqCondVecs {
				if keyHasNull(vec) {
					ctr.naProbeNull = true
				}
			}
		}
	}

	if hashJoin.NonEqCond != nil {
		if ctr.joinBats[0] == nil {
			ctr.joinBats[0], ctr.cfs1 = colexec.NewJoinBatch(ctr.leftBat, proc.Mp())
		}
		if ctr.joinBats[1] == nil && ctr.rightRowCnt > 0 {
			ctr.joinBats[1], ctr.cfs2 = colexec.NewJoinBatch(ctr.rightBats[0], proc.Mp())
		}
	}

	membership := ctr.mp.Membership()
	if membership != nil && !hashJoin.ProbesBuildKeyOnly() {
		return moerr.NewInternalErrorNoCtx("hash join: a membership build map needs a key-only probe")
	}
	if ctr.itr == nil && membership == nil {
		ctr.itr = ctr.newProbeIterator(hashJoin)
	}
	if hashJoin.extremum != nil {
		if err := hashJoin.offerExtremum(result); err != nil || ctr.leftBat == nil {
			return err
		}
	}
	if hashJoin.gathersInnerPayload() && !ctr.checkBuildArea {
		return ctr.probeInnerPayload(hashJoin, proc, result)
	}
	leftRowCnt := ctr.leftBat.RowCount()
	resRowCnt := 0
	outputLimit := ctr.maxOutputRows()
	var localAreas [8]outputArea
	areas := ctr.outputAreas(localAreas[:0], ctr.checkBuildArea || ctr.checkProbeArea)
	full := false
	emit := func(row outputRow) error {
		if len(areas) > 0 && !areas.reserve(hashJoin.ResultCols, row, outputRow{}, resRowCnt > 0) {
			// The match is already decided. Keep just this row's references so
			// the next Call can emit it without re-running its predicate.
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
	batchUnique := ctr.probeHashOnPK && hashJoin.NonEqCond == nil &&
		((hashJoin.IsInner() && !ctr.probeTrackBuildMatches) || hashJoin.JoinType == plan.Node_RIGHT)
	batchMembership := hashJoin.ProbesBuildKeyOnly()
	// A call with only a few probe rows left keeps the row path: the batch
	// path's fixed cost per call would not pay off.
	batchLeftUnique := ctr.probeLeftUnique && ctr.probeHashOnPK && hashJoin.NonEqCond == nil &&
		len(areas) == 0 && !batchMembership && leftRowCnt-ctr.lastIdx >= leftUniqueGatherRows
	ctr.leftUniqueFirst, ctr.leftUniqueRows = ctr.lastIdx, 0
	// One test per row on the row path, as before the LEFT join path: the
	// three chunk paths exclude one another.
	batchChunks := batchUnique || batchMembership || batchLeftUnique
	var probeCopy vector.UnionMultiFunc = (*vector.Vector).UnionMulti
	if hashJoin.NonEqCond == nil && !ctr.probeHashOnPK && !batchMembership && ctr.probeRightSemiAnti {
		// This invocation retains one probe input through every continuation.
		// Refresh the stateless choice on the next call, including reused headers.
		probeCopy = vector.GetUnionMultiFunction(ctr.leftBat.Vecs)
	}

	for !full && resRowCnt < outputLimit {
		switch ctr.probeState {
		case psNextBatch:
			if hashJoin.rightSemiProbeExhausted() {
				return nil
			}
			if ctr.lastIdx < leftRowCnt {
				hashBatch := min(leftRowCnt-ctr.lastIdx, hashmap.UnitLimit)
				var err error
				var filtered bool
				if membership != nil {
					ctr.vs, ctr.zvs = ctr.findMembers(membership, hashBatch)
					filtered = true
				} else if hashJoin.siblingLookup.parent != nil {
					ctr.vs, ctr.zvs, filtered = hashJoin.probeLookupChunk(ctr.lastIdx, hashBatch)
				}
				if !filtered {
					ctr.vs, ctr.zvs, err = ctr.itr.Find(ctr.lastIdx, hashBatch, ctr.eqCondVecs)
					if err == nil && hashJoin.siblingLookup.borrow != nil {
						hashJoin.prunePayload(ctr.lastIdx, hashBatch)
					}
				}
				if err != nil {
					return err
				}
				ctr.uniqueResidual.valid = false
				ctr.vsIdx = 0
				ctr.probeState = psBatchRow
			} else {
				if batchLeftUnique {
					if err := ctr.finishLeftUniqueBatch(hashJoin, resMP); err != nil {
						return err
					}
				}
				ctr.resBat.AddRowCount(resRowCnt)
				result.Batch = ctr.resBat
				ctr.lastIdx = 0
				ctr.leftBat = nil
				ctr.probeState = psNextBatch
				return nil
			}

		case psBatchRow:
			if ctr.probeResidualMarks {
				if err = ctr.markResidualMatches(hashJoin, proc); err != nil {
					return err
				}
				ctr.probeState = psNextBatch
				continue
			}
			if batchChunks {
				count := min(len(ctr.vs)-ctr.vsIdx, outputLimit-resRowCnt)
				if len(areas) > 0 {
					count, full = ctr.fitFindOutput(hashJoin, areas, count, resRowCnt, batchMembership)
				}
				if count == 0 {
					break
				}
				matched := count
				var err error
				switch {
				case batchLeftUnique:
					err = ctr.appendLeftUniqueChunk(hashJoin, resMP, count)
				case batchMembership:
					matched, err = ctr.appendMembershipMatches(hashJoin, proc, count)
				default:
					matched, err = ctr.appendUniqueMatches(hashJoin, proc, count)
				}
				if err != nil {
					return err
				}
				ctr.lastIdx += count
				ctr.vsIdx += count
				resRowCnt += matched
				if ctr.vsIdx == len(ctr.vs) {
					ctr.probeState = psNextBatch
				}
				continue
			}

			z, v := ctr.zvs[ctr.vsIdx], ctr.vs[ctr.vsIdx]
			row := outputRow{left: ctr.leftBat, leftRow: int64(ctr.lastIdx)}
			idx := int64(v) - 1

			ctr.lastIdx++
			ctr.vsIdx++

			if ctr.probeMark {
				row.markValue = z != 0 && v != 0
				row.markNull = !hashJoin.ExistenceOnly && !row.markValue && (z == 0 || ctr.buildHasNullKey)
				if err = emit(row); err != nil {
					return err
				}

				if ctr.vsIdx < len(ctr.vs) {
					ctr.probeState = psBatchRow
				} else {
					ctr.probeState = psNextBatch
				}

				continue
			}

			if z == 0 || v == 0 {
				if ctr.probeEmitUnmatched && !(z == 0 && ctr.naLeftOuter) {
					if err = emit(row); err != nil {
						return err
					}
				}

				if ctr.vsIdx >= len(ctr.vs) {
					ctr.probeState = psNextBatch
				}
				continue
			}

			if hashJoin.IsAsof() {
				candidates := []int32{int32(idx)}
				if !ctr.probeHashOnPK {
					candidates = ctr.mp.GetSels(uint64(idx))
				}
				best, found, findErr := ctr.findAsofPredecessor(hashJoin, proc, row.leftRow, uint64(idx), candidates)
				if findErr != nil {
					return findErr
				}
				if found {
					bestBatch, bestRow := ctr.locateBuildRow(int64(best))
					// Predecessor selection is complete before output. Append exactly
					// one final row; intermediate candidates never reach the result.
					row.right, row.rightRow = ctr.retainedOutputBatch(bestBatch), bestRow
					if err = emit(row); err != nil {
						return err
					}
				} else if ctr.probeEmitUnmatched {
					if err = emit(row); err != nil {
						return err
					}
				}
				if ctr.vsIdx < len(ctr.vs) {
					ctr.probeState = psBatchRow
				} else {
					ctr.probeState = psNextBatch
				}
				continue
			}

			if ctr.probeHashOnPK {
				idx1, idx2 := ctr.locateBuildRow(idx)
				if hashJoin.NonEqCond == nil {
					if ctr.probeRightSemiAnti {
						row.right, row.rightRow = ctr.retainedOutputBatch(idx1), idx2
						if err = emit(row); err != nil {
							return err
						}
					}

					if ctr.probeTrackBuildMatches {
						if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(idx)) {
							return moerr.NewErrSubqueryNo1Row(proc.Ctx)
						}

						ctr.rightRowsMatched.Add(uint64(idx))
					}
				} else {
					ok, err := ctr.uniqueResidualHolds(hashJoin, proc, ctr.vsIdx-1, row.leftRow)
					if err != nil {
						return err
					}

					if ok {
						if ctr.probeRightSemiAnti {
							row.right, row.rightRow = ctr.retainedOutputBatch(idx1), idx2
							if err = emit(row); err != nil {
								return err
							}
						}

						if ctr.probeTrackBuildMatches {
							if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(idx)) {
								return moerr.NewErrSubqueryNo1Row(proc.Ctx)
							}

							ctr.rightRowsMatched.Add(uint64(idx))
						}
					} else if ctr.probeEmitUnmatched {
						if err = emit(row); err != nil {
							return err
						}
					}
				}
			} else {
				ctr.sels = ctr.mp.GetSels(uint64(idx))
				ctr.leftRowMatched = false

				if hashJoin.NonEqCond == nil {
					if ctr.probeLeftSingle {
						if len(ctr.sels) > 1 {
							return moerr.NewErrSubqueryNo1Row(proc.Ctx)
						}
					} else if ctr.probeLeftSemi {
						if err = emit(row); err != nil {
							return err
						}
						ctr.sels = nil
					} else if ctr.probeLeftAnti {
						ctr.sels = nil
					} else if (hashJoin.IsRightSemi() || hashJoin.IsRightAnti()) &&
						len(ctr.sels) > 0 && ctr.rightRowsMatched.Contains(uint64(ctr.sels[0])) {
						// With no residual, the first matching probe marks this
						// entire immutable group. A new psBatchRow is reached
						// only after all psSelsForOneRow chunks have completed,
						// so its first bit now certifies the whole group. Avoid
						// revisiting every build duplicate on repeated probes.
						// The bitmap is worker-local and reset with the JoinMap.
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
			if hashJoin.NonEqCond == nil {
				if len(areas) > 0 && ctr.probeRightSemiAnti {
					processCount, full = ctr.fitGroupOutput(hashJoin, areas, row, processCount, resRowCnt)
				}
				if processCount == 0 {
					break
				}
				sels := ctr.sels[:processCount]
				ctr.sels = ctr.sels[processCount:]
				if ctr.probeTrackBuildMatches {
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
							err = probeCopy(ctr.resBat.Vecs[j], ctr.leftBat.Vecs[rp.Pos], row, processCount, resMP)
							if err != nil {
								return err
							}
						} else {
							dst := ctr.resBat.Vecs[j]
							// Tiny matches do not amortize gather setup; leave them on
							// the scalar path irrespective of estimates or query shape.
							if len(sels) >= 8 {
								if err = ctr.appendBuildColumn(dst, rp.Pos, sels, resMP); err != nil {
									return err
								}
								continue
							}
							for _, sel := range sels {
								idx1, idx2 := ctr.locateBuildRow(int64(sel))
								err = ctr.resBat.Vecs[j].UnionOne(ctr.rightBats[idx1].Vecs[rp.Pos], idx2, resMP)
								if err != nil {
									return err
								}
							}
						}
					}
				}

				resRowCnt += processCount
			} else {
				for _, sel := range ctr.sels[:processCount] {
					ctr.sels = ctr.sels[1:]
					idx1, idx2 := ctr.locateBuildRow(int64(sel))
					ok, err := ctr.evalNonEqCondition(ctr.leftBat, row, proc, idx1, idx2)
					if err != nil {
						return err
					}

					if ok {
						if ctr.probeTrackBuildMatches {
							if ctr.probeSingle && ctr.rightRowsMatched.Contains(uint64(sel)) {
								return moerr.NewErrSubqueryNo1Row(proc.Ctx)
							}

							ctr.rightRowsMatched.Add(uint64(sel))
						} else {
							if ctr.probeSingle && ctr.leftRowMatched {
								return moerr.NewErrSubqueryNo1Row(proc.Ctx)
							}
						}

						ctr.leftRowMatched = true

						if ctr.probeRightSemiAnti {
							selected := outputRow{left: ctr.leftBat, leftRow: row, right: ctr.retainedOutputBatch(idx1), rightRow: idx2}
							if err = emit(selected); err != nil {
								return err
							}
						}

						if ctr.probeLeftSemi {
							ctr.sels = nil
							break
						}
						if full {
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
	if batchLeftUnique {
		if err := ctr.finishLeftUniqueBatch(hashJoin, resMP); err != nil {
			return err
		}
	}
	ctr.resBat.AddRowCount(resRowCnt)
	result.Batch = ctr.resBat
	return nil
}

func (ctr *container) findAsofPredecessor(
	hashJoin *HashJoin,
	proc *process.Process,
	leftRow int64,
	groupKey uint64,
	candidates []int32,
) (best int32, found bool, err error) {
	if len(candidates) == 0 {
		return -1, false, nil
	}
	if ctr.asofLeftCol < 0 || ctr.asofLeftCol >= len(ctr.leftBat.Vecs) {
		return -1, false, moerr.NewInternalErrorNoCtx("ASOF left temporal column is out of range")
	}
	leftValue, leftValid := asofTemporalValue(ctr.leftBat.Vecs[ctr.asofLeftCol], leftRow)
	if !leftValid {
		return -1, false, nil
	}

	if ctr.asofResidualEquality {
		return ctr.scanAsofEligible(hashJoin, proc, leftRow, candidates, leftValue)
	}

	// A bounded scan is cheaper than retaining per-group metadata for tiny
	// equality groups, even when they are reused. This is the literal
	// one-best-row path: no index table and no per-row search state.
	if len(candidates) <= asofLinearOnlyGroupSizeLimit {
		best = ctr.scanAsofBest(hashJoin, candidates, leftValue, ctr.asofStrict)
		if best < 0 {
			return -1, false, nil
		}
		batchIdx, rowIdx := ctr.locateBuildRow(int64(best))
		qualified, evalErr := ctr.evalNonEqCondition(ctr.leftBat, leftRow, proc, batchIdx, rowIdx)
		return best, qualified, evalErr
	}

	index, firstProbe, indexErr := ctr.getOrCreateAsofIndex(hashJoin, proc, groupKey, candidates)
	if indexErr != nil {
		return -1, false, indexErr
	}
	if firstProbe {
		// The first probe follows the one-best-row algorithm directly: scan the
		// group once, keep only the closest candidate, and classify the immutable
		// selection for possible reuse. No per-row search index is built here.
		best = ctr.classifyAndScanAsofGroup(hashJoin, index, candidates, leftValue, ctr.asofStrict)
	} else {
		switch index.order {
		case asofIndexEmpty:
			return -1, false, nil
		case asofIndexAscending:
			best = ctr.searchAscendingAsof(hashJoin, candidates, leftValue, ctr.asofStrict)
		case asofIndexDescending:
			best = ctr.searchDescendingAsof(hashJoin, candidates, leftValue, ctr.asofStrict)
		case asofIndexLinear:
			if index.linearProbes >= asofIndexPromotionScans(index.candidateCount, index.validCount) {
				if buildErr := ctr.buildSortedAsofIndex(hashJoin, proc, index, candidates); buildErr != nil {
					return -1, false, buildErr
				}
				best = searchSortedAsof(index, leftValue, ctr.asofStrict)
			} else {
				best = ctr.scanAsofBest(hashJoin, candidates, leftValue, ctr.asofStrict)
				index.linearProbes++
			}
		case asofIndexSorted:
			best = searchSortedAsof(index, leftValue, ctr.asofStrict)
		default:
			return -1, false, moerr.NewInternalErrorNoCtx("invalid ASOF predecessor index")
		}
	}
	if best < 0 {
		return -1, false, nil
	}
	batchIdx, rowIdx := ctr.locateBuildRow(int64(best))
	qualified, evalErr := ctr.evalNonEqCondition(ctr.leftBat, leftRow, proc, batchIdx, rowIdx)
	if evalErr != nil {
		return -1, false, evalErr
	}
	return best, qualified, nil
}

// scanAsofEligible keeps only the nearest candidate satisfying the complete
// residual. A temporal-only index cannot represent per-left-row eligibility.
func (ctr *container) scanAsofEligible(
	hashJoin *HashJoin, proc *process.Process, leftRow int64,
	candidates []int32, leftValue int64,
) (int32, bool, error) {
	best := int32(-1)
	var bestValue int64
	for i, candidate := range candidates {
		// Count rejected/NULL candidates too, so they cannot postpone cancellation.
		if i&255 == 0 {
			if err := proc.Ctx.Err(); err != nil {
				return -1, false, err
			}
		}
		value, valid := ctr.asofRightTemporalValue(hashJoin, candidate)
		if !valid || !asofPredecessorEligible(value, leftValue, ctr.asofStrict) {
			continue
		}
		batchIdx, rowIdx := ctr.locateBuildRow(int64(candidate))
		qualified, err := ctr.evalNonEqCondition(ctr.leftBat, leftRow, proc, batchIdx, rowIdx)
		if err != nil {
			return -1, false, err
		}
		if qualified && (best < 0 || value > bestValue || value == bestValue && candidate < best) {
			best, bestValue = candidate, value
		}
	}
	return best, best >= 0, nil
}

func asofTemporalValue(vec *vector.Vector, row int64) (int64, bool) {
	if vec.IsConstNull() || vec.GetNulls().Contains(uint64(row)) {
		return 0, false
	}
	dataRow := row
	if vec.IsConst() {
		dataRow = 0
	}
	switch vec.GetType().Oid {
	case types.T_date:
		return int64(vector.MustFixedColWithTypeCheck[types.Date](vec)[dataRow]), true
	case types.T_datetime:
		return int64(vector.MustFixedColWithTypeCheck[types.Datetime](vec)[dataRow]), true
	case types.T_timestamp:
		return int64(vector.MustFixedColWithTypeCheck[types.Timestamp](vec)[dataRow]), true
	case types.T_time:
		return int64(vector.MustFixedColWithTypeCheck[types.Time](vec)[dataRow]), true
	default:
		return 0, false
	}
}

func (ctr *container) asofRightTemporalValue(hashJoin *HashJoin, candidate int32) (int64, bool) {
	if candidate < 0 {
		return 0, false
	}
	batchIdx, rowIdx := ctr.locateBuildRow(int64(candidate))
	if batchIdx >= int64(len(ctr.rightBats)) || hashJoin.AsofRightCol < 0 ||
		int(hashJoin.AsofRightCol) >= len(ctr.rightBats[batchIdx].Vecs) {
		return 0, false
	}
	return asofTemporalValue(ctr.rightBats[batchIdx].Vecs[hashJoin.AsofRightCol], rowIdx)
}

func asofPredecessorEligible(right, left int64, strict bool) bool {
	if strict {
		return right < left
	}
	return right <= left
}

func (ctr *container) getOrCreateAsofIndex(
	hashJoin *HashJoin,
	proc *process.Process,
	groupKey uint64,
	candidates []int32,
) (*asofIndex, bool, error) {
	if err := ctr.ensureAsofIndexTable(hashJoin, proc); err != nil {
		return nil, false, err
	}
	indexPos := ctr.findAsofIndexSlot(groupKey)
	if ctr.asofIndexes[indexPos].occupied &&
		int(ctr.asofIndexes[indexPos].candidateCount) == len(candidates) {
		return &ctr.asofIndexes[indexPos], false, nil
	}
	if ctr.asofIndexes[indexPos].occupied {
		// Production JoinMaps are immutable, so a changed group length denotes a
		// different generation. Clearing one open-addressed slot would break the
		// collision chain; invalidate the complete generation instead.
		ctr.cleanAsofIndexes(proc)
		if err := ctr.ensureAsofIndexTable(hashJoin, proc); err != nil {
			return nil, false, err
		}
		indexPos = ctr.findAsofIndexSlot(groupKey)
	}

	index := asofIndex{
		key:            groupKey,
		candidateCount: int32(len(candidates)),
		order:          asofIndexLinear,
		occupied:       true,
	}
	if ctr.asofIndexCount+1 > len(ctr.asofIndexes)*3/4 {
		capacity := len(ctr.asofIndexes) * 2
		newIndexes, allocErr := mpool.MakeSliceAccounted[asofIndex](capacity, proc.Mp(), hashJoin.allocationAccount, mpool.AllocationOwnerHashBuild, hashJoinAllocationSiteAsofIndex)
		if allocErr != nil {
			return nil, false, allocErr
		}
		for _, old := range ctr.asofIndexes {
			if !old.occupied {
				continue
			}
			i := hashAsofIndex(old.key, len(newIndexes))
			for newIndexes[i].occupied {
				i = (i + 1) % len(newIndexes)
			}
			newIndexes[i] = old
		}
		mpool.FreeSlice(proc.Mp(), ctr.asofIndexes)
		ctr.asofIndexes = newIndexes
		indexPos = ctr.findAsofIndexSlot(groupKey)
	}
	ctr.asofIndexes[indexPos] = index
	ctr.asofIndexCount++
	return &ctr.asofIndexes[indexPos], true, nil
}

func (ctr *container) ensureAsofIndexTable(hashJoin *HashJoin, proc *process.Process) error {
	if len(ctr.asofIndexes) != 0 {
		return nil
	}
	indexes, err := mpool.MakeSliceAccounted[asofIndex](
		8, proc.Mp(), hashJoin.allocationAccount,
		mpool.AllocationOwnerHashBuild, hashJoinAllocationSiteAsofIndex,
	)
	if err != nil {
		return err
	}
	ctr.asofIndexes = indexes
	return nil
}

func (ctr *container) classifyAndScanAsofGroup(
	hashJoin *HashJoin,
	index *asofIndex,
	candidates []int32,
	leftValue int64,
	strict bool,
) int32 {
	best := int32(-1)
	var bestValue int64
	ascending, descending := true, true
	nonNullCount := 0
	hasPrevious := false
	hasNull := false
	var previous int64
	for _, candidate := range candidates {
		value, valid := ctr.asofRightTemporalValue(hashJoin, candidate)
		if !valid {
			hasNull = true
			continue
		}
		nonNullCount++
		if hasPrevious {
			if value < previous {
				ascending = false
			}
			if value > previous {
				descending = false
			}
		}
		previous = value
		hasPrevious = true
		if asofPredecessorEligible(value, leftValue, strict) &&
			(best < 0 || value > bestValue) {
			best = candidate
			bestValue = value
		}
	}
	index.validCount = int32(nonNullCount)
	index.linearProbes = 1
	if nonNullCount == 0 {
		index.order = asofIndexEmpty
		return -1
	}
	// Binary search over the JoinMap selection is valid only when every
	// candidate has a temporal value. A NULL hole would break its ordering.
	if !hasNull && ascending {
		index.order = asofIndexAscending
		return best
	}
	if !hasNull && descending {
		index.order = asofIndexDescending
		return best
	}
	index.order = asofIndexLinear
	return best
}

func (ctr *container) scanAsofBest(
	hashJoin *HashJoin,
	candidates []int32,
	leftValue int64,
	strict bool,
) int32 {
	best := int32(-1)
	var bestValue int64
	for _, candidate := range candidates {
		value, valid := ctr.asofRightTemporalValue(hashJoin, candidate)
		if !valid || !asofPredecessorEligible(value, leftValue, strict) {
			continue
		}
		if best < 0 || value > bestValue {
			best = candidate
			bestValue = value
		}
	}
	return best
}

// asofIndexPromotionScans is an online rent-or-buy boundary. One linear probe
// costs candidateCount visits. Building the compact index costs one fill scan
// plus approximately validCount*ceil(log2(validCount)) sort comparisons.
// The comparison estimate is bounded by the accompanying focused benchmark:
// sorting copied integers is much cheaper than revisiting vector-backed rows.
// A group used once or a few times therefore avoids eager sort/allocation.
func asofIndexPromotionScans(candidateCount, validCount int32) uint32 {
	if candidateCount <= 0 || validCount <= 0 {
		return ^uint32(0)
	}
	levels := bits.Len32(uint32(validCount - 1))
	if levels == 0 {
		levels = 1
	}
	buildWork := int64(candidateCount) + int64(validCount)*int64(levels)
	scans := (buildWork + int64(candidateCount) - 1) / int64(candidateCount)
	if scans < 2 {
		scans = 2
	}
	// The accompanying benchmark covers 16..4095 unordered rows. Sorting the
	// copied integer entries costs no more than four vector-backed scans there;
	// cap the comparison-count estimate so it does not overprice cache-local
	// sorting and leave a repeatedly probed group on the linear path too long.
	if scans > 4 {
		scans = 4
	}
	return uint32(scans)
}

func (ctr *container) buildSortedAsofIndex(
	hashJoin *HashJoin,
	proc *process.Process,
	index *asofIndex,
	candidates []int32,
) error {
	entries, allocErr := mpool.MakeSliceAccounted[asofIndexEntry](
		int(index.validCount), proc.Mp(), hashJoin.allocationAccount,
		mpool.AllocationOwnerHashBuild, hashJoinAllocationSiteAsofIndex,
	)
	if allocErr != nil {
		return allocErr
	}
	next := 0
	for ordinal, candidate := range candidates {
		value, valid := ctr.asofRightTemporalValue(hashJoin, candidate)
		if !valid {
			continue
		}
		if next >= len(entries) {
			mpool.FreeSlice(proc.Mp(), entries)
			return moerr.NewInternalErrorNoCtx("ASOF group changed while building predecessor index")
		}
		entries[next] = asofIndexEntry{value: value, row: candidate, ordinal: int32(ordinal)}
		next++
	}
	if next != len(entries) {
		mpool.FreeSlice(proc.Mp(), entries)
		return moerr.NewInternalErrorNoCtx("ASOF group changed while building predecessor index")
	}
	slices.SortFunc(entries, func(left, right asofIndexEntry) int {
		if left.value < right.value {
			return -1
		}
		if left.value > right.value {
			return 1
		}
		// Reverse ordinal order makes the final entry for an equal timestamp
		// the first row in the materialized JoinMap selection.
		if left.ordinal > right.ordinal {
			return -1
		}
		if left.ordinal < right.ordinal {
			return 1
		}
		return 0
	})
	index.entries = entries
	index.order = asofIndexSorted
	return nil
}

func (ctr *container) searchAscendingAsof(
	hashJoin *HashJoin,
	candidates []int32,
	leftValue int64,
	strict bool,
) int32 {
	lo, hi := 0, len(candidates)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		value, _ := ctr.asofRightTemporalValue(hashJoin, candidates[mid])
		if asofPredecessorEligible(value, leftValue, strict) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	last := lo - 1
	if last < 0 {
		return -1
	}
	bestValue, _ := ctr.asofRightTemporalValue(hashJoin, candidates[last])
	// Equal timestamps choose the first row in this materialized JoinMap.
	lo, hi = 0, last+1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		value, _ := ctr.asofRightTemporalValue(hashJoin, candidates[mid])
		if value < bestValue {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return candidates[lo]
}

func (ctr *container) searchDescendingAsof(
	hashJoin *HashJoin,
	candidates []int32,
	leftValue int64,
	strict bool,
) int32 {
	lo, hi := 0, len(candidates)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		value, _ := ctr.asofRightTemporalValue(hashJoin, candidates[mid])
		if asofPredecessorEligible(value, leftValue, strict) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo == len(candidates) {
		return -1
	}
	return candidates[lo]
}

func searchSortedAsof(index *asofIndex, leftValue int64, strict bool) int32 {
	lo, hi := 0, len(index.entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if asofPredecessorEligible(index.entries[mid].value, leftValue, strict) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return -1
	}
	return index.entries[lo-1].row
}

func hashAsofIndex(key uint64, size int) int {
	// Mix the equality hash before reducing it to keep sequential keys from
	// clustering in the open-addressed table.
	key ^= key >> 33
	key *= 0xff51afd7ed558ccd
	key ^= key >> 33
	return int(key % uint64(size))
}

func (ctr *container) findAsofIndexSlot(key uint64) int {
	if len(ctr.asofIndexes) == 0 {
		return 0
	}
	i := hashAsofIndex(key, len(ctr.asofIndexes))
	for {
		if !ctr.asofIndexes[i].occupied || ctr.asofIndexes[i].key == key {
			return i
		}
		i = (i + 1) % len(ctr.asofIndexes)
	}
}

func asofTemporalMetadata(expr *plan.Expr) (leftCol, rightCol int, strict bool) {
	leftCol, rightCol = -1, -1
	if expr == nil {
		return
	}
	if fn := expr.GetF(); fn != nil {
		if fn.Func == nil {
			for _, arg := range fn.Args {
				if left, right, isStrict := asofTemporalMetadata(arg); left >= 0 {
					return left, right, isStrict
				}
			}
			return
		}
		if strings.EqualFold(fn.Func.ObjName, "and") {
			for _, arg := range fn.Args {
				if left, right, isStrict := asofTemporalMetadata(arg); left >= 0 {
					return left, right, isStrict
				}
			}
			return
		}
		if len(fn.Args) == 2 {
			left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
			if left != nil && right != nil {
				if left.RelPos == 0 && right.RelPos == 1 && (fn.Func.ObjName == ">" || fn.Func.ObjName == ">=") {
					return int(left.ColPos), int(right.ColPos), fn.Func.ObjName == ">"
				}
				if left.RelPos == 1 && right.RelPos == 0 && (fn.Func.ObjName == "<" || fn.Func.ObjName == "<=") {
					return int(right.ColPos), int(left.ColPos), fn.Func.ObjName == "<"
				}
			}
		}
		for _, arg := range fn.Args {
			if left, right, isStrict := asofTemporalMetadata(arg); left >= 0 {
				return left, right, isStrict
			}
		}
	}
	return
}

func (ctr *container) emptyProbe(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult) error {
	resMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return err
	}
	if ctr.naLeftOuter && (ctr.globalBuildRowCnt > 0 || ctr.naListHasRow || hashJoin.Facts != nil && hashJoin.ShuffleIdx == 0) {
		// No list row is here: an empty spill bucket of
		// a build that has rows, or in bucket 0 of a shuffle (NULL keys of the
		// outer side are routed there) whose part of the list is empty. A row
		// with a NULL key stays only when the whole list is empty.
		if done, err := ctr.emptyProbeNullAware(hashJoin, proc, result, resMP); done || err != nil {
			return err
		}
	}
	start := ctr.lastIdx
	total := ctr.leftBat.RowCount()
	rowCnt := total - start
	if !hashJoin.IsShuffle && ctr.globalBuildRowCnt == 0 {
		// Split a globally empty broadcast build. Empty shuffle buckets
		// retain the existing whole-batch MARK truth-table handling.
		rowCnt = min(rowCnt, ctr.maxOutputRows())
		if ctr.checkProbeArea {
			rowCnt = ctr.fitEmptyProbe(hashJoin, start, rowCnt)
		}
	}
	for i, rp := range hashJoin.ResultCols {
		if rp.Rel == 0 {
			err := ctr.resBat.Vecs[i].UnionBatch(ctr.leftBat.Vecs[rp.Pos], int64(start), rowCnt, nil, resMP)
			if err != nil {
				return err
			}
		} else if hashJoin.IsMark() {
			if rp.Rel != -1 {
				return moerr.NewInternalErrorNoCtxf("hash mark join has unexpected result relation %d", rp.Rel)
			}
			if err := ctr.appendMarkForEmptyBuildBucket(ctr.resBat.Vecs[i], proc, resMP, rowCnt); err != nil {
				return err
			}
		} else {
			if err := vector.SetConstNull(ctr.resBat.Vecs[i], rowCnt, resMP); err != nil {
				return err
			}
		}
	}
	ctr.resBat.AddRowCount(rowCnt)
	result.Batch = ctr.resBat
	ctr.lastIdx += rowCnt
	if ctr.lastIdx == total {
		ctr.lastIdx = 0
		ctr.leftBat = nil
	}
	return nil
}

// emptyProbeNullAware emits the rest of the probe batch
// without its NULL-key rows when another bucket's part of the list has a row.
// A batch without a NULL key costs one test and goes the ordinary way.
func (ctr *container) emptyProbeNullAware(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult, resMP *mpool.MPool) (bool, error) {
	if err := ctr.evalJoinCondition(ctr.leftBat, proc); err != nil {
		return false, err
	}
	key := ctr.eqCondVecs[0]
	if !keyHasNull(key) {
		return false, nil
	}
	if ctr.globalBuildRowCnt == 0 && !ctr.naListHasRow && (hashJoin.Facts == nil || !hashJoin.Facts.HasRows(proc.Ctx)) {
		return false, nil
	}
	total := ctr.leftBat.RowCount()
	sels := make([]int64, 0, total-ctr.lastIdx)
	for row := ctr.lastIdx; row < total; row++ {
		if !key.IsConstNull() && !key.GetNulls().Contains(uint64(row)) {
			sels = append(sels, int64(row))
		}
	}
	for i, rp := range hashJoin.ResultCols {
		if rp.Rel != 0 {
			continue
		}
		if err := ctr.resBat.Vecs[i].Union(ctr.leftBat.Vecs[rp.Pos], sels, resMP); err != nil {
			return false, err
		}
	}
	ctr.resBat.AddRowCount(len(sels))
	result.Batch = ctr.resBat
	ctr.lastIdx = 0
	ctr.leftBat = nil
	return true, nil
}

// appendMarkForEmptyBuildBucket evaluates a MARK join when the current spill
// bucket has no build rows. A local empty bucket does not imply a globally
// empty build side: global build emptiness and global build NULLs still decide
// the SQL three-valued result.
func (ctr *container) appendMarkForEmptyBuildBucket(marker *vector.Vector, proc *process.Process, resMP *mpool.MPool, rowCnt int) error {
	if ctr.globalBuildRowCnt == 0 {
		return vector.SetConstFixed(marker, false, rowCnt, resMP)
	}
	if ctr.buildHasNullKey {
		return vector.SetConstNull(marker, rowCnt, resMP)
	}

	if err := ctr.evalJoinCondition(ctr.leftBat, proc); err != nil {
		return err
	}
	if err := vector.AppendMultiFixed(marker, false, false, rowCnt, resMP); err != nil {
		return err
	}
	for _, vec := range ctr.eqCondVecs {
		if vec.IsConstNull() {
			if err := marker.PreExtendNulls(rowCnt, resMP); err != nil {
				return err
			}
			marker.GetNulls().AddRange(0, uint64(rowCnt))
			return nil
		}
		if !vec.GetNulls().Any() {
			continue
		}
		if err := marker.PreExtendNulls(rowCnt, resMP); err != nil {
			return err
		}
		// AppendMultiFixed only grows the NULL bitmap when a NULL value is
		// appended.  The marker currently contains all FALSE values, so its
		// bitmap can still have a zero logical length even though the result
		// vector has rowCnt rows.  Establish the visible result range before
		// merging probe-side NULLs; otherwise a bounded external bitmap treats
		// every probe NULL as outside the destination and silently drops it.
		if err := marker.GetNulls().GetBitmap().TryExpandWithSize(rowCnt); err != nil {
			return err
		}
		nulls.Or(marker.GetNulls(), vec.GetNulls(), marker.GetNulls())
	}
	return nil
}

// appendBuildColumn appends build column `column` of the build rows sels, in
// order, with one many-source gather per bounded chunk.
func (ctr *container) appendBuildColumn(dst *vector.Vector, column int32, sels []int32, resMP *mpool.MPool) error {
	sources := ctr.mp.ColumnSources(int(column))
	var err error
	// Gather in chunks through fixed stack arrays, so a gather allocates
	// nothing that outlives it.
	var batches, rows [hashmap.UnitLimit]int64
	var srcs [hashmap.UnitLimit]*vector.Vector
	for len(sels) > 0 {
		n := min(len(sels), len(rows))
		ctr.locateBuildRows(sels[:n], batches[:n], rows[:n])
		if sources != nil {
			err = dst.UnionFromSources(sources, batches[:n], rows[:n], resMP)
		} else {
			for i, b := range batches[:n] {
				srcs[i] = ctr.rightBats[b].Vecs[column]
			}
			err = dst.UnionRowsFrom(srcs[:n], rows[:n], resMP)
		}
		if err != nil {
			return err
		}
		sels = sels[n:]
	}
	return nil
}

// locateBuildRows sets batches[i] and rows[i] to the build batch and the row
// in it of the build ordinal sels[i].
func (ctr *container) locateBuildRows(sels []int32, batches, rows []int64) {
	if ctr.mp.HasBatchRowEnds() {
		for i, sel := range sels {
			batches[i], rows[i] = ctr.mp.LocateBatchRow(int64(sel))
		}
		return
	}
	for i, sel := range sels {
		batches[i], rows[i] = locateStandardBuildRow(int64(sel))
	}
}

func (ctr *container) syncBitmap(hashJoin *HashJoin, proc *process.Process) error {
	ctr.bitmapSynced = true

	if ctr.rightRowsMatched == nil {
		return nil
	}
	if ctr.naRightOuter || ctr.naRightList {
		// The two facts of the list become matches. A NULL
		// key of the list matches every outer row; any row of the list matches
		// the outer rows whose key is NULL. The merge of the workers' bitmaps
		// then joins the facts of all workers.
		if !ctr.naFactsDone && hashJoin.Facts != nil {
			hashJoin.Facts.Done() // the probe ended early: this bucket has seen a row
			ctr.naFactsDone = true
		}
		if ctr.naProbeNull {
			ctr.rightRowsMatched.AddRange(0, uint64(ctr.rightRowCnt))
		} else if rows := ctr.mp.NullKeyRows(); ctr.naRightOuter && rows != nil && !rows.IsEmpty() &&
			(ctr.naProbeRows || ctr.naListHasRow || hashJoin.Facts != nil && hashJoin.Facts.HasRows(proc.Ctx)) {
			ctr.rightRowsMatched.Or(rows)
		}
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
				// Receive transferred v to the merger.
				v.Free()
			}

			if ctr.probeSingle && matchedCnt > ctr.rightRowsMatched.Count() {
				return moerr.NewErrSubqueryNo1Row(proc.Ctx)
			}

			hashJoin.Mailbox.SealAndDrain(proc.Mp())
		}
	}

	if !hashJoin.IsSemi() {
		ctr.rightRowsMatched.Negate()
	}

	ctr.rightMatchedIter = ctr.rightRowsMatched.Iterator()

	return nil
}

func (ctr *container) finalize(hashJoin *HashJoin, proc *process.Process, result *vm.CallResult) error {
	resMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return err
	}
	if err := hashJoin.resetResultBat(proc); err != nil {
		return err
	}
	rowCnt := 0

	rows := &hashJoin.uniqueRightRows
	outputLimit := ctr.maxOutputRows()
	var localAreas [8]outputArea
	areas := ctr.outputAreas(localAreas[:0], ctr.checkBuildArea)
	full := false
	for !full && rowCnt < outputLimit && ctr.rightMatchedIter.HasNext() {
		ordinal := int64(ctr.rightMatchedIter.PeekNext())
		batchIdx, row := ctr.locateBuildRow(ordinal)
		batchStart := ordinal - row
		batchRows := ctr.buildBatchRows(batchIdx)
		selected := outputRow{right: ctr.retainedOutputBatch(batchIdx), rightRow: row}
		if len(areas) > 0 && !areas.reserve(hashJoin.ResultCols, selected, outputRow{}, rowCnt > 0) {
			break
		}
		ctr.rightMatchedIter.Next()
		rows[0] = row
		count := 1
		limit := min(len(rows), outputLimit-rowCnt)
		// Finalize follows probe, so its bounded selection can reuse the
		// operator's Find scratch. Only adjacent rows from the same source
		// batch share a gather; the iterator and output order are unchanged.
		for count < limit && ctr.rightMatchedIter.HasNext() {
			nextRow := int64(ctr.rightMatchedIter.PeekNext()) - batchStart
			if uint64(nextRow) >= batchRows {
				break
			}
			previous := selected
			selected.rightRow = nextRow
			if len(areas) > 0 && !areas.reserve(hashJoin.ResultCols, selected, previous, true) {
				full = true
				break
			}
			ctr.rightMatchedIter.Next()
			rows[count] = nextRow
			count++
		}

		for i, rp := range hashJoin.ResultCols {
			if rp.Rel == 1 {
				src := ctr.rightBats[batchIdx].Vecs[rp.Pos]
				var err error
				if count == 1 {
					err = ctr.resBat.Vecs[i].UnionOne(src, rows[0], resMP)
				} else {
					// Selected gather does not retain unreferenced varlena area,
					// even when the selection covers the entire source vector.
					err = ctr.resBat.Vecs[i].Union(src, rows[:count], resMP)
				}
				if err != nil {
					return err
				}
			}
		}
		rowCnt += count
	}

	if rowCnt == 0 {
		result.Batch = nil
		return nil
	}

	for i, rp := range hashJoin.ResultCols {
		if rp.Rel == 0 {
			err := vector.AppendMultiFixed(ctr.resBat.Vecs[i], 0, true, rowCnt, resMP)
			if err != nil {
				return err
			}
		}
	}

	ctr.resBat.AddRowCount(rowCnt)
	result.Batch = ctr.resBat

	return nil
}

// findMembers returns, in the form of hashmap.Iterator.Find, whether each of the n
// probe rows from lastIdx has its key in membership: the batch is tested once, at
// its first chunk.
func (ctr *container) findMembers(membership docfilter.MembershipFilter, n int) ([]uint64, []int64) {
	if ctr.lastIdx == 0 {
		ctr.memberHits = docfilter.TestVectorInto(membership, ctr.eqCondVecs[0], ctr.memberHits)
	}
	if cap(ctr.memberVs) < n {
		ctr.memberVs, ctr.memberZvs = make([]uint64, n), make([]int64, n)
	}
	vs, zvs := ctr.memberVs[:n], ctr.memberZvs[:n]
	for i := range n {
		vs[i], zvs[i] = 0, 1
		if row := ctr.lastIdx + i; row < len(ctr.memberHits) {
			vs[i] = uint64(ctr.memberHits[row])
		}
	}
	return vs, zvs
}

// appendMembershipMatches projects a bounded Find chunk for a residual-free
// left SEMI/ANTI join. Existence alone decides membership, including duplicate
// build keys; neither build payloads nor match-tracking bits are needed.
func (ctr *container) appendMembershipMatches(hashJoin *HashJoin, proc *process.Process, count int) (int, error) {
	resMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return 0, err
	}
	rows := &hashJoin.uniqueLeftRows
	selected := 0
	if ctr.naLeftOuter {
		// The list has rows here; an outer row with a NULL key gives no row.
		// A loop of its own, so that the other joins keep theirs unchanged.
		for i := range count {
			pos := ctr.vsIdx + i
			if ctr.zvs[pos] != 0 && ctr.vs[pos] == 0 {
				rows[selected] = int64(ctr.lastIdx + i)
				selected++
			}
		}
	} else {
		for i := range count {
			pos := ctr.vsIdx + i
			matched := ctr.zvs[pos] != 0 && ctr.vs[pos] != 0
			if matched == ctr.probeLeftSemi {
				rows[selected] = int64(ctr.lastIdx + i)
				selected++
			}
		}
	}
	if selected == 0 {
		return 0, nil
	}
	for j, column := range hashJoin.ResultCols {
		if err := ctr.resBat.Vecs[j].Union(ctr.leftBat.Vecs[column.Pos], rows[:selected], resMP); err != nil {
			return 0, err
		}
	}
	return selected, nil
}

// appendUniqueMatches projects one bounded Find chunk for a unique, residual-free
// INNER/RIGHT join. Selections preserve probe order, including repeated build
// matches. RIGHT still tracks build matches for the existing finalize phase.
func (ctr *container) appendUniqueMatches(hashJoin *HashJoin, proc *process.Process, count int) (int, error) {
	resMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return 0, err
	}
	leftRows, rightRows := &hashJoin.uniqueLeftRows, &hashJoin.uniqueRightRows
	matched := 0
	for i := range count {
		pos := ctr.vsIdx + i
		if ctr.zvs[pos] != 0 && ctr.vs[pos] != 0 {
			leftRows[matched] = int64(ctr.lastIdx + i)
			rightRows[matched] = int64(ctr.vs[pos] - 1)
			matched++
		}
	}
	if matched == 0 {
		return 0, nil
	}
	if ctr.probeTrackBuildMatches {
		for _, row := range rightRows[:matched] {
			ctr.rightRowsMatched.Add(uint64(row))
		}
	}
	for j, rp := range hashJoin.ResultCols {
		if rp.Rel == 0 {
			src := ctr.leftBat.Vecs[rp.Pos]
			// Whole flat varlena copies may retain unreferenced area bytes.
			// Keep the exact selected-payload allocation behavior in that case.
			wholeVarlena := ctr.lastIdx == 0 && count == src.Length() &&
				!src.IsConst() && src.GetType().IsVarlen()
			var err error
			if matched == count && !wholeVarlena {
				// Every probe row in this bounded Find window matched, so its
				// selection is exactly the contiguous range starting at lastIdx.
				err = ctr.resBat.Vecs[j].UnionBatch(src, int64(ctr.lastIdx), count, nil, resMP)
			} else {
				err = ctr.resBat.Vecs[j].Union(src, leftRows[:matched], resMP)
			}
			if err != nil {
				return 0, err
			}
		}
	}
	return ctr.appendBuildPayloadRows(hashJoin, proc, rightRows[:matched], leftRows[:matched])
}

// appendBuildPayloadRows gathers at most one scratch chunk, preserving tuple
// order across physical build batches. It may reuse both ordinal slices.
func (ctr *container) appendBuildPayloadRows(hashJoin *HashJoin, proc *process.Process, rightRows, leftRows []int64) (int, error) {
	if !hashJoin.NeedBuildBatches() {
		return len(rightRows), nil
	}
	resMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return 0, err
	}
	matched := len(rightRows)
	// A bounded gather amortizes per-row projection across physical batches.
	// Decide per column: one out-of-line string must not disable fixed-width
	// or inline-string copies for the rest of the build tuple.
	firstBatch, _ := ctr.locateBuildRow(rightRows[0])
	lastBatch, _ := ctr.locateBuildRow(rightRows[matched-1])
	if matched >= 8 && firstBatch != lastBatch {
		var srcs [hashmap.UnitLimit]*vector.Vector
		// Probe outputs are already copied; reuse their selection scratch for
		// build-local ordinals instead of allocating another per-chunk array.
		selections := leftRows[:matched]
		if ctr.mp.HasBatchRowEnds() {
			for i, row := range rightRows[:matched] {
				rightRows[i], selections[i] = ctr.mp.LocateBatchRow(row)
			}
		} else {
			for i, row := range rightRows[:matched] {
				rightRows[i], selections[i] = locateStandardBuildRow(row)
			}
		}
		for j, rp := range hashJoin.ResultCols {
			if rp.Rel == 0 {
				continue
			}
			if sources := ctr.mp.ColumnSources(int(rp.Pos)); sources != nil {
				if err := ctr.resBat.Vecs[j].UnionFromSources(sources, rightRows[:matched], selections, resMP); err != nil {
					return 0, err
				}
				continue
			}
			for i := range matched {
				srcs[i] = ctr.rightBats[rightRows[i]].Vecs[rp.Pos]
			}
			if err := ctr.resBat.Vecs[j].UnionRowsFrom(srcs[:matched], selections, resMP); err != nil {
				return 0, err
			}
		}
		return matched, nil
	}
	// Only consecutive rows from the same build batch can share a Union call:
	// grouping all matches by batch would reorder the result stream.
	for start := 0; start < matched; {
		batchIdx, row := ctr.locateBuildRow(rightRows[start])
		batchStart := rightRows[start] - row
		batchRows := ctr.buildBatchRows(batchIdx)
		rightRows[start] = row
		end := start + 1
		for end < matched {
			nextRow := rightRows[end] - batchStart
			if uint64(nextRow) >= batchRows {
				break
			}
			rightRows[end] = nextRow
			end++
		}
		for j, rp := range hashJoin.ResultCols {
			if rp.Rel != 0 {
				src := ctr.rightBats[batchIdx].Vecs[rp.Pos]
				var err error
				if end-start == 1 {
					err = ctr.resBat.Vecs[j].UnionOne(src, rightRows[start], resMP)
				} else {
					err = ctr.resBat.Vecs[j].Union(src, rightRows[start:end], resMP)
				}
				if err != nil {
					return 0, err
				}
			}
		}
		start = end
	}
	return matched, nil
}

func (ctr *container) evalNonEqCondition(bat *batch.Batch, row int64, proc *process.Process, idx1, idx2 int64) (bool, error) {
	err := colexec.SetJoinBatchValues(ctr.joinBats[0], bat, row, 1, ctr.cfs1)
	if err != nil {
		return false, err
	}

	err = colexec.SetJoinBatchValues(ctr.joinBats[1], ctr.rightBats[idx1], idx2, 1, ctr.cfs2)
	if err != nil {
		return false, err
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

func (hashJoin *HashJoin) resetResultBat(proc *process.Process) error {
	resultMP, err := hashJoin.resultMP(proc)
	if err != nil {
		return err
	}
	ctr := &hashJoin.ctr
	if ctr.resBat != nil {
		ctr.resBat.CleanOnlyData()
		for i := range ctr.resBat.Vecs {
			ctr.resBat.Vecs[i].SetClass(vector.FLAT)
			ctr.resBat.Vecs[i].SetLength(0)
		}
	} else {
		ctr.resBat = batch.NewWithSize(len(hashJoin.ResultCols))
		ctr.resBatMP = resultMP
		ctr.outputRowLimit = colexec.DefaultBatchSize

		for i, rp := range hashJoin.ResultCols {
			switch rp.Rel {
			case 0:
				ctr.resBat.Vecs[i] = vector.NewVec(hashJoin.LeftTypes[rp.Pos], resultMP)
			case 1:
				ctr.resBat.Vecs[i] = vector.NewVec(hashJoin.RightTypes[rp.Pos], resultMP)
			case -1:
				ctr.resBat.Vecs[i] = vector.NewVec(types.T_bool.ToType(), resultMP)
			}
			if !hashJoin.IsShuffle {
				if width := ctr.resBat.Vecs[i].GetType().TypeSize(); width > 0 {
					ctr.outputRowLimit = max(1, min(ctr.outputRowLimit, int(mpool.MaxAllocationSize()/int64(width))))
				}
			}
		}
	}
	return nil
}

// SetMayHoldRows implements vm.RowHolder. An inner join on keys alone returns the
// matches of each probe row in the order of these rows, and it reads them all or, if
// the build side is empty, none. Its own batches would be large with wide columns of the
// build side, or with those of another join below.
func (hashJoin *HashJoin) SetMayHoldRows(allowed bool) {
	vm.SetChildMayHoldRows(hashJoin, 0, allowed && hashJoin.IsInner() && hashJoin.NonEqCond == nil &&
		len(hashJoin.EqConds) > 0 && fixedColumns(hashJoin.EqConds[0]) && colexec.NarrowRows(hashJoin.RightTypes) &&
		!joinBelow(hashJoin))
}

// joinBelow reports whether the rows of op come from another hash join of its pipeline.
func joinBelow(op vm.Operator) bool {
	for op.GetOperatorBase().NumChildren() > 0 {
		op = op.GetOperatorBase().GetChildren(0)
		if _, ok := op.(*HashJoin); ok {
			return true
		}
	}
	return false
}

// fixedColumns reports whether the keys are plain columns of a fixed width.
func fixedColumns(keys []*plan.Expr) bool {
	return colexec.PlainColumns(keys) && !slices.ContainsFunc(keys, func(key *plan.Expr) bool {
		return types.T(key.Typ.Id).ToType().IsVarlen()
	})
}

// Choose once. A single chunk would pay for selection without reusing
// the scratch allocated by the first Find. Spilled buckets stay generic.
func (ctr *container) newProbeIterator(hashJoin *HashJoin) hashmap.Iterator {
	it := ctr.mp.NewIterator()
	if len(ctr.eqCondVecs) == 2 && ctr.leftBat.RowCount() > hashmap.UnitLimit && ctr.spillEngine == nil &&
		hashJoin.ProbesBuildKeyOnly() && !hashJoin.NullAwareOuter && !hashJoin.NullAwareList {
		return hashmap.WithInt64PairLookup(it, ctr.eqCondVecs)
	}
	return it
}
