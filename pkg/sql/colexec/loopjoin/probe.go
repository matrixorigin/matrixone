// Copyright 2026 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (ctr *container) unmatchedRowBytes(
	ap *LoopJoin,
	inBat *batch.Batch,
	probeRow int,
) int {
	size := 0
	for i, rp := range ap.ResultCols {
		if rp.Rel == 0 {
			size += vectorLogicalRowBytes(inBat.Vecs[rp.Pos], probeRow)
		} else {
			// NULL right columns and MARK booleans still occupy one fixed-width
			// slot in Batch.Size().
			size += ctr.resBat.Vecs[i].GetType().TypeSize()
		}
	}
	return size
}

func (ctr *container) appendJoinedRow(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	buildRow int,
) error {
	for k, rp := range ap.ResultCols {
		switch rp.Rel {
		case 0:
			if err := ctr.resBat.Vecs[k].UnionOne(
				inBat.Vecs[rp.Pos], int64(probeRow), proc.Mp()); err != nil {
				return err
			}
		case 1:
			if err := ctr.resBat.Vecs[k].UnionOne(
				buildBat.Vecs[rp.Pos], int64(buildRow), proc.Mp()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (ctr *container) admittedJoinedRows(
	ap *LoopJoin,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	start int,
	currentRows int,
) int {
	usedBytes := ctr.resBat.Size()
	count := 0
	for row := start; row < buildBat.RowCount(); row++ {
		rowBytes := ctr.joinedRowBytes(ap, inBat, probeRow, buildBat, row)
		if !ctr.canAppendRow(currentRows+count, usedBytes, rowBytes) {
			break
		}
		usedBytes += rowBytes
		count++
	}
	return count
}

func (ctr *container) appendJoinedRange(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	start int,
	count int,
) error {
	for k, rp := range ap.ResultCols {
		switch rp.Rel {
		case 0:
			if err := ctr.resBat.Vecs[k].UnionMulti(
				inBat.Vecs[rp.Pos], int64(probeRow), count, proc.Mp()); err != nil {
				return err
			}
		case 1:
			if err := ctr.resBat.Vecs[k].UnionBatch(
				buildBat.Vecs[rp.Pos], int64(start), count, nil, proc.Mp()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (ctr *container) appendUnmatchedRow(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
) error {
	for k, rp := range ap.ResultCols {
		if rp.Rel == 0 {
			if err := ctr.resBat.Vecs[k].UnionOne(
				inBat.Vecs[rp.Pos], int64(probeRow), proc.Mp()); err != nil {
				return err
			}
		} else if err := ctr.resBat.Vecs[k].UnionNull(proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

func (ctr *container) appendMarkRow(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	value bool,
	isNull bool,
) error {
	for k, rp := range ap.ResultCols {
		if rp.Rel == 0 {
			if err := ctr.resBat.Vecs[k].UnionOne(
				inBat.Vecs[rp.Pos], int64(probeRow), proc.Mp()); err != nil {
				return err
			}
		} else if err := vector.AppendFixed(
			ctr.resBat.Vecs[k], value, isNull, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

func (ctr *container) evalConditionWindow(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	start int,
) (vec *vector.Vector, window *batch.Batch, end int, err error) {
	if err, canceled := vm.CancelCheck(proc); canceled {
		return nil, nil, 0, err
	}
	end = min(start+conditionWindowRowLimit(buildBat), buildBat.RowCount())
	conditionInput := buildBat
	if start != 0 || end != buildBat.RowCount() {
		window, err = buildBat.WindowWithAllocation(
			start, end, proc.Mp(), ap.conditionAllocation)
		if err != nil {
			return nil, nil, 0, err
		}
		conditionInput = window
	}
	// Keep a private ownership pointer: an explicit error return clears the
	// named window result before deferred cleanup runs.
	ownedWindow := window
	defer func() {
		if ownedWindow != nil {
			ownedWindow.Clean(proc.Mp())
			window = nil
		}
	}()
	if err = colexec.SetJoinBatchValues(
		ctr.joinBat, inBat, int64(probeRow), end-start, ctr.cfs); err != nil {
		return nil, nil, 0, err
	}
	vec, err = ctr.evalCondition(proc, ctr.joinBat, conditionInput)
	if err != nil {
		return nil, nil, 0, err
	}
	ownedWindow = nil
	return vec, window, end, nil
}

func (ctr *container) evalCondition(proc *process.Process, left, right *batch.Batch) (*vector.Vector, error) {
	vec, err := ctr.expr.Eval(proc, []*batch.Batch{left, right}, nil)
	if err != nil {
		return nil, err
	}
	if err, canceled := vm.CancelCheck(proc); canceled {
		return nil, err
	}
	if !vec.IsConst() && vec.Length() != left.RowCount() {
		return nil, moerr.NewInternalErrorNoCtx("loop join: condition result length mismatch")
	}
	return vec, nil
}

func conditionWindowRowLimit(buildBat *batch.Batch) int {
	// Eight eighth-bytes account for the boolean result byte. A Window borrows
	// vector data/area, but each source null/grouping bitmap that is present may
	// need one additional bit per row.
	eighthBytesPerRow := 8
	for _, vec := range buildBat.Vecs {
		if vec.HasNull() {
			eighthBytesPerRow++
		}
		if vec.HasGrouping() {
			eighthBytesPerRow++
		}
	}
	byBytes := loopJoinConditionWindowByteLimit * 8 / eighthBytesPerRow
	return max(1, min(loopJoinConditionMaxWindowRows, byBytes))
}

func (ctr *container) conditionResult(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	buildBatch int,
	start int,
) (*vector.Vector, int, error) {
	if ctr.condVec != nil {
		if ctr.condProbeIdx != probeRow || ctr.condBatIdx != buildBatch ||
			start < ctr.condStart || start >= ctr.condEnd {
			return nil, 0, moerr.NewInternalErrorNoCtx(
				"loop join: stale condition resume state")
		}
		return ctr.condVec, ctr.condEnd, nil
	}
	vec, window, end, err := ctr.evalConditionWindow(
		ap, proc, inBat, probeRow, buildBat, start)
	if err != nil {
		return nil, 0, err
	}
	ctr.condVec = vec
	ctr.condProbeIdx = probeRow
	ctr.condBatIdx = buildBatch
	ctr.condStart = start
	ctr.condEnd = end
	ctr.condWindow = window
	ctr.condWindowMP = proc.Mp()
	return vec, end, nil
}

// Callers construct the reader once per condition window; it allocates.
func conditionMatchAt(values vector.FunctionParameterWrapper[bool], row int) (match, isNull bool) {
	value, null := values.GetValue(uint64(row))
	return !null && value, null
}

// scanProbeMatches is used by joins whose output cardinality is at most one
// row per probe row. Because it does not yield midway, every condition pair is
// evaluated once and SINGLE can validate the complete build before publishing
// any result row.
func (ctr *container) scanProbeMatches(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	mpbat []*batch.Batch,
	stopAfter int,
) (matchCount int, firstBatch int, firstRow int, hasNull bool, err error) {
	if ctr.probeScanValid {
		if ctr.probeScanIdx != probeRow {
			return 0, -1, -1, false, moerr.NewInternalErrorNoCtx(
				"loop join: stale bounded probe scan state")
		}
		return ctr.probeScanMatches,
			ctr.probeScanFirstBatch,
			ctr.probeScanFirstRow,
			ctr.probeScanHasNull,
			nil
	}
	var memo *singleProbeWitness
	if ctr.singleProbeMemo != nil {
		memo = ctr.singleProbeMemo.slot(inBat, probeRow, proc.Mp(), ap.allocationAccount)
	}
	defer func() {
		if err == nil {
			if memo != nil && !memo.valid && matchCount <= 1 {
				*memo = singleProbeWitness{valid: true, matches: matchCount, batch: firstBatch, row: firstRow}
			}
			ctr.probeScanValid = true
			ctr.probeScanIdx = probeRow
			ctr.probeScanMatches = matchCount
			ctr.probeScanFirstBatch = firstBatch
			ctr.probeScanFirstRow = firstRow
			ctr.probeScanHasNull = hasNull
		}
	}()
	if memo != nil && memo.valid {
		return memo.matches, memo.batch, memo.row, false, nil
	}
	firstBatch, firstRow = -1, -1
	key := int(ap.SingleDistinctKey) - 1
	var firstKey keycodec.GroupValue
	recordMatch := func(bat *batch.Batch, batchIndex, row int) bool {
		if key >= 0 && firstBatch >= 0 && firstKey.Equal(bat.Vecs[key], row) {
			return false
		}
		matchCount++
		if firstBatch < 0 {
			firstBatch, firstRow = batchIndex, row
			if key >= 0 {
				firstKey = keycodec.ReadGroupValue(bat.Vecs[key], row)
			}
		}
		return stopAfter > 0 && matchCount >= stopAfter
	}
	for idx, bat := range mpbat {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return 0, -1, -1, false, err
		}
		if ctr.expr == nil {
			for row := 0; row < bat.RowCount(); row++ {
				if recordMatch(bat, idx, row) {
					return
				}
			}
			continue
		}

		for start := 0; start < bat.RowCount(); {
			if err, canceled := vm.CancelCheck(proc); canceled {
				return 0, -1, -1, false, err
			}
			var vec *vector.Vector
			var window *batch.Batch
			var end int
			vec, window, end, err = ctr.evalConditionWindow(
				ap, proc, inBat, probeRow, bat, start)
			if err != nil {
				return
			}
			stop := false
			values := vector.GenerateFunctionFixedTypeParameter[bool](vec)
			for row := start; row < end; row++ {
				match, null := conditionMatchAt(values, row-start)
				hasNull = hasNull || null
				if match && recordMatch(bat, idx, row) {
					stop = true
					break
				}
			}
			if window != nil {
				window.Clean(proc.Mp())
			}
			if stop {
				return
			}
			start = end
		}
	}
	return
}

func (ctr *container) yieldProbe(
	result *vm.CallResult,
	rows, probeRow, buildBatch, buildRow int,
	matched bool,
) {
	ctr.probeIdx = probeRow
	ctr.batIdx = buildBatch
	ctr.batRowIdx = buildRow
	ctr.probeMatched = matched
	ctr.resBat.SetRowCount(rows)
	result.Batch = ctr.resBat
}

// A one-row build turns a membership test into a filter. Only batch
// direct comparisons: a fallible or volatile expression must preserve
// the original per-row evaluation order.
func batchComparison(expr *plan.Expr) bool {
	f := expr.GetF()
	if id, _ := function.DecodeOverloadID(f.GetFunc().GetObj()); id == function.ISTRUE && len(f.Args) == 1 {
		f = f.Args[0].GetF()
	}
	if f.GetFunc() == nil || len(f.Args) != 2 {
		return false
	}
	id, overload := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.EQUAL, function.NOT_EQUAL, function.LESS_THAN, function.LESS_EQUAL,
		function.GREAT_THAN, function.GREAT_EQUAL:
	default:
		return false
	}
	if overload != 0 {
		return false
	}
	a, b := f.Args[0], f.Args[1]
	left, right := a.GetCol(), b.GetCol()
	if left == nil || right == nil {
		return false
	}
	if left.RelPos == 1 {
		left, right = right, left
	}
	return left.RelPos == 0 && right.RelPos == 1 &&
		a.Typ.Id == b.Typ.Id && a.Typ.Scale == b.Typ.Scale && types.T(a.Typ.Id).ToType().IsNumericOrTemporal()
}

// Check the worst case (every probe row survives) before evaluating
// the predicate. A partial batch must use the resumable path.
func (ctr *container) canBatchMembership(ap *LoopJoin) bool {
	n := ctr.inBat.RowCount()
	if ctr.probeIdx != 0 || n <= 1 || n > colexec.DefaultBatchSize || ctr.expr == nil ||
		(ap.JoinType != plan.Node_SEMI && ap.JoinType != plan.Node_ANTI && ap.JoinType != plan.Node_MARK) ||
		!batchComparison(ap.NonEqCond) {
		return false
	}
	// Use the same logical payload as Batch.Size and canAppendRow.
	// Vector allocations, including bitmaps, are charged separately.
	remaining := int64(ctr.resultBatchByteLimit)
	for i, col := range ap.ResultCols {
		if col.Rel == 0 {
			src := ctr.inBat.Vecs[col.Pos]
			size := src.WindowSize(0, n)
			// A whole copy may include area left by an overwrite.
			if src.CanCopyWholeVarlenaArea() && int64(src.Size()) > size {
				return false
			}
			remaining -= size
		} else {
			remaining -= int64(n) * int64(ctr.resBat.Vecs[i].GetType().TypeSize())
		}
		if remaining < 0 {
			return false
		}
	}
	return true
}

func (ctr *container) probeSingleton(ap *LoopJoin, proc *process.Process, build *batch.Batch, result *vm.CallResult) error {
	// Broadcast only private vector headers. The build may be shared by
	// multiple probes and must retain its original length and class.
	right, err := build.WindowWithAllocation(0, 1, proc.Mp(), ap.conditionAllocation)
	if err != nil {
		return err
	}
	defer right.Clean(proc.Mp())
	n := ctr.inBat.RowCount()
	for _, v := range right.Vecs {
		v.ToConst()
		v.SetLength(n)
	}
	right.SetRowCount(n)
	cond, err := ctr.evalCondition(proc, ctr.inBat, right)
	if err != nil {
		return err
	}

	rows := n
	var flags []uint8
	if ap.JoinType != plan.Node_MARK {
		var keep [colexec.DefaultBatchSize]uint8
		values := vector.GenerateFunctionFixedTypeParameter[bool](cond)
		rows = 0
		for i := 0; i < n; i++ {
			match, _ := conditionMatchAt(values, i)
			if match == (ap.JoinType == plan.Node_SEMI) {
				keep[i] = 1
				rows++
			}
		}
		if rows < n {
			flags = keep[:n]
		}
	}
	for i, rp := range ap.ResultCols {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return err
		}
		src := cond
		if rp.Rel == 0 {
			src = ctr.inBat.Vecs[rp.Pos]
		}
		if err := ctr.resBat.Vecs[i].UnionBatch(src, 0, n, flags, proc.Mp()); err != nil {
			return err
		}
	}
	ctr.resBat.SetRowCount(rows)
	result.Batch = ctr.resBat
	ctr.inBat = nil
	return nil
}

func (ctr *container) probe(
	ap *LoopJoin,
	proc *process.Process,
	result *vm.CallResult,
) (err error) {
	defer func() {
		if err != nil {
			ctr.clearProbeResume()
		}
	}()

	inbat := ctr.inBat
	mpbat := ctr.mp.GetBatches()
	if len(mpbat) == 1 && mpbat[0].RowCount() == 1 && ctr.canBatchMembership(ap) {
		return ctr.probeSingleton(ap, proc, mpbat[0], result)
	}
	if ap.SingleDistinctKey > 0 && !ctr.singleProbeMemoChecked && inbat.RowCount() > 1 {
		ctr.singleProbeMemoChecked = true
		ctr.singleProbeMemo = newSingleProbeMemo(ap, proc, inbat.RowCount())
	}
	if ctr.joinBat == nil {
		ctr.joinBat, ctr.cfs = colexec.NewJoinBatch(inbat, proc.Mp())
	}

	startRow := ctr.probeIdx
	var marks []markProbeSlot
	if ap.JoinType == plan.Node_MARK {
		marks, err = ctr.indexMarkProbe(ap, proc, mpbat)
		if err != nil {
			return err
		}
		if marks != nil {
			defer mpool.FreeSlice(proc.Mp(), marks)
		}
	}

	rowCountIncrease := 0
	for i := ctr.probeIdx; i < inbat.RowCount(); i++ {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return err
		}
		if ctr.resultBatchFull(rowCountIncrease) {
			ctr.yieldProbe(result, rowCountIncrease, i, 0, 0, false)
			return nil
		}

		switch ap.JoinType {
		case plan.Node_MARK:
			var matched, unknown bool
			if marks != nil {
				offset := i - startRow
				// marks has an extra slot for one-based group IDs.
				// Yield even if a few bytes remain. Scanning the next
				// row would cache its result and prevent indexing the
				// next window.
				if offset == len(marks)-1 {
					ctr.yieldProbe(result, rowCountIncrease, i, 0, 0, false)
					return nil
				}
				matched = marks[marks[offset].group].found
			} else {
				matches, _, _, hasNull, scanErr := ctr.scanProbeMatches(
					ap, proc, inbat, i, mpbat, 1)
				if scanErr != nil {
					return scanErr
				}
				matched, unknown = matches > 0, matches == 0 && hasNull
			}
			rowBytes := ctr.unmatchedRowBytes(ap, inbat, i)
			if !ctr.canAppendRow(rowCountIncrease, ctr.resBat.Size(), rowBytes) {
				ctr.yieldProbe(result, rowCountIncrease, i, 0, 0, false)
				return nil
			}
			if err = ctr.appendMarkRow(
				ap, proc, inbat, i, matched, unknown); err != nil {
				return err
			}
			rowCountIncrease++

		case plan.Node_SEMI, plan.Node_ANTI:
			matches, _, _, _, scanErr := ctr.scanProbeMatches(
				ap, proc, inbat, i, mpbat, 1)
			if scanErr != nil {
				return scanErr
			}
			emit := ap.JoinType == plan.Node_SEMI && matches > 0 ||
				ap.JoinType == plan.Node_ANTI && matches == 0
			if !emit {
				break
			}
			rowBytes := ctr.unmatchedRowBytes(ap, inbat, i)
			if !ctr.canAppendRow(rowCountIncrease, ctr.resBat.Size(), rowBytes) {
				ctr.yieldProbe(result, rowCountIncrease, i, 0, 0, false)
				return nil
			}
			if err = ctr.appendUnmatchedRow(ap, proc, inbat, i); err != nil {
				return err
			}
			rowCountIncrease++

		case plan.Node_SINGLE:
			matches, firstBatch, firstRow, _, scanErr := ctr.scanProbeMatches(
				ap, proc, inbat, i, mpbat, 2)
			if scanErr != nil {
				return scanErr
			}
			if matches > 1 {
				return moerr.NewErrSubqueryNo1Row(proc.Ctx)
			}
			rowBytes := ctr.unmatchedRowBytes(ap, inbat, i)
			if matches == 1 {
				rowBytes = ctr.joinedRowBytes(
					ap, inbat, i, mpbat[firstBatch], firstRow)
			}
			if !ctr.canAppendRow(rowCountIncrease, ctr.resBat.Size(), rowBytes) {
				ctr.yieldProbe(result, rowCountIncrease, i, 0, 0, false)
				return nil
			}
			if matches == 1 {
				err = ctr.appendJoinedRow(
					ap, proc, inbat, i, mpbat[firstBatch], firstRow)
			} else {
				err = ctr.appendUnmatchedRow(ap, proc, inbat, i)
			}
			if err != nil {
				return err
			}
			rowCountIncrease++

		case plan.Node_INNER, plan.Node_LEFT, plan.Node_OUTER:
			matched := ctr.probeMatched
			for idx := ctr.batIdx; idx < len(mpbat); idx++ {
				if err, canceled := vm.CancelCheck(proc); canceled {
					return err
				}
				bat := mpbat[idx]
				start := 0
				if idx == ctr.batIdx {
					start = ctr.batRowIdx
				}
				if ctr.resultBatchFull(rowCountIncrease) {
					ctr.yieldProbe(
						result, rowCountIncrease, i, idx, start, matched)
					return nil
				}

				if ctr.expr != nil {
					for row := start; row < bat.RowCount(); {
						if err, canceled := vm.CancelCheck(proc); canceled {
							return err
						}
						if ctr.resultBatchFull(rowCountIncrease) {
							ctr.yieldProbe(
								result, rowCountIncrease, i, idx, row, matched)
							return nil
						}
						vec, windowEnd, evalErr := ctr.conditionResult(
							ap, proc, inbat, i, bat, idx, row)
						if evalErr != nil {
							return evalErr
						}
						windowStart := ctr.condStart
						values := vector.GenerateFunctionFixedTypeParameter[bool](vec)
						for ; row < windowEnd; row++ {
							match, _ := conditionMatchAt(values, row-windowStart)
							if !match {
								continue
							}
							rowBytes := ctr.joinedRowBytes(
								ap, inbat, i, bat, row)
							if !ctr.canAppendRow(
								rowCountIncrease, ctr.resBat.Size(), rowBytes) {
								ctr.yieldProbe(
									result, rowCountIncrease, i, idx, row, matched)
								return nil
							}
							if err = ctr.appendJoinedRow(
								ap, proc, inbat, i, bat, row); err != nil {
								return err
							}
							matched = true
							rowCountIncrease++
							if ap.JoinType == plan.Node_OUTER {
								ctr.rightRowsMatched.Add(
									ctr.rightBatchOffset[idx] + uint64(row))
							}
						}
						ctr.clearConditionResult()
					}
				} else {
					admitted := ctr.admittedJoinedRows(
						ap, inbat, i, bat, start, rowCountIncrease)
					if admitted == 0 && start < bat.RowCount() {
						ctr.yieldProbe(
							result, rowCountIncrease, i, idx, start, matched)
						return nil
					}
					if admitted > 0 {
						if err = ctr.appendJoinedRange(
							ap, proc, inbat, i, bat, start, admitted); err != nil {
							return err
						}
						matched = true
						rowCountIncrease += admitted
						if ap.JoinType == plan.Node_OUTER {
							base := ctr.rightBatchOffset[idx] + uint64(start)
							ctr.rightRowsMatched.AddRange(
								base, base+uint64(admitted))
						}
					}
					if start+admitted < bat.RowCount() {
						ctr.yieldProbe(
							result, rowCountIncrease, i, idx,
							start+admitted, matched)
						return nil
					}
				}
				ctr.batIdx = idx + 1
				ctr.batRowIdx = 0
				ctr.probeMatched = matched
			}

			if !matched &&
				(ap.JoinType == plan.Node_LEFT || ap.JoinType == plan.Node_OUTER) {
				rowBytes := ctr.unmatchedRowBytes(ap, inbat, i)
				if !ctr.canAppendRow(
					rowCountIncrease, ctr.resBat.Size(), rowBytes) {
					ctr.yieldProbe(
						result, rowCountIncrease, i, len(mpbat), 0, false)
					return nil
				}
				if err = ctr.appendUnmatchedRow(ap, proc, inbat, i); err != nil {
					return err
				}
				rowCountIncrease++
			}
		}

		ctr.probeIdx = i + 1
		ctr.batIdx = 0
		ctr.batRowIdx = 0
		ctr.clearProbeResume()
	}

	ctr.inBat = nil
	ctr.probeIdx = 0
	ctr.resBat.SetRowCount(rowCountIncrease)
	result.Batch = ctr.resBat
	return nil
}
