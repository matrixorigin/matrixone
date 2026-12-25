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
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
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
	resMP, err := ap.resultMP(proc)
	if err != nil {
		return err
	}
	for k, rp := range ap.ResultCols {
		switch rp.Rel {
		case 0:
			if err := ctr.resBat.Vecs[k].UnionOne(
				inBat.Vecs[rp.Pos], int64(probeRow), resMP); err != nil {
				return err
			}
		case 1:
			if err := ctr.resBat.Vecs[k].UnionOne(
				buildBat.Vecs[rp.Pos], int64(buildRow), resMP); err != nil {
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

// admittedConditionedInnerRun returns the admitted match prefix and the next
// row to process. A nonmatch is consumed; an unadmitted match remains at next.
func (ctr *container) admittedConditionedInnerRun(
	ap *LoopJoin,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	matcher conditionMatcher,
	windowStart, windowEnd, start, currentRows int,
) (admitted, matches, next int) {
	usedBytes := 0
	for next = start; next < windowEnd; next++ {
		match, _ := matcher.matchAt(next - windowStart)
		if !match {
			next++
			break
		}
		if matches == 0 {
			usedBytes = ctr.resBat.Size()
		}
		matches++
		rowBytes := ctr.joinedRowBytes(ap, inBat, probeRow, buildBat, next)
		if !ctr.canAppendRow(currentRows+admitted, usedBytes, rowBytes) {
			break
		}
		usedBytes += rowBytes
		admitted++
	}
	return admitted, matches, next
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
	resMP, err := ap.resultMP(proc)
	if err != nil {
		return err
	}
	if ctr.buildCopyBatch != buildBat || ctr.buildCopy == nil {
		ctr.buildCopy = vector.GetUnionBatchFunction(buildBat.Vecs)
		ctr.buildCopyBatch = buildBat
	}
	for k, rp := range ap.ResultCols {
		switch rp.Rel {
		case 0:
			if err := ctr.probeCopy(ctr.resBat.Vecs[k],
				inBat.Vecs[rp.Pos], int64(probeRow), count, resMP); err != nil {
				return err
			}
		case 1:
			if err := ctr.buildCopy(ctr.resBat.Vecs[k],
				buildBat.Vecs[rp.Pos], int64(start), count, nil, resMP); err != nil {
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
	resMP, err := ap.resultMP(proc)
	if err != nil {
		return err
	}
	for k, rp := range ap.ResultCols {
		if rp.Rel == 0 {
			if err := ctr.resBat.Vecs[k].UnionOne(
				inBat.Vecs[rp.Pos], int64(probeRow), resMP); err != nil {
				return err
			}
		} else if err := ctr.resBat.Vecs[k].UnionNull(resMP); err != nil {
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
	resMP, err := ap.resultMP(proc)
	if err != nil {
		return err
	}
	for k, rp := range ap.ResultCols {
		if rp.Rel == 0 {
			if err := ctr.resBat.Vecs[k].UnionOne(
				inBat.Vecs[rp.Pos], int64(probeRow), resMP); err != nil {
				return err
			}
		} else if err := vector.AppendFixed(
			ctr.resBat.Vecs[k], value, isNull, resMP); err != nil {
			return err
		}
	}
	return nil
}

// conditionProbeColumns returns the probe slots referenced by expression shapes
// whose complete column closure is known. Other shapes use full staging.
func conditionProbeColumns(expr *plan.Expr, probeColumns, buildColumns int) ([]int, bool) {
	if expr == nil {
		return nil, false
	}
	refs := make(map[int]struct{})
	var visit func(*plan.Expr) bool
	visit = func(current *plan.Expr) bool {
		if current == nil {
			return false
		}
		switch node := current.Expr.(type) {
		case *plan.Expr_Col:
			if node.Col == nil {
				return false
			}
			pos := int(node.Col.ColPos)
			switch node.Col.RelPos {
			case 0:
				if pos < 0 || pos >= probeColumns {
					return false
				}
				refs[pos] = struct{}{}
			case 1:
				if pos < 0 || pos >= buildColumns {
					return false
				}
			default:
				return false
			}
			return true
		case *plan.Expr_Lit:
			return node.Lit != nil
		case *plan.Expr_P:
			return node.P != nil
		case *plan.Expr_V:
			return node.V != nil
		case *plan.Expr_T:
			return node.T != nil
		case *plan.Expr_F:
			if node.F == nil {
				return false
			}
			for _, arg := range node.F.Args {
				if !visit(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_List:
			if node.List == nil {
				return false
			}
			for _, item := range node.List.List {
				if !visit(item) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !visit(expr) {
		return nil, false
	}
	columns := make([]int, 0, len(refs))
	for pos := range refs {
		columns = append(columns, pos)
	}
	sort.Ints(columns)
	return columns, true
}

func (ctr *container) setConditionBatchValues(inBat *batch.Batch, probeRow int, length int) error {
	selective := ctr.conditionProbeCols != nil &&
		len(ctr.joinBat.Vecs) == len(inBat.Vecs) && len(ctr.cfs) == len(inBat.Vecs)
	if selective {
		for _, pos := range ctr.conditionProbeCols {
			if pos < 0 || pos >= len(inBat.Vecs) {
				selective = false
				break
			}
		}
	}
	if !selective {
		return colexec.SetJoinBatchValues(
			ctr.joinBat, inBat, int64(probeRow), length, ctr.cfs)
	}
	for _, pos := range ctr.conditionProbeCols {
		if err := ctr.cfs[pos](
			ctr.joinBat.Vecs[pos], inBat.Vecs[pos], int64(probeRow), length); err != nil {
			return err
		}
	}
	ctr.joinBat.SetRowCount(length)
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
	if ap.PairCondition != nil {
		vec, err = ap.PairCondition(proc, inBat, probeRow, buildBat, start)
		if err != nil {
			return nil, nil, 0, err
		}
		if err, canceled := vm.CancelCheck(proc); canceled {
			return nil, nil, 0, err
		}
		return vec, nil, start + 1, nil
	}
	end = min(start+conditionWindowRowLimit(buildBat), buildBat.RowCount())
	conditionInput := buildBat
	if start != 0 || end != buildBat.RowCount() {
		window, err = buildBat.Window(start, end)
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
			ownedWindow.FreeWindow()
			window = nil
		}
	}()
	if err = ctr.setConditionBatchValues(inBat, probeRow, end-start); err != nil {
		return nil, nil, 0, err
	}
	vec, err = ctr.expr.Eval(
		proc, []*batch.Batch{ctr.joinBat, conditionInput}, nil)
	if err != nil {
		return nil, nil, 0, err
	}
	if err, canceled := vm.CancelCheck(proc); canceled {
		return nil, nil, 0, err
	}
	if !vec.IsConst() && vec.Length() != end-start {
		return nil, nil, 0, moerr.NewInternalErrorNoCtx(
			"loop join: condition result length mismatch")
	}
	ownedWindow = nil
	return vec, window, end, nil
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
	}
	byBytes := loopJoinConditionWindowByteLimit * 8 / eighthBytesPerRow
	return max(1, min(loopJoinConditionMaxWindowRows, byBytes))
}

type conditionMatcher struct {
	values    []bool
	nulls     *bitmap.Bitmap
	isConst   bool
	constVal  bool
	constNull bool
}

func newConditionMatcher(vec *vector.Vector) conditionMatcher {
	if vec.IsConstNull() {
		return conditionMatcher{isConst: true, constNull: true}
	}
	if vec.IsConst() {
		return conditionMatcher{
			isConst:  true,
			constVal: vector.MustFixedColWithTypeCheck[bool](vec)[0],
		}
	}
	var nulls *bitmap.Bitmap
	if nsp := vec.GetNulls(); !nsp.IsEmpty() {
		nulls = nsp.GetBitmap()
	}
	return conditionMatcher{
		values: vector.MustFixedColWithTypeCheck[bool](vec),
		nulls:  nulls,
	}
}

func (m conditionMatcher) matchAt(row int) (match, isNull bool) {
	if m.isConst {
		return m.constVal, m.constNull
	}
	if m.nulls != nil && m.nulls.Contains(uint64(row)) {
		return false, true
	}
	return m.values[row], false
}

func (ctr *container) conditionResult(
	ap *LoopJoin,
	proc *process.Process,
	inBat *batch.Batch,
	probeRow int,
	buildBat *batch.Batch,
	buildBatch int,
	start int,
) (conditionMatcher, int, bool, error) {
	if ctr.condVec != nil {
		if ctr.condProbeIdx != probeRow || ctr.condBatIdx != buildBatch ||
			start < ctr.condStart || start >= ctr.condEnd {
			return conditionMatcher{}, 0, false, moerr.NewInternalErrorNoCtx(
				"loop join: stale condition resume state")
		}
		return ctr.condMatcher, ctr.condEnd, true, nil
	}
	vec, window, end, err := ctr.evalConditionWindow(
		ap, proc, inBat, probeRow, buildBat, start)
	if err != nil {
		return conditionMatcher{}, 0, false, err
	}
	if vec == nil {
		return conditionMatcher{}, 0, false, nil
	}
	ctr.condWindow = window
	ctr.condWindowMP = proc.Mp()
	matcher := newConditionMatcher(vec)
	ctr.condVec = vec
	ctr.condMatcher = matcher
	ctr.condProbeIdx = probeRow
	ctr.condBatIdx = buildBatch
	ctr.condStart = start
	ctr.condEnd = end
	return matcher, end, true, nil
}

// scanProbeMatches preserves both the scan cursor and its summary across a
// predicate suspension. SINGLE validates the second match before publishing.
func (ctr *container) scanProbeMatches(
	ap *LoopJoin, proc *process.Process, inBat *batch.Batch, probeRow int,
	mpbat []*batch.Batch, stopAfter int,
) (matchCount int, firstBatch int, firstRow int, hasNull bool, err error) {
	if ctr.probeScanStarted && ctr.probeScanIdx != probeRow {
		return 0, -1, -1, false, moerr.NewInternalErrorNoCtx("loop join: stale bounded probe scan state")
	}
	if !ctr.probeScanStarted {
		ctr.probeScanStarted = true
		ctr.probeScanIdx = probeRow
		ctr.probeScanFirstBatch, ctr.probeScanFirstRow = -1, -1
	}
	matchCount, firstBatch, firstRow, hasNull = ctr.probeScanMatches, ctr.probeScanFirstBatch, ctr.probeScanFirstRow, ctr.probeScanHasNull
	if ctr.probeScanValid {
		return
	}
	defer func() {
		if err == nil {
			ctr.probeScanMatches, ctr.probeScanFirstBatch, ctr.probeScanFirstRow, ctr.probeScanHasNull = matchCount, firstBatch, firstRow, hasNull
		}
	}()
	for idx := ctr.probeScanBatch; idx < len(mpbat); idx++ {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return 0, -1, -1, false, err
		}
		bat := mpbat[idx]
		start := ctr.probeScanRow
		for start < bat.RowCount() {
			if err, canceled := vm.CancelCheck(proc); canceled {
				return 0, -1, -1, false, err
			}
			end := bat.RowCount()
			matcher := conditionMatcher{isConst: true, constVal: true}
			if ctr.expr != nil || ap.PairCondition != nil {
				var ready bool
				matcher, end, ready, err = ctr.conditionResult(ap, proc, inBat, probeRow, bat, idx, start)
				if err != nil {
					return
				}
				if !ready {
					ctr.conditionPending = true
					ctr.probeScanBatch, ctr.probeScanRow = idx, start
					return
				}
			}
			windowStart := ctr.condStart
			for row := start; row < end; row++ {
				match, null := matcher.matchAt(row - windowStart)
				hasNull = hasNull || null
				if !match {
					continue
				}
				matchCount++
				if firstBatch < 0 {
					firstBatch, firstRow = idx, row
				}
				if stopAfter > 0 && matchCount >= stopAfter {
					ctr.clearConditionResult()
					ctr.probeScanValid = true
					return
				}
			}
			ctr.clearConditionResult()
			start = end
		}
		ctr.probeScanBatch, ctr.probeScanRow = idx+1, 0
	}
	ctr.probeScanValid = true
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

// scalarBuildBatch admits only an unconditional join that repeats one build
// row. Empty build batches do not contribute to that cardinality.
func (ctr *container) scalarBuildBatch(ap *LoopJoin, batches []*batch.Batch) *batch.Batch {
	if ctr.expr != nil || ap.PairCondition != nil ||
		(ap.JoinType != plan.Node_INNER && ap.JoinType != plan.Node_LEFT) {
		return nil
	}
	var scalar *batch.Batch
	for _, bat := range batches {
		if bat.RowCount() == 0 {
			continue
		}
		if bat.RowCount() != 1 || scalar != nil {
			return nil
		}
		scalar = bat
	}
	return scalar
}

func (ctr *container) probeScalarBuild(
	ap *LoopJoin,
	proc *process.Process,
	build *batch.Batch,
	result *vm.CallResult,
) error {
	resMP, err := ap.resultMP(proc)
	if err != nil {
		return err
	}
	inbat := ctr.inBat
	start := ctr.probeIdx
	end := min(start+colexec.DefaultBatchSize, inbat.RowCount())
	used, count := ctr.resBat.Size(), 0
	for row := start; row < end; row++ {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return err
		}
		rowBytes := ctr.joinedRowBytes(ap, inbat, row, build, 0)
		if !ctr.canAppendRow(count, used, rowBytes) {
			break
		}
		used += rowBytes
		count++
	}
	probeCopy := vector.GetUnionBatchFunction(inbat.Vecs)
	buildCopy := vector.GetUnionMultiFunction(build.Vecs)
	for k, rp := range ap.ResultCols {
		if rp.Rel == 0 {
			if err := probeCopy(ctr.resBat.Vecs[k],
				inbat.Vecs[rp.Pos], int64(start), count, nil, resMP); err != nil {
				return err
			}
		} else if rp.Rel == 1 {
			if err := buildCopy(ctr.resBat.Vecs[k],
				build.Vecs[rp.Pos], 0, count, resMP); err != nil {
				return err
			}
		}
	}
	// A failed column copy must not advance the input or publish partial rows.
	ctr.probeIdx = start + count
	if ctr.probeIdx == inbat.RowCount() {
		ctr.inBat = nil
		ctr.clearBulkCopy()
		ctr.probeIdx = 0
	}
	ctr.resBat.SetRowCount(count)
	result.Batch = ctr.resBat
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
			ctr.clearBulkCopy()
		}
	}()

	inbat := ctr.inBat
	mpbat := ctr.mp.GetBatches()
	if scalar := ctr.scalarBuildBatch(ap, mpbat); scalar != nil {
		return ctr.probeScalarBuild(ap, proc, scalar, result)
	}
	if ctr.joinBat == nil {
		ctr.joinBat, ctr.cfs = colexec.NewJoinBatch(inbat, proc.Mp())
	}

	rowCountIncrease := 0
	if ctr.conditionPending {
		rowCountIncrease = ctr.resBat.RowCount()
		ctr.conditionPending = false
	}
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
			matches, _, _, hasNull, scanErr := ctr.scanProbeMatches(
				ap, proc, inbat, i, mpbat, 1)
			if scanErr != nil {
				return scanErr
			}
			if ctr.conditionPending {
				ctr.suspendCondition(result, rowCountIncrease, i, 0, 0, false)
				return nil
			}
			rowBytes := ctr.unmatchedRowBytes(ap, inbat, i)
			if !ctr.canAppendRow(rowCountIncrease, ctr.resBat.Size(), rowBytes) {
				ctr.yieldProbe(result, rowCountIncrease, i, 0, 0, false)
				return nil
			}
			if err = ctr.appendMarkRow(
				ap, proc, inbat, i, matches > 0, matches == 0 && hasNull); err != nil {
				return err
			}
			rowCountIncrease++

		case plan.Node_SEMI, plan.Node_ANTI:
			matches, _, _, hasNull, scanErr := ctr.scanProbeMatches(
				ap, proc, inbat, i, mpbat, 1)
			if scanErr != nil {
				return scanErr
			}
			if ctr.conditionPending {
				ctr.suspendCondition(result, rowCountIncrease, i, 0, 0, false)
				return nil
			}
			emit := ap.JoinType == plan.Node_SEMI && matches > 0 ||
				ap.JoinType == plan.Node_ANTI && matches == 0 && !(ap.NullAware && hasNull)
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
			if ctr.conditionPending {
				ctr.suspendCondition(result, rowCountIncrease, i, 0, 0, false)
				return nil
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

				if ctr.expr != nil || ap.PairCondition != nil {
					for row := start; row < bat.RowCount(); {
						if err, canceled := vm.CancelCheck(proc); canceled {
							return err
						}
						if ctr.resultBatchFull(rowCountIncrease) {
							ctr.yieldProbe(
								result, rowCountIncrease, i, idx, row, matched)
							return nil
						}
						matcher, windowEnd, ready, evalErr := ctr.conditionResult(
							ap, proc, inbat, i, bat, idx, row)
						if evalErr != nil {
							return evalErr
						}
						if !ready {
							ctr.suspendCondition(result, rowCountIncrease, i, idx, row, matched)
							return nil
						}
						windowStart := ctr.condStart
						for row < windowEnd {
							if ap.JoinType == plan.Node_INNER && ctr.expr != nil && ap.PairCondition == nil {
								admitted, matches, next := ctr.admittedConditionedInnerRun(
									ap, inbat, i, bat, matcher, windowStart, windowEnd, row, rowCountIncrease)
								if matches == 0 {
									row = next
									continue
								}
								if admitted == 0 {
									ctr.yieldProbe(result, rowCountIncrease, i, idx, row, matched)
									return nil
								}
								if matches == 1 {
									err = ctr.appendJoinedRow(ap, proc, inbat, i, bat, row)
								} else {
									err = ctr.appendJoinedRange(ap, proc, inbat, i, bat, row, admitted)
								}
								if err != nil {
									return err
								}
								matched = true
								rowCountIncrease += admitted
								if admitted < matches {
									ctr.yieldProbe(result, rowCountIncrease, i, idx, next, matched)
									return nil
								}
								row = next
								continue
							}
							match, _ := matcher.matchAt(row - windowStart)
							if !match {
								row++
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
							row++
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
	ctr.clearBulkCopy()
	ctr.probeIdx = 0
	ctr.resBat.SetRowCount(rowCountIncrease)
	result.Batch = ctr.resBat
	return nil
}

// suspendCondition keeps provisional rows private while the candidate ON
// expression runs. No matched bit is changed before that expression completes.
func (ctr *container) suspendCondition(result *vm.CallResult, rows, probe, build, row int, matched bool) {
	ctr.yieldProbe(result, rows, probe, build, row, matched)
	ctr.conditionPending = true
	result.Batch = nil
	result.Status = vm.ExecYield
}
