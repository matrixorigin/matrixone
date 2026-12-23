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

package filter

import (
	"bytes"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "filter"

func (filter *Filter) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(fmt.Sprintf("filter(%s)", filter.FilterExprs))
}

func (filter *Filter) OpType() vm.OpType {
	return vm.Filter
}

// rejectsAllWithoutInput reports whether the first static predicate rejects
// every row without evaluating the input. Runtime filters and ASSERT must run.
func (filter *Filter) rejectsAllWithoutInput() bool {
	if filter.IsAssert || len(filter.RuntimeFilterExprs) > 0 || len(filter.FilterExprs) == 0 || len(filter.Children) != 1 {
		return false
	}
	expr := filter.FilterExprs[0]
	if expr == nil || expr.Typ.Id != int32(types.T_bool) {
		return false
	}
	lit := expr.GetLit()
	if lit == nil {
		return false
	}
	if lit.Isnull {
		return vm.CanPruneInputForRejectAll(filter.GetChildren(0))
	}
	value, ok := lit.Value.(*plan.Literal_Bval)
	return ok && !value.Bval && vm.CanPruneInputForRejectAll(filter.GetChildren(0))
}

func (filter *Filter) Prepare(proc *process.Process) (err error) {
	filter.ctr.rejectWithoutInput = filter.rejectsAllWithoutInput()
	filter.ctr.emptyResultSent = false
	if filter.OpAnalyzer == nil {
		filter.OpAnalyzer = process.NewAnalyzer(filter.GetIdx(), filter.IsFirst, filter.IsLast, "filter")
	} else {
		filter.OpAnalyzer.Reset()
	}

	if err = filter.ctr.bindOutputAllocation(proc); err != nil {
		return
	}

	if len(filter.ctr.executors) == 0 && filter.FilterExprs != nil {
		filter.ctr.executors, filter.ctr.picks, err = colexec.NewFilterExecutors(
			proc, filter.FilterExprs, filter.ctr.outputAllocation, filter.OwnsConstantCastWarnings)
		if err != nil {
			return
		}
		filter.ctr.subjectReuseAdmissionDone = false
	}

	if len(filter.RuntimeFilterExprs) > 0 {
		filter.ctr.runtimeExecutors, err = colexec.NewExpressionExecutorsFromPlanExpressionsWithAllocation(proc, filter.RuntimeFilterExprs, filter.ctr.outputAllocation)
		if err != nil {
			return
		}
	}

	if filter.ctr.allExecutors == nil {
		filter.ctr.allExecutors = make([]colexec.ExpressionExecutor, 0, len(filter.ctr.runtimeExecutors)+len(filter.ctr.executors))
	} else {
		filter.ctr.allExecutors = filter.ctr.allExecutors[:0]
	}

	filter.ctr.allExecutors = append(filter.ctr.allExecutors, filter.ctr.runtimeExecutors...)
	filter.ctr.allExecutors = append(filter.ctr.allExecutors, filter.ctr.executors...)
	filter.ctr.retry.Reset()

	return
}

func (filter *Filter) Call(proc *process.Process) (_ vm.CallResult, err error) {
	analyzer := filter.OpAnalyzer
	if filter.ctr.rejectWithoutInput {
		filter.ctr.subjectReuseAdmissionDone = true
		if filter.ctr.emptyResultSent || filter.IsEnd {
			filter.ctr.emptyResultSent = true
			return vm.CancelResult, nil
		}
		filter.ctr.emptyResultSent = true
		result := vm.NewCallResult()
		result.Batch = batch.EmptyBatch
		return result, nil
	}

	inputResult, err := vm.ChildrenCall(filter.GetChildren(0), proc, analyzer)
	if err != nil {
		return inputResult, err
	}

	if inputResult.Batch == nil || inputResult.Batch.IsEmpty() || inputResult.Batch.Last() || len(filter.ctr.allExecutors) == 0 {
		return inputResult, nil
	}

	if filter.ctr.selection.output || inputResult.Batch.HasSelection() {
		output, err := filter.selectionCall(proc, inputResult.Batch)
		if err != nil {
			return vm.CancelResult, err
		}
		result := vm.NewCallResult()
		if !filter.IsEnd {
			result.Batch = output
		}
		return result, nil
	}

	filterBat := inputResult.Batch
	filter.ctr.picks.NewBatch()
	rows := filter.ctr.predBitmap(proc)
	firstInvocation := !filter.ctr.subjectReuseAdmissionDone
	filter.ctr.subjectReuseAdmissionDone = true
	order := filter.ctr.retry.Begin(len(filter.ctr.allExecutors))
	defer filter.ctr.retry.FirstError(&err)
	for pos := 0; pos < len(order); pos++ {
		i := order[pos]
		if filterBat.IsEmpty() {
			break
		}
		if firstInvocation && !filter.OwnsConstantCastWarnings && i >= len(filter.ctr.runtimeExecutors) && !filter.ctr.retry.Retried(i) {
			staticIndex := i - len(filter.ctr.runtimeExecutors)
			executor := colexec.ReuseFilterExpressionExecutor(filter.FilterExprs[staticIndex], filter.ctr.executors[staticIndex], filterBat.RowCount())
			filter.ctr.executors[staticIndex] = executor
			filter.ctr.allExecutors[i] = executor
		}

		var vec *vector.Vector
		vec, err = filter.ctr.allExecutors[i].Eval(proc, []*batch.Batch{filterBat}, nil)
		if err != nil {
			if filter.postpone(proc, pos, i, err, filterBat, nil) {
				pos--
				continue
			}
			return vm.CancelResult, err
		}

		if proc.OperatorOutofMemory(int64(vec.Size())) {
			return vm.CancelResult, moerr.NewOOM(proc.Ctx)
		}
		analyzer.Alloc(int64(vec.Size()))

		if !vec.GetType().IsBoolean() {
			return vm.CancelResult, moerr.NewInvalidInput(proc.Ctx, "filter condition is not boolean")
		}
		if filter.IsAssert && i >= len(filter.ctr.runtimeExecutors) {
			// ASSERT expressions report violations as executor errors. Successful
			// evaluation is row preserving, so scanning a TRUE vector and building
			// a selection vector would only add per-row work. Runtime filters, if
			// attached, remain cardinality-changing and still use the normal path.
			continue
		}

		if vec.IsConst() {
			if vec.IsConstNull() || !vector.GetFixedAtNoTypeCheck[bool](vec, 0) {
				filterBat = batch.EmptyBatch
			}
			continue
		}
		// The TRUE, non-NULL rows, built a word at a time, then gathered by
		// the bitmap.
		var nulls *bitmap.Bitmap
		if nsp := vec.GetNulls(); !nsp.IsEmpty() {
			nulls = nsp.GetBitmap()
		}
		if err = rows.InitWithBools(vector.MustFixedColNoTypeCheck[bool](vec), nulls, filter.ctr.mp(proc)); err != nil {
			return vm.CancelResult, err
		}
		if rows.Count() != filterBat.RowCount() {
			filterBat, err = filter.ctr.compactByMask(proc, filterBat, rows)
			if err != nil {
				return vm.CancelResult, err
			}
			// The rows moved: the picks' results move with them.
			if err = filter.ctr.picks.Compact(rows); err != nil {
				return vm.CancelResult, err
			}
		}
	}

	// bad design here. should compile a pipeline like `-> restrict -> output (just do clean work or memory reuse) -> `
	// but not use the IsEnd flag to do the clean work.
	result := vm.NewCallResult()
	if filter.IsEnd {
		result.Batch = nil
	} else {
		result.Batch = filterBat
	}
	return result, nil
}

// postpone moves filter i, which failed at position pos, behind the others if
// they may drop the row it failed on. An assertion reports its violation as an
// error and is never postponed.
func (filter *Filter) postpone(proc *process.Process, pos, i int, err error, bat *batch.Batch, mask *bitmap.Bitmap) bool {
	static := i - len(filter.ctr.runtimeExecutors)
	return static >= 0 && !filter.IsAssert &&
		filter.ctr.retry.Postpone(proc, pos, err, filter.FilterExprs, len(filter.ctr.runtimeExecutors), filter.ctr.allExecutors[i], bat, mask)
}

// predBitmap returns the filter's scratch bitmap for one predicate's TRUE
// rows, owned by the filter's pool; a pool change (a new execution) releases
// the old words.
func (ctr *container) predBitmap(proc *process.Process) *bitmap.Bitmap {
	s := &ctr.selection
	if mp := ctr.mp(proc); s.pred.MPool() != mp {
		s.pred.Free()
		s.pred.Init(mp)
	}
	return &s.pred
}

// compactByMask keeps the rows of bat selected by sel, gathering by the
// bitmap itself: into the filter's own output batch, or in place when bat is
// that batch already.
func (ctr *container) compactByMask(proc *process.Process, bat *batch.Batch, sel *bitmap.Bitmap) (*batch.Batch, error) {
	if sel.IsEmpty() {
		return batch.EmptyBatch, nil
	}
	mp := ctr.mp(proc)
	if bat == ctr.buf {
		// A later predicate over the filter's own output: shrink in place.
		if err := ctr.buf.ShrinkByMask(sel, false, 0, mp); err != nil {
			return nil, err
		}
		return ctr.buf, nil
	}
	if ctr.buf == nil {
		ctr.buf = batch.NewWithSize(len(bat.Vecs))
		ctr.buf.Recursive = bat.Recursive
		for j, vec := range bat.Vecs {
			ctr.buf.Vecs[j] = vector.NewVec(*vec.GetType(), mp)
			ctr.buf.Vecs[j].SetSorted(vec.GetSorted())
		}
		ctr.buf.SetRowCount(bat.RowCount())
		ctr.buf.ShuffleIDX = bat.ShuffleIDX
		if err := ctr.buf.PreExtend(mp, sel.Count()); err != nil {
			return nil, err
		}
	} else {
		ctr.buf.CleanOnlyData()
	}
	if err := ctr.buf.UnionByMask(bat, sel, mp); err != nil {
		return nil, err
	}
	return ctr.buf, nil
}

// SetMayHoldRows implements vm.RowHolder. A single filter keeps or drops each row, or
// fails on it, by that row alone, and a failure ends the query in any batch. With
// several filters, FilterRetry decides for each batch whether one that fails can go
// last, so the batches must stay.
func (filter *Filter) SetMayHoldRows(allowed bool) {
	vm.SetChildMayHoldRows(filter, 0, allowed && !filter.IsAssert &&
		len(filter.ctr.allExecutors) <= 1 && colexec.CanRegroupRows(filter.FilterExprs))
}
