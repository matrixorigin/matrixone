// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package filter

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// selectionState is the filter's selected-batch machinery. A selected output,
// view, borrows the input's vectors and owns its selection; both stay valid
// until the next Call.
type selectionState struct {
	// output is set by the parent's preparation (vm.SelectionProducer).
	output bool
	// pred is filter-owned scratch: one predicate's TRUE rows, which the
	// compacting path gathers by and the selected path ANDs into view's
	// selection.
	pred     bitmap.Bitmap
	physical batch.Batch
	view     batch.Batch
}

// AcceptsSelection: the filter evaluates its predicates on a selected input's
// physical rows, masked to the selection.
func (filter *Filter) AcceptsSelection(child int) bool { return child == 0 }

// SetSelectionOutput implements vm.SelectionProducer.
func (filter *Filter) SetSelectionOutput(allowed bool) { filter.ctr.selection.output = allowed }

// selectionCall evaluates the predicates without copying the input. Each
// predicate after a partial match sees only the surviving rows (the others
// are masked and not evaluated), as with the compacting path, and its result
// is ANDed into the selection bitmap. The result is the input itself, an
// empty batch, a selected view (when the parent accepts it) or a compacted
// copy.
func (filter *Filter) selectionCall(proc *process.Process, input *batch.Batch) (_ *batch.Batch, err error) {
	analyzer := filter.OpAnalyzer
	s := &filter.ctr.selection
	input.PhysicalView(&s.physical)
	physical := &s.physical
	physicalRows := physical.RowCount()

	// view's selection and pred are allocated from the filter's pool and
	// freed in Free.
	pred := filter.ctr.predBitmap(proc)
	mp := filter.ctr.mp(proc)
	// selected == false means every physical row is selected.
	// rows is view's own selection: a copy of the input's selection, narrowed
	// below, or built from the first predicate that drops a row.
	selected := input.HasSelection()
	rows, err := s.view.OwnSelection(mp, 0)
	if err != nil {
		return nil, err
	}
	if selected {
		if err = rows.InitWith(input.Selection(), mp); err != nil {
			return nil, err
		}
	}

	filter.ctr.picks.NewBatch()
	firstInvocation := !filter.ctr.subjectReuseAdmissionDone
	filter.ctr.subjectReuseAdmissionDone = true
	order := filter.ctr.retry.Begin(len(filter.ctr.allExecutors))
	defer filter.ctr.retry.FirstError(&err)
	for pos := 0; pos < len(order); pos++ {
		i := order[pos]
		if firstInvocation && !filter.OwnsConstantCastWarnings && i >= len(filter.ctr.runtimeExecutors) && !filter.ctr.retry.Retried(i) {
			staticIndex := i - len(filter.ctr.runtimeExecutors)
			executor := colexec.ReuseFilterExpressionExecutor(filter.FilterExprs[staticIndex], filter.ctr.executors[staticIndex], physicalRows)
			filter.ctr.executors[staticIndex] = executor
			filter.ctr.allExecutors[i] = executor
		}
		// The executors read the selection through the bitmap; rows outside
		// it are not evaluated.
		var mask *bitmap.Bitmap
		if selected {
			mask = rows
		}
		vec, err := filter.ctr.allExecutors[i].Eval(proc, []*batch.Batch{physical}, mask)
		if err != nil {
			if filter.postpone(proc, pos, i, err, physical, mask) {
				pos--
				continue
			}
			return nil, err
		}
		if proc.OperatorOutofMemory(int64(vec.Size())) {
			return nil, moerr.NewOOM(proc.Ctx)
		}
		analyzer.Alloc(int64(vec.Size()))
		if !vec.GetType().IsBoolean() {
			return nil, moerr.NewInvalidInput(proc.Ctx, "filter condition is not boolean")
		}
		if filter.IsAssert && i >= len(filter.ctr.runtimeExecutors) {
			continue
		}
		if vec.IsConst() {
			// One value for every row: all of them survive or none does.
			if vec.IsConstNull() || !vector.GetFixedAtNoTypeCheck[bool](vec, 0) {
				return batch.EmptyBatch, nil
			}
			continue
		}
		if vec.Length() < physicalRows {
			return nil, moerr.NewInternalErrorf(proc.Ctx,
				"filter condition has %d rows for %d physical rows", vec.Length(), physicalRows)
		}
		// The TRUE, non-NULL rows, built a word at a time.
		values := vector.MustFixedColNoTypeCheck[bool](vec)[:physicalRows]
		var nulls *bitmap.Bitmap
		if nsp := vec.GetNulls(); !nsp.IsEmpty() {
			nulls = nsp.GetBitmap()
		}
		if !selected {
			if err := rows.InitWithBools(values, nulls, mp); err != nil {
				return nil, err
			}
			if rows.Count() == physicalRows {
				continue // every row survives; stay unselected
			}
			selected = true
		} else {
			// Rows outside the selection were masked and not evaluated;
			// the AND drops them whatever their value.
			if err := pred.InitWithBools(values, nulls, mp); err != nil {
				return nil, err
			}
			rows.And(pred)
		}
		if rows.IsEmpty() {
			return batch.EmptyBatch, nil
		}
	}

	if !selected {
		return input, nil
	}
	// PhysicalView resets every field a view uses and keeps view's own
	// selection storage, which rows points into.
	input.PhysicalView(&s.view)
	s.view.SetSelection(rows)
	// A dense selection is passed on; a sparse one is compacted.
	if s.output && batch.KeepSelection(rows.Count(), physicalRows) {
		return &s.view, nil
	}
	return filter.ctr.compactByMask(proc, physical, rows)
}
