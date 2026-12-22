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

package table_scan

import (
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// IsLateMaterializationCandidate shares the scan's type policy with its cost model.
func IsLateMaterializationCandidate(typ plan.Type) bool {
	return sqlplan.IsLateMaterializationCandidate(typ)
}

// CollectFilterColumnPositions records the input columns needed to evaluate a filter.
func CollectFilterColumnPositions(expr *plan.Expr, columns []bool) bool {
	if expr == nil {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		if item.Col == nil {
			return false
		}
		pos := int(item.Col.ColPos)
		if pos < 0 || pos >= len(columns) {
			return false
		}
		columns[pos] = true
		return true
	case *plan.Expr_F:
		if item.F == nil {
			return false
		}
		for _, arg := range item.F.Args {
			if !CollectFilterColumnPositions(arg, columns) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if item.List == nil {
			return false
		}
		for _, arg := range item.List.List {
			if !CollectFilterColumnPositions(arg, columns) {
				return false
			}
		}
		return true
	case *plan.Expr_Lit:
		if item.Lit == nil {
			return false
		}
		return CollectFilterColumnPositions(item.Lit.Src, columns)
	case *plan.Expr_P:
		return item.P != nil
	case *plan.Expr_V:
		return item.V != nil
	case *plan.Expr_T:
		return item.T != nil
	case *plan.Expr_Max:
		return item.Max != nil
	case *plan.Expr_Vec:
		return item.Vec != nil
	case *plan.Expr_Fold:
		return item.Fold != nil
	case *plan.Expr_Raw, *plan.Expr_W, *plan.Expr_Sub, *plan.Expr_Corr:
		// These forms either refer to a column outside the ordinary ColRef tree
		// or require execution at a different logical boundary. Stay eager.
		return false
	default:
		// Future expression forms stay eager until their column ownership is
		// understood here.
		return false
	}
}

func (tableScan *TableScan) configureLateMaterialization() {
	tableScan.ctr.earlyColumns = tableScan.ctr.earlyColumns[:0]
	tableScan.ctr.lateColumns = tableScan.ctr.lateColumns[:0]

	if len(tableScan.ctr.allFilterExecutors) == 0 ||
		len(tableScan.Attrs) != len(tableScan.Types) ||
		len(tableScan.Types) < 2 {
		return
	}

	filterColumns := make([]bool, len(tableScan.Types))
	for _, expr := range tableScan.RuntimeFilterExprs {
		if !CollectFilterColumnPositions(expr, filterColumns) {
			return
		}
	}
	for _, expr := range tableScan.FilterExprs {
		if !CollectFilterColumnPositions(expr, filterColumns) {
			return
		}
	}
	if !slices.Contains(filterColumns, true) {
		return
	}

	// A filtered Top-N page can reject many entire blocks. If a wide
	// output already requires a second read, fetch the other output-only
	// columns with it instead of issuing cold reads for discarded rows.
	deferPayload := false
	if tableScan.TopValueMsgTag > 0 {
		for pos, typ := range tableScan.Types {
			if !filterColumns[pos] && IsLateMaterializationCandidate(typ) {
				deferPayload = true
				break
			}
		}
	}
	for pos, typ := range tableScan.Types {
		if !filterColumns[pos] && (deferPayload || IsLateMaterializationCandidate(typ)) {
			tableScan.ctr.lateColumns = append(tableScan.ctr.lateColumns, pos)
		} else {
			tableScan.ctr.earlyColumns = append(tableScan.ctr.earlyColumns, pos)
		}
	}
	if len(tableScan.ctr.earlyColumns) == 0 || len(tableScan.ctr.lateColumns) == 0 {
		tableScan.ctr.earlyColumns = tableScan.ctr.earlyColumns[:0]
		tableScan.ctr.lateColumns = tableScan.ctr.lateColumns[:0]
	}
}

func (tableScan *TableScan) batchColumnView(
	bat *batch.Batch,
	positions []int,
	rowCount int,
) *batch.Batch {
	if positions == nil {
		return bat
	}
	if tableScan.ctr.metricView == nil {
		tableScan.ctr.metricView = batch.NewWithSize(len(tableScan.Types))
	}
	view := tableScan.ctr.metricView
	view.Vecs = view.Vecs[:len(positions)]
	for i, pos := range positions {
		view.Vecs[i] = bat.Vecs[pos]
	}
	view.SetRowCount(rowCount)
	return view
}

func (tableScan *TableScan) recordFilterInput(bat *batch.Batch, loadedColumns []int) {
	var view *batch.Batch
	if tableScan.ctr.membershipApplied {
		// Membership already counted rows and key bytes. Build a private
		// metadata view even for eager callbacks, which pass loadedColumns=nil.
		if tableScan.ctr.metricView == nil {
			tableScan.ctr.metricView = batch.NewWithSize(len(tableScan.Types))
		}
		view = tableScan.ctr.metricView
		view.Vecs = view.Vecs[:0]
		for column, v := range bat.Vecs {
			if (loadedColumns == nil || slices.Contains(loadedColumns, column)) &&
				!slices.Contains(tableScan.ctr.readerFilter.Membership.Columns, column) {
				view.Vecs = append(view.Vecs, v)
			}
		}
		view.SetRowCount(0)
	} else {
		view = tableScan.batchColumnView(bat, loadedColumns, bat.RowCount())
		tableScan.OpAnalyzer.InputBlock()
	}
	tableScan.OpAnalyzer.Input(view)
	tableScan.OpAnalyzer.ScanBytes(view)
	tableScan.ctr.maxAllocSize = max(tableScan.ctr.maxAllocSize, bat.Size())
	tableScan.ctr.filterReadMetrics = true
}

// Generic membership follows the original predicates. Count only key columns
// not already read by that stage, without adding the same rows or block twice.
func (tableScan *TableScan) recordMembershipKeyInput(bat *batch.Batch, loaded, predicates []int) {
	if tableScan.ctr.metricView == nil {
		tableScan.ctr.metricView = batch.NewWithSize(len(tableScan.Types))
	}
	view := tableScan.ctr.metricView
	view.Vecs = view.Vecs[:0]
	for _, column := range loaded {
		if !slices.Contains(predicates, column) {
			view.Vecs = append(view.Vecs, bat.Vecs[column])
		}
	}
	view.SetRowCount(0)
	tableScan.OpAnalyzer.Input(view)
	tableScan.OpAnalyzer.ScanBytes(view)
	tableScan.ctr.maxAllocSize = max(tableScan.ctr.maxAllocSize, bat.Size())
}

func (tableScan *TableScan) recordLateInput(bat *batch.Batch) {
	if len(tableScan.ctr.lateColumns) == 0 {
		return
	}
	// The rows were already counted when the early columns were filtered. A
	// zero-row view adds only the bytes materialized for surviving rows.
	view := tableScan.batchColumnView(bat, tableScan.ctr.lateColumns, 0)
	tableScan.OpAnalyzer.Input(view)
	tableScan.OpAnalyzer.ScanBytes(view)
	tableScan.ctr.maxAllocSize = max(tableScan.ctr.maxAllocSize, bat.Size())
}

func (tableScan *TableScan) applyReaderFilter(
	proc *process.Process,
	bat *batch.Batch,
	loadedColumns []int,
) (engine.ReaderFilterResult, error) {
	tableScan.recordFilterInput(bat, loadedColumns)
	// A fallback can load the entire schema through this callback. Only a
	// proper subset leaves late-column bytes to account for after filtering.
	tableScan.ctr.filterLateMaterialized = loadedColumns != nil && len(loadedColumns) < len(tableScan.Types)
	return tableScan.evalFilter(proc, bat, loadedColumns)
}

func (tableScan *TableScan) readBatch(
	ctx context.Context,
	proc *process.Process,
) (bool, error) {
	lateReader, ok := tableScan.Reader.(engine.LateMaterializationReader)
	// Reader summaries require the complete pre-filter batch.
	readerSummaryEnabled := ctx.Value(defines.ReaderSummaryKey{}) != nil
	if tableScan.ctr.readerFilter != nil {
		tableScan.prepareColumnUses()
		tableScan.ctr.readerFilter.ColumnUses = tableScan.ctr.columnUses
		tableScan.ctr.readerFilter.PublishSelection = tableScan.publishesSelection()
		if tableScan.ctr.readerFilter.PublishSelection {
			tableScan.ctr.readerFilter.ColumnUses = tableScan.ctr.selection.borrowedUses(tableScan.ctr.columnUses)
		}
	}
	// The reader allocates through proc's pool, so its internal buffers are
	// not charged to the statement account. The output batch it fills is
	// charged by a capacity lease once Call is about to emit it.
	//
	// The storage layer reports the time it blocks. The rest of the read
	// decodes, filters and copies blocks, which is work of this scan.
	ctx, finish := process.WithFilesystemReadWait(ctx, tableScan.OpAnalyzer)
	defer finish()
	if !ok || tableScan.ctr.readerFilter == nil || readerSummaryEnabled {
		return tableScan.Reader.Read(
			ctx,
			tableScan.Attrs,
			nil,
			tableScan.mp(proc),
			tableScan.ctr.buf,
		)
	}

	return lateReader.ReadWithFilter(
		ctx,
		tableScan.Attrs,
		tableScan.ctr.earlyColumns,
		tableScan.ctr.readerFilter,
		tableScan.mp(proc),
		tableScan.ctr.buf,
	)
}
