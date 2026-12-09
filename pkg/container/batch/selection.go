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

package batch

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// A selected batch carries a row selection shared by all of its columns: a
// bitmap over the vectors' physical rows. Its vectors keep their physical
// rows; the logical rows are the set bits in ascending order, and RowCount()
// is the number of set bits. A bitmap cannot express a reordering or a
// repeated row, so a selection always preserves row order (and any sorted
// property of the vectors).
//
// Only an operator that declares it accepts a selection on that input edge
// receives one (see vm.SelectionConsumer); every other consumer, codec and
// remote boundary gets compacted data. A selected batch is valid until the
// producer's next Call, the same as any other operator output.
//
// A batch's selection is owned or borrowed, like its vectors. A producer, or a
// consumer that narrows its input's selection, fills the output batch's own
// storage (OwnSelection). A consumer that forwards a selection unchanged, and
// every view, borrows the input's bitmap read-only. Copy only to modify.

// keepSelectionPercent is the density above which a producer keeps a
// selection rather than compacting: see KeepSelection.
const keepSelectionPercent = 90

// KeepSelection reports whether a producer whose consumer accepts a selection
// should publish selectedRows of physicalRows as a selection instead of
// compacting them. Only a dense selection is worth keeping: then each consumer
// skipping the few unselected rows costs less than copying every column once.
// A sparse one would make each consumer walk mostly unselected rows, so it is
// compacted. A producer decides per batch.
func KeepSelection(selectedRows, physicalRows int) bool {
	return selectedRows > 0 && selectedRows*100 > physicalRows*keepSelectionPercent
}

// OwnSelection returns the batch's own selection storage, cleared and sized to
// physicalRows, with its words allocated from mp. The caller fills it, or
// copies an input selection into it and narrows it, and then publishes it with
// SetSelection. The storage is reused across calls with the same mp and is
// released by Clean or FreeSelection. A batch copied by value shares its
// original's storage and must not call OwnSelection.
func (bat *Batch) OwnSelection(mp *mpool.MPool, physicalRows int) (*bitmap.Bitmap, error) {
	if bat.selection == &bat.ownSel {
		bat.ClearSelection()
	}
	if bat.ownSel.MPool() != mp {
		// A pool change (a new execution) releases the old words first.
		bat.ownSel.Free()
		bat.ownSel = bitmap.Bitmap{}
	}
	if err := bat.ownSel.InitWithSize(int64(physicalRows), mp); err != nil {
		return nil, err
	}
	return &bat.ownSel, nil
}

// FreeSelection drops the selection and returns the batch's own selection
// storage to its pool. A batch that is never Cleaned, such as a view kept in
// operator state, calls it when its owner is freed.
func (bat *Batch) FreeSelection() {
	bat.ClearSelection()
	bat.ownSel.Free()
	bat.ownSel = bitmap.Bitmap{}
}

// HoldsSelectionMemory reports whether the batch's own selection storage
// still holds pool words, which Clean or FreeSelection must return.
func (bat *Batch) HoldsSelectionMemory() bool {
	return bat != nil && bat.ownSel.CapWords() > 0
}

// SetSelection publishes the set bits of sel as this batch's logical rows over
// its physical vectors. sel's length (sel.Len()) must be the vectors' physical
// row count. sel is either the batch's own storage (OwnSelection) or a bitmap
// borrowed from the producer, which must not change it until its next Call.
func (bat *Batch) SetSelection(sel *bitmap.Bitmap) {
	bat.selection = sel
	bat.rowCount = sel.Count()
}

// ClearSelection drops the selection and restores the physical row count.
func (bat *Batch) ClearSelection() {
	if bat.selection == nil {
		return
	}
	bat.rowCount = int(bat.selection.Len())
	bat.selection = nil
}

// HasSelection reports whether the batch's logical rows are a selection of
// its physical rows.
func (bat *Batch) HasSelection() bool {
	return bat != nil && bat.selection != nil
}

// Selection returns the selection bitmap, or nil when the batch is not
// selected. The caller must not modify it.
func (bat *Batch) Selection() *bitmap.Bitmap {
	if bat == nil {
		return nil
	}
	return bat.selection
}

// SelectionRows appends the selected physical rows, ascending, to dst[:0].
// It returns nil when the batch is not selected.
func (bat *Batch) SelectionRows(dst []int64) []int64 {
	if bat.selection == nil {
		return nil
	}
	return bitmap.AppendRows(bat.selection, dst[:0])
}

// PhysicalRowCount returns the number of rows in the batch's vectors.
func (bat *Batch) PhysicalRowCount() int {
	if bat.selection != nil {
		return int(bat.selection.Len())
	}
	return bat.rowCount
}

// PhysicalView sets dst to an unselected header over bat's vectors with the
// physical row count, for evaluating expressions on the physical rows. dst
// borrows bat's vectors and must not be cleaned.
func (bat *Batch) PhysicalView(dst *Batch) {
	dst.Recursive = bat.Recursive
	dst.ShuffleIDX = bat.ShuffleIDX
	dst.Vecs = bat.Vecs
	dst.extraBuf = bat.extraBuf
	dst.mp = nil // a view owns nothing
	dst.selection = nil
	dst.rowCount = bat.PhysicalRowCount()
}

// CompactInto copies the selected rows of bat into dst, which must be an
// owned batch with the same column layout (its vectors are reset and
// refilled). An unselected bat is copied whole. The rows are gathered by the
// selection bitmap itself; no row list is built.
func (bat *Batch) CompactInto(dst *Batch, mp *mpool.MPool) error {
	if len(dst.Vecs) != len(bat.Vecs) {
		return moerr.NewInternalErrorNoCtx("compact batch column count mismatch")
	}
	dst.CleanOnlyData()
	if bat.selection == nil {
		for i, vec := range bat.Vecs {
			if vec == nil {
				continue
			}
			if err := dst.Vecs[i].UnionBatch(vec, 0, vec.Length(), nil, mp); err != nil {
				return err
			}
		}
	} else {
		for i, vec := range bat.Vecs {
			if vec == nil {
				continue
			}
			if err := dst.Vecs[i].UnionByMask(vec, bat.selection, mp); err != nil {
				return err
			}
		}
	}
	dst.Recursive, dst.ShuffleIDX = bat.Recursive, bat.ShuffleIDX
	dst.SetRowCount(bat.rowCount)
	return nil
}

func errSelectedBatch() error {
	return moerr.NewInternalErrorNoCtx("selected batch reached a boundary that requires compacted rows")
}

// requireCompacted rejects a selected batch in an operation that reads or
// rewrites physical rows as if they were the logical rows. Such an operation
// would keep a stale selection or count rows the selection excludes, so it
// fails loudly instead; the caller compacts first (CompactInto).
func requireCompacted(op string, bats ...*Batch) error {
	for _, bat := range bats {
		if bat.HasSelection() {
			return moerr.NewInternalErrorNoCtxf("batch %s: selected batch requires compacted rows", op)
		}
	}
	return nil
}
