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

package preinsertunique

import (
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/odkueval"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// directNoopOrdinal is a preparation-time proof, not layout validation. Every
// unknown shape keeps the normal action path. No RHS is evaluated here.
func directNoopOrdinal(c *plan.OdkuActionCtx, a *odkuActions) int32 {
	if !a.staticKeys || c.InputCheckCount != 0 || c.PhysicalChangedColumn != 0 || c.AutoUpdateAssignmentCount != 0 ||
		int(c.ChangeCheckAssignmentCount) != len(c.UpdateExprs) || len(c.UpdateExprs) != len(c.UpdateColumns) ||
		len(a.assignments) != len(c.UpdateExprs) || !odkueval.DirectNotNullChecks(a.updateChecks, c.InputColumns) {
		return -1
	}
	for i, e := range c.UpdateExprs {
		column := e.GetCol()
		exec, ok := a.assignments[i].(*colexec.ColumnExpressionExecutor)
		if !ok || column == nil || column.RelPos != 1 || column.ColPos < 0 || int(column.ColPos) >= len(c.SourceColumns) ||
			exec.GetRelIndex() != 1 || exec.GetColIndex() != int(column.ColPos) ||
			c.UpdateColumns[i] < 0 || int(c.UpdateColumns[i]) >= len(c.InputColumns) || c.InputColumns[c.UpdateColumns[i]] < 0 {
			return -1
		}
	}
	// Only a complete comparison can leave the original in the snapshot.
	for _, col := range c.UpdateColumns {
		if !slices.Contains(c.ChangeCheckColumns, col) {
			return -1
		}
	}
	for _, col := range c.ChangeCheckColumns {
		if !slices.Contains(c.UpdateColumns, col) {
			return -1
		}
	}
	covered := make([]bool, len(c.SourceColumns))
	for _, position := range c.InputColumns {
		if position >= 0 {
			if int(position) >= len(covered) || covered[position] {
				return -1
			}
			covered[position] = true
		}
	}
	ordinal := int32(-1)
	ref := c.SourceOrdinal.GetCol()
	if ref == nil {
		return -1
	}
	for i, table := range covered {
		if table {
			continue
		}
		source := c.SourceColumns[i].GetCol()
		if ordinal >= 0 || source == nil || source.RelPos != ref.RelPos || source.ColPos != ref.ColPos ||
			c.SourceColumns[i].Typ.Id != int32(types.T_int64) || c.SourceOrdinal.Typ.Id != int32(types.T_int64) {
			return -1
		}
		ordinal = int32(i)
	}
	return ordinal
}

// tryDirectNoop preserves the sole action owner. Its read-only proof either
// declines before executing any RHS, or every verified RHS executes once and
// only an existing owner's latest source ordinal needs publication. An
// unchanged, unregistered original remains authoritative in the frozen snapshot:
// static keys and deferred output let later actions resolve it there again.
func (preInsertUnique *PreInsertUnique) tryDirectNoop(proc *process.Process) (bool, error) {
	a, c, rows := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	if a.noopOrdinal < 0 {
		return false, nil
	}
	image, row := rows.images, int(a.target)
	fresh := a.target == odkuSnapshotTarget
	if fresh {
		image, row = a.old, 0
	}
	for i, expr := range c.UpdateExprs {
		incoming := a.incoming.Vecs[expr.GetCol().ColPos]
		if incoming.IsConst() || incoming.Length() != 1 {
			return false, nil
		}
		column := c.UpdateColumns[i]
		if !fresh {
			column = c.InputColumns[column]
		}
		current := image.Vecs[column]
		equal, known := odkueval.UpdateValuesEqualAt(current, row, incoming, 0)
		if !known || !equal {
			return false, nil
		}
	}
	for _, exec := range a.assignments {
		if _, err := exec.Eval(proc, a.updateInputs[:], nil); err != nil {
			return true, err
		}
	}
	var err error
	if fresh {
		err = odkueval.EvaluateChecks(a.updateChecks, image, a.incoming, proc)
	} else {
		err = odkueval.EvaluateDirectNotNullChecksAt(a.updateChecks, image, c.InputColumns, row, proc)
	}
	if err != nil {
		return true, err
	}
	if err := context.Cause(proc.Ctx); err != nil {
		return true, err
	}
	if !fresh {
		if err := rows.copyInto(proc, rows.images, a.incoming, row, false, rows.deadImageArea, []int32{a.noopOrdinal}, preInsertUnique); err != nil {
			return true, err
		}
	}
	return true, preInsertUnique.finishODKUAction(proc, 0)
}

// Project the frozen original plus direct assignments. The last assignment
// wins. Unknown layouts and typed NULLs stay with the scalar evaluator.
func (preInsertUnique *PreInsertUnique) bindDirectSnapshot(proc *process.Process) bool {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	if a.snapshot == nil {
		a.snapshot = batch.NewWithSize(len(c.SourceColumns))
	}
	image := a.snapshot
	image.SetRowCount(a.source.RowCount())
	copy(image.Vecs, a.proposed.Vecs)
	for i, p := range c.InputColumns {
		if p >= 0 {
			image.Vecs[p] = a.source.Vecs[c.OldColumns[i].GetCol().ColPos]
		}
	}
	for i, expr := range c.UpdateExprs {
		rhs := a.proposed.Vecs[expr.GetCol().ColPos]
		if _, ok := a.assignments[i].(*colexec.ColumnExpressionExecutor); !ok || rhs.IsConstNull() {
			return false
		}
		image.Vecs[c.InputColumns[c.UpdateColumns[i]]] = rhs
	}
	return validateODKUActionRow(proc, preInsertUnique.ctr.actionRows.images, image, a.source.RowCount()) == nil
}

func (preInsertUnique *PreInsertUnique) directSnapshotChanged() (changed, known bool) {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	for _, col := range c.ChangeCheckColumns {
		old := a.source.Vecs[c.OldColumns[col].GetCol().ColPos]
		equal, ok := odkueval.UpdateValuesEqualAt(old, a.sourceRow, a.snapshot.Vecs[c.InputColumns[col]], a.sourceRow)
		if !ok || !equal {
			return !equal, ok
		}
	}
	return false, true
}
