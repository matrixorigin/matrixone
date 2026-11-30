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
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/odkueval"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// directNoopOrdinal is a preparation-time proof, not layout validation. Every
// unknown shape keeps the normal action path. No RHS is evaluated here.
func directNoopOrdinal(c *plan.OdkuActionCtx, a *odkuActions) int32 {
	if !a.staticKeys || c.PhysicalChangedColumn != 0 || c.AutoUpdateAssignmentCount != 0 ||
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
	for _, compared := range c.ChangeCheckColumns {
		covered := false
		for _, assigned := range c.UpdateColumns {
			covered = covered || compared == assigned
		}
		if !covered {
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
func (preInsertUnique *PreInsertUnique) tryDirectNoop(proc *process.Process, owner int64) (bool, error) {
	a, c, rows := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	if a.noopOrdinal < 0 || rows == nil || owner < 0 || owner > int64(rows.images.RowCount()) {
		return false, nil
	}
	image, row := rows.images, int(owner)
	fresh := row == rows.images.RowCount()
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
		if err := rows.copyInto(proc, rows.images, a.incoming, int(owner), false, rows.deadImageArea, []int32{a.noopOrdinal}, preInsertUnique); err != nil {
			return true, err
		}
	}
	return true, preInsertUnique.finishODKUAction(proc, 0)
}

// Append the changed, first-seen originals at the start of an admitted batch.
// A direct assignment borrows an incoming column. With immutable keys and no
// insert claims, the snapshot identifies the target and the existing RowID
// index detects repeats, including earlier actions in this prefix. The first
// dependent or non-projectable action remains for ordered scalar evaluation.
func (preInsertUnique *PreInsertUnique) appendDirectSnapshotPrefix(proc *process.Process) error {
	a, c, rows := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	source := a.source
	if a.noopOrdinal < 0 || source.RowCount() < 2 || rows.origins.RowCount() != rows.images.RowCount() {
		return nil
	}
	for i := range preInsertUnique.ctr.acceptedKeys {
		if preInsertUnique.ctr.acceptedKeys[i].rows.Length() != 0 {
			return nil
		}
	}
	column := func(e *plan.Expr) *vector.Vector { return source.Vecs[e.GetCol().ColPos] }
	rowID := column(c.OldColumns[c.RowIdColumn])
	if rowID.IsNull(0) {
		return nil
	}

	// The retained projection is in source order. Stored columns begin with
	// the snapshot value; repeated assignments leave their last RHS visible.
	image := a.proposed
	image.SetRowCount(source.RowCount())
	defer func() {
		clear(image.Vecs)
		image.SetRowCount(1)
	}()
	for i, e := range c.SourceColumns {
		image.Vecs[i] = column(e)
	}
	for i, p := range c.InputColumns {
		if p >= 0 {
			image.Vecs[p] = column(c.OldColumns[i])
		}
	}
	for i, expr := range c.UpdateExprs {
		rhs := column(c.SourceColumns[expr.GetCol().ColPos])
		dst := c.InputColumns[c.UpdateColumns[i]]
		// Eval on a concrete column returns this vector. A typed constant
		// NULL can require executor-owned storage and takes the scalar path.
		if _, ok := a.assignments[i].(*colexec.ColumnExpressionExecutor); !ok || rhs.IsConstNull() {
			return nil
		}
		image.Vecs[dst] = rhs
	}
	if err := validateODKUActionRow(proc, rows.images, image, source.RowCount()); err != nil {
		// Scalar evaluation owns the first action error in source order.
		return nil
	}

	owner := rows.images.RowCount()
	ordinals, pk := column(c.SourceOrdinal), column(c.OldColumns[c.PkColumn])
	last := preInsertUnique.ctr.lastOrdinal
	limit := min(uint64(source.RowCount()), (math.MaxUint64-a.logicalAffected)/2)
	count := 0
prefix:
	for ; count < int(limit); count++ {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		ord := vector.GetFixedAtNoTypeCheck[int64](ordinals, count)
		if ordinals.IsNull(uint64(count)) || ord <= last || rowID.IsNull(uint64(count)) {
			break
		}
		var prior *vector.Vector
		for _, key := range c.Constraints {
			if key.TargetEligible && !column(key.PriorTarget).IsNull(uint64(count)) {
				prior = column(key.PriorTarget)
				break
			}
		}
		if prior == nil || !sameODKUKey(prior, count, pk, count) {
			break
		}
		changed := false
		for _, col := range c.ChangeCheckColumns {
			equal, known := odkueval.UpdateValuesEqualAt(column(c.OldColumns[col]), count, image.Vecs[c.InputColumns[col]], count)
			if !known {
				break prefix
			}
			if !equal {
				changed = true
				break
			}
		}
		if !changed {
			break
		}
		_, found, err := preInsertUnique.lookupODKUOrigin(proc, rowID, count)
		if err != nil {
			return err
		}
		if found {
			break
		}
		if err := odkueval.EvaluateDirectNotNullChecksAt(a.updateChecks, image, c.InputColumns, count, proc); err != nil {
			break
		}
		if err := preInsertUnique.claimODKUOrigin(proc, rowID, count, int64(owner+count)); err != nil {
			return err
		}
		last = ord
	}
	if count == 0 {
		return nil
	}
	for i, dst := range rows.origins.Vecs {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		if err := dst.UnionBatch(column(c.OldColumns[i]), 0, count, nil, proc.Mp()); err != nil {
			return err
		}
	}
	for i, dst := range rows.images.Vecs {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		if err := dst.UnionBatch(image.Vecs[i], 0, count, nil, proc.Mp()); err != nil {
			return err
		}
	}
	if err := preInsertUnique.markODKUWrites(proc, owner, count); err != nil {
		return err
	}
	rows.origins.AddRowCount(count)
	rows.images.AddRowCount(count)
	preInsertUnique.ctr.lastOrdinal, a.sourceRow = last, count
	a.logicalAffected += 2 * uint64(count)
	return nil
}
