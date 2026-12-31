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
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/odkueval"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// odkuActions owns execution scratch. Retained current images, constraint keys
// and original identities have exactly one owner, ctr.actionRows.
type odkuActions struct {
	assignments, keyExecs, priorKeyExecs []colexec.ExpressionExecutor
	changeExecs                          []colexec.ExpressionExecutor
	insertChecks, updateChecks           []odkueval.Check
	fkChanges                            [][]colexec.ExpressionExecutor
	incoming, current, old, nullImage    *batch.Batch
	image, before, proposed, snapshot    *batch.Batch
	updateInputs                         [2]*batch.Batch
	keys, lastFKEligibility              *batch.Batch
	eligible                             []bool
	priorKeys, priorProposed             *batch.Batch
	touchedKeys                          []*vector.Vector
	groupCounts                          []uint64
	priorValidated                       bool
	staticKeys, directInsert             bool
	noopOrdinal                          int32

	source              *batch.Batch
	sourceRow, finalRow int
	inputDone           bool
	targetReady         bool
	target              int64
	actionCounts        util.ODKURows
	countPublished      bool
}

func odkuType(t plan.Type) types.Type {
	return types.New(types.T(t.Id), t.Width, t.Scale)
}

// Retained table columns change only through ordered assignments. Non-table
// source values still follow the latest action, including materialized RHSs.
func odkuMutableColumns(c *plan.OdkuActionCtx) []int32 {
	table := make([]bool, len(c.SourceColumns))
	all := false
	for _, p := range c.InputColumns {
		if p >= 0 {
			all = all || table[p]
			table[p] = true
		}
	}
	mutable := make([]bool, len(table))
	for i := range mutable {
		mutable[i] = !table[i]
	}
	for _, column := range c.UpdateColumns {
		if p := c.InputColumns[column]; p >= 0 {
			mutable[p] = true
		} else {
			all = true
		}
	}
	for _, fk := range c.ForeignKeyChecks {
		mutable[fk.Eligibility.GetCol().ColPos] = true
	}
	if c.ActionFinalColumn >= 0 {
		mutable[c.ActionFinalColumn] = true
	}
	columns := make([]int32, 0, len(mutable))
	for i, source := range c.SourceColumns {
		if all || mutable[i] || source.GetCol().ColPos == c.SourceOrdinal.GetCol().ColPos {
			columns = append(columns, int32(i))
		}
	}
	return columns
}

// With plain immutable keys and no prior-data/FK suspension, snapshot indexes
// own original keys and the RowID map owns their current images. Only successful
// inserts need statement key claims. Without a final-FK selector the owner
// consumes every source action before emitting its first row, so writes cannot
// change a later snapshot lookup within this statement.
func hasStaticODKUKeys(c *plan.OdkuActionCtx) bool {
	if c.PriorData != nil || len(c.ForeignKeyChecks) != 0 || c.ActionFinalColumn >= 0 {
		return false
	}
	seen := make([]bool, len(c.SourceColumns))
	for _, position := range c.InputColumns {
		if position >= 0 {
			if seen[position] {
				return false
			}
			seen[position] = true
		}
	}
	for _, key := range c.Constraints {
		column := key.CurrentKey.GetCol()
		if column == nil || column.RelPos != 0 || c.InputColumns[column.ColPos] < 0 {
			return false
		}
		for _, updated := range c.UpdateColumns {
			if updated == column.ColPos {
				return false
			}
		}
	}
	return true
}

func (preInsertUnique *PreInsertUnique) prepareODKUActions(proc *process.Process) error {
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	c := preInsertUnique.PreInsertCtx.OdkuActions
	left, right := make([]types.Type, len(c.OldColumns)), make([]types.Type, len(c.SourceColumns))
	for i, e := range c.OldColumns {
		left[i] = odkuType(e.Typ)
	}
	for i, e := range c.SourceColumns {
		right[i] = odkuType(e.Typ)
	}
	keys := make([]*plan.Expr, len(c.Constraints))
	for i, key := range c.Constraints {
		keys[i] = key.CurrentKey
	}
	a := &odkuActions{eligible: make([]bool, len(c.ForeignKeyChecks)), staticKeys: hasStaticODKUKeys(c), noopOrdinal: -1}
	if c.PriorData != nil && (preInsertUnique.PriorDataView == nil || preInsertUnique.LockKeys == nil) {
		return moerr.NewInternalError(proc.Ctx, "ODKU prior-data view is not bound to the coordinator")
	}
	preInsertUnique.ctr.actions = a // Reset owns partial preparation too.
	preInsertUnique.ctr.acceptedKeys = make([]odkuKeyIndex, len(keys))
	for i, constraint := range c.Constraints {
		for _, part := range constraint.Types {
			if types.T(part.Id).IsFloat() {
				preInsertUnique.ctr.acceptedKeys[i].hasFloat = true
				break
			}
		}
	}
	var err error
	if a.assignments, err = hashbuild.NewExpressionExecutors(proc, c.UpdateExprs, preInsertUnique.allocationAccount); err != nil {
		return err
	}
	if !a.staticKeys {
		if a.keyExecs, err = hashbuild.NewExpressionExecutors(proc, keys, preInsertUnique.allocationAccount); err != nil {
			return err
		}
	}
	if a.insertChecks, err = odkueval.CompileChecks(c.InsertChecks, left, right, proc, preInsertUnique.allocationAccount); err != nil {
		return err
	}
	a.directInsert = c.InputCheckCount == 0 && a.staticKeys && odkueval.DirectNotNullChecks(a.insertChecks, c.InputColumns)
	if a.updateChecks, err = odkueval.CompileChecks(c.UpdateChecks, left, right, proc, preInsertUnique.allocationAccount); err != nil {
		return err
	}
	if a.fkChanges, err = odkueval.CompileFKChanges(c.ForeignKeyChecks, left, right, proc, preInsertUnique.allocationAccount); err != nil {
		return err
	}
	if c.ActionFinalColumn >= 0 {
		if a.lastFKEligibility, err = preInsertUnique.newODKUBatch(proc, len(c.ForeignKeyChecks), func(int) types.Type {
			return types.T_bool.ToType()
		}); err != nil {
			return err
		}
	}
	if c.PriorData != nil {
		if a.priorKeyExecs, err = hashbuild.NewExpressionExecutors(proc, keys, preInsertUnique.allocationAccount); err != nil {
			return err
		}
		a.priorKeys = batch.NewWithSize(len(keys))
		a.priorKeys.SetRowCount(1)
		a.priorProposed = batch.NewWithSize(len(right))
		a.priorProposed.SetRowCount(1)
		a.groupCounts = make([]uint64, len(keys))
		a.touchedKeys = make([]*vector.Vector, len(keys))
		for i, key := range c.Constraints {
			typ := odkuType(key.CurrentKey.Typ)
			if key.LookupRef.Obj == c.PriorData.Ref.Obj {
				typ = left[c.PkColumn]
			}
			if a.touchedKeys[i], err = vector.NewOffHeapVecWithTypeAndAllocation(typ, preInsertUnique.retainedAllocation); err != nil {
				return err
			}
		}
	}
	a.proposed, a.keys = batch.NewWithSize(len(right)), batch.NewWithSize(len(keys))
	a.proposed.SetRowCount(1)
	a.keys.SetRowCount(1)
	a.noopOrdinal = directNoopOrdinal(c, a)
	return nil
}

// Direct actions borrow the source batch. Only scalar evaluation needs
// private one-row copies and mutable views of the before and after images.
func (preInsertUnique *PreInsertUnique) loadODKUIncoming(proc *process.Process) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	if a.incoming == nil {
		var err error
		if a.incoming, err = preInsertUnique.newODKUImage(proc, c.SourceColumns); err != nil {
			return err
		}
		if a.old, err = preInsertUnique.newODKUImage(proc, c.OldColumns); err != nil {
			return err
		}
		// Direct actions never evaluate scalar change expressions. Only
		// unmapped columns need a typed NULL in the borrowed image.
		left := make([]types.Type, len(c.OldColumns))
		a.nullImage = batch.NewWithSize(len(left))
		for i, col := range c.OldColumns {
			left[i] = odkuType(col.Typ)
			if c.InputColumns[i] < 0 {
				a.nullImage.Vecs[i], err = vector.NewConstNullWithAllocation(left[i], 1, preInsertUnique.retainedAllocation)
				if err != nil {
					return err
				}
			}
		}
		if a.changeExecs, err = odkueval.CompileUpdateChanges(c.ChangeCheckColumns, left, proc, preInsertUnique.allocationAccount); err != nil {
			return err
		}
		a.image, a.before = batch.NewWithSize(len(c.OldColumns)), batch.NewWithSize(len(c.OldColumns))
		a.image.SetRowCount(1)
		a.before.SetRowCount(1)
		a.updateInputs = [2]*batch.Batch{a.image, a.incoming}
	}
	return preInsertUnique.copyODKURow(proc, a.incoming, a.source, a.sourceRow, c.SourceColumns)
}

// Validate the complete prefetched layout before indexed reads. In particular,
// key and ordinal columns need not be part of the copied incoming image.
func (preInsertUnique *PreInsertUnique) validateODKUSource(proc *process.Process, b *batch.Batch) error {
	c := preInsertUnique.PreInsertCtx.OdkuActions
	// Constant source columns are retyped only after every column, key and
	// ordinal has passed, so a key that reuses a source column is still
	// checked against the batch's original layout.
	type retype struct {
		vec *vector.Vector
		typ types.Type
	}
	var retypes []retype
	validate := func(e *plan.Expr, copied bool) error {
		p := e.GetCol().ColPos
		if p < 0 || int(p) >= len(b.Vecs) || b.Vecs[p] == nil || b.Vecs[p].Length() != b.RowCount() {
			return moerr.NewInternalError(proc.Ctx, "invalid ODKU source vector layout")
		}
		want := odkuType(e.Typ)
		got := *b.Vecs[p].GetType()
		if odkuKeyTypeEqual(got, want) {
			return nil
		}
		if copied && odkuConstSourceCompatible(b.Vecs[p], want) {
			// The constant's bytes already hold the folded column value; give
			// it the plan type so retained images and bulk output agree.
			retypes = append(retypes, retype{vec: b.Vecs[p], typ: want})
			return nil
		}
		if copied && odkuImageTypeEqual(got, want) {
			// Copied images may keep a literal VARCHAR width; row copies use
			// the destination's declared width.
			return nil
		}
		return moerr.NewInternalError(proc.Ctx, "invalid ODKU source vector layout")
	}
	// A folded constant in a source column may carry its generic literal type.
	for _, list := range [][]*plan.Expr{c.SourceColumns, c.OldColumns} {
		for _, e := range list {
			if err := validate(e, true); err != nil {
				return err
			}
		}
	}
	for _, key := range c.Constraints {
		if err := validate(key.InputKey, false); err != nil {
			return err
		}
		if err := validate(key.PriorTarget, false); err != nil {
			return err
		}
	}
	if err := validate(c.SourceOrdinal, false); err != nil {
		return err
	}
	for _, r := range retypes {
		r.vec.SetType(r.typ)
	}
	return nil
}

// Projection removal can lift folded defaults with generic string or
// floating-point metadata. Only accept constants with the same physical
// representation. Key and ordinal columns still require an exact match.
func odkuConstSourceCompatible(v *vector.Vector, want types.Type) bool {
	if !v.IsConst() {
		return false
	}
	got := *v.GetType()
	switch {
	case got.Oid == types.T_varchar && odkuCharacterString(want.Oid):
		// Only the literal executor's VARCHAR is relaxed; a CHAR or TEXT
		// constant must still match the plan type exactly.
		return true
	case odkuBinaryString(got.Oid) && odkuBinaryString(want.Oid):
		return true
	case got.Oid == want.Oid && (got.Oid == types.T_float32 || got.Oid == types.T_float64):
		return got.TypeSize() == want.TypeSize()
	}
	return false
}

func odkuCharacterString(t types.T) bool {
	return t == types.T_char || t == types.T_varchar || t == types.T_text
}

func odkuBinaryString(t types.T) bool {
	return t == types.T_binary || t == types.T_varbinary || t == types.T_blob
}

// Child batches and prior-view rows are validated at their input boundaries;
// retained rows are published only after action-layout validation succeeds.
func (preInsertUnique *PreInsertUnique) copyODKURow(proc *process.Process, dst, src *batch.Batch, row int, positions []*plan.Expr) error {
	for i, v := range dst.Vecs {
		p := i
		if positions != nil {
			p = int(positions[i].GetCol().ColPos)
		}
		// This scratch is flat and owned. Fixed-width replacement reuses its
		// row and bitmaps; varlen replacement must discard dead payload.
		if v.Length() == 1 && v.GetType().IsFixedLen() {
			v.SetSorted(false)
			if err := v.Copy(src.Vecs[p], 0, int64(row), proc.Mp()); err != nil {
				return err
			}
		} else {
			v.CleanOnlyData()
			if err := v.UnionOne(src.Vecs[p], int64(row), proc.Mp()); err != nil {
				return err
			}
		}
	}
	dst.SetRowCount(1)
	return nil
}

func (preInsertUnique *PreInsertUnique) evalODKUKeys(proc *process.Process) error {
	a := preInsertUnique.ctr.actions
	if a.staticKeys {
		for i, key := range preInsertUnique.PreInsertCtx.OdkuActions.Constraints {
			a.keys.Vecs[i] = a.image.Vecs[key.CurrentKey.GetCol().ColPos]
		}
		return nil
	}
	for i, exec := range a.keyExecs {
		v, err := exec.Eval(proc, a.updateInputs[:], nil)
		if err != nil {
			return err
		}
		a.keys.Vecs[i] = v
	}
	return nil
}

func (preInsertUnique *PreInsertUnique) odkuDuplicate(proc *process.Process, slot int, key *vector.Vector, row int) error {
	c := preInsertUnique.PreInsertCtx.OdkuActions.Constraints[slot]
	value, err := colexec.FormatDedupKey(key, row, c.Types)
	if err != nil {
		return err
	}
	return moerr.NewDuplicateEntry(proc.Ctx, value, c.Name)
}

func sameODKUKey(a *vector.Vector, ar int, b *vector.Vector, br int) bool {
	an, bn := a.IsNull(uint64(ar)), b.IsNull(uint64(br))
	return an == bn && (an || bytes.Equal(a.GetRawBytesAt(ar), b.GetRawBytesAt(br)))
}

// Nonnegative targets are owners, including rows claimed by an unflushed
// run. A first visit to an immutable snapshot has no owner until it changes.
const (
	odkuInsertTarget   int64 = -1
	odkuSnapshotTarget int64 = -2
)

func (preInsertUnique *PreInsertUnique) registerODKUOriginal(proc *process.Process, slot int) (int64, error) {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	prior := a.source.Vecs[c.Constraints[slot].PriorTarget.GetCol().ColPos]
	// The source is a frozen snapshot lookup. A previously retained original
	// already owns its current image, so identify it before copying the payload.
	pk := a.source.Vecs[c.OldColumns[c.PkColumn].GetCol().ColPos]
	rowID := a.source.Vecs[c.OldColumns[c.RowIdColumn].GetCol().ColPos]
	if rowID.IsNull(uint64(a.sourceRow)) || !sameODKUKey(prior, a.sourceRow, pk, a.sourceRow) {
		return 0, moerr.NewInternalError(proc.Ctx, "missing prefetched ODKU original row")
	}
	owner, found, err := preInsertUnique.lookupODKUOrigin(proc, rowID, a.sourceRow)
	if err != nil || found {
		return owner, err
	}
	if a.staticKeys {
		// Check every original key against earlier inserts before evaluating
		// the update. Read the admitted source without staging an entire row.
		for i, constraint := range c.Constraints {
			if preInsertUnique.ctr.acceptedKeys[i].rows.Length() == 0 {
				continue
			}
			col := c.OldColumns[constraint.CurrentKey.GetCol().ColPos]
			key := a.source.Vecs[col.GetCol().ColPos]
			_, found, err := preInsertUnique.lookupODKUKeyVector(proc, i, key, a.sourceRow)
			if err != nil {
				return 0, err
			}
			if found {
				return 0, preInsertUnique.odkuDuplicate(proc, i, key, a.sourceRow)
			}
		}
		return odkuSnapshotTarget, nil
	}
	if err := preInsertUnique.copyODKURow(proc, a.old, a.source, a.sourceRow, c.OldColumns); err != nil {
		return 0, err
	}
	copy(a.image.Vecs, a.old.Vecs)
	copy(a.proposed.Vecs, a.incoming.Vecs)
	for i, p := range c.InputColumns {
		if p >= 0 {
			a.proposed.Vecs[p] = a.image.Vecs[i]
		}
	}
	if err := preInsertUnique.evalODKUKeys(proc); err != nil {
		return 0, err
	}
	owner = int64(preInsertUnique.ctr.actionRows.images.RowCount())
	conflict, _, err := preInsertUnique.publishODKUAction(proc, owner, a.proposed, a.keys, a.old, false)
	if err != nil {
		return 0, err
	}
	if conflict >= 0 {
		return 0, preInsertUnique.odkuDuplicate(proc, conflict, a.keys.Vecs[conflict], 0)
	}
	return owner, nil
}

// Source ordinals start at one. A constant NULL vector has no value storage.
func odkuSourceOrdinalAt(v *vector.Vector, row int) int64 {
	if v.IsNull(uint64(row)) {
		return 0
	}
	return vector.GetFixedAtNoTypeCheck[int64](v, row)
}

func (a *odkuActions) useIncomingImage(columns []int32) {
	for i, p := range columns {
		a.image.Vecs[i] = a.nullImage.Vecs[i]
		if p >= 0 {
			a.image.Vecs[i] = a.incoming.Vecs[p]
		}
	}
}

// Keep the most recent image pending until it is superseded or emitted as a
// final row. Only superseded images need transient FK validation; final images
// must reach the existing parent-lock/retry path before a missing-parent error.
func (preInsertUnique *PreInsertUnique) prepareODKUTarget(proc *process.Process) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	ordinal := a.source.Vecs[c.SourceOrdinal.GetCol().ColPos]
	// A legacy pair can fan out one source row to multiple physical targets.
	// Never pick one arbitrarily or apply the update twice.
	ord := odkuSourceOrdinalAt(ordinal, a.sourceRow)
	if ord > 0 && ord == preInsertUnique.ctr.lastOrdinal {
		return moerr.NewDuplicateEntry(proc.Ctx, "multiple matching rows", "ON DUPLICATE KEY UPDATE")
	}
	if ord <= preInsertUnique.ctr.lastOrdinal {
		return moerr.NewInternalError(proc.Ctx, "ODKU source ordinals must be positive and strictly increasing")
	}
	if !a.directInsert {
		if err := preInsertUnique.loadODKUIncoming(proc); err != nil {
			return err
		}
		// An input error belongs to this ordinal, not to the entire source
		// batch. Reuse the compiled table CHECKs on the already materialized
		// image before looking up or mutating any target for this action.
		if c.InputCheckCount > 0 {
			a.useIncomingImage(c.InputColumns)
			if err := odkueval.EvaluateChecks(a.updateChecks[:c.InputCheckCount], a.image, a.incoming, proc); err != nil {
				return err
			}
		}
	}
	owner := odkuInsertTarget
	priorRows := preInsertUnique.ctr.actionRows.images.RowCount()
	for slot, key := range c.Constraints {
		if !key.TargetEligible {
			continue
		}
		input := a.source.Vecs[key.InputKey.GetCol().ColPos]
		if c.PriorData != nil {
			foundOwner, found, err := preInsertUnique.resolveODKUKey(proc, slot, input, a.sourceRow, a.incoming.Vecs[c.InputColumns[c.PkColumn]], 0)
			if err != nil {
				return err
			}
			if found {
				owner = foundOwner
				break
			}
			continue
		}
		// Empty indexes have no owner. Grouped inputs still need the
		// lookup to select the correct encoder before a later claim.
		if preInsertUnique.ctr.acceptedKeys[slot].rows.Length() != 0 || input.HasGrouping() {
			foundOwner, found, err := preInsertUnique.lookupODKUKeyVector(proc, slot, input, a.sourceRow)
			if err != nil {
				return err
			}
			if found {
				owner = foundOwner
				break
			}
		}
		if !a.source.Vecs[key.PriorTarget.GetCol().ColPos].IsNull(uint64(a.sourceRow)) {
			var err error
			owner, err = preInsertUnique.registerODKUOriginal(proc, slot)
			if err != nil {
				return err
			}
			break
		}
	}
	if owner >= 0 && owner < int64(priorRows) && c.ActionFinalColumn >= 0 {
		validate := false
		for i, v := range a.lastFKEligibility.Vecs {
			a.eligible[i] = vector.GetFixedAtNoTypeCheck[bool](v, int(owner))
			validate = validate || a.eligible[i]
		}
		if validate {
			if err := preInsertUnique.appendODKUOutput(proc, int(owner), 1, false); err != nil {
				return err
			}
		}
	}
	a.target, a.targetReady = owner, true
	return nil
}

// Only scalar updates need private, one-row copies of direct input columns.
func (preInsertUnique *PreInsertUnique) loadODKUUpdate(proc *process.Process) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	if a.directInsert {
		if err := preInsertUnique.loadODKUIncoming(proc); err != nil {
			return err
		}
	}
	if a.target == odkuSnapshotTarget {
		return preInsertUnique.copyODKURow(proc, a.old, a.source, a.sourceRow, c.OldColumns)
	}
	return nil
}

// Only a floating constraint can have multiple physical originals. A
// packed marker in another tuple field merely defers the claim to lookup.
func (key *odkuKeyIndex) mayAliasZero(vec *vector.Vector, row int) bool {
	return key.hasFloat && !vec.IsNull(uint64(row)) && colexec.MayMatchBothZeroSigns(vec, row)
}

// A normalized key hides a change of zero sign. Compare its actual inputs
// before reusing an existing claim: changing the stored encoding must still
// check for a second physical owner in the snapshot.
func odkuKeyInputsChanged(e *plan.Expr, before, after *batch.Batch) bool {
	if col := e.GetCol(); col != nil {
		return col.RelPos == 0 && !sameODKUKey(before.Vecs[col.ColPos], 0, after.Vecs[col.ColPos], 0)
	}
	for _, arg := range e.GetF().GetArgs() {
		if odkuKeyInputsChanged(arg, before, after) {
			return true
		}
	}
	return false
}

func (preInsertUnique *PreInsertUnique) applyODKUAction(proc *process.Process) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	// SourceOrdinal is the one-based ordinal carried through duplicate
	// resolution. The action evaluates single-row scratch images.
	previousOffset := proc.WarningRowOffset
	proc.WarningRowOffset = uint64(odkuSourceOrdinalAt(a.source.Vecs[c.SourceOrdinal.GetCol().ColPos], a.sourceRow) - 1)
	defer func() { proc.WarningRowOffset = previousOffset }()
	owner := a.target
	freshOriginal := owner == odkuSnapshotTarget
	insert := owner == odkuInsertTarget
	changed := insert
	if insert {
		a.useIncomingImage(c.InputColumns)
		owner = int64(preInsertUnique.ctr.actionRows.images.RowCount())
		if err := odkueval.EvaluateChecks(a.insertChecks, a.image, a.incoming, proc); err != nil {
			return err
		}
		for i := range a.eligible {
			a.eligible[i] = true
		}
		if err := preInsertUnique.checkODKUInsertSnapshot(proc); err != nil {
			return err
		}
	} else {
		if err := preInsertUnique.loadODKUUpdate(proc); err != nil {
			return err
		}
		if done, err := preInsertUnique.tryDirectNoop(proc); done || err != nil {
			return err
		}
		if freshOriginal {
			owner = int64(preInsertUnique.ctr.actionRows.images.RowCount())
		} else {
			// Only revisiting a retained owner needs a mutable current row.
			if a.current == nil {
				var err error
				a.current, err = preInsertUnique.newODKUImage(proc, c.SourceColumns)
				if err != nil {
					return err
				}
			}
			if err := preInsertUnique.copyODKURow(proc, a.current, preInsertUnique.ctr.actionRows.images, int(owner), nil); err != nil {
				return err
			}
		}
		for i, p := range c.InputColumns {
			a.image.Vecs[i] = a.nullImage.Vecs[i]
			if p >= 0 {
				if freshOriginal {
					a.image.Vecs[i] = a.old.Vecs[i]
				} else {
					a.image.Vecs[i] = a.current.Vecs[p]
				}
			}
		}
		copy(a.before.Vecs, a.image.Vecs)
		prefix := int(c.ChangeCheckAssignmentCount)
		if err := odkueval.EvaluateUpdate(a.assignments[:prefix], c.UpdateColumns[:prefix], nil, a.updateInputs[:], proc); err != nil {
			return err
		}
		var err error
		changed, err = odkueval.UpdateChanged(a.changeExecs, c.ChangeCheckColumns, a.before, a.image, proc)
		if err != nil {
			return err
		}
		remaining := prefix
		if !changed {
			remaining += int(c.AutoUpdateAssignmentCount)
		}
		if err := odkueval.EvaluateUpdate(a.assignments[remaining:], c.UpdateColumns[remaining:], a.updateChecks, a.updateInputs[:], proc); err != nil {
			return err
		}
		if err := odkueval.EvaluateFKChanges(c.ForeignKeyChecks, a.fkChanges, a.before, a.image, a.eligible, proc); err != nil {
			return err
		}
	}
	// Static keys are plain image columns absent from every assignment.
	// An existing owner keeps its claims without reevaluating those columns.
	if insert || !a.staticKeys {
		if err := preInsertUnique.evalODKUKeys(proc); err != nil {
			return err
		}
	}
	write := changed
	if c.PriorData != nil {
		for slot, key := range a.keys.Vecs {
			if !insert && sameODKUKey(preInsertUnique.ctr.actionRows.keys.Vecs[slot], int(owner), key, 0) {
				if !preInsertUnique.ctr.acceptedKeys[slot].mayAliasZero(key, 0) ||
					!odkuKeyInputsChanged(c.Constraints[slot].CurrentKey, a.before, a.image) {
					continue
				}
				write = true
			}
			foundOwner, found, err := preInsertUnique.resolveODKUKey(proc, slot, key, 0, a.image.Vecs[c.PkColumn], 0)
			if err != nil {
				return err
			}
			if found && (insert || foundOwner != owner) {
				return preInsertUnique.odkuDuplicate(proc, slot, key, 0)
			}
		}
	} else if !insert && !a.staticKeys {
		for slot, key := range a.keys.Vecs {
			original, row := preInsertUnique.ctr.actionRows.keys.Vecs[slot], int(owner)
			if !sameODKUKey(original, row, key, 0) || original.GetGrouping().Contains(uint64(row)) != key.GetGrouping().Contains(0) {
				return moerr.NewInternalError(proc.Ctx, "ODKU changing key is missing prior-data metadata")
			}
		}
	}

	copy(a.proposed.Vecs, a.incoming.Vecs)
	for i, p := range c.InputColumns {
		if p >= 0 {
			a.proposed.Vecs[p] = a.image.Vecs[i]
		}
	}
	for i, fk := range c.ForeignKeyChecks {
		p := fk.Eligibility.GetCol().ColPos
		v := a.incoming.Vecs[p]
		v.CleanOnlyData()
		eligible := a.eligible[i] || (!insert && vector.GetFixedAtNoTypeCheck[bool](a.current.Vecs[p], 0))
		if err := vector.AppendFixed(v, eligible, false, proc.Mp()); err != nil {
			return err
		}
	}
	preInsertUnique.snapshotODKUKeyGroups()
	var origin *batch.Batch
	if freshOriginal {
		origin = a.old
	}
	conflict, _, err := preInsertUnique.publishODKUAction(proc, owner, a.proposed, a.keys, origin, write)
	if err != nil {
		return err
	}
	if conflict >= 0 {
		return preInsertUnique.odkuDuplicate(proc, conflict, a.keys.Vecs[conflict], 0)
	}
	if err := preInsertUnique.retainODKULockKeys(proc, a.keys, a.image.Vecs[c.PkColumn]); err != nil {
		return err
	}
	if a.lastFKEligibility != nil {
		for i, v := range a.lastFKEligibility.Vecs {
			if int(owner) == v.Length() {
				if err := vector.AppendFixed(v, a.eligible[i], false, proc.Mp()); err != nil {
					return err
				}
			} else {
				vector.SetFixedAtNoTypeCheck(v, int(owner), a.eligible[i])
			}
		}
		a.lastFKEligibility.SetRowCount(preInsertUnique.ctr.actionRows.images.RowCount())
	}
	weight := uint64(0)
	if insert {
		weight = 1
	} else if changed {
		weight = 2
	}
	return preInsertUnique.finishODKUAction(proc, weight)
}

func (preInsertUnique *PreInsertUnique) checkODKUInsertSnapshot(proc *process.Process) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	if c.PriorData == nil {
		for slot, key := range c.Constraints {
			// Target arbitration already checked eligible snapshot keys for this insert.
			if !key.TargetEligible && !a.source.Vecs[key.PriorTarget.GetCol().ColPos].IsNull(uint64(a.sourceRow)) {
				return preInsertUnique.odkuDuplicate(proc, slot, a.source.Vecs[key.InputKey.GetCol().ColPos], a.sourceRow)
			}
		}
	}
	return nil
}

func (a *odkuActions) canApplyDirect() bool {
	return a.target == odkuInsertTarget && a.directInsert ||
		a.target == odkuSnapshotTarget && a.noopOrdinal >= 0
}

// Direct actions claim their owners in source order. Only the vectors are
// deferred. A repeated owner needs its current image, so flush before the
// scalar evaluator reads it or the child reuses the source batch.
func (preInsertUnique *PreInsertUnique) applyDirectActions(proc *process.Process) error {
	a, c, rows := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	n := a.source.RowCount()
	defer func() {
		clear(rows.changes)
		clear(a.proposed.Vecs)
		clear(a.keys.Vecs)
		a.proposed.SetRowCount(1)
		a.keys.SetRowCount(1)
		if a.snapshot != nil {
			clear(a.snapshot.Vecs)
		}
	}()
	for i, column := range c.SourceColumns {
		a.proposed.Vecs[i] = a.source.Vecs[column.GetCol().ColPos]
	}
	a.proposed.SetRowCount(n)
	start := a.sourceRow
	var keysBound, snapshotBound bool
	for a.canApplyDirect() {
		owner := rows.images.RowCount() + (a.sourceRow - start)
		if a.target == odkuInsertTarget {
			if !keysBound {
				if err := preInsertUnique.bindDirectInsertKeys(proc); err != nil {
					return err
				}
				keysBound = true
			}
			count, err := preInsertUnique.claimInserts(proc, owner)
			if err != nil {
				return err
			}
			a.sourceRow += count
		} else {
			if !snapshotBound {
				if !preInsertUnique.bindDirectSnapshot(proc) {
					break
				}
				snapshotBound = true
			}
			changed, known := preInsertUnique.directSnapshotChanged()
			if !known {
				break
			}
			if err := odkueval.EvaluateDirectNotNullChecksAt(a.updateChecks, a.snapshot, c.InputColumns, a.sourceRow, proc); err != nil {
				return err
			}
			var weight uint64
			if changed {
				rowID := a.source.Vecs[c.OldColumns[c.RowIdColumn].GetCol().ColPos]
				if err := preInsertUnique.claimODKUOrigin(proc, rowID, a.sourceRow, int64(owner)); err != nil {
					return err
				}
				if err := preInsertUnique.markODKUWrite(proc, owner); err != nil {
					return err
				}
				weight = 2
			} else {
				// No owner is needed. The original remains in the snapshot.
				if a.sourceRow > start {
					if err := preInsertUnique.appendODKURun(proc, start); err != nil {
						return err
					}
				}
				start = a.sourceRow + 1
			}
			if err := preInsertUnique.finishODKUAction(proc, weight); err != nil {
				return err
			}
			a.sourceRow++
		}
		a.targetReady = false
		if a.sourceRow == n {
			break
		}
		if err := preInsertUnique.prepareODKUTarget(proc); err != nil {
			return err
		}
	}
	return preInsertUnique.appendODKURun(proc, start)
}

func (preInsertUnique *PreInsertUnique) bindDirectInsertKeys(proc *process.Process) error {
	a, c, rows := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	for i, key := range c.Constraints {
		v := a.proposed.Vecs[c.InputColumns[key.CurrentKey.GetCol().ColPos]]
		a.keys.Vecs[i] = v
		rows.changes[i] = odkuKeyChange{
			next: v, knownMiss: key.TargetEligible && v == a.source.Vecs[key.InputKey.GetCol().ColPos],
		}
	}
	a.keys.SetRowCount(a.source.RowCount())
	return preInsertUnique.validateODKUActionKeys(proc, a.keys, a.source.RowCount())
}

func (preInsertUnique *PreInsertUnique) claimInserts(proc *process.Process, owner int) (int, error) {
	a, c, rows := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	// One immutable key can admit consecutive misses with a single probe each.
	if a.source.RowCount()-a.sourceRow > 1 && len(c.Constraints) == 1 && rows.changes[0].knownMiss {
		n, err := preInsertUnique.claimDirectInserts(proc, int64(owner))
		if err != nil {
			return 0, err
		}
		if n > 0 {
			preInsertUnique.ctr.lastOrdinal = odkuSourceOrdinalAt(a.source.Vecs[c.SourceOrdinal.GetCol().ColPos], a.sourceRow+n-1)
			a.actionCounts.Records += uint64(n)
			return n, nil
		}
	}
	if err := odkueval.EvaluateDirectNotNullChecksAt(a.insertChecks, a.proposed, c.InputColumns, a.sourceRow, proc); err != nil {
		return 0, err
	}
	if err := preInsertUnique.checkODKUInsertSnapshot(proc); err != nil {
		return 0, err
	}
	for i := range rows.changes {
		rows.changes[i].nextRow = a.sourceRow
	}
	slot, _, err := preInsertUnique.transitionODKUKeys(proc, int64(owner), rows.changes)
	if err != nil {
		return 0, err
	}
	if slot >= 0 {
		return 0, preInsertUnique.odkuDuplicate(proc, slot, a.keys.Vecs[slot], a.sourceRow)
	}
	return 1, preInsertUnique.finishODKUAction(proc, 1)
}

func (preInsertUnique *PreInsertUnique) claimDirectInserts(proc *process.Process, owner int64) (int, error) {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	key, v := &preInsertUnique.ctr.acceptedKeys[0], a.keys.Vecs[0]
	// Floating keys use a separate physical-identity encoder. Grouping can
	// change the index representation. Both go through the canonical resolver.
	if key.identity != nil || v.HasGrouping() || v.HasNull() {
		return 0, nil
	}
	prior := a.source.Vecs[c.Constraints[0].PriorTarget.GetCol().ColPos]
	ordinals := a.source.Vecs[c.SourceOrdinal.GetCol().ColPos]
	last := preInsertUnique.ctr.lastOrdinal
	capacity := key.index.GroupCapacity()
	start, end := a.sourceRow, a.sourceRow
	for ; end < v.Length(); end++ {
		if err := context.Cause(proc.Ctx); err != nil {
			return 0, err
		}
		ord := odkuSourceOrdinalAt(ordinals, end)
		if !prior.IsNull(uint64(end)) || ord <= last || uint64(end-start) >= math.MaxUint64-a.actionCounts.Affected(true) {
			break
		}
		if err := odkueval.EvaluateDirectNotNullChecksAt(a.insertChecks, a.proposed, c.InputColumns, end, proc); err != nil {
			break // A duplicate may still take the update branch.
		}
		full := uint64(key.rows.Length()) >= capacity
		fresh, err := key.insertIfNew(a.keys.Vecs, end, full)
		if err != nil {
			return 0, err
		}
		if !fresh {
			break
		}
		if full {
			capacity = key.index.GroupCapacity()
		}
		if err := vector.AppendFixed(key.rows, owner+int64(end-start), false, proc.Mp()); err != nil {
			return 0, err
		}
		last = ord
	}
	n := end - start
	if n != 0 && key.fixedKeys != nil {
		if err := appendODKURange(proc, key.fixedKeys, v, start, n); err != nil {
			return 0, err
		}
	}
	return n, nil
}

func (preInsertUnique *PreInsertUnique) finishODKUAction(proc *process.Process, weight uint64) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	preInsertUnique.ctr.lastOrdinal = vector.GetFixedAtNoTypeCheck[int64](a.source.Vecs[c.SourceOrdinal.GetCol().ColPos], a.sourceRow)
	// Check the maximum possible affected count (with CLIENT_FOUND_ROWS)
	// before recording an accepted row and an optional changed duplicate.
	if a.actionCounts.Affected(true) > math.MaxUint64-max(1, weight) {
		return moerr.NewInternalError(proc.Ctx, "ODKU affected row count overflow")
	}
	a.actionCounts.Records++
	switch weight {
	case 0:
		a.actionCounts.Unchanged++
	case 2:
		a.actionCounts.Changed++
	}
	return nil
}

// Immutable columns are retained by construction. Compare the complete mutable
// stored-column closure and raw PK against the immutable original, excluding
// ordinals, RowIDs and FK/source metadata. SQL equality is insufficient here.
func (preInsertUnique *PreInsertUnique) physicalODKUChange(row int) bool {
	c, rows := preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	if !rows.hasOrigin(row) {
		return true
	}
	if rows.writeMask == nil || !odkuWriteAt(vector.MustFixedColNoTypeCheck[uint64](rows.writeMask), row) {
		return false
	}
	for _, column := range c.UpdateColumns {
		position := c.InputColumns[column]
		if position < 0 || !sameODKUKey(rows.origins.Vecs[column], row, rows.images.Vecs[position], row) {
			return true
		}
	}
	position := c.InputColumns[c.PkColumn]
	return position < 0 || !sameODKUKey(rows.origins.Vecs[c.PkColumn], row, rows.images.Vecs[position], row)
}

// odkuOutputVector maps the writer layout to the sole retained row owner.
func (preInsertUnique *PreInsertUnique) odkuOutputVector(column int) *vector.Vector {
	c, rows := preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows
	if column >= len(c.SourceColumns) {
		return rows.origins.Vecs[column-len(c.SourceColumns)]
	}
	return rows.images.Vecs[column]
}

// finalODKUOutputCount stops at the existing row/byte quota, including the
// crossing row. Inspect only live varlen payload, never retained dead area.
func (preInsertUnique *PreInsertUnique) finalODKUOutputCount() int {
	a, c, rows, out := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions, preInsertUnique.ctr.actionRows, preInsertUnique.ctr.buf
	count := min(rows.images.RowCount()-a.finalRow, colexec.DefaultBatchSize-out.RowCount())
	remaining, fixed := max(0, (1<<20)-out.Size()), 0
	width := len(rows.images.Vecs) + len(rows.origins.Vecs)
	hasVarlen := false
	for col := range width {
		if col >= len(c.SourceColumns) && rows.origins.RowCount() == 0 {
			continue // Constant NULL old columns have no data payload.
		}
		v := preInsertUnique.odkuOutputVector(col)
		fixed += v.GetType().TypeSize()
		if v.GetType().IsVarlen() && col != int(c.ActionFinalColumn) {
			hasVarlen = hasVarlen || len(v.GetArea()) != 0
		}
	}
	if !hasVarlen && fixed > 0 {
		count = min(count, max(1, (remaining+fixed-1)/fixed))
	}
	for n := 0; n < count; n++ {
		// The caller already checked the first row. Check only this byte-bounded
		// prefix to avoid comparing wide rows deferred to later batches.
		if n > 0 && c.PhysicalChangedColumn == 0 && !preInsertUnique.physicalODKUChange(a.finalRow+n) {
			return n
		}
		if !hasVarlen {
			continue
		}
		remaining = max(0, remaining-fixed)
		for col := range width {
			src := preInsertUnique.odkuOutputVector(col)
			if !src.GetType().IsVarlen() || col == int(c.ActionFinalColumn) {
				continue
			}
			if len(src.GetArea()) != 0 && !src.IsNull(uint64(a.finalRow+n)) {
				payload := src.GetBytesAt(a.finalRow + n)
				if len(payload) > types.VarlenaInlineSize {
					remaining = max(0, remaining-len(payload))
				}
			}
		}
		if remaining == 0 {
			return n + 1
		}
	}
	return count
}

// Only a selected or rewritten result needs separate writer vectors.
func (preInsertUnique *PreInsertUnique) initODKUOutput() error {
	rows, out := preInsertUnique.ctr.actionRows, preInsertUnique.ctr.buf
	out.Vecs = make([]*vector.Vector, len(rows.images.Vecs)+len(rows.origins.Vecs))
	for i := range out.Vecs {
		src := preInsertUnique.odkuOutputVector(i)
		v, err := vector.NewOffHeapVecWithTypeAndAllocation(*src.GetType(), preInsertUnique.retainedAllocation)
		if err != nil {
			return err
		}
		out.Vecs[i] = v
	}
	return nil
}

func (preInsertUnique *PreInsertUnique) appendODKUOutput(proc *process.Process, owner, count int, final bool) error {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	out := preInsertUnique.ctr.buf
	if out.Vecs == nil {
		if err := preInsertUnique.initODKUOutput(); err != nil {
			return err
		}
	}
	rowCount := out.RowCount() + count
	for i, dst := range out.Vecs {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		if i == int(c.ActionFinalColumn) {
			if err := vector.AppendMultiFixed(dst, final, false, count, proc.Mp()); err != nil {
				return err
			}
			continue
		}
		if c.PhysicalChangedColumn != 0 && i == int(c.PhysicalChangedColumn-1) {
			for row := owner; row < owner+count; row++ {
				if err := vector.AppendFixed(dst, final && preInsertUnique.physicalODKUChange(row), false, proc.Mp()); err != nil {
					return err
				}
			}
			continue
		}
		if !final {
			fkColumn := false
			for j, fk := range c.ForeignKeyChecks {
				if i == int(fk.Eligibility.GetCol().ColPos) {
					if err := vector.AppendFixed(dst, a.eligible[j], false, proc.Mp()); err != nil {
						return err
					}
					fkColumn = true
					break
				}
			}
			if fkColumn {
				continue
			}
		}
		src := preInsertUnique.odkuOutputVector(i)
		if i >= len(c.SourceColumns) && src.Length() == 0 {
			// With no retained original, output begins after all actions.
			// Every old column is NULL for the rest of this attempt.
			if err := vector.SetConstNull(dst, rowCount, proc.Mp()); err != nil {
				return err
			}
			continue
		}
		if err := dst.UnionBatch(src, int64(owner), count, nil, proc.Mp()); err != nil {
			return err
		}
	}
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	out.SetRowCount(rowCount)
	return nil
}

func (preInsertUnique *PreInsertUnique) callODKUActions(proc *process.Process) (vm.CallResult, error) {
	a, c := preInsertUnique.ctr.actions, preInsertUnique.PreInsertCtx.OdkuActions
	result := vm.NewCallResult()
	if preInsertUnique.ctr.buf == nil {
		preInsertUnique.ctr.buf = &batch.Batch{}
	} else {
		preInsertUnique.ctr.buf.CleanOnlyData()
	}
	for {
		if err := context.Cause(proc.Ctx); err != nil {
			return vm.CancelResult, err
		}
		if !a.inputDone {
			if a.source == nil || a.sourceRow == a.source.RowCount() {
				child, err := vm.ChildrenCall(preInsertUnique.GetChildren(0), proc, preInsertUnique.OpAnalyzer)
				if err != nil {
					return vm.CancelResult, err
				}
				if child.Batch == nil || child.Batch.Last() {
					a.source, a.inputDone = nil, true
					continue
				}
				if child.Batch.IsEmpty() {
					continue
				}
				if err := preInsertUnique.validateODKUSource(proc, child.Batch); err != nil {
					return vm.CancelResult, err
				}
				a.source, a.sourceRow = child.Batch, 0
				if preInsertUnique.ctr.actionRows == nil {
					for i, key := range c.Constraints {
						a.keys.Vecs[i] = child.Batch.Vecs[key.InputKey.GetCol().ColPos]
					}
					if err := preInsertUnique.initODKUActionRows(proc, c, a.keys, odkuMutableColumns(c)); err != nil {
						return vm.CancelResult, err
					}
				}
			}
			if !a.targetReady {
				if err := preInsertUnique.prepareODKUTarget(proc); err != nil {
					return vm.CancelResult, err
				}
				if !preInsertUnique.ctr.buf.IsEmpty() && (preInsertUnique.ctr.buf.RowCount() >= colexec.DefaultBatchSize || preInsertUnique.ctr.buf.Size() >= 1<<20) {
					result.Batch = preInsertUnique.ctr.buf
					return result, nil
				}
			}
			if a.canApplyDirect() {
				if err := preInsertUnique.applyDirectActions(proc); err != nil {
					return vm.CancelResult, err
				}
				if !a.targetReady {
					continue
				}
			}
			if err := preInsertUnique.applyODKUAction(proc); err != nil {
				return vm.CancelResult, err
			}
			a.targetReady = false
			a.sourceRow++
		} else {
			if err := preInsertUnique.validateODKUPriorData(proc); err != nil {
				return vm.CancelResult, err
			}
			rows := preInsertUnique.ctr.actionRows
			if rows == nil || a.finalRow == rows.images.RowCount() {
				if preInsertUnique.ctr.buf.IsEmpty() {
					if !a.countPublished {
						if preInsertUnique.PublishODKURows != nil {
							if err := preInsertUnique.PublishODKURows(a.actionCounts); err != nil {
								return vm.CancelResult, err
							}
						}
						a.countPublished = true
					}
					result.Status = vm.ExecStop
					return result, nil
				}
				result.Batch = preInsertUnique.ctr.buf
				return result, nil
			}
			if c.PhysicalChangedColumn == 0 && !preInsertUnique.physicalODKUChange(a.finalRow) {
				a.finalRow++
				continue
			}
			count := preInsertUnique.finalODKUOutputCount()
			// The writer consumes the retained layout directly when the
			// entire result fits and no flags or dead payload need rewriting.
			out := preInsertUnique.ctr.buf
			if count == rows.images.RowCount() && out.Vecs == nil && c.ActionFinalColumn < 0 && c.PhysicalChangedColumn == 0 &&
				!slices.ContainsFunc(rows.deadImageArea, func(n int) bool { return n != 0 }) {
				if err := rows.moveOutput(proc, out); err != nil {
					return vm.CancelResult, err
				}
				result.Batch = out
				return result, nil
			}
			if err := preInsertUnique.appendODKUOutput(proc, a.finalRow, count, true); err != nil {
				return vm.CancelResult, err
			}
			a.finalRow += count
			if preInsertUnique.ctr.buf.RowCount() >= colexec.DefaultBatchSize || preInsertUnique.ctr.buf.Size() >= 1<<20 {
				result.Batch = preInsertUnique.ctr.buf
				return result, nil
			}
		}
	}
}

func (a *odkuActions) free(proc *process.Process) {
	for _, list := range [][]colexec.ExpressionExecutor{a.assignments, a.keyExecs, a.priorKeyExecs, a.changeExecs} {
		for _, exec := range list {
			if exec != nil {
				exec.Free()
			}
		}
	}
	odkueval.FreeChecks(a.insertChecks)
	odkueval.FreeChecks(a.updateChecks)
	odkueval.FreeFKChanges(a.fkChanges)
	for _, owned := range []*batch.Batch{a.incoming, a.current, a.old, a.nullImage, a.lastFKEligibility} {
		if owned != nil {
			owned.Clean(proc.Mp())
		}
	}
	for _, keys := range a.touchedKeys {
		if keys != nil {
			keys.Free(proc.Mp())
		}
	}
	*a = odkuActions{}
}
