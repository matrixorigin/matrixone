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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// odkuActionRows owns current typed images and their physical constraint keys.
// The row position is the stable logical owner used by acceptedKeys. Origins
// preserve the writer's original physical identity; originKey maps a frozen
// RowID hit back to that same owner after its current keys have moved.
type odkuActionRows struct {
	images, keys, origins      *batch.Batch
	writeMask                  *vector.Vector
	changes                    []odkuKeyChange
	mutable                    []int32
	imageColumns, keyColumns   []int32
	deadImageArea, deadKeyArea []int
	originRowIDColumn          int32
	originKey                  odkuKeyIndex
}

const odkuDeadAreaSlack = 64 << 10

func (preInsertUnique *PreInsertUnique) newODKUBatch(proc *process.Process, n int, typeAt func(int) types.Type) (*batch.Batch, error) {
	b := batch.NewWithSize(n)
	for i := range b.Vecs {
		var err error
		b.Vecs[i], err = vector.NewOffHeapVecWithTypeAndAllocation(typeAt(i), preInsertUnique.retainedAllocation)
		if err != nil {
			b.Clean(proc.Mp())
			return nil, err
		}
	}
	return b, nil
}

func (preInsertUnique *PreInsertUnique) newODKUImage(proc *process.Process, columns []*plan.Expr) (*batch.Batch, error) {
	return preInsertUnique.newODKUBatch(proc, len(columns), func(i int) types.Type {
		return odkuType(columns[i].Typ)
	})
}

// Retained images follow the planned layout. The validated input keys also
// carry the grouping metadata needed to select their hash encoders.
func (preInsertUnique *PreInsertUnique) initODKUActionRows(proc *process.Process, c *plan.OdkuActionCtx, keys *batch.Batch, mutable []int32) (err error) {
	completed := false
	defer func() {
		if !completed {
			preInsertUnique.ctr.failed = true
		}
	}()
	if preInsertUnique.ctr.failed || preInsertUnique.ctr.actionRows != nil || keys == nil ||
		len(keys.Vecs) == 0 || len(keys.Vecs) != len(preInsertUnique.ctr.acceptedKeys) || preInsertUnique.retainedAllocation == nil {
		return moerr.NewInternalError(proc.Ctx, "invalid ODKU action state")
	}
	for _, key := range preInsertUnique.ctr.acceptedKeys {
		if key.index != nil || key.rows != nil {
			return moerr.NewInternalError(proc.Ctx, "ODKU action state already initialized")
		}
	}
	if err = context.Cause(proc.Ctx); err != nil {
		return err
	}
	rows := &odkuActionRows{
		changes:           make([]odkuKeyChange, len(keys.Vecs)),
		mutable:           make([]int32, 0, len(mutable)),
		imageColumns:      make([]int32, 0, len(c.SourceColumns)),
		deadImageArea:     make([]int, len(c.SourceColumns)),
		originRowIDColumn: c.RowIdColumn,
	}
	preInsertUnique.ctr.actionRows = rows // Reset owns every successfully constructed vector, including on failure.
	seen := make([]bool, len(c.SourceColumns))
	for _, col := range mutable {
		if col < 0 || int(col) >= len(seen) {
			return moerr.NewInternalError(proc.Ctx, "invalid ODKU mutable column")
		}
		if !seen[col] {
			seen[col] = true
			rows.mutable = append(rows.mutable, col)
		}
	}
	if rows.images, err = preInsertUnique.newODKUImage(proc, c.SourceColumns); err != nil {
		return err
	}
	if preInsertUnique.ctr.actions == nil || !preInsertUnique.ctr.actions.staticKeys {
		rows.keyColumns, rows.deadKeyArea = make([]int32, len(keys.Vecs)), make([]int, len(keys.Vecs))
		for i := range rows.keyColumns {
			rows.keyColumns[i] = int32(i)
		}
		if rows.keys, err = preInsertUnique.newODKUBatch(proc, len(keys.Vecs), func(i int) types.Type {
			return *keys.Vecs[i].GetType()
		}); err != nil {
			return err
		}
	}
	if rows.origins, err = preInsertUnique.newODKUImage(proc, c.OldColumns); err != nil {
		return err
	}
	// INSERT-only statements do not need an original-identity map. Keep its
	// type for lookups, and allocate the map only when an original is recorded.
	rows.originKey.keyType = *rows.origins.Vecs[c.RowIdColumn].GetType()
	for slot := range keys.Vecs {
		preInsertUnique.ctr.acceptedKeys[slot].key[0] = keys.Vecs[slot]
		err = preInsertUnique.initODKUKey(proc, slot)
		preInsertUnique.ctr.acceptedKeys[slot].key[0] = nil
		if err != nil {
			return err
		}
	}
	completed = true
	return nil
}

// publishODKUAction borrows one-row evaluation
// scratch until it returns. It copies only the retained image and key state.
// Inputs must not alias retained rows or index storage. The execution owner
// copies retained values before evaluating assignments or prior keys. owner is
// either an existing row position or exactly RowCount for a new logical row.
// A newly registered snapshot row supplies its original physical identity;
// a newly inserted row has a nil origin. Once registered, an origin is fixed.
// A conflict, error, or panic makes the attempt terminal; no partial state may
// be emitted, and the owner must Reset before reuse.
func (preInsertUnique *PreInsertUnique) publishODKUAction(proc *process.Process, owner int64, image, keys, origin *batch.Batch, changed bool) (slot int, other int64, err error) {
	completed := false
	defer func() {
		if !completed {
			preInsertUnique.ctr.failed = true
		}
	}()
	rows := preInsertUnique.ctr.actionRows
	if preInsertUnique.ctr.failed || rows == nil || owner < 0 || owner > int64(rows.images.RowCount()) {
		return -1, 0, moerr.NewInternalError(proc.Ctx, "invalid ODKU action owner")
	}
	if err = context.Cause(proc.Ctx); err != nil {
		return -1, 0, err
	}
	inserting := owner == int64(rows.images.RowCount())
	if !inserting && origin != nil {
		return -1, 0, moerr.NewInternalError(proc.Ctx, "ODKU original identity is immutable")
	}
	if inserting && origin != nil {
		if err = validateODKUActionRow(proc, rows.origins, origin, 1); err != nil {
			return -1, 0, err
		}
		originalKey := origin.Vecs[rows.originRowIDColumn]
		if originalKey.IsNull(0) {
			return -1, 0, moerr.NewInternalError(proc.Ctx, "NULL ODKU original identity")
		}
		// All production callers have just resolved this RowID through the
		// sole owner. The native claim below remains the integrity check.
	}
	if err = validateODKUActionRow(proc, rows.images, image, 1); err != nil {
		return -1, 0, err
	}
	// Reuse the bounded column scratch. Always refill it for a new owner;
	// updates leave immutable table columns and identical values untouched.
	rows.imageColumns = rows.imageColumns[:0]
	if inserting {
		for i := range image.Vecs {
			rows.imageColumns = append(rows.imageColumns, int32(i))
		}
	} else {
		for _, column := range rows.mutable {
			current, proposed := rows.images.Vecs[column], image.Vecs[column]
			if current.GetGrouping().Contains(uint64(owner)) != proposed.GetGrouping().Contains(0) ||
				!sameODKUKey(current, int(owner), proposed, 0) ||
				(proposed.GetType().IsVarlen() && proposed.IsNull(0)) {
				rows.imageColumns = append(rows.imageColumns, column)
			}
		}
	}
	imageColumns := rows.imageColumns
	// Static originals already belong to the snapshot, and updates cannot
	// change any static key. Only a new insert needs a statement key claim.
	staticUnchanged := rows.keys == nil && (!inserting || origin != nil)
	if !staticUnchanged {
		if err = preInsertUnique.validateODKUActionKeys(proc, keys, 1); err != nil {
			return -1, 0, err
		}
	}
	keysUnchanged := staticUnchanged || !inserting
	if !inserting && !staticUnchanged {
		for i, proposed := range keys.Vecs {
			index, current := &preInsertUnique.ctr.acceptedKeys[i], rows.keys.Vecs[i]
			if index.index == nil || index.iterator == nil || index.rows == nil {
				return -1, 0, moerr.NewInternalError(proc.Ctx, "invalid ODKU action key")
			}
			// The sole owner already claims every retained key. Identical
			// physical keys require no index transition, history or copying.
			// GROUPING has its own hash grammar and must use the full path.
			keysUnchanged = keysUnchanged && !current.HasGrouping() && !proposed.HasGrouping() &&
				sameODKUKey(current, int(owner), proposed, 0)
		}
	}
	if !keysUnchanged {
		defer clear(rows.changes) // Do not retain borrowed expression results, even on failure.
		for i := range rows.changes {
			rows.changes[i] = odkuKeyChange{next: keys.Vecs[i]}
			if !inserting {
				rows.changes[i].old = rows.keys.Vecs[i]
				rows.changes[i].oldRow = int(owner)
			}
		}
		slot, other, err = preInsertUnique.transitionODKUKeys(proc, owner, rows.changes)
		if err != nil || slot >= 0 {
			return slot, other, err
		}
	}
	if err = context.Cause(proc.Ctx); err != nil {
		return -1, 0, err
	}
	if err = rows.copyInto(proc, rows.images, image, int(owner), inserting, rows.deadImageArea, imageColumns, preInsertUnique); err != nil {
		return -1, 0, err
	}
	if !keysUnchanged && rows.keys != nil {
		if err = rows.copyInto(proc, rows.keys, keys, int(owner), inserting, rows.deadKeyArea, rows.keyColumns, preInsertUnique); err != nil {
			return -1, 0, err
		}
	}
	if inserting {
		if prefix := int(owner) - rows.origins.RowCount(); prefix > 0 {
			if err = rows.appendNullOrigins(proc, preInsertUnique.ctr.actions.nullImage, prefix); err != nil {
				return -1, 0, err
			}
		}
		for i, dst := range rows.origins.Vecs {
			if err = context.Cause(proc.Ctx); err != nil {
				return -1, 0, err
			}
			if origin == nil {
				err = dst.UnionNull(proc.Mp())
			} else {
				err = dst.UnionOne(origin.Vecs[i], 0, proc.Mp())
			}
			if err != nil {
				return -1, 0, err
			}
		}
		rows.origins.AddRowCount(1)
		if origin != nil {
			if err = preInsertUnique.claimODKUOrigin(proc, origin.Vecs[rows.originRowIDColumn], 0, owner); err != nil {
				return -1, 0, err
			}
		}
	}
	// Keep the evaluated image visible to later inputs even for a SQL-equal
	// assignment. An original needs a writer only after a logical change or
	// a physical key move. The mask costs one bit per owner only on that path.
	if (changed || (!inserting && !keysUnchanged)) && rows.hasOrigin(int(owner)) {
		if err = preInsertUnique.markODKUWrite(proc, int(owner)); err != nil {
			return -1, 0, err
		}
	}
	completed = true
	return -1, 0, nil
}

func (preInsertUnique *PreInsertUnique) claimODKUOrigin(proc *process.Process, rowID *vector.Vector, row int, owner int64) error {
	key := &preInsertUnique.ctr.actionRows.originKey
	previous := key.key[0]
	key.key[0] = rowID
	defer func() { key.key[0] = previous }()
	if key.index == nil {
		if err := preInsertUnique.initODKUKeyIndex(proc, key); err != nil {
			return err
		}
	}
	return preInsertUnique.claimODKUKeyIndex(proc, key, row, owner)
}

func (preInsertUnique *PreInsertUnique) markODKUWrite(proc *process.Process, row int) error {
	rows := preInsertUnique.ctr.actionRows
	if rows.writeMask == nil {
		var err error
		rows.writeMask, err = vector.NewOffHeapVecWithTypeAndAllocation(types.T_uint64.ToType(), preInsertUnique.retainedAllocation)
		if err != nil {
			return err
		}
	}
	if n := row/64 + 1 - rows.writeMask.Length(); n > 0 {
		if err := vector.AppendMultiFixed(rows.writeMask, uint64(0), false, n, proc.Mp()); err != nil {
			return err
		}
	}
	words := vector.MustFixedColNoTypeCheck[uint64](rows.writeMask)
	words[row/64] |= 1 << uint(row%64)
	return nil
}

func (rows *odkuActionRows) hasOrigin(row int) bool {
	return row < rows.origins.RowCount() && !rows.origins.Vecs[rows.originRowIDColumn].IsNull(uint64(row))
}

// Runs borrow the source vectors. A single row needs no range or payload scan.
func appendODKURange(proc *process.Process, dst, src *vector.Vector, start, count int) error {
	if count == 1 {
		return dst.UnionOne(src, int64(start), proc.Mp())
	}
	return dst.UnionBatch(src, int64(start), count, nil, proc.Mp())
}

func odkuWriteAt(words []uint64, row int) bool {
	return row/64 < len(words) && words[row/64]&(1<<uint(row%64)) != 0
}

// The write mask already distinguishes changed originals from inserts among
// newly claimed owners. Keep contiguous projections as bulk vector copies.
// Only interleaved originals need to select different sources within a column.
func (preInsertUnique *PreInsertUnique) appendODKURun(proc *process.Process, start int) error {
	a, rows := preInsertUnique.ctr.actions, preInsertUnique.ctr.actionRows
	owner, count := rows.images.RowCount(), a.sourceRow-start
	if count == 0 {
		return nil
	}
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	if rows.writeMask == nil {
		return preInsertUnique.appendODKUImages(proc, start, count, a.proposed, nil)
	}
	writes := vector.MustFixedColNoTypeCheck[uint64](rows.writeMask)
	first := 0
	for first < count && !odkuWriteAt(writes, owner+first) {
		first++
	}
	if first == count {
		return preInsertUnique.appendODKUImages(proc, start, count, a.proposed, nil)
	}
	end := first
	for end < count && odkuWriteAt(writes, owner+end) {
		end++
	}
	if first == 0 && end == count {
		return preInsertUnique.appendODKUImages(proc, start, count, a.snapshot, nil)
	}
	// Both images are now required for the entire run. Reserve each slot
	// once, including any deferred NULL prefix of the original columns.
	if err := rows.images.PreExtend(proc.Mp(), count); err != nil {
		return err
	}
	if err := rows.origins.PreExtend(proc.Mp(), owner+count-rows.origins.RowCount()); err != nil {
		return err
	}
	for i := end; i < count; i++ {
		if odkuWriteAt(writes, owner+i) {
			return preInsertUnique.appendODKUImages(proc, start, count, a.snapshot, writes)
		}
	}
	if err := preInsertUnique.appendODKUImages(proc, start, first, a.proposed, nil); err != nil {
		return err
	}
	if err := preInsertUnique.appendODKUImages(proc, start+first, end-first, a.snapshot, nil); err != nil {
		return err
	}
	return preInsertUnique.appendODKUImages(proc, start+end, count-end, a.proposed, nil)
}

// For a mixed run, all and only the changed originals have a write bit.
// A nil insert vector denotes the NULL old image of a new row.
func appendODKUColumn(proc *process.Process, dst, original, insert *vector.Vector, start, count, owner int, writes []uint64) error {
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	if writes == nil || original == insert {
		return appendODKURange(proc, dst, original, start, count)
	}
	padded := insert == nil && !original.HasGrouping()
	first := 0
	var prev *vector.Vector
	for i := range count {
		row := owner + i
		src := insert
		if odkuWriteAt(writes, row) {
			src = original
		} else if padded && original.IsNull(uint64(start+i)) {
			// Outer joins normally already supply the required NULLs.
			src = original
		}
		if src == prev && src != nil {
			continue
		}
		if prev != nil {
			if err := appendODKURange(proc, dst, prev, start+first, i-first); err != nil {
				return err
			}
		}
		if src == nil {
			if err := dst.UnionNull(proc.Mp()); err != nil {
				return err
			}
		}
		prev, first = src, i
	}
	if prev != nil {
		return appendODKURange(proc, dst, prev, start+first, count-first)
	}
	return nil
}

func (preInsertUnique *PreInsertUnique) appendODKUImages(proc *process.Process, start, count int, image *batch.Batch, writes []uint64) error {
	if count == 0 {
		return nil
	}
	a, rows := preInsertUnique.ctr.actions, preInsertUnique.ctr.actionRows
	owner := rows.images.RowCount()
	for i, dst := range rows.images.Vecs {
		if err := appendODKUColumn(proc, dst, image.Vecs[i], a.proposed.Vecs[i], start, count, owner, writes); err != nil {
			return err
		}
	}
	if image == a.snapshot {
		if prefix := owner - rows.origins.RowCount(); prefix > 0 {
			if err := rows.appendNullOrigins(proc, a.nullImage, prefix); err != nil {
				return err
			}
		}
		for i, col := range preInsertUnique.PreInsertCtx.OdkuActions.OldColumns {
			src := a.source.Vecs[col.GetCol().ColPos]
			if err := appendODKUColumn(proc, rows.origins.Vecs[i], src, nil, start, count, owner, writes); err != nil {
				return err
			}
		}
		rows.origins.AddRowCount(count)
	} else if rows.origins.RowCount() != 0 {
		if err := rows.appendNullOrigins(proc, a.nullImage, count); err != nil {
			return err
		}
	}
	rows.images.AddRowCount(count)
	return nil
}

func (rows *odkuActionRows) appendNullOrigins(proc *process.Process, nullImage *batch.Batch, count int) error {
	for i, dst := range rows.origins.Vecs {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		var err error
		if count == 1 {
			err = dst.UnionNull(proc.Mp())
		} else {
			err = dst.UnionMulti(nullImage.Vecs[i], 0, count, proc.Mp())
		}
		if err != nil {
			return err
		}
	}
	rows.origins.AddRowCount(count)
	return nil
}

func (preInsertUnique *PreInsertUnique) validateODKUActionKeys(proc *process.Process, keys *batch.Batch, sourceRows int) error {
	if keys == nil || keys.RowCount() != sourceRows || len(keys.Vecs) != len(preInsertUnique.ctr.acceptedKeys) {
		return moerr.NewInternalError(proc.Ctx, "invalid ODKU action keys")
	}
	for i, key := range keys.Vecs {
		if key == nil || key.Length() != sourceRows || !odkuKeyTypeEqual(*key.GetType(), preInsertUnique.ctr.acceptedKeys[i].keyType) {
			return moerr.NewInternalError(proc.Ctx, "invalid ODKU action key column")
		}
	}
	return nil
}

// lookupODKUOrigin uses the immutable statement-start physical RowID,
// not a current constraint key. Its owner survives key moves and key reuse.
func (preInsertUnique *PreInsertUnique) lookupODKUOrigin(proc *process.Process, source *vector.Vector, row int) (owner int64, found bool, err error) {
	completed := false
	defer func() {
		if !completed {
			preInsertUnique.ctr.failed = true
		}
	}()
	rows := preInsertUnique.ctr.actionRows
	if preInsertUnique.ctr.failed || rows == nil || source == nil || row < 0 || row >= source.Length() ||
		source == rows.originKey.fixedKeys || source == rows.originKey.rows ||
		!odkuKeyTypeEqual(*source.GetType(), rows.originKey.keyType) {
		return 0, false, moerr.NewInternalError(proc.Ctx, "invalid ODKU original identity lookup")
	}
	if err = context.Cause(proc.Ctx); err != nil {
		return 0, false, err
	}
	key := &rows.originKey
	previous := key.key[0]
	key.key[0] = source
	defer func() { key.key[0] = previous }()
	owner, found, err = preInsertUnique.lookupODKUKeyIndex(proc, key, row)
	if err != nil {
		return 0, false, err
	}
	completed = true
	return owner, found, nil
}

// Literal VARCHAR defaults can retain the executor's default width. Row
// copies preserve the bytes while using the destination's declared width.
func odkuImageTypeEqual(a, b types.Type) bool {
	if a.Oid == types.T_varchar && b.Oid == types.T_varchar {
		a.Width = b.Width
	}
	return odkuKeyTypeEqual(a, b)
}

func validateODKUActionRow(proc *process.Process, dst, src *batch.Batch, sourceRows int) error {
	if src == nil || src.RowCount() != sourceRows || len(dst.Vecs) != len(src.Vecs) {
		return moerr.NewInternalError(proc.Ctx, "invalid ODKU action image")
	}
	for i, v := range src.Vecs {
		if v == nil || v.Length() != sourceRows || !odkuImageTypeEqual(*dst.Vecs[i].GetType(), *v.GetType()) {
			return moerr.NewInternalError(proc.Ctx, "invalid ODKU action column")
		}
	}
	return nil
}

func (rows *odkuActionRows) copyInto(proc *process.Process, dst, src *batch.Batch, owner int, inserting bool, dead []int, columns []int32, pre *PreInsertUnique) error {
	for _, column := range columns {
		i := int(column)
		v := dst.Vecs[i]
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		oldBytes := 0
		if !inserting && v.GetType().IsVarlen() && !v.IsNull(uint64(owner)) {
			n := len(v.GetBytesAt(owner))
			if n > types.VarlenaInlineSize {
				oldBytes = n
			}
		}
		var err error
		if inserting {
			err = v.UnionOne(src.Vecs[i], 0, proc.Mp())
		} else {
			err = v.Copy(src.Vecs[i], int64(owner), 0, proc.Mp())
		}
		if err != nil {
			return err
		}
		dead[i] += oldBytes
		if dead[i] >= odkuDeadAreaSlack && dead[i] >= len(v.GetArea())/2 {
			compact, e := v.CloneToFlatCompactWithAllocation(proc.Mp(), pre.retainedAllocation)
			if e != nil {
				return e
			}
			dst.Vecs[i] = compact
			v.Free(proc.Mp())
			dead[i] = 0
		}
	}
	if inserting {
		dst.AddRowCount(1)
	}
	return nil
}

// moveOutput transfers both images to the writer without charging a second
// copy. The two batches share the same allocation account and column types.
// Detach each vector so that Reset always has exactly one owner.
func (rows *odkuActionRows) moveOutput(proc *process.Process, out *batch.Batch) error {
	count := rows.images.RowCount()
	if rows.origins.RowCount() == 0 {
		for _, v := range rows.origins.Vecs {
			if err := vector.SetConstNull(v, count, proc.Mp()); err != nil {
				return err
			}
		}
	}
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	out.Vecs = append(rows.images.Vecs, rows.origins.Vecs...)
	rows.images.Vecs, rows.origins.Vecs = nil, nil
	rows.images.SetRowCount(0)
	rows.origins.SetRowCount(0)
	out.SetRowCount(count)
	return nil
}

func (rows *odkuActionRows) free(proc *process.Process) {
	rows.originKey.free(proc)
	if rows.writeMask != nil {
		rows.writeMask.Free(proc.Mp())
	}
	for _, b := range []*batch.Batch{rows.images, rows.keys, rows.origins} {
		if b != nil {
			b.Clean(proc.Mp())
		}
	}
	*rows = odkuActionRows{}
}
