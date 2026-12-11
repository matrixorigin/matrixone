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

package odkuoverlay

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type ukStateKind uint8

const (
	ukStateAbsent ukStateKind = iota
	ukStateOccupied
	ukStateReleased
)

type ukOverlayEntry struct {
	kind ukStateKind
	slot int32
}

type ukSlotKey struct {
	present   bool
	canonical string
	rawVec    *vector.Vector // length-1 vector holding exact stored UK key value
}

type slotMeta struct {
	hasOrigRowID       bool
	origRowID          types.Rowid
	basePKCanonical    string
	affectedRowsWeight uint64
	anyActionChanged   bool

	// Per-maintained-UK initial & current keys and optional cached old UK row_id.
	origUK       []ukSlotKey
	curUK        []ukSlotKey
	hasOrigUKRow []bool
	origUKRowID  []types.Rowid
	origSnapshot []*vector.Vector // length-1 owned snapshot of original base row (for matched rows)
}

// rowStore owns all touched rows (pure INSERTs and loaded existing rows) on
// retainedMP, together with base-PK and per-UK overlay maps.
type rowStore struct {
	mp          *mpool.MPool
	baseTypes   []types.Type
	numUKs      int
	slots       []slotMeta
	curVecs     []*vector.Vector // columnar live base rows: length == len(slots)
	liveExt     []uint64         // per varlen column live external area bytes (>23B)
	deadExt     []uint64         // per varlen column dead external area bytes (>23B)
	pkOverlay   map[string]int32
	pkMissCache map[string]struct{}
	ukOverlays  []map[string]ukOverlayEntry
	ukMissCache []map[string]struct{}
}

func newRowStore(mp *mpool.MPool, baseTypes []types.Type, numUKs int) *rowStore {
	curVecs := make([]*vector.Vector, len(baseTypes))
	for i, typ := range baseTypes {
		curVecs[i] = vector.NewVec(typ, mp)
	}
	ukOverlays := make([]map[string]ukOverlayEntry, numUKs)
	ukMissCache := make([]map[string]struct{}, numUKs)
	for u := 0; u < numUKs; u++ {
		ukOverlays[u] = make(map[string]ukOverlayEntry)
		ukMissCache[u] = make(map[string]struct{})
	}
	return &rowStore{
		mp:          mp,
		baseTypes:   baseTypes,
		numUKs:      numUKs,
		curVecs:     curVecs,
		liveExt:     make([]uint64, len(baseTypes)),
		deadExt:     make([]uint64, len(baseTypes)),
		pkOverlay:   make(map[string]int32),
		pkMissCache: make(map[string]struct{}),
		ukOverlays:  ukOverlays,
		ukMissCache: ukMissCache,
	}
}

func (rs *rowStore) free() {
	if rs == nil {
		return
	}
	for i := range rs.slots {
		s := &rs.slots[i]
		for u := range s.origUK {
			if s.origUK[u].rawVec != nil {
				s.origUK[u].rawVec.Free(rs.mp)
				s.origUK[u].rawVec = nil
			}
		}
		for u := range s.curUK {
			if s.curUK[u].rawVec != nil {
				s.curUK[u].rawVec.Free(rs.mp)
				s.curUK[u].rawVec = nil
			}
		}
		for j := range s.origSnapshot {
			if s.origSnapshot[j] != nil {
				s.origSnapshot[j].Free(rs.mp)
				s.origSnapshot[j] = nil
			}
		}
	}
	for i, v := range rs.curVecs {
		if v != nil {
			v.Free(rs.mp)
			rs.curVecs[i] = nil
		}
	}
	rs.slots = nil
	rs.pkOverlay = nil
	rs.pkMissCache = nil
	rs.ukOverlays = nil
	rs.ukMissCache = nil
}

func (rs *rowStore) numSlots() int32 {
	return int32(len(rs.slots))
}

func varlenExtBytes(vec *vector.Vector, row int) uint64 {
	if !vec.GetType().IsVarlen() || vec.IsNull(uint64(row)) {
		return 0
	}
	b := vec.GetBytesAt(row)
	if len(b) <= types.VarlenaInlineSize {
		return 0
	}
	return uint64(len(b))
}

// appendRow appends a new slot into rowStore from srcVecs (each with value at srcRow).
func (rs *rowStore) appendRow(
	srcVecs []*vector.Vector,
	srcRow int,
	hasOrigRowID bool,
	origRowID types.Rowid,
	basePKCanonical string,
	affectedWeight uint64,
) (int32, error) {
	if len(rs.slots) >= math.MaxInt32 {
		return -1, moerr.NewOOMNoCtx()
	}
	slot := int32(len(rs.slots))
	appendedCols := 0
	cleanup := func() {
		for c := 0; c < appendedCols; c++ {
			rs.curVecs[c].SetLength(int(slot))
		}
	}
	for c := range rs.baseTypes {
		src := srcVecs[c]
		newExt := varlenExtBytes(src, srcRow)
		if err := rs.ensureVarlenAreaCapacity(c, newExt); err != nil {
			cleanup()
			return -1, err
		}
		if err := rs.curVecs[c].UnionOne(src, int64(srcRow), rs.mp); err != nil {
			cleanup()
			return -1, err
		}
		rs.liveExt[c] += newExt
		appendedCols++
	}

	meta := slotMeta{
		hasOrigRowID:       hasOrigRowID,
		origRowID:          origRowID,
		basePKCanonical:    basePKCanonical,
		affectedRowsWeight: affectedWeight,
		origUK:             make([]ukSlotKey, rs.numUKs),
		curUK:              make([]ukSlotKey, rs.numUKs),
		hasOrigUKRow:       make([]bool, rs.numUKs),
		origUKRowID:        make([]types.Rowid, rs.numUKs),
	}
	if hasOrigRowID {
		meta.origSnapshot = make([]*vector.Vector, len(rs.baseTypes))
		for c := range rs.baseTypes {
			snap := vector.NewVec(rs.baseTypes[c], rs.mp)
			if err := snap.UnionOne(rs.curVecs[c], int64(slot), rs.mp); err != nil {
				snap.Free(rs.mp)
				for k := 0; k < c; k++ {
					meta.origSnapshot[k].Free(rs.mp)
				}
				cleanup()
				return -1, err
			}
			meta.origSnapshot[c] = snap
		}
	}
	rs.slots = append(rs.slots, meta)
	return slot, nil
}

// loadSlotIntoWorkBat copies slot's current base columns into workBatOwnedVecs
// and sets workBat.Vecs[c] = workBatOwnedVecs[c].
func (rs *rowStore) loadSlotIntoWorkBat(slot int32, workBat *batch.Batch, ownedVecs []*vector.Vector) error {
	for c := range rs.baseTypes {
		ownedVecs[c].CleanOnlyData()
		if err := ownedVecs[c].UnionOne(rs.curVecs[c], int64(slot), rs.mp); err != nil {
			return err
		}
		workBat.Vecs[c] = ownedVecs[c]
	}
	workBat.SetRowCount(1)
	return nil
}

// updateSlotFromWorkBat writes updated columns from workBat (row 0) back into
// slot in place, keeping external varlena area bounded and compacting on threshold.
func (rs *rowStore) updateSlotFromWorkBat(slot int32, workBat *batch.Batch) error {
	for c := range rs.baseTypes {
		src := workBat.Vecs[c]
		dst := rs.curVecs[c]
		if src.IsNull(0) {
			if !dst.IsNull(uint64(slot)) {
				oldExt := varlenExtBytes(dst, int(slot))
				if oldExt > 0 {
					rs.liveExt[c] -= oldExt
					rs.deadExt[c] += oldExt
				}
				dst.GetNulls().Add(uint64(slot))
			}
			continue
		}
		if dst.GetType().IsVarlen() {
			oldExt := varlenExtBytes(dst, int(slot))
			newBytes := src.GetBytesAt(0)
			var newExt uint64
			if len(newBytes) > types.VarlenaInlineSize {
				newExt = uint64(len(newBytes))
			}
			if err := rs.ensureVarlenAreaCapacity(c, newExt); err != nil {
				return err
			}
			dst = rs.curVecs[c]
			if err := vector.SetBytesAt(dst, int(slot), newBytes, rs.mp); err != nil {
				return err
			}
			dst.GetNulls().Del(uint64(slot))
			if oldExt > 0 {
				rs.liveExt[c] -= oldExt
				rs.deadExt[c] += oldExt
			}
			rs.liveExt[c] += newExt
			if err := rs.maybeCompactVarlenCol(c); err != nil {
				return err
			}
		} else {
			if err := copyFixedCell(dst, int(slot), src, 0); err != nil {
				return err
			}
			dst.GetNulls().Del(uint64(slot))
		}
	}
	return nil
}

func (rs *rowStore) ensureVarlenAreaCapacity(col int, newExt uint64) error {
	if !rs.baseTypes[col].IsVarlen() || newExt == 0 {
		return nil
	}
	if uint64(len(rs.curVecs[col].GetArea()))+newExt <= math.MaxUint32 {
		return nil
	}
	if err := rs.compactVarlenCol(col); err != nil {
		return err
	}
	if uint64(len(rs.curVecs[col].GetArea()))+newExt > math.MaxUint32 {
		return moerr.NewOOMNoCtx()
	}
	return nil
}

func (rs *rowStore) maybeCompactVarlenCol(col int) error {
	threshold := uint64(64 * 1024)
	if 2*rs.liveExt[col] > threshold {
		threshold = 2 * rs.liveExt[col]
	}
	if rs.deadExt[col] <= threshold {
		return nil
	}
	return rs.compactVarlenCol(col)
}

func (rs *rowStore) compactVarlenCol(col int) error {
	oldVec := rs.curVecs[col]
	n := oldVec.Length()
	fresh := vector.NewVec(rs.baseTypes[col], rs.mp)
	for i := 0; i < n; i++ {
		if err := fresh.UnionOne(oldVec, int64(i), rs.mp); err != nil {
			fresh.Free(rs.mp)
			return err
		}
	}
	oldVec.Free(rs.mp)
	rs.curVecs[col] = fresh
	rs.deadExt[col] = 0
	return nil
}

func (rs *rowStore) setSlotInitialUK(slot int32, u int, keyVec *vector.Vector, row int, canonical string) error {
	s := &rs.slots[slot]
	if keyVec == nil || keyVec.IsNull(uint64(row)) {
		return nil
	}
	rawOrig, err := cloneSingleRowVec(keyVec, row, rs.mp)
	if err != nil {
		return err
	}
	rawCur, err := cloneSingleRowVec(keyVec, row, rs.mp)
	if err != nil {
		rawOrig.Free(rs.mp)
		return err
	}
	s.origUK[u] = ukSlotKey{present: true, canonical: canonical, rawVec: rawOrig}
	s.curUK[u] = ukSlotKey{present: true, canonical: canonical, rawVec: rawCur}
	rs.ukOverlays[u][canonical] = ukOverlayEntry{kind: ukStateOccupied, slot: slot}
	return nil
}

func (rs *rowStore) setSlotNewInsertUK(slot int32, u int, keyVec *vector.Vector, row int, canonical string) error {
	s := &rs.slots[slot]
	if keyVec == nil || keyVec.IsNull(uint64(row)) {
		return nil
	}
	rawCur, err := cloneSingleRowVec(keyVec, row, rs.mp)
	if err != nil {
		return err
	}
	s.curUK[u] = ukSlotKey{present: true, canonical: canonical, rawVec: rawCur}
	rs.ukOverlays[u][canonical] = ukOverlayEntry{kind: ukStateOccupied, slot: slot}
	return nil
}

func (rs *rowStore) updateSlotUK(slot int32, u int, newKeyVec *vector.Vector, newCanonical string, newPresent bool) error {
	s := &rs.slots[slot]
	oldKey := s.curUK[u]
	if oldKey.present && newPresent && oldKey.canonical == newCanonical {
		return nil
	}
	if !oldKey.present && !newPresent {
		return nil
	}
	var newRaw *vector.Vector
	if newPresent {
		var err error
		newRaw, err = cloneSingleRowVec(newKeyVec, 0, rs.mp)
		if err != nil {
			return err
		}
	}
	if oldKey.present {
		// Release the old key in ukOverlays[u] only if this slot currently owns it.
		if cur, ok := rs.ukOverlays[u][oldKey.canonical]; ok && cur.kind == ukStateOccupied && cur.slot == slot {
			rs.ukOverlays[u][oldKey.canonical] = ukOverlayEntry{kind: ukStateReleased, slot: -1}
		}
		if oldKey.rawVec != nil {
			oldKey.rawVec.Free(rs.mp)
		}
	}
	if newPresent {
		s.curUK[u] = ukSlotKey{present: true, canonical: newCanonical, rawVec: newRaw}
		rs.ukOverlays[u][newCanonical] = ukOverlayEntry{kind: ukStateOccupied, slot: slot}
	} else {
		s.curUK[u] = ukSlotKey{}
	}
	return nil
}

func cloneSingleRowVec(src *vector.Vector, row int, mp *mpool.MPool) (*vector.Vector, error) {
	v := vector.NewVec(*src.GetType(), mp)
	if err := v.UnionOne(src, int64(row), mp); err != nil {
		v.Free(mp)
		return nil, err
	}
	return v, nil
}

// canonicalKeyBytes produces a canonical map key string for SQL key equality
// (handling PAD SPACE trailing-space trimming on CHAR, varlen raw bytes, and
// exact fixed-width bytes). Returns ("", false) when the cell is NULL.
func canonicalKeyBytes(vec *vector.Vector, row int) (string, bool) {
	if vec == nil || row < 0 || row >= vec.Length() || vec.IsNull(uint64(row)) {
		return "", false
	}
	typ := vec.GetType()
	if typ.IsVarlen() {
		b := vec.GetBytesAt(row)
		if typ.Oid == types.T_char {
			b = bytes.TrimRight(b, " ")
		}
		return string(b), true
	}
	elemSize := typ.TypeSize()
	raw := vec.GetRawBytesAt(row)
	if len(raw) == elemSize {
		return string(raw), true
	}
	var buf [8]byte
	switch typ.Oid {
	case types.T_bool:
		if vector.GetFixedAtNoTypeCheck[bool](vec, row) {
			return "\x01", true
		}
		return "\x00", true
	case types.T_int64:
		binary.LittleEndian.PutUint64(buf[:], uint64(vector.GetFixedAtNoTypeCheck[int64](vec, row)))
		return string(buf[:]), true
	default:
		return string(raw), true
	}
}

func copyFixedCell(dst *vector.Vector, dstRow int, src *vector.Vector, srcRow int) error {
	elemSize := dst.GetType().TypeSize()
	srcBytes := src.GetRawBytesAt(srcRow)
	dstBytes := dst.GetRawBytesAt(dstRow)
	if len(srcBytes) != elemSize || len(dstBytes) != elemSize {
		return moerr.NewInternalErrorNoCtx("odku overlay fixed cell size mismatch")
	}
	copy(dstBytes, srcBytes)
	return nil
}

// odkuValuesEqual matches dedupjoin.odkuValuesEqual for stored-value comparison
// on row 0 of two non-NULL length-1 (or indexed) vectors.
func odkuValuesEqualAt(left *vector.Vector, lRow int, right *vector.Vector, rRow int) bool {
	if left == nil || right == nil {
		return left == right
	}
	lNull := left.IsNull(uint64(lRow))
	rNull := right.IsNull(uint64(rRow))
	if lNull != rNull {
		return false
	}
	if lNull {
		return true
	}
	if left.GetType().Oid != right.GetType().Oid {
		return false
	}
	switch left.GetType().Oid {
	case types.T_char:
		return bytes.Equal(
			bytes.TrimRight(left.GetBytesAt(lRow), " "),
			bytes.TrimRight(right.GetBytesAt(rRow), " "),
		)
	case types.T_float32:
		ln := types.NewFloat32ScaleNormalizer(left.GetType().Scale)
		rn := types.NewFloat32ScaleNormalizer(right.GetType().Scale)
		lv := ln.Normalize(vector.GetFixedAtNoTypeCheck[float32](left, lRow))
		rv := rn.Normalize(vector.GetFixedAtNoTypeCheck[float32](right, rRow))
		if math.IsNaN(float64(lv)) && math.IsNaN(float64(rv)) {
			return true
		}
		return lv == rv
	case types.T_float64:
		lv := vector.GetFixedAtNoTypeCheck[float64](left, lRow)
		rv := vector.GetFixedAtNoTypeCheck[float64](right, rRow)
		if math.IsNaN(lv) && math.IsNaN(rv) {
			return true
		}
		return lv == rv
	default:
		if left.GetType().IsVarlen() {
			return bytes.Equal(left.GetBytesAt(lRow), right.GetBytesAt(rRow))
		}
		return bytes.Equal(left.GetRawBytesAt(lRow), right.GetRawBytesAt(rRow))
	}
}
