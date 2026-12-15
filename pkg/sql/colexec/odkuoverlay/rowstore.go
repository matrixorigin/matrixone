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
	"reflect"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type ukSlotKey struct {
	canonical string
	rawVec    *vector.Vector // length-1 vector holding exact stored UK key value
	lease     *mpool.CapacityLease
}

func (k *ukSlotKey) free(mp *mpool.MPool) {
	if k != nil {
		k.rawVec.Free(mp)
		k.lease.Release()
	}
}

type slotMeta struct {
	lease              *mpool.CapacityLease
	hasOrigRowID       bool
	origRowID          types.Rowid
	basePKCanonical    string
	affectedRowsWeight uint64
	anyActionChanged   bool

	// Per-maintained-UK initial & current keys and optional cached old UK row_id.
	origUK       []*ukSlotKey
	curUK        []*ukSlotKey
	hasOrigUKRow []bool
	origUKRowID  []types.Rowid
	origSnapshot []*vector.Vector // length-1 owned snapshot of original base row (for matched rows)
}

// Approximate amortized Go map bucket capacity per slot in each live index.
const liveIndexEntryBytes = 64

var (
	retainedLeaseBytes  = uint64(reflect.TypeFor[mpool.CapacityLease]().Size())
	retainedSlotBytes   = 2*uint64(reflect.TypeFor[slotMeta]().Size()) + liveIndexEntryBytes + retainedLeaseBytes
	retainedSlotUKBytes = uint64(2*reflect.TypeFor[*ukSlotKey]().Size()+
		reflect.TypeFor[bool]().Size()+reflect.TypeFor[types.Rowid]().Size()) + liveIndexEntryBytes
	retainedVectorBytes         = uint64(reflect.TypeFor[vector.Vector]().Size())
	retainedSnapshotColumnBytes = retainedVectorBytes + uint64(reflect.TypeFor[*vector.Vector]().Size())
	retainedUKBytes             = uint64(reflect.TypeFor[ukSlotKey]().Size()) + retainedVectorBytes + retainedLeaseBytes
)

// rowStore owns all touched rows (pure INSERTs and loaded existing rows) on
// retainedMP, together with base-PK and per-UK overlay maps.
type rowStore struct {
	mp         *mpool.MPool
	baseTypes  []types.Type
	numUKs     int
	slots      []slotMeta
	curVecs    []*vector.Vector // columnar live base rows: length == len(slots)
	liveExt    []uint64         // per varlen column live external area bytes (>23B)
	deadExt    []uint64         // per varlen column dead external area bytes (>23B)
	pkOverlay  map[string]int32
	ukOverlays []map[string]int32
}

func newRowStore(mp *mpool.MPool, baseTypes []types.Type, numUKs int) *rowStore {
	curVecs := make([]*vector.Vector, len(baseTypes))
	for i, typ := range baseTypes {
		curVecs[i] = vector.NewVec(typ, mp)
	}
	ukOverlays := make([]map[string]int32, numUKs)
	for u := 0; u < numUKs; u++ {
		ukOverlays[u] = make(map[string]int32)
	}
	return &rowStore{
		mp:         mp,
		baseTypes:  baseTypes,
		numUKs:     numUKs,
		curVecs:    curVecs,
		liveExt:    make([]uint64, len(baseTypes)),
		deadExt:    make([]uint64, len(baseTypes)),
		pkOverlay:  make(map[string]int32),
		ukOverlays: ukOverlays,
	}
}

func (rs *rowStore) free() {
	if rs == nil {
		return
	}
	for i := range rs.slots {
		s := &rs.slots[i]
		for u, original := range s.origUK {
			if current := s.curUK[u]; current != original {
				current.free(rs.mp)
			}
			original.free(rs.mp)
		}
		for _, snapshot := range s.origSnapshot {
			snapshot.Free(rs.mp)
		}
		s.lease.Release()
	}
	for i, v := range rs.curVecs {
		if v != nil {
			v.Free(rs.mp)
			rs.curVecs[i] = nil
		}
	}
	rs.slots = nil
	rs.pkOverlay = nil
	rs.ukOverlays = nil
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
	// Reserve for the slot slice (including growth slack), per-UK metadata,
	// PK/UK map buckets and the PK string. Vector buffers use the pool directly.
	retained := retainedSlotBytes + uint64(rs.numUKs)*retainedSlotUKBytes + uint64(len(basePKCanonical))
	if hasOrigRowID {
		retained += uint64(len(rs.baseTypes)) * retainedSnapshotColumnBytes
	}
	lease, err := rs.reserveRetained(retained)
	if err != nil {
		return -1, err
	}
	slot := int32(len(rs.slots))
	appendedCols := 0
	cleanup := func() {
		lease.Release()
		for c := 0; c < appendedCols; c++ {
			ext := varlenExtBytes(rs.curVecs[c], int(slot))
			rs.liveExt[c] -= ext
			rs.deadExt[c] += ext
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
		lease:              lease,
		hasOrigRowID:       hasOrigRowID,
		origRowID:          origRowID,
		basePKCanonical:    basePKCanonical,
		affectedRowsWeight: affectedWeight,
		origUK:             make([]*ukSlotKey, rs.numUKs),
		curUK:              make([]*ukSlotKey, rs.numUKs),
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

func (rs *rowStore) reserveRetained(bytes uint64) (*mpool.CapacityLease, error) {
	if !rs.mp.IsView() {
		return nil, nil
	}
	return rs.mp.ReservePinnedCapacity(bytes)
}

func (rs *rowStore) retainUK(keyVec *vector.Vector, canonical string) (*ukSlotKey, error) {
	lease, err := rs.reserveRetained(uint64(len(canonical)) + retainedUKBytes)
	if err != nil {
		return nil, err
	}
	raw, err := cloneSingleRowVec(keyVec, 0, rs.mp)
	if err != nil {
		lease.Release()
		return nil, err
	}
	return &ukSlotKey{canonical: canonical, rawVec: raw, lease: lease}, nil
}

// setCurrentUK transfers ownership of a validated key into the slot.
// Only live ownership is indexed. A snapshot lookup can rediscover released
// original keys, and the loaded-owner PK check handles those stale entries.
func (rs *rowStore) setCurrentUK(slot int32, u int, next *ukSlotKey) {
	s := &rs.slots[slot]
	old := s.curUK[u]
	if old == next {
		return
	}
	if old != nil {
		delete(rs.ukOverlays[u], old.canonical)
		if old != s.origUK[u] {
			old.free(rs.mp)
		}
	}
	s.curUK[u] = next
	if next != nil {
		rs.ukOverlays[u][next.canonical] = slot
	}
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
	case types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		lv, _ := vector.GetLowPrecisionFloatAt(left, lRow)
		rv, _ := vector.GetLowPrecisionFloatAt(right, rRow)
		if math.IsNaN(float64(lv)) && math.IsNaN(float64(rv)) {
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
