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

package vector

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math/bits"
	"slices"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// Dictionary encoding: class DICT. See docs/sql/dict-vector.md.
//
//	data: n x uint8 code      DictNullCode on exactly the NULL rows,
//	                          any other code < ndv
//	area: [ndv u32][flags u32][ndv entries x typeSize][long-string bytes]
//
// Entries use the FLAT encoding of the type. A long string's Varlena offset is
// absolute within area, so area[dictHeaderSize:dictHeaderSize+ndv*typeSize],
// with area as its area, is a FLAT vector of the dictionary (DictEntries).
// The null bitmap stays authoritative, as for FLAT.
//
// A DICT vector with a pool owns data and area like a FLAT one. A dictRef
// vector (in memory only, written to the wire as DICT) references data and
// area someone else owns, the memory cache; its pool only pays for a flatten.
// It is read-only. A DICT vector without a pool is a read-only reference that
// cannot be flattened; ChargeFlattenTo gives it a pool to borrow with.
//
// Accessors of single values read through the dictionary. Accessors that hand
// out the whole column as a slice flatten the vector in place first: it
// becomes FLAT, always owned by a query's pool.

const (
	// DictNullCode is the code of a NULL row.
	DictNullCode = 0xFF
	// DictMaxEntries is the largest dictionary: every code but DictNullCode.
	DictMaxEntries = 254

	dictHeaderSize = 8
	// dictFlagCanonical marks a dictionary whose entries are distinct and in
	// byte order, with long strings laid out in entry order: two canonical
	// dictionaries of the same values are byte-identical.
	dictFlagCanonical = 1
	// dictMinTypeSize: one-code-per-row saves too little on narrower types.
	dictMinTypeSize = 4
	// dictRowsPerEntry: a dictionary needs fewer entries than 2% of the rows.
	dictRowsPerEntry = 50
)

// IsDict reports whether v is dictionary-encoded.
func (v *Vector) IsDict() bool {
	return v.class >= DICT
}

// DictEntryLimit returns the most dictionary entries a vector of rows rows
// may have: fewer than 2% of the rows, and at most DictMaxEntries.
func DictEntryLimit(rows int) int {
	if rows <= dictRowsPerEntry {
		return 0
	}
	return min(DictMaxEntries, (rows-1)/dictRowsPerEntry)
}

// DictTypeEligible reports whether vectors of typ may be dictionary-encoded.
func DictTypeEligible(typ types.Type) bool {
	return typ.Oid != types.T_any &&
		typ.TypeSize() >= dictMinTypeSize &&
		vectorTypeOps[typ.Oid].supported
}

func dictNdv(area []byte) int {
	return int(binary.NativeEndian.Uint32(area))
}

func dictFlags(area []byte) uint32 {
	return binary.NativeEndian.Uint32(area[4:])
}

// DictLen returns the number of dictionary entries of a DICT vector.
func (v *Vector) DictLen() int {
	return dictNdv(v.area)
}

// DictCodes returns the codes of a DICT vector, one per row. They belong to v
// and must not be modified.
func (v *Vector) DictCodes() []uint8 {
	return v.data[:v.length]
}

// DictEntries makes view a read-only FLAT vector of the dictionary of the
// DICT vector v: row c of view is the value of code c. It allocates nothing
// and is valid while v's dictionary is. view must not hold memory.
func (v *Vector) DictEntries(view *Vector) {
	ndv := dictNdv(v.area)
	end := dictHeaderSize + ndv*v.typ.TypeSize()
	*view = Vector{typ: v.typ, class: FLAT, length: ndv}
	view.data = v.area[dictHeaderSize:end:end]
	if v.typ.IsVarlen() {
		view.area = v.area
	}
}

// DictFixedEntries returns the dictionary of the DICT vector v of a
// fixed-size type: entry c is the value of code c. It allocates nothing and
// is valid while v's dictionary is.
func DictFixedEntries[T types.FixedSizeT](v *Vector) []T {
	ndv := dictNdv(v.area)
	if ndv == 0 {
		return nil
	}
	return viewAs[T](v.area[dictHeaderSize:], ndv)
}

// DictVarlenaEntries is DictFixedEntries for a DICT vector of a varlen
// type: it returns the entries' descriptors and the area they point into.
func DictVarlenaEntries(v *Vector) ([]types.Varlena, []byte) {
	ndv := dictNdv(v.area)
	if ndv == 0 {
		return nil, v.area
	}
	return viewAs[types.Varlena](v.area[dictHeaderSize:], ndv), v.area
}

// dictFixedAt reads row i of a DICT vector of a fixed-size type.
func dictFixedAt[T any](v *Vector, i int) T {
	code := v.data[i]
	var value T
	if code == DictNullCode {
		return value
	}
	return valueAt[T](v.area, dictHeaderSize+int(code)*sizeOf[T]())
}

// dictNullVarlena is the descriptor read for a NULL row of a DICT vector. It
// is empty and never written.
var dictNullVarlena types.Varlena

// dictVarlenaAt returns the descriptor of row i of a varlen DICT vector. Its
// payload is in v.area. It must not be modified.
func (v *Vector) dictVarlenaAt(i int) *types.Varlena {
	code := v.data[i]
	if code == DictNullCode {
		return &dictNullVarlena
	}
	return varlenaAt(v.area, dictHeaderSize+int(code)*types.VarlenaSize)
}

// dictRawBytesAt returns the bytes of row i: the payload for a varlen type,
// the value's bytes otherwise.
func (v *Vector) dictRawBytesAt(i int) []byte {
	if v.typ.IsVarlen() {
		return v.dictVarlenaAt(i).GetByteSlice(v.area)
	}
	size := v.typ.TypeSize()
	code := v.data[i]
	if code == DictNullCode {
		return make([]byte, size)
	}
	off := dictHeaderSize + int(code)*size
	return v.area[off : off+size]
}

// ---------------------------------------------------------------------------
// Encoding

var dictSeed = maphash.MakeSeed()

// dictBuilder collects the distinct values of one vector.
type dictBuilder struct {
	// slots is an open-addressing table of code+1, 0 for empty.
	slots   [512]uint8
	entries [DictMaxEntries][]byte
	ndv     int
	long    int // bytes of entries too long to inline
}

func dictHash(val []byte) uint32 {
	switch len(val) {
	case 4:
		x := uint64(binary.NativeEndian.Uint32(val))
		return uint32((x * 0x9E3779B97F4A7C15) >> 55)
	case 8:
		x := binary.NativeEndian.Uint64(val)
		return uint32(((x ^ x>>29) * 0x9E3779B97F4A7C15) >> 55)
	}
	return uint32(maphash.Bytes(dictSeed, val)) & 511
}

// code returns val's code, adding val as a new entry while there are fewer
// than limit entries. It reports false when val would be entry limit+1.
func (b *dictBuilder) code(val []byte, limit int) (uint8, bool) {
	h := dictHash(val)
	for {
		s := b.slots[h]
		if s == 0 {
			if b.ndv >= limit {
				return 0, false
			}
			b.entries[b.ndv] = val
			b.ndv++
			b.slots[h] = uint8(b.ndv)
			if len(val) > types.VarlenaInlineSize {
				b.long += len(val)
			}
			return uint8(b.ndv - 1), true
		}
		if bytes.Equal(b.entries[s-1], val) {
			return s - 1, true
		}
		h = (h + 1) & 511
	}
}

// scan writes the code of every row of the FLAT vector src into codes. It
// stops and reports false as soon as src has more than limit distinct values.
func (b *dictBuilder) scan(src *Vector, codes []uint8, limit int) bool {
	n := src.length
	size := src.typ.TypeSize()
	varlen := src.typ.IsVarlen()
	if !varlen {
		switch size {
		case 4:
			return dictScanInt[uint32](b, src, codes, limit)
		case 8:
			return dictScanInt[uint64](b, src, codes, limit)
		}
	}
	hasNull := !src.nsp.IsEmpty()
	var prev []byte
	prevCode := uint8(DictNullCode)
	for i := 0; i < n; i++ {
		if hasNull && src.nsp.Contains(uint64(i)) {
			codes[i] = DictNullCode
			continue
		}
		var val []byte
		if varlen {
			val = varlenaAt(src.data, i*types.VarlenaSize).GetByteSlice(src.area)
		} else {
			val = src.data[i*size : (i+1)*size]
		}
		if prevCode != DictNullCode && bytes.Equal(val, prev) {
			codes[i] = prevCode
			continue
		}
		c, ok := b.code(val, limit)
		if !ok {
			return false
		}
		codes[i] = c
		prev, prevCode = val, c
	}
	return true
}

// dictScanInt is scan for values of 4 or 8 bytes, compared as integers.
func dictScanInt[T uint32 | uint64](b *dictBuilder, src *Vector, codes []uint8, limit int) bool {
	n := src.length
	var prev T
	size := sizeOf[T]()
	vals := viewAs[T](src.data, n)
	var keys [DictMaxEntries]T
	hasNull := !src.nsp.IsEmpty()
	prevCode := uint8(DictNullCode)
	for i, v := range vals {
		if hasNull && src.nsp.Contains(uint64(i)) {
			codes[i] = DictNullCode
			continue
		}
		if prevCode != DictNullCode && v == prev {
			codes[i] = prevCode
			continue
		}
		x := uint64(v)
		h := uint32(((x ^ x>>29) * 0x9E3779B97F4A7C15) >> 55)
		var c uint8
		for {
			slot := b.slots[h]
			if slot == 0 {
				if b.ndv >= limit {
					return false
				}
				keys[b.ndv] = v
				b.entries[b.ndv] = src.data[i*size : (i+1)*size]
				b.ndv++
				b.slots[h] = uint8(b.ndv)
				c = uint8(b.ndv - 1)
				break
			}
			if keys[slot-1] == v {
				c = slot - 1
				break
			}
			h = (h + 1) & 511
		}
		codes[i] = c
		prev, prevCode = v, c
	}
	return true
}

func (b *dictBuilder) areaSize(typ types.Type) int {
	size := dictHeaderSize + b.ndv*typ.TypeSize()
	if typ.IsVarlen() {
		size += b.long
	}
	return size
}

// write puts the dictionary into area, canonical: entries in byte order,
// long strings in entry order. It renumbers codes to match.
func (b *dictBuilder) write(typ types.Type, area []byte, codes []uint8) {
	order := make([]uint8, b.ndv)
	for i := range order {
		order[i] = uint8(i)
	}
	slices.SortFunc(order, func(x, y uint8) int {
		return bytes.Compare(b.entries[x], b.entries[y])
	})
	var remap [256]uint8
	remap[DictNullCode] = DictNullCode
	for newCode, oldCode := range order {
		remap[oldCode] = uint8(newCode)
	}
	for i, c := range codes {
		codes[i] = remap[c]
	}

	binary.NativeEndian.PutUint32(area, uint32(b.ndv))
	binary.NativeEndian.PutUint32(area[4:], dictFlagCanonical)
	size := typ.TypeSize()
	off := dictHeaderSize
	if !typ.IsVarlen() {
		for _, oldCode := range order {
			copy(area[off:off+size], b.entries[oldCode])
			off += size
		}
		return
	}
	tail := dictHeaderSize + b.ndv*types.VarlenaSize
	for _, oldCode := range order {
		val := b.entries[oldCode]
		desc := varlenaAt(area, off)
		*desc = types.Varlena{}
		if len(val) <= types.VarlenaInlineSize {
			desc[0] = byte(len(val))
			copy(desc[1:], val)
		} else {
			desc.SetOffsetLen(uint32(tail), uint32(len(val)))
			tail += copy(area[tail:], val)
		}
		off += types.VarlenaSize
	}
}

// EncodeDict dictionary-encodes the FLAT vector src into dst, an empty vector
// of mp of src's type, and reports whether it did. It does when src's type is
// eligible (DictTypeEligible) and src has at most DictEntryLimit(src.Length())
// distinct non-NULL values. It gives up as soon as it sees more, leaving dst
// unchanged. src is only read.
func EncodeDict(dst, src *Vector, mp *mpool.MPool) (bool, error) {
	if src.class != FLAT || !DictTypeEligible(src.typ) {
		return false, nil
	}
	n := src.length
	limit := DictEntryLimit(n)
	if limit == 0 {
		return false, nil
	}
	if err := dst.checkMP(mp); err != nil {
		return false, err
	}
	if dst.length != 0 || cap(dst.data) != 0 || cap(dst.area) != 0 {
		return false, moerr.NewInternalErrorNoCtx("EncodeDict into a vector that holds data")
	}
	codes, err := mp.Alloc(n, true)
	if err != nil {
		return false, err
	}
	var b dictBuilder
	if !b.scan(src, codes, limit) {
		mp.Free(codes)
		return false, nil
	}
	area, err := mp.Alloc(b.areaSize(src.typ), true)
	if err != nil {
		mp.Free(codes)
		return false, err
	}
	b.write(src.typ, area, codes)
	dst.nsp.Clear()
	copyBitmapWithinLength(&dst.nsp, &src.nsp, n)
	dst.typ = src.typ
	dst.class = DICT
	dst.data = codes
	dst.area = area
	dst.length = n
	dst.sorted = src.sorted
	return true, nil
}

// exactCopyBuffer returns a buffer of n bytes from mp to copy into: buf when
// its capacity is n, else a new allocation of exactly n, buf freed. On error
// it returns nil, buf already freed.
func exactCopyBuffer(buf []byte, n int, mp *mpool.MPool) ([]byte, error) {
	if cap(buf) == n {
		return buf[:n], nil
	}
	mp.Free(buf)
	if n == 0 {
		return nil, nil
	}
	return mp.Alloc(n, true)
}

// CopyDict copies the DICT vector src, owned or borrowed, into dst, an empty
// vector of mp, as an owned DICT vector of mp: its codes, dictionary and
// NULLs, without expanding a row. It reports false, leaving dst unchanged,
// when src is not DICT. The copy is exactly sized: a dst buffer is kept only
// when its capacity is what the copy needs, so capacity from an earlier,
// larger block or dictionary does not stay charged. src is only read.
func CopyDict(dst, src *Vector, mp *mpool.MPool) (bool, error) {
	if src.class < DICT {
		return false, nil
	}
	if err := dst.checkMP(mp); err != nil {
		return false, err
	}
	if dst.length != 0 {
		return false, moerr.NewInternalErrorNoCtx("CopyDict into a vector that holds rows")
	}
	n := src.length
	var err error
	if dst.data, err = exactCopyBuffer(dst.data, n, mp); err != nil {
		return false, err
	}
	if dst.area, err = exactCopyBuffer(dst.area, len(src.area), mp); err != nil {
		return false, err
	}
	copy(dst.data, src.data[:n])
	copy(dst.area, src.area)
	dst.nsp.Clear()
	copyBitmapWithinLength(&dst.nsp, &src.nsp, n)
	dst.typ = src.typ
	dst.class = DICT
	dst.length = n
	dst.sorted = src.sorted
	return true, nil
}

// CopyDictByMask is CopyDict for the rows of src set in mask: dst becomes an
// owned DICT vector of mp holding, in order, the codes and NULLs of the
// selected rows and the whole dictionary of src. Only the 1-byte codes move;
// no row is expanded. Unlike CopyDict it keeps a larger buffer of dst, so a
// scan destination reused block after block allocates once. It reports
// false, leaving dst unchanged, when src is not DICT.
func CopyDictByMask(dst, src *Vector, mask *bitmap.Bitmap, mp *mpool.MPool) (bool, error) {
	if src.class < DICT {
		return false, nil
	}
	if err := dst.checkMP(mp); err != nil {
		return false, err
	}
	if dst.length != 0 {
		return false, moerr.NewInternalErrorNoCtx("CopyDictByMask into a vector that holds rows")
	}
	// The codes are a FLAT uint8 column: compact them with the FLAT gather,
	// whose full words and runs are block copies.
	rows := src.length
	cnt := selectedCount(mask, rows)
	hasNull := !src.nsp.IsEmpty()
	typ := dst.typ
	dst.typ, dst.class = types.T_uint8.ToType(), FLAT
	dst.nsp.Clear()
	err := extendWithBitmaps(dst, cnt, mp, hasNull)
	if err == nil {
		gatherFixedByMask[uint8](dst, src, mask, rows, 0, cnt)
		if hasNull {
			unionNullsByMask(dst, src, mask, rows, 0)
		}
		dst.setLengthAfterExtend(cnt)
	}
	dst.typ = typ
	if err != nil {
		dst.length = 0
		return false, err
	}
	if cap(dst.area) < len(src.area) {
		mp.Free(dst.area)
		if dst.area, err = mp.Alloc(len(src.area), true); err != nil {
			dst.length = 0
			return false, err
		}
	}
	dst.area = dst.area[:len(src.area)]
	copy(dst.area, src.area)
	dst.typ = src.typ
	dst.class = DICT
	dst.sorted = false
	return true, nil
}

// shrinkDictByRows is ShrinkByRows for an owned DICT vector: its codes, which
// its pool owns, shrink in place and its dictionary stays. A borrowed DICT
// vector's codes belong to the cache, so it is flattened instead.
func (v *Vector) shrinkDictByRows(sels []int64) {
	codes := v.data[:v.length]
	for i, sel := range sels {
		codes[i] = codes[sel]
	}
	nulls.FilterInPlaceOrdered(&v.nsp, sels)
	v.length = len(sels)
}

// shrinkDictByMask is ShrinkByMask for an owned DICT vector, as
// shrinkDictByRows.
func (v *Vector) shrinkDictByMask(sels *bitmap.Bitmap, negate bool, offset uint64) {
	codes := v.data[:v.length]
	length := sels.Count()
	if !negate {
		keepFixedByMask(codes, sels, offset)
		nulls.FilterByMaskInPlaceWithOffset(&v.nsp, sels, false, offset)
		v.length = length
	} else if length > 0 {
		removeFixedByMask(codes, sels, offset)
		nulls.FilterByMaskInPlaceWithOffset(&v.nsp, sels, true, offset)
		v.length -= length
	}
}

// ---------------------------------------------------------------------------
// Flattening

var (
	dictFlattenOwned    atomic.Int64
	dictFlattenBorrowed atomic.Int64
)

// DictFlattenCounts reports how many DICT vectors were flattened in place:
// owned ones and borrowed ones (charged to their query's pool).
func DictFlattenCounts() (owned, borrowed int64) {
	return dictFlattenOwned.Load(), dictFlattenBorrowed.Load()
}

// ChargeFlattenTo makes a read-only DICT vector without a pool a borrowed
// one: its data and area stay where they are, owned by someone else (the
// memory cache), and a flatten allocates from mp, which then owns the FLAT
// vector. The caller frees v with mp when done. It does nothing to any other
// vector.
func (v *Vector) ChargeFlattenTo(mp *mpool.MPool) {
	if v.class == DICT && v.mp == nil && mp != nil {
		v.class = dictRef
		v.mp = mp
	}
}

// Flatten makes a DICT vector FLAT in place; it does nothing to any other
// vector. The FLAT vector is always owned by a query's pool: a DICT vector
// with a pool allocates from it, and a borrowed one (see ChargeFlattenTo)
// becomes an owned FLAT vector of the pool it was borrowed with, which its
// borrower frees like any owned vector. A DICT vector without a pool cannot
// be flattened.
func (v *Vector) Flatten() error {
	if v.class < DICT {
		return nil
	}
	return v.flatten()
}

// mustFlatten is Flatten for accessors without an error result: a failure
// panics, like any other pool exhaustion there.
func (v *Vector) mustFlatten() {
	if err := v.flatten(); err != nil {
		// A capacity rejection panics as a direct MPool capacity error, as
		// mpool reports one at an operator boundary: it survives remote
		// pipeline encoding and stays retryable for spilling operators.
		if mpool.IsRetryableAllocationCapacity(err) {
			panic(moerr.NewMPoolCapacityNoCtxf("dictionary flatten: %v", err))
		}
		panic(err)
	}
}

func errDictWithoutPool() error {
	return moerr.NewInternalErrorNoCtx("dictionary vector without a pool cannot be flattened")
}

func (v *Vector) flatten() error {
	if v.mp == nil {
		return errDictWithoutPool()
	}
	size := v.typ.TypeSize()
	n := v.length
	varlen := v.typ.IsVarlen()
	data, err := v.mp.Alloc(n*size, true)
	if err != nil {
		return err
	}
	dictExpand(data, v.data[:n], v.area, size)
	if v.class == dictRef {
		var area []byte
		if varlen && len(v.area) > 0 {
			if area, err = v.mp.Alloc(len(v.area), true); err != nil {
				v.mp.Free(data)
				return err
			}
			copy(area, v.area)
		}
		var owned nulls.Nulls
		if v.nsp.IsEmpty() {
			owned.Init(v.mp)
		} else if err = owned.InitWith(&v.nsp, v.mp); err != nil {
			v.mp.Free(data)
			v.mp.Free(area)
			return err
		}
		v.nsp.Free()
		v.nsp = owned
		v.data, v.area = data, area
		dictFlattenBorrowed.Add(1)
	} else {
		v.mp.Free(v.data)
		if !varlen {
			// A varlen dictionary's area keeps the long strings the new
			// descriptors point to.
			v.mp.Free(v.area)
			v.area = nil
		}
		v.data = data
		dictFlattenOwned.Add(1)
	}
	v.class = FLAT
	return nil
}

// dictExpand writes the value of every code into dst, typeSize bytes per row,
// and a zero value for each NULL row. For a varlen type the descriptors point
// into the dictionary's area.
func dictExpand(dst []byte, codes []uint8, area []byte, size int) {
	if len(codes) == 0 {
		return
	}
	entries := area[dictHeaderSize:]
	switch size {
	case 4:
		dictExpandFixed[uint32](dst, codes, entries)
	case 8:
		dictExpandFixed[uint64](dst, codes, entries)
	case 16:
		dictExpandFixed[[2]uint64](dst, codes, entries)
	case types.VarlenaSize:
		dictExpandFixed[[3]uint64](dst, codes, entries)
	default:
		for i, c := range codes {
			out := dst[i*size : (i+1)*size]
			if c == DictNullCode {
				clear(out)
				continue
			}
			copy(out, entries[int(c)*size:])
		}
	}
}

func dictExpandFixed[T any](dst []byte, codes []uint8, entries []byte) {
	var zero T
	size := sizeOf[T]()
	out := viewAs[T](dst, len(codes))
	dict := viewAs[T](entries, len(entries)/size)
	for i, c := range codes {
		if c == DictNullCode {
			out[i] = zero
			continue
		}
		out[i] = dict[c]
	}
}

// ---------------------------------------------------------------------------
// Appending DICT rows to a FLAT vector

// dictRows is a set of rows of a DICT vector, in order: a selection list
// when sels is not nil, a bitmap over the first rows rows when mask is not
// nil, else [start, end).
type dictRows struct {
	start, end int
	sels       []int64
	mask       *bitmap.Bitmap
	rows       int
}

func dictRowRange(start, end int) dictRows { return dictRows{start: start, end: end} }

// visit calls f for each row of r, in order.
func (r dictRows) visit(f func(int)) {
	switch {
	case r.sels != nil:
		for _, row := range r.sels {
			f(int(row))
		}
	case r.mask != nil:
		forSelectedRows(r.mask, r.rows, f)
	default:
		for row := r.start; row < r.end; row++ {
			f(row)
		}
	}
}

// dictGatherMinRows is the fewest rows the table kernels take: below it,
// filling the 256-entry table costs more than it saves.
const dictGatherMinRows = 32

// appendDictRowSet appends the rows rs, cnt of them, of the DICT vector w to
// the FLAT vector v, as appendDictRows does. Fixed values of 4, 8 or 16 bytes,
// and strings whose dictionary entries are all inline, go through a typed
// table kernel: one load per row, as a FLAT gather costs.
func (v *Vector) appendDictRowSet(w *Vector, cnt int, rs dictRows, mp *mpool.MPool) error {
	if cnt < dictGatherMinRows {
		return v.appendDictRows(w, cnt, rs.visit, mp)
	}
	size := v.typ.TypeSize()
	kernel := size == 4 || size == 8 || size == 16
	if v.typ.IsVarlen() {
		kernel = dictEntriesInline(w)
	}
	if !kernel {
		return v.appendDictRows(w, cnt, rs.visit, mp)
	}
	if err := v.checkMP(mp); err != nil {
		return err
	}
	hasNull := !w.nsp.IsEmpty()
	if err := extendWithBitmaps(v, cnt, mp, hasNull); err != nil {
		return err
	}
	base := v.length
	dst := v.data[base*size : (base+cnt)*size]
	switch size {
	case 4:
		dictGather[uint32](dst, w, rs)
	case 8:
		dictGather[uint64](dst, w, rs)
	case 16:
		dictGather[[2]uint64](dst, w, rs)
	default:
		dictGather[[3]uint64](dst, w, rs)
	}
	if hasNull {
		k := base
		codes := w.data
		rs.visit(func(r int) {
			if codes[r] == DictNullCode {
				v.nsp.Add(uint64(k))
			}
			k++
		})
	}
	v.setLengthAfterExtend(base + cnt)
	return nil
}

// dictEntriesInline reports whether every dictionary entry of the varlen
// DICT vector w is stored inline, so that copying a descriptor copies the
// value.
func dictEntriesInline(w *Vector) bool {
	var dict Vector
	w.DictEntries(&dict)
	for _, d := range toSliceOfLengthNoTypeCheck[types.Varlena](&dict, dict.length) {
		if !d.IsSmall() {
			return false
		}
	}
	return true
}

// dictGather writes into dst the values of the rows rs of the DICT vector w.
// The table maps every code, the NULL code to the zero value, so the loops
// have no branch and no bounds check.
func dictGather[T any](dst []byte, w *Vector, rs dictRows) {
	size := sizeOf[T]()
	var table [256]T
	if ndv := dictNdv(w.area); ndv > 0 {
		copy(table[:], viewAs[T](w.area[dictHeaderSize:], ndv))
	}
	out := viewAs[T](dst, len(dst)/size)
	codes := w.data
	switch {
	case rs.sels != nil:
		for i, r := range rs.sels {
			out[i] = table[codes[r]]
		}
	case rs.mask != nil && 2*len(out) >= rs.rows:
		dictGatherDense(out, &table, codes, rs.mask, rs.rows)
	case rs.mask != nil:
		words := maskWords(rs.mask, rs.rows)
		mr := newMaskReader(rs.mask)
		k := 0
		for i := 0; i < words; i++ {
			word := mr.word(i)
			if i == (rs.rows-1)/64 && rs.rows%64 != 0 {
				word &= ^uint64(0) >> uint(64-rs.rows%64)
			}
			base := 64 * i
			for word != 0 {
				out[k] = table[codes[base+bits.TrailingZeros64(word)]]
				k++
				word &= word - 1
			}
		}
	default:
		for i, c := range codes[rs.start:rs.end] {
			out[i] = table[c]
		}
	}
}

// dictGatherDense writes into out, in order, table[codes[r]] for every row
// r below rows set in mask, a selection of at least half the rows; out has
// exactly one slot per selected row.
//
// A filter that keeps most rows leaves words with a few holes: only a quarter
// of the words of a 98% selection are full. A word is therefore written row
// by row without a branch: every row's value is stored at the next slot, and
// the slot advances by the row's mask bit, so a rejected row is overwritten
// by the next selected one. The stores stay inside the 64 slots from the
// word's first, which must be inside out; the slot past the word's last
// selected row is the next word's or a later row's, and is rewritten before
// the gather ends. A full word takes a plain loop; a word too close to the
// end of out visits its set bits.
func dictGatherDense[T any](out []T, table *[256]T, codes []uint8, mask *bitmap.Bitmap, rows int) {
	words := maskWords(mask, rows)
	mr := newMaskReader(mask)
	k := 0
	for i := 0; i < words; i++ {
		word := selectedWord(&mr, i, rows)
		base := 64 * i
		if base+64 <= len(codes) && k+64 <= len(out) {
			src := (*[64]uint8)(codes[base : base+64])
			d := (*[64]T)(out[k : k+64])
			if word == ^uint64(0) {
				for j := range d {
					d[j] = table[src[j]]
				}
				k += 64
				continue
			}
			// word is not full, so n stays below 64 and n&63 == n.
			n := 0
			for j := range src {
				d[n&63] = table[src[j]]
				n += int(word>>uint(j)) & 1
			}
			k += n
			continue
		}
		for ; word != 0; word &= word - 1 {
			out[k] = table[codes[base+bits.TrailingZeros64(word)]]
			k++
		}
	}
}

// appendDictRows appends cnt rows of the DICT vector w to the FLAT vector v,
// in the order rows visits them. v must be writable with pool mp.
func (v *Vector) appendDictRows(w *Vector, cnt int, rows func(visit func(r int)), mp *mpool.MPool) error {
	if cnt == 0 {
		return nil
	}
	if err := v.checkMP(mp); err != nil {
		return err
	}
	hasNull := !w.nsp.IsEmpty()
	if err := extendWithBitmaps(v, cnt, mp, hasNull); err != nil {
		return err
	}
	out := v.length
	size := v.typ.TypeSize()
	if !v.typ.IsVarlen() {
		entries := w.area[dictHeaderSize:]
		rows(func(r int) {
			dst := v.data[out*size : (out+1)*size]
			if c := w.data[r]; c == DictNullCode {
				clear(dst)
				v.nsp.Add(uint64(out))
			} else {
				copy(dst, entries[int(c)*size:])
			}
			out++
		})
		v.setLengthAfterExtend(out)
		return nil
	}
	// Grow the area once, by the long strings the selected rows carry.
	total := 0
	rows(func(r int) {
		if d := w.dictVarlenaAt(r); !d.IsSmall() {
			_, l := d.OffsetLen()
			total += int(l)
		}
	})
	if err := pregrowVarlenaArea(v, total, mp); err != nil {
		return err
	}
	col := toSliceOfLengthNoTypeCheck[types.Varlena](v, v.length+cnt)
	var err error
	rows(func(r int) {
		if err != nil {
			return
		}
		c := w.data[r]
		switch {
		case c == DictNullCode:
			col[out] = types.Varlena{}
			v.nsp.Add(uint64(out))
		default:
			d := w.dictVarlenaAt(r)
			if d.IsSmall() {
				col[out] = *d
			} else {
				payload := d.GetByteSlice(w.area)
				if err = buildVarlenaNoInline(v, &col[out], &payload, mp); err != nil {
					return
				}
			}
		}
		out++
	})
	v.setLengthAfterExtend(out)
	return err
}

// ---------------------------------------------------------------------------
// Copies

// dictCloneFlat returns rows [start, end) of the DICT vector v as a new FLAT
// vector of mp. v is only read.
func (v *Vector) dictCloneFlat(start, end int, mp *mpool.MPool) (*Vector, error) {
	w := NewVec(v.typ, mp)
	if err := w.appendDictRowSet(v, end-start, dictRowRange(start, end), mp); err != nil {
		w.Free(mp)
		return nil, err
	}
	w.sorted = v.sorted
	return w, nil
}

// ---------------------------------------------------------------------------
// Wire validation

// validateDictBinary checks a DICT encoding. Constant-time checks always run;
// with validateValues it also checks every code, the NULL rows, the entries'
// order and the varlen descriptors.
func validateDictBinary(
	typ types.Type,
	length uint32,
	data, area []byte,
	nsp *nulls.Nulls,
	validateValues bool,
) error {
	if !DictTypeEligible(typ) {
		return moerr.NewInvalidInputNoCtx("invalid dictionary vector type")
	}
	if uint64(len(data)) != uint64(length) {
		return moerr.NewInvalidInputNoCtx("invalid dictionary vector codes size")
	}
	if len(area) < dictHeaderSize {
		return moerr.NewInvalidInputNoCtx("invalid dictionary vector header")
	}
	ndv := dictNdv(area)
	size := typ.TypeSize()
	if ndv > DictMaxEntries || uint64(len(area)) < uint64(dictHeaderSize+ndv*size) {
		return moerr.NewInvalidInputNoCtx("invalid dictionary vector entries")
	}
	if dictFlags(area)&^dictFlagCanonical != 0 {
		return moerr.NewInvalidInputNoCtx("invalid dictionary vector flags")
	}
	if !typ.IsVarlen() && len(area) != dictHeaderSize+ndv*size {
		return moerr.NewInvalidInputNoCtx("invalid dictionary vector area size")
	}
	if !validateValues {
		return nil
	}
	hasNull := !nsp.IsEmpty()
	for i, c := range data {
		isNull := hasNull && nsp.Contains(uint64(i))
		if isNull != (c == DictNullCode) || !isNull && int(c) >= ndv {
			return moerr.NewInvalidInputNoCtx("invalid dictionary vector code")
		}
	}
	var view Vector
	(&Vector{typ: typ, class: DICT, area: area}).DictEntries(&view)
	if typ.IsVarlen() {
		if err := validateVectorBinary(FLAT, typ, uint32(ndv), view.data, area, &view.nsp, true); err != nil {
			return err
		}
	}
	if dictFlags(area)&dictFlagCanonical != 0 {
		for c := 1; c < ndv; c++ {
			if bytes.Compare(view.dictEntryBytes(c-1), view.dictEntryBytes(c)) >= 0 {
				return moerr.NewInvalidInputNoCtx("invalid dictionary vector order")
			}
		}
	}
	return nil
}

// dictEntryBytes returns row c of a FLAT dictionary view: the payload for a
// varlen type, the value's bytes otherwise.
func (v *Vector) dictEntryBytes(c int) []byte {
	if v.typ.IsVarlen() {
		return varlenaAt(v.data, c*types.VarlenaSize).GetByteSlice(v.area)
	}
	size := v.typ.TypeSize()
	return v.data[c*size : (c+1)*size]
}

// ---------------------------------------------------------------------------
// Resets and checked reads

// dropDict lets go of a DICT vector's codes and dictionary ahead of a reset
// to FLAT. A borrowed vector or one without a pool only drops its references,
// and a borrowed one becomes read-only again; an owned one keeps its codes
// buffer as data capacity and its area for reuse.
func (v *Vector) dropDict() {
	switch {
	case v.class == dictRef:
		v.mp = nil
		v.data, v.area = nil, nil
	case v.class == DICT && v.mp == nil:
		v.data, v.area = nil, nil
	}
}

// dictBytesAtChecked is GetBytesAtChecked for a DICT vector: it trusts no
// code or descriptor. i is a valid row.
func (v *Vector) dictBytesAtChecked(i int) ([]byte, error) {
	if !v.typ.IsVarlen() || i >= len(v.data) || len(v.area) < dictHeaderSize {
		return nil, moerr.NewInvalidInputNoCtx("invalid vector varlen row")
	}
	c := v.data[i]
	if c == DictNullCode {
		return nil, nil
	}
	off := dictHeaderSize + int(c)*types.VarlenaSize
	if int(c) >= dictNdv(v.area) || off+types.VarlenaSize > len(v.area) {
		return nil, moerr.NewInvalidInputNoCtx("invalid dictionary vector code")
	}
	descriptor := varlenaAt(v.area, off)
	if !descriptor.IsSmall() {
		offset, size := descriptor.OffsetLen()
		if uint64(offset) > uint64(len(v.area)) || uint64(size) > uint64(len(v.area))-uint64(offset) {
			return nil, moerr.NewInvalidInputNoCtx("invalid vector varlen offset")
		}
	}
	return descriptor.GetByteSlice(v.area), nil
}

// ---------------------------------------------------------------------------
// Marshal

// DictMarshalSizeEstimate is the marshaled size of a DICT vector of rows rows
// and ndv entries of typ, with a NULL bitmap if hasNulls, before encoding it:
// what a cache predicts for an entry it has not built yet. It leaves out the
// bytes of strings too long to inline, which only the values tell.
func DictMarshalSizeEstimate(typ types.Type, rows, ndv int, hasNulls bool) int {
	total := 1 + types.TSize + 4 + 4 + 4 + 4 + 1 + rows + dictHeaderSize + ndv*typ.TypeSize()
	if hasNulls {
		total += bitmap.MarshalHeaderSize + (rows+63)/64*8
	}
	return total
}

// prepareMarshalDict plans the wire form of a DICT vector: its codes and its
// whole area, as they are.
func (v *Vector) prepareMarshalDict() (MarshalBinaryPlan, error) {
	const maxWireBuffer = uint64(^uint32(0))
	if len(v.data) < v.length || len(v.area) < dictHeaderSize {
		return MarshalBinaryPlan{}, moerr.NewInvalidInputNoCtx(
			"dictionary vector is shorter than its marshal length",
		)
	}
	dataLength := uint64(v.length)
	areaLength := uint64(len(v.area))
	nullLength := uint64(v.nsp.MarshalSize())
	if areaLength > maxWireBuffer || nullLength > maxWireBuffer {
		return MarshalBinaryPlan{}, moerr.NewInvalidInputNoCtx(
			"vector buffer exceeds marshal format",
		)
	}
	total := uint64(1+types.TSize+4+4+4+4+1) + dataLength + areaLength + nullLength
	if total > uint64(^uint(0)>>1) {
		return MarshalBinaryPlan{}, moerr.NewInvalidInputNoCtx(
			"vector marshal size exceeds platform limit",
		)
	}
	return MarshalBinaryPlan{
		vector:     v,
		size:       int(total),
		dataLength: uint32(dataLength),
		areaLength: uint32(areaLength),
		nullLength: uint32(nullLength),
	}, nil
}

// ---------------------------------------------------------------------------
// Sources

// dictSource reports whether w is a DICT source v can append from directly.
// A DICT source that v aliases is flattened instead (v is about to be
// written), as is anything a caller cannot read natively.
func (v *Vector) dictSource(w *Vector) (bool, error) {
	if w.class < DICT {
		return false, nil
	}
	if v == w || v.dataAliases(w) || byteSlicesOverlap(v.area, w.area) {
		return false, w.flatten()
	}
	return true, nil
}

// flatSource flattens a DICT vector about to be read as FLAT by code that
// does not read dictionaries. It does nothing to any other vector.
func flatSource(w *Vector) error {
	if w == nil || w.class < DICT {
		return nil
	}
	return w.flatten()
}

func dictRange(start, end int) func(visit func(int)) {
	return func(visit func(int)) {
		for r := start; r < end; r++ {
			visit(r)
		}
	}
}

// unionDictBatch is UnionBatch for a DICT source: rows [offset, offset+cnt)
// of w, or, with flags, row offset+i for every flags[i] != 0.
func (v *Vector) unionDictBatch(w *Vector, offset int64, cnt int, flags []uint8, mp *mpool.MPool) error {
	start := int(offset)
	if flags == nil {
		return v.appendDictRowSet(w, cnt, dictRowRange(start, start+cnt), mp)
	}
	n := 0
	for _, f := range flags {
		if f != 0 {
			n++
		}
	}
	return v.appendDictRows(w, n, func(visit func(int)) {
		for i, f := range flags {
			if f != 0 {
				visit(start + i)
			}
		}
	}, mp)
}
