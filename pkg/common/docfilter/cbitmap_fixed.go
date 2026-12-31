// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package docfilter

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/minmax"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// CbitmapBytes returns the memory a dense bitset of nbits keys takes. ok is
// false when it cannot be addressed.
func CbitmapBytes(nbits uint64) (bytes uint64, ok bool) {
	size, ok := cbitmapPayloadBytes(nbits)
	return uint64(size), ok
}

// NewCbitmapFilterIn returns an empty dense bitset over [base, base+nbits) in
// the first CbitmapBytes(nbits) bytes of buf, which it clears. buf is 8-byte
// aligned, stays the caller's and must outlive the filter.
func NewCbitmapFilterIn(buf []byte, base, nbits uint64) (*CbitmapFilter, error) {
	size, ok := cbitmapPayloadBytes(nbits)
	if !ok || nbits == 0 || base > math.MaxUint64-(nbits-1) || size > len(buf) {
		return nil, moerr.NewInternalErrorNoCtx("cbitmap: range does not fit the buffer")
	}
	buf = buf[:size]
	clear(buf)
	binary.LittleEndian.PutUint64(buf, base)
	binary.LittleEndian.PutUint64(buf[8:], nbits)
	f := &CbitmapFilter{buf: buf, words: nativeWords(buf[cbitmapHeaderBytes:]), base: base, nbits: nbits}
	f.refcnt.Store(1)
	return f, nil
}

// IntegerKeyRange returns the smallest and the largest non-NULL key of an
// integer vector, zero-extended as every integer filter sees them, and their
// number. ok is false for any other vector.
func IntegerKeyRange(v *vector.Vector) (lo, hi uint64, count int, ok bool) {
	data, nulls, n, ok := fixedKeys(v)
	if !ok || n == 0 {
		return 0, 0, 0, ok
	}
	switch v.GetType().TypeSize() {
	case 1:
		lo, hi, count = keyRange(types.DecodeSlice[uint8](data), nulls)
	case 2:
		lo, hi, count = keyRange(types.DecodeSlice[uint16](data), nulls)
	case 4:
		lo, hi, count = keyRange(types.DecodeSlice[uint32](data), nulls)
	default:
		lo, hi, count = keyRange(types.DecodeSlice[uint64](data), nulls)
	}
	return lo, hi, count, true
}

// AddFixedVector adds the non-NULL keys of an integer vector, which must all
// lie in the filter's range. It returns false, adding nothing, for a vector of
// another type.
func (f *CbitmapFilter) AddFixedVector(v *vector.Vector) bool {
	data, nulls, n, ok := fixedKeys(v)
	if !ok || n == 0 {
		return ok
	}
	switch v.GetType().TypeSize() {
	case 1:
		addKeys(f.words, f.base, types.DecodeSlice[uint8](data), nulls)
	case 2:
		addKeys(f.words, f.base, types.DecodeSlice[uint16](data), nulls)
	case 4:
		addKeys(f.words, f.base, types.DecodeSlice[uint32](data), nulls)
	default:
		addKeys(f.words, f.base, types.DecodeSlice[uint64](data), nulls)
	}
	return true
}

// AddInt64Atomic adds a flat, non-NULL column to an aligned, pre-cleared
// bitmap. Multiple writers may call it concurrently. A false result can
// leave a partial fill: discard the bitmap after all writers stop. No other
// operation (including testing and Free) may overlap the writers.
func (f *CbitmapFilter) AddInt64Atomic(v *vector.Vector) bool {
	if v == nil || v.GetType().Oid != types.T_int64 || v.IsConst() || v.IsDict() || v.HasNull() ||
		len(f.words) == 0 || uintptr(util.UnsafePointer(&f.words[0]))&7 != 0 {
		return false
	}
	data := v.GetData()
	if v.Length() > len(data)/8 {
		return false
	}
	words, base, width := f.words, f.base, f.nbits
	for _, k := range types.DecodeSlice[uint64](data)[:v.Length()] {
		// The constructor checks that the inclusive range cannot wrap.
		off := k - base
		if off >= width {
			return false
		}
		atomic.OrUint64(&words[off>>6], 1<<(off&63))
	}
	return true
}

// TestFixedVectorInto writes, for each row of an integer vector, 1 to result
// if its key is in the filter and 0 if it is not or is NULL. It returns false,
// writing nothing, for any other vector or a short result. Unlike TestVector
// it does not widen the keys.
func (f *CbitmapFilter) TestFixedVectorInto(v *vector.Vector, result []uint8) bool {
	data, nulls, n, ok := fixedKeys(v)
	if !ok || len(result) < v.Length() {
		return false
	}
	result = result[:v.Length()]
	if n == 0 {
		clear(result)
		return true
	}
	out := result[:n]
	switch v.GetType().TypeSize() {
	case 1:
		testFixedKeys(f.words, f.base, f.nbits, types.DecodeSlice[uint8](data), out)
	case 2:
		testFixedKeys(f.words, f.base, f.nbits, types.DecodeSlice[uint16](data), out)
	case 4:
		testFixedKeys(f.words, f.base, f.nbits, types.DecodeSlice[uint32](data), out)
	default:
		testFixedKeys(f.words, f.base, f.nbits, types.DecodeSlice[uint64](data), out)
	}
	for w, word := range nulls {
		for ; word != 0; word &= word - 1 {
			if i := w*64 + bits.TrailingZeros64(word); i < n {
				out[i] = 0
			}
		}
	}
	if v.IsConst() {
		for i := range result {
			result[i] = result[0]
		}
	}
	return true
}

type fixedKey interface {
	uint8 | uint16 | uint32 | uint64
}

// fixedKeys returns the bytes of the n stored keys of an integer vector and
// their NULL words, nil without a NULL.
func fixedKeys(v *vector.Vector) (data []byte, nulls []uint64, n int, ok bool) {
	data, n, ok = fixedKeyData(v)
	if !ok {
		return nil, nil, 0, false
	}
	return data, nullWords(v, n), n, true
}

// fixedKeyData leaves the NULL bitmap untouched. Sampling the stored keys
// does not need the copy that a borrowed bitmap's words would require.
func fixedKeyData(v *vector.Vector) (data []byte, n int, ok bool) {
	if v == nil || !v.GetType().Oid.IsInteger() {
		return nil, 0, false
	}
	n = physicalRows(v)
	size := n * v.GetType().TypeSize()
	data = v.GetData()
	if len(data) < size {
		return nil, 0, false
	}
	return data[:size], n, true
}

// keyRange and addKeys have no branch on a NULL: at random places it would be
// mispredicted, which costs more than the rest of the loop.
func keyRange[T fixedKey](keys []T, nulls []uint64) (lo, hi uint64, count int) {
	if nulls == nil {
		low, high := minmax.Integer(keys)
		return uint64(low), uint64(high), len(keys)
	}
	low, high := ^T(0), T(0)
	for i, k := range keys {
		null := nulls[i>>6] >> (i & 63) & 1
		all := T(-null) // every bit set for a NULL
		low, high = min(low, k|all), max(high, k&^all)
		count += int(1 - null)
	}
	if count == 0 {
		return 0, 0, 0
	}
	return uint64(low), uint64(high), count
}

func addKeys[T fixedKey](words []uint64, base uint64, keys []T, nulls []uint64) {
	if nulls == nil {
		for _, k := range keys {
			off := uint64(k) - base
			words[off>>6] |= 1 << (off & 63)
		}
		return
	}
	for i, k := range keys {
		null := nulls[i>>6] >> (i & 63) & 1
		off := (uint64(k) - base) &^ -null // a NULL sets nothing in word 0
		words[off>>6] |= (1 - null) << (off & 63)
	}
}

// testFixedKeys has no branch on the key: about half of the probe keys of a
// join may lie outside the range. Such a key reads word 0 and is masked out.
func testFixedKeys[T fixedKey](words []uint64, base, nbits uint64, keys []T, result []uint8) {
	result = result[:len(keys)]
	for i, k := range keys {
		off := uint64(k) - base
		_, in := bits.Sub64(off, nbits, 0) // 1 if off < nbits
		result[i] = uint8(words[(off>>6)&-in] >> (off & 63) & in)
	}
}

// DistinctNeighbors compares up to limit leading keys of an integer vector, NULLs
// included, with the key before them. It returns how many it looked at and how
// many differ, the first one always.
func DistinctNeighbors(v *vector.Vector, limit int) (sampled, distinct int) {
	data, n, ok := fixedKeyData(v)
	if !ok || n == 0 || limit <= 0 {
		return 0, 0
	}
	if v.IsConst() {
		return min(v.Length(), limit), 1
	}
	n = min(n, limit)
	switch v.GetType().TypeSize() {
	case 1:
		return n, distinctNeighbors(types.DecodeSlice[uint8](data)[:n])
	case 2:
		return n, distinctNeighbors(types.DecodeSlice[uint16](data)[:n])
	case 4:
		return n, distinctNeighbors(types.DecodeSlice[uint32](data)[:n])
	default:
		return n, distinctNeighbors(types.DecodeSlice[uint64](data)[:n])
	}
}

func distinctNeighbors[T fixedKey](keys []T) int {
	distinct, prev := 0, ^keys[0]
	for _, k := range keys {
		if k != prev {
			distinct++
		}
		prev = k
	}
	return distinct
}
