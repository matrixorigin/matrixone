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

package sort

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const (
	// radixMinRows is the smallest selector count sorted by radix; smaller ranges of
	// at least keyedMinRows rows are sorted by packed keys.
	radixMinRows = 2048
	keyedMinRows = 16
	// radixSamplePairs is the number of neighbour pairs checked for order.
	radixSamplePairs = 512
	// stringKeyLevels is how many 8-byte key levels a string run is sorted by before
	// the rest of its ties go to the comparator.
	stringKeyLevels = 8
)

// keyKind is how a column turns into sort keys.
type keyKind uint8

const (
	noKeys keyKind = iota
	// fixedKeys: one exact key per value (integer-like, decimal64, a float in SQL order).
	fixedKeys
	// decimal128Keys: the high and the low word, sorted as two stable passes.
	decimal128Keys
	// rawStringKeys and generalCIStringKeys: 8 bytes at a time of the bytes or of the
	// utf8mb4_general_ci comparison key; runs of equal keys go to the next 8 bytes, and
	// past stringKeyLevels to the comparator.
	rawStringKeys
	generalCIStringKeys
)

type radixInt interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// keyKindOf returns how typ is keyed and the width of its keys. A float has keys only
// in SQL order; a string orders by its bytes unless SQL order uses its case-insensitive
// collation, of which only utf8mb4_general_ci has prefix keys.
func keyKindOf(typ types.Type, sqlOrder bool) (keyKind, uint) {
	// typeswitch:partial low-precision floats and decimal256 keep the comparator sort
	switch typ.Oid {
	case types.T_int8, types.T_uint8:
		return fixedKeys, 8
	case types.T_int16, types.T_uint16, types.T_year, types.T_enum:
		return fixedKeys, 16
	case types.T_int32, types.T_uint32, types.T_date:
		return fixedKeys, 32
	case types.T_int64, types.T_uint64, types.T_datetime, types.T_time, types.T_timestamp, types.T_decimal64:
		return fixedKeys, 64
	case types.T_float32:
		if sqlOrder {
			return fixedKeys, 32
		}
	case types.T_float64:
		if sqlOrder {
			return fixedKeys, 64
		}
	case types.T_decimal128:
		return decimal128Keys, 64
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_binary, types.T_varbinary, types.T_datalink:
		if !sqlOrder || !types.IsCaseInsensitiveCollation(typ.Charset) {
			return rawStringKeys, 64
		}
		if typ.Charset == types.CharsetUTF8 {
			return generalCIStringKeys, 64
		}
	}
	return noKeys, 0
}

// float32SQLKey maps v to a key whose unsigned order is SQL ascending order: -0 equals +0
// and every NaN is one value above +Inf.
func float32SQLKey(v float32) uint64 {
	if v != v {
		return math.MaxUint32
	}
	if v == 0 {
		return 1 << 31
	}
	b := math.Float32bits(v)
	if b&(1<<31) != 0 {
		return uint64(^b)
	}
	return uint64(b | 1<<31)
}

// float64SQLKey is float32SQLKey for float64.
func float64SQLKey(v float64) uint64 {
	if v != v {
		return math.MaxUint64
	}
	if v == 0 {
		return 1 << 63
	}
	b := math.Float64bits(v)
	if b&(1<<63) != 0 {
		return ^b
	}
	return b | 1<<63
}

// intBias is the bias that flips the sign bit of a signed type of bits, so that unsigned
// key order is value order.
func intBias(oid types.T, bits uint) uint64 {
	switch oid {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_enum:
		return 0
	}
	return 1 << (bits - 1)
}

// fillKeys writes the key of each row of os to dst: ascending keys when asc, otherwise
// the keys of the sort order (DESC inverts every key but a float NaN's, which is last in
// both directions). vec has keys of width bits.
func fillKeys(dst []uint64, os []int64, vec *vector.Vector, desc, asc bool, bits uint) {
	oid := vec.GetType().Oid
	invert := desc && !asc
	// typeswitch:partial the other floats have no keys; see keyKindOf
	switch oid {
	case types.T_float32:
		fillFloat32Keys(dst, os, vector.MustFixedColNoTypeCheck[float32](vec), invert)
		return
	case types.T_float64:
		fillFloat64Keys(dst, os, vector.MustFixedColNoTypeCheck[float64](vec), invert)
		return
	}
	mask := uint64(math.MaxUint64) >> (64 - bits)
	flip := intBias(oid, bits)
	if invert {
		flip = ^flip & mask
	}
	// typeswitch:partial decimal128 is keyed by fillDecimal128Keys; decimal256 has no keys
	switch oid {
	case types.T_int8:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[int8](vec), mask, flip)
	case types.T_int16:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[int16](vec), mask, flip)
	case types.T_int32:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[int32](vec), mask, flip)
	case types.T_int64:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[int64](vec), mask, flip)
	case types.T_uint8:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[uint8](vec), mask, flip)
	case types.T_uint16:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[uint16](vec), mask, flip)
	case types.T_uint32:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[uint32](vec), mask, flip)
	case types.T_uint64:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[uint64](vec), mask, flip)
	case types.T_date:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.Date](vec), mask, flip)
	case types.T_datetime:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.Datetime](vec), mask, flip)
	case types.T_time:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.Time](vec), mask, flip)
	case types.T_timestamp:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.Timestamp](vec), mask, flip)
	case types.T_year:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.MoYear](vec), mask, flip)
	case types.T_enum:
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.Enum](vec), mask, flip)
	case types.T_decimal64:
		// a two's complement coefficient; every value of a vector has its scale
		fillIntKeys(dst, os, vector.MustFixedColNoTypeCheck[types.Decimal64](vec), mask, flip)
	}
}

func fillIntKeys[T radixInt](dst []uint64, os []int64, col []T, mask, flip uint64) {
	for i, row := range os {
		dst[i] = uint64(col[row])&mask ^ flip
	}
}

func fillFloat32Keys(dst []uint64, os []int64, col []float32, invert bool) {
	for i, row := range os {
		v := col[row]
		k := float32SQLKey(v)
		if invert && v == v {
			k = ^k & math.MaxUint32
		}
		dst[i] = k
	}
}

func fillFloat64Keys(dst []uint64, os []int64, col []float64, invert bool) {
	for i, row := range os {
		v := col[row]
		k := float64SQLKey(v)
		if invert && v == v {
			k = ^k
		}
		dst[i] = k
	}
}

// fillDecimal128Keys writes the high word (sign bit flipped) or the low word of each
// row's two's complement coefficient: sorting by the low word and then, stably, by the
// high word orders the values. invert reverses the order.
func fillDecimal128Keys(dst []uint64, os []int64, col []types.Decimal128, invert, high bool) {
	for i, row := range os {
		x := col[row]
		k := x.B0_63
		if high {
			k = x.B64_127 ^ 1<<63
		}
		if invert {
			k = ^k
		}
		dst[i] = k
	}
}

// fillStringKeys writes key bytes [8*level, 8*level+8) of each row, zero padded: of its
// bytes for rawStringKeys, of its utf8mb4_general_ci comparison key for
// generalCIStringKeys. It reports whether any row has key bytes at 8*level; when none
// has, the rows' keys gave no order at this level.
func fillStringKeys(dst []uint64, os []int64, vec *vector.Vector, kind keyKind, invert bool, level int) bool {
	data, area := vector.MustVarlenaRawData(vec)
	var buf [8*stringKeyLevels + 3]byte
	off := 8 * level
	any := false
	for i, row := range os {
		v := data[row].GetByteSlice(area)
		var b [8]byte
		if ok, more := false, false; kind == generalCIStringKeys {
			if ok, more = collation.GeneralCIKeyBytesASCII(&b, v, off); ok {
				any = any || more
			} else {
				v, _ = collation.UTF8MB4GeneralCI.KeyPrefix(buf[:0], v, off+8)
			}
			if ok {
				v = nil
			}
		}
		if len(v) > off {
			copy(b[:], v[off:])
			any = true
		}
		k := binary.BigEndian.Uint64(b[:])
		if invert {
			k = ^k
		}
		dst[i] = k
	}
	return any
}

// sortStringRuns sorts each run of equal level keys of os (keys holds them, os sorted by
// them) by the next level, and past stringKeyLevels or for a short run by the
// comparator. A run whose keys end before the next level holds equal values: a
// general_ci key has no zero byte, and raw values are equal when their lengths are.
// Buffers are as for sortByKeyBuffers.
func sortStringRuns(os []int64, keys, tmp []uint64, rows, tmpRows []uint32, vec *vector.Vector,
	kind keyKind, desc, sqlOrder bool, level int) {
	n := len(os)
	for s := 0; s < n; {
		e := s + 1
		for e < n && keys[e] == keys[s] {
			e++
		}
		if e-s > 1 {
			run := os[s:e]
			switch {
			case e-s < keyedMinRows || level+1 >= stringKeyLevels:
				sortVarlenaByCompare(desc, run, vec, sqlOrder)
			case !fillStringKeys(keys[s:e], run, vec, kind, desc, level+1):
				if kind == rawStringKeys && !equalLengths(run, vec) {
					sortVarlenaByCompare(desc, run, vec, sqlOrder)
				}
			default:
				var rr, tr []uint32
				if rows != nil {
					rr, tr = rows[s:e], tmpRows[s:e]
				}
				sortByKeyBuffers(run, keys[s:e], tmp[s:e], rr, tr, 64)
				sortStringRuns(run, keys[s:e], tmp[s:e], rr, tr, vec, kind, desc, sqlOrder, level+1)
			}
		}
		s = e
	}
}

// equalLengths reports whether every row of os has the same byte length.
func equalLengths(os []int64, vec *vector.Vector) bool {
	data, area := vector.MustVarlenaRawData(vec)
	n := len(data[os[0]].GetByteSlice(area))
	for _, row := range os[1:] {
		if len(data[row].GetByteSlice(area)) != n {
			return false
		}
	}
	return true
}

// RadixScratchFor returns the RadixKeys and RadixRows lengths that sorting the rows of vec,
// the first sort key, of semantic type typ, would use: zero when there are too few rows,
// its type has no keys, or a sample of its rows in order shows them already ordered, so a
// caller reserves nothing for a sort the comparator does. The rows may still decline at
// sort time; a scratch smaller than this then also falls back to the comparator.
func RadixScratchFor(vec *vector.Vector, typ types.Type, sqlOrder bool) (keys, rowIdx int) {
	n := vec.Length()
	if vec.IsConst() || n < radixMinRows {
		return 0, 0
	}
	view := vectorWithSemanticType(vec, typ)
	kind, bits := keyKindOf(*view.GetType(), sqlOrder)
	if kind == noKeys || inputOrdered(kind, nil, n, view, bits) {
		return 0, 0
	}
	return RadixScratchRows(*view.GetType(), sqlOrder, n)
}

// RadixScratchRows returns the lengths of ByVectorsScratch.RadixKeys and RadixRows that
// sorting rows non-null rows of typ needs: zero when they are not radix sorted.
func RadixScratchRows(typ types.Type, sqlOrder bool, rows int) (keys, rowIdx int) {
	if rows < radixMinRows {
		return 0, 0
	}
	kind, bits := keyKindOf(typ, sqlOrder)
	switch {
	case kind == noKeys:
		return 0, 0
	case bits <= 32:
		return 2 * rows, 0
	default:
		return 2 * rows, 2 * rows
	}
}

// trySortByKeys sorts the non-null selectors os by vec with keys and reports whether it
// did: a radix sort from radixMinRows rows, a comparison sort of packed keys from
// keyedMinRows. It declines a type without keys, a small range, a large range whose
// sampled neighbours all rise or all fall (pdqsort finishes those in about one pass); os
// is unchanged when it declines. A
// large range uses scratch, or allocates when scratch is nil; it declines when scratch is
// smaller than RadixScratchRows.
func trySortByKeys(desc bool, os []int64, vec *vector.Vector, sqlOrder bool, scratch *ByVectorsScratch) bool {
	n := len(os)
	if n < keyedMinRows {
		return false
	}
	kind, bits := keyKindOf(*vec.GetType(), sqlOrder)
	if kind == noKeys {
		return false
	}
	var keys, tmp []uint64
	var rows, tmpRows []uint32
	if n <= 256 {
		var small [512]uint64
		keys, tmp = small[:n], small[n:2*n]
	} else if n < radixMinRows {
		var medium [2 * radixMinRows]uint64
		keys, tmp = medium[:n], medium[n:2*n]
	} else {
		if inputOrdered(kind, os, len(os), vec, bits) {
			return false
		}
		nk, nr := RadixScratchRows(*vec.GetType(), sqlOrder, n)
		var kb []uint64
		var rb []uint32
		if scratch == nil {
			kb, rb = make([]uint64, nk), make([]uint32, nr)
		} else {
			if cap(scratch.RadixKeys) < nk || cap(scratch.RadixRows) < nr {
				return false
			}
			kb, rb = scratch.RadixKeys[:nk], scratch.RadixRows[:nr]
		}
		keys, tmp = kb[:n], kb[n:]
		if nr > 0 {
			rows, tmpRows = rb[:n], rb[n:]
		}
	}
	switch kind {
	case fixedKeys:
		fillKeys(keys, os, vec, desc, false, bits)
		sortByKeyBuffers(os, keys, tmp, rows, tmpRows, bits)
	case decimal128Keys:
		col := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		fillDecimal128Keys(keys, os, col, desc, false)
		sortByKeyBuffers(os, keys, tmp, rows, tmpRows, 64)
		fillDecimal128Keys(keys, os, col, desc, true)
		sortByKeyBuffers(os, keys, tmp, rows, tmpRows, 64)
	default:
		fillStringKeys(keys, os, vec, kind, desc, 0)
		sortByKeyBuffers(os, keys, tmp, rows, tmpRows, 64)
		sortStringRuns(os, keys, tmp, rows, tmpRows, vec, kind, desc, sqlOrder, 0)
	}
	return true
}

// sortByKeyBuffers stably sorts os by keys (keys[i] is os[i]'s key, ascending unsigned
// order) and leaves keys sorted with it. tmp has len(os) elements; rows and tmpRows too
// when bits > 32 and len(os) >= radixMinRows. Ordered or strictly reversed keys need one
// pass.
func sortByKeyBuffers(os []int64, keys, tmp []uint64, rows, tmpRows []uint32, bits uint) {
	switch keysOrder(keys) {
	case keysAscending:
		return
	case keysDescending:
		slices.Reverse(os)
		slices.Reverse(keys)
		return
	}
	switch {
	case len(os) < radixMinRows:
		sortPackedKeys(os, keys, bits, tmp)
	case bits <= 32:
		radixSortPacked(os, keys, tmp, bits)
	default:
		radixSortWide(os, keys, tmp, rows, tmpRows, bits)
	}
}

const (
	keysUnordered = iota
	keysAscending
	keysDescending
)

// keysOrder reports whether keys never fall, strictly fall throughout, or neither.
func keysOrder(keys []uint64) int {
	asc, desc := true, true
	for i := 1; i < len(keys); i++ {
		asc = asc && keys[i-1] <= keys[i]
		desc = desc && keys[i-1] > keys[i]
		if !asc && !desc {
			return keysUnordered
		}
	}
	if asc {
		return keysAscending
	}
	return keysDescending
}

// inputOrdered reports whether radixSamplePairs neighbour pairs of os (the rows 0..n-1
// when os is nil) at pseudo-random positions keep the ascending order of vec's keys (a string's first 8 key bytes) or
// reverse it, with at least one pair that is not equal. For raw strings it also reports
// true when at least half the pairs share their first 8 bytes: comparing such bytes
// costs less than keying them level by level.
func inputOrdered(kind keyKind, os []int64, n int, vec *vector.Vector, bits uint) bool {
	var rows [2 * radixSamplePairs]int64
	var keys, low [2 * radixSamplePairs]uint64
	x := uint64(n)*0x9e3779b97f4a7c15 | 1
	for k := 0; k < radixSamplePairs; k++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		i := int(x % uint64(n-1))
		if os == nil {
			rows[2*k], rows[2*k+1] = int64(i), int64(i+1)
		} else {
			rows[2*k], rows[2*k+1] = os[i], os[i+1]
		}
	}
	switch kind {
	case fixedKeys:
		fillKeys(keys[:], rows[:], vec, false, true, bits)
	case decimal128Keys:
		col := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		fillDecimal128Keys(keys[:], rows[:], col, false, true)
		fillDecimal128Keys(low[:], rows[:], col, false, false)
	default:
		fillStringKeys(keys[:], rows[:], vec, kind, false, 0)
	}
	var rises, falls int
	for k := 0; k < 2*radixSamplePairs; k += 2 {
		a, b := keys[k], keys[k+1]
		if a == b {
			a, b = low[k], low[k+1]
		}
		if a < b {
			rises++
		} else if a > b {
			falls++
		}
	}
	if kind == rawStringKeys && 2*(rises+falls) <= radixSamplePairs {
		return true
	}
	return (rises == 0) != (falls == 0)
}

// sortPackedKeys sorts os (fewer than 2^32 rows) by keys with a comparison sort of key and
// position packed into one uint64; a key wider than 32 bits sorts by its high half, then
// each run of equal high halves by its low half. packed has len(os) elements.
func sortPackedKeys(os []int64, keys []uint64, bits uint, packed []uint64) {
	n := len(os)
	shift := uint(0)
	if bits > 32 {
		shift = 32
	}
	for i, k := range keys {
		packed[i] = k>>shift<<32 | uint64(i)
	}
	slices.Sort(packed)
	if bits > 32 {
		for s := 0; s < n; {
			hi := packed[s] >> 32
			e := s + 1
			for e < n && packed[e]>>32 == hi {
				e++
			}
			if e-s > 1 {
				for j := s; j < e; j++ {
					p := uint32(packed[j])
					packed[j] = keys[p]<<32 | uint64(p)
				}
				slices.Sort(packed[s:e])
			}
			s = e
		}
	}
	for i, p := range packed {
		packed[i] = uint64(uint32(p))
	}
	permuteInPlace(os, keys, packed)
}

// permuteInPlace moves os[from[i]] and keys[from[i]] to position i, following the
// permutation's cycles; it marks from with its top bit.
func permuteInPlace(os []int64, keys, from []uint64) {
	const done = 1 << 63
	for i := range from {
		if from[i]&done != 0 {
			continue
		}
		row, key := os[i], keys[i]
		j := i
		for {
			k := int(from[j])
			from[j] |= done
			if k == i {
				os[j], keys[j] = row, key
				break
			}
			os[j], keys[j] = os[k], keys[k]
			j = k
		}
	}
}

// radixDigits counts the 8-bit digits of every key.
func radixDigits(keys []uint64, bits uint) (counts [8][256]int, digits int) {
	digits = int(bits+7) / 8
	c0, c1, c2, c3 := &counts[0], &counts[1], &counts[2], &counts[3]
	switch digits {
	case 1:
		for _, k := range keys {
			c0[byte(k)]++
		}
	case 2:
		for _, k := range keys {
			c0[byte(k)]++
			c1[byte(k>>8)]++
		}
	case 4:
		for _, k := range keys {
			c0[byte(k)]++
			c1[byte(k>>8)]++
			c2[byte(k>>16)]++
			c3[byte(k>>24)]++
		}
	default:
		c4, c5, c6, c7 := &counts[4], &counts[5], &counts[6], &counts[7]
		for _, k := range keys {
			c0[byte(k)]++
			c1[byte(k>>8)]++
			c2[byte(k>>16)]++
			c3[byte(k>>24)]++
			c4[byte(k>>32)]++
			c5[byte(k>>40)]++
			c6[byte(k>>48)]++
			c7[byte(k>>56)]++
		}
	}
	return
}

// prefixSums turns a digit's counts into start offsets; it reports false when every key
// shares the digit, so the pass can be skipped.
func prefixSums(cnt *[256]int, first byte, n int) bool {
	if cnt[first] == n {
		return false
	}
	sum := 0
	for b := range cnt {
		c := cnt[b]
		cnt[b] = sum
		sum += c
	}
	return true
}

// radixSortPacked stably sorts os by keys of at most 32 bits: each key is packed above its
// position and only the key's digits are sorted. tmp has len(os) elements.
func radixSortPacked(os []int64, keys, tmp []uint64, bits uint) {
	n := len(os)
	counts, digits := radixDigits(keys, bits)
	for i := range keys {
		keys[i] = keys[i]<<32 | uint64(i)
	}
	src, dst := keys, tmp
	for d := 0; d < digits; d++ {
		shift := uint(32 + 8*d)
		if !prefixSums(&counts[d], byte(src[0]>>shift), n) {
			continue
		}
		cnt := &counts[d]
		for _, v := range src {
			b := byte(v >> shift)
			dst[cnt[b]] = v
			cnt[b]++
		}
		src, dst = dst, src
	}
	for i, row := range os {
		dst[i] = uint64(row)
	}
	for i, v := range src {
		os[i] = int64(dst[uint32(v)])
	}
	for i, v := range src {
		keys[i] = v >> 32
	}
}

// radixSortWide stably sorts os by 64-bit keys, moving each key with its position.
// tmpKeys, idx and tmpIdx have len(os) elements.
func radixSortWide(os []int64, keys, tmpKeys []uint64, idx, tmpIdx []uint32, bits uint) {
	n := len(os)
	orig := keys
	counts, digits := radixDigits(keys, bits)
	for i := range idx {
		idx[i] = uint32(i)
	}
	for d := 0; d < digits; d++ {
		shift := uint(8 * d)
		if !prefixSums(&counts[d], byte(keys[0]>>shift), n) {
			continue
		}
		cnt := &counts[d]
		for j, k := range keys {
			b := byte(k >> shift)
			tmpKeys[cnt[b]] = k
			tmpIdx[cnt[b]] = idx[j]
			cnt[b]++
		}
		keys, tmpKeys = tmpKeys, keys
		idx, tmpIdx = tmpIdx, idx
	}
	for i, row := range os {
		tmpKeys[i] = uint64(row)
	}
	for i, j := range idx {
		os[i] = int64(tmpKeys[j])
	}
	if &keys[0] != &orig[0] {
		copy(orig, keys)
	}
}
