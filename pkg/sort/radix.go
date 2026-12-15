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
	"math"
	"slices"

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
)

type radixInt interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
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

// keyBits returns the width of vec's keys, 0 for a type without them. A float has keys
// only in SQL order.
func keyBits(oid types.T, sqlOrder bool) uint {
	switch oid {
	case types.T_int8, types.T_uint8:
		return 8
	case types.T_int16, types.T_uint16, types.T_year, types.T_enum:
		return 16
	case types.T_int32, types.T_uint32, types.T_date:
		return 32
	case types.T_int64, types.T_uint64, types.T_datetime, types.T_time, types.T_timestamp, types.T_decimal64:
		return 64
	case types.T_float32:
		if sqlOrder {
			return 32
		}
	case types.T_float64:
		if sqlOrder {
			return 64
		}
	}
	return 0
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

// RadixScratchRows returns the lengths of ByVectorsScratch.RadixKeys and RadixRows that
// sorting rows non-null rows of typ needs: zero when they are not radix sorted.
func RadixScratchRows(typ types.Type, sqlOrder bool, rows int) (keys, rowIdx int) {
	if rows < radixMinRows {
		return 0, 0
	}
	bits := keyBits(typ.Oid, sqlOrder)
	switch {
	case bits == 0:
		return 0, 0
	case bits <= 32:
		return 2 * rows, 0
	default:
		return 2 * rows, 2 * rows
	}
}

// trySortByKeys sorts the non-null selectors os by vec with keys and reports whether it
// did: a radix sort from radixMinRows rows, a comparison sort of packed keys from
// keyedMinRows. It declines a type without keys, a small range, and a large range whose
// sampled neighbours all rise or all fall (pdqsort finishes those in about one pass). A
// large range uses scratch, or allocates when scratch is nil; it declines when scratch is
// smaller than RadixScratchRows.
func trySortByKeys(desc bool, os []int64, vec *vector.Vector, sqlOrder bool, scratch *ByVectorsScratch) bool {
	n := len(os)
	if n < keyedMinRows {
		return false
	}
	bits := keyBits(vec.GetType().Oid, sqlOrder)
	if bits == 0 {
		return false
	}
	if n < radixMinRows {
		var keys, packed [radixMinRows]uint64
		fillKeys(keys[:n], os, vec, desc, false, bits)
		switch keysOrder(keys[:n]) {
		case keysAscending:
		case keysDescending:
			slices.Reverse(os)
		default:
			sortPackedKeys(os, keys[:n], bits, packed[:n])
		}
		return true
	}
	if radixInputOrdered(os, vec, bits) {
		return false
	}
	nk, nr := RadixScratchRows(*vec.GetType(), sqlOrder, n)
	var keys []uint64
	var rows []uint32
	if scratch == nil {
		keys, rows = make([]uint64, nk), make([]uint32, nr)
	} else {
		if cap(scratch.RadixKeys) < nk || cap(scratch.RadixRows) < nr {
			return false
		}
		keys, rows = scratch.RadixKeys[:nk], scratch.RadixRows[:nr]
	}
	fillKeys(keys[:n], os, vec, desc, false, bits)
	if bits <= 32 {
		radixSortPacked(os, keys[:n], keys[n:], bits)
	} else {
		radixSortWide(os, keys[:n], keys[n:], rows[:n], rows[n:], bits)
	}
	return true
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

// radixInputOrdered reports whether radixSamplePairs neighbour pairs of os at
// pseudo-random positions all keep or all reverse the ascending key order.
func radixInputOrdered(os []int64, vec *vector.Vector, bits uint) bool {
	var rows [2 * radixSamplePairs]int64
	var keys [2 * radixSamplePairs]uint64
	x := uint64(len(os))*0x9e3779b97f4a7c15 | 1
	for k := 0; k < radixSamplePairs; k++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		i := int(x % uint64(len(os)-1))
		rows[2*k], rows[2*k+1] = os[i], os[i+1]
	}
	fillKeys(keys[:], rows[:], vec, false, true, bits)
	var rises, falls int
	for k := 0; k < radixSamplePairs; k++ {
		if keys[2*k] < keys[2*k+1] {
			rises++
		} else if keys[2*k] > keys[2*k+1] {
			falls++
		}
	}
	return rises == 0 || falls == 0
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
	// keys is free now: keep the original selectors there.
	for i, row := range os {
		keys[i] = uint64(row)
	}
	for i, p := range packed {
		os[i] = int64(keys[uint32(p)])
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
}

// radixSortWide stably sorts os by 64-bit keys, moving each key with its position.
// tmpKeys, idx and tmpIdx have len(os) elements.
func radixSortWide(os []int64, keys, tmpKeys []uint64, idx, tmpIdx []uint32, bits uint) {
	n := len(os)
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
}
