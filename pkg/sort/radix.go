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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// radixMinRows is the smallest selector count sorted by radix.
const radixMinRows = 2048

// radixSamplePairs is the number of neighbour pairs checked for order.
const radixSamplePairs = 1024

// tryRadixSort sorts the non-null selectors os by vec with an LSD radix sort and reports
// whether it did. It declines a type it has no order-preserving key for, a small range,
// and input whose sampled neighbours all rise or all fall: pdqsort finishes ordered and
// reversed input in about one pass.
func tryRadixSort(desc bool, os []int64, vec *vector.Vector, sqlOrder bool) bool {
	if len(os) < radixMinRows {
		return false
	}
	switch vec.GetType().Oid {
	case types.T_int8:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[int8](vec), desc, 8, 1<<7)
	case types.T_int16:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[int16](vec), desc, 16, 1<<15)
	case types.T_int32:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[int32](vec), desc, 32, 1<<31)
	case types.T_int64:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[int64](vec), desc, 64, 1<<63)
	case types.T_uint8:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[uint8](vec), desc, 8, 0)
	case types.T_uint16:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[uint16](vec), desc, 16, 0)
	case types.T_uint32:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[uint32](vec), desc, 32, 0)
	case types.T_uint64:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[uint64](vec), desc, 64, 0)
	case types.T_date:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[types.Date](vec), desc, 32, 1<<31)
	case types.T_datetime:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[types.Datetime](vec), desc, 64, 1<<63)
	case types.T_time:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[types.Time](vec), desc, 64, 1<<63)
	case types.T_timestamp:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[types.Timestamp](vec), desc, 64, 1<<63)
	case types.T_year:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[types.MoYear](vec), desc, 16, 1<<15)
	case types.T_enum:
		return radixSortInts(os, vector.MustFixedColNoTypeCheck[types.Enum](vec), desc, 16, 0)
	case types.T_float32:
		if !sqlOrder {
			return false
		}
		col := vector.MustFixedColNoTypeCheck[float32](vec)
		if radixInputOrdered(os, func(row int64) uint64 { return float32SQLKey(col[row]) }) {
			return false
		}
		keys := make([]uint64, len(os))
		for i, row := range os {
			v := col[row]
			k := float32SQLKey(v)
			if desc && v == v {
				k = ^k & math.MaxUint32
			}
			keys[i] = k
		}
		radixSortSelectors(os, keys, 32)
		return true
	case types.T_float64:
		if !sqlOrder {
			return false
		}
		col := vector.MustFixedColNoTypeCheck[float64](vec)
		if radixInputOrdered(os, func(row int64) uint64 { return float64SQLKey(col[row]) }) {
			return false
		}
		keys := make([]uint64, len(os))
		for i, row := range os {
			v := col[row]
			k := float64SQLKey(v)
			if desc && v == v {
				k = ^k
			}
			keys[i] = k
		}
		radixSortSelectors(os, keys, 64)
		return true
	}
	return false
}

type radixInt interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// radixSortInts sorts an integer-like column: bias flips the sign bit of a signed type
// so that unsigned key order is value order; DESC inverts the key.
func radixSortInts[T radixInt](os []int64, col []T, desc bool, bits uint, bias uint64) bool {
	mask := uint64(math.MaxUint64) >> (64 - bits)
	if radixInputOrdered(os, func(row int64) uint64 { return uint64(col[row])&mask ^ bias }) {
		return false
	}
	flip := bias
	if desc {
		flip = ^bias & mask
	}
	keys := make([]uint64, len(os))
	for i, row := range os {
		keys[i] = uint64(col[row])&mask ^ flip
	}
	radixSortSelectors(os, keys, bits)
	return true
}

// radixInputOrdered reports whether radixSamplePairs neighbour pairs of os at
// pseudo-random positions all keep or all reverse the ascending key order.
func radixInputOrdered(os []int64, key func(row int64) uint64) bool {
	x := uint64(len(os))*0x9e3779b97f4a7c15 | 1
	var rises, falls int
	for k := 0; k < radixSamplePairs; k++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		i := int(x % uint64(len(os)-1))
		a, b := key(os[i]), key(os[i+1])
		if a < b {
			rises++
		} else if a > b {
			falls++
		}
	}
	return rises == 0 || falls == 0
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

// radixSortSelectors stably sorts os by keys (keys[i] belongs to os[i]) in ascending
// unsigned order: an LSD radix sort on 8-bit digits that skips a digit every key shares.
func radixSortSelectors(os []int64, keys []uint64, bits uint) {
	n := len(os)
	digits := int(bits+7) / 8
	var counts [8][256]int
	for _, k := range keys {
		for d := 0; d < digits; d++ {
			counts[d][(k>>(8*d))&0xff]++
		}
	}
	tmpKeys := make([]uint64, n)
	idx := make([]uint32, n)
	tmpIdx := make([]uint32, n)
	for i := range idx {
		idx[i] = uint32(i)
	}
	for d := 0; d < digits; d++ {
		cnt := &counts[d]
		shift := uint(8 * d)
		if cnt[(keys[0]>>shift)&0xff] == n {
			continue
		}
		sum := 0
		for b := range cnt {
			c := cnt[b]
			cnt[b] = sum
			sum += c
		}
		for j, k := range keys {
			b := (k >> shift) & 0xff
			tmpKeys[cnt[b]] = k
			tmpIdx[cnt[b]] = idx[j]
			cnt[b]++
		}
		keys, tmpKeys = tmpKeys, keys
		idx, tmpIdx = tmpIdx, idx
	}
	orig := tmpKeys
	for i, row := range os {
		orig[i] = uint64(row)
	}
	for i, j := range idx {
		os[i] = int64(orig[j])
	}
}
