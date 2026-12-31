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

package table_scan

import (
	"encoding/binary"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const maxPackedRows = 8192

func classifyBatch[T witnessInteger](r *witnessReader, bounds []int, v, x, y *vector.Vector) {
	// Packing reads every predicate. Keep the scalar loop on small batches,
	// long runs, pure singletons and inputs larger than the scratch space.
	n := x.Length()
	if n < 512 || n > maxPackedRows || len(bounds) <= n/16 || len(bounds) == n-1 {
		classifyValues[T](r, bounds, v, x, y)
		return
	}

	// Sample four complete groups in each half (at least 32 are available).
	// Singletons and immediate conflicts are cheap in the scalar loop. Keep
	// the previous choice at exactly 3/4 to avoid switching on a one-vote change.
	values := vector.MustFixedColNoTypeCheck[T](v)
	left, right := vector.MustFixedColNoTypeCheck[int32](x), vector.MustFixedColNoTypeCheck[int32](y)
	early := 0
	for _, start := range [2]int{0, (len(bounds) - 1) / 2} {
		for j := start; j < start+4; j++ {
			lo := bounds[j]
			if bounds[j+1] == lo+1 || left[lo] > right[lo] && left[lo+1] > right[lo+1] && values[lo] != values[lo+1] {
				early++
			}
		}
	}
	if early != 6 {
		r.preferScalar = early > 6
	}
	if r.preferScalar {
		classifyValues[T](r, bounds, v, x, y)
		return
	}
	classifyPacked(r, bounds, values, left, right)
}

// Leave zero padding for an unaligned eight-byte load at the last occupied byte.
type witnessMask [maxPackedRows/8 + 8]byte

// Widen before subtracting so the sign bit exactly represents x > y,
// including comparisons between the two int32 extremes.
func witnessBit(x, y int32) uint64 {
	return uint64(int64(y)-int64(x)) >> 63
}

func (hits *witnessMask) pack(left, right []int32) {
	i := 0
	for ; i+64 <= len(left); i += 64 {
		x, y := left[i:i+64], right[i:i+64]
		var word uint64
		for j := 0; j < 64; j += 8 {
			group := witnessBit(x[j], y[j]) | witnessBit(x[j+1], y[j+1])<<1 |
				witnessBit(x[j+2], y[j+2])<<2 | witnessBit(x[j+3], y[j+3])<<3 |
				witnessBit(x[j+4], y[j+4])<<4 | witnessBit(x[j+5], y[j+5])<<5 |
				witnessBit(x[j+6], y[j+6])<<6 | witnessBit(x[j+7], y[j+7])<<7
			word |= group << uint(j)
		}
		binary.LittleEndian.PutUint64(hits[i>>3:], word)
	}
	for ; i < len(left); i++ {
		hits[i>>3] |= byte(witnessBit(left[i], right[i]) << uint(i&7))
	}
}

func classifyPacked[T witnessInteger](r *witnessReader, bounds []int, values []T, left, right []int32) {
	var hits witnessMask
	hits.pack(left, right)
	sel := r.selected
	for j := 1; j < len(bounds); j++ {
		lo, hi := bounds[j-1], bounds[j]
		n := hi - lo
		// Even at bit offset seven, 57 rows fit in one word.
		if n > 57 {
			sel = classifyWitnessRun(sel, values, left, right, lo, hi)
			continue
		}
		word := binary.LittleEndian.Uint64(hits[lo>>3:])
		m := (word >> uint(lo&7)) & ((uint64(1) << uint(n)) - 1)
		if m == 0 || n < 2 {
			continue
		}
		first := lo + bits.TrailingZeros64(m)
		extra := m & (m - 1)
		if extra != 0 && values[first] != values[lo+bits.TrailingZeros64(extra)] {
			continue
		}

		// Different endpoints prove the positive witness. Equal endpoints
		// still allow a distinct value inside the group.
		if values[lo] == values[hi-1] {
			k := lo + 1
			for k < hi-1 && values[k] == values[lo] {
				k++
			}
			if k == hi-1 {
				continue
			}
		}
		switch {
		case extra == 0:
			sel = append(sel, int64(first))
		case extra&(extra-1) == 0:
			sel = append(sel, int64(first), int64(lo+bits.TrailingZeros64(extra)))
		default:
			// More passing rows could add duplicates or reject both candidates.
			sel = classifyWitnessRun(sel, values, left, right, lo, hi)
		}
	}
	r.selected = sel
}

// Recheck one complete group using the decoded columns. Roll back only
// this group's rows on a conflict or if there is no distinct value.
func classifyWitnessRun[T witnessInteger](sel []int64, values []T, left, right []int32, lo, hi int) []int64 {
	base := len(sel)
	different := false
	var chosen T
	for i := lo; i < hi; i++ {
		val := values[i]
		different = different || val != values[lo]
		if left[i] > right[i] {
			if len(sel) > base && chosen != val {
				return sel[:base]
			}
			chosen = val
			sel = append(sel, int64(i))
		}
	}
	if !different {
		return sel[:base]
	}
	return sel
}
