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
	"math"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/minmax"
)

// IntegerGetMinAndMax returns the min and max of an integer-backed vector
// that has at least one non-NULL row.
func IntegerGetMinAndMax[T minmax.IntegerT](vec *Vector) (minv, maxv T) {
	col := MustFixedColNoTypeCheck[T](vec)
	if vec.IsConst() || !vec.HasNull() {
		return minmax.Integer(col)
	}

	np := vec.nsp.GetBitmap()
	found := false
	for start := 0; start < len(col); {
		end, valid := validRun(np, start, len(col))
		rows := col[start:end]
		start = end
		if valid == 0 {
			continue
		}
		var lo, hi T
		if valid == math.MaxUint64 {
			lo, hi = minmax.Integer(rows)
		} else {
			lo, hi = integerMinMaxValid(rows, valid)
		}
		if !found {
			minv, maxv, found = lo, hi, true
		} else {
			minv, maxv = min(minv, lo), max(maxv, hi)
		}
	}
	return
}

// FloatGetMinAndMax returns the min and max of a float vector, ignoring NULL
// and NaN. NaN is not equal to any SQL value, including itself, so it cannot
// widen a useful min/max summary. ok is false for an all-NULL/all-NaN vector,
// which keeps the zonemap uninitialized instead of publishing NaN bounds. When
// +0 and -0 tie for a bound either may be returned; they are equal as values.
func FloatGetMinAndMax[T minmax.FloatT](vec *Vector) (minv, maxv T, ok bool) {
	col := MustFixedColNoTypeCheck[T](vec)
	// The bounds of no values: minv > maxv until a value is seen.
	minv, maxv = T(math.Inf(1)), T(math.Inf(-1))
	if vec.IsConst() || !vec.HasNull() {
		minv, maxv = minmax.Float(col, minv, maxv)
		return minv, maxv, minv <= maxv
	}

	np := vec.nsp.GetBitmap()
	for start := 0; start < len(col); {
		end, valid := validRun(np, start, len(col))
		rows := col[start:end]
		start = end
		if valid == math.MaxUint64 {
			minv, maxv = minmax.Float(rows, minv, maxv)
			continue
		}
		for ; valid != 0; valid &= valid - 1 {
			value := rows[bits.TrailingZeros64(valid)]
			if value < minv {
				minv = value
			}
			if value > maxv {
				maxv = value
			}
		}
	}
	return minv, maxv, minv <= maxv
}

// validRun returns the end of the next rows to scan among rows [start, n),
// where start is a multiple of 64 below n. When valid is all ones, every row
// of [start, end) is valid and the run spans whole null-bitmap words up to the
// first one with a NULL. Otherwise the run is the one word at start, and bit b
// of valid is set when row start+b is below n and not NULL.
func validRun(np *bitmap.Bitmap, start, n int) (end int, valid uint64) {
	for end = start; end < n; end += 64 {
		rows := uint64(math.MaxUint64) >> (64 - min(64, n-end))
		valid = ^np.Word(end/64) & rows
		if valid == rows {
			continue
		}
		if end > start {
			return end, math.MaxUint64
		}
		return min(start+64, n), valid
	}
	return n, math.MaxUint64
}

// integerMinMaxValid scans the rows of block, at most 64, whose bit is set in
// valid. valid is not zero.
func integerMinMaxValid[T minmax.IntegerT](block []T, valid uint64) (T, T) {
	lo := block[bits.TrailingZeros64(valid)]
	hi := lo
	for ; valid != 0; valid &= valid - 1 {
		value := block[bits.TrailingZeros64(valid)]
		lo, hi = min(lo, value), max(hi, value)
	}
	return lo, hi
}
