// Copyright 2021 Matrix Origin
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
	"math"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/minmax"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// FindFirstIndexInSortedSlice finds the first index of v in a sorted slice s
// If v is not found, return -1
func OrderedFindFirstIndexInSortedSlice[T types.OrderedT](v T, s []T) int {
	if len(s) == 0 {
		return -1
	}
	if len(s) == 1 {
		if s[0] == v {
			return 0
		}
		return -1
	}
	if s[0] == v {
		return 0
	}
	l, r := 0, len(s)-1
	for l < r {
		mid := (l + r) / 2
		if s[mid] >= v {
			r = mid
		} else {
			l = mid + 1
		}
	}
	if s[l] == v {
		return l
	}
	return -1
}

// FindFirstIndexInSortedSlice finds the first index of v in a sorted varlen vector
func FindFirstIndexInSortedVarlenVector(vec *Vector, v []byte) int {
	length := vec.Length()
	if length == 0 {
		return -1
	}
	if bytes.Equal(vec.GetBytesAt(0), v) {
		return 0
	}
	if length == 1 {
		return -1
	}
	l, r := 0, length-1
	for l < r {
		mid := (l + r) / 2
		if bytes.Compare(vec.GetBytesAt(mid), v) >= 0 {
			r = mid
		} else {
			l = mid + 1
		}
	}
	if bytes.Equal(vec.GetBytesAt(l), v) {
		return l
	}
	return -1
}

// IntegerGetSum get the sum the vector if the vector type is integer.
func IntegerGetSum[T types.Ints | types.UInts, U int64 | uint64](vec *Vector) (sum U) {
	var ok bool
	col := MustFixedColNoTypeCheck[T](vec)
	if vec.HasNull() {
		for i, v := range col {
			if vec.IsNull(uint64(i)) {
				continue
			}
			sum, ok = addInt(sum, U(v))
			if !ok {
				return 0
			}
		}
	} else {
		for _, v := range col {
			sum, ok = addInt(sum, U(v))
			if !ok {
				return 0
			}
		}
	}
	return
}

func addInt[T int64 | uint64](a, b T) (T, bool) {
	c := a + b
	if (c > a) == (b > 0) {
		return c, true
	}
	return 0, false
}

// FloatGetSum get the sum the vector if the vector type is float.
func FloatGetSum[T types.Floats](vec *Vector) (sum float64) {
	col := MustFixedColNoTypeCheck[T](vec)
	if vec.HasNull() {
		for i, v := range col {
			if vec.IsNull(uint64(i)) {
				continue
			}
			sum += float64(v)
		}
	} else {
		for _, v := range col {
			sum += float64(v)
		}
	}
	return
}

func Decimal64GetSum(vec *Vector) (sum types.Decimal64) {
	var err error
	col := MustFixedColNoTypeCheck[types.Decimal64](vec)
	if vec.HasNull() {
		for i, v := range col {
			if vec.IsNull(uint64(i)) {
				continue
			}
			sum, err = sum.Add64(v)
			if err != nil {
				return 0
			}
		}
	} else {
		for _, dec := range col {
			sum, err = sum.Add64(dec)
			if err != nil {
				return 0
			}
		}
	}
	return
}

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

// LowPrecFloatGetSum sums a low-precision float vector (bf16/float16/float8/float4)
// by widening each value to float64 via ToFloat32. Raw bits do not order or add as
// floats, so the widen is mandatory; the result is float64 like FloatGetSum.
func LowPrecFloatGetSum[T types.LowPrecFloat](vec *Vector) (sum float64) {
	col := MustFixedColNoTypeCheck[T](vec)
	if vec.HasNull() {
		for i, v := range col {
			if vec.IsNull(uint64(i)) {
				continue
			}
			sum += float64(v.ToFloat32())
		}
	} else {
		for _, v := range col {
			sum += float64(v.ToFloat32())
		}
	}
	return
}

// LowPrecFloatGetMinAndMax computes the comparable bounds of a low-precision float
// vector (bf16/float16/float8/float4) by float VALUE, not raw bits (the sign bit
// makes raw uint order disagree with value order). NaN is skipped like
// FloatGetMinAndMax; ok=false for an all-NULL/all-NaN vector keeps the zonemap
// uninitialized rather than publishing poisoned bounds.
func LowPrecFloatGetMinAndMax[T types.LowPrecFloat](vec *Vector) (
	minv, maxv T,
	ok bool,
) {
	col := MustFixedColNoTypeCheck[T](vec)
	nulls := vec.GetNulls()
	var minf, maxf float32
	for i, value := range col {
		f := value.ToFloat32()
		if nulls.Contains(uint64(i)) || math.IsNaN(float64(f)) {
			continue
		}
		if !ok {
			minv, maxv, minf, maxf, ok = value, value, f, f, true
			continue
		}
		if f < minf {
			minv, minf = value, f
		}
		if f > maxf {
			maxv, maxf = value, f
		}
	}
	return
}

func VarlenGetMinMax(vec *Vector) (minv, maxv []byte) {
	col, area := MustVarlenaRawData(vec)
	if vec.HasNull() {
		first := true
		for i, j := 0, vec.Length(); i < j; i++ {
			if vec.IsNull(uint64(i)) {
				continue
			}
			val := col[i].GetByteSlice(area)
			if first {
				minv, maxv = val, val
				first = false
			} else {
				if bytes.Compare(minv, val) > 0 {
					minv = val
				}
				if bytes.Compare(maxv, val) < 0 {
					maxv = val
				}
			}
		}
	} else {
		val := col[0].GetByteSlice(area)
		minv, maxv = val, val
		for i, j := 1, vec.Length(); i < j; i++ {
			val := col[i].GetByteSlice(area)
			if bytes.Compare(minv, val) > 0 {
				minv = val
			}
			if bytes.Compare(maxv, val) < 0 {
				maxv = val
			}
		}
	}
	return
}

func ArrayGetMinMax[T types.RealNumbers](vec *Vector) (minv, maxv []T) {
	col, area := MustVarlenaRawData(vec)
	if vec.HasNull() {
		first := true
		for i, j := 0, vec.Length(); i < j; i++ {
			if vec.IsNull(uint64(i)) {
				continue
			}
			val := types.GetArray[T](&col[i], area)
			if first {
				minv, maxv = val, val
				first = false
			} else {
				if types.ArrayCompare[T](minv, val) > 0 {
					minv = val
				}
				if types.ArrayCompare[T](maxv, val) < 0 {
					maxv = val
				}
			}
		}
	} else {
		val := types.GetArray[T](&col[0], area)
		minv, maxv = val, val
		for i, j := 1, vec.Length(); i < j; i++ {
			val := types.GetArray[T](&col[i], area)
			if types.ArrayCompare[T](minv, val) > 0 {
				minv = val
			}
			if types.ArrayCompare[T](maxv, val) < 0 {
				maxv = val
			}
		}
	}
	return
}

// ArrayElementGetMinMax mirrors ArrayGetMinMax for the narrow vector element
// types (bf16/f16/int8). Ordering goes through the float32 bridge via
// ArrayElementCompare so that bf16/f16 sign bits don't corrupt the comparison.
// The returned min/max are original stored values (no reconversion).
func ArrayElementGetMinMax[T types.ArrayElement](vec *Vector) (minv, maxv []T) {
	col, area := MustVarlenaRawData(vec)
	first := true
	for i, j := 0, vec.Length(); i < j; i++ {
		if vec.HasNull() && vec.IsNull(uint64(i)) {
			continue
		}
		val := types.GetArray[T](&col[i], area)
		if first {
			minv, maxv = val, val
			first = false
			continue
		}
		if types.ArrayElementCompare[T](minv, val) > 0 {
			minv = val
		}
		if types.ArrayElementCompare[T](maxv, val) < 0 {
			maxv = val
		}
	}
	return
}

func typeCompatible[T any](typ types.Type) bool {
	var t T
	switch (any)(t).(type) {
	case types.Varlena:
		return typ.IsVarlen() ||
			typ.Oid == types.T_Rowid
	case bool:
		return typ.IsBoolean()
	case int8:
		return typ.Oid == types.T_int8
	case int16:
		return typ.Oid == types.T_int16
	case int32:
		return typ.Oid == types.T_int32
	case int64:
		return typ.Oid == types.T_int64 ||
			typ.Oid == types.T_uint64 ||
			typ.Oid == types.T_timestamp ||
			typ.Oid == types.T_decimal64
	case uint8:
		return typ.Oid == types.T_uint8
	case uint16:
		return typ.Oid == types.T_uint16
	case uint32:
		return typ.Oid == types.T_uint32
	case uint64:
		return typ.Oid == types.T_uint64 ||
			typ.Oid == types.T_int64 ||
			typ.Oid == types.T_bit ||
			typ.Oid == types.T_decimal64
	case float32:
		return typ.Oid == types.T_float32
	case float64:
		return typ.Oid == types.T_float64
	case types.BF16:
		return typ.Oid == types.T_bf16
	case types.Float16:
		return typ.Oid == types.T_float16
	case types.Float8:
		return typ.Oid == types.T_float8
	case types.Float4:
		return typ.Oid == types.T_float4
	case types.Decimal64:
		return typ.Oid == types.T_decimal64
	case types.Decimal128:
		return typ.Oid == types.T_decimal128 || typ.Oid == types.T_decimal64
	case types.Decimal256:
		return typ.Oid == types.T_decimal256
	case types.Uuid:
		return typ.Oid == types.T_uuid
	case types.Date:
		return typ.Oid == types.T_date
	case types.Time:
		return typ.Oid == types.T_time
	case types.Datetime:
		return typ.Oid == types.T_datetime
	case types.Timestamp:
		return typ.Oid == types.T_timestamp
	case types.TS:
		return typ.Oid == types.T_TS
	case types.Rowid:
		return typ.Oid == types.T_Rowid
	case types.Blockid:
		return typ.Oid == types.T_Blockid
	case types.Enum:
		return typ.Oid == types.T_enum
	case types.MoYear:
		return typ.Oid == types.T_year
	}
	return false
}

// GetLowPrecisionFloatAt returns the bf16, float16, float8 or float4 value at i widened to
// float32, which holds every such value exactly; ok is false for any other type.
func GetLowPrecisionFloatAt(v *Vector, i int) (f float32, ok bool) {
	switch v.GetType().Oid {
	case types.T_bf16:
		return GetFixedAtNoTypeCheck[types.BF16](v, i).ToFloat32(), true
	case types.T_float16:
		return GetFixedAtNoTypeCheck[types.Float16](v, i).ToFloat32(), true
	case types.T_float8:
		return GetFixedAtNoTypeCheck[types.Float8](v, i).ToFloat32(), true
	case types.T_float4:
		return GetFixedAtNoTypeCheck[types.Float4](v, i).ToFloat32(), true
	}
	return 0, false
}
