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

package fill

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type linearCell struct {
	vec *vector.Vector
	row int
}

// setLinearMidpoint uses the aggregate's own physical type and scale. Spill
// replay overwrites the right endpoint, so read both values before writing.
func setLinearMidpoint(dst, left, right linearCell) error {
	switch dst.vec.GetType().Oid {
	case types.T_int8:
		return writeMidpoint(dst, left, right, roundedMidpoint[int8])
	case types.T_int16:
		return writeMidpoint(dst, left, right, roundedMidpoint[int16])
	case types.T_int32:
		return writeMidpoint(dst, left, right, roundedMidpoint[int32])
	case types.T_int64:
		return writeMidpoint(dst, left, right, roundedMidpoint[int64])
	case types.T_uint8:
		return writeMidpoint(dst, left, right, roundedMidpoint[uint8])
	case types.T_uint16:
		return writeMidpoint(dst, left, right, roundedMidpoint[uint16])
	case types.T_uint32:
		return writeMidpoint(dst, left, right, roundedMidpoint[uint32])
	case types.T_uint64:
		return writeMidpoint(dst, left, right, uint64Midpoint)
	case types.T_float32:
		return writeMidpoint(dst, left, right, floatMidpoint[float32])
	case types.T_float64:
		return writeMidpoint(dst, left, right, floatMidpoint[float64])
	case types.T_decimal64:
		return writeMidpoint(dst, left, right, func(a, b types.Decimal64) types.Decimal64 {
			return types.Decimal64(roundedMidpoint(int64(a), int64(b)))
		})
	case types.T_decimal128:
		a := vector.GetFixedAtNoTypeCheck[types.Decimal128](left.vec, left.row)
		b := vector.GetFixedAtNoTypeCheck[types.Decimal128](right.vec, right.row)
		// Add the unscaled coefficients with one extra sign bit available.
		// Right truncates towards zero, so round an odd sum away from zero.
		sum, err := types.Decimal256FromDecimal128(a).Add256(types.Decimal256FromDecimal128(b))
		if err != nil {
			return err
		}
		half := sum.Right(1)
		mid := types.Decimal128{B0_63: half.B0_63, B64_127: half.B64_127}
		if sum.B0_63&1 != 0 {
			step := int64(1)
			if sum.Sign() {
				step = -1
			}
			mid = mid.Add128Unchecked(types.Decimal128FromInt64(step))
		}
		return storeMidpoint(dst, mid)
	default:
		return moerr.NewNotSupportedNoCtxf("FILL(LINEAR) does not support aggregate result type %s", dst.vec.GetType())
	}
}

func writeMidpoint[T types.Number](dst, left, right linearCell, midpoint func(T, T) T) error {
	a := vector.GetFixedAtNoTypeCheck[T](left.vec, left.row)
	b := vector.GetFixedAtNoTypeCheck[T](right.vec, right.row)
	return storeMidpoint(dst, midpoint(a, b))
}

func storeMidpoint[T types.Number](dst linearCell, value T) error {
	if err := vector.SetFixedAtNoTypeCheck(dst.vec, dst.row, value); err != nil {
		return err
	}
	dst.vec.GetNulls().Del(uint64(dst.row))
	return nil
}

// The common bits plus half the differing bits give floor((a+b)/2)
// without overflowing either a+b or b-a. Round ties away from zero at the output scale.
func roundedMidpoint[T types.Ints | uint8 | uint16 | uint32](a, b T) T {
	floor := (a & b) + ((a ^ b) >> 1)
	if floor >= 0 && (a^b)&1 != 0 {
		floor++
	}
	return floor
}

// The former FILL expression truncated half units for BIGINT UNSIGNED,
// unlike narrower unsigned types. Preserve that distinction for odd sums.
func uint64Midpoint(a, b uint64) uint64 {
	return (a & b) + ((a ^ b) >> 1)
}

func floatMidpoint[T types.Floats](a, b T) T {
	// Keep the sum for subnormals and cancellation. Only halve the operands
	// first when their finite sum would overflow.
	sum := a + b
	if math.IsInf(float64(sum), 0) {
		return a/2 + b/2
	}
	return sum / 2
}
