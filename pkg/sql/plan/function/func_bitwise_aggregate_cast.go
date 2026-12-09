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

package function

import (
	"math"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// BitwiseAggregateCastOverload is the planner-only CAST used by BIT_AND/OR/XOR.
const BitwiseAggregateCastOverload int32 = 4

func newBitwiseAggregateCast(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process,
	length int, selection *FunctionSelectList,
) error {
	if len(parameters) != 2 || parameters[1].GetType().Oid != types.T_int64 {
		return moerr.NewInternalErrorNoCtx("bitwise aggregate cast expects a value and an INT64 target")
	}
	from := parameters[0]
	to := vector.MustFunctionResult[int64](result)
	typ := from.GetType()
	switch typ.Oid {
	case types.T_float32:
		return castBitwiseAggregateRows(from, to, length, selection, func(value float32) (int64, error) {
			return bitwiseAggregateFloatToInt64(proc, float64(value))
		})
	case types.T_float64:
		return castBitwiseAggregateRows(from, to, length, selection, func(value float64) (int64, error) {
			return bitwiseAggregateFloatToInt64(proc, value)
		})
	case types.T_decimal64:
		scale := typ.Scale
		if scale < 0 {
			return moerr.NewInvalidInputNoCtxf("invalid DECIMAL scale %d", scale)
		}
		return castBitwiseAggregateRows(from, to, length, selection, func(value types.Decimal64) (int64, error) {
			if scale >= int32(len(types.Pow10)) {
				return 0, nil
			}
			return bitwiseAggregateDecimal64ToInt64(value, types.Pow10[scale]), nil
		})
	case types.T_decimal128:
		divisor, roundsToZero, err := decimal128RoundingDivisor(typ.Scale)
		if err != nil {
			return err
		}
		return castBitwiseAggregateRows(from, to, length, selection, func(value types.Decimal128) (int64, error) {
			return bitwiseAggregateDecimal128ToInt64Value(value, divisor, roundsToZero)
		})
	case types.T_decimal256:
		divisor, roundsToZero, err := decimal256RoundingDivisor(typ.Scale)
		if err != nil {
			return err
		}
		return castBitwiseAggregateRows(from, to, length, selection, func(value types.Decimal256) (int64, error) {
			return bitwiseAggregateDecimal256ToInt64Value(value, divisor, roundsToZero)
		})
	default:
		return moerr.NewInternalErrorNoCtxf("unsupported bitwise aggregate conversion from %s", typ)
	}
}

func castBitwiseAggregateRows[T types.FixedSizeTExceptStrType](
	from *vector.Vector, to *vector.FunctionResult[int64], length int, selection *FunctionSelectList,
	convert func(T) (int64, error),
) error {
	source := vector.GenerateFunctionFixedTypeParameter[T](from)
	for row := uint64(0); row < uint64(length); row++ {
		if selection.IgnoreAllRow() || selection.Contains(row) {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		value, null := source.GetValue(row)
		var bits int64
		if !null {
			var err error
			bits, err = convert(value)
			if err != nil {
				return err
			}
		}
		if err := to.Append(bits, null); err != nil {
			return err
		}
	}
	return nil
}

func bitwiseAggregateFloatToInt64(proc *process.Process, value float64) (int64, error) {
	if math.IsNaN(value) {
		return 0, moerr.NewInvalidInputNoCtx("NaN cannot be converted to an integer")
	}
	rounded := math.RoundToEven(value)
	const signedLimit = 1 << 63
	if rounded >= -signedLimit && rounded < signedLimit {
		return int64(rounded), nil
	}
	if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
		warnings.AddWarning(moerr.ER_TRUNCATED_WRONG_VALUE, func() string {
			return "Truncated incorrect INTEGER value: '" + strconv.FormatFloat(value, 'g', -1, 64) + "'"
		})
	}
	if rounded < 0 {
		return math.MinInt64, nil
	}
	return math.MaxInt64, nil
}

func bitwiseAggregateDecimal64ToInt64(value types.Decimal64, divisor uint64) int64 {
	negative := value.Sign()
	magnitude := uint64(value)
	if negative {
		magnitude = 0 - magnitude
	}
	quotient, remainder := magnitude/divisor, magnitude%divisor
	if remainder >= divisor/2+divisor%2 {
		quotient++
	}
	return bitwiseAggregateInt64FromSignedMagnitude(quotient, negative)
}

func decimal128RoundingDivisor(scale int32) (types.Decimal128, bool, error) {
	if scale < 0 {
		return types.Decimal128{}, false, moerr.NewInvalidInputNoCtxf("invalid DECIMAL scale %d", scale)
	}
	if scale > 38 {
		return types.Decimal128{}, true, nil
	}
	divisor := types.Decimal128{B0_63: 1}
	ten := types.Decimal128{B0_63: 10}
	for i := int32(0); i < scale; i++ {
		var err error
		divisor, err = divisor.Mul128(ten)
		if err != nil {
			return types.Decimal128{}, false, err
		}
	}
	return divisor, false, nil
}

func bitwiseAggregateDecimal128ToInt64Value(value, divisor types.Decimal128, roundsToZero bool) (int64, error) {
	negative := value.Sign()
	if negative {
		value = value.Minus()
	}
	if roundsToZero {
		return 0, nil
	}
	quotient, err := value.Div128Trunc(divisor)
	if err != nil {
		return 0, err
	}
	remainder, err := value.Mod128(divisor)
	if err != nil {
		return 0, err
	}
	otherHalf, err := divisor.Sub128(remainder)
	if err != nil {
		return 0, err
	}
	if remainder.Compare(otherHalf) >= 0 {
		quotient, err = quotient.Add128(types.Decimal128{B0_63: 1})
		if err != nil {
			return 0, err
		}
	}
	if quotient.B64_127 != 0 {
		return 0, moerr.NewOutOfRangeNoCtx("int64", "rounded DECIMAL exceeds the unsigned 64-bit range")
	}
	return bitwiseAggregateInt64FromSignedMagnitude(quotient.B0_63, negative), nil
}

func decimal256RoundingDivisor(scale int32) (types.Decimal256, bool, error) {
	if scale < 0 {
		return types.Decimal256{}, false, moerr.NewInvalidInputNoCtxf("invalid DECIMAL scale %d", scale)
	}
	// SQL DDL currently caps DECIMAL precision at 65, but the physical
	// DECIMAL256 domain (including binary-protocol prepared parameters) can
	// carry up to 76 digits. Keep the conversion exact across that complete
	// runtime domain; only an out-of-domain scale (greater than the supported
	// precision) can use the zero shortcut without inspecting its coefficient.
	if scale > types.T_decimal256.ToType().Width {
		return types.Decimal256{}, true, nil
	}
	divisor := types.Decimal256{B0_63: 1}
	ten := types.Decimal256{B0_63: 10}
	for i := int32(0); i < scale; i++ {
		var err error
		divisor, err = divisor.Mul256(ten)
		if err != nil {
			return types.Decimal256{}, false, err
		}
	}
	return divisor, false, nil
}

func bitwiseAggregateDecimal256ToInt64Value(value, divisor types.Decimal256, roundsToZero bool) (int64, error) {
	negative := value.Sign()
	if negative {
		value = value.Minus()
	}
	if roundsToZero {
		return 0, nil
	}
	quotient, err := value.Div256Trunc(divisor)
	if err != nil {
		return 0, err
	}
	// Decimal256.Mod256 performs another full-width long division. Recovering
	// the remainder from q*d is exact here (0 <= q*d <= value) and keeps the
	// per-row hot path to one division.
	product, err := quotient.Mul256(divisor)
	if err != nil {
		return 0, err
	}
	remainder, err := value.Sub256(product)
	if err != nil {
		return 0, err
	}
	otherHalf, err := divisor.Sub256(remainder)
	if err != nil {
		return 0, err
	}
	if remainder.Compare(otherHalf) >= 0 {
		quotient, err = quotient.Add256(types.Decimal256{B0_63: 1})
		if err != nil {
			return 0, err
		}
	}
	if quotient.B64_127|quotient.B128_191|quotient.B192_255 != 0 {
		return 0, moerr.NewOutOfRangeNoCtx("int64", "rounded DECIMAL exceeds the unsigned 64-bit range")
	}
	return bitwiseAggregateInt64FromSignedMagnitude(quotient.B0_63, negative), nil
}

// bitwiseAggregateInt64FromSignedMagnitude encodes a rounded DECIMAL value in
// the int64 transport used by the numeric bitwise aggregate executor. The
// executor interprets these bits as uint64, so narrowing must preserve the
// unsigned 64-bit bit pattern rather than enforce the signed INT64 range.
// Callers reject a nonzero high limb before reaching this helper.
func bitwiseAggregateInt64FromSignedMagnitude(magnitude uint64, negative bool) int64 {
	if negative {
		magnitude = uint64(0) - magnitude
	}
	return int64(magnitude)
}
