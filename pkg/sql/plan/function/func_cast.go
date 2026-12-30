// Copyright 2022 Matrix Origin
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

package function

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

func signedToUint64Explicit[T constraints.Signed](
	from vector.FunctionParameterWrapper[T], result vector.FunctionResultWrapper,
	length int, _ *FunctionSelectList,
) error {
	to := vector.MustFunctionResult[uint64](result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if err := to.Append(uint64(value), null); err != nil {
			return err
		}
	}
	return nil
}

func unsignedToInt64Explicit[T constraints.Unsigned](
	from vector.FunctionParameterWrapper[T], result vector.FunctionResultWrapper,
	length int, _ *FunctionSelectList,
) error {
	to := vector.MustFunctionResult[int64](result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if err := to.Append(int64(value), null); err != nil {
			return err
		}
	}
	return nil
}

func explicitUint64FromIntegerString(value string) (uint64, error) {
	var integer big.Int
	if _, ok := integer.SetString(value, 10); !ok {
		return 0, strconv.ErrSyntax
	}
	if integer.Sign() >= 0 {
		if integer.BitLen() > 64 {
			return math.MaxUint64, nil
		}
		return integer.Uint64(), nil
	}
	modulus := new(big.Int).Lsh(big.NewInt(1), 64)
	integer.Mod(&integer, modulus)
	return integer.Uint64(), nil
}

func decimalInt64Explicit(value string) (int64, error) {
	var integer big.Int
	if _, ok := integer.SetString(value, 10); !ok {
		return 0, strconv.ErrSyntax
	}
	minimum := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 63))
	if integer.Cmp(minimum) < 0 {
		return math.MinInt64, nil
	}
	maximum := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 63), big.NewInt(1))
	if integer.Cmp(maximum) > 0 {
		return math.MaxInt64, nil
	}
	return integer.Int64(), nil
}

func roundScaledIntegerToString(integer *big.Int, scale int32) string {
	if scale <= 0 {
		return integer.String()
	}
	negative := integer.Sign() < 0
	absolute := new(big.Int).Abs(integer)
	divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	quotient, remainder := new(big.Int), new(big.Int)
	quotient.QuoRem(absolute, divisor, remainder)
	if remainder.Lsh(remainder, 1).Cmp(divisor) >= 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if negative {
		quotient.Neg(quotient)
	}
	return quotient.String()
}

func decimal64RoundedIntegerString(value types.Decimal64, scale int32) string {
	return roundScaledIntegerToString(big.NewInt(int64(value)), scale)
}

func signedDecimalWords(words []uint64, bits uint) *big.Int {
	integer := new(big.Int)
	for i := len(words) - 1; i >= 0; i-- {
		integer.Lsh(integer, 64)
		integer.Or(integer, new(big.Int).SetUint64(words[i]))
	}
	if words[len(words)-1]&(uint64(1)<<63) != 0 {
		integer.Sub(integer, new(big.Int).Lsh(big.NewInt(1), bits))
	}
	return integer
}

func decimal128RoundedIntegerString(value types.Decimal128, scale int32) string {
	integer := signedDecimalWords([]uint64{value.B0_63, value.B64_127}, 128)
	return roundScaledIntegerToString(integer, scale)
}

func decimal256RoundedIntegerString(value types.Decimal256, scale int32) string {
	integer := signedDecimalWords(
		[]uint64{value.B0_63, value.B64_127, value.B128_191, value.B192_255}, 256)
	return roundScaledIntegerToString(integer, scale)
}

func numericToDecimalExplicit[S, D types.FixedSizeTExceptStrType](
	from vector.FunctionParameterWrapper[S], to *vector.FunctionResult[D], length int,
	convert func(S) (D, error), negative func(S) bool, clampable func(S) bool,
	clamp func(bool) (D, error),
) error {
	var zero D
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if null {
			if err := to.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		converted, err := convert(value)
		if err != nil {
			if clampable != nil && !clampable(value) {
				return err
			}
			converted, err = clamp(negative(value))
			if err != nil {
				return err
			}
		}
		if err = to.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

func explicitNumericToDecimalTarget[D types.FixedSizeTExceptStrType](
	from *vector.Vector, to *vector.FunctionResult[D], length int,
	parseString func(string) (D, error), fromFloat func(float64) (D, error),
	clamp func(bool) (D, error),
) (bool, error) {
	finite := func(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }
	switch from.GetType().Oid {
	case types.T_bit, types.T_uint64:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[uint64](from), to, length,
			func(value uint64) (D, error) { return parseString(strconv.FormatUint(value, 10)) },
			func(uint64) bool { return false }, nil, clamp)
	case types.T_uint8:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[uint8](from), to, length,
			func(value uint8) (D, error) { return parseString(strconv.FormatUint(uint64(value), 10)) },
			func(uint8) bool { return false }, nil, clamp)
	case types.T_uint16:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[uint16](from), to, length,
			func(value uint16) (D, error) { return parseString(strconv.FormatUint(uint64(value), 10)) },
			func(uint16) bool { return false }, nil, clamp)
	case types.T_uint32:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[uint32](from), to, length,
			func(value uint32) (D, error) { return parseString(strconv.FormatUint(uint64(value), 10)) },
			func(uint32) bool { return false }, nil, clamp)
	case types.T_int8:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[int8](from), to, length,
			func(value int8) (D, error) { return parseString(strconv.FormatInt(int64(value), 10)) },
			func(value int8) bool { return value < 0 }, nil, clamp)
	case types.T_int16:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[int16](from), to, length,
			func(value int16) (D, error) { return parseString(strconv.FormatInt(int64(value), 10)) },
			func(value int16) bool { return value < 0 }, nil, clamp)
	case types.T_int32:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[int32](from), to, length,
			func(value int32) (D, error) { return parseString(strconv.FormatInt(int64(value), 10)) },
			func(value int32) bool { return value < 0 }, nil, clamp)
	case types.T_int64:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[int64](from), to, length,
			func(value int64) (D, error) { return parseString(strconv.FormatInt(value, 10)) },
			func(value int64) bool { return value < 0 }, nil, clamp)
	case types.T_float32:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[float32](from), to, length,
			func(value float32) (D, error) { return fromFloat(float64(value)) },
			func(value float32) bool { return value < 0 },
			func(value float32) bool { return finite(float64(value)) }, clamp)
	case types.T_float64:
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[float64](from), to, length,
			fromFloat, func(value float64) bool { return value < 0 }, finite, clamp)
	case types.T_decimal64:
		scale := from.GetType().Scale
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from), to, length,
			func(value types.Decimal64) (D, error) { return parseString(value.Format(scale)) },
			func(value types.Decimal64) bool { return value.Sign() }, nil, clamp)
	case types.T_decimal128:
		scale := from.GetType().Scale
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from), to, length,
			func(value types.Decimal128) (D, error) { return parseString(value.Format(scale)) },
			func(value types.Decimal128) bool { return value.Sign() }, nil, clamp)
	case types.T_decimal256:
		scale := from.GetType().Scale
		return true, numericToDecimalExplicit(
			vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from), to, length,
			func(value types.Decimal256) (D, error) { return parseString(value.Format(scale)) },
			func(value types.Decimal256) bool { return value.Sign() }, nil, clamp)
	default:
		return false, nil
	}
}

func explicitNumericToDecimal(
	from *vector.Vector, toType types.Type, result vector.FunctionResultWrapper, length int,
) (bool, error) {
	switch toType.Oid {
	case types.T_decimal64:
		return explicitNumericToDecimalTarget(
			from, vector.MustFunctionResult[types.Decimal64](result), length,
			func(value string) (types.Decimal64, error) {
				return parseExplicitDecimal64CastString(value, toType.Width, toType.Scale)
			},
			func(value float64) (types.Decimal64, error) {
				result, err := types.Decimal64FromFloat64(value, toType.Width, toType.Scale)
				if err != nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
					return parseExplicitDecimal64CastString(
						strconv.FormatFloat(value, 'g', -1, 64), toType.Width, toType.Scale)
				}
				return result, err
			},
			func(negative bool) (types.Decimal64, error) {
				return clampDecimal64Value(negative, toType.Width, toType.Scale)
			})
	case types.T_decimal128:
		return explicitNumericToDecimalTarget(
			from, vector.MustFunctionResult[types.Decimal128](result), length,
			func(value string) (types.Decimal128, error) {
				return parseExplicitDecimal128CastString(value, toType.Width, toType.Scale)
			},
			func(value float64) (types.Decimal128, error) {
				result, err := types.Decimal128FromFloat64(value, toType.Width, toType.Scale)
				if err != nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
					return parseExplicitDecimal128CastString(
						strconv.FormatFloat(value, 'g', -1, 64), toType.Width, toType.Scale)
				}
				return result, err
			},
			func(negative bool) (types.Decimal128, error) {
				return clampDecimal128Value(negative, toType.Width, toType.Scale)
			})
	case types.T_decimal256:
		return explicitNumericToDecimalTarget(
			from, vector.MustFunctionResult[types.Decimal256](result), length,
			func(value string) (types.Decimal256, error) {
				return parseExplicitDecimal256CastString(value, toType.Width, toType.Scale)
			},
			func(value float64) (types.Decimal256, error) {
				result, err := types.Decimal256FromFloat64(value, toType.Width, toType.Scale)
				if err != nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
					return parseExplicitDecimal256CastString(
						strconv.FormatFloat(value, 'g', -1, 64), toType.Width, toType.Scale)
				}
				return result, err
			},
			func(negative bool) (types.Decimal256, error) {
				return clampDecimal256Value(negative, toType.Width, toType.Scale)
			})
	default:
		return false, nil
	}
}

func floatToUint64Explicit[T constraints.Float](
	from vector.FunctionParameterWrapper[T], result vector.FunctionResultWrapper,
	length int, _ *FunctionSelectList,
) error {
	to := vector.MustFunctionResult[uint64](result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		floatValue := float64(value)
		rounded := math.RoundToEven(floatValue)
		if math.IsNaN(rounded) || math.IsInf(rounded, 0) ||
			rounded < -math.Exp2(63) || rounded >= math.Exp2(64) {
			return moerr.NewOutOfRangeNoCtxf("uint64", "value '%s'", strconv.FormatFloat(floatValue, 'g', -1, 64))
		}
		var converted uint64
		if rounded < 0 {
			converted = uint64(int64(rounded))
		} else {
			converted = uint64(rounded)
		}
		if err := to.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

func floatToInt64Explicit[T constraints.Float](
	from vector.FunctionParameterWrapper[T], result vector.FunctionResultWrapper,
	length int, _ *FunctionSelectList,
) error {
	to := vector.MustFunctionResult[int64](result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		floatValue := float64(value)
		rounded := math.RoundToEven(floatValue)
		if math.IsNaN(rounded) || math.IsInf(rounded, 0) ||
			rounded < -math.Exp2(63) || rounded >= math.Exp2(63) {
			return moerr.NewOutOfRangeNoCtxf("int64", "value '%s'", strconv.FormatFloat(floatValue, 'g', -1, 64))
		}
		if err := to.Append(int64(rounded), false); err != nil {
			return err
		}
	}
	return nil
}

func decimalToUint64Explicit[T types.FixedSizeTExceptStrType](
	from vector.FunctionParameterWrapper[T], result vector.FunctionResultWrapper,
	length int, _ *FunctionSelectList, roundToIntegerString func(T) string,
) error {
	to := vector.MustFunctionResult[uint64](result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		rounded := roundToIntegerString(value)
		converted, err := explicitUint64FromIntegerString(rounded)
		if err != nil {
			return moerr.NewOutOfRangeNoCtxf("uint64", "value '%s'", rounded)
		}
		if err = to.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

func decimalToInt64Explicit[T types.FixedSizeTExceptStrType](
	from vector.FunctionParameterWrapper[T], result vector.FunctionResultWrapper,
	length int, _ *FunctionSelectList, roundToIntegerString func(T) string,
) error {
	to := vector.MustFunctionResult[int64](result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		rounded := roundToIntegerString(value)
		converted, err := decimalInt64Explicit(rounded)
		if err != nil {
			return moerr.NewOutOfRangeNoCtxf("int64", "value '%s'", rounded)
		}
		if err = to.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

// XXX need this one to make a pretty function register.
var supportedTypeCast = map[types.T][]types.T{
	types.T_any: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_json,
		types.T_binary, types.T_varbinary,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp,
		types.T_year,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink, types.T_geometry, types.T_geometry32,
	},

	types.T_bool: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_bit: {
		types.T_year,
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_enum,
	},

	types.T_int8: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_int16: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_int32: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_int64: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_enum,
	},

	types.T_uint8: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_enum,
	},

	types.T_uint16: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_enum,
	},

	types.T_uint32: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_enum,
	},

	types.T_uint64: {
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_enum,
	},

	types.T_float32: {
		types.T_year,
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_float64: {
		types.T_year,
		types.T_bool,
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_date: {
		types.T_int32, types.T_int64,
		types.T_decimal64, types.T_decimal128,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_datetime: {
		types.T_int32, types.T_int64,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_timestamp: {
		types.T_int32, types.T_int64,
		types.T_date, types.T_datetime,
		types.T_timestamp, types.T_year,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},

	types.T_time: {
		types.T_date, types.T_datetime,
		types.T_time,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_decimal64, types.T_decimal128,
		types.T_binary, types.T_varbinary,
		types.T_bit,
	},

	types.T_decimal64: {
		types.T_bit,
		types.T_float32, types.T_float64,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_time, types.T_datetime, types.T_timestamp,
		types.T_year,
	},

	types.T_decimal128: {
		types.T_bit,
		types.T_float32, types.T_float64,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_datetime, types.T_timestamp,
		types.T_year,
	},

	types.T_decimal256: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_year,
	},

	types.T_char: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_bool,
		types.T_json,
		types.T_uuid,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_datalink, types.T_geometry, types.T_geometry32,
	},

	types.T_varchar: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_bool,
		types.T_json,
		types.T_uuid,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp, types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink, types.T_geometry, types.T_geometry32,
		types.T_TS,
	},

	types.T_binary: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_bool,
		types.T_uuid,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_varbinary, types.T_binary,
		types.T_datalink, types.T_geometry, types.T_geometry32,
	},

	types.T_varbinary: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_bool,
		types.T_uuid,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_datalink, types.T_geometry, types.T_geometry32,
	},

	types.T_blob: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_bool,
		types.T_json,
		types.T_uuid,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink, types.T_geometry, types.T_geometry32,
	},

	types.T_text: {
		types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_bool,
		types.T_json,
		types.T_uuid,
		types.T_date, types.T_datetime,
		types.T_time, types.T_timestamp,
		types.T_year,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink, types.T_geometry, types.T_geometry32,
	},
	types.T_geometry: {
		types.T_geometry, types.T_geometry32,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},
	types.T_geometry32: {
		types.T_geometry32, types.T_geometry,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
	},
	types.T_datalink: {
		types.T_text,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_datalink,
	},

	types.T_json: {
		types.T_json,
		types.T_char, types.T_varchar, types.T_text,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
	},

	types.T_uuid: {
		types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text,
	},

	types.T_TS: {
		types.T_TS,
		types.T_varchar,
		types.T_timestamp,
		types.T_int64,
	},

	types.T_Rowid: {
		types.T_Rowid,
	},

	types.T_enum: {
		types.T_year,
		types.T_enum,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint16, types.T_uint8, types.T_uint32, types.T_uint64, types.T_uint128,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text,
	},

	types.T_year: {
		types.T_year,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128,
		types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary,
		types.T_date, types.T_datetime, types.T_timestamp, types.T_time,
	},

	types.T_array_float32: {
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	},
	types.T_array_float64: {
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	},
	types.T_array_bf16: {
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	},
	types.T_array_float16: {
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	},
	types.T_array_int8: {
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	},
	types.T_array_uint8: {
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	},
}

// jsonCastSourceTypes is intentionally narrower than JSON constructors: CAST
// must not turn implementation-only values (such as enum indexes or rowids)
// into accidental JSON strings.
var jsonCastSourceTypes = []types.T{
	types.T_any, types.T_json,
	types.T_char, types.T_varchar, types.T_text,
	types.T_binary, types.T_varbinary, types.T_blob,
	types.T_bool, types.T_bit,
	types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_year,
	types.T_float32, types.T_float64,
	types.T_decimal64, types.T_decimal128, types.T_decimal256,
	types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
	types.T_geometry, types.T_geometry32,
}

func init() {
	for _, source := range jsonCastSourceTypes {
		if !IfTypeCastSupported(source, types.T_json) {
			supportedTypeCast[source] = append(supportedTypeCast[source], types.T_json)
		}
	}
}

func IfTypeCastSupported(sourceType, targetType types.T) bool {
	supportList, ok := supportedTypeCast[sourceType]
	if ok {
		for _, t := range supportList {
			if t == targetType {
				return true
			}
		}
	}
	return false
}

type castMode uint8

// ExactDecimalCastOverload narrows an internal aggregate result by physical
// range rather than applying the public CAST precision rules. IDs 5 through
// 10 are already assigned on main and must retain their cross-branch identity.
const ExactDecimalCastOverload int32 = 11

// WidenFloatCastOverload is a planner-only physical conversion for VALUES.
// Keep ordinary CAST and assignment rounding independent of column inference.
const WidenFloatCastOverload int32 = 13

func widenFloatCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selection *FunctionSelectList) error {
	if len(parameters) != 2 || parameters[0].GetType().Oid != types.T_float32 || parameters[1].GetType().Oid != types.T_float64 {
		return moerr.NewInternalErrorNoCtx("expected FLOAT input and DOUBLE target for widening cast")
	}
	return opUnaryFixedToFixed(parameters, result, proc, length, func(v float32) float64 { return float64(v) }, selection)
}

const (
	castModeNormal castMode = iota
	castModeStrictStringWidth
	castModeStrictDecimal
	castModeExplicit
	castModeAssignment
	castModeAssignmentIgnore
	castModeDiagnosticExplicit
)

func (m castMode) explicit() bool {
	return m == castModeDiagnosticExplicit || m == castModeExplicit
}

func (m castMode) strictStringWidth() bool {
	return m == castModeStrictStringWidth
}

func NewCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return newCast(parameters, result, proc, length, selectList, castModeNormal, false)
}

func NewStrictCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	mode := castModeStrictStringWidth
	if parameters[1].GetType().Oid == types.T_decimal256 {
		mode = castModeStrictDecimal
	}
	return newCast(parameters, result, proc, length, selectList, mode, false)
}

// NewAssignCast applies the runtime SQL mode to assignment conversions.
// For strings it controls width checks; for YEAR it controls invalid values.
func NewAssignCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	mode := castModeAssignment
	if isStrictSqlMode(proc) {
		mode = castModeStrictStringWidth
	}
	err := newCast(parameters, result, proc, length, selectList, mode, true)
	if err != nil {
		target := parameters[1].GetType()
		if target.Oid == types.T_int8 && target.Width == 1 && moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
			return moerr.WithMySQLDiagnostic(err, moerr.ER_WARN_DATA_OUT_OF_RANGE, "22003")
		}
	}
	return err
}

func NewAssignIgnoreCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return newCast(parameters, result, proc, length, selectList, castModeAssignmentIgnore, true)
}

// DroppedDefaultOverload is bound only by DML. The planner supplies the
// destination column type. Empty inputs must not trigger an error.
const DroppedDefaultOverload = 3

func droppedDefault(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, rows *FunctionSelectList) error {
	if length > 0 && !rows.IgnoreAllRow() && isStrictSqlMode(proc) {
		for i := 0; i < length; i++ {
			if !rows.Contains(uint64(i)) {
				return moerr.NewNoDefaultForField(proc.Ctx, parameters[0].GetStringAt(0))
			}
		}
	}
	out := result.GetResultVector()
	out.SetLength(0)
	return out.UnionMulti(parameters[1], 0, length, proc.Mp())
}

// isStrictSqlMode reports whether the session sql_mode contains a strict flag
// (STRICT_TRANS_TABLES / STRICT_ALL_TABLES). When the resolver is unavailable
// (e.g. background/internal execution) it defaults to true, preserving the
// stricter behavior. This mirrors compile.StrictSqlMode, reimplemented here to
// avoid importing the compile package (import cycle).
func isStrictSqlMode(proc *process.Process) bool {
	// Prefer the session resolver (handles prepared-statement runtime resolution).
	if proc != nil && proc.GetResolveVariableFunc() != nil {
		if v, err := proc.GetResolveVariableFunc()("sql_mode", true, false); err == nil && v != nil {
			if s, ok := v.(string); ok {
				return process.IsStrictMode(s)
			}
		}
	}
	// Fall back to the captured SessionInfo.SqlMode (survives serialization to remote CNs).
	if proc != nil && proc.Base.SessionInfo.SqlMode != "" {
		mode := proc.Base.SessionInfo.SqlMode
		if mode == process.EmptySqlModeSentinel {
			mode = "" // normalize sentinel — explicitly non-strict
		}
		return process.IsStrictMode(mode)
	}
	// Default to strict when sql_mode is unavailable (background/internal execution).
	return true
}

// NewDiagnosticExplicitCast executes a newly bound CAST or CONVERT that
// can truncate a string. The registry keeps CAST 1 for stored expressions.
func NewDiagnosticExplicitCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return newCast(parameters, result, proc, length, selectList, castModeDiagnosticExplicit, false)
}

func NewExplicitCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return newCast(parameters, result, proc, length, selectList, castModeExplicit, false)
}

func newCast(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList, mode castMode, allowTrailingSpaceTrim bool) error {
	var err error
	execProc := proc
	// Cast Parameter1 as Type Parameter2
	fromType := parameters[0].GetType()
	toType := parameters[1].GetType()
	from := parameters[0]
	if toType.Oid == types.T_year {
		if handled, err := castToYear(proc, from, result, length, selectList, mode); handled {
			return err
		}
	}
	if fromType.Oid.IsMySQLString() && toType.Oid.IsMySQLString() &&
		(toType.Charset == types.CharsetUTF8 || toType.Charset == types.CharsetUTF8MB4Bin) &&
		(fromType.Oid == types.T_binary || fromType.Oid == types.T_varbinary || fromType.Oid == types.T_blob ||
			fromType.Charset == types.CharsetBinary || from.GetIsBin()) {
		values := vector.GenerateFunctionStrParameter(from)
		for row := uint64(0); row < uint64(length); row++ {
			if functionRowSkipped(selectList, row) {
				continue
			}
			value, null := values.GetStrValue(row)
			if !null && !utf8.Valid(value) {
				return moerr.NewCannotConvertString(proc.Ctx, string(value), "binary", "utf8mb4")
			}
			if from.IsConst() {
				break
			}
		}
	}
	if mode.explicit() && toType.IsDecimal() && fromType.IsNumeric() {
		if handled, err := explicitNumericToDecimal(from, *toType, result, length); handled {
			return err
		}
	}
	if fromType.IsDecimal() && toType.IsDecimal() && toType.Width > 0 {
		delta := toType.Scale - fromType.Scale
		// Compare the unscaled coefficient before an exact scale increase.
		// This also covers same-scale assignment into a narrower declaration.
		digits := toType.Width - delta
		if delta >= 0 && (fromType.Width <= 0 || fromType.Width > digits) {
			return castNarrowDecimal(from, *toType, result, length, selectList, digits, delta)
		}
	}
	if mode.explicit() && toType.Oid == types.T_uint64 {
		switch fromType.Oid {
		case types.T_int8:
			return signedToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[int8](from), result, length, selectList)
		case types.T_int16:
			return signedToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[int16](from), result, length, selectList)
		case types.T_int32:
			return signedToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[int32](from), result, length, selectList)
		case types.T_int64:
			return signedToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[int64](from), result, length, selectList)
		case types.T_float32:
			return floatToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[float32](from), result, length, selectList)
		case types.T_float64:
			return floatToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[float64](from), result, length, selectList)
		case types.T_decimal64:
			return decimalToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from), result, length, selectList,
				func(v types.Decimal64) string { return decimal64RoundedIntegerString(v, fromType.Scale) })
		case types.T_decimal128:
			return decimalToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from), result, length, selectList,
				func(v types.Decimal128) string { return decimal128RoundedIntegerString(v, fromType.Scale) })
		case types.T_decimal256:
			return decimalToUint64Explicit(vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from), result, length, selectList,
				func(v types.Decimal256) string { return decimal256RoundedIntegerString(v, fromType.Scale) })
		}
	}
	if mode.explicit() && toType.Oid == types.T_int64 {
		switch fromType.Oid {
		case types.T_uint8:
			return unsignedToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[uint8](from), result, length, selectList)
		case types.T_uint16:
			return unsignedToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[uint16](from), result, length, selectList)
		case types.T_uint32:
			return unsignedToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[uint32](from), result, length, selectList)
		case types.T_uint64:
			return unsignedToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[uint64](from), result, length, selectList)
		case types.T_float32:
			return floatToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[float32](from), result, length, selectList)
		case types.T_float64:
			return floatToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[float64](from), result, length, selectList)
		case types.T_decimal64:
			return decimalToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from), result, length, selectList,
				func(v types.Decimal64) string { return decimal64RoundedIntegerString(v, fromType.Scale) })
		case types.T_decimal128:
			return decimalToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from), result, length, selectList,
				func(v types.Decimal128) string { return decimal128RoundedIntegerString(v, fromType.Scale) })
		case types.T_decimal256:
			return decimalToInt64Explicit(vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from), result, length, selectList,
				func(v types.Decimal256) string { return decimal256RoundedIntegerString(v, fromType.Scale) })
		}
	}
	// Internal INSERTs (for example ALTER COPY) retain their existing
	// conversion and error contracts, even in an adjusting session mode.
	internalInsert := allowTrailingSpaceTrim && proc != nil && executor.InternalInsertFromContext(proc.Ctx) != nil
	if (mode == castModeAssignment || mode == castModeAssignmentIgnore) && !internalInsert && toType.Oid.IsInteger() {
		column := ""
		if len(parameters) == 3 && length != 0 && !parameters[2].IsNull(0) {
			column = parameters[2].GetStringAt(0)
		}
		if handled, err := castIntegerAssignment(proc, from, toType.Oid, result, length, selectList, column); handled {
			return err
		}
	}
	strictStringWidth := mode.strictStringWidth()
	if toType.Oid == types.T_json {
		return castToJSON(from, result, proc, length, selectList, mode == castModeExplicit)
	}
	reportDataTooLong := allowTrailingSpaceTrim && !internalInsert
	if toType.Oid == types.T_decimal256 {
		return castToDecimal256(proc, from, *toType, result, length, selectList, mode)
	}
	switch fromType.Oid {
	case types.T_any: // scalar null
		err = scalarNullToOthers(proc.Ctx, *toType, result, length, selectList)
	case types.T_bool:
		s := vector.GenerateFunctionFixedTypeParameter[bool](from)
		err = boolToOthers(execProc.Ctx, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_bit:
		s := vector.GenerateFunctionFixedTypeParameter[uint64](from)
		err = bitToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_int8:
		s := vector.GenerateFunctionFixedTypeParameter[int8](from)
		err = int8ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_int16:
		s := vector.GenerateFunctionFixedTypeParameter[int16](from)
		err = int16ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_int32:
		s := vector.GenerateFunctionFixedTypeParameter[int32](from)
		err = int32ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_int64:
		s := vector.GenerateFunctionFixedTypeParameter[int64](from)
		err = int64ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_uint8:
		s := vector.GenerateFunctionFixedTypeParameter[uint8](from)
		err = uint8ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_uint16:
		s := vector.GenerateFunctionFixedTypeParameter[uint16](from)
		err = uint16ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_uint32:
		s := vector.GenerateFunctionFixedTypeParameter[uint32](from)
		err = uint32ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_uint64:
		s := vector.GenerateFunctionFixedTypeParameter[uint64](from)
		err = uint64ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_float32:
		s := vector.GenerateFunctionFixedTypeParameter[float32](from)
		err = float32ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_float64:
		s := vector.GenerateFunctionFixedTypeParameter[float64](from)
		err = float64ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_decimal64:
		s := vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from)
		err = decimal64ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_decimal128:
		s := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from)
		err = decimal128ToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_decimal256:
		s := vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from)
		err = decimal256ToOthersWithProc(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_date:
		s := vector.GenerateFunctionFixedTypeParameter[types.Date](from)
		err = dateToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_datetime:
		s := vector.GenerateFunctionFixedTypeParameter[types.Datetime](from)
		err = datetimeToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_time:
		s := vector.GenerateFunctionFixedTypeParameter[types.Time](from)
		err = timeToOthers(execProc.Ctx, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_timestamp:
		s := vector.GenerateFunctionFixedTypeParameter[types.Timestamp](from)
		err = timestampToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_year:
		s := vector.GenerateFunctionFixedTypeParameter[types.MoYear](from)
		err = yearToOthers(execProc.Ctx, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink, types.T_geometry, types.T_geometry32:
		s := vector.GenerateFunctionStrParameter(from)
		err = strTypeToOthers(execProc, s, *toType, result, length, selectList, mode, allowTrailingSpaceTrim, reportDataTooLong)
	case types.T_array_float32, types.T_array_float64, types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
		//NOTE: Don't mix T_array and T_varchar.
		// T_varchar will have "[1,2,3]" string
		// T_array will have "@@@#@!#@!@#!" binary.
		s := vector.GenerateFunctionStrParameter(from)
		err = arrayTypeToOthers(proc, s, *toType, result, length, selectList)
	case types.T_uuid:
		s := vector.GenerateFunctionFixedTypeParameter[types.Uuid](from)
		err = uuidToOthers(execProc.Ctx, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_TS:
		s := vector.GenerateFunctionFixedTypeParameter[types.TS](from)
		err = tsToOthers(execProc, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	case types.T_Rowid:
		s := vector.GenerateFunctionFixedTypeParameter[types.Rowid](from)
		err = rowidToOthers(proc.Ctx, s, *toType, result, length, selectList)
	case types.T_Blockid:
		s := vector.GenerateFunctionFixedTypeParameter[types.Blockid](from)
		err = blockidToOthers(proc.Ctx, s, *toType, result, length, selectList)
	case types.T_json:
		s := vector.GenerateFunctionStrParameter(from)
		err = jsonToOthers(execProc.Ctx, s, *toType, result, length, selectList,
			strictStringWidth, allowTrailingSpaceTrim, reportDataTooLong)
	case types.T_enum:
		s := vector.GenerateFunctionFixedTypeParameter[types.Enum](from)
		err = enumToOthers(execProc.Ctx, s, *toType, result, length, selectList, strictStringWidth, reportDataTooLong)
	default:
		// XXX we set the function here to adapt to the BVT cases.
		err = formatCastError(proc.Ctx, from, *toType, "")
	}
	if allowTrailingSpaceTrim && !internalInsert && toType.Oid.IsInteger() && moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
		return moerr.WithMySQLDiagnostic(err, moerr.ER_WARN_DATA_OUT_OF_RANGE, "22003")
	}
	return err
}

func castToDecimal256(proc *process.Process, from *vector.Vector, toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, mode castMode) error {
	rs := vector.MustFunctionResult[types.Decimal256](result)
	switch from.GetType().Oid {
	case types.T_any:
		return appendNulls[types.Decimal256](result, length, selectList)
	case types.T_bit:
		s := vector.GenerateFunctionFixedTypeParameter[uint64](from)
		return integerToDecimal256(s, rs, length)
	case types.T_int8:
		s := vector.GenerateFunctionFixedTypeParameter[int8](from)
		return integerToDecimal256(s, rs, length)
	case types.T_int16:
		s := vector.GenerateFunctionFixedTypeParameter[int16](from)
		return integerToDecimal256(s, rs, length)
	case types.T_int32:
		s := vector.GenerateFunctionFixedTypeParameter[int32](from)
		return integerToDecimal256(s, rs, length)
	case types.T_int64:
		s := vector.GenerateFunctionFixedTypeParameter[int64](from)
		return integerToDecimal256(s, rs, length)
	case types.T_uint8:
		s := vector.GenerateFunctionFixedTypeParameter[uint8](from)
		return integerToDecimal256(s, rs, length)
	case types.T_uint16:
		s := vector.GenerateFunctionFixedTypeParameter[uint16](from)
		return integerToDecimal256(s, rs, length)
	case types.T_uint32:
		s := vector.GenerateFunctionFixedTypeParameter[uint32](from)
		return integerToDecimal256(s, rs, length)
	case types.T_uint64:
		s := vector.GenerateFunctionFixedTypeParameter[uint64](from)
		return integerToDecimal256(s, rs, length)
	case types.T_enum:
		s := vector.GenerateFunctionFixedTypeParameter[types.Enum](from)
		return enumToOthers(proc.Ctx, s, toType, result, length, selectList)
	case types.T_float32:
		s := vector.GenerateFunctionFixedTypeParameter[float32](from)
		return floatToDecimal256(s, rs, length, selectList)
	case types.T_float64:
		s := vector.GenerateFunctionFixedTypeParameter[float64](from)
		return floatToDecimal256(s, rs, length, selectList)
	case types.T_decimal64:
		s := vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from)
		return decimal64ToDecimal256Array(s, rs, length, selectList)
	case types.T_decimal128:
		s := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from)
		return decimal128ToDecimal256(s, rs, length, selectList)
	case types.T_decimal256:
		s := vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from)
		if canCopyDecimalCast(s.GetType(), toType) {
			if err := rs.DupFromParameter(s, length); err != nil {
				return err
			}
			v := rs.GetResultVector()
			v.SetType(toType)
			return nil
		}
		return decimal256ToDecimal256(s, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		s := vector.GenerateFunctionStrParameter(from)
		return strToDecimal256(s, rs, length, selectList, mode)
	default:
		return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("unsupported cast from %s to %s", from.GetType(), toType))
	}
}

func scalarNullToOthers(ctx context.Context,
	totype types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList) error {
	switch totype.Oid {
	case types.T_bool:
		return appendNulls[bool](result, length, selectList)
	case types.T_bit:
		return appendNulls[uint64](result, length, selectList)
	case types.T_int8:
		return appendNulls[int8](result, length, selectList)
	case types.T_int16:
		return appendNulls[int16](result, length, selectList)
	case types.T_int32:
		return appendNulls[int32](result, length, selectList)
	case types.T_int64:
		return appendNulls[int64](result, length, selectList)
	case types.T_uint8:
		return appendNulls[uint8](result, length, selectList)
	case types.T_uint16:
		return appendNulls[uint16](result, length, selectList)
	case types.T_uint32:
		return appendNulls[uint32](result, length, selectList)
	case types.T_uint64:
		return appendNulls[uint64](result, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_json,
		types.T_array_float32, types.T_array_float64, types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink, types.T_geometry, types.T_geometry32:
		return appendNulls[types.Varlena](result, length, selectList)
	case types.T_float32:
		return appendNulls[float32](result, length, selectList)
	case types.T_float64:
		return appendNulls[float64](result, length, selectList)
	case types.T_decimal64:
		return appendNulls[types.Decimal64](result, length, selectList)
	case types.T_decimal128:
		return appendNulls[types.Decimal128](result, length, selectList)
	case types.T_date:
		return appendNulls[types.Date](result, length, selectList)
	case types.T_datetime:
		return appendNulls[types.Datetime](result, length, selectList)
	case types.T_time:
		return appendNulls[types.Time](result, length, selectList)
	case types.T_timestamp:
		return appendNulls[types.Timestamp](result, length, selectList)
	case types.T_year:
		return appendNulls[types.MoYear](result, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from NULL to %s", totype))
}

func boolToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[bool],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return rs.DupFromParameter(source, length)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_binary,
		types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		// string type.
		rs := vector.MustFunctionResult[types.Varlena](result)
		return boolToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return boolToNumeric(source, rs, length, selectList)
	case types.T_year:
		rs := vector.MustFunctionResult[types.MoYear](result)
		return boolToYear(source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from bool to %s", toType))
}

func bitToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[uint64],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return bitToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return integerToEnum(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from %s to %s", source.GetType(), toType))
}

// although we can merge the int8ToOthers / int16ToOthers ... into intToOthers (use the generic).
// but for extensibility, we didn't do that.
// uint and float are the same.
func int8ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[int8],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return rs.DupFromParameter(source, length)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		// string type.
		rs := vector.MustFunctionResult[types.Varlena](result)
		return signedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from int8 to %s", toType))
}

func int16ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[int16],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return rs.DupFromParameter(source, length)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		// string type.
		rs := vector.MustFunctionResult[types.Varlena](result)
		return signedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from int16 to %s", toType))
}

func int32ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[int32],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return rs.DupFromParameter(source, length)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		// string type.
		rs := vector.MustFunctionResult[types.Varlena](result)
		return signedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from int32 to %s", toType))
}

func int64ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[int64],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return rs.DupFromParameter(source, length)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		// string type.
		rs := vector.MustFunctionResult[types.Varlena](result)
		return signedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return integerToEnum(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from int64 to %s", toType))
}

func uint8ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[uint8],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return rs.DupFromParameter(source, length)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return unsignedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return integerToEnum(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from uint8 to %s", toType))
}

func uint16ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[uint16],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return rs.DupFromParameter(source, length)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return unsignedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return integerToEnum(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from uint16 to %s", toType))
}

func uint32ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[uint32],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return rs.DupFromParameter(source, length)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return unsignedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return integerToEnum(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from uint32 to %s", toType))
}

func uint64ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[uint64],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return rs.DupFromParameter(source, length)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return integerToDecimal64(source, rs, length)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return integerToDecimal128(source, rs, length)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return integerToDecimal256(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return unsignedToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return integerToTime(ctx, source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return integerToTimestamp(source, rs, length, selectList)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return integerToEnum(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from uint64 to %s", toType))
}

func float32ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[float32],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		if rs.GetType().Scale >= 0 && rs.GetType().Width > 0 {
			return floatToFixFloat(ctx, source, rs, length, selectList)
		}
		return rs.DupFromParameter(source, length)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		// Preserve scale from source float32(M,D) when casting to float64
		sourceScale := source.GetType().Scale
		if sourceScale > 0 && source.GetType().Width > 0 {
			// Apply source scale to the result type for proper comparison
			resultType := rs.GetType()
			resultType.Scale = sourceScale
			resultType.Width = source.GetType().Width
			rs.GetResultVector().SetType(resultType)
			return floatToFixFloat(ctx, source, rs, length, selectList)
		}
		if rs.GetType().Scale >= 0 && rs.GetType().Width > 0 {
			return floatToFixFloat(ctx, source, rs, length, selectList)
		}
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return floatToDecimal64(source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return floatToDecimal128(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return floatToStr(ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from float32 to %s", toType))
}

func float64ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[float64],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return numericToBool(source, rs, length, selectList)
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return numericToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return floatToInteger(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		if rs.GetType().Scale >= 0 && rs.GetType().Width > 0 {
			return floatToFixFloat(ctx, source, rs, length, selectList)
		}
		return numericToNumeric(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		if rs.GetType().Scale >= 0 && rs.GetType().Width > 0 {
			return floatToFixFloat(ctx, source, rs, length, selectList)
		}
		return rs.DupFromParameter(source, length)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return floatToDecimal64(source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return floatToDecimal128(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_text, types.T_varbinary, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return floatToStr(ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from float64 to %s", toType))
}

func dateToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Date],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return dateToSigned(source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return dateToSigned(source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return dateToDecimal64(source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return dateToDecimal128(source, rs, length, selectList)
	case types.T_date:
		rs := vector.MustFunctionResult[types.Date](result)
		return rs.DupFromParameter(source, length)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return dateToTime(source, rs, length, selectList)
	case types.T_timestamp:
		zone := time.Local
		if proc != nil {
			zone = proc.GetSessionInfo().TimeZone
		}
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return dateToTimestamp(source, rs, length, zone)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return dateToDatetime(source, rs, length, selectList)
	case types.T_year:
		rs := vector.MustFunctionResult[types.MoYear](result)
		return dateToYear(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return dateToStr(proc.Ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("unsupported cast from date to %s", toType))
}

func datetimeToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Datetime],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return datetimeToInt32(proc.Ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return datetimeToInt64(source, rs, length, selectList)
	case types.T_timestamp:
		zone := time.Local
		if proc != nil {
			zone = proc.GetSessionInfo().TimeZone
		}
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return datetimeToTimestamp(source, rs, length, zone, toType.Scale)
	case types.T_date:
		rs := vector.MustFunctionResult[types.Date](result)
		return datetimeToDate(source, rs, length, selectList)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return datetimeToDatetime(proc.Ctx, source, rs, length, toType.Scale)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return datetimeToTime(source, rs, length, selectList)
	case types.T_year:
		rs := vector.MustFunctionResult[types.MoYear](result)
		return datetimeToYear(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return datetimeToStr(proc.Ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return datetimeToDecimal64(proc.Ctx, source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return datetimeToDecimal128(proc.Ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("unsupported cast from datetime to %s", toType))
}

func timestampToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Timestamp],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	zone := time.Local
	if proc != nil {
		zone = proc.GetSessionInfo().TimeZone
	}

	switch toType.Oid {
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return timestampToInt32(proc.Ctx, source, rs, length, zone, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return timestampToInt64(source, rs, length, zone, selectList)
	case types.T_date:
		rs := vector.MustFunctionResult[types.Date](result)
		return timestampToDate(proc.Ctx, source, rs, length, zone)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return timestampToDatetime(proc.Ctx, source, rs, length, zone)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return timestampToTimestamp(proc.Ctx, source, rs, length, toType.Scale)
	case types.T_year:
		rs := vector.MustFunctionResult[types.MoYear](result)
		return timestampToYear(source, rs, length, zone, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return timestampToStr(proc.Ctx, source, rs, length, zone, toType, strictStringWidth...)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return timestampToDecimal64(source, rs, length, zone, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return timestampToDecimal128(source, rs, length, zone, selectList)
	}
	return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("unsupported cast from timestamp to %s", toType))
}

func timeToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.Time],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return timeToInteger(ctx, source, rs, length, selectList)
	case types.T_date:
		rs := vector.MustFunctionResult[types.Date](result)
		return timeToDate(source, rs, length, selectList)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return timeToDatetime(source, rs, length, selectList)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return timeToTime(ctx, source, rs, length, toType.Scale)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return timeToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return timeToDecimal64(ctx, source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return timeToDecimal128(ctx, source, rs, length, selectList)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from time to %s", toType))
}

func decimal64ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Decimal64],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return decimal64ToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return decimal64ToFloat(ctx, source, rs, length, 32)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return decimal64ToFloat(ctx, source, rs, length, 64)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return decimal64ToSigned(ctx, source, rs, 8, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return decimal64ToSigned(ctx, source, rs, 16, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return decimal64ToSigned(ctx, source, rs, 32, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return decimal64ToSigned(ctx, source, rs, 64, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return decimal64ToUnsigned(ctx, source, rs, 8, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return decimal64ToUnsigned(ctx, source, rs, 16, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return decimal64ToUnsigned(ctx, source, rs, 32, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return decimal64ToUnsigned(ctx, source, rs, 64, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		if canCopyDecimalCast(source.GetType(), toType) {
			if err := rs.DupFromParameter(source, length); err != nil {
				return err
			}
			v := rs.GetResultVector()
			v.SetType(toType)
			return nil
		}
		return decimal64ToDecimal64(source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return decimal64ToDecimal128Array(source, rs, length, selectList)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		return decimal64ToDecimal256(source, rs, length)
	case types.T_timestamp:
		zone := time.Local
		if proc != nil {
			zone = proc.GetSessionInfo().TimeZone
		}
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return decimal64ToTimestamp(source, rs, length, zone, selectList)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return decimal64ToDatetime(source, rs, length, selectList)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return decimal64ToTime(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return decimal64ToStr(ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from decimal64 to %s", toType))
}

func decimal128ToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Decimal128],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	ctx := proc.Ctx
	switch toType.Oid {
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return decimal128ToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return decimal128ToSigned(ctx, source, rs, 8, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return decimal128ToSigned(ctx, source, rs, 16, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return decimal128ToSigned(ctx, source, rs, 32, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return decimal128ToSigned(ctx, source, rs, 64, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return decimal128ToUnsigned(ctx, source, rs, 8, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return decimal128ToUnsigned(ctx, source, rs, 16, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return decimal128ToUnsigned(ctx, source, rs, 32, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return decimal128ToUnsigned(ctx, source, rs, 64, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return decimal128ToDecimal64(ctx, source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		if canCopyDecimalCast(source.GetType(), toType) {
			if err := rs.DupFromParameter(source, length); err != nil {
				return err
			}
			rs.GetResultVector().SetType(toType)
			return nil
		}
		return decimal128ToDecimal128(source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return decimal128ToFloat(ctx, source, rs, length, 32)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return decimal128ToFloat(ctx, source, rs, length, 64)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return decimal128ToTime(source, rs, length, selectList)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return decimal128ToDatetime(source, rs, length, selectList)
	case types.T_timestamp:
		zone := time.Local
		if proc != nil {
			zone = proc.GetSessionInfo().TimeZone
		}
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return decimal128ToTimestamp(source, rs, length, zone, selectList)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return decimal128ToStr(ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from decimal128 to %s", toType))
}

func decimal256ToOthers(
	ctx context.Context,
	source vector.FunctionParameterWrapper[types.Decimal256],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	return decimal256ToOthersWithContext(ctx, nil, source, toType, result, length, selectList, strictStringWidth...)
}

func decimal256ToOthersWithProc(
	proc *process.Process,
	source vector.FunctionParameterWrapper[types.Decimal256],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	return decimal256ToOthersWithContext(proc.Ctx, proc, source, toType, result, length, selectList, strictStringWidth...)
}

func decimal256ToOthersWithContext(
	ctx context.Context, proc *process.Process,
	source vector.FunctionParameterWrapper[types.Decimal256],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return decimal256ToBitWithIgnore(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return decimal256ToSigned(ctx, source, rs, 8, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return decimal256ToSigned(ctx, source, rs, 16, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return decimal256ToSigned(ctx, source, rs, 32, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return decimal256ToSigned(ctx, source, rs, 64, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return decimal256ToUnsigned(ctx, source, rs, 8, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return decimal256ToUnsigned(ctx, source, rs, 16, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return decimal256ToUnsigned(ctx, source, rs, 32, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return decimal256ToUnsigned(ctx, source, rs, 64, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return decimal256ToDecimal64(source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return decimal256ToDecimal128(source, rs, length, selectList)
	case types.T_decimal256:
		rs := vector.MustFunctionResult[types.Decimal256](result)
		if canCopyDecimalCast(source.GetType(), toType) {
			if err := rs.DupFromParameter(source, length); err != nil {
				return err
			}
			v := rs.GetResultVector()
			v.SetType(toType)
			return nil
		}
		return decimal256ToDecimal256(source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return decimal256ToFloat(source, rs, length)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return decimal256ToFloat(source, rs, length)
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return decimal256ToStr(ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from decimal256 to %s", toType))
}

// geometryToTextCast renders a GEOMETRY/GEOMETRY32 value as WKT for casts to a
// textual type, matching ST_AsText.
func geometryToTextCast(
	ctx context.Context,
	source vector.FunctionParameterWrapper[types.Varlena],
	result vector.FunctionResultWrapper,
	length int,
	toType types.Type,
	strictStringWidth bool,
	allowTrailingSpaceTrim bool,
	reportDataTooLong bool,
) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := source.GetStrValue(i)
		if null {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		wkt, _, _, err := decodeGeometryPayload(v)
		if err != nil {
			return err
		}
		if (toType.Oid == types.T_char || toType.Oid == types.T_varchar) &&
			toType.Width >= 0 && utf8.RuneCountInString(wkt) > int(toType.Width) {
			destLen := int(toType.Width)
			if (allowTrailingSpaceTrim && overLenIsAllTrailingSpaces(wkt, destLen)) || !strictStringWidth {
				wkt = truncateStringByRunes(wkt, destLen)
			} else if allowTrailingSpaceTrim {
				extraInfo := fmt.Sprintf(
					"Src length %v is larger than Dest length %v",
					utf8.RuneCountInString(wkt),
					destLen,
				)
				return formatGeometryWidthError(
					ctx,
					source.GetSourceVector(),
					wkt,
					toType,
					extraInfo,
					reportDataTooLong,
				)
			} else {
				extraInfo := fmt.Sprintf(
					"Src length %v is larger than Dest length %v",
					utf8.RuneCountInString(wkt),
					destLen,
				)
				return formatGeometryWidthError(
					ctx,
					source.GetSourceVector(),
					wkt,
					toType,
					extraInfo,
					false,
				)
			}
		}
		if err := rs.AppendBytes([]byte(wkt), false); err != nil {
			return err
		}
	}
	return nil
}

func strTypeToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Varlena],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList,
	mode castMode, allowTrailingSpaceTrim bool, reportDataTooLong bool) error {
	ctx := proc.Ctx
	strictStringWidth := mode.strictStringWidth()
	explicit := mode.explicit()
	assignmentCast := mode == castModeStrictStringWidth

	fromType := source.GetType()
	// Geometry is stored as bare WKB. Casting to a textual type must render
	// WKT (like ST_AsText); the generic string-copy path below would otherwise
	// emit the raw, unreadable WKB bytes. Casts to binary/varbinary/blob (raw
	// payload) and to another geometry type keep the existing behavior.
	if fromType.Oid == types.T_geometry || fromType.Oid == types.T_geometry32 {
		switch toType.Oid {
		case types.T_char, types.T_varchar, types.T_text:
			return geometryToTextCast(
				ctx,
				source,
				result,
				length,
				toType,
				strictStringWidth,
				allowTrailingSpaceTrim,
				reportDataTooLong,
			)
		}
	}
	if fromType.Oid == types.T_blob {
		// For handling BLOB to ARRAY implicit casting.
		// This is used for VECTOR FAST/BINARY IO.
		// SQL: insert into t2 values(2, decode("7e98b23e9e10383b2f41133f", "hex"));
		switch toType.Oid {
		case types.T_array_float32:
			rs := vector.MustFunctionResult[types.Varlena](result)
			return blobToArray[float32](ctx, source, rs, length, toType)
		case types.T_array_float64:
			rs := vector.MustFunctionResult[types.Varlena](result)
			return blobToArray[float64](ctx, source, rs, length, toType)
		case types.T_array_bf16:
			rs := vector.MustFunctionResult[types.Varlena](result)
			return blobToArray[types.BF16](ctx, source, rs, length, toType)
		case types.T_array_float16:
			rs := vector.MustFunctionResult[types.Varlena](result)
			return blobToArray[types.Float16](ctx, source, rs, length, toType)
		case types.T_array_int8:
			rs := vector.MustFunctionResult[types.Varlena](result)
			return blobToArray[int8](ctx, source, rs, length, toType)
		case types.T_array_uint8:
			rs := vector.MustFunctionResult[types.Varlena](result)
			return blobToArray[uint8](ctx, source, rs, length, toType)
			// NOTE 1: don't add `switch default` and panic here. If `T_blob` to `ARRAY` is not required,
			// then continue to the `str` to `Other` code.
			// NOTE 2: don't create a switch T_blob case in NewCast() as
			// we only want to handle BLOB-->ARRAY condition separately and
			// rest of the flow is similar to strTypeToOthers.
		}
	}
	switch toType.Oid {
	case types.T_bit:
		rs := vector.MustFunctionResult[uint64](result)
		return strToBit(ctx, proc, source, rs, int(toType.Width), length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return strToSigned(proc, source, rs, 8, length, selectList, mode)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return strToSigned(proc, source, rs, 16, length, selectList, mode)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return strToSigned(proc, source, rs, 32, length, selectList, mode)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return strToSigned(proc, source, rs, 64, length, selectList, mode)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return strToUnsigned(proc, source, rs, 8, length, selectList, mode)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return strToUnsigned(proc, source, rs, 16, length, selectList, mode)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return strToUnsigned(proc, source, rs, 32, length, selectList, mode)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return strToUnsigned(proc, source, rs, 64, length, selectList, mode)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return strToFloat(ctx, CompatibilityModeFromProcess(proc), source, rs, 32, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return strToFloat(ctx, CompatibilityModeFromProcess(proc), source, rs, 64, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return strToDecimal64(source, rs, length, selectList, explicit)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return strToDecimal128(source, rs, length, selectList, explicit)
	case types.T_bool:
		rs := vector.MustFunctionResult[bool](result)
		return strToBool(source, rs, length, selectList)
	case types.T_json:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToJson(source, rs, length, selectList)
	case types.T_uuid:
		rs := vector.MustFunctionResult[types.Uuid](result)
		return strToUuid(source, rs, length, selectList)
	case types.T_date:
		rs := vector.MustFunctionResult[types.Date](result)
		return strToDate(proc, source, rs, length, selectList, assignmentCast)
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		return strToDatetime(proc, source, rs, length, selectList, assignmentCast)
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		return strToTime(source, rs, length, selectList)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		zone := time.Local
		if proc != nil {
			zone = proc.GetSessionInfo().TimeZone
		}
		return strToTimestamp(proc, source, rs, zone, length, selectList, assignmentCast)
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_datalink, types.T_geometry, types.T_geometry32:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToStr(ctx, proc, source, rs, length, toType,
			strictStringWidth, allowTrailingSpaceTrim, reportDataTooLong)
	case types.T_array_float32:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToArray[float32](ctx, source, rs, length, toType)
	case types.T_array_float64:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToArray[float64](ctx, source, rs, length, toType)
	case types.T_array_bf16:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToArray[types.BF16](ctx, source, rs, length, toType)
	case types.T_array_float16:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToArray[types.Float16](ctx, source, rs, length, toType)
	case types.T_array_int8:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToArray[int8](ctx, source, rs, length, toType)
	case types.T_array_uint8:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return strToArray[uint8](ctx, source, rs, length, toType)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from %s to %s", source.GetType(), toType))
}

func arrayTypeToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.Varlena],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList) error {
	ctx := proc.Ctx
	rs := vector.MustFunctionResult[types.Varlena](result)
	fromType := source.GetType()

	switch fromType.Oid {
	case types.T_array_float32:
		return arrayToArrayDispatch[float32](proc, source, rs, length, toType)
	case types.T_array_float64:
		return arrayToArrayDispatch[float64](proc, source, rs, length, toType)
	case types.T_array_bf16:
		return arrayToArrayDispatch[types.BF16](proc, source, rs, length, toType)
	case types.T_array_float16:
		return arrayToArrayDispatch[types.Float16](proc, source, rs, length, toType)
	case types.T_array_int8:
		return arrayToArrayDispatch[int8](proc, source, rs, length, toType)
	case types.T_array_uint8:
		return arrayToArrayDispatch[uint8](proc, source, rs, length, toType)
	}

	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from %s to %s", fromType, toType))
}

// arrayToArrayDispatch resolves the target element type for a vector->vector
// cast whose source element type I is already known, then runs the float32
// bridge in arrayToArray. Covers all 25 (5x5) vector-pair casts.
func arrayToArrayDispatch[I types.ArrayElement](proc *process.Process,
	source vector.FunctionParameterWrapper[types.Varlena],
	rs *vector.FunctionResult[types.Varlena], length int, toType types.Type) error {
	switch toType.Oid {
	case types.T_array_float32:
		return arrayToArray[I, float32](proc.Ctx, source, rs, length, toType)
	case types.T_array_float64:
		return arrayToArray[I, float64](proc.Ctx, source, rs, length, toType)
	case types.T_array_bf16:
		return arrayToArray[I, types.BF16](proc.Ctx, source, rs, length, toType)
	case types.T_array_float16:
		return arrayToArray[I, types.Float16](proc.Ctx, source, rs, length, toType)
	case types.T_array_int8:
		return arrayToArray[I, int8](proc.Ctx, source, rs, length, toType)
	case types.T_array_uint8:
		return arrayToArray[I, uint8](proc.Ctx, source, rs, length, toType)
	}
	return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("unsupported cast to %s", toType))
}

func uuidToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.Uuid],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_char, types.T_varchar, types.T_blob,
		types.T_binary, types.T_varbinary, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return uuidToStr(ctx, source, rs, length, toType, strictStringWidth...)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from uuid to %s", toType))
}

func tsToOthers(proc *process.Process,
	source vector.FunctionParameterWrapper[types.TS],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_TS:
		rs := vector.MustFunctionResult[types.TS](result)
		return rs.DupFromParameter(source, length)
	case types.T_varchar:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return tsToStr(proc.Ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return tsToTimestamp(proc, source, rs, length, toType)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return tsToInt64(proc.Ctx, source, rs, length, toType)
	}
	return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("unsupported cast from ts to %s", toType))
}

func rowidToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.Rowid],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList) error {
	if toType.Oid == types.T_Rowid {
		rs := vector.MustFunctionResult[types.Rowid](result)
		return rs.DupFromParameter(source, length)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from rowid to %s", toType))
}

func blockidToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.Blockid],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList) error {
	if toType.Oid == types.T_Blockid {
		rs := vector.MustFunctionResult[types.Blockid](result)
		return rs.DupFromParameter(source, length)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from blockid to %s", toType))
}

func jsonToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.Varlena],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList,
	strictStringWidth bool, allowTrailingSpaceTrim bool, reportDataTooLong bool) error {
	switch toType.Oid {
	case types.T_json:
		rs := vector.MustFunctionResult[types.Varlena](result)
		for i := uint64(0); i < uint64(length); i++ {
			v, null := source.GetStrValue(i)
			if err := rs.AppendBytes(v, null); err != nil {
				return err
			}
		}
		return nil
	case types.T_char, types.T_varchar, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return jsonToStr(ctx, source, rs, length, selectList,
			strictStringWidth, allowTrailingSpaceTrim, reportDataTooLong)
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128:
		return jsonToNumeric(ctx, source, result, length, toType)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from json to %s", toType))
}

// jsonCastErr returns the standard error for invalid JSON to numeric cast.
func jsonCastErr(ctx context.Context, toOid types.T) error {
	return moerr.NewInvalidArg(ctx, "operator cast", fmt.Sprintf("[JSON -> %s]", toOid.String()))
}

// jsonToScalar extracts a numeric scalar from JSON. Returns (float64, isNull, ok). Used for all JSON->numeric casts.
func jsonToScalar(bj bytejson.ByteJson) (float64, bool, bool) {
	switch bj.Type {
	case bytejson.TpCodeInt64:
		return float64(bj.GetInt64()), false, true
	case bytejson.TpCodeUint64:
		return float64(bj.GetUint64()), false, true
	case bytejson.TpCodeFloat64:
		return bj.GetFloat64(), false, true
	case bytejson.TpCodeString:
		s := bj.GetString()
		if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
			s = s[1 : len(s)-1]
		}
		f, err := strconv.ParseFloat(string(s), 64)
		if err != nil {
			return 0, false, false
		}
		return f, false, true
	case bytejson.TpCodeLiteral:
		if bj.Data[0] == bytejson.LiteralNull {
			return 0, true, true
		}
		return 0, false, false
	case bytejson.TpCodeObject, bytejson.TpCodeArray:
		return 0, false, false
	default:
		return 0, true, true
	}
}

// jsonToNumeric implements JSON -> all numeric types in one loop; append per row via type switch.
func jsonToNumeric(ctx context.Context, source vector.FunctionParameterWrapper[types.Varlena],
	result vector.FunctionResultWrapper, length int, toType types.Type) error {
	for i := uint64(0); i < uint64(length); i++ {
		v, null := source.GetStrValue(i)
		if null {
			if err := jsonAppendNull(result, toType); err != nil {
				return err
			}
			continue
		}
		f, isNull, ok := jsonToScalar(types.DecodeJson(v))
		if !ok {
			return jsonCastErr(ctx, toType.Oid)
		}
		if isNull {
			if err := jsonAppendNull(result, toType); err != nil {
				return err
			}
			continue
		}
		if err := jsonAppendValue(ctx, result, toType, f); err != nil {
			return err
		}
	}
	return nil
}

func jsonAppendNull(result vector.FunctionResultWrapper, toType types.Type) error {
	switch toType.Oid {
	case types.T_int8:
		return vector.MustFunctionResult[int8](result).Append(0, true)
	case types.T_int16:
		return vector.MustFunctionResult[int16](result).Append(0, true)
	case types.T_int32:
		return vector.MustFunctionResult[int32](result).Append(0, true)
	case types.T_int64:
		return vector.MustFunctionResult[int64](result).Append(0, true)
	case types.T_uint8:
		return vector.MustFunctionResult[uint8](result).Append(0, true)
	case types.T_uint16:
		return vector.MustFunctionResult[uint16](result).Append(0, true)
	case types.T_uint32:
		return vector.MustFunctionResult[uint32](result).Append(0, true)
	case types.T_uint64:
		return vector.MustFunctionResult[uint64](result).Append(0, true)
	case types.T_float32:
		return vector.MustFunctionResult[float32](result).Append(0, true)
	case types.T_float64:
		return vector.MustFunctionResult[float64](result).Append(0, true)
	case types.T_decimal64:
		return vector.MustFunctionResult[types.Decimal64](result).Append(0, true)
	case types.T_decimal128:
		return vector.MustFunctionResult[types.Decimal128](result).Append(types.Decimal128{}, true)
	default:
		panic("jsonAppendNull: unsupported type")
	}
}

func jsonAppendValue(ctx context.Context, result vector.FunctionResultWrapper, toType types.Type, f float64) error {
	toOid := toType.Oid
	switch toOid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
		val := int64(f)
		if f < math.MinInt64 || f > math.MaxInt64 || math.IsNaN(f) {
			return jsonCastErr(ctx, toOid)
		}
		if toOid == types.T_int8 && (val < math.MinInt8 || val > math.MaxInt8) {
			return jsonCastErr(ctx, toOid)
		}
		if toOid == types.T_int16 && (val < math.MinInt16 || val > math.MaxInt16) {
			return jsonCastErr(ctx, toOid)
		}
		if toOid == types.T_int32 && (val < math.MinInt32 || val > math.MaxInt32) {
			return jsonCastErr(ctx, toOid)
		}
		switch toOid {
		case types.T_int8:
			return vector.MustFunctionResult[int8](result).Append(int8(val), false)
		case types.T_int16:
			return vector.MustFunctionResult[int16](result).Append(int16(val), false)
		case types.T_int32:
			return vector.MustFunctionResult[int32](result).Append(int32(val), false)
		default:
			return vector.MustFunctionResult[int64](result).Append(val, false)
		}
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		val := int64(f)
		if val < 0 || f > math.MaxUint64 || math.IsNaN(f) {
			return jsonCastErr(ctx, toOid)
		}
		u := uint64(val)
		if toOid == types.T_uint8 && u > math.MaxUint8 {
			return jsonCastErr(ctx, toOid)
		}
		if toOid == types.T_uint16 && u > math.MaxUint16 {
			return jsonCastErr(ctx, toOid)
		}
		if toOid == types.T_uint32 && u > math.MaxUint32 {
			return jsonCastErr(ctx, toOid)
		}
		switch toOid {
		case types.T_uint8:
			return vector.MustFunctionResult[uint8](result).Append(uint8(u), false)
		case types.T_uint16:
			return vector.MustFunctionResult[uint16](result).Append(uint16(u), false)
		case types.T_uint32:
			return vector.MustFunctionResult[uint32](result).Append(uint32(u), false)
		default:
			return vector.MustFunctionResult[uint64](result).Append(u, false)
		}
	case types.T_float32:
		if f < -math.MaxFloat32 || f > math.MaxFloat32 {
			return jsonCastErr(ctx, toOid)
		}
		return vector.MustFunctionResult[float32](result).Append(float32(f), false)
	case types.T_float64:
		return vector.MustFunctionResult[float64](result).Append(f, false)
	case types.T_decimal64:
		d, err := types.Decimal64FromFloat64(f, int32(toType.Width), int32(toType.Scale))
		if err != nil {
			return err
		}
		return vector.MustFunctionResult[types.Decimal64](result).Append(d, false)
	case types.T_decimal128:
		d, err := types.Decimal128FromFloat64(f, int32(toType.Width), int32(toType.Scale))
		if err != nil {
			return err
		}
		return vector.MustFunctionResult[types.Decimal128](result).Append(d, false)
	case types.T_decimal256:
		d, err := types.Decimal256FromFloat64(f, int32(toType.Width), int32(toType.Scale))
		if err != nil {
			return err
		}
		return vector.MustFunctionResult[types.Decimal256](result).Append(d, false)
	default:
		panic("jsonAppendValue: unsupported type")
	}
}

func enumToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.Enum],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_int8:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[int8](result), length, selectList)
	case types.T_int16:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[int16](result), length, selectList)
	case types.T_int32:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[int32](result), length, selectList)
	case types.T_int64:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[int64](result), length, selectList)
	case types.T_uint8:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[uint8](result), length, selectList)
	case types.T_uint16, types.T_uint128:
		rs := vector.MustFunctionResult[uint16](result)
		return enumToUint16(source, rs, length, selectList)
	case types.T_uint32:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[uint32](result), length, selectList)
	case types.T_uint64:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[uint64](result), length, selectList)
	case types.T_float32:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[float32](result), length, selectList)
	case types.T_float64:
		return numericToNumeric(ctx, source, vector.MustFunctionResult[float64](result), length, selectList)
	case types.T_decimal64:
		return integerToDecimal64(source, vector.MustFunctionResult[types.Decimal64](result), length)
	case types.T_decimal128:
		return integerToDecimal128(source, vector.MustFunctionResult[types.Decimal128](result), length)
	case types.T_decimal256:
		return integerToDecimal256(source, vector.MustFunctionResult[types.Decimal256](result), length)
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return enumToStr(ctx, source, rs, length, selectList, strictStringWidth...)
	case types.T_enum:
		rs := vector.MustFunctionResult[types.Enum](result)
		return rs.DupFromParameter(source, length)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from enum to %s", toType.String()))
}

func integerToFixFloat[T1, T2 constraints.Integer | constraints.Float](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T1], to *vector.FunctionResult[T2], length uint64) error {

	max_value := math.Pow10(int(to.GetType().Width-to.GetType().Scale)) - 1
	var i uint64
	var dftValue T2
	for i = 0; i < length; i++ {
		v, isnull := from.GetValue(i)
		if isnull {
			if err := to.Append(dftValue, true); err != nil {
				return err
			}
		} else {
			if float64(v) < -max_value || float64(v) > max_value {
				return moerr.NewOutOfRangef(ctx, "float", "value '%v'", v)
			}
			if err := to.Append(T2(v), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func floatToFixFloat[T1, T2 constraints.Float](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T1], to *vector.FunctionResult[T2], length int, selectList *FunctionSelectList) error {

	pow := math.Pow10(int(to.GetType().Scale))
	max_value := math.Pow10(int(to.GetType().Width - to.GetType().Scale))
	max_value -= 1.0 / pow
	var i uint64
	var dftValue T2
	for i = 0; i < uint64(length); i++ {
		v, isnull := from.GetValue(i)
		if isnull {
			if err := to.Append(dftValue, true); err != nil {
				return err
			}
		} else {
			v2 := float64(v)
			tmp := math.Round((v2-math.Floor(v2))*pow) / pow
			v2 = math.Floor(v2) + tmp
			if v2 < -max_value || v2 > max_value {
				return moerr.NewOutOfRangef(ctx, "float", "value '%v'", v)
			}
			if err := to.Append(T2(v2), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func floatNumToFixFloat[T1 constraints.Float](
	ctx context.Context, from float64, to *vector.FunctionResult[T1], originStr string) (T1, error) {

	pow := math.Pow10(int(to.GetType().Scale))
	max_value := math.Pow10(int(to.GetType().Width - to.GetType().Scale))
	max_value -= 1.0 / pow

	tmp := math.Round((from-math.Floor(from))*pow) / pow
	v := math.Floor(from) + tmp
	if v < -max_value || v > max_value {
		if originStr == "" {
			return 0, moerr.NewOutOfRangef(ctx, "float", "value '%v'", from)
		} else {
			return 0, moerr.NewOutOfRangef(ctx, "float", "value '%s'", originStr)
		}
	}
	return T1(v), nil
}

// XXX do not use it to cast float to integer, please use floatToInteger
func numericToNumeric[T1, T2 constraints.Integer | constraints.Float](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T1], to *vector.FunctionResult[T2], length int, selectList *FunctionSelectList) error {
	var i uint64
	var dftValue T2
	times := uint64(length)

	if to.GetType().Scale >= 0 && to.GetType().Width > 0 {
		return integerToFixFloat(ctx, from, to, times)
	}

	if err := overflowForNumericToNumeric[T1, T2](ctx, from.UnSafeGetAllValue(),
		from.GetSourceVector().GetNulls()); err != nil {
		return err
	}

	for i = 0; i < times; i++ {
		v, isnull := from.GetValue(i)
		if isnull {
			if err := to.Append(dftValue, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(T2(v), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func numericToBitWithIgnore[T constraints.Integer | constraints.Float](
	ctx context.Context, proc *process.Process,
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[uint64], bitSize int,
	length int, selectList *FunctionSelectList) error {
	max := maxBitValue(bitSize)
	for i := 0; i < length; i++ {
		v, null := from.GetValue(uint64(i))
		if null {
			if err := to.Append(uint64(0), true); err != nil {
				return err
			}
		} else {
			floatValue := float64(v)
			if floatValue < 0 {
				// BIT(64) values are commonly transported through signed integer
				// APIs (for example, JDBC setLong). Preserve the integer's bit
				// pattern so values with the high bit set are not rejected.
				if bitSize == 64 {
					switch any(v).(type) {
					case int, int8, int16, int32, int64:
						if err := to.Append(uint64(v), false); err != nil {
							return err
						}
						continue
					}
				}
				if !statementIgnore(proc) {
					return moerr.NewOutOfRangef(ctx, fmt.Sprintf("int%d", bitSize), "value %v", v)
				}
				if err := to.Append(0, false); err != nil {
					return err
				}
				continue
			}
			var val uint64
			switch any(v).(type) {
			case float32, float64:
				rounded := math.Round(floatValue)
				if math.IsNaN(rounded) || floatExceedsBitRange(rounded, bitSize) {
					if statementIgnore(proc) {
						if err := to.Append(max, false); err != nil {
							return err
						}
						continue
					}
					return moerr.NewOutOfRangef(ctx, fmt.Sprintf("int%d", bitSize), "value %v", v)
				}
				val = uint64(rounded)
			default:
				val = uint64(v)
			}

			if val > max {
				if statementIgnore(proc) {
					if err := to.Append(max, false); err != nil {
						return err
					}
					continue
				}
				return moerr.NewOutOfRangef(ctx, fmt.Sprintf("int%d", bitSize), "value %d", val)
			}
			if err := to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func maxBitValue(bitSize int) uint64 {
	if bitSize >= 64 {
		return math.MaxUint64
	}
	if bitSize <= 0 {
		return 0
	}
	return uint64(1)<<bitSize - 1
}

func floatExceedsBitRange(value float64, bitSize int) bool {
	if math.IsInf(value, 0) {
		return true
	}
	if bitSize >= 64 {
		// math.MaxUint64 rounds to 2^64 as float64, so use the exclusive
		// upper bound rather than comparing with float64(maxBitValue(64)).
		return value >= math.Exp2(64)
	}
	return value > float64(maxBitValue(bitSize))
}

// XXX do not use it to cast float to integer, please use floatToInteger
func floatToInteger[T1 constraints.Float, T2 constraints.Integer](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T1], to *vector.FunctionResult[T2],
	length int, selectList *FunctionSelectList) error {
	var i uint64
	var dftValue T2
	times := uint64(length)
	if err := overflowForNumericToNumeric[T1, T2](ctx, from.UnSafeGetAllValue(), from.GetSourceVector().GetNulls()); err != nil {
		return err
	}
	for i = 0; i < times; i++ {
		v, isnull := from.GetValue(i)
		if isnull {
			if err := to.Append(dftValue, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(T2(math.Round(float64(v))), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func numericToBool[T constraints.Integer | constraints.Float](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[bool], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		err := to.Append(v != 0, null)
		if err != nil {
			return err
		}
	}
	return nil
}

func boolToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[bool],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			var v1 []byte
			if v {
				v1 = []byte("1")
			} else {
				v1 = []byte("0")
			}
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte("0")
			if v {
				result = []byte("1")
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) &&
				(toType.Oid == types.T_char || toType.Oid == types.T_varchar) {
				return formatDataTruncationError(
					ctx,
					from.GetSourceVector(),
					toType,
					fmt.Sprintf("%v is larger than Dest length %v", v, toType.Width),
					assignmentCast(strictStringWidth),
				)
			}
			if toType.Oid == types.T_binary {
				for len(result) < int(toType.Width) {
					result = append(result, 0)
				}
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func boolToNumeric[T constraints.Integer | constraints.Float](
	from vector.FunctionParameterWrapper[bool],
	to *vector.FunctionResult[T], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft T
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null || selectList.Contains(i) {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			if v {
				if err := to.Append(1, false); err != nil {
					return err
				}
			} else {
				if err := to.Append(0, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// boolToYear converts bool to YEAR type
// MySQL behavior: true -> 2001, false -> 0
func boolToYear(
	from vector.FunctionParameterWrapper[bool],
	to *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if v {
				// MySQL: true -> 2001
				if err := to.Append(types.MoYear(2001), false); err != nil {
					return err
				}
			} else {
				// MySQL: false -> 0
				if err := to.Append(types.MoYear(0), false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func bitToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[uint64],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {

	// Encode into a buffer captured once per call rather than types.EncodeUint64(&v),
	// which returns a slice aliasing the closure's local v and forces v onto the heap
	// on every row. PutUint64 takes v by value, so its address is never taken.
	// (little-endian layout matches types.EncodeUint64 on MO's supported platforms.)
	var buf [8]byte
	uint64ToBytes := func(v uint64) []byte {
		binary.LittleEndian.PutUint64(buf[:], v)
		// remove leading zero bytes
		l := len(buf)
		for l > 1 && buf[l-1] == byte(0) {
			l -= 1
		}
		return buf[:l]
	}

	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i := 0; i < length; i++ {
			v, null := from.GetValue(uint64(i))
			b := uint64ToBytes(v)
			if err := explicitCastToBinary(toType, b, null, to); err != nil {
				return err
			}
		}
		return nil
	}

	for i := 0; i < length; i++ {
		v, null := from.GetValue(uint64(i))
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		b := uint64ToBytes(v)
		if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
			if len(b) > int(toType.Width) {
				return moerr.NewDataTruncatedNoCtx("Bit", "truncated for binary/varbinary")
			}
		}

		slices.Reverse(b)
		b = truncateCastBytesResult(b, toType, strictStringWidth...)
		if toType.Oid == types.T_binary {
			for len(b) < int(toType.Width) {
				b = append(b, byte(0))
			}
		}
		if len(b) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
			return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
				"%v is larger than Dest length %v", v, toType.Width), assignmentCast(strictStringWidth))
		}
		if err := to.AppendBytes(b, false); err != nil {
			return err
		}
	}
	return nil
}

func canCopyDecimalCast(source, target types.Type) bool {
	return source.Scale == target.Scale &&
		(target.Width <= 0 || (source.Width > 0 && source.Width <= target.Width))
}

func castNarrowDecimal(
	from *vector.Vector, target types.Type, result vector.FunctionResultWrapper,
	length int, selectList *FunctionSelectList, digits, delta int32,
) error {
	limit, err := (types.Decimal256{B0_63: 1}).Scale(max(digits, 0))
	if err != nil {
		return err
	}
	lower := limit.Minus()
	var coefficient func(uint64) (types.Decimal256, bool)
	switch from.GetType().Oid {
	case types.T_decimal64:
		input := vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from)
		coefficient = func(i uint64) (types.Decimal256, bool) {
			v, null := input.GetValue(i)
			return types.Decimal256FromInt64(int64(v)), null
		}
	case types.T_decimal128:
		input := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from)
		coefficient = func(i uint64) (types.Decimal256, bool) {
			v, null := input.GetValue(i)
			return types.Decimal256FromDecimal128(v), null
		}
	case types.T_decimal256:
		coefficient = vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from).GetValue
	}

	appendValue := decimalCoefficientAppender(target, result)
	for i := uint64(0); i < uint64(length); i++ {
		value, null := coefficient(i)
		null = null || functionRowSkipped(selectList, i)
		if !null {
			if !lower.Less(value) || !value.Less(limit) {
				return moerr.NewInvalidInputNoCtxf("value beyond the range, can't be converted to DECIMAL(%d,%d)", target.Width, target.Scale)
			}
			if delta != 0 {
				value, err = value.Scale(delta)
				if err != nil {
					return err
				}
			}
		}
		if err := appendValue(value, null); err != nil {
			return err
		}
	}
	return nil
}

func decimalCoefficientAppender(target types.Type, result vector.FunctionResultWrapper) func(types.Decimal256, bool) error {
	switch target.Oid {
	case types.T_decimal64:
		to := vector.MustFunctionResult[types.Decimal64](result)
		return func(v types.Decimal256, null bool) error { return to.Append(types.Decimal64(v.B0_63), null) }
	case types.T_decimal128:
		to := vector.MustFunctionResult[types.Decimal128](result)
		return func(v types.Decimal256, null bool) error {
			return to.Append(types.Decimal128{B0_63: v.B0_63, B64_127: v.B64_127}, null)
		}
	default:
		return vector.MustFunctionResult[types.Decimal256](result).Append
	}
}

// An integer fits DECIMAL(p,s) when its magnitude is below 10^(p-s).
// Check before scaling: a product that crosses the carrier's sign bit
// can no longer be validated by inspecting the scaled value.
func integerDecimalLimit(width, scale int32) uint64 {
	// A nonpositive width denotes a synthesized cast with no declared
	// precision, e.g. the binder's uint64 -> decimal128 promotion.
	if width <= 0 {
		return 0
	}
	digits := int64(width) - int64(scale)
	if digits >= int64(len(types.Pow10)) {
		// Every integer source, including BIT(64), fits in 20 digits.
		return 0
	}
	return types.Pow10[max(digits, 0)]
}

func exceedsIntegerDecimalLimit[T constraints.Integer](v T, limit uint64) bool {
	if limit == 0 {
		return false
	}
	magnitude := uint64(v)
	if v < 0 {
		// Unsigned negation also works for math.MinInt64.
		magnitude = -magnitude
	}
	return magnitude >= limit
}

func integerToDecimal64[T constraints.Integer](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Decimal64], length int) error {
	totype := to.GetType()
	width := min(totype.Width, 18)
	limit := integerDecimalLimit(width, totype.Scale)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		// An unsigned source must fit the signed carrier even when the
		// cast has no declared precision.
		if exceedsIntegerDecimalLimit(v, limit) || (v >= 0 && uint64(v) > math.MaxInt64) {
			return moerr.NewInvalidInputNoCtxf("%v beyond the range, can't be converted to Decimal64(%d,%d).", v, width, totype.Scale)
		}
		result, err := types.Decimal64(uint64(v)).Scale(totype.Scale)
		if err != nil {
			return err
		}
		if err := to.Append(result, false); err != nil {
			return err
		}
	}
	return nil
}

func integerToDecimal128[T constraints.Integer](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Decimal128], length int) error {
	totype := to.GetType()
	width := min(totype.Width, 38)
	limit := integerDecimalLimit(width, totype.Scale)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(types.Decimal128{}, true); err != nil {
				return err
			}
			continue
		}
		if exceedsIntegerDecimalLimit(v, limit) {
			return moerr.NewInvalidInputNoCtxf("%v beyond the range, can't be converted to Decimal128(%d,%d).", v, width, totype.Scale)
		}
		result := types.Decimal128{B0_63: uint64(v)}
		if v < 0 {
			result.B64_127 = math.MaxUint64
		}
		result, err := result.Scale(totype.Scale)
		if err != nil {
			return err
		}
		if err := to.Append(result, false); err != nil {
			return err
		}
	}
	return nil
}

func integerToDecimal256[T constraints.Integer](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Decimal256], length int) error {
	totype := to.GetType()
	width := min(totype.Width, 76)
	limit := integerDecimalLimit(width, totype.Scale)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(types.Decimal256{}, true); err != nil {
				return err
			}
			continue
		}
		if exceedsIntegerDecimalLimit(v, limit) {
			return moerr.NewInvalidInputNoCtxf("%v beyond the range, can't be converted to Decimal256(%d,%d).", v, width, totype.Scale)
		}
		d128 := types.Decimal128{B0_63: uint64(v)}
		if v < 0 {
			d128.B64_127 = math.MaxUint64
		}
		result, err := types.Decimal256FromDecimal128(d128).Scale(totype.Scale)
		if err != nil {
			return err
		}
		if err := to.Append(result, false); err != nil {
			return err
		}
	}
	return nil
}

func decimal64ToDecimal256(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Decimal256], length int) error {
	var dft types.Decimal256
	fromType := from.GetType()
	toType := to.GetType()
	for i := uint64(0); i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		d128 := types.Decimal128{B0_63: uint64(v), B64_127: 0}
		if v.Sign() {
			d128.B64_127 = ^d128.B64_127
		}
		result, err := types.Decimal256FromDecimal128(d128).Scale(toType.Scale - fromType.Scale)
		if err != nil {
			return err
		}
		if err = to.Append(result, false); err != nil {
			return err
		}
	}
	return nil
}
func floatToDecimal64[T constraints.Float](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	toType := to.GetType()

	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result64, err := types.Decimal64FromFloat64(float64(v), toType.Width, toType.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result64, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func floatToDecimal128[T constraints.Float](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	toType := to.GetType()

	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result128, err := types.Decimal128FromFloat64(float64(v), toType.Width, toType.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result128, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func floatToDecimal256[T constraints.Float](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Decimal256], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal256
	toType := to.GetType()

	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result256, err := types.Decimal256FromFloat64(float64(v), toType.Width, toType.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result256, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func signedToStr[T constraints.Integer](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(strconv.FormatInt(int64(v), 10))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}

	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(strconv.FormatInt(int64(v), 10))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Signed", " truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v, toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func unsignedToStr[T constraints.Unsigned](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(strconv.FormatUint(uint64(v), 10))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(strconv.FormatUint(uint64(v), 10))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Unsigned", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v, toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func floatToStr[T constraints.Float](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	bitSize := int(unsafe.Sizeof(T(0)) * 8)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := floatToBytes(float64(v), bitSize)
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			// float to string, [-14,15] convert to exponent.
			result := floatToBytes(float64(v), bitSize)
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Float", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v, toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func integerToTimestamp[T constraints.Integer](
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Timestamp], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Timestamp
	// XXX what is the 32536771199
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null || v < 0 || uint64(v) > 32536771199 {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result := types.UnixToTimestamp(int64(v))
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func integerToTime[T constraints.Integer](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Time], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Time
	toType := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		vI64 := int64(v)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			if vI64 < types.MinInputIntTime || vI64 > types.MaxInputIntTime {
				return moerr.NewOutOfRangef(ctx, "time", "value %d", v)
			}
			result, err := types.ParseInt64ToTime(vI64, toType.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func integerToEnum[T constraints.Integer](
	ctx context.Context,
	from vector.FunctionParameterWrapper[T],
	to *vector.FunctionResult[types.Enum], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Enum
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		vI64 := int64(v)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			if vI64 < 1 || vI64 > types.MaxEnumLen {
				return moerr.NewOutOfRangef(ctx, "enum", "value %d", v)
			}
			result, err := types.ParseIntToEnum(vI64)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func dateToSigned[T int32 | int64](
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[T], length int, selectList *FunctionSelectList) error {
	var i uint64
	for i = 0; i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			val := packedDateInt64(v)
			if err := to.Append(T(val), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func dateToDecimal64(
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	totype := to.GetType()
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDecimal64(strconv.FormatInt(packedDateInt64(v), 10), totype.Width, totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func dateToDecimal128(
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	totype := to.GetType()
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDecimal128(strconv.FormatInt(packedDateInt64(v), 10), totype.Width, totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func packedDateInt64(v types.Date) int64 {
	if v == types.ZeroDate {
		return 0
	}
	return int64(v.Year())*10000 + int64(v.Month())*100 + int64(v.Day())
}

func packedDatetimeInt64(v types.Datetime) int64 {
	if v == types.ZeroDatetime {
		return 0
	}
	return int64(v.Year())*10000000000 +
		int64(v.Month())*100000000 +
		int64(v.Day())*1000000 +
		int64(v.Hour())*10000 +
		int64(v.Minute())*100 +
		int64(v.Sec())
}

func packedDatetimeDecimalString(v types.Datetime) string {
	return fmt.Sprintf("%d.%06d", packedDatetimeInt64(v), v.MicroSec())
}

func packedDatetimeDecimal64(v types.Datetime, toType types.Type) (types.Decimal64, error) {
	return types.ParseDecimal64(packedDatetimeDecimalString(v), toType.Width, toType.Scale)
}

func packedDatetimeDecimal128(v types.Datetime, toType types.Type) (types.Decimal128, error) {
	if v >= types.ZeroDatetime && toType.Width > 0 && toType.Width <= 38 && toType.Scale >= 0 && toType.Scale <= 38 {
		// The packed calendar value has at most 15 digits (Year returns uint16)
		// and the fractional part has six, so this coefficient fits Decimal128.
		// Unlike Decimal64's parser, Parse128 does not round these input digits.
		// Scaling this exact coefficient therefore preserves its rounding.
		coefficient, _ := (types.Decimal128{B0_63: uint64(packedDatetimeInt64(v))}).Mul128(
			types.Decimal128{B0_63: types.MicroSecsPerSec})
		coefficient, _ = coefficient.Add64(types.Decimal64(v.MicroSec()))
		result, err := coefficient.Scale(toType.Scale - 6)
		limit, _ := (types.Decimal128{B0_63: 1}).Scale(toType.Width)
		if err == nil && result.Less(limit) {
			return result, nil
		}
	}
	// Preserve the parser's exact error, including the original value and
	// width/scale handling, for overflow or unsupported internal inputs.
	return types.ParseDecimal128(packedDatetimeDecimalString(v), toType.Width, toType.Scale)
}

func dateToTime(
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.Time], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToTime(), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToTime(
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Time], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToTime(totype.Scale), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func dateToTimestamp(
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.Timestamp], length int,
	zone *time.Location) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToTimestamp(zone), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToInt32(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[int32], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			val := packedDatetimeInt64(v)
			if val < math.MinInt32 || val > math.MaxInt32 {
				return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", val)
			}
			if err := to.Append(int32(val), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToInt64(
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[int64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			val := packedDatetimeInt64(v)
			if err := to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToDecimal64(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := packedDatetimeDecimal64(v, to.GetType())
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToDecimal128(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := packedDatetimeDecimal128(v, to.GetType())
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToTimestamp(
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Timestamp], length int,
	zone *time.Location,
	targetScale int32) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result := v.ToTimestamp(zone)
			// Truncate to target scale if needed
			if targetScale < 6 {
				result = result.TruncateToScale(targetScale)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func dateToDatetime(
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.Datetime], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToDatetime(), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToTimestamp(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.Timestamp], length int,
	targetScale int32) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result := v
			// Truncate to target scale if needed
			if targetScale < 6 {
				result = result.TruncateToScale(targetScale)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToTime(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[types.Time], length int,
	targetScale int32) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result := v
			// Truncate to target scale if needed
			if targetScale < 6 {
				result = result.TruncateToScale(targetScale)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToDatetime(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Datetime], length int,
	targetScale int32) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result := v
			// Truncate to target scale if needed
			if targetScale < 6 {
				result = result.TruncateToScale(targetScale)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToDatetime(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.Datetime], length int,
	zone *time.Location) error {
	var i uint64
	l := uint64(length)
	targetScale := to.GetType().Scale
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result := v.ToDatetime(zone)
			// Truncate to target scale if needed
			if targetScale < 6 {
				result = result.TruncateToScale(targetScale)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToDatetime(
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[types.Datetime], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToDatetime(totype.Scale), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToDate(
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Date], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToDate(), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToInt32(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[int32], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	for i = 0; i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			val := packedDatetimeInt64(v.ToDatetime(zone))
			if val < math.MinInt32 || val > math.MaxInt32 {
				return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", val)
			}
			if err := to.Append(int32(val), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToInt64(
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[int64], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	for i = 0; i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			val := packedDatetimeInt64(v.ToDatetime(zone))
			if err := to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToDate(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.Date], length int,
	zone *time.Location) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			// XXX I'm not sure if it's a good way to convert it to datetime first.
			// but I just follow the old logic of old code.
			result := v.ToDatetime(zone)
			if err := to.Append(result.ToDate(), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToDecimal64(
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.Decimal64], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := packedDatetimeDecimal64(v.ToDatetime(zone), to.GetType())
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToDecimal128(
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.Decimal128], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := packedDatetimeDecimal128(v.ToDatetime(zone), to.GetType())
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToInteger[T constraints.Integer](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[T], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft T
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			r := v.ToInt64()
			// XXX we may need an elegant method to do overflow check.
			if err := overflowForNumericToNumeric[int64, T](ctx, []int64{r}, nil); err != nil {
				return err
			}
			if err := to.Append(T(r), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToDate(
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[types.Date], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(v.ToDate(), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func dateToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.String())
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.String())
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Date", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.String(), toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func datetimeToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.String2(fromType.Scale))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.String2(fromType.Scale))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Datetime", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.String(), toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timestampToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.Varlena], length int,
	zone *time.Location, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.String2(zone, fromType.Scale))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.String2(zone, fromType.Scale))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("TimeStamp", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.String(), toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.String2(fromType.Scale))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.String2(fromType.Scale))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Time", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.String(), toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToDecimal64(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	fromType := from.GetType()
	totype := to.GetType()
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := v.ToDecimal64(ctx, totype.Width, fromType.Scale)
			if err != nil {
				return err
			}
			result, err = result.Scale(totype.Scale - fromType.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func timeToDecimal128(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Time],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	fromType := from.GetType()
	totype := to.GetType()
	for ; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := v.ToDecimal128(ctx, totype.Width, fromType.Scale)
			if err != nil {
				return err
			}
			result, err = result.Scale(totype.Scale - fromType.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToSigned[T constraints.Signed](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[T], bitSize int, length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromTyp := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			x, err := v.Scale(-fromTyp.Scale)
			if err != nil {
				return err
			}
			xStr := x.Format(0)
			result, err := strconv.ParseInt(xStr, 10, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx,
					fmt.Sprintf("int%d", bitSize),
					"value '%v'", xStr)
			}
			err = to.Append(T(result), false)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToSigned[T constraints.Signed](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[T], bitSize int, length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromTyp := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			x, err := v.Scale(-fromTyp.Scale)
			if err != nil {
				return err
			}
			xStr := x.Format(0)
			result, err := strconv.ParseInt(xStr, 10, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx,
					fmt.Sprintf("int%d", bitSize),
					"value '%v'", xStr)
			}
			err = to.Append(T(result), false)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToUnsigned[T constraints.Unsigned](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[T], bitSize int,
	length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(fromType.Scale)
			xStr = strings.Split(xStr, ".")[0]
			result, err := strconv.ParseUint(xStr, 10, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx,
					fmt.Sprintf("uint%d", bitSize),
					"value '%v'", xStr)
			}
			err = to.Append(T(result), false)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToUnsigned[T constraints.Unsigned](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[T], bitSize int,
	length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(fromType.Scale)
			xStr = strings.Split(xStr, ".")[0]
			result, err := strconv.ParseUint(xStr, 10, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx,
					fmt.Sprintf("uint%d", bitSize),
					"value '%v'", xStr)
			}
			err = to.Append(T(result), false)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal256ToSigned[T constraints.Signed](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[T], bitSize int, length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromTyp := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			x, err := v.Scale(-fromTyp.Scale)
			if err != nil {
				return err
			}
			xStr := x.Format(0)
			result, err := strconv.ParseInt(xStr, 10, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx,
					fmt.Sprintf("int%d", bitSize),
					"value '%v'", xStr)
			}
			if err = to.Append(T(result), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal256ToUnsigned[T constraints.Unsigned](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[T], bitSize int,
	length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(fromType.Scale)
			xStr = strings.Split(xStr, ".")[0]
			result, err := strconv.ParseUint(xStr, 10, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx,
					fmt.Sprintf("uint%d", bitSize),
					"value '%v'", xStr)
			}
			if err = to.Append(T(result), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToTime(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Time], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDecimal64ToTime(v, fromtype.Scale, totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToTime(
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Time], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDecimal128ToTime(v, fromtype.Scale, totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToDatetime(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Datetime], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDatetime(v.Format(fromtype.Scale), totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToDatetime(
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Datetime], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDatetime(v.Format(fromtype.Scale), totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToTimestamp(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Timestamp], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	toType := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			ts, err := types.ParseTimestamp(zone, v.Format(fromType.Scale), toType.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(ts, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToTimestamp(
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Timestamp], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	toType := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			ts, err := types.ParseTimestamp(zone, v.Format(fromType.Scale), toType.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(ts, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToFloat[T constraints.Float](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[T], length int, bitSize int) error {
	// IF float32, then bitSize should be 32. IF float64, then 64
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(fromType.Scale)
			result, err := strconv.ParseFloat(xStr, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx, "float32", "value '%v'", xStr)
			}
			if bitSize == 32 {
				result, _ = strconv.ParseFloat(xStr, 64)
			}
			if to.GetType().Scale < 0 || to.GetType().Width == 0 {
				if err = to.Append(T(result), false); err != nil {
					return err
				}
			} else {
				v2, err := floatNumToFixFloat(ctx, result, to, xStr)
				if err != nil {
					return err
				}
				if err = to.Append(T(v2), false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func decimal128ToFloat[T constraints.Float](
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[T], length int, bitSize int) error {
	// IF float32, then bitSize should be 32. IF float64, then 64
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(fromType.Scale)
			result, err := strconv.ParseFloat(xStr, bitSize)
			if err != nil {
				return moerr.NewOutOfRangef(ctx, "float32", "value '%v'", xStr)
			}
			if bitSize == 32 {
				result, _ = strconv.ParseFloat(xStr, 64)
			}
			if to.GetType().Scale < 0 || to.GetType().Width == 0 {
				if err = to.Append(T(result), false); err != nil {
					return err
				}
			} else {
				v2, err := floatNumToFixFloat(ctx, result, to, xStr)
				if err != nil {
					return err
				}
				if err = to.Append(T(v2), false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func decimal64ToDecimal64(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			if totype.Width < fromtype.Width {
				dec := v.Format(fromtype.Scale)
				result, err := types.ParseDecimal64(dec, totype.Width, totype.Scale)
				if err != nil {
					return err
				}
				if err = to.Append(result, false); err != nil {
					return err
				}
			} else {
				result, err := v.Scale(totype.Scale - fromtype.Scale)
				if err != nil {
					return err
				}
				if err = to.Append(result, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func decimal64ToDecimal128Array(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	fromtype := from.GetType()
	totype := to.GetType()

	if !from.WithAnyNullValue() {
		v := vector.MustFixedColWithTypeCheck[types.Decimal64](from.GetSourceVector())
		if from.GetSourceVector().IsConst() {
			fromdec := types.Decimal128{B0_63: uint64(v[0])}
			if v[0].Sign() {
				fromdec.B64_127 = ^fromdec.B64_127
			}

			result := fromdec
			var err error
			if totype.Width < fromtype.Width {
				result, err = types.ParseDecimal128(
					fromdec.Format(fromtype.Scale),
					totype.Width,
					totype.Scale,
				)
			} else if totype.Scale != fromtype.Scale {
				result, err = fromdec.Scale(totype.Scale - fromtype.Scale)
			}
			if err != nil {
				return err
			}

			dst := vector.MustFixedColNoTypeCheck[types.Decimal128](to.GetResultVector())
			for i := 0; i < length; i++ {
				dst[i] = result
			}
			return nil
		}

		if totype.Width < fromtype.Width {
			for i := 0; i < length; i++ {
				fromdec := types.Decimal128{B0_63: uint64(v[i]), B64_127: 0}
				if v[i].Sign() {
					fromdec.B64_127 = ^fromdec.B64_127
				}
				dec := fromdec.Format(fromtype.Scale)
				result, err := types.ParseDecimal128(dec, totype.Width, totype.Scale)
				if err != nil {
					return err
				}
				if err = to.Append(result, false); err != nil {
					return err
				}
			}
		} else {
			if totype.Scale == fromtype.Scale {
				// Fast path: direct slice write with branchless sign extension.
				// BCE hints + int index eliminate bounds checks in the inner loop.
				dst := vector.MustFixedColNoTypeCheck[types.Decimal128](to.GetResultVector())
				_ = v[length-1]
				_ = dst[length-1]
				for i := 0; i < length; i++ {
					s := int64(v[i]) >> 63
					dst[i] = types.Decimal128{
						B0_63:   uint64(v[i]),
						B64_127: uint64(s),
					}
				}
			} else {
				for i := 0; i < length; i++ {
					fromdec := types.Decimal128{B0_63: uint64(v[i]), B64_127: 0}
					if v[i].Sign() {
						fromdec.B64_127 = ^fromdec.B64_127
					}
					result, err := fromdec.Scale(totype.Scale - fromtype.Scale)
					if err != nil {
						return err
					}
					if err = to.Append(result, false); err != nil {
						return err
					}
				}
			}
		}
	} else {
		// with any null value
		if totype.Width >= fromtype.Width && totype.Scale == fromtype.Scale {
			// Fast path: direct slice write with branchless sign extension.
			// Copy null bitmap from source, then convert non-null values.
			srcVec := from.GetSourceVector()
			if srcVec.IsConstNull() {
				rsVec := to.GetResultVector()
				rsVec.GetNulls().AddRange(0, uint64(length))
				return nil
			}
			rsVec := to.GetResultVector()
			rsVec.GetNulls().Or(srcVec.GetNulls())
			dst := vector.MustFixedColNoTypeCheck[types.Decimal128](rsVec)
			v := vector.MustFixedColWithTypeCheck[types.Decimal64](srcVec)
			_ = v[length-1]
			_ = dst[length-1]
			for i := 0; i < length; i++ {
				s := int64(v[i]) >> 63
				dst[i] = types.Decimal128{
					B0_63:   uint64(v[i]),
					B64_127: uint64(s),
				}
			}
		} else {
			var dft types.Decimal128
			for i := 0; i < length; i++ {
				v, null := from.GetValue(uint64(i))
				if null {
					if err := to.Append(dft, true); err != nil {
						return err
					}
				} else {
					fromdec := types.Decimal128{B0_63: uint64(v), B64_127: 0}
					if v.Sign() {
						fromdec.B64_127 = ^fromdec.B64_127
					}
					if totype.Width < fromtype.Width {
						dec := fromdec.Format(fromtype.Scale)
						result, err := types.ParseDecimal128(dec, totype.Width, totype.Scale)
						if err != nil {
							return err
						}
						if err = to.Append(result, false); err != nil {
							return err
						}
					} else {
						if totype.Scale == fromtype.Scale {
							to.AppendMustValue(fromdec)
						} else {
							result, err := fromdec.Scale(totype.Scale - fromtype.Scale)
							if err != nil {
								return err
							}
							if err = to.Append(result, false); err != nil {
								return err
							}
						}
					}
				}
			}
		}
	}
	return nil
}

func decimal64ToDecimal256Array(
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Decimal256], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	fromtype := from.GetType()
	totype := to.GetType()
	var dft types.Decimal256
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		fromdec := types.Decimal128{B0_63: uint64(v)}
		if v.Sign() {
			fromdec.B64_127 = ^fromdec.B64_127
		}
		result := types.Decimal256FromDecimal128(fromdec)
		if totype.Width < fromtype.Width {
			dec := result.Format(fromtype.Scale)
			parsed, err := types.ParseDecimal256(dec, totype.Width, totype.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(parsed, false); err != nil {
				return err
			}
		} else {
			scaled, err := result.Scale(totype.Scale - fromtype.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(scaled, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// the scale of decimal128 is guaranteed to be less than 18
// this cast function is too slow, and therefore only temporary, rewrite needed
func decimal128ToDecimal64(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			dec := v.Format(fromtype.Scale)
			result, err := types.ParseDecimal64(dec, totype.Width, totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToDecimal128(
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			if totype.Width < fromtype.Width {
				dec := v.Format(fromtype.Scale)
				result, err := types.ParseDecimal128(dec, totype.Width, totype.Scale)
				if err != nil {
					return err
				}
				if err = to.Append(result, false); err != nil {
					return err
				}
			} else {
				result, err := v.Scale(totype.Scale - fromtype.Scale)
				if err != nil {
					return err
				}
				if err = to.Append(result, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func decimal128ToDecimal256(
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Decimal256], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal256
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		result := types.Decimal256FromDecimal128(v)
		if totype.Width < fromtype.Width {
			dec := result.Format(fromtype.Scale)
			parsed, err := types.ParseDecimal256(dec, totype.Width, totype.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(parsed, false); err != nil {
				return err
			}
		} else {
			scaled, err := result.Scale(totype.Scale - fromtype.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(scaled, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal256ToDecimal64(
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal64
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		dec := v.Format(fromtype.Scale)
		result, err := types.ParseDecimal64(dec, totype.Width, totype.Scale)
		if err != nil {
			return err
		}
		if err := to.Append(result, false); err != nil {
			return err
		}
	}
	return nil
}

func decimal256ToDecimal128(
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal128
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		dec := v.Format(fromtype.Scale)
		result, err := types.ParseDecimal128(dec, totype.Width, totype.Scale)
		if err != nil {
			return err
		}
		if err := to.Append(result, false); err != nil {
			return err
		}
	}
	return nil
}

// exactDecimal256To128 is used for aggregate finalization, where the result
// has the original DECIMAL128 physical range and scale. Public CAST retains
// its separate declared-precision and SQL-mode behavior.
func exactDecimal256To128(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process,
	length int, selectList *FunctionSelectList,
) error {
	if len(parameters) != 2 || parameters[0].GetType().Oid != types.T_decimal256 ||
		parameters[1].GetType().Oid != types.T_decimal128 ||
		parameters[0].GetType().Scale != parameters[1].GetType().Scale {
		return moerr.NewInternalErrorNoCtx("invalid exact decimal aggregate cast")
	}
	from := vector.GenerateFunctionFixedTypeParameter[types.Decimal256](parameters[0])
	to := vector.MustFunctionResult[types.Decimal128](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null || functionRowSkipped(selectList, i) {
			if err := to.Append(types.Decimal128{}, true); err != nil {
				return err
			}
			continue
		}
		extension := uint64(0)
		if v.B64_127>>63 != 0 {
			extension = ^extension
		}
		if v.B128_191 != extension || v.B192_255 != extension {
			return moerr.NewInvalidInputNoCtx("Decimal128 sum overflow")
		}
		if err := to.Append(types.Decimal128{B0_63: v.B0_63, B64_127: v.B64_127}, false); err != nil {
			return err
		}
	}
	return nil
}

func decimal256ToDecimal256(
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[types.Decimal256], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	var dft types.Decimal256
	fromtype := from.GetType()
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		if totype.Width < fromtype.Width {
			dec := v.Format(fromtype.Scale)
			result, err := types.ParseDecimal256(dec, totype.Width, totype.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		} else {
			result, err := v.Scale(totype.Scale - fromtype.Scale)
			if err != nil {
				return err
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.Format(fromType.Scale))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.Format(fromType.Scale))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Decimal64", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.Format(fromType.Scale), toType.Width),
					assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.Format(fromType.Scale))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.Format(fromType.Scale))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Decimal128", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.Format(fromType.Scale), toType.Width),
					assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal256ToFloat[T constraints.Float](
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[T], length int) error {
	var i uint64
	l := uint64(length)
	var dft T
	fromType := from.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else if err := to.Append(T(types.Decimal256ToFloat64(v, fromType.Scale)), false); err != nil {
			return err
		}
	}
	return nil
}

func decimal256ToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	l := uint64(length)
	fromType := from.GetType()
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.Format(fromType.Scale))
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.Format(fromType.Scale))
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Decimal256", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.Format(fromType.Scale), toType.Width),
					assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal64ToBitWithIgnore(
	ctx context.Context, proc *process.Process,
	from vector.FunctionParameterWrapper[types.Decimal64],
	to *vector.FunctionResult[uint64], bitSize int, length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, null := from.GetValue(uint64(i))
		if null {
			if err := to.Append(uint64(0), true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(from.GetType().Scale)
			xStr = strings.Split(xStr, ".")[0]
			result, err := decimalStringToBit(ctx, proc, xStr, bitSize)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal128ToBitWithIgnore(
	ctx context.Context, proc *process.Process,
	from vector.FunctionParameterWrapper[types.Decimal128],
	to *vector.FunctionResult[uint64], bitSize int, length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, null := from.GetValue(uint64(i))
		if null {
			if err := to.Append(uint64(0), true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(from.GetType().Scale)
			xStr = strings.Split(xStr, ".")[0]
			result, err := decimalStringToBit(ctx, proc, xStr, bitSize)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimal256ToBit(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[uint64], bitSize int, length int, selectList *FunctionSelectList) error {
	return decimal256ToBitWithIgnore(ctx, nil, from, to, bitSize, length, selectList)
}

func decimal256ToBitWithIgnore(
	ctx context.Context, proc *process.Process,
	from vector.FunctionParameterWrapper[types.Decimal256],
	to *vector.FunctionResult[uint64], bitSize int, length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, null := from.GetValue(uint64(i))
		if null {
			if err := to.Append(uint64(0), true); err != nil {
				return err
			}
		} else {
			xStr := v.Format(from.GetType().Scale)
			xStr = strings.Split(xStr, ".")[0]
			result, err := decimalStringToBit(ctx, proc, xStr, bitSize)
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimalStringToBit(ctx context.Context, proc *process.Process, value string, bitSize int) (uint64, error) {
	result, err := strconv.ParseUint(value, 10, bitSize)
	if err == nil {
		return result, nil
	}
	if statementIgnore(proc) {
		if strings.HasPrefix(strings.TrimSpace(value), "-") {
			return 0, nil
		}
		return maxBitValue(bitSize), nil
	}
	return 0, moerr.NewOutOfRangef(ctx, fmt.Sprintf("bit(%d)", bitSize), "value '%v'", value)
}

func strToSigned[T constraints.Signed](
	proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[T], bitSize int,
	length int, selectList *FunctionSelectList, mode castMode) error {
	ctx := proc.Ctx
	explicit := mode.explicit()
	diagnostics := integerCastDiagnostics{proc: proc, enabled: mode == castModeDiagnosticExplicit}
	var i uint64
	var l = uint64(length)
	isBinary := from.GetSourceVector().GetIsBin()

	var result T
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null || (diagnostics.enabled && functionRowSkipped(selectList, i)) {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if isBinary {
				r, err := parseBinarySignedInt64(v)
				if err != nil {
					if errors.Is(err, strconv.ErrRange) {
						return moerr.NewOutOfRange(ctx, "int", "")
					}
					return moerr.NewInvalidArg(ctx, "cast to int", v)
				}
				result = T(r)
			} else {
				s := strings.TrimSpace(convertByteSliceToString(v))
				var r int64
				var err error
				if explicit {
					r, err = parseSignedExplicitCastString(s, bitSize, &diagnostics)
				} else {
					text := s
					if mode == castModeStrictStringWidth {
						text, err = strictIntegerAssignmentText(s, from.GetSourceVector().GetPrepareParamKind())
					}
					if err == nil {
						r, err = parseSignedCastString(text, bitSize)
					}
				}
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrTruncatedWrongValue) {
						return err
					}
					// XXX I'm not sure if we should return the int8 / int16 / int64 info. or
					// just return the int. the old code just return the int. too much bvt result needs to update.
					if strings.Contains(err.Error(), "value out of range") {
						return moerr.NewOutOfRangef(ctx, fmt.Sprintf("int%d", bitSize), "value '%s'", s)
					}
					return moerr.NewInvalidArg(ctx, "cast to int", s)
				}
				result = T(r)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// ParseImplicitSignedInt64 parses a string or binary literal into int64 using
// the same implicit cast rules as strToSigned(..., 64).
func ParseImplicitSignedInt64(v []byte, isBin bool) (int64, error) {
	if isBin {
		return parseBinarySignedInt64(v)
	}
	return parseSignedCastString(strings.TrimSpace(string(v)), 64)
}

func parseBinarySignedInt64(v []byte) (int64, error) {
	if len(v) == 0 {
		return 0, strconv.ErrSyntax
	}
	if len(v) > 8 {
		return 0, strconv.ErrRange
	}
	var num uint64
	for _, b := range v {
		num = (num << 8) | uint64(b)
		if num > math.MaxInt64 {
			return 0, strconv.ErrRange
		}
	}
	return int64(num), nil
}

func splitCastNumericSign(s string) (trimmed string, body string, negative bool, hasSign bool) {
	trimmed = strings.TrimSpace(s)
	if trimmed == "" {
		return trimmed, trimmed, false, false
	}
	switch trimmed[0] {
	case '+':
		return trimmed, trimmed[1:], false, true
	case '-':
		return trimmed, trimmed[1:], true, true
	default:
		return trimmed, trimmed, false, false
	}
}

type castNumericToken struct {
	digits   string
	base     int
	negative bool
}

type SQLCompatibilityMode uint8

const (
	SQLCompatibilityMySQL SQLCompatibilityMode = iota
	SQLCompatibilityMatrixOne
)

func CompatibilityModeFromProcess(proc *process.Process) SQLCompatibilityMode {
	if proc != nil && proc.GetSessionInfo().MatrixOneNativeMode {
		return SQLCompatibilityMatrixOne
	}
	return SQLCompatibilityMySQL
}

func parseCastNumericToken(s string) (castNumericToken, error) {
	trimmed, body, negative, _ := splitCastNumericSign(s)
	if body == "" {
		return castNumericToken{}, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", trimmed)
	}
	if body[0] == '+' || body[0] == '-' {
		return castNumericToken{}, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", trimmed)
	}
	if strings.IndexFunc(body, unicode.IsSpace) >= 0 {
		return castNumericToken{}, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", trimmed)
	}

	token := castNumericToken{
		digits:   body,
		base:     10,
		negative: negative,
	}
	if len(body) >= 2 && body[0] == '0' {
		switch body[1] {
		case 'b', 'B':
			token.base = 2
			token.digits = body[2:]
		case 'o', 'O':
			token.base = 8
			token.digits = body[2:]
		case 'x', 'X':
			token.base = 16
			token.digits = body[2:]
		}
		if token.digits == "" {
			return castNumericToken{}, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", trimmed)
		}
	}
	return token, nil
}

func prefixedDigitsToDecimalString(digits string, base int) (string, error) {
	if base == 10 {
		return digits, nil
	}
	var value big.Int
	if _, ok := value.SetString(digits, base); !ok {
		return "", moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", digits)
	}
	return value.String(), nil
}

func parseFloatCastString(s string) (float64, error) {
	return parseFloatCastStringWithBitSize(s, 64)
}

func parseFloatCastStringWithBitSize(s string, bitSize int) (float64, error) {
	return parseStringToFloatWithBitSize(s, bitSize, SQLCompatibilityMatrixOne)
}

func parseStringToFloat(s string, mode SQLCompatibilityMode) (float64, error) {
	return parseStringToFloatWithBitSize(s, 64, mode)
}

func parseStringToFloatWithBitSize(s string, bitSize int, mode SQLCompatibilityMode) (float64, error) {
	if isExtensionFloatCandidate(s) || mode == SQLCompatibilityMatrixOne {
		return parseStrictFloatStringWithBitSize(s, bitSize)
	}

	prefix, negative, ok := scanDecimalFloatPrefix(s)
	if !ok {
		return 0, nil
	}

	value, err := strconv.ParseFloat(prefix, bitSize)
	if err == nil {
		return value, nil
	}
	if !errors.Is(err, strconv.ErrRange) {
		return 0, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", s)
	}
	if math.IsInf(value, 0) {
		if bitSize == 32 {
			return math.Copysign(float64(math.MaxFloat32), value), nil
		}
		return math.Copysign(math.MaxFloat64, value), nil
	}
	if negative {
		return math.Copysign(0, -1), nil
	}
	return 0, nil
}

func parseBytesToFloat(value []byte, isBinary bool, bitSize int, mode SQLCompatibilityMode) (float64, error) {
	if !isBinary {
		return parseStringToFloatWithBitSize(convertByteSliceToString(value), bitSize, mode)
	}

	encoded := hex.EncodeToString(value)
	raw, err := strconv.ParseUint(encoded, 16, 64)
	if err != nil {
		return 0, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", string(value))
	}
	return float64(raw), nil
}

func parseStrictFloatStringWithBitSize(s string, bitSize int) (float64, error) {
	trimmed := strings.TrimSpace(s)
	token, err := parseCastNumericToken(trimmed)
	if err != nil {
		return 0, err
	}
	parseStr, err := prefixedDigitsToDecimalString(token.digits, token.base)
	if err != nil {
		return 0, err
	}
	value, err := strconv.ParseFloat(parseStr, bitSize)
	if err != nil {
		return 0, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", trimmed)
	}
	if token.negative {
		value = -value
	}
	return value, nil
}

func isExtensionFloatCandidate(s string) bool {
	_, body, _, _ := splitCastNumericSign(s)
	if body == "" {
		return false
	}
	if len(body) >= 2 && body[0] == '0' {
		switch body[1] {
		case 'b', 'B', 'o', 'O', 'x', 'X':
			return true
		}
	}
	if len(body) >= 3 && strings.EqualFold(body[:3], "nan") {
		return true
	}
	if len(body) >= 3 && strings.EqualFold(body[:3], "inf") {
		return true
	}
	return false
}

func scanDecimalFloatPrefix(s string) (prefix string, negative bool, ok bool) {
	i := skipASCIISpace(s, 0)
	if i >= len(s) {
		return "", false, false
	}

	prefixStart := i
	if s[i] == '+' || s[i] == '-' {
		negative = s[i] == '-'
		i++
	}
	mantissaDigits := 0
	for i < len(s) && isASCIIDigit(s[i]) {
		i++
		mantissaDigits++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && isASCIIDigit(s[i]) {
			i++
			mantissaDigits++
		}
	}
	if mantissaDigits == 0 {
		return "", negative, false
	}

	prefixEnd := i
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		expStart := i
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expDigitsStart := i
		for i < len(s) && isASCIIDigit(s[i]) {
			i++
		}
		if i > expDigitsStart {
			prefixEnd = i
		} else {
			prefixEnd = expStart
		}
	}

	return s[prefixStart:prefixEnd], negative, true
}

// decimalPrefixParts returns the unsigned decimal digits and the power
// of ten multiplying them. Missing numeric prefixes compare as zero.
func decimalPrefixParts(input string, exponentLimit int64) (string, int64, bool) {
	prefix, negative, ok := scanDecimalFloatPrefix(input)
	if !ok {
		return "", 0, false
	}
	mantissa := prefix
	var exponent int64
	if i := strings.IndexAny(prefix, "eE"); i >= 0 {
		mantissa = prefix[:i]
		exp, err := strconv.ParseInt(prefix[i+1:], 10, 32)
		if err != nil {
			if strings.HasPrefix(prefix[i+1:], "-") {
				exp = -exponentLimit
			} else {
				exp = exponentLimit
			}
		}
		exponent = max(-exponentLimit, min(exponentLimit, exp))
	}
	mantissa = strings.TrimPrefix(strings.TrimPrefix(mantissa, "+"), "-")
	fractional := int64(0)
	if point := strings.IndexByte(mantissa, '.'); point >= 0 {
		fractional = int64(len(mantissa) - point - 1)
		mantissa = mantissa[:point] + mantissa[point+1:]
	}
	mantissa = strings.TrimLeft(mantissa, "0")
	return mantissa, exponent - fractional, negative
}

func skipASCIISpace(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\n', '\v', '\f', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func parseSignedCastString(s string, bitSize int) (int64, error) {
	token, err := parseCastNumericToken(s)
	if err != nil {
		return 0, err
	}
	value, err := strconv.ParseUint(token.digits, token.base, bitSize)
	if err != nil {
		return 0, err
	}
	maxAbsNegative := uint64(1) << uint(bitSize-1)
	if token.negative {
		if value > maxAbsNegative {
			return 0, strconv.ErrRange
		}
		if value == maxAbsNegative {
			if bitSize == 64 {
				return math.MinInt64, nil
			}
			return -int64(maxAbsNegative), nil
		}
		return -int64(value), nil
	}
	if value >= maxAbsNegative {
		return 0, strconv.ErrRange
	}
	return int64(value), nil
}

func parseUnsignedCastString(s string, bitSize int) (uint64, error) {
	token, err := parseCastNumericToken(s)
	if err != nil {
		return 0, err
	}
	val, err := strconv.ParseUint(token.digits, token.base, bitSize)
	if err != nil {
		return 0, err
	}
	if token.negative && val != 0 {
		return 0, strconv.ErrSyntax
	}
	return val, nil
}

func leadingDecimalIntegerPrefix(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	end := 0
	if s[end] == '+' || s[end] == '-' {
		end++
	}
	digitsStart := end
	for end < len(s) && isASCIIDigit(s[end]) {
		end++
	}
	if end == digitsStart {
		if end+1 < len(s) && s[end] == '.' && isASCIIDigit(s[end+1]) {
			return s[:digitsStart] + "0"
		}
		return ""
	}
	return s[:end]
}

func explicitIntegerCastInput(s string) (prefix string, truncated bool) {
	_, body, _, _ := splitCastNumericSign(s)
	if len(body) >= 2 && body[0] == '0' {
		switch body[1] {
		case 'b', 'B', 'o', 'O', 'x', 'X':
			return s, false
		}
	}
	prefix = leadingDecimalIntegerPrefix(s)
	return prefix, prefix != "" && prefix != s
}

// MayWarnOnIntegerCast keeps a potentially lossy explicit cast in the
// execution attempt that owns its diagnostics. Lossless literals can still fold.
func MayWarnOnIntegerCast(fn *plan.Function) bool {
	if !fn.GetSyntaxExplicitCast() || fn.GetFunc().GetObj() != encodeOverloadID(CAST, 1) ||
		len(fn.Args) != 2 || !types.T(fn.Args[1].Typ.Id).IsInteger() {
		return false
	}
	source := types.T(fn.Args[0].Typ.Id)
	if !source.IsMySQLString() && source != types.T_datalink {
		return false
	}
	lit := fn.Args[0].GetLit()
	if lit == nil {
		return true
	}
	if lit.Isnull || lit.IsBin {
		return false
	}
	_, truncated := explicitIntegerCastInput(strings.TrimSpace(lit.GetSval()))
	return truncated
}

// Resolve the statement policy only for the first truncated value of a
// vector. Prepared executions can change both sql_mode and warning retention.
type integerCastDiagnostics struct {
	enabled  bool
	proc     *process.Process
	warnings *process.WarningDiagnosticBatch
	resolved bool
}

func (d *integerCastDiagnostics) input(s string) (string, error) {
	prefix, truncated := explicitIntegerCastInput(s)
	// A missing prefix still follows the existing conversion error path.
	if !truncated || d == nil || !d.enabled {
		return prefix, nil
	}
	if !d.resolved {
		if d.proc.StrictDataWrite() {
			return "", moerr.NewTruncatedWrongValue(d.proc.Ctx, "INTEGER", s)
		}
		d.warnings = d.proc.GetWarningDiagnosticBatch()
		d.resolved = true
	}
	if d.warnings != nil {
		d.warnings.AddWarning(moerr.ER_TRUNCATED_WRONG_VALUE, func() string {
			return fmt.Sprintf("Truncated incorrect INTEGER value: '%.128s'", s)
		})
	}
	return prefix, nil
}

// A signed decimal with at most 18 digits always fits in int64.
// Leave prefixes, truncation diagnostics and overflow to the full parser.
func smallDecimalInt64(s string) (int64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	negative := s[0] == '-'
	if negative || s[0] == '+' {
		s = s[1:]
	}
	if len(s) == 0 || len(s) > 18 {
		return 0, false
	}
	var n int64
	for i := 0; i < len(s); i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		n = n*10 + int64(d)
	}
	if negative {
		n = -n
	}
	return n, true
}

// CanReuseSignedCast proves that repeating a successful BIGINT conversion
// cannot emit diagnostics. Apply it only to a fully evaluated immutable input.
func CanReuseSignedCast(input *vector.Vector) bool {
	if !input.GetType().Oid.IsMySQLString() || input.GetIsBin() || input.HasNull() || input.IsConst() {
		return false
	}
	for i := 0; i < input.Length(); i++ {
		if _, ok := smallDecimalInt64(strings.TrimSpace(input.UnsafeGetStringAt(i))); !ok {
			return false
		}
	}
	return true
}

func parseSignedExplicitCastString(s string, bitSize int, diagnostics *integerCastDiagnostics) (int64, error) {
	if bitSize == 64 {
		if v, ok := smallDecimalInt64(s); ok {
			return v, nil
		}
	}
	parseInput, err := diagnostics.input(s)
	if err != nil {
		return 0, err
	}
	value, err := parseSignedCastString(parseInput, bitSize)
	if err == nil || !errors.Is(err, strconv.ErrRange) {
		return value, err
	}
	token, tokenErr := parseCastNumericToken(parseInput)
	if tokenErr != nil {
		return 0, tokenErr
	}
	var magnitude big.Int
	if _, ok := magnitude.SetString(token.digits, token.base); !ok {
		return 0, strconv.ErrSyntax
	}
	if token.negative {
		if bitSize == 64 {
			return math.MinInt64, nil
		}
		return -(int64(1) << uint(bitSize-1)), nil
	}
	limit := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(bitSize)), big.NewInt(1))
	if magnitude.Cmp(limit) > 0 {
		magnitude.Set(limit)
	}
	unsigned := magnitude.Uint64()
	if bitSize == 64 {
		return int64(unsigned), nil
	}
	signBit := uint64(1) << uint(bitSize-1)
	if unsigned&signBit != 0 {
		return int64(unsigned - (uint64(1) << uint(bitSize))), nil
	}
	return int64(unsigned), nil
}

func parseUnsignedExplicitCastString(s string, bitSize int, diagnostics *integerCastDiagnostics) (uint64, error) {
	parseInput, err := diagnostics.input(s)
	if err != nil {
		return 0, err
	}
	value, err := parseUnsignedCastString(parseInput, bitSize)
	if err == nil {
		return value, nil
	}
	token, tokenErr := parseCastNumericToken(parseInput)
	if tokenErr != nil {
		return 0, tokenErr
	}
	var magnitude big.Int
	if _, ok := magnitude.SetString(token.digits, token.base); !ok {
		return 0, strconv.ErrSyntax
	}
	modulus := new(big.Int).Lsh(big.NewInt(1), uint(bitSize))
	if token.negative {
		magnitude.Neg(&magnitude)
		magnitude.Mod(&magnitude, modulus)
		return magnitude.Uint64(), nil
	}
	if magnitude.BitLen() > bitSize {
		return new(big.Int).Sub(modulus, big.NewInt(1)).Uint64(), nil
	}
	return magnitude.Uint64(), nil
}

func strToUnsigned[T constraints.Unsigned](
	proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[T], bitSize int,
	length int, selectList *FunctionSelectList, mode castMode) error {
	ctx := proc.Ctx
	explicit := mode.explicit()
	diagnostics := integerCastDiagnostics{proc: proc, enabled: mode == castModeDiagnosticExplicit}
	var i uint64
	var l = uint64(length)
	isBinary := from.GetSourceVector().GetIsBin()

	var val uint64
	var tErr error
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null || (diagnostics.enabled && functionRowSkipped(selectList, i)) {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			var res *string
			if isBinary {
				s := hex.EncodeToString(v)
				res = &s
				val, tErr = strconv.ParseUint(s, 16, 64)
			} else {
				s := strings.TrimSpace(convertByteSliceToString(v))
				res = &s
				if explicit {
					val, tErr = parseUnsignedExplicitCastString(s, bitSize, &diagnostics)
				} else {
					text := s
					tErr = nil
					if mode == castModeStrictStringWidth {
						kind := from.GetSourceVector().GetPrepareParamKind()
						text, tErr = strictIntegerAssignmentText(s, kind)
						if tErr == nil && !kind.IsString() && strings.HasPrefix(text, "-") {
							// A negative numeric parameter is a range failure;
							// an ordinary negative string retains its grammar.
							magnitude, parseErr := strconv.ParseUint(text[1:], 10, 64)
							if (parseErr == nil && magnitude != 0) || errors.Is(parseErr, strconv.ErrRange) {
								tErr = strconv.ErrRange
							}
						}
					}
					if tErr == nil {
						val, tErr = parseUnsignedCastString(text, bitSize)
					}
				}
			}
			if tErr != nil {
				if moerr.IsMoErrCode(tErr, moerr.ErrTruncatedWrongValue) {
					return tErr
				}
				if strings.Contains(tErr.Error(), "value out of range") {
					return moerr.NewOutOfRangef(ctx, fmt.Sprintf("uint%d", bitSize), "value '%s'", *res)
				}
				return moerr.NewInvalidArg(ctx, fmt.Sprintf("cast to uint%d", bitSize), *res)
			}
			if err := to.Append(T(val), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func strToFloat[T constraints.Float](
	ctx context.Context,
	mode SQLCompatibilityMode,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[T], bitSize int,
	length int, selectList *FunctionSelectList) error {
	var i uint64
	var l = uint64(length)
	isBinary := from.GetSourceVector().GetIsBin()
	if selectList != nil && selectList.IgnoreAllRow() {
		to.SetNullResult(l)
		return nil
	}

	var result T
	var tErr error
	var r2 float64
	for i = 0; i < l; i++ {
		if selectList != nil && !selectList.ShouldEvalAllRow() && selectList.Contains(i) {
			if err := to.Append(0, true); err != nil {
				return err
			}
			continue
		}
		v, null := from.GetStrValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			parseBitSize := bitSize
			if !isBinary && bitSize == 32 && to.GetType().Width > 0 && to.GetType().Scale >= 0 {
				parseBitSize = 64
			}
			r2, tErr = parseBytesToFloat(v, isBinary, parseBitSize, mode)
			if tErr != nil {
				return tErr
			}
			if to.GetType().Scale < 0 || to.GetType().Width == 0 {
				result = T(r2)
			} else {
				v2, err := floatNumToFixFloat(ctx, r2, to, convertByteSliceToString(v))
				if err != nil {
					return err
				}
				result = T(v2)
			}
			if err := to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// Binary literals are unsigned integers. Decode them before applying the SQL
// domain, so neither a large value nor a scaled value can be mistaken for a
// raw stored coefficient.
func binaryToDecimal(
	from vector.FunctionParameterWrapper[types.Varlena], result vector.FunctionResultWrapper,
	target types.Type, length int, selectList *FunctionSelectList, explicit bool,
) error {
	carrier := target.Oid.ToType().Width
	width := min(target.Width, carrier)
	one := types.Decimal256{B0_63: 1}
	var limit, precision types.Decimal256
	if width > 0 {
		var err error
		limit, err = one.Scale(max(width-target.Scale, 0))
		if err != nil {
			return err
		}
		if explicit {
			precision, err = one.Scale(width)
			if err != nil {
				return err
			}
		}
	}
	appendValue := decimalCoefficientAppender(target, result)
	for i := uint64(0); i < uint64(length); i++ {
		raw, null := from.GetStrValue(i)
		null = null || functionRowSkipped(selectList, i)
		var value types.Decimal256
		if !null {
			var err error
			value, err = types.ParseDecimal256FromByte(convertByteSliceToString(raw), 0, 0)
			if err != nil {
				return err
			}
			if width > 0 && !value.Less(limit) {
				if !explicit {
					return moerr.NewInvalidInputNoCtxf("binary value beyond the range, can't be converted to DECIMAL(%d,%d)", width, target.Scale)
				}
				value, err = precision.Sub256(one)
			} else {
				value, err = value.Scale(target.Scale)
			}
			if err != nil {
				return err
			}
			if (target.Oid == types.T_decimal64 && (value.B64_127 != 0 || value.B128_191 != 0 || value.B192_255 != 0 || value.B0_63 > math.MaxInt64)) ||
				(target.Oid == types.T_decimal128 && (value.B128_191 != 0 || value.B192_255 != 0 || value.B64_127 > math.MaxInt64)) {
				return moerr.NewInvalidInputNoCtx("binary value beyond the range of the DECIMAL carrier")
			}
		}
		if err := appendValue(value, null); err != nil {
			return err
		}
	}
	return nil
}

func strToDecimal64(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList,
	explicit ...bool,
) error {
	var i uint64
	var l = uint64(length)
	var dft types.Decimal64
	totype := to.GetType()
	if from.GetSourceVector().GetIsBin() {
		return binaryToDecimal(from, to, totype, length, selectList, len(explicit) > 0 && explicit[0])
	}
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			isExplicit := len(explicit) > 0 && explicit[0]
			var result types.Decimal64
			var err error
			if isExplicit {
				result, err = parseExplicitDecimal64CastString(s, totype.Width, totype.Scale)
			} else {
				result, err = parseDecimal64CastString(s, totype.Width, totype.Scale)
			}
			if err != nil && isExplicit {
				if clamped, clampErr := clampDecimal64CastString(s, totype.Width, totype.Scale); clampErr == nil {
					result, err = clamped, nil
				}
			}
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func decimalCastStringSign(s string) (bool, error) {
	token, err := parseCastNumericToken(s)
	if err != nil {
		return false, err
	}
	if token.base != 10 {
		var value big.Int
		if _, ok := value.SetString(token.digits, token.base); !ok {
			return false, strconv.ErrSyntax
		}
		return token.negative, nil
	}
	value, _, err := big.ParseFloat(token.digits, 10, 256, big.ToNearestEven)
	if err != nil {
		return false, err
	}
	if value.IsInf() {
		return false, moerr.NewInvalidInputNoCtxf("%q is not a finite decimal", s)
	}
	return token.negative, nil
}

func clampDecimal64Value(negative bool, width, scale int32) (types.Decimal64, error) {
	if width <= 0 || width > 18 || scale < 0 || scale > width {
		return 0, moerr.NewInvalidInputNoCtxf("invalid Decimal64(%d,%d)", width, scale)
	}
	result := types.Decimal64(types.Pow10[width] - 1)
	if negative {
		result = result.Minus()
	}
	return result, nil
}

func clampDecimal64CastString(s string, width, scale int32) (types.Decimal64, error) {
	negative, err := decimalCastStringSign(s)
	if err != nil {
		return 0, err
	}
	return clampDecimal64Value(negative, width, scale)
}

func parseDecimal64CastString(s string, width, scale int32) (types.Decimal64, error) {
	token, err := parseCastNumericToken(s)
	if err != nil {
		return 0, err
	}
	parseStr, err := prefixedDigitsToDecimalString(token.digits, token.base)
	if err != nil {
		return 0, err
	}
	result, err := types.ParseDecimal64(parseStr, width, scale)
	if err != nil {
		return 0, err
	}
	if token.negative {
		result = result.Minus()
	}
	return result, nil
}

func parseDecimal128CastString(s string, width, scale int32) (types.Decimal128, error) {
	token, err := parseCastNumericToken(s)
	if err != nil {
		return types.Decimal128{}, err
	}
	parseStr, err := prefixedDigitsToDecimalString(token.digits, token.base)
	if err != nil {
		return types.Decimal128{}, err
	}
	result, err := types.ParseDecimal128(parseStr, width, scale)
	if err != nil {
		return types.Decimal128{}, err
	}
	if token.negative {
		result = result.Minus()
	}
	return result, nil
}

func parseDecimal256CastString(s string, width, scale int32) (types.Decimal256, error) {
	token, err := parseCastNumericToken(s)
	if err != nil {
		return types.Decimal256{}, err
	}
	parseStr, err := prefixedDigitsToDecimalString(token.digits, token.base)
	if err != nil {
		return types.Decimal256{}, err
	}
	result, err := types.ParseDecimal256(parseStr, width, scale)
	if err != nil {
		return types.Decimal256{}, err
	}
	if token.negative {
		result = result.Minus()
	}
	return result, nil
}

func parseExplicitDecimal64CastString(s string, width, scale int32) (types.Decimal64, error) {
	result, err := parseDecimal64CastString(s, width, scale)
	if err != nil {
		return 0, err
	}
	maximum, err := clampDecimal64Value(false, width, scale)
	if err != nil {
		return 0, err
	}
	if result.Less(maximum.Minus()) || maximum.Less(result) {
		return 0, moerr.NewOutOfRangeNoCtxf("Decimal64", "value '%s'", s)
	}
	return result, nil
}

func parseExplicitDecimal128CastString(s string, width, scale int32) (types.Decimal128, error) {
	result, err := parseDecimal128CastString(s, width, scale)
	if err != nil {
		return types.Decimal128{}, err
	}
	maximum, err := clampDecimal128Value(false, width, scale)
	if err != nil {
		return types.Decimal128{}, err
	}
	if result.Less(maximum.Minus()) || maximum.Less(result) {
		return types.Decimal128{}, moerr.NewOutOfRangeNoCtxf("Decimal128", "value '%s'", s)
	}
	return result, nil
}

func parseExplicitDecimal256CastString(s string, width, scale int32) (types.Decimal256, error) {
	result, err := parseDecimal256CastString(s, width, scale)
	if err != nil {
		return types.Decimal256{}, err
	}
	maximum, err := clampDecimal256Value(false, width, scale)
	if err != nil {
		return types.Decimal256{}, err
	}
	if result.Less(maximum.Minus()) || maximum.Less(result) {
		return types.Decimal256{}, moerr.NewOutOfRangeNoCtxf("Decimal256", "value '%s'", s)
	}
	return result, nil
}

func strToDecimal128(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList,
	explicit ...bool,
) error {
	var i uint64
	var l = uint64(length)
	var dft types.Decimal128
	totype := to.GetType()
	if from.GetSourceVector().GetIsBin() {
		return binaryToDecimal(from, to, totype, length, selectList, len(explicit) > 0 && explicit[0])
	}
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			isExplicit := len(explicit) > 0 && explicit[0]
			var result types.Decimal128
			var err error
			if isExplicit {
				result, err = parseExplicitDecimal128CastString(s, totype.Width, totype.Scale)
			} else {
				result, err = parseDecimal128CastString(s, totype.Width, totype.Scale)
			}
			if err != nil && isExplicit {
				if clamped, clampErr := clampDecimal128CastString(s, totype.Width, totype.Scale); clampErr == nil {
					result, err = clamped, nil
				}
			}
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func clampDecimal128Value(negative bool, width, scale int32) (types.Decimal128, error) {
	if width <= 0 || width > 38 || scale < 0 || scale > width {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtxf("invalid Decimal128(%d,%d)", width, scale)
	}
	digits := strings.Repeat("9", int(width))
	if scale > 0 {
		point := int(width - scale)
		if point == 0 {
			digits = "0." + digits
		} else {
			digits = digits[:point] + "." + digits[point:]
		}
	}
	result, err := types.ParseDecimal128(digits, width, scale)
	if err != nil {
		return types.Decimal128{}, err
	}
	if negative {
		result = result.Minus()
	}
	return result, nil
}

func clampDecimal128CastString(s string, width, scale int32) (types.Decimal128, error) {
	negative, err := decimalCastStringSign(s)
	if err != nil {
		return types.Decimal128{}, err
	}
	return clampDecimal128Value(negative, width, scale)
}

// parseStrictDecimal256CastString validates the whole epoch token. Parse256
// accepts embedded signs and stops at the 77th mantissa digit, potentially
// before the exponent. Normalize long or scientific inputs before that limit.
func parseStrictDecimal256CastString(s string, width, scale int32) (types.Decimal256, error) {
	s = strings.TrimSpace(s)
	prefix, negative, ok := scanDecimalFloatPrefix(s)
	if !ok || len(prefix) != len(s) {
		return types.Decimal256{}, moerr.NewInvalidInputNoCtxf("%q is invalid numeric string", s)
	}
	i := strings.IndexAny(s, "eE")
	if i < 0 && len(s) <= 19 {
		return types.ParseDecimal256(s, width, scale)
	}
	var exponent int64
	if i >= 0 {
		var err error
		exponent, err = strconv.ParseInt(s[i+1:], 10, 32)
		if err != nil {
			return types.Decimal256{}, moerr.NewOutOfRangeNoCtxf("Decimal256", "invalid exponent")
		}
		s = s[:i]
	}
	whole, fraction, _ := strings.Cut(strings.TrimLeft(s, "+-"), ".")
	whole = strings.TrimLeft(whole, "0")
	fraction = strings.TrimRight(fraction, "0")
	exponent -= int64(len(fraction))
	if whole == "" {
		fraction = strings.TrimLeft(fraction, "0")
	}
	if whole == "" && fraction == "" {
		return types.Decimal256{}, nil
	}
	// Only the first discarded digit determines half-up rounding. Keep
	// that digit so Decimal256 scales down once, even for very long tails.
	keep := int64(len(whole)+len(fraction)) + exponent + int64(scale) + 1
	if keep <= 0 {
		return types.Decimal256{}, nil
	}
	if keep > int64(width)+1 {
		return types.Decimal256{}, moerr.NewOutOfRangeNoCtxf("Decimal256", "epoch exceeds precision")
	}
	if keep < int64(len(whole)+len(fraction)) {
		exponent = -int64(scale) - 1
		if keep <= int64(len(whole)) {
			whole, fraction = whole[:keep], ""
		} else {
			fraction = fraction[:keep-int64(len(whole))]
		}
	}
	if len(whole)+len(fraction) > 76 {
		return types.Decimal256{}, moerr.NewOutOfRangeNoCtxf("Decimal256", "epoch exceeds precision")
	}
	sign := ""
	if negative {
		sign = "-"
	}
	return types.ParseDecimal256(sign+whole+fraction+"e"+strconv.FormatInt(exponent, 10), width, scale)
}

func strToDecimal256(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Decimal256], length int, selectList *FunctionSelectList,
	mode castMode,
) error {
	var i uint64
	var l = uint64(length)
	var dft types.Decimal256
	totype := to.GetType()
	if from.GetSourceVector().GetIsBin() {
		return binaryToDecimal(from, to, totype, length, selectList, mode.explicit())
	}
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null || functionRowSkipped(selectList, i) {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			var result types.Decimal256
			var err error
			switch mode {
			case castModeExplicit, castModeDiagnosticExplicit:
				result, err = parseExplicitDecimal256CastString(s, totype.Width, totype.Scale)
			case castModeStrictDecimal:
				result, err = parseStrictDecimal256CastString(s, totype.Width, totype.Scale)
			default:
				result, err = parseDecimal256CastString(s, totype.Width, totype.Scale)
			}
			if err != nil && mode.explicit() {
				if clamped, clampErr := clampDecimal256CastString(s, totype.Width, totype.Scale); clampErr == nil {
					result, err = clamped, nil
				}
			}
			if err != nil {
				return err
			}
			if err = to.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func clampDecimal256Value(negative bool, width, scale int32) (types.Decimal256, error) {
	if width <= 0 || scale < 0 || scale > width || width > 65 {
		return types.Decimal256{}, moerr.NewInvalidInputNoCtxf("invalid Decimal256(%d,%d)", width, scale)
	}
	digits := strings.Repeat("9", int(width))
	if scale > 0 {
		point := int(width - scale)
		if point == 0 {
			digits = "0." + digits
		} else {
			digits = digits[:point] + "." + digits[point:]
		}
	}
	result, err := types.ParseDecimal256(digits, width, scale)
	if err != nil {
		return types.Decimal256{}, err
	}
	if negative {
		result = result.Minus()
	}
	return result, nil
}

func clampDecimal256CastString(s string, width, scale int32) (types.Decimal256, error) {
	negative, err := decimalCastStringSign(s)
	if err != nil {
		return types.Decimal256{}, err
	}
	return clampDecimal256Value(negative, width, scale)
}

func strToBool(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[bool], length int, selectList *FunctionSelectList) error {
	var i uint64
	var l = uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.Append(false, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			val, err := types.ParseBool(s)
			if err != nil {
				return err
			}
			if err = to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func strToUuid(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Uuid], length int, selectList *FunctionSelectList) error {
	var i uint64
	var l = uint64(length)
	var dft types.Uuid
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			val, err := types.ParseUuid(s)
			if err != nil {
				return err
			}
			if err = to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func ConvertJsonBytes(inBytes []byte) ([]byte, error) {
	s := convertByteSliceToString(inBytes)
	json, err := types.ParseStringToByteJson(s)
	if err != nil {
		return nil, err
	}
	return types.EncodeJson(json)
}

// castToJSON preserves the source type while producing MatrixOne's encoded
// ByteJson representation. In particular, text is a JSON document, while the
// binary family is an opaque JSON BLOB.
func castToJSON(from *vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList, explicit bool) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	if selectList != nil && selectList.IgnoreAllRow() {
		rs.SetNullResult(uint64(length))
		return nil
	}
	if from.GetType().Oid == types.T_any || from.IsConstNull() {
		rs.SetNullResult(uint64(length))
		return nil
	}

	// Reserve a batch-scoped parameter frame consistently with JSON functions.
	// Values are read directly below, so fixed vectors never allocate wrappers
	// in the row loop.
	rs.UseOptFunctionParamFrame(1)
	ctx := context.Background()
	if proc != nil && proc.Ctx != nil {
		ctx = proc.Ctx
	}

	for row := 0; row < length; row++ {
		if selectList != nil && !selectList.ShouldEvalAllRow() && selectList.Contains(uint64(row)) {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if from.IsNull(uint64(row)) {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		var (
			encoded  []byte
			value    bytejson.ByteJson
			identity bool
			err      error
		)
		switch from.GetType().Oid {
		case types.T_json:
			encoded = from.GetBytesAt(row)
			identity = true
		case types.T_char, types.T_varchar, types.T_text:
			value, err = types.ParseSliceToByteJson(from.GetBytesAt(row))
			// Column assignments use the normal overload and retain the parser error.
			if err != nil && explicit {
				return moerr.NewInvalidJSONTextInParam(ctx, 1, "cast_as_json")
			}
		case types.T_binary, types.T_varbinary, types.T_blob:
			value = newTypedByteJson(bytejson.TpCodeOpaque, string(from.GetBytesAt(row)))
		case types.T_bool:
			value, err = bytejson.CreateByteJSON(vector.GetFixedAtNoTypeCheck[bool](from, row))
		case types.T_bit:
			value, err = bitToJSON(vector.GetFixedAtNoTypeCheck[uint64](from, row), from.GetType().Width, ctx)
		case types.T_int8:
			value, err = bytejson.CreateByteJSON(int64(vector.GetFixedAtNoTypeCheck[int8](from, row)))
		case types.T_int16:
			value, err = bytejson.CreateByteJSON(int64(vector.GetFixedAtNoTypeCheck[int16](from, row)))
		case types.T_int32:
			value, err = bytejson.CreateByteJSON(int64(vector.GetFixedAtNoTypeCheck[int32](from, row)))
		case types.T_int64:
			value, err = bytejson.CreateByteJSON(vector.GetFixedAtNoTypeCheck[int64](from, row))
		case types.T_uint8:
			value, err = bytejson.CreateByteJSON(uint64(vector.GetFixedAtNoTypeCheck[uint8](from, row)))
		case types.T_uint16:
			value, err = bytejson.CreateByteJSON(uint64(vector.GetFixedAtNoTypeCheck[uint16](from, row)))
		case types.T_uint32:
			value, err = bytejson.CreateByteJSON(uint64(vector.GetFixedAtNoTypeCheck[uint32](from, row)))
		case types.T_uint64:
			value, err = bytejson.CreateByteJSON(vector.GetFixedAtNoTypeCheck[uint64](from, row))
		case types.T_year:
			value, err = bytejson.CreateByteJSON(uint64(vector.GetFixedAtNoTypeCheck[types.MoYear](from, row)))
		case types.T_float32:
			value, err = finiteFloatToJSON(float64(vector.GetFixedAtNoTypeCheck[float32](from, row)), ctx)
		case types.T_float64:
			value, err = finiteFloatToJSON(vector.GetFixedAtNoTypeCheck[float64](from, row), ctx)
		case types.T_decimal64:
			value = newTypedByteJson(bytejson.TpCodeDecimal, vector.GetFixedAtNoTypeCheck[types.Decimal64](from, row).Format(from.GetType().Scale))
		case types.T_decimal128:
			value = newTypedByteJson(bytejson.TpCodeDecimal, vector.GetFixedAtNoTypeCheck[types.Decimal128](from, row).Format(from.GetType().Scale))
		case types.T_decimal256:
			value = newTypedByteJson(bytejson.TpCodeDecimal, vector.GetFixedAtNoTypeCheck[types.Decimal256](from, row).Format(from.GetType().Scale))
		case types.T_date:
			value = newTypedByteJson(bytejson.TpCodeDate, vector.GetFixedAtNoTypeCheck[types.Date](from, row).String())
		case types.T_time:
			value = newTypedByteJson(bytejson.TpCodeTime, vector.GetFixedAtNoTypeCheck[types.Time](from, row).String2(6))
		case types.T_datetime:
			value = newTypedByteJson(bytejson.TpCodeDatetime, vector.GetFixedAtNoTypeCheck[types.Datetime](from, row).String2(6))
		case types.T_timestamp:
			value = newTypedByteJson(bytejson.TpCodeDatetime, vector.GetFixedAtNoTypeCheck[types.Timestamp](from, row).String2(jsonSessionTimeZone(proc), 6))
		case types.T_geometry, types.T_geometry32:
			var geoJSON []byte
			geoJSON, err = geometryToGeoJSONBytes(from.GetBytesAt(row))
			if err == nil {
				value, err = types.ParseSliceToByteJson(geoJSON)
				if err == nil && value.Type != bytejson.TpCodeObject {
					err = moerr.NewInvalidInputf(ctx, "geometry GeoJSON must be an object")
				}
			}
		default:
			return formatCastError(ctx, from, types.T_json.ToType(), "")
		}
		if err != nil {
			return err
		}
		if identity {
			err = rs.AppendBytes(encoded, false)
		} else {
			err = rs.AppendByteJson(value, false)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func finiteFloatToJSON(value float64, ctx context.Context) (bytejson.ByteJson, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return bytejson.ByteJson{}, moerr.NewInvalidInputf(ctx, "cannot cast non-finite float to json")
	}
	return bytejson.CreateByteJSON(value)
}

func bitToJSON(value uint64, width int32, ctx context.Context) (bytejson.ByteJson, error) {
	if width <= 0 {
		width = 1
	}
	if width > 64 {
		return bytejson.ByteJson{}, moerr.NewInvalidInputf(ctx, "cannot cast BIT(%d) to json", width)
	}
	if width < 64 {
		value &= uint64(1)<<width - 1
	}
	byteLen := int((width + 7) / 8)
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], value)
	return newTypedByteJson(bytejson.TpCodeBit, string(raw[8-byteLen:])), nil
}

func strToJson(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Varlena], length int, selectList *FunctionSelectList) error {
	var i uint64
	var l = uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			val, err := ConvertJsonBytes(v)
			if err != nil {
				return err
			}
			if err = to.AppendBytes(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func strToDate(proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Date], length int, selectList *FunctionSelectList, assignmentCast bool) error {
	var i uint64
	var l = uint64(length)
	var dft types.Date
	modeChecked := false
	nullifyZero := false
	for i = 0; i < l; i++ {
		if functionRowSkipped(selectList, i) {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		v, null := from.GetStrValue(i)
		if null || len(v) == 0 {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			val, err := types.ParseDateCast(s)
			if err != nil {
				if assignmentCast {
					return err
				}
				// Invalid date strings in expression casts return SQL NULL.
				if err := to.Append(dft, true); err != nil {
					return err
				}
			} else {
				if val == types.ZeroDate && !assignmentCast {
					if !modeChecked {
						nullifyZero, err = explicitZeroTemporalCastReturnsNull(proc)
						if err != nil {
							return err
						}
						modeChecked = true
					}
					if nullifyZero {
						if err = to.Append(dft, true); err != nil {
							return err
						}
						continue
					}
				}
				if err = to.Append(val, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func strToTime(
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Time], length int, selectList *FunctionSelectList) error {
	var i uint64
	var l = uint64(length)
	var dft types.Time
	totype := to.GetType()
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null || len(v) == 0 {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			val, err := types.ParseTime(s, totype.Scale)
			if err != nil {
				return err
			}
			if err = to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func strToDatetime(proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Datetime], length int, selectList *FunctionSelectList, assignmentCast bool) error {
	var i uint64
	var l = uint64(length)
	var dft types.Datetime
	totype := to.GetType()
	modeChecked := false
	nullifyZero := false
	for i = 0; i < l; i++ {
		if functionRowSkipped(selectList, i) {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		v, null := from.GetStrValue(i)
		if null || len(v) == 0 {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			val, err := types.ParseDatetime(s, totype.Scale)
			if err != nil {
				return err
			}
			if val == types.ZeroDatetime && !assignmentCast {
				if !modeChecked {
					nullifyZero, err = explicitZeroTemporalCastReturnsNull(proc)
					if err != nil {
						return err
					}
					modeChecked = true
				}
				if nullifyZero {
					if err = to.Append(dft, true); err != nil {
						return err
					}
					continue
				}
			}
			if err = to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func strToTimestamp(proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Timestamp],
	zone *time.Location, length int, selectList *FunctionSelectList, assignmentCast bool) error {
	var i uint64
	var l = uint64(length)
	var dft types.Timestamp
	totype := to.GetType()
	modeChecked := false
	nullifyZero := false
	for i = 0; i < l; i++ {
		if functionRowSkipped(selectList, i) {
			if err := to.Append(dft, true); err != nil {
				return err
			}
			continue
		}
		v, null := from.GetStrValue(i)
		if null || len(v) == 0 {
			if err := to.Append(dft, true); err != nil {
				return err
			}
		} else {
			s := convertByteSliceToString(v)
			val, err := types.ParseTimestamp(zone, s, totype.Scale)
			if err != nil {
				return err
			}
			if val == types.ZeroTimestamp && !assignmentCast {
				if !modeChecked {
					nullifyZero, err = explicitZeroTemporalCastReturnsNull(proc)
					if err != nil {
						return err
					}
					modeChecked = true
				}
				if nullifyZero {
					if err = to.Append(dft, true); err != nil {
						return err
					}
					continue
				}
			}
			if err = to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func functionRowSkipped(selectList *FunctionSelectList, i uint64) bool {
	return selectList != nil && (selectList.IgnoreAllRow() ||
		(!selectList.ShouldEvalAllRow() && selectList.Contains(i)))
}

func explicitZeroTemporalCastReturnsNull(proc *process.Process) (bool, error) {
	return process.ResolveExplicitZeroTemporalCastReturnsNull(proc)
}

func strToStr(
	ctx context.Context,
	proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type,
	strictStringWidth bool, allowTrailingSpaceTrim bool, reportDataTooLong bool) error {
	totype := to.GetType()
	destLen := int(totype.Width)
	var i uint64
	var l = uint64(length)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetStrValue(i)
			if err := explicitCastToBinary(toType, v, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	if toType.Oid == types.T_geometry || toType.Oid == types.T_geometry32 {
		maxPoints := maxPointsInGeometryLimit(proc)
		toFloat32 := toType.Oid == types.T_geometry32
		srcOid := from.GetSourceVector().GetType().Oid
		fromGeom := srcOid == types.T_geometry || srcOid == types.T_geometry32
		for i = 0; i < l; i++ {
			v, null := from.GetStrValue(i)
			if null {
				if err := to.AppendBytes(nil, true); err != nil {
					return err
				}
				continue
			}
			var wkt string
			if fromGeom {
				// Geometry/geometry32 WKB source: decode then re-encode at the
				// target coordinate width.
				var derr error
				wkt, _, _, derr = decodeGeometryPayload(v)
				if derr != nil {
					return derr
				}
			} else {
				// Text source: validate the raw WKT (no internal EWKT prefix).
				wkt = strings.TrimSpace(convertByteSliceToString(v))
			}
			if err := validateGeometryTextForStorage(wkt, maxPoints); err != nil {
				return err
			}
			payload := encodeGeometryPayload(wkt, 0, false)
			if toFloat32 {
				payload = encodeGeometryPayloadFloat32(wkt)
			}
			if err := to.AppendBytes(payload, false); err != nil {
				return err
			}
		}
		return nil
	}

	if totype.Oid != types.T_text &&
		(destLen != 0 || totype.Oid == types.T_char || totype.Oid == types.T_varchar) {
		for i = 0; i < l; i++ {
			v, null := from.GetStrValue(i)
			if null {
				if err := to.AppendBytes(nil, true); err != nil {
					return err
				}
				continue
			}
			// check the length.
			s := convertByteSliceToString(v)
			if allowTrailingSpaceTrim && (toType.Oid == types.T_binary || toType.Oid == types.T_varbinary) {
				if len(v) > destLen {
					if strictStringWidth {
						return formatDataTruncationError(ctx, from.GetSourceVector(), totype, fmt.Sprintf("Src length %v is larger than Dest length %v", len(v), destLen), reportDataTooLong)
					}
					if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
						warnings.AddWarning(moerr.WARN_DATA_TRUNCATED, func() string {
							return "Data truncated for binary assignment"
						})
					}
					v = v[:destLen]
				}
			} else if (toType.Oid == types.T_char || toType.Oid == types.T_varchar) && utf8.RuneCountInString(s) > destLen {
				// CHAR/VARCHAR over-length handling:
				//   - trailing-space exemption: when the excess runes are all
				//     trailing spaces, accept by truncating even in strict mode
				//     (allowTrailingSpaceTrim, MySQL-compatible);
				//   - non-strict mode: truncate;
				//   - otherwise (strict, real over-length): reject with 1406.
				if (allowTrailingSpaceTrim && overLenIsAllTrailingSpaces(s, destLen)) || !strictStringWidth {
					v = []byte(truncateStringByRunes(s, destLen))
				} else if allowTrailingSpaceTrim {
					extraInfo := fmt.Sprintf(
						"Src length %v is larger than Dest length %v",
						utf8.RuneCountInString(s),
						destLen,
					)
					if reportDataTooLong {
						// DML assignment cast — reject with 1406 ER_DATA_TOO_LONG.
						return formatDataTruncationError(ctx, from.GetSourceVector(), totype, extraInfo, true)
					}
					return formatDataTruncationError(ctx, from.GetSourceVector(), totype, extraInfo)
				} else {
					return formatDataTruncationError(ctx, from.GetSourceVector(), totype, fmt.Sprintf(
						"Src length %v is larger than Dest length %v",
						utf8.RuneCountInString(s),
						destLen,
					))
				}
			} else if utf8.RuneCountInString(s) > destLen {
				return formatDataTruncationError(ctx, from.GetSourceVector(), totype, fmt.Sprintf(
					"Src length %v is larger than Dest length %v", len(s), destLen))
			}
			if toType.Oid == types.T_binary && len(v) < int(toType.Width) {
				add0 := int(toType.Width) - len(v)
				for ; add0 != 0; add0-- {
					v = append(v, 0)
				}
			}
			if err := to.AppendBytes(v, false); err != nil {
				return err
			}
		}
	} else {
		for i = 0; i < l; i++ {
			v, null := from.GetStrValue(i)
			if null {
				if err := to.AppendBytes(nil, true); err != nil {
					return err
				}
				continue
			}
			if err := to.AppendBytes(v, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func strToBit(
	ctx context.Context, proc *process.Process,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[uint64], bitSize int, length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, null := from.GetStrValue(uint64(i))
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			// Prepared parameters are transported internally in canonical text.
			// Provenance restores their source conversion category;
			// SQL strings containing the same characters retain byte-string semantics.
			kind := from.GetSourceVector().GetPrepareParamKind()
			if !kind.IsString() {
				input := string(v)
				var value uint64
				var inRange bool
				var err error
				switch kind {
				case vector.PrepareParamInteger:
					value, inRange, err = preparedIntegerToBit(input, bitSize)
				case vector.PrepareParamFloat, vector.PrepareParamFloat32:
					value, inRange, err = preparedFloatToBit(input, kind, bitSize)
				case vector.PrepareParamDecimal:
					value, inRange, err = preparedDecimalToBit(input, bitSize)
				case vector.PrepareParamBoolean:
					value, inRange, err = preparedBooleanToBit(input)
				default:
					return moerr.NewInternalErrorf(ctx, "unsupported prepared parameter kind %d", kind)
				}
				if err != nil || (!inRange && !statementIgnore(proc)) {
					return moerr.NewOutOfRangef(ctx, fmt.Sprintf("bit(%d)", bitSize), "value %s", input)
				}
				if err = to.Append(value, false); err != nil {
					return err
				}
				continue
			}
			if len(v) > 8 {
				return moerr.NewOutOfRangef(ctx, fmt.Sprintf("bit(%d)", bitSize), "value %s", string(v))
			}

			var val uint64
			for j := range v {
				val = (val << 8) | uint64(v[j])
			}
			if val > uint64(1<<bitSize-1) {
				return moerr.NewOutOfRangef(ctx, fmt.Sprintf("bit(%d)", bitSize), "value %s", string(v))
			}

			if err := to.Append(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// preparedIntegerToBit converts the canonical decimal representation emitted
// by COM_STMT_EXECUTE. Negative values can only originate from signed protocol
// integers; non-negative signed and unsigned values share the same BIT range.
func preparedIntegerToBit(input string, bitSize int) (value uint64, inRange bool, err error) {
	if strings.HasPrefix(input, "-") {
		signed, parseErr := strconv.ParseInt(input, 10, 64)
		if parseErr != nil {
			return 0, false, parseErr
		}
		if signed < 0 && bitSize != 64 {
			return 0, false, nil
		}
		return uint64(signed), true, nil
	}

	unsigned, parseErr := strconv.ParseUint(input, 10, 64)
	if parseErr != nil {
		return 0, false, parseErr
	}
	maxValue := maxBitValue(bitSize)
	if unsigned > maxValue {
		return maxValue, false, nil
	}
	return unsigned, true, nil
}

func parsePreparedFloat(input string, kind vector.PrepareParamKind) (float64, error) {
	// FLOAT is transported as the shortest decimal that round-trips to
	// float32. Recover that value before widening it for numeric conversion.
	if kind == vector.PrepareParamFloat32 {
		return strconv.ParseFloat(input, 32)
	}
	return strconv.ParseFloat(input, 64)
}

func preparedFloatToBit(input string, kind vector.PrepareParamKind, bitSize int) (value uint64, inRange bool, err error) {
	floating, parseErr := parsePreparedFloat(input, kind)
	if parseErr != nil {
		return 0, false, parseErr
	}
	if floating < 0 {
		return 0, false, nil
	}
	rounded := math.Round(floating)
	if math.IsNaN(rounded) || floatExceedsBitRange(rounded, bitSize) {
		return maxBitValue(bitSize), false, nil
	}
	return uint64(rounded), true, nil
}

func preparedDecimalToBit(input string, bitSize int) (value uint64, inRange bool, err error) {
	if input == "" {
		return 0, false, &strconv.NumError{Func: "preparedDecimalToBit", Num: input, Err: strconv.ErrSyntax}
	}
	negative := input[0] == '-'
	digits := input
	if input[0] == '-' || input[0] == '+' {
		digits = input[1:]
	}
	integerPart, fractionPart, foundDot := strings.Cut(digits, ".")
	if integerPart == "" || (foundDot && fractionPart == "") || strings.Contains(fractionPart, ".") {
		return 0, false, &strconv.NumError{Func: "preparedDecimalToBit", Num: input, Err: strconv.ErrSyntax}
	}
	nonZero := false
	for _, part := range []string{integerPart, fractionPart} {
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return 0, false, &strconv.NumError{Func: "preparedDecimalToBit", Num: input, Err: strconv.ErrSyntax}
			}
			nonZero = nonZero || part[i] != '0'
		}
	}
	// Decimal values are normalized before the direct typed cast, so a signed
	// zero is zero while every other negative decimal remains out of range.
	if negative && nonZero {
		return 0, false, nil
	}

	unsigned, parseErr := strconv.ParseUint(integerPart, 10, 64)
	if parseErr != nil {
		if numErr, ok := parseErr.(*strconv.NumError); ok && numErr.Err == strconv.ErrRange {
			return maxBitValue(bitSize), false, nil
		}
		return 0, false, parseErr
	}
	maxValue := maxBitValue(bitSize)
	if unsigned > maxValue {
		return maxValue, false, nil
	}
	return unsigned, true, nil
}

func preparedBooleanToBit(input string) (value uint64, inRange bool, err error) {
	boolean, parseErr := strconv.ParseBool(input)
	if parseErr != nil {
		return 0, false, parseErr
	}
	if boolean {
		return 1, true, nil
	}
	return 0, true, nil
}

func strToArray[T types.ArrayElement](
	_ context.Context,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Varlena], length int, _ types.Type) error {

	toType := to.GetType()

	var i uint64
	var l = uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null || len(v) == 0 {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			arr, err := types.StringToArray[T](convertByteSliceToString(v))
			if err != nil {
				return err
			}

			// bypass the dimension check if width is max dimension
			if int(toType.Width) != types.MaxArrayDimension && int(toType.Width) != len(arr) {
				return moerr.NewArrayDefMismatchNoCtx(int(toType.Width), len(arr))
			}

			b := types.ArrayToBytes[T](arr)

			if err = to.AppendBytes(b, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func blobToArray[T types.ArrayElement](
	_ context.Context,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Varlena], length int, _ types.Type) error {

	toType := to.GetType()

	var i uint64
	var l = uint64(length)
	for i = 0; i < l; i++ {

		v, null := from.GetStrValue(i)
		if null || len(v) == 0 {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			arr := types.BytesToArray[T](v)
			if int(toType.Width) != len(arr) {
				return moerr.NewArrayDefMismatchNoCtx(int(toType.Width), len(arr))
			}

			if err := to.AppendBytes(v, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func arrayToArray[I types.ArrayElement, O types.ArrayElement](
	_ context.Context,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Varlena], length int, _ types.Type) error {

	var i uint64
	var l = uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		// NOTE: During ARRAY --> ARRAY conversion, if you do width check
		// `to.GetType().Width != from.GetType().Width`
		// cases b/b and b+sqrt(b) fails.

		if from.GetType().Oid == to.GetType().Oid {
			// Eg:- VECF32(3) --> VECF32(3): identical byte layout, copy as-is.
			if err := to.AppendBytes(v, false); err != nil {
				return err
			}
		} else {
			// Eg:- VECF32(3) --> VECF64(3), VECF32 --> VECINT8, etc.
			// All 25 vector-pair casts route through the float32 bridge:
			// upcast the source element type to []float32, then narrow to the
			// target element type (int8 rounds+clamps; bf16/f16 round-to-even).
			// This replaces moarray.Cast[I,O], which only handled float pairs.
			_v := types.BytesToArray[I](v)
			f32 := types.ToFloat32Array[I](_v)
			out := types.FromFloat32Array[O](f32)
			bytes := types.ArrayToBytes[O](out)
			if err := to.AppendBytes(bytes, false); err != nil {
				return err
			}
		}

	}
	return nil
}

func uuidToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Uuid],
	to *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	var i uint64
	var l = uint64(length)
	// Here cast using cast(data_type as binary[(n)]).
	if toType.Oid == types.T_binary && toType.Scale == -1 {
		for i = 0; i < l; i++ {
			v, null := from.GetValue(i)
			v1 := []byte(v.String())
			if err := explicitCastToBinary(toType, v1, null, to); err != nil {
				return err
			}
		}
		return nil
	}
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.String())
			if toType.Oid == types.T_binary || toType.Oid == types.T_varbinary {
				if int32(len(result)) > toType.Width {
					return moerr.NewDataTruncatedNoCtx("Uuid", "truncated for binary/varbinary")
				}
			}
			if toType.Oid == types.T_binary && len(result) < int(toType.Width) {
				add0 := int(toType.Width) - len(result)
				for ; add0 != 0; add0-- {
					result = append(result, 0)
				}
			}
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v.String(), toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func tsToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.TS],
	to *vector.FunctionResult[types.Varlena],
	length int,
	toType types.Type, strictStringWidth ...bool) error {

	for i := 0; i < length; i++ {
		tsVal, null := from.GetValue(uint64(i))
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			str := tsVal.ToString()
			result := []byte(str)
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", tsVal, toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}

	return nil
}
func tsToTimestamp(
	proc *process.Process,
	from vector.FunctionParameterWrapper[types.TS],
	to *vector.FunctionResult[types.Timestamp],
	length int,
	toType types.Type) error {

	for i := 0; i < length; i++ {
		tsVal, _ := from.GetValue(uint64(i))

		physical := tsVal.Physical()
		seconds := int64(physical / 1e9)
		nanos := int64(physical % 1e9)
		t := time.Unix(seconds, nanos).UTC()
		timeStr := t.Format("2006-01-02 15:04:05.999999")

		zone := time.Local
		if proc != nil {
			zone = proc.GetSessionInfo().TimeZone
		}
		val, err := types.ParseTimestamp(zone, timeStr, toType.Scale)

		if err != nil {
			return err
		}

		if err = to.Append(val, false); err != nil {
			return err
		}

	}

	return nil
}

func tsToInt64(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.TS],
	to *vector.FunctionResult[int64],
	length int,
	toType types.Type) error {

	for i := 0; i < length; i++ {
		tsVal, _ := from.GetValue(uint64(i))

		physical := tsVal.Physical()
		seconds := int64(physical / 1e9)

		if err := to.Append(seconds, false); err != nil {
			return err
		}

	}

	return nil
}

func jsonToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Varlena],
	to *vector.FunctionResult[types.Varlena], length int, selectList *FunctionSelectList,
	strictStringWidth bool, allowTrailingSpaceTrim bool, reportDataTooLong bool) error {
	var i uint64
	toType := to.GetType()
	for i = 0; i < uint64(length); i++ {
		v, null := from.GetStrValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			bj := types.DecodeJson(v)
			var str string
			if bj.Type == bytejson.TpCodeString {
				s, err := bj.Unquote()
				if err != nil {
					return err
				}
				str = s
			} else {
				bs, err := bj.MarshalJSON()
				if err != nil {
					return err
				}
				str = string(bs)
			}
			val := []byte(str)
			// CHAR/VARCHAR width enforcement: use rune count (not byte
			// count) for multi-byte-safe truncation. JSON output may
			// contain Unicode characters. Mirror strToStr's semantics so the
			// trailing-space exemption and sql_mode gating apply to JSON too.
			destLen := int(toType.Width)
			if toType.Oid == types.T_char || toType.Oid == types.T_varchar {
				runeCount := utf8.RuneCountInString(str)
				if runeCount > destLen {
					if (allowTrailingSpaceTrim && overLenIsAllTrailingSpaces(str, destLen)) || !strictStringWidth {
						val = []byte(truncateStringByRunes(str, destLen))
					} else if allowTrailingSpaceTrim {
						extraInfo := fmt.Sprintf(
							"Src length %v is larger than Dest length %v",
							runeCount,
							destLen,
						)
						if reportDataTooLong {
							// DML assignment cast — reject with 1406 ER_DATA_TOO_LONG.
							return formatDataTruncationError(ctx, from.GetSourceVector(), toType, extraInfo, true)
						}
						return formatDataTruncationError(ctx, from.GetSourceVector(), toType, extraInfo)
					} else {
						return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
							"Src length %v is larger than Dest length %v", runeCount, destLen))
					}
				}
			} else {
				val = truncateCastBytesResult(val, toType, strictStringWidth)
				if len(val) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
					return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
						"Src length %v is larger than Dest length %v", len(val), toType.Width), reportDataTooLong)
				}
			}
			if err := to.AppendBytes(val, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func enumToUint16(
	from vector.FunctionParameterWrapper[types.Enum],
	to *vector.FunctionResult[uint16], length int, selectList *FunctionSelectList) error {
	var i uint64
	for i = 0; i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := to.Append(uint16(v), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func enumToStr(
	ctx context.Context,
	from vector.FunctionParameterWrapper[types.Enum],
	to *vector.FunctionResult[types.Varlena], length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	var i uint64
	toType := to.GetType()
	for i = 0; i < uint64(length); i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(strconv.FormatUint(uint64(v), 10))
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, from.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v, toType.Width), assignmentCast(strictStringWidth))
			}
			if err := to.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func OverflowForNumericToNumeric[T1, T2 constraints.Integer | constraints.Float](ctx context.Context,
	xs []T1, nsp *nulls.Nulls) error {
	return overflowForNumericToNumeric[T1, T2](ctx, xs, nsp)
}

func overflowForNumericToNumeric[T1, T2 constraints.Integer | constraints.Float](ctx context.Context,
	xs []T1, nsp *nulls.Nulls) error {
	if len(xs) == 0 {
		return nil
	}

	var t2 T2
	var ri interface{} = &t2
	switch slice := (any(xs)).(type) {

	case []int8:
		switch ri.(type) {
		case *uint8, *uint16, *uint32, *uint64:
			for i, x := range xs {
				if !nsp.Contains(uint64(i)) && x < 0 {
					return moerr.NewOutOfRangef(ctx, "uint", "value '%v'", x)
				}
			}
		}

	case []int16:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < math.MinInt8 || x > math.MaxInt8) {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < 0 || x > math.MaxUint8) {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16, *uint32, *uint64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x < 0 {
					return moerr.NewOutOfRangef(ctx, "uint", "value '%v'", x)
				}
			}
		}

	case []int32:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < math.MinInt8 || x > math.MaxInt8) {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < math.MinInt16 || x > math.MaxInt16) {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < 0 || x > math.MaxUint8) {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < 0 || x > math.MaxUint16) {
					return moerr.NewOutOfRangef(ctx, "uint16", "value '%v'", x)
				}
			}
		case *uint32, *uint64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x < 0 {
					return moerr.NewOutOfRangef(ctx, "uint", "value '%v'", x)
				}
			}
		}

	case []int64:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < math.MinInt8 || x > math.MaxInt8) {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < math.MinInt16 || x > math.MaxInt16) {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *int32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < math.MinInt32 || x > math.MaxInt32) {
					return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < 0 || x > math.MaxUint8) {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < 0 || x > math.MaxUint16) {
					return moerr.NewOutOfRangef(ctx, "uint16", "value '%v'", x)
				}
			}
		case *uint32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && (x < 0 || x > math.MaxUint32) {
					return moerr.NewOutOfRangef(ctx, "uint32", "value '%v'", x)
				}
			}
		case *uint64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x < 0 {
					// XXX for adapt to bvt, but i don't know why we hide the wrong value here.
					return moerr.NewOutOfRangef(ctx, "uint64", "value '%v'", x)
				}
			}
		}

	case []uint8:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt8 {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		}

	case []uint16, []types.Enum:
		switch ri.(type) {
		case *int8:
			for i, x := range xs {
				if !nsp.Contains(uint64(i)) && uint64(x) > math.MaxInt8 {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range xs {
				if !nsp.Contains(uint64(i)) && uint64(x) > math.MaxInt16 {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range xs {
				if !nsp.Contains(uint64(i)) && uint64(x) > math.MaxUint8 {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		}

	case []uint32:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt8 {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt16 {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *int32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt32 {
					return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxUint8 {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxUint16 {
					return moerr.NewOutOfRangef(ctx, "uint16", "value '%v'", x)
				}
			}
		}

	case []uint64:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt8 {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt16 {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *int32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt32 {
					return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", x)
				}
			}
		case *int64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxInt64 {
					return moerr.NewOutOfRangef(ctx, "int64", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxUint8 {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxUint16 {
					return moerr.NewOutOfRangef(ctx, "uint16", "value '%v'", x)
				}
			}
		case *uint32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxUint32 {
					return moerr.NewOutOfRangef(ctx, "uint32", "value '%v'", x)
				}
			}
		}

	case []float32:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if rounded := math.Round(float64(x)); !nsp.Contains(uint64(i)) && (rounded < math.MinInt8 || rounded > math.MaxInt8) {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxInt16 {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *int32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxInt32 {
					return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", x)
				}
			}
		case *int64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxInt64 {
					return moerr.NewOutOfRangef(ctx, "int64", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxUint8 {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxUint16 {
					return moerr.NewOutOfRangef(ctx, "uint16", "value '%v'", x)
				}
			}
		case *uint32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxUint32 {
					return moerr.NewOutOfRangef(ctx, "uint32", "value '%v'", x)
				}
			}
		case *uint64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(float64(x)) > math.MaxUint64 {
					return moerr.NewOutOfRangef(ctx, "uint64", "value '%v'", x)
				}
			}
		}

	case []float64:
		switch ri.(type) {
		case *int8:
			for i, x := range slice {
				if rounded := math.Round(x); !nsp.Contains(uint64(i)) && (rounded < math.MinInt8 || rounded > math.MaxInt8) {
					return moerr.NewOutOfRangef(ctx, "int8", "value '%v'", x)
				}
			}
		case *int16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(x) > math.MaxInt16 {
					return moerr.NewOutOfRangef(ctx, "int16", "value '%v'", x)
				}
			}
		case *int32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(x) > math.MaxInt32 {
					return moerr.NewOutOfRangef(ctx, "int32", "value '%v'", x)
				}
			}
		case *int64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) &&
					(math.Round(x) > math.MaxInt64 || math.Round(x) < math.MinInt64) {
					return moerr.NewOutOfRangef(ctx, "int64", "value '%v'", x)
				}
			}
		case *uint8:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(x) > math.MaxUint8 {
					return moerr.NewOutOfRangef(ctx, "uint8", "value '%v'", x)
				}
			}
		case *uint16:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(x) > math.MaxUint16 {
					return moerr.NewOutOfRangef(ctx, "uint16", "value '%v'", x)
				}
			}
		case *uint32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(x) > math.MaxUint32 {
					return moerr.NewOutOfRangef(ctx, "uint32", "value '%v'", x)
				}
			}
		case *uint64:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && math.Round(x) > math.MaxUint64 {
					return moerr.NewOutOfRangef(ctx, "uint64", "value '%v'", x)
				}
			}
		case *float32:
			for i, x := range slice {
				if !nsp.Contains(uint64(i)) && x > math.MaxFloat32 {
					return moerr.NewOutOfRangef(ctx, "float32", "value '%v'", x)
				}
			}
		}

	}
	return nil
}

func appendNulls[T types.FixedSizeT](result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList) error {
	if r, ok := result.(*vector.FunctionResult[types.Varlena]); ok {
		var i uint64
		for i = 0; i < uint64(length); i++ {
			if err := r.AppendBytes(nil, true); err != nil {
				return err
			}
		}
		return nil
	}
	if r, ok := result.(*vector.FunctionResult[T]); ok {
		var t T
		var i uint64
		for i = 0; i < uint64(length); i++ {
			if err := r.Append(t, true); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// convertByteSliceToString is just a temp method.
func convertByteSliceToString(v []byte) string {
	return util.UnsafeBytesToString(v)
	// return string(v)
}

// overLenIsAllTrailingSpaces reports whether s is longer than maxRunes runes and
// every rune beyond the first maxRunes is an ASCII space. Used by the assignment
// cast so an over-length CHAR/VARCHAR whose excess is only trailing spaces is
// truncated (MySQL) instead of rejected, even in strict sql_mode.
func overLenIsAllTrailingSpaces(s string, maxRunes int) bool {
	n := 0
	for _, r := range s {
		if n >= maxRunes && r != ' ' {
			return false
		}
		n++
	}
	return n > maxRunes
}

func truncateCastBytesResult(result []byte, toType types.Type, strictStringWidth ...bool) []byte {
	if len(strictStringWidth) > 0 && strictStringWidth[0] {
		return result
	}
	if toType.Oid != types.T_char && toType.Oid != types.T_varchar {
		return result
	}
	if toType.Width < 0 {
		return result
	}
	if len(result) <= int(toType.Width) {
		return result
	}
	return result[:toType.Width]
}

func assignmentCast(castFlags []bool) bool {
	return len(castFlags) > 1 && castFlags[1]
}

func truncateStringByRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}

// shorten the string to the one with no more than 101 characters.
func shortenValueString(valueStr string) string {
	utf8Str := []rune(valueStr)
	l := len(utf8Str)
	if l > 100 {
		return string(utf8Str[:100]) + "..."
	}
	return valueStr
}

func FormatCastErrorForInsertValue(ctx context.Context, originStr string, typ types.Type, extraInfo string) error {
	valueStr := strings.TrimRight(strings.TrimLeft(originStr, "["), "]")
	shortenValueStr := shortenValueString(valueStr)
	errStr := fmt.Sprintf("Can't cast '%s' to %v type.", shortenValueStr, typ)
	return moerr.NewInternalError(ctx, errStr+" "+extraInfo)
}

func formatCastError(ctx context.Context, vec *vector.Vector, typ types.Type, extraInfo string) error {
	var errStr string
	if vec.IsConst() {
		if vec.IsConstNull() {
			errStr = fmt.Sprintf("Can't cast 'NULL' as %v type.", typ)
		} else {
			valueStr := strings.TrimRight(strings.TrimLeft(fmt.Sprintf("%v", vec), "["), "]")
			shortenValueStr := shortenValueString(valueStr)
			errStr = fmt.Sprintf("Can't cast '%s' from %v type to %v type.", shortenValueStr, vec.GetType(), typ)
		}
	} else {
		errStr = fmt.Sprintf("Can't cast column from %v type to %v type because of one or more values in that column.", vec.GetType(), typ)
	}
	return moerr.NewInternalError(ctx, errStr+" "+extraInfo)
}

// formatDataTruncationError preserves the legacy internal-error contract for
// generic casts and reports 1406 only for character and binary DML assignment casts.
func formatDataTruncationError(
	ctx context.Context,
	vec *vector.Vector,
	typ types.Type,
	extraInfo string,
	assignment ...bool,
) error {
	if len(assignment) == 0 || !assignment[0] ||
		(typ.Oid != types.T_char && typ.Oid != types.T_varchar && typ.Oid != types.T_binary && typ.Oid != types.T_varbinary) {
		return formatCastError(ctx, vec, typ, extraInfo)
	}
	var errStr string
	if vec.IsConst() {
		if vec.IsConstNull() {
			errStr = fmt.Sprintf("Can't cast 'NULL' as %v type.", typ)
		} else {
			valueStr := strings.TrimRight(strings.TrimLeft(fmt.Sprintf("%v", vec), "["), "]")
			shortenValueStr := shortenValueString(valueStr)
			errStr = fmt.Sprintf("Can't cast '%s' to %v type.", shortenValueStr, typ)
		}
	} else {
		errStr = fmt.Sprintf("Can't cast column from %v type to %v type because of one or more values in that column.", vec.GetType(), typ)
	}
	return moerr.NewErrCastWidthExceeded(ctx, errStr+" "+extraInfo)
}

func formatGeometryWidthError(
	ctx context.Context,
	vec *vector.Vector,
	wkt string,
	typ types.Type,
	extraInfo string,
	assignment bool,
) error {
	var errStr string
	if vec.IsConst() {
		errStr = fmt.Sprintf("Can't cast '%s' to %v type.", shortenValueString(wkt), typ)
	} else {
		errStr = fmt.Sprintf(
			"Can't cast column from %v type to %v type because of one or more values in that column.",
			vec.GetType(),
			typ,
		)
	}
	if assignment {
		return moerr.NewErrCastWidthExceeded(ctx, errStr+" "+extraInfo)
	}
	return moerr.NewInternalError(ctx, errStr+" "+extraInfo)
}

func explicitCastToBinary(toType types.Type, v []byte, null bool, to *vector.FunctionResult[types.Varlena]) error {
	if null {
		if err := to.AppendBytes(nil, true); err != nil {
			return err
		}
		return nil
	}
	// cast(data_type as binary)
	if toType.Width == -1 {
		if err := to.AppendBytes(v, false); err != nil {
			return err
		}
		return nil
	}
	// cast(data_type as binary(n))
	// truncating
	if int32(len(v)) > toType.Width {
		v = v[:toType.Width]
	}
	// right-padding.
	if len(v) < int(toType.Width) {
		add0 := int(toType.Width) - len(v)
		for ; add0 != 0; add0-- {
			v = append(v, 0)
		}
	}
	if err := to.AppendBytes(v, false); err != nil {
		return err
	}
	return nil
}

func floatToBytes(v float64, bitSize int) []byte {
	if v >= float64(1e15) || (v < float64(1e-13) && v > 0) || (v < 0 && v > -1e-13) || v <= -1e15 {
		return []byte(strconv.FormatFloat(float64(v), 'E', -1, bitSize))
	} else {
		return []byte(strconv.FormatFloat(float64(v), 'f', -1, bitSize))
	}
}

// yearToOthers converts YEAR type to other types
func yearToOthers(ctx context.Context,
	source vector.FunctionParameterWrapper[types.MoYear],
	toType types.Type, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, strictStringWidth ...bool) error {
	switch toType.Oid {
	case types.T_year:
		rs := vector.MustFunctionResult[types.MoYear](result)
		return yearToYear(ctx, source, rs, length, selectList)
	case types.T_int8:
		rs := vector.MustFunctionResult[int8](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_int16:
		rs := vector.MustFunctionResult[int16](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_int32:
		rs := vector.MustFunctionResult[int32](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_int64:
		rs := vector.MustFunctionResult[int64](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_uint8:
		rs := vector.MustFunctionResult[uint8](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_uint16:
		rs := vector.MustFunctionResult[uint16](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_uint32:
		rs := vector.MustFunctionResult[uint32](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_uint64:
		rs := vector.MustFunctionResult[uint64](result)
		return yearToInteger(ctx, source, rs, length, selectList)
	case types.T_float32:
		rs := vector.MustFunctionResult[float32](result)
		return yearToFloat(ctx, source, rs, length, selectList)
	case types.T_float64:
		rs := vector.MustFunctionResult[float64](result)
		return yearToFloat(ctx, source, rs, length, selectList)
	case types.T_decimal64:
		rs := vector.MustFunctionResult[types.Decimal64](result)
		return yearToDecimal64(source, rs, length, selectList)
	case types.T_decimal128:
		rs := vector.MustFunctionResult[types.Decimal128](result)
		return yearToDecimal128(source, rs, length, selectList)
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_binary, types.T_varbinary:
		rs := vector.MustFunctionResult[types.Varlena](result)
		return yearToStr(ctx, source, rs, length, toType, strictStringWidth...)
	case types.T_date:
		// MySQL returns NULL for CAST(year AS DATE)
		rs := vector.MustFunctionResult[types.Date](result)
		return yearToNull(source, rs, length)
	case types.T_datetime:
		// MySQL returns NULL for CAST(year AS DATETIME)
		rs := vector.MustFunctionResult[types.Datetime](result)
		return yearToNull(source, rs, length)
	case types.T_timestamp:
		// MySQL returns NULL for CAST(year AS TIMESTAMP)
		rs := vector.MustFunctionResult[types.Timestamp](result)
		return yearToNull(source, rs, length)
	case types.T_time:
		// MySQL returns NULL for CAST(year AS TIME)
		rs := vector.MustFunctionResult[types.Time](result)
		return yearToNull(source, rs, length)
	}
	return moerr.NewInternalError(ctx, fmt.Sprintf("unsupported cast from year to %s", toType))
}

// yearToYear copies YEAR value as-is
func yearToYear(ctx context.Context,
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, isnull := source.GetValue(uint64(i))
		if isnull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := rs.Append(v, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// yearToInteger converts YEAR to integer types
func yearToInteger[T constraints.Integer](ctx context.Context,
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[T], length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, isnull := source.GetValue(uint64(i))
		if isnull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := rs.Append(T(v), false); err != nil {
				return err
			}
		}
	}
	return nil
}

// yearToFloat converts YEAR to float types
func yearToFloat[T constraints.Float](ctx context.Context,
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[T], length int, selectList *FunctionSelectList) error {
	for i := 0; i < length; i++ {
		v, isnull := source.GetValue(uint64(i))
		if isnull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
		} else {
			if err := rs.Append(T(v), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func yearToDecimal64(
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[types.Decimal64], length int, selectList *FunctionSelectList) error {
	toType := rs.GetType()
	var dft types.Decimal64
	for i := 0; i < length; i++ {
		v, isnull := source.GetValue(uint64(i))
		if isnull {
			if err := rs.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDecimal64(strconv.FormatUint(uint64(v), 10), toType.Width, toType.Scale)
			if err != nil {
				return err
			}
			if err = rs.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func yearToDecimal128(
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[types.Decimal128], length int, selectList *FunctionSelectList) error {
	toType := rs.GetType()
	var dft types.Decimal128
	for i := 0; i < length; i++ {
		v, isnull := source.GetValue(uint64(i))
		if isnull {
			if err := rs.Append(dft, true); err != nil {
				return err
			}
		} else {
			result, err := types.ParseDecimal128(strconv.FormatUint(uint64(v), 10), toType.Width, toType.Scale)
			if err != nil {
				return err
			}
			if err = rs.Append(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// yearToStr converts YEAR to string types
func yearToStr(ctx context.Context,
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[types.Varlena], length int, toType types.Type, strictStringWidth ...bool) error {
	for i := 0; i < length; i++ {
		v, isnull := source.GetValue(uint64(i))
		if isnull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			result := []byte(v.String())
			result = truncateCastBytesResult(result, toType, strictStringWidth...)
			if len(result) > int(toType.Width) && toType.Oid != types.T_text && toType.Oid != types.T_blob && toType.Oid != types.T_datalink {
				return formatDataTruncationError(ctx, source.GetSourceVector(), toType, fmt.Sprintf(
					"%v is larger than Dest length %v", v, toType.Width), assignmentCast(strictStringWidth))
			}
			if err := rs.AppendBytes(result, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// yearToNull returns NULL for all values when casting YEAR to date/time types.
// This matches MySQL behavior where CAST(year_value AS DATE/DATETIME/TIMESTAMP/TIME) returns NULL.
func yearToNull[T types.FixedSizeT](
	source vector.FunctionParameterWrapper[types.MoYear],
	rs *vector.FunctionResult[T], length int) error {
	var zero T
	for i := 0; i < length; i++ {
		// Always append NULL, regardless of source value
		if err := rs.Append(zero, true); err != nil {
			return err
		}
	}
	return nil
}

// castToYear owns scalar YEAR conversion. Temporal sources continue through
// their existing date and timestamp converters.
func castToYear(proc *process.Process, from *vector.Vector, result vector.FunctionResultWrapper,
	length int, selectList *FunctionSelectList, mode castMode) (bool, error) {
	rs := vector.MustFunctionResult[types.MoYear](result)
	switch from.GetType().Oid {
	case types.T_int8:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[int8](from), rs, length, selectList, mode)
	case types.T_int16:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[int16](from), rs, length, selectList, mode)
	case types.T_int32:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[int32](from), rs, length, selectList, mode)
	case types.T_int64:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[int64](from), rs, length, selectList, mode)
	case types.T_uint8:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[uint8](from), rs, length, selectList, mode)
	case types.T_uint16:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[uint16](from), rs, length, selectList, mode)
	case types.T_uint32:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[uint32](from), rs, length, selectList, mode)
	case types.T_uint64, types.T_bit:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[uint64](from), rs, length, selectList, mode)
	case types.T_enum:
		return true, integerToYear(proc, vector.GenerateFunctionFixedTypeParameter[types.Enum](from), rs, length, selectList, mode)
	case types.T_float32:
		return true, floatToYear(proc, vector.GenerateFunctionFixedTypeParameter[float32](from), rs, length, selectList, mode)
	case types.T_float64:
		return true, floatToYear(proc, vector.GenerateFunctionFixedTypeParameter[float64](from), rs, length, selectList, mode)
	case types.T_decimal64:
		return true, decimalToYear(proc, vector.GenerateFunctionFixedTypeParameter[types.Decimal64](from), rs, length, selectList, mode)
	case types.T_decimal128:
		return true, decimalToYear(proc, vector.GenerateFunctionFixedTypeParameter[types.Decimal128](from), rs, length, selectList, mode)
	case types.T_decimal256:
		return true, decimalToYear(proc, vector.GenerateFunctionFixedTypeParameter[types.Decimal256](from), rs, length, selectList, mode)
	case types.T_char, types.T_varchar, types.T_text:
		return true, strToYear(proc, vector.GenerateFunctionStrParameter(from), rs, length, selectList, mode)
	default:
		return false, nil
	}
}

// appendInvalidYear distinguishes an ordinary expression CAST from a write.
// The warning batch is attempt-owned and formats details only if retained.
func appendInvalidYear(proc *process.Process, rs *vector.FunctionResult[types.MoYear],
	mode castMode, value any, warningCode uint16) error {
	switch mode {
	case castModeAssignment, castModeAssignmentIgnore:
		if proc != nil {
			if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
				warnings.AddWarning(warningCode, func() string {
					return fmt.Sprintf("Invalid YEAR value %q", process.BoundWarningMessage(fmt.Sprint(value)))
				})
			}
		}
		return rs.Append(0, false)
	case castModeStrictStringWidth:
		ctx := context.Background()
		if proc != nil && proc.Ctx != nil {
			ctx = proc.Ctx
		}
		return moerr.NewOutOfRangef(ctx, "YEAR", "value %q", fmt.Sprint(value))
	default:
		return rs.Append(0, true)
	}
}

func integerToYear[T constraints.Integer](proc *process.Process, source vector.FunctionParameterWrapper[T],
	rs *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList, mode castMode) error {
	skipRows := selectList != nil && (selectList.IgnoreAllRow() || !selectList.ShouldEvalAllRow())
	for i := uint64(0); i < uint64(length); i++ {
		value, null := source.GetValue(i)
		if null || (skipRows && functionRowSkipped(selectList, i)) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		year, err := types.ParseMoYearFromInt(int64(value))
		if err != nil {
			if err = appendInvalidYear(proc, rs, mode, value, moerr.ER_WARN_DATA_OUT_OF_RANGE); err != nil {
				return err
			}
		} else if err = rs.Append(year, false); err != nil {
			return err
		}
	}
	return nil
}

// yearFloatInRange bounds the input before converting it to int64. Ordered
// comparisons reject NaN; ParseMoYearFromInt validates the rounded year.
func yearFloatInRange(value float64) bool {
	return value >= -0.5 && value <= float64(types.MaxYearValue)+0.5
}

func floatToYear[T constraints.Float](proc *process.Process, source vector.FunctionParameterWrapper[T],
	rs *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList, mode castMode) error {
	skipRows := selectList != nil && (selectList.IgnoreAllRow() || !selectList.ShouldEvalAllRow())
	for i := uint64(0); i < uint64(length); i++ {
		value, null := source.GetValue(i)
		if null || (skipRows && functionRowSkipped(selectList, i)) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		n := float64(value)
		if !yearFloatInRange(n) {
			if err := appendInvalidYear(proc, rs, mode, value, moerr.ER_WARN_DATA_OUT_OF_RANGE); err != nil {
				return err
			}
			continue
		}
		year, err := types.ParseMoYearFromInt(int64(math.Round(n)))
		if err != nil {
			if err = appendInvalidYear(proc, rs, mode, value, moerr.ER_WARN_DATA_OUT_OF_RANGE); err != nil {
				return err
			}
		} else if err = rs.Append(year, false); err != nil {
			return err
		}
	}
	return nil
}

type yearDecimal[T any] interface {
	types.Decimal64 | types.Decimal128 | types.Decimal256
	Scale(int32) (T, error)
	Format(int32) string
}

func decimalToYear[T yearDecimal[T]](proc *process.Process, source vector.FunctionParameterWrapper[T],
	rs *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList, mode castMode) error {
	scale := source.GetType().Scale
	skipRows := selectList != nil && (selectList.IgnoreAllRow() || !selectList.ShouldEvalAllRow())
	for i := uint64(0); i < uint64(length); i++ {
		value, null := source.GetValue(i)
		if null || (skipRows && functionRowSkipped(selectList, i)) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		rounded, err := value.Scale(-scale)
		if err != nil {
			return err
		}
		n, err := strconv.ParseInt(rounded.Format(0), 10, 64)
		if err == nil {
			var year types.MoYear
			year, err = types.ParseMoYearFromInt(n)
			if err == nil {
				if err = rs.Append(year, false); err != nil {
					return err
				}
				continue
			}
		}
		if err = appendInvalidYear(proc, rs, mode, value.Format(scale), moerr.ER_WARN_DATA_OUT_OF_RANGE); err != nil {
			return err
		}
	}
	return nil
}

func strToYear(proc *process.Process, source vector.FunctionParameterWrapper[types.Varlena],
	rs *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList, mode castMode) error {
	kind := source.GetSourceVector().GetPrepareParamKind()
	if kind > vector.PrepareParamTemporal && !kind.IsTemporal() {
		return moerr.NewInternalErrorNoCtxf("unsupported prepared YEAR input kind %d", kind)
	}
	skipRows := selectList != nil && (selectList.IgnoreAllRow() || !selectList.ShouldEvalAllRow())
	for i := uint64(0); i < uint64(length); i++ {
		value, null := source.GetStrValue(i)
		if null || (skipRows && functionRowSkipped(selectList, i)) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		// The source is read synchronously; retained diagnostics copy their text.
		text := strings.TrimSpace(convertByteSliceToString(value))
		var year types.MoYear
		var err error
		if kind.IsString() {
			year, err = types.ParseMoYear(text)
		} else {
			year, err = preparedValueToYear(text, kind)
		}
		if err != nil {
			code := moerr.ER_WARN_DATA_OUT_OF_RANGE
			if _, parseErr := strconv.ParseInt(text, 10, 64); kind.IsString() && parseErr != nil && !errors.Is(parseErr, strconv.ErrRange) {
				code = moerr.ER_TRUNCATED_WRONG_VALUE_FOR_FIELD
			}
			if err = appendInvalidYear(proc, rs, mode, text, code); err != nil {
				return err
			}
		} else if err = rs.Append(year, false); err != nil {
			return err
		}
	}
	return nil
}

// Prepared numeric inputs use a text vector for transport. Recover their
// numeric category before applying YEAR rules (notably numeric 0 versus '0').
func preparedValueToYear(input string, kind vector.PrepareParamKind) (types.MoYear, error) {
	var n int64
	var err error
	switch kind {
	case vector.PrepareParamInteger:
		n, err = strconv.ParseInt(input, 10, 64)
	case vector.PrepareParamFloat, vector.PrepareParamFloat32:
		value, parseErr := parsePreparedFloat(input, kind)
		if parseErr != nil {
			return 0, parseErr
		}
		if !yearFloatInRange(value) {
			return 0, moerr.NewInvalidInputNoCtx("YEAR value out of range")
		}
		n = int64(math.Round(value))
	case vector.PrepareParamDecimal:
		var value big.Rat
		if _, ok := value.SetString(input); !ok {
			err = moerr.NewInvalidInputNoCtx("invalid YEAR decimal")
		} else {
			var quotient, remainder big.Int
			quotient.QuoRem(value.Num(), value.Denom(), &remainder)
			if remainder.Abs(&remainder).Lsh(&remainder, 1).Cmp(value.Denom()) >= 0 {
				if value.Sign() < 0 {
					quotient.Sub(&quotient, big.NewInt(1))
				} else {
					quotient.Add(&quotient, big.NewInt(1))
				}
			}
			if !quotient.IsInt64() {
				err = moerr.NewInvalidInputNoCtx("YEAR value out of range")
			} else {
				n = quotient.Int64()
			}
		}
	case vector.PrepareParamBoolean:
		var value bool
		value, err = strconv.ParseBool(input)
		if value {
			n = 1
		}
	default:
		return 0, moerr.NewInternalErrorNoCtxf("unsupported prepared YEAR input kind %d", kind)
	}
	if err != nil {
		return 0, err
	}
	return types.ParseMoYearFromInt(n)
}

// dateToYear converts Date to Year by extracting the year component
func dateToYear(
	from vector.FunctionParameterWrapper[types.Date],
	to *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			year := types.MoYear(v.Year())
			if err := to.Append(year, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// datetimeToYear converts Datetime to Year by extracting the year component
func datetimeToYear(
	from vector.FunctionParameterWrapper[types.Datetime],
	to *vector.FunctionResult[types.MoYear], length int, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			year := types.MoYear(v.Year())
			if err := to.Append(year, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// timestampToYear converts Timestamp to Year by extracting the year component
func timestampToYear(
	from vector.FunctionParameterWrapper[types.Timestamp],
	to *vector.FunctionResult[types.MoYear], length int, zone *time.Location, selectList *FunctionSelectList) error {
	var i uint64
	l := uint64(length)
	for i = 0; i < l; i++ {
		v, null := from.GetValue(i)
		if null {
			if err := to.Append(0, true); err != nil {
				return err
			}
		} else {
			dt := v.ToDatetime(zone)
			year := types.MoYear(dt.Year())
			if err := to.Append(year, false); err != nil {
				return err
			}
		}
	}
	return nil
}
