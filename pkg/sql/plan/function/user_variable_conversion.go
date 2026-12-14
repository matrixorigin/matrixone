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
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// CoerceUserVariableNumber converts a current value to the type captured when
// a statement was prepared. User-variable string conversion consumes a
// numeric prefix; a numeric source is rounded when converted to an integer.
func CoerceUserVariableNumber(value any, source vector.PrepareParamKind, target types.Type) (string, error) {
	input := userVariableNumberText(value, source)
	switch target.Oid {
	case types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_year:
		if source.IsString() {
			input = leadingDecimalIntegerPrefix(input)
			if input == "" {
				input = "0"
			}
		} else if source == vector.PrepareParamFloat || source == vector.PrepareParamFloat32 {
			number, err := strconv.ParseFloat(input, 64)
			if err != nil {
				return "", err
			}
			input = strconv.FormatFloat(math.Round(number), 'f', 0, 64)
		} else if source == vector.PrepareParamDecimal {
			number, scale, err := types.Parse256(input)
			if err != nil {
				return "", err
			}
			input = number.Round(scale, 0, true).Format(0)
		}
		signed := target.Oid == types.T_int8 || target.Oid == types.T_int16 || target.Oid == types.T_int32 || target.Oid == types.T_int64
		bits := int(target.Size * 8)
		if bits == 0 || bits > 64 {
			bits = 64
		}
		if signed {
			number, err := parseSignedExplicitCastString(input, bits, nil)
			return strconv.FormatInt(number, 10), err
		}
		number, err := parseUnsignedExplicitCastString(input, bits, nil)
		return strconv.FormatUint(number, 10), err
	case types.T_float32, types.T_float64:
		if source.IsString() {
			prefix, _, ok := scanDecimalFloatPrefix(input)
			if !ok {
				return "0", nil
			}
			input = prefix
		}
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		if !source.IsString() {
			if _, _, ok := scanDecimalFloatPrefix(input); !ok {
				return input, nil
			}
		}
		var width, scale int64
		input, width, scale = userVariableDecimalNumber(input)
		if width > 76 || scale > 76 {
			// Do not silently round a value that the engine cannot represent.
			return "", moerr.NewOutOfRangeNoCtxf("DECIMAL", "prepared user variable")
		}
	case types.T_bool:
		if source == vector.PrepareParamBoolean {
			return strconv.FormatBool(input == "1"), nil
		}
		prefix, _, ok := scanDecimalFloatPrefix(input)
		if !ok {
			return "false", nil
		}
		number, err := strconv.ParseFloat(prefix, 64)
		return strconv.FormatBool(number != 0), err
	}
	return input, nil
}

func userVariableNumberText(value any, source vector.PrepareParamKind) string {
	var input string
	if bytes, ok := value.([]byte); ok {
		input = string(bytes)
	} else {
		input = fmt.Sprint(value)
	}
	if source == vector.PrepareParamBoolean {
		if input == "true" {
			return "1"
		}
		return "0"
	}
	return input
}

// UserVariableDecimalType determines the storage needed by the current value
// of a variable whose prepared expression has a decimal domain. The domain is
// fixed at PREPARE, but the value's precision and scale are not. This examines
// the same numeric prefix as conversion without evaluating it, so an unused
// expression cannot fail or emit diagnostics during planning.
func UserVariableDecimalType(value any, source vector.PrepareParamKind) types.Type {
	_, width, scale := userVariableDecimalNumber(userVariableNumberText(value, source))
	width = min(int64(76), width)
	scale = min(int64(76), scale)
	if width <= 18 {
		return types.New(types.T_decimal64, 18, int32(scale))
	}
	if width <= 38 {
		return types.New(types.T_decimal128, 38, int32(scale))
	}
	return types.New(types.T_decimal256, 76, int32(scale))
}

// userVariableDecimalNumber converts the accepted prefix to an exact
// significand and exponent. Removing leading zeroes avoids exhausting the
// parser's fixed digit budget before it reaches the actual value.
func userVariableDecimalNumber(input string) (string, int64, int64) {
	prefix, _, ok := scanDecimalFloatPrefix(input)
	if !ok {
		return "0", 1, 0
	}
	mantissa := prefix
	exponent := int64(0)
	if i := strings.IndexAny(prefix, "eE"); i >= 0 {
		mantissa = prefix[:i]
		exp, err := strconv.ParseInt(prefix[i+1:], 10, 32)
		if err != nil {
			if strings.HasPrefix(prefix[i+1:], "-") {
				exp = -1000
			} else {
				exp = 1000
			}
		}
		exponent = max(-1000, min(1000, exp))
	}
	negative := strings.HasPrefix(mantissa, "-")
	mantissa = strings.TrimPrefix(strings.TrimPrefix(mantissa, "+"), "-")
	fractional := int64(0)
	if point := strings.IndexByte(mantissa, '.'); point >= 0 {
		fractional = int64(len(mantissa) - point - 1)
		mantissa = mantissa[:point] + mantissa[point+1:]
	}
	mantissa = strings.TrimLeft(mantissa, "0")
	scale := max(int64(0), fractional-exponent)
	if mantissa == "" {
		return "0", max(int64(1), min(int64(76), scale)), min(int64(76), scale)
	}
	digits := int64(len(mantissa))
	if exponent > fractional {
		digits += exponent - fractional
	}
	if negative {
		mantissa = "-" + mantissa
	}
	return mantissa + "e" + strconv.FormatInt(exponent-fractional, 10), max(digits, scale), scale
}
