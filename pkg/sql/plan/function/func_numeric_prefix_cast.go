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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// NumericPrefixCastOverload is internal to exact comparisons. Ordinary
// string casts and explicit CAST keep their existing conversion rules.
const NumericPrefixCastOverload int32 = 12

func numericPrefixComparisonCast(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process,
	length int, selection *FunctionSelectList,
) error {
	if len(parameters) != 2 || !parameters[0].GetType().Oid.IsMySQLString() {
		return moerr.NewInternalErrorNoCtx("expected a string and a decimal comparison target")
	}
	target := *parameters[1].GetType()
	if target.Scale > 0 && target.Width > target.Scale {
		switch target.Oid {
		case types.T_decimal128:
			return opUnaryStrToFixedWithErrorCheck(parameters, result, proc, length, func(s string) (types.Decimal128, error) {
				digits, shift := decimalComparisonKey(s, target)
				return types.ParseDecimal128(digits, target.Width, shift)
			}, selection)
		case types.T_decimal256:
			return opUnaryStrToFixedWithErrorCheck(parameters, result, proc, length, func(s string) (types.Decimal256, error) {
				digits, shift := decimalComparisonKey(s, target)
				return types.ParseDecimal256(digits, target.Width, shift)
			}, selection)
		}
	}
	return moerr.NewInternalErrorNoCtx("invalid decimal comparison target")
}

// The binder reserves one extra digit at each end of the other operand's
// domain. All its coefficients are multiples of ten. Keep a nonzero last
// digit for any fractional remainder, and saturate beyond the domain.
// Neither rounding to an integer nor a DOUBLE conversion preserves order.
// The returned coefficient is digits * 10^shift, with no negative scale.
func decimalComparisonKey(input string, target types.Type) (digits string, shift int32) {
	digits, power, negative := decimalPrefixParts(input, int64(len(input))+int64(target.Width))
	if digits == "" {
		return "0", 0
	}
	n := int64(len(digits)) + power + int64(target.Scale)
	switch {
	case n >= int64(target.Width):
		digits, shift = "1", target.Width-1
	case n <= 0:
		digits = "1"
	case n < int64(len(digits)):
		if digits[n-1] == '0' && strings.Trim(digits[n:], "0") != "" {
			digits = digits[:n-1] + "1"
		} else {
			digits = digits[:n]
		}
	default:
		shift = int32(n - int64(len(digits)))
	}
	if negative {
		digits = "-" + digits
	}
	return digits, shift
}
