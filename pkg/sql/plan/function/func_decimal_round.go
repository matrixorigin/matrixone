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
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type decimalRoundingMode uint8

const (
	decimalRoundNearest decimalRoundingMode = iota
	decimalRoundTruncate
	decimalRoundCeil
	decimalRoundFloor
)

var (
	decimal256Pow10     [77]types.Decimal256
	decimal256HalfPow10 [78]types.Decimal256
)

func init() {
	decimal256Pow10[0] = types.Decimal256{B0_63: 1}
	ten := types.Decimal256{B0_63: 10}
	five := types.Decimal256{B0_63: 5}
	for i := 1; i < len(decimal256Pow10); i++ {
		decimal256Pow10[i], _ = decimal256Pow10[i-1].Mul256(ten)
		decimal256HalfPow10[i], _ = decimal256Pow10[i-1].Mul256(five)
	}
	decimal256HalfPow10[77], _ = decimal256Pow10[76].Mul256(five)
}

func decimalMathMulti[T, R types.Decimal64 | types.Decimal128 | types.Decimal256](
	funcName string,
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	cb func(T, int64) (R, error),
	selectList *FunctionSelectList,
) error {
	digits := int64(0)
	if len(ivecs) > 1 {
		if ivecs[1].IsConstNull() || !ivecs[1].IsConst() {
			return moerr.NewInvalidArg(proc.Ctx, fmt.Sprintf("the second argument of the %s", funcName), "not const")
		}
		digits = vector.MustFixedColWithTypeCheck[int64](ivecs[1])[0]
	}

	return opUnaryFixedToFixedWithErrorCheck[T, R](ivecs, result, proc, length, func(x T) (R, error) {
		return cb(x, digits)
	}, selectList)
}

// roundDecimal256Value performs single-step exact decimal rounding for all
// decimal families (Decimal64/128/256) and verifies that every non-zero output
// fits within the advertised (dstWidth, dstScale) domain without silent carry
// or negative-digits clamping corruption.
func roundDecimal256Value(
	ctx context.Context,
	funcName string,
	typeName string,
	maxFamilyDigits int32,
	x types.Decimal256,
	srcScale int32,
	dstWidth int32,
	dstScale int32,
	digits int64,
	mode decimalRoundingMode,
) (types.Decimal256, error) {
	if x == (types.Decimal256{}) {
		return x, nil
	}
	if dstWidth <= 0 || dstWidth > maxFamilyDigits {
		dstWidth = maxFamilyDigits
	}

	neg := x.Sign()
	mag := x
	if neg {
		mag = mag.Minus()
	}
	if digits >= int64(srcScale) {
		if dstScale != srcScale || mag.Compare(decimal256Pow10[dstWidth]) >= 0 {
			return types.Decimal256{}, moerr.NewOutOfRangef(ctx, typeName, "%s(%s(%d,%v),%v)", funcName, typeName, dstWidth, srcScale, digits)
		}
		return x, nil
	}

	// Avoid int64 overflow when computing k = srcScale - digits: if
	// digits < srcScale - 77, then 10^k > 10^77 > 2^255 >= |x|, so the
	// quotient is 0 and the remainder is the full non-zero magnitude.
	var q types.Decimal256
	var remNonZero bool
	var roundUp bool
	if digits < int64(srcScale)-77 {
		remNonZero = true
	} else {
		k := int(int64(srcScale) - digits)
		if k == 77 {
			remNonZero = true
			roundUp = mag.Compare(decimal256HalfPow10[77]) >= 0
		} else {
			div := decimal256Pow10[k]
			var rem types.Decimal256
			q, rem, _ = mag.Div256TruncQuoRem(div)
			if mode != decimalRoundTruncate {
				remNonZero = rem != (types.Decimal256{})
				if remNonZero && mode == decimalRoundNearest {
					roundUp = rem.Compare(decimal256HalfPow10[k]) >= 0
				}
			}
		}
	}

	switch mode {
	case decimalRoundNearest:
		if roundUp {
			q, _ = q.Add256(types.Decimal256{B0_63: 1})
		}
	case decimalRoundCeil:
		if remNonZero && !neg {
			q, _ = q.Add256(types.Decimal256{B0_63: 1})
		}
	case decimalRoundFloor:
		if remNonZero && neg {
			q, _ = q.Add256(types.Decimal256{B0_63: 1})
		}
	}

	if q == (types.Decimal256{}) {
		return types.Decimal256{}, nil
	}

	if digits <= int64(dstScale)-int64(dstWidth) || digits > int64(dstScale) {
		return types.Decimal256{}, moerr.NewOutOfRangef(ctx, typeName, "%s(%s(%d,%v),%v)", funcName, typeName, dstWidth, srcScale, digits)
	}
	outMag, err := q.Scale(int32(int64(dstScale) - digits))
	if err != nil || outMag.Compare(decimal256Pow10[dstWidth]) >= 0 {
		return types.Decimal256{}, moerr.NewOutOfRangef(ctx, typeName, "%s(%s(%d,%v),%v)", funcName, typeName, dstWidth, srcScale, digits)
	}
	if neg {
		return outMag.Minus(), nil
	}
	return outMag, nil
}

func evalDecimal64Rounding(
	funcName string,
	mode decimalRoundingMode,
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) error {
	srcScale := ivecs[0].GetType().Scale
	dstType := result.GetResultVector().GetType()
	// A bound position can require a wider result at the original scale.
	// Select the output once per vector and keep reading the input in place.
	if dstType.Oid == types.T_decimal128 {
		return decimalMathMulti(funcName, ivecs, result, proc, length, func(x types.Decimal64, digits int64) (types.Decimal128, error) {
			r, err := roundDecimal256Value(proc.Ctx, funcName, "decimal128", 38, types.Decimal256FromInt64(int64(x)), srcScale, dstType.Width, dstType.Scale, digits, mode)
			return types.Decimal128{B0_63: r.B0_63, B64_127: r.B64_127}, err
		}, selectList)
	}
	return decimalMathMulti(funcName, ivecs, result, proc, length, func(x types.Decimal64, digits int64) (types.Decimal64, error) {
		r, err := roundDecimal256Value(proc.Ctx, funcName, "decimal64", 18, types.Decimal256FromInt64(int64(x)), srcScale, dstType.Width, dstType.Scale, digits, mode)
		if err != nil {
			return 0, err
		}
		return types.Decimal64(r.B0_63), nil
	}, selectList)
}

func evalDecimal128Rounding(
	funcName string,
	mode decimalRoundingMode,
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) error {
	srcScale := ivecs[0].GetType().Scale
	dstType := result.GetResultVector().GetType()
	if dstType.Oid == types.T_decimal256 {
		return decimalMathMulti(funcName, ivecs, result, proc, length, func(x types.Decimal128, digits int64) (types.Decimal256, error) {
			return roundDecimal256Value(proc.Ctx, funcName, "decimal256", 76, types.Decimal256FromDecimal128(x), srcScale, dstType.Width, dstType.Scale, digits, mode)
		}, selectList)
	}
	return decimalMathMulti(funcName, ivecs, result, proc, length, func(x types.Decimal128, digits int64) (types.Decimal128, error) {
		r, err := roundDecimal256Value(proc.Ctx, funcName, "decimal128", 38, types.Decimal256FromDecimal128(x), srcScale, dstType.Width, dstType.Scale, digits, mode)
		if err != nil {
			return types.Decimal128{}, err
		}
		return types.Decimal128{B0_63: r.B0_63, B64_127: r.B64_127}, nil
	}, selectList)
}

func evalDecimal256Rounding(
	funcName string,
	mode decimalRoundingMode,
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) error {
	srcScale := ivecs[0].GetType().Scale
	dstType := result.GetResultVector().GetType()
	return decimalMathMulti(funcName, ivecs, result, proc, length, func(x types.Decimal256, digits int64) (types.Decimal256, error) {
		return roundDecimal256Value(proc.Ctx, funcName, "decimal256", 76, x, srcScale, dstType.Width, dstType.Scale, digits, mode)
	}, selectList)
}
