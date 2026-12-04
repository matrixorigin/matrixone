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

package function

import (
	"math"
	"math/big"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// QueryPublicationDivideOverload is reached only by a frozen QUERY binding.
// The plan result carries the author's precision; consumer SQL mode is unused.
const QueryPublicationDivideOverload = 2

// DecimalIntegerDivUnsignedOverload decodes the public Decimal256 DIV
// overload registered on main. The ordinary 4.2 SQL binder still uses slot 0.
const DecimalIntegerDivUnsignedOverload = 1

// QueryPublicationIntegerDivideOverload binds exact DIV independently of the
// consumer's mode. The result plan chooses signed or unsigned BIGINT.
const QueryPublicationIntegerDivideOverload = 2

func decimalIntegerDivUnsignedFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return decimalIntegerQuotients(parameters, result, proc, length, selectList,
		(*big.Int).IsUint64, (*big.Int).Uint64, "BIGINT UNSIGNED", "", checkDivisionByZeroBehavior(proc, selectList))
}

func queryPublicationNullIfZero(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	switch parameters[0].GetType().Oid {
	case types.T_bool:
		return queryPublicationNullZeros[bool](parameters[0], result, length, selectList)
	case types.T_int8:
		return queryPublicationNullZeros[int8](parameters[0], result, length, selectList)
	case types.T_uint8:
		return queryPublicationNullZeros[uint8](parameters[0], result, length, selectList)
	case types.T_int16:
		return queryPublicationNullZeros[int16](parameters[0], result, length, selectList)
	case types.T_uint16:
		return queryPublicationNullZeros[uint16](parameters[0], result, length, selectList)
	case types.T_year:
		return queryPublicationNullZeros[types.MoYear](parameters[0], result, length, selectList)
	case types.T_int32:
		return queryPublicationNullZeros[int32](parameters[0], result, length, selectList)
	case types.T_uint32:
		return queryPublicationNullZeros[uint32](parameters[0], result, length, selectList)
	case types.T_int64:
		return queryPublicationNullZeros[int64](parameters[0], result, length, selectList)
	case types.T_uint64, types.T_bit:
		return queryPublicationNullZeros[uint64](parameters[0], result, length, selectList)
	case types.T_decimal64:
		return queryPublicationNullZeros[types.Decimal64](parameters[0], result, length, selectList)
	case types.T_float32:
		return queryPublicationNullZeros[float32](parameters[0], result, length, selectList)
	case types.T_float64:
		return queryPublicationNullZeros[float64](parameters[0], result, length, selectList)
	case types.T_decimal128:
		return queryPublicationNullZeros[types.Decimal128](parameters[0], result, length, selectList)
	case types.T_decimal256:
		return queryPublicationNullZeros[types.Decimal256](parameters[0], result, length, selectList)
	default:
		return moerr.NewNotSupported(proc.Ctx, "query publication divisor type")
	}
}

type queryPublicationDivisor interface {
	bool | int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64 | float32 | float64 | types.MoYear | types.Decimal64 | types.Decimal128 | types.Decimal256
}

func queryPublicationNullZeros[T queryPublicationDivisor](
	input *vector.Vector, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList,
) error {
	values := vector.GenerateFunctionFixedTypeParameter[T](input)
	out := vector.MustFunctionResult[T](result)
	ignoreAll := selectList.IgnoreAllRow()
	var zero T
	for i := uint64(0); i < uint64(length); i++ {
		v, null := values.GetValue(i)
		if err := out.Append(v, ignoreAll || null || v == zero || selectList.Contains(i)); err != nil {
			return err
		}
	}
	return nil
}

func queryPublicationIntegerDivide(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	left, right := parameters[0].GetType().Oid, parameters[1].GetType().Oid
	switch {
	case left == types.T_uint64 && right == types.T_int64:
		return queryPublicationIntegralQuotients[uint64, int64](parameters, result, proc, length, selectList, math.MaxInt64, false)
	case left == types.T_int64 && right == types.T_uint64:
		// The main branch's signed/unsigned route represents the quotient
		// in a signed decimal first, so it can return MinInt64 exactly.
		return queryPublicationIntegralQuotients[int64, uint64](parameters, result, proc, length, selectList, uint64(math.MaxInt64)+1, true)
	case left == types.T_uint64 && right == types.T_uint64:
		return queryPublicationIntegralQuotients[uint64, uint64](parameters, result, proc, length, selectList, math.MaxInt64, false)
	case left == types.T_int64 && right == types.T_int64:
		return queryPublicationIntegralQuotients[int64, int64](parameters, result, proc, length, selectList, math.MaxInt64, true)
	}
	if result.GetResultVector().GetType().Oid == types.T_uint64 {
		return decimalIntegerQuotients(parameters, result, proc, length, selectList,
			(*big.Int).IsUint64, (*big.Int).Uint64, "BIGINT UNSIGNED", "query publication integer quotient", false)
	}
	return decimalIntegerQuotients(parameters, result, proc, length, selectList,
		(*big.Int).IsInt64, (*big.Int).Int64, "BIGINT", "query publication integer quotient", false)
}

func queryPublicationIntegralQuotients[L int64 | uint64, R int64 | uint64](
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process,
	length int, selectList *FunctionSelectList, negativeLimit uint64, allowNegative bool,
) error {
	left := vector.GenerateFunctionFixedTypeParameter[L](parameters[0])
	right := vector.GenerateFunctionFixedTypeParameter[R](parameters[1])
	out := vector.MustFunctionResult[int64](result)
	ignoreAll := selectList.IgnoreAllRow()
	for i := uint64(0); i < uint64(length); i++ {
		x, xn := left.GetValue(i)
		y, yn := right.GetValue(i)
		if ignoreAll || xn || yn || y == 0 || selectList.Contains(i) {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		a, aNegative := queryPublicationMagnitude(x)
		b, bNegative := queryPublicationMagnitude(y)
		quotient := a / b
		negative := aNegative != bNegative && quotient != 0
		limit := uint64(math.MaxInt64)
		if negative {
			limit = negativeLimit
		}
		if quotient > limit || (negative && !allowNegative) {
			return moerr.NewOutOfRange(proc.Ctx, "BIGINT", "query publication integer quotient")
		}
		if negative {
			quotient = 0 - quotient
		}
		if err := out.Append(int64(quotient), false); err != nil {
			return err
		}
	}
	return nil
}

func queryPublicationMagnitude[T int64 | uint64](v T) (uint64, bool) {
	if v < 0 {
		// Add before negating to preserve the magnitude of MinInt64.
		return uint64(-(v + 1)) + 1, true
	}
	return uint64(v), false
}

func decimalIntegerQuotients[T int64 | uint64](
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList,
	fits func(*big.Int) bool, value func(*big.Int) T, name, overflowDetail string, errorOnZero bool,
) error {
	left := vector.GenerateFunctionFixedTypeParameter[types.Decimal256](parameters[0])
	right := vector.GenerateFunctionFixedTypeParameter[types.Decimal256](parameters[1])
	out := vector.MustFunctionResult[T](result)
	shift := parameters[1].GetType().Scale - parameters[0].GetType().Scale
	var a, b, quotient big.Int
	power := queryPublicationDecimalPower(shift)
	ignoreAll := selectList.IgnoreAllRow()
	for i := uint64(0); i < uint64(length); i++ {
		x, xn := left.GetValue(i)
		y, yn := right.GetValue(i)
		masked := ignoreAll || xn || yn || selectList.Contains(i)
		zero := d256IsZero(y)
		if !masked && zero && errorOnZero {
			return moerr.NewDivByZeroNoCtx()
		}
		if masked || zero {
			if err := out.Append(0, true); err != nil {
				return err
			}
			continue
		}
		a.SetString(x.Format(0), 10)
		b.SetString(y.Format(0), 10)
		if shift < 0 {
			b.Mul(&b, &power)
		} else {
			a.Mul(&a, &power)
		}
		quotient.Quo(&a, &b)
		if !fits(&quotient) {
			return moerr.NewOutOfRange(proc.Ctx, name, overflowDetail)
		}
		if err := out.Append(value(&quotient), false); err != nil {
			return err
		}
	}
	return nil
}

func queryPublicationDecimalPower(exponent int32) big.Int {
	var power, n, base big.Int
	base.SetInt64(10)
	n.SetInt64(int64(exponent))
	n.Abs(&n)
	power.Exp(&base, &n, nil)
	return power
}

func queryPublicationDivide(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	output := result.GetResultVector().GetType()
	left, right := parameters[0].GetType(), parameters[1].GetType()
	adjustment := output.Scale - left.Scale + right.Scale
	if output.Oid == types.T_decimal128 && adjustment >= 0 && left.Width+adjustment <= 38 {
		kernel := func(a, b, out []types.Decimal128, sa, sb int32, n *nulls.Nulls) error {
			return d128DivAtScale(a, b, out, sa, sb, output.Scale, n, false)
		}
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, kernel, selectList)
	}
	if output.Oid == types.T_decimal256 {
		return queryPublicationDivideWide(parameters, result, proc, length, selectList,
			func(x types.Decimal256) string { return x.Format(0) }, types.ParseDecimal256)
	}
	return queryPublicationDivideWide(parameters, result, proc, length, selectList,
		func(x types.Decimal128) string { return x.Format(0) }, types.ParseDecimal128)
}

// Scaled intermediates can exceed their stored Decimal domain even when the
// final quotient fits. Perform one exact division and one half-up rounding.
func queryPublicationDivideWide[T types.Decimal128 | types.Decimal256](parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int, selectList *FunctionSelectList,
	integerText func(T) string, parse func(string, int32, int32) (T, error)) error {
	x := vector.GenerateFunctionFixedTypeParameter[T](parameters[0])
	y := vector.GenerateFunctionFixedTypeParameter[T](parameters[1])
	out := vector.MustFunctionResult[T](result)
	target := out.GetResultVector().GetType()
	shift := target.Scale - parameters[0].GetType().Scale + parameters[1].GetType().Scale
	var one big.Int
	one.SetInt64(1)
	power := queryPublicationDecimalPower(shift)
	bound := queryPublicationDecimalPower(target.Width)
	applyShift := func(a, b *big.Int) { a.Mul(a, &power) }
	if shift < 0 {
		applyShift = func(a, b *big.Int) { b.Mul(b, &power) }
	}
	var a, b, q, rem big.Int
	var empty T
	ignoreAll := selectList.IgnoreAllRow()
	for i := uint64(0); i < uint64(n); i++ {
		av, an := x.GetValue(i)
		bv, bn := y.GetValue(i)
		if ignoreAll || an || bn || bv == empty || selectList.Contains(i) {
			if err := out.Append(empty, true); err != nil {
				return err
			}
			continue
		}
		a.SetString(integerText(av), 10)
		b.SetString(integerText(bv), 10)
		negative := a.Sign() != b.Sign() && a.Sign() != 0
		a.Abs(&a)
		b.Abs(&b)
		applyShift(&a, &b)
		q.QuoRem(&a, &b, &rem)
		rem.Lsh(&rem, 1)
		if rem.Cmp(&b) >= 0 {
			q.Add(&q, &one)
		}
		if q.Cmp(&bound) >= 0 {
			return moerr.NewOutOfRange(proc.Ctx, "DECIMAL", "query publication quotient")
		}
		if negative {
			q.Neg(&q)
		}
		value, err := parse(q.String(), target.Width, 0)
		if err != nil {
			return err
		}
		if err = out.Append(value, false); err != nil {
			return err
		}
	}
	return nil
}
