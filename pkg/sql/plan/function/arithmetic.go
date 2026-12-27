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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func plusOperatorSupportsVectorScalar(typ1, typ2 types.Type) bool {

	if (typ1.Oid.IsArrayRelate() && typ2.IsNumeric()) || // Vec + Scalar
		(typ1.IsNumeric() && typ2.Oid.IsArrayRelate()) { // Scalar + Vec
		return true
	}
	return false
}

func plusOperatorSupports(typ1, typ2 types.Type) bool {
	if typ1.Oid != typ2.Oid {
		return false
	}
	switch typ1.Oid {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_bit:
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
	case types.T_float32, types.T_float64:
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
	case types.T_array_float32, types.T_array_float64:
	default:
		return false
	}
	return true
}

func minusOperatorSupportsVectorScalar(typ1, typ2 types.Type) bool {
	if typ1.Oid.IsArrayRelate() && typ2.IsNumeric() { // Vec - Scalar
		return true
	}
	return false
}

func minusOperatorSupports(typ1, typ2 types.Type) bool {
	if typ1.Oid != typ2.Oid {
		return false
	}
	switch typ1.Oid {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_bit:
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
	case types.T_float32, types.T_float64:
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
	case types.T_date, types.T_datetime:
	case types.T_array_float32, types.T_array_float64:
	case types.T_year:
	default:
		return false
	}
	return true
}
func multiOperatorSupportsVectorScalar(typ1, typ2 types.Type) bool {
	if (typ1.Oid.IsArrayRelate() && typ2.IsNumeric()) || // Vec * Scalar
		(typ1.IsNumeric() && typ2.Oid.IsArrayRelate()) { // Scalar * Vec
		return true
	}
	return false
}
func multiOperatorSupports(typ1, typ2 types.Type) bool {
	if typ1.Oid != typ2.Oid {
		return false
	}
	switch typ1.Oid {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_bit:
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
	case types.T_float32, types.T_float64:
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
	case types.T_array_float32, types.T_array_float64:
	case types.T_year:
	default:
		return false
	}
	return true
}

// decimal256BatchArith enforces the declared DECIMAL precision after the
// physical Decimal256 kernel has completed. Decimal256's signed coefficient
// can hold up to 76 digits, while SQL DECIMAL results are capped at 65; merely
// clamping result metadata would otherwise let wider values escape into CTAS,
// comparisons, and storage under a narrower type tag.
func decimal256BatchArith(parameters []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int,
	arithFn func(v1, v2, rs []types.Decimal256, scale1, scale2 int32, rsnull *nulls.Nulls) error) error {
	if err := decimalBatchArith[types.Decimal256, types.Decimal256](
		parameters, result, proc, length, arithFn); err != nil {
		return err
	}

	return checkDecimal256ResultPrecision(result.GetResultVector(), proc)
}

// checkDecimal256ResultPrecision is shared by the generic arithmetic wrapper
// and the direct multiply driver. It never changes the declared result type.
func checkDecimal256ResultPrecision(resultVector *vector.Vector, proc *process.Process) error {
	resultType := resultVector.GetType()
	if resultType.Width <= 0 || resultType.Width >= 76 {
		return nil
	}
	limit := types.Decimal256{B0_63: 1}
	if !d256MulPow10(&limit, resultType.Width) {
		return moerr.NewInternalErrorf(proc.Ctx,
			"cannot construct Decimal256 precision limit for width %d", resultType.Width)
	}
	values := vector.MustFixedColNoTypeCheck[types.Decimal256](resultVector)
	for row, value := range values {
		if resultVector.GetNulls().Contains(uint64(row)) {
			continue
		}
		magnitude := value
		d256Abs(&magnitude)
		// Abs(MinInt256) is the unsigned magnitude 2^255. It retains
		// the sign bit and exceeds every constrained precision limit.
		if magnitude.Sign() || !magnitude.Less(limit) {
			return moerr.NewOutOfRangef(proc.Ctx, "decimal256",
				"value '%s' exceeds DECIMAL(%d,%d)",
				value.Format(resultType.Scale), resultType.Width, resultType.Scale)
		}
	}
	return nil
}

// decimal256Multiply uses the already resolved Decimal256 storage directly.
// No capture callback, cached type proof or temporary scalar slice is needed.
func decimal256Multiply(parameters []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}
	left, right := parameters[0], parameters[1]
	output := result.GetResultVector()
	resultNulls := output.GetNulls()
	if left.IsConstNull() || right.IsConstNull() {
		resultNulls.AddRange(0, uint64(length))
		return nil
	}
	leftConstant, rightConstant := left.IsConst(), right.IsConst()
	leftNulls, rightNulls := left.GetNulls(), right.GetNulls()
	// Non-NULL constants broadcast physical row zero. Unused bitmap bits
	// outside that row do not belong to the logical evaluation domain.
	if leftConstant {
		leftNulls = nil
	}
	if rightConstant {
		rightNulls = nil
	}
	nulls.Or(leftNulls, rightNulls, resultNulls)
	if !hasEvaluableRows(resultNulls, length) {
		return nil
	}
	v1 := vector.MustFixedColNoTypeCheck[types.Decimal256](left)
	v2 := vector.MustFixedColNoTypeCheck[types.Decimal256](right)
	values := vector.MustFixedColNoTypeCheck[types.Decimal256](output)
	leftRange, rightRange := decimalRangeUnknown, decimalRangeUnknown
	if len(v1) > 1 {
		leftRange = decimal256OperandRange(*left.GetType())
	}
	if len(v2) > 1 {
		rightRange = decimal256OperandRange(*right.GetType())
	}
	var err error
	if leftConstant && rightConstant && length > 1 {
		// A mask on logical row zero must not suppress a value needed elsewhere.
		var value [1]types.Decimal256
		var noNulls nulls.Nulls
		err = d256Mul(v1, v2, value[:], left.GetType().Scale, right.GetType().Scale, &noNulls, leftRange, rightRange)
		if err == nil {
			for row := range values {
				if !resultNulls.Contains(uint64(row)) {
					values[row] = value[0]
				}
			}
		}
	} else {
		err = d256Mul(v1, v2, values, left.GetType().Scale, right.GetType().Scale, resultNulls, leftRange, rightRange)
	}
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrInvalidInput) {
			return moerr.NewOutOfRange(proc.Ctx, "DECIMAL", err.Error())
		}
		return err
	}
	return checkDecimal256ResultPrecision(output, proc)
}

func divOperatorSupportsVectorScalar(typ1, typ2 types.Type) bool {
	if typ1.Oid.IsArrayRelate() && typ2.IsNumeric() { // Vec / Scalar
		return true
	}
	return false
}

func divOperatorSupports(typ1, typ2 types.Type) bool {
	if typ1.Oid != typ2.Oid {
		return false
	}
	switch typ1.Oid {
	case types.T_float32, types.T_float64:
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
	case types.T_array_float32, types.T_array_float64:
	case types.T_year:
	default:
		return false
	}
	return true
}

func integerDivOperatorSupports(typ1, typ2 types.Type) bool {
	if typ1.Oid != typ2.Oid {
		// Keep both physical types. Casting both to DOUBLE would select
		// the existing same-type DIV kernel and truncate a binary quotient.
		return (typ1.Oid == types.T_float32 && typ2.Oid == types.T_float64) ||
			(typ1.Oid == types.T_float64 && typ2.Oid == types.T_float32)
	}
	switch typ1.Oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return true
	default:
		return false
	}
}

// integerDivBitTypes preserves BIT as the dividend's result-domain marker and
// widens only the divisor. MySQL returns BIGINT UNSIGNED for BIT DIV integer,
// so coercing the BIT dividend to int64 would lose values above MaxInt64.
func integerDivBitTypes(left, right types.Type) (types.Type, types.Type, bool) {
	if left.Oid != types.T_bit {
		return types.Type{}, types.Type{}, false
	}

	switch {
	case right.Oid.IsSignedInt():
		return left, types.T_int64.ToType(), true
	case right.Oid.IsUnsignedInt(), right.Oid == types.T_bit, right.Oid == types.T_any:
		return left, types.T_uint64.ToType(), true
	default:
		return types.Type{}, types.Type{}, false
	}
}

func integerDivBitResolvedTypes(left, right types.Type) bool {
	return left.Oid == types.T_bit &&
		(right.Oid == types.T_int64 || right.Oid == types.T_uint64)
}

// integerDivUnsignedMixedTypes preserves the unsigned domain of the left
// operand for the mixed DIV cases that can otherwise be coerced to a signed
// decimal or floating-point type. The executor consumes these canonical types
// so it can reject a negative quotient before it is represented as BIGINT.
func integerDivUnsignedMixedTypes(left, right types.Type) (types.Type, types.Type, bool) {
	if !left.Oid.IsUnsignedInt() {
		return types.Type{}, types.Type{}, false
	}

	switch {
	case right.Oid.IsSignedInt():
		return types.T_uint64.ToType(), types.T_int64.ToType(), true
	case right.Oid.IsDecimal():
		target := types.T_decimal256.ToType()
		target.Scale = right.Scale
		return types.T_uint64.ToType(), target, true
	default:
		return types.Type{}, types.Type{}, false
	}
}

// integerDivExactTypes selects lossless physical domains for mixed integer
// operands. DIV must not use the generic floating-point coercion table for
// integer inputs because that can round BIGINT values before division.
func integerDivExactTypes(left, right types.Type) (types.Type, types.Type, bool) {
	switch {
	case left.Oid.IsUnsignedInt() && right.Oid.IsUnsignedInt():
		return types.T_uint64.ToType(), types.T_uint64.ToType(), true
	case left.Oid.IsSignedInt() && right.Oid.IsSignedInt():
		return types.T_int64.ToType(), types.T_int64.ToType(), true
	case left.Oid.IsSignedInt() && right.Oid.IsUnsignedInt():
		return types.T_decimal256.ToType(), types.T_decimal256.ToType(), true
	default:
		return types.Type{}, types.Type{}, false
	}
}

// integerDivStringTypes divides two strings, or a string and NULL, as DOUBLE,
// the domain DIV already uses for a string next to a number. The cast table
// that DIV shares with / has no rule for these pairs.
func integerDivStringTypes(left, right types.Type) (types.Type, types.Type, bool) {
	stringOrNull := func(t types.Type) bool {
		return t.Oid.IsMySQLString() || t.Oid == types.T_any
	}
	if !stringOrNull(left) || !stringOrNull(right) ||
		(left.Oid == types.T_any && right.Oid == types.T_any) {
		return types.Type{}, types.Type{}, false
	}
	return types.T_float64.ToType(), types.T_float64.ToType(), true
}

func integerDivUnsignedMixedResolvedTypes(left, right types.Type) bool {
	return left.Oid == types.T_uint64 &&
		(right.Oid == types.T_int64 || right.Oid == types.T_decimal256)
}

func modOperatorSupports(typ1, typ2 types.Type) bool {
	if typ1.Oid != typ2.Oid {
		return false
	}
	switch typ1.Oid {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_bit:
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
	case types.T_float32, types.T_float64:
	case types.T_decimal128, types.T_decimal64, types.T_decimal256:
	default:
		return false
	}
	return true
}

func vectorScalarOp[T types.RealNumbers](ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, op string) (err error) {
	rs := vector.MustFunctionResult[types.Varlena](result)
	vs := vector.GenerateFunctionStrParameter(ivecs[0])
	num := vector.GenerateFunctionFixedTypeParameter[T](ivecs[1])

	for i := uint64(0); i < uint64(length); i++ {
		vec, null1 := vs.GetStrValue(i)
		sca, null2 := num.GetValue(i)

		if null1 || null2 {
			if err = rs.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			out, err := arrayScalarOp[T](types.BytesToArray[T](vec), op, float64(sca))
			if err != nil {
				return err
			}

			if err = rs.AppendBytes(types.ArrayToBytes[T](out), false); err != nil {
				return err
			}
		}
	}

	return nil
}

func plusFnVectorScalar(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	vectorIdx, scalarIdx := 0, 1
	if parameters[1].GetType().Oid.IsArrayRelate() {
		vectorIdx, scalarIdx = 1, 0
	}

	vectorAndScalarParams := []*vector.Vector{parameters[vectorIdx], parameters[scalarIdx]}
	if parameters[vectorIdx].GetType().Oid == types.T_array_float32 {
		return vectorScalarOp[float32](vectorAndScalarParams, result, proc, length, "+")
	} else {
		return vectorScalarOp[float64](vectorAndScalarParams, result, proc, length, "+")
	}
}

func plusFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	// Check result type first, as it may differ from parameter types after type conversion
	resultType := result.GetResultVector().GetType()

	// If result type is decimal128, use decimal128 handler
	// This handles cases like decimal64 + float64 where both are converted to decimal128
	if resultType.Oid == types.T_decimal128 {
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, d128Add)
	}

	paramType := parameters[0].GetType()

	switch paramType.Oid {
	case types.T_bit:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint64, uint64, uint64](parameters, result, proc, length, func(v1, v2 uint64) (uint64, error) {
			return addUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint8:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint8, uint8, uint8](parameters, result, proc, length, func(v1, v2 uint8) (uint8, error) {
			return addUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint16:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint16, uint16, uint16](parameters, result, proc, length, func(v1, v2 uint16) (uint16, error) {
			return addUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint32:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint32, uint32, uint32](parameters, result, proc, length, func(v1, v2 uint32) (uint32, error) {
			return addUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint64:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint64, uint64, uint64](parameters, result, proc, length, func(v1, v2 uint64) (uint64, error) {
			return addUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int8:
		return opBinaryFixedFixedToFixedWithErrorCheck[int8, int8, int8](parameters, result, proc, length, func(v1, v2 int8) (int8, error) {
			return addSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int16:
		return opBinaryFixedFixedToFixedWithErrorCheck[int16, int16, int16](parameters, result, proc, length, func(v1, v2 int16) (int16, error) {
			return addSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int32:
		return opBinaryFixedFixedToFixedWithErrorCheck[int32, int32, int32](parameters, result, proc, length, func(v1, v2 int32) (int32, error) {
			return addSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int64:
		return opBinaryFixedFixedToFixedWithErrorCheck[int64, int64, int64](parameters, result, proc, length, func(v1, v2 int64) (int64, error) {
			return addSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float32:
		return opBinaryFixedFixedToFixedWithErrorCheck[float32, float32, float32](parameters, result, proc, length, func(v1, v2 float32) (float32, error) {
			return addFloat32WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float64:
		return opBinaryFixedFixedToFixedWithErrorCheck[float64, float64, float64](parameters, result, proc, length, func(v1, v2 float64) (float64, error) {
			return addFloat64WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_decimal64:
		return decimalBatchArith[types.Decimal64, types.Decimal64](parameters, result, proc, length, d64Add)
	case types.T_decimal128:
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, d128Add)
	case types.T_decimal256:
		return decimal256BatchArith(parameters, result, proc, length, d256Add)
	case types.T_array_float32:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, plusFnArray[float32])
	case types.T_array_float64:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, plusFnArray[float64])
	}
	panic("unreached code")
}

func minusFnVectorScalar(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	vectorIdx, scalarIdx := 0, 1
	vectorAndScalarParams := []*vector.Vector{parameters[vectorIdx], parameters[scalarIdx]}
	if parameters[vectorIdx].GetType().Oid == types.T_array_float32 {
		return vectorScalarOp[float32](vectorAndScalarParams, result, proc, length, "-")
	} else {
		return vectorScalarOp[float64](vectorAndScalarParams, result, proc, length, "-")
	}
}

func minusFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	paramType := parameters[0].GetType()
	switch paramType.Oid {
	case types.T_bit:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint64, uint64, uint64](parameters, result, proc, length, func(v1, v2 uint64) (uint64, error) {
			return subUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint8:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint8, uint8, uint8](parameters, result, proc, length, func(v1, v2 uint8) (uint8, error) {
			return subUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint16:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint16, uint16, uint16](parameters, result, proc, length, func(v1, v2 uint16) (uint16, error) {
			return subUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint32:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint32, uint32, uint32](parameters, result, proc, length, func(v1, v2 uint32) (uint32, error) {
			return subUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint64:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint64, uint64, uint64](parameters, result, proc, length, func(v1, v2 uint64) (uint64, error) {
			return subUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int8:
		return opBinaryFixedFixedToFixedWithErrorCheck[int8, int8, int8](parameters, result, proc, length, func(v1, v2 int8) (int8, error) {
			return subSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int16:
		return opBinaryFixedFixedToFixedWithErrorCheck[int16, int16, int16](parameters, result, proc, length, func(v1, v2 int16) (int16, error) {
			return subSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int32:
		return opBinaryFixedFixedToFixedWithErrorCheck[int32, int32, int32](parameters, result, proc, length, func(v1, v2 int32) (int32, error) {
			return subSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int64:
		return opBinaryFixedFixedToFixedWithErrorCheck[int64, int64, int64](parameters, result, proc, length, func(v1, v2 int64) (int64, error) {
			return subSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float32:
		return opBinaryFixedFixedToFixedWithErrorCheck[float32, float32, float32](parameters, result, proc, length, func(v1, v2 float32) (float32, error) {
			return subFloat32WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float64:
		return opBinaryFixedFixedToFixedWithErrorCheck[float64, float64, float64](parameters, result, proc, length, func(v1, v2 float64) (float64, error) {
			return subFloat64WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_decimal64:
		return decimalBatchArith[types.Decimal64, types.Decimal64](parameters, result, proc, length, d64Sub)
	case types.T_decimal128:
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, d128Sub)
	case types.T_decimal256:
		return decimal256BatchArith(parameters, result, proc, length, d256Sub)
	case types.T_date:
		return opBinaryFixedFixedToFixed[types.Date, types.Date, int64](parameters, result, proc, length, func(v1, v2 types.Date) int64 {
			return int64(v1 - v2)
		})
	case types.T_datetime:
		return opBinaryFixedFixedToFixed[types.Datetime, types.Datetime, int64](parameters, result, proc, length, func(v1, v2 types.Datetime) int64 {
			return v1.DatetimeMinusWithSecond(v2)
		})
	case types.T_array_float32:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, minusFnArray[float32])
	case types.T_array_float64:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, minusFnArray[float64])
	case types.T_year:
		return opBinaryFixedFixedToFixed[types.MoYear, types.MoYear, int64](parameters, result, proc, length, func(v1, v2 types.MoYear) int64 {
			return int64(v1 - v2)
		})
	}
	panic("unreached code")
}

func multiFnVectorScalar(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	vectorIdx, scalarIdx := 0, 1
	if parameters[1].GetType().Oid.IsArrayRelate() {
		vectorIdx, scalarIdx = 1, 0
	}

	vectorAndScalarParams := []*vector.Vector{parameters[vectorIdx], parameters[scalarIdx]}
	if parameters[vectorIdx].GetType().Oid == types.T_array_float32 {
		return vectorScalarOp[float32](vectorAndScalarParams, result, proc, length, "*")
	} else {
		return vectorScalarOp[float64](vectorAndScalarParams, result, proc, length, "*")
	}
}

func multiFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	paramType := parameters[0].GetType()
	switch paramType.Oid {
	case types.T_bit:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint64, uint64, uint64](parameters, result, proc, length, func(v1, v2 uint64) (uint64, error) {
			return mulUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint8:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint8, uint8, uint8](parameters, result, proc, length, func(v1, v2 uint8) (uint8, error) {
			return mulUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint16:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint16, uint16, uint16](parameters, result, proc, length, func(v1, v2 uint16) (uint16, error) {
			return mulUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint32:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint32, uint32, uint32](parameters, result, proc, length, func(v1, v2 uint32) (uint32, error) {
			return mulUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_uint64:
		return opBinaryFixedFixedToFixedWithErrorCheck[uint64, uint64, uint64](parameters, result, proc, length, func(v1, v2 uint64) (uint64, error) {
			return mulUnsignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int8:
		return opBinaryFixedFixedToFixedWithErrorCheck[int8, int8, int8](parameters, result, proc, length, func(v1, v2 int8) (int8, error) {
			return mulSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int16:
		return opBinaryFixedFixedToFixedWithErrorCheck[int16, int16, int16](parameters, result, proc, length, func(v1, v2 int16) (int16, error) {
			return mulSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int32:
		return opBinaryFixedFixedToFixedWithErrorCheck[int32, int32, int32](parameters, result, proc, length, func(v1, v2 int32) (int32, error) {
			return mulSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_int64:
		return opBinaryFixedFixedToFixedWithErrorCheck[int64, int64, int64](parameters, result, proc, length, func(v1, v2 int64) (int64, error) {
			return mulSignedWithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float32:
		return opBinaryFixedFixedToFixedWithErrorCheck[float32, float32, float32](parameters, result, proc, length, func(v1, v2 float32) (float32, error) {
			return mulFloat32WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float64:
		return opBinaryFixedFixedToFixedWithErrorCheck[float64, float64, float64](parameters, result, proc, length, func(v1, v2 float64) (float64, error) {
			return mulFloat64WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_decimal64:
		return decimalBatchArith[types.Decimal64, types.Decimal128](parameters, result, proc, length, d64Mul)
	case types.T_decimal128:
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, d128Mul)
	case types.T_decimal256:
		return decimal256Multiply(parameters, result, proc, length)
	case types.T_array_float32:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, multiFnArray[float32])
	case types.T_array_float64:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, multiFnArray[float64])
	case types.T_year:
		return opBinaryFixedFixedToFixed[types.MoYear, types.MoYear, int64](parameters, result, proc, length, func(v1, v2 types.MoYear) int64 {
			return int64(v1) * int64(v2)
		})
	}
	panic("unreached code")
}

func divFnVectorScalar(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	vectorIdx, scalarIdx := 0, 1
	vectorAndScalarParams := []*vector.Vector{parameters[vectorIdx], parameters[scalarIdx]}
	if parameters[vectorIdx].GetType().Oid == types.T_array_float32 {
		return vectorScalarOp[float32](vectorAndScalarParams, result, proc, length, "/")
	} else {
		return vectorScalarOp[float64](vectorAndScalarParams, result, proc, length, "/")
	}
}

func divFnImpl(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	paramType := parameters[0].GetType()
	// typeswitch:partial divOperatorSupports admits only float32/float64 and vecf32/vecf64 operands
	switch paramType.Oid {
	case types.T_float32:
		return specialTemplateForDivFunction(parameters, result, proc, length, func(v1, v2 float32) (float32, error) {
			return divFloat32WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float64:
		return specialTemplateForDivFunction(parameters, result, proc, length, func(v1, v2 float64) (float64, error) {
			return divFloat64WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_decimal64:
		shouldError := checkDivisionByZeroBehavior(proc)
		resultScale := result.GetResultVector().GetType().Scale
		return decimalBatchArith[types.Decimal64, types.Decimal128](parameters, result, proc, length, d64DivKernelAtScale(shouldError, resultScale))
	case types.T_decimal128:
		shouldError := checkDivisionByZeroBehavior(proc)
		resultScale := result.GetResultVector().GetType().Scale
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, d128DivKernelAtScale(shouldError, resultScale))
	case types.T_decimal256:
		shouldError := checkDivisionByZeroBehavior(proc)
		resultScale := result.GetResultVector().GetType().Scale
		return decimal256BatchArith(parameters, result, proc, length, d256DivKernelAtScale(shouldError, resultScale))
	case types.T_array_float32:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, divFnArray[float32])
	case types.T_array_float64:
		return opBinaryBytesBytesToBytesWithErrorCheck(parameters, result, proc, length, divFnArray[float64])
	case types.T_year:
		return opBinaryFixedFixedToFixed[types.MoYear, types.MoYear, float64](parameters, result, proc, length, func(v1, v2 types.MoYear) float64 {
			if v2 == 0 {
				return math.NaN()
			}
			return float64(v1) / float64(v2)
		})
	}
	panic("unreached code")
}

func integerDivFnImpl(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if integerDivBitResolvedTypes(*parameters[0].GetType(), *parameters[1].GetType()) {
		if parameters[1].GetType().Oid == types.T_int64 {
			return integerDivBitSigned(parameters, result, proc, length)
		}
		return integerDivBitUnsigned(parameters, result, proc, length)
	}

	if integerDivUnsignedMixedResolvedTypes(*parameters[0].GetType(), *parameters[1].GetType()) {
		if parameters[1].GetType().Oid == types.T_int64 {
			return integerDivUnsignedSigned(parameters, result, proc, length)
		}
		return integerDivUnsignedDecimal256(parameters, result, proc, length)
	}

	paramType := parameters[0].GetType()
	// typeswitch:partial integerDivOperatorSupports admits only float32/float64 among floats
	switch paramType.Oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
		// Signed integers -> int64 result
		return integerDivSigned(parameters, result, proc, length)
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		// Unsigned integers -> uint64 result
		return integerDivUnsigned(parameters, result, proc, length)
	case types.T_float32:
		if parameters[1].GetType().Oid == types.T_float64 {
			return specialTemplateForDivFunction(parameters, result, proc, length, func(v1 float32, v2 float64) (int64, error) {
				return types.Float64DecimalIntDiv(float64(v1), v2)
			})
		}
		return specialTemplateForDivFunction(parameters, result, proc, length, func(v1, v2 float32) (int64, error) {
			return floatDivToInt64WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_float64:
		if parameters[1].GetType().Oid == types.T_float32 {
			return specialTemplateForDivFunction(parameters, result, proc, length, func(v1 float64, v2 float32) (int64, error) {
				return types.Float64DecimalIntDiv(v1, float64(v2))
			})
		}
		return specialTemplateForDivFunction(parameters, result, proc, length, func(v1, v2 float64) (int64, error) {
			return floatDivToInt64WithOverflowCheck(proc.Ctx, v1, v2)
		})
	case types.T_decimal64:
		return decimalBatchArith[types.Decimal64, int64](parameters, result, proc, length, d64IntDivKernel(proc))
	case types.T_decimal128:
		return decimalBatchArith[types.Decimal128, int64](parameters, result, proc, length, d128IntDivKernel(proc))
	case types.T_decimal256:
		return decimalBatchArith[types.Decimal256, int64](parameters, result, proc, length, d256IntDivKernel(proc))
	}
	panic("unreached code")
}

func integerDivBitSigned(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}

	result.UseOptFunctionParamFrame(2)
	rs := vector.MustFunctionResult[uint64](result)
	p1 := vector.OptGetParamFromWrapper[uint64](rs, 0, parameters[0])
	p2 := vector.OptGetParamFromWrapper[int64](rs, 1, parameters[1])
	rss := vector.MustFixedColNoTypeCheck[uint64](rs.GetResultVector())
	rsNull := rs.GetResultVector().GetNulls()
	constantLeft, constantRight := parameters[0].IsConst(), parameters[1].IsConst()
	shouldError := checkDivisionByZeroBehavior(proc)
	for i := uint64(0); i < uint64(length); i++ {
		leftIndex, rightIndex := i, i
		if constantLeft {
			leftIndex = 0
		}
		if constantRight {
			rightIndex = 0
		}
		dividend, nullLeft := p1.GetValue(leftIndex)
		divisor, nullRight := p2.GetValue(rightIndex)
		if nullLeft || nullRight {
			rsNull.Add(i)
			continue
		}
		if divisor == 0 {
			if shouldError {
				return moerr.NewDivByZeroNoCtx()
			}
			rsNull.Add(i)
			continue
		}

		if divisor > 0 {
			rss[i] = dividend / uint64(divisor)
			continue
		}

		// A non-zero negative quotient is outside BIGINT UNSIGNED. Form the
		// divisor magnitude without overflowing for MinInt64.
		absDivisor := uint64(-(divisor + 1)) + 1
		if dividend/absDivisor != 0 {
			return moerr.NewOutOfRangeNoCtx("BIGINT UNSIGNED", "")
		}
		rss[i] = 0
	}
	return nil
}

func integerDivBitUnsigned(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}

	result.UseOptFunctionParamFrame(2)
	rs := vector.MustFunctionResult[uint64](result)
	p1 := vector.OptGetParamFromWrapper[uint64](rs, 0, parameters[0])
	p2 := vector.OptGetParamFromWrapper[uint64](rs, 1, parameters[1])
	rss := vector.MustFixedColNoTypeCheck[uint64](rs.GetResultVector())
	rsNull := rs.GetResultVector().GetNulls()
	constantLeft, constantRight := parameters[0].IsConst(), parameters[1].IsConst()
	shouldError := checkDivisionByZeroBehavior(proc)
	for i := uint64(0); i < uint64(length); i++ {
		leftIndex, rightIndex := i, i
		if constantLeft {
			leftIndex = 0
		}
		if constantRight {
			rightIndex = 0
		}
		dividend, nullLeft := p1.GetValue(leftIndex)
		divisor, nullRight := p2.GetValue(rightIndex)
		if nullLeft || nullRight {
			rsNull.Add(i)
			continue
		}
		if divisor == 0 {
			if shouldError {
				return moerr.NewDivByZeroNoCtx()
			}
			rsNull.Add(i)
			continue
		}
		rss[i] = dividend / divisor
	}
	return nil
}

// integerDivSigned handles DIV for signed integer types
func integerDivSigned(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}

	paramType := parameters[0].GetType()
	rs := vector.MustFunctionResult[int64](result)
	rsVec := rs.GetResultVector()
	rss := vector.MustFixedColNoTypeCheck[int64](rsVec)
	rsNull := rsVec.GetNulls()
	shouldError := checkDivisionByZeroBehavior(proc)
	switch paramType.Oid {
	case types.T_int8:
		p1 := vector.GenerateFunctionFixedTypeParameter[int8](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[int8](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				rss[i] = int64(v1) / int64(v2)
			}
		}
	case types.T_int16:
		p1 := vector.GenerateFunctionFixedTypeParameter[int16](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[int16](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				rss[i] = int64(v1) / int64(v2)
			}
		}
	case types.T_int32:
		p1 := vector.GenerateFunctionFixedTypeParameter[int32](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[int32](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				rss[i] = int64(v1) / int64(v2)
			}
		}
	case types.T_int64:
		p1 := vector.GenerateFunctionFixedTypeParameter[int64](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[int64](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				// MySQL 8.4 computes DIV on unsigned magnitudes, so any quotient with
				// magnitude 2^63 raises ERROR 1690 — including MinInt64 DIV 1, whose
				// signed result would fit. Verified against MySQL 8.4.8.
				if v1 == math.MinInt64 && (v2 == 1 || v2 == -1) {
					return moerr.NewOutOfRangef(proc.Ctx, "BIGINT", "(%d DIV %d)", v1, v2)
				}
				rss[i] = v1 / v2
			}
		}
	}
	return nil
}

func integerDivUnsignedSigned(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}

	result.UseOptFunctionParamFrame(2)
	rs := vector.MustFunctionResult[int64](result)
	p1 := vector.OptGetParamFromWrapper[uint64](rs, 0, parameters[0])
	p2 := vector.OptGetParamFromWrapper[int64](rs, 1, parameters[1])
	rss := vector.MustFixedColNoTypeCheck[int64](rs.GetResultVector())
	rsNull := rs.GetResultVector().GetNulls()
	c1, c2 := parameters[0].IsConst(), parameters[1].IsConst()
	shouldError := checkDivisionByZeroBehavior(proc)
	for i := uint64(0); i < uint64(length); i++ {
		if rsNull.Contains(i) {
			continue
		}

		idx1, idx2 := i, i
		if c1 {
			idx1 = 0
		}
		if c2 {
			idx2 = 0
		}
		v1, null1 := p1.GetValue(idx1)
		v2, null2 := p2.GetValue(idx2)
		if null1 || null2 {
			rsNull.Add(i)
			continue
		}
		if v2 == 0 {
			if shouldError {
				return moerr.NewDivByZeroNoCtx()
			}
			rsNull.Add(i)
			continue
		}

		if v2 > 0 {
			quotient := v1 / uint64(v2)
			if quotient > math.MaxInt64 {
				return moerr.NewOutOfRangeNoCtx("BIGINT", "")
			}
			rss[i] = int64(quotient)
			continue
		}

		// A non-zero quotient is negative for an unsigned dividend and is
		// outside DIV's unsigned result domain. Compute abs(MinInt64)
		// without overflowing the signed divisor.
		absDivisor := uint64(-(v2 + 1)) + 1
		if v1/absDivisor != 0 {
			return moerr.NewOutOfRangeNoCtx("BIGINT", "")
		}
		rss[i] = 0
	}
	return nil
}

func integerDivUnsignedDecimal256(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}

	result.UseOptFunctionParamFrame(2)
	rs := vector.MustFunctionResult[int64](result)
	p1 := vector.OptGetParamFromWrapper[uint64](rs, 0, parameters[0])
	p2 := vector.OptGetParamFromWrapper[types.Decimal256](rs, 1, parameters[1])
	rss := vector.MustFixedColNoTypeCheck[int64](rs.GetResultVector())
	rsNull := rs.GetResultVector().GetNulls()
	if parameters[0].IsConst() {
		_, null1 := p1.GetValue(0)
		if null1 {
			rsNull.AddRange(0, uint64(length))
			return nil
		}
	}
	if parameters[1].IsConst() {
		_, null2 := p2.GetValue(0)
		if null2 {
			rsNull.AddRange(0, uint64(length))
			return nil
		}
	}
	if p1.WithAnyNullValue() {
		nulls.Or(rsNull, parameters[0].GetNulls(), rsNull)
	}
	if p2.WithAnyNullValue() {
		nulls.Or(rsNull, parameters[1].GetNulls(), rsNull)
	}
	if !hasEvaluableRows(rsNull, length) {
		return nil
	}

	var v1 []types.Decimal256
	if parameters[0].IsConst() {
		value, _ := p1.GetValue(0)
		v1 = []types.Decimal256{{B0_63: value}}
	} else {
		values := p1.UnSafeGetAllValue()
		v1 = make([]types.Decimal256, len(values))
		for i, value := range values {
			v1[i] = types.Decimal256{B0_63: value}
		}
	}
	v2 := p2.UnSafeGetAllValue()
	shouldError := checkDivisionByZeroBehavior(proc)
	if err := d256IntDiv(v1, v2, rss, 0, parameters[1].GetType().Scale, rsNull, shouldError); err != nil {
		return err
	}

	for i := uint64(0); i < uint64(length); i++ {
		if !rsNull.Contains(i) && rss[i] < 0 {
			return moerr.NewOutOfRangeNoCtx("BIGINT", "")
		}
	}
	return nil
}

// integerDivUnsigned handles DIV for unsigned integer types
func integerDivUnsigned(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}

	paramType := parameters[0].GetType()
	rs := vector.MustFunctionResult[int64](result)
	rsVec := rs.GetResultVector()
	rss := vector.MustFixedColNoTypeCheck[int64](rsVec)
	rsNull := rsVec.GetNulls()
	shouldError := checkDivisionByZeroBehavior(proc)
	switch paramType.Oid {
	case types.T_uint8:
		p1 := vector.GenerateFunctionFixedTypeParameter[uint8](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[uint8](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				rss[i] = int64(v1) / int64(v2)
			}
		}
	case types.T_uint16:
		p1 := vector.GenerateFunctionFixedTypeParameter[uint16](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[uint16](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				rss[i] = int64(v1) / int64(v2)
			}
		}
	case types.T_uint32:
		p1 := vector.GenerateFunctionFixedTypeParameter[uint32](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[uint32](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				rss[i] = int64(v1) / int64(v2)
			}
		}
	case types.T_uint64:
		p1 := vector.GenerateFunctionFixedTypeParameter[uint64](parameters[0])
		p2 := vector.GenerateFunctionFixedTypeParameter[uint64](parameters[1])
		for i := uint64(0); i < uint64(length); i++ {
			v1, null1 := p1.GetValue(i)
			v2, null2 := p2.GetValue(i)
			if null1 || null2 || v2 == 0 {
				if v2 == 0 && !null1 && !null2 && shouldError {
					return moerr.NewDivByZeroNoCtx()
				}
				rsNull.Add(i)
			} else {
				quotient := v1 / v2
				// MySQL 8.0: if DIV result exceeds BIGINT range, error occurs
				if quotient > math.MaxInt64 {
					return moerr.NewOutOfRangeNoCtx("BIGINT", "")
				}
				rss[i] = int64(quotient)
			}
		}
	}
	return nil
}

func modFnImpl(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	paramType := parameters[0].GetType()
	// typeswitch:partial modOperatorSupports admits only float32/float64 among floats
	switch paramType.Oid {
	case types.T_bit:
		return specialTemplateForModFunction[uint64](parameters, result, proc, length, func(v1, v2 uint64) uint64 {
			return v1 % v2
		})
	case types.T_uint8:
		return specialTemplateForModFunction[uint8](parameters, result, proc, length, func(v1, v2 uint8) uint8 {
			return v1 % v2
		})
	case types.T_uint16:
		return specialTemplateForModFunction[uint16](parameters, result, proc, length, func(v1, v2 uint16) uint16 {
			return v1 % v2
		})
	case types.T_uint32:
		return specialTemplateForModFunction[uint32](parameters, result, proc, length, func(v1, v2 uint32) uint32 {
			return v1 % v2
		})
	case types.T_uint64:
		return specialTemplateForModFunction[uint64](parameters, result, proc, length, func(v1, v2 uint64) uint64 {
			return v1 % v2
		})
	case types.T_int8:
		return specialTemplateForModFunction[int8](parameters, result, proc, length, func(v1, v2 int8) int8 {
			return v1 % v2
		})
	case types.T_int16:
		return specialTemplateForModFunction[int16](parameters, result, proc, length, func(v1, v2 int16) int16 {
			return v1 % v2
		})
	case types.T_int32:
		return specialTemplateForModFunction[int32](parameters, result, proc, length, func(v1, v2 int32) int32 {
			return v1 % v2
		})
	case types.T_int64:
		return specialTemplateForModFunction[int64](parameters, result, proc, length, func(v1, v2 int64) int64 {
			return v1 % v2
		})
	case types.T_float32:
		return specialTemplateForModFunction[float32](parameters, result, proc, length, func(v1, v2 float32) float32 {
			return float32(math.Mod(float64(v1), float64(v2)))
		})
	case types.T_float64:
		return specialTemplateForModFunction[float64](parameters, result, proc, length, func(v1, v2 float64) float64 {
			return math.Mod(v1, v2)
		})
	case types.T_decimal64:
		shouldError := checkDivisionByZeroBehavior(proc)
		return decimalBatchArith[types.Decimal64, types.Decimal64](parameters, result, proc, length, d64ModKernel(shouldError))
	case types.T_decimal128:
		shouldError := checkDivisionByZeroBehavior(proc)
		return decimalBatchArith[types.Decimal128, types.Decimal128](parameters, result, proc, length, d128ModKernel(shouldError))
	case types.T_decimal256:
		shouldError := checkDivisionByZeroBehavior(proc)
		return decimalBatchArith[types.Decimal256, types.Decimal256](parameters, result, proc, length, d256ModKernel(shouldError))
	}
	panic("unreached code")
}

func plusFnArray[T types.RealNumbers](v1, v2 []byte) ([]byte, error) {

	_v1 := types.BytesToArray[T](v1)
	_v2 := types.BytesToArray[T](v2)

	r, err := arrayAdd(_v1, _v2)
	if err != nil {
		return nil, err
	}

	return types.ArrayToBytes[T](r), nil
}

func minusFnArray[T types.RealNumbers](v1, v2 []byte) ([]byte, error) {

	_v1 := types.BytesToArray[T](v1)
	_v2 := types.BytesToArray[T](v2)

	r, err := arraySubtract(_v1, _v2)
	if err != nil {
		return nil, err
	}

	return types.ArrayToBytes[T](r), nil
}

func multiFnArray[T types.RealNumbers](v1, v2 []byte) ([]byte, error) {

	_v1 := types.BytesToArray[T](v1)
	_v2 := types.BytesToArray[T](v2)

	r, err := arrayMultiply(_v1, _v2)
	if err != nil {
		return nil, err
	}

	return types.ArrayToBytes[T](r), nil
}

func divFnArray[T types.RealNumbers](v1, v2 []byte) ([]byte, error) {

	_v1 := types.BytesToArray[T](v1)
	_v2 := types.BytesToArray[T](v2)

	r, err := arrayDivide(_v1, _v2)
	if err != nil {
		return nil, err
	}

	return types.ArrayToBytes[T](r), nil
}

func decimal128ToInt64(v types.Decimal128) (int64, error) {
	if v.Sign() {
		if v.B64_127 != ^uint64(0) {
			return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
		}
		if v.B0_63 < 0x8000000000000000 {
			return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
		}
		negated := v.Minus()
		return -int64(negated.B0_63), nil
	}

	if v.B64_127 != 0 {
		return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
	}
	if v.B0_63 > 0x7FFFFFFFFFFFFFFF {
		return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
	}
	return int64(v.B0_63), nil
}

func decimal256ToInt64(v types.Decimal256) (int64, error) {
	if v.Sign() {
		if v.B64_127 != ^uint64(0) || v.B128_191 != ^uint64(0) || v.B192_255 != ^uint64(0) {
			return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
		}
		if v.B0_63 < 0x8000000000000000 {
			return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
		}
		negated := v.Minus()
		return -int64(negated.B0_63), nil
	}

	if v.B64_127 != 0 || v.B128_191 != 0 || v.B192_255 != 0 {
		return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
	}
	if v.B0_63 > 0x7FFFFFFFFFFFFFFF {
		return 0, moerr.NewOutOfRangeNoCtx("BIGINT", "")
	}
	return int64(v.B0_63), nil
}
