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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationDivisionUsesPlanResultScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	// Consumer DML would normally report divide by zero. A QUERY publisher
	// always runs the bound SELECT contract.
	proc.Base.DivByZeroErrorMode = 1
	mp := proc.Mp()
	left := vector.NewVec(types.New(types.T_decimal128, 12, 2))
	defer left.Free(mp)
	right := vector.NewVec(types.New(types.T_decimal128, 9, 0))
	defer right.Free(mp)
	for i, value := range []int64{100, 200, 100} {
		require.NoError(t, vector.AppendFixed(left, types.Decimal128{B0_63: uint64(value)}, false, mp))
		divisor := types.Decimal128{B0_63: 3}
		if i == 2 {
			divisor = types.Decimal128{}
		}
		require.NoError(t, vector.AppendFixed(right, divisor, false, mp))
	}
	result := vector.NewFunctionResultWrapper(types.New(types.T_decimal128, 20, 10), mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(3))
	require.NoError(t, queryPublicationDivide([]*vector.Vector{left, right}, result, proc, 3, nil))
	out := result.GetResultVector()
	require.Equal(t, "0.3333333333", vector.GetFixedAtNoTypeCheck[types.Decimal128](out, 0).Format(10))
	require.Equal(t, "0.6666666667", vector.GetFixedAtNoTypeCheck[types.Decimal128](out, 1).Format(10))
	require.True(t, out.IsNull(2))
}

func TestQueryPublicationWideDivisionRoundsOnlyOnce(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	left := vector.NewVec(types.New(types.T_decimal256, 40, 3))
	defer left.Free(mp)
	right := vector.NewVec(types.New(types.T_decimal256, 39, 0))
	defer right.Free(mp)
	// 1.249/1 -> 1.2 at scale one. A second rounding after 1.25 would
	// make it 1.3, and incorrectly applying the sign changes the other row.
	first, err := types.ParseDecimal256("1.249", 40, 3)
	require.NoError(t, err)
	for _, value := range []types.Decimal256{first, first.Minus()} {
		require.NoError(t, vector.AppendFixed(left, value, false, mp))
		require.NoError(t, vector.AppendFixed(right, types.Decimal256{B0_63: 1}, false, mp))
	}
	result := vector.NewFunctionResultWrapper(types.New(types.T_decimal256, 40, 1), mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(2))
	require.NoError(t, queryPublicationDivide([]*vector.Vector{left, right}, result, proc, 2, nil))
	require.Equal(t, "1.2", vector.GetFixedAtNoTypeCheck[types.Decimal256](result.GetResultVector(), 0).Format(1))
	require.Equal(t, "-1.2", vector.GetFixedAtNoTypeCheck[types.Decimal256](result.GetResultVector(), 1).Format(1))
}

func TestIntegerDivOverloadCompatibility(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	leftType := types.New(types.T_decimal256, 38, 2)
	rightType := types.New(types.T_decimal256, 18, 1)

	for _, rightInput := range []types.Type{rightType, types.T_uint64.ToType()} {
		bound, err := GetFunctionByName(t.Context(), "div", []types.Type{leftType, rightInput})
		require.NoError(t, err)
		require.Equal(t, EncodeOverloadID(14, 0), bound.GetEncodedOverloadID())
		require.Equal(t, types.T_int64, bound.GetReturnType().Oid)
	}

	integerType := types.T_int64.ToType()
	ordinary, err := GetFunctionByName(t.Context(), "div", []types.Type{integerType, integerType})
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(14, 0), ordinary.GetEncodedOverloadID())
	numerator, err := vector.NewConstFixed(integerType, int64(-9), 1, mp)
	require.NoError(t, err)
	defer numerator.Free(mp)
	denominator, err := vector.NewConstFixed(integerType, int64(2), 1, mp)
	require.NoError(t, err)
	defer denominator.Free(mp)
	quotient, err := RunFunctionDirectly(proc, ordinary.GetEncodedOverloadID(), []*vector.Vector{numerator, denominator}, 1)
	require.NoError(t, err)
	defer quotient.Free(mp)
	require.Equal(t, types.T_int64, quotient.GetType().Oid)
	require.Equal(t, int64(-4), vector.GetFixedAtNoTypeCheck[int64](quotient, 0))

	// Use the literal encoded ID to model a plan already bound on main.
	encoded := EncodeOverloadID(14, 1)
	overload, err := GetFunctionById(t.Context(), encoded)
	require.NoError(t, err)
	returnType := overload.GetReturnTypeMethod()([]types.Type{leftType, rightType})
	require.Equal(t, types.T_uint64, returnType.Oid)
	execute, _, _, _ := overload.GetExecuteMethod()

	left := vector.NewVec(leftType)
	defer left.Free(mp)
	right := vector.NewVec(rightType)
	defer right.Free(mp)
	for _, row := range []struct {
		left, right         string
		leftNull, rightNull bool
	}{
		{left: "18446744073709551615.99", right: "1.0"},
		{left: "1.00", right: "0.0", leftNull: true},
		{left: "1.00", right: "0.0", rightNull: true},
		{left: "1.00", right: "0.0"},
		{left: "-0.99", right: "1.0"},
		{left: "-1.01", right: "1.0"},
		{left: "18446744073709551616.00", right: "1.0"},
	} {
		x, err := types.ParseDecimal256(row.left, leftType.Width, leftType.Scale)
		require.NoError(t, err)
		y, err := types.ParseDecimal256(row.right, rightType.Width, rightType.Scale)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(left, x, row.leftNull, mp))
		require.NoError(t, vector.AppendFixed(right, y, row.rightNull, mp))
	}

	args := []*vector.Vector{left, right}
	result := vector.NewFunctionResultWrapper(returnType, mp)
	defer result.Free()

	proc.Base.DivByZeroErrorMode = 1
	require.NoError(t, result.PreExtendAndReset(5))
	selection := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, true, true, false, true}}
	require.NoError(t, execute(args, result, proc, 5, selection))
	out := result.GetResultVector()
	require.Equal(t, uint64(math.MaxUint64), vector.GetFixedAtNoTypeCheck[uint64](out, 0))
	for _, row := range []uint64{1, 2, 3} {
		require.True(t, out.IsNull(row))
	}
	require.False(t, out.IsNull(4))
	require.Zero(t, vector.GetFixedAtNoTypeCheck[uint64](out, 4))

	_, err = RunFunctionDirectly(proc, encoded, args, 5)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDivByZero), "%v", err)

	proc.Base.DivByZeroErrorMode = 0
	nullable, err := RunFunctionDirectly(proc, encoded, args, 5)
	require.NoError(t, err)
	defer nullable.Free(mp)
	require.True(t, nullable.IsNull(3))

	for _, selected := range []int{5, 6} {
		require.NoError(t, result.PreExtendAndReset(7))
		mask := &FunctionSelectList{AnyNull: true, SelectList: make([]bool, 7)}
		mask.SelectList[selected] = true
		err := execute(args, result, proc, 7, mask)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
	}
}

func TestQueryPublicationExactIntegerDivideUsesBoundDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.DivByZeroErrorMode = 1
	mp := proc.Mp()
	left := vector.NewVec(types.New(types.T_decimal256, 38, 2))
	defer left.Free(mp)
	right := vector.NewVec(types.New(types.T_decimal256, 18, 1))
	defer right.Free(mp)
	for _, row := range []struct{ lhs, rhs string }{{"-14.99", "3.0"}, {"1", "0"}, {"9223372036854775808", "1"}} {
		x, err := types.ParseDecimal256(row.lhs, 38, 2)
		require.NoError(t, err)
		y, err := types.ParseDecimal256(row.rhs, 18, 1)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(left, x, false, mp))
		require.NoError(t, vector.AppendFixed(right, y, false, mp))
	}
	args := []*vector.Vector{left, right}
	overload, err := GetFunctionById(t.Context(), EncodeOverloadID(14, 2))
	require.NoError(t, err)
	execute, _, _, _ := overload.GetExecuteMethod()
	signed := vector.NewFunctionResultWrapper(types.New(types.T_int64, 20, 0), mp)
	defer signed.Free()
	require.NoError(t, signed.PreExtendAndReset(2))
	require.NoError(t, execute(args, signed, proc, 2, nil))
	require.Equal(t, int64(-4), vector.GetFixedAtNoTypeCheck[int64](signed.GetResultVector(), 0))
	require.True(t, signed.GetResultVector().IsNull(1))

	unsigned := vector.NewFunctionResultWrapper(types.New(types.T_uint64, 19, 0), mp)
	defer unsigned.Free()
	require.NoError(t, unsigned.PreExtendAndReset(3))
	selection := &FunctionSelectList{AnyNull: true, SelectList: []bool{false, true, true}}
	require.NoError(t, execute(args, unsigned, proc, 3, selection))
	require.True(t, unsigned.GetResultVector().IsNull(0))
	require.True(t, unsigned.GetResultVector().IsNull(1))
	require.Equal(t, uint64(1)<<63, vector.GetFixedAtNoTypeCheck[uint64](unsigned.GetResultVector(), 2))
}

func TestQueryPublicationDivisorMasksBothFloatZeros(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	typ := types.T_float64.ToType()
	input := vector.NewVec(typ)
	defer input.Free(mp)
	for _, x := range []float64{0, math.Copysign(0, -1), 3} {
		require.NoError(t, vector.AppendFixed(input, x, false, mp))
	}
	result := vector.NewFunctionResultWrapper(typ, mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(3))
	require.NoError(t, queryPublicationNullIfZero([]*vector.Vector{input}, result, proc, 3, nil))
	require.True(t, result.GetResultVector().IsNull(0))
	require.True(t, result.GetResultVector().IsNull(1))
	require.Equal(t, float64(3), vector.GetFixedAtNoTypeCheck[float64](result.GetResultVector(), 2))
}

func TestQueryPublicationDivisorPreservesPhysicalWrapper(t *testing.T) {
	t.Run("signed INT", func(t *testing.T) {
		testQueryPublicationDivisorPreservesDomain(t, types.T_int32.ToType(), int32(-3))
	})
	t.Run("mixed integer resolves to signed BIGINT", func(t *testing.T) {
		testQueryPublicationDivisorPreservesDomain(t, types.T_int64.ToType(), int64(-3))
	})
	t.Run("Decimal64", func(t *testing.T) {
		value, err := types.ParseDecimal64("-3.00", 8, 2)
		require.NoError(t, err)
		testQueryPublicationDivisorPreservesDomain(t, types.New(types.T_decimal64, 8, 2), value)
	})
}

func testQueryPublicationDivisorPreservesDomain[T queryPublicationDivisor](t *testing.T, typ types.Type, value T) {
	t.Helper()
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	input := vector.NewVec(typ)
	defer input.Free(mp)
	var zero T
	require.NoError(t, vector.AppendFixed(input, value, false, mp))
	require.NoError(t, vector.AppendFixed(input, zero, false, mp))
	result := vector.NewFunctionResultWrapper(typ, mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(2))
	require.NoError(t, queryPublicationNullIfZero([]*vector.Vector{input}, result, proc, 2, nil))
	require.Equal(t, value, vector.GetFixedAtNoTypeCheck[T](result.GetResultVector(), 0))
	require.True(t, result.GetResultVector().IsNull(1))
}

func TestQueryPublicationIntegralDivisionLimits(t *testing.T) {
	t.Run("signed operands", func(t *testing.T) {
		testQueryPublicationIntegralDivision(t, types.T_int64, types.T_int64, []integralDivisionCase[int64, int64]{
			{x: -9, y: 2, result: -4},
			{x: 9, y: -2, result: -4},
			{x: math.MinInt64, y: 1, overflow: true},
			{x: math.MinInt64, y: -1, overflow: true},
			{x: math.MinInt64, y: -2, result: 1 << 62},
			{x: math.MaxInt64, y: 1, result: math.MaxInt64},
			{x: 1, y: 0, nullResult: true},
			{x: 1, y: -2, leftNull: true, nullResult: true},
			{x: 1, y: 2, rightNull: true, nullResult: true},
		})
	})
	t.Run("unsigned divided by signed", func(t *testing.T) {
		testQueryPublicationIntegralDivision(t, types.T_uint64, types.T_int64, []integralDivisionCase[uint64, int64]{
			{x: 8, y: -2, overflow: true},
			{x: 1, y: -2, result: 0},
			{x: 1, y: math.MinInt64, result: 0},
			{x: math.MaxUint64, y: 2, result: math.MaxInt64},
			{x: math.MaxUint64, y: 1, overflow: true},
			{x: 1<<53 + 1, y: 1, result: 1<<53 + 1},
		})
	})
	t.Run("signed divided by unsigned", func(t *testing.T) {
		testQueryPublicationIntegralDivision(t, types.T_int64, types.T_uint64, []integralDivisionCase[int64, uint64]{
			{x: -8, y: 2, result: -4},
			{x: math.MinInt64, y: 1, result: math.MinInt64},
			{x: math.MinInt64, y: math.MaxUint64, result: 0},
			{x: 1<<53 + 1, y: 1, result: 1<<53 + 1},
		})
	})
	t.Run("unsigned operands", func(t *testing.T) {
		testQueryPublicationIntegralDivision(t, types.T_uint64, types.T_uint64, []integralDivisionCase[uint64, uint64]{
			{x: math.MaxUint64, y: 2, result: math.MaxInt64},
			{x: math.MaxUint64, y: 1, overflow: true},
			{x: math.MaxUint64, y: math.MaxUint64, result: 1},
		})
	})
}

type integralDivisionCase[L, R int64 | uint64] struct {
	x                                         L
	y                                         R
	result                                    int64
	leftNull, rightNull, nullResult, overflow bool
}

func testQueryPublicationIntegralDivision[L, R int64 | uint64](t *testing.T, leftType, rightType types.T, cases []integralDivisionCase[L, R]) {
	t.Helper()
	proc := testutil.NewProcess(t)
	proc.Base.DivByZeroErrorMode = 1
	mp := proc.Mp()
	left := vector.NewVec(leftType.ToType())
	defer left.Free(mp)
	right := vector.NewVec(rightType.ToType())
	defer right.Free(mp)
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
	defer result.Free()
	overload, err := GetFunctionById(t.Context(), EncodeOverloadID(14, 2))
	require.NoError(t, err)
	execute, _, _, _ := overload.GetExecuteMethod()
	for _, row := range cases {
		left.CleanOnlyData()
		right.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(left, row.x, row.leftNull, mp))
		require.NoError(t, vector.AppendFixed(right, row.y, row.rightNull, mp))
		require.NoError(t, result.PreExtendAndReset(1))
		err := execute([]*vector.Vector{left, right}, result, proc, 1, nil)
		if row.overflow {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, row.nullResult, result.GetResultVector().IsNull(0), "%v", row)
		if !row.nullResult {
			require.Equal(t, row.result, vector.GetFixedAtNoTypeCheck[int64](result.GetResultVector(), 0), "%v", row)
		}
	}
}
