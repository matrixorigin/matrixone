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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// Test_PlusFn_DecimalZero tests decimal addition with zero values
// This test catches the bug where decimal + 0.00 incorrectly returns NULL
func Test_PlusFn_DecimalZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test decimal64 + zero - use simple values
	checkNamedFunction(t, proc, plusFn, "select 1 + 0 (decimal64)",
		NewFunctionTestResult(types.T_decimal64.ToType(), false, []types.Decimal64{1}, nil),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{1}, nil),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{0}, nil),
	)

	// Test zero + decimal64
	checkNamedFunction(t, proc, plusFn, "select 0 + 1 (decimal64)",
		NewFunctionTestResult(types.T_decimal64.ToType(), false, []types.Decimal64{1}, nil),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{0}, nil),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{1}, nil),
	)
}

// Test_MinusFn_DecimalZero tests decimal subtraction with zero values
func Test_MinusFn_DecimalZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test decimal64 - zero
	{
		d1, _ := types.Decimal64FromFloat64(0.01, 18, 2)
		d2, _ := types.Decimal64FromFloat64(0.00, 18, 2)
		expected, _ := types.Decimal64FromFloat64(0.01, 18, 2)

		checkNamedFunction(t, proc, minusFn, "select 0.01 - 0.00 (decimal64)",
			NewFunctionTestResult(types.T_decimal64.ToType(), false, []types.Decimal64{expected}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{d1}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{d2}, nil),
		)
	}
}

// Regression: scaling large decimal128 values beyond precision should error, not silently succeed.
func Test_Decimal128ScaleOverflow(t *testing.T) {
	// 1e20 is representable with width 38/scale 0; scaling up by 19 digits would overflow 38-digit precision.
	d128, err := types.Decimal128FromFloat64(1e20, 38, 0)
	require.NoError(t, err)

	rs := make([]types.Decimal128, 1)
	err = d128ScaleIntoRs([]types.Decimal128{d128}, rs, 1, 19, &nulls.Nulls{})
	require.Error(t, err)
}

// Test_DivFn_DecimalZero tests that division by zero still returns NULL
func Test_DivFn_DecimalZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test decimal64 / zero should return NULL
	{
		d1, _ := types.Decimal64FromFloat64(1.0, 18, 1)
		d2, _ := types.Decimal64FromFloat64(0.0, 18, 1)

		tc := scalarCase{
			info: "select 1.0 / 0.0 should return NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{d1}, []bool{false}),
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{d2}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_decimal128.ToType(), false,
				[]types.Decimal128{{B0_63: 0, B64_127: 0}}, []bool{true}), // NULL result
		}
		checkNamedFunction(t, proc, divFn, tc.info, tc.expect, tc.inputs...)
	}
}

// Test_Decimal64_Multiply_Zero tests that decimal64 * 0 returns 0, not null
// This fixes the bug where multiplication by zero incorrectly returned null
func Test_Decimal64_Multiply_Zero(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test: decimal64 * 0 should return 0, not null
	{
		zero, _ := types.ParseDecimal128("0", 38, 12)
		checkNamedFunction(t, proc, multiFn, "select decimal64_col * 0 (should return 0, not null)",
			NewFunctionTestResult(types.T_decimal128.ToType(), false, []types.Decimal128{zero, zero, zero, zero}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{1000, 500, 0, 250}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{0, 0, 0, 0}, nil),
		)
	}

	// Test: 0 * decimal64 should return 0, not null
	{
		zero, _ := types.ParseDecimal128("0", 38, 12)
		checkNamedFunction(t, proc, multiFn, "select 0 * decimal64_col (should return 0, not null)",
			NewFunctionTestResult(types.T_decimal128.ToType(), false, []types.Decimal128{zero, zero, zero, zero}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{0, 0, 0, 0}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{1000, 500, 250, 0}, nil),
		)
	}

	// Test: decimal64 * decimal64 where one is zero
	{
		val1, _ := types.ParseDecimal64("2.00", 10, 2)
		val2, _ := types.ParseDecimal64("0.00", 10, 2)
		zero, _ := types.ParseDecimal128("0", 38, 12)
		checkNamedFunction(t, proc, multiFn, "select 2.00 * 0.00 (should return 0, not null)",
			NewFunctionTestResult(types.T_decimal128.ToType(), false, []types.Decimal128{zero}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{val1}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{val2}, nil),
		)
	}
}

// Test_Decimal_Plus_Float tests that decimal + float works correctly
// This fixes the bug where CASE returning decimal + float returned null
func Test_Decimal_Plus_Float(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test: decimal64 + float64 with original types (before type conversion)
	{
		val, _ := types.ParseDecimal64("2.00", 10, 2)
		resultType := types.T_decimal128.ToType()
		resultType.Width = 38
		resultType.Scale = 18
		result, _ := types.ParseDecimal128("2.00", 38, 18)
		checkNamedFunction(t, proc, plusFn, "select decimal64(2.00) + float64(0.0) with original types (should return 2.00, not null)",
			NewFunctionTestResult(resultType, false, []types.Decimal128{result}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{val}, nil),
			NewFunctionTestInput(types.T_float64.ToType(), []float64{0.0}, nil),
		)
	}

	// Test: float64 + decimal64 with original types (before type conversion)
	{
		val, _ := types.ParseDecimal64("2.00", 10, 2)
		resultType := types.T_decimal128.ToType()
		resultType.Width = 38
		resultType.Scale = 18
		result, _ := types.ParseDecimal128("2.00", 38, 18)
		checkNamedFunction(t, proc, plusFn, "select float64(0.0) + decimal64(2.00) with original types (should return 2.00, not null)",
			NewFunctionTestResult(resultType, false, []types.Decimal128{result}, nil),
			NewFunctionTestInput(types.T_float64.ToType(), []float64{0.0}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{val}, nil),
		)
	}
}
