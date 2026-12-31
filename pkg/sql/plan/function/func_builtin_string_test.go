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

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// Test_BuiltInToUpper tests UPPER/TO_UPPER function
// This function calls string transformation templates
func Test_BuiltInToUpper(t *testing.T) {
	runFunctionCases(t, builtInToUpper, []functionCase{
		newFunctionCase("select upper(varchar_col)",
			wantColumn(types.T_varchar, []string{"HELLO", "WORLD", "MATRIX", "MATRIX", "123ABC", ""}),
			varcharCol("hello", "World", "MATRIX", "MaTrIx", "123abc", "")),
		newFunctionCase("select upper(varchar_col) with NULL",
			wantColumn(types.T_varchar, []string{"HELLO", "", "WORLD"}, 1),
			inputColumn(types.T_varchar, []string{"hello", "", "world"}, 1)),
		newFunctionCase("select upper with special characters",
			wantColumn(types.T_varchar, []string{"HELLO@WORLD", "TEST_123", "A-B-C"}),
			varcharCol("hello@world", "test_123", "a-b-c")),
	})
}

// Test_BuiltInToLower tests LOWER/TO_LOWER function
func Test_BuiltInToLower(t *testing.T) {
	runFunctionCases(t, builtInToLower, []functionCase{
		newFunctionCase("select lower(varchar_col)",
			wantColumn(types.T_varchar, []string{"hello", "world", "matrix", "matrix", "123abc", ""}),
			varcharCol("HELLO", "World", "matrix", "MaTrIx", "123ABC", "")),
		newFunctionCase("select lower(varchar_col) with NULL",
			wantColumn(types.T_varchar, []string{"hello", "", "world"}, 1),
			inputColumn(types.T_varchar, []string{"HELLO", "", "WORLD"}, 1)),
		newFunctionCase("select lower with special characters",
			wantColumn(types.T_varchar, []string{"hello@world", "test_123", "a-b-c"}),
			varcharCol("HELLO@WORLD", "TEST_123", "A-B-C")),
	})
}

// Test_AbsUInt64 tests ABS function for uint64 (identity function)
func Test_AbsUInt64(t *testing.T) {
	runFunctionCases(t, AbsUInt64, []functionCase{
		newFunctionCase("select abs(uint64_col)",
			wantColumn(types.T_uint64, []uint64{100, 0, 999, 18446744073709551615}),
			inputColumn(types.T_uint64, []uint64{100, 0, 999, 18446744073709551615})),
	})
}

// Test_AbsFloat64 tests ABS function for float64
func Test_AbsFloat64(t *testing.T) {
	runFunctionCases(t, AbsFloat64, []functionCase{
		newFunctionCase("select abs(float64_col)",
			wantColumn(types.T_float64, []float64{1.5, 2.5, 0.0, 100.123, 100.123, 999.999}),
			inputColumn(types.T_float64, []float64{1.5, -2.5, 0.0, 100.123, -100.123, -999.999})),
		newFunctionCase("select abs(float64_col) with NULL",
			wantColumn(types.T_float64, []float64{1.5, 0.0}, 1),
			inputColumn(types.T_float64, []float64{-1.5, 0.0}, 1)),
	})
}

// Test_AbsDecimal64 tests ABS function for decimal64
func Test_AbsDecimal64(t *testing.T) {
	runFunctionCases(t, AbsDecimal64, []functionCase{
		newFunctionCase("select abs(decimal64_col)",
			wantColumn(types.T_decimal64, []types.Decimal64{
				types.Decimal64(100),
				types.Decimal64(100),
				types.Decimal64(0),
				types.Decimal64(999),
			}),
			inputColumn(types.T_decimal64, []types.Decimal64{
				types.Decimal64(100),
				types.Decimal64(100).Minus(),
				types.Decimal64(0),
				types.Decimal64(999).Minus(),
			})),
	})
}

// Test_AbsDecimal128 tests ABS function for decimal128
func Test_AbsDecimal128(t *testing.T) {
	runFunctionCases(t, AbsDecimal128, []functionCase{
		newFunctionCase("select abs(decimal128_col)",
			wantColumn(types.T_decimal128, []types.Decimal128{
				{B0_63: 100, B64_127: 0},
				{B0_63: 100, B64_127: 0},
				{B0_63: 0, B64_127: 0},
				{B0_63: 999, B64_127: 0},
			}),
			inputColumn(types.T_decimal128, []types.Decimal128{
				{B0_63: 100, B64_127: 0},
				types.Decimal128{B0_63: 100, B64_127: 0}.Minus(),
				{B0_63: 0, B64_127: 0},
				types.Decimal128{B0_63: 999, B64_127: 0}.Minus(),
			})),
	})
}
