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

// Test_RoundUint64 tests ROUND function for uint64
// This complex function handles different precision levels and calls multiple helper functions
func Test_RoundUint64(t *testing.T) {
	runFunctionCases(t, RoundUint64, []functionCase{
		newFunctionCase("select round(uint64_col, 0)",
			wantColumn(types.T_uint64, []uint64{123, 456, 789, 1000}),
			inputColumn(types.T_uint64, []uint64{123, 456, 789, 1000}),
			constColumn(types.T_int64, []int64{0})),
		newFunctionCase("select round(uint64_col, -1)",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				// 123->120, 456->460, 785->790
				[]uint64{120, 460, 790}, []bool{false, false, false}),
			inputColumn(types.T_uint64, []uint64{123, 456, 785}),
			constColumn(types.T_int64, []int64{-1})),
		newFunctionCase("select round(uint64_col, -2)",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				// 1004->1000, 1995->2000
				[]uint64{1000, 2000}, []bool{false, false}),
			inputColumn(types.T_uint64, []uint64{1004, 1995}),
			constColumn(types.T_int64, []int64{-2})),
	})
}

// Test_RoundInt64 tests ROUND function for int64
func Test_RoundInt64(t *testing.T) {
	runFunctionCases(t, RoundInt64, []functionCase{
		newFunctionCase("select round(int64_col, -1)",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				// 123->120, -456->-460, 785->790
				[]int64{120, -460, 790}, []bool{false, false, false}),
			int64Col(123, -456, 785),
			constColumn(types.T_int64, []int64{-1})),
		newFunctionCase("select round(int64_col, -2)",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				// -1004->-1100 (step2=-4, step1-100), 1995->2000, 1050->1100
				[]int64{-1100, 2000, 1100}, []bool{false, false, false}),
			int64Col(-1004, 1995, 1050),
			constColumn(types.T_int64, []int64{-2})),
		newFunctionCase("select round(int64_col, 0)",
			wantColumn(types.T_int64, []int64{100, -200, 0}),
			int64Col(100, -200, 0),
			constColumn(types.T_int64, []int64{0})),
	})
}

// Test_RoundFloat64 tests ROUND function for float64
// This is particularly complex as it handles both positive and negative precision
func Test_RoundFloat64(t *testing.T) {
	runFunctionCases(t, RoundFloat64, []functionCase{
		newFunctionCase("select round(float64_col, 0)",
			wantColumn(types.T_float64, []float64{1.0, 2.0, 2.0, -1.0, -2.0, -2.0}),
			inputColumn(types.T_float64, []float64{1.4, 1.5, 1.6, -1.4, -1.5, -1.6}),
			constColumn(types.T_int64, []int64{0})),
		newFunctionCase("select round(float64_col, 2)",
			wantColumn(types.T_float64, []float64{1.23, 1.24, 1.24, -1.23, -1.24}),
			inputColumn(types.T_float64, []float64{1.234, 1.235, 1.236, -1.234, -1.235}),
			constColumn(types.T_int64, []int64{2})),
		newFunctionCase("select round(float64_col, -1)",
			NewFunctionTestResult(types.T_float64.ToType(), false,
				// 14->10, 15->20, 16->20, 24->20, 26->30 (RoundToEven: 1.5->2, 2.5->2)
				[]float64{10.0, 20.0, 20.0, 20.0, 30.0}, []bool{false, false, false, false, false}),
			inputColumn(types.T_float64, []float64{14.0, 15.0, 16.0, 24.0, 26.0}),
			constColumn(types.T_int64, []int64{-1})),
	})
}

// Test_CeilFloat64 tests CEIL function for float64
func Test_CeilFloat64(t *testing.T) {
	runFunctionCases(t, CeilFloat64, []functionCase{
		newFunctionCase("select ceil(float64_col, 0)",
			wantColumn(types.T_float64, []float64{2.0, 2.0, -1.0, -1.0, 0.0, 6.0}),
			inputColumn(types.T_float64, []float64{1.1, 1.9, -1.1, -1.9, 0.0, 5.5}),
			constColumn(types.T_int64, []int64{0})),
		newFunctionCase("select ceil(float64_col, 1)",
			wantColumn(types.T_float64, []float64{1.2, 1.2, -1.1, -1.1}),
			inputColumn(types.T_float64, []float64{1.12, 1.19, -1.12, -1.19}),
			constColumn(types.T_int64, []int64{1})),
	})
}

// Test_FloorFloat64 tests FLOOR function for float64
func Test_FloorFloat64(t *testing.T) {
	runFunctionCases(t, FloorFloat64, []functionCase{
		newFunctionCase("select floor(float64_col, 0)",
			wantColumn(types.T_float64, []float64{1.0, 1.0, -2.0, -2.0, 0.0, 5.0}),
			inputColumn(types.T_float64, []float64{1.1, 1.9, -1.1, -1.9, 0.0, 5.5}),
			constColumn(types.T_int64, []int64{0})),
		newFunctionCase("select floor(float64_col, 1)",
			wantColumn(types.T_float64, []float64{1.1, 1.1, -1.2, -1.2}),
			inputColumn(types.T_float64, []float64{1.12, 1.19, -1.12, -1.19}),
			constColumn(types.T_int64, []int64{1})),
		newFunctionCase("select floor(float64_col, -1)",
			wantColumn(types.T_float64, []float64{10.0, 10.0, 10.0, -20.0, -20.0}),
			inputColumn(types.T_float64, []float64{14.0, 15.0, 19.0, -14.0, -19.0}),
			constColumn(types.T_int64, []int64{-1})),
	})
}

// Test_CeilInt64 tests CEIL function for int64
func Test_CeilInt64(t *testing.T) {
	runFunctionCases(t, CeilInt64, []functionCase{
		newFunctionCase("select ceil(int64_col, -1)",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				// 14->20, 15->20, 19->20, -14->-10, -19->-10, 11->20, -11->-10
				[]int64{20, 20, 20, -10, -10, 20, -10}, []bool{false, false, false, false, false, false, false}),
			int64Col(14, 15, 19, -14, -19, 11, -11),
			constColumn(types.T_int64, []int64{-1})),
	})
}

// Test_FloorInt64 tests FLOOR function for int64
func Test_FloorInt64(t *testing.T) {
	runFunctionCases(t, FloorInt64, []functionCase{
		newFunctionCase("select floor(int64_col, -1)",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				// 14->10, 15->10, 19->10, -14->-20, -19->-20, 11->10, -11->-20
				[]int64{10, 10, 10, -20, -20, 10, -20}, []bool{false, false, false, false, false, false, false}),
			int64Col(14, 15, 19, -14, -19, 11, -11),
			constColumn(types.T_int64, []int64{-1})),
		newFunctionCase("select floor(int64_col, 0)",
			wantColumn(types.T_int64, []int64{123, -456, 0}),
			int64Col(123, -456, 0),
			constColumn(types.T_int64, []int64{0})),
	})
}

// Test_FloorUint64 tests FLOOR function for uint64
func Test_FloorUint64(t *testing.T) {
	runFunctionCases(t, FloorUInt64, []functionCase{
		newFunctionCase("select floor(uint64_col, -1)",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				// 14->10, 15->10, 19->10, 11->10, 99->90
				[]uint64{10, 10, 10, 10, 90}, []bool{false, false, false, false, false}),
			inputColumn(types.T_uint64, []uint64{14, 15, 19, 11, 99}),
			constColumn(types.T_int64, []int64{-1})),
		newFunctionCase("select floor(uint64_col, -2)",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				// 149->100, 150->100, 199->100, 250->200
				[]uint64{100, 100, 100, 200}, []bool{false, false, false, false}),
			inputColumn(types.T_uint64, []uint64{149, 150, 199, 250}),
			constColumn(types.T_int64, []int64{-2})),
	})
}

// Test_CeilUint64 tests CEIL function for uint64
func Test_CeilUint64(t *testing.T) {
	runFunctionCases(t, CeilUint64, []functionCase{
		newFunctionCase("select ceil(uint64_col, -1)",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				// 11->20, 14->20, 15->20, 19->20, 20->20
				[]uint64{20, 20, 20, 20, 20}, []bool{false, false, false, false, false}),
			inputColumn(types.T_uint64, []uint64{11, 14, 15, 19, 20}),
			constColumn(types.T_int64, []int64{-1})),
	})
}
