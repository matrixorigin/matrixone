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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// Test_DivFn_Float32 tests float32 division
func Test_DivFn_Float32(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, divFn,
		wantColumn(types.T_float32, []float32{5.0, 25.0, 0.0, 5.0}),
		inputColumn(types.T_float32, []float32{10.0, 100.0, 0.0, 15.0}),
		inputColumn(types.T_float32, []float32{2.0, 4.0, 5.0, 3.0}))

	// Test division by zero (should return NULL per MySQL 8.0 behavior)
	{
		tc := functionCase{
			info: "select float32_col / 0",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float32, []float32{10.0}),
				inputColumn(types.T_float32, []float32{0.0}),
			},
			expect: wantColumn(types.T_float32, []float32{0.0}, 0), // NULL
		}
		tc.check(t, proc, divFn)
	}

	// Test with NULL
	requireFunction(t, proc, divFn, wantColumn(types.T_float32, []float32{5.0, 0.0}, 1),
		inputColumn(types.T_float32, []float32{10.0, 0.0}, 1),
		inputColumn(types.T_float32, []float32{2.0, 5.0}))
}

// Test_DivFn_Float64 tests float64 division
func Test_DivFn_Float64(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, divFn,
		wantColumn(types.T_float64, []float64{5.0, 25.0, 0.0, 5.0, 0.3333333333333333}),
		inputColumn(types.T_float64, []float64{10.0, 100.0, 0.0, 22.5, 1.0}),
		inputColumn(types.T_float64, []float64{2.0, 4.0, 5.0, 4.5, 3.0}))

	// Test division by zero (should return NULL per MySQL 8.0 behavior)
	{
		tc := functionCase{
			info: "select float64_col / 0",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float64, []float64{10.0}),
				inputColumn(types.T_float64, []float64{0.0}),
			},
			expect: wantColumn(types.T_float64, []float64{0.0}, 0), // NULL
		}
		tc.check(t, proc, divFn)
	}
}

// Test_DivFn_ArrayFloat32 tests array_float32 element-wise division
func Test_DivFn_ArrayFloat32(t *testing.T) {
	runFunctionCases(t, divFn, []functionCase{
		newFunctionCase("select array_float32_col1 / array_float32_col2",
			wantColumn(types.T_array_float32, [][]float32{
				{5.0, 5.0, 6.0},
				{10.0, 10.0, 5.0},
			}),
			inputColumn(types.T_array_float32, [][]float32{
				{10.0, 20.0, 30.0},
				{100.0, 50.0, 25.0},
			}),
			inputColumn(types.T_array_float32, [][]float32{
				{2.0, 4.0, 5.0},
				{10.0, 5.0, 5.0},
			})),
	})
}

// Test_DivFn_ArrayFloat64 tests array_float64 element-wise division
func Test_DivFn_ArrayFloat64(t *testing.T) {
	runFunctionCases(t, divFn, []functionCase{
		newFunctionCase("select array_float64_col1 / array_float64_col2",
			wantColumn(types.T_array_float64, [][]float64{
				{5.0, 5.0, 6.0},
				{10.0, 10.0, 5.0},
			}),
			inputColumn(types.T_array_float64, [][]float64{
				{10.0, 20.0, 30.0},
				{100.0, 50.0, 25.0},
			}),
			inputColumn(types.T_array_float64, [][]float64{
				{2.0, 4.0, 5.0},
				{10.0, 5.0, 5.0},
			})),
	})
}

// Test_IntegerDivFn tests integer division (DIV operator)
func Test_IntegerDivFn(t *testing.T) {
	runFunctionCases(t, integerDivFn, []functionCase{
		newFunctionCase("select float32_col1 DIV float32_col2",
			wantColumn(types.T_int64, []int64{5, 8, 14, 2}),
			inputColumn(types.T_float32, []float32{10.5, 25.7, 100.0, 7.2}),
			inputColumn(types.T_float32, []float32{2.0, 3.0, 7.0, 2.5})),
		newFunctionCase("select float64_col1 DIV float64_col2",
			wantColumn(types.T_int64, []int64{5, 8, 14, 2}),
			inputColumn(types.T_float64, []float64{10.5, 25.7, 100.0, 7.2}),
			inputColumn(types.T_float64, []float64{2.0, 3.0, 7.0, 2.5})),
		newFunctionCase("select float64_col1 DIV float64_col2 with NULL",
			wantColumn(types.T_int64, []int64{5, 0}, 1),
			inputColumn(types.T_float64, []float64{10.0, 0.0}, 1),
			inputColumn(types.T_float64, []float64{2.0, 3.0})),
	})
}

// Test_ModFn tests modulo operation
func Test_ModFn(t *testing.T) {
	runFunctionCases(t, modFn, []functionCase{
		newFunctionCase("select int8_col1 % int8_col2",
			wantColumn(types.T_int8, []int8{1, 4, 9, -1, 1}),
			inputColumn(types.T_int8, []int8{10, 25, 100, -10, 7}),
			inputColumn(types.T_int8, []int8{3, 7, 13, 3, -2})),
		newFunctionCase("select int64_col1 % int64_col2",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				// 1000 % 7 = 6, 2500 % 13 = 4, 10000 % 127 = 94, -1000 % 7 = -6
				[]int64{6, 4, 94, -6}, []bool{false, false, false, false}),
			int64Col(1000, 2500, 10000, -1000),
			int64Col(7, 13, 127, 7)),
		newFunctionCase("select uint64_col1 % uint64_col2",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				// 1000 % 7 = 6, 2500 % 13 = 4, 10000 % 127 = 94
				[]uint64{6, 4, 94}, []bool{false, false, false}),
			inputColumn(types.T_uint64, []uint64{1000, 2500, 10000}),
			inputColumn(types.T_uint64, []uint64{7, 13, 127})),
		newFunctionCase("select float32_col1 % float32_col2",
			NewFunctionTestResult(types.T_float32.ToType(), false,
				[]float32{
					float32(math.Mod(10.5, 3.0)),   // 1.5
					float32(math.Mod(7.0, 3.0)),    // 1.0
					float32(math.Mod(100.0, 13.0)), // 9.0
				}, []bool{false, false, false}),
			inputColumn(types.T_float32, []float32{10.5, 7.0, 100.0}),
			inputColumn(types.T_float32, []float32{3.0, 3.0, 13.0})),
		newFunctionCase("select float64_col1 % float64_col2",
			NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{
					math.Mod(10.5, 3.0),   // 1.5
					math.Mod(7.0, 3.0),    // 1.0
					math.Mod(100.0, 13.0), // 9.0
					math.Mod(8.0, 2.5),    // 0.5
				}, []bool{false, false, false, false}),
			inputColumn(types.T_float64, []float64{10.5, 7.0, 100.0, 8.0}),
			inputColumn(types.T_float64, []float64{3.0, 3.0, 13.0, 2.5})),
		newFunctionCase("select int64_col1 % int64_col2 with NULL",
			wantColumn(types.T_int64, []int64{2, 0}, 1),
			inputColumn(types.T_int64, []int64{100, 0}, 1),
			int64Col(7, 13)),
	})
}
