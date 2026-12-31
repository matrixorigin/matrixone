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

func Test_MinusFn_Numeric(t *testing.T) {
	cases := []functionCase{
		arithmeticCase("int8", types.T_int8,
			[]int8{10, 0, -5, 127, -128}, []int8{5, 0, -10, 1, -1}, []int8{5, 0, 5, 126, -127}),
		newFunctionCase("int8 NULL values", wantColumn(types.T_int8, []int8{5, 0, 0}, 1, 2),
			inputColumn(types.T_int8, []int8{10, 20, 0}, 2),
			inputColumn(types.T_int8, []int8{5, 0, 0}, 1)),
		newFunctionCase("int8 overflow",
			NewFunctionTestResult(types.T_int8.ToType(), true, []int8{0}, nil),
			inputColumn(types.T_int8, []int8{-128}),
			inputColumn(types.T_int8, []int8{1})),
		arithmeticCase("int16", types.T_int16,
			[]int16{1000, -500, 32767, 0}, []int16{500, -200, 1, 0}, []int16{500, -300, 32766, 0}),
		arithmeticCase("int32", types.T_int32,
			[]int32{100000, -50000, 2147483647, 0},
			[]int32{50000, -20000, 1, 0},
			[]int32{50000, -30000, 2147483646, 0}),
		arithmeticCase("int64", types.T_int64,
			[]int64{1000000000, -500000000, 9223372036854775807, 0},
			[]int64{500000000, -200000000, 1, 0},
			[]int64{500000000, -300000000, 9223372036854775806, 0}),
		arithmeticCase("uint8", types.T_uint8,
			[]uint8{255, 100, 10, 5}, []uint8{1, 50, 5, 5}, []uint8{254, 50, 5, 0}),
		newFunctionCase("uint8 underflow",
			NewFunctionTestResult(types.T_uint8.ToType(), true, []uint8{0}, nil),
			inputColumn(types.T_uint8, []uint8{0}),
			inputColumn(types.T_uint8, []uint8{1})),
		arithmeticCase("uint16", types.T_uint16,
			[]uint16{65535, 1000, 500}, []uint16{1, 500, 500}, []uint16{65534, 500, 0}),
		arithmeticCase("uint32", types.T_uint32,
			[]uint32{4294967295, 1000000, 500000}, []uint32{1, 500000, 500000}, []uint32{4294967294, 500000, 0}),
		arithmeticCase("uint64", types.T_uint64,
			[]uint64{18446744073709551615, 1000000000, 500000000},
			[]uint64{1, 500000000, 500000000},
			[]uint64{18446744073709551614, 500000000, 0}),
		arithmeticCase("bit", types.T_bit,
			[]uint64{255, 128, 64}, []uint64{1, 64, 64}, []uint64{254, 64, 0}),
		arithmeticCase("float32", types.T_float32,
			[]float32{10.5, -5.25, 0.0, 3.14159, math.MaxFloat32},
			[]float32{5.25, -2.75, 0.0, 1.0, 1.0},
			[]float32{5.25, -2.5, 0.0, 2.14159, math.MaxFloat32 - 1.0}),
		newFunctionCase("float32 NULL", wantColumn(types.T_float32, []float32{5.25, 0.0}, 1),
			inputColumn(types.T_float32, []float32{10.5, 0.0}, 1),
			inputColumn(types.T_float32, []float32{5.25, 1.0})),
		arithmeticCase("float64", types.T_float64,
			[]float64{10.5, -5.25, 0.0, 3.14159265359, math.MaxFloat64},
			[]float64{5.25, -2.75, 0.0, 1.0, 1.0},
			[]float64{5.25, -2.5, 0.0, 2.14159265359, math.MaxFloat64 - 1.0}),
		newFunctionCase("float64 NULL",
			wantColumn(types.T_float64, []float64{5.25, 0.0, 0.0}, 1, 2),
			inputColumn(types.T_float64, []float64{10.5, 0.0, 0.0}, 1),
			inputColumn(types.T_float64, []float64{5.25, 1.0, 0.0}, 2)),
	}
	runFunctionCases(t, minusFn, cases)
}

// Test_MinusFn_Decimal64 tests decimal64 subtraction
func Test_MinusFn_Decimal64(t *testing.T) {
	runFunctionCases(t, minusFn, []functionCase{
		newFunctionCase("select decimal64_col1 - decimal64_col2",
			wantColumn(types.T_decimal64, []types.Decimal64{900, 300, 0}),
			inputColumn(types.T_decimal64, []types.Decimal64{1000, 500, 250}),
			inputColumn(types.T_decimal64, []types.Decimal64{100, 200, 250})),
		newFunctionCase("select decimal64_col1 - decimal64_col2 with NULL",
			wantColumn(types.T_decimal64, []types.Decimal64{900, 0}, 1),
			inputColumn(types.T_decimal64, []types.Decimal64{1000, 0}, 1),
			inputColumn(types.T_decimal64, []types.Decimal64{100, 200})),
	})
}

// Test_MinusFn_Decimal128 tests decimal128 subtraction
func Test_MinusFn_Decimal128(t *testing.T) {
	runFunctionCases(t, minusFn, []functionCase{
		newFunctionCase("select decimal128_col1 - decimal128_col2",
			wantColumn(types.T_decimal128, []types.Decimal128{
				{B0_63: 9000, B64_127: 0},
				{B0_63: 3000, B64_127: 0},
				{B0_63: 0, B64_127: 0},
			}),
			inputColumn(types.T_decimal128, []types.Decimal128{
				{B0_63: 10000, B64_127: 0},
				{B0_63: 5000, B64_127: 0},
				{B0_63: 2500, B64_127: 0},
			}),
			inputColumn(types.T_decimal128, []types.Decimal128{
				{B0_63: 1000, B64_127: 0},
				{B0_63: 2000, B64_127: 0},
				{B0_63: 2500, B64_127: 0},
			})),
	})
}

// Test_MinusFn_Date tests date subtraction (returns int64 - number of days difference)
func Test_MinusFn_Date(t *testing.T) {
	runFunctionCases(t, minusFn, []functionCase{
		newFunctionCase("select date_col1 - date_col2",
			wantColumn(types.T_int64, []int64{10, 10, 0}),
			inputColumn(types.T_date, []types.Date{100, 50, 30}),
			inputColumn(types.T_date, []types.Date{90, 40, 30})),
		newFunctionCase("select date_col1 - date_col2 with NULL",
			wantColumn(types.T_int64, []int64{10, 0}, 1),
			inputColumn(types.T_date, []types.Date{100, 0}, 1),
			inputColumn(types.T_date, []types.Date{90, 40})),
	})
}

// Test_MinusFn_Datetime tests datetime subtraction (returns int64 - number of seconds difference)
func Test_MinusFn_Datetime(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	{
		// Create some datetime values
		dt1 := types.Datetime(1000000)
		dt2 := types.Datetime(500000)
		dt3 := types.Datetime(250000)
		dt4 := types.Datetime(200000)

		requireFunction(t, proc, minusFn,
			wantColumn(types.T_int64, []int64{dt1.DatetimeMinusWithSecond(dt2), dt3.DatetimeMinusWithSecond(dt4)}),
			inputColumn(types.T_datetime, []types.Datetime{dt1, dt3}),
			inputColumn(types.T_datetime, []types.Datetime{dt2, dt4}))
	}
}

// Test_MinusFn_ArrayFloat32 tests array_float32 subtraction
func Test_MinusFn_ArrayFloat32(t *testing.T) {
	runFunctionCases(t, minusFn, []functionCase{
		newFunctionCase("select array_float32_col1 - array_float32_col2",
			wantColumn(types.T_array_float32, [][]float32{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
			}),
			inputColumn(types.T_array_float32, [][]float32{
				{1.0, 2.0, 3.0},
				{10.0, 20.0, 30.0},
			}),
			inputColumn(types.T_array_float32, [][]float32{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
			})),
		newFunctionCase("select array_float32_col1 - array_float32_col2 with NULL",
			wantColumn(types.T_array_float32, [][]float32{
				{0.5, 1.0, 1.5},
				{},
			}, 1),
			inputColumn(types.T_array_float32, [][]float32{
				{1.0, 2.0, 3.0},
				{},
			}, 1),
			inputColumn(types.T_array_float32, [][]float32{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
			})),
	})
}

// Test_MinusFn_ArrayFloat64 tests array_float64 subtraction
func Test_MinusFn_ArrayFloat64(t *testing.T) {
	runFunctionCases(t, minusFn, []functionCase{
		newFunctionCase("select array_float64_col1 - array_float64_col2",
			wantColumn(types.T_array_float64, [][]float64{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
				{50.25, 100.25, 150.25},
			}),
			inputColumn(types.T_array_float64, [][]float64{
				{1.0, 2.0, 3.0},
				{10.0, 20.0, 30.0},
				{100.5, 200.5, 300.5},
			}),
			inputColumn(types.T_array_float64, [][]float64{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
				{50.25, 100.25, 150.25},
			})),
		newFunctionCase("select array_float64_col1 - array_float64_col2 with NULL",
			wantColumn(types.T_array_float64, [][]float64{
				{0.5, 1.0, 1.5},
				{},
				{},
			}, 1, 2),
			inputColumn(types.T_array_float64, [][]float64{
				{1.0, 2.0, 3.0},
				{},
				{100.5, 200.5, 300.5},
			}, 1),
			inputColumn(types.T_array_float64, [][]float64{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
				{},
			}, 2)),
	})
}

// Test_MinusFn_EdgeCases tests various edge cases
func Test_MinusFn_EdgeCases(t *testing.T) {
	runFunctionCases(t, minusFn, []functionCase{
		newFunctionCase("select int64_col - 0", wantColumn(types.T_int64, []int64{100, -50, 0}),
			int64Col(100, -50, 0),
			int64Col(0, 0, 0)),
		newFunctionCase("select int64_col - int64_col",
			wantColumn(types.T_int64, []int64{0, 0, 0}),
			int64Col(100, -50, 0),
			int64Col(100, -50, 0)),
	})
}
