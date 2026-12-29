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
	"github.com/stretchr/testify/require"
)

func Test_MinusFn_Numeric(t *testing.T) {
	cases := []tcTemp{
		arithmeticCase("int8", types.T_int8,
			[]int8{10, 0, -5, 127, -128}, []int8{5, 0, -10, 1, -1}, []int8{5, 0, 5, 126, -127}),
		{
			info: "int8 NULL values",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int8.ToType(), []int8{10, 20, 0}, []bool{false, false, true}),
				NewFunctionTestInput(types.T_int8.ToType(), []int8{5, 0, 0}, []bool{false, true, false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), false, []int8{5, 0, 0}, []bool{false, true, true}),
		},
		{
			info: "int8 overflow",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int8.ToType(), []int8{-128}, []bool{false}),
				NewFunctionTestInput(types.T_int8.ToType(), []int8{1}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), true, []int8{0}, []bool{false}),
		},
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
		{
			info: "uint8 underflow",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, []bool{false}),
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{1}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_uint8.ToType(), true, []uint8{0}, []bool{false}),
		},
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
		{
			info: "float32 NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float32.ToType(), []float32{10.5, 0.0}, []bool{false, true}),
				NewFunctionTestInput(types.T_float32.ToType(), []float32{5.25, 1.0}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_float32.ToType(), false, []float32{5.25, 0.0}, []bool{false, true}),
		},
		arithmeticCase("float64", types.T_float64,
			[]float64{10.5, -5.25, 0.0, 3.14159265359, math.MaxFloat64},
			[]float64{5.25, -2.75, 0.0, 1.0, 1.0},
			[]float64{5.25, -2.5, 0.0, 2.14159265359, math.MaxFloat64 - 1.0}),
		{
			info: "float64 NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(), []float64{10.5, 0.0, 0.0}, []bool{false, true, false}),
				NewFunctionTestInput(types.T_float64.ToType(), []float64{5.25, 1.0, 0.0}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false, []float64{5.25, 0.0, 0.0}, []bool{false, true, true}),
		},
	}
	runArithmeticCases(t, minusFn, cases)
}

// Test_MinusFn_Decimal64 tests decimal64 subtraction
func Test_MinusFn_Decimal64(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select decimal64_col1 - decimal64_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{1000, 500, 250}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{100, 200, 250}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal64.ToType(), false,
				[]types.Decimal64{900, 300, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test decimal64 with NULL values
	{
		tc := tcTemp{
			info: "select decimal64_col1 - decimal64_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{1000, 0}, []bool{false, true}),
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{100, 200}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal64.ToType(), false,
				[]types.Decimal64{900, 0}, []bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MinusFn_Decimal128 tests decimal128 subtraction
func Test_MinusFn_Decimal128(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select decimal128_col1 - decimal128_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal128.ToType(),
					[]types.Decimal128{
						{B0_63: 10000, B64_127: 0},
						{B0_63: 5000, B64_127: 0},
						{B0_63: 2500, B64_127: 0},
					},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_decimal128.ToType(),
					[]types.Decimal128{
						{B0_63: 1000, B64_127: 0},
						{B0_63: 2000, B64_127: 0},
						{B0_63: 2500, B64_127: 0},
					},
					[]bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal128.ToType(), false,
				[]types.Decimal128{
					{B0_63: 9000, B64_127: 0},
					{B0_63: 3000, B64_127: 0},
					{B0_63: 0, B64_127: 0},
				},
				[]bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MinusFn_Date tests date subtraction (returns int64 - number of days difference)
func Test_MinusFn_Date(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select date_col1 - date_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(),
					[]types.Date{100, 50, 30}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_date.ToType(),
					[]types.Date{90, 40, 30}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{10, 10, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test date subtraction with NULL
	{
		tc := tcTemp{
			info: "select date_col1 - date_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(),
					[]types.Date{100, 0}, []bool{false, true}),
				NewFunctionTestInput(types.T_date.ToType(),
					[]types.Date{90, 40}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{10, 0}, []bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MinusFn_Datetime tests datetime subtraction (returns int64 - number of seconds difference)
func Test_MinusFn_Datetime(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		// Create some datetime values
		dt1 := types.Datetime(1000000)
		dt2 := types.Datetime(500000)
		dt3 := types.Datetime(250000)
		dt4 := types.Datetime(200000)

		tc := tcTemp{
			info: "select datetime_col1 - datetime_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToType(),
					[]types.Datetime{dt1, dt3}, []bool{false, false}),
				NewFunctionTestInput(types.T_datetime.ToType(),
					[]types.Datetime{dt2, dt4}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{dt1.DatetimeMinusWithSecond(dt2), dt3.DatetimeMinusWithSecond(dt4)}, []bool{false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MinusFn_ArrayFloat32 tests array_float32 subtraction
func Test_MinusFn_ArrayFloat32(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select array_float32_col1 - array_float32_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{1.0, 2.0, 3.0},
						{10.0, 20.0, 30.0},
					},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{0.5, 1.0, 1.5},
						{5.0, 10.0, 15.0},
					},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_array_float32.ToType(), false,
				[][]float32{
					{0.5, 1.0, 1.5},
					{5.0, 10.0, 15.0},
				},
				[]bool{false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test array_float32 with NULL
	{
		tc := tcTemp{
			info: "select array_float32_col1 - array_float32_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{1.0, 2.0, 3.0},
						{},
					},
					[]bool{false, true}),
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{0.5, 1.0, 1.5},
						{5.0, 10.0, 15.0},
					},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_array_float32.ToType(), false,
				[][]float32{
					{0.5, 1.0, 1.5},
					{},
				},
				[]bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MinusFn_ArrayFloat64 tests array_float64 subtraction
func Test_MinusFn_ArrayFloat64(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select array_float64_col1 - array_float64_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float64.ToType(),
					[][]float64{
						{1.0, 2.0, 3.0},
						{10.0, 20.0, 30.0},
						{100.5, 200.5, 300.5},
					},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_array_float64.ToType(),
					[][]float64{
						{0.5, 1.0, 1.5},
						{5.0, 10.0, 15.0},
						{50.25, 100.25, 150.25},
					},
					[]bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_array_float64.ToType(), false,
				[][]float64{
					{0.5, 1.0, 1.5},
					{5.0, 10.0, 15.0},
					{50.25, 100.25, 150.25},
				},
				[]bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test array_float64 with NULL
	{
		tc := tcTemp{
			info: "select array_float64_col1 - array_float64_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float64.ToType(),
					[][]float64{
						{1.0, 2.0, 3.0},
						{},
						{100.5, 200.5, 300.5},
					},
					[]bool{false, true, false}),
				NewFunctionTestInput(types.T_array_float64.ToType(),
					[][]float64{
						{0.5, 1.0, 1.5},
						{5.0, 10.0, 15.0},
						{},
					},
					[]bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_array_float64.ToType(), false,
				[][]float64{
					{0.5, 1.0, 1.5},
					{},
					{},
				},
				[]bool{false, true, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MinusFn_EdgeCases tests various edge cases
func Test_MinusFn_EdgeCases(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test subtracting zero
	{
		tc := tcTemp{
			info: "select int64_col - 0",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{100, -50, 0}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{0, 0, 0}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{100, -50, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test subtracting from itself (result should be zero)
	{
		tc := tcTemp{
			info: "select int64_col - int64_col",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{100, -50, 0}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{100, -50, 0}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{0, 0, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, minusFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}
