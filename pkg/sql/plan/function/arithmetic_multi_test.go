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

func Test_MultiFn_Numeric(t *testing.T) {
	cases := []tcTemp{
		arithmeticCase("int8", types.T_int8,
			[]int8{5, -4, 0, 10, -10}, []int8{3, 2, 5, 0, -1}, []int8{15, -8, 0, 0, 10}),
		{
			info: "int8 NULL values",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int8.ToType(), []int8{5, 10, 0}, []bool{false, false, true}),
				NewFunctionTestInput(types.T_int8.ToType(), []int8{3, 0, 5}, []bool{false, true, false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), false, []int8{15, 0, 0}, []bool{false, true, true}),
		},
		{
			info: "int8 overflow",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int8.ToType(), []int8{64}, []bool{false}),
				NewFunctionTestInput(types.T_int8.ToType(), []int8{2}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), true, []int8{0}, []bool{false}),
		},
		arithmeticCase("int16", types.T_int16,
			[]int16{100, -50, 0, 256}, []int16{5, 4, 10, 2}, []int16{500, -200, 0, 512}),
		arithmeticCase("int32", types.T_int32,
			[]int32{1000, -500, 0, 65536}, []int32{50, 40, 100, 2}, []int32{50000, -20000, 0, 131072}),
		arithmeticCase("int64", types.T_int64,
			[]int64{1000000, -500000, 0, 123456789},
			[]int64{500, 400, 1000, 2},
			[]int64{500000000, -200000000, 0, 246913578}),
		arithmeticCase("uint8", types.T_uint8,
			[]uint8{10, 5, 0, 15}, []uint8{2, 3, 10, 2}, []uint8{20, 15, 0, 30}),
		{
			info: "uint8 overflow",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{128}, []bool{false}),
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{2}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_uint8.ToType(), true, []uint8{0}, []bool{false}),
		},
		arithmeticCase("uint16", types.T_uint16,
			[]uint16{1000, 500, 0, 256}, []uint16{5, 4, 10, 2}, []uint16{5000, 2000, 0, 512}),
		arithmeticCase("uint32", types.T_uint32,
			[]uint32{100000, 50000, 0, 65536}, []uint32{50, 40, 100, 2}, []uint32{5000000, 2000000, 0, 131072}),
		arithmeticCase("uint64", types.T_uint64,
			[]uint64{1000000, 500000, 0, 123456789},
			[]uint64{500, 400, 1000, 2},
			[]uint64{500000000, 200000000, 0, 246913578}),
		arithmeticCase("bit", types.T_bit,
			[]uint64{10, 5, 0, 256}, []uint64{2, 3, 10, 2}, []uint64{20, 15, 0, 512}),
		arithmeticCase("float32", types.T_float32,
			[]float32{2.5, -3.0, 0.0, 1.5, 10.0},
			[]float32{4.0, 2.0, 5.5, 2.0, 0.1},
			[]float32{10.0, -6.0, 0.0, 3.0, 1.0}),
		{
			info: "float32 NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float32.ToType(), []float32{2.5, 0.0}, []bool{false, true}),
				NewFunctionTestInput(types.T_float32.ToType(), []float32{4.0, 5.5}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_float32.ToType(), false, []float32{10.0, 0.0}, []bool{false, true}),
		},
		arithmeticCase("float32 special values", types.T_float32,
			[]float32{1.0, -1.0, 2.0},
			[]float32{0.0, 0.0, math.MaxFloat32 / 2},
			[]float32{0.0, 0.0, math.MaxFloat32}),
		arithmeticCase("float64", types.T_float64,
			[]float64{2.5, -3.0, 0.0, 1.5, 10.0},
			[]float64{4.0, 2.0, 5.5, 2.0, 0.1},
			[]float64{10.0, -6.0, 0.0, 3.0, 1.0}),
		{
			info: "float64 NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(), []float64{2.5, 0.0, 0.0}, []bool{false, true, false}),
				NewFunctionTestInput(types.T_float64.ToType(), []float64{4.0, 5.5, 0.0}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false, []float64{10.0, 0.0, 0.0}, []bool{false, true, true}),
		},
		arithmeticCase("float64 high precision", types.T_float64,
			[]float64{3.14159265359, 2.71828182846, 1.41421356237},
			[]float64{2.0, 3.0, 1.41421356237},
			[]float64{6.28318530718, 8.15484548538, 2.0}),
	}
	runArithmeticCases(t, multiFn, cases)
}

// Test_MultiFn_Decimal64 tests decimal64 multiplication
func Test_MultiFn_Decimal64(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select decimal64_col1 * decimal64_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{100, 50, 25}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{10, 20, 4}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal128.ToType(), false,
				[]types.Decimal128{
					{B0_63: 1000, B64_127: 0},
					{B0_63: 1000, B64_127: 0},
					{B0_63: 100, B64_127: 0},
				},
				[]bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test decimal64 with NULL values
	{
		tc := tcTemp{
			info: "select decimal64_col1 * decimal64_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{100, 0}, []bool{false, true}),
				NewFunctionTestInput(types.T_decimal64.ToType(),
					[]types.Decimal64{10, 20}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal128.ToType(), false,
				[]types.Decimal128{
					{B0_63: 1000, B64_127: 0},
					{B0_63: 0, B64_127: 0},
				},
				[]bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MultiFn_Decimal128 tests decimal128 multiplication
func Test_MultiFn_Decimal128(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select decimal128_col1 * decimal128_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal128.ToType(),
					[]types.Decimal128{
						{B0_63: 1000, B64_127: 0},
						{B0_63: 500, B64_127: 0},
						{B0_63: 250, B64_127: 0},
					},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_decimal128.ToType(),
					[]types.Decimal128{
						{B0_63: 10, B64_127: 0},
						{B0_63: 20, B64_127: 0},
						{B0_63: 4, B64_127: 0},
					},
					[]bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal128.ToType(), false,
				[]types.Decimal128{
					{B0_63: 10000, B64_127: 0},
					{B0_63: 10000, B64_127: 0},
					{B0_63: 1000, B64_127: 0},
				},
				[]bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test decimal128 with NULL values
	{
		tc := tcTemp{
			info: "select decimal128_col1 * decimal128_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal128.ToType(),
					[]types.Decimal128{
						{B0_63: 1000, B64_127: 0},
						{B0_63: 0, B64_127: 0},
					},
					[]bool{false, true}),
				NewFunctionTestInput(types.T_decimal128.ToType(),
					[]types.Decimal128{
						{B0_63: 10, B64_127: 0},
						{B0_63: 20, B64_127: 0},
					},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_decimal128.ToType(), false,
				[]types.Decimal128{
					{B0_63: 10000, B64_127: 0},
					{B0_63: 0, B64_127: 0},
				},
				[]bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MultiFn_ArrayFloat32 tests array_float32 multiplication (element-wise)
func Test_MultiFn_ArrayFloat32(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select array_float32_col1 * array_float32_col2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{1.0, 2.0, 3.0},
						{10.0, 20.0, 30.0},
					},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{2.0, 3.0, 4.0},
						{0.5, 0.25, 0.1},
					},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_array_float32.ToType(), false,
				[][]float32{
					{2.0, 6.0, 12.0},
					{5.0, 5.0, 3.0},
				},
				[]bool{false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test array_float32 with NULL
	{
		tc := tcTemp{
			info: "select array_float32_col1 * array_float32_col2 with NULL",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{1.0, 2.0, 3.0},
						{},
					},
					[]bool{false, true}),
				NewFunctionTestInput(types.T_array_float32.ToType(),
					[][]float32{
						{2.0, 3.0, 4.0},
						{0.5, 0.25, 0.1},
					},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_array_float32.ToType(), false,
				[][]float32{
					{2.0, 6.0, 12.0},
					{},
				},
				[]bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MultiFn_ArrayFloat64 tests array_float64 multiplication (element-wise)
func Test_MultiFn_ArrayFloat64(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "select array_float64_col1 * array_float64_col2",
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
						{2.0, 3.0, 4.0},
						{0.5, 0.25, 0.1},
						{2.0, 2.0, 2.0},
					},
					[]bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_array_float64.ToType(), false,
				[][]float64{
					{2.0, 6.0, 12.0},
					{5.0, 5.0, 3.0},
					{201.0, 401.0, 601.0},
				},
				[]bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test array_float64 with NULL
	{
		tc := tcTemp{
			info: "select array_float64_col1 * array_float64_col2 with NULL",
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
						{2.0, 3.0, 4.0},
						{0.5, 0.25, 0.1},
						{},
					},
					[]bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_array_float64.ToType(), false,
				[][]float64{
					{2.0, 6.0, 12.0},
					{},
					{},
				},
				[]bool{false, true, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// Test_MultiFn_EdgeCases tests various edge cases
func Test_MultiFn_EdgeCases(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test multiplying by one (identity)
	{
		tc := tcTemp{
			info: "select int64_col * 1",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{100, -50, 0}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{1, 1, 1}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{100, -50, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test multiplying by zero
	{
		tc := tcTemp{
			info: "select int64_col * 0",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{100, -50, 123456789}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{0, 0, 0}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{0, 0, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test multiplying by negative one (negation)
	{
		tc := tcTemp{
			info: "select int64_col * -1",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{100, -50, 0}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{-1, -1, -1}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{-100, 50, 0}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	// Test commutative property (a * b = b * a)
	{
		tc := tcTemp{
			info: "test commutative property of multiplication",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{7, 13, 29}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{13, 7, 3}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{91, 91, 87}, []bool{false, false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, multiFn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}
