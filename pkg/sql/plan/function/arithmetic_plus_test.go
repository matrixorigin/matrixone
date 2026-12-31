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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func Test_PlusFn_Numeric(t *testing.T) {
	cases := []functionCase{
		arithmeticCase("int8", types.T_int8,
			[]int8{10, -5, 0, 50, -60}, []int8{5, -10, 0, 30, -20}, []int8{15, -15, 0, 80, -80}),
		newFunctionCase("int8 NULL values", wantColumn(types.T_int8, []int8{15, 0, 0}, 1, 2),
			inputColumn(types.T_int8, []int8{10, 20, 0}, 2),
			inputColumn(types.T_int8, []int8{5, 0, 0}, 1)),
		newFunctionCase("int8 overflow",
			NewFunctionTestResult(types.T_int8.ToType(), true, []int8{0}, nil),
			inputColumn(types.T_int8, []int8{127}),
			inputColumn(types.T_int8, []int8{1})),
		arithmeticCase("int16", types.T_int16,
			[]int16{1000, -500, 0, 16000}, []int16{500, -200, 0, 16000}, []int16{1500, -700, 0, 32000}),
		arithmeticCase("int32", types.T_int32,
			[]int32{100000, -50000, 0, 1000000000},
			[]int32{50000, -20000, 0, 1000000000},
			[]int32{150000, -70000, 0, 2000000000}),
		arithmeticCase("int64", types.T_int64,
			[]int64{1000000000, -500000000, 0, 4000000000000000000},
			[]int64{500000000, -200000000, 0, 4000000000000000000},
			[]int64{1500000000, -700000000, 0, 8000000000000000000}),
		arithmeticCase("uint8", types.T_uint8,
			[]uint8{100, 50, 0, 128}, []uint8{50, 25, 0, 127}, []uint8{150, 75, 0, 255}),
		newFunctionCase("uint8 overflow",
			NewFunctionTestResult(types.T_uint8.ToType(), true, []uint8{0}, nil),
			inputColumn(types.T_uint8, []uint8{255}),
			inputColumn(types.T_uint8, []uint8{1})),
		arithmeticCase("uint16", types.T_uint16,
			[]uint16{30000, 1000, 0, 32767}, []uint16{30000, 500, 0, 32768}, []uint16{60000, 1500, 0, 65535}),
		arithmeticCase("uint32", types.T_uint32,
			[]uint32{2000000000, 1000000, 0, 2147483647},
			[]uint32{2000000000, 500000, 0, 2147483648},
			[]uint32{4000000000, 1500000, 0, 4294967295}),
		arithmeticCase("uint64", types.T_uint64,
			[]uint64{9000000000000000000, 1000000000, 0, 9223372036854775807},
			[]uint64{9000000000000000000, 500000000, 0, 9223372036854775808},
			[]uint64{18000000000000000000, 1500000000, 0, 18446744073709551615}),
		arithmeticCase("bit", types.T_bit,
			[]uint64{128, 64, 0, 100}, []uint64{64, 32, 0, 200}, []uint64{192, 96, 0, 300}),
		arithmeticCase("float32", types.T_float32,
			[]float32{10.5, -5.25, 0.0, 3.14159, 1.0},
			[]float32{5.25, -2.75, 0.0, 2.71828, 2.5},
			[]float32{15.75, -8.0, 0.0, 5.85987, 3.5}),
		newFunctionCase("float32 NULL", wantColumn(types.T_float32, []float32{15.75, 0.0}, 1),
			inputColumn(types.T_float32, []float32{10.5, 0.0}, 1),
			inputColumn(types.T_float32, []float32{5.25, 1.0})),
		arithmeticCase("float64", types.T_float64,
			[]float64{10.5, -5.25, 0.0, 3.14159265359, 1.23456789},
			[]float64{5.25, -2.75, 0.0, 2.71828182846, 9.87654321},
			[]float64{15.75, -8.0, 0.0, 5.85987448205, 11.1111111}),
		newFunctionCase("float64 NULL",
			wantColumn(types.T_float64, []float64{15.75, 0.0, 0.0}, 1, 2),
			inputColumn(types.T_float64, []float64{10.5, 0.0, 0.0}, 1),
			inputColumn(types.T_float64, []float64{5.25, 1.0, 0.0}, 2)),
	}
	runFunctionCases(t, plusFn, cases)
}

// Test_PlusFn_Decimal64 tests decimal64 addition
func Test_PlusFn_Decimal64(t *testing.T) {
	runFunctionCases(t, plusFn, []functionCase{
		newFunctionCase("select decimal64_col1 + decimal64_col2",
			wantColumn(types.T_decimal64, []types.Decimal64{1100, 700, 500}),
			inputColumn(types.T_decimal64, []types.Decimal64{1000, 500, 250}),
			inputColumn(types.T_decimal64, []types.Decimal64{100, 200, 250})),
		newFunctionCase("select decimal64_col1 + decimal64_col2 with NULL",
			wantColumn(types.T_decimal64, []types.Decimal64{1100, 0}, 1),
			inputColumn(types.T_decimal64, []types.Decimal64{1000, 0}, 1),
			inputColumn(types.T_decimal64, []types.Decimal64{100, 200})),
	})
}

// Test_PlusFn_Decimal128 tests decimal128 addition
func Test_PlusFn_Decimal128(t *testing.T) {
	runFunctionCases(t, plusFn, []functionCase{
		newFunctionCase("select decimal128_col1 + decimal128_col2",
			wantColumn(types.T_decimal128, []types.Decimal128{
				{B0_63: 11000, B64_127: 0},
				{B0_63: 7000, B64_127: 0},
				{B0_63: 5000, B64_127: 0},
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

func TestPlusFnDecimal128RespectsSelectListNulls(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	decimalType := types.New(types.T_decimal128, 38, 2)
	maskSecondRow := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}}

	tests := []struct {
		name   string
		inputs []FunctionTestInput
	}{
		{
			name: "vector vector",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimalType, []types.Decimal128{{B0_63: 500}, {B0_63: 900}}, nil),
				NewFunctionTestInput(decimalType, []types.Decimal128{{B0_63: 200}, {B0_63: 300}}, nil),
			},
		},
		{
			name: "const vector",
			inputs: []FunctionTestInput{
				NewFunctionTestConstInput(decimalType, []types.Decimal128{{B0_63: 500}}, nil),
				NewFunctionTestInput(decimalType, []types.Decimal128{{B0_63: 200}, {B0_63: 300}}, nil),
			},
		},
		{
			name: "vector const",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimalType, []types.Decimal128{{B0_63: 500}, {B0_63: 900}}, nil),
				NewFunctionTestConstInput(decimalType, []types.Decimal128{{B0_63: 200}}, nil),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, test.inputs,
				NewFunctionTestResult(decimalType, false, nil, nil), plusFn)
			defer tcc.Free()
			require.NoError(t, tcc.result.PreExtendAndReset(2))
			require.NoError(t, tcc.fn(tcc.parameters, tcc.result, proc, 2, maskSecondRow))

			result := tcc.GetResultVectorDirectly()
			require.Equal(t, decimalType, *result.GetType())
			require.Equal(t, types.Decimal128{B0_63: 700},
				vector.MustFixedColNoTypeCheck[types.Decimal128](result)[0])
			require.False(t, result.GetNulls().Contains(0))
			require.True(t, result.GetNulls().Contains(1))
		})
	}
}

// Test_PlusFn_ArrayFloat32 tests array_float32 addition
func Test_PlusFn_ArrayFloat32(t *testing.T) {
	runFunctionCases(t, plusFn, []functionCase{
		newFunctionCase("select array_float32_col1 + array_float32_col2",
			wantColumn(types.T_array_float32, [][]float32{
				{1.5, 3.0, 4.5},
				{15.0, 30.0, 45.0},
			}),
			inputColumn(types.T_array_float32, [][]float32{
				{1.0, 2.0, 3.0},
				{10.0, 20.0, 30.0},
			}),
			inputColumn(types.T_array_float32, [][]float32{
				{0.5, 1.0, 1.5},
				{5.0, 10.0, 15.0},
			})),
		newFunctionCase("select array_float32_col1 + array_float32_col2 with NULL",
			wantColumn(types.T_array_float32, [][]float32{
				{1.5, 3.0, 4.5},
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

// Test_PlusFn_ArrayFloat64 tests array_float64 addition
func Test_PlusFn_ArrayFloat64(t *testing.T) {
	runFunctionCases(t, plusFn, []functionCase{
		newFunctionCase("select array_float64_col1 + array_float64_col2",
			wantColumn(types.T_array_float64, [][]float64{
				{1.5, 3.0, 4.5},
				{15.0, 30.0, 45.0},
				{150.75, 300.75, 450.75},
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
		newFunctionCase("select array_float64_col1 + array_float64_col2 with NULL",
			wantColumn(types.T_array_float64, [][]float64{
				{1.5, 3.0, 4.5},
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

// Test_PlusFn_EdgeCases tests various edge cases
func Test_PlusFn_EdgeCases(t *testing.T) {
	runFunctionCases(t, plusFn, []functionCase{
		newFunctionCase("select int64_col + 0", wantColumn(types.T_int64, []int64{100, -50, 0}),
			int64Col(100, -50, 0),
			int64Col(0, 0, 0)),
		newFunctionCase("test commutative property of addition",
			wantColumn(types.T_int64, []int64{20, 20, 32}),
			int64Col(7, 13, 29),
			int64Col(13, 7, 3)),
		newFunctionCase("select positive + negative",
			wantColumn(types.T_int64, []int64{50, 0, 0}),
			int64Col(100, 50, 200),
			int64Col(-50, -50, -200)),
		newFunctionCase("select float64 with special values",
			wantColumn(types.T_float64, []float64{math.MaxFloat64, 0.0, 0.0}),
			inputColumn(types.T_float64, []float64{math.MaxFloat64 / 2, -1.0, 1.0}),
			inputColumn(types.T_float64, []float64{math.MaxFloat64 / 2, 1.0, -1.0})),
	})
}
