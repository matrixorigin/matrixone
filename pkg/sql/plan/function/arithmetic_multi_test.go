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

// Test_MultiFn_Int8 tests int8 multiplication with normal values, nulls, and overflow detection
func Test_MultiFn_Int8(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test normal int8 multiplication
	checkNamedFunction(t, proc, multiFn, "select int8_col1 * int8_col2 with normal values",
		NewFunctionTestResult(types.T_int8.ToType(), false, []int8{15, -8, 0, 0, 10}, nil),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{5, -4, 0, 10, -10}, nil),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{3, 2, 5, 0, -1}, nil),
	)

	// Test int8 multiplication with NULL values
	checkNamedFunction(t, proc, multiFn, "select int8_col1 * int8_col2 with NULL values",
		NewFunctionTestResult(types.T_int8.ToType(), false, []int8{15, 0, 0}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{5, 10, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{3, 0, 5}, []bool{false, true, false}),
	)

	// Test int8 overflow: should return error
	checkNamedFunction(t, proc, multiFn, "select int8_col1 * int8_col2 with overflow",
		wantFunctionError(types.T_int8.ToType()),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{64}, nil),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{2}, nil),
	)
}

// Test_MultiFn_Int16 tests int16 multiplication
func Test_MultiFn_Int16(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select int16_col1 * int16_col2",
		NewFunctionTestResult(types.T_int16.ToType(), false, []int16{500, -200, 0, 512}, nil),
		NewFunctionTestInput(types.T_int16.ToType(), []int16{100, -50, 0, 256}, nil),
		NewFunctionTestInput(types.T_int16.ToType(), []int16{5, 4, 10, 2}, nil),
	)
}

// Test_MultiFn_Int32 tests int32 multiplication
func Test_MultiFn_Int32(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select int32_col1 * int32_col2",
		NewFunctionTestResult(types.T_int32.ToType(), false, []int32{50000, -20000, 0, 131072}, nil),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{1000, -500, 0, 65536}, nil),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{50, 40, 100, 2}, nil),
	)
}

// Test_MultiFn_Int64 tests int64 multiplication
func Test_MultiFn_Int64(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select int64_col1 * int64_col2",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{500000000, -200000000, 0, 246913578}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{1000000, -500000, 0, 123456789}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{500, 400, 1000, 2}, nil),
	)
}

// Test_MultiFn_UInt8 tests uint8 multiplication with overflow detection
func Test_MultiFn_UInt8(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test normal uint8 multiplication
	checkNamedFunction(t, proc, multiFn, "select uint8_col1 * uint8_col2 with normal values",
		NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{20, 15, 0, 30}, nil),
		NewFunctionTestInput(types.T_uint8.ToType(), []uint8{10, 5, 0, 15}, nil),
		NewFunctionTestInput(types.T_uint8.ToType(), []uint8{2, 3, 10, 2}, nil),
	)

	// Test uint8 overflow: should return error
	checkNamedFunction(t, proc, multiFn, "select uint8_col1 * uint8_col2 with overflow",
		wantFunctionError(types.T_uint8.ToType()),
		NewFunctionTestInput(types.T_uint8.ToType(), []uint8{128}, nil),
		NewFunctionTestInput(types.T_uint8.ToType(), []uint8{2}, nil),
	)
}

// Test_MultiFn_UInt16 tests uint16 multiplication
func Test_MultiFn_UInt16(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select uint16_col1 * uint16_col2",
		NewFunctionTestResult(types.T_uint16.ToType(), false, []uint16{5000, 2000, 0, 512}, nil),
		NewFunctionTestInput(types.T_uint16.ToType(), []uint16{1000, 500, 0, 256}, nil),
		NewFunctionTestInput(types.T_uint16.ToType(), []uint16{5, 4, 10, 2}, nil),
	)
}

// Test_MultiFn_UInt32 tests uint32 multiplication
func Test_MultiFn_UInt32(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select uint32_col1 * uint32_col2",
		NewFunctionTestResult(types.T_uint32.ToType(), false, []uint32{5000000, 2000000, 0, 131072}, nil),
		NewFunctionTestInput(types.T_uint32.ToType(), []uint32{100000, 50000, 0, 65536}, nil),
		NewFunctionTestInput(types.T_uint32.ToType(), []uint32{50, 40, 100, 2}, nil),
	)
}

// Test_MultiFn_UInt64 tests uint64 multiplication
func Test_MultiFn_UInt64(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select uint64_col1 * uint64_col2",
		NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{500000000, 200000000, 0, 246913578}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{1000000, 500000, 0, 123456789}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{500, 400, 1000, 2}, nil),
	)
}

// Test_MultiFn_Bit tests bit type multiplication
func Test_MultiFn_Bit(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select bit_col1 * bit_col2",
		NewFunctionTestResult(types.T_bit.ToType(), false, []uint64{20, 15, 0, 512}, nil),
		NewFunctionTestInput(types.T_bit.ToType(), []uint64{10, 5, 0, 256}, nil),
		NewFunctionTestInput(types.T_bit.ToType(), []uint64{2, 3, 10, 2}, nil),
	)
}

// Test_MultiFn_Float32 tests float32 multiplication
func Test_MultiFn_Float32(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select float32_col1 * float32_col2",
		NewFunctionTestResult(types.T_float32.ToType(), false, []float32{10.0, -6.0, 0.0, 3.0, 1.0}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{2.5, -3.0, 0.0, 1.5, 10.0}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{4.0, 2.0, 5.5, 2.0, 0.1}, nil),
	)

	// Test float32 with NULL values
	checkNamedFunction(t, proc, multiFn, "select float32_col1 * float32_col2 with NULL",
		NewFunctionTestResult(types.T_float32.ToType(), false, []float32{10.0, 0.0}, []bool{false, true}),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{2.5, 0.0}, []bool{false, true}),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{4.0, 5.5}, nil),
	)

	// Test float32 with special values
	checkNamedFunction(t, proc, multiFn, "select float32_col1 * float32_col2 with special values",
		NewFunctionTestResult(types.T_float32.ToType(), false, []float32{0.0, 0.0, math.MaxFloat32}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{1.0, -1.0, 2.0}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{0.0, 0.0, math.MaxFloat32 / 2}, nil),
	)
}

// Test_MultiFn_Float64 tests float64 multiplication
func Test_MultiFn_Float64(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select float64_col1 * float64_col2",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{10.0, -6.0, 0.0, 3.0, 1.0}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2.5, -3.0, 0.0, 1.5, 10.0}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{4.0, 2.0, 5.5, 2.0, 0.1}, nil),
	)

	// Test float64 with NULL values
	checkNamedFunction(t, proc, multiFn, "select float64_col1 * float64_col2 with NULL",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{10.0, 0.0, 0.0}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2.5, 0.0, 0.0}, []bool{false, true, false}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{4.0, 5.5, 0.0}, []bool{false, false, true}),
	)

	// Test float64 precision
	checkNamedFunction(t, proc, multiFn, "select float64_col1 * float64_col2 with high precision",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{6.28318530718, 8.15484548538, 2.0}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{3.14159265359, 2.71828182846, 1.41421356237}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2.0, 3.0, 1.41421356237}, nil),
	)
}

// Test_MultiFn_Decimal64 tests decimal64 multiplication
func Test_MultiFn_Decimal64(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select decimal64_col1 * decimal64_col2",
		NewFunctionTestResult(types.T_decimal128.ToType(), false,
			[]types.Decimal128{
				{B0_63: 1000, B64_127: 0},
				{B0_63: 1000, B64_127: 0},
				{B0_63: 100, B64_127: 0},
			}, nil),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{100, 50, 25}, nil),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{10, 20, 4}, nil),
	)

	// Test decimal64 with NULL values
	checkNamedFunction(t, proc, multiFn, "select decimal64_col1 * decimal64_col2 with NULL",
		NewFunctionTestResult(types.T_decimal128.ToType(), false,
			[]types.Decimal128{
				{B0_63: 1000, B64_127: 0},
				{B0_63: 0, B64_127: 0},
			}, []bool{false, true}),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{100, 0}, []bool{false, true}),
		NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{10, 20}, nil),
	)
}

// Test_MultiFn_Decimal128 tests decimal128 multiplication
func Test_MultiFn_Decimal128(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select decimal128_col1 * decimal128_col2",
		NewFunctionTestResult(types.T_decimal128.ToType(), false,
			[]types.Decimal128{
				{B0_63: 10000, B64_127: 0},
				{B0_63: 10000, B64_127: 0},
				{B0_63: 1000, B64_127: 0},
			}, nil),
		NewFunctionTestInput(types.T_decimal128.ToType(),
			[]types.Decimal128{
				{B0_63: 1000, B64_127: 0},
				{B0_63: 500, B64_127: 0},
				{B0_63: 250, B64_127: 0},
			}, nil),
		NewFunctionTestInput(types.T_decimal128.ToType(),
			[]types.Decimal128{
				{B0_63: 10, B64_127: 0},
				{B0_63: 20, B64_127: 0},
				{B0_63: 4, B64_127: 0},
			}, nil),
	)

	// Test decimal128 with NULL values
	checkNamedFunction(t, proc, multiFn, "select decimal128_col1 * decimal128_col2 with NULL",
		NewFunctionTestResult(types.T_decimal128.ToType(), false,
			[]types.Decimal128{
				{B0_63: 10000, B64_127: 0},
				{B0_63: 0, B64_127: 0},
			}, []bool{false, true}),
		NewFunctionTestInput(types.T_decimal128.ToType(),
			[]types.Decimal128{
				{B0_63: 1000, B64_127: 0},
				{B0_63: 0, B64_127: 0},
			}, []bool{false, true}),
		NewFunctionTestInput(types.T_decimal128.ToType(),
			[]types.Decimal128{
				{B0_63: 10, B64_127: 0},
				{B0_63: 20, B64_127: 0},
			}, nil),
	)
}

// Test_MultiFn_ArrayFloat32 tests array_float32 multiplication (element-wise)
func Test_MultiFn_ArrayFloat32(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select array_float32_col1 * array_float32_col2",
		NewFunctionTestResult(types.T_array_float32.ToType(), false,
			[][]float32{
				{2.0, 6.0, 12.0},
				{5.0, 5.0, 3.0},
			}, nil),
		NewFunctionTestInput(types.T_array_float32.ToType(),
			[][]float32{
				{1.0, 2.0, 3.0},
				{10.0, 20.0, 30.0},
			}, nil),
		NewFunctionTestInput(types.T_array_float32.ToType(),
			[][]float32{
				{2.0, 3.0, 4.0},
				{0.5, 0.25, 0.1},
			}, nil),
	)

	// Test array_float32 with NULL
	checkNamedFunction(t, proc, multiFn, "select array_float32_col1 * array_float32_col2 with NULL",
		NewFunctionTestResult(types.T_array_float32.ToType(), false,
			[][]float32{
				{2.0, 6.0, 12.0},
				{},
			}, []bool{false, true}),
		NewFunctionTestInput(types.T_array_float32.ToType(),
			[][]float32{
				{1.0, 2.0, 3.0},
				{},
			}, []bool{false, true}),
		NewFunctionTestInput(types.T_array_float32.ToType(),
			[][]float32{
				{2.0, 3.0, 4.0},
				{0.5, 0.25, 0.1},
			}, nil),
	)
}

// Test_MultiFn_ArrayFloat64 tests array_float64 multiplication (element-wise)
func Test_MultiFn_ArrayFloat64(t *testing.T) {
	proc := testutil.NewProcess(t)

	checkNamedFunction(t, proc, multiFn, "select array_float64_col1 * array_float64_col2",
		NewFunctionTestResult(types.T_array_float64.ToType(), false,
			[][]float64{
				{2.0, 6.0, 12.0},
				{5.0, 5.0, 3.0},
				{201.0, 401.0, 601.0},
			}, nil),
		NewFunctionTestInput(types.T_array_float64.ToType(),
			[][]float64{
				{1.0, 2.0, 3.0},
				{10.0, 20.0, 30.0},
				{100.5, 200.5, 300.5},
			}, nil),
		NewFunctionTestInput(types.T_array_float64.ToType(),
			[][]float64{
				{2.0, 3.0, 4.0},
				{0.5, 0.25, 0.1},
				{2.0, 2.0, 2.0},
			}, nil),
	)

	// Test array_float64 with NULL
	checkNamedFunction(t, proc, multiFn, "select array_float64_col1 * array_float64_col2 with NULL",
		NewFunctionTestResult(types.T_array_float64.ToType(), false,
			[][]float64{
				{2.0, 6.0, 12.0},
				{},
				{},
			}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_array_float64.ToType(),
			[][]float64{
				{1.0, 2.0, 3.0},
				{},
				{100.5, 200.5, 300.5},
			}, []bool{false, true, false}),
		NewFunctionTestInput(types.T_array_float64.ToType(),
			[][]float64{
				{2.0, 3.0, 4.0},
				{0.5, 0.25, 0.1},
				{},
			}, []bool{false, false, true}),
	)
}

// Test_MultiFn_EdgeCases tests various edge cases
func Test_MultiFn_EdgeCases(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test multiplying by one (identity)
	checkNamedFunction(t, proc, multiFn, "select int64_col * 1",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{100, -50, 0}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{100, -50, 0}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1, 1}, nil),
	)

	// Test multiplying by zero
	checkNamedFunction(t, proc, multiFn, "select int64_col * 0",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0, 0}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{100, -50, 123456789}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 0, 0}, nil),
	)

	// Test multiplying by negative one (negation)
	checkNamedFunction(t, proc, multiFn, "select int64_col * -1",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{-100, 50, 0}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{100, -50, 0}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{-1, -1, -1}, nil),
	)

	// Test commutative property (a * b = b * a)
	checkNamedFunction(t, proc, multiFn, "test commutative property of multiplication",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{91, 91, 87}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{7, 13, 29}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{13, 7, 3}, nil),
	)
}
