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
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// Test_NotFn tests logical NOT operation
func Test_NotFn(t *testing.T) {
	runFunctionCases(t, notFn, []functionCase{
		newFunctionCase("select NOT bool_col",
			wantColumn(types.T_bool, []bool{false, true, false, true}),
			inputColumn(types.T_bool, []bool{true, false, true, false})),
		newFunctionCase("select NOT bool_col with NULL",
			wantColumn(types.T_bool, []bool{false, true, false}, 2),
			inputColumn(types.T_bool, []bool{true, false, false}, 2)),
	})
}

// Test_EqualFn tests equality comparison
func Test_EqualFn(t *testing.T) {
	runFunctionCases(t, equalFn, []functionCase{
		newFunctionCase("select int64_col1 = int64_col2",
			wantColumn(types.T_bool, []bool{true, false, true, false, true}),
			int64Col(10, 20, 30, 40, 50),
			int64Col(10, 25, 30, 35, 50)),
		newFunctionCase("select float64_col1 = float64_col2",
			wantColumn(types.T_bool, []bool{true, false, true, true}),
			inputColumn(types.T_float64, []float64{1.0, 2.5, 3.0, 0.0}),
			inputColumn(types.T_float64, []float64{1.0, 2.0, 3.0, 0.0})),
		newFunctionCase("select varchar_col1 = varchar_col2",
			wantColumn(types.T_bool, []bool{true, false, true, false}),
			varcharCol("hello", "world", "test", "abc"),
			varcharCol("hello", "WORLD", "test", "xyz")),
		newFunctionCase("select int64_col1 = int64_col2 with NULL",
			wantColumn(types.T_bool, []bool{true, false, false}, 1, 2),
			inputColumn(types.T_int64, []int64{10, 20, 0}, 2),
			inputColumn(types.T_int64, []int64{10, 0, 30}, 1)),
	})
}

// Test_NotEqualFn tests inequality comparison
func Test_NotEqualFn(t *testing.T) {
	runFunctionCases(t, notEqualFn, []functionCase{
		newFunctionCase("select int64_col1 != int64_col2",
			wantColumn(types.T_bool, []bool{false, true, false, true}),
			int64Col(10, 20, 30, 40),
			int64Col(10, 25, 30, 35)),
		newFunctionCase("select varchar_col1 != varchar_col2",
			wantColumn(types.T_bool, []bool{false, true, false}),
			varcharCol("hello", "world", "test"),
			varcharCol("hello", "WORLD", "test")),
	})
}

// Test_GreatThanFn tests greater than comparison
func Test_GreatThanFn(t *testing.T) {
	runFunctionCases(t, greatThanFn, []functionCase{
		newFunctionCase("select int64_col1 > int64_col2",
			wantColumn(types.T_bool, []bool{true, false, false, true, false}),
			int64Col(10, 20, 30, 40, 50),
			int64Col(5, 20, 35, 30, 60)),
		newFunctionCase("select float64_col1 > float64_col2",
			wantColumn(types.T_bool, []bool{true, false, false, true}),
			inputColumn(types.T_float64, []float64{1.5, 2.5, 3.0, 4.5}),
			inputColumn(types.T_float64, []float64{1.0, 2.5, 3.5, 4.0})),
		newFunctionCase("select varchar_col1 > varchar_col2",
			wantColumn(types.T_bool, []bool{true, false, true, false}),
			varcharCol("b", "a", "z", "abc"),
			varcharCol("a", "b", "y", "abd")),
	})
}

// Test_GreatEqualFn tests greater than or equal comparison
func Test_GreatEqualFn(t *testing.T) {
	runFunctionCases(t, greatEqualFn, []functionCase{
		newFunctionCase("select int64_col1 >= int64_col2",
			wantColumn(types.T_bool, []bool{true, true, false, true, false}),
			int64Col(10, 20, 30, 40, 50),
			int64Col(5, 20, 35, 30, 60)),
		newFunctionCase("select float64_col1 >= float64_col2",
			wantColumn(types.T_bool, []bool{true, true, false, true}),
			inputColumn(types.T_float64, []float64{1.5, 2.5, 3.0, 4.5}),
			inputColumn(types.T_float64, []float64{1.0, 2.5, 3.5, 4.0})),
	})
}

// Test_LessThanFn tests less than comparison
func Test_LessThanFn(t *testing.T) {
	runFunctionCases(t, lessThanFn, []functionCase{
		newFunctionCase("select int64_col1 < int64_col2",
			wantColumn(types.T_bool, []bool{true, false, false, true, false}),
			int64Col(10, 20, 30, 40, 50),
			int64Col(15, 20, 25, 50, 40)),
		newFunctionCase("select float64_col1 < float64_col2",
			wantColumn(types.T_bool, []bool{true, false, false, true}),
			inputColumn(types.T_float64, []float64{1.0, 2.5, 3.5, 4.0}),
			inputColumn(types.T_float64, []float64{1.5, 2.5, 3.0, 4.5})),
		newFunctionCase("select varchar_col1 < varchar_col2",
			wantColumn(types.T_bool, []bool{true, false, true, false}),
			varcharCol("a", "b", "y", "abd"),
			varcharCol("b", "a", "z", "abc")),
	})
}

// Test_LessEqualFn tests less than or equal comparison
func Test_LessEqualFn(t *testing.T) {
	runFunctionCases(t, lessEqualFn, []functionCase{
		newFunctionCase("select int64_col1 <= int64_col2",
			wantColumn(types.T_bool, []bool{true, true, false, true, false}),
			int64Col(10, 20, 30, 40, 50),
			int64Col(15, 20, 25, 50, 40)),
		newFunctionCase("select float64_col1 <= float64_col2",
			wantColumn(types.T_bool, []bool{true, true, false, true}),
			inputColumn(types.T_float64, []float64{1.0, 2.5, 3.5, 4.0}),
			inputColumn(types.T_float64, []float64{1.5, 2.5, 3.0, 4.5})),
	})
}

// Test_CompareEdgeCases tests edge cases for comparison operations
func Test_CompareEdgeCases(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Test comparing zeros
	requireFunction(t, proc, equalFn, wantColumn(types.T_bool, []bool{true, false, false}),
		int64Col(0, 0, 0),
		int64Col(0, 1, -1))

	// Test comparing negative numbers
	requireFunction(t, proc, lessThanFn, wantColumn(types.T_bool, []bool{true, false, false}),
		NewFunctionTestInput(types.T_int64.ToType(),
			// -10 < -5 is true, -20 < -20 is false, -30 < -40 is false
			[]int64{-10, -20, -30}, []bool{false, false, false}),
		int64Col(-5, -20, -40))

	// Test empty strings
	requireFunction(t, proc, equalFn, wantColumn(types.T_bool, []bool{true, false, false}),
		varcharCol("", "a", ""),
		varcharCol("", "", "b"))
}

// Test_Float32WithScaleComparison tests float(M,D) comparison with scale handling.
// This test verifies the fix for the precision issue where float32 values like 90.01
// are stored as 90.01000213... due to IEEE 754 representation, causing incorrect
// comparison results.
func Test_Float32WithScaleComparison(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Create float(5,2) type - 5 total digits, 2 decimal places
	float32WithScale := types.T_float32.ToType()
	float32WithScale.Width = 5
	float32WithScale.Scale = 2

	// Test case: values that round to 90.01 should equal 90.01
	// In float32, 90.01 is stored as ~90.01000213, but with scale=2,
	// comparison should round both operands to 2 decimal places.
	{
		tc := functionCase{
			info: "float(5,2) greater than comparison: 90.01 > 90.01 should be false",
			inputs: []FunctionTestInput{
				// These values, when stored as float32, become slightly > 90.01
				// but should be treated as 90.01 when scale=2
				NewFunctionTestInput(float32WithScale, []float32{90.01, 90.01, 90.02}, nil),
				NewFunctionTestInput(float32WithScale, []float32{90.01, 90.02, 90.01}, nil),
			},
			expect: wantColumn(types.T_bool, []bool{false, false, true}),
		}
		tc.check(t, proc, greatThanFn)
	}

	// Test equality with scale
	requireFunction(t, proc, equalFn, wantColumn(types.T_bool, []bool{true, false, true}),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.01, 90.02}, nil),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.02, 90.02}, nil))

	// Test less than with scale
	requireFunction(t, proc, lessThanFn, wantColumn(types.T_bool, []bool{false, true, false}),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.01, 90.02}, nil),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.02, 90.01}, nil))

	// Test not equal with scale
	requireFunction(t, proc, notEqualFn, wantColumn(types.T_bool, []bool{false, true, false}),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.01, 90.02}, nil),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.02, 90.02}, nil))

	// Test greater equal with scale
	requireFunction(t, proc, greatEqualFn,
		wantColumn(types.T_bool, []bool{true, false, false}),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.01, 90.00}, nil),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.02, 90.01}, nil))

	// Test less equal with scale
	requireFunction(t, proc, lessEqualFn, wantColumn(types.T_bool, []bool{true, false, true}),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.02, 90.00}, nil),
		NewFunctionTestInput(float32WithScale, []float32{90.01, 90.01, 90.01}, nil))

	// Test without scale (scale=0) - should use direct comparison
	float32NoScale := types.T_float32.ToType()
	requireFunction(t, proc, greatThanFn,
		wantColumn(types.T_bool, []bool{false, false, true}),
		NewFunctionTestInput(float32NoScale, []float32{1.0, 2.0, 3.0}, nil),
		NewFunctionTestInput(float32NoScale, []float32{1.0, 3.0, 2.0}, nil))
}

func TestFloat32MixedScaleComparisonContract(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	leftType := types.T_float32.ToType()
	leftType.Scale = 2
	rightType := types.T_float32.ToType()
	rightType.Scale = 3
	inputs := []FunctionTestInput{
		NewFunctionTestInput(leftType, []float32{1.234, 1.234}, nil),
		NewFunctionTestInput(rightType, []float32{1.2304, 1.2306}, nil),
	}
	tests := []struct {
		name string
		fn   fEvalFn
		want []bool
	}{
		{name: "equal", fn: equalFn, want: []bool{true, false}},
		{name: "null-safe-equal", fn: nullSafeEqualFn, want: []bool{true, false}},
		{name: "not-equal", fn: notEqualFn, want: []bool{false, true}},
		{name: "less-than", fn: lessThanFn, want: []bool{false, true}},
		{name: "less-equal", fn: lessEqualFn, want: []bool{true, true}},
		{name: "greater-than", fn: greatThanFn, want: []bool{false, false}},
		{name: "greater-equal", fn: greatEqualFn, want: []bool{true, false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireFunction(t, proc, test.fn,
				NewFunctionTestResult(types.T_bool.ToType(), false, test.want, nil),
				inputs...)
		})
	}
}
