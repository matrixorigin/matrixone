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
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// TestIntegerDivSmallTypes tests DIV operator with INT8/INT16/INT32/UINT8/UINT16/UINT32
func TestIntegerDivSmallTypes(t *testing.T) {
	runFunctionCases(t, integerDivFn, []functionCase{
		// INT8
		newFunctionCase("INT8: 10 DIV 3 = 3", wantColumn(types.T_int64, []int64{3}),
			inputColumn(types.T_int8, []int8{10}),
			inputColumn(types.T_int8, []int8{3})),
		newFunctionCase("INT8: 10 DIV 0 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_int8, []int8{10}),
			inputColumn(types.T_int8, []int8{0})),
		newFunctionCase("INT8: NULL DIV 3 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_int8, []int8{0}, 0),
			inputColumn(types.T_int8, []int8{3})),
		// INT16
		newFunctionCase("INT16: 100 DIV 7 = 14", wantColumn(types.T_int64, []int64{14}),
			inputColumn(types.T_int16, []int16{100}),
			inputColumn(types.T_int16, []int16{7})),
		newFunctionCase("INT16: 100 DIV 0 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_int16, []int16{100}),
			inputColumn(types.T_int16, []int16{0})),
		// INT32
		newFunctionCase("INT32: 1000 DIV 13 = 76", wantColumn(types.T_int64, []int64{76}),
			inputColumn(types.T_int32, []int32{1000}),
			inputColumn(types.T_int32, []int32{13})),
		newFunctionCase("INT32: 1000 DIV 0 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_int32, []int32{1000}),
			inputColumn(types.T_int32, []int32{0})),
		// UINT8
		newFunctionCase("UINT8: 20 DIV 3 = 6", wantColumn(types.T_int64, []int64{6}),
			inputColumn(types.T_uint8, []uint8{20}),
			inputColumn(types.T_uint8, []uint8{3})),
		newFunctionCase("UINT8: 20 DIV 0 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_uint8, []uint8{20}),
			inputColumn(types.T_uint8, []uint8{0})),
		// UINT16
		newFunctionCase("UINT16: 200 DIV 9 = 22", wantColumn(types.T_int64, []int64{22}),
			inputColumn(types.T_uint16, []uint16{200}),
			inputColumn(types.T_uint16, []uint16{9})),
		newFunctionCase("UINT16: 200 DIV 0 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_uint16, []uint16{200}),
			inputColumn(types.T_uint16, []uint16{0})),
		// UINT32
		newFunctionCase("UINT32: 2000 DIV 17 = 117", wantColumn(types.T_int64, []int64{117}),
			inputColumn(types.T_uint32, []uint32{2000}),
			inputColumn(types.T_uint32, []uint32{17})),
		newFunctionCase("UINT32: 2000 DIV 0 = NULL", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_uint32, []uint32{2000}),
			inputColumn(types.T_uint32, []uint32{0})),
	})
}

// Test division by zero returns NULL
func TestDivisionByZeroReturnsNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Integer division by zero (integers are converted to decimal)
	{
		tc := functionCase{
			info: "10.0 / 0.0 should return NULL",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float64, []float64{10.0}),
				inputColumn(types.T_float64, []float64{0.0}),
			},
			expect: wantColumn(types.T_float64, []float64{0}, 0), // NULL
		}
		tc.check(t, proc, divFn)
	}

	// Float division by zero
	{
		tc := functionCase{
			info: "10.5 / 0.0 should return NULL",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float64, []float64{10.5}),
				inputColumn(types.T_float64, []float64{0.0}),
			},
			expect: wantColumn(types.T_float64, []float64{0}, 0), // NULL
		}
		tc.check(t, proc, divFn)
	}

	// Modulo by zero
	{
		tc := functionCase{
			info: "10 % 0 should return NULL",
			inputs: []FunctionTestInput{
				int64Col(10),
				int64Col(0),
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, modFn)
	}
}

// Test integer DIV operator
func TestIntegerDivOperator(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Signed integer DIV
	requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{3, -3, -3}),
		int64Col(10, -10, 10),
		int64Col(3, 3, -3))

	// Unsigned integer DIV (returns int64, not uint64)
	requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{3, 2, 11}),
		inputColumn(types.T_uint64, []uint64{10, 20, 100}),
		inputColumn(types.T_uint64, []uint64{3, 7, 9}))

	// Float DIV
	requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{3, 2, 3}),
		inputColumn(types.T_float64, []float64{10.5, 20.9, 15.1}),
		inputColumn(types.T_float64, []float64{3.0, 7.0, 4.0}))

	// Decimal64 DIV
	{
		typ := types.T_decimal64.ToType()
		typ.Scale = 2
		tc := functionCase{
			info: "DECIMAL(10.00) DIV DECIMAL(3.00) = 3",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(typ, []types.Decimal64{1000, 2100}, nil), // 10.00, 21.00
				NewFunctionTestInput(typ, []types.Decimal64{300, 700}, nil),   // 3.00, 7.00
			},
			expect: wantColumn(types.T_int64, []int64{3, 3}),
		}
		tc.check(t, proc, integerDivFn)
	}

	// DIV by zero returns NULL
	{
		tc := functionCase{
			info: "10 DIV 0 should return NULL",
			inputs: []FunctionTestInput{
				int64Col(10),
				int64Col(0),
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, integerDivFn)
	}
}

// Test type support
func TestIntegerDivOperatorSupports(t *testing.T) {
	tests := []struct {
		name     string
		t1       types.Type
		t2       types.Type
		expected bool
	}{
		// All integer types
		{"INT8-INT8", types.T_int8.ToType(), types.T_int8.ToType(), true},
		{"INT16-INT16", types.T_int16.ToType(), types.T_int16.ToType(), true},
		{"INT32-INT32", types.T_int32.ToType(), types.T_int32.ToType(), true},
		{"INT64-INT64", types.T_int64.ToType(), types.T_int64.ToType(), true},
		{"UINT8-UINT8", types.T_uint8.ToType(), types.T_uint8.ToType(), true},
		{"UINT16-UINT16", types.T_uint16.ToType(), types.T_uint16.ToType(), true},
		{"UINT32-UINT32", types.T_uint32.ToType(), types.T_uint32.ToType(), true},
		{"UINT64-UINT64", types.T_uint64.ToType(), types.T_uint64.ToType(), true},
		// Float types
		{"FLOAT32-FLOAT32", types.T_float32.ToType(), types.T_float32.ToType(), true},
		{"FLOAT64-FLOAT64", types.T_float64.ToType(), types.T_float64.ToType(), true},
		// Decimal types
		{"DECIMAL64-DECIMAL64", types.T_decimal64.ToType(), types.T_decimal64.ToType(), true},
		{"DECIMAL128-DECIMAL128", types.T_decimal128.ToType(), types.T_decimal128.ToType(), true},
		// Mixed types (should not be directly supported)
		{"INT64-UINT64", types.T_int64.ToType(), types.T_uint64.ToType(), false},
		{"INT64-FLOAT64", types.T_int64.ToType(), types.T_float64.ToType(), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := integerDivOperatorSupports(tt.t1, tt.t2)
			require.Equal(t, tt.expected, result)
		})
	}
}

// Test boundary values
func TestIntegerDivBoundary(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// INT64 min/max - overflow case
	// MySQL 8.4: MIN_INT64 DIV -1 raises ERROR 1690 (BIGINT value is out of range)
	{
		tc := functionCase{
			info: "INT64 boundary: MIN_INT64 DIV -1 (overflow)",
			inputs: []FunctionTestInput{
				int64Col(-9223372036854775808), // MIN_INT64
				int64Col(-1),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
		}
		tc.check(t, proc, integerDivFn)
	}

	// UINT64 overflow (should error per MySQL 8.0 behavior)
	// Test via SQL instead of unit test due to framework limitations
	// See: test/distributed/cases/expression/uint64_div_overflow.sql

	// Decimal128 with large scale
	{
		typ := types.T_decimal128.ToType()
		typ.Scale = 10
		d1, _ := types.Decimal128FromFloat64(123456789.123456789, 38, 10)
		d2, _ := types.Decimal128FromFloat64(3.0, 38, 10)
		requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{41152263}),
			NewFunctionTestInput(typ, []types.Decimal128{d1}, nil),
			NewFunctionTestInput(typ, []types.Decimal128{d2}, nil))
	}

	// Very small divisor
	requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{1}), int64Col(1), int64Col(1))
}

// Test NULL handling
func TestIntegerDivNullHandling(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// NULL dividend
	{
		tc := functionCase{
			info: "NULL DIV 3 = NULL",
			inputs: []FunctionTestInput{
				inputColumn(types.T_int64, []int64{0}, 0), // NULL
				int64Col(3),
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, integerDivFn)
	}

	// NULL divisor
	{
		tc := functionCase{
			info: "10 DIV NULL = NULL",
			inputs: []FunctionTestInput{
				int64Col(10),
				inputColumn(types.T_int64, []int64{0}, 0), // NULL
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, integerDivFn)
	}

	// Both NULL
	{
		tc := functionCase{
			info: "NULL DIV NULL = NULL",
			inputs: []FunctionTestInput{
				inputColumn(types.T_int64, []int64{0}, 0), // NULL
				inputColumn(types.T_int64, []int64{0}, 0), // NULL
			},
			expect: wantColumn(types.T_int64, []int64{0}, 0), // NULL
		}
		tc.check(t, proc, integerDivFn)
	}
}

// TestDivisionByZeroStrictMode tests that the cache is properly initialized and reset
func TestDivisionByZeroStrictMode(t *testing.T) {
	// This test verifies:
	// 1. DivByZeroErrorMode is initialized to -1 (not 0)
	// 2. Cache is reset when SetStmtProfile is called
	// 3. Behavior changes based on statement type and sql_mode

	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Verify initial state: should be -1 (not initialized)
	initialCache := atomic.LoadInt32(&proc.Base.DivByZeroErrorMode)
	require.Equal(t, int32(-1), initialCache, "DivByZeroErrorMode should be initialized to -1")

	// Test 1: First call should compute and cache
	// Without StmtProfile, should default to "return NULL" (cache = 0)
	shouldError := checkDivisionByZeroBehavior(proc, nil)
	require.False(t, shouldError, "Without StmtProfile, should return NULL")
	require.Equal(t, int32(0), atomic.LoadInt32(&proc.Base.DivByZeroErrorMode), "Should cache 0 (return NULL)")

	// Test 2: SetStmtProfile should reset cache to -1
	proc.SetStmtProfile(&process.StmtProfile{})
	require.Equal(t, int32(-1), atomic.LoadInt32(&proc.Base.DivByZeroErrorMode), "SetStmtProfile should reset cache to -1")

	// Test 3: After reset, next call should recompute
	shouldError = checkDivisionByZeroBehavior(proc, nil)
	require.False(t, shouldError, "After reset, should recompute and return NULL")
	require.Equal(t, int32(0), atomic.LoadInt32(&proc.Base.DivByZeroErrorMode), "Should cache 0 again")

	// Test 4: Verify cache is used on subsequent calls (no recomputation)
	// We can't easily test this without mocking, but the atomic load in checkDivisionByZeroBehavior
	// will return early if cache is set, which we've verified above
}

func TestDivisionByZeroInsertIgnoreStrictMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if varName == "sql_mode" {
			return "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO", nil
		}
		return nil, nil
	})

	stmtProfile := &process.StmtProfile{}
	proc.SetStmtProfile(stmtProfile)
	stmtProfile.SetDivByZeroRuntimeProfile("Insert", tree.QueryTypeDML, true)

	require.False(t, checkDivisionByZeroBehavior(proc, nil), "INSERT IGNORE should return NULL for division by zero")
	require.Equal(t, int32(0), atomic.LoadInt32(&proc.Base.DivByZeroErrorMode))

	stmtProfile = &process.StmtProfile{}
	proc.SetStmtProfile(stmtProfile)
	stmtProfile.SetDivByZeroRuntimeProfile("Insert", tree.QueryTypeDML, false)

	require.True(t, checkDivisionByZeroBehavior(proc, nil), "plain INSERT should still error in strict mode")
	require.Equal(t, int32(1), atomic.LoadInt32(&proc.Base.DivByZeroErrorMode))

	stmtProfile = &process.StmtProfile{}
	proc.SetStmtProfile(stmtProfile)
	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, -1)
	stmtProfile.SetStatementRuntimeProfile("CreateTableAsSelect", "", false)
	require.False(t, checkDivisionByZeroBehavior(proc, nil), "CTAS population keeps 4.2-dev division-by-zero NULL semantics")
	require.True(t, proc.StrictDataWrite(), "CTAS population still enforces strict data write policy")
}

// TestIntegerDivNullDividendByZeroStrictMode verifies that a NULL dividend
// over a zero divisor yields NULL even in strict mode: the division-by-zero
// error must fire only when both operands are non-NULL. MySQL 8.4.8 inserts
// NULL for NULL DIV 0 under STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,
// while 5 DIV 0 errors.
func TestIntegerDivNullDividendByZeroStrictMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	// Force strict "error on division by zero" behavior.
	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 1)
	defer atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, -1)

	// NULL DIV 0 must not raise; the row is NULL.
	signedNullOverZero := newFunctionCase("int64: NULL DIV 0 = NULL (strict)",
		wantColumn(types.T_int64, []int64{0}, 0),
		inputColumn(types.T_int64, []int64{0}, 0),
		int64Col(0))
	tcc := NewFunctionTestCase(proc, signedNullOverZero.inputs, signedNullOverZero.expect, integerDivFn)
	succeed, info := tcc.Run()
	require.True(t, succeed, signedNullOverZero.info, info)

	// Unsigned NULL DIV 0 must not raise either.
	unsignedNullOverZero := newFunctionCase("uint64: NULL DIV 0 = NULL (strict)",
		wantColumn(types.T_int64, []int64{0}, 0),
		inputColumn(types.T_uint64, []uint64{0}, 0),
		inputColumn(types.T_uint64, []uint64{0}))
	tcc = NewFunctionTestCase(proc, unsignedNullOverZero.inputs, unsignedNullOverZero.expect, integerDivFn)
	succeed, info = tcc.Run()
	require.True(t, succeed, unsignedNullOverZero.info, info)

	// Mixed batch: a non-NULL 5 DIV 0 in the same batch must still error.
	nonNullOverZero := newFunctionCase("int64: [NULL, 5] DIV [0, 0] errors on the non-null row (strict)",
		NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0, 0}, []bool{true, false}),
		inputColumn(types.T_int64, []int64{0, 5}, 0),
		int64Col(0, 0))
	tcc = NewFunctionTestCase(proc, nonNullOverZero.inputs, nonNullOverZero.expect, integerDivFn)
	succeed, info = tcc.Run()
	require.True(t, succeed, nonNullOverZero.info, info)
}

// TestArithmeticNullDividendOverConstZero verifies the row-eligibility rule
// shared by /, DIV, and MOD: a constant zero divisor may raise an error only
// when at least one selected row has two non-NULL operands.
func TestArithmeticNullDividendOverConstZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 1)
	defer atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, -1)

	type testCase struct {
		name       string
		inputs     []FunctionTestInput
		resultType types.Type
		fn         fEvalFn
	}

	decimal64Type := types.New(types.T_decimal64, 18, 2)
	decimal128Type := types.New(types.T_decimal128, 38, 2)
	decimal256Type := types.New(types.T_decimal256, 65, 2)
	decimal64DivType := resolvedReturnType(t, DIV, []types.Type{decimal64Type, decimal64Type})
	decimal128DivType := resolvedReturnType(t, DIV, []types.Type{decimal128Type, decimal128Type})
	decimal256DivType := resolvedReturnType(t, DIV, []types.Type{decimal256Type, decimal256Type})
	require.Equal(t, types.T_decimal128, decimal64DivType.Oid)
	require.Equal(t, int32(38), decimal64DivType.Width)
	require.Equal(t, int32(8), decimal64DivType.Scale)
	require.Equal(t, types.T_decimal128, decimal128DivType.Oid)
	require.Equal(t, int32(38), decimal128DivType.Width)
	require.Equal(t, int32(8), decimal128DivType.Scale)
	require.Equal(t, types.T_decimal256, decimal256DivType.Oid)
	require.Equal(t, int32(65), decimal256DivType.Width)
	require.Equal(t, int32(8), decimal256DivType.Scale)
	testCases := []testCase{
		{
			name: "signed integer divide",
			inputs: []FunctionTestInput{
				inputColumn(types.T_int64, []int64{0, 0}, 0, 1),
				constColumn(types.T_int64, []int64{0}),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "unsigned integer divide",
			inputs: []FunctionTestInput{
				inputColumn(types.T_uint64, []uint64{0, 0}, 0, 1),
				constColumn(types.T_uint64, []uint64{0}),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "float32 divide",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float32, []float32{0, 0}, 0, 1),
				constColumn(types.T_float32, []float32{0}),
			},
			resultType: types.T_float32.ToType(), fn: divFn,
		},
		{
			name: "float32 integer divide",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float32, []float32{0, 0}, 0, 1),
				constColumn(types.T_float32, []float32{0}),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "float32 modulo",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float32, []float32{0, 0}, 0, 1),
				constColumn(types.T_float32, []float32{0}),
			},
			resultType: types.T_float32.ToType(), fn: modFn,
		},
		{
			name: "float64 divide",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float64, []float64{0, 0}, 0, 1),
				constColumn(types.T_float64, []float64{0}),
			},
			resultType: types.T_float64.ToType(), fn: divFn,
		},
		{
			name: "float64 integer divide",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float64, []float64{0, 0}, 0, 1),
				constColumn(types.T_float64, []float64{0}),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "float64 modulo",
			inputs: []FunctionTestInput{
				inputColumn(types.T_float64, []float64{0, 0}, 0, 1),
				constColumn(types.T_float64, []float64{0}),
			},
			resultType: types.T_float64.ToType(), fn: modFn,
		},
		{
			name: "decimal64 divide",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal64Type, []types.Decimal64{0, 0}, []bool{true, true}),
				NewFunctionTestConstInput(decimal64Type, []types.Decimal64{0}, nil),
			},
			resultType: decimal64DivType, fn: divFn,
		},
		{
			name: "decimal64 integer divide",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal64Type, []types.Decimal64{0, 0}, []bool{true, true}),
				NewFunctionTestConstInput(decimal64Type, []types.Decimal64{0}, nil),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "decimal64 modulo",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal64Type, []types.Decimal64{0, 0}, []bool{true, true}),
				NewFunctionTestConstInput(decimal64Type, []types.Decimal64{0}, nil),
			},
			resultType: decimal64Type, fn: modFn,
		},
		{
			name: "decimal128 divide",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal128Type, []types.Decimal128{{}, {}}, []bool{true, true}),
				NewFunctionTestConstInput(decimal128Type, []types.Decimal128{{}}, nil),
			},
			resultType: decimal128DivType, fn: divFn,
		},
		{
			name: "decimal128 integer divide",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal128Type, []types.Decimal128{{}, {}}, []bool{true, true}),
				NewFunctionTestConstInput(decimal128Type, []types.Decimal128{{}}, nil),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "decimal128 modulo",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal128Type, []types.Decimal128{{}, {}}, []bool{true, true}),
				NewFunctionTestConstInput(decimal128Type, []types.Decimal128{{}}, nil),
			},
			resultType: decimal128Type, fn: modFn,
		},
		{
			name: "decimal256 divide",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal256Type, []types.Decimal256{{}, {}}, []bool{true, true}),
				NewFunctionTestConstInput(decimal256Type, []types.Decimal256{{}}, nil),
			},
			resultType: decimal256DivType, fn: divFn,
		},
		{
			name: "decimal256 integer divide",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal256Type, []types.Decimal256{{}, {}}, []bool{true, true}),
				NewFunctionTestConstInput(decimal256Type, []types.Decimal256{{}}, nil),
			},
			resultType: types.T_int64.ToType(), fn: integerDivFn,
		},
		{
			name: "decimal256 modulo",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(decimal256Type, []types.Decimal256{{}, {}}, []bool{true, true}),
				NewFunctionTestConstInput(decimal256Type, []types.Decimal256{{}}, nil),
			},
			resultType: decimal256Type, fn: modFn,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, tc.inputs,
				NewFunctionTestResult(tc.resultType, false, nil, nil), tc.fn)
			require.NoError(t, tcc.result.PreExtendAndReset(2))
			require.NoError(t, tcc.fn(tcc.parameters, tcc.result, proc, 2, nil))
			rsVec := tcc.GetResultVectorDirectly()
			require.Equal(t, tc.resultType, *rsVec.GetType())
			rsNull := rsVec.GetNulls()
			require.True(t, rsNull.Contains(0))
			require.True(t, rsNull.Contains(1))
		})
	}

	// A masked non-NULL row is not evaluable. The only selected row is NULL,
	// so strict mode must still return NULL instead of raising an error.
	maskSecondRow := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}}
	maskedTC := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			inputColumn(types.T_float64, []float64{0, 5}, 0),
			constColumn(types.T_float64, []float64{0}),
		},
		NewFunctionTestResult(types.T_float64.ToType(), false, nil, nil), divFn)
	require.NoError(t, maskedTC.result.PreExtendAndReset(2))
	require.NoError(t, maskedTC.fn(maskedTC.parameters, maskedTC.result, proc, 2, maskSecondRow))
	require.Equal(t, 2, maskedTC.GetResultVectorDirectly().GetNulls().Count())

	// A mixed batch still contains an evaluable 5 / 0 row and must error in
	// strict mode. This guards against treating "has any NULL" as "all NULL".
	mixedTC := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(decimal64Type, []types.Decimal64{0, 500}, []bool{true, false}),
			NewFunctionTestConstInput(decimal64Type, []types.Decimal64{0}, nil),
		},
		NewFunctionTestResult(types.T_decimal128.ToType(), false, nil, nil), divFn)
	require.NoError(t, mixedTC.result.PreExtendAndReset(2))
	require.Error(t, mixedTC.fn(mixedTC.parameters, mixedTC.result, proc, 2, nil))

	// In non-strict mode the same evaluable zero-divisor row becomes NULL.
	atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 0)
	nonStrictTC := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(decimal64Type, []types.Decimal64{0, 500}, []bool{true, false}),
			NewFunctionTestConstInput(decimal64Type, []types.Decimal64{0}, nil),
		},
		NewFunctionTestResult(types.T_decimal128.ToType(), false, nil, nil), divFn)
	require.NoError(t, nonStrictTC.result.PreExtendAndReset(2))
	require.NoError(t, nonStrictTC.fn(nonStrictTC.parameters, nonStrictTC.result, proc, 2, nil))
	require.Equal(t, 2, nonStrictTC.GetResultVectorDirectly().GetNulls().Count())
}

// TestIntegerDivConstantVector tests DIV with constant vectors (column DIV constant, constant DIV column)
func TestIntegerDivConstantVector(t *testing.T) {
	runFunctionCases(t, integerDivFn, []functionCase{
		// Column DIV Constant (INT8)
		newFunctionCase("INT8 column DIV constant: [10,20,30] DIV 3",
			wantColumn(types.T_int64, []int64{3, 6, 10}),
			inputColumn(types.T_int8, []int8{10, 20, 30}),
			constColumn(types.T_int8, []int8{3})),
		// Constant DIV Column (INT16)
		newFunctionCase("INT16 constant DIV column: 100 DIV [2,4,5]",
			wantColumn(types.T_int64, []int64{50, 25, 20}),
			constColumn(types.T_int16, []int16{100}),
			inputColumn(types.T_int16, []int16{2, 4, 5})),
		// Column DIV Constant 0 (INT32)
		newFunctionCase("INT32 column DIV 0: [10,20,30] DIV 0",
			wantColumn(types.T_int64, []int64{0, 0, 0}, 0, 1, 2),
			inputColumn(types.T_int32, []int32{10, 20, 30}),
			constColumn(types.T_int32, []int32{0})),
		// Constant DIV Column with 0 (UINT8)
		newFunctionCase("UINT8 constant DIV column with 0: 100 DIV [2,0,5]",
			wantColumn(types.T_int64, []int64{50, 0, 20}, 1),
			constColumn(types.T_uint8, []uint8{100}),
			inputColumn(types.T_uint8, []uint8{2, 0, 5})),
		// Constant DIV Constant (UINT16)
		newFunctionCase("UINT16 constant DIV constant: 200 DIV 7",
			wantColumn(types.T_int64, []int64{28}),
			constColumn(types.T_uint16, []uint16{200}),
			constColumn(types.T_uint16, []uint16{7})),
		// Large batch with constant (UINT32)
		newFunctionCase("UINT32 large batch DIV constant: [1000,2000,3000,4000] DIV 100",
			wantColumn(types.T_int64, []int64{10, 20, 30, 40}),
			inputColumn(types.T_uint32, []uint32{1000, 2000, 3000, 4000}),
			constColumn(types.T_uint32, []uint32{100})),
	})
}

// TestDecimal128NegativeDivision tests negative Decimal128 DIV operations
func TestDecimal128NegativeDivision(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	typ := types.T_decimal128.ToType()
	typ.Scale = 2

	d1, _ := types.ParseDecimal128("-12.00", 38, 2) // -12 / 3 = -4 exactly
	d2, _ := types.ParseDecimal128("3.00", 38, 2)
	d3, _ := types.ParseDecimal128("-20.00", 38, 2) // -20 / 4 = -5 exactly
	d4, _ := types.ParseDecimal128("4.00", 38, 2)
	d5, _ := types.ParseDecimal128("-98.00", 38, 2) // -98 / 7 = -14 exactly
	d6, _ := types.ParseDecimal128("7.00", 38, 2)
	d7, _ := types.ParseDecimal128("98.00", 38, 2) // 98 / -7 = -14 exactly
	d8, _ := types.ParseDecimal128("-7.00", 38, 2)
	d9, _ := types.ParseDecimal128("-98.00", 38, 2) // -98 / -7 = 14 exactly

	testCases := []functionCase{
		newFunctionCase("Negative DECIMAL128: -12.00 DIV 3.00 = -4",
			wantColumn(types.T_int64, []int64{-4}),
			NewFunctionTestInput(typ, []types.Decimal128{d1}, nil),
			NewFunctionTestInput(typ, []types.Decimal128{d2}, nil)),
		newFunctionCase("Negative DECIMAL128: -20.00 DIV 4.00 = -5",
			wantColumn(types.T_int64, []int64{-5}),
			NewFunctionTestInput(typ, []types.Decimal128{d3}, nil),
			NewFunctionTestInput(typ, []types.Decimal128{d4}, nil)),
		newFunctionCase("Negative DECIMAL128: -98.00 DIV 7.00 = -14",
			wantColumn(types.T_int64, []int64{-14}),
			NewFunctionTestInput(typ, []types.Decimal128{d5}, nil),
			NewFunctionTestInput(typ, []types.Decimal128{d6}, nil)),
		newFunctionCase("Positive DIV Negative DECIMAL128: 98.00 DIV -7.00 = -14",
			wantColumn(types.T_int64, []int64{-14}),
			NewFunctionTestInput(typ, []types.Decimal128{d7}, nil),
			NewFunctionTestInput(typ, []types.Decimal128{d8}, nil)),
		newFunctionCase("Negative DIV Negative DECIMAL128: -98.00 DIV -7.00 = 14",
			wantColumn(types.T_int64, []int64{14}),
			NewFunctionTestInput(typ, []types.Decimal128{d9}, nil),
			NewFunctionTestInput(typ, []types.Decimal128{d8}, nil)),
	}

	for _, tc := range testCases {
		tc.check(t, proc, integerDivFn)
	}
}

// TestDecimal64NegativeDivision tests negative Decimal64 DIV operations
func TestDecimal64NegativeDivision(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	typ := types.T_decimal64.ToType()
	typ.Scale = 2

	d1, _ := types.ParseDecimal64("-12.00", 10, 2)
	d2, _ := types.ParseDecimal64("3.00", 10, 2)
	d3, _ := types.ParseDecimal64("-20.00", 10, 2)
	d4, _ := types.ParseDecimal64("4.00", 10, 2)
	d5, _ := types.ParseDecimal64("-98.00", 10, 2)
	d6, _ := types.ParseDecimal64("7.00", 10, 2)
	d7, _ := types.ParseDecimal64("98.00", 10, 2)
	d8, _ := types.ParseDecimal64("-7.00", 10, 2)

	testCases := []functionCase{
		newFunctionCase("Negative DECIMAL64: -12.00 DIV 3.00 = -4",
			wantColumn(types.T_int64, []int64{-4}),
			NewFunctionTestInput(typ, []types.Decimal64{d1}, nil),
			NewFunctionTestInput(typ, []types.Decimal64{d2}, nil)),
		newFunctionCase("Negative DECIMAL64: -20.00 DIV 4.00 = -5",
			wantColumn(types.T_int64, []int64{-5}),
			NewFunctionTestInput(typ, []types.Decimal64{d3}, nil),
			NewFunctionTestInput(typ, []types.Decimal64{d4}, nil)),
		newFunctionCase("Negative DECIMAL64: -98.00 DIV 7.00 = -14",
			wantColumn(types.T_int64, []int64{-14}),
			NewFunctionTestInput(typ, []types.Decimal64{d5}, nil),
			NewFunctionTestInput(typ, []types.Decimal64{d6}, nil)),
		newFunctionCase("Positive DIV Negative DECIMAL64: 98.00 DIV -7.00 = -14",
			wantColumn(types.T_int64, []int64{-14}),
			NewFunctionTestInput(typ, []types.Decimal64{d7}, nil),
			NewFunctionTestInput(typ, []types.Decimal64{d8}, nil)),
		newFunctionCase("Negative DIV Negative DECIMAL64: -98.00 DIV -7.00 = 14",
			wantColumn(types.T_int64, []int64{14}),
			NewFunctionTestInput(typ, []types.Decimal64{d5}, nil),
			NewFunctionTestInput(typ, []types.Decimal64{d8}, nil)),
	}

	for _, tc := range testCases {
		tc.check(t, proc, integerDivFn)
	}
}

// TestUint64DivConsistency tests uint64 DIV behavior
// This tests the actual function implementation, not Go's native division
func TestUint64DivConsistency(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	testCases := []struct {
		name     string
		v1       uint64
		v2       uint64
		expected int64
	}{
		{"small values", 10, 3, 3},
		{"max safe value", 9223372036854775807, 1, 9223372036854775807},  // MAX_INT64
		{"large dividend", 18446744073709551614, 2, 9223372036854775807}, // (MAX_UINT64-1)/2 = MAX_INT64
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{tc.expected}),
				inputColumn(types.T_uint64, []uint64{tc.v1}),
				inputColumn(types.T_uint64, []uint64{tc.v2}))
		})
	}
}
