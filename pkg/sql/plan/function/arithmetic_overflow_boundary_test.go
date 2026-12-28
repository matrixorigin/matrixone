// Copyright 2026 Matrix Origin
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

// Characterization tests for DIV/MOD boundary semantics, verified against
// MySQL 8.4.8 (t has a=-9223372036854775808 BIGINT, u=18446744073709551615
// BIGINT UNSIGNED, f=1e308 DOUBLE):
//   mysql> SELECT a DIV -1 FROM t;   -- ERROR 1690: BIGINT value is out of range
//   mysql> SELECT a DIV 1 FROM t;    -- ERROR 1690 (DIV works on unsigned
//                                    -- magnitudes; |quotient|=2^63 overflows)
//   mysql> SELECT a DIV 2 FROM t;    -- -4611686018427387904
//   mysql> SELECT f DIV 1 FROM t;    -- ERROR 1690
//   mysql> SELECT -9.223372036854775808e18 DIV 1;  -- ERROR 1690 (magnitude 2^63)
//   mysql> SELECT u DIV 2 FROM t;    -- 9223372036854775807
//   mysql> SELECT a MOD -1 FROM t;   -- 0 (no overflow error for MOD)
//   mysql> SELECT -7 DIV 2, -7 MOD 3, -7.5 MOD 2;  -- -3, -1, -1.5
//   mysql> SELECT 10 DIV 0, 10 MOD 0;              -- NULL, NULL
//
// Known deviation kept out of scope (result-type inference, issue #25751):
// MySQL types `u DIV 1` as BIGINT UNSIGNED and returns 18446744073709551615,
// while MatrixOne's DIV result type is signed BIGINT and raises out-of-range.

func Test_IntegerDivFn_Int64Boundary(t *testing.T) {
	proc := testutil.NewProcess(t)

	// MinInt64 DIV ±1 overflows BIGINT (MySQL ERROR 1690, unsigned-magnitude rule)
	for _, divisor := range []int64{-1, 1} {
		checkNamedFunction(t, proc, integerDivFn, "select min_int64_col DIV ±1",
			wantFunctionError(types.T_int64.ToType()),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{math.MinInt64}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{divisor}, nil),
		)
	}

	// Neighboring values stay in range
	checkNamedFunction(t, proc, integerDivFn, "select int64_col DIV int64_col2 near boundary",
		NewFunctionTestResult(types.T_int64.ToType(), false,
			[]int64{math.MaxInt64, -4611686018427387904, 4611686018427387904, -3}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{math.MinInt64 + 1, math.MinInt64, math.MinInt64, -7}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{-1, 2, -2, 2}, nil),
	)

	// Smaller signed widths are computed in int64 and cannot overflow BIGINT
	checkNamedFunction(t, proc, integerDivFn, "select min_int8_col DIV -1",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{128}, nil),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{math.MinInt8}, nil),
		NewFunctionTestInput(types.T_int8.ToType(), []int8{-1}, nil),
	)

	// uint64 quotient above MaxInt64 overflows BIGINT
	checkNamedFunction(t, proc, integerDivFn, "select max_uint64_col DIV 1",
		wantFunctionError(types.T_int64.ToType()),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{math.MaxUint64}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{1}, nil),
	)
	checkNamedFunction(t, proc, integerDivFn, "select max_uint64_col DIV 2",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{math.MaxInt64}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{math.MaxUint64}, nil),
		NewFunctionTestInput(types.T_uint64.ToType(), []uint64{2}, nil),
	)
}

func Test_IntegerDivFn_FloatOverflow(t *testing.T) {
	proc := testutil.NewProcess(t)

	// float64 quotient above BIGINT range errors (MySQL: SELECT 1e308 DIV 1 -> ERROR 1690)
	checkNamedFunction(t, proc, integerDivFn, "select 1e308 DIV 1",
		wantFunctionError(types.T_int64.ToType()),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1e308}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1}, nil),
	)

	// negative overflow
	checkNamedFunction(t, proc, integerDivFn, "select -1e19 DIV 1",
		wantFunctionError(types.T_int64.ToType()),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{-1e19}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1}, nil),
	)

	// a float quotient of exactly -2^63 errors like MySQL (unsigned-magnitude rule)
	checkNamedFunction(t, proc, integerDivFn, "select -9.223372036854775808e18 DIV 1",
		wantFunctionError(types.T_int64.ToType()),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{-float64(1 << 63)}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1}, nil),
	)

	// in-range quotients truncate toward zero
	checkNamedFunction(t, proc, integerDivFn, "select float64_col DIV float64_col2 in range",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1 << 62, -9000000000000000000, 3, -3}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{float64(1 << 62), -9e18, 7.9, -7.9}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1, 1, 2, 2}, nil),
	)

	// float32 overflow and normal case
	checkNamedFunction(t, proc, integerDivFn, "select 3.4e38_float32 DIV 1",
		wantFunctionError(types.T_int64.ToType()),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{3.4e38}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{1}, nil),
	)
	checkNamedFunction(t, proc, integerDivFn, "select float32_col DIV 3",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{33, 0}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{100.5, 0}, nil),
		NewFunctionTestInput(types.T_float32.ToType(), []float32{3, 3}, nil),
	)

	// float DIV 0 returns NULL (non-strict SELECT behavior)
	checkNamedFunction(t, proc, integerDivFn, "select float64_col DIV 0",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{10}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{0}, nil),
	)
}

func Test_ModFn_IntegerBoundary(t *testing.T) {
	proc := testutil.NewProcess(t)

	// MinInt64 MOD -1 = 0 (matches MySQL, no overflow error for MOD)
	checkNamedFunction(t, proc, modFn, "select int64 boundary MOD cases",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0, 1, -1}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{math.MinInt64, math.MinInt64, 7, -7}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{-1, 1, 3, 3}, nil),
	)

	// MOD by zero returns NULL (non-strict SELECT behavior)
	checkNamedFunction(t, proc, modFn, "select int64_col MOD 0",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1}, []bool{true, false}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 7}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 3}, nil),
	)

	// const MOD const (covers the const/const template branch)
	checkNamedFunction(t, proc, modFn, "select 10 MOD 3",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1}, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{10}, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{3}, nil),
	)
	checkNamedFunction(t, proc, modFn, "select 10 MOD 0",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{10}, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, nil),
	)

	// const MOD vector (with zero divisor and null)
	{
		tc := scalarCase{
			info: "select 10 MOD int64_col",
			inputs: []FunctionTestInput{
				// the test harness takes the row count from the first parameter,
				// so the const input carries one value per row
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{10, 10, 10}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{3, 0, 4}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{1, 0, 0}, []bool{false, true, true}),
		}
		checkNamedFunction(t, proc, modFn, tc.info, tc.expect, tc.inputs...)
	}

	// vector MOD const (with null in dividend)
	checkNamedFunction(t, proc, modFn, "select int64_col MOD 3",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0}, []bool{false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 0}, []bool{false, true}),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{3}, nil),
	)

	// vector MOD const zero -> all NULL
	checkNamedFunction(t, proc, modFn, "select int64_col MOD 0",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0}, []bool{true, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 7}, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, nil),
	)
}

func Test_ModFn_FloatSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)

	// float MOD keeps the sign of the dividend (MySQL: -7.5 MOD 2 -> -1.5)
	checkNamedFunction(t, proc, modFn, "select float64 MOD cases",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{1.5, -1.5}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{7.5, -7.5}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2, 2}, nil),
	)

	// float MOD 0 returns NULL
	checkNamedFunction(t, proc, modFn, "select float64_col MOD 0",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{0}, []bool{true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{7.5}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{0}, nil),
	)
}

// Branch coverage for specialTemplateForDivFunction with error-returning kernels.
func Test_DivFn_TemplateBranches(t *testing.T) {
	proc := testutil.NewProcess(t)

	// const / const
	checkNamedFunction(t, proc, divFn, "select 10.0 / 2.0",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{5}, nil),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{10}, nil),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{2}, nil),
	)

	// const / const overflow
	checkNamedFunction(t, proc, divFn, "select 1e308 / 1e-308",
		wantFunctionError(types.T_float64.ToType()),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{1e308}, nil),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{1e-308}, nil),
	)

	// const / vector (with null and zero divisor)
	{
		tc := scalarCase{
			info: "select 10.0 / float64_col",
			inputs: []FunctionTestInput{
				// the test harness takes the row count from the first parameter,
				// so the const input carries one value per row
				NewFunctionTestConstInput(types.T_float64.ToType(),
					[]float64{10, 10, 10}, []bool{false, false, false}),
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{2, 0, 4}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{5, 0, 0}, []bool{false, true, true}),
		}
		checkNamedFunction(t, proc, divFn, tc.info, tc.expect, tc.inputs...)
	}

	// const / vector without nulls, overflow in loop
	checkNamedFunction(t, proc, divFn, "select 1e308 / float64_col overflow",
		wantFunctionError(types.T_float64.ToType()),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{1e308, 1e308}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2, 1e-308}, nil),
	)

	// NULL const / vector
	checkNamedFunction(t, proc, divFn, "select NULL / float64_col",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{0, 0}, []bool{true, true}),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{0, 0}, []bool{true, true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2, 4}, nil),
	)

	// vector / const (zero divisor -> all NULL)
	checkNamedFunction(t, proc, divFn, "select float64_col / 0.0",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{0, 0}, []bool{true, true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1, 2}, nil),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{0}, nil),
	)

	// vector with nulls / const
	checkNamedFunction(t, proc, divFn, "select float64_col / 2.0 with NULL",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{0.5, 0}, []bool{false, true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1, 0}, []bool{false, true}),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{2}, nil),
	)

	// vector / const overflow
	checkNamedFunction(t, proc, divFn, "select float64_col / 1e-308 overflow",
		wantFunctionError(types.T_float64.ToType()),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1, 1e308}, nil),
		NewFunctionTestConstInput(types.T_float64.ToType(), []float64{1e-308}, nil),
	)

	// vector / vector with nulls and zero divisor
	checkNamedFunction(t, proc, divFn, "select float64_col1 / float64_col2 mixed",
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{5, 0, 0}, []bool{false, true, true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{10, 10, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{2, 0, 5}, nil),
	)

	// vector / vector overflow
	checkNamedFunction(t, proc, divFn, "select float64_col1 / float64_col2 overflow",
		wantFunctionError(types.T_float64.ToType()),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1e308}, nil),
		NewFunctionTestInput(types.T_float64.ToType(), []float64{1e-308}, nil),
	)
}
