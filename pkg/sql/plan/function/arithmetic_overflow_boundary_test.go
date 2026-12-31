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
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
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
	defer proc.Free()

	// MinInt64 DIV ±1 overflows BIGINT (MySQL ERROR 1690, unsigned-magnitude rule)
	for _, divisor := range []int64{-1, 1} {
		requireFunction(t, proc, integerDivFn,
			NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
			int64Col(math.MinInt64),
			int64Col(divisor))
	}

	// Neighboring values stay in range
	requireFunction(t, proc, integerDivFn,
		wantColumn(types.T_int64, []int64{math.MaxInt64, -4611686018427387904, 4611686018427387904, -3}),
		int64Col(math.MinInt64+1, math.MinInt64, math.MinInt64, -7),
		int64Col(-1, 2, -2, 2))

	// Smaller signed widths are computed in int64 and cannot overflow BIGINT
	requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{128}),
		inputColumn(types.T_int8, []int8{math.MinInt8}),
		inputColumn(types.T_int8, []int8{-1}))

	// uint64 quotient above MaxInt64 overflows BIGINT
	requireFunction(t, proc, integerDivFn,
		NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
		inputColumn(types.T_uint64, []uint64{math.MaxUint64}),
		inputColumn(types.T_uint64, []uint64{1}))
	requireFunction(t, proc, integerDivFn, wantColumn(types.T_int64, []int64{math.MaxInt64}),
		inputColumn(types.T_uint64, []uint64{math.MaxUint64}),
		inputColumn(types.T_uint64, []uint64{2}))
}

func Test_IntegerDivFn_FloatOverflow(t *testing.T) {
	runFunctionCases(t, integerDivFn, []functionCase{
		newFunctionCase("select 1e308 DIV 1",
			NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
			inputColumn(types.T_float64, []float64{1e308}),
			inputColumn(types.T_float64, []float64{1})),
		newFunctionCase("select -1e19 DIV 1",
			NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
			inputColumn(types.T_float64, []float64{-1e19}),
			inputColumn(types.T_float64, []float64{1})),
		newFunctionCase("select -9.223372036854775808e18 DIV 1",
			NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
			inputColumn(types.T_float64, []float64{-float64(1 << 63)}),
			inputColumn(types.T_float64, []float64{1})),
		newFunctionCase("select float64_col DIV float64_col2 in range",
			wantColumn(types.T_int64, []int64{1 << 62, -9000000000000000000, 3, -3}),
			inputColumn(types.T_float64, []float64{float64(1 << 62), -9e18, 7.9, -7.9}),
			inputColumn(types.T_float64, []float64{1, 1, 2, 2})),
		newFunctionCase("select 3.4e38_float32 DIV 1",
			NewFunctionTestResult(types.T_int64.ToType(), true, []int64{0}, nil),
			inputColumn(types.T_float32, []float32{3.4e38}),
			inputColumn(types.T_float32, []float32{1})),
		newFunctionCase("select float32_col DIV 3", wantColumn(types.T_int64, []int64{33, 0}),
			inputColumn(types.T_float32, []float32{100.5, 0}),
			inputColumn(types.T_float32, []float32{3, 3})),
		newFunctionCase("select float64_col DIV 0", wantColumn(types.T_int64, []int64{0}, 0),
			inputColumn(types.T_float64, []float64{10}),
			inputColumn(types.T_float64, []float64{0})),
	})
}

func Test_ModFn_IntegerBoundary(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// MinInt64 MOD -1 = 0 (matches MySQL, no overflow error for MOD)
	requireFunction(t, proc, modFn, wantColumn(types.T_int64, []int64{0, 0, 1, -1}),
		int64Col(math.MinInt64, math.MinInt64, 7, -7),
		int64Col(-1, 1, 3, 3))

	// MOD by zero returns NULL (non-strict SELECT behavior)
	requireFunction(t, proc, modFn, wantColumn(types.T_int64, []int64{0, 1}, 0), int64Col(10, 7), int64Col(0, 3))

	// const MOD const (covers the const/const template branch)
	requireFunction(t, proc, modFn, wantColumn(types.T_int64, []int64{1}),
		constColumn(types.T_int64, []int64{10}),
		constColumn(types.T_int64, []int64{3}))
	requireFunction(t, proc, modFn, wantColumn(types.T_int64, []int64{0}, 0),
		constColumn(types.T_int64, []int64{10}),
		constColumn(types.T_int64, []int64{0}))

	// const MOD vector (with zero divisor and null)
	{
		tc := functionCase{
			info: "select 10 MOD int64_col",
			inputs: []FunctionTestInput{
				// the test harness takes the row count from the first parameter,
				// so the const input carries one value per row
				constColumn(types.T_int64, []int64{10, 10, 10}),
				inputColumn(types.T_int64, []int64{3, 0, 4}, 2),
			},
			expect: wantColumn(types.T_int64, []int64{1, 0, 0}, 1, 2),
		}
		tc.check(t, proc, modFn)
	}

	// vector MOD const (with null in dividend)
	requireFunction(t, proc, modFn, wantColumn(types.T_int64, []int64{1, 0}, 1),
		inputColumn(types.T_int64, []int64{10, 0}, 1),
		constColumn(types.T_int64, []int64{3}))

	// vector MOD const zero -> all NULL
	requireFunction(t, proc, modFn, wantColumn(types.T_int64, []int64{0, 0}, 0, 1),
		int64Col(10, 7),
		constColumn(types.T_int64, []int64{0}))
}

func Test_ModFn_FloatSemantics(t *testing.T) {
	runFunctionCases(t, modFn, []functionCase{
		newFunctionCase("select float64 MOD cases",
			wantColumn(types.T_float64, []float64{1.5, -1.5}),
			inputColumn(types.T_float64, []float64{7.5, -7.5}),
			inputColumn(types.T_float64, []float64{2, 2})),
		newFunctionCase("select float64_col MOD 0", wantColumn(types.T_float64, []float64{0}, 0),
			inputColumn(types.T_float64, []float64{7.5}),
			inputColumn(types.T_float64, []float64{0})),
	})
}

// Branch coverage for specialTemplateForDivFunction with error-returning kernels.
func Test_DivFn_TemplateBranches(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// const / const
	requireFunction(t, proc, divFn, wantColumn(types.T_float64, []float64{5}),
		constColumn(types.T_float64, []float64{10}),
		constColumn(types.T_float64, []float64{2}))

	// const / const overflow
	requireFunction(t, proc, divFn,
		NewFunctionTestResult(types.T_float64.ToType(), true, []float64{0}, nil),
		constColumn(types.T_float64, []float64{1e308}),
		constColumn(types.T_float64, []float64{1e-308}))

	// const / vector (with null and zero divisor)
	{
		tc := functionCase{
			info: "select 10.0 / float64_col",
			inputs: []FunctionTestInput{
				// the test harness takes the row count from the first parameter,
				// so the const input carries one value per row
				constColumn(types.T_float64, []float64{10, 10, 10}),
				inputColumn(types.T_float64, []float64{2, 0, 4}, 2),
			},
			expect: wantColumn(types.T_float64, []float64{5, 0, 0}, 1, 2),
		}
		tc.check(t, proc, divFn)
	}

	// const / vector without nulls, overflow in loop
	requireFunction(t, proc, divFn,
		NewFunctionTestResult(types.T_float64.ToType(), true, []float64{0, 0}, nil),
		constColumn(types.T_float64, []float64{1e308, 1e308}),
		inputColumn(types.T_float64, []float64{2, 1e-308}))

	// NULL const / vector
	requireFunction(t, proc, divFn, wantColumn(types.T_float64, []float64{0, 0}, 0, 1),
		constColumn(types.T_float64, []float64{0, 0}, 0, 1),
		inputColumn(types.T_float64, []float64{2, 4}))

	// vector / const (zero divisor -> all NULL)
	requireFunction(t, proc, divFn, wantColumn(types.T_float64, []float64{0, 0}, 0, 1),
		inputColumn(types.T_float64, []float64{1, 2}),
		constColumn(types.T_float64, []float64{0}))

	// vector with nulls / const
	requireFunction(t, proc, divFn, wantColumn(types.T_float64, []float64{0.5, 0}, 1),
		inputColumn(types.T_float64, []float64{1, 0}, 1),
		constColumn(types.T_float64, []float64{2}))

	// vector / const overflow
	requireFunction(t, proc, divFn,
		NewFunctionTestResult(types.T_float64.ToType(), true, []float64{0, 0}, nil),
		inputColumn(types.T_float64, []float64{1, 1e308}),
		constColumn(types.T_float64, []float64{1e-308}))

	// vector / vector with nulls and zero divisor
	requireFunction(t, proc, divFn, wantColumn(types.T_float64, []float64{5, 0, 0}, 1, 2),
		inputColumn(types.T_float64, []float64{10, 10, 0}, 2),
		inputColumn(types.T_float64, []float64{2, 0, 5}))

	// vector / vector overflow
	requireFunction(t, proc, divFn,
		NewFunctionTestResult(types.T_float64.ToType(), true, []float64{0}, nil),
		inputColumn(types.T_float64, []float64{1e308}),
		inputColumn(types.T_float64, []float64{1e-308}))
}

// Rows masked by selectList (e.g. short-circuited by CASE/IF) must not be
// evaluated, so an overflow on a masked row must not raise an error. Two
// kernels used to evaluate masked rows anyway: the vector/const branch of
// specialTemplateForDivFunction checked only p1.WithAnyNullValue(), and the
// hand-written integerDivSigned/integerDivUnsigned ignored selectList
// entirely.
func Test_DivFn_SelectListSkipsMaskedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	maskRow1 := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}}

	runMasked := func(info string, fn fEvalFn, inputs []FunctionTestInput, rsTyp types.Type) *vector.Vector {
		tcc := NewFunctionTestCase(proc, inputs,
			NewFunctionTestResult(rsTyp, false, nil, nil), fn)
		t.Cleanup(tcc.Free)
		require.NoError(t, tcc.result.PreExtendAndReset(2), info)
		require.NoError(t, tcc.fn(tcc.parameters, tcc.result, proc, 2, maskRow1), info)
		rsVec := tcc.GetResultVectorDirectly()
		require.True(t, rsVec.GetNulls().Contains(1), info)
		require.False(t, rsVec.GetNulls().Contains(0), info)
		return rsVec
	}

	// divFn vector / const: masked row 1 would overflow to +Inf
	{
		rsVec := runMasked("select case when .. then float64_col / 1e-308 end",
			divFn,
			[]FunctionTestInput{
				inputColumn(types.T_float64, []float64{1, 1e308}),
				constColumn(types.T_float64, []float64{1e-308, 1e-308}),
			},
			types.T_float64.ToType())
		require.Equal(t, 1e308, vector.MustFixedColNoTypeCheck[float64](rsVec)[0])
	}

	// integerDivFn float branch (specialTemplateForDivFunction) vector / const:
	// masked row 1 would exceed BIGINT range
	{
		rsVec := runMasked("select case when .. then float64_col DIV 1 end",
			integerDivFn,
			[]FunctionTestInput{
				inputColumn(types.T_float64, []float64{7, 1e19}),
				constColumn(types.T_float64, []float64{1, 1}),
			},
			types.T_int64.ToType())
		require.Equal(t, int64(7), vector.MustFixedColNoTypeCheck[int64](rsVec)[0])
	}

	// divFn vector / vector: masked-row overflow must be skipped too
	{
		rsVec := runMasked("select case when .. then float64_col1 / float64_col2 end",
			divFn,
			[]FunctionTestInput{
				inputColumn(types.T_float64, []float64{1, 1e308}),
				inputColumn(types.T_float64, []float64{2, 1e-308}),
			},
			types.T_float64.ToType())
		require.Equal(t, 0.5, vector.MustFixedColNoTypeCheck[float64](rsVec)[0])
	}

	// integerDivSigned vector / const: masked MinInt64 DIV 1 must not raise
	{
		rsVec := runMasked("select case when .. then int64_col DIV 1 end",
			integerDivFn,
			[]FunctionTestInput{
				int64Col(7, math.MinInt64),
				constColumn(types.T_int64, []int64{1, 1}),
			},
			types.T_int64.ToType())
		require.Equal(t, int64(7), vector.MustFixedColNoTypeCheck[int64](rsVec)[0])
	}

	// integerDivSigned vector / vector: masked MinInt64 DIV -1 must not raise
	{
		rsVec := runMasked("select case when .. then int64_col1 DIV int64_col2 end",
			integerDivFn,
			[]FunctionTestInput{
				int64Col(7, math.MinInt64),
				int64Col(1, -1),
			},
			types.T_int64.ToType())
		require.Equal(t, int64(7), vector.MustFixedColNoTypeCheck[int64](rsVec)[0])
	}

	// integerDivUnsigned vector / vector: masked MaxUint64 DIV 1 must not raise
	{
		rsVec := runMasked("select case when .. then uint64_col1 DIV uint64_col2 end",
			integerDivFn,
			[]FunctionTestInput{
				inputColumn(types.T_uint64, []uint64{7, math.MaxUint64}),
				inputColumn(types.T_uint64, []uint64{1, 1}),
			},
			types.T_int64.ToType())
		require.Equal(t, int64(7), vector.MustFixedColNoTypeCheck[int64](rsVec)[0])
	}

	// integerDivSigned vector / vector: masked zero divisor must not raise
	// even in strict mode (division-by-zero check must also skip masked rows)
	{
		atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 1)
		defer atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, -1)
		rsVec := runMasked("select case when .. then int64_col1 DIV int64_col2 end",
			integerDivFn,
			[]FunctionTestInput{
				int64Col(7, 5),
				int64Col(1, 0),
			},
			types.T_int64.ToType())
		require.Equal(t, int64(7), vector.MustFixedColNoTypeCheck[int64](rsVec)[0])
	}
}
