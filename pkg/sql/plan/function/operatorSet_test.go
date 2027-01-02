// Copyright 2022 Matrix Origin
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
	"context"
	"fmt"
	"math"
	"testing"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func Test_Operator_Unary_Tilde(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkNamedFunction(t, proc, operatorUnaryTilde[int64], "select unary_tilde(num) with num = 5, -5, null",
		NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{18446744073709551610, 4, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{5, -5, 0}, []bool{false, false, true}),
	)
	{
		// issue #31905: ~ on an unsigned column must be taken in the unsigned
		// 64-bit numeric domain, whatever the storage width is. zero is the
		// discriminating row: a width-typed complement would return 255 here.
		checkNamedFunction(t, proc, operatorUnaryTilde[uint8], "select unary_tilde(tinyint unsigned) with num = 0, 1, 255, null",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				[]uint64{math.MaxUint64, math.MaxUint64 - 1, 18446744073709551360, 0}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0, 1, 255, 0}, []bool{false, false, false, true}),
		)
	}
	checkNamedFunction(t, proc, operatorUnaryTilde[uint16], "select unary_tilde(smallint unsigned) with num = 0, 65535, null",
		NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{math.MaxUint64, 18446744073709486080, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_uint16.ToType(), []uint16{0, 65535, 0}, []bool{false, false, true}),
	)
	checkNamedFunction(t, proc, operatorUnaryTilde[uint32], "select unary_tilde(int unsigned) with num = 0, 1, 4294967295, null",
		NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{math.MaxUint64, math.MaxUint64 - 1, 18446744069414584320, 0}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_uint32.ToType(), []uint32{0, 1, 4294967295, 0}, []bool{false, false, false, true}),
	)
	{
		// bigint unsigned already complemented in the 64-bit domain, keep it.
		checkNamedFunction(t, proc, operatorUnaryTilde[uint64], "select unary_tilde(bigint unsigned) with num = 0, max, null",
			NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{math.MaxUint64, 0, 0}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_uint64.ToType(), []uint64{0, math.MaxUint64, 0}, []bool{false, false, true}),
		)
	}
	{
		// signed neighbors must keep the sign-extension complement behavior.
		checkNamedFunction(t, proc, operatorUnaryTilde[int8], "select unary_tilde(tinyint) with num = -1, -128, 127, null",
			NewFunctionTestResult(types.T_uint64.ToType(), false,
				[]uint64{0, 127, 18446744073709551488, 0}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_int8.ToType(), []int8{-1, -128, 127, 0}, []bool{false, false, false, true}),
		)
	}
	checkNamedFunction(t, proc, operatorUnaryTilde[int16], "select unary_tilde(smallint) with num = -32768, 32767, null",
		NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{32767, 18446744073709518848, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int16.ToType(), []int16{-32768, 32767, 0}, []bool{false, false, true}),
	)
	checkNamedFunction(t, proc, operatorUnaryTilde[int32], "select unary_tilde(int) with num = -2147483648, 2147483647, null",
		NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{2147483647, 18446744071562067968, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int32.ToType(), []int32{-2147483648, 2147483647, 0}, []bool{false, false, true}),
	)
	checkNamedFunction(t, proc, operatorUnaryTilde[int64], "select unary_tilde(bigint) with num = min, max, 0, null",
		NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{9223372036854775807, 9223372036854775808, math.MaxUint64, 0}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(),
			[]int64{math.MinInt64, math.MaxInt64, 0, 0}, []bool{false, false, false, true}),
	)
	{
		// constant input column takes the same numeric-domain path.
		checkNamedFunction(t, proc, operatorUnaryTilde[uint8], "select unary_tilde(const tinyint unsigned zero)",
			NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{math.MaxUint64}, nil),
			NewFunctionTestConstInput(types.T_uint8.ToType(), []uint8{0}, nil),
		)
	}
}

func Test_Operator_Unary_Minus(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkNamedFunction(t, proc, operatorUnaryMinus[int64], "select -(num) with num = 5, -5, null",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{-5, 5, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{5, -5, 0}, []bool{false, false, true}),
	)

	checkNamedFunction(t, proc, operatorUnaryMinusDecimal64, "select -(decimal64) with num = 123, 234, 345, null",
		NewFunctionTestResult(types.T_decimal64.ToType(), false,
			[]types.Decimal64{types.Decimal64(123).Minus(), types.Decimal64(234).Minus(), types.Decimal64(345).Minus(), types.Decimal64(0)}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_decimal64.ToType(),
			[]types.Decimal64{123, 234, 345, 0}, []bool{false, false, false, true}),
	)

	checkNamedFunction(t, proc, operatorUnaryMinusDecimal128, "select -(decimal128) with num = 123, 234, 345, null",
		NewFunctionTestResult(types.T_decimal128.ToType(), false,
			[]types.Decimal128{
				types.Decimal128{B0_63: 123, B64_127: 0}.Minus(),
				types.Decimal128{B0_63: 234, B64_127: 0}.Minus(),
				types.Decimal128{B0_63: 345, B64_127: 0}.Minus(),
				{B0_63: 0, B64_127: 0},
			}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_decimal128.ToType(),
			[]types.Decimal128{
				{B0_63: 123, B64_127: 0},
				{B0_63: 234, B64_127: 0},
				{B0_63: 345, B64_127: 0},
				{B0_63: 0, B64_127: 0},
			}, []bool{false, false, false, true}),
	)
}

func Test_Operator_Unary_Plus(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkNamedFunction(t, proc, operatorUnaryPlus[int64], "select +(num) with num = 5, -5, null",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{5, -5, 0}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{5, -5, 0}, []bool{false, false, true}),
	)
}

func Test_Operator_Is(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
				NewFunctionTestConstInput(types.T_bool.ToType(),
					[]bool{true}, nil),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIs, tc.info, tc.expect, tc.inputs...)
	}

	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
				NewFunctionTestConstInput(types.T_bool.ToType(),
					[]bool{false}, nil),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, true, false}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIs, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_Not(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, true, false, false, true}, nil),
				NewFunctionTestConstInput(types.T_bool.ToType(),
					[]bool{true}, nil),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, true, false, true, true, false}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIsNot, tc.info, tc.expect, tc.inputs...)
	}

	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, true, false, false, true}, nil),
				NewFunctionTestConstInput(types.T_bool.ToType(),
					[]bool{false}, nil),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, true, false, false, true}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIsNot, tc.info, tc.expect, tc.inputs...)
	}

	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{false}, []bool{true}),
				NewFunctionTestConstInput(types.T_bool.ToType(),
					[]bool{false}, nil),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIsNot, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_True(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false}, nil),
		}
		checkNamedFunction(t, proc, operatorIsTrue, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_Not_True(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, true, true}, nil),
		}
		checkNamedFunction(t, proc, operatorIsNotTrue, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_False(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, true, false}, nil),
		}
		checkNamedFunction(t, proc, operatorIsFalse, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_Not_False(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, true}, nil),
		}
		checkNamedFunction(t, proc, operatorIsNotFalse, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_Null(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, false, true}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIsNull, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Is_Not_Null(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false}, []bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, true, false}, nil),
		}
		checkNamedFunction(t, proc, operatorOpIsNotNull, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_And(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				// 3 true + 3 false + 3 null
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, true, true, false, false, false, false, false, false},
					[]bool{false, false, false, false, false, false, true, true, true},
				),

				// 3 loop of `true, false, null`
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false, true, false, false, true, false, false},
					[]bool{false, false, true, false, false, true, false, false, true},
				),
			},
			expect: NewFunctionTestResult(
				types.T_bool.ToType(), false,
				[]bool{true, false, false, false, false, false, false, false, false},
				[]bool{false, false, true, false, false, false, true, false, true}),
		}
		checkNamedFunction(t, proc, opMultiAnd, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Or(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				// 3 true + 3 false + 3 null
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, true, true, false, false, false, false, false, false},
					[]bool{false, false, false, false, false, false, true, true, true},
				),

				// 3 loop of `true, false, null`
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false, true, false, false, true, false, false},
					[]bool{false, false, true, false, false, true, false, false, true},
				),
			},
			expect: NewFunctionTestResult(
				types.T_bool.ToType(), false,
				[]bool{true, true, true, true, false, false, true, false, false},
				[]bool{false, false, false, false, false, true, false, true, true}),
		}
		checkNamedFunction(t, proc, opMultiOr, tc.info, tc.expect, tc.inputs...)
	}
}

func Test_Operator_Xor(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() {
		proc.GetFileService().Close(proc.Ctx)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	{
		tc := scalarCase{
			inputs: []FunctionTestInput{
				// 3 true + 3 false + 3 null
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, true, true, false, false, false, false, false, false},
					[]bool{false, false, false, false, false, false, true, true, true},
				),

				// 3 loop of `true, false, null`
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, false, true, false, false, true, false, false},
					[]bool{false, false, true, false, false, true, false, false, true},
				),
			},
			expect: NewFunctionTestResult(
				types.T_bool.ToType(), false,
				[]bool{false, true, false, true, false, false, false, false, false},
				[]bool{false, false, true, false, false, true, true, true, true}),
		}
		checkNamedFunction(t, proc, xorFn, tc.info, tc.expect, tc.inputs...)
	}

	for _, tc := range []struct {
		name        string
		left, right FunctionTestInput
		wanted      []bool
		nulls       []bool
	}{
		{"left constant", NewFunctionTestConstInput(types.T_bool.ToType(), []bool{false}, nil), NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, false}, []bool{false, false, true}), []bool{true, false, false}, []bool{false, false, true}},
		{"right constant", NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, false}, []bool{false, false, true}), NewFunctionTestConstInput(types.T_bool.ToType(), []bool{true}, nil), []bool{false, true, false}, []bool{false, false, true}},
		{"both constant broadcast", NewFunctionTestConstInput(types.T_bool.ToType(), []bool{false}, nil), NewFunctionTestConstInput(types.T_bool.ToType(), []bool{true}, nil), []bool{true, true, true}, nil},
		{"left constant null", NewFunctionTestConstInput(types.T_bool.ToType(), []bool{false}, []bool{true}), NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, true}, nil), []bool{false, false, false}, []bool{true, true, true}},
		{"right constant null", NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, true}, nil), NewFunctionTestConstInput(types.T_bool.ToType(), []bool{false}, []bool{true}), []bool{false, false, false}, []bool{true, true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewFunctionTestCase(proc, []FunctionTestInput{tc.left, tc.right}, NewFunctionTestResult(types.T_bool.ToType(), false, tc.wanted, tc.nulls), xorFn)
			t.Cleanup(c.Free)
			c.fnLength = len(tc.wanted)
			ok, info := c.Run()
			require.True(t, ok, info)
		})
	}
}

// Test for issue #19998: IF with mixed string and numeric types
// This tests that IF(condition, 'string', number) returns varchar type
func Test_IffCheck_MixedTypes(t *testing.T) {
	// Test case 1: IF(condition, string, int) should return varchar
	{
		inputs := []types.Type{
			types.T_bool.ToType(),
			types.T_varchar.ToType(),
			types.T_int32.ToType(),
		}
		result := iffCheck(nil, inputs)
		require.True(t, result.status != failedFunctionParametersWrong, "iffCheck should accept mixed string/int types")
		require.True(t, len(result.finalType) > 0, "should have final types")
		// The return type should be varchar or char (string types first in retOperatorIffSupports after fix)
		require.True(t, result.finalType[1].Oid.IsMySQLString(), "return type should be string type for mixed types, got: %v", result.finalType[1].Oid)
		require.True(t, result.finalType[2].Oid.IsMySQLString(), "return type should be string type for mixed types, got: %v", result.finalType[2].Oid)
	}

	// Test case 2: IF(condition, int, string) should also return varchar
	{
		inputs := []types.Type{
			types.T_bool.ToType(),
			types.T_int32.ToType(),
			types.T_varchar.ToType(),
		}
		result := iffCheck(nil, inputs)
		require.True(t, result.status != failedFunctionParametersWrong, "iffCheck should accept mixed int/string types")
		require.True(t, len(result.finalType) > 0, "should have final types")
		require.True(t, result.finalType[1].Oid.IsMySQLString(), "return type should be string type for mixed types, got: %v", result.finalType[1].Oid)
		require.True(t, result.finalType[2].Oid.IsMySQLString(), "return type should be string type for mixed types, got: %v", result.finalType[2].Oid)
	}

	// Test case 3: IF(condition, int, int) should return int
	{
		inputs := []types.Type{
			types.T_bool.ToType(),
			types.T_int32.ToType(),
			types.T_int32.ToType(),
		}
		result := iffCheck(nil, inputs)
		require.True(t, result.status != failedFunctionParametersWrong, "iffCheck should accept same int types")
	}
}

func TestIffCheck_PreservesSupportedConditionTypes(t *testing.T) {
	tests := []struct {
		name string
		cond types.Type
		want types.Type
	}{
		{"null", types.T_any.ToType(), types.T_bool.ToType()},
		{"int", types.T_int64.ToType(), types.T_int64.ToType()},
		{"float", types.T_float64.ToType(), types.T_float64.ToType()},
		{"decimal", types.New(types.T_decimal128, 20, 4), types.New(types.T_decimal128, 20, 4)},
		{"bit", types.T_bit.ToType(), types.T_bit.ToType()},
		{"varchar", types.T_varchar.ToType(), types.T_varchar.ToType()},
		{"binary", types.T_binary.ToType(), types.T_binary.ToType()},
		{"varbinary", types.T_varbinary.ToType(), types.T_varbinary.ToType()},
		{"blob", types.T_blob.ToType(), types.T_blob.ToType()},
		{"text", types.T_text.ToType(), types.T_text.ToType()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := iffCheck(nil, []types.Type{
				tt.cond,
				types.T_int64.ToType(),
				types.T_int64.ToType(),
			})
			require.NotEqual(t, failedFunctionParametersWrong, result.status)
			if result.status == succeedWithCast {
				require.Equal(t, tt.want, result.finalType[0])
			}
		})
	}
}

func TestIffCheckPreservesMatchingTextCollation(t *testing.T) {
	for _, charset := range []uint8{
		types.CharsetLegacy,
		types.CharsetUTF8MB4Bin,
		types.CharsetUTF8,
	} {
		textType := types.NewWithCharset(types.T_varchar, 32, 0, charset)
		result := iffCheck(nil, []types.Type{
			types.T_bool.ToType(),
			textType,
			textType,
		})
		require.Equal(t, succeedMatched, result.status)
	}
}

func TestIffCheck_PreservesVectorResultTypes(t *testing.T) {
	for _, typ := range []types.Type{
		types.New(types.T_array_float32, 3, 0),
		types.New(types.T_array_float64, 3, 0),
		types.New(types.T_array_bf16, 3, 0),
		types.New(types.T_array_float16, 3, 0),
		types.New(types.T_array_int8, 3, 0),
		types.New(types.T_array_uint8, 3, 0),
	} {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			result := iffCheck(nil, []types.Type{
				types.T_bool.ToType(),
				typ,
				typ,
			})
			require.Equal(t, succeedMatched, result.status)
		})
	}
}

func TestMediumIntCommonResultTypeIsOrderIndependent(t *testing.T) {
	medium := types.New(types.T_int32, 24, -1)
	ordinary := types.New(types.T_int32, 32, -1)

	for _, inputs := range [][]types.Type{
		{medium, ordinary},
		{ordinary, medium},
		{medium, types.T_any.ToType(), ordinary},
	} {
		resolved := mustResolveFunction(t, context.Background(), "coalesce", inputs)
		require.Equal(t, types.T_int32, resolved.GetReturnType().Oid)
		require.False(t, resolved.GetReturnType().IsMediumInt())
		targets, shouldCast := resolved.ShouldDoImplicitTypeCast()
		require.True(t, shouldCast)
		require.Len(t, targets, len(inputs))
		for _, target := range targets {
			require.Equal(t, types.T_int32, target.Oid)
			require.Equal(t, int32(32), target.Width)
		}
	}

	for _, inputs := range [][]types.Type{
		{types.T_bool.ToType(), medium, ordinary},
		{types.T_bool.ToType(), ordinary, medium},
	} {
		caseResult := caseCheck(nil, inputs)
		require.Equal(t, succeedWithCast, caseResult.status)
		require.Equal(t, int32(32), caseResult.finalType[1].Width)
		require.Equal(t, int32(32), caseResult.finalType[2].Width)

		ifResult := iffCheck(nil, inputs)
		require.Equal(t, succeedWithCast, ifResult.status)
		require.Equal(t, int32(32), ifResult.finalType[1].Width)
		require.Equal(t, int32(32), ifResult.finalType[2].Width)
	}

	pure, ok := CommonMediumIntType([]types.Type{medium, types.T_any.ToType(), medium})
	require.True(t, ok)
	require.Equal(t, int32(24), pure.Width)
	_, ok = CommonMediumIntType([]types.Type{medium, types.T_uint32.ToType()})
	require.False(t, ok, "mixed signedness keeps the existing integer promotion path")
}

func TestCaseCheckVectorResultTypes(t *testing.T) {
	vectorTypes := []types.Type{
		types.New(types.T_array_float32, 3, 0),
		types.New(types.T_array_float64, 3, 0),
		types.New(types.T_array_bf16, 3, 0),
		types.New(types.T_array_float16, 3, 0),
		types.New(types.T_array_int8, 3, 0),
		types.New(types.T_array_uint8, 3, 0),
	}

	for _, typ := range vectorTypes {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			inputs := []types.Type{types.T_bool.ToType(), typ, typ}
			result := caseCheck(nil, inputs)
			require.Equal(t, succeedMatched, result.status)
			require.Equal(t, typ, caseReturnType(inputs))

			resolved, err := GetFunctionByName(context.Background(), "case", inputs)
			require.NoError(t, err)
			require.Equal(t, typ, resolved.GetReturnType())

			withNull := []types.Type{types.T_bool.ToType(), types.T_any.ToType(), typ}
			result = caseCheck(nil, withNull)
			require.Equal(t, succeedWithCast, result.status)
			require.Equal(t, typ, result.finalType[1])
			require.Equal(t, typ, result.finalType[2])

			resolved = mustResolveFunction(t, context.Background(), "case", withNull)
			require.Equal(t, typ, resolved.GetReturnType())

			withoutElse := []types.Type{types.T_bool.ToType(), typ}
			resolved = mustResolveFunction(t, context.Background(), "case", withoutElse)
			require.Equal(t, typ, resolved.GetReturnType())
		})
	}

	unsized := types.New(types.T_array_float32, types.MaxArrayDimension, 0)
	result := caseCheck(nil, []types.Type{types.T_bool.ToType(), unsized, unsized})
	require.Equal(t, succeedMatched, result.status)

	invalidInputs := []struct {
		name   string
		inputs []types.Type
	}{
		{
			name: "different dimension",
			inputs: []types.Type{types.T_bool.ToType(),
				types.New(types.T_array_float32, 2, 0),
				types.New(types.T_array_float32, 3, 0)},
		},
		{
			name: "vector and numeric",
			inputs: []types.Type{types.T_bool.ToType(),
				types.New(types.T_array_float32, 2, 0), types.T_int64.ToType()},
		},
		{
			name: "later when dimension mismatch",
			inputs: []types.Type{types.T_bool.ToType(),
				types.New(types.T_array_float32, 2, 0),
				types.T_bool.ToType(), types.New(types.T_array_float64, 3, 0),
				types.New(types.T_array_float32, 2, 0)},
		},
	}
	for _, tt := range invalidInputs {
		t.Run(tt.name, func(t *testing.T) {
			result := caseCheck(nil, tt.inputs)
			require.Equal(t, failedFunctionParametersWrong, result.status)
			_, err := GetFunctionByName(context.Background(), "case", tt.inputs)
			require.Error(t, err)
		})
	}
}

func TestCaseFixedNullElse(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tt := range []struct {
		name         string
		typ          types.Type
		values, want any
	}{
		{"int64", types.T_int64.ToType(), []int64{1, 2, 3, 4, 5}, []int64{1, 0, 0, 0, 5}},
		{"decimal128", types.T_decimal128.ToType(), []types.Decimal128{{B0_63: 1}, {B0_63: 2}, {B0_63: 3}, {B0_63: 4}, {B0_63: 5}}, []types.Decimal128{{B0_63: 1}, {}, {}, {}, {B0_63: 5}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, true, true, true}, []bool{false, false, true, false, false}),
				NewFunctionTestInput(tt.typ, tt.values, []bool{false, false, false, true, false}),
				NewFunctionTestConstInput(tt.typ, tt.values, []bool{true}),
			}, NewFunctionTestResult(tt.typ, false, tt.want, []bool{false, true, true, true, false}), caseFn)
			defer tc.Free()
			for i := 0; i < 2; i++ {
				ok, info := tc.Run()
				require.True(t, ok, info)
			}
		})
	}

	for _, valueIsNull := range []bool{false, true} {
		t.Run(fmt.Sprintf("constant-value-null=%t", valueIsNull), func(t *testing.T) {
			tc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, true}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{9}, []bool{valueIsNull}),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
			}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{9, 0, 9}, []bool{valueIsNull, true, valueIsNull}), caseFn)
			defer tc.Free()
			ok, info := tc.Run()
			require.True(t, ok, info)
		})
	}

	t.Run("accounted-bitmap-word-boundaries-and-resize", func(t *testing.T) {
		const size = 130
		conditions, values := make([]bool, size), make([]int64, size)
		for _, row := range []int{0, 63, 65, 129} {
			conditions[row], values[row] = true, int64(row+1)
		}
		tc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_bool.ToType(), conditions, nil),
			NewFunctionTestInput(types.T_int64.ToType(), values, nil),
			NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
		}, NewFunctionTestResult(types.T_int64.ToType(), false, nil, nil), caseFn)
		defer tc.Free()
		registry, err := mpool.NewAllocationAccountRegistry(1, 16)
		require.NoError(t, err)
		account, err := registry.Open(1 << 20)
		require.NoError(t, err)
		selection, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
		require.NoError(t, err)
		tc.result.Free()
		tc.result = vector.NewFunctionResultWrapper(types.T_int64.ToType(), selection)
		for _, n := range []int{130, 65, 130} {
			require.NoError(t, tc.result.PreExtendAndReset(n))
			require.NoError(t, caseFn(tc.parameters, tc.result, proc, n))
			result := tc.result.GetResultVector()
			for i := 0; i < n; i++ {
				require.Equal(t, !conditions[i], result.IsNull(uint64(i)), "length %d row %d", n, i)
				if conditions[i] {
					require.Equal(t, values[i], vector.MustFixedColWithTypeCheck[int64](result)[i])
				}
			}
		}
		tc.result.Free()
		tc.result = nil
		require.Zero(t, account.Snapshot().Used)
	})
}

func TestCaseFixedNullElseControls(t *testing.T) {
	proc := testutil.NewProcess(t)
	cond := NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil)
	value := NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 2}, nil)
	for _, test := range []struct {
		name   string
		inputs []FunctionTestInput
		want   []int64
		nulls  []bool
	}{
		{"implicit-null", []FunctionTestInput{cond, value}, []int64{1, 0}, []bool{false, true}},
		{"non-null-else", []FunctionTestInput{cond, value, NewFunctionTestConstInput(types.T_int64.ToType(), []int64{3}, nil)}, []int64{1, 3}, nil},
		{"multiple-when", []FunctionTestInput{cond, value, cond, value, NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true})}, []int64{1, 0}, []bool{false, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkFunction(t, proc, caseFn,
				NewFunctionTestResult(types.T_int64.ToType(), false, test.want, test.nulls),
				test.inputs...,
			)
		})
	}
}

func TestCaseFnVectorResults(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name        string
		typ         types.Type
		trueValues  any
		falseValues any
		want        any
	}{
		{
			name:        "vecf32",
			typ:         types.New(types.T_array_float32, 3, 0),
			trueValues:  [][]float32{{1, -0, 3.5}, {4, 5, 6}, {7, 8, 9}, {10, 11, 12}},
			falseValues: [][]float32{{13, 14, 15}, {16, 17, 18}, {19, 20, 21}, {22, 23, 24}},
			want:        [][]float32{{1, -0, 3.5}, {16, 17, 18}, {19, 20, 21}, {10, 11, 12}},
		},
		{
			name:        "vecf64",
			typ:         types.New(types.T_array_float64, 3, 0),
			trueValues:  [][]float64{{1, -0, 3.5}, {4, 5, 6}, {7, 8, 9}, {10, 11, 12}},
			falseValues: [][]float64{{13, 14, 15}, {16, 17, 18}, {19, 20, 21}, {22, 23, 24}},
			want:        [][]float64{{1, -0, 3.5}, {16, 17, 18}, {19, 20, 21}, {10, 11, 12}},
		},
		{
			name:        "vecbf16",
			typ:         types.New(types.T_array_bf16, 3, 0),
			trueValues:  [][]types.BF16{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}, {10, 11, 12}},
			falseValues: [][]types.BF16{{13, 14, 15}, {16, 17, 18}, {19, 20, 21}, {22, 23, 24}},
			want:        [][]types.BF16{{1, 2, 3}, {16, 17, 18}, {19, 20, 21}, {10, 11, 12}},
		},
		{
			name:        "vecf16",
			typ:         types.New(types.T_array_float16, 3, 0),
			trueValues:  [][]types.Float16{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}, {10, 11, 12}},
			falseValues: [][]types.Float16{{13, 14, 15}, {16, 17, 18}, {19, 20, 21}, {22, 23, 24}},
			want:        [][]types.Float16{{1, 2, 3}, {16, 17, 18}, {19, 20, 21}, {10, 11, 12}},
		},
		{
			name:        "vecint8",
			typ:         types.New(types.T_array_int8, 3, 0),
			trueValues:  [][]int8{{-128, 0, 127}, {4, 5, 6}, {7, 8, 9}, {10, 11, 12}},
			falseValues: [][]int8{{13, 14, 15}, {16, 17, 18}, {19, 20, 21}, {22, 23, 24}},
			want:        [][]int8{{-128, 0, 127}, {16, 17, 18}, {19, 20, 21}, {10, 11, 12}},
		},
		{
			name:        "vecuint8",
			typ:         types.New(types.T_array_uint8, 3, 0),
			trueValues:  [][]uint8{{0, 2, 255}, {4, 5, 6}, {7, 8, 9}, {10, 11, 12}},
			falseValues: [][]uint8{{13, 14, 15}, {16, 17, 18}, {19, 20, 21}, {22, 23, 24}},
			want:        [][]uint8{{0, 2, 255}, {16, 17, 18}, {19, 20, 21}, {10, 11, 12}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkFunction(t, proc, caseFn,
				NewFunctionTestResult(tt.typ, false, tt.want, []bool{false, false, false, true}),
				NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false, false, true}, []bool{false, false, true, false}),
				NewFunctionTestInput(tt.typ, tt.trueValues, []bool{false, false, false, true}),
				NewFunctionTestInput(tt.typ, tt.falseValues, nil),
			)
		})
	}

	typ := types.New(types.T_array_float32, 2, 0)
	checkFunction(t, proc, caseFn,
		NewFunctionTestResult(typ, false, [][]float32{{1, 2}, nil}, []bool{false, true}),
		NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
		NewFunctionTestInput(typ, [][]float32{{1, 2}, {3, 4}}, nil),
	)
}

func TestIffCheck_PreservesBinaryResultTypes(t *testing.T) {
	for _, typ := range []types.Type{
		types.New(types.T_binary, 8, 0),
		types.New(types.T_varbinary, 16, 0),
	} {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			for _, other := range []types.Type{types.T_any.ToType(), typ} {
				result := iffCheck(nil, []types.Type{
					types.T_bool.ToType(),
					typ,
					other,
				})
				require.Equal(t, succeedWithCast, result.status)
				require.Equal(t, typ, result.finalType[1])
				require.Equal(t, typ, result.finalType[2])
			}
		})
	}
}

func TestIffCheckDifferentFixedBinaryPromotesToVarbinary(t *testing.T) {
	result := iffCheck(nil, []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_binary, 4, 0),
		types.New(types.T_binary, 8, 0),
	})
	require.Equal(t, succeedWithCast, result.status)
	require.Equal(t, types.T_varbinary, result.finalType[1].Oid)
	require.Equal(t, int32(8), result.finalType[1].Width)
	require.Equal(t, result.finalType[1], result.finalType[2])
}

func TestIffCheck_VectorCommonType(t *testing.T) {
	vecf32 := types.New(types.T_array_float32, 2, 0)
	vecf64 := types.New(types.T_array_float64, 2, 0)
	for _, branches := range [][]types.Type{{vecf32, vecf64}, {vecf64, vecf32}} {
		result := iffCheck(nil, []types.Type{types.T_bool.ToType(), branches[0], branches[1]})
		require.Equal(t, succeedWithCast, result.status)
		require.Equal(t, types.T_array_float64, result.finalType[1].Oid)
		require.Equal(t, int32(2), result.finalType[1].Width)
		require.Equal(t, result.finalType[1], result.finalType[2])
	}

	result := iffCheck(nil, []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_array_float32, 2, 0),
		types.New(types.T_array_float32, 3, 0),
	})
	require.Equal(t, failedFunctionParametersWrong, result.status)

	result = iffCheck(nil, []types.Type{types.T_bool.ToType(), vecf64, types.T_any.ToType()})
	require.Equal(t, succeedWithCast, result.status)
	require.Equal(t, vecf64, result.finalType[1])
	require.Equal(t, vecf64, result.finalType[2])
}

func TestIffConditionTruthyAt(t *testing.T) {
	proc := testutil.NewProcess(t)

	stringVec := newVectorByType(proc.Mp(), types.T_varchar.ToType(),
		[]string{
			"0", "  -2.5 ", "+0x10", "0b1010", "NaN", "1abc", "bad", "",
			".5xyz", "1e2foo", "1eabc", "-0suffix", "   ",
		}, nil)
	for row, want := range []bool{
		false, true, true, true, false, true, false, false,
		true, true, true, false, false,
	} {
		got, err := IffConditionTruthyAt(stringVec, uint64(row), false, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	got, err := IffConditionTruthyAt(stringVec, 4, false, SQLCompatibilityMatrixOne)
	require.NoError(t, err)
	require.True(t, got, "native mode retains NaN truthiness")
	for _, row := range []uint64{5, 6, 7, 8, 9, 10, 11, 12} {
		_, err := IffConditionTruthyAt(stringVec, row, false, SQLCompatibilityMatrixOne)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	}

	binaryVec := newVectorByType(proc.Mp(), types.T_varbinary.ToType(),
		[]string{"\x00", "16", "\x10", "0x10\x00"}, nil)
	for row, want := range []bool{false, true, true, true} {
		got, err := IffConditionTruthyAt(binaryVec, uint64(row), true, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	intVec := newVectorByType(proc.Mp(), types.T_int64.ToType(), []int64{0, -1, 9}, nil)
	intVec.GetNulls().Add(2)
	for row, want := range []bool{false, true, false} {
		got, err := IffConditionTruthyAt(intVec, uint64(row), false, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	floatVec := newVectorByType(proc.Mp(), types.T_float64.ToType(), []float64{0, -0.1, 1}, nil)
	floatVec.GetNulls().Add(2)
	for row, want := range []bool{false, true, false} {
		got, err := IffConditionTruthyAt(floatVec, uint64(row), false, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	decimalVec := newVectorByType(proc.Mp(), types.New(types.T_decimal64, 10, 1), []types.Decimal64{0, 1, 1}, nil)
	decimalVec.GetNulls().Add(2)
	for row, want := range []bool{false, true, false} {
		got, err := IffConditionTruthyAt(decimalVec, uint64(row), false, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	bitVec := newVectorByType(proc.Mp(), types.T_bit.ToType(), []uint64{0, 1, 1}, nil)
	bitVec.GetNulls().Add(2)
	for row, want := range []bool{false, true, false} {
		got, err := IffConditionTruthyAt(bitVec, uint64(row), false, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	enumVec := newVectorByType(proc.Mp(), types.T_enum.ToType(), []types.Enum{0, 2, 1}, nil)
	enumVec.GetNulls().Add(2)
	for row, want := range []bool{false, true, false} {
		got, err := IffConditionTruthyAt(enumVec, uint64(row), false, SQLCompatibilityMySQL)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestIffFn_StringCondition(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkFunction(t, proc, iffFn,
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20, 11, 12}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"0", "0x10", "  -2.5 "}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 11, 12}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{20, 21, 22}, nil),
	)
}

// ENUM storage is admitted as an IF condition and keeps its own numeric
// truthiness. A NULL condition selects the ELSE branch with its value, and
// the display label never reaches IF through this path.
func TestIffFn_EnumCondition(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumType := types.T_enum.ToType()
	_, err := GetFunctionByName(context.Background(), "if",
		[]types.Type{enumType, types.T_int64.ToType(), types.T_int64.ToType()})
	require.NoError(t, err, "registry must admit ENUM storage as an IF condition")

	checkFunction(t, proc, iffFn,
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20, 11, 12, 23}, nil),
		NewFunctionTestInput(enumType, []types.Enum{0, 1, 2, 2}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 11, 12, 13}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{20, 21, 22, 23}, nil),
	)
}

func TestIffFn_JsonCondition(t *testing.T) {
	proc := testutil.NewProcess(t)
	jsonType := types.T_json.ToType()
	_, err := GetFunctionByName(context.Background(), "if",
		[]types.Type{jsonType, types.T_int64.ToType(), types.T_int64.ToType()})
	require.NoError(t, err, "registry must admit JSON scalars as an IF condition")

	encodedJSON := func(text string) string {
		bj, err := types.ParseStringToByteJson(text)
		require.NoError(t, err)
		encoded, err := bj.Marshal()
		require.NoError(t, err)
		return string(encoded)
	}
	// JSON scalars follow MySQL numeric truth in a boolean condition: 1, true
	// and the string "1" are true; 0, false and the JSON null select the ELSE
	// branch, as does a SQL NULL condition.
	conditions := make([]string, 0, 7)
	conditions = append(conditions,
		encodedJSON("0"), encodedJSON("1"), encodedJSON("true"),
		encodedJSON("false"), encodedJSON(`"1"`), encodedJSON("null"))
	nulls := make([]bool, len(conditions)+1)
	nulls[len(nulls)-1] = true
	conditions = append(conditions, encodedJSON("0"))
	thenValues := make([]int64, 0, len(conditions))
	elseValues := make([]int64, 0, len(conditions))
	for i := range conditions {
		thenValues = append(thenValues, int64(10+i))
		elseValues = append(elseValues, int64(20+i))
	}

	checkFunction(t, proc, iffFn,
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20, 11, 12, 23, 14, 25, 26}, nil),
		NewFunctionTestInput(jsonType, conditions, nulls),
		NewFunctionTestInput(types.T_int64.ToType(), thenValues, nil),
		NewFunctionTestInput(types.T_int64.ToType(), elseValues, nil),
	)
}

// MySQL conditional truth coerces a JSON STRING through its leading numeric
// prefix, not through the strict boolean parser that explicit CAST keeps:
// "2tail" is true like 2, "abc"/""/the string "true" are false like 0, objects
// and arrays coerce to zero, and JSON null or a SQL NULL condition selects the
// ELSE branch. This pins the reviewer-quoted reference boundary.
func TestIffFn_JsonStringCondition(t *testing.T) {
	proc := testutil.NewProcess(t)
	jsonType := types.T_json.ToType()
	_, err := GetFunctionByName(context.Background(), "if",
		[]types.Type{jsonType, types.T_int64.ToType(), types.T_int64.ToType()})
	require.NoError(t, err, "registry must admit JSON scalars as an IF condition")

	encodedJSON := func(text string) string {
		bj, err := types.ParseStringToByteJson(text)
		require.NoError(t, err)
		b, err := bj.Marshal()
		require.NoError(t, err)
		return string(b)
	}

	texts := []string{
		`"true"`,                             // string "true": 0 numerically -> FALSE, unlike the literal true
		`"abc"`,                              // nonnumeric -> 0 -> FALSE
		`"2tail"`, `"2.5"`, `" 12"`, `"1e2"`, // numeric prefixes -> TRUE
		`""`,                // empty -> 0 -> FALSE
		`"true"`, `"false"`, // behavior of the earlier vector
	}
	want := []bool{false, false, true, true, true, true, false, false, false}

	conditions := make([]string, 0, len(texts)+2)
	for _, text := range texts {
		conditions = append(conditions, encodedJSON(text))
	}
	conditions = append(conditions,
		encodedJSON(`{"x":1}`), // object coerces to zero -> FALSE
		encodedJSON("[1,2]"),   // array coerces to zero -> FALSE
	)
	nulls := make([]bool, len(conditions)+2)
	nulls[len(nulls)-1] = true // final row: SQL NULL condition
	conditions = append(conditions, encodedJSON("0"), encodedJSON("null"))

	result := make([]int64, len(conditions))
	for i := range result {
		if i < len(want) && want[i] {
			result[i] = 1
		} else {
			result[i] = 0
		}
	}

	thenValues := make([]int64, len(conditions))
	elseValues := make([]int64, len(conditions))
	for i := range thenValues {
		thenValues[i] = 1
	}

	checkFunction(t, proc, iffFn,
		NewFunctionTestResult(types.T_int64.ToType(), false, result, nil),
		NewFunctionTestInput(jsonType, conditions, nulls),
		NewFunctionTestInput(types.T_int64.ToType(), thenValues, nil),
		NewFunctionTestInput(types.T_int64.ToType(), elseValues, nil),
	)
}

// Searched CASE shares IF's conditional JSON kernel: a JSON condition stays
// in-domain (no strict JSON-to-BOOL cast) and evaluates with the numeric
// coercion above, while explicit CAST ... AS BOOL keeps the strict parser.
func TestCaseFn_JsonCondition(t *testing.T) {
	proc := testutil.NewProcess(t)
	jsonType := types.T_json.ToType()
	strType := types.T_varchar.ToType()
	_, err := GetFunctionByName(context.Background(), "case",
		[]types.Type{jsonType, strType, strType})
	require.NoError(t, err, "registry must resolve case(json, varchar, varchar)")

	encodedJSON := func(text string) string {
		bj, err := types.ParseStringToByteJson(text)
		require.NoError(t, err)
		b, err := bj.Marshal()
		require.NoError(t, err)
		return string(b)
	}

	texts := []string{`"true"`, `"abc"`, `"2tail"`, `""`, `"0.5"`, `"1e2"`, `true`}
	conditions := make([]string, 0, len(texts))
	for _, text := range texts {
		conditions = append(conditions, encodedJSON(text))
	}
	want := []string{"n", "n", "y", "n", "y", "y", "y"}

	thenValues := make([]string, len(texts))
	for i := range thenValues {
		thenValues[i] = "y"
	}
	elseValues := make([]string, len(texts))
	for i := range elseValues {
		elseValues[i] = "n"
	}

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(jsonType, conditions, nil),
			NewFunctionTestInput(strType, thenValues, nil),
			NewFunctionTestInput(strType, elseValues, nil),
		},
		NewFunctionTestResult(strType, false, want, nil), caseFn)
	succeed, info := tc.RunAndFree()
	require.True(t, succeed, info)

	// A NULL ELSE must not route the JSON condition through the BOOL fast path.
	intType := types.T_int64.ToType()
	tc = NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(jsonType, conditions, nil),
		NewFunctionTestConstInput(intType, []int64{1}, nil),
		NewFunctionTestConstInput(intType, []int64{0}, []bool{true}),
	}, NewFunctionTestResult(intType, false, []int64{0, 0, 1, 0, 1, 1, 1},
		[]bool{true, true, false, true, false, false, false}), caseFn)
	succeed, info = tc.RunAndFree()
	require.True(t, succeed, info)
}

// TestJsonNumericPrefix pins MySQL string-to-number conversion for the JSON
// conditional kernel: leading whitespace and sign, one decimal point, a
// well-formed exponent, and zero when no numeric prefix exists.
// TestParseSaturatedDecimalFloatPrefix pins the below-extension-dispatch
// decimal-prefix conversion the conditional JSON kernel shares with ordinary
// string->numeric casts: extension candidates (hex/binary/octal prefixes,
// NaN/Inf text) have no numeric prefix here, and an overflowing prefix
// saturates to +-MaxFloat64 instead of erroring - so the conditional IF/CASE
// kernel reads "1e309" as true while a general string cast keeps its own
// extension behavior (D9).
func TestParseSaturatedDecimalFloatPrefix(t *testing.T) {
	for _, tc := range []struct {
		text string
		want float64
	}{
		{"2tail", 2},
		{"2.5x", 2.5},
		{"abc", 0},
		{"true", 0},
		{"", 0},
		{"  12", 12},
		{"-0.01", -0.01},
		{"+7", 7},
		{".5", 0.5},
		{"1e2", 100},
		{"1e", 1},
		{"1e+", 1},
		{"0.00e1", 0},
		{"0", 0},
		{"1e309", math.MaxFloat64},
		{"-1e309", -math.MaxFloat64},
		{"0x10", 0},
		{"nan", 0},
		{"information", 0},
	} {
		prefix, negative, ok := scanDecimalFloatPrefix(tc.text)
		if !ok {
			require.Equal(t, float64(0), tc.want, "text %q must scan false without a numeric prefix", tc.text)
			continue
		}
		value, valid := parseSaturatedDecimalFloatPrefix(prefix, negative, 64)
		require.True(t, valid, "text %q", tc.text)
		require.Equal(t, tc.want, value, "text %q", tc.text)
	}
}

func TestIffFn_BinaryResults(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, typ := range []types.Type{
		types.New(types.T_binary, 4, 0),
		types.New(types.T_varbinary, 4, 0),
	} {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			checkFunction(t, proc, iffFn,
				NewFunctionTestResult(typ, false, []string{"\x00\x01\xfe\xff", "\x80\x00\x7f\xff"}, nil),
				NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
				NewFunctionTestInput(typ, []string{"\x00\x01\xfe\xff", "\x10\x20"}, nil),
				NewFunctionTestInput(typ, []string{"\xaa\xbb", "\x80\x00\x7f\xff"}, nil),
			)
		})
	}
}

func TestIffFn_VectorResults(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name   string
		typ    types.Type
		values any
		want   any
	}{
		{
			name:   "vecf32",
			typ:    types.T_array_float32.ToType(),
			values: [][]float32{{1, 2, 3}, {4, 5, 6}},
			want:   [][]float32{{1, 2, 3}, {8, 9, 10}},
		},
		{
			name:   "vecf64",
			typ:    types.T_array_float64.ToType(),
			values: [][]float64{{1, 2, 3}, {4, 5, 6}},
			want:   [][]float64{{1, 2, 3}, {8, 9, 10}},
		},
		{
			name:   "vecbf16",
			typ:    types.T_array_bf16.ToType(),
			values: [][]types.BF16{{1, 2, 3}, {4, 5, 6}},
			want:   [][]types.BF16{{1, 2, 3}, {8, 9, 10}},
		},
		{
			name:   "vecf16",
			typ:    types.T_array_float16.ToType(),
			values: [][]types.Float16{{1, 2, 3}, {4, 5, 6}},
			want:   [][]types.Float16{{1, 2, 3}, {8, 9, 10}},
		},
		{
			name:   "vecint8",
			typ:    types.T_array_int8.ToType(),
			values: [][]int8{{-128, 2, 127}, {4, 5, 6}},
			want:   [][]int8{{-128, 2, 127}, {8, 9, 10}},
		},
		{
			name:   "vecuint8",
			typ:    types.T_array_uint8.ToType(),
			values: [][]uint8{{0, 2, 255}, {4, 5, 6}},
			want:   [][]uint8{{0, 2, 255}, {8, 9, 10}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			falseValues := any(nil)
			switch tt.typ.Oid {
			case types.T_array_float32:
				falseValues = [][]float32{{7, 8, 9}, {8, 9, 10}}
			case types.T_array_float64:
				falseValues = [][]float64{{7, 8, 9}, {8, 9, 10}}
			case types.T_array_bf16:
				falseValues = [][]types.BF16{{7, 8, 9}, {8, 9, 10}}
			case types.T_array_float16:
				falseValues = [][]types.Float16{{7, 8, 9}, {8, 9, 10}}
			case types.T_array_int8:
				falseValues = [][]int8{{7, 8, 9}, {8, 9, 10}}
			case types.T_array_uint8:
				falseValues = [][]uint8{{7, 8, 9}, {8, 9, 10}}
			}
			checkFunction(t, proc, iffFn,
				NewFunctionTestResult(tt.typ, false, tt.want, nil),
				NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
				NewFunctionTestInput(tt.typ, tt.values, nil),
				NewFunctionTestInput(tt.typ, falseValues, nil),
			)
		})
	}
}

func TestIffFn_DecimalConditionBatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkFunction(t, proc, iffFn,
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20, 11, 22}, nil),
		NewFunctionTestInput(types.New(types.T_decimal64, 10, 1), []types.Decimal64{0, 1, 1}, []bool{false, false, true}),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 11, 12}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{20, 21, 22}, nil),
	)
}

func Test_CaseCheck_MixedStringNumeric(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_varchar, 11, 0),
		types.T_int32.ToType(),
	}
	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, 3)
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.True(t, result.finalType[1].Oid.IsMySQLString())
	require.True(t, result.finalType[2].Oid.IsMySQLString())
	require.Equal(t, int32(types.MaxVarBinaryLen), result.finalType[1].Width)
	require.Equal(t, int32(types.MaxVarBinaryLen), result.finalType[2].Width)
}

// MySQL treats TRUE/FALSE as the integers 1/0, so a string value branch next
// to a BOOL value branch resolves to VARCHAR and a selected BOOL renders as
// '1'/'0'. Picking BOOL instead casts the string branch to BOOL and fails
// with "'x' is not a valid bool expression" (issue #31294).
func Test_CaseCheck_MixedStringBool(t *testing.T) {
	for _, test := range []struct {
		name   string
		inputs []types.Type
	}{
		{
			name: "string then bool",
			inputs: []types.Type{
				types.T_bool.ToType(),
				types.New(types.T_varchar, 11, 0),
				types.T_bool.ToType(),
			},
		},
		{
			name: "bool then string",
			inputs: []types.Type{
				types.T_bool.ToType(),
				types.T_bool.ToType(),
				types.New(types.T_varchar, 11, 0),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := caseCheck(nil, test.inputs)
			require.Equal(t, succeedWithCast, result.status)
			require.Len(t, result.finalType, 3)
			require.Equal(t, types.T_bool.ToType(), result.finalType[0])
			require.True(t, result.finalType[1].Oid.IsMySQLString(),
				"value branch should cast to a string type, got: %v", result.finalType[1].Oid)
			require.True(t, result.finalType[2].Oid.IsMySQLString(),
				"value branch should cast to a string type, got: %v", result.finalType[2].Oid)
		})
	}
}

func Test_IffCheck_MixedStringBool(t *testing.T) {
	for _, test := range []struct {
		name   string
		inputs []types.Type
	}{
		{
			name:   "string then bool",
			inputs: []types.Type{types.T_bool.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()},
		},
		{
			name:   "bool then string",
			inputs: []types.Type{types.T_bool.ToType(), types.T_bool.ToType(), types.T_varchar.ToType()},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := iffCheck(nil, test.inputs)
			require.Equal(t, succeedWithCast, result.status)
			require.Len(t, result.finalType, 3)
			require.Equal(t, types.T_bool.ToType(), result.finalType[0])
			require.True(t, result.finalType[1].Oid.IsMySQLString(),
				"value branch should cast to a string type, got: %v", result.finalType[1].Oid)
			require.True(t, result.finalType[2].Oid.IsMySQLString(),
				"value branch should cast to a string type, got: %v", result.finalType[2].Oid)
		})
	}

	// BOOL-only branches have no string and keep the BOOL result.
	result := iffCheck(nil, []types.Type{
		types.T_bool.ToType(),
		types.T_bool.ToType(),
		types.T_bool.ToType(),
	})
	require.Equal(t, succeedMatched, result.status)
}

func TestMixedStringNumericToVarcharWithBool(t *testing.T) {
	for _, test := range []struct {
		name   string
		source []types.Type
		wantOK bool
	}{
		{name: "string and bool", source: []types.Type{types.T_varchar.ToType(), types.T_bool.ToType()}, wantOK: true},
		{name: "bool and string", source: []types.Type{types.T_bool.ToType(), types.T_varchar.ToType()}, wantOK: true},
		{name: "char and bool", source: []types.Type{types.New(types.T_char, 5, 0), types.T_bool.ToType()}, wantOK: true},
		{name: "null string and bool", source: []types.Type{types.T_any.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()}, wantOK: true},
		{name: "bool only", source: []types.Type{types.T_bool.ToType(), types.T_bool.ToType()}, wantOK: false},
		{name: "bool and int without string", source: []types.Type{types.T_bool.ToType(), types.T_int32.ToType()}, wantOK: false},
		{name: "string only", source: []types.Type{types.T_varchar.ToType()}, wantOK: false},
		{name: "bool and temporal", source: []types.Type{types.T_bool.ToType(), types.T_date.ToType()}, wantOK: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			retType, ok := mixedStringNumericToVarchar(test.source)
			require.Equal(t, test.wantOK, ok)
			if test.wantOK {
				require.True(t, retType.Oid.IsMySQLString(), "common type should be a string type, got: %v", retType.Oid)
			}
		})
	}
}

// TestMixedStringNumericToVarcharConservativeCapacity pins the shared
// conditional string+numeric contract: TEXT/BLOB branches keep the
// conservative VARCHAR(65535) target, matching the control-flow metadata
// contract (TestBindControlFlowMetadata). BOOL counts as numeric
// (issue #31294), so string/TEXT/BLOB branches mixed with BOOL resolve the
// same way as branches mixed with an integer.
func TestMixedStringNumericToVarcharConservativeCapacity(t *testing.T) {
	mediumText := types.New(types.T_text, types.MaxMediumTextLen, 0)
	mediumBlob := types.New(types.T_blob, types.MaxMediumTextLen, 0)
	for _, test := range []struct {
		name   string
		source []types.Type
	}{
		{name: "string and bool", source: []types.Type{types.T_varchar.ToType(), types.T_bool.ToType()}},
		{name: "bool and string", source: []types.Type{types.T_bool.ToType(), types.T_varchar.ToType()}},
		{name: "width zero text and bool", source: []types.Type{types.T_text.ToType(), types.T_bool.ToType()}},
		{name: "bool and width zero text", source: []types.Type{types.T_bool.ToType(), types.T_text.ToType()}},
		{name: "width zero text and int", source: []types.Type{types.T_text.ToType(), types.T_int32.ToType()}},
		{name: "width zero blob and bool", source: []types.Type{types.T_blob.ToType(), types.T_bool.ToType()}},
		{name: "bool and width zero blob", source: []types.Type{types.T_bool.ToType(), types.T_blob.ToType()}},
		{name: "mediumtext and bool", source: []types.Type{mediumText, types.T_bool.ToType()}},
		{name: "mediumblob and bool", source: []types.Type{mediumBlob, types.T_bool.ToType()}},
		{name: "mediumblob mediumtext and bool", source: []types.Type{mediumBlob, mediumText, types.T_bool.ToType()}},
		{name: "tinytext and bool", source: []types.Type{types.New(types.T_text, types.MaxTinyTextLen, 0), types.T_bool.ToType()}},
		{name: "plain blob and bool", source: []types.Type{types.New(types.T_blob, types.MaxStringSize, 0), types.T_bool.ToType()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			retType, ok := mixedStringNumericToVarchar(test.source)
			require.True(t, ok)
			require.Equal(t, types.T_varchar, retType.Oid)
			require.Equal(t, int32(types.MaxVarBinaryLen), retType.Width)
		})
	}
}

// TestConditionalCheckStringBoolBranchCasts proves the conservative VARCHAR
// target flows through CASE/IF branch casting and the return-type callback
// when a string branch mixes with a BOOL branch (issue #31294).
func TestConditionalCheckStringBoolBranchCasts(t *testing.T) {
	caseResult := caseCheck(nil, []types.Type{types.T_bool.ToType(), types.T_text.ToType(), types.T_bool.ToType()})
	require.Equal(t, succeedWithCast, caseResult.status)
	require.Len(t, caseResult.finalType, 3)
	require.Equal(t, types.T_bool, caseResult.finalType[0].Oid)
	require.Equal(t, types.T_varchar, caseResult.finalType[1].Oid)
	require.Equal(t, int32(types.MaxVarBinaryLen), caseResult.finalType[1].Width)
	require.Equal(t, types.T_varchar, caseResult.finalType[2].Oid)
	require.Equal(t, int32(types.MaxVarBinaryLen), caseResult.finalType[2].Width)

	iffResult := iffCheck(nil, []types.Type{types.T_bool.ToType(), types.T_bool.ToType(), types.T_varchar.ToType()})
	require.Equal(t, succeedWithCast, iffResult.status)
	require.Len(t, iffResult.finalType, 3)
	require.Equal(t, types.T_varchar, iffResult.finalType[1].Oid)
	require.Equal(t, int32(types.MaxVarBinaryLen), iffResult.finalType[1].Width)
	require.Equal(t, types.T_varchar, iffResult.finalType[2].Oid)
	require.Equal(t, int32(types.MaxVarBinaryLen), iffResult.finalType[2].Width)
	require.Equal(t, int32(types.MaxVarBinaryLen), iffReturnType(iffResult.finalType).Width)
}

func TestCaseCheckAcceptsImplicitBooleanConditions(t *testing.T) {
	for _, test := range []struct {
		name      string
		condition types.Type
	}{
		{name: "null", condition: types.T_any.ToType()},
		{name: "float", condition: types.T_float64.ToType()},
		{name: "string", condition: types.T_varchar.ToType()},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := caseCheck(nil, []types.Type{
				test.condition,
				types.T_varchar.ToType(),
				types.T_varchar.ToType(),
			})
			require.Equal(t, succeedWithCast, result.status)
			require.Equal(t, types.T_bool, result.finalType[0].Oid)
		})
	}

	result := caseCheck(nil, []types.Type{
		types.T_date.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	})
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

func TestSignedUnsignedIntegerCommonTypeWithNull(t *testing.T) {
	for _, test := range []struct {
		name   string
		source []types.Type
		wantOK bool
	}{
		{
			name:   "leading null",
			source: []types.Type{types.T_any.ToType(), types.T_uint64.ToType(), types.T_int64.ToType()},
			wantOK: true,
		},
		{
			name:   "middle null",
			source: []types.Type{types.T_uint64.ToType(), types.T_any.ToType(), types.T_int64.ToType()},
			wantOK: true,
		},
		{
			name:   "trailing null",
			source: []types.Type{types.T_uint64.ToType(), types.T_int64.ToType(), types.T_any.ToType()},
			wantOK: true,
		},
		{
			name:   "null and signed only",
			source: []types.Type{types.T_any.ToType(), types.T_int64.ToType()},
			wantOK: false,
		},
		{
			name:   "null and unsigned only",
			source: []types.Type{types.T_uint64.ToType(), types.T_any.ToType()},
			wantOK: false,
		},
		{
			name:   "only null",
			source: []types.Type{types.T_any.ToType()},
			wantOK: false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, ok := signedUnsignedIntegerCommonType(test.source)
			require.Equal(t, test.wantOK, ok)
			if !test.wantOK {
				return
			}
			require.Equal(t, types.T_decimal128, result.Oid)
			require.Equal(t, int32(21), result.Width)
			require.Zero(t, result.Scale)
		})
	}
}

func TestCoalesceSignedUnsignedIntegerCommonType(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, test := range []struct {
		name   string
		inputs []types.Type
	}{
		{
			name:   "int8 and uint64",
			inputs: []types.Type{types.T_int8.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "uint64 and int8",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_int8.ToType()},
		},
		{
			name:   "int32 and uint64",
			inputs: []types.Type{types.T_int32.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "uint64 and int16",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_int16.ToType()},
		},
		{
			name:   "int16 and uint64",
			inputs: []types.Type{types.T_int16.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "uint64 and int32",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_int32.ToType()},
		},
		{
			name:   "int64 and uint64",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "uint64 and int64",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_int64.ToType()},
		},
		{
			name:   "integer branches with null",
			inputs: []types.Type{types.T_int64.ToType(), types.T_any.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "multiple integers signed first",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint32.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "multiple integers uint64 first",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_int64.ToType(), types.T_uint32.ToType()},
		},
		{
			name:   "multiple integers uint32 first",
			inputs: []types.Type{types.T_uint32.ToType(), types.T_int64.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "multiple integers uint64 middle",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint64.ToType(), types.T_uint32.ToType()},
		},
		{
			name:   "multiple integers signed last",
			inputs: []types.Type{types.T_uint32.ToType(), types.T_uint64.ToType(), types.T_int64.ToType()},
		},
		{
			name:   "narrow unsigned and both bigint domains",
			inputs: []types.Type{types.T_uint8.ToType(), types.T_int64.ToType(), types.T_uint64.ToType()},
		},
		{
			name:   "multiple integers reversed",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_uint32.ToType(), types.T_int64.ToType()},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolved := mustResolveFunction(t, proc.Ctx, "coalesce", test.inputs)
			require.Equal(t, types.T_decimal128, resolved.GetReturnType().Oid)
			require.Equal(t, int32(20), resolved.GetReturnType().Width)
			require.Zero(t, resolved.GetReturnType().Scale)

			castTypes, shouldCast := resolved.ShouldDoImplicitTypeCast()
			require.True(t, shouldCast)
			require.Len(t, castTypes, len(test.inputs))
			for _, typ := range castTypes {
				require.Equal(t, types.T_decimal128, typ.Oid)
				require.Equal(t, int32(20), typ.Width)
				require.Zero(t, typ.Scale)
			}
		})
	}
}

func TestCoalesceNarrowUnsignedBigintCommonType(t *testing.T) {
	for _, unsigned := range []types.T{types.T_uint8, types.T_uint16, types.T_uint32} {
		for _, inputs := range [][]types.Type{
			{unsigned.ToType(), types.T_int64.ToType()},
			{types.T_int64.ToType(), unsigned.ToType()},
			{types.T_any.ToType(), unsigned.ToType(), types.T_int64.ToType()},
			{unsigned.ToType(), types.T_any.ToType(), types.T_int64.ToType(), types.T_any.ToType()},
			{unsigned.ToType(), types.T_int64.ToType(), types.T_uint32.ToType()},
			{types.T_int64.ToType(), unsigned.ToType(), types.T_uint16.ToType()},
			{unsigned.ToType(), types.T_uint16.ToType(), types.T_int64.ToType()},
		} {
			t.Run(fmt.Sprint(inputs), func(t *testing.T) {
				resolved := mustResolveFunction(t, context.Background(), "coalesce", inputs)
				require.Equal(t, types.T_int64, resolved.GetReturnType().Oid)
				castTypes, shouldCast := resolved.ShouldDoImplicitTypeCast()
				require.True(t, shouldCast)
				require.Len(t, castTypes, len(inputs))
				for _, typ := range castTypes {
					require.Equal(t, types.T_int64, typ.Oid)
				}
			})
		}
	}
}

func TestCoalesceSignedUnsignedIntegerRequiresDecimalOverload(t *testing.T) {
	result := coalesceCheck(
		[]overload{
			{args: []types.T{types.T_int64}},
			{args: []types.T{types.T_uint64}},
		},
		[]types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
	)
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

func TestCoalesceNarrowUnsignedBigintRequiresIntegerOverload(t *testing.T) {
	result := coalesceCheck(
		[]overload{
			{args: []types.T{types.T_float64}},
			{args: []types.T{types.T_decimal128}},
		},
		[]types.Type{types.T_uint8.ToType(), types.T_int64.ToType()},
	)
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

func TestCoalesceSignedUnsignedIntegerRuleScope(t *testing.T) {
	overloads := []overload{{args: []types.T{types.T_decimal128}}}
	for _, test := range []struct {
		name   string
		inputs []types.Type
	}{
		{
			name:   "without bigint",
			inputs: []types.Type{types.T_int32.ToType(), types.T_uint16.ToType()},
		},
		{
			name:   "without signed integer",
			inputs: []types.Type{types.T_uint64.ToType(), types.T_uint32.ToType()},
		},
		{
			name:   "all untyped null",
			inputs: []types.Type{types.T_any.ToType(), types.T_any.ToType()},
		},
		{
			name:   "non integer branch",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint64.ToType(), types.T_float64.ToType()},
		},
		{
			name:   "narrow unsigned with float branch",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint8.ToType(), types.T_float64.ToType()},
		},
		{
			name:   "narrow unsigned with decimal branch",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint16.ToType(), types.New(types.T_decimal64, 10, 2)},
		},
		{
			name:   "decimal branch",
			inputs: []types.Type{types.T_int64.ToType(), types.T_uint64.ToType(), types.New(types.T_decimal64, 10, 2)},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, ok := coalesceSignedUnsignedIntegerResult(overloads, test.inputs)
			require.False(t, ok)
		})
	}
}

func TestCaseCheckSignedUnsignedIntegerWithNull(t *testing.T) {
	for _, test := range []struct {
		name   string
		inputs []types.Type
	}{
		{
			name: "leading null",
			inputs: []types.Type{
				types.T_bool.ToType(), types.T_any.ToType(),
				types.T_bool.ToType(), types.T_uint64.ToType(),
				types.T_int64.ToType(),
			},
		},
		{
			name: "middle null",
			inputs: []types.Type{
				types.T_bool.ToType(), types.T_uint64.ToType(),
				types.T_bool.ToType(), types.T_any.ToType(),
				types.T_int64.ToType(),
			},
		},
		{
			name: "trailing null",
			inputs: []types.Type{
				types.T_bool.ToType(), types.T_uint64.ToType(),
				types.T_bool.ToType(), types.T_int64.ToType(),
				types.T_any.ToType(),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := caseCheck(nil, test.inputs)
			require.Equal(t, succeedWithCast, result.status)
			require.Len(t, result.finalType, len(test.inputs))
			for i, typ := range result.finalType {
				if i%2 == 0 && i != len(result.finalType)-1 {
					require.Equal(t, types.T_bool, typ.Oid)
					continue
				}
				require.Equal(t, types.T_decimal128, typ.Oid)
				require.Equal(t, int32(21), typ.Width)
				require.Zero(t, typ.Scale)
			}
		})
	}
}

func TestBinaryStringCommonTypePreservesUTF8MB4ByteBound(t *testing.T) {
	tests := []struct {
		name         string
		varcharWidth int32
		wantOID      types.T
		wantWidth    int32
	}{
		{name: "one character", varcharWidth: 1, wantOID: types.T_varbinary, wantWidth: utf8.UTFMax},
		{name: "last bounded character width", varcharWidth: types.MaxVarBinaryLen / utf8.UTFMax, wantOID: types.T_varbinary, wantWidth: types.MaxVarBinaryLen / utf8.UTFMax * utf8.UTFMax},
		{name: "first large character width", varcharWidth: types.MaxVarBinaryLen/utf8.UTFMax + 1, wantOID: types.T_blob},
		{name: "maximum varchar", varcharWidth: types.MaxVarcharLen, wantOID: types.T_blob},
		{name: "unknown varchar", varcharWidth: -1, wantOID: types.T_blob},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, ok := binaryStringCommonType([]types.Type{
				types.New(types.T_varbinary, 1, 0),
				types.New(types.T_varchar, test.varcharWidth, 0),
			})
			require.True(t, ok)
			require.Equal(t, test.wantOID, result.Oid)
			require.Equal(t, test.wantWidth, result.Width)
		})
	}
}

func TestMixedTextBinaryCommonTypeDoesNotNarrowUnknownOrLargeInputs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		inputs []types.Type
		oid    types.T
		width  int32
		ok     bool
	}{
		{"known widths", []types.Type{types.New(types.T_char, 1, 0), types.New(types.T_varbinary, 10, 0)}, types.T_varbinary, 10, true},
		{"character bytes", []types.Type{types.New(types.T_binary, 1, 0), types.New(types.T_varchar, 3, 0)}, types.T_varbinary, 12, true},
		{"unknown binary width", []types.Type{types.New(types.T_char, 1, 0), types.New(types.T_binary, 0, 0)}, types.T_blob, types.MaxLongTextLen, true},
		{"character bytes exceed varbinary", []types.Type{types.New(types.T_varchar, types.MaxVarBinaryLen/utf8.UTFMax+1, 0), types.New(types.T_binary, 1, 0)}, types.T_blob, types.MaxMediumTextLen, true},
		{"large utf8 value needs medium capacity", []types.Type{types.New(types.T_varchar, 20000, 0), types.New(types.T_binary, 1, 0)}, types.T_blob, types.MaxMediumTextLen, true},
		{"nested blob remains binary", []types.Type{types.New(types.T_char, 1, 0), types.New(types.T_blob, types.MaxLongTextLen, 0)}, types.T_blob, types.MaxLongTextLen, true},
		{"text and binary remain materializable", []types.Type{types.New(types.T_text, types.MaxMediumTextLen, 0), types.New(types.T_binary, 1, 0)}, types.T_blob, types.MaxMediumTextLen, true},
		{"bare null contributes no width", []types.Type{types.T_any.ToType(), types.New(types.T_char, 1, 0), types.New(types.T_varbinary, 10, 0)}, types.T_varbinary, 10, true},
		{"pure binary uses existing rule", []types.Type{types.New(types.T_binary, 1, 0), types.New(types.T_varbinary, 10, 0)}, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, ok := MixedTextBinaryCommonType(tc.inputs)
			require.Equal(t, tc.ok, ok)
			if ok {
				require.Equal(t, tc.oid, result.Oid)
				require.Equal(t, tc.width, result.Width)
			}
		})
	}
}

func TestBinaryStringCommonTypePreservesSameFixedBinary(t *testing.T) {
	for _, test := range []struct {
		name      string
		source    []types.Type
		wantOK    bool
		wantOid   types.T
		wantWidth int32
	}{
		{
			name: "same fixed binary",
			source: []types.Type{
				types.New(types.T_binary, 4, 0),
				types.New(types.T_binary, 4, 0),
			},
			wantOK:    true,
			wantOid:   types.T_binary,
			wantWidth: 4,
		},
		{
			name: "different fixed binary widths",
			source: []types.Type{
				types.New(types.T_binary, 4, 0),
				types.New(types.T_binary, 8, 0),
			},
			wantOK:    true,
			wantOid:   types.T_varbinary,
			wantWidth: 8,
		},
		{
			name: "leading null fixed binary",
			source: []types.Type{
				types.T_any.ToType(),
				types.New(types.T_binary, 4, 0),
			},
			wantOK:    true,
			wantOid:   types.T_binary,
			wantWidth: 4,
		},
		{
			name: "trailing null fixed binary",
			source: []types.Type{
				types.New(types.T_binary, 4, 0),
				types.T_any.ToType(),
			},
			wantOK:    true,
			wantOid:   types.T_binary,
			wantWidth: 4,
		},
		{
			name: "middle null fixed binary",
			source: []types.Type{
				types.New(types.T_binary, 4, 0),
				types.T_any.ToType(),
				types.New(types.T_binary, 4, 0),
			},
			wantOK:    true,
			wantOid:   types.T_binary,
			wantWidth: 4,
		},
		{
			name: "leading null varbinary",
			source: []types.Type{
				types.T_any.ToType(),
				types.New(types.T_varbinary, 4, 0),
			},
			wantOK:    true,
			wantOid:   types.T_varbinary,
			wantWidth: 4,
		},
		{
			name: "trailing null varbinary",
			source: []types.Type{
				types.New(types.T_varbinary, 4, 0),
				types.T_any.ToType(),
			},
			wantOK:    true,
			wantOid:   types.T_varbinary,
			wantWidth: 4,
		},
		{
			name: "middle null varbinary",
			source: []types.Type{
				types.New(types.T_varbinary, 4, 0),
				types.T_any.ToType(),
				types.New(types.T_varbinary, 4, 0),
			},
			wantOK:    true,
			wantOid:   types.T_varbinary,
			wantWidth: 4,
		},
		{
			name:   "only null is not binary",
			source: []types.Type{types.T_any.ToType()},
			wantOK: false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, ok := binaryStringCommonType(test.source)
			require.Equal(t, test.wantOK, ok)
			if !test.wantOK {
				return
			}
			require.Equal(t, test.wantOid, result.Oid)
			require.Equal(t, test.wantWidth, result.Width)
		})
	}
}

func Test_CaseCheck_DifferentDecimalScale(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal128, 23, 2),
		types.New(types.T_decimal128, 38, 7),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(38), result.finalType[1].Width)
	require.Equal(t, int32(7), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(38), result.finalType[2].Width)
	require.Equal(t, int32(7), result.finalType[2].Scale)
}

func Test_CaseCheck_MixedDecimalFamilyScale(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 6),
		types.New(types.T_decimal128, 20, 0),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(26), result.finalType[1].Width)
	require.Equal(t, int32(6), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(26), result.finalType[2].Width)
	require.Equal(t, int32(6), result.finalType[2].Scale)
}

func Test_CaseCheck_DecimalWithIntegerPromotesForIntegralWidth(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 0),
		types.T_int64.ToType(),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(19), result.finalType[1].Width)
	require.Equal(t, int32(0), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(19), result.finalType[2].Width)
	require.Equal(t, int32(0), result.finalType[2].Scale)
}

func Test_CaseCheck_Decimal64PromotesForRequiredWidth(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 0),
		types.New(types.T_decimal64, 18, 2),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(20), result.finalType[1].Width)
	require.Equal(t, int32(2), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(20), result.finalType[2].Width)
	require.Equal(t, int32(2), result.finalType[2].Scale)
}

func Test_CaseCheck_Decimal64PromotesForLargeScale(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 0),
		types.New(types.T_decimal64, 18, 18),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(36), result.finalType[1].Width)
	require.Equal(t, int32(18), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(36), result.finalType[2].Width)
	require.Equal(t, int32(18), result.finalType[2].Scale)
}

func Test_CaseCheck_Decimal128PromotesToDecimal256(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal128, 38, 0),
		types.New(types.T_decimal128, 38, 38),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal256, result.finalType[1].Oid)
	require.Equal(t, int32(76), result.finalType[1].Width)
	require.Equal(t, int32(38), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal256, result.finalType[2].Oid)
	require.Equal(t, int32(76), result.finalType[2].Width)
	require.Equal(t, int32(38), result.finalType[2].Scale)
}

func Test_CaseCheck_Decimal256OverflowFails(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal256, 76, 0),
		types.New(types.T_decimal256, 76, 76),
	}

	result := caseCheck(nil, inputs)
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

func Test_SetSafeDecimalWidthAndScaleFromSourceBranches(t *testing.T) {
	nonDecimal := types.T_varchar.ToType()
	originalNonDecimal := nonDecimal
	require.True(t, setSafeDecimalWidthAndScaleFromSource(&nonDecimal, []types.Type{
		types.New(types.T_decimal64, 18, 2),
	}))
	require.Equal(t, originalNonDecimal, nonDecimal)

	noDecimalOrInteger := types.New(types.T_decimal64, 18, 0)
	originalNoDecimalOrInteger := noDecimalOrInteger
	require.True(t, setSafeDecimalWidthAndScaleFromSource(&noDecimalOrInteger, []types.Type{
		types.T_varchar.ToType(),
		types.T_date.ToType(),
	}))
	require.Equal(t, originalNoDecimalOrInteger, noDecimalOrInteger)

	// TRUE/FALSE count as a numeric 0/1 source with exactly one integral
	// digit, matching MySQL semantics when a BOOL value meets a DECIMAL.
	boolNumericSource := types.New(types.T_decimal64, 18, 0)
	require.True(t, setSafeDecimalWidthAndScaleFromSource(&boolNumericSource, []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 2, 2),
	}))
	require.Equal(t, types.New(types.T_decimal64, 3, 2), boolNumericSource)

	decimalScaleLargerThanWidth := types.New(types.T_decimal64, 18, 0)
	require.True(t, setSafeDecimalWidthAndScaleFromSource(&decimalScaleLargerThanWidth, []types.Type{
		types.New(types.T_decimal64, 2, 5),
	}))
	require.Equal(t, types.T_decimal64, decimalScaleLargerThanWidth.Oid)
	require.Equal(t, int32(5), decimalScaleLargerThanWidth.Width)
	require.Equal(t, int32(5), decimalScaleLargerThanWidth.Scale)
}

func Test_IntegerIntegralWidth(t *testing.T) {
	tests := []struct {
		oid  types.T
		want int32
	}{
		{types.T_int8, 3},
		{types.T_uint8, 3},
		{types.T_int16, 5},
		{types.T_uint16, 5},
		{types.T_int32, 10},
		{types.T_uint32, 10},
		{types.T_int64, 19},
		{types.T_uint64, 20},
		{types.T_varchar, 0},
	}

	for _, tt := range tests {
		require.Equal(t, tt.want, integerIntegralWidth(tt.oid))
	}
}

func Test_IffCheck_DifferentDecimalScale(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal128, 23, 2),
		types.New(types.T_decimal128, 38, 7),
	}

	result := iffCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(38), result.finalType[1].Width)
	require.Equal(t, int32(7), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(38), result.finalType[2].Width)
	require.Equal(t, int32(7), result.finalType[2].Scale)
}

func Test_IffCheck_MixedDecimalFamilyScale(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 6),
		types.New(types.T_decimal128, 20, 0),
	}

	result := iffCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(26), result.finalType[1].Width)
	require.Equal(t, int32(6), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(26), result.finalType[2].Width)
	require.Equal(t, int32(6), result.finalType[2].Scale)
}

func Test_IffCheck_DecimalWithIntegerPromotesForIntegralWidth(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 0),
		types.T_int64.ToType(),
	}

	result := iffCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(19), result.finalType[1].Width)
	require.Equal(t, int32(0), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(19), result.finalType[2].Width)
	require.Equal(t, int32(0), result.finalType[2].Scale)
}

func Test_IffCheck_Decimal64PromotesForLargeScale(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal64, 18, 0),
		types.New(types.T_decimal64, 18, 18),
	}

	result := iffCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool.ToType(), result.finalType[0])
	require.Equal(t, types.T_decimal128, result.finalType[1].Oid)
	require.Equal(t, int32(36), result.finalType[1].Width)
	require.Equal(t, int32(18), result.finalType[1].Scale)
	require.Equal(t, types.T_decimal128, result.finalType[2].Oid)
	require.Equal(t, int32(36), result.finalType[2].Width)
	require.Equal(t, int32(18), result.finalType[2].Scale)
}

func Test_IffCheck_Decimal256OverflowFails(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.New(types.T_decimal256, 76, 0),
		types.New(types.T_decimal256, 76, 76),
	}

	result := iffCheck(nil, inputs)
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

func Test_CaseCheck_TextStringBranchesStayText(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.T_text.ToType(),
		types.New(types.T_varchar, 255, 0),
	}
	result := caseCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool, result.finalType[0].Oid)
	require.Equal(t, types.T_text, result.finalType[1].Oid)
	require.Equal(t, types.T_text, result.finalType[2].Oid)
	require.Zero(t, result.finalType[1].Width)
	require.Zero(t, result.finalType[2].Width)
}

func Test_IffCheck_TextStringBranchesStayText(t *testing.T) {
	inputs := []types.Type{
		types.T_bool.ToType(),
		types.T_text.ToType(),
		types.New(types.T_varchar, 255, 0),
	}
	result := iffCheck(nil, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Len(t, result.finalType, len(inputs))
	require.Equal(t, types.T_bool, result.finalType[0].Oid)
	require.Equal(t, types.T_text, result.finalType[1].Oid)
	require.Equal(t, types.T_text, result.finalType[2].Oid)
	require.Zero(t, result.finalType[1].Width)
	require.Zero(t, result.finalType[2].Width)
}

func TestConditionalTextFamilyMarkersStayBounded(t *testing.T) {
	medium := types.New(types.T_text, types.MaxMediumTextLen, 0)
	long := types.New(types.T_text, types.MaxLongTextLen, 0)
	tiny := types.New(types.T_text, types.MaxTinyTextLen, 0)

	for _, tc := range []struct {
		name   string
		result checkResult
		width  int32
		length int
	}{
		{
			name:   "tinytext fits 63 utf8mb4 characters",
			result: iffCheck(nil, []types.Type{types.T_bool.ToType(), tiny, types.New(types.T_varchar, 63, 0)}),
			width:  types.MaxTinyTextLen,
			length: 3,
		},
		{
			name:   "tinytext cannot hold 64 utf8mb4 characters",
			result: iffCheck(nil, []types.Type{types.T_bool.ToType(), types.New(types.T_char, 64, 0), tiny}),
			width:  0, // ordinary TEXT
			length: 3,
		},
		{
			name:   "case mediumtext",
			result: caseCheck(nil, []types.Type{types.T_bool.ToType(), medium, types.New(types.T_varchar, 10, 0)}),
			width:  types.MaxMediumTextLen,
			length: 3,
		},
		{
			name:   "if longtext",
			result: iffCheck(nil, []types.Type{types.T_bool.ToType(), long, long}),
			width:  types.MaxLongTextLen,
			length: 0,
		},
		{
			name: "coalesce mediumtext",
			result: coalesceCheck([]overload{
				{args: []types.T{types.T_varchar}},
				{args: []types.T{types.T_char}},
				{args: []types.T{types.T_text}},
			}, []types.Type{medium, medium}),
			width:  types.MaxMediumTextLen,
			length: 0,
		},
		{
			name:   "case mixed text markers",
			result: caseCheck(nil, []types.Type{types.T_bool.ToType(), tiny, types.T_bool.ToType(), medium, long}),
			width:  types.MaxLongTextLen,
			length: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.length == 0 {
				require.Contains(t, []overloadCheckSituation{succeedMatched, succeedWithCast}, tc.result.status)
				return
			}
			require.Equal(t, succeedWithCast, tc.result.status)
			require.Len(t, tc.result.finalType, tc.length)
			for i, typ := range tc.result.finalType {
				if tc.length > 2 && i%2 == 0 && i < tc.length-1 {
					continue
				}
				require.Equal(t, types.T_text, typ.Oid)
				require.Equal(t, tc.width, typ.Width)
			}
		})
	}
	require.Equal(t, int32(types.MaxLongTextLen),
		iffReturnType([]types.Type{types.T_bool.ToType(), long, long}).Width)
	require.Equal(t, int32(types.MaxMediumTextLen),
		caseReturnType([]types.Type{types.T_bool.ToType(), medium, medium}).Width)
	require.Equal(t, int32(types.MaxMediumTextLen),
		coalesceStringReturnType(types.T_text, []types.Type{medium, medium}).Width)

	// An unbounded expression must not erase the capacity of a wider peer
	// when the result is materialized as a table column.
	require.Equal(t, int32(types.MaxLongTextLen),
		caseReturnType([]types.Type{types.T_bool.ToType(), types.T_text.ToType(), medium}).Width)
}

func TestConditionalStringCollationRevisionPreserved(t *testing.T) {
	native := types.NewWithCharset(
		types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI,
	)
	// This is the ordinary general-ci literal/branch that is merged with the
	// native column by the conditional type resolver. Its narrower width also
	// exercises the result-type widening path.
	general := types.New(types.T_varchar, 1, 0)
	wantCharset := types.CharsetUTF8MB4UnicodeCI
	wantVersion := uint8(types.CollationVersionV1)

	for _, tc := range []struct {
		name   string
		result types.Type
	}{
		{
			name:   "common conditional",
			result: commonConditionalStringType(types.T_varchar.ToType(), []types.Type{native, general}),
		},
		{
			name: "case",
			result: caseReturnType([]types.Type{
				types.T_bool.ToType(), native, general,
			}),
		},
		{
			name:   "if",
			result: iffReturnType([]types.Type{types.T_bool.ToType(), native, general}),
		},
		{
			name:   "coalesce",
			result: coalesceStringReturnType(types.T_varchar, []types.Type{native, general}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, wantCharset, tc.result.Charset)
			require.Equal(t, wantVersion, tc.result.CollationVersion)
		})
	}

	// An untyped NULL branch must not erase the native identity either.
	withNull := commonConditionalStringType(
		types.T_varchar.ToType(), []types.Type{native, types.T_any.ToType()},
	)
	require.Equal(t, wantCharset, withNull.Charset)
	require.Equal(t, wantVersion, withNull.CollationVersion)
}

func Test_CoalesceCheck_MixedStringNumeric(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_varchar}},
		{args: []types.T{types.T_char}},
	}
	inputs := []types.Type{
		types.New(types.T_varchar, 7, 0),
		types.T_int32.ToType(),
		types.New(types.T_char, 13, 0),
		types.T_float64.ToType(),
	}
	result := coalesceCheck(overloads, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Equal(t, 0, result.idx)
	require.Len(t, result.finalType, len(inputs))
	for _, typ := range result.finalType {
		require.True(t, typ.Oid.IsMySQLString())
		require.Equal(t, int32(types.MaxVarBinaryLen), typ.Width)
	}
}

func Test_CoalesceCheck_TextStringBranchesStayText(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_varchar}},
		{args: []types.T{types.T_char}},
		{args: []types.T{types.T_text}},
	}
	inputs := []types.Type{
		types.T_text.ToType(),
		types.New(types.T_varchar, 255, 0),
		types.New(types.T_char, 1, 0),
	}
	result := coalesceCheck(overloads, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Equal(t, 2, result.idx)
	require.Len(t, result.finalType, len(inputs))
	for _, typ := range result.finalType {
		require.Equal(t, types.T_text, typ.Oid)
		require.Zero(t, typ.Width)
	}
}

func TestCoalesceBoundedStringBranchesKeepTheirDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, test := range []struct {
		name   string
		inputs []types.Type
		oid    types.T
		width  int32
		cs     uint8
	}{
		{
			name:   "char and varchar",
			inputs: []types.Type{types.New(types.T_char, 4, 0), types.New(types.T_varchar, 12, 0)},
			oid:    types.T_varchar,
			width:  12,
			cs:     types.CharsetUTF8,
		},
		{
			name:   "varchar and char",
			inputs: []types.Type{types.New(types.T_varchar, 12, 0), types.New(types.T_char, 4, 0)},
			oid:    types.T_varchar,
			width:  12,
			cs:     types.CharsetUTF8,
		},
		{
			name:   "binary and varbinary",
			inputs: []types.Type{types.New(types.T_binary, 4, 0), types.New(types.T_varbinary, 12, 0)},
			oid:    types.T_varbinary,
			width:  12,
			cs:     types.CharsetBinary,
		},
		{
			name:   "varbinary and binary",
			inputs: []types.Type{types.New(types.T_varbinary, 12, 0), types.New(types.T_binary, 4, 0)},
			oid:    types.T_varbinary,
			width:  12,
			cs:     types.CharsetBinary,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolved := mustResolveFunction(t, proc.Ctx, "coalesce", test.inputs)
			require.Equal(t, test.oid, resolved.GetReturnType().Oid)
			require.Equal(t, test.width, resolved.GetReturnType().Width)
			require.Equal(t, test.cs, resolved.GetReturnType().Charset)
		})
	}
}

func TestConditionalJSONResultBranches(t *testing.T) {
	ctx := context.Background()
	j, b, n := types.T_json.ToType(), types.T_bool.ToType(), types.T_int64.ToType()
	v, null := types.New(types.T_varchar, 1, 0), types.T_any.ToType()

	for _, tt := range []struct {
		name   string
		fn     string
		inputs []types.Type
		want   []types.T
	}{
		{"ifnull lowering", "case", []types.Type{b, v, j}, []types.T{types.T_bool, types.T_text, types.T_text}},
		{"if JSON condition", "if", []types.Type{j, j, v}, []types.T{types.T_json, types.T_text, types.T_text}},
		{"if null condition", "if", []types.Type{null, types.T_char.ToType(), j}, []types.T{types.T_bool, types.T_text, types.T_text}},
		{"if numeric peer", "if", []types.Type{n, j, n}, []types.T{types.T_int64, types.T_text, types.T_text}},
		{"case without else", "case", []types.Type{n, j, j, types.T_text.ToType()}, []types.T{types.T_bool, types.T_text, types.T_json, types.T_text}},
		{"late JSON after numeric", "case", []types.Type{b, v, b, n, b, null, j}, []types.T{types.T_bool, types.T_text, types.T_bool, types.T_text, types.T_bool, types.T_text, types.T_text}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res := mustResolveFunction(t, ctx, tt.fn, tt.inputs)
			require.Equal(t, types.T_text, res.GetReturnType().Oid)
			require.Zero(t, res.GetReturnType().Width)
			casts, ok := res.ShouldDoImplicitTypeCast()
			require.True(t, ok)
			require.Len(t, casts, len(tt.want))
			for i, oid := range tt.want {
				require.Equal(t, oid, casts[i].Oid)
				if oid == types.T_text {
					require.Zero(t, casts[i].Width)
				}
			}
		})
	}

	for _, fn := range []string{"case", "if"} {
		for _, peer := range []types.Type{j, null} {
			res := mustResolveFunction(t, ctx, fn, []types.Type{b, j, peer})
			require.Equal(t, types.T_json, res.GetReturnType().Oid)
		}
		for _, binary := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
			_, err := GetFunctionByName(ctx, fn, []types.Type{b, j, binary.ToType()})
			require.Error(t, err)
		}
		native := WithMySQLConditionalBooleanContracts(ctx, false)
		_, err := GetFunctionByName(native, fn, []types.Type{b, v, j})
		require.Error(t, err)
	}
	for _, binary := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
		_, err := GetFunctionByName(ctx, "case", []types.Type{b, n, b, binary.ToType(), j})
		require.Error(t, err)
	}
}

func Test_CoalesceCheck_JSONCharacterResolution(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tt := range []struct {
		name       string
		inputs     []types.Type
		wantReturn types.T
		wantCast   bool
	}{
		{
			name:       "json then varchar",
			inputs:     []types.Type{types.T_json.ToType(), types.T_varchar.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "varchar then json",
			inputs:     []types.Type{types.T_varchar.ToType(), types.T_json.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "json and char",
			inputs:     []types.Type{types.T_json.ToType(), types.T_char.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "json and text",
			inputs:     []types.Type{types.T_json.ToType(), types.T_text.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "null does not change text result",
			inputs:     []types.Type{types.T_json.ToType(), types.T_any.ToType(), types.T_varchar.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "json varchar numeric",
			inputs:     []types.Type{types.T_json.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "varchar numeric json",
			inputs:     []types.Type{types.T_varchar.ToType(), types.T_int64.ToType(), types.T_json.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "numeric json varchar",
			inputs:     []types.Type{types.T_int64.ToType(), types.T_json.ToType(), types.T_varchar.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "json and numeric",
			inputs:     []types.Type{types.T_json.ToType(), types.T_int64.ToType()},
			wantReturn: types.T_text,
			wantCast:   true,
		},
		{
			name:       "all json stays json",
			inputs:     []types.Type{types.T_json.ToType(), types.T_json.ToType()},
			wantReturn: types.T_json,
		},
		{
			name:       "null does not change json result",
			inputs:     []types.Type{types.T_json.ToType(), types.T_any.ToType()},
			wantReturn: types.T_json,
			wantCast:   true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result := mustResolveFunction(t, proc.Ctx, "coalesce", tt.inputs)
			require.Equal(t, tt.wantReturn, result.GetReturnType().Oid)
			if tt.wantReturn == types.T_text {
				require.Zero(t, result.GetReturnType().Width)
			}

			castTypes, shouldCast := result.ShouldDoImplicitTypeCast()
			require.Equal(t, tt.wantCast, shouldCast)
			if !tt.wantCast {
				return
			}
			require.Len(t, castTypes, len(tt.inputs))
			for i := range castTypes {
				require.Equal(t, tt.wantReturn, castTypes[i].Oid)
				if tt.wantReturn == types.T_text {
					require.Zero(t, castTypes[i].Width)
				}
			}
		})
	}

	for _, typ := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
		for _, inputs := range [][]types.Type{
			{types.T_json.ToType(), typ.ToType()},
			{types.T_json.ToType(), typ.ToType(), types.T_int64.ToType()},
			{types.T_int64.ToType(), typ.ToType(), types.T_json.ToType()},
		} {
			t.Run(fmt.Sprintf("reject %s at %v", typ, inputs), func(t *testing.T) {
				_, err := GetFunctionByName(proc.Ctx, "coalesce", inputs)
				require.Error(t, err)
			})
		}
	}
}

// issue #24565: COALESCE over decimal branches with different scales must align
// scale/width across all branches, otherwise the result inherits the first
// branch's scale while carrying another branch's raw value (magnified result).
func Test_CoalesceCheck_DecimalScaleAlignment(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_decimal64}},
		{args: []types.T{types.T_decimal128}},
	}
	inputs := []types.Type{
		types.New(types.T_decimal128, 23, 2),
		types.New(types.T_decimal128, 38, 7),
	}
	result := coalesceCheck(overloads, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Equal(t, 1, result.idx) // decimal128 overload
	require.Len(t, result.finalType, len(inputs))
	for _, typ := range result.finalType {
		require.Equal(t, types.T_decimal128, typ.Oid)
		require.Equal(t, int32(7), typ.Scale)
		require.Equal(t, int32(38), typ.Width)
	}
}

func Test_CoalesceCheck_DecimalAligned_NoCast(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_decimal64}},
		{args: []types.T{types.T_decimal128}},
	}
	inputs := []types.Type{
		types.New(types.T_decimal128, 20, 4),
		types.New(types.T_decimal128, 20, 4),
	}
	result := coalesceCheck(overloads, inputs)
	// Already aligned -> no alignment cast needed, plain direct match.
	require.Equal(t, succeedMatched, result.status)
	require.Equal(t, 1, result.idx)
}

// issue #24565 review: when the combined integral width + scale overflows
// decimal128, coalesce must promote the common type to decimal256 instead of
// keeping decimal128 (which would drop integer capacity and overflow on cast).
func Test_CoalesceCheck_DecimalPromoteToDecimal256(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_decimal64}},
		{args: []types.T{types.T_decimal128}},
		{args: []types.T{types.T_decimal256}},
	}
	inputs := []types.Type{
		types.New(types.T_decimal128, 38, 0),  // 38 integral digits
		types.New(types.T_decimal128, 38, 38), // 38 fractional digits
	}
	result := coalesceCheck(overloads, inputs)
	require.Equal(t, succeedWithCast, result.status)
	require.Equal(t, 2, result.idx) // decimal256 overload
	require.Len(t, result.finalType, len(inputs))
	for _, typ := range result.finalType {
		require.Equal(t, types.T_decimal256, typ.Oid)
		require.Equal(t, int32(38), typ.Scale)
		require.Equal(t, int32(76), typ.Width) // 38 integral + 38 scale
	}
}

// required precision overflows decimal256 -> coalesce fails instead of
// silently truncating.
func Test_CoalesceCheck_DecimalOverflowFails(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_decimal128}},
		{args: []types.T{types.T_decimal256}},
	}
	inputs := []types.Type{
		types.New(types.T_decimal256, 76, 0),
		types.New(types.T_decimal256, 76, 76), // 76 integral + 76 scale = 152 > 76
	}
	result := coalesceCheck(overloads, inputs)
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

// the aligned decimal type has no matching overload -> coalesce fails.
func Test_CoalesceCheck_DecimalNoOverloadFails(t *testing.T) {
	overloads := []overload{
		{args: []types.T{types.T_decimal64}},
		{args: []types.T{types.T_decimal128}},
	} // no decimal256 overload
	inputs := []types.Type{
		types.New(types.T_decimal128, 38, 0),
		types.New(types.T_decimal128, 38, 38), // requires decimal256
	}
	result := coalesceCheck(overloads, inputs)
	require.Equal(t, failedFunctionParametersWrong, result.status)
}

func Test_CaseFn_Decimal256Execution(t *testing.T) {
	proc := testutil.NewProcess(t)
	d1, err := types.ParseDecimal256("111111111111111111111111111111111111111", 76, 0)
	require.NoError(t, err)
	d2, err := types.ParseDecimal256("999999999999999999999999999999999999999", 76, 0)
	require.NoError(t, err)
	retType := types.New(types.T_decimal256, 76, 0)
	// CASE WHEN TRUE THEN d1 ELSE d2 → row0=d1; CASE WHEN FALSE THEN d1 ELSE d2 → row1=d2
	checkNamedFunction(t, proc, caseFn, "caseFn decimal256: CASE WHEN c THEN d1 ELSE d2",
		NewFunctionTestResult(retType, false, []types.Decimal256{d1, d2}, nil),
		NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
		NewFunctionTestInput(retType, []types.Decimal256{d1, d1}, nil),
		NewFunctionTestInput(retType, []types.Decimal256{d2, d2}, nil),
	)
}

func Test_CaseFn_VarBinaryExecution(t *testing.T) {
	proc := testutil.NewProcess(t)
	retType := types.New(types.T_varbinary, 6, 0)
	checkNamedFunction(t, proc, caseFn, "caseFn varbinary: CASE WHEN c THEN a ELSE bc",
		NewFunctionTestResult(retType, false, []string{"a", "bc"}, nil),
		NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
		NewFunctionTestInput(retType, []string{"a", "a"}, nil),
		NewFunctionTestInput(retType, []string{"bc", "bc"}, nil),
	)
}

func Test_IffFn_Decimal256Execution(t *testing.T) {
	proc := testutil.NewProcess(t)
	d1, err := types.ParseDecimal256("123456789012345678901234567890123456789", 76, 0)
	require.NoError(t, err)
	d2, err := types.ParseDecimal256("987654321098765432109876543210987654321", 76, 0)
	require.NoError(t, err)
	retType := types.New(types.T_decimal256, 76, 0)
	// IFF(TRUE, d1, d2) → d1; IFF(FALSE, d1, d2) → d2
	checkNamedFunction(t, proc, iffFn, "iffFn decimal256: IFF(c, d1, d2)",
		NewFunctionTestResult(retType, false, []types.Decimal256{d1, d2}, nil),
		NewFunctionTestInput(types.T_bool.ToType(), []bool{true, false}, nil),
		NewFunctionTestInput(retType, []types.Decimal256{d1, d1}, nil),
		NewFunctionTestInput(retType, []types.Decimal256{d2, d2}, nil),
	)
}

func Test_CaseWhen_WithNullAndStringComparison(t *testing.T) {
	// Test CASE WHEN with NULL value compared to string
	// This should not error, matching MySQL behavior
	proc := testutil.NewProcess(t)

	// Test: CASE 1/0 WHEN 'a' THEN 'true' ELSE 'false' END
	// 1/0 returns NULL, NULL = 'a' should return NULL (false in bool context)
	// So result should be 'false' (from ELSE clause)
	tc := scalarCase{
		info: "CASE NULL WHEN 'a' THEN 'true' ELSE 'false' END",
		inputs: []FunctionTestInput{
			// Condition: NULL = 'a' -> false
			NewFunctionTestInput(types.T_bool.ToType(),
				[]bool{false}, []bool{false}),
			// THEN value
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"true"}, []bool{false}),
			// ELSE value
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"false"}, []bool{false}),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
			[]string{"false"}, []bool{false}),
	}

	checkNamedFunction(t, proc, strCaseFn, tc.info, tc.expect, tc.inputs...)
}

// TestConditionalBooleanModeGates pins the D11 two-carrier contract at the
// admission layer: the default statement keeps the MySQL contracts (JSON IF
// and CASE conditions admitted), while a native-mode statement binds with the
// pre-contract admission (JSON conditions reject, exactly as base did).
func TestConditionalBooleanModeGates(t *testing.T) {
	jsonType := types.T_json.ToType()
	boolType := types.T_bool.ToType()
	intType := types.T_int64.ToType()
	mysqlCtx := context.Background()
	nativeCtx := WithMySQLConditionalBooleanContracts(context.Background(), false)
	require.True(t, MySQLConditionalBooleanContracts(mysqlCtx), "default statement keeps the MySQL contracts")
	require.False(t, MySQLConditionalBooleanContracts(nativeCtx))

	_, err := GetFunctionByName(mysqlCtx, "if",
		[]types.Type{jsonType, intType, intType})
	require.NoError(t, err, "MySQL statement admits a JSON scalar IF condition")
	_, err = GetFunctionByName(nativeCtx, "if",
		[]types.Type{jsonType, intType, intType})
	require.Error(t, err, "native statement rejects a JSON IF condition like the pre-contract behavior")

	_, err = GetFunctionByName(mysqlCtx, "case",
		[]types.Type{jsonType, intType, boolType, intType})
	require.NoError(t, err, "MySQL statement admits a JSON CASE WHEN condition")
	_, err = GetFunctionByName(nativeCtx, "case",
		[]types.Type{jsonType, intType, boolType, intType})
	require.Error(t, err, "native statement rejects a JSON CASE WHEN condition like the pre-contract behavior")

	// Raw ENUM conditions outside the display wrapper: the MySQL contracts
	// admit them (the cut list keeps the storage-typed condition in-domain),
	// while the pre-contract admission rejected them - the display-wrapped
	// VARCHAR is what base silently consumed as text truth.
	enumType := types.T_enum.ToType()
	mustResolveFunction(t, mysqlCtx, "if", []types.Type{enumType, intType, intType})
	_, err = GetFunctionByName(nativeCtx, "if", []types.Type{enumType, intType, intType})
	require.Error(t, err, "the pre-contract admission rejected a raw ENUM condition")

	// The searched CASE keeps the same two-mode boundary: a raw ENUM
	// condition binds through the storage-truth contracts only in MySQL mode,
	// and a native-mode statement keeps the legacy admission that the
	// pre-contract table rejected. The display-wrapped operand a native
	// statement actually binds is handled below by the byte-identical legacy
	// string path.
	mustResolveFunction(t, mysqlCtx, "case", []types.Type{enumType, intType, intType})
	_, err = GetFunctionByName(nativeCtx, "case", []types.Type{enumType, intType, intType})
	require.Error(t, err, "native statement rejects a raw ENUM CASE WHEN condition like the pre-contract behavior")
}

// TestEnumBoolCastContractBoundaries pins the D11 shared cast boundary after
// the general implicit-cast rule reverted to base. The general table keeps no
// ENUM -> BOOL row in any mode, so every context-free consumer (AND/OR/XOR,
// NOT, IS TRUE/FALSE, legacy IF/CASE admission) keeps its base behavior; the
// storage-truth BOOL cast stays reachable only through the explicitly
// mode-gated cast bindings and the MySQL-only condition admissions.
func TestEnumBoolCastContractBoundaries(t *testing.T) {
	mysqlCtx := context.Background()
	nativeCtx := WithMySQLConditionalBooleanContracts(context.Background(), false)
	enumType := types.T_enum.ToType()
	boolType := types.T_bool.ToType()
	int64Type := types.T_int64.ToType()

	// The general implicit-cast table is mode-free: the ENUM -> BOOL row base
	// never had must stay absent, otherwise the byte-for-byte legacy checkers
	// (AND/OR/XOR/NOT, legacy IF/CASE) would admit the new conversion on
	// native-mode statements.
	can, cost := fixedImplicitTypeCast(enumType, types.T_bool)
	require.False(t, can)
	require.Zero(t, cost)

	// The explicit cast applications keep the pair in MySQL mode and reject
	// it in native mode (base admitted no such pair). cast_strict resolves
	// string/temporal targets only, so BOOL rejects in both modes before the
	// mode gate is even consulted.
	_, strictErr := GetFunctionByName(mysqlCtx, "cast_strict", []types.Type{enumType, boolType})
	require.Error(t, strictErr, "BOOL is not a strict string/temporal assignment target in any mode")
	for _, name := range []string{"cast", "cast_assign", "cast_ignore"} {
		_, err := GetFunctionByName(mysqlCtx, name, []types.Type{enumType, boolType})
		require.NoError(t, err, name, "MySQL-mode statements keep the ENUM storage-truth BOOL cast")
		_, err = GetFunctionByName(nativeCtx, name, []types.Type{enumType, boolType})
		require.Error(t, err, name, "native-mode statements keep the pre-contract cast rejection")
	}

	// The boolean-argument operators stay base-identical for raw ENUM
	// operands in native mode; the MySQL-mode normalization hands them a
	// BOOL-typed operand instead, through the explicit cast above.
	for _, name := range []string{"and", "or", "xor", "not", "istrue", "isnottrue", "isfalse", "isnotfalse"} {
		_, err := GetFunctionByName(nativeCtx, name, []types.Type{enumType})
		if name == "and" || name == "or" || name == "xor" {
			_, err = GetFunctionByName(nativeCtx, name, []types.Type{enumType, enumType})
		}
		require.Error(t, err, name, "the raw ENUM operand keeps the pre-contract rejection on native statements")
	}
	_, err := GetFunctionByName(mysqlCtx, "and", []types.Type{enumType, int64Type})
	require.Error(t, err,
		"the binding seam stays mode-free: a raw ENUM operand still rejects AND even in MySQL mode; the rewiring belongs to the binder-side recovery")
}

func TestConditionalTemporalTextBranchResolution(t *testing.T) {
	boolType := types.T_bool.ToType()
	textType := types.New(types.T_varchar, 3, 0)
	for _, mode := range []struct {
		name  string
		mysql bool
	}{{"mysql", true}, {"native", false}} {
		for _, name := range []string{"if", "case"} {
			for _, temporal := range []types.Type{
				types.T_year.ToType(), types.T_date.ToType(), types.New(types.T_datetime, 6, 6),
				types.New(types.T_timestamp, 6, 6), types.New(types.T_time, 6, 6),
			} {
				t.Run(mode.name+"/"+name+"/"+temporal.Oid.String(), func(t *testing.T) {
					ctx := WithMySQLConditionalBooleanContracts(t.Context(), mode.mysql)
					for _, branches := range [][2]types.Type{{temporal, textType}, {textType, temporal}} {
						resolved := mustResolveFunction(t, ctx, name, []types.Type{boolType, branches[0], branches[1]})
						require.Equal(t, types.T_varchar, resolved.GetReturnType().Oid)
					}
					temporalOnly := mustResolveFunction(t, ctx, name, []types.Type{boolType, temporal, temporal})
					// Without a string branch, YEAR keeps its existing integer promotion.
					want := temporal.Oid
					if want == types.T_year {
						want = types.T_int64
					}
					require.Equal(t, want, temporalOnly.GetReturnType().Oid)
					require.Equal(t, temporal.Scale, temporalOnly.GetReturnType().Scale)
				})
			}
		}
	}
}

func TestCoalesceTemporalVarcharWidth(t *testing.T) {
	for _, tc := range []struct {
		temporal    types.Type
		width, want int32
	}{
		{types.T_year.ToType(), 1, 4},
		{types.T_year.ToType(), 12, 12},
		{types.T_date.ToType(), 3, 10},
		{types.T_time.ToTypeWithScale(6), 3, 17},
		{types.T_datetime.ToType(), 48, 48},
		{types.T_timestamp.ToTypeWithScale(6), 10, 26},
	} {
		text := types.New(types.T_varchar, tc.width, 0)
		for _, inputs := range [][]types.Type{{text, tc.temporal}, {tc.temporal, text}} {
			resolved := mustResolveFunction(t, t.Context(), "coalesce", inputs)
			require.Equal(t, tc.want, resolved.GetReturnType().Width, inputs)
			casts, ok := resolved.ShouldDoImplicitTypeCast()
			require.True(t, ok)
			for _, cast := range casts {
				require.Equal(t, types.T_varchar, cast.Oid)
				require.Equal(t, tc.want, cast.Width, inputs)
			}
		}
	}
}

func TestConditionalTemporalTextBoundaries(t *testing.T) {
	b, d := types.T_bool.ToType(), types.T_date.ToType()
	txt := types.NewWithCharset(types.T_text, types.MaxMediumTextLen, 0, types.CharsetUTF8MB4UnicodeCI)
	for _, tc := range []struct {
		name   string
		fn     string
		inputs []types.Type
		want   types.T
	}{
		{"empty literal", "case", []types.Type{b, types.New(types.T_char, 0, 0), d}, types.T_varchar},
		{"wide text", "if", []types.Type{b, txt, types.T_time.ToType()}, types.T_text},
		{"untyped null", "case", []types.Type{b, d, b, types.T_any.ToType(), txt}, types.T_text},
		{"year with wide text", "coalesce", []types.Type{types.T_year.ToType(), txt}, types.T_text},
		{"coalesce temporal first", "coalesce", []types.Type{d, txt}, types.T_text},
		{"coalesce text first", "coalesce", []types.Type{txt, types.T_any.ToType(), types.T_timestamp.ToType()}, types.T_text},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved := mustResolveFunction(t, t.Context(), tc.fn, tc.inputs)
			result := resolved.GetReturnType()
			require.Equal(t, tc.want, result.Oid)
			casts, ok := resolved.ShouldDoImplicitTypeCast()
			require.True(t, ok)
			require.Len(t, casts, len(tc.inputs))
			if tc.want == types.T_text {
				require.Equal(t, txt.Charset, result.Charset)
				require.Equal(t, txt.CollationVersion, result.CollationVersion)
				require.Equal(t, txt.Width, result.Width)
			}
			for i, typ := range tc.inputs {
				if typ.Oid != types.T_bool {
					require.Equal(t, result, casts[i])
				}
			}
		})
	}

	for _, tc := range []struct {
		input types.Type
		width int32
	}{
		{types.New(types.T_text, types.MaxTinyTextLen, 0), types.MaxTinyTextLen},
		{types.New(types.T_text, types.MaxLongTextLen, 0), types.MaxLongTextLen},
		{types.T_text.ToType(), types.MaxLongTextLen},
		{types.New(types.T_varchar, types.MaxVarcharLen+1, 0), types.MaxMediumTextLen},
		{types.New(types.T_varchar, -1, 0), types.MaxLongTextLen},
	} {
		result, ok := mixedConditionalStringType([]types.Type{d, tc.input})
		require.True(t, ok)
		require.Equal(t, types.T_text, result.Oid)
		require.Equal(t, tc.width, result.Width)
	}

	// A binary literal can have a VARCHAR-shaped container.
	raw := types.NewWithCharset(types.T_varchar, 3, 0, types.CharsetBinary)
	_, ok := mixedConditionalStringType([]types.Type{d, raw})
	require.False(t, ok)
}

func TestCaseDateIntegerStringDomain(t *testing.T) {
	ctx := context.Background()
	date := types.T_date.ToType()
	boolean := types.T_bool.ToType()
	json := types.T_json.ToType()
	for _, tc := range []struct {
		name   string
		inputs []types.Type
		width  int32
		when   types.Type
	}{
		{"date is wider", []types.Type{boolean, types.T_int16.ToType(), date}, 10, boolean},
		{"signed INT width", []types.Type{types.T_int32.ToType(), date, types.T_int32.ToType()}, 11, boolean},
		{"unsigned BIGINT width", []types.Type{json, types.T_uint64.ToType(), date}, 20, json},
		{"FLOAT16 WHEN integer THEN", []types.Type{types.T_float16.ToType(), types.T_int32.ToType(), date}, 11, boolean},
		{"FLOAT16 WHEN date THEN", []types.Type{types.T_float16.ToType(), date, types.T_int32.ToType()}, 11, boolean},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, err := GetFunctionByName(ctx, "case", tc.inputs)
			require.NoError(t, err)
			ret := bound.GetReturnType()
			require.Equal(t, types.T_varchar, ret.Oid)
			require.Equal(t, tc.width, ret.Width)
			casts, ok := bound.ShouldDoImplicitTypeCast()
			require.True(t, ok)
			require.Equal(t, []types.Type{tc.when, ret, ret}, casts)
			ordinary := allSupportedFunctions[CASE].checkArgumentTypesWidening(tc.inputs, nil)
			require.Equal(t, succeedWithCast, ordinary.status)
			require.Equal(t, ordinary.finalType[0], casts[0], "preserve WHEN target after ordinary widening")
			speculative, ok := GetFunctionByNameWithoutError("case", tc.inputs)
			require.True(t, ok)
			require.Equal(t, ret, speculative.GetReturnType())
			speculativeCasts, ok := speculative.ShouldDoImplicitTypeCast()
			require.True(t, ok)
			require.Equal(t, casts, speculativeCasts)
		})
	}
}

func TestCaseDateIntegerStringDomainBoundaries(t *testing.T) {
	ctx := context.Background()
	cond := types.T_bool.ToType()
	date := types.T_date.ToType()
	integer := types.T_int32.ToType()
	any := types.T_any.ToType()
	inputs := []types.Type{cond, date, cond, integer, any}

	args := make([]*plan.Expr, len(inputs))
	args[4] = plan.NewLiteralExpr(plan.Type{Id: int32(types.T_any)}, &plan.Literal{Isnull: true})
	bound, err := GetCaseFunctionByArguments(ctx, inputs, args)
	require.NoError(t, err)
	ret := bound.GetReturnType()
	require.Equal(t, types.T_varchar, ret.Oid)
	require.Equal(t, int32(11), ret.Width)
	casts, ok := bound.ShouldDoImplicitTypeCast()
	require.True(t, ok)
	require.Equal(t, []types.Type{cond, ret, cond, ret, ret}, casts)

	for _, peer := range []types.T{
		types.T_any, types.T_bool, types.T_bit, types.T_year, types.T_datetime,
		types.T_float64, types.T_decimal64, types.T_varchar, types.T_varbinary,
	} {
		t.Run(peer.String(), func(t *testing.T) {
			inputs := []types.Type{cond, date, cond, integer, peer.ToType()}
			ordinary := allSupportedFunctions[CASE].checkArgumentTypesWidening(inputs, nil)
			require.Equal(t, ordinary, caseDateIntegerCheck(inputs, nil, ordinary),
				"a third value domain must keep its existing resolver")
		})
	}

	// The expression-aware path must not mistake an unbound parameter for
	// a literal NULL, nor turn a rejected condition into an admitted one.
	unknownArgs := append([]*plan.Expr(nil), args...)
	unknownArgs[4] = &plan.Expr{Typ: plan.Type{Id: int32(types.T_any)}, Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
	ordinary := allSupportedFunctions[CASE].checkArgumentTypesWidening(inputs, nil)
	require.Equal(t, ordinary, caseDateIntegerCheck(inputs, unknownArgs, ordinary))
	badInputs := []types.Type{types.T_array_float32.ToType(), date, integer}
	rejected := allSupportedFunctions[CASE].checkArgumentTypesWidening(badInputs, nil)
	require.Equal(t, failedFunctionParametersWrong, rejected.status)
	require.Equal(t, rejected, caseDateIntegerCheck(badInputs, nil, rejected))

	for _, tc := range []struct {
		name   string
		ctx    context.Context
		legacy func([]types.Type) checkResult
	}{
		{"native", WithMySQLConditionalBooleanContracts(ctx, false), legacyCaseBooleanCheck},
		{"v4.2 replay", WithV42TableDumpBinding(ctx), func(input []types.Type) checkResult {
			return caseCheck(nil, input)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := GetCaseFunctionByArguments(tc.ctx, inputs, args)
			expected := tc.legacy(inputs)
			switch expected.status {
			case succeedWithCast:
				require.NoError(t, err)
				actual, ok := resolved.ShouldDoImplicitTypeCast()
				require.True(t, ok)
				require.Equal(t, expected.finalType, actual)
			case succeedMatched:
				require.NoError(t, err)
				_, ok := resolved.ShouldDoImplicitTypeCast()
				require.False(t, ok)
			default:
				require.Error(t, err)
			}
		})
	}
}
