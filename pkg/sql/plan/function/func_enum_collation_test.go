// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestEnumParameterNumberBounds(t *testing.T) {
	for _, tc := range []struct {
		input   string
		ordinal uint64
		want    int64
	}{
		{"-0.000", 0, 0},
		{".5", 0, -1},
		{"65535.000", 65535, 0},
		{"65535.001", 65535, -1},
		{"1e999999999", 65535, -1},
		{strings.Repeat("9", 1<<20), 65535, -1},
	} {
		got, err := parseMemberParamNumber(tc.input, vector.PrepareParamDecimal, false)
		require.NoError(t, err)
		require.Equal(t, tc.want, got.compare(tc.ordinal))
	}
	for _, invalid := range []string{"", "-", ".", "1/2", "1e+", "1_0", "1.2.3"} {
		_, err := parseMemberParamNumber(invalid, vector.PrepareParamDecimal, false)
		require.Error(t, err, invalid)
	}
}

func TestSetParameterNumberBounds(t *testing.T) {
	for _, tc := range []struct {
		input string
		kind  vector.PrepareParamKind
		mask  uint64
		want  int64
	}{
		{"-0", vector.PrepareParamInteger, 0, 0},
		{"-1", vector.PrepareParamInteger, 0, 1},
		{"9007199254740993", vector.PrepareParamInteger, 1 << 53, -1},
		{"9223372036854775808", vector.PrepareParamInteger, 1 << 63, 0},
		{"18446744073709551615", vector.PrepareParamInteger, math.MaxUint64, 0},
		{"18446744073709551616", vector.PrepareParamInteger, math.MaxUint64, -1},
		{"9007199254740993.0", vector.PrepareParamDecimal, 1<<53 + 1, 0},
		{"9007199254740992.001", vector.PrepareParamDecimal, 1 << 53, -1},
		{"18446744073709551615.0", vector.PrepareParamDecimal, math.MaxUint64, 0},
		{"18446744073709551615.1", vector.PrepareParamDecimal, math.MaxUint64, -1},
		{"1e-999999999", vector.PrepareParamDecimal, 0, -1},
		{"1e999999999", vector.PrepareParamDecimal, math.MaxUint64, -1},
		{"5e1", vector.PrepareParamDecimal, 50, 0},
		{"9007199254740992", vector.PrepareParamFloat, 1<<53 + 1, 0},
	} {
		got, err := parseMemberParamNumber(tc.input, tc.kind, true)
		require.NoError(t, err)
		require.Equal(t, tc.want, got.compare(tc.mask), tc.input)
	}
	for _, invalid := range []string{"", "+", "1.0", "184467440737095516160x"} {
		_, err := parseMemberParamNumber(invalid, vector.PrepareParamInteger, true)
		require.Error(t, err, invalid)
	}
}

func TestEnumParameterComparison(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	text := types.T_varchar.ToType()
	for _, tc := range []struct {
		name     string
		value    string
		kind     vector.PrepareParamKind
		binary   bool
		null     bool
		safe     bool
		want     []int64
		wantNull []bool
	}{
		{"integer", "1", vector.PrepareParamInteger, false, false, false, []int64{-1, 0, 1, 0}, []bool{false, false, false, true}},
		{"decimal rounding", "1.00000000000000000001", vector.PrepareParamDecimal, false, false, false, []int64{-1, 0, 1, 0}, []bool{false, false, false, true}},
		{"negative", "-0.5", vector.PrepareParamDecimal, false, false, false, []int64{1, 1, 1, 0}, []bool{false, false, false, true}},
		{"large", "18446744073709551615", vector.PrepareParamInteger, false, false, false, []int64{-1, -1, -1, 0}, []bool{false, false, false, true}},
		{"case insensitive text", "RED ", vector.PrepareParamNone, false, false, false, []int64{-1, 0, 1, 0}, []bool{false, false, false, true}},
		{"binary bytes in a text marker", "red", vector.PrepareParamNone, true, false, false, []int64{-1, 0, 1, 0}, []bool{false, false, false, true}},
		{"binary variable", "red", vector.PrepareParamBinaryString, false, false, false, []int64{-1, -1, 1, 0}, []bool{false, false, false, true}},
		{"null", "", vector.PrepareParamNone, false, true, false, []int64{0, 0, 0, 0}, []bool{true, true, true, true}},
		{"null safe", "", vector.PrepareParamNone, false, true, true, []int64{1, 1, 1, 0}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{0, 1, 2, 0}, []bool{false, false, false, true}),
				NewFunctionTestConstInput(text, []string{tc.value, tc.value, tc.value, tc.value}, []bool{tc.null, tc.null, tc.null, tc.null}),
				NewFunctionTestConstInput(text, []string{"Red,two"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationGeneralCI)}, nil),
				NewFunctionTestConstInput(types.T_bool.ToType(), []bool{tc.safe}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{-1}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, nil),
			}, NewFunctionTestResult(types.T_int64.ToType(), false, tc.want, tc.wantNull), memberParamCompare[types.Enum])
			check.parameters[1].SetPrepareParamKind(tc.kind)
			check.parameters[1].SetIsBin(tc.binary)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestEnumCollationOperators(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	text := types.T_varchar.ToType()

	compare := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, []string{"é", "a", "a\t", ""}, []bool{false, false, false, true}),
		NewFunctionTestInput(text, []string{"E ", "a\t", "a", "a"}, nil),
	}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1, -1, 0}, []bool{false, false, false, true}), enumGeneralCICompare)
	ok, info := compare.Run()
	require.True(t, ok, info)

	ci := text
	ci.Charset = uint8(types.EnumCollationGeneralCI)
	like := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(ci, []string{"É", "a_b", "axb", ""}, []bool{false, false, false, true}),
		NewFunctionTestInput(text, []string{"e", "AX_b", "AX_b", "%"}, nil),
		NewFunctionTestConstInput(text, []string{"X", "X", "X", "X"}, nil),
	}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, false, false}, []bool{false, false, false, true}), newOpBuiltInRegexp().likeFn)
	ok, info = like.Run()
	require.True(t, ok, info)

	unequal := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1, 1, 0, 0}, []bool{false, false, false, true}),
		NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1, 2, 1, 0}, nil),
	}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, true, true, false}, []bool{false, false, false, true}), notEqualFn)
	ok, info = unequal.Run()
	require.True(t, ok, info)
}

func TestEnumLikeBinaryPattern(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	ci := types.T_varchar.ToType()
	ci.Charset = uint8(types.EnumCollationGeneralCI)
	text := types.T_varchar.ToType()
	for _, tc := range []struct {
		name            string
		charset         uint8
		parameterBinary bool
	}{
		{"binary expression", types.CharsetBinary, false},
		{"binary prepared parameter", uint8(types.EnumCollationGeneralCI), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := ci
			typ.Charset = tc.charset
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(typ, []string{"é", "é", "Red", "Red", "", "x"}, []bool{false, false, false, false, true, false}),
				NewFunctionTestInput(text, []string{"_", "__", "r%", "R%", "%", "_"}, nil),
			}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, true, false, true, false, true}, []bool{false, false, false, false, true, false}), newOpBuiltInRegexp().likeFn)
			check.parameters[1].SetIsBin(tc.parameterBinary)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestEnumLikeCollationConstantPatterns(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	ci := types.T_varchar.ToType()
	ci.Charset = uint8(types.EnumCollationGeneralCI)
	text := types.T_varchar.ToType()
	values := []string{"Red", "red", "Éclair", "", "Red"}
	for _, tc := range []struct {
		pattern string
		want    []bool
	}{
		{"r%", []bool{true, true, false, false, false}},
		{"e%", []bool{false, false, true, false, false}},
		{"red", []bool{true, true, false, false, false}},
		{"%", []bool{true, true, true, true, false}},
		{"é%", []bool{false, false, true, false, false}},
		{"r_d", []bool{true, true, false, false, false}},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(ci, values, []bool{false, false, false, false, true}),
				NewFunctionTestConstInput(text, []string{tc.pattern, tc.pattern, tc.pattern, tc.pattern, tc.pattern}, nil),
			}, NewFunctionTestResult(types.T_bool.ToType(), false, tc.want, []bool{false, false, false, false, true}), newOpBuiltInRegexp().likeFn)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestSetParameterComparison(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	for _, tc := range []struct {
		name  string
		value string
		kind  vector.PrepareParamKind
		want  []int64
	}{
		{"bitmap", "5", vector.PrepareParamInteger, []int64{-1, 0, 1, 0}},
		{"digit label", "5", vector.PrepareParamNone, []int64{-1, 1, 0, 0}},
		{"display collation", "GIFT,cold ", vector.PrepareParamNone, []int64{-1, 0, -1, 0}},
		{"binary text", "GIFT,cold ", vector.PrepareParamBinaryString, []int64{-1, 1, -1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_uint64.ToType(), []uint64{0, 5, 8, 0}, []bool{false, false, false, true}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.value}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"gift,express,cold,5"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationUTF8Bin)}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationGeneralCI)}, nil),
				NewFunctionTestConstInput(types.T_bool.ToType(), []bool{false}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{-1}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, nil),
			}, NewFunctionTestResult(types.T_int64.ToType(), false, tc.want, []bool{false, false, false, true}), memberParamCompare[uint64])
			check.parameters[1].SetPrepareParamKind(tc.kind)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}
