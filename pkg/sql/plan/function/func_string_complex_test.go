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

// Test_BuiltInConcat tests the CONCAT function with multiple parameters
// This is a complex function that calls many other string handling functions
func Test_BuiltInConcat(t *testing.T) {
	runFunctionCases(t, builtInConcat, []functionCase{
		newFunctionCase("select concat(str1, str2)",
			wantColumn(types.T_varchar, []string{"HelloWorld", "GoodMorning", "Test", "ABC123"}),
			varcharCol("Hello", "Good", "", "ABC"),
			varcharCol("World", "Morning", "Test", "123")),
		newFunctionCase("select concat(str1, str2, str3)",
			wantColumn(types.T_varchar, []string{"ABC", "Hello World", "XY"}),
			varcharCol("A", "Hello", ""),
			varcharCol("B", " ", "X"),
			varcharCol("C", "World", "Y")),
		newFunctionCase("select concat(str1, str2) with NULL",
			wantColumn(types.T_varchar, []string{"HelloWorld", "", ""}, 1, 2),
			inputColumn(types.T_varchar, []string{"Hello", "Good", ""}, 2),
			inputColumn(types.T_varchar, []string{"World", "", "Test"}, 1)),
		newFunctionCase("select concat(str1, str2, str3, str4)",
			wantColumn(types.T_varchar, []string{"ABCD", "MatrixOne Database"}),
			varcharCol("A", "Matrix"),
			varcharCol("B", "One"),
			varcharCol("C", " "),
			varcharCol("D", "Database")),
		newFunctionCase("select concat with empty strings",
			wantColumn(types.T_varchar, []string{"", "Hello", "World"}),
			varcharCol("", "Hello", ""),
			varcharCol("", "", "World")),
	})
}

// Test_ConcatWs tests CONCAT_WS function (concat with separator)
// This is a complex function with conditional logic for NULL handling
func Test_ConcatWs(t *testing.T) {
	runFunctionCases(t, ConcatWs, []functionCase{
		newFunctionCase("select concat_ws(sep, str1, str2)",
			wantColumn(types.T_varchar, []string{"A,B", "Hello-World", "X | Y"}),
			varcharCol(",", "-", " | "),
			varcharCol("A", "Hello", "X"),
			varcharCol("B", "World", "Y")),
		newFunctionCase("select concat_ws(sep, str1, str2, str3)",
			wantColumn(types.T_varchar, []string{"A,B,C", "a-b-c"}),
			varcharCol(",", "-"),
			varcharCol("A", "a"),
			varcharCol("B", "b"),
			varcharCol("C", "c")),
		newFunctionCase("select concat_ws(NULL, str1, str2)",
			wantColumn(types.T_varchar, []string{"", ""}, 0, 1),
			inputColumn(types.T_varchar, []string{"", ""}, 0, 1),
			varcharCol("A", "Hello"),
			varcharCol("B", "World")),
		newFunctionCase("select concat_ws(sep, str1, NULL, str2)",
			NewFunctionTestResult(types.T_varchar.ToType(), false,
				// NULL values are skipped, only non-NULL are concatenated
				[]string{"A,C", "a-c"}, []bool{false, false}),
			varcharCol(",", "-"),
			varcharCol("A", "a"),
			inputColumn(types.T_varchar, []string{"", ""}, 0, 1),
			varcharCol("C", "c")),
		newFunctionCase("select concat_ws(sep, NULL, NULL)",
			wantColumn(types.T_varchar, []string{""}),
			varcharCol(","),
			inputColumn(types.T_varchar, []string{""}, 0),
			inputColumn(types.T_varchar, []string{""}, 0)),
	})
}

// Test_SubStringWith3Args tests SUBSTRING function with start and length
// This is a complex function with different logic for positive/negative start positions
func Test_SubStringWith3Args(t *testing.T) {
	runFunctionCases(t, SubStringWith3Args, []functionCase{
		newFunctionCase("select substring(str, start, length) with positive start",
			wantColumn(types.T_varchar, []string{"Hello", "Matrix", "base"}),
			varcharCol("HelloWorld", "MatrixOne", "Database"),
			int64Col(1, 1, 5),
			int64Col(5, 6, 4)),
		newFunctionCase("select substring(str, start, length) with negative start",
			wantColumn(types.T_varchar, []string{"World", "One", "base"}),
			varcharCol("HelloWorld", "MatrixOne", "Database"),
			int64Col(-5, -3, -4),
			int64Col(5, 3, 4)),
		newFunctionCase("select substring(str, 0, length)",
			wantColumn(types.T_varchar, []string{""}),
			varcharCol("HelloWorld"),
			int64Col(0),
			int64Col(5)),
		newFunctionCase("select substring(str, start, length) with NULL",
			wantColumn(types.T_varchar, []string{"Hel", "", ""}, 1, 2),
			inputColumn(types.T_varchar, []string{"Hello", "", "World"}, 1),
			inputColumn(types.T_int64, []int64{1, 1, 0}, 2),
			int64Col(3, 5, 3)),
		newFunctionCase("select substring(str, start, 0)",
			wantColumn(types.T_varchar, []string{""}),
			varcharCol("HelloWorld"),
			int64Col(1),
			int64Col(0)),
		newFunctionCase("select substring(str, start, very_large_length)",
			wantColumn(types.T_varchar, []string{"ello", "World"}),
			varcharCol("Hello", "World"),
			int64Col(2, 1),
			int64Col(1000, 1000)),
	})
}

// Test_BuiltInDateDiff tests DATEDIFF function
// This tests date arithmetic which calls many date handling functions
func Test_BuiltInDateDiff(t *testing.T) {
	runFunctionCases(t, builtInDateDiff, []functionCase{
		newFunctionCase("select datediff(date1, date2)",
			wantColumn(types.T_int64, []int64{10, 10, 0, 100}),
			inputColumn(types.T_date, []types.Date{100, 200, 365, 1000}),
			inputColumn(types.T_date, []types.Date{90, 190, 365, 900})),
		newFunctionCase("select datediff(date1, date2) with NULL",
			wantColumn(types.T_int64, []int64{10, 0, 0}, 1, 2),
			inputColumn(types.T_date, []types.Date{100, 0, 0}, 1),
			inputColumn(types.T_date, []types.Date{90, 200, 0}, 2)),
		newFunctionCase("select datediff where date1 < date2",
			wantColumn(types.T_int64, []int64{-100, -50}),
			inputColumn(types.T_date, []types.Date{100, 50}),
			inputColumn(types.T_date, []types.Date{200, 100})),
	})
}

// Test_BuiltInChar tests CHAR function
func Test_BuiltInChar(t *testing.T) {
	code := func(value int64) FunctionTestInput {
		return int64Col(value)
	}
	text := func(value string) FunctionTestInput {
		return varcharCol(value)
	}
	nullInt := inputColumn(types.T_int64, []int64{0}, 0)
	nullText := inputColumn(types.T_varchar, []string{""}, 0)
	char := func(name, want string, args ...FunctionTestInput) functionCase {
		return functionCase{
			info: name, inputs: args,
			expect: wantColumn(types.T_varchar, []string{want}),
		}
	}
	runFunctionCases(t, builtInChar, []functionCase{
		char("ASCII", "ABC", code(65), code(66), code(67)),
		char("single code", "A", code(65)),
		char("five codes", "Hello", code(72), code(101), code(108), code(108), code(111)),
		char("skip NULL", "AB", code(65), code(66), nullInt),
		char("all NULL", "", nullInt, nullInt),
		char("numeric prefixes", "MA\x00", text("77.3"), text("65"), text("abc")),
		char("trailing letters", "A", text("65xyz")),
		char("above exact float range", "\x01", text("9007199254740993")),
		char("trailing letters after 77", "M", text("77abc")),
		char("digits", "012", code(48), code(49), code(50)),
		char("UTF-8", "中", code(228), code(184), code(173)),
		char("NULL string", "A", text("65"), nullText),
		char("empty string", "\x00", text("")),
		char("two bytes", "\x01\x00", code(256)),
		char("three bytes", "\x01\x00\x00", code(65536)),
		char("negative code", "\xff\xff\xff\xff", code(-1)),
		char("negative string", "\xff\xff\xff\xbf", text("-65")),
		char("two bytes from string", "\x01\x00", text("256")),
		char("single NULL", "", nullInt),
	})
}

// Test_EncodeCharBytes tests the helper used by CHAR to convert integer
// values to MySQL's big-endian multi-byte encoding
func Test_EncodeCharBytes(t *testing.T) {
	cases := []struct {
		input int64
		want  []byte
	}{
		{0, []byte{0x00}},
		{255, []byte{0xFF}},
		{256, []byte{0x01, 0x00}},
		{65536, []byte{0x01, 0x00, 0x00}},
		{-1, []byte{0xFF, 0xFF, 0xFF, 0xFF}},
		{-65, []byte{0xFF, 0xFF, 0xFF, 0xBF}},
		{math.MaxInt64, []byte{0xFF, 0xFF, 0xFF, 0xFF}},
		{math.MinInt64, []byte{0x00}},
	}
	for _, c := range cases {
		got := encodeCharBytes(c.input)
		require.Equal(t, c.want, got, "encodeCharBytes(%d)", c.input)
	}
}

// Test_ParseLeadingInteger tests the helper used by CHAR to parse
// the leading integer prefix of string arguments
func Test_ParseLeadingInteger(t *testing.T) {
	cases := []struct {
		input  string
		want   int64
		wantOk bool
	}{
		{"", 0, false},
		{"abc", 0, false},
		{"+", 0, false},
		{"-", 0, false},
		{"65", 65, true},
		{"+65", 65, true},
		{"-65", -65, true},
		{"65xyz", 65, true},
		{"77.3", 77, true},
		{"9007199254740993", 9007199254740993, true},
		// overflow clamps to the int64 boundary
		{"99999999999999999999", math.MaxInt64, true},
		{"-99999999999999999999", math.MinInt64, true},
	}
	for _, c := range cases {
		got, ok := parseLeadingInteger(c.input)
		require.Equal(t, c.want, got, "parseLeadingInteger(%q)", c.input)
		require.Equal(t, c.wantOk, ok, "parseLeadingInteger(%q) ok", c.input)
	}
}

// Test_BuiltInCharCheck tests CHAR's type-check and cast planning
func Test_BuiltInCharCheck(t *testing.T) {
	// no arguments: failure
	{
		got := builtInCharCheck(nil, nil)
		require.Equal(t, failedFunctionParametersWrong, got.status)
	}

	// all integer arguments: success without cast
	{
		got := builtInCharCheck(nil, []types.Type{
			types.T_int64.ToType(), types.T_int32.ToType(),
		})
		require.Equal(t, succeedMatched, got.status)
	}

	// varchar arguments: success without cast
	{
		got := builtInCharCheck(nil, []types.Type{types.T_varchar.ToType()})
		require.Equal(t, succeedMatched, got.status)
	}

	// other string types (char/text/blob): cast to varchar
	{
		got := builtInCharCheck(nil, []types.Type{
			types.T_char.ToType(), types.T_text.ToType(), types.T_blob.ToType(),
		})
		require.Equal(t, succeedWithCast, got.status)
		for _, ft := range got.finalType {
			require.Equal(t, types.T_varchar, ft.Oid)
		}
	}

	// numeric types (float/decimal): cast to int64
	{
		got := builtInCharCheck(nil, []types.Type{
			types.T_float64.ToType(), types.T_decimal128.ToType(),
		})
		require.Equal(t, succeedWithCast, got.status)
		for _, ft := range got.finalType {
			require.Equal(t, types.T_int64, ft.Oid)
		}
	}
}

// Test_BuiltInCharIsBin tests CHAR with hex/bit literals (e.g. 0x41,
// b'01000001'). They are bound as varchar constants carrying raw bytes with
// IsBin set, and must be interpreted as big-endian integers, not parsed as
// decimal text (MySQL: CHAR(0x41) = 'A', CHAR(0x0100) = 0x0100).
func Test_BuiltInCharIsBin(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	cases := []struct {
		info  string
		input []byte
		want  string
	}{
		{"char(0x41)", []byte{0x41}, "A"},
		{"char(0x0100)", []byte{0x01, 0x00}, "\x01\x00"},
		{"char(b'01000001')", []byte{0x41}, "A"},
		// 8 bytes: uint64 truncated to uint32 (MySQL: 0x4141414141414141 -> 41414141)
		{"char(0x4141414141414141)", []byte{0x41, 0x41, 0x41, 0x41, 0x41, 0x41, 0x41, 0x41}, "AAAA"},
		// 8 bytes all 0xFF: uint64 max -> uint32 0xFFFFFFFF
		{"char(0xFFFFFFFFFFFFFFFF)", []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, "\xff\xff\xff\xff"},
		// >8 bytes: MySQL truncates incorrect BINARY value -> 0 -> 0x00
		{"char(0x414141414141414141)", []byte{0x41, 0x41, 0x41, 0x41, 0x41, 0x41, 0x41, 0x41, 0x41}, "\x00"},
		// empty binary: value 0 -> 0x00 (MySQL: HEX(CHAR(x'')) = 00)
		{"char(x'')", []byte{}, "\x00"},
	}

	for _, c := range cases {
		input := testutil.MakeVarlenaVector([][]byte{c.input}, nil, types.T_varchar.ToType(), mp)
		input.SetIsBin(true)

		result := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), mp)
		require.NoError(t, result.PreExtendAndReset(1))

		err := builtInChar([]*vector.Vector{input}, result, proc, 1, nil)
		require.NoError(t, err, c.info)
		got := vector.InefficientMustStrCol(result.GetResultVector())
		require.Equal(t, []string{c.want}, got, c.info)

		result.Free()
		input.Free(mp)
	}
}

// Test_BuiltInCharNotBin verifies that plain varchar (IsBin unset, i.e. real
// string data such as column values) still goes through leading-integer
// parsing even if the content happens to look like raw bytes.
func Test_BuiltInCharNotBin(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	// "A" without IsBin: parseLeadingInteger fails -> 0 -> 0x00
	input := testutil.MakeVarlenaVector([][]byte{[]byte("A")}, nil, types.T_varchar.ToType(), mp)
	defer input.Free(mp)

	result := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))

	require.NoError(t, builtInChar([]*vector.Vector{input}, result, proc, 1, nil))
	got := vector.InefficientMustStrCol(result.GetResultVector())
	require.Equal(t, []string{"\x00"}, got)
}

// Test_BuiltInCharIntTypes exercises every integer-type getter in builtInChar
// (int8/int16/int32/uint8/uint16/uint32), which arrive as-is without cast.
func Test_BuiltInCharIntTypes(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	requireFunction(t, proc, builtInChar, wantColumn(types.T_varchar, []string{"ABCDEF"}),
		inputColumn(types.T_int8, []int8{65}),
		inputColumn(types.T_int16, []int16{66}),
		inputColumn(types.T_int32, []int32{67}),
		inputColumn(types.T_uint8, []uint8{68}),
		inputColumn(types.T_uint16, []uint16{69}),
		inputColumn(types.T_uint32, []uint32{70}))
}
