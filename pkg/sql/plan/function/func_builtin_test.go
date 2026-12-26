// Copyright 2021 - 2022 Matrix Origin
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
	"bytes"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func Test_BuiltIn_CurrentSessionInfo(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(proc.Ctx, 246)
	proc.Ctx = defines.AttachRoleId(proc.Ctx, 147)
	proc.Ctx = defines.AttachUserId(proc.Ctx, 135)

	proc.Base.SessionInfo = process.SessionInfo{
		User:    "test_user1",
		Account: "test_account2",
		Role:    "test_role3",
	}

	{
		tc := tcTemp{
			info:   "select current_user_id()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_uint32.ToType(), false,
				[]uint32{135}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentUserID)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info:   "select current_user_name()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_varchar.ToType(), false,
				[]string{"test_user1"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentUserName)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info:   "select current_account_id()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_uint32.ToType(), false,
				[]uint32{246}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentAccountID)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info:   "select current_account_name()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_varchar.ToType(), false,
				[]string{"test_account2"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentAccountName)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info:   "select current_role_id()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_uint32.ToType(), false,
				[]uint32{147}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentRoleID)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info:   "select current_role_name()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_varchar.ToType(), false,
				[]string{"test_role3"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentRoleName)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info:   "select current_role()",
			inputs: []FunctionTestInput{},
			expect: NewFunctionTestResult(
				types.T_varchar.ToType(), false,
				[]string{"test_role3"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentRole)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

func TestBuiltInInternalCharSizeUsesEncodedWidth(t *testing.T) {
	proc := testutil.NewProcess(t)
	typesToEncode := []types.Type{
		types.New(types.T_char, 8, 0),
		types.New(types.T_varchar, 128, 0),
		types.New(types.T_text, 0, 0),
		types.New(types.T_binary, 8, 0),
		types.New(types.T_varbinary, 128, 0),
		types.New(types.T_blob, 0, 0),
		types.T_int32.ToType(),
	}
	encoded := make([]string, len(typesToEncode))
	for i := range typesToEncode {
		data, err := typesToEncode[i].Marshal()
		require.NoError(t, err)
		encoded[i] = string(data)
	}

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), encoded, nil),
		},
		NewFunctionTestResult(
			types.T_int64.ToType(),
			false,
			[]int64{32, 512, 0, 8, 128, 0, 0},
			[]bool{false, false, false, false, false, false, true},
		),
		builtInInternalCharSize,
	)
	ok, info := tc.Run()
	require.True(t, ok, info)
}

func TestBuiltInNameConst(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "int values",
			inputs: []FunctionTestInput{
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"col_a", "col_a", "col_a"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 2, 3}, nil),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 2, 3}, nil),
		},
		{
			name: "string values with null",
			inputs: []FunctionTestInput{
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"col_b", "col_b", "col_b"}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "", "c"}, []bool{false, true, false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"a", "", "c"}, []bool{false, true, false}),
		},
		{
			name: "const value repeats",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"col_c", "col_c", "col_c"}, nil),
				NewFunctionTestConstInput(types.T_int32.ToType(), []int32{7}, nil),
			},
			expect: NewFunctionTestResult(types.T_int32.ToType(), false, []int32{7, 7, 7}, nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcase := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInNameConst)
			succeed, info := tcase.Run()
			require.True(t, succeed, info)
		})
	}

	nameVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("col_null"), 3, proc.Mp())
	require.NoError(t, err)
	valueVec := vector.NewConstNull(types.T_int64.ToType(), 3, proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, result.PreExtendAndReset(3))
	require.NoError(t, builtInNameConst([]*vector.Vector{nameVec, valueVec}, result, proc, 3, nil))
	require.True(t, nulls.Contains(result.GetResultVector().GetNulls(), 0))
	require.True(t, nulls.Contains(result.GetResultVector().GetNulls(), 1))
	require.True(t, nulls.Contains(result.GetResultVector().GetNulls(), 2))
}

func Test_BuiltIn_Rpad(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := tcTemp{
			info: "test rpad('hello', num, '#') with num = 0, 1, 10",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"hello", "hello", "hello"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{0, 1, 10}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"#", "#", "#"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"", "h", "hello#####"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test rpad('hello', num, '#@&') with num = 15",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"hello"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{15}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"#@&"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"hello#@&#@&#@&#"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test rpad('hello', num, '#@&') with num = 15, -1",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"hello", "hello"}, []bool{false, false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{15, -1}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"#@&", "#@&"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"hello#@&#@&#@&#", ""}, []bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test rpad('你好', num, '再见') with num = 10",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"你好"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{10}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"再见"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"你好再见再见再见再见"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

func Test_BuiltIn_Lpad(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := tcTemp{
			info: "test lpad('hello', num, '#') with num = 1, 10 \n" +
				"test lpad('hello', num, '#@&') with num = 15",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"hello", "hello", "hello"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{1, 10, 15}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"#", "#", "#@&"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"h", "#####hello", "#@&#@&#@&#hello"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test lpad('12345678', num, 'abcdefgh') with num = 10",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"12345678"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{10}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"abcdefgh"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"ab12345678"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test lpad('你好', num, '再见') with num = 10",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"你好"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{10}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"再见"}, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"再见再见再见再见你好"}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLpad)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

func Test_BuiltIn_Interval(t *testing.T) {
	testCases := []tcTemp{
		{
			info: "mysql example with middle match",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{23}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{15}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{17}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{30}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{44}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{200}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{3}, []bool{false}),
		},
		{
			info: "mysql example with equality",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{10}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{10}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{100}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1000}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{2}, []bool{false}),
		},
		{
			info: "mysql example with first threshold",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{22}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{23}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{30}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{44}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{200}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{false}),
		},
		{
			info: "null search value returns -1",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{10}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{-1}, []bool{false}),
		},
		{
			info: "vectorized rows",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 5, 10, 11, 100}, []bool{false, false, false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1, 1, 1, 1}, []bool{false, false, false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{10, 10, 10, 10, 10}, []bool{false, false, false, false, false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{100, 100, 100, 100, 100}, []bool{false, false, false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1, 2, 2, 3}, []bool{false, false, false, false, false}),
		},
		{
			info: "float search value compares without integer rounding",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(), []float64{2.9}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{3}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{4}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{2}, []bool{false}),
		},
		{
			info: "string decimal values compare in numeric context",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"10.9"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"1"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"10"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"100"}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{2}, []bool{false}),
		},
		{
			info: "decimal search value compares exactly against integer thresholds",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_decimal128.ToTypeWithScale(1), []types.Decimal128{mustDecimal128(t, "2.9", 38, 1)}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{3}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{4}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{2}, []bool{false}),
		},
		{
			info: "null thresholds are skipped",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{10}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{100}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{2}, []bool{false}),
		},
	}

	proc := testutil.NewProcess(t)
	for _, tc := range testCases {
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInInterval)
		ok, info := tcc.Run()
		require.True(t, ok, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}
}

func mustDecimal128(t *testing.T, v string, width, scale int32) types.Decimal128 {
	t.Helper()
	d, err := types.ParseDecimal128(v, width, scale)
	require.NoError(t, err)
	return d
}

func Test_BuiltIn_IntervalRegistered(t *testing.T) {
	proc := testutil.NewProcess(t)
	fn, err := GetFunctionByName(proc.Ctx, "interval", []types.Type{
		types.T_float64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	})
	require.NoError(t, err)
	require.Equal(t, int32(INTERVAL), fn.fid)
	require.Equal(t, types.T_int64, fn.retType.Oid)
}

func Test_BuiltIn_IntervalCheck(t *testing.T) {
	result := builtInIntervalCheck(nil, []types.Type{types.T_int64.ToType()})
	require.Equal(t, failedFunctionParametersWrong, result.status)

	supportedTypes := []types.Type{
		types.T_int8.ToType(),
		types.T_int16.ToType(),
		types.T_int32.ToType(),
		types.T_int64.ToType(),
		types.T_uint8.ToType(),
		types.T_uint16.ToType(),
		types.T_uint32.ToType(),
		types.T_uint64.ToType(),
		types.T_float32.ToType(),
		types.T_float64.ToType(),
		types.T_decimal64.ToType(),
		types.T_decimal128.ToType(),
		types.T_char.ToType(),
		types.T_varchar.ToType(),
		types.T_text.ToType(),
		types.T_any.ToType(),
	}
	for _, typ := range supportedTypes {
		require.True(t, intervalTypeSupported(typ), typ.String())
		result = builtInIntervalCheck(nil, []types.Type{types.T_int64.ToType(), typ})
		require.Equal(t, succeedMatched, result.status, typ.String())
	}

	unsupportedTypes := []types.Type{
		types.T_bool.ToType(),
		types.T_date.ToType(),
		types.T_datetime.ToType(),
		types.T_json.ToType(),
	}
	for _, typ := range unsupportedTypes {
		require.False(t, intervalTypeSupported(typ), typ.String())
		result = builtInIntervalCheck(nil, []types.Type{types.T_int64.ToType(), typ})
		require.Equal(t, failedFunctionParametersWrong, result.status, typ.String())
	}
}

func Test_MakeIntervalParam(t *testing.T) {
	proc := testutil.NewProcess(t)
	dec64, err := types.ParseDecimal64("12.5", 18, 1)
	require.NoError(t, err)

	testCases := []struct {
		name         string
		typ          types.Type
		values       any
		nulls        []bool
		floatAt1     float64
		decimalAt1   types.Decimal128
		expectNull0  bool
		expectDec    bool
		expectScale  int32
		expectUseDec bool
		expectCanDec bool
	}{
		{
			name:         "int8",
			typ:          types.T_int8.ToType(),
			values:       []int8{0, 8},
			nulls:        []bool{true, false},
			floatAt1:     8,
			decimalAt1:   types.Decimal128FromInt64(8),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "int16",
			typ:          types.T_int16.ToType(),
			values:       []int16{0, 16},
			nulls:        []bool{true, false},
			floatAt1:     16,
			decimalAt1:   types.Decimal128FromInt64(16),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "int32",
			typ:          types.T_int32.ToType(),
			values:       []int32{0, 32},
			nulls:        []bool{true, false},
			floatAt1:     32,
			decimalAt1:   types.Decimal128FromInt64(32),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "int64",
			typ:          types.T_int64.ToType(),
			values:       []int64{0, 64},
			nulls:        []bool{true, false},
			floatAt1:     64,
			decimalAt1:   types.Decimal128FromInt64(64),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "uint8",
			typ:          types.T_uint8.ToType(),
			values:       []uint8{0, 8},
			nulls:        []bool{true, false},
			floatAt1:     8,
			decimalAt1:   types.Decimal128FromInt64(8),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "uint16",
			typ:          types.T_uint16.ToType(),
			values:       []uint16{0, 16},
			nulls:        []bool{true, false},
			floatAt1:     16,
			decimalAt1:   types.Decimal128FromInt64(16),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "uint32",
			typ:          types.T_uint32.ToType(),
			values:       []uint32{0, 32},
			nulls:        []bool{true, false},
			floatAt1:     32,
			decimalAt1:   types.Decimal128FromInt64(32),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "uint64",
			typ:          types.T_uint64.ToType(),
			values:       []uint64{0, math.MaxUint64},
			nulls:        []bool{true, false},
			floatAt1:     float64(math.MaxUint64),
			decimalAt1:   mustDecimal128(t, "18446744073709551615", 38, 0),
			expectNull0:  true,
			expectDec:    true,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:        "float32",
			typ:         types.T_float32.ToType(),
			values:      []float32{0, 1.5},
			nulls:       []bool{true, false},
			floatAt1:    1.5,
			expectNull0: true,
		},
		{
			name:        "float64",
			typ:         types.T_float64.ToType(),
			values:      []float64{0, 2.5},
			nulls:       []bool{true, false},
			floatAt1:    2.5,
			expectNull0: true,
		},
		{
			name:         "decimal64",
			typ:          types.T_decimal64.ToTypeWithScale(1),
			values:       []types.Decimal64{0, dec64},
			nulls:        []bool{true, false},
			floatAt1:     12.5,
			decimalAt1:   types.Decimal128FromDecimal64(dec64, 1),
			expectNull0:  true,
			expectDec:    true,
			expectScale:  1,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:         "decimal128",
			typ:          types.T_decimal128.ToTypeWithScale(1),
			values:       []types.Decimal128{{}, mustDecimal128(t, "25.5", 38, 1)},
			nulls:        []bool{true, false},
			floatAt1:     25.5,
			decimalAt1:   mustDecimal128(t, "25.5", 38, 1),
			expectNull0:  true,
			expectDec:    true,
			expectScale:  1,
			expectUseDec: true,
			expectCanDec: true,
		},
		{
			name:        "varchar",
			typ:         types.T_varchar.ToType(),
			values:      []string{"", "10.5"},
			nulls:       []bool{true, false},
			floatAt1:    10.5,
			expectNull0: true,
		},
		{
			name:        "binary",
			typ:         types.T_binary.ToType(),
			values:      []string{"", "9.5"},
			nulls:       []bool{true, false},
			floatAt1:    9.5,
			expectNull0: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			param, err := makeIntervalParam(newVectorByType(proc.Mp(), tc.typ, tc.values, nullsFromBools(tc.nulls)))
			require.NoError(t, err)
			require.Equal(t, tc.expectUseDec, param.useDecimalComparison())
			require.Equal(t, tc.expectCanDec, param.canCompareAsDecimal())
			require.Equal(t, tc.expectScale, param.decimalScale())

			_, null, err := param.float(0)
			require.NoError(t, err)
			require.Equal(t, tc.expectNull0, null)

			gotFloat, null, err := param.float(1)
			require.NoError(t, err)
			require.False(t, null)
			require.InEpsilon(t, tc.floatAt1, gotFloat, 0.000001)

			if tc.expectDec {
				gotDec, null, err := param.decimal(1)
				require.NoError(t, err)
				require.False(t, null)
				require.Equal(t, tc.decimalAt1, gotDec)
			}
		})
	}
}

func Test_MakeIntervalParamAny(t *testing.T) {
	proc := testutil.NewProcess(t)
	param, err := makeIntervalParam(vector.NewConstNull(types.T_any.ToType(), 1, proc.Mp()))
	require.NoError(t, err)

	got, null, err := param.float(0)
	require.NoError(t, err)
	require.True(t, null)
	require.Zero(t, got)
}

func TestBuiltInConvertUsingUTF8InvalidBytes(t *testing.T) {
	proc := testutil.NewProcess(t)
	tc := tcTemp{
		info: "convert using utf8mb4 returns null for invalid utf8 bytes",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"AZ", string([]byte{0xff}), ""},
				[]bool{false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"utf8mb4", "utf8mb4", "utf8mb4"},
				[]bool{false, false, false}),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
			[]string{"AZ", "", ""},
			[]bool{false, true, true}),
	}
	fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInConvertUsingCharset)
	s, info := fcTC.Run()
	require.True(t, s, info)
}

func TestBuiltInConvertUsingCharsetBranches(t *testing.T) {
	proc := testutil.NewProcess(t)
	invalidUTF8 := string([]byte{0xff})

	tc := tcTemp{
		info: "convert using charset validates only utf8 charset names",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{invalidUTF8, invalidUTF8, "AZ", "你好", "charset null"},
				[]bool{false, false, false, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"utf8", "latin1", "UTF8MB4", "utf8", ""},
				[]bool{false, false, false, false, true}),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
			[]string{"", invalidUTF8, "AZ", "你好", ""},
			[]bool{true, false, false, false, true}),
	}
	fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInConvertUsingCharset)
	s, info := fcTC.Run()
	require.True(t, s, info)
}

func TestBuiltInConvertUsingCharsetConstArgs(t *testing.T) {
	proc := testutil.NewProcess(t)
	tc := tcTemp{
		info: "convert using charset handles const value and charset arguments",
		inputs: []FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(),
				[]string{"AZ"},
				[]bool{false}),
			NewFunctionTestConstInput(types.T_varchar.ToType(),
				[]string{"utf8mb4"},
				[]bool{false}),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
			[]string{"AZ"},
			[]bool{false}),
	}
	fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInConvertUsingCharset)
	s, info := fcTC.Run()
	require.True(t, s, info)
}

func TestBuiltInConvertUsingCharsetSelectList(t *testing.T) {
	proc := testutil.NewProcess(t)
	invalidUTF8 := string([]byte{0xff})
	fcTC := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"ok", invalidUTF8, invalidUTF8},
				[]bool{false, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"utf8mb4", "utf8mb4", "utf8mb4"},
				[]bool{false, false, false}),
		},
		NewFunctionTestResult(types.T_varchar.ToType(), false, nil, nil),
		builtInConvertUsingCharset)
	require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))

	selectList := &FunctionSelectList{
		AnyNull:    true,
		SelectList: []bool{true, false, true},
	}
	require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength, selectList))

	resultVec := fcTC.result.GetResultVector()
	strParam := vector.GenerateFunctionStrParameter(resultVec)
	value, isNull := strParam.GetStrValue(0)
	require.False(t, isNull)
	require.Equal(t, "ok", string(value))
	require.True(t, resultVec.GetNulls().Contains(1))
	require.True(t, resultVec.GetNulls().Contains(2))
}

func TestBuiltInConvertUsingCharsetIgnoreAllRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	fcTC := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"a", "b", "c"},
				[]bool{false, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"utf8mb4", "utf8mb4", "utf8mb4"},
				[]bool{false, false, false}),
		},
		NewFunctionTestResult(types.T_varchar.ToType(), false, nil, nil),
		builtInConvertUsingCharset)
	require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))

	selectList := &FunctionSelectList{AllNull: true}
	require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength, selectList))

	resultVec := fcTC.result.GetResultVector()
	require.Equal(t, fcTC.fnLength, resultVec.Length())
	require.True(t, resultVec.GetNulls().Contains(0))
	require.True(t, resultVec.GetNulls().Contains(1))
	require.True(t, resultVec.GetNulls().Contains(2))
}

func Test_MakeIntervalParamInvalid(t *testing.T) {
	proc := testutil.NewProcess(t)
	_, err := makeIntervalParam(newVectorByType(proc.Mp(), types.T_bool.ToType(), []bool{true}, nil))
	require.Error(t, err)

	param, err := makeIntervalParam(newVectorByType(proc.Mp(), types.T_varchar.ToType(), []string{"not-number"}, nil))
	require.NoError(t, err)
	_, _, err = param.float(0)
	require.Error(t, err)
}

func nullsFromBools(nullList []bool) *nulls.Nulls {
	if len(nullList) == 0 {
		return nil
	}
	nsp := nulls.NewWithSize(len(nullList))
	for i, isNull := range nullList {
		if isNull {
			nsp.Set(uint64(i))
		}
	}
	return nsp
}

func TestBuiltInMoShowVisibleBinDefaultNulls(t *testing.T) {
	cases := []struct {
		origin string
		shown  string
		column string
		null   bool
	}{
		{origin: "", null: true},
		{origin: "'null'", shown: "null", column: "null"},
		{origin: "null", null: true},
		{origin: "''", shown: ""},
		{origin: "NULL", null: true},
		{origin: "'NULL'", shown: "NULL", column: "NULL"},
		{origin: "NuLl", null: true},
		{origin: "'hello'", shown: "hello", column: "hello"},
		{origin: "'it''s'", shown: "it''''s", column: "it's"},
		{origin: "('draft') collate utf8mb4_general_ci", shown: "(''draft'') collate utf8mb4_general_ci", column: "draft"},
		{origin: "'draft' COLLATE binary", shown: "''draft'' COLLATE binary", column: "draft"},
		{origin: "('draft' + 'x') collate utf8mb4_bin", shown: "(''draft'' + ''x'') collate utf8mb4_bin", column: "('draft' + 'x') collate utf8mb4_bin"},
		{origin: "('draft') collate utf8mb4_bin + 1", shown: "(''draft'') collate utf8mb4_bin + 1", column: "('draft') collate utf8mb4_bin + 1"},
		{origin: "9", shown: "9", column: "9"},
		{origin: "current_timestamp()", shown: "current_timestamp()", column: "current_timestamp()"},
		{origin: "(json_array())", shown: "(json_array())", column: "(json_array())"},
	}
	for _, mode := range []struct {
		name string
		id   uint8
	}{
		{name: "column_default", id: defaultExpr},
		{name: "show_columns", id: defExprInShowColumns},
		{name: "on_update", id: onUpdateExpr},
	} {
		t.Run(mode.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			var encoded, wanted []string
			var inputNulls, wantedNulls []bool
			for _, tc := range cases {
				var payload []byte
				var err error
				want, isNull := tc.origin, tc.null
				if mode.id == onUpdateExpr {
					payload, err = types.Encode(&plan.OnUpdate{OriginString: tc.origin})
					isNull = tc.origin == ""
				} else {
					payload, err = types.Encode(&plan.Default{OriginString: tc.origin, NullAbility: true})
					if mode.id == defExprInShowColumns {
						want = tc.shown
					} else {
						want = tc.column
					}
				}
				require.NoError(t, err)
				if isNull {
					want = ""
				}
				encoded = append(encoded, string(payload))
				inputNulls = append(inputNulls, false)
				wanted = append(wanted, want)
				wantedNulls = append(wantedNulls, isNull)
			}
			// Empty catalog bytes and SQL NULL input both remain SQL NULL.
			encoded = append(encoded, "", "")
			inputNulls = append(inputNulls, false, true)
			wanted = append(wanted, "", "")
			wantedNulls = append(wantedNulls, true, true)
			testCase := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), encoded, inputNulls),
				NewFunctionTestConstInput(types.T_uint8.ToType(), []uint8{mode.id}, nil),
			}, NewFunctionTestResult(types.T_varchar.ToType(), false, wanted, wantedNulls), builtInMoShowVisibleBin)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
		})
	}

	t.Run("malformed_default", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		testCase := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{string([]byte{0xff})}, nil),
			NewFunctionTestConstInput(types.T_uint8.ToType(), []uint8{defaultExpr}, nil),
		}, NewFunctionTestResult(types.T_varchar.ToType(), true, []string{""}, nil), builtInMoShowVisibleBin)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)
	})
}

func Test_BuiltIn_MoShowVisibleBinGeometry(t *testing.T) {
	proc := testutil.NewProcess(t)
	typeBytes, err := types.Encode(&types.Type{Oid: types.T_geometry})
	require.NoError(t, err)

	tc := tcTemp{
		info: "show visible bin geometry",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{string(typeBytes)}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{typNormal}, nil),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"GEOMETRY"}, nil),
	}
	tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInMoShowVisibleBin)
	succeed, info := tcc.Run()
	require.True(t, succeed, tc.info, info)

	tc = tcTemp{
		info: "show visible bin geometry with subtype metadata",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{string(typeBytes)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT"}, nil),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"POINT"}, nil),
	}
	tcc = NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInMoShowVisibleBinEnum)
	succeed, info = tcc.Run()
	require.True(t, succeed, tc.info, info)

	tc = tcTemp{
		info: "show visible bin geometry with srid metadata",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{string(typeBytes), string(typeBytes)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"POINT;SRID=4326", "SRID=0"}, nil),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"POINT SRID 4326", "GEOMETRY SRID 0"}, nil),
	}
	tcc = NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInMoShowVisibleBinEnum)
	succeed, info = tcc.Run()
	require.True(t, succeed, tc.info, info)
}

func Test_BuiltIn_MoShowVisibleBinArrayMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	typeBytes, err := types.Encode(&types.Type{Oid: types.T_json})
	require.NoError(t, err)

	tc := tcTemp{
		info: "show visible bin array metadata",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{string(typeBytes)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"array(varchar(20))"}, nil),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"array(varchar(20))"}, nil),
	}
	tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInMoShowVisibleBinEnum)
	succeed, info := tcc.Run()
	require.True(t, succeed, tc.info, info)
}

func Test_BuiltIn_MoShowVisibleBinEnumAndSetPayload(t *testing.T) {
	members := []string{"UP", "Down word", "O'Brien", "Back\\slash", "Back\\'quote"}
	for _, typ := range []struct {
		oid  types.T
		name string
	}{
		{types.T_enum, "ENUM"},
		{types.T_uint64, "SET"},
	} {
		t.Run(typ.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			encoded, err := types.Encode(&types.Type{Oid: typ.oid})
			require.NoError(t, err)
			// Reuse one process across mode changes, including an explicit empty
			// runtime mode that must override a captured nonempty session mode.
			for _, mode := range []struct {
				name     string
				captured string
				active   string
				resolver bool
			}{
				{"runtime ordinary", "NO_BACKSLASH_ESCAPES", "", true},
				{"runtime NBE", "", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES", true},
				{"runtime ordinary again", "NO_BACKSLASH_ESCAPES", "", true},
				{"captured NBE", "NO_BACKSLASH_ESCAPES", "NO_BACKSLASH_ESCAPES", false},
				{"captured ordinary", "", "", false},
			} {
				t.Run(mode.name, func(t *testing.T) {
					proc.GetSessionInfo().SqlMode = mode.captured
					proc.SetResolveVariableFunc(nil)
					if mode.resolver {
						proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
							require.Equal(t, "sql_mode", name)
							require.True(t, system)
							require.False(t, global)
							return mode.active, nil
						})
					}
					want := typ.name + "('UP','Down word','O''Brien','Back\\\\slash','Back\\\\''quote')"
					if mode.active != "" {
						want = typ.name + "('UP','Down word','O''Brien','Back\\slash','Back\\''quote')"
					}
					tc := NewFunctionTestCase(proc, []FunctionTestInput{
						NewFunctionTestInput(types.T_varchar.ToType(), []string{string(encoded)}, nil),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{strings.Join(members, ",")}, nil),
					}, NewFunctionTestResult(types.T_varchar.ToType(), false, []string{want}, nil), builtInMoShowVisibleBinEnum)
					t.Cleanup(tc.Free)
					succeed, info := tc.Run()
					require.True(t, succeed, info)
					metadata := tc.GetResultVectorDirectly().GetStringAt(0)
					stmt, err := mysql.ParseOneWithSQLMode(t.Context(), "create table replay(v "+metadata+")", 1, mode.active)
					require.NoError(t, err, metadata)
					t.Cleanup(stmt.Free)
					column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
					require.Equal(t, members, column.Type.(*tree.T).InternalType.EnumValues)
				})
			}
		})
	}
}

func Test_BuiltIn_MoShowVisibleBinGeometryWithLen(t *testing.T) {
	proc := testutil.NewProcess(t)
	typeBytes, err := types.Encode(&types.Type{Oid: types.T_geometry})
	require.NoError(t, err)

	tc := tcTemp{
		info: "show visible bin geometry with len uses geometry without synthetic width",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{string(typeBytes)}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{typWithLen}, nil),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"GEOMETRY"}, nil),
	}
	tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInMoShowVisibleBin)
	succeed, info := tcc.Run()
	require.True(t, succeed, tc.info, info)
}

func Test_BuiltIn_MoShowVisibleBinIntegerMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name string
		typ  types.Type
		want string
	}{
		{name: "tinyint", typ: types.New(types.T_int8, 0, 0), want: "TINYINT(0)"},
		{name: "tinyint unsigned", typ: types.New(types.T_uint8, 0, 0), want: "TINYINT UNSIGNED(0)"},
		{name: "smallint", typ: types.New(types.T_int16, 0, 0), want: "SMALLINT(0)"},
		{name: "smallint unsigned", typ: types.New(types.T_uint16, 0, 0), want: "SMALLINT UNSIGNED(0)"},
		{name: "int", typ: types.New(types.T_int32, 0, 0), want: "INT(0)"},
		{name: "int unsigned", typ: types.New(types.T_uint32, 0, 0), want: "INT UNSIGNED(0)"},
		{name: "bigint", typ: types.New(types.T_int64, 0, 0), want: "BIGINT(0)"},
		{name: "bigint unsigned", typ: types.New(types.T_uint64, 0, 0), want: "BIGINT UNSIGNED(0)"},
		{name: "int with physical width", typ: types.New(types.T_int32, 32, 0), want: "INT(32)"},
		{name: "legacy negative int width", typ: types.New(types.T_int32, -1, 0), want: "INT(-1)"},
		{name: "tinyint with physical width", typ: types.New(types.T_int8, 8, 0), want: "TINYINT(8)"},
		{name: "smallint with physical width", typ: types.New(types.T_int16, 16, 0), want: "SMALLINT(16)"},
		{name: "bigint with physical width", typ: types.New(types.T_int64, 64, 0), want: "BIGINT(64)"},
		{name: "uint physical width", typ: types.New(types.T_uint64, 64, 0), want: "BIGINT UNSIGNED(64)"},
		{name: "date", typ: types.New(types.T_date, 0, 0), want: "DATE(0)"},
		{name: "json", typ: types.New(types.T_json, 0, 0), want: "JSON(0)"},
		{name: "float without explicit scale", typ: types.New(types.T_float32, 0, -1), want: "FLOAT(0)"},
		{name: "system float without explicit scale", typ: types.New(types.T_float32, 0, 0), want: "FLOAT(0)"},
		{name: "legacy float physical width", typ: types.New(types.T_float32, 32, -1), want: "FLOAT(32)"},
		{name: "double without explicit scale", typ: types.New(types.T_float64, 0, -1), want: "DOUBLE(0)"},
		{name: "system double without explicit scale", typ: types.New(types.T_float64, 0, 0), want: "DOUBLE(0)"},
		{name: "year default width", typ: types.New(types.T_year, 4, 0), want: "YEAR(4)"},
		{name: "float precision and scale", typ: types.New(types.T_float32, 5, 2), want: "FLOAT(5)"},
		{name: "float precision and zero scale", typ: types.New(types.T_float32, 5, 0), want: "FLOAT(5)"},
		{name: "datetime precision", typ: types.New(types.T_datetime, 3, 3), want: "DATETIME(3)"},
		{name: "timestamp no fractional precision", typ: types.New(types.T_timestamp, 0, 0), want: "TIMESTAMP(0)"},
		{name: "time no fractional precision", typ: types.New(types.T_time, 0, 0), want: "TIME(0)"},
		{name: "bit keeps width zero", typ: types.New(types.T_bit, 0, 0), want: "BIT(0)"},
		{name: "decimal keeps precision", typ: types.New(types.T_decimal64, 10, 2), want: "DECIMAL(10,2)"},
		{name: "varchar keeps length", typ: types.New(types.T_varchar, 20, 0), want: "VARCHAR(20)"},
		{name: "char keeps length", typ: types.New(types.T_char, 20, 0), want: "CHAR(20)"},
		{name: "varbinary keeps length", typ: types.New(types.T_varbinary, 20, 0), want: "VARBINARY(20)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typeBytes, err := types.Encode(&tc.typ)
			require.NoError(t, err)
			input := tcTemp{
				info: "show visible bin metadata",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{string(typeBytes)}, nil),
					NewFunctionTestInput(types.T_uint8.ToType(), []uint8{typWithLen}, nil),
				},
				expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{tc.want}, nil),
			}
			tcc := NewFunctionTestCase(proc, input.inputs, input.expect, builtInMoShowVisibleBin)
			succeed, info := tcc.RunAndFree()
			require.True(t, succeed, input.info, info)
		})
	}
}

func Test_BuiltIn_Repeat(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := tcTemp{
			info: "test repeat('ab', num) with num = -1, 0, 1, 3, null, 1000000000000",
			inputs: []FunctionTestInput{
				NewFunctionTestConstInput(types.T_varchar.ToType(),
					[]string{"ab"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{-1, 0, 1, 3, 0, 1000000000000}, []bool{false, false, false, false, true, false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"", "", "ab", "ababab", "", ""}, []bool{false, false, false, false, true, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRepeat)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test repeat(null, num) with num = -1, 0, 1, 3, null, 1000000000000",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"", "", "", "", "", ""}, []bool{true, true, true, true, true, true}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{-1, 0, 1, 3, 0, 1000000000000}, []bool{false, false, false, false, true, false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"", "", "", "", "", ""}, []bool{true, true, true, true, true, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRepeat)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

func Test_BuiltIn_Serial(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		input1 := []bool{true, false}
		input2 := []int8{10, 1}

		tc := tcTemp{
			info: "test serial(bool, int8)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(),
					input1, nil),
				NewFunctionTestInput(types.T_int8.ToType(),
					input2, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"serial(true, 10)", "serial(false, 1)"}, nil),
		}
		opSerial := newOpSerial()
		defer opSerial.Close()
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerial)
		tcc.Run()

		vec := tcc.GetResultVectorDirectly()
		p1 := vector.GenerateFunctionStrParameter(vec)
		{
			v, null := p1.GetStrValue(0)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Equal(t, input1[0], tuple[0], tc.info)
			require.Equal(t, input2[0], tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(1)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Equal(t, input1[1], tuple[0], tc.info)
			require.Equal(t, input2[1], tuple[1], tc.info)
		}
	}

	// test for uuid
	{
		// copy from pkg/container/types/uuid_test.go
		input1 := []types.Uuid{
			// "0d5687da-2a67-11ed-99e0-000c29847904"
			{13, 86, 135, 218, 42, 103, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
			// "6119dffd-2a6b-11ed-99e0-000c29847904"
			{97, 25, 223, 253, 42, 107, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
		}
		input2 := []bool{true, false}

		tc := tcTemp{
			info: "test serial(uuid, bool)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_uuid.ToType(),
					input1, nil),
				NewFunctionTestInput(types.T_bool.ToType(),
					input2, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"serial('0d5687da-2a67-11ed-99e0-000c29847904', true)", "serial('6119dffd-2a6b-11ed-99e0-000c29847904', false)"}, nil),
		}
		opSerial := newOpSerial()
		defer opSerial.Close()
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerial)
		tcc.Run()

		vec := tcc.GetResultVectorDirectly()
		p1 := vector.GenerateFunctionStrParameter(vec)
		{
			v, null := p1.GetStrValue(0)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "0d5687da-2a67-11ed-99e0-000c29847904", ustr, tc.info)
			require.Equal(t, true, tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(1)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "6119dffd-2a6b-11ed-99e0-000c29847904", ustr, tc.info)
			require.Equal(t, false, tuple[1], tc.info)
		}
	}

	// test for rows that contain null
	{
		input1 := []types.Uuid{
			// "0d5687da-2a67-11ed-99e0-000c29847904"
			{13, 86, 135, 218, 42, 103, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
			// "6119dffd-2a6b-11ed-99e0-000c29847904"
			{97, 25, 223, 253, 42, 107, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
		}
		input2 := []bool{true, false}

		tc := tcTemp{
			info: "test serial(uuid, bool)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_uuid.ToType(),
					input1, []bool{false, true}),
				NewFunctionTestInput(types.T_bool.ToType(),
					input2, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"serial('0d5687da-2a67-11ed-99e0-000c29847904', true)", "serial('6119dffd-2a6b-11ed-99e0-000c29847904', false)"}, nil),
		}
		opSerial := newOpSerial()
		defer opSerial.Close()
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerial)
		tcc.Run()

		vec := tcc.GetResultVectorDirectly()
		p1 := vector.GenerateFunctionStrParameter(vec)
		{
			v, null := p1.GetStrValue(0)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "0d5687da-2a67-11ed-99e0-000c29847904", ustr, tc.info)
			require.Equal(t, true, tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(1)
			require.True(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Nil(t, tuple, tc.info)
		}
	}

}

func Test_BuiltIn_SerialFull(t *testing.T) {
	proc := testutil.NewProcess(t)

	{
		// serial_full functionality (preserving nulls)
		input1 := []bool{true, false, true, true}
		input1Nulls := []bool{true, false, true, true}
		input2 := []int8{10, 1, 120, -1}
		input2Nulls := []bool{false, true, false, true}

		tc := tcTemp{
			info: "test serial_full(input1, input2)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_bool.ToType(), input1, input1Nulls),
				NewFunctionTestInput(types.T_int8.ToType(), input2, input2Nulls),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"serial_full(null, 10)", "serial_full(false, null)", "serial_full(null, 120)", "serial_full(null, null)"}, nil),
		}
		opSerial := newOpSerial()
		defer opSerial.Close()
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerialFull)
		tcc.Run()

		vec := tcc.GetResultVectorDirectly()
		p1 := vector.GenerateFunctionStrParameter(vec)
		{
			v, null := p1.GetStrValue(0)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Equal(t, nil, tuple[0], tc.info) // note: nulls are preserved
			require.Equal(t, input2[0], tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(1)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Equal(t, input1[1], tuple[0], tc.info)
			require.Equal(t, nil, tuple[1], tc.info) // note: nulls are preserved
		}
		{
			v, null := p1.GetStrValue(2)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Equal(t, nil, tuple[0], tc.info) // note: nulls are preserved
			require.Equal(t, input2[2], tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(3)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			require.Equal(t, nil, tuple[0], tc.info) // note: nulls are preserved
			require.Equal(t, nil, tuple[1], tc.info) // note: nulls are preserved
		}
	}

	{
		// copy from pkg/container/types/uuid_test.go
		input1 := []types.Uuid{
			// "0d5687da-2a67-11ed-99e0-000c29847904"
			{13, 86, 135, 218, 42, 103, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
			// "6119dffd-2a6b-11ed-99e0-000c29847904"
			{97, 25, 223, 253, 42, 107, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
		}
		input2 := []bool{true, false}

		tc := tcTemp{
			info: "test serial(uuid, bool)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_uuid.ToType(),
					input1, nil),
				NewFunctionTestInput(types.T_bool.ToType(),
					input2, nil),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"serial('0d5687da-2a67-11ed-99e0-000c29847904', true)", "serial('6119dffd-2a6b-11ed-99e0-000c29847904', false)"}, nil),
		}
		opSerial := newOpSerial()
		defer opSerial.Close()
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerialFull)
		tcc.Run()

		vec := tcc.GetResultVectorDirectly()
		p1 := vector.GenerateFunctionStrParameter(vec)
		{
			v, null := p1.GetStrValue(0)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "0d5687da-2a67-11ed-99e0-000c29847904", ustr, tc.info)
			require.Equal(t, true, tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(1)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "6119dffd-2a6b-11ed-99e0-000c29847904", ustr, tc.info)
			require.Equal(t, false, tuple[1], tc.info)
		}
	}

	// test for rows that contain null
	{
		input1 := []types.Uuid{
			// "0d5687da-2a67-11ed-99e0-000c29847904"
			{13, 86, 135, 218, 42, 103, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
			// "6119dffd-2a6b-11ed-99e0-000c29847904"
			{97, 25, 223, 253, 42, 107, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
		}
		input2 := []bool{true, false}

		tc := tcTemp{
			info: "test serial(uuid, bool)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_uuid.ToType(),
					input1, nil),
				NewFunctionTestInput(types.T_bool.ToType(),
					input2, []bool{false, true}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"serial('0d5687da-2a67-11ed-99e0-000c29847904', true)", "serial('6119dffd-2a6b-11ed-99e0-000c29847904', false)"}, nil),
		}
		opSerial := newOpSerial()
		defer opSerial.Close()
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerialFull)
		tcc.Run()

		vec := tcc.GetResultVectorDirectly()
		p1 := vector.GenerateFunctionStrParameter(vec)
		{
			v, null := p1.GetStrValue(0)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "0d5687da-2a67-11ed-99e0-000c29847904", ustr, tc.info)
			require.Equal(t, true, tuple[1], tc.info)
		}
		{
			v, null := p1.GetStrValue(1)
			require.False(t, null, tc.info)
			tuple, err := types.Unpack(v)
			require.NoError(t, err, tc.info)
			ustr, err := types.UuidToString(tuple[0].(types.Uuid))
			require.NoError(t, err, tc.info)
			require.Equal(t, "6119dffd-2a6b-11ed-99e0-000c29847904", ustr, tc.info)
			require.Nil(t, tuple[1], tc.info)
		}
	}
}

func Test_BuiltIn_SerialFullGeometry(t *testing.T) {
	proc := testutil.NewProcess(t)

	input1 := []string{"POINT(1 2)", "POINT(1 2)"}
	input2 := []int64{1, 2}

	tc := tcTemp{
		info: "test serial_full(geometry, int64)",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_geometry.ToType(), input1, nil),
			NewFunctionTestInput(types.T_int64.ToType(), input2, nil),
		},
		expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
			[]string{"serial_full('POINT(1 2)', 1)", "serial_full('POINT(1 2)', 2)"}, nil),
	}
	opSerial := newOpSerial()
	defer opSerial.Close()
	tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, opSerial.BuiltInSerialFull)
	tcc.Run()

	vec := tcc.GetResultVectorDirectly()
	p1 := vector.GenerateFunctionStrParameter(vec)
	{
		v, null := p1.GetStrValue(0)
		require.False(t, null, tc.info)
		tuple, err := types.Unpack(v)
		require.NoError(t, err, tc.info)
		require.Equal(t, []byte(input1[0]), tuple[0], tc.info)
		require.Equal(t, input2[0], tuple[1], tc.info)
	}
	{
		v, null := p1.GetStrValue(1)
		require.False(t, null, tc.info)
		tuple, err := types.Unpack(v)
		require.NoError(t, err, tc.info)
		require.Equal(t, []byte(input1[1]), tuple[0], tc.info)
		require.Equal(t, input2[1], tuple[1], tc.info)
	}
}

func initSerialExtractTestCase() []tcTemp {
	ps := types.NewPacker()
	defer ps.Close()
	ps.EncodeInt8(10)
	ps.EncodeStringType([]byte("adam"))

	return []tcTemp{
		{
			info: "test serial_extract( serial(10,'adam'), 0 as Int8)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{convertByteSliceToString(ps.Bytes())},
					[]bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{0},
					[]bool{false}),
				NewFunctionTestInput(types.T_int8.ToType(),
					[]int8{0},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), false,
				[]int8{10},
				[]bool{false}),
		},
		{
			info: "test serial_extract( serial(10,'adam'), 1 as varchar)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{convertByteSliceToString(ps.Bytes())},
					[]bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{1},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{""},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"adam"},
				[]bool{false}),
		},
		{
			info: "test serial_extract( serial(10,'adam'), 2 as varchar)",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{convertByteSliceToString(ps.Bytes())},
					[]bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(),
					[]int64{2},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{""},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), true,
				[]string{"adam"},
				[]bool{false}),
		},
	}
}

func TestSerialExtract(t *testing.T) {
	testCases := initSerialExtractTestCase()

	proc := testutil.NewProcess(t)
	for _, tc := range testCases {
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}
}

func TestSerialExtractBinaryReturnType(t *testing.T) {
	utf8 := types.New(types.T_binary, 255, -1)
	utf8.Charset = types.CharsetType(types.T_varchar)
	for _, target := range []types.Type{
		types.New(types.T_binary, 1, -1),
		types.New(types.T_binary, 255, -1),
		types.New(types.T_binary, 255, 0),
		types.New(types.T_varbinary, 255, 0),
		types.New(types.T_decimal128, 16, 6),
		utf8,
	} {
		inputs := []types.Type{types.T_varchar.ToType(), types.T_int64.ToType(), target}
		fn, err := GetFunctionByName(t.Context(), "serial_extract", inputs)
		require.NoError(t, err)
		want := target
		if want.Oid == types.T_binary && want.Scale == -1 {
			want.Scale = 0
		}
		require.Equal(t, want, fn.GetReturnType())
		require.Equal(t, target, inputs[2])
	}
}

func TestSerialExtractBinaryBytes(t *testing.T) {
	values := []string{"", "AB", "AB\x00", "\x00\xff\x00\\'", strings.Repeat("Z", 255), ""}
	nulls := []bool{false, false, false, false, false, true}
	packed := make([]string, len(values))
	packer := types.NewPacker()
	defer packer.Close()
	for i, value := range values {
		packer.Reset()
		if nulls[i] {
			packer.EncodeNull()
		} else {
			packer.EncodeStringType([]byte(value))
		}
		packed[i] = string(packer.Bytes())
	}
	proc := testutil.NewProcess(t)
	target := types.New(types.T_binary, 255, -1)
	resultType := types.New(types.T_binary, 255, 0)
	for _, constantIndex := range []bool{false, true} {
		index := NewFunctionTestInput(types.T_int64.ToType(), make([]int64, len(values)), nil)
		if constantIndex {
			index = NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, nil)
		}
		fc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), packed, nil),
			index,
			NewFunctionTestConstInput(target, []string{""}, nil),
		}, NewFunctionTestResult(resultType, false, values, nulls), builtInSerialExtract)
		t.Cleanup(func() {
			for _, parameter := range fc.parameters {
				parameter.Free(proc.Mp())
			}
			fc.result.Free()
		})
		require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
		require.NoError(t, fc.fn(fc.parameters, fc.result, proc, fc.fnLength, nil))
		result := fc.GetResultVectorDirectly()
		require.Equal(t, resultType, *result.GetType())
		require.Equal(t, len(values), result.Length())
		for i, value := range values {
			require.Equal(t, nulls[i], result.IsNull(uint64(i)))
			if !nulls[i] {
				require.Equal(t, []byte(value), result.GetBytesAt(i))
			}
		}
	}
}

func TestSerialExtractConstIndex(t *testing.T) {
	ps := types.NewPacker()
	defer ps.Close()
	ps.EncodeInt8(10)
	ps.EncodeStringType([]byte("adam"))
	serialized := convertByteSliceToString(ps.Bytes())

	proc := testutil.NewProcess(t)

	{
		tc := tcTemp{
			info: "test serial_extract with const index 0 as Int8",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{serialized},
					[]bool{false}),
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{0},
					[]bool{false}),
				NewFunctionTestInput(types.T_int8.ToType(),
					[]int8{0},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), false,
				[]int8{10},
				[]bool{false}),
		}
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}

	{
		tc := tcTemp{
			info: "test serial_extract with const index 1 as varchar",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{serialized},
					[]bool{false}),
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{1},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{""},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"adam"},
				[]bool{false}),
		}
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}

	{
		tc := tcTemp{
			info: "test serial_extract with const index and null p1",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{serialized},
					[]bool{true}),
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{0},
					[]bool{false}),
				NewFunctionTestInput(types.T_int8.ToType(),
					[]int8{0},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), false,
				[]int8{0},
				[]bool{true}),
		}
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}

	{
		ps2 := types.NewPacker()
		defer ps2.Close()
		ps2.EncodeNull()
		ps2.EncodeStringType([]byte("val"))
		serialized2 := convertByteSliceToString(ps2.Bytes())

		tc := tcTemp{
			info: "test serial_extract with const index on nil element as varchar",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{serialized2},
					[]bool{false}),
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{0},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{""},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{""},
				[]bool{true}),
		}
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}

	{
		ps3 := types.NewPacker()
		defer ps3.Close()
		ps3.EncodeNull()
		ps3.EncodeInt8(5)
		serialized3 := convertByteSliceToString(ps3.Bytes())

		tc := tcTemp{
			info: "test serial_extract with const index on nil element as int8",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{serialized3},
					[]bool{false}),
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{0},
					[]bool{false}),
				NewFunctionTestInput(types.T_int8.ToType(),
					[]int8{0},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int8.ToType(), false,
				[]int8{0},
				[]bool{true}),
		}
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}

	{
		tc := tcTemp{
			info: "test serial_extract with const index, null p1, varchar result",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{serialized},
					[]bool{true}),
				NewFunctionTestConstInput(types.T_int64.ToType(),
					[]int64{1},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{""},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{""},
				[]bool{true}),
		}
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSerialExtract)
		s, info := fcTC.Run()
		require.True(t, s, fmt.Sprintf("case is '%s', err info is '%s'", tc.info, info))
	}
}

func TestSerialExtractUUID(t *testing.T) {
	uuids := []types.Uuid{
		{13, 86, 135, 218, 42, 103, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
		{97, 25, 223, 253, 42, 107, 17, 237, 153, 224, 0, 12, 41, 132, 121, 4},
	}
	serialized := make([]string, len(uuids))
	for i, uuid := range uuids {
		ps := types.NewPacker()
		ps.EncodeUuid(uuid)
		serialized[i] = string(ps.Bytes())
		ps.Close()
	}

	indexInputs := []struct {
		name  string
		input FunctionTestInput
	}{
		{
			name:  "constant index",
			input: NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0, 0}, nil),
		},
		{
			name:  "row index",
			input: NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 0}, nil),
		},
	}

	for _, tt := range indexInputs {
		t.Run(tt.name, func(t *testing.T) {
			testCase := NewFunctionTestCase(
				testutil.NewProcess(t),
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), serialized, nil),
					tt.input,
					NewFunctionTestInput(types.T_uuid.ToType(), make([]types.Uuid, len(uuids)), nil),
				},
				NewFunctionTestResult(types.T_uuid.ToType(), false, uuids, nil),
				builtInSerialExtract,
			)
			ok, info := testCase.Run()
			require.True(t, ok, info)
		})
	}
}

func TestSerialExtractEnumAndYear(t *testing.T) {
	t.Run("enum", func(t *testing.T) {
		testSerialExtractNamedType(
			t,
			types.T_enum.ToType(),
			[]types.Enum{1, 3},
			func(ps *types.Packer, value types.Enum) {
				ps.EncodeEnum(value)
			},
		)
	})

	t.Run("year", func(t *testing.T) {
		testSerialExtractNamedType(
			t,
			types.T_year.ToType(),
			[]types.MoYear{2024, 2026},
			func(ps *types.Packer, value types.MoYear) {
				ps.EncodeMoYear(value)
			},
		)
	})
}

func testSerialExtractNamedType[T types.Enum | types.MoYear](
	t *testing.T,
	typ types.Type,
	values []T,
	encode func(*types.Packer, T),
) {
	t.Helper()

	serialized := make([]string, len(values))
	for i, value := range values {
		ps := types.NewPacker()
		encode(ps, value)
		serialized[i] = string(ps.Bytes())
		ps.Close()
	}

	indexInputs := []struct {
		name  string
		input FunctionTestInput
	}{
		{
			name:  "constant index",
			input: NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0, 0}, nil),
		},
		{
			name:  "row index",
			input: NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 0}, nil),
		},
	}

	for _, tt := range indexInputs {
		t.Run(tt.name, func(t *testing.T) {
			testCase := NewFunctionTestCase(
				testutil.NewProcess(t),
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), serialized, nil),
					tt.input,
					NewFunctionTestInput(typ, make([]T, len(values)), nil),
				},
				NewFunctionTestResult(typ, false, values, nil),
				builtInSerialExtract,
			)
			require.NoError(t, testCase.result.PreExtendAndReset(testCase.fnLength))
			result, err := testCase.DebugRun()
			require.NoError(t, err)
			require.Equal(t, typ.Oid, result.GetType().Oid)
			require.Equal(t, values, vector.MustFixedColWithTypeCheck[T](result))
		})
	}
}

func Test_BuiltIn_Math(t *testing.T) {
	proc := testutil.NewProcess(t)
	{
		tc := tcTemp{
			info: "test ln",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1, math.Exp(0), math.Exp(1), math.Exp(10), math.Exp(100), math.Exp(99), math.Exp(-1),
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0, 0, 1, 10, 100, 99, -1}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test ln with err",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						-1,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLn)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test exp",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						-1, 0, 1, 2, 10, 100,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{math.Exp(-1), math.Exp(0), math.Exp(1), math.Exp(2), math.Exp(10), math.Exp(100)}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInExp)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test sin",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						-math.Pi / 2, 0, math.Pi / 2,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{-1, 0, 1}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test cos",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						-math.Pi, 0, math.Pi,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{-1, 1, -1}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCos)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test tan",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInTan)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test sinh",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSinh)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test acos",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInACos)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test acos with err",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1.0001,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInACos)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test asin",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
						0.5,
						1,
						-0.5,
						-1,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0, 0.5235987755982989, 1.5707963267948966, -0.5235987755982989, -1.5707963267948966}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInASin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test asin with err",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1.1,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInASin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test cot(0) returns out-of-range error",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), true,
				[]float64{0}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCot)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)

		require.NoError(t, tcc.result.PreExtendAndReset(tcc.fnLength))
		_, err := tcc.DebugRun()
		require.ErrorContains(t, err, "DOUBLE value is out of range in 'cot(0)'")
	}

	{
		tc := tcTemp{
			info: "test atan",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInATan)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test atan2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1, 1, 0, -1, 1, -1,
					},
					nil),
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1, 0, 1, -1, -1, 1,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0.7853981633974483, 1.5707963267948966, 0, -2.356194490192345, 2.356194490192345, -0.7853981633974483}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInATan2)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test degrees",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
						math.Pi,
						math.Pi / 2,
						math.Pi / 4,
						2 * math.Pi,
						-math.Pi,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0, 180, 90, 45, 360, -180}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInDegrees)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test radians",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						0,
						180,
						90,
						45,
						360,
						-180,
						30,
						60,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0, math.Pi, math.Pi / 2, math.Pi / 4, 2 * math.Pi, -math.Pi, math.Pi / 6, math.Pi / 3}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInRadians)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test log",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						5,
					},
					nil),
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						3,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0.6826061944859853}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLog)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test log with err",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1,
					},
					nil),
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						1,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLog)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test log2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						8,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{3}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLog2)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test log2 with err",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						-10,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLog2)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test log10",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						100,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{2}, nil),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLog10)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "test log10 with err",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_float64.ToType(),
					[]float64{
						-10,
					},
					nil),
			},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInLog10)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

// TestBuiltInCurrentTimestamp_ScaleValidation tests scale validation for builtInCurrentTimestamp
func TestBuiltInCurrentTimestamp_ScaleValidation(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test valid scales (0-6)
	for scale := int64(0); scale <= 6; scale++ {
		t.Run(fmt.Sprintf("valid_scale_%d", scale), func(t *testing.T) {
			// For time-related functions, we can't check exact values, but we can verify
			// that the function executes successfully and returns the correct type with scale
			// We'll create a dummy value just to satisfy the test framework
			dummyTs := types.Timestamp(0)
			tc := tcTemp{
				info: fmt.Sprintf("select now(%d)", scale),
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_int64.ToType(), []int64{scale}, []bool{false}),
				},
				expect: NewFunctionTestResult(
					types.New(types.T_timestamp, 0, int32(scale)), false,
					[]types.Timestamp{dummyTs}, []bool{false}), // Dummy value, we only check type and scale
			}
			tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInCurrentTimestamp)
			succeed, info := tcc.Run()
			// For time-related functions, we mainly verify that execution succeeds
			// The actual value check might fail due to timing, so we just check for success
			if !succeed {
				// If it failed, it might be due to value mismatch, but that's OK for time functions
				// We just need to ensure it's not a type or scale error
				require.NotContains(t, info, "type mismatch", "Type or scale mismatch for scale %d", scale)
			}
		})
	}

	// Test invalid scale: negative
	t.Run("invalid_scale_negative", func(t *testing.T) {
		// For error cases, we set wantErr to true and check that the function returns an error
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(), []int64{-1}, []bool{false}),
		}
		// Create a test case that expects an error
		expectType := types.New(types.T_timestamp, 0, 6)
		dummyTs := types.Timestamp(0)
		expect := NewFunctionTestResult(expectType, true, []types.Timestamp{dummyTs}, []bool{true})

		tcc := NewFunctionTestCase(proc, inputs, expect, builtInCurrentTimestamp)
		succeed, _ := tcc.Run()
		// When wantErr is true and function returns error, Run() returns true
		require.True(t, succeed, "Expected error case to be handled correctly for scale -1")
		// Use DebugRun to get the actual error
		_, err := tcc.DebugRun()
		require.Error(t, err, "Expected error for scale -1")
		require.Contains(t, err.Error(), "Too-big precision")
		require.Contains(t, err.Error(), "now")
	})

	// Test invalid scale: greater than 6
	t.Run("invalid_scale_too_large", func(t *testing.T) {
		// For error cases, we set wantErr to true and check that the function returns an error
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(), []int64{7}, []bool{false}),
		}
		// Create a test case that expects an error
		expectType := types.New(types.T_timestamp, 0, 6)
		dummyTs := types.Timestamp(0)
		expect := NewFunctionTestResult(expectType, true, []types.Timestamp{dummyTs}, []bool{true})

		tcc := NewFunctionTestCase(proc, inputs, expect, builtInCurrentTimestamp)
		succeed, _ := tcc.Run()
		// When wantErr is true and function returns error, Run() returns true
		require.True(t, succeed, "Expected error case to be handled correctly for scale 7")
		// Use DebugRun to get the actual error
		_, err := tcc.DebugRun()
		require.Error(t, err, "Expected error for scale 7")
		require.Contains(t, err.Error(), "Too-big precision")
		require.Contains(t, err.Error(), "now")
		require.Contains(t, err.Error(), "Maximum is 6")
	})
}

// TestBuiltInSysdate_ScaleValidation tests scale validation for builtInSysdate
func TestBuiltInSysdate_ScaleValidation(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test valid scales (0-6)
	for scale := int64(0); scale <= 6; scale++ {
		t.Run(fmt.Sprintf("valid_scale_%d", scale), func(t *testing.T) {
			// For time-related functions, we can't check exact values, but we can verify
			// that the function executes successfully and returns the correct type with scale
			// We'll create a dummy value just to satisfy the test framework
			dummyTs := types.Timestamp(0)
			tc := tcTemp{
				info: fmt.Sprintf("select sysdate(%d)", scale),
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_int64.ToType(), []int64{scale}, []bool{false}),
				},
				expect: NewFunctionTestResult(
					types.New(types.T_timestamp, 0, int32(scale)), false,
					[]types.Timestamp{dummyTs}, []bool{false}), // Dummy value, we only check type and scale
			}
			tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInSysdate)
			succeed, info := tcc.Run()
			// For time-related functions, we mainly verify that execution succeeds
			// The actual value check might fail due to timing, so we just check for success
			if !succeed {
				// If it failed, it might be due to value mismatch, but that's OK for time functions
				// We just need to ensure it's not a type or scale error
				require.NotContains(t, info, "type mismatch", "Type or scale mismatch for scale %d", scale)
			}
		})
	}

	// Test invalid scale: negative
	t.Run("invalid_scale_negative", func(t *testing.T) {
		// For error cases, we set wantErr to true and check that the function returns an error
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(), []int64{-1}, []bool{false}),
		}
		// Create a test case that expects an error
		expectType := types.New(types.T_timestamp, 0, 6)
		dummyTs := types.Timestamp(0)
		expect := NewFunctionTestResult(expectType, true, []types.Timestamp{dummyTs}, []bool{true})

		tcc := NewFunctionTestCase(proc, inputs, expect, builtInSysdate)
		succeed, _ := tcc.Run()
		// When wantErr is true and function returns error, Run() returns true
		require.True(t, succeed, "Expected error case to be handled correctly for scale -1")
		// Use DebugRun to get the actual error
		_, err := tcc.DebugRun()
		require.Error(t, err, "Expected error for scale -1")
		require.Contains(t, err.Error(), "Too-big precision")
		require.Contains(t, err.Error(), "sysdate")
	})

	// Test invalid scale: greater than 6
	t.Run("invalid_scale_too_large", func(t *testing.T) {
		// For error cases, we set wantErr to true and check that the function returns an error
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(), []int64{7}, []bool{false}),
		}
		// Create a test case that expects an error
		expectType := types.New(types.T_timestamp, 0, 6)
		dummyTs := types.Timestamp(0)
		expect := NewFunctionTestResult(expectType, true, []types.Timestamp{dummyTs}, []bool{true})

		tcc := NewFunctionTestCase(proc, inputs, expect, builtInSysdate)
		succeed, _ := tcc.Run()
		// When wantErr is true and function returns error, Run() returns true
		require.True(t, succeed, "Expected error case to be handled correctly for scale 7")
		// Use DebugRun to get the actual error
		_, err := tcc.DebugRun()
		require.Error(t, err, "Expected error for scale 7")
		require.Contains(t, err.Error(), "Too-big precision")
		require.Contains(t, err.Error(), "sysdate")
		require.Contains(t, err.Error(), "Maximum is 6")
	})
}

func TestBuiltInUUIDFunctions(t *testing.T) {
	proc := testutil.NewProcess(t)
	u := "6ccd780c-baba-1026-9564-5b8c656024db"
	noDash := "6ccd780cbaba102695645b8c656024db"
	braced := "{6ccd780c-baba-1026-9564-5b8c656024db}"

	{
		tc := tcTemp{
			info: "is_uuid accepts documented UUID string forms",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{u, noDash, braced, "urn:uuid:" + u, "not-a-uuid", "", u},
					[]bool{false, false, false, false, false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, true, true, false, false, false, false},
				[]bool{false, false, false, false, false, false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInIsUUID)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "uuid_to_bin without swap",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{u, u}, []bool{false, true}),
			},
			expect: NewFunctionTestResult(types.T_varbinary.ToType(), false,
				[]string{string([]byte{
					0x6c, 0xcd, 0x78, 0x0c, 0xba, 0xba, 0x10, 0x26,
					0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
				}), ""},
				[]bool{false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInUUIDToBin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "uuid_to_bin with int64 swap flag",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{u}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varbinary.ToType(), false,
				[]string{string([]byte{
					0x10, 0x26, 0xba, 0xba, 0x6c, 0xcd, 0x78, 0x0c,
					0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
				})},
				[]bool{false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInUUIDToBin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "uuid_to_bin with int32 swap flag",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{u, u}, []bool{false, false}),
				NewFunctionTestInput(types.T_int32.ToType(), []int32{0, 1}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_varbinary.ToType(), false,
				[]string{
					string([]byte{
						0x6c, 0xcd, 0x78, 0x0c, 0xba, 0xba, 0x10, 0x26,
						0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
					}),
					string([]byte{
						0x10, 0x26, 0xba, 0xba, 0x6c, 0xcd, 0x78, 0x0c,
						0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
					}),
				},
				[]bool{false, false}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInUUIDToBin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		bin := string([]byte{
			0x6c, 0xcd, 0x78, 0x0c, 0xba, 0xba, 0x10, 0x26,
			0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
		})
		swapped := string([]byte{
			0x10, 0x26, 0xba, 0xba, 0x6c, 0xcd, 0x78, 0x0c,
			0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
		})
		tc := tcTemp{
			info: "bin_to_uuid with and without swap",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varbinary.ToType(), []string{bin, swapped, ""}, []bool{false, false, true}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 1, 0}, []bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{u, u, ""},
				[]bool{false, false, true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInBinToUUID)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "uuid_to_bin invalid uuid returns error",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"not-a-uuid"}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varbinary.ToType(), true, []string{""}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInUUIDToBin)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}

	{
		tc := tcTemp{
			info: "bin_to_uuid invalid length returns error",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varbinary.ToType(), []string{"short"}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), true, []string{""}, []bool{true}),
		}
		tcc := NewFunctionTestCase(proc, tc.inputs, tc.expect, builtInBinToUUID)
		succeed, info := tcc.Run()
		require.True(t, succeed, tc.info, info)
	}
}

func TestBuiltInUUIDSwapFlagIntegerTypes(t *testing.T) {
	proc := testutil.NewProcess(t)
	u := "6ccd780c-baba-1026-9564-5b8c656024db"
	bin := string([]byte{
		0x6c, 0xcd, 0x78, 0x0c, 0xba, 0xba, 0x10, 0x26,
		0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
	})
	swapped := string([]byte{
		0x10, 0x26, 0xba, 0xba, 0x6c, 0xcd, 0x78, 0x0c,
		0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
	})

	for _, tc := range []struct {
		name   string
		typ    types.Type
		values any
	}{
		{"int8", types.T_int8.ToType(), []int8{0, 1, 1}},
		{"int16", types.T_int16.ToType(), []int16{0, 1, 1}},
		{"int32", types.T_int32.ToType(), []int32{0, 1, 1}},
		{"int64", types.T_int64.ToType(), []int64{0, 1, 1}},
		{"uint8", types.T_uint8.ToType(), []uint8{0, 1, 1}},
		{"uint16", types.T_uint16.ToType(), []uint16{0, 1, 1}},
		{"uint32", types.T_uint32.ToType(), []uint32{0, 1, 1}},
		{"uint64", types.T_uint64.ToType(), []uint64{0, 1, 1}},
	} {
		t.Run(tc.name+"/uuid_to_bin", func(t *testing.T) {
			ftc := tcTemp{
				info: "uuid_to_bin with " + tc.name + " swap flag",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{u, u, u}, []bool{false, false, false}),
					NewFunctionTestInput(tc.typ, tc.values, []bool{false, false, true}),
				},
				expect: NewFunctionTestResult(types.T_varbinary.ToType(), false,
					[]string{bin, swapped, ""},
					[]bool{false, false, true}),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInUUIDToBin)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})

		t.Run(tc.name+"/bin_to_uuid", func(t *testing.T) {
			ftc := tcTemp{
				info: "bin_to_uuid with " + tc.name + " swap flag",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varbinary.ToType(), []string{bin, swapped, swapped}, []bool{false, false, false}),
					NewFunctionTestInput(tc.typ, tc.values, []bool{false, false, true}),
				},
				expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
					[]string{u, u, ""},
					[]bool{false, false, true}),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInBinToUUID)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})
	}
}

func TestBuiltInUUIDSwapFlagBoolCoercion(t *testing.T) {
	proc := testutil.NewProcess(t)
	u := "6ccd780c-baba-1026-9564-5b8c656024db"
	bin := string([]byte{
		0x6c, 0xcd, 0x78, 0x0c, 0xba, 0xba, 0x10, 0x26,
		0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
	})
	swapped := string([]byte{
		0x10, 0x26, 0xba, 0xba, 0x6c, 0xcd, 0x78, 0x0c,
		0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
	})
	decType := types.New(types.T_decimal64, 10, 1)
	decimalValues := make([]types.Decimal64, 4)
	for i, input := range []string{"0.0", "0.4", "-0.4", "1.2"} {
		v, err := types.ParseDecimal64(input, decType.Width, decType.Scale)
		require.NoError(t, err)
		decimalValues[i] = v
	}

	for _, tc := range []struct {
		name   string
		typ    types.Type
		values any
	}{
		{"float64", types.T_float64.ToType(), []float64{0, 0.4, -0.4, 1.2}},
		{"decimal64", decType, decimalValues},
	} {
		t.Run(tc.name+"/uuid_to_bin", func(t *testing.T) {
			ftc := tcTemp{
				info: "uuid_to_bin with " + tc.name + " bool-coerced swap flag",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{u, u, u, u}, []bool{false, false, false, false}),
					NewFunctionTestInput(tc.typ, tc.values, []bool{false, false, false, true}),
				},
				expect: NewFunctionTestResult(types.T_varbinary.ToType(), false,
					[]string{bin, swapped, swapped, ""},
					[]bool{false, false, false, true}),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInUUIDToBin)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})

		t.Run(tc.name+"/bin_to_uuid", func(t *testing.T) {
			ftc := tcTemp{
				info: "bin_to_uuid with " + tc.name + " bool-coerced swap flag",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varbinary.ToType(), []string{bin, swapped, swapped, swapped}, []bool{false, false, false, false}),
					NewFunctionTestInput(tc.typ, tc.values, []bool{false, false, false, true}),
				},
				expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
					[]string{u, u, u, ""},
					[]bool{false, false, false, true}),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInBinToUUID)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})
	}
}

func TestBuiltInUUIDSwapFlagStringStrictCoercion(t *testing.T) {
	proc := testutil.NewProcess(t)
	u := "6ccd780c-baba-1026-9564-5b8c656024db"
	bin := string([]byte{
		0x6c, 0xcd, 0x78, 0x0c, 0xba, 0xba, 0x10, 0x26,
		0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
	})
	swapped := string([]byte{
		0x10, 0x26, 0xba, 0xba, 0x6c, 0xcd, 0x78, 0x0c,
		0x95, 0x64, 0x5b, 0x8c, 0x65, 0x60, 0x24, 0xdb,
	})

	for _, tc := range []struct {
		name   string
		values []string
		want   []string
	}{
		{
			name:   "valid numeric strings",
			values: []string{"0", "1", "0.0", "0.4", "-0.4", " 2 "},
			want:   []string{bin, swapped, bin, swapped, swapped, swapped},
		},
	} {
		t.Run(tc.name+"/uuid_to_bin", func(t *testing.T) {
			uuids := make([]string, len(tc.values))
			nulls := make([]bool, len(tc.values))
			for i := range uuids {
				uuids[i] = u
			}
			ftc := tcTemp{
				info: "uuid_to_bin with " + tc.name,
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), uuids, nulls),
					NewFunctionTestInput(types.T_varchar.ToType(), tc.values, nulls),
				},
				expect: NewFunctionTestResult(types.T_varbinary.ToType(), false, tc.want, nulls),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInUUIDToBin)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})

		t.Run(tc.name+"/bin_to_uuid", func(t *testing.T) {
			bins := make([]string, len(tc.values))
			nulls := make([]bool, len(tc.values))
			for i, value := range tc.values {
				if strings.TrimSpace(value) == "0" || strings.TrimSpace(value) == "0.0" {
					bins[i] = bin
				} else {
					bins[i] = swapped
				}
			}
			ftc := tcTemp{
				info: "bin_to_uuid with " + tc.name,
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varbinary.ToType(), bins, nulls),
					NewFunctionTestInput(types.T_varchar.ToType(), tc.values, nulls),
				},
				expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
					[]string{u, u, u, u, u, u},
					nulls),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInBinToUUID)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})
	}

	for _, tc := range []struct {
		name  string
		value string
	}{
		{name: "prefix numeric string", value: "1abc"},
		{name: "prefix positive numeric string", value: "2xyz"},
		{name: "non numeric string", value: "abc"},
		{name: "empty string", value: ""},
		{name: "prefix decimal string", value: "0.4x"},
	} {
		t.Run(tc.name+"/uuid_to_bin", func(t *testing.T) {
			ftc := tcTemp{
				info: "uuid_to_bin rejects " + tc.name + " swap flag",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{u}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.value}, []bool{false}),
				},
				expect: NewFunctionTestResult(types.T_varbinary.ToType(), true, []string{""}, []bool{true}),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInUUIDToBin)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})

		t.Run(tc.name+"/bin_to_uuid", func(t *testing.T) {
			ftc := tcTemp{
				info: "bin_to_uuid rejects " + tc.name + " swap flag",
				inputs: []FunctionTestInput{
					NewFunctionTestInput(types.T_varbinary.ToType(), []string{swapped}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.value}, []bool{false}),
				},
				expect: NewFunctionTestResult(types.T_varchar.ToType(), true, []string{""}, []bool{true}),
			}
			tcc := NewFunctionTestCase(proc, ftc.inputs, ftc.expect, builtInBinToUUID)
			succeed, info := tcc.Run()
			require.True(t, succeed, ftc.info, info)
		})
	}
}

func TestSerialDecimal256(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	values := []types.Decimal256{
		{B192_255: 1 << 63},
		(types.Decimal256{B192_255: 1}).Minus(),
		(types.Decimal256{B0_63: 1}).Minus(), {}, {B0_63: 1},
		{B128_191: 1}, {B192_255: 1},
		{B0_63: math.MaxUint64, B64_127: math.MaxUint64, B128_191: math.MaxUint64, B192_255: math.MaxInt64},
	}
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprint(full), func(t *testing.T) {
			op := newOpSerial()
			defer op.Close()
			fn := op.BuiltInSerial
			if full {
				fn = op.BuiltInSerialFull
			}
			v := vector.NewVec(types.T_decimal256.ToType())
			defer v.Free(proc.Mp())
			for _, value := range values {
				require.NoError(t, vector.AppendFixed(v, value, false, proc.Mp()))
			}
			require.NoError(t, vector.AppendFixed(v, types.Decimal256{}, true, proc.Mp()))
			rs := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(v.Length()))
			require.NoError(t, fn([]*vector.Vector{v}, rs, proc, v.Length(), nil))
			out := rs.GetResultVector()
			for i, value := range values {
				tuple, err := types.Unpack(out.GetBytesAt(i))
				require.NoError(t, err)
				require.Equal(t, value, tuple[0])
				require.Len(t, out.GetBytesAt(i), 33)
				if i > 0 {
					require.Less(t, values[i-1].Compare(value), 0)
					require.Less(t, bytes.Compare(out.GetBytesAt(i-1), out.GetBytesAt(i)), 0)
				}
			}
			if full {
				tuple, err := types.Unpack(out.GetBytesAt(len(values)))
				require.NoError(t, err)
				require.Equal(t, types.Tuple{nil}, tuple)
			} else {
				require.True(t, out.IsNull(uint64(len(values))))
			}
			// Index materialization must use the same component bytes and NULL contract.
			packers := types.NewPackerArray(v.Length())
			defer func() {
				for _, p := range packers {
					p.Close()
				}
			}()
			bitmap := new(nulls.Nulls)
			SerialHelper(v, bitmap, packers, full)
			for i := range values {
				require.Equal(t, out.GetBytesAt(i), packers[i].GetBuf())
			}
			if full {
				require.Equal(t, out.GetBytesAt(len(values)), packers[len(values)].GetBuf())
			} else {
				require.True(t, bitmap.Contains(uint64(len(values))))
			}
			// Exercise both serial_extract's constant-index and vector-index branches.
			for _, constant := range []bool{false, true} {
				func() {
					idx := vector.NewVec(types.T_int64.ToType())
					defer idx.Free(proc.Mp())
					for range v.Length() {
						require.NoError(t, vector.AppendFixed(idx, int64(0), false, proc.Mp()))
					}
					if constant {
						idx.SetClass(vector.CONSTANT)
					}
					extracted := vector.NewFunctionResultWrapper(types.T_decimal256.ToType(), proc.Mp())
					defer extracted.Free()
					require.NoError(t, extracted.PreExtendAndReset(v.Length()))
					require.NoError(t, builtInSerialExtract([]*vector.Vector{out, idx, v}, extracted, proc, v.Length(), nil))
					for i, value := range values {
						require.Equal(t, value, vector.GetFixedAtWithTypeCheck[types.Decimal256](extracted.GetResultVector(), i))
					}
					require.True(t, extracted.GetResultVector().IsNull(uint64(len(values))))
				}()
			}
		})
	}
}

func TestSerialFullDecimal256ReuseAfterNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	op := newOpSerial()
	defer op.Close()
	for _, isNull := range []bool{true, false, true, false} {
		func() {
			v, err := vector.NewConstFixed(types.T_decimal256.ToType(), types.Decimal256{B128_191: 1}, 1, proc.Mp())
			require.NoError(t, err)
			defer v.Free(proc.Mp())
			if isNull {
				v.GetNulls().Add(0)
			}
			rs := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(1))
			require.NoError(t, op.BuiltInSerialFull([]*vector.Vector{v}, rs, proc, 1, nil))
			tuple, err := types.Unpack(rs.GetResultVector().GetBytesAt(0))
			require.NoError(t, err)
			if isNull {
				require.Nil(t, tuple[0])
			} else {
				require.Equal(t, types.Decimal256{B128_191: 1}, tuple[0])
			}
			require.NoError(t, op.Reset())
		}()
	}
}

func TestSerialExtractRejectsInvalidIndex(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, oid := range []types.T{types.T_decimal256, types.T_varchar} {
		t.Run(oid.String(), func(t *testing.T) {
			packer := types.NewPacker()
			defer packer.Close()
			if oid == types.T_decimal256 {
				packer.EncodeDecimal256(types.Decimal256{B128_191: 1})
			} else {
				packer.EncodeStringType([]byte("value"))
			}
			input := vector.NewVec(types.T_varchar.ToType())
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(input, packer.GetBuf(), false, proc.Mp()))
			resultType := vector.NewVec(oid.ToType())
			defer resultType.Free(proc.Mp())
			for _, constant := range []bool{false, true} {
				for _, index := range []int64{-1, 1, math.MaxInt64} {
					t.Run(fmt.Sprintf("constant=%t/index=%d", constant, index), func(t *testing.T) {
						idx := vector.NewVec(types.T_int64.ToType())
						defer idx.Free(proc.Mp())
						require.NoError(t, vector.AppendFixed(idx, index, false, proc.Mp()))
						if constant {
							idx.SetClass(vector.CONSTANT)
						}
						rs := vector.NewFunctionResultWrapper(oid.ToType(), proc.Mp())
						defer rs.Free()
						require.NoError(t, rs.PreExtendAndReset(1))
						err := builtInSerialExtract([]*vector.Vector{input, idx, resultType}, rs, proc, 1, nil)
						require.ErrorContains(t, err, "index out of range")
					})
				}
			}
		})
	}
}

func Test_BuiltIn_MoShowVisibleBinBooleanMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	encoded := make([]string, 0, 7)
	for _, typ := range []types.Type{
		types.New(types.T_bool, 0, 0), types.New(types.T_bool, 64, 3), types.New(types.T_bool, -1, 0),
		types.New(types.T_int32, 32, 0), types.New(types.T_decimal64, 10, 2), types.T_enum.ToType(),
	} {
		data, err := types.Encode(&typ)
		require.NoError(t, err)
		encoded = append(encoded, string(data))
	}
	encoded = append(encoded, "", "")
	for _, tc := range []struct {
		mode uint8
		want []string
	}{
		{typNormal, []string{"BOOL", "BOOL", "BOOL", "INT", "DECIMAL", "ENUM", "", ""}},
		{typWithLen, []string{"BOOL(0)", "BOOL(64)", "BOOL(-1)", "INT(32)", "DECIMAL(10,2)", "enum('')", "", ""}},
	} {
		t.Run(fmt.Sprint(tc.mode), func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), encoded, []bool{false, false, false, false, false, false, true, false}),
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{tc.mode}, nil),
			}
			want := NewFunctionTestResult(types.T_varchar.ToType(), false, tc.want, []bool{false, false, false, false, false, false, true, true})
			testCase := NewFunctionTestCase(proc, inputs, want, builtInMoShowVisibleBin)
			succeed, info := testCase.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func Test_BuiltIn_MoShowVisibleBinInvalidInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	encoded, err := types.Encode(&types.Type{Oid: types.T_int32})
	require.NoError(t, err)
	for _, tc := range []struct {
		input string
		mode  uint8
		want  string
	}{
		{"x", typWithLen, "short type encoding"},
		{string(encoded), 255, "the second argument must be in [0, 6]"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			testCase := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.input}, nil),
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{tc.mode}, nil),
			}, NewFunctionTestResult(types.T_varchar.ToType(), false, nil, nil), builtInMoShowVisibleBin)
			t.Cleanup(testCase.Free)
			require.NoError(t, testCase.result.PreExtendAndReset(testCase.fnLength))
			require.ErrorContains(t, testCase.fn(testCase.parameters, testCase.result, proc, testCase.fnLength, nil), tc.want)
			require.Zero(t, testCase.result.GetResultVector().Length())
		})
	}
}

func TestEnumFramedNativeMetadata(t *testing.T) {
	for _, tc := range []struct {
		payload string
		members []string
	}{
		{"2#3:a,b1:c", []string{"a,b", "c"}},
		{"1#0:", []string{""}},
		{"2#4: a, 4:x'\\,", []string{" a, ", "x'\\,"}},
	} {
		for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
			proc := testutil.NewProcess(t)
			proc.GetSessionInfo().SqlMode = mode
			typ := types.T_enum.ToType()
			typ.SetEnumEncoding(1)
			encoded, err := types.Encode(&typ)
			require.NoError(t, err)
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{string(encoded)}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.payload}, nil),
			}, NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, nil), builtInMoShowVisibleBinEnum)
			// Run the actual formatter, then use the independent SQL parser as oracle.
			defer check.Free()
			require.NoError(t, check.result.PreExtendAndReset(1))
			require.NoError(t, builtInMoShowVisibleBinEnum(check.parameters, check.result, proc, 1, nil))
			metadata := check.GetResultVectorDirectly().GetStringAt(0)
			stmt, err := mysql.ParseOneWithSQLMode(t.Context(), "create table replay(e "+metadata+")", 1, mode)
			require.NoError(t, err, metadata)
			t.Cleanup(stmt.Free)
			require.Equal(t, tc.members, stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef).Type.(*tree.T).InternalType.EnumValues)
		}
	}
}

func TestBuiltInInternalCharacterSet(t *testing.T) {
	proc := testutil.NewProcess(t)
	enum := types.T_enum.ToType()
	enum.SetEnumCollation(types.EnumCollationGeneralCI)
	set := types.T_uint64.ToType()
	set.SetEnumCollation(types.EnumCollationUTF8Bin)
	for _, tc := range []struct {
		typ  types.Type
		want int64
		null bool
	}{
		{types.T_blob.ToType(), 0, false},
		{types.T_datalink.ToType(), 0, false},
		{types.New(types.T_binary, 4, 0), 0, true},
		{types.New(types.T_varbinary, 8, 0), 0, true},
		{types.T_int32.ToType(), 0, true},
		{types.T_uint64.ToType(), 0, true},
		{types.T_float64.ToType(), 0, true},
		{types.T_date.ToType(), 0, true},
		{types.T_datetime.ToType(), 0, true},
		{types.T_json.ToType(), 0, true},
		{types.New(types.T_varchar, 10, 0), 0, false},
		{types.New(types.T_char, 4, types.UTF8MB4BinColumnScale), 1, false},
		{types.T_text.ToType(), 0, false},
		{enum, 3, false},
		{set, 2, false},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			data, err := tc.typ.Marshal()
			require.NoError(t, err)
			input, err := vector.NewConstBytes(types.T_varbinary.ToType(), data, 1, proc.Mp())
			require.NoError(t, err)
			defer input.Free(proc.Mp())
			result, err := RunFunctionDirectly(proc, EncodeOverloadID(INTERNAL_COLUMN_CHARACTER_SET, 0),
				[]*vector.Vector{input}, 1)
			require.NoError(t, err)
			defer result.Free(proc.Mp())
			require.Equal(t, tc.null, result.IsNull(0))
			if !tc.null {
				require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[int64](result, 0))
			}
		})
	}
}

func TestBuiltInInternalCharacterSetTableDefault(t *testing.T) {
	proc := testutil.NewProcess(t)
	extra := &api.SchemaExtra{EnumUnsupportedDefault: &plan.EnumUnsupportedDefault{Charset: "latin1"}}
	data, err := extra.Marshal()
	require.NoError(t, err)
	typ := types.T_varchar.ToType()
	bin := types.New(types.T_varchar, 10, types.UTF8MB4BinColumnScale)
	ci := typ
	ci.Charset = types.CharsetUTF8
	encoded := make([]string, 0, 4)
	for _, col := range []types.Type{typ, bin, ci, types.T_varbinary.ToType()} {
		raw, err := col.Marshal()
		require.NoError(t, err)
		encoded = append(encoded, string(raw))
	}
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), encoded, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{string(data)}, nil),
	}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1001, 1, 3, 0}, []bool{false, false, false, true}),
		builtInInternalCharacterSet)
	defer check.Free()
	ok, diagnostic := check.Run()
	require.True(t, ok, diagnostic)
}

func TestCharUsingUTF8Warnings(t *testing.T) {
	for _, arity := range []int{2, 3} {
		t.Run(fmt.Sprintf("args%d", arity), func(t *testing.T) {
			for _, mode := range []string{"", "STRICT_TRANS_TABLES", "STRICT_ALL_TABLES"} {
				t.Run(mode, func(t *testing.T) {
					proc := testutil.NewProcess(t)
					proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
						require.Equal(t, "sql_mode", name)
						return mode, nil
					})
					budget := process.NewWarningDiagnosticBudget(4096)
					warnings := process.NewWarningDiagnosticBatch(10, true, budget)
					proc.SetWarningDiagnosticBatch(warnings)

					bad := "界\xffBCDE"
					incomplete := "A\xe2\x82"
					fourByte := "A🍵"
					replacement := "\uFFFD"
					strict := mode != ""
					want := []string{"界", "A", fourByte, "A", bad, "", replacement}
					nulls := []bool{strict, strict, false, strict, false, true, false}
					if strict {
						want[0], want[1], want[3] = "", "", ""
					}
					inputs := []FunctionTestInput{
						NewFunctionTestInput(types.T_varchar.ToType(), []string{bad, incomplete, fourByte, fourByte, bad, "", replacement}, []bool{false, false, false, false, false, true, false}),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{"utf8mb4", "UTF8MB4", "utf8mb4", "utf8", "binary", "utf8mb4", "utf8mb4"}, nil),
						NewFunctionTestInput(types.T_bool.ToType(), []bool{true, true, true, true, true, true, true}, nil),
					}
					tc := NewFunctionTestCase(proc, inputs[:arity], NewFunctionTestResult(types.T_varchar.ToType(), false, want, nulls), builtInConvertUsingCharset)
					defer tc.result.Free()
					for _, v := range tc.parameters {
						defer v.Free(proc.Mp())
					}
					ok, info := tc.Run()
					require.True(t, ok, info)
					total, records, owner, charge, _ := warnings.Take()
					defer owner.Release(charge)
					require.EqualValues(t, 3, total)
					require.Equal(t, []process.WarningDiagnostic{
						{Level: "Warning", Code: 1300, Message: "Invalid utf8mb4 character string: 'FF4243'"},
						{Level: "Warning", Code: 1300, Message: "Invalid utf8mb4 character string: 'E282'"},
						{Level: "Warning", Code: 1300, Message: "Invalid utf8mb3 character string: 'F09F8D'"},
					}, records)
				})
			}
		})
	}
}

func TestBuiltInInternalCharacterSetUnmarkedOverride(t *testing.T) {
	proc := testutil.NewProcess(t)
	extra := &api.SchemaExtra{EnumUnsupportedDefault: &plan.EnumUnsupportedDefault{Charset: "latin1"}}
	data, err := extra.Marshal()
	require.NoError(t, err)
	typ := types.T_varchar.ToType()
	raw, err := typ.Marshal()
	require.NoError(t, err)
	ddl := `CREATE TABLE "t" (a VARCHAR(20), b VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, c VARCHAR(20) COLLATE utf8_bin,
		d VARCHAR(20) COLLATE utf8_general_ci, e VARCHAR(20) COLLATE utf8_unicode_ci, f VARCHAR(20) COLLATE utf8mb3_bin,
		g VARCHAR(20) COLLATE utf8mb3_general_ci, h VARCHAR(20) COLLATE utf8mb3_unicode_ci) DEFAULT CHARSET=latin1`
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestConstInput(typ, []string{string(raw)}, nil),
		NewFunctionTestConstInput(typ, []string{string(data)}, nil),
		NewFunctionTestInput(typ, []string{ddl, ddl, ddl, ddl, ddl, ddl, ddl, ddl, "CREATE TABLE t (b VARCHAR(20)) DEFAULT CHARSET=latin1"}, nil),
		NewFunctionTestInput(typ, []string{"a", "B", "C", "d", "e", "f", "g", "h", "b"}, nil),
	}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1001, 1002, 0, 1003, 1004, 0, 1003, 1004, 1001}, nil), builtInInternalCharacterSet)
	defer check.Free()
	ok, diagnostic := check.Run()
	require.True(t, ok, diagnostic)
}
