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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func runJSONMemberOfCase(t *testing.T, inputs []FunctionTestInput, expected FunctionTestResult) {
	t.Helper()
	proc := testutil.NewProcess(t)
	testCase := NewFunctionTestCase(proc, inputs, expected, jsonMemberOf)
	succeed, message := testCase.Run()
	require.True(t, succeed, message)
}

func TestJSONMemberOfScalarAndNullSemantics(t *testing.T) {
	runJSONMemberOfCase(t,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(), []int64{17, 7, 17}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`[23,"abc",17,"ab",10]`}, nil),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0, 1}, nil))

	runJSONMemberOfCase(t,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"17", "ab", "null"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`[17,"ab",null]`}, nil),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1, 0}, nil))

	runJSONMemberOfCase(t,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 17, 0}, []bool{true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`[17]`, `null`, `null`}, []bool{false, true, false}),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0, 0}, []bool{true, true, false}))
}

func TestJSONMemberOfPreparedScalar(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name       string
		kind       vector.PrepareParamKind
		value, doc string
		want       int64
	}{
		{"float32 widened", vector.PrepareParamFloat32, "0.1", "[0.10000000149011612]", 1},
		{"float32 not double", vector.PrepareParamFloat32, "0.1", "[0.1]", 0},
		{"float32 exact", vector.PrepareParamFloat32, "0.5", "[0.5]", 1},
		{"double", vector.PrepareParamFloat, "0.1", "[0.1]", 1},
		{"decimal exact", vector.PrepareParamDecimal, "9007199254740993.0", "[9007199254740993]", 1},
		{"decimal adjacent", vector.PrepareParamDecimal, "9007199254740993.0", "[9007199254740992]", 0},
		{"decimal fraction", vector.PrepareParamDecimal, "0.50", "[0.5]", 1},
		{"binary", vector.PrepareParamBinaryString, "a", `["a"]`, 0},
		{"text", vector.PrepareParamNone, "a", `["a"]`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left, err := vector.NewConstBytes(types.T_text.ToType(), []byte(tc.value), 1, proc.Mp())
			require.NoError(t, err)
			defer left.Free(proc.Mp())
			left.SetPrepareParamKind(tc.kind)
			right, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.doc), 1, proc.Mp())
			require.NoError(t, err)
			defer right.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))
			require.NoError(t, jsonMemberOf([]*vector.Vector{left, right}, result, proc, 1, nil))
			require.False(t, result.GetResultVector().IsNull(0))
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[int64](result.GetResultVector(), 0))
		})
	}
}

func TestJSONMemberOfInvalidDecimal(t *testing.T) {
	proc := testutil.NewProcess(t)
	v, err := vector.NewConstBytes(types.T_text.ToType(), []byte("1.2junk"), 1, proc.Mp())
	require.NoError(t, err)
	defer v.Free(proc.Mp())
	v.SetPrepareParamKind(vector.PrepareParamDecimal)
	_, err = jsonMemberValue(proc, v, 0)
	require.Error(t, err)
}

func TestJSONMemberOfYear(t *testing.T) {
	runJSONMemberOfCase(t, []FunctionTestInput{
		NewFunctionTestConstInput(types.T_year.ToType(), []types.MoYear{2024}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`[2024]`, `["2024"]`}, nil),
	}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0}, nil))
}

func TestJSONMemberOfNonDocumentRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	left := vector.NewVec(types.T_int64.ToType())
	defer left.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(left, int64(0), true, proc.Mp()))
	require.NoError(t, vector.AppendFixed(left, int64(1), false, proc.Mp()))
	right, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), 2, proc.Mp())
	require.NoError(t, err)
	defer right.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
	defer result.Free()
	args := []*vector.Vector{left, right}

	// The NULL row and the excluded row must not try to read an integer as JSON.
	require.NoError(t, result.PreExtendAndReset(2))
	mask := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}}
	require.NoError(t, jsonMemberOf(args, result, proc, 2, mask))
	require.True(t, result.GetResultVector().IsNull(0))
	require.True(t, result.GetResultVector().IsNull(1))

	require.NoError(t, result.PreExtendAndReset(2))
	err = jsonMemberOf(args, result, proc, 2, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidTypeForJSONParam), "%v", err)
	var wireErr *moerr.Error
	require.ErrorAs(t, err, &wireErr)
	require.Equal(t, moerr.ER_INVALID_TYPE_FOR_JSON, wireErr.MySQLCode())
	require.Equal(t, "22032", wireErr.SqlState())
	require.ErrorContains(t, err, "argument 2 to function member of")
}

func TestJSONMemberOfBinaryDocument(t *testing.T) {
	proc := testutil.NewProcess(t)
	left, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), 1, proc.Mp())
	require.NoError(t, err)
	defer left.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
	defer result.Free()
	for _, tc := range []struct {
		oid                        types.T
		charset, literal, prepared bool
	}{
		{oid: types.T_binary}, {oid: types.T_varbinary}, {oid: types.T_blob},
		{oid: types.T_varchar, charset: true}, {oid: types.T_varchar, literal: true},
		{oid: types.T_varchar, prepared: true},
	} {
		typ := tc.oid.ToType()
		if tc.charset {
			typ.Charset = types.CharsetBinary
		}
		right, err := vector.NewConstBytes(typ, []byte("[1]"), 1, proc.Mp())
		require.NoError(t, err)
		defer right.Free(proc.Mp())
		right.SetIsBin(tc.literal)
		if tc.prepared {
			right.SetPrepareParamKind(vector.PrepareParamBinaryString)
		}
		args := []*vector.Vector{left, right}
		require.NoError(t, result.PreExtendAndReset(1))
		require.NoError(t, jsonMemberOf(args, result, proc, 1, &FunctionSelectList{AllNull: true}))
		require.True(t, result.GetResultVector().IsNull(0))
		require.NoError(t, result.PreExtendAndReset(1))
		var invalid *moerr.Error
		require.ErrorAs(t, jsonMemberOf(args, result, proc, 1, nil), &invalid, "%+v", tc)
		require.EqualValues(t, 3144, invalid.MySQLCode())
		require.Equal(t, "22032", invalid.SqlState())
	}
}

func TestJSONMemberOfBinaryNulls(t *testing.T) {
	runJSONMemberOfCase(t, []FunctionTestInput{
		NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 1}, []bool{true, false}),
		NewFunctionTestInput(types.T_binary.ToType(), []string{"[1]", ""}, []bool{false, true}),
	}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0}, []bool{true, true}))
}
