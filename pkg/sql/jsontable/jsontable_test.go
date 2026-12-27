// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package jsontable

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func parseJSON(t *testing.T, text string) bytejson.ByteJson {
	t.Helper()
	value, err := types.ParseStringToByteJson(text)
	require.NoError(t, err)
	return value
}

func TestConvertScalarIntegers(t *testing.T) {
	int32Type := types.T_int32.ToType()
	int8Type := types.T_int8.ToType()
	uint32Type := types.T_uint32.ToType()
	tests := []struct {
		json    string
		typ     types.Type
		want    any
		failure Failure
	}{
		{`3`, int32Type, int32(3), NoFailure},
		{`1.5`, int32Type, int32(2), NoFailure},
		{`2.5`, int32Type, int32(2), NoFailure},
		{`-2.5`, int32Type, int32(-2), NoFailure},
		{`true`, int32Type, int32(1), NoFailure},
		{`false`, int32Type, int32(0), NoFailure},
		{`"5"`, int32Type, int32(5), NoFailure},
		{`" 7"`, int32Type, int32(7), NoFailure},
		{`"5.5"`, int32Type, nil, InvalidValue},
		{`"12x"`, int32Type, nil, InvalidValue},
		{`"abc"`, int32Type, nil, InvalidValue},
		{`99999999999`, int32Type, nil, OutOfRange},
		{`300`, int8Type, nil, OutOfRange},
		{`1e300`, int32Type, nil, CastOutOfRange},
		{`-1`, uint32Type, nil, OutOfRange},
		{`"-1"`, uint32Type, nil, OutOfRange},
		// Quotes inside a JSON string are data, so this is not the number 5.
		{`"\"5\""`, int32Type, nil, InvalidValue},
		{`18446744073709551615`, types.T_uint64.ToType(), uint64(18446744073709551615), NoFailure},
		{`[1]`, int32Type, nil, Composite},
		{`{"a":1}`, int32Type, nil, Composite},
	}
	for _, test := range tests {
		value, failure := ConvertScalar(parseJSON(t, test.json), test.typ, time.UTC)
		require.Equal(t, test.failure, failure, test.json)
		if failure == NoFailure {
			require.Equal(t, test.want, value.V, test.json)
		}
	}
	value, failure := ConvertScalar(parseJSON(t, `null`), int32Type, time.UTC)
	require.Equal(t, NoFailure, failure)
	require.True(t, value.Null)
}

func TestConvertScalarBitWidth(t *testing.T) {
	require.True(t, SupportedType(types.T_bit))
	for _, tc := range []struct {
		input   string
		width   int32
		want    uint64
		failure Failure
	}{
		{`false`, 1, 0, NoFailure},
		{`true`, 1, 1, NoFailure},
		{`2.5`, 2, 2, NoFailure},
		{`"3"`, 2, 3, NoFailure},
		{`4`, 2, 0, OutOfRange},
		{`1e19`, 64, 0, CastOutOfRange},
		{`1e19`, 2, 0, CastOutOfRange},
		{`10000000000000000000`, 64, 10000000000000000000, NoFailure},
		{`9e18`, 64, 9000000000000000000, NoFailure},
		{`9223372036854774784.0`, 64, 0, CastOutOfRange},
		{`9223372036854773760.0`, 64, 9223372036854773760, NoFailure},
		{`-9223372036854775808.0`, 64, 0, CastOutOfRange},
		{`-9223372036854774784.0`, 64, 9223372036854776832, NoFailure},
		{`-9223372036854775808`, 64, 9223372036854775808, NoFailure},
		{`-1`, 63, 0, OutOfRange},
		{`-1`, 64, ^uint64(0), NoFailure},
		{`18446744073709551615`, 64, ^uint64(0), NoFailure},
		{`"invalid"`, 2, 0, InvalidValue},
		{`[]`, 2, 0, Composite},
	} {
		v, failure := ConvertScalar(parseJSON(t, tc.input), types.New(types.T_bit, tc.width, 0), time.UTC)
		require.Equal(t, tc.failure, failure, tc.input)
		if failure == NoFailure {
			require.Equal(t, tc.want, v.V, tc.input)
		}
	}
}

func TestConvertScalarBinaryWidth(t *testing.T) {
	fixed := types.New(types.T_binary, 4, 0)
	varying := types.New(types.T_varbinary, 4, 0)
	for _, tc := range []struct {
		json string
		typ  types.Type
		want string
	}{
		{`""`, fixed, "\x00\x00\x00\x00"},
		{`"中"`, fixed, "中\x00"},
		{`"abcd"`, fixed, "abcd"},
		{`"中"`, varying, "中"},
	} {
		got, failure := ConvertScalar(parseJSON(t, tc.json), tc.typ, nil)
		require.Equal(t, NoFailure, failure, tc.json)
		require.Equal(t, []byte(tc.want), got.V, tc.json)
	}
	for _, typ := range []types.Type{fixed, varying} {
		_, failure := ConvertScalar(parseJSON(t, `"中文"`), typ, nil)
		require.Equal(t, OutOfRange, failure)
	}
}

func TestConvertScalarOtherTypes(t *testing.T) {
	varchar3 := types.New(types.T_varchar, 3, 0)
	value, failure := ConvertScalar(parseJSON(t, `"héé"`), varchar3, nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, []byte("héé"), value.V)
	_, failure = ConvertScalar(parseJSON(t, `"toolong"`), varchar3, nil)
	require.Equal(t, OutOfRange, failure)
	// Quotes inside a JSON string are kept; only the JSON syntax is removed.
	for json, want := range map[string]string{`"\"ABC\""`: `"ABC"`, `"ABC"`: `ABC`, `"\""`: `"`, `"\"\""`: `""`} {
		value, failure = ConvertScalar(parseJSON(t, json), types.New(types.T_varchar, 10, 0), nil)
		require.Equal(t, NoFailure, failure, json)
		require.Equal(t, []byte(want), value.V, json)
	}
	value, failure = ConvertScalar(parseJSON(t, `true`), types.New(types.T_varchar, 10, 0), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, []byte("true"), value.V)

	dec := types.New(types.T_decimal64, 5, 2)
	value, failure = ConvertScalar(parseJSON(t, `1.235`), dec, nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, "1.24", value.V.(types.Decimal64).Format(2))
	value, failure = ConvertScalar(parseJSON(t, `"+5"`), dec, nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, "5.00", value.V.(types.Decimal64).Format(2))
	_, failure = ConvertScalar(parseJSON(t, `12345.6`), dec, nil)
	require.Equal(t, OutOfRange, failure)
	_, failure = ConvertScalar(parseJSON(t, `"x"`), dec, nil)
	require.Equal(t, InvalidValue, failure)

	value, failure = ConvertScalar(parseJSON(t, `"2.5"`), types.T_float64.ToType(), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, 2.5, value.V)
	_, failure = ConvertScalar(parseJSON(t, `1e300`), types.T_float32.ToType(), nil)
	require.Equal(t, OutOfRange, failure)

	value, failure = ConvertScalar(parseJSON(t, `"2024-01-02"`), types.T_date.ToType(), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, "2024-01-02", value.V.(types.Date).String())
	_, failure = ConvertScalar(parseJSON(t, `"bad"`), types.T_date.ToType(), nil)
	require.Equal(t, OutOfRange, failure)
	_, failure = ConvertScalar(parseJSON(t, `5`), types.T_datetime.ToType(), nil)
	require.Equal(t, OutOfRange, failure)

	value, failure = ConvertScalar(parseJSON(t, `99`), types.T_year.ToType(), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, types.MoYear(1999), value.V)
	value, failure = ConvertScalar(parseJSON(t, `"05"`), types.T_year.ToType(), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, types.MoYear(2005), value.V)
	_, failure = ConvertScalar(parseJSON(t, `1800`), types.T_year.ToType(), nil)
	require.Equal(t, OutOfRange, failure)

	value, failure = ConvertScalar(parseJSON(t, `7`), types.T_bool.ToType(), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, true, value.V)
}

func TestConvertJSONColumn(t *testing.T) {
	jsonType := types.T_json.ToType()
	value, failure := Convert([]bytejson.ByteJson{parseJSON(t, `{"k":[1]}`)}, jsonType, nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, `{"k": [1]}`, types.DecodeJson(value.V.([]byte)).String())

	// Several matches are wrapped in an array for a JSON column and are an
	// error for a scalar column.
	matches := []bytejson.ByteJson{parseJSON(t, `1`), parseJSON(t, `2`)}
	value, failure = Convert(matches, jsonType, nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, `[1, 2]`, types.DecodeJson(value.V.([]byte)).String())
	_, failure = Convert(matches, types.T_int32.ToType(), nil)
	require.Equal(t, Composite, failure)

	value, failure = Convert([]bytejson.ByteJson{parseJSON(t, `null`)}, jsonType, nil)
	require.Equal(t, NoFailure, failure)
	require.True(t, value.Null)
}

func TestExistsValue(t *testing.T) {
	value, failure := ExistsValue(true, types.T_int32.ToType(), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, int32(1), value.V)
	value, failure = ExistsValue(false, types.New(types.T_varchar, 5, 0), nil)
	require.Equal(t, NoFailure, failure)
	require.Equal(t, []byte("0"), value.V)
}

func TestErrorsCarryMySQLCodes(t *testing.T) {
	ctx := context.Background()
	codeOf := func(err error) uint16 {
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr)
		return moErr.MySQLCode()
	}
	intType := types.T_int32.ToType()
	require.Equal(t, uint16(moerr.ER_INVALID_JSON_VALUE_FOR_CAST), codeOf(FailureError(ctx, InvalidValue, "a", intType)))
	require.Equal(t, uint16(moerr.ER_NUMERIC_JSON_VALUE_OUT_OF_RANGE), codeOf(FailureError(ctx, CastOutOfRange, "a", intType)))
	require.Equal(t, uint16(moerr.ER_WRONG_JSON_TABLE_VALUE), codeOf(FailureError(ctx, Composite, "a", intType)))
	require.Equal(t, uint16(moerr.ER_JT_VALUE_OUT_OF_RANGE), codeOf(FailureError(ctx, OutOfRange, "a", intType)))
	require.Equal(t, uint16(moerr.ER_MISSING_JSON_TABLE_VALUE), codeOf(MissingError(ctx, "a")))
	require.Equal(t, "Invalid JSON value for CAST to INTEGER from column a at row 1",
		FailureError(ctx, InvalidValue, "a", intType).Error())

	_, err := ConvertDefault(ctx, `x`, "a", intType, nil)
	require.Equal(t, uint16(moerr.ER_INVALID_JSON_TEXT_IN_PARAM), codeOf(err))
	_, err = ConvertDefault(ctx, `[1]`, "a", intType, nil)
	require.Equal(t, uint16(moerr.ER_INVALID_DEFAULT), codeOf(err))
	_, err = ConvertDefault(ctx, `"x"`, "a", intType, nil)
	require.Equal(t, uint16(moerr.ER_INVALID_JSON_VALUE_FOR_CAST), codeOf(err))
	_, err = ConvertDefault(ctx, `1000`, "a", types.T_int8.ToType(), nil)
	require.Equal(t, uint16(moerr.ER_JT_VALUE_OUT_OF_RANGE), codeOf(err))
	value, err := ConvertDefault(ctx, `{"k":1}`, "a", types.T_json.ToType(), nil)
	require.NoError(t, err)
	require.False(t, value.Null)
}
