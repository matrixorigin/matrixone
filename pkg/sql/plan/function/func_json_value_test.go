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
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func jsonValueTestExtracted(t *testing.T, raw string) jsonValueExtracted {
	t.Helper()
	value, err := types.ParseStringToByteJson(raw)
	require.NoError(t, err)
	text, err := value.Unquote()
	require.NoError(t, err)
	return jsonValueExtracted{state: jsonValueOneValue, value: value, text: text}
}

func TestJSONValueScalarConvertersCoverSupportedTargets(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		target types.Type
		run    func(jsonValueExtracted, types.Type) (any, error)
		want   any
	}{
		{"int16", `"123"`, types.T_int16.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueInt16(e, target)
		}, int16(123)},
		{"int32", `"123"`, types.T_int32.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueInt32(e, target)
		}, int32(123)},
		{"uint8", `"123"`, types.T_uint8.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueUint8(e, target)
		}, uint8(123)},
		{"uint16", `"123"`, types.T_uint16.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueUint16(e, target)
		}, uint16(123)},
		{"uint32", `"123"`, types.T_uint32.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueUint32(e, target)
		}, uint32(123)},
		{"float32", `"1.25"`, types.T_float32.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueFloat32(e, target)
		}, float32(1.25)},
		{"float64", `"1.25"`, types.T_float64.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueFloat64(e, target)
		}, float64(1.25)},
		{"decimal64", `"12.34"`, types.New(types.T_decimal64, 10, 2), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueDecimal64(e, target)
		}, func() types.Decimal64 {
			value, err := types.ParseDecimal64("12.34", 10, 2)
			require.NoError(t, err)
			return value
		}()},
		{"decimal128", `"12.34"`, types.New(types.T_decimal128, 30, 2), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueDecimal128(e, target)
		}, func() types.Decimal128 {
			value, err := types.ParseDecimal128("12.34", 30, 2)
			require.NoError(t, err)
			return value
		}()},
		{"decimal256", `"12.34"`, types.New(types.T_decimal256, 60, 2), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueDecimal256(e, target)
		}, func() types.Decimal256 {
			value, err := types.ParseDecimal256("12.34", 60, 2)
			require.NoError(t, err)
			return value
		}()},
		{"date", `"2024-01-02"`, types.T_date.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueDate(e, target)
		}, nil},
		{"time", `"12:34:56.123"`, types.New(types.T_time, 3, 3), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueTime(e, target)
		}, nil},
		{"datetime", `"2024-01-02 12:34:56.123"`, types.New(types.T_datetime, 3, 3), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueDatetime(e, target)
		}, nil},
		{"year", `"2024"`, types.T_year.ToType(), func(e jsonValueExtracted, target types.Type) (any, error) {
			return parseJSONValueYear(e, target)
		}, nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.run(jsonValueTestExtracted(t, tc.raw), tc.target)
			require.NoError(t, err)
			if tc.want != nil {
				require.Equal(t, tc.want, got)
			} else {
				require.NotNil(t, got)
			}
		})
	}
}

func TestJSONValueNumericConvertersCoverSourceDomains(t *testing.T) {
	intCases := []struct {
		name string
		e    jsonValueExtracted
		want int64
	}{
		{"signed", jsonValueTestExtracted(t, "12"), 12},
		{"unsigned", jsonValueTestExtracted(t, "12"), 12},
		{"float", jsonValueTestExtracted(t, "12.0"), 12},
		{"decimal", jsonValueExtracted{state: jsonValueOneValue, value: newTypedByteJson(bytejson.TpCodeDecimal, "12"), text: "12"}, 12},
		{"string", jsonValueTestExtracted(t, `" 12"`), 12},
		{"true", jsonValueTestExtracted(t, "true"), 1},
		{"false", jsonValueTestExtracted(t, "false"), 0},
	}
	for _, tc := range intCases {
		t.Run("signed/"+tc.name, func(t *testing.T) {
			got, err := parseJSONValueInt64(tc.e, types.T_int64.ToType())
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run("unsigned/"+tc.name, func(t *testing.T) {
			got, err := parseJSONValueUint64(tc.e, types.T_uint64.ToType())
			require.NoError(t, err)
			require.Equal(t, uint64(tc.want), got)
		})
	}

	_, err := parseJSONValueInt64(jsonValueTestExtracted(t, `{"a":1}`), types.T_int64.ToType())
	require.Error(t, err)
	_, err = parseJSONValueUint64(jsonValueTestExtracted(t, `"not-a-number"`), types.T_uint64.ToType())
	require.Error(t, err)
	for input, want := range map[string]int64{"123.45": 123, "123.55": 124, "124.5": 124, "-125.5": -126} {
		got, err := parseJSONValueInt64(jsonValueTestExtracted(t, input), types.T_int64.ToType())
		require.NoError(t, err, input)
		require.Equal(t, want, got, input)
	}
	decimal := jsonValueExtracted{state: jsonValueOneValue, value: newTypedByteJson(bytejson.TpCodeDecimal, "2.5"), text: "2.5"}
	got, err := parseJSONValueInt64(decimal, types.T_int64.ToType())
	require.NoError(t, err)
	require.Equal(t, int64(3), got)

	for _, input := range []string{`"123.45"`, `"1e0"`, `" 12 "`} {
		_, err := parseJSONValueInt64(jsonValueTestExtracted(t, input), types.T_int64.ToType())
		require.Error(t, err, input)
	}
}

func TestJSONValueTemporalConversionBoundaries(t *testing.T) {
	target := types.New(types.T_time, 0, 3)
	got, err := parseJSONValueTime(jsonValueTestExtracted(t, `"2024-01-02 12:34:56.1239"`), target)
	require.NoError(t, err)
	require.Equal(t, "12:34:56.123", got.String2(target.Scale))
	date, err := parseJSONValueDate(jsonValueTestExtracted(t, `"2024-01-02 12:34:56"`), types.T_date.ToType())
	require.NoError(t, err)
	require.Equal(t, "2024-01-02", date.String())
	_, err = parseJSONValueDate(jsonValueTestExtracted(t, "20240102"), types.T_date.ToType())
	require.Error(t, err)
	_, err = parseJSONValueDatetime(jsonValueTestExtracted(t, `"2024-01-02"`), types.New(types.T_datetime, 0, 3))
	require.Error(t, err)
}

func TestJSONValueTimeExtractionRequiresColon(t *testing.T) {
	target := types.New(types.T_time, 0, 3)
	for _, input := range []string{`"123456"`, `" -123456.789 "`, `"1 12"`, `123456`} {
		_, err := parseJSONValueTime(jsonValueTestExtracted(t, input), target)
		assert.Error(t, err, input)
	}
	got, err := parseJSONValueTime(jsonValueTestExtracted(t, `"-12:34:56.7899"`), target)
	require.NoError(t, err)
	require.Equal(t, "-12:34:56.789", got.String2(target.Scale))

	value, err := ConvertJSONValueDefault(context.Background(), "123456", "", target, nil)
	require.NoError(t, err)
	require.Equal(t, "12:34:56.000", value.(types.Time).String2(target.Scale))
}

func TestJSONValueTimeExtractionTextAndNativeScalars(t *testing.T) {
	target := types.New(types.T_time, 0, 3)
	for _, tc := range []struct {
		input string
		want  string
	}{
		{`"20240102123456"`, "12:34:56.000"},
		{`"240102123456.1239"`, "12:34:56.123"},
		{`"12:34:56."`, "12:34:56.000"},
		{`"-12:34:56."`, "-12:34:56.000"},
		{`"1 12:34:56"`, "36:34:56.000"},
		{`"` + time.Now().UTC().AddDate(0, 0, 1).Format("2006-01-02") + ` 12:34:56"`, "12:34:56.000"},
	} {
		got, err := parseJSONValueTime(jsonValueTestExtracted(t, tc.input), target)
		if assert.NoError(t, err, tc.input) {
			assert.Equal(t, tc.want, got.String2(target.Scale), tc.input)
		}
	}
	for _, input := range []string{`"20241302123456"`, `"12:34:56.123."`} {
		_, err := parseJSONValueTime(jsonValueTestExtracted(t, input), target)
		assert.Error(t, err, input)
	}
	for _, code := range []bytejson.TpCode{bytejson.TpCodeDate, bytejson.TpCodeDatetime} {
		value := newTypedByteJson(code, "2024-01-02 12:34:56")
		_, err := parseJSONValueTime(jsonValueExtracted{value: value, text: "2024-01-02 12:34:56"}, target)
		assert.Error(t, err, code)
	}
	value := newTypedByteJson(bytejson.TpCodeTime, "12:34:56.123456")
	got, err := parseJSONValueTime(jsonValueExtracted{value: value, text: "12:34:56.123456"}, target)
	require.NoError(t, err)
	assert.Equal(t, "12:34:56.123", got.String2(target.Scale))
}

func TestJSONValueMySQLTemporalAndDecimalBounds(t *testing.T) {
	timeType := types.New(types.T_time, 0, 6)
	for _, input := range []string{`"900:00:00"`, `"-838:59:59.000001"`} {
		_, err := parseJSONValueTime(jsonValueTestExtracted(t, input), timeType)
		require.Error(t, err, input)
	}
	tm, err := parseJSONValueTime(jsonValueTestExtracted(t, `"838:59:59"`), timeType)
	require.NoError(t, err)
	require.Equal(t, "838:59:59.000000", tm.String2(6))

	day, err := parseJSONValueDate(jsonValueTestExtracted(t, `"420101"`), types.T_date.ToType())
	require.NoError(t, err)
	require.Equal(t, "2042-01-01", day.String())

	decimalType := types.New(types.T_decimal128, 38, 0)
	for _, sign := range []string{"", "-"} {
		source := jsonValueTestExtracted(t, `"`+sign+strings.Repeat("9", 38)+`.5"`)
		got, err := parseJSONValueDecimal128(source, decimalType)
		require.NoError(t, err)
		require.Equal(t, sign+"1"+strings.Repeat("0", 38), got.Format(0))
	}
}

func TestJSONValueDocumentNumberDomains(t *testing.T) {
	path, err := ParseJSONValuePath(context.Background(), "$.n")
	require.NoError(t, err)
	target := types.New(types.T_decimal128, 30, 18)
	for _, tc := range []struct {
		doc, want string
		docType   types.T
	}{
		{`{"n":1.234567890123456789}`, "1.234567890123457000", types.T_varchar},
		{`{"n":"1.234567890123456789"}`, "1.234567890123456789", types.T_varchar},
		{`{"n":1.234567890123456789}`, "1.234567890123456700", types.T_json},
	} {
		data := []byte(tc.doc)
		if tc.docType == types.T_json {
			value, err := types.ParseStringToByteJson(tc.doc)
			require.NoError(t, err)
			data, err = value.Marshal()
			require.NoError(t, err)
		}
		extracted := jsonValueExtractAtPath(t.Context(), data, tc.docType, path)
		require.Equal(t, jsonValueOneValue, extracted.state)
		decimal, err := parseJSONValueDecimal128(extracted, target)
		require.NoError(t, err)
		require.Equal(t, tc.want, decimal.Format(target.Scale))
	}
	extracted := jsonValueExtractAtPath(t.Context(), []byte(`{"n":19939729143357036620395143030294.2292022356036}`), types.T_varchar, path)
	require.Equal(t, jsonValueOneValue, extracted.state)
	require.Equal(t, uint64(0x466f7597abbe005d), math.Float64bits(extracted.value.GetFloat64()))

	for _, tc := range []struct{ doc, message string }{
		{" ", "The document is empty.\" at position 1."},
		{`{"n":1e999}`, "Number too big to be stored in double.\" at position 5."},
	} {
		extracted := jsonValueExtractAtPath(t.Context(), []byte(tc.doc), types.T_varchar, path)
		require.Equal(t, jsonValueSourceParseError, extracted.state)
		require.ErrorContains(t, extracted.err, tc.message)
	}
}

func TestJSONValueMySQLFloatMidpoint(t *testing.T) {
	path, err := ParseJSONValuePath(context.Background(), "$")
	require.NoError(t, err)
	const midpoint = "1.000000059604644775390625"
	for _, input := range []string{midpoint, `"` + midpoint + `"`} {
		value := jsonValueExtractAtPath(t.Context(), []byte(input), types.T_varchar, path)
		require.Equal(t, jsonValueOneValue, value.state)
		f, err := parseJSONValueFloat32(value, types.T_float32.ToType())
		require.NoError(t, err)
		require.Equal(t, float32(1), f, input)
	}
	value := jsonValueExtractAtPath(t.Context(), []byte("4e38"), types.T_varchar, path)
	require.Equal(t, jsonValueOneValue, value.state)
	narrowed, err := parseJSONValueFloat32(value, types.T_float32.ToType())
	require.NoError(t, err)
	require.True(t, math.IsInf(float64(narrowed), 1))
	_, err = ConvertJSONValueDefault(context.Background(), "4e38", "", types.T_float32.ToType(), nil)
	require.Error(t, err)

}

func TestJSONValueMySQLTimestampLiteralRounding(t *testing.T) {
	target := types.New(types.T_datetime, 0, 6)
	v, err := ConvertJSONValueDefault(context.Background(), "2020-12-31 23:59:59.9999999", "timestamp", target, nil)
	require.NoError(t, err)
	require.Equal(t, "2021-01-01 00:00:00.000000", v.(types.Datetime).String2(6))
	extracted, err := parseJSONValueDatetime(jsonValueTestExtracted(t, `"2020-12-31 23:59:59.9999999"`), target)
	require.NoError(t, err)
	require.Equal(t, "2020-12-31 23:59:59.999999", extracted.String2(6))
}

func TestJSONValueOffsetDefaultBoundaries(t *testing.T) {
	for _, literal := range []struct{ name, kind string }{{"string", ""}, {"timestamp", "timestamp"}} {
		t.Run(literal.name, func(t *testing.T) {
			// A next-day value distinguishes a wall clock from a duration.
			text := time.Now().UTC().Format(time.DateOnly) + " 23:30:00.125-01:00"
			value, err := ConvertJSONValueDefault(t.Context(), text, literal.kind, types.New(types.T_time, 0, 3), nil)
			require.NoError(t, err)
			assert.Equal(t, "00:30:00.125", value.(types.Time).String2(3))

			target := types.New(types.T_datetime, 0, 6)
			for _, boundary := range []struct{ text, want string }{
				{"9999-12-31 22:59:59.999999-01:00", "9999-12-31 23:59:59.999999"},
				{"0001-01-01 01:00:00+01:00", "0001-01-01 00:00:00.000000"},
			} {
				value, err := ConvertJSONValueDefault(t.Context(), boundary.text, literal.kind, target, nil)
				require.NoError(t, err)
				assert.Equal(t, boundary.want, value.(types.Datetime).String2(6))
			}
			for _, text := range []string{"9999-12-31 23:30:00-01:00", "0001-01-01 00:59:59.999999+01:00"} {
				_, err = ConvertJSONValueDefault(t.Context(), text, literal.kind, target, nil)
				var diagnostic *moerr.Error
				if assert.ErrorAs(t, err, &diagnostic, text) {
					assert.EqualValues(t, moerr.ER_TRUNCATED_WRONG_VALUE, diagnostic.MySQLCode())
				}
			}
		})
	}
}

func TestJSONValueDateDefaultOffsets(t *testing.T) {
	target := types.T_date.ToType()
	for _, kind := range []string{"", "timestamp"} {
		for _, tc := range []struct{ text, want string }{
			{"2020-01-02 00:30:00+01:00", "2020-01-01"},
			{"2020-01-02 23:30:00.125-01:00", "2020-01-03"},
			{"9999-12-31 23:30:00-01:00", ""},
			{"0001-01-01 00:59:59.999999+01:00", ""},
			{"9999-12-31 22:59:59.999999-01:00", "9999-12-31"},
			{"0001-01-01 01:00:00+01:00", "0001-01-01"},
		} {
			t.Run(kind+"/"+tc.text, func(t *testing.T) {
				value, err := ConvertJSONValueDefault(t.Context(), tc.text, kind, target, nil)
				if tc.want == "" {
					var diagnostic *moerr.Error
					require.ErrorAs(t, err, &diagnostic)
					require.EqualValues(t, moerr.ER_TRUNCATED_WRONG_VALUE, diagnostic.MySQLCode())
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.want, value.(types.Date).String())
			})
		}
	}
}

func TestJSONValueDecimalDefaultLeadingZeros(t *testing.T) {
	for _, tc := range []struct {
		oid   types.T
		width int32
	}{
		{types.T_decimal64, 16},
		{types.T_decimal128, 38},
		{types.T_decimal256, 65},
	} {
		t.Run(tc.oid.String(), func(t *testing.T) {
			target := types.New(tc.oid, tc.width, 16)
			text := "-" + strings.Repeat("0", 80) + ".0000000000000001"
			value, err := ConvertJSONValueDefault(t.Context(), text, "", target, nil)
			require.NoError(t, err)
			decimal := value.(interface{ Format(int32) string })
			require.Equal(t, "-0.0000000000000001", decimal.Format(target.Scale))
			_, err = ConvertJSONValueDefault(t.Context(), text+"1", "", target, nil)
			var diagnostic *moerr.Error
			require.ErrorAs(t, err, &diagnostic)
			require.EqualValues(t, moerr.ER_DATA_OUT_OF_RANGE, diagnostic.MySQLCode())
		})
	}
}

func TestJSONValueMySQLPathMatches(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		doc, path string
		state     jsonValueState
		text      string
	}{
		{`[1]`, `$**[0]`, jsonValueOneValue, "1"},
		{`[1,1]`, `$**[0]`, jsonValueMultiple, ""},
		{`[null]`, `$**[0]`, jsonValueSQLNull, ""},
		{`[null,null]`, `$**[0]`, jsonValueMultiple, ""},
		{`{"😀":1}`, `$."\ud83d\ude00"`, jsonValueOneValue, "1"},
		{`{"a/b":2}`, `$."a\/b"`, jsonValueOneValue, "2"},
		{`{"á":3}`, `$.á`, jsonValueOneValue, "3"},
		{`{"Ⅳ":4}`, `$.Ⅳ`, jsonValueOneValue, "4"},
		{`{"a١":5}`, `$.a١`, jsonValueOneValue, "5"},
	} {
		t.Run(tc.doc+"/"+tc.path, func(t *testing.T) {
			path, err := ParseJSONValuePath(ctx, tc.path)
			require.NoError(t, err)
			for _, oid := range []types.T{types.T_varchar, types.T_json} {
				doc := []byte(tc.doc)
				if oid == types.T_json {
					bin, err := types.ParseSliceToByteJson(doc)
					require.NoError(t, err)
					doc, err = bin.Marshal()
					require.NoError(t, err)
				}
				matched := jsonValueExtractAtPath(t.Context(), doc, oid, path)
				require.Equal(t, tc.state, matched.state, "%s", oid)
				require.Equal(t, tc.text, matched.text)
			}
		})
	}
}

func TestJSONValuePathCancellationIsAHardError(t *testing.T) {
	path, err := ParseJSONValuePath(t.Context(), "$**.a")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	extracted := jsonValueExtractAtPath(ctx, []byte(`{"a":1}`), types.T_varchar, path)
	require.Equal(t, jsonValueHardError, extracted.state)
	require.ErrorIs(t, extracted.err, context.Canceled)
}

type jsonValueCancelAfterChecks struct {
	context.Context
	cancel context.CancelFunc
	checks int
}

func (ctx *jsonValueCancelAfterChecks) Err() error {
	ctx.checks--
	if ctx.checks == 0 {
		ctx.cancel()
	}
	return ctx.Context.Err()
}

func TestJSONValueTextCancellationBypassesOnError(t *testing.T) {
	path, err := ParseJSONValuePath(t.Context(), "$.x")
	require.NoError(t, err)
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	// After the extraction and parser entry checks, cancel before the
	// parser reaches the malformed suffix. No parse warning is applicable.
	ctx := &jsonValueCancelAfterChecks{Context: parent, cancel: cancel, checks: 3}
	doc := []byte("[" + strings.Repeat("0,", 1024) + "!]")
	extracted := jsonValueExtractAtPath(ctx, doc, types.T_varchar, path)
	require.Equal(t, jsonValueHardError, extracted.state)
	require.ErrorIs(t, extracted.err, context.Canceled)

	_, err = ConvertJSONValueDefault(ctx, "!", "", types.T_json.ToType(), nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestJSONValueMySQLInvalidPathsAndMissingColon(t *testing.T) {
	for _, tc := range []struct{ path, position string }{
		{`$.😀`, "6"},
		{`$.𠀀`, "6"},
		{`$.猫`, "5"},
		{`$.aꠧ`, "6"},
		{`$."\ud800"`, "10"},
		{`$."\udc00"`, "10"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			_, err := ParseJSONValuePath(context.Background(), tc.path)
			require.ErrorContains(t, err, "position "+tc.position+".")
		})
	}
	path, err := ParseJSONValuePath(context.Background(), "$")
	require.NoError(t, err)
	for _, tc := range []struct{ doc, position string }{
		{`{"a" 3}`, "5"},
		{`{"a"`, "4"},
		{`[{"a" 3}]`, "6"},
	} {
		t.Run(tc.doc, func(t *testing.T) {
			extracted := jsonValueExtractAtPath(t.Context(), []byte(tc.doc), types.T_varchar, path)
			require.Equal(t, jsonValueSourceParseError, extracted.state)
			require.ErrorContains(t, extracted.err, `Missing a colon after a name of object member." at position `+tc.position+".")
		})
	}
}

func TestJSONValueMalformedDocumentDiagnostics(t *testing.T) {
	for _, tc := range []struct{ doc, message string }{
		{`{"a":1e}`, `Miss exponent in number." at position 7.`},
		{`1e+`, `Miss exponent in number." at position 3.`},
		{`{"a":1.}`, `Miss fraction part in number." at position 7.`},
		{`1.`, `Miss fraction part in number." at position 2.`},
		{`"1e+`, `Missing a closing quotation mark in string." at position 4.`},
		{`{"a":"{`, `Missing a closing quotation mark in string." at position 7.`},
	} {
		t.Run(tc.doc, func(t *testing.T) {
			require.ErrorContains(t, jsonValueDocumentSyntaxError([]byte(tc.doc)), tc.message)
		})
	}
}

func TestJSONValueDocumentSurrogates(t *testing.T) {
	path, err := ParseJSONValuePath(t.Context(), "$")
	require.NoError(t, err)
	for _, tc := range []struct{ doc, position string }{
		{`"\uD800"`, "1"},
		{`"\uDC00"`, "1"},
		{`"\uD800\u0041"`, "1"},
		{`{"x": 1, "\uD800":2}`, "10"},
		{`{"x": [0, "abc\uDC00"]}`, "14"},
	} {
		t.Run(tc.doc, func(t *testing.T) {
			matched := jsonValueExtractAtPath(t.Context(), []byte(tc.doc), types.T_varchar, path)
			require.Equal(t, jsonValueSourceParseError, matched.state)
			require.True(t, moerr.IsMoErrCode(matched.err, moerr.ErrJSONValueInvalidDocument))
			require.ErrorContains(t, matched.err, `The surrogate pair in string is invalid." at position `+tc.position+".")
		})
	}
	for _, tc := range []struct{ doc, text string }{
		{`"\uD83D\uDE00"`, "😀"},
		{`"\\uD800"`, `\uD800`},
		{`"�"`, "�"},
	} {
		matched := jsonValueExtractAtPath(t.Context(), []byte(tc.doc), types.T_varchar, path)
		require.Equal(t, jsonValueOneValue, matched.state)
		require.Equal(t, tc.text, matched.text)
	}
	legacy, err := types.ParseStringToByteJson(`"\uD800"`)
	require.NoError(t, err)
	text, err := legacy.Unquote()
	require.NoError(t, err)
	require.Equal(t, "�", text)
}

func TestJSONValueTextAndScalarBoundaries(t *testing.T) {
	require.Equal(t, "abc", func() string {
		value, err := jsonValueText("abc", types.New(types.T_varchar, 3, 0))
		require.NoError(t, err)
		return value
	}())
	_, err := jsonValueText("abcd", types.New(types.T_varchar, 3, 0))
	require.Error(t, err)
	_, err = jsonValueText("abc", types.New(types.T_binary, 2, 0))
	require.Error(t, err)
	_, err = jsonValueText(string([]byte{0xff}), types.T_varchar.ToType())
	require.Error(t, err)
	// Byte length can exceed a character width even when the character count
	// fits. Conversely invalid short input must still fail UTF-8 validation.
	_, err = jsonValueText("éé", types.New(types.T_varchar, 2, 0))
	require.NoError(t, err)
	_, err = jsonValueText("ééa", types.New(types.T_varchar, 2, 0))
	require.Error(t, err)
	_, err = jsonValueText("é", types.New(types.T_binary, 1, 0))
	require.Error(t, err)
	_, err = jsonValueText(string([]byte{0xff}), types.New(types.T_varchar, 2, 0))
	require.Error(t, err)
	_, err = jsonValueText(strings.Repeat("猫", 512), types.New(types.T_varchar, 512, 0))
	require.NoError(t, err)
	_, err = jsonValueText(strings.Repeat("猫", 513), types.New(types.T_varchar, 512, 0))
	require.Error(t, err)

	composite := jsonValueTestExtracted(t, `{"a":1}`)
	_, err = jsonValueTemporalText(composite)
	require.Error(t, err)
	_, err = jsonValueNumericText(composite)
	require.Error(t, err)
}

func TestJSONValueResponseAndWarningBoundaries(t *testing.T) {
	empty := jsonValueExtracted{state: jsonValueEmpty}
	multiple := jsonValueExtracted{state: jsonValueMultiple}
	var nulls, defaults int
	var defaultWasEmpty bool
	appendNull := func() error {
		nulls++
		return nil
	}
	appendDefault := func(_ uint64, isEmpty bool) error {
		defaults++
		defaultWasEmpty = isEmpty
		return nil
	}
	require.NoError(t, jsonValueApplyResponse(empty, jsonValueNullResponse, 0, appendNull, appendDefault, context.Background()))
	require.NoError(t, jsonValueApplyResponse(empty, jsonValueDefaultResponse, 0, appendNull, appendDefault, context.Background()))
	require.True(t, defaultWasEmpty)
	require.NoError(t, jsonValueApplyResponse(multiple, jsonValueDefaultResponse, 0, appendNull, appendDefault, context.Background()))
	require.False(t, defaultWasEmpty)
	require.Equal(t, 1, nulls)
	require.Equal(t, 2, defaults)
	missingErr := jsonValueApplyResponse(empty, jsonValueErrorResponse, 0, appendNull, appendDefault, context.Background())
	require.True(t, moerr.IsMoErrCode(missingErr, moerr.ErrMissingJSONValue))
	multipleErr := jsonValueApplyResponse(multiple, jsonValueErrorResponse, 0, appendNull, appendDefault, context.Background())
	require.True(t, moerr.IsMoErrCode(multipleErr, moerr.ErrMultipleJSONValues))
	require.Error(t, jsonValueApplyResponse(empty, 99, 0, appendNull, appendDefault, context.Background()))

	require.NotNil(t, jsonValueContext(nil))
	ctx := context.WithValue(context.Background(), "json-value", "ctx")
	require.Same(t, ctx, jsonValueContext(&process.Process{Ctx: ctx}))

	session := &numericWarningSession{}
	proc := &process.Process{Session: session}
	appendJSONValueWarning(nil, errors.New("ignored"))
	appendJSONValueWarning(proc, errors.New("invalid json"))
	require.Len(t, session.warnings, 1)
	require.Equal(t, moerr.ER_INVALID_JSON_TEXT_IN_PARAM, session.warnings[0].code)
}

func TestDecodeJSONValueStoredRejectsShortInput(t *testing.T) {
	_, err := decodeJSONValueStored([]byte{byte(bytejson.TpCodeArray)})
	require.Error(t, err)
}

func TestJSONValueDecimalExponentBoundaries(t *testing.T) {
	target := types.New(types.T_decimal128, 30, 18)
	for _, input := range []string{"0e+1000001", "0e+99999999999999999999999", "1e-1000001"} {
		got, err := parseJSONValueDecimal128(jsonValueTestExtracted(t, `"`+input+`"`), target)
		require.NoError(t, err, input)
		require.Equal(t, types.Decimal128{}, got)
	}
	for _, input := range []string{"1e+1000001", "1e+99999999999999999999999", "1e+99999999999999999999999x"} {
		_, err := parseJSONValueDecimal128(jsonValueTestExtracted(t, `"`+input+`"`), target)
		require.Error(t, err, input)
	}
}
