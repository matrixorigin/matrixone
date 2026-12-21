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
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPackedDatetimeDecimal128MatchesParser(t *testing.T) {
	// Keep the old text conversion as an independent oracle for width, scale,
	// rounding, overflow, zero values, and the exact public error text.
	inputs := []string{
		"0001-01-01 00:00:00.000001",
		"1000-01-01 00:59:05.000000",
		"2024-01-02 03:04:05.000001",
		"2024-01-02 03:04:05.123456",
		"2024-01-02 03:04:05.499949",
		"2024-01-02 03:04:05.499950",
		"2024-01-02 03:04:05.499999",
		"2024-01-02 03:04:05.500000",
		"2024-01-02 03:04:05.999999",
		"9999-12-31 23:59:59.999999",
	}
	const randomSamples = 64
	values := make([]types.Datetime, 0, 3+len(inputs)+randomSamples)
	values = append(values, types.ZeroDatetime, types.DatetimeEpoch, types.Datetime(-2))
	for _, input := range inputs {
		value, err := types.ParseDatetime(input, 6)
		require.NoError(t, err)
		values = append(values, value)
	}
	// Deterministic calendar samples exercise every fractional scale without a
	// large fixture or dependence on the current date/time zone.
	rng := rand.New(rand.NewSource(1))
	for range randomSamples {
		values = append(values, types.DatetimeFromClock(int32(rng.Intn(9999)+1),
			uint8(rng.Intn(12)+1), uint8(rng.Intn(28)+1),
			uint8(rng.Intn(24)), uint8(rng.Intn(60)), uint8(rng.Intn(60)), uint32(rng.Intn(1000000))))
	}
	for _, value := range values {
		text := fmt.Sprintf("%d.%06d", packedDatetimeInt64(value), value.MicroSec())
		for _, width := range []int32{0, 1, 11, 13, 14, 18, 20, 26, 38, 40} {
			for scale := int32(-1); scale <= 39; scale++ {
				typ := types.New(types.T_decimal128, width, scale)
				want, wantErr := types.ParseDecimal128(text, width, scale)
				got, gotErr := packedDatetimeDecimal128(value, typ)
				if wantErr != nil {
					require.EqualError(t, gotErr, wantErr.Error(), "value=%s width=%d scale=%d", text, width, scale)
				} else {
					require.NoError(t, gotErr, "value=%s width=%d scale=%d", text, width, scale)
					require.Equal(t, want, got, "value=%s width=%d scale=%d", text, width, scale)
				}
			}
		}
	}
}

func TestPackedDatetimeDecimalRoundingControls(t *testing.T) {
	for _, tc := range []struct {
		input string
		scale int32
		want  string
	}{
		{"2024-01-02 03:04:05.499950", 0, "20240102030405"},
		{"2024-01-02 03:04:05.500000", 0, "20240102030406"},
		{"2024-01-02 03:04:05.123456", 4, "20240102030405.1235"},
		{"9999-12-31 23:59:59.999999", 0, "99991231235960"},
	} {
		value, err := types.ParseDatetime(tc.input, 6)
		require.NoError(t, err)
		got, err := packedDatetimeDecimal128(value, types.New(types.T_decimal128, 38, tc.scale))
		require.NoError(t, err)
		require.Equal(t, tc.want, got.Format(tc.scale))
	}
	// Decimal64 parses only 18 significant digits before target-scale rounding.
	// Its existing double-rounding behavior must not be changed by this fast path.
	value, err := types.ParseDatetime("2024-01-02 03:04:05.499950", 6)
	require.NoError(t, err)
	got, err := packedDatetimeDecimal64(value, types.New(types.T_decimal64, 18, 0))
	require.NoError(t, err)
	require.Equal(t, "20240102030406", got.Format(0))
}

func BenchmarkPackedDatetimeDecimal128(b *testing.B) {
	value, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(b, err)
	for _, scale := range []int32{0, 4, 6, 18} {
		typ := types.New(types.T_decimal128, 38, scale)
		for _, impl := range []struct {
			name string
			cast func(types.Datetime, types.Type) (types.Decimal128, error)
		}{
			{"arithmetic", packedDatetimeDecimal128},
			{"text_parser", func(v types.Datetime, toType types.Type) (types.Decimal128, error) {
				return types.ParseDecimal128(fmt.Sprintf("%d.%06d", packedDatetimeInt64(v), v.MicroSec()), toType.Width, toType.Scale)
			}},
		} {
			b.Run(fmt.Sprintf("scale_%d/%s", scale, impl.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, err := impl.cast(value, typ)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestCastTemporalNumericUsesMysqlPackedValue(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	dateValue := types.DateFromCalendar(2024, 1, 2)
	datetimeValue, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	timestampValue := datetimeValue.ToTimestamp(time.UTC)
	dateDecimal, err := types.ParseDecimal128("20240102", 20, 0)
	require.NoError(t, err)
	dateDecimal64, err := types.ParseDecimal64("20240102.000000", 14, 6)
	require.NoError(t, err)
	datetimeDecimal, err := types.ParseDecimal128("20240102030405.123456", 20, 6)
	require.NoError(t, err)
	yearDecimal, err := types.ParseDecimal128("2024", 20, 0)
	require.NoError(t, err)
	yearDecimal64, err := types.ParseDecimal64("2024", 4, 0)
	require.NoError(t, err)

	testCases := []tcTemp{
		{
			info: "date to signed uses YYYYMMDD",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{dateValue}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{}, nil),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20240102}, nil),
		},
		{
			info: "date to decimal uses YYYYMMDD",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{dateValue}, nil),
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 0), []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 20, 0), false, []types.Decimal128{dateDecimal}, nil),
		},
		{
			info: "date to decimal64 preserves target scale",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{dateValue}, nil),
				NewFunctionTestInput(types.New(types.T_decimal64, 14, 6), []types.Decimal64{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal64, 14, 6), false, []types.Decimal64{dateDecimal64}, nil),
		},
		{
			info: "datetime to signed uses YYYYMMDDHHMMSS",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{datetimeValue}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{}, nil),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20240102030405}, nil),
		},
		{
			info: "datetime to decimal preserves fractional seconds",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{datetimeValue}, nil),
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 20, 6), false, []types.Decimal128{datetimeDecimal}, nil),
		},
		{
			info: "timestamp to signed uses session time zone calendar value",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{timestampValue}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{}, nil),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{20240102030405}, nil),
		},
		{
			info: "timestamp to decimal preserves fractional seconds in session time zone",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{timestampValue}, nil),
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 20, 6), false, []types.Decimal128{datetimeDecimal}, nil),
		},
		{
			info: "year to decimal uses year value",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024}, nil),
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 0), []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 20, 0), false, []types.Decimal128{yearDecimal}, nil),
		},
		{
			info: "year to decimal64 uses year value",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024}, nil),
				NewFunctionTestInput(types.New(types.T_decimal64, 4, 0), []types.Decimal64{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal64, 4, 0), false, []types.Decimal64{yearDecimal64}, nil),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.info, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, NewCast)
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestTemporalNumericTypeCheckUsesDecimal128ForDateTimeAndTimestamp(t *testing.T) {
	for _, tc := range []struct {
		name  string
		left  types.Type
		right types.Type
		want  types.T
	}{
		{
			name:  "datetime plus int uses decimal128",
			left:  types.T_datetime.ToTypeWithScale(6),
			right: types.T_int64.ToType(),
			want:  types.T_decimal128,
		},
		{
			name:  "timestamp plus int uses decimal128",
			left:  types.T_timestamp.ToTypeWithScale(6),
			right: types.T_int64.ToType(),
			want:  types.T_decimal128,
		},
		{
			name:  "time plus int stays decimal64",
			left:  types.T_time.ToType(),
			right: types.T_int64.ToType(),
			want:  types.T_decimal64,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			has, left, right := fixedTypeCastRule1(tc.left, tc.right)
			require.True(t, has)
			require.Equal(t, tc.want, left.Oid)
			require.Equal(t, tc.want, right.Oid)
			if tc.left.Oid.IsDateRelate() && tc.left.Scale > 0 {
				require.Equal(t, tc.left.Scale, left.Scale)
			}
		})
	}
}

func TestTemporalNumericCastOverloadSupportsDateAndYearDecimal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source types.T
		target types.T
	}{
		{name: "date to decimal64", source: types.T_date, target: types.T_decimal64},
		{name: "date to decimal128", source: types.T_date, target: types.T_decimal128},
		{name: "year to decimal64", source: types.T_year, target: types.T_decimal64},
		{name: "year to decimal128", source: types.T_year, target: types.T_decimal128},
		{name: "decimal64 to datetime", source: types.T_decimal64, target: types.T_datetime},
		{name: "decimal128 to datetime", source: types.T_decimal128, target: types.T_datetime},
		{name: "decimal64 to timestamp", source: types.T_decimal64, target: types.T_timestamp},
		{name: "decimal128 to timestamp", source: types.T_decimal128, target: types.T_timestamp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, IfTypeCastSupported(tc.source, tc.target))
			_, err := GetFunctionByName(context.Background(), "cast", []types.Type{
				tc.source.ToType(), tc.target.ToType(),
			})
			require.NoError(t, err)
		})
	}
}

func TestCastDecimalPackedDatetimeToDatetime(t *testing.T) {
	proc := testutil.NewProcess(t)

	packed64, err := types.ParseDecimal64("20220102000101", 14, 0)
	require.NoError(t, err)
	packed128, err := types.ParseDecimal128("20240102030405.123456", 20, 6)
	require.NoError(t, err)
	expected64, err := types.ParseDatetime("2022-01-02 00:01:01", 0)
	require.NoError(t, err)
	expected128, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "decimal64 packed datetime",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_decimal64, 14, 0), []types.Decimal64{packed64}, nil),
				NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{}, nil),
			},
			expect: NewFunctionTestResult(types.T_datetime.ToType(), false, []types.Datetime{expected64}, nil),
		},
		{
			name: "decimal128 packed datetime preserves fractional seconds",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{packed128}, nil),
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{}, nil),
			},
			expect: NewFunctionTestResult(types.T_datetime.ToTypeWithScale(6), false, []types.Datetime{expected128}, nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, NewCast)
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestCastDecimalPackedDatetimeToTimestamp(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	packed64, err := types.ParseDecimal64("20220102000101", 14, 0)
	require.NoError(t, err)
	packed128, err := types.ParseDecimal128("20240102030405.123456", 20, 6)
	require.NoError(t, err)
	expected64, err := types.ParseTimestamp(time.UTC, "2022-01-02 00:01:01", 0)
	require.NoError(t, err)
	expected128, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "decimal64 packed datetime",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_decimal64, 14, 0), []types.Decimal64{packed64}, nil),
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{}, nil),
			},
			expect: NewFunctionTestResult(types.T_timestamp.ToType(), false, []types.Timestamp{expected64}, nil),
		},
		{
			name: "decimal128 packed datetime preserves fractional seconds",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{packed128}, nil),
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{}, nil),
			},
			expect: NewFunctionTestResult(types.T_timestamp.ToTypeWithScale(6), false, []types.Timestamp{expected128}, nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, NewCast)
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestTimestampNumericCastUsesSessionTimeZone(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("+08:00", 8*60*60)

	datetimeValue, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	timestampValue := datetimeValue.ToTimestamp(time.UTC)
	expected, err := types.ParseDecimal128("20240102110405.123456", 20, 6)
	require.NoError(t, err)

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{timestampValue}, nil),
			NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{}, nil),
		},
		NewFunctionTestResult(types.New(types.T_decimal128, 20, 6), false, []types.Decimal128{expected}, nil),
		NewCast,
	)
	succeed, info := tc.Run()
	require.True(t, succeed, info)
}

func TestTemporalNumericCastRejectsPackedValueOutsideInt32(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	datetimeValue, err := types.ParseDatetime("2024-01-02 03:04:05", 0)
	require.NoError(t, err)
	timestampValue := datetimeValue.ToTimestamp(time.UTC)

	for _, tc := range []struct {
		name  string
		input FunctionTestInput
	}{
		{
			name:  "datetime",
			input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{datetimeValue}, nil),
		},
		{
			name:  "timestamp",
			input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{timestampValue}, nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					tc.input,
					NewFunctionTestInput(types.T_int32.ToType(), []int32{}, nil),
				},
				NewFunctionTestResult(types.T_int32.ToType(), true, nil, nil),
				NewCast,
			)
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestTemporalNumericCastDecimalAndNulls(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	dateValue := types.DateFromCalendar(2024, 1, 2)
	datetimeValue, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	timestampValue := datetimeValue.ToTimestamp(time.UTC)
	dateDecimal64, err := types.ParseDecimal64("20240102.000000", 14, 6)
	require.NoError(t, err)
	datetimeDecimal64, err := types.ParseDecimal64("20240102030405.1235", 18, 4)
	require.NoError(t, err)
	yearDecimal64, err := types.ParseDecimal64("2024", 4, 0)
	require.NoError(t, err)
	packed64, err := types.ParseDecimal64("20220102000101", 14, 0)
	require.NoError(t, err)
	dateDecimal128, err := types.ParseDecimal128("20240102", 20, 0)
	require.NoError(t, err)
	datetimeDecimal128, err := types.ParseDecimal128("20240102030405.123456", 20, 6)
	require.NoError(t, err)
	yearDecimal128, err := types.ParseDecimal128("2024", 20, 0)
	require.NoError(t, err)
	packed128, err := types.ParseDecimal128("20220102000101.123456", 20, 6)
	require.NoError(t, err)
	expectedDatetime, err := types.ParseDatetime("2022-01-02 00:01:01", 0)
	require.NoError(t, err)
	expectedTimestamp, err := types.ParseTimestamp(time.UTC, "2022-01-02 00:01:01", 0)
	require.NoError(t, err)
	expectedDatetime128, err := types.ParseDatetime("2022-01-02 00:01:01.123456", 6)
	require.NoError(t, err)
	expectedTimestamp128, err := types.ParseTimestamp(time.UTC, "2022-01-02 00:01:01.123456", 6)
	require.NoError(t, err)

	dateType := types.New(types.T_decimal64, 14, 6)
	datetimeType := types.New(types.T_decimal64, 18, 4)
	yearType := types.New(types.T_decimal64, 4, 0)
	dateType128 := types.New(types.T_decimal128, 20, 0)
	datetimeType128 := types.New(types.T_decimal128, 20, 6)
	yearType128 := types.New(types.T_decimal128, 20, 0)
	datetimeOutType := types.T_datetime.ToTypeWithScale(6)
	timestampOutType := types.T_timestamp.ToTypeWithScale(6)
	nulls := []bool{false, true}

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "date to decimal64 propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{dateValue, 0}, nulls),
				NewFunctionTestInput(dateType, []types.Decimal64{}, nil),
			},
			expect: NewFunctionTestResult(dateType, false, []types.Decimal64{dateDecimal64, 0}, nulls),
		},
		{
			name: "date to decimal128 propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{dateValue, 0}, nulls),
				NewFunctionTestInput(dateType128, []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(dateType128, false, []types.Decimal128{dateDecimal128, {}}, nulls),
		},
		{
			name: "datetime to decimal64 uses target fractional scale",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetimeValue, 0}, nulls),
				NewFunctionTestInput(datetimeType, []types.Decimal64{}, nil),
			},
			expect: NewFunctionTestResult(datetimeType, false, []types.Decimal64{datetimeDecimal64, 0}, nulls),
		},
		{
			name: "datetime to decimal128 propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetimeValue, 0}, nulls),
				NewFunctionTestInput(datetimeType128, []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(datetimeType128, false, []types.Decimal128{datetimeDecimal128, {}}, nulls),
		},
		{
			name: "timestamp to decimal64 uses target fractional scale",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{timestampValue, 0}, nulls),
				NewFunctionTestInput(datetimeType, []types.Decimal64{}, nil),
			},
			expect: NewFunctionTestResult(datetimeType, false, []types.Decimal64{datetimeDecimal64, 0}, nulls),
		},
		{
			name: "timestamp to decimal128 propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{timestampValue, 0}, nulls),
				NewFunctionTestInput(datetimeType128, []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(datetimeType128, false, []types.Decimal128{datetimeDecimal128, {}}, nulls),
		},
		{
			name: "year to decimal64 propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024, 0}, nulls),
				NewFunctionTestInput(yearType, []types.Decimal64{}, nil),
			},
			expect: NewFunctionTestResult(yearType, false, []types.Decimal64{yearDecimal64, 0}, nulls),
		},
		{
			name: "year to decimal128 propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024, 0}, nulls),
				NewFunctionTestInput(yearType128, []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(yearType128, false, []types.Decimal128{yearDecimal128, {}}, nulls),
		},
		{
			name: "decimal64 to datetime propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_decimal64, 14, 0), []types.Decimal64{packed64, 0}, nulls),
				NewFunctionTestInput(datetimeOutType, []types.Datetime{}, nil),
			},
			expect: NewFunctionTestResult(datetimeOutType, false, []types.Datetime{expectedDatetime, 0}, nulls),
		},
		{
			name: "decimal64 to timestamp propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.New(types.T_decimal64, 14, 0), []types.Decimal64{packed64, 0}, nulls),
				NewFunctionTestInput(timestampOutType, []types.Timestamp{}, nil),
			},
			expect: NewFunctionTestResult(timestampOutType, false, []types.Timestamp{expectedTimestamp, 0}, nulls),
		},
		{
			name: "decimal128 to datetime propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(datetimeType128, []types.Decimal128{packed128, {}}, nulls),
				NewFunctionTestInput(datetimeOutType, []types.Datetime{}, nil),
			},
			expect: NewFunctionTestResult(datetimeOutType, false, []types.Datetime{expectedDatetime128, 0}, nulls),
		},
		{
			name: "decimal128 to timestamp propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(datetimeType128, []types.Decimal128{packed128, {}}, nulls),
				NewFunctionTestInput(timestampOutType, []types.Timestamp{}, nil),
			},
			expect: NewFunctionTestResult(timestampOutType, false, []types.Timestamp{expectedTimestamp128, 0}, nulls),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, NewCast)
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}
