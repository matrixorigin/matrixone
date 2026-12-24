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

func TestExplicitCastTemporalDecimalRange(t *testing.T) {
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, tc := range []struct {
			name   string
			source types.T
			input  string
			width  int32
			scale  int32
			want   string
		}{
			{"date overflow", types.T_date, "2024-01-02", 6, 2, "9999.99"},
			{"datetime overflow", types.T_datetime, "2024-01-02 03:04:05", 12, 2, "9999999999.99"},
			{"timestamp overflow", types.T_timestamp, "2024-01-02 03:04:05", 12, 2, "9999999999.99"},
			{"time overflow", types.T_time, "12:34:56", 5, 1, "9999.9"},
			{"negative time overflow", types.T_time, "-12:34:56", 5, 1, "-9999.9"},
			{"time final scale overflow", types.T_time, "12:34:56", 6, 2, "9999.99"},
			{"time source scale fits final scale", types.T_time, "12:34:56.123456", 8, 2, "123456.12"},
			{"time rounding overflow", types.T_time, "00:00:09.999999", 3, 2, "9.99"},
			{"negative time rounding overflow", types.T_time, "-00:00:09.999999", 3, 2, "-9.99"},
			{"time exact boundary", types.T_time, "00:00:09.990000", 3, 2, "9.99"},
			{"time rounding control", types.T_time, "00:00:09.994999", 3, 2, "9.99"},
			{"time zero integral width", types.T_time, "-00:00:01", 2, 2, "-0.99"},
			{"time wide target", types.T_time, "-12:34:56.123456", 18, 6, "-123456.123456"},
			{"date wide target", types.T_date, "2024-01-02", 10, 2, "20240102.00"},
			{"datetime wide target", types.T_datetime, "2024-01-02 03:04:05.123456", 18, 4, "20240102030405.1235"},
			{"timestamp session zone", types.T_timestamp, "2024-01-02 03:04:05.123456", 18, 4, "20240102110405.1235"},
			{"zero time", types.T_time, "00:00:00", 1, 1, "0.0"},
		} {
			t.Run(fmt.Sprintf("%s/%s", oid, tc.name), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				proc.GetSessionInfo().TimeZone = time.FixedZone("UTC+8", 8*60*60)
				nulls := []bool{false, true, true}
				var input FunctionTestInput
				switch tc.source {
				case types.T_date:
					v, err := types.ParseDateCast(tc.input)
					require.NoError(t, err)
					input = NewFunctionTestInput(tc.source.ToType(), []types.Date{v, v, v}, nulls)
				case types.T_datetime, types.T_timestamp:
					v, err := types.ParseDatetime(tc.input, 6)
					require.NoError(t, err)
					if tc.source == types.T_timestamp {
						ts := v.ToTimestamp(time.UTC)
						input = NewFunctionTestInput(types.New(tc.source, 0, 6), []types.Timestamp{ts, ts, ts}, nulls)
					} else {
						input = NewFunctionTestInput(types.New(tc.source, 0, 6), []types.Datetime{v, v, v}, nulls)
					}
				case types.T_time:
					v, err := types.ParseTime(tc.input, 6)
					require.NoError(t, err)
					input = NewFunctionTestInput(types.New(tc.source, 0, 6), []types.Time{v, v, v}, nulls)
				}
				target := types.New(oid, tc.width, tc.scale)
				fc := NewFunctionTestCase(proc, []FunctionTestInput{input, NewFunctionTestInput(target, emptyCastTargetValues(target), nil)},
					NewFunctionTestResult(target, false, nil, nil), NewExplicitCast)
				t.Cleanup(fc.Free)
				got, err := fc.DebugRun()
				require.NoError(t, err)
				require.Equal(t, tc.want, explicitCastDecimalTestValue(got, 0))
				require.True(t, got.IsNull(1))
				require.True(t, got.IsNull(2))
			})
		}
	}
}

func TestTemporalDecimalOverflowModes(t *testing.T) {
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, tc := range []struct {
			name string
			fn   executeLogicOfOverload
		}{
			{"implicit", NewCast},
			{"assignment", NewAssignCast},
			{"strict", NewStrictCast},
		} {
			t.Run(fmt.Sprintf("%s/%s", oid, tc.name), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				target := types.New(oid, 6, 2)
				fc := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.DateFromCalendar(2024, 1, 2)}, nil),
					NewFunctionTestInput(target, emptyCastTargetValues(target), nil),
				}, NewFunctionTestResult(target, true, nil, nil), tc.fn)
				t.Cleanup(fc.Free)
				_, err := fc.DebugRun()
				require.Error(t, err, "only explicit CAST may clamp a temporal range overflow")
			})
		}
	}
}

func TestWideTemporalDecimalDiagnostics(t *testing.T) {
	proc := testutil.NewProcess(t)
	sink := &numericWarningSession{}
	proc.WarningSink = sink
	dt, err := types.ParseDatetime("2026-10-28 01:02:03.555555", 6)
	require.NoError(t, err)
	input := NewFunctionTestInput(types.New(types.T_datetime, 0, 6), []types.Datetime{0, dt}, []bool{true, false})
	run := func(target types.Type, fn executeLogicOfOverload, want string) {
		t.Helper()
		fc := NewFunctionTestCase(proc, []FunctionTestInput{input, NewFunctionTestInput(target, emptyCastTargetValues(target), nil)},
			NewFunctionTestResult(target, false, nil, nil), fn)
		defer fc.Free()
		got, err := fc.DebugRun()
		require.NoError(t, err)
		require.True(t, got.IsNull(0))
		require.Equal(t, want, explicitCastDecimalTestValue(got, 1))
	}
	run(types.New(types.T_decimal128, 38, 4), NewAssignCast, "20261028010203.5556")
	run(types.New(types.T_decimal256, 50, 4), NewAssignCast, "20261028010203.5556")
	require.Empty(t, sink.warnings)
	run(types.New(types.T_decimal256, 39, 30), NewExplicitCast, "999999999.999999999999999999999999999999")
	require.Equal(t, []numericWarning{{1264, "Out of range value for column 'decimal' at row 2"}}, sink.warnings)
}

func TestPackedDatetimeDecimal128MatchesParser(t *testing.T) {
	// Keep the old text conversion as an independent oracle for width, scale,
	// rounding, overflow, zero values, and the exact public error text.
	values := append(make([]types.Datetime, 0, 77),
		types.ZeroDatetime, types.DatetimeEpoch, types.Datetime(-2))
	for _, input := range []string{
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
	} {
		value, err := types.ParseDatetime(input, 6)
		require.NoError(t, err)
		values = append(values, value)
	}
	// Deterministic calendar samples exercise every fractional scale without a
	// large fixture or dependence on the current date/time zone.
	rng := rand.New(rand.NewSource(1))
	for range 64 {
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
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestCastYearToBitRejectsOverflow(t *testing.T) {
	proc := testutil.NewProcess(t)
	bit10 := types.New(types.T_bit, 10, 0)
	tc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024}, nil),
		NewFunctionTestInput(bit10, []uint64{}, nil),
	}, NewFunctionTestResult(bit10, true, nil, nil), NewCast)
	ok, info := tc.RunAndFree()
	require.True(t, ok, info)
}

func TestTimeNumericArithmeticPreservesFractionAndMetadata(t *testing.T) {
	proc := testutil.NewProcess(t)
	timeType := types.T_time.ToTypeWithScale(3)
	decimal64Type := types.New(types.T_decimal64, 18, 3)
	decimal128Scale3Type := types.New(types.T_decimal128, 38, 3)
	decimal128Scale7Type := types.New(types.T_decimal128, 21, 7)

	timeSmall, err := types.ParseTime("00:00:00.001", 3)
	require.NoError(t, err)
	timeLarge, err := types.ParseTime("00:00:34.500", 3)
	require.NoError(t, err)
	wantSmall, err := types.ParseDecimal64("0.001", 18, 3)
	require.NoError(t, err)
	wantLarge, err := types.ParseDecimal64("34.500", 18, 3)
	require.NoError(t, err)

	castCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(timeType, []types.Time{timeSmall, timeLarge}, nil),
			NewFunctionTestInput(decimal64Type, []types.Decimal64{}, nil),
		},
		NewFunctionTestResult(decimal64Type, false, []types.Decimal64{wantSmall, wantLarge}, nil),
		NewCast,
	)
	succeed, info := castCase.RunAndFree()
	require.True(t, succeed, info)

	for _, tc := range []struct {
		name       string
		operator   string
		wantReturn types.Type
	}{
		{name: "multiply", operator: "*", wantReturn: types.New(types.T_decimal128, 38, 3)},
		{name: "divide", operator: "/", wantReturn: decimal128Scale7Type},
		{name: "modulo", operator: "%", wantReturn: types.New(types.T_decimal128, 19, 3)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := GetFunctionByName(proc.Ctx, tc.operator,
				[]types.Type{timeType, types.T_int64.ToType()})
			require.NoError(t, err)
			targets, needsCast := resolved.ShouldDoImplicitTypeCast()
			require.True(t, needsCast)
			wantTargets := []types.Type{
				types.New(types.T_decimal128, 19, 3),
				types.New(types.T_decimal128, 19, 0),
			}
			if tc.operator == "/" {
				wantTargets = []types.Type{
					types.New(types.T_decimal128, 17, 3),
					types.New(types.T_decimal128, 19, 0),
				}
			}
			require.Equal(t, wantTargets, targets)
			require.Equal(t, tc.wantReturn, resolved.GetReturnType())
		})
	}

	wantMultiplySmall, err := types.ParseDecimal128("0.010", 38, 3)
	require.NoError(t, err)
	wantMultiplyLarge, err := types.ParseDecimal128("345.000", 38, 3)
	require.NoError(t, err)
	decimalTen, err := types.ParseDecimal64("10", 18, 0)
	require.NoError(t, err)
	decimalFive, err := types.ParseDecimal64("5", 18, 0)
	require.NoError(t, err)
	multiplyCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(decimal64Type, []types.Decimal64{wantSmall, wantLarge}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{decimalTen, decimalTen}, nil),
		},
		NewFunctionTestResult(decimal128Scale3Type, false,
			[]types.Decimal128{wantMultiplySmall, wantMultiplyLarge}, nil),
		multiFn,
	)
	succeed, info = multiplyCase.RunAndFree()
	require.True(t, succeed, info)

	wantDivideSmall, err := types.ParseDecimal128("0.0001000", 21, 7)
	require.NoError(t, err)
	wantDivideLarge, err := types.ParseDecimal128("3.4500000", 21, 7)
	require.NoError(t, err)
	divideCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(decimal64Type, []types.Decimal64{wantSmall, wantLarge}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{decimalTen, decimalTen}, nil),
		},
		NewFunctionTestResult(decimal128Scale7Type, false,
			[]types.Decimal128{wantDivideSmall, wantDivideLarge}, nil),
		divFn,
	)
	succeed, info = divideCase.RunAndFree()
	require.True(t, succeed, info)

	wantModuloSmall, err := types.ParseDecimal64("0.001", 18, 3)
	require.NoError(t, err)
	wantModuloLarge, err := types.ParseDecimal64("4.500", 18, 3)
	require.NoError(t, err)
	moduloCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(decimal64Type, []types.Decimal64{wantSmall, wantLarge}, nil),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{decimalFive, decimalFive}, nil),
		},
		NewFunctionTestResult(decimal64Type, false,
			[]types.Decimal64{wantModuloSmall, wantModuloLarge}, nil),
		modFn,
	)
	succeed, info = moduloCase.RunAndFree()
	require.True(t, succeed, info)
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

func TestTemporalArithmeticWithApproximateSources(t *testing.T) {
	for _, temporal := range []types.T{types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_year} {
		for _, floating := range []types.T{types.T_float32, types.T_float64, types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob} {
			for _, inputs := range [][]types.Type{
				{temporal.ToTypeWithScale(6), floating.ToType()},
				{floating.ToType(), temporal.ToTypeWithScale(6)},
			} {
				for _, operator := range []string{"+", "-", "*", "%", "/", "div"} {
					resolved, err := GetFunctionByName(context.Background(), operator, inputs)
					require.NoError(t, err, "%s %v", operator, inputs)
					want := types.T_float64
					if operator == "div" {
						want = types.T_int64
					}
					require.Equal(t, want, resolved.retType.Oid)
					targets, cast := resolved.ShouldDoImplicitTypeCast()
					require.True(t, cast)
					require.Equal(t, []types.Type{types.T_float64.ToType(), types.T_float64.ToType()}, targets)
				}
			}
		}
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
		{name: "date to decimal256", source: types.T_date, target: types.T_decimal256},
		{name: "time to decimal256", source: types.T_time, target: types.T_decimal256},
		{name: "year to decimal256", source: types.T_year, target: types.T_decimal256},
		{name: "datetime to decimal256", source: types.T_datetime, target: types.T_decimal256},
		{name: "timestamp to decimal256", source: types.T_timestamp, target: types.T_decimal256},
		{name: "json to decimal256", source: types.T_json, target: types.T_decimal256},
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
			succeed, info := fcTC.RunAndFree()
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
			succeed, info := fcTC.RunAndFree()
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
	succeed, info := tc.RunAndFree()
	require.True(t, succeed, info)
}

func TestTimestampToTimeCastUsesSessionTimeZone(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("+08:00", 8*60*60)

	datetimeValue, err := types.ParseDatetime("2024-01-02 03:04:05.654321", 6)
	require.NoError(t, err)
	timestampValue := datetimeValue.ToTimestamp(time.UTC)
	expectedTime, err := types.ParseTime("11:04:05.654321", 6)
	require.NoError(t, err)

	require.True(t, IfTypeCastSupported(types.T_timestamp, types.T_time))
	_, err = GetFunctionByName(context.Background(), "cast", []types.Type{
		types.T_timestamp.ToTypeWithScale(6), types.T_time.ToTypeWithScale(6),
	})
	require.NoError(t, err)

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{timestampValue, 0}, []bool{false, true}),
			NewFunctionTestInput(types.T_time.ToTypeWithScale(6), []types.Time{}, nil),
		},
		NewFunctionTestResult(types.T_time.ToTypeWithScale(6), false, []types.Time{expectedTime, 0}, []bool{false, true}),
		NewCast,
	)
	succeed, info := tc.RunAndFree()
	require.True(t, succeed, info)
}

func TestTimestampToTimeCastUsesTargetScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	datetimeValue, err := types.ParseDatetime("2024-01-02 03:04:05.654321", 6)
	require.NoError(t, err)
	timestampValue := datetimeValue.ToTimestamp(time.UTC)
	expectedTime, err := types.ParseTime("03:04:05.654", 3)
	require.NoError(t, err)

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{timestampValue}, nil),
			NewFunctionTestInput(types.T_time.ToTypeWithScale(3), []types.Time{}, nil),
		},
		NewFunctionTestResult(types.T_time.ToTypeWithScale(3), false, []types.Time{expectedTime}, nil),
		NewCast,
	)
	succeed, info := tc.RunAndFree()
	require.True(t, succeed, info)
}

func TestTimestampToTimeCastUsesCivilClockForTomorrow(t *testing.T) {
	tomorrow := types.Today(time.UTC) + 1
	year, month, day, _ := tomorrow.Calendar(true)
	tomorrowDatetime := types.DatetimeFromClock(year, month, day, 3, 4, 5, 654321)
	tomorrowTimestamp := tomorrowDatetime.ToTimestamp(time.UTC)
	expectedTomorrowTime, err := types.ParseTime("03:04:05.654321", 6)
	require.NoError(t, err)

	today := types.Today(time.UTC)
	year, month, day, _ = today.Calendar(true)
	utcLateDatetime := types.DatetimeFromClock(year, month, day, 20, 4, 5, 654321)
	timezoneBoundaryTimestamp := utcLateDatetime.ToTimestamp(time.UTC)
	expectedBoundaryTime, err := types.ParseTime("04:04:05.654321", 6)
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		zone      *time.Location
		timestamp types.Timestamp
		want      types.Time
	}{
		{
			name:      "utc tomorrow keeps clock under 24 hours",
			zone:      time.UTC,
			timestamp: tomorrowTimestamp,
			want:      expectedTomorrowTime,
		},
		{
			name:      "positive offset crossing date boundary keeps local clock",
			zone:      time.FixedZone("+08:00", 8*60*60),
			timestamp: timezoneBoundaryTimestamp,
			want:      expectedBoundaryTime,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.GetSessionInfo().TimeZone = tc.zone

			testCase := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{tc.timestamp}, nil),
					NewFunctionTestInput(types.T_time.ToTypeWithScale(6), []types.Time{}, nil),
				},
				NewFunctionTestResult(types.T_time.ToTypeWithScale(6), false, []types.Time{tc.want}, nil),
				NewCast,
			)
			succeed, info := testCase.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestTimestampToTimeCastZeroTimestamp(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{types.ZeroTimestamp}, nil),
			NewFunctionTestInput(types.T_time.ToTypeWithScale(6), []types.Time{}, nil),
		},
		NewFunctionTestResult(types.T_time.ToTypeWithScale(6), false, []types.Time{0}, nil),
		NewCast,
	)
	succeed, info := tc.RunAndFree()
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
			succeed, info := fcTC.RunAndFree()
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
	yearBitType := types.New(types.T_bit, 11, 0)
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
			name: "year to bit uses numeric value and propagates null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024, 0}, nulls),
				NewFunctionTestInput(yearBitType, []uint64{}, nil),
			},
			expect: NewFunctionTestResult(yearBitType, false, []uint64{2024, 0}, nulls),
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
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}
