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

package types

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestTimeToDateSignedOffset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The synthetic clock starts at midnight UTC on 2000-01-01.
		require.Equal(t, DateFromCalendar(1999, 12, 31), Time(-1).ToDate())
		require.Equal(t, DateFromCalendar(2000, 1, 1), TimeFromClock(false, 23, 59, 59, 999999).ToDate())
		require.Equal(t, DateFromCalendar(2000, 1, 3), TimeFromClock(false, 50, 0, 0, 0).ToDate())
	})
}

func TestTimeToDecimalPreservesRangeError(t *testing.T) {
	for _, negative := range []bool{false, true} {
		value := TimeFromClock(negative, 12, 34, 56, 123456)
		for _, target := range []struct{ width, scale int32 }{{5, 1}, {8, 6}, {18, 6}} {
			text := value.NumericString(target.scale)
			want64, wantErr64 := ParseDecimal64(text, target.width, target.scale)
			got64, err64 := value.ToDecimal64(context.Background(), target.width, target.scale)
			want128, wantErr128 := ParseDecimal128(text, target.width, target.scale)
			got128, err128 := value.ToDecimal128(context.Background(), target.width, target.scale)
			if wantErr64 != nil {
				require.EqualError(t, err64, wantErr64.Error())
				require.False(t, moerr.IsMoErrCode(err64, moerr.ErrInternal))
			} else {
				require.NoError(t, err64)
				require.Equal(t, want64, got64)
			}
			if wantErr128 != nil {
				require.EqualError(t, err128, wantErr128.Error())
				require.False(t, moerr.IsMoErrCode(err128, moerr.ErrInternal))
			} else {
				require.NoError(t, err128)
				require.Equal(t, want128, got128)
			}
		}
	}
}

func TestTime_StringAndString2(t *testing.T) {
	testCases := []struct {
		name       string
		input      Time
		strExpect  string
		str2Expect string
		scale      int32
	}{
		{
			name: "TestString-NoPrecision",
			// 11:22:33
			input:      TimeFromClock(false, 11, 22, 33, 0),
			strExpect:  "11:22:33",
			str2Expect: "11:22:33",
			scale:      0,
		},
		{
			name: "TestString-Precision",
			// 11:22:33.123
			input:      TimeFromClock(false, 11, 22, 33, 123000),
			strExpect:  "11:22:33",
			str2Expect: "11:22:33.12300",
			scale:      5,
		},
		{
			name: "TestString-ShortterPrecision",
			// 11:22:33.123
			input:      TimeFromClock(false, 11, 22, 33, 123000),
			strExpect:  "11:22:33",
			str2Expect: "11:22:33.12",
			scale:      2,
		},
		{
			name: "TestString-Minus",
			// 11:22:33.125000
			input:      TimeFromClock(true, 11, 22, 33, 125000),
			strExpect:  "-11:22:33",
			str2Expect: "-11:22:33.12",
			scale:      2,
		},
	}

	for _, c := range testCases {
		t.Run(c.name, func(t *testing.T) {
			// only 1 input
			strActual := c.input.String()
			require.Equal(t, strActual, c.strExpect)
			str2Actual := c.input.String2(c.scale)
			require.Equal(t, str2Actual, c.str2Expect)
		})
	}
}

func TestMySQLTimeRange(t *testing.T) {
	columnMax := TimeFromClock(false, 838, 59, 59, 0)
	functionMax := columnMax
	require.Equal(t, columnMax, MySQLTimeMax)
	require.Equal(t, functionMax, MySQLTimeFunctionMax)
	require.True(t, IsMySQLTime(columnMax))
	require.True(t, IsMySQLTime(-columnMax))
	require.False(t, IsMySQLTime(columnMax+1))
	require.False(t, IsMySQLTime(-columnMax-1))
	require.Equal(t, columnMax, ClampMySQLTime(functionMax))
	require.Equal(t, -columnMax, ClampMySQLTime(-functionMax))
	require.Equal(t, columnMax, MySQLTimeMaxForScale(0))
	require.Equal(t, columnMax, MySQLTimeMaxForScale(3))
	require.Equal(t, columnMax, MySQLTimeMaxForScale(6))
	require.Equal(t, columnMax, ClampMySQLTimeForScale(functionMax, 6))

	require.True(t, IsMySQLTimeFunctionResult(functionMax))
	require.True(t, IsMySQLTimeFunctionResult(-functionMax))
	require.False(t, IsMySQLTimeFunctionResult(functionMax+1))
	require.False(t, IsMySQLTimeFunctionResult(-functionMax-1))
	require.Equal(t, functionMax, ClampMySQLTimeFunctionForScale(functionMax+1, 6))
	require.Equal(t, -functionMax, ClampMySQLTimeFunctionForScale(-functionMax-1, 6))
	require.Equal(t, columnMax, MySQLTimeFunctionMaxForScale(0))
	require.Equal(t, columnMax, MySQLTimeFunctionMaxForScale(1))
	require.Equal(t, columnMax, MySQLTimeFunctionMaxForScale(3))
	require.Equal(t, functionMax, MySQLTimeFunctionMaxForScale(6))
}

func TestIsTimeStringOutOfInternalRange(t *testing.T) {
	for _, test := range []struct {
		value    string
		negative bool
		outside  bool
	}{
		{value: "2562047788:00:00", outside: true},
		{value: "-2562047788:00:00.000001", negative: true, outside: true},
		{value: "25620477880000", outside: true},
		{value: "-25620477880000.000001", negative: true, outside: true},
		{value: "2562047787:59:59", outside: false},
		{value: "25620477875959", outside: false},
		{value: "2562047788:60:00", outside: false},
		{value: "25620477886000", outside: false},
		{value: "not-a-time", outside: false},
	} {
		t.Run(test.value, func(t *testing.T) {
			negative, outside := IsTimeStringOutOfInternalRange(test.value, 6)
			require.Equal(t, test.negative, negative)
			require.Equal(t, test.outside, outside)
		})
	}

	// A target TIME(0) rounds this otherwise internal endpoint into the next
	// hour, so range classification must use the destination scale as well.
	negative, outside := IsTimeStringOutOfInternalRange("25620477875959.999999", 0)
	require.False(t, negative)
	require.True(t, outside)
}

func TestParseTimePreservesInvalidInputError(t *testing.T) {
	_, err := ParseTime("2562047788:00:00", 6)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
}

func TestTime_ParseTimeFromString(t *testing.T) {
	testCases := []struct {
		name     string
		inputStr string
		expected Time
		scale    int32
		isErr    bool
	}{
		// ==================== Date format: yyyy-mm-dd hh:mm:ss(.msec) ====================
		{
			name: "TestParse-NoPrecision",
			// 11:22:33
			inputStr: "2022-12-12 11:22:33",
			expected: TimeFromClock(false, 11, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-Precision01",
			// 11:22:33
			inputStr: "2022-12-12 11:22:33.1234",
			expected: TimeFromClock(false, 11, 22, 33, 123000),
			scale:    3,
			isErr:    false,
		},
		{
			name: "TestParse-Precision02",
			// 11:22:33
			inputStr: "2022-12-12 11:22:33.1235",
			expected: TimeFromClock(false, 11, 22, 33, 124000),
			scale:    3,
			isErr:    false,
		},
		{
			name: "TestParse-DateError",
			// invalid datetime
			inputStr: "2022-12-33 11:22:33",
			isErr:    true,
		},
		// ==================== Date format: yyyymmddhhmmss(.msec) ====================
		{
			name: "TestParse2-NoPrecision",
			// 11:22:33
			inputStr: "20221212112233",
			expected: TimeFromClock(false, 2022121211, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse2-Precision01",
			// 11:22:33
			inputStr: "20221212112233.1234",
			expected: TimeFromClock(false, 2022121211, 22, 33, 123000),
			scale:    3,
			isErr:    false,
		},
		{
			name: "TestParse2-Precision02",
			// 11:22:33
			inputStr: "20221212112233.1235",
			expected: TimeFromClock(false, 2022121211, 22, 33, 124000),
			scale:    3,
			isErr:    false,
		},
		// ==================== Time format: hh:mm:ss(.msec) ====================
		{
			name: "TestParse3-NoPrecision",
			// 11:22:33
			inputStr: "11:22:33",
			expected: TimeFromClock(false, 11, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse3-NoPrecision2",
			// 11:22:33
			inputStr: "555:22:33",
			expected: TimeFromClock(false, 555, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse3-NoPrecision2",
			// 11:22:33
			inputStr: "-555:22:33",
			expected: TimeFromClock(true, 555, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse3-Precision",
			// 11:22:33
			inputStr: "11:22:33.1234",
			expected: TimeFromClock(false, 11, 22, 33, 123000),
			scale:    3,
			isErr:    false,
		},
		// ==================== Time format with days: d hh:mm:ss(.msec) ====================
		{
			name:     "TestParse-DaysFormat-NoPrecision",
			inputStr: "1 1:1:1",
			expected: TimeFromClock(false, 25, 1, 1, 0), // 1 day + 1 hour = 25 hours
			scale:    0,
			isErr:    false,
		},
		{
			name:     "TestParse-DaysFormat-WithMicroseconds",
			inputStr: "1 1:1:1.000002",
			expected: TimeFromClock(false, 25, 1, 1, 2), // 1 day + 1 hour + 2 microseconds
			scale:    6,
			isErr:    false,
		},
		{
			name:     "TestParse-DaysFormat-WithMilliseconds",
			inputStr: "2 12:30:45.123456",
			expected: TimeFromClock(false, 60, 30, 45, 123456), // 2 days + 12 hours = 60 hours
			scale:    6,
			isErr:    false,
		},
		{
			name: "TestParse3-Precision",
			// 11:22:33
			inputStr: "11:22:33.1235",
			expected: TimeFromClock(false, 11, 22, 33, 124000),
			scale:    3,
			isErr:    false,
		},
		// ==================== Time format: hhmmss(.msec) ====================
		{
			name: "TestParse4-NoPrecision01",
			// 11:22:33
			inputStr: "1",
			expected: TimeFromClock(false, 0, 0, 1, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse4-NoPrecision02",
			// 11:22:33
			inputStr: "112",
			expected: TimeFromClock(false, 0, 1, 12, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse4-NoPrecision03",
			// -00:01:12
			inputStr: "-112",
			expected: TimeFromClock(true, 0, 1, 12, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse4-NoPrecision04",
			// -01:12:32
			inputStr: "-11232",
			expected: TimeFromClock(true, 1, 12, 32, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse4-Precision01",
			// -01:12:32.123
			inputStr: "-11232.123",
			expected: TimeFromClock(true, 1, 12, 32, 123000),
			scale:    3,
			isErr:    false,
		},
		{
			name: "TestParse4-Precision02",
			// -01:12:32.124
			inputStr: "11232.1235",
			expected: TimeFromClock(false, 1, 12, 32, 124000),
			scale:    3,
			isErr:    false,
		},
		// ==================== Time format: 'xx hh:mm:ss' ====================
		{
			name: "TestParse5-NoPrecision01",
			//  58:11:12
			inputStr: "02 10:11:12",
			expected: TimeFromClock(false, 58, 11, 12, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse5-NoPrecision02",
			// 6130:11:12
			inputStr: "255 10:11:12",
			expected: TimeFromClock(false, 6130, 11, 12, 0),
			scale:    0,
			isErr:    false,
		},
		// ==================== 3-digit seconds with leading zero (MySQL compat) ====================
		{
			name:     "3-digit-seconds-leading-zero",
			inputStr: "00:00:009",
			expected: TimeFromClock(false, 0, 0, 9, 0),
			scale:    6,
			isErr:    false,
		},
		{
			name:     "3-digit-seconds-nonzero",
			inputStr: "00:01:009",
			expected: TimeFromClock(false, 0, 1, 9, 0),
			scale:    6,
			isErr:    false,
		},
		{
			name:     "3-digit-seconds-with-microseconds",
			inputStr: "12:34:009.5",
			expected: TimeFromClock(false, 12, 34, 9, 500000),
			scale:    6,
			isErr:    false,
		},
		// datetime string with 3-digit seconds delegates to ParseDatetime
		{
			name:     "datetime-3-digit-seconds",
			inputStr: "1998-01-01 00:00:009",
			expected: TimeFromClock(false, 0, 0, 9, 0),
			scale:    6,
			isErr:    false,
		},
	}

	for _, c := range testCases {
		t.Run(c.name, func(t *testing.T) {
			// only 1 input
			parsed, err := ParseTime(c.inputStr, c.scale)
			if !c.isErr {
				require.NoError(t, err)
				require.Equal(t, parsed, c.expected)
			} else {
				require.Equal(t, err, moerr.NewInvalidInputf(context.TODO(), "invalid time value %s", c.inputStr))
			}
		})

	}
}

func TestTime_CastBetweenTimeInt64(t *testing.T) {
	testCases := []struct {
		name     string
		input    int64
		expected Time
		scale    int32
		isErr    bool
	}{
		{
			name: "TestParse-validInt64-01",
			// 11:22:33
			input:    112233,
			expected: TimeFromClock(false, 11, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-02",
			// -11:22:33
			input:    -112233,
			expected: TimeFromClock(true, 11, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-03",
			// -00:01:12
			input:    -112,
			expected: TimeFromClock(true, 0, 1, 12, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-03",
			// 00:00:00
			input:    0,
			expected: TimeFromClock(false, 0, 0, 0, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-03",
			// -11:22:33
			input:    0,
			expected: TimeFromClock(false, 0, 0, 0, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-03",
			// 2562047787:59:59
			input:    20221212112233,
			expected: TimeFromClock(false, 2022121211, 22, 33, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-03",
			// 2562047787:59:59
			input:    25620477875959,
			expected: TimeFromClock(false, 2562047787, 59, 59, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name: "TestParse-validInt64-03",
			// 2562047787:59:59
			input:    -25620477875959,
			expected: TimeFromClock(true, 2562047787, 59, 59, 0),
			scale:    0,
			isErr:    false,
		},
		{
			name:     "TestParse-invalidInt64",
			input:    25620477880000,
			expected: TimeFromClock(false, 0, 0, 0, 0),
			scale:    0,
			isErr:    true,
		},
		{
			name:     "TestParse-invalidInt64",
			input:    -25620477880000,
			expected: TimeFromClock(true, 0, 0, 0, 0),
			scale:    0,
			isErr:    true,
		},
	}

	for _, c := range testCases {
		t.Run(c.name, func(t *testing.T) {
			// Int64 to Time
			parsed, err := ParseInt64ToTime(c.input, c.scale)
			if !c.isErr {
				require.NoError(t, err)
				require.Equal(t, parsed, c.expected)

				// Time to Int64
				toInt := c.expected.ToInt64()
				require.Equal(t, toInt, c.input)
			} else {
				require.Equal(t, err, moerr.NewInvalidInputf(context.TODO(), "invalid time value %d", c.input))
			}
		})
	}
}

func TestParseDecimalToTimePreservesFractionalCarry(t *testing.T) {
	for _, tc := range []struct {
		name             string
		input            string
		targetScale      int32
		want             Time
		wantErr          bool
		outsideMySQLTime bool
	}{
		{name: "positive carry", input: "235959.500000", targetScale: 0, want: TimeFromClock(false, 24, 0, 0, 0)},
		{name: "negative carry", input: "-235959.500000", targetScale: 0, want: TimeFromClock(true, 24, 0, 0, 0)},
		{name: "positive subsecond", input: "235959.500000", targetScale: 1, want: TimeFromClock(false, 23, 59, 59, 500000)},
		{name: "negative subsecond", input: "-235959.500000", targetScale: 1, want: TimeFromClock(true, 23, 59, 59, 500000)},
		{name: "exact microseconds", input: "101010.999999", targetScale: 6, want: TimeFromClock(false, 10, 10, 10, 999999)},
		{name: "round down", input: "235959.499999", targetScale: 0, want: TimeFromClock(false, 23, 59, 59, 0)},
		{name: "exact mysql maximum", input: "8385959.000000", targetScale: 0, want: TimeFromClock(false, 838, 59, 59, 0)},
		{name: "carry beyond mysql maximum", input: "8385959.999999", targetScale: 0, want: TimeFromClock(false, 839, 0, 0, 0), outsideMySQLTime: true},
		{name: "negative carry beyond mysql maximum", input: "-8385959.999999", targetScale: 0, want: TimeFromClock(true, 839, 0, 0, 0), outsideMySQLTime: true},
		{name: "invalid original seconds", input: "235960.500000", targetScale: 0, wantErr: true},
		{name: "invalid original minutes", input: "236000.500000", targetScale: 0, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d64, sourceScale, err := Parse64(tc.input)
			require.NoError(t, err)
			got64, err64 := ParseDecimal64ToTime(d64, sourceScale, tc.targetScale)

			d128, sourceScale128, err := Parse128(tc.input)
			require.NoError(t, err)
			got128, err128 := ParseDecimal128ToTime(d128, sourceScale128, tc.targetScale)

			if tc.wantErr {
				require.Error(t, err64)
				require.Error(t, err128)
				return
			}
			require.NoError(t, err64)
			require.NoError(t, err128)
			require.Equal(t, tc.want, got64)
			require.Equal(t, tc.want, got128)
			if tc.outsideMySQLTime {
				require.False(t, IsMySQLTime(got64))
				require.False(t, IsMySQLTime(got128))
			}
		})
	}
}

func TestTime_ParseTimeFromDecimal128(t *testing.T) {
	testCases := []struct {
		name      string
		dcmStr    string
		expected  Time
		expected2 string
		scale     int32
		isCarry   bool
		isErr     bool
	}{
		{
			name:     "TestParse-ValidDecimal128",
			dcmStr:   "112233.444",
			expected: TimeFromClock(false, 11, 22, 33, 444000),
			scale:    3,
			isCarry:  false,
			isErr:    false,
		},
		{
			name:      "TestParse-ValidDecimal128",
			dcmStr:    "112233.44455",
			expected:  TimeFromClock(false, 11, 22, 33, 445000),
			expected2: "112233.445",
			scale:     3,
			isCarry:   true,
			isErr:     false,
		},
		{
			name:      "TestParse-ValidDecimal128",
			dcmStr:    "20201212112233.44455",
			expected:  TimeFromClock(false, 2020121211, 22, 33, 445000),
			expected2: "20201212112233.445",
			scale:     3,
			isCarry:   true,
			isErr:     false,
		},
		{
			name:      "TestParse-ValidDecimal128",
			dcmStr:    "-20201212112233.44455",
			expected:  TimeFromClock(true, 2020121211, 22, 33, 445000),
			expected2: "-20201212112233.445",
			scale:     3,
			isCarry:   true,
			isErr:     false,
		},
	}

	for _, c := range testCases {
		t.Run(c.name, func(t *testing.T) {
			// decimal128 to Time
			dcm, scale, err := Parse128(c.dcmStr)
			println("the decimal is ", dcm.Format(scale))
			require.NoError(t, err)
			if !c.isErr {
				parsed, err := ParseDecimal128ToTime(dcm, scale, c.scale)
				require.NoError(t, err)
				require.Equal(t, parsed, c.expected)

				// Time to Decimal
				toDcm, err := c.expected.ToDecimal128(context.TODO(), 38, c.scale)
				println("the toDecimal is ", toDcm.Format(c.scale))
				require.NoError(t, err)
				if c.isCarry {
					// if the scale cause carry
					// must compare it with decimal from c.expected2
					newdcm, _, err := Parse128(c.expected2)
					require.NoError(t, err)
					require.Equal(t, toDcm, newdcm)
				} else {
					require.Equal(t, toDcm, dcm)
				}

			}
		})
	}
}

// TestTime_String2_NoNewline tests that String2 output does not contain newline characters
// This test ensures the fix for the String2 formatting bug (removing newline from %06d\n)
func TestTime_String2_NoNewline(t *testing.T) {
	testCases := []struct {
		name  string
		time  Time
		scale int32
	}{
		{
			name:  "scale 0",
			time:  TimeFromClock(false, 11, 22, 33, 0),
			scale: 0,
		},
		{
			name:  "scale 1",
			time:  TimeFromClock(false, 11, 22, 33, 123456),
			scale: 1,
		},
		{
			name:  "scale 3",
			time:  TimeFromClock(false, 11, 22, 33, 123456),
			scale: 3,
		},
		{
			name:  "scale 6",
			time:  TimeFromClock(false, 11, 22, 33, 123456),
			scale: 6,
		},
		{
			name:  "negative scale 3",
			time:  TimeFromClock(true, 11, 22, 33, 123456),
			scale: 3,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := tc.time.String2(tc.scale)
			// Ensure no newline character in the output
			require.NotContains(t, result, "\n", "String2 output should not contain newline")
			require.NotContains(t, result, "\r", "String2 output should not contain carriage return")

			// Verify the format is correct
			if tc.scale > 0 {
				require.Contains(t, result, ".", "String2 with scale > 0 should contain decimal point")
			}
		})
	}
}

// TestTime_NumericString_NoNewline tests that NumericString output does not contain newline characters
func TestTime_NumericString_NoNewline(t *testing.T) {
	testCases := []struct {
		name  string
		time  Time
		scale int32
	}{
		{
			name:  "scale 0",
			time:  TimeFromClock(false, 11, 22, 33, 0),
			scale: 0,
		},
		{
			name:  "scale 3",
			time:  TimeFromClock(false, 11, 22, 33, 123456),
			scale: 3,
		},
		{
			name:  "scale 6",
			time:  TimeFromClock(false, 11, 22, 33, 123456),
			scale: 6,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := tc.time.NumericString(tc.scale)
			// Ensure no newline character in the output
			require.NotContains(t, result, "\n", "NumericString output should not contain newline")
			require.NotContains(t, result, "\r", "NumericString output should not contain carriage return")
		})
	}
}

// TestTime_NumericString_ScaleGreaterThan6 tests NumericString with scale > 6
// This test ensures that scale > 6 does not cause panic and handles correctly
func TestTime_NumericString_ScaleGreaterThan6(t *testing.T) {
	testCases := []struct {
		name        string
		time        Time
		scale       int32
		expected    string // Expected output format
		shouldPanic bool
	}{
		{
			name:        "scale 7 - should pad with zeros",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       7,
			expected:    "112233.1234560",
			shouldPanic: false,
		},
		{
			name:        "scale 8 - should pad with zeros",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       8,
			expected:    "112233.12345600",
			shouldPanic: false,
		},
		{
			name:        "scale 9 - should pad with zeros",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       9,
			expected:    "112233.123456000",
			shouldPanic: false,
		},
		{
			name:        "scale 10 - should pad to 10 digits",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       10,
			expected:    "112233.1234560000", // Should pad to 10 digits (DECIMAL can support up to 38)
			shouldPanic: false,
		},
		{
			name:        "scale 20 - should pad to 20 digits",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       20,
			expected:    "112233.12345600000000000000", // Should pad to 20 digits
			shouldPanic: false,
		},
		{
			name:        "scale 7 with zero microseconds",
			time:        TimeFromClock(false, 11, 22, 33, 0),
			scale:       7,
			expected:    "112233.0000000",
			shouldPanic: false,
		},
		{
			name:        "scale 7 with single microsecond",
			time:        TimeFromClock(false, 11, 22, 33, 1),
			scale:       7,
			expected:    "112233.0000010",
			shouldPanic: false,
		},
		{
			name:        "scale 7 negative time",
			time:        TimeFromClock(true, 11, 22, 33, 123456),
			scale:       7,
			expected:    "-112233.1234560",
			shouldPanic: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.shouldPanic {
				require.Panics(t, func() {
					tc.time.NumericString(tc.scale)
				}, "NumericString should panic with scale > 6")
			} else {
				// This should not panic
				result := tc.time.NumericString(tc.scale)
				require.NotPanics(t, func() {
					tc.time.NumericString(tc.scale)
				}, "NumericString should not panic with scale > 6")
				require.Equal(t, tc.expected, result, "NumericString output should match expected format")
				// Ensure no newline character in the output
				require.NotContains(t, result, "\n", "NumericString output should not contain newline")
				require.NotContains(t, result, "\r", "NumericString output should not contain carriage return")
			}
		})
	}
}

// TestTime_TruncateToScale_ScaleGreaterThan6 tests TruncateToScale with scale > 6
// This test ensures that scale > 6 does not cause panic and handles correctly
func TestTime_TruncateToScale_ScaleGreaterThan6(t *testing.T) {
	testCases := []struct {
		name     string
		time     Time
		scale    int32
		expected Time // Expected result (should be same as input for scale >= 6)
	}{
		{
			name:     "scale 7 - should return full precision",
			time:     TimeFromClock(false, 11, 22, 33, 123456),
			scale:    7,
			expected: TimeFromClock(false, 11, 22, 33, 123456), // Should return same as input
		},
		{
			name:     "scale 9 - should return full precision",
			time:     TimeFromClock(false, 11, 22, 33, 123456),
			scale:    9,
			expected: TimeFromClock(false, 11, 22, 33, 123456), // Should return same as input
		},
		{
			name:     "scale 10 - should return full precision",
			time:     TimeFromClock(false, 11, 22, 33, 123456),
			scale:    10,
			expected: TimeFromClock(false, 11, 22, 33, 123456), // Should return same as input
		},
		{
			name:     "scale 7 with zero microseconds",
			time:     TimeFromClock(false, 11, 22, 33, 0),
			scale:    7,
			expected: TimeFromClock(false, 11, 22, 33, 0),
		},
		{
			name:     "scale 7 negative time",
			time:     TimeFromClock(true, 11, 22, 33, 123456),
			scale:    7,
			expected: TimeFromClock(true, 11, 22, 33, 123456),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// This should not panic even with scale > 6
			result := tc.time.TruncateToScale(tc.scale)
			require.NotPanics(t, func() {
				tc.time.TruncateToScale(tc.scale)
			}, "TruncateToScale should not panic with scale > 6")
			require.Equal(t, tc.expected, result, "TruncateToScale(%d) should return full precision for scale >= 6", tc.scale)
		})
	}
}

// TestTime_ToDecimal_ScaleGreaterThan6 tests ToDecimal64 and ToDecimal128 with scale > 6
// These methods call NumericString internally, so they should handle scale > 6 correctly
func TestTime_ToDecimal_ScaleGreaterThan6(t *testing.T) {
	testCases := []struct {
		name        string
		time        Time
		scale       int32
		shouldPanic bool
	}{
		{
			name:        "ToDecimal64 with scale 7",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       7,
			shouldPanic: false,
		},
		{
			name:        "ToDecimal64 with scale 9",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       9,
			shouldPanic: false,
		},
		{
			name:        "ToDecimal128 with scale 7",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       7,
			shouldPanic: false,
		},
		{
			name:        "ToDecimal128 with scale 9",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       9,
			shouldPanic: false,
		},
		{
			name:        "ToDecimal64 with scale 10",
			time:        TimeFromClock(false, 11, 22, 33, 123456),
			scale:       10,
			shouldPanic: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.shouldPanic {
				require.Panics(t, func() {
					_, _ = tc.time.ToDecimal64(context.TODO(), 38, tc.scale)
				}, "ToDecimal64 should panic with scale > 6")
				require.Panics(t, func() {
					_, _ = tc.time.ToDecimal128(context.TODO(), 38, tc.scale)
				}, "ToDecimal128 should panic with scale > 6")
			} else {
				// These should not panic
				require.NotPanics(t, func() {
					_, err := tc.time.ToDecimal64(context.TODO(), 38, tc.scale)
					require.NoError(t, err, "ToDecimal64 should not error with scale > 6")
				}, "ToDecimal64 should not panic with scale > 6")

				require.NotPanics(t, func() {
					_, err := tc.time.ToDecimal128(context.TODO(), 38, tc.scale)
					require.NoError(t, err, "ToDecimal128 should not error with scale > 6")
				}, "ToDecimal128 should not panic with scale > 6")
			}
		})
	}
}

func TestTruncateTemporalFractionForParse(t *testing.T) {
	for _, tc := range []struct {
		input string
		scale int32
		want  string
	}{
		{" 00:00:00.9999999 ", 6, "00:00:00.999999"},
		{"-00:00:00.9999999", 0, "-00:00:00"},
		{"2024-01-02 03:04:05.1234567", 3, "2024-01-02 03:04:05.123"},
		{"00:00:00.12", 3, "00:00:00.12"},
		{"00:00:00.9999999tail", 6, "00:00:00.9999999tail"},
		{"00:00:00.", 6, "00:00:00."},
		{"00:00:00", 6, "00:00:00"},
	} {
		require.Equal(t, tc.want, TruncateTemporalFractionForParse(tc.input, tc.scale))
	}
}
