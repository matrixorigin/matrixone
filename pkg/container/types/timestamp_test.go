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
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func TestTimestampUnixToDecimal128Signed(t *testing.T) {
	for _, tc := range []struct {
		micros int64
		want   string
	}{
		{-1000001, "-1.000001"}, {-1, "-0.000001"}, {0, "0.000000"},
		{1, "0.000001"}, {32536771199999999, "32536771199.999999"},
	} {
		got, err := UnixMicroToTimestamp(tc.micros).UnixToDecimal128()
		require.NoError(t, err)
		require.Equal(t, tc.want, got.Format(6))
	}
}

func TestTimestamp_String(t *testing.T) {
	a, err := ParseTimestamp(time.UTC, "2012-01-01 11:11:11", 6)
	require.NoError(t, err)
	resultStr := a.String()
	require.Equal(t, "2012-01-01 11:11:11.000000 UTC", resultStr)
	a, err = ParseTimestamp(time.UTC, "20120101111111", 6)
	require.NoError(t, err)
	resultStr = a.String()
	require.Equal(t, "2012-01-01 11:11:11.000000 UTC", resultStr)

	a, err = ParseTimestamp(time.UTC, "2012-01-01 11:11:11.123", 6)
	resultStr3 := a.String()
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.123000 UTC", resultStr3)
	a, err = ParseTimestamp(time.UTC, "20120101111111.123", 6)
	resultStr3 = a.String()
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.123000 UTC", resultStr3)

}

func TestTimestamp_String2(t *testing.T) {
	a, err := ParseTimestamp(time.UTC, "2012-01-01 11:11:11", 6)
	require.NoError(t, err)
	resultStr := a.String2(time.UTC, 6)
	require.Equal(t, "2012-01-01 11:11:11.000000", resultStr)
	a, err = ParseTimestamp(time.UTC, "20120101111111", 6)
	require.NoError(t, err)
	resultStr = a.String2(time.UTC, 6)
	require.Equal(t, "2012-01-01 11:11:11.000000", resultStr)

	resultStr1 := a.String2(time.UTC, 3)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.000", resultStr1)

	resultStr2 := a.String2(time.UTC, 0)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11", resultStr2)

	a, err = ParseTimestamp(time.UTC, "2012-01-01 11:11:11.123", 6)
	resultStr3 := a.String2(time.UTC, 0)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11", resultStr3)
	a, err = ParseTimestamp(time.UTC, "20120101111111.123", 6)
	resultStr3 = a.String2(time.UTC, 0)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11", resultStr3)

	resultStr4 := a.String2(time.UTC, 3)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.123", resultStr4)

	resultStr5 := a.String2(time.UTC, 6)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.123000", resultStr5)

	a, err = ParseTimestamp(time.UTC, "2012-01-01 11:11:11.123456", 3)
	resultStr6 := a.String2(time.UTC, 0)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11", resultStr6)

	resultStr7 := a.String2(time.UTC, 3)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.123", resultStr7)

	resultStr8 := a.String2(time.UTC, 6)
	require.NoError(t, err)
	require.Equal(t, "2012-01-01 11:11:11.123000", resultStr8)
}

func TestParseTimestamp(t *testing.T) {
	a, err := ParseTimestamp(time.UTC, "1970-01-01 00:00:01", 6)
	require.NoError(t, err)
	require.Equal(t, int64(TimestampMinValue), int64(a))

	a, err = ParseTimestamp(time.UTC, "1970-01-01 00:00:01.123", 6)
	require.NoError(t, err)
	require.Equal(t, int64(TimestampMinValue+123000), int64(a))

	a, err = ParseTimestamp(time.UTC, "1970-01-01 00:00:01.123456", 6)
	require.NoError(t, err)
	require.Equal(t, int64(TimestampMinValue+123456), int64(a))

	a, err = ParseTimestamp(time.UTC, "1970-01-01 00:00:01.123456", 3)
	require.NoError(t, err)
	require.Equal(t, int64(a), int64(TimestampMinValue+123000))

	a, err = ParseTimestamp(time.UTC, "1970-01-01 00:00:01.12356", 3)
	require.NoError(t, err)
	require.Equal(t, int64(TimestampMinValue+124000), int64(a))

	a, err = ParseTimestamp(time.UTC, "1970-01-01 00:00:01.12345", 0)
	require.NoError(t, err)
	require.Equal(t, int64(TimestampMinValue), int64(a))

	a, err = ParseTimestamp(time.UTC, "1970-01-01 00:00:01.52345", 0)
	require.NoError(t, err)
	require.Equal(t, int64(TimestampMinValue+MicroSecsPerSec), int64(a))

	a, err = ParseTimestamp(time.UTC, "1966-01-01 00:00:01.52345", 0)
	require.NoError(t, err)
	require.Equal(t, int64(62009366402000000), int64(a))

	// 3-digit seconds with leading zero (MySQL compat) — delegates to ParseDatetime which handles it
	a, err = ParseTimestamp(time.UTC, "1998-01-01 00:00:009", 6)
	require.NoError(t, err)
	b, err2 := ParseTimestamp(time.UTC, "1998-01-01 00:00:09", 6)
	require.NoError(t, err2)
	require.Equal(t, int64(a), int64(b))

	//ts, err := ParseTimestamp(time.UTC, "9999-12-31 23:59:59.5", 0)
	//fmt.Println(int64(ts))
	//require.Error(t, err)
}

func TestValidTimestampColumnLowerBound(t *testing.T) {
	require.True(t, ValidTimestamp(ZeroTimestamp))
	require.True(t, ValidTimestamp(TimestampMinValue))
	require.True(t, ValidTimestamp(TimestampMinValue+1))
	require.False(t, ValidTimestamp(TimestampMinValue-1))
}

func TestLocation(t *testing.T) {
	loc := time.FixedZone("test", 8*3600)
	locPtr := (*unsafeLoc)(unsafe.Pointer(loc))
	require.Equal(t, len(locPtr.zone), 1)

	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	locPtr = (*unsafeLoc)(unsafe.Pointer(loc))
	require.Greater(t, len(locPtr.zone), 1)
}

func TestDatetimeRangeToTimestampRange(t *testing.T) {
	parse := func(t *testing.T, value string) Datetime {
		t.Helper()
		dt, err := ParseDatetime(value, 6)
		require.NoError(t, err)
		return dt
	}

	t.Run("fixed offset", func(t *testing.T) {
		loc := time.FixedZone("UTC+08", 8*3600)
		minValue := parse(t, "2026-08-10 10:00:00")
		maxValue := parse(t, "2026-08-10 11:00:00")
		minTimestamp, maxTimestamp, ok := DatetimeRangeToTimestampRange(minValue, maxValue, loc)
		require.True(t, ok)
		require.Equal(t, minValue.ToTimestamp(loc), minTimestamp)
		require.Equal(t, maxValue.ToTimestamp(loc), maxTimestamp)
	})

	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	t.Run("ordinary named-zone range", func(t *testing.T) {
		minValue := parse(t, "2024-01-10 10:00:00")
		maxValue := parse(t, "2024-01-10 11:00:00")
		_, _, ok := DatetimeRangeToTimestampRange(minValue, maxValue, newYork)
		require.True(t, ok)
	})

	t.Run("recurring named-zone rules", func(t *testing.T) {
		minValue := parse(t, "2050-01-10 10:00:00")
		maxValue := parse(t, "2050-01-10 11:00:00")
		_, _, ok := DatetimeRangeToTimestampRange(minValue, maxValue, newYork)
		require.True(t, ok)
	})

	t.Run("DST spring gap", func(t *testing.T) {
		minValue := parse(t, "2024-03-10 01:30:00")
		maxValue := parse(t, "2024-03-10 03:30:00")
		_, _, ok := DatetimeRangeToTimestampRange(minValue, maxValue, newYork)
		require.False(t, ok)
	})

	t.Run("DST fall fold", func(t *testing.T) {
		minValue := parse(t, "2024-11-03 01:00:00")
		maxValue := parse(t, "2024-11-03 01:59:59")
		_, _, ok := DatetimeRangeToTimestampRange(minValue, maxValue, newYork)
		require.False(t, ok)
	})
}

func TestTimestamp_TruncateToScale(t *testing.T) {
	// Test timestamp with full microsecond precision: 1970-01-01 00:00:01.123456
	ts := TimestampMinValue + 123456

	// Test scale 0 (seconds, no fractional part)
	truncated := ts.TruncateToScale(0)
	require.Equal(t, int64(TimestampMinValue), int64(truncated))

	// Test scale 3 (milliseconds) - should truncate to .123000
	truncated = ts.TruncateToScale(3)
	require.Equal(t, int64(TimestampMinValue+123000), int64(truncated))

	// Test scale 6 (microseconds) - should not change
	truncated = ts.TruncateToScale(6)
	require.Equal(t, int64(ts), int64(truncated))

	// Test rounding up: 1970-01-01 00:00:01.123500 with scale 3 should round to .124000
	ts2 := TimestampMinValue + 123500
	truncated = ts2.TruncateToScale(3)
	require.Equal(t, int64(TimestampMinValue+124000), int64(truncated))

	// Test rounding up to next second: 1970-01-01 00:00:01.999999 with scale 0 should round to 2 seconds
	ts3 := TimestampMinValue + 999999
	truncated = ts3.TruncateToScale(0)
	require.Equal(t, int64(TimestampMinValue+MicroSecsPerSec), int64(truncated))

	// Test scale 1 (0.1 seconds)
	ts4 := TimestampMinValue + 156789
	truncated = ts4.TruncateToScale(1)
	require.Equal(t, int64(TimestampMinValue+200000), int64(truncated)) // rounds up to .2

	// Test scale 2 (0.01 seconds)
	ts5 := TimestampMinValue + 125678
	truncated = ts5.TruncateToScale(2)
	require.Equal(t, int64(TimestampMinValue+130000), int64(truncated)) // rounds up to .13
}

func TestTimestampAndDatetimeTruncateToScaleWithoutRounding(t *testing.T) {
	ts := FromClockUTC(2024, 1, 1, 23, 59, 59, 0)
	dt := ts.ToDatetime(time.UTC)
	fractionalTimestamp := ts + 999_999
	fractionalDatetime := dt + 999_999
	for _, tc := range []struct {
		scale        int32
		wantFraction int64
	}{
		{-1, 0},
		{0, 0},
		{1, 900_000},
		{2, 990_000},
		{3, 999_000},
		{4, 999_900},
		{5, 999_990},
		{6, 999_999},
		{7, 999_999},
	} {
		require.Equal(t, ts+Timestamp(tc.wantFraction), fractionalTimestamp.TruncateToScaleWithoutRounding(tc.scale), "scale %d", tc.scale)
		require.Equal(t, dt+Datetime(tc.wantFraction), fractionalDatetime.TruncateToScaleWithoutRounding(tc.scale), "scale %d", tc.scale)
		require.Equal(t, ZeroTimestamp, ZeroTimestamp.TruncateToScaleWithoutRounding(tc.scale))
		require.Equal(t, ZeroDatetime, ZeroDatetime.TruncateToScaleWithoutRounding(tc.scale))
	}
}

// TestTimestamp_String2_NoNewline tests that String2 output does not contain newline characters
// This test ensures the fix for the String2 formatting bug (removing newline from %06d\n)
func TestTimestamp_String2_NoNewline(t *testing.T) {
	loc := time.UTC
	testCases := []struct {
		name      string
		timestamp Timestamp
		scale     int32
	}{
		{
			name:      "scale 0",
			timestamp: TimestampMinValue,
			scale:     0,
		},
		{
			name:      "scale 1",
			timestamp: TimestampMinValue + 123456,
			scale:     1,
		},
		{
			name:      "scale 3",
			timestamp: TimestampMinValue + 123456,
			scale:     3,
		},
		{
			name:      "scale 6",
			timestamp: TimestampMinValue + 123456,
			scale:     6,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := tc.timestamp.String2(loc, tc.scale)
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
