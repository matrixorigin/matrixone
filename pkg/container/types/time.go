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
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	// Time range is [-2562047787:59:59.999999,2562047787:59:59.999999]
	// This is the max hour that int64 with solution msec can present
	// (9223372036854775807(max int64)/1000000(msec) - 1)/3600(sec per hour) - 1 = 2562047787
	MinHourInTime, MaxHourInTime     = 0, 2562047787
	MinInputIntTime, MaxInputIntTime = -25620477875959, 25620477875959

	// MySQLTimeMax is the largest value accepted by a MySQL TIME column.
	// MatrixOne's Time representation deliberately has a wider internal range
	// because intermediate duration expressions can exceed 838 hours.
	MySQLTimeMax = Time((838*SecsPerHour + 59*SecsPerMinute + 59) * MicroSecsPerSec)

	// MySQLTimeFunctionMax is the largest value returned by MySQL duration
	// functions such as SEC_TO_TIME. MySQL clamps function results to the
	// same whole-second endpoint as TIME columns.
	MySQLTimeFunctionMax = MySQLTimeMax
)

// no msec part
// Format: hh:mm:ss
func (t Time) String() string {
	h, m, s, _, isNeg := t.ClockFormat()
	if isNeg {
		return fmt.Sprintf("-%02d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

// Format: hh:mm:ss.msec
func (t Time) String2(scale int32) string {
	h, m, s, ms, isNeg := t.ClockFormat()
	if h > 99 || ms > 999999 {
		return timeString2Slow(t, scale)
	}
	var buf [24]byte
	b := buf[:0]
	if isNeg {
		b = append(b, '-')
	}
	b = appendClock(b, int(h), int(m), int(s))
	if scale > 0 {
		b = appendFraction(b, int64(ms), min(scale, 9))
	}
	return string(b)
}

// timeString2Slow is String2 through fmt, for hours of three or more digits
// and values whose microseconds are out of range.
func timeString2Slow(t Time, scale int32) string {
	var symbol string
	h, m, s, ms, isNeg := t.ClockFormat()
	if isNeg {
		symbol = "-"
	}
	if scale > 0 {
		// Format microseconds as 6 digits (max precision we store)
		msecInstr := fmt.Sprintf("%06d", ms)
		// For scale > 6, pad with zeros to the right (e.g., scale 9: "000001" -> "000001000")
		if scale > 6 {
			// Pad to 9 digits by appending zeros
			for len(msecInstr) < 9 {
				msecInstr = msecInstr + "0"
			}
			// Truncate to requested scale (max 9)
			if scale > 9 {
				scale = 9
			}
			msecInstr = msecInstr[:scale]
		} else {
			// For scale <= 6, truncate from the right
			msecInstr = msecInstr[:scale]
		}
		return fmt.Sprintf("%s%02d:%02d:%02d"+"."+msecInstr, symbol, h, m, s)
	}
	return fmt.Sprintf("%s%02d:%02d:%02d", symbol, h, m, s)
}

// Format: hhmmss.msec
// TODO: add the carry when truncate
func (t Time) NumericString(scale int32) string {
	var symbol string
	h, m, s, ms, isNeg := t.ClockFormat()
	if isNeg {
		symbol = "-"
	}
	if scale > 0 {
		// Format microseconds as 6 digits (max precision we store)
		msecInstr := fmt.Sprintf("%06d", ms)
		// For scale > 6, pad with zeros to the right
		// TIME only stores 6 digits of microsecond precision, so we pad with zeros
		// to match the requested DECIMAL scale (which can be up to 38)
		if scale > 6 {
			// Pad to requested scale by appending zeros
			for len(msecInstr) < int(scale) {
				msecInstr = msecInstr + "0"
			}
			// Use the full padded string (scale digits)
			// No truncation needed since we padded to exactly scale length
		} else {
			// For scale <= 6, truncate from the right
			msecInstr = msecInstr[:scale]
		}
		return fmt.Sprintf("%s%02d%02d%02d"+"."+msecInstr, symbol, h, m, s)
	}
	return fmt.Sprintf("%s%02d%02d%02d", symbol, h, m, s)
}

// The Time type holds number of microseconds for hh:mm:ss(.msec)

// ParseTime will parse a string to a Time type
// Support Format:
// * yyyy-mm-dd hh:mm:ss(.msec)
// * (-)hh:mm:ss(.msec)
// * (-)hh:mm and
// * (-)hhmmss(.msec)

// During parsing, if the input length of msec is larger than predefined
// scale, it will be rounded
// eg.
//
//	Time(3) input string   		parsing result
//	"11:11:11.1234"			"11:11:11.123"
//	"11:11:11.1235"			"11:11:11.124"
//	"11:11:11.9994"      		"11:11:11.999"
//	"11:11:11.9995"      		"11:11:12.000"
//	"-11:11:11.1235"		"-11:11:11.124"
//	"-11:11:11.9995"      		"-11:11:12.000"
//
// ParseTimeWithoutDate preserves ParseTime's duration grammar but rejects the
// datetime branch that would discard a calendar date. SQL/JSON conversion and
// DEFAULT validation use this boundary; ordinary SQL casts still use ParseTime.
func ParseTimeWithoutDate(s string, scale int32) (Time, error) {
	s = strings.TrimSpace(s)
	timeString := s
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		timeString = s[:dot]
	}
	if isDateType(timeString) {
		return 0, moerr.NewInvalidArgNoCtx("parsetime", s)
	}
	return ParseTime(s, scale)
}

func ParseTime(s string, scale int32) (Time, error) {
	return ParseTimeWithContext(defaultParseContext, s, scale)
}

// ParseTimeWithContext parses with the caller's error reporting context.
func ParseTimeWithContext(ctx context.Context, s string, scale int32) (Time, error) {
	return parseTimeWithContext(ctx, s, scale, nil, nil)
}

// TruncateTemporalFractionForParse discards excess digits only from a complete
// trailing fractional field. Malformed suffixes remain intact for validation.
// It does not parse the value or apply a public temporal domain limit.
func TruncateTemporalFractionForParse(s string, scale int32) string {
	s = strings.TrimSpace(s)
	dot := strings.LastIndexByte(s, '.')
	if dot < 0 {
		return s
	}
	end := dot + 1
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == dot+1 || end != len(s) {
		return s
	}
	if end-dot-1 <= int(scale) {
		return s
	}
	if scale == 0 {
		return s[:dot]
	}
	return s[:dot+1+int(scale)]
}

// parseTime optionally reports whether syntactically valid TIME input exceeds
// MatrixOne's internal representation. The public ParseTime error remains a
// *moerr.Error so existing callers retain its classification contract.
func parseTime(s string, scale int32, outOfRangeNegative, outOfRange *bool) (Time, error) {
	return parseTimeWithContext(defaultParseContext, s, scale, outOfRangeNegative, outOfRange)
}

func parseTimeWithContext(ctx context.Context, s string, scale int32, outOfRangeNegative, outOfRange *bool) (Time, error) {
	s = strings.TrimSpace(s)

	// separate into date&time and msec parts without allocating a []string
	var msecPart string
	timeString := s
	if dotIdx := strings.IndexByte(s, '.'); dotIdx >= 0 {
		if dotIdx == 0 || dotIdx == len(s)-1 {
			return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
		}
		timeString = s[:dotIdx]
		msecPart = s[dotIdx+1:]
	}
	isNegative := false
	day := uint64(0)

	// handle date&time part
	// If the input string have date, make sure it is valid.
	if isDateType(timeString) {
		// The date type format must be "yyyy-mm-dd hh:mm:ss" and
		// it can be handled like Datetime
		dt, err := ParseDatetimeWithContext(ctx, s, scale)
		if err != nil {
			return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
		}
		return dt.ToTime(scale), nil
	} else {
		// empty string "" equals to 00:00:00
		if len(timeString) == 0 {
			return Time(0), nil
		}

		if timeString[0] == '-' {
			isNegative = true
			timeString = timeString[1:]
		}

		if spIdx := strings.IndexByte(timeString, ' '); spIdx >= 0 {
			var err error
			day, err = strconv.ParseUint(timeString[:spIdx], 10, 64)
			if err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			timeString = timeString[spIdx+1:]
		}
	}

	// handle time part — find colon positions without allocating a []string
	var hour, minute, sec uint64
	var msec uint32 = 0
	var carry uint32 = 0
	var err error
	c1 := strings.IndexByte(timeString, ':')
	if c1 < 0 {
		// case 1: s/ss/mss/mmss/hmmss/hhmmss/...hhhmmss
		l := len(timeString)
		if l > 14 {
			return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
		}
		if l <= 2 {
			if sec, err = strconv.ParseUint(timeString, 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
		} else if l <= 4 {
			minuLen := l - 2
			if minute, err = strconv.ParseUint(timeString[:minuLen], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			if sec, err = strconv.ParseUint(timeString[minuLen:], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
		} else {
			hourLen := l - 4
			if hour, err = strconv.ParseUint(timeString[:hourLen], 10, 64); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			if minute, err = strconv.ParseUint(timeString[hourLen:hourLen+2], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			if sec, err = strconv.ParseUint(timeString[hourLen+2:], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
		}
	} else {
		c2 := c1 + 1 + strings.IndexByte(timeString[c1+1:], ':')
		if c2 <= c1 {
			// case 2: h:mm or hh:mm
			if hour, err = strconv.ParseUint(timeString[:c1], 10, 64); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			if minute, err = strconv.ParseUint(timeString[c1+1:], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			sec = 0
		} else {
			// make sure there's no third colon
			if strings.IndexByte(timeString[c2+1:], ':') >= 0 {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			// case 3: h:mm:ss or hh:mm:ss
			if hour, err = strconv.ParseUint(timeString[:c1], 10, 64); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			if minute, err = strconv.ParseUint(timeString[c1+1:c2], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
			if sec, err = strconv.ParseUint(timeString[c2+1:], 10, 8); err != nil {
				return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
			}
		}
	}

	if minute > maxMinuteInHour || sec > maxSecondInMinute {
		return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
	}

	// handle msec part
	if msecPart != "" {
		msec, carry, err = getMsecWithContext(ctx, msecPart, scale)
		if err != nil {
			return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
		}
	}
	if carry != 0 {
		sec++
		if sec == SecsPerMinute {
			sec = 0
			minute++
			if minute == SecsPerMinute {
				minute = 0
				hour++
			}
		}
	}

	if hour > MaxHourInTime || day > MaxHourInTime/maxHourInDay || day*maxHourInDay > MaxHourInTime-hour {
		if outOfRangeNegative != nil {
			*outOfRangeNegative = isNegative
		}
		if outOfRange != nil {
			*outOfRange = true
		}
		return -1, moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid time value %s", s)
	}

	return TimeFromClock(isNegative, hour+day*24, uint8(minute), uint8(sec), msec), nil
}

// Numeric 112233/112233.4444 should be treate like string and then
// cast into time type
// The integrity numeric is int64 while numeric with decimal is Decimal128
// The number befre the decimal point is the hh:mm:ss part while
// decimal part is the msec.
// eg.
//
//	111111112233 -> "111111112233" -> "11111111:22:33"
//	112233 -> "112233" -> "11:22:33"
//	123 -> "000123" -> "00:01:23"
//	112233.444 -> "112233.444" -> "11:22:33.444"

func ParseInt64ToTime(input int64, scale int32) (Time, error) {
	if input < MinInputIntTime || input > MaxInputIntTime {
		return -1, moerr.NewInvalidInputNoCtxf("invalid time value %d", input)
	}
	s := strconv.FormatInt(input, 10)
	return ParseTime(s, scale)
}

func ParseDecimal64ToTime(input Decimal64, scale1, scale2 int32) (Time, error) {
	input, _ = input.Scale(scale2 - scale1)
	s := input.Format(scale2)
	return ParseTime(s, scale2)
}

func ParseDecimal128ToTime(input Decimal128, scale1, scale2 int32) (Time, error) {
	input, _ = input.Scale(scale2 - scale1)
	s := input.Format(scale2)
	return ParseTime(s, scale2)
}

func (t Time) ToInt64() int64 {
	h, m, s, _, isNeg := t.ClockFormat()
	trans := int64(h*10000) + int64(m)*100 + int64(s)
	if isNeg {
		trans = -trans
	}

	return trans
}

// TruncateToScale truncates a time to the given scale (0-6).
// Scale represents fractional seconds precision:
//   - 0: seconds (no fractional part)
//   - 1-5: fractional seconds with corresponding precision
//   - 6: microseconds (full precision, no truncation)
//   - >6: treated as scale 6 (full precision)
func (t Time) TruncateToScale(scale int32) Time {
	// For scale >= 6, return full precision (no truncation)
	if scale >= 6 {
		return t
	}

	isNeg := t < 0
	absTime := t
	if isNeg {
		absTime = -t
	}

	// Time is stored in microseconds (like Timestamp)
	// Extract second part and microsecond part
	secPart := (absTime / MicroSecsPerSec) * MicroSecsPerSec
	microPart := absTime % MicroSecsPerSec

	// Use same scale table as Timestamp (from timestamp.go)
	scaleTable := [...]int64{1000000, 100000, 10000, 1000, 100, 10, 1}
	divisor := scaleTable[scale]
	base := int64(microPart) / divisor

	// Round up if the next digit >= 5
	if scale < 6 && int64(microPart)%divisor/(divisor/10) >= 5 {
		base += 1
	}

	result := secPart + Time(base*divisor)
	if isNeg {
		return -result
	}
	return result
}

// TruncateToScaleWithoutRounding discards fractional digits toward zero. It
// is selected by TIME_TRUNCATE_FRACTIONAL for conversions to a lower FSP.
func (t Time) TruncateToScaleWithoutRounding(scale int32) Time {
	if scale >= 6 {
		return t
	}
	if scale < 0 {
		scale = 0
	}
	isNeg := t < 0
	absTime := t
	if isNeg {
		absTime = -t
	}
	divisor := int64(scaleVal[scale])
	result := (int64(absTime) / divisor) * divisor
	if isNeg {
		return -Time(result)
	}
	return Time(result)
}

func (t Time) ToDecimal64(ctx context.Context, width, scale int32) (Decimal64, error) {
	return ParseDecimal64WithContext(ctx, t.NumericString(scale), width, scale)
}

func (t Time) ToDecimal128(ctx context.Context, width, scale int32) (Decimal128, error) {
	return ParseDecimal128WithContext(ctx, t.NumericString(scale), width, scale)
}

func TimeFromClock(isNegative bool, hour uint64, minute, sec uint8, msec uint32) Time {
	secs := int64(hour)*SecsPerHour + int64(minute)*SecsPerMinute + int64(sec)
	t := secs*MicroSecsPerSec + int64(msec)
	if isNegative {
		return Time(-t)
	}
	return Time(t)
}

// ClockFormat: symbol part/hour part/minute part/second part/msecond part
func (t Time) ClockFormat() (hour uint64, minute, sec uint8, msec uint64, isNeg bool) {
	if t < 0 {
		isNeg = true
		t = -t
	}
	ts := t.sec()
	h := uint64(ts / SecsPerHour)
	m := uint8(ts % SecsPerHour / SecsPerMinute)
	s := uint8(ts % SecsPerMinute)
	ms := uint64(t % MicroSecsPerSec)

	return h, m, s, ms, isNeg
}

func (t Time) MicroSec() int64 {
	return int64(t) % MicroSecsPerSec
}

func (t Time) Sec() int8 {
	s := int8((t.sec()) % SecsPerMinute)
	return s
}

func (t Time) Minute() int8 {
	m := int8((t.sec()) % SecsPerHour / SecsPerMinute)
	return m
}

func (t Time) Hour() int64 {
	h := (t.sec()) / SecsPerHour
	return h
}

// TODO: Get Today date from local time zone setting?
func (t Time) ToDate() Date {
	return Today(time.UTC)
}

// We need to truncate the part after scale position when cast
// between different scale.
func (t Time) ToDatetime(scale int32) Datetime {
	// TODO: Get today date from local time zone setting?
	d := Today(time.UTC)
	dt := d.ToDatetime()
	// Time type only supports up to 6 digits of microsecond precision
	// For scale >= 6, use scale 6 (full microsecond precision)
	if scale >= 6 {
		return Datetime(int64(dt) + int64(t))
	}

	// TODO: add the valid check
	newTime := Datetime(int64(dt) + int64(t))
	base := newTime / scaleVal[scale]
	if scale < 6 && newTime%scaleVal[scale]/scaleVal[scale+1] >= 5 { // check carry
		base += 1
	}
	return base * scaleVal[scale]
}

// AddInterval now date or time use the function to add/sub date,
// return type bool means the if the time is valid
func (t Time) AddInterval(nums int64, its IntervalType) (Time, bool) {
	switch its {
	case MicroSecond:
		// nums is already in microseconds, no conversion needed
	case Second:
		nums *= MicroSecsPerSec
	case Minute:
		nums *= MicroSecsPerSec * SecsPerMinute
	case Hour:
		nums *= MicroSecsPerSec * SecsPerHour
	}
	newTime := t + Time(nums)

	// valid
	h := newTime.Hour()
	if h < 0 {
		h = -h
	}
	if !ValidTime(uint64(h), 0, 0) {
		return 0, false
	}
	return newTime, true
}

func (t Time) ConvertToInterval(ctx context.Context, its string) (int64, error) {
	switch its {
	case "microsecond":
		return int64(t), nil
	case "second":
		return int64(t) / MicroSecsPerSec, nil
	case "minute":
		return int64(t) / (MicroSecsPerSec * SecsPerMinute), nil
	case "hour":
		return int64(t) / (MicroSecsPerSec * SecsPerHour), nil
	}
	return 0, moerr.NewInvalidInput(ctx, "invalid time input")
}

func (t Time) sec() int64 {
	return int64(t) / MicroSecsPerSec
}

func ValidTime(h, m, s uint64) bool {
	if h < MinHourInTime || h > MaxHourInTime {
		return false
	}
	if m < minMinuteInHour || m > maxMinuteInHour {
		return false
	}
	if s < minSecondInMinute || s > maxSecondInMinute {
		return false
	}
	return true
}

func IsMySQLTime(value Time) bool {
	return value >= -MySQLTimeMax && value <= MySQLTimeMax
}

func MySQLTimeMaxForScale(scale int32) Time {
	return MySQLTimeMax
}

func IsMySQLTimeFunctionResult(value Time) bool {
	return value >= -MySQLTimeFunctionMax && value <= MySQLTimeFunctionMax
}

func MySQLTimeFunctionMaxForScale(scale int32) Time {
	if scale >= 6 {
		return MySQLTimeFunctionMax
	}
	if scale < 0 {
		scale = 0
	}
	factor := Time(1)
	for i := scale; i < 6; i++ {
		factor *= 10
	}
	return MySQLTimeFunctionMax / factor * factor
}

func ClampMySQLTime(value Time) Time {
	return ClampMySQLTimeForScale(value, 6)
}

func ClampMySQLTimeForScale(value Time, scale int32) Time {
	maxValue := MySQLTimeMaxForScale(scale)
	if value > maxValue {
		return maxValue
	}
	if value < -maxValue {
		return -maxValue
	}
	return value
}

func ClampMySQLTimeFunctionForScale(value Time, scale int32) Time {
	maxValue := MySQLTimeFunctionMaxForScale(scale)
	if value > maxValue {
		return maxValue
	}
	if value < -maxValue {
		return -maxValue
	}
	return value
}

// IsTimeStringOutOfInternalRange classifies every TIME spelling accepted by
// ParseTime. Assignment callers can then apply range policy without maintaining
// a second, incomplete TIME grammar.
func IsTimeStringOutOfInternalRange(value string, scale int32) (negative bool, outOfRange bool) {
	_, _ = parseTime(value, scale, &negative, &outOfRange)
	return negative, outOfRange
}

func isDateType(s string) bool {
	strArr := strings.Split(s, " ")
	if len(strArr) > 1 {
		day := strArr[0]
		if strings.HasPrefix(day, "-") || strings.HasPrefix(day, "+") {
			// Signed day-prefixed TIME values are durations, not datetimes.
			day = day[1:]
		}
		if _, err := strconv.ParseUint(day, 10, 64); err != nil {
			return true
		}
	}

	return false
}
