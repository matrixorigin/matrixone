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
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	SecsPerMinute       = 60
	SecsPerHour         = 60 * SecsPerMinute
	SecsPerDay          = 24 * SecsPerHour
	SecsPerWeek         = 7 * SecsPerDay
	NanoSecsPerSec      = 1000000000 // 10^9
	MicroSecsPerSec     = 1000000    // 10^6
	MillisecsPerSec     = 1000       // 10^3
	nanoSecsPerMicroSec = 1000
	microSecsPerDay     = SecsPerDay * MicroSecsPerSec
	MaxDatetimeYear     = 9999
	MinDatetimeYear     = 1

	minHourInDay, maxHourInDay           = 0, 23
	minMinuteInHour, maxMinuteInHour     = 0, 59
	minSecondInMinute, maxSecondInMinute = 0, 59
)

var (
	scaleVal = []Datetime{1000000, 100000, 10000, 1000, 100, 10, 1}
)

const (
	// DatetimeEpoch is the internal epoch for 0001-01-01 00:00:00.
	DatetimeEpoch = Datetime(0)
	// ZeroDatetime represents MySQL's 0000-00-00 00:00:00 value.
	ZeroDatetime = Datetime(-1)
)

// The Datetime type holds number of microseconds since January 1, year 1 in Gregorian calendar

func (dt Datetime) String() string {
	if dt == ZeroDatetime {
		return "0000-00-00 00:00:00"
	}
	y, m, d, _ := dt.ToDate().Calendar(true)
	hour, minute, sec := dt.Clock()
	// Keep the existing representation for values outside the SQL datetime range.
	if dt < 0 || y < MinDatetimeYear || y > MaxDatetimeYear {
		return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", y, m, d, hour, minute, sec)
	}
	buf := [19]byte{
		'0' + byte(y/1000), '0' + byte(y/100%10), '0' + byte(y/10%10), '0' + byte(y%10), '-',
		'0' + m/10, '0' + m%10, '-',
		'0' + d/10, '0' + d%10, ' ',
		'0' + byte(hour/10), '0' + byte(hour%10), ':',
		'0' + byte(minute/10), '0' + byte(minute%10), ':',
		'0' + byte(sec/10), '0' + byte(sec%10),
	}
	return string(buf[:])
}

func (dt Datetime) String2(scale int32) string {
	if dt == ZeroDatetime || dt < 0 {
		return datetimeString2Slow(dt, scale)
	}
	y, m, d, _ := dt.ToDate().Calendar(true)
	if y < 0 || y > 9999 {
		return datetimeString2Slow(dt, scale)
	}
	hour, minute, sec := dt.Clock()
	var buf [32]byte
	b := appendDateClock(buf[:0], int(y), int(m), int(d), int(hour), int(minute), int(sec))
	if scale > 0 {
		b = appendFraction(b, int64(dt)%MicroSecsPerSec, min(scale, 9))
	}
	return string(b)
}

// datetimeString2Slow is String2 through fmt, for values the fast path does
// not cover: negative values and years outside 0..9999.
func datetimeString2Slow(dt Datetime, scale int32) string {
	if dt == ZeroDatetime {
		if scale > 0 {
			return "0000-00-00 00:00:00." + strings.Repeat("0", int(scale))
		}
		return "0000-00-00 00:00:00"
	}
	y, m, d, _ := dt.ToDate().Calendar(true)
	hour, minute, sec := dt.Clock()

	if scale > 0 {
		msec := int64(dt) % MicroSecsPerSec
		// Format microseconds as 6 digits (max precision we store)
		msecInstr := fmt.Sprintf("%06d", msec)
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

		return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d"+"."+msecInstr, y, m, d, hour, minute, sec)
	}
	return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", y, m, d, hour, minute, sec)
}

// IsCalendarStringCandidate distinguishes supported calendar spellings from
// compact TIME values before callers choose a temporal parser. The separated
// date grammar shares ParseDateCast's delimiter set and requires both date
// separators; this keeps compact TIME fractions such as 1234.5 as durations.
// Only eight- and fourteen-digit compact calendar forms can take precedence
// here; a six-digit spelling can instead be an HHMMSS duration.
func IsCalendarStringCandidate(s string) bool {
	// A complete colon clock is a duration even when its fields also look
	// like a separated date. Decide the family before validating the fields:
	// an invalid minute must not be reinterpreted as a calendar month.
	if IsWholeColonClock(s) {
		return false
	}
	// Short separated years are accepted by ParseDateCast. The ordinary
	// clock spelling is also accepted there as a short year. Recognize the
	// remaining date structure without validating it so an invalid date
	// cannot fall back to TIME.
	for yearLen := 1; yearLen <= 3 && yearLen+3 < len(s); yearLen++ {
		if !isAllDigit(s[:yearLen]) || !isDateDelimiter(s[yearLen]) {
			continue
		}
		for monthLen := 1; monthLen <= 2; monthLen++ {
			second := yearLen + 1 + monthLen
			if second >= len(s) {
				break
			}
			if isAllDigit(s[yearLen+1:second]) && isDateDelimiter(s[second]) {
				return true
			}
		}
	}
	if len(s) >= 5 && isAllDigit(s[:4]) && isDateDelimiter(s[4]) {
		for second := 6; second <= 7 && second < len(s); second++ {
			if isAllDigit(s[5:second]) && isDateDelimiter(s[second]) {
				return true
			}
		}
	}
	whole := s
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		whole = s[:dot]
	}
	if (len(whole) != 8 && len(whole) != 14) || !isAllDigit(whole) {
		return false
	}
	if len(whole) == 8 && whole[0] == '0' {
		// Eight digits can be a compact DATE or a zero-padded TIME. Keep
		// accepted compact dates (including the zero-date sentinel) as dates;
		// an impossible leading-zero calendar belongs to the TIME grammar.
		_, err := ParseDateCast(s)
		return err == nil
	}
	return true
}

// IsWholeColonClock recognizes only a complete H:MM[:SS][.fraction] shape.
// ParseTime remains responsible for the actual field and range checks.
func IsWholeColonClock(s string) bool {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 || i == len(s) || s[i] != ':' {
		return false
	}
	i++
	start := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == start {
		return false
	}
	if i < len(s) && s[i] == ':' {
		i++
		start = i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	return i == len(s)
}

// TemporalStringKind records recognized calendar syntax without converting a
// raw string consumer or taking ownership of its SQL diagnostics.
type TemporalStringKind uint8

const (
	TemporalStringUnknown TemporalStringKind = iota
	TemporalStringDate
	TemporalStringDatetime
)

// ClassifyTemporalString observes the same grammar as ParseDatetime. Recognized
// incomplete calendars retain their shape even when value conversion rejects
// them. Invalid complete calendars and clocks have unknown shape.
func ClassifyTemporalString(s string) TemporalStringKind {
	kind := TemporalStringUnknown
	_, _ = parseDatetime(defaultParseContext, s, 6, &kind, true)
	return kind
}

// Observation failures are discarded by the classifier. Ordinary constructors
// notify the server reporter; reuse a no-report sentinel without per-observation
// error allocation.
var errInvalidTemporal = moerr.NewInvalidInput(moerr.NoReportContext(), "invalid temporal value")

func temporalInvalidInput(ctx context.Context, s string, observe bool) error {
	if observe {
		return errInvalidTemporal
	}
	return moerr.NewInvalidInputf(parseErrorContext(ctx), "invalid datetime value %s", s)
}

func temporalInvalidArg(ctx context.Context, arg, s string, observe bool) error {
	if observe {
		return errInvalidTemporal
	}
	return moerr.NewInvalidArg(parseErrorContext(ctx), arg, s)
}

// ParseDatetime will parse a string to be a Datetime
// Support Format:
// 1. all the Date value
// 2. yyyy-mm-dd hh:mm:ss(.msec)
// now support mm/dd/hh/mm/ss can be single number
// 3. yyyymmddhhmmss(.msec)
// during parsing, the Datetime value will be rounded(away from zero) to the predefined scale, for example:
// Datetime(3) input string   					parsing result
//
//	"1999-09-09 11:11:11.1234"		"1999-09-09 11:11:11.123"
//	"1999-09-09 11:11:11.1235"		"1999-09-09 11:11:11.124"
//	"1999-09-09 11:11:11.9994"      "1999-09-09 11:11:11.999"
//	"1999-09-09 11:11:11.9995"      "1999-09-09 11:11:12.000"
//	"1999-09-09 11:11"              "1999-09-09 11:11:00.000"
//	"1999-09-09 11:11:"             "1999-09-09 11:11:00.000"
func ParseDatetime(s string, scale int32) (Datetime, error) {
	return ParseDatetimeWithContext(defaultParseContext, s, scale)
}

// ParseDatetimeWithContext parses with the caller's error reporting context.
func ParseDatetimeWithContext(ctx context.Context, s string, scale int32) (Datetime, error) {
	return parseDatetime(ctx, s, scale, nil, false)
}

func parseDatetime(ctx context.Context, s string, scale int32, kind *TemporalStringKind, observe bool) (Datetime, error) {
	s = strings.TrimSpace(s)
	if isZeroDatetimeString(s) {
		if kind != nil {
			*kind = zeroDatetimeStringKind(s)
		}
		return ZeroDatetime, nil
	}
	var dtSepIdx int
	if len(s) > 10 && (s[4] == '-' || s[4] == '/' || s[4] == ':') && s[7] == s[4] && (s[10] == ' ' || s[10] == 'T') {
		dtSepIdx = 10
	} else {
		dtSepIdx = strings.IndexAny(s, " T")
	}
	if len(s) < 14 && dtSepIdx < 0 {
		if d, err := parseDateCast(ctx, s, observe, nil); err == nil {
			if kind != nil {
				*kind = TemporalStringDate
			}
			return d.ToDatetime(), nil
		}
		if kind != nil {
			if y, m, d, _, err := parseDateCastComponentsObserved(ctx, strings.TrimSpace(s), observe, nil); err == nil && observedCalendarFields(y, m, d) {
				*kind = TemporalStringDate
			}
		}
		return -1, temporalInvalidInput(ctx, s, observe)
	}
	var year int32
	var month, day, hour, minute, second uint8
	var msec uint32 = 0
	var carry uint32 = 0
	var err error

	if dtSepIdx >= 0 {
		var unum uint64

		// Fast path: standard zero-padded format "yyyy-mm-dd hh:mm:ss[.f...]"
		// or ISO 8601 "yyyy-mm-ddThh:mm:ss[.f...]" with fixed-width fields.
		// Separators at known positions; no slice allocations needed.
		if len(s) >= 19 && (s[4] == '-' || s[4] == '/' || s[4] == ':') && s[7] == s[4] && (s[10] == ' ' || s[10] == 'T') &&
			s[13] == ':' && s[16] == ':' && (len(s) == 19 || s[19] == '.') {
			var num int64
			num, err = strconv.ParseInt(s[0:4], 10, 32)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			year = int32(num)
			unum, err = strconv.ParseUint(s[5:7], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			month = uint8(unum)
			unum, err = strconv.ParseUint(s[8:10], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			day = uint8(unum)
			unum, err = strconv.ParseUint(s[11:13], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			hour = uint8(unum)
			unum, err = strconv.ParseUint(s[14:16], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			minute = uint8(unum)
			unum, err = strconv.ParseUint(s[17:19], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			second = uint8(unum)
			if len(s) == 19 {
				// nothing
			} else if s[19] == '.' {
				msec, carry, err = parseMsec(ctx, s[20:], scale, observe)
				if err != nil {
					return -1, temporalInvalidInput(ctx, s, observe)
				}
			} else {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
		} else {
			// Share the DATE grammar for short years and separated calendar
			// fields. Adding a clock must not change the date's interpretation.
			if dtSepIdx == len(s)-1 {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			// YYMMDD is a complete compact date, not a separated date/clock prefix.
			dateText := strings.TrimSpace(s[:dtSepIdx])
			if len(dateText) == 6 && isAllDigit(dateText) {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			date, dateErr := parseDateCast(ctx, dateText, observe, nil)
			if dateErr != nil || date == ZeroDate {
				if kind != nil {
					// The value parser exits before clock parsing for incomplete
					// dates. Observe components and a valid surrogate clock only
					// for classification; ordinary conversion keeps its error.
					y, m, d, _, componentErr := parseDateCastComponentsObserved(ctx, dateText, observe, nil)
					if componentErr == nil && observedCalendarFields(y, m, d) {
						if _, clockErr := parseDatetime(ctx, "2000-01-01 "+s[dtSepIdx+1:], scale, nil, observe); clockErr == nil {
							*kind = TemporalStringDatetime
						}
					}
				}
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			year, month, day, _ = date.Calendar(true)
			timeStr := s[dtSepIdx+1:]

			// Parse time: split off microseconds
			dotIdx := strings.IndexByte(timeStr, '.')
			hmsStr := timeStr
			if dotIdx >= 0 {
				hmsStr = timeStr[:dotIdx]
			}
			c1 := strings.IndexByte(hmsStr, ':')
			if c1 < 0 {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			c2 := c1 + 1 + strings.IndexByte(hmsStr[c1+1:], ':')
			var secStr string
			if c2 <= c1 {
				// only h:mm — treat seconds as "00"
				if len(hmsStr)-c1-1 == 0 {
					return -1, temporalInvalidInput(ctx, s, observe)
				}
				secStr = "00"
			} else {
				secStr = hmsStr[c2+1:]
				if secStr == "" {
					secStr = "00"
				}
			}
			unum, err = strconv.ParseUint(hmsStr[:c1], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			hour = uint8(unum)
			end := c2
			if c2 <= c1 {
				end = len(hmsStr)
			}
			unum, err = strconv.ParseUint(hmsStr[c1+1:end], 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			minute = uint8(unum)
			unum, err = strconv.ParseUint(secStr, 10, 8)
			if err != nil {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
			second = uint8(unum)
			if dotIdx >= 0 {
				if dotIdx == len(timeStr)-1 {
					return -1, temporalInvalidInput(ctx, s, observe)
				}
				msec, carry, err = parseMsec(ctx, timeStr[dotIdx+1:], scale, observe)
				if err != nil {
					return -1, temporalInvalidInput(ctx, s, observe)
				}
			}
		}
	} else {
		if !isAllDigit(s[:14]) {
			return -1, temporalInvalidInput(ctx, s, observe)
		}
		year = int32(s[0]-'0')*1000 + int32(s[1]-'0')*100 + int32(s[2]-'0')*10 + int32(s[3]-'0')
		month = (s[4]-'0')*10 + (s[5] - '0')
		day = (s[6]-'0')*10 + (s[7] - '0')
		hour = (s[8]-'0')*10 + (s[9] - '0')
		minute = (s[10]-'0')*10 + (s[11] - '0')
		second = (s[12]-'0')*10 + (s[13] - '0')
		if len(s) > 14 {
			if len(s) > 15 && s[14] == '.' {
				msecStr := s[15:]
				msec, carry, err = parseMsec(ctx, msecStr, scale, observe)
				if err != nil {
					return -1, temporalInvalidInput(ctx, s, observe)
				}
			} else {
				return -1, temporalInvalidInput(ctx, s, observe)
			}
		}
	}
	if !ValidDate(year, month, day) || !ValidTimeInDay(hour, minute, second) {
		if kind != nil && ValidTimeInDay(hour, minute, second) && observedCalendarFields(year, month, day) {
			*kind = TemporalStringDatetime
		}
		return -1, temporalInvalidInput(ctx, s, observe)
	}
	result := DatetimeFromClock(year, month, day, hour, minute, second+uint8(carry), msec)
	y, m, d, _ := result.ToDate().Calendar(true)
	if !ValidDate(y, m, d) {
		return -1, temporalInvalidInput(ctx, s, observe)
	}
	if kind != nil {
		*kind = TemporalStringDatetime
	}
	return result, nil
}

func observedCalendarFields(year int32, month, day uint8) bool {
	return year >= 0 && year <= MaxDateYear && month <= MaxMonthInYear && day <= 31 &&
		(month == 0 || day == 0 || ValidCalendarDate(year, month, day))
}

func isZeroDatetimeString(s string) bool {
	return zeroDatetimeStringKind(s) != TemporalStringUnknown
}

func zeroDatetimeStringKind(s string) TemporalStringKind {
	base := s
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		base = s[:dot]
		fraction := s[dot+1:]
		if fraction == "" || !isAllDigit(fraction) {
			return TemporalStringUnknown
		}
		for i := range fraction {
			if fraction[i] != '0' {
				return TemporalStringUnknown
			}
		}
	}
	switch base {
	case "0000-00-00", "00000000":
		return TemporalStringDate
	case "0000-00-00 00:00:00", "0000-00-00T00:00:00", "00000000000000":
		return TemporalStringDatetime
	default:
		return TemporalStringUnknown
	}
}

// validTimeInDay return true if hour, minute and second can be a time during a day
func ValidTimeInDay(h, m, s uint8) bool {
	if h < minHourInDay || h > maxHourInDay {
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

func (dt Datetime) UnixTimestamp(loc *time.Location) int64 {
	if dt == ZeroDatetime {
		return -1
	}
	return dt.ConvertToGoTime(loc).Unix()
}

func DatetimeFromUnix(loc *time.Location, ts int64) Datetime {
	t := time.Unix(ts, 0).In(loc)
	_, offset := t.Zone()
	return Datetime((ts+int64(offset))*MicroSecsPerSec + unixEpochMicroSecs)
}

func DatetimeFromUnixWithNsec(loc *time.Location, sec int64, nsec int64) Datetime {
	t := time.Unix(sec, nsec).In(loc)
	_, offset := t.Zone()
	msec := math.Round(float64(nsec) / 1000)
	return Datetime((sec+int64(offset))*MicroSecsPerSec + int64(msec) + unixEpochMicroSecs)
}

func Now(loc *time.Location) Datetime {
	now := time.Now().In(loc)
	_, offset := now.Zone()
	return Datetime(now.UnixMicro() + int64(offset)*MicroSecsPerSec + unixEpochMicroSecs)
}

func UTC() Datetime {
	return Datetime(time.Now().UnixMicro() + unixEpochMicroSecs)
}

func (dt Datetime) ToDate() Date {
	if dt == ZeroDatetime {
		return ZeroDate
	}
	return Date(dt.sec() / SecsPerDay)
}

// We need to truncate the part after scale position when cast
// between different scale.
func (dt Datetime) ToTime(scale int32) Time {
	// Get today's date (the base date used when converting TIME to DATETIME)
	todayDate := Today(time.UTC)
	todayDatetime := todayDate.ToDatetime()

	// Get the date portion of the datetime
	datePart := dt.ToDate()
	baseDatetime := datePart.ToDatetime()

	// Calculate time difference from the base date
	// If the datetime's date is today or tomorrow (within 1 day), use today as base
	// This preserves times > 24 hours that came from ADDTIME with TIME inputs
	var timeDiff int64
	dateDiff := int64(datePart) - int64(todayDate)
	if dateDiff >= 0 && dateDiff <= 1 {
		// Date is today or tomorrow, calculate from today's date
		timeDiff = int64(dt) - int64(todayDatetime)
	} else {
		// Date is far from today, use the date portion of the datetime
		timeDiff = int64(dt) - int64(baseDatetime)
	}

	// Time type only supports up to 6 digits of microsecond precision
	// For scale > 6, use scale 6 (full microsecond precision)
	if scale >= 6 {
		return Time(timeDiff)
	}

	// truncate the time part
	scaleValInt := int64(scaleVal[scale])
	base := timeDiff / scaleValInt
	if scale < 6 && timeDiff%scaleValInt/int64(scaleVal[scale+1]) >= 5 { // check carry
		base += 1
	}

	return Time(base * scaleValInt)
}

// TruncateToScale truncates a datetime to the given scale (0-6).
// Scale represents fractional seconds precision:
//   - 0: seconds (no fractional part)
//   - 1-5: fractional seconds with corresponding precision
//   - 6: microseconds (full precision, no truncation)
//   - >6: treated as scale 6 (full precision)
func (dt Datetime) TruncateToScale(scale int32) Datetime {
	if dt == ZeroDatetime {
		return ZeroDatetime
	}
	// For scale >= 6, return full precision (no truncation)
	if scale >= 6 {
		return dt
	}

	// Get the date part (seconds since epoch)
	secPart := (dt / MicroSecsPerSec) * MicroSecsPerSec
	// Get the fractional part (microseconds within the second)
	microPart := dt % MicroSecsPerSec

	divisor := scaleVal[scale]
	base := microPart / divisor
	// Round up if the next digit >= 5
	if scale < 6 && microPart%divisor/scaleVal[scale+1] >= 5 {
		base += 1
	}

	return secPart + base*divisor
}

// TruncateToScaleWithoutRounding discards fractional digits without carrying
// into the next second/day. It is used for TIME_TRUNCATE_FRACTIONAL casts.
func (dt Datetime) TruncateToScaleWithoutRounding(scale int32) Datetime {
	if dt == ZeroDatetime || scale >= 6 {
		return dt
	}
	if scale < 0 {
		scale = 0
	}
	divisor := scaleVal[scale]
	return (dt/MicroSecsPerSec)*MicroSecsPerSec + (dt%MicroSecsPerSec)/divisor*divisor
}

func (dt Datetime) Clock() (hour, minute, sec int8) {
	if dt == ZeroDatetime {
		return 0, 0, 0
	}
	t := dt.sec() % SecsPerDay
	hour = int8(t / SecsPerHour)
	minute = int8(t % SecsPerHour / SecsPerMinute)
	sec = int8(t % SecsPerMinute)
	return
}

func (dt Datetime) Sec() int8 {
	_, _, sec := dt.Clock()
	return sec
}

func (dt Datetime) Minute() int8 {
	_, minute, _ := dt.Clock()
	return minute
}

func (dt Datetime) Hour() int8 {
	hour, _, _ := dt.Clock()
	return hour
}

func DatetimeFromClock(year int32, month, day, hour, minute, sec uint8, msec uint32) Datetime {
	days := DateFromCalendar(year, month, day)
	secs := int64(days)*SecsPerDay + int64(hour)*SecsPerHour + int64(minute)*SecsPerMinute + int64(sec)
	return Datetime(secs*MicroSecsPerSec + int64(msec))
}

func (dt Datetime) ConvertToGoTime(loc *time.Location) time.Time {
	value, _ := dt.convertToGoTime(loc)
	return value
}

func (dt Datetime) convertToGoTime(loc *time.Location) (time.Time, bool) {
	if loc == nil {
		loc = time.UTC
	}
	year, mon, day, _ := dt.ToDate().Calendar(true)
	hour, minute, sec := dt.Clock()
	nsec := dt.MicroSec() * 1000
	candidate := time.Date(int(year), time.Month(mon), int(day), int(hour), int(minute), int(sec), int(nsec), loc)
	if loc == time.UTC || dt == ZeroDatetime {
		return candidate, false
	}
	_, offset := candidate.Zone()
	if candidate.UnixMicro()+int64(offset)*MicroSecsPerSec+unixEpochMicroSecs == int64(dt) {
		return candidate, false
	}
	if boundary, ok := dt.nonexistentLocalTimeBoundary(loc, candidate); ok {
		// Preserve the input fractional seconds while moving a nonexistent wall
		// time to the first representable wall time after the DST gap.
		return boundary.Truncate(time.Second).Add(time.Duration(dt.MicroSec()) * time.Microsecond), true
	}
	return candidate, false
}

// IsNonexistentLocalTime reports whether dt is a wall-clock value in a
// forward timezone transition gap. Go's time.Date silently normalizes such
// values according to an implementation-specific rule; SQL timestamp casts
// need to distinguish this case so strict mode can reject it.
func (dt Datetime) IsNonexistentLocalTime(loc *time.Location) bool {
	if dt == ZeroDatetime || loc == nil {
		return false
	}
	_, ok := dt.convertToGoTime(loc)
	return ok
}

func (dt Datetime) nonexistentLocalTimeBoundary(loc *time.Location, candidate time.Time) (time.Time, bool) {
	// Search the transitions around the normalized candidate. ZoneBounds is
	// public and also covers locations with recurring DST extension rules.
	probe := candidate.Add(-48 * time.Hour)
	limit := candidate.Add(48 * time.Hour)
	for n := 0; n < 16; n++ {
		_, end := probe.ZoneBounds()
		if end.IsZero() || end.After(limit) {
			break
		}
		before := end.Add(-time.Microsecond).In(loc)
		after := end.In(loc)
		_, beforeOffset := before.Zone()
		_, afterOffset := after.Zone()
		if afterOffset > beforeOffset {
			beforeWall := DatetimeFromClock(int32(before.Year()), uint8(before.Month()), uint8(before.Day()),
				uint8(before.Hour()), uint8(before.Minute()), uint8(before.Second()), uint32(before.Nanosecond()/1000))
			afterWall := DatetimeFromClock(int32(after.Year()), uint8(after.Month()), uint8(after.Day()),
				uint8(after.Hour()), uint8(after.Minute()), uint8(after.Second()), uint32(after.Nanosecond()/1000))
			if dt >= beforeWall && dt < afterWall {
				return after, true
			}
		}
		probe = end.Add(time.Microsecond)
	}
	return time.Time{}, false
}

func (dt Datetime) AddDateTime(addMonth, addYear int64, timeType TimeType) (Datetime, bool) {
	// corner case: mysql: date_add('2022-01-31',interval 1 month) -> 2022-02-28
	// only in the month year year-month
	oldDate := dt.ToDate()
	y, m, d, _ := oldDate.Calendar(true)
	year := int64(y) + addYear + addMonth/12
	month := int64(m) + addMonth%12
	if month <= 0 {
		year--
		month += 12
	}
	if month > 12 {
		year++
		month -= 12
	}

	y = int32(year)
	m = uint8(month)

	lastDay := LastDay(y, m)
	if lastDay < d {
		d = lastDay
	}

	switch timeType {
	case DateType:
		if !ValidDate(y, m, d) {
			return 0, false
		}
	case DateTimeType, TimeStampType:
		if !ValidDatetime(y, m, d) {
			return 0, false
		}
	}
	newDate := DateFromCalendar(y, m, d)
	return dt + Datetime(newDate-oldDate)*SecsPerDay*MicroSecsPerSec, true
}

// AddInterval now date or datetime use the function to add/sub date,
// we need a bool arg to tell isDate/isDatetime
// date/datetime have different regions, so we don't use same valid function
// return type bool means the if the date/datetime is valid
func (dt Datetime) AddInterval(nums int64, its IntervalType, timeType TimeType) (Datetime, bool) {
	var addMonth, addYear int64
	switch its {
	case MicroSecond:
		if (nums > 0 && int64(dt) > math.MaxInt64-nums) || (nums < 0 && int64(dt) < math.MinInt64-nums) {
			return 0, false
		}
		newDate := dt + Datetime(nums)
		// Datetime zero is 0001-01-01 00:00:00. Values below it can be
		// misread as an in-range calendar date after integer division truncates
		// toward zero, so reject the encoded domain before calendar conversion.
		if newDate < 0 {
			return 0, false
		}
		y, m, d, _ := newDate.ToDate().Calendar(true)
		switch timeType {
		case DateType:
			if !ValidDate(y, m, d) {
				return 0, false
			}
		case DateTimeType, TimeStampType:
			if !ValidDatetime(y, m, d) {
				return 0, false
			}
		}
		return newDate, true
	case Second:
		if nums > math.MaxInt64/MicroSecsPerSec || nums < math.MinInt64/MicroSecsPerSec {
			return 0, false
		}
		nums *= MicroSecsPerSec
	case Minute:
		const multiplier = MicroSecsPerSec * SecsPerMinute
		if nums > math.MaxInt64/multiplier || nums < math.MinInt64/multiplier {
			return 0, false
		}
		nums *= multiplier
	case Hour:
		const multiplier = MicroSecsPerSec * SecsPerHour
		if nums > math.MaxInt64/multiplier || nums < math.MinInt64/multiplier {
			return 0, false
		}
		nums *= multiplier
	case Day:
		const multiplier = MicroSecsPerSec * SecsPerDay
		if nums > math.MaxInt64/multiplier || nums < math.MinInt64/multiplier {
			return 0, false
		}
		nums *= multiplier
	case Week:
		const multiplier = MicroSecsPerSec * SecsPerWeek
		if nums > math.MaxInt64/multiplier || nums < math.MinInt64/multiplier {
			return 0, false
		}
		nums *= multiplier
	case Month:
		addMonth = nums
		return dt.AddDateTime(addMonth, addYear, timeType)
	case Quarter:
		addMonth = 3 * nums
		return dt.AddDateTime(addMonth, addYear, timeType)
	case Year:
		addYear = nums
		return dt.AddDateTime(addMonth, addYear, timeType)
	case Year_Month:
		// Year_Month should be treated as Month (nums already represents months after NormalizeInterval)
		// This handles the case where Year_Month type is directly passed without NormalizeInterval conversion
		addMonth = nums
		return dt.AddDateTime(addMonth, addYear, timeType)
	}

	if (nums > 0 && int64(dt) > math.MaxInt64-nums) || (nums < 0 && int64(dt) < math.MinInt64-nums) {
		return 0, false
	}
	newDate := dt + Datetime(nums)
	if newDate < 0 {
		return 0, false
	}
	y, m, d, _ := newDate.ToDate().Calendar(true)
	if !ValidDatetime(y, m, d) {
		return 0, false
	}
	return newDate, true
}

func (dt Datetime) DateTimeDiffWithUnit(its string, secondDt Datetime) (int64, error) {
	switch its {
	case "microsecond":
		return int64(dt - secondDt), nil
	case "second":
		return (dt - secondDt).sec(), nil
	case "minute":
		return int64(dt-secondDt) / (MicroSecsPerSec * SecsPerMinute), nil
	case "hour":
		return int64(dt-secondDt) / (MicroSecsPerSec * SecsPerHour), nil
	case "day":
		return int64(dt-secondDt) / (MicroSecsPerSec * SecsPerDay), nil
	case "week":
		return int64(dt-secondDt) / (MicroSecsPerSec * SecsPerWeek), nil
	case "month":
		return dt.ConvertToMonth(secondDt), nil
	case "quarter":
		return dt.ConvertToMonth(secondDt) / 3, nil
	case "year":
		return dt.ConvertToMonth(secondDt) / 12, nil
	}
	return 0, moerr.NewInvalidInputNoCtx("invalid time_stamp_unit input")
}

func (dt Datetime) DatetimeMinusWithSecond(secondDt Datetime) int64 {
	return int64((dt - secondDt) / MicroSecsPerSec)
}

func (dt Datetime) ConvertToMonth(secondDt Datetime) int64 {
	leftDate, rightDate := dt.ToDate(), secondDt.ToDate()
	_, leftMonth, leftDay, _ := leftDate.Calendar(true)
	_, rightMonth, rightDay, _ := rightDate.Calendar(true)
	monthDiff := (int64(leftDate.Year())-int64(rightDate.Year()))*12 +
		int64(leftMonth) - int64(rightMonth)
	if monthDiff == 0 {
		return 0
	}

	// TIMESTAMPDIFF counts complete calendar periods. Compare the entire
	// month-day-time tuple so a same-day interval that is short by a
	// microsecond does not look like a complete month. Truncate toward zero
	// for negative intervals as well.
	leftClock := int64(dt.Hour())*3600*MicroSecsPerSec +
		int64(dt.Minute())*60*MicroSecsPerSec +
		int64(dt.Sec())*MicroSecsPerSec + dt.MicroSec()
	rightClock := int64(secondDt.Hour())*3600*MicroSecsPerSec +
		int64(secondDt.Minute())*60*MicroSecsPerSec +
		int64(secondDt.Sec())*MicroSecsPerSec + secondDt.MicroSec()
	if monthDiff > 0 && (leftDay < rightDay || (leftDay == rightDay && leftClock < rightClock)) {
		return monthDiff - 1
	}
	if monthDiff < 0 && (leftDay > rightDay || (leftDay == rightDay && leftClock > rightClock)) {
		return monthDiff + 1
	}
	return monthDiff
}

func (dt Datetime) MicroSec() int64 {
	if dt == ZeroDatetime {
		return 0
	}
	return int64(dt) % MicroSecsPerSec
}

func (dt Datetime) sec() int64 {
	return int64(dt) / MicroSecsPerSec
}

func (dt Datetime) Year() uint16 {
	return dt.ToDate().Year()
}

func (dt Datetime) Month() uint8 {
	return dt.ToDate().Month()
}

func (dt Datetime) Day() uint8 {
	return dt.ToDate().Day()
}

func (dt Datetime) WeekOfYear() (int32, uint8) {
	return dt.ToDate().WeekOfYear()
}

func (dt Datetime) DayOfYear() uint16 {
	return dt.ToDate().DayOfYear()
}

func (dt Datetime) DayOfWeek() Weekday {
	return dt.ToDate().DayOfWeek()
}

func (dt Datetime) DayOfWeek2() Weekday {
	return dt.ToDate().DayOfWeek2()
}

func (dt Datetime) Week(mode int) int {
	return dt.ToDate().Week(mode)
}

// YearWeek returns year and week.
func (dt Datetime) YearWeek(mode int) (year int, week int) {
	return dt.ToDate().YearWeek(mode)
}

func (dt Datetime) ToTimestamp(loc *time.Location) Timestamp {
	value, _ := dt.ToTimestampWithLocalTimeStatus(loc)
	return value
}

// ToTimestampWithLocalTimeStatus converts once and reports a forward-transition
// gap so SQL casts can apply their statement policy to the normalized result.
func (dt Datetime) ToTimestampWithLocalTimeStatus(loc *time.Location) (Timestamp, bool) {
	if dt == ZeroDatetime {
		return ZeroTimestamp, false
	}
	value, nonexistent := dt.convertToGoTime(loc)
	return Timestamp(value.UnixMicro() + unixEpochMicroSecs), nonexistent
}

func (dt Datetime) SecondMicrosecondStr() string {
	result := fmt.Sprintf("%02d", dt.Sec()) + "." + fmt.Sprintf("%06d", dt.MicroSec())
	return result
}

func (dt Datetime) MinuteMicrosecondStr() string {
	result := fmt.Sprintf("%02d", dt.Minute()) + ":" + fmt.Sprintf("%02d", dt.Sec()) + "." + fmt.Sprintf("%06d", dt.MicroSec())
	return result
}

func (dt Datetime) MinuteSecondStr() string {
	result := fmt.Sprintf("%02d", dt.Minute()) + ":" + fmt.Sprintf("%02d", dt.Sec())
	return result
}

func (dt Datetime) HourMicrosecondStr() string {
	result := fmt.Sprintf("%2d", dt.Hour()) + ":" + fmt.Sprintf("%02d", dt.Minute()) + ":" + fmt.Sprintf("%02d", dt.Sec()) + "." + fmt.Sprintf("%06d", dt.MicroSec())
	return result
}

func (dt Datetime) HourSecondStr() string {
	result := fmt.Sprintf("%2d", dt.Hour()) + ":" + fmt.Sprintf("%02d", dt.Minute()) + ":" + fmt.Sprintf("%02d", dt.Sec())
	return result
}

func (dt Datetime) HourMinuteStr() string {
	result := fmt.Sprintf("%2d", dt.Hour()) + ":" + fmt.Sprintf("%02d", dt.Minute())
	return result
}

func (dt Datetime) DayMicrosecondStr() string {
	result := fmt.Sprintf("%02d", dt.Day()) + " " + dt.HourMicrosecondStr()
	return result
}

func (dt Datetime) DaySecondStr() string {
	result := fmt.Sprintf("%02d", dt.Day()) + " " + dt.HourSecondStr()
	return result
}

func (dt Datetime) DayMinuteStr() string {
	result := fmt.Sprintf("%02d", dt.Day()) + " " + dt.HourMinuteStr()
	return result
}

func (dt Datetime) DayHourStr() string {
	result := fmt.Sprintf("%02d", dt.Day()) + " " + fmt.Sprintf("%02d", dt.Hour())
	return result
}

func (dt Datetime) YearMonthStr() string {
	result := fmt.Sprintf("%04d", dt.Year()) + " " + fmt.Sprintf("%02d", dt.Month())
	return result
}

// date[0001-01-01 00:00:00 to 9999-12-31 23:59:59]
func ValidDatetime(year int32, month, day uint8) bool {
	if year >= MinDatetimeYear && year <= MaxDatetimeYear {
		if MinMonthInYear <= month && month <= MaxMonthInYear {
			if day > 0 {
				if isLeap(year) {
					return day <= leapYearMonthDays[month-1]
				} else {
					return day <= flatYearMonthDays[month-1]
				}
			}
		}
	}
	return false
}

func (dt Datetime) SecsSinceUnixEpoch() int64 {
	return (int64(dt) - unixEpochMicroSecs) / MicroSecsPerSec
}

func (dt Datetime) ToDecimal64() Decimal64 {
	return Decimal64(int64(dt) - unixEpochMicroSecs)
}

func (dt Datetime) ToDecimal128() Decimal128 {
	return Decimal128{uint64(int64(dt) - unixEpochMicroSecs), 0}
}
