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
	"math"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	lastDatetime     = types.DatetimeFromClock(9999, 12, 31, 23, 59, 59, 999999)
	errTemporalRange = moerr.NewOutOfRangeNoCtx("datetime", "maximum")
)

// Only the calendar units need month-end clamping. Bound them before the
// calendar implementation narrows a computed year to int32.
func calendarInterval(start types.Datetime, delta int64, unit types.IntervalType) (types.Datetime, error) {
	if start < 0 || start > lastDatetime {
		return 0, errTemporalRange
	}
	var factor int64
	switch unit {
	case types.Day:
		factor = types.SecsPerDay * types.MicroSecsPerSec
	case types.Week:
		factor = types.SecsPerWeek * types.MicroSecsPerSec
	case types.Year, types.Quarter, types.Month, types.Year_Month:
		const maxMonths = 12 * types.MaxDatetimeYear
		if delta < -maxMonths || delta > maxMonths {
			return 0, errTemporalRange
		}
		dt, ok := start.AddInterval(delta, unit, types.DateTimeType)
		if !ok {
			return 0, errTemporalRange
		}
		return dt, nil
	default:
		factor = clockMicros(unit)
	}
	// Check before scaling, including MinInt64. The remaining addition
	// is bounded by twice the span of the supported calendar.
	limit := int64(lastDatetime) / factor
	if delta < -limit || delta > limit {
		return 0, errTemporalRange
	}
	dt := start + types.Datetime(delta*factor)
	if dt < 0 || dt > lastDatetime {
		return 0, errTemporalRange
	}
	return dt, nil
}

func dateInterval(start types.Date, delta int64, unit types.IntervalType) (types.Date, error) {
	if start == types.ZeroDate || delta == math.MaxInt64 || delta == math.MinInt64 {
		return 0, errTemporalRange
	}
	if err := types.JudgeIntervalNumOverflow(delta, unit); err != nil {
		return 0, err
	}
	dt, err := calendarInterval(start.ToDatetime(), delta, unit)
	if err != nil {
		return 0, err
	}
	return dt.ToDate(), nil
}

func timestampInterval(loc *time.Location, start types.Timestamp, delta int64, unit types.IntervalType) (types.Timestamp, error) {
	if start == types.ZeroTimestamp {
		return 0, errTemporalRange
	}
	dt, err := calendarInterval(start.ToDatetime(loc), delta, unit)
	if err != nil {
		return 0, err
	}
	// TIMESTAMPADD on this branch also supports pre-1970 civil dates.
	return dt.ToTimestamp(loc), nil
}

func stringInterval(start string, delta int64, unit types.IntervalType) (types.Datetime, error) {
	if delta == math.MaxInt64 || types.JudgeIntervalNumOverflow(delta, unit) != nil {
		return 0, errTemporalRange
	}
	dt, err := types.ParseDatetime(start, 6)
	if err != nil {
		if _, timeErr := types.ParseTime(start, 6); timeErr == nil {
			return 0, errTemporalRange
		}
		return 0, err
	}
	return calendarInterval(dt, delta, unit)
}

func intervalScale(start *vector.Vector, unit types.IntervalType) int32 {
	if unit == types.MicroSecond {
		return 6
	}
	return start.GetType().Scale
}

// DATE_ADD and DATE_SUB receive a single normalized unit from the binder.
func intervalUnitOf(v *vector.Vector) types.IntervalType {
	if v.Length() == 0 || v.IsNull(0) {
		return types.IntervalTypeInvalid
	}
	return types.IntervalType(vector.GetFixedAtNoTypeCheck[int64](v, 0))
}

// DATE_ADD and DATE_SUB use MaxInt64 as a failed interval parse marker.
// Check it before subtraction changes the sign.
func fixedInterval[T types.FixedSizeTExceptStrType](
	start, interval *vector.Vector, rs *vector.FunctionResult[T], length int, sel *FunctionSelectList,
	unit types.IntervalType, subtract bool, apply func(T, int64, types.IntervalType) (T, error),
) error {
	if unit == types.IntervalTypeInvalid && length > 0 {
		rs.SetNullResult(uint64(length))
		return nil
	}
	if !prepareStrictResult(rs, length, sel, start, interval) {
		return nil
	}
	rs.UseOptFunctionParamFrame(2)
	values := vector.OptGetParamFromWrapper[T](rs, 0, start)
	deltas := vector.OptGetParamFromWrapper[int64](rs, 1, interval)
	out := rs.GetResultVector()
	data := vector.MustFixedColNoTypeCheck[T](out)
	ns := out.GetNulls()
	masked := !ns.EmptyByFlag()
	for i := uint64(0); i < uint64(length); i++ {
		if masked && ns.Contains(i) {
			continue
		}
		v, _ := values.GetValue(i)
		delta, _ := deltas.GetValue(i)
		if delta == math.MaxInt64 || delta == math.MinInt64 {
			ns.Add(i)
			continue
		}
		if subtract {
			delta = -delta
		}
		value, err := apply(v, delta, unit)
		if err == errTemporalRange {
			ns.Add(i)
			continue
		}
		if err != nil {
			return err
		}
		data[i] = value
	}
	return nil
}

func datetimeIntervals(
	start, interval *vector.Vector, result vector.FunctionResultWrapper,
	length int, sel *FunctionSelectList, unit types.IntervalType, subtract bool, scale int32,
) error {
	rs := vector.MustFunctionResult[types.Datetime](result)
	rs.TempSetType(types.New(types.T_datetime, 0, scale))
	return fixedInterval(start, interval, rs, length, sel, unit, subtract, calendarInterval)
}

func timestampIntervals(
	start, interval *vector.Vector, result vector.FunctionResultWrapper, proc *process.Process,
	length int, sel *FunctionSelectList, unit types.IntervalType, subtract bool,
) error {
	rs := vector.MustFunctionResult[types.Timestamp](result)
	rs.TempSetType(types.New(types.T_timestamp, 0, intervalScale(start, unit)))
	loc := proc.GetSessionInfo().TimeZone
	if loc == nil {
		loc = time.Local
	}
	return fixedInterval(start, interval, rs, length, sel, unit, subtract, func(ts types.Timestamp, n int64, u types.IntervalType) (types.Timestamp, error) {
		return timestampInterval(loc, ts, n, u)
	})
}

func integerDateInterval(start int32, delta int64, unit types.IntervalType) (int32, error) {
	date, err := intToDate(start)
	if err != nil {
		return 0, errTemporalRange
	}
	d, err := dateInterval(date, delta, unit)
	if err != nil {
		return 0, err
	}
	return dateToInt(d), nil
}

func dateIntIntervals(args []*vector.Vector, result vector.FunctionResultWrapper, length int, sel *FunctionSelectList, subtract bool) error {
	unit := intervalUnitOf(args[2])
	if unit != types.IntervalTypeInvalid && !types.UnitIsDayOrLarger(unit) {
		return moerr.NewInvalidInputNoCtx("INT date does not support sub-day interval (HOUR/MINUTE/SECOND); cast to DATETIME first")
	}
	return fixedInterval(args[0], args[1], vector.MustFunctionResult[int32](result), length, sel, unit, subtract, integerDateInterval)
}

func dateTimeUnit(unit types.IntervalType) bool {
	return unit == types.MicroSecond || unit == types.Second || unit == types.Minute || unit == types.Hour
}

// TIMESTAMPADD only prints nonzero microseconds for MICROSECOND.
// DATE_ADD and DATE_SUB preserve the input's fractional precision.
func formatDateInterval(s string, delta int64, unit types.IntervalType, timestampAdd bool) (string, error) {
	hasTime := strings.ContainsAny(s, " :")
	if timestampAdd && !dateTimeUnit(unit) && !hasTime {
		if d, err := types.ParseDateCast(s); err == nil {
			v, err := dateInterval(d, delta, unit)
			if err != nil {
				return "", err
			}
			return v.String(), nil
		}
	}
	dt, err := stringInterval(s, delta, unit)
	if err != nil {
		return "", err
	}
	var scale int32
	if timestampAdd {
		if unit == types.MicroSecond && dt.MicroSec() != 0 {
			scale = 6
		}
	} else {
		if !hasTime && !dateTimeUnit(unit) && !(len(s) >= 14 && isAllDigits(s)) {
			return dt.ToDate().String(), nil
		}
		if unit == types.MicroSecond || strings.Contains(s, ".") {
			scale = 6
		}
	}
	return dt.String2(scale), nil
}

func stringIntervals(
	start, interval *vector.Vector, result vector.FunctionResultWrapper,
	length int, sel *FunctionSelectList, unit types.IntervalType, functionID int,
) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	if unit == types.IntervalTypeInvalid && length > 0 {
		rs.SetNullResult(uint64(length))
		return nil
	}
	if !prepareStrictResult(rs, length, sel, start, interval) {
		return nil
	}
	rs.UseOptFunctionParamFrame(2)
	values := vector.OptGetBytesParamFromWrapper(rs, 0, start)
	deltas := vector.OptGetParamFromWrapper[int64](rs, 1, interval)
	ns := rs.GetResultVector().GetNulls()
	for i := uint64(0); i < uint64(length); i++ {
		delta, _ := deltas.GetValue(i)
		if ns.Contains(i) || delta == math.MaxInt64 || delta == math.MinInt64 {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if functionID == DATE_SUB {
			delta = -delta
		}
		v, _ := values.GetStrValue(i)
		text, err := formatDateInterval(functionUtil.QuickBytesToStr(v), delta, unit, functionID == TIMESTAMPADD)
		if err != nil && err != errTemporalRange {
			return err
		}
		if appendErr := rs.AppendBytes([]byte(text), err != nil); appendErr != nil {
			return appendErr
		}
	}
	return nil
}

func DateAdd(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return fixedInterval(args[0], args[1], vector.MustFunctionResult[types.Date](result), length, sel, intervalUnitOf(args[2]), false, dateInterval)
}

func DateSub(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return fixedInterval(args[0], args[1], vector.MustFunctionResult[types.Date](result), length, sel, intervalUnitOf(args[2]), true, dateInterval)
}

func DatetimeAdd(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	unit := intervalUnitOf(args[2])
	return datetimeIntervals(args[0], args[1], result, length, sel, unit, false, intervalScale(args[0], unit))
}

func DatetimeSub(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	unit := intervalUnitOf(args[2])
	return datetimeIntervals(args[0], args[1], result, length, sel, unit, true, intervalScale(args[0], unit))
}

func TimestampAdd(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	return timestampIntervals(args[0], args[1], result, proc, length, sel, intervalUnitOf(args[2]), false)
}

func TimestampSub(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	return timestampIntervals(args[0], args[1], result, proc, length, sel, intervalUnitOf(args[2]), true)
}

func DateStringAdd(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return stringIntervals(args[0], args[1], result, length, sel, intervalUnitOf(args[2]), DATE_ADD)
}

func DateStringSub(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return stringIntervals(args[0], args[1], result, length, sel, intervalUnitOf(args[2]), DATE_SUB)
}

func DateIntAdd(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return dateIntIntervals(args, result, length, sel, false)
}

func DateIntSub(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return dateIntIntervals(args, result, length, sel, true)
}

func intToDate(v int32) (types.Date, error) {
	year := v / 10000
	month := uint8((v % 10000) / 100)
	day := uint8(v % 100)
	if !types.ValidDate(year, month, day) {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
	return types.DateFromCalendar(year, month, day), nil
}

func dateToInt(d types.Date) int32 {
	year, month, day, _ := d.Calendar(true)
	return year*10000 + int32(month)*100 + int32(day)
}

// TimestampAddDate uses one result type for the batch. Any time unit promotes
// DATE to DATETIME, with microsecond precision if any row needs it.
func TimestampAddDate(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	if length == 0 {
		return nil
	}
	if sel.skipsBatch(length) {
		result.GetResultVector().GetNulls().AddRange(0, uint64(length))
		return nil
	}
	units := vector.GenerateFunctionStrParameter(ivecs[0])
	constant := ivecs[0].IsConst()
	unitCount := length
	if constant {
		unitCount = 1
	}

	// Validate all units before doing arithmetic, including rows with NULL dates.
	var unit types.IntervalType
	typ := types.T_date.ToType()
	for i := uint64(0); i < uint64(unitCount); i++ {
		if !constant && !sel.ShouldEvalAllRow() && sel.Contains(i) {
			continue
		}
		str, null := units.GetStrValue(i)
		if null && !constant {
			continue
		}
		var err error
		unit, err = types.IntervalTypeOf(functionUtil.QuickBytesToStr(str))
		if err != nil {
			return err
		}
		switch unit {
		case types.MicroSecond:
			typ = types.New(types.T_datetime, 0, 6)
		case types.Hour, types.Minute, types.Second:
			typ = types.New(types.T_datetime, 0, typ.Scale)
		}
	}

	// The vector can change width across batches while the wrapper stays the same.
	vec := result.GetResultVector()
	if vec.GetType().Oid != typ.Oid {
		if err := vec.SetTypeAndFixData(typ, proc.GetMPool()); err != nil {
			return err
		}
	} else if typ.Oid == types.T_datetime {
		vec.SetType(typ)
	}

	var dateResult []types.Date
	var datetimeResult []types.Datetime
	if typ.Oid == types.T_date {
		dateResult = vector.MustFixedColNoTypeCheck[types.Date](vec)
	} else {
		datetimeResult = vector.MustFixedColNoTypeCheck[types.Datetime](vec)
	}

	dates := vector.GenerateFunctionFixedTypeParameter[types.Date](ivecs[2])
	intervals := vector.GenerateFunctionFixedTypeParameter[int64](ivecs[1])
	nulls := vec.GetNulls()
	for i := uint64(0); i < uint64(length); i++ {
		if !sel.ShouldEvalAllRow() && sel.Contains(i) {
			nulls.Add(i)
			continue
		}
		date, dateNull := dates.GetValue(i)
		interval, intervalNull := intervals.GetValue(i)
		if dateNull || intervalNull {
			nulls.Add(i)
			continue
		}
		if !constant {
			str, null := units.GetStrValue(i)
			if null {
				nulls.Add(i)
				continue
			}
			var err error
			unit, err = types.IntervalTypeOf(functionUtil.QuickBytesToStr(str))
			if err != nil {
				return err
			}
		}

		if typ.Oid == types.T_date {
			value, err := dateInterval(date, interval, unit)
			if err == nil {
				dateResult[i] = value
				continue
			}
			if err != errTemporalRange {
				return err
			}
		} else {
			value, err := calendarInterval(date.ToDatetime(), interval, unit)
			if err == nil {
				datetimeResult[i] = value
				continue
			}
			if err != errTemporalRange {
				return err
			}
		}
		nulls.Add(i)
	}
	return nil
}

func timestampAddUnitOf(proc *process.Process, v *vector.Vector) (types.IntervalType, error) {
	if !v.IsConst() {
		return 0, moerr.NewInvalidArg(proc.Ctx, "timestampadd unit", "not constant")
	}
	s, _ := vector.GenerateFunctionStrParameter(v).GetStrValue(0)
	return types.IntervalTypeOf(functionUtil.QuickBytesToStr(s))
}

func TimestampAddDatetime(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	if length == 0 {
		return nil
	}
	if sel.skipsBatch(length) {
		vector.MustFunctionResult[types.Datetime](result).SetNullResult(uint64(length))
		return nil
	}
	unit, err := timestampAddUnitOf(proc, args[0])
	if err != nil {
		return err
	}
	// A nonzero scale keeps DATETIME distinct from DATE on the wire.
	return datetimeIntervals(args[2], args[1], result, length, sel, unit, false, max(1, intervalScale(args[2], unit)))
}

func TimestampAddTimestamp(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	if length == 0 {
		return nil
	}
	if sel.skipsBatch(length) {
		vector.MustFunctionResult[types.Timestamp](result).SetNullResult(uint64(length))
		return nil
	}
	unit, err := timestampAddUnitOf(proc, args[0])
	if err != nil {
		return err
	}
	return timestampIntervals(args[2], args[1], result, proc, length, sel, unit, false)
}

func TimestampAddString(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	if length == 0 {
		return nil
	}
	if sel.skipsBatch(length) {
		vector.MustFunctionResult[types.Varlena](result).SetNullResult(uint64(length))
		return nil
	}
	unit, err := timestampAddUnitOf(proc, args[0])
	if err != nil {
		return err
	}
	return stringIntervals(args[2], args[1], result, length, sel, unit, TIMESTAMPADD)
}

func shiftTime(v types.Time, delta int64) (types.Time, error) {
	if delta > 0 && int64(v) > math.MaxInt64-delta || delta < 0 && int64(v) < math.MinInt64-delta {
		return 0, errTemporalRange
	}
	sum := v + types.Time(delta)
	const limit = (types.MaxHourInTime + 1) * types.SecsPerHour * types.MicroSecsPerSec
	if sum <= -limit || sum >= limit {
		return 0, errTemporalRange
	}
	return sum, nil
}

// Intervals normalized to microseconds already carry the storage unit.
func clockMicros(unit types.IntervalType) int64 {
	switch unit {
	case types.Second:
		return types.MicroSecsPerSec
	case types.Minute:
		return types.SecsPerMinute * types.MicroSecsPerSec
	case types.Hour:
		return types.SecsPerHour * types.MicroSecsPerSec
	default:
		return 1
	}
}

func timeInterval(v types.Time, delta int64, unit types.IntervalType) (types.Time, error) {
	// Preserve the TIME overload's unit handling and explicit interval errors.
	if err := types.JudgeIntervalNumOverflow(delta, unit); err != nil {
		return 0, err
	}
	factor := clockMicros(unit)
	// Hours have the largest scale. Smaller deltas always fit before addition.
	if factor != 1 && (delta < -types.MaxHourInTime || delta > types.MaxHourInTime) {
		// Combine whole units before scaling. Keep the signed remainder:
		// even one microsecond can bring a boundary result back into range.
		whole := int64(v) / factor
		maxWhole := math.MaxInt64 / factor
		if delta < -maxWhole-whole || delta > maxWhole-whole {
			return 0, errTemporalRange
		}
		delta += whole
		v %= types.Time(factor)
	}
	return shiftTime(v, delta*factor)
}

func timeIntervals(args []*vector.Vector, result vector.FunctionResultWrapper, length int, sel *FunctionSelectList, subtract bool) error {
	unit := intervalUnitOf(args[2])
	rs := vector.MustFunctionResult[types.Time](result)
	rs.TempSetType(types.New(types.T_time, 0, intervalScale(args[0], unit)))
	return fixedInterval(args[0], args[1], rs, length, sel, unit, subtract, timeInterval)
}

func TimeAdd(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return timeIntervals(args, result, length, sel, false)
}

func TimeSub(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, sel *FunctionSelectList) error {
	return timeIntervals(args, result, length, sel, true)
}

func AddTime(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	return timeArithmetic(args, result, proc, length, sel, false)
}

func SubTime(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	return timeArithmetic(args, result, proc, length, sel, true)
}

func timeArithmetic(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList, subtract bool) error {
	start := args[0]
	scale := start.GetType().Scale
	result.UseOptFunctionParamFrame(2)
	switch oid := start.GetType().Oid; oid {
	case types.T_time:
		rs := vector.MustFunctionResult[types.Time](result)
		rs.TempSetType(types.New(oid, 0, scale))
		times := vector.OptGetParamFromWrapper[types.Time](rs, 0, start)
		return durationRows(args, rs, length, sel, scale, subtract, func(row uint64, delta int64) (types.Time, error) {
			v, _ := times.GetValue(row)
			return shiftTime(v, delta)
		})
	case types.T_timestamp:
		rs := vector.MustFunctionResult[types.Timestamp](result)
		rs.TempSetType(types.New(oid, 0, scale))
		loc := proc.GetSessionInfo().TimeZone
		if loc == nil {
			loc = time.Local
		}
		timestamps := vector.OptGetParamFromWrapper[types.Timestamp](rs, 0, start)
		return durationRows(args, rs, length, sel, scale, subtract, func(row uint64, delta int64) (types.Timestamp, error) {
			ts, _ := timestamps.GetValue(row)
			return timestampInterval(loc, ts, delta, types.MicroSecond)
		})
	case types.T_datetime:
		rs := vector.MustFunctionResult[types.Datetime](result)
		rs.TempSetType(types.New(oid, 0, scale))
		datetimes := vector.OptGetParamFromWrapper[types.Datetime](rs, 0, start)
		return durationRows(args, rs, length, sel, scale, subtract, func(row uint64, delta int64) (types.Datetime, error) {
			dt, _ := datetimes.GetValue(row)
			return calendarInterval(dt, delta, types.MicroSecond)
		})
	case types.T_char, types.T_varchar, types.T_text:
		rs := vector.MustFunctionResult[types.Datetime](result)
		rs.TempSetType(types.New(types.T_datetime, 0, 6))
		text := vector.OptGetBytesParamFromWrapper(rs, 0, start)
		return durationRows(args, rs, length, sel, 6, subtract, func(row uint64, delta int64) (types.Datetime, error) {
			b, _ := text.GetStrValue(row)
			s := functionUtil.QuickBytesToStr(b)
			dt, err := types.ParseDatetime(s, 6)
			if err != nil {
				v, err := types.ParseTime(s, 6)
				if err != nil {
					return 0, errTemporalRange
				}
				dt = v.ToDatetime(6)
			}
			return calendarInterval(dt, delta, types.MicroSecond)
		})
	default:
		name := "addtime"
		if subtract {
			name = "subtime"
		}
		return moerr.NewInvalidInputf(proc.Ctx, "%s: unsupported type %v", name, oid)
	}
}

func durationRows[T types.FixedSizeTExceptStrType](
	args []*vector.Vector, rs *vector.FunctionResult[T], length int, sel *FunctionSelectList,
	scale int32, subtract bool, eval func(uint64, int64) (T, error),
) error {
	if !prepareStrictResult(rs, length, sel, args...) {
		return nil
	}
	durations := vector.OptGetBytesParamFromWrapper(rs, 1, args[1])
	out := rs.GetResultVector()
	ns := out.GetNulls()
	data := vector.MustFixedColNoTypeCheck[T](out)
	var delta int64
	ready := false
	for i := uint64(0); i < uint64(length); i++ {
		if ns.Contains(i) {
			continue
		}
		if !ready {
			text, _ := durations.GetStrValue(i)
			d, err := types.ParseTime(functionUtil.QuickBytesToStr(text), scale)
			if err != nil || (subtract && d == math.MinInt64) {
				if args[1].IsConst() {
					rs.SetNullResult(uint64(length))
					return nil
				}
				ns.Add(i)
				continue
			}
			delta = int64(d)
			if subtract {
				delta = -delta
			}
			ready = args[1].IsConst()
		}
		value, err := eval(i, delta)
		if err == errTemporalRange {
			ns.Add(i)
			continue
		}
		if err != nil {
			return err
		}
		data[i] = value
	}
	return nil
}
