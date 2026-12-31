// Copyright 2023 Matrix Origin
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
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func timestampAddUnit(unit string) FunctionTestInput {
	return NewFunctionTestConstInput(types.T_varchar.ToType(), []string{unit}, nil)
}

func timestampAddInterval(n int64) FunctionTestInput {
	return NewFunctionTestConstInput(types.T_int64.ToType(), []int64{n}, nil)
}

func checkTimestampAdd(t *testing.T, fn fEvalFn, unit, interval, start FunctionTestInput, want FunctionTestResult) *vector.Vector {
	t.Helper()
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	tc := NewFunctionTestCase(proc, []FunctionTestInput{unit, interval, start}, want, fn)
	for _, v := range tc.parameters {
		t.Cleanup(func() { v.Free(proc.Mp()) })
	}
	check := func() {
		t.Helper()
		t.Cleanup(tc.result.Free)
		ok, msg := tc.Run()
		require.True(t, ok, msg)
		require.Equal(t, want.typ.Scale, tc.GetResultVectorDirectly().GetType().Scale)
	}
	check()
	if start.typ.Oid == types.T_date {
		// Both the binder's DATE and the overload's DATETIME can be the initial type.
		other := types.T_datetime
		if want.typ.Oid == types.T_datetime {
			other = types.T_date
		}
		tc.result = vector.NewFunctionResultWrapper(other.ToType(), proc.Mp())
		check()
	}
	return tc.GetResultVectorDirectly()
}

func TestTimestampAddRetType(t *testing.T) {
	for _, unit := range []types.T{types.T_varchar, types.T_char} {
		for _, input := range []types.T{types.T_date, types.T_datetime} {
			fn, err := GetFunctionByName(t.Context(), "timestampadd", []types.Type{
				unit.ToType(), types.T_int64.ToType(), input.ToType(),
			})
			require.NoError(t, err)
			_, cast := fn.ShouldDoImplicitTypeCast()
			require.False(t, cast)
			require.Equal(t, types.T_datetime, fn.GetReturnType().Oid)
		}
	}
}

func TestTimestampAddDate(t *testing.T) {
	const day = "2024-12-20"
	for _, tc := range []struct {
		start, unit string
		n           int64
		want        string
	}{
		{day, "DAY", 5, "2024-12-25"},
		{day, "day", 5, "2024-12-25"},
		{day, "DAY", -5, "2024-12-15"},
		{day, "DAY", 10000, "2052-05-07"},
		{day, "WEEK", 1, "2024-12-27"},
		{day, "MONTH", 1, "2025-01-20"},
		{day, "QUARTER", 1, "2025-03-20"},
		{day, "YEAR", 1, "2025-12-20"},
		{"2024-01-31", "MONTH", 1, "2024-02-29"},
		{"2024-02-29", "YEAR", 1, "2025-02-28"},
		{"0001-01-01", "DAY", 0, "0001-01-01"},
		{"0001-01-01", "DAY", 1, "0001-01-02"},
	} {
		t.Run(fmt.Sprintf("%s/%s/%d", tc.start, tc.unit, tc.n), func(t *testing.T) {
			start, err := types.ParseDateCast(tc.start)
			require.NoError(t, err)
			want, err := types.ParseDateCast(tc.want)
			require.NoError(t, err)
			checkTimestampAdd(t, TimestampAddDate, timestampAddUnit(tc.unit), timestampAddInterval(tc.n),
				NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{start}, nil),
				NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{want}, nil))
		})
	}
}

func TestTimestampAddDateTimeUnits(t *testing.T) {
	for _, tc := range []struct {
		unit  string
		n     int64
		want  string
		scale int32
	}{
		{"HOUR", 2, "2024-12-20 02:00:00", 0},
		{"MINUTE", 30, "2024-12-20 00:30:00", 0},
		{"SECOND", 45, "2024-12-20 00:00:45", 0},
		{"MICROSECOND", 1000000, "2024-12-20 00:00:01.000000", 6},
		{"MICROSECOND", -1, "2024-12-19 23:59:59.999999", 6},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.unit, tc.n), func(t *testing.T) {
			want, err := types.ParseDatetime(tc.want, tc.scale)
			require.NoError(t, err)
			v := checkTimestampAdd(t, TimestampAddDate, timestampAddUnit(tc.unit), timestampAddInterval(tc.n),
				NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{types.DateFromCalendar(2024, 12, 20)}, nil),
				NewFunctionTestResult(types.New(types.T_datetime, 0, tc.scale), false, []types.Datetime{want}, nil))
			got := vector.GetFixedAtNoTypeCheck[types.Datetime](v, 0)
			require.Equal(t, tc.want, got.String2(tc.scale))
			if tc.n == 1000000 {
				require.Equal(t, "2024-12-20 00:00:01", got.String2(0))
			}
		})
	}
}

func TestTimestampAddDateRange(t *testing.T) {
	minDate := types.DateFromCalendar(1, 1, 1)
	maxDate := types.DateFromCalendar(9999, 12, 31)
	for _, tc := range []struct {
		date types.Date
		unit string
		n    int64
		out  types.T
	}{
		{minDate, "DAY", -3, types.T_date},
		{minDate, "DAY", -1, types.T_date},
		{minDate, "WEEK", -1, types.T_date},
		{minDate, "MONTH", -1, types.T_date},
		{minDate, "YEAR", -1, types.T_date},
		{minDate, "HOUR", -24, types.T_datetime},
		{minDate, "MINUTE", -60, types.T_datetime},
		{minDate, "SECOND", -1, types.T_datetime},
		{maxDate, "DAY", 1, types.T_date},
		{maxDate, "HOUR", 24, types.T_datetime},
	} {
		t.Run(fmt.Sprintf("%s/%s/%d", tc.date, tc.unit, tc.n), func(t *testing.T) {
			var want any = []types.Date{0}
			if tc.out == types.T_datetime {
				want = []types.Datetime{0}
			}
			checkTimestampAdd(t, TimestampAddDate, timestampAddUnit(tc.unit), timestampAddInterval(tc.n),
				NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{tc.date}, nil),
				NewFunctionTestResult(tc.out.ToType(), false, want, []bool{true}))
		})
	}
}

func TestTimestampAddDateColumns(t *testing.T) {
	d := types.DateFromCalendar(2024, 12, 20)
	day := timestampAddUnit("DAY")
	hour := timestampAddUnit("HOUR")
	dates := NewFunctionTestInput(types.T_date.ToType(), []types.Date{d, d, d}, []bool{false, true, false})
	deltas := NewFunctionTestInput(types.T_int64.ToType(), []int64{5, 5, 5}, []bool{false, false, true})
	checkTimestampAdd(t, TimestampAddDate, day, deltas, dates,
		NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{d + 5, 0, 0}, []bool{false, true, true}))
	checkTimestampAdd(t, TimestampAddDate, day, deltas, NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{d}, nil),
		NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{d + 5, d + 5, 0}, []bool{false, false, true}))
	checkTimestampAdd(t, TimestampAddDate, day, timestampAddInterval(5), dates,
		NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{d + 5, 0, d + 5}, []bool{false, true, false}))
	atTwo := types.DatetimeFromClock(2024, 12, 20, 2, 0, 0, 0)
	checkTimestampAdd(t, TimestampAddDate, hour, timestampAddInterval(2), dates,
		NewFunctionTestResult(types.T_datetime.ToType(), false, []types.Datetime{atTwo, 0, atTwo}, []bool{false, true, false}))
}

func TestTimestampAddDateCharUnit(t *testing.T) {
	d := types.DateFromCalendar(2024, 1, 1)
	input := NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{d}, nil)
	checkTimestampAdd(t, TimestampAddDate, NewFunctionTestConstInput(types.T_char.ToType(), []string{"DAY"}, nil),
		timestampAddInterval(1), input, NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{d + 1}, nil))
	checkTimestampAdd(t, TimestampAddDate, NewFunctionTestConstInput(types.T_char.ToType(), []string{"HOUR"}, nil),
		timestampAddInterval(1), input, NewFunctionTestResult(types.T_datetime.ToType(), false,
			[]types.Datetime{types.DatetimeFromClock(2024, 1, 1, 1, 0, 0, 0)}, nil))
}

func TestTimestampAddNonConstantUnit(t *testing.T) {
	d := types.DateFromCalendar(2024, 1, 1)
	dt, next := d.ToDatetime(), (d + 1).ToDatetime()
	const hour = types.SecsPerHour * types.MicroSecsPerSec
	const minute = types.SecsPerMinute * types.MicroSecsPerSec
	dates := types.T_date.ToType()
	times := types.T_datetime.ToType()
	micros := types.New(types.T_datetime, 0, 6)
	for _, tc := range []struct {
		units []string
		nulls []bool
		typ   types.Type
		want  any
	}{
		{[]string{"DAY", "DAY"}, nil, dates, []types.Date{d + 1, d + 3}},
		{[]string{"DAY", "WEEK"}, nil, dates, []types.Date{d + 1, d + 15}},
		{[]string{"DAY", "MONTH"}, nil, dates, []types.Date{d + 1, types.DateFromCalendar(2024, 3, 2)}},
		{[]string{"DAY", "HOUR"}, nil, times, []types.Datetime{next, next + 2*hour}},
		{[]string{"HOUR", "MINUTE"}, nil, times, []types.Datetime{dt + hour, next + 2*minute}},
		{[]string{"HOUR", "SECOND"}, nil, times, []types.Datetime{dt + hour, next + 2*types.MicroSecsPerSec}},
		{[]string{"microsecond", "HOUR"}, nil, micros, []types.Datetime{dt + 1, next + 2*hour}},
		{[]string{"DAY", "MICROSECOND"}, nil, micros, []types.Datetime{next, next + 2}},
		{[]string{"HOUR", "DAY"}, []bool{true, false}, dates, []types.Date{0, d + 3}},
		{[]string{"DAY", "MINUTE"}, []bool{false, true}, dates, []types.Date{d + 1, 0}},
		{[]string{"SECOND", "MICROSECOND"}, []bool{true, true}, dates, []types.Date{0, 0}},
	} {
		t.Run(fmt.Sprint(tc.units), func(t *testing.T) {
			for _, oid := range []types.T{types.T_varchar, types.T_char} {
				checkTimestampAdd(t, TimestampAddDate,
					NewFunctionTestInput(oid.ToType(), tc.units, tc.nulls),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 2}, nil),
					NewFunctionTestInput(dates, []types.Date{d, d + 1}, nil),
					NewFunctionTestResult(tc.typ, false, tc.want, tc.nulls))
			}
		})
	}
	// A non-NULL unit still determines the result scale when its date is NULL.
	checkTimestampAdd(t, TimestampAddDate,
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"DAY", "MICROSECOND"}, nil), timestampAddInterval(1),
		NewFunctionTestInput(dates, []types.Date{d, 0}, []bool{false, true}),
		NewFunctionTestResult(micros, false, []types.Datetime{next, 0}, []bool{false, true}))
}

func TestTimestampAddDatetimeAndTimestamp(t *testing.T) {
	const base = "2024-12-20 10:30:45"
	for _, tc := range []struct {
		start, unit string
		n           int64
		want        string
	}{
		{base, "DAY", 5, "2024-12-25 10:30:45"},
		{base, "HOUR", 2, "2024-12-20 12:30:45"},
		{base, "HOUR", -2, "2024-12-20 08:30:45"},
		{base, "MINUTE", 30, "2024-12-20 11:00:45"},
		{base, "SECOND", 60, "2024-12-20 10:31:45"},
		{base, "MICROSECOND", 1000000, "2024-12-20 10:30:46"},
		{"0001-01-01", "DAY", 1, "0001-01-02"},
		{"0001-01-01", "MICROSECOND", 1000, "0001-01-01 00:00:00.001000"},
		{"2024-01-01", "DAY", 1, "2024-01-02"},
	} {
		t.Run(fmt.Sprintf("%s/%s/%d", tc.start, tc.unit, tc.n), func(t *testing.T) {
			start, err := types.ParseDatetime(tc.start, 6)
			require.NoError(t, err)
			want, err := types.ParseDatetime(tc.want, 6)
			require.NoError(t, err)
			dtScale, tsScale := int32(1), int32(0)
			if tc.unit == "MICROSECOND" {
				dtScale, tsScale = 6, 6
			}
			unit, n := timestampAddUnit(tc.unit), timestampAddInterval(tc.n)
			for _, constant := range []bool{true, false} {
				dt := NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{start}, nil)
				ts := NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{start.ToTimestamp(time.UTC)}, nil)
				n.isConst, dt.isConst, ts.isConst = constant, constant, constant
				checkTimestampAdd(t, TimestampAddDatetime, unit, n, dt,
					NewFunctionTestResult(types.New(types.T_datetime, 0, dtScale), false, []types.Datetime{want}, nil))
				checkTimestampAdd(t, TimestampAddTimestamp, unit, n, ts,
					NewFunctionTestResult(types.New(types.T_timestamp, 0, tsScale), false, []types.Timestamp{want.ToTimestamp(time.UTC)}, nil))
			}
		})
	}
	checkTimestampAdd(t, TimestampAddTimestamp, timestampAddUnit("DAY"),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{math.MaxInt64}, nil),
		NewFunctionTestConstInput(types.T_timestamp.ToType(), []types.Timestamp{0}, nil),
		NewFunctionTestResult(types.T_timestamp.ToType(), false, []types.Timestamp{0}, []bool{true}))
}

func TestTimestampAddString(t *testing.T) {
	const (
		day = "2024-12-20"
		dt  = day + " 10:30:45"
		iso = day + "T10:30:45"
	)
	for _, tc := range []struct {
		start, unit string
		n           int64
		want        string
	}{
		{day, "DAY", 5, "2024-12-25"},
		{day, "DAY", -5, "2024-12-15"},
		{day, "MONTH", 1, "2025-01-20"},
		{day, "YEAR", 1, "2025-12-20"},
		{day, "WEEK", 1, "2024-12-27"},
		{day, "QUARTER", 1, "2025-03-20"},
		{day, "HOUR", 24, "2024-12-21 00:00:00"},
		{dt, "DAY", 5, "2024-12-25 10:30:45"},
		{dt, "DAY", 7, "2024-12-27 10:30:45"},
		{dt, "WEEK", 1, "2024-12-27 10:30:45"},
		{dt, "MONTH", 1, "2025-01-20 10:30:45"},
		{dt, "QUARTER", 1, "2025-03-20 10:30:45"},
		{dt, "YEAR", 1, "2025-12-20 10:30:45"},
		{dt, "HOUR", 2, "2024-12-20 12:30:45"},
		{dt, "HOUR", -2, "2024-12-20 08:30:45"},
		{dt, "HOUR", 24, "2024-12-21 10:30:45"},
		{dt, "MINUTE", 30, "2024-12-20 11:00:45"},
		{dt, "MINUTE", 60, "2024-12-20 11:30:45"},
		{dt, "SECOND", 60, "2024-12-20 10:31:45"},
		{dt, "MICROSECOND", 1000000, "2024-12-20 10:30:46"},
		{iso, "DAY", 5, "2024-12-25 10:30:45"},
		{iso, "HOUR", 2, "2024-12-20 12:30:45"},
		{iso, "MINUTE", 30, "2024-12-20 11:00:45"},
		{iso, "SECOND", 60, "2024-12-20 10:31:45"},
		{iso + ".000000", "MICROSECOND", 123456, "2024-12-20 10:30:45.123456"},
		{iso, "MONTH", 1, "2025-01-20 10:30:45"},
		{"2024-01-01", "DAY", 1, "2024-01-02"},
		{"2024-01-01 10:00:00", "HOUR", 1, "2024-01-01 11:00:00"},
	} {
		t.Run(fmt.Sprintf("%s/%s/%d", tc.start, tc.unit, tc.n), func(t *testing.T) {
			for _, oid := range []types.T{types.T_varchar, types.T_char} {
				checkTimestampAdd(t, TimestampAddString,
					NewFunctionTestConstInput(oid.ToType(), []string{tc.unit}, nil), timestampAddInterval(tc.n),
					NewFunctionTestConstInput(oid.ToType(), []string{tc.start}, nil),
					NewFunctionTestResult(types.T_varchar.ToType(), false, []string{tc.want}, nil))
			}
		})
	}
}

func TestTimestampAddStringBatch(t *testing.T) {
	const size = 10_000
	for _, tc := range []struct {
		name, unit string
		n          int64
		mixed      bool
		want       string
	}{
		{"date", "DAY", 5, false, "2024-12-25"},
		{"date and datetime", "DAY", 5, true, "2024-12-25"},
		{"time unit", "HOUR", 2, false, "2024-12-20 02:00:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, want := make([]string, size), make([]string, size)
			for i := range start {
				start[i], want[i] = "2024-12-20", tc.want
				if tc.mixed && i >= size/2 {
					start[i] += " 10:30:45"
					want[i] += " 10:30:45"
				}
			}
			checkTimestampAdd(t, TimestampAddString, timestampAddUnit(tc.unit), timestampAddInterval(tc.n),
				NewFunctionTestInput(types.T_varchar.ToType(), start, nil),
				NewFunctionTestResult(types.T_varchar.ToType(), false, want, nil))
		})
	}
}

func TestTimestampAddErrors(t *testing.T) {
	date := NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{0}, nil)
	text := func(s string) FunctionTestInput {
		return NewFunctionTestConstInput(types.T_varchar.ToType(), []string{s}, nil)
	}
	invalid := timestampAddInterval(types.IntervalNumMAX + 1)
	for _, tc := range []struct {
		name                  string
		unit, interval, value FunctionTestInput
		want                  string
	}{
		{"invalid unit", timestampAddUnit("INVALID_UNIT"), timestampAddInterval(5), date, "invalid interval type 'INVALID_UNIT'"},
		{"empty unit", timestampAddUnit(""), timestampAddInterval(5), date, "invalid interval type ''"},
		{"null constant", NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}), timestampAddInterval(5), date, "invalid interval type ''"},
		{"invalid date", timestampAddUnit("DAY"), timestampAddInterval(5), text("invalid-date"), "invalid datetime value"},
		{"invalid time", timestampAddUnit("HOUR"), timestampAddInterval(2), text("not-a-date"), "invalid datetime value"},
		{"missing separator", timestampAddUnit("DAY"), timestampAddInterval(5), text("2024-12-2010:30:45"), "invalid datetime value"},
		{"excessive interval", timestampAddUnit("DAY"), invalid, date, "interval"},
		{"validate units before arithmetic", NewFunctionTestInput(types.T_varchar.ToType(), []string{"DAY", "badUnit"}, nil),
			invalid, NewFunctionTestInput(types.T_date.ToType(), []types.Date{0, 0}, []bool{false, true}), "invalid interval type 'badUnit'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			fn, out := TimestampAddDate, types.T_datetime
			if tc.value.typ.Oid == types.T_varchar {
				fn, out = TimestampAddString, types.T_varchar
			}
			inputs := []FunctionTestInput{tc.unit, tc.interval, tc.value}
			fc := NewFunctionTestCase(proc, inputs, FunctionTestResult{typ: out.ToType()}, fn)
			for _, v := range fc.parameters {
				defer v.Free(proc.Mp())
			}
			defer fc.result.Free()
			require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
			_, err := fc.DebugRun()
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestTimestampAddDateResultReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	start := types.DateFromCalendar(2024, 1, 1)
	date, err := vector.NewConstFixed(types.T_date.ToType(), start, 2, proc.Mp())
	require.NoError(t, err)
	defer date.Free(proc.Mp())
	delta, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), 2, proc.Mp())
	require.NoError(t, err)
	defer delta.Free(proc.Mp())
	w := vector.NewFunctionResultWrapper(types.T_date.ToType(), proc.Mp())
	defer w.Free()
	run := func(first, second string) *vector.Vector {
		t.Helper()
		units := newVectorByType(proc.Mp(), types.T_varchar.ToType(), []string{first, second}, nil)
		defer units.Free(proc.Mp())
		require.NoError(t, w.PreExtendAndReset(2))
		require.NoError(t, TimestampAddDate([]*vector.Vector{units, delta, date}, w, proc, 2, nil))
		v := w.GetResultVector()
		require.False(t, v.HasNull())
		return v
	}
	dt, next := start.ToDatetime(), (start + 1).ToDatetime()
	v := run("HOUR", "DAY")
	require.Equal(t, []types.Datetime{dt + types.SecsPerHour*types.MicroSecsPerSec, next}, vector.MustFixedColWithTypeCheck[types.Datetime](v))
	v = run("MICROSECOND", "SECOND")
	require.Equal(t, int32(6), v.GetType().Scale)
	require.Equal(t, []types.Datetime{dt + 1, dt + types.MicroSecsPerSec}, vector.MustFixedColWithTypeCheck[types.Datetime](v))
	v = run("MINUTE", "DAY")
	require.Zero(t, v.GetType().Scale)
	require.Equal(t, []types.Datetime{dt + types.SecsPerMinute*types.MicroSecsPerSec, next}, vector.MustFixedColWithTypeCheck[types.Datetime](v))
	v = run("DAY", "DAY")
	require.Equal(t, []types.Date{start + 1, start + 1}, vector.MustFixedColWithTypeCheck[types.Date](v))
}

func TestTimestampAddDateGrowthFailure(t *testing.T) {
	// Allow 128 DATEs and their null bitmap, but not 128 DATETIMEs.
	const rows = 128
	proc := testutil.NewProcess(t)
	registry, err := mpool.NewAllocationAccountRegistry(1, 4)
	require.NoError(t, err)
	account, err := registry.Open(640)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, account.Seal().Used)
		_, err := registry.Finalize(account)
		require.NoError(t, err)
	})
	selection, err := vector.NewAllocationAccountSelection(account, 1, 1, 2, 3, 4)
	require.NoError(t, err)
	w, err := vector.NewFunctionResultWrapperWithAllocation(types.T_date.ToType(), proc.Mp(), selection)
	require.NoError(t, err)
	defer w.Free()
	start := types.DateFromCalendar(2024, 1, 1)
	date, err := vector.NewConstFixed(types.T_date.ToType(), start, rows, proc.Mp())
	require.NoError(t, err)
	defer date.Free(proc.Mp())
	delta, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), rows, proc.Mp())
	require.NoError(t, err)
	defer delta.Free(proc.Mp())
	run := func(unit string) error {
		units, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(unit), rows, proc.Mp())
		require.NoError(t, err)
		defer units.Free(proc.Mp())
		require.NoError(t, w.PreExtendAndReset(rows))
		return TimestampAddDate([]*vector.Vector{units, delta, date}, w, proc, rows, nil)
	}
	require.ErrorIs(t, run("HOUR"), mpool.ErrAllocationAccountCapacity)
	v := w.GetResultVector()
	require.Equal(t, types.T_date, v.GetType().Oid)
	require.Equal(t, rows, v.Length())
	require.NoError(t, run("DAY"))
	require.Equal(t, start+1, vector.GetFixedAtNoTypeCheck[types.Date](v, rows-1))
}
