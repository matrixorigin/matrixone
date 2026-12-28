// Copyright 2024 Matrix Origin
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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestBetweenDatetimeTimestampPreservesInstantSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone

	datetime, err := types.ParseDatetime("2024-11-03 01:30:00", 6)
	require.NoError(t, err)
	lower, err := types.ParseTimestamp(time.UTC, "2024-11-03 05:00:00", 6)
	require.NoError(t, err)
	upper, err := types.ParseTimestamp(time.UTC, "2024-11-03 06:15:00", 6)
	require.NoError(t, err)
	want := datetime.ToTimestamp(zone) >= lower && datetime.ToTimestamp(zone) <= upper

	checkFunction(t, proc, betweenImpl,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{want, false}, []bool{false, true}),
		NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6),
			[]types.Datetime{datetime, datetime}, []bool{false, true}),
		NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{lower}, nil),
		NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{upper}, nil),
	)
}

func TestBetweenDatetimeTimestampPreservesCommonValueScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC

	value, err := types.ParseDatetime("2026-08-10 12:00:00.123456", 6)
	require.NoError(t, err)
	lower := value.ToTimestamp(time.UTC).TruncateToScale(3)
	upper, err := types.ParseTimestamp(time.UTC, "2026-08-10 12:00:00.123100", 6)
	require.NoError(t, err)

	checkFunction(t, proc, betweenImpl,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
		NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{value}, nil),
		NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(3), []types.Timestamp{lower}, nil),
		NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{upper}, nil),
	)
}

func TestBetweenDatetimeTimestampNullBoundUsesSurvivingScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC

	dates := []types.Datetime{
		types.DatetimeFromClock(2024, 1, 1, 12, 34, 56, 123400),
		types.DatetimeFromClock(2024, 1, 1, 12, 34, 56, 123600),
	}
	second := types.DatetimeFromClock(2024, 1, 1, 12, 34, 56, 0).ToTimestamp(time.UTC)
	lowerType, upperType := types.T_timestamp.ToTypeWithScale(3), types.T_timestamp.ToTypeWithScale(6)
	for _, test := range []struct {
		name      string
		lower     types.Timestamp
		upper     types.Timestamp
		lowerNull bool
		upperNull bool
		wantNull  []bool
	}{
		{"rounding up would reject an included value", 0, second + 123600, true, false, []bool{true, true}},
		{"rounding down would include an excluded value", 0, second + 123200, true, false, []bool{false, false}},
		{"null upper retains lower precision", second + 124000, 0, false, true, []bool{false, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, test.wantNull),
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), dates, nil),
				NewFunctionTestConstInput(lowerType, []types.Timestamp{test.lower}, []bool{test.lowerNull}),
				NewFunctionTestConstInput(upperType, []types.Timestamp{test.upper}, []bool{test.upperNull}),
			)
		})
	}
}

func TestBetweenDatetimeTimestampTypeArrangements(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC

	valueDatetime, err := types.ParseDatetime("2026-08-10 12:00:00", 6)
	require.NoError(t, err)
	lowerDatetime, err := types.ParseDatetime("2026-08-10 11:00:00", 6)
	require.NoError(t, err)
	upperDatetime, err := types.ParseDatetime("2026-08-10 13:00:00", 6)
	require.NoError(t, err)
	valueTimestamp := valueDatetime.ToTimestamp(time.UTC)
	lowerTimestamp := lowerDatetime.ToTimestamp(time.UTC)
	upperTimestamp := upperDatetime.ToTimestamp(time.UTC)

	datetimeType := types.T_datetime.ToTypeWithScale(6)
	timestampType := types.T_timestamp.ToTypeWithScale(6)
	datetimeInput := func(value types.Datetime, nulls []bool) FunctionTestInput {
		return NewFunctionTestInput(datetimeType, []types.Datetime{value, value}, nulls)
	}
	timestampInput := func(value types.Timestamp, nulls []bool) FunctionTestInput {
		return NewFunctionTestInput(timestampType, []types.Timestamp{value, value}, nulls)
	}

	tests := []struct {
		name   string
		inputs []FunctionTestInput
	}{
		{
			name: "datetime value datetime lower timestamp upper",
			inputs: []FunctionTestInput{
				datetimeInput(valueDatetime, []bool{false, true}),
				datetimeInput(lowerDatetime, nil),
				timestampInput(upperTimestamp, nil),
			},
		},
		{
			name: "datetime value timestamp lower datetime upper",
			inputs: []FunctionTestInput{
				datetimeInput(valueDatetime, []bool{false, true}),
				timestampInput(lowerTimestamp, nil),
				datetimeInput(upperDatetime, nil),
			},
		},
		{
			name: "timestamp value timestamp lower datetime upper",
			inputs: []FunctionTestInput{
				timestampInput(valueTimestamp, []bool{false, true}),
				timestampInput(lowerTimestamp, nil),
				datetimeInput(upperDatetime, nil),
			},
		},
		{
			name: "timestamp value datetime lower timestamp upper",
			inputs: []FunctionTestInput{
				timestampInput(valueTimestamp, []bool{false, true}),
				datetimeInput(lowerDatetime, nil),
				timestampInput(upperTimestamp, nil),
			},
		},
		{
			name: "timestamp value datetime bounds",
			inputs: []FunctionTestInput{
				timestampInput(valueTimestamp, []bool{false, true}),
				datetimeInput(lowerDatetime, nil),
				datetimeInput(upperDatetime, nil),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, []bool{false, true}),
				test.inputs...,
			)
		})
	}
}

func TestOpBetweenBool(t *testing.T) {
	proc := testutil.NewProcess(t)
	boolType := types.T_bool.ToType()

	cases := []struct {
		name    string
		input   FunctionTestInput
		lb, ub  FunctionTestInput
		want    []bool
		wantNul []bool
	}{
		{
			name:  "BETWEEN FALSE AND TRUE is always true",
			input: NewFunctionTestInput(boolType, []bool{true, false}, nil),
			lb:    NewFunctionTestConstInput(boolType, []bool{false}, nil),
			ub:    NewFunctionTestConstInput(boolType, []bool{true}, nil),
			want:  []bool{true, true}, wantNul: nil,
		},
		{
			name:  "BETWEEN TRUE AND FALSE is always false",
			input: NewFunctionTestInput(boolType, []bool{true, false}, nil),
			lb:    NewFunctionTestConstInput(boolType, []bool{true}, nil),
			ub:    NewFunctionTestConstInput(boolType, []bool{false}, nil),
			want:  []bool{false, false}, wantNul: nil,
		},
		{
			name:  "BETWEEN TRUE AND TRUE matches only true",
			input: NewFunctionTestInput(boolType, []bool{true, false}, nil),
			lb:    NewFunctionTestConstInput(boolType, []bool{true}, nil),
			ub:    NewFunctionTestConstInput(boolType, []bool{true}, nil),
			want:  []bool{true, false}, wantNul: nil,
		},
		{
			name:  "null input with BETWEEN FALSE AND TRUE",
			input: NewFunctionTestInput(boolType, []bool{true, false}, []bool{false, true}),
			lb:    NewFunctionTestConstInput(boolType, []bool{false}, nil),
			ub:    NewFunctionTestConstInput(boolType, []bool{true}, nil),
			want:  []bool{true, false}, wantNul: []bool{false, true},
		},
		{
			name:  "null lower bound produces all nulls",
			input: NewFunctionTestInput(boolType, []bool{true, false}, nil),
			lb:    NewFunctionTestConstInput(boolType, []bool{false}, []bool{true}),
			ub:    NewFunctionTestConstInput(boolType, []bool{true}, nil),
			want:  []bool{false, false}, wantNul: []bool{true, true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, tc.want, tc.wantNul),
				tc.input,
				tc.lb,
				tc.ub,
			)
		})
	}
}

func TestOpBetweenRowsFalseDominatesNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, test := range []struct {
		name   string
		typ    types.Type
		values any
		lower  any
		upper  any
	}{
		{name: "fixed", typ: types.T_int64.ToType(), values: []int64{3, 1}, lower: []int64{0, 2}, upper: []int64{2, 0}},
		{name: "bytes", typ: types.T_varchar.ToType(), values: []string{"3", "1"}, lower: []string{"", "2"}, upper: []string{"2", ""}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, nil),
				NewFunctionTestInput(test.typ, test.values, nil),
				NewFunctionTestInput(test.typ, test.lower, []bool{true, false}),
				NewFunctionTestInput(test.typ, test.upper, []bool{false, true}),
			)
		})
	}
}

func TestOpBetweenNullBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	for _, test := range []struct {
		name   string
		typ    types.Type
		values any
		low    any
		high   any
	}{
		{"boolean", types.T_bool.ToType(), []bool{false, true, false}, []bool{false}, []bool{true}},
		{"integer", types.T_int64.ToType(), []int64{1, 2, 0}, []int64{1}, []int64{2}},
		{"decimal", types.T_decimal64.ToType(), []types.Decimal64{1, 2, 0}, []types.Decimal64{1}, []types.Decimal64{2}},
		{"text", types.T_varchar.ToType(), []string{"a", "b", ""}, []string{"a"}, []string{"b"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			values := NewFunctionTestInput(test.typ, test.values, []bool{false, false, true})
			nullBound := NewFunctionTestConstInput(test.typ, test.low, []bool{true})
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{true, false, true}),
				values, nullBound, NewFunctionTestConstInput(test.typ, test.low, nil),
			)
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{false, true, true}),
				values, NewFunctionTestConstInput(test.typ, test.high, nil), nullBound,
			)
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{true, true, true}),
				values, nullBound, nullBound,
			)
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, nil),
				NewFunctionTestInput(test.typ, test.low, nil),
				NewFunctionTestConstInput(test.typ, test.high, nil),
				NewFunctionTestInput(test.typ, test.low, []bool{true}),
			)
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
				NewFunctionTestInput(test.typ, test.low, nil),
				NewFunctionTestConstInput(test.typ, test.low, nil),
				NewFunctionTestInput(test.typ, test.low, []bool{true}),
			)
		})
	}
}

func TestBetweenDatetimeTimestampNullBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	zone := time.FixedZone("+01:00", 3600)
	proc.GetSessionInfo().TimeZone = zone

	input := func(oid types.T, hours []int, nulls []bool) FunctionTestInput {
		values := make([]types.Datetime, len(hours))
		for i, hour := range hours {
			values[i] = types.DatetimeFromClock(2024, 1, 1, uint8(hour), 0, 0, 0)
		}
		if oid == types.T_datetime {
			return NewFunctionTestInput(oid.ToType(), values, nulls)
		}
		timestamps := make([]types.Timestamp, len(values))
		for i, value := range values {
			timestamps[i] = value.ToTimestamp(zone)
		}
		return NewFunctionTestInput(oid.ToType(), timestamps, nulls)
	}

	dt, ts := types.T_datetime, types.T_timestamp
	for _, oids := range [][3]types.T{{dt, dt, ts}, {dt, ts, dt}, {dt, ts, ts}, {ts, dt, dt}, {ts, dt, ts}, {ts, ts, dt}} {
		t.Run(oids[0].String()+"/"+oids[1].String()+"/"+oids[2].String(), func(t *testing.T) {
			checkFunction(t, proc, betweenImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false,
					[]bool{false, false, false, false, false, false, true},
					[]bool{false, false, true, true, true, true, false}),
				input(oids[0], []int{12, 12, 12, 12, 12, 12, 12}, []bool{false, false, false, false, false, true, false}),
				input(oids[1], []int{11, 13, 11, 11, 11, 13, 11}, []bool{true, false, true, false, true, false, false}),
				input(oids[2], []int{11, 13, 13, 13, 13, 11, 13}, []bool{false, true, false, true, true, false, false}),
			)
		})
	}
}

func TestOpBetweenFixedRowBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	int64Type := types.T_int64.ToType()

	checkFunction(t, proc, betweenImpl,
		NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, true, false, false}, []bool{false, false, true, false}),
		NewFunctionTestInput(int64Type, []int64{1, 2, 3, 4}, nil),
		NewFunctionTestInput(int64Type, []int64{1, 1, 4, 4}, []bool{false, false, true, false}),
		NewFunctionTestInput(int64Type, []int64{1, 2, 5, 3}, nil),
	)
}

func TestOpBetweenBytesRowBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	varcharType := types.T_varchar.ToType()

	checkFunction(t, proc, betweenImpl,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, false, true}),
		NewFunctionTestInput(varcharType, []string{"b", "c", "d"}, nil),
		NewFunctionTestInput(varcharType, []string{"a", "d", "c"}, nil),
		NewFunctionTestInput(varcharType, []string{"b", "z", "e"}, []bool{false, false, true}),
	)
}

func TestInRangeBool(t *testing.T) {
	proc := testutil.NewProcess(t)
	boolType := types.T_bool.ToType()
	uint8Type := types.T_uint8.ToType()

	cases := []struct {
		name string
		flag uint8
		want []bool
	}{
		{"[F,T] all match", 0, []bool{true, true}},
		{"(F,T] only true", 1, []bool{true, false}},
		{"[F,T) only false", 2, []bool{false, true}},
		{"(F,T) nothing", 3, []bool{false, false}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, inRangeImpl,
				NewFunctionTestResult(types.T_bool.ToType(), false, tc.want, nil),
				NewFunctionTestInput(boolType, []bool{true, false}, nil),
				NewFunctionTestConstInput(boolType, []bool{false}, nil),
				NewFunctionTestConstInput(boolType, []bool{true}, nil),
				NewFunctionTestConstInput(uint8Type, []uint8{tc.flag}, nil),
			)
		})
	}

	// null bound produces all nulls
	t.Run("null bound", func(t *testing.T) {
		checkFunction(t, proc, inRangeImpl,
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
			NewFunctionTestInput(boolType, []bool{true, false}, nil),
			NewFunctionTestConstInput(boolType, []bool{false}, nil),
			NewFunctionTestConstInput(boolType, []bool{true}, []bool{true}),
			NewFunctionTestConstInput(uint8Type, []uint8{0}, nil),
		)
	})
}

func TestInRangeFixedNullBound(t *testing.T) {
	proc := testutil.NewProcess(t)
	int64Type := types.T_int64.ToType()
	uint8Type := types.T_uint8.ToType()

	checkFunction(t, proc, inRangeImpl,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{true, true, true}),
		NewFunctionTestInput(int64Type, []int64{1, 2, 3}, nil),
		NewFunctionTestConstInput(int64Type, []int64{0}, []bool{true}),
		NewFunctionTestConstInput(int64Type, []int64{5}, nil),
		NewFunctionTestConstInput(uint8Type, []uint8{0}, nil),
	)
}
