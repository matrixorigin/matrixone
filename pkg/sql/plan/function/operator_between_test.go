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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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

	testCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetime, datetime}, []bool{false, true}),
			NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{lower}, nil),
			NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{upper}, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{want, false}, []bool{false, true}),
		betweenImpl,
	)
	ok, info := testCase.RunAndFree()
	require.True(t, ok, info)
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

	testCase := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{value}, nil),
			NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(3), []types.Timestamp{lower}, nil),
			NewFunctionTestConstInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{upper}, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
		betweenImpl,
	)
	ok, info := testCase.RunAndFree()
	require.True(t, ok, info)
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
			testCase := NewFunctionTestCase(
				proc,
				test.inputs,
				NewFunctionTestResult(
					types.T_bool.ToType(), false,
					[]bool{true, false}, []bool{false, true},
				),
				betweenImpl,
			)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestOpBetweenBool(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	values := inputColumn(types.T_bool, []bool{true, false})
	lo, hi := constValue(types.T_bool, false), constValue(types.T_bool, true)
	for _, tc := range []functionCase{
		newFunctionCase("[false,true]", wantColumn(types.T_bool, []bool{true, true}), values, lo, hi),
		newFunctionCase("[true,false]", wantColumn(types.T_bool, []bool{false, false}), values, hi, lo),
		newFunctionCase("[true,true]", wantColumn(types.T_bool, []bool{true, false}), values, hi, hi),
		newFunctionCase("[false,false]", wantColumn(types.T_bool, []bool{false, true}), values, lo, lo),
		newFunctionCase("NULL input", wantColumn(types.T_bool, []bool{true, false}, 1),
			inputColumn(types.T_bool, []bool{true, false}, 1), lo, hi),
		newFunctionCase("NULL lower bound", wantColumn(types.T_bool, []bool{false, false}, 0, 1),
			values, constColumn(types.T_bool, []bool{false}, 0), hi),
	} {
		tc.check(t, proc, betweenImpl)
	}
}

func TestBetweenStringRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.T_varbinary.ToType()
	tc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestConstInput(typ, []string{"b"}, nil),
		NewFunctionTestInput(typ, []string{"a", "c", "a", "", ""}, []bool{false, false, false, true, true}),
		NewFunctionTestInput(typ, []string{"c", "d", "a", "a", "c"}, nil),
	}, NewFunctionTestResult(types.T_bool.ToType(), false,
		[]bool{true, false, false, false, false}, []bool{false, false, false, false, true}), betweenImpl)
	defer tc.Free()
	ok, info := tc.Run()
	require.True(t, ok, info)
}

func TestOpBetweenFixedNullBound(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	newFunctionCase("NULL lower bound", wantColumn(types.T_bool, []bool{false, false, false}, 0, 1, 2),
		inputColumn(types.T_int64, []int64{1, 2, 3}),
		constColumn(types.T_int64, []int64{0}, 0), constValue(types.T_int64, int64(5))).check(t, proc, betweenImpl)
}

func TestInRangeBool(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	values := inputColumn(types.T_bool, []bool{true, false})
	lo, hi := constValue(types.T_bool, false), constValue(types.T_bool, true)
	for _, tc := range []struct {
		name string
		flag uint8
		want []bool
	}{
		{"[false,true]", 0, []bool{true, true}},
		{"(false,true]", 1, []bool{true, false}},
		{"[false,true)", 2, []bool{false, true}},
		{"(false,true)", 3, []bool{false, false}},
		{"invalid", 4, []bool{false, false}},
	} {
		newFunctionCase(tc.name, wantColumn(types.T_bool, tc.want),
			values, lo, hi, constValue(types.T_uint8, tc.flag)).check(t, proc, inRangeImpl)
	}
	newFunctionCase("NULL upper bound", wantColumn(types.T_bool, []bool{false, false}, 0, 1),
		values, lo, constColumn(types.T_bool, []bool{true}, 0), constValue(types.T_uint8, uint8(0))).check(t, proc, inRangeImpl)
}

func TestInRangeFixedNullBound(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	newFunctionCase("NULL lower bound", wantColumn(types.T_bool, []bool{false, false, false}, 0, 1, 2),
		inputColumn(types.T_int64, []int64{1, 2, 3}), constColumn(types.T_int64, []int64{0}, 0),
		constValue(types.T_int64, int64(5)), constValue(types.T_uint8, uint8(0))).check(t, proc, inRangeImpl)
}

func TestInRangeNullableAndConstant(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	lo, hi := constValue(types.T_int64, int64(5)), constValue(types.T_int64, int64(7))
	values := inputColumn(types.T_int64, []int64{5, 6, 7}, 1)
	newFunctionCase("invalid flag preserves NULL", wantColumn(types.T_bool, []bool{false, false, false}, 1),
		values, lo, hi, constValue(types.T_uint8, uint8(4))).check(t, proc, inRangeImpl)
	newFunctionCase("open upper bound", wantColumn(types.T_bool, []bool{true, false, false}, 1),
		values, lo, hi, constValue(types.T_uint8, uint8(2))).check(t, proc, inRangeImpl)
	newFunctionCase("constant broadcast", wantColumn(types.T_bool, []bool{true, true, true}),
		constColumn(types.T_int64, []int64{6, 6, 6}), lo, hi, constValue(types.T_uint8, uint8(3))).check(t, proc, inRangeImpl)
}

func TestRangeFlagsAcrossLayouts(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	// The two lower-bound matches and the upper-bound match must agree
	// across the scan, binary search and prefix comparison paths.
	for _, tc := range []struct {
		name           string
		values, lo, hi FunctionTestInput
		fn             fEvalFn
	}{
		{"integer", inputColumn(types.T_int64, []int64{4, 5, 5, 6, 7, 8}),
			constValue(types.T_int64, int64(5)), constValue(types.T_int64, int64(7)), inRangeImpl},
		{"decimal", inputColumn(types.T_decimal64, []types.Decimal64{4, 5, 5, 6, 7, 8}),
			constValue(types.T_decimal64, types.Decimal64(5)), constValue(types.T_decimal64, types.Decimal64(7)), inRangeImpl},
		{"string", varcharCol("d", "e", "e", "f", "g", "h"),
			constValue(types.T_varchar, "e"), constValue(types.T_varchar, "g"), inRangeImpl},
		{"prefix", varcharCol("d", "e1", "e2", "f", "g1", "h"),
			constValue(types.T_varchar, "e"), constValue(types.T_varchar, "g"), PrefixInRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewFunctionTestCase(proc, []FunctionTestInput{tc.values, tc.lo, tc.hi, constValue(types.T_uint8, uint8(0))},
				NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil), tc.fn)
			defer c.Free()
			flag := vector.MustFixedColWithTypeCheck[uint8](c.parameters[3])
			for _, sorted := range []bool{false, true} {
				c.parameters[0].SetSorted(sorted)
				for _, test := range []struct {
					flag uint8
					want []bool
				}{
					{0, []bool{false, true, true, true, true, false}},
					{4, []bool{false, false, false, false, false, false}},
					{1, []bool{false, false, false, true, true, false}},
					{2, []bool{false, true, true, true, false, false}},
					{3, []bool{false, false, false, true, false, false}},
					{255, []bool{false, false, false, false, false, false}},
				} {
					flag[0] = test.flag
					require.NoError(t, c.result.PreExtendAndReset(c.fnLength))
					require.NoError(t, tc.fn(c.parameters, c.result, proc, c.fnLength, nil))
					require.Equal(t, test.want, vector.MustFixedColWithTypeCheck[bool](c.result.GetResultVector()), "sorted=%v flag=%d", sorted, test.flag)
				}
			}
			// SQL NULL constants have no physical value at index zero.
			c.parameters[3].Free(proc.Mp())
			c.parameters[3] = vector.NewConstNull(types.T_uint8.ToType(), c.fnLength, proc.Mp())
			require.NoError(t, c.result.PreExtendAndReset(c.fnLength))
			require.NoError(t, tc.fn(c.parameters, c.result, proc, c.fnLength, nil))
			require.Equal(t, c.fnLength, c.result.GetResultVector().GetNulls().Count())
		})
	}
}
