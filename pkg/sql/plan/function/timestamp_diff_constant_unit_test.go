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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestTimestampDiffConstantUnitDispatch(t *testing.T) {
	first, err := types.ParseDatetime("2024-01-31 23:59:59", 6)
	require.NoError(t, err)
	second, err := types.ParseDatetime("2024-03-01 00:00:00", 6)
	require.NoError(t, err)
	firsts := []types.Datetime{first, second, first}
	seconds := []types.Datetime{second, first, second}

	for _, unit := range []string{
		"microsecond", "second", "minute", "hour", "day", "week", "month", "quarter", "year",
	} {
		t.Run(unit, func(t *testing.T) {
			want := make([]int64, len(firsts))
			for i := range want {
				want[i], err = seconds[i].DateTimeDiffWithUnit(unit, firsts[i])
				require.NoError(t, err)
			}
			proc := testutil.NewProcess(t)
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{strings.ToUpper(unit)}, nil),
					NewFunctionTestInput(types.T_datetime.ToType(), firsts, nil),
					NewFunctionTestInput(types.T_datetime.ToType(), seconds, nil),
				},
				NewFunctionTestResult(types.T_int64.ToType(), false, want, nil),
				TimestampDiff,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestTimestampDiffDynamicUnitDispatch(t *testing.T) {
	first, err := types.ParseDatetime("2024-01-01 00:00:00", 6)
	require.NoError(t, err)
	second, err := types.ParseDatetime("2024-01-02 02:00:00", 6)
	require.NoError(t, err)
	units := []string{"day", "hour", "month"}
	want := []int64{1, 26, 0}
	for i, unit := range units {
		expected, err := second.DateTimeDiffWithUnit(unit, first)
		require.NoError(t, err)
		require.Equal(t, want[i], expected)
	}

	proc := testutil.NewProcess(t)
	caseData := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), units, nil),
			NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{first, first, first}, nil),
			NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{second, second, second}, nil),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, want, nil),
		TimestampDiff,
	)
	succeed, info := caseData.RunAndFree()
	require.True(t, succeed, info)
}

func TestTimestampDiffInvalidUnitSemantics(t *testing.T) {
	valid, err := types.ParseDatetime("2024-01-01 00:00:00", 6)
	require.NoError(t, err)
	for _, test := range []struct {
		name     string
		unit     FunctionTestInput
		first    types.Datetime
		second   types.Datetime
		wantErr  bool
		wantNull bool
	}{
		{name: "constant invalid unit", unit: NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"invalid"}, nil), first: valid, second: valid, wantErr: true},
		{name: "dynamic invalid unit", unit: NewFunctionTestInput(types.T_varchar.ToType(), []string{"invalid"}, nil), first: valid, second: valid, wantErr: true},
		{name: "constant invalid unit stays null for zero datetime", unit: NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"invalid"}, nil), first: types.ZeroDatetime, second: valid, wantNull: true},
		{name: "dynamic invalid unit stays null for zero datetime", unit: NewFunctionTestInput(types.T_varchar.ToType(), []string{"invalid"}, nil), first: valid, second: types.ZeroDatetime, wantNull: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					test.unit,
					NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{test.first}, nil),
					NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{test.second}, nil),
				},
				NewFunctionTestResult(types.T_int64.ToType(), test.wantErr, []int64{0}, []bool{test.wantNull}),
				TimestampDiff,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}
