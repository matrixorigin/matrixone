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
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func strToDateMarkerInput(typ types.Type, rows int) FunctionTestInput {
	switch typ.Oid {
	case types.T_date:
		return NewFunctionTestInput(typ, make([]types.Date, rows), nil)
	case types.T_datetime:
		return NewFunctionTestInput(typ, make([]types.Datetime, rows), nil)
	case types.T_time:
		return NewFunctionTestInput(typ, make([]types.Time, rows), nil)
	default:
		panic("unexpected str_to_date marker type")
	}
}

func takeWarnings(t *testing.T, batch *process.WarningDiagnosticBatch, budget *process.WarningDiagnosticBudget) (uint64, []process.WarningDiagnostic) {
	t.Helper()
	total, records, owner, charge, _ := batch.Take()
	if charge != 0 {
		owner.Release(charge)
	}
	if budget != nil {
		require.Zero(t, budget.Used())
	}
	return total, records
}

func TestStrToDateInvalidAndTruncatedWarnings(t *testing.T) {
	t.Run("date kernel", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		validDate := types.DateFromCalendar(2024, 1, 2)
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"2024-02-31", "2024-01-02xyz", "not-a-date", "2024-01-02", "2024-01-02   ", "", "2024-54-0"},
				[]bool{false, false, false, false, false, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"%Y-%m-%d", "%Y-%m-%d", "%Y-%m-%d", "%Y-%m-%d", "%Y-%m-%d", "%Y-%m-%d", "%Y-%U-%w"},
				nil),
			strToDateMarkerInput(types.T_date.ToType(), 7),
		}
		tc := NewFunctionTestCase(proc, inputs,
			NewFunctionTestResult(types.T_date.ToType(), false,
				[]types.Date{0, validDate, 0, validDate, validDate, 0, 0},
				[]bool{true, false, true, false, false, true, true}),
			builtInStrToDate)
		defer tc.result.Free()
		for _, p := range tc.parameters {
			defer p.Free(proc.Mp())
		}
		ok, info := tc.Run()
		require.True(t, ok, info)

		total, records := takeWarnings(t, warnings, budget)
		require.EqualValues(t, 4, total)
		require.Equal(t, []process.WarningDiagnostic{
			{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			{Level: "Warning", Code: moerr.ER_TRUNCATED_WRONG_VALUE, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: 'not-a-date' for function str_to_date"},
			{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: '2024-54-0' for function str_to_date"},
		}, records)
	})

	t.Run("datetime kernel", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		validDt := types.DatetimeFromClock(2024, 1, 2, 10, 30, 45, 0)
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"2024-02-30 10:30:45", "2024-01-02 10:30:45xyz", "2024-01-02 10:30:45"},
				nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"%Y-%m-%d %H:%i:%s", "%Y-%m-%d %H:%i:%s", "%Y-%m-%d %H:%i:%s"},
				nil),
			strToDateMarkerInput(types.T_datetime.ToType(), 3),
		}
		tc := NewFunctionTestCase(proc, inputs,
			NewFunctionTestResult(types.T_datetime.ToType(), false,
				[]types.Datetime{0, validDt, validDt},
				[]bool{true, false, false}),
			builtInStrToDatetime)
		defer tc.result.Free()
		for _, p := range tc.parameters {
			defer p.Free(proc.Mp())
		}
		ok, info := tc.Run()
		require.True(t, ok, info)

		total, records := takeWarnings(t, warnings, budget)
		require.EqualValues(t, 2, total)
		require.Equal(t, []process.WarningDiagnostic{
			{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: '2024-02-30 10:30:45' for function str_to_date"},
			{Level: "Warning", Code: moerr.ER_TRUNCATED_WRONG_VALUE, Message: "Truncated incorrect datetime value: '2024-01-02 10:30:45xyz'"},
		}, records)
	})

	t.Run("time kernel", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		validTime := types.TimeFromClock(false, 10, 30, 45, 0)
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"25:61:00", "10:30:45xyz", "10:30:45"},
				nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"%H:%i:%s", "%H:%i:%s", "%H:%i:%s"},
				nil),
			strToDateMarkerInput(types.T_time.ToType(), 3),
		}
		tc := NewFunctionTestCase(proc, inputs,
			NewFunctionTestResult(types.T_time.ToType(), false,
				[]types.Time{0, validTime, validTime},
				[]bool{true, false, false}),
			builtInStrToTime)
		defer tc.result.Free()
		for _, p := range tc.parameters {
			defer p.Free(proc.Mp())
		}
		ok, info := tc.Run()
		require.True(t, ok, info)

		total, records := takeWarnings(t, warnings, budget)
		require.EqualValues(t, 2, total)
		require.Equal(t, []process.WarningDiagnostic{
			{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: '25:61:00' for function str_to_date"},
			{Level: "Warning", Code: moerr.ER_TRUNCATED_WRONG_VALUE, Message: "Truncated incorrect time value: '10:30:45xyz'"},
		}, records)
	})
}

func TestStrToDateWarningsRespectSelection(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		fn   executeLogicOfOverload
	}{
		{"date", types.T_date.ToType(), builtInStrToDate},
		{"datetime", types.T_datetime.ToType(), builtInStrToDatetime},
		{"time", types.T_time.ToType(), builtInStrToTime},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			budget := process.NewWarningDiagnosticBudget(16 << 10)
			warnings := process.NewWarningDiagnosticBatch(16, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)

			v1 := testutil.MakeVarcharVector([]string{"bad0", "bad1", "bad2"}, nil, proc.Mp())
			defer v1.Free(proc.Mp())
			v2 := testutil.MakeVarcharVector([]string{"%Y-%m-%d", "%Y-%m-%d", "%Y-%m-%d"}, nil, proc.Mp())
			defer v2.Free(proc.Mp())
			var marker *vector.Vector
			var err error
			switch tc.typ.Oid {
			case types.T_date:
				marker, err = vector.NewConstFixed(tc.typ, types.Date(0), 3, proc.Mp())
			case types.T_datetime:
				marker, err = vector.NewConstFixed(tc.typ, types.Datetime(0), 3, proc.Mp())
			case types.T_time:
				marker, err = vector.NewConstFixed(tc.typ, types.Time(0), 3, proc.Mp())
			}
			require.NoError(t, err)
			defer marker.Free(proc.Mp())

			result := vector.NewFunctionResultWrapper(tc.typ, proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(3))

			// SelectList semantics: Contains(i) == true means row i is skipped (selectList[i] == false).
			sel := &FunctionSelectList{AnyNull: true, SelectList: []bool{false, true, false}}
			require.NoError(t, tc.fn([]*vector.Vector{v1, v2, marker}, result, proc, 3, sel))

			resVec := result.GetResultVector()
			require.True(t, resVec.IsNull(0))
			require.True(t, resVec.IsNull(1))
			require.True(t, resVec.IsNull(2))

			total, records := takeWarnings(t, warnings, budget)
			require.EqualValues(t, 1, total)
			require.Equal(t, []process.WarningDiagnostic{
				{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: 'bad1' for function str_to_date"},
			}, records)
		})
	}
}

func TestStrToDateWarningUTF8TruncationAndZeroRetention(t *testing.T) {
	for _, tc := range []struct {
		name   string
		input  string
		prefix string
	}{
		{"three_byte_cjk", strings.Repeat("界", 43), strings.Repeat("界", 42)},
		{"four_byte_emoji", "a" + strings.Repeat("😀", 32), "a" + strings.Repeat("😀", 31)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			budget := process.NewWarningDiagnosticBudget(16 << 10)
			warnings := process.NewWarningDiagnosticBatch(16, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)

			trailing := "2024-01-02" + tc.input
			var trailingPrefix string
			for _, r := range trailing {
				if len(trailingPrefix)+utf8.RuneLen(r) > 128 {
					break
				}
				trailingPrefix += string(r)
			}

			validDate := types.DateFromCalendar(2024, 1, 2)
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.input, trailing}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"%Y-%m-%d", "%Y-%m-%d"}, nil),
				strToDateMarkerInput(types.T_date.ToType(), 2),
			}
			caseData := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{0, validDate}, []bool{true, false}),
				builtInStrToDate)
			defer caseData.result.Free()
			for _, p := range caseData.parameters {
				defer p.Free(proc.Mp())
			}
			ok, info := caseData.Run()
			require.True(t, ok, info)

			total, records := takeWarnings(t, warnings, budget)
			require.EqualValues(t, 2, total)
			require.Equal(t, []process.WarningDiagnostic{
				{Level: "Warning", Code: moerr.ER_WRONG_VALUE_FOR_TYPE, Message: "Incorrect datetime value: '" + tc.prefix + "' for function str_to_date"},
				{Level: "Warning", Code: moerr.ER_TRUNCATED_WRONG_VALUE, Message: "Truncated incorrect date value: '" + trailingPrefix + "'"},
			}, records)
			for _, w := range records {
				require.True(t, utf8.ValidString(w.Message), "malformed UTF-8: %x", w.Message)
			}
		})
	}

	t.Run("zero retention counts without retaining", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		budget := process.NewWarningDiagnosticBudget(0)
		warnings := process.NewWarningDiagnosticBatch(0, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		input, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("2024-02-31"), 3, proc.Mp())
		require.NoError(t, err)
		defer input.Free(proc.Mp())
		format, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("%Y-%m-%d"), 3, proc.Mp())
		require.NoError(t, err)
		defer format.Free(proc.Mp())
		marker, err := vector.NewConstFixed(types.T_date.ToType(), types.Date(0), 3, proc.Mp())
		require.NoError(t, err)
		defer marker.Free(proc.Mp())

		res, err := RunFunctionDirectly(proc, EncodeOverloadID(STR_TO_DATE, 1), []*vector.Vector{input, format, marker}, 3)
		require.NoError(t, err)
		defer res.Free(proc.Mp())
		require.Equal(t, 3, res.Length())
		for i := uint64(0); i < 3; i++ {
			require.True(t, res.IsNull(i))
		}

		total, records := takeWarnings(t, warnings, budget)
		require.EqualValues(t, 3, total)
		require.Empty(t, records)
	})
}
