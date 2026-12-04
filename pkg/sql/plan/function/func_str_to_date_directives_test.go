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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestStrToDateDayAndWeekDirectives(t *testing.T) {
	for _, tc := range []struct {
		name, input, format, want string
		valid                     bool
	}{
		{"ordinal", "29th February 2024", "%D %M %Y", "2024-02-29", true},
		{"signed ordinal day", "+1st February 2024", "%D %M %Y", "2024-02-01", true},
		{"ordinal day overridden", "32nd 2024 060", "%D %Y %j", "2024-02-29", true},
		{"day of year", "2024 060", "%Y %j", "2024-02-29", true},
		{"signed day of year", "2024 +60", "%Y %j", "2024-02-29", true},
		{"missing repeated day of year preserves prior value", "2024 060", "%Y %j%j", "2024-02-29", true},
		{"negative day of year rejected", "2024-02-29 -01", "%Y-%m-%d %j", "", false},
		{"ordinal rollover", "2023 366", "%Y %j", "2024-01-01", true},
		{"ordinal rollover sets week year", "2023-366-01-1", "%Y-%j-%u-%w", "2024-01-01", true},
		{"zero ordinal preserves date", "2024-02-29 000", "%Y-%m-%d %j", "2024-02-29", true},
		{"year zero ordinal cannot invent a day", "0000 060", "%Y %j", "", false},
		{"year zero ordinal then strict week", "0000 060 2024 09 1", "%Y %j %x %v %w", "2024-02-26", true},
		{"absent ordinal preserves date", "2024-02-29", "%Y-%m-%d %j", "2024-02-29", true},
		{"weekday full", "2024-02-29 Thursday", "%Y-%m-%d %W", "2024-02-29", true},
		{"weekday short", "2024-02-29 Thu", "%Y-%m-%d %a", "2024-02-29", true},
		{"weekday unique short prefix", "2024-09-Mo", "%Y-%u-%a", "2024-02-26", true},
		{"weekday unique full prefix", "2024-09-Mo", "%Y-%u-%W", "2024-02-26", true},
		{"weekday ambiguous prefix", "2024-09-T", "%Y-%u-%W", "", false},
		{"weekday overlong name", "2024-09-Mondayfoo", "%Y-%u-%W", "", false},
		{"weekday with UTF-8 Latin1 letter suffix", "2024-09-Mondayé", "%Y-%u-%W", "", false},
		{"weekday with non-Latin1 letter suffix", "2024-09-Mondayא", "%Y-%u-%W", "2024-02-26", true},
		{"abbreviated rejects full name", "2024-09-Monday", "%Y-%u-%a", "", false},
		{"iso week year", "2024-09-1", "%x-%v-%w", "2024-02-26", true},
		{"signed week year", "+024-01-1", "%x-%v-%w", "0024-01-01", true},
		{"sunday week year", "2024-09-1", "%X-%V-%w", "2024-03-04", true},
		{"monday week", "2024-09-1", "%Y-%u-%w", "2024-02-26", true},
		{"signed monday week", "2024-+9-1", "%Y-%u-%w", "2024-02-26", true},
		{"sunday week", "2024-09-1", "%Y-%U-%w", "2024-03-04", true},
		{"week zero", "2024-00-0", "%Y-%U-%w", "2023-12-31", true},
		{"week 53", "2024-53-0", "%X-%V-%w", "2025-01-05", true},
		{"invalid week", "2024-54-0", "%Y-%U-%w", "", false},
		{"strict week missing year", "2024-09-1", "%Y-%V-%w", "", false},
		{"mismatched week year", "2024-09-1", "%X-%v-%w", "", false},
		{"short strict week year is literal", "24-01-1", "%x-%v-%w", "0024-01-01", true},
		{"weekday does not validate full date", "2024-02-29 Sun", "%Y-%m-%d %a", "2024-02-29", true},
		{"ordinal overrides month and day", "2024-12-31-060", "%Y-%m-%d-%j", "2024-02-29", true},
		{"week overrides ordinal", "2024-060-09-1", "%Y-%j-%u-%w", "2024-02-26", true},
		{"midnight with ordinal", "2024 060 12 AM", "%Y %j %h %p", "2024-02-29", true},
		{"noon with week", "2024-09-1 12 PM", "%Y-%u-%w %h %p", "2024-02-26", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := NewGeneralTime()
			ok, _ := coreStrToDate(context.Background(), got, tc.input, tc.format, make(map[string]int))
			if ok {
				ok = types.ValidDate(int32(got.year), got.month, got.day)
			}
			require.Equal(t, tc.valid, ok)
			if ok {
				require.Equal(t, tc.want, types.DateFromCalendar(int32(got.year), got.month, got.day).String())
			}
		})
	}
}

func BenchmarkStrToDateRowContext(b *testing.B) {
	for _, tc := range []struct{ name, input, format string }{
		{"calendar", "2024-01-01", "%Y-%m-%d"},
		{"ordinal", "2024 060 12 AM", "%Y %j %h %p"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			got := NewGeneralTime()
			parseCtx := make(map[string]int)
			b.ReportAllocs()
			for b.Loop() {
				got.ResetTime()
				ok, truncated := coreStrToDate(context.Background(), got, tc.input, tc.format, parseCtx)
				if !ok || truncated {
					b.Fatal("unexpected parse result")
				}
			}
		})
	}
}

func TestStrToDateContextAcrossRows(t *testing.T) {
	// Reuse the same context across successful, failed and partially consumed rows.
	parseCtx := make(map[string]int)
	got := NewGeneralTime()
	for _, tc := range []struct {
		input, format string
		ok, truncated bool
		day, hour     uint8
	}{
		{"2024 060 12 PM", "%Y %j %h %p", true, false, 29, 12},
		{"2024-01-01 17", "%Y-%m-%d %H", true, false, 1, 17},
		{"2024 008 bad", "%Y %j %h", false, false, 0, 0},
		{"2024-02-03!", "%Y-%m-%d", true, true, 3, 0},
		{"2024-09-1", "%x-%v-%w", true, false, 26, 0},
		{"2024-01-07", "%Y-%m-%d %j", true, false, 7, 0},
		{"12 AM", "%h %p", true, false, 0, 0},
	} {
		got.ResetTime()
		ok, truncated := coreStrToDate(context.Background(), got, tc.input, tc.format, parseCtx)
		require.Equal(t, tc.ok, ok, tc.input)
		require.Equal(t, tc.truncated, truncated, tc.input)
		if ok {
			require.Equal(t, tc.day, got.day, tc.input)
			require.Equal(t, tc.hour, got.hour, tc.input)
		}
	}
}

func TestMoLogDateAcrossRows(t *testing.T) {
	input := NewFunctionTestInput(types.T_varchar.ToType(),
		[]string{"log/2024/02/29", "2023/02/29", "", "log/2025/01/03"},
		[]bool{false, false, true, false})
	want := NewFunctionTestResult(types.T_date.ToType(), false,
		[]types.Date{types.DateFromCalendar(2024, 2, 29), 0, 0, types.DateFromCalendar(2025, 1, 3)},
		[]bool{false, true, true, false})
	tc := NewFunctionTestCase(testutil.NewProcess(t), []FunctionTestInput{input}, want, builtInMoLogDate)
	ok, info := tc.RunAndFree()
	require.True(t, ok, info)
}
