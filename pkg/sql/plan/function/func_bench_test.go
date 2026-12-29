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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func dateFormatCases(t testing.TB) []tcTemp {
	t.Helper()
	parse := func(value string) types.Datetime {
		dt, err := types.ParseDatetime(value, 6)
		require.NoError(t, err)
		return dt
	}
	formats := []struct {
		name, format, thirdDate string
		want                    [4]string
	}{
		{"all specifiers", "%b %M %m %c %D %d %e %j %k %h %i %p %r %T %s %f %U %u %V %v %a %W %w %X %x %Y %y %%", "0001-01-01 00:00:00.123456", [4]string{
			"Jan January 01 1 7th 07 7 007 23 11 12 PM 11:12:34 PM 23:12:34 34 123450 01 01 01 01 Thu Thursday 4 2010 2010 2010 10 %",
			"Dec December 12 12 21st 21 21 356 23 11 12 PM 11:12:34 PM 23:12:34 34 123456 51 51 51 51 Fri Friday 5 2012 2012 2012 12 %",
			"Jan January 01 1 1st 01 1 001 0 12 00 AM 12:00:00 AM 00:00:00 00 123456 00 01 53 01 Mon Monday 1 0000 0001 0001 01 %",
			"Sep September 09 9 3rd 03 3 247 0 12 59 AM 12:59:59 AM 00:59:59 59 123456 35 35 35 35 Sat Saturday 6 2016 2016 2016 16 %",
		}},
		{"datetime commas", "%Y,%m,%d %H:%i:%s", "2021-01-01 00:00:00.123456", [4]string{
			"2010,01,07 23:12:34", "2012,12,21 23:12:34", "2021,01,01 00:00:00", "2016,09,03 00:59:59",
		}},
		{"date dashes", "%Y-%m-%d", "2021-01-01 00:00:00.123456", [4]string{
			"2010-01-07", "2012-12-21", "2021-01-01", "2016-09-03",
		}},
		{"date slashes", "%Y/%m/%d", "2021-01-01 00:00:00.123456", [4]string{
			"2010/01/07", "2012/12/21", "2021/01/01", "2016/09/03",
		}},
		{"datetime dashes", "%Y-%m-%d %H:%i:%s", "2021-01-01 00:00:00.123456", [4]string{
			"2010-01-07 23:12:34", "2012-12-21 23:12:34", "2021-01-01 00:00:00", "2016-09-03 00:59:59",
		}},
		{"datetime slashes", "%Y/%m/%d %H:%i:%s", "2021-01-01 00:00:00.123456", [4]string{
			"2010/01/07 23:12:34", "2012/12/21 23:12:34", "2021/01/01 00:00:00", "2016/09/03 00:59:59",
		}},
	}
	tp := types.T_varchar.ToType()
	cases := make([]tcTemp, len(formats))
	for i, tc := range formats {
		dates := [...]types.Datetime{
			parse("2010-01-07 23:12:34.12345"), parse("2012-12-21 23:12:34.123456"),
			parse(tc.thirdDate), parse("2016-09-3 00:59:59.123456"),
		}
		values := make([]types.Datetime, 8192)
		want := make([]string, len(values))
		for j := range values {
			values[j] = dates[j%len(dates)]
			want[j] = tc.want[j%len(tc.want)]
		}
		cases[i] = tcTemp{
			info: tc.name,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToType(), values, nil),
				NewFunctionTestConstInput(tp, []string{tc.format}, nil),
			},
			expect: NewFunctionTestResult(tp, false, want, nil),
		}
	}
	return cases
}

func TestDateFormat(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range dateFormatCases(t) {
		t.Run(tc.info, func(t *testing.T) {
			fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, DateFormat)
			ok, info := fc.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func BenchmarkDateFormat(b *testing.B) {
	benchmarkFunctionCases(b, DateFormat, dateFormatCases(b))
}
