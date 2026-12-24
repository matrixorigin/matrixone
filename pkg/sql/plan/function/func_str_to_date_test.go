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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"

	"github.com/stretchr/testify/require"
)

func TestStrToDateOrdinal(t *testing.T) {
	cases := []struct {
		input, format string
		want          GeneralTime
	}{
		{"2024 366", "%Y %j", FromDate(2024, 12, 31, 0, 0, 0, 0)},
		{"366 2023", "%j %Y", FromDate(2024, 1, 1, 0, 0, 0, 0)},
		{"2024-01-01 060 12:30 PM", "%Y-%m-%d %j %h:%i %p", FromDate(2024, 2, 29, 12, 30, 0, 0)},
		{"2024-01-01 000", "%Y-%m-%d %j", FromDate(2024, 1, 1, 0, 0, 0, 0)},
		{"2024 +32", "%Y %j", FromDate(2024, 2, 1, 0, 0, 0, 0)},
		{"2024 366", "%Y %j %j", FromDate(2024, 12, 31, 0, 0, 0, 0)},
		{"0000 366", "%Y %j", FromDate(1, 1, 1, 0, 0, 0, 0)},
	}
	for _, tc := range cases {
		t.Run(tc.input+" "+tc.format, func(t *testing.T) {
			got := NewGeneralTime()
			ok, _ := coreStrToDateWithCalendar(t.Context(), got, tc.input, tc.format, true)
			require.True(t, ok)
			require.Equal(t, tc.want, *got)
		})
	}
	for _, input := range []string{"2024 -32", "9999 366"} {
		ok, _ := coreStrToDateWithCalendar(t.Context(), NewGeneralTime(), input, "%Y %j", true)
		require.False(t, ok, input)
	}
}

func TestStrToDatePersistedOrdinalOverload(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		input, format string
		legacy, fresh string
	}{
		{"2024-02-20 060", "%Y-%m-%d %j", "2024-02-20", "2024-02-29"},
		{"2024-02-20 000", "%Y-%m-%d %j", "", "2024-02-20"},
		{"2024-02-20 +60", "%Y-%m-%d %j", "", "2024-02-29"},
		{"2024 060", "%Y %j", "", "2024-02-29"},
		{"200442", "%X%V", "", ""},
	} {
		t.Run(tc.input, func(t *testing.T) {
			input, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.input), 1, proc.Mp())
			require.NoError(t, err)
			defer input.Free(proc.Mp())
			format, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.format), 1, proc.Mp())
			require.NoError(t, err)
			defer format.Free(proc.Mp())
			legacy := vector.NewConstNull(types.T_date.ToType(), 1, proc.Mp())
			defer legacy.Free(proc.Mp())
			fresh, err := vector.NewConstFixed(types.T_date.ToType(), types.Date(0), 1, proc.Mp())
			require.NoError(t, err)
			defer fresh.Free(proc.Mp())

			// Both serialized calls use the released DATE overload (188, 1).
			for _, call := range []struct {
				marker *vector.Vector
				want   string
			}{{legacy, tc.legacy}, {fresh, tc.fresh}} {
				result, err := RunFunctionDirectly(proc, EncodeOverloadID(STR_TO_DATE, 1),
					[]*vector.Vector{input, format, call.marker}, 1)
				require.NoError(t, err)
				defer result.Free(proc.Mp())
				if call.want == "" {
					require.True(t, result.IsNull(0))
				} else {
					require.False(t, result.IsNull(0))
					require.Equal(t, call.want, vector.GetFixedAtNoTypeCheck[types.Date](result, 0).String())
				}
			}
		})
	}
}
