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
			require.True(t, coreStrToDate(t.Context(), got, tc.input, tc.format))
			require.Equal(t, tc.want, *got)
		})
	}
	for _, input := range []string{"2024 -32", "9999 366"} {
		require.False(t, coreStrToDate(t.Context(), NewGeneralTime(), input, "%Y %j"), input)
	}
}
