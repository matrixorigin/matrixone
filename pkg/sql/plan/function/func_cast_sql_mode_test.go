// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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

// TestAssignCastAsksSqlModeOnlyOutOfRange counts the lookups of the SQL mode in
// a batch, and checks that the mode still decides between error and warning.
func TestAssignCastAsksSqlModeOnlyOutOfRange(t *testing.T) {
	decimal := types.New(types.T_decimal64, 10, 1)
	for _, tc := range []struct {
		name    string
		source  types.Type
		values  any
		target  types.Type
		mode    string
		want    any
		fails   bool
		lookups int
	}{
		{"decimal in range", decimal, []types.Decimal64{1270, 15, 0}, types.T_int8.ToType(), "STRICT_TRANS_TABLES", []int8{127, 2, 0}, false, 0},
		{"double in range", types.T_float64.ToType(), []float64{127, 2.5, 0}, types.T_int8.ToType(), "STRICT_TRANS_TABLES", []int8{127, 2, 0}, false, 0},
		{"decimal strict", decimal, []types.Decimal64{10, 1275, 2000}, types.T_int8.ToType(), "STRICT_TRANS_TABLES", nil, true, 1},
		{"double strict", types.T_float64.ToType(), []float64{1, 128, 200}, types.T_int8.ToType(), "STRICT_TRANS_TABLES", nil, true, 1},
		{"decimal not strict", decimal, []types.Decimal64{10, 1275, 2000}, types.T_int8.ToType(), "", []int8{1, 127, 127}, false, 1},
		{"double not strict", types.T_float64.ToType(), []float64{-1, 300, 7}, types.T_uint8.ToType(), "", []uint8{0, 255, 7}, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			lookups := 0
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
				if name == "sql_mode" {
					lookups++
				}
				return tc.mode, nil
			})
			warnings := &numericWarningSession{}
			proc.WarningSink = warnings
			var noTarget any = []int8{}
			if tc.target.Oid == types.T_uint8 {
				noTarget = []uint8{}
			}
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(tc.source, tc.values, nil),
				NewFunctionTestInput(tc.target, noTarget, nil),
			}, NewFunctionTestResult(tc.target, tc.fails, tc.want, nil), NewAssignCast)
			defer fc.Free()
			ok, info := fc.Run()
			require.True(t, ok, info)
			require.Equal(t, tc.lookups, lookups)
			if tc.fails || tc.lookups == 0 {
				require.Empty(t, warnings.warnings)
			} else {
				require.Len(t, warnings.warnings, 2)
			}
		})
	}
}

// TestAssignCastAsksSqlModeOnlyForLongText does the same for the conversion of one
// text, as in ON DUPLICATE KEY UPDATE.
func TestAssignCastAsksSqlModeOnlyForLongText(t *testing.T) {
	text, null := types.T_varchar.ToType(), []bool{true}
	for _, tc := range []struct {
		name    string
		value   string
		nulls   []bool
		target  types.Type
		mode    string
		want    string
		fails   bool
		lookups int
	}{
		{"fits", "green", nil, types.New(types.T_varchar, 5, 0), "STRICT_TRANS_TABLES", "green", false, 0},
		{"fits char", "red", nil, types.New(types.T_char, 5, 0), "", "red", false, 0},
		{"padded", "red", nil, types.New(types.T_binary, 5, 0), "STRICT_TRANS_TABLES", "red\x00\x00", false, 0},
		{"text", "red", nil, types.T_text.ToType(), "STRICT_TRANS_TABLES", "red", false, 0},
		{"tinytext strict", strings.Repeat("x", 256), nil, types.New(types.T_text, 255, 0), "STRICT_TRANS_TABLES", "", true, 1},
		{"tinytext not strict", strings.Repeat("x", 256), nil, types.New(types.T_text, 255, 0), "", strings.Repeat("x", 255), false, 1},
		{"empty column", "", nil, types.New(types.T_varchar, 0, 0), "STRICT_TRANS_TABLES", "", false, 0},
		{"empty column strict", "r", nil, types.New(types.T_varchar, 0, 0), "STRICT_TRANS_TABLES", "", true, 1},
		{"null", "", null, types.New(types.T_varchar, 5, 0), "STRICT_TRANS_TABLES", "", false, 0},
		{"fits in characters", "größe", nil, types.New(types.T_varchar, 5, 0), "STRICT_TRANS_TABLES", "größe", false, 1},
		{"strict", "yellow", nil, types.New(types.T_varchar, 5, 0), "STRICT_TRANS_TABLES", "", true, 1},
		{"strict binary", "yellow", nil, types.New(types.T_varbinary, 5, 0), "STRICT_TRANS_TABLES", "", true, 1},
		{"not strict", "yellow", nil, types.New(types.T_varchar, 5, 0), "", "yello", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			lookups := 0
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
				if name == "sql_mode" {
					lookups++
				}
				return tc.mode, nil
			})
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, []string{tc.value}, tc.nulls),
				NewFunctionTestInput(tc.target, []string{}, nil),
			}, NewFunctionTestResult(tc.target, tc.fails, []string{tc.want}, tc.nulls), NewAssignCast)
			defer fc.Free()
			ok, info := fc.Run()
			require.True(t, ok, info)
			require.Equal(t, tc.lookups, lookups)
		})
	}
}
