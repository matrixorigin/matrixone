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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestJSONArgumentDiagnostics(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name   string
		fn     fEvalFn
		result types.T
		args   []string
		number uint16
		state  string
	}{
		{"extract_document", newOpBuiltInJsonExtract().jsonExtract, types.T_json, []string{"{bad}", "$.a"}, 3141, "22032"},
		{"extract_dynamic_path", newOpBuiltInJsonExtract().jsonExtract, types.T_json, []string{"[0]", "$[-1]"}, 3143, "42000"},
		{"depth_document", JsonDepth, types.T_int64, []string{"{bad}"}, 3141, "22032"},
		{"type_document", newOpBuiltInJsonType().jsonType, types.T_varchar, []string{"{bad}"}, 3141, "22032"},
		{"contains_candidate", newOpBuiltInJsonContains().jsonContains, types.T_int64, []string{"[1]", "{bad}"}, 3141, "22032"},
		{"length_document", JsonLength, types.T_int64, []string{"{bad}"}, 3141, "22032"},
		{"remove_path", newOpBuiltInJsonRemove().buildJsonRemove, types.T_json, []string{"{}", "no-dollar"}, 3143, "42000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := make([]FunctionTestInput, len(tc.args))
			for i, arg := range tc.args {
				inputs[i] = NewFunctionTestInput(types.T_varchar.ToType(), []string{arg}, nil)
			}
			fc := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(tc.result.ToType(), true, nil, nil), tc.fn)
			defer fc.Free()
			require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
			err := fc.fn(fc.parameters, fc.result, proc, fc.fnLength, nil)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, tc.number, moErr.MySQLCode(), err)
			require.Equal(t, tc.state, moErr.SqlState())
		})
	}
}

func TestJSONCastDiagnostics(t *testing.T) {
	proc := testutil.NewProcess(t)
	jsonType := types.T_json.ToType()
	for _, tc := range []struct {
		name   string
		fn     fEvalFn
		number uint16
		state  string
	}{
		{"explicit", NewExplicitCast, 3141, "22032"},
		{"implicit", NewCast, moerr.ER_UNKNOWN_ERROR, "HY000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"{bad}"}, nil),
				NewFunctionTestInput(jsonType, []string{}, nil),
			}, NewFunctionTestResult(jsonType, true, nil, nil), tc.fn)
			defer fc.Free()
			require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
			err := fc.fn(fc.parameters, fc.result, proc, fc.fnLength, nil)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, tc.number, moErr.MySQLCode(), err)
			require.Equal(t, tc.state, moErr.SqlState())
		})
	}
}
