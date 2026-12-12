// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateLocalInfilePolicy(t *testing.T) {
	aggregate := func(data ...[]interface{}) ExecResult {
		result := &MysqlResultSet{}
		result.AddColumn(&MysqlColumn{})
		result.AddColumn(&MysqlColumn{})
		for _, row := range data {
			result.AddRow(row)
		}
		return result
	}

	for _, test := range []struct {
		name     string
		results  []ExecResult
		allowed  bool
		explicit bool
	}{
		{name: "unset_preserves_default_admission", results: []ExecResult{aggregate([]interface{}{int64(0), nil})}, allowed: true},
		{name: "explicit_on_numeric", results: []ExecResult{aggregate([]interface{}{int64(1), "1"})}, allowed: true},
		{name: "explicit_on_text", results: []ExecResult{aggregate([]interface{}{int64(1), "on"})}, allowed: true},
		{name: "explicit_off_numeric", results: []ExecResult{aggregate([]interface{}{int64(1), "0"})}, explicit: true},
		{name: "explicit_off_text", results: []ExecResult{aggregate([]interface{}{int64(1), "off"})}, explicit: true},
		{name: "null_configured_value", results: []ExecResult{aggregate([]interface{}{int64(1), nil})}},
		{name: "invalid_configured_value", results: []ExecResult{aggregate([]interface{}{int64(1), "unknown"})}},
		{name: "duplicate_configuration_cannot_admit", results: []ExecResult{aggregate([]interface{}{int64(2), "1"})}},
		{name: "invalid_number_of_configured_values", results: []ExecResult{aggregate([]interface{}{"unknown", "1"})}},
		{name: "missing_aggregate_row", results: []ExecResult{aggregate()}},
		{name: "unexpected_extra_aggregate_row", results: []ExecResult{aggregate([]interface{}{int64(0), nil}, []interface{}{int64(0), nil})}},
		{name: "missing_result_set"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := validateLocalInfilePolicy(context.Background(), test.results)
			if test.allowed {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			if test.explicit {
				code, state, _ := RewriteError(err, "")
				require.Equal(t, uint16(3948), code)
				require.Equal(t, "42000", state)
			}
		})
	}
}
