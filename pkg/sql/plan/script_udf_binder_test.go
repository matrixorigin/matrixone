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

package plan

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The script built-ins run whatever body they are given, so SQL text may not
// call them; only the routine binder does, after resolving a revision.
func TestScriptUdfBuiltinsAreNotCallableFromSQL(t *testing.T) {
	mock := NewMockOptimizer(false, nil)
	for _, sql := range []string{
		`select __mo_starlark_udf('{"definition_schema_version":1,"handler":"main","source":"def main(): return 1"}', cast(null as bigint))`,
		`select __MO_STARLARK_UDF('{}', cast(null as bigint), 1)`,
		`select __mo_jq_udf('{"definition_schema_version":1,"source":"1","arg_names":[]}', cast(null as bigint))`,
		`select n_name from nation where __mo_jq_udf('{}', cast(null as bool), n_nationkey)`,
	} {
		_, err := runOneStmt(mock, t, sql)
		require.ErrorContains(t, err, "not supported", sql)
	}
	// The guard is by name; an ordinary built-in still binds.
	_, err := runOneStmt(mock, t, `select jq('{"a":1}', '.a')`)
	require.NoError(t, err)
}
