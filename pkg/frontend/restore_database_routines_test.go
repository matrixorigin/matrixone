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

package frontend

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// A database restore validates only the restored functions' revisions, on
// every page.
func TestForEachRestoredFunctionRevisionInScope(t *testing.T) {
	const scope = "function_id in (select function_id from mo_catalog.mo_user_defined_function where db = 'd')"
	first := fmt.Sprintf("select function_id, revision from mo_catalog.mo_function_revisions where %s order by function_id, revision limit 128;", scope)
	next := fmt.Sprintf("select function_id, revision from mo_catalog.mo_function_revisions where %s and (function_id > 7 or (function_id = 7 and revision > 128)) order by function_id, revision limit 128;", scope)
	rows := make([][]interface{}, restoredFunctionRevisionPageSize)
	for i := range rows {
		rows[i] = []interface{}{"7", strconv.Itoa(i + 1)}
	}
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[first] = newMrsForRestoreStringRows([]string{"function_id", "revision"}, rows)
	bh.sql2result[next] = newMrsForRestoreStringRows([]string{"function_id", "revision"}, [][]interface{}{{"8", "1"}})
	visited := 0
	require.NoError(t, forEachRestoredFunctionRevisionIn(t.Context(), bh, scope, "function_id, revision", 2,
		func(int, []string) error { visited++; return nil }))
	require.Equal(t, restoredFunctionRevisionPageSize+1, visited)
	require.Equal(t, []string{first, next}, bh.executedSQLs)
}

// The column list read from mo_columns selects the same projection as the
// historical CREATE TABLE text an account restore uses.
func TestRoutineCatalogCopyColumnsFromColumnList(t *testing.T) {
	current := " function_id active_revision namespace_version canonical_input_descriptor return_descriptor signature_key_schema_version signature_fingerprint sql_mode "
	_, target, source, err := routineCatalogCopyColumns("mo_user_defined_function", current, "sql_mode")
	require.NoError(t, err)
	require.Equal(t, userDefinedFunctionCatalogColumns, target)
	require.Equal(t, userDefinedFunctionCatalogSourceColumns, source)

	_, _, source, err = routineCatalogCopyColumns("mo_user_defined_function", " function_id name args ", "'PIPES_AS_CONCAT'")
	require.NoError(t, err)
	require.Contains(t, source, "function_id, 0, 0, name")

	_, _, _, err = routineCatalogCopyColumns("mo_tables", current, "sql_mode")
	require.Error(t, err)
}
