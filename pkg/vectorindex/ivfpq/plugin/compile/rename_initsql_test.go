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

package compile

import (
	"encoding/json"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// canonicalInitSQL rewrites each JSON string literal of stmt to its sorted-key form.
func canonicalInitSQL(t *testing.T, stmt string) string {
	out, err := compileplugin.RewriteInitSQL(stmt, compileplugin.InitSQLRename{}, func(_ string, _ int, value string) (string, error) {
		var v any
		if json.Unmarshal([]byte(value), &v) != nil {
			return value, nil
		}
		b, err := json.Marshal(v)
		return string(b), err
	})
	require.NoError(t, err)
	return out
}

// The InitSQL of an async CREATE INDEX renamed by RenameInitSQL is the build of the
// renamed table and columns.
func TestRenameInitSQLMatchesRenamedBuild(t *testing.T) {
	build := func(table, pk, part, included string) []string {
		ctx := &stubCompileContext{
			qryDatabase:      "db1",
			originalTableDef: &plan.TableDef{Name: table, Pkey: &plan.PrimaryKeyDef{PkeyColName: pk}},
			vars:             map[string]any{"ivfpq_threads_build": int64(4), "ivfpq_max_index_capacity": int64(1024)},
		}
		defs := ivfpqIndexDefs()
		for _, def := range defs {
			def.Parts = []string{part}
		}
		defs[catalog.Ivfpq_TblType_Storage].IndexAlgoParams = `{"op_type":"vector_l2_ops","included_columns":"` + included + `"}`
		sqls, err := genBuildSQL(ctx, defs)
		require.NoError(t, err)
		return sqls
	}
	r := compileplugin.InitSQLRename{DbName: "db1", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"id": "pk2", "v": "v2", "b": "b2"}}
	got, err := Hooks{}.RenameInitSQL(build("t", "id", "v", "a,b"), r)
	require.NoError(t, err)
	want := build("t2", "pk2", "v2", "a,b2")
	require.Len(t, got, len(want))
	for i := range want {
		require.Equal(t, canonicalInitSQL(t, want[i]), canonicalInitSQL(t, got[i]))
	}

	same, err := Hooks{}.RenameInitSQL(build("t", "id", "v", "a,b"), compileplugin.InitSQLRename{DbName: "db1", OldTable: "x", NewTable: "y"})
	require.NoError(t, err)
	require.Equal(t, build("t", "id", "v", "a,b"), same)
}
