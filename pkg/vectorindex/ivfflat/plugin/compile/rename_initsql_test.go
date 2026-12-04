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

type initSQLCaptureCtx struct {
	*stubCtx
	initSQL string
}

func (c *initSQLCaptureCtx) CreateIndexCdcTask(_, _ string, _ uint64, _ string, _ int8, _ bool, sql string, _ *plan.TableDef) error {
	c.initSQL = sql
	return nil
}

// The InitSQL of an async CREATE INDEX renamed by RenameInitSQL is the build of the
// renamed table and columns.
func TestRenameInitSQLMatchesRenamedBuild(t *testing.T) {
	build := func(table, pk, part string) []string {
		ctx := &initSQLCaptureCtx{stubCtx: &stubCtx{
			qryDatabase:      "db1",
			originalTableDef: &plan.TableDef{Name: table, TblId: 7, Pkey: &plan.PrimaryKeyDef{PkeyColName: pk}},
		}}
		def := &plan.IndexDef{IndexName: "ix", IndexTableName: "__mo_centroids", Parts: []string{part},
			IndexAlgoParams: `{"lists":"1","op_type":"vector_l2_ops","async":"true"}`}
		require.NoError(t, ivfIndexCentroidsTable(ctx, def, "db1", ctx.originalTableDef, 10, "__mo_meta", false))
		require.NotEmpty(t, ctx.initSQL)
		return []string{ctx.initSQL}
	}
	r := compileplugin.InitSQLRename{DbName: "db1", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"id": "pk2", "v": "v2"}}
	got, err := Hooks{}.RenameInitSQL(build("t", "id", "v"), r)
	require.NoError(t, err)
	want := build("t2", "pk2", "v2")
	require.Equal(t, canonicalInitSQL(t, want[0]), canonicalInitSQL(t, got[0]))
	require.NotEqual(t, canonicalInitSQL(t, build("t", "id", "v")[0]), canonicalInitSQL(t, got[0]))
}
