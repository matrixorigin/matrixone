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

package compile

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func renderedInitSQL(t *testing.T, payload string) string {
	stmts, err := compileplugin.RenderInitSQL(payload)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	return stmts[0]
}

type initSQLCaptureCtx struct {
	*stubCtx
	initSQL string
}

func (c *initSQLCaptureCtx) CreateIndexCdcTask(_, _ string, _ uint64, _ string, _ int8, _ bool, sql string, _ *plan.TableDef) error {
	c.initSQL = sql
	return nil
}

// legacyIvfCreateSQL is the ivf_create build before InitSQL templates.
func legacyIvfCreateSQL(t *testing.T, db, table, pk, part, params string) string {
	cfg := vectorindex.IndexTableConfig{
		SourceTableID: 7,
		MetadataTable: "__mo_meta",
		IndexTable:    "__mo_centroids",
		DbName:        db,
		SrcTable:      table,
		PKey:          "src." + pk,
		KeyPart:       part,
		DataSize:      10,
	}
	cfgbytes, err := json.Marshal(cfg)
	require.NoError(t, err)
	return fmt.Sprintf("SELECT * FROM ivf_create('%s', '%s') AS f;",
		sqlquote.EscapeString(params), sqlquote.EscapeString(string(cfgbytes)))
}

func asyncIvfCreateInitSQL(t *testing.T, db, table, pk, part, params string) string {
	ctx := &initSQLCaptureCtx{stubCtx: &stubCtx{
		qryDatabase:      db,
		originalTableDef: &plan.TableDef{Name: table, TblId: 7, Pkey: &plan.PrimaryKeyDef{PkeyColName: pk}},
	}}
	def := &plan.IndexDef{IndexName: "ix", IndexTableName: "__mo_centroids", Parts: []string{part}, IndexAlgoParams: params}
	require.NoError(t, ivfIndexCentroidsTable(ctx, def, db, ctx.originalTableDef, 10, "__mo_meta", false))
	require.NotEmpty(t, ctx.initSQL)
	return ctx.initSQL
}

// The InitSQL of an async CREATE INDEX renders the legacy ivf_create build, for names
// that need quoting in SQL, in JSON and in templates.
func TestIvfCreateTemplateRendersLegacyBuild(t *testing.T) {
	const params = `{"lists":"1","op_type":"vector_l2_ops","async":"true"}`
	for _, c := range [][4]string{
		{"db1", "t", "id", "v"},
		{"db`1", "t`'\"<x>{{.db}}", "i d\\", "v`{{"},
	} {
		got := renderedInitSQL(t, asyncIvfCreateInitSQL(t, c[0], c[1], c[2], c[3], params))
		require.Equal(t, legacyIvfCreateSQL(t, c[0], c[1], c[2], c[3], params), got, "%q", c)
	}
	for _, params := range []string{
		`{"lists":"1","async":"true","included_columns":null}`,
		`{"lists":"1","async":"true","included_columns":3}`,
		`{"lists":"1","async":"true","included_columns":"\u0061"}`,
		`{"lists":"1","async":"true","included_columns":"a","included_columns":"b"}`,
	} {
		got := renderedInitSQL(t, asyncIvfCreateInitSQL(t, "db1", "t", "id", "v", params))
		require.Equal(t, legacyIvfCreateSQL(t, "db1", "t", "id", "v", params), got, params)
	}
}

// A rename changes the vars of the stored template only, and the template then renders
// the build of the renamed table and columns.
func TestIvfCreateTemplateRename(t *testing.T) {
	const params = `{"lists":"1","op_type":"vector_l2_ops","async":"true"}`
	stored, ok, err := compileplugin.DecodeInitSQLTemplate(asyncIvfCreateInitSQL(t, "db1", "t", "id", "v", params))
	require.NoError(t, err)
	require.True(t, ok)
	sqlBefore := append([]string(nil), stored.SQL...)
	require.True(t, stored.Rename(compileplugin.InitSQLRename{DbName: "db1", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"id": "pk2", "v": "v2"}}))
	require.Equal(t, sqlBefore, stored.SQL)
	got, err := stored.Render()
	require.NoError(t, err)
	require.Equal(t, []string{legacyIvfCreateSQL(t, "db1", "t2", "pk2", "v2", params)}, got)
}
