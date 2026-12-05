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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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

// insertIntoIvfpqIndexTableFormat is the SQL template used to populate the
// IVF-PQ index storage table. Lifted from pkg/sql/compile/util.go:126.
// The %s placeholders are pre-quoted/escaped via pkg/common/sqlquote: the
// source table and alias are quoted identifiers, params + config are escaped
// string literals, and the pk / part are quoted column references.
const insertIntoIvfpqIndexTableFormat = "SELECT f.* from %s AS %s CROSS APPLY ivfpq_create(%s, %s, %s, %s) AS f;"

// filterColumnsFromParams is lifted from pkg/sql/compile/util.go:640.
// Reads the comma-joined "included_columns" entry from the JSON algo-params
// blob and returns ", src.col1, src.col2, …".
func filterColumnsFromParams(indexAlgoParams, srcAlias string) string {
	if len(indexAlgoParams) == 0 {
		return ""
	}
	val, err := json.Get([]byte(indexAlgoParams), catalog.IncludedColumns)
	if err != nil {
		return ""
	}
	joined, err := val.StrictString()
	if err != nil || len(joined) == 0 {
		return ""
	}
	var sb strings.Builder
	for _, name := range strings.Split(joined, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		sb.WriteString(", ")
		sb.WriteString(sqlquote.QualifiedIdent(srcAlias, name))
	}
	return sb.String()
}

// legacyGenBuildSQL is the build generator before InitSQL templates, lifted from pkg/sql/compile/util.go:757.
func legacyGenBuildSQL(ctx compileplugin.CompileContext, indexDefs map[string]*plan.IndexDef) ([]string, error) {
	originalTableDef := ctx.OriginalTableDef()
	qryDatabase := ctx.QryDatabase()
	const srcAlias = "src"
	pkCol := originalTableDef.Pkey.PkeyColName

	meta, ok := indexDefs[catalog.Ivfpq_TblType_Metadata]
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("ivfpq_meta index definition not found")
	}
	idx, ok := indexDefs[catalog.Ivfpq_TblType_Storage]
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("ivfpq_index index definition not found")
	}

	cfg := vectorindex.IndexTableConfig{
		MetadataTable: meta.IndexTableName,
		IndexTable:    idx.IndexTableName,
		DbName:        qryDatabase,
		SrcTable:      originalTableDef.Name,
		PKey:          srcAlias + "." + pkCol,
		KeyPart:       idx.Parts[0],
	}
	if ignored, ok := indexDefs[catalog.IndexIgnored_TblType]; ok {
		cfg.IgnoredTable = ignored.IndexTableName
	}
	maxBadRecords, err := catalog.IndexParamMaxBadRecords(idx.IndexAlgoParams)
	if err != nil {
		return nil, err
	}
	cfg.MaxBadRecords = maxBadRecords

	threads, err := ctx.ResolveVariable("ivfpq_threads_build", true, false)
	if err != nil {
		return nil, err
	}
	cfg.ThreadsBuild = threads.(int64)

	// max_index_capacity now rides algo_params as a flat key (written at
	// CREATE INDEX); ivfpq_create reads it from there.
	gpusim, err := ctx.ResolveVariable("gpu_multi_simulation", true, false)
	if err != nil {
		return nil, err
	}
	cfg.GpuMultiSimulation = gpusim.(int64)

	cfgbytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}

	params := idx.IndexAlgoParams

	// Quoted column references for the ivfpq_create CROSS APPLY args: `src`.`pk`
	// and `src`.`vec`[, `src`.`inc`...]. Quoting via sqlquote keeps identifiers
	// containing backticks or reserved words valid.
	pkColExpr := sqlquote.QualifiedIdent(srcAlias, pkCol)
	part := sqlquote.QualifiedIdent(srcAlias, idx.Parts[0]) + filterColumnsFromParams(params, srcAlias)

	sql := fmt.Sprintf(insertIntoIvfpqIndexTableFormat,
		sqlquote.QualifiedIdent(qryDatabase, originalTableDef.Name),
		sqlquote.Ident(srcAlias),
		sqlquote.String(params),
		sqlquote.String(string(cfgbytes)),
		pkColExpr,
		part)
	return []string{sql}, nil
}

func buildTemplateCase(table, pk, part, included string) (*stubCompileContext, map[string]*plan.IndexDef) {
	ctx := &stubCompileContext{
		qryDatabase:      "db`1",
		originalTableDef: &plan.TableDef{Name: table, Pkey: &plan.PrimaryKeyDef{PkeyColName: pk}},
		vars:             map[string]any{"ivfpq_threads_build": int64(4), "gpu_multi_simulation": int64(0)},
	}
	defs := ivfpqIndexDefs()
	for _, def := range defs {
		def.Parts = []string{part}
	}
	params := `{"op_type":"vector_l2_ops"}`
	if included != "" {
		params = fmt.Sprintf(`{"op_type":"vector_l2_ops","included_columns":%s,"max_bad_records":"3"}`, json.MustMarshal(included))
	}
	defs[catalog.Ivfpq_TblType_Storage].IndexAlgoParams = params
	return ctx, defs
}

// The build template renders the statement of the legacy generator, for names that need
// quoting in SQL, in JSON and in templates.
func TestBuildTemplateRendersLegacyBuild(t *testing.T) {
	for _, c := range [][4]string{
		{"t", "id", "v", ""},
		{"t", "id", "v", "a,b"},
		{"t`'\"<x>{{.db}}", "i d\\", "v`{{", " a , b`'\"<&>"},
	} {
		ctx, defs := buildTemplateCase(c[0], c[1], c[2], c[3])
		want, err := legacyGenBuildSQL(ctx, defs)
		require.NoError(t, err)
		got, err := genBuildSQL(ctx, defs)
		require.NoError(t, err)
		require.Equal(t, want, got, "%q", c)
	}
	for _, params := range []string{
		`{"op_type":"vector_l2_ops","included_columns":null}`,
		`{"op_type":"vector_l2_ops","included_columns":3}`,
		`{"op_type":"vector_l2_ops","included_columns":"\u0061"}`,
		`{"op_type":"vector_l2_ops","included_columns":"a","included_columns":"b"}`,
		`{"op_type":"vector_l2_ops","included_columns":"a",`,
	} {
		ctx, defs := buildTemplateCase("t", "id", "v", "")
		defs[catalog.Ivfpq_TblType_Storage].IndexAlgoParams = params
		want, wantErr := legacyGenBuildSQL(ctx, defs)
		got, err := genBuildSQL(ctx, defs)
		if wantErr != nil {
			require.Error(t, err, params)
			continue
		}
		require.NoError(t, err, params)
		require.Equal(t, want, got, params)
	}
}

// A rename changes the vars of the stored template only, and the template then renders
// the build of the renamed table and columns.
func TestBuildTemplateRename(t *testing.T) {
	ctx, defs := buildTemplateCase("t", "id", "v", "a,b")
	tmpl, err := genBuildTemplate(ctx, defs)
	require.NoError(t, err)
	payload, err := tmpl.Encode()
	require.NoError(t, err)

	stored, ok, err := compileplugin.DecodeInitSQLTemplate(payload)
	require.NoError(t, err)
	require.True(t, ok)
	sqlBefore := append([]string(nil), stored.SQL...)
	templatesBefore := fmt.Sprint(stored.Templates)
	require.True(t, stored.Rename(compileplugin.InitSQLRename{DbName: "db`1", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"ID": "pk2", "v": "v2", "b": "b2"}}))
	require.Equal(t, sqlBefore, stored.SQL)
	require.Equal(t, templatesBefore, fmt.Sprint(stored.Templates))
	got, err := stored.Render()
	require.NoError(t, err)

	renamedCtx, renamedDefs := buildTemplateCase("t2", "pk2", "v2", "a,b2")
	want, err := legacyGenBuildSQL(renamedCtx, renamedDefs)
	require.NoError(t, err)
	require.Equal(t, want, got)

	require.False(t, stored.Rename(compileplugin.InitSQLRename{DbName: "db`1", OldTable: "t2", NewTable: "t2",
		Columns: map[string]string{"zz": "z"}}))
}
