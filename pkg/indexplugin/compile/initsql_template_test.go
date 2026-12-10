// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestInitSQLTemplateRoundTrip(t *testing.T) {
	payload, err := ReindexInitSQL("d`b", "t`1", "i{{x", "ivfflat")
	require.NoError(t, err)
	stmts, err := RenderInitSQL(payload)
	require.NoError(t, err)
	require.Equal(t, []string{"ALTER TABLE `d``b`.`t``1` ALTER REINDEX `i{{x` ivfflat FORCE_SYNC"}, stmts)

	for _, raw := range []string{"SELECT 1", `["SELECT 1"]`, `"SELECT 1"`, ""} {
		tmpl, ok, err := DecodeInitSQLTemplate(raw)
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, tmpl)
	}
	stmts, err = RenderInitSQL("SELECT 1")
	require.NoError(t, err)
	require.Equal(t, []string{"SELECT 1"}, stmts)

	for _, bad := range []string{"{not json", `{"vars":{"db":"d"}}`} {
		_, _, err := DecodeInitSQLTemplate(bad)
		require.Error(t, err, bad)
	}
	for _, bad := range []string{`{"vars":{},"sql":["{{.nope}}"]}`, `{"vars":{},"sql":["{{ident .columns.pk}}"]}`, `{"vars":{},"sql":["{{"]}`,
		`{"vars":{},"templates":{"x":"{{"},"sql":["a"]}`, `{"vars":{},"sql":["{{render \"y\" .}}"]}`} {
		_, err := RenderInitSQL(bad)
		require.Error(t, err, bad)
	}
}

func TestTemplateTextAndPlaceholders(t *testing.T) {
	tmpl := NewInitSQLTemplate("db", "t", "ix")
	tmpl.SQL = []string{TemplateText("a {{.db}} {{{ b }}")}
	stmts, err := tmpl.Render()
	require.NoError(t, err)
	require.Equal(t, []string{"a {{.db}} {{{ b }}"}, stmts)

	type cfg struct {
		DB   string `json:"db"`
		Src  string `json:"src"`
		PKey string `json:"pkey"`
		Part string `json:"part"`
		Fix  string `json:"fix"`
	}
	names := []string{"d`b", "t'\"<&>{{.x}}\\", "i d", "vé"}
	var ph Placeholders
	c := cfg{Fix: "{{keep}}"}
	BuildConfigPlaceholders(&ph, &c.DB, &c.Src, &c.PKey, &c.Part, "src")
	text, err := ph.JSON(c)
	require.NoError(t, err)

	tmpl = NewInitSQLTemplate(names[0], names[1], "ix")
	tmpl.SetColumn("pk", names[2])
	tmpl.SetColumn("part", names[3])
	tmpl.Templates = map[string]string{"cfg": text}
	tmpl.SQL = []string{`{{render "cfg" .}}|{{sqlstr (render "cfg" .)}}|{{esc (render "cfg" .)}}`}
	stmts, err = tmpl.Render()
	require.NoError(t, err)
	want, err := json.Marshal(cfg{DB: names[0], Src: names[1], PKey: "src." + names[2], Part: names[3], Fix: "{{keep}}"})
	require.NoError(t, err)
	require.Equal(t, string(want)+"|"+sqlquote.String(string(want))+"|"+sqlquote.EscapeString(string(want)), stmts[0])

	var unused Placeholders
	unused.Add(".db")
	_, err = unused.JSON(cfg{})
	require.Error(t, err)
}

func TestParamsTemplate(t *testing.T) {
	for _, tc := range []struct {
		params  string
		list    []string
		renamed bool
	}{
		{`{"op_type":"vector_l2_ops"}`, nil, false},
		{"", nil, false},
		{"not json", nil, false},
		{`{"other":oops}`, nil, false},
		{`{"op_type":"vector_l2_ops","included_columns":"a,b"}`, []string{"a", "b"}, true},
		{`{"included_columns" : "a, b` + "`" + `" ,"x":"{{y}}"}`, []string{"a", " b`"}, true},
		{`{"n":{"included_columns":"z"},"included_columns":""}`, nil, false},
		{`{"included_columns":null}`, nil, false},
		{`{"included_columns":3}`, nil, false},
		{`{"included_columns":"\u0061lpha"}`, []string{"alpha"}, false},
		{`{"included_columns":"alpha","included_columns":"beta"}`, []string{"beta"}, false},
		{`{"included_columns":"a"`, nil, false},
	} {
		text, list, renamed := ParamsTemplate(tc.params)
		require.Equal(t, tc.list, list, tc.params)
		require.Equal(t, tc.renamed, renamed, tc.params)
		tmpl := NewInitSQLTemplate("db", "t", "ix")
		tmpl.SetColumnList("include", list)
		tmpl.SQL = []string{text}
		stmts, err := tmpl.Render()
		require.NoError(t, err, tc.params)
		require.Equal(t, []string{tc.params}, stmts)
	}
}

func TestInitSQLTemplateRename(t *testing.T) {
	newTmpl := func() *InitSQLTemplate {
		tmpl := NewInitSQLTemplate("DB", "T", "ix")
		tmpl.SetColumn("pk", "Id")
		tmpl.SetColumn("part", "v")
		tmpl.SetColumnList("include", []string{"a", " b", "v"})
		return tmpl
	}
	tmpl := newTmpl()
	require.True(t, tmpl.Rename(InitSQLRename{DbName: "db", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"ID": "pk2", "B": "b2", "v": "a", "a": "v"}}))
	require.Equal(t, InitSQLVars{DB: "DB", Table: "t2", Index: "ix",
		Columns:     map[string]string{"pk": "pk2", "part": "a"},
		ColumnLists: map[string][]string{"include": {"v", "b2", "a"}}}, tmpl.Vars)

	stale := newTmpl()
	require.True(t, stale.Rename(InitSQLRename{DbName: "db", OldTable: "x", NewTable: "x",
		Columns: map[string]string{"v": "v2"}}))
	require.Equal(t, "v2", stale.Vars.Columns["part"])

	for _, r := range []InitSQLRename{
		{DbName: "db", OldTable: "T", NewTable: "T", Columns: map[string]string{"zz": "y", "v": "v"}},
	} {
		tmpl := newTmpl()
		require.False(t, tmpl.Rename(r), "%+v", r)
		require.Equal(t, newTmpl().Vars, tmpl.Vars)
	}
}
