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
	stdjson "encoding/json"
	"fmt"
	"strings"
	"text/template"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// InitSQLTemplate is an InitSQL whose statements are text/template templates over
// Vars. ISCP renders them each time it runs the InitSQL; a rename changes Vars only.
//
// Templates see .db, .table, .index, .columns.<key> and .column_lists.<key>, and these
// functions: ident (a quoted identifier), qident (a qualified quoted identifier), sqlstr
// (a quoted SQL string literal), esc (an escaped SQL string literal body), json (a JSON
// string), jsonin (a JSON string without its quotes), join, trim, and render, which
// renders a named entry of Templates.
type InitSQLTemplate struct {
	Vars      InitSQLVars       `json:"vars"`
	Templates map[string]string `json:"templates,omitempty"`
	SQL       []string          `json:"sql"`
}

// InitSQLVars holds every name an InitSQLTemplate renders.
type InitSQLVars struct {
	DB          string              `json:"db"`
	Table       string              `json:"table"`
	Index       string              `json:"index,omitempty"`
	Columns     map[string]string   `json:"columns,omitempty"`
	ColumnLists map[string][]string `json:"column_lists,omitempty"`
}

// InitSQLRename is an in-place rename of table DbName.OldTable to NewTable and of its
// columns (Columns: old name -> new name). NewTable equals OldTable when only columns
// are renamed.
type InitSQLRename struct {
	DbName   string
	OldTable string
	NewTable string
	Columns  map[string]string
}

// Column returns the new name of column name, matched case-insensitively.
func (r InitSQLRename) Column(name string) (string, bool) {
	for from, to := range r.Columns {
		if strings.EqualFold(from, name) {
			return to, true
		}
	}
	return "", false
}

// NewInitSQLTemplate returns a template for the index named index of table db.table.
func NewInitSQLTemplate(db, table, index string) *InitSQLTemplate {
	return &InitSQLTemplate{Vars: InitSQLVars{DB: db, Table: table, Index: index}}
}

// SetColumn sets column var key to name.
func (t *InitSQLTemplate) SetColumn(key, name string) {
	if t.Vars.Columns == nil {
		t.Vars.Columns = make(map[string]string)
	}
	t.Vars.Columns[key] = name
}

// SetColumnList sets column list var key to names.
func (t *InitSQLTemplate) SetColumnList(key string, names []string) {
	if t.Vars.ColumnLists == nil {
		t.Vars.ColumnLists = make(map[string][]string)
	}
	t.Vars.ColumnLists[key] = names
}

// Encode returns the InitSQL payload of t.
func (t *InitSQLTemplate) Encode() (string, error) {
	b, err := json.Marshal(t)
	return string(b), err
}

// DecodeInitSQLTemplate decodes an InitSQL payload. ok is false for a payload that is
// not an InitSQLTemplate: a statement, or a JSON array or string of statements.
func DecodeInitSQLTemplate(payload string) (t *InitSQLTemplate, ok bool, err error) {
	if !strings.HasPrefix(strings.TrimSpace(payload), "{") {
		return nil, false, nil
	}
	t = &InitSQLTemplate{}
	if err = json.Unmarshal([]byte(payload), t); err != nil {
		return nil, false, err
	}
	if len(t.SQL) == 0 {
		return nil, false, moerr.NewInternalErrorNoCtx("init sql template has no statement")
	}
	return t, true, nil
}

// RenderInitSQL returns the statements of an InitSQL payload: the rendered statements of
// an InitSQL template, or the payload itself.
func RenderInitSQL(payload string) ([]string, error) {
	t, ok, err := DecodeInitSQLTemplate(payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return []string{payload}, nil
	}
	return t.Render()
}

// Render returns the statements of t rendered with its Vars.
func (t *InitSQLTemplate) Render() ([]string, error) {
	data := map[string]any{
		"db":           t.Vars.DB,
		"table":        t.Vars.Table,
		"index":        t.Vars.Index,
		"columns":      t.Vars.Columns,
		"column_lists": t.Vars.ColumnLists,
	}
	root := template.New("initsql").Option("missingkey=error")
	root.Funcs(template.FuncMap{
		"ident":  sqlquote.Ident,
		"qident": sqlquote.QualifiedIdent,
		"sqlstr": sqlquote.String,
		"esc":    sqlquote.EscapeString,
		"json":   jsonString,
		"jsonin": jsonInner,
		"join":   strings.Join,
		"trim":   strings.TrimSpace,
		"render": func(name string, v any) (string, error) {
			var sb strings.Builder
			err := root.ExecuteTemplate(&sb, name, v)
			return sb.String(), err
		},
	})
	for name, text := range t.Templates {
		if _, err := root.New(name).Parse(text); err != nil {
			return nil, err
		}
	}
	stmts := make([]string, len(t.SQL))
	for i, text := range t.SQL {
		name := fmt.Sprintf("sql#%d", i)
		if _, err := root.New(name).Parse(text); err != nil {
			return nil, err
		}
		var sb strings.Builder
		if err := root.ExecuteTemplate(&sb, name, data); err != nil {
			return nil, err
		}
		stmts[i] = sb.String()
	}
	return stmts, nil
}

// Rename applies r to the Vars of t, a template of the renamed table, and reports
// whether a var changed.
func (t *InitSQLTemplate) Rename(r InitSQLRename) bool {
	changed := false
	if t.Vars.Table != r.NewTable {
		t.Vars.Table, changed = r.NewTable, true
	}
	for key, name := range t.Vars.Columns {
		if to, ok := r.Column(name); ok && to != name {
			t.Vars.Columns[key], changed = to, true
		}
	}
	for _, names := range t.Vars.ColumnLists {
		for i, name := range names {
			trimmed := strings.TrimSpace(name)
			if to, ok := r.Column(trimmed); ok && to != trimmed {
				names[i], changed = to, true
			}
		}
	}
	return changed
}

// TemplateText returns s as template text that renders to s.
func TemplateText(s string) string {
	return strings.ReplaceAll(s, "{{", "{{`{{`}}")
}

// Placeholders marks string values of a struct to marshal as JSON with the template
// actions they stand for.
type Placeholders struct {
	actions []string
}

// Add returns a marker for action, to set as (part of) a string value.
func (p *Placeholders) Add(action string) string {
	p.actions = append(p.actions, action)
	return fmt.Sprintf("\x01%d\x01", len(p.actions)-1)
}

// JSON returns v marshaled as JSON and as template text, with each marker replaced by
// {{jsonin action}}: rendered, it is v marshaled with the values of the actions.
func (p *Placeholders) JSON(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	text := TemplateText(string(b))
	for i, action := range p.actions {
		marker, err := jsonInner(fmt.Sprintf("\x01%d\x01", i))
		if err != nil {
			return "", err
		}
		if !strings.Contains(text, marker) {
			return "", moerr.NewInternalErrorNoCtxf("init sql template marker %d is not in the JSON", i)
		}
		text = strings.ReplaceAll(text, marker, "{{jsonin "+action+"}}")
	}
	return text, nil
}

// ParamsTemplate returns index algo params as template text in which the value of
// catalog.IncludedColumns renders column list "include", and the columns of that list.
// Params without that key are returned as plain text, with an empty list.
func ParamsTemplate(params string) (string, []string, error) {
	dec := stdjson.NewDecoder(strings.NewReader(params))
	if tok, err := dec.Token(); err != nil || tok != stdjson.Delim('{') {
		return TemplateText(params), []string{}, nil
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return "", nil, err
		}
		start := int(dec.InputOffset())
		var value stdjson.RawMessage
		if err := dec.Decode(&value); err != nil {
			return "", nil, err
		}
		if tok != catalog.IncludedColumns {
			continue
		}
		var list string
		if err := stdjson.Unmarshal(value, &list); err != nil {
			return "", nil, err
		}
		end := int(dec.InputOffset())
		start += strings.Index(params[start:end], `"`)
		text := TemplateText(params[:start]) + `{{json (join .column_lists.include ",")}}` + TemplateText(params[end:])
		return text, strings.Split(list, ","), nil
	}
	return TemplateText(params), []string{}, nil
}

// BuildConfigPlaceholders sets the names of a build config to placeholders of the vars
// db, table, columns.pk and columns.part, with the primary key qualified by srcAlias.
func BuildConfigPlaceholders(ph *Placeholders, db, table, pkey, part *string, srcAlias string) {
	*db = ph.Add(".db")
	*table = ph.Add(".table")
	*pkey = srcAlias + "." + ph.Add(".columns.pk")
	*part = ph.Add(".columns.part")
}

// CrossApplyBuildTemplate returns `SELECT f.* from db.table AS src CROSS APPLY fn(params,
// cfg, src.pk, src.part[, src.include...]) AS f;` as a template, with cfgText the
// template text of the build config.
func CrossApplyBuildTemplate(db, table, index, fn, pk, part, params, cfgText string) (*InitSQLTemplate, error) {
	paramsText, include, err := ParamsTemplate(params)
	if err != nil {
		return nil, err
	}
	t := NewInitSQLTemplate(db, table, index)
	t.SetColumn("pk", pk)
	t.SetColumn("part", part)
	t.SetColumnList("include", include)
	t.Templates = map[string]string{"params": paramsText, "cfg": cfgText}
	t.SQL = []string{"SELECT f.* from {{qident .db .table}} AS `src` CROSS APPLY " + TemplateText(fn) +
		`({{sqlstr (render "params" .)}}, {{sqlstr (render "cfg" .)}}, {{qident "src" .columns.pk}}, ` +
		`{{qident "src" .columns.part}}{{range .column_lists.include}}{{with trim .}}, {{qident "src" .}}{{end}}{{end}}) AS f;`}
	return t, nil
}

// ReindexInitSQL returns the InitSQL `ALTER TABLE db.table ALTER REINDEX index algo
// FORCE_SYNC` as a template.
func ReindexInitSQL(db, table, index, algo string) (string, error) {
	t := NewInitSQLTemplate(db, table, index)
	t.SQL = []string{"ALTER TABLE {{ident .db}}.{{ident .table}} ALTER REINDEX {{ident .index}} " + TemplateText(algo) + " FORCE_SYNC"}
	return t.Encode()
}

func jsonString(s string) (string, error) {
	b, err := json.Marshal(s)
	return string(b), err
}

func jsonInner(s string) (string, error) {
	b, err := jsonString(s)
	if err != nil {
		return "", err
	}
	return b[1 : len(b)-1], nil
}
