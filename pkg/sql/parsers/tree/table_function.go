// Copyright 2022 Matrix Origin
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

package tree

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

const (
	SQLTVFName        = "sql_tvf"
	MOPluginTableName = "moplugin_table"
)

// HasKnownTableExecutionEffect reports table functions that can run external
// code or SQL capable of writes beyond the statement's transaction.
func HasKnownTableExecutionEffect(name string) bool {
	return strings.EqualFold(name, SQLTVFName) || strings.EqualFold(name, MOPluginTableName)
}

type TableFunction struct {
	statementImpl
	Func       *FuncExpr
	SelectStmt *Select
	// JSONTable holds the JSON_TABLE path and COLUMNS clause. The source
	// document stays in Func.Exprs so expression visitors still see it.
	JSONTable *JSONTable
}

func (t *TableFunction) Format(ctx *FmtCtx) {
	if t.JSONTable != nil && t.Func != nil && len(t.Func.Exprs) == 1 {
		ctx.WriteString("json_table(")
		// Keep a literal source document quoted so the text reparses.
		sourceCtx := *ctx
		sourceCtx.quoteString = false
		sourceCtx.singleQuoteString = true
		t.Func.Exprs[0].Format(&sourceCtx)
		ctx.WriteString(", ")
		formatJSONTableString(ctx, t.JSONTable.Path)
		formatJSONTableColumns(ctx, t.JSONTable.Columns)
		ctx.WriteByte(')')
		return
	}
	if t.Func != nil {
		t.Func.Format(ctx)
	}
}

func (t TableFunction) Id() string {
	return t.Func.Func.FunctionReference.(*UnresolvedName).ColName()
}

func (t *TableFunction) GetStatementType() string { return "Table Function" }
func (t *TableFunction) GetQueryType() string     { return QueryTypeOth }

// JSON_TABLE column kinds.
const (
	JSONTableColumnPath       = "path"
	JSONTableColumnExists     = "exists"
	JSONTableColumnOrdinality = "ordinality"
	JSONTableColumnNested     = "nested"
)

// JSON_TABLE ON EMPTY / ON ERROR actions.
const (
	JSONTableResponseNull    = "null"
	JSONTableResponseError   = "error"
	JSONTableResponseDefault = "default"
)

// JSONTable is the MySQL JSON_TABLE(expr, path COLUMNS (...)) clause.
type JSONTable struct {
	Path    string
	Columns []*JSONTableColumn
}

// JSONTableResponse is an ON EMPTY or ON ERROR clause.
type JSONTableResponse struct {
	Action  string
	Default string
}

// JSONTableColumn is one entry of a COLUMNS clause. Nested entries have only
// Path and Children.
type JSONTableColumn struct {
	Name     string
	Kind     string
	Type     *T
	Charset  *string
	Path     string
	OnEmpty  *JSONTableResponse
	OnError  *JSONTableResponse
	Children []*JSONTableColumn
	// ReversePolicies records that ON ERROR was written before ON EMPTY.
	ReversePolicies bool
}

func formatJSONTableString(ctx *FmtCtx, value string) {
	ctx.WriteString(sqlquote.StringWithMode(value, ctx.NoBackslashEscape()))
}

func formatJSONTableColumns(ctx *FmtCtx, columns []*JSONTableColumn) {
	ctx.WriteString(" columns(")
	for i, column := range columns {
		if i > 0 {
			ctx.WriteString(", ")
		}
		if column.Kind == JSONTableColumnNested {
			ctx.WriteString("nested path ")
			formatJSONTableString(ctx, column.Path)
			formatJSONTableColumns(ctx, column.Children)
			continue
		}
		ctx.WriteByte('`')
		ctx.WriteString(strings.ReplaceAll(column.Name, "`", "``"))
		ctx.WriteByte('`')
		if column.Kind == JSONTableColumnOrdinality {
			ctx.WriteString(" for ordinality")
			continue
		}
		ctx.WriteByte(' ')
		column.Type.InternalType.Format(ctx)
		if column.Charset != nil {
			ctx.WriteString(" character set ")
			ctx.WriteString(*column.Charset)
		}
		if column.Kind == JSONTableColumnExists {
			ctx.WriteString(" exists")
		}
		ctx.WriteString(" path ")
		formatJSONTableString(ctx, column.Path)
		formatJSONTableResponse(ctx, column.OnEmpty, "empty")
		formatJSONTableResponse(ctx, column.OnError, "error")
	}
	ctx.WriteByte(')')
}

func formatJSONTableResponse(ctx *FmtCtx, response *JSONTableResponse, clause string) {
	if response == nil {
		return
	}
	ctx.WriteByte(' ')
	ctx.WriteString(response.Action)
	if response.Action == JSONTableResponseDefault {
		ctx.WriteByte(' ')
		formatJSONTableString(ctx, response.Default)
	}
	ctx.WriteString(" on ")
	ctx.WriteString(clause)
}
