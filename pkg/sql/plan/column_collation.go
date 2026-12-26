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
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// COPY replays COLLATE even for a 4.2 table whose keys were written as
// raw text. Do not fold distinct stored keys into the same DML target.
// Both expression binding and runtime matchers consume the scan schema.
// Copy only affected columns, leaving the catalog and DDL types intact.
func bindRawTextKeys(table *TableDef) *TableDef {
	bound := table
	for i, col := range table.Cols {
		if col.Typ.EnumEncoding != types.EnumCollationGeneralCI || !supportsColumnCharset(&col.Typ) || !hasRawTextKey(table, col.Name) {
			continue
		}
		if bound == table {
			bound = CloneTableDefForPlan(table, true)
		}
		key := *col
		key.Typ.EnumEncoding = types.EnumCollationLegacy
		bound.Cols[i] = &key
	}
	return bound
}

func hasRawTextKey(table *TableDef, name string) bool {
	pk := table.Pkey
	raw := pk != nil && (pk.PkeyColName == name || slices.Contains(pk.Names, name))
	for _, idx := range table.Indexes {
		if !idx.Unique || !slices.Contains(idx.Parts, name) {
			continue
		}
		if unicodeCIIndex(idx) {
			return false
		}
		raw = true
	}
	return raw
}

func textColumnCollationScale(name string) (int32, bool) {
	switch name {
	case "", "utf8mb4_bin":
		return types.UTF8MB4BinColumnScale, true
	case "utf8_bin", "utf8_general_ci", "utf8_unicode_ci",
		"utf8mb3_bin", "utf8mb3_general_ci", "utf8mb3_unicode_ci",
		"utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_cs":
		// The declaration lives in rel_createsql. The released COLUMNS view
		// only reads text selectors 0 and 1.
		return 0, true
	default:
		return 0, false
	}
}

// CREATE accepts text collation declarations independently of the names
// represented by a released storage selector. Render either kind for replay.
func declaredTextColumnCollationClause(typ *Type, name, redundant string) string {
	if name == "" || !supportsColumnCharset(typ) {
		return ""
	}
	prefix := ""
	if strings.HasPrefix(name, "utf8mb4_") {
		prefix = " CHARACTER SET utf8mb4"
	}
	if _, supported := textColumnCollationScale(name); !supported {
		name = sqlquote.Ident(name)
	} else if strings.EqualFold(name, redundant) {
		return ""
	}
	return prefix + " COLLATE " + name
}

func columnCollationAttribute(attrs []tree.ColumnAttribute) string {
	var name string
	for _, attr := range attrs {
		if collate, ok := attr.(*tree.AttributeCollate); ok {
			name = strings.ToLower(collate.Collate)
		}
	}
	return name
}

// declaredColumnCollations reads display and replay metadata without changing
// the released encoding of column types in mo_columns.
func declaredColumnCollations(ctx context.Context, table *TableDef) (map[string]string, enumDDLDefault) {
	if table == nil {
		return nil, enumDDLDefault{}
	}
	sql := strings.ToLower(table.Createsql)
	if !strings.Contains(sql, "collate") && !strings.Contains(sql, "like") &&
		!strings.Contains(sql, "charset") && !strings.Contains(sql, "character") {
		return nil, enumDDLDefault{}
	}
	stmt := parsers.ParseCatalogDDL(ctx, table.Createsql)
	if stmt == nil {
		return nil, enumDDLDefault{}
	}
	defer stmt.Free()
	create, ok := stmt.(*tree.CreateTable)
	if !ok {
		return nil, enumDDLDefault{}
	}

	declared, tableDefault := createColumnCollations(create)
	if create.IsAsLike {
		// Older CREATE LIKE statements retain the source default separately.
		if fallback := table.EnumUnsupportedDefault; fallback != nil {
			tableDefault = enumDDLDefault{charset: fallback.Charset, collation: fallback.Collation}
		} else {
			tableDefault.collation = types.EnumCollationName(table.DefaultCharset)
		}
	}
	return declared, tableDefault
}

func createColumnCollations(create *tree.CreateTable) (map[string]string, enumDDLDefault) {
	tableDefault := enumCreateTableDefault(create.Options)
	tableDefault.collation = strings.ToLower(tableDefault.collation)
	var declared map[string]string
	for _, def := range create.Defs {
		if col, ok := def.(*tree.ColumnTableDef); ok {
			if name := columnCollationAttribute(col.Attributes); name != "" {
				if declared == nil {
					declared = make(map[string]string)
				}
				declared[col.Name.ColName()] = name
			}
		}
	}
	return declared, tableDefault
}

// A declared column collation takes precedence over the table default.
func effectiveColumnCollation(declared map[string]string, tableDefault enumDDLDefault, name string) string {
	if value := declared[name]; value != "" {
		return strings.ToLower(value)
	}
	return tableDefault.collation
}

func explicitLikeCollation(ast tree.Expr) string {
	for {
		paren, ok := ast.(*tree.ParenExpr)
		if !ok {
			break
		}
		if paren.ExplicitCollation != "" {
			return strings.ToLower(paren.ExplicitCollation)
		}
		ast = paren.Expr
	}
	switch v := ast.(type) {
	case *tree.NumVal:
		return strings.ToLower(v.ExplicitCollation)
	case *tree.UnresolvedName:
		return strings.ToLower(v.ExplicitCollation)
	case *tree.ParamExpr:
		return strings.ToLower(v.ExplicitCollation)
	}
	return ""
}

// Resolve the comparison collation before falling back to a declared column
// or table default. COLLATE has coercibility zero in MySQL, so either explicit
// operand wins over an implicit declaration. Two different explicit names are
// an illegal mix even when both are otherwise accepted by the parser.
func (b *baseBinder) like0900Collation(subjectAst, patternAst tree.Expr, subject *Expr) (string, error) {
	subjectExplicit := explicitLikeCollation(subjectAst)
	patternExplicit := explicitLikeCollation(patternAst)
	if subjectExplicit != "" && patternExplicit != "" && subjectExplicit != patternExplicit {
		return "", moerr.NewIllegalMixOfCollations(
			b.GetContext(), subjectExplicit, "EXPLICIT", patternExplicit, "EXPLICIT", "like")
	}
	if subjectExplicit != "" {
		return subjectExplicit, nil
	}
	if patternExplicit != "" {
		return patternExplicit, nil
	}

	return b.declared0900ColumnCollation(subject), nil
}

// declared0900ColumnCollation resolves a column's declared 0900 collation from
// its physical table CREATE SQL, supporting regular table-scan bindings,
// correlated outer-row references, and synthetic/projected bindings carrying
// colSourceTable metadata (such as updatable-view CHECK OPTION bindings).
func (b *baseBinder) declared0900ColumnCollation(expr *Expr) string {
	if expr == nil || b.ctx == nil || b.builder == nil {
		return ""
	}
	var relPos, colPos int32
	if col := expr.GetCol(); col != nil {
		relPos, colPos = col.RelPos, col.ColPos
	} else if corr := expr.GetCorr(); corr != nil {
		relPos, colPos = corr.RelPos, corr.ColPos
	} else {
		return ""
	}
	var binding *Binding
	for ctx := b.ctx; ctx != nil; ctx = ctx.parent {
		if ctx.repeatedUpdateRole != nil {
			if origRel, origCol, ok := ctx.repeatedUpdateRole.capturedColRef(relPos, colPos); ok {
				relPos, colPos = origRel, origCol
			}
		}
		if found := ctx.bindingByTag[relPos]; found != nil {
			binding = found
			break
		}
	}
	var table *TableDef
	var colName string
	if binding == nil {
		if ondup, ok := b.impl.(*OndupUpdateBinder); ok && ondup.tableDef != nil &&
			(relPos == ondup.scanTag || relPos == ondup.selectTag) &&
			colPos >= 0 && int(colPos) < len(ondup.tableDef.Cols) {
			table = ondup.tableDef
			colName = ondup.tableDef.Cols[colPos].Name
		} else {
			return ""
		}
	} else if binding.colSourceTable != nil {
		table = binding.colSourceTable
		if colPos < 0 || int(colPos) >= len(binding.cols) {
			return ""
		}
		colName = binding.cols[colPos]
	} else {
		if b.builder.qry == nil || binding.nodeId < 0 || int(binding.nodeId) >= len(b.builder.qry.Nodes) {
			return ""
		}
		table = b.builder.qry.Nodes[binding.nodeId].TableDef
		if table == nil || colPos < 0 || int(colPos) >= len(table.Cols) {
			return ""
		}
		colName = table.Cols[colPos].Name
	}
	if table == nil || colName == "" || !strings.Contains(strings.ToLower(table.Createsql), "utf8mb4_0900_") {
		return ""
	}
	columns, tableDefault := declaredColumnCollations(b.GetContext(), table)
	return effectiveColumnCollation(columns, tableDefault, colName)
}
