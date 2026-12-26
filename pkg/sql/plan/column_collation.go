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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
			return paren.ExplicitCollation
		}
		ast = paren.Expr
	}
	switch v := ast.(type) {
	case *tree.NumVal:
		return strings.ToLower(v.ExplicitCollation)
	case *tree.UnresolvedName:
		return v.ExplicitCollation
	case *tree.ParamExpr:
		return v.ExplicitCollation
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

	// For existing 4.2 tables the column declaration is retained in the
	// CREATE SQL, not the storage selector.
	if subject == nil || b.ctx == nil || b.builder == nil || b.builder.qry == nil {
		return "", nil
	}
	return b.resolveLikeSubjectCollation(subject), nil
}

func (builder *QueryBuilder) setLikeExplicitCollation(tag, pos int32, collation string) {
	if builder.likeExplicitCollation == nil {
		builder.likeExplicitCollation = make(map[[2]int32]string)
	}
	builder.likeExplicitCollation[[2]int32{tag, pos}] = collation
}

// resolveLikeSubjectCollation traces pure column pass-through outputs across
// projections, derived tables, chained LATERAL domains, and GROUP BY keys back
// to an explicit projection COLLATE or base table column declaration. Computed
// expressions, aggregates, and set operations stop resolution.
func (b *baseBinder) resolveLikeSubjectCollation(subject *Expr) string {
	var seen map[[2]int32]bool
	for cur := subject; cur != nil; {
		var relPos, colPos int32
		if col := cur.GetCol(); col != nil {
			relPos, colPos = col.RelPos, col.ColPos
		} else if corr := cur.GetCorr(); corr != nil {
			relPos, colPos = corr.RelPos, corr.ColPos
		} else {
			return ""
		}
		ref := [2]int32{relPos, colPos}
		if seen[ref] {
			return ""
		}
		if seen == nil {
			seen = make(map[[2]int32]bool)
		}
		seen[ref] = true

		if explicit, ok := b.builder.likeExplicitCollation[ref]; ok {
			return explicit
		}
		if groupExpr := b.findLikeGroupExpr(relPos, colPos); groupExpr != nil {
			cur = groupExpr
			continue
		}
		nodeID, ok := b.builder.tag2NodeID[relPos]
		if !ok || nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) {
			return ""
		}
		node := b.builder.qry.Nodes[nodeID]
		if table := node.TableDef; table != nil {
			if colPos < 0 || int(colPos) >= len(table.Cols) || !strings.Contains(strings.ToLower(table.Createsql), "utf8mb4_0900_") {
				return ""
			}
			columns, tableDefault := declaredColumnCollations(b.GetContext(), table)
			return effectiveColumnCollation(columns, tableDefault, table.Cols[colPos].Name)
		}
		switch node.NodeType {
		case plan.Node_PROJECT:
			if colPos < 0 || int(colPos) >= len(node.ProjectList) {
				return ""
			}
			cur = node.ProjectList[colPos]
		case plan.Node_AGG:
			if len(node.BindingTags) == 0 || node.BindingTags[0] != relPos || colPos < 0 || int(colPos) >= len(node.GroupBy) {
				return ""
			}
			cur = node.GroupBy[colPos]
		default:
			return ""
		}
	}
	return ""
}

func (b *baseBinder) findLikeGroupExpr(tag, pos int32) *Expr {
	for scope := b.ctx; scope != nil; scope = scope.parent {
		if scope.groupTag > 0 && scope.groupTag == tag && pos >= 0 && int(pos) < len(scope.groups) {
			return scope.groups[pos]
		}
	}
	return nil
}
