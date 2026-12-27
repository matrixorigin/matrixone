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

// bindColumnCollations applies declared UCA column collations (utf8mb4_0900_ai_ci
// and utf8mb4_unicode_ci) onto the scan schema without altering catalog storage.
func bindColumnCollations(ctx context.Context, table *TableDef) *TableDef {
	bound := bindRawTextKeys(table)
	declared, _ := declaredColumnCollations(ctx, bound)
	if len(declared) == 0 {
		return bound
	}
	for i, col := range bound.Cols {
		if !supportsColumnCharset(&col.Typ) || hasRawTextKey(bound, col.Name) {
			continue
		}
		name, ok := declared[col.Name]
		if !ok {
			continue
		}
		var identity uint32
		switch name {
		case "utf8mb4_0900_ai_ci":
			identity = uca0900AICollation
		case "utf8mb4_0900_as_cs":
			identity = uca0900ASCSCollation
		case "utf8mb4_unicode_ci", "utf8_unicode_ci", "utf8mb3_unicode_ci":
			identity = unicodeCILiteralCollation
		default:
			continue
		}
		if bound == table {
			bound = CloneTableDefForPlan(table, true)
		}
		copied := *bound.Cols[i]
		copied.Typ.EnumEncoding = identity
		bound.Cols[i] = &copied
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
		switch v := ast.(type) {
		case *tree.ParenExpr:
			if v.ExplicitCollation != "" {
				return strings.ToLower(v.ExplicitCollation)
			}
			ast = v.Expr
		case *tree.CollateExpr:
			return strings.ToLower(v.Collation)
		case *tree.NumVal:
			return strings.ToLower(v.ExplicitCollation)
		case *tree.UnresolvedName:
			return strings.ToLower(v.ExplicitCollation)
		case *tree.ParamExpr:
			return strings.ToLower(v.ExplicitCollation)
		default:
			return ""
		}
	}
}

// Normalize MySQL's utf8 charset alias to utf8mb3 without conflating distinct
// charsets such as utf8mb4 and utf8mb3.
func canonicalLikeCollationName(name string) string {
	lower := strings.ToLower(name)
	if strings.HasPrefix(lower, "utf8_") {
		return "utf8mb3_" + strings.TrimPrefix(lower, "utf8_")
	}
	return lower
}

// Resolve the comparison collation before falling back to a declared column
// or table default. COLLATE has coercibility zero in MySQL, so either explicit
// operand wins over an implicit declaration. Two different explicit names are
// an illegal mix even when both are otherwise accepted by the parser.
func (b *baseBinder) like0900Collation(subjectAst, patternAst tree.Expr, subject *Expr) (string, error) {
	subjectExplicit := explicitLikeCollation(subjectAst)
	patternExplicit := explicitLikeCollation(patternAst)
	if subjectExplicit != "" && patternExplicit != "" &&
		canonicalLikeCollationName(subjectExplicit) != canonicalLikeCollationName(patternExplicit) {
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
	// CREATE SQL, not the storage selector. If comparison resolution already
	// selected a non-0900 domain (for example binary/utf8mb4_bin precedence),
	// keep that resolved domain instead of re-reading the subject declaration.
	if subject == nil {
		return "", nil
	}
	if (subject.Typ.EnumEncoding != 0 || subject.Typ.CollationCoercibilitySet) &&
		subject.Typ.EnumEncoding != uca0900AICollation &&
		subject.Typ.EnumEncoding != uca0900ASCSCollation {
		return "", nil
	}
	col := subject.GetCol()
	if col == nil || b.ctx == nil || b.builder == nil || b.builder.qry == nil {
		return "", nil
	}
	binding := b.ctx.bindingByTag[col.RelPos]
	if binding == nil || binding.nodeId < 0 || int(binding.nodeId) >= len(b.builder.qry.Nodes) {
		return "", nil
	}
	table := b.builder.qry.Nodes[binding.nodeId].TableDef
	if table == nil || col.ColPos < 0 || int(col.ColPos) >= len(table.Cols) || !strings.Contains(strings.ToLower(table.Createsql), "utf8mb4_0900_") {
		return "", nil
	}
	columns, tableDefault := declaredColumnCollations(b.GetContext(), table)
	return effectiveColumnCollation(columns, tableDefault, table.Cols[col.ColPos].Name), nil
}

func effectiveLikeExprCollation(
	ctx context.Context,
	expr *Expr,
	bindCtx *BindContext,
	builder *QueryBuilder,
) (stringCollation, bool) {
	if expr == nil || builder == nil || builder.qry == nil {
		return stringCollation{}, false
	}
	resolved, _, enriched := resolveLikeExprCollation(ctx, expr, bindCtx, builder, nil)
	return resolved, enriched
}

func resolveLikeTableCollation(ctx context.Context, table *TableDef, colPos int32) (uint32, bool) {
	if table == nil || colPos < 0 || int(colPos) >= len(table.Cols) {
		return 0, false
	}
	col := table.Cols[colPos]
	if !supportsColumnCharset(&col.Typ) || hasExplicitUTF8MB4Bin(&col.Typ) {
		return 0, false
	}
	declared, tableDefault := declaredColumnCollations(ctx, table)
	switch effectiveColumnCollation(declared, tableDefault, col.Name) {
	case "utf8mb4_0900_ai_ci":
		return uca0900AICollation, true
	case "utf8mb4_0900_as_cs":
		return uca0900ASCSCollation, true
	case "utf8mb4_unicode_ci", "utf8_unicode_ci", "utf8mb3_unicode_ci":
		if hasRawTextKey(table, col.Name) {
			return 0, false
		}
		return unicodeCILiteralCollation, true
	default:
		return 0, false
	}
}

func resolveLikeBindingNodeID(relPos int32, bindCtx *BindContext, builder *QueryBuilder) (int32, bool) {
	for c := bindCtx; c != nil; c = c.parent {
		if binding := c.bindingByTag[relPos]; binding != nil &&
			binding.nodeId >= 0 && int(binding.nodeId) < len(builder.qry.Nodes) {
			return binding.nodeId, true
		}
	}
	if id, ok := builder.tag2NodeID[relPos]; ok && id >= 0 && int(id) < len(builder.qry.Nodes) {
		return id, true
	}
	return 0, false
}

func likeNodeBindCtx(builder *QueryBuilder, nodeID int32) *BindContext {
	if builder == nil || nodeID < 0 || int(nodeID) >= len(builder.ctxByNode) {
		return nil
	}
	return builder.ctxByNode[nodeID]
}

func resolveLikeNodeOutputCollation(
	ctx context.Context,
	nodeID, relPos, colPos int32,
	base stringCollation,
	builder *QueryBuilder,
	visited map[[2]int32]bool,
) (stringCollation, bool, bool) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || colPos < 0 {
		return base, true, false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return base, true, false
	}
	adopt := func(src *Expr, srcCtx *BindContext) (stringCollation, bool, bool) {
		cand, ok, changed := resolveLikeExprCollation(ctx, src, srcCtx, builder, visited)
		if !ok {
			return base, true, false
		}
		if changed {
			if cand.hasConflict() || (cand.identity == types.EnumCollationLegacy && cand.rank > base.rank) {
				return cand, true, true
			}
			return stringCollation{identity: cand.identity, rank: base.rank}, true, true
		}
		if src.GetV() == nil && cand.identity == types.EnumCollationLegacy && cand.rank > base.rank {
			return cand, true, true
		}
		return base, true, false
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if id, ok := resolveLikeTableCollation(ctx, node.TableDef, colPos); ok {
			return stringCollation{identity: id, rank: base.rank}, true, true
		}
		return base, true, false
	case plan.Node_PROJECT:
		if int(colPos) < len(node.ProjectList) {
			return adopt(node.ProjectList[colPos], likeNodeBindCtx(builder, nodeID))
		}
	case plan.Node_AGG:
		if len(node.BindingTags) >= 1 && node.BindingTags[0] == relPos && int(colPos) < len(node.GroupBy) {
			return adopt(node.GroupBy[colPos], likeNodeBindCtx(builder, nodeID))
		}
		if len(node.BindingTags) >= 2 && node.BindingTags[1] == relPos && int(colPos) < len(node.AggList) {
			return adopt(node.AggList[colPos], likeNodeBindCtx(builder, nodeID))
		}
	case plan.Node_WINDOW:
		if int(colPos) < len(node.WinSpecList) {
			if w := node.WinSpecList[colPos].GetW(); w != nil && w.WindowFunc != nil {
				return adopt(w.WindowFunc, likeNodeBindCtx(builder, nodeID))
			}
		}
	case plan.Node_SINK_SCAN:
		if len(node.SourceStep) > 0 {
			step := node.SourceStep[0]
			if step >= 0 && int(step) < len(builder.qry.Steps) {
				sinkID := builder.qry.Steps[step]
				if sinkID >= 0 && int(sinkID) < len(builder.qry.Nodes) {
					if sink := builder.qry.Nodes[sinkID]; sink != nil && len(sink.Children) == 1 {
						childID := sink.Children[0]
						childTag := int32(-1)
						if childID >= 0 && int(childID) < len(builder.qry.Nodes) && len(builder.qry.Nodes[childID].BindingTags) > 0 {
							childTag = builder.qry.Nodes[childID].BindingTags[0]
						}
						return resolveLikeNodeOutputCollation(ctx, childID, childTag, colPos, base, builder, visited)
					}
				}
			}
		}
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:
		var acc stringCollationAccumulator
		anyEnriched := false
		for _, childID := range node.Children {
			childTag := int32(-1)
			if childID >= 0 && int(childID) < len(builder.qry.Nodes) && len(builder.qry.Nodes[childID].BindingTags) > 0 {
				childTag = builder.qry.Nodes[childID].BindingTags[0]
			}
			cand, ok, changed := resolveLikeNodeOutputCollation(ctx, childID, childTag, colPos, base, builder, visited)
			if ok {
				acc.add(cand)
				anyEnriched = anyEnriched || changed
			}
		}
		if anyEnriched && acc.hasAny {
			res := acc.result()
			if res.hasConflict() || res.identity != base.identity || res.rank != base.rank {
				return res, true, true
			}
		}
		return base, true, false
	default:
		if node.TableDef != nil {
			if id, ok := resolveLikeTableCollation(ctx, node.TableDef, colPos); ok {
				return stringCollation{identity: id, rank: base.rank}, true, true
			}
		}
		if subCtx := likeNodeBindCtx(builder, nodeID); subCtx != nil && int(colPos) < len(subCtx.projects) {
			return adopt(subCtx.projects[colPos], subCtx)
		}
	}
	return base, true, false
}

func resolveLikeExprCollation(
	ctx context.Context,
	expr *Expr,
	bindCtx *BindContext,
	builder *QueryBuilder,
	visited map[[2]int32]bool,
) (stringCollation, bool, bool) {
	base, ok := expressionStringCollation(expr)
	if !ok {
		return stringCollation{}, false, false
	}
	if isNullLiteralExpr(expr) || base.rank == 0 || base.rank == 1 ||
		base.identity != types.EnumCollationLegacy || hasExplicitUTF8MB4Bin(&expr.Typ) {
		return base, true, false
	}

	if col := expr.GetCol(); col != nil {
		return resolveLikeColOrCorr(ctx, col.RelPos, col.ColPos, base, bindCtx, builder, visited)
	}
	if corr := expr.GetCorr(); corr != nil {
		return resolveLikeColOrCorr(ctx, corr.RelPos, corr.ColPos, base, bindCtx, builder, visited)
	}
	if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR && sub.RowSize == 1 {
		if subCtx := likeNodeBindCtx(builder, sub.NodeId); subCtx != nil && len(subCtx.projects) == 1 {
			cand, ok, changed := resolveLikeExprCollation(ctx, subCtx.projects[0], subCtx, builder, visited)
			if ok && changed {
				return cand, true, true
			}
		}
		return base, true, false
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		fnName := strings.ToLower(fn.Func.ObjName)
		if fnName == "cast" && !fn.SyntaxExplicitCast && len(fn.Args) == 2 && types.T(expr.Typ.Id).IsMySQLString() {
			if isNullLiteralExpr(fn.Args[0]) {
				return stringCollation{rank: 6}, true, true
			}
			if isCharacterPlanOID(types.T(fn.Args[0].Typ.Id)) {
				return resolveLikeExprCollation(ctx, fn.Args[0], bindCtx, builder, visited)
			}
		}
		indexes := stringResultValueIndexes(fnName, len(fn.Args))
		if len(indexes) == 0 {
			return base, true, false
		}
		var acc stringCollationAccumulator
		anyEnriched := false
		for _, idx := range indexes {
			if idx < 0 || idx >= len(fn.Args) {
				continue
			}
			cand, ok, changed := resolveLikeExprCollation(ctx, fn.Args[idx], bindCtx, builder, visited)
			if ok {
				acc.add(cand)
				anyEnriched = anyEnriched || changed
			}
		}
		if anyEnriched && acc.hasAny {
			res := acc.result()
			if res.hasConflict() || res.identity != base.identity || res.rank != base.rank {
				return res, true, true
			}
		}
	}
	return base, true, false
}

func resolveLikeColOrCorr(
	ctx context.Context,
	relPos, colPos int32,
	base stringCollation,
	bindCtx *BindContext,
	builder *QueryBuilder,
	visited map[[2]int32]bool,
) (stringCollation, bool, bool) {
	nodeID, ok := resolveLikeBindingNodeID(relPos, bindCtx, builder)
	if !ok {
		return base, true, false
	}
	if visited == nil {
		visited = make(map[[2]int32]bool)
	}
	key := [2]int32{relPos, colPos}
	if visited[key] {
		return base, true, false
	}
	visited[key] = true
	defer delete(visited, key)
	return resolveLikeNodeOutputCollation(ctx, nodeID, relPos, colPos, base, builder, visited)
}
