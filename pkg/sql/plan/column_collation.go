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
	"encoding/binary"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Bind from the catalog once, keeping the logical Unicode comparison
// separate from the vector encoding shared with general_ci. A raw primary
// or full unique key must still address one stored value on upgraded tables.
func bindTableTextColumns(ctx context.Context, table *TableDef) (*TableDef, []bool) {
	bound := table
	var unicodeCI []bool
	var declared map[string]string
	checked := false
	lowerSQL := ""
	loadDeclared := func() {
		if !checked {
			checked = true
			if lowerSQL == "" {
				lowerSQL = strings.ToLower(table.Createsql)
			}
			if strings.Contains(lowerSQL, "unicode_ci") || strings.Contains(lowerSQL, "utf8mb4_0900_") {
				declared, _ = declaredColumnCollations(ctx, table)
			}
		}
	}
	for i, col := range table.Cols {
		if !supportsColumnCharset(&col.Typ) {
			continue
		}
		if col.Typ.EnumEncoding == types.EnumCollationGeneralCI {
			// A marked weight index is authoritative even without the source DDL.
			if !hasUnicodeCIIndex(table, col.Name) {
				loadDeclared()
				name := declared[col.Name]
				unicode := name == "utf8mb4_unicode_ci" || name == "utf8_unicode_ci" || name == "utf8mb3_unicode_ci"
				if hasRawTextKey(table, col.Name, unicode) {
					// Both expression binding and runtime matchers use the scan
					// schema. Never mutate the catalog or the DDL column type.
					if bound == table {
						bound = CloneTableDefForPlan(table, true)
					}
					key := *col
					key.Typ.EnumEncoding = types.EnumCollationLegacy
					bound.Cols[i] = &key
					continue
				}
				if !unicode {
					continue
				}
			}
			if unicodeCI == nil {
				unicodeCI = make([]bool, len(table.Cols))
			}
			unicodeCI[i] = true
			continue
		}
		if col.Typ.EnumEncoding == types.EnumCollationLegacy && !hasExplicitUTF8MB4Bin(&col.Typ) {
			if lowerSQL == "" && table.Createsql != "" {
				lowerSQL = strings.ToLower(table.Createsql)
			}
			if !strings.Contains(lowerSQL, "utf8mb4_0900_") {
				continue
			}
			loadDeclared()
			var identity uint32
			switch declared[col.Name] {
			case "utf8mb4_0900_ai_ci":
				identity = uca0900AICollation
			case "utf8mb4_0900_as_cs":
				identity = uca0900ASCSCollation
			default:
				continue
			}
			if hasRawTextKey(table, col.Name, false) {
				continue
			}
			if bound == table {
				bound = CloneTableDefForPlan(table, true)
			}
			copied := *bound.Cols[i]
			copied.Typ.EnumEncoding = identity
			bound.Cols[i] = &copied
		}
	}
	return bound, unicodeCI
}

// ALTER COPY replays the original COLLATE clause. A legacy text column
// can carry that declaration without a CI selector. The final COPY schema
// already accounts for renamed, added and explicitly redefined columns.
func AlterCopyTableDefault(table *TableDef) *tree.InheritedTableDefault {
	inherited := tree.NewInheritedTableDefault(table)
	for _, col := range table.Cols {
		if supportsColumnCharset(&col.Typ) && col.Typ.EnumEncoding == types.EnumCollationLegacy {
			if inherited.LegacyTextColumns == nil {
				inherited.LegacyTextColumns = make(map[string]bool)
			}
			inherited.LegacyTextColumns[col.Name] = true
		}
	}
	return inherited
}

func (b *Binding) markUnicodeCIColumn(pos int) {
	if b.unicodeCI == nil {
		b.unicodeCI = make([]bool, len(b.cols))
	}
	b.unicodeCI[pos] = true
}

func (b *Binding) isUnicodeCIColumn(pos int32) bool {
	return pos >= 0 && int(pos) < len(b.unicodeCI) && b.unicodeCI[pos]
}

func (bc *BindContext) applyExplicitTextCollation(expr *Expr, name string) {
	if name == "" || expr == nil || (!supportsColumnCharset(&expr.Typ) && !isNullLiteralExpr(expr)) {
		return
	}
	id, ok := explicitCollationIdentity(name)
	if !ok {
		return
	}
	bc.applyTextCollation(expr, stringCollation{identity: id, rank: 0})
}

// Both CI domains use one vector encoding. Record either choice, including
// general_ci when a scalar is replaced by its underlying Unicode column.
func (bc *BindContext) applyTextCollation(expr *Expr, domain stringCollation) {
	if bc != nil && (domain.identity == unicodeCILiteralCollation || domain.identity == types.EnumCollationGeneralCI) {
		bc.rememberUnicodeCI(expr, domain.identity == unicodeCILiteralCollation)
		domain.identity = types.EnumCollationGeneralCI
	}
	domain.apply(&expr.Typ)
}

func (bc *BindContext) rememberUnicodeCI(expr *Expr, unicode bool) {
	if bc.unicodeCIOverrides == nil {
		bc.unicodeCIOverrides = make(map[*Expr]bool)
	}
	bc.unicodeCIOverrides[expr] = unicode
}

func (bc *BindContext) unicodeCIResult(expr *Expr) bool {
	if bc == nil || expr == nil || expr.Typ.EnumEncoding != types.EnumCollationGeneralCI {
		return false
	}
	// The outer operand of IN/ANY/ALL was bound before the inner
	// comparison. An explicit general_ci (false) must also win here.
	for scope := bc; scope != nil; scope = scope.parent {
		if unicode, ok := scope.unicodeCIOverrides[expr]; ok {
			return unicode
		}
	}
	// Resolve only arguments that determine the returned text. A CASE
	// condition, for example, must not influence its result's collation.
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		domain, ok := bc.inheritedTextCollation(strings.ToLower(fn.Func.ObjName), fn.Args)
		return ok && domain.identity == unicodeCILiteralCollation
	}
	var rel, pos int32
	if col := expr.GetCol(); col != nil {
		rel, pos = col.RelPos, col.ColPos
	} else if corr := expr.GetCorr(); corr != nil {
		rel, pos = corr.RelPos, corr.ColPos
	} else {
		return false
	}
	// A quantified comparison is bound in the inner scope. Its left operand
	// may still refer to the outer table, and its right to a projected column.
	for scope := bc; scope != nil && pos >= 0; scope = scope.parent {
		if b := scope.bindingByTag[rel]; b != nil {
			return b.isUnicodeCIColumn(pos)
		}
		// A reference to a materialized slot retains the physical type
		// and coercibility, but its logical collation belongs to the
		// expression that produced it. Only follow the window value,
		// never its partition or ordering keys.
		if rel <= 0 {
			return false
		}
		var source *Expr
		switch {
		case (rel == scope.rootTag() || rel == scope.projectTag) && int(pos) < len(scope.projects):
			source = scope.projects[pos]
		case rel == scope.groupTag && int(pos) < len(scope.groups):
			source = scope.groups[pos]
		case rel == scope.aggregateTag && int(pos) < len(scope.aggregates):
			source = scope.aggregates[pos]
		case rel == scope.windowTag && int(pos) < len(scope.windows):
			source = scope.windows[pos].GetW().GetWindowFunc()
		default:
			continue
		}
		if col := source.GetCol(); col != nil && col.RelPos == rel {
			return false
		}
		return scope.unicodeCIResult(source)
	}
	return false
}

// A derived column retains the precedence of its source. Capture it
// before a literal or computed value becomes a column reference.
// Keep the added metadata local to the binding.
func projectedColumnType(expr *Expr) *Type {
	typ := &expr.Typ
	if !supportsColumnCharset(typ) || typ.CollationCoercibilitySet || expr.GetCol() != nil || expr.GetCorr() != nil {
		return typ
	}
	domain, ok := expressionStringCollation(expr)
	if !ok || domain.rank == 2 {
		return typ
	}
	projected := *typ
	domain.apply(&projected)
	return &projected
}

// A projected value can become a scalar and then a join column. Resolve
// coercibility while the source still has its original expression shape.
// The logical Unicode identity must never become a vector encoding.
func (bc *BindContext) inheritTextCollation(dst, src *Expr, owner *BindContext) {
	if bc == nil || dst == nil || src == nil || !supportsColumnCharset(&dst.Typ) || !supportsColumnCharset(&src.Typ) {
		return
	}
	if domain, ok := expressionStringCollationForComparison(src, owner, 0); ok {
		bc.applyTextCollation(dst, domain)
	}
}

// Quantified set and tuple comparisons can bind an independent copy of
// an operand. Preserve its resolved collation without changing the wire type.
func (bc *BindContext) copyComparisonExpr(expr *Expr) *Expr {
	clone := DeepCopyExpr(expr)
	if bc == nil || expr == nil {
		return clone
	}
	preserve := func(src, dst *Expr) {
		if src.Typ.EnumEncoding == types.EnumCollationGeneralCI {
			bc.rememberUnicodeCI(dst, bc.unicodeCIResult(src))
		}
	}
	if items := expr.GetList(); items != nil {
		for i, item := range items.List {
			preserve(item, clone.GetList().List[i])
		}
	} else {
		preserve(expr, clone)
	}
	return clone
}

func unicodeCISetOutput(branches []*BindContext, idx int) bool {
	var selected stringCollation
	found := false
	for _, branch := range branches {
		candidate, ok := expressionStringCollationForComparison(branch.results[idx], branch, 0)
		if !ok {
			continue
		}
		if !found {
			selected, found = candidate, true
		} else {
			selected = mergeStringCollation(selected, candidate)
		}
	}
	return found && selected.identity == unicodeCILiteralCollation
}

func hasRawTextKey(table *TableDef, name string, unicode bool) bool {
	if pk := table.Pkey; pk != nil && (pk.PkeyColName == name || slices.Contains(pk.Names, name)) {
		return true
	}
	for _, idx := range table.Indexes {
		if !idx.Unique || !slices.Contains(idx.Parts, name) || IsUnicodeCIIndex(idx) {
			continue
		}
		// Composite and prefix indexes store raw parts. Their backfill
		// compares the stored keys, but adding one must not change the
		// declared Unicode comparison of the whole column in a predicate.
		if unicode && (len(idx.Parts) > 1 || catalog.IndexPrefixLengthsFromParams(idx.IndexAlgoParams)[name] > 0) {
			continue
		}
		return true
	}
	return false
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

type likeNodeSlotKey struct {
	nodeID   int32
	relPos   int32
	colPos   int32
	identity uint32
	rank     uint32
}

type likeWalkResult struct {
	col        stringCollation
	ok         bool
	weak       bool
	hasUserVar bool
}

type likeTableDeclCache struct {
	declared     map[string]string
	tableDefault enumDDLDefault
}

type likeCollationWalk struct {
	ctx         context.Context
	builder     *QueryBuilder
	inStack     map[likeNodeSlotKey]bool
	slotMemo    map[likeNodeSlotKey]likeWalkResult
	hitCycle    bool
	resolveVars bool
	sawUserVar  bool
}

func exprIsUnknownString(e *Expr) bool {
	return e != nil && (e.GetP() != nil || e.GetV() != nil ||
		types.T(e.Typ.Id).IsMySQLString() || types.T(e.Typ.Id) == types.T_any)
}

func likeFuncValueIndexes(fnName string, fn *plan.Function) []int {
	if fn == nil {
		return nil
	}
	if fnName == "group_concat" {
		if count := groupConcatValueArgCount(fn); count > 0 {
			indexes := make([]int, count)
			for i := range indexes {
				indexes[i] = i
			}
			return indexes
		}
		return nil
	}
	return stringResultValueIndexes(fnName, len(fn.Args))
}

func likeWalkResultHasCollated(res likeWalkResult) bool {
	return res.ok && (isCollatedTextIdentity(res.col.identity) || res.col.hasConflict())
}

func (builder *QueryBuilder) resolveSetOpCollation(
	subCtxList []*BindContext,
	colIdx int,
) (setRes likeWalkResult, unionCol stringCollation, hasUnionCol bool, resolveVars bool) {
	if builder == nil || builder.qry == nil || colIdx < 0 {
		return likeWalkResult{}, stringCollation{}, false, false
	}
	runPass := func(doResolveVars bool) (likeWalkResult, stringCollation, bool, bool, bool) {
		walk := &likeCollationWalk{
			ctx:         builder.GetContext(),
			builder:     builder,
			resolveVars: doResolveVars,
		}
		var acc stringCollationAccumulator
		minWeak := false
		hasCollated := false
		for _, branch := range subCtxList {
			if branch == nil || colIdx >= len(branch.results) || branch.results[colIdx] == nil {
				continue
			}
			expr := branch.results[colIdx]
			if isEnumPlanType(&expr.Typ) || isCollatedTextIdentity(expr.Typ.EnumEncoding) {
				hasCollated = true
			}
			if cand := walk.resolveExpr(expr, branch); cand.ok {
				if likeWalkResultHasCollated(cand) {
					hasCollated = true
				}
				if !acc.hasAny || cand.col.rank < acc.minRank {
					minWeak = cand.weak
				} else if cand.col.rank == acc.minRank && !cand.weak {
					minWeak = false
				}
				acc.add(cand.col)
			}
		}
		if !acc.hasAny {
			return likeWalkResult{hasUserVar: walk.sawUserVar}, stringCollation{}, false, hasCollated, walk.sawUserVar
		}
		res := acc.result()
		adopted := adoptWalkResult(likeWalkResult{col: res, ok: true, weak: minWeak && !res.hasConflict() && res.rank > 2})
		adopted.hasUserVar = walk.sawUserVar
		return adopted, res, true, hasCollated, walk.sawUserVar
	}

	setRes, unionCol, hasUnionCol, hasCollated, sawUserVar := runPass(false)
	if hasCollated && sawUserVar {
		setRes, unionCol, hasUnionCol, _, _ = runPass(true)
		resolveVars = true
	}
	return setRes, unionCol, hasUnionCol, resolveVars
}

func groupConcatValueArgCount(fn *plan.Function) int {
	if fn == nil || len(fn.Args) == 0 {
		return 0
	}
	if fn.AggConfigType == plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER && len(fn.AggConfig) >= 5 {
		count := int(binary.BigEndian.Uint32(fn.AggConfig[1:5]))
		if count > 0 && count <= len(fn.Args) {
			return count
		}
		return 0
	}
	if len(fn.Args) < 2 {
		return 0
	}
	return len(fn.Args) - 1
}

func resolveLikeOperands(
	ctx context.Context,
	operands []*Expr,
	bindCtx *BindContext,
	builder *QueryBuilder,
) (enriched []*Expr, cmpOperands []*Expr, resolveVars bool) {
	if builder == nil || builder.qry == nil {
		return operands, operands, false
	}
	runPass := func(doResolveVars bool) ([]stringCollation, []bool, []likeWalkResult, bool, bool) {
		walk := &likeCollationWalk{
			ctx:         ctx,
			builder:     builder,
			resolveVars: doResolveVars,
		}
		bases := make([]stringCollation, len(operands))
		baseOK := make([]bool, len(operands))
		results := make([]likeWalkResult, len(operands))
		hasCollated := false
		for i, op := range operands {
			if op == nil {
				continue
			}
			if isEnumPlanType(&op.Typ) || isCollatedTextIdentity(op.Typ.EnumEncoding) {
				hasCollated = true
			}
			base, ok := expressionStringCollation(op)
			bases[i], baseOK[i] = base, ok
			if !ok {
				continue
			}
			res := walk.resolveExpr(op, bindCtx)
			results[i] = res
			if likeWalkResultHasCollated(res) {
				hasCollated = true
			}
		}
		return bases, baseOK, results, hasCollated, walk.sawUserVar
	}

	bases, baseOK, results, hasCollated, sawUserVar := runPass(false)
	if hasCollated && sawUserVar {
		bases, baseOK, results, _, _ = runPass(true)
		resolveVars = true
	}

	enriched = operands
	for i, op := range operands {
		if !baseOK[i] {
			if cmpOperands != nil {
				cmpOperands = append(cmpOperands, op)
			}
			continue
		}
		res := results[i]
		if !res.ok {
			if cmpOperands == nil {
				cmpOperands = make([]*Expr, i, len(operands))
				copy(cmpOperands, enriched[:i])
			}
			continue
		}
		effOp := op
		bindResolvedVar := resolveVars && op.GetV() != nil && !op.GetV().ValueKindBound
		if bindResolvedVar || res.col.hasConflict() || res.col.identity != bases[i].identity || res.col.rank != bases[i].rank {
			if &enriched[0] == &operands[0] {
				enriched = append([]*Expr(nil), operands...)
			}
			copied := *op
			if bindResolvedVar {
				copiedVar := *op.GetV()
				copiedVar.ValueKindBound = true
				copied.Expr = &plan.Expr_V{V: &copiedVar}
			}
			res.col.apply(&copied.Typ)
			enriched[i] = &copied
			effOp = &copied
		}
		if cmpOperands != nil {
			cmpOperands = append(cmpOperands, effOp)
		}
	}
	if cmpOperands == nil {
		cmpOperands = enriched
	}
	return enriched, cmpOperands, resolveVars
}

func (b *baseBinder) refineCollatedStringFunc(expr *Expr) (*Expr, error) {
	if b.builder == nil || b.builder.qry == nil || expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return expr, nil
	}
	if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 {
		return expr, nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return expr, nil
	}
	fnName := strings.ToLower(fn.Func.ObjName)
	indexes := likeFuncValueIndexes(fnName, fn)
	if len(indexes) == 0 {
		return expr, nil
	}
	hasCollated := isCollatedTextIdentity(expr.Typ.EnumEncoding) ||
		(expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 1)
	if !hasCollated {
		for _, idx := range indexes {
			if idx < 0 || idx >= len(fn.Args) || fn.Args[idx] == nil {
				continue
			}
			arg := fn.Args[idx]
			if isCollatedTextIdentity(arg.Typ.EnumEncoding) || isEnumPlanType(&arg.Typ) ||
				(arg.Typ.CollationCoercibilitySet && arg.Typ.CollationCoercibility == 1) {
				hasCollated = true
				break
			}
		}
	}
	inheritedOnly := false
	if !hasCollated {
		if len(b.builder.setOpLikeCollations) > 0 {
			inheritedOnly = true
		} else {
			for _, idx := range indexes {
				if idx < 0 || idx >= len(fn.Args) || fn.Args[idx] == nil {
					continue
				}
				var relPos int32
				if col := fn.Args[idx].GetCol(); col != nil {
					relPos = col.RelPos
				} else if corr := fn.Args[idx].GetCorr(); corr != nil {
					relPos = corr.RelPos
				} else {
					continue
				}
				if nodeID, ok := resolveLikeBindingNodeID(relPos, b.ctx, b.builder); ok {
					if node := b.builder.qry.Nodes[nodeID]; node != nil && node.NodeType == plan.Node_TABLE_SCAN &&
						node.TableDef != nil && strings.Contains(strings.ToLower(node.TableDef.Createsql), "collate") {
						inheritedOnly = true
						break
					}
				}
			}
		}
		if !inheritedOnly {
			return expr, nil
		}
	}
	base, ok := expressionStringCollation(expr)
	if !ok {
		return expr, nil
	}
	walk := &likeCollationWalk{
		ctx:     b.GetContext(),
		builder: b.builder,
	}
	res := walk.resolveExpr(expr, b.ctx)
	if walk.sawUserVar && (hasCollated || likeWalkResultHasCollated(res)) {
		walk = &likeCollationWalk{
			ctx:         b.GetContext(),
			builder:     b.builder,
			resolveVars: true,
		}
		res = walk.resolveExpr(expr, b.ctx)
	}
	if !res.ok {
		return expr, nil
	}
	if hasCollated && (res.col.hasConflict() || res.col.identity != base.identity || res.col.rank != base.rank) {
		res.col.apply(&expr.Typ)
	}
	if !res.col.hasConflict() && isCollatedTextIdentity(res.col.identity) {
		return walk.coerceWeakerBinaryExpr(expr, res.col, b.ctx)
	}
	return expr, nil
}

func (w *likeCollationWalk) resolveTableCollation(table *TableDef, colPos int32) (uint32, bool) {
	if table == nil || colPos < 0 || int(colPos) >= len(table.Cols) {
		return 0, false
	}
	col := table.Cols[colPos]
	if col == nil || !supportsColumnCharset(&col.Typ) || hasExplicitUTF8MB4Bin(&col.Typ) {
		return 0, false
	}
	if col.Typ.EnumEncoding != types.EnumCollationLegacy {
		if col.Typ.EnumEncoding == types.EnumCollationGeneralCI {
			if hasUnicodeCIIndex(table, col.Name) {
				return unicodeCILiteralCollation, true
			}
			if w.builder.likeTableDeclCache == nil {
				w.builder.likeTableDeclCache = make(map[*TableDef]likeTableDeclCache)
			}
			entry, cached := w.builder.likeTableDeclCache[table]
			if !cached {
				declared, tableDefault := declaredColumnCollations(w.ctx, table)
				entry = likeTableDeclCache{declared: declared, tableDefault: tableDefault}
				w.builder.likeTableDeclCache[table] = entry
			}
			switch effectiveColumnCollation(entry.declared, entry.tableDefault, col.Name) {
			case "utf8mb4_unicode_ci", "utf8_unicode_ci", "utf8mb3_unicode_ci":
				if !hasRawTextKey(table, col.Name, true) {
					return unicodeCILiteralCollation, true
				}
			}
		}
		return col.Typ.EnumEncoding, true
	}
	if w.builder.likeTableDeclCache == nil {
		w.builder.likeTableDeclCache = make(map[*TableDef]likeTableDeclCache)
	}
	entry, cached := w.builder.likeTableDeclCache[table]
	if !cached {
		declared, tableDefault := declaredColumnCollations(w.ctx, table)
		entry = likeTableDeclCache{declared: declared, tableDefault: tableDefault}
		w.builder.likeTableDeclCache[table] = entry
	}
	switch effectiveColumnCollation(entry.declared, entry.tableDefault, col.Name) {
	case "utf8mb4_0900_ai_ci":
		return uca0900AICollation, true
	case "utf8mb4_0900_as_cs":
		return uca0900ASCSCollation, true
	case "utf8mb4_unicode_ci", "utf8_unicode_ci", "utf8mb3_unicode_ci":
		if hasRawTextKey(table, col.Name, true) {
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

func (w *likeCollationWalk) nodeDefaultTag(nodeID int32) int32 {
	if nodeID < 0 || int(nodeID) >= len(w.builder.qry.Nodes) {
		return -1
	}
	if n := w.builder.qry.Nodes[nodeID]; n != nil && len(n.BindingTags) > 0 {
		return n.BindingTags[0]
	}
	return -1
}

func adoptWalkResult(res likeWalkResult) likeWalkResult {
	if !res.ok {
		return likeWalkResult{}
	}
	if res.col.hasConflict() {
		return likeWalkResult{col: res.col, ok: true}
	}
	if res.weak && res.col.rank > 2 {
		return likeWalkResult{col: res.col, ok: true, weak: true}
	}
	return likeWalkResult{col: stringCollation{identity: res.col.identity, rank: 2}, ok: true}
}

func (w *likeCollationWalk) adopt(src *Expr, srcCtx *BindContext, base stringCollation) likeWalkResult {
	if src == nil {
		return likeWalkResult{col: base, ok: true}
	}
	res := w.resolveExpr(src, srcCtx)
	if !res.ok {
		if exprIsUnknownString(src) {
			return likeWalkResult{}
		}
		return likeWalkResult{col: base, ok: true}
	}
	return adoptWalkResult(res)
}

func (w *likeCollationWalk) resolveNodeOutput(
	nodeID, relPos, colPos int32,
	base stringCollation,
) likeWalkResult {
	if nodeID < 0 || int(nodeID) >= len(w.builder.qry.Nodes) || colPos < 0 {
		return likeWalkResult{col: base, ok: true}
	}
	node := w.builder.qry.Nodes[nodeID]
	if node == nil {
		return likeWalkResult{col: base, ok: true}
	}

	key := likeNodeSlotKey{nodeID: nodeID, relPos: relPos, colPos: colPos, identity: base.identity, rank: base.rank}
	if cached, ok := w.slotMemo[key]; ok {
		return cached
	}
	if w.inStack[key] {
		w.hitCycle = true
		return likeWalkResult{col: base, ok: true}
	}
	if w.inStack == nil {
		w.inStack = make(map[likeNodeSlotKey]bool)
	}
	w.inStack[key] = true
	prevCycle := w.hitCycle
	w.hitCycle = false

	res := w.resolveNodeOutputUncached(node, nodeID, relPos, colPos, base)

	subtreeHitCycle := w.hitCycle
	delete(w.inStack, key)
	w.hitCycle = prevCycle || subtreeHitCycle
	if !subtreeHitCycle {
		if w.slotMemo == nil {
			w.slotMemo = make(map[likeNodeSlotKey]likeWalkResult)
		}
		w.slotMemo[key] = res
	}
	return res
}

func (w *likeCollationWalk) resolveSetBranch(nodeID, colPos int32, base stringCollation) likeWalkResult {
	if nodeID >= 0 && int(nodeID) < len(w.builder.qry.Nodes) {
		if cur := w.builder.qry.Nodes[nodeID]; cur != nil &&
			cur.NodeType == plan.Node_PROJECT && colPos >= 0 && int(colPos) < len(cur.ProjectList) && cur.ProjectList[colPos] != nil {
			src := cur.ProjectList[colPos]
			if res := w.resolveExpr(src, likeNodeBindCtx(w.builder, nodeID)); res.ok {
				return res
			}
			if exprIsUnknownString(src) {
				return likeWalkResult{}
			}
			return likeWalkResult{col: base, ok: true}
		}
	}
	return w.resolveNodeOutput(nodeID, w.nodeDefaultTag(nodeID), colPos, base)
}

func (w *likeCollationWalk) lookupSetOpCache(nodeID, colPos int32) (likeWalkResult, bool) {
	cached, ok := w.builder.setOpLikeCollations[[2]int32{nodeID, colPos}]
	if !ok {
		return likeWalkResult{}, false
	}
	if cached.hasUserVar {
		w.sawUserVar = true
	}
	if cached.hasUserVar && w.resolveVars {
		return likeWalkResult{}, false
	}
	return adoptWalkResult(cached), true
}

func (w *likeCollationWalk) resolveNodeOutputUncached(
	node *plan.Node,
	nodeID, relPos, colPos int32,
	base stringCollation,
) likeWalkResult {
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if id, ok := w.resolveTableCollation(node.TableDef, colPos); ok {
			return likeWalkResult{col: stringCollation{identity: id, rank: base.rank}, ok: true}
		}
		return likeWalkResult{col: base, ok: true}
	case plan.Node_PROJECT:
		if cached, ok := w.lookupSetOpCache(nodeID, colPos); ok {
			return cached
		}
		if int(colPos) < len(node.ProjectList) {
			return w.adopt(node.ProjectList[colPos], likeNodeBindCtx(w.builder, nodeID), base)
		}
		return likeWalkResult{col: base, ok: true}
	case plan.Node_AGG:
		if len(node.BindingTags) >= 1 && node.BindingTags[0] == relPos && int(colPos) < len(node.GroupBy) {
			return w.adopt(node.GroupBy[colPos], likeNodeBindCtx(w.builder, nodeID), base)
		}
		if len(node.BindingTags) >= 2 && node.BindingTags[1] == relPos && int(colPos) < len(node.AggList) {
			return w.adopt(node.AggList[colPos], likeNodeBindCtx(w.builder, nodeID), base)
		}
		return likeWalkResult{col: base, ok: true}
	case plan.Node_WINDOW:
		// All Node_WINDOW nodes in one SELECT share windowTag and record their
		// global column slot in WindowIdx (with optional Node_PARTITION nodes in between).
		curID := nodeID
		seenWin := make(map[int32]bool)
		for curID >= 0 && int(curID) < len(w.builder.qry.Nodes) && !seenWin[curID] {
			seenWin[curID] = true
			cur := w.builder.qry.Nodes[curID]
			if cur == nil {
				break
			}
			if cur.NodeType == plan.Node_WINDOW {
				if (len(cur.BindingTags) == 0 || cur.BindingTags[0] == relPos) &&
					cur.GetWindowIdx() == colPos && len(cur.WinSpecList) > 0 {
					if win := cur.WinSpecList[0].GetW(); win != nil && win.WindowFunc != nil {
						return w.adopt(win.WindowFunc, likeNodeBindCtx(w.builder, curID), base)
					}
					return likeWalkResult{col: base, ok: true}
				}
				if len(cur.Children) == 1 {
					curID = cur.Children[0]
					continue
				}
				break
			}
			if cur.NodeType == plan.Node_PARTITION && len(cur.Children) == 1 {
				curID = cur.Children[0]
				continue
			}
			break
		}
		if subCtx := likeNodeBindCtx(w.builder, nodeID); subCtx != nil && subCtx.windowTag == relPos && int(colPos) < len(subCtx.windows) {
			if win := subCtx.windows[colPos].GetW(); win != nil && win.WindowFunc != nil {
				return w.adopt(win.WindowFunc, subCtx, base)
			}
		}
		return likeWalkResult{col: base, ok: true}
	case plan.Node_DISTINCT, plan.Node_SORT, plan.Node_FILTER, plan.Node_SINK:
		if len(node.Children) == 1 {
			childID := node.Children[0]
			childRel := relPos
			if len(node.BindingTags) > 0 || childRel < 0 {
				childRel = w.nodeDefaultTag(childID)
			}
			return w.resolveNodeOutput(childID, childRel, colPos, base)
		}
		return likeWalkResult{col: base, ok: true}
	case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
		// SINK_SCAN reads its materialized sink step; recursive CTEs fix column
		// types and collations from their non-recursive anchor (SourceStep[0]).
		if len(node.SourceStep) > 0 {
			step := node.SourceStep[0]
			if step >= 0 && int(step) < len(w.builder.qry.Steps) {
				srcRootID := w.builder.qry.Steps[step]
				return w.resolveNodeOutput(srcRootID, w.nodeDefaultTag(srcRootID), colPos, base)
			}
		}
		return likeWalkResult{col: base, ok: true}
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:
		if cached, ok := w.lookupSetOpCache(nodeID, colPos); ok {
			return cached
		}
		var acc stringCollationAccumulator
		minWeak := false
		sawUnknown := false
		for _, childID := range node.Children {
			if cand := w.resolveSetBranch(childID, colPos, base); cand.ok {
				if !acc.hasAny || cand.col.rank < acc.minRank {
					minWeak = cand.weak
				} else if cand.col.rank == acc.minRank && !cand.weak {
					minWeak = false
				}
				acc.add(cand.col)
			} else {
				sawUnknown = true
			}
		}
		if acc.hasAny {
			res := acc.result()
			return adoptWalkResult(likeWalkResult{col: res, ok: true, weak: minWeak && res.rank > 2})
		}
		if sawUnknown {
			return likeWalkResult{}
		}
		return likeWalkResult{col: base, ok: true}
	default:
		// Table-backed scans (FUNCTION_SCAN/JSON_TABLE/UNNEST, EXTERNAL_SCAN,
		// VALUE_SCAN, MATERIAL_SCAN) and other operators must never fall through
		// to an enclosing BindContext.projects slice.
		return likeWalkResult{col: base, ok: true}
	}
}

func (w *likeCollationWalk) resolveUserVariable(
	expr *Expr,
	variable *plan.VarRef,
	base stringCollation,
) likeWalkResult {
	w.sawUserVar = true
	if w.resolveVars && w.builder != nil && w.builder.compCtx != nil {
		if resolver, ok := w.builder.compCtx.(userVariableTypeResolver); ok {
			kind, identity, tracked, err := resolver.ResolveUserVariableType(variable.Name)
			if !tracked {
				w.builder.hasUntrackedSessionDependency = true
			}
			if err != nil {
				if expr.Typ.EnumEncoding != types.EnumCollationLegacy {
					return likeWalkResult{col: base, ok: true, weak: base.rank > 2}
				}
				return likeWalkResult{}
			}
			if variable.ValueKindBound {
				kind = vector.PrepareParamKind(variable.ValueKind)
			}
			domain := userVariableStringCollation(identity)
			if !kind.IsString() {
				domain = stringCollation{identity: uint32(w.builder.connectionStringCollation()), rank: 5}
			}
			return likeWalkResult{col: domain, ok: true, weak: domain.rank > 2}
		}
	}
	if !variable.ValueKindBound && expr.Typ.EnumEncoding == types.EnumCollationLegacy && !expr.Typ.CollationCoercibilitySet {
		return likeWalkResult{}
	}
	return likeWalkResult{col: base, ok: true, weak: base.rank > 2}
}

func (w *likeCollationWalk) resolveExpr(expr *Expr, bindCtx *BindContext) likeWalkResult {
	base, ok := expressionStringCollation(expr)
	if !ok {
		return likeWalkResult{}
	}
	if base.identity == types.EnumCollationGeneralCI && bindCtx.unicodeCIResult(expr) {
		base.identity = unicodeCILiteralCollation
	}
	if expr.GetP() != nil && base.rank != 0 {
		return likeWalkResult{}
	}
	if isNullLiteralExpr(expr) {
		return likeWalkResult{col: base, ok: true, weak: base.rank > 2}
	}
	if base.rank == 0 {
		return likeWalkResult{col: base, ok: true}
	}
	if expr.GetLit() != nil {
		return likeWalkResult{col: base, ok: true, weak: base.rank > 2}
	}
	if isEnumPlanType(&expr.Typ) {
		return likeWalkResult{col: base, ok: true}
	}
	if raw, exists := storedMySQLSpecialTypeExpr(expr); exists && isEnumPlanType(&raw.Typ) {
		return likeWalkResult{col: base, ok: true}
	}
	if variable := w.builder.sourceUserVariable(expr); variable != nil {
		return w.resolveUserVariable(expr, variable, base)
	}
	if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR && sub.RowSize == 1 {
		return w.resolveNodeOutput(sub.NodeId, w.nodeDefaultTag(sub.NodeId), 0, stringCollation{identity: base.identity, rank: 2})
	}

	if col := expr.GetCol(); col != nil {
		return w.resolveColOrCorr(col.RelPos, col.ColPos, base, bindCtx)
	}
	if corr := expr.GetCorr(); corr != nil {
		return w.resolveColOrCorr(corr.RelPos, corr.ColPos, base, bindCtx)
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		fnName := strings.ToLower(fn.Func.ObjName)
		if fnName == "cast" && !fn.SyntaxExplicitCast &&
			len(fn.Args) == 2 && fn.Args[0] != nil && fn.Args[1] != nil && isCharacterPlanOID(types.T(expr.Typ.Id)) {
			if fn.Args[1].Typ.EnumEncoding != types.EnumCollationLegacy || hasExplicitUTF8MB4Bin(&fn.Args[1].Typ) {
				return likeWalkResult{col: base, ok: true}
			}
			if isNullLiteralExpr(fn.Args[0]) {
				return likeWalkResult{col: stringCollation{rank: 6}, ok: true, weak: true}
			}
			srcOID := types.T(fn.Args[0].Typ.Id)
			if srcOID.IsMySQLString() || srcOID == types.T_any {
				return w.resolveExpr(fn.Args[0], bindCtx)
			}
			// Compiler-inserted non-string implicit cast (e.g. DATE/BOOL/INT in CONCAT).
			return likeWalkResult{col: stringCollation{rank: 5}, ok: true, weak: true}
		}
		if isRegexpMatchTypeValueFunc(fnName, len(fn.Args)) && base.identity != types.EnumCollationLegacy {
			return likeWalkResult{col: base, ok: true}
		}
		indexes := likeFuncValueIndexes(fnName, fn)
		if len(indexes) == 0 {
			return likeWalkResult{col: base, ok: true}
		}
		var acc stringCollationAccumulator
		minWeak := false
		sawUnknown := false
		for _, idx := range indexes {
			if idx < 0 || idx >= len(fn.Args) || fn.Args[idx] == nil {
				continue
			}
			if cand := w.resolveExpr(fn.Args[idx], bindCtx); cand.ok {
				if !acc.hasAny || cand.col.rank < acc.minRank {
					minWeak = cand.weak
				} else if cand.col.rank == acc.minRank && !cand.weak {
					minWeak = false
				}
				acc.add(cand.col)
			} else if exprIsUnknownString(fn.Args[idx]) {
				sawUnknown = true
			}
		}
		if acc.hasAny {
			res := acc.result()
			return likeWalkResult{col: res, ok: true, weak: minWeak && !res.hasConflict() && res.rank > 2}
		}
		if sawUnknown {
			return likeWalkResult{}
		}
	}
	return likeWalkResult{col: base, ok: true}
}

func (w *likeCollationWalk) coerceWeakerBinaryExpr(
	expr *Expr,
	selected stringCollation,
	bindCtx *BindContext,
) (*Expr, error) {
	if expr == nil || !isCollatedTextIdentity(selected.identity) {
		return expr, nil
	}
	res := w.resolveExpr(expr, bindCtx)
	if res.ok && res.col.identity == uint32(types.CharsetBinary) && res.col.rank > selected.rank {
		return coerceSingleWeakerBinaryExpr(w.ctx, expr, res.col, selected)
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return expr, nil
	}
	fnName := strings.ToLower(fn.Func.ObjName)
	if fnName == "cast" && !fn.SyntaxExplicitCast &&
		len(fn.Args) == 2 && fn.Args[0] != nil && fn.Args[1] != nil && isCharacterPlanOID(types.T(expr.Typ.Id)) {
		if fn.Args[1].Typ.EnumEncoding != types.EnumCollationLegacy || hasExplicitUTF8MB4Bin(&fn.Args[1].Typ) {
			return expr, nil
		}
		next, err := w.coerceWeakerBinaryExpr(fn.Args[0], selected, bindCtx)
		if err != nil || next == fn.Args[0] {
			return expr, err
		}
		copiedExpr := *expr
		copiedFn := *fn
		copiedArgs := append([]*Expr(nil), fn.Args...)
		copiedArgs[0] = next
		copiedFn.Args = copiedArgs
		copiedExpr.Expr = &plan.Expr_F{F: &copiedFn}
		return &copiedExpr, nil
	}
	indexes := likeFuncValueIndexes(fnName, fn)
	if len(indexes) == 0 {
		return expr, nil
	}
	fnSelected := selected
	if res.ok {
		if res.col.hasConflict() || !isCollatedTextIdentity(res.col.identity) {
			return expr, nil
		}
		fnSelected = res.col
	}
	var copiedArgs []*Expr
	for _, idx := range indexes {
		if idx < 0 || idx >= len(fn.Args) || fn.Args[idx] == nil {
			continue
		}
		arg := fn.Args[idx]
		next, err := w.coerceWeakerBinaryExpr(arg, fnSelected, bindCtx)
		if err != nil {
			return nil, err
		}
		if next == arg {
			continue
		}
		if fnName != "concat" && fnName != "concat_ws" {
			origOID := types.T(arg.Typ.Id)
			if origOID != types.T(next.Typ.Id) &&
				(origOID == types.T_binary || origOID == types.T_varbinary || origOID == types.T_blob) {
				next, err = appendCastBeforeExpr(w.ctx, next, arg.Typ)
				if err != nil {
					return nil, err
				}
			}
		}
		if copiedArgs == nil {
			copiedArgs = append([]*Expr(nil), fn.Args...)
		}
		copiedArgs[idx] = next
	}
	if copiedArgs == nil {
		return expr, nil
	}
	copiedExpr := *expr
	copiedFn := *fn
	copiedFn.Args = copiedArgs
	copiedExpr.Expr = &plan.Expr_F{F: &copiedFn}
	if (fnName == "concat" || fnName == "concat_ws") && copiedExpr.Typ.Id == int32(types.T_blob) &&
		isCollatedTextIdentity(fnSelected.identity) {
		hasBinaryOID := false
		for _, arg := range copiedArgs {
			if arg == nil {
				continue
			}
			oid := types.T(arg.Typ.Id)
			if oid == types.T_binary || oid == types.T_varbinary || oid == types.T_blob {
				hasBinaryOID = true
				break
			}
		}
		if !hasBinaryOID {
			copiedExpr.Typ.Id = int32(types.T_varchar)
			copiedExpr.Typ.Width = types.MaxVarcharLen
		}
	}
	return &copiedExpr, nil
}

func (w *likeCollationWalk) resolveBindCtxExpr(
	relPos, colPos int32,
	src *Expr,
	srcCtx *BindContext,
	base stringCollation,
) likeWalkResult {
	key := likeNodeSlotKey{nodeID: -1, relPos: relPos, colPos: colPos, identity: base.identity, rank: base.rank}
	if cached, ok := w.slotMemo[key]; ok {
		return cached
	}
	if w.inStack[key] {
		w.hitCycle = true
		return likeWalkResult{col: base, ok: true}
	}
	if w.inStack == nil {
		w.inStack = make(map[likeNodeSlotKey]bool)
	}
	w.inStack[key] = true
	prevCycle := w.hitCycle
	w.hitCycle = false

	res := w.adopt(src, srcCtx, base)

	subtreeHitCycle := w.hitCycle
	delete(w.inStack, key)
	w.hitCycle = prevCycle || subtreeHitCycle
	if !subtreeHitCycle {
		if w.slotMemo == nil {
			w.slotMemo = make(map[likeNodeSlotKey]likeWalkResult)
		}
		w.slotMemo[key] = res
	}
	return res
}

func (w *likeCollationWalk) resolveColOrCorr(
	relPos, colPos int32,
	base stringCollation,
	bindCtx *BindContext,
) likeWalkResult {
	if nodeID, ok := resolveLikeBindingNodeID(relPos, bindCtx, w.builder); ok {
		return w.resolveNodeOutput(nodeID, relPos, colPos, base)
	}
	// Same-level projections, aggregates, GROUP BY keys, and windows may be
	// referenced before their owning operator node is appended to builder.qry.Nodes.
	for c := bindCtx; c != nil; c = c.parent {
		if colPos < 0 {
			break
		}
		if relPos == c.projectTag && int(colPos) < len(c.projects) {
			return w.resolveBindCtxExpr(relPos, colPos, c.projects[colPos], c, base)
		}
		if relPos == c.groupTag && int(colPos) < len(c.groups) {
			return w.resolveBindCtxExpr(relPos, colPos, c.groups[colPos], c, base)
		}
		if relPos == c.aggregateTag && int(colPos) < len(c.aggregates) {
			return w.resolveBindCtxExpr(relPos, colPos, c.aggregates[colPos], c, base)
		}
		if relPos == c.windowTag && int(colPos) < len(c.windows) {
			if win := c.windows[colPos].GetW(); win != nil && win.WindowFunc != nil {
				return w.resolveBindCtxExpr(relPos, colPos, win.WindowFunc, c, base)
			}
			return likeWalkResult{col: base, ok: true}
		}
	}
	return likeWalkResult{col: base, ok: true}
}
