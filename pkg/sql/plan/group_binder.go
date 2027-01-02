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

package plan

import (
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func normalizeGroupByName(name *tree.UnresolvedName) {
	for i := 0; i < name.NumParts; i++ {
		if name.CStrParts[i] != nil {
			name.CStrParts[i] = tree.NewCStr(name.CStrParts[i].Compare(), 0)
		}
	}
}

// canonicalGroupByAstKey folds identifiers and function names through their
// comparison form. Resolved columns are represented by relation tag and column
// position, so col, tbl.col, and db.tbl.col match only when they resolve to the
// same source column. String literals and all other case-sensitive values retain
// their original spelling.
func canonicalGroupByAstKey(ctx *BindContext, astExpr tree.Expr) string {
	normalized := cloneTreeExpr(astExpr)
	var resolvedColumns strings.Builder
	functionNames := make(map[*tree.UnresolvedName]struct{})
	normalize := func(expr tree.Expr, allowOuter bool) bool {
		switch node := expr.(type) {
		case *tree.UnresolvedName:
			normalizeGroupByName(node)
			if _, isFunctionName := functionNames[node]; isFunctionName {
				return true
			}
			if binding, colPos, ok := resolveGroupingSource(ctx, node, allowOuter); ok {
				node.NumParts = 1
				node.CStrParts = tree.CStrParts{}
				node.CStrParts[0] = tree.NewCStr("__mo_resolved_group_by_column", 0)
				resolvedColumns.WriteByte('#')
				resolvedColumns.WriteString(strconv.FormatInt(int64(binding.tag), 10))
				resolvedColumns.WriteByte(':')
				resolvedColumns.WriteString(strconv.FormatInt(int64(colPos), 10))
				resolvedColumns.WriteByte(';')
			}
		case *tree.FuncExpr:
			if node.FuncName != nil {
				node.FuncName = tree.NewCStr(node.FuncName.Compare(), 0)
			}
			if name, ok := node.Func.FunctionReference.(*tree.UnresolvedName); ok {
				normalizeGroupByName(name)
				functionNames[name] = struct{}{}
			}
		}
		return true
	}
	allowOuter := ctx != nil && ctx.isCorrelated
	walkASTExpressions(normalized, func(expr tree.Expr) bool {
		if sub, ok := expr.(*tree.Subquery); ok && allowOuter {
			// Preserve local name matching, but a nested query owns its own
			// captures. Its local column may shadow an enclosing query's key.
			walkASTExpressions(sub.Select, func(inner tree.Expr) bool {
				return normalize(inner, false)
			})
			return false
		}
		return normalize(expr, allowOuter)
	})
	return semanticAstKey(normalized) + "\x00resolved-columns" + resolvedColumns.String()
}

// Correlated grouping keys are registered after binding has identified a
// parent reference. Ambiguous names and visible aliases stop the search.
func resolveGroupingColumn(ctx *BindContext, ref *tree.UnresolvedName) (*Binding, int32, bool) {
	return resolveGroupingSource(ctx, ref, ctx != nil && ctx.isCorrelated)
}

func resolveGroupingSource(ctx *BindContext, ref *tree.UnresolvedName, allowOuter bool) (*Binding, int32, bool) {
	if ctx != nil && ref.NumParts == 1 && !ref.Star && ctx.isRoutineVariable(ref.ColName()) {
		return nil, 0, false
	}
	for scope := ctx; scope != nil; scope = scope.parentQuery() {
		// A FULL JOIN USING name represents COALESCE of both inputs.
		if ref.NumParts == 1 && len(scope.outerUsingCols[ref.ColName()]) >= 2 {
			return nil, 0, false
		}
		binding, pos, ok := resolveColumnIdentity(scope, ref)
		if ok || !allowOuter || ref.Star || ref.NumParts == 0 {
			return binding, pos, ok
		}
		if ref.TblName() == "" {
			col := ref.ColName()
			if _, exists := scope.bindingByCol[col]; exists {
				break
			}
			if alias := scope.aliasMap[col]; alias != nil {
				// SELECT registers aliases up front. As in baseBindColRef, only
				// completed projects are visible in the current projection.
				_, projecting := scope.binder.(*ProjectionBinder)
				if !projecting || int(alias.idx) < len(scope.projects) {
					break
				}
			}
		} else if table, ambiguous := scope.builder.resolveTableBinding(scope, ref.DbName(), ref.TblName()); table != nil || ambiguous {
			break
		}
	}
	return nil, 0, false
}

func lookupGroupByAst(ctx *BindContext, astExpr tree.Expr, astKey string) (int32, bool) {
	if pos, ok := ctx.groupByAst[astKey]; ok {
		return pos, true
	}
	if len(ctx.groupByCanonicalAst) == 0 {
		return 0, false
	}
	pos, ok := ctx.groupByCanonicalAst[canonicalGroupByAstKey(ctx, astExpr)]
	return pos, ok
}

// elideStableLiteralGroupBy removes direct, plan-stable literals when another
// grouping expression remains. Such a literal cannot split an input equivalence
// class, and leaving it registered as a group result forces every aggregate
// stage to materialize the same value once per group. Removing its registry
// entries makes HAVING/projection bind the original literal directly instead.
//
// Keep all-literal grouping intact: on empty input GROUP BY constants returns no
// rows, while a scalar aggregate returns one row. Literal.Src is also retained
// because prepared/runtime specialization can restore a dynamic expression.
func elideStableLiteralGroupBy(ctx *BindContext) {
	if ctx == nil || len(ctx.groups) < 2 ||
		(len(ctx.groupingFlag) != 0 && len(ctx.groupingFlag) != len(ctx.groups)) {
		return
	}

	stableLiteralCount := 0
	for _, expr := range ctx.groups {
		if expr == nil {
			return
		}
		literal := expr.GetLit()
		if literal != nil && literal.Src == nil {
			stableLiteralCount++
		}
	}
	if stableLiteralCount == 0 || stableLiteralCount == len(ctx.groups) ||
		!validGroupByPositions(ctx.groupByAst, len(ctx.groups)) ||
		!validGroupByPositions(ctx.groupByCanonicalAst, len(ctx.groups)) ||
		!validGroupByPositions(ctx.groupByParamAst, len(ctx.groups)) {
		return
	}

	oldToNew := make([]int32, len(ctx.groups))
	groups := make([]*plan.Expr, 0, len(ctx.groups)-stableLiteralCount)
	for i, expr := range ctx.groups {
		literal := expr.GetLit()
		if literal != nil && literal.Src == nil {
			oldToNew[i] = -1
			continue
		}
		oldToNew[i] = int32(len(groups))
		groups = append(groups, expr)
	}

	ctx.groups = groups
	if len(ctx.groupingFlag) > 0 {
		flags := make([]bool, 0, len(groups))
		for i, flag := range ctx.groupingFlag {
			if oldToNew[i] >= 0 {
				flags = append(flags, flag)
			}
		}
		ctx.groupingFlag = flags
	}
	remapElidedGroupByPositions(ctx.groupByAst, oldToNew)
	remapElidedGroupByPositions(ctx.groupByCanonicalAst, oldToNew)
	remapElidedGroupByPositions(ctx.groupByParamAst, oldToNew)
	if ctx.mysqlSpecialGroupStorageSlots != nil {
		// A visible ENUM/SET display key and its hidden storage slot always
		// elide or survive together (neither is a stable literal), but their
		// positions can both shift when an earlier literal is elided.
		remapped := make(map[int32]int32, len(ctx.mysqlSpecialGroupStorageSlots))
		for displayPos, storagePos := range ctx.mysqlSpecialGroupStorageSlots {
			if oldToNew[displayPos] >= 0 && oldToNew[storagePos] >= 0 {
				remapped[oldToNew[displayPos]] = oldToNew[storagePos]
			}
		}
		ctx.mysqlSpecialGroupStorageSlots = remapped
	}
}

// preserveElidedGroupByForSample remembers only logical GROUP BY identities
// removed from the physical key. The ordinary bind registries must stay
// reduced so projection, HAVING, and ORDER BY bind stable literals directly;
// SAMPLE has the stricter rule that it cannot consume any logical group key.
func preserveElidedGroupByForSample(ctx *BindContext, logicalGroupByAst map[string]int32) {
	if ctx == nil {
		return
	}
	for key := range logicalGroupByAst {
		if _, retained := ctx.groupByAst[key]; retained {
			continue
		}
		if ctx.sampleGroupByAst == nil {
			ctx.sampleGroupByAst = make(map[string]struct{})
		}
		ctx.sampleGroupByAst[key] = struct{}{}
	}
}

func validGroupByPositions(positions map[string]int32, groupCount int) bool {
	for _, position := range positions {
		if position < 0 || int(position) >= groupCount {
			return false
		}
	}
	return true
}

func remapElidedGroupByPositions(positions map[string]int32, oldToNew []int32) {
	for key, old := range positions {
		if old < 0 || int(old) >= len(oldToNew) || oldToNew[old] < 0 {
			delete(positions, key)
			continue
		}
		positions[key] = oldToNew[old]
	}
}

func NewGroupBinder(
	builder *QueryBuilder,
	ctx *BindContext,
	selectList tree.SelectExprs,
	allowScalarSubquery bool,
) *GroupBinder {
	b := &GroupBinder{allowScalarSubquery: allowScalarSubquery}
	b.sysCtx = builder.GetContext()
	b.builder = builder
	b.ctx = ctx
	b.impl = b
	b.selectList = selectList
	b.projectionExprPos = -1

	return b
}

// appendMySQLSpecialGroupStorageSlot appends a hidden storage-identity group
// slot beside a visible ENUM/SET display group key. MySQL groups an ENUM/SET
// column by its stored ordinal/bitmap, so the composite key reproduces MySQL
// group identity: the zero sentinel and a valid member that display
// identically (an empty label) stay separate groups, every other declaration
// keeps the same groups because display and storage are then bijective. The
// hidden slot is the only binding-time carrier of stored truth across the
// grouping boundary, so grouped IF/CASE/logical-operator/HAVING truth never
// re-parses display text.
func (bc *BindContext) appendMySQLSpecialGroupStorageSlot(expr *plan.Expr) {
	if bc == nil || !bc.mysqlConditionalBooleanContracts {
		// Native mode keeps base's grouping identity exactly: no hidden
		// storage sibling, no composite key, base's merged display partition.
		return
	}
	if !isEnumOrSetDisplayValueExpr(expr) {
		return
	}
	raw, ok := storedMySQLSpecialTypeExpr(expr)
	if !ok || raw == nil {
		return
	}
	if raw.GetCorr() != nil && isSetDisplayValueExpr(expr) {
		// Both keys capture the same SET input. Keep its declared type until
		// mysqlSpecialGroupStorageSlotFor reads the plain bitmap.
		raw.Typ.Enumvalues = expr.GetF().Args[1].Typ.Enumvalues
	}
	displayPos := int32(len(bc.groups)) - 1
	if displayPos < 0 {
		return
	}
	if bc.mysqlSpecialGroupStorageSlots == nil {
		bc.mysqlSpecialGroupStorageSlots = make(map[int32]int32)
	}
	bc.mysqlSpecialGroupStorageSlots[displayPos] = int32(len(bc.groups))
	bc.groups = append(bc.groups, raw)
}

// groupByOrdinalNumVal recognizes only a bare or unary-plus integer literal.
// Parentheses around that literal are transparent; arithmetic, unary minus,
// decimal and NULL expressions remain ordinary constant GROUP BY keys.
func groupByOrdinalNumVal(astExpr tree.Expr) (*tree.NumVal, bool) {
	var numVal *tree.NumVal
	switch expr := unwrapParenExpr(astExpr).(type) {
	case *tree.NumVal:
		numVal = expr
	case *tree.UnaryExpr:
		if expr.Op != tree.UNARY_PLUS {
			return nil, false
		}
		var ok bool
		numVal, ok = unwrapParenExpr(expr.Expr).(*tree.NumVal)
		if !ok {
			return nil, false
		}
	default:
		return nil, false
	}
	if numVal.Kind() != tree.Int {
		return nil, false
	}
	return numVal, true
}

func (b *GroupBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	var numericTarget *plan.Type
	reusesProjection := false
	if isRoot && b.projectionExprPos >= 0 {
		pos := b.projectionExprPos
		astExpr = b.selectList[pos].Expr
		reusesProjection = true
		if int(pos) < len(b.ctx.numericProjectionTypes) {
			target := b.ctx.numericProjectionTypes[pos]
			if isNumericAssignmentTarget(target) {
				numericTarget = &target
			}
		}
	}
	// An alias has already selected and substituted its projection expression.
	// Do not interpret a numeric literal inside that expression as an ordinal a
	// second time.
	if isRoot && !reusesProjection {
		// A bare or unary-plus integer literal is a positional reference into
		// the select list (MySQL ordinal). Every other literal or constant
		// expression remains a legal constant GROUP BY key and falls through
		// to the regular expression binding below, exactly like its
		// parenthesized form and like a selected alias.
		if numVal, ok := groupByOrdinalNumVal(astExpr); ok {
			reusesProjection = true
			colPos, _ := numVal.Int64()
			if numVal.Negative() {
				colPos = -colPos
			}
			// Grouping-set branches append generated ORDER BY expressions after
			// the authored select list. Those hidden slots are not GROUP BY ordinals.
			visibleArity := len(b.selectList) - b.ctx.groupingSetOrderHiddenCount
			if colPos < 1 || int(colPos) > visibleArity {
				return nil, moerr.NewSyntaxErrorf(b.GetContext(), "GROUP BY position %v is not in select list", colPos)
			}

			astExpr = b.selectList[colPos-1].Expr
			if int(colPos) <= len(b.ctx.numericProjectionTypes) {
				target := b.ctx.numericProjectionTypes[colPos-1]
				if isNumericAssignmentTarget(target) {
					numericTarget = &target
				}
			}
		}
	}

	var expr *plan.Expr
	var err error
	if numericTarget != nil {
		expr, err = b.bindNumericExprWithContext(astExpr, depth, numericTarget)
	} else {
		expr, err = b.baseBindExpr(astExpr, depth, isRoot)
	}
	if err != nil {
		return nil, err
	}
	if isRoot {
		if err = rejectStandaloneIntervalExpr(b.GetContext(), expr, "GROUP BY"); err != nil {
			return nil, err
		}
	}

	if isRoot && !b.ctx.isGroupingSet {
		astStr := semanticAstKey(astExpr)
		// Independently written prepared expressions have different parameter
		// identities even when their formatted SQL is identical. Ordinal and alias
		// GROUP BY references are guaranteed to reuse the SELECT expression itself.
		hasParam := containsDynamicParam(expr)
		registerAst := reusesProjection || !hasParam
		if registerAst {
			if _, ok := b.ctx.groupByAst[astStr]; ok {
				return nil, nil
			}
			canonicalKey := canonicalGroupByAstKey(b.ctx, astExpr)
			_, registered := b.ctx.groupByCanonicalAst[canonicalKey]
			// A direct ENUM/SET name binds to a display call. Reuse both the
			// display key and its storage sibling without folding explicit casts.
			if name, direct := astExpr.(*tree.UnresolvedName); direct {
				outer := expr.GetCorr() != nil || displayWrappedCorrColRef(expr) != nil
				if registered {
					_, wrapped := binderInjectedMySQLSpecialTypeDisplayRef(expr)
					if expr.GetCol() != nil || wrapped || outer {
						return nil, nil
					}
				}
				if outer {
					if b.ctx.correlatedGroupByName == nil {
						b.ctx.correlatedGroupByName = make(map[string]*tree.UnresolvedName)
					}
					col := name.ColName()
					if _, exists := b.ctx.correlatedGroupByName[col]; exists {
						name = nil
					}
					b.ctx.correlatedGroupByName[col] = name
				}
			}
			pos := int32(len(b.ctx.groups))
			b.ctx.groupByAst[astStr] = pos
			if !registered {
				b.ctx.groupByCanonicalAst[canonicalKey] = pos
			}
		}
		if hasParam {
			key := parameterizedGroupByKey(astStr, expr)
			if _, ok := b.ctx.groupByParamAst[key]; ok {
				return nil, nil
			}
			b.ctx.groupByParamAst[key] = int32(len(b.ctx.groups))
		}
		if !registerAst {
			b.ctx.groups = append(b.ctx.groups, expr)
			b.ctx.appendMySQLSpecialGroupStorageSlot(expr)
			return nil, nil
		}
		b.ctx.groups = append(b.ctx.groups, expr)
		b.ctx.appendMySQLSpecialGroupStorageSlot(expr)
	}

	if isRoot && b.ctx.isGroupingSet {
		astStr := semanticAstKey(astExpr)
		pos, ok := lookupGroupByAst(b.ctx, astExpr, astStr)
		if containsDynamicParam(expr) {
			pos, ok = b.ctx.groupByParamAst[parameterizedGroupByKey(astStr, expr)]
		}
		if !ok || int(pos) >= len(b.ctx.groupingFlag) {
			return nil, moerr.NewInternalErrorf(b.GetContext(), "grouping expression position not found: %s", astStr)
		}
		b.ctx.groupingFlag[pos] = true
		// D6 joint activation: the hidden storage sibling beside this visible
		// arm key carries the SAME active flag. Rollup/grouping-set execution
		// replaces every flag-false slot with the rollup NULL const on every
		// arm, so a sibling left false would NULL the storage value even for
		// this arm's active groups and every boolean consumer above the GROUP
		// BY would read the synthetic arm's truth instead (probe 3).
		if storagePos, hasSibling := b.ctx.mysqlSpecialGroupStorageSlots[pos]; hasSibling &&
			int(storagePos) < len(b.ctx.groupingFlag) {
			b.ctx.groupingFlag[storagePos] = true
		}
	}

	return expr, err
}

func parameterizedGroupByKey(ast string, expr *plan.Expr) string {
	positions := make([]int32, 0, 2)
	collectGroupByParamPositions(expr, &positions)
	var key strings.Builder
	key.WriteString(ast)
	for _, pos := range positions {
		key.WriteByte('#')
		key.WriteString(strconv.FormatInt(int64(pos), 10))
	}
	return key.String()
}

func collectGroupByParamPositions(expr *plan.Expr, positions *[]int32) {
	if expr == nil {
		return
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_P:
		*positions = append(*positions, item.P.Pos)
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			collectGroupByParamPositions(arg, positions)
		}
	}
}

// Match only direct projected columns. Different tables can expose the
// same name, even when just one of the SELECT items is qualified.
func (b *GroupBinder) projectedSourcePosition(name *tree.UnresolvedName) (int32, error) {
	pos := int32(-1)
	var source *Binding
	for i, field := range b.selectList {
		if i >= len(b.selectList)-b.ctx.groupingSetOrderHiddenCount {
			break
		}
		ref, direct := unwrapParenExpr(field.Expr).(*tree.UnresolvedName)
		if !direct || ref.Star || ref.ColName() != name.ColName() {
			continue
		}
		binding, _, ok := resolveGroupingSource(b.ctx, ref, true)
		if !ok {
			continue
		}
		if source != nil && source != binding {
			return -1, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference to '%s'", name.ColNameOrigin())
		}
		source, pos = binding, int32(i)
	}
	return pos, nil
}

func (b *GroupBinder) BindProjectionExpr(pos int32) (*plan.Expr, error) {
	b.projectionExprPos = pos
	defer func() { b.projectionExprPos = -1 }()
	return b.BindExpr(b.selectList[pos].Expr, 0, true)
}

func (b *GroupBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	expr, err := b.baseBindColRef(astExpr, depth, isRoot)
	if err != nil {
		return nil, err
	}

	return expr, nil
}

func (b *GroupBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInput(b.GetContext(), "GROUP BY clause cannot contain aggregate functions")
}

func (b *GroupBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInput(b.GetContext(), "GROUP BY clause cannot contain window functions")
}

func (b *GroupBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	if !b.allowScalarSubquery || astExpr.Exists {
		return nil, moerr.NewNYI(b.GetContext(), "subquery in GROUP BY clause")
	}
	expr, err := b.baseBindSubquery(astExpr, isRoot)
	if err != nil {
		return nil, err
	}
	subquery := expr.GetSub()
	if subquery == nil {
		return nil, moerr.NewInternalError(b.GetContext(), "GROUP BY scalar subquery has no expression")
	}
	if subquery.RowSize != 1 {
		return nil, moerr.NewInvalidInput(b.GetContext(), "subquery returns more than 1 column")
	}
	if subquery.NodeId < 0 || int(subquery.NodeId) >= len(b.builder.ctxByNode) ||
		b.builder.ctxByNode[subquery.NodeId] == nil {
		return nil, moerr.NewInternalError(b.GetContext(), "GROUP BY scalar subquery has no bind context")
	}
	return expr, nil
}

func (b *GroupBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
