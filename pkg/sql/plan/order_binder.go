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
	"reflect"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A materialized ORDER BY reads projected slots. Only ordinary SELECT can
// add hidden inputs. DISTINCT and grouping-set outputs are already fixed.
type distinctOrderBinder struct {
	baseBinder
	projectColBySource         map[[2]int32][]SelectField
	projectMergedUsingBySource map[string][]SelectField
	sourceProjects             []*plan.Expr
	hiddenInputs               *ProjectionBinder
	aliasFirst                 bool
	groupingOrder              bool
}

var errDistinctOrderNotProjected = moerr.NewInternalErrorNoCtx("DISTINCT ORDER BY expression is not available from the projection")

var _ Binder = (*distinctOrderBinder)(nil)

func newMaterializedOrderBinder(projectionBinder *ProjectionBinder, aliasFirst bool) *distinctOrderBinder {
	b := &distinctOrderBinder{aliasFirst: aliasFirst}
	b.sysCtx = projectionBinder.sysCtx
	b.builder = projectionBinder.builder
	b.ctx = projectionBinder.ctx
	b.impl = b
	if b.ctx.normalizeGroupingSetDistinct || aliasFirst {
		// A generated grouping-set branch retains its source bindings.
		// Only directly selected columns, including syntactic merged USING
		// columns recorded during unfolding, participate in source lookup.
		b.sourceProjects = b.ctx.projects
		// The generated branch normalizes each visible slot through a separate
		// reference to the materialized projection. Compare the expressions that
		// produced those slots, while they still carry the group-output identity.
		if nodeID, ok := b.builder.tag2NodeID[b.ctx.projectTag]; b.ctx.normalizeGroupingSetDistinct && ok {
			node := b.builder.qry.Nodes[nodeID]
			if node.NodeType == plan.Node_PROJECT && len(node.Children) == 1 {
				input := b.builder.qry.Nodes[node.Children[0]]
				if input.NodeType == plan.Node_PROJECT && len(input.ProjectList) >= len(b.ctx.projects) {
					b.sourceProjects = input.ProjectList
				}
			}
		}
		b.projectColBySource = make(map[[2]int32][]SelectField, len(b.ctx.projectColByAst))
		b.projectMergedUsingBySource = make(map[string][]SelectField)
		for _, field := range b.ctx.projectByAst {
			pos, direct := b.ctx.projectColByAst[windowExprAstKey(field.ast)]
			if !direct || pos != field.pos {
				continue
			}
			if key, ok := b.mergedUsingColumnIdentity(field.ast); ok {
				b.projectMergedUsingBySource[key] = append(b.projectMergedUsingBySource[key], field)
				continue
			}
			if key, ok := b.sourceColumnIdentity(field.ast); ok {
				b.projectColBySource[key] = append(b.projectColBySource[key], field)
			}
		}
	}
	return b
}

// Resolve a source column with the same qualified-table and enclosing-scope
// rules as baseBinder.resolveColRef.
func (b *distinctOrderBinder) sourceColumnIdentity(expr tree.Expr) ([2]int32, bool) {
	name, ok := unwrapParenExpr(expr).(*tree.UnresolvedName)
	if !ok || name.Star || name.NumParts < 1 || name.NumParts > 3 {
		return [2]int32{}, false
	}
	col := name.ColName()
	for ctx := b.ctx; ctx != nil; ctx = ctx.parent {
		if ctx != b.ctx && ctx.binder == nil {
			continue
		}
		var binding *Binding
		if name.NumParts == 1 {
			var found bool
			binding, found = ctx.bindingByCol[col]
			if !found {
				continue
			}
			if binding == nil || len(ctx.outerUsingCols[col]) >= 2 {
				return [2]int32{}, false
			}
		} else {
			binding = b.resolveTableBinding(ctx, name.DbName(), name.TblName())
			if binding == nil {
				continue
			}
		}
		colPos := binding.FindColumn(col)
		if colPos == AmbiguousName {
			return [2]int32{}, false
		}
		if colPos != NotFound {
			return [2]int32{binding.tag, colPos}, true
		}
	}
	return [2]int32{}, false
}

// Qualification and star expansion represent a merged FULL OUTER JOIN USING
// column as COALESCE over the ordered contributing tables. Recognize only that
// shape, validating every arm against the actual USING column's bindings.
func (b *distinctOrderBinder) mergedUsingColumnIdentity(expr tree.Expr) (string, bool) {
	fn, ok := unwrapParenExpr(expr).(*tree.FuncExpr)
	if !ok || len(fn.Exprs) < 2 || fn.Type != tree.FUNC_TYPE_DEFAULT ||
		fn.WindowSpec != nil || len(fn.OrderBy) != 0 {
		return "", false
	}
	name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok || name.NumParts != 1 || !strings.EqualFold(name.ColName(), "coalesce") {
		return "", false
	}
	first, ok := unwrapParenExpr(fn.Exprs[0]).(*tree.UnresolvedName)
	if !ok {
		return "", false
	}
	col := first.ColName()
	arms := b.ctx.outerUsingCols[col]
	if len(arms) != len(fn.Exprs) || b.ctx.bindingByCol[col] == nil {
		return "", false
	}

	// Two decimal int32 values and two delimiters fit in 24 bytes per arm.
	key := make([]byte, 0, len(arms)*24)
	for i, table := range arms {
		binding := b.ctx.resolveTableBinding("", table)
		if binding == nil {
			return "", false
		}
		colPos := binding.FindColumn(col)
		arm, ok := b.sourceColumnIdentity(fn.Exprs[i])
		if !ok || arm != [2]int32{binding.tag, colPos} {
			return "", false
		}
		// Delimit each pair and preserve its order, including nested USING arms.
		key = strconv.AppendInt(key, int64(arm[0]), 10)
		key = append(key, ':')
		key = strconv.AppendInt(key, int64(arm[1]), 10)
		key = append(key, ';')
	}
	return string(key), true
}

func (b *distinctOrderBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if fn, ok := astExpr.(*tree.FuncExpr); ok && b.groupingOrder &&
		fn.WindowSpec == nil && strings.EqualFold(windowFuncAstName(fn), "grouping") {
		pos, err := b.directGroupingOrderOperandPosition(fn)
		if err != nil {
			return nil, err
		}
		appendJSONMergeWarningsInExpr(b.GetContext(), fn)
		return b.projectColRef(pos)
	}
	if _, ok := astExpr.(*tree.FullTextMatchExpr); ok {
		return nil, errDistinctOrderNotProjected
	}
	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *distinctOrderBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	if depth > 0 && b.hiddenInputs != nil {
		// Resolve names and grouping in the original scope. Only references
		// to this block cross the projection; leave deeper ancestors alone.
		expr, err := b.hiddenInputs.BindColRef(astExpr, depth, isRoot)
		if err != nil {
			return nil, err
		}
		err = visitExecutablePlanExprTree(expr, func(e *Expr) error {
			ref := e.GetCorr()
			if ref == nil || ref.Depth != depth || ref.RelPos == b.ctx.projectTag {
				return nil
			}
			pos, err := appendOrderByProjectExpr(b.ctx, GetColExpr(e.Typ, ref.RelPos, ref.ColPos))
			if err != nil {
				return err
			}
			ref.RelPos, ref.ColPos = b.ctx.projectTag, pos
			return nil
		})
		return expr, err
	}
	pos, err := b.projectColPosition(astExpr, isRoot)
	if err == errDistinctOrderNotProjected && b.hiddenInputs != nil {
		return b.bindHiddenInput(astExpr, depth, isRoot)
	}
	if err != nil {
		return nil, err
	}
	return b.projectColRef(pos)
}

// Bind only the missing ORDER BY operand. Expanding the whole sort expression
// here would give a sibling subquery alias a second, independent binding.
func (b *distinctOrderBinder) bindHiddenInput(ast tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	qualified, err := b.ctx.qualifyColumnNames(ast, AliasBeforeColumn)
	if err != nil {
		return nil, err
	}
	input, err := b.hiddenInputs.BindExpr(qualified, depth, isRoot)
	if err != nil {
		return nil, err
	}
	pos, err := appendOrderByProjectExpr(b.ctx, input)
	if err != nil {
		return nil, err
	}
	return b.projectColRef(pos)
}

func (b *distinctOrderBinder) projectColPosition(astExpr *tree.UnresolvedName, isRoot bool) (int32, error) {
	if astExpr.NumParts == 1 {
		name := astExpr.ColName()
		if isRoot || b.aliasFirst {
			if b.ctx.aliasFrequency[name] > 1 {
				return 0, moerr.NewInvalidInputf(b.GetContext(), "Column '%s' in order clause is ambiguous", name)
			}
			if selectItem, ok := b.ctx.aliasMap[name]; ok {
				return selectItem.idx, nil
			}
		} else if _, found := b.ctx.bindingByCol[name]; !found {
			if b.ctx.aliasFrequency[name] > 1 {
				return 0, moerr.NewInvalidInputf(b.GetContext(), "Column '%s' in order clause is ambiguous", name)
			}
			if selectItem, ok := b.ctx.aliasMap[name]; ok {
				return selectItem.idx, nil
			}
		}
	}

	qualified, err := b.ctx.qualifyColumnNames(astExpr, NoAlias)
	if err != nil {
		return 0, err
	}
	// Exact AST identity takes precedence over source equivalence: two
	// grouping-set slots can represent the same input but be nulled independently.
	if pos, ok := b.ctx.projectColByAst[windowExprAstKey(qualified)]; ok {
		return pos, nil
	}
	if b.projectColBySource != nil {
		if key, ok := b.mergedUsingColumnIdentity(qualified); ok {
			return b.sourceProjectPosition(qualified, b.projectMergedUsingBySource[key])
		}
		if key, ok := b.sourceColumnIdentity(qualified); ok {
			return b.sourceProjectPosition(qualified, b.projectColBySource[key])
		}
	}
	if b.projectColBySource != nil {
		// Retain comparison-name matching for directly selected ASTs that
		// cannot be resolved to a source identity.
		for _, field := range b.ctx.projectByAst {
			if pos, direct := b.ctx.projectColByAst[windowExprAstKey(field.ast)]; direct &&
				pos == field.pos && orderExprEqual(qualified, field.ast) {
				return pos, nil
			}
		}
	}
	return 0, errDistinctOrderNotProjected
}

// Source spelling equivalence alone cannot identify an independently nulled
// grouping-set output. Prefer the resolved group slot, then the matching AST
// spelling, and accept an otherwise ambiguous source only for equal projections.
func (b *distinctOrderBinder) sourceProjectPosition(qualified tree.Expr, fields []SelectField) (int32, error) {
	if len(fields) == 0 {
		return 0, errDistinctOrderNotProjected
	}
	astKey := windowExprAstKey(qualified)
	groupPos, grouped := b.ctx.groupByAst[astKey]
	if !grouped {
		// Include unselected grouping expressions when resolving equivalent
		// spellings, since their group slots can be nulled independently.
		for pos, groupAst := range b.ctx.groupAstByPos {
			if !orderExprEqual(qualified, groupAst) {
				continue
			}
			if grouped && groupPos != pos {
				return 0, errDistinctOrderNotProjected
			}
			groupPos, grouped = pos, true
		}
	}
	if grouped {
		groupExpr, err := b.groupedColumnRef(groupPos, 0)
		if err != nil {
			return 0, err
		}
		for _, field := range fields {
			if reflect.DeepEqual(b.sourceProjects[field.pos], groupExpr) {
				return field.pos, nil
			}
		}
		return 0, errDistinctOrderNotProjected
	}
	if len(fields) == 1 {
		return fields[0].pos, nil
	}

	// Identifier case can differ while the qualification still identifies
	// one particular group expression.
	var matching []SelectField
	for _, field := range fields {
		if orderExprEqual(qualified, field.ast) {
			matching = append(matching, field)
		}
	}
	if len(matching) > 0 {
		fields = matching
	}

	first := fields[0].pos
	for _, field := range fields[1:] {
		if !reflect.DeepEqual(b.sourceProjects[first], b.sourceProjects[field.pos]) {
			return 0, errDistinctOrderNotProjected
		}
	}
	return first, nil
}

func (b *distinctOrderBinder) projectColRef(pos int32) (*plan.Expr, error) {
	if b.bindRawMySQLSpecialType {
		raw, ok, err := retainMemberProject(b.ctx, pos)
		if err != nil {
			return nil, err
		}
		if ok {
			return makeProjectColRef(b.ctx, raw), nil
		}
	}
	return makeProjectColRef(b.ctx, pos), nil
}

// directGroupingOrderOperandPosition resolves an already selected call without
// visiting its arguments as independent DISTINCT operands. The full AST
// identifies the aggregate options or GROUPING argument provenance, so a
// GROUPING() call can never match a constant projection such as 0 or 1.
func (b *distinctOrderBinder) directGroupingOrderOperandPosition(astExpr *tree.FuncExpr) (int32, error) {
	expandAlias := NoAlias
	if b.aliasFirst && !strings.EqualFold(windowFuncAstName(astExpr), "grouping") {
		var ambiguousErr error
		walkGroupingSetOrderByExpr(astExpr, func(node tree.Expr) bool {
			if _, ok := node.(*tree.Subquery); ok {
				return false
			}
			name, ok := node.(*tree.UnresolvedName)
			if !ok || name.Star || name.NumParts != 1 {
				return true
			}
			col := name.ColName()
			if b.ctx.aliasFrequency[col] > 1 {
				ambiguousErr = moerr.NewInvalidInputf(b.GetContext(), "Column '%s' in order clause is ambiguous", col)
				return false
			}
			return true
		})
		if ambiguousErr != nil {
			return 0, ambiguousErr
		}
		expandAlias = AliasBeforeColumn
	}
	qualified, err := b.ctx.qualifyColumnNames(cloneTreeExpr(astExpr), expandAlias)
	if err != nil {
		return 0, err
	}
	for _, field := range b.ctx.projectByAst {
		if orderExprEqual(qualified, field.ast) {
			return field.pos, nil
		}
	}
	return 0, errDistinctOrderNotProjected
}

func (b *distinctOrderBinder) BindAggFunc(name string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	if b.hiddenInputs != nil && len(b.ctx.groups) != 0 && b.ctx.timeTag == 0 {
		return b.bindHiddenInput(astExpr, depth, isRoot)
	}
	if (b.ctx.normalizeGroupingSetDistinct && (name == NameGroupConcat || b.groupingOrder)) ||
		(b.groupingOrder && name != NameGroupConcat) {
		pos, err := b.directGroupingOrderOperandPosition(astExpr)
		if err != nil {
			return nil, err
		}
		appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
		return b.projectColRef(pos)
	}
	return nil, errDistinctOrderNotProjected
}

func (b *distinctOrderBinder) BindWinFunc(_ string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	if b.hiddenInputs != nil {
		return b.bindHiddenInput(astExpr, depth, isRoot)
	}
	return nil, errDistinctOrderNotProjected
}

func (b *distinctOrderBinder) BindSubquery(ast *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	if b.hiddenInputs == nil {
		return nil, errDistinctOrderNotProjected
	}
	// The sort subquery runs on the projected row, so bind references
	// back to this block through the same slots used by the sort key.
	parent := b.ctx.binder
	b.ctx.binder = b
	defer func() { b.ctx.binder = parent }()
	return b.baseBindSubquery(ast, isRoot)
}

func (b *distinctOrderBinder) BindTimeWindowFunc(string, *tree.FuncExpr, int32, bool) (*plan.Expr, error) {
	return nil, errDistinctOrderNotProjected
}

func makeProjectColRef(ctx *BindContext, pos int32) *plan.Expr {
	return GetColExpr(ctx.projects[pos].Typ, ctx.projectTag, pos)
}

// Only aggregate calls in the current query block participate in sort reuse.
// Alias expansion preserves the original call pointer, even inside a wrapper.
func walkOrderGroupConcats(expr tree.Expr, visit func(*tree.FuncExpr)) {
	walkGroupingSetOrderByExpr(expr, func(node tree.Expr) bool {
		if _, subquery := node.(*tree.Subquery); subquery {
			return false
		}
		if fn, ok := groupConcatCall(node); ok {
			visit(fn)
			return false
		}
		return true
	})
}

// A sort key containing even one alias-bound call must retain that call's
// identity. A structurally identical sibling can have different values.
func orderGroupConcatUsage(expr tree.Expr, selected map[*tree.FuncExpr]int32) (uses, bound bool) {
	walkOrderGroupConcats(expr, func(fn *tree.FuncExpr) {
		uses = true
		if _, ok := selected[fn]; ok {
			bound = true
		}
	})
	return
}

// Only selected aggregate slots are eligible. HAVING and previously bound
// sort keys can also have GROUP_CONCAT calls in the same bind context.
func (b *OrderBinder) selectedGroupConcats() (map[*tree.FuncExpr]int32, error) {
	selected := make(map[int32]bool)
	for _, proj := range b.ctx.projects[:b.visibleProjects] {
		if err := visitPlanExprTree(proj, func(expr *plan.Expr) error {
			if col := expr.GetCol(); col != nil && col.RelPos == b.ctx.aggregateTag {
				selected[col.ColPos] = true
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	slots := make(map[*tree.FuncExpr]int32)
	for fn, pos := range b.ctx.groupConcatByExpr {
		if selected[pos] {
			slots[fn] = pos
		}
	}
	return slots, nil
}

// Grouping-set DISTINCT normalizes the visible projects after materialization.
// Use their original AST nodes to identify direct GROUP_CONCAT outputs, excluding
// calls nested inside other SELECT expressions or present only in HAVING.
func (bc *BindContext) directGroupConcatOrderSlots(visibleProjects int) map[*tree.FuncExpr]int32 {
	slots := make(map[*tree.FuncExpr]int32)
	for _, field := range bc.projectByAst {
		if field.pos < 0 || int(field.pos) >= visibleProjects {
			continue
		}
		if fn, ok := groupConcatCall(unwrapParenExpr(field.ast)); ok {
			if pos, exists := bc.groupConcatByExpr[fn]; exists {
				slots[fn] = pos
			}
		}
	}
	return slots
}

func NewOrderBinder(projectionBinder *ProjectionBinder, selectList tree.SelectExprs) *OrderBinder {
	return &OrderBinder{
		ProjectionBinder: projectionBinder,
		selectList:       selectList,
		visibleProjects:  len(projectionBinder.ctx.projects),
	}
}

// An alias naming a subquery must read the selected result. Expanding its
// AST would bind a second subquery with a different identity.
func (b *OrderBinder) usesSubqueryAlias(expr tree.Expr) bool {
	if len(b.ctx.aliasMap) == 0 || !b.builder.hasCorrelatedSet {
		return false
	}
	found := false
	walkGroupingSetOrderByExpr(expr, func(node tree.Expr) bool {
		if _, sub := node.(*tree.Subquery); sub {
			return false
		}
		if name, ok := node.(*tree.UnresolvedName); ok && name.NumParts == 1 {
			if item := b.ctx.aliasMap[name.ColName()]; item != nil && b.builder.hasDeferredSetSubquery(b.ctx.projects[item.idx]) {
				found = true
			}
		}
		return !found
	})
	return found
}

func (b *OrderBinder) BindExpr(astExpr tree.Expr) (*plan.Expr, error) {
	// Parentheses and outer COLLATE clauses on a bare SELECT alias reuse the
	// materialized projection slot rather than re-expanding the alias AST.
	// Under SELECT DISTINCT, wrapped COLLATE expressions stay on the
	// materialized DISTINCT binder so source-column precedence is preserved.
	// Only a bare integer denotes a positional ORDER BY below.
	rootExpr, explicitCollations := unwrapCollateAndParenExpr(astExpr)
	if colRef, ok := rootExpr.(*tree.UnresolvedName); ok && colRef.NumParts == 1 &&
		(!b.ctx.isDistinct || len(explicitCollations) == 0) {
		if frequency, ok := b.ctx.aliasFrequency[colRef.ColName()]; ok && frequency > 1 {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "Column '%s' in order clause is ambiguous", colRef.ColName())
		}

		if selectItem, ok := b.ctx.aliasMap[colRef.ColName()]; ok {
			for _, selectField := range b.ctx.projectByAst {
				if selectField.aliasName != "" {
					continue
				}
				if projectField, ok1 := selectField.ast.(*tree.UnresolvedName); ok1 && projectField.ColName() == colRef.ColName() {
					return nil, moerr.NewInvalidInputf(b.GetContext(), "Column '%s' in order clause is ambiguous", colRef.ColName())
				}
			}

			expr := makeProjectColRef(b.ctx, selectItem.idx)
			if len(explicitCollations) > 0 {
				return applyExplicitCollationChain(b.GetContext(), expr, explicitCollations)
			}
			return expr, nil
		} else if len(explicitCollations) == 0 {
			// SelectField index used to record matches
			matchedFields := make(map[string]int)
			var matchedExpr *plan.Expr // Used to save matched expr

			for _, selectField := range b.ctx.projectByAst {
				// alias has already been matched earlier, no further processing is needed
				if selectField.aliasName != "" {
					continue
				} else if projectField, ok1 := selectField.ast.(*tree.UnresolvedName); ok1 && projectField.ColName() == colRef.ColName() {
					// Record the selectField index that matches
					field := tree.String(selectField.ast, dialect.MYSQL)
					matchedFields[field] += 1
					// Save matching expr
					matchedExpr = makeProjectColRef(b.ctx, selectField.pos)
					continue
				}
			}

			// If multiple selectFields are matched, an error occurs
			if len(matchedFields) > 1 {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "Column '%s' in order clause is ambiguous", colRef.ColName())
			}

			// If there is only one matching expr, return that expr
			if matchedExpr != nil {
				return matchedExpr, nil
			}
		}
	}

	if numVal, ok := astExpr.(*tree.NumVal); ok {
		switch numVal.Kind() {
		case tree.Int:
			colPos, _ := numVal.Int64()
			if numVal.Negative() {
				colPos = -colPos
			}
			if colPos < 1 || int(colPos) > b.visibleProjects {
				return nil, moerr.WithMySQLDiagnostic(moerr.NewSyntaxErrorf(b.GetContext(), "ORDER BY position %v is not in select list", colPos), moerr.ER_BAD_FIELD_ERROR, "42S22")
			}

			return makeProjectColRef(b.ctx, int32(colPos-1)), nil

		default:
			return nil, moerr.NewSyntaxError(b.GetContext(), "non-integer constant in ORDER BY")
		}
	}

	if b.ctx.isDistinct || b.usesSubqueryAlias(astExpr) {
		if b.materialized == nil {
			b.materialized = newMaterializedOrderBinder(b.ProjectionBinder, !b.ctx.isDistinct)
			if !b.ctx.isDistinct {
				b.materialized.hiddenInputs = b.ProjectionBinder
			}
		}
		expr, err := b.materialized.BindExpr(astExpr, 0, true)
		if err != errDistinctOrderNotProjected {
			return expr, err
		}
	}

	astExpr, err := b.ctx.qualifyColumnNames(astExpr, AliasBeforeColumn)
	if err != nil {
		return nil, err
	}

	var uses, bound bool
	if len(b.ctx.groupConcatByExpr) > 0 {
		uses, bound = orderGroupConcatUsage(astExpr, b.ctx.groupConcatByExpr)
	}
	if uses {
		// Check exact AST identity first so parenthesized aliases (such as
		// ORDER BY (gc_b)) preserve their explicit projection slot before
		// structural fallback.
		unwrapped := unwrapParenExpr(astExpr)
		for _, field := range b.ctx.projectByAst {
			if unwrapped == unwrapParenExpr(field.ast) {
				return makeProjectColRef(b.ctx, field.pos), nil
			}
		}
		// Only a fresh ORDER BY expression without an explicit alias-expanded
		// GROUP_CONCAT node may fall back to the first structurally equivalent
		// projection.
		if !bound {
			for _, field := range b.ctx.projectByAst {
				if orderExprEqual(astExpr, field.ast) {
					appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
					return makeProjectColRef(b.ctx, field.pos), nil
				}
			}
		}
		// A scalar sort wrapper reads the same aggregate. A different
		// grouped sort expression has its own physical evaluation.
		if len(b.ctx.groups) == 0 {
			slots, err := b.selectedGroupConcats()
			if err != nil {
				return nil, err
			}
			b.orderAggregates = slots
			defer func() { b.orderAggregates = nil }()
		}
	}

	originalOrderExpr := astExpr
	if b.ctx.normalizeGroupingSetDistinct && !uses {
		// The branch's group and aggregate lookups retain the SELECT spelling.
		// When the qualified sort expression matches a selected expression,
		// bind that AST so case-insensitive identifier comparison cannot lose
		// the grouped-column identity used by projectByExpr.
		for _, field := range b.ctx.projectByAst {
			if orderExprEqual(astExpr, field.ast) {
				astExpr = field.ast
				break
			}
		}
	}

	expr, err := b.ProjectionBinder.BindExpr(astExpr, 0, true)
	if err != nil {
		return nil, err
	}
	if astExpr != originalOrderExpr {
		appendJSONMergeWarningsInExpr(b.GetContext(), originalOrderExpr)
	}

	if b.ctx.isDistinct {
		key, err := projectExprKey(expr)
		if err != nil {
			return nil, err
		}
		pos, ok := b.ctx.projectByExpr[key]
		if !ok {
			return nil, moerr.NewSyntaxError(b.GetContext(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
		}
		return makeProjectColRef(b.ctx, pos), nil
	}
	pos, err := appendOrderByProjectExpr(b.ctx, expr)
	if err != nil {
		return nil, err
	}
	return makeProjectColRef(b.ctx, pos), nil
}

// A conditional reference alone cannot force a scalar before pagination.
func (builder *QueryBuilder) requiredSortProjects(ctx *BindContext, orders []*plan.OrderBySpec) []bool {
	keys := make([]bool, len(ctx.projects))
	mark := func(tag, pos int32) {
		if tag == ctx.projectTag && pos >= 0 && int(pos) < len(keys) {
			keys[pos] = true
		}
	}
	for _, order := range orders {
		expr := order.GetExpr()
		if col := expr.GetCol(); col != nil {
			mark(col.RelPos, col.ColPos)
			continue
		}
		refs := make(map[[2]int32]int)
		if !collectScalarDemand(expr, refs, builder) {
			continue
		}
		for ref := range refs {
			mark(ref[0], ref[1])
		}
	}
	return keys
}
