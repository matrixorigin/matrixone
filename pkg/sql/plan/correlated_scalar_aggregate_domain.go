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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Pull-up groups by every inner operand of a correlated predicate. This
// preserves one implicit group only when the outer row fixes each key.
// HAVING must observe the implicit empty group unless it can be handled
// by the scalar projection after the join.
func (builder *QueryBuilder) aggregateNeedsDomain(id int32, kind plan.SubqueryRef_Type, selective bool) bool {
	having, sortOrJoin := false, false
	agg := builder.qry.Nodes[id]
	for agg.NodeType != plan.Node_AGG {
		// A window needs its own parameter partition. Projection subqueries
		// (including hidden ORDER BY keys) attach to the right of a JOIN,
		// so the aggregate for this query stays on the left.
		join := agg.NodeType == plan.Node_JOIN && len(agg.Children) == 2
		if agg.NodeType == plan.Node_WINDOW || !join && len(agg.Children) != 1 {
			return false
		}
		having = having || len(agg.FilterList) > 0
		sortOrJoin = sortOrJoin || join || agg.NodeType == plan.Node_SORT
		agg = builder.qry.Nodes[agg.Children[0]]
	}
	if len(agg.Children) != 1 {
		return false
	}
	// DISTINCT above the aggregate is replayed within each parameter
	// tuple. Only a set in the input still needs the set-domain planner.
	if kind != plan.SubqueryRef_SCALAR && builder.subtreeContainsSet(agg.Children[0]) {
		return false
	}
	// A skipped branch must not evaluate its local predicates on an
	// independent scan. Ordinary equality lookups keep normal WHERE pushdown.
	correlated, fallible := false, false
	multiple := builder.subtreeContains(agg.Children[0], func(node *plan.Node) bool {
		for _, pred := range splitTotalCorrelatedConjunctions(node.FilterList) {
			if !hasCorrCol(pred) {
				fallible = fallible || selective && !correlatedSetExpressionSafe(pred)
				continue
			}
			correlated = true
			if exprHasColRef(pred) {
				if key, _ := correlatedEqualityOperand(pred); key == nil {
					return true
				}
			}
		}
		return false
	})
	// Only a direct scalar projection restores an implicit empty group
	// after pull-up. A MARK join would compare against an empty set.
	complete := len(agg.GroupBy) == 0 && (kind != plan.SubqueryRef_SCALAR || sortOrJoin)
	return multiple || correlated && (having || fallible || complete)
}

// With exact equality keys, each nonempty group can be computed once
// per inner key. A missing key needs separate treatment: a scalar can
// reconstruct the value after the join, but a MARK join needs the row
// itself unless HAVING rejects the empty group.
func (builder *QueryBuilder) tryPullupAggregateHaving(id int32, ctx *BindContext, kind plan.SubqueryRef_Type) bool {
	project := builder.qry.Nodes[id]
	if !ctx.hasSingleRow || len(ctx.groups) != 0 || project.NodeType != plan.Node_PROJECT ||
		len(project.ProjectList) != 1 || len(project.BindingTags) != 1 || len(project.Children) != 1 ||
		project.Limit != nil || project.Offset != nil || len(project.FilterList) != 0 {
		return false
	}
	having := builder.qry.Nodes[project.Children[0]]
	if having.NodeType != plan.Node_FILTER || len(having.FilterList) == 0 || len(having.Children) != 1 ||
		!existsAggregateWrapperSafeExceptFilters(having) || len(having.ProjectList) != 0 {
		return false
	}
	agg := builder.qry.Nodes[having.Children[0]]
	if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) != 2 || agg.BindingTags[1] != ctx.aggregateTag ||
		len(agg.AggList) != len(ctx.aggregates) {
		return false
	}
	safe, total, repeatable := builder.aggregatePullupSafety(id, plan.SubqueryRef_SCALAR, true)
	if !safe || !total || !repeatable {
		return false
	}
	if kind != plan.SubqueryRef_SCALAR {
		return builder.havingRejectsEmptyGroup(agg, having.FilterList)
	}
	// Leave the filter on the build side if both cases give NULL.
	if scalarAggregateResultReturnsNullOnEmpty(ctx) {
		return true
	}
	value := project.ProjectList[0]
	condition, err := combinePlanConjunction(builder.GetContext(), having.FilterList)
	if err != nil {
		return false
	}
	result, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*Expr{
		condition, value, makePlan2NullConstExprWithType(),
	})
	if err != nil || !makeTypeByPlan2Expr(result).Eq(makeTypeByPlan2Expr(value)) ||
		!containsOnlyTags(result, map[int32]bool{ctx.aggregateTag: true}) {
		return false
	}
	result.Typ = value.Typ
	result.Typ.NotNullable = false
	// The ordinary post-join projection restores each aggregate exactly
	// as it does for the equivalent scalar CASE expression.
	project.ProjectList = []*Expr{result}
	project.Children[0] = having.Children[0]
	return true
}

// Only copy the grouping that supplies the parameters. Group equality
// must preserve the exact value used to look up each serialized tuple.
func domainGroupingSafe(root, node *plan.Node, columns, filters []*Expr) bool {
	if len(node.Children) != 1 || len(node.BindingTags) != 2 || len(node.GroupBy) == 0 ||
		len(node.GroupByHashKey) != 0 || slices.Contains(node.GroupingFlag, false) || node.RollupFilter || node.IsEnd ||
		len(node.FilterList) != 0 || len(node.BlockFilterList) != 0 || len(node.ProjectList) != 0 ||
		len(columns) == 0 || slices.ContainsFunc(columns, func(col *Expr) bool { return col.GetCorr().RelPos != node.BindingTags[0] }) {
		return false
	}
	for _, key := range node.GroupBy {
		if !correlatedSetExpressionSafe(key) || !exactHashJoinEquality(key, key) || hasCorrCol(key) {
			return false
		}
	}
	if root == node && domainNeedsOnlyGroupKeys(node, filters) {
		return true
	}
	// Only HAVING and the conditional guard can consume aggregate
	// outputs. The regular column pruner removes unused expressions.
	if root != node && (root.NodeType != plan.Node_FILTER || len(root.Children) != 1 || root.Children[0] != node.NodeId) {
		return false
	}
	refs := make(map[[2]int32]int)
	for _, filter := range filters {
		increaseRefCnt(filter, 1, refs)
	}
	for _, filter := range root.FilterList {
		increaseRefCnt(filter, 1, refs)
	}
	for i, agg := range node.AggList {
		if agg == nil || hasCorrCol(agg) {
			return false
		}
		if refs[[2]int32{node.BindingTags[1], int32(i)}] == 0 && exprCanRemoveProject(agg) {
			continue
		}
		if !correlatedScalarDomainAggregateTotal(agg) {
			return false
		}
	}
	return true
}

func domainNeedsOnlyGroupKeys(node *plan.Node, filters []*Expr) bool {
	return node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2 && !slices.ContainsFunc(filters, func(filter *Expr) bool {
		return containsTag(filter, node.BindingTags[1])
	})
}

// Grouped rows expose only group and aggregate outputs. WHERE has already
// been applied below the grouping, and HAVING must stay above it.
func (builder *QueryBuilder) aggregateDomainFilters(
	root int32, ctx *BindContext, columns []*Expr, subID int32, selective, total bool, demand *Expr,
) (map[int32]bool, []*Expr, bool) {
	input := builder.qry.Nodes[root]
	outerTags := builder.collectBindingTags(input)
	var outerConditions []*Expr
	if outerTags[ctx.groupTag] {
		outerTags = map[int32]bool{ctx.groupTag: true, ctx.aggregateTag: true}
	} else if input.NodeType != plan.Node_FILTER || !slices.Equal(input.FilterList, ctx.whereFilters) {
		// While binding WHERE the filter is still pending. Once attached,
		// its predicates are already checked and copied with the input.
		outerConditions = splitPlanConjunctions(ctx.whereFilters)
	}
	for _, col := range columns {
		if !outerTags[col.GetCorr().RelPos] {
			return nil, nil, false
		}
	}
	outerFilters := make([]*plan.Expr, 0, len(outerConditions))
	for _, filter := range outerConditions {
		// The predicate containing this scalar subquery cannot be copied into
		// the independent domain plan. Keep safe outer-only conjuncts so they
		// still reduce the domain before aggregation.
		if hasSubquery(filter) {
			current, other := correlatedScalarDomainSubqueries(filter, subID)
			if (!current || other) && !total {
				return nil, nil, false
			}
			continue
		}
		if filter == nil || hasCorrCol(filter) || !containsOnlyTags(filter, outerTags) ||
			!correlatedScalarDomainPredicateSafe(filter) {
			if total {
				continue
			}
			return nil, nil, false
		}
		outerFilters = append(outerFilters, filter)
	}
	// An unproved conditional demand is safe only if evaluating the entire
	// aggregate for the extra parameter tuples cannot raise a SQL error.
	demandSafe := selective && demand != nil && !hasCorrCol(demand) && containsOnlyTags(demand, outerTags) &&
		correlatedScalarDomainPredicateSafe(demand)
	if selective && !demandSafe && !total {
		return nil, nil, false
	}
	if demandSafe {
		outerFilters = append(outerFilters, demand)
	}
	if !builder.correlatedSetValueDomainInputSafe(root, columns, aggregateSetDomain, outerFilters) {
		return nil, nil, false
	}
	return outerTags, outerFilters, true
}

// A total aggregate can still have a fallible WHERE, HAVING or projection.
// Check the wrappers as well as the input before eliding the demand guard.
func (builder *QueryBuilder) scalarAggregatePlanTotal(id int32, keys []*Expr) bool {
	for _, key := range keys {
		if !correlatedSetExpressionSafe(key) {
			return false
		}
	}
	for {
		node := builder.qry.Nodes[id]
		if len(node.Children) != 1 || !existsAggregateWrapperExpressionsSafe(node, correlatedSetExpressionSafe) {
			return false
		}
		switch node.NodeType {
		case plan.Node_PROJECT, plan.Node_FILTER:
			id = node.Children[0]
		case plan.Node_AGG:
			for _, group := range node.GroupBy {
				if !correlatedSetExpressionSafe(group) {
					return false
				}
			}
			for _, agg := range node.AggList {
				if !correlatedScalarDomainAggregateTotal(agg) {
					return false
				}
			}
			return builder.correlatedScalarAggregateInputSafeWithPredicate(node.Children[0], correlatedSetExpressionSafe)
		default:
			return false
		}
	}
}

// An exact quantified lookup already aggregated every inner key before
// testing membership. If a CASE guard depends on an earlier subquery,
// preserve that evaluation only for the same direct, repeatable lookup.
// The scalar result still restores NULL (or zero) for an absent key.
func (builder *QueryBuilder) eagerQuantifiedLookup(id int32) bool {
	project := builder.qry.Nodes[id]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.ProjectList) != 1 {
		return false
	}
	agg := builder.qry.Nodes[project.Children[0]]
	result := project.ProjectList[0].GetCol()
	if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) != 2 || len(agg.AggList) != 1 ||
		result == nil || result.RelPos != agg.BindingTags[1] || result.ColPos != 0 ||
		!aggregateDomainSafe(agg.AggList[0]) {
		return false
	}
	for _, arg := range agg.AggList[0].GetF().Args {
		if !correlatedSetExpressionSafe(arg) {
			return false
		}
	}
	safe, _, repeatable := builder.aggregatePullupSafety(id, plan.SubqueryRef_SCALAR, false)
	return safe && repeatable
}

// A join above a grouped input is too late to prevent errors such as SUM
// overflow. Keep each inner row exactly once if any demanded outer row
// matches. The original aggregate and its empty-input semantics stay intact.
func (builder *QueryBuilder) guardScalarAggregateInput(
	outerID, subID int32, ctx *BindContext, predicates []*Expr, selective bool, demand *Expr,
) bool {
	if builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT {
		return false
	}
	keys := DeepCopyExprList(predicates)
	agg := builder.unwindScalarPredicates(subID, keys)
	if agg == nil || agg.NodeType != plan.Node_AGG {
		return false
	}
	for _, key := range keys {
		if !correlatedSetExpressionSafe(key) {
			return false
		}
	}
	columns, ok := correlatedScalarDomainColumns(keys, ctx)
	if !ok {
		return false
	}
	_, filters, ok := builder.aggregateDomainFilters(outerID, ctx, columns, subID, selective, false, demand)
	if !ok {
		return false
	}
	if !builder.correlatedScalarAggregateInputSafe(agg.Children[0]) {
		return false
	}
	input, tags := builder.copyCorrelatedDomainInput(outerID, ctx, filters, columns)
	for _, key := range keys {
		remapCorrelatedSetDomainExpr(key, tags)
	}
	agg.Children[0] = builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
		Children: []int32{agg.Children[0], input}, OnList: keys, SpillMem: builder.joinSpillMem,
	}, ctx)
	return true
}

// For i.k < o.k only rows below MAX(o.k) can contribute. Evaluate
// fallible predicates on those rows, then compare each outer row with
// MIN(i.k) of the survivors. Reversing the order swaps the extrema.
func (builder *QueryBuilder) guardRangeExistence(outerID, subID int32, ctx *BindContext, key *Expr, selective bool, demand *Expr) int32 {
	fn := key.GetF()
	if builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT || !hasNonNilFunctionArgs(fn, 2) {
		return subID
	}
	op := fn.Func.GetObjName()
	if op != "<" && op != "<=" && op != ">" && op != ">=" {
		return subID
	}
	project := builder.qry.Nodes[subID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 ||
		project.Limit != nil || project.Offset != nil || len(project.FilterList) != 0 {
		return subID
	}
	left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
	if left == nil || right == nil {
		return subID
	}
	tag := project.BindingTags[0]
	innerSide := 0
	if right.RelPos == tag {
		innerSide = 1
	}
	if (left.RelPos == tag) == (right.RelPos == tag) {
		return subID
	}
	filter := builder.qry.Nodes[project.Children[0]]
	if filter.NodeType != plan.Node_FILTER || len(filter.Children) != 1 || filter.IsEnd || filter.RollupFilter ||
		filter.Limit != nil || filter.Offset != nil || !correlatedExistenceScan(builder.qry.Nodes[filter.Children[0]]) {
		return subID
	}
	var delayed, local []*Expr
	for _, pred := range filter.FilterList {
		if correlatedSetExpressionSafe(pred) || correlatedScalarDomainPredicateSafe(pred) {
			local = append(local, pred)
		} else if exprHasColRef(pred) && scalarProjectionLiftable(pred) {
			delayed = append(delayed, pred)
		} else {
			return subID
		}
	}
	if len(delayed) == 0 {
		return subID
	}
	match := replaceColRefs(DeepCopyExpr(key), project.BindingTags[0], project.ProjectList)
	if !correlatedSetExpressionSafe(match) {
		return subID
	}
	for _, arg := range match.GetF().Args {
		if arg.GetCol() == nil || !types.T(arg.Typ.Id).IsInteger() {
			return subID
		}
	}
	columns, ok := correlatedScalarDomainColumns([]*Expr{match}, ctx)
	if !ok || len(columns) != 1 {
		return subID
	}
	_, filters, ok := builder.aggregateDomainFilters(outerID, ctx, columns, subID, selective, false, demand)
	if !ok {
		return subID
	}
	input, tags := builder.copyCorrelatedDomainInput(outerID, ctx, filters, columns)
	remapCorrelatedSetDomainExpr(match, tags)
	input = builder.boundCorrelatedRange(input, ctx, match, 1-innerSide)
	inner := filter.Children[0]
	if len(local) > 0 {
		filter.FilterList = local
		inner = project.Children[0]
	}
	qualified := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
		Children: []int32{inner, input}, OnList: []*Expr{match}, SpillMem: builder.joinSpillMem,
	}, ctx)
	project.Children[0] = builder.appendRowBoundFilter(ctx, qualified, delayed, nil)
	return builder.boundCorrelatedRange(subID, ctx, key, innerSide)
}

// The smaller operand needs its minimum, the larger its maximum.
func (builder *QueryBuilder) boundCorrelatedRange(input int32, ctx *BindContext, key *Expr, side int) int32 {
	fn := key.GetF()
	op := fn.Func.GetObjName()
	name := "min"
	if side == 1 && (op == "<" || op == "<=") || side == 0 && (op == ">" || op == ">=") {
		name = "max"
	}
	arg := fn.Args[side]
	agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, []*Expr{arg})
	if err != nil || agg.Typ.Id != arg.Typ.Id {
		return input
	}
	group, result := builder.genNewBindTag(), builder.genNewBindTag()
	// Even a NOT NULL column produces a NULL bound on an empty input.
	agg.Typ.NotNullable = false
	key.Typ.NotNullable = false
	bound := GetColExpr(agg.Typ, result, 0)
	nonNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{DeepCopyExpr(bound)})
	if err != nil {
		return input
	}
	fn.Args[side] = bound
	reduced := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{input},
		BindingTags: []int32{group, result}, AggList: []*Expr{agg},
	}, ctx)
	// An empty domain cannot match. Preserve emptiness so a SEMI join
	// can skip its probe instead of comparing every row with NULL.
	return builder.appendWhereNode(ctx, reduced, []*Expr{nonNull}, false)
}

func correlatedScalarDomainSubqueries(expr *plan.Expr, nodeID int32) (bool, bool) {
	current, other := false, false
	_ = visitPlanExprTree(expr, func(node *plan.Expr) error {
		if subquery := node.GetSub(); subquery != nil {
			if subquery.NodeId == nodeID {
				current = true
			} else {
				other = true
			}
		}
		return nil
	})
	return current, other
}

func correlatedScalarDomainAggregateTotal(expr *plan.Expr) bool {
	return aggregateHasSafeInputs(expr, correlatedSetExpressionSafe)
}

func correlatedScalarDomainExprSafe(expr *plan.Expr) bool {
	if !correlatedScalarDomainRepeatableExpr(expr) {
		return false
	}
	return paginationExpressionSafeWithLiteralCasts(expr, true) || mysqlSpecialDisplayColumn(expr) != nil
}

func correlatedScalarDomainPredicateSafe(expr *plan.Expr) bool {
	return scalarPredicateSafe(expr, true)
}

// Domain predicates repeat a comparison already required by the outer query.
// An eager input can run even when the branch is skipped, so its conversions
// must also be error-free for every possible parameter value.
func scalarPredicateSafe(expr *plan.Expr, allowBoundIntegerCast bool) bool {
	if expr == nil || !correlatedScalarDomainRepeatableExpr(expr) {
		return false
	}
	// The aggregate proof also covers widening casts of string literals
	// inserted by the binder and LIKE with a validated escape.
	if existsAggregateExprErrorFree(expr) {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	id, overload := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.BETWEEN:
		// Integer interval filters are as safe to copy as their two
		// comparisons. Conversions still need their own proof.
		if !hasNonNilFunctionArgs(fn, 3) {
			return false
		}
		for _, arg := range fn.Args {
			if !types.T(arg.Typ.Id).IsInteger() || !scalarPredicateSafe(arg, allowBoundIntegerCast) {
				return false
			}
		}
		return true
	case function.LOWER, function.UPPER, function.LENGTH, function.LENGTH_UTF8, function.REVERSE:
		// These operations are total on strings. Their operands may still fail.
		return hasNonNilFunctionArgs(fn, 1) && types.T(fn.Args[0].Typ.Id).IsMySQLString() &&
			scalarPredicateSafe(fn.Args[0], allowBoundIntegerCast)
	case function.IN, function.NOT_IN:
		// A bound list of text literals can contain the same widening casts
		// as an equality. Keep nonconstant lists out of the copied input.
		if !hasNonNilFunctionArgs(fn, 2) || !scalarPredicateSafe(fn.Args[0], allowBoundIntegerCast) {
			return false
		}
		if list := fn.Args[1].GetList(); list != nil {
			for _, item := range list.List {
				if stripConstLiteralCasts(item).GetLit() == nil || !existsAggregateExprErrorFree(item) {
					return false
				}
			}
			return true
		}
		return fn.Args[1].GetVec() != nil
	case function.CAST:
		if integerComparisonPromotion(expr) {
			return scalarPredicateSafe(fn.Args[0], allowBoundIntegerCast)
		}
		if !hasNonNilFunctionArgs(fn, 2) || fn.Args[0].GetP() == nil || fn.Args[1].GetT() == nil {
			return false
		}
		// A parameter is stable for one execution, but text can fail integer
		// conversion. Proven integer widenings were handled above.
		target := types.T(expr.Typ.Id)
		if target.IsInteger() {
			return allowBoundIntegerCast
		}
		return overload == 0 && target == types.T_varchar &&
			types.T(fn.Args[0].Typ.Id) == types.T_text && expr.Typ.Width == types.MaxVarcharLen
	}
	if !paginationBooleanOperator(fn.Func.ObjName) {
		return false
	}
	for _, arg := range fn.Args {
		if !scalarPredicateSafe(arg, allowBoundIntegerCast) {
			return false
		}
	}
	return true
}

// A parameter is stable within one execution. Unlike cross-branch UNION
// reuse, building this statement's parameter domain need not reject it.
func correlatedScalarDomainRepeatableExpr(expr *Expr) bool {
	return !scalarResultMayChangeWhenRepeated(expr)
}

func (builder *QueryBuilder) correlatedScalarAggregateInputSafe(root int32) bool {
	return builder.correlatedScalarAggregateInputSafeWithPredicate(root, correlatedScalarDomainPredicateSafe)
}

func (builder *QueryBuilder) correlatedScalarAggregateInputSafeWithPredicate(
	root int32,
	predicateSafe func(*plan.Expr) bool,
) bool {
	seen := make(map[int32]bool)
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || seen[id] {
			return false
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		if node == nil || node.NotCacheable || node.IsEnd || node.RollupFilter || node.ExternScan != nil ||
			len(node.WinSpecList) != 0 || node.Limit != nil || node.Offset != nil ||
			node.RankOption != nil || node.SampleFunc != nil || len(node.OrderBy) != 0 ||
			len(node.SourceStep) != 0 || len(node.LockTargets) != 0 {
			return false
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_VALUE_SCAN:
			if len(node.Children) != 0 {
				return false
			}
			if node.NodeType == plan.Node_TABLE_SCAN && !correlatedSetScan(node) {
				return false
			}
		case plan.Node_PROJECT, plan.Node_FILTER:
			if len(node.Children) != 1 {
				return false
			}
		case plan.Node_JOIN:
			if len(node.Children) != 2 || (node.JoinType != plan.Node_INNER &&
				node.JoinType != plan.Node_LEFT && node.JoinType != plan.Node_RIGHT) {
				return false
			}
		default:
			return false
		}
		for _, expr := range node.ProjectList {
			if expr == nil || hasCorrCol(expr) || hasSubquery(expr) || !correlatedScalarDomainExprSafe(expr) {
				return false
			}
		}
		for _, expressions := range [][]*plan.Expr{node.FilterList, node.OnList, node.BlockFilterList} {
			for _, expr := range expressions {
				if expr == nil || hasCorrCol(expr) || hasSubquery(expr) || !predicateSafe(expr) {
					return false
				}
			}
		}
		for _, child := range node.Children {
			if !visit(child) {
				return false
			}
		}
		return true
	}
	return visit(root)
}

// An outer group key is bound to the aggregate output, not to a table.
func (bc *BindContext) aggregateParameterType(tag, pos int32) *plan.Type {
	if pos < 0 {
		return nil
	}
	if tag == bc.groupTag && tag > 0 {
		if int(pos) < len(bc.groups) && bc.groups[pos] != nil {
			return &bc.groups[pos].Typ
		}
	} else if b := bc.bindingByTag[tag]; b != nil && int(pos) < len(b.types) {
		return b.types[pos]
	}
	return nil
}

func correlatedScalarDomainColumns(predicates []*plan.Expr, ctx *BindContext) ([]*plan.Expr, bool) {
	columns := make(map[[2]int32]*plan.Expr)
	valid := true
	for _, predicate := range predicates {
		if predicate == nil {
			return nil, false
		}
		_ = visitPlanExprTree(predicate, func(expr *plan.Expr) error {
			ref := expr.GetCol()
			if ref == nil || (ctx.bindingByTag[ref.RelPos] == nil && ref.RelPos != ctx.groupTag) {
				return nil
			}
			typ := ctx.aggregateParameterType(ref.RelPos, ref.ColPos)
			if typ == nil {
				valid = false
				return nil
			}
			key := [2]int32{ref.RelPos, ref.ColPos}
			if _, exists := columns[key]; exists {
				return nil
			}
			columns[key] = &plan.Expr{
				Typ: *DeepCopyType(typ),
				Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
					RelPos: ref.RelPos, ColPos: ref.ColPos, Depth: 1,
				}},
			}
			return nil
		})
	}
	if !valid || len(columns) == 0 {
		return nil, false
	}
	result := make([]*plan.Expr, 0, len(columns))
	for _, column := range columns {
		result = append(result, column)
	}
	slices.SortFunc(result, func(left, right *plan.Expr) int {
		if left.GetCorr().RelPos != right.GetCorr().RelPos {
			return int(left.GetCorr().RelPos) - int(right.GetCorr().RelPos)
		}
		return int(left.GetCorr().ColPos) - int(right.GetCorr().ColPos)
	})
	return result, true
}

func remapCorrelatedScalarDomainPredicate(
	expr *plan.Expr,
	outerTags map[int32]bool,
	mapping map[[2]int32]*plan.Expr,
) bool {
	valid := true
	_ = visitPlanExprTree(expr, func(node *plan.Expr) error {
		ref := node.GetCol()
		if ref == nil || !outerTags[ref.RelPos] {
			return nil
		}
		replacement := mapping[[2]int32{ref.RelPos, ref.ColPos}]
		if replacement == nil {
			valid = false
			return nil
		}
		copy := DeepCopyExpr(replacement)
		node.Typ = copy.Typ
		node.Expr = copy.Expr
		return nil
	})
	return valid
}
