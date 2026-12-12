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
)

// Pull-up groups by every inner operand of a correlated predicate. This
// preserves one implicit group only when the outer row fixes each key.
// HAVING observes the implicit group even on empty input, before the scalar
// join can restore COUNT or NULL, so it also needs the complete domain.
func (builder *QueryBuilder) scalarAggregateNeedsDomain(id int32, selective bool) bool {
	having := false
	agg := builder.qry.Nodes[id]
	for agg.NodeType != plan.Node_AGG {
		if len(agg.Children) != 1 {
			return false
		}
		having = having || len(agg.FilterList) > 0
		agg = builder.qry.Nodes[agg.Children[0]]
	}
	if len(agg.Children) != 1 {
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
	return multiple || correlated && (having || fallible)
}

func scalarAggregateDomainFilters(outerCtx *BindContext, outerTags map[int32]bool, subID int32, selective, total bool, demand *plan.Expr) ([]*plan.Expr, bool) {
	outerConditions := splitPlanConjunctions(outerCtx.whereFilters)
	outerFilters := make([]*plan.Expr, 0, len(outerConditions))
	for _, filter := range outerConditions {
		// The predicate containing this scalar subquery cannot be copied into
		// the independent domain plan. Keep safe outer-only conjuncts so they
		// still reduce the domain before aggregation.
		if hasSubquery(filter) {
			current, other := correlatedScalarDomainSubqueries(filter, subID)
			if (!current || other) && !total {
				return nil, false
			}
			continue
		}
		if filter == nil || hasCorrCol(filter) || !containsOnlyTags(filter, outerTags) ||
			!correlatedScalarDomainPredicateSafe(filter) {
			if total {
				continue
			}
			return nil, false
		}
		outerFilters = append(outerFilters, filter)
	}
	// An unproved conditional demand is safe only if evaluating the entire
	// aggregate for the extra parameter tuples cannot raise a SQL error.
	demandSafe := selective && demand != nil && !hasCorrCol(demand) && containsOnlyTags(demand, outerTags) &&
		correlatedScalarDomainPredicateSafe(demand)
	if selective && !demandSafe && !total {
		return nil, false
	}
	if demandSafe {
		outerFilters = append(outerFilters, demand)
	}
	return outerFilters, true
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

// A join above a grouped input is too late to prevent errors such as SUM
// overflow. Keep each inner row exactly once if any demanded outer row
// matches. The original aggregate and its empty-input semantics stay intact.
func (builder *QueryBuilder) guardScalarAggregateInput(outerID, subID int32, ctx *BindContext, predicates []*Expr, demand *Expr) bool {
	if builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT {
		return false
	}
	outerID = builder.aggregateDomainInput(outerID, ctx)
	outerTags := builder.collectBindingTags(builder.qry.Nodes[outerID])
	filters, ok := scalarAggregateDomainFilters(ctx, outerTags, subID, true, false, demand)
	if !ok {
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
	if !ok || !builder.correlatedSetValueDomainSafe(outerID, columns) {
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
	if expr == nil || !correlatedScalarDomainRepeatableExpr(expr) {
		return false
	}
	if correlatedSetExpressionSafe(expr) {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	if fn.Func.ObjName == "cast" && len(fn.Args) == 2 && fn.Args[0] != nil &&
		fn.Args[0].GetP() != nil && fn.Args[1] != nil && fn.Args[1].GetT() != nil {
		_, _, integerTarget := integerTypeWidth(types.T(expr.Typ.Id))
		return integerTarget
	}
	if !paginationBooleanOperator(fn.Func.ObjName) {
		return false
	}
	for _, arg := range fn.Args {
		if !correlatedScalarDomainPredicateSafe(arg) {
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

func correlatedScalarDomainColumns(predicates []*plan.Expr, ctx *BindContext) ([]*plan.Expr, bool) {
	outerTags := make(map[int32]bool, len(ctx.bindings))
	for _, binding := range ctx.bindings {
		if binding == nil {
			return nil, false
		}
		outerTags[binding.tag] = true
	}
	columns := make(map[[2]int32]*plan.Expr)
	valid := true
	for _, predicate := range predicates {
		if predicate == nil {
			return nil, false
		}
		_ = visitPlanExprTree(predicate, func(expr *plan.Expr) error {
			ref := expr.GetCol()
			if ref == nil || !outerTags[ref.RelPos] {
				return nil
			}
			binding := ctx.bindingByTag[ref.RelPos]
			if binding == nil || ref.ColPos < 0 || int(ref.ColPos) >= len(binding.types) || binding.types[ref.ColPos] == nil {
				valid = false
				return nil
			}
			key := [2]int32{ref.RelPos, ref.ColPos}
			if _, exists := columns[key]; exists {
				return nil
			}
			typ := DeepCopyType(binding.types[ref.ColPos])
			columns[key] = &plan.Expr{
				Typ: *typ,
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
