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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// flattenScalarSubqueryWithNonEqAggDomain computes one safe aggregate result
// per distinct correlated parameter tuple, then attaches it to the original
// outer relation. Keeping that relation on the left preserves all outer
// bindings and duplicate rows; grouping the aggregate by the serialized tuple
// avoids inventing row identity for joined or derived outer inputs.
func (builder *QueryBuilder) flattenScalarSubqueryWithNonEqAggDomain(
	outerID, subID, innerID int32,
	aggNode *plan.Node,
	subCtx, outerCtx *BindContext,
	joinPreds []*plan.Expr,
	selective bool,
	demand *plan.Expr,
) (int32, *plan.Expr, bool, error) {
	if subID < 0 || int(subID) >= len(builder.qry.Nodes) || aggNode == nil ||
		subCtx == nil || outerCtx == nil || len(subCtx.results) != 1 ||
		len(aggNode.AggList) == 0 || len(aggNode.FilterList) != 0 || len(aggNode.BlockFilterList) != 0 ||
		builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT {
		return 0, nil, false, nil
	}
	if !builder.correlatedScalarAggregateInputSafe(innerID) {
		return 0, nil, false, nil
	}

	resultPos := int32(0)
	if builder.qry.Nodes[subID] != aggNode {
		projection := builder.qry.Nodes[subID]
		if projection == nil || len(projection.Children) != 1 ||
			projection.Children[0] < 0 || int(projection.Children[0]) >= len(builder.qry.Nodes) {
			return 0, nil, false, nil
		}
		if projection.NodeType != plan.Node_PROJECT || len(projection.ProjectList) == 0 ||
			len(projection.BindingTags) == 0 ||
			builder.qry.Nodes[projection.Children[0]] != aggNode {
			return 0, nil, false, nil
		}
		result := projection.ProjectList[0].GetCol()
		if result == nil || len(aggNode.BindingTags) < 2 || result.RelPos != aggNode.BindingTags[1] ||
			result.ColPos < 0 || int(result.ColPos) >= len(aggNode.AggList) {
			return 0, nil, false, nil
		}
		resultPos = result.ColPos
	}

	for _, aggregate := range aggNode.AggList {
		if !correlatedScalarDomainAggregateSafe(aggregate) {
			return 0, nil, false, nil
		}
	}
	outerTags := make(map[int32]bool, len(outerCtx.bindings))
	for _, binding := range outerCtx.bindings {
		if binding == nil {
			return 0, nil, false, nil
		}
		outerTags[binding.tag] = true
	}
	columns, ok := correlatedScalarDomainColumns(joinPreds, outerCtx)
	if !ok || len(columns) == 0 {
		return 0, nil, false, nil
	}
	for _, column := range columns {
		if !function.SerialTypeSupported(types.T(column.Typ.Id)) {
			return 0, nil, false, nil
		}
	}
	if !builder.correlatedSetValueDomainSafe(outerID, columns) {
		return 0, nil, false, nil
	}
	var outerFilters []*plan.Expr
	innerTotal := builder.correlatedScalarAggregateInputTotal(innerID)
	joinPredicatesTotal := correlatedScalarDomainPredicatesTotal(joinPreds)
	for _, filter := range splitPlanConjunctions(outerCtx.whereFilters) {
		// The predicate containing this scalar subquery cannot be copied into
		// the independent domain plan. Keep safe outer-only conjuncts so they
		// still reduce the domain before aggregation.
		if hasSubquery(filter) {
			current, other := correlatedScalarDomainSubqueries(filter, subID)
			if (!current || other) && (!innerTotal || !joinPredicatesTotal) {
				return 0, nil, false, nil
			}
			continue
		}
		if filter == nil || hasCorrCol(filter) || !containsOnlyTags(filter, outerTags) ||
			!correlatedScalarDomainPredicateSafe(filter) {
			return 0, nil, false, nil
		}
		outerFilters = append(outerFilters, filter)
	}
	// A proved selective demand only reduces domain work. The eligible inner
	// plan is total and repeatable, so an unavailable demand can be omitted
	// without changing SQL-visible errors. A non-total plan needs a proved
	// demand to keep errors inside the branch that evaluates the subquery.
	demandSafe := selective && demand != nil && !hasCorrCol(demand) && containsOnlyTags(demand, outerTags) &&
		correlatedScalarDomainPredicateSafe(demand)
	if selective && !demandSafe && (!innerTotal || !joinPredicatesTotal) {
		return 0, nil, false, nil
	}
	if demandSafe {
		outerFilters = append(outerFilters, demand)
	}
	for _, predicate := range joinPreds {
		if predicate == nil || hasSubquery(predicate) || !correlatedScalarDomainPredicateSafe(predicate) {
			return 0, nil, false, nil
		}
	}

	parameterKey, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(), function.SerialFullFunctionName, DeepCopyExprList(columns),
	)
	if err != nil {
		return 0, nil, true, err
	}
	parameterKey.Typ.NotNullable = true
	outerKeyArgs := make([]*plan.Expr, len(columns))
	for i, column := range columns {
		ref := column.GetCorr()
		outerKeyArgs[i] = GetColExpr(column.Typ, ref.RelPos, ref.ColPos)
	}
	outerKey, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(), function.SerialFullFunctionName, outerKeyArgs,
	)
	if err != nil {
		return 0, nil, true, err
	}
	outerKey.Typ.NotNullable = true

	aggregates := DeepCopyExprList(aggNode.AggList)
	var rowMarker *plan.Expr
	// The LEFT JOIN contributes a NULL row for an empty parameter tuple. Count
	// must ignore that row so its empty-input result remains zero.
	for _, aggregate := range aggregates {
		fn := aggregate.GetF()
		if fn == nil || fn.Func == nil {
			continue
		}
		switch fn.Func.ObjName {
		case "starcount":
			rowMarker = builder.findRowIDColRef(innerID)
			if rowMarker == nil {
				return 0, nil, false, nil
			}
			retType, err := function.GetFunctionByName(builder.GetContext(), "count", []types.Type{makeTypeByPlan2Expr(rowMarker)})
			if err != nil {
				return 0, nil, true, err
			}
			fn.Func.ObjName = "count"
			fn.Func.Obj = retType.GetEncodedOverloadID()
			fn.Args = []*plan.Expr{DeepCopyExpr(rowMarker)}
			resultType := retType.GetReturnType()
			aggregate.Typ = makePlan2Type(&resultType)
		case "count":
			if len(fn.Args) != 1 {
				return 0, nil, false, nil
			}
			rowMarker = builder.findRowIDColRef(innerID)
			if rowMarker == nil {
				return 0, nil, false, nil
			}
			arg, err := builder.nullExtendScalarValue(rowMarker, fn.Args[0])
			if err != nil {
				return 0, nil, true, err
			}
			fn.Args[0] = arg
		}
	}

	domainID, domainKey, mapping := builder.copyCorrelatedSetValueDomain(
		outerID, outerCtx, outerFilters, columns, parameterKey,
	)

	joinPredicates := DeepCopyExprList(joinPreds)
	for _, predicate := range joinPredicates {
		if !remapCorrelatedScalarDomainPredicate(predicate, outerTags, mapping) {
			return 0, nil, true, moerr.NewInternalError(builder.GetContext(),
				"correlated scalar aggregate domain lost a parameter column")
		}
	}
	matchedRows := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{domainID, innerID},
		JoinType: plan.Node_LEFT,
		OnList:   joinPredicates,
		SpillMem: builder.joinSpillMem,
	}, outerCtx)

	groupTag, aggregateTag := builder.genNewBindTag(), builder.genNewBindTag()
	aggregateRoot := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_AGG,
		Children:    []int32{matchedRows},
		GroupBy:     []*plan.Expr{domainKey},
		AggList:     aggregates,
		BindingTags: []int32{groupTag, aggregateTag},
		SpillMem:    builder.aggSpillMem,
	}, outerCtx)

	aggregateKey := GetColExpr(domainKey.Typ, groupTag, 0)
	match, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{outerKey, aggregateKey})
	if err != nil {
		return 0, nil, true, err
	}
	root := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{outerID, aggregateRoot},
		JoinType: plan.Node_SINGLE,
		OnList:   []*plan.Expr{match},
		SpillMem: builder.joinSpillMem,
	}, outerCtx)

	result := GetColExpr(aggregates[resultPos].Typ, aggregateTag, resultPos)
	result.Typ = *DeepCopyType(&subCtx.results[0].Typ)
	return root, result, true, nil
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

func correlatedScalarDomainAggregateSafe(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "count", "starcount", "min", "max", "sum", "avg":
	default:
		return false
	}
	for _, arg := range fn.Args {
		if arg == nil || hasCorrCol(arg) || !correlatedScalarDomainExprSafe(arg) {
			return false
		}
	}
	return true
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

// Prepared parameters have one value for the whole execution. They can be
// reused while building a scalar aggregate domain, provided every surrounding
// expression is otherwise repeatable. This is narrower than changing the
// shared repeatability contract used by UNION reuse.
func correlatedScalarDomainRepeatableExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	valid, hasParameter := true, false
	_ = visitPlanExprTree(expr, func(node *plan.Expr) error {
		parameter, ok := node.Expr.(*plan.Expr_P)
		if !ok {
			return nil
		}
		if parameter.P == nil {
			valid = false
			return nil
		}
		hasParameter = true
		return nil
	})
	if !valid {
		return false
	}
	if !hasParameter {
		return repeatableUnionExpr(expr)
	}
	copy := DeepCopyExpr(expr)
	_ = visitPlanExprTree(copy, func(node *plan.Expr) error {
		if parameter, ok := node.Expr.(*plan.Expr_P); ok && parameter.P != nil {
			node.Expr = &plan.Expr_Lit{Lit: &plan.Literal{}}
		}
		return nil
	})
	return repeatableUnionExpr(copy)
}

func (builder *QueryBuilder) correlatedScalarAggregateInputSafe(root int32) bool {
	return builder.correlatedScalarAggregateInputSafeWithPredicate(root, correlatedScalarDomainPredicateSafe)
}

func (builder *QueryBuilder) correlatedScalarAggregateInputTotal(root int32) bool {
	return builder.correlatedScalarAggregateInputSafeWithPredicate(root, correlatedSetExpressionSafe)
}

func correlatedScalarDomainPredicatesTotal(predicates []*plan.Expr) bool {
	for _, predicate := range predicates {
		if predicate == nil || !correlatedSetExpressionSafe(predicate) {
			return false
		}
	}
	return true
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
