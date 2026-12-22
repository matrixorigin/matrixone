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
	"math"
	"slices"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A reference in HAVING above an independent aggregate does not cross it.
// Inspect the bound graph before pull-up can hide the original boundary.
func (builder *QueryBuilder) existsCorrelationCrossesAggregate(subID int32) bool {
	return builder.subtreeContains(subID, func(node *plan.Node) bool {
		if node.NodeType != plan.Node_AGG {
			return false
		}
		if existsAggregateNodeHasCorrelation(node) {
			return true
		}
		for _, child := range node.Children {
			if builder.subtreeContains(child, existsAggregateNodeHasCorrelation) {
				return true
			}
		}
		return false
	})
}

func existsAggregateNodeHasCorrelation(node *plan.Node) bool {
	for _, list := range [][]*plan.Expr{node.FilterList, node.BlockFilterList, node.OnList,
		node.ProjectList, node.GroupBy, node.AggList, node.WinSpecList} {
		for _, expr := range list {
			if paginationHasCorrCol(expr) {
				return true
			}
		}
	}
	for _, order := range node.OrderBy {
		if order != nil && paginationHasCorrCol(order.Expr) {
			return true
		}
	}
	return paginationHasCorrCol(node.Limit) || paginationHasCorrCol(node.Offset)
}

// Pull-up adds the inner operands of correlated predicates to GROUP BY.
// Exact equality fixes those keys for each outer row. A plain EXISTS can
// also tolerate splitting groups, since only their presence is observed.
// Scalar lookups require an implicit group. EXISTS uses this proof only
// for explicit groups, since an implicit group exists even on empty input.
func (builder *QueryBuilder) aggregatePullupSafety(subID int32, kind plan.SubqueryRef_Type, requireTotalInput bool) (safe, errorFree, repeatable bool) {
	scalar := kind == plan.SubqueryRef_SCALAR
	agg := builder.qry.Nodes[subID]
	groupInsensitive, atRoot := !scalar, true
	errorFree, repeatable = true, true
	for agg.NodeType != plan.Node_AGG {
		if len(agg.Children) != 1 || agg.Offset != nil || agg.RankOption != nil || agg.RollupFilter ||
			existsAggregateNodeHasCorrelation(agg) {
			return false, false, false
		}
		if agg.Limit != nil {
			limit, literal := getLiteralUint64(agg.Limit)
			if !atRoot || !literal || limit == 0 || limit > math.MaxInt64 {
				return false, false, false
			}
		}
		if len(agg.FilterList) != 0 || len(agg.BlockFilterList) != 0 {
			groupInsensitive = false
		}
		errorFree = errorFree && existsAggregateWrapperErrorFree(agg)
		repeatable = repeatable && existsAggregateWrapperExpressionsSafe(agg, correlatedScalarDomainRepeatableExpr)
		switch agg.NodeType {
		case plan.Node_PROJECT, plan.Node_SORT:
			atRoot = atRoot && agg.Limit == nil
		case plan.Node_FILTER, plan.Node_DISTINCT:
			if agg.Limit != nil {
				return false, false, false
			}
			atRoot = false
			groupInsensitive = groupInsensitive && agg.NodeType != plan.Node_DISTINCT
		default:
			return false, false, false
		}
		agg = builder.qry.Nodes[agg.Children[0]]
	}
	implicit := len(agg.GroupBy) == 0
	if implicit != scalar || len(agg.Children) != 1 || slices.Contains(agg.GroupingFlag, false) ||
		agg.Limit != nil || agg.Offset != nil || agg.RollupFilter || agg.RankOption != nil ||
		existsAggregateNodeHasCorrelation(agg) {
		return false, false, false
	}
	groupInsensitive = groupInsensitive && len(agg.FilterList) == 0 && len(agg.BlockFilterList) == 0
	for _, key := range agg.GroupBy {
		if !correlatedSetExpressionSafe(key) {
			return false, false, false
		}
	}
	errorFree = errorFree && existsAggregateWrapperErrorFree(agg)
	repeatable = repeatable && existsAggregateWrapperExpressionsSafe(agg, correlatedScalarDomainRepeatableExpr)
	for _, expr := range agg.AggList {
		errorFree = errorFree && existsAggregatePullupTotal(expr)
		repeatable = repeatable && correlatedScalarDomainRepeatableExpr(expr)
	}

	innerID := agg.Children[0]
	for input := builder.qry.Nodes[innerID]; input.NodeType == plan.Node_FILTER; input = builder.qry.Nodes[innerID] {
		if len(input.Children) != 1 || input.Limit != nil || input.Offset != nil || input.RankOption != nil {
			return false, false, false
		}
		for _, pred := range splitTotalCorrelatedConjunctions(input.FilterList) {
			if hasCorrCol(pred) && (!correlatedSetExpressionSafe(pred) ||
				!groupInsensitive && !existsAggregateExactEquality(pred)) {
				return false, false, false
			}
			errorFree = errorFree && existsAggregateExprErrorFree(pred)
			repeatable = repeatable && correlatedScalarDomainRepeatableExpr(pred)
		}
		innerID = input.Children[0]
	}
	if requireTotalInput {
		errorFree = errorFree && builder.correlatedSetValueDomainInputSafe(innerID, nil, aggregateSetDomain, nil)
	} else if !errorFree {
		repeatable = repeatable && !builder.scalarSubqueryPlanMayVary(innerID)
	}
	return !builder.subtreeContains(innerID, existsAggregateNodeHasCorrelation), errorFree, repeatable
}

func existsAggregatePullupTotal(expr *plan.Expr) bool {
	// Pull-up can evaluate unrelated inner groups, so preserve demand for
	// aggregates such as SUM that can fail even with total arguments.
	if correlatedScalarDomainAggregateTotal(expr) {
		return true
	}
	fn := expr.GetF()
	if fn.Func.Obj != aggexec.AggIdOfGroupConcat || len(fn.Args) != 2 || len(fn.AggConfig) != 0 || fn.Args[1].GetLit() == nil ||
		!correlatedSetExpressionSafe(fn.Args[0]) {
		return false
	}
	// GROUP_CONCAT can reject a single value longer than MaxUint16 bytes.
	// A bounded character argument cannot hit that executor limit.
	typ := fn.Args[0].Typ
	return (types.T(typ.Id) == types.T_char || types.T(typ.Id) == types.T_varchar) &&
		typ.Width > 0 && typ.Width <= math.MaxUint16/utf8.UTFMax
}

// Arguments run on matched rows only. They must be repeatable across
// duplicate tuples, but need not be error-free on unrelated input rows.
func aggregateDomainSafe(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn.GetFunc() == nil || aggexec.GetEmptyResultKind(fn.Func.Obj&function.DistinctMask) == aggexec.EmptyResultUnsupported {
		return false
	}
	for _, arg := range fn.Args {
		if hasCorrCol(arg) || !correlatedScalarDomainRepeatableExpr(arg) {
			return false
		}
	}
	return true
}

// Prior scalar and MARK joins preserve the left rows. Keep markers used
// by the branch condition and never drop a SQL outer binding.
func (builder *QueryBuilder) aggregateDomainInput(id int32, ctx *BindContext, demand *Expr) int32 {
	for {
		node := builder.qry.Nodes[id]
		if node.NodeType != plan.Node_JOIN || node.IsRightJoin || len(node.Children) != 2 ||
			len(node.FilterList) != 0 || len(node.ProjectList) != 0 || node.Limit != nil || node.Offset != nil {
			return id
		}
		switch node.JoinType {
		case plan.Node_LEFT:
			left := builder.collectBindingTags(builder.qry.Nodes[node.Children[0]])
			for _, binding := range ctx.bindings {
				if binding == nil || !left[binding.tag] {
					return id
				}
			}
		case plan.Node_MARK:
			if len(node.BindingTags) != 1 || containsTag(demand, node.BindingTags[0]) {
				return id
			}
		case plan.Node_SINGLE:
		default:
			return id
		}
		id = node.Children[0]
	}
}

// Match each visible write source to its original binding. A derived
// table owns its projection tag and hides the scans below it. The shared
// domain check still validates the entire tree, including those scans.
func (builder *QueryBuilder) aggregateWriteSourceSafe(root int32, ctx *BindContext) bool {
	bindings := 0
	var visit func(int32) bool
	visit = func(id int32) bool {
		node := builder.qry.Nodes[id]
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_PROJECT:
			if len(node.BindingTags) != 1 {
				return false
			}
			bindings++
			binding := ctx.bindingByTag[node.BindingTags[0]]
			return binding != nil && binding.nodeId == id
		case plan.Node_FILTER, plan.Node_JOIN:
			for _, child := range node.Children {
				if !visit(child) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	return visit(root) && bindings == len(ctx.bindings)
}

// Group real matches by the complete parameter tuple and the original
// GROUP BY keys. Attach the result as a scalar, an existence test or a
// quantified comparison.
func (builder *QueryBuilder) flattenCorrelatedAggregate(
	outerID, subID int32, ctx *BindContext, subquery *plan.SubqueryRef, selective, canEvaluateAllRows, allowLegacy bool, demand *plan.Expr,
) (int32, *plan.Expr, error) {
	kind := subquery.Typ
	quantified := subquery.Child != nil
	scalar := kind == plan.SubqueryRef_SCALAR
	unsupported := func() (int32, *plan.Expr, error) {
		if scalar {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "non-equality scalar aggregate shape cannot be safely decorrelated")
		}
		if quantified {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "quantified aggregate without a safe tuple domain")
		}
		if allowLegacy {
			return outerID, nil, nil
		}
		return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated EXISTS across an aggregate without a safe tuple domain")
	}
	project := builder.qry.Nodes[subID]
	if scalar && (project.NodeType != plan.Node_PROJECT || len(project.ProjectList) != 1 ||
		len(project.BindingTags) != 1) {
		return unsupported()
	}
	var wrappers []*plan.Node
	var page *plan.Node
	var limit, offset uint64
	errorFree := true
	agg := builder.qry.Nodes[subID]
	for agg.NodeType != plan.Node_AGG {
		safe, total := builder.aggregateDomainWrapperSafety(agg)
		if !safe {
			return unsupported()
		}
		errorFree = errorFree && total
		if agg.Limit != nil || agg.Offset != nil {
			if page != nil || agg.NodeType == plan.Node_FILTER {
				return unsupported()
			}
			page = agg
			limit = math.MaxInt64
			if page.Limit != nil {
				var ok bool
				if limit, ok = getLiteralUint64(page.Limit); !ok {
					return unsupported()
				}
			}
			if page.Offset != nil {
				var ok bool
				if offset, ok = getLiteralUint64(page.Offset); !ok {
					return unsupported()
				}
			}
			if limit > math.MaxInt64 || offset > math.MaxInt64 || page.Limit != nil && limit > math.MaxInt64-offset {
				return unsupported()
			}
		}
		wrappers = append(wrappers, agg)
		agg = builder.qry.Nodes[agg.Children[0]]
	}
	if len(agg.Children) != 1 || len(agg.BindingTags) != 2 || slices.Contains(agg.GroupingFlag, false) ||
		len(agg.FilterList) != 0 || len(agg.BlockFilterList) != 0 || agg.RollupFilter ||
		agg.NotCacheable || agg.IsEnd || agg.Limit != nil || agg.Offset != nil || agg.RankOption != nil {
		return unsupported()
	}

	innerID := agg.Children[0]
	var localFilters, corrFilters, matchedFilters []*plan.Expr
	for input := builder.qry.Nodes[innerID]; input.NodeType == plan.Node_FILTER; input = builder.qry.Nodes[innerID] {
		if len(input.Children) != 1 || !existsAggregateWrapperSafeExceptFilters(input) ||
			input.Limit != nil || input.Offset != nil {
			return unsupported()
		}
		for _, expr := range splitTotalCorrelatedConjunctions(input.FilterList) {
			if !correlatedScalarDomainRepeatableExpr(expr) {
				return unsupported()
			}
			if hasCorrCol(expr) {
				if !correlatedSetExpressionSafe(expr) {
					return unsupported()
				}
				corrFilters = append(corrFilters, expr)
			} else {
				if existsAggregateExprErrorFree(expr) {
					localFilters = append(localFilters, expr)
				} else {
					errorFree = false
					matchedFilters = append(matchedFilters, expr)
				}
			}
		}
		innerID = input.Children[0]
	}
	if !builder.correlatedSetValueDomainSafe(innerID, nil) {
		return unsupported()
	}

	groups, aggregates := DeepCopyExprList(agg.GroupBy), DeepCopyExprList(agg.AggList)
	joinPreds := DeepCopyExprList(corrFilters)
	parameters := make([]*plan.Expr, 0, len(joinPreds)+len(groups)+len(aggregates))
	parameters = append(parameters, joinPreds...)
	parameters = append(parameters, groups...)
	parameters = append(parameters, aggregates...)
	for i, expr := range parameters {
		if expr == nil {
			return unsupported()
		}
		if hasCorrCol(expr) {
			err := visitPlanExprTree(expr, func(item *plan.Expr) error {
				if ref := item.GetCorr(); ref != nil && (ref.Depth != 1 || ctx.aggregateParameterType(ref.RelPos, ref.ColPos) == nil) {
					return moerr.NewNYI(builder.GetContext(), "correlated aggregate reference outside the outer scope")
				}
				return nil
			})
			if err != nil {
				return 0, nil, err
			}
			parameters[i], _ = decreaseDepth(expr)
		}
	}
	for _, expr := range aggregates {
		if !aggregateDomainSafe(expr) {
			return unsupported()
		}
		errorFree = errorFree && correlatedScalarDomainAggregateTotal(expr)
	}
	for _, key := range groups {
		if !correlatedScalarDomainRepeatableExpr(key) {
			return unsupported()
		}
		// A computed grouping key, like an aggregate argument, runs on
		// real matches only. Require exact demand if it can raise an error.
		if !correlatedSetExpressionSafe(key) {
			if !quantified {
				return unsupported()
			}
			errorFree = false
		}
	}
	// A grouped scalar can still raise ER_SUBQUERY_NO_1_ROW even when
	// every expression is total. It must not run for an undemanded tuple.
	if scalar && len(groups) != 0 {
		errorFree = false
	}
	if !canEvaluateAllRows && !errorFree {
		return unsupported()
	}
	columns, ok := correlatedScalarDomainColumns(parameters, ctx)
	if !ok {
		return unsupported()
	}
	outerInput := builder.aggregateDomainInput(outerID, ctx, nil)
	isWrite := builder.legacyDMLSource || builder.qry.StmtType != plan.Query_SELECT
	if builder.isForUpdate || isWrite && !scalar && !quantified {
		return unsupported()
	}
	outerTags, outerFilters, ok := builder.aggregateDomainFilters(outerInput, ctx, columns, subID, selective, errorFree, demand)
	if !ok || isWrite && !builder.aggregateWriteSourceSafe(outerInput, ctx) {
		return unsupported()
	}
	for _, col := range columns {
		// A binding from the nullable side of an outer join has the same
		// storage type, but its domain column can contain NULL.
		col.Typ.NotNullable = false
	}

	parameterKey, err := BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFullFunctionName, DeepCopyExprList(columns))
	if err != nil {
		return 0, nil, err
	}
	outerKeyArgs := make([]*plan.Expr, len(columns))
	for i, col := range columns {
		ref := col.GetCorr()
		outerKeyArgs[i] = GetColExpr(col.Typ, ref.RelPos, ref.ColPos)
	}
	outerKey, err := BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFullFunctionName, outerKeyArgs)
	if err != nil {
		return 0, nil, err
	}
	// serial_full encodes NULL as a component value, so ordinary equality
	// over these non-NULL byte keys is a NULL-preserving tuple match.
	parameterKey.Typ.NotNullable, outerKey.Typ.NotNullable = true, true
	domainID, domainKey, mapping := builder.copyCorrelatedSetValueDomain(outerInput, ctx, outerFilters, columns, parameterKey)
	innerTags := make(map[int32]int32)
	innerID = builder.copyCorrelatedSetInput(innerID, ctx, innerTags)
	if len(localFilters) != 0 {
		localFilters = DeepCopyExprList(localFilters)
		for _, expr := range localFilters {
			remapCorrelatedSetDomainExpr(expr, innerTags)
		}
		innerID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_FILTER, Children: []int32{innerID}, FilterList: localFilters,
		}, ctx)
	}
	for _, expr := range parameters {
		if !remapCorrelatedScalarDomainPredicate(expr, outerTags, mapping) {
			return 0, nil, moerr.NewInternalError(builder.GetContext(), "missing parameter in correlated aggregate domain")
		}
		remapCorrelatedSetDomainExpr(expr, innerTags)
	}
	if len(joinPreds) == 0 {
		joinPreds = []*plan.Expr{DeepCopyExpr(constTrue)}
	}
	for i, pred := range joinPreds {
		fn := pred.GetF()
		if !IsEqualFunc(fn.GetFunc().GetObj()) || len(fn.GetArgs()) != 2 {
			continue
		}
		typ := types.T(fn.Args[0].Typ.Id)
		if typ.IsFloat() || typ == types.T_json {
			// Hash keys can match equal NaN encodings and miss numerically
			// equal JSON values with distinct encodings. Use SQL equality.
			joinPreds[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*plan.Expr{pred})
			if err != nil {
				return 0, nil, err
			}
		}
	}
	// The aggregate must see real rows only. A synthetic NULL-extended
	// row would make COUNT(*) and even MIN(1) wrong on empty input.
	matches := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{innerID, domainID},
		OnList: joinPreds, SpillMem: builder.joinSpillMem,
	}, ctx)
	if len(matchedFilters) != 0 {
		filters := DeepCopyExprList(matchedFilters)
		for _, expr := range filters {
			remapCorrelatedSetDomainExpr(expr, innerTags)
		}
		matches = builder.appendRowBoundFilter(ctx, matches, filters, nil)
	}
	aggregate := DeepCopyNode(agg)
	aggregate.Children = []int32{matches}
	aggregate.GroupBy = append(groups, domainKey)
	keyPos := int32(len(groups))
	if len(aggregate.GroupingFlag) != 0 {
		aggregate.GroupingFlag = append(aggregate.GroupingFlag, true)
	}
	if len(aggregate.GroupByHashKey) != 0 {
		aggregate.GroupByHashKey = append(aggregate.GroupByHashKey, keyPos)
	}
	aggregate.AggList = aggregates
	tags := make(map[int32]int32, len(wrappers)+2)
	for i, oldTag := range aggregate.BindingTags {
		tag := builder.genNewBindTag()
		aggregate.BindingTags[i], tags[oldTag] = tag, tag
	}
	right := builder.appendNode(aggregate, ctx)
	key := GetColExpr(domainKey.Typ, aggregate.BindingTags[0], keyPos)
	// A direct scalar result can restore its empty value on the final
	// join, avoiding a second domain scan and a join to complete groups.
	var direct *plan.ColRef
	if scalar && len(groups) == 0 && len(wrappers) == 1 && page == nil &&
		len(project.FilterList) == 0 && len(project.OrderBy) == 0 {
		if col := project.ProjectList[0].GetCol(); col != nil && col.RelPos == agg.BindingTags[1] &&
			col.ColPos >= 0 && int(col.ColPos) < len(aggregates) {
			direct = col
			wrappers = nil
		}
	}
	if len(groups) == 0 && direct == nil {
		// Complete the implicit group before replaying its HAVING filter.
		right, key, err = builder.completeCorrelatedSetAggregate(right, key, func() (int32, *plan.Expr) {
			id, key, _ := builder.copyCorrelatedSetValueDomain(outerInput, ctx, outerFilters, columns, parameterKey)
			return id, key
		}, ctx)
		if err != nil {
			return 0, nil, err
		}
	}

	for i := len(wrappers) - 1; i >= 0; i-- {
		wrapper := wrappers[i]
		node := DeepCopyNode(wrapper)
		node.Children[0] = right
		node.Limit, node.Offset = nil, nil
		for _, list := range [][]*plan.Expr{node.ProjectList, node.FilterList} {
			for _, expr := range list {
				remapCorrelatedSetDomainExpr(expr, tags)
			}
		}
		for _, order := range node.OrderBy {
			remapCorrelatedSetDomainExpr(order.Expr, tags)
		}
		order := node.OrderBy
		if node.NodeType == plan.Node_PROJECT {
			tag := builder.genNewBindTag()
			tags[wrapper.BindingTags[0]], node.BindingTags[0] = tag, tag
			// DISTINCT above this projection deduplicates within each tuple.
			node.ProjectList = append(node.ProjectList, key)
			key = GetColExpr(key.Typ, tag, int32(len(node.ProjectList)-1))
		}
		if node.NodeType != plan.Node_SORT || wrapper != page {
			right = builder.appendNode(node, ctx)
		}
		if wrapper == page {
			right, err = builder.paginateExistsAggregateDomain(right, ctx, key, order, limit, offset, page.Limit != nil)
			if err != nil {
				return 0, nil, err
			}
		}
	}
	match, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{outerKey, key})
	if err != nil {
		return 0, nil, err
	}
	if quantified {
		subCtx := builder.ctxByNode[subID]
		resultTag, ok := tags[subCtx.rootTag()]
		if !ok {
			return unsupported()
		}
		pred, err := builder.quantifiedMarkPredicate(subquery, subCtx)
		if err != nil {
			return 0, nil, err
		}
		if subCtx.aggregateInputRebound {
			pred, err = builder.argumentMarkPredicate(pred, selective)
			if err != nil {
				return 0, nil, err
			}
		}
		replaceColRefTag(pred, subCtx.rootTag(), resultTag)
		negate := kind == plan.SubqueryRef_NOT_IN || kind == plan.SubqueryRef_ALL
		return builder.insertMarkJoin(outerID, right, []*plan.Expr{match}, pred, negate, ctx)
	}
	if !scalar {
		return builder.insertMarkJoin(outerID, right, []*plan.Expr{match}, nil, kind == plan.SubqueryRef_NOT_EXISTS, ctx)
	}
	root := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{outerID, right},
		OnList: []*plan.Expr{match}, SpillMem: builder.joinSpillMem,
	}, ctx)
	if direct != nil {
		fn := aggregates[direct.ColPos]
		value := GetColExpr(fn.Typ, aggregate.BindingTags[1], direct.ColPos)
		value.Typ.NotNullable = false
		result, err := builder.restoreAggregateEmptyResult(value, fn, fn.GetF().Func.ObjName)
		return root, result, err
	}
	result := GetColExpr(project.ProjectList[0].Typ, tags[project.BindingTags[0]], 0)
	result.Typ.NotNullable = false
	return root, result, nil
}

func existsAggregateWrapperSafeExceptFilters(node *plan.Node) bool {
	return !node.NotCacheable && !node.IsEnd && !node.RollupFilter && node.RankOption == nil &&
		len(node.OnList) == 0 && len(node.BlockFilterList) == 0 && len(node.SourceStep) == 0 &&
		len(node.LockTargets) == 0 && len(node.WinSpecList) == 0
}

// A wrapper must be safe to replay per parameter tuple. Only a total
// wrapper can also run on tuples that the outer query might skip.
func (builder *QueryBuilder) aggregateDomainWrapperSafety(node *plan.Node) (safe, total bool) {
	if !existsAggregateWrapperSafeExceptFilters(node) {
		return false, false
	}
	if node.NodeType == plan.Node_JOIN {
		// A flattened scalar adds one independent right input. Keep that
		// subtree and its tags intact while rebuilding the left child.
		if len(node.Children) != 2 || node.IsRightJoin || len(node.BindingTags) != 0 ||
			len(node.FilterList) != 0 || len(node.ProjectList) != 0 || len(node.OrderBy) != 0 ||
			node.Limit != nil || node.Offset != nil {
			return false, false
		}
		right := node.Children[1]
		ctx := builder.ctxByNode[right]
		if ctx == nil || ctx.isCorrelated || builder.subtreeContains(right, existsAggregateNodeHasCorrelation) {
			return false, false
		}
		if node.JoinType == plan.Node_SINGLE {
			// Multiple rows must still raise a cardinality error on demand.
			return true, false
		}
		if node.JoinType != plan.Node_LEFT || !ctx.hasSingleRow {
			return false, false
		}
		return true, builder.scalarAggregatePlanTotal(right, nil)
	}

	if len(node.Children) != 1 {
		return false, false
	}
	switch node.NodeType {
	case plan.Node_FILTER, plan.Node_SORT, plan.Node_DISTINCT:
		if len(node.BindingTags) != 0 {
			return false, false
		}
	case plan.Node_PROJECT:
		if len(node.BindingTags) != 1 {
			return false, false
		}
	default:
		return false, false
	}
	safe = existsAggregateWrapperExpressionsSafe(node, func(expr *plan.Expr) bool {
		return correlatedScalarDomainRepeatableExpr(expr) && !hasCorrCol(expr)
	})
	return safe, safe && existsAggregateWrapperErrorFree(node)
}

func existsAggregateWrapperErrorFree(node *plan.Node) bool {
	return existsAggregateWrapperExpressionsSafe(node, existsAggregateExprErrorFree)
}

func existsAggregateExprErrorFree(expr *plan.Expr) bool {
	if correlatedSetExpressionSafe(expr) {
		return true
	}
	fn := expr.GetF()
	if fn.GetFunc() == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	if id == function.RANDOM {
		// Unseeded RAND is volatile and cannot raise a data-dependent error.
		return len(fn.Args) == 0
	}
	if id == function.CAST && len(fn.Args) == 2 && fn.Args[0].GetLit() != nil && fn.Args[1].GetT() != nil {
		// Binding LIKE and comparisons with RAND can widen their literals.
		source, target := makeTypeByPlan2Expr(fn.Args[0]), makeTypeByPlan2Expr(expr)
		return (source.Oid.IsInteger() && target.Oid == types.T_float64 && target.Width == 0 ||
			source.Oid == target.Oid && source.Oid.IsMySQLString() && source.Charset == target.Charset) &&
			checkNoNeedCast(source, target, fn.Args[0])
	}
	like := id == function.LIKE || id == function.ILIKE
	if !like && !paginationBooleanOperator(fn.Func.ObjName) {
		return false
	}
	for _, arg := range fn.Args {
		if !existsAggregateExprErrorFree(arg) {
			return false
		}
	}
	return !like || len(fn.Args) == 2 || len(fn.Args) == 3 && existsAggregateLikeEscapeSafe(fn.Args)
}

func existsAggregateLikeEscapeSafe(args []*plan.Expr) bool {
	escape := args[2]
	// Argument safety has already proved any string CAST is a widening cast.
	// Fixed-width BINARY can pad the literal, changing the escape length.
	if cast := escape.GetF(); cast.GetFunc().GetObjName() == "cast" &&
		types.T(escape.Typ.Id).IsMySQLString() && types.T(escape.Typ.Id) != types.T_binary {
		escape = cast.Args[0]
	}
	lit := escape.GetLit()
	value := lit.GetSval()
	if lit.GetIsnull() || len(value) == 1 && utf8.ValidString(value) {
		return true
	}
	// Empty escapes can fail under NO_BACKSLASH_ESCAPES. Multibyte escapes
	// require text mode, which a binary parameter or literal can override.
	charset := makeTypeByPlan2Expr(args[0]).Charset
	if charset == types.CharsetBinary || !utf8.ValidString(value) || utf8.RuneCountInString(value) != 1 {
		return false
	}
	if charset == types.CharsetUTF8 {
		for _, arg := range args {
			literal := arg.GetLit()
			if literal.GetIsBin() || literal.GetRuntimeParameterKind() == uint32(vector.PrepareParamBinaryString) || containsDynamicParam(arg) {
				return false
			}
		}
	}
	return true
}

func existsAggregateWrapperExpressionsSafe(node *plan.Node, safe func(*plan.Expr) bool) bool {
	for _, list := range [][]*plan.Expr{node.ProjectList, node.FilterList, node.BlockFilterList} {
		for _, expr := range list {
			if !safe(expr) {
				return false
			}
		}
	}
	for _, order := range node.OrderBy {
		if order == nil || !safe(order.Expr) {
			return false
		}
	}
	return true
}

func existsAggregateExactEquality(expr *plan.Expr) bool {
	// The inner operand must be a bare column and both operands must have
	// compatible key encodings. A mixed comparison such as JSON versus a
	// scalar cannot prove that all matches share one original grouping key.
	if !correlatedSetEquality(expr) {
		return false
	}
	fn := expr.GetF()
	if fn.Func.ObjName == "istrue" {
		fn = fn.Args[0].GetF()
	}
	return exactHashJoinEquality(fn.Args[0], fn.Args[1])
}

func (builder *QueryBuilder) paginateExistsAggregateDomain(
	input int32, ctx *BindContext, key *plan.Expr, order []*plan.OrderBySpec, limit, offset uint64, hasLimit bool,
) (int32, error) {
	window, row, err := builder.appendPaginationWindow(input, ctx, []*plan.Expr{key}, order, "row_number", nil)
	if err != nil {
		return 0, err
	}
	node := builder.qry.Nodes[window]
	addBound := func(op string, bound uint64) error {
		filter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), op,
			[]*plan.Expr{DeepCopyExpr(row), makePlan2Int64ConstExprWithType(int64(bound))})
		if err == nil {
			node.FilterList = append(node.FilterList, filter)
		}
		return err
	}
	if offset != 0 {
		if err := addBound(">", offset); err != nil {
			return 0, err
		}
	}
	if hasLimit {
		if err := addBound("<=", offset+limit); err != nil {
			return 0, err
		}
	}
	return window, nil
}
