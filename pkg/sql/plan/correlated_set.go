// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func correlationSetOp(t plan.Node_NodeType) bool {
	switch t {
	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS:
		return true
	default:
		return false
	}
}

// EXISTS distributes over UNION. Lower each row-preserving operand to a mark
// join so a match does not materialize every qualifying inner row. Grouping,
// pagination, and set operations that depend on values use their own paths.
func (builder *QueryBuilder) flattenCorrelatedUnionExists(outerID, subID int32, kind plan.SubqueryRef_Type, ctx *BindContext) (int32, *Expr, error) {
	if kind != plan.SubqueryRef_EXISTS && kind != plan.SubqueryRef_NOT_EXISTS {
		return 0, nil, nil
	}
	var inputs []int32
	foundUnion := false
	nonEquality := false
	scanSafe := func(node *plan.Node) bool {
		if !correlatedSetScan(node) {
			return false
		}
		for _, filters := range [][]*Expr{node.FilterList, node.BlockFilterList} {
			for _, expr := range filters {
				if hasCorrCol(expr) || !paginationExpressionSafeWithLiteralCasts(expr, true) {
					return false
				}
			}
		}
		return true
	}
	var collect func(int32) bool
	collect = func(id int32) bool {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 || node.RankOption != nil ||
			node.NotCacheable || len(node.SourceStep) != 0 {
			return false
		}
		for _, expr := range node.ProjectList {
			if hasCorrCol(expr) || !repeatableUnionExpr(expr) ||
				(mysqlSpecialDisplayColumn(expr) == nil && !paginationExpressionSafeWithLiteralCasts(expr, true)) {
				return false
			}
		}
		switch node.NodeType {
		case plan.Node_UNION, plan.Node_UNION_ALL:
			if len(node.Children) != 2 {
				return false
			}
			foundUnion = true
			first := len(inputs)
			if !collect(node.Children[0]) {
				return false
			}
			middle := len(inputs)
			if !collect(node.Children[1]) {
				return false
			}
			if middle == first+1 && len(inputs) == middle+1 &&
				builder.sameUnionExistenceInput(inputs[first], inputs[middle]) {
				inputs = inputs[:middle]
			}
		case plan.Node_PROJECT, plan.Node_DISTINCT:
			return len(node.Children) == 1 && collect(node.Children[0])
		case plan.Node_FILTER:
			if len(node.Children) != 1 || !scanSafe(builder.qry.Nodes[node.Children[0]]) {
				return false
			}
			for _, expr := range node.FilterList {
				if !paginationExpressionSafeWithLiteralCasts(expr, true) || !allCorrColsAtDepthOne(expr) {
					return false
				}
				nonEquality = nonEquality || (hasCorrCol(expr) && !correlatedSetEquality(expr))
			}
			inputs = append(inputs, id)
		case plan.Node_TABLE_SCAN:
			if !scanSafe(node) {
				return false
			}
			inputs = append(inputs, id)
		default:
			return false
		}
		return true
	}
	if !collect(subID) || !foundUnion || !nonEquality {
		return 0, nil, nil
	}
	marks := make([]*Expr, 0, len(inputs))
	for _, id := range inputs {
		inner, preds, err := builder.pullupCorrelatedPredicates(id, ctx, kind, false, nil, -1, -1)
		if err != nil {
			return 0, nil, err
		}
		_, joinPreds := decreaseDepthAndDispatch(preds)
		if len(joinPreds) == 0 {
			joinPreds = []*Expr{constTrue}
		}
		var mark *Expr
		outerID, mark, err = builder.insertMarkJoin(outerID, inner, joinPreds, nil, false, ctx)
		if err != nil {
			return 0, nil, err
		}
		marks = append(marks, mark)
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "or", marks)
	if err == nil && kind == plan.SubqueryRef_NOT_EXISTS {
		result, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return outerID, result, err
}

func (builder *QueryBuilder) sameUnionExistenceInput(left, right int32) bool {
	l, leftOK := builder.collectPlanIdentity(left, false)
	r, rightOK := builder.collectPlanIdentity(right, false)
	if !leftOK || !rightOK {
		return false
	}
	leftNodes, leftOK := l.normalize(true)
	rightNodes, rightOK := r.normalize(true)
	return leftOK && rightOK && equalPlanIdentities(leftNodes, rightNodes)
}

// A non-equality predicate can select several inner keys for one outer row.
// Deduplicating on the inner key before filtering would count those keys as
// separate scalar results. Join each set operand to the outer row domain
// before its DISTINCT or GROUP BY, and carry the row identity in the set key.
func (builder *QueryBuilder) partitionCorrelatedSet(outerID, subID int32, ctx *BindContext) (*plan.Expr, error) {
	outerKey := builder.paginationOuterIdentity(outerID)
	if outerKey == nil {
		return nil, nil
	}
	ref := outerKey.GetCol()
	scanID, ok := builder.tag2NodeID[ref.RelPos]
	if !ok {
		return nil, nil
	}
	outerScan := builder.qry.Nodes[scanID]
	if !correlatedSetScan(outerScan) || outerScan.BindingTags[0] != ref.RelPos {
		return nil, nil
	}
	var outerFilters []*Expr
	for id := outerID; id != outerScan.NodeId; {
		node := builder.qry.Nodes[id]
		if node.NodeType != plan.Node_FILTER || len(node.Children) != 1 ||
			node.Limit != nil || node.Offset != nil || node.NotCacheable {
			return nil, nil
		}
		outerFilters = append(outerFilters, node.FilterList...)
		id = node.Children[0]
	}
	outerTags := map[int32]bool{ref.RelPos: true}
	for _, filters := range [][]*Expr{outerFilters, outerScan.FilterList, outerScan.BlockFilterList} {
		for _, filter := range filters {
			if !paginationExpressionSafeWithLiteralCasts(filter, true) || !containsOnlyTags(filter, outerTags) || hasCorrCol(filter) {
				return nil, nil
			}
		}
	}

	// Spectator outer rows may be visited before this subquery's result is
	// demanded. Admit only total deterministic expressions and filters whose
	// outer references can be bound on the input side of the original filter.
	needsPartitioning := false
	var check func(int32, bool) bool
	check = func(id int32, inSet bool) bool {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) > 0 ||
			node.RankOption != nil || node.NotCacheable || len(node.SourceStep) > 0 {
			return false
		}
		set := correlationSetOp(node.NodeType)
		switch {
		case set:
			if len(node.Children) != 2 || len(node.BindingTags) != 1 {
				return false
			}
		case node.NodeType == plan.Node_TABLE_SCAN:
			if !correlatedSetScan(node) {
				return false
			}
		case node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_FILTER || node.NodeType == plan.Node_DISTINCT:
			if len(node.Children) != 1 {
				return false
			}
		case node.NodeType == plan.Node_AGG:
			if len(node.Children) != 1 || len(node.GroupBy) == 0 || slices.Contains(node.GroupingFlag, false) {
				return false
			}
			for _, agg := range node.AggList {
				if !paginationAggregateSafe(agg) || hasCorrCol(agg) {
					return false
				}
			}
		default:
			return false
		}
		for _, exprs := range [][]*Expr{node.ProjectList, node.GroupBy, node.BlockFilterList} {
			for _, expr := range exprs {
				if hasCorrCol(expr) || (mysqlSpecialDisplayColumn(expr) == nil && !paginationExpressionSafeWithLiteralCasts(expr, true)) {
					return false
				}
			}
		}
		for _, filter := range node.FilterList {
			if !paginationExpressionSafeWithLiteralCasts(filter, true) {
				return false
			}
			if !hasCorrCol(filter) {
				continue
			}
			if node.NodeType != plan.Node_FILTER || !inSet ||
				builder.qry.Nodes[node.Children[0]].NodeType != plan.Node_TABLE_SCAN {
				return false
			}
			compatible := true
			_ = visitPlanExprTree(filter, func(expr *Expr) error {
				if c := expr.GetCorr(); c != nil && (c.Depth != 1 || c.RelPos != ref.RelPos) {
					compatible = false
				}
				return nil
			})
			if !compatible {
				return false
			}
			needsPartitioning = needsPartitioning || !correlatedSetEquality(filter)
		}
		for _, child := range node.Children {
			if !check(child, inSet || set) {
				return false
			}
		}
		return true
	}
	if !check(subID, false) || !needsPartitioning {
		return nil, nil
	}

	for _, filter := range splitPlanConjunctions(ctx.whereFilters) {
		if containsTag(filter, ref.RelPos) && containsOnlyTags(filter, outerTags) &&
			!hasCorrCol(filter) && paginationExpressionSafeWithLiteralCasts(filter, true) {
			outerFilters = append(outerFilters, filter)
		}
	}
	var partition func(int32) (int32, *Expr)
	partition = func(id int32) (int32, *Expr) {
		node := builder.qry.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN {
			scan := DeepCopyNode(outerScan)
			scan.ScanSnapshot = DeepCopySnapshot(outerScan.ScanSnapshot)
			scan.FilterList = append(scan.FilterList, DeepCopyExprList(outerFilters)...)
			builder.rebindScanNode(scan)
			source := builder.appendNode(scan, ctx)
			join := builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				JoinType: plan.Node_INNER,
				Children: []int32{id, source},
				SpillMem: builder.joinSpillMem,
			}, ctx)
			return join, GetColExpr(outerKey.Typ, scan.BindingTags[0], ref.ColPos)
		}
		left, key := partition(node.Children[0])
		node.Children[0] = left
		switch node.NodeType {
		case plan.Node_FILTER:
			for _, filter := range node.FilterList {
				_ = visitPlanExprTree(filter, func(expr *Expr) error {
					if c := expr.GetCorr(); c != nil {
						expr.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: key.GetCol().RelPos, ColPos: c.ColPos}}
					}
					return nil
				})
			}
		case plan.Node_AGG:
			key = builder.pullupThroughAgg(ctx, node, node.BindingTags[0], key)
		case plan.Node_PROJECT:
			key = builder.pullupThroughProj(ctx, node, node.BindingTags[0], key)
		default:
			if correlationSetOp(node.NodeType) {
				node.Children[1], _ = partition(node.Children[1])
				key = builder.pullupThroughProj(ctx, node, node.BindingTags[0], key)
			}
		}
		return id, key
	}
	_, key := partition(subID)
	outerKey.Expr = &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: ref.RelPos, ColPos: ref.ColPos, Depth: 1}}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{outerKey, key})
}

func correlatedSetScan(node *plan.Node) bool {
	return node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil &&
		node.TableDef.TableType == catalog.SystemOrdinaryRel &&
		!node.TableDef.IsTemporary && !node.TableDef.IsDynamic && node.TableDef.ViewSql == nil &&
		len(node.Children) == 0 && len(node.BindingTags) == 1 && !node.NotCacheable &&
		node.Limit == nil && node.Offset == nil && len(node.OrderBy) == 0 && node.RankOption == nil
}
