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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Keep syntax that the aggregate binder can erase, especially DISTINCT.
func (ctx *BindContext) recordGroupedAnyValueHaving(group *tree.GroupByClause, having *tree.Where) {
	if group == nil || group.Rollup || group.Cube || group.GroupingSets || having == nil ||
		having.RollupHaving || ctx.isDistinct || ctx.isGroupingSet || ctx.groupingFuncAllowed ||
		ctx.timeTag > 0 || len(ctx.windows) != 0 || len(ctx.groups) != 1 || len(ctx.aggregates) != 1 ||
		len(group.GroupByExprsList) != 1 || len(group.GroupByExprsList[0]) != 1 {
		return
	}
	if _, ok := unwrapParenExpr(group.GroupByExprsList[0][0]).(*tree.UnresolvedName); !ok {
		return
	}
	comparison, ok := unwrapParenExpr(having.Expr).(*tree.ComparisonExpr)
	if !ok || comparison.Op != tree.GREAT_THAN || !plainHavingThreshold(unwrapParenExpr(comparison.Right)) {
		return
	}
	call, ok := unwrapParenExpr(comparison.Left).(*tree.FuncExpr)
	if !ok || call.FuncName == nil || call.FuncName.Compare() != "any_value" ||
		call.Type == tree.FUNC_TYPE_DISTINCT || call.WindowSpec != nil || call.WithinGroup ||
		len(call.OrderBy) != 0 || len(call.Exprs) != 1 {
		return
	}
	_, ctx.groupedAnyValueHaving = unwrapParenExpr(call.Exprs[0]).(*tree.UnresolvedName)
}

// In an ordinary group, every row has the same signed BIGINT key. ANY_VALUE
// of that key equals it even for the NULL group, so the existing group-key
// predicate pushdown can accept or reject every row in the group together.
func (builder *QueryBuilder) rewriteGroupedAnyValueHaving(rootID int32) {
	if len(builder.qry.Steps) != 1 || len(builder.cteRefs) != 0 ||
		builder.isForUpdate || builder.sqlCalcFoundRows {
		return
	}
	project := builder.groupedAnyValueProject(rootID)
	if project == nil || !isZeroOffsetWindowProjection(project) || !plainUnboundedInputNode(project) {
		return
	}
	having := builder.qry.Nodes[project.Children[0]]
	if having.NodeType != plan.Node_FILTER || len(having.Children) != 1 ||
		having.Children[0] >= having.NodeId || len(having.FilterList) != 1 ||
		having.RollupFilter || having.FilterIsBarrier || having.RankOption != nil ||
		len(having.BindingTags) != 0 || len(having.LockTargets) != 0 || !scalarAggPlainNode(having) {
		return
	}
	ctx := builder.ctxByNode[having.NodeId]
	if ctx == nil || !ctx.groupedAnyValueHaving || builder.ctxByNode[project.NodeId] != ctx ||
		len(ctx.projects) != 1 || len(ctx.projectByAst) != 1 {
		return
	}
	agg := builder.qry.Nodes[having.Children[0]]
	if agg.NodeType != plan.Node_AGG || !isUnboundedWindowIdentityEdge(agg) ||
		!plainUnboundedInputNode(agg) || !scalarAggPlainNode(agg) ||
		builder.ctxByNode[agg.NodeId] != ctx || len(agg.BindingTags) != 2 ||
		agg.BindingTags[0] != ctx.groupTag || agg.BindingTags[1] != ctx.aggregateTag ||
		len(agg.GroupBy) != 1 || len(agg.AggList) != 1 ||
		hasInactiveGroupingColumn(agg.GroupingFlag) || agg.RollupFilter ||
		len(agg.GroupByHashKey) != 0 || len(agg.PhysicalEqualityKeyList) != 0 ||
		!groupedCountSlot(project.ProjectList[0], ctx.groupTag) {
		return
	}
	scan := builder.qry.Nodes[agg.Children[0]]
	if !builder.isPlainOrdinaryScan(scan.NodeId, ctx) || scan.IndexSearchScan != nil {
		return
	}
	key := agg.GroupBy[0]
	column := zeroOffsetStoredBigInt(key, scan)
	anyValue := agg.AggList[0].GetF()
	if column == nil || key.PreparedNumeric != nil ||
		!sameGroupedAnyValueDomain(column.Typ, key.Typ) || column.Typ.NotNullable != key.Typ.NotNullable ||
		!sameGroupedAnyValueDomain(key.Typ, project.ProjectList[0].Typ) ||
		!sameGroupedAnyValueDomain(key.Typ, agg.AggList[0].Typ) ||
		!isPlainGroupedAnyValueCall(anyValue, function.ANY_VALUE, 1) {
		return
	}
	arg := anyValue.Args[0]
	if !groupedAnyValueSameKey(key, arg) {
		return
	}
	// Removing the last aggregate would let singleton-group elimination
	// expose the stored column and its key metadata through the projection.
	for _, unique := range sqlEqualityCompatibleScanUniqueKeys(scan.TableDef) {
		if len(unique.columnPositions) == 1 && unique.columnPositions[0] == key.GetCol().ColPos {
			return
		}
	}
	predicate := having.FilterList[0]
	cmp := predicate.GetF()
	if predicate.Typ.Id != int32(types.T_bool) || !isPlainGroupedAnyValueCall(cmp, function.GREAT_THAN, 2) ||
		!groupedCountSlot(cmp.Args[0], ctx.aggregateTag) ||
		!sameGroupedAnyValueDomain(key.Typ, cmp.Args[0].Typ) ||
		!plainGroupedAnyValueThreshold(cmp.Args[1]) ||
		!comparisonEvaluationIsTotal(function.GREAT_THAN, cmp.Args[0].Typ, cmp.Args[1].Typ) ||
		builder.filterPushdownBarrier(predicate) {
		return
	}

	replacement := DeepCopyExpr(predicate)
	replacement.GetF().Args[0] = DeepCopyExpr(project.ProjectList[0])
	having.FilterList[0] = replacement
	agg.AggList = nil
	ctx.aggregates = nil
	clear(ctx.aggregateByAst)
	delete(builder.nameByColRef, [2]int32{ctx.aggregateTag, 0})
}

// Find the sole inner projection. The optional outer stages can only see
// that projection's slot, never the inner aggregate slot being removed.
func (builder *QueryBuilder) groupedAnyValueProject(rootID int32) *plan.Node {
	root := builder.qry.Nodes[rootID]
	if root.NodeType != plan.Node_PROJECT || !isUnboundedWindowIdentityEdge(root) ||
		!plainUnboundedInputNode(root) || len(root.BindingTags) != 1 {
		return nil
	}
	child := builder.qry.Nodes[root.Children[0]]
	switch child.NodeType {
	case plan.Node_FILTER:
		return root
	case plan.Node_SORT:
		if !isZeroOffsetWindowProjection(root) || !isUnboundedWindowIdentityEdge(child) ||
			len(child.ProjectList) != 0 || len(child.OrderBy) != 1 {
			return nil
		}
		project := builder.qry.Nodes[child.Children[0]]
		if referencesWindowIdentitySlot(root.ProjectList[0], project, 0) &&
			referencesWindowIdentitySlot(child.OrderBy[0].Expr, project, 0) {
			return project
		}
	case plan.Node_AGG:
		if !isUnboundedWindowIdentityEdge(child) || !plainUnboundedInputNode(child) ||
			!scalarAggPlainNode(child) || len(child.BindingTags) != 2 ||
			len(child.GroupBy) != 0 || len(child.GroupingFlag) != 0 ||
			len(child.AggList) == 0 || len(root.ProjectList) == 0 {
			return nil
		}
		project := builder.qry.Nodes[child.Children[0]]
		for _, aggregate := range child.AggList {
			if !groupedAnyValueOuterAggregate(aggregate, project) {
				return nil
			}
		}
		for _, expr := range root.ProjectList {
			if !groupedAnyValueOuterResult(expr, child.BindingTags[1], len(child.AggList)) {
				return nil
			}
		}
		return project
	}
	return nil
}

func groupedAnyValueOuterAggregate(expr *Expr, project *plan.Node) bool {
	if isPlainExistsStarCount(expr) {
		return true
	}
	fn := expr.GetF()
	return IsBuiltinFunction(fn, function.COUNT, function.SUM) && len(fn.Args) == 1 &&
		fn.AggConfig == nil && uint64(fn.Func.Obj)&function.Distinct == 0 &&
		referencesWindowIdentitySlot(fn.Args[0], project, 0)
}

func groupedAnyValueOuterResult(expr *Expr, tag int32, slots int) bool {
	if existsLocalColumn(expr, tag) {
		pos := expr.GetCol().ColPos
		return pos >= 0 && int(pos) < slots
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil && expr.PreparedNumeric == nil
	}
	fn := expr.GetF()
	if expr.PreparedNumeric != nil {
		return false
	}
	if IsBuiltinFunction(fn, function.CAST) {
		return len(fn.Args) == 2 && fn.Args[1].GetT() != nil &&
			groupedAnyValueOuterResult(fn.Args[0], tag, slots)
	}
	if !IsBuiltinFunction(fn, function.COALESCE) {
		return false
	}
	for _, arg := range fn.Args {
		if !groupedAnyValueOuterResult(arg, tag, slots) {
			return false
		}
	}
	return true
}

func isPlainGroupedAnyValueCall(fn *plan.Function, id int32, args int) bool {
	if !IsBuiltinFunction(fn, id) || len(fn.Args) != args ||
		fn.AggConfig != nil || uint64(fn.Func.Obj)&function.Distinct != 0 {
		return false
	}
	_, overload := function.DecodeOverloadID(fn.Func.Obj)
	return overload == 0
}

func groupedAnyValueSameKey(key, arg *Expr) bool {
	col := arg.GetCol()
	ref := key.GetCol()
	return col != nil && col.RelPos == ref.RelPos && col.ColPos == ref.ColPos &&
		arg.PreparedNumeric == nil && sameGroupedAnyValueDomain(key.Typ, arg.Typ) &&
		key.Typ.NotNullable == arg.Typ.NotNullable
}

func sameGroupedAnyValueDomain(left, right Type) bool {
	return left.Id == int32(types.T_int64) && left.Id == right.Id &&
		left.Width == right.Width && left.Scale == right.Scale
}

func plainGroupedAnyValueThreshold(expr *Expr) bool {
	if expr.Typ.Id != int32(types.T_int64) || expr.PreparedNumeric != nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil
	}
	return expr.GetP() != nil
}
