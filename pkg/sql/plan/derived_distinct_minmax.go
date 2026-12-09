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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// rewriteDerivedScalarExtrema removes a derived grouping stage when its scalar
// extremum consumer can compute the same result directly from the input.
func (builder *QueryBuilder) rewriteDerivedScalarExtrema(rootID int32, step int) bool {
	if builder.qry == nil || rootID < 0 || int(rootID) >= len(builder.qry.Nodes) {
		return false
	}

	roots := builder.qry.Steps
	if len(roots) == 0 {
		roots = []int32{rootID}
	} else if step >= 0 && step < len(roots) && roots[step] != rootID {
		// Earlier rewrites can replace the current root before Steps is updated.
		roots = slices.Clone(roots)
		roots[step] = rootID
	}
	consumers := builder.nodeUseCounts(roots)

	changed := builder.collapseDerivedBigintMax(rootID, consumers)
	visited := make(map[int32]bool)
	var visit func(int32)
	visit = func(nodeID int32) {
		if visited[nodeID] {
			return
		}
		visited[nodeID] = true

		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_AGG && len(node.Children) == 1 {
			distinctID := node.Children[0]
			distinct := builder.qry.Nodes[distinctID]
			if consumers[distinctID] == 1 && canRemoveDerivedDistinctBelowScalarMinMax(node, distinct) {
				// Duplicate multiplicity cannot affect MIN/MAX. Retain the
				// grouping expressions as a projection for ordinary inlining.
				// Aggregate group-result references (-1) are not valid below a
				// PROJECT. Publish the grouping expressions themselves instead.
				distinct.ProjectList = distinct.GroupBy
				distinct.NodeType = plan.Node_PROJECT
				if len(distinct.BindingTags) > 0 {
					// The first tag binds grouping outputs. Any second tag binds
					// aggregate results, which this grouping-only node does not have.
					distinct.BindingTags = distinct.BindingTags[:1]
				}
				distinct.GroupBy = nil
				distinct.AggList = nil
				distinct.GroupingFlag = nil
				distinct.GroupByHashKey = nil
				distinct.PhysicalEqualityKeyList = nil
				distinct.SpillMem = 0
				changed = true
			}
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	visit(rootID)
	return changed
}

func (builder *QueryBuilder) collapseDerivedBigintMax(rootID int32, consumers map[int32]int) bool {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.sqlCalcFoundRows {
		return false
	}
	project := builder.qry.Nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		len(project.ProjectList) != 1 || !plainUnboundedInputNode(project) {
		return false
	}
	outer := builder.qry.Nodes[project.Children[0]]
	if !builder.isPlainMaxStage(outer) || len(outer.GroupBy) != 0 || consumers[outer.NodeId] != 1 {
		return false
	}
	result := project.ProjectList[0]
	if !existsLocalColumn(result, outer.BindingTags[1]) || result.GetCol().ColPos != 0 {
		return false
	}
	inner := builder.qry.Nodes[outer.Children[0]]
	if !builder.isPlainMaxStage(inner) || len(inner.GroupBy) != 1 || consumers[inner.NodeId] != 1 {
		return false
	}
	innerOutput := builder.ctxByNode[inner.NodeId].projects[0]
	if !existsLocalColumn(innerOutput, inner.BindingTags[1]) || innerOutput.GetCol().ColPos != 0 {
		return false
	}
	outerFn := ordinaryBigintMax(outer.AggList[0])
	innerFn := ordinaryBigintMax(inner.AggList[0])
	if outerFn == nil || innerFn == nil || outerFn.Func.Obj != innerFn.Func.Obj ||
		!existsLocalColumn(outerFn.Args[0], inner.BindingTags[1]) || outerFn.Args[0].GetCol().ColPos != 0 {
		return false
	}
	scan := builder.qry.Nodes[inner.Children[0]]
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.Children) != 0 || len(scan.BindingTags) != 1 ||
		scan.ObjRef == nil || scan.ObjRef.SchemaName == catalog.MO_CATALOG || scan.TableDef == nil ||
		(scan.TableDef.TableType != "" && scan.TableDef.TableType != catalog.SystemOrdinaryRel) ||
		scan.ParentObjRef != nil || scan.IndexReaderParam != nil || scan.ClusterTable != nil ||
		scan.ExternScan != nil || len(scan.ViewPath) != 0 || len(scan.LockTargets) != 0 ||
		scan.RankOption != nil || !scalarAggPlainNode(scan) {
		return false
	}
	arg, key := innerFn.Args[0], inner.GroupBy[0]
	if !existsLocalColumn(arg, scan.BindingTags[0]) || !existsLocalColumn(key, scan.BindingTags[0]) ||
		!types.T(key.Typ.Id).IsInteger() {
		return false
	}

	// Nonempty groups partition the filtered input. The maximum of their
	// maxima is the same scalar maximum, including NULL for empty or all-NULL
	// input. Preserve the outer output binding and the original scan.
	maxExpr := DeepCopyExpr(outer.AggList[0])
	maxExpr.GetF().Args[0] = DeepCopyExpr(arg)
	outer.AggList[0] = maxExpr
	outer.Children[0] = inner.Children[0]
	return true
}

func (builder *QueryBuilder) isPlainMaxStage(node *plan.Node) bool {
	if node.NodeType != plan.Node_AGG || len(node.Children) != 1 || len(node.BindingTags) != 2 ||
		len(node.AggList) != 1 || hasInactiveGroupingColumn(node.GroupingFlag) ||
		len(node.GroupByHashKey) != 0 || len(node.PhysicalEqualityKeyList) != 0 ||
		node.RollupFilter || !plainUnboundedInputNode(node) || !scalarAggPlainNode(node) ||
		node.NodeId < 0 || int(node.NodeId) >= len(builder.ctxByNode) {
		return false
	}
	ctx := builder.ctxByNode[node.NodeId]
	if ctx == nil || len(ctx.projects) != 1 || len(ctx.projectByAst) != 1 ||
		ctx.hasHaving || ctx.isDistinct || ctx.groupingFuncAllowed || ctx.isGroupingSet ||
		ctx.timeTag > 0 || len(ctx.windows) != 0 {
		return false
	}
	// The aggregate binder drops the DISTINCT bit for MAX. Check the original
	// projection expression to keep explicit DISTINCT outside this rule.
	call, ok := unwrapParenExpr(ctx.projectByAst[0].ast).(*tree.FuncExpr)
	return ok && call.Type != tree.FUNC_TYPE_DISTINCT
}

func ordinaryBigintMax(expr *plan.Expr) *plan.Function {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 || fn.Func.ObjName != "max" ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || len(fn.AggConfig) != 0 || fn.AggConfigType != 0 ||
		expr.Typ.Id != int32(types.T_int64) || fn.Args[0].GetTyp().Id != int32(types.T_int64) {
		return nil
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	if id != function.MAX {
		return nil
	}
	return fn
}

func canRemoveDerivedDistinctBelowScalarMinMax(agg, distinct *plan.Node) bool {
	if agg.NodeType != plan.Node_AGG || len(agg.Children) != 1 ||
		len(agg.GroupBy) != 0 || len(agg.AggList) == 0 ||
		len(agg.FilterList) != 0 || len(agg.GroupingFlag) != 0 ||
		len(agg.OrderBy) != 0 || agg.Limit != nil || agg.Offset != nil || agg.RankOption != nil ||
		agg.IsEnd || agg.FilterIsBarrier || agg.RollupFilter ||
		distinct.NodeType != plan.Node_AGG || len(distinct.Children) != 1 ||
		len(distinct.GroupBy) == 0 || len(distinct.AggList) != 0 ||
		len(distinct.FilterList) != 0 || len(distinct.GroupingFlag) != 0 ||
		len(distinct.OrderBy) != 0 || distinct.Limit != nil || distinct.Offset != nil || distinct.RankOption != nil ||
		distinct.IsEnd || distinct.FilterIsBarrier || distinct.RollupFilter ||
		(len(distinct.ProjectList) != 0 && len(distinct.ProjectList) != len(distinct.GroupBy)) ||
		len(distinct.BindingTags) > 2 {
		return false
	}

	for i, groupExpr := range distinct.GroupBy {
		// Removing the blocking aggregate changes expression evaluation counts.
		// Admit only expressions that cannot fail, warn, or produce side effects.
		if !isTruncationSafeRowExpr(groupExpr) {
			return false
		}
		if len(distinct.ProjectList) == 0 {
			continue
		}
		project := distinct.ProjectList[i]
		if exprStructuralEqual(project, groupExpr) {
			continue
		}
		// rewriteDistinctToAGG can expose the group's internal result column.
		// It is exactly the i-th grouping expression, not an additional output.
		if !exprStructuralEqual(project, GetColExpr(groupExpr.Typ, -1, int32(i))) {
			return false
		}
	}

	outputTags := map[int32]bool{-2: true}
	for _, tag := range agg.BindingTags {
		outputTags[tag] = true
	}
	for _, project := range agg.ProjectList {
		if project == nil || !containsOnlyTags(project, outputTags) {
			// A raw input value beside the extrema would still observe the
			// grouping stage, so the derived relation is not fully consumed by
			// duplicate-insensitive aggregates.
			return false
		}
	}

	for _, aggregate := range agg.AggList {
		fn := aggregate.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 1 ||
			(fn.Func.ObjName != "min" && fn.Func.ObjName != "max") ||
			uint64(fn.Func.Obj)&function.Distinct != 0 ||
			len(fn.AggConfig) != 0 || fn.AggConfigType != 0 ||
			!isTruncationSafeRowExpr(fn.Args[0]) ||
			!derivedDistinctMinMaxArgument(fn.Args[0], distinct) {
			return false
		}
	}
	return true
}

func derivedDistinctMinMaxArgument(arg *plan.Expr, distinct *plan.Node) bool {
	for i, groupExpr := range distinct.GroupBy {
		if exprStructuralEqual(arg, groupExpr) {
			return true
		}
		if len(distinct.BindingTags) > 0 &&
			exprStructuralEqual(arg, GetColExpr(groupExpr.Typ, distinct.BindingTags[0], int32(i))) {
			return true
		}
	}
	return false
}
