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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// removeDerivedDistinctBelowScalarMinMax removes a grouping-only aggregate
// when its only consumer is a scalar MIN/MAX aggregate over the grouping
// expressions. Duplicate multiplicity cannot affect those extrema. Keeping the
// grouping expressions as a projection preserves all column bindings and lets
// the ordinary projection cleanup expose the underlying input to MIN/MAX.
func (builder *QueryBuilder) removeDerivedDistinctBelowScalarMinMax(rootID int32, step int) bool {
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

	changed := false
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
