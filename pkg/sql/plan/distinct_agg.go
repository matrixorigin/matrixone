// Copyright 2023 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// RequiresSingleStageDistinctAgg reports whether an aggregate node contains a
// DISTINCT state that MergeGroup cannot combine exactly. COUNT(DISTINCT ...)
// stores its canonical arguments in the aggregate state, so BatchMerge can
// deduplicate values that appeared in different local workers. Other DISTINCT
// aggregates keep the conservative single-worker contract until their merge
// behavior has equivalent end-to-end coverage.
func RequiresSingleStageDistinctAgg(node *plan.Node) bool {
	if node == nil {
		return false
	}
	for _, expr := range node.AggList {
		if expr == nil {
			continue
		}
		agg := expr.GetF()
		if agg == nil || agg.Func == nil || uint64(agg.Func.Obj)&function.Distinct == 0 {
			continue
		}
		baseID := int64(uint64(agg.Func.Obj) & function.DistinctMask)
		functionID, _ := function.DecodeOverloadID(baseID)
		if functionID != function.COUNT {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) optimizeDistinctAgg(nodeID int32, single func(int32) bool) {
	node := builder.qry.Nodes[nodeID]

	for _, childID := range node.Children {
		builder.optimizeDistinctAgg(childID, single)
	}

	if node.NodeType == plan.Node_AGG {
		if len(node.Children) == 1 {
			child := builder.qry.Nodes[node.Children[0]]
			if builder.redundantExtremaGrouping(node, child) && single(node.Children[0]) {
				groupingToProject(child)
				return
			}
		}

		// This rewrite rebuilds the group list; retain the original operator
		// when its logical payload has a different physical equality key.
		if len(node.GroupByHashKey) != 0 {
			return
		}

		for _, flag := range node.GroupingFlag {
			if !flag {
				return
			}
		}

		if len(node.AggList) != 1 {
			return
		}

		aggFunc := node.AggList[0].GetF()
		if uint64(aggFunc.Func.Obj)&function.Distinct == 0 || (aggFunc.Func.ObjName != "count" && aggFunc.Func.ObjName != "sum") {
			return
		}

		// Multi-arg COUNT(DISTINCT col1, col2, ...) cannot be optimized into a simple
		// GROUP BY because the distinct combination spans multiple columns.
		if len(aggFunc.Args) > 1 {
			return
		}

		// COUNT(DISTINCT (col1, col2)) — tuple syntax; normalization to multi-arg
		// form happens in HavingBinder.BindAggFunc. Just skip GROUP BY optimization.
		if aggFunc.Args[0].Typ.Id == int32(types.T_tuple) {
			return
		}

		oldGroupLen := len(node.GroupBy)
		oldGroupBy := node.GroupBy
		toCount := aggFunc.Args[0]

		newGroupTag := builder.genNewBindTag()
		newAggregateTag := builder.genNewBindTag()
		aggNodeID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_AGG,
			Children:    []int32{node.Children[0]},
			GroupBy:     append(oldGroupBy, toCount),
			BindingTags: []int32{newGroupTag, newAggregateTag},
			SpillMem:    builder.aggSpillMem,
		}, builder.ctxByNode[node.Children[0]])

		node.Children[0] = aggNodeID
		node.GroupBy = make([]*plan.Expr, oldGroupLen)
		for i := range node.GroupBy {
			node.GroupBy[i] = &plan.Expr{
				Typ: oldGroupBy[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: newGroupTag,
						ColPos: int32(i),
					},
				},
			}
		}

		aggFunc.Func.Obj &= function.DistinctMask
		aggFunc.Args[0] = &plan.Expr{
			Typ: toCount.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: newGroupTag,
					ColPos: int32(oldGroupLen),
				},
			},
		}
	}
}

// Scalar extrema ignore multiplicity. Require direct scan columns: a column
// from another operator can hide an expression that would stop being evaluated
// when its grouping key or an enclosing aggregate output is pruned.
func (builder *QueryBuilder) redundantExtremaGrouping(agg, groups *plan.Node) bool {
	if groups.NodeType != plan.Node_AGG || len(groups.Children) != 1 ||
		len(groups.GroupBy) == 0 || len(groups.AggList) != 0 || len(groups.BindingTags) != 2 ||
		len(groups.ProjectList) != 0 || len(groups.GroupByHashKey) != 0 ||
		len(agg.GroupBy) != 0 || len(agg.AggList) == 0 || len(agg.ProjectList) != 0 {
		return false
	}
	for _, n := range []*plan.Node{agg, groups} {
		if len(n.FilterList) != 0 || len(n.GroupingFlag) != 0 || len(n.OrderBy) != 0 ||
			n.Limit != nil || n.Offset != nil || n.RankOption != nil || n.IsEnd || n.RollupFilter {
			return false
		}
	}
	scan := builder.qry.Nodes[groups.Children[0]]
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 {
		return false
	}
	for _, key := range groups.GroupBy {
		col := key.GetCol()
		if col == nil || col.RelPos != scan.BindingTags[0] ||
			!(types.T(key.Typ.Id).IsInteger() || types.T(key.Typ.Id).IsDecimal()) {
			return false
		}
	}
	for _, expr := range agg.AggList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 1 || uint64(fn.Func.Obj)&function.Distinct != 0 ||
			len(fn.AggConfig) != 0 || fn.AggConfigType != 0 {
			return false
		}
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		if id != function.MIN && id != function.MAX {
			return false
		}
		col := fn.Args[0].GetCol()
		if col == nil || col.RelPos != groups.BindingTags[0] || col.ColPos < 0 ||
			int(col.ColPos) >= len(groups.GroupBy) || !equalPlanType(&fn.Args[0].Typ, &groups.GroupBy[col.ColPos].Typ) {
			return false
		}
	}
	return true
}
