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
)

// Rank once per distinct parameter tuple. Joining all outer occurrences
// directly would multiply the input and change the ranks. Only the equality
// on the tuple may move above the window, where it restores duplicates.
func (builder *QueryBuilder) batchCorrelatedRanking(outer int32, sub *plan.SubqueryRef, ctx *BindContext) bool {
	inner := builder.ctxByNode[sub.NodeId]
	if builder.qry.StmtType != plan.Query_SELECT || inner == nil || len(inner.windows) == 0 ||
		sub.Child == nil || sub.Typ == plan.SubqueryRef_SCALAR || len(builder.localCTERoots) != 0 {
		return false
	}
	n := builder.qry.Nodes[sub.NodeId]
	if n.NodeType != plan.Node_PROJECT || len(n.Children) != 1 || n.Limit != nil || n.Offset != nil || !localCTEReplaySafeNode(n, false) {
		return false
	}
	// A guarded consumer may not need every outer row. Both the ranking
	// and its comparison must be safe on the entire replayed input.
	cmp, err := builder.quantifiedMarkComparison(sub, inner, DeepCopyExpr(sub.Child))
	if err != nil || !builder.aggregatePredicateIsTotal(cmp) {
		return false
	}
	n = builder.qry.Nodes[n.Children[0]]
	if n.NodeType != plan.Node_WINDOW {
		return false
	}
	for n.NodeType == plan.Node_WINDOW || n.NodeType == plan.Node_PARTITION {
		if len(n.Children) != 1 || n.Limit != nil || n.Offset != nil {
			return false
		}
		if !rankingKeysAreTotal(n.WinSpecList) {
			return false
		}
		n = builder.qry.Nodes[n.Children[0]]
	}
	if n.NodeType != plan.Node_FILTER || len(n.Children) != 1 || builder.qry.Nodes[n.Children[0]].NodeType != plan.Node_TABLE_SCAN {
		return false
	}
	d := builder.newLocalCTEDomain(outer, ctx, sub.Typ, true)
	d.collect(n.NodeId)
	if d.admit() != nil || len(d.params) == 0 {
		return false
	}
	// The domain's first slot is row identity. Group only by actual
	// parameters whose SQL equality preserves the comparison domain.
	predicates := make([]*plan.Expr, 0, len(d.params))
	params := make([]*plan.Expr, len(d.values))
	tag := builder.genNewBindTag()
	for i, key := range d.values[1:] {
		col := key.GetCol()
		if !types.T(key.Typ.Id).IsInteger() {
			return false
		}
		rejectsNull := key.Typ.NotNullable
		for _, pred := range n.FilterList {
			if rejectsNull {
				break
			}
			rejectsNull = filterRejectsTargetNull(correlationProofExpr(pred), col.RelPos, col.ColPos)
		}
		if !rejectsNull {
			return false
		}
		corr := &plan.Expr{Typ: key.Typ, Expr: &plan.Expr_Corr{
			Corr: &plan.CorrColRef{RelPos: col.RelPos, ColPos: col.ColPos, Depth: 1},
		}}
		params[i+1] = GetColExpr(key.Typ, tag, int32(i))
		eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{params[i+1], corr})
		if err != nil {
			return false
		}
		predicates = append(predicates, eq)
	}
	scan, values := d.cloneDomain()
	group := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{scan}, GroupBy: values[1:],
		BindingTags: []int32{tag, builder.genNewBindTag()}, SpillMem: builder.aggSpillMem,
	}, ctx)
	d.replace(n, params)
	n.Children[0] = builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{n.Children[0], group},
		OnList: []*plan.Expr{makePlan2BoolConstExprWithType(true)}, SpillMem: builder.joinSpillMem,
	}, inner)
	n.FilterList = append(n.FilterList, predicates...)
	return true
}

func rankingKeysAreTotal(specs []*plan.Expr) bool {
	for _, spec := range specs {
		w := spec.GetW()
		if w == nil || (w.Name != "row_number" && w.Name != "rank" && w.Name != "dense_rank") {
			return false
		}
		for _, key := range w.PartitionBy {
			if !isTruncationSafeRowExpr(key) {
				return false
			}
		}
		for _, order := range w.OrderBy {
			if !isTruncationSafeRowExpr(order.Expr) {
				return false
			}
		}
	}
	return true
}
