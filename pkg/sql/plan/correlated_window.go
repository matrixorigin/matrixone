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

// Only replay total, deterministic rankings. The replay may include keys
// that a short-circuiting consumer never requests.
func (builder *QueryBuilder) rankingDomain(outer int32, sub *plan.SubqueryRef, ctx *BindContext) *localCTEDomain {
	inner := builder.ctxByNode[sub.NodeId]
	if builder.qry.StmtType != plan.Query_SELECT || inner == nil || len(inner.windows) == 0 ||
		sub.Child == nil || sub.Typ == plan.SubqueryRef_SCALAR || len(builder.localCTERoots) != 0 {
		return nil
	}
	n := builder.qry.Nodes[sub.NodeId]
	if n.NodeType != plan.Node_PROJECT || len(n.Children) != 1 || n.Limit != nil || n.Offset != nil || !localCTEReplaySafeNode(n, false) {
		return nil
	}
	// A guarded consumer may not need every outer row. Both the ranking
	// and its comparison must be safe on the entire replayed input.
	cmp, err := builder.quantifiedMarkComparison(sub, inner, DeepCopyExpr(sub.Child))
	if err != nil || !builder.aggregatePredicateIsTotal(cmp) {
		return nil
	}
	n = builder.qry.Nodes[n.Children[0]]
	if n.NodeType != plan.Node_WINDOW {
		return nil
	}
	for n.NodeType == plan.Node_WINDOW || n.NodeType == plan.Node_PARTITION {
		if len(n.Children) != 1 || n.Limit != nil || n.Offset != nil {
			return nil
		}
		if !rankingKeysAreTotal(n.WinSpecList) {
			return nil
		}
		n = builder.qry.Nodes[n.Children[0]]
	}
	if n.NodeType != plan.Node_FILTER || len(n.Children) != 1 || builder.qry.Nodes[n.Children[0]].NodeType != plan.Node_TABLE_SCAN {
		return nil
	}
	d := builder.newLocalCTEDomain(outer, ctx, sub.Typ, true)
	d.collect(n.NodeId)
	if d.admit() != nil || len(d.params) == 0 {
		return nil
	}

	// Keep selective outer predicates on the replay as well as on the
	// original scan. Reapplying a total conjunct cannot introduce errors.
	outerTag := d.values[0].GetCol().RelPos
	for _, pred := range ctx.whereFilters {
		if !hasSubquery(pred) && !hasCorrCol(pred) && localCTEGuardedPredicateSafe(pred) && containsOnlyTags(pred, map[int32]bool{outerTag: true}) {
			d.demandFilters = append(d.demandFilters, pred)
		}
	}
	return d
}

// Run the original window once per distinct invocation. The hash join
// restores outer multiplicity using only the final three-valued comparison,
// so the window never has to retain matches from different invocations.
func (d *localCTEDomain) rankDistinct(bound *plan.Expr) (int32, *plan.Expr, error) {
	b := d.builder
	call := bound.GetDependent()
	// Include the comparison operands as well as the subquery captures.
	// Slot zero in the replay schema is the outer row ID, not a parameter.
	for _, inputs := range [][]*plan.Expr{call.Inputs, call.Lhs} {
		for _, expr := range inputs {
			if expr.GetLit() != nil {
				continue
			}
			col := expr.GetCol()
			if col == nil || col.RelPos != d.values[0].GetCol().RelPos || !types.T(expr.Typ.Id).IsInteger() {
				return d.outerID, bound, nil
			}
			key := [2]int32{col.RelPos, col.ColPos}
			if _, ok := d.params[key]; !ok {
				d.params[key] = len(d.values)
				d.values = append(d.values, expr)
			}
		}
	}
	scan, values := d.cloneDomain()
	tag := b.genNewBindTag()
	group := b.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{scan}, GroupBy: values[1:],
		BindingTags: []int32{tag, b.genNewBindTag()}, SpillMem: b.aggSpillMem,
	}, d.ctx)
	out := b.genNewBindTag()
	proj := make([]*plan.Expr, 0, len(values))
	right := make([]*plan.Expr, 0, len(d.params))
	for i, key := range d.values[1:] {
		proj = append(proj, GetColExpr(key.Typ, tag, int32(i)))
		right = append(right, GetColExpr(key.Typ, out, int32(i)))
	}
	// Encode NULL as part of the tuple. Ordinary equality drops NULL keys,
	// while a null-safe comparison alone would require a loop join.
	leftKey, err := BindFuncExprImplByPlanExpr(b.GetContext(), "serial_full", DeepCopyExprList(d.values[1:]))
	if err != nil {
		return 0, nil, err
	}
	rightKey, err := BindFuncExprImplByPlanExpr(b.GetContext(), "serial_full", right)
	if err != nil {
		return 0, nil, err
	}
	eq, err := BindFuncExprImplByPlanExpr(b.GetContext(), "=", []*plan.Expr{leftKey, rightKey})
	if err != nil {
		return 0, nil, err
	}
	for _, exprs := range [][]*plan.Expr{call.Inputs, call.Lhs} {
		for i, expr := range exprs {
			if col := expr.GetCol(); col != nil {
				exprs[i] = DeepCopyExpr(proj[d.params[[2]int32{col.RelPos, col.ColPos}]-1])
			}
		}
	}
	result := GetColExpr(bound.Typ, out, int32(len(proj)))
	project := b.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{group},
		ProjectList: append(proj, bound), BindingTags: []int32{out},
	}, d.ctx)
	id := b.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{d.outerID, project},
		OnList: []*plan.Expr{eq}, SpillMem: b.joinSpillMem,
	}, d.ctx)
	return id, result, nil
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
