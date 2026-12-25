// Copyright 2022 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A SELECT alias may already have been copied into a subquery when a later
// aggregate makes the SELECT grouped. Bind all uses of a bare input column to
// the same ANY_VALUE output before building the AGG node, and refresh derived
// nullability bottom-up whenever a NOT NULL reference widens to nullable.
type groupedProjection struct {
	builder      *QueryBuilder
	ctx          *BindContext
	slots        map[[2]int32]int32
	nullableCols map[[2]int32]struct{}
	exprWidened  bool
}

func (builder *QueryBuilder) wrapBareColRefsInAnyValue(ctx *BindContext, extra ...[]*Expr) error {
	rule := &groupedProjection{
		builder:      builder,
		ctx:          ctx,
		slots:        make(map[[2]int32]int32),
		nullableCols: make(map[[2]int32]struct{}),
	}
	// Window functions run above AGG, so their raw argument, partition, and
	// ordering expressions must be materialized by the aggregate stage first.
	// Refreshing ctx.windows before ctx.projects and HAVING lets any widened
	// window output propagate to windowTag references below.
	for i, window := range ctx.windows {
		becameNullable, err := rule.rewriteExpr(window)
		if err != nil {
			return err
		}
		if becameNullable {
			rule.nullableCols[[2]int32{ctx.windowTag, int32(i)}] = struct{}{}
		}
	}
	if _, err := rule.rewriteExprList(ctx.projects); err != nil {
		return err
	}
	// HAVING predicates are bound before SELECT/ORDER BY (including expression-
	// bodied SQL UDFs that expand to aggregates). Materialize any remaining
	// local input references in extra post-AGG expression lists here once the
	// query block's grouped/aggregate state is authoritative.
	for _, exprs := range extra {
		if _, err := rule.rewriteExprList(exprs); err != nil {
			return err
		}
	}
	return nil
}

func (*groupedProjection) MatchNode(*Node) bool  { return false }
func (*groupedProjection) IsApplyExpr() bool     { return true }
func (*groupedProjection) ApplyNode(*Node) error { return nil }

func (g *groupedProjection) ApplyExpr(expr *Expr) (*Expr, error) {
	changed, err := g.rewriteExpr(expr)
	if changed {
		g.exprWidened = true
	}
	return expr, err
}

func (g *groupedProjection) rewriteExprList(exprs []*Expr) (bool, error) {
	anyWidened := false
	for _, expr := range exprs {
		widened, err := g.rewriteExpr(expr)
		if err != nil {
			return false, err
		}
		if widened {
			anyWidened = true
		}
	}
	return anyWidened, nil
}

func (g *groupedProjection) rewriteExpr(expr *Expr) (bool, error) {
	if expr == nil {
		return false, nil
	}
	wasNotNull := expr.Typ.NotNullable

	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col, *plan.Expr_Corr:
		if err := g.bindColumnRef(expr); err != nil {
			return false, err
		}
		return wasNotNull && !expr.Typ.NotNullable, nil

	case *plan.Expr_F:
		childWidened, err := g.rewriteExprList(impl.F.Args)
		if err != nil {
			return false, err
		}
		if childWidened {
			refreshFunctionExprNotNullable(expr)
		}
		return wasNotNull && !expr.Typ.NotNullable, nil

	case *plan.Expr_List:
		childWidened, err := g.rewriteExprList(impl.List.List)
		if err != nil {
			return false, err
		}
		if childWidened {
			expr.Typ.NotNullable = false
		}
		return childWidened, nil

	case *plan.Expr_W:
		funcWidened, err := g.rewriteExpr(impl.W.WindowFunc)
		if err != nil {
			return false, err
		}
		if _, err = g.rewriteExprList(impl.W.PartitionBy); err != nil {
			return false, err
		}
		for _, order := range impl.W.OrderBy {
			if order != nil {
				if _, err = g.rewriteExpr(order.Expr); err != nil {
					return false, err
				}
			}
		}
		if funcWidened && impl.W.WindowFunc != nil {
			expr.Typ.NotNullable = impl.W.WindowFunc.Typ.NotNullable
		}
		return wasNotNull && !expr.Typ.NotNullable, nil

	case *plan.Expr_Sub:
		subWidened, err := g.visitSubqueryNode(impl.Sub.NodeId)
		if err != nil {
			return false, err
		}
		childWidened, err := g.rewriteExpr(impl.Sub.Child)
		if err != nil {
			return false, err
		}
		if subWidened || childWidened {
			g.refreshSubqueryExprNotNullable(expr, impl.Sub, subWidened, childWidened)
		}
		return wasNotNull && !expr.Typ.NotNullable, nil

	default:
		return false, nil
	}
}

func (g *groupedProjection) bindColumnRef(expr *Expr) error {
	var tag, pos int32
	switch ref := expr.Expr.(type) {
	case *plan.Expr_Col:
		tag, pos = ref.Col.RelPos, ref.Col.ColPos
	case *plan.Expr_Corr:
		tag, pos = ref.Corr.RelPos, ref.Corr.ColPos
	}
	key := [2]int32{tag, pos}
	// Only the source bindings of this query block cross its aggregation.
	// Inner columns, other ancestors and already grouped expressions stay put,
	// except references to outputs whose nullability just widened above.
	if g.ctx.bindingByTag[tag] == nil {
		if _, widened := g.nullableCols[key]; widened {
			expr.Typ.NotNullable = false
		}
		return nil
	}
	slot, ok := g.slots[key]
	if !ok {
		input := GetColExpr(expr.Typ, tag, pos)
		agg, err := BindFuncExprImplByPlanExpr(g.builder.GetContext(), "any_value", []*Expr{input})
		if err != nil {
			return err
		}
		slot = int32(len(g.ctx.aggregates))
		g.ctx.aggregates = append(g.ctx.aggregates, agg)
		g.slots[key] = slot
	}
	expr.Typ = g.ctx.aggregates[slot].Typ
	if corr := expr.GetCorr(); corr != nil {
		corr.RelPos, corr.ColPos = g.ctx.aggregateTag, slot
	} else {
		expr.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: g.ctx.aggregateTag, ColPos: slot}}
	}
	return nil
}

func refreshFunctionExprNotNullable(expr *Expr) {
	fn := expr.GetF()
	if isIfNullCase(fn) {
		expr.Typ.NotNullable = fn.Args[1].Typ.NotNullable || fn.Args[2].Typ.NotNullable
		return
	}
	expr.Typ.NotNullable = function.DeduceNotNullable(fn.Func.Obj, fn.Args)
	if (fn.Func.ObjName == "cast" || fn.Func.ObjName == "cast_strict") && len(fn.Args) == 2 && fn.Args[1].GetT() != nil {
		fn.Args[1].Typ.NotNullable = expr.Typ.NotNullable
	}
}

func (g *groupedProjection) visitSubqueryNode(nodeID int32) (bool, error) {
	qry := g.builder.qry
	prevWidened := g.exprWidened
	g.exprWidened = false
	visitor := NewVisitPlan(nil, nil)
	var walk func(int32) error
	walk = func(id int32) error {
		node := qry.Nodes[id]
		for _, childID := range node.Children {
			if err := walk(childID); err != nil {
				return err
			}
		}
		if err := visitor.exploreNode(g.builder.GetContext(), g, node, id); err != nil {
			return err
		}
		g.recordNullableNodeOutputs(node)
		return nil
	}
	err := walk(nodeID)
	subWidened := g.exprWidened
	g.exprWidened = prevWidened || subWidened
	return subWidened, err
}

func (g *groupedProjection) recordNullableNodeOutputs(node *Node) {
	if node == nil || len(node.BindingTags) == 0 {
		return
	}
	switch node.NodeType {
	case plan.Node_PROJECT:
		g.recordNullableTagExprs(node.BindingTags[0], node.ProjectList)
	case plan.Node_AGG:
		g.recordNullableTagExprs(node.BindingTags[0], node.GroupBy)
		if len(node.BindingTags) > 1 {
			g.recordNullableTagExprs(node.BindingTags[1], node.AggList)
		}
	case plan.Node_WINDOW:
		for _, expr := range node.WinSpecList {
			if expr != nil && !expr.Typ.NotNullable {
				g.nullableCols[[2]int32{node.BindingTags[0], node.WindowIdx}] = struct{}{}
			}
		}
	case plan.Node_JOIN:
		if node.JoinType == plan.Node_MARK && exprSliceHasNullable(node.OnList) {
			g.nullableCols[[2]int32{node.BindingTags[0], 0}] = struct{}{}
		}
	}
}

func (g *groupedProjection) recordNullableTagExprs(tag int32, exprs []*Expr) {
	for i, expr := range exprs {
		if expr != nil && !expr.Typ.NotNullable {
			g.nullableCols[[2]int32{tag, int32(i)}] = struct{}{}
		}
	}
}

func (g *groupedProjection) refreshSubqueryExprNotNullable(expr *Expr, sub *plan.SubqueryRef, subWidened, childWidened bool) {
	if sub.Typ == plan.SubqueryRef_EXISTS || sub.Typ == plan.SubqueryRef_NOT_EXISTS {
		return
	}
	if childWidened && sub.Child != nil && !sub.Child.Typ.NotNullable {
		expr.Typ.NotNullable = false
	}
	if subWidened {
		subRoot := g.builder.qry.Nodes[sub.NodeId]
		if subRoot == nil || len(subRoot.ProjectList) == 0 || exprSliceHasNullable(subRoot.ProjectList) {
			expr.Typ.NotNullable = false
		}
	}
}

func exprSliceHasNullable(exprs []*Expr) bool {
	for _, expr := range exprs {
		if expr != nil && !expr.Typ.NotNullable {
			return true
		}
	}
	return false
}
