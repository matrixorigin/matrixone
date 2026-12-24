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

import "github.com/matrixorigin/matrixone/pkg/pb/plan"

// A SELECT alias may already have been copied into a subquery when a later
// aggregate makes the SELECT grouped. Bind all uses of a bare input column to
// the same ANY_VALUE output before building the AGG node.
type groupedProjection struct {
	builder *QueryBuilder
	ctx     *BindContext
	slots   map[[2]int32]int32
}

func (builder *QueryBuilder) wrapBareColRefsInAnyValue(ctx *BindContext) error {
	rule := &groupedProjection{builder: builder, ctx: ctx, slots: make(map[[2]int32]int32)}
	for _, project := range ctx.projects {
		if err := visitExecutablePlanExprTree(project, rule.bindColumn); err != nil {
			return err
		}
	}
	// Window functions run above AGG, so their raw argument, partition, and
	// ordering expressions must be materialized by the aggregate stage as well.
	for _, window := range ctx.windows {
		if err := visitExecutablePlanExprTree(window, rule.bindColumn); err != nil {
			return err
		}
	}
	return nil
}

func (*groupedProjection) MatchNode(*Node) bool  { return false }
func (*groupedProjection) IsApplyExpr() bool     { return true }
func (*groupedProjection) ApplyNode(*Node) error { return nil }

func (g *groupedProjection) ApplyExpr(expr *Expr) (*Expr, error) {
	return expr, visitExecutablePlanExprTree(expr, g.bindColumn)
}

func (g *groupedProjection) bindColumn(expr *Expr) error {
	if sub := expr.GetSub(); sub != nil {
		qry := g.builder.qry
		visitor := NewVisitPlan(nil, []VisitPlanRule{g})
		return visitor.visitNode(g.builder.GetContext(), qry, qry.Nodes[sub.NodeId], sub.NodeId)
	}

	var tag, pos int32
	switch ref := expr.Expr.(type) {
	case *plan.Expr_Col:
		tag, pos = ref.Col.RelPos, ref.Col.ColPos
	case *plan.Expr_Corr:
		tag, pos = ref.Corr.RelPos, ref.Corr.ColPos
	default:
		return nil
	}
	// Only the source bindings of this query block cross its aggregation.
	// Inner columns, other ancestors and already grouped expressions stay put.
	if g.ctx.bindingByTag[tag] == nil {
		return nil
	}
	key := [2]int32{tag, pos}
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
