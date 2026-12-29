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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type graphProjectionKey struct {
	node int32
	graphSlotKey
}

// A branch's FROM contains every search for the assignment. A search
// that can take a subquery has only one start table, so its anchor has
// been bound by the time the first branch chooses its select list.
func (p *graphPatternPlanner) graphInput(ctx *BindContext, clause *tree.SelectClause) error {
	if clause == p.exprs.filtered && len(p.moved) != 0 {
		p.filterCtx = ctx
	}
	branch, ok := p.branches[clause]
	if !ok {
		return nil
	}
	p.inputs[ctx] = branch
	if len(p.moved) == 0 || p.exprs.filtered != nil {
		return nil
	}

	// A predicate unexpectedly needs a complete match. Bind the output
	// expressions above this filter, never on rows it might discard.
	req := p.builder.GetContext()
	if !p.exprs.deferred {
		budget := p.builder.graphBudget
		if err := budget.charge(req, &budget.nodes, 4, "plan node"); err != nil {
			return err
		}
		p.exprs.deferred = true
		p.exprs.alias = "graph_table"
		p.exprs.slotIndex = make(map[graphSlotKey]int)
		p.exprs.slotNames = make(map[string]bool)
		if err := p.planGraphOutputs(req); err != nil {
			return err
		}
	}
	columns, err := p.exprs.branchColumns(req, branch, nil)
	if err == nil {
		clause.Exprs = columns
	}
	return err
}

// projectProperty appends a private property to the still open input of
// the graph expression. The graph declaration requires one type across
// all labels. A branch without the property supplies its typed NULL.
func (p *graphPatternPlanner) projectProperty(id int32, key graphSlotKey) (int32, error) {
	if i, ok := p.exprs.slotIndex[key]; ok {
		return int32(i), nil
	}
	k := graphProjectionKey{id, key}
	if pos, ok := p.extra[k]; ok {
		return pos, nil
	}
	b := p.builder
	n, c := b.qry.Nodes[id], b.ctxByNode[id]
	pos := int32(len(n.ProjectList))
	var col *Expr
	var err error
	switch branch, leaf := p.inputs[c]; {
	case n.NodeType == plan.Node_PROJECT && leaf:
		var ast tree.Expr
		if key.kind == graphStartColumn {
			// The anchor has already expanded virtual properties into
			// their inputs. The start is the very same table in every
			// branch, including inputs not exposed as graph properties.
			ast = graphColumn(branch.vars[key.variable].alias, key.property)
		} else {
			ast, err = branch.property(b.GetContext(), graphColumn(key.variable, key.property))
		}
		if err == nil {
			// Private slots feed the ordinary column binder or an already
			// bound predicate. Both own ENUM/SET display conversion.
			binder := NewProjectionBinder(b, c, nil)
			binder.bindRawMySQLSpecialType = true
			col, err = binder.BindExpr(ast, 0, true)
		}
	case n.NodeType == plan.Node_PROJECT || n.NodeType == plan.Node_UNION_ALL:
		left := n.Children[0]
		// MATCHNUM forwards the input of its WHERE. Its immediate child
		// may be a window over a join introduced by subquery flattening.
		if len(c.graphVariables) > 0 {
			left = c.bindingByTable[p.exprs.alias].nodeId
		}
		i, e := p.projectProperty(left, key)
		if e != nil {
			return 0, e
		}
		src := b.qry.Nodes[left]
		typ := src.ProjectList[i].Typ
		if n.NodeType == plan.Node_UNION_ALL {
			right := n.Children[1]
			j, e := p.projectProperty(right, key)
			if e != nil {
				return 0, e
			}
			if i != pos || j != pos {
				return 0, moerr.NewInternalError(b.GetContext(), "inconsistent GRAPH_TABLE branch width")
			}
			typ = setOperationOutputType(n.NodeType, typ, b.qry.Nodes[right].ProjectList[j].Typ)
		}
		col = GetColExpr(typ, src.BindingTags[0], i)
	default:
		return 0, moerr.NewInternalError(b.GetContext(), "unexpected GRAPH_TABLE projection")
	}
	if err != nil {
		return 0, err
	}
	if n.NodeType == plan.Node_PROJECT && c.binder != nil {
		if capture, ok := b.compCtx.(viewDependencyScope); ok {
			if err := capture.chargeViewColumns(1); err != nil {
				return 0, err
			}
		}
	}
	b.nameByColRef[[2]int32{n.BindingTags[0], pos}] = key.variable + "." + key.property
	n.ProjectList = append(n.ProjectList, col)
	if p.extra == nil {
		p.extra = make(map[graphProjectionKey]int32)
	}
	p.extra[k] = pos
	return pos, nil
}

// The binder may resolve a name in a moved condition to an element
// that isn't available until after the search. Give the correlation an
// owner now. The conjunct will move before any WHERE flattening.
type graphAnchor struct {
	start      string
	source     *Binding
	captures   map[int32]*graphScopeEntry
	needsMatch bool
}

func (a *graphAnchor) capture(ctx *BindContext, e *graphScopeEntry, property string, typ Type) {
	a.needsMatch = true
	b := e.binding
	if b.tag == a.source.tag {
		b.tag = ctx.builder.genNewBindTag()
		b.types, b.cols, b.originCols = nil, nil, nil
		if a.captures == nil {
			a.captures = make(map[int32]*graphScopeEntry)
		}
		a.captures[b.tag] = e
		ctx.bindingByTag[b.tag] = b
	}
	if b.FindColumn(property) == NotFound {
		e.addProperty(property, int32(len(b.cols)), &typ)
	}
}

// The node interval excludes the anchor's own joins, earlier filters,
// other searches, and the expression consumers built after this filter.
type graphBoundCondition struct {
	anchor *graphAnchor
	expr   *Expr
	nodes  []*Node
}

func (p *graphPatternPlanner) bindGraphWhere(ctx *BindContext, ast tree.Expr) ([]*Expr, error) {
	var anchor *graphAnchor
	for _, e := range ctx.graphVariables {
		anchor = e.scope.anchor
		break
	}
	if anchor != nil {
		var keep []*Expr
		for _, part := range splitAstConjunction(ast) {
			anchor.needsMatch = false
			first := len(p.builder.qry.Nodes)
			bound, err := splitAndBindCondition(part, NoAlias, ctx)
			if err != nil {
				return nil, err
			}
			if !anchor.needsMatch {
				keep = append(keep, bound...)
				continue
			}
			p.moved = append(p.moved, graphBoundCondition{anchor, bound[0], p.builder.qry.Nodes[first:]})
		}
		return keep, nil
	}
	bound, err := splitAndBindCondition(ast, NoAlias, ctx)
	if err != nil || p.filterCtx != ctx {
		return bound, err
	}
	for _, cond := range p.moved {
		if err := cond.place(p, ctx.bindingByTable[p.exprs.alias]); err != nil {
			return nil, err
		}
		bound = append(bound, cond.expr)
	}
	p.moved = nil
	p.filterCtx = nil
	return bound, nil
}

// Both sites are the direct parent of the condition's subqueries.
// Change only their input addresses. Keep correlation depth, dependent
// call slots, parameter identity and the bound subqueries themselves.
func (c graphBoundCondition) place(p *graphPatternPlanner, input *Binding) error {
	a := c.anchor
	retarget := func(e *Expr) error {
		var tag, pos *int32
		if col := e.GetCol(); col != nil {
			tag, pos = &col.RelPos, &col.ColPos
		} else if corr := e.GetCorr(); corr != nil {
			tag, pos = &corr.RelPos, &corr.ColPos
		} else {
			return nil
		}
		var key graphSlotKey
		if *tag == a.source.tag {
			key = graphSlotKey{kind: graphStartColumn, variable: a.start, property: a.source.cols[*pos]}
		} else if v := a.captures[*tag]; v != nil {
			key = graphSlotKey{kind: graphSlotValue, variable: v.variable.name, property: v.binding.cols[*pos]}
		} else {
			return nil
		}
		// Reuse a preplanned slot only if its representation agrees
		// with that of the bound operand.
		logical := graphSlotKey{kind: graphSlotValue, variable: key.variable, property: key.property}
		if i, ok := p.exprs.slotIndex[logical]; ok {
			if input.types[i].Id == e.Typ.Id {
				*tag, *pos = input.tag, int32(i)
				return nil
			}
			if key.kind == graphSlotValue {
				key.kind = graphRawProperty
			}
		}
		i, err := p.projectProperty(input.nodeId, key)
		if err != nil {
			return err
		}
		*tag, *pos = input.tag, i
		return nil
	}
	visit := func(e *Expr) error { return plan.VisitExprTree(e, retarget) }
	if err := visit(c.expr); err != nil {
		return err
	}
	for _, n := range c.nodes {
		if err := plan.VisitExpressionsInOwner(n, visit); err != nil {
			return err
		}
	}
	return nil
}
