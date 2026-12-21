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
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// graphPropertyNull is a property reference that the current branch's element
// table does not expose. It binds to a NULL of the graph-declared type, so all
// UNION ALL branches agree on the output type.
type graphPropertyNull struct {
	*tree.UnresolvedName
	typ Type
}

func (n *graphPropertyNull) Accept(v tree.Visitor) (tree.Expr, bool) {
	node, _ := v.Enter(n)
	return v.Exit(node)
}

// graphKeyColumn is a column that holds the key of a vertex in another type. It
// binds to the column converted to the type of the vertex key, so that a row of
// a search has the type of the vertex key whichever edge reached the vertex.
type graphKeyColumn struct {
	*tree.UnresolvedName
	typ Type
}

func (n *graphKeyColumn) Accept(v tree.Visitor) (tree.Expr, bool) {
	node, _ := v.Enter(n)
	return v.Exit(node)
}

// graphStoredColumn reads an ENUM property column as its stored value. A
// deferred slot projects it this way, so the derived column the outer query
// reads keeps the ENUM type: the outer query then shows its label and reads its
// ordinal in numeric contexts, also from a subquery, as for a base-table ENUM.
type graphStoredColumn struct {
	*tree.UnresolvedName
}

func (n *graphStoredColumn) Accept(v tree.Visitor) (tree.Expr, bool) {
	node, _ := v.Enter(n)
	return v.Exit(node)
}

func (t *GraphElementTable) matchesLabels(labels []*tree.CStr) bool {
	if len(labels) == 0 {
		return true
	}
	for _, label := range labels {
		if _, ok := t.labels[label.Compare()]; ok {
			return true
		}
	}
	return false
}

// graphPosition holds the eligible element tables of one pattern position.
type graphPosition struct {
	labels   []*tree.CStr
	repeated bool // a quantified edge
	vertices []*GraphElementTable
	edges    []*GraphEdgeTable
}

func (o graphPosition) tables(yield func(*GraphElementTable) bool) {
	for _, v := range o.vertices {
		if !yield(v) {
			return
		}
	}
	for _, e := range o.edges {
		if !yield(&e.GraphElementTable) {
			return
		}
	}
}

// graphLabelUnion returns each element table matching any of the labels once,
// in declaration order of first appearance.
func graphLabelUnion[T comparable](ctx context.Context, labels []*tree.CStr, index map[string][]T, all []T, kind string, budget *graphPlanBudget) ([]T, error) {
	if len(labels) == 0 {
		return all, nil
	}
	var result []T
	seen := make(map[T]bool)
	for _, label := range labels {
		name := label.Compare()
		entries := index[name]
		if len(entries) == 0 {
			return nil, moerr.NewInvalidInputf(ctx, "unknown %s label %s", kind, name)
		}
		for _, entry := range entries {
			if err := budget.charge(ctx, &budget.extensions, 1, "candidate inspection"); err != nil {
				return nil, err
			}
			if !seen[entry] {
				seen[entry] = true
				result = append(result, entry)
			}
		}
	}
	return result, nil
}

// graphVariableDomain collects every position of one named variable.
type graphVariableDomain struct {
	edge      bool
	repeated  bool // declared by a quantified edge, which binds it once per repetition
	positions []graphPosition
	nullTypes map[string]Type
}

// matches reports whether a table satisfies the label tests of every position.
func (d *graphVariableDomain) matches(table *GraphElementTable) bool {
	for _, pos := range d.positions {
		if !table.matchesLabels(pos.labels) {
			return false
		}
	}
	return true
}

// propertyType returns the declared type of a property readable through the
// variable, or false when no eligible element table exposes it.
func (d *graphVariableDomain) propertyType(ctx context.Context, name string) (Type, bool, error) {
	if typ, ok := d.nullTypes[name]; ok {
		return typ, true, nil
	}
	eligible := false
	for table := range d.positions[0].tables {
		if err := ctx.Err(); err != nil {
			return Type{}, false, err
		}
		if !d.matches(table) {
			continue
		}
		eligible = true
		if col, ok := table.properties[name]; ok {
			return d.remember(name, table.columns[col].typ), true, nil
		}
	}
	// Mutually exclusive labels on a repeated variable leave no eligible
	// table. Type the empty result with the property declared at an occurrence.
	if !eligible {
		for _, pos := range d.positions {
			for table := range pos.tables {
				if col, ok := table.properties[name]; ok {
					return d.remember(name, table.columns[col].typ), true, nil
				}
			}
		}
	}
	return Type{}, false, nil
}

func (d *graphVariableDomain) remember(name string, typ Type) Type {
	if d.nullTypes == nil {
		d.nullTypes = make(map[string]Type)
	}
	typ.Table = ""
	typ.AutoIncr = false
	typ.NotNullable = false
	d.nullTypes[name] = typ
	return typ
}

// resolvePositions builds the eligible element tables of every position and
// the domain of every named variable.
func (p *graphPatternPlanner) resolvePositions(ctx context.Context) error {
	p.domains = make(map[string]*graphVariableDomain)
	budget := p.builder.graphBudget
	resolve := func(el tree.GraphElement, edge, repeated bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		pos := graphPosition{labels: el.Labels, repeated: repeated}
		var err error
		if edge {
			pos.edges, err = graphLabelUnion(ctx, el.Labels, p.graph.edges, p.graph.allEdges, "edge", budget)
		} else {
			pos.vertices, err = graphLabelUnion(ctx, el.Labels, p.graph.vertices, p.graph.allVertices, "vertex", budget)
		}
		if err != nil {
			return err
		}
		p.positions = append(p.positions, pos)
		if el.Variable != nil {
			name := el.Variable.Compare()
			d := p.domains[name]
			switch {
			case d == nil:
				d = &graphVariableDomain{edge: edge, repeated: repeated}
				p.domains[name] = d
			case repeated || d.repeated:
				return moerr.NewInvalidInputf(ctx, "graph variable %s of a quantified edge pattern is declared more than once", name)
			}
			if d.edge != edge {
				return moerr.NewInvalidInputf(ctx, "graph variable %s is used as both a vertex and an edge", name)
			}
			d.positions = append(d.positions, pos)
		}
		return nil
	}
	for i := range p.pattern.Paths {
		path := &p.pattern.Paths[i]
		p.offsets = append(p.offsets, len(p.positions))
		if err := resolve(path.Source, false, false); err != nil {
			return err
		}
		for _, hop := range path.Hops {
			if err := resolve(hop.Edge, true, hop.Quantifier != nil); err != nil {
				return err
			}
			if err := resolve(hop.Destination, false, false); err != nil {
				return err
			}
		}
	}
	for _, path := range p.pattern.Paths {
		if path.Variable == nil {
			continue
		}
		name := path.Variable.Compare()
		if p.domains[name] != nil {
			return moerr.NewInvalidInputf(ctx, "graph variable %s is used as both a path and an element", name)
		}
		if p.paths[name] {
			return moerr.NewInvalidInputf(ctx, "graph path variable %s is declared more than once", name)
		}
		if p.paths == nil {
			p.paths = make(map[string]bool)
		}
		p.paths[name] = true
	}
	return nil
}
