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

// Preserve the property reference for diagnostics and expression formatting.
// Binding this leaf produces a nullable literal with the exact catalog type.
type graphPropertyNull struct {
	*tree.UnresolvedName
	typ Type
}

func (n *graphPropertyNull) Accept(v tree.Visitor) (tree.Expr, bool) {
	node, _ := v.Enter(n)
	return v.Exit(node)
}

func (t *GraphElementTable) matchesLabels(labels []*tree.CStr) bool {
	for _, label := range labels {
		if _, ok := t.labels[label.Compare()]; ok {
			return true
		}
	}
	return len(labels) == 0
}

type graphElementOptions struct {
	labels   []*tree.CStr
	vertices []*GraphElementTable
	edges    []*GraphEdgeTable
}

func (o graphElementOptions) tables(yield func(*GraphElementTable) bool) {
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

// A single label borrows the catalog slice. A disjunction forms a stable union
// of canonical identities before expansion, including when an alias has both labels.
func graphLabelUnion[T comparable](ctx context.Context, labels []*tree.CStr, index map[string][]T, all []T, kind string, budget *graphPlanBudget) ([]T, error) {
	if len(labels) == 0 {
		return all, nil
	}
	var result []T
	seenLabels := make(map[string]bool)
	seen := make(map[T]bool)
	for _, label := range labels {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := label.Compare()
		entries := index[name]
		if len(entries) == 0 {
			return nil, moerr.NewInvalidInputf(ctx, "unknown %s label %s", kind, name)
		}
		if len(labels) == 1 {
			return entries, nil
		}
		if seenLabels[name] {
			continue
		}
		seenLabels[name] = true
		for _, entry := range entries {
			if err := chargeGraphBudget(ctx, &budget.extensions, 1, "candidate extension"); err != nil {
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

func (p *graphPatternPlanner) resolveLabels(ctx context.Context) error {
	p.domains = make(map[string]*graphVariableDomain)
	p.options = make([]graphElementOptions, 0, 1+2*len(p.pattern.Hops))
	resolve := func(el tree.GraphElement, edge bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		o := graphElementOptions{labels: el.Labels}
		var err error
		if edge {
			o.edges, err = graphLabelUnion(ctx, el.Labels, p.graph.Edges, nil, "edge", &p.builder.graphBudget)
		} else {
			o.vertices, err = graphLabelUnion(ctx, el.Labels, p.graph.Vertices, p.graph.allVertices, "vertex", &p.builder.graphBudget)
		}
		if err != nil {
			return err
		}
		p.options = append(p.options, o)
		if el.Variable != nil {
			name := el.Variable.Compare()
			d := p.domains[name]
			if d == nil {
				d = &graphVariableDomain{edge: edge}
				p.domains[name] = d
			}
			if d.edge != edge {
				return moerr.NewInvalidInputf(ctx, "graph variable %s is used as both vertex and edge", name)
			}
			d.positions = append(d.positions, o)
		}
		return nil
	}
	if err := resolve(p.pattern.Source, false); err != nil {
		return err
	}
	for _, hop := range p.pattern.Hops {
		if err := resolve(hop.Edge, true); err != nil {
			return err
		}
		if err := resolve(hop.Destination, false); err != nil {
			return err
		}
	}
	return nil
}

type graphVariableDomain struct {
	edge         bool
	positions    []graphElementOptions
	missingTypes map[string]Type // resolved once when a branch needs a typed NULL
}

func (d *graphVariableDomain) matches(table *GraphElementTable) bool {
	for _, pos := range d.positions {
		if !table.matchesLabels(pos.labels) {
			return false
		}
	}
	return true
}

func (d *graphVariableDomain) propertyType(ctx context.Context, name string) (Type, bool, error) {
	if typ, ok := d.missingTypes[name]; ok {
		return typ, true, nil
	}
	var eligible bool
	for table := range d.positions[0].tables {
		if err := ctx.Err(); err != nil {
			return Type{}, false, err
		}
		if !d.matches(table) {
			continue
		}
		eligible = true
		if col, ok := table.Properties[name]; ok {
			return d.rememberType(name, table.columns[col].typ), true, nil
		}
	}
	// Mutually exclusive labels on a repeated variable give a typed empty
	// relation. Use the declared property type from any occurrence in this case.
	if !eligible {
		for _, pos := range d.positions {
			for table := range pos.tables {
				if err := ctx.Err(); err != nil {
					return Type{}, false, err
				}
				if col, ok := table.Properties[name]; ok {
					return d.rememberType(name, table.columns[col].typ), true, nil
				}
			}
		}
	}
	return Type{}, false, nil
}

func (d *graphVariableDomain) rememberType(name string, typ Type) Type {
	if d.missingTypes == nil {
		d.missingTypes = make(map[string]Type)
	}
	typ.Table = ""
	typ.AutoIncr = false
	typ.NotNullable = false
	d.missingTypes[name] = typ
	return typ
}
