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
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type graphPlanBudget struct{ extensions, branches, nodes int }

func chargeGraphBudget(ctx context.Context, remaining *int, cost int, resource string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cost > *remaining {
		return moerr.NewInvalidInputf(ctx, "GRAPH_TABLE %s budget exceeded", resource)
	}
	*remaining -= cost
	return nil
}

type graphPathHop struct {
	edge        *GraphEdgeTable
	destination *GraphElementTable
	reverse     bool
}

func (h graphPathHop) endpoints() (GraphEndpoint, GraphEndpoint) {
	if h.reverse {
		return h.edge.Destination, h.edge.Source
	}
	return h.edge.Source, h.edge.Destination
}

type graphPatternPlanner struct {
	builder  *QueryBuilder
	ctx      *BindContext
	database string
	graph    *PropertyGraph
	pattern  *tree.GraphTable
	query    tree.SelectStatement
	options  []graphElementOptions // source, then edge and vertex per hop
	sources  map[string]bool       // distinct logical reads across lowered branches
	domains  map[string]*graphVariableDomain
}

// Distinct element aliases carry distinct identities, even on the same base table.
// During enumeration, each variable can only extend its original element mapping.
type graphAssignments map[string]*GraphElementTable

func (a graphAssignments) enter(el tree.GraphElement, table *GraphElementTable) (accepted, added bool) {
	if el.Variable == nil {
		return true, false
	}
	name := el.Variable.Compare()
	if prev, seen := a[name]; seen {
		return prev == table, false
	}
	a[name] = table
	return true, true
}

func (p *graphPatternPlanner) build() (int32, error) {
	ctx := p.builder.GetContext()
	g := p.pattern
	// Every match, including a disconnected one, needs at least one branch.
	// Check its cost before allocating per-position metadata or recursing.
	if err := p.reserveBranchNodes(ctx); err != nil {
		return 0, err
	}
	if err := p.resolveLabels(ctx); err != nil {
		return 0, err
	}
	p.sources = make(map[string]bool)
	starts := p.options[0].vertices
	for _, src := range starts {
		if err := chargeGraphBudget(ctx, &p.builder.graphBudget.extensions, 1, "candidate extension"); err != nil {
			return 0, err
		}
		assignments := make(graphAssignments)
		assignments.enter(g.Source, src)
		if err := p.walk(ctx, src, src, nil, assignments); err != nil {
			return 0, err
		}
	}
	if p.query == nil {
		// A valid but disconnected pattern still binds every predicate and returns
		// the declared output schema, including properties absent on this branch.
		for _, position := range p.options {
			for table := range position.tables {
				p.recordSource(table)
			}
		}
		path := make([]graphPathHop, 0, len(g.Hops))
		for i, hop := range g.Hops {
			path = append(path, graphPathHop{edge: p.options[2*i+1].edges[0], destination: p.options[2*i+2].vertices[0], reverse: hop.Direction == tree.GraphIncoming})
		}
		clause, err := p.lower(ctx, starts[0], path, true)
		if err != nil {
			return 0, err
		}
		p.query = clause
	}
	id, _, err := p.builder.buildTable(&tree.Select{Select: p.query}, p.ctx, nil)
	return id, err
}

func (p *graphPatternPlanner) reserveBranchNodes(ctx context.Context) error {
	// Reserve the unoptimized relational shape: initial scan, filter, project,
	// and up to two scans and two joins per hop. A later branch also needs UNION ALL.
	cost := 3 + 4*len(p.pattern.Hops)
	if p.query != nil {
		cost++
	}
	return chargeGraphBudget(ctx, &p.builder.graphBudget.nodes, cost, "plan node")
}

func (p *graphPatternPlanner) walk(ctx context.Context, start, current *GraphElementTable, path []graphPathHop, assigned graphAssignments) error {
	if len(path) == len(p.pattern.Hops) {
		if err := chargeGraphBudget(ctx, &p.builder.graphBudget.branches, 1, "completed branch"); err != nil {
			return err
		}
		if p.query != nil {
			if err := p.reserveBranchNodes(ctx); err != nil {
				return err
			}
		}
		clause, err := p.lower(ctx, start, path, false)
		if err != nil {
			return err
		}
		if p.query == nil {
			p.query = clause
		} else {
			p.query = tree.NewUnionClause(tree.UNION, p.query, clause, true)
		}
		return nil
	}
	hop := p.pattern.Hops[len(path)]
	for _, edge := range p.options[2*len(path)+1].edges {
		for _, reverse := range [...]bool{false, true} {
			if (reverse && hop.Direction == tree.GraphOutgoing) || (!reverse && hop.Direction == tree.GraphIncoming) {
				continue
			}
			if err := chargeGraphBudget(ctx, &p.builder.graphBudget.extensions, 1, "candidate extension"); err != nil {
				return err
			}
			next := graphPathHop{edge: edge, reverse: reverse}
			left, right := next.endpoints()
			if left.Vertex != current || !right.Vertex.matchesLabels(hop.Destination.Labels) {
				continue
			}
			next.destination = right.Vertex
			ok, edgeAdded := assigned.enter(hop.Edge, &edge.GraphElementTable)
			if !ok {
				continue
			}
			ok, vertexAdded := assigned.enter(hop.Destination, next.destination)
			if ok {
				if err := p.walk(ctx, start, next.destination, append(path, next), assigned); err != nil {
					return err
				}
			}
			if vertexAdded {
				delete(assigned, hop.Destination.Variable.Compare())
			}
			if edgeAdded {
				delete(assigned, hop.Edge.Variable.Compare())
			}
		}
	}
	return nil
}

func graphIdentity(left, right graphVariable) tree.Expr {
	if left.table != right.table {
		return tree.NewNumVal(false, "false", false, tree.P_bool)
	}
	var eq tree.Expr
	for _, key := range left.table.Key {
		eq = graphAnd(eq, tree.NewComparisonExpr(tree.EQUAL, graphColumn(left.alias, key), graphColumn(right.alias, key)))
	}
	return eq
}

// Record matched relations before building joins. Endpoint reuse only removes
// an alias when the edge and vertex read the same physical relation.
func (p *graphPatternPlanner) recordSource(table *GraphElementTable) {
	if p.sources[table.Table] {
		return
	}
	p.sources[table.Table] = true
	p.builder.qry.CatalogDependencies = appendPrepareSchemas(p.builder.qry.CatalogDependencies, &ObjectRef{
		Obj: propertyGraphSourceDependencyID, SchemaName: p.database, ObjName: table.Table, Snapshot: p.ctx.snapshot,
	})
}

func (p *graphPatternPlanner) lower(ctx context.Context, start *GraphElementTable, path []graphPathHop, empty bool) (*tree.SelectClause, error) {
	scan := func(table *GraphElementTable, alias string) tree.TableExpr {
		p.recordSource(table)
		base := tree.NewTableName(tree.Identifier(table.Table), tree.ObjectNamePrefix{ExplicitSchema: true, SchemaName: tree.Identifier(p.database)}, nil)
		return tree.NewAliasedTableExpr(base, alias, nil)
	}
	join := func(left, right tree.TableExpr, on tree.Expr) tree.TableExpr {
		return &tree.JoinTableExpr{JoinType: tree.JOIN_TYPE_INNER, Left: left, Right: right, Cond: &tree.OnJoinCond{Expr: on}}
	}
	scope := make(graphScope)
	var filter tree.Expr
	if empty {
		filter = tree.NewNumVal(false, "false", false, tree.P_bool)
	}
	bind := func(el tree.GraphElement, v graphVariable) error {
		local := make(graphScope)
		if el.Variable != nil {
			name := el.Variable.Compare()
			v.domain = p.domains[name]
			if prev, ok := scope[name]; ok {
				filter = graphAnd(filter, graphIdentity(prev, v))
			} else {
				scope[name] = v
			}
			local[name] = v
		}
		if el.Where != nil {
			expr, err := local.scalar(ctx, el.Where.Expr)
			if err != nil {
				return err
			}
			filter = graphAnd(filter, expr)
		}
		return nil
	}
	current := graphVariable{alias: "src", table: start}
	from := scan(start, current.alias)
	if err := bind(p.pattern.Source, current); err != nil {
		return nil, err
	}
	for i, step := range path {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hop := p.pattern.Hops[i]
		suffix := ""
		if i > 0 {
			suffix = strconv.Itoa(i + 1)
		}
		next := graphVariable{alias: "dst" + suffix, table: step.destination}
		edge := graphVariable{alias: "edge" + suffix, table: &step.edge.GraphElementTable}
		left, right := step.endpoints()
		shareLeft, err := p.builder.graphEdgeUsesVertexRow(p.ctx, p.database, current.table, step.edge, left)
		if err != nil {
			return nil, err
		}
		shareRight := false
		if !shareLeft {
			shareRight, err = p.builder.graphEdgeUsesVertexRow(p.ctx, p.database, next.table, step.edge, right)
			if err != nil {
				return nil, err
			}
		}
		// A proven PK-to-itself endpoint makes its vertex and edge the same
		// physical row. Their graph variables still have separate property maps.
		switch {
		case shareLeft:
			edge.alias = current.alias
		case shareRight:
			edge.alias = next.alias
		}
		if !shareLeft {
			on, err := graphEndpointCondition(ctx, left, current.table, edge.alias, current.alias, false)
			if err != nil {
				return nil, err
			}
			from = join(from, scan(edge.table, edge.alias), on)
		}
		if !shareRight {
			on, err := graphEndpointCondition(ctx, right, next.table, edge.alias, next.alias, shareLeft)
			if err != nil {
				return nil, err
			}
			from = join(from, scan(next.table, next.alias), on)
		}
		if hop.Direction == tree.GraphEither && step.reverse && current.table == next.table {
			// The forwards branch already includes the same edge on a self-loop.
			filter = graphAnd(filter, tree.NewNotExpr(graphIdentity(current, next)))
		}
		if err := bind(hop.Edge, edge); err != nil {
			return nil, err
		}
		if err := bind(hop.Destination, next); err != nil {
			return nil, err
		}
		current = next
	}
	if p.pattern.Where != nil {
		expr, err := scope.scalar(ctx, p.pattern.Where.Expr)
		if err != nil {
			return nil, err
		}
		filter = graphAnd(filter, expr)
	}
	columns := make(tree.SelectExprs, 0, len(p.pattern.Columns))
	for _, col := range p.pattern.Columns {
		if col.As == nil || col.As.Empty() {
			return nil, moerr.NewInvalidInput(ctx, "GRAPH_TABLE output requires a column alias")
		}
		expr, err := scope.scalar(ctx, col.Expr)
		if err != nil {
			return nil, err
		}
		columns = append(columns, tree.SelectExpr{Expr: expr, As: col.As})
	}
	clause := &tree.SelectClause{From: &tree.From{Tables: tree.TableExprs{from}}, Exprs: columns}
	if filter != nil {
		clause.Where = &tree.Where{Type: tree.AstWhere, Expr: filter}
	}
	return clause, nil
}
