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

// Per-statement planning budgets shared by every GRAPH_TABLE in a statement.
// They bound planning work and memory; they do not limit the hop count.
const (
	graphCandidateBudget = 4096 // candidate inspections during enumeration
	graphBranchBudget    = 256  // completed assignments, one UNION ALL branch each
	graphNodeBudget      = 8192 // graph-generated relational plan nodes
)

type graphPlanBudget struct{ extensions, branches, nodes int }

func newGraphPlanBudget() graphPlanBudget {
	return graphPlanBudget{extensions: graphCandidateBudget, branches: graphBranchBudget, nodes: graphNodeBudget}
}

// charge reserves cost units from one budget before the work is done. It also
// observes statement cancellation.
func (b *graphPlanBudget) charge(ctx context.Context, remaining *int, cost int, resource string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cost > *remaining {
		return moerr.NewInvalidInputf(ctx, "GRAPH_TABLE %s budget exceeded", resource)
	}
	*remaining -= cost
	return nil
}

// graphPathAssignment gives every element of one path pattern its table.
type graphPathAssignment struct {
	start *GraphElementTable
	hops  []graphPathHop
}

// graphPathHop is one hop of a complete assignment. reverse means the edge is
// traversed from its declared destination to its declared source.
type graphPathHop struct {
	edge        *GraphEdgeTable
	destination *GraphElementTable
	reverse     bool
}

func (h graphPathHop) endpoints() (from, to graphEndpoint) {
	if h.reverse {
		return h.edge.destination, h.edge.source
	}
	return h.edge.source, h.edge.destination
}

type graphPatternPlanner struct {
	builder   *QueryBuilder
	ctx       *BindContext
	database  string
	graph     *PropertyGraph
	pattern   *tree.GraphTable
	query     tree.SelectStatement
	positions []graphPosition // of each path: source, then edge and destination of each hop
	offsets   []int           // first position of each path
	domains   map[string]*graphVariableDomain
	exprs     *graphExprPlan
}

// graphAssignments maps each named variable to its element table during
// enumeration. A repeated variable must keep its first element table.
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
	if err := p.reserveBranchNodes(ctx); err != nil {
		return 0, err
	}
	if err := p.resolvePositions(ctx); err != nil {
		return 0, err
	}
	if err := p.planExprs(ctx); err != nil {
		return 0, err
	}
	budget := p.builder.graphBudget
	if p.exprs.deferred {
		// The outer query: a derived-table projection, a filter, an
		// aggregation or window, and the final projection. Numbering matches
		// adds a window and a projection.
		cost := 4
		if p.exprs.matchNumber != "" {
			cost += 2
		}
		if err := budget.charge(ctx, &budget.nodes, cost, "plan node"); err != nil {
			return 0, err
		}
	}
	if err := p.walkPaths(ctx, nil, make(graphAssignments)); err != nil {
		return 0, err
	}
	if p.query == nil {
		// No assignment connects the endpoints. Still bind every predicate and
		// projection, and return zero rows of the declared output schema.
		empty := make([]graphPathAssignment, len(p.pattern.Paths))
		for i, path := range p.pattern.Paths {
			at := p.positions[p.offsets[i]:]
			empty[i].start = at[0].vertices[0]
			for j, hop := range path.Hops {
				// An unlabeled edge of a graph without edge tables has no candidate.
				// An edge of no table, distinct at every hop, stands in for it.
				edge := &GraphEdgeTable{}
				if edges := at[2*j+1].edges; len(edges) > 0 {
					edge = edges[0]
				}
				empty[i].hops = append(empty[i].hops, graphPathHop{
					edge:        edge,
					destination: at[2*j+2].vertices[0],
					reverse:     hop.Direction == tree.GraphIncoming,
				})
			}
		}
		clause, err := p.lower(ctx, empty, true)
		if err != nil {
			return 0, err
		}
		p.query = clause
	}
	if p.exprs.deferred {
		p.query = p.exprs.outer(p.query)
	}
	id, _, err := p.builder.buildTable(&tree.Select{Select: p.query}, p.ctx, nil)
	return id, err
}

// reserveBranchNodes reserves the general shape of one branch before building
// it: a filter and projection, a scan per path and a join between paths, two
// scans and two joins per hop, and a UNION ALL node for every branch after the
// first.
func (p *graphPatternPlanner) reserveBranchNodes(ctx context.Context) error {
	cost := 1 + 2*len(p.pattern.Paths)
	for _, path := range p.pattern.Paths {
		cost += 4 * len(path.Hops)
	}
	if p.query != nil {
		cost++
	}
	budget := p.builder.graphBudget
	return budget.charge(ctx, &budget.nodes, cost, "plan node")
}

// walkPaths assigns the path patterns one after another. They share their
// variables, so a later path extends the assignment of the earlier ones. Every
// complete assignment becomes one UNION ALL branch.
func (p *graphPatternPlanner) walkPaths(ctx context.Context, done []graphPathAssignment, assigned graphAssignments) error {
	budget := p.builder.graphBudget
	if len(done) < len(p.pattern.Paths) {
		source := p.pattern.Paths[len(done)].Source
		for _, start := range p.positions[p.offsets[len(done)]].vertices {
			if err := budget.charge(ctx, &budget.extensions, 1, "candidate inspection"); err != nil {
				return err
			}
			ok, added := assigned.enter(source, start)
			if !ok {
				continue
			}
			if err := p.walk(ctx, done, start, start, nil, assigned); err != nil {
				return err
			}
			if added {
				delete(assigned, source.Variable.Compare())
			}
		}
		return nil
	}
	if err := budget.charge(ctx, &budget.branches, 1, "completed assignment"); err != nil {
		return err
	}
	if p.query != nil {
		if err := p.reserveBranchNodes(ctx); err != nil {
			return err
		}
	}
	clause, err := p.lower(ctx, done, false)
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

// walk extends the assignment of the path after done by one hop at a time.
func (p *graphPatternPlanner) walk(ctx context.Context, done []graphPathAssignment, start, current *GraphElementTable, path []graphPathHop, assigned graphAssignments) error {
	pattern := &p.pattern.Paths[len(done)]
	hops := pattern.Hops
	budget := p.builder.graphBudget
	if len(path) == len(hops) {
		return p.walkPaths(ctx, append(done, graphPathAssignment{start: start, hops: path}), assigned)
	}
	hop := hops[len(path)]
	source := pattern.Source.Variable
	if len(path) > 0 {
		source = hops[len(path)-1].Destination.Variable
	}
	dest := hop.Destination.Variable
	selfLoop := source != nil && dest != nil && source.Compare() == dest.Compare()
	for _, edge := range p.positions[p.offsets[len(done)]+2*len(path)+1].edges {
		for _, reverse := range [...]bool{false, true} {
			if (reverse && hop.Direction == tree.GraphOutgoing) || (!reverse && hop.Direction == tree.GraphIncoming) {
				continue
			}
			// A repeated endpoint requires identity, which the reverse branch
			// of an either-direction hop excludes. Prune it before recursion.
			if reverse && hop.Direction == tree.GraphEither && selfLoop {
				continue
			}
			if err := budget.charge(ctx, &budget.extensions, 1, "candidate inspection"); err != nil {
				return err
			}
			next := graphPathHop{edge: edge, reverse: reverse}
			from, to := next.endpoints()
			if from.vertex != current || !to.vertex.matchesLabels(hop.Destination.Labels) {
				continue
			}
			next.destination = to.vertex
			ok, edgeAdded := assigned.enter(hop.Edge, &edge.GraphElementTable)
			if !ok {
				continue
			}
			ok, vertexAdded := assigned.enter(hop.Destination, next.destination)
			if ok {
				if err := p.walk(ctx, done, start, next.destination, append(path, next), assigned); err != nil {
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

func graphFalse() tree.Expr { return graphBool(false) }

func graphBool(b bool) tree.Expr {
	if b {
		return tree.NewNumVal(true, "true", false, tree.P_bool)
	}
	return tree.NewNumVal(false, "false", false, tree.P_bool)
}

func graphAnd(a, b tree.Expr) tree.Expr {
	if a == nil {
		return b
	}
	return tree.NewAndExpr(a, b)
}

func graphColumn(alias, column string) *tree.UnresolvedName {
	return tree.NewUnresolvedName(tree.NewCStr(alias, 1), tree.NewCStr(column, 1))
}

// graphIdentity compares two occurrences by element identity: the same element
// alias and SQL equality on every component of its key.
func graphIdentity(left, right graphVariable) tree.Expr {
	if left.table != right.table {
		return graphFalse()
	}
	var eq tree.Expr
	for _, key := range left.table.key {
		eq = graphAnd(eq, tree.NewComparisonExpr(tree.EQUAL, graphColumn(left.alias, key), graphColumn(right.alias, key)))
	}
	return eq
}

// graphEndpointCondition joins an edge occurrence to a vertex occurrence on
// every endpoint key pair. An endpoint of another element table cannot match.
func graphEndpointCondition(endpoint graphEndpoint, vertex, edge graphVariable) tree.Expr {
	if endpoint.vertex != vertex.table {
		return graphFalse()
	}
	var cond tree.Expr
	for i, column := range endpoint.columns {
		cond = graphAnd(cond, tree.NewComparisonExpr(tree.EQUAL, graphColumn(vertex.alias, vertex.table.key[i]), graphColumn(edge.alias, column)))
	}
	return cond
}

// graphScanAlias names a scan after its graph variable, or its element alias
// when the element is anonymous, and its pattern position. The name is private
// to the generated relational query and keeps EXPLAIN readable.
func graphScanAlias(el tree.GraphElement, table *GraphElementTable, position int) string {
	base := table.alias
	if el.Variable != nil {
		base = el.Variable.Compare()
	}
	return base + "_" + strconv.Itoa(position)
}

// lower builds one relational branch for a complete assignment. When empty is
// set, the branch only types the output and returns no rows.
func (p *graphPatternPlanner) lower(ctx context.Context, paths []graphPathAssignment, empty bool) (*tree.SelectClause, error) {
	g := p.pattern
	scan := func(table *GraphElementTable, alias string) tree.TableExpr {
		p.builder.recordGraphAccess(p.ctx, p.database, table.table)
		name := tree.NewTableName(tree.Identifier(table.table),
			tree.ObjectNamePrefix{ExplicitSchema: true, SchemaName: tree.Identifier(p.database)}, nil)
		if p.builder.graphScans == nil {
			p.builder.graphScans = make(map[*tree.TableName]struct{})
		}
		p.builder.graphScans[name] = struct{}{}
		return tree.NewAliasedTableExpr(name, alias, nil)
	}
	join := func(left, right tree.TableExpr, on tree.Expr) tree.TableExpr {
		return &tree.JoinTableExpr{JoinType: tree.JOIN_TYPE_INNER, Left: left, Right: right, Cond: &tree.OnJoinCond{Expr: on}}
	}
	scope := newGraphScope(p.domains)
	var filter tree.Expr
	if empty {
		filter = graphFalse()
	}
	bind := func(el tree.GraphElement, v graphVariable, position int) error {
		local := scope.local()
		if el.Variable != nil {
			name := el.Variable.Compare()
			v.domain = p.domains[name]
			if first, seen := scope.vars[name]; !seen {
				scope.vars[name] = v
			} else if first.alias != v.alias {
				filter = graphAnd(filter, graphIdentity(first, v))
			}
			local.vars[name] = v
		}
		if el.Where != nil && !p.exprs.deferPredicate[position] {
			expr, err := local.rewrite(ctx, el.Where.Expr)
			if err != nil {
				return err
			}
			filter = graphAnd(filter, expr)
		}
		return nil
	}

	// Enumeration has matched every occurrence of a vertex variable to one
	// element table, whose complete primary key identifies a single row. A
	// later occurrence therefore reads the scan of the first one.
	share := p.builder.canShareGraphScan(p.ctx)
	vertex := func(el tree.GraphElement, table *GraphElementTable, position int) (v graphVariable, reuse bool) {
		if share && el.Variable != nil {
			if first, seen := scope.vars[el.Variable.Compare()]; seen && first.table == table {
				return first, true
			}
		}
		return graphVariable{alias: graphScanAlias(el, table, position), table: table}, false
	}

	var from tree.TableExpr
	for k, assigned := range paths {
		pattern, offset := &g.Paths[k], p.offsets[k]
		current, reuse := vertex(pattern.Source, assigned.start, offset)
		switch {
		case from == nil:
			from = scan(current.table, current.alias)
		case !reuse:
			// The filter of a variable shared with an earlier path connects them.
			from = &tree.JoinTableExpr{JoinType: tree.JOIN_TYPE_CROSS, Left: from, Right: scan(current.table, current.alias)}
		}
		if err := bind(pattern.Source, current, offset); err != nil {
			return nil, err
		}
		for i, step := range assigned.hops {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			hop := pattern.Hops[i]
			at := offset + 2*i + 1
			next, reuse := vertex(hop.Destination, step.destination, at+1)
			edge := graphVariable{alias: graphScanAlias(hop.Edge, &step.edge.GraphElementTable, at), table: &step.edge.GraphElementTable}
			left, right := step.endpoints()
			shareLeft, err := p.builder.graphEdgeUsesVertexRow(p.ctx, p.database, current.table, step.edge, left)
			if err != nil {
				return nil, err
			}
			shareRight := false
			if !shareLeft {
				if shareRight, err = p.builder.graphEdgeUsesVertexRow(p.ctx, p.database, next.table, step.edge, right); err != nil {
					return nil, err
				}
			}
			// A proven key-to-itself endpoint makes the edge and that vertex the
			// same stored row. Their graph roles keep separate label and property maps.
			switch {
			case shareLeft:
				edge.alias = current.alias
			case shareRight:
				edge.alias = next.alias
			}
			switch {
			case reuse && shareLeft:
				filter = graphAnd(filter, graphEndpointCondition(right, next, edge))
			case reuse && shareRight:
				filter = graphAnd(filter, graphEndpointCondition(left, current, edge))
			case edge.table.table == "":
				if !reuse {
					from = join(from, scan(next.table, next.alias), graphFalse())
				}
			case reuse:
				// Both ends are scanned already. Keeping both equalities together
				// lets the optimizer filter the edge scan.
				on := graphAnd(graphEndpointCondition(left, current, edge), graphEndpointCondition(right, next, edge))
				from = join(from, scan(edge.table, edge.alias), on)
			default:
				if !shareLeft {
					from = join(from, scan(edge.table, edge.alias), graphEndpointCondition(left, current, edge))
				}
				if !shareRight {
					from = join(from, scan(next.table, next.alias), graphEndpointCondition(right, next, edge))
				}
			}
			if hop.Direction == tree.GraphEither && step.reverse && current.table == next.table {
				// The forward orientation already matched this edge when it is a
				// self-loop; count it once per edge key.
				filter = graphAnd(filter, tree.NewNotExpr(graphIdentity(current, next)))
			}
			if err := bind(hop.Edge, edge, at); err != nil {
				return nil, err
			}
			if err := bind(hop.Destination, next, at+1); err != nil {
				return nil, err
			}
			current = next
		}
	}
	if g.Where != nil && !p.exprs.deferPredicate[len(p.exprs.deferPredicate)-1] {
		expr, err := scope.rewrite(ctx, g.Where.Expr)
		if err != nil {
			return nil, err
		}
		filter = graphAnd(filter, expr)
	}
	columns, err := p.exprs.branchColumns(ctx, scope, g.Columns)
	if err != nil {
		return nil, err
	}
	clause := &tree.SelectClause{From: &tree.From{Tables: tree.TableExprs{from}}, Exprs: columns}
	if filter != nil {
		clause.Where = &tree.Where{Type: tree.AstWhere, Expr: filter}
	}
	return clause, nil
}
