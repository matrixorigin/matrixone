// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"maps"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// startKeys returns a CTE that holds the keys of the vertices of start that
// pass the conditions with a subquery of the start of a path search, or nil
// when there are none. The search starts from those vertices only.
//
// The CTE evaluates the conditions as a pattern without a quantifier evaluates
// them after its branches: over a derived table of the properties of the start
// they read. The search declares it in a WITH clause of its own, whose scope is
// that of the WITH clause of the GRAPH_TABLE, and so the scope of the query
// over the branches: the names of the subqueries resolve as there, and none
// reaches a scan of the start table. They are bound once. Declared beside the
// search, before it, the CTE would hide the name of the search from a nested
// GRAPH_TABLE that gives its own search that name.
//
//	SELECT graph_table.start_0 FROM (
//	    SELECT v.id AS start_0, v.name AS `a.name` FROM t AS v WHERE <cheap conditions over v>
//	) AS graph_table
//	WHERE <conditions with a subquery over graph_table>
//
// restrict, if not nil, gives a condition over the alias of the scan of start
// that the anchor of the search also requires, such as an edge to leave the
// start by: a subquery reads no start that the search could not start from,
// as in the anchor of a pattern without a quantifier.
func (p *graphPatternPlanner) startKeys(ctx context.Context, path int, start *GraphElementTable, restrict func(alias string) tree.Expr) (*tree.CTE, error) {
	filter := p.startFilters[p.offsets[path]]
	if len(filter.keyed) == 0 {
		return nil, nil
	}
	const scanAlias = "start vertex"
	// The conditions without a subquery that may be evaluated again filter the
	// scan, as they do in the anchor: the subqueries read only the starts that
	// pass them, as in a pattern without a quantifier.
	var scanned tree.Expr
	for _, condition := range filter.both {
		expr, _, _, err := p.rewriteStart(ctx, path, start, scanAlias, condition)
		if err != nil {
			return nil, err
		}
		scanned = graphAnd(scanned, expr)
	}
	if restrict != nil {
		scanned = graphAnd(scanned, restrict(scanAlias))
	}
	// A scan, a projection and the derived table; a filter and a projection
	// over it; and the semi-join of the search.
	budget := p.builder.graphBudget
	if err := budget.charge(ctx, &budget.nodes, 6, "plan node"); err != nil {
		return nil, err
	}

	plan := &graphExprPlan{deferred: true, alias: "graph_table", slotIndex: make(map[graphSlotKey]int), slotNames: maps.Clone(p.reserved)}
	for i := 1; p.aliases[plan.alias]; i++ {
		plan.alias = "graph_table_" + strconv.Itoa(i)
	}
	var local string
	if variable := p.pattern.Paths[path].Source.Variable; variable != nil {
		local = variable.Compare()
	}
	r := graphExprRewriter{ctx: ctx, variables: p.domains, values: plan.slotValues(ctx, p, true, local)}
	var where tree.Expr
	for _, condition := range filter.keyed {
		expr, err := r.rewriteGraphExpr(condition)
		if err != nil {
			return nil, err
		}
		where = graphAnd(where, expr)
	}
	if len(plan.slots) == 0 {
		plan.placeholder = plan.uniqueName("graph_match")
	}

	scope := newGraphScope(p.domains)
	if local != "" {
		scope.vars[local] = graphVariable{domain: p.domains[local], alias: scanAlias, table: start}
	}
	slots, err := plan.branchColumns(ctx, scope, nil)
	if err != nil {
		return nil, err
	}
	var keys, row tree.SelectExprs
	cte := &tree.CTE{Name: &tree.AliasClause{Alias: tree.Identifier(p.relationName(graphSearchName + strconv.Itoa(path) + " starts from " + start.alias))}}
	for i, column := range start.key {
		name := plan.uniqueName(graphSearchStart(i))
		keys = append(keys, tree.SelectExpr{Expr: graphColumn(scanAlias, column), As: tree.NewCStr(name, 1)})
		row = append(row, tree.SelectExpr{Expr: graphColumn(plan.alias, name)})
		cte.Name.Cols = append(cte.Name.Cols, tree.Identifier(graphSearchStart(i)))
	}
	inner := &tree.SelectClause{From: &tree.From{Tables: tree.TableExprs{p.scan(start, scanAlias)}}, Exprs: append(keys, slots...)}
	if scanned != nil {
		inner.Where = &tree.Where{Type: tree.AstWhere, Expr: scanned}
	}
	derived := tree.NewAliasedTableExpr(&tree.ParenTableExpr{Expr: &tree.Select{Select: inner}}, plan.alias, nil)
	outer := &tree.SelectClause{From: &tree.From{Tables: tree.TableExprs{derived}}, Exprs: row, Where: &tree.Where{Type: tree.AstWhere, Expr: where}}
	cte.Stmt = &tree.Select{Select: outer}
	return cte, nil
}

// startKeyed joins a scan of start with the CTE of startKeys on the key.
func startKeyed(keys, alias string, start *GraphElementTable) tree.Expr {
	var on tree.Expr
	for i, column := range start.key {
		on = graphAnd(on, tree.NewComparisonExpr(tree.EQUAL, graphColumn(alias, column), graphColumn(keys, graphSearchStart(i))))
	}
	return on
}

// graphFollow takes the edge of a step from the vertex whose scan has an alias,
// as in the search: it returns the tables, their conditions and the key of the
// vertex the edge leads to.
type graphFollow func(tables tree.TableExpr, step graphSearchStep, alias string) (tree.TableExpr, tree.Expr, func(int) tree.Expr, error)

// firstStarts gives the condition that a start, under an alias, has an edge of
// the first step of a search: its key is among those of the vertices the
// anchor of the search leaves by that step. A volatile edge predicate is left
// to the anchor, which evaluates it once per edge; any edge then counts.
func (p *graphPatternPlanner) firstStarts(follow graphFollow, start *GraphElementTable, first graphSearchStep) (func(alias string) tree.Expr, error) {
	const leaving = "first vertex"
	tables, where, _, err := follow(p.scan(start, leaving), first, leaving)
	if err != nil {
		return nil, err
	}
	clause := &tree.SelectClause{From: &tree.From{Tables: tree.TableExprs{tables}}, Exprs: make(tree.SelectExprs, 0, len(start.key))}
	for _, column := range start.key {
		clause.Exprs = append(clause.Exprs, tree.SelectExpr{Expr: graphColumn(leaving, column)})
	}
	if where != nil {
		clause.Where = &tree.Where{Type: tree.AstWhere, Expr: where}
	}
	return func(alias string) tree.Expr {
		exprs := make(tree.Exprs, len(start.key))
		for i, column := range start.key {
			exprs[i] = graphColumn(alias, column)
		}
		left := exprs[0]
		if len(exprs) > 1 {
			left = tree.NewTuple(exprs)
		}
		return tree.NewComparisonExpr(tree.IN, left, &tree.Subquery{Select: &tree.Select{Select: clause}})
	}, nil
}
