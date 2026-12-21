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
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// graphSearch finds one shortest path from every vertex of a start table to
// every vertex it reaches, for a path pattern
//
//	ANY SHORTEST (a)-[e]->{n,m}(b)
//
// It is a recursive CTE that advances one edge per round:
//
//	WITH RECURSIVE search(start, vertex, hops, phase) AS (
//	    SELECT a.id, a.id, 0, 0 FROM a WHERE <predicate of a>
//	    UNION DISTINCT
//	    SELECT s.start, e.dst, s.hops + 1, least(s.hops + 1, n)
//	    FROM search s JOIN t ON t.id = s.vertex JOIN e ON e.src = t.id
//	    WHERE <predicate of e> AND s.hops < m)
//
// which deduplicates on (start, vertex, phase). Rounds run breadth-first, so
// the first row of a key has the fewest hops, and the recursion ends when a
// round reaches nothing new. The phase keeps a vertex first reached in fewer
// than n hops apart from the same vertex reached in n or more, so that the
// rows of phase n hold the shortest walks within the bounds. It is left out
// when n is 0.
//
// A path of at least one edge starts with the first edge instead: the anchor
// joins a with e and has no row for a alone, which is no result then. An
// ordinary join also runs in parallel, which a step of the recursion does not.
// If several edge tables leave the start, the anchor remains the start itself,
// so that its predicate is evaluated once.
//
// An edge without a target, whose key is NULL, is left out. An edge may also
// point to a vertex that does not exist. Such a row is kept, but
// the join with t lets no path continue from it, and the branches join the ends
// with their tables. Checking a vertex when it is left, and not when an edge
// reaches it, checks it once and not for every edge that points to it. Such a
// row can make a round of its own, so the search is not limited by
// cte_max_recursion_depth (see MergeCTE): it ends by itself, when a round
// reaches no new key.
//
// That holds while the key of the edge keeps its value in the type of the
// vertex key: the same type, or a narrower integer. Otherwise the conversion
// can make a key that no vertex has into one that a vertex has, such as 2.125
// into 2. Such an edge is joined with its vertex by SQL equality, as in an
// ordinary pattern, and the row takes the key of the vertex.
//
// The edges may connect several vertex tables. A row then has the key columns
// of every reachable table, NULL except for its own, and the number of its
// table.
type graphSearch struct {
	name        string
	start       *GraphElementTable
	tables      []*GraphElementTable // start, then the others in the order they are reached
	number      map[*GraphElementTable]int
	steps       []graphSearchStep
	least, most int // most is negative without an upper bound
}

// graphSearchStep is one edge table in one direction.
type graphSearchStep struct {
	edge    *GraphEdgeTable
	reverse bool
}

func (s graphSearchStep) endpoints() (from, to graphEndpoint) {
	return graphPathHop{edge: s.edge, reverse: s.reverse}.endpoints()
}

// graphSearchName starts the names of the CTEs and their aliases. No table
// name of the generated query contains a space.
const graphSearchName = "any shortest "

// searchName names the CTE of a search. The CTEs are visible to every
// subquery of the GRAPH_TABLE, nested GRAPH_TABLEs included, so the name
// avoids every table name the GRAPH_TABLE reads, in any case, and the names
// of the other searches. It also avoids the CTE names of the enclosing WITH
// clauses: a later CTE of a WITH is not in scope in an earlier one, and there
// also hides a CTE of its name that the earlier one declares.
func (p *graphPatternPlanner) searchName(path int, start *GraphElementTable) string {
	return p.relationName(graphSearchName + strconv.Itoa(path) + " from " + start.alias)
}

// relationName returns base, or base with a number after it, as a name that
// no relation the GRAPH_TABLE reads or makes has.
func (p *graphPatternPlanner) relationName(base string) string {
	if p.relations == nil {
		p.relations = make(map[string]bool)
		visited := make(map[treeClonePointer]reflect.Value)
		cloneTreeValue(reflect.ValueOf(p.pattern), visited)
		for key, node := range visited {
			if key.typ == reflect.TypeFor[*tree.TableName]() {
				p.relations[strings.ToLower(string(node.Interface().(*tree.TableName).ObjectName))] = true
			}
		}
		block := func(ref *CTERef) {
			if ref != nil {
				for name := range ref.blockByName {
					p.relations[strings.ToLower(name)] = true
				}
			}
		}
		for frame := p.ctx; frame != nil; frame = frame.parent {
			for name := range frame.cteByName {
				p.relations[strings.ToLower(name)] = true
			}
			block(frame.cteState.cte)
		}
		for region := p.ctx.cteOwnerChain; region != nil; region = region.next {
			block(region.cte)
		}
	}
	name := base
	for i := 1; p.relations[strings.ToLower(name)]; i++ {
		name = base + " " + strconv.Itoa(i)
	}
	p.relations[strings.ToLower(name)] = true
	return name
}

const (
	graphSearchHops  = "hops"
	graphSearchPhase = "phase"
	graphSearchTable = "table"
)

func graphSearchStart(key int) string { return "start_" + strconv.Itoa(key) }

func (s *graphSearch) column(table *GraphElementTable, key int) string {
	return fmt.Sprintf("vertex_%d_%d", s.number[table], key)
}

// several reports whether a row has to name its vertex table.
func (s *graphSearch) several() bool { return len(s.tables) > 1 }

type graphSearchKey struct {
	path  int
	start *GraphElementTable
}

// search returns the search of a path from one start table, which all branches
// that end in different tables share.
func (p *graphPatternPlanner) search(ctx context.Context, path int, start *GraphElementTable) (*graphSearch, error) {
	key := graphSearchKey{path: path, start: start}
	if s, ok := p.searches[key]; ok {
		return s, nil
	}
	s, err := p.newGraphSearch(ctx, path, start)
	if err != nil {
		return nil, err
	}
	if err := p.builder.graphBudget.charge(ctx, &p.builder.graphBudget.nodes, s.nodes(), "plan node"); err != nil {
		return nil, err
	}
	// The start filter has no subquery that could declare a table of this name.
	const startAlias = "start vertex"
	filter, err := p.startFilter(ctx, path, start, startAlias)
	if err != nil {
		return nil, err
	}
	cte, err := p.searchCTE(ctx, path, s, startAlias, filter)
	if err != nil {
		return nil, err
	}
	p.ctes = append(p.ctes, cte)
	if p.searches == nil {
		p.searches = make(map[graphSearchKey]*graphSearch)
	}
	p.searches[key] = s
	return s, nil
}

// graphStartFilter holds the predicates on the start vertex of a path search
// alone, which limit the vertices the search starts from.
type graphStartFilter struct {
	conditions []tree.Expr
	moved      []tree.Expr // of conditions, those the branches do not check
	both       []tree.Expr // of conditions, those the branches check too
	// keyed are the conditions with a subquery, which the search evaluates
	// through startKeys and the branches do not check.
	keyed []tree.Expr
	// check is what the branches evaluate on the start in place of the
	// predicate of its element pattern.
	check tree.Expr
}

// placeStartFilters places each condition on the start of a path search alone,
// of the predicate of its element pattern and of the graph predicate when it
// reads no other variable. The search starts from the vertices that pass.
//
// The branches check a cheap condition again, because it also filters their
// own scan of the start vertex. One with a volatile function is moved instead:
// it can give another answer each time, as in
//
//	rand() < 0.5
//
// Moving it changes nothing else, since the branches join every path with its
// start. It stays in place when the start has several tables, each of which is
// searched, and evaluates it, on its own.
//
// A condition with a subquery is evaluated by the query of startKeys, as a
// pattern without a quantifier evaluates it after its branches, and the search
// starts from the keys that query returns. Its names resolve as written there,
// and never reach a scan of the start table. That query reads each start once,
// so a volatile function in it is evaluated once per start too. When the start
// has several tables, each with a search of its own, the condition goes to the
// graph predicate instead, which binds it once: the searches then start from
// more vertices, but find the same paths for those that pass, since the start
// is part of what they deduplicate on. Each condition is read in one way only:
// a deferred graph predicate never checks one the search took.
func (p *graphPatternPlanner) placeStartFilters(ctx context.Context) error {
	var conditions, deferred []tree.Expr
	if p.pattern.Where != nil {
		conditions = graphConditions(p.pattern.Where.Expr)
	}
	checked := make([]bool, len(conditions)) // by a search, in place of the graph predicate
	for k, path := range p.pattern.Paths {
		if !path.AnyShortest {
			continue
		}
		position := p.offsets[k]
		single := len(p.positions[position].vertices) == 1
		place := func(e tree.Expr) (graphStartPlace, error) {
			_, subquery, volatile, err := p.rewriteStart(ctx, k, p.positions[position].vertices[0], "", e)
			switch {
			case err != nil:
				return graphStartElsewhere, err
			case subquery && single:
				return graphStartKeyed, nil
			case subquery:
				return graphStartDeferred, nil
			case volatile && !single:
				return graphStartChecked, nil
			case volatile:
				return graphStartMoved, nil
			}
			return graphStartBoth, nil
		}
		var filter graphStartFilter
		if path.Source.Where != nil {
			for _, condition := range graphConditions(path.Source.Where.Expr) {
				where, err := place(condition)
				if err != nil {
					return err
				}
				if where == graphStartDeferred {
					deferred = append(deferred, condition)
				}
				filter.add(where, condition)
			}
		}
		kept, keptChecked := conditions[:0:0], checked[:0:0]
		for i, condition := range conditions {
			// An error means that the condition reads something else.
			where, err := place(condition)
			switch {
			case err != nil, where == graphStartDeferred, where == graphStartChecked:
				// It stays in the graph predicate.
			case where == graphStartMoved, where == graphStartKeyed:
				filter.add(where, condition)
				continue
			default:
				// A cheap condition limits the other searches too.
				filter.add(where, condition)
				checked[i] = true
			}
			kept, keptChecked = append(kept, condition), append(keptChecked, checked[i])
		}
		conditions, checked = kept, keptChecked
		if p.startFilters == nil {
			p.startFilters = make(map[int]graphStartFilter)
		}
		p.startFilters[position] = filter
	}
	for i, condition := range conditions {
		if !checked[i] {
			p.where = graphAnd(p.where, condition)
		}
	}
	for _, condition := range deferred {
		p.where = graphAnd(p.where, condition)
	}
	return nil
}

// graphStartPlace says where a condition on the start of a search goes.
type graphStartPlace int

const (
	graphStartElsewhere graphStartPlace = iota // it reads another variable
	graphStartDeferred                         // the graph predicate, for a subquery of several tables
	graphStartChecked                          // the branches only
	graphStartMoved                            // the search only
	graphStartKeyed                            // the search only, through startKeys
	graphStartBoth                             // the search and the branches
)

func (f *graphStartFilter) add(where graphStartPlace, e tree.Expr) {
	if where == graphStartMoved || where == graphStartBoth {
		f.conditions = append(f.conditions, e)
	}
	if where == graphStartMoved {
		f.moved = append(f.moved, e)
	}
	if where == graphStartBoth {
		f.both = append(f.both, e)
	}
	if where == graphStartKeyed {
		f.keyed = append(f.keyed, e)
	}
	if where == graphStartChecked || where == graphStartBoth {
		f.check = graphAnd(f.check, e)
	}
}

// elementPredicate is the predicate the branches evaluate on the element at a
// position.
func (p *graphPatternPlanner) elementPredicate(position int, el tree.GraphElement) tree.Expr {
	if filter, ok := p.startFilters[position]; ok {
		return filter.check
	}
	if el.Where == nil {
		return nil
	}
	return el.Where.Expr
}

// rewriteStart rewrites a predicate over the scan alias of the start vertex of
// a path. subquery reports that it has a subquery, and volatile that it may
// give another answer when evaluated again.
func (p *graphPatternPlanner) rewriteStart(ctx context.Context, path int, start *GraphElementTable, alias string, e tree.Expr) (expr tree.Expr, subquery, volatile bool, err error) {
	scope := newGraphScope(p.domains)
	if variable := p.pattern.Paths[path].Source.Variable; variable != nil {
		name := variable.Compare()
		scope.vars[name] = graphVariable{domain: p.domains[name], alias: alias, table: start}
	}
	r := graphExprRewriter{ctx: ctx, variables: p.domains, values: graphBranchValues{ctx: ctx, scope: scope}}
	expr, err = r.rewriteGraphExpr(e)
	if err == nil && (r.sawAggregate || r.sawWindow) {
		err = moerr.NewInvalidInput(ctx, "GRAPH_TABLE aggregate in a predicate")
	}
	return expr, r.sawSubquery, r.sawVolatile, err
}

// startFilter builds the filter of the start vertices over their scan alias.
func (p *graphPatternPlanner) startFilter(ctx context.Context, path int, start *GraphElementTable, alias string) (tree.Expr, error) {
	var filter tree.Expr
	for _, condition := range p.startFilters[p.offsets[path]].conditions {
		expr, _, _, err := p.rewriteStart(ctx, path, start, alias, condition)
		if err != nil {
			return nil, err
		}
		filter = graphAnd(filter, expr)
	}
	return filter, nil
}

// graphConditions splits a predicate at its top-level ANDs.
func graphConditions(e tree.Expr) []tree.Expr {
	switch v := e.(type) {
	case *tree.AndExpr:
		return append(graphConditions(v.Left), graphConditions(v.Right)...)
	case *tree.ParenExpr:
		return graphConditions(v.Expr)
	}
	return []tree.Expr{e}
}

// newGraphSearch collects the edge and vertex tables reachable from start over
// the edges of a hop pattern.
func (p *graphPatternPlanner) newGraphSearch(ctx context.Context, path int, start *GraphElementTable) (*graphSearch, error) {
	hop := &p.pattern.Paths[path].Hops[0]
	s := &graphSearch{
		name:   p.searchName(path, start),
		start:  start,
		tables: []*GraphElementTable{start},
		number: map[*GraphElementTable]int{start: 0},
		least:  int(max(hop.Quantifier.Min, 0)),
		most:   int(hop.Quantifier.Max),
	}
	budget := p.builder.graphBudget
	for i := 0; i < len(s.tables); i++ {
		for _, edge := range p.positions[p.offsets[path]+1].edges {
			for _, reverse := range [...]bool{false, true} {
				if (reverse && hop.Direction == tree.GraphOutgoing) || (!reverse && hop.Direction == tree.GraphIncoming) {
					continue
				}
				if err := budget.charge(ctx, &budget.extensions, 1, "candidate inspection"); err != nil {
					return nil, err
				}
				step := graphSearchStep{edge: edge, reverse: reverse}
				from, to := step.endpoints()
				if from.vertex != s.tables[i] {
					continue
				}
				s.steps = append(s.steps, step)
				if _, seen := s.number[to.vertex]; !seen {
					s.number[to.vertex] = len(s.tables)
					s.tables = append(s.tables, to.vertex)
				}
			}
		}
	}
	return s, nil
}

// reaches reports whether a path of the search can end in a table.
func (s *graphSearch) reaches(table *GraphElementTable) bool {
	if s.least == 0 && table == s.start {
		return true
	}
	for _, step := range s.steps {
		if _, to := step.endpoints(); to.vertex == table {
			return true
		}
	}
	return false
}

// nodes is the general number of plan nodes of the CTE: a scan, filter and
// projection for the anchor, and for every step two scans, two joins, a
// recursive scan, a filter and a projection. An anchor that takes the first edge
// has another scan and a join, and so has a step that joins the vertex it
// arrives at.
func (s *graphSearch) nodes() int {
	nodes := 4 + 7*len(s.steps)
	if first := s.first(); first != nil {
		nodes += 2
		if !first.keepsKeys() {
			nodes += 2
		}
	}
	for _, step := range s.steps {
		if !step.keepsKeys() {
			nodes += 2
		}
	}
	return nodes
}

// keepsKeys reports whether the key of every vertex the step arrives at keeps
// its value in the type of the vertex key, so that the vertex can be checked
// later.
func (s graphSearchStep) keepsKeys() bool {
	_, to := s.endpoints()
	for i, column := range to.columns {
		if !graphKeyKept(s.edge.columns[column].typ, to.vertex.columns[to.vertex.key[i]].typ) {
			return false
		}
	}
	return true
}

// graphKeyKept reports whether every value of type from keeps its identity when
// converted to type to: the same type, or a wider integer.
func graphKeyKept(from, to Type) bool {
	f, t := types.T(from.Id), types.T(to.Id)
	if f == t {
		return f.IsInteger() || from.Width == to.Width && from.Scale == to.Scale &&
			from.Charset == to.Charset && from.Enumvalues == to.Enumvalues
	}
	switch {
	case f.IsSignedInt() && t.IsSignedInt(), f.IsUnsignedInt() && t.IsUnsignedInt():
		return f.TypeLen() <= t.TypeLen()
	case f.IsUnsignedInt() && t.IsSignedInt():
		return f.TypeLen() < t.TypeLen()
	}
	return false
}

// first returns the step that the anchor takes, or nil if the search starts
// with the start vertices themselves.
func (s *graphSearch) first() *graphSearchStep {
	if s.least == 0 {
		return nil
	}
	var first *graphSearchStep
	for i := range s.steps {
		if from, _ := s.steps[i].endpoints(); from.vertex == s.start {
			if first != nil {
				return nil
			}
			first = &s.steps[i]
		}
	}
	return first
}

// row builds the select list of the anchor or of a member that arrives in
// table. start and vertex read the key columns of the two ends.
func (s *graphSearch) row(table *GraphElementTable, start, vertex func(key int) tree.Expr, hops, phase tree.Expr) tree.SelectExprs {
	var row tree.SelectExprs
	add := func(e tree.Expr) { row = append(row, tree.SelectExpr{Expr: e}) }
	for i := range s.start.key {
		add(start(i))
	}
	if s.several() {
		add(graphInt(s.number[table]))
	}
	for _, t := range s.tables {
		for i, key := range t.key {
			if t == table {
				add(vertex(i))
				continue
			}
			typ := t.columns[key].typ
			typ.Table, typ.AutoIncr, typ.NotNullable = "", false, false
			add(&graphPropertyNull{UnresolvedName: graphColumn(t.alias, key), typ: typ})
		}
	}
	add(hops)
	if s.least > 0 {
		add(phase)
	}
	return row
}

// searchCTE builds the recursive CTE. filter is the predicate of the start vertex
// over the scan startAlias, or nil.
func (p *graphPatternPlanner) searchCTE(ctx context.Context, path int, s *graphSearch, startAlias string, filter tree.Expr) (*tree.CTE, error) {
	hop := &p.pattern.Paths[path].Hops[0]
	const row, edgeAlias, vertexAlias, arrivalAlias = "r", "e", "v", "w"
	ends := func(alias string, table *GraphElementTable) func(int) tree.Expr {
		return func(key int) tree.Expr { return graphColumn(alias, table.key[key]) }
	}
	clause := func(exprs tree.SelectExprs, from tree.TableExpr, where tree.Expr) *tree.SelectClause {
		c := &tree.SelectClause{From: &tree.From{Tables: tree.TableExprs{from}}, Exprs: exprs}
		if where != nil {
			c.Where = &tree.Where{Type: tree.AstWhere, Expr: where}
		}
		return c
	}
	// follow takes the edge of a step from the vertex whose scan has the given
	// alias. It returns the conditions for that and the key of the vertex that the
	// edge leads to. An edge without a target is not taken. An edge that is the row
	// of the vertex itself, such as a message with the message it replies to, needs
	// no scan of its own.
	// leaving is set while follow builds the condition of firstStarts.
	leaving := false
	follow := func(tables tree.TableExpr, step graphSearchStep, alias string) (tree.TableExpr, tree.Expr, func(int) tree.Expr, error) {
		from, to := step.endpoints()
		edge := graphVariable{alias: edgeAlias, table: &step.edge.GraphElementTable}
		same, err := p.builder.graphEdgeUsesVertexRow(p.ctx, p.database, from.vertex, step.edge, from)
		if err != nil {
			return nil, nil, nil, err
		}
		if same {
			edge.alias = alias
		} else {
			tables = graphJoin(tables, p.scan(edge.table, edgeAlias), graphEndpointCondition(from, graphVariable{alias: alias, table: from.vertex}, edge))
		}
		var where tree.Expr
		if hop.Edge.Where != nil {
			scope := newGraphScope(p.domains)
			if hop.Edge.Variable != nil {
				name := hop.Edge.Variable.Compare()
				edge.domain = p.domains[name]
				scope.vars[name] = edge
			}
			// A volatile condition is evaluated once per edge, by the search.
			for _, condition := range graphConditions(hop.Edge.Where.Expr) {
				r := graphExprRewriter{ctx: ctx, variables: scope.domains, values: graphBranchValues{ctx: ctx, scope: scope}}
				expr, err := r.rewriteGraphExpr(condition)
				if err != nil {
					return nil, nil, nil, err
				}
				if !leaving || !r.sawVolatile {
					where = graphAnd(where, expr)
				}
			}
		}
		if !step.keepsKeys() {
			arrival := graphVariable{alias: arrivalAlias, table: to.vertex}
			tables = graphJoin(tables, p.scan(to.vertex, arrivalAlias), graphEndpointCondition(to, arrival, edge))
			return tables, where, ends(arrivalAlias, to.vertex), nil
		}
		for _, column := range to.columns {
			if !edge.table.columns[column].notNull {
				where = graphAnd(where, tree.NewIsNotNullExpr(graphColumn(edge.alias, column)))
			}
		}
		return tables, where, func(key int) tree.Expr {
			// A narrower edge key would otherwise give the column of the search
			// its type in the anchor.
			typ := to.vertex.columns[to.vertex.key[key]].typ
			typ.Table, typ.AutoIncr, typ.NotNullable = "", false, false
			return &graphKeyColumn{UnresolvedName: graphColumn(edge.alias, to.columns[key]), typ: typ}
		}, nil
	}

	// An anchor that takes the first edge starts from the vertices it can
	// leave, and so do the keys of startKeys.
	var restrict func(alias string) tree.Expr
	if first := s.first(); first != nil {
		var err error
		leaving = true
		restrict, err = p.firstStarts(follow, s.start, *first)
		leaving = false
		if err != nil {
			return nil, err
		}
	}
	keys, err := p.startKeys(ctx, path, s.start, restrict)
	if err != nil {
		return nil, err
	}
	// The anchor reads the start vertices, of those the keys of startKeys
	// hold if there are any. They are a key of the start, so the join keeps
	// each vertex once, and reads them once.
	starts := p.scan(s.start, startAlias)
	if keys != nil {
		starts = graphJoin(starts, tree.NewAliasedTableExpr(graphCTEName(string(keys.Name.Alias)), "", nil), startKeyed(string(keys.Name.Alias), startAlias, s.start))
	}
	var body tree.SelectStatement
	if first := s.first(); first != nil {
		tables, where, end, err := follow(starts, *first, startAlias)
		if err != nil {
			return nil, err
		}
		_, to := first.endpoints()
		body = clause(s.row(to.vertex, ends(startAlias, s.start), end, graphInt(1), graphInt(1)), tables, graphAnd(filter, where))
	} else {
		body = clause(
			s.row(s.start, ends(startAlias, s.start), ends(startAlias, s.start), graphInt(0), graphInt(0)),
			starts, filter)
	}

	next := tree.NewBinaryExpr(tree.PLUS, graphColumn(row, graphSearchHops), graphInt(1))
	phase := tree.Expr(graphInt(s.least))
	if s.least > 1 {
		phase = tree.NewCaseExpr(nil, []*tree.When{tree.NewWhen(tree.NewComparisonExpr(tree.LESS_THAN, next, phase), next)}, phase)
	}
	for _, step := range s.steps {
		from, to := step.endpoints()
		var exists tree.Expr
		if s.several() {
			exists = tree.NewComparisonExpr(tree.EQUAL, graphColumn(row, graphSearchTable), graphInt(s.number[from.vertex]))
		}
		for i, key := range from.vertex.key {
			exists = graphAnd(exists, tree.NewComparisonExpr(tree.EQUAL, graphColumn(row, s.column(from.vertex, i)), graphColumn(vertexAlias, key)))
		}
		tables := graphJoin(tree.NewAliasedTableExpr(graphCTEName(s.name), row, nil), p.scan(from.vertex, vertexAlias), exists)
		tables, where, end, err := follow(tables, step, vertexAlias)
		if err != nil {
			return nil, err
		}
		if s.most >= 0 {
			where = graphAnd(tree.NewComparisonExpr(tree.LESS_THAN, graphColumn(row, graphSearchHops), graphInt(s.most)), where)
		}
		start := func(key int) tree.Expr { return graphColumn(row, graphSearchStart(key)) }
		body = tree.NewUnionClause(tree.UNION, body, clause(s.row(to.vertex, start, end, next, phase), tables, where), false)
	}

	cte := &tree.CTE{Name: &tree.AliasClause{Alias: tree.Identifier(s.name)}, Stmt: &tree.Select{Select: body}}
	if keys != nil {
		cte.Stmt.(*tree.Select).With = &tree.With{CTEs: []*tree.CTE{keys}}
	}
	column := func(name string, key bool) {
		if key {
			cte.DedupKeys = append(cte.DedupKeys, int32(len(cte.Name.Cols)))
		}
		cte.Name.Cols = append(cte.Name.Cols, tree.Identifier(name))
	}
	for i := range s.start.key {
		column(graphSearchStart(i), true)
	}
	if s.several() {
		column(graphSearchTable, true)
	}
	for _, t := range s.tables {
		for i := range t.key {
			column(s.column(t, i), true)
		}
	}
	column(graphSearchHops, false)
	if s.least > 0 {
		column(graphSearchPhase, true)
	}
	if len(s.steps) == 0 {
		// Only the start vertices themselves: nothing to recurse into.
		cte.DedupKeys = nil
	}
	return cte, nil
}

// departure joins the rows of the search, under alias, to the scan of the start.
func (s *graphSearch) departure(alias string, start graphVariable) tree.Expr {
	var on tree.Expr
	for i, key := range s.start.key {
		on = graphAnd(on, tree.NewComparisonExpr(tree.EQUAL, graphColumn(start.alias, key), graphColumn(alias, graphSearchStart(i))))
	}
	return on
}

// arrival joins them to the scan of the end, and keeps the paths within the
// lower bound.
func (s *graphSearch) arrival(alias string, end graphVariable) tree.Expr {
	var on tree.Expr
	if s.several() {
		on = tree.NewComparisonExpr(tree.EQUAL, graphColumn(alias, graphSearchTable), graphInt(s.number[end.table]))
	}
	for i, key := range end.table.key {
		on = graphAnd(on, tree.NewComparisonExpr(tree.EQUAL, graphColumn(end.alias, key), graphColumn(alias, s.column(end.table, i))))
	}
	if s.least > 0 {
		on = graphAnd(on, tree.NewComparisonExpr(tree.EQUAL, graphColumn(alias, graphSearchPhase), graphInt(s.least)))
	}
	return on
}

// graphPathAlias names the search of a path in a branch.
func graphPathAlias(path int) string { return "path " + strconv.Itoa(path) }

func graphCTEName(name string) *tree.TableName {
	return tree.NewTableName(tree.Identifier(name), tree.ObjectNamePrefix{}, nil)
}

func graphJoin(left, right tree.TableExpr, on tree.Expr) tree.TableExpr {
	return &tree.JoinTableExpr{JoinType: tree.JOIN_TYPE_INNER, Left: left, Right: right, Cond: &tree.OnJoinCond{Expr: on}}
}
