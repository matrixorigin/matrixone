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
	"slices"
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
	used        bool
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
	p.collectNames()
	base := graphSearchName + strconv.Itoa(path) + " from " + start.alias
	name := base
	for i := 1; p.relations[strings.ToLower(name)]; i++ {
		name = base + " " + strconv.Itoa(i)
	}
	p.relations[strings.ToLower(name)] = true
	return name
}

// startAlias names the scan of the start vertex in the searches, which a
// moved start condition reads, and the scans of the first edge and the vertex
// it reaches next to it. A table its subquery reads or declares under such a
// name would hide the scan, and a column qualified by that name would read it,
// so the names avoid every table name, alias and qualifier in the GRAPH_TABLE.
func (p *graphPatternPlanner) startAlias() string {
	if p.start == "" {
		p.start = p.freeAlias("start vertex")
		p.startEdge = p.freeAlias("start edge")
		p.startArrival = p.freeAlias("start arrival")
	}
	return p.start
}

// freeAlias returns base, or base and a number, as a name that no table name,
// alias or qualifier in the GRAPH_TABLE has.
func (p *graphPatternPlanner) freeAlias(base string) string {
	p.collectNames()
	name := base
	for i := 1; p.relations[strings.ToLower(name)] || p.aliases[strings.ToLower(name)]; i++ {
		name = base + " " + strconv.Itoa(i)
	}
	return name
}

// collectNames collects, once, the names that generated names must avoid.
func (p *graphPatternPlanner) collectNames() {
	if p.relations == nil {
		p.relations = make(map[string]bool)
		p.aliases = make(map[string]bool)
		visited := make(map[treeClonePointer]reflect.Value)
		cloneTreeValue(reflect.ValueOf(p.pattern), visited)
		for key, node := range visited {
			switch key.typ {
			case reflect.TypeFor[*tree.TableName]():
				p.relations[strings.ToLower(string(node.Interface().(*tree.TableName).ObjectName))] = true
			case reflect.TypeFor[*tree.AliasedTableExpr]():
				p.aliases[strings.ToLower(string(node.Interface().(*tree.AliasedTableExpr).As.Alias))] = true
			case reflect.TypeFor[*tree.CTE]():
				if name := node.Interface().(*tree.CTE).Name; name != nil {
					p.aliases[strings.ToLower(string(name.Alias))] = true
				}
			case reflect.TypeFor[*tree.UnresolvedName]():
				// A qualifier of no table must stay an error.
				if table := node.Interface().(*tree.UnresolvedName).TblName(); table != "" {
					p.aliases[strings.ToLower(table)] = true
				}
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
	budget := p.builder.graphBudget
	if err := budget.charge(ctx, &budget.nodes, s.nodes(), "plan node"); err != nil {
		return nil, err
	}
	if err := budget.charge(ctx, &budget.searchColumns, s.stepColumns(), "search column"); err != nil {
		return nil, err
	}
	startAlias := p.startAlias()
	refs := &graphScopedRefs{}
	filter, err := p.startFilter(ctx, path, start, startAlias, refs)
	if err != nil {
		return nil, err
	}
	cte, err := p.searchCTE(ctx, path, s, startAlias, filter, refs.vars)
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
	conditions []tree.Expr // the predicate of the element pattern, if taken
	moved      bool        // conditions holds the predicate of the element pattern
	// taken and constants hold positions in the graph predicate, in the
	// order written: those the search takes, and those on no variable that
	// can be evaluated again, a slice every search shares. The search reads
	// both in the order written, since a filter evaluates its conditions in
	// that order when they cost the same, which decides which error it
	// reports. It rewrites them one by one, which copies less than one tree
	// of all of them.
	taken, constants []int
}

// placeStartFilters finds the predicates on the start of each path search alone:
// that of its element pattern, and the conditions of the graph predicate that
// read no other variable. The search starts from the vertices that pass.
//
// The branches check a cheap predicate again, because it also filters their own
// scan of the start vertex. One with a subquery or a volatile function is moved
// instead: it can give another answer each time, as in
//
//	a.id IN (SELECT id FROM t LIMIT 10)
//
// Moving it changes nothing else, since the branches join every path with its
// start. It stays in place when the start has several tables, each of which is
// searched, and evaluates it, on its own.
//
// Each condition of the graph predicate is read once for the variables it
// reads, so that a search only tries those on its start, and the work grows
// with the product of searches and conditions only for searches that start at
// the same variable. Those on no variable that can be evaluated again limit
// every search, from one list they share. A search reads its conditions in the
// order written. The conditions that stay are joined again as a balanced tree,
// also without a search, whatever the shape they were written in: the binder splits a balanced tree in O(n log n) time, a list or nested
// parentheses in O(n^2).
func (p *graphPatternPlanner) placeStartFilters(ctx context.Context) error {
	var conditions []tree.Expr
	if p.pattern.Where != nil {
		conditions = graphConditions(p.pattern.Where.Expr)
	}
	p.conditions = conditions
	byStart := make(map[string][]int)
	var constants []int
	var volatile []int // on no variable, and may give another answer each time
	// Remember which candidates can only run once. A multi-table
	// start cannot take them, so it need not clone them to find out.
	var kinds []graphConditionReads
	// classify reads the conditions once, after the predicate of the first
	// search has passed, which may reject the query before.
	classified := false
	classify := func() {
		if classified {
			return
		}
		classified = true
		kinds = make([]graphConditionReads, len(conditions))
		for i, condition := range conditions {
			variable, reads := p.conditionReads(ctx, condition)
			kinds[i] = reads
			switch reads {
			case graphReadsStart, graphReadsStartOnce:
				byStart[variable] = append(byStart[variable], i)
			case graphReadsNothing:
				constants = append(constants, i)
			case graphReadsNothingOnce:
				volatile = append(volatile, i)
			}
		}
	}
	moved := make([]bool, len(conditions))
	for k, path := range p.pattern.Paths {
		if !path.AnyShortest {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		position := p.offsets[k]
		single := len(p.positions[position].vertices) == 1
		var filter graphStartFilter
		// place reports whether the search can take e, and whether it must be
		// its only place.
		place := func(e tree.Expr) (taken, moved bool, err error) {
			refs := &graphScopedRefs{}
			_, once, err := p.rewriteStart(ctx, k, p.positions[position].vertices[0], "", e, refs, nil)
			if err != nil || (once && !single) {
				return false, false, err
			}
			return true, once, nil
		}
		if path.Source.Where != nil {
			taken, moved, err := place(path.Source.Where.Expr)
			if err != nil {
				return err
			}
			if taken {
				filter.conditions, filter.moved = []tree.Expr{path.Source.Where.Expr}, moved
			}
		}
		classify()
		filter.constants = constants
		var start string
		var candidates []int
		if variable := path.Source.Variable; variable != nil {
			start = variable.Compare()
			candidates = byStart[start]
		}
		if single {
			// The first search that can take them takes them all.
			candidates = graphMergePositions(candidates, volatile)
			volatile = nil
		}
		took := false
		for _, i := range candidates {
			if moved[i] || !single && kinds[i] == graphReadsStartOnce {
				continue
			}
			taken, readOnce := true, true
			if kinds[i] != graphReadsNothingOnce {
				// An error means that the condition reads something else.
				var err error
				if taken, readOnce, err = place(conditions[i]); err != nil {
					taken = false
				}
			}
			if taken {
				filter.taken = append(filter.taken, i)
				moved[i] = readOnce
				took = took || readOnce
			}
		}
		if took && start != "" {
			// Every later search skips what this one moved, also one from
			// other tables, so it need not read it again. This costs no
			// more than the loop above.
			byStart[start] = slices.DeleteFunc(byStart[start], func(i int) bool { return moved[i] })
		}
		if p.startFilters == nil {
			p.startFilters = make(map[int]graphStartFilter)
		}
		p.startFilters[position] = filter
	}
	kept := make([]tree.Expr, 0, len(conditions))
	for i, condition := range conditions {
		if !moved[i] {
			kept = append(kept, condition)
		}
	}
	p.where = graphAndAll(kept)
	return nil
}

// graphAndAll joins conditions by AND as a balanced tree, which the binder
// splits in O(n log n) time, and a list in O(n^2).
func graphAndAll(conditions []tree.Expr) tree.Expr {
	switch len(conditions) {
	case 0:
		return nil
	case 1:
		return conditions[0]
	}
	half := len(conditions) / 2
	return tree.NewAndExpr(graphAndAll(conditions[:half]), graphAndAll(conditions[half:]))
}

// graphConditionReads tells which searches can take a condition of the graph
// predicate.
type graphConditionReads uint8

const (
	graphReadsOther       graphConditionReads = iota // no search
	graphReadsStart                                  // those that start at the one variable it reads
	graphReadsStartOnce                              // a single-table start at the variable it reads
	graphReadsNothing                                // every search
	graphReadsNothingOnce                            // the first that can take it
)

// conditionReads finds what a condition of the graph predicate reads. Only a
// search that starts at the variable it reads can take it, if it reads one.
// Rewriting a condition that reads no variable, path or match fails for every
// search or for none.
func (p *graphPatternPlanner) conditionReads(ctx context.Context, e tree.Expr) (variable string, reads graphConditionReads) {
	values := &graphConditionValues{graphProbeValues: graphProbeValues{ctx: ctx, paths: p.paths}}
	r := graphExprRewriter{ctx: ctx, variables: p.domains, values: values}
	if err := r.inspectGraphExpr(e); err != nil || r.sawAggregate || r.sawWindow || values.other {
		return "", graphReadsOther
	}
	if values.variable != "" {
		if r.sawSubquery || r.sawVolatile {
			return values.variable, graphReadsStartOnce
		}
		return values.variable, graphReadsStart
	}
	if r.sawSubquery || r.sawVolatile {
		return "", graphReadsNothingOnce
	}
	return "", graphReadsNothing
}

// graphConditionValues records the graph variable an expression reads.
type graphConditionValues struct {
	graphProbeValues
	variable string // the first graph variable it reads
	// other is a name that is no property reference, a path, the match or a
	// second graph variable.
	other bool
}

func (v *graphConditionValues) scoped(name *tree.UnresolvedName, local bool) {
	if !local {
		v.read(graphVariableName(name))
	}
}

func (v *graphConditionValues) read(variable string) {
	if v.variable == "" {
		v.variable = variable
	} else if v.variable != variable {
		v.other = true
	}
}

func (v *graphConditionValues) property(name *tree.UnresolvedName) (tree.Expr, error) {
	if name.Star || name.NumParts != 2 {
		v.other = true
	} else {
		v.read(graphVariableName(name))
	}
	return name, nil
}

func (v *graphConditionValues) propertyExists(variable, _ string) (tree.Expr, error) {
	v.read(variable)
	return graphBool(true), nil
}

func (v *graphConditionValues) matchNumber() (tree.Expr, error) {
	v.other = true
	return graphInt(0), nil
}

// pathLength ends the inspection: no search can take a condition on a path,
// and the rewrite that places the condition checks the path.
func (v *graphConditionValues) pathLength(string) (tree.Expr, error) {
	v.other = true
	return nil, errGraphInspect
}

// rewriteStart rewrites a predicate over the scan alias of the start vertex of
// a path. once reports that it may give another answer when evaluated again.
func (p *graphPatternPlanner) rewriteStart(ctx context.Context, path int, start *GraphElementTable, alias string, e tree.Expr, refs *graphScopedRefs, top *[]*tree.Subquery) (expr tree.Expr, once bool, err error) {
	scope := newGraphScope(p.domains)
	if variable := p.pattern.Paths[path].Source.Variable; variable != nil {
		name := variable.Compare()
		scope.vars[name] = graphVariable{domain: p.domains[name], alias: alias, table: start}
	}
	r := graphExprRewriter{ctx: ctx, variables: p.domains, top: top, values: graphBranchValues{ctx: ctx, scope: scope, refs: refs}}
	expr, err = r.rewriteGraphExpr(e)
	if err == nil && (r.sawAggregate || r.sawWindow) {
		err = moerr.NewInvalidInput(ctx, "GRAPH_TABLE aggregate in a predicate")
	}
	return expr, r.sawSubquery || r.sawVolatile, err
}

func (p *graphPatternPlanner) startName(path int) string {
	if v := p.pattern.Paths[path].Source.Variable; v != nil {
		return v.Compare()
	}
	return ""
}

// startFilter builds the filter of the start vertices over their scan alias.
func (p *graphPatternPlanner) startFilter(ctx context.Context, path int, start *GraphElementTable, alias string, refs *graphScopedRefs) (tree.Expr, error) {
	placed := p.startFilters[p.offsets[path]]
	positions := graphMergePositions(placed.taken, placed.constants)
	filter := make([]tree.Expr, 0, len(placed.conditions)+len(positions))
	rewrite := func(condition tree.Expr, top *[]*tree.Subquery) error {
		expr, _, err := p.rewriteStart(ctx, path, start, alias, condition, refs, top)
		filter = append(filter, expr)
		return err
	}
	for _, condition := range placed.conditions {
		var subs []*tree.Subquery
		if err := rewrite(condition, &subs); err != nil {
			return nil, err
		}
		if len(refs.vars) > 0 {
			p.restrictGraphSubqueries(subs, p.startName(path))
		}
	}
	for _, i := range positions {
		if err := rewrite(p.conditions[i], nil); err != nil {
			return nil, err
		}
	}
	return graphAndAll(filter), nil
}

// graphMergePositions merges two ascending lists of positions, which it only
// reads. It returns one of them as is when the other is empty.
func graphMergePositions(a, b []int) []int {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	merged := make([]int, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		if a[0] < b[0] {
			merged, a = append(merged, a[0]), a[1:]
		} else {
			merged, b = append(merged, b[0]), b[1:]
		}
	}
	return append(append(merged, a...), b...)
}

// graphConditions splits a predicate at its top-level ANDs.
func graphConditions(e tree.Expr) []tree.Expr {
	var conditions []tree.Expr
	var split func(e tree.Expr)
	split = func(e tree.Expr) {
		switch v := e.(type) {
		case *tree.AndExpr:
			split(v.Left)
			split(v.Right)
		case *tree.ParenExpr:
			split(v.Expr)
		default:
			conditions = append(conditions, e)
		}
	}
	split(e)
	return conditions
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
	// leaving holds the steps of the hop by the table they leave, in edge order,
	// so that each is inspected once, however many tables are reached.
	leaving := make(map[*GraphElementTable][]graphSearchStep)
	for _, edge := range p.positions[p.offsets[path]+1].edges {
		for _, reverse := range [...]bool{false, true} {
			if (reverse && hop.Direction == tree.GraphOutgoing) || (!reverse && hop.Direction == tree.GraphIncoming) {
				continue
			}
			if err := budget.charge(ctx, &budget.extensions, 1, "candidate inspection"); err != nil {
				return nil, err
			}
			step := graphSearchStep{edge: edge, reverse: reverse}
			from, _ := step.endpoints()
			leaving[from.vertex] = append(leaving[from.vertex], step)
		}
	}
	for i := 0; i < len(s.tables); i++ {
		for _, step := range leaving[s.tables[i]] {
			s.steps = append(s.steps, step)
			_, to := step.endpoints()
			if _, seen := s.number[to.vertex]; !seen {
				s.number[to.vertex] = len(s.tables)
				s.tables = append(s.tables, to.vertex)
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

// stepColumns is the number of key columns in the select lists of all steps:
// each has those of the start and of every table of the search. It grows with
// the product of steps and tables, which nodes does not count. A step counts
// as MaxKeyParts columns for each table at most, however wide the keys are, so
// that the budget allows every search that graphCandidateBudget allows when
// every table inspects every edge.
func (s *graphSearch) stepColumns() int {
	columns := len(s.start.key)
	for _, table := range s.tables {
		columns += len(table.key)
	}
	return len(s.steps) * min(columns, MaxKeyParts*len(s.tables))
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
func (p *graphPatternPlanner) searchCTE(ctx context.Context, path int, s *graphSearch, startAlias string, filter tree.Expr, vars map[string]bool) (*tree.CTE, error) {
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
	// The scans of the anchor, where a moved start condition is bound, take
	// the names startAlias chose; the recursive members bind no user subquery.
	follow := func(tables tree.TableExpr, step graphSearchStep, alias, edgeAlias, arrivalAlias string) (tree.TableExpr, tree.Expr, func(int) tree.Expr, error) {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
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
			expr, err := scope.rewrite(ctx, hop.Edge.Where.Expr)
			if err != nil {
				return nil, nil, nil, err
			}
			where = expr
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

	var body tree.SelectStatement
	if first := s.first(); first != nil {
		p.startAlias()
		tables, where, end, err := follow(p.scan(s.start, startAlias), *first, startAlias, p.startEdge, p.startArrival)
		if err != nil {
			return nil, err
		}
		_, to := first.endpoints()
		body = clause(s.row(to.vertex, ends(startAlias, s.start), end, graphInt(1), graphInt(1)), tables, graphAnd(filter, where))
	} else {
		body = clause(
			s.row(s.start, ends(startAlias, s.start), ends(startAlias, s.start), graphInt(0), graphInt(0)),
			p.scan(s.start, startAlias), filter)
	}

	if len(vars) > 0 {
		p.registerGraphScope(body.(*tree.SelectClause), startAlias, vars, s, p.startName(path))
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
		tables, where, end, err := follow(tables, step, vertexAlias, edgeAlias, arrivalAlias)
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
