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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// bindGraphTable lowers a fixed-length GRAPH_TABLE pattern to a UNION ALL of
// inner-join branches over the graph's base tables. The branches are typed
// relational syntax trees bound by the ordinary query builder, so the
// optimizer and executor treat them like hand-written joins.
func (builder *QueryBuilder) bindGraphTable(g *tree.GraphTable, ctx *BindContext) (int32, error) {
	reqCtx := builder.GetContext()
	if err := checkGraphTableSubset(reqCtx, g); err != nil {
		return 0, err
	}
	database := ctx.defaultDatabase
	if database == "" {
		database = builder.compCtx.DefaultDatabase()
	}
	if database == "" {
		return 0, moerr.NewNoDB(reqCtx)
	}
	name := g.Graph.Compare()
	compiler := builder.compCtx
	if !builder.isPrepareStatement && builder.qry.StmtType == plan.Query_SELECT &&
		ctx.remapOption == nil && len(ctx.viewPath) == 0 && builder.GetContext().Value(viewSchemaContextKey{}) == nil {
		compiler = &graphDependencyContext{CompilerContext: compiler, query: builder.qry}
	}
	graph, err := resolvePropertyGraph(compiler, database, name, ctx.snapshot)
	if err != nil {
		return 0, err
	}
	builder.recordGraphAccess(ctx, database, name)
	if builder.graphBudget == nil {
		// One budget is shared by every GRAPH_TABLE in the statement.
		budget := newGraphPlanBudget()
		builder.graphBudget = &budget
	}
	p := &graphPatternPlanner{builder: builder, ctx: ctx, database: database, graph: graph, pattern: g, conservative: reqCtx.Value(graphConservativeKey{}) != nil}
	// A nested GRAPH_TABLE owns its scopes and element restrictions.
	outer, restriction, args := builder.graphPlanner, builder.graphRestricted, builder.tableFuncArgs
	builder.graphPlanner, builder.graphRestricted, builder.tableFuncArgs = p, nil, 0
	defer func() {
		builder.graphPlanner, builder.graphRestricted, builder.tableFuncArgs = outer, restriction, args
	}()
	id, err := p.build()
	if p.again {
		return 0, errGraphPlanAgain
	}
	return id, err
}

// graphTableImplicitNames names the GRAPH_TABLE factors of one FROM clause
// that are written without an alias: graph_table, then graph_table_2 and so
// on, in the order they are written, skipping the names the clause's other
// items go by. The names depend only on the clause's text. They are therefore
// distinct across the inputs of a join, which are bound in separate contexts,
// and the same when a stored view whose column list was expanded with them is
// read again.
func graphTableImplicitNames(tables tree.TableExprs) map[*tree.AliasedTableExpr]string {
	taken := make(map[string]bool)
	var unnamed []*tree.AliasedTableExpr
	var visit func(t tree.TableExpr)
	visit = func(t tree.TableExpr) {
		switch v := t.(type) {
		case *tree.AliasedTableExpr:
			if v.As.Alias != "" {
				taken[strings.ToLower(string(v.As.Alias))] = true
				return
			}
			if _, graph := v.Expr.(*tree.GraphTable); graph {
				unnamed = append(unnamed, v)
				return
			}
			visit(v.Expr)
		case *tree.TableName:
			taken[strings.ToLower(string(v.ObjectName))] = true
		case *tree.JoinTableExpr:
			visit(v.Left)
			if v.Right != nil {
				visit(v.Right)
			}
		case *tree.ParenTableExpr:
			visit(v.Expr)
		case *tree.ApplyTableExpr:
			visit(v.Left)
			visit(v.Right)
		case *tree.TableFunction:
			if v.Func != nil {
				taken[strings.ToLower(v.Id())] = true
			}
		}
	}
	for _, t := range tables {
		visit(t)
	}
	if len(unnamed) == 0 {
		return nil
	}
	names := make(map[*tree.AliasedTableExpr]string, len(unnamed))
	next := 1
	for _, t := range unnamed {
		name := "graph_table"
		for ; ; next++ {
			if next > 1 {
				name = fmt.Sprintf("graph_table_%d", next)
			}
			if !taken[name] {
				break
			}
		}
		taken[name] = true
		names[t] = name
	}
	return names
}

// checkGraphTableSubset rejects, by name, the constructs outside the supported
// SQL/PGQ subset before any planning work.
func checkGraphTableSubset(ctx context.Context, g *tree.GraphTable) error {
	for i := range g.Paths {
		path := &g.Paths[i]
		if path.AnyShortest && (len(path.Hops) != 1 || path.Hops[0].Quantifier == nil) {
			return moerr.NewNotSupported(ctx, "GRAPH_TABLE ANY SHORTEST over anything but one quantified edge pattern")
		}
		for _, hop := range path.Hops {
			if err := checkGraphQuantifier(ctx, hop.Quantifier, path.AnyShortest); err != nil {
				return err
			}
		}
	}
	for _, col := range g.Columns {
		if isGraphStar(col.Expr) {
			return moerr.NewNotSupported(ctx, "GRAPH_TABLE all-properties references in COLUMNS")
		}
	}
	return nil
}

// graphMaxRepetitions is the largest upper bound of a quantifier, as in Oracle,
// and the largest lower bound of one in a search for shortest paths.
const graphMaxRepetitions = 10

// checkGraphQuantifier accepts a quantifier with any upper bound in a search
// for shortest paths, and bounded ones elsewhere. There every number of
// repetitions is planned as its own branch, so the bound must be known and
// small.
//
// The search keeps a vertex apart for every number of edges below the lower
// bound, so the bound sets how many rounds a single cycle can add. It must be
// small too: cte_max_recursion_depth does not stop the search.
func checkGraphQuantifier(ctx context.Context, q *tree.GraphQuantifier, shortest bool) error {
	switch {
	case q == nil:
		return nil
	case q.Max == 0 || (q.Max > 0 && q.Min > q.Max):
		return moerr.NewInvalidInputf(ctx, "GRAPH_TABLE quantifier %s: the upper bound must be at least 1 and at least the lower bound", tree.String(q, dialect.MYSQL))
	case shortest && q.Min > graphMaxRepetitions:
		return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE quantifier %s: the lower bound must be at most %d in ANY SHORTEST", tree.String(q, dialect.MYSQL), graphMaxRepetitions)
	case shortest:
		return nil
	case q.Max < 0:
		return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE quantifier %s without an upper bound needs ANY SHORTEST: a cycle has infinitely many walks", tree.String(q, dialect.MYSQL))
	case q.Max > graphMaxRepetitions:
		return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE quantifier %s: the upper bound must be at most %d", tree.String(q, dialect.MYSQL), graphMaxRepetitions)
	}
	return nil
}

// graphRepetitions returns how often a hop can repeat: once when it has no
// quantifier, and from zero when its quantifier has no lower bound.
func graphRepetitions(hop *tree.GraphHop) (least, most int) {
	if hop.Quantifier == nil {
		return 1, 1
	}
	return int(max(hop.Quantifier.Min, 0)), int(hop.Quantifier.Max)
}

func isGraphStar(expr tree.Expr) bool {
	switch e := expr.(type) {
	case tree.UnqualifiedStar:
		return true
	case *tree.UnresolvedName:
		return e.Star
	}
	return false
}

// graphVariable is one occurrence of an element in a branch.
type graphVariable struct {
	domain       *graphVariableDomain
	alias        string // scan alias in the branch
	table        *GraphElementTable
	startColumns map[string]string // when the path search supplies this vertex
}

// graphScope resolves property references of the graph variables visible to
// an expression. domains holds every named variable of the pattern, and lengths
// the length of every path variable once all paths are complete.
type graphScope struct {
	vars    map[string]graphVariable
	domains map[string]*graphVariableDomain
	lengths map[string]tree.Expr
}

func newGraphScope(domains map[string]*graphVariableDomain) graphScope {
	return graphScope{vars: make(map[string]graphVariable), domains: domains}
}

func (s graphScope) local() graphScope { return newGraphScope(s.domains) }

// rewrite rewrites the graph values of a copy of expr into expressions over
// the branch's scans.
func (s graphScope) rewrite(ctx context.Context, expr tree.Expr) (tree.Expr, error) {
	r := graphExprRewriter{ctx: ctx, variables: s.domains, values: graphBranchValues{ctx: ctx, scope: s}}
	return r.rewriteGraphExpr(expr)
}

// graphBranchValues resolves graph values inside one branch.
type graphBranchValues struct {
	refs  *graphScopedRefs
	ctx   context.Context
	scope graphScope
}

type graphScopedRefs struct {
	vars map[string]bool
}

func (v graphBranchValues) scoped(n *tree.UnresolvedName, _ bool) {
	if v.refs.vars == nil {
		v.refs.vars = make(map[string]bool)
	}
	v.refs.vars[graphVariableName(n)] = true
}

func (v graphBranchValues) property(name *tree.UnresolvedName) (tree.Expr, error) {
	return v.scope.property(v.ctx, name)
}

func (v graphBranchValues) propertyExists(variable, property string) (tree.Expr, error) {
	return v.scope.propertyExists(v.ctx, variable, property)
}

func (v graphBranchValues) pathLength(path string) (tree.Expr, error) {
	length, complete := v.scope.lengths[path]
	if !complete {
		return nil, graphElementPathError(v.ctx, path)
	}
	return length, nil
}

// matchNumber is unreachable: MATCHNUM puts the plan over the union of
// branches, where the slots resolve it.
func (v graphBranchValues) matchNumber() (tree.Expr, error) {
	return nil, moerr.NewInternalError(v.ctx, "GRAPH_TABLE MATCHNUM inside a branch")
}

// graphRefShapeError rejects a name that cannot be a property reference: an
// all-properties reference, an element reference, or an unqualified name.
func graphRefShapeError(ctx context.Context, name *tree.UnresolvedName, domains map[string]*graphVariableDomain) error {
	text := tree.String(name, dialect.MYSQL)
	if name.Star {
		return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE all-properties reference %s", text)
	}
	if name.NumParts == 1 {
		if _, ok := domains[strings.ToLower(name.ColName())]; ok {
			return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE element reference %s", text)
		}
	}
	if name.NumParts != 2 {
		return moerr.NewInvalidInputf(ctx, "GRAPH_TABLE property reference %s must be qualified by a graph variable", text)
	}
	return nil
}

// graphVariableName is the graph variable a property reference is qualified
// by. A pattern declares its variables through the identifier rule, which
// compares them without regard to case whatever lower_case_table_names is, so
// a reference is compared the same way.
func graphVariableName(name *tree.UnresolvedName) string {
	return strings.ToLower(name.TblName())
}

// variable looks up a graph variable visible to the expression.
func (s graphScope) variable(ctx context.Context, name string) (graphVariable, error) {
	v, ok := s.vars[name]
	if ok {
		return v, nil
	}
	if domain, declared := s.domains[name]; declared {
		if domain.repeated {
			return v, graphRepeatedVariableError(ctx, name)
		}
		return v, moerr.NewNotSupportedf(ctx, "GRAPH_TABLE element predicate referencing another element's variable %s", name)
	}
	return v, moerr.NewInvalidInputf(ctx, "unknown graph variable %s", name)
}

// graphRepeatedVariableError rejects a reference to the variable of a quantified
// edge outside that edge, where it stands for a list of edges.
func graphRepeatedVariableError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE reference to %s outside its quantified edge pattern", name)
}

// propertyExists follows Oracle: TRUE when at least one label of the
// variable's element table has the property, FALSE when none has it, even if
// no element table of the graph declares it.
func (s graphScope) propertyExists(ctx context.Context, variable, property string) (tree.Expr, error) {
	v, err := s.variable(ctx, variable)
	if err != nil {
		return nil, err
	}
	_, exposed := v.table.properties[property]
	return graphBool(exposed && v.domain.matches(v.table)), nil
}

// property resolves "variable.property". A property exposed by the branch's
// element table becomes a column reference; one exposed only by other
// eligible tables becomes a NULL of its declared type.
func (s graphScope) property(ctx context.Context, name *tree.UnresolvedName) (tree.Expr, error) {
	if err := graphRefShapeError(ctx, name, s.domains); err != nil {
		return nil, err
	}
	text := tree.String(name, dialect.MYSQL)
	varName, prop := graphVariableName(name), strings.ToLower(name.ColName())
	v, err := s.variable(ctx, varName)
	if err != nil {
		return nil, err
	}
	if column, exposed := v.table.properties[prop]; exposed && v.domain.matches(v.table) {
		if v.startColumns != nil {
			column = v.startColumns[column]
		}
		return graphColumn(v.alias, column), nil
	}
	typ, known, err := v.domain.propertyType(ctx, prop)
	if err != nil {
		return nil, err
	}
	if !known {
		return nil, moerr.NewInvalidInputf(ctx, "unknown graph property %s", text)
	}
	return &graphPropertyNull{UnresolvedName: name, typ: typ}, nil
}

// startKeyColumns maps the departure key to the columns of a single search.
// Both anchors read it from the start vertex, and every step copies it.
// bindGraphElementTable checked the complete primary key and SQL equality
// at this snapshot. A non-null key therefore joins back to exactly one row.
func (p *graphPatternPlanner) startKeyColumns(table *GraphElementTable) map[string]string {
	g := p.pattern
	path := &g.Paths[0]
	start := path.Source.Variable
	if start == nil || len(table.key) == 0 || len(p.domains[start.Compare()].positions) != 1 || len(p.positions[0].vertices) != 1 ||
		p.exprs.deferred || g.Where != nil || path.Source.Where != nil ||
		path.Hops[0].Edge.Where != nil || path.Hops[0].Destination.Where != nil ||
		p.ctx.publishedViewSource != nil || !p.builder.canShareGraphScan(p.ctx) ||
		!p.builder.graphAggregateOnly(g) {
		return nil
	}
	columns := make(map[string]string, len(table.key))
	for i, key := range table.key {
		if !table.columns[key].notNull {
			return nil
		}
		columns[key] = graphSearchStart(i)
	}
	// Restrict COLUMNS to direct properties and validated path lengths.
	// Keep predicates on the ordinary path, where a start condition can
	// be applied once per vertex instead of once per reachable pair.
	for _, col := range g.Columns {
		switch e := unwrapParenExpr(col.Expr).(type) {
		case *tree.UnresolvedName:
			if e.Star || e.NumParts != 2 {
				return nil
			}
			if graphVariableName(e) == start.Compare() {
				column := table.properties[strings.ToLower(e.ColName())]
				if _, ok := columns[column]; !ok {
					return nil
				}
			}
		case *tree.FuncExpr:
			name, ok := e.Func.FunctionReference.(*tree.UnresolvedName)
			if !ok || !strings.EqualFold(name.ColName(), "path_length") || !plainGraphCall(e, 1) {
				return nil
			}
		default:
			return nil
		}
	}
	return columns
}

// A locking read needs the scan as a lock target. A directly returned key
// needs the base column's metadata, which a recursive CTE does not retain.
// Require this exact GRAPH_TABLE as the sole input to a root aggregation.
func (builder *QueryBuilder) graphAggregateOnly(g *tree.GraphTable) bool {
	stmt := builder.routedRootSelect
	if stmt == nil || builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate ||
		stmt.SelectLockInfo != nil || stmt.With != nil || stmt.TimeWindow != nil ||
		stmt.RankOption != nil || len(stmt.OrderBy) != 0 || stmt.Limit != nil {
		return false
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok || clause.From == nil || len(clause.From.Tables) != 1 || clause.Where != nil ||
		clause.GroupBy != nil || clause.Having != nil || len(clause.Windows) != 0 {
		return false
	}
	from := clause.From.Tables[0]
	if j, ok := from.(*tree.JoinTableExpr); ok && j.Right == nil {
		from = j.Left
	}
	factor, ok := from.(*tree.AliasedTableExpr)
	if !ok || factor.Expr != g {
		return false
	}
	for _, out := range clause.Exprs {
		call, ok := unwrapParenExpr(out.Expr).(*tree.FuncExpr)
		if !ok || call.WindowSpec != nil || len(call.OrderBy) != 0 {
			return false
		}
		name, ok := call.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok || name.NumParts != 1 {
			return false
		}
		// The removed join can change input order. Exclude aggregates that
		// choose a particular row or concatenate their input.
		id, ok := function.GetAggregateFunctionIdByName(strings.ToLower(name.ColName()))
		if !ok {
			return false
		}
		switch id {
		case function.COUNT, function.SUM, function.AVG, function.MIN, function.MAX,
			function.BIT_AND, function.BIT_OR, function.BIT_XOR:
		default:
			return false
		}
		for _, arg := range call.Exprs {
			if !graphAggregateValue(arg) {
				return false
			}
		}
	}
	return len(clause.Exprs) > 0
}

// Only value expressions. DEFAULT(col), including inside an aggregate,
// observes the column declaration and needs the original scan.
func graphAggregateValue(expr tree.Expr) bool {
	switch e := unwrapParenExpr(expr).(type) {
	case *tree.UnresolvedName, *tree.NumVal, *tree.ParamExpr:
		return true
	case *tree.UnaryExpr:
		return graphAggregateValue(e.Expr)
	case *tree.BinaryExpr:
		return graphAggregateValue(e.Left) && graphAggregateValue(e.Right)
	}
	return false
}

// A table rewrite or view binding can change the visible key or its multiplicity.
func (builder *QueryBuilder) canShareGraphScan(ctx *BindContext) bool {
	return ctx.remapOption == nil && len(ctx.viewPath) == 0 && builder.GetContext().Value(viewSchemaContextKey{}) == nil
}

// graphEdgeUsesVertexRow proves that an edge endpoint reads the very row of
// the vertex it joins: the same ordinary base table in the same database and
// snapshot, with the endpoint columns equal to the complete non-null primary
// key, component by component. The caller then shares one scan.
func (builder *QueryBuilder) graphEdgeUsesVertexRow(ctx *BindContext, database string, vertex *GraphElementTable, edge *GraphEdgeTable, endpoint graphEndpoint) (bool, error) {
	if endpoint.vertex != vertex || edge.table != vertex.table || len(vertex.key) == 0 || len(vertex.key) != len(endpoint.columns) {
		return false, nil
	}
	if !builder.canShareGraphScan(ctx) {
		return false, nil
	}
	for i, key := range vertex.key {
		if endpoint.columns[i] != key {
			return false, nil
		}
	}
	// The graph was bound to the persistent table of this name.
	_, def, err := resolvePersistentRelation(builder.compCtx, database, vertex.table, ctx.snapshot)
	if err != nil {
		return false, err
	}
	if def == nil || def.TableType != catalog.SystemOrdinaryRel {
		return false, nil
	}
	pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(def)
	if !ok || len(pk) != len(vertex.key) {
		return false, nil
	}
	for i, pos := range pk {
		col := def.Cols[pos]
		if col.Hidden || strings.ToLower(col.Name) != vertex.key[i] || col.Default == nil || col.Default.NullAbility {
			return false, nil
		}
	}
	return true, nil
}
