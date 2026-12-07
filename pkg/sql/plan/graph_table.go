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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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
	graph, err := resolvePropertyGraph(builder.compCtx, database, name, ctx.snapshot)
	if err != nil {
		return 0, err
	}
	builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies, &ObjectRef{
		Obj: propertyGraphDependencyID, SchemaName: database, ObjName: name, Snapshot: ctx.snapshot,
	})
	if builder.graphBudget == nil {
		// One budget is shared by every GRAPH_TABLE in the statement.
		budget := newGraphPlanBudget()
		builder.graphBudget = &budget
	}
	p := graphPatternPlanner{builder: builder, ctx: ctx, database: database, graph: graph, pattern: g}
	return p.build()
}

// graphTableBindingName names a GRAPH_TABLE written without an alias. The name
// depends only on the FROM items before it, so a stored view whose column list
// was expanded with this name binds to the same name when it is read again.
func graphTableBindingName(ctx *BindContext) string {
	name := "graph_table"
	for i := 2; ; i++ {
		if _, taken := ctx.bindingByTable[name]; !taken {
			return name
		}
		name = fmt.Sprintf("graph_table_%d", i)
	}
}

// checkGraphTableSubset rejects, by name, the constructs outside the supported
// SQL/PGQ subset before any planning work.
func checkGraphTableSubset(ctx context.Context, g *tree.GraphTable) error {
	if len(g.Paths) != 1 {
		return moerr.NewNotSupported(ctx, "GRAPH_TABLE with more than one path pattern")
	}
	path := &g.Paths[0]
	if path.Variable != nil {
		return moerr.NewNotSupported(ctx, "GRAPH_TABLE path variables")
	}
	for _, hop := range path.Hops {
		switch {
		case hop.Quantifier != nil:
			return moerr.NewNotSupported(ctx, "GRAPH_TABLE quantified edge patterns")
		case hop.Abbreviated:
			return moerr.NewNotSupported(ctx, "GRAPH_TABLE abbreviated edge patterns")
		case len(hop.Edge.Labels) == 0:
			return moerr.NewNotSupported(ctx, "GRAPH_TABLE edge patterns without a label expression")
		}
	}
	for _, col := range g.Columns {
		if isGraphStar(col.Expr) {
			return moerr.NewNotSupported(ctx, "GRAPH_TABLE all-properties references in COLUMNS")
		}
	}
	return nil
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
	domain *graphVariableDomain
	alias  string // scan alias in the branch
	table  *GraphElementTable
}

// graphScope resolves property references of the graph variables visible to
// an expression. domains holds every named variable of the pattern.
type graphScope struct {
	vars    map[string]graphVariable
	domains map[string]*graphVariableDomain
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
	ctx   context.Context
	scope graphScope
}

func (v graphBranchValues) property(name *tree.UnresolvedName) (tree.Expr, error) {
	return v.scope.property(v.ctx, name)
}

func (v graphBranchValues) propertyExists(variable, property string) (tree.Expr, error) {
	return v.scope.propertyExists(v.ctx, variable, property)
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
		if _, ok := domains[name.ColName()]; ok {
			return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE element reference %s", text)
		}
	}
	if name.NumParts != 2 {
		return moerr.NewInvalidInputf(ctx, "GRAPH_TABLE property reference %s must be qualified by a graph variable", text)
	}
	return nil
}

// variable looks up a graph variable visible to the expression.
func (s graphScope) variable(ctx context.Context, name string) (graphVariable, error) {
	v, ok := s.vars[name]
	if ok {
		return v, nil
	}
	if _, declared := s.domains[name]; declared {
		return v, moerr.NewNotSupportedf(ctx, "GRAPH_TABLE element predicate referencing another element's variable %s", name)
	}
	return v, moerr.NewInvalidInputf(ctx, "unknown graph variable %s", name)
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
	varName, prop := name.TblName(), strings.ToLower(name.ColName())
	v, err := s.variable(ctx, varName)
	if err != nil {
		return nil, err
	}
	if column, exposed := v.table.properties[prop]; exposed && v.domain.matches(v.table) {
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

// graphEdgeUsesVertexRow proves that an edge endpoint reads the very row of
// the vertex it joins: the same ordinary base table in the same database and
// snapshot, with the endpoint columns equal to the complete non-null primary
// key, component by component. The caller then shares one scan.
func (builder *QueryBuilder) graphEdgeUsesVertexRow(ctx *BindContext, database string, vertex *GraphElementTable, edge *GraphEdgeTable, endpoint graphEndpoint) (bool, error) {
	if endpoint.vertex != vertex || edge.table != vertex.table || len(vertex.key) == 0 || len(vertex.key) != len(endpoint.columns) {
		return false, nil
	}
	// A table rewrite or view binding can change the visible key or its multiplicity.
	if ctx.remapOption != nil || len(ctx.viewPath) != 0 || builder.GetContext().Value(viewSchemaContextKey{}) != nil {
		return false, nil
	}
	for i, key := range vertex.key {
		if endpoint.columns[i] != key {
			return false, nil
		}
	}
	_, def, err := builder.compCtx.Resolve(database, vertex.table, ctx.snapshot, nil)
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
