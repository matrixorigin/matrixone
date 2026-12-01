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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Label indexes retain declaration order and canonical element identities.
type PropertyGraph struct {
	id          string
	allVertices []*GraphElementTable // canonical tables in declaration order, for MATCH (v)
	Vertices    map[string][]*GraphElementTable
	Edges       map[string][]*GraphEdgeTable
}

type graphColumnBinding struct {
	seqnum uint32 // engine's stable column identity within a relation
	typ    Type
}

type GraphElementTable struct {
	alias      string
	labels     map[string]map[string]string // label -> property -> base column
	relationID uint64
	columns    map[string]graphColumnBinding
	Table      string
	Key        []string
	Properties map[string]string
}

type GraphEdgeTable struct {
	GraphElementTable
	Source, Destination GraphEndpoint
}

type GraphEndpoint struct {
	Vertex  *GraphElementTable // the referenced entry in PropertyGraph.Vertices
	Columns []string           // ordered to match Vertex.Key
}

type graphVariable struct {
	domain *graphVariableDomain
	alias  string
	table  *GraphElementTable
}

type graphScope map[string]graphVariable

func graphColumn(alias, column string) *tree.UnresolvedName {
	return tree.NewUnresolvedName(tree.NewCStr(alias, 0), tree.NewCStr(column, 1))
}

// Translate the supported graph scalars to SQL expressions. Only explicit
// graph properties cross the boundary into the private relational scope.
func (s graphScope) scalar(ctx context.Context, expr tree.Expr) (tree.Expr, error) {
	switch v := expr.(type) {
	case *tree.UnresolvedName:
		if v.NumParts != 2 || v.Star {
			return nil, moerr.NewInvalidInput(ctx, "expected a qualified graph property")
		}
		variable, ok := s[v.TblName()]
		if !ok {
			return nil, moerr.NewInvalidInputf(ctx, "unknown graph variable %s", v.TblName())
		}
		if column, ok := variable.table.Properties[v.ColName()]; ok && variable.domain.matches(variable.table) {
			return graphColumn(variable.alias, column), nil
		}
		typ, ok, err := variable.domain.propertyType(ctx, v.ColName())
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, moerr.NewInvalidInputf(ctx, "unknown graph property %s.%s", v.TblName(), v.ColName())
		}
		return &graphPropertyNull{UnresolvedName: v, typ: typ}, nil
	case *tree.IsNullExpr:
		child, err := s.scalar(ctx, v.Expr)
		return tree.NewIsNullExpr(child), err
	case *tree.IsNotNullExpr:
		child, err := s.scalar(ctx, v.Expr)
		return tree.NewIsNotNullExpr(child), err
	case *tree.NumVal, *tree.ParamExpr:
		return expr, nil
	case *tree.ParenExpr:
		child, err := s.scalar(ctx, v.Expr)
		return &tree.ParenExpr{Expr: child}, err
	case *tree.NotExpr:
		child, err := s.scalar(ctx, v.Expr)
		return &tree.NotExpr{Expr: child}, err
	case *tree.AndExpr:
		return s.binary(ctx, v.Left, v.Right, func(l, r tree.Expr) tree.Expr { return tree.NewAndExpr(l, r) })
	case *tree.OrExpr:
		return s.binary(ctx, v.Left, v.Right, func(l, r tree.Expr) tree.Expr { return tree.NewOrExpr(l, r) })
	case *tree.ComparisonExpr:
		if v.SubOp == 0 && v.Escape == nil {
			return s.binary(ctx, v.Left, v.Right, func(l, r tree.Expr) tree.Expr { return tree.NewComparisonExpr(v.Op, l, r) })
		}
	}
	return nil, moerr.NewNotSupportedf(ctx, "unsupported GRAPH_TABLE expression %T", expr)
}

func (s graphScope) binary(ctx context.Context, left, right tree.Expr, makeExpr func(tree.Expr, tree.Expr) tree.Expr) (tree.Expr, error) {
	l, err := s.scalar(ctx, left)
	if err != nil {
		return nil, err
	}
	r, err := s.scalar(ctx, right)
	if err != nil {
		return nil, err
	}
	return makeExpr(l, r), nil
}

func graphAnd(a, b tree.Expr) tree.Expr {
	if a == nil {
		return b
	}
	return tree.NewAndExpr(a, b)
}

// Both graph roles use the same database, snapshot and qualified relation
// name. Prove that every equality for this endpoint compares a base PK column
// to itself. A graph-declared key alone does not prove SQL row identity.
func (builder *QueryBuilder) graphEdgeUsesVertexRow(ctx *BindContext, database string, source *GraphElementTable, edge *GraphEdgeTable, endpoint GraphEndpoint) (bool, error) {
	if endpoint.Vertex != source || edge.Table != source.Table || len(source.Key) == 0 ||
		len(source.Key) != len(endpoint.Columns) || database == "" {
		return false, nil
	}
	// A table rewrite may change either the visible key or its multiplicity.
	// View binding has its own authorization and publication resolution path.
	if ctx.remapOption != nil || len(ctx.viewPath) != 0 || builder.GetContext().Value(viewSchemaContextKey{}) != nil {
		return false, nil
	}
	columns := make(map[string]struct{}, len(source.Key))
	for i, key := range source.Key {
		name := strings.ToLower(key)
		if name != strings.ToLower(endpoint.Columns[i]) {
			return false, nil
		}
		columns[name] = struct{}{}
	}
	_, def, err := builder.compCtx.Resolve(database, source.Table, ctx.snapshot, nil)
	if err != nil {
		return false, err
	}
	if def == nil || def.TableType != catalog.SystemOrdinaryRel {
		return false, nil
	}
	pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(def)
	if !ok || len(pk) != len(source.Key) {
		return false, nil
	}
	for _, pos := range pk {
		col := def.Cols[pos]
		if _, found := columns[col.Name]; !found || col.Hidden || col.Default == nil || col.Default.NullAbility {
			return false, nil
		}
	}
	return true, nil
}

func graphEndpointCondition(ctx context.Context, endpoint GraphEndpoint, vertex *GraphElementTable, edgeAlias, vertexAlias string, vertexFirst bool) (tree.Expr, error) {
	if endpoint.Vertex == nil || len(endpoint.Columns) == 0 || len(endpoint.Columns) != len(endpoint.Vertex.Key) {
		return nil, moerr.NewInvalidInput(ctx, "invalid graph endpoint key mapping")
	}
	if endpoint.Vertex != vertex {
		// Known labels with incompatible endpoints produce a typed empty match.
		return tree.NewNumVal(false, "false", false, tree.P_bool), nil
	}
	var cond tree.Expr
	for i, column := range endpoint.Columns {
		left, right := graphColumn(edgeAlias, column), graphColumn(vertexAlias, vertex.Key[i])
		if vertexFirst {
			left, right = right, left
		}
		cond = graphAnd(cond, tree.NewComparisonExpr(tree.EQUAL, left, right))
	}
	return cond, nil
}

func (builder *QueryBuilder) bindGraphTable(g *tree.GraphTable, ctx *BindContext) (int32, error) {
	database := ctx.defaultDatabase
	if database == "" {
		database = builder.compCtx.DefaultDatabase()
	}
	name := tree.NewCStr(g.Graph.Origin(), ctx.lower).Compare()
	graph, err := resolvePropertyGraph(builder.compCtx, database, name, ctx.snapshot)
	if err != nil {
		return 0, err
	}
	// Lowering removes the graph object from the scan tree. Retain this dependency
	// even when optimization prunes every graph-generated node.
	builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies, &ObjectRef{
		Obj: propertyGraphDependencyID, SchemaName: database, ObjName: graph.id, Snapshot: ctx.snapshot,
	})
	pattern := graphPatternPlanner{builder: builder, ctx: ctx, database: database, graph: graph, pattern: g}
	return pattern.build()
}
