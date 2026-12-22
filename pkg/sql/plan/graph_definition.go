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

// PropertyGraph is a property graph declaration bound to base-table metadata
// at one statement snapshot. Label indexes keep declaration order, and every
// element alias is a distinct identity even when aliases share a base table.
type PropertyGraph struct {
	allVertices []*GraphElementTable // declaration order, for MATCH (v)
	allEdges    []*GraphEdgeTable    // declaration order, for MATCH ()-[e]->()
	vertices    map[string][]*GraphElementTable
	edges       map[string][]*GraphEdgeTable
}

type graphColumnBinding struct {
	typ     Type
	notNull bool
}

// GraphElementTable is one vertex or edge element table of a graph.
type GraphElementTable struct {
	alias      string
	table      string
	key        []string                     // complete ordered primary key
	labels     map[string]map[string]string // label -> property -> column
	properties map[string]string            // property -> column, over all labels
	columns    map[string]graphColumnBinding
}

// GraphEdgeTable adds the source and destination endpoints of an edge table.
type GraphEdgeTable struct {
	GraphElementTable
	source, destination graphEndpoint
}

type graphEndpoint struct {
	vertex  *GraphElementTable
	columns []string // edge columns, ordered to match vertex.key
}

// bindPropertyGraph validates a declaration against the visible base tables
// and returns a graph bound to that catalog snapshot.
func bindPropertyGraph(compiler CompilerContext, database string, decl *tree.CreatePropertyGraph, snapshot *Snapshot) (*PropertyGraph, error) {
	return bindPropertyGraphLookup(compiler, database, decl, snapshot, nil)
}

// bindPropertyGraphLookup binds a declaration and tells apart the two ways it
// can fail. An error with *lookupFailure unset is the binder's verdict that
// the declaration does not fit its tables. When the catalog lookup of a base
// table itself fails, the same error is also stored in *lookupFailure: the
// binder then knows nothing about the declaration.
func bindPropertyGraphLookup(compiler CompilerContext, database string, decl *tree.CreatePropertyGraph, snapshot *Snapshot, lookupFailure *error) (*PropertyGraph, error) {
	ctx := compiler.GetContext()
	if database == "" {
		return nil, moerr.NewNoDB(ctx)
	}
	g := &PropertyGraph{
		vertices: make(map[string][]*GraphElementTable),
		edges:    make(map[string][]*GraphEdgeTable),
	}
	aliases := make(map[string]bool)
	vertexByAlias := make(map[string]*GraphElementTable)
	labelProperties := make(map[string]map[string]string)
	propertyTypes := make(map[string]Type)

	bindElement := func(d *tree.GraphTableDeclaration) (*GraphElementTable, error) {
		if d.Alias == "" || len(d.Key) == 0 {
			return nil, moerr.NewNotSupportedf(ctx, "graph element table %s requires an explicit alias and KEY", d.Table)
		}
		if len(d.Labels) == 0 {
			return nil, moerr.NewNotSupportedf(ctx, "graph element %s requires an explicit LABEL", d.Alias)
		}
		alias := string(d.Alias)
		if err := validateIdentifier(ctx, alias); err != nil {
			return nil, err
		}
		if aliases[alias] {
			return nil, moerr.NewInvalidInputf(ctx, "duplicate graph element alias %s", alias)
		}
		aliases[alias] = true
		t, err := bindGraphElementTable(compiler, database, d, snapshot, lookupFailure)
		if err != nil {
			return nil, err
		}
		for _, label := range d.Labels {
			props, err := t.bindLabel(ctx, label)
			if err != nil {
				return nil, err
			}
			name := string(label.Name)
			if previous, shared := labelProperties[name]; shared && !sameKeys(previous, props) {
				return nil, moerr.NewInvalidInputf(ctx, "graph label %s exposes different properties on different element tables", name)
			}
			labelProperties[name] = props
			for prop, col := range props {
				typ := t.columns[col].typ
				typ.AutoIncr = false
				if other, ok := propertyTypes[prop]; ok && !sameFunctionalValueType(other, typ) {
					return nil, moerr.NewInvalidInputf(ctx, "graph property %s has inconsistent declared types", prop)
				}
				propertyTypes[prop] = typ
			}
		}
		return t, nil
	}

	for i := range decl.Vertices {
		v, err := bindElement(&decl.Vertices[i])
		if err != nil {
			return nil, err
		}
		vertexByAlias[v.alias] = v
		g.allVertices = append(g.allVertices, v)
		for _, label := range decl.Vertices[i].Labels {
			g.vertices[string(label.Name)] = append(g.vertices[string(label.Name)], v)
		}
	}
	for i := range decl.Edges {
		d := &decl.Edges[i]
		t, err := bindElement(&d.GraphTableDeclaration)
		if err != nil {
			return nil, err
		}
		source, err := bindGraphEndpoint(ctx, t, vertexByAlias, d.Source)
		if err != nil {
			return nil, err
		}
		destination, err := bindGraphEndpoint(ctx, t, vertexByAlias, d.Destination)
		if err != nil {
			return nil, err
		}
		edge := &GraphEdgeTable{GraphElementTable: *t, source: source, destination: destination}
		g.allEdges = append(g.allEdges, edge)
		for _, label := range d.Labels {
			g.edges[string(label.Name)] = append(g.edges[string(label.Name)], edge)
		}
	}
	return g, nil
}

func sameKeys(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func bindGraphElementTable(compiler CompilerContext, database string, d *tree.GraphTableDeclaration, snapshot *Snapshot, lookupFailure *error) (*GraphElementTable, error) {
	ctx := compiler.GetContext()
	table := string(d.Table)
	obj, def, err := resolvePersistentRelation(compiler, database, table, snapshot)
	if err != nil {
		if lookupFailure != nil {
			*lookupFailure = err
		}
		return nil, err
	}
	if def == nil || obj == nil {
		return nil, moerr.NewNoSuchTable(ctx, database, table)
	}
	if def.TableType != catalog.SystemOrdinaryRel || def.IsTemporary || obj.PubInfo != nil {
		return nil, moerr.NewNotSupportedf(ctx, "graph element %s requires an ordinary base table", d.Alias)
	}
	pk, ok := primaryKeyColumnPositions(def)
	if !ok || len(pk) != len(d.Key) {
		return nil, moerr.NewInvalidInputf(ctx, "graph key of %s must be the complete primary key of %s", d.Alias, table)
	}
	t := &GraphElementTable{
		alias:      string(d.Alias),
		table:      def.Name,
		labels:     make(map[string]map[string]string),
		properties: make(map[string]string),
		columns:    make(map[string]graphColumnBinding),
	}
	for _, col := range def.Cols {
		if !col.Hidden {
			t.columns[strings.ToLower(col.Name)] = graphColumnBinding{typ: col.Typ, notNull: col.Default != nil && !col.Default.NullAbility}
		}
	}
	for i, pos := range pk {
		col := def.Cols[pos]
		name := strings.ToLower(col.Name)
		if col.Hidden || name != strings.ToLower(string(d.Key[i])) {
			return nil, moerr.NewInvalidInputf(ctx, "graph key of %s must list the primary key of %s in order", d.Alias, table)
		}
		// Repeated variables and either-direction self-loops compare element
		// keys with SQL equality, so equality must distinguish stored keys.
		if !primaryKeyColumnTypeSupportsSQLEqualityProof(col.Typ) {
			return nil, moerr.NewNotSupportedf(ctx, "graph key column %s.%s has a type whose equality does not distinguish stored keys", table, col.Name)
		}
		t.key = append(t.key, name)
	}
	return t, nil
}

// bindLabel binds one label declaration and returns its property-to-column map.
func (t *GraphElementTable) bindLabel(ctx context.Context, label tree.GraphLabelDeclaration) (map[string]string, error) {
	name := string(label.Name)
	if err := validateIdentifier(ctx, name); err != nil {
		return nil, err
	}
	if _, exists := t.labels[name]; exists {
		return nil, moerr.NewInvalidInputf(ctx, "duplicate graph label %s on %s", name, t.alias)
	}
	props := make(map[string]string, len(label.Properties))
	for _, p := range label.Properties {
		if p.Alias != "" {
			return nil, moerr.NewNotSupportedf(ctx, "renamed graph property %s AS %s", p.Column, p.Alias)
		}
		column := strings.ToLower(string(p.Column))
		if _, ok := t.columns[column]; !ok {
			return nil, moerr.NewInvalidInputf(ctx, "unknown graph property column %s.%s", t.table, column)
		}
		if _, dup := props[column]; dup {
			return nil, moerr.NewInvalidInputf(ctx, "duplicate graph property %s on %s", column, t.alias)
		}
		// A property is named after its column, so every label on this
		// element maps the property to the same base column.
		props[column] = column
		t.properties[column] = column
	}
	t.labels[name] = props
	return props, nil
}

func bindGraphEndpoint(ctx context.Context, edge *GraphElementTable, vertices map[string]*GraphElementTable, d tree.GraphEndpointDeclaration) (graphEndpoint, error) {
	vertex := vertices[string(d.Vertex)]
	if vertex == nil {
		return graphEndpoint{}, moerr.NewInvalidInputf(ctx, "edge %s references unknown vertex element %s", edge.alias, d.Vertex)
	}
	if len(d.Columns) != len(vertex.key) || len(d.ReferencedKey) != len(vertex.key) {
		return graphEndpoint{}, moerr.NewInvalidInputf(ctx, "edge %s must reference the complete key of %s", edge.alias, vertex.alias)
	}
	endpoint := graphEndpoint{vertex: vertex}
	for i, ref := range d.ReferencedKey {
		if strings.ToLower(string(ref)) != vertex.key[i] {
			return graphEndpoint{}, moerr.NewInvalidInputf(ctx, "edge %s must reference the key of %s in declaration order", edge.alias, vertex.alias)
		}
		column := strings.ToLower(string(d.Columns[i]))
		src, ok := edge.columns[column]
		if !ok {
			return graphEndpoint{}, moerr.NewInvalidInputf(ctx, "unknown graph endpoint column %s.%s", edge.table, column)
		}
		dst := vertex.columns[vertex.key[i]]
		// Endpoint keys compare within one domain. Do not admit the
		// cross-domain coercions a scalar comparison would apply.
		from, to := makeTypeByPlan2Type(src.typ), makeTypeByPlan2Type(dst.typ)
		if from.IsNumeric() != to.IsNumeric() || from.IsTemporal() != to.IsTemporal() {
			return graphEndpoint{}, moerr.NewInvalidInputf(ctx, "incomparable graph endpoint %s.%s (%s) and %s.%s (%s)", edge.table, column, from, vertex.table, vertex.key[i], to)
		}
		if _, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{GetColExpr(src.typ, 0, int32(i)), GetColExpr(dst.typ, 1, int32(i))}); err != nil {
			return graphEndpoint{}, moerr.NewInvalidInputf(ctx, "incomparable graph endpoint %s.%s and %s.%s: %v", edge.table, column, vertex.table, vertex.key[i], err)
		}
		endpoint.columns = append(endpoint.columns, column)
	}
	return endpoint, nil
}
