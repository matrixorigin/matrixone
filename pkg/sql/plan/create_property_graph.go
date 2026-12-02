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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// BindCreatePropertyGraph validates the declaration and captures identities at one snapshot.
func BindCreatePropertyGraph(compiler CompilerContext, database string, stmt *tree.CreatePropertyGraph, snapshot *Snapshot) (*PropertyGraph, error) {
	ctx := compiler.GetContext()
	if database == "" {
		return nil, moerr.NewNoDB(ctx)
	}
	g := &PropertyGraph{Vertices: make(map[string][]*GraphElementTable), Edges: make(map[string][]*GraphEdgeTable)}
	vertices := make(map[tree.Identifier]*GraphElementTable)
	aliases := make(map[tree.Identifier]bool)
	labelProperties := make(map[tree.Identifier]map[string]string)
	propertyTypes := make(map[string]Type)
	bind := func(decl tree.GraphTableDeclaration) (*GraphElementTable, error) {
		if aliases[decl.Alias] {
			return nil, moerr.NewInvalidInputf(ctx, "duplicate graph element alias %s", decl.Alias)
		}
		aliases[decl.Alias] = true
		table, err := bindGraphElementTable(compiler, database, decl, snapshot)
		if err != nil {
			return nil, err
		}
		for _, label := range decl.Labels {
			props, err := table.bindLabel(ctx, label)
			if err != nil {
				return nil, err
			}
			previous, shared := labelProperties[label.Name]
			if shared && len(previous) != len(props) {
				return nil, moerr.NewInvalidInputf(ctx, "inconsistent property set for graph label %s", label.Name)
			}
			for prop, col := range props {
				if _, ok := previous[prop]; shared && !ok {
					return nil, moerr.NewInvalidInputf(ctx, "inconsistent property set for graph label %s", label.Name)
				}
				typ := table.columns[col].typ
				typ.AutoIncr = false
				if other, ok := propertyTypes[prop]; ok && !sameFunctionalValueType(other, typ) {
					return nil, moerr.NewInvalidInputf(ctx, "inconsistent declared type for graph property %s", prop)
				}
				propertyTypes[prop] = typ
			}
			labelProperties[label.Name] = props
		}
		return table, nil
	}
	for _, decl := range stmt.Vertices {
		vertex, err := bind(decl)
		if err != nil {
			return nil, err
		}
		vertices[decl.Alias] = vertex
		g.allVertices = append(g.allVertices, vertex)
		for _, label := range decl.Labels {
			name := string(label.Name)
			g.Vertices[name] = append(g.Vertices[name], vertex)
		}
	}
	for _, decl := range stmt.Edges {
		table, err := bind(decl.GraphTableDeclaration)
		if err != nil {
			return nil, err
		}
		source, err := bindGraphEndpoint(ctx, table, vertices[decl.Source.Vertex], decl.Source)
		if err != nil {
			return nil, err
		}
		destination, err := bindGraphEndpoint(ctx, table, vertices[decl.Destination.Vertex], decl.Destination)
		if err != nil {
			return nil, err
		}
		edge := &GraphEdgeTable{GraphElementTable: *table, Source: source, Destination: destination}
		for _, label := range decl.Labels {
			name := string(label.Name)
			g.Edges[name] = append(g.Edges[name], edge)
		}
	}
	return g, nil
}

func bindGraphElementTable(compiler CompilerContext, database string, decl tree.GraphTableDeclaration, snapshot *Snapshot) (*GraphElementTable, error) {
	ctx := compiler.GetContext()
	table := string(decl.Table)
	obj, def, err := compiler.Resolve(database, table, snapshot, nil)
	if err != nil {
		return nil, err
	}
	if def == nil {
		return nil, moerr.NewNoSuchTable(ctx, database, table)
	}
	if def.TableType != catalog.SystemOrdinaryRel || def.IsTemporary || obj == nil || obj.PubInfo != nil || obj.SchemaName != database || obj.ObjName != table {
		return nil, moerr.NewNotSupportedf(ctx, "graph element %s requires an ordinary base table in %s", decl.Alias, database)
	}
	pk, ok := primaryKeyColumnPositions(def)
	if !ok || len(pk) != len(decl.Key) {
		return nil, moerr.NewInvalidInputf(ctx, "graph key for %s must match its declared primary key", table)
	}
	t := &GraphElementTable{alias: string(decl.Alias), labels: make(map[string]map[string]string), Table: table, relationID: def.TblId, columns: make(map[string]graphColumnBinding), Properties: make(map[string]string)}
	for i, pos := range pk {
		col := def.Cols[pos]
		if col.Hidden || col.Name != string(decl.Key[i]) {
			return nil, moerr.NewInvalidInputf(ctx, "graph key for %s must match its declared primary key in order", table)
		}
		// Repeated variables and undirected self-loops compare element keys
		// with SQL equality. Each component must distinguish physical rows.
		if !primaryKeyColumnTypeSupportsSQLEqualityProof(col.Typ) {
			return nil, moerr.NewNotSupportedf(ctx, "graph key %s.%s requires SQL equality to distinguish stored primary keys", table, col.Name)
		}
		t.Key = append(t.Key, col.Name)
	}
	for _, col := range def.Cols {
		if !col.Hidden {
			t.columns[col.Name] = graphColumnBinding{seqnum: col.Seqnum, typ: col.Typ}
		}
	}
	return t, nil
}

// A label declares its own property set. Once a table matches a pattern,
// all properties exposed by its labels are available on that element.
func (t *GraphElementTable) bindLabel(ctx context.Context, label tree.GraphLabelDeclaration) (map[string]string, error) {
	name := string(label.Name)
	if _, exists := t.labels[name]; exists {
		return nil, moerr.NewInvalidInputf(ctx, "duplicate graph label %s on %s", name, t.alias)
	}
	props := make(map[string]string, len(label.Properties))
	for _, prop := range label.Properties {
		column := string(prop.Column)
		if _, ok := t.columns[column]; !ok {
			return nil, moerr.NewInvalidInputf(ctx, "unknown graph property column %s.%s", t.Table, column)
		}
		property := string(prop.Alias)
		if property == "" {
			property = column
		}
		if _, ok := props[property]; ok {
			return nil, moerr.NewInvalidInputf(ctx, "duplicate graph property %s on %s", property, t.alias)
		}
		if other, ok := t.Properties[property]; ok && other != column {
			return nil, moerr.NewInvalidInputf(ctx, "graph property %s on %s maps to both %s and %s", property, t.alias, other, column)
		}
		props[property] = column
		t.Properties[property] = column
	}
	t.labels[name] = props
	return props, nil
}

func bindGraphEndpoint(ctx context.Context, edge, vertex *GraphElementTable, decl tree.GraphEndpointDeclaration) (GraphEndpoint, error) {
	if vertex == nil {
		return GraphEndpoint{}, moerr.NewInvalidInputf(ctx, "unknown vertex alias %s", decl.Vertex)
	}
	if len(decl.Columns) != len(vertex.Key) || !slices.EqualFunc(decl.ReferencedKey, vertex.Key, func(a tree.Identifier, b string) bool { return string(a) == b }) {
		return GraphEndpoint{}, moerr.NewInvalidInputf(ctx, "endpoint on %s must reference the complete ordered key of %s", edge.alias, vertex.alias)
	}
	endpoint := GraphEndpoint{Vertex: vertex}
	for i, key := range decl.Columns {
		column := string(key)
		src, ok := edge.columns[column]
		if !ok {
			return GraphEndpoint{}, moerr.NewInvalidInputf(ctx, "unknown graph endpoint column %s.%s", edge.Table, column)
		}
		dst := vertex.columns[vertex.Key[i]]
		// A MySQL scalar comparison may coerce a date or a string to a
		// number. An endpoint compares declared keys, including mixed
		// numeric widths, and cannot use those cross-domain coercions.
		from, to := makeTypeByPlan2Type(src.typ), makeTypeByPlan2Type(dst.typ)
		if from.IsNumeric() != to.IsNumeric() || from.IsTemporal() != to.IsTemporal() {
			return GraphEndpoint{}, moerr.NewInvalidInputf(ctx, "incomparable graph endpoint %s.%s (%s) and %s.%s (%s)", edge.Table, column, from, vertex.Table, vertex.Key[i], to)
		}
		if _, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{GetColExpr(src.typ, 0, int32(i)), GetColExpr(dst.typ, 1, int32(i))}); err != nil {
			return GraphEndpoint{}, moerr.NewInvalidInputf(ctx, "incomparable graph endpoint %s.%s and %s.%s: %v", edge.Table, column, vertex.Table, vertex.Key[i], err)
		}
		endpoint.Columns = append(endpoint.Columns, column)
	}
	return endpoint, nil
}
