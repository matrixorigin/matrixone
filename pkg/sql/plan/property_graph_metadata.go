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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A property graph stores only its declaration. The table function
// mo_property_graph_metadata(database, declaration) turns one declaration
// into rows when a query runs, so that SHOW PROPERTY GRAPHS and the SQL/PGQ
// information schema views always describe the graph and its base tables as
// they are now. The catalog row supplies the two arguments through CROSS
// APPLY.
//
// Every row has a kind and fills the columns that kind uses; the rest are
// NULL. The rows come from the declaration alone, so an invalid graph is
// still described; only the status needs the base tables.

// PropertyGraphMetadataFunctionName is the table function's SQL name.
const PropertyGraphMetadataFunctionName = "mo_property_graph_metadata"

// Kinds of row the table function returns.
const (
	PropertyGraphRowGraph    = "GRAPH"    // status
	PropertyGraphRowElement  = "ELEMENT"  // element_alias, element_kind, table_name
	PropertyGraphRowKey      = "KEY"      // element_alias, column_name, ordinal_position
	PropertyGraphRowEdgeEnd  = "EDGE_END" // element_alias, edge_end, column_name, vertex_alias, vertex_column_name, ordinal_position
	PropertyGraphRowLabel    = "LABEL"    // element_alias, label_name
	PropertyGraphRowProperty = "PROPERTY" // element_alias, table_name, label_name, property_name, column_name
)

// PropertyGraphMetadataRow is one row of the table function. An empty string
// is a NULL, and so is a zero ordinal position.
type PropertyGraphMetadataRow struct {
	Kind             string
	Status           string
	ElementAlias     string
	ElementKind      string
	TableName        string
	LabelName        string
	PropertyName     string
	ColumnName       string
	OrdinalPosition  int32
	EdgeEnd          string
	VertexAlias      string
	VertexColumnName string
}

// propertyGraphMetadataColumns lists the output columns in order.
var propertyGraphMetadataColumns = []struct {
	name string
	typ  types.T
}{
	{"row_kind", types.T_varchar}, {"status", types.T_varchar},
	{"element_alias", types.T_varchar}, {"element_kind", types.T_varchar}, {"table_name", types.T_varchar},
	{"label_name", types.T_varchar}, {"property_name", types.T_varchar}, {"column_name", types.T_varchar},
	{"ordinal_position", types.T_int32},
	{"edge_end", types.T_varchar}, {"vertex_alias", types.T_varchar}, {"vertex_column_name", types.T_varchar},
}

// graphRelationMissing reports whether a catalog lookup failed only because
// the database or the table is not there, which a lookup usually reports by
// finding nothing.
func graphRelationMissing(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrBadDB) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) ||
		moerr.IsMoErrCode(err, moerr.OkExpectedEOB)
}

// DescribePropertyGraph returns the metadata rows of a stored declaration in
// database. A declaration that cannot be read at all yields the graph row
// alone, marked INVALID. The status is the declaration's fit to its base
// tables as they are at snapshot, the one the declaration was read at: a
// graph seen through a snapshot is checked against that snapshot's tables.
//
// INVALID is a statement about the declaration: a table or column it names is
// missing, or no longer fits. When the catalog could not be read, because the
// statement was canceled or a lookup failed, nothing is known about the graph
// and the failure is returned instead.
func DescribePropertyGraph(compiler CompilerContext, database, declaration string, snapshot *Snapshot) ([]PropertyGraphMetadataRow, error) {
	decl, err := ParseGraphDeclaration(compiler.GetContext(), declaration)
	if err != nil {
		return []PropertyGraphMetadataRow{{Kind: PropertyGraphRowGraph, Status: propertyGraphInvalid}}, nil
	}
	defer decl.Free()
	status := propertyGraphValid
	var lookupFailure error
	if _, err = bindPropertyGraphLookup(compiler, database, decl, snapshot, &lookupFailure); err != nil {
		if lookupFailure != nil && !graphRelationMissing(lookupFailure) {
			return nil, lookupFailure
		}
		status = propertyGraphInvalid
	}
	rows := []PropertyGraphMetadataRow{{Kind: PropertyGraphRowGraph, Status: status}}
	element := func(d *tree.GraphTableDeclaration, kind string) {
		alias := string(d.Alias)
		rows = append(rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowElement, ElementAlias: alias, ElementKind: kind, TableName: string(d.Table)})
		for i, column := range d.Key {
			rows = append(rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowKey, ElementAlias: alias, ColumnName: string(column), OrdinalPosition: int32(i + 1)})
		}
		for _, label := range d.Labels {
			rows = append(rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowLabel, ElementAlias: alias, LabelName: string(label.Name)})
			for _, property := range label.Properties {
				name := property.Alias
				if name == "" {
					name = property.Column
				}
				rows = append(rows, PropertyGraphMetadataRow{Kind: PropertyGraphRowProperty, ElementAlias: alias, TableName: string(d.Table),
					LabelName: string(label.Name), PropertyName: string(name), ColumnName: string(property.Column)})
			}
		}
	}
	end := func(edge string, e tree.GraphEndpointDeclaration, name string) {
		for i, column := range e.Columns {
			row := PropertyGraphMetadataRow{Kind: PropertyGraphRowEdgeEnd, ElementAlias: edge, EdgeEnd: name,
				ColumnName: string(column), VertexAlias: string(e.Vertex), OrdinalPosition: int32(i + 1)}
			if i < len(e.ReferencedKey) {
				row.VertexColumnName = string(e.ReferencedKey[i])
			}
			rows = append(rows, row)
		}
	}
	for i := range decl.Vertices {
		element(&decl.Vertices[i], "VERTEX")
	}
	for i := range decl.Edges {
		edge := &decl.Edges[i]
		element(&edge.GraphTableDeclaration, "EDGE")
		end(string(edge.Alias), edge.Source, "SOURCE")
		end(string(edge.Alias), edge.Destination, "DESTINATION")
	}
	return rows, nil
}

// propertyGraphMetadataViews are the information schema views that may call
// the table function.
var propertyGraphMetadataViews = []string{
	"property_graphs", "pg_element_tables", "pg_element_table_key_columns", "pg_edge_table_components",
	"pg_element_table_labels", "pg_labels", "pg_element_table_properties", "pg_label_properties",
	"pg_property_data_types",
}

func isPropertyGraphMetadataView(view string) bool {
	return slices.ContainsFunc(propertyGraphMetadataViews, func(name string) bool { return strings.EqualFold(name, view) })
}

// propertyGraphListingKey marks the planning of SHOW PROPERTY GRAPHS, the one
// statement besides the views that reads the table function.
type propertyGraphListingKey struct{}

// The table function binds whatever declaration it is given, which would let
// any caller probe for tables and columns it cannot see. It is therefore
// private to the information schema views and to SHOW PROPERTY GRAPHS, which
// pass it only stored declarations of graphs the session may list.
func (builder *QueryBuilder) requirePropertyGraphMetadataCaller(ctx *BindContext) error {
	if builder.GetContext().Value(propertyGraphListingKey{}) != nil {
		return nil
	}
	return requireSubscriptionMetadataView(builder.GetContext(), ctx, builder.persistedViewTarget, PropertyGraphMetadataFunctionName)
}

func (builder *QueryBuilder) buildPropertyGraphMetadata(ctx *BindContext, exprs []*Expr, children []int32) (int32, error) {
	if err := builder.requirePropertyGraphMetadataCaller(ctx); err != nil {
		return 0, err
	}
	if len(exprs) != 2 {
		return 0, moerr.NewInvalidInputf(builder.GetContext(), "%s requires a database and a declaration", PropertyGraphMetadataFunctionName)
	}
	args := make([]*Expr, len(exprs))
	for i, expr := range exprs {
		arg, err := forceCastExpr(builder.GetContext(), expr, Type{Id: int32(types.T_text)})
		if err != nil {
			return 0, err
		}
		args[i] = arg
	}
	node := &planpb.Node{NodeType: planpb.Node_FUNCTION_SCAN, Stats: &planpb.Stats{},
		TableDef: &TableDef{TableType: "func_table", Cols: propertyGraphMetadataColDefs(),
			TblFunc: &planpb.TableFunction{Name: PropertyGraphMetadataFunctionName, IsSingle: true}},
		BindingTags: []int32{builder.genNewBindTag()}, Children: children, TblFuncExprList: args,
		// The declarations come from a catalog scan at this snapshot, and
		// each is described against the tables of the same snapshot.
		ScanSnapshot: DeepCopySnapshot(ctx.snapshot)}
	return builder.appendNode(node, ctx), nil
}

func propertyGraphMetadataColDefs() []*ColDef {
	defs := make([]*ColDef, len(propertyGraphMetadataColumns))
	for i, c := range propertyGraphMetadataColumns {
		typ := Type{Id: int32(c.typ)}
		if c.typ == types.T_varchar {
			typ.Width = types.MaxVarcharLen
		}
		defs[i] = &ColDef{Name: c.name, Typ: typ}
	}
	return defs
}
