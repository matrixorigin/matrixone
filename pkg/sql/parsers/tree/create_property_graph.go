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

package tree

import "slices"

// CreatePropertyGraph is a SQL/PGQ property graph declaration over base tables.
//
// A graph is a relation of its database, like a view: the planner checks the
// declaration against the base tables of that database and the quoted
// declaration is stored as the relation's definition.
type CreatePropertyGraph struct {
	statementImpl
	IfNotExists bool
	Name        *TableName
	Vertices    []GraphTableDeclaration
	Edges       []GraphEdgeDeclaration
}

// BaseTableNames returns the distinct element tables, sorted.
func (s *CreatePropertyGraph) BaseTableNames() []string {
	names := make([]string, 0, len(s.Vertices)+len(s.Edges))
	for _, v := range s.Vertices {
		names = append(names, string(v.Table))
	}
	for _, e := range s.Edges {
		names = append(names, string(e.Table))
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// GraphTableDeclaration declares one vertex or edge element table.
// Alias and Key are empty when the declaration omits them.
type GraphTableDeclaration struct {
	Table, Alias Identifier
	Key          IdentifierList
	Labels       []GraphLabelDeclaration
}

type GraphLabelDeclaration struct {
	Name       Identifier
	Properties []GraphProperty // nil for NO PROPERTIES
}

// GraphProperty exposes a column. Alias is the written property name in
// "column AS name", which the binder rejects in the supported subset.
type GraphProperty struct{ Column, Alias Identifier }

type GraphEdgeDeclaration struct {
	GraphTableDeclaration
	Source, Destination GraphEndpointDeclaration
}

// GraphEndpointDeclaration pairs edge columns with the referenced vertex key.
type GraphEndpointDeclaration struct {
	Columns, ReferencedKey IdentifierList
	Vertex                 Identifier
}

func (*CreatePropertyGraph) GetStatementType() string { return "Create Property Graph" }
func (*CreatePropertyGraph) GetQueryType() string     { return QueryTypeDDL }
func (*CreatePropertyGraph) StmtKind() StmtKind       { return defaultStatusTyp }

func (d *GraphTableDeclaration) formatTable(ctx *FmtCtx) {
	ctx.WriteIdentifier(d.Table)
	if d.Alias != "" {
		ctx.WriteString(" as ")
		ctx.WriteIdentifier(d.Alias)
	}
	if len(d.Key) > 0 {
		ctx.WriteString(" key (")
		d.Key.Format(ctx)
		ctx.WriteByte(')')
	}
}

func (d *GraphTableDeclaration) formatLabels(ctx *FmtCtx) {
	for _, label := range d.Labels {
		label.Format(ctx)
	}
}

func (d GraphLabelDeclaration) Format(ctx *FmtCtx) {
	ctx.WriteString(" label ")
	ctx.WriteIdentifier(d.Name)
	if len(d.Properties) == 0 {
		ctx.WriteString(" no properties")
		return
	}
	ctx.WriteString(" properties (")
	for i, p := range d.Properties {
		if i > 0 {
			ctx.WriteString(", ")
		}
		ctx.WriteIdentifier(p.Column)
		if p.Alias != "" {
			ctx.WriteString(" as ")
			ctx.WriteIdentifier(p.Alias)
		}
	}
	ctx.WriteByte(')')
}

func (e GraphEndpointDeclaration) Format(ctx *FmtCtx) {
	ctx.WriteString(" key (")
	e.Columns.Format(ctx)
	ctx.WriteString(") references ")
	ctx.WriteIdentifier(e.Vertex)
	ctx.WriteString(" (")
	e.ReferencedKey.Format(ctx)
	ctx.WriteByte(')')
}

func (s *CreatePropertyGraph) Format(ctx *FmtCtx) {
	ctx.WriteString("create property graph ")
	if s.IfNotExists {
		ctx.WriteString("if not exists ")
	}
	s.Name.Format(ctx)
	ctx.WriteString(" vertex tables (")
	for i := range s.Vertices {
		if i > 0 {
			ctx.WriteString(", ")
		}
		s.Vertices[i].formatTable(ctx)
		s.Vertices[i].formatLabels(ctx)
	}
	ctx.WriteByte(')')
	if len(s.Edges) == 0 {
		return
	}
	ctx.WriteString(" edge tables (")
	for i := range s.Edges {
		if i > 0 {
			ctx.WriteString(", ")
		}
		edge := &s.Edges[i]
		edge.formatTable(ctx)
		ctx.WriteString(" source")
		edge.Source.Format(ctx)
		ctx.WriteString(" destination")
		edge.Destination.Format(ctx)
		edge.formatLabels(ctx)
	}
	ctx.WriteByte(')')
}

// DropPropertyGraph removes a graph. Base tables and their rows are untouched.
type DropPropertyGraph struct {
	statementImpl
	Name     *TableName
	IfExists bool
}

func (*DropPropertyGraph) GetStatementType() string { return "Drop Property Graph" }
func (*DropPropertyGraph) GetQueryType() string     { return QueryTypeDDL }
func (*DropPropertyGraph) StmtKind() StmtKind       { return defaultStatusTyp }
func (s *DropPropertyGraph) Format(ctx *FmtCtx) {
	ctx.WriteString("drop property graph ")
	if s.IfExists {
		ctx.WriteString("if exists ")
	}
	s.Name.Format(ctx)
}

// ShowCreatePropertyGraph returns the quoted declaration that recreates a graph.
type ShowCreatePropertyGraph struct {
	showImpl
	Name *TableName
}

func (*ShowCreatePropertyGraph) GetStatementType() string { return "Show Create Property Graph" }
func (*ShowCreatePropertyGraph) GetQueryType() string     { return QueryTypeOth }
func (*ShowCreatePropertyGraph) StmtKind() StmtKind       { return defaultResRowTyp }
func (s *ShowCreatePropertyGraph) Format(ctx *FmtCtx) {
	ctx.WriteString("show create property graph ")
	s.Name.Format(ctx)
}

// ShowPropertyGraphs lists the graphs of a database; DBName is empty for the
// current database.
type ShowPropertyGraphs struct {
	showImpl
	DBName string
}

func (*ShowPropertyGraphs) GetStatementType() string { return "Show Property Graphs" }
func (*ShowPropertyGraphs) GetQueryType() string     { return QueryTypeOth }
func (*ShowPropertyGraphs) StmtKind() StmtKind       { return defaultResRowTyp }
func (s *ShowPropertyGraphs) Format(ctx *FmtCtx) {
	ctx.WriteString("show property graphs")
	if s.DBName != "" {
		ctx.WriteString(" from ")
		ctx.WriteIdentifier(Identifier(s.DBName))
	}
}
