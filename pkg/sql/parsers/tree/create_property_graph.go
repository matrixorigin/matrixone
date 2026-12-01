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

// CreatePropertyGraph defines explicitly keyed vertex and edge tables.
type CreatePropertyGraph struct {
	statementImpl
	Name     Identifier
	Vertices []GraphTableDeclaration
	Edges    []GraphEdgeDeclaration
}

// BaseTableNames returns the distinct vertex and edge source names in lock order.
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

type GraphTableDeclaration struct {
	Table, Alias Identifier
	Key          IdentifierList
	Labels       []GraphLabelDeclaration
}

type GraphLabelDeclaration struct {
	Name       Identifier
	Properties []GraphProperty
}

type GraphProperty struct{ Column, Alias Identifier }

type GraphEdgeDeclaration struct {
	GraphTableDeclaration
	Source, Destination GraphEndpointDeclaration
}

type GraphEndpointDeclaration struct {
	Columns, ReferencedKey IdentifierList
	Vertex                 Identifier
}

func (*CreatePropertyGraph) GetStatementType() string { return "Create Property Graph" }
func (*CreatePropertyGraph) GetQueryType() string     { return QueryTypeDDL }
func (*CreatePropertyGraph) StmtKind() StmtKind       { return frontendStatusTyp }

func (d *GraphTableDeclaration) formatTable(ctx *FmtCtx) {
	ctx.WriteIdentifier(d.Table)
	ctx.WriteString(" as ")
	ctx.WriteIdentifier(d.Alias)
	ctx.WriteString(" key (")
	d.Key.Format(ctx)
	ctx.WriteByte(')')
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
	ctx.WriteIdentifier(s.Name)
	ctx.WriteString(" vertex tables (")
	for i, vertex := range s.Vertices {
		if i > 0 {
			ctx.WriteString(", ")
		}
		vertex.formatTable(ctx)
		for _, label := range vertex.Labels {
			label.Format(ctx)
		}
	}
	ctx.WriteByte(')')
	if len(s.Edges) == 0 {
		return
	}
	ctx.WriteString(" edge tables (")
	for i, edge := range s.Edges {
		if i > 0 {
			ctx.WriteString(", ")
		}
		edge.formatTable(ctx)
		ctx.WriteString(" source")
		edge.Source.Format(ctx)
		ctx.WriteString(" destination")
		edge.Destination.Format(ctx)
		for _, label := range edge.Labels {
			label.Format(ctx)
		}
	}
	ctx.WriteByte(')')
}

type DropPropertyGraph struct {
	statementImpl
	Name     Identifier
	IfExists bool
}

func (*DropPropertyGraph) GetStatementType() string { return "Drop Property Graph" }
func (*DropPropertyGraph) GetQueryType() string     { return QueryTypeDDL }
func (*DropPropertyGraph) StmtKind() StmtKind       { return frontendStatusTyp }
func (s *DropPropertyGraph) Format(ctx *FmtCtx) {
	ctx.WriteString("drop property graph ")
	if s.IfExists {
		ctx.WriteString("if exists ")
	}
	ctx.WriteIdentifier(s.Name)
}

type ShowCreatePropertyGraph struct {
	statementImpl
	Name Identifier
}

func (*ShowCreatePropertyGraph) GetStatementType() string { return "Show Create Property Graph" }
func (*ShowCreatePropertyGraph) GetQueryType() string     { return QueryTypeOth }
func (*ShowCreatePropertyGraph) StmtKind() StmtKind       { return compositeResRowType }
func (s *ShowCreatePropertyGraph) Format(ctx *FmtCtx) {
	ctx.WriteString("show create property graph ")
	ctx.WriteIdentifier(s.Name)
}
