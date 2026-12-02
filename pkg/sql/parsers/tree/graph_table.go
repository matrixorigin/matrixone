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

// GraphTable is a SQL/PGQ table expression. Hops are in written order.
type GraphTable struct {
	Graph   *CStr
	Source  GraphElement
	Hops    []GraphHop
	Where   *Where
	Columns SelectExprs
}

type GraphDirection uint8

const (
	GraphOutgoing GraphDirection = iota
	GraphIncoming
	GraphEither
)

// GraphHop keeps the next vertex in pattern order, independent of edge direction.
type GraphHop struct {
	Edge, Destination GraphElement
	Direction         GraphDirection
}

type GraphElement struct {
	Variable *CStr
	Labels   []*CStr
	Where    *Where
}

func (e GraphElement) Format(ctx *FmtCtx) {
	if e.Variable != nil {
		ctx.WriteIdentifier(Identifier(e.Variable.Origin()))
	}
	if len(e.Labels) > 0 {
		if e.Variable != nil {
			ctx.WriteByte(' ')
		}
		ctx.WriteString("is ")
		for i, label := range e.Labels {
			if i > 0 {
				ctx.WriteByte('|')
			}
			ctx.WriteIdentifier(Identifier(label.Origin()))
		}
	}
	if e.Where != nil {
		ctx.WriteByte(' ')
		e.Where.Format(ctx)
	}
}

func (g *GraphTable) Format(ctx *FmtCtx) {
	ctx.WriteString("graph_table(")
	ctx.WriteIdentifier(Identifier(g.Graph.Origin()))
	ctx.WriteString(" match (")
	g.Source.Format(ctx)
	ctx.WriteByte(')')
	for _, hop := range g.Hops {
		if hop.Direction == GraphIncoming {
			ctx.WriteByte('<')
		}
		ctx.WriteString("-[")
		hop.Edge.Format(ctx)
		ctx.WriteString("]-")
		if hop.Direction == GraphOutgoing {
			ctx.WriteByte('>')
		}
		ctx.WriteByte('(')
		hop.Destination.Format(ctx)
		ctx.WriteByte(')')
	}
	if g.Where != nil {
		ctx.WriteByte(' ')
		g.Where.Format(ctx)
	}
	ctx.WriteString(" columns (")
	g.Columns.Format(ctx)
	ctx.WriteString("))")
}
