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

import "strconv"

// GraphTable is the SQL/PGQ GRAPH_TABLE table expression (ISO/IEC 9075-16).
//
// The parser keeps some constructs outside the supported subset, such as
// quantifiers without an upper bound, so that the binder can reject each one by
// name instead of reporting a syntax error.
type GraphTable struct {
	Graph   *CStr
	Paths   []GraphPath
	Where   *Where
	Columns SelectExprs
}

// GraphPath is one path pattern: a starting vertex and its hops in written order.
type GraphPath struct {
	Variable    *CStr // path variable in "p = (...)"
	AnyShortest bool  // ANY SHORTEST: one shortest path per pair of ends
	Source      GraphElement
	Hops        []GraphHop
}

type GraphDirection uint8

const (
	GraphOutgoing GraphDirection = iota
	GraphIncoming
	GraphEither
)

// GraphQuantifier records a quantifier written after an edge pattern.
// Min and Max are -1 when absent; Max is -1 for an unbounded upper limit.
type GraphQuantifier struct {
	Text     string
	Min, Max int64
}

// GraphHop is an edge pattern followed by the next vertex in written order.
// Destination is the next vertex in the pattern, independent of the edge direction.
type GraphHop struct {
	Edge, Destination GraphElement
	Direction         GraphDirection
	Abbreviated       bool // "->", "<-" or "-" without brackets
	Quantifier        *GraphQuantifier
}

// GraphElement is a vertex or edge element pattern.
type GraphElement struct {
	Variable *CStr
	Labels   []*CStr // label disjunction; empty when no label expression is written
	Where    *Where
}

func (e GraphElement) Format(ctx *FmtCtx) {
	sep := ""
	if e.Variable != nil {
		ctx.WriteIdentifier(Identifier(e.Variable.Origin()))
		sep = " "
	}
	if len(e.Labels) > 0 {
		ctx.WriteString(sep)
		ctx.WriteString("is ")
		for i, label := range e.Labels {
			if i > 0 {
				ctx.WriteByte('|')
			}
			ctx.WriteIdentifier(Identifier(label.Origin()))
		}
		sep = " "
	}
	if e.Where != nil {
		ctx.WriteString(sep)
		e.Where.Format(ctx)
	}
}

func (q *GraphQuantifier) Format(ctx *FmtCtx) {
	if q.Text != "" {
		ctx.WriteString(q.Text)
		return
	}
	ctx.WriteByte('{')
	if q.Min >= 0 {
		ctx.WriteString(strconv.FormatInt(q.Min, 10))
	}
	if q.Max != q.Min {
		ctx.WriteByte(',')
		if q.Max >= 0 {
			ctx.WriteString(strconv.FormatInt(q.Max, 10))
		}
	}
	ctx.WriteByte('}')
}

func (h GraphHop) Format(ctx *FmtCtx) {
	if h.Direction == GraphIncoming {
		ctx.WriteByte('<')
	}
	ctx.WriteByte('-')
	if !h.Abbreviated {
		ctx.WriteByte('[')
		h.Edge.Format(ctx)
		ctx.WriteString("]-")
	}
	if h.Direction == GraphOutgoing {
		ctx.WriteByte('>')
	}
	if h.Quantifier != nil {
		h.Quantifier.Format(ctx)
	}
	ctx.WriteByte('(')
	h.Destination.Format(ctx)
	ctx.WriteByte(')')
}

func (p GraphPath) Format(ctx *FmtCtx) {
	if p.Variable != nil {
		ctx.WriteIdentifier(Identifier(p.Variable.Origin()))
		ctx.WriteString(" = ")
	}
	if p.AnyShortest {
		ctx.WriteString("any shortest ")
	}
	ctx.WriteByte('(')
	p.Source.Format(ctx)
	ctx.WriteByte(')')
	for _, hop := range p.Hops {
		hop.Format(ctx)
	}
}

func (g *GraphTable) Format(ctx *FmtCtx) {
	ctx.WriteString("graph_table(")
	ctx.WriteIdentifier(Identifier(g.Graph.Origin()))
	ctx.WriteString(" match ")
	for i, path := range g.Paths {
		if i > 0 {
			ctx.WriteString(", ")
		}
		path.Format(ctx)
	}
	if g.Where != nil {
		ctx.WriteByte(' ')
		g.Where.Format(ctx)
	}
	ctx.WriteString(" columns (")
	g.Columns.Format(ctx)
	ctx.WriteString("))")
}

var _ TableExpr = &GraphTable{}
