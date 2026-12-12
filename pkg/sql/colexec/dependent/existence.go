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

package dependent

import (
	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// EXISTS observes whether the final relation has a row. An input's values
// and order can still matter to operators producing that final result.
// Only template-local copies change; prepared plans retain their original
// expressions and column positions.
func existenceProjectionNodes(q *plan.Query, root int32) map[int32]*plan.Node {
	result := make(map[int32]*plan.Node)
	type demand struct {
		node          int32
		columns       map[int32]bool
		observesRows  bool
		observesOrder bool
		original      bool
	}
	pending := []demand{{node: root}}
	seen := make(map[int32]demand)
	keepInputs := func(n *plan.Node) {
		for _, child := range n.Children {
			pending = append(pending, demand{node: child, original: true})
		}
		for _, step := range n.SourceStep {
			pending = append(pending, demand{node: q.Steps[step], original: true})
		}
	}
	for len(pending) > 0 {
		d := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		required, visited := seen[d.node]
		if required.original {
			continue
		}
		n := q.Nodes[d.node]
		if d.original {
			// An opaque consumer may share this input with a pruned path.
			// Its complete input takes precedence over column or order pruning.
			seen[d.node] = d
			delete(result, d.node)
			keepInputs(n)
			continue
		}
		changed := !visited || d.observesRows && !required.observesRows ||
			d.observesOrder && !required.observesOrder
		required.observesRows = required.observesRows || d.observesRows
		required.observesOrder = required.observesOrder || d.observesOrder
		if !visited {
			required.columns = make(map[int32]bool)
		}
		for col := range d.columns {
			if !required.columns[col] {
				required.columns[col] = true
				changed = true
			}
		}
		if !changed {
			continue
		}
		seen[d.node] = required
		switch n.NodeType {
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_AGG, plan.Node_WINDOW, plan.Node_UNION_ALL:
		default:
			pending = append(pending, demand{node: d.node, original: true})
			continue
		}
		setCount, expand := plan2.DecodeGroupingSetExpandOption(n.ExtraOptions)
		groupCount := 0
		if expand {
			groupCount = len(n.GroupingFlag) / setCount
		}
		copy := proto.Clone(n).(*plan.Node)
		for i, expr := range copy.ProjectList {
			// Expansion consumes the grouping keys and the two synthetic
			// columns even when its caller does not project them.
			if expand && (i < groupCount || i >= len(copy.ProjectList)-2) {
				continue
			}
			if !required.columns[int32(i)] {
				copy.ProjectList[i] = &plan.Expr{Typ: expr.Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
				copy.ProjectList[i].Typ.NotNullable = false
			}
		}
		if n.NodeType == plan.Node_AGG && len(n.GroupBy) == 0 && len(n.FilterList) == 0 && len(required.columns) == 0 {
			// The aggregate itself supplies a row, even when its input is empty.
			copy.NodeType = plan.Node_VALUE_SCAN
			copy.Children, copy.AggList = nil, nil
			result[d.node] = copy
			continue
		}
		childRequired := make(map[int32]bool)
		collect := func(expr *plan.Expr) {
			_ = visitInputColumns(expr, func(col *plan.ColRef) error {
				if col.RelPos == 0 {
					childRequired[col.ColPos] = true
				}
				return nil
			})
		}
		outputs := append(append([]*plan.Expr(nil), copy.FilterList...), copy.ProjectList...)
		paginated := n.Limit != nil || n.Offset != nil
		// A page's order matters once a consumer can distinguish its rows.
		// This node's own filter sees the input before its LIMIT or OFFSET.
		childDemand := demand{
			columns:       childRequired,
			observesRows:  required.observesRows || paginated || len(n.FilterList) != 0 || expand,
			observesOrder: required.observesOrder || required.observesRows && paginated,
		}
		for _, expr := range outputs {
			if childDemand.observesOrder {
				break
			}
			childDemand.observesOrder = plan2.ContainsVolatileFunction(expr)
			if childDemand.observesOrder {
				break
			}
			_ = plan.VisitExprTree(expr, func(e *plan.Expr) error {
				childDemand.observesOrder = childDemand.observesOrder || e.GetDependent() != nil
				return nil
			})
		}
		switch n.NodeType {
		case plan.Node_SORT:
			if childDemand.observesOrder || n.RankOption != nil {
				for _, key := range copy.OrderBy {
					collect(key.Expr)
				}
			} else {
				copy.OrderBy = nil
				copy.NodeType = plan.Node_FILTER
			}
		case plan.Node_WINDOW:
			width := int32(len(q.Nodes[n.Children[0]].ProjectList))
			needsWindow := childDemand.observesOrder
			for _, expr := range outputs {
				_ = visitInputColumns(expr, func(col *plan.ColRef) error {
					needsWindow = needsWindow || col.ColPos >= width
					return nil
				})
			}
			if needsWindow {
				pending = append(pending, demand{node: d.node, original: true})
				continue
			}
			copy.NodeType = plan.Node_FILTER
			copy.WinSpecList = nil
			for _, expr := range outputs {
				_ = visitInputColumns(expr, func(col *plan.ColRef) error { col.RelPos = 0; return nil })
			}
		case plan.Node_AGG:
			// Aggregation observes membership and may consume rows in order.
			childDemand.observesRows, childDemand.observesOrder = true, true
			groupWidth := int32(len(n.GroupBy))
			needed := make(map[int32]bool)
			for _, expr := range outputs {
				_ = visitInputColumns(expr, func(col *plan.ColRef) error {
					if col.ColPos >= groupWidth {
						needed[col.ColPos-groupWidth] = true
					}
					return nil
				})
			}
			remap := make(map[int32]int32)
			copy.AggList = nil
			for i, expr := range n.AggList {
				if needed[int32(i)] {
					remap[int32(i)+groupWidth] = int32(len(copy.AggList)) + groupWidth
					copy.AggList = append(copy.AggList, proto.Clone(expr).(*plan.Expr))
				}
			}
			for _, expr := range outputs {
				_ = visitInputColumns(expr, func(col *plan.ColRef) error {
					if pos, ok := remap[col.ColPos]; ok {
						col.ColPos = pos
					}
					return nil
				})
			}
			// Group keys determine cardinality; only retained aggregate arguments
			// consume input values. HAVING and projected aggregate columns above are
			// in the aggregate-output namespace, not the input namespace.
			for _, expr := range copy.GroupBy {
				collect(expr)
			}
			for _, expr := range copy.AggList {
				collect(expr)
			}
			outputs = nil
		case plan.Node_UNION_ALL:
			childDemand.observesRows = true
		}
		for _, expr := range outputs {
			collect(expr)
		}
		result[d.node] = copy
		if plan2.IsSortRollupOption(n.ExtraOptions) {
			// Preserve the rollup kernel's ordered input and its complete layout.
			keepInputs(n)
			continue
		}
		for _, child := range n.Children {
			childDemand.node = child
			pending = append(pending, childDemand)
		}
	}
	return result
}

// A reducer comparison has its own lhs/rhs tuple namespace. Only the call's
// captures and lhs expressions read this relational input.
func visitInputColumns(expr *plan.Expr, visit func(*plan.ColRef) error) error {
	pending := []*plan.Expr{expr}
	for len(pending) > 0 {
		e := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if e == nil {
			continue
		}
		switch v := e.Expr.(type) {
		case *plan.Expr_Col:
			if err := visit(v.Col); err != nil {
				return err
			}
		case *plan.Expr_F:
			pending = append(pending, v.F.Args...)
		case *plan.Expr_List:
			pending = append(pending, v.List.List...)
		case *plan.Expr_Dependent:
			pending = append(pending, v.Dependent.Inputs...)
			pending = append(pending, v.Dependent.Lhs...)
		}
	}
	return nil
}
