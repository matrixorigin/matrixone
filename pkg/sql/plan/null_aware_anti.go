// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// nullAwareOperandProven reports whether an operand of a NOT IN comparison is
// NOT NULL where the ANTI join reads it. The proof admits only what cannot
// turn a NOT NULL column into NULL: a literal that is not NULL, and a column
// that reaches a table scan through projections that pass it on, filters,
// either input of an INNER join and the preserved (first) input of LEFT,
// SEMI, ANTI, SINGLE and MARK joins (their inputs are not swapped yet when
// the ANTI join is made). Everything else is unproven: the output of an
// aggregate (MAX() over no rows), of a set operation, of a mark, of a window,
// of a CTE or a table function, the NULL-extended side of an outer join, and
// any expression. A wrong "proven" would keep the plain ANTI join and its
// wrong answer; a wrong "unproven" only costs the null-aware work.
func (builder *QueryBuilder) nullAwareOperandProven(expr *plan.Expr, nodeID int32) bool {
	if lit := expr.GetLit(); lit != nil {
		return !lit.Isnull
	}
	col := expr.GetCol()
	if col == nil || !expr.Typ.NotNullable {
		return false
	}
	return builder.nullAwareColumnProven(col.RelPos, col.ColPos, nodeID, 0)
}

func (builder *QueryBuilder) nullAwareColumnProven(tag, pos, nodeID int32, depth int) bool {
	if depth > 64 || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}
	owns := len(node.BindingTags) > 0 && node.BindingTags[0] == tag
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if !owns || node.TableDef == nil || pos < 0 || int(pos) >= len(node.TableDef.Cols) {
			return false
		}
		def := node.TableDef.Cols[pos]
		return def.Typ.NotNullable || def.NotNull
	case plan.Node_PROJECT:
		if len(node.Children) != 1 {
			return false
		}
		if !owns {
			return builder.nullAwareColumnProven(tag, pos, node.Children[0], depth+1)
		}
		if pos < 0 || int(pos) >= len(node.ProjectList) {
			return false
		}
		next := node.ProjectList[pos]
		if lit := next.GetLit(); lit != nil {
			return !lit.Isnull
		}
		col := next.GetCol()
		if col == nil {
			return false
		}
		return builder.nullAwareColumnProven(col.RelPos, col.ColPos, node.Children[0], depth+1)
	case plan.Node_FILTER:
		if owns || len(node.Children) != 1 {
			return false
		}
		return builder.nullAwareColumnProven(tag, pos, node.Children[0], depth+1)
	case plan.Node_JOIN:
		if owns || len(node.Children) != 2 {
			return false
		}
		switch node.JoinType {
		case plan.Node_INNER:
			for _, child := range node.Children {
				if builder.nodeContainsBindingTag(child, tag) {
					return builder.nullAwareColumnProven(tag, pos, child, depth+1)
				}
			}
			return false
		case plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK:
			if node.IsRightJoin || !builder.nodeContainsBindingTag(node.Children[0], tag) {
				return false
			}
			return builder.nullAwareColumnProven(tag, pos, node.Children[0], depth+1)
		}
	}
	return false
}
