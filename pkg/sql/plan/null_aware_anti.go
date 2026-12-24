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
// the ANTI join is made), and an aggregate's group key whose input expression
// is proven. Everything else is unproven: an aggregate's result (MAX() over
// no rows), the output of a set operation, of a mark, of a window,
// of a CTE or a table function, the NULL-extended side of an outer join, and
// any expression. A wrong "proven" would keep the plain ANTI join and its
// wrong answer; a wrong "unproven" only costs the null-aware work.
func (builder *QueryBuilder) nullAwareOperandProven(expr *plan.Expr, nodeID int32) bool {
	if lit := expr.GetLit(); lit != nil {
		return !lit.Isnull
	}
	return builder.nullAwareOperandProvenAt(expr, nodeID, 0)
}

func (builder *QueryBuilder) nullAwareOperandProvenAt(expr *plan.Expr, nodeID int32, depth int) bool {
	if lit := expr.GetLit(); lit != nil {
		return !lit.Isnull
	}
	col := expr.GetCol()
	if col == nil || !expr.Typ.NotNullable {
		return false
	}
	return builder.nullAwareColumnProven(col.RelPos, col.ColPos, nodeID, depth)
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
	case plan.Node_AGG:
		// A group key repeats the values of its input expression: it is
		// NULL only if that expression can be NULL. Aggregate results (MAX()
		// over no rows) are never proven, and neither are the keys of grouping
		// sets and ROLLUP, whose super-aggregate rows carry NULL keys.
		if !owns || len(node.Children) != 1 || len(node.GroupingFlag) > 0 || pos < 0 || int(pos) >= len(node.GroupBy) {
			return false
		}
		return builder.nullAwareOperandProvenAt(node.GroupBy[pos], node.Children[0], depth+1)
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

// clearOuterFactUnderListFilter makes a null-aware RIGHT ANTI join whose list
// gets a runtime filter or an index join from the outer build keep main's
// handling of NULL outer keys. Such an outer row stays only when the list is
// empty, and the filtered list cannot tell that: it may be empty although the
// list is not. Seeing the whole list instead would cost what the filter saves
// (measured: twice the time at 10M list rows). So plan, filter and answer stay
// as on main for that shape; the list fact (a NULL list key) is unaffected.
// A shuffled join's dependency spec has no expression (neither Expr nor
// BuildExpr) and filters nothing.
func (builder *QueryBuilder) clearOuterFactUnderListFilter(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		builder.clearOuterFactUnderListFilter(child)
	}
	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_ANTI || !node.IsRightJoin || !node.NullAwareOuter {
		return
	}
	for _, spec := range node.RuntimeFilterBuildList {
		if spec.GetExpr() != nil || spec.GetBuildExpr() != nil {
			node.NullAwareOuter = false
			return
		}
	}
}

// clearNullAwareUnderEarlyStop gives main's plain join to a null-aware ANTI
// join that streams its outer side (not a RIGHT join) when a parent can stop
// reading early: a LIMIT, or the probe side of a RIGHT SEMI join, with no
// sort, aggregate, window or build side in between. The plain join stops
// with that parent; the null-aware one could have to read the whole outer
// side before it knows it has no row (a NULL list key, or leading NULL
// outer keys). Runs after the join sides are final and before runtime
// filters and index joins, so the plain join gets main's filters too.
func (builder *QueryBuilder) clearNullAwareUnderEarlyStop(nodeID int32, stops bool) {
	node := builder.qry.Nodes[nodeID]
	if node.Limit != nil && node.NodeType != plan.Node_SORT {
		stops = true
	}
	if stops && node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_ANTI && !node.IsRightJoin {
		node.NullAwareOuter, node.NullAwareList = false, false
	}
	switch node.NodeType {
	case plan.Node_SORT, plan.Node_AGG, plan.Node_WINDOW, plan.Node_TIME_WINDOW, plan.Node_FILL,
		plan.Node_PARTITION:
		// They read all their input before their first row, unless their
		// own LIMIT lets them stop.
		stops = stops && node.Limit != nil && node.NodeType != plan.Node_SORT
	}
	for i, child := range node.Children {
		childStops := stops
		if node.NodeType == plan.Node_JOIN && len(node.Children) == 2 {
			if i == 1 {
				childStops = false // the build side is read completely
			} else if node.JoinType == plan.Node_SEMI && node.IsRightJoin {
				childStops = true // a RIGHT SEMI join stops its probe once every build row matched
			}
		}
		builder.clearNullAwareUnderEarlyStop(child, childStops)
	}
}
