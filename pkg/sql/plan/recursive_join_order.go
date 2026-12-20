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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// joinRecursiveStep joins the previous round of a recursive CTE, if it is one
// of the leaves, with the tables that it can look up, one after another. A
// join with a table on its leading key reads only the rows the round selects
// (FindRecursiveLookup), but only if the round is the other side of the join.
// The ordinary order joins a table with the ones it references first, which
// reads all of them before the first round.
//
// Before a lookup, the round is joined with the tables whose primary key it
// has. That adds no rows, and after the lookup it would have to probe every
// row that the lookup finds.
//
// It returns the leaves with the joined ones replaced by their join, and the
// conditions that are left for the ordinary order.
func (builder *QueryBuilder) joinRecursiveStep(leaves []*plan.Node, conds []*plan.Expr) ([]*plan.Node, []*plan.Expr) {
	if len(leaves) < 3 {
		return leaves, conds
	}
	step := slices.IndexFunc(leaves, builder.isRecursiveStep)
	if step < 0 {
		return leaves, conds
	}
	rest := slices.Delete(slices.Clone(leaves), step, step+1)
	nodeID := leaves[step].NodeId
	tags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(nodeID) {
		tags[tag] = true
	}
	for {
		next := slices.IndexFunc(rest, func(leaf *plan.Node) bool { return isRecursiveLookupLeaf(leaf, tags, conds) })
		if next < 0 {
			break
		}
		if unique := slices.IndexFunc(rest, func(leaf *plan.Node) bool { return isPrimaryKeyLeaf(leaf, tags, conds) }); unique >= 0 {
			next = unique
		}
		for _, tag := range builder.enumerateTags(rest[next].NodeId) {
			tags[tag] = true
		}
		nodeID, conds = builder.appendOrderedJoin([]int32{nodeID, rest[next].NodeId}, conds)
		rest = slices.Delete(rest, next, next+1)
	}
	return append([]*plan.Node{builder.qry.Nodes[nodeID]}, rest...), conds
}

// isRecursiveStep reports whether a leaf only reads the previous round.
func (builder *QueryBuilder) isRecursiveStep(leaf *plan.Node) bool {
	for leaf.NodeType == plan.Node_FILTER && len(leaf.Children) == 1 {
		leaf = builder.qry.Nodes[leaf.Children[0]]
	}
	return leaf.NodeType == plan.Node_RECURSIVE_SCAN
}

// isRecursiveLookupLeaf reports whether a condition equates the leading key
// column of a large enough table with a column of the tables in tags.
func isRecursiveLookupLeaf(leaf *plan.Node, tags map[int32]bool, conds []*plan.Expr) bool {
	return canLookUpScan(leaf) && equatesColumn(leaf, tags, conds, func(pos int32) bool {
		return util.GetSortOrder(leaf.TableDef, pos) == 0
	})
}

// isPrimaryKeyLeaf reports whether a condition equates the primary key of a
// table, if it is one column, with a column of the tables in tags.
func isPrimaryKeyLeaf(leaf *plan.Node, tags map[int32]bool, conds []*plan.Expr) bool {
	if leaf.NodeType != plan.Node_TABLE_SCAN || leaf.TableDef == nil || leaf.TableDef.Pkey == nil || len(leaf.TableDef.Pkey.Names) != 1 {
		return false
	}
	return equatesColumn(leaf, tags, conds, func(pos int32) bool {
		return leaf.TableDef.Cols[pos].Name == leaf.TableDef.Pkey.Names[0]
	})
}

// equatesColumn reports whether a condition equates a column of the leaf that
// match accepts with a column of the tables in tags.
func equatesColumn(leaf *plan.Node, tags map[int32]bool, conds []*plan.Expr, match func(pos int32) bool) bool {
	if len(leaf.BindingTags) == 0 {
		return false
	}
	return slices.ContainsFunc(conds, func(cond *plan.Expr) bool {
		ok, left, right := checkStrictJoinPred(cond)
		if !ok {
			return false
		}
		if right.RelPos != leaf.BindingTags[0] {
			left, right = right, left
		}
		return right.RelPos == leaf.BindingTags[0] && tags[left.RelPos] && match(right.ColPos)
	})
}
