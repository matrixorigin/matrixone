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
	"maps"
	"slices"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
)

// attachUniqueDerivedDimensions makes a derived table a dimension of a table
// that is itself a dimension. getJoinGraph finds dimensions by primary keys and
// column statistics, which a derived table lacks, so it leaves one as a root,
// joined after every dimension's subtree is built. By then a dimension it would
// filter has joined its own parent in full: LDBC BI 13 joined all of message
// with all likes before the few hundred people whose messages it needs.
//
// The derived table must be provably unique on its join key, so joining it
// first cannot multiply rows however wrong its estimate is, and be estimated
// smaller than the table it joins. Its own dimensions join it before that, so
// the proof covers them too: getJoinGraph also attaches one whose key is only
// nearly unique by its statistics, and the few keys that repeat in it can be
// the ones most rows have. A table that is no dimension is left alone:
// the ordering of the roots already starts from the smallest inputs, and may
// reach that table through a more selective one (LDBC Interactive 12).
func (builder *QueryBuilder) attachUniqueDerivedDimensions(vertices []*joinVertex, conds []*planpb.Expr) {
	tag2Vert := make(map[int32]int32)
	for i, vertex := range vertices {
		for _, tag := range builder.enumerateTags(vertex.node.NodeId) {
			tag2Vert[tag] = int32(i)
		}
	}
	// The columns of the first vertex that each {vertex, vertex} pair joins on.
	keys := make(map[[2]int32]map[[2]int32]bool)
	candidates := make(map[[2]int32]bool)
	for _, cond := range conds {
		ok, left, right := checkStrictJoinPred(cond)
		if !ok {
			continue
		}
		for _, side := range [2][2]*planpb.ColRef{{left, right}, {right, left}} {
			derived, okDerived := tag2Vert[side[0].RelPos]
			dimension, okDimension := tag2Vert[side[1].RelPos]
			if !okDerived || !okDimension || derived == dimension {
				continue
			}
			pair := [2]int32{derived, dimension}
			if keys[pair] == nil {
				keys[pair] = make(map[[2]int32]bool)
			}
			keys[pair][[2]int32{side[0].RelPos, side[0].ColPos}] = true
			if builder.tag2Table[side[0].RelPos] == nil && vertices[dimension].parent != -1 &&
				vertices[derived].node.Stats.Outcnt < vertices[dimension].node.Stats.Outcnt {
				candidates[pair] = true
			}
		}
	}
	// Do not give up early filtering for a runtime filter the query rules out.
	// The final tree and build size are checked later by generateRuntimeFilters.
	allowDeepFilter := supportsSelectRuntimeFilterTree(builder.qry) &&
		(builder.optimizerHints == nil || builder.optimizerHints.runtimeFilter == 0)
	pairs := slices.SortedFunc(maps.Keys(candidates), func(a, b [2]int32) int { return slices.Compare(a[:], b[:]) })
	for _, pair := range pairs {
		derived, dimension := pair[0], pair[1]
		if vertices[derived].parent != -1 {
			continue
		}
		parent := vertices[dimension].parent
		if allowDeepFilter && len(keys[pair]) == 1 && maps.Equal(keys[pair], keys[[2]int32{derived, parent}]) &&
			vertices[parent].node.Stats.Outcnt >= vertices[dimension].node.Stats.Outcnt &&
			canPruneParentOnSharedKey(vertices[parent].node, keys[[2]int32{parent, derived}], keys[[2]int32{parent, dimension}]) {
			continue
		}
		if builder.rowsUniqueOn(vertices[derived].node.NodeId, keys[pair]) &&
			builder.dimensionsKeepRows(derived, vertices, keys) {
			setParent(derived, dimension, vertices)
		}
	}
}

// Keep the derived table independent when its single key can prune the
// larger parent scan on its leading sort column. Attaching it below a
// multi-key join can lose that filter: deep runtime filters need one key.
func canPruneParentOnSharedKey(parent *planpb.Node, direct, viaDimension map[[2]int32]bool) bool {
	if len(direct) != 1 || len(viaDimension) < 2 || parent.NodeType != planpb.Node_TABLE_SCAN ||
		len(parent.BindingTags) != 1 || parent.TableDef == nil || parent.TableDef.Pkey == nil {
		return false
	}
	for key := range direct {
		pos := key[1]
		return viaDimension[key] && key[0] == parent.BindingTags[0] &&
			pos >= 0 && int(pos) < len(parent.TableDef.Cols) && parent.TableDef.Cols[pos] != nil &&
			sqlutil.GetSortOrder(parent.TableDef, pos) == 0
	}
	return false
}

// dimensionsKeepRows reports whether joining a vertex with its dimensions, and
// those with theirs, provably repeats none of its rows. keys holds the columns
// of the first vertex that each {vertex, vertex} pair joins on.
func (builder *QueryBuilder) dimensionsKeepRows(vid int32, vertices []*joinVertex, keys map[[2]int32]map[[2]int32]bool) bool {
	for child := range vertices[vid].children {
		nodeID := vertices[child].node.NodeId
		if !builder.atMostOneRow(nodeID) && !builder.rowsUniqueOn(nodeID, keys[[2]int32{child, vid}]) ||
			!builder.dimensionsKeepRows(child, vertices, keys) {
			return false
		}
	}
	return true
}

// rowsUniqueOn reports whether no two rows of a node agree on all the given
// columns, each a {binding tag, position}, leaving rows with a NULL aside: an
// equality join never matches them. It is a proof from the plan's structure
// and reads no estimates. An unknown shape is not unique.
func (builder *QueryBuilder) rowsUniqueOn(nodeID int32, cols map[[2]int32]bool) bool {
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case planpb.Node_TABLE_SCAN:
		return len(node.BindingTags) > 0 && scanUniqueOn(node, columnsOfTag(cols, node.BindingTags[0]))

	case planpb.Node_FILTER, planpb.Node_SORT:
		return len(node.Children) == 1 && builder.rowsUniqueOn(node.Children[0], cols)

	case planpb.Node_PROJECT:
		if len(node.Children) != 1 || len(node.BindingTags) != 1 {
			return false
		}
		return builder.rowsUniqueOn(node.Children[0], sourceColumns(node.BindingTags[0], node.ProjectList, cols))

	case planpb.Node_JOIN:
		// These keep or drop left rows and never repeat one.
		return (node.JoinType == planpb.Node_SEMI || node.JoinType == planpb.Node_ANTI) &&
			builder.rowsUniqueOn(node.Children[0], cols)

	case planpb.Node_AGG:
		return builder.groupsUniqueOn(node, cols)

	case planpb.Node_SINK_SCAN:
		if len(node.SourceStep) != 1 || len(node.BindingTags) != 1 {
			return false
		}
		step := node.SourceStep[0]
		if step < 0 || int(step) >= len(builder.qry.Steps) {
			return false
		}
		sink := builder.qry.Nodes[builder.qry.Steps[step]]
		// A recursive CTE's scans also read a SINK, but its steps form a cycle.
		if sink.NodeType != planpb.Node_SINK || sink.ExtraOptions != materialized.CTESinkOption || len(sink.Children) != 1 {
			return false
		}
		return builder.rowsUniqueOn(sink.Children[0], sourceColumns(node.BindingTags[0], sink.ProjectList, cols))
	}
	return false
}

// groupsUniqueOn reports whether the given columns identify a group. They do
// when they are all the grouping keys, or when they determine the others: with
// GROUP BY p.id, p.name and p.id the primary key of p, p.id alone is unique.
func (builder *QueryBuilder) groupsUniqueOn(agg *planpb.Node, cols map[[2]int32]bool) bool {
	if hasInactiveGroupingColumn(agg.GroupingFlag) || IsSortRollupOption(agg.ExtraOptions) {
		return false
	}
	if len(agg.GroupBy) == 0 {
		return true
	}
	if len(agg.BindingTags) == 0 {
		return false
	}
	groupTag := agg.BindingTags[0]
	known := make(map[[2]int32]bool, len(agg.GroupBy))
	for i, key := range agg.GroupBy {
		if col := key.GetCol(); col != nil && cols[[2]int32{groupTag, int32(i)}] {
			known[[2]int32{col.RelPos, col.ColPos}] = true
		}
	}
	for i, key := range agg.GroupBy {
		if cols[[2]int32{groupTag, int32(i)}] {
			continue
		}
		col := key.GetCol()
		if col == nil {
			return false
		}
		sourceID, ok := builder.tag2NodeID[col.RelPos]
		if !ok {
			return false
		}
		source := builder.qry.Nodes[sourceID]
		if source.NodeType != planpb.Node_TABLE_SCAN || !scanUniqueOn(source, columnsOfTag(known, col.RelPos)) {
			return false
		}
	}
	return true
}

// sourceColumns maps the columns of a projection, bound to tag, to the input
// columns they copy. Computed ones are dropped, which only weakens the proof.
func sourceColumns(tag int32, projectList []*planpb.Expr, cols map[[2]int32]bool) map[[2]int32]bool {
	sources := make(map[[2]int32]bool, len(cols))
	for _, pos := range columnsOfTag(cols, tag) {
		if int(pos) < len(projectList) {
			if col := projectList[pos].GetCol(); col != nil {
				sources[[2]int32{col.RelPos, col.ColPos}] = true
			}
		}
	}
	return sources
}

func columnsOfTag(cols map[[2]int32]bool, tag int32) []int32 {
	var positions []int32
	for col := range cols {
		if col[0] == tag {
			positions = append(positions, col[1])
		}
	}
	return positions
}
