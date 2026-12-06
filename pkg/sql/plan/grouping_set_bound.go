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

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// Cap an existing estimate, never infer a group count from missing NDVs.
// With one source binding, each nonempty mask can produce at most one key
// per source row plus an all-NULL key from an outer join. The explicit set
// ID keeps empty or repeated masks distinct.
func (builder *QueryBuilder) capSingleBindingGroupingSets(agg *Node, estimate float64) float64 {
	expand := builder.qry.Nodes[agg.Children[0]]
	if expand.NodeType != pb.Node_PROJECT || len(expand.Children) != 1 || len(expand.BindingTags) != 1 || len(agg.GroupingFlag) != 0 {
		return estimate
	}
	sets, ok := DecodeGroupingSetExpandOption(expand.ExtraOptions)
	keys := len(agg.GroupBy) - 1
	if !ok || keys < 1 || len(expand.GroupingFlag)/sets != keys || len(expand.GroupingFlag)%sets != 0 || len(expand.ProjectList) < keys+2 {
		return estimate
	}
	idPos := len(expand.ProjectList) - 1
	setID := agg.GroupBy[keys].GetCol()
	if setID == nil || setID.RelPos != expand.BindingTags[0] || int(setID.ColPos) != idPos {
		return estimate
	}
	var scan *Node
	for i, group := range agg.GroupBy[:keys] {
		g, col := group.GetCol(), expand.ProjectList[i].GetCol()
		if g == nil || g.RelPos != setID.RelPos || int(g.ColPos) != i || col == nil {
			return estimate
		}
		if i == 0 {
			id, found := builder.tag2NodeID[col.RelPos]
			if !found || id < 0 || int(id) >= len(builder.qry.Nodes) {
				return estimate
			}
			scan = builder.qry.Nodes[id]
			if scan.NodeType != pb.Node_TABLE_SCAN || len(scan.BindingTags) != 1 || scan.TableDef == nil ||
				scan.Stats == nil || IsDefaultStats(scan.Stats) || !finitePositive(scan.Stats.TableCnt) {
				return estimate
			}
		}
		if col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
			return estimate
		}
	}
	bound := float64(sets) // one per empty mask; the extra one on nonempty masks accounts for outer NULL
	for set := range sets {
		if slices.Contains(expand.GroupingFlag[set*keys:(set+1)*keys], true) {
			bound += scan.Stats.TableCnt
		}
	}
	return min(estimate, bound)
}
