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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// canReuseIdenticalUnionInputs proves that UNION's two independently bound
// inputs read the same stable columns. A single DISTINCT is equivalent only
// when its equality semantics match UNION's and evaluating a second branch
// cannot produce different values or effects.
func (builder *QueryBuilder) canReuseIdenticalUnionInputs(leftID, rightID int32) bool {
	var tableID uint64
	var positions []int32
	for _, id := range []int32{leftID, rightID} {
		project := builder.qry.Nodes[id]
		if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 ||
			project.Limit != nil || project.Offset != nil || project.RankOption != nil || project.NotCacheable || len(project.FilterList) != 0 {
			return false
		}
		scan := builder.qry.Nodes[project.Children[0]]
		if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 || scan.TableDef == nil ||
			scan.TableDef.TblId == 0 || scan.TableDef.TableType != catalog.SystemOrdinaryRel ||
			scan.TableDef.IsTemporary || scan.TableDef.IsDynamic || scan.TableDef.ViewSql != nil ||
			scan.Limit != nil || scan.Offset != nil || len(scan.FilterList) != 0 || len(scan.BlockFilterList) != 0 {
			return false
		}
		if tableID == 0 {
			tableID = scan.TableDef.TblId
		} else if tableID != scan.TableDef.TblId {
			return false
		}
		if positions != nil && len(positions) != len(project.ProjectList) {
			return false
		}
		for i, expr := range project.ProjectList {
			col := expr.GetCol()
			if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
				return false
			}
			def := scan.TableDef.Cols[col.ColPos]
			if def == nil {
				return false
			}
			typ := types.T(def.Typ.Id)
			if def.GeneratedCol != nil || isEnumOrSetPlanType(&def.Typ) ||
				(!typ.IsInteger() && typ != types.T_varchar && typ != types.T_char) {
				return false
			}
			if positions == nil {
				// Allocate once for the first input, including a zero-width
				// projection which is not eligible for this optimization.
				positions = make([]int32, len(project.ProjectList))
				if len(positions) == 0 {
					return false
				}
			}
			if id == leftID {
				positions[i] = col.ColPos
			} else if positions[i] != col.ColPos {
				return false
			}
		}
	}
	return positions != nil
}
