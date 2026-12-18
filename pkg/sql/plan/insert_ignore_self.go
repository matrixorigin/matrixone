// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// Probe the locked snapshot for every key before admitting rows in order.
// Only accepted rows provide self-referencing parents and reserve unique keys.
type ignoreSelfPlan struct {
	table       *plan.TableDef
	hasSelfFK   bool
	marks       []int32
	keys        []*plan.Expr
	diagnostics []*plan.IgnoreUniqueKey
}

func (s *ignoreSelfPlan) probe(b *QueryBuilder, ctx *BindContext, join *plan.Node, storedKey, key *plan.Expr) (int32, error) {
	var id int32
	var hit *plan.Expr
	var err error
	if s.hasSelfFK {
		id, hit, err = b.insertMarkJoinWithNullablePredicates(join.Children[1], join.Children[0], join.OnList, nil, false, true, ctx)
	} else {
		// The stored key is the physical PK of its table, so this join
		// preserves candidate cardinality. The planner can build the
		// smaller incoming side and filter the stored scan on those keys.
		id = b.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_LEFT,
			Children: []int32{join.Children[1], join.Children[0]},
			OnList:   join.OnList,
		}, ctx)
		joinedKey := DeepCopyExpr(storedKey)
		joinedKey.Typ.NotNullable = false
		hit, err = BindFuncExprImplByPlanExpr(b.GetContext(), "isnotnull", []*plan.Expr{joinedKey})
	}
	if err != nil {
		return 0, err
	}
	s.keys = append(s.keys, hit, DeepCopyExpr(key))
	s.diagnostics = append(s.diagnostics, &plan.IgnoreUniqueKey{Name: join.DedupColName, Types: join.DedupColTypes})
	return id, nil
}

// The admission projector preserves the normal row positions. Its private
// suffix is ordinal, external FK marks, (satisfied, child, parent) per
// self FK, then (stored conflict, candidate) per active unique key.
func (s *ignoreSelfPlan) admit(b *QueryBuilder, ctx *BindContext, id, tag, ordinal int32, input []*plan.Expr, positions map[string]int32) (int32, int32, error) {
	project := make([]*plan.Expr, len(input))
	for i, e := range input {
		project[i] = GetColExpr(e.Typ, tag, int32(i))
	}
	pos := int32(len(project))
	ord := makePlan2Int64ConstExprWithType(1)
	if ordinal >= 0 {
		id = b.appendIgnoreOrder(ctx, id, tag, ordinal, 0)
		ord = DeepCopyExpr(project[ordinal])
	}
	project = append(project, ord)
	cols := make(map[uint64]int32, len(s.table.GetCols()))
	for _, col := range s.table.GetCols() {
		if i, ok := positions[s.table.Name+"."+col.Name]; ok {
			cols[col.ColId] = i
		}
	}
	serial := func(ids []uint64) (*plan.Expr, error) {
		parts := make([]*plan.Expr, len(ids))
		for i, key := range ids {
			p, ok := cols[key]
			if !ok || p < 0 || p >= pos {
				return nil, moerr.NewInternalError(b.GetContext(), "missing self-referencing column")
			}
			parts[i] = DeepCopyExpr(project[p])
		}
		return BindFuncExprImplByPlanExpr(b.GetContext(), "serial", parts)
	}
	var admissionTable *plan.TableDef
	if s.table != nil {
		// Each metadata entry describes a lookup in the private projection.
		// An external mark needs only a table ID. Older plans carried complete
		// FK definitions, with external parent failures already filtered out.
		admissionTable = &plan.TableDef{Fkeys: make([]*plan.ForeignKeyDef, 0, len(s.table.Fkeys))}
		for i, fk := range s.table.Fkeys {
			if fk.ForeignTbl != 0 {
				admissionTable.Fkeys = append(admissionTable.Fkeys, &plan.ForeignKeyDef{ForeignTbl: fk.ForeignTbl})
				project = append(project, DeepCopyExpr(project[s.marks[i]]))
			}
		}
		for i, fk := range s.table.Fkeys {
			if fk.ForeignTbl != 0 {
				continue
			}
			child, err := serial(fk.Cols)
			if err != nil {
				return 0, 0, err
			}
			parent, err := serial(fk.ForeignCols)
			if err != nil {
				return 0, 0, err
			}
			admissionTable.Fkeys = append(admissionTable.Fkeys, &plan.ForeignKeyDef{})
			project = append(project, DeepCopyExpr(project[s.marks[i]]), child, parent)
		}
	}
	newTag := b.genNewBindTag()
	id = b.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{id}, BindingTags: []int32{newTag},
		ProjectList: append(project, s.keys...), TableDef: admissionTable,
		UpdateCountCtx: &plan.UpdateCountCtx{Column: pos, IgnoreUniqueKeys: s.diagnostics},
	}, ctx)
	return id, newTag, nil
}
