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

// A self-referencing child can depend on an earlier accepted input. Ordinary
// DEDUP cannot run before that check (an orphan must not reserve a key), or
// after it (a duplicate must not provide a parent). Probe the locked snapshot
// without dropping rows, then make both decisions on the ordered input.
type ignoreSelfPlan struct {
	marks []int32
	keys  []*plan.Expr
}

func (s *ignoreSelfPlan) probe(b *QueryBuilder, ctx *BindContext, join *plan.Node, key *plan.Expr) (int32, error) {
	id, hit, err := b.insertMarkJoin(join.Children[1], join.Children[0], join.OnList, nil, false, ctx)
	if err != nil {
		return 0, err
	}
	s.keys = append(s.keys, hit, DeepCopyExpr(key))
	return id, nil
}

// The admission projector preserves the normal row positions. Its private
// suffix is ordinal, (stored parent or NULL, child, parent) per self FK,
// then (stored conflict, candidate) per active unique key.
func (s *ignoreSelfPlan) admit(b *QueryBuilder, ctx *BindContext, id, tag, ordinal int32, input []*plan.Expr, table *plan.TableDef, positions map[string]int32) (int32, int32, error) {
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
	cols := make(map[uint64]int32, len(table.Cols))
	for _, col := range table.Cols {
		if i, ok := positions[table.Name+"."+col.Name]; ok {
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
	index := 0
	for _, fk := range table.Fkeys {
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
		project = append(project, DeepCopyExpr(project[s.marks[index]]), child, parent)
		index++
	}
	newTag := b.genNewBindTag()
	id = b.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{id}, BindingTags: []int32{newTag},
		ProjectList: append(project, s.keys...), TableDef: table, UpdateCountCtx: &plan.UpdateCountCtx{Column: pos},
	}, ctx)
	return id, newTag, nil
}
