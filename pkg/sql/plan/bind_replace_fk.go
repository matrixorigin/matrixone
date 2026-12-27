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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
)

// When a cascade reaches a parent of the replacement, an input reference
// that passed admission can lose its last witness. Follow the same locked
// insert slots as MULTI_UPDATE, including its NULL-PK delete-only marker.
func (builder *QueryBuilder) checkReplaceReferences(ctx *BindContext, table *TableDef, step, pk int32, actions map[uint64]*deleteActionTarget) error {
	for _, fk := range table.Fkeys {
		parent := actions[fk.ForeignTbl]
		if parent == nil {
			continue
		}
		var touched []int32
		if d, ok := builder.deleteStreams[fk.ForeignTbl]; ok {
			touched = append(touched, d.step)
		}
		rewrite := parent.rewritesKey(fk.ForeignCols)
		if rewrite {
			// Old and final keys consume the same update stream independently.
			builder.qry.Nodes[builder.qry.Steps[parent.step]].ExtraOptions = materialized.CTESinkOption
			touched = append(touched, parent.step)
		}
		if len(touched) == 0 {
			continue
		}

		// Both sides depend on the root. A streaming probe could otherwise
		// block its own build before the cascade finishes.
		builder.qry.Nodes[builder.qry.Steps[step]].ExtraOptions = materialized.CTESinkOption
		tag := builder.genNewBindTag()
		rows := builder.appendDeleteRowScan(ctx, step, tag)
		refs, err := builder.deleteKeyColumns(table, tag, fk.Cols)
		if err != nil {
			return err
		}
		// The insert PK can be NULL even for a NOT NULL table column.
		// MATCH SIMPLE also exempts any partially NULL reference.
		insertPK := GetColExpr(table.Cols[pk].Typ, tag, pk)
		insertPK.Typ.NotNullable = false
		filters := make([]*Expr, 0, len(refs)+1)
		for _, col := range append(DeepCopyExprList(refs), insertPK) {
			present, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{col})
			if err != nil {
				return err
			}
			filters = append(filters, present)
		}
		rows = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{rows}, FilterList: filters}, ctx)
		rows, err = builder.missingReplaceParents(ctx, rows, refs, parent, fk.ForeignCols, touched, rewrite)
		if err != nil {
			return err
		}
		fail, err := builder.assertParentExists(makePlan2BoolConstExprWithType(false))
		if err != nil {
			return err
		}
		builder.appendFKViolation(ctx, rows, fail)
	}
	return nil
}

func (builder *QueryBuilder) missingReplaceParents(
	ctx *BindContext, rows int32, refs []*Expr,
	parent *deleteActionTarget, ids []uint64, touched []int32, rewrite bool,
) (int32, error) {
	unique, err := updateParentReferenceIsUnique(builder.GetContext(), parent.table, ids)
	if err != nil {
		return 0, err
	}
	join := func(kind plan.Node_JoinType, source int32, keys []*Expr) error {
		conds, err := builder.matchDeleteKeys(keys, DeepCopyExprList(refs))
		if err != nil {
			return err
		}
		rows = builder.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: kind, Children: []int32{rows, source}, OnList: conds}, ctx)
		return nil
	}

	if unique {
		// A unique reference passed admission, so only the loss of its
		// original parent can invalidate it. No table rescan is needed.
		old := make([]int32, 0, len(touched))
		for _, step := range touched {
			tag := builder.genNewBindTag()
			scan := builder.appendDeleteRowScan(ctx, step, tag)
			keys, err := builder.deleteKeyColumns(parent.table, tag, ids)
			if err != nil {
				return 0, err
			}
			old = append(old, builder.cascadeProject(ctx, scan, keys))
		}
		source, tag := builder.cascadeUnion(ctx, old, plan.Node_UNION_ALL)
		if err := join(plan.Node_SEMI, source, getProjectionByLastNodeWithTag(builder, source, tag)); err != nil {
			return 0, err
		}
	} else {
		// Any untouched row can still witness a non-unique prefix. Remove
		// touched rows by physical identity, not by their shared key.
		other, err := builder.cascadeEndpoint(ctx, parent, ids)
		if err != nil {
			return 0, err
		}
		for _, step := range touched {
			other.node, err = builder.excludeDeletedRows(ctx, other.node, other.row, step, int32(parent.rowID))
			if err != nil {
				return 0, err
			}
		}
		if err := join(plan.Node_ANTI, other.node, other.key); err != nil {
			return 0, err
		}
	}
	// A rewritten row may still provide the key (or take it over).
	if rewrite {
		tag := builder.genNewBindTag()
		scan := builder.appendDeleteRowScan(ctx, parent.step, tag)
		keys, err := builder.deleteKeyColumns(parent.table, tag, ids)
		if err != nil {
			return 0, err
		}
		for i, id := range ids {
			if _, changed := parent.positions[id]; changed || parent.positions == nil {
				keys[i], err = builder.updatedKeyColumn(parent, scan, tag, id)
				if err != nil {
					return 0, err
				}
			}
		}
		if err := join(plan.Node_ANTI, scan, keys); err != nil {
			return 0, err
		}
	}
	return rows, nil
}
