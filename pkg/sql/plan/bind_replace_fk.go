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
func (b *QueryBuilder) checkReplaceReferences(ctx *BindContext, table *TableDef, step, pk int32, actions map[uint64]*deleteActionTarget) error {
	for _, fk := range table.Fkeys {
		parent := actions[fk.ForeignTbl]
		if parent == nil {
			continue
		}
		var touched []int32
		if d, ok := b.deleteStreams[fk.ForeignTbl]; ok {
			touched = append(touched, d.step)
		}
		rewrite := parent.rewritesKey(fk.ForeignCols)
		if rewrite {
			// Old and final keys consume the same update stream independently.
			b.qry.Nodes[b.qry.Steps[parent.step]].ExtraOptions = materialized.CTESinkOption
			touched = append(touched, parent.step)
		}
		if len(touched) == 0 {
			continue
		}

		// Both sides depend on the root. A streaming probe could otherwise
		// block its own build before the cascade finishes.
		b.qry.Nodes[b.qry.Steps[step]].ExtraOptions = materialized.CTESinkOption
		tag := b.genNewBindTag()
		rows := b.appendDeleteRowScan(ctx, step, tag)
		refs, err := b.deleteKeyColumns(table, tag, fk.Cols)
		if err != nil {
			return err
		}
		// The insert PK can be NULL even for a NOT NULL table column.
		// MATCH SIMPLE also exempts any partially NULL reference.
		insertPK := GetColExpr(table.Cols[pk].Typ, tag, pk)
		insertPK.Typ.NotNullable = false
		filters := make([]*Expr, 0, len(refs)+1)
		for _, col := range append(DeepCopyExprList(refs), insertPK) {
			present, err := BindFuncExprImplByPlanExpr(b.GetContext(), "isnotnull", []*Expr{col})
			if err != nil {
				return err
			}
			filters = append(filters, present)
		}
		rows = b.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{rows}, FilterList: filters}, ctx)
		rows, err = b.missingReplaceParents(ctx, rows, refs, parent, fk.ForeignCols, touched, rewrite)
		if err != nil {
			return err
		}
		fail, err := b.assertParentExists(makePlan2BoolConstExprWithType(false))
		if err != nil {
			return err
		}
		b.appendFKViolation(ctx, rows, fail)
	}
	return nil
}

func (b *QueryBuilder) missingReplaceParents(
	ctx *BindContext, rows int32, refs []*Expr,
	parent *deleteActionTarget, ids []uint64, touched []int32, rewrite bool,
) (int32, error) {
	unique, err := updateParentReferenceIsUnique(b.GetContext(), parent.table, ids)
	if err != nil {
		return 0, err
	}
	join := func(kind plan.Node_JoinType, source int32, keys []*Expr) error {
		conds, err := b.matchDeleteKeys(keys, DeepCopyExprList(refs))
		if err != nil {
			return err
		}
		rows = b.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: kind, Children: []int32{rows, source}, OnList: conds}, ctx)
		return nil
	}

	if unique {
		// A unique reference passed admission, so only the loss of its
		// original parent can invalidate it. No table rescan is needed.
		old := make([]int32, 0, len(touched))
		for _, step := range touched {
			tag := b.genNewBindTag()
			scan := b.appendDeleteRowScan(ctx, step, tag)
			keys, err := b.deleteKeyColumns(parent.table, tag, ids)
			if err != nil {
				return 0, err
			}
			old = append(old, b.cascadeProject(ctx, scan, keys))
		}
		source, tag := b.cascadeUnion(ctx, old, plan.Node_UNION_ALL)
		if err := join(plan.Node_SEMI, source, getProjectionByLastNodeWithTag(b, source, tag)); err != nil {
			return 0, err
		}
	} else {
		// Any untouched row can still witness a non-unique prefix. Remove
		// touched rows by physical identity, not by their shared key.
		other, err := b.cascadeEndpoint(ctx, parent, ids)
		if err != nil {
			return 0, err
		}
		for _, step := range touched {
			other.node, err = b.excludeDeletedRows(ctx, other.node, other.row, step, int32(parent.rowID))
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
		tag := b.genNewBindTag()
		scan := b.appendDeleteRowScan(ctx, parent.step, tag)
		keys, err := b.deleteKeyColumns(parent.table, tag, ids)
		if err != nil {
			return 0, err
		}
		for i, id := range ids {
			if _, changed := parent.positions[id]; changed || parent.positions == nil {
				keys[i], err = b.updatedKeyColumn(parent, scan, tag, id)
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
