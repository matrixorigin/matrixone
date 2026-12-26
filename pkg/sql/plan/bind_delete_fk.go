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
	"maps"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// DELETE and REPLACE both own their root writes in MULTI_UPDATE. Discover
// permanent victims before planning any writes to surviving child rows.
func (builder *QueryBuilder) bindDeleteActions(bindCtx *BindContext, objRef *ObjectRef, tableDef *TableDef, actionStep int32, unrestricted bool) error {
	delCtx := getDmlPlanCtx()
	defer putDmlPlanCtx(delCtx)
	delCtx.objRef = objRef
	delCtx.tableDef = tableDef
	delCtx.sourceStep = actionStep
	delCtx.rowIdPos = getRowIdPos(tableDef)
	if delCtx.rowIdPos < 0 {
		return moerr.NewInternalErrorf(builder.GetContext(), "missing row ID for %s", tableDef.Name)
	}
	delCtx.allDelTableIDs = map[uint64]struct{}{tableDef.TblId: {}}
	delCtx.isDeleteWithoutFilters = unrestricted
	delCtx.deleteActions = make(map[uint64]*deleteActionTarget)
	if err := buildDeletePlans(builder.compCtx, builder, bindCtx, delCtx); err != nil {
		return err
	}
	return builder.appendDeleteActions(bindCtx, delCtx)
}

// A child can be reached through different parents of the same cascade.
// Bind the update once, after the delete streams for all paths are complete.
type deleteActionTarget struct {
	ref       *ObjectRef
	table     *TableDef
	rowID     int
	matches   []deleteActionMatch
	checks    []deleteActionMatch
	positions map[uint64]int32 // referenced column ID to its new value in the update stream
	step      int32
}

type deleteActionMatch struct {
	parent  *TableDef
	fk      *plan.ForeignKeyDef
	root    bool
	columns []uint64 // child columns to clear, empty for RESTRICT
	// Secondary actions match the old key only where the referenced
	// component actually became NULL in the parent's new row.
	update  *deleteActionTarget
	trigger uint64
}

// A delete can only change a surviving referencing column to NULL. Propagate
// each such column once. SET NULL affects the whole child key, whereas an
// UPDATE CASCADE changes just the corresponding component.
func (builder *QueryBuilder) collectNullAction(
	bindCtx *BindContext, targets map[uint64]*deleteActionTarget,
	ref *ObjectRef, child *TableDef, m deleteActionMatch,
) error {
	t := targets[child.TblId]
	if t == nil {
		t = &deleteActionTarget{ref: ref, table: child, rowID: getRowIdPos(child)}
		if t.rowID < 0 {
			return moerr.NewInternalErrorf(builder.GetContext(), "missing row ID for %s", child.Name)
		}
		targets[child.TblId] = t
	}
	if len(m.columns) == 0 {
		t.checks = append(t.checks, m)
		return nil
	}
	t.matches = append(t.matches, m)
	if len(child.RefChildTbls) == 0 {
		return nil
	}
	if t.positions == nil {
		t.positions = make(map[uint64]int32)
	}
	var added []uint64
	for _, id := range m.columns {
		if _, seen := t.positions[id]; !seen {
			t.positions[id] = -1
			added = append(added, id)
		}
	}
	if len(added) == 0 {
		return nil
	}
	keys, err := builder.affectedUpdateParentKeys(bindCtx, child, func(id uint64) bool {
		return slices.Contains(added, id)
	}, false)
	if err != nil {
		return err
	}
	for _, key := range keys {
		fk := key.fk
		if len(fk.Cols) != len(fk.ForeignCols) {
			return moerr.NewInternalError(builder.GetContext(), "inconsistent foreign key columns")
		}
		for i, id := range fk.ForeignCols {
			if !slices.Contains(added, id) {
				continue
			}
			next := deleteActionMatch{parent: child, fk: fk, update: t, trigger: id}
			switch fk.OnUpdate {
			case plan.ForeignKeyDef_SET_NULL:
				next.columns = fk.Cols
			case plan.ForeignKeyDef_CASCADE:
				next.columns = fk.Cols[i : i+1]
			}
			if err := builder.collectNullAction(bindCtx, targets, key.childObjRef, key.childTableDef, next); err != nil {
				return err
			}
		}
	}
	return nil
}

func (builder *QueryBuilder) appendDeleteActions(bindCtx *BindContext, root *dmlPlanCtx) error {
	// Build the sources in dependency order, independently of table IDs.
	// The input step precedes every generated action.
	var emit func(*deleteActionTarget) error
	emit = func(t *deleteActionTarget) error {
		if t.step > 0 || len(t.matches) == 0 {
			return nil
		}
		if t.step < 0 {
			return moerr.NewNotSupported(builder.GetContext(), "cyclic ON UPDATE actions triggered by a delete")
		}
		t.step = -1
		for _, m := range t.matches {
			if m.update != nil {
				if err := emit(m.update); err != nil {
					return err
				}
			}
		}
		return builder.appendDeleteChildAction(bindCtx, root, t, t.matches, false)
	}
	ids := slices.Sorted(maps.Keys(root.deleteActions))
	for _, id := range ids {
		if err := emit(root.deleteActions[id]); err != nil {
			return err
		}
	}
	for _, id := range ids {
		t := root.deleteActions[id]
		if len(t.checks) != 0 {
			if err := builder.appendDeleteChildAction(bindCtx, root, t, t.checks, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func foreignKeyRowProject(table *TableDef, tag int32) []*Expr {
	project := make([]*Expr, len(table.Cols))
	for i, col := range table.Cols {
		project[i] = GetColExpr(col.Typ, tag, int32(i))
		project[i].GetCol().Name = col.Name
	}
	return project
}

// Self-cascades and surviving child updates must both exclude physical
// rows that another writer already deletes.
func (builder *QueryBuilder) excludeDeletedRows(bindCtx *BindContext, input int32, row *Expr, step, pos int32) (int32, error) {
	if step < 0 || int(step) >= len(builder.qry.Steps) || pos < 0 ||
		int(pos) >= len(builder.qry.Nodes[builder.qry.Steps[step]].ProjectList) {
		return 0, moerr.NewInternalError(builder.GetContext(), "missing row ID in delete source")
	}
	tag := builder.genNewBindTag()
	deleted := builder.appendTaggedSinkScan(bindCtx, step, tag)
	equal, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		DeepCopyExpr(row), GetColExpr(row.Typ, tag, pos),
	})
	if err != nil {
		return 0, err
	}
	return builder.appendNode(&Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI,
		Children: []int32{input, deleted}, OnList: []*Expr{equal},
	}, bindCtx), nil
}

func (builder *QueryBuilder) appendDeleteChildAction(
	bindCtx *BindContext, root *dmlPlanCtx, target *deleteActionTarget, actions []deleteActionMatch, restrict bool,
) error {
	ctx := builder.GetContext()
	builder.qry.HasForeignKeyAction = true
	child := target.table
	childTag := builder.genNewBindTag()
	node := builder.appendNode(&Node{
		NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{}, ObjRef: target.ref,
		TableDef: CloneTableDefForPlan(child, true), BindingTags: []int32{childTag},
	}, bindCtx)
	project := foreignKeyRowProject(child, childTag)
	// A semi join suffices for one constraint. For multiple constraints
	// keep one boolean per match, never a Cartesian product of parent rows.
	var matches []*Expr
	columns := make(map[uint64][]*Expr)
	for _, m := range actions {
		step := root.sourceStep
		if m.update != nil {
			step = m.update.step
		} else if !m.root {
			source, ok := builder.deleteStreams[m.parent.TblId]
			if !ok {
				return moerr.NewInternalErrorf(ctx, "missing cascade for %s", m.parent.Name)
			}
			step = source.step
		}
		if step < 0 {
			return moerr.NewInternalErrorf(ctx, "missing delete source for %s", m.parent.Name)
		}
		parentTag := builder.genNewBindTag()
		parent := builder.appendTaggedSinkScan(bindCtx, step, parentTag)
		if len(m.fk.Cols) == 0 || len(m.fk.Cols) != len(m.fk.ForeignCols) {
			return moerr.NewInternalErrorf(ctx, "inconsistent foreign key columns for %s", child.Name)
		}
		conds := make([]*Expr, len(m.fk.Cols))
		for i, id := range m.fk.Cols {
			left := slices.IndexFunc(child.Cols, func(col *ColDef) bool { return col.ColId == id })
			right := slices.IndexFunc(m.parent.Cols, func(col *ColDef) bool { return col.ColId == m.fk.ForeignCols[i] })
			if left < 0 || right < 0 {
				return moerr.NewInternalErrorf(ctx, "missing foreign key column for %s", child.Name)
			}
			eq, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{
				DeepCopyExpr(project[left]),
				GetColExpr(m.parent.Cols[right].Typ, parentTag, int32(right)),
			})
			if err != nil {
				return err
			}
			conds[i] = eq
		}
		if m.update != nil {
			// Equality with the old key above already excludes NULLs.
			pos, ok := m.update.positions[m.trigger]
			if !ok || pos < 0 || int(pos) >= len(builder.qry.Nodes[parent].ProjectList) {
				return moerr.NewInternalErrorf(ctx, "missing updated foreign key column for %s", m.parent.Name)
			}
			col := GetColExpr(builder.qry.Nodes[parent].ProjectList[pos].Typ, parentTag, pos)
			becameNull, err := BindFuncExprImplByPlanExpr(ctx, "isnull", []*Expr{col})
			if err != nil {
				return err
			}
			parent = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{parent}, FilterList: []*Expr{becameNull}}, bindCtx)
		}
		var marker *Expr
		if len(actions) == 1 {
			node = builder.appendNode(&Node{
				NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
				Children: []int32{node, parent}, OnList: conds,
			}, bindCtx)
		} else {
			var err error
			node, marker, err = builder.insertMarkJoinWithNullablePredicates(node, parent, conds, nil, false, true, bindCtx)
			if err != nil {
				return err
			}
			matches = append(matches, marker)
		}
		for _, id := range m.columns {
			columns[id] = append(columns[id], marker)
		}
	}
	if len(matches) > 0 {
		anyMatch, err := combinePlanDisjunction(ctx, matches)
		if err != nil {
			return err
		}
		node = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{node}, FilterList: []*Expr{anyMatch}}, bindCtx)
	}
	// A row removed by any path cannot be written back by SET NULL.
	var excluded []int32
	if child.TblId == root.tableDef.TblId {
		excluded = append(excluded, root.sourceStep)
	}
	if source, ok := builder.deleteStreams[child.TblId]; ok {
		excluded = append(excluded, source.step)
	}
	for _, step := range excluded {
		var err error
		node, err = builder.excludeDeletedRows(bindCtx, node, project[target.rowID], step, int32(target.rowID))
		if err != nil {
			return err
		}
	}
	if restrict {
		return builder.appendReferenceError(bindCtx, node)
	}

	updates := make(map[string]int, len(columns))
	for i, col := range child.Cols {
		markers, ok := columns[col.ColId]
		if !ok {
			continue
		}
		value := &Expr{Typ: col.Typ, Expr: &plan.Expr_Lit{Lit: &Const{Isnull: true}}}
		if len(matches) > 0 {
			matched, err := combinePlanDisjunction(ctx, DeepCopyExprList(markers))
			if err != nil {
				return err
			}
			value, err = BindFuncExprImplByPlanExpr(ctx, "if", []*Expr{matched, value, DeepCopyExpr(project[i])})
			if err != nil {
				return err
			}
		}
		if target.positions != nil {
			target.positions[col.ColId] = int32(len(project))
		}
		updates[col.Name] = len(project)
		project = append(project, value)
	}
	tag := builder.genNewBindTag()
	node = builder.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: project, BindingTags: []int32{tag}}, bindCtx)
	sink := appendSinkNodeWithTag(builder, bindCtx, node, tag)
	builder.keepSinkColumns(sink)
	up := getDmlPlanCtx()
	defer putDmlPlanCtx(up)
	up.objRef = target.ref
	up.tableDef = child
	// SET NULL changes nullable columns, never a primary key.
	up.updatePkCol = false
	up.updateColLength = len(updates)
	up.updateColPosMap = updates
	up.rowIdPos = target.rowID
	up.sourceStep = builder.appendStep(sink)
	up.isFkRecursionCall = true
	up.fkActionRoot = root.tableDef.TblId
	up.deleteActions = root.deleteActions
	up.preserveUpdateSourceProjection = true
	if err := buildUpdatePlans(builder.compCtx, builder, bindCtx, up, false, false); err != nil {
		return err
	}
	target.step = up.sourceStep
	if target.positions != nil {
		builder.preserveSinkProjection[builder.qry.Steps[target.step]] = struct{}{}
	}
	return nil
}

// Each input row is a surviving reference to a key that is going away.
func (builder *QueryBuilder) appendReferenceError(bindCtx *BindContext, node int32) error {
	fail, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
		makePlan2BoolConstExprWithType(false),
		makePlan2StringConstExprWithType("Cannot delete or update a parent row: a foreign key constraint fails"),
		makePlan2StringConstExprWithType(foreignKeyRowIsReferencedAssert),
	})
	if err != nil {
		return err
	}
	node = builder.appendNode(&Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{node},
		ProjectList: []*Expr{fail},
		BindingTags: []int32{builder.genNewBindTag()},
	}, bindCtx)
	builder.appendStep(node)
	return nil
}
