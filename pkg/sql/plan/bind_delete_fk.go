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
func (builder *QueryBuilder) bindDeleteActions(bindCtx *BindContext, objRef *ObjectRef, tableDef *TableDef, actionStep int32, unrestricted bool) (map[uint64]*deleteActionTarget, error) {
	delCtx := getDmlPlanCtx()
	defer putDmlPlanCtx(delCtx)
	delCtx.objRef = objRef
	delCtx.tableDef = tableDef
	delCtx.sourceStep = actionStep
	delCtx.rowIdPos = getRowIdPos(tableDef)
	if delCtx.rowIdPos < 0 {
		return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing row ID for %s", tableDef.Name)
	}
	delCtx.isDeleteWithoutFilters = unrestricted
	delCtx.deleteActions = make(map[uint64]*deleteActionTarget)
	if err := builder.bindCascadeSources(bindCtx, delCtx); err != nil {
		return nil, err
	}
	if err := builder.appendDeleteActions(bindCtx, delCtx); err != nil {
		return nil, err
	}
	return delCtx.deleteActions, nil
}

// A child can be reached through different parents of the same cascade.
// Check references and bind one rewrite after all delete streams are complete.
type deleteActionTarget struct {
	ref       *ObjectRef
	table     *TableDef
	rowID     int
	cascades  []deleteActionMatch
	component *deleteActionTarget
	label     int32 // local to a cyclic component
	matches   []deleteActionMatch
	checks    []deleteActionMatch
	positions map[uint64]deleteKeyUpdate
	step      int32
}

func (t *deleteActionTarget) rewritesKey(ids []uint64) bool {
	if t == nil || len(t.matches) == 0 {
		return false
	}
	if t.positions == nil {
		return true // No column-level proof that the key is stable.
	}
	return slices.ContainsFunc(ids, func(id uint64) bool {
		_, changed := t.positions[id]
		return changed
	})
}

// SET NULL chains require only existence tests. A generated key can
// produce a non-NULL value, which CASCADE must carry downstream.
type deleteKeyUpdate struct {
	pos        int32
	carryValue bool
}

// A tracked column is bound to its final slot only after the update is planned.
func (builder *QueryBuilder) updatedKeyColumn(t *deleteActionTarget, scan, tag int32, id uint64) (*Expr, error) {
	update, ok := t.positions[id]
	cols := builder.qry.Nodes[scan].ProjectList
	if !ok || update.pos < 0 || int(update.pos) >= len(cols) {
		return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing updated foreign key column for %s", t.table.Name)
	}
	return GetColExpr(cols[update.pos].Typ, tag, update.pos), nil
}

type deleteActionMatch struct {
	parent        *TableDef
	fk            *plan.ForeignKeyDef
	root          bool
	columns       []uint64 // empty for a check
	checkCoverage bool
	// ON UPDATE assigns this component only when its value changed.
	update  *deleteActionTarget
	trigger int // position in fk.ForeignCols
}

func (builder *QueryBuilder) deleteTarget(targets map[uint64]*deleteActionTarget, ref *ObjectRef, child *TableDef) (*deleteActionTarget, error) {
	if t := targets[child.TblId]; t != nil {
		return t, nil
	}
	t := &deleteActionTarget{ref: ref, table: child, rowID: getRowIdPos(child)}
	if t.rowID < 0 {
		return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing row ID for %s", child.Name)
	}
	targets[child.TblId] = t
	return t, nil
}

// An initial SET NULL may also change a generated key. Propagate each
// affected column once. SET NULL assigns the entire referencing key,
// while UPDATE CASCADE copies the corresponding new key component.
func (builder *QueryBuilder) collectDeleteAction(
	bindCtx *BindContext, targets map[uint64]*deleteActionTarget,
	ref *ObjectRef, child *TableDef, m deleteActionMatch,
) error {
	t, err := builder.deleteTarget(targets, ref, child)
	if err != nil {
		return err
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
		t.positions = make(map[uint64]deleteKeyUpdate)
	}
	var added []uint64
	for _, id := range m.columns {
		if _, seen := t.positions[id]; !seen {
			t.positions[id] = deleteKeyUpdate{pos: -1}
			added = append(added, id)
		}
	}
	if len(added) == 0 {
		return nil
	}
	if slices.ContainsFunc(child.Cols, func(c *ColDef) bool { return c.GeneratedCol != nil }) {
		var names []string
		for _, col := range child.Cols {
			if slices.Contains(added, col.ColId) {
				names = append(names, col.Name)
			}
		}
		derived, err := affectedGeneratedColumns(child, names)
		if err != nil {
			return err
		}
		for _, i := range derived {
			id := child.Cols[i].ColId
			if _, seen := t.positions[id]; !seen {
				t.positions[id] = deleteKeyUpdate{pos: -1}
				added = append(added, id)
			}
		}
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
			next := deleteActionMatch{parent: child, fk: fk, update: t, trigger: i}
			switch fk.OnUpdate {
			case plan.ForeignKeyDef_SET_NULL:
				next.columns = fk.Cols
			case plan.ForeignKeyDef_CASCADE:
				next.columns = fk.Cols[i : i+1]
			}
			if err := builder.collectDeleteAction(bindCtx, targets, key.childObjRef, key.childTableDef, next); err != nil {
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
		return builder.appendDeleteChildUpdate(bindCtx, root, t)
	}
	ids := slices.Sorted(maps.Keys(root.deleteActions))
	for _, id := range ids {
		if err := emit(root.deleteActions[id]); err != nil {
			return err
		}
	}
	for _, id := range ids {
		t := root.deleteActions[id]
		for _, check := range t.checks {
			if err := builder.appendDeleteCheck(bindCtx, root, t, check); err != nil {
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
	deleted := builder.appendDeleteRowScan(bindCtx, step, tag)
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

type deleteAssignment struct {
	fk    *plan.ForeignKeyDef
	match *Expr
	value *Expr // nil for SET NULL
}

// Use a semi join for one existence check, a mark per alternative,
// and a single join only when the new parent value is needed.
func (builder *QueryBuilder) appendDeleteMatch(
	bindCtx *BindContext, node int32, child *TableDef, childTag, step int32, m deleteActionMatch, single bool,
) (int32, deleteAssignment, error) {
	ctx := builder.GetContext()
	if m.update != nil {
		step = m.update.step
	} else if !m.root {
		source, ok := builder.deleteStreams[m.parent.TblId]
		if !ok {
			return 0, deleteAssignment{}, moerr.NewInternalErrorf(ctx, "missing cascade for %s", m.parent.Name)
		}
		step = source.step
	}
	if step < 0 {
		return 0, deleteAssignment{}, moerr.NewInternalErrorf(ctx, "missing delete source for %s", m.parent.Name)
	}
	parentTag := builder.genNewBindTag()
	parent := builder.appendDeleteRowScan(bindCtx, step, parentTag)
	conds, keys, err := builder.deleteKeyConditions(m.parent, child, m.fk, parentTag, childTag)
	if err != nil {
		return 0, deleteAssignment{}, err
	}
	// Different parent rows can share a referenced prefix. Each component
	// must see the same set of changed tuples, not just the rows that
	// changed that component. Otherwise (9,2) and (1,10) can yield (9,10).
	distinct := false
	if m.update != nil && m.fk.OnUpdate == plan.ForeignKeyDef_CASCADE &&
		(len(m.fk.Cols) > 1 || m.update.positions[m.fk.ForeignCols[m.trigger]].carryValue) {
		unique, err := updateParentReferenceIsUnique(ctx, m.parent, m.fk.ForeignCols)
		if err != nil {
			return 0, deleteAssignment{}, err
		}
		distinct = !unique
	}
	var marker, value *Expr
	changes := make([]*Expr, 0, len(keys))
	for i, key := range keys {
		if m.update == nil || (!distinct && i != m.trigger) {
			continue
		}
		id := m.fk.ForeignCols[i]
		if _, ok := m.update.positions[id]; !ok && i != m.trigger {
			continue // this component cannot change
		}
		col, err := builder.updatedKeyColumn(m.update, parent, parentTag, id)
		if err != nil {
			return 0, deleteAssignment{}, err
		}
		unchanged, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{DeepCopyExpr(key), col})
		if err != nil {
			return 0, deleteAssignment{}, err
		}
		changed, err := BindFuncExprImplByPlanExpr(ctx, "not", []*Expr{unchanged})
		if err != nil {
			return 0, deleteAssignment{}, err
		}
		changes = append(changes, changed)
		if i == m.trigger && m.fk.OnUpdate == plan.ForeignKeyDef_CASCADE && (m.update.positions[id].carryValue || distinct) {
			value = DeepCopyExpr(col)
			marker = DeepCopyExpr(changed)
		}
	}
	if len(changes) > 0 {
		changed, err := combinePlanDisjunction(ctx, changes)
		if err != nil {
			return 0, deleteAssignment{}, err
		}
		parent = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{parent}, FilterList: []*Expr{changed}}, bindCtx)
	}
	if value != nil {
		// NULL extension leaves both old and new values NULL. A matched
		// row contributes only the components that actually changed.
		join := &Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE,
			Children: []int32{node, parent}, OnList: conds,
		}
		if distinct {
			join.SingleJoinDistinctKey = DeepCopyExpr(value)
		}
		node = builder.appendNode(join, bindCtx)
	} else if single {
		node = builder.appendNode(&Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
			Children: []int32{node, parent}, OnList: conds,
		}, bindCtx)
	} else {
		var err error
		node, marker, err = builder.insertMarkJoinWithNullablePredicates(node, parent, conds, nil, false, true, bindCtx)
		if err != nil {
			return 0, deleteAssignment{}, err
		}
	}

	return node, deleteAssignment{fk: m.fk, match: marker, value: value}, nil
}

func (builder *QueryBuilder) deleteKeyColumns(table *TableDef, tag int32, ids []uint64) ([]*Expr, error) {
	cols := make([]*Expr, len(ids))
	for i, id := range ids {
		pos := slices.IndexFunc(table.Cols, func(col *ColDef) bool { return col.ColId == id })
		if pos < 0 {
			return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing foreign key column for %s", table.Name)
		}
		cols[i] = GetColExpr(table.Cols[pos].Typ, tag, int32(pos))
	}
	return cols, nil
}

func (builder *QueryBuilder) matchDeleteKeys(parent, child []*Expr) ([]*Expr, error) {
	if len(parent) == 0 || len(parent) != len(child) {
		return nil, moerr.NewInternalError(builder.GetContext(), "inconsistent foreign key columns")
	}
	conds := make([]*Expr, len(child))
	for i := range child {
		eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{child[i], parent[i]})
		if err != nil {
			return nil, err
		}
		conds[i] = eq
	}
	return conds, nil
}

func (builder *QueryBuilder) deleteKeyConditions(parent, child *TableDef, fk *plan.ForeignKeyDef, parentTag, childTag int32) ([]*Expr, []*Expr, error) {
	keys, err := builder.deleteKeyColumns(parent, parentTag, fk.ForeignCols)
	if err != nil {
		return nil, nil, err
	}
	refs, err := builder.deleteKeyColumns(child, childTag, fk.Cols)
	if err != nil {
		return nil, nil, err
	}
	conds, err := builder.matchDeleteKeys(keys, refs)
	return conds, keys, err
}

func (builder *QueryBuilder) scanDeleteChild(bindCtx *BindContext, target *deleteActionTarget) (node, tag int32) {
	tag = builder.genNewBindTag()
	node = builder.appendNode(&Node{
		NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{}, ObjRef: target.ref,
		TableDef: CloneTableDefForPlan(target.table, true), BindingTags: []int32{tag},
	}, bindCtx)
	return node, tag
}

// Neither a reference check nor a rewrite applies to a child deleted by
// another path. Compare physical rows, since a surviving sibling can share
// the very same foreign key.
func (builder *QueryBuilder) excludeDeleteVictims(
	bindCtx *BindContext, root *dmlPlanCtx, target *deleteActionTarget, node, tag int32,
) (int32, error) {
	id, pos := target.table.TblId, int32(target.rowID)
	row := GetColExpr(target.table.Cols[pos].Typ, tag, pos)
	if id == root.tableDef.TblId {
		var err error
		node, err = builder.excludeDeletedRows(bindCtx, node, row, root.sourceStep, pos)
		if err != nil {
			return 0, err
		}
	}
	if source, ok := builder.deleteStreams[id]; ok {
		return builder.excludeDeletedRows(bindCtx, node, row, source.step, pos)
	}
	return node, nil
}

func (builder *QueryBuilder) appendDeleteChildUpdate(bindCtx *BindContext, root *dmlPlanCtx, target *deleteActionTarget) error {
	ctx := builder.GetContext()
	builder.qry.HasForeignKeyAction = true
	child, actions := target.table, target.matches
	node, childTag := builder.scanDeleteChild(bindCtx, target)
	// A deleted row cannot require a unique update mapping.
	node, err := builder.excludeDeleteVictims(bindCtx, root, target, node, childTag)
	if err != nil {
		return err
	}
	var matches []*Expr
	columns := make(map[uint64][]deleteAssignment)
	for _, m := range actions {
		var write deleteAssignment
		node, write, err = builder.appendDeleteMatch(bindCtx, node, child, childTag, root.sourceStep, m, len(actions) == 1)
		if err != nil {
			return err
		}
		if write.match != nil {
			matches = append(matches, write.match)
		}
		for _, id := range m.columns {
			columns[id] = append(columns[id], write)
		}
	}
	if len(matches) > 0 {
		anyMatch, err := combinePlanDisjunction(ctx, matches)
		if err != nil {
			return err
		}
		node = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{node}, FilterList: []*Expr{anyMatch}}, bindCtx)
	}
	project := foreignKeyRowProject(child, childTag)
	updates := make(map[string]int, len(columns))
	checkReferences := false
	for i, col := range child.Cols {
		writes, ok := columns[col.ColId]
		if !ok {
			continue
		}
		value := DeepCopyExpr(project[i])
		for _, write := range writes {
			assigned := write.value
			if assigned == nil {
				assigned = makeTypedNull(col.Typ)
			} else {
				checkReferences = checkReferences || len(child.Fkeys) > 1 || !isSameColumnType(assigned.Typ, col.Typ)
				var err error
				assigned, err = makePlan2AssignmentCastExpr(ctx, assigned, col.Typ)
				if err != nil {
					return err
				}
			}
			if len(actions) == 1 {
				value = assigned
				break
			}
			var err error
			value, err = BindFuncExprImplByPlanExpr(ctx, "if", []*Expr{DeepCopyExpr(write.match), assigned, value})
			if err != nil {
				return err
			}
		}
		updates[col.Name] = len(project)
		project = append(project, value)
	}
	up := getDmlPlanCtx()
	defer putDmlPlanCtx(up)
	up.tableDef = child
	up.updateColPosMap = updates
	if checkReferences {
		var err error
		node, err = builder.checkCascadeAssignments(bindCtx, up, node, columns, project)
		if err != nil {
			return err
		}
	}
	tag := builder.genNewBindTag()
	node = builder.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: project, BindingTags: []int32{tag}}, bindCtx)
	sink := appendSinkNodeWithTag(builder, bindCtx, node, tag)
	builder.keepSinkColumns(sink)
	up.objRef = target.ref
	up.updatePkCol = primaryKeyUpdated(child, updates)
	up.updateColLength = len(updates)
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
		for i, col := range child.Cols {
			if _, tracked := target.positions[col.ColId]; !tracked {
				continue
			}
			// Guarded generated keys must stay unchanged. Their existing
			// slot is the final value after the row assertion succeeds.
			pos, changed := up.updateColPosMap[col.Name]
			if !changed {
				pos = i
			}
			target.positions[col.ColId] = deleteKeyUpdate{
				pos: int32(pos), carryValue: col.GeneratedCol != nil || carriesDeleteValue(columns[col.ColId]),
			}
		}
	}
	return nil
}

func carriesDeleteValue(writes []deleteAssignment) bool {
	return slices.ContainsFunc(writes, func(w deleteAssignment) bool { return w.value != nil })
}

// A guarded generated column keeps its original slot and cannot defer a check.
func (up *dmlPlanCtx) recomputesFK(builder *QueryBuilder, fk *plan.ForeignKeyDef) bool {
	table := up.tableDef
	return slices.ContainsFunc(up.fkGenerated, func(i int) bool {
		col := table.Cols[i]
		return slices.Contains(fk.Cols, col.ColId) &&
			unsupportedGeneratedKeyChange(builder, table, col, slices.Contains(table.Pkey.GetNames(), col.Name)) == ""
	})
}

// A cascade proves one reference, not every FK sharing the column.
// Check competing assignments while their match markers are available.
// Other references need the complete child key, including generated values.
func (builder *QueryBuilder) checkCascadeAssignments(
	bindCtx *BindContext, up *dmlPlanCtx, node int32,
	columns map[uint64][]deleteAssignment, project []*Expr,
) (int32, error) {
	ctx := builder.GetContext()
	table, updates := up.tableDef, up.updateColPosMap
	var checks []*Expr
	var positions []int
	for i, col := range table.Cols {
		writes := columns[col.ColId]
		if !carriesDeleteValue(writes) {
			continue
		}
		if len(writes) > 1 && positions == nil {
			positions = updateRowPositions(table, updates)
			if slices.ContainsFunc(table.Cols, func(c *ColDef) bool { return c.GeneratedCol != nil }) {
				if err := up.prepareFKGeneratedColumns(); err != nil {
					return 0, err
				}
			}
		}
		value := project[updates[col.Name]]
		for _, fk := range table.Fkeys {
			if !slices.Contains(fk.Cols, col.ColId) {
				continue
			}
			k := slices.IndexFunc(writes, func(w deleteAssignment) bool {
				return w.fk.ForeignTbl == fk.ForeignTbl && w.fk.Name == fk.Name
			})
			if k < 0 {
				if !slices.Contains(up.fkRechecks, fk) {
					up.fkRechecks = append(up.fkRechecks, fk)
				}
				continue
			}
			w := writes[k]
			if len(writes) == 1 && isSameColumnType(w.value.Typ, col.Typ) {
				continue
			}
			// A cast can succeed and still round away the referenced key.
			// Validate the final assignment against the original parent value.
			allowed := makePlan2BoolConstExprWithType(true)
			reason := "lossy foreign key cascade on column '" + col.Name + "'"
			if len(writes) > 1 {
				reason = "conflicting foreign key actions on column '" + col.Name + "'"
				// A possible writer can miss this row. Only test unchanged/NULL
				// here for keys that won't be recomputed and checked later.
				// Matched proposals must still agree with the assignment below.
				if !up.recomputesFK(builder, fk) {
					unchanged, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{DeepCopyExpr(value), DeepCopyExpr(project[i])})
					if err != nil {
						return 0, err
					}
					allowed, err = nullableOrUnchangedFK(ctx, table, fk, project, positions, unchanged)
					if err != nil {
						return 0, err
					}
				}
			}
			want := w.value
			if want == nil {
				want = makeTypedNull(col.Typ)
			}
			equal, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{DeepCopyExpr(value), DeepCopyExpr(want)})
			if err != nil {
				return 0, err
			}
			allowed, err = BindFuncExprImplByPlanExpr(ctx, "if", []*Expr{DeepCopyExpr(w.match), equal, allowed})
			if err != nil {
				return 0, err
			}
			check, err := bindForeignKeyUpdateAssertion(ctx, allowed, reason)
			if err != nil {
				return 0, err
			}
			checks = append(checks, check)
		}
	}
	if len(checks) > 0 {
		node = builder.appendRowBoundFilter(bindCtx, node, checks, nil)
	}
	return node, nil
}

// A check needs only existence, even when the child has several foreign
// keys. Keep each equality eligible for a semi join.
func (builder *QueryBuilder) appendDeleteCheck(
	bindCtx *BindContext, root *dmlPlanCtx, target *deleteActionTarget, check deleteActionMatch,
) error {
	node, tag := builder.scanDeleteChild(bindCtx, target)
	node, _, err := builder.appendDeleteMatch(bindCtx, node, target.table, tag, root.sourceStep, check, true)
	if err != nil {
		return err
	}
	// An immediate self-RESTRICT cannot exempt its own old row.
	// A cascade check only needs to reject uncovered children.
	if check.checkCoverage || check.update != nil || check.fk.ForeignTbl != 0 {
		node, err = builder.excludeDeleteVictims(bindCtx, root, target, node, tag)
		if err != nil {
			return err
		}
	}
	var fail *Expr
	if check.checkCoverage {
		fail, err = bindForeignKeyUpdateAssertion(builder.GetContext(), makePlan2BoolConstExprWithType(false), "cyclic ON DELETE CASCADE requires additional rows")
	} else {
		fail, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
			makePlan2BoolConstExprWithType(false),
			makePlan2StringConstExprWithType("Cannot delete or update a parent row: a foreign key constraint fails"),
			makePlan2StringConstExprWithType(foreignKeyRowIsReferencedAssert),
		})
	}
	if err != nil {
		return err
	}
	builder.appendFKViolation(bindCtx, node, fail)
	return nil
}

// Evaluate the typed assertion only for rows that failed the check.
func (builder *QueryBuilder) appendFKViolation(bindCtx *BindContext, node int32, fail *Expr) {
	node = builder.appendNode(&Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{node},
		ProjectList: []*Expr{fail},
		BindingTags: []int32{builder.genNewBindTag()},
	}, bindCtx)
	builder.appendStep(node)
}
