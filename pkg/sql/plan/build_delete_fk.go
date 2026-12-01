// Copyright 2021 - 2022 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type deleteSourceKey struct {
	tableID uint64
	cascade bool
}

// A DELETE first plans all row removals. Then it applies SET NULL to the
// surviving rows, once per table, using the same image for checks and writes.
type deleteForeignKeyActions struct {
	explicitStep   int32
	explicitRowIDs map[uint64][]int32
	roots          []deleteSetNullRoot
	targetIndex    map[uint64]int
	setNullTargets []deleteSetNullTarget
}

type deleteSetNullTarget struct {
	ref     *ObjectRef
	table   *TableDef
	matches []deleteSetNullMatch
}

type deleteSetNullMatch struct {
	node    int32
	columns []uint64
}

type deleteSetNullActionColumn struct {
	edge   updateForeignKeyActionEdgeKey
	column uint64
}

type deleteSetNullRoot struct {
	ref   *ObjectRef
	table *TableDef
	match deleteSetNullMatch
}

func (actions *deleteForeignKeyActions) addSetNull(ref *ObjectRef, table *TableDef, node int32, fk *ForeignKeyDef) {
	actions.roots = append(actions.roots, deleteSetNullRoot{ref, table, deleteSetNullMatch{node, fk.Cols}})
}

func (actions *deleteForeignKeyActions) addMatch(ref *ObjectRef, table *TableDef, match deleteSetNullMatch) {
	i, ok := actions.targetIndex[table.TblId]
	if !ok {
		i = len(actions.setNullTargets)
		actions.targetIndex[table.TblId] = i
		actions.setNullTargets = append(actions.setNullTargets, deleteSetNullTarget{ref: ref, table: table})
	}
	target := &actions.setNullTargets[i]
	target.matches = append(target.matches, match)
}

// The explicit rows are available during cascade discovery. Recursive updates
// run after discovery and also exclude rows owned by a cascade delete.
func (actions *deleteForeignKeyActions) excludeDeletedRows(
	builder *QueryBuilder, bindCtx *BindContext, input int32, tableID uint64, rowIDPos int, includeCascades bool,
) (int32, error) {
	explicit := actions.explicitRowIDs[tableID]
	cascadeStep, hasCascade := builder.deleteSteps[deleteSourceKey{tableID: tableID, cascade: true}]
	hasCascade = includeCascades && hasCascade
	if len(explicit) == 0 && !hasCascade {
		return input, nil
	}
	project := getProjectionByLastNode(builder, input)
	if rowIDPos < 0 || rowIDPos >= len(project) {
		return 0, moerr.NewInternalErrorf(builder.GetContext(), "FK action source for table %d has no row id", tableID)
	}
	typ := project[rowIDPos].Typ
	deleted := int32(-1)
	addRows := func(step, pos int32) {
		scan := appendSinkScanNode(builder, bindCtx, step)
		rows := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{scan},
			ProjectList: []*Expr{GetColExpr(typ, 0, pos)},
		}, bindCtx)
		deleted = appendDeleteActionUnion(builder, bindCtx, deleted, rows)
	}
	for _, pos := range explicit {
		addRows(actions.explicitStep, pos)
	}
	if hasCascade {
		addRows(cascadeStep, int32(rowIDPos))
	}
	match, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		GetColExpr(typ, 0, int32(rowIDPos)), GetColExpr(typ, 1, 0),
	})
	if err != nil {
		return 0, err
	}
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI,
		Children: []int32{input, deleted}, OnList: []*Expr{match}, ProjectList: project,
	}, bindCtx), nil
}

func appendDeleteActionUnion(builder *QueryBuilder, bindCtx *BindContext, left, right int32) int32 {
	if left < 0 {
		return right
	}
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_UNION_ALL, Children: []int32{left, right},
		ProjectList: getProjectionByLastNode(builder, left),
	}, bindCtx)
}

func (actions *deleteForeignKeyActions) buildSetNullUpdates(ctx CompilerContext, builder *QueryBuilder, bindCtx *BindContext) error {
	if len(actions.roots) == 0 {
		return nil
	}
	actions.targetIndex = make(map[uint64]int, len(actions.roots))
	path := make(map[deleteSetNullActionColumn]struct{})
	for _, root := range actions.roots {
		if err := actions.expandSetNull(builder, bindCtx, root.ref, root.table, root.match, path); err != nil {
			return err
		}
	}
	for _, target := range actions.setNullTargets {
		update := getDmlPlanCtx()
		err := target.buildUpdate(ctx, builder, bindCtx, update)
		putDmlPlanCtx(update)
		if err != nil {
			return err
		}
	}
	return nil
}

// A DELETE can only propagate a change from a non-NULL key part to NULL.
// Equality on the entire old key finds exactly the children affected by a path.
// Propagate its column assignments before building any table or index writer.
func (actions *deleteForeignKeyActions) expandSetNull(
	builder *QueryBuilder, bindCtx *BindContext, ref *ObjectRef, table *TableDef,
	match deleteSetNullMatch, path map[deleteSetNullActionColumn]struct{},
) error {
	var err error
	match.node, err = actions.excludeDeletedRows(builder, bindCtx, match.node, table.TblId, getRowIdPos(table), true)
	if err != nil {
		return err
	}
	if len(table.RefChildTbls) == 0 {
		actions.addMatch(ref, table, match)
		return nil
	}
	match.node, err = appendRecursiveCascadeLockNode(builder, bindCtx, &dmlPlanCtx{objRef: ref, tableDef: table}, match.node)
	if err != nil {
		return err
	}
	changed := make(map[uint64]struct{}, len(match.columns))
	for _, id := range match.columns {
		changed[id] = struct{}{}
	}
	edges, err := builder.collectUpdateForeignKeyEdges(bindCtx, table, changed, true)
	if err != nil {
		return err
	}
	parentStep := int32(-1)
	for _, edge := range edges {
		fk := edge.fk
		child := edge.childTableDef
		key := makeUpdateForeignKeyActionEdgeKey(table.TblId, child.TblId, fk)
		if len(fk.Cols) == 0 || len(fk.Cols) != len(fk.ForeignCols) {
			return moerr.NewInternalErrorf(builder.GetContext(), "invalid columns for foreign key %s", fk.Name)
		}
		predicates := make([]*Expr, len(fk.Cols))
		var columns []uint64
		for i, id := range fk.Cols {
			childCol, parentCol := foreignKeyColumnExpr(child, id, 0), foreignKeyColumnExpr(table, fk.ForeignCols[i], 1)
			if childCol == nil || parentCol == nil {
				return moerr.NewInternalErrorf(builder.GetContext(), "missing column for foreign key %s", fk.Name)
			}
			predicates[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{childCol, parentCol})
			if err != nil {
				return err
			}
			if _, becomesNull := changed[fk.ForeignCols[i]]; becomesNull || fk.OnUpdate == plan.ForeignKeyDef_SET_NULL {
				columns = append(columns, id)
			}
		}
		if parentStep < 0 {
			parentStep = builder.appendStep(appendSinkNode(builder, bindCtx, match.node))
			match.node = appendSinkScanNode(builder, bindCtx, parentStep)
		}
		parent := appendSinkScanNode(builder, bindCtx, parentStep)
		scan := appendDeleteActionTableScan(builder, bindCtx, edge.childObjRef, child)
		node := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{scan, parent},
			OnList: predicates, ProjectList: getProjectionByLastNode(builder, scan),
		}, bindCtx)
		// A composite cascade can revisit an edge through a different column.
		// Stop expansion on a repeated assignment, but only reject rows that reach it.
		if slices.ContainsFunc(columns, func(id uint64) bool {
			_, repeated := path[deleteSetNullActionColumn{key, id}]
			return repeated
		}) {
			if err := actions.checkCycleRows(builder, bindCtx, child, node); err != nil {
				return err
			}
			continue
		}
		for _, column := range columns {
			path[deleteSetNullActionColumn{key, column}] = struct{}{}
		}
		err = actions.expandSetNull(builder, bindCtx, edge.childObjRef, child, deleteSetNullMatch{node, columns}, path)
		for _, column := range columns {
			delete(path, deleteSetNullActionColumn{key, column})
		}
		if err != nil {
			return err
		}
	}
	actions.addMatch(ref, table, match)
	return nil
}

func (actions *deleteForeignKeyActions) checkCycleRows(builder *QueryBuilder, bindCtx *BindContext, table *TableDef, node int32) error {
	rowIDPos := getRowIdPos(table)
	if rowIDPos < 0 {
		return moerr.NewInternalErrorf(builder.GetContext(), "FK SET NULL target %s has no row id", table.Name)
	}
	node, err := actions.excludeDeletedRows(builder, bindCtx, node, table.TblId, rowIDPos, true)
	if err != nil {
		return err
	}
	rowID := GetColExpr(table.Cols[rowIDPos].Typ, 0, int32(rowIDPos))
	empty, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isempty", []*Expr{rowID})
	if err != nil {
		return err
	}
	check, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
		empty, makePlan2StringConstExprWithType("cyclic parent foreign key action graph"),
		makePlan2StringConstExprWithType("unsupported_dml"),
	})
	if err != nil {
		return err
	}
	builder.appendStep(builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: []*Expr{check},
	}, bindCtx))
	return nil
}

func foreignKeyColumnExpr(table *TableDef, id uint64, rel int32) *Expr {
	for i, col := range table.Cols {
		if col.ColId == id {
			return GetColExpr(col.Typ, rel, int32(i))
		}
	}
	return nil
}

func appendDeleteActionTableScan(builder *QueryBuilder, bindCtx *BindContext, ref *ObjectRef, table *TableDef) int32 {
	project := make([]*Expr, len(table.Cols))
	for i, col := range table.Cols {
		project[i] = GetColExpr(col.Typ, 0, int32(i))
		project[i].GetCol().Name = col.Name
	}
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{}, ObjRef: ref,
		TableDef: CloneTableDefForPlan(table, true), ProjectList: project,
	}, bindCtx)
}

func (target *deleteSetNullTarget) buildUpdate(
	ctx CompilerContext, builder *QueryBuilder, bindCtx *BindContext, update *dmlPlanCtx,
) error {
	table := target.table
	rowIDPos := getRowIdPos(table)
	if rowIDPos < 0 {
		return moerr.NewInternalErrorf(builder.GetContext(), "FK SET NULL target %s has no row id", table.Name)
	}
	// A candidate exists only when the child matched an FK. Count how many
	// sources set each column to NULL to identify unconditional assignments.
	counts := make(map[uint64]int)
	for _, match := range target.matches {
		for _, col := range match.columns {
			counts[col]++
		}
	}
	var conditional []int
	alwaysNull := make(map[string]struct{})
	for i, col := range table.Cols {
		switch counts[col.ColId] {
		case 0:
		case len(target.matches):
			alwaysNull[col.Name] = struct{}{}
		default:
			conditional = append(conditional, i)
		}
	}
	input, projection, err := target.mergeMatches(builder, bindCtx, rowIDPos, conditional)
	if err != nil {
		return err
	}
	// The action sink exports old columns followed by replacement values.
	// Match markers are inputs to this projection only.
	projection = projection[:len(table.Cols)]
	update.updateColPosMap = make(map[string]int, len(counts))
	conditionalIndex := 0
	for i, col := range table.Cols {
		pos := i
		if counts[col.ColId] > 0 {
			nullType := col.Typ
			nullType.NotNullable = false
			value := &Expr{Typ: nullType, Expr: &plan.Expr_Lit{Lit: &Const{Isnull: true}}}
			if _, unconditional := alwaysNull[col.Name]; !unconditional {
				markerPos := int32(len(table.Cols) + conditionalIndex)
				marker := GetColExpr(makeSimplePlan2Type(types.T_bool), 0, markerPos)
				value, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*Expr{marker, value, projection[i]})
				if err != nil {
					return err
				}
				value, err = makePlan2CastExpr(builder.GetContext(), value, col.Typ)
				if err != nil {
					return err
				}
				conditionalIndex++
			}
			pos = len(projection)
			update.updateColPosMap[col.Name] = pos
			projection = append(projection, value)
		}
		if col.Name != catalog.Row_ID && col.Name != catalog.CPrimaryKeyColName {
			update.insertColPos = append(update.insertColPos, pos)
		}
	}
	input = builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{input}, ProjectList: projection,
	}, bindCtx)
	update.objRef = target.ref
	update.tableDef = table
	update.rowIdPos = rowIDPos
	update.sourceStep = builder.appendStep(appendSinkNode(builder, bindCtx, input))
	update.updateColLength = len(update.updateColPosMap)
	update.isFkRecursionCall = true
	update.updatePkCol = primaryKeyUpdated(table, update.updateColPosMap)
	update.preserveUpdateSourceProjection = true
	update.fkSetNullColumns = alwaysNull
	update.fkSetNullOnly = true
	return buildUpdatePlans(ctx, builder, bindCtx, update, false)
}

// Each membership join produces at most one candidate per physical child row.
// A single join therefore needs no aggregation. At a convergence, merge the
// column markers by rowid before constructing the replacement image.
func (target *deleteSetNullTarget) mergeMatches(
	builder *QueryBuilder, bindCtx *BindContext, rowIDPos int, conditional []int,
) (int32, []*Expr, error) {
	cols := target.table.Cols
	if len(target.matches) == 1 {
		node := target.matches[0].node
		return node, getProjectionByLastNode(builder, node), nil
	}
	union := int32(-1)
	for _, match := range target.matches {
		node := match.node
		if len(conditional) > 0 {
			project := getProjectionByLastNode(builder, node)
			for _, i := range conditional {
				project = append(project, makePlan2BoolConstExprWithType(slices.Contains(match.columns, cols[i].ColId)))
			}
			node = builder.appendNode(&plan.Node{
				NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: project,
			}, bindCtx)
		}
		union = appendDeleteActionUnion(builder, bindCtx, union, node)
	}

	// All paths carry the same stored OLD values for a rowid. Keep columns
	// without a native any_value overload as additional group keys: widening
	// them would change the physical row. This also avoids rescanning the
	// child table to recover the payload for a sparse match.
	groupBy := []*Expr{GetColExpr(cols[rowIDPos].Typ, 0, int32(rowIDPos))}
	project := make([]*Expr, len(cols))
	project[rowIDPos] = GetColExpr(cols[rowIDPos].Typ, 0, 0)
	for i, col := range cols {
		if i != rowIDPos && !slices.Contains(function.AnyValueSupportedTypes, types.T(col.Typ.Id)) {
			project[i] = GetColExpr(col.Typ, 0, int32(len(groupBy)))
			groupBy = append(groupBy, GetColExpr(col.Typ, 0, int32(i)))
		}
	}
	aggs := make([]*Expr, 0, len(cols)-len(groupBy)+len(conditional))
	for i, col := range cols {
		if project[i] != nil {
			continue
		}
		agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "any_value", []*Expr{GetColExpr(col.Typ, 0, int32(i))})
		if err != nil {
			return 0, nil, err
		}
		project[i] = GetColExpr(agg.Typ, 0, int32(len(groupBy)+len(aggs)))
		aggs = append(aggs, agg)
	}
	boolType := makeSimplePlan2Type(types.T_bool)
	for i := range conditional {
		agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "max", []*Expr{GetColExpr(boolType, 0, int32(len(cols)+i))})
		if err != nil {
			return 0, nil, err
		}
		project = append(project, GetColExpr(agg.Typ, 0, int32(len(groupBy)+len(aggs))))
		aggs = append(aggs, agg)
	}
	group := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{union}, SpillMem: builder.aggSpillMem,
		GroupBy: groupBy, AggList: aggs,
	}, bindCtx)
	node := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{group}, ProjectList: project,
	}, bindCtx)
	return node, getProjectionByLastNode(builder, node), nil
}
