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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
	targetIndex    map[uint64]int
	setNullTargets []deleteSetNullTarget
}

type deleteSetNullTarget struct {
	ref     *ObjectRef
	table   *TableDef
	matches []deleteSetNullMatch
}

type deleteSetNullMatch struct {
	node int32
	fk   *ForeignKeyDef
}

func (actions *deleteForeignKeyActions) addSetNull(ref *ObjectRef, table *TableDef, match int32, fk *ForeignKeyDef) {
	if actions.targetIndex == nil {
		actions.targetIndex = make(map[uint64]int)
	}
	i, ok := actions.targetIndex[table.TblId]
	if !ok {
		i = len(actions.setNullTargets)
		actions.targetIndex[table.TblId] = i
		actions.setNullTargets = append(actions.setNullTargets, deleteSetNullTarget{ref: ref, table: table})
	}
	target := &actions.setNullTargets[i]
	target.matches = append(target.matches, deleteSetNullMatch{node: match, fk: fk})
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
		for _, col := range match.fk.Cols {
			counts[col]++
		}
		if match.fk.ForeignTbl == 0 {
			update.skipForeignKeyActions = cloneSkippedForeignKeyActions(update.skipForeignKeyActions, match.fk)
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
	update.updatePkCol = false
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
		project := getProjectionByLastNode(builder, match.node)
		for _, i := range conditional {
			matched := false
			for _, col := range match.fk.Cols {
				if col == cols[i].ColId {
					matched = true
					break
				}
			}
			project = append(project, makePlan2BoolConstExprWithType(matched))
		}
		branch := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{match.node}, ProjectList: project,
		}, bindCtx)
		union = appendDeleteActionUnion(builder, bindCtx, union, branch)
	}
	// The physical group emits the rowid key first, then aggregate values.
	// Project back to table column order before any positional DML consumer.
	groupBy := []*Expr{GetColExpr(cols[rowIDPos].Typ, 0, int32(rowIDPos))}
	aggs := make([]*Expr, 0, len(cols)-1+len(conditional))
	project := make([]*Expr, len(cols))
	for i, col := range cols {
		if i == rowIDPos {
			project[i] = GetColExpr(col.Typ, 0, 0)
			continue
		}
		agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "any_value", []*Expr{GetColExpr(col.Typ, 0, int32(i))})
		if err != nil {
			return 0, nil, err
		}
		project[i] = GetColExpr(col.Typ, 0, int32(len(aggs)+1))
		aggs = append(aggs, agg)
	}
	for i := range conditional {
		typ := makeSimplePlan2Type(types.T_bool)
		agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "max", []*Expr{GetColExpr(typ, 0, int32(len(cols)+i))})
		if err != nil {
			return 0, nil, err
		}
		project = append(project, GetColExpr(typ, 0, int32(len(aggs)+1)))
		aggs = append(aggs, agg)
	}
	group := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{union},
		GroupBy: groupBy, AggList: aggs, SpillMem: builder.aggSpillMem,
	}, bindCtx)
	group = builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{group}, ProjectList: project,
	}, bindCtx)
	return group, getProjectionByLastNode(builder, group), nil
}
