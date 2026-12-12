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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
)

type cascadeTable struct {
	ref *ObjectRef
	def *TableDef
}

// A schema cycle makes a repeated table a new frontier, even when none of its
// rows are cyclic. In an all-CASCADE graph, discover the complete set of
// (table ID, row ID) pairs before assigning one delete writer per table.
// Other action graphs retain their existing planner.
func (builder *QueryBuilder) buildCyclicReplaceCascade(
	bindCtx *BindContext, root *dmlPlanCtx, rootTag, replaceStep int32,
) (bool, error) {
	tables := []cascadeTable{{root.objRef, root.tableDef}}
	edges := make(map[uint64][]updateParentForeignKey)
	active := make(map[uint64]bool)
	var cycle, otherAction bool
	var visit func(*TableDef) error
	visit = func(table *TableDef) error {
		active[table.TblId] = true
		defer delete(active, table.TblId)
		cols := make(map[uint64]struct{}, len(table.Cols))
		for _, col := range table.Cols {
			cols[col.ColId] = struct{}{}
		}
		children, err := builder.collectUpdateForeignKeyEdges(bindCtx, table, cols, false)
		if err != nil {
			return err
		}
		edges[table.TblId] = children
		for _, edge := range children {
			child := edge.childTableDef
			if edge.fk.OnDelete != plan.ForeignKeyDef_CASCADE {
				otherAction = true
				continue
			}
			if active[child.TblId] && child.TblId != table.TblId {
				cycle = true
			}
			if _, seen := edges[child.TblId]; !seen {
				tables = append(tables, cascadeTable{edge.childObjRef, child})
				if err := visit(child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := visit(root.tableDef); err != nil || !cycle || otherAction {
		return false, err
	}

	// These streams feed both discovery and the writes that depend on it.
	builder.qry.Nodes[builder.qry.Steps[root.sourceStep]].ExtraOptions = materialized.CTESinkOption
	builder.qry.Nodes[builder.qry.Steps[replaceStep]].ExtraOptions = materialized.CTESinkOption
	cteTag := builder.genNewBindTag()
	rowIDType := root.tableDef.Cols[root.rowIdPos].Typ
	rootScan := builder.appendTaggedSinkScan(bindCtx, root.sourceStep, rootTag)
	rootID := GetColExpr(rowIDType, rootTag, int32(root.rowIdPos))
	notNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{DeepCopyExpr(rootID)})
	if err != nil {
		return false, err
	}
	rootScan = builder.appendNode(&Node{
		NodeType: plan.Node_FILTER, Children: []int32{rootScan}, FilterList: []*Expr{notNull},
	}, bindCtx)
	anchor := builder.appendNode(&Node{
		NodeType: plan.Node_PROJECT, Children: []int32{rootScan}, BindingTags: []int32{cteTag},
		ProjectList: []*Expr{MakePlan2Uint64ConstExprWithType(root.tableDef.TblId), rootID},
	}, bindCtx)
	anchorSink := appendSinkNodeWithTag(builder, bindCtx, anchor, cteTag)
	builder.preserveSinkProjection[anchorSink] = struct{}{}
	steps := []int32{builder.appendStep(anchorSink)}
	var feedback []int32
	for _, parent := range tables {
		for _, edge := range edges[parent.def.TblId] {
			frontierTag := builder.genNewBindTag()
			frontier := builder.appendNode(&Node{
				NodeType: plan.Node_RECURSIVE_SCAN, BindingTags: []int32{frontierTag},
				SourceStep:  []int32{steps[0]},
				ProjectList: getProjectionByLastNode(builder, anchorSink),
			}, bindCtx)
			feedback = append(feedback, frontier)
			parentRows, parentTag, err := builder.appendCascadeTableRows(bindCtx, parent, frontier)
			if err != nil {
				return false, err
			}
			child := cascadeTable{edge.childObjRef, edge.childTableDef}
			childTag := builder.genNewBindTag()
			childScan := builder.appendCascadeTableScan(bindCtx, child, childTag)
			predicates, err := builder.cascadeFKMatch(child.def, childTag, parent.def, parentTag, edge.fk)
			if err != nil {
				return false, err
			}
			// Keep the recursive input on the probe side so its end-of-round batches reach the sink.
			childRows := builder.appendNode(&Node{
				NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{parentRows, childScan},
				OnList: predicates, BindingTags: []int32{childTag},
				ProjectList: cascadeTableProjection(child.def, childTag),
			}, bindCtx)
			childRows, err = appendRecursiveCascadeLockNode(builder, bindCtx,
				&dmlPlanCtx{objRef: child.ref, tableDef: child.def, sourceTag: childTag}, childRows)
			if err != nil {
				return false, err
			}
			member := builder.appendNode(&Node{
				NodeType: plan.Node_PROJECT, Children: []int32{childRows}, BindingTags: []int32{cteTag},
				ProjectList: []*Expr{MakePlan2Uint64ConstExprWithType(child.def.TblId),
					GetColExpr(rowIDType, childTag, int32(getRowIdPos(child.def)))},
			}, bindCtx)
			memberSink := appendSinkNodeWithTag(builder, bindCtx, member, cteTag)
			builder.qry.Nodes[memberSink].RecursiveCte = true
			builder.preserveSinkProjection[memberSink] = struct{}{}
			steps = append(steps, builder.appendStep(memberSink))
		}
	}

	closureStep := builder.finishTaggedCascadeClosure(bindCtx, cteTag, steps, feedback)

	// Drain the recursive producer independently of its table writers and checks.
	readerTag := builder.genNewBindTag()
	closureRead := builder.appendTaggedSinkScan(bindCtx, closureStep, readerTag)
	reachedStep := builder.appendCascadeMaterialization(bindCtx, closureRead, readerTag)
	for _, table := range tables {
		reached := builder.appendTaggedSinkScan(bindCtx, reachedStep, builder.genNewBindTag())
		rows, tag, err := builder.appendCascadeTableRows(bindCtx, table, reached)
		if err != nil {
			return false, err
		}
		rowIDPos := getRowIdPos(table.def)
		if table.def.TblId == root.tableDef.TblId {
			rows, err = appendExcludeSelfReferCascadeRoots(builder, bindCtx, rows, tag, int32(rowIDPos),
				root.sourceStep, rootTag, int32(root.rowIdPos))
			if err != nil {
				return false, err
			}
		}
		step := builder.appendCascadeMaterialization(bindCtx, rows, tag)
		if err = builder.checkReplaceCascadeParent(bindCtx, root.tableDef, replaceStep, table, step); err != nil {
			return false, err
		}
		if err = buildDeletePlans(builder.compCtx, builder, bindCtx, &dmlPlanCtx{
			objRef: table.ref, tableDef: table.def, sourceStep: step, sourceTag: tag,
			rowIdPos: rowIDPos, isFkRecursionCall: true, cascadeClosureResolved: true,
		}); err != nil {
			return false, err
		}
	}
	builder.qry.HasForeignKeyAction = true
	return true, nil
}

func (builder *QueryBuilder) appendCascadeMaterialization(bindCtx *BindContext, rows, tag int32) int32 {
	sink := appendSinkNodeWithTag(builder, bindCtx, rows, tag)
	builder.qry.Nodes[sink].ExtraOptions = materialized.CTESinkOption
	builder.preserveSinkProjection[sink] = struct{}{}
	return builder.appendStep(sink)
}

func (builder *QueryBuilder) appendCascadeTableRows(bindCtx *BindContext, table cascadeTable, ids int32) (int32, int32, error) {
	idNode := builder.qry.Nodes[ids]
	idTag := idNode.BindingTags[0]
	rowTag := builder.genNewBindTag()
	rowIDPos := getRowIdPos(table.def)
	if rowIDPos < 0 {
		return 0, 0, moerr.NewInternalErrorf(builder.GetContext(), "cascade table %s has no row id", table.def.Name)
	}
	tableID := MakePlan2Uint64ConstExprWithType(table.def.TblId)
	tableMatch, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{GetColExpr(tableID.Typ, idTag, 0), tableID})
	if err != nil {
		return 0, 0, err
	}
	rowIDType := table.def.Cols[rowIDPos].Typ
	rowMatch, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		GetColExpr(rowIDType, rowTag, int32(rowIDPos)), GetColExpr(rowIDType, idTag, 1),
	})
	if err != nil {
		return 0, 0, err
	}
	scan := builder.appendCascadeTableScan(bindCtx, table, rowTag)
	join := builder.appendNode(&Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{ids, scan},
		OnList: []*Expr{tableMatch, rowMatch}, BindingTags: []int32{rowTag},
		ProjectList: cascadeTableProjection(table.def, rowTag),
	}, bindCtx)
	return join, rowTag, nil
}

func (builder *QueryBuilder) appendCascadeTableScan(bindCtx *BindContext, table cascadeTable, tag int32) int32 {
	return builder.appendNode(&Node{
		NodeType: plan.Node_TABLE_SCAN, ObjRef: table.ref, TableDef: CloneTableDefForPlan(table.def, true),
		BindingTags: []int32{tag}, ScanSnapshot: bindCtx.snapshot,
	}, bindCtx)
}

func cascadeTableProjection(table *TableDef, tag int32) []*Expr {
	project := make([]*Expr, len(table.Cols))
	for i, col := range table.Cols {
		project[i] = GetColExpr(col.Typ, tag, int32(i))
	}
	return project
}

func (builder *QueryBuilder) cascadeFKMatch(child *TableDef, childTag int32, parent *TableDef, parentTag int32, fk *ForeignKeyDef) ([]*Expr, error) {
	predicates := make([]*Expr, len(fk.Cols))
	for i, id := range fk.Cols {
		left := foreignKeyColumnExpr(child, id, childTag)
		right := foreignKeyColumnExpr(parent, fk.ForeignCols[i], parentTag)
		if left == nil || right == nil {
			return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing column for foreign key %s", fk.Name)
		}
		var err error
		predicates[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{left, right})
		if err != nil {
			return nil, err
		}
	}
	return predicates, nil
}

// The child check before deletion cannot see which parent keys will survive.
func (builder *QueryBuilder) checkReplaceCascadeParent(
	bindCtx *BindContext, child *TableDef, replaceStep int32, parent cascadeTable, deleteStep int32,
) error {
	if child.TblId == parent.def.TblId {
		return nil // The existing self-reference check sees the final table.
	}
	for _, fk := range child.Fkeys {
		if !foreignKeyReferencesMatchableParent(fk, child, parent.def) {
			continue
		}
		survivorTag := builder.genNewBindTag()
		deleteTag := builder.genNewBindTag()
		scan := builder.appendCascadeTableScan(bindCtx, parent, survivorTag)
		deleted := builder.appendTaggedSinkScan(bindCtx, deleteStep, deleteTag)
		rowIDPos := int32(getRowIdPos(parent.def))
		rowIDType := parent.def.Cols[rowIDPos].Typ
		deletedMatch, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			GetColExpr(rowIDType, survivorTag, rowIDPos), GetColExpr(rowIDType, deleteTag, rowIDPos),
		})
		if err != nil {
			return err
		}
		survivors := builder.appendNode(&Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI, Children: []int32{scan, deleted},
			OnList: []*Expr{deletedMatch},
		}, bindCtx)
		childTag := builder.genNewBindTag()
		childScan := builder.appendTaggedSinkScan(bindCtx, replaceStep, childTag)
		predicates, err := builder.cascadeFKMatch(child, childTag, parent.def, survivorTag, fk)
		if err != nil {
			return err
		}
		// MATCH SIMPLE exempts an offered row with any NULL key part.
		notNull := make([]*Expr, 0, len(fk.Cols))
		for _, id := range fk.Cols {
			key := foreignKeyColumnExpr(child, id, childTag)
			valid, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{key})
			if err != nil {
				return err
			}
			notNull = append(notNull, valid)
		}
		childScan = builder.appendNode(&Node{
			NodeType: plan.Node_FILTER, Children: []int32{childScan}, FilterList: notNull,
		}, bindCtx)
		missing := builder.appendNode(&Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI, Children: []int32{childScan, survivors},
			OnList: predicates,
		}, bindCtx)
		check, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
			makePlan2BoolConstExprWithType(false),
			makePlan2StringConstExprWithType("Cannot add or update a child row: a foreign key constraint fails"),
			makePlan2StringConstExprWithType(foreignKeyNoReferencedRowAssert),
		})
		if err != nil {
			return err
		}
		builder.appendStep(builder.appendNode(&Node{
			NodeType: plan.Node_PROJECT, Children: []int32{missing}, ProjectList: []*Expr{check},
			BindingTags: []int32{builder.genNewBindTag()},
		}, bindCtx))
	}
	return nil
}
