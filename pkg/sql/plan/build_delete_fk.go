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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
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
	preRemap       bool
}

type deleteSetNullTarget struct {
	ref     *ObjectRef
	table   *TableDef
	matches []deleteSetNullMatch
}

type deleteSetNullMatch struct {
	node    int32
	tag     int32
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

func (actions *deleteForeignKeyActions) addSetNull(ref *ObjectRef, table *TableDef, node, tag int32, fk *ForeignKeyDef) {
	actions.roots = append(actions.roots, deleteSetNullRoot{ref, table, deleteSetNullMatch{node, tag, fk.Cols}})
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

func appendKeyUnionAll(
	builder *QueryBuilder, bindCtx *BindContext,
	leftNode, leftTag, rightNode, rightTag int32,
	colTypes []plan.Type, colNames []string, preRemap bool,
) (int32, int32) {
	if leftNode < 0 {
		return rightNode, rightTag
	}
	if !preRemap {
		return appendDeleteActionUnion(builder, bindCtx, leftNode, rightNode), 0
	}
	unionTag := builder.genNewBindTag()
	unionProj := make([]*Expr, len(colTypes))
	for i, typ := range colTypes {
		unionProj[i] = GetColExpr(typ, leftTag, int32(i))
		if i < len(colNames) && colNames[i] != "" {
			unionProj[i].GetCol().Name = colNames[i]
		}
	}
	nodeID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_UNION_ALL,
		Children:    []int32{leftNode, rightNode},
		ProjectList: unionProj,
		BindingTags: []int32{unionTag},
	}, bindCtx)
	return nodeID, unionTag
}

// The explicit rows are available during cascade discovery. Recursive updates
// run after discovery and also exclude rows owned by a cascade delete.
func (actions *deleteForeignKeyActions) excludeDeletedRows(
	builder *QueryBuilder, bindCtx *BindContext, input, inputTag int32, tableID uint64, rowIDPos int, includeCascades bool,
) (int32, error) {
	explicit := actions.explicitRowIDs[tableID]
	cascadeStep, hasCascade := builder.deleteSteps[deleteSourceKey{tableID: tableID, cascade: true}]
	hasCascade = includeCascades && hasCascade
	if len(explicit) == 0 && !hasCascade {
		return input, nil
	}
	var typ plan.Type
	var project []*Expr
	if actions.preRemap {
		var findRowIDTyp func(int32) (plan.Type, bool)
		findRowIDTyp = func(id int32) (plan.Type, bool) {
			n := builder.qry.Nodes[id]
			if n.TableDef != nil && rowIDPos >= 0 && rowIDPos < len(n.TableDef.Cols) {
				return n.TableDef.Cols[rowIDPos].Typ, true
			}
			if rowIDPos >= 0 && rowIDPos < len(n.ProjectList) {
				return n.ProjectList[rowIDPos].Typ, true
			}
			if len(n.Children) > 0 {
				return findRowIDTyp(n.Children[0])
			}
			return plan.Type{}, false
		}
		var ok bool
		typ, ok = findRowIDTyp(input)
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(), "FK action source for table %d has no row id", tableID)
		}
	} else {
		project = getProjectionByLastNode(builder, input)
		if rowIDPos < 0 || rowIDPos >= len(project) {
			return 0, moerr.NewInternalErrorf(builder.GetContext(), "FK action source for table %d has no row id", tableID)
		}
		typ = project[rowIDPos].Typ
	}
	deleted, deletedTag := int32(-1), int32(1)
	addRows := func(step, pos int32, filterNotNull bool) error {
		var scan, scanTag, branchTag int32
		var projTags []int32
		if actions.preRemap {
			// The key projection can be inlined before join simplification.
			// Give each sink reader its own binding so separate anti joins
			// cannot inherit each other's row-id equality.
			scanTag = builder.genNewBindTag()
			scan = builder.appendTaggedSinkScan(bindCtx, step, scanTag)
			if builder.preserveScanProjection == nil {
				builder.preserveScanProjection = make(map[int32]struct{})
			}
			if builder.positionalSinkScans == nil {
				builder.positionalSinkScans = make(map[int32]struct{})
			}
			builder.preserveScanProjection[scan] = struct{}{}
			builder.positionalSinkScans[scan] = struct{}{}
			branchTag = builder.genNewBindTag()
			projTags = []int32{branchTag}
		} else {
			scan = appendSinkScanNode(builder, bindCtx, step)
		}
		rows := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{scan},
			ProjectList: []*Expr{GetColExpr(typ, scanTag, pos)},
			BindingTags: projTags,
		}, bindCtx)
		if actions.preRemap && filterNotNull {
			nn, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{GetColExpr(typ, branchTag, 0)})
			if err != nil {
				return err
			}
			rows = builder.appendNode(&plan.Node{
				NodeType: plan.Node_FILTER, Children: []int32{rows}, FilterList: []*Expr{nn},
			}, bindCtx)
		}
		deleted, deletedTag = appendKeyUnionAll(builder, bindCtx, deleted, deletedTag, rows, branchTag, []plan.Type{typ}, nil, actions.preRemap)
		return nil
	}
	for _, pos := range explicit {
		if err := addRows(actions.explicitStep, pos, true); err != nil {
			return 0, err
		}
	}
	if hasCascade {
		if err := addRows(cascadeStep, int32(rowIDPos), false); err != nil {
			return 0, err
		}
	}
	leftRel := int32(0)
	rightRel := int32(1)
	if actions.preRemap {
		leftRel = inputTag
		rightRel = deletedTag
	}
	match, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		GetColExpr(typ, leftRel, int32(rowIDPos)), GetColExpr(typ, rightRel, 0),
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
		err := target.buildUpdate(ctx, builder, bindCtx, update, actions.preRemap)
		putDmlPlanCtx(update)
		if err != nil {
			return err
		}
	}
	if !actions.preRemap {
		return builder.flushDeferredGeneratedFkGuards(nil)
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
	match.node, err = actions.excludeDeletedRows(builder, bindCtx, match.node, match.tag, table.TblId, getRowIdPos(table), true)
	if err != nil {
		return err
	}
	if len(table.RefChildTbls) == 0 {
		actions.addMatch(ref, table, match)
		return nil
	}
	lockCtx := &dmlPlanCtx{objRef: ref, tableDef: table, sourceTag: match.tag}
	match.node, err = appendRecursiveCascadeLockNode(builder, bindCtx, lockCtx, match.node)
	if err != nil {
		return err
	}
	match.tag = lockCtx.sourceTag
	changed := make(map[uint64]struct{}, len(match.columns))
	for _, id := range match.columns {
		changed[id] = struct{}{}
	}
	edges, err := builder.collectUpdateForeignKeyEdges(bindCtx, table, changed, true)
	if err != nil {
		return err
	}
	affectedGen := dependentGeneratedColIDs(table, changed)
	parentStep := int32(-1)
	for _, edge := range edges {
		fk := edge.fk
		child := edge.childTableDef
		// Only defer an edge when a referenced parent key component is a
		// generated column that actually depends on `changed` (and will thus be
		// recomputed by buildUpdatePlans). Unrelated generated columns in a
		// composite parent key (e.g. UNIQUE(pid, g(x))) keep their old value
		// and must propagate normally here.
		if fkReferencesAnyColumnID(fk, affectedGen) {
			continue
		}
		key := makeUpdateForeignKeyActionEdgeKey(table.TblId, child.TblId, fk)
		if len(fk.Cols) == 0 || len(fk.Cols) != len(fk.ForeignCols) {
			return moerr.NewInternalErrorf(builder.GetContext(), "invalid columns for foreign key %s", fk.Name)
		}
		var scan, scanTag, parent, parentTag int32
		if parentStep < 0 {
			if actions.preRemap {
				sinkID := appendSinkNodeWithTag(builder, bindCtx, match.node, match.tag)
				if builder.preserveSinkProjection == nil {
					builder.preserveSinkProjection = make(map[int32]struct{})
				}
				builder.preserveSinkProjection[sinkID] = struct{}{}
				parentStep = builder.appendStep(sinkID)
				match.tag = builder.genNewBindTag()
				match.node = builder.appendTaggedSinkScan(bindCtx, parentStep, match.tag)
			} else {
				parentStep = builder.appendStep(appendSinkNode(builder, bindCtx, match.node))
				match.node = appendSinkScanNode(builder, bindCtx, parentStep)
			}
		}
		if actions.preRemap {
			parentTag = builder.genNewBindTag()
			parent = builder.appendTaggedSinkScan(bindCtx, parentStep, parentTag)
			scanTag = builder.genNewBindTag()
			scan = builder.appendNode(&plan.Node{
				NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{}, ObjRef: edge.childObjRef,
				TableDef: CloneTableDefForPlan(child, true), BindingTags: []int32{scanTag},
			}, bindCtx)
		} else {
			parent = appendSinkScanNode(builder, bindCtx, parentStep)
			parentTag = 1
			scan = appendDeleteActionTableScan(builder, bindCtx, edge.childObjRef, child)
			scanTag = 0
		}
		predicates := make([]*Expr, len(fk.Cols))
		var columns []uint64
		for i, id := range fk.Cols {
			childCol, parentCol := foreignKeyColumnExpr(child, id, scanTag), foreignKeyColumnExpr(table, fk.ForeignCols[i], parentTag)
			if childCol == nil || parentCol == nil {
				return moerr.NewInternalErrorf(builder.GetContext(), "missing column for foreign key %s", fk.Name)
			}
			predicates[i], err = bindForeignKeyEndpointEquality(builder.GetContext(), childCol, parentCol)
			if err != nil {
				return err
			}
			if _, becomesNull := changed[fk.ForeignCols[i]]; becomesNull || fk.OnUpdate == plan.ForeignKeyDef_SET_NULL {
				columns = append(columns, id)
			}
		}
		var node, nodeTag int32
		if actions.preRemap {
			semi := builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{scan, parent},
				OnList: predicates,
			}, bindCtx)
			nodeTag = builder.genNewBindTag()
			node = builder.appendNode(&plan.Node{
				NodeType: plan.Node_PROJECT, Children: []int32{semi},
				ProjectList: cascadeTableProjection(child, scanTag), BindingTags: []int32{nodeTag},
			}, bindCtx)
		} else {
			node = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{scan, parent},
				OnList: predicates, ProjectList: getProjectionByLastNode(builder, scan),
			}, bindCtx)
		}
		// A composite cascade can revisit an edge through a different column.
		// Stop expansion on a repeated assignment, but only reject rows that reach it.
		if slices.ContainsFunc(columns, func(id uint64) bool {
			_, repeated := path[deleteSetNullActionColumn{key, id}]
			return repeated
		}) {
			if err := actions.checkCycleRows(builder, bindCtx, child, node, nodeTag); err != nil {
				return err
			}
			continue
		}
		for _, column := range columns {
			path[deleteSetNullActionColumn{key, column}] = struct{}{}
		}
		err = actions.expandSetNull(builder, bindCtx, edge.childObjRef, child, deleteSetNullMatch{node, nodeTag, columns}, path)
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

func (actions *deleteForeignKeyActions) checkCycleRows(builder *QueryBuilder, bindCtx *BindContext, table *TableDef, node, tag int32) error {
	rowIDPos := getRowIdPos(table)
	if rowIDPos < 0 {
		return moerr.NewInternalErrorf(builder.GetContext(), "FK SET NULL target %s has no row id", table.Name)
	}
	node, err := actions.excludeDeletedRows(builder, bindCtx, node, tag, table.TblId, rowIDPos, true)
	if err != nil {
		return err
	}
	var empty *Expr
	if actions.preRemap {
		empty = makePlan2BoolConstExprWithType(false)
	} else {
		rowID := GetColExpr(table.Cols[rowIDPos].Typ, 0, int32(rowIDPos))
		empty, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "isempty", []*Expr{rowID})
		if err != nil {
			return err
		}
	}
	check, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
		empty, makePlan2StringConstExprWithType("cyclic parent foreign key action graph"),
		makePlan2StringConstExprWithType("unsupported_dml"),
	})
	if err != nil {
		return err
	}
	var tags []int32
	if actions.preRemap {
		tags = []int32{builder.genNewBindTag()}
	}
	builder.appendStep(builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: []*Expr{check}, BindingTags: tags,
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
	ctx CompilerContext, builder *QueryBuilder, bindCtx *BindContext, update *dmlPlanCtx, preRemap bool,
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
	input, inputTag, projection, err := target.mergeMatches(builder, bindCtx, rowIDPos, conditional, preRemap)
	if err != nil {
		return err
	}
	// If this table has any legacy direct-generated SET NULL FK column, build a
	// per-row match predicate from that column's exact edge marker(s) so rows
	// matching only an ordinary FK are never rejected.
	guardTag := inputTag
	if preRemap {
		guardTag = builder.genNewBindTag()
	}
	var legacyDirectGenMatch *Expr
	condIdxScan := 0
	for _, col := range table.Cols {
		if counts[col.ColId] == 0 {
			continue
		}
		_, unconditional := alwaysNull[col.Name]
		var marker *Expr
		if unconditional {
			marker = makePlan2BoolConstExprWithType(true)
		} else {
			marker = GetColExpr(makeSimplePlan2Type(types.T_bool), guardTag, int32(len(table.Cols)+condIdxScan))
			condIdxScan++
		}
		if col.GeneratedCol != nil {
			if legacyDirectGenMatch == nil {
				legacyDirectGenMatch = marker
			} else if legacyDirectGenMatch, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*Expr{legacyDirectGenMatch, marker}); err != nil {
				return err
			}
		}
	}
	if legacyDirectGenMatch != nil {
		if preRemap {
			mergedSinkID := appendSinkNodeWithTag(builder, bindCtx, input, inputTag)
			if builder.preserveSinkProjection == nil {
				builder.preserveSinkProjection = make(map[int32]struct{})
			}
			builder.preserveSinkProjection[mergedSinkID] = struct{}{}
			mergedStep := builder.appendStep(mergedSinkID)
			inputTag = builder.genNewBindTag()
			input = builder.appendTaggedSinkScan(bindCtx, mergedStep, inputTag)
			if builder.preserveScanProjection == nil {
				builder.preserveScanProjection = make(map[int32]struct{})
			}
			builder.preserveScanProjection[input] = struct{}{}
			projection = getProjectionByLastNodeWithTag(builder, input, inputTag)
			if err = appendFilteredLegacyDirectGenGuard(builder, bindCtx, mergedStep, legacyDirectGenMatch, true, guardTag); err != nil {
				return err
			}
		} else {
			mergedStep := builder.appendStep(appendSinkNode(builder, bindCtx, input))
			input = appendSinkScanNode(builder, bindCtx, mergedStep)
			projection = getProjectionByLastNode(builder, input)
			if err = appendFilteredLegacyDirectGenGuard(builder, bindCtx, mergedStep, legacyDirectGenMatch, false, 0); err != nil {
				return err
			}
		}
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
				marker := GetColExpr(makeSimplePlan2Type(types.T_bool), inputTag, markerPos)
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
	var outTags []int32
	if preRemap {
		outTags = []int32{builder.genNewBindTag()}
	}
	var recomputedGenColIDs []uint64
	input, recomputedGenColIDs, _, err = appendRecomputeGeneratedColumnsProject(
		builder, bindCtx, table, input, projection, update.updateColPosMap, outTags)
	if err != nil {
		return err
	}
	if len(recomputedGenColIDs) > 0 {
		update.insertColPos = rebuildInsertColPos(table, update.updateColPosMap)
	}
	update.objRef = target.ref
	update.tableDef = CloneTableDefForPlan(table, true)
	update.rowIdPos = rowIDPos
	if preRemap {
		projTag := builder.qry.Nodes[input].BindingTags[0]
		sinkID := appendSinkNodeWithTag(builder, bindCtx, input, projTag)
		if builder.preserveSinkProjection == nil {
			builder.preserveSinkProjection = make(map[int32]struct{})
		}
		builder.preserveSinkProjection[sinkID] = struct{}{}
		update.sourceStep = builder.appendStep(sinkID)
	} else {
		update.sourceStep = builder.appendStep(appendSinkNode(builder, bindCtx, input))
	}
	update.updateColLength = len(update.updateColPosMap)
	update.isFkRecursionCall = true
	update.updatePkCol = primaryKeyUpdated(table, update.updateColPosMap)
	update.preserveUpdateSourceProjection = true
	update.fkSetNullColumns = alwaysNull
	update.fkSetNullOnly = len(recomputedGenColIDs) == 0 && legacyDirectGenMatch == nil
	update.recomputedGeneratedColIDs = recomputedGenColIDs
	return buildUpdatePlans(ctx, builder, bindCtx, update, false)
}

// collectDependentGeneratedPositions computes the transitive closure of
// generated column positions in table that depend on any position in directPos.
func collectDependentGeneratedPositions(table *TableDef, directPos []bool) ([]bool, bool) {
	changedPos := slices.Clone(directPos)
	depGen := make([]bool, len(table.Cols))
	hasDepGen := false
	for expanded := true; expanded; {
		expanded = false
		for i, col := range table.Cols {
			if depGen[i] || col == nil || col.GeneratedCol == nil || col.GeneratedCol.Expr == nil {
				continue
			}
			for _, pos := range collectRefColPos(col.GeneratedCol.Expr) {
				if pos >= 0 && int(pos) < len(table.Cols) && changedPos[pos] {
					changedPos[i], depGen[i], hasDepGen, expanded = true, true, true, true
					break
				}
			}
		}
	}
	return depGen, hasDepGen
}

// dependentGeneratedColIDs returns the ColIds of generated columns in table
// that depend directly or transitively on any ColId in changed (excluding
// columns already directly in changed).
func dependentGeneratedColIDs(table *TableDef, changed map[uint64]struct{}) []uint64 {
	if table == nil || len(changed) == 0 {
		return nil
	}
	directPos := make([]bool, len(table.Cols))
	hasGen := false
	for i, col := range table.Cols {
		if col == nil {
			continue
		}
		if col.GeneratedCol != nil {
			hasGen = true
		}
		if _, ok := changed[col.ColId]; ok {
			directPos[i] = true
		}
	}
	if !hasGen {
		return nil
	}
	depGen, hasDepGen := collectDependentGeneratedPositions(table, directPos)
	if !hasDepGen {
		return nil
	}
	var ids []uint64
	for i, col := range table.Cols {
		if col != nil && depGen[i] && !directPos[i] {
			ids = append(ids, col.ColId)
		}
	}
	return ids
}

func fkReferencesAnyColumnID(fk *plan.ForeignKeyDef, colIDs []uint64) bool {
	if fk == nil || len(colIDs) == 0 {
		return false
	}
	for _, foreignColID := range fk.ForeignCols {
		if slices.Contains(colIDs, foreignColID) {
			return true
		}
	}
	return false
}

func fkChildUsesAnyColumnID(fk *plan.ForeignKeyDef, colIDs []uint64) bool {
	if fk == nil || len(colIDs) == 0 {
		return false
	}
	for _, childColID := range fk.Cols {
		if slices.Contains(colIDs, childColID) {
			return true
		}
	}
	return false
}

// appendRecomputeGeneratedColumnsProject emits the update projection plus one
// lightweight PROJECT wave per generated dependency layer so repeated
// references along a chain (g1 -> g2 -> ... -> gk) reference prior projected
// column slots in O(1) instead of exponentially deep-copying AST subtrees.
// Columns already present in updateColPosMap are never duplicated; if a legacy
// direct-generated FK column is in updateColPosMap, legacyDirectGen is set true.
func appendRecomputeGeneratedColumnsProject(
	builder *QueryBuilder,
	bindCtx *BindContext,
	table *TableDef,
	inputNodeID int32,
	baseProj []*Expr,
	updateColPosMap map[string]int,
	finalBindingTags []int32,
) (int32, []uint64, bool, error) {
	directPos := make([]bool, len(table.Cols))
	legacyDirectGen := false
	hasGen := false
	for i, col := range table.Cols {
		if col == nil {
			continue
		}
		if col.GeneratedCol != nil {
			hasGen = true
		}
		if _, updated := updateColPosMap[col.Name]; updated {
			directPos[i] = true
			if col.GeneratedCol != nil {
				legacyDirectGen = true
			}
		}
	}
	if !hasGen || len(updateColPosMap) == 0 {
		nodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{inputNodeID},
			ProjectList: baseProj, BindingTags: finalBindingTags,
		}, bindCtx)
		return nodeID, nil, legacyDirectGen, nil
	}

	depGen, hasDepGen := collectDependentGeneratedPositions(table, directPos)
	if !hasDepGen {
		nodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{inputNodeID},
			ProjectList: baseProj, BindingTags: finalBindingTags,
		}, bindCtx)
		return nodeID, nil, legacyDirectGen, nil
	}

	// Compute acyclic dependency wave depth for each dependent generated column.
	// Cap iterations at len(table.Cols) so a corrupted cyclic definition fails
	// cleanly instead of looping forever.
	depth := make([]int, len(table.Cols))
	maxDepth := 0
	for iter := 0; iter <= len(table.Cols); iter++ {
		changed := false
		for i, col := range table.Cols {
			if !depGen[i] || col.GeneratedCol.Expr == nil {
				continue
			}
			want := 0
			for _, pos := range collectRefColPos(col.GeneratedCol.Expr) {
				if pos >= 0 && int(pos) < len(table.Cols) && depGen[pos] && depth[pos]+1 > want {
					want = depth[pos] + 1
				}
			}
			if want > depth[i] {
				depth[i], changed = want, true
				if want > maxDepth {
					maxDepth = want
				}
			}
		}
		if !changed {
			break
		}
		if iter == len(table.Cols) {
			return 0, nil, false, moerr.NewInternalErrorf(
				builder.GetContext(), "cyclic generated column dependency in table %s", table.Name)
		}
	}

	preRemap := !builder.queryCreated
	curRelPos := int32(0)
	var baseTags []int32
	if preRemap {
		curRelPos = builder.genNewBindTag()
		baseTags = []int32{curRelPos}
	}
	curNodeID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{inputNodeID},
		ProjectList: baseProj, BindingTags: baseTags,
	}, bindCtx)

	curTypes := make([]plan.Type, len(baseProj))
	for j, e := range baseProj {
		curTypes[j] = e.Typ
	}
	curSlotPos := make([]int, len(table.Cols))
	for i, col := range table.Cols {
		if pos, updated := updateColPosMap[col.Name]; updated {
			curSlotPos[i] = pos
		} else {
			curSlotPos[i] = i
		}
	}

	var recomputedIDs []uint64
	for d := 0; d <= maxDepth; d++ {
		waveProj := make([]*Expr, len(curTypes))
		for j, typ := range curTypes {
			waveProj[j] = GetColExpr(typ, curRelPos, int32(j))
		}
		inputs := make([]*Expr, len(table.Cols))
		for k := range table.Cols {
			slot := curSlotPos[k]
			inputs[k] = GetColExpr(curTypes[slot], curRelPos, int32(slot))
		}
		for i, col := range table.Cols {
			if !depGen[i] || depth[i] != d {
				continue
			}
			genExpr, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(col.GeneratedCol.Expr), false)
			if err != nil {
				return 0, nil, false, err
			}
			genExpr = substituteColRefsInExpr(genExpr, inputs, 0)
			genExpr, err = makePlan2CastExpr(builder.GetContext(), genExpr, col.Typ)
			if err != nil {
				return 0, nil, false, err
			}
			if existingPos, already := updateColPosMap[col.Name]; already {
				waveProj[existingPos] = genExpr
				curTypes[existingPos] = genExpr.Typ
				curSlotPos[i] = existingPos
			} else {
				pos := len(waveProj)
				waveProj = append(waveProj, genExpr)
				curTypes = append(curTypes, genExpr.Typ)
				updateColPosMap[col.Name] = pos
				curSlotPos[i] = pos
			}
			recomputedIDs = append(recomputedIDs, col.ColId)
		}
		var waveTags []int32
		if d == maxDepth {
			waveTags = finalBindingTags
		} else if preRemap {
			curRelPos = builder.genNewBindTag()
			waveTags = []int32{curRelPos}
		} else {
			curRelPos = 0
		}
		curNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{curNodeID},
			ProjectList: waveProj, BindingTags: waveTags,
		}, bindCtx)
	}
	return curNodeID, recomputedIDs, legacyDirectGen, nil
}

func rebuildInsertColPos(table *TableDef, updateColPosMap map[string]int) []int {
	insertColPos := make([]int, 0, len(table.Cols))
	for i, col := range table.Cols {
		if col.Name == catalog.Row_ID || col.Name == catalog.CPrimaryKeyColName {
			continue
		}
		if pos, ok := updateColPosMap[col.Name]; ok {
			insertColPos = append(insertColPos, pos)
		} else {
			insertColPos = append(insertColPos, i)
		}
	}
	return insertColPos
}

type replaceDeleteSource struct {
	step     int32
	rowIDPos int32
}

type recursiveUpdateSource struct {
	deleteStep     int32
	deleteRowIDPos int32
	insertStep     int32
	insertTable    *TableDef
}

type replaceTargetInfo struct {
	tblID       uint64
	oldStep     int32
	oldRowIDPos int32
	newStep     int32
	newColPos   map[string]int32
}

func (builder *QueryBuilder) recordLogicalDeleteStep(tableID uint64, step int32, rowIDPos int32) {
	if rowIDPos < 0 {
		return
	}
	if builder.logicalDeleteSteps == nil {
		builder.logicalDeleteSteps = make(map[uint64][]replaceDeleteSource)
	}
	for _, existing := range builder.logicalDeleteSteps[tableID] {
		if existing.step == step && existing.rowIDPos == rowIDPos {
			return
		}
	}
	builder.logicalDeleteSteps[tableID] = append(builder.logicalDeleteSteps[tableID], replaceDeleteSource{
		step: step, rowIDPos: rowIDPos,
	})
}

func (builder *QueryBuilder) recordRecursiveUpdateStep(tableID uint64, src recursiveUpdateSource) {
	if builder.recursiveUpdateSteps == nil {
		builder.recursiveUpdateSteps = make(map[uint64][]recursiveUpdateSource)
	}
	builder.recursiveUpdateSteps[tableID] = append(builder.recursiveUpdateSteps[tableID], src)
}

func (builder *QueryBuilder) flushDeferredGeneratedFkGuards(replaceTarget *replaceTargetInfo) error {
	guards := builder.deferredGeneratedFkGuards
	builder.deferredGeneratedFkGuards = nil
	for _, fn := range guards {
		if err := fn(replaceTarget); err != nil {
			return err
		}
	}
	return nil
}

// appendFilteredLegacyDirectGenGuard rejects only rows in sourceStep whose
// matchExpr evaluates to true (matching a legacy direct-generated SET NULL FK),
// allowing rows that only matched ordinary FKs to succeed cleanly.
func appendFilteredLegacyDirectGenGuard(
	builder *QueryBuilder, bindCtx *BindContext, sourceStep int32,
	matchExpr *Expr, preRemap bool, scanTag int32,
) error {
	var scanID int32
	if preRemap && scanTag != 0 {
		scanID = builder.appendTaggedSinkScan(bindCtx, sourceStep, scanTag)
	} else {
		scanID = appendSinkScanNode(builder, bindCtx, sourceStep)
	}
	if preRemap {
		if builder.preserveScanProjection == nil {
			builder.preserveScanProjection = make(map[int32]struct{})
		}
		if builder.positionalSinkScans == nil {
			builder.positionalSinkScans = make(map[int32]struct{})
		}
		builder.preserveScanProjection[scanID] = struct{}{}
		if scanTag == 0 {
			builder.positionalSinkScans[scanID] = struct{}{}
		}
	}
	filteredID := scanID
	if matchExpr != nil {
		var filterProj []*Expr
		if !preRemap {
			filterProj = getProjectionByLastNode(builder, scanID)
		}
		filteredID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_FILTER, Children: []int32{scanID},
			FilterList: []*Expr{matchExpr}, ProjectList: filterProj,
		}, bindCtx)
	}
	msg := "cannot apply foreign key SET NULL to legacy generated column; drop and recreate the foreign key"
	if preRemap {
		assertExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
			makePlan2BoolConstExprWithType(false),
			makePlan2StringConstExprWithType(msg),
			makePlan2StringConstExprWithType("unsupported_dml"),
		})
		if err != nil {
			return err
		}
		builder.appendStep(builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{filteredID},
			ProjectList: []*Expr{assertExpr}, BindingTags: []int32{builder.genNewBindTag()},
		}, bindCtx))
		return nil
	}
	proj := getProjectionByLastNode(builder, filteredID)
	col0 := GetColExpr(proj[0].Typ, 0, 0)
	empty, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isempty", []*Expr{col0})
	if err != nil {
		return err
	}
	assertExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
		empty, makePlan2StringConstExprWithType(msg), makePlan2StringConstExprWithType("unsupported_dml"),
	})
	if err != nil {
		return err
	}
	builder.appendStep(builder.appendNode(&plan.Node{
		NodeType: plan.Node_FILTER, Children: []int32{filteredID}, FilterList: []*Expr{assertExpr},
		ProjectList: proj, IsEnd: true,
	}, bindCtx))
	return nil
}

func appendLegacyDirectGenSetNullGuard(
	builder *QueryBuilder, bindCtx *BindContext, sourceStep int32, _ *TableDef,
) error {
	return appendFilteredLegacyDirectGenGuard(builder, bindCtx, sourceStep, nil, !builder.queryCreated, 0)
}

// buildGeneratedFkSharedLockTarget mirrors bind_insert.go's parent-key shared
// lock resolution (PK, unique index, or non-unique prefix LockTable fallback)
// so a concurrent DELETE of the referenced parent blocks on our shared lock.
func fkPartsEqual(parts, names []string) bool {
	if len(parts) != len(names) {
		return false
	}
	for i := range parts {
		if !strings.EqualFold(catalog.ResolveAlias(parts[i]), names[i]) {
			return false
		}
	}
	return true
}

func buildGeneratedFkSharedLockTarget(
	builder *QueryBuilder, bindCtx *BindContext,
	parentObjRef *ObjectRef, parentTableDef *TableDef, fk *plan.ForeignKeyDef,
	colByID map[uint64]*ColDef, posByID map[uint64]int32, leftRelPos int32, isSelfRef bool,
) (*plan.Expr, *TableDef, *ObjectRef, plan.Type, bool, bool, error) {
	parentColByID := make(map[uint64]*ColDef, len(parentTableDef.Cols))
	for _, col := range parentTableDef.Cols {
		parentColByID[col.ColId] = col
	}
	referencedNames := make([]string, len(fk.ForeignCols))
	childExprs := make([]*plan.Expr, len(fk.Cols))
	mixedEndpointLock := false
	for i, childColID := range fk.Cols {
		cCol, pCol := colByID[childColID], parentColByID[fk.ForeignCols[i]]
		if cCol == nil || pCol == nil {
			return nil, nil, nil, plan.Type{}, false, false, moerr.NewInternalErrorf(
				builder.GetContext(), "missing foreign-key column for %s", fk.Name)
		}
		if !isSelfRef && !foreignKeyTimeTypesCanMatch(cCol.Typ, pCol.Typ) {
			return nil, nil, nil, plan.Type{}, false, false, nil
		}
		referencedNames[i] = pCol.Name
		cExpr := GetColExpr(cCol.Typ, leftRelPos, posByID[childColID])
		cExpr.GetCol().Name = cCol.Name
		var useTableLock bool
		castExpr, useTableLock, err := makeForeignKeyLockExpr(builder.GetContext(), cExpr, pCol.Typ, pCol.Name)
		mixedEndpointLock = mixedEndpointLock || useTableLock
		if err != nil {
			return nil, nil, nil, plan.Type{}, false, false, err
		}
		childExprs[i] = castExpr
	}
	var lockExpr *plan.Expr
	var lockTableDef *TableDef
	var lockObjRef *ObjectRef
	lockTable := false
	var pkeyNames []string
	if parentTableDef.Pkey != nil {
		pkeyNames = parentTableDef.Pkey.Names
		if len(pkeyNames) == 0 && parentTableDef.Pkey.PkeyColName != "" {
			pkeyNames = []string{parentTableDef.Pkey.PkeyColName}
		}
	}
	var err error
	if mixedEndpointLock {
		lockTableDef, lockObjRef = parentTableDef, parentObjRef
		lockExpr = childExprs[0]
		lockTable = true
	} else if fkPartsEqual(pkeyNames, referencedNames) {
		lockTableDef, lockObjRef = parentTableDef, parentObjRef
		if len(childExprs) == 1 {
			lockExpr = childExprs[0]
		} else if lockExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", childExprs); err != nil {
			return nil, nil, nil, plan.Type{}, false, false, err
		}
	} else {
		if err = validateTableIndexDefinitions(parentTableDef); err != nil {
			return nil, nil, nil, plan.Type{}, false, false, err
		}
		var matchedIndex *plan.IndexDef
		for _, idxDef := range parentTableDef.Indexes {
			if idxDef.Unique && fkPartsEqual(idxDef.Parts, referencedNames) {
				matchedIndex = idxDef
				break
			}
		}
		if matchedIndex == nil {
			lockTableDef, lockObjRef, lockExpr, lockTable = parentTableDef, parentObjRef, childExprs[0], true
		} else {
			lockObjRef, lockTableDef, err = builder.compCtx.ResolveIndexTableByRef(
				parentObjRef, matchedIndex.IndexTableName, bindCtx.snapshot, nil)
			if err != nil {
				return nil, nil, nil, plan.Type{}, false, false, err
			}
			if lockObjRef == nil || lockTableDef == nil || lockTableDef.Pkey == nil {
				return nil, nil, nil, plan.Type{}, false, false, moerr.NewInternalErrorf(
					builder.GetContext(), "foreign-key index table %s metadata not found", matchedIndex.IndexTableName)
			}
			prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(matchedIndex.IndexAlgoParams)
			if err != nil {
				return nil, nil, nil, plan.Type{}, false, false, err
			}
			keyParts := make([]*plan.Expr, len(childExprs))
			for i, expr := range childExprs {
				if keyParts[i], err = builder.makeIndexPartExprFromInputExpr(expr, referencedNames[i], prefixLengths); err != nil {
					return nil, nil, nil, plan.Type{}, false, false, err
				}
			}
			if indexTableStoresSerializedKey(matchedIndex) || matchedIndex.KeyFormat == collation.KeyFormatV1 {
				if lockExpr, err = bindIndexKeyExpr(builder.GetContext(), matchedIndex, keyParts); err != nil {
					return nil, nil, nil, plan.Type{}, false, false, err
				}
			} else {
				lockExpr = keyParts[0]
			}
		}
	}
	lockPkPos, lockTyp := getPkPos(lockTableDef, false)
	if lockPkPos < 0 {
		return nil, nil, nil, plan.Type{}, false, false, moerr.NewInternalErrorf(
			builder.GetContext(), "foreign-key lock table %s has no primary key", lockTableDef.Name)
	}
	return lockExpr, lockTableDef, lockObjRef, lockTyp, lockTable, true, nil
}

// buildPostStatementKeySet builds the exact post-statement key tuple stream
// for targetTableDef projected onto keyColIDs:
// (TABLE_SCAN(target) - explicit/cascade deletes - old replaced/recursively updated rows)
// UNION ALL [optional selfRefPostImage] UNION ALL newRecursiveUpdateRows [UNION ALL replaceTargetNewRows].
func buildPostStatementKeySet(
	builder *QueryBuilder, bindCtx *BindContext,
	targetObjRef *ObjectRef, targetTableDef *TableDef, keyColIDs []uint64,
	replaceTarget *replaceTargetInfo, preRemap bool,
	selfRefSourceStep int32, selfRefUpdateColPosMap map[string]int,
) (int32, int32, error) {
	posByID := make(map[uint64]int32, len(targetTableDef.Cols))
	colByID := make(map[uint64]*ColDef, len(targetTableDef.Cols))
	nameIdxMap := make(map[string]int32, len(targetTableDef.Cols))
	for i, col := range targetTableDef.Cols {
		posByID[col.ColId] = int32(i)
		colByID[col.ColId] = col
		nameIdxMap[col.Name] = int32(i)
	}

	scanRelPos := int32(0)
	var scanBindingTags []int32
	var scanProject []*Expr
	if preRemap {
		scanRelPos = builder.genNewBindTag()
		scanBindingTags = []int32{scanRelPos}
	} else {
		scanProject = make([]*Expr, len(targetTableDef.Cols))
		for idx, col := range targetTableDef.Cols {
			scanProject[idx] = GetColExpr(col.Typ, 0, int32(idx))
			scanProject[idx].GetCol().Name = col.Name
		}
	}
	scanNodeID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{}, ObjRef: targetObjRef,
		TableDef: CloneTableDefForPlan(targetTableDef, true), ProjectList: scanProject, BindingTags: scanBindingTags,
	}, bindCtx)
	var err error
	rowIDPos := getRowIdPos(targetTableDef)
	if rowIDPos >= 0 {
		if !preRemap && builder.deleteFKActions != nil {
			if scanNodeID, err = builder.deleteFKActions.excludeDeletedRows(builder, bindCtx, scanNodeID, 0, targetTableDef.TblId, rowIDPos, true); err != nil {
				return 0, 0, err
			}
		}
		var exclSources []replaceDeleteSource
		if preRemap {
			exclSources = append(exclSources, builder.logicalDeleteSteps[targetTableDef.TblId]...)
			if replaceTarget != nil && targetTableDef.TblId == replaceTarget.tblID && replaceTarget.oldStep >= 0 {
				exclSources = append(exclSources, replaceDeleteSource{step: replaceTarget.oldStep, rowIDPos: replaceTarget.oldRowIDPos})
			}
		}
		for _, upd := range builder.recursiveUpdateSteps[targetTableDef.TblId] {
			if upd.deleteRowIDPos >= 0 {
				exclSources = append(exclSources, replaceDeleteSource{step: upd.deleteStep, rowIDPos: upd.deleteRowIDPos})
			}
		}
		if scanNodeID, err = excludeRowIDSteps(builder, bindCtx, scanNodeID, scanRelPos, targetTableDef, rowIDPos, exclSources, preRemap); err != nil {
			return 0, 0, err
		}
	}

	colTypes := make([]plan.Type, len(keyColIDs))
	colNames := make([]string, len(keyColIDs))
	baseKeyProj := make([]*Expr, len(keyColIDs))
	for i, colID := range keyColIDs {
		col := colByID[colID]
		if col == nil {
			return 0, 0, moerr.NewInternalErrorf(builder.GetContext(), "missing key column %d in table %s", colID, targetTableDef.Name)
		}
		colTypes[i] = col.Typ
		colNames[i] = col.Name
		baseKeyProj[i] = GetColExpr(col.Typ, scanRelPos, posByID[colID])
		baseKeyProj[i].GetCol().Name = col.Name
	}
	keyRelPos := int32(1)
	var baseKeyTags []int32
	if preRemap {
		keyRelPos = builder.genNewBindTag()
		baseKeyTags = []int32{keyRelPos}
	}
	keysNode := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{scanNodeID},
		ProjectList: baseKeyProj, BindingTags: baseKeyTags,
	}, bindCtx)

	appendBranch := func(branchNode, branchTag int32) {
		var outTag int32
		keysNode, outTag = appendKeyUnionAll(builder, bindCtx, keysNode, keyRelPos, branchNode, branchTag, colTypes, colNames, preRemap)
		if preRemap {
			keyRelPos = outTag
		} else {
			keyRelPos = 1
		}
	}

	if selfRefSourceStep >= 0 {
		selfScan := appendSinkScanNode(builder, bindCtx, selfRefSourceStep)
		var selfTags []int32
		var selfTag int32
		if preRemap {
			if builder.preserveScanProjection == nil {
				builder.preserveScanProjection = make(map[int32]struct{})
			}
			if builder.positionalSinkScans == nil {
				builder.positionalSinkScans = make(map[int32]struct{})
			}
			builder.preserveScanProjection[selfScan] = struct{}{}
			builder.positionalSinkScans[selfScan] = struct{}{}
			selfTag = builder.genNewBindTag()
			selfTags = []int32{selfTag}
		}
		selfProj := make([]*Expr, len(keyColIDs))
		for i, colID := range keyColIDs {
			col := colByID[colID]
			colIdx := nameIdxMap[col.Name]
			if newPos, ok := selfRefUpdateColPosMap[col.Name]; ok {
				colIdx = int32(newPos)
			}
			selfProj[i] = GetColExpr(col.Typ, 0, colIdx)
			selfProj[i].GetCol().Name = col.Name
		}
		appendBranch(builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{selfScan},
			ProjectList: selfProj, BindingTags: selfTags,
		}, bindCtx), selfTag)
	}

	for _, upd := range builder.recursiveUpdateSteps[targetTableDef.TblId] {
		if selfRefSourceStep >= 0 && upd.deleteStep == selfRefSourceStep {
			continue
		}
		updPosByID := make(map[uint64]int32, len(upd.insertTable.Cols))
		for idx, col := range upd.insertTable.Cols {
			updPosByID[col.ColId] = int32(idx)
		}
		updScan := appendSinkScanNode(builder, bindCtx, upd.insertStep)
		var updTags []int32
		var updTag int32
		if preRemap {
			if builder.preserveScanProjection == nil {
				builder.preserveScanProjection = make(map[int32]struct{})
			}
			if builder.positionalSinkScans == nil {
				builder.positionalSinkScans = make(map[int32]struct{})
			}
			builder.preserveScanProjection[updScan] = struct{}{}
			builder.positionalSinkScans[updScan] = struct{}{}
			updTag = builder.genNewBindTag()
			updTags = []int32{updTag}
		}
		updProj := make([]*Expr, len(keyColIDs))
		for i, colID := range keyColIDs {
			col := colByID[colID]
			updProj[i] = GetColExpr(col.Typ, 0, updPosByID[colID])
			updProj[i].GetCol().Name = col.Name
		}
		appendBranch(builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{updScan},
			ProjectList: updProj, BindingTags: updTags,
		}, bindCtx), updTag)
	}

	if preRemap && replaceTarget != nil && targetTableDef.TblId == replaceTarget.tblID && replaceTarget.newStep >= 0 {
		newScan := appendSinkScanNode(builder, bindCtx, replaceTarget.newStep)
		newScanTag := builder.genNewBindTag()
		builder.qry.Nodes[newScan].BindingTags = []int32{newScanTag}
		newProj := make([]*Expr, len(keyColIDs))
		for i, colID := range keyColIDs {
			col := colByID[colID]
			newProj[i] = GetColExpr(col.Typ, newScanTag, replaceTarget.newColPos[col.Name])
			newProj[i].GetCol().Name = col.Name
		}
		newTag := builder.genNewBindTag()
		appendBranch(builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{newScan},
			ProjectList: newProj, BindingTags: []int32{newTag},
		}, bindCtx), newTag)
	}

	return keysNode, keyRelPos, nil
}

// appendRecomputedGeneratedParentFkCheck defers outgoing FK parent-existence
// verification for recomputed generated columns until all same-statement
// deletes and recursive updates are registered, acquires shared parent-key
// locks before scanning, and validates against the exact post-statement parent
// key set (surviving base rows minus logical deletes/old updated rows, unioned
// with new updated/replaced parent rows).
func appendRecomputedGeneratedParentFkCheck(
	builder *QueryBuilder, bindCtx *BindContext, objRef *ObjectRef,
	insertTable *TableDef, sourceStep int32, recomputedGenColIDs []uint64,
) error {
	enabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
	if err != nil || !enabled || len(recomputedGenColIDs) == 0 || len(insertTable.Fkeys) == 0 {
		return err
	}
	insTblCopy := CloneTableDefForPlan(insertTable, true)
	posByID := make(map[uint64]int32, len(insTblCopy.Cols))
	colByID := make(map[uint64]*ColDef, len(insTblCopy.Cols))
	for i, col := range insTblCopy.Cols {
		posByID[col.ColId] = int32(i)
		colByID[col.ColId] = col
	}
	for _, fk := range insTblCopy.Fkeys {
		if !fkChildUsesAnyColumnID(fk, recomputedGenColIDs) {
			continue
		}
		emit := func(replaceTarget *replaceTargetInfo) error {
			targetTblID := fk.ForeignTbl
			if targetTblID == 0 {
				targetTblID = insTblCopy.TblId
			}
			parentObjRef, parentTableDef, err := builder.compCtx.ResolveById(targetTblID, nil)
			if err != nil {
				return err
			}
			if parentTableDef == nil {
				return moerr.NewInternalErrorf(builder.GetContext(), "parent table %d not found", targetTblID)
			}
			isSelfRef := fk.ForeignTbl == 0 || parentTableDef.TblId == insTblCopy.TblId
			parentColByID := make(map[uint64]*ColDef, len(parentTableDef.Cols))
			for _, col := range parentTableDef.Cols {
				parentColByID[col.ColId] = col
			}
			preRemap := !builder.queryCreated
			leftNodeID := appendSinkScanNode(builder, bindCtx, sourceStep)
			leftRelPos := int32(0)
			if preRemap {
				if builder.preserveScanProjection == nil {
					builder.preserveScanProjection = make(map[int32]struct{})
				}
				if builder.positionalSinkScans == nil {
					builder.positionalSinkScans = make(map[int32]struct{})
				}
				builder.preserveScanProjection[leftNodeID] = struct{}{}
				builder.positionalSinkScans[leftNodeID] = struct{}{}
				leftRelPos = builder.genNewBindTag()
				leftNodeID = builder.appendNode(&plan.Node{
					NodeType: plan.Node_PROJECT, Children: []int32{leftNodeID},
					ProjectList: getProjectionByLastNode(builder, leftNodeID), BindingTags: []int32{leftRelPos},
				}, bindCtx)
			}
			// MATCH SIMPLE: check only rows where every column in fk.Cols is NOT NULL.
			var nonNullFilter *Expr
			for _, id := range fk.Cols {
				col := colByID[id]
				cExpr := GetColExpr(col.Typ, leftRelPos, posByID[id])
				cExpr.GetCol().Name = col.Name
				nn, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{cExpr})
				if err != nil {
					return err
				}
				if nonNullFilter == nil {
					nonNullFilter = nn
				} else if nonNullFilter, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*Expr{nonNullFilter, nn}); err != nil {
					return err
				}
			}
			var filterProj []*Expr
			if !preRemap {
				filterProj = getProjectionByLastNode(builder, leftNodeID)
			}
			leftNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_FILTER, Children: []int32{leftNodeID},
				FilterList: []*Expr{nonNullFilter}, ProjectList: filterProj,
			}, bindCtx)

			// Acquire shared parent-key lock before scanning parent rows so a
			// concurrent DELETE of the referenced parent waits for our commit.
			lockExpr, lockTblDef, lockObjRef, lockTyp, lockTable, hasLock, err := buildGeneratedFkSharedLockTarget(
				builder, bindCtx, parentObjRef, parentTableDef, fk, colByID, posByID, leftRelPos, isSelfRef)
			if err != nil {
				return err
			}
			if hasLock {
				var rowProj []*Expr
				if preRemap {
					rowProj = getProjectionByLastNodeWithTag(builder, leftNodeID, leftRelPos)
				} else {
					rowProj = getProjectionByLastNode(builder, leftNodeID)
				}
				lockProj := append(slices.Clone(rowProj), lockExpr)
				lockRelPos := int32(0)
				var lockProjTags []int32
				if preRemap {
					lockRelPos = builder.genNewBindTag()
					lockProjTags = []int32{lockRelPos}
				}
				lockInputID := builder.appendNode(&plan.Node{
					NodeType: plan.Node_PROJECT, Children: []int32{leftNodeID},
					ProjectList: lockProj, BindingTags: lockProjTags,
				}, bindCtx)
				lockTarget := &plan.LockTarget{
					TableId: lockTblDef.TblId, ObjRef: lockObjRef,
					PrimaryColIdxInBat: int32(len(lockProj) - 1), PrimaryColRelPos: lockRelPos,
					PrimaryColTyp: lockTyp, Mode: lockpb.LockMode_Shared, LockTable: lockTable,
				}
				lockNodeID := builder.appendNode(&plan.Node{
					NodeType: plan.Node_LOCK_OP, Children: []int32{lockInputID},
					TableDef: lockTblDef, LockTargets: []*plan.LockTarget{lockTarget},
				}, bindCtx)
				var postLockProj []*Expr
				var postLockTags []int32
				var postLockTag int32
				if preRemap {
					lockOut := getProjectionByLastNodeWithTag(builder, lockNodeID, lockRelPos)
					postLockProj = slices.Clone(lockOut[:len(rowProj)])
					postLockTag = builder.genNewBindTag()
					postLockTags = []int32{postLockTag}
				} else {
					lockOut := getProjectionByLastNode(builder, lockNodeID)
					postLockProj = slices.Clone(lockOut[:len(rowProj)])
				}
				lockedProjID := builder.appendNode(&plan.Node{
					NodeType: plan.Node_PROJECT, Children: []int32{lockNodeID},
					ProjectList: postLockProj, BindingTags: postLockTags,
				}, bindCtx)
				if preRemap {
					lockSinkID := appendSinkNodeWithTag(builder, bindCtx, lockedProjID, postLockTag)
					if builder.preserveSinkProjection == nil {
						builder.preserveSinkProjection = make(map[int32]struct{})
					}
					builder.preserveSinkProjection[lockSinkID] = struct{}{}
					lockStep := builder.appendStep(lockSinkID)
					leftRelPos = builder.genNewBindTag()
					leftNodeID = builder.appendTaggedSinkScan(bindCtx, lockStep, leftRelPos)
				} else {
					lockStep := builder.appendStep(appendSinkNode(builder, bindCtx, lockedProjID))
					leftNodeID = appendSinkScanNode(builder, bindCtx, lockStep)
				}
			}

			var oneLeftCol *Expr
			for _, id := range fk.Cols {
				col := colByID[id]
				cExpr := GetColExpr(col.Typ, leftRelPos, posByID[id])
				cExpr.GetCol().Name = col.Name
				oneLeftCol = cExpr
				break
			}

			validKeysNode, rightKeyRelPos, err := buildPostStatementKeySet(
				builder, bindCtx, parentObjRef, parentTableDef, fk.ForeignCols,
				replaceTarget, preRemap, -1, nil)
			if err != nil {
				return err
			}

			joinConds := make([]*Expr, len(fk.Cols))
			for i, childColID := range fk.Cols {
				cCol, pCol := colByID[childColID], parentColByID[fk.ForeignCols[i]]
				lExpr := GetColExpr(cCol.Typ, leftRelPos, posByID[childColID])
				rExpr := GetColExpr(pCol.Typ, rightKeyRelPos, int32(i))
				lExpr.GetCol().Name, rExpr.GetCol().Name = cCol.Name, pCol.Name
				if !isSelfRef && !foreignKeyTimeTypesCanMatch(cCol.Typ, pCol.Typ) {
					joinConds[i] = MakeFalseExpr()
					continue
				}
				if joinConds[i], err = bindForeignKeyEndpointEquality(builder.GetContext(), lExpr, rExpr); err != nil {
					return err
				}
			}
			joinNode := &plan.Node{
				NodeType: plan.Node_JOIN, Children: []int32{leftNodeID, validKeysNode},
				JoinType: plan.Node_ANTI, OnList: joinConds,
			}
			if !preRemap {
				joinNode.ProjectList = []*Expr{oneLeftCol}
			}
			joinID := builder.appendNode(joinNode, bindCtx)
			var isEmptyExpr *Expr
			if preRemap {
				isEmptyExpr = makePlan2BoolConstExprWithType(false)
			} else {
				colExpr := &Expr{Typ: oneLeftCol.Typ, Expr: &plan.Expr_Col{Col: &ColRef{Name: oneLeftCol.GetCol().Name}}}
				if isEmptyExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "isempty", []*Expr{colExpr}); err != nil {
					return err
				}
			}
			assertExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
				isEmptyExpr,
				makePlan2StringConstExprWithType("Cannot add or update a child row: a foreign key constraint fails"),
				makePlan2StringConstExprWithType(foreignKeyNoReferencedRowAssert),
			})
			if err != nil {
				return err
			}
			if preRemap {
				builder.appendStep(builder.appendNode(&plan.Node{
					NodeType: plan.Node_PROJECT, Children: []int32{joinID},
					ProjectList: []*Expr{assertExpr}, BindingTags: []int32{builder.genNewBindTag()},
				}, bindCtx))
				return nil
			}
			builder.appendStep(builder.appendNode(&plan.Node{
				NodeType: plan.Node_FILTER, Children: []int32{joinID}, FilterList: []*Expr{assertExpr},
				ProjectList: getProjectionByLastNode(builder, joinID), IsEnd: true,
			}, bindCtx))
			return nil
		}
		if !builder.queryCreated || builder.deleteFKActions != nil {
			builder.deferredGeneratedFkGuards = append(builder.deferredGeneratedFkGuards, emit)
		} else if err := emit(nil); err != nil {
			return err
		}
	}
	return nil
}

func excludeRowIDSteps(
	builder *QueryBuilder, bindCtx *BindContext, rightID int32, rightRelPos int32,
	tableDef *TableDef, rowIDPos int, sources []replaceDeleteSource, preRemap bool,
) (int32, error) {
	if len(sources) == 0 || rowIDPos < 0 {
		return rightID, nil
	}
	rowIDTyp := tableDef.Cols[rowIDPos].Typ
	for _, src := range sources {
		var delScan, scanTag int32
		var delTags []int32
		delRel := int32(1)
		if preRemap {
			scanTag = builder.genNewBindTag()
			delScan = builder.appendTaggedSinkScan(bindCtx, src.step, scanTag)
			if builder.preserveScanProjection == nil {
				builder.preserveScanProjection = make(map[int32]struct{})
			}
			if builder.positionalSinkScans == nil {
				builder.positionalSinkScans = make(map[int32]struct{})
			}
			builder.preserveScanProjection[delScan] = struct{}{}
			builder.positionalSinkScans[delScan] = struct{}{}
			delRel = builder.genNewBindTag()
			delTags = []int32{delRel}
		} else {
			delScan = appendSinkScanNode(builder, bindCtx, src.step)
		}
		delProj := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{delScan},
			ProjectList: []*Expr{GetColExpr(rowIDTyp, scanTag, src.rowIDPos)},
			BindingTags: delTags,
		}, bindCtx)
		eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			GetColExpr(rowIDTyp, rightRelPos, int32(rowIDPos)),
			GetColExpr(rowIDTyp, delRel, 0),
		})
		if err != nil {
			return 0, err
		}
		var antiProj []*Expr
		if !preRemap {
			antiProj = getProjectionByLastNode(builder, rightID)
		}
		rightID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI,
			Children: []int32{rightID, delProj}, OnList: []*Expr{eq}, ProjectList: antiProj,
		}, bindCtx)
	}
	return rightID, nil
}

// appendGeneratedFkRuntimeGuard emits a runtime-only delta guard for a legacy
// catalog FK referencing a recomputed generated column, supporting both
// post-remap DELETE and pre-remap REPLACE plans against the exact
// post-statement child key set (surviving rows minus logical deletes / old
// replaced or recursively updated rows, unioned with self-ref post-update
// rows, recursively updated new rows, and REPLACE target new rows).
func appendGeneratedFkRuntimeGuard(
	builder *QueryBuilder, bindCtx *BindContext, parentSourceStep int32,
	childObjRef *ObjectRef, childTableDef *TableDef, fk *plan.ForeignKeyDef,
	nameIdxMap map[string]int32, nameTypMap map[string]*plan.Type,
	_ map[string]int32, childTypMap map[string]*plan.Type,
	idNameMap map[uint64]string, childId2name map[uint64]string,
	updateRefColumn map[string]int32,
	errMsg, assertErrType string, replaceTarget *replaceTargetInfo,
	isSelfRef bool, parentUpdateColPosMap map[string]int,
) error {
	parentNodeID := appendSinkScanNode(builder, bindCtx, parentSourceStep)
	preRemap := !builder.queryCreated
	parentRelPos := int32(0)
	if preRemap {
		if builder.preserveScanProjection == nil {
			builder.preserveScanProjection = make(map[int32]struct{})
		}
		if builder.positionalSinkScans == nil {
			builder.positionalSinkScans = make(map[int32]struct{})
		}
		builder.preserveScanProjection[parentNodeID] = struct{}{}
		builder.positionalSinkScans[parentNodeID] = struct{}{}
		parentRelPos = builder.genNewBindTag()
		parentNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{parentNodeID},
			ProjectList: getProjectionByLastNode(builder, parentNodeID), BindingTags: []int32{parentRelPos},
		}, bindCtx)
	}

	var deltaFilter *Expr
	for name, newIdx := range updateRefColumn {
		oldCol := GetColExpr(*nameTypMap[name], parentRelPos, nameIdxMap[name])
		newCol := GetColExpr(*nameTypMap[name], parentRelPos, newIdx)
		oldCol.GetCol().Name, newCol.GetCol().Name = name, name
		eqExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*Expr{oldCol, newCol})
		if err != nil {
			return err
		}
		neqExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{eqExpr})
		if err != nil {
			return err
		}
		if deltaFilter == nil {
			deltaFilter = neqExpr
		} else if deltaFilter, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*Expr{deltaFilter, neqExpr}); err != nil {
			return err
		}
	}
	if deltaFilter != nil {
		var filterProj []*Expr
		if !preRemap {
			filterProj = getProjectionByLastNode(builder, parentNodeID)
		}
		parentNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_FILTER, Children: []int32{parentNodeID},
			FilterList: []*Expr{deltaFilter}, ProjectList: filterProj,
		}, bindCtx)
	}

	selfStep := int32(-1)
	if isSelfRef {
		selfStep = parentSourceStep
	}
	rightID, rightKeyRelPos, err := buildPostStatementKeySet(
		builder, bindCtx, childObjRef, childTableDef, fk.Cols,
		replaceTarget, preRemap, selfStep, parentUpdateColPosMap)
	if err != nil {
		return err
	}

	joinConds := make([]*Expr, len(fk.Cols))
	var oneLeftCond *Expr
	for i, childColID := range fk.Cols {
		pName, cName := idNameMap[fk.ForeignCols[i]], childId2name[childColID]
		lCol := GetColExpr(*nameTypMap[pName], parentRelPos, nameIdxMap[pName])
		rCol := GetColExpr(*childTypMap[cName], rightKeyRelPos, int32(i))
		lCol.GetCol().Name, rCol.GetCol().Name = pName, cName
		if oneLeftCond == nil {
			oneLeftCond = DeepCopyExpr(lCol)
		}
		if joinConds[i], err = bindForeignKeyEndpointEquality(builder.GetContext(), lCol, rCol); err != nil {
			return err
		}
	}

	joinNode := &plan.Node{NodeType: plan.Node_JOIN, Children: []int32{parentNodeID, rightID}, JoinType: plan.Node_SEMI, OnList: joinConds}
	if !preRemap {
		joinNode.ProjectList = []*Expr{oneLeftCond}
	}
	joinID := builder.appendNode(joinNode, bindCtx)
	var isEmptyExpr *Expr
	if preRemap {
		isEmptyExpr = makePlan2BoolConstExprWithType(false)
	} else {
		colExpr := &Expr{Typ: oneLeftCond.Typ, Expr: &plan.Expr_Col{Col: &ColRef{Name: oneLeftCond.GetCol().Name}}}
		if isEmptyExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "isempty", []*Expr{colExpr}); err != nil {
			return err
		}
	}
	assertExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
		isEmptyExpr, makePlan2StringConstExprWithType(errMsg), makePlan2StringConstExprWithType(assertErrType),
	})
	if err != nil {
		return err
	}
	if preRemap {
		builder.appendStep(builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{joinID},
			ProjectList: []*Expr{assertExpr}, BindingTags: []int32{builder.genNewBindTag()},
		}, bindCtx))
		return nil
	}
	builder.appendStep(builder.appendNode(&plan.Node{
		NodeType: plan.Node_FILTER, Children: []int32{joinID}, FilterList: []*Expr{assertExpr},
		ProjectList: getProjectionByLastNode(builder, joinID), IsEnd: true,
	}, bindCtx))
	return nil
}

// Each membership join produces at most one candidate per physical child row.
// A single join therefore needs no aggregation. At a convergence, merge the
// column markers by rowid before constructing the replacement image.
func (target *deleteSetNullTarget) mergeMatches(
	builder *QueryBuilder, bindCtx *BindContext, rowIDPos int, conditional []int, preRemap bool,
) (int32, int32, []*Expr, error) {
	cols := target.table.Cols
	if len(target.matches) == 1 {
		m := target.matches[0]
		if preRemap {
			return m.node, m.tag, cascadeTableProjection(target.table, m.tag), nil
		}
		return m.node, 0, getProjectionByLastNode(builder, m.node), nil
	}
	boolType := makeSimplePlan2Type(types.T_bool)
	colTypes := make([]plan.Type, 0, len(cols)+len(conditional))
	colNames := make([]string, 0, len(cols)+len(conditional))
	for _, col := range cols {
		colTypes = append(colTypes, col.Typ)
		colNames = append(colNames, col.Name)
	}
	for range conditional {
		colTypes = append(colTypes, boolType)
		colNames = append(colNames, "")
	}

	union, unionTag := int32(-1), int32(0)
	for _, match := range target.matches {
		node, nodeTag := match.node, match.tag
		if len(conditional) > 0 || preRemap {
			var project []*Expr
			if preRemap {
				project = cascadeTableProjection(target.table, match.tag)
			} else {
				project = getProjectionByLastNode(builder, node)
			}
			for _, i := range conditional {
				project = append(project, makePlan2BoolConstExprWithType(slices.Contains(match.columns, cols[i].ColId)))
			}
			var projTags []int32
			if preRemap {
				nodeTag = builder.genNewBindTag()
				projTags = []int32{nodeTag}
			}
			node = builder.appendNode(&plan.Node{
				NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: project, BindingTags: projTags,
			}, bindCtx)
		}
		union, unionTag = appendKeyUnionAll(builder, bindCtx, union, unionTag, node, nodeTag, colTypes, colNames, preRemap)
	}

	// All paths carry the same stored OLD values for a rowid. Keep columns
	// without a native any_value overload as additional group keys: widening
	// them would change the physical row. This also avoids rescanning the
	// child table to recover the payload for a sparse match.
	aggInRel := int32(0)
	groupOutRel := int32(0)
	aggOutRel := int32(0)
	var aggTags []int32
	if preRemap {
		aggInRel = unionTag
		groupOutRel = builder.genNewBindTag()
		aggOutRel = builder.genNewBindTag()
		aggTags = []int32{groupOutRel, aggOutRel}
	}
	groupBy := []*Expr{GetColExpr(cols[rowIDPos].Typ, aggInRel, int32(rowIDPos))}
	project := make([]*Expr, len(cols))
	project[rowIDPos] = GetColExpr(cols[rowIDPos].Typ, groupOutRel, 0)
	for i, col := range cols {
		if i != rowIDPos && !slices.Contains(function.AnyValueSupportedTypes, types.T(col.Typ.Id)) {
			project[i] = GetColExpr(col.Typ, groupOutRel, int32(len(groupBy)))
			groupBy = append(groupBy, GetColExpr(col.Typ, aggInRel, int32(i)))
		}
	}
	aggs := make([]*Expr, 0, len(cols)-len(groupBy)+len(conditional))
	for i, col := range cols {
		if project[i] != nil {
			continue
		}
		agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "any_value", []*Expr{GetColExpr(col.Typ, aggInRel, int32(i))})
		if err != nil {
			return 0, 0, nil, err
		}
		aggPos := int32(len(aggs))
		if !preRemap {
			aggPos = int32(len(groupBy) + len(aggs))
		}
		project[i] = GetColExpr(agg.Typ, aggOutRel, aggPos)
		aggs = append(aggs, agg)
	}
	for i := range conditional {
		agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "max", []*Expr{GetColExpr(boolType, aggInRel, int32(len(cols)+i))})
		if err != nil {
			return 0, 0, nil, err
		}
		aggPos := int32(len(aggs))
		if !preRemap {
			aggPos = int32(len(groupBy) + len(aggs))
		}
		project = append(project, GetColExpr(agg.Typ, aggOutRel, aggPos))
		aggs = append(aggs, agg)
	}
	group := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{union}, SpillMem: builder.aggSpillMem,
		GroupBy: groupBy, AggList: aggs, BindingTags: aggTags,
	}, bindCtx)
	var outTag int32
	var outTags []int32
	if preRemap {
		outTag = builder.genNewBindTag()
		outTags = []int32{outTag}
	}
	node := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{group}, ProjectList: project, BindingTags: outTags,
	}, bindCtx)
	if preRemap {
		return node, outTag, getProjectionByLastNodeWithTag(builder, node, outTag), nil
	}
	return node, 0, getProjectionByLastNode(builder, node), nil
}
