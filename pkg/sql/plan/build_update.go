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
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// isSyncMaintainedIrregularIndex reports whether idxDef is an irregular (full-text / vector)
// index that is maintained SYNCHRONOUSLY — inline in the DML rather than asynchronously via CDC.
// Such an index keys its hidden table(s) by the source primary key, so an in-place primary-key
// change would strand those entries and go stale (#25617). Routed through the plugin registry so
// no per-algo list is hardcoded here: an always-async algorithm (HNSW/CAGRA/IVFPQ) is never
// synchronous; otherwise async-ness comes from the index's `async` param (IVFFLAT/FULLTEXT are
// synchronous by default).
func isSyncMaintainedIrregularIndex(idxDef *plan.IndexDef) bool {
	if catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) {
		return false
	}
	p, ok := indexplugin.Get(catalog.ToLower(idxDef.IndexAlgo))
	if !ok {
		return false
	}
	if p.Catalog().SyncDescriptor().AlwaysAsync {
		return false
	}
	async, _ := catalog.IndexParamAsync(idxDef.IndexAlgoParams)
	return !async
}

func buildTableUpdate(stmt *tree.Update, ctx CompilerContext, isPrepareStmt bool) (p *Plan, err error) {
	return buildTableUpdateWithViewCtx(stmt, ctx, isPrepareStmt, nil)
}

func buildTableUpdateWithViewCtx(stmt *tree.Update, ctx CompilerContext, isPrepareStmt bool, viewCtx *viewDMLPlanContext) (p *Plan, err error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildUpdateHistogram.Observe(time.Since(start).Seconds())
	}()
	tblInfo, err := getUpdateTableInfo(ctx, stmt)
	if err != nil {
		return nil, err
	}
	targetAliases := make([]string, len(tblInfo.tableDefs))
	for alias, idx := range tblInfo.alias {
		targetAliases[idx] = alias
	}
	if err = validateUpdateTargetSubqueries(ctx, stmt, tblInfo.objRef, tblInfo.tableDefs, targetAliases); err != nil {
		return nil, err
	}

	// A synchronously-maintained FULLTEXT/IVF index keys its hidden table(s) by the source
	// primary key but is updated inline; an UPDATE that changes a primary key column would
	// leave those entries stranded at the old key, so the index goes stale / exposes dead rows
	// (#25617). HNSW and async IVF reconcile through CDC and are unaffected. Reject the PK
	// update here in the table-update path (the only path that maintains irregular indexes;
	// bindUpdate bails to it) rather than silently corrupting the index. Treat an index whose
	// async-ness cannot be determined as synchronous (fail safe).
	for i, tableDef := range tblInfo.tableDefs {
		if tableDef.Pkey == nil || len(tblInfo.updateKeys[i]) == 0 {
			continue
		}
		hasSyncIrregularIndex := false
		for _, idxDef := range tableDef.Indexes {
			if isSyncMaintainedIrregularIndex(idxDef) {
				hasSyncIrregularIndex = true
				break
			}
		}
		if !hasSyncIrregularIndex {
			continue
		}
		for _, pkColName := range tableDef.Pkey.Names {
			if _, ok := tblInfo.updateKeys[i][pkColName]; ok {
				return nil, moerr.NewUnsupportedDML(ctx.GetContext(), "update primary key on a table with a synchronous full-text/vector index")
			}
		}
	}

	// new logic
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	builder.viewDMLCtx = viewCtx
	builder.legacyDMLSource = true
	builder.roleRuleRowLocalWrite = stmt.RewriteOption != nil && len(stmt.RewriteOption.RoleRules) != 0
	queryBindCtx := NewBindContext(builder, nil)
	admit := false
	if stmt.Ignore {
		admit, err = builder.needsKeyAdmission(queryBindCtx, tblInfo.tableDefs, tblInfo.updateKeys, 1)
		if err != nil {
			return nil, err
		}
	}
	if hasRepeatedUpdateTarget(tblInfo) || admit && (tblInfo.needAggFilter || len(tblInfo.tableDefs) > 1) {
		rp, rpErr := buildRepeatedUpdatePlan(stmt, ctx, builder, queryBindCtx, tblInfo)
		if rpErr != nil {
			return nil, rpErr
		}
		applyViewDMLPlanMetadata(ctx, queryBindCtx, rp.GetQuery(), viewCtx, isPrepareStmt)
		return rp, nil
	}
	lastNodeId, updatePlanCtxs, err := selectUpdateTables(builder, queryBindCtx, stmt, tblInfo, nil)
	if err != nil {
		return nil, err
	}
	if admit {
		// Keep the old image intact. An implicit ON UPDATE is a proposal too.
		up := updatePlanCtxs[0]
		input := builder.qry.Nodes[lastNodeId]
		for _, col := range up.tableDef.Cols {
			if _, ok := up.updateColPosMap[col.Name]; ok || col.OnUpdate == nil || col.OnUpdate.Expr == nil {
				continue
			}
			expr := DeepCopyExpr(col.OnUpdate.Expr)
			if err = replaceFuncId(builder.GetContext(), expr); err != nil {
				return nil, err
			}
			up.updateColPosMap[col.Name] = len(input.ProjectList)
			up.updateColLength++
			input.ProjectList = append(input.ProjectList, expr)
		}
	}
	err = rewriteUpdateQueryLastNode(builder, updatePlanCtxs, lastNodeId, stmt.Ignore)
	if err != nil {
		return nil, err
	}
	// A single-table UPDATE already produces one row per target. Feed that
	// projection directly into the same admission stage as joined updates.
	// Snapshot lookups can reorder it, so carry an explicit ORDER BY through.
	ordinal := -1
	if !admit {
		lastNodeId = appendGeneratedColumnsForUpdate(builder, queryBindCtx, updatePlanCtxs, lastNodeId, stmt.Ignore)
	} else if len(stmt.OrderBy) > 0 {
		input := builder.qry.Nodes[lastNodeId]
		project := getProjectionByLastNodeWithTag(builder, lastNodeId, input.BindingTags[0])
		ordinal = len(project)
		window, seq, e := builder.numberDMLRows(queryBindCtx, lastNodeId)
		if e != nil {
			return nil, e
		}
		lastNodeId = builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{window},
			BindingTags: []int32{builder.genNewBindTag()}, ProjectList: append(project, seq),
		}, queryBindCtx)
	}
	if stmt.From != nil && len(stmt.From.Tables) > 0 && tblInfo.needAggFilter {
		partitionCols := fallbackUpdateFromDedupPartitionCols(updatePlanCtxs)
		// A single target needs one match per row ID. Multiple targets
		// deduplicate independently after their projections split.
		if len(partitionCols) == 1 {
			lastNode := builder.qry.Nodes[lastNodeId]
			lastNodeId, _, _, err = builder.appendRowNumberDedupNode(
				queryBindCtx, lastNodeId, lastNode, lastNode.BindingTags[0], partitionCols)
			if err != nil {
				return nil, err
			}
			for _, updatePlanCtx := range updatePlanCtxs {
				updatePlanCtx.dedupByRowNumber = true
			}
		}
	}

	sourceStep := builder.appendStep(lastNodeId)
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	if builder.viewDMLCtx != nil {
		builder.viewDMLCtx.sourceEndNodeID = int32(len(builder.qry.Nodes))
	}

	// if len(updatePlanCtxs) == 1 && updatePlanCtxs[0].updatePkCol {
	// 	pkFilterExpr := getPkFilterExpr(builder, lastNodeId, updatePlanCtxs[0], tblInfo.tableDefs[0])
	// 	updatePlanCtxs[0].pkFilterExprs = pkFilterExpr
	// }

	builder.qry.Steps = append(builder.qry.Steps[:sourceStep], builder.qry.Steps[sourceStep+1:]...)

	// append sink node
	lastNodeId = appendSinkNode(builder, queryBindCtx, lastNodeId)
	sourceStep = builder.appendStep(lastNodeId)

	beginIdx := 0
	checkMode := assertUpdateCheck
	countChanges := shouldCountClientUpdateChanges(ctx, tblInfo.objRef)
	if admit {
		up := updatePlanCtxs[0]
		values := slices.Sorted(maps.Values(up.updateColPosMap))
		sourceStep, err = appendRepeatedImages(builder, NewBindContext(builder, nil), sourceStep, updatePlanCtxs,
			[]int{up.rowIdPos}, [][]int{values}, stmt.Ignore, countChanges, ordinal)
		if err != nil {
			return nil, err
		}
		up.uniqueKeysAdmitted = true
		// needsKeyAdmission excludes changes on both sides of every FK.
		// Rechecking an untouched reference could reject a legacy orphan.
		up.skipForeignKeyChecks = true
		checkMode = skipUpdateCheck
	} else if stmt.Ignore {
		checkMode = filterUpdateCheck
	}
	var detectSqls []string
	for i, tableDef := range tblInfo.tableDefs {
		upPlanCtx := updatePlanCtxs[i]
		upPlanCtx.beginIdx = beginIdx
		upPlanCtx.sourceStep = sourceStep
		upPlanCtx.checkMode = checkMode
		upPlanCtx.countChanges = countChanges

		updateBindCtx := NewBindContext(builder, nil)
		beginIdx = beginIdx + upPlanCtx.updateColLength + len(tableDef.Cols)
		allAsyncSources := false
		if len(tblInfo.tableDefs) > 1 && len(tableDef.Indexes) > 0 {
			for j, other := range tblInfo.tableDefs {
				if i != j && other.TblId == tableDef.TblId && len(tblInfo.updateKeys[j]) > 0 {
					allAsyncSources = true
					break
				}
			}
		}
		err = buildUpdatePlans(ctx, builder, updateBindCtx, upPlanCtx, false, allAsyncSources)
		if err != nil {
			return nil, err
		}
		putDmlPlanCtx(upPlanCtx)
		if admit {
			continue
		}
		sqls, err := genSqlsForCheckFKSelfRefer(ctx.GetContext(),
			tblInfo.objRef[i].SchemaName, tableDef.Name, tableDef.Cols, tableDef.Fkeys)
		if err != nil {
			return nil, err
		}
		detectSqls = append(detectSqls, sqls...)
	}
	if err != nil {
		return nil, err
	}
	query.DetectSqls = detectSqls
	reduceSinkSinkScanNodes(query)
	builder.tempOptimizeForDML()
	reCheckifNeedLockWholeTable(builder)
	query.StmtType = plan.Query_UPDATE
	applyViewDMLPlanMetadata(ctx, queryBindCtx, query, viewCtx, isPrepareStmt)
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

// Legacy joined UPDATE needs row admission even for a single changed
// constraint. The regular planner already handles one key on its own.
func (builder *QueryBuilder) needsKeyAdmission(bindCtx *BindContext, tables []*plan.TableDef, changes []map[string]tree.Expr, minimum int) (bool, error) {
	needed := false
	for i, t := range tables {
		if len(changes[i]) == 0 {
			continue
		}
		// Keep FK actions, partition routing and generated auto-increment
		// values with their existing writers. These require more than row filtering.
		if t.Partition != nil {
			return false, nil
		}
		names := slices.Collect(maps.Keys(changes[i]))
		for _, c := range t.Cols {
			if _, ok := changes[i][c.Name]; ok && c.Typ.AutoIncr {
				return false, nil
			}
			if c.OnUpdate != nil && c.OnUpdate.Expr != nil {
				names = append(names, c.Name)
			}
		}
		affected := odkuAffectedColumns(t, names)
		changed := func(parts []string) bool {
			for _, part := range parts {
				if affected[catalog.ResolveAlias(part)] {
					return true
				}
			}
			return false
		}
		n := 0
		if t.Pkey != nil && changed(t.Pkey.Names) {
			n++
		}
		for _, idx := range t.Indexes {
			if idx.Unique && changed(idx.Parts) {
				n++
			}
		}
		if n < minimum && len(tables) == 1 {
			return false, nil
		}
		dependent, err := builder.changesForeignKey(bindCtx, t, func(name string) bool { return affected[name] })
		if err != nil || dependent {
			return false, err
		}
		needed = needed || n >= minimum
	}
	return needed, nil
}

// hasRepeatedUpdateTarget is called after generated-column DEFAULT assignments
// and aliases without writable columns have been removed from the target list.
func hasRepeatedUpdateTarget(info *dmlTableInfo) bool {
	if len(info.tableDefs) < 2 {
		return false
	}
	seen := make(map[uint64]struct{}, len(info.tableDefs))
	for _, table := range info.tableDefs {
		if _, exists := seen[table.TblId]; exists {
			return true
		}
		seen[table.TblId] = struct{}{}
	}
	return false
}

func isDefaultValExpr(e *Expr) bool {
	if ce, ok := e.Expr.(*plan.Expr_Lit); ok {
		_, isDefVal := ce.Lit.Value.(*plan.Literal_Defaultval)
		return isDefVal
	}
	return false
}

func rewriteUpdateQueryLastNode(builder *QueryBuilder, planCtxs []*dmlPlanCtx, lastNodeId int32, isIgnore bool) error {
	var err error

	lastNode := builder.qry.Nodes[lastNodeId]

	idx := 0
	for _, planCtx := range planCtxs {
		tableDef := planCtx.tableDef

		for colIdx, col := range tableDef.Cols {
			if offset, ok := planCtx.updateColPosMap[col.Name]; ok {
				pos := idx + offset
				posExpr := lastNode.ProjectList[pos]
				if isDefaultValExpr(posExpr) { // set col = default
					lastNode.ProjectList[pos], err = updateDefault(builder.GetContext(), col, isIgnore)
					if err != nil {
						return err
					}
					posExpr = lastNode.ProjectList[pos]
				}
				err = checkNotNull(builder.GetContext(), posExpr, tableDef, col)
				if err != nil {
					return err
				}
				lastNode.ProjectList[pos], err = builder.forceProjectedAssignmentCastExpr(
					posExpr, posExpr, col.Typ, isIgnore)
				if err != nil {
					return err
				}
				oldPos := idx + colIdx
				lastNode.ProjectList[oldPos], err = normalizeUpdateStoredValue(
					builder.GetContext(), lastNode.ProjectList[oldPos], col.Typ)
				if err != nil {
					return err
				}

			} else {
				pos := idx + colIdx
				if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
					newDefExpr := DeepCopyExpr(col.OnUpdate.Expr)
					err = replaceFuncId(builder.GetContext(), newDefExpr)
					if err != nil {
						return err
					}
					lastNode.ProjectList[pos] = newDefExpr
				}

				lastNode.ProjectList[pos], err = builder.forceProjectedAssignmentCastExpr(
					lastNode.ProjectList[pos], lastNode.ProjectList[pos], col.Typ, isIgnore)
				if err != nil {
					return err
				}
			}
		}
		idx += planCtx.updateColLength + len(tableDef.Cols)
	}
	return nil
}

func appendGeneratedColumnsForUpdate(
	builder *QueryBuilder,
	bindCtx *BindContext,
	planCtxs []*dmlPlanCtx,
	lastNodeId int32,
	isIgnore bool,
) int32 {
	// The child PROJECT evaluates assignments. This projection only reads the
	// resulting slots when the optimizer cannot safely inline its expressions.
	// Keep the existing compact layout for inlineable deterministic expressions.
	source := builder.qry.Nodes[lastNodeId]
	materialize := slices.ContainsFunc(source.ProjectList, func(expr *Expr) bool { return !exprCanRemoveProject(expr) })
	var project []*Expr
	tableBase := int32(0)
	for _, upPlanCtx := range planCtxs {
		tableDef := upPlanCtx.tableDef
		hasGenerated := false
		for _, col := range tableDef.Cols {
			if col.GeneratedCol != nil {
				hasGenerated = true
				break
			}
		}
		if hasGenerated {
			if project == nil {
				project = source.ProjectList
				if materialize {
					project = getProjectionByLastNodeWithTag(builder, lastNodeId, 0)
				}
			}
			baseLookup := make([]*plan.Expr, len(tableDef.Cols))
			for ci, col := range tableDef.Cols {
				if newOff, ok := upPlanCtx.updateColPosMap[col.Name]; ok {
					baseLookup[ci] = project[tableBase+int32(newOff)]
				} else {
					baseLookup[ci] = project[tableBase+int32(ci)]
				}
			}
			for ci, col := range tableDef.Cols {
				if col.GeneratedCol == nil {
					continue
				}
				if _, alreadySet := upPlanCtx.updateColPosMap[col.Name]; alreadySet {
					// SET on a stored generated column was rejected earlier
					// (or dropped for SET = DEFAULT); should not happen here.
					continue
				}
				genExpr := builder.applyGeneratedColumnAssignmentCast(
					DeepCopyExpr(col.GeneratedCol.Expr),
					isIgnore,
				)
				genExpr = substituteColRefsInExpr(genExpr, baseLookup, 0)
				insertPos := int(tableBase) + len(tableDef.Cols) + upPlanCtx.updateColLength
				project = slices.Insert(project, insertPos, genExpr)
				newOffset := int32(insertPos) - tableBase
				upPlanCtx.updateColPosMap[col.Name] = int(newOffset)
				upPlanCtx.updateColLength++
				baseLookup[ci] = genExpr
			}
		}
		tableBase += int32(len(tableDef.Cols) + upPlanCtx.updateColLength)
	}
	if project == nil {
		return lastNodeId
	}
	if !materialize {
		source.ProjectList = project
		return lastNodeId
	}
	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeId},
		BindingTags: []int32{builder.genNewBindTag()},
		ProjectList: project,
	}, bindCtx)
}

// affectedGeneratedColumns returns the dependency closure in table column order.
// A generated column can only reference earlier generated columns.
func affectedGeneratedColumns(table *TableDef, names []string) ([]int, error) {
	changed := make([]bool, len(table.Cols))
	for _, name := range names {
		col, ok := table.Name2ColIndex[name]
		if !ok || col < 0 || int(col) >= len(changed) {
			return nil, moerr.NewInternalErrorNoCtx("invalid updated column for generated dependencies")
		}
		changed[col] = true
	}
	var generated []int
	for i, col := range table.Cols {
		if col.GeneratedCol == nil || col.GeneratedCol.Expr == nil {
			continue
		}
		for _, dependency := range collectRefColPos(col.GeneratedCol.Expr) {
			if dependency < 0 || int(dependency) >= len(changed) {
				return nil, moerr.NewInternalErrorNoCtx("invalid generated UPDATE dependency")
			}
			if changed[dependency] {
				generated = append(generated, i)
				changed[i] = true
				break
			}
		}
	}
	return generated, nil
}

// appendGeneratedUpdateColumn materializes one value so subsequent generated
// columns and the write can read the same result.
func appendGeneratedUpdateColumn(
	builder *QueryBuilder, bindCtx *BindContext, last int32, inputTag int32, col *ColDef, rowPositions []int, isIgnore bool,
) (int32, int) {
	input := getProjectionByLastNode(builder, last)
	if inputTag != 0 {
		for _, expr := range input {
			expr.GetCol().RelPos = inputTag
		}
	}
	value := generatedUpdateExpr(builder, col, input, rowPositions, isIgnore)
	valuePos := len(input)
	node := &Node{
		NodeType: plan.Node_PROJECT, Children: []int32{last}, ProjectList: append(input, value),
	}
	if inputTag != 0 {
		node.BindingTags = []int32{builder.genNewBindTag()}
	}
	last = builder.appendNode(node, bindCtx)
	return last, valuePos
}

func generatedUpdateExpr(builder *QueryBuilder, col *ColDef, input []*Expr, rowPositions []int, isIgnore bool) *Expr {
	lookup := make([]*Expr, len(rowPositions))
	for i, pos := range rowPositions {
		lookup[i] = input[pos]
	}
	value := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(col.GeneratedCol.Expr), isIgnore)
	return substituteColRefsInExpr(value, lookup, 0)
}

func updateRowPositions(table *TableDef, updates map[string]int) []int {
	rowPositions := make([]int, len(table.Cols))
	for i, col := range table.Cols {
		rowPositions[i] = i
		if pos, assigned := updates[col.Name]; assigned {
			rowPositions[i] = pos
		}
	}
	return rowPositions
}

// Both assignment validation and projection use the same dependency closure.
// An empty, non-nil slice records that no generated column is affected.
func (up *dmlPlanCtx) prepareFKGeneratedColumns() error {
	if up.fkGenerated != nil {
		return nil
	}
	generated, err := affectedGeneratedColumns(up.tableDef, slices.Collect(maps.Keys(up.updateColPosMap)))
	if err != nil {
		return err
	}
	if generated == nil {
		generated = []int{}
	}
	up.fkGenerated = generated
	return nil
}

// A cascade and a generated expression can change different parts of one
// key. Check that key once, after materializing the complete new row.
func appendForeignKeyUpdate(
	builder *QueryBuilder, bindCtx *BindContext, last int32, rowTag int32, update *dmlPlanCtx,
) (int32, int32, error) {
	table := update.tableDef
	hasGenerated := false
	for _, col := range table.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		hasGenerated = true
		if _, assigned := update.updateColPosMap[col.Name]; assigned {
			last, err := appendRejectedForeignKeyUpdate(builder, bindCtx, last, rowTag, update.rowIdPos,
				fmt.Sprintf("foreign key action assigning to generated column '%s'", col.Name))
			return last, rowTag, err
		}
	}
	if hasGenerated {
		if err := update.prepareFKGeneratedColumns(); err != nil {
			return -1, rowTag, err
		}
	}
	var err error
	generated := update.fkGenerated
	if len(generated) == 0 && len(update.fkRechecks) == 0 {
		return last, rowTag, nil
	}
	rowPositions := updateRowPositions(table, update.updateColPosMap)
	for _, i := range generated {
		col := table.Cols[i]
		changesPK := slices.Contains(table.Pkey.GetNames(), col.Name)
		if reason := unsupportedGeneratedKeyChange(builder, table, col, changesPK); reason != "" {
			// After this assertion, later columns and the writer can use the
			// existing value. Keep the key out of the index update assignments.
			last, err = appendUnchangedGeneratedKeyCheck(builder, bindCtx, last, rowTag, col, i, rowPositions, reason)
			if err != nil {
				return -1, rowTag, err
			}
			continue
		}
		last, rowPositions[i] = appendGeneratedUpdateColumn(builder, bindCtx, last, rowTag, col, rowPositions, false)
		if rowTag != 0 {
			rowTag = builder.qry.Nodes[last].BindingTags[0]
		}
		update.updatePkCol = update.updatePkCol || changesPK
		update.updateColPosMap[col.Name] = rowPositions[i]
		update.updateColLength++
	}
	var checked, restricted []*plan.ForeignKeyDef
	for _, fk := range table.Fkeys {
		if !slices.Contains(update.fkRechecks, fk) && !slices.ContainsFunc(generated, func(i int) bool {
			return rowPositions[i] != i && slices.Contains(fk.Cols, table.Cols[i].ColId)
		}) {
			continue
		}
		stable, err := update.canLookupParentKey(builder, bindCtx, fk)
		if err != nil {
			return -1, rowTag, err
		}
		if stable {
			checked = append(checked, fk)
		} else {
			restricted = append(restricted, fk)
		}
	}
	if len(restricted) > 0 {
		last, err = appendRestrictedFKChecks(builder, bindCtx, last, rowTag, table, restricted, rowPositions)
		if err != nil {
			return -1, rowTag, err
		}
	}
	if len(checked) == 0 {
		return last, rowTag, nil
	}
	checkedTable := *table
	checkedTable.Fkeys = checked
	return appendOutgoingFKLookup(builder, bindCtx, last, rowTag, &checkedTable, rowPositions)
}

// The shared action graph is complete before rewrites are bound. A parent
// may be rewritten without changing the referenced key. Only deletions and
// assignments to a key component (including generated ones) invalidate it.
func (up *dmlPlanCtx) canLookupParentKey(builder *QueryBuilder, bindCtx *BindContext, fk *plan.ForeignKeyDef) (bool, error) {
	root, parent := up.fkActionRoot, fk.ForeignTbl
	if root == 0 || parent == 0 || parent == root {
		return false, nil
	}
	if up.deleteActions == nil {
		return fkParentIsStable(builder, bindCtx, root, parent)
	}
	if _, deleted := builder.deleteStreams[parent]; deleted {
		return false, nil
	}
	return !up.deleteActions[parent].rewritesKey(fk.ForeignCols), nil
}

// An outgoing parent can be checked against the current snapshot only when
// this statement cannot change it. Actions flow from the sole explicit target
// to its FK descendants, so walk upstream from the prospective parent.
func fkParentIsStable(builder *QueryBuilder, bindCtx *BindContext, root, parent uint64) (bool, error) {
	pending := []uint64{parent}
	seen := make(map[uint64]struct{})
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if id == root {
			return false, nil
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		_, table, err := builder.compCtx.ResolveById(id, bindCtx.snapshot)
		if err != nil {
			return false, err
		}
		if table == nil {
			return false, nil
		}
		for _, fk := range table.Fkeys {
			if fk.ForeignTbl != 0 {
				pending = append(pending, fk.ForeignTbl)
			}
		}
	}
	return true, nil
}

// If a parent may change in this statement, the snapshot alone cannot prove a
// new reference. Retain the existing unchanged/NULL rule for those parents.
func appendRestrictedFKChecks(
	builder *QueryBuilder, bindCtx *BindContext, last int32, rowTag int32,
	table *TableDef, restricted []*plan.ForeignKeyDef, rowPositions []int,
) (int32, error) {
	projection := getProjectionByLastNodeWithTag(builder, last, rowTag)
	assertions := make([]*Expr, 0, len(restricted))
	ctx := builder.GetContext()
	for _, fk := range restricted {
		unchanged, err := outgoingFKUnchanged(ctx, table, fk, projection, rowPositions)
		if err != nil {
			return -1, err
		}
		allowed, err := nullableOrUnchangedFK(ctx, table, fk, projection, rowPositions, unchanged)
		if err != nil {
			return -1, err
		}
		assert, err := bindForeignKeyUpdateAssertion(ctx, allowed,
			fmt.Sprintf("foreign key action changing reference '%s' to a potentially modified parent key", fk.Name))
		if err != nil {
			return -1, err
		}
		assertions = append(assertions, assert)
	}
	if rowTag != 0 {
		projection = nil // column remapping builds the executable projection
	}
	return builder.appendRowBoundFilter(bindCtx, last, assertions, projection), nil
}

func nullableOrUnchangedFK(ctx context.Context, table *TableDef, fk *plan.ForeignKeyDef, projection []*Expr, rowPositions []int, unchanged *Expr) (*Expr, error) {
	nullableParts := make([]*Expr, 0, len(fk.Cols)+1)
	for i, col := range table.Cols {
		if !slices.Contains(fk.Cols, col.ColId) {
			continue
		}
		final := projection[rowPositions[i]]
		isNull, err := BindFuncExprImplByPlanExpr(ctx, "isnull", []*Expr{DeepCopyExpr(final)})
		if err != nil {
			return nil, err
		}
		nullableParts = append(nullableParts, isNull)
	}
	return combinePlanDisjunction(ctx, append(nullableParts, unchanged))
}

func outgoingFKUnchanged(ctx context.Context, table *TableDef, fk *plan.ForeignKeyDef, projection []*Expr, rowPositions []int) (*Expr, error) {
	parts := make([]*Expr, 0, len(fk.Cols))
	for i, col := range table.Cols {
		if rowPositions[i] == i || !slices.Contains(fk.Cols, col.ColId) {
			continue
		}
		// Like ordinary FK checks, use SQL equality, not the index encoding.
		equal, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{
			DeepCopyExpr(projection[i]), DeepCopyExpr(projection[rowPositions[i]]),
		})
		if err != nil {
			return nil, err
		}
		parts = append(parts, equal)
	}
	return combinePlanConjunction(ctx, parts)
}

// Use the ordinary child FK key locks and MATCH SIMPLE lookup on the final
// row. Legacy DELETE/UPDATE build actions after column remapping, so isolate
// their new tagged lookup behind a sink and remap only that subtree.
func appendOutgoingFKLookup(builder *QueryBuilder, bindCtx *BindContext, last, rowTag int32,
	table *TableDef, rowPositions []int) (int32, int32, error) {
	positional := builder.sinkColRef != nil
	lookupTag := builder.genNewBindTag()
	if positional {
		source := builder.appendStep(appendSinkNode(builder, bindCtx, last))
		last = builder.appendTaggedSinkScan(bindCtx, source, lookupTag)
	} else {
		last = builder.appendNode(&Node{
			NodeType: plan.Node_PROJECT, Children: []int32{last}, BindingTags: []int32{lookupTag},
			ProjectList: getProjectionByLastNodeWithTag(builder, last, rowTag),
		}, bindCtx)
	}
	firstLookupStep := len(builder.qry.Steps)
	projection := getProjectionByLastNodeWithTag(builder, last, lookupTag)
	last, oks, err := builder.appendChildFKChecks(bindCtx, table, last, lookupTag, func(name string) int32 {
		return int32(rowPositions[table.Name2ColIndex[name]])
	}, fkCheckCascade, projection)
	if err != nil {
		return -1, rowTag, err
	}
	ctx := builder.GetContext()
	assertions := make([]*Expr, len(oks))
	for i, ok := range oks {
		unchanged, err := outgoingFKUnchanged(ctx, table, table.Fkeys[i], projection, rowPositions)
		if err != nil {
			return -1, rowTag, err
		}
		allowed, err := BindFuncExprImplByPlanExpr(ctx, "or", []*Expr{ok, unchanged})
		if err != nil {
			return -1, rowTag, err
		}
		assertions[i], err = builder.assertParentExists(allowed)
		if err != nil {
			return -1, rowTag, err
		}
	}
	last = builder.appendRowBoundFilter(bindCtx, last, assertions, nil)
	newTag := builder.genNewBindTag()
	last = builder.appendNode(&Node{
		NodeType: plan.Node_PROJECT, Children: []int32{last}, BindingTags: []int32{newTag}, ProjectList: projection,
	}, bindCtx)
	if !positional {
		return last, newTag, nil
	}
	// Late DML optimization does not populate stats for new scan leaves.
	ReCalcNodeStats(last, builder, true, true, true)
	colRefBool := make(map[[2]int32]bool)
	sinkColRef := make(map[[2]int32]int)
	finalStep := builder.appendStep(last)
	for step := finalStep; step >= int32(firstLookupStep); step-- {
		colRefs := make(map[[2]int32]int)
		if step == finalStep {
			for i := range projection {
				colRefs[[2]int32{newTag, int32(i)}] = 1
			}
		}
		if _, err := builder.remapAllColRefs(builder.qry.Steps[step], step, colRefs, colRefBool, sinkColRef); err != nil {
			return -1, rowTag, err
		}
	}
	builder.qry.Steps = builder.qry.Steps[:finalStep]
	return last, 0, nil
}

// bindGeneratedPhysicalKeyEqual checks whether the existing encoded key can
// stay in place when this write path cannot maintain the index.
func bindGeneratedPhysicalKeyEqual(ctx context.Context, oldValue, newValue *Expr, typ *Type) (*Expr, error) {
	keys := []*Expr{oldValue, newValue}
	for i, key := range keys {
		var err error
		if isGeometryPlanType(typ) {
			// Preserve the raw WKB, including GEOMETRY32.
			keys[i], err = forceCastExpr(ctx, key, Type{Id: int32(types.T_blob)})
		} else {
			// Reuse the index encoding to preserve exact float and vector bits.
			keys[i], err = BindFuncExprImplByPlanExpr(ctx, "serial_full", []*Expr{key})
		}
		if err != nil {
			return nil, err
		}
	}
	return BindFuncExprImplByPlanExpr(ctx, "<=>", keys)
}

func appendUnchangedGeneratedKeyCheck(
	builder *QueryBuilder, bindCtx *BindContext, last int32, rowTag int32,
	col *ColDef, colIdx int, rowPositions []int, reason string,
) (int32, error) {
	projection := getProjectionByLastNodeWithTag(builder, last, rowTag)
	value := generatedUpdateExpr(builder, col, projection, rowPositions, false)
	ctx := builder.GetContext()
	unchanged, err := bindGeneratedPhysicalKeyEqual(ctx, DeepCopyExpr(projection[colIdx]), value, &col.Typ)
	if err != nil {
		return -1, err
	}
	assert, err := bindForeignKeyUpdateAssertion(ctx, unchanged, reason)
	if err != nil {
		return -1, err
	}
	if rowTag != 0 {
		projection = nil // column remapping builds the executable projection
	}
	return builder.appendRowBoundFilter(bindCtx, last, []*Expr{assert}, projection), nil
}

func unsupportedGeneratedKeyChange(builder *QueryBuilder, table *TableDef, col *ColDef, changesPK bool) string {
	// REPLACE is bound as INSERT. Its generated-key restriction
	// is independent of how the shared DELETE input is projected.
	if builder.qry.StmtType == plan.Query_INSERT {
		for _, index := range table.Indexes {
			if index.TableExist && slices.ContainsFunc(index.Parts, func(part string) bool {
				return catalog.ResolveAlias(part) == col.Name
			}) {
				return "REPLACE foreign key action changing an indexed generated column"
			}
		}
		if changesPK {
			return "REPLACE foreign key action changing a generated primary key"
		}
	}
	if changesPK && slices.ContainsFunc(table.Indexes, isSyncMaintainedIrregularIndex) {
		return "update primary key on a table with a synchronous full-text/vector index"
	}
	return ""
}

func bindForeignKeyUpdateAssertion(ctx context.Context, condition *Expr, reason string) (*Expr, error) {
	return BindFuncExprImplByPlanExpr(ctx, "assert", []*Expr{
		condition, makePlan2StringConstExprWithType(reason), makePlan2StringConstExprWithType("fk_action_not_supported"),
	})
}

// Replace the child write with an assertion over its matched rows.
func appendRejectedForeignKeyUpdate(
	builder *QueryBuilder, bindCtx *BindContext, last int32, rowTag int32, rowID int, reason string,
) (int32, error) {
	projection := getProjectionByLastNode(builder, last)
	projection[rowID].GetCol().RelPos = rowTag
	absent, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*Expr{projection[rowID]})
	if err != nil {
		return -1, err
	}
	assert, err := bindForeignKeyUpdateAssertion(builder.GetContext(), absent, reason)
	if err != nil {
		return -1, err
	}
	builder.appendStep(builder.appendRowBoundFilter(bindCtx, last, []*Expr{assert}, projection))
	return -1, nil
}

// fallbackUpdateFromDedupPartitionCols returns the projection positions used to
// dedup duplicate source matches on the fallback (buildTableUpdate) path. The
// key is each updated target table's row_id, a stable row identity, rather than
// the whole old target row: partitioning on every old column would crash on
// GEOMETRY32 (no comparator), miss dedup on float columns holding NaN
// (NaN != NaN), and wrongly merge distinct rows whose columns happen to match.
func fallbackUpdateFromDedupPartitionCols(planCtxs []*dmlPlanCtx) []int32 {
	partitionCols := make([]int32, 0)
	offset := int32(0)
	for _, planCtx := range planCtxs {
		if planCtx.updateColLength > 0 && planCtx.rowIdPos >= 0 {
			partitionCols = append(partitionCols, offset+int32(planCtx.rowIdPos))
		}
		offset += int32(len(planCtx.tableDef.Cols) + planCtx.updateColLength)
	}
	return partitionCols
}

func selectUpdateTables(builder *QueryBuilder, bindCtx *BindContext, stmt *tree.Update, tableInfo *dmlTableInfo, repeated *repeatedUpdateAssignments) (int32, []*dmlPlanCtx, error) {
	// Merge target table list with PostgreSQL-style FROM sources so that the
	// inner SELECT can resolve column references against both. tableInfo only
	// tracks targets, so FROM-clause tables remain read-only join sources.
	selectFromTables := stmt.Tables
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		joined := tree.TableExpr(stmt.Tables[0])
		for _, src := range stmt.From.Tables {
			joined = &tree.JoinTableExpr{Left: joined, Right: src, JoinType: tree.JOIN_TYPE_CROSS}
		}
		selectFromTables = tree.TableExprs{joined}
	}
	fromTables := &tree.From{
		Tables: selectFromTables,
	}
	var err error
	var selectList []tree.SelectExpr
	legacyNumericTargets := make(map[int]Type)

	var aliasList = make([]string, len(tableInfo.alias))
	for alias, i := range tableInfo.alias {
		aliasList[i] = alias
	}

	updatePlanCtxs := make([]*dmlPlanCtx, len(aliasList))
	if repeated != nil {
		repeated.source = newRepeatedUpdateSource(&plan.Node{})
		repeated.roles = make([]*repeatedUpdateRole, len(aliasList))
		repeated.positions = make(map[int]*repeatedUpdateAssignment)
	}
	for i, alias := range aliasList {
		tableDef := tableInfo.tableDefs[i]
		updateKeys := tableInfo.updateKeys[i]
		if repeated != nil {
			repeated.roles[i] = repeated.source.newRole(builder.genNewBindTag(), len(tableDef.Cols))
		}

		// append  table.* to project list
		rowIdPos := -1
		for idx, col := range tableDef.Cols {
			e := tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(col.Name, 1))
			e.StoredValue = isEnumOrSetPlanType(&col.Typ)
			selectList = append(selectList, tree.SelectExpr{
				Expr: e,
			})
			if col.Name == catalog.Row_ID {
				rowIdPos = idx
			}
		}

		// add update expr to project list
		updateColPosMap := make(map[string]int)
		offset := len(tableDef.Cols)
		updatePkCol := false
		updatePkColCount := 0
		var pkNameMap = make(map[string]struct{})
		if tableDef.Pkey != nil {
			for _, pkName := range tableDef.Pkey.Names {
				pkNameMap[pkName] = struct{}{}
			}
		}

		// Emit the update columns in a deterministic order. updateKeys is a Go
		// map, so ranging it directly appended the update exprs to the project
		// list (and recorded updateColPosMap) in random order across runs — the
		// per-target column-block half of the same nondeterministic-layout bug
		// the table-order fix in getUpdateTableInfo addresses. Sorting the column
		// names emits exactly the same set in a stable order. (Order only affects
		// layout, not correctness: downstream looks columns up by name via
		// updateColPosMap, not by position.)
		updateColNames := make([]string, 0, len(updateKeys))
		for colName := range updateKeys {
			updateColNames = append(updateColNames, colName)
		}
		sort.Strings(updateColNames)
		for _, colName := range updateColNames {
			updateKey := updateKeys[colName]
			for _, coldef := range tableDef.Cols {
				if coldef.Name == colName {
					deferSpecial := builder.isPreparedSpecialAssignmentParam(coldef.Typ, updateKey)
					if !deferSpecial && usesMySQLSpecialStorageOnAssignment(coldef.Typ) {
						legacyNumericTargets[len(selectList)] = coldef.Typ
					}
				}
			}
			if repeated != nil {
				repeated.positions[len(selectList)] = &repeatedUpdateAssignment{role: repeated.roles[i]}
			}
			selectList = append(selectList, tree.SelectExpr{
				Expr: updateKey,
			})
			updateColPosMap[colName] = offset
			if _, ok := pkNameMap[colName]; ok {
				updatePkColCount++
			}
			offset++
		}

		// we don't known if update pk if tableDef.Pkey is nil. just set true and let check pk dup work
		updatePkCol = updatePkColCount > 0

		// append  table.* to project list
		upPlanCtx := getDmlPlanCtx()
		upPlanCtx.objRef = tableInfo.objRef[i]
		upPlanCtx.tableDef = tableDef
		upPlanCtx.updateColLength = len(updateKeys)
		upPlanCtx.isMulti = tableInfo.isMulti
		upPlanCtx.needAggFilter = tableInfo.needAggFilter
		upPlanCtx.rowIdPos = rowIdPos
		upPlanCtx.updateColPosMap = updateColPosMap
		upPlanCtx.allDelTableIDs = map[uint64]struct{}{}
		upPlanCtx.allDelTables = map[FkReferKey]struct{}{}
		upPlanCtx.checkInsertPkDup = true
		upPlanCtx.updatePkCol = updatePkCol

		updatePlanCtxs[i] = upPlanCtx
	}

	selectAst := &tree.Select{
		Select: &tree.SelectClause{
			Distinct: false,
			Exprs:    selectList,
			From:     fromTables,
			Where:    stmt.Where,
		},
		OrderBy: stmt.OrderBy,
		Limit:   stmt.Limit,
		With:    stmt.With,
	}
	bindCtx.division.working = true
	bindCtx.numericProjectionTypes = make([]Type, len(selectList))
	for pos, typ := range legacyNumericTargets {
		bindCtx.numericProjectionTypes[pos] = typ
	}
	if repeated != nil {
		repeated.width = len(selectList)
		repeated.source.project.ProjectList = make([]*plan.Expr, repeated.width)
		bindCtx.repeatedUpdateAssignments = repeated
		defer func() { bindCtx.repeatedUpdateAssignments = nil }()
	}

	lastNodeId, err := builder.bindSelect(selectAst, bindCtx, false)
	if err != nil {
		return -1, nil, err
	}
	if repeated != nil {
		repeated.source.project = builder.qry.Nodes[lastNodeId]
	}

	return lastNodeId, updatePlanCtxs, nil
}

func (up *dmlPlanCtx) updatePositions(base int32) func(int, string) (int32, int32, bool) {
	return func(i int, name string) (int32, int32, bool) {
		pos, ok := up.updateColPosMap[name]
		return base + int32(i), base + int32(pos), ok
	}
}

// todo:  seems this filter do not make any sense for check pk dup in update statement
//        need more research
// func getPkFilterExpr(builder *QueryBuilder, lastNodeId int32, upCtx *dmlPlanCtx, tableDef *TableDef) []*Expr {
// 	node := builder.qry.Nodes[lastNodeId]
// 	var pkNameMap = make(map[string]int)
// 	for idx, pkName := range tableDef.Pkey.Names {
// 		pkNameMap[pkName] = idx
// 	}

// 	filterExpr := make([]*Expr, len(tableDef.Pkey.Names))
// 	for colName, colIdx := range upCtx.updateColPosMap {
// 		if pkIdx, ok := pkNameMap[colName]; ok {
// 			switch e := node.ProjectList[colIdx].Expr.(type) {
// 			case *plan.Expr_C:
// 			case *plan.Expr_F:
// 				if e.F.Func.ObjName != "cast" {
// 					return nil
// 				}
// 				if _, isConst := e.F.Args[0].Expr.(*plan.Expr_C); !isConst {
// 					return nil
// 				}
// 			default:
// 				return nil
// 			}

// 			expr, err := bindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{{
// 				Typ: node.ProjectList[colIdx].Typ,
// 				Expr: &plan.Expr_Col{
// 					Col: &ColRef{
// 						ColPos: int32(pkIdx),
// 						Name:   tableDef.Pkey.PkeyColName,
// 					},
// 				},
// 			}, node.ProjectList[colIdx]})
// 			if err != nil {
// 				return nil
// 			}
// 			filterExpr[pkIdx] = expr
// 		}
// 	}
// 	return filterExpr
// }
