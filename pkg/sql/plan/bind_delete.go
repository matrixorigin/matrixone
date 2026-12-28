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
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// Only an unrestricted single-table DELETE can reach this check. A parent
// must keep its physical ID even when foreign_key_checks is disabled.
func canDeleteRewriteToTruncate(ctx CompilerContext, table *TableDef, ref *ObjectRef) (bool, error) {
	// TRUNCATE rewrites the workspace and destroys the savepoint boundary.
	if proc := ctx.GetProcess(); proc != nil && proc.Base != nil {
		if op := proc.GetTxnOperator(); op != nil {
			if ws, ok := op.GetWorkspace().(interface{ HasSavepoints() bool }); ok && ws.HasSavepoints() {
				return false, nil
			}
		}
	}
	if len(table.RefChildTbls) != 0 || table.IsTemporary || table.ViewSql != nil ||
		table.Partition != nil || ref.PubInfo != nil {
		return false, nil
	}
	if util.TableIsClusterTable(table.GetTableType()) {
		account, err := ctx.GetAccountId()
		if err != nil || account != catalog.System_Account {
			return false, err
		}
	}
	value, err := ctx.ResolveVariable("delete_opt_to_truncate", true, false)
	if err != nil {
		return false, err
	}
	switch v := value.(type) {
	case nil:
		return true, nil
	case int64:
		return v == 1, nil
	case int8:
		return v == 1, nil
	default:
		return false, moerr.NewInternalErrorf(ctx.GetContext(), "invalid delete_opt_to_truncate value %v", v)
	}
}

// isUnrestrictedDelete reports whether the statement targets every row of one
// table without evaluating a row-producing or row-filtering clause.  Keep this
// semantic classification separate from the physical truncate checks: foreign
// keys, partitions, session settings, and RETURNING can still prevent a
// truncate implementation for an otherwise unrestricted delete.
func isUnrestrictedDelete(stmt *tree.Delete, targetCount int) bool {
	return stmt != nil &&
		targetCount == 1 &&
		stmt.Where == nil &&
		stmt.Limit == nil &&
		len(stmt.TableRefs) == 0 &&
		len(stmt.PartitionNames) == 0
}

// normalizeDeleteOldValueExpr restores the physical value representation used
// by INSERT before DELETE consumes a scanned old row for index maintenance.
// Column binding deliberately exposes ENUM/SET columns as display strings, but
// index keys contain the ENUM ordinal or SET bitmap.  DELETE must therefore
// remove the display wrapper before applying the same special-type cast that
// INSERT uses; casting the display text directly loses empty/zero members and
// can produce a key that cannot match the stored index row.
func normalizeDeleteOldValueExpr(ctx context.Context, expr *plan.Expr, targetType plan.Type) (*plan.Expr, error) {
	if !isEnumPlanType(&targetType) && !isSetPlanType(&targetType) {
		return expr, nil
	}
	if expr == nil {
		return nil, moerr.NewInternalError(ctx, "DELETE old-value projection is nil")
	}
	if isSetPlanType(&targetType) && isSetDisplayValueExpr(expr) {
		fn := expr.GetF()
		bitmap := DeepCopyExpr(fn.Args[1])
		if isSetPlanType(&bitmap.Typ) && bitmap.Typ.Enumvalues == targetType.Enumvalues {
			bitmap.Typ = targetType
			return bitmap, nil
		}
	}
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		expr = raw
	}
	if isEnumPlanType(&targetType) {
		return forceAssignmentCastExpr(ctx, expr, targetType)
	}
	return funcCastForSetType(ctx, expr, targetType)
}

// normalizeDeleteOldValueProjection makes the scan projection consumed by all
// DELETE maintenance paths use the declared storage types.  Keeping this as a
// single boundary is important: regular and serialized indexes, primary-key
// locking, and the main-table delete must all consume the same old row image.
func (builder *QueryBuilder) normalizeDeleteOldValueProjection(
	selectNodeID int32,
	tableDefs []*plan.TableDef,
	colName2Idx []map[string]int32,
) error {
	if selectNodeID < 0 || int(selectNodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[selectNodeID] == nil {
		return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection is nil")
	}
	for tableIdx, tableDef := range tableDefs {
		if tableDef == nil || tableIdx >= len(colName2Idx) {
			return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection has invalid table mapping")
		}
		for _, col := range tableDef.Cols {
			if !isEnumPlanType(&col.Typ) && !isSetPlanType(&col.Typ) {
				continue
			}
			colPos, ok := colName2Idx[tableIdx][col.Name]
			if !ok || colPos < 0 {
				return moerr.NewInternalErrorf(
					builder.GetContext(), "DELETE old-value projection cannot locate column %s", col.Name,
				)
			}
			if err := builder.normalizeDeleteOldValueProjectionAtNode(
				selectNodeID, colPos, col.Typ, make(map[int32]bool),
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// normalizeDeleteOldValueProjectionAtNode follows the unary projection/order
// chain emitted by bindSelect until it reaches the node that still owns the
// original ENUM/SET display wrapper.  DELETE's ORDER BY/LIMIT path adds a
// result projection above SORT; normalizing only that outer projection would
// turn a reference to the display value back into text and lose non-injective
// values such as an empty SET member.
func (builder *QueryBuilder) normalizeDeleteOldValueProjectionAtNode(
	nodeID int32,
	colPos int32,
	targetType plan.Type,
	visiting map[int32]bool,
) error {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[nodeID] == nil {
		return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection chain is invalid")
	}
	if visiting[nodeID] {
		return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection chain is cyclic")
	}
	visiting[nodeID] = true
	defer delete(visiting, nodeID)

	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_PROJECT {
		if colPos < 0 || int(colPos) >= len(node.ProjectList) {
			return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection column is out of range")
		}
		expr := node.ProjectList[colPos]
		if col := expr.GetCol(); col != nil {
			if len(node.Children) != 1 || col.ColPos < 0 {
				return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection reference is invalid")
			}
			if err := builder.normalizeDeleteOldValueProjectionAtNode(
				node.Children[0], col.ColPos, targetType, visiting,
			); err != nil {
				return err
			}
			// The projection only forwards the physical value from its child. Keep
			// its type aligned so every downstream DELETE consumer builds the same
			// key and lock contract.
			expr.Typ = targetType
			return nil
		}

		normalized, err := normalizeDeleteOldValueExpr(builder.GetContext(), expr, targetType)
		if err != nil {
			return err
		}
		node.ProjectList[colPos] = normalized
		return nil
	}

	// SORT, FILTER, LIMIT and similar unary nodes preserve the row projection;
	// recurse through them without changing the column position. A raw table
	// scan already exposes the physical stored column, so it is a valid terminal
	// when no presentation projection was inserted.
	if node.NodeType == plan.Node_TABLE_SCAN {
		return nil
	}
	if len(node.Children) != 1 {
		return moerr.NewInternalError(builder.GetContext(), "DELETE old-value projection chain is not unary")
	}
	return builder.normalizeDeleteOldValueProjectionAtNode(node.Children[0], colPos, targetType, visiting)
}

func (builder *QueryBuilder) bindDelete(ctx CompilerContext, stmt *tree.Delete, bindCtx *BindContext) (int32, error) {
	if len(stmt.Tables) != 1 {
		return 0, moerr.NewUnsupportedDML(builder.GetContext(), "delete from multiple tables")
	}

	aliasMap, err := resolveDeleteTargetAliases(builder.compCtx, stmt)
	if err != nil {
		return 0, err
	}

	dmlCtx := NewDMLContext()
	// CTE writability was checked against the source above, before catalog lookup.
	policy := foreignKeyResolveDeferred
	if stmt.HasReturning() {
		policy = foreignKeyResolveAlwaysReject
	}
	err = dmlCtx.resolveTables(builder.compCtx, stmt.Tables, nil, aliasMap, policy)
	if err != nil {
		return 0, err
	}
	if err = validateDeleteTargetSubqueries(builder.compCtx, stmt, dmlCtx.objRefs, dmlCtx.tableDefs); err != nil {
		return 0, err
	}
	if stmt.HasReturning() {
		if len(dmlCtx.tableDefs) != 1 {
			return 0, returningNotSupported(builder, "multi-table DELETE")
		}
		if err = validateReturningTarget(builder, dmlCtx.tableDefs[0], dmlCtx.objRefs[0]); err != nil {
			return 0, err
		}
	}

	unrestricted := isUnrestrictedDelete(stmt, len(dmlCtx.tableDefs))
	var parentActions bool
	if len(dmlCtx.tableDefs[0].RefChildTbls) != 0 {
		parentActions, err = IsForeignKeyChecksEnabled(ctx)
		if err != nil {
			return 0, err
		}
	}

	if !stmt.HasReturning() && unrestricted {
		canTruncate, err := canDeleteRewriteToTruncate(ctx, dmlCtx.tableDefs[0], dmlCtx.objRefs[0])
		if err != nil {
			return 0, err
		}
		if canTruncate {
			return 0, moerr.NewUnsupportedDML(builder.GetContext(), "rewrite to truncate table")
		}
	}

	var selectList []tree.SelectExpr
	colName2Idx := make([]map[string]int32, len(stmt.Tables))

	getResolveExpr := func(alias string) {
		defIdx := dmlCtx.aliasMap[alias]
		colName2Idx[defIdx] = make(map[string]int32)
		for _, col := range dmlCtx.tableDefs[defIdx].Cols {
			colName2Idx[defIdx][col.Name] = int32(len(selectList))
			selectExpr := tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(col.Name, 1))
			selectList = append(selectList, tree.SelectExpr{
				Expr: selectExpr,
			})
		}
	}

	for _, tbl := range stmt.Tables {
		if aliasTbl, ok := tbl.(*tree.AliasedTableExpr); ok {
			alias := string(aliasTbl.As.Alias)
			if alias != "" {
				getResolveExpr(alias)
			} else {
				astTbl := aliasTbl.Expr.(*tree.TableName)
				getResolveExpr(string(astTbl.ObjectName))
			}
		} else if astTbl, ok := tbl.(*tree.TableName); ok {
			getResolveExpr(string(astTbl.ObjectName))
		}
	}

	fromTables := &tree.From{}
	if stmt.TableRefs != nil {
		fromTables.Tables = stmt.TableRefs
	} else {
		fromTables.Tables = stmt.Tables
	}

	astSelect := &tree.Select{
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

	selectCtx := NewBindContext(builder, bindCtx)
	lastNodeID, err := builder.bindSelect(astSelect, selectCtx, false)
	if err != nil {
		return 0, err
	}

	if err = builder.normalizeDeleteOldValueProjection(lastNodeID, dmlCtx.tableDefs, colName2Idx); err != nil {
		return 0, err
	}
	if stmt.Ignore && parentActions {
		// Filter after ORDER BY/LIMIT and before sharing rows with any writer.
		// Protected rows can narrow even a DELETE without a WHERE clause.
		filtered, err := builder.filterReferencedDeletes(selectCtx, lastNodeID, dmlCtx.tableDefs[0], colName2Idx[0])
		if err != nil {
			return 0, err
		}
		unrestricted = unrestricted && filtered == lastNodeID
		lastNodeID = filtered
	}
	selectNode := builder.qry.Nodes[lastNodeID]
	selectNodeTag := selectNode.BindingTags[0]

	// When DELETE has joins, duplicate target rows may be produced if the
	// right side has multiple matches. A DISTINCT node above the select
	// eliminates them — the select projects only target-table columns
	// including the unique Row_ID, so exact-duplicate rows are guaranteed
	// to be the same physical row.
	if len(stmt.TableRefs) > 0 {
		lastNodeID = builder.appendDistinctNode(selectCtx, lastNodeID)
	}

	var irregularIndexes []*plan.IndexDef
	if stmt.HasReturning() || parentActions {
		irregularIndexes = getIrregularIndexes(dmlCtx.tableDefs[0])
	}
	if stmt.HasReturning() {
		tableDef := dmlCtx.tableDefs[0]
		alias := dmlCtx.aliases[0]
		colPos := make(map[string]int32, len(tableDef.Cols))
		for _, col := range tableDef.Cols {
			pos, ok := colName2Idx[0][col.Name]
			if !ok {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(), "DML RETURNING cannot locate old image column %s", col.Name,
				)
			}
			colPos[sqlcompat.ToLower(col.Name)] = pos
		}
		lastNodeID = builder.materializeReturningSource(
			bindCtx, lastNodeID, selectNodeTag, tableDef, dmlCtx.objRefs[0], tableDef.Name, alias, colPos,
		)
		if len(irregularIndexes) > 0 {
			pkPos, ok := colPos[sqlcompat.ToLower(tableDef.Pkey.PkeyColName)]
			if !ok {
				return 0, moerr.NewInternalError(builder.GetContext(), "DML RETURNING cannot locate delete primary key image")
			}
			if err = builder.recordDeleteIndexMaintenance(
				builder.returningSourceStep, irregularIndexes, tableDef, dmlCtx.objRefs[0], pkPos,
			); err != nil {
				return 0, err
			}
		}
		selectNode = builder.qry.Nodes[lastNodeID]
		selectNodeTag = selectNode.BindingTags[0]
	}

	makeDeleteIndexPartExpr := func(colPos int32, partName string, prefixLengths map[string]int) (*plan.Expr, error) {
		partName = catalog.ResolveAlias(partName)
		inputExpr := &plan.Expr{
			Typ: selectNode.ProjectList[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: colPos,
					Name:   partName,
				},
			},
		}
		return builder.makeIndexPartExprFromInputExpr(inputExpr, partName, prefixLengths)
	}

	idxScanNodes := make([][]*plan.Node, len(dmlCtx.tableDefs))

	for i, tableDef := range dmlCtx.tableDefs {
		validIndexes, hasIrregularIndex := getValidIndexes(tableDef)
		if hasIrregularIndex && !stmt.HasReturning() && !parentActions {
			return 0, moerr.NewUnsupportedDML(builder.GetContext(), "have vector index table")
		}
		tableDef.Indexes = validIndexes

		idxDefs := tableDef.Indexes
		idxScanNodes[i] = make([]*plan.Node, len(idxDefs))

		for j, idxDef := range idxDefs {
			idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(dmlCtx.objRefs[0], idxDef.IndexTableName, bindCtx.snapshot)
			if err != nil {
				return 0, err
			}
			if len(idxTableDef.Name2ColIndex) == 0 {
				idxTableDef.Name2ColIndex = make(map[string]int32)
				for colIdx, col := range idxTableDef.Cols {
					idxTableDef.Name2ColIndex[col.Name] = int32(colIdx)
				}
			}
			idxTag := builder.genNewBindTag()
			builder.addNameByColRef(idxTag, idxTableDef)

			idxScanNodes[i][j] = &plan.Node{
				NodeType:     plan.Node_TABLE_SCAN,
				TableDef:     idxTableDef,
				ObjRef:       idxObjRef,
				BindingTags:  []int32{idxTag},
				ScanSnapshot: bindCtx.snapshot,
			}
			idxTableNodeID := builder.appendNode(idxScanNodes[i][j], bindCtx)

			lookupColName := indexLookupColumnName(idxDef)
			rightPkPos := idxTableDef.Name2ColIndex[lookupColName]
			pkTyp := idxTableDef.Cols[rightPkPos].Typ

			rightExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxTag,
						ColPos: rightPkPos,
					},
				},
			}

			var leftExpr *plan.Expr
			var prefixLengths map[string]int
			if !isSpatialIndexDef(idxDef) {
				prefixLengths, err = indexPartTransforms(idxDef)
				if err != nil {
					return 0, err
				}
			}

			argsLen := len(idxDef.Parts)
			if isSpatialIndexDef(idxDef) {
				pkPos := colName2Idx[i][tableDef.Pkey.PkeyColName]
				leftExpr = &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectNodeTag,
							ColPos: int32(pkPos),
						},
					},
				}
			} else if !indexTableStoresSerializedKey(idxDef) {
				partName := indexPrimaryPartName(idxDef)
				colPos, ok := colName2Idx[i][partName]
				if !ok {
					return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind delete err, can not find colName = %s", partName)
				}
				leftExpr, err = makeDeleteIndexPartExpr(colPos, partName, prefixLengths)
				if err != nil {
					return 0, err
				}
			} else {
				args := make([]*plan.Expr, argsLen)
				var colPos int32
				var ok bool
				for k, colName := range idxDef.Parts {
					colName = catalog.ResolveAlias(colName)
					if colPos, ok = colName2Idx[i][colName]; !ok {
						errMsg := fmt.Sprintf("bind delete err, can not find colName = %s", colName)
						return 0, moerr.NewInternalError(builder.GetContext(), errMsg)
					}
					args[k], err = makeDeleteIndexPartExpr(colPos, colName, prefixLengths)
					if err != nil {
						return 0, err
					}
				}

				fnName := "serial"
				if !idxDef.Unique {
					fnName = "serial_full"
				}
				leftExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), fnName, args)
			}

			// A pre-upgrade index can contain both signs. Delete only the stored key.
			joinCond, err := bindStoredKeyEquality(builder, leftExpr, rightExpr, rightExpr.Typ)
			if err != nil {
				return 0, err
			}

			joinType := plan.Node_INNER
			if idxDef.Unique || isSpatialIndexDef(idxDef) {
				joinType = plan.Node_LEFT
			}
			joinConditions := []*plan.Expr{joinCond}
			if indexNeedsOwnerMatch(tableDef, idxDef, prefixLengths) {
				pkName := tableDef.Pkey.PkeyColName
				basePos, ok := colName2Idx[i][pkName]
				if !ok || basePos < 0 || int(basePos) >= len(selectNode.ProjectList) {
					return 0, moerr.NewInternalErrorf(builder.GetContext(), "DELETE cannot locate primary key %s", pkName)
				}
				baseOwner := GetColExpr(selectNode.ProjectList[basePos].Typ, selectNodeTag, basePos)
				ownerCond, err := builder.bindIndexOwnerProbe(baseOwner, idxScanNodes[i][j], rightPkPos)
				if err != nil {
					return 0, err
				}
				joinConditions = append(joinConditions, ownerCond)
			}

			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{lastNodeID, idxTableNodeID},
				JoinType: joinType,
				OnList:   joinConditions,
			}, bindCtx)
		}
	}

	dmlNode := &plan.Node{
		NodeType:    plan.Node_MULTI_UPDATE,
		BindingTags: []int32{builder.genNewBindTag()},
	}
	var lockTargets []*plan.LockTarget

	for i, tableDef := range dmlCtx.tableDefs {
		pkPos := colName2Idx[i][tableDef.Pkey.PkeyColName]
		rowIDPos := colName2Idx[i][catalog.Row_ID]
		updateCtx := &plan.UpdateCtx{
			TableDef: CloneTableDefForPlan(tableDef, true),
			ObjRef:   DeepCopyObjectRef(dmlCtx.objRefs[i]),
		}

		for _, ordinal := range partitionColumns(tableDef) {
			if ordinal < 0 || int(ordinal) >= len(tableDef.Cols) {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "invalid DELETE partition column %d", ordinal)
			}
			name := tableDef.Cols[ordinal].Name
			pos, ok := colName2Idx[i][name]
			if !ok {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "DELETE cannot locate partition column %s", name)
			}
			updateCtx.PartitionCols = append(updateCtx.PartitionCols, plan.ColRef{RelPos: selectNodeTag, ColPos: pos})
		}

		for _, col := range tableDef.Cols {
			if col.Name == tableDef.Pkey.PkeyColName {
				lockTarget := &plan.LockTarget{
					RequireExactRows:   builder.requiresExactCatalogRows(dmlCtx.objRefs[i].GetSchemaName(), dmlCtx.objRefs[i].GetObjName()),
					TableId:            tableDef.TblId,
					ObjRef:             DeepCopyObjectRef(dmlCtx.objRefs[i]),
					PrimaryColIdxInBat: pkPos,
					PrimaryColRelPos:   selectNodeTag,
					PrimaryColTyp:      col.Typ,
				}
				// A lock target carries one slot. Compound keys must check all partitions.
				if len(updateCtx.PartitionCols) == 1 {
					lockTarget.HasPartitionCol = true
					lockTarget.PartitionColIdxInBat = updateCtx.PartitionCols[0].ColPos
				}
				lockTargets = append(lockTargets, lockTarget)
				break
			}
		}

		updateCtx.DeleteCols = []plan.ColRef{
			{
				RelPos: selectNodeTag,
				ColPos: rowIDPos,
			},
			{
				RelPos: selectNodeTag,
				ColPos: pkPos,
			},
		}

		dmlNode.UpdateCtxList = append(dmlNode.UpdateCtxList, updateCtx)

		for j, idxNode := range idxScanNodes[i] {
			if idxNode == nil {
				continue
			}

			pkPos := idxNode.TableDef.Name2ColIndex[idxNode.TableDef.Pkey.PkeyColName]
			rowIDPos := idxNode.TableDef.Name2ColIndex[catalog.Row_ID]

			if tableDef.Indexes[j].Unique {
				for _, col := range idxNode.TableDef.Cols {
					if col.Name == idxNode.TableDef.Pkey.PkeyColName {
						lockTargets = append(lockTargets, &plan.LockTarget{
							TableId:            idxNode.TableDef.TblId,
							ObjRef:             DeepCopyObjectRef(idxNode.ObjRef),
							PrimaryColIdxInBat: pkPos,
							PrimaryColRelPos:   idxNode.BindingTags[0],
							PrimaryColTyp:      col.Typ,
						})
						break
					}
				}
			}

			dmlNode.UpdateCtxList = append(dmlNode.UpdateCtxList, &plan.UpdateCtx{
				TableDef: CloneTableDefForPlan(idxNode.TableDef, true),
				ObjRef:   DeepCopyObjectRef(idxNode.ObjRef),
				DeleteCols: []plan.ColRef{
					{
						RelPos: idxNode.BindingTags[0],
						ColPos: rowIDPos,
					},
					{
						RelPos: idxNode.BindingTags[0],
						ColPos: pkPos,
					},
				},
			})
		}
	}

	if len(lockTargets) > 0 {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_LOCK_OP,
			Children:    []int32{lastNodeID},
			TableDef:    dmlCtx.tableDefs[0],
			BindingTags: []int32{builder.genNewBindTag()},
			LockTargets: lockTargets,
		}, bindCtx)

		reCheckifNeedLockWholeTable(builder)
	}

	if parentActions {
		// SCANs for child actions must see the same locked rows as the
		// target and index writers, even with JOIN, ORDER BY or LIMIT.
		step, tag := builder.materializeDeleteRows(bindCtx, lastNodeID, selectNode, dmlNode.UpdateCtxList)
		table, ref := dmlCtx.tableDefs[0], dmlCtx.objRefs[0]
		if err := builder.recordDeleteIndexMaintenance(step, irregularIndexes, table, ref, colName2Idx[0][table.Pkey.PkeyColName]); err != nil {
			return 0, err
		}
		if _, err := builder.bindDeleteActions(bindCtx, ref, table, step, unrestricted); err != nil {
			return 0, err
		}
		lastNodeID = builder.appendDeleteRowScan(bindCtx, step, tag)
	}
	dmlNode.Children = append(dmlNode.Children, lastNodeID)
	lastNodeID = builder.appendNode(dmlNode, bindCtx)

	return lastNodeID, err
}

// materializeDeleteRows exposes table ordinals during binding. Only columns
// read by the FK actions or the writers need to survive projection pruning.
func (builder *QueryBuilder) materializeDeleteRows(bindCtx *BindContext, locked int32, base *Node, targets []*plan.UpdateCtx) (step, tag int32) {
	tag = builder.genNewBindTag()
	baseTag := base.BindingTags[0]
	project := getProjectionByLastNodeWithTag(builder, base.NodeId, baseTag)
	for _, target := range targets {
		for i := range target.DeleteCols {
			col := &target.DeleteCols[i]
			if col.RelPos != baseTag {
				project = append(project, GetColExpr(target.TableDef.Cols[col.ColPos].Typ, col.RelPos, col.ColPos))
				col.ColPos = int32(len(project) - 1)
			}
			col.RelPos = tag
		}
		for i := range target.PartitionCols {
			target.PartitionCols[i].RelPos = tag
		}
	}
	projected := builder.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{locked}, ProjectList: project, BindingTags: []int32{tag}}, bindCtx)
	// The projection owns the tag. Re-exporting it on the step root would
	// pin every projected column even when only a few reach the consumers.
	sink := builder.appendNode(&Node{
		NodeType: plan.Node_SINK, Children: []int32{projected},
		ProjectList: getProjectionByLastNodeWithTag(builder, projected, tag),
	}, bindCtx)
	return builder.appendStep(sink), tag
}

// All readers of the locked rows must follow the same compacted layout.
func (builder *QueryBuilder) appendDeleteRowScan(bindCtx *BindContext, step, tag int32) int32 {
	scan := builder.appendTaggedSinkScan(bindCtx, step, tag)
	builder.registerPositionalSinkScan(scan)
	return scan
}

func (builder *QueryBuilder) updateLocksOnDemand(nodeID int32) {
	maxRows, ok := estimatedLockRowLimit(builder)
	if !ok {
		return
	}

	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_LOCK_OP {
		for _, childID := range node.Children {
			builder.updateLocksOnDemand(childID)
		}
	} else {
		builder.upgradeEstimatedRowLocks(node, maxRows)
	}
}
