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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

func (builder *QueryBuilder) bindReplace(stmt *tree.Replace, bindCtx *BindContext) (int32, error) {
	// The old radix-cast routing keyed on the process's DML profile, whose
	// scope includes REPLACE. Record the same statement-kind provenance so a
	// reachable REPLACE expression keeps the prior write conversion instead
	// of narrowing into scalar range rejection.
	builder.isBindingDMLWrite = true
	dmlCtx := NewDMLContext()
	// REPLACE has its own conflict handling; bypass the generic FK table rejection
	// in ResolveTables so FK tables can use the modern operator-based path.
	origCtx := builder.GetContext()
	builder.compCtx.SetContext(context.WithValue(origCtx, defines.IgnoreForeignKey{}, true))
	err := dmlCtx.ResolveTables(builder.compCtx, tree.TableExprs{stmt.Table}, nil, nil, true)
	builder.compCtx.SetContext(origCtx)
	if err != nil {
		return 0, err
	}
	targetDB := string(stmt.TargetDatabaseName)
	targetTable := string(stmt.TargetTableName)
	if targetTable == "" {
		target := stmt.Table.(*tree.TableName)
		targetDB = string(target.SchemaName)
		targetTable = string(target.ObjectName)
	}
	if targetDB == "" {
		targetDB = builder.compCtx.DefaultDatabase()
	}
	if err = validateInsertColumnQualifiers(
		builder.GetContext(), stmt.ColumnNames, targetDB, targetTable, builder.compCtx.GetLowerCaseTableNames(),
	); err != nil {
		return 0, err
	}

	// Capture irregular (IVF/fulltext/master) indexes before appendNodesForReplaceStmt
	// strips them from the 1:1 dedup+MULTI_UPDATE plan; REPLACE maintains them with
	// the same modern delete-old + insert-new sink-fanout as ODKU (issue #25000).
	// MASTER now has full synchronous modern maintenance (delete-by-pk + insert),
	// same as IVF/fulltext. HNSW/CAGRA/IVF-PQ are cron-maintained.
	tableDef := dmlCtx.tableDefs[0]
	if err := validateTableRegularIndexPrefixMetadata(tableDef); err != nil {
		return 0, err
	}

	irregularIndexes := getIrregularIndexes(tableDef)
	cascade, err := builder.findCyclicReplaceCascade(bindCtx, dmlCtx.objRefs[0], tableDef)
	if err != nil {
		return 0, err
	}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], true, stmt.IsSetFormat, cascade != nil)
	if err != nil {
		return 0, err
	}

	return builder.appendDedupAndMultiUpdateNodesForBindReplace(bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, irregularIndexes, cascade)
}

// The lookup and merged PK scan must expose the same stored columns.
// A serialized index key cannot substitute for a raw routing value.
func replaceRequiredOldColumns(tableDef *TableDef, oldRouting []int32) map[string]bool {
	needed := map[string]bool{catalog.Row_ID: true, tableDef.Pkey.PkeyColName: true}
	for _, idx := range tableDef.Indexes {
		if !indexTableStoresSerializedKey(idx) {
			needed[indexPrimaryPartName(idx)] = true
		}
	}
	for _, pos := range oldRouting {
		needed[tableDef.Cols[pos].Name] = true
	}
	return needed
}

// appendReplaceOldColumns keeps every old index expression bound to the real
// snapshot row. A writer-only action gets a typed NULL in each of these slots.
func (builder *QueryBuilder) appendReplaceOldColumns(
	projection []*plan.Expr, fullProjTag, oldScanTag int32, tableDef *TableDef,
	oldColName2Idx map[string][2]int32, needed map[string]bool,
) ([]*plan.Expr, error) {
	for i, col := range tableDef.Cols {
		if len(tableDef.RefChildTbls) == 0 && !needed[col.Name] {
			continue
		}
		oldColName2Idx[tableDef.Name+"."+col.Name] = [2]int32{fullProjTag, int32(len(projection))}
		projection = append(projection, &plan.Expr{
			Typ: col.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: oldScanTag,
				ColPos: int32(i),
			}},
		})
	}

	for _, idxDef := range tableDef.Indexes {

		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		if err != nil {
			return nil, err
		}
		oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTablePrimaryColName] =
			oldColName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]

		if idxDef.KeyFormat == collation.KeyFormatV1 && len(idxDef.Parts) == 1 {
			rawPart := indexPrimaryRawPart(idxDef)
			partName := catalog.ResolveAlias(rawPart)
			colIdx := tableDef.Name2ColIndex[partName]
			partExpr := &plan.Expr{Typ: tableDef.Cols[colIdx].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: oldScanTag, ColPos: colIdx, Name: partName}}}
			idxExpr, err := builder.makeDMLIndexPartExpr(partExpr, tableDef.Cols[colIdx].Typ, rawPart, prefixLengths, idxDef)
			if err != nil {
				return nil, err
			}
			idxExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{idxExpr})
			if err != nil {
				return nil, err
			}
			oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] = [2]int32{fullProjTag, int32(len(projection))}
			projection = append(projection, idxExpr)
			continue
		}
		if !indexTableStoresSerializedKey(idxDef) {
			rawPart := indexPrimaryRawPart(idxDef)
			partName := catalog.ResolveAlias(rawPart)
			if indexPartPrefixLength(rawPart, prefixLengths) == 0 {
				oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] =
					oldColName2Idx[tableDef.Name+"."+partName]
				continue
			}
			colIdx := tableDef.Name2ColIndex[partName]
			partExpr := &plan.Expr{
				Typ: tableDef.Cols[colIdx].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: oldScanTag,
					ColPos: colIdx,
				}},
			}
			idxExpr, err := builder.makeDMLIndexPartExpr(partExpr, tableDef.Cols[colIdx].Typ, rawPart, prefixLengths, idxDef)
			if err != nil {
				return nil, err
			}
			oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] =
				[2]int32{fullProjTag, int32(len(projection))}
			projection = append(projection, idxExpr)
			continue
		}

		args := make([]*plan.Expr, len(idxDef.Parts))
		for j, part := range idxDef.Parts {
			partName := catalog.ResolveAlias(part)
			colIdx := tableDef.Name2ColIndex[partName]
			args[j] = &plan.Expr{
				Typ: tableDef.Cols[colIdx].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: oldScanTag,
					ColPos: colIdx,
				}},
			}
			if (idxDef.KeyFormat == collation.KeyFormatV1 && !idxDef.Unique) || indexPartPrefixLength(part, prefixLengths) > 0 {
				args[j], err = builder.makeDMLIndexPartExpr(args[j], tableDef.Cols[colIdx].Typ, part, prefixLengths, idxDef)
				if err != nil {
					return nil, err
				}
			}
		}
		idxExpr := args[0]
		if idxDef.KeyFormat == collation.KeyFormatV1 {
			idxExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, args)
			if err != nil {
				return nil, err
			}
		} else if len(args) > 1 {
			idxExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), indexTableStoredKeySerialFunc(idxDef), args)
			if err != nil {
				return nil, err
			}
		}
		oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] =
			[2]int32{fullProjTag, int32(len(projection))}
		projection = append(projection, idxExpr)
	}
	return projection, nil
}

func (builder *QueryBuilder) appendDedupAndMultiUpdateNodesForBindReplace(
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	lastNodeID int32,
	colName2Idx map[string]int32,
	skipUniqueIdx []bool,
	irregularIndexes []*plan.IndexDef,
	cascade *replaceCascadeGraph,
) (int32, error) {
	objRef := dmlCtx.objRefs[0]
	tableDef := dmlCtx.tableDefs[0]
	pkName := tableDef.Pkey.PkeyColName

	isFakePK := pkName == catalog.FakePrimaryKeyColName

	selectNode := builder.qry.Nodes[lastNodeID]
	selectTag := selectNode.BindingTags[0]
	keys, err := builder.replaceConflictKeys(tableDef, colName2Idx, skipUniqueIdx)
	if err != nil {
		return 0, err
	}
	multiKey := len(keys) > 1
	routing := PartitionRoutingColumns(tableDef)
	// A single-key lookup pairs the survivor with its stored match. They
	// can belong to different partitions even when the key is unchanged.
	var oldRouting []int32
	if len(keys) == 1 && !keys[0].determinesRoute(tableDef, routing) {
		oldRouting = routing
	}
	inputWidth := len(selectNode.ProjectList)
	// Number the evaluated input before any FK join can reorder it. Only a
	// proven singleton can omit arbitration on a multi-key table.
	ordered := multiKey && !builder.replaceSingleValue(lastNodeID)
	if ordered {
		lastNodeID, err = builder.appendReplaceOrdinal(bindCtx, lastNodeID)
		if err != nil {
			return 0, err
		}
		selectTag = builder.qry.Nodes[lastNodeID].BindingTags[0]
	}

	// Validate the final replacement-row image before looking up or deleting any
	// conflicting old rows. appendNodesForReplaceStmt has already applied defaults,
	// assignment casts, generated columns, and PRE_INSERT processing, so CHECK sees
	// the same values that MULTI_UPDATE would write.
	checked, err := appendCheckConstraintPlan(
		builder,
		bindCtx,
		tableDef,
		lastNodeID,
		selectTag,
		colName2Idx,
		false,
	)
	if err != nil {
		return 0, err
	}
	if checked != lastNodeID {
		// ASSERT has no binding tag. Publish the complete input under a fresh
		// tag so the shared sink retains all keys and the input ordinal.
		image := getProjectionByLastNodeWithTag(builder, lastNodeID, selectTag)
		lastNodeID = builder.replaceProject(bindCtx, checked, image)
		selectTag = builder.qry.Nodes[lastNodeID].BindingTags[0]
	}
	selectNode = builder.qry.Nodes[lastNodeID]

	// Enforce child->parent foreign keys on the inserted image with the same
	// row-scoped per-FK MARK-join assert the modern INSERT path uses. REPLACE always
	// inserts the new row (after deleting any conflicting row), so asserting the new
	// row's FKs covers both the insert-only and the conflict-replace cases: a missing
	// parent fails the statement, a NULL FK column satisfies MATCH SIMPLE, and a
	// self-referencing FK is left to the post-execution DetectSql in
	// bindAndOptimizeReplaceQuery.
	if fkEnabled, fkErr := builder.modernInsertFkCheckEnabled(tableDef); fkErr != nil {
		return 0, fkErr
	} else if fkEnabled {
		var assertErr error
		if lastNodeID, selectTag, assertErr = builder.buildModernChildFkAssert(bindCtx, tableDef, lastNodeID, selectTag,
			func(colName string) int32 { return colName2Idx[tableDef.Name+"."+colName] }); assertErr != nil {
			return 0, assertErr
		}
		selectNode = builder.qry.Nodes[lastNodeID]
	}

	fullProjTag := builder.genNewBindTag()
	fullProjList := make([]*plan.Expr, 0, len(selectNode.ProjectList)+len(tableDef.Cols))
	for i, expr := range selectNode.ProjectList[:inputWidth] {
		fullProjList = append(fullProjList, &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectTag,
					ColPos: int32(i),
				},
			},
		})
	}

	idxObjRefs := make([]*plan.ObjectRef, len(tableDef.Indexes))
	idxTableDefs := make([]*plan.TableDef, len(tableDef.Indexes))

	oldColName2Idx := make(map[string][2]int32, len(tableDef.Cols)+len(tableDef.Indexes)*2)

	// Only a real PK can capture the stored row during validation, and
	// only when every index lookup uses a raw column. Input projection
	// assigns a separate slot to encoded keys, including single prefixes.
	hasConflictKey := len(keys) > 0
	useMergedMainScan := len(keys) == 1 && keys[0].index < 0
	rawIndexKey := func(idx *plan.IndexDef) bool {
		key, ok := colName2Idx[idx.IndexTableName+"."+catalog.IndexTableIndexColName]
		part, found := colName2Idx[tableDef.Name+"."+indexPrimaryPartName(idx)]
		return ok && found && key == part
	}
	for i, idxDef := range tableDef.Indexes {
		if skipUniqueIdx[i] && !hasConflictKey {
			continue
		}
		useMergedMainScan = useMergedMainScan && rawIndexKey(idxDef)
		idxObjRefs[i], idxTableDefs[i], err = builder.compCtx.ResolveIndexTableByRef(
			objRef, idxDef.IndexTableName, bindCtx.snapshot, nil)
		if err != nil {
			return 0, err
		}
		ensureName2ColIndexForReplace(idxTableDefs[i])
	}

	var requiredOldCols map[string]bool
	if hasConflictKey {
		requiredOldCols = replaceRequiredOldColumns(tableDef, oldRouting)
	}
	if !hasConflictKey || useMergedMainScan {
		// On an insert-only heap these slots stay NULL. Otherwise DEDUP
		// fills the slots used by the writer from its PK probe.
		for _, col := range tableDef.Cols {
			oldColName2Idx[tableDef.Name+"."+col.Name] = [2]int32{fullProjTag, int32(len(fullProjList))}
			fullProjList = append(fullProjList, typedNullExpr(col.Typ))
		}
		if useMergedMainScan {
			for _, idx := range tableDef.Indexes {
				oldColName2Idx[idx.IndexTableName+"."+catalog.IndexTablePrimaryColName] = oldColName2Idx[tableDef.Name+"."+pkName]
				oldColName2Idx[idx.IndexTableName+"."+catalog.IndexTableIndexColName] = oldColName2Idx[tableDef.Name+"."+indexPrimaryPartName(idx)]
			}
		}

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: fullProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{fullProjTag},
		}, bindCtx)
	} else {
		lastNodeID, fullProjList, err = builder.appendReplaceConflictLookup(
			bindCtx, lastNodeID, selectTag, fullProjTag, fullProjList, keys, ordered,
			objRef, tableDef, idxObjRefs, idxTableDefs, oldColName2Idx, requiredOldCols, routing)
		if err != nil {
			return 0, err
		}
	}
	buildParentFKActions := len(tableDef.RefChildTbls) > 0
	if buildParentFKActions {
		enabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
		if err != nil {
			return 0, err
		}
		buildParentFKActions = enabled
	}

	// DEDUP needs the old key to allow its replacement. A second OldColList
	// entry would keep a delete for each discarded input. With one active
	// key the winner already carries the same victim. With multiple keys
	// the conflict lookup has already selected each victim exactly once.
	releaseKey := func(key [2]int32) []plan.ColRef {
		return []plan.ColRef{{RelPos: key[0], ColPos: key[1]}}
	}

	markValidationScan := func(id int32) {
		builder.markDedupTargetScan(id)
		if parts := len(tableDef.GetPartition().GetPartitionDefs()); ordered && parts > 1 {
			if builder.replaceProbePartitions == nil {
				builder.replaceProbePartitions = make(map[*plan.Node]int32, len(keys))
			}
			builder.replaceProbePartitions[builder.qry.Nodes[id]] = int32(parts)
		}
	}

	// detect primary key confliction (skip for fake PK tables)
	if !isFakePK {
		scanTag := builder.genNewBindTag()

		// handle primary/unique key confliction
		builder.addNameByColRef(scanTag, tableDef)

		scanNodeID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     CloneTableDefForPlan(tableDef, true),
			ObjRef:       objRef,
			BindingTags:  []int32{scanTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)
		pkPos := tableDef.Name2ColIndex[pkName]
		pkTyp := tableDef.Cols[pkPos].Typ
		leftExpr := &plan.Expr{
			Typ: pkTyp,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: scanTag,
					ColPos: pkPos,
				},
			},
		}

		rightExpr := &plan.Expr{
			Typ: pkTyp,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: fullProjTag,
					ColPos: colName2Idx[tableDef.Name+"."+pkName],
				},
			},
		}

		joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
			leftExpr,
			rightExpr,
		})

		var dedupColName string
		dedupColTypes := make([]plan.Type, len(tableDef.Pkey.Names))

		if len(tableDef.Pkey.Names) == 1 {
			dedupColName = tableDef.Pkey.Names[0]
		} else {
			dedupColName = "(" + strings.Join(tableDef.Pkey.Names, ",") + ")"
		}

		for i, part := range tableDef.Pkey.Names {
			dedupColTypes[i] = tableDef.Cols[tableDef.Name2ColIndex[part]].Typ
		}

		oldPkPos := oldColName2Idx[tableDef.Name+"."+pkName]

		dedupJoinCtx := &plan.DedupJoinCtx{
			DedupBuildKeepLast: !multiKey,
		}
		if useMergedMainScan {
			captureList := make([]plan.OldColCapture, 0, len(requiredOldCols))
			for i, col := range tableDef.Cols {
				if !buildParentFKActions && !requiredOldCols[col.Name] {
					continue
				}
				placeholderPos := oldColName2Idx[tableDef.Name+"."+col.Name]
				captureList = append(captureList, plan.OldColCapture{
					BuildPlaceholder: plan.ColRef{
						RelPos: placeholderPos[0],
						ColPos: placeholderPos[1],
					},
					ProbeSource: plan.ColRef{
						RelPos: scanTag,
						ColPos: int32(i),
					},
				})
			}
			dedupJoinCtx.OldColCaptureList = captureList
		} else {
			dedupJoinCtx.OldColList = releaseKey(oldPkPos)
		}

		markValidationScan(scanNodeID)
		dedupJoinNode := &plan.Node{
			NodeType:          plan.Node_JOIN,
			Children:          []int32{scanNodeID, lastNodeID},
			JoinType:          plan.Node_DEDUP,
			OnList:            []*plan.Expr{joinCond},
			OnDuplicateAction: plan.Node_FAIL,
			DedupColName:      dedupColName,
			DedupColTypes:     dedupColTypes,
			DedupJoinCtx:      dedupJoinCtx,
		}

		lastNodeID = builder.appendNode(dedupJoinNode, bindCtx)
	}

	// detect unique key confliction
	for i, idxDef := range tableDef.Indexes {
		// A unique index whose key is statically NULL for this statement never conflicts
		// and is not stored, so it drives no conflict probe (matches the INSERT path).
		if !idxDef.Unique || skipUniqueIdx[i] {
			continue
		}

		idxTag := builder.genNewBindTag()
		builder.addNameByColRef(idxTag, idxTableDefs[i])

		idxScanNode := &plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     idxTableDefs[i],
			ObjRef:       idxObjRefs[i],
			BindingTags:  []int32{idxTag},
			ScanSnapshot: bindCtx.snapshot,
		}
		idxTableNodeID := builder.appendNode(idxScanNode, bindCtx)

		idxPkPos := idxTableDefs[i].Name2ColIndex[catalog.IndexTableIndexColName]
		pkTyp := idxTableDefs[i].Cols[idxPkPos].Typ

		leftExpr := &plan.Expr{
			Typ: pkTyp,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: idxTag,
					ColPos: idxPkPos,
				},
			},
		}

		rightExpr := &plan.Expr{
			Typ: pkTyp,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: fullProjTag,
					ColPos: colName2Idx[idxTableDefs[i].Name+"."+catalog.IndexTableIndexColName],
				},
			},
		}

		joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
			leftExpr,
			rightExpr,
		})

		var dedupColName string
		dedupColTypes := make([]plan.Type, len(idxDef.Parts))

		if len(idxDef.Parts) == 1 {
			dedupColName = idxDef.Parts[0]
		} else {
			dedupColName = "("
			for j, part := range idxDef.Parts {
				if j == 0 {
					dedupColName += catalog.ResolveAlias(part)
				} else {
					dedupColName += "," + catalog.ResolveAlias(part)
				}
			}
			dedupColName += ")"
		}

		for j, part := range idxDef.Parts {
			dedupColTypes[j] = tableDef.Cols[tableDef.Name2ColIndex[catalog.ResolveAlias(part)]].Typ
		}

		oldKeyPos := oldColName2Idx[idxTableDefs[i].Name+"."+catalog.IndexTableIndexColName]

		markValidationScan(idxTableNodeID)
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:          plan.Node_JOIN,
			Children:          []int32{idxTableNodeID, lastNodeID},
			JoinType:          plan.Node_DEDUP,
			OnList:            []*plan.Expr{joinCond},
			OnDuplicateAction: plan.Node_FAIL,
			DedupColName:      dedupColName,
			DedupColTypes:     dedupColTypes,
			DedupJoinCtx: &plan.DedupJoinCtx{
				DedupBuildKeepLast: !multiKey,
				OldColList:         releaseKey(oldKeyPos),
			},
		}, bindCtx)
	}

	// With no active key there are no stored rows or index entries to delete.
	if hasConflictKey {
		for i, idxDef := range tableDef.Indexes {
			idxTag := builder.genNewBindTag()
			builder.addNameByColRef(idxTag, idxTableDefs[i])

			idxScanNode := &plan.Node{
				NodeType:     plan.Node_TABLE_SCAN,
				TableDef:     idxTableDefs[i],
				ObjRef:       idxObjRefs[i],
				BindingTags:  []int32{idxTag},
				ScanSnapshot: bindCtx.snapshot,
			}
			idxTableNodeID := builder.appendNode(idxScanNode, bindCtx)

			oldColName2Idx[idxTableDefs[i].Name+"."+catalog.Row_ID] = [2]int32{idxTag, idxTableDefs[i].Name2ColIndex[catalog.Row_ID]}

			lookupColName := indexLookupColumnName(idxDef)
			idxPkPos := idxTableDefs[i].Name2ColIndex[lookupColName]
			pkTyp := idxTableDefs[i].Cols[idxPkPos].Typ

			leftExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxTag,
						ColPos: idxPkPos,
					},
				},
			}

			oldPkPos, ok := oldColName2Idx[idxTableDefs[i].Name+"."+lookupColName]
			if !ok {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "missing stored REPLACE key for index %s", idxDef.IndexName)
			}
			oldColName2Idx[idxTableDefs[i].Name+"."+lookupColName] = [2]int32{idxTag, idxTableDefs[i].Name2ColIndex[lookupColName]}

			rightExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: oldPkPos[0],
						ColPos: oldPkPos[1],
					},
				},
			}

			joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
				leftExpr,
				rightExpr,
			})

			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{lastNodeID, idxTableNodeID},
				JoinType: plan.Node_LEFT,
				OnList:   []*plan.Expr{joinCond},
			}, bindCtx)
		}
	}

	lockTargets := make([]*plan.LockTarget, 0)
	updateCtxList := make([]*plan.UpdateCtx, 0)

	finalProjTag := builder.genNewBindTag()
	finalProjList := make([]*plan.Expr, 0, len(tableDef.Cols)+len(tableDef.Indexes)*2)
	var newPkIdx int32

	// Position (within finalProjList) of the matched old row's PK, used to key the
	// irregular-index entries delete. For REPLACE the conflict may be on a non-PK
	// unique key, so the deleted row's PK can differ from the inserted row's PK.
	var replaceOldPkPos int32
	var replaceOldPkTyp plan.Type
	var replaceOldParentPos []int32
	oldParentColFinalPos := make(map[string]int32)

	{
		insertCols := make([]plan.ColRef, len(tableDef.Cols)-1)
		deleteCols := make([]plan.ColRef, 2)

		for i, col := range tableDef.Cols {
			finalColIdx := len(finalProjList)

			if col.Name != catalog.Row_ID {
				insertCols[i].RelPos = finalProjTag
				insertCols[i].ColPos = int32(finalColIdx)
			}

			colIdx := colName2Idx[tableDef.Name+"."+col.Name]
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: fullProjList[colIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: fullProjTag,
						ColPos: int32(colIdx),
					},
				},
			})

			if col.Name == tableDef.Pkey.PkeyColName {
				newPkIdx = int32(finalColIdx)
			}
		}

		lockTargets = append(lockTargets, &plan.LockTarget{
			TableId:            tableDef.TblId,
			ObjRef:             objRef,
			PrimaryColIdxInBat: newPkIdx,
			PrimaryColRelPos:   finalProjTag,
			PrimaryColTyp:      finalProjList[newPkIdx].Typ,
		})
		insertPkColIdx := int32(-1)
		for i, col := range insertCols {
			if col.ColPos == newPkIdx {
				insertPkColIdx = int32(i)
				break
			}
		}
		if insertPkColIdx < 0 {
			panic("replace main table primary key column not found in insert columns")
		}

		oldRowIdPos := oldColName2Idx[tableDef.Name+"."+catalog.Row_ID]
		deleteCols[0].RelPos = finalProjTag
		deleteCols[0].ColPos = int32(len(finalProjList))
		finalProjList = append(finalProjList, &plan.Expr{
			Typ: fullProjList[oldRowIdPos[1]].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: fullProjTag,
					ColPos: oldRowIdPos[1],
				},
			},
		})
		oldParentColFinalPos[catalog.Row_ID] = deleteCols[0].ColPos

		oldPkPos := oldColName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]
		deleteCols[1].RelPos = finalProjTag
		deleteCols[1].ColPos = int32(len(finalProjList))
		replaceOldPkPos = int32(len(finalProjList))
		replaceOldPkTyp = fullProjList[oldPkPos[1]].Typ
		if useMergedMainScan {
			// Merged-scan mode runs only when the table has no unique secondary
			// key, so every REPLACE conflict is a PRIMARY-key conflict and the
			// matched old row's PK equals the new row's PK. The captured old-PK
			// placeholder is not reliably materialized into the irregular-index
			// delete sink here, so key that delete on the (immutable) new PK at its
			// natural position instead. (The base-table MULTI_UPDATE delete keeps
			// using the captured old PK via deleteCols below.)
			replaceOldPkPos = newPkIdx
			replaceOldPkTyp = finalProjList[newPkIdx].Typ
		}
		lockTargets = append(lockTargets, &plan.LockTarget{
			TableId:            tableDef.TblId,
			ObjRef:             objRef,
			PrimaryColIdxInBat: int32(len(finalProjList)),
			PrimaryColRelPos:   finalProjTag,
			PrimaryColTyp:      finalProjList[newPkIdx].Typ,
		})
		finalProjList = append(finalProjList, &plan.Expr{
			Typ: fullProjList[oldPkPos[1]].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: fullProjTag,
					ColPos: oldPkPos[1],
				},
			},
		})
		oldParentColFinalPos[tableDef.Pkey.PkeyColName] = replaceOldPkPos
		updateCtxList = append(updateCtxList, &plan.UpdateCtx{
			ObjRef:                objRef,
			TableDef:              tableDef,
			InsertCols:            insertCols,
			DeleteCols:            deleteCols,
			SkipInsertOnNullPk:    true,
			InsertPkColIdx:        insertPkColIdx,
			CountDeleteAffectRows: true,
		})
	}

	orderedIndexPos := make([]int, len(tableDef.Indexes))
	for i := range orderedIndexPos {
		orderedIndexPos[i] = i
	}
	slices.SortStableFunc(orderedIndexPos, func(left, right int) int {
		return strings.Compare(
			tableDef.Indexes[left].IndexTableName,
			tableDef.Indexes[right].IndexTableName,
		)
	})
	for _, i := range orderedIndexPos {
		idxDef := tableDef.Indexes[i]
		if skipUniqueIdx[i] && !hasConflictKey {
			continue
		}
		newIdxPos, ok := colName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName]
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(), "missing new REPLACE key for index %s", idxDef.IndexName)
		}
		rawKey := rawIndexKey(idxDef)
		if !rawKey {
			key := GetColExpr(fullProjList[newIdxPos].Typ, fullProjTag, newIdxPos)
			newIdxPos = int32(len(finalProjList))
			finalProjList = append(finalProjList, key)
		}
		idxCtx := &plan.UpdateCtx{
			ObjRef:   idxObjRefs[i],
			TableDef: idxTableDefs[i],
			InsertCols: []plan.ColRef{
				{RelPos: finalProjTag, ColPos: newIdxPos},
				{RelPos: finalProjTag, ColPos: newPkIdx},
			},
		}
		updateCtxList = append(updateCtxList, idxCtx)
		if !hasConflictKey {
			continue
		}

		oldRowIdPos := int32(len(finalProjList))
		oldRowIDKey := idxTableDefs[i].Name + "." + catalog.Row_ID
		oldColRef, ok := oldColName2Idx[oldRowIDKey]
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(),
				"bind replace err, can not find old index rowid colName = %s", oldRowIDKey)
		}
		rowIDTyp := idxTableDefs[i].Cols[idxTableDefs[i].Name2ColIndex[catalog.Row_ID]].Typ
		finalProjList = append(finalProjList, GetColExpr(rowIDTyp, oldColRef[0], oldColRef[1]))

		oldIdxPos := int32(len(finalProjList))
		lookupColName := indexLookupColumnName(idxDef)
		lookupColIdx := idxTableDefs[i].Name2ColIndex[lookupColName]
		oldLookupKey := idxTableDefs[i].Name + "." + lookupColName
		oldColRef, ok = oldColName2Idx[oldLookupKey]
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(),
				"bind replace err, can not find old index lookup colName = %s", oldLookupKey)
		}
		finalProjList = append(finalProjList, GetColExpr(idxTableDefs[i].Cols[lookupColIdx].Typ, oldColRef[0], oldColRef[1]))
		if rawKey {
			oldParentColFinalPos[indexPrimaryPartName(idxDef)] = oldIdxPos
		}
		idxCtx.DeleteCols = []plan.ColRef{
			{RelPos: finalProjTag, ColPos: oldRowIdPos},
			{RelPos: finalProjTag, ColPos: oldIdxPos},
		}

		if idxDef.Unique {
			if !skipUniqueIdx[i] {
				lockTargets = append(lockTargets, &plan.LockTarget{
					TableId:            idxTableDefs[i].TblId,
					ObjRef:             idxObjRefs[i],
					PrimaryColIdxInBat: int32(newIdxPos),
					PrimaryColRelPos:   finalProjTag,
					PrimaryColTyp:      finalProjList[newIdxPos].Typ,
				})
			}
			lockTargets = append(lockTargets, &plan.LockTarget{
				TableId:            idxTableDefs[i].TblId,
				ObjRef:             idxObjRefs[i],
				PrimaryColIdxInBat: int32(oldIdxPos),
				PrimaryColRelPos:   finalProjTag,
				PrimaryColTyp:      finalProjList[oldIdxPos].Typ,
			})
		}
	}

	if len(routing) > 0 {
		main := updateCtxList[0]
		for i, pos := range routing {
			ref := main.InsertCols[pos]
			var route *Expr
			switch {
			case multiKey:
				// Each action already carries its own routing image.
				slot := len(fullProjList) - len(routing) + i
				route = GetColExpr(fullProjList[slot].Typ, fullProjTag, int32(slot))
			case len(oldRouting) > 0:
				old, ok := oldColName2Idx[tableDef.Name+"."+tableDef.Cols[pos].Name]
				if !ok {
					return 0, moerr.NewInternalErrorf(builder.GetContext(), "missing stored REPLACE routing column %s", tableDef.Cols[pos].Name)
				}
				route, err = builder.replaceDeleteRoute(
					finalProjList[main.DeleteCols[0].ColPos],
					GetColExpr(tableDef.Cols[pos].Typ, old[0], old[1]),
					finalProjList[ref.ColPos],
				)
				if err != nil {
					return 0, err
				}
			}
			if route != nil {
				ref = plan.ColRef{RelPos: finalProjTag, ColPos: int32(len(finalProjList))}
				finalProjList = append(finalProjList, route)
			}
			main.PartitionCols = append(main.PartitionCols, ref)
		}
		if len(oldRouting) > 0 {
			for _, pos := range routing {
				main.PartitionCols = append(main.PartitionCols, main.InsertCols[pos])
			}
		} else if len(routing) > 1 {
			// Identical composite layouts prune just once.
			main.PartitionCols = append(main.PartitionCols, main.PartitionCols...)
		}
	}

	if buildParentFKActions {
		// Append the auxiliary old-parent image after every existing DML/index
		// column. Native index keys rely on the legacy prefix positions above.
		replaceOldParentPos = make([]int32, len(tableDef.Cols))
		for i, col := range tableDef.Cols {
			if finalPos, ok := oldParentColFinalPos[col.Name]; ok {
				replaceOldParentPos[i] = finalPos
				continue
			}
			oldPos, ok := oldColName2Idx[tableDef.Name+"."+col.Name]
			if !ok {
				return 0, moerr.NewInternalErrorf(builder.GetContext(),
					"bind replace err, can not find old parent column %s", col.Name)
			}
			replaceOldParentPos[i] = int32(len(finalProjList))
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: fullProjList[oldPos[1]].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: fullProjTag,
					ColPos: oldPos[1],
				}},
			})
		}
	}

	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: finalProjList,
		BindingTags: []int32{finalProjTag},
	}, bindCtx)

	// Index maintenance must consume the same locked actions as MULTI_UPDATE.
	// Only synchronous indexes have a receiver for these extra source steps.
	var synchronous []*plan.IndexDef
	for _, idx := range irregularIndexes {
		sync, _, err := syncIrregularIndex(idx)
		if err != nil {
			return 0, err
		}
		if sync {
			synchronous = append(synchronous, idx)
		}
	}
	if len(lockTargets) > 0 && !buildParentFKActions {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_LOCK_OP,
			Children: []int32{lastNodeID},
			TableDef: tableDef,
			// LOCK_OP is a pass-through node. Keep the projection tag so a
			// following shared SINK can remap every requested column correctly.
			BindingTags: []int32{finalProjTag},
			LockTargets: lockTargets,
		}, bindCtx)
		if len(synchronous) > 0 {
			builder.preserveReplaceLockOutput(lastNodeID)
		}
		applyLockTableFallback(builder)
	}

	if len(replaceOldParentPos) > 0 {
		// Execute parent-side FK actions from the same evaluated and locked old-row
		// set consumed by MULTI_UPDATE. This supports VALUES parameters/functions
		// and REPLACE SELECT/TABLE without serializing their AST into background SQL.
		evaluatedSinkID := appendSinkNode(builder, bindCtx, lastNodeID)
		if builder.preserveSinkProjection == nil {
			builder.preserveSinkProjection = make(map[int32]struct{})
		}
		builder.preserveSinkProjection[evaluatedSinkID] = struct{}{}
		evaluatedStep := builder.appendStep(evaluatedSinkID)

		lockedSourceID := appendSinkScanNode(builder, bindCtx, evaluatedStep)
		builder.qry.Nodes[lockedSourceID].BindingTags = []int32{finalProjTag}
		lockedSourceID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_LOCK_OP,
			Children:    []int32{lockedSourceID},
			TableDef:    tableDef,
			BindingTags: []int32{finalProjTag},
			LockTargets: lockTargets,
		}, bindCtx)
		builder.preserveReplaceLockOutput(lockedSourceID)
		applyLockTableFallback(builder)

		sharedSinkID := appendSinkNode(builder, bindCtx, lockedSourceID)
		builder.preserveSinkProjection[sharedSinkID] = struct{}{}
		sharedStep := builder.appendStep(sharedSinkID)

		actionSourceID := appendSinkScanNode(builder, bindCtx, sharedStep)
		actionInputTag := builder.genNewBindTag()
		builder.qry.Nodes[actionSourceID].BindingTags = []int32{actionInputTag}
		if multiKey {
			actionSourceID, err = builder.filterReplaceAction(bindCtx, actionSourceID, oldParentColFinalPos[catalog.Row_ID])
			if err != nil {
				return 0, err
			}
		}
		actionTag := builder.genNewBindTag()
		actionProjection := make([]*plan.Expr, len(tableDef.Cols))
		for i, col := range tableDef.Cols {
			actionProjection[i] = &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: actionInputTag,
					ColPos: replaceOldParentPos[i],
				}},
			}
		}
		actionSourceID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{actionSourceID},
			ProjectList: actionProjection,
			BindingTags: []int32{actionTag},
		}, bindCtx)
		actionSinkID := appendSinkNode(builder, bindCtx, actionSourceID)
		builder.preserveSinkProjection[actionSinkID] = struct{}{}
		actionStep := builder.appendStep(actionSinkID)

		// tableDef keeps only regular indexes. A self-referencing action reuses
		// delCtx.tableDef as its child and must maintain the irregular ones too.
		actionTableDef := CloneTableDefForPlan(tableDef, true)
		actionTableDef.Indexes = append(slices.Clone(tableDef.Indexes), irregularIndexes...)
		delCtx := getDmlPlanCtx()
		delCtx.objRef = objRef
		delCtx.tableDef = actionTableDef
		delCtx.sourceStep = actionStep
		delCtx.rowIdPos = int(tableDef.Name2ColIndex[catalog.Row_ID])
		delCtx.skipTargetDelete = true
		if cascade != nil {
			err = builder.buildCyclicReplaceCascade(bindCtx, delCtx, actionTag, sharedStep, cascade)
		} else {
			builder.deleteFKActions = &deleteForeignKeyActions{
				explicitStep:   actionStep,
				explicitRowIDs: map[uint64][]int32{tableDef.TblId: {int32(delCtx.rowIdPos)}},
				preRemap:       true,
			}
			defer func() {
				builder.deleteFKActions = nil
			}()
			err = buildDeletePlans(builder.compCtx, builder, bindCtx, delCtx)
			if err == nil {
				err = builder.deleteFKActions.buildSetNullUpdates(builder.compCtx, builder, bindCtx)
			}
		}
		if err == nil && len(builder.deferredGeneratedFkGuards) > 0 {
			newColPos := make(map[string]int32, len(tableDef.Cols))
			for _, col := range tableDef.Cols {
				if pos, ok := colName2Idx[tableDef.Name+"."+col.Name]; ok {
					newColPos[col.Name] = pos
				}
			}
			err = builder.flushDeferredGeneratedFkGuards(&replaceTargetInfo{
				tblID:       tableDef.TblId,
				oldStep:     actionStep,
				oldRowIDPos: int32(delCtx.rowIdPos),
				newStep:     sharedStep,
				newColPos:   newColPos,
			})
		}
		builder.deleteFKActions = nil
		putDmlPlanCtx(delCtx)
		if err != nil {
			return 0, err
		}

		lastNodeID = appendSinkScanNode(builder, bindCtx, sharedStep)
		builder.qry.Nodes[lastNodeID].BindingTags = []int32{finalProjTag}
	}

	if len(synchronous) > 0 {
		lastNodeID, err = builder.appendOnDupIrregularMaintSource(
			bindCtx, lastNodeID, finalProjTag, replaceOldPkPos, replaceOldPkTyp,
			-1, -1, -1, synchronous, nil, -1, nil, tableDef, objRef)
		if err != nil {
			return 0, err
		}
		if multiKey {
			// Tokenizers and vector builders must never see placeholder images.
			source := builder.irregularMaintSourceStep
			builder.irregularMaintSourceStep, err = builder.replaceActionStep(bindCtx, source, newPkIdx)
			if err != nil {
				return 0, err
			}
			builder.irregularMaintDeleteStep, err = builder.replaceActionStep(bindCtx, source, oldParentColFinalPos[catalog.Row_ID])
			if err != nil {
				return 0, err
			}
		}
	}

	// Self-referencing FK constraint checks are handled by DetectSqls (generated in
	// bindAndOptimizeReplaceQuery) which run after the REPLACE execution to verify
	// that no child rows reference deleted parent rows.

	lastNodeID, err = appendAsyncDatalinkAdmission(builder, bindCtx, tableDef, dmlCtx.asyncDatalinkColumns[0], lastNodeID, finalProjTag, func(name string) (int32, bool) { pos, ok := colName2Idx[tableDef.Name+"."+name]; return pos, ok }, nil)
	if err != nil {
		return 0, err
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:      plan.Node_MULTI_UPDATE,
		Children:      []int32{lastNodeID},
		BindingTags:   []int32{builder.genNewBindTag()},
		UpdateCtxList: updateCtxList,
	}, bindCtx)

	return lastNodeID, nil
}

// A LOCK feeding a shared sink must pass through the complete action
// projection, including columns that are not lock targets.
func (builder *QueryBuilder) preserveReplaceLockOutput(id int32) {
	if builder.preserveLockProjection == nil {
		builder.preserveLockProjection = make(map[int32]struct{})
	}
	builder.preserveLockProjection[id] = struct{}{}
}

func ensureName2ColIndexForReplace(tableDef *TableDef) {
	if len(tableDef.Name2ColIndex) > 0 {
		return
	}
	tableDef.Name2ColIndex = make(map[string]int32, len(tableDef.Cols))
	for colIdx, col := range tableDef.Cols {
		tableDef.Name2ColIndex[col.Name] = int32(colIdx)
	}
}

// ValidatePartitionOption requires PRE_INSERT to check every assigned input
// before key arbitration. Only the partition method is stable across ADD/DROP
// PARTITION. The operator reads the predicates in the executing transaction.
const ValidatePartitionOption = "validate_partition"

func (builder *QueryBuilder) replaceNeedsPartitionCheck(table *TableDef) (bool, error) {
	proc := builder.compCtx.GetProcess()
	meta, err := proc.GetPartitionService().GetPartitionMetadata(builder.GetContext(), table.TblId, proc.GetTxnOperator())
	if err != nil {
		return false, err
	}
	if len(meta.Partitions) == 0 {
		return false, moerr.NewInternalErrorf(builder.GetContext(), "missing partition metadata for %s", table.Name)
	}
	// HASH and KEY cover the entire input domain.
	return meta.Method == partition.PartitionMethod_List || meta.Method == partition.PartitionMethod_Range, nil
}

func (builder *QueryBuilder) appendNodesForReplaceStmt(
	bindCtx *BindContext,
	lastNodeID int32,
	tableDef *TableDef,
	objRef *ObjectRef,
	insertColToExpr map[string]*Expr,
) (int32, map[string]int32, []bool, error) {
	colCount := len(tableDef.Cols)
	colName2Idx := make(map[string]int32, colCount+len(tableDef.Indexes)*2)

	projList1 := make([]*plan.Expr, 0, colCount-1)
	projList2 := make([]*plan.Expr, 0, colCount-1)
	projTag1 := builder.genNewBindTag()
	preInsertTag := builder.genNewBindTag()

	var (
		compPkeyExpr    *plan.Expr
		clusterByExpr   *plan.Expr
		hasAutoCol      bool
		hasZeroTemporal bool
	)

	columnIsNull := make(map[string]bool, colCount)
	hasCompClusterBy := tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name)
	colIdxToProjPos := make(map[int32]int32, colCount)
	genColIdxToProj1Pos := make(map[int]int, colCount)
	genColIdxToProj2Pos := make(map[int]int, colCount)
	generatedColIdxs := make([]int, 0)
	columnExprs := make(map[int32]*plan.Expr, colCount)
	materializeCols := make(map[int32]bool, colCount)
	materializeOrder := make([]int32, 0, colCount)

	for i, col := range tableDef.Cols {
		hasAutoCol = hasAutoCol || col.Typ.AutoIncr
		if _, ok := types.ZeroTemporalText(types.T(col.Typ.Id)); ok {
			hasZeroTemporal = true
		}
		if oldExpr, exists := insertColToExpr[col.Name]; exists {
			if !col.Typ.AutoIncr && replaceExprAlwaysStaticNull(oldExpr, builder.qry, 0) {
				columnIsNull[col.Name] = true
			}
			colIdxToProjPos[int32(i)] = int32(len(projList1))
			projList2 = append(projList2, &plan.Expr{
				Typ: oldExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: projTag1,
						ColPos: int32(len(projList1)),
					},
				},
			})
			projList1 = append(projList1, oldExpr)
			columnExprs[int32(i)] = oldExpr
			if exprHasLocalColumnRef(oldExpr) {
				materializeCols[int32(i)] = true
				materializeOrder = append(materializeOrder, int32(i))
			}
		} else if col.Name == catalog.Row_ID {
			continue
		} else if col.Name == catalog.CPrimaryKeyColName {
			compPkeyExpr = makeCompPkeyExpr(tableDef, tableDef.Name2ColIndex)
			projList2 = append(projList2, &plan.Expr{
				Typ: compPkeyExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: preInsertTag,
						ColPos: 0,
					},
				},
			})
		} else if hasCompClusterBy && col.Name == tableDef.ClusterBy.Name {
			clusterByExpr = makeClusterByExpr(tableDef, tableDef.Name2ColIndex)
			projList2 = append(projList2, &plan.Expr{
				Typ: clusterByExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: preInsertTag,
						ColPos: 0,
					},
				},
			})
		} else if col.GeneratedCol != nil {
			// MatrixOne currently materializes both STORED and VIRTUAL generated columns on write.
			// Defer them until base/default columns are in projList1 so forward references resolve.
			genColIdxToProj1Pos[i] = len(projList1)
			genColIdxToProj2Pos[i] = len(projList2)
			generatedColIdxs = append(generatedColIdxs, i)
			projList1 = append(projList1, nil)
			projList2 = append(projList2, nil)
		} else {
			defExpr, err := getDefaultExprForAssignment(builder.GetContext(), col, tableDef.DbName, builder.compCtx.GetProcess(), false)
			if err != nil {
				return 0, nil, nil, err
			}

			if !col.Typ.AutoIncr {
				if lit := defExpr.GetLit(); lit != nil {
					if lit.Isnull {
						columnIsNull[col.Name] = true
					}
				}
			}

			colIdxToProjPos[int32(i)] = int32(len(projList1))
			projList2 = append(projList2, &plan.Expr{
				Typ: defExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: projTag1,
						ColPos: int32(len(projList1)),
					},
				},
			})
			projList1 = append(projList1, defExpr)
			columnExprs[int32(i)] = defExpr
			if exprHasLocalColumnRef(defExpr) {
				materializeCols[int32(i)] = true
				materializeOrder = append(materializeOrder, int32(i))
			}
		}

		colName2Idx[tableDef.Name+"."+col.Name] = int32(i)
	}

	for _, i := range generatedColIdxs {
		col := tableDef.Cols[i]
		genExpr, err := builder.applyGeneratedColumnAssignmentCast(
			DeepCopyExpr(col.GeneratedCol.Expr),
			false,
		)
		if err != nil {
			return 0, nil, nil, err
		}
		proj1Pos := genColIdxToProj1Pos[i]
		columnExprs[int32(i)] = genExpr
		colIdxToProjPos[int32(i)] = int32(proj1Pos)
		projList2[genColIdxToProj2Pos[i]] = &plan.Expr{
			Typ: genExpr.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: projTag1,
					ColPos: int32(proj1Pos),
				},
			},
		}
	}

	for _, i := range generatedColIdxs {
		genExpr := columnExprs[int32(i)]
		proj1Pos := genColIdxToProj1Pos[i]
		needsStage := false
		for _, refIdx := range collectRefColPos(genExpr) {
			if materializeCols[refIdx] ||
				(refIdx >= 0 && int(refIdx) < len(tableDef.Cols) && tableDef.Cols[refIdx].GeneratedCol != nil) {
				needsStage = true
				break
			}
		}
		if !needsStage && exprHasLocalColumnRef(genExpr) {
			volatileDependency, err := hasVolatileLocalDependency(
				builder.GetContext(), int32(i), columnExprs, materializeCols,
			)
			if err != nil {
				return 0, nil, nil, err
			}
			needsStage = volatileDependency
		}
		if needsStage {
			materializeCols[int32(i)] = true
			materializeOrder = append(materializeOrder, int32(i))
		} else {
			inlineGeneratedColExpr(genExpr, colIdxToProjPos, projList1)
			projList1[proj1Pos] = genExpr
		}
	}

	tmpCtx := NewBindContext(builder, bindCtx)
	lastNodeID, materializedTag, err := builder.appendMaterializedExprProjections(
		tmpCtx,
		lastNodeID,
		projTag1,
		projList1,
		colIdxToProjPos,
		columnExprs,
		materializeCols,
		materializeOrder,
	)
	if err != nil {
		return 0, nil, nil, err
	}
	for _, expr := range projList2 {
		replaceColRefTag(expr, projTag1, materializedTag)
	}

	// A later conflict can discard an input before MULTI_UPDATE sees it.
	// Check the supplied image here, leaving auto-increment NULLs to PRE_INSERT.
	lastNodeID, err = builder.appendInsertInputNotNullAssertions(tmpCtx, tableDef, lastNodeID, colIdxToProjPos)
	if err != nil {
		return 0, nil, nil, err
	}

	validIndexes, _ := getValidIndexes(tableDef)
	tableDef.Indexes = validIndexes

	skipUniqueIdx := make([]bool, len(tableDef.Indexes))
	pkName := tableDef.Pkey.PkeyColName
	hasConflictKey := pkName != catalog.FakePrimaryKeyColName
	pkPos := tableDef.Name2ColIndex[pkName]
	for i, idxDef := range tableDef.Indexes {
		// A unique index encodes its key with serial(...), which is NULL as soon as ANY
		// part is NULL; such a key never conflicts (MySQL: NULL never conflicts on a
		// unique key) and is never stored in the index table. Skip it when ANY part is
		// statically NULL, not only when every part is. Non-unique indexes use
		// serial_full (NULL preserved) and are never skipped here.
		if idxDef.Unique {
			for _, part := range idxDef.Parts {
				if columnIsNull[catalog.ResolveAlias(part)] {
					skipUniqueIdx[i] = true
					break
				}
			}
			hasConflictKey = hasConflictKey || !skipUniqueIdx[i]
		}

		idxTableName := idxDef.IndexTableName
		colName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = pkPos
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		if err != nil {
			return 0, nil, nil, err
		}
		if idxDef.KeyFormat == collation.KeyFormatV1 && len(idxDef.Parts) == 1 {
			rawPart := indexPrimaryRawPart(idxDef)
			partName := catalog.ResolveAlias(rawPart)
			partPos := colName2Idx[tableDef.Name+"."+partName]
			idxExpr, err := builder.makeDMLIndexPartExpr(projList2[partPos], tableDef.Cols[tableDef.Name2ColIndex[partName]].Typ, rawPart, prefixLengths, idxDef)
			if err != nil {
				return 0, nil, nil, err
			}
			idxExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{idxExpr})
			if err != nil {
				return 0, nil, nil, err
			}
			colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(projList2))
			projList2 = append(projList2, idxExpr)
		} else if !indexTableStoresSerializedKey(idxDef) {
			rawPart := indexPrimaryRawPart(idxDef)
			partName := catalog.ResolveAlias(rawPart)
			partPos := colName2Idx[tableDef.Name+"."+partName]
			if indexPartPrefixLength(rawPart, prefixLengths) > 0 {
				idxExpr, err := builder.makeDMLIndexPartExpr(projList2[partPos], tableDef.Cols[tableDef.Name2ColIndex[partName]].Typ, rawPart, prefixLengths, idxDef)
				if err != nil {
					return 0, nil, nil, err
				}
				colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(projList2))
				projList2 = append(projList2, idxExpr)
			} else {
				colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = partPos
			}
		} else {
			argsLen := len(idxDef.Parts)
			args := make([]*plan.Expr, argsLen)

			var colPos int32
			var ok bool
			for k := 0; k < argsLen; k++ {
				rawPart := idxDef.Parts[k]
				partName := catalog.ResolveAlias(rawPart)
				if colPos, ok = colName2Idx[tableDef.Name+"."+partName]; !ok {
					errMsg := fmt.Sprintf("bind insert err, can not find colName = %s", rawPart)
					return 0, nil, nil, moerr.NewInternalError(builder.GetContext(), errMsg)
				}
				if (idxDef.KeyFormat == collation.KeyFormatV1 && !idxDef.Unique) || indexPartPrefixLength(rawPart, prefixLengths) > 0 {
					args[k], err = builder.makeDMLIndexPartExpr(projList2[colPos], tableDef.Cols[tableDef.Name2ColIndex[partName]].Typ, rawPart, prefixLengths, idxDef)
					if err != nil {
						return 0, nil, nil, err
					}
				} else {
					args[k] = DeepCopyExpr(projList2[colPos])
				}
			}

			var idxExpr *plan.Expr
			if idxDef.KeyFormat == collation.KeyFormatV1 {
				idxExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, args)
				if err != nil {
					return 0, nil, nil, err
				}
			} else {
				idxExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), indexTableStoredKeySerialFunc(idxDef), args)
				if err != nil {
					return 0, nil, nil, err
				}
			}
			colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(projList2))
			projList2 = append(projList2, idxExpr)
		}
	}

	// A displaced input can delete a stored row without reaching the writer.
	// PRE_INSERT checks temporal values using the SQL mode at execution time.
	mayDisplace := hasConflictKey && !builder.replaceSingleValue(lastNodeID)
	validatePartition := false
	if mayDisplace && features.IsPartitioned(tableDef.FeatureFlag) {
		validatePartition, err = builder.replaceNeedsPartitionCheck(tableDef)
		if err != nil {
			return 0, nil, nil, err
		}
	}
	if hasAutoCol || compPkeyExpr != nil || clusterByExpr != nil || validatePartition || (mayDisplace && hasZeroTemporal) {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_PRE_INSERT,
			Children: []int32{lastNodeID},
			PreInsertCtx: &plan.PreInsertCtx{
				Ref:           objRef,
				TableDef:      tableDef,
				HasAutoCol:    hasAutoCol,
				CompPkeyExpr:  compPkeyExpr,
				ClusterByExpr: clusterByExpr,
			},
			BindingTags: []int32{preInsertTag},
		}, tmpCtx)
		if validatePartition {
			builder.qry.Nodes[lastNodeID].ExtraOptions = ValidatePartitionOption
		}
	}

	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projList2,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{builder.genNewBindTag()},
	}, tmpCtx)

	return lastNodeID, colName2Idx, skipUniqueIdx, nil
}

func replaceExprAlwaysStaticNull(expr *plan.Expr, query *plan.Query, depth int) bool {
	if expr == nil || query == nil || depth > 32 {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.GetIsnull()
	}
	if colRef := expr.GetCol(); colRef != nil {
		node := replaceNodeByTag(query, colRef.GetRelPos())
		if node == nil {
			return false
		}
		colPos := int(colRef.GetColPos())
		switch node.GetNodeType() {
		case plan.Node_PROJECT:
			if colPos < 0 || colPos >= len(node.GetProjectList()) {
				return false
			}
			return replaceExprAlwaysStaticNull(node.GetProjectList()[colPos], query, depth+1)
		case plan.Node_VALUE_SCAN:
			rowsetData := node.GetRowsetData()
			if rowsetData == nil || colPos < 0 || colPos >= len(rowsetData.GetCols()) {
				return false
			}
			colData := rowsetData.GetCols()[colPos]
			if colData == nil || len(colData.GetData()) == 0 {
				return false
			}
			for _, rowExpr := range colData.GetData() {
				if rowExpr == nil || !replaceExprAlwaysStaticNull(rowExpr.GetExpr(), query, depth+1) {
					return false
				}
			}
			return true
		}
	}
	if fn := expr.GetF(); fn != nil {
		args := fn.GetArgs()
		if len(args) == 1 && replaceFunctionPreservesNull(fn) {
			return replaceExprAlwaysStaticNull(args[0], query, depth+1)
		}
	}
	return false
}

func replaceNodeByTag(query *plan.Query, tag int32) *plan.Node {
	for _, node := range query.GetNodes() {
		for _, bindingTag := range node.GetBindingTags() {
			if bindingTag == tag {
				return node
			}
		}
	}
	return nil
}

func replaceFunctionPreservesNull(fn *plan.Function) bool {
	if fn == nil || fn.GetFunc() == nil {
		return false
	}
	return strings.Contains(strings.ToLower(fn.GetFunc().GetObjName()), "cast")
}
