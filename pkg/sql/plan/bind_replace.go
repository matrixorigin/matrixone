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
	"maps"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

func (builder *QueryBuilder) bindReplace(stmt *tree.Replace, bindCtx *BindContext) (int32, error) {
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

	// Capture irregular (IVF/fulltext/master) indexes before appendNodesForReplaceStmt
	// strips them from the 1:1 dedup+MULTI_UPDATE plan; REPLACE maintains them with
	// the same modern delete-old + insert-new sink-fanout as ODKU (issue #25000).
	// MASTER now has full synchronous modern maintenance (delete-by-pk + insert),
	// same as IVF/fulltext. HNSW/CAGRA/IVF-PQ are cron-maintained.
	tableDef := dmlCtx.tableDefs[0]

	irregularIndexes := getIrregularIndexes(tableDef)

	lastNodeID, colName2Idx, skipUniqueIdx, err := builder.initInsertReplaceStmt(bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], true, stmt.IsSetFormat)
	if err != nil {
		return 0, err
	}

	return builder.appendDedupAndMultiUpdateNodesForBindReplace(bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, irregularIndexes)
}

func (builder *QueryBuilder) appendDedupAndMultiUpdateNodesForBindReplace(
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	lastNodeID int32,
	colName2Idx map[string]int32,
	skipUniqueIdx []bool,
	irregularIndexes []*plan.IndexDef,
) (int32, error) {
	objRef := dmlCtx.objRefs[0]
	tableDef := dmlCtx.tableDefs[0]
	pkName := tableDef.Pkey.PkeyColName

	isFakePK := pkName == catalog.FakePrimaryKeyColName

	selectNode := builder.qry.Nodes[lastNodeID]
	selectTag := selectNode.BindingTags[0]

	uniqueCount := 0
	for i, idx := range tableDef.Indexes {
		if idx.Unique && !skipUniqueIdx[i] {
			uniqueCount++
		}
	}
	hasUniqueIdx := uniqueCount > 0
	needsOldIndexMaintenance := !isFakePK || hasUniqueIdx
	multipleKeys := uniqueCount > 1 || !isFakePK && hasUniqueIdx
	multiRow := !builder.odkuSourceAtMostOne(lastNodeID)
	markWinners := multipleKeys && multiRow

	// Validate the final replacement-row image before looking up or deleting any
	// conflicting old rows. appendNodesForReplaceStmt has already applied defaults,
	// assignment casts, generated columns, and PRE_INSERT processing, so CHECK sees
	// the same values that MULTI_UPDATE would write.
	var err error
	lastNodeID, err = appendCheckConstraintPlan(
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
	selectNode = builder.qry.Nodes[lastNodeID]

	// Decide input conflicts before a snapshot join can reorder or fan out
	// rows. Per-key DEDUP alone can drop a row before its other claims are
	// observed. Single-key replacements still need only the original DEDUP.
	inputWidth := len(selectNode.ProjectList)
	if markWinners {
		cols := getProjectionByLastNodeWithTag(builder, lastNodeID, selectTag)
		var keys []*plan.Expr
		if !isFakePK {
			keys = append(keys, constraintKey(tableDef, tableDef.Pkey.Names, cols[colName2Idx[tableDef.Name+"."+pkName]]))
		}
		for i, idx := range tableDef.Indexes {
			if idx.Unique && !skipUniqueIdx[i] {
				key := cols[colName2Idx[idx.IndexTableName+"."+catalog.IndexTableIndexColName]]
				keys = append(keys, constraintKey(tableDef, idx.Parts, key))
			}
		}
		selectTag = builder.genNewBindTag()
		lastNodeID = builder.projectInsertRows(bindCtx, lastNodeID, selectTag, cols, keys, &plan.UpdateUniqueCtx{KeepLast: true})
		selectNode = builder.qry.Nodes[lastNodeID]
	}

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
	fullProjList := make([]*plan.Expr, inputWidth, inputWidth+len(tableDef.Cols))
	for i, expr := range selectNode.ProjectList[:inputWidth] {
		fullProjList[i] = GetColExpr(expr.Typ, selectTag, int32(i))
	}

	idxObjRefs := make([]*plan.ObjectRef, len(tableDef.Indexes))
	idxTableDefs := make([]*plan.TableDef, len(tableDef.Indexes))

	oldColName2Idx := make(map[string][2]int32, len(tableDef.Cols)+len(tableDef.Indexes)*2)

	// get old columns from existing main table
	//
	// Real-PK path: skip the LEFT JOIN entirely. The old columns are filled as
	// NULL placeholders here and later captured on-the-fly by the PK DEDUP JOIN
	// from the same main-table scan that performs conflict detection
	// (OldColCaptureList is populated below). This merges the two main-table
	// scans (LEFT JOIN + DEDUP JOIN) into one.
	//
	// Fake-PK tables take a separate branch: the main-table scan there
	// co-exists with index-table scans, so no merge is possible and we keep the
	// legacy LEFT JOIN path unchanged.
	// Merged-scan only works when every index is single-part. Multi-part
	// indexes require serial(old_c1, old_c2, ...) which needs an intermediate
	// PROJECT after capture — deferred to a follow-up PR.
	hasMultiPartIdx := false
	if !isFakePK {
		for _, idxDef := range tableDef.Indexes {
			if len(idxDef.Parts) > 1 {
				hasMultiPartIdx = true
				break
			}
		}
	}
	// Merged-scan is disabled when the table has unique secondary indexes because
	// a unique-key conflict (without a PK conflict) requires the LEFT JOIN to
	// retrieve old-row columns for deletion. The merged-scan path only captures
	// old columns on PK conflict, leaving them NULL when only a UK conflicts.
	// Merged capture reuses the incoming PK for secondary deletes. A zero
	// conflict can have a different physical PK, so fetch the actual old key.
	useMergedMainScan := !isFakePK && !hasMultiPartIdx && !hasUniqueIdx && !hasFloatPart(tableDef, tableDef.Pkey.Names)
	if isFakePK && !hasUniqueIdx {
		// No PK/UK: use NULL expressions for old columns so MULTI_UPDATE only inserts
		for _, col := range tableDef.Cols {
			oldColName2Idx[tableDef.Name+"."+col.Name] = [2]int32{fullProjTag, int32(len(fullProjList))}
			fullProjList = append(fullProjList, &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{Isnull: true},
				},
			})
		}

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: fullProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{fullProjTag},
		}, bindCtx)
	} else if useMergedMainScan {
		// Real-PK path: fill fullProjList old-col slots with NULL literals.
		// The PK DEDUP JOIN below will capture the real values from its own
		// main-table scan via OldColCaptureList. Only tables with exclusively
		// single-part indexes reach here (see hasMultiPartIdx guard above), so
		// no serial() slots are needed.
		for _, col := range tableDef.Cols {
			oldColName2Idx[tableDef.Name+"."+col.Name] = [2]int32{fullProjTag, int32(len(fullProjList))}
			fullProjList = append(fullProjList, &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{Isnull: true},
				},
			})
		}

		var err error
		for i, idxDef := range tableDef.Indexes {
			if skipUniqueIdx[i] && !needsOldIndexMaintenance {
				continue
			}
			idxObjRefs[i], idxTableDefs[i], err = builder.compCtx.ResolveIndexTableByRef(objRef, idxDef.IndexTableName, bindCtx.snapshot)
			if err != nil {
				return 0, err
			}
			ensureName2ColIndexForReplace(idxTableDefs[i])

			// Spatial indexes look up the old index-table row via the primary
			// column (indexLookupColumnName returns IndexTablePrimaryColName).
			// Map it to the main-table PK so capture resolves to the correct
			// column.
			oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTablePrimaryColName] = oldColName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]

			if !indexTableStoresSerializedKey(idxDef) {
				// Single-part (non-serialized): alias the idx-col lookup to
				// the raw captured column. Use indexPrimaryPartName to
				// resolve aliases consistently with the legacy path.
				oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] = oldColName2Idx[tableDef.Name+"."+indexPrimaryPartName(idxDef)]
			}
			// Multi-part non-spatial indexes are excluded by hasMultiPartIdx guard above.
		}

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: fullProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{fullProjTag},
		}, bindCtx)
	} else {
		oldScanTag := builder.genNewBindTag()

		builder.addNameByColRef(oldScanTag, tableDef)

		oldScanNodeID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     CloneTableDefForPlan(tableDef, true),
			ObjRef:       objRef,
			BindingTags:  []int32{oldScanTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)

		for i, col := range tableDef.Cols {
			oldColName2Idx[tableDef.Name+"."+col.Name] = [2]int32{fullProjTag, int32(len(fullProjList))}
			fullProjList = append(fullProjList, &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: oldScanTag,
						ColPos: int32(i),
					},
				},
			})
		}

		for i, idxDef := range tableDef.Indexes {
			if skipUniqueIdx[i] && !needsOldIndexMaintenance {
				continue
			}
			prefixLengths, err := indexPartTransforms(idxDef)
			if err != nil {
				return 0, err
			}
			idxObjRefs[i], idxTableDefs[i], err = builder.compCtx.ResolveIndexTableByRef(objRef, idxDef.IndexTableName, bindCtx.snapshot)
			if err != nil {
				return 0, err
			}
			ensureName2ColIndexForReplace(idxTableDefs[i])
			oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTablePrimaryColName] = oldColName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]

			if !indexTableStoresSerializedKey(idxDef) {
				partName := indexPrimaryPartName(idxDef)
				if prefixLengths[partName] != 0 {
					colIdx := tableDef.Name2ColIndex[partName]
					partExpr := &plan.Expr{
						Typ: tableDef.Cols[colIdx].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{RelPos: oldScanTag, ColPos: colIdx},
						},
					}
					idxExpr, err := builder.makeIndexPartExprFromInputExpr(partExpr, partName, prefixLengths)
					if err != nil {
						return 0, err
					}
					oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] = [2]int32{
						fullProjTag, int32(len(fullProjList)),
					}
					fullProjList = append(fullProjList, idxExpr)
				} else {
					oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] = oldColName2Idx[tableDef.Name+"."+partName]
				}
			} else {
				args := make([]*plan.Expr, len(idxDef.Parts))
				for j, part := range idxDef.Parts {
					partName := catalog.ResolveAlias(part)
					colIdx := tableDef.Name2ColIndex[partName]
					args[j] = &plan.Expr{
						Typ: tableDef.Cols[colIdx].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: oldScanTag,
								ColPos: colIdx,
							},
						},
					}
					if prefixLengths[partName] != 0 {
						args[j], err = builder.makeIndexPartExprFromInputExpr(args[j], partName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}
				}

				idxExpr := args[0]
				if len(idxDef.Parts) > 1 {
					funcName := "serial"
					if !idxDef.Unique {
						funcName = "serial_full"
					}
					idxExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, args)
				}

				oldColName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName] = [2]int32{fullProjTag, int32(len(fullProjList))}
				fullProjList = append(fullProjList, idxExpr)
			}
		}

		// Build the LEFT JOIN ON list: for real-PK tables the PK equality OR'd
		// with one (AND-of-parts) condition per unique key; for fake-PK tables
		// (no real PK) the OR of one condition per unique key. An old row
		// conflicting on the PK or ANY unique key is fetched in a single join.
		// A single new row may match several old rows (fan-out); the conflicting
		// old rows are all deleted and the new row inserted once, handled by the
		// keep-last / delete-marker logic in hashbuild downstream.
		var joinConds []*plan.Expr
		if isFakePK {
			// Fake-PK tables previously joined on only the first unique key,
			// missing conflicts on the others; OR one condition per unique key.
			for i, idxDef := range tableDef.Indexes {
				if !idxDef.Unique || skipUniqueIdx[i] {
					continue
				}
				prefixLengths, err := indexPartTransforms(idxDef)
				if err != nil {
					return 0, err
				}
				var ukPartConds []*plan.Expr
				for _, part := range idxDef.Parts {
					colName := catalog.ResolveAlias(part)
					colIdx := tableDef.Name2ColIndex[colName]
					colTyp := tableDef.Cols[colIdx].Typ
					lExpr := &plan.Expr{
						Typ: colTyp,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectTag,
								ColPos: colName2Idx[tableDef.Name+"."+colName],
							},
						},
					}
					rExpr := &plan.Expr{
						Typ: colTyp,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: oldScanTag,
								ColPos: colIdx,
							},
						},
					}
					if prefixLengths[colName] != 0 {
						lExpr, err = builder.makeIndexPartExprFromInputExpr(lExpr, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
						rExpr, err = builder.makeIndexPartExprFromInputExpr(rExpr, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}
					partCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{lExpr, rExpr})
					ukPartConds = append(ukPartConds, partCond)
				}
				if len(ukPartConds) == 0 {
					continue
				}
				ukCond := ukPartConds[0]
				for _, c := range ukPartConds[1:] {
					ukCond, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{ukCond, c})
				}
				joinConds = append(joinConds, ukCond)
			}
		} else {
			pkPos := tableDef.Name2ColIndex[pkName]
			pkTyp := tableDef.Cols[pkPos].Typ
			leftExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectTag,
						ColPos: colName2Idx[tableDef.Name+"."+pkName],
					},
				},
			}
			rightExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: oldScanTag,
						ColPos: pkPos,
					},
				},
			}
			leftExpr = constraintKey(tableDef, tableDef.Pkey.Names, leftExpr)
			rightExpr = constraintKey(tableDef, tableDef.Pkey.Names, rightExpr)
			pkCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{leftExpr, rightExpr})
			joinConds = append(joinConds, pkCond)

			for i, idxDef := range tableDef.Indexes {
				if !idxDef.Unique || skipUniqueIdx[i] {
					continue
				}
				prefixLengths, err := indexPartTransforms(idxDef)
				if err != nil {
					return 0, err
				}
				var ukPartConds []*plan.Expr
				for _, part := range idxDef.Parts {
					colName := catalog.ResolveAlias(part)
					colIdx := tableDef.Name2ColIndex[colName]
					colTyp := tableDef.Cols[colIdx].Typ
					lExpr := &plan.Expr{
						Typ: colTyp,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectTag,
								ColPos: colName2Idx[tableDef.Name+"."+colName],
							},
						},
					}
					rExpr := &plan.Expr{
						Typ: colTyp,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: oldScanTag,
								ColPos: colIdx,
							},
						},
					}
					if prefixLengths[colName] != 0 {
						lExpr, err = builder.makeIndexPartExprFromInputExpr(lExpr, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
						rExpr, err = builder.makeIndexPartExprFromInputExpr(rExpr, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}
					partCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{lExpr, rExpr})
					ukPartConds = append(ukPartConds, partCond)
				}
				var ukCond *plan.Expr
				if len(ukPartConds) == 1 {
					ukCond = ukPartConds[0]
				} else {
					ukCond = ukPartConds[0]
					for _, c := range ukPartConds[1:] {
						ukCond, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{ukCond, c})
					}
				}
				joinConds = append(joinConds, ukCond)
			}
		}

		var joinOnList []*plan.Expr
		if len(joinConds) == 1 {
			joinOnList = joinConds
		} else if len(joinConds) > 1 {
			combined := joinConds[0]
			for _, c := range joinConds[1:] {
				combined, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{combined, c})
			}
			joinOnList = []*plan.Expr{combined}
		}

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{lastNodeID, oldScanNodeID},
			JoinType: plan.Node_LEFT,
			OnList:   joinOnList,
		}, bindCtx)

		if multiRow {
			oldRowID := fullProjList[oldColName2Idx[tableDef.Name+"."+catalog.Row_ID][1]]
			if markWinners {
				winner := GetColExpr(constTrue.Typ, selectTag, int32(len(selectNode.ProjectList)-1))
				lastNodeID, err = builder.selectReplaceWriters(bindCtx, lastNodeID, tableDef, colName2Idx, fullProjList, winner, oldRowID)
				if err != nil {
					return 0, err
				}
			}
			// Insert ownership is independent of delete ownership. Collapse
			// repeated physical matches before index lookup, locking and FK
			// fan-out, without losing distinct winners of the input keys.
			matchTag := builder.genNewBindTag()
			lastNodeID = builder.projectInsertRows(bindCtx, lastNodeID, matchTag, fullProjList,
				[]*Expr{oldRowID}, &plan.UpdateUniqueCtx{MatchStart: int32(inputWidth)})
			fullProjList = getProjectionByLastNodeWithTag(builder, lastNodeID, matchTag)
		}

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: fullProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{fullProjTag},
		}, bindCtx)
	}

	oldMainRowIDPos := oldColName2Idx[tableDef.Name+"."+catalog.Row_ID]
	oldMainPKPos := oldColName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]
	buildParentFKActions := len(tableDef.RefChildTbls) > 0
	if buildParentFKActions {
		enabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
		if err != nil {
			return 0, err
		}
		buildParentFKActions = enabled
	}
	oldProject := builder.qry.Nodes[lastNodeID]
	// A PK or earlier UNIQUE conflict can turn a row into a delete-only
	// row. Keep each later UNIQUE comparison key alongside the physical
	// key needed for index deletion, even when they occupy different slots.
	oldUniqueKeys := make([][2]int32, len(tableDef.Indexes))
	for i, idx := range tableDef.Indexes {
		if !idx.Unique || skipUniqueIdx[i] {
			continue
		}
		pos := oldColName2Idx[idxTableDefs[i].Name+"."+catalog.IndexTableIndexColName]
		pos[1] = constraintPos(tableDef, idx.Parts, &oldProject.ProjectList, pos[1])
		oldUniqueKeys[i] = pos
	}
	replaceDedupOldColList := func(first [2]int32) []plan.ColRef {
		oldCols := make([]plan.ColRef, 0, 3+len(tableDef.Indexes))
		seen := make(map[[2]int32]struct{}, 3+len(tableDef.Indexes))
		appendOldCol := func(pos [2]int32) {
			if _, ok := seen[pos]; ok {
				return
			}
			seen[pos] = struct{}{}
			oldCols = append(oldCols, plan.ColRef{
				RelPos: pos[0],
				ColPos: pos[1],
			})
		}
		appendOldCol(first)
		appendOldCol(oldMainRowIDPos)
		appendOldCol(oldMainPKPos)
		if buildParentFKActions {
			// Parent-side FK actions consume the actual old row selected by the
			// REPLACE conflict joins. Preserve every base column so FKs that
			// reference any UNIQUE key can reuse the delete action planner.
			for _, col := range tableDef.Cols {
				if pos, ok := oldColName2Idx[tableDef.Name+"."+col.Name]; ok {
					appendOldCol(pos)
				}
			}
		}
		for i, idxDef := range tableDef.Indexes {
			if idxTableDefs[i] == nil {
				continue
			}
			if pos, ok := oldColName2Idx[idxTableDefs[i].Name+"."+indexLookupColumnName(idxDef)]; ok {
				appendOldCol(pos)
			}
			if idxDef.Unique && !skipUniqueIdx[i] {
				appendOldCol(oldUniqueKeys[i])
			}
		}
		return oldCols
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
			constraintKey(tableDef, tableDef.Pkey.Names, leftExpr), constraintKey(tableDef, tableDef.Pkey.Names, rightExpr),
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
			DedupBuildKeepLast: true,
		}
		if useMergedMainScan {
			// Merged-scan mode: only capture the old columns that downstream
			// actually needs (RowID, PK, and index-key columns), not every
			// main-table column. The remaining NULL placeholders in fullProjList
			// stay as-is — they are never read by MULTI_UPDATE.
			requiredOldCols := make(map[string]struct{}, 2+len(tableDef.Indexes))
			requiredOldCols[catalog.Row_ID] = struct{}{}
			requiredOldCols[tableDef.Pkey.PkeyColName] = struct{}{}
			for i, idxDef := range tableDef.Indexes {
				if skipUniqueIdx[i] && !needsOldIndexMaintenance {
					continue
				}
				if !indexTableStoresSerializedKey(idxDef) {
					requiredOldCols[indexPrimaryPartName(idxDef)] = struct{}{}
				}
			}
			captureList := make([]plan.OldColCapture, 0, len(requiredOldCols))
			for i, col := range tableDef.Cols {
				if buildParentFKActions {
					requiredOldCols[col.Name] = struct{}{}
				}
				if _, needed := requiredOldCols[col.Name]; !needed {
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
			// Legacy DelRows path: used when merged-scan is disabled (e.g.
			// tables with multi-part indexes).
			oldPkPos[1] = constraintPos(tableDef, tableDef.Pkey.Names, &oldProject.ProjectList, oldPkPos[1])
			dedupJoinCtx.OldColList = replaceDedupOldColList(oldPkPos)
		}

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
			constraintKey(tableDef, idxDef.Parts, leftExpr), constraintKey(tableDef, idxDef.Parts, rightExpr),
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

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:          plan.Node_JOIN,
			Children:          []int32{idxTableNodeID, lastNodeID},
			JoinType:          plan.Node_DEDUP,
			OnList:            []*plan.Expr{joinCond},
			OnDuplicateAction: plan.Node_FAIL,
			DedupColName:      dedupColName,
			DedupColTypes:     dedupColTypes,
			DedupJoinCtx: &plan.DedupJoinCtx{
				DedupBuildKeepLast: true,
				OldColList:         replaceDedupOldColList(oldUniqueKeys[i]),
			},
		}, bindCtx)
	}

	// get old RowID for index tables
	for i, idxDef := range tableDef.Indexes {
		if skipUniqueIdx[i] && !needsOldIndexMaintenance {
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

		oldPkPos := oldColName2Idx[idxTableDefs[i].Name+"."+lookupColName]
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

		// A pre-upgrade index can contain both signs. Delete only the stored key.
		joinCond, err := bindStoredKeyEquality(builder, leftExpr, rightExpr, rightExpr.Typ)
		if err != nil {
			return 0, err
		}

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{lastNodeID, idxTableNodeID},
			JoinType: plan.Node_LEFT,
			OnList:   []*plan.Expr{joinCond},
		}, bindCtx)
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
			PrimaryColIdxInBat: constraintPos(tableDef, tableDef.Pkey.Names, &finalProjList, newPkIdx),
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
		if useMergedMainScan {
			// Merged-scan mode runs only when the table has no unique secondary
			// key, so every REPLACE conflict is a PRIMARY-key conflict and the
			// matched old row's PK equals the new row's PK. The captured old-PK
			// placeholder is not reliably materialized into the irregular-index
			// delete sink here, so key that delete on the (immutable) new PK at its
			// natural position instead. (The base-table MULTI_UPDATE delete keeps
			// using the captured old PK via deleteCols below.)
			replaceOldPkPos = newPkIdx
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
		if skipUniqueIdx[i] && !needsOldIndexMaintenance {
			continue
		}
		insertCols := make([]plan.ColRef, 2)
		deleteCols := make([]plan.ColRef, 2)

		newIdxPos := colName2Idx[idxDef.IndexTableName+"."+catalog.IndexTableIndexColName]
		prefixLengths, err := indexPartTransforms(idxDef)
		if err != nil {
			return 0, err
		}
		partName := indexPrimaryPartName(idxDef)
		if indexTableStoresSerializedKey(idxDef) || prefixLengths[partName] != 0 {
			idxExpr := &plan.Expr{
				Typ: fullProjList[newIdxPos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: fullProjTag,
						ColPos: newIdxPos,
					},
				},
			}
			newIdxPos = int32(len(finalProjList))
			finalProjList = append(finalProjList, idxExpr)
		}

		oldRowIdPos := int32(len(finalProjList))
		oldRowIDKey := idxTableDefs[i].Name + "." + catalog.Row_ID
		oldColRef, ok := oldColName2Idx[oldRowIDKey]
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(),
				"bind replace err, can not find old index rowid colName = %s", oldRowIDKey)
		}
		rowIdExpr := &plan.Expr{
			Typ: idxTableDefs[i].Cols[idxTableDefs[i].Name2ColIndex[catalog.Row_ID]].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: oldColRef[0],
					ColPos: oldColRef[1],
				},
			},
		}
		finalProjList = append(finalProjList, rowIdExpr)

		oldIdxPos := int32(len(finalProjList))
		lookupColName := indexLookupColumnName(idxDef)
		lookupColIdx := idxTableDefs[i].Name2ColIndex[lookupColName]
		oldLookupKey := idxTableDefs[i].Name + "." + lookupColName
		oldColRef, ok = oldColName2Idx[oldLookupKey]
		if !ok {
			return 0, moerr.NewInternalErrorf(builder.GetContext(),
				"bind replace err, can not find old index lookup colName = %s", oldLookupKey)
		}
		idxExpr := &plan.Expr{
			Typ: idxTableDefs[i].Cols[lookupColIdx].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: oldColRef[0],
					ColPos: oldColRef[1],
				},
			},
		}
		finalProjList = append(finalProjList, idxExpr)
		if len(idxDef.Parts) == 1 && !indexTableStoresSerializedKey(idxDef) && prefixLengths[partName] == 0 {
			oldParentColFinalPos[catalog.ResolveAlias(idxDef.Parts[0])] = oldIdxPos
		}

		insertCols[0].RelPos = finalProjTag
		insertCols[0].ColPos = int32(newIdxPos)
		insertCols[1].RelPos = finalProjTag
		insertCols[1].ColPos = newPkIdx

		deleteCols[0].RelPos = finalProjTag
		deleteCols[0].ColPos = oldRowIdPos
		deleteCols[1].RelPos = finalProjTag
		deleteCols[1].ColPos = int32(oldIdxPos)

		updateCtxList = append(updateCtxList, &plan.UpdateCtx{
			ObjRef:     idxObjRefs[i],
			TableDef:   idxTableDefs[i],
			InsertCols: insertCols,
			DeleteCols: deleteCols,
		})

		if idxDef.Unique {
			if !skipUniqueIdx[i] {
				lockTargets = append(lockTargets, &plan.LockTarget{
					TableId:            idxTableDefs[i].TblId,
					ObjRef:             idxObjRefs[i],
					PrimaryColIdxInBat: constraintPos(tableDef, idxDef.Parts, &finalProjList, int32(newIdxPos)),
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

	// REPLACE into an irregular-index table: the finalProj image carries both the
	// new row (base columns) and the matched old row's PK, so materialize it once
	// and let the main plan, the insert maintenance (new entries) and the delete
	// maintenance (drop the old entries, keyed by the old PK) all read it.
	if len(irregularIndexes) > 0 && replaceOldPkPos >= 0 {
		lastNodeID, err = builder.appendOnDupIrregularMaintSource(
			bindCtx, lastNodeID, finalProjTag, replaceOldPkPos,
			irregularIndexes, tableDef, objRef)
		if err != nil {
			return 0, err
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
		reCheckifNeedLockWholeTable(builder)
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
		if builder.preserveLockProjection == nil {
			builder.preserveLockProjection = make(map[int32]struct{})
		}
		builder.preserveLockProjection[lockedSourceID] = struct{}{}
		reCheckifNeedLockWholeTable(builder)

		sharedSinkID := appendSinkNode(builder, bindCtx, lockedSourceID)
		builder.preserveSinkProjection[sharedSinkID] = struct{}{}
		sharedStep := builder.appendStep(sharedSinkID)

		actionSourceID := appendSinkScanNode(builder, bindCtx, sharedStep)
		actionInputTag := builder.genNewBindTag()
		builder.qry.Nodes[actionSourceID].BindingTags = []int32{actionInputTag}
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

		delCtx := getDmlPlanCtx()
		delCtx.objRef = objRef
		delCtx.tableDef = tableDef
		delCtx.sourceStep = actionStep
		delCtx.rowIdPos = int(tableDef.Name2ColIndex[catalog.Row_ID])
		delCtx.allDelTableIDs = map[uint64]struct{}{tableDef.TblId: {}}
		defer putDmlPlanCtx(delCtx)
		delCtx.replaceActions = make(map[uint64]*replaceNullTarget)
		if err := buildDeletePlans(builder.compCtx, builder, bindCtx, delCtx); err != nil {
			return 0, err
		}
		for _, id := range slices.Sorted(maps.Keys(delCtx.replaceActions)) {
			if err := builder.appendReplaceSetNull(bindCtx, delCtx, delCtx.replaceActions[id]); err != nil {
				return 0, err
			}
		}

		lastNodeID = appendSinkScanNode(builder, bindCtx, sharedStep)
		builder.qry.Nodes[lastNodeID].BindingTags = []int32{finalProjTag}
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

// A displaced row with a snapshot match still deletes the old row. Leave
// the lookup keys and old columns intact, masking only the insert keys
// consumed by DEDUP and MULTI_UPDATE, like a delete-only fan-out row.
func (builder *QueryBuilder) selectReplaceWriters(
	ctx *BindContext, id int32, table *TableDef, positions map[string]int32,
	cols []*Expr, winner, oldRowID *Expr,
) (int32, error) {
	matched, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{DeepCopyExpr(oldRowID)})
	if err != nil {
		return 0, err
	}
	keep, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*Expr{winner, matched})
	if err != nil {
		return 0, err
	}
	mask := func(pos int32) error {
		value := cols[pos]
		missing := makePlan2NullConstExprWithType()
		missing.Typ = value.Typ
		missing.Typ.NotNullable = false
		guard, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*Expr{DeepCopyExpr(winner), value, missing})
		if err != nil {
			return err
		}
		// CASE can promote even identical operands (e.g. YEAR). The
		// write projection must have the storage type of the input key.
		if !makeTypeByPlan2Expr(guard).Eq(makeTypeByPlan2Expr(value)) {
			guard, err = appendCastBeforeExpr(builder.GetContext(), guard, missing.Typ)
			if err != nil {
				return err
			}
		}
		guard.Typ = missing.Typ
		cols[pos] = guard
		return nil
	}
	if err = mask(positions[table.Name+"."+table.Pkey.PkeyColName]); err != nil {
		return 0, err
	}
	for _, idx := range table.Indexes {
		if err = mask(positions[idx.IndexTableName+"."+catalog.IndexTableIndexColName]); err != nil {
			return 0, err
		}
	}
	// The decision belongs to this input/victim pair. With no conflicting
	// inputs every row survives, so size downstream joins for the full input.
	return builder.appendRowBoundFilter(ctx, id, []*Expr{keep}, nil), nil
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

func (builder *QueryBuilder) appendNodesForReplaceStmt(
	bindCtx *BindContext,
	lastNodeID int32,
	tableDef *TableDef,
	objRef *ObjectRef,
	insertColToExpr map[string]*Expr,
) (int32, map[string]int32, []bool, error) {
	colCount := len(tableDef.Cols)
	colName2Idx := make(map[string]int32, colCount+len(tableDef.Indexes)*2)
	hasAutoCol := false
	for _, col := range tableDef.Cols {
		if col.Typ.AutoIncr {
			hasAutoCol = true
			break
		}
	}

	projList1 := make([]*plan.Expr, 0, colCount-1)
	projList2 := make([]*plan.Expr, 0, colCount-1)
	projTag1 := builder.genNewBindTag()
	preInsertTag := builder.genNewBindTag()

	var (
		compPkeyExpr  *plan.Expr
		clusterByExpr *plan.Expr
	)

	columnIsNull := make(map[string]bool, colCount)
	hasCompClusterBy := tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name)
	colIdxToProjPos := make(map[int32]int32, colCount)
	genColIdxToProj1Pos := make(map[int]int, colCount)
	genColIdxToProj2Pos := make(map[int]int, colCount)
	generatedColIdxs := make([]int, 0)

	for i, col := range tableDef.Cols {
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
			defExpr, err := getDefaultExpr(builder.GetContext(), col)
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
		}

		colName2Idx[tableDef.Name+"."+col.Name] = int32(i)
	}

	for _, i := range generatedColIdxs {
		col := tableDef.Cols[i]
		genExpr := builder.applyGeneratedColumnAssignmentCast(
			DeepCopyExpr(col.GeneratedCol.Expr),
			false,
		)
		inlineGeneratedColExpr(genExpr, colIdxToProjPos, projList1)
		proj1Pos := genColIdxToProj1Pos[i]
		projList1[proj1Pos] = genExpr
		pos := int32(proj1Pos)
		colIdxToProjPos[int32(i)] = pos
		projList2[genColIdxToProj2Pos[i]] = &plan.Expr{
			Typ: genExpr.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: projTag1,
					ColPos: pos,
				},
			},
		}
	}

	validIndexes, _ := getValidIndexes(tableDef)
	tableDef.Indexes = validIndexes

	skipUniqueIdx := make([]bool, len(tableDef.Indexes))
	pkName := tableDef.Pkey.PkeyColName
	pkPos := tableDef.Name2ColIndex[pkName]
	for i, idxDef := range tableDef.Indexes {
		// A unique index encodes its key with serial(...), which is NULL as soon as ANY
		// part is NULL; such a key never conflicts (MySQL: NULL never conflicts on a
		// unique key) and is never stored in the index table. Skip it when ANY part is
		// statically NULL, not only when every part is. Non-unique indexes use
		// serial_full (NULL preserved) and are never skipped here.
		skipUniqueIdx[i] = false
		if idxDef.Unique {
			for _, part := range idxDef.Parts {
				if columnIsNull[catalog.ResolveAlias(part)] {
					skipUniqueIdx[i] = true
					break
				}
			}
		}

		idxTableName := idxDef.IndexTableName
		colName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = pkPos
		prefixLengths, err := indexPartTransforms(idxDef)
		if err != nil {
			return 0, nil, nil, err
		}
		if !indexTableStoresSerializedKey(idxDef) {
			partName := indexPrimaryPartName(idxDef)
			partPos := colName2Idx[tableDef.Name+"."+partName]
			if prefixLengths[partName] != 0 {
				idxExpr, err := builder.makeIndexPartExprFromInputExpr(projList2[partPos], partName, prefixLengths)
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
				if colPos, ok = colName2Idx[tableDef.Name+"."+catalog.ResolveAlias(idxDef.Parts[k])]; !ok {
					errMsg := fmt.Sprintf("bind insert err, can not find colName = %s", idxDef.Parts[k])
					return 0, nil, nil, moerr.NewInternalError(builder.GetContext(), errMsg)
				}
				partName := catalog.ResolveAlias(idxDef.Parts[k])
				if prefixLengths[partName] != 0 {
					args[k], err = builder.makeIndexPartExprFromInputExpr(projList2[colPos], partName, prefixLengths)
					if err != nil {
						return 0, nil, nil, err
					}
				} else {
					args[k] = DeepCopyExpr(projList2[colPos])
				}
			}

			funcName := "serial"
			if !idxDef.Unique {
				funcName = "serial_full"
			}
			idxExpr, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, args)
			colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(projList2))
			projList2 = append(projList2, idxExpr)
		}
	}

	tmpCtx := NewBindContext(builder, bindCtx)
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projList1,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{projTag1},
	}, tmpCtx)

	if hasAutoCol || compPkeyExpr != nil || clusterByExpr != nil {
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

// A child can be reached through different parents of the same cascade.
// Bind the update once, after the delete streams for all paths are complete.
type replaceNullTarget struct {
	ref     *ObjectRef
	table   *TableDef
	rowID   int
	matches []replaceNullMatch
}

type replaceNullMatch struct {
	parent *TableDef
	fk     *plan.ForeignKeyDef
	root   bool
}

func (builder *QueryBuilder) appendReplaceSetNull(
	bindCtx *BindContext, root *dmlPlanCtx, target *replaceNullTarget,
) error {
	ctx := builder.GetContext()
	builder.qry.HasForeignKeyAction = true
	child := target.table
	childTag := builder.genNewBindTag()
	node := builder.appendNode(&Node{
		NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{}, ObjRef: target.ref,
		TableDef: CloneTableDefForPlan(child, true), BindingTags: []int32{childTag},
	}, bindCtx)
	project := make([]*Expr, len(child.Cols))
	for i, col := range child.Cols {
		project[i] = GetColExpr(col.Typ, childTag, int32(i))
	}
	// A semi join suffices for one constraint. For multiple constraints
	// keep one boolean per match, never a Cartesian product of parent rows.
	var matches []*Expr
	columns := make(map[uint64][]*Expr)
	for _, m := range target.matches {
		step := root.sourceStep
		if !m.root {
			sink, ok := builder.deleteNode[m.parent.TblId]
			if !ok {
				return moerr.NewInternalErrorf(ctx, "missing cascade for %s", m.parent.Name)
			}
			step = int32(getStepByNodeId(builder, sink))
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
		var marker *Expr
		if len(target.matches) == 1 {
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
		for _, id := range m.fk.Cols {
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
		updates[col.Name] = len(project)
		project = append(project, value)
	}
	// A row removed by any path cannot be written back by SET NULL.
	var excluded []int32
	if child.TblId == root.tableDef.TblId {
		excluded = append(excluded, root.sourceStep)
	}
	if sink, ok := builder.deleteNode[child.TblId]; ok {
		excluded = append(excluded, int32(getStepByNodeId(builder, sink)))
	}
	for _, step := range excluded {
		if step < 0 || target.rowID < 0 {
			return moerr.NewInternalErrorf(ctx, "missing row IDs for %s", child.Name)
		}
		tag := builder.genNewBindTag()
		deleted := builder.appendTaggedSinkScan(bindCtx, step, tag)
		row := project[target.rowID]
		equal, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{
			DeepCopyExpr(row), GetColExpr(row.Typ, tag, int32(target.rowID)),
		})
		if err != nil {
			return err
		}
		node = builder.appendNode(&Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI, Children: []int32{node, deleted}, OnList: []*Expr{equal},
		}, bindCtx)
	}
	tag := builder.genNewBindTag()
	node = builder.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{node}, ProjectList: project, BindingTags: []int32{tag}}, bindCtx)
	sink := appendSinkNodeWithTag(builder, bindCtx, node, tag)
	builder.preserveSinkProjection[sink] = struct{}{}
	up := getDmlPlanCtx()
	defer putDmlPlanCtx(up)
	up.objRef = target.ref
	up.tableDef = child
	up.updateColLength = len(updates)
	up.updateColPosMap = updates
	up.rowIdPos = target.rowID
	up.sourceStep = builder.appendStep(sink)
	up.isFkRecursionCall = true
	up.fkActionRoot = root.tableDef.TblId
	up.replaceActions = root.replaceActions
	up.updatePkCol = false
	up.preserveUpdateSourceProjection = true
	return buildUpdatePlans(builder.compCtx, builder, bindCtx, up, false, false)
}
