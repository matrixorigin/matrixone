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

	"github.com/matrixorigin/matrixone/pkg/container/types"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"go.uber.org/zap"
)

// Insert source SELECTs own the complete rewrite option. Other expression
// binders inherit the mandatory policies from the enclosing INSERT.
func (bc *BindContext) bindInsertRoleRules(stmt *tree.Insert) {
	if stmt.Rows != nil {
		bc.remapOption = mandatoryRewrites(stmt.Rows.RewriteOption)
	}
}

func (builder *QueryBuilder) bindInsert(stmt *tree.Insert, bindCtx *BindContext) (int32, error) {
	bindCtx.bindInsertRoleRules(stmt)
	// INSERT IGNORE (OnDuplicateUpdate == [nil]) downgrades over-length
	// CHAR/VARCHAR writes to truncation instead of rejection.
	builder.isInsertIgnore = stmt.IsIgnore()
	dmlCtx := NewDMLContext()
	// Allow FK tables on the modern insert path: bypass the generic FK-table
	// rejection in ResolveTables via IgnoreForeignKey, then enforce parent
	// existence via DetectSqls generated in bindAndOptimizeInsertQuery.
	origCtx := builder.GetContext()
	builder.compCtx.SetContext(context.WithValue(origCtx, defines.IgnoreForeignKey{}, true))
	err := dmlCtx.ResolveTables(builder.compCtx, tree.TableExprs{stmt.Table}, stmt.With, nil, true)
	builder.compCtx.SetContext(origCtx)
	if err != nil {
		return 0, err
	}

	if stmt.IsRestore {
		builder.isRestore = true
		if stmt.IsRestoreByTs {
			builder.isRestoreByTs = true
		}
		oldSnapshot := builder.compCtx.GetSnapshot()
		builder.compCtx.SetSnapshot(&Snapshot{
			Tenant: &plan.SnapshotTenant{
				TenantName: "xxx",
				TenantID:   stmt.FromDataTenantID,
			},
		})
		defer func() {
			builder.compCtx.SetSnapshot(oldSnapshot)
		}()
	}

	// Pass WITH clause from INSERT to SELECT if present
	if stmt.With != nil && stmt.Rows != nil && stmt.Rows.With == nil {
		stmt.Rows.With = stmt.With
	}

	// Capture irregular (IVF/fulltext/master) indexes before appendNodesForInsertStmt
	// strips them from the 1:1 dedup+MULTI_UPDATE plan (which only covers the base
	// table and regular indexes). Their computed 1:N maintenance is appended after
	// createQuery from the materialized new-row image. HNSW/CAGRA/IVF-PQ are cron-
	// maintained and ride the modern path with no inline sub-plan.
	tableDef := dmlCtx.tableDefs[0]
	if stmt.RowAlias != nil {
		alias, aliasErr := resolveInsertAlias(builder.GetContext(), stmt, tableDef)
		if aliasErr != nil {
			return 0, aliasErr
		}
		bindCtx.insertAlias = alias
		defer func() { bindCtx.insertAlias = nil }()
	}
	dmlCtx.repartitionUnchanged = builder.isUnchangedRepartitionInsert(stmt, tableDef)
	declaredIndexes := slices.Clone(tableDef.Indexes)
	if stmt.HasReturning() {
		target := dmlCtx.objRefs[0]
		if _, exact, ambiguous := roleRuleTarget(bindCtx.remapOption, target.SchemaName, target.ObjName); exact || ambiguous {
			return 0, moerr.NewNotSupported(builder.GetContext(), "INSERT RETURNING cannot enforce active role rules on the target")
		}
		if err := validateReturningTarget(builder, tableDef, target); err != nil {
			return 0, err
		}
	}

	irregularIndexes := getIrregularIndexes(tableDef)

	lastNodeID, colName2Idx, skipUniqueIdx, err := builder.initInsertReplaceStmtWithCTEReuse(bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], false, false, len(stmt.OnDuplicateUpdate) == 0 && !stmt.HasReturning())
	if err != nil {
		return 0, err
	}

	// The irregular-index maintenance source is set up inside
	// appendDedupAndMultiUpdateNodesForBindInsert, where the resolved conflict
	// action (plain insert vs ON DUPLICATE KEY UPDATE) is known: plain insert
	// feeds the pre-dedup new-row image; ODKU feeds the post-merge final image
	// plus an old-row image for dropping stale entries.
	return builder.appendDedupAndMultiUpdateNodesForBindInsert(bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, stmt.OnDuplicateUpdate, irregularIndexes, declaredIndexes)
}

func (builder *QueryBuilder) canSkipDedup(tableDef *plan.TableDef) bool {
	if builder.optimizerHints != nil && builder.optimizerHints.skipDedup == 1 {
		return true
	}

	if builder.isRestore || (builder.qry.LoadTag && !hasFloatingConstraint(tableDef)) {
		return true
	}

	return catalog.IsSecondaryIndexTable(tableDef.Name)
}

func (builder *QueryBuilder) makeIndexPartExpr(
	inputTag int32,
	colPos int32,
	colName string,
	colType plan.Type,
	prefixLengths map[string]int,
) (*plan.Expr, error) {
	expr := &plan.Expr{
		Typ: colType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: inputTag,
				ColPos: colPos,
				Name:   colName,
			},
		},
	}

	transform := prefixLengths[colName]
	if transform == unicodeCIWeightPart {
		return unicodeWeight(builder.GetContext(), expr)
	}
	length, binaryBytesV1 := decodeIndexPrefixTransform(transform)
	if length <= 0 {
		return expr, nil
	}

	return bindIndexPrefixExpr(builder.GetContext(), expr, length, binaryBytesV1)
}

func (builder *QueryBuilder) makeIndexPartExprFromInputExpr(
	inputExpr *plan.Expr,
	colName string,
	prefixLengths map[string]int,
) (*plan.Expr, error) {
	expr := DeepCopyExpr(inputExpr)
	transform := prefixLengths[colName]
	if transform == unicodeCIWeightPart {
		return unicodeWeight(builder.GetContext(), expr)
	}
	length, binaryBytesV1 := decodeIndexPrefixTransform(transform)
	if length <= 0 {
		return expr, nil
	}

	return bindIndexPrefixExpr(builder.GetContext(), expr, length, binaryBytesV1)
}

func (builder *QueryBuilder) makeInsertIndexPartExpr(
	selectNode *plan.Node,
	selectTag int32,
	tableDef *plan.TableDef,
	colName2Idx map[string]int32,
	part string,
	prefixLengths map[string]int,
) (*plan.Expr, error) {
	partName := catalog.ResolveAlias(part)
	colPos, ok := colName2Idx[tableDef.Name+"."+partName]
	if !ok {
		return nil, moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", partName)
	}
	return builder.makeIndexPartExpr(selectTag, colPos, partName, selectNode.ProjectList[colPos].Typ, prefixLengths)
}

func getValidIndexes(tableDef *plan.TableDef) (indexes []*plan.IndexDef, hasIrregularIndex bool) {
	if tableDef == nil || len(tableDef.Indexes) == 0 {
		return
	}

	for _, idxDef := range tableDef.Indexes {
		if !catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) {
			hasIrregularIndex = true
			continue
		}

		if !idxDef.TableExist {
			continue
		}

		// If a regular index table exists, DML must maintain it even when the
		// index parts include the full primary key. The optimizer can still choose
		// that hidden table for leading-prefix predicates.
		indexes = append(indexes, idxDef)
	}

	return
}

// isModernMaintainedIrregularAlgo reports whether an irregular index algo has full
// synchronous modern maintenance (both insert and delete sub-plans). IVF, fulltext,
// and MASTER qualify (the master index table has an independent __mo_index_pri_col
// origin-pk column, so delete joins on origin pk — same pattern as fulltext joins on
// doc_id). HNSW/CAGRA/IVF-PQ are maintained asynchronously by cron (idxcron, off the
// base-table CDC) and need no inline sub-plan.
func isModernMaintainedIrregularAlgo(algo string) bool {
	return catalog.IsIvfIndexAlgo(algo) || catalog.IsFullTextIndexAlgo(algo) ||
		catalog.IsMasterIndexAlgo(algo)
}

// getIrregularIndexes returns the existing IVF/fulltext/master index definitions of
// tableDef. These are stripped from the modern dedup+MULTI_UPDATE plan (see
// appendNodesForInsertStmt) and instead maintained by dedicated post-createQuery
// sub-plans built from the materialized new-row image. HNSW/CAGRA/IVF-PQ are excluded
// because cron maintains them off the base-table CDC.
func getIrregularIndexes(tableDef *plan.TableDef) []*plan.IndexDef {
	if tableDef == nil || len(tableDef.Indexes) == 0 {
		return nil
	}
	var irregular []*plan.IndexDef
	for _, idxDef := range tableDef.Indexes {
		if idxDef.TableExist && isModernMaintainedIrregularAlgo(idxDef.IndexAlgo) {
			irregular = append(irregular, idxDef)
		}
	}
	return irregular
}

// appendIrregularMaintSource materializes the modern new-row image (the projList2
// PROJECT produced by appendNodesForInsertStmt: tableDef.Cols order minus Row_ID,
// with auto-increment / composite-pk already assigned by PreInsert) into a SINK
// step. The image must be shared rather than re-derived, because re-running the
// source would assign different auto-increment values, so both the modern main
// plan (base table + regular indexes) and the irregular-index (IVF/fulltext)
// maintenance sub-plans consume sink-scans of the same step.
//
// It records the maintenance context on the builder and returns the node the
// dedup path must consume in place of newRowImageID: a passthrough PROJECT over
// a sink-scan (a PROJECT so the dedup can safely extend its projection list with
// composite unique-index lock keys without mutating the SINK_SCAN). When the
// table has no irregular indexes it is a no-op and returns newRowImageID.
// modernInsertFkCheckEnabled reports whether the modern plain-INSERT path should
// run the row-scoped child→parent foreign-key check: FK checks are enabled and the
// table has at least one non-self-referencing foreign key. Self-referencing FKs are
// still enforced post-execution via genSqlsForCheckFKSelfRefer.
func (builder *QueryBuilder) modernInsertFkCheckEnabled(tableDef *plan.TableDef) (bool, error) {
	hasChildParent := false
	for _, fk := range tableDef.Fkeys {
		if fk.ForeignTbl != 0 {
			hasChildParent = true
			break
		}
	}
	if !hasChildParent {
		return false, nil
	}
	return IsForeignKeyChecksEnabled(builder.compCtx)
}

func (builder *QueryBuilder) appendIrregularMaintSource(
	bindCtx *BindContext,
	newRowImageID int32,
	irregularIndexes []*plan.IndexDef,
	tableDef *plan.TableDef,
	objRef *plan.ObjectRef,
	forceMaterialize bool,
) int32 {
	// forceMaterialize materializes the image even with no irregular indexes, so
	// DML RETURNING can read the same final new-row image (irregularMaintIndexes is
	// empty, so finishIndexMaintenance stays a no-op).
	if len(irregularIndexes) == 0 && !forceMaterialize {
		return newRowImageID
	}

	sinkTag := builder.genNewBindTag()
	sinkID := appendSinkNodeWithTag(builder, bindCtx, newRowImageID, sinkTag)
	if forceMaterialize {
		builder.keepSinkColumns(sinkID)
	}
	maintStep := builder.appendStep(sinkID)

	scanID := builder.appendImageSinkScanNode(bindCtx, maintStep, sinkTag, tableDef)

	projTag := builder.genNewBindTag()
	projID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{scanID},
		ProjectList: getProjectionByLastNodeWithTag(builder, scanID, projTag),
		BindingTags: []int32{projTag},
	}, bindCtx)

	// Maintenance reads tableDef.Cols by position, so keep the full column set but
	// swap in the irregular indexes that the main plan stripped.
	maintTableDef := *tableDef
	maintTableDef.Indexes = irregularIndexes
	builder.irregularMaintSourceStep = maintStep
	builder.irregularMaintIndexes = irregularIndexes
	builder.irregularMaintTableDef = &maintTableDef
	builder.irregularMaintObjRef = objRef
	if forceMaterialize {
		colPos := make(map[string]int32, len(tableDef.Cols))
		var imagePos int32
		for _, col := range tableDef.Cols {
			if col.Name == catalog.Row_ID {
				continue
			}
			colPos[sqlcompat.ToLower(col.Name)] = imagePos
			imagePos++
		}
		builder.recordReturningSource(maintStep, tableDef, objRef, tableDef.Name, tableDef.Name, colPos)
	}

	return projID
}

// appendImageSinkScanNode builds a SINK_SCAN over the materialized new-row image
// step. Unlike appendSinkScanNodeWithTag it derives TableDef.Cols from the base
// table definition (tableDef.Cols minus Row_ID, matching the projList2 image
// layout) rather than from bindCtx.bindings[0], because on the insert/load bind
// context the first binding describes the source rows, not the new-row image.
func (builder *QueryBuilder) appendImageSinkScanNode(
	bindCtx *BindContext, sourceStep, tag int32, tableDef *plan.TableDef,
) int32 {
	sinkNodeID := builder.qry.Steps[sourceStep]
	projList := getProjectionByLastNodeWithTag(builder, sinkNodeID, tag)

	cols := make([]*ColDef, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		cols = append(cols, &ColDef{Name: col.Name, Hidden: col.Hidden, Typ: col.Typ})
	}

	scanNode := &plan.Node{
		NodeType:    plan.Node_SINK_SCAN,
		SourceStep:  []int32{sourceStep},
		ProjectList: projList,
		BindingTags: []int32{tag},
		TableDef:    &plan.TableDef{Name: tableDef.Name, Cols: cols},
	}
	return builder.appendNode(scanNode, bindCtx)
}

// appendTaggedSinkScan builds a SINK_SCAN over sourceStep that re-exposes every
// column of the sink under the given tag. Unlike appendImageSinkScanNode it
// derives TableDef.Cols from the sink node's own projection (not a base table
// definition), so it works for the ON DUPLICATE KEY UPDATE final-image sink whose
// column layout is the dedup-update projection rather than tableDef.Cols.
func (builder *QueryBuilder) appendTaggedSinkScan(bindCtx *BindContext, sourceStep, tag int32) int32 {
	sinkNodeID := builder.qry.Steps[sourceStep]
	sinkNode := builder.qry.Nodes[sinkNodeID]
	projList := getProjectionByLastNodeWithTag(builder, sinkNodeID, tag)

	cols := make([]*ColDef, len(sinkNode.ProjectList))
	for i, e := range sinkNode.ProjectList {
		cols[i] = &ColDef{Name: fmt.Sprintf("col_%d", i), Typ: e.Typ}
	}

	scanNode := &plan.Node{
		NodeType:    plan.Node_SINK_SCAN,
		SourceStep:  []int32{sourceStep},
		ProjectList: projList,
		BindingTags: []int32{tag},
		TableDef:    &plan.TableDef{Name: bindCtx.cteName, Cols: cols},
	}
	return builder.appendNode(scanNode, bindCtx)
}

// appendResolvedIrregularMaintSource materializes the conflict-resolved final
// image (the finalProj PROJECT, tagged finalProjTag) into a SINK so that
// the main plan and the irregular-index maintenance can share it without
// re-deriving (the DEDUP-join operator computes the merge at runtime, so the
// merged values are only available downstream of it):
//
//   - the main plan (the idxNeedUpdate joins + MULTI_UPDATE that follow) keeps
//     reading finalProjTag refs via a sink-scan that reuses the same tag;
//   - insert maintenance reads only the rows surviving IGNORE, or the merged
//     rows produced by UPDATE; UPDATE also deletes their old index entries.
//     Its leading columns are the base table columns in tableDef.Cols order (minus
//     Row_ID), the layout the leaf builders index by PK / indexed-column position.
//     Deletes use the original PK carried separately by the final projection;
//     non-conflicting rows have no original PK and delete no index entry.
//
// It records the maintenance context on the builder and returns the main-plan
// sink-scan the caller must continue from.
func (builder *QueryBuilder) appendResolvedIrregularMaintSource(
	bindCtx *BindContext,
	finalProjNodeID, finalProjTag, deletePkPos int32,
	deletePkTyp plan.Type,
	irregularIndexes []*plan.IndexDef,
	tableDef *plan.TableDef,
	objRef *plan.ObjectRef,
	deleteOld bool,
) (int32, error) {
	sinkID := appendSinkNodeWithTag(builder, bindCtx, finalProjNodeID, finalProjTag)
	joinStep := builder.appendStep(sinkID)
	if deleteOld {
		if err := builder.recordIrregularDeleteKey(joinStep, deletePkPos); err != nil {
			return 0, err
		}
	}

	maintTableDef := *tableDef
	maintTableDef.Indexes = irregularIndexes
	builder.irregularMaintSourceStep = joinStep
	builder.irregularMaintDeleteStep = -1
	if deleteOld {
		builder.irregularMaintDeleteStep = joinStep
	}
	builder.irregularMaintIndexes = irregularIndexes
	builder.irregularMaintTableDef = &maintTableDef
	builder.irregularMaintObjRef = objRef

	return builder.appendTaggedSinkScan(bindCtx, joinStep, finalProjTag), nil
}

func (builder *QueryBuilder) recordDeleteIndexMaintenance(
	step int32,
	indexes []*plan.IndexDef,
	tableDef *plan.TableDef,
	objRef *plan.ObjectRef,
	pkPos int32,
) error {
	if len(indexes) == 0 {
		return nil
	}
	if tableDef.Pkey == nil {
		return moerr.NewInternalError(builder.GetContext(), "DELETE irregular maintenance requires a primary key")
	}
	pkColIdx, ok := tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName]
	if !ok || pkColIdx < 0 || int(pkColIdx) >= len(tableDef.Cols) {
		return moerr.NewInternalError(builder.GetContext(), "DELETE cannot locate irregular maintenance primary key")
	}
	maintTableDef := *tableDef
	maintTableDef.Indexes = indexes
	builder.irregularMaintSourceStep = step
	if err := builder.recordIrregularDeleteKey(step, pkPos); err != nil {
		return err
	}
	builder.irregularMaintIndexes = indexes
	builder.irregularMaintTableDef = &maintTableDef
	builder.irregularMaintObjRef = objRef
	builder.irregularMaintSkipInsert = true
	return nil
}

func (builder *QueryBuilder) recordIrregularDeleteKey(step, pkPos int32) error {
	if step < 0 || int(step) >= len(builder.qry.Steps) {
		return moerr.NewInternalError(builder.GetContext(), "missing irregular index maintenance source")
	}
	sink := builder.qry.Nodes[builder.qry.Steps[step]]
	if sink.NodeType != plan.Node_SINK || pkPos < 0 || int(pkPos) >= len(sink.ProjectList) {
		return moerr.NewInternalError(builder.GetContext(), "invalid irregular index delete key position")
	}
	key := sink.ProjectList[pkPos]
	ref := key.GetCol()
	if ref == nil {
		return moerr.NewInternalError(builder.GetContext(), "irregular index delete key requires a column reference")
	}
	builder.irregularMaintDeleteStep = step
	builder.irregularMaintDeletePkRef = [2]int32{ref.RelPos, ref.ColPos}
	builder.irregularMaintDeletePkTyp = key.Typ
	builder.irregularMaintDeletePkPos = -1 // resolved to the physical child output during remapping
	return nil
}

// ODKU and REPLACE both remove stale entries before inserting the final image.
func (builder *QueryBuilder) appendOnDupIrregularMaintSource(
	bindCtx *BindContext,
	finalProjNodeID, finalProjTag, deletePkPos int32,
	irregularIndexes []*plan.IndexDef,
	tableDef *plan.TableDef,
	objRef *plan.ObjectRef,
) (int32, error) {
	return builder.appendResolvedIrregularMaintSource(bindCtx, finalProjNodeID, finalProjTag,
		deletePkPos, plan.Type{}, irregularIndexes, tableDef, objRef, true)
}

// Restrict the shared source before any 1:N expansion. The main writer and
// old-key readers must still see rows whose only action is a deletion.
func (builder *QueryBuilder) appendIndexInsertScan(ctx *BindContext, step int32) int32 {
	scan := appendSinkScanNode(builder, ctx, step)
	if step != builder.irregularMaintSourceStep || builder.irregularMaintInsertFilter == nil {
		return scan
	}
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_FILTER, Children: []int32{scan},
		FilterList:  []*Expr{DeepCopyExpr(builder.irregularMaintInsertFilter)},
		ProjectList: getProjectionByLastNode(builder, scan),
	}, ctx)
}

// buildIrregularIndexMaintenance appends, after createQuery, the synchronous
// maintenance sub-plans for the irregular (IVF/fulltext) indexes recorded by
// appendIrregularMaintSource. Each sub-plan reads the materialized new-row image
// via a sink-scan and reuses the same leaf primitives the legacy insert path uses
// (buildPreInsertMultiTableIndexes for IVF, buildPreInsertFullTextIndex for
// fulltext). The caller is responsible for the subsequent reduceSinkSinkScanNodes
// + tempOptimizeForDML post-processing.
func (builder *QueryBuilder) buildIrregularIndexMaintenance(bindCtx *BindContext) error {
	tableDef := builder.irregularMaintTableDef
	objRef := builder.irregularMaintObjRef
	sourceStep := builder.irregularMaintSourceStep

	// Drop the conflicting rows' original entries before inserting the final
	// image, including when a generated primary key changed.
	if builder.irregularMaintDeleteStep >= 0 {
		if err := builder.buildIrregularIndexDeleteMaintenance(bindCtx); err != nil {
			return err
		}
	}
	if builder.irregularMaintSkipInsert {
		return nil
	}

	// COPY handles plugin indexes after the base rows are copied; unaffected
	// regular and master indexes are cloned instead of maintained here.
	var alterCopyOpt *plan.AlterCopyOpt
	insertOptions := executor.InternalInsertFromContext(builder.compCtx.GetContext())
	if insertOptions.IsCopyTarget(tableDef.DbName, tableDef.Name) {
		alterCopyOpt = insertOptions.Dedup
	}

	multiTableIndexes := make(map[string]*MultiTableIndex)
	// A multi-column FULLTEXT(a, b) is stored as one IndexDef per column sharing a
	// single index table; buildPreInsertFullTextIndex tokenizes all of the index's
	// columns in one call, so it must run once per index table, not once per
	// column, otherwise every row's entries are inserted twice.
	seenFullTextTbls := make(map[string]bool)
	for idx, indexdef := range tableDef.Indexes {
		if !indexdef.TableExist {
			continue
		}
		if skipAlterCopyIndexMaintenance(alterCopyOpt, tableDef, indexdef) {
			continue
		}
		switch {
		case catalog.IsIvfIndexAlgo(indexdef.IndexAlgo):
			if _, ok := multiTableIndexes[indexdef.IndexName]; !ok {
				multiTableIndexes[indexdef.IndexName] = &MultiTableIndex{
					IndexAlgo:       catalog.ToLower(indexdef.IndexAlgo),
					IndexAlgoParams: indexdef.IndexAlgoParams,
					IndexDefs:       make(map[string]*IndexDef),
				}
			}
			multiTableIndexes[indexdef.IndexName].IndexDefs[catalog.ToLower(indexdef.IndexAlgoTableType)] = indexdef
		case catalog.IsFullTextIndexAlgo(indexdef.IndexAlgo):
			if seenFullTextTbls[indexdef.IndexTableName] {
				continue
			}
			seenFullTextTbls[indexdef.IndexTableName] = true
			if err := buildPreInsertFullTextIndex(nil, builder.compCtx, builder, bindCtx, objRef,
				tableDef, 0, sourceStep, nil, indexdef, idx, nil); err != nil {
				return err
			}
		case catalog.IsMasterIndexAlgo(indexdef.IndexAlgo):
			if err := buildPreInsertMasterIndex(nil, builder.compCtx, builder, bindCtx, objRef,
				tableDef, sourceStep, nil, indexdef, idx); err != nil {
				return err
			}
		}
		// HNSW/CAGRA/IVF-PQ are absent here but on purpose — cron maintains them
		// off the base-table CDC.
	}

	if len(multiTableIndexes) > 0 {
		if err := buildPreInsertMultiTableIndexes(builder.compCtx, builder, bindCtx, objRef,
			tableDef, sourceStep, multiTableIndexes); err != nil {
			return err
		}
	}

	return nil
}

// buildIrregularIndexDeleteMaintenance appends, after createQuery, the sub-plans
// that drop the stale irregular-index entries of the rows a conflict-resolving DML
// (ON DUPLICATE KEY UPDATE / REPLACE) touched. It reads the shared materialized
// step directly (a nested sink over it confuses the post-createQuery stats pass; a
// direct sink-scan resolves the same way the insert maintenance does) and keys the
// delete on the matched old row's PK for ODKU and REPLACE. Non-conflicting
// rows carry a NULL key and match nothing. Both IVF and fulltext use purpose-built deletes that project only the
// index columns into the join output (never the base vector/text), so they are
// robust to the materialized layout.
func (builder *QueryBuilder) buildIrregularIndexDeleteMaintenance(bindCtx *BindContext) error {
	tableDef := builder.irregularMaintTableDef

	ivfIndexes := make(map[string]*MultiTableIndex)
	// As in the insert path, a multi-column fulltext index is several IndexDefs
	// over one index table; its stale entries must be dropped once, not once per
	// indexed column.
	seenFullTextTbls := make(map[string]bool)
	for _, indexdef := range tableDef.Indexes {
		if !indexdef.TableExist {
			continue
		}
		switch {
		case catalog.IsFullTextIndexAlgo(indexdef.IndexAlgo):
			if seenFullTextTbls[indexdef.IndexTableName] {
				continue
			}
			seenFullTextTbls[indexdef.IndexTableName] = true
			if err := builder.buildIrregularFulltextDeleteByPk(bindCtx, indexdef); err != nil {
				return err
			}
		case catalog.IsIvfIndexAlgo(indexdef.IndexAlgo):
			if _, ok := ivfIndexes[indexdef.IndexName]; !ok {
				ivfIndexes[indexdef.IndexName] = &MultiTableIndex{
					IndexAlgo:       catalog.ToLower(indexdef.IndexAlgo),
					IndexAlgoParams: indexdef.IndexAlgoParams,
					IndexDefs:       make(map[string]*IndexDef),
				}
			}
			ivfIndexes[indexdef.IndexName].IndexDefs[catalog.ToLower(indexdef.IndexAlgoTableType)] = indexdef
		case catalog.IsMasterIndexAlgo(indexdef.IndexAlgo):
			if err := builder.buildIrregularMasterDeleteByPk(bindCtx, indexdef); err != nil {
				return err
			}
		}
	}

	for _, mti := range ivfIndexes {
		if err := builder.buildIrregularIvfDeleteByPk(bindCtx, mti); err != nil {
			return err
		}
	}

	return nil
}

// appendIrregularDeleteKey projects the original PK from the actual materialized
// batch. Keep the PROJECT above an identity scan: sink reduction may replace
// that scan with the producer's child without executing the SINK projection.
func (builder *QueryBuilder) appendIrregularDeleteKey(bindCtx *BindContext) (int32, error) {
	sink := builder.qry.Nodes[builder.qry.Steps[builder.irregularMaintDeleteStep]]
	child := builder.qry.Nodes[sink.Children[0]]
	pos := builder.irregularMaintDeletePkPos
	if pos < 0 || int(pos) >= len(child.ProjectList) {
		return 0, moerr.NewInternalError(builder.GetContext(), "unresolved irregular index delete key")
	}
	scan := builder.appendNode(&plan.Node{
		NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{builder.irregularMaintDeleteStep},
		ProjectList: getProjectionByLastNode(builder, sink.Children[0]),
	}, bindCtx)
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{scan},
		ProjectList: []*plan.Expr{{Typ: builder.irregularMaintDeletePkTyp,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}},
	}, bindCtx), nil
}

// deletePkColExpr refers to the one-column original-key projection.
func (builder *QueryBuilder) deletePkColExpr(relPos int32) *plan.Expr {
	return &plan.Expr{
		Typ:  builder.irregularMaintDeletePkTyp,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: relPos, ColPos: 0}},
	}
}

// buildIrregularIvfDeleteByPk drops the stale IVF entries keyed by the recorded PK
// position. It projects only the entries row_id + compound pk into the join output
// (the join key is the integer PK, never the vector), so it is robust to the
// materialized layout and never copies the base vector through the hash join.
func (builder *QueryBuilder) buildIrregularIvfDeleteByPk(bindCtx *BindContext, multiTableIndex *MultiTableIndex) error {
	async, err := catalog.IndexParamAsync(multiTableIndex.IndexAlgoParams)
	if err != nil {
		return err
	}
	if async {
		return nil
	}

	objRef := builder.irregularMaintObjRef
	entriesObjRef, entriesTableDef, err := builder.compCtx.ResolveIndexTableByRef(
		objRef, multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries].IndexTableName, nil)
	if err != nil {
		return err
	}
	if entriesTableDef == nil {
		return moerr.NewNoSuchTable(builder.GetContext(), objRef.SchemaName,
			multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries].IndexName)
	}

	// entries scan projecting [row_id, cpk, origin_pk] (positions 0,1,2).
	scanCols := make([]*ColDef, 0, 3)
	scanProj := make([]*plan.Expr, 3)
	var rowidTyp, cpkTyp, orgPkTyp plan.Type
	for _, col := range entriesTableDef.Cols {
		var slot int
		switch col.Name {
		case catalog.Row_ID:
			slot, rowidTyp = 0, col.Typ
		case catalog.CPrimaryKeyColName:
			slot, cpkTyp = 1, col.Typ
		case catalog.SystemSI_IVFFLAT_TblCol_Entries_pk:
			slot, orgPkTyp = 2, col.Typ
		default:
			continue
		}
		scanProj[slot] = &plan.Expr{
			Typ:  col.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(len(scanCols)), Name: col.Name}},
		}
		scanCols = append(scanCols, col)
	}
	scanTableDef := CloneTableDefForPlan(entriesTableDef, false)
	scanTableDef.Cols = scanCols
	ivfScanID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		Stats:       &plan.Stats{},
		ObjRef:      entriesObjRef,
		TableDef:    scanTableDef,
		ProjectList: scanProj,
	}, bindCtx)

	// direct sink-scan of the shared materialized image (no intermediate sink).
	srcScan, err := builder.appendIrregularDeleteKey(bindCtx)
	if err != nil {
		return err
	}

	// join entries (left) with the image (right) on origin_pk == old/final PK.
	cond, err := bindStoredKeyEquality(builder,
		&plan.Expr{Typ: orgPkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 2}}},
		builder.deletePkColExpr(1), orgPkTyp,
	)
	if err != nil {
		return err
	}
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Children: []int32{ivfScanID, srcScan},
		OnList:   []*plan.Expr{cond},
		ProjectList: []*plan.Expr{
			{Typ: rowidTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: catalog.Row_ID}}},
			{Typ: cpkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1, Name: catalog.CPrimaryKeyColName}}},
		},
	}, bindCtx)

	delNodeInfo := makeDeleteNodeInfo(builder.compCtx, entriesObjRef, entriesTableDef, 0, false, 1, cpkTyp, false)
	lastID, err := makeOneDeletePlan(builder, bindCtx, joinID, delNodeInfo, false, true, false)
	putDeleteNodeInfo(delNodeInfo)
	if err != nil {
		return err
	}
	builder.appendStep(lastID)
	return nil
}

// buildIrregularFulltextDeleteByPk drops the stale fulltext index rows keyed by the
// recorded PK position (the index rows are keyed by doc_id == base PK). It mirrors
// the IVF delete: join the index table on doc_id == old/final PK and project only
// the index row_id + fake pk into the output.
func (builder *QueryBuilder) buildIrregularFulltextDeleteByPk(bindCtx *BindContext, indexdef *plan.IndexDef) error {
	async, err := indexplugin.IsAsync(indexdef.IndexAlgo, indexdef.IndexAlgoParams)
	if err != nil {
		return err
	}
	if async {
		return nil
	}

	objRef := builder.irregularMaintObjRef
	indexObjRef, indexTableDef, err := builder.compCtx.ResolveIndexTableByRef(objRef, indexdef.IndexTableName, nil)
	if err != nil {
		return err
	}
	if indexTableDef == nil {
		return moerr.NewNoSuchTable(builder.GetContext(), objRef.SchemaName, indexdef.IndexName)
	}

	// index scan projecting [row_id, doc_id, fake_pk] (positions 0,1,2).
	scanCols := make([]*ColDef, 0, 3)
	scanProj := make([]*plan.Expr, 3)
	var rowidTyp, docIdTyp, fakePkTyp plan.Type
	for _, col := range indexTableDef.Cols {
		var slot int
		switch col.Name {
		case catalog.Row_ID:
			slot, rowidTyp = 0, col.Typ
		case catalog.FullTextIndex_TabCol_Id:
			slot, docIdTyp = 1, col.Typ
		case catalog.FakePrimaryKeyColName:
			slot, fakePkTyp = 2, col.Typ
		default:
			continue
		}
		scanProj[slot] = &plan.Expr{
			Typ:  col.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(len(scanCols)), Name: col.Name}},
		}
		scanCols = append(scanCols, col)
	}
	scanTableDef := CloneTableDefForPlan(indexTableDef, false)
	scanTableDef.Cols = scanCols
	idxScanID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		Stats:       &plan.Stats{},
		ObjRef:      indexObjRef,
		TableDef:    scanTableDef,
		ProjectList: scanProj,
	}, bindCtx)

	srcScan, err := builder.appendIrregularDeleteKey(bindCtx)
	if err != nil {
		return err
	}

	// join index (left) with the image (right) on doc_id == old/final PK.
	cond, err := bindStoredKeyEquality(builder,
		&plan.Expr{Typ: docIdTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
		builder.deletePkColExpr(1), docIdTyp,
	)
	if err != nil {
		return err
	}
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Children: []int32{idxScanID, srcScan},
		OnList:   []*plan.Expr{cond},
		ProjectList: []*plan.Expr{
			{Typ: rowidTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: catalog.Row_ID}}},
			{Typ: fakePkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 2, Name: catalog.FakePrimaryKeyColName}}},
		},
	}, bindCtx)

	delNodeInfo := makeDeleteNodeInfo(builder.compCtx, indexObjRef, indexTableDef, 0, false, 1, fakePkTyp, false)
	lastID, err := makeOneDeletePlan(builder, bindCtx, joinID, delNodeInfo, false, true, false)
	putDeleteNodeInfo(delNodeInfo)
	if err != nil {
		return err
	}
	builder.appendStep(lastID)
	return nil
}

// buildIrregularMasterDeleteByPk drops the stale MASTER index rows keyed by the
// recorded base-table PK. The master index table has an independent
// __mo_index_pri_col origin-pk column, so the delete joins directly on
// origin-pk == old/final PK — no re-tokenization needed. Mirrors the fulltext
// delete (join on doc_id) but uses __mo_index_idx_col as the indexed primary key
// for the DELETE plan.
func (builder *QueryBuilder) buildIrregularMasterDeleteByPk(bindCtx *BindContext, indexdef *plan.IndexDef) error {
	objRef := builder.irregularMaintObjRef
	indexObjRef, indexTableDef, err := builder.compCtx.ResolveIndexTableByRef(objRef, indexdef.IndexTableName, nil)
	if err != nil {
		return err
	}
	if indexTableDef == nil {
		return moerr.NewNoSuchTable(builder.GetContext(), objRef.SchemaName, indexdef.IndexName)
	}

	// index scan projecting [row_id, __mo_index_pri_col, __mo_index_idx_col].
	scanCols := make([]*ColDef, 0, 3)
	scanProj := make([]*plan.Expr, 3)
	var rowidTyp, priColTyp, idxColTyp plan.Type
	for _, col := range indexTableDef.Cols {
		var slot int
		switch col.Name {
		case catalog.Row_ID:
			slot, rowidTyp = 0, col.Typ
		case catalog.MasterIndexTablePrimaryColName:
			slot, priColTyp = 1, col.Typ
		case catalog.MasterIndexTableIndexColName:
			slot, idxColTyp = 2, col.Typ
		default:
			continue
		}
		scanProj[slot] = &plan.Expr{
			Typ:  col.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(len(scanCols)), Name: col.Name}},
		}
		scanCols = append(scanCols, col)
	}
	scanTableDef := CloneTableDefForPlan(indexTableDef, false)
	scanTableDef.Cols = scanCols
	idxScanID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		Stats:       &plan.Stats{},
		ObjRef:      indexObjRef,
		TableDef:    scanTableDef,
		ProjectList: scanProj,
	}, bindCtx)

	srcScan, err := builder.appendIrregularDeleteKey(bindCtx)
	if err != nil {
		return err
	}

	// join index (left) with the image (right) on __mo_index_pri_col == old/final PK.
	cond, err := bindStoredKeyEquality(builder,
		&plan.Expr{Typ: priColTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
		builder.deletePkColExpr(1), priColTyp,
	)
	if err != nil {
		return err
	}
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Children: []int32{idxScanID, srcScan},
		OnList:   []*plan.Expr{cond},
		ProjectList: []*plan.Expr{
			{Typ: rowidTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: catalog.Row_ID}}},
			{Typ: idxColTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 2, Name: catalog.MasterIndexTableIndexColName}}},
		},
	}, bindCtx)

	// Master index table has __mo_index_idx_col as PRIMARY KEY, so the delete keys
	// on it directly (pkPos points to the index column in the join output).
	delNodeInfo := makeDeleteNodeInfo(builder.compCtx, indexObjRef, indexTableDef, 0, false, 1, idxColTyp, false)
	lastID, err := makeOneDeletePlan(builder, bindCtx, joinID, delNodeInfo, false, true, false)
	putDeleteNodeInfo(delNodeInfo)
	if err != nil {
		return err
	}
	builder.appendStep(lastID)
	return nil
}

// finishIndexMaintenance binds positional readers to the physical action
// rows after createQuery, then optimizes the completed DML graph once.
func (builder *QueryBuilder) finishIndexMaintenance(query *plan.Query, bindCtx *BindContext) error {
	if len(builder.irregularMaintIndexes) == 0 && len(builder.fkWriters) == 0 {
		// Cascade discovery materializes potential fan-outs. Once all FK
		// readers are known, fold single-reader exchanges even when there
		// are no secondary indexes to maintain.
		if query.HasForeignKeyAction && query.StmtType == plan.Query_DELETE {
			reduceSinkSinkScanNodes(query)
		}
		return nil
	}
	for i := range builder.fkWriters {
		action := &builder.fkWriters[i]
		if err := buildDeleteIndexPlans(builder.compCtx, builder, bindCtx, action, false); err != nil {
			return err
		}
		if action.updateColLength > 0 {
			if err := buildUpdateInsertPlan(builder.compCtx, builder, bindCtx, action, false); err != nil {
				return err
			}
		}
	}
	if len(builder.irregularMaintIndexes) > 0 {
		if err := builder.buildIrregularIndexMaintenance(bindCtx); err != nil {
			return err
		}
	}
	reduceSinkSinkScanNodes(query)
	builder.tempOptimizeForDML()
	builder.determineShuffleForDMLSteps()
	reCheckifNeedLockWholeTable(builder)
	return nil
}

func (builder *QueryBuilder) determineShuffleForDMLSteps() {
	// Irregular-index maintenance is appended after createQuery, while the normal
	// shuffle passes run inside createQuery. tempOptimizeForDML recalculates every
	// final step with HashmapStats reset, so rerun the passes for the complete,
	// reduced graph after statistics are final; otherwise both existing joins and
	// late IVF/fulltext joins retain Shuffle=false and build a broadcast hash table.
	for i := range builder.qry.Steps {
		rootID := builder.qry.Steps[i]
		determineShuffleMethodAfterRemap(rootID, builder)
		determineShuffleMethod2(rootID, -1, builder)
		builder.forceJoinOnOneCN(rootID, false)
	}

	// createQuery generates runtime filters after the final shuffle decision.
	// Repeat that pass only after every late DML step has finalized shuffle:
	// shuffle hashbuild requires a (PASS) runtime-filter spec even when the probe
	// side is a SINK_SCAN and no data filtering can be pushed into it.
	for i := range builder.qry.Steps {
		builder.generateRuntimeFilters(builder.qry.Steps[i])
	}
}

// buildODKUInput prefetches snapshot conflicts and the first eligible original
// row. The action owner alone selects the live target and evaluates assignments.
// The returned original-PK position is also used for the existing input locks.
func (builder *QueryBuilder) buildODKUInput(
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	tableDef *plan.TableDef,
	lastNodeID int32,
	selectTag int32,
	colName2Idx map[string]int32,
	skipUniqueIdx []bool,
	incomingProjectList []*plan.Expr,
	actions *plan.OdkuActionCtx,
	preNumberedSingleRow bool,
	preOrdinalPos int32,
) (int32, int32, error) {
	objRef := dmlCtx.objRefs[0]
	pkName := tableDef.Pkey.PkeyColName
	pkColIdx := tableDef.Name2ColIndex[pkName]
	pkTyp := tableDef.Cols[pkColIdx].Typ
	incomingPkPos := colName2Idx[tableDef.Name+"."+pkName]

	// A proven singleton needs no numbering operator or restoration sort.
	// Its ordinal is still materialized in the arbiter's fixed input layout.
	// When incoming view-check subqueries already captured the source ordinal
	// (or proven singleton bound) before any check join, reuse that exact
	// boundary without numbering a second time.
	singleRow := preNumberedSingleRow || (preOrdinalPos < 0 && builder.odkuSourceAtMostOne(lastNodeID))
	// Each stored key can match at most one row. The lookup chain therefore
	// preserves the singleton bound, including the final resolved-PK lookup.
	appendLookup := func(scanID int32, cond *plan.Expr) {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{lastNodeID, scanID},
			JoinType: plan.Node_LEFT,
			OnList:   []*plan.Expr{cond},
		}, bindCtx)
		if singleRow {
			if builder.singleRowODKUProbes == nil {
				builder.singleRowODKUProbes = make(map[int32]bool)
			}
			builder.singleRowODKUProbes[lastNodeID] = true
		}
	}
	ordinalExpr := makePlan2Int64ConstExprWithType(1)
	if preOrdinalPos >= 0 {
		ordinalExpr = GetColExpr(incomingProjectList[preOrdinalPos].Typ, selectTag, preOrdinalPos)
	} else if !singleRow {
		var err error
		lastNodeID, ordinalExpr, err = builder.numberDMLRows(bindCtx, lastNodeID)
		if err != nil {
			return 0, 0, err
		}
	}
	ordinalType := ordinalExpr.Typ
	keyExprs := make([]*plan.Expr, 0, len(tableDef.Indexes)+1)
	targetExprs := make([]*plan.Expr, 0, len(tableDef.Indexes)+1)

	var primaryProbeTag int32
	if pkName != catalog.FakePrimaryKeyColName {
		probeTag := builder.genNewBindTag()
		primaryProbeTag = probeTag
		builder.addNameByColRef(probeTag, tableDef)
		probeScanID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     tableDef,
			ObjRef:       objRef,
			BindingTags:  []int32{probeTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)
		inputPK := &plan.Expr{Typ: pkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: selectTag, ColPos: incomingPkPos,
		}}}
		existingPK := &plan.Expr{Typ: pkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: probeTag, ColPos: pkColIdx,
		}}}
		var err error
		inputPK, err = bindPrimaryKeyIdentityExpr(builder, constraintKey(tableDef, tableDef.Pkey.Names, inputPK), pkTyp)
		if err != nil {
			return 0, 0, err
		}
		existingPK, err = bindPrimaryKeyIdentityExpr(builder, constraintKey(tableDef, tableDef.Pkey.Names, existingPK), pkTyp)
		if err != nil {
			return 0, 0, err
		}
		probeCond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
			existingPK, DeepCopyExpr(inputPK),
		})
		if err != nil {
			return 0, 0, err
		}
		appendLookup(probeScanID, probeCond)
		keyExprs = append(keyExprs, inputPK)
		targetExprs = append(targetExprs, &plan.Expr{
			Typ: pkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: probeTag, ColPos: pkColIdx}},
		})
		keyTypes := make([]plan.Type, len(tableDef.Pkey.Names))
		for i, name := range tableDef.Pkey.Names {
			keyTypes[i] = tableDef.Cols[tableDef.Name2ColIndex[name]].Typ
		}
		currentKey := DeepCopyExpr(existingPK)
		replaceColRefTag(currentKey, probeTag, 0)
		actions.Constraints = append(actions.Constraints, &plan.OdkuConstraint{
			Name: strings.Join(tableDef.Pkey.Names, ","), Types: keyTypes,
			TargetEligible: true, CurrentKey: currentKey, LookupRef: objRef,
		})
	}

	// candi: each usable unique index. LEFT JOIN the index table on its index
	// column = the incoming unique-key value; project the index's primary column
	// (the conflicting row's primary key).
	var replacements map[int32]*plan.Expr
	for i, idxDef := range tableDef.Indexes {
		if !idxDef.Unique {
			continue
		}

		idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(objRef, idxDef.IndexTableName, bindCtx.snapshot)
		if err != nil {
			return 0, 0, err
		}

		idxTag := builder.genNewBindTag()
		builder.addNameByColRef(idxTag, idxTableDef)
		idxScanID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     idxTableDef,
			ObjRef:       idxObjRef,
			BindingTags:  []int32{idxTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)

		idxColPos, err := builder.indexTableColumnPosition(idxTableDef, indexLookupColumnName(idxDef))
		if err != nil {
			return 0, 0, err
		}
		idxColTyp := idxTableDef.Cols[idxColPos].Typ
		priColPos, err := builder.indexTableColumnPosition(idxTableDef, catalog.IndexTablePrimaryColName)
		if err != nil {
			return 0, 0, err
		}
		priColTyp := idxTableDef.Cols[priColPos].Typ

		// The incoming unique-key value, matching what the hidden index table
		// stores: for a single-part index the prefix-aware value (a substring for a
		// prefix index like UNIQUE KEY u(col(4)), otherwise the raw column); for a
		// composite index the serial composite already materialized in colName2Idx.
		// Using the raw column for a prefix index would miss conflicts whose stored
		// prefix keys collide (e.g. existing 'abcdxxxx' vs incoming 'abcdyyyy').
		if replacements == nil {
			replacements = make(map[int32]*plan.Expr, len(tableDef.Cols))
			for pos, col := range tableDef.Cols {
				if p, ok := colName2Idx[tableDef.Name+"."+col.Name]; ok {
					replacements[int32(pos)] = &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: p}}}
				}
			}
		}
		incomingValExpr, err := builder.buildUpdateMutationIndexKey(tableDef, idxDef, selectTag, replacements)
		if err != nil {
			return 0, 0, err
		}

		incomingValExpr, err = bindIndexKeyStorageExpr(builder, incomingValExpr, idxColTyp)
		if err != nil {
			return 0, 0, err
		}
		existingKey, err := bindIndexKeyStorageExpr(builder, &plan.Expr{Typ: idxColTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: idxTag, ColPos: idxColPos}}}, idxColTyp)
		if err != nil {
			return 0, 0, err
		}
		incomingValExpr = constraintKey(tableDef, idxDef.Parts, incomingValExpr)
		existingKey = constraintKey(tableDef, idxDef.Parts, existingKey)
		joinCond, err := bindStoredKeyEquality(builder, existingKey, incomingValExpr, idxColTyp)
		if err != nil {
			return 0, 0, err
		}
		appendLookup(idxScanID, joinCond)
		keyExprs = append(keyExprs, DeepCopyExpr(incomingValExpr))
		targetExprs = append(targetExprs, &plan.Expr{
			Typ:  priColTyp,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: idxTag, ColPos: priColPos}},
		})
		currentKey, err := builder.buildUpdateMutationIndexKey(tableDef, idxDef, 0, nil)
		if err != nil {
			return 0, 0, err
		}
		currentKey, err = bindIndexKeyStorageExpr(builder, currentKey, idxColTyp)
		if err != nil {
			return 0, 0, err
		}
		keyTypes := make([]plan.Type, len(idxDef.Parts))
		for j, part := range idxDef.Parts {
			keyTypes[j] = tableDef.Cols[tableDef.Name2ColIndex[catalog.ResolveAlias(part)]].Typ
		}
		actions.Constraints = append(actions.Constraints, &plan.OdkuConstraint{
			Name: strings.Join(idxDef.Parts, ","), Types: keyTypes,
			TargetEligible: !skipUniqueIdx[i], CurrentKey: constraintKey(tableDef, idxDef.Parts, currentKey), LookupRef: idxObjRef,
		})
	}

	if actions.PriorData == nil {
		for _, key := range actions.Constraints {
			key.LookupRef = nil
		}
	}
	if len(keyExprs) == 0 || len(keyExprs) != len(targetExprs) {
		return 0, 0, moerr.NewInternalError(builder.GetContext(),
			"ODKU target arbitration requires at least one unique constraint")
	}
	var snapshotTargets []*plan.Expr
	for i, key := range actions.Constraints {
		if key.TargetEligible {
			snapshotTargets = append(snapshotTargets, targetExprs[i])
		}
	}
	if len(snapshotTargets) == 0 {
		return 0, 0, moerr.NewInternalError(builder.GetContext(), "ODKU has no eligible target")
	}
	// If the physical PK is the only eligible target, its first probe
	// already has the complete old row, including the row id used by writes.
	oldTag := primaryProbeTag
	if pkName == catalog.FakePrimaryKeyColName || len(snapshotTargets) > 1 {
		for i, target := range snapshotTargets {
			snapshotTargets[i] = DeepCopyExpr(target)
		}
		snapshotPK := snapshotTargets[0]
		if len(snapshotTargets) > 1 {
			var err error
			snapshotPK, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce", snapshotTargets)
			if err != nil {
				return 0, 0, err
			}
		}
		oldTag = builder.genNewBindTag()
		builder.addNameByColRef(oldTag, tableDef)
		oldScan := builder.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: tableDef, ObjRef: objRef, BindingTags: []int32{oldTag}, ScanSnapshot: bindCtx.snapshot}, bindCtx)
		oldPK := &plan.Expr{Typ: pkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: oldTag, ColPos: pkColIdx}}}
		oldIdentity, err := bindPrimaryKeyIdentityExpr(builder, oldPK, pkTyp)
		if err != nil {
			return 0, 0, err
		}
		snapshotIdentity, err := bindPrimaryKeyIdentityExpr(builder, snapshotPK, pkTyp)
		if err != nil {
			return 0, 0, err
		}
		oldMatch, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{oldIdentity, snapshotIdentity})
		if err != nil {
			return 0, 0, err
		}
		appendLookup(oldScan, oldMatch)
	}

	projectTag := builder.genNewBindTag()
	projectList := make([]*plan.Expr, 0, len(incomingProjectList)+1+len(tableDef.Cols)+2*len(keyExprs))
	for i, expr := range incomingProjectList {
		projectList = append(projectList, &plan.Expr{
			Typ:  expr.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}},
		})
	}
	var ordinalPos int32
	if preOrdinalPos >= 0 {
		ordinalPos = preOrdinalPos
	} else {
		ordinalPos = int32(len(projectList))
		projectList = append(projectList, DeepCopyExpr(ordinalExpr))
	}
	sourceColCount := len(projectList)
	oldOffset := int32(len(projectList))
	for i, col := range tableDef.Cols {
		projectList = append(projectList, &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: oldTag, ColPos: int32(i)}}})
	}
	// Identity keys can refer directly to the incoming or original row.
	// Computed keys and independent unique probes still need their own slots.
	keyRef := func(expr *plan.Expr) *plan.Expr {
		pos := int32(len(projectList))
		if col := expr.GetCol(); col != nil && col.RelPos == selectTag {
			pos = col.ColPos
		} else if col != nil && col.RelPos == oldTag {
			pos = oldOffset + col.ColPos
		} else {
			projectList = append(projectList, expr)
		}
		return GetColExpr(expr.Typ, projectTag, pos)
	}
	for i, key := range actions.Constraints {
		key.InputKey = keyRef(keyExprs[i])
		key.PriorTarget = keyRef(targetExprs[i])
	}
	if !singleRow {
		lastNodeID = builder.restoreDMLOrder(bindCtx, lastNodeID, ordinalExpr)
	}

	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projectList,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{projectTag},
	}, bindCtx)

	actions.SourceColumns = make([]*plan.Expr, sourceColCount)
	for i, expr := range projectList[:sourceColCount] {
		actions.SourceColumns[i] = &plan.Expr{
			Typ: expr.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: projectTag, ColPos: int32(i)}},
		}
	}
	actions.SourceOrdinal = &plan.Expr{Typ: ordinalType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: projectTag, ColPos: ordinalPos}}}
	actions.OldColumns = make([]*plan.Expr, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		actions.OldColumns[i] = &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: projectTag, ColPos: oldOffset + int32(i)}}}
	}
	return lastNodeID, oldOffset + pkColIdx, nil
}

// appendModernChildFkMarkOks appends, for every non-self-referencing foreign key, a
// MARK join against the parent table and returns one boolean "ok" expression per FK,
// true when the parent row exists or any FK column is NULL (MATCH SIMPLE). A MARK join
// emits exactly one output row per input row, so — unlike a LEFT join — it never
// multiplies child rows when the referenced parent column is non-unique (e.g. a FK to
// the leading prefix of a composite primary key). The joins are binding-tagged, so the
// result survives the full optimizer and is robust to the appended index-helper
// columns a unique-key child carries. childColPos maps a child FK column name to its
// position under selectTag.
func (builder *QueryBuilder) appendModernChildFkMarkOks(
	bindCtx *BindContext,
	tableDef *plan.TableDef,
	lastNodeID int32,
	selectTag int32,
	childColPos func(colName string) int32,
) (int32, []*plan.Expr, error) {
	selectNode := builder.updateInputProjectNode(lastNodeID)
	return builder.appendChildFKChecks(bindCtx, tableDef, lastNodeID, selectTag, childColPos, fkCheckInput, selectNode.ProjectList)
}

type childFKCheckMode uint8

const (
	fkCheckInput childFKCheckMode = iota
	fkCheckODKU
	fkCheckCascade
)

func (builder *QueryBuilder) appendChildFKChecks(
	bindCtx *BindContext, tableDef *plan.TableDef, lastNodeID, selectTag int32,
	childColPos func(string) int32, mode childFKCheckMode, inputProject []*Expr,
) (int32, []*Expr, error) {
	id2name := make(map[uint64]string, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		id2name[col.ColId] = col.Name
	}

	nonSelfFks := make([]*plan.ForeignKeyDef, 0, len(tableDef.Fkeys))
	for _, fk := range tableDef.Fkeys {
		if fk.ForeignTbl != 0 {
			if len(fk.Cols) == 0 || len(fk.Cols) != len(fk.ForeignCols) {
				return 0, nil, moerr.NewInternalErrorf(builder.GetContext(), "inconsistent foreign key columns for %s", tableDef.Name)
			}
			nonSelfFks = append(nonSelfFks, fk)
		}
	}
	if len(nonSelfFks) == 0 {
		return lastNodeID, nil, nil
	}
	lockForeignKeys := mode != fkCheckODKU
	if proc := builder.compCtx.GetProcess(); proc != nil {
		if txnOp := proc.GetTxnOperator(); txnOp != nil {
			lockForeignKeys = lockForeignKeys && txnOp.Txn().IsPessimistic()
		}
	}

	parentColNames := func(parent *plan.TableDef, colIDs []uint64) ([]string, error) {
		idToName := make(map[uint64]string, len(parent.Cols))
		for _, col := range parent.Cols {
			idToName[col.ColId] = col.Name
		}
		names := make([]string, len(colIDs))
		for i, id := range colIDs {
			var ok bool
			if names[i], ok = idToName[id]; !ok {
				return nil, moerr.NewInternalErrorf(builder.GetContext(),
					"foreign-key parent column %d not found", id)
			}
		}
		return names, nil
	}
	partsEqual := func(parts, names []string) bool {
		if len(parts) != len(names) {
			return false
		}
		for i := range parts {
			if catalog.ResolveAlias(parts[i]) != names[i] {
				return false
			}
		}
		return true
	}
	validationFks := nonSelfFks
	type foreignKeyLock struct {
		tableDef  *plan.TableDef
		objRef    *plan.ObjectRef
		expr      *plan.Expr
		typ       plan.Type
		lockTable bool
	}
	foreignKeyLocks := make([]foreignKeyLock, 0, len(nonSelfFks))
	if lockForeignKeys {
		type orderedFK struct {
			fk  *plan.ForeignKeyDef
			key string
		}
		ordered := make([]orderedFK, 0, len(nonSelfFks))
		for _, fk := range nonSelfFks {
			_, parentTableDef, err := builder.compCtx.ResolveById(fk.ForeignTbl, bindCtx.snapshot)
			if err != nil {
				return 0, nil, err
			}
			if parentTableDef == nil {
				return 0, nil, moerr.NewInternalErrorf(builder.GetContext(), "parent table %d not found", fk.ForeignTbl)
			}
			referencedNames, err := parentColNames(parentTableDef, fk.ForeignCols)
			if err != nil {
				return 0, nil, err
			}
			pkeyNames := []string(nil)
			if parentTableDef.Pkey != nil {
				pkeyNames = parentTableDef.Pkey.Names
				if len(pkeyNames) == 0 && parentTableDef.Pkey.PkeyColName != "" {
					pkeyNames = []string{parentTableDef.Pkey.PkeyColName}
				}
			}
			// Base-table locks sort before hidden-index locks, matching the parent
			// REPLACE pre-phase. Hidden targets then use the physical index-table
			// name as the stable order shared by both sides.
			targetKey := "0:"
			if !partsEqual(pkeyNames, referencedNames) {
				for _, idxDef := range parentTableDef.Indexes {
					if idxDef.Unique && partsEqual(idxDef.Parts, referencedNames) {
						targetKey = "1:" + idxDef.IndexTableName
						break
					}
				}
			}
			ordered = append(ordered, orderedFK{
				fk:  fk,
				key: fmt.Sprintf("%020d:%s", fk.ForeignTbl, targetKey),
			})
		}
		slices.SortStableFunc(ordered, func(left, right orderedFK) int {
			return strings.Compare(left.key, right.key)
		})
		nonSelfFks = make([]*plan.ForeignKeyDef, len(ordered))
		for i := range ordered {
			nonSelfFks[i] = ordered[i].fk
		}
	}

	if lockForeignKeys {
		for _, fk := range nonSelfFks {
			parentObjRef, parentTableDef, err := builder.compCtx.ResolveById(fk.ForeignTbl, bindCtx.snapshot)
			if err != nil {
				return 0, nil, err
			}
			if parentTableDef == nil {
				return 0, nil, moerr.NewInternalErrorf(builder.GetContext(), "parent table %d not found", fk.ForeignTbl)
			}
			referencedNames, err := parentColNames(parentTableDef, fk.ForeignCols)
			if err != nil {
				return 0, nil, err
			}
			childExprs := make([]*plan.Expr, len(fk.Cols))
			for i, childColID := range fk.Cols {
				pos := childColPos(id2name[childColID])
				childExpr := &plan.Expr{Typ: inputProject[pos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectTag, ColPos: int32(pos),
				}}}
				var parentCol *plan.ColDef
				for _, col := range parentTableDef.Cols {
					if col.ColId == fk.ForeignCols[i] {
						parentCol = col
						break
					}
				}
				if parentCol == nil {
					return 0, nil, moerr.NewInternalErrorf(builder.GetContext(),
						"foreign-key parent column %s not found", referencedNames[i])
				}
				childExprs[i], err = makePlan2AssignmentCastExpr(
					builder.GetContext(), childExpr, parentCol.Typ)
				if err != nil {
					return 0, nil, err
				}
			}

			var lockExpr *plan.Expr
			var lockTableDef *plan.TableDef
			var lockObjRef *plan.ObjectRef
			lockTable := false
			var pkeyNames []string
			if parentTableDef.Pkey != nil {
				pkeyNames = parentTableDef.Pkey.Names
				if len(pkeyNames) == 0 && parentTableDef.Pkey.PkeyColName != "" {
					pkeyNames = []string{parentTableDef.Pkey.PkeyColName}
				}
			}
			if partsEqual(pkeyNames, referencedNames) {
				lockTableDef = parentTableDef
				lockObjRef = parentObjRef
				if len(childExprs) == 1 {
					lockExpr = childExprs[0]
				} else {
					lockExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", childExprs)
					if err != nil {
						return 0, nil, err
					}
				}
			} else {
				var matchedIndex *plan.IndexDef
				for _, idxDef := range parentTableDef.Indexes {
					if idxDef.Unique && partsEqual(idxDef.Parts, referencedNames) {
						matchedIndex = idxDef
						break
					}
				}
				if matchedIndex == nil {
					// Legacy schemas may reference a non-unique prefix of a composite key.
					// Such a reference has no physical point-lock key, so serialize it with
					// parent mutations before the validation scan using a shared table lock.
					lockTableDef = parentTableDef
					lockObjRef = parentObjRef
					lockExpr = childExprs[0]
					lockTable = true
				} else {
					lockObjRef, lockTableDef, err = builder.compCtx.ResolveIndexTableByRef(
						parentObjRef, matchedIndex.IndexTableName, bindCtx.snapshot)
					if err != nil {
						return 0, nil, err
					}
					prefixLengths, err := indexPartTransforms(matchedIndex)
					if err != nil {
						return 0, nil, err
					}
					keyParts := make([]*plan.Expr, len(childExprs))
					for i, expr := range childExprs {
						keyParts[i], err = builder.makeIndexPartExprFromInputExpr(expr, referencedNames[i], prefixLengths)
						if err != nil {
							return 0, nil, err
						}
					}
					if indexTableStoresSerializedKey(matchedIndex) {
						lockExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", keyParts)
						if err != nil {
							return 0, nil, err
						}
					} else {
						lockExpr = keyParts[0]
					}
				}
			}
			lockPkPos, lockTyp := getPkPos(lockTableDef, false)
			if lockPkPos < 0 {
				return 0, nil, moerr.NewInternalErrorf(builder.GetContext(),
					"foreign-key lock table %s has no primary key", lockTableDef.Name)
			}
			foreignKeyLocks = append(foreignKeyLocks, foreignKeyLock{
				tableDef:  lockTableDef,
				objRef:    lockObjRef,
				expr:      lockExpr,
				typ:       lockTyp,
				lockTable: lockTable,
			})
		}
	}

	if lockForeignKeys {
		rowProject := getProjectionByLastNodeWithTag(builder, lastNodeID, selectTag)
		lockTag := builder.genNewBindTag()
		lockProject := slices.Clone(rowProject)
		lockTargets := make([]*plan.LockTarget, 0, len(foreignKeyLocks))
		for _, fkLock := range foreignKeyLocks {
			lockProject = append(lockProject, fkLock.expr)
			lockTargets = append(lockTargets, &plan.LockTarget{
				TableId: fkLock.tableDef.TblId, ObjRef: fkLock.objRef,
				PrimaryColIdxInBat: int32(len(lockProject) - 1), PrimaryColRelPos: lockTag,
				PrimaryColTyp: fkLock.typ, Mode: lockpb.LockMode_Shared, LockTable: fkLock.lockTable,
			})
		}
		baseTableIDs := make(map[uint64]struct{}, len(nonSelfFks))
		for _, fk := range nonSelfFks {
			baseTableIDs[fk.ForeignTbl] = struct{}{}
		}
		sortForeignKeyLockTargets(lockTargets, baseTableIDs)
		lockInputID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{lastNodeID},
			ProjectList: lockProject, BindingTags: []int32{lockTag},
		}, bindCtx)
		lockOutput := getProjectionByLastNodeWithTag(builder, lockInputID, lockTag)
		lockNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_LOCK_OP, Children: []int32{lockInputID},
			TableDef: foreignKeyLocks[0].tableDef, LockTargets: lockTargets,
		}, bindCtx)
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{lockNodeID},
			ProjectList: slices.Clone(lockOutput[:len(rowProject)]), BindingTags: []int32{selectTag},
		}, bindCtx)

		// Materialize the row image only after every referenced key has been locked.
		// The final validation/DML step consumes this single sink dependency, avoiding
		// unsupported multi-hop sink chains while preserving lock-before-scan ordering.
		lockSinkID := appendSinkNodeWithTag(builder, bindCtx, lastNodeID, selectTag)
		lockStep := builder.appendStep(lockSinkID)
		lastNodeID = builder.appendTaggedSinkScan(bindCtx, lockStep, selectTag)
		inputProject = builder.qry.Nodes[lastNodeID].ProjectList
	}
	oks := make([]*plan.Expr, 0, len(nonSelfFks))
	for _, fk := range validationFks {
		parentObjRef, parentTableDef, err := builder.compCtx.ResolveById(fk.ForeignTbl, bindCtx.snapshot)
		if err != nil {
			return 0, nil, err
		}

		parentTag := builder.genNewBindTag()
		builder.addNameByColRef(parentTag, parentTableDef)
		parentScanID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     parentTableDef,
			ObjRef:       parentObjRef,
			BindingTags:  []int32{parentTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)

		parentColId2Pos := make(map[uint64]int, len(parentTableDef.Cols))
		for i, col := range parentTableDef.Cols {
			parentColId2Pos[col.ColId] = i
		}

		joinPreds := make([]*plan.Expr, 0, len(fk.Cols))
		nullConds := make([]*plan.Expr, 0, len(fk.Cols))
		for k, childColId := range fk.Cols {
			childName, exists := id2name[childColId]
			if !exists {
				return 0, nil, moerr.NewInternalError(builder.GetContext(), "unknown FK child column")
			}
			childPos := childColPos(childName)
			if childPos < 0 || int(childPos) >= len(inputProject) {
				return 0, nil, moerr.NewInternalError(builder.GetContext(), "invalid FK input column position")
			}
			childTyp := inputProject[childPos].Typ
			parentPos, exists := parentColId2Pos[fk.ForeignCols[k]]
			if !exists {
				return 0, nil, moerr.NewInternalErrorf(builder.GetContext(), "foreign-key parent column %d not found", fk.ForeignCols[k])
			}
			parentTyp := parentTableDef.Cols[parentPos].Typ

			childExpr := GetColExpr(childTyp, selectTag, childPos)
			parentExpr := GetColExpr(parentTyp, parentTag, int32(parentPos))
			cond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{childExpr, parentExpr})
			if err != nil {
				return 0, nil, err
			}
			joinPreds = append(joinPreds, cond)
			nullCond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{DeepCopyExpr(childExpr)})
			if err != nil {
				return 0, nil, err
			}
			nullConds = append(nullConds, nullCond)
		}

		var ok *Expr
		lastNodeID, ok, err = builder.appendChildFKMatch(bindCtx, lastNodeID, parentScanID, fk, joinPreds, mode)
		if err != nil {
			return 0, nil, err
		}

		// MATCH SIMPLE exempts a child with any NULL component.
		for _, nc := range nullConds {
			ok, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{ok, nc})
			if err != nil {
				return 0, nil, err
			}
		}
		oks = append(oks, ok)
	}

	return lastNodeID, oks, nil
}

func exactFKColumnEqualities(predicates []*Expr) bool {
	for _, pred := range predicates {
		fn := pred.GetF()
		if !repeatableEquality(pred) || fn.Args[0].GetCol() == nil || fn.Args[1].GetCol() == nil ||
			!exactHashJoinEquality(fn.Args[0], fn.Args[1]) {
			return false
		}
	}
	return true
}

// A cascade has already chosen its rows. It can build on those rows and
// stream the parent, provided each row can have at most one witness.
// Preserve input order for admission and multiplicity for non-unique keys.
func (builder *QueryBuilder) appendChildFKMatch(
	ctx *BindContext, child, parent int32, fk *plan.ForeignKeyDef, predicates []*Expr, mode childFKCheckMode,
) (int32, *Expr, error) {
	if mode == fkCheckCascade && exactFKColumnEqualities(predicates) {
		unique, err := updateParentReferenceIsUnique(builder.GetContext(), builder.qry.Nodes[parent].TableDef, fk.ForeignCols)
		if err != nil {
			return 0, nil, err
		}
		if unique {
			join := &Node{
				NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
				Children: []int32{child, parent}, OnList: predicates, SpillMem: builder.joinSpillMem,
			}
			if builder.sinkColRef != nil {
				// Positional actions are added after join ordering.
				join.Children[0], join.Children[1] = parent, child
				join.JoinType, join.IsRightJoin = plan.Node_RIGHT, true
			}
			node := builder.appendNode(join, ctx)
			// Equality rejects NULL. After outer null extension a non-NULL
			// parent component therefore identifies a complete match.
			witness := DeepCopyExpr(predicates[0].GetF().Args[1])
			witness.Typ.NotNullable = false
			ok, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{witness})
			return node, ok, err
		}
	}
	// Keep the loop predicate until the optimizer has costed the locked
	// input. A MARK with one exact key can return UNKNOWN (including for
	// an absent key when some parent key is NULL). Only TRUE is a witness.
	// The separate per-component isnull tests still own MATCH SIMPLE.
	canHash := mode == fkCheckInput && builder.qry.StmtType == plan.Query_INSERT &&
		len(predicates) == 1 && !predicates[0].Typ.NotNullable && exactFKColumnEqualities(predicates)
	id, mark, err := builder.insertMarkJoin(child, parent, predicates, nil, false, ctx)
	if err != nil || !canHash {
		return id, mark, err
	}
	if builder.nullableInsertFKMarks == nil {
		builder.nullableInsertFKMarks = make(map[int32]bool)
	}
	builder.nullableInsertFKMarks[id] = true
	mark.Typ.NotNullable = false
	ok, err := builder.applyExistenceGates(mark, nil, false)
	return id, ok, err
}

func (builder *QueryBuilder) assertParentExists(ok *Expr) (*Expr, error) {
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
		ok,
		makePlan2StringConstExprWithType("Cannot add or update a child row: a foreign key constraint fails"),
		makePlan2StringConstExprWithType(foreignKeyNoReferencedRowAssert),
	})
}

// buildModernChildFkAssert enforces the modern plain-INSERT child→parent foreign-key
// check entirely in the data flow: for every row whose foreign key has no matching
// parent the statement fails. It is binding-tagged (so it survives the full optimizer
// and is robust to a unique-key child's appended index-helper columns) and uses MARK
// joins (so a FK to a non-unique parent column never multiplies the inserted rows),
// replacing the post-createQuery appendForeignConstrantPlan over the materialized
// image. A NULL foreign-key value satisfies the constraint (MATCH SIMPLE); a
// self-referencing FK (ForeignTbl == 0) is left to the post-execution DetectSql.
//
// childColPos maps a child FK column name to its position under selectTag. It
// re-projects the original columns under a fresh tag (positions preserved, so
// colName2Idx stays valid) and returns that tag.
func (builder *QueryBuilder) buildModernChildFkAssert(
	bindCtx *BindContext,
	tableDef *plan.TableDef,
	lastNodeID int32,
	selectTag int32,
	childColPos func(colName string) int32,
) (int32, int32, error) {
	projLen := len(builder.qry.Nodes[lastNodeID].ProjectList)
	childTyps := make([]plan.Type, projLen)
	for i, e := range builder.qry.Nodes[lastNodeID].ProjectList {
		childTyps[i] = e.Typ
	}

	lastNodeID, oks, err := builder.appendModernChildFkMarkOks(bindCtx, tableDef, lastNodeID, selectTag, childColPos)
	if err != nil {
		return 0, 0, err
	}
	if len(oks) == 0 {
		return lastNodeID, selectTag, nil // only self-referencing FKs: nothing to assert here
	}

	assertConds := make([]*plan.Expr, len(oks))
	for i, ok := range oks {
		assertConds[i], err = builder.assertParentExists(ok)
		if err != nil {
			return 0, 0, err
		}
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{lastNodeID},
		FilterList: assertConds,
	}, bindCtx)

	newTag := builder.genNewBindTag()
	newProjList := make([]*plan.Expr, projLen)
	for i := 0; i < projLen; i++ {
		newProjList[i] = &plan.Expr{Typ: childTyps[i], Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}}}
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: newProjList,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{newTag},
	}, bindCtx)
	return lastNodeID, newTag, nil
}

// buildInsertIgnoreFkFilter implements INSERT IGNORE child→parent foreign-key
// semantics on the modern path: instead of asserting it drops the rows whose foreign
// key has no matching parent, keeping the rest — MySQL's row-skip behaviour. It shares
// the binding-tagged MARK-join existence check with buildModernChildFkAssert (so a FK
// to a non-unique parent column never multiplies the surviving rows), then keeps a row
// only when every FK is satisfied. A NULL foreign-key value satisfies the constraint
// (MATCH SIMPLE) and is kept; a self-referencing FK (ForeignTbl == 0) is left to the
// post-execution DetectSql. The new-row column layout (and colName2Idx positions) is
// preserved under the returned binding tag.
func (builder *QueryBuilder) buildInsertIgnoreFkFilter(
	bindCtx *BindContext,
	tableDef *plan.TableDef,
	lastNodeID int32,
	selectTag int32,
	colName2Idx map[string]int32,
) (int32, int32, error) {
	projLen := len(builder.qry.Nodes[lastNodeID].ProjectList)
	childTyps := make([]plan.Type, projLen)
	for i, e := range builder.qry.Nodes[lastNodeID].ProjectList {
		childTyps[i] = e.Typ
	}

	lastNodeID, oks, err := builder.appendModernChildFkMarkOks(bindCtx, tableDef, lastNodeID, selectTag,
		func(colName string) int32 { return colName2Idx[tableDef.Name+"."+colName] })
	if err != nil {
		return 0, 0, err
	}
	if len(oks) == 0 {
		return lastNodeID, selectTag, nil // only self-referencing FKs: nothing to drop here
	}

	// Keep a row only when every foreign key is satisfied (FilterList ANDs its conds).
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{lastNodeID},
		FilterList: oks,
	}, bindCtx)

	newTag := builder.genNewBindTag()
	newProjList := make([]*plan.Expr, projLen)
	for i := 0; i < projLen; i++ {
		newProjList[i] = &plan.Expr{Typ: childTyps[i], Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}}}
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: newProjList,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{newTag},
	}, bindCtx)
	return lastNodeID, newTag, nil
}

func (builder *QueryBuilder) bindOnDuplicateAssignments(
	bindCtx *BindContext,
	tableDef *plan.TableDef,
	scanTag, selectTag int32,
	assignments tree.UpdateExprs,
) (map[string]*plan.Expr, []string, []*plan.Expr, error) {
	binder := NewOndupUpdateBinder(builder.GetContext(), builder, bindCtx, scanTag, selectTag, tableDef)
	defer binder.registerTagBindings()()
	updates := make(map[string]*plan.Expr, len(assignments))
	names := make([]string, 0, len(assignments))
	exprs := make([]*plan.Expr, 0, len(assignments))
	for _, assignment := range assignments {
		if assignment == nil || len(assignment.Names) != 1 {
			return nil, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "invalid ON DUPLICATE KEY UPDATE assignment")
		}
		if bindCtx != nil && bindCtx.insertAlias != nil {
			if err := checkTargetQualifier(builder.GetContext(), tableDef, assignment.Names[0]); err != nil {
				return nil, nil, nil, err
			}
		}
		colName := assignment.Names[0].ColName()
		index, ok := tableDef.Name2ColIndex[colName]
		if !ok || index < 0 || int(index) >= len(tableDef.Cols) {
			return nil, nil, nil, moerr.NewInvalidInputf(builder.GetContext(), "column '%s' does not exist", assignment.Names[0].ColNameOrigin())
		}
		col := tableDef.Cols[index]
		if col.GeneratedCol != nil {
			if _, ok := assignment.Expr.(*tree.DefaultVal); ok {
				continue
			}
			return nil, nil, nil, moerr.NewGeneratedColumnValue(builder.GetContext(), colName, tableDef.Name)
		}
		var expr *plan.Expr
		var err error
		if _, ok := assignment.Expr.(*tree.DefaultVal); ok {
			if col.Typ.AutoIncr {
				return nil, nil, nil, moerr.NewUnsupportedDML(builder.GetContext(), "auto_increment default value")
			}
			expr, err = updateDefault(builder.GetContext(), col, builder.isInsertIgnore)
		} else {
			expr, err = binder.BindAssignmentExpr(assignment.Expr, col.Typ)
		}
		if err != nil {
			return nil, nil, nil, err
		}
		expr, err = builder.forceAssignmentCastExpr(expr, col.Typ, false)
		if err != nil {
			return nil, nil, nil, err
		}
		updates[col.Name] = expr
		names = append(names, col.Name)
		exprs = append(exprs, expr)
	}
	return updates, names, exprs, nil
}

// noODKUConflict proves that every declared SQL uniqueness constraint is
// absent or has an existing all-NULL input proof. An index filtered from the
// physical plan without that proof cannot be treated as absent.
func noODKUConflict(fakePrimary bool, declared, planned []*plan.IndexDef, skipped []bool) bool {
	if !fakePrimary {
		return false
	}
	for _, index := range declared {
		if !index.Unique {
			continue
		}
		proven := false
		for i, candidate := range planned {
			if candidate == index && i < len(skipped) && skipped[i] {
				proven = true
				break
			}
		}
		if !proven {
			return false
		}
	}
	return true
}

// validateUnusedODKU binds the unreachable update clause without adding it to
// the execution steps. Bound parameter leaves remain part of prepared SQL.
func (builder *QueryBuilder) validateUnusedODKU(
	bindCtx *BindContext,
	tableDef *plan.TableDef,
	scanTag, selectTag int32,
	assignments tree.UpdateExprs,
) error {
	previousParams := builder.odkuValidationParams
	previousSteps := slices.Clone(builder.qry.Steps)
	firstNewNode := len(builder.qry.Nodes)
	builder.odkuValidationParams = make(map[int32]*plan.Expr)
	defer func() {
		builder.odkuValidationParams = previousParams
		builder.qry.Steps = previousSteps
	}()
	_, _, _, err := builder.bindOnDuplicateAssignments(bindCtx, tableDef, scanTag, selectTag, assignments)
	if err != nil {
		return err
	}
	dependencies := NewGetParamRule()
	for _, node := range builder.qry.Nodes[firstNewNode:] {
		dependencies.MatchNode(node)
	}
	builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies, dependencies.schemas...)
	if builder.isPrepareStatement {
		positions := make([]int32, 0, len(builder.odkuValidationParams))
		for position := range builder.odkuValidationParams {
			positions = append(positions, position)
		}
		slices.Sort(positions)
		for _, position := range positions {
			builder.qry.Params = append(builder.qry.Params, builder.odkuValidationParams[position])
		}
	}
	return nil
}

func (builder *QueryBuilder) appendDedupAndMultiUpdateNodesForBindInsert(
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	lastNodeID int32,
	colName2Idx map[string]int32,
	skipUniqueIdx []bool,
	astUpdateExprs tree.UpdateExprs,
	irregularIndexes []*plan.IndexDef,
	declaredIndexes []*plan.IndexDef,
) (int32, error) {
	tableDef := dmlCtx.tableDefs[0]
	pkName := tableDef.Pkey.PkeyColName
	isFakePK := pkName == catalog.FakePrimaryKeyColName

	// For fake-PK tables (no explicit primary key), the first usable unique
	// index plays the role of the primary key for conflict detection and for
	// carrying ON DUPLICATE KEY UPDATE. firstUniqueIdxPos == -1 means the table
	// has neither a real PK nor any usable unique key.
	firstUniqueIdxPos := -1
	for i, idxDef := range tableDef.Indexes {
		if idxDef.Unique && !skipUniqueIdx[i] {
			firstUniqueIdxPos = i
			break
		}
	}

	// Vector/text index metadata tables carry an algorithm-specific TableType.
	// Index maintenance uses ODKU on these real-PK key/value tables; plain
	// INSERT into the internal index table types is rejected by this path.
	// Temporary tables are ordinary user DML targets even though their durable
	// relkind is distinct; accept either the catalog marker or the session-scoped
	// resolution bit without admitting any of the internal index table types.
	isOnDupUpdate := len(astUpdateExprs) > 0 &&
		!(len(astUpdateExprs) == 1 && astUpdateExprs[0] == nil)
	isRegularDMLTarget := tableDef.TableType == catalog.SystemOrdinaryRel ||
		tableDef.TableType == catalog.SystemIndexRel ||
		tableDef.TableType == catalog.SystemTemporaryTable ||
		tableDef.IsTemporary
	if !isOnDupUpdate &&
		!isRegularDMLTarget {
		return 0, moerr.NewUnsupportedDML(builder.GetContext(), "insert into vector/text index table")
	}

	var (
		err         error
		onDupAction plan.Node_OnDuplicateAction
	)

	selectNode := builder.qry.Nodes[lastNodeID]
	selectTag := selectNode.BindingTags[0]
	scanTag := builder.genNewBindTag()
	oldRowTag, oldRowOffset := scanTag, int32(0)
	oldColumn := func(pos int32) *plan.Expr {
		typ := tableDef.Cols[pos].Typ
		typ.NotNullable = false // A new owner has no original row.
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: oldRowTag, ColPos: oldRowOffset + pos}}}
	}
	updateExprs := make(map[string]*plan.Expr)
	autoUpdateCols := make(map[string]bool)
	var orderedNames []string
	var orderedExprs []*plan.Expr
	var explicitAssignments, implicitAssignments int
	affectedCols := make(map[string]bool)
	pkMayChange := false

	if len(astUpdateExprs) == 0 {
		onDupAction = plan.Node_FAIL
	} else if len(astUpdateExprs) == 1 && astUpdateExprs[0] == nil {
		onDupAction = plan.Node_IGNORE
	} else if noODKUConflict(isFakePK, declaredIndexes, tableDef.Indexes, skipUniqueIdx) {
		if err = builder.validateUnusedODKU(bindCtx, tableDef, scanTag, selectTag, astUpdateExprs); err != nil {
			return 0, err
		}
		onDupAction = plan.Node_FAIL
	} else if isFakePK && firstUniqueIdxPos < 0 {
		return 0, moerr.NewUnsupportedDML(builder.GetContext(), "cannot resolve unique constraint for duplicate update")
	} else {
		onDupAction = plan.Node_UPDATE

		updateExprs, orderedNames, orderedExprs, err = builder.bindOnDuplicateAssignments(bindCtx, tableDef, scanTag, selectTag, astUpdateExprs)
		if err != nil {
			return 0, err
		}

		explicitAssignments = len(orderedNames)

		for _, col := range tableDef.Cols {
			if col.OnUpdate != nil && col.OnUpdate.Expr != nil && updateExprs[col.Name] == nil {
				newDefExpr := DeepCopyExpr(col.OnUpdate.Expr)
				err = replaceFuncId(builder.GetContext(), newDefExpr)
				if err != nil {
					return 0, err
				}

				updateExprs[col.Name] = newDefExpr
				autoUpdateCols[col.Name] = true
				orderedNames = append(orderedNames, col.Name)
				orderedExprs = append(orderedExprs, newDefExpr)
				implicitAssignments++
			}
		}

		for i, updateExpr := range orderedExprs {
			lastNodeID, updateExpr, err = builder.flattenSubqueries(lastNodeID, updateExpr, bindCtx)
			if err != nil {
				return 0, err
			}
			orderedExprs[i] = updateExpr
			updateExprs[orderedNames[i]] = updateExpr
		}

		affectedCols = odkuAffectedColumns(tableDef, orderedNames)
		for _, part := range tableDef.Pkey.Names {
			pkMayChange = pkMayChange || affectedCols[part]
		}

		// Recompute generated columns from the final updated row image, so
		// ON DUPLICATE KEY UPDATE stays consistent with regular UPDATE behavior.
		finalRowExprs := make([]*plan.Expr, len(tableDef.Cols))
		for i, col := range tableDef.Cols {
			finalRowExprs[i] = GetColExpr(col.Typ, scanTag, int32(i))
		}
		for _, col := range tableDef.Cols {
			if col.GeneratedCol == nil {
				continue
			}
			genExpr := builder.applyGeneratedColumnAssignmentCast(
				DeepCopyExpr(col.GeneratedCol.Expr),
				builder.isInsertIgnore,
			)
			genExpr = substituteColRefsInExpr(genExpr, finalRowExprs, 0)
			updateExprs[col.Name] = genExpr
			orderedNames = append(orderedNames, col.Name)
			orderedExprs = append(orderedExprs, genExpr)
		}
	}

	// A composite PK is stored as a separate encoded column. Recompute it
	// after the assignments and generated columns have updated the row image.
	if pkMayChange && len(tableDef.Pkey.Names) > 1 {
		parts := make([]*plan.Expr, len(tableDef.Pkey.Names))
		for i, name := range tableDef.Pkey.Names {
			pos, ok := tableDef.Name2ColIndex[name]
			if !ok || pos < 0 || int(pos) >= len(tableDef.Cols) {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "missing primary key column %s", name)
			}
			parts[i] = &plan.Expr{
				Typ:  tableDef.Cols[pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: pos}},
			}
		}
		compositePK, e := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", parts)
		if e != nil {
			return 0, e
		}
		if pos, ok := tableDef.Name2ColIndex[pkName]; !ok || pos < 0 || int(pos) >= len(tableDef.Cols) {
			return 0, moerr.NewInternalErrorf(builder.GetContext(), "missing physical primary key column %s", pkName)
		}
		updateExprs[pkName] = compositePK
		orderedNames = append(orderedNames, pkName)
		orderedExprs = append(orderedExprs, compositePK)
	}

	// Irregular-index (IVF/fulltext) maintenance source for plain INSERT/LOAD (no
	// conflict resolution): materialize the pre-dedup new-row image and let the
	// dedup read a sink-scan of it, so the same image feeds the post-createQuery
	// insert maintenance. IGNORE is handled later from the surviving rows;
	// UPDATE uses the final merged image and also drops the old entries.
	// Row-scoped child→parent foreign-key handling. Both validate only the
	// statement's own rows, so neither false-positives on rows inserted earlier
	// under FOREIGN_KEY_CHECKS=0 nor scales with table size:
	//   - plain INSERT asserts parent existence in the data flow and fails the
	//     statement on a missing parent (buildModernChildFkAssert);
	//   - INSERT IGNORE drops the offending rows in the data flow instead of
	//     asserting (buildInsertIgnoreFkFilter), so the MULTI_UPDATE inserts only
	//     the surviving rows — MySQL's row-skip semantics.
	// ON DUPLICATE KEY UPDATE runs its own in-plan assert over the final merged
	// image (handled earlier, with appendOnDupIrregularMaintSource).
	// INSERT IGNORE applies CHECK constraints as a FILTER. Materialize unique-key
	// lock columns before that filter so its pass-through projection preserves the
	// physical vectors consumed by LockOp.
	lockKeysMaterializedBeforeChecks := false
	if onDupAction == plan.Node_IGNORE && (len(tableDef.Checks) > 0 || builder.hasViewCheckOptions(tableDef, tableDef.OriginalName)) {
		needsLockKeyProjection, err := hasMaterializedInsertUniqueLockKey(tableDef, skipUniqueIdx)
		if err != nil {
			return 0, err
		}
		if needsLockKeyProjection {
			lastNodeID, selectTag, selectNode = builder.appendInsertLockKeyProjection(
				bindCtx,
				lastNodeID,
			)
			if err = builder.materializeInsertUniqueLockKeys(tableDef, skipUniqueIdx, colName2Idx, selectNode); err != nil {
				return 0, err
			}
			lockKeysMaterializedBeforeChecks = true
		}
	}

	earlyIgnoreSingleRow := false
	preIgnoreOrdinalPos := int32(-1)
	if onDupAction == plan.Node_FAIL {
		fkEnabled, err := builder.modernInsertFkCheckEnabled(tableDef)
		if err != nil {
			return 0, err
		}
		if fkEnabled {
			// Assert parent existence in the data flow (binding-tagged, robust to a
			// unique-key child's appended index-helper columns) instead of the
			// post-createQuery appendForeignConstrantPlan over the materialized image.
			if lastNodeID, selectTag, err = builder.buildModernChildFkAssert(bindCtx, tableDef, lastNodeID, selectTag,
				func(colName string) int32 { return colName2Idx[tableDef.Name+"."+colName] }); err != nil {
				return 0, err
			}
			selectNode = builder.qry.Nodes[lastNodeID]
		}
	} else if onDupAction == plan.Node_IGNORE {
		if builder.hasSubqueryViewCheckOptions(tableDef, tableDef.OriginalName) {
			if builder.odkuSourceAtMostOne(lastNodeID) {
				earlyIgnoreSingleRow = true
			} else if !builder.canSkipDedup(tableDef) && (!isFakePK || firstUniqueIdxPos >= 0) {
				// Capture the original source ordinal BEFORE any incoming
				// subquery view-check join (e.g. a right-oriented hash join or
				// parallel MARK join) can reorder surviving rows ahead of
				// first-winner IGNORE key admission.
				var preIgnoreOrdExpr *plan.Expr
				lastNodeID, preIgnoreOrdExpr, err = builder.numberDMLRows(bindCtx, lastNodeID)
				if err != nil {
					return 0, err
				}
				ordTag := builder.genNewBindTag()
				ordProj := make([]*plan.Expr, len(selectNode.ProjectList)+1)
				for i, e := range selectNode.ProjectList {
					ordProj[i] = &plan.Expr{Typ: e.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}}}
				}
				preIgnoreOrdinalPos = int32(len(selectNode.ProjectList))
				ordProj[preIgnoreOrdinalPos] = DeepCopyExpr(preIgnoreOrdExpr)
				lastNodeID = builder.appendNode(&plan.Node{
					NodeType:    plan.Node_PROJECT,
					Children:    []int32{lastNodeID},
					ProjectList: ordProj,
					BindingTags: []int32{ordTag},
				}, bindCtx)
				selectTag = ordTag
				selectNode = builder.qry.Nodes[lastNodeID]
			}
		}
		incomingProjLen := len(selectNode.ProjectList)
		var incomingTyps []plan.Type
		if preIgnoreOrdinalPos >= 0 {
			incomingTyps = make([]plan.Type, incomingProjLen)
			for i, e := range selectNode.ProjectList {
				incomingTyps[i] = e.Typ
			}
		}
		lastNodeID, err = appendCheckConstraintPlan(
			builder,
			bindCtx,
			tableDef,
			lastNodeID,
			selectTag,
			colName2Idx,
			true,
		)
		if err != nil {
			return 0, err
		}
		if preIgnoreOrdinalPos >= 0 {
			newTag := builder.genNewBindTag()
			newProjList := make([]*plan.Expr, incomingProjLen)
			for i := 0; i < incomingProjLen; i++ {
				newProjList[i] = &plan.Expr{Typ: incomingTyps[i], Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}}}
			}
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{lastNodeID},
				ProjectList: newProjList,
				BindingTags: []int32{newTag},
			}, bindCtx)
			selectTag = newTag
		}
		selectNode = builder.qry.Nodes[lastNodeID]

		fkEnabled, err := builder.modernInsertFkCheckEnabled(tableDef)
		if err != nil {
			return 0, err
		}
		if fkEnabled {
			if lastNodeID, selectTag, err = builder.buildInsertIgnoreFkFilter(bindCtx, tableDef, lastNodeID, selectTag, colName2Idx); err != nil {
				return 0, err
			}
			selectNode = builder.qry.Nodes[lastNodeID]
		}
	}
	if onDupAction == plan.Node_FAIL && (len(irregularIndexes) > 0 || builder.returningRequested) {
		lastNodeID = builder.appendIrregularMaintSource(bindCtx, lastNodeID, irregularIndexes, tableDef, dmlCtx.objRefs[0], builder.returningRequested)
		selectNode = builder.qry.Nodes[lastNodeID]
		selectTag = selectNode.BindingTags[0]
	}

	keyMayChange := pkMayChange
	idxNeedUpdate := make([]bool, len(tableDef.Indexes))
	for i, idxDef := range tableDef.Indexes {
		// Every hidden index row carries the base PK, even when none of the
		// indexed columns changed.
		idxNeedUpdate[i] = pkMayChange
		for _, part := range idxDef.Parts {
			resolved := catalog.ResolveAlias(part)
			if _, ok := updateExprs[resolved]; ok {
				idx, exists := tableDef.Name2ColIndex[resolved]
				generated := exists && tableDef.Cols[idx].GeneratedCol != nil
				if idxDef.Unique {
					keyMayChange = keyMayChange || affectedCols[resolved]
				}
				if !generated || affectedCols[resolved] {
					idxNeedUpdate[i] = true
				}
			}
		}
	}

	// Generated keys can move indirectly when an input column changes.
	if keyMayChange && len(tableDef.RefChildTbls) != 0 {
		changesParent, err := builder.changesReferencedKey(bindCtx, tableDef, func(name string) bool {
			return affectedCols[name]
		})
		if err != nil {
			return 0, err
		}
		if changesParent {
			return 0, moerr.NewUnsupportedDML(builder.GetContext(), "update unique key on duplicate on a referenced table")
		}
	}

	// Materialize lock keys for composite and prefix unique indexes in advance.
	// This guarantees the lock target can find __mo_index_idx_col in colName2Idx.
	if !lockKeysMaterializedBeforeChecks {
		if err = builder.materializeInsertUniqueLockKeys(tableDef, skipUniqueIdx, colName2Idx, selectNode); err != nil {
			return 0, err
		}
	}

	// ODKU resolves one target before evaluating ordered assignments. Keep the
	// normal unique-key checks after resolution to protect the written row.
	useTargetPk := onDupAction == plan.Node_UPDATE
	targetPkPos := int32(-1)
	var actionFKs []*plan.OdkuForeignKeyCheck
	var odkuActions *plan.OdkuActionCtx
	actionFinalPos := int32(-1)
	hasSubqViewChecks := false
	if useTargetPk {
		lastNodeID, selectTag, selectNode = builder.preserveODKUSourceColumns(bindCtx, lastNodeID, selectTag, scanTag, selectNode, orderedExprs, updateExprs)
		preNumberedSingleRow := false
		preOrdinalPos := int32(-1)
		hasSubqViewChecks = !dmlCtx.repartitionUnchanged && builder.hasSubqueryViewCheckOptions(tableDef, tableDef.OriginalName)
		if hasSubqViewChecks {
			// MySQL 8.0 evaluates WITH CHECK OPTION on every incoming offered
			// row BEFORE duplicate-key conflict resolution (sql/sql_insert.cc).
			// Capture the original source ordinal (or proven singleton bound)
			// BEFORE incoming subquery joins so parallel/shuffled check joins
			// cannot permute offered row order prior to ordered ODKU replay.
			if builder.odkuSourceAtMostOne(lastNodeID) {
				preNumberedSingleRow = true
			} else {
				var preOrdinalExpr *plan.Expr
				lastNodeID, preOrdinalExpr, err = builder.numberDMLRows(bindCtx, lastNodeID)
				if err != nil {
					return 0, err
				}
				ordTag := builder.genNewBindTag()
				ordProj := make([]*plan.Expr, len(selectNode.ProjectList)+1)
				for i, e := range selectNode.ProjectList {
					ordProj[i] = &plan.Expr{Typ: e.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}}}
				}
				preOrdinalPos = int32(len(selectNode.ProjectList))
				ordProj[preOrdinalPos] = DeepCopyExpr(preOrdinalExpr)
				lastNodeID = builder.appendNode(&plan.Node{
					NodeType:    plan.Node_PROJECT,
					Children:    []int32{lastNodeID},
					ProjectList: ordProj,
					BindingTags: []int32{ordTag},
				}, bindCtx)
				for _, updateExpr := range orderedExprs {
					replaceColRefTag(updateExpr, selectTag, ordTag)
				}
				for _, updateExpr := range updateExprs {
					replaceColRefTag(updateExpr, selectTag, ordTag)
				}
				selectTag = ordTag
				selectNode = builder.qry.Nodes[lastNodeID]
			}
			incomingProjLen := len(selectNode.ProjectList)
			incomingTyps := make([]plan.Type, incomingProjLen)
			for i, e := range selectNode.ProjectList {
				incomingTyps[i] = e.Typ
			}
			lastNodeID, err = appendSubqueryViewCheckOptionPlan(
				builder, bindCtx, tableDef, tableDef.OriginalName, lastNodeID, selectTag, colName2Idx, false,
			)
			if err != nil {
				return 0, err
			}
			newTag := builder.genNewBindTag()
			newProjList := make([]*plan.Expr, incomingProjLen)
			for i := 0; i < incomingProjLen; i++ {
				newProjList[i] = &plan.Expr{Typ: incomingTyps[i], Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: int32(i)}}}
			}
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{lastNodeID},
				ProjectList: newProjList,
				BindingTags: []int32{newTag},
			}, bindCtx)
			for _, updateExpr := range orderedExprs {
				replaceColRefTag(updateExpr, selectTag, newTag)
			}
			for _, updateExpr := range updateExprs {
				replaceColRefTag(updateExpr, selectTag, newTag)
			}
			selectTag = newTag
			selectNode = builder.qry.Nodes[lastNodeID]
		}
		oldSelectTag := selectTag
		actionFKs, actionFinalPos, err = builder.odkuForeignKeyChecks(tableDef, scanTag, selectTag, selectNode, affectedCols)
		if err != nil {
			return 0, err
		}
		if hasSubqViewChecks && actionFinalPos < 0 {
			actionFinalPos = int32(len(selectNode.ProjectList))
			selectNode.ProjectList = append(selectNode.ProjectList, makePlan2BoolConstExprWithType(true))
		}
		orderedNames, orderedExprs, changeCount, changeColumns := orderODKUUpdatePhases(tableDef, orderedNames, orderedExprs, explicitAssignments, implicitAssignments, autoUpdateCols)
		odkuActions, err = builder.buildODKUActions(tableDef, scanTag, selectTag, colName2Idx, orderedNames, orderedExprs, affectedCols, actionFKs, actionFinalPos)
		if err != nil {
			return 0, err
		}
		odkuActions.ChangeCheckAssignmentCount = uint32(changeCount)
		odkuActions.AutoUpdateAssignmentCount = uint32(implicitAssignments)
		odkuActions.ChangeCheckColumns = changeColumns
		// Keep final FK and subquery view CHECK OPTION validation ahead of physical no-op filtering.
		if len(actionFKs) > 0 || hasSubqViewChecks {
			odkuActions.PhysicalChangedColumn = uint32(len(selectNode.ProjectList) + 1)
			selectNode.ProjectList = append(selectNode.ProjectList, makePlan2BoolConstExprWithType(true))
		}
		if keyMayChange {
			odkuActions.PriorData = &plan.OdkuPriorData{Ref: dmlCtx.objRefs[0], TableDef: tableDef}
		}
		targetSkip := skipUniqueIdx
		if builder.canSkipDedup(tableDef) {
			// The skip policy chooses the PK, or the first usable unique key
			// on a fake-PK table, as the conflict target. Other unique keys
			// still participate in the checks on the resulting write.
			targetSkip = slices.Clone(skipUniqueIdx)
			for i := range targetSkip {
				if !isFakePK || i != firstUniqueIdxPos {
					targetSkip[i] = true
				}
			}
		}
		lastNodeID, targetPkPos, err = builder.buildODKUInput(
			bindCtx, dmlCtx, tableDef, lastNodeID, selectTag, colName2Idx, targetSkip, selectNode.ProjectList, odkuActions,
			preNumberedSingleRow, preOrdinalPos)
		if err != nil {
			return 0, err
		}
		// buildODKUInput already projects the complete lock input. Append
		// any computed lock keys after it, preserving the action positions.
		selectNode = builder.qry.Nodes[lastNodeID]
		selectTag = selectNode.BindingTags[0]

		// The update expressions (e.g. VALUES(col)) were bound against the original
		// select tag; the resolution project re-projects every incoming column at
		// its original position under the new tag, so retarget those references.
		for _, updateExpr := range orderedExprs {
			replaceColRefTag(updateExpr, oldSelectTag, selectTag)
		}
		for _, updateExpr := range updateExprs {
			replaceColRefTag(updateExpr, oldSelectTag, selectTag)
		}
		for _, fk := range actionFKs {
			replaceColRefTag(fk.Eligibility, oldSelectTag, selectTag)
		}
	}

	objRef := dmlCtx.objRefs[0]
	idxObjRefs := make([]*plan.ObjectRef, len(tableDef.Indexes))
	idxTableDefs := make([]*plan.TableDef, len(tableDef.Indexes))

	// The session may already hold an exclusive lock on the private
	// replacement. Keep all unique-index locks and deduplication checks.
	copyOpts := executor.InternalInsertFromContext(builder.compCtx.GetContext())
	copyLocked := copyOpts.IsCopyTarget(tableDef.DbName, tableDef.Name) &&
		copyOpts.LockedCopyTarget != 0 && copyOpts.LockedCopyTarget == tableDef.TblId
	lockTargets := make([]*plan.LockTarget, 0, len(tableDef.Indexes)+1)
	for _, col := range tableDef.Cols {
		if !copyLocked && col.Name == pkName && (pkName != catalog.FakePrimaryKeyColName || useTargetPk) {
			lockPkPos := colName2Idx[tableDef.Name+"."+col.Name]
			lockPkTyp := col.Typ
			claim := constraintKey(tableDef, tableDef.Pkey.Names, selectNode.ProjectList[lockPkPos])
			packedClaim := len(tableDef.Pkey.Names) > 1 && claim != selectNode.ProjectList[lockPkPos]
			if useTargetPk && (firstUniqueIdxPos >= 0 || packedClaim) {
				// Lock the existing row selected by a unique-key conflict. A new
				// row has a NULL target_pk, so retain its incoming PK as the lock
				// identity without changing the DEDUP join's NULL-means-INSERT key.
				lockPkExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce", []*plan.Expr{
					DeepCopyExpr(selectNode.ProjectList[targetPkPos]),
					DeepCopyExpr(claim),
				})
				if err != nil {
					return 0, err
				}
				lockPkPos = int32(len(selectNode.ProjectList))
				selectNode.ProjectList = append(selectNode.ProjectList, lockPkExpr)
				lockPkTyp = lockPkExpr.Typ
			} else if packedClaim {
				lockPkPos = int32(len(selectNode.ProjectList))
				selectNode.ProjectList = append(selectNode.ProjectList, DeepCopyExpr(claim))
			}
			lockTarget := &plan.LockTarget{
				TableId:            tableDef.TblId,
				ObjRef:             DeepCopyObjectRef(objRef),
				PrimaryColIdxInBat: lockPkPos,
				PrimaryColRelPos:   selectTag,
				PrimaryColTyp:      lockPkTyp,
			}
			lockTargets = append(lockTargets, lockTarget)
			break
		}
	}
	// lock unique key table
	for i, idxDef := range tableDef.Indexes {
		if !idxDef.Unique || skipUniqueIdx[i] {
			continue
		}
		idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(dmlCtx.objRefs[0], idxDef.IndexTableName, bindCtx.snapshot)
		if err != nil {
			return 0, err
		}
		var pkIdxInBat int32

		prefixLengths, err := indexPartTransforms(idxDef)
		if err != nil {
			return 0, err
		}
		if len(idxDef.Parts) == 1 && len(prefixLengths) == 0 {
			var ok bool
			pkIdxInBat, ok = colName2Idx[tableDef.Name+"."+idxDef.Parts[0]]
			if !ok {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", idxDef.Parts[0])
			}
		} else {
			lockColName := idxDef.IndexTableName + "." + catalog.IndexTableIndexColName
			var ok bool
			pkIdxInBat, ok = colName2Idx[lockColName]
			if !ok {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", lockColName)
			}
		}
		physicalPkPos, err := builder.indexTableColumnPosition(idxTableDef, indexLookupColumnName(idxDef))
		if err != nil {
			return 0, err
		}
		physicalType := indexKeyStorageType(idxTableDef.Cols[physicalPkPos].Typ)
		if selectNode.ProjectList[pkIdxInBat].Typ.Id != physicalType.Id {
			key, e := bindIndexKeyStorageExpr(builder, DeepCopyExpr(selectNode.ProjectList[pkIdxInBat]), physicalType)
			if e != nil {
				return 0, e
			}
			pkIdxInBat = int32(len(selectNode.ProjectList))
			selectNode.ProjectList = append(selectNode.ProjectList, key)
		}

		lockTarget := &plan.LockTarget{
			TableId:            idxTableDef.TblId,
			ObjRef:             idxObjRef,
			PrimaryColIdxInBat: constraintPos(tableDef, idxDef.Parts, &selectNode.ProjectList, pkIdxInBat),
			PrimaryColRelPos:   selectTag,
			PrimaryColTyp:      selectNode.ProjectList[int(pkIdxInBat)].Typ,
		}
		lockTargets = append(lockTargets, lockTarget)
	}
	if len(lockTargets) > 0 {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_LOCK_OP,
			Children:    []int32{lastNodeID},
			TableDef:    tableDef,
			BindingTags: []int32{builder.genNewBindTag()},
			LockTargets: lockTargets,
		}, bindCtx)
		if useTargetPk {
			if builder.preserveLockProjection == nil {
				builder.preserveLockProjection = make(map[int32]struct{})
			}
			builder.preserveLockProjection[lastNodeID] = struct{}{}
		}
		reCheckifNeedLockWholeTable(builder)
	}
	if useTargetPk {
		previousTag := selectTag
		lastNodeID, selectTag, selectNode = builder.appendODKUActions(bindCtx, lastNodeID, odkuActions)
		oldRowTag, oldRowOffset = selectTag, int32(len(odkuActions.SourceColumns))
		for _, fk := range actionFKs {
			replaceColRefTag(fk.Eligibility, previousTag, selectTag)
		}
		if hasSubqViewChecks {
			lastNodeID, err = appendSubqueryViewCheckOptionPlan(
				builder, bindCtx, tableDef, tableDef.OriginalName, lastNodeID, selectTag, colName2Idx, false,
			)
			if err != nil {
				return 0, err
			}
		}
		if actionFinalPos >= 0 {
			if len(actionFKs) > 0 {
				lastNodeID, err = builder.appendODKUActionFKChecks(bindCtx, tableDef, lastNodeID, selectTag, colName2Idx, actionFKs, actionFinalPos, selectNode.ProjectList)
				if err != nil {
					return 0, err
				}
			} else {
				lastNodeID = builder.appendNode(&plan.Node{
					NodeType: plan.Node_FILTER,
					Children: []int32{lastNodeID},
					FilterList: []*plan.Expr{{
						Typ:  plan.Type{Id: int32(types.T_bool)},
						Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: actionFinalPos}},
					}},
				}, bindCtx)
			}
		}
	}

	/*
		say, we have a table x with schema `(a int, b int, c int, d int, e int, primary key (a, b), key idxb (b), key idxc(c), unique key idxd (d))`
		and inserted rows are:
		1 2 3 4 5
		10 20 30 40 50
		100 200 300 400 500

		and then we execute the following statement:
		explain phyplan verbose insert into x values (10,20,300,400,500), (3,3,7,7,7),(4,4,8,8,8),(1,2,51,52,53) on duplicate key update c = values(c);

		after pk dedup update, the output of the dedup(update) join is like
		scanTag                      selectTag
		---------------------------|---------------------------------
		x.c, x.(a,b), x.__mo_rowid,  v.a, v.b, v.c, v.d, v.e, v.(a,b)

		3, (1,2), rid1,    1,  2,  51,  4,  5,  (1,2)
		10, (10,20), rid2, 10, 20, 300, 40, 50, (10,20)
		null, null, null,  3,  3,  7,   7,  7,  (3,3)
		null, null, null,  4,  4,  8,   8,  8,  (4,4)

		we want to check dedup and insert on column d, using (null, null, 7, 8), instead of (4, 40, 7, 8)

		so, before unique dedup, a new project node is added to include new projections for the index tables.
		for every unique index, we have two projections, for idxd(d), we have:
			- proj1 : __mo_index_pri_col -> x.__mo_rowid
			- proj2 : __mo_index_idx_col -> if(isnull(x.(a,b)), x.d, null)

		also, we want insert on idxb(b) using (null, null, 3, 4), instead of (2, 20, 3, 4)
			- actually, the insert value is (null, null, compose(3,(3,3)), compose(4,(4,4)))
			- this will be done in final project node
	*/

	// Create the IF expression: if scanTag pkPos column is null, use colSpecificExpr, otherwise null
	// where colSpecificExpr has input rows that are not overlap with the target table.
	createIfExpr := func(colSpecificExpr *plan.Expr) (*plan.Expr, error) {
		scanPkPos := tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName]
		scanPkColExpr := oldColumn(scanPkPos)

		isNullExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{scanPkColExpr})
		if err != nil {
			return nil, err
		}

		// Create NULL constant
		nullExpr := &plan.Expr{
			Typ: colSpecificExpr.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Isnull: true,
				},
			},
		}

		return BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{isNullExpr, colSpecificExpr, nullExpr})
	}

	appendedUniqueProjs := make(map[string]*plan.Expr, len(tableDef.Indexes)/2)

	// prepare base unique projections for unique indexes, even dedup is skipped for some cases, like load mode
	for i, idxDef := range tableDef.Indexes {
		if !idxDef.Unique || (skipUniqueIdx[i] && !idxNeedUpdate[i]) {
			continue
		}

		// prepare two projections for the unique index: `__mo_index_idx_col` and `__mo_index_pri_col`
		idxTableName := idxDef.IndexTableName
		idxPriColName := idxTableName + "." + catalog.IndexTablePrimaryColName
		idxIdxColName := idxTableName + "." + catalog.IndexTableIndexColName
		pkPos := colName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]

		// __mo_index_pri_col projection for primary key
		idxPrimaryColExpr := &plan.Expr{
			Typ: selectNode.ProjectList[pkPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectTag,
					ColPos: pkPos,
				},
			},
		}
		appendedUniqueProjs[idxPriColName] = idxPrimaryColExpr

		// __mo_index_idx_col projection for index columns
		argsLen := len(idxDef.Parts)
		var idxIndexColExpr *plan.Expr
		prefixLengths, err := indexPartTransforms(idxDef)
		if err != nil {
			return 0, err
		}
		if argsLen == 1 {
			idxIndexColExpr, err = builder.makeInsertIndexPartExpr(selectNode, selectTag, tableDef, colName2Idx, idxDef.Parts[0], prefixLengths)
			if err != nil {
				return 0, err
			}
		} else {
			args := make([]*plan.Expr, argsLen)
			for k := range argsLen {
				args[k], err = builder.makeInsertIndexPartExpr(selectNode, selectTag, tableDef, colName2Idx, idxDef.Parts[k], prefixLengths)
				if err != nil {
					return 0, err
				}
			}

			idxIndexColExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", args)
		}
		appendedUniqueProjs[idxIdxColName] = idxIndexColExpr
	}

	var ignoreKeys []*plan.Expr

	// ON DUPLICATE KEY UPDATE always resolves the original row image, even on
	// tables canSkipDedup would otherwise skip (e.g. the index
	// metadata table, a secondary-index-named real-PK table that index maintenance
	// upserts a version counter into). Plain index-maintenance inserts (onDupAction
	// != UPDATE) keep skipping dedup as before.
	if builder.canSkipDedup(tableDef) && onDupAction != plan.Node_UPDATE {
		// Physical-only writes still maintain index tables.
		for i, idxDef := range tableDef.Indexes {
			if skipUniqueIdx[i] {
				continue
			}

			idxObjRefs[i], idxTableDefs[i], err = builder.compCtx.ResolveIndexTableByRef(objRef, idxDef.IndexTableName, bindCtx.snapshot)
			if err != nil {
				return 0, err
			}
		}
	} else {

		var (
			option             *plan.AlterCopyOpt
			skipPkDedup        bool
			skipUniqueIdxDedup map[string]bool
		)

		if opt := executor.InternalInsertFromContext(builder.compCtx.GetContext()).DedupFor(tableDef.DbName, tableDef.Name); opt != nil {
			option = opt
			logutil.Info("internal insert dedup exec",
				zap.String("tableDef", tableDef.Name),
				zap.Any("option", option),
			)
			skipPkDedup = option.SkipPkDedup
			skipUniqueIdxDedup = option.SkipUniqueIdxDedup
		}

		checkPK := !useTargetPk && !skipPkDedup && !isFakePK
		var ordinal *plan.Expr
		if onDupAction == plan.Node_IGNORE && !earlyIgnoreSingleRow && (preIgnoreOrdinalPos >= 0 || !builder.odkuSourceAtMostOne(selectNode.NodeId)) {
			count := 0
			if checkPK {
				count++
			}
			for i, idx := range tableDef.Indexes {
				if idx.Unique && !skipUniqueIdx[i] && !skipUniqueIdxDedup[idx.IndexName] && (option == nil || !option.SkipIndexesCopy[idx.IndexName]) {
					count++
				}
			}
			if count > 1 || (count == 1 && preIgnoreOrdinalPos >= 0) {
				if preIgnoreOrdinalPos >= 0 {
					ordinal = GetColExpr(selectNode.ProjectList[preIgnoreOrdinalPos].Typ, selectTag, preIgnoreOrdinalPos)
				} else {
					lastNodeID, ordinal, err = builder.numberDMLRows(bindCtx, lastNodeID)
					if err != nil {
						return 0, err
					}
				}
			}
		}
		// A rejected row must not consume any other key. With multiple keys,
		// filter only stored conflicts here and admit whole rows after all probes.
		appendProbe := func(scan int32, cond, key *plan.Expr, name string, keyTypes []plan.Type, action plan.Node_OnDuplicateAction) {
			n := &plan.Node{NodeType: plan.Node_JOIN, OnList: []*plan.Expr{cond}}
			if ordinal != nil {
				n.JoinType = plan.Node_ANTI
				n.Children = []int32{lastNodeID, scan}
				n.IsRightJoin = true
				ignoreKeys = append(ignoreKeys, DeepCopyExpr(key))
			} else {
				n.Children = []int32{scan, lastNodeID}
				n.JoinType = plan.Node_DEDUP
				n.OnDuplicateAction = action
				n.DedupColName = name
				n.DedupColTypes = keyTypes
			}
			lastNodeID = builder.appendNode(n, bindCtx)
		}

		// Deduplicate against the real or resolved physical primary key.
		if checkPK {
			builder.addNameByColRef(scanTag, tableDef)

			scanNodeID := builder.appendNode(&plan.Node{
				NodeType:     plan.Node_TABLE_SCAN,
				TableDef:     tableDef,
				ObjRef:       objRef,
				BindingTags:  []int32{scanTag},
				ScanSnapshot: bindCtx.snapshot,
			}, bindCtx)

			dedupKeyNames := tableDef.Pkey.Names
			pkPos := tableDef.Name2ColIndex[pkName]
			pkTyp := tableDef.Cols[pkPos].Typ
			rightPkPos := colName2Idx[tableDef.Name+"."+pkName]
			leftPK := &plan.Expr{
				Typ:  pkTyp,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: pkPos}},
			}
			rightPK := &plan.Expr{
				Typ:  pkTyp,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: rightPkPos}},
			}
			leftPK, err = bindPrimaryKeyIdentityExpr(builder, constraintKey(tableDef, tableDef.Pkey.Names, leftPK), pkTyp)
			if err != nil {
				return 0, err
			}
			rightPK, err = bindPrimaryKeyIdentityExpr(builder, constraintKey(tableDef, tableDef.Pkey.Names, rightPK), pkTyp)
			if err != nil {
				return 0, err
			}
			joinCond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{leftPK, rightPK})
			if err != nil {
				return 0, err
			}

			var dedupColName string
			if len(dedupKeyNames) == 1 {
				dedupColName = dedupKeyNames[0]
			} else {
				dedupColName = "(" + strings.Join(dedupKeyNames, ",") + ")"
			}
			dedupColTypes := make([]plan.Type, len(dedupKeyNames))
			for j, part := range dedupKeyNames {
				dedupColTypes[j] = tableDef.Cols[tableDef.Name2ColIndex[part]].Typ
			}

			appendProbe(scanNodeID, joinCond, rightPK, dedupColName, dedupColTypes, onDupAction)
		}

		// dedup#2:handle unique key dedup
		for i, idxDef := range tableDef.Indexes {

			// step 0: skip if necessary
			// input column is null
			if skipUniqueIdx[i] && !idxNeedUpdate[i] {
				continue
			}

			// we will clone this index data to new index table, skip insert.
			if option != nil && option.SkipIndexesCopy[idxDef.IndexName] {
				continue
			}

			// for the following cases, prepare for inserting data into the index table
			idxObjRefs[i], idxTableDefs[i], err = builder.compCtx.ResolveIndexTableByRef(objRef, idxDef.IndexTableName, bindCtx.snapshot)
			if err != nil {
				return 0, err
			}

			if idxDef.Unique && skipUniqueIdx[i] && idxNeedUpdate[i] {
				keyPos, e := builder.indexTableColumnPosition(idxTableDefs[i], indexLookupColumnName(idxDef))
				if e != nil {
					return 0, e
				}
				keyName := idxDef.IndexTableName + "." + catalog.IndexTableIndexColName
				appendedUniqueProjs[keyName], e = bindIndexKeyStorageExpr(builder, appendedUniqueProjs[keyName], idxTableDefs[i].Cols[keyPos].Typ)
				if e != nil {
					return 0, e
				}
			}
			if !idxDef.Unique || skipUniqueIdx[i] {
				continue
			}

			// This optimization skips unnecessary unique index deduplication
			// during ALTER TABLE COPY operations, but only after index resolution completes
			// since the copy process depends on the finalized idxTableDefs list
			skipUniqueDedupByAlterCopy := skipUniqueIdxDedup != nil && skipUniqueIdxDedup[idxDef.IndexName]

			idxTableName := idxDef.IndexTableName
			idxPriColName := idxTableName + "." + catalog.IndexTablePrimaryColName
			idxIdxColName := idxTableName + "." + catalog.IndexTableIndexColName

			// Existing rows are excluded from the incoming-key dedup join. A
			// maintained index still writes its final key and base PK below.
			indexCheckExpr := appendedUniqueProjs[idxIdxColName]
			if !skipUniqueDedupByAlterCopy && onDupAction == plan.Node_UPDATE {
				indexCheckExpr, err = createIfExpr(indexCheckExpr)
				if err != nil {
					return 0, err
				}
				if !idxNeedUpdate[i] {
					idxPrimaryColExpr, e := createIfExpr(appendedUniqueProjs[idxPriColName])
					if e != nil {
						return 0, e
					}
					appendedUniqueProjs[idxPriColName] = idxPrimaryColExpr
					appendedUniqueProjs[idxIdxColName] = indexCheckExpr
				}
			}

			if skipUniqueDedupByAlterCopy {
				continue
			}
			if useTargetPk {
				// The action owner has already validated every constraint. Keep
				// the physical writer projection, including the existing-row mask.
				keyName := idxTableDefs[i].Name + "." + catalog.IndexTableIndexColName
				keyPos, e := builder.indexTableColumnPosition(idxTableDefs[i], indexLookupColumnName(idxDef))
				if e != nil {
					return 0, e
				}
				appendedUniqueProjs[keyName], err = bindIndexKeyStorageExpr(builder, appendedUniqueProjs[keyName], idxTableDefs[i].Cols[keyPos].Typ)
				if err != nil {
					return 0, err
				}
				continue
			}

			// step 2: append unique dedup join on the `__mo_index_idx_col` if expression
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

			keyName := idxTableDefs[i].Name + "." + catalog.IndexTableIndexColName
			keyExpr, bindErr := bindIndexKeyStorageExpr(builder, indexCheckExpr, pkTyp)
			if bindErr != nil {
				return 0, bindErr
			}
			if idxNeedUpdate[i] {
				appendedUniqueProjs[keyName], bindErr = bindIndexKeyStorageExpr(builder, appendedUniqueProjs[keyName], pkTyp)
				if bindErr != nil {
					return 0, bindErr
				}
			} else {
				appendedUniqueProjs[keyName] = keyExpr
			}
			rightExpr := DeepCopyExpr(keyExpr)

			leftExpr, bindErr = bindIndexKeyStorageExpr(builder, leftExpr, pkTyp)
			if bindErr != nil {
				return 0, bindErr
			}
			if len(idxDef.Parts) > 1 {
				leftExpr = constraintKey(tableDef, idxDef.Parts, leftExpr)
				rightExpr = constraintKey(tableDef, idxDef.Parts, rightExpr)
			}
			joinCond, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{leftExpr, rightExpr})
			if bindErr != nil {
				return 0, bindErr
			}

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

			idxOnDupAction := onDupAction
			if onDupAction == plan.Node_UPDATE {
				idxOnDupAction = plan.Node_FAIL
			}

			if ordinal != nil && len(idxDef.Parts) == 1 {
				rightExpr = constraintKey(tableDef, idxDef.Parts, rightExpr)
			}
			appendProbe(idxTableNodeID, joinCond, rightExpr, dedupColName, dedupColTypes, idxOnDupAction)
		}
		if ordinal != nil {
			lastNodeID = builder.restoreDMLOrder(bindCtx, lastNodeID, ordinal)
		}
	}

	var deferredKeep *plan.Expr
	if odkuActions != nil && odkuActions.PhysicalChangedColumn != 0 {
		deferredKeep = &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: selectTag, ColPos: int32(odkuActions.PhysicalChangedColumn - 1),
		}}}
	}

	newProjLen := len(selectNode.ProjectList) + len(appendedUniqueProjs)
	for _, idxDef := range tableDef.Indexes {
		if !idxDef.Unique {
			newProjLen++
		}
	}

	if onDupAction == plan.Node_UPDATE {
		newProjLen += 2
	}

	delColName2Idx := make(map[string][2]int32)

	// IGNORE must publish its post-dedup image even without regular indexes:
	// discarded primary/unique-key conflicts must never reach fulltext/IVF, and
	// ordered first-winner admission (ignoreKeys) requires projectInsertRows.
	if newProjLen > len(selectNode.ProjectList) || len(ignoreKeys) > 0 || onDupAction == plan.Node_IGNORE && len(irregularIndexes) > 0 {
		newProjList := make([]*plan.Expr, 0, newProjLen)
		finalProjTag := builder.genNewBindTag()
		pkPos := colName2Idx[tableDef.Name+"."+tableDef.Pkey.PkeyColName]

		// input batch columns
		for i, expr := range selectNode.ProjectList {
			newProjList = append(newProjList, &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectTag,
						ColPos: int32(i),
					},
				},
			})
		}

		// Deletions use the original physical identity, independently of the
		// final row image that is written back to the table.
		if onDupAction == plan.Node_UPDATE {
			delColName2Idx[tableDef.Name+"."+catalog.Row_ID] = [2]int32{finalProjTag, int32(len(newProjList))}
			rowIDIdx := tableDef.Name2ColIndex[catalog.Row_ID]
			newProjList = append(newProjList, oldColumn(rowIDIdx))
			oldPkPos := tableDef.Name2ColIndex[pkName]
			delColName2Idx[tableDef.Name+"."+pkName] = [2]int32{finalProjTag, int32(len(newProjList))}
			newProjList = append(newProjList, oldColumn(oldPkPos))
		}

		appendOldIndexKey := func(idxDef *plan.IndexDef, idxTableDef *plan.TableDef) error {
			if len(idxDef.Parts) == 0 {
				return moerr.NewInternalError(builder.GetContext(), "index has no key columns")
			}
			for _, part := range idxDef.Parts {
				name := catalog.ResolveAlias(part)
				pos, ok := tableDef.Name2ColIndex[name]
				if !ok || pos < 0 || int(pos) >= len(tableDef.Cols) {
					return moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", name)
				}
			}
			replacements := make(map[int32]*plan.Expr, len(tableDef.Cols))
			for i := range tableDef.Cols {
				replacements[int32(i)] = oldColumn(int32(i))
			}
			oldKey, err := builder.buildUpdateMutationIndexKey(tableDef, idxDef, oldRowTag, replacements)
			if err != nil {
				return err
			}
			lookupName := indexLookupColumnName(idxDef)
			if idxDef.Unique {
				pos, err := builder.indexTableColumnPosition(idxTableDef, lookupName)
				if err != nil {
					return err
				}
				oldKey, err = bindIndexKeyStorageExpr(builder, oldKey, idxTableDef.Cols[pos].Typ)
				if err != nil {
					return err
				}
			}
			delColName2Idx[idxDef.IndexTableName+"."+lookupName] = [2]int32{finalProjTag, int32(len(newProjList))}
			newProjList = append(newProjList, oldKey)
			return nil
		}

		// append projections for secondary index tables
		for i, idxDef := range tableDef.Indexes {
			if idxDef.Unique {
				if idxNeedUpdate[i] {
					if err := appendOldIndexKey(idxDef, idxTableDefs[i]); err != nil {
						return 0, err
					}
				}
				continue
			}

			// append projections for secondary index tables
			idxTableName := idxDef.IndexTableName

			serialIdxPkExpr := func(idxDef *plan.IndexDef, idxTableDef *plan.TableDef) (*plan.Expr, error) {
				prefixLengths, err := indexPartTransforms(idxDef)
				if err != nil {
					return nil, err
				}
				var keyExpr *plan.Expr
				if !indexTableStoresSerializedKey(idxDef) {
					keyExpr, err = builder.makeInsertIndexPartExpr(selectNode, selectTag, tableDef, colName2Idx, indexPrimaryPartName(idxDef), prefixLengths)
				} else {
					args := make([]*plan.Expr, len(idxDef.Parts))
					for k, part := range idxDef.Parts {
						args[k], err = builder.makeInsertIndexPartExpr(selectNode, selectTag, tableDef, colName2Idx, part, prefixLengths)
						if err != nil {
							return nil, err
						}
					}
					keyExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", args)
				}
				if err != nil {
					return nil, err
				}
				if idxTableDef != nil {
					keyPos, posErr := builder.indexTableColumnPosition(idxTableDef, catalog.IndexTableIndexColName)
					if posErr != nil {
						return nil, posErr
					}
					keyExpr, err = bindIndexKeyStorageExpr(builder, keyExpr, idxTableDef.Cols[keyPos].Typ)
					if err != nil {
						return nil, err
					}
				}
				return keyExpr, nil
			}

			projForAppendAllInputRows := func() error {
				// write all rows
				// append __mo_index_pri_col projection for primary key
				colName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = pkPos
				// append __mo_index_idx_col projection for index columns, normal serial_full expression
				idxExpr, err := serialIdxPkExpr(idxDef, idxTableDefs[i])
				if err != nil {
					return err
				}
				colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(newProjList))
				newProjList = append(newProjList, idxExpr)
				return nil
			}

			if idxNeedUpdate[i] {
				if err := projForAppendAllInputRows(); err != nil {
					return 0, err
				}

				if err := appendOldIndexKey(idxDef, idxTableDefs[i]); err != nil {
					return 0, err
				}

			} else if onDupAction != plan.Node_UPDATE {
				if err := projForAppendAllInputRows(); err != nil {
					return 0, err
				}
			} else {
				// the secondary index columns are not updated, so we need to append the brand new rows into the index table without deleting any rows.
				idxPrimaryColExpr := &plan.Expr{
					Typ: selectNode.ProjectList[pkPos].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectTag,
							ColPos: pkPos,
						},
					},
				}
				idxPrimaryColExpr, err = createIfExpr(idxPrimaryColExpr)
				if err != nil {
					return 0, err
				}
				colName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = int32(len(newProjList))
				newProjList = append(newProjList, idxPrimaryColExpr)

				idxExpr, err := serialIdxPkExpr(idxDef, idxTableDefs[i])
				if err != nil {
					return 0, err
				}
				idxExpr, err = createIfExpr(idxExpr)
				if err != nil {
					return 0, err
				}
				colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(newProjList))
				newProjList = append(newProjList, idxExpr)
			}
		}

		// append unique index projections
		for colName, expr := range appendedUniqueProjs {
			colName2Idx[colName] = int32(len(newProjList))
			newProjList = append(newProjList, expr)
		}

		keepPos := int32(-1)
		if deferredKeep != nil {
			keepPos = int32(len(newProjList))
			newProjList = append(newProjList, deferredKeep)
		}
		selectTag = finalProjTag
		lastNodeID = builder.projectInsertRows(bindCtx, lastNodeID, selectTag, newProjList, ignoreKeys, &plan.UpdateUniqueCtx{})

		// ON DUPLICATE KEY UPDATE: materialize the final merged image (this PROJECT)
		// so the main plan, the irregular-index maintenance, and the row-scoped
		// child→parent foreign-key check can all read it.
		//
		// The FK check runs over this final image (the statement's own rows), not a
		// whole-table DetectSql, so it never false-positives on unrelated orphan rows
		// (e.g. inserted earlier under FOREIGN_KEY_CHECKS=0) and its cost does not
		// scale with table size. It is deferred to finishIndexMaintenance
		// (post-createQuery) like the plain-INSERT FK check.
		odkuNeedFkCheck, err := builder.modernInsertFkCheckEnabled(tableDef)
		if err != nil {
			return 0, err
		}
		// ON DUPLICATE KEY UPDATE enforces child->parent FKs in the data flow with the
		// same per-FK MARK-join check as INSERT, over this final merged image. Each FK is
		// asserted independently (its parent exists OR one of that FK's own columns is
		// NULL), correct MATCH SIMPLE -- unlike the old appendForeignConstrantPlan, which
		// first applied one global isnotnull pre-filter across ALL FK columns and so
		// skipped every FK's validation as soon as ANY FK column on the row was NULL.
		// Unlike plain INSERT this does NOT re-project to a fresh tag: ODKU's downstream
		// MULTI_UPDATE reads both the merged image (finalProjTag) and the delete columns
		// (delColName2Idx) from this subtree, which a re-project would hide.
		if onDupAction == plan.Node_UPDATE && odkuNeedFkCheck {
			var oks []*plan.Expr
			if lastNodeID, oks, err = builder.appendModernChildFkMarkOks(bindCtx, tableDef, lastNodeID, finalProjTag,
				func(colName string) int32 { return colName2Idx[tableDef.Name+"."+colName] }); err != nil {
				return 0, err
			}
			if len(oks) > 0 {
				fkErrExpr := makePlan2StringConstExprWithType("Cannot add or update a child row: a foreign key constraint fails")
				assertConds := make([]*plan.Expr, len(oks))
				for i, ok := range oks {
					if len(actionFKs) > 0 {
						if i >= len(actionFKs) {
							return 0, moerr.NewInternalError(builder.GetContext(), "final FK eligibility layout mismatch")
						}
						eligibility := DeepCopyExpr(actionFKs[i].Eligibility)
						eligibility.GetCol().RelPos = finalProjTag
						skip, e := BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{eligibility})
						if e != nil {
							return 0, e
						}
						ok, e = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{skip, ok})
						if e != nil {
							return 0, e
						}
					}
					if assertConds[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*plan.Expr{ok, DeepCopyExpr(fkErrExpr), makePlan2StringConstExprWithType(foreignKeyNoReferencedRowAssert)}); err != nil {
						return 0, err
					}
				}
				lastNodeID = builder.appendRowBoundFilter(bindCtx, lastNodeID, assertConds, nil)
				selectNode = builder.qry.Nodes[lastNodeID]
			}
		}
		if keepPos >= 0 {
			lastNodeID = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{lastNodeID}, FilterList: []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: finalProjTag, ColPos: keepPos}}}}}, bindCtx)
		}

		if (onDupAction == plan.Node_UPDATE || onDupAction == plan.Node_IGNORE) && len(irregularIndexes) > 0 {
			// IGNORE shares only the surviving rows; UPDATE shares the merged
			// image and drops the matched row's original irregular-index entries.
			// The original PK is carried separately from the final image because a
			// generated key may differ after the action owner evaluates the row.
			deletePkPos := int32(-1)
			deletePkTyp := plan.Type{}
			if onDupAction == plan.Node_UPDATE {
				oldPk, ok := delColName2Idx[tableDef.Name+"."+pkName]
				if !ok || oldPk[1] < 0 || int(oldPk[1]) >= len(newProjList) {
					return 0, moerr.NewInternalError(builder.GetContext(), "missing ODKU original primary key projection")
				}
				deletePkPos = oldPk[1]
				deletePkTyp = newProjList[deletePkPos].Typ
			}
			lastNodeID, err = builder.appendResolvedIrregularMaintSource(
				bindCtx, lastNodeID, finalProjTag, deletePkPos, deletePkTyp,
				irregularIndexes, tableDef, dmlCtx.objRefs[0], onDupAction == plan.Node_UPDATE)
			if err != nil {
				return 0, err
			}
			selectNode = builder.qry.Nodes[lastNodeID]
		}
	}

	if onDupAction == plan.Node_UPDATE {
		for i, idxDef := range tableDef.Indexes {
			if !idxNeedUpdate[i] {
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

			lookupColName := indexLookupColumnName(idxDef)
			idxPkPos, err := builder.indexTableColumnPosition(idxTableDefs[i], lookupColName)
			if err != nil {
				return 0, err
			}
			pkTyp := idxTableDefs[i].Cols[idxPkPos].Typ
			idxTableName := idxDef.IndexTableName
			delColName2Idx[idxTableName+"."+catalog.Row_ID] = [2]int32{idxTag, idxTableDefs[i].Name2ColIndex[catalog.Row_ID]}
			delPkIdx := delColName2Idx[idxTableName+"."+lookupColName]
			indexKey := GetColExpr(pkTyp, idxTag, idxPkPos)
			oldKey := GetColExpr(pkTyp, delPkIdx[0], delPkIdx[1])
			keyCond, err := bindStoredKeyEquality(builder, indexKey, oldKey, pkTyp)
			if err != nil {
				return 0, err
			}
			onList := []*plan.Expr{keyCond}
			prefixLengths, err := indexPartTransforms(idxDef)
			if err != nil {
				return 0, err
			}
			if indexNeedsOwnerMatch(tableDef, idxDef, prefixLengths) {
				// The original primary key selects one entry when multiple rows share the old index key.
				oldPK, ok := delColName2Idx[tableDef.Name+"."+pkName]
				if !ok {
					return 0, moerr.NewInternalError(builder.GetContext(), "missing ODKU original primary key projection")
				}
				baseOwner := GetColExpr(tableDef.Cols[tableDef.Name2ColIndex[pkName]].Typ, oldPK[0], oldPK[1])
				ownerCond, err := builder.bindIndexOwnerProbe(baseOwner, idxScanNode, idxPkPos)
				if err != nil {
					return 0, err
				}
				onList = append(onList, ownerCond)
			}

			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{lastNodeID, idxTableNodeID},
				JoinType: plan.Node_LEFT,
				OnList:   onList,
			}, bindCtx)
		}
	}

	dmlNode := &plan.Node{
		NodeType:    plan.Node_MULTI_UPDATE,
		BindingTags: []int32{builder.genNewBindTag()},
	}

	insertCols := make([]plan.ColRef, len(tableDef.Cols)-1)
	updateCtx := &plan.UpdateCtx{
		ObjRef:     objRef,
		TableDef:   tableDef,
		InsertCols: insertCols,
	}

	for i, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}

		insertCols[i].RelPos = selectTag
		insertCols[i].ColPos = colName2Idx[tableDef.Name+"."+col.Name]
	}

	if onDupAction == plan.Node_UPDATE {
		updateCtx.CountDeleteAffectRows = true

		deleteCols := make([]plan.ColRef, 2)
		updateCtx.DeleteCols = deleteCols

		delRowIDIdx := delColName2Idx[tableDef.Name+"."+catalog.Row_ID]
		deleteCols[0].RelPos = delRowIDIdx[0]
		deleteCols[0].ColPos = delRowIDIdx[1]

		delPkIdx := delColName2Idx[tableDef.Name+"."+pkName]
		deleteCols[1].RelPos = delPkIdx[0]
		deleteCols[1].ColPos = delPkIdx[1]
	}

	dmlNode.UpdateCtxList = append(dmlNode.UpdateCtxList, updateCtx)

	for i, idxTableDef := range idxTableDefs {
		if idxTableDef == nil {
			continue
		}

		idxInsertCols := make([]plan.ColRef, len(idxTableDef.Cols)-1)
		updateCtx := &plan.UpdateCtx{
			ObjRef:     idxObjRefs[i],
			TableDef:   idxTableDef,
			InsertCols: idxInsertCols,
		}

		for j, col := range idxTableDef.Cols {
			if col.Name == catalog.Row_ID {
				continue
			}

			idxInsertCols[j].RelPos = selectTag
			idxInsertCols[j].ColPos = int32(colName2Idx[idxTableDef.Name+"."+col.Name])
		}

		if idxNeedUpdate[i] {
			deleteCols := make([]plan.ColRef, 2)
			updateCtx.DeleteCols = deleteCols

			delRowIDIdx := delColName2Idx[idxTableDef.Name+"."+catalog.Row_ID]
			deleteCols[0].RelPos = delRowIDIdx[0]
			deleteCols[0].ColPos = delRowIDIdx[1]

			delPkIdx := delColName2Idx[idxTableDef.Name+"."+indexLookupColumnName(tableDef.Indexes[i])]
			deleteCols[1].RelPos = delPkIdx[0]
			deleteCols[1].ColPos = delPkIdx[1]
		}

		dmlNode.UpdateCtxList = append(dmlNode.UpdateCtxList, updateCtx)
	}

	// Ordered replay validates each logical action before publication. A second
	// final-image CHECK would duplicate evaluation and can cross its row-image
	// projection during filter pushdown. Repartition copies already validated
	// row images, which may have been written in different session time zones.
	if onDupAction != plan.Node_IGNORE && !useTargetPk && !dmlCtx.repartitionUnchanged {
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
	}

	lastNodeID, err = appendAsyncDatalinkAdmission(builder, bindCtx, tableDef, dmlCtx.asyncDatalinkColumns[0], lastNodeID, selectTag, func(name string) (int32, bool) { pos, ok := colName2Idx[tableDef.Name+"."+name]; return pos, ok }, nil)
	if err != nil {
		return 0, err
	}

	dmlNode.Children = append(dmlNode.Children, lastNodeID)
	lastNodeID = builder.appendNode(dmlNode, bindCtx)

	return lastNodeID, nil
}

// appendInsertLockKeyProjection creates an executable row image for computed
// unique-index lock keys. The new PROJECT reads from the preceding PROJECT's
// binding tag, so lock-key expressions never self-reference their own output.
func (builder *QueryBuilder) appendInsertLockKeyProjection(
	bindCtx *BindContext,
	lastNodeID int32,
) (int32, int32, *plan.Node) {
	selectTag := builder.genNewBindTag()
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: getProjectionByLastNodeWithTag(builder, lastNodeID, selectTag),
		BindingTags: []int32{selectTag},
	}, bindCtx)
	return lastNodeID, selectTag, builder.qry.Nodes[lastNodeID]
}

// materializeInsertUniqueLockKeys appends the computed lock key for each
// composite or prefix unique index to the insert row image. It must run while
// selectNode is an executable PROJECT, because LockOp consumes the resulting
// physical vectors rather than expressions in a pass-through FILTER.
func (builder *QueryBuilder) materializeInsertUniqueLockKeys(
	tableDef *TableDef,
	skipUniqueIdx []bool,
	colName2Idx map[string]int32,
	selectNode *plan.Node,
) error {
	for i, idxDef := range tableDef.Indexes {
		prefixLengths, materialize, err := insertUniqueLockKeyPrefixLengths(idxDef, skipUniqueIdx[i])
		if err != nil {
			return err
		}
		if !materialize {
			continue
		}
		lockColName := idxDef.IndexTableName + "." + catalog.IndexTableIndexColName
		if _, ok := colName2Idx[lockColName]; ok {
			continue
		}

		var lockExpr *plan.Expr
		if len(idxDef.Parts) == 1 {
			partName := catalog.ResolveAlias(idxDef.Parts[0])
			partPos, ok := colName2Idx[tableDef.Name+"."+partName]
			if !ok {
				return moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", partName)
			}
			lockExpr, err = builder.makeIndexPartExprFromInputExpr(selectNode.ProjectList[partPos], partName, prefixLengths)
			if err != nil {
				return err
			}
		} else {
			args := make([]*plan.Expr, len(idxDef.Parts))
			for k := range idxDef.Parts {
				partName := catalog.ResolveAlias(idxDef.Parts[k])
				partPos, ok := colName2Idx[tableDef.Name+"."+partName]
				if !ok {
					return moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", partName)
				}
				args[k], err = builder.makeIndexPartExprFromInputExpr(selectNode.ProjectList[partPos], partName, prefixLengths)
				if err != nil {
					return err
				}
			}
			lockExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", args)
		}

		colName2Idx[lockColName] = int32(len(selectNode.ProjectList))
		selectNode.ProjectList = append(selectNode.ProjectList, lockExpr)
	}
	return nil
}

func hasMaterializedInsertUniqueLockKey(tableDef *TableDef, skipUniqueIdx []bool) (bool, error) {
	for i, idxDef := range tableDef.Indexes {
		_, materialize, err := insertUniqueLockKeyPrefixLengths(idxDef, skipUniqueIdx[i])
		if err != nil {
			return false, err
		}
		if materialize {
			return true, nil
		}
	}
	return false, nil
}

func insertUniqueLockKeyPrefixLengths(idxDef *IndexDef, skip bool) (map[string]int, bool, error) {
	prefixLengths, err := indexPartTransforms(idxDef)
	if err != nil {
		return nil, false, err
	}
	return prefixLengths, idxDef.Unique && !skip &&
		(len(idxDef.Parts) > 1 || len(prefixLengths) > 0), nil
}

// A repartition copy can reuse CHECK admission only for a direct, complete
// projection of the original row into the replacement's identical layout.
func (builder *QueryBuilder) isUnchangedRepartitionInsert(stmt *tree.Insert, target *TableDef) bool {
	if len(target.Checks) == 0 {
		return false
	}
	opts := executor.InternalInsertFromContext(builder.compCtx.GetContext())
	if !opts.IsRepartitionTarget(target.DbName, target.Name) ||
		len(stmt.OnDuplicateUpdate) != 0 || stmt.Overwrite || stmt.IsRestore || stmt.HasReturning() ||
		stmt.With != nil || stmt.Rows == nil || stmt.Rows.With != nil ||
		stmt.Rows.RewriteOption != nil || stmt.Rows.TimeWindow != nil {
		return false
	}
	query, ok := stmt.Rows.Select.(*tree.SelectClause)
	if !ok || query.GroupBy != nil || query.From == nil || len(query.From.Tables) != 1 {
		return false
	}
	// The parser wraps a single explicit FROM in a CROSS node without a
	// right-hand input. A real join cannot prove a direct source projection.
	join, ok := query.From.Tables[0].(*tree.JoinTableExpr)
	if !ok || join.JoinType != tree.JOIN_TYPE_CROSS || join.Right != nil || join.Cond != nil {
		return false
	}
	from, ok := join.Left.(*tree.AliasedTableExpr)
	if !ok || len(from.As.Cols) != 0 {
		return false
	}
	sourceName, ok := from.Expr.(*tree.TableName)
	if !ok || sourceName.ExplicitSchema || sourceName.ExplicitCatalog ||
		sourceName.AtTsExpr != nil || sourceName.IcebergRef != nil ||
		string(sourceName.Name()) != opts.RepartitionSource {
		return false
	}
	_, source, err := builder.compCtx.Resolve(target.DbName, opts.RepartitionSource, nil)
	if err != nil || source == nil || len(query.Exprs) != len(stmt.Columns) {
		return false
	}
	i := 0
	for _, col := range target.Cols {
		if col.Hidden || col.Name == catalog.Row_ID {
			continue
		}
		if i == len(stmt.Columns) || !SameColumnName(string(stmt.Columns[i]), col.Name) {
			return false
		}
		ref, ok := query.Exprs[i].Expr.(*tree.UnresolvedName)
		src := FindColumn(source.Cols, col.Name)
		if !ok || ref.NumParts != 1 || ref.Star || ref.ColName() != col.Name ||
			src == nil || src.Hidden || !alterCopyTypeValueUnchanged(src, col, true) {
			return false
		}
		i++
	}
	return i == len(stmt.Columns)
}

func (builder *QueryBuilder) isRowCopyTarget(tableDef *TableDef) bool {
	opts := executor.InternalInsertFromContext(builder.compCtx.GetContext())
	return opts.IsCopyTarget(tableDef.DbName, tableDef.Name) || opts.IsRepartitionTarget(tableDef.DbName, tableDef.Name)
}

func (builder *QueryBuilder) canCopyGeneratedColumn(tableDef *TableDef, col *ColDef) bool {
	return col.GeneratedCol != nil && builder.isRowCopyTarget(tableDef)
}

// If the INSERT statement specifies the columns, it validates the column names against the table definition
// and returns an error if any of the column names are invalid.
// The function returns the list of insert columns and an error, if any.
func (builder *QueryBuilder) getInsertColsFromStmt(astCols tree.IdentifierList, tableDef *TableDef) ([]string, error) {
	var insertColNames []string
	colToIdx := make(map[string]int)
	for i, col := range tableDef.Cols {
		colToIdx[sqlcompat.ToLower(col.Name)] = i
	}
	if astCols == nil {
		for _, col := range tableDef.Cols {
			if !col.Hidden && col.GeneratedCol == nil {
				insertColNames = append(insertColNames, col.Name)
			}
		}
	} else {
		for _, column := range astCols {
			colName := sqlcompat.ToLower(string(column))
			idx, ok := colToIdx[colName]
			if !ok {
				return nil, moerr.NewBadFieldError(builder.GetContext(), colName, tableDef.Name)
			}
			if tableDef.Cols[idx].GeneratedCol != nil && !builder.canCopyGeneratedColumn(tableDef, tableDef.Cols[idx]) {
				return nil, moerr.NewGeneratedColumnValue(builder.GetContext(), colName, tableDef.Name)
			}
			insertColNames = append(insertColNames, tableDef.Cols[idx].Name)
		}
	}
	return insertColNames, nil
}

// stripGeneratedDefaultCols removes generated columns from the INSERT column list
// when their corresponding VALUES are all DEFAULT. This supports MySQL-compatible
// syntax: INSERT INTO t(gen_col) VALUES(DEFAULT).
// Non-DEFAULT values for generated columns still produce an error.
func (builder *QueryBuilder) stripGeneratedDefaultCols(astCols tree.IdentifierList, astRows *tree.Select, tableDef *plan.TableDef) (tree.IdentifierList, error) {
	// Find positions of generated columns in the explicit column list
	genPositions := make(map[int]bool)
	for i, col := range astCols {
		colName := sqlcompat.ToLower(string(col))
		if idx, ok := tableDef.Name2ColIndex[colName]; ok {
			if tableDef.Cols[idx].GeneratedCol != nil && !builder.canCopyGeneratedColumn(tableDef, tableDef.Cols[idx]) {
				genPositions[i] = true
			}
		}
	}

	if len(genPositions) == 0 {
		return astCols, nil
	}

	// For ValuesClause, validate that all values at generated column positions are DEFAULT
	vc, isValues := astRows.Select.(*tree.ValuesClause)
	if !isValues {
		// For INSERT...SELECT with generated columns in column list, block it
		for pos := range genPositions {
			colName := string(astCols[pos])
			return nil, moerr.NewGeneratedColumnValue(builder.GetContext(), colName, tableDef.Name)
		}
	}

	for rowIdx, row := range vc.Rows {
		if row == nil {
			continue // all-defaults row
		}
		for pos := range genPositions {
			if pos >= len(row) {
				return nil, moerr.NewWrongValueCountOnRow(builder.GetContext(), rowIdx+1)
			}
			if _, ok := row[pos].(*tree.DefaultVal); !ok {
				colName := string(astCols[pos])
				return nil, moerr.NewGeneratedColumnValue(builder.GetContext(), colName, tableDef.Name)
			}
		}
	}

	// Strip generated columns from column list and values.
	// Build a new ValuesClause to avoid mutating the original AST
	// (important for PREPARE + multiple EXECUTE).
	newCols := make(tree.IdentifierList, 0, len(astCols)-len(genPositions))
	for i, col := range astCols {
		if !genPositions[i] {
			newCols = append(newCols, col)
		}
	}
	newRows := make([]tree.Exprs, len(vc.Rows))
	for j, row := range vc.Rows {
		if row == nil {
			continue
		}
		newRow := make(tree.Exprs, 0, len(row)-len(genPositions))
		for i, val := range row {
			if !genPositions[i] {
				newRow = append(newRow, val)
			}
		}
		newRows[j] = newRow
	}
	newVC := *vc
	newVC.Rows = newRows
	astRows.Select = &newVC

	return newCols, nil
}

func (builder *QueryBuilder) initInsertReplaceStmt(bindCtx *BindContext, astRows *tree.Select, astCols tree.IdentifierList, objRef *plan.ObjectRef, tableDef *plan.TableDef, isReplace bool, colRefAsDefault bool) (int32, map[string]int32, []bool, error) {
	return builder.initInsertReplaceStmtWithCTEReuse(bindCtx, astRows, astCols, objRef, tableDef, isReplace, colRefAsDefault, false)
}

func (builder *QueryBuilder) initInsertReplaceStmtWithCTEReuse(bindCtx *BindContext, astRows *tree.Select, astCols tree.IdentifierList, objRef *plan.ObjectRef, tableDef *plan.TableDef, isReplace bool, colRefAsDefault bool, shareScalarSource bool) (int32, map[string]int32, []bool, error) {
	var (
		lastNodeID int32
		err        error
	)

	// var uniqueCheckOnAutoIncr string
	var insertColumns []string

	// Strip generated columns with DEFAULT values from INSERT column list.
	// MySQL allows INSERT INTO t(gen_col) VALUES(DEFAULT) — silently ignore those columns.
	cleanedCols := astCols
	if astCols != nil {
		cleanedCols, err = builder.stripGeneratedDefaultCols(astCols, astRows, tableDef)
		if err != nil {
			return 0, nil, nil, err
		}
	}

	//var ifInsertFromUniqueColMap map[string]bool
	if insertColumns, err = builder.getInsertColsFromStmt(cleanedCols, tableDef); err != nil {
		return 0, nil, nil, err
	}

	var astSelect *tree.Select
	var selectBindCtx *BindContext
	switch selectImpl := astRows.Select.(type) {
	// rewrite 'insert into tbl values (1,1)' to 'insert into tbl select * from (values row(1,1))'
	case *tree.ValuesClause:
		isAllDefault := false
		if selectImpl.Rows[0] == nil {
			isAllDefault = true
		}
		if isAllDefault {
			for j, row := range selectImpl.Rows {
				if row != nil {
					return 0, nil, nil, moerr.NewWrongValueCountOnRow(builder.GetContext(), j+1)
				}
			}
		} else {
			colCount := len(insertColumns)
			for j, row := range selectImpl.Rows {
				if len(row) != colCount {
					return 0, nil, nil, moerr.NewWrongValueCountOnRow(builder.GetContext(), j+1)
				}
			}
		}

		// example1:insert into a values ();
		// but it does not work at the case:
		// insert into a(a) values (); insert into a values (0),();
		if isAllDefault && astCols != nil {
			return 0, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert values does not match the number of columns")
		}
		lastNodeID, err = builder.buildValueScan(isAllDefault, colRefAsDefault, bindCtx, tableDef, selectImpl, insertColumns)
		if err != nil {
			return 0, nil, nil, err
		}

	case *tree.SelectClause, *tree.UnionClause:
		astSelect = astRows

		subCtx := NewBindContext(builder, bindCtx)
		selectBindCtx = subCtx
		subCtx.division.working = true
		subCtx.numericProjectionTypes = insertProjectionTypes(insertColumns, tableDef)
		lastNodeID, err = builder.bindSelect(astSelect, subCtx, false)
		if err != nil {
			return 0, nil, nil, err
		}
		//ifInsertFromUniqueColMap = make(map[string]bool)

	case *tree.ParenSelect:
		astSelect = selectImpl.Select

		subCtx := NewBindContext(builder, bindCtx)
		selectBindCtx = subCtx
		subCtx.division.working = true
		subCtx.numericProjectionTypes = insertProjectionTypes(insertColumns, tableDef)
		lastNodeID, err = builder.bindSelect(astSelect, subCtx, false)
		if err != nil {
			return 0, nil, nil, err
		}
		// ifInsertFromUniqueColMap = make(map[string]bool)

	default:
		return 0, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert has unknown select statement")
	}

	// CTAS executes an ordinary INSERT SELECT, not the top-level SELECT
	// optimizer. Share only the proven scalar source before adding target
	// conversions, defaults, deduplication or write nodes.
	if astSelect != nil && shareScalarSource {
		lastNodeID = builder.reuseCTEs(lastNodeID, true)
	}
	if builder.viewDMLCtx != nil {
		builder.viewDMLCtx.sourceEndNodeID = int32(len(builder.qry.Nodes))
	}

	lastNode := builder.qry.Nodes[lastNodeID]
	if len(insertColumns) != len(lastNode.ProjectList) {
		return 0, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert values does not match the number of columns")
	}
	if builder.isRowCopyTarget(tableDef) {
		for i, column := range insertColumns {
			target := tableDef.Cols[tableDef.Name2ColIndex[column]].Typ
			if !isEnumOrSetPlanType(&target) {
				continue
			}
			project := lastNode.ProjectList[i]
			raw, ok := storedMySQLSpecialTypeExpr(project)
			if !ok || raw.GetCol() == nil {
				continue
			}
			sourceType := project.GetF().Args[1].Typ
			if sourceType.Id == target.Id && sourceType.Enumvalues == target.Enumvalues {
				// Preserve the typed ENUM ordinal or SET bitmap; converting through
				// its display string is not reversible for every stored value.
				raw.Typ = sourceType
				lastNode.ProjectList[i] = raw
			}
		}
	}
	if err = builder.addBinding(lastNodeID, tree.AliasClause{Alias: derivedTableName}, bindCtx); err != nil {
		return 0, nil, nil, err
	}

	selectTag := lastNode.BindingTags[0]

	insertColToExpr := make(map[string]*plan.Expr)
	var distinctInputs map[int32]struct{}
	for i, column := range insertColumns {
		colIdx := tableDef.Name2ColIndex[column]
		target := tableDef.Cols[colIdx].Typ
		projExpr := &plan.Expr{
			Typ: lastNode.ProjectList[i].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectTag,
					ColPos: int32(i),
				},
			},
		}
		projExpr, err = builder.projectedEnumForAssignment(projExpr, target, selectBindCtx, int32(i), lastNodeID, &distinctInputs)
		if err != nil {
			return 0, nil, nil, err
		}
		projExpr, err = builder.forceProjectedAssignmentCastExpr(
			projExpr, lastNode.ProjectList[i], target, builder.isInsertIgnore)
		if err != nil {
			return 0, nil, nil, err
		}
		insertColToExpr[column] = projExpr
	}

	if isReplace {
		return builder.appendNodesForReplaceStmt(bindCtx, lastNodeID, tableDef, objRef, insertColToExpr)
	} else {
		return builder.appendNodesForInsertStmt(bindCtx, lastNodeID, tableDef, objRef, insertColToExpr)
	}
}

// isNumericAssignmentTarget reports whether a DML target column type may seed the
// numeric assignment context. SET accepts both labels and numeric bitmaps, so
// its physical uint64 representation must not impose a numeric context.
func isNumericAssignmentTarget(typ Type) bool {
	return !isSetPlanType(&typ) && makeTypeByPlan2Type(typ).IsNumeric()
}

// YEAR consumes a direct ENUM ordinal or SET bitmap, but is not itself a
// numeric inference target for prepared expressions.
func usesMySQLSpecialStorageOnAssignment(typ Type) bool {
	return typ.Id == int32(types.T_year) || isNumericAssignmentTarget(typ)
}

func insertProjectionTypes(insertColumns []string, tableDef *plan.TableDef) []Type {
	// Seed only assignment domains needing special source binding; a zero
	// Type keeps the projection binder on the default binding path.
	targets := make([]Type, len(insertColumns))
	for i, column := range insertColumns {
		typ := tableDef.Cols[tableDef.Name2ColIndex[column]].Typ
		if usesMySQLSpecialStorageOnAssignment(typ) {
			targets[i] = typ
		}
	}
	return targets
}

func (builder *QueryBuilder) appendNodesForInsertStmt(
	bindCtx *BindContext,
	lastNodeID int32,
	tableDef *TableDef,
	objRef *ObjectRef,
	insertColToExpr map[string]*Expr,
) (int32, map[string]int32, []bool, error) {
	colName2Idx := make(map[string]int32)
	hasAutoCol := false
	for _, col := range tableDef.Cols {
		if col.Typ.AutoIncr {
			hasAutoCol = true
			break
		}
	}

	projList1 := make([]*plan.Expr, 0, len(tableDef.Cols)-1)
	projList2 := make([]*plan.Expr, 0, len(tableDef.Cols)-1)
	projTag1 := builder.genNewBindTag()
	preInsertTag := builder.genNewBindTag()

	var (
		compPkeyExpr  *plan.Expr
		clusterByExpr *plan.Expr
	)

	columnIsNull := make(map[string]bool)
	hasCompClusterBy := tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name)
	colIdxToProjPos := make(map[int32]int32)
	genColIdxToProj1Pos := make(map[int]int)
	genColIdxToProj2Pos := make(map[int]int)
	generatedColIdxs := make([]int, 0)
	tmpCtx := NewBindContext(builder, bindCtx)

	for i, col := range tableDef.Cols {
		if oldExpr, exists := insertColToExpr[col.Name]; exists {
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
			colName2Idx[tableDef.Name+"."+col.Name] = int32(len(projList2) - 1)
		} else if col.Name == catalog.Row_ID {
			continue
		} else if col.Name == catalog.CPrimaryKeyColName {
			//args := make([]*plan.Expr, len(tableDef.Pkey.Names))
			//
			//for k, part := range tableDef.Pkey.Names {
			//	args[k] = DeepCopyExpr(insertColToExpr[part])
			//}
			//
			//compPkeyExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", args)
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
			colName2Idx[tableDef.Name+"."+col.Name] = int32(len(projList2) - 1)
		} else if hasCompClusterBy && col.Name == tableDef.ClusterBy.Name {
			//names := util.SplitCompositeClusterByColumnName(tableDef.ClusterBy.Name)
			//args := make([]*plan.Expr, len(names))
			//
			//for k, part := range names {
			//	args[k] = DeepCopyExpr(insertColToExpr[part])
			//}
			//
			//clusterByExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", args)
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
			colName2Idx[tableDef.Name+"."+col.Name] = int32(len(projList2) - 1)
		} else if col.GeneratedCol != nil {
			// MatrixOne currently materializes both STORED and VIRTUAL generated columns on write.
			// Defer them until base/default columns are in projList1 so forward references resolve.
			genColIdxToProj1Pos[i] = len(projList1)
			genColIdxToProj2Pos[i] = len(projList2)
			generatedColIdxs = append(generatedColIdxs, i)
			projList1 = append(projList1, nil)
			projList2 = append(projList2, nil)
			colName2Idx[tableDef.Name+"."+col.Name] = int32(len(projList2) - 1)
		} else {
			defExpr, err := assignmentDefault(builder.GetContext(), col, builder.isInsertIgnore)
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
			colName2Idx[tableDef.Name+"."+col.Name] = int32(len(projList2) - 1)
		}
	}

	// Generated expressions share the materialized base/default values. A
	// copied volatile default must not be evaluated independently for each
	// generated column and for the stored base column.
	materialize := false
	if len(generatedColIdxs) > 0 {
		for _, expr := range projList1 {
			if expr != nil && expr.GetCol() == nil && expr.GetLit() == nil {
				materialize = true
				break
			}
		}
	}
	if materialize {
		childTag := builder.genNewBindTag()
		childExprs := make([]*plan.Expr, 0, len(projList1)-len(generatedColIdxs))
		for pos, expr := range projList1 {
			if expr == nil {
				continue
			}
			childPos := int32(len(childExprs))
			childExprs = append(childExprs, expr)
			projList1[pos] = &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: childTag,
					ColPos: childPos,
				}},
			}
		}
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: childExprs,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{childTag},
		}, tmpCtx)
	}

	for _, i := range generatedColIdxs {
		col := tableDef.Cols[i]
		genExpr := builder.applyGeneratedColumnAssignmentCast(
			DeepCopyExpr(col.GeneratedCol.Expr),
			builder.isInsertIgnore,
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

	// Skip irregular (vector / fulltext) indexes here; they are maintained
	// asynchronously by cron, the same way REPLACE handles them. This lets
	// tables carrying such indexes use the modern insert path instead of
	// falling back to the legacy one.
	validIndexes, _ := getValidIndexes(tableDef)
	tableDef.Indexes = validIndexes

	skipUniqueIdx := make([]bool, len(tableDef.Indexes))
	for i, idxDef := range tableDef.Indexes {
		if !idxDef.Unique {
			continue
		}

		skipUniqueIdx[i] = true
		for _, part := range idxDef.Parts {
			if !columnIsNull[catalog.ResolveAlias(part)] {
				skipUniqueIdx[i] = false
				break
			}
		}
	}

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

// valuesExprIsFuncCall reports whether a VALUES item is, or transparently wraps
// (through parentheses or a cast), a function call. For non-numeric destinations
// such expressions bind without the destination type so arguments keep their
// own domains — e.g. st_point(116.3975, 39.9087), (st_point(...)) or a cast of
// st_point into a geometry column. Numeric destinations instead use assignment-
// aware overload resolution. A bare literal (or a literal wrapped in a unary
// minus / cast) is not a function call.
func valuesExprIsFuncCall(e tree.Expr) bool {
	for {
		switch v := e.(type) {
		case *tree.ParenExpr:
			e = v.Expr
		case *tree.CastExpr:
			e = v.Expr
		case *tree.SerialExtractExpr:
			return true
		case *tree.FuncExpr:
			// mod() is arithmetic and shares the numeric-context binder with the
			// binary operators (see numericAstFunctionName); every other function
			// binds its arguments by their own types.
			return numericAstFunctionName(v) != "mod"
		default:
			return false
		}
	}
}

func (builder *QueryBuilder) buildValueScan(
	isAllDefault bool,
	colRefAsDefault bool,
	bindCtx *BindContext,
	tableDef *TableDef,
	stmt *tree.ValuesClause,
	colNames []string,
) (int32, error) {
	var err error

	proc := builder.compCtx.GetProcess()
	lastTag := builder.genNewBindTag()
	colCount := len(colNames)
	rowsetData := &plan.RowsetData{
		Cols: make([]*plan.ColData, colCount),
	}
	for i := 0; i < colCount; i++ {
		rowsetData.Cols[i] = new(plan.ColData)
	}
	valueScanTableDef := &plan.TableDef{
		TblId: 0,
		Name:  "",
		Cols:  make([]*plan.ColDef, colCount),
	}
	projectList := make([]*plan.Expr, colCount)

	for i, colName := range colNames {
		col := tableDef.Cols[tableDef.Name2ColIndex[colName]]
		colTyp := makeTypeByPlan2Type(col.Typ)
		var defExpr *plan.Expr
		if isAllDefault {
			defExpr, err := assignmentDefault(builder.GetContext(), col, builder.isInsertIgnore)
			if err != nil {
				return 0, err
			}
			defExpr, err = builder.forceAssignmentCastExpr(defExpr, col.Typ, builder.isInsertIgnore)
			if err != nil {
				return 0, err
			}
			rowsetData.Cols[i].Data = make([]*plan.RowsetExpr, len(stmt.Rows))
			for j := range stmt.Rows {
				rowsetData.Cols[i].Data[j] = &plan.RowsetExpr{
					Expr: defExpr,
				}
			}
		} else {
			// The target-free binder lets a function choose its own input
			// types. Both variants retain their concrete BindExpr via impl.
			newBinder := func(typ Type) *baseBinder {
				if colRefAsDefault {
					return &NewReplaceValueBinder(builder.GetContext(), builder, nil, typ, tableDef).baseBinder
				}
				values := NewDefaultBinder(builder.GetContext(), builder, nil, typ, nil)
				values.defaultTable = tableDef
				return &values.baseBinder
			}
			binder, funcBinder := newBinder(col.Typ), newBinder(Type{})
			numeric := isNumericAssignmentTarget(col.Typ)
			for _, r := range stmt.Rows {
				if nv, ok := r[i].(*tree.NumVal); ok && builder.isInsertIgnore {
					expr, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(nv, col.Typ)
					if err != nil {
						return 0, err
					}
					if handled {
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{Expr: expr})
						continue
					}
				}
				if nv, ok := r[i].(*tree.NumVal); ok && !isEnumOrSetPlanType(&col.Typ) && !isTypedArrayPlanType(&col.Typ) {
					expr, err := MakeInsertValueConstExpr(proc, nv, &colTyp, builder.isInsertIgnore)
					if err != nil {
						if !builder.isInsertIgnore {
							switch {
							case colTyp.Oid.IsInteger() && moerr.IsMoErrCode(err, moerr.ErrOutOfRange):
								return 0, moerr.WithMySQLDiagnostic(err, moerr.ER_WARN_DATA_OUT_OF_RANGE, "22003")
							case colTyp.Oid == types.T_json && moerr.IsMoErrCode(err, moerr.ErrInvalidInput):
								return 0, moerr.WithMySQLDiagnostic(err, moerr.ER_INVALID_JSON_TEXT, "22032")
							case colTyp.Oid == types.T_datetime && moerr.IsMoErrCode(err, moerr.ErrInvalidInput):
								return 0, moerr.WithMySQLDiagnostic(err, moerr.ER_TRUNCATED_WRONG_VALUE, "22007")
							}
						}
						return 0, err
					}
					if expr != nil {
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{
							Expr: expr,
						})
						continue
					}
				}

				if _, ok := r[i].(*tree.DefaultVal); ok {
					defExpr, err = assignmentDefault(builder.GetContext(), col, builder.isInsertIgnore)
					if err != nil {
						return 0, err
					}
				} else {
					valueBinder := binder
					specialParam := builder.isPreparedSpecialAssignmentParam(col.Typ, r[i])
					if specialParam || isSetPlanType(&col.Typ) || valuesExprIsFuncCall(r[i]) {
						valueBinder = funcBinder
					}
					// Only dynamic parameters need the target column for inference.
					// Keep ordinary function arguments independent of the destination.
					var hasParam bool
					if numeric && builder.isPrepareStatement {
						scan, scanErr := funcBinder.numericAstTypesInternal(r[i], 0, funcBinder.numericAstColumnResolver())
						if scanErr != nil {
							return 0, scanErr
						}
						hasParam = scan.hasParam
					}
					if hasParam {
						defExpr, err = funcBinder.bindNumericExprWithContext(r[i], 0, &col.Typ)
					} else {
						defExpr, err = valueBinder.bindWorkingExpr(r[i], 0, true)
					}
					if err != nil {
						return 0, err
					}
					if isGeometryPlanType(&col.Typ) {
						defExpr, err = funcCastForGeometryType(builder.GetContext(), defExpr, col.Typ)
						if err != nil {
							return 0, err
						}
					}
				}
				defExpr, err = builder.forceAssignmentCastExpr(defExpr, col.Typ, builder.isInsertIgnore)
				if err != nil {
					return 0, err
				}
				rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{
					Expr: defExpr,
				})
			}
		}
		colName := fmt.Sprintf("column_%d", i) // like MySQL
		valueScanTableDef.Cols[i] = &plan.ColDef{
			ColId: 0,
			Name:  colName,
			Typ:   col.Typ,
		}
		expr := &plan.Expr{
			Typ: col.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: lastTag,
					ColPos: int32(i),
				},
			},
		}
		projectList[i] = expr
	}

	rowsetData.RowCount = int32(len(stmt.Rows))
	nodeId, _ := uuid.NewV7()
	scanNode := &plan.Node{
		NodeType:    plan.Node_VALUE_SCAN,
		RowsetData:  rowsetData,
		TableDef:    valueScanTableDef,
		BindingTags: []int32{lastTag},
		Uuid:        nodeId[:],
	}
	nodeID := builder.appendNode(scanNode, bindCtx)
	if err = builder.addBinding(nodeID, tree.AliasClause{Alias: "_valuescan"}, bindCtx); err != nil {
		return 0, err
	}

	lastTag = builder.genNewBindTag()
	nodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projectList,
		Children:    []int32{nodeID},
		BindingTags: []int32{lastTag},
	}, bindCtx)

	return nodeID, nil
}

// Number incoming rows before snapshot probes, which can reorder the source.
// Conflict decisions must follow input order, independent of join order.
func (builder *QueryBuilder) numberDMLRows(bindCtx *BindContext, id int32) (int32, *plan.Expr, error) {
	fn, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, nil, err
	}
	tag := builder.genNewBindTag()
	window := &plan.WindowSpec{Name: "row_number", WindowFunc: fn, Frame: &plan.FrameClause{
		Type: plan.FrameClause_ROWS, Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
		End: &plan.FrameBound{Type: plan.FrameBound_FOLLOWING, UnBounded: true},
	}}
	id = builder.appendNode(&plan.Node{NodeType: plan.Node_WINDOW, Children: []int32{id}, BindingTags: []int32{tag},
		WinSpecList: []*plan.Expr{{Typ: fn.Typ, Expr: &plan.Expr_W{W: window}}}}, bindCtx)
	return id, GetColExpr(fn.Typ, tag, 0), nil
}

func (builder *QueryBuilder) restoreDMLOrder(bindCtx *BindContext, lastNodeID int32, ordinalExpr *plan.Expr) int32 {
	return builder.appendNode(&plan.Node{NodeType: plan.Node_SORT, Children: []int32{lastNodeID}, OrderBy: []*plan.OrderBySpec{{Expr: DeepCopyExpr(ordinalExpr), Flag: plan.OrderBySpec_ASC | plan.OrderBySpec_INTERNAL}}, SpillMem: builder.sortSpillMem}, bindCtx)
}

// projectInsertRows keeps writer slots stable. Reuse projected columns for
// plain keys and add private input slots only for computed comparison keys.
func (builder *QueryBuilder) projectInsertRows(ctx *BindContext, id, tag int32, cols, keys []*plan.Expr, admission *plan.UpdateUniqueCtx) int32 {
	project := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{id},
		BindingTags: []int32{tag}, ProjectList: cols}
	if len(keys) == 0 {
		return builder.appendNode(project, ctx)
	}
	inputTag := builder.genNewBindTag()
	project.BindingTags[0] = inputTag
	positions := make([]plan.UpdateUniqueKey, len(keys))
	for i, key := range keys {
		pos := -1
		if ref := key.GetCol(); ref != nil {
			pos = slices.IndexFunc(cols, func(col *plan.Expr) bool {
				c := col.GetCol()
				return c != nil && ref.RelPos == c.RelPos && ref.ColPos == c.ColPos
			})
		}
		if pos < 0 {
			pos = len(project.ProjectList)
			// Normalization can wrap a column already in the projection.
			// Each occurrence is remapped in place and must own its reference.
			project.ProjectList = append(project.ProjectList, DeepCopyExpr(key))
		}
		positions[i].Proposed = int32(pos)
	}
	id = builder.appendNode(project, ctx)
	output := getProjectionByLastNodeWithTag(builder, id, inputTag)
	admission.RowId, admission.Active, admission.Keys = -1, -1, positions
	if admission.KeepLast {
		// REPLACE still needs every input row for matching stored victims.
		output = append(output, GetColExpr(constTrue.Typ, 0, int32(len(output))))
	}
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_UPDATE_UNIQUE, Children: []int32{id}, BindingTags: []int32{tag},
		ProjectList:     output,
		UpdateUniqueCtx: admission,
	}, ctx)
}
