// Copyright 2026 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
)

func supportsOdkuOverlayTableLockType(typ plan.Type) bool {
	oid := types.T(typ.Id)
	// typeswitch:partial lockop.SupportsTotalLockTableRange covers float32/float64 only; low-precision floats have no lock-row fetcher.
	switch oid {
	case types.T_bool, types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_date, types.T_year, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_uuid, types.T_char, types.T_varchar, types.T_binary, types.T_varbinary,
		types.T_enum:
		return true
	default:
		return oid.IsRune()
	}
}

func isFloatPlanType(typ plan.Type) bool {
	oid := types.T(typ.Id)
	return oid.IsFloat() || oid.IsLowPrecisionFloat()
}

func isOdkuRawPointLookupType(typ plan.Type) bool {
	oid := types.T(typ.Id)
	if oid == types.T_char || oid.IsRune() || isFloatPlanType(typ) {
		return false
	}
	if typ.PadSpace || typ.CollationVersion != 0 {
		return false
	}
	if oid.IsMySQLString() && typ.Charset != 0 {
		return false
	}
	t := makeTypeByPlan2Type(typ)
	return keycodec.SupportsExactRawRuntimeFilterPair(t, t)
}

func isOdkuUniqueIndexPointLookupEligible(
	tableDef *plan.TableDef,
	idxDef *plan.IndexDef,
	idxTableDef *plan.TableDef,
	lookupColName string,
) bool {
	lookupPos, ok := idxTableDef.Name2ColIndex[lookupColName]
	if !ok || int(lookupPos) >= len(idxTableDef.Cols) {
		return false
	}
	storedTyp := idxTableDef.Cols[lookupPos].Typ
	if idxDef.KeyFormat == collation.KeyFormatV1 {
		return types.T(storedTyp.Id) == types.T_varbinary
	}
	if len(idxDef.Parts) > 1 {
		for _, part := range idxDef.Parts {
			partName := catalog.ResolveAlias(part)
			pos, ok := tableDef.Name2ColIndex[partName]
			if !ok {
				return false
			}
			if !isOdkuRawPointLookupType(tableDef.Cols[pos].Typ) {
				return false
			}
		}
		return types.T(storedTyp.Id) == types.T_varchar || types.T(storedTyp.Id) == types.T_varbinary
	}
	partName := catalog.ResolveAlias(idxDef.Parts[0])
	pos, ok := tableDef.Name2ColIndex[partName]
	if !ok {
		return false
	}
	partTyp := tableDef.Cols[pos].Typ
	if !isOdkuRawPointLookupType(partTyp) {
		return false
	}
	return isOdkuRawPointLookupType(storedTyp)
}

func (builder *QueryBuilder) buildOdkuOverlayUniqueKeyExpr(
	tableDef *plan.TableDef,
	idxDef *plan.IndexDef,
	tag int32,
	colPos func(string) (int32, bool),
	colTyp func(string) plan.Type,
) (*plan.Expr, error) {
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	if err != nil {
		return nil, err
	}
	args := make([]*plan.Expr, len(idxDef.Parts))
	for k, part := range idxDef.Parts {
		partName := catalog.ResolveAlias(part)
		pos, ok := colPos(partName)
		if !ok {
			return nil, moerr.NewInternalErrorf(builder.GetContext(), "bind insert err, can not find colName = %s", partName)
		}
		partExpr, err := builder.makeIndexPartExpr(tag, pos, partName, colTyp(partName), prefixLengths)
		if err != nil {
			return nil, err
		}
		if idxDef.KeyFormat == collation.KeyFormatV1 {
			partExpr, err = appendCastBeforeExpr(builder.GetContext(), partExpr, tableDef.Cols[tableDef.Name2ColIndex[partName]].Typ)
			if err != nil {
				return nil, err
			}
		}
		args[k] = partExpr
	}
	return bindIndexKeyExpr(builder.GetContext(), idxDef, args)
}

func (builder *QueryBuilder) buildOdkuOverlayInsertPlan(
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	tableDef *plan.TableDef,
	lastNodeID int32,
	selectNode *plan.Node,
	selectTag int32,
	scanTag int32,
	updateInputTag int32,
	colName2Idx map[string]int32,
	skipUniqueIdx []bool,
	idxNeedUpdate []bool,
	possiblyChangedCols map[string]struct{},
	immutablePrimaryKeyCols map[string]struct{},
	autoUpdateCols map[string]bool,
	updateExprs map[string]*plan.Expr,
	updateColIdxList []int32,
	updateColExprList []*plan.Expr,
	irregularIndexes []*plan.IndexDef,
	autoIncrementGeneratedColumn int32,
	isFakePK bool,
) (int32, error) {
	ctx := builder.GetContext()

	// Phase-1 bind-time gates (evaluated before path construction).
	if len(tableDef.Fkeys) > 0 || len(tableDef.RefChildTbls) > 0 {
		builder.qry.HasForeignKeyAction = true
	}
	fkChecksEnabled, err := builder.modernInsertFkCheckEnabled(tableDef)
	if err != nil {
		return 0, err
	}
	if fkChecksEnabled && (len(tableDef.RefChildTbls) > 0 || len(tableDef.Fkeys) > 0) {
		return 0, moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key on foreign-key table")
	}
	if tableDef.Partition != nil || features.IsPartitioned(tableDef.FeatureFlag) {
		return 0, moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key on partitioned table")
	}

	// Classify unique indexes.
	inputArbitrationUKs := make([]bool, len(tableDef.Indexes))
	updatedUKs := make([]bool, len(tableDef.Indexes))
	maintainedUKs := make([]bool, len(tableDef.Indexes))
	for i, idxDef := range tableDef.Indexes {
		if !idxDef.Unique {
			continue
		}
		inputArbitrationUKs[i] = !skipUniqueIdx[i]
		for _, part := range idxDef.Parts {
			if columnPossiblyChanged(tableDef, possiblyChangedCols, part) {
				updatedUKs[i] = true
				break
			}
		}
		maintainedUKs[i] = inputArbitrationUKs[i] || updatedUKs[i]
	}

	// Reject float/double real PK or maintained secondary UNIQUE key in Phase 1.
	if !isFakePK {
		for _, partName := range tableDef.Pkey.Names {
			pos, ok := tableDef.Name2ColIndex[partName]
			if ok && isFloatPlanType(tableDef.Cols[pos].Typ) {
				return 0, moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key with float/double key")
			}
		}
	}
	for i, idxDef := range tableDef.Indexes {
		if !maintainedUKs[i] {
			continue
		}
		for _, part := range idxDef.Parts {
			partName := catalog.ResolveAlias(part)
			pos, ok := tableDef.Name2ColIndex[partName]
			if ok && isFloatPlanType(tableDef.Cols[pos].Typ) {
				return 0, moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key with float/double key")
			}
		}
	}

	pkName := tableDef.Pkey.PkeyColName
	basePkColPos, ok := tableDef.Name2ColIndex[pkName]
	if !ok {
		return 0, moerr.NewInternalErrorf(ctx, "ODKU overlay cannot locate base primary key %s", pkName)
	}
	baseRowIDColPos, ok := tableDef.Name2ColIndex[catalog.Row_ID]
	if !ok {
		return 0, moerr.NewInternalError(ctx, "ODKU overlay cannot locate base __mo_rowid")
	}
	basePhysicalPkType := tableDef.Cols[basePkColPos].Typ
	if !supportsOdkuOverlayTableLockType(basePhysicalPkType) {
		return 0, moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key on unsupported primary key type")
	}

	// Rebind input tag references if input CHECK re-projected selectTag.
	if selectTag != updateInputTag {
		for _, expr := range updateColExprList {
			replaceColRefTag(expr, updateInputTag, selectTag)
		}
	}

	// Resolve all unique and non-unique index tables up front.
	objRef := dmlCtx.objRefs[0]
	idxObjRefs := make([]*plan.ObjectRef, len(tableDef.Indexes))
	idxTableDefs := make([]*plan.TableDef, len(tableDef.Indexes))
	for i, idxDef := range tableDef.Indexes {
		if idxDef.Unique && !maintainedUKs[i] {
			continue
		}
		if !idxDef.TableExist {
			continue
		}
		ref, def, resolveErr := builder.compCtx.ResolveIndexTableByRef(objRef, idxDef.IndexTableName, bindCtx.snapshot, nil)
		if resolveErr != nil {
			return 0, resolveErr
		}
		idxObjRefs[i] = ref
		idxTableDefs[i] = def
		if idxDef.Unique && maintainedUKs[i] {
			ukPkPos, ok := def.Name2ColIndex[indexLookupColumnName(idxDef)]
			if !ok || !supportsOdkuOverlayTableLockType(def.Cols[ukPkPos].Typ) {
				return 0, moerr.NewNotSupported(ctx, "ON DUPLICATE KEY UPDATE modifying secondary unique key on unsupported unique key type")
			}
		}
	}

	// Build base non-rowid column list (0..M-1) and input BaseCols mapping.
	baseNonRowIDCols := make([]int32, 0, len(tableDef.Cols)-1)
	inputBaseCols := make([]plan.ColRef, 0, len(tableDef.Cols)-1)
	for i, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		inPos, exists := colName2Idx[tableDef.Name+"."+col.Name]
		if !exists {
			return 0, moerr.NewInternalErrorf(ctx, "ODKU overlay cannot locate input column %s", col.Name)
		}
		baseNonRowIDCols = append(baseNonRowIDCols, int32(i))
		inputBaseCols = append(inputBaseCols, plan.ColRef{RelPos: selectTag, ColPos: inPos})
	}
	if int(baseRowIDColPos) != len(tableDef.Cols)-1 {
		// Ensure base_table_def has __mo_rowid last so 0..M-1 aligns with tableDef.Cols[0..M-1].
		return 0, moerr.NewInternalError(ctx, "ODKU overlay expects __mo_rowid as the final base column")
	}

	// Build update checks, NOT NULL list, and update check columns (matching DedupJoin).
	odkuActionConstraintDef, err := odkuAffectedActionConstraints(ctx, tableDef, possiblyChangedCols, false)
	if err != nil {
		return 0, err
	}
	updateChecks, err := bindRowCheckPredicates(builder, odkuActionConstraintDef, scanTag,
		func(name string) (int32, bool) { pos, exists := tableDef.Name2ColIndex[name]; return pos, exists }, nil)
	if err != nil {
		return 0, err
	}
	odkuNotNullColIdxList := odkuUpdatedNotNullColumns(tableDef, updateColIdxList, updateColExprList)

	noopSkipSeeds := make(map[string]struct{}, len(autoUpdateCols))
	for name := range autoUpdateCols {
		noopSkipSeeds[name] = struct{}{}
	}
	noopSkipCols, err := collectGeneratedColumnDependents(ctx, tableDef, noopSkipSeeds)
	if err != nil {
		return 0, err
	}
	updateCheckColIdxList := make([]int32, 0, len(updateExprs))
	for i, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID || col.Hidden {
			continue
		}
		if _, skipped := noopSkipCols[col.Name]; skipped {
			continue
		}
		if _, immutable := immutablePrimaryKeyCols[col.Name]; immutable {
			continue
		}
		if _, written := updateExprs[col.Name]; written {
			updateCheckColIdxList = append(updateCheckColIdxList, int32(i))
		}
	}

	countFoundRows := false
	if proc := builder.compCtx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil {
		countFoundRows = !proc.GetSessionInfo().CountUpdateChangedRows
	}

	// Determine which original base columns must be captured for downstream
	// irregular index change filters and non-unique index deletes.
	var affectedIrregularIndexes, insertOnlyIrregularIndexes []*plan.IndexDef
	var irregularValueChangeFilters []irregularIndexValueChangeFilter
	if len(irregularIndexes) > 0 {
		affectedIrregularIndexes, insertOnlyIrregularIndexes, err =
			splitIrregularIndexesByUpdatedColumns(tableDef, irregularIndexes, possiblyChangedCols)
		if err != nil {
			return 0, err
		}
		irregularValueChangeFilters, err = buildIrregularIndexValueChangeFilters(tableDef, affectedIrregularIndexes)
		if err != nil {
			return 0, err
		}
	}

	captureColSet := make(map[int32]struct{})
	for _, vf := range irregularValueChangeFilters {
		for _, colName := range vf.columns {
			pos, exists := tableDef.Name2ColIndex[colName]
			if !exists {
				return 0, moerr.NewInternalErrorf(ctx, "ON DUPLICATE KEY UPDATE cannot locate irregular index column %s", colName)
			}
			captureColSet[pos] = struct{}{}
		}
	}
	for i, idxDef := range tableDef.Indexes {
		if idxDef.Unique || !idxNeedUpdate[i] {
			continue
		}
		for _, part := range idxDef.Parts {
			partName := catalog.ResolveAlias(part)
			pos, exists := tableDef.Name2ColIndex[partName]
			if !exists {
				return 0, moerr.NewInternalErrorf(ctx, "bind insert err, can not find colName = %s", partName)
			}
			captureColSet[pos] = struct{}{}
		}
		if isSpatialIndexDef(idxDef) {
			captureColSet[basePkColPos] = struct{}{}
		}
	}
	origCaptureBaseCols := make([]int32, 0, len(captureColSet))
	for pos := range captureColSet {
		origCaptureBaseCols = append(origCaptureBaseCols, pos)
	}
	slices.Sort(origCaptureBaseCols)

	// Prepare output schema of Node_ODKU_OVERLAY (single outputTag).
	overlayTag := builder.genNewBindTag()
	overlayProj := make([]*plan.Expr, 0, len(baseNonRowIDCols)+3+len(origCaptureBaseCols)+4*len(tableDef.Indexes))
	overlayColName2Idx := make(map[string]int32, len(tableDef.Cols)+4*len(tableDef.Indexes))
	appendOutCol := func(typ plan.Type) int32 {
		pos := int32(len(overlayProj))
		overlayProj = append(overlayProj, &plan.Expr{
			Typ:  typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: overlayTag, ColPos: pos}},
		})
		return pos
	}

	// 0..M-1: finalBaseCols
	for _, basePos := range baseNonRowIDCols {
		col := tableDef.Cols[basePos]
		outPos := appendOutCol(col.Typ)
		overlayColName2Idx[tableDef.Name+"."+col.Name] = outPos
	}
	origRowIDOutCol := appendOutCol(tableDef.Cols[baseRowIDColPos].Typ)
	affectedRowsWeightOutCol := appendOutCol(plan.Type{Id: int32(types.T_uint64), NotNullable: true})
	physicalChangedOutCol := appendOutCol(plan.Type{Id: int32(types.T_bool), NotNullable: true})

	origCaptureOutCols := make([]int32, len(origCaptureBaseCols))
	origCapturePosByBaseCol := make(map[int32]int32, len(origCaptureBaseCols))
	for i, basePos := range origCaptureBaseCols {
		outPos := appendOutCol(tableDef.Cols[basePos].Typ)
		origCaptureOutCols[i] = outPos
		origCapturePosByBaseCol[basePos] = outPos
	}

	// Build base PK identity & diagnostic metadata.
	var inputPkCol *plan.ColRef
	var inputPkIdentityExpr, basePkIdentityExpr *plan.Expr
	var basePkDiagExprs []*plan.Expr
	var basePkKeyTypes []plan.Type
	basePkPointLookupEligible := false
	basePkKeyName := ""
	if !isFakePK {
		inPkPos, exists := colName2Idx[tableDef.Name+"."+pkName]
		if !exists {
			return 0, moerr.NewInternalErrorf(ctx, "ODKU overlay cannot locate input pk %s", pkName)
		}
		inputPkCol = &plan.ColRef{RelPos: selectTag, ColPos: inPkPos}
		inputPkIdentityExpr, err = bindPrimaryKeyIdentityExpr(builder, &plan.Expr{
			Typ:  basePhysicalPkType,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: inPkPos}},
		}, basePhysicalPkType)
		if err != nil {
			return 0, err
		}
		basePkIdentityExpr, err = bindPrimaryKeyIdentityExpr(builder, &plan.Expr{
			Typ:  basePhysicalPkType,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: basePkColPos}},
		}, basePhysicalPkType)
		if err != nil {
			return 0, err
		}
		if pkName == catalog.CPrimaryKeyColName {
			basePkKeyName = "(" + strings.Join(tableDef.Pkey.Names, ",") + ")"
			basePkPointLookupEligible = true
			for _, partName := range tableDef.Pkey.Names {
				pPos := tableDef.Name2ColIndex[partName]
				basePkKeyTypes = append(basePkKeyTypes, tableDef.Cols[pPos].Typ)
				basePkDiagExprs = append(basePkDiagExprs, &plan.Expr{
					Typ:  tableDef.Cols[pPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scanTag, ColPos: pPos}},
				})
				if !isOdkuRawPointLookupType(tableDef.Cols[pPos].Typ) {
					basePkPointLookupEligible = false
				}
			}
		} else {
			basePkKeyName = pkName
			basePkKeyTypes = []plan.Type{basePhysicalPkType}
			basePkPointLookupEligible = isOdkuRawPointLookupType(basePhysicalPkType)
		}
	}

	// ODKU LAST_INSERT_ID() tracking columns from PRE_INSERT.
	baseAutoIncrColPos := int32(-1)
	var odkuGenCol, odkuOrdCol, odkuGenAutoIncrCol *plan.ColRef
	for i, col := range tableDef.Cols {
		if col == nil || col.Hidden || !col.Typ.AutoIncr {
			continue
		}
		baseAutoIncrColPos = int32(i)
		autoInPos, exists := colName2Idx[tableDef.Name+"."+col.Name]
		if exists && autoIncrementGeneratedColumn >= 0 && int(autoIncrementGeneratedColumn+1) < len(selectNode.ProjectList) {
			odkuGenCol = &plan.ColRef{RelPos: selectTag, ColPos: autoIncrementGeneratedColumn}
			odkuOrdCol = &plan.ColRef{RelPos: selectTag, ColPos: autoIncrementGeneratedColumn + 1}
			odkuGenAutoIncrCol = &plan.ColRef{RelPos: selectTag, ColPos: autoInPos}
		}
		break
	}

	// Build maintained unique index descriptors & reserve their output columns.
	overlayUniqueIndexes := make([]*plan.OdkuOverlayUniqueIndex, 0, len(tableDef.Indexes))
	ukOutPosByTableIdx := make(map[int]*plan.OdkuOverlayUniqueIndex, len(tableDef.Indexes))
	for i, idxDef := range tableDef.Indexes {
		if !maintainedUKs[i] || idxTableDefs[i] == nil {
			continue
		}
		idxTableDef := idxTableDefs[i]
		lookupColName := indexLookupColumnName(idxDef)
		lookupColPos := idxTableDef.Name2ColIndex[lookupColName]
		priColPos := idxTableDef.Name2ColIndex[catalog.IndexTablePrimaryColName]
		rowIDColPos := idxTableDef.Name2ColIndex[catalog.Row_ID]

		inputKeyExpr, err := builder.buildOdkuOverlayUniqueKeyExpr(
			tableDef, idxDef, selectTag,
			func(name string) (int32, bool) { pos, ok := colName2Idx[tableDef.Name+"."+name]; return pos, ok },
			func(name string) plan.Type { return selectNode.ProjectList[colName2Idx[tableDef.Name+"."+name]].Typ },
		)
		if err != nil {
			return 0, err
		}
		currentKeyExpr, err := builder.buildOdkuOverlayUniqueKeyExpr(
			tableDef, idxDef, scanTag,
			func(name string) (int32, bool) { pos, ok := tableDef.Name2ColIndex[name]; return pos, ok },
			func(name string) plan.Type { return tableDef.Cols[tableDef.Name2ColIndex[name]].Typ },
		)
		if err != nil {
			return 0, err
		}
		diagExprs, err := builder.makeIndexDedupKeyExprs(tableDef, idxDef, scanTag,
			func(name string) (int32, bool) { pos, ok := tableDef.Name2ColIndex[name]; return pos, ok })
		if err != nil {
			return 0, err
		}
		keyTypes := make([]plan.Type, 0, len(idxDef.Parts))
		for _, part := range idxDef.Parts {
			pPos := tableDef.Name2ColIndex[catalog.ResolveAlias(part)]
			keyTypes = append(keyTypes, tableDef.Cols[pPos].Typ)
		}

		insIdxKeyOut := appendOutCol(idxTableDef.Cols[lookupColPos].Typ)
		insIdxPriOut := appendOutCol(idxTableDef.Cols[priColPos].Typ)
		oldIdxRowIDOut := int32(-1)
		oldIdxDelKeyOut := int32(-1)
		if updatedUKs[i] {
			oldIdxRowIDOut = appendOutCol(idxTableDef.Cols[rowIDColPos].Typ)
			oldIdxDelKeyOut = appendOutCol(idxTableDef.Cols[lookupColPos].Typ)
		}

		dedupKeyName := idxDef.IndexName
		if len(diagExprs) == 0 {
			if len(idxDef.Parts) == 1 {
				dedupKeyName = catalog.ResolveAlias(idxDef.Parts[0])
			} else {
				parts := make([]string, len(idxDef.Parts))
				for j, part := range idxDef.Parts {
					parts[j] = catalog.ResolveAlias(part)
				}
				dedupKeyName = "(" + strings.Join(parts, ",") + ")"
			}
		}

		entry := &plan.OdkuOverlayUniqueIndex{
			ObjRef:               DeepCopyObjectRef(idxObjRefs[i]),
			TableDef:             DeepCopyTableDef(idxTableDef, true),
			IndexName:            dedupKeyName,
			LookupColName:        lookupColName,
			InputKeyExpr:         inputKeyExpr,
			CurrentKeyExpr:       currentKeyExpr,
			DiagnosticExprs:      diagExprs,
			KeyTypes:             keyTypes,
			IsInputArbitration:   inputArbitrationUKs[i],
			NeedsOldRowid:        updatedUKs[i],
			PointLookupEligible:  isOdkuUniqueIndexPointLookupEligible(tableDef, idxDef, idxTableDef, lookupColName),
			InsIdxKeyOutCol:      insIdxKeyOut,
			InsIdxPriOutCol:      insIdxPriOut,
			OldIdxRowidOutCol:    oldIdxRowIDOut,
			OldIdxDelKeyOutCol:   oldIdxDelKeyOut,
			ExpectedTableVersion: idxTableDef.Version,
			PhysicalPkType:       idxTableDef.Cols[lookupColPos].Typ,
		}
		overlayUniqueIndexes = append(overlayUniqueIndexes, entry)
		ukOutPosByTableIdx[i] = entry
	}

	overlayCtx := &plan.OdkuOverlayCtx{
		BaseObjRef:                DeepCopyObjectRef(objRef),
		BaseTableDef:              DeepCopyTableDef(tableDef, true),
		IsFakePk:                  isFakePK,
		IsInsertIgnore:            builder.isInsertIgnore,
		CountFoundRows:            countFoundRows,
		BasePkPointLookupEligible: basePkPointLookupEligible,
		BasePkColPos:              basePkColPos,
		BaseRowidColPos:           baseRowIDColPos,
		BaseAutoIncrColPos:        baseAutoIncrColPos,
		ExpectedBaseTableVersion:  tableDef.Version,
		BasePhysicalPkType:        basePhysicalPkType,
		InputBaseCols:             inputBaseCols,
		InputPkCol:                inputPkCol,
		OdkuGeneratedCol:          odkuGenCol,
		OdkuOrdinalCol:            odkuOrdCol,
		OdkuGeneratedAutoIncrCol:  odkuGenAutoIncrCol,
		InputPkIdentityExpr:       inputPkIdentityExpr,
		BasePkIdentityExpr:        basePkIdentityExpr,
		UpdateColIdxList:          slices.Clone(updateColIdxList),
		UpdateColExprList:         updateColExprList,
		UpdateRowChecks:           updateChecks,
		UpdateNotNullColIdxList:   odkuNotNullColIdxList,
		UpdateCheckColIdxList:     updateCheckColIdxList,
		UniqueIndexes:             overlayUniqueIndexes,
		OrigRowidOutCol:           origRowIDOutCol,
		AffectedRowsWeightOutCol:  affectedRowsWeightOutCol,
		PhysicalChangedOutCol:     physicalChangedOutCol,
		OrigCaptureBaseCols:       origCaptureBaseCols,
		OrigCaptureOutCols:        origCaptureOutCols,
		BaseScanTag:               scanTag,
		InputChildTag:             selectTag,
		BasePkKeyName:             basePkKeyName,
		BasePkDiagnosticExprs:     basePkDiagExprs,
		BasePkKeyTypes:            basePkKeyTypes,
	}

	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:       plan.Node_ODKU_OVERLAY,
		Children:       []int32{lastNodeID},
		TableDef:       tableDef,
		ProjectList:    overlayProj,
		BindingTags:    []int32{overlayTag},
		OdkuOverlayCtx: overlayCtx,
	}, bindCtx)

	// Downstream projection (PROJECT #2) for non-unique secondary indexes and
	// irregular index value-change filters.
	selectTag = overlayTag
	colName2Idx = overlayColName2Idx
	delColName2Idx := make(map[string][2]int32)
	delColName2Idx[tableDef.Name+"."+catalog.Row_ID] = [2]int32{overlayTag, origRowIDOutCol}
	for i, entry := range ukOutPosByTableIdx {
		idxTableDef := idxTableDefs[i]
		lookupColName := indexLookupColumnName(tableDef.Indexes[i])
		colName2Idx[idxTableDef.Name+"."+lookupColName] = entry.InsIdxKeyOutCol
		colName2Idx[idxTableDef.Name+"."+catalog.IndexTablePrimaryColName] = entry.InsIdxPriOutCol
		if entry.NeedsOldRowid {
			delColName2Idx[idxTableDef.Name+"."+catalog.Row_ID] = [2]int32{overlayTag, entry.OldIdxRowidOutCol}
			delColName2Idx[idxTableDef.Name+"."+lookupColName] = [2]int32{overlayTag, entry.OldIdxDelKeyOutCol}
		}
	}

	hasNonUniqueIdx := false
	for _, idxDef := range tableDef.Indexes {
		if !idxDef.Unique && idxDef.TableExist {
			hasNonUniqueIdx = true
			break
		}
	}
	valueChangeMarkerPosByGroup := make(map[string]int32, len(irregularValueChangeFilters))

	if hasNonUniqueIdx || len(irregularValueChangeFilters) > 0 {
		finalProjTag := builder.genNewBindTag()
		newProjList := make([]*plan.Expr, 0, len(overlayProj)+len(irregularValueChangeFilters)+3*len(tableDef.Indexes))
		for i, expr := range overlayProj {
			newProjList = append(newProjList, &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: overlayTag, ColPos: int32(i)}},
			})
		}

		// Update references that pointed at overlayTag to point at finalProjTag.
		delColName2Idx[tableDef.Name+"."+catalog.Row_ID] = [2]int32{finalProjTag, origRowIDOutCol}
		for i, entry := range ukOutPosByTableIdx {
			idxTableDef := idxTableDefs[i]
			lookupColName := indexLookupColumnName(tableDef.Indexes[i])
			if entry.NeedsOldRowid {
				delColName2Idx[idxTableDef.Name+"."+catalog.Row_ID] = [2]int32{finalProjTag, entry.OldIdxRowidOutCol}
				delColName2Idx[idxTableDef.Name+"."+lookupColName] = [2]int32{finalProjTag, entry.OldIdxDelKeyOutCol}
			}
		}

		// Irregular index value-change filters from origCaptureCols vs finalBaseCols.
		for _, vf := range irregularValueChangeFilters {
			var allEqual *plan.Expr
			for _, colName := range vf.columns {
				basePos := tableDef.Name2ColIndex[colName]
				origCol := &plan.Expr{
					Typ:  tableDef.Cols[basePos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: overlayTag, ColPos: origCapturePosByBaseCol[basePos]}},
				}
				newCol := &plan.Expr{
					Typ:  tableDef.Cols[basePos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: overlayTag, ColPos: colName2Idx[tableDef.Name+"."+colName]}},
				}
				eq, bindErr := bindStoredValueEquality(ctx, origCol, newCol)
				if bindErr != nil {
					return 0, bindErr
				}
				if allEqual == nil {
					allEqual = eq
				} else {
					allEqual, bindErr = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{allEqual, eq})
					if bindErr != nil {
						return 0, bindErr
					}
				}
			}
			if allEqual == nil {
				continue
			}
			changedExpr, bindErr := BindFuncExprImplByPlanExpr(ctx, "not", []*plan.Expr{allEqual})
			if bindErr != nil {
				return 0, bindErr
			}
			valueChangeMarkerPosByGroup[vf.groupKey] = int32(len(newProjList))
			newProjList = append(newProjList, changedExpr)
		}

		// Non-unique secondary index projections.
		overlayNode := builder.qry.Nodes[lastNodeID]
		pkOutPos := colName2Idx[tableDef.Name+"."+pkName]
		createInsertOnlyIfExpr := func(expr *plan.Expr) (*plan.Expr, error) {
			isNullExpr, eErr := BindFuncExprImplByPlanExpr(ctx, "isnull", []*plan.Expr{{
				Typ:  tableDef.Cols[baseRowIDColPos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: overlayTag, ColPos: origRowIDOutCol}},
			}})
			if eErr != nil {
				return nil, eErr
			}
			nullLit := &plan.Expr{Typ: expr.Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
			return BindFuncExprImplByPlanExpr(ctx, "if", []*plan.Expr{isNullExpr, expr, nullLit})
		}

		for i, idxDef := range tableDef.Indexes {
			if idxDef.Unique || !idxDef.TableExist {
				continue
			}
			idxTableName := idxDef.IndexTableName
			prefixLengths, pErr := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
			if pErr != nil {
				return 0, pErr
			}
			buildSecIdxExpr := func(useOrig bool) (*plan.Expr, error) {
				if !indexTableStoresSerializedKey(idxDef) {
					partName := indexPrimaryPartName(idxDef)
					var colPos int32
					if useOrig {
						colPos = origCapturePosByBaseCol[tableDef.Name2ColIndex[partName]]
					} else {
						colPos = colName2Idx[tableDef.Name+"."+partName]
					}
					return builder.makeIndexPartExpr(overlayTag, colPos, partName, overlayNode.ProjectList[colPos].Typ, prefixLengths)
				}
				args := make([]*plan.Expr, len(idxDef.Parts))
				for k, part := range idxDef.Parts {
					partName := catalog.ResolveAlias(part)
					var colPos int32
					if useOrig {
						colPos = origCapturePosByBaseCol[tableDef.Name2ColIndex[partName]]
					} else {
						colPos = colName2Idx[tableDef.Name+"."+partName]
					}
					var aErr error
					args[k], aErr = builder.makeIndexPartExpr(overlayTag, colPos, partName, overlayNode.ProjectList[colPos].Typ, prefixLengths)
					if aErr != nil {
						return nil, aErr
					}
				}
				return BindFuncExprImplByPlanExpr(ctx, "serial_full", args)
			}

			if idxNeedUpdate[i] {
				colName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = pkOutPos
				insExpr, iErr := buildSecIdxExpr(false)
				if iErr != nil {
					return 0, iErr
				}
				colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(newProjList))
				newProjList = append(newProjList, insExpr)

				delExpr, dErr := buildSecIdxExpr(true)
				if dErr != nil {
					return 0, dErr
				}
				delColName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = [2]int32{finalProjTag, int32(len(newProjList))}
				newProjList = append(newProjList, delExpr)
				if isSpatialIndexDef(idxDef) {
					delColName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = [2]int32{finalProjTag, origCapturePosByBaseCol[basePkColPos]}
				}
			} else {
				pkExpr, pErr := createInsertOnlyIfExpr(&plan.Expr{
					Typ:  overlayNode.ProjectList[pkOutPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: overlayTag, ColPos: pkOutPos}},
				})
				if pErr != nil {
					return 0, pErr
				}
				colName2Idx[idxTableName+"."+catalog.IndexTablePrimaryColName] = int32(len(newProjList))
				newProjList = append(newProjList, pkExpr)

				insExpr, iErr := buildSecIdxExpr(false)
				if iErr != nil {
					return 0, iErr
				}
				insExpr, iErr = createInsertOnlyIfExpr(insExpr)
				if iErr != nil {
					return 0, iErr
				}
				colName2Idx[idxTableName+"."+catalog.IndexTableIndexColName] = int32(len(newProjList))
				newProjList = append(newProjList, insExpr)
			}
		}

		selectTag = finalProjTag
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: newProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{selectTag},
		}, bindCtx)
	}

	// Irregular index maintenance (reuses existing ODKU path).
	if len(irregularIndexes) > 0 {
		odkuPkPos, odkuPkTyp := getPkPos(tableDef, false)
		oldRowIDRef := delColName2Idx[tableDef.Name+"."+catalog.Row_ID]
		lastNodeID, err = builder.appendOnDupIrregularMaintSource(
			bindCtx, lastNodeID, selectTag, int32(odkuPkPos), odkuPkTyp,
			-1, -1, physicalChangedOutCol,
			affectedIrregularIndexes, insertOnlyIrregularIndexes, oldRowIDRef[1],
			valueChangeMarkerPosByGroup,
			tableDef, objRef)
		if err != nil {
			return 0, err
		}
	}

	// Non-unique secondary index LEFT JOINs to resolve old row_ids for updated non-unique indexes.
	for i, idxDef := range tableDef.Indexes {
		if idxDef.Unique || !idxNeedUpdate[i] || idxTableDefs[i] == nil {
			continue
		}
		idxTag := builder.genNewBindTag()
		builder.addNameByColRef(idxTag, idxTableDefs[i])
		idxTableNodeID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     idxTableDefs[i],
			ObjRef:       idxObjRefs[i],
			BindingTags:  []int32{idxTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)
		lookupColName := indexLookupColumnName(idxDef)
		idxPkPos := idxTableDefs[i].Name2ColIndex[lookupColName]
		pkTyp := idxTableDefs[i].Cols[idxPkPos].Typ

		idxTableName := idxDef.IndexTableName
		delColName2Idx[idxTableName+"."+catalog.Row_ID] = [2]int32{idxTag, idxTableDefs[i].Name2ColIndex[catalog.Row_ID]}
		delPkIdx := delColName2Idx[idxTableName+"."+lookupColName]

		joinCond, jErr := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
			{Typ: pkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: idxTag, ColPos: idxPkPos}}},
			{Typ: pkTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: delPkIdx[0], ColPos: delPkIdx[1]}}},
		})
		if jErr != nil {
			return 0, jErr
		}
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{lastNodeID, idxTableNodeID},
			JoinType: plan.Node_LEFT,
			OnList:   []*plan.Expr{joinCond},
		}, bindCtx)
	}

	// Build MULTI_UPDATE (base table + all maintained unique indexes + all non-unique secondary indexes).
	dmlNode := &plan.Node{
		NodeType:    plan.Node_MULTI_UPDATE,
		BindingTags: []int32{builder.genNewBindTag()},
	}

	baseInsertCols := make([]plan.ColRef, len(tableDef.Cols)-1)
	for i, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		baseInsertCols[i] = plan.ColRef{RelPos: selectTag, ColPos: colName2Idx[tableDef.Name+"."+col.Name]}
	}
	baseDelRowID := delColName2Idx[tableDef.Name+"."+catalog.Row_ID]
	baseUpdateCtx := &plan.UpdateCtx{
		ObjRef:                 objRef,
		TableDef:               tableDef,
		InsertCols:             baseInsertCols,
		AffectedRowsWeightCol:  &plan.ColRef{RelPos: selectTag, ColPos: affectedRowsWeightOutCol},
		PhysicalChangedRowsCol: &plan.ColRef{RelPos: selectTag, ColPos: physicalChangedOutCol},
		DeleteCols: []plan.ColRef{
			{RelPos: baseDelRowID[0], ColPos: baseDelRowID[1]},
			{RelPos: selectTag, ColPos: colName2Idx[tableDef.Name+"."+pkName]},
		},
	}
	dmlNode.UpdateCtxList = append(dmlNode.UpdateCtxList, baseUpdateCtx)

	for i, idxTableDef := range idxTableDefs {
		if idxTableDef == nil {
			continue
		}
		idxDef := tableDef.Indexes[i]
		idxInsertCols := make([]plan.ColRef, len(idxTableDef.Cols)-1)
		for j, col := range idxTableDef.Cols {
			if col.Name == catalog.Row_ID {
				continue
			}
			idxInsertCols[j] = plan.ColRef{RelPos: selectTag, ColPos: colName2Idx[idxTableDef.Name+"."+col.Name]}
		}
		idxUpdateCtx := &plan.UpdateCtx{
			ObjRef:     idxObjRefs[i],
			TableDef:   idxTableDef,
			InsertCols: idxInsertCols,
		}
		if (idxDef.Unique && updatedUKs[i]) || (!idxDef.Unique && idxNeedUpdate[i]) {
			idxUpdateCtx.PhysicalChangedRowsCol = &plan.ColRef{RelPos: selectTag, ColPos: physicalChangedOutCol}
			delRowIDIdx := delColName2Idx[idxTableDef.Name+"."+catalog.Row_ID]
			delPkIdx := delColName2Idx[idxTableDef.Name+"."+indexLookupColumnName(idxDef)]
			idxUpdateCtx.DeleteCols = []plan.ColRef{
				{RelPos: delRowIDIdx[0], ColPos: delRowIDIdx[1]},
				{RelPos: delPkIdx[0], ColPos: delPkIdx[1]},
			}
		} else if idxDef.Unique && maintainedUKs[i] {
			idxUpdateCtx.PhysicalChangedRowsCol = &plan.ColRef{RelPos: selectTag, ColPos: physicalChangedOutCol}
		}
		dmlNode.UpdateCtxList = append(dmlNode.UpdateCtxList, idxUpdateCtx)
	}

	asyncEligible := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectTag, ColPos: physicalChangedOutCol}},
	}
	lastNodeID, err = appendAsyncDatalinkAdmission(builder, bindCtx, tableDef, dmlCtx.asyncDatalinkColumns[0], lastNodeID, selectTag,
		func(name string) (int32, bool) {
			pos, exists := colName2Idx[tableDef.Name+"."+name]
			return pos, exists
		}, asyncEligible)
	if err != nil {
		return 0, err
	}

	dmlNode.Children = append(dmlNode.Children, lastNodeID)
	lastNodeID = builder.appendNode(dmlNode, bindCtx)
	return lastNodeID, nil
}
