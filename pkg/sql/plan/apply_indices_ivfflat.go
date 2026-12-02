// Copyright 2024 Matrix Origin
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
	"fmt"
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/overfetch"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
)

type ivfIndexContext struct {
	vecCtx          *vectorSortContext
	metaDef         *plan.IndexDef
	idxDef          *plan.IndexDef
	entriesDef      *plan.IndexDef
	vecLitArg       *plan.Expr
	origFuncName    string
	partPos         int32
	partType        plan.Type
	pkPos           int32
	pkType          plan.Type
	quantization    string
	lossyEntries    bool
	nThread         int64
	nProbe          int64
	totalLists      int64
	pushdownEnabled bool

	isAutoMode bool
	// Ordinary ORDER BY must retain NULL rows even when session settings
	// choose ANN. Explicit BY RANK opts into the existing candidate semantics.
	preserveSQLNulls bool
}

// shouldUseForceMode determines if force mode (full table scan) should be used
// based on table size and LIMIT value.
//
// Rule: Use force mode when table_rows < LIMIT × 2
//
// Rationale:
//   - For very small datasets, index overhead (metadata reading, distance calculation)
//     exceeds the benefit of using an index
//   - Full table scan is faster and guarantees 100% recall
//   - Does not rely on filter selectivity estimation (which may be inaccurate)
//
// Returns true if force mode should be used, false otherwise.
func (builder *QueryBuilder) shouldUseForceMode(vecCtx *vectorSortContext) bool {
	scanNode := vecCtx.scanNode
	stats := scanNode.Stats

	// Get table row count and selectivity from statistics
	var tableCnt float64
	var selectivity float64 = 1.0

	if stats != nil {
		tableCnt = stats.TableCnt
		if stats.Selectivity > 0 && stats.Selectivity < 1 {
			selectivity = stats.Selectivity
		}
	}

	// If no statistics available, conservatively use post mode
	if tableCnt <= 0 {
		return false
	}

	// Get LIMIT value
	limitExpr := vecCtx.limit
	if limitExpr == nil {
		return false
	}

	limitConst := limitExpr.GetLit()
	if limitConst == nil {
		return false
	}

	limitVal := float64(limitConst.GetU64Val())
	if limitVal <= 0 {
		return false
	}

	// Rule: Estimated rows after filtering < LIMIT × 2
	// For small result sets, brute force (force mode) is more reliable and often faster
	estimatedRows := tableCnt * selectivity
	threshold := limitVal * 2.0

	if tableCnt < threshold || estimatedRows < threshold {
		logutil.Debugf(
			"Auto mode: small dataset or high selectivity detected, table_rows=%.0f, selectivity=%.4f, estimated_rows=%.0f, limit=%.0f, threshold=%.0f",
			tableCnt, selectivity, estimatedRows, limitVal, threshold,
		)
		return true
	}

	return false
}

// resolveVectorSearchMode resolves the vector search mode based on user input and configuration.
// Returns:
//   - mode: The actual mode to use ("pre", "post", or "force")
//   - isAutoMode: Whether auto mode is enabled
//   - shouldDisableIndex: Whether vector index should be disabled
func (builder *QueryBuilder) resolveVectorSearchMode(
	vecCtx *vectorSortContext,
	enableVectorPrefilterByDefault bool,
	enableVectorAutoModeByDefault bool,
) (mode string, isAutoMode bool, shouldDisableIndex bool) {

	// 1. Parse user-specified mode
	var userMode string
	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode != "" {
		userMode = vecCtx.rankOption.Mode
	}

	// 2. Handle force mode: disable vector index
	if userMode == "force" {
		return "force", false, true
	}

	// 3. Handle auto mode
	if userMode == "auto" || (userMode == "" && enableVectorAutoModeByDefault) {
		isAutoMode = true

		// Check if this is a very small dataset.
		if builder.shouldUseForceMode(vecCtx) {
			logutil.Debugf("Auto mode: small dataset, selected 'force'")
			return "force", isAutoMode, true
		}

		// Default to post mode for normal cases
		logutil.Debugf("Auto mode: normal case, selected 'post'")
		mode = "post"
		return mode, isAutoMode, false
	}

	// 4. Handle explicitly specified pre/post mode
	if userMode == "pre" || ivfIterativeMode(userMode) {
		return "pre", false, false
	}
	if userMode == "post" {
		return userMode, false, false
	}

	// 5. No mode specified: use default behavior
	if enableVectorPrefilterByDefault {
		mode = "pre"
	} else {
		mode = "post"
	}

	return mode, false, false
}

func (builder *QueryBuilder) calculateAdaptiveNprobe(baseNprobe int64, stats *plan.Stats, totalLists int64) int64 {
	// 1. If no statistics or invalid selectivity, keep as is
	if stats == nil || stats.Selectivity <= 0 || stats.Selectivity >= 1 {
		return baseNprobe
	}

	// 2. Calculate compensation factor (square root smoothing)
	// Square root is used to prevent nprobe from growing too fast and causing excessive overhead
	compensation := math.Sqrt(1.0 / stats.Selectivity)

	// 3. Calculate adaptive nprobe
	adaptiveNprobe := int64(math.Ceil(float64(baseNprobe) * compensation))

	// 4. Boundary handling: not less than base value, not more than total lists
	adaptiveNprobe = max(adaptiveNprobe, baseNprobe)
	adaptiveNprobe = min(adaptiveNprobe, totalLists)

	return adaptiveNprobe
}

func buildIvfSearchColDefs(includeColumns []string, originalTableDef *plan.TableDef) []*plan.ColDef {
	colDefs := DeepCopyColDefList(ivfflatplan.IVFFLATScanColDefs)
	if len(includeColumns) == 0 || originalTableDef == nil {
		return colDefs
	}

	for _, colName := range includeColumns {
		colIdx, ok := originalTableDef.Name2ColIndex[colName]
		if !ok {
			continue
		}
		srcCol := originalTableDef.Cols[colIdx]
		colDefs = append(colDefs, &plan.ColDef{
			Name: catalog.SystemSI_IVFFLAT_IncludeColPrefix + colName,
			Typ:  srcCol.Typ,
		})
	}

	return colDefs
}

func buildIvfChildProjectionMap(childNode *plan.Node) map[[2]int32]*plan.Expr {
	if childNode == nil || len(childNode.BindingTags) == 0 {
		return nil
	}

	childMap := make(map[[2]int32]*plan.Expr, len(childNode.ProjectList))
	for i, expr := range childNode.ProjectList {
		childMap[[2]int32{childNode.BindingTags[0], int32(i)}] = DeepCopyExpr(expr)
	}
	return childMap
}

// ivfIndexOnlyBoundary picks the projection that bounds which base-table columns can
// still be read after the rewrite, and the child whose tags its expressions resolve
// through. An index-only scan drops the base scan entirely, so anything outside this
// boundary would fail column remap ("Missing Column: t.v") at build time.
//
//   - project-anchored (`select ... from (order by dist limit k)`): the boundary is the
//     PROJECT above the Top-K, resolved through the Top-K's child project.
//   - sort-anchored (#25967 outer ORDER BY, #25974 join input): there is no project above
//     the Top-K — consumers live further up and reference the sort's output. That output
//     IS the Top-K's child project, so the child bounds them: a consumer can only read a
//     column the derived table exposes. Its expressions are already in scan terms, so
//     they resolve through no child map.
//   - neither (the ORDER BY expression is the distance call itself, so the sort sits
//     straight on the scan): nothing narrows the scan's columns, so decline.
func ivfIndexOnlyBoundary(projNode, childNode *plan.Node) (boundaryProj, boundaryChild *plan.Node) {
	if projNode != nil {
		return projNode, childNode
	}
	if childNode != nil && childNode.NodeType == plan.Node_PROJECT {
		return childNode, nil
	}
	return nil, nil
}

func collectRequiredColumns(
	projNode, childNode, scanNode *plan.Node,
	orderExpr *plan.Expr,
	partPos int32,
	origFuncName string,
	vecLitArg *plan.Expr,
) map[string]struct{} {
	required := make(map[string]struct{})
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return required
	}

	scanTag := scanNode.BindingTags[0]
	childMap := buildIvfChildProjectionMap(childNode)

	if projNode != nil {
		for _, expr := range projNode.ProjectList {
			resolved := replaceColumnsForExpr(DeepCopyExpr(expr), childMap)
			collectScanColumnsFromExpr(resolved, scanTag, partPos, origFuncName, vecLitArg, scanNode.TableDef, required)
		}
	}

	if orderExpr != nil {
		resolved := replaceColumnsForExpr(DeepCopyExpr(orderExpr), childMap)
		collectScanColumnsFromExpr(resolved, scanTag, partPos, origFuncName, vecLitArg, scanNode.TableDef, required)
	}

	for _, expr := range scanNode.FilterList {
		collectScanColumnsFromExpr(DeepCopyExpr(expr), scanTag, partPos, origFuncName, vecLitArg, scanNode.TableDef, required)
	}

	return required
}

func collectProjectedColumns(
	projNode, childNode, scanNode *plan.Node,
	partPos int32,
	origFuncName string,
	vecLitArg *plan.Expr,
) map[string]struct{} {
	projected := make(map[string]struct{})
	if projNode == nil || scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return projected
	}

	scanTag := scanNode.BindingTags[0]
	childMap := buildIvfChildProjectionMap(childNode)
	for _, expr := range projNode.ProjectList {
		resolved := replaceColumnsForExpr(DeepCopyExpr(expr), childMap)
		collectScanColumnsFromExpr(resolved, scanTag, partPos, origFuncName, vecLitArg, scanNode.TableDef, projected)
	}
	return projected
}

// removeIvfCandidateImpliedNotNullFilter removes only a direct IS NOT NULL
// predicate on the indexed vector column. A synchronous IVF scan never emits
// a candidate for a NULL vector, so candidate membership already proves this
// predicate. More complex expressions remain residual filters.
func removeIvfCandidateImpliedNotNullFilter(
	filters []*plan.Expr,
	scanTag, partPos int32,
) (remaining, removed []*plan.Expr) {
	remaining = make([]*plan.Expr, 0, len(filters))
	for _, filter := range filters {
		if filter == nil {
			remaining = append(remaining, filter)
			continue
		}
		fn := filter.GetF()
		if fn != nil && fn.Func != nil && len(fn.Args) == 1 &&
			(fn.Func.ObjName == "isnotnull" || fn.Func.ObjName == "is_not_null") &&
			exprIsCol(fn.Args[0], scanTag, partPos) {
			removed = append(removed, filter)
			continue
		}
		remaining = append(remaining, filter)
	}
	return remaining, removed
}

func (builder *QueryBuilder) buildIvfNullCandidateScan(scan *plan.Node, partPos int32, limit, runtimeQuery *plan.Expr) (*plan.Node, error) {
	// Inherit the source table and snapshot, but never its ANN row-lookup
	// narrowing. A row filter proves membership, and its block-filter copy
	// skips persisted objects and blocks with no NULL values.
	nullScan := DeepCopyNode(scan)
	builder.rebindScanNode(nullScan)
	col := nullScan.TableDef.Cols[partPos]
	ref := GetColExpr(col.Typ, nullScan.BindingTags[0], partPos)
	ref.GetCol().Name = col.Name
	predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{ref})
	if err != nil {
		return nil, err
	}
	if runtimeQuery != nil {
		// Bind this at execution, not preparation. A NULL search vector
		// makes every qualifying row's distance NULL; IVF emits none.
		payload := DeepCopyExpr(runtimeQuery)
		payload.Typ.NotNullable = false // Its vector type was copied from the indexed column.
		queryNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{payload})
		if err != nil {
			return nil, err
		}
		if scanColumnProvenNonNull(scan, partPos) {
			predicate = queryNull
		} else {
			predicate, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{queryNull, predicate})
			if err != nil {
				return nil, err
			}
		}
	}
	nullScan.FilterList = append([]*plan.Expr{predicate}, nullScan.FilterList...)
	if builder.optimizerHints == nil || builder.optimizerHints.blockFilter != 2 {
		blockPredicate := DeepCopyExpr(predicate)
		blockPredicate.CandidateFilter = true // Retain the independent metadata filter at stats recalculation.
		nullScan.BlockFilterList = append([]*plan.Expr{blockPredicate}, nullScan.BlockFilterList...)
	}
	nullScan.Limit, nullScan.Offset = DeepCopyExpr(limit), nil
	nullScan.NarrowScan = false
	return nullScan, nil
}

const ivfNullCandidateUnionOption = "ivfflat_null_candidates"

// appendIvfNullCandidateUnion adds a disjoint set of eligible base rows to
// the IVF candidates. All NULL scores tie; LIMIT+OFFSET rows
// suffice regardless of NULL ordering. Only the outer sort owns pagination.
func (builder *QueryBuilder) appendIvfNullCandidateUnion(
	ctx *BindContext, annRoot int32, indexScan, nullScan *plan.Node, pkPos int32, includeColumns []string,
) (int32, int32) {
	nullID := builder.appendNode(nullScan, ctx)
	cols := indexScan.TableDef.Cols
	left, right, output := make([]*plan.Expr, len(cols)), make([]*plan.Expr, len(cols)), make([]*plan.Expr, len(cols))
	leftTag, rightTag, outputTag := builder.genNewBindTag(), builder.genNewBindTag(), builder.genNewBindTag()
	for i, col := range cols {
		pos := int32(i)
		left[i] = GetColExpr(col.Typ, indexScan.BindingTags[0], pos)
		output[i] = GetColExpr(col.Typ, leftTag, pos)
	}
	right[0] = GetColExpr(cols[0].Typ, nullScan.BindingTags[0], pkPos)
	scoreType := cols[1].Typ
	scoreType.NotNullable = false
	right[1] = &plan.Expr{Typ: scoreType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	for i, name := range includeColumns {
		pos := nullScan.TableDef.Name2ColIndex[name]
		right[2+i] = GetColExpr(cols[2+i].Typ, nullScan.BindingTags[0], pos)
	}
	annID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{annRoot}, BindingTags: []int32{leftTag}, ProjectList: left,
	}, ctx)
	nullID = builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{nullID}, BindingTags: []int32{rightTag}, ProjectList: right,
	}, ctx)
	builder.addNameByColRef(outputTag, indexScan.TableDef)
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_UNION_ALL, Children: []int32{annID, nullID}, BindingTags: []int32{outputTag}, ProjectList: output,
		ExtraOptions: ivfNullCandidateUnionOption,
	}, ctx), outputTag
}

// resultColumnSourceFromIvfNullCandidateUnion follows the exact base scan
// projection. Both sides source non-score columns from the same table and
// score has no storage-column lineage. Ordinary SQL unions do not promise
// either property, so they must not inherit this metadata rule.
func resultColumnSourceFromIvfNullCandidateUnion(query *plan.Query, node *plan.Node, ref *plan.ColRef, visited map[int32]bool) *resultColumnSource {
	if len(node.Children) != 2 {
		return nil
	}
	return findResultColumnSourceAtNode(query, node.Children[1], ref, visited, true)
}

func collectScanColumnsFromExpr(expr *plan.Expr, scanTag, partPos int32, origFuncName string, vecLitArg *plan.Expr, tableDef *plan.TableDef, out map[string]struct{}) {
	if expr == nil || tableDef == nil {
		return
	}

	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if colName, ok := vectorIndexColumnNameFromTableDef(impl.Col, tableDef, scanTag); ok {
			out[colName] = struct{}{}
		}
	case *plan.Expr_F:
		// Only a distance that will actually be rewritten to the table function's score column
		// (same metric func + same query vector as the index/ORDER BY key) can be served without the
		// base scan's vector column. A distance on a DIFFERENT vector or a different metric still needs
		// the base column, so recurse to collect it — otherwise the base scan is wrongly dropped and
		// column remap fails ("Missing Column: t.v"). Mirrors replaceDistFnInExpr's match. (#26961)
		if isVectorDistanceExpr(expr, scanTag, partPos) && impl.F.Func.ObjName == origFuncName &&
			sameQueryPayload(impl.F, scanTag, partPos, vecLitArg) {
			return
		}
		for _, arg := range impl.F.Args {
			collectScanColumnsFromExpr(arg, scanTag, partPos, origFuncName, vecLitArg, tableDef, out)
		}
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			collectScanColumnsFromExpr(sub, scanTag, partPos, origFuncName, vecLitArg, tableDef, out)
		}
	}
}

func canDoIndexOnlyScan(requiredCols map[string]struct{}, tableDef *plan.TableDef, includeColumns []string) bool {
	if tableDef == nil || tableDef.Pkey == nil {
		return false
	}

	covered := buildVectorIndexCoveredColumns(tableDef, includeColumns)
	for col := range requiredCols {
		if _, ok := covered[col]; !ok {
			return false
		}
	}
	return true
}

func buildIvfScanToTableFuncMap(tableFuncTag int32, tableFuncIncludeColumns []string, scanNode *plan.Node) map[[2]int32]*plan.Expr {
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return nil
	}

	scanTag := scanNode.BindingTags[0]
	projMap := make(map[[2]int32]*plan.Expr, len(tableFuncIncludeColumns)+1)
	if scanNode.TableDef.Pkey != nil && len(scanNode.TableDef.Pkey.Names) == 1 {
		pkPos := scanNode.TableDef.Name2ColIndex[scanNode.TableDef.Pkey.PkeyColName]
		projMap[[2]int32{scanTag, pkPos}] = &plan.Expr{
			Typ: scanNode.TableDef.Cols[pkPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tableFuncTag,
					ColPos: 0,
					Name:   "pkid",
				},
			},
		}
	}

	for i, colName := range tableFuncIncludeColumns {
		colPos, ok := scanNode.TableDef.Name2ColIndex[colName]
		if !ok {
			continue
		}
		projMap[[2]int32{scanTag, colPos}] = &plan.Expr{
			Typ: scanNode.TableDef.Cols[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tableFuncTag,
					ColPos: int32(2 + i),
					Name:   catalog.SystemSI_IVFFLAT_IncludeColPrefix + colName,
				},
			},
		}
	}
	return projMap
}

func (builder *QueryBuilder) prepareIvfIndexContext(vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex) (*ivfIndexContext, error) {
	if vecCtx == nil || multiTableIndex == nil {
		return nil, nil
	}
	if vecCtx.distFnExpr == nil {
		return nil, nil
	}

	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "force" {
		return nil, nil
	}

	rewriteAllowed, err := builder.validateVectorIndexSortRewrite(vecCtx)
	if err != nil || !rewriteAllowed {
		return nil, err
	}

	// Check if vector pre-filter pushdown should be enabled by default
	// This session variable changes the default vector search behavior
	var enableVectorPrefilterByDefault bool
	if val, err := builder.compCtx.ResolveVariable("enable_vector_prefilter_by_default", true, false); err == nil && val != nil {
		if v, ok := val.(int8); ok && v == 1 {
			enableVectorPrefilterByDefault = true
		}
	}

	var enableVectorAutoModeByDefault bool
	if val, err := builder.compCtx.ResolveVariable("enable_vector_auto_mode_by_default", true, false); err == nil && val != nil {
		if v, ok := val.(int8); ok && v == 1 {
			enableVectorAutoModeByDefault = true
		}
	}

	// Resolve vector search mode
	mode, isAutoMode, shouldDisableIndex := builder.resolveVectorSearchMode(
		vecCtx,
		enableVectorPrefilterByDefault,
		enableVectorAutoModeByDefault,
	)

	// An AUTO decision that selects the exact path is terminal for this region.
	// Persist FORCE so the legacy statement-output retry owner cannot retry the
	// unchanged AUTO AST forever (including implicit AUTO from session config).
	if shouldDisableIndex {
		if isAutoMode {
			builder.forceAdaptiveVectorRegion(vecCtx)
		}
		return nil, nil
	}

	// Log auto mode activation
	if isAutoMode {
		logutil.Debugf("Vector search auto mode enabled, initial strategy: %s", mode)
	}

	metaDef := multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata]
	idxDef := multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids]
	entriesDef := multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries]
	if metaDef == nil || idxDef == nil || entriesDef == nil {
		return nil, nil
	}

	params, err := decodeVectorIndexAlgoParams(metaDef.IndexAlgoParams)
	if err != nil {
		return nil, nil
	}
	opType, ok := vectorIndexStringParam(params, catalog.IndexAlgoParamOpType)
	if !ok {
		return nil, nil
	}

	// Get total lists for nprobe boundary handling
	var totalLists int64 = -1
	if lists, ok := vectorIndexInt64Param(params, catalog.IndexAlgoParamLists); ok {
		totalLists = lists
	}

	origFuncName := vecCtx.distFnExpr.Func.ObjName
	// An index serves this distance function when its op_type is metric-equivalent to the
	// query's, not only when it is the canonical one — vector_l2_ops and vector_l2sq_ops
	// build the same index and both answer l2_distance / l2_distance_sq (#25966).
	if !metric.OpTypeServesDistFunc(opType, origFuncName) {
		return nil, nil
	}

	if len(idxDef.Parts) == 0 {
		return nil, nil
	}
	keyPart := idxDef.Parts[0]
	partPos := vecCtx.scanNode.TableDef.Name2ColIndex[keyPart]
	var vecLitArg *plan.Expr
	var found bool
	if vecCtx.vecArgExpr != nil {
		_, vecLitArg, found = builder.getArgsFromDistFnForJoin(
			vecCtx.distFnExpr,
			partPos,
			vecCtx.scanNode.BindingTags[0],
		)
	} else {
		_, vecLitArg, found = builder.getArgsFromDistFn(vecCtx.distFnExpr, partPos, nodeBindingTag(vecCtx.scanNode))
	}
	if !found {
		return nil, nil
	}
	// Without BY RANK this is SQL ordering: a NULL query vector makes
	// every distance NULL, including the distances of non-NULL stored vectors.
	if vecCtx.rankOption == nil && vecLitArg.GetLit().GetIsnull() {
		return nil, nil
	}

	nThread, err := builder.resolveInt64Variable("ivf_threads_search", 0)
	if err != nil {
		return nil, err
	}

	nProbe := int64(5)
	if nProbeIf, err := builder.compCtx.ResolveVariable("probe_limit", true, false); err != nil {
		return nil, err
	} else if nProbeIf != nil {
		val, ok := nProbeIf.(int64)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("ResolveVariable: probe_limit is not int64")
		}
		nProbe = val
	}
	if vecCtx.rankOption != nil && vecCtx.rankOption.Nprobe > 0 {
		nProbe = int64(vecCtx.rankOption.Nprobe)
	}

	// Dynamically amplify nprobe for auto mode, from the BY RANK nprobe when given,
	// else from probe_limit.
	// Only applied if mode is "post" (pushdown disabled) and totalLists is available.
	if isAutoMode && mode == "post" && totalLists > 0 {
		oldNProbe := nProbe
		nProbe = builder.calculateAdaptiveNprobe(
			nProbe,
			vecCtx.scanNode.Stats,
			totalLists,
		)
		if nProbe != oldNProbe {
			logutil.Debugf("Auto mode: adjusted nprobe from %d to %d (selectivity: %.4f)",
				oldNProbe, nProbe, vecCtx.scanNode.Stats.Selectivity)
		}
	}

	pkPos := vecCtx.scanNode.TableDef.Name2ColIndex[vecCtx.scanNode.TableDef.Pkey.PkeyColName]
	pkType := vecCtx.scanNode.TableDef.Cols[pkPos].Typ
	partType := vecCtx.scanNode.TableDef.Cols[partPos].Typ
	quantization, _ := vectorIndexStringParam(params, catalog.Quantization)
	entryType, quantized := quantizer.ToVectorType(quantization)
	lossyEntries := quantized && (entryType != types.T(partType.Id) ||
		entryType == types.T_array_int8 || entryType == types.T_array_uint8)

	return &ivfIndexContext{
		vecCtx:          vecCtx,
		metaDef:         metaDef,
		idxDef:          idxDef,
		entriesDef:      entriesDef,
		vecLitArg:       vecLitArg,
		origFuncName:    origFuncName,
		partPos:         partPos,
		partType:        partType,
		pkPos:           pkPos,
		pkType:          pkType,
		quantization:    quantization,
		lossyEntries:    lossyEntries,
		nThread:         nThread,
		nProbe:          nProbe,
		totalLists:      totalLists,
		pushdownEnabled: (mode == "pre"),

		// Auto mode fields.
		isAutoMode:       isAutoMode,
		preserveSQLNulls: vecCtx.rankOption == nil,
	}, nil
}

func (builder *QueryBuilder) applyIndicesForSortUsingIvfflat(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyIndicesForSortUsingIvfflatWithContext(nodeID, vecCtx, multiTableIndex, colRefCnt, idxColMap, nil)
}

func (builder *QueryBuilder) applyIndicesForSortUsingIvfflatWithContext(
	nodeID int32,
	vecCtx *vectorSortContext,
	multiTableIndex *MultiTableIndex,
	colRefCnt map[[2]int32]int,
	idxColMap map[[2]int32]*plan.Expr,
	prepared *ivfIndexContext,
) (int32, error) {
	if !hasCompleteVectorPagination(vecCtx) || vecCtx.sortNode == nil || vecCtx.scanNode == nil {
		return nodeID, nil
	}

	ctx := builder.ctxByNode[nodeID]
	projNode := vecCtx.projNode
	sortNode := vecCtx.sortNode
	scanNode := vecCtx.scanNode
	childNode := vecCtx.childNode
	orderExpr := vecCtx.orderExpr
	limit := vecCtx.limit

	// AUTO regions that already select an exact scan must stop advertising AUTO
	// to the legacy statement-output retry owner. Replay-unsafe expressions must
	// likewise execute exactly once; discarded candidate batches cannot roll back
	// sequence allocations or other volatile evaluation.
	if vectorRankMode(vecCtx) == "auto" &&
		(builder.shouldUseForceMode(vecCtx) || !builder.adaptiveVectorReplaySafe(nodeID)) {
		builder.forceAdaptiveVectorRegion(vecCtx)
		return nodeID, nil
	}

	ivfCtx := prepared
	if ivfCtx == nil {
		var err error
		ivfCtx, err = builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
		if err != nil || ivfCtx == nil {
			return nodeID, err
		}
	}
	// A sequence or volatile filter cannot run in both PRE scans: leave the query
	// to the exact sort.
	ordinaryFilter := ivfCtx.preserveSQLNulls && len(scanNode.FilterList) > 0
	if (ivfCtx.pushdownEnabled || vecCtx.hasMembership || ordinaryFilter) && !builder.vectorPreFilterReplaySafe(vecCtx) {
		return nodeID, nil
	}
	// The vector scan truncates its candidate stream before any residual
	// table-scan predicate can run.  If an indexed distance predicate remains
	// after range extraction, keeping the rewrite would silently discard
	// qualifying rows outside that candidate prefix.  Apply this fail-closed
	// check to both exact and lossy index entries: lossy scores cannot prove
	// exact SQL distance predicates safe after truncation.  Extract from a
	// private copy because getDistRangeFromFilters compacts its input slice in
	// place; AUTO must make this decision before it builds adaptive branches.
	needsNullCandidates := false
	asyncIndex, err := catalog.IndexParamAsync(ivfCtx.metaDef.IndexAlgoParams)
	if err != nil {
		return nodeID, err
	}
	includeColumns, err := getVectorIndexIncludedColumns(multiTableIndex)
	if err != nil {
		return nodeID, err
	}
	var runtimeQuery *plan.Expr
	if ivfCtx.preserveSQLNulls && vecCtx.vecArgExpr == nil && ivfCtx.vecLitArg.GetLit() == nil {
		if ContainsVolatileFunction(ivfCtx.vecLitArg) || ContainsSequenceFunction(ivfCtx.vecLitArg) {
			return nodeID, nil // A side-effecting query must not be evaluated in two branches.
		}
		runtimeQuery = ivfCtx.vecLitArg
	}
	if len(scanNode.BindingTags) > 0 {
		filterCopy := DeepCopyExprList(scanNode.FilterList)
		remaining := filterCopy
		var distRange *plan.DistRange
		if !ivfCtx.lossyEntries {
			remaining, distRange = builder.getDistRangeFromFilters(
				filterCopy, ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg,
				scanNode.BindingTags[0])
		}
		if filtersContainIndexedDistanceExpr(
			remaining, scanNode.BindingTags[0], ivfCtx.partPos,
			ivfCtx.origFuncName, ivfCtx.vecLitArg,
		) {
			if ivfCtx.isAutoMode && prepared == nil {
				builder.forceAdaptiveVectorRegion(vecCtx)
			}
			return nodeID, nil
		}
		// The scalar selector invokes ANN once, with its one bound vector.
		// An APPLY cannot demand the business PK domain from the reader.
		// If a residual would reject rows after Top-K, keep the original
		// scalar relation (including its cardinality and NULL semantics).
		if ordinaryFilter && vecCtx.vecArgExpr != nil && vecCtx.providerNodeID >= 0 &&
			builder.qry.Nodes[vecCtx.providerNodeID].NodeType == plan.Node_VECTOR_QUERY_SOURCE {
			_, residual := splitFiltersByVectorIndexCoverage(remaining, scanNode, includeColumns, ivfCtx.partPos)
			if !asyncIndex {
				residual, _ = removeIvfCandidateImpliedNotNullFilter(residual, scanNode.BindingTags[0], ivfCtx.partPos)
			}
			if len(residual) > 0 {
				return builder.ivfExactFallback(nodeID, ivfCtx, asyncIndex)
			}
		}
		// An extracted comparison range already rejects NULL distances.
		needsNullCandidates = ivfCtx.preserveSQLNulls && distRange == nil &&
			(runtimeQuery != nil || !scanColumnProvenNonNull(scanNode, ivfCtx.partPos))
	}
	// A scalar selector enters its ANN branch only after it binds exactly one
	// non-NULL vector. Other providers may produce no row; a base NULL scan
	// outside their APPLY would invent rows in that case.
	ungatedProvider := vecCtx.vecArgExpr != nil && (vecCtx.providerNodeID < 0 ||
		builder.qry.Nodes[vecCtx.providerNodeID].NodeType != plan.Node_VECTOR_QUERY_SOURCE)
	// For a non-null source vector the branches are disjoint even with index
	// lag: the extra branch runs only for a NULL query, when ANN emits nothing.
	// A nullable async source needs more care: an old entry can still refer
	// to a row whose vector is now NULL. Normally keep the exact sort here.
	// An index allowed to ignore invalid vectors must not score those vectors
	// in a full-table sort. Restrict its ranked domain to current non-NULL PKs
	// before Top-K; the complementary scan keeps the eligible SQL NULL rows.
	asyncNeedsDomain := asyncIndex && needsNullCandidates && !scanColumnProvenNonNull(scanNode, ivfCtx.partPos)
	if asyncNeedsDomain {
		badLimit, err := catalog.IndexParamMaxBadRecords(ivfCtx.metaDef.IndexAlgoParams)
		if err != nil {
			return nodeID, err
		}
		if badLimit == 0 || vecCtx.vecArgExpr != nil {
			if ivfCtx.isAutoMode && prepared == nil {
				builder.forceAdaptiveVectorRegion(vecCtx)
			}
			if badLimit > 0 && !ungatedProvider && vecCtx.vecArgExpr != nil {
				return builder.ivfExactFallback(nodeID, ivfCtx, asyncIndex)
			}
			return nodeID, nil
		}
	}
	if needsNullCandidates && (vecCtx.hasMembership || ungatedProvider ||
		!builder.vectorPreFilterReplaySafe(vecCtx)) {
		// Only combine disjoint, snapshot-consistent inputs with complete row
		// eligibility. Keep the exact plan for shapes without that guarantee.
		if ivfCtx.isAutoMode && prepared == nil {
			builder.forceAdaptiveVectorRegion(vecCtx)
		}
		if vecCtx.hasMembership && runtimeQuery != nil {
			return builder.ivfExactFallback(nodeID, ivfCtx, asyncIndex)
		}
		return nodeID, nil
	}
	if ivfCtx.isAutoMode && prepared == nil {
		return builder.buildAdaptiveIvfTop(nodeID, vecCtx, multiTableIndex, colRefCnt, idxColMap, ivfCtx)
	}
	var nullScan *plan.Node
	if needsNullCandidates {
		// Capture the semantic filters before the index rewrite distributes them
		// among candidate generation, the PRE domain, and the row lookup.
		nullScan, err = builder.buildIvfNullCandidateScan(scanNode, ivfCtx.partPos, limit, runtimeQuery)
		if err != nil {
			return nodeID, err
		}
	}

	// Persist the inferred auto mode back to the plan nodes so downstream
	// adaptive-vector-search checks see the same mode consistently.
	if ivfCtx.isAutoMode && (vecCtx.rankOption == nil || vecCtx.rankOption.Mode == "") {
		if vecCtx.rankOption == nil {
			vecCtx.rankOption = &plan.RankOption{}
		}
		vecCtx.rankOption.Mode = "auto"

		// Sync back to nodes
		if sortNode.RankOption == nil {
			sortNode.RankOption = vecCtx.rankOption
		}
		if scanNode.RankOption == nil {
			scanNode.RankOption = vecCtx.rankOption
		}
		if projNode != nil && projNode.RankOption == nil {
			projNode.RankOption = vecCtx.rankOption
		}
	}

	// Lossy entries can round or clip distinct source distances to the same
	// score. Keep their distance predicates on the source scan; encoded scores
	// still order bounded ANN candidates, but cannot decide exact SQL predicates.
	newFilterList := scanNode.FilterList
	var distRange *plan.DistRange
	if !ivfCtx.lossyEntries {
		newFilterList, distRange = builder.getDistRangeFromFilters(
			newFilterList, ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg,
			scanNode.BindingTags[0])
	}
	// An explicit POST query normally keeps its approximate, single-round
	// behavior. When its predicate is covered by an INCLUDE column, however,
	// an empty first-round page is ambiguous: the matching row may be in a
	// later centroid. Build a subtree-local exact fallback for that narrow
	// case. The prepared context prevents the POST candidate from recursively
	// rebuilding the fallback while it is being materialized.
	coveredFilters, _ := splitFiltersByVectorIndexCoverage(
		newFilterList, scanNode, includeColumns, ivfCtx.partPos)
	if prepared == nil && len(includeColumns) > 0 && vecCtx.rankOption != nil &&
		vecCtx.rankOption.Mode == "post" && len(coveredFilters) > 0 &&
		hasVectorIndexIncludedColumnFilter(coveredFilters, scanNode, includeColumns) &&
		builder.adaptiveVectorTopSupported(nodeID, vecCtx, true) {
		return builder.buildAdaptiveIvfTopWithPolicy(
			nodeID, vecCtx, multiTableIndex, colRefCnt, idxColMap, ivfCtx, true)
	}
	includeAwareColumns := includeColumns
	// The local POST candidate is annotated as explicit POST to prevent nested
	// adaptive construction, but it still owns the AUTO resolution semantics.
	// Preserve AUTO's include-aware index-only eligibility from the prepared
	// context. A user-written explicit POST keeps its historical behavior; every
	// other mode evaluates filters on INCLUDE columns in the index search.
	preserveAutoInclude := prepared != nil && ivfCtx.isAutoMode
	if vecCtx.rankOption != nil && !preserveAutoInclude {
		switch vecCtx.rankOption.Mode {
		case "", "pre", "iterative", "auto":
		default:
			includeAwareColumns = nil
		}
	}
	// Both maps exist only to decide (and populate) an index-only scan, which needs a
	// projection that bounds every column a consumer can still read. Resolve that
	// boundary once; a nil boundary means "unknown", and index-only stays off.
	boundaryProj, boundaryChild := ivfIndexOnlyBoundary(projNode, childNode)
	var requiredCols, projectedCols map[string]struct{}
	if boundaryProj != nil {
		requiredCols = collectRequiredColumns(boundaryProj, boundaryChild, scanNode, orderExpr, ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg)
		projectedCols = collectProjectedColumns(boundaryProj, boundaryChild, scanNode, ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg)
	}
	coveragePushdown, _ := splitFiltersByVectorIndexCoverage(newFilterList, scanNode, includeAwareColumns, ivfCtx.partPos)
	typedPushdownFilters := coveragePushdown
	remainingFilters := make([]*plan.Expr, 0, len(newFilterList)-len(typedPushdownFilters))
	pushdownSet := make(map[*plan.Expr]struct{}, len(typedPushdownFilters))
	for _, expr := range typedPushdownFilters {
		pushdownSet[expr] = struct{}{}
	}
	for _, expr := range newFilterList {
		if _, ok := pushdownSet[expr]; ok {
			continue
		}
		remainingFilters = append(remainingFilters, expr)
	}
	usePreFilter := ivfCtx.pushdownEnabled
	if !asyncIndex && !usePreFilter {
		var removedFilters []*plan.Expr
		remainingFilters, removedFilters = removeIvfCandidateImpliedNotNullFilter(
			remainingFilters, scanNode.BindingTags[0], ivfCtx.partPos)
		// colRefCnt was computed before index rewrites. Keep it consistent with
		// FilterList so the remapper can prune the wide vector column.
		if colRefCnt != nil && len(removedFilters) > 0 {
			key := [2]int32{scanNode.BindingTags[0], ivfCtx.partPos}
			if count := colRefCnt[key]; count > len(removedFilters) {
				colRefCnt[key] = count - len(removedFilters)
			} else {
				colRefCnt[key] = 0
			}
		}
	}
	canIndexOnly := !vecCtx.hasMembership && boundaryProj != nil &&
		!asyncNeedsDomain && canDoIndexOnlyScan(requiredCols, scanNode.TableDef, includeAwareColumns) && len(remainingFilters) == 0
	// Ordinary WHERE qualifies business rows before ranking. The default
	// single-round POST budget cannot fill the page when its entire prefix
	// fails a residual predicate; bind the eligible PKs to the scan instead.
	if ivfCtx.preserveSQLNulls && !ivfCtx.isAutoMode && vecCtx.vecArgExpr == nil && len(remainingFilters) > 0 {
		usePreFilter = true
	}
	tableFuncIncludeColumns := make([]string, 0, len(includeAwareColumns))
	if canIndexOnly {
		for _, col := range includeAwareColumns {
			if _, ok := projectedCols[col]; ok {
				tableFuncIncludeColumns = append(tableFuncIncludeColumns, col)
			}
		}
	}

	// vectorSortContext.limit is the semantic outer LIMIT+OFFSET window. Keep it
	// unchanged in the reusable plan; execution binding derives any candidate
	// over-fetch budget after prepared parameters are available.
	outerResultNeedExpr := DeepCopyExpr(limit)
	// Both post mode and membership pre mode can discard vector candidates
	// after the bounded index search. Give either path the same tapered
	// candidate budget while preserving the semantic outer LIMIT.
	postFilterOverFetch := len(remainingFilters) > 0

	// mode=iterative widens in rounds: a search whose filters (if any) all run in the
	// index search continues its cursor (BucketExpandStep); a membership search widens on
	// a reader that holds the whole search (ScanOptions.Iterative).
	rankMode := vectorRankMode(vecCtx)
	iterative := ivfIterativeMode(rankMode)
	bucketExpandStep := uint64(0)
	if iterative && !vecCtx.hasMembership && len(remainingFilters) == 0 {
		bucketExpandStep = uint64(max(ivfCtx.nProbe, 1))
	}
	providerChildren := vectorSearchProviderChildren(vecCtx)
	// Explicit PRE covers a short page when the reader can count qualifying rows
	// itself. An optional membership filter on a correlated probe cannot prove that.
	// A single-list index has no later list to probe.
	expandShortPage := rankMode == "pre" && ivfCtx.totalLists != 1 &&
		(len(newFilterList) > 0 || distRange != nil || vecCtx.hasMembership) &&
		(len(remainingFilters) == 0 || len(providerChildren) == 0 || vecCtx.hasMembership)
	typedPreFilters := rebindIvfPreFilters(typedPushdownFilters, scanNode, includeColumns)
	algoOptions, err := ivfflatplan.EncodeScanOptions(ivfflatplan.ScanOptions{
		InitialProbeCount: uint32(ivfCtx.nProbe),
		BucketExpandStep:  uint32(bucketExpandStep),
		Iterative:         iterative,
		ExpandShortPage:   expandShortPage,
		ThreadsSearch:     ivfCtx.nThread,
	})
	if err != nil {
		return 0, err
	}
	// Build an optimizer-visible vector-index access path.  The hidden table
	// references are resolved by name on the execution CN in the same txn; no
	// generated SQL or nested plan is needed.
	tableFuncTag := builder.genNewBindTag()
	tableFuncNode := &plan.Node{
		NodeType: plan.Node_INDEX_SEARCH_SCAN,
		// Async index payload may be committed locally before every CN has
		// replayed the corresponding object metadata. Keep search on one CN
		// until the async path provides a global visibility watermark.
		// Short-page expansion also needs one reader to count matches across
		// all objects before deciding whether to probe another list.
		Stats:  &plan.Stats{ForceOneCN: asyncIndex || expandShortPage},
		ObjRef: DeepCopyObjectRef(scanNode.ObjRef),
		// Keep the generic node snapshot in sync with the vector-specific
		// specification.  The compiler uses the node-level field to choose the
		// transaction and context for every scan datasource.
		ScanSnapshot: DeepCopySnapshot(scanNode.ScanSnapshot),
		TableDef: &plan.TableDef{
			Name:      scanNode.TableDef.Name,
			TableType: "vector_index_scan",
			Cols:      buildIvfSearchColDefs(tableFuncIncludeColumns, scanNode.TableDef),
		},
		BindingTags: []int32{tableFuncTag},
		Children:    providerChildren,
		IndexSearchScan: &plan.IndexSearchScan{
			SourceTable:         DeepCopyObjectRef(scanNode.ObjRef),
			SourceTableDef:      DeepCopyTableDef(scanNode.TableDef, true),
			ScanSnapshot:        DeepCopySnapshot(scanNode.ScanSnapshot),
			Index:               DeepCopyIndexDef(ivfCtx.metaDef),
			QueryPayload:        DeepCopyExpr(ivfCtx.vecLitArg),
			DistanceFunction:    ivfCtx.origFuncName,
			Direction:           vecCtx.sortDirection,
			DistanceRange:       DeepCopyDistRange(distRange),
			PreFilters:          typedPreFilters,
			IncludedColumns:     append([]string(nil), tableFuncIncludeColumns...),
			AlgoOptions:         algoOptions,
			PostFilterOverFetch: postFilterOverFetch,
			HiddenTables: []*plan.IndexHiddenTableRef{
				{Role: catalog.SystemSI_IVFFLAT_TblType_Metadata, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: ivfCtx.metaDef.IndexTableName}},
				{Role: catalog.SystemSI_IVFFLAT_TblType_Centroids, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: ivfCtx.idxDef.IndexTableName}},
				{Role: catalog.SystemSI_IVFFLAT_TblType_Entries, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: ivfCtx.entriesDef.IndexTableName}},
			},
		},
	}
	setIndexSearchScanKnobs(tableFuncNode.IndexSearchScan, vecCtx)
	tableFuncNodeID := builder.appendNode(tableFuncNode, ctx)

	err = builder.addBinding(tableFuncNodeID, tree.AliasClause{
		Alias: tree.Identifier(fmt.Sprintf("mo_ivf_alias_%d", tableFuncNodeID)),
	}, ctx, "")
	if err != nil {
		return 0, err
	}
	candidateNodeID := tableFuncNodeID
	if len(tableFuncNode.Children) == 1 {
		providerNodeID := tableFuncNode.Children[0]
		tableFuncNode.Children = nil
		candidateNodeID = builder.appendNode(&plan.Node{
			NodeType:  plan.Node_APPLY,
			Children:  []int32{providerNodeID, tableFuncNodeID},
			ApplyType: plan.Node_CROSSAPPLY,
			Stats:     DeepCopyStats(tableFuncNode.Stats),
		}, ctx)
	}

	// change doc_id type to the primary type here
	tableFuncNode.TableDef.Cols[0].Typ = ivfCtx.pkType
	candidateTag := tableFuncTag
	var addNullCandidates func(int32) (int32, int32)
	if nullScan != nil {
		addNullCandidates = func(annRoot int32) (int32, int32) {
			root, tag := builder.appendIvfNullCandidateUnion(ctx, annRoot, tableFuncNode, nullScan,
				ivfCtx.pkPos, tableFuncIncludeColumns)
			candidateTag = tag
			return root, tag
		}
	}

	// Preserve semantic k in the plan for both literal and prepared executions.
	limitExpr := DeepCopyExpr(outerResultNeedExpr)

	tableFuncNode.IndexSearchScan.CandidateLimit = DeepCopyExpr(limitExpr)
	if tableFuncNode.Stats == nil {
		tableFuncNode.Stats = DefaultStats()
	}
	if scanNode.Stats != nil && scanNode.Stats.TableCnt > 0 {
		fraction := 1.0
		if ivfCtx.totalLists > 0 {
			fraction = math.Min(1, float64(max(int64(1), ivfCtx.nProbe))/float64(ivfCtx.totalLists))
		}
		tableFuncNode.Stats.TableCnt = scanNode.Stats.TableCnt
		tableFuncNode.Stats.Cost = math.Max(1, scanNode.Stats.TableCnt*fraction)
		tableFuncNode.Stats.BlockNum = max(int32(1), int32(math.Ceil(float64(scanNode.Stats.BlockNum)*fraction)))
		tableFuncNode.Stats.Rowsize = GetRowSizeFromTableDef(tableFuncNode.TableDef, true)
	}
	if lit := limitExpr.GetLit(); lit != nil && !lit.Isnull {
		if value, ok := lit.Value.(*plan.Literal_U64Val); ok {
			candidateBudget := value.U64Val
			if postFilterOverFetch {
				candidateBudget = overfetch.FilteredPostModeLimit(value.U64Val)
			}
			outcnt := float64(candidateBudget)
			tableFuncNode.Stats.Outcnt = outcnt
			tableFuncNode.Stats.Selectivity = safeSelectivityRatio(outcnt, tableFuncNode.Stats.TableCnt)
		}
	}

	// Determine join structure based on the effective filtering strategy:
	//   no pre-filter: JOIN(scanNode, vectorScan)
	//   pre-filter:    JOIN(scanNode, SEMI(vectorScan, secondScan))
	var joinRootID int32
	// The index stores the original key bits. SQL float equality merges
	// distinct stored rows such as -0 and +0; these joins fetch row identities.
	pkOID := types.T(ivfCtx.pkType.Id)
	// typeswitch:partial IVF's serialized membership codec accepts only FLOAT and DOUBLE probes.
	serializePK := pkOID == types.T_float32 || pkOID == types.T_float64

	pushdownEnabled := asyncNeedsDomain || vecCtx.hasMembership || (usePreFilter && len(remainingFilters) > 0)
	scanNode.FilterList = remainingFilters

	if canIndexOnly {
		joinRootID = candidateNodeID
		if addNullCandidates != nil {
			joinRootID, candidateTag = addNullCandidates(joinRootID)
		}
	} else if pushdownEnabled {
		producerFilters := typedPushdownFilters
		if asyncNeedsDomain {
			ref := GetColExpr(ivfCtx.partType, scanNode.BindingTags[0], ivfCtx.partPos)
			nonNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{ref})
			if err != nil {
				return nodeID, err
			}
			// Only the membership producer gets this filter. The row fetch
			// also consumes the complementary rows, including base NULLs.
			producerFilters = append(producerFilters, nonNull)
		}
		preInput := vectorPreFilterInput{
			ctx:                ctx,
			scanNode:           scanNode,
			producerFilters:    producerFilters,
			colRefCnt:          colRefCnt,
			idxColMap:          idxColMap,
			pkPos:              ivfCtx.pkPos,
			pkType:             ivfCtx.pkType,
			serializePK:        serializePK,
			tableFuncTag:       tableFuncTag,
			tableFuncNodeID:    tableFuncNodeID,
			candidateNodeID:    candidateNodeID,
			wrapCandidateInput: addNullCandidates,
			annotateRequiredDomain: func(tableFuncNode *plan.Node, requiredDomain bool) error {
				if asyncIndex || candidateNodeID != tableFuncNodeID || !requiredDomain ||
					bucketExpandStep != 0 || expandShortPage ||
					!types.T(ivfCtx.pkType.Id).IsInteger() {
					return nil
				}
				work, err := builder.estimateIvfScanWork(scanNode.ObjRef, scanNode.ScanSnapshot,
					ivfCtx.entriesDef.IndexTableName, ivfCtx.totalLists, ivfCtx.nProbe)
				if err != nil {
					return err
				}
				tableFuncNode.IndexSearchScan.ScanWork = work
				return nil
			},
		}
		if !asyncIndex {
			// Only predicates implied by synchronous IVF candidates may be removed.
			preInput.trimProducerFilters = func(filters []*plan.Expr, tag int32) []*plan.Expr {
				trimmed, _ := removeIvfCandidateImpliedNotNullFilter(filters, tag, ivfCtx.partPos)
				return trimmed
			}
		}
		preJoinID, ok, err := builder.buildVectorPreFilterJoin(vecCtx, preInput)
		if err != nil || !ok {
			return nodeID, err
		}
		// The join reads only the candidate rows of the base table; the filter scan
		// copied from it reads the whole table.
		scanNode.NarrowScan = true
		joinRootID = preJoinID
	} else {
		outerScanNodeID := scanNode.NodeId
		outerPkExpr := builder.buildPkExprFromNode(outerScanNodeID, ivfCtx.pkType, scanNode.TableDef.Pkey.PkeyColName)
		if outerPkExpr == nil || outerPkExpr.GetCol() == nil {
			return nodeID, nil
		}
		// The join reads only the candidate rows of the base table.
		scanNode.NarrowScan = true
		if addNullCandidates != nil {
			candidateNodeID, candidateTag = addNullCandidates(candidateNodeID)
		}

		// JOIN( table, ivf )
		outerKey, err := builder.vectorPKIdentity(outerPkExpr, serializePK)
		if err != nil {
			return nodeID, err
		}
		candidateKey, err := builder.vectorPKIdentity(GetColExpr(ivfCtx.pkType, candidateTag, 0), serializePK)
		if err != nil {
			return nodeID, err
		}
		wherePkEqPk, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			outerKey, candidateKey,
		})
		if err != nil {
			return nodeID, err
		}

		joinNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{outerScanNodeID, candidateNodeID},
			JoinType: plan.Node_INNER,
			OnList:   []*Expr{wherePkEqPk},
			// Don't set Limit/Offset on JOIN - they should be applied after SORT
		}, ctx)

		// In non-nested mode, outer join also doesn't add extra project, let optimizer handle column pruning
		joinRootID = joinNodeID
	}

	if !canIndexOnly {
		// Keep residual filters on scanNode so they are applied during table scan.
		scanNode.Limit = nil
		scanNode.Offset = nil
	}

	// Rewrite SELECT-side distance sub-expressions on the base scan's vector column to reference the
	// table function's score column. Without this, a distance WRAPPED by a scalar (CAST/ROUND/
	// arithmetic) or bound to an alias keeps an orphaned ColRef to the base scan's vector column,
	// which the base-scan removal then cannot remap ("cannot find column reference"): issue #26961.
	// It also avoids re-running the distance kernel per scanned row. Shared with cagra/ivfpq (the
	// helper's query-vec literal match is robust to the SELECT-side unfolded cast('[...]')).
	{
		scanTag := scanNode.BindingTags[0]
		scoreColType := tableFuncNode.TableDef.Cols[1].Typ // table function's score column
		replaceProjectDistFnsWithScoreCol(projNode, childNode, scanTag,
			ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg, candidateTag, scoreColType)
		if childNode != nil {
			replaceDistFnExprsWithScoreCol(childNode.ProjectList, scanTag,
				ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg, candidateTag, scoreColType)
		}
	}

	// Create SortBy, still sort directly by table function's score, let remap map ColRef to corresponding output column
	orderByScore := []*OrderBySpec{
		{
			Expr: &plan.Expr{
				Typ: tableFuncNode.TableDef.Cols[1].Typ, // score column
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: candidateTag,
						ColPos: 1, // score column
					},
				},
			},
			Flag: vecCtx.sortDirection,
		},
	}
	resultLimit, resultOffset := vectorResultPagination(vecCtx)

	sortByID := builder.appendNode(&plan.Node{
		NodeType:   plan.Node_SORT,
		Children:   []int32{joinRootID},
		OrderBy:    orderByScore,
		Limit:      resultLimit,
		Offset:     resultOffset,
		RankOption: DeepCopyRankOption(vecCtx.rankOption),
		SpillMem:   builder.sortSpillMem,
	}, ctx)

	// Anchored at the PROJECT above the Top-K, or at the Top-K sort itself when a
	// consumer (outer ORDER BY, join) sits between it and any project. Under an
	// index-only scan the pass-through columns are additionally rewritten to the table
	// function's outputs, since the base scan is gone.
	var scanRemap map[[2]int32]*plan.Expr
	if canIndexOnly {
		scanRemap = buildIvfScanToTableFuncMap(candidateTag, tableFuncIncludeColumns, scanNode)
	}
	remap := vectorRemapForChildProject(childNode, orderExpr, orderByScore[0].Expr, scanRemap)
	return builder.spliceVectorRewrite(vecCtx, nodeID, sortByID, remap, idxColMap), nil
}

// ivfIterativeMode reports whether mode selects the widening pre-filter search.
func ivfIterativeMode(mode string) bool {
	return mode == "iterative"
}

func vectorRankMode(vecCtx *vectorSortContext) string {
	if vecCtx == nil || vecCtx.rankOption == nil {
		return ""
	}
	return vecCtx.rankOption.Mode
}

const ivfGuardedExactFilter = "ivf_guarded_exact_filter"

// Preserve the tolerant ANN domain when a recognized IVF rewrite has to fall
// back for eligibility or NULL ordering. Skip a current unindexable row only
// if it also overflows the SQL score. A finite score must still participate.
// A sort that was never eligible for an IVF rewrite must use its original
// relational distance expression and report its errors unchanged.
func (builder *QueryBuilder) ivfExactFallback(nodeID int32, ivf *ivfIndexContext, async bool) (int32, error) {
	if !async || !ivf.preserveSQLNulls {
		return nodeID, nil
	}
	budget, err := catalog.IndexParamMaxBadRecords(ivf.metaDef.IndexAlgoParams)
	if err != nil || budget == 0 {
		return nodeID, err
	}
	vc := ivf.vecCtx
	join, childProj := builder.resolveJoinNodeForVectorSort(vc.sortNode)
	if join == nil {
		return nodeID, nil
	}
	ctx := builder.ctxByNode[nodeID]
	root, minBound, maxBound, err := builder.attachIvfFallbackBounds(ctx, join.NodeId, vc.scanNode, ivf.metaDef, ivf.quantization)
	if err != nil {
		return nodeID, err
	}
	c := exprChain{ctx: builder.GetContext()}
	vec := GetColExpr(ivf.partType, vc.scanNode.BindingTags[0], ivf.partPos)
	query := DeepCopyExpr(ivf.vecLitArg)
	query.Typ.NotNullable = false // It may have inherited the base column type.
	m := metric.DistFuncNameToMetricType[ivf.origFuncName]
	pred := c.bind("mo_ivf_exact_rankable", vec, query, MakePlan2Uint16ConstExprWithType(uint16(m)),
		MakePlan2StringConstExprWithType(ivf.quantization), minBound, maxBound)
	if c.err != nil {
		return nodeID, c.err
	}
	filter := builder.appendNode(&plan.Node{
		NodeType: plan.Node_FILTER, Children: []int32{root}, FilterList: []*plan.Expr{pred}, ExtraOptions: ivfGuardedExactFilter,
	}, ctx)
	builder.stabilizeExactVectorSort(vc)
	newSort := DeepCopyNode(vc.sortNode)
	if childProj != nil {
		p := DeepCopyNode(childProj)
		p.Children[0] = filter
		filter = builder.appendNode(p, ctx)
	}
	newSort.Children[0] = filter
	sortID := builder.appendNode(newSort, ctx)
	if vc.projNode == nil {
		return sortID, nil
	}
	vc.projNode.Children[0] = sortID
	return nodeID, nil
}

func (builder *QueryBuilder) forceAdaptiveVectorRegion(vecCtx *vectorSortContext) {
	if vecCtx == nil {
		return
	}
	option := DeepCopyRankOption(vecCtx.rankOption)
	if option == nil {
		option = &plan.RankOption{}
	}
	option.Mode = "force"
	vecCtx.rankOption = option
	for _, node := range []*plan.Node{vecCtx.projNode, vecCtx.sortNode, vecCtx.scanNode} {
		if node != nil {
			node.RankOption = DeepCopyRankOption(option)
		}
	}
}

func (builder *QueryBuilder) buildAdaptiveIvfTop(
	nodeID int32,
	vecCtx *vectorSortContext,
	multiTableIndex *MultiTableIndex,
	colRefCnt map[[2]int32]int,
	idxColMap map[[2]int32]*plan.Expr,
	autoCtx *ivfIndexContext,
) (int32, error) {
	return builder.buildAdaptiveIvfTopWithPolicy(
		nodeID, vecCtx, multiTableIndex, colRefCnt, idxColMap, autoCtx, false)
}

// buildAdaptiveIvfTopWithPolicy builds the ivfflat ADAPTIVE_TOP region. The post
// branch keeps autoCtx, so AUTO's adaptive nprobe and other resolved search
// parameters survive; re-running prepare after changing RankOption to explicit POST
// would collapse nprobe back to the session probe_limit.
func (builder *QueryBuilder) buildAdaptiveIvfTopWithPolicy(
	nodeID int32,
	vecCtx *vectorSortContext,
	multiTableIndex *MultiTableIndex,
	colRefCnt map[[2]int32]int,
	idxColMap map[[2]int32]*plan.Expr,
	autoCtx *ivfIndexContext,
	fallbackOnEmpty bool,
) (int32, error) {
	return builder.buildAdaptiveVectorTop(nodeID, vecCtx, idxColMap, adaptiveVectorBranches{
		post: func(root int32, postCtx *vectorSortContext, postMap map[[2]int32]*plan.Expr) (int32, error) {
			return builder.applyIndicesForSortUsingIvfflatWithContext(
				root, postCtx, multiTableIndex, colRefCnt, postMap, autoCtx)
		},
		pre: func(root int32, preCtx *vectorSortContext, preMap map[[2]int32]*plan.Expr) (int32, error) {
			prepared, err := builder.prepareIvfIndexContext(preCtx, multiTableIndex)
			if err != nil || prepared == nil {
				return root, err
			}
			prepared.preserveSQLNulls = autoCtx.preserveSQLNulls
			return builder.applyIndicesForSortUsingIvfflatWithContext(root, preCtx, multiTableIndex, colRefCnt, preMap, prepared)
		},
	}, fallbackOnEmpty)
}

func rebindIvfPreFilters(filters []*plan.Expr, scanNode *plan.Node, includeColumns []string) []*plan.Expr {
	out := DeepCopyExprList(filters)
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return out
	}
	includePos := make(map[string]int32, len(includeColumns))
	for i, name := range includeColumns {
		includePos[name] = int32(4 + i)
	}
	pkName := ""
	if scanNode.TableDef.Pkey != nil {
		pkName = scanNode.TableDef.Pkey.PkeyColName
	}
	var rebind func(*plan.Expr)
	rebind = func(expr *plan.Expr) {
		if expr == nil {
			return
		}
		if col := expr.GetCol(); col != nil && col.RelPos == scanNode.BindingTags[0] && col.ColPos >= 0 && int(col.ColPos) < len(scanNode.TableDef.Cols) {
			name := scanNode.TableDef.Cols[col.ColPos].Name
			switch {
			case name == pkName:
				col.RelPos, col.ColPos = 0, 2
				col.Name = catalog.SystemSI_IVFFLAT_TblCol_Entries_pk
			case includePos[name] != 0:
				col.RelPos, col.ColPos = 0, includePos[name]
				col.Name = catalog.SystemSI_IVFFLAT_IncludeColPrefix + name
			}
		}
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				rebind(arg)
			}
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				rebind(item)
			}
		}
	}
	for _, filter := range out {
		rebind(filter)
	}
	return out
}

func (builder *QueryBuilder) buildPkExprFromNode(nodeID int32, pkType plan.Type, pkName string) *plan.Expr {
	if builder == nil || nodeID < 0 {
		return nil
	}
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if node.TableDef == nil || len(node.BindingTags) == 0 {
			return nil
		}
		colIdx, ok := node.TableDef.Name2ColIndex[pkName]
		if !ok {
			if node.IndexScanInfo.IsIndexScan {
				colIdx, ok = node.TableDef.Name2ColIndex[catalog.IndexTablePrimaryColName]
				if !ok {
					logutil.Debugf("IVF buildPkExprFromNode: index primary column %q missing in table %q for node %d", catalog.IndexTablePrimaryColName, node.TableDef.Name, nodeID)
					return nil
				}
			} else {
				if node.TableDef.Pkey == nil {
					return nil
				}
				colIdx = node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
			}
		}
		return &plan.Expr{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: node.BindingTags[0],
					ColPos: colIdx,
					Name:   pkName,
				},
			},
		}
	case plan.Node_PROJECT:
		for _, expr := range node.ProjectList {
			if col := expr.GetCol(); col != nil {
				if builder.getColName(col) == pkName {
					return DeepCopyExpr(expr)
				}
			}
		}
		// If PROJECT doesn't expose PK, don't recurse to child: using child's binding tag here
		// would produce stale ColRef(RelPos) for joins/runtime filters above this PROJECT.
		return nil
	case plan.Node_JOIN:
		if len(node.Children) > 0 {
			return builder.buildPkExprFromNode(node.Children[0], pkType, pkName)
		}
	default:
		if len(node.Children) > 0 {
			return builder.buildPkExprFromNode(node.Children[0], pkType, pkName)
		}
	}
	return nil
}

func (builder *QueryBuilder) findScanNodeByTag(nodeID, tag int32) int32 {
	return builder.findScanNodeByTagWithVisited(nodeID, tag, make(map[int32]struct{}))
}

func (builder *QueryBuilder) findScanNodeByTagWithVisited(nodeID, tag int32, visited map[int32]struct{}) int32 {
	if builder == nil || nodeID < 0 {
		return -1
	}
	if _, seen := visited[nodeID]; seen {
		return -1
	}
	visited[nodeID] = struct{}{}
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_TABLE_SCAN && len(node.BindingTags) > 0 && node.BindingTags[0] == tag {
		return nodeID
	}
	for _, childID := range node.Children {
		if found := builder.findScanNodeByTagWithVisited(childID, tag, visited); found >= 0 {
			return found
		}
	}
	return -1
}

func (builder *QueryBuilder) getColName(col *plan.ColRef) string {
	if col == nil {
		return ""
	}
	if builder == nil || builder.nameByColRef == nil {
		return col.Name
	}
	if name := builder.nameByColRef[[2]int32{col.RelPos, col.ColPos}]; name != "" {
		return name
	}
	return col.Name
}

func (builder *QueryBuilder) rebindScanNode(scanNode *plan.Node) {
	if scanNode == nil || len(scanNode.BindingTags) == 0 {
		return
	}
	oldTag := scanNode.BindingTags[0]
	newTag := builder.genNewBindTag()
	scanNode.BindingTags[0] = newTag
	builder.addNameByColRef(newTag, scanNode.TableDef)
	for _, expr := range scanNode.FilterList {
		replaceColRefTag(expr, oldTag, newTag)
	}
	// Also update BlockFilterList, which was copied from the original scanNode
	// and still contains references to the old binding tag
	for _, expr := range scanNode.BlockFilterList {
		replaceColRefTag(expr, oldTag, newTag)
	}
}

func replaceColRefTag(expr *plan.Expr, oldTag, newTag int32) {
	if expr == nil {
		return
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col.RelPos == oldTag {
			impl.Col.RelPos = newTag
		}
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			replaceColRefTag(arg, oldTag, newTag)
		}
	case *plan.Expr_Dependent:
		// Captures and the outer lhs move with the input row. The comparison
		// addresses the dependent executor's local lhs/rhs tuple.
		for _, inputs := range [][]*plan.Expr{impl.Dependent.Inputs, impl.Dependent.Lhs} {
			for _, input := range inputs {
				replaceColRefTag(input, oldTag, newTag)
			}
		}
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			replaceColRefTag(sub, oldTag, newTag)
		}
	}
}

func (builder *QueryBuilder) canApplyRegularIndex(node *plan.Node) bool {
	if node == nil || node.TableDef == nil {
		return false
	}
	colCnt := len(node.TableDef.Cols)
	if colCnt == 0 {
		return false
	}
	for _, expr := range node.FilterList {
		if !colRefsWithin(expr, colCnt) {
			return false
		}
	}
	return len(node.FilterList) > 0
}

func clearLimitOffsetInSubtree(qry *plan.Query, nodeID int32) {
	if qry == nil || nodeID < 0 {
		return
	}
	node := qry.Nodes[nodeID]
	node.Limit = nil
	node.Offset = nil
	for _, childID := range node.Children {
		clearLimitOffsetInSubtree(qry, childID)
	}
}

func colRefsWithin(expr *plan.Expr, colCnt int) bool {
	if expr == nil {
		return true
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return int(impl.Col.ColPos) < colCnt
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			if !colRefsWithin(arg, colCnt) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			if !colRefsWithin(sub, colCnt) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func extractColRefs(expr *plan.Expr, tag int32, colRefCnt map[[2]int32]int) {
	if expr == nil {
		return
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col.RelPos == tag {
			colRefCnt[[2]int32{tag, impl.Col.ColPos}]++
		}
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			extractColRefs(arg, tag, colRefCnt)
		}
	case *plan.Expr_Sub:
		return
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			extractColRefs(sub, tag, colRefCnt)
		}
	}
}

// -----------------------------------------------------------------------------
// IVFFlat result-column source resolution.
//
// These functions resolve a INDEX_SEARCH_SCAN result column (pkid / score /
// __mo_index_include_<name>) back to its source-table column metadata. They live
// here, in the ivfflat plan layer, rather than in build.go's generic result-column
// resolver, because the synthetic schema they decode is IVFFlat-specific.
// build.go dispatches into resultColumnSourceFromIndexSearchScan for a
// INDEX_SEARCH_SCAN node; the function fails closed (returns nil) for any node
// whose index algorithm is not IVFFlat, so a INDEX_SEARCH_SCAN emitted by another
// algorithm never inherits IVFFlat's schema by accident (#29212). Relocated from
// build.go where it was introduced by PR #28833 (fixes #28719).
// -----------------------------------------------------------------------------

func resultColumnSourceFromIndexSearchScan(scan *plan.IndexSearchScan, vectorTableDef *plan.TableDef, colPos int32) *resultColumnSource {
	if scan == nil || scan.SourceTableDef == nil || vectorTableDef == nil || colPos < 0 {
		return nil
	}

	// Every INDEX_SEARCH_SCAN emits the synthetic schema (pkid, score,
	// __mo_index_include_<name>); any other column name fails closed (#29212).
	if scan.Index == nil {
		return nil
	}

	// remapAllColRefs compacts INDEX_SEARCH_SCAN.TableDef.Cols to only the
	// slots still referenced by consumers and rewrites their ColPos values to
	// local positions. Resolve the synthetic column name (not the slot index),
	// so a pruned [score, include] schema cannot be mistaken for the original
	// [pkid, score, include...] layout.
	if int(colPos) >= len(vectorTableDef.Cols) {
		return nil
	}
	col := vectorTableDef.Cols[colPos]
	if col == nil {
		return nil
	}
	var sourceColPos int32
	switch {
	case strings.EqualFold(col.Name, "pkid"):
		sourceColPos = resultColumnPrimaryKeyPosition(scan.SourceTableDef)
		if sourceColPos < 0 {
			return nil
		}
	case strings.EqualFold(col.Name, "score"):
		return nil
	case strings.HasPrefix(col.Name, catalog.SystemSI_IVFFLAT_IncludeColPrefix):
		includeName := strings.TrimPrefix(col.Name, catalog.SystemSI_IVFFLAT_IncludeColPrefix)
		if includeName == "" || !resultColumnNameInList(scan.IncludedColumns, includeName) {
			return nil
		}
		var found bool
		sourceColPos, found = resultColumnPositionByName(scan.SourceTableDef, includeName)
		if !found {
			return nil
		}
	default:
		return nil
	}

	source := resultColumnSourceFromTableDef(scan.SourceTableDef, sourceColPos)
	if source == nil {
		return nil
	}
	// ObjectRef is the authoritative resolved object identity for vector
	// scans.  Older plans may leave the corresponding names empty on
	// SourceTableDef, so use it only to complete missing/physical names.
	if scan.SourceTable != nil {
		if source.dbName == "" {
			source.dbName = scan.SourceTable.DbName
			if source.dbName == "" {
				source.dbName = scan.SourceTable.SchemaName
			}
		}
		if source.tableName == "" {
			source.tableName = scan.SourceTable.ObjName
		}
	}
	return source
}

func resultColumnPrimaryKeyPosition(tableDef *plan.TableDef) int32 {
	if tableDef == nil || tableDef.Pkey == nil || tableDef.Pkey.PkeyColName == "" {
		return -1
	}
	if pos, ok := resultColumnPositionByName(tableDef, tableDef.Pkey.PkeyColName); ok {
		return pos
	}
	return -1
}

func resultColumnPositionByName(tableDef *plan.TableDef, name string) (int32, bool) {
	if tableDef == nil || name == "" {
		return -1, false
	}
	if tableDef.Name2ColIndex != nil {
		if pos, ok := tableDef.Name2ColIndex[strings.ToLower(name)]; ok &&
			pos >= 0 && int(pos) < len(tableDef.Cols) && tableDef.Cols[pos] != nil &&
			strings.EqualFold(tableDef.Cols[pos].GetOriginCaseName(), name) {
			return pos, true
		}
	}

	var found int32 = -1
	for pos, col := range tableDef.Cols {
		if col == nil || !strings.EqualFold(col.GetOriginCaseName(), name) {
			continue
		}
		if found >= 0 {
			return -1, false
		}
		found = int32(pos)
	}
	return found, found >= 0
}
