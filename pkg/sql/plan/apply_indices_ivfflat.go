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
	lossyEntries    bool
	nThread         int64
	nProbe          int64
	totalLists      int64
	pushdownEnabled bool
}

// Repeated probes can cover every list. Use a published observation of the
// source table, not the scan's filtered row count or a synthetic fallback.
func (builder *QueryBuilder) ivfEntryCacheBytes(scan *plan.Node, ivf *ivfIndexContext) int64 {
	if ivf.lossyEntries || builder.skipStats || builder.isRestore ||
		scan.Stats == nil || IsDefaultStats(scan.Stats) || InternalTable(scan.TableDef) ||
		!StatsCacheEligible(builder.compCtx.GetProcess(), scan.ScanSnapshot) {
		return 0
	}
	return observedIvfEntryBytes(builder.compCtx, scan.TableDef.TblId, ivf.partType, scan.Stats.TableCnt)
}

func observedIvfEntryBytes(ctx CompilerContext, tableID uint64, part plan.Type, rows float64) int64 {
	typ := types.Type{Oid: types.T(part.Id), Width: part.Width}
	if !typ.Oid.IsArrayRelate() || typ.Width <= 0 {
		return 0
	}
	// Do not fetch stats again or reuse a stale observation after a refresh.
	cached := ctx.GetStatsCache().Get(tableID)
	s := cached.GetStats()
	if !StatsInfoUsableForCache(s) || s.TableCnt != rows {
		return 0
	}
	size := s.TableCnt * float64(typ.ArrayCellBytes())
	if size <= 0 || size >= math.MaxInt64 {
		return 0
	}
	return int64(size)
}

func ivfEntriesLossy(quantization string, source types.T) bool {
	entry, quantized := quantizer.ToVectorType(quantization)
	// typeswitch:partial only INT8 and UINT8 use trained scalar quantization even when the entry and source types match.
	return quantized && (entry != source || entry == types.T_array_int8 || entry == types.T_array_uint8)
}

// An index-only plan no longer has a source TABLE_SCAN. Even modest
// growth can cross a cache boundary on a worker. Compare the actual hint,
// without modifying the shared plan or using the search's Top-K estimate.
func ivfCacheHintChanged(ctx CompilerContext, spec *plan.IndexSearchScan) bool {
	idx, table := spec.GetIndex(), spec.GetSourceTableDef()
	if idx == nil || !catalog.IsIvfIndexAlgo(idx.IndexAlgo) || len(idx.Parts) == 0 ||
		table == nil || spec.SourceTable == nil || InternalTable(table) {
		return false
	}
	pos, ok := table.Name2ColIndex[idx.Parts[0]]
	if !ok || pos < 0 || int(pos) >= len(table.Cols) || table.Cols[pos] == nil {
		return false
	}
	part := table.Cols[pos].Typ
	opts, err := ivfflatplan.DecodeScanOptions(spec.AlgoOptions)
	if err != nil {
		return false
	}
	if opts.EstimatedEntryBytes == 0 {
		params, err := decodeVectorIndexAlgoParams(idx.IndexAlgoParams)
		quantization, _ := vectorIndexStringParam(params, catalog.Quantization)
		if err != nil || ivfEntriesLossy(quantization, types.T(part.Id)) {
			return false
		}
	}
	if !StatsCacheEligible(ctx.GetProcess(), spec.ScanSnapshot) {
		return opts.EstimatedEntryBytes != 0
	}
	s, err := statsForTableDef(ctx, spec.SourceTable, table, spec.ScanSnapshot)
	if err != nil || !StatsInfoUsableForCache(s) {
		// Losing an optional sizing observation must not fail EXECUTE.
		return opts.EstimatedEntryBytes != 0
	}
	return opts.EstimatedEntryBytes != observedIvfEntryBytes(ctx, table.TblId, part, s.TableCnt)
}

// shouldUseForceMode reports whether the table's rows, or the rows estimated to pass its
// filters (TableCnt × Selectivity), are fewer than LIMIT × 2.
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
	includeColumns []string,
) (mode string, isAutoMode bool, shouldDisableIndex bool, err error) {

	// 1. Parse user-specified mode
	var userMode string
	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode != "" {
		userMode = vecCtx.rankOption.Mode
	}

	// 2. Handle force mode: disable vector index
	if userMode == "force" {
		return "force", false, true, nil
	}

	// 3. Handle auto mode: the filter and its selectivity select one search.
	if userMode == "auto" || (userMode == "" && enableVectorAutoModeByDefault) {
		auto, err := builder.ivfAutoSearchMode(vecCtx, includeColumns)
		switch {
		case err != nil:
			return "", true, false, err
		case auto == "force":
			return "force", true, true, nil
		case auto == "iterative":
			return "pre", true, false, nil
		default:
			return "post", true, false, nil
		}
	}

	// 4. Handle explicitly specified pre/post mode
	if userMode == "pre" || ivfIterativeMode(userMode) || userMode == ivfIterativeFilterMode {
		return "pre", false, false, nil
	}
	if userMode == "post" {
		return userMode, false, false, nil
	}

	// 5. No mode specified: use default behavior
	if enableVectorPrefilterByDefault {
		mode = "pre"
	} else {
		mode = "post"
	}

	return mode, false, false, nil
}

// ivfAutoSearchMode returns the search an auto query runs: iterative when the scan has no
// filter but `v IS NOT NULL` and distance ranges the index search applies (its first round
// is post's, and further rounds run only while the page is short), and when its filters
// read only INCLUDE columns and the primary key; otherwise force when shouldUseForceMode
// holds, and iterative otherwise.
func (builder *QueryBuilder) ivfAutoSearchMode(vecCtx *vectorSortContext, includeColumns []string) (string, error) {
	if !builder.ivfAutoHasFilter(vecCtx) {
		return "iterative", nil
	}
	if builder.ivfAutoCovered(vecCtx, includeColumns) {
		return "iterative", nil
	}
	if builder.shouldUseForceMode(vecCtx) {
		return "force", nil
	}
	return "iterative", nil
}

// ivfAutoHasFilter reports whether the scan of vecCtx has a filter other than
// `v IS NOT NULL` and the distance ranges on the sort's distance function, which the index
// search applies.
func (builder *QueryBuilder) ivfAutoHasFilter(vecCtx *vectorSortContext) bool {
	return len(builder.ivfAutoFilters(vecCtx)) > 0
}

// ivfAutoCovered reports whether the scan of vecCtx has filters other than `v IS NOT NULL`
// and distance ranges, all of which read only INCLUDE columns and the primary key, so the
// index search evaluates them.
func (builder *QueryBuilder) ivfAutoCovered(vecCtx *vectorSortContext, includeColumns []string) bool {
	rest := builder.ivfAutoFilters(vecCtx)
	if len(rest) == 0 {
		return false
	}
	_, remaining := splitFiltersByVectorIndexCoverage(rest, vecCtx.scanNode, includeColumns, vectorSortColumnPos(vecCtx))
	return len(remaining) == 0
}

// ivfAutoFilters returns the filters of the scan of vecCtx but `v IS NOT NULL` and the
// distance ranges on the sort's distance function, which the index search applies.
func (builder *QueryBuilder) ivfAutoFilters(vecCtx *vectorSortContext) []*plan.Expr {
	scan := vecCtx.scanNode
	if len(scan.FilterList) == 0 || len(scan.BindingTags) == 0 {
		return nil
	}
	partPos := vectorSortColumnPos(vecCtx)
	filters := scan.FilterList
	if partPos >= 0 && vecCtx.distFnExpr != nil {
		var vecLitArg *plan.Expr
		var found bool
		if vecCtx.vecArgExpr != nil {
			_, vecLitArg, found = builder.getArgsFromDistFnForJoin(vecCtx.distFnExpr, partPos, scan.BindingTags[0])
		} else {
			_, vecLitArg, found = builder.getArgsFromDistFn(vecCtx.distFnExpr, partPos, nodeBindingTag(scan))
		}
		if found {
			filters, _ = builder.getDistRangeFromFilters(DeepCopyExprList(filters), partPos,
				vecCtx.distFnExpr.Func.ObjName, vecLitArg, scan.BindingTags[0])
		}
	}
	rest, _ := splitVectorNotNull(filters, scan.BindingTags[0], partPos)
	return rest
}

// ivfAutoRequested reports whether vecCtx runs auto: mode=auto, or no mode while
// enable_vector_auto_mode_by_default is on.
func (builder *QueryBuilder) ivfAutoRequested(vecCtx *vectorSortContext) bool {
	switch vectorRankMode(vecCtx) {
	case "auto":
		return true
	case "":
		return builder.sessionFlag("enable_vector_auto_mode_by_default")
	}
	return false
}

// sessionFlag reports whether the boolean session variable name is on.
func (builder *QueryBuilder) sessionFlag(name string) bool {
	val, err := builder.compCtx.ResolveVariable(name, true, false)
	if err != nil || val == nil {
		return false
	}
	v, ok := val.(int8)
	return ok && v == 1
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
		if isNotNullOnColumn(expr, scanTag, partPos) {
			continue
		}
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
	enableVectorPrefilterByDefault := builder.sessionFlag("enable_vector_prefilter_by_default")
	enableVectorAutoModeByDefault := builder.sessionFlag("enable_vector_auto_mode_by_default")

	// Resolve vector search mode
	includeColumns, err := getVectorIndexIncludedColumns(multiTableIndex)
	if err != nil {
		return nil, err
	}
	mode, isAutoMode, shouldDisableIndex, err := builder.resolveVectorSearchMode(
		vecCtx,
		enableVectorPrefilterByDefault,
		enableVectorAutoModeByDefault,
		includeColumns,
	)
	if err != nil {
		return nil, err
	}

	// An AUTO decision that selects the exact path is terminal for this region.
	// Persist FORCE so the legacy statement-output retry owner cannot retry the
	// unchanged AUTO AST forever (including implicit AUTO from session config).
	if shouldDisableIndex {
		if isAutoMode {
			builder.forceAdaptiveVectorRegion(vecCtx)
		}
		return nil, nil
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

	pkPos := vecCtx.scanNode.TableDef.Name2ColIndex[vecCtx.scanNode.TableDef.Pkey.PkeyColName]
	pkType := vecCtx.scanNode.TableDef.Cols[pkPos].Typ
	partType := vecCtx.scanNode.TableDef.Cols[partPos].Typ
	quantization, _ := vectorIndexStringParam(params, catalog.Quantization)
	lossyEntries := ivfEntriesLossy(quantization, types.T(partType.Id))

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
		lossyEntries:    lossyEntries,
		nThread:         nThread,
		nProbe:          nProbe,
		totalLists:      totalLists,
		pushdownEnabled: (mode == "pre"),
	}, nil
}

func (builder *QueryBuilder) applyIndicesForSortUsingIvfflat(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	if !hasCompleteVectorPagination(vecCtx) || vecCtx.sortNode == nil || vecCtx.scanNode == nil {
		return nodeID, nil
	}

	ctx := builder.ctxByNode[nodeID]
	projNode := vecCtx.projNode
	scanNode := vecCtx.scanNode
	childNode := vecCtx.childNode
	orderExpr := vecCtx.orderExpr
	limit := vecCtx.limit

	// An auto query runs one search, selected here from its filter and selectivity.
	autoQuery := builder.ivfAutoRequested(vecCtx)
	autoDecideExact := false
	if autoQuery {
		autoIncludeColumns, err := getVectorIndexIncludedColumns(multiTableIndex)
		if err != nil {
			return nodeID, err
		}
		auto, err := builder.ivfAutoSearchMode(vecCtx, autoIncludeColumns)
		if err != nil {
			return nodeID, err
		}
		autoDecideExact = auto == "iterative"
		switch auto {
		case "force":
			builder.forceAdaptiveVectorRegion(vecCtx)
			return nodeID, nil
		case "iterative":
			builder.setVectorRankMode(vecCtx, "iterative")
		}
		// post, for a query without a filter, keeps the auto mode;
		// prepareIvfIndexContext resolves it to the post search.
	}

	ivfCtx, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	if err != nil || ivfCtx == nil {
		return nodeID, err
	}
	// A sequence or volatile filter cannot run in both PRE scans: leave the query
	// to the exact sort.
	if (ivfCtx.pushdownEnabled || vecCtx.hasMembership) && !builder.vectorPreFilterReplaySafe(vecCtx) {
		if autoQuery {
			builder.forceAdaptiveVectorRegion(vecCtx)
		}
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
	if len(scanNode.BindingTags) > 0 {
		filterCopy := DeepCopyExprList(scanNode.FilterList)
		remaining := filterCopy
		if !ivfCtx.lossyEntries {
			remaining, _ = builder.getDistRangeFromFilters(
				filterCopy, ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg,
				scanNode.BindingTags[0])
		}
		if filtersContainIndexedDistanceExpr(
			remaining, scanNode.BindingTags[0], ivfCtx.partPos,
			ivfCtx.origFuncName, ivfCtx.vecLitArg,
		) {
			if autoQuery {
				builder.forceAdaptiveVectorRegion(vecCtx)
			}
			return nodeID, nil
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
	includeColumns, err := getVectorIndexIncludedColumns(multiTableIndex)
	if err != nil {
		return 0, err
	}
	includeAwareColumns := includeColumns
	// Explicit POST evaluates filters on INCLUDE columns after the index search; every
	// other mode evaluates them in it.
	if vecCtx.rankOption != nil {
		switch vecCtx.rankOption.Mode {
		case "", "pre", "iterative", "auto", ivfIterativeFilterMode:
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
	asyncIndex, err := catalog.IndexParamAsync(ivfCtx.metaDef.IndexAlgoParams)
	if err != nil {
		return nodeID, err
	}
	usePreFilter := ivfCtx.pushdownEnabled
	if !asyncIndex {
		var removedFilters []*plan.Expr
		remainingFilters, removedFilters = splitVectorNotNull(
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
	// An async index keeps the vector IS NOT NULL filter on the joined scan, where a
	// vector set to NULL after the index snapshot is dropped; it decides no plan shape.
	decisionFilters, _ := splitVectorNotNull(remainingFilters, scanNode.BindingTags[0], ivfCtx.partPos)
	canIndexOnly := !vecCtx.hasMembership && boundaryProj != nil &&
		canDoIndexOnlyScan(requiredCols, scanNode.TableDef, includeAwareColumns) && len(decisionFilters) == 0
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
	// A residual predicate can discard rows after POST's only index search.
	// Reserve headroom within the same lists, leaving PRE membership, AUTO
	// and the SQL limit (including bound parameters) unchanged.
	postFilterOverFetch := vectorRankMode(vecCtx) == "post" && !vecCtx.hasMembership && len(decisionFilters) > 0

	// mode=iterative widens in rounds: a search whose filters (if any) all run in the
	// index search continues its cursor (BucketExpandStep); a membership search widens on
	// a reader that holds the whole search (ScanOptions.Iterative).
	// mode=iterative_filter runs every filter in each round's lists, so each must read only
	// INCLUDE columns and the primary key.
	iterativeFilter := vectorRankMode(vecCtx) == ivfIterativeFilterMode
	if iterativeFilter && (vecCtx.hasMembership || len(decisionFilters) > 0) {
		return nodeID, moerr.NewNotSupported(builder.GetContext(),
			"mode=iterative_filter with a filter on columns not in the INCLUDE list of the vector index")
	}
	iterative := ivfIterativeMode(vectorRankMode(vecCtx))
	bucketExpandStep := uint64(0)
	if iterative && !vecCtx.hasMembership && len(decisionFilters) == 0 {
		bucketExpandStep = uint64(max(ivfCtx.nProbe, 1))
	}
	typedPreFilters := rebindIvfPreFilters(typedPushdownFilters, scanNode, includeColumns)
	scanOptions := ivfflatplan.ScanOptions{
		EstimatedEntryBytes: builder.ivfEntryCacheBytes(scanNode, ivfCtx),
		InitialProbeCount:   uint32(ivfCtx.nProbe),
		BucketExpandStep:    uint32(bucketExpandStep),
		Iterative:           iterative,
		ThreadsSearch:       ivfCtx.nThread,
	}
	// Searches with filters the index search runs, and iterative or auto searches with
	// the PRE join's membership, select once the entries that pass the filters and whose
	// key is in the membership; iterative rounds extend their lists to the row limit. A
	// pre search with only a membership tests it while reading its probe lists.
	membershipSelect := (vecCtx.hasMembership || len(decisionFilters) > 0) && (iterative || autoDecideExact)
	if iterativeFilter {
		scanOptions = ivfIterativeFilterScanOptions(ivfCtx)
	} else if ivfCtx.pushdownEnabled && (len(typedPreFilters) > 0 || membershipSelect) {
		scanOptions.Select = true
		scanOptions.ExtendLists = iterative
		scanOptions.DecideExact = autoDecideExact
		if autoDecideExact {
			if scanOptions.ExactBlocks, err = builder.resolveInt64Variable("vector_auto_exact_blocks", 0); err != nil {
				return nodeID, err
			}
		}
		if len(typedPreFilters) == 0 {
			if scanOptions.MembershipSelectKeys, err = builder.ivfMembershipSelectKeys(vecCtx); err != nil {
				return nodeID, err
			}
		}
		if iterative {
			if scanOptions.CandidateFactor, err = builder.resolveInt64Variable("ivf_candidate_factor", 4); err != nil {
				return nodeID, err
			}
		}
	}
	algoOptions, err := ivfflatplan.EncodeScanOptions(scanOptions)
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
		Stats:  &plan.Stats{ForceOneCN: asyncIndex},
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
		Children:    vectorSearchProviderChildren(vecCtx),
		IndexSearchScan: &plan.IndexSearchScan{
			SourceTable:      DeepCopyObjectRef(scanNode.ObjRef),
			SourceTableDef:   DeepCopyTableDef(scanNode.TableDef, true),
			ScanSnapshot:     DeepCopySnapshot(scanNode.ScanSnapshot),
			Index:            DeepCopyIndexDef(ivfCtx.metaDef),
			QueryPayload:     DeepCopyExpr(ivfCtx.vecLitArg),
			DistanceFunction: ivfCtx.origFuncName,
			Direction:        vecCtx.sortDirection,
			DistanceRange:    DeepCopyDistRange(distRange),
			PreFilters:       typedPreFilters,
			IncludedColumns:  append([]string(nil), tableFuncIncludeColumns...),
			AlgoOptions:      algoOptions,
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

	// Preserve semantic k in the plan for both literal and prepared executions.
	limitExpr := DeepCopyExpr(outerResultNeedExpr)

	tableFuncNode.IndexSearchScan.CandidateLimit = DeepCopyExpr(limitExpr)
	tableFuncNode.IndexSearchScan.PostFilterOverFetch = postFilterOverFetch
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
			budget := value.U64Val
			if postFilterOverFetch {
				spec := tableFuncNode.IndexSearchScan
				budget = overfetch.VectorPostLimit(budget, spec.InternalTopk, spec.MaxInternalTopk)
			}
			outcnt := float64(budget)
			tableFuncNode.Stats.Outcnt = outcnt
			tableFuncNode.Stats.Selectivity = safeSelectivityRatio(outcnt, tableFuncNode.Stats.TableCnt)
		}
	}
	tableFuncNode.Stats.ForceOneCN = asyncIndex

	// Determine join structure based on the effective filtering strategy:
	//   no pre-filter: JOIN(scanNode, vectorScan)
	//   pre-filter:    JOIN(scanNode, SEMI(vectorScan, secondScan))
	var joinRootID int32
	// These joins fetch a stored row, not a SQL-equal float. NaNs have
	// distinct identities even though they never match an ordinary SQL join.
	oid := types.T(ivfCtx.pkType.Id)
	// typeswitch:partial the IVF physical-key codec supports only FLOAT and DOUBLE.
	serializePK := oid == types.T_float32 || oid == types.T_float64

	pushdownEnabled := vecCtx.hasMembership || (usePreFilter && len(decisionFilters) > 0)
	scanNode.FilterList = remainingFilters

	if canIndexOnly {
		joinRootID = candidateNodeID
	} else if pushdownEnabled {
		preInput := vectorPreFilterInput{
			ctx:             ctx,
			scanNode:        scanNode,
			producerFilters: typedPushdownFilters,
			colRefCnt:       colRefCnt,
			idxColMap:       idxColMap,
			pkPos:           ivfCtx.pkPos,
			pkType:          ivfCtx.pkType,
			serializePK:     serializePK,
			tableFuncTag:    tableFuncTag,
			tableFuncNodeID: tableFuncNodeID,
			candidateNodeID: candidateNodeID,
			annotateRequiredDomain: func(tableFuncNode *plan.Node, requiredDomain bool) error {
				if asyncIndex || candidateNodeID != tableFuncNodeID || !requiredDomain ||
					bucketExpandStep != 0 ||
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
				trimmed, _ := splitVectorNotNull(filters, tag, ivfCtx.partPos)
				return trimmed
			}
		}
		preJoinID, ok, err := builder.buildVectorPreFilterJoin(vecCtx, preInput)
		if err != nil || !ok {
			return nodeID, err
		}
		joinRootID = preJoinID
	} else {
		outerScanNodeID := scanNode.NodeId
		outerPkExpr := builder.buildPkExprFromNode(outerScanNodeID, ivfCtx.pkType, scanNode.TableDef.Pkey.PkeyColName)
		if outerPkExpr == nil || outerPkExpr.GetCol() == nil {
			return nodeID, nil
		}
		// The join reads only the candidate rows of the base table.
		readColumnRanges(scanNode)
		builder.markVectorRowFetchScan(scanNode.NodeId)

		outerKey, err := builder.vectorPKIdentity(outerPkExpr, serializePK)
		if err != nil {
			return nodeID, err
		}
		candidateKey, err := builder.vectorPKIdentity(GetColExpr(ivfCtx.pkType, tableFuncTag, 0), serializePK)
		if err != nil {
			return nodeID, err
		}
		wherePkEqPk, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{outerKey, candidateKey})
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
			ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg, tableFuncTag, scoreColType)
		if childNode != nil {
			replaceDistFnExprsWithScoreCol(childNode.ProjectList, scanTag,
				ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg, tableFuncTag, scoreColType)
		}
	}

	// Create SortBy, still sort directly by table function's score, let remap map ColRef to corresponding output column
	orderByScore := []*OrderBySpec{
		{
			Expr: &plan.Expr{
				Typ: tableFuncNode.TableDef.Cols[1].Typ, // score column
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: tableFuncTag,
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
		scanRemap = buildIvfScanToTableFuncMap(tableFuncTag, tableFuncIncludeColumns, scanNode)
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

// ivfMembershipSelectKeys returns vector_membership_ratio of the scanned table's rows,
// at least 1; -1 when the ratio is 0, and 0 when the table's rows are unknown.
func (builder *QueryBuilder) ivfMembershipSelectKeys(vecCtx *vectorSortContext) (int64, error) {
	ratio, err := builder.resolveFloat64Variable("vector_membership_ratio", 0.01)
	if err != nil {
		return 0, err
	}
	if ratio <= 0 {
		return -1, nil
	}
	stats := vecCtx.scanNode.Stats
	if stats == nil || stats.TableCnt < 1 {
		return 0, nil
	}
	return max(int64(stats.TableCnt*ratio), 1), nil
}

func (builder *QueryBuilder) forceAdaptiveVectorRegion(vecCtx *vectorSortContext) {
	builder.setVectorRankMode(vecCtx, "force")
}

// setVectorRankMode sets the rank mode of vecCtx and of its project, sort and scan nodes.
func (builder *QueryBuilder) setVectorRankMode(vecCtx *vectorSortContext, mode string) {
	if vecCtx == nil {
		return
	}
	option := DeepCopyRankOption(vecCtx.rankOption)
	if option == nil {
		option = &plan.RankOption{}
	}
	option.Mode = mode
	vecCtx.rankOption = option
	for _, node := range []*plan.Node{vecCtx.projNode, vecCtx.sortNode, vecCtx.scanNode} {
		if node != nil {
			node.RankOption = DeepCopyRankOption(option)
		}
	}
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

// ivfIterativeFilterMode searches the probed lists in rounds, applying the filters on
// INCLUDE columns to the entries of each round's lists only, and probes the next nprobe
// lists while the page is short; it selects no entries before the first round.
const ivfIterativeFilterMode = "iterative_filter"

// ivfIterativeFilterScanOptions returns the scan options of mode=iterative_filter.
func ivfIterativeFilterScanOptions(ivfCtx *ivfIndexContext) ivfflatplan.ScanOptions {
	step := uint32(max(ivfCtx.nProbe, 1))
	return ivfflatplan.ScanOptions{
		InitialProbeCount: uint32(ivfCtx.nProbe),
		BucketExpandStep:  step,
		ThreadsSearch:     ivfCtx.nThread,
		IterativeFilter:   true,
	}
}
