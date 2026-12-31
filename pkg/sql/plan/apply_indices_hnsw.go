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
	"math"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	hnswplan "github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

type hnswIndexContext struct {
	vecCtx       *vectorSortContext
	metaDef      *plan.IndexDef
	idxDef       *plan.IndexDef
	dictDef      *plan.IndexDef
	vecLitArg    *plan.Expr
	origFuncName string
	partPos      int32
	pkPos        int32
	pkType       plan.Type
	params       string
	nThread      int64
}

func (builder *QueryBuilder) prepareHnswIndexContext(vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex) (*hnswIndexContext, error) {
	if vecCtx == nil || multiTableIndex == nil {
		return nil, nil
	}
	if vecCtx.distFnExpr == nil {
		return nil, nil
	}

	// RankOption.Mode controls vector index behavior:
	// - "force": Disable vector index, force full table scan (for debugging/comparison)
	// - nil/other: Enable vector index with default behavior
	//
	// WARNING: TOXIC. Do not fall back to a full table scan, or widen the search, when the
	// async index lags the source. Decision (#30987, @cpegeric, 2026-10-24): the search
	// returns the candidates found in the usearch index, joined to the source table by primary
	// key; only mode=force scans the table. Accepted consequence, for uncommitted writes of
	// this transaction and for commits ISCP has not applied: rows not in the index are not
	// returned, rows deleted from the source are dropped by the join (fewer than LIMIT rows),
	// and rows whose vector changed are ranked and returned with the indexed vector's distance.
	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "force" {
		return nil, nil
	}
	rewriteAllowed, err := builder.validateVectorIndexSortRewrite(vecCtx)
	if err != nil || !rewriteAllowed {
		return nil, err
	}

	metaDef := multiTableIndex.IndexDefs[catalog.Hnsw_TblType_Metadata]
	idxDef := multiTableIndex.IndexDefs[catalog.Hnsw_TblType_Storage]
	if metaDef == nil || idxDef == nil {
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
	vecLitArg, found := builder.vectorQueryArg(vecCtx, partPos)
	if !found {
		return nil, nil
	}

	pkPos := vecCtx.scanNode.TableDef.Name2ColIndex[vecCtx.scanNode.TableDef.Pkey.PkeyColName]
	pkType := vecCtx.scanNode.TableDef.Cols[pkPos].Typ

	nThread, err := builder.resolveInt64Variable("hnsw_threads_search", 0)
	if err != nil {
		return nil, err
	}

	// Checked once the index is known to serve the query: another index on the table may.
	if err := checkVectorSearchMode(builder.GetContext(), vecCtx, catalog.MoIndexHnswAlgo.ToString()); err != nil {
		return nil, err
	}
	return &hnswIndexContext{
		vecCtx:       vecCtx,
		metaDef:      metaDef,
		idxDef:       idxDef,
		dictDef:      multiTableIndex.IndexDefs[catalog.Hnsw_TblType_Dict],
		vecLitArg:    vecLitArg,
		origFuncName: origFuncName,
		partPos:      partPos,
		pkPos:        pkPos,
		pkType:       pkType,
		params:       idxDef.IndexAlgoParams,
		nThread:      nThread,
	}, nil
}

// resolveInt64Variable reads an int64 system variable. Some execution
// contexts (stored procedures, Starlark mo.sql) resolve variables through a
// background session that can return nil for a variable it does not carry,
// so a nil value falls back to the variable's default instead of panicking
// on a type assertion.
func (builder *QueryBuilder) resolveInt64Variable(name string, def int64) (int64, error) {
	value, err := builder.compCtx.ResolveVariable(name, true, false)
	if err != nil {
		return 0, err
	}
	if value == nil {
		return def, nil
	}
	v, ok := value.(int64)
	if !ok {
		return 0, moerr.NewInternalErrorNoCtxf("ResolveVariable: %s is not int64 but %T", name, value)
	}
	return v, nil
}

func (builder *QueryBuilder) resolveFloat64Variable(name string, def float64) (float64, error) {
	value, err := builder.compCtx.ResolveVariable(name, true, false)
	if err != nil {
		return 0, err
	}
	if value == nil {
		return def, nil
	}
	switch v := value.(type) {
	case float64:
		return v, nil
	case int64:
		return float64(v), nil
	default:
		return 0, moerr.NewInternalErrorNoCtxf("ResolveVariable: %s is not float64 but %T", name, value)
	}
}

func (builder *QueryBuilder) applyIndicesForSortUsingHnsw(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyIndicesForSortUsingHnswWithColRefCnt(nodeID, vecCtx, multiTableIndex, nil, idxColMap)
}

// hnswUsesPreFilter reports whether the hnsw search of vecCtx is restricted to the keys
// of a filtered copy of its scan: under a membership join, a fulltext MATCH filter, or
// mode=pre or mode=iterative with a filter.
func (builder *QueryBuilder) hnswUsesPreFilter(vecCtx *vectorSortContext) bool {
	if vecCtx.hasMembership || builder.scanHasMatchedFullTextFilter(vecCtx.scanNode) {
		return true
	}
	mode := vectorRankMode(vecCtx)
	return (mode == "pre" || mode == "iterative") && hasFilterBesidesNotNull(vecCtx.scanNode, vectorSortColumnPos(vecCtx))
}

func (builder *QueryBuilder) applyIndicesForSortUsingHnswWithColRefCnt(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {

	if !hasCompleteVectorPagination(vecCtx) || vecCtx.sortNode == nil || vecCtx.scanNode == nil {
		return nodeID, nil
	}

	ctx := builder.ctxByNode[nodeID]
	scanNode := vecCtx.scanNode
	childNode := vecCtx.childNode
	orderExpr := vecCtx.orderExpr
	limit := vecCtx.limit

	hnswCtx, err := builder.prepareHnswIndexContext(vecCtx, multiTableIndex)
	if err != nil || hnswCtx == nil {
		return nodeID, err
	}
	auto := builder.ivfAutoRequested(vecCtx)
	if auto {
		// auto: a filtered search runs iterative PRE, which searches the membership keys
		// exactly up to its exact threshold and widens the graph search above.
		// Without a filter, or with a filter the PRE scans cannot both evaluate, it runs the
		// index search once. It never scans the table: the index is maintained
		// asynchronously, and only mode=force reads the table (#29889).
		filtered := vecCtx.hasMembership || hasFilterBesidesNotNull(scanNode, hnswCtx.partPos) ||
			builder.scanHasMatchedFullTextFilter(scanNode)
		if filtered && builder.vectorPreFilterReplaySafe(vecCtx) {
			builder.setVectorRankMode(vecCtx, "iterative")
		} else {
			builder.setVectorRankMode(vecCtx, "post")
		}
	}

	usePreFilter := builder.hnswUsesPreFilter(vecCtx)
	if usePreFilter && !builder.vectorPreFilterReplaySafe(vecCtx) {
		// A sequence or volatile filter cannot run in both PRE scans: leave the query to
		// the exact sort.
		return nodeID, nil
	}

	var exactThreshold int64
	if usePreFilter {
		if exactThreshold, err = builder.hnswExactThreshold(scanNode); err != nil {
			return 0, err
		}
	}
	iterative := usePreFilter && vectorRankMode(vecCtx) == "iterative"
	algoOptions, err := hnswplan.EncodeScanOptions(hnswplan.ScanOptions{
		ThreadsSearch:            hnswCtx.nThread,
		Iterative:                iterative,
		ExactFallbackOnShortPage: auto && iterative,
		PrefilterExactThreshold:  exactThreshold,
	})
	if err != nil {
		return 0, err
	}

	// JOIN between source table and the hnsw index search
	tableFuncTag := builder.genNewBindTag()
	tableFuncNode := &plan.Node{
		NodeType: plan.Node_INDEX_SEARCH_SCAN,
		// The search reads the whole cached index; it is not partitioned, so it
		// runs in one local scope (IndexSearchScanPartitioned).
		Stats:  &plan.Stats{},
		ObjRef: DeepCopyObjectRef(scanNode.ObjRef),
		TableDef: &plan.TableDef{
			Name:      scanNode.TableDef.Name,
			TableType: "vector_index_scan",
			Cols:      DeepCopyColDefList(hnswplan.HNSWSearchColDefs),
		},
		BindingTags: []int32{tableFuncTag},
		Children:    vectorSearchProviderChildren(vecCtx),
		// Named-snapshot read TS; DeepCopySnapshot(nil) is nil (#27927).
		ScanSnapshot: DeepCopySnapshot(scanNode.ScanSnapshot),
		IndexSearchScan: &plan.IndexSearchScan{
			SourceTable:      DeepCopyObjectRef(scanNode.ObjRef),
			SourceTableDef:   DeepCopyTableDef(scanNode.TableDef, true),
			ScanSnapshot:     DeepCopySnapshot(scanNode.ScanSnapshot),
			Index:            DeepCopyIndexDef(hnswCtx.idxDef),
			QueryPayload:     DeepCopyExpr(hnswCtx.vecLitArg),
			DistanceFunction: hnswCtx.origFuncName,
			Direction:        vecCtx.sortDirection,
			CandidateLimit:   DeepCopyExpr(limit),
			AlgoOptions:      algoOptions,
			HiddenTables: []*plan.IndexHiddenTableRef{
				{Role: catalog.Hnsw_TblType_Metadata, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: hnswCtx.metaDef.IndexTableName}},
				{Role: catalog.Hnsw_TblType_Storage, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: hnswCtx.idxDef.IndexTableName}},
			},
		},
	}
	if hnswCtx.dictDef != nil {
		tableFuncNode.IndexSearchScan.HiddenTables = append(tableFuncNode.IndexSearchScan.HiddenTables,
			&plan.IndexHiddenTableRef{Role: catalog.Hnsw_TblType_Dict, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: hnswCtx.dictDef.IndexTableName}})
	}
	setIndexSearchScanKnobs(tableFuncNode.IndexSearchScan, vecCtx)
	tableFuncNodeID := builder.appendNode(tableFuncNode, ctx)

	err = builder.addBinding(tableFuncNodeID, tree.AliasClause{Alias: tree.Identifier(indexSearchAlias(ctx, "mo_hnsw_alias"))}, ctx, "")
	if err != nil {
		return 0, err
	}
	// A provider row supplies the query vector: run the search per row.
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

	var joinNodeID int32
	if usePreFilter {
		preJoinID, ok, err := builder.buildVectorPreFilterJoin(vecCtx, vectorPreFilterInput{
			ctx:             ctx,
			scanNode:        scanNode,
			colRefCnt:       colRefCnt,
			idxColMap:       idxColMap,
			pkPos:           hnswCtx.pkPos,
			pkType:          hnswCtx.pkType,
			tableFuncTag:    tableFuncTag,
			tableFuncNodeID: tableFuncNodeID,
			candidateNodeID: candidateNodeID,
		})
		if err != nil || !ok {
			return nodeID, err
		}
		joinNodeID = preJoinID
	} else {
		// oncond
		wherePkEqPk, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			{
				Typ: hnswCtx.pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: scanNode.BindingTags[0],
						ColPos: hnswCtx.pkPos, // tbl.pk
					},
				},
			},
			{
				Typ: hnswCtx.pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: tableFuncTag, // last idxTbl (may be join) relPos
						ColPos: 0,            // idxTbl.pk
					},
				},
			},
		})

		// The join reads only the candidate rows of the base table.
		readColumnRanges(scanNode)
		builder.markVectorRowFetchScan(scanNode.NodeId)
		joinNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{scanNode.NodeId, candidateNodeID},
			JoinType: plan.Node_INNER,
			OnList:   []*Expr{wherePkEqPk},
			// Don't set Limit/Offset on JOIN - they should be applied after SORT
		}, ctx)
	}

	// Keep FilterList on scanNode so filters are applied during table scan
	// Clear Limit/Offset from scanNode since they should be applied after SORT
	scanNode.Limit = nil
	scanNode.Offset = nil

	// Create SortBy with distance column from table function
	orderByScore := []*OrderBySpec{
		{
			Expr: &Expr{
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
		NodeType: plan.Node_SORT,
		Children: []int32{joinNodeID},
		OrderBy:  orderByScore,
		Limit:    resultLimit,
		Offset:   resultOffset,
		SpillMem: builder.sortSpillMem,
	}, ctx)

	// Anchored at the PROJECT above the Top-K, or at the Top-K sort itself when a
	// consumer (outer ORDER BY, join) sits between it and any project.
	remap := vectorRemapForChildProject(childNode, orderExpr, orderByScore[0].Expr, nil)
	return builder.spliceVectorRewrite(vecCtx, nodeID, sortByID, remap, idxColMap), nil
}

// nodeBindingTag returns the first binding tag of node, or -1 when it has none.
func nodeBindingTag(node *plan.Node) int32 {
	if node == nil || len(node.BindingTags) == 0 {
		return -1
	}
	return node.BindingTags[0]
}

func (builder *QueryBuilder) getArgsFromDistFn(distFnExpr *plan.Function, partPos, scanTag int32) (key *plan.Expr, value *plan.Expr, found bool) {

	if _, ok := metric.DistFuncOpTypes[distFnExpr.Func.ObjName]; !ok {
		return
	}

	distFnArgs := distFnExpr.Args
	// Accept any vector element type (f32/f64 and the narrow bf16/f16/int8/uint8),
	// so a direct ivf index on a narrow-base column also pushes down rather than
	// brute-forcing.
	if !types.T(distFnArgs[0].Typ.GetId()).IsArrayRelate() {
		return
	}

	if distFnArgs[1].GetCol() != nil {
		if distFnArgs[0].GetCol() != nil {
			return
		}

		distFnArgs[0], distFnArgs[1] = distFnArgs[1], distFnArgs[0]
	}

	vecColArg, _ := ConstantFold(batch.EmptyForConstFoldBatch, distFnArgs[0], builder.compCtx.GetProcess(), false, true)
	if vecColArg != nil {
		distFnArgs[0] = vecColArg
	}
	vecLitArg, _ := ConstantFold(batch.EmptyForConstFoldBatch, distFnArgs[1], builder.compCtx.GetProcess(), false, true)
	if vecLitArg != nil {
		distFnArgs[1] = vecLitArg
	}

	if vecColArg.GetCol() == nil {
		return
	}
	if !function.IsConstant(vecLitArg, true) {
		return
	}

	vecLitArg.Typ = vecColArg.Typ

	if (scanTag >= 0 && vecColArg.GetCol().RelPos != scanTag) || vecColArg.GetCol().ColPos != partPos {
		return
	}

	return vecColArg, vecLitArg, true
}

// vectorQueryArg returns the query vector argument of the distance function of vecCtx on
// the scan's column partPos: a provider row's column when vecCtx has a provider, a
// constant otherwise.
func (builder *QueryBuilder) vectorQueryArg(vecCtx *vectorSortContext, partPos int32) (*plan.Expr, bool) {
	if vecCtx.vecArgExpr != nil {
		_, arg, found := builder.getArgsFromDistFnForJoin(vecCtx.distFnExpr, partPos, vecCtx.scanNode.BindingTags[0])
		return arg, found
	}
	_, arg, found := builder.getArgsFromDistFn(vecCtx.distFnExpr, partPos, nodeBindingTag(vecCtx.scanNode))
	return arg, found
}

func (builder *QueryBuilder) getArgsFromDistFnForJoin(
	distFnExpr *plan.Function,
	partPos int32,
	scanTag int32,
) (key *plan.Expr, value *plan.Expr, found bool) {
	if _, ok := metric.DistFuncOpTypes[distFnExpr.Func.ObjName]; !ok {
		return
	}

	distFnArgs := distFnExpr.Args
	// Accept any vector element type (f32/f64 and the narrow bf16/f16/int8/uint8),
	// mirroring the direct-match getArgsFromDistFn, so IVFFLAT/HNSW vector JOINs on a
	// narrow-base column also push down rather than brute-forcing.
	if !types.T(distFnArgs[0].Typ.GetId()).IsArrayRelate() {
		return
	}

	if col := distFnArgs[0].GetCol(); col != nil && col.RelPos == scanTag && col.ColPos == partPos {
		distFnArgs[1].Typ = distFnArgs[0].Typ
		return distFnArgs[0], distFnArgs[1], true
	}
	if col := distFnArgs[1].GetCol(); col != nil && col.RelPos == scanTag && col.ColPos == partPos {
		distFnArgs[0].Typ = distFnArgs[1].Typ
		return distFnArgs[1], distFnArgs[0], true
	}
	return
}

// hnswExactThreshold returns the largest membership a prefiltered search of scanNode scans
// exactly: vector_membership_ratio of the table's rows; 0, no initial exact search, when the ratio
// is 0 or the table's rows are unknown.
func (builder *QueryBuilder) hnswExactThreshold(scanNode *plan.Node) (int64, error) {
	ratio, err := builder.resolveFloat64Variable("vector_membership_ratio", 0.01)
	if err != nil || ratio <= 0 || scanNode.Stats == nil || scanNode.Stats.TableCnt < 1 {
		return 0, err
	}
	return int64(min(scanNode.Stats.TableCnt*ratio, float64(math.MaxInt64/2))), nil
}
