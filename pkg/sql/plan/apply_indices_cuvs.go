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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// cuvsSearchScan is the per-algorithm part of a cagra or ivfpq sort rewrite.
type cuvsSearchScan struct {
	algo         string
	alias        string
	metaDef      *plan.IndexDef
	idxDef       *plan.IndexDef
	metaRole     string
	storageRole  string
	cols         []*plan.ColDef
	vecLitArg    *plan.Expr
	origFuncName string
	partPos      int32
	pkPos        int32
	pkType       plan.Type
	// colRefCnt counts the column references of the query; nil when the caller has none.
	colRefCnt map[[2]int32]int
	// autoPost is set when auto resolved to one search (resolveCuvsAutoMode): the search
	// keeps the INCLUDE filters and requests the post-filter candidate budget.
	autoPost bool
	// algoOptions returns the algo_options bytes carrying filterJSON and the
	// iterative flag.
	algoOptions func(filterJSON string, iterative bool) ([]byte, error)
}

// resolveCuvsAutoMode resolves mode=auto, and a query without a mode while
// enable_vector_auto_mode_by_default is on, for a cagra or ivfpq search: iterative, with or
// without a filter. A filter the PRE scans cannot both evaluate runs one search instead, and
// autoPost is set. (A query vector from a provider row never reaches a cagra or ivfpq search:
// both need a literal query vector.)
// auto never runs force: the index is maintained asynchronously, and only mode=force reads
// the table (#29889).
func (builder *QueryBuilder) resolveCuvsAutoMode(vecCtx *vectorSortContext) (autoPost bool) {
	if !builder.ivfAutoRequested(vecCtx) {
		return false
	}
	if !builder.vectorPreFilterReplaySafe(vecCtx) {
		builder.setVectorRankMode(vecCtx, "post")
		return true
	}
	builder.setVectorRankMode(vecCtx, "iterative")
	return false
}

// applyCuvsIndexSearchScan rewrites the vector sort of vecCtx into
// SORT(JOIN(scan, INDEX_SEARCH_SCAN)) on pk, ordered by the search score. A filter
// the search does not evaluate builds the PRE shape instead: the primary keys of the
// rows that pass it reach the search as a membership ANDed into its filter mask.
func (builder *QueryBuilder) applyCuvsIndexSearchScan(nodeID int32, vecCtx *vectorSortContext, idxColMap map[[2]int32]*plan.Expr, s cuvsSearchScan) (int32, error) {
	ctx := builder.ctxByNode[nodeID]
	projNode := vecCtx.projNode
	scanNode := vecCtx.scanNode
	childNode := vecCtx.childNode

	// Any scan filter prunes candidates after the search, so execution
	// over-fetches the candidate budget from k (#26869).
	hasScanFilters := hasFilterBesidesNotNull(scanNode, s.partPos)

	// Filters that reference only INCLUDE columns or the primary key are
	// serialized to JSON and applied by the search on the device; the rest
	// stay on the scan.
	includeCols, err := parseIncludedColumnsFromParams(s.idxDef.IndexAlgoParams)
	if err != nil {
		return nodeID, err
	}
	pkColName := ""
	if scanNode.TableDef.Pkey != nil {
		pkColName = scanNode.TableDef.Pkey.PkeyColName
	}
	// mode=post does not use INCLUDE columns: only primary-key predicates run in the
	// search, as for ivfflat. auto resolved to one search keeps them.
	if vectorRankMode(vecCtx) == "post" && !s.autoPost {
		includeCols = nil
	}
	predsJSON, peeled, residualFilters, err := buildFilterPredicateJSON(
		scanNode.FilterList, scanNode, includeCols, pkColName, false)
	if err != nil {
		return nodeID, err
	}
	if predsJSON == "" {
		residualFilters = scanNode.FilterList
	}
	// Distance range predicates move to the search node below and never reach the
	// membership producer.
	usePreFilter := builder.cuvsUsesPreFilter(vecCtx,
		hasNonDistFnFilter(residualFilters, scanNode.BindingTags[0], s.partPos, s.origFuncName, s.vecLitArg))
	if usePreFilter && (vecCtx.providerNodeID >= 0 || vecCtx.hasMembership && !builder.membershipJoinBuildable(vecCtx) ||
		!builder.vectorPreFilterReplaySafe(vecCtx)) {
		// A per-row query vector receives no membership runtime filter, a membership
		// join of another shape cannot be copied, and a sequence or volatile filter
		// cannot run in both PRE scans: leave the query to the exact sort.
		return nodeID, nil
	}
	// Under PRE every filter is in the search, so nothing over-fetches. auto resolved to one
	// search over-fetches without a filter too, so rows the join drops (rows deleted since
	// the last index sync) are replaced.
	postFilterOverFetch := (hasScanFilters || s.autoPost) && !usePreFilter
	if predsJSON != "" {
		logutil.Debugf("%s pushdown: peeled %d filter(s), %d residual, preds_json = %s",
			s.algo, len(peeled), len(residualFilters), predsJSON)
		scanNode.FilterList = residualFilters
	}

	// mode=iterative widens the search only when the search evaluates every filter,
	// itself or through membership: a residual filter drops rows the search cannot count.
	iterative := vectorRankMode(vecCtx) == "iterative" && (!hasFilterBesidesNotNull(scanNode, s.partPos) || usePreFilter)
	algoOptions, err := s.algoOptions(predsJSON, iterative)
	if err != nil {
		return 0, err
	}

	searchTag := builder.genNewBindTag()
	searchNode := &plan.Node{
		NodeType: plan.Node_INDEX_SEARCH_SCAN,
		// The search reads the whole cached index; it is not partitioned, so it
		// runs in one local scope (IndexSearchScanPartitioned).
		Stats:  &plan.Stats{},
		ObjRef: DeepCopyObjectRef(scanNode.ObjRef),
		TableDef: &plan.TableDef{
			Name:      scanNode.TableDef.Name,
			TableType: "vector_index_scan",
			Cols:      DeepCopyColDefList(s.cols),
		},
		BindingTags: []int32{searchTag},
		// Named-snapshot read TS; DeepCopySnapshot(nil) is nil (#27927).
		ScanSnapshot: DeepCopySnapshot(scanNode.ScanSnapshot),
		IndexSearchScan: &plan.IndexSearchScan{
			SourceTable:         DeepCopyObjectRef(scanNode.ObjRef),
			SourceTableDef:      DeepCopyTableDef(scanNode.TableDef, true),
			ScanSnapshot:        DeepCopySnapshot(scanNode.ScanSnapshot),
			Index:               DeepCopyIndexDef(s.idxDef),
			QueryPayload:        DeepCopyExpr(s.vecLitArg),
			DistanceFunction:    s.origFuncName,
			Direction:           vecCtx.sortDirection,
			CandidateLimit:      DeepCopyExpr(vecCtx.limit),
			PostFilterOverFetch: postFilterOverFetch,
			AlgoOptions:         algoOptions,
			HiddenTables: []*plan.IndexHiddenTableRef{
				{Role: s.metaRole, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: s.metaDef.IndexTableName}},
				{Role: s.storageRole, Object: &plan.ObjectRef{SchemaName: scanNode.ObjRef.SchemaName, ObjName: s.idxDef.IndexTableName}},
			},
		},
	}
	setIndexSearchScanKnobs(searchNode.IndexSearchScan, vecCtx)
	searchNodeID := builder.appendNode(searchNode, ctx)

	err = builder.addBinding(searchNodeID, tree.AliasClause{Alias: tree.Identifier(indexSearchAlias(ctx, s.alias))}, ctx, "")
	if err != nil {
		return 0, err
	}

	// `distfn(col, vec) <op> K` predicates move from the scan to the search
	// node, rewritten to its score column.
	scoreColType := searchNode.TableDef.Cols[1].Typ
	newScanFilters, peeledDistFilters := builder.peelAndRewriteDistFnFilters(
		scanNode.FilterList, s.partPos, s.origFuncName,
		s.vecLitArg, searchTag, scoreColType)
	scanNode.FilterList = newScanFilters
	if len(peeledDistFilters) > 0 {
		logutil.Debugf("%s pushdown: peeled %d distance predicate(s) onto the index search scan",
			s.algo, len(peeledDistFilters))
		searchNode.FilterList = append(searchNode.FilterList, peeledDistFilters...)
	}

	// SELECT-side `origFuncName(col, vec)` calls read the score column.
	scanTag := scanNode.BindingTags[0]
	replaceProjectDistFnsWithScoreCol(projNode, childNode, scanTag,
		s.partPos, s.origFuncName, s.vecLitArg, searchTag, scoreColType)
	if childNode != nil {
		replaceDistFnExprsWithScoreCol(childNode.ProjectList, scanTag,
			s.partPos, s.origFuncName, s.vecLitArg, searchTag, scoreColType)
	}

	wherePkEqPk, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		{
			Typ: s.pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: scanTag,
					ColPos: s.pkPos,
				},
			},
		},
		{
			Typ: s.pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: searchTag,
					ColPos: 0,
				},
			},
		},
	})

	var joinNodeID int32
	if usePreFilter {
		preJoinID, ok, err := builder.buildVectorPreFilterJoin(vecCtx, vectorPreFilterInput{
			ctx:             ctx,
			scanNode:        scanNode,
			colRefCnt:       s.colRefCnt,
			idxColMap:       idxColMap,
			pkPos:           s.pkPos,
			pkType:          s.pkType,
			producerFilters: peeled,
			tableFuncTag:    searchTag,
			tableFuncNodeID: searchNodeID,
			candidateNodeID: searchNodeID,
		})
		if err != nil {
			return nodeID, err
		}
		joinNodeID = preJoinID
		if !ok && vecCtx.hasMembership {
			// The membership join cannot run after the search.
			return 0, moerr.NewInternalErrorNoCtxf("%s search cannot build the membership plan", s.algo)
		}
		if !ok {
			// The PRE shape could not be built: the filters left on the scan run after
			// the search, which then over-fetches and does not widen.
			usePreFilter = false
			searchNode.RuntimeFilterProbeList = nil
			searchNode.Stats.ForceOneCN = false
			searchNode.IndexSearchScan.PostFilterOverFetch = hasScanFilters || s.autoPost
			if iterative && hasFilterBesidesNotNull(scanNode, s.partPos) {
				if searchNode.IndexSearchScan.AlgoOptions, err = s.algoOptions(predsJSON, false); err != nil {
					return 0, err
				}
			}
		}
	}
	if !usePreFilter {
		// The join reads only the candidate rows of the base table.
		readColumnRanges(scanNode)
		joinNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{scanNode.NodeId, searchNodeID},
			JoinType: plan.Node_INNER,
			OnList:   []*Expr{wherePkEqPk},
		}, ctx)
	}

	// Limit/Offset apply after the SORT.
	scanNode.Limit = nil
	scanNode.Offset = nil

	orderByScore := []*OrderBySpec{
		{
			Expr: &Expr{
				Typ: scoreColType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: searchTag,
						ColPos: 1,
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
	}, ctx)

	// Anchored at the PROJECT above the Top-K, or at the Top-K sort itself when a
	// consumer (outer ORDER BY, join) sits between it and any project.
	remap := vectorRemapForChildProject(childNode, vecCtx.orderExpr, orderByScore[0].Expr, nil)
	return builder.spliceVectorRewrite(vecCtx, nodeID, sortByID, remap, idxColMap), nil
}

// cuvsUsesPreFilter reports whether a cagra or ivfpq search of vecCtx builds the PRE
// shape: under a membership join or a fulltext MATCH filter, and in mode=pre or
// mode=iterative when a filter is left after the INCLUDE and primary-key filters
// move into the search (hasResidual).
func (builder *QueryBuilder) cuvsUsesPreFilter(vecCtx *vectorSortContext, hasResidual bool) bool {
	if vecCtx.hasMembership || builder.scanHasMatchedFullTextFilter(vecCtx.scanNode) {
		return true
	}
	mode := vectorRankMode(vecCtx)
	return (mode == "pre" || mode == "iterative") && hasResidual
}
