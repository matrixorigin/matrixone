// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	ftplan "github.com/matrixorigin/matrixone/pkg/fulltext/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	ft2plan "github.com/matrixorigin/matrixone/pkg/fulltext2/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// The idea is as follows:
// 1. Find fulltext_match() function from projection (projNode) and filters (ScanNode)
// and then convert fulltext_match() to a fulltext index search scan.
// 2. Do INNER JOIN the search scans and source table with key doc_id
// 3. Add SORT with score key DESC unless an explicit sort replaces that order
// before any consumer observes it. An existing local SORT keeps the JOIN as its input.
// 4. Replace the fulltext_match() in project list with ColRef score of the search scan
//
// explain  select *, match(body, title) against('red')  from src where match(body) against('red');
// +------------------------------------------------------------------------------------------+
// | TP QURERY PLAN                                                                           |
// +------------------------------------------------------------------------------------------+
// | Project                                                                                  |
// |   ->  Sort                                                                               |
// |         Sort Key: mo_fulltext_alias_0.score DESC, mo_fulltext_alias_1.score DESC         |
// |         ->  Join                                                                         |
// |               Join Type: INNER                                                           |
// |               Join Cond: (src.doc_id = mo_fulltext_alias_1.doc_id)                       |
// |               ->  Table Scan on eric.src                                                 |
// |               ->  Join                                                                   |
// |                     Join Type: INNER                                                     |
// |                     Join Cond: (mo_fulltext_alias_1.doc_id = mo_fulltext_alias_0.doc_id) |
// |                     ->  Fulltext Index Scan on ftidx                                     |
// |                     ->  Fulltext Index Scan on ftidx                                     |
// +------------------------------------------------------------------------------------------+
func (builder *QueryBuilder) applyIndicesForProjectionUsingFullTextIndex(nodeID int32, projNode *plan.Node, sortNode *plan.Node, scanNode *plan.Node,
	filterids []int32, filterIndexDefs []*plan.IndexDef, projids []int32, projIndexDef []*plan.IndexDef,
	wrappedExprs []*plan.Expr, wrappedIndexDefs []*plan.IndexDef,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, orderOverwritten bool) (int32, error) {

	ctx := builder.ctxByNode[nodeID]
	// The scan can carry pagination independently of the projection. Such a
	// consumer still needs relevance order before it selects its rows.
	orderOverwritten = orderOverwritten && projNode.Limit == nil && projNode.Offset == nil &&
		scanNode.Limit == nil && scanNode.Offset == nil

	// check equal fulltext_match func and only compute once for equal function()
	eqmap := builder.findEqualFullTextMatchFunc(projNode, scanNode, projids, filterids)
	var paginationLimit, paginationOffset *plan.Expr
	if projNode.Limit != nil || projNode.Offset != nil {
		paginationLimit, paginationOffset = projNode.Limit, projNode.Offset
	}
	if scanNode.Limit != nil || scanNode.Offset != nil {
		paginationLimit, paginationOffset = scanNode.Limit, scanNode.Offset
	}
	if sortNode != nil && (sortNode.Limit != nil || sortNode.Offset != nil) {
		paginationLimit, paginationOffset = sortNode.Limit, sortNode.Offset
	}
	internalLimit, internalOffset := paginationLimit, paginationOffset
	if sortNode != nil || orderOverwritten || builder.sqlCalcFoundRows {
		// The fulltext function returns relevance order. It is not safe to
		// truncate that stream before an explicit sort on another expression.
		// SQL_CALC_FOUND_ROWS likewise needs the complete stream before its
		// top-level pagination owner runs on the coordinator. A sort that IS the
		// relevance order (score DESC) is handled post-build by
		// pushJoinFulltext2ScoreLimitFromSort, which sets the scan's CandidateLimit
		// once the join is shaped.
		internalLimit, internalOffset = nil, nil
	}

	// Covered fast path (Phase 6): a fully-covered SELECT over a single fulltext2 index
	// WITH include columns can DROP the base-table JOIN and serve pk/score/include-cols
	// straight from the fulltext2 search scan. Purely additive: when not covered, falls
	// through to the existing JOIN path below byte-for-byte.
	//
	// A wrapped MATCH that survived deduplication is by definition a DIFFERENT match than the
	// driving one, so it needs a second stream the covered path cannot produce -- skip it and
	// take the JOIN path. (A wrapped copy of the SAME match never gets here: it is deduplicated
	// away and handled by the covered path's own sweep.)
	if len(wrappedExprs) == 0 {
		if handled, herr := builder.tryApplyCoveredFulltext2(nodeID, projNode, sortNode, scanNode,
			filterids, filterIndexDefs, projids, projIndexDef, eqmap,
			paginationLimit, paginationOffset, orderOverwritten); herr != nil {
			return -1, herr
		} else if handled {
			return nodeID, nil
		}
	}

	idxID, filter_node_ids, proj_node_ids, served, err := builder.applyJoinFullTextIndices(nodeID, projNode, scanNode,
		internalLimit, internalOffset, filterids, filterIndexDefs, projids, projIndexDef,
		wrappedExprs, wrappedIndexDefs, eqmap, colRefCnt, idxColMap)
	if err != nil {
		return -1, err
	}
	// Pagination belongs to the result of the base-table/fulltext join, never
	// to the base scan and fulltext stream independently. Both inputs are
	// unordered, so paginating them separately can select disjoint subsets.
	scanNode.Limit = nil
	scanNode.Offset = nil

	if sortNode != nil {
		sortNode.Children[0] = idxID
		sortNode.Limit = DeepCopyExpr(paginationLimit)
		sortNode.Offset = DeepCopyExpr(paginationOffset)

	} else if orderOverwritten {
		projNode.Children[0] = idxID
	} else {

		// create sort node with order by score DESC

		var orderByScore []*OrderBySpec
		for _, id := range filter_node_ids {
			// A json probe is a PREFILTER the optimizer injected; its score is a
			// constant and nothing selects it, so ordering by it would sort the
			// whole result on noise. It is also unreachable from here: the probe
			// is consumed through the GROUP BY above it, which does not re-expose
			// the scan's score column.
			if builder.jsonProbeFtNodes[id] {
				continue
			}
			ftnode := builder.qry.Nodes[id]
			orderByScore = append(orderByScore, &OrderBySpec{
				Expr: &Expr{
					Typ: ftnode.TableDef.Cols[1].Typ, // score column
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: ftnode.BindingTags[0],
							ColPos: 1, // score column
						},
					},
				},
				Flag: plan.OrderBySpec_DESC,
			})
		}

		for i, id := range proj_node_ids {
			if _, ok := eqmap[int32(i)]; ok {
				// duplicate fulltext_match() found and skip it
				continue
			}

			ftnode := builder.qry.Nodes[id]
			orderByScore = append(orderByScore, &OrderBySpec{
				Expr: &Expr{
					Typ: ftnode.TableDef.Cols[1].Typ, // score column
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: ftnode.BindingTags[0],
							ColPos: 1, // score column
						},
					},
				},
				Flag: plan.OrderBySpec_DESC,
			})
		}

		// A stream built for a WRAPPED-only match appears in neither list -- there is no bare
		// MATCH position to record it against -- so `where match(...) > 0.5` reached this point
		// with no keys at all and built a SORT node that sorts by nothing: wasted buffering,
		// and rows in join order while the identical query with a bare MATCH comes back by
		// relevance. Order by every stream's score, skipping those the loops above added.
		ordered := make(map[int32]bool, len(orderByScore))
		for _, id := range filter_node_ids {
			ordered[id] = true
		}
		for i, id := range proj_node_ids {
			if _, ok := eqmap[int32(i)]; !ok {
				ordered[id] = true
			}
		}
		for _, s := range served {
			if s.nodeID < 0 || ordered[s.nodeID] || builder.jsonProbeFtNodes[s.nodeID] {
				continue
			}
			scoreExpr := builder.fullTextScoreColRef(s.nodeID)
			if scoreExpr == nil {
				continue
			}
			ordered[s.nodeID] = true
			orderByScore = append(orderByScore, &OrderBySpec{
				Expr: scoreExpr,
				Flag: plan.OrderBySpec_DESC,
			})
		}

		if len(orderByScore) == 0 {
			// Every stream was a json probe: an injected PREFILTER has no
			// relevance to rank on, and a SORT with no keys is pure buffering —
			// the same trap the wrapped-only MATCH note above describes. Keep the
			// pagination on the projection, where it was.
			projNode.Children[0] = idxID
		} else {
			sortLimit, sortOffset := paginationLimit, paginationOffset
			if builder.sqlCalcFoundRows {
				sortLimit, sortOffset = nil, nil
			}
			sortByID := builder.appendNode(&plan.Node{
				NodeType: plan.Node_SORT,
				Children: []int32{idxID},
				OrderBy:  orderByScore,
				Limit:    DeepCopyExpr(sortLimit),
				Offset:   DeepCopyExpr(sortOffset),
				SpillMem: builder.sortSpillMem,
			}, ctx)

			projNode.Children[0] = sortByID
		}
	}

	// replace the project with ColRef
	for i, id := range proj_node_ids {
		idx := projids[i]
		ftnode := builder.qry.Nodes[id]
		projNode.ProjectList[idx] = &Expr{
			Typ: ftnode.TableDef.Cols[1].Typ, // score column
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: ftnode.BindingTags[0],
					ColPos: 1, // score column
				},
			},
		}
	}

	// The loop above only rewrites projections that ARE a bare fulltext_match, because
	// projids holds the positions getFullTextMatchFromProject recognised. A MATCH WRAPPED by
	// a scalar -- `round(match(...), 3)`, `cast(match(...) as double)`, `match(...) * 100` --
	// is not at one of those positions, so it was left untouched, reached execution and threw
	// the 20105 "cannot be replaced by FULLTEXT INDEX" error even though the index scan had
	// just been built for the accompanying WHERE MATCH.
	//
	// Sweep whatever is left. This is the projection twin of the wrapped-predicate lift in
	// buildFullTextIndexScan, and the same defect the vector side fixed for wrapped distances
	// in #26961 -- which is why the walk (replaceScoreFnInExpr) is shared with it.
	//
	// Each wrapped MATCH is rewritten to the score of the scan built for THAT match, compared
	// on pattern/mode/index parts (servedFullTextScore). Rewriting by function name instead
	// would hand `round(match(body) against('world'), 3)` the relevance of the accompanying
	// `where match(body) against('hello')` -- a wrong number, silently, for every row. A MATCH
	// no scan answers is left untouched and still throws 20105 at execution.
	if len(served) > 0 {
		rewriter := builder.fullTextScoreRewriter(served)
		for i := range projNode.ProjectList {
			projNode.ProjectList[i] = replaceScoreFnInExprBy(projNode.ProjectList[i], rewriter)
		}
	}
	return nodeID, nil
}

// mysql> explain select count(*) from src where match(title, body) against('d');
// +----------------------------------------------------------------+
// | TP QURERY PLAN                                                 |
// +----------------------------------------------------------------+
// | Project                                                        |
// |   ->  Aggregate                                                |
// |         Aggregate Functions: starcount(1)                      |
// |         ->  Join                                               |
// |               Join Type: INNER                                 |
// |               Join Cond: (src.id = mo_fulltext_alias_0.doc_id) |
// |               ->  Table Scan on eric.src                       |
// |               ->  Fulltext Index Scan on ftidx                 |
// +----------------------------------------------------------------+
func (builder *QueryBuilder) applyIndicesForAggUsingFullTextIndex(nodeID int32, projNode *plan.Node, aggNode *plan.Node, scanNode *plan.Node,
	filterids []int32, filterIndexDefs []*plan.IndexDef,
	wrappedExprs []*plan.Expr, wrappedIndexDefs []*plan.IndexDef,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	var err error

	projids := make([]int32, 0)
	projIndexDefs := make([]*plan.IndexDef, 0)

	eqmap := make(map[int32]int32)

	idxID, _, _, served, err := builder.applyJoinFullTextIndices(nodeID, projNode, scanNode,
		scanNode.Limit, scanNode.Offset, filterids, filterIndexDefs, projids, projIndexDefs,
		wrappedExprs, wrappedIndexDefs, eqmap, colRefCnt, idxColMap)
	if err != nil {
		return -1, err
	}
	joinNode := builder.qry.Nodes[idxID]
	joinNode.Limit = DeepCopyExpr(scanNode.Limit)
	joinNode.Offset = DeepCopyExpr(scanNode.Offset)
	scanNode.Limit = nil
	scanNode.Offset = nil

	aggNode.Children[0] = idxID

	// A MATCH that appears INSIDE the aggregate node -- max(match(...)), group_concat(... order by
	// match(...)) in AggList, or GROUP BY match(...) in GroupBy -- is served by the index scan just
	// built, but reparenting the child alone leaves the raw fulltext_match in those expressions, which
	// throws 20105 at execution (#28681). Rewrite it to the score column the join now produces, exactly
	// as the projection path does for ProjectList (replaceScoreFnInExprBy recurses through the
	// aggregate's args, incl. group_concat's order-by, so every served MATCH is replaced).
	if len(served) > 0 {
		rewriter := builder.fullTextScoreRewriter(served)
		for i := range aggNode.AggList {
			aggNode.AggList[i] = replaceScoreFnInExprBy(aggNode.AggList[i], rewriter)
		}
		for i := range aggNode.GroupBy {
			aggNode.GroupBy[i] = replaceScoreFnInExprBy(aggNode.GroupBy[i], rewriter)
		}
	}

	return nodeID, nil
}

// resolveScanNodeUnderWindow finds the base TABLE_SCAN carrying the WHERE-clause MATCH beneath a
// WINDOW node. OVER(PARTITION BY ...) makes the binder insert a Node_PARTITION between the window
// and the scan (appendWindowNode), and a single-input PROJECT may also sit in between; both are
// passthroughs to descend. A WINDOW child that is itself a WINDOW is NOT descended: stacked
// windows are rewritten innermost-first by post-order recursion.
func (builder *QueryBuilder) resolveScanNodeUnderWindow(node *plan.Node) *plan.Node {
	for node != nil {
		switch {
		case node.NodeType == plan.Node_TABLE_SCAN:
			if node.TableDef != nil && node.TableDef.Indexes != nil {
				return node
			}
			return nil
		case (node.NodeType == plan.Node_PARTITION || node.NodeType == plan.Node_PROJECT) && len(node.Children) == 1:
			node = builder.qry.Nodes[node.Children[0]]
		default:
			return nil
		}
	}
	return nil
}

// rewriteWindowMatchesFromServed replaces a fulltext_match inside a WINDOW's own spec (a
// window-function argument or its OVER clause in WinSpecList), inside the WINDOW's post-evaluation
// FilterList (a predicate that survives predicate-pushdown onto the window because it also
// references a window column, e.g. `rn = 1 OR score > 0` -- Node_WINDOW runs compileRestrict on it
// AFTER compileWin), and inside the PARTITION node the binder places under it for
// OVER(PARTITION BY ...), with the score column of an index scan already served
// (builder.ftJoinServed). servedFullTextScoreSameTable is binding-tag-aware, so a MATCH no served
// scan answers is left intact and still raises 20105.
func (builder *QueryBuilder) rewriteWindowMatchesFromServed(windowNode *plan.Node) {
	if windowNode == nil || len(builder.ftJoinServed) == 0 {
		return
	}
	rewriter := func(fn *plan.Function) *plan.Expr {
		return builder.servedFullTextScoreSameTable(fn, builder.ftJoinServed)
	}
	for i := range windowNode.WinSpecList {
		if exprCallsFunc(windowNode.WinSpecList[i], "fulltext_match") {
			windowNode.WinSpecList[i] = replaceScoreFnInExprBy(windowNode.WinSpecList[i], rewriter)
		}
	}
	builder.rewriteServedMatchesInFilterList(windowNode)
	if len(windowNode.Children) == 1 {
		if child := builder.qry.Nodes[windowNode.Children[0]]; child != nil && child.NodeType == plan.Node_PARTITION {
			for _, ob := range child.OrderBy {
				if ob != nil && exprCallsFunc(ob.Expr, "fulltext_match") {
					ob.Expr = replaceScoreFnInExprBy(ob.Expr, rewriter)
				}
			}
		}
	}
}

// rewriteServedMatchesInFilterList rewrites every served fulltext_match in a node's FilterList to the
// score column of the index scan that answers it (builder.ftJoinServed), binding-tag-aware. It backs
// two post-window predicates: the WINDOW's own FilterList (a predicate kept on the window because it
// also references a window column, e.g. `rn = 1 OR score > 0`) and the independent Node_FILTER that
// predicate pushdown may leave ABOVE a WINDOW -- a `score > 0` it cannot move below the window because
// it neither references a window column nor pushes onto the partition keys. The node keeps its place,
// so evaluation stays post-window. A MATCH no served scan answers is left intact and still raises
// 20105 (#28974 P2).
func (builder *QueryBuilder) rewriteServedMatchesInFilterList(node *plan.Node) {
	if node == nil || len(builder.ftJoinServed) == 0 {
		return
	}
	rewriter := func(fn *plan.Function) *plan.Expr {
		return builder.servedFullTextScoreSameTable(fn, builder.ftJoinServed)
	}
	for i := range node.FilterList {
		if exprCallsFunc(node.FilterList[i], "fulltext_match") {
			predicate, err := fullTextPredicateAsBool(builder.GetContext(), node.FilterList[i])
			if err != nil {
				continue
			}
			replaced := replaceScoreFnInExprBy(predicate, rewriter)
			if predicate != node.FilterList[i] && replaced == predicate {
				continue
			}
			node.FilterList[i] = replaced
		}
	}
}

// applyIndicesForWindowUsingFullTextIndex rewrites a WINDOW -> [PARTITION ->] SCAN(MATCH) shape
// (#28974). The scan carries the WHERE-clause fulltext_match; build the index-scan join for those
// MATCHes and reparent the scan's immediate parent onto it, mirroring the aggregate path.
func (builder *QueryBuilder) applyIndicesForWindowUsingFullTextIndex(nodeID int32, windowNode *plan.Node, scanNode *plan.Node,
	filterids []int32, filterIndexDefs []*plan.IndexDef,
	wrappedExprs []*plan.Expr, wrappedIndexDefs []*plan.IndexDef,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	var err error

	projids := make([]int32, 0)
	projIndexDefs := make([]*plan.IndexDef, 0)
	eqmap := make(map[int32]int32)

	idxID, _, _, served, err := builder.applyJoinFullTextIndices(nodeID, nil, scanNode,
		scanNode.Limit, scanNode.Offset, filterids, filterIndexDefs, projids, projIndexDefs,
		wrappedExprs, wrappedIndexDefs, eqmap, colRefCnt, idxColMap)
	if err != nil {
		return -1, err
	}
	joinNode := builder.qry.Nodes[idxID]
	joinNode.Limit = DeepCopyExpr(scanNode.Limit)
	joinNode.Offset = DeepCopyExpr(scanNode.Offset)
	scanNode.Limit = nil
	scanNode.Offset = nil

	// Reparent the scan's immediate parent onto the index-scan join. With OVER(PARTITION BY ...) a
	// Node_PARTITION (and any single-input PROJECT) sits between the window and the scan, so the
	// join must attach below it -- hardcoding windowNode.Children[0] would drop the partition.
	for parent := windowNode; parent != nil; {
		childID := parent.Children[0]
		if childID == scanNode.NodeId {
			parent.Children[0] = idxID
			break
		}
		parent = builder.qry.Nodes[childID]
	}

	// Publish the served scores so the PROJECT/SORT above the window (resolveProjectMatchesOverJoin)
	// and any stacked outer window resolve a MATCH they carry to the score column instead of leaving
	// a raw fulltext_match that reaches execution as 20105.
	builder.ftJoinServed = append(builder.ftJoinServed, served...)

	// This window's own spec, and the partition node between it and the scan, may reference the
	// MATCHes just served.
	builder.rewriteWindowMatchesFromServed(windowNode)

	return nodeID, nil
}

// buildFullTextMatchSearchScan is the shared search construction boundary. Callers
// provide only their own pruning predicates; nil filters and empty includePreds
// construct the complete score stream required by Boolean composition.
func (builder *QueryBuilder) buildFullTextMatchSearchScan(ctx *BindContext, scanNode *plan.Node,
	idxdef *plan.IndexDef, fn *plan.Function, wrappedMatchFilters []*plan.Expr, includePreds string) (int32, int64, error) {
	idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(
		scanNode.ObjRef, idxdef.IndexTableName, scanNode.ScanSnapshot, nil)
	if err != nil {
		return -1, 0, err
	}
	if idxObjRef == nil || idxTableDef == nil {
		return -1, 0, moerr.NewInternalErrorf(
			builder.GetContext(), "resolved fulltext index table %q without catalog metadata", idxdef.IndexTableName)
	}

	idxtblname := sqlquote.QualifiedIdent(idxObjRef.SchemaName, idxObjRef.ObjName)
	srctblname := sqlquote.QualifiedIdent(scanNode.ObjRef.SchemaName, scanNode.ObjRef.ObjName)

	params := idxdef.IndexAlgoParams

	modeLit := fn.Args[1].GetLit()
	if modeLit == nil {
		return -1, 0, moerr.NewInvalidInput(builder.GetContext(), "fulltext search mode must be a constant")
	}
	mode := modeLit.GetI64Val()

	// Dispatch the per-match search scan by the resolved index's algo: fulltext2 or
	// classic fulltext. Both emit the same
	// (doc_id, score) shape and take the search pattern as an EXPRESSION (fn.Args[0]),
	// so a prepared-statement '?' pattern flows through either path unchanged. This
	// 2-member dispatch stays inline (not an index-plugin hook) because building the
	// node needs QueryBuilder internals a plugin sub-package must not import.
	var curr_ftnode_id int32
	if catalog.IsFullText2IndexAlgo(idxdef.IndexAlgo) {
		cfg, cfgErr := builder.buildFulltext2SearchCfg(scanNode, idxdef, mode)
		if cfgErr != nil {
			return -1, 0, cfgErr
		}
		opts := ft2plan.ScanOptions{Config: cfg, Mode: mode}
		// Push this stream's score bounds into the engine: fulltext2 scores documents
		// itself, so it can drop out-of-range ones before they cross into the join. Taken
		// from the predicates the lift moved above the join -- they stay there too, so the
		// pushed (deliberately widened) range can only ever remove work, not rows.
		if rng := builder.fulltext2ScoreRangeFromFilters(wrappedMatchFilters, fn); rng != nil {
			rb, rerr := json.Marshal(rng)
			if rerr != nil {
				return -1, 0, rerr
			}
			opts.ScoreRange = string(rb)
		}
		// Attach the peeled INCLUDE/pk predicate JSON to the DRIVING scan (i==0). With
		// multiple MATCHes the JOIN #1 doc_id intersection propagates the filter, so one
		// filtered stream constrains the whole result — the predicate need only ride the
		// driving stream.
		opts.IncludePreds = includePreds
		// The zero-relevance guard for a threshold only known at EXECUTE.
		guard, gerr := builder.fulltextRuntimeScoreGuard(wrappedMatchFilters, fn)
		if gerr != nil {
			return -1, 0, gerr
		}
		// pattern (fn.Args[0]) may be a bound '?' parameter.
		curr_ftnode_id, err = builder.buildFulltext2SearchScan(
			ctx, scanNode, idxdef, opts, fn.Args[0], guard, ft2SearchBaseColDefs())
		if err != nil {
			return -1, 0, err
		}
	} else {
		// A literal pattern is pre-compiled to the index-scan SQL now; a runtime
		// pattern expression (prepared '?') leaves sql empty and compiles at exec.
		sql := ""
		if patternLit := fn.Args[0].GetLit(); patternLit != nil {
			fullTextSQL, sqlErr := builder.getFullTextIndexScanSql(params, idxtblname, patternLit.GetSval(), mode)
			if sqlErr != nil {
				return -1, 0, sqlErr
			}
			sql = fullTextSQL
		}

		// The zero-relevance guard for a threshold only known at EXECUTE. See
		// fulltextRuntimeScoreGuard.
		guard, gerr := builder.fulltextRuntimeScoreGuard(wrappedMatchFilters, fn)
		if gerr != nil {
			return -1, 0, gerr
		}
		// pattern (fn.Args[0]) may be a bound '?' parameter.
		curr_ftnode_id, err = builder.buildFullTextSearchScan(ctx, scanNode, idxdef, idxObjRef,
			ftplan.ScanOptions{SourceTable: srctblname, IndexTable: idxtblname, Mode: mode},
			fn.Args[0], guard, sql)
		if err != nil {
			return -1, 0, err
		}
	}
	return curr_ftnode_id, mode, nil
}

func (builder *QueryBuilder) applyJoinFullTextIndices(nodeID int32, projNode *plan.Node, scanNode *plan.Node,
	paginationLimit, paginationOffset *plan.Expr,
	filterids []int32, filter_indexDefs []*plan.IndexDef,
	projids []int32, proj_indexDefs []*plan.IndexDef,
	wrappedExprs []*plan.Expr, wrapped_indexDefs []*plan.IndexDef, eqmap map[int32]int32,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, []int32, []int32, []fulltextServedMatch, error) {

	ctx := builder.ctxByNode[nodeID]

	var pkPos = scanNode.TableDef.Name2ColIndex[scanNode.TableDef.Pkey.PkeyColName]
	var pkType = scanNode.TableDef.Cols[pkPos].Typ

	var ret_filter_node_ids = make([]int32, len(filterids))
	var ret_proj_node_ids = make([]int32, len(projids))

	indexDefs := make([]*plan.IndexDef, 0)
	// copy filters and then delete the fulltext_match from scanNode.FilterList
	ft_filters := make([]*plan.Expr, 0)
	for _, id := range filterids {
		ft_filters = append(ft_filters, scanNode.FilterList[id])
	}

	// remove the fulltext_match filter from TABLE_SCAN
	for i := len(filterids) - 1; i >= 0; i-- {
		ftid := filterids[i]
		scanNode.FilterList = append(scanNode.FilterList[:ftid], scanNode.FilterList[ftid+1:]...)
	}

	indexDefs = append(indexDefs, filter_indexDefs...)

	// Check Equal fulltext_match function
	ret_proj_node_ids_map := make(map[int32]int32)

	proj_offset := len(filterids)
	for i, id := range projids {

		eqfid, ok := eqmap[int32(i)]
		if ok {
			// equivalent filter found
			ret_proj_node_ids_map[eqfid] = int32(i)
		} else {
			// proj filter not match with filter list so add to ft_filters
			// and append the corresponding ret_proj_node_ids position
			ftlen := len(ft_filters)
			ret_proj_node_ids_map[int32(ftlen)] = int32(i)
			ft_filters = append(ft_filters, projNode.ProjectList[id])
			indexDefs = append(indexDefs, proj_indexDefs[i])
		}
	}

	// Wrapped MATCHes that no bare match already covers get a stream of their own. They are
	// recorded nowhere else: unlike the filter and projection matches they have no position to
	// map a node id back to, because the expression holding them is rewritten by argument
	// (served) rather than replaced wholesale. Appending them last keeps the filter/projection
	// index arithmetic above untouched.
	extraStart := len(ft_filters)
	ft_filters = append(ft_filters, wrappedExprs...)
	indexDefs = append(indexDefs, wrapped_indexDefs...)

	// ft_filters is now the complete set of MATCHes this rewrite will build an index scan for.
	// Record them; the node ids are filled in by the build loop below, after which served
	// answers "which scan, if any, produces the score for THIS match".
	served := make([]fulltextServedMatch, len(ft_filters))
	for i, expr := range ft_filters {
		served[i] = fulltextServedMatch{fn: expr.GetF(), nodeID: -1}
	}

	// Predicates that WRAP a MATCH rather than being one -- `MATCH(...) > 0`, or a filter on a
	// projected score alias that inlining substituted back into its definition -- are invisible
	// to getFullTextMatchFiltersFromScanNode, which only recognises a bare fulltext_match. Left
	// on the scan they survive the rewrite and throw at execution, even though the index scan
	// was built right beside them:
	//
	//	Join
	//	  Table Scan   Filter Cond: (fulltext_match('hello', 0, body) > 0)   <- throws
	//	  Fulltext Index Scan on ftidx                                       <- index IS used
	//
	// Take them off the scan here; they are re-attached above the join once the score column
	// exists, with each inner MATCH rewritten to reference the scan built for THAT match.
	// Removing them before the pushdown decision below is deliberate: a predicate needing the
	// score can never be pushed into the index scan, so it must not make the pre-filter path
	// look worthwhile.
	//
	// Only predicates whose every MATCH is served are lifted. A predicate mentioning a MATCH no
	// scan answers stays on the scan and throws exactly as it does today -- lifting it would
	// either report another match's score or strand a half-rewritten expression below the join.
	//
	// Same defect the vector side fixed for wrapped distances in #26961; the recursive
	// replacement is shared with it (replaceScoreFnInExprBy).
	wrappedMatchFilters := make([]*plan.Expr, 0)
	servedByFn := func(fn *plan.Function) bool { return builder.isServedFullTextMatch(fn, served) }
	kept := scanNode.FilterList[:0]
	for _, expr := range scanNode.FilterList {
		if exprCallsFunc(expr, "fulltext_match") && !hasUnservedFullTextMatch(expr, servedByFn) {
			wrappedMatchFilters = append(wrappedMatchFilters, expr)
			continue
		}
		kept = append(kept, expr)
	}
	scanNode.FilterList = kept

	// fulltext2 INCLUDE/pk prefilter pushdown: when the driving index is a fulltext2 index
	// WITH INCLUDE columns, peel the WHERE predicates on those INCLUDE columns (and the pk)
	// out of scanNode.FilterList into the ivfpq-aligned predicate JSON, which the fulltext2 search reader
	// evaluates against the stored per-doc values inside the WAND walk (bounding the pushed
	// LIMIT to the filtered set). Reusing buildFilterPredicateJSON keeps this correctness-safe:
	// it peels only NUMERIC + pk predicates exactly and leaves varchar/others residual (so a
	// collation-sensitive string filter stays on the existing scan path — no wrong results).
	// The pushdown and candidate-limit decisions below see only the residual filters, so the
	// pre-filter second-scan is skipped when no residual filter remains.
	allFilters := append([]*plan.Expr(nil), scanNode.FilterList...)
	var ft2PredsJSON string
	if len(indexDefs) > 0 && catalog.IsFullText2IndexAlgo(indexDefs[0].IndexAlgo) {
		if incCols := indexDefIncludedColumnsBestEffort(indexDefs[0]); len(incCols) > 0 {
			pkColName := fulltext2PeelablePkColName(scanNode) // "" for a non-evaluable pk type
			preds, serialized, residual, perr := buildFilterPredicateJSON(scanNode.FilterList, scanNode, incCols, pkColName, true)
			if perr == nil && len(serialized) > 0 {
				ft2PredsJSON = preds
				scanNode.FilterList = residual
			}
		}
	}

	// Resolve the residual-WHERE prefilter before deciding whether the internal
	// fulltext stream may keep only LIMIT+OFFSET candidates. The early LIMIT is
	// correctness-safe only when that prefilter is exact.
	pushdownEnabled := len(scanNode.FilterList) > 0
	if pushdownEnabled && types.T(pkType.Id).IsInteger() &&
		!localProtocolEnablesSortedMembershipFilter(builder.compCtx.GetProcess().GetService()) {
		pushdownEnabled = false
	}
	if pushdownEnabled {
		if val, err := builder.compCtx.ResolveVariable("fulltext_bloom_filter_pushdown", true, false); err == nil {
			if v, ok := val.(int8); ok && v == 0 {
				pushdownEnabled = false
			}
		}
	}
	if pushdownEnabled {
		for _, filter := range scanNode.FilterList {
			if containsVolatileFunction(filter) {
				// The prefilter topology evaluates residual filters in both the
				// candidate scan and the final scan. A volatile predicate can
				// produce different results in those evaluations, so it cannot
				// safely participate in candidate-limit pushdown.
				pushdownEnabled = false
				break
			}
		}
	}

	exactPrefilter := docfilter.SupportsBitset(types.T(pkType.Id).ToType())

	// A lifted wrapped-MATCH predicate counts here exactly like a filter left on the scan. It
	// runs above the join, so limiting the stream below it can under-fill the final result.
	limitRuleOK, limitLiteralOnly := builder.fullTextCandidateLimitRule(
		scanNode, wrappedMatchFilters, ft_filters, indexDefs, pushdownEnabled, exactPrefilter)
	limitExpr := candidateLimitForRule(limitRuleOK, limitLiteralOnly, paginationLimit, paginationOffset)
	drivingSearchID := int32(-1)

	// The search evaluates the peeled predicates on index-time values, so the base scans
	// re-check every filter on current values.
	scanNode.FilterList = allFilters

	// buildFullTextIndexScan
	var last_node_id int32
	var last_ftnode_pkcol *Expr

	for i := 0; i < len(ft_filters); i++ {
		ftidxscan := ft_filters[i]
		idxdef := indexDefs[i]
		fn := ftidxscan.GetF()
		aliasName := fmt.Sprintf("mo_fulltext_alias_%d", i)
		includePreds := ""
		if i == 0 {
			includePreds = ft2PredsJSON
		}
		curr_ftnode_id, mode, err := builder.buildFullTextMatchSearchScan(ctx, scanNode, idxdef, fn, wrappedMatchFilters, includePreds)
		if err != nil {
			return -1, nil, nil, nil, err
		}
		// this scan answers ft_filters[i]; wrapped MATCHes equal to it now resolve to its score
		served[i].nodeID = curr_ftnode_id

		// save the created fulltext node to either filter or projection
		// check equal fulltext_match() and return node id to correct project position
		if i >= extraStart {
			// a wrapped-only match: served[i] above is its whole record
		} else if i < proj_offset {
			v, ok := ret_proj_node_ids_map[int32(i)]
			if ok {
				// equal fulltext_match() in proj and filter
				ret_proj_node_ids[v] = curr_ftnode_id
			}
			ret_filter_node_ids[i] = curr_ftnode_id
		} else {
			v, ok := ret_proj_node_ids_map[int32(i)]
			if ok {
				// remaining fulltext_match() should have its position from reverse_eqmap too
				ret_proj_node_ids[v] = curr_ftnode_id

			} else {
				return -1, nil, nil, nil, moerr.NewInternalError(builder.GetContext(), "Invalid ret_proj_node_ids_map")
			}
		}

		curr_ftnode := builder.qry.Nodes[curr_ftnode_id]
		curr_ftnode_tag := curr_ftnode.BindingTags[0]
		for colPos, colDef := range curr_ftnode.TableDef.Cols {
			builder.nameByColRef[[2]int32{curr_ftnode_tag, int32(colPos)}] = aliasName + "." + colDef.Name
		}
		curr_ftnode_pkcol := &Expr{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: curr_ftnode_tag, // last idxTbl (may be join) relPos
					ColPos: 0,               // idxTbl.pk
				},
			},
		}

		// pushdown limit; a fulltext search over-fetches for the candidates the base-table join
		// drops, a fulltext2 search asks for the limit (2026-12-11)
		if limitExpr != nil {
			curr_ftnode.IndexSearchScan.CandidateLimit = DeepCopyExpr(limitExpr)
			curr_ftnode.IndexSearchScan.PostFilterOverFetch = !catalog.IsFullText2IndexAlgo(idxdef.IndexAlgo)
		}
		if i == 0 {
			drivingSearchID = curr_ftnode_id
		}

		// change doc_id type to the primary type here
		curr_ftnode.TableDef.Cols[0].Typ.Id = pkType.Id
		curr_ftnode.TableDef.Cols[0].Typ.Width = pkType.Width
		curr_ftnode.TableDef.Cols[0].Typ.Scale = pkType.Scale
		curr_ftnode.TableDef.Cols[0].Typ.Charset = pkType.Charset
		curr_ftnode.TableDef.Cols[0].Typ.CollationVersion = pkType.CollationVersion
		curr_ftnode.TableDef.Cols[0].Typ.CollationCoercibility = pkType.CollationCoercibility
		curr_ftnode.TableDef.Cols[0].Typ.CollationCoercibilitySet = pkType.CollationCoercibilitySet
		curr_ftnode.TableDef.Cols[0].Typ.CollationMergeConflict = pkType.CollationMergeConflict

		// A json probe walks its terms one at a time rather than merging them
		// (fulltext2/jsonprobe.go explains why: a range covers most of a key's
		// vocabulary, and merging would hold a cursor per term). So it emits a
		// doc once per matching term, and the pk below feeds an INNER JOIN,
		// where a repeated pk multiplies base-table rows. Group by the doc id to
		// collapse them — the aggregate already spills and is already tested.
		if mode == fulltext2.JSONProbeMode {
			// An async index only reflects commits up to the generation the operator searches. The
			// operator SELF-COMPLETES: it unions a table_changes tail over (searched, snapshot]
			// internally (there is no UNION arm here), binding the lower bound to the generation it
			// actually searched at runtime; the group-by dedup below collapses pks the bulk and tail
			// share, and the base scan re-checks the json predicate on current values. Publish the
			// reconstructed tail SQL on the scan node's Stats.Sql so EXPLAIN (Verbose) shows it -- the
			// internally-run tail is visible, not a black box.
			// displaySQL is empty when the index was caught up as of planning (the tail is expected
			// not to run); only surface the tail SQL in EXPLAIN when it is expected to execute.
			if info, ok := builder.jsonProbeTail[scanNode.NodeId]; ok && info.displaySQL != "" {
				if curr_ftnode.Stats == nil {
					curr_ftnode.Stats = &plan.Stats{}
				}
				curr_ftnode.Stats.Sql = info.displaySQL
			}
			curr_ftnode_id, curr_ftnode_pkcol = builder.dedupFulltextDocIDs(ctx, curr_ftnode_id, curr_ftnode_pkcol)
		}

		if i > 0 {
			// JOIN last_node_id and curr_ftnode_id
			// JOIN INNER with children (curr_ftnode_id, last_node_id)

			// oncond
			wherePkEqPk, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
				curr_ftnode_pkcol, last_ftnode_pkcol,
			})

			last_node_id = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{curr_ftnode_id, last_node_id},
				JoinType: plan.Node_INNER,
				OnList:   []*Expr{wherePkEqPk},
			}, ctx)

		} else {
			last_node_id = curr_ftnode_id
		}
		last_ftnode_pkcol = DeepCopyExpr(curr_ftnode_pkcol)

	}

	// Determine join structure based on whether scanNode still has non-fulltext filters.
	// When filters remain, use pre-filter pushdown (nested JOIN + runtime filter)
	// to reduce the number of doc_ids that the fulltext search scan must process.
	var joinnodeID int32

	if pushdownEnabled {
		// Pre-filter pushdown mode:
		//   outerJoin( scanNode, innerJoin( ft_func_chain, secondScanProject ) )
		//
		// 1) Copy scanNode as secondScanNode with only PK output
		// 2) Inner join ft_func_chain with secondScanProject + BloomFilter runtime filter
		// 3) Outer join original scanNode with inner join result + IN-list runtime filter

		// secondScanNode: copy original scanNode for pre-filter
		secondScanNodeID := builder.copyNode(ctx, scanNode.NodeId)
		secondScanNode := builder.qry.Nodes[secondScanNodeID]
		baseSecondScan := secondScanNode

		oldTag := secondScanNode.BindingTags[0]
		builder.rebindScanNode(secondScanNode)
		newTag := secondScanNode.BindingTags[0]

		if oldTag != newTag {
			for key, value := range colRefCnt {
				if key[0] == oldTag {
					colRefCnt[[2]int32{newTag, key[1]}] = value
				}
			}
			for key, value := range idxColMap {
				if key[0] == oldTag {
					idxColMap[[2]int32{newTag, key[1]}] = DeepCopyExpr(value)
				}
			}
		}

		if builder.canApplyRegularIndex(secondScanNode) {
			var err error
			secondScanNodeID, err = builder.applyIndicesForFilters(secondScanNodeID, secondScanNode, colRefCnt, idxColMap)
			if err != nil {
				return 0, nil, nil, nil, err
			}
			secondScanNode = builder.qry.Nodes[secondScanNodeID]
		}

		secondScanNode.Limit = nil
		secondScanNode.Offset = nil

		// PROJECT node above secondScanNode: output only PK column
		secondProjectTag := builder.genNewBindTag()
		secondPkExpr := builder.buildPkExprFromNode(secondScanNodeID, pkType, scanNode.TableDef.Pkey.PkeyColName)
		if secondPkExpr == nil {
			secondPkExpr = &plan.Expr{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: baseSecondScan.BindingTags[0],
						ColPos: pkPos,
						Name:   scanNode.TableDef.Cols[pkPos].Name,
					},
				},
			}
		}
		secondProjectNodeID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{secondScanNodeID},
			ProjectList: []*plan.Expr{secondPkExpr},
			BindingTags: []int32{secondProjectTag},
		}, ctx)

		// Inner join: (ft_func_chain JOIN secondScanProject)
		innerJoinOn, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: last_ftnode_pkcol.GetCol().RelPos,
						ColPos: 0,
					},
				},
			},
			{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: secondProjectTag,
						ColPos: 0,
					},
				},
			},
		})

		innerJoinNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{last_node_id, secondProjectNodeID},
			JoinType: plan.Node_INNER,
			OnList:   []*Expr{innerJoinOn},
		}, ctx)

		// BloomFilter runtime filter: secondScan(build) -> all ft_func(probe)
		innerJoinNode := builder.qry.Nodes[innerJoinNodeID]

		// Collect the unique ft_func node IDs on the probe spine of innerJoin. A probe
		// on a build side of the ft join chain waits for a filter that innerJoin's
		// build has not produced yet, so those ft_func nodes run unfiltered.
		probeSpine := builder.probeSpineNodeIDs(last_node_id)
		allFtNodeIDs := make([]int32, 0, len(ret_filter_node_ids)+len(ret_proj_node_ids))
		seen := make(map[int32]bool)
		for _, ids := range [][]int32{ret_filter_node_ids, ret_proj_node_ids} {
			for _, id := range ids {
				if !seen[id] && probeSpine[id] {
					seen[id] = true
					allFtNodeIDs = append(allFtNodeIDs, id)
				}
			}
		}

		// For each ft_func node, create an independent BF build/probe pair
		for _, ftNodeID := range allFtNodeIDs {
			tag := builder.genNewMsgTag()
			ftNode := builder.qry.Nodes[ftNodeID]

			bExpr := &plan.Expr{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: secondProjectTag,
						ColPos: 0,
					},
				},
			}
			bSpec := MakeRuntimeFilter(tag, false, 0, bExpr, false)
			bSpec.UseMembershipFilter = true
			innerJoinNode.RuntimeFilterBuildList = append(innerJoinNode.RuntimeFilterBuildList, bSpec)

			pExpr := &plan.Expr{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: ftNode.BindingTags[0],
						ColPos: 0,
					},
				},
			}
			pSpec := MakeRuntimeFilter(tag, false, 0, pExpr, false)
			pSpec.UseMembershipFilter = true
			ftNode.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{pSpec}
		}

		// Outer join: (scanNode JOIN innerJoin)
		outerOn, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: scanNode.BindingTags[0],
						ColPos: pkPos,
					},
				},
			},
			{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: last_ftnode_pkcol.GetCol().RelPos,
						ColPos: 0,
					},
				},
			},
		})

		// The join reads only the candidate rows of the base table; the copied scan
		// reads the whole table.
		readColumnRanges(scanNode)
		outerJoinNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{scanNode.NodeId, innerJoinNodeID},
			JoinType: plan.Node_INNER,
			OnList:   []*Expr{outerOn},
		}, ctx)

		// IN-list runtime filter: innerJoin(build) -> scanNode(probe)
		rfTag2 := builder.genNewMsgTag()

		probeExpr2 := &plan.Expr{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: scanNode.BindingTags[0],
					ColPos: pkPos,
				},
			},
		}
		buildExpr2 := &plan.Expr{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: -1,
					ColPos: 0,
				},
			},
		}
		const unlimitedInFilterCard = int32(1<<31 - 1)
		outerJoinNode := builder.qry.Nodes[outerJoinNodeID]
		probeSpec2, buildSpec2, hasRuntimeFilter := builder.makeExactRuntimeFilterPair(
			rfTag2,
			false,
			unlimitedInFilterCard,
			probeExpr2,
			buildExpr2,
			false,
		)
		if hasRuntimeFilter {
			scanNode.RuntimeFilterProbeList = append(
				scanNode.RuntimeFilterProbeList, probeSpec2)
			outerJoinNode.RuntimeFilterBuildList = append(
				outerJoinNode.RuntimeFilterBuildList, buildSpec2)
		}

		joinnodeID = outerJoinNodeID
	} else {
		// No extra filters: simple JOIN (scanNode, ft_func_chain)
		wherePkEqPk, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: scanNode.BindingTags[0],
						ColPos: pkPos, // tbl.pk
					},
				},
			},
			{
				Typ: pkType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: last_ftnode_pkcol.GetCol().RelPos, // last idxTbl (may be join) relPos
						ColPos: 0,                                 // idxTbl.pk
					},
				},
			},
		})

		// The join reads only the candidate rows of the base table.
		readColumnRanges(scanNode)
		joinnodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{scanNode.NodeId, last_node_id},
			JoinType: plan.Node_INNER,
			OnList:   []*Expr{wherePkEqPk},
		}, ctx)
	}

	if limitRuleOK && drivingSearchID >= 0 {
		if builder.fulltextBoundableJoins == nil {
			builder.fulltextBoundableJoins = make(map[int32]fulltextBoundableJoin)
		}
		builder.fulltextBoundableJoins[joinnodeID] = fulltextBoundableJoin{
			search:      drivingSearchID,
			literalOnly: limitLiteralOnly,
		}
	}

	// Clear Limit/Offset from scanNode when pushdown is enabled
	// (they should be applied after SORT)
	// Note: caller (applyIndicesForProjectionUsingFullTextIndex) may still need
	// scanNode.Limit to set up the SORT node, so we don't clear it here.
	// The caller is responsible for clearing scanNode.Limit/Offset after using it.

	// Re-attach the wrapped-MATCH predicates lifted off the scan, now that the index scan's
	// score column exists. They go on the JOIN: the score is produced by the table function, so
	// the predicate cannot be evaluated below the join that brings the two together.
	if len(wrappedMatchFilters) > 0 {
		// Each MATCH is rewritten to the score of the scan built for THAT match, so a predicate
		// may reference several different streams; all of them are below this join.
		servedByScore := func(fn *plan.Function) bool { return builder.servedFullTextScore(fn, served) != nil }
		rewriter := builder.fullTextScoreRewriter(served)
		rewritten := make([]*plan.Expr, 0, len(wrappedMatchFilters))
		for _, expr := range wrappedMatchFilters {
			if builder.qry.Nodes[joinnodeID] == nil || hasUnservedFullTextMatch(expr, servedByScore) {
				// Score column unresolvable after all: put it back untouched rather than drop
				// the predicate (which would silently widen the result set) or leave it half
				// rewritten. It throws at execution exactly as it did before the lift.
				scanNode.FilterList = append(scanNode.FilterList, expr)
				continue
			}
			rewritten = append(rewritten, replaceScoreFnInExprBy(expr, rewriter))
		}
		if len(rewritten) > 0 {
			// A FILTER node above the join, NOT joinNode.FilterList. Nothing in the planner
			// puts a FilterList on a Node_JOIN and nothing evaluates one: EXPLAIN happily
			// prints `Filter Cond:` for it, so the plan LOOKS right while the predicate is
			// never applied. That silently returned rows the predicate excludes -- strictly
			// worse than the error this lift replaced, and invisible to any test whose
			// threshold every matching row passes (`sc > 0`). Use the node type the executor
			// actually runs.
			joinnodeID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{joinnodeID},
				FilterList: rewritten,
			}, ctx)
		}
	}

	if err := builder.recordPreparedPluginDependencies(scanNode); err != nil {
		return -1, nil, nil, nil, err
	}
	return joinnodeID, ret_filter_node_ids, ret_proj_node_ids, served, nil
}

// fullTextCandidateLimitRule reports whether the fulltext search may be bounded by the
// result LIMIT+OFFSET and whether that LIMIT must be a literal. The residual-filter case is
// admitted at plan time, so prepared or dynamic LIMIT values remain unbounded there; the
// no-residual case accepts any LIMIT expression.
func (builder *QueryBuilder) fullTextCandidateLimitRule(
	scanNode *plan.Node,
	wrappedMatchFilters []*plan.Expr,
	fullTextFilters []*plan.Expr,
	indexDefs []*plan.IndexDef,
	prefilterPushdown bool,
	exactPrefilter bool,
) (ok, literalOnly bool) {
	if builder.sqlCalcFoundRows || scanNode == nil ||
		len(wrappedMatchFilters) != 0 || len(fullTextFilters) != 1 {
		return false, false
	}
	// A json probe must NEVER take a pushed LIMIT. It is a PREFILTER the
	// optimizer injected, returning a superset that the retained predicate then
	// narrows, so truncating it to k candidates yields fewer than k final rows
	// and silently loses qualifying ones. Its own predicate always leaves a
	// residual filter, and its mode is not FULLTEXT_BOOLEAN, so both paths below
	// already decline — but only incidentally, and this rule's correctness is
	// too important to rest on that.
	if isJSONProbeMatch(fullTextFilters[0]) {
		return false, false
	}
	if len(scanNode.FilterList) == 0 {
		return true, false
	}
	if !shouldPushFulltextCandidateLimit(
		len(fullTextFilters), len(scanNode.FilterList), prefilterPushdown, exactPrefilter,
	) || len(indexDefs) != 1 ||
		!fulltext2ConjunctiveCandidateLimitEligible(fullTextFilters[0], indexDefs[0]) {
		return false, false
	}
	return true, true
}

// candidateLimitForRule returns the LIMIT+OFFSET bound for a fulltext search admitted by
// fullTextCandidateLimitRule, or nil when the rule or the LIMIT expression declines.
func candidateLimitForRule(ok, literalOnly bool, limit, offset *plan.Expr) *plan.Expr {
	if !ok {
		return nil
	}
	if literalOnly {
		if _, literal := getLiteralUint64(limit); !literal {
			return nil
		}
	}
	bound, _ := buildCandidateLimit(limit, offset)
	return bound
}

// fulltextBoundableJoin is a base-table join built by the fulltext rewrite whose driving
// search the result LIMIT may bound under the rewrite's candidate-limit rule.
type fulltextBoundableJoin struct {
	search      int32
	literalOnly bool
}

// tryApplyCoveredFulltext2 implements the covered fast path (Phase 6): a fully-covered
// projection over a SINGLE fulltext2 index WITH include columns drops the base-table JOIN
// and reads pk/score/include-cols straight from the fulltext2 search scan. It returns
// (handled=true) only when EVERY guard holds:
//
//	(a) a single MATCH driving a single fulltext2 index (len(filterids)==1, and any
//	    projection MATCH is the SAME func — i.e. eqmap-equal, no independent extra MATCH);
//	(b) the index is fulltext2 (not classic) with >=1 include column;
//	(c) AFTER peeling numeric/pk predicates into the TVF prefilter JSON, scanNode.FilterList
//	    is EMPTY (no residual varchar/complex predicate left on the base scan);
//	(d) every base-scan column the outer query projects is the pk or an include column
//	    (no non-covered base column; the only MATCH is the one replaced by score).
//
// When handled it builds the include-coldef TVF, keeps the score-DESC SORT above it, and
// remaps the projection (pk -> TVF col 0, MATCH -> score col 1, include col -> col 2+j).
// On any guard miss it returns (false, nil) and mutates NOTHING, so the caller runs the
// existing JOIN path unchanged.
func (builder *QueryBuilder) tryApplyCoveredFulltext2(nodeID int32, projNode, sortNode, scanNode *plan.Node,
	filterids []int32, filterIndexDefs []*plan.IndexDef, projids []int32, projIndexDef []*plan.IndexDef,
	eqmap map[int32]int32, paginationLimit, paginationOffset *plan.Expr, orderOverwritten bool) (bool, error) {

	// (a) exactly one MATCH filter, driving one index.
	if len(filterids) != 1 || len(filterIndexDefs) != 1 {
		return false, nil
	}
	// Every projection MATCH must be eqmap-equal to the single filter MATCH — otherwise
	// there is an independent extra MATCH (multi-stream), which the covered path can't serve.
	for i := range projids {
		if _, ok := eqmap[int32(i)]; !ok {
			return false, nil
		}
	}

	idxdef := filterIndexDefs[0]
	// (b) fulltext2 index with >=1 include column.
	if !catalog.IsFullText2IndexAlgo(idxdef.IndexAlgo) {
		return false, nil
	}
	incCols := indexDefIncludedColumnsBestEffort(idxdef)
	if len(incCols) == 0 {
		return false, nil
	}
	if scanNode.TableDef == nil || scanNode.TableDef.Pkey == nil || scanNode.TableDef.Pkey.PkeyColName == "" {
		return false, nil
	}
	if len(scanNode.BindingTags) == 0 {
		return false, nil
	}
	scanTag := scanNode.BindingTags[0]
	pkColName := scanNode.TableDef.Pkey.PkeyColName
	var pkColPos int32 = -1
	for i, c := range scanNode.TableDef.Cols {
		if strings.EqualFold(c.Name, pkColName) {
			pkColPos = int32(i)
			break
		}
	}
	if pkColPos < 0 {
		return false, nil
	}

	// The single MATCH func + its mode.
	ftFilterExpr := scanNode.FilterList[filterids[0]]
	fn := ftFilterExpr.GetF()
	if fn == nil || len(fn.Args) < 2 {
		return false, nil
	}
	modeLit := fn.Args[1].GetLit()
	if modeLit == nil {
		return false, nil
	}
	mode := modeLit.GetI64Val()

	// (c) peel numeric/pk predicates into the TVF prefilter; residual MUST be empty. Do the
	// peel on a COPY of FilterList so a residual miss leaves scanNode untouched (still covered
	// only when peel consumes ALL non-MATCH filters). Exclude the MATCH filter itself.
	nonMatchFilters := make([]*plan.Expr, 0, len(scanNode.FilterList))
	for i, f := range scanNode.FilterList {
		if int32(i) == filterids[0] {
			continue
		}
		nonMatchFilters = append(nonMatchFilters, f)
	}
	// Gate the pk peel on an evaluable pk type: a pk predicate on a non-evaluable type
	// (uuid/decimal/date/...) is left RESIDUAL (pkColName ""), which makes residual non-empty
	// below → not covered → safe 2-JOIN fallback, instead of peeling a predicate the TVF
	// would reject at runtime. (pkColName above stays the real name for the coverage check.)
	ft2PredsJSON, _, residual, perr := buildFilterPredicateJSON(nonMatchFilters, scanNode, incCols, fulltext2PeelablePkColName(scanNode), true)
	if perr != nil {
		return false, nil // a peel error → fall back to the safe JOIN path
	}
	if len(residual) != 0 {
		return false, nil // residual varchar/complex predicate stays on the base scan → not covered
	}

	// (d) coverage: every projected base-scan ColRef must be the pk or an include column
	// (the MATCH funcs are replaced by score, so skip them). Build the include-name set.
	incSet := make(map[string]int, len(incCols))
	for j, n := range incCols {
		incSet[strings.ToLower(n)] = j
	}
	covered := true
	for i, expr := range projNode.ProjectList {
		if isProjIndexPosition(projids, int32(i)) {
			continue // this projection is the MATCH → becomes score, handled below
		}
		coveredBaseColRefs(expr, scanTag, func(colPos int32, name string) bool {
			if colPos == pkColPos {
				return true
			}
			cn := name
			if cn == "" && colPos >= 0 && int(colPos) < len(scanNode.TableDef.Cols) {
				cn = scanNode.TableDef.Cols[colPos].Name
			}
			if _, ok := incSet[strings.ToLower(cn)]; ok {
				return true
			}
			covered = false
			return false
		})
		if !covered {
			return false, nil
		}
	}

	// ---- All guards passed: build the covered plan. From here on we mutate. ----
	// All qualification now runs inside the search. Only its own score order
	// permits early truncation; another ordering must keep the full stream.
	searchLimit := builder.coveredFulltext2ScoreLimit(nodeID, projNode, sortNode,
		scanNode, projids, paginationLimit, paginationOffset)
	ctx := builder.ctxByNode[nodeID]

	// Remove the MATCH filter from the base scan (it is fully served by the TVF now). This is
	// the last filter standing (residual is empty), so FilterList becomes empty.
	scanNode.FilterList = append(scanNode.FilterList[:filterids[0]], scanNode.FilterList[filterids[0]+1:]...)

	cfg, cfgErr := builder.buildFulltext2SearchCfg(scanNode, idxdef, mode)
	if cfgErr != nil {
		return false, cfgErr
	}
	colDefs, err := builder.ft2CoveredColDefs(scanNode, incCols)
	if err != nil {
		return false, err
	}
	// pattern (fn.Args[0]) may be a bound '?' parameter.
	ftnodeID, err := builder.buildFulltext2SearchScan(ctx, scanNode, idxdef,
		ft2plan.ScanOptions{Config: cfg, Mode: mode, IncludePreds: ft2PredsJSON}, fn.Args[0], nil, colDefs)
	if err != nil {
		return false, err
	}
	ftnode := builder.qry.Nodes[ftnodeID]
	ftnode.IndexSearchScan.CandidateLimit = searchLimit
	ftTag := ftnode.BindingTags[0]

	// The TVF's doc_id (col 0) carries the source pk; retype it to the pk's real type, as the
	// JOIN path does (change doc_id type to the primary type).
	pkType := scanNode.TableDef.Cols[pkColPos].Typ
	ftnode.TableDef.Cols[0].Typ.Id = pkType.Id
	ftnode.TableDef.Cols[0].Typ.Width = pkType.Width
	ftnode.TableDef.Cols[0].Typ.Scale = pkType.Scale

	// Register the TVF's output column names for EXPLAIN/name resolution.
	for colPos, colDef := range ftnode.TableDef.Cols {
		builder.nameByColRef[[2]int32{ftTag, int32(colPos)}] = "mo_fulltext_alias_0." + colDef.Name
	}

	// Keep the default score-DESC SORT unless an ancestor explicit order makes it
	// unused. No JOIN: the SORT/PROJECT reads directly from the TVF.
	//
	// On an EXPLICIT ORDER BY (sortNode != nil) we simply repoint its child at the TVF and do
	// NOT remap sortNode.OrderBy here — that is correct, not a bug. A review flagged that the
	// sort's OrderBy would dangle on the removed base scan; it does not, because:
	//   - EVERY ORDER BY sort-key rides in projNode.ProjectList — the binder projects each as a
	//     hidden INTERNAL column (that is how the SORT gets its key) EVEN when it is not in the
	//     user's SELECT — so guard (d) above already vets sort-keys identically to selected cols:
	//     an uncovered ORDER BY column/expr (incl. one not in SELECT, e.g. `ORDER BY b` / `b+1`)
	//     is a non-pk/non-include base ref that makes the whole rewrite decline to the 2-JOIN
	//     path (verified live: such an ORDER BY produces the JOIN plan, not this one);
	//   - a COVERED ORDER BY column (score / pk / include) is remapped to its TVF output by the
	//     projection remap below, and the final remapAllColRefs pass binds the SORT's OrderBy to
	//     those TVF outputs. Verified live: ORDER BY <include col> — even unprojected, even with
	//     base/TVF ordinals differing — returns correct rows on this 0-JOIN plan.
	scoreOrderBy := []*OrderBySpec{{
		Expr: &Expr{
			Typ:  ftnode.TableDef.Cols[1].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: ftTag, ColPos: 1}},
		},
		Flag: plan.OrderBySpec_DESC,
	}}
	if sortNode != nil {
		sortNode.Children[0] = ftnodeID
		sortNode.Limit = DeepCopyExpr(paginationLimit)
		sortNode.Offset = DeepCopyExpr(paginationOffset)
	} else if orderOverwritten {
		projNode.Children[0] = ftnodeID
	} else {
		sortLimit, sortOffset := paginationLimit, paginationOffset
		if builder.sqlCalcFoundRows {
			sortLimit, sortOffset = nil, nil
		}
		sortByID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_SORT,
			Children: []int32{ftnodeID},
			OrderBy:  scoreOrderBy,
			Limit:    DeepCopyExpr(sortLimit),
			Offset:   DeepCopyExpr(sortOffset),
			SpillMem: builder.sortSpillMem,
		}, ctx)
		projNode.Children[0] = sortByID
	}

	// Pagination now belongs to the SORT above the TVF, not the base scan.
	scanNode.Limit = nil
	scanNode.Offset = nil

	// Remap the projection off the TVF: MATCH -> score (col 1); pk base ColRef -> col 0;
	// include base ColRef -> col 2+j.
	scoreType := ftnode.TableDef.Cols[1].Typ
	// A MATCH nested inside a scalar -- round(match(...), 3) -- is not at a projids position,
	// so the loop below would leave it for execution to throw on. Sweep those first, exactly as
	// the JOIN path does, and for the same reason. Equality-matched against the single served
	// MATCH, so a different MATCH is left alone rather than given this one's score. It runs
	// BEFORE the base-ColRef remap so a rewritten MATCH's arguments are gone by then instead of
	// being remapped to TVF columns.
	//
	// Reachable when the MATCH's column argument is the PRIMARY KEY -- guard (d) descends into
	// the MATCH's arguments, and an indexed text column is rejected as an INCLUDE column, so
	// the pk is the only way it counts as covered. fulltext2_wrapped_score pins that shape.
	wrappedRewriter := builder.fullTextScoreRewriter([]fulltextServedMatch{{fn: fn, nodeID: ftnodeID}})
	for i := range projNode.ProjectList {
		if isProjIndexPosition(projids, int32(i)) {
			projNode.ProjectList[i] = &Expr{
				Typ:  scoreType,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: ftTag, ColPos: 1}},
			}
			continue
		}
		projNode.ProjectList[i] = replaceScoreFnInExprBy(projNode.ProjectList[i], wrappedRewriter)
		projNode.ProjectList[i] = remapCoveredBaseColRefs(projNode.ProjectList[i], scanTag, ftTag,
			pkColPos, incSet, scanNode)
	}

	if err := builder.recordPreparedPluginDependencies(scanNode); err != nil {
		return false, err
	}
	return true, nil
}

// isProjIndexPosition reports whether projList index i is one of the MATCH projection
// positions (projids holds ProjectList indices of the fulltext MATCH funcs).
func isProjIndexPosition(projids []int32, i int32) bool {
	for _, p := range projids {
		if p == i {
			return true
		}
	}
	return false
}

// fulltext2ProjectedScore reports whether an ORDER BY column is the score
// output of a PROJECT. ColPos on the ORDER BY expression is an output
// position, not the input score position; resolving it through ProjectList
// keeps the early candidate cutoff tied to the actual fulltext2 score.
func fulltext2ProjectedScore(project *plan.Node, orderExpr *plan.Expr, scoreTag int32) bool {
	if project == nil || len(project.BindingTags) != 1 || orderExpr == nil {
		return false
	}
	keyCol := orderExpr.GetCol()
	if keyCol == nil || keyCol.RelPos != project.BindingTags[0] || keyCol.ColPos < 0 ||
		int(keyCol.ColPos) >= len(project.ProjectList) {
		return false
	}
	scoreCol := project.ProjectList[keyCol.ColPos].GetCol()
	return scoreCol != nil && scoreCol.RelPos == scoreTag && scoreCol.ColPos == 1
}

// coveredFulltext2ScoreLimit is called only after exact predicate and projection
// coverage has been proved. OFFSET remains on the outer sort; the search keeps
// LIMIT+OFFSET score-ranked candidates, including legal arbitrary cutoff ties. A sort
// with any key after score DESC declines, because that key picks among the ties.
func (builder *QueryBuilder) coveredFulltext2ScoreLimit(nodeID int32, projNode, sortNode, scanNode *plan.Node,
	projids []int32, limit, offset *plan.Expr) *plan.Expr {
	if limit == nil || builder.sqlCalcFoundRows || projNode.RankOption != nil || scanNode.RankOption != nil {
		return nil
	}
	if sortNode != nil {
		if sortNode.RankOption != nil || !fulltext2ScoreOnlyOrder(sortNode.OrderBy) {
			return nil
		}
		col := sortNode.OrderBy[0].Expr.GetCol()
		ctx := builder.ctxByNode[nodeID]
		if col == nil || ctx == nil || col.RelPos != ctx.projectTag || col.ColPos < 0 ||
			!isProjIndexPosition(projids, col.ColPos) {
			return nil
		}
	}
	bound, ok := buildCandidateLimit(limit, offset)
	if !ok {
		return nil
	}
	return bound
}

// pushCoveredFulltext2ScoreLimitFromSort handles the bound SQL shape where the
// explicit ORDER BY score DESC LIMIT is above the covered projection. Only a direct
// column projection and, when present, an equivalent implicit score sort may
// separate the outer sort from the search; joins and residual filters decline.
func (builder *QueryBuilder) pushCoveredFulltext2ScoreLimitFromSort(sortNode *plan.Node) {
	if sortNode == nil || sortNode.Limit == nil || sortNode.RankOption != nil ||
		len(sortNode.Children) != 1 || len(sortNode.OrderBy) == 0 || len(sortNode.FilterList) != 0 {
		return
	}
	bound, ok := buildCandidateLimit(sortNode.Limit, sortNode.Offset)
	if !ok || !fulltext2ScoreOnlyOrder(sortNode.OrderBy) {
		return
	}
	// A covered rewrite can leave the explicit score sort directly above the
	// search scan. In that shape the projection that originally sat between
	// the sort and scan has already been bypassed, so the chained-shape check
	// below cannot see the equivalent score key. The direct shape is safe only
	// when the sort key is the search scan's score column and the scan has no
	// competing pagination or residual filter.
	if len(sortNode.Children) == 1 {
		search := builder.qry.Nodes[sortNode.Children[0]]
		if search.NodeType == plan.Node_INDEX_SEARCH_SCAN &&
			search.IndexSearchScan != nil &&
			search.IndexSearchScan.GetIndex() != nil &&
			catalog.IsFullText2IndexAlgo(search.IndexSearchScan.GetIndex().GetIndexAlgo()) &&
			search.IndexSearchScan.CandidateLimit == nil &&
			search.Limit == nil && search.Offset == nil && search.RankOption == nil &&
			len(search.FilterList) == 0 {
			keyCol := sortNode.OrderBy[0].Expr.GetCol()
			if len(search.BindingTags) == 1 && keyCol != nil &&
				keyCol.RelPos == search.BindingTags[0] && keyCol.ColPos == 1 {
				search.IndexSearchScan.CandidateLimit = bound
				return
			}
		}
	}
	// During the post-order index walk the parent SORT can still point at the
	// rewritten PROJECT while that PROJECT already points directly at the
	// covered search scan. This is the same safe score-only shape with one
	// projection node left in between.
	if len(sortNode.Children) == 1 {
		project := builder.qry.Nodes[sortNode.Children[0]]
		if project.NodeType == plan.Node_PROJECT &&
			len(project.Children) == 1 && len(project.FilterList) == 0 &&
			project.Limit == nil && project.Offset == nil && project.RankOption == nil {
			search := builder.qry.Nodes[project.Children[0]]
			if search.NodeType == plan.Node_INDEX_SEARCH_SCAN &&
				search.IndexSearchScan != nil &&
				search.IndexSearchScan.GetIndex() != nil &&
				catalog.IsFullText2IndexAlgo(search.IndexSearchScan.GetIndex().GetIndexAlgo()) &&
				search.IndexSearchScan.CandidateLimit == nil &&
				search.Limit == nil && search.Offset == nil && search.RankOption == nil &&
				len(search.FilterList) == 0 {
				if len(search.BindingTags) == 1 &&
					fulltext2ProjectedScore(project, sortNode.OrderBy[0].Expr, search.BindingTags[0]) {
					allFromSearch := true
					for _, expr := range project.ProjectList {
						col := expr.GetCol()
						if col == nil || col.RelPos != search.BindingTags[0] {
							allFromSearch = false
							break
						}
					}
					if !allFromSearch {
						return
					}
					search.IndexSearchScan.CandidateLimit = bound
					return
				}
			}
		}
	}
	keyCol := sortNode.OrderBy[0].Expr.GetCol()
	project := builder.qry.Nodes[sortNode.Children[0]]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		len(project.BindingTags) != 1 || len(project.FilterList) != 0 ||
		project.Limit != nil || project.Offset != nil || project.RankOption != nil ||
		keyCol == nil || keyCol.RelPos != project.BindingTags[0] || keyCol.ColPos < 0 ||
		int(keyCol.ColPos) >= len(project.ProjectList) {
		return
	}
	// An explicit ORDER BY can overwrite the implicit relevance ordering.
	var innerSort *plan.Node
	search := builder.qry.Nodes[project.Children[0]]
	if search.NodeType == plan.Node_SORT {
		innerSort = search
		if len(innerSort.Children) != 1 || len(innerSort.OrderBy) != 1 ||
			len(innerSort.FilterList) != 0 || innerSort.Limit != nil ||
			innerSort.Offset != nil || innerSort.RankOption != nil ||
			!fulltext2ScoreDescending(innerSort.OrderBy[0]) {
			return
		}
		search = builder.qry.Nodes[innerSort.Children[0]]
	}
	spec := search.IndexSearchScan
	if search.NodeType != plan.Node_INDEX_SEARCH_SCAN || spec == nil ||
		!catalog.IsFullText2IndexAlgo(spec.GetIndex().GetIndexAlgo()) ||
		len(search.BindingTags) != 1 || spec.CandidateLimit != nil ||
		search.Limit != nil || search.Offset != nil || search.RankOption != nil || len(search.FilterList) != 0 {
		return
	}
	scoreTag := search.BindingTags[0]
	if innerSort != nil {
		innerKey := innerSort.OrderBy[0].Expr.GetCol()
		if innerKey == nil || innerKey.RelPos != scoreTag || innerKey.ColPos != 1 {
			return
		}
	}
	projectScore := project.ProjectList[keyCol.ColPos].GetCol()
	if projectScore == nil || projectScore.RelPos != scoreTag || projectScore.ColPos != 1 {
		return
	}
	for _, expr := range project.ProjectList {
		col := expr.GetCol()
		if col == nil || col.RelPos != scoreTag {
			return
		}
	}
	spec.CandidateLimit = bound
}

// pushJoinFulltext2ScoreLimitFromSort bounds the fulltext2 search under an explicit
// `ORDER BY score DESC LIMIT k` that sits above the fulltext rewrite's base-table join, by
// the same rule the rewrite applies to the implicit relevance order. The score DESC must be
// the only ORDER BY key; a later key picks among cutoff ties, so it declines. Only plain PROJECT
// and SORT nodes may separate the sort from that join; a user join, filter, aggregate or
// second match declines.
func (builder *QueryBuilder) pushJoinFulltext2ScoreLimitFromSort(sortNode *plan.Node) {
	if sortNode == nil || sortNode.Limit == nil || sortNode.RankOption != nil ||
		len(sortNode.Children) != 1 || len(sortNode.OrderBy) == 0 || len(sortNode.FilterList) != 0 {
		return
	}
	if !fulltext2ScoreOnlyOrder(sortNode.OrderBy) {
		return
	}
	keyCol := sortNode.OrderBy[0].Expr.GetCol()
	project := builder.qry.Nodes[sortNode.Children[0]]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		len(project.BindingTags) != 1 || len(project.FilterList) != 0 ||
		project.Limit != nil || project.Offset != nil || project.RankOption != nil ||
		keyCol == nil || keyCol.RelPos != project.BindingTags[0] || keyCol.ColPos < 0 ||
		int(keyCol.ColPos) >= len(project.ProjectList) {
		return
	}
	id := project.Children[0]
	for {
		n := builder.qry.Nodes[id]
		if n.NodeType != plan.Node_PROJECT && n.NodeType != plan.Node_SORT {
			break
		}
		if len(n.Children) != 1 || n.Limit != nil || n.Offset != nil ||
			len(n.FilterList) != 0 || n.RankOption != nil {
			return
		}
		id = n.Children[0]
	}
	join, ok := builder.fulltextBoundableJoins[id]
	if !ok {
		return
	}
	joinNode := builder.qry.Nodes[id]
	if joinNode.NodeType != plan.Node_JOIN || joinNode.JoinType != plan.Node_INNER ||
		joinNode.Limit != nil || joinNode.Offset != nil || len(joinNode.FilterList) != 0 {
		return
	}
	bound := candidateLimitForRule(true, join.literalOnly, sortNode.Limit, sortNode.Offset)
	if bound == nil {
		return
	}
	search := builder.qry.Nodes[join.search]
	spec := search.IndexSearchScan
	if spec == nil || !catalog.IsFullText2IndexAlgo(spec.GetIndex().GetIndexAlgo()) ||
		spec.CandidateLimit != nil || len(search.BindingTags) != 1 ||
		search.Limit != nil || search.Offset != nil || len(search.FilterList) != 0 {
		return
	}
	projectScore := project.ProjectList[keyCol.ColPos].GetCol()
	if projectScore == nil || projectScore.RelPos != search.BindingTags[0] || projectScore.ColPos != 1 {
		return
	}
	spec.CandidateLimit = bound
}

// probeSpineNodeIDs returns the nodes reached from nodeID through the probe
// child of each JOIN and the sole child of every other node.
func (builder *QueryBuilder) probeSpineNodeIDs(nodeID int32) map[int32]bool {
	spine := make(map[int32]bool)
	for {
		spine[nodeID] = true
		n := builder.qry.Nodes[nodeID]
		if len(n.Children) == 0 || (n.NodeType != plan.Node_JOIN && len(n.Children) != 1) {
			return spine
		}
		nodeID = n.Children[0]
	}
}

// fulltext2ScoreOnlyOrder reports whether orderBy is exactly one score DESC key. The
// fulltext2 search breaks ties at its LIMIT cutoff arbitrarily, which is legal only when
// nothing else orders the rows. A later key such as `ORDER BY score DESC, id` decides which
// of the tied rows the page keeps, so bounding the search could drop the row that key
// selects (#34344).
func fulltext2ScoreOnlyOrder(orderBy []*plan.OrderBySpec) bool {
	return len(orderBy) == 1 && fulltext2ScoreDescending(orderBy[0])
}

func fulltext2ScoreDescending(key *plan.OrderBySpec) bool {
	return key != nil && key.Expr != nil && key.Flag&plan.OrderBySpec_DESC != 0 &&
		key.Flag&plan.OrderBySpec_ASC == 0 &&
		key.Flag&(plan.OrderBySpec_NULLS_FIRST|plan.OrderBySpec_NULLS_LAST) == 0
}

// coveredBaseColRefs walks expr and invokes visit(colPos, name) for every base-scan ColRef
// (RelPos == scanTag). visit returns false to stop the walk early (coverage failed).
func coveredBaseColRefs(expr *plan.Expr, scanTag int32, visit func(colPos int32, name string) bool) bool {
	if expr == nil {
		return true
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col.RelPos == scanTag {
			return visit(impl.Col.ColPos, impl.Col.Name)
		}
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			if !coveredBaseColRefs(arg, scanTag, visit) {
				return false
			}
		}
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			if !coveredBaseColRefs(sub, scanTag, visit) {
				return false
			}
		}
	}
	return true
}

// remapCoveredBaseColRefs rewrites, in place, every base-scan ColRef (RelPos == scanTag) in
// expr to the equivalent TVF output column: the pk -> TVF col 0, an include column -> TVF
// col 2+j (j = its include index). All such ColRefs are guaranteed pk/include by the (d)
// coverage guard, so no default branch is needed. Returns expr for convenience.
func remapCoveredBaseColRefs(expr *plan.Expr, scanTag, ftTag, pkColPos int32,
	incSet map[string]int, scanNode *plan.Node) *plan.Expr {
	if expr == nil {
		return nil
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col.RelPos == scanTag {
			if impl.Col.ColPos == pkColPos {
				impl.Col.RelPos = ftTag
				impl.Col.ColPos = 0
			} else {
				name := impl.Col.Name
				if name == "" && impl.Col.ColPos >= 0 && int(impl.Col.ColPos) < len(scanNode.TableDef.Cols) {
					name = scanNode.TableDef.Cols[impl.Col.ColPos].Name
				}
				if j, ok := incSet[strings.ToLower(name)]; ok {
					impl.Col.RelPos = ftTag
					impl.Col.ColPos = int32(2 + j)
				}
			}
		}
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			remapCoveredBaseColRefs(arg, scanTag, ftTag, pkColPos, incSet, scanNode)
		}
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			remapCoveredBaseColRefs(sub, scanTag, ftTag, pkColPos, incSet, scanNode)
		}
	}
	return expr
}

// resolveProjectMatchesOverJoin replaces MATCHes in a PROJECT's select list with the score
// column of the fulltext scan that answers them, when those scans were built while rewriting
// the children of a JOIN below it.
//
// A join takes a different route than a single scan: applyFullTextFiltersForJoinChildren
// rewrites each TABLE_SCAN child on its own, with no project node in hand, so nothing ever
// replaced a MATCH sitting in the select list above. It survived optimization and threw --
// `select a.id, match(a.body) against('x') from a join b ... where match(a.body) against('x')`
// failed while the same query without the projected score worked.
//
// applyIndices recurses children before parents, so those scans and their score columns
// already exist by the time this runs; the column is reached by binding tag, which the join
// carries up. Matching is binding-tag-aware (servedFullTextScoreSameTable): with two tables in
// scope, comparing index parts by column name alone would answer match(b.body) with a's score.
//
// A MATCH nothing answers is left alone and still raises 20105.
//
// Rewrites in place and builds no node, so the caller must NOT treat a true return as "this
// project is handled" and skip the rewrites that follow it.
func (builder *QueryBuilder) resolveProjectMatchesOverJoin(projNode *plan.Node, sortNode *plan.Node) bool {
	if projNode == nil || len(builder.ftJoinServed) == 0 {
		return false
	}
	rewriter := func(fn *plan.Function) *plan.Expr {
		return builder.servedFullTextScoreSameTable(fn, builder.ftJoinServed)
	}
	changed := false
	for i, expr := range projNode.ProjectList {
		if !exprCallsFunc(expr, "fulltext_match") {
			continue
		}
		projNode.ProjectList[i] = replaceScoreFnInExprBy(expr, rewriter)
		changed = true
	}
	// ORDER BY match(...) is bound as its own expression, not a reference to the projection.
	if sortNode != nil {
		for _, ob := range sortNode.OrderBy {
			if ob == nil || !exprCallsFunc(ob.Expr, "fulltext_match") {
				continue
			}
			ob.Expr = replaceScoreFnInExprBy(ob.Expr, rewriter)
			changed = true
		}
	}
	return changed
}

// attachProjectedFullTextMatches adds each select-list MATCH of a PROJECT over a JOIN to the
// FilterList of the TABLE_SCAN join child whose fulltext index answers it, unless an equal MATCH
// is already there. Over a single scan a projected MATCH drives an INNER-joined index stream,
// which filters the scan; the added filter applies the same filter over a join. The join-child
// rewrite then serves it like a WHERE MATCH, and resolveProjectMatchesOverJoin replaces the
// projected MATCH with its score.
//
// It runs before the early vector rewrite, so a vector pre-filter copied from the scan includes
// the MATCH.
//
// A scan is used only when every node between the PROJECT and the scan keeps the join output
// rows of the remaining scan rows unchanged: SORT, FILTER, and a JOIN child accepted by
// projectedFullTextMatchPassesJoin. A node or scan with a LIMIT or OFFSET is a derived table's
// pagination, which the MATCH must not filter below; the pagination of the PROJECT's own SELECT
// sits above it. A MATCH attached to no scan stays in the select list and raises 20105.
func (builder *QueryBuilder) attachProjectedFullTextMatches(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.attachProjectedFullTextMatches(childID)
	}
	if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
		return
	}
	var matches []*plan.Expr
	for _, expr := range node.ProjectList {
		matches = collectNestedFullTextMatches(expr, matches)
	}
	if len(matches) == 0 || builder.resolveFullTextIndexPath(node) != nil {
		return
	}
	builder.attachProjectedFullTextMatchesBelow(node.Children[0], matches)
}

func (builder *QueryBuilder) attachProjectedFullTextMatchesBelow(nodeID int32, matches []*plan.Expr) {
	node := builder.qry.Nodes[nodeID]
	if node.Limit != nil || node.Offset != nil {
		return
	}
	switch node.NodeType {
	case plan.Node_SORT, plan.Node_FILTER:
		if len(node.Children) == 1 {
			builder.attachProjectedFullTextMatchesBelow(node.Children[0], matches)
		}
	case plan.Node_JOIN:
		for i, childID := range node.Children {
			if !projectedFullTextMatchPassesJoin(node, i) {
				continue
			}
			child := builder.qry.Nodes[childID]
			if child.NodeType == plan.Node_TABLE_SCAN {
				if child.Limit == nil && child.Offset == nil {
					builder.attachFullTextMatchesToScan(child, matches)
				}
				continue
			}
			builder.attachProjectedFullTextMatchesBelow(childID, matches)
		}
	}
}

// fullTextJoinChildEligible reports whether applyFullTextFiltersForJoinChildren rewrites a
// fulltext filter on join child childIdx (see the rules listed there).
func fullTextJoinChildEligible(node *plan.Node, childIdx int) bool {
	switch node.JoinType {
	case plan.Node_INNER, plan.Node_SEMI,
		plan.Node_LEFT, plan.Node_RIGHT, plan.Node_SINGLE:
		return true
	case plan.Node_ANTI, plan.Node_MARK:
		return antiMarkPreservesChild(node, childIdx)
	default:
		return nodeNullExtendsChild(node, childIdx)
	}
}

// projectedFullTextMatchPassesJoin reports whether a filter on join child childIdx removes
// exactly the join output rows built from the removed child rows: an eligible child the join
// does not null-extend. On a null-extended child a removed row becomes a NULL-extended one.
func projectedFullTextMatchPassesJoin(node *plan.Node, childIdx int) bool {
	return fullTextJoinChildEligible(node, childIdx) && !nodeNullExtendsChild(node, childIdx)
}

// attachFullTextMatchesToScan skips a scan with a boolean-composition filter: the composition
// path serves a projected MATCH there with a LEFT-attached score, 0 for a row it does not match.
func (builder *QueryBuilder) attachFullTextMatchesToScan(scanNode *plan.Node, matches []*plan.Expr) {
	if scanHasFullTextBooleanComposition(scanNode) {
		return
	}
	for _, expr := range matches {
		fn := expr.GetF()
		if builder.findMatchFullTextIndex(fn, scanNode) == nil {
			continue
		}
		dup := false
		for _, filter := range scanNode.FilterList {
			if f := filter.GetF(); f != nil && f.Func != nil && f.Func.ObjName == "fulltext_match" &&
				builder.equalsFullTextMatchFuncSameTable(fn, f) {
				dup = true
				break
			}
		}
		if !dup {
			scanNode.FilterList = append(scanNode.FilterList, DeepCopyExpr(expr))
		}
	}
}

// scanHasMatchedFullTextFilter reports whether this scan's filters will be rewritten by the
// fulltext path. Two guards depend on it: applyIndicesForFilters leaves such a scan to that
// path, and removeSimpleProjections keeps the PROJECT above it as a rewrite boundary unless a
// PROJECT above that one takes over (canRemoveProject).
//
// It must therefore cover everything the rewrite now drives from, wrapped MATCHes included --
// a scan filtered only by `match(...) > 0.5` is just as much a fulltext scan as one filtered
// by a bare MATCH, and dropping its PROJECT boundary can expose it under a WINDOW or outer
// JOIN where the scan-local rewrite cannot run.
func (builder *QueryBuilder) scanHasMatchedFullTextFilter(node *plan.Node) bool {
	if scanHasFullTextBooleanComposition(node) {
		return true
	}
	filterids, _ := builder.getFullTextMatchFiltersFromScanNode(node)
	if len(filterids) > 0 {
		return true
	}
	wrapped, _ := builder.getWrappedFullTextMatches(nil, node, filterids, nil)
	return len(wrapped) > 0
}

// antiMarkPreservesChild reports whether childIdx is the PRESERVED (driving) side of an ANTI or
// MARK join -- the side whose rows pass through carrying their own columns (`A` in `A ANTI/MARK JOIN
// B`), as opposed to the probe side `B` that only supplies the existence/mark check. A fulltext
// MATCH on the preserved side is the outer query's WHERE filter on the driving relation and is safe
// to drive; a MATCH on the probe side is part of the existence condition and must not be driven
// (see applyFullTextFiltersForJoinChildren). swapJoinChildren physically swaps the two children when
// IsRightJoin is set (keeping the JoinType), moving the preserved side from child 0 to child 1, so
// the index is derived from IsRightJoin rather than hard-coded. MARK is never right-swapped today
// (determineBuildAndProbeSide leaves its IsRightJoin false); the IsRightJoin branch keeps this
// correct if that ever changes.
func antiMarkPreservesChild(node *plan.Node, childIdx int) bool {
	if node == nil || node.NodeType != plan.Node_JOIN {
		return false
	}
	switch node.JoinType {
	case plan.Node_ANTI, plan.Node_MARK:
		if node.IsRightJoin {
			return childIdx == 1
		}
		return childIdx == 0
	}
	return false
}

func (builder *QueryBuilder) applyFullTextFiltersForJoinChildren(nodeID int32, joinNode *plan.Node,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (bool, error) {
	// The per-child rewrite replaces a scan's `WHERE match` with an INNER join to the
	// fulltext-index result on the pk/doc_id. Fulltext search yields one row per matching
	// doc, so that join is 1:1 and ROW-EQUIVALENT to the filter it replaces.
	//
	// A fulltext_match on a scan's FilterList is a pure filter on that input's own columns, so
	// re-expressing it as the 1-row-per-pk semi-join is ROW-EQUIVALENT to the WHERE that placed it
	// there -- on EITHER side of a join, whether the input is null-extending or row-preserved:
	//   - INNER/SEMI: neither input is row-preserving, so both are eligible.
	//   - LEFT/RIGHT/SINGLE: both children are eligible.
	//       * the NULL-EXTENDING child carries a decorrelated subquery's own filter -- correlated
	//         `select (select count(*) ... where match(...))` decorrelates to AGG over
	//         `outer LEFT/SINGLE JOIN docs(match)` with docs as the non-preserved child (#27962);
	//       * the ROW-PRESERVED child carries the outer query's WHERE MATCH, which filters the
	//         preserved input BEFORE the outer join exactly as the WHERE did. `A LEFT JOIN B WHERE
	//         match(A.x)` becomes `(A INNER JOIN A_ft) LEFT JOIN B`: A's matchers, null-extending B
	//         where B is absent -- the row-preserving matcher with no partner is kept, not dropped.
	//         This shape was unsupported and failed with 20105 (#20687).
	//   - ANTI/MARK: only the PRESERVED (driving) child is eligible, never the probe child. A
	//     `docs WHERE match(...) [AND] NOT EXISTS/EXISTS(subquery on q)` flattens to
	//     `docs ANTI/MARK JOIN q` with the outer WHERE MATCH on the preserved docs side. That MATCH
	//     is a pure filter on the driving relation, independent of the existence check on q:
	//     `(docs WHERE match) ANTI/MARK JOIN q` == `(docs ANTI/MARK JOIN q) filtered by match`, so
	//     driving it (INNER join to the 1-row-per-pk fulltext result) is row-equivalent (#29079).
	//     The PROBE child stays ineligible: filtering it changes null-aware ANTI (`NOT IN` with a
	//     NULL probe) and three-valued MARK results, which is not a pure filter.
	//   - DEDUP keeps the conservative null-extending-only gate, and ASOF/ASOF_LEFT too (filtering
	//     the nearest-match input would change which row is "nearest"). FULL OUTER does not exist in
	//     MO (its filters never reach a child scan), so it is not listed.
	//
	// Because both children of these outer joins are eligible, the rewrite is robust to
	// determineBuildAndProbeSide + swapJoinChildren, which run BEFORE applyIndices and can physically
	// swap the children and convert LEFT->RIGHT (IsRightJoin) by input-size stats: whichever physical
	// index the match lands on is served (the earlier child-1 hard-coding was stats-dependent, #27952).
	// The loop only rewrites a child that actually carries a fulltext filter (ok=false otherwise).
	if joinNode == nil {
		return false, nil
	}
	changed := false
	for i, childID := range joinNode.Children {
		if !fullTextJoinChildEligible(joinNode, i) {
			continue
		}
		child := builder.qry.Nodes[childID]
		if child == nil || child.NodeType != plan.Node_TABLE_SCAN {
			continue
		}

		newNodeID, ok, err := builder.applyFullTextFiltersForScanInJoin(nodeID, child, colRefCnt, idxColMap)
		if err != nil {
			return false, err
		}
		if ok {
			joinNode.Children[i] = newNodeID
			changed = true
		}
	}

	return changed, nil
}

func (builder *QueryBuilder) applyFullTextFiltersForScanInJoin(nodeID int32, scanNode *plan.Node,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, bool, error) {
	filterids, filterIndexDefs := builder.getFullTextMatchFiltersFromScanNode(scanNode)

	// A join child's scan carries wrapped MATCH predicates too -- `a join b on ... where
	// match(a.body) against('x') > 0.01` has no bare match anywhere, so without this the scan
	// keeps the predicate and throws. There is no project node on this path, so only the
	// scan's own filters are searched.
	wrappedExprs, wrappedIndexDefs := builder.getWrappedFullTextMatches(nil, scanNode, filterids, nil)

	if len(filterids) == 0 && len(wrappedExprs) == 0 {
		return scanNode.NodeId, false, nil
	}

	ctxNodeID := builder.fullTextRewriteContextNodeID(nodeID, scanNode)
	newNodeID, _, _, served, err := builder.applyJoinFullTextIndices(
		ctxNodeID,
		nil,
		scanNode,
		scanNode.Limit,
		scanNode.Offset,
		filterids,
		filterIndexDefs,
		nil,
		nil,
		wrappedExprs,
		wrappedIndexDefs,
		map[int32]int32{},
		colRefCnt,
		idxColMap,
	)
	if err != nil {
		return -1, false, err
	}
	// The PROJECT above the join is visited later, in a call frame that gets nothing back from
	// here; a MATCH in its select list is resolved against this.
	builder.ftJoinServed = append(builder.ftJoinServed, served...)
	joinNode := builder.qry.Nodes[newNodeID]
	joinNode.Limit = DeepCopyExpr(scanNode.Limit)
	joinNode.Offset = DeepCopyExpr(scanNode.Offset)
	scanNode.Limit = nil
	scanNode.Offset = nil

	return newNodeID, true, nil
}

func (builder *QueryBuilder) fullTextRewriteContextNodeID(preferredNodeID int32, scanNode *plan.Node) int32 {
	if preferredNodeID >= 0 && int(preferredNodeID) < len(builder.ctxByNode) && builder.ctxByNode[preferredNodeID] != nil {
		return preferredNodeID
	}
	if scanNode != nil && scanNode.NodeId >= 0 && int(scanNode.NodeId) < len(builder.ctxByNode) && builder.ctxByNode[scanNode.NodeId] != nil {
		return scanNode.NodeId
	}
	return preferredNodeID
}

// fullTextColumnName normalizes the display name carried by a ColRef. The same
// bound column can appear as `title` in a scan predicate and as `ft.title` in
// an expression copied through a projection. The binding/position is the
// authoritative identity; the display name is only the fallback used by the
// lightweight fulltext expression matcher.
func fullTextColumnName(name string) string {
	name = strings.TrimSpace(name)
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
		name = name[dot+1:]
	}
	return strings.ToLower(strings.Trim(name, "`"))
}

func fullTextColumnRefsEqual(left, right *plan.ColRef) bool {
	if left == nil || right == nil {
		return false
	}
	// Within one scan binding, a different column position is authoritative.
	// This guard prevents a real column named `a.body` from being conflated with
	// the column `body` merely because the display-name fallback strips a
	// qualifier. Positions may legitimately be remapped across projection
	// boundaries, so the name fallback remains available when the bindings
	// differ.
	if left.GetRelPos() == right.GetRelPos() && left.GetColPos() != right.GetColPos() {
		return false
	}
	leftName, rightName := fullTextColumnName(left.GetName()), fullTextColumnName(right.GetName())
	if leftName != "" && rightName != "" {
		return leftName == rightName
	}
	return left.GetColPos() == right.GetColPos()
}

// fullTextMatchArgEqual compares MATCH's pattern and mode as execution
// expressions, excluding decimal provenance metadata. A decimal comparison
// may annotate every literal in its expression tree for protocol negotiation;
// that annotation does not change the pattern or mode of a nested MATCH.
func fullTextMatchArgEqual(left, right *plan.Expr) bool {
	if left == nil || right == nil {
		return left == right
	}
	left = DeepCopyExpr(left)
	right = DeepCopyExpr(right)
	clearFullTextMatchArgProvenance(left)
	clearFullTextMatchArgProvenance(right)
	return exprStructuralEqual(left, right)
}

func clearFullTextMatchArgProvenance(expr *plan.Expr) {
	_ = plan.VisitExprTree(expr, func(current *plan.Expr) error {
		if literal := current.GetLit(); literal != nil {
			literal.DecimalLiteralRequiresV82 = false
		}
		if vector := current.GetVec(); vector != nil {
			vector.DecimalLiteralRequiresV82 = false
		}
		return nil
	})
}

func (builder *QueryBuilder) equalsFullTextMatchFunc(fn1 *plan.Function, fn2 *plan.Function) bool {

	nargs1 := len(fn1.Args)
	nargs2 := len(fn2.Args)

	if nargs1 != nargs2 {
		return false
	}

	// Pattern arguments may be bound parameters, so compare the bound
	// expression tree instead of dereferencing literal strings.
	if !fullTextMatchArgEqual(fn1.Args[0], fn2.Args[0]) || !fullTextMatchArgEqual(fn1.Args[1], fn2.Args[1]) {
		return false
	}

	// check index parts
	for i := 2; i < nargs1; i++ {
		if !fullTextColumnRefsEqual(fn1.Args[i].GetCol(), fn2.Args[i].GetCol()) {
			return false
		}
	}

	return true
}

// fulltextServedMatch pairs a MATCH the rewrite actually built an index scan for with the
// node that produces its score column. nodeID is -1 until that node exists.
// replacementExpr publishes a scan-owned normalized slot for Boolean composition;
// nil retains the legacy raw-score lookup through nodeID.
type fulltextServedMatch struct {
	fn              *plan.Function
	nodeID          int32
	replacementExpr *plan.Expr
	// foundExpr is NULL exactly for the rows the index did not return; nil means the score.
	foundExpr *plan.Expr
}

// isServedFullTextMatch reports whether one of served is the SAME MATCH as fn.
//
// The comparison is equalsFullTextMatchFunc -- the same pattern/mode/index-parts test that
// builds eqmap -- NOT the function name. Two MATCHes on one table are two different questions:
// answering `match(body) against('world')` with the scan built for `against('hello')` reports
// the wrong relevance for every row, silently. A MATCH nothing serves is left alone, so it
// reaches execution and raises 20105; an error is the honest answer for a MATCH no index can
// evaluate, and it is what the same query returns today without the wrapped-MATCH rewrites.
//
// This asks only about the match, not about its scan node, so it is usable before the build
// loop has created them.
//
// Index parts are compared by normalized column display name, with the same-binding column
// position taking precedence. That keeps qualified/unqualified copies stable across projection
// remaps while not aliasing two columns with different positions in one scan. Two tables with
// an identically named column would still look equal here, but both sides belong to the SAME
// scan node: the served set is built from that scan's filters and projections, and callers sweep
// only expressions of the project sitting directly over it. The join path uses the
// binding-aware equalsFullTextMatchFuncSameTable variant instead.
func (builder *QueryBuilder) isServedFullTextMatch(fn *plan.Function, served []fulltextServedMatch) bool {
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "fulltext_match" || len(fn.Args) < 2 {
		return false
	}
	for _, s := range served {
		if s.fn != nil && len(s.fn.Args) >= 2 && builder.equalsFullTextMatchFunc(fn, s.fn) {
			return true
		}
	}
	return false
}

// equalsFullTextMatchFuncSameTable is equalsFullTextMatchFunc plus the requirement that the
// index-part columns come from the SAME binding, i.e. the same table instance.
//
// equalsFullTextMatchFunc compares index parts by normalized display name with a same-binding
// position guard, which is sound while both sides belong to one scan. Resolving a MATCH across
// the children of a JOIN breaks that assumption:
// `match(a.body) against('hello')` and `match(b.body) against('hello')` differ only in the
// binding tag of their column argument, so by name alone they look like the same question and
// one table's relevance would be reported for the other's.
func (builder *QueryBuilder) equalsFullTextMatchFuncSameTable(fn1, fn2 *plan.Function) bool {
	if !builder.equalsFullTextMatchFunc(fn1, fn2) {
		return false
	}
	for i := 2; i < len(fn1.Args); i++ {
		c1, c2 := fn1.Args[i].GetCol(), fn2.Args[i].GetCol()
		if c1 == nil || c2 == nil || c1.RelPos != c2.RelPos || c1.ColPos != c2.ColPos {
			return false
		}
	}
	return true
}

// servedFullTextScoreSameTable is servedFullTextScore with the binding-tag-aware comparison,
// for callers whose served set spans more than one table.
func (builder *QueryBuilder) servedFullTextScoreSameTable(fn *plan.Function, served []fulltextServedMatch) *plan.Expr {
	return builder.servedFullTextExpr(fn, served, true)
}

// servedFullTextExpr returns what replaces fn: for a MATCH the score of the index scan built
// for it, for a MATCH cast to BOOL whether that scan returned the row. It returns nil when
// no served scan answers fn.
func (builder *QueryBuilder) servedFullTextExpr(fn *plan.Function, served []fulltextServedMatch, sameTable bool) *plan.Expr {
	if builder.fullTextIfConditionAsBool(fn) {
		return nil
	}
	match, found := fn, false
	if inner := fullTextMatchCastToBool(fn); inner != nil {
		match, found = inner, true
	}
	if match == nil || match.Func == nil || match.Func.ObjName != "fulltext_match" || len(match.Args) < 2 {
		return nil
	}
	for _, s := range served {
		if s.fn == nil || len(s.fn.Args) < 2 {
			continue
		}
		if sameTable && !builder.equalsFullTextMatchFuncSameTable(match, s.fn) ||
			!sameTable && !builder.equalsFullTextMatchFunc(match, s.fn) {
			continue
		}
		var expr *plan.Expr
		switch {
		case found && s.foundExpr != nil:
			expr = DeepCopyExpr(s.foundExpr)
		case s.replacementExpr != nil:
			expr = DeepCopyExpr(s.replacementExpr)
		default:
			expr = builder.fullTextScoreColRef(s.nodeID)
		}
		if expr == nil {
			continue
		}
		if !found {
			return expr
		}
		isFound, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{expr})
		if err != nil {
			return nil
		}
		return isFound
	}
	return nil
}

// fullTextMatchCastToBool returns the MATCH of `cast(MATCH AS BOOL)`, or nil for any other
// function.
func fullTextMatchCastToBool(fn *plan.Function) *plan.Function {
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 ||
		fn.Args[1].GetT() == nil || fn.Args[1].Typ.Id != int32(types.T_bool) {
		return nil
	}
	if match := fn.Args[0].GetF(); match != nil && match.Func != nil && match.Func.ObjName == "fulltext_match" {
		return match
	}
	return nil
}

// fullTextIfConditionAsBool casts a bare MATCH condition of IF, which the binder leaves
// uncast, to BOOL in place. It reports whether fn is an IF.
func (builder *QueryBuilder) fullTextIfConditionAsBool(fn *plan.Function) bool {
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "if" || len(fn.Args) == 0 {
		return false
	}
	if cond, err := fullTextPredicateAsBool(builder.GetContext(), fn.Args[0]); err == nil {
		fn.Args[0] = cond
	}
	return true
}

// fullTextPredicateAsBool casts a predicate that is a bare MATCH to BOOL, so that it is
// replaced by whether the index returned the row.
func fullTextPredicateAsBool(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	if fn := expr.GetF(); fn == nil || fn.Func == nil || fn.Func.ObjName != "fulltext_match" {
		return expr, nil
	}
	return makePlan2CastExpr(ctx, expr, plan.Type{Id: int32(types.T_bool)})
}

// fullTextProjectsMatch reports whether a project list projects a bare MATCH.
func fullTextProjectsMatch(projects []*plan.Expr) bool {
	for _, p := range projects {
		if fn := p.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "fulltext_match" {
			return true
		}
	}
	return false
}

// fullTextProjectedScoreAsBool rewrites each BOOL use of a column that projects a MATCH
// (cast to BOOL, IF condition) into a comparison of that column with zero, so that it keeps
// reading the score once the column is replaced by the MATCH. A negative tag matches columns
// of any binding, as set operations substitute by position.
func fullTextProjectedScoreAsBool(ctx context.Context, expr *plan.Expr, tag int32, projects []*plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return expr
	}
	for i, arg := range fn.Args {
		fn.Args[i] = fullTextProjectedScoreAsBool(ctx, arg, tag, projects)
	}
	switch {
	case fn.Func.ObjName == "cast" && len(fn.Args) == 2 && fn.Args[1].GetT() != nil &&
		fn.Args[1].Typ.Id == int32(types.T_bool):
		if cmp := fullTextProjectedScoreNonZero(ctx, fn.Args[0], tag, projects); cmp != nil {
			return cmp
		}
	case fn.Func.ObjName == "if" && len(fn.Args) > 0:
		if cmp := fullTextProjectedScoreNonZero(ctx, fn.Args[0], tag, projects); cmp != nil {
			fn.Args[0] = cmp
		}
	}
	return expr
}

// fullTextProjectedScoreNonZero returns col <> 0 if col projects a MATCH, otherwise nil.
func fullTextProjectedScoreNonZero(ctx context.Context, col *plan.Expr, tag int32, projects []*plan.Expr) *plan.Expr {
	ref := col.GetCol()
	if ref == nil || (tag >= 0 && ref.RelPos != tag) || ref.ColPos < 0 || int(ref.ColPos) >= len(projects) {
		return nil
	}
	if !fullTextProjectsMatch(projects[ref.ColPos : ref.ColPos+1]) {
		return nil
	}
	cmp, _ := BindFuncExprImplByPlanExpr(ctx, "<>", []*plan.Expr{col, makePlan2Float32ConstExprWithType(0)})
	return cmp
}

// fullTextScoreColRef builds a reference to nodeID's score column, or nil if that node cannot
// supply one.
func (builder *QueryBuilder) fullTextScoreColRef(nodeID int32) *plan.Expr {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil
	}
	ftnode := builder.qry.Nodes[nodeID]
	if ftnode == nil || ftnode.TableDef == nil || len(ftnode.TableDef.Cols) < 2 || len(ftnode.BindingTags) == 0 {
		return nil
	}
	return &plan.Expr{
		Typ: ftnode.TableDef.Cols[1].Typ, // score column
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: ftnode.BindingTags[0], ColPos: 1},
		},
	}
}

// servedFullTextScore returns the score column of the index scan built for fn, or nil when no
// served scan answers this particular MATCH or its node is not usable. Only meaningful after
// the build loop has filled in the node ids.
func (builder *QueryBuilder) servedFullTextScore(fn *plan.Function, served []fulltextServedMatch) *plan.Expr {
	return builder.servedFullTextExpr(fn, served, false)
}

// fullTextScoreRewriter adapts servedFullTextScore into a replaceScoreFnInExprBy callback.
func (builder *QueryBuilder) fullTextScoreRewriter(served []fulltextServedMatch) func(*plan.Function) *plan.Expr {
	return func(fn *plan.Function) *plan.Expr {
		return builder.servedFullTextScore(fn, served)
	}
}

// hasUnservedFullTextMatch reports whether expr contains a fulltext_match that isServed
// rejects. Callers check this BEFORE rewriting: replaceScoreFnInExprBy mutates in place, so a
// predicate that is only half rewritable must be recognised while it is still intact --
// otherwise the served half becomes a column reference the node it is left on cannot resolve.
func hasUnservedFullTextMatch(expr *plan.Expr, isServed func(*plan.Function) bool) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F.Func != nil && e.F.Func.ObjName == "fulltext_match" {
			return !isServed(e.F)
		}
		for _, arg := range e.F.Args {
			if hasUnservedFullTextMatch(arg, isServed) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, sub := range e.List.List {
			if hasUnservedFullTextMatch(sub, isServed) {
				return true
			}
		}
	}
	return false
}

// return map[projid]fiter_id -- position of the projids and filterids but NOT position of ProjectList and FilterList
func (builder *QueryBuilder) findEqualFullTextMatchFunc(projNode *plan.Node, scanNode *plan.Node, projids, filterids []int32) map[int32]int32 {

	eqmap := make(map[int32]int32)

	for i, projid := range projids {
		prexpr := projNode.ProjectList[projid]
		for j, fid := range filterids {
			fexpr := scanNode.FilterList[fid]
			eq := builder.equalsFullTextMatchFunc(prexpr.GetF(), fexpr.GetF())
			if eq {
				eqmap[int32(i)] = int32(j)
			}
		}
	}

	return eqmap
}

func (builder *QueryBuilder) findMatchFullTextIndex(fn *plan.Function, scanNode *plan.Node) *plan.IndexDef {
	if fn == nil || scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return nil
	}
	if len(fn.Args) < 3 || fn.Args[1].GetLit() == nil {
		return nil
	}
	if scanNode.TableDef.Pkey == nil || scanNode.TableDef.Pkey.PkeyColName == "" {
		return nil
	}

	scanTag := scanNode.BindingTags[0]
	argColNames := make([]string, 0, len(fn.Args)-2)
	for j := 2; j < len(fn.Args); j++ {
		col := fn.Args[j].GetCol()
		if col == nil || col.RelPos != scanTag {
			return nil
		}

		colName := col.Name
		if colName == "" {
			if col.ColPos < 0 || int(col.ColPos) >= len(scanNode.TableDef.Cols) {
				return nil
			}
			colName = scanNode.TableDef.Cols[col.ColPos].Name
		}
		argColNames = append(argColNames, colName)
	}

	nargs := len(fn.Args) - 2
	for _, idx := range scanNode.TableDef.Indexes {
		if idx == nil || !idx.TableExist {
			continue
		}
		// A fulltext2 index has two hidden-table defs (storage + metadata) sharing the
		// IndexName; resolve against the STORAGE def so IndexTableName/Parts are the ones
		// the fulltext2 search scan expects. Classic fulltext has a single def.
		if catalog.IsFullText2IndexAlgo(idx.IndexAlgo) {
			if idx.IndexAlgoTableType != catalog.FullText2Index_TblType_Storage {
				continue
			}
		} else if !catalog.IsFullTextIndexAlgo(idx.IndexAlgo) {
			continue
		}
		if len(idx.Parts) != nargs {
			continue
		}

		nfound := 0
		for _, p := range idx.Parts {
			partName := catalog.ResolveAlias(p)
			for _, colName := range argColNames {
				if strings.EqualFold(partName, colName) || strings.EqualFold(p, colName) {
					// found
					nfound++
					break
				}
			}
		}

		if nfound == nargs && nfound == len(idx.Parts) {
			return idx
		}
	}
	return nil
}

// collectNestedFullTextMatches appends every fulltext_match call inside expr to out. Unlike
// the bare-position scans below it descends: `round(match(...),3)` and `match(...) > 0.5` both
// yield their inner MATCH.
func collectNestedFullTextMatches(expr *plan.Expr, out []*plan.Expr) []*plan.Expr {
	if expr == nil {
		return out
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F.Func != nil && e.F.Func.ObjName == "fulltext_match" {
			return append(out, expr)
		}
		for _, arg := range e.F.Args {
			out = collectNestedFullTextMatches(arg, out)
		}
	case *plan.Expr_List:
		for _, sub := range e.List.List {
			out = collectNestedFullTextMatches(sub, out)
		}
	}
	return out
}

// monotoneWrappedFullTextMatch returns the fulltext_match inside expr when expr is that call
// or a wrapper that preserves ordering of the score (round, cast). Used to decide whether a
// comparison against a constant tells us anything about index membership; a wrapper that is
// not order-preserving (negation, subtraction from a constant) must not qualify, because it
// can make the predicate TRUE for a document the index never returns.
// unwrapMonotoneScalar strips order-preserving scalar wrappers (round, cast, floor, ceil) and
// returns the inner expression. Used to see through the cast a comparison inserts around an
// aggregate result before matching the aggregate itself.
// castPreservesZero reports whether cast(x AS t) maps a zero relevance to a deterministic numeric
// zero and preserves ordering. It holds ONLY for casts to a plain numeric type. A cast to YEAR maps
// 0 to 2000 (the two-digit-year rule), and a cast to CHAR/VARCHAR yields the string "0" that a
// later cast can turn non-zero -- CAST(CAST(0 AS CHAR) AS YEAR) = 2000; temporal, bool and bit
// casts are likewise not zero-preserving. The drop-safety and HAVING-membership analyses below must
// NOT see through such a cast: a dropped non-matching row (relevance 0) whose wrapped value is not
// zero would change a SUM/MAX or wrongly satisfy a `> 0` membership predicate.
func castPreservesZero(t plan.Type) bool {
	switch types.T(t.Id) {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128:
		return true
	default:
		return false
	}
}

func unwrapMonotoneScalar(expr *plan.Expr) *plan.Expr {
	for expr != nil {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return expr
		}
		switch fn.Func.ObjName {
		case "round", "cast", "floor", "ceil":
			if len(fn.Args) == 0 {
				return expr
			}
			// A cast to a type that does not preserve zero (YEAR, CHAR, ...) is not
			// order-preserving through zero; stop here so the caller cannot mistake the
			// wrapped aggregate for a bare one and infer membership it does not have.
			if fn.Func.ObjName == "cast" && !castPreservesZero(expr.Typ) {
				return expr
			}
			expr = fn.Args[0]
		default:
			return expr
		}
	}
	return expr
}

func monotoneWrappedFullTextMatch(expr *plan.Expr) *plan.Expr {
	if expr == nil {
		return nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return nil
	}
	switch fn.Func.ObjName {
	case "fulltext_match":
		return expr
	case "round", "cast", "floor", "ceil":
		if len(fn.Args) == 0 {
			return nil
		}
		// A cast to a non-zero-preserving type (YEAR, CHAR, ...) is not order-preserving
		// through zero, so a `wrapped(match) > const` predicate can be TRUE for a document the
		// index never returns; do not discover the MATCH through it.
		if fn.Func.ObjName == "cast" && !castPreservesZero(expr.Typ) {
			return nil
		}
		return monotoneWrappedFullTextMatch(fn.Args[0])
	}
	return nil
}

// wrappedMatchDropSafe finds the fulltext_match inside expr AND proves the wrapper is invariant to
// dropping a non-matching row. Driving the index INNER-joins the matchers before aggregation, so a
// non-matching row (relevance 0) is removed; its wrapped value must therefore be a deterministic,
// non-NULL zero -- the identity for SUM and <= any positive matched relevance for MAX.
//
// This is DISTINCT from monotoneWrappedFullTextMatch, which only discovers the nested MATCH: that
// discovery follows argument 0 and ignores a wrapper's other arguments and NULL behaviour. round
// takes a per-row `digits` (round(score, digits) returns NULL when digits is NULL). If digits is a
// column or nullable, a dropped non-matching row can map to a non-NULL 0 while the kept rows map to
// NULL -- e.g. a group with (body='alpha', digits=NULL) kept and (body='beta', digits=0) dropped
// turns SUM([NULL,0])=0 into SUM([NULL])=NULL, silently losing the group. So every argument other
// than the wrapped value must be a constant, non-NULL literal. floor/ceil take only the value and
// map 0 -> non-NULL 0. A cast is drop-safe ONLY when its target type preserves zero (a plain
// numeric type): CAST(0 AS YEAR)=2000 and CAST(CAST(0 AS CHAR) AS YEAR)=2000 map a dropped
// non-matching row to a non-zero value, changing the aggregate, so castPreservesZero gates it.
// Returns (match, true) only when the whole chain is drop-safe.
func wrappedMatchDropSafe(expr *plan.Expr) (*plan.Expr, bool) {
	for expr != nil {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return nil, false
		}
		switch fn.Func.ObjName {
		case "fulltext_match":
			return expr, true
		case "floor", "ceil", "cast":
			if len(fn.Args) == 0 {
				return nil, false
			}
			if fn.Func.ObjName == "cast" && !castPreservesZero(expr.Typ) {
				return nil, false
			}
			expr = fn.Args[0]
		case "round":
			if len(fn.Args) == 0 {
				return nil, false
			}
			for _, extra := range fn.Args[1:] {
				lit := extra.GetLit()
				if lit == nil || lit.Isnull {
					return nil, false
				}
			}
			expr = fn.Args[0]
		default:
			return nil, false
		}
	}
	return nil, false
}

// nonNegativeConstValue returns the numeric value of a non-negative literal.
// fulltextRuntimeScoreGuard rebuilds the score comparisons on matchFn that the planner
// could not test, as a boolean the engine can.
//
// A threshold only known at EXECUTE -- a prepared '?' -- leaves the plan-time check in
// collectDrivingFullTextMatches with nothing to read. Rather than invent a rule, this
// takes the ACTUAL operator and the ACTUAL threshold off each predicate and asks the
// same question about a relevance of 0: `0 <op> threshold`. True means a document this
// index never returns would satisfy the predicate, so answering from the index would
// drop exactly those rows -- the condition the planner rejects for a literal.
//
// This decides the VALUE only. The OPERATOR is decided at plan time by
// collectDrivingFullTextMatches, which harvests `>` and `>=` alone, so the two paths
// admit the same SHAPES and differ only in when the value is known.
//
// The conjuncts are ANDed, not ORed. `MATCH > ? AND MATCH < ?` is satisfied at
// relevance 0 only when BOTH halves are, so ORing refuses a query the same literals
// are accepted for (`> 0 AND < 5` returns rows). And a LITERAL conjunct counts:
// one that already excludes relevance 0 makes the rewrite safe whatever the runtime
// thresholds are, so no guard is emitted at all.
//
// Returns nil when the rewrite is safe by plan-time reasoning alone -- which includes
// every all-literal query, so those carry no extra argument and no runtime cost.
func (builder *QueryBuilder) fulltextRuntimeScoreGuard(
	filters []*plan.Expr, matchFn *plan.Function) (*plan.Expr, error) {
	var runtimeConds []*plan.Expr
	literalExcludesZero := false
	var walkErr error

	var walk func(expr *plan.Expr)
	walk = func(expr *plan.Expr) {
		if expr == nil || walkErr != nil {
			return
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return
		}
		if fn.Func.ObjName == "and" {
			for _, arg := range fn.Args {
				walk(arg)
			}
			return
		}
		op := fn.Func.ObjName
		switch op {
		case ">", ">=", "<", "<=":
		default:
			return
		}
		if len(fn.Args) != 2 {
			return
		}
		matchSide, constSide := fn.Args[0], fn.Args[1]
		if monotoneWrappedFullTextMatch(matchSide) == nil {
			matchSide, constSide = fn.Args[1], fn.Args[0]
			switch op { // mirror the operator when the threshold is on the left
			case ">":
				op = "<"
			case ">=":
				op = "<="
			case "<":
				op = ">"
			case "<=":
				op = ">="
			}
		}
		inner := monotoneWrappedFullTextMatch(matchSide)
		if inner == nil || !builder.equalsFullTextMatchFuncSameTable(inner.GetF(), matchFn) {
			return
		}
		if v, ok := constValueAsFloat(constSide); ok {
			// Decidable now: this is the test collectDrivingFullTextMatches ran.
			if !zeroRelevanceSatisfies(op, v) {
				literalExcludesZero = true
			}
			return
		}
		if !isExecutionConstantExpr(constSide) {
			return // a per-row expression decides nothing about relevance 0
		}
		cond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), op, []*plan.Expr{
			makePlan2Float64ConstExprWithType(0), DeepCopyExpr(constSide),
		})
		if err != nil {
			walkErr = err
			return
		}
		runtimeConds = append(runtimeConds, cond)
	}

	for _, f := range filters {
		walk(f)
	}
	if walkErr != nil {
		return nil, walkErr
	}
	if literalExcludesZero || len(runtimeConds) == 0 {
		return nil, nil
	}
	guard := runtimeConds[0]
	for _, c := range runtimeConds[1:] {
		var err error
		guard, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{guard, c})
		if err != nil {
			return nil, err
		}
	}
	return guard, nil
}

// zeroRelevanceSatisfies reports whether a document with relevance 0 -- one the index
// never returns -- satisfies `score <op> bound`. When it does, the index cannot answer
// the predicate; this is the plan-time form of the guard above, and it must agree with
// collectDrivingFullTextMatches, which harvests exactly the comparisons where it is false.
func zeroRelevanceSatisfies(op string, bound float64) bool {
	switch op {
	case ">":
		return 0 > bound
	case ">=":
		return 0 >= bound
	case "<":
		return 0 < bound
	case "<=":
		return 0 <= bound
	}
	return true
}

func nonNegativeConstValue(expr *plan.Expr) (float64, bool) {
	lit := expr.GetLit()
	if lit == nil {
		return 0, false
	}
	var v float64
	switch t := lit.Value.(type) {
	case *plan.Literal_I64Val:
		v = float64(t.I64Val)
	case *plan.Literal_U64Val:
		v = float64(t.U64Val)
	case *plan.Literal_Fval:
		v = float64(t.Fval)
	case *plan.Literal_Dval:
		v = t.Dval
	default:
		return 0, false
	}
	if v < 0 {
		return 0, false
	}
	return v, true
}

// collectDrivingFullTextMatches appends the MATCHes that may DRIVE an index scan -- those whose
// predicate can only be true for a document the index actually returns.
//
// This distinction exists because a driver's stream is INNER JOINed to the base scan: building
// one asserts "every result row is in the index result". A MATCH harvested from an OR or a NOT
// breaks that assertion and silently drops rows:
//
//	where match(body) against('hello') > 0.5 or id = 4   -- id 4 has no 'hello' at all
//	where not match(body) against('hello')
//
// Both returned the empty set once any MATCH in them was allowed to drive, instead of id 4.
// So descend through AND only, and accept a leaf just when it is `score > c` (c >= 0) or
// `score >= c` (c > 0), either operand order -- exactly the shapes a non-matching document,
// whose relevance is 0, cannot satisfy.
//
// A MATCH in any other position is not harvested: with no bare MATCH to drive the rewrite the
// query keeps raising 20105, as it did before wrapped matches could drive at all. Supporting
// `score < c` and friends needs the stream LEFT joined with a 0 default rather than a guard
// here, which is a different change (it is also what MySQL does, where a non-matching row has
// relevance 0 rather than no row).
func collectDrivingFullTextMatches(expr *plan.Expr, out []*plan.Expr) []*plan.Expr {
	if expr == nil {
		return out
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return out
	}
	switch fn.Func.ObjName {
	case "and":
		for _, arg := range fn.Args {
			out = collectDrivingFullTextMatches(arg, out)
		}
		return out

	case ">", ">=", "<", "<=":
		if len(fn.Args) != 2 {
			return out
		}
		op := fn.Func.ObjName
		matchSide, constSide := fn.Args[0], fn.Args[1]
		if monotoneWrappedFullTextMatch(matchSide) == nil {
			// reversed form: `0.5 < match(...)` is `match(...) > 0.5`
			matchSide, constSide = fn.Args[1], fn.Args[0]
			switch op {
			case "<":
				op = ">"
			case "<=":
				op = ">="
			default:
				return out // `match(...) < c` is not membership-implying
			}
		}
		matchExpr := monotoneWrappedFullTextMatch(matchSide)
		if matchExpr == nil {
			return out
		}
		// `>` and `>=` only, matching the operators the literal test below can accept.
		// The VALUE is what a runtime threshold hides, and the engine guard re-checks
		// it; the OPERATOR is known here on both paths. Harvesting `<` or `<=` -- which
		// no literal value makes membership-implying -- would give the parameter form
		// an evaluation path the literal form does not have: `MATCH < 0` raises 20105
		// while `MATCH < ?` at 0 would execute and return rows.
		if (op == ">" || op == ">=") && isExecutionConstantExpr(constSide) {
			// The bound arrives at EXECUTE, so the plan-time test below cannot run.
			// Refusing to harvest is not the safe choice it looks like: with no driving
			// stream the MATCH has no evaluation path at all, and EXECUTE fails with
			// 20105 even for an ordinary `> 0`. Harvest it; the same test is carried to
			// the engine by fulltextRuntimeScoreGuard, which rebuilds this comparison
			// against a relevance of 0 for the table function to check.
			return append(out, matchExpr)
		}
		c, ok := nonNegativeConstValue(constSide)
		if !ok {
			return out
		}
		// score > c with c >= 0, or score >= c with c > 0: a relevance of 0 fails both.
		if op == ">" || (op == ">=" && c > 0) {
			return append(out, matchExpr)
		}
		return out
	}
	return out
}

// fulltext2ScoreRangeFromFilters builds the relevance interval implied by the AND-reachable
// `MATCH(...) <op> const` comparisons on ONE served match, for pushing into the fulltext2 search scan.
//
// Only fulltext2 has an engine that can use it (the WAND search scores documents itself);
// classic fulltext search has no equivalent, so callers only build this for fulltext2.
//
// Two rules keep it safe:
//
//   - AND-reachable only. Under an OR or a NOT the predicate does not have to hold for a
//     returned row, so the engine must not drop anything on its account.
//   - Each bound is rounded OUTWARD in float32 space (scoreBoundDown / scoreBoundUp). The SQL
//     comparison is evaluated in double while the engine scores in float32, so a bound
//     converted naively could round the wrong way and drop a row the SQL predicate keeps. The
//     plan keeps its own Filter above the join, so a slightly wide range costs one comparison
//     and never a row.
//
// Returns nil when nothing is pushable.
// scoreBoundDown returns the largest float32 that is still <= v, and scoreBoundUp the
// smallest float32 that is still >= v.
//
// The adjustment has to happen in float32 space, after the conversion. Nudging the float64
// literal by one float64 ULP first does not work: float64->float32 rounds to NEAREST, so a
// literal sitting more than half a float32 ULP away from its neighbour still converts to the
// same float32 and the nudge is swallowed, landing the bound on the WRONG side of v. Two
// literals that do it, both reachable from ordinary SQL:
//
//	score > 0.5000000447034836  -- float64 nudge yields Min 0.5000000596046448 > v, so a
//	                              score of exactly 0.5000000596046448 (which satisfies the
//	                              SQL predicate) is dropped by the exclusive minimum.
//	score < 0.5000000149011612  -- float64 nudge yields Max 0.5 < v, so a score of exactly
//	                              0.5 (which satisfies the SQL predicate) is dropped.
//
// Converting first and stepping outward only when the conversion landed inward keeps the
// invariant the engine relies on -- lower bound <= literal, upper bound >= literal -- and is
// also tighter than an unconditional widen: an exactly representable literal such as 0.5
// needs no slack at all.
func scoreBoundDown(v float64) float32 {
	f := float32(v)
	if float64(f) > v {
		f = math.Nextafter32(f, float32(math.Inf(-1)))
	}
	return f
}

func scoreBoundUp(v float64) float32 {
	f := float32(v)
	if float64(f) < v {
		f = math.Nextafter32(f, float32(math.Inf(1)))
	}
	return f
}

func (builder *QueryBuilder) fulltext2ScoreRangeFromFilters(filters []*plan.Expr, matchFn *plan.Function) *fulltext2.ScoreRange {
	var out *fulltext2.ScoreRange
	setMin := func(v float64, inclusive bool) {
		if out == nil {
			out = &fulltext2.ScoreRange{}
		}
		f := scoreBoundDown(v)
		if !out.HasMin || f > out.Min {
			out.Min, out.HasMin, out.MinInclusive = f, true, inclusive
		}
	}
	setMax := func(v float64, inclusive bool) {
		if out == nil {
			out = &fulltext2.ScoreRange{}
		}
		f := scoreBoundUp(v)
		if !out.HasMax || f < out.Max {
			out.Max, out.HasMax, out.MaxInclusive = f, true, inclusive
		}
	}

	var walk func(expr *plan.Expr)
	walk = func(expr *plan.Expr) {
		if expr == nil {
			return
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return
		}
		if fn.Func.ObjName == "and" {
			for _, arg := range fn.Args {
				walk(arg)
			}
			return
		}
		op := fn.Func.ObjName
		switch op {
		case ">", ">=", "<", "<=":
		default:
			return
		}
		if len(fn.Args) != 2 {
			return
		}
		matchSide, constSide := fn.Args[0], fn.Args[1]
		if monotoneWrappedFullTextMatch(matchSide) == nil {
			matchSide, constSide = fn.Args[1], fn.Args[0]
			switch op { // mirror the operator when the constant is on the left
			case ">":
				op = "<"
			case ">=":
				op = "<="
			case "<":
				op = ">"
			case "<=":
				op = ">="
			}
		}
		inner := monotoneWrappedFullTextMatch(matchSide)
		if inner == nil {
			return
		}
		// Only bounds on THIS match; another MATCH's score says nothing about this stream.
		if !builder.equalsFullTextMatchFuncSameTable(inner.GetF(), matchFn) {
			return
		}
		// A wrapper changes the value being compared (round(score,3) > 0.5 is not score > 0.5),
		// so only push a bound taken directly off the score.
		if matchSide != inner {
			return
		}
		v, ok := constValueAsFloat(constSide)
		if !ok {
			return
		}
		switch op {
		case ">":
			setMin(v, false)
		case ">=":
			setMin(v, true)
		case "<":
			setMax(v, false)
		case "<=":
			setMax(v, true)
		}
	}
	for _, f := range filters {
		walk(f)
	}
	return out
}

// constValueAsFloat reads a numeric literal, negative values included (unlike
// nonNegativeConstValue, which answers a different question).
func constValueAsFloat(expr *plan.Expr) (float64, bool) {
	lit := expr.GetLit()
	if lit == nil {
		return 0, false
	}
	switch t := lit.Value.(type) {
	case *plan.Literal_I64Val:
		return float64(t.I64Val), true
	case *plan.Literal_U64Val:
		return float64(t.U64Val), true
	case *plan.Literal_Fval:
		return float64(t.Fval), true
	case *plan.Literal_Dval:
		return t.Dval, true
	}
	return 0, false
}

// getWrappedFullTextMatches finds MATCHes that are nested inside a larger expression rather
// than being one -- `where match(...) > 0.5`, `select round(match(...),3)` -- and resolves an
// index for each.
//
// getFullTextMatchFiltersFromScanNode and getFullTextMatchFromProject recognise only a BARE
// fulltext_match sitting at a top-level position, so a wrapped one never enters ft_filters: no
// stream is built, and the rewrite is not even entered when it is the query's ONLY match. The
// placeholder then reaches execution and raises 20105. That is why a wrapped MATCH used to work
// only as a passenger, alongside a bare MATCH with identical arguments to drive the rewrite.
//
// Deduplicated against the bare matches and against each other with equalsFullTextMatchFunc, so
// a wrapped copy of a match that already has a stream reuses it instead of building a second
// one -- the same collapsing eqmap does for bare projections. A match no index can serve is
// skipped, leaving it to raise 20105 as before.
//
// Returned exprs are the MATCH calls themselves; the caller appends them to ft_filters, where
// each becomes its own index scan and every wrapped reference to it is resolved by argument.
func (builder *QueryBuilder) getWrappedFullTextMatches(projNode, scanNode *plan.Node,
	filterids, projids []int32) ([]*plan.Expr, []*plan.IndexDef) {

	if scanNode == nil {
		return nil, nil
	}

	candidates := make([]*plan.Expr, 0)
	isBarePos := func(ids []int32, i int) bool {
		for _, id := range ids {
			if int(id) == i {
				return true
			}
		}
		return false
	}
	for i, expr := range scanNode.FilterList {
		if isBarePos(filterids, i) {
			continue // already a driver
		}
		// Only from a MEMBERSHIP-IMPLYING position -- see collectDrivingFullTextMatches. The
		// stream a driver builds is INNER JOINed to the base scan, which ANDs "this document is
		// in the index result" onto the query; harvesting a MATCH out of an OR or a NOT would
		// impose a restriction the query never asked for.
		candidates = collectDrivingFullTextMatches(expr, candidates)
	}
	if projNode != nil {
		for i, expr := range projNode.ProjectList {
			if isBarePos(projids, i) {
				continue
			}
			candidates = collectNestedFullTextMatches(expr, candidates)
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	// everything that already drives a stream: the bare filter and projection matches
	seen := make([]*plan.Function, 0, len(filterids)+len(projids))
	for _, id := range filterids {
		if fn := scanNode.FilterList[id].GetF(); fn != nil {
			seen = append(seen, fn)
		}
	}
	if projNode != nil {
		for _, id := range projids {
			if fn := projNode.ProjectList[id].GetF(); fn != nil {
				seen = append(seen, fn)
			}
		}
	}

	exprs := make([]*plan.Expr, 0, len(candidates))
	idxdefs := make([]*plan.IndexDef, 0, len(candidates))
	for _, cand := range candidates {
		fn := cand.GetF()
		if fn == nil || len(fn.Args) < 2 {
			continue
		}
		dup := false
		for _, s := range seen {
			if builder.equalsFullTextMatchFunc(fn, s) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		idx := builder.findMatchFullTextIndex(fn, scanNode)
		if idx == nil {
			continue // no index can serve it: leave it to throw, as it does today
		}
		seen = append(seen, fn)
		exprs = append(exprs, cand)
		idxdefs = append(idxdefs, idx)
	}
	return exprs, idxdefs
}

// fullTextDriverFuncs returns the fulltext_match functions that already drive a stream -- the bare
// scan-filter matches (filterids) and the wrapped ones -- so a later collector can dedup an
// aggregate copy of one against them instead of building a second scan.
func fullTextDriverFuncs(scanNode *plan.Node, filterids []int32, wrappedExprs []*plan.Expr) []*plan.Function {
	funcs := make([]*plan.Function, 0, len(filterids)+len(wrappedExprs))
	if scanNode != nil {
		for _, id := range filterids {
			if id >= 0 && int(id) < len(scanNode.FilterList) {
				if fn := scanNode.FilterList[id].GetF(); fn != nil {
					funcs = append(funcs, fn)
				}
			}
		}
	}
	for _, e := range wrappedExprs {
		if fn := e.GetF(); fn != nil {
			funcs = append(funcs, fn)
		}
	}
	return funcs
}

// exprContainsFullTextMatch reports whether a fulltext_match appears anywhere in a scalar expr.
func exprContainsFullTextMatch(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	if fn.Func.ObjName == "fulltext_match" {
		return true
	}
	for _, a := range fn.Args {
		if exprContainsFullTextMatch(a) {
			return true
		}
	}
	return false
}

// aggOutputInvariantToMatcherFilter reports whether driving the index from an aggregate HAVING is
// result-preserving: since driving drops each group's non-matching rows before aggregation, EVERY
// aggregate must be a MAX/SUM of one of the driver matches (its value is unchanged by an absent/0
// relevance) and no grouping key may itself be a match. A COUNT(*), AVG, or aggregate over another
// column or a different match would be computed over matchers only and silently wrong for a
// multi-row group, so those queries are left at 20105.
func (builder *QueryBuilder) aggOutputInvariantToMatcherFilter(aggNode *plan.Node, drivers []*plan.Expr) bool {
	if aggNode == nil || len(aggNode.AggList) == 0 {
		return false
	}
	for _, agg := range aggNode.AggList {
		fn := agg.GetF()
		if !safeAggForFullTextDriver(fn) || len(fn.Args) != 1 {
			return false
		}
		m, safe := wrappedMatchDropSafe(fn.Args[0])
		if m == nil || !safe {
			return false
		}
		mfn := m.GetF()
		ok := false
		for _, d := range drivers {
			if df := d.GetF(); df != nil && builder.equalsFullTextMatchFunc(mfn, df) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for _, g := range aggNode.GroupBy {
		if exprContainsFullTextMatch(g) {
			return false
		}
	}
	return true
}

// safeAggForFullTextDriver reports whether an aggregate over a fulltext_match can drive the index
// from a membership-implying HAVING. Driving INNER-joins the scan to the matching rows BEFORE
// aggregation, so it is result-preserving only when the aggregate's value over the whole group
// equals its value over the matching rows alone: MAX and SUM qualify (a non-matching row contributes
// an absent/0 relevance, changing neither the max nor the sum). MIN/AVG/COUNT do NOT -- MIN(match)>0
// means EVERY row in the group matches, and AVG/COUNT change value once the non-matchers are dropped
// -- so those are left to raise 20105 rather than being silently filtered to matchers.
func safeAggForFullTextDriver(fn *plan.Function) bool {
	return IsBuiltinFunction(fn, function.MAX, function.SUM)
}

// getFullTextMatchFromAggHaving collects the fulltext_match inside a MAX/SUM aggregate that a
// membership-implying HAVING predicate (`agg(match) > c`, `agg(match) >= c` with c making relevance 0
// fail) proves must be present, so a grouped query whose ONLY match is the aggregate itself can drive
// the index scan (#29065). Without this the aggregate MATCH is only a consumer -- with no scan-level
// or projected driver `served` is empty and the raw fulltext_match reaches execution as 20105.
//
// The HAVING references the aggregate either as a colref to AggList output or inline; both resolve to
// AggList[k] = safeAgg(monotone(match)). Returned matches are fed as drivers alongside the wrapped
// ones; applyIndicesForAggUsingFullTextIndex rewrites the AggList arg to the served score and the
// HAVING colref then resolves to it. `existing` are the matches that already drive a stream (scan
// filters + wrapped), so an aggregate copy of one reuses it instead of building a second scan.
func (builder *QueryBuilder) getFullTextMatchFromAggHaving(havingPreds []*plan.Expr, aggNode, scanNode *plan.Node,
	existing []*plan.Function) ([]*plan.Expr, []*plan.IndexDef) {
	if aggNode == nil || scanNode == nil || len(aggNode.BindingTags) < 2 {
		return nil, nil
	}
	aggTag := aggNode.BindingTags[1]

	// The match inside a safe aggregate, whether the HAVING holds the aggregate inline or a colref
	// to the AggList output it produces. The comparison casts the aggregate result to compare
	// against the constant, so strip the order-preserving scalar wrappers (cast/round/floor/ceil)
	// that sit between the comparison and the aggregate first.
	matchForAggExpr := func(e *plan.Expr) *plan.Expr {
		e = unwrapMonotoneScalar(e)
		aggfn := e.GetF()
		if aggfn == nil {
			if col := e.GetCol(); col != nil && col.RelPos == aggTag &&
				col.ColPos >= 0 && int(col.ColPos) < len(aggNode.AggList) {
				aggfn = unwrapMonotoneScalar(aggNode.AggList[col.ColPos]).GetF()
			}
		}
		if !safeAggForFullTextDriver(aggfn) || len(aggfn.Args) != 1 {
			return nil
		}
		return monotoneWrappedFullTextMatch(aggfn.Args[0])
	}

	candidates := make([]*plan.Expr, 0)
	var walk func(expr *plan.Expr)
	walk = func(expr *plan.Expr) {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return
		}
		switch fn.Func.ObjName {
		case "and":
			for _, arg := range fn.Args {
				walk(arg)
			}
		case ">", ">=", "<", "<=":
			if len(fn.Args) != 2 {
				return
			}
			op := fn.Func.ObjName
			aggSide, constSide := fn.Args[0], fn.Args[1]
			if matchForAggExpr(aggSide) == nil {
				// reversed form `0 < agg(match)` is `agg(match) > 0`
				aggSide, constSide = fn.Args[1], fn.Args[0]
				switch op {
				case "<":
					op = ">"
				case "<=":
					op = ">="
				default:
					return
				}
			}
			m := matchForAggExpr(aggSide)
			if m == nil {
				return
			}
			// The threshold may be a wrapped constant expression, e.g. FLOOR(1e-1). Reading the
			// wrapper INPUT (unwrapMonotoneScalar) is wrong -- it is order-preserving but not
			// value-preserving: FLOOR(1e-1) unwraps to 0.1, yet its effective value is FLOOR(0.1)=0.
			// A `>=` with an effective threshold of 0 admits zero-score groups, so treating it as a
			// positive threshold would insert the aggregate-preceding INNER JOIN and drop those
			// groups (#29065). Evaluate the full constant instead. A value-preserving cast still
			// folds to its literal; a non-constant (e.g. prepared `?`) does not fold and is left to
			// the runtime score guard.
			folded, ferr := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(constSide),
				builder.compCtx.GetProcess(), false, false)
			if ferr != nil {
				return
			}
			c, ok := nonNegativeConstValue(folded)
			if !ok {
				return
			}
			// score > c (c >= 0) or score >= c (c > 0): a relevance of 0 fails both, so the
			// predicate implies membership. `< / <=` and `>= 0` do not and are left to 20105.
			if op == ">" || (op == ">=" && c > 0) {
				candidates = append(candidates, m)
			}
		}
	}
	for _, pred := range havingPreds {
		walk(pred)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	// Multiple DISTINCT aggregate MATCHes are NOT result-preserving. applyJoinFullTextIndices
	// INNER-joins each driver's index stream by doc_id, so driving would require a SINGLE document
	// to match every pattern -- whereas `HAVING MAX(match(alpha))>0 AND MAX(match(beta))>0` only
	// requires each pattern to occur on SOME (possibly different) row of the group. A group with
	// one row matching alpha and another matching beta satisfies the HAVING but has an empty
	// doc-id intersection, so the group would be silently dropped. Drive only when every aggregate
	// candidate is the SAME MATCH; otherwise leave the query at 20105 (#29065).
	var first *plan.Function
	for _, cand := range candidates {
		fn := cand.GetF()
		if fn == nil {
			continue
		}
		if first == nil {
			first = fn
			continue
		}
		if !builder.equalsFullTextMatchFunc(first, fn) {
			return nil, nil
		}
	}

	// Driving INNER-joins the scan to the matchers BEFORE aggregation, dropping every non-matching
	// row from each group. That is result-preserving ONLY if no output depends on those rows: every
	// aggregate must be a MAX/SUM of a driver match (whose value ignores an absent/0 relevance), and
	// no grouping key may be a match. Any other aggregate -- COUNT(*), AVG, or an aggregate over
	// another column or a different match -- would be silently computed over matchers only, so bail
	// and leave the query at 20105 rather than return wrong rows for a multi-row group (#29065).
	if !builder.aggOutputInvariantToMatcherFilter(aggNode, candidates) {
		return nil, nil
	}

	seen := append([]*plan.Function(nil), existing...)
	exprs := make([]*plan.Expr, 0, len(candidates))
	idxdefs := make([]*plan.IndexDef, 0, len(candidates))
	for _, cand := range candidates {
		fn := cand.GetF()
		if fn == nil || len(fn.Args) < 2 {
			continue
		}
		dup := false
		for _, s := range seen {
			if builder.equalsFullTextMatchFunc(fn, s) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		idx := builder.findMatchFullTextIndex(fn, scanNode)
		if idx == nil {
			continue
		}
		seen = append(seen, fn)
		exprs = append(exprs, cand)
		idxdefs = append(idxdefs, idx)
	}
	return exprs, idxdefs
}

// Get the filters that are fulltext_match() in ScanNode
func (builder *QueryBuilder) getFullTextMatchFiltersFromScanNode(node *plan.Node) ([]int32, []*plan.IndexDef) {

	filterids := make([]int32, 0)
	ftidxs := make([]*plan.IndexDef, 0)

	for i, expr := range node.FilterList {
		fn := expr.GetF()
		if fn == nil {
			continue
		}

		switch fn.Func.ObjName {
		case "fulltext_match":

			idx := builder.findMatchFullTextIndex(fn, node)
			if idx != nil {
				ftidxs = append(ftidxs, idx)
				filterids = append(filterids, int32(i))
			}
		default:
		}
	}

	return filterids, ftidxs
}

// Get the projection that are fulltext_match() in ProjectList
func (builder *QueryBuilder) getFullTextMatchFromProject(projNode *plan.Node, scanNode *plan.Node) ([]int32, []*plan.IndexDef) {
	projids := make([]int32, 0)
	ftidxs := make([]*plan.IndexDef, 0)

	for i, expr := range projNode.ProjectList {
		fn := expr.GetF()
		if fn == nil {
			continue
		}

		switch fn.Func.ObjName {
		case "fulltext_match":

			idx := builder.findMatchFullTextIndex(fn, scanNode)
			if idx != nil {
				ftidxs = append(ftidxs, idx)
				projids = append(projids, int32(i))
			} else {
				// change the fulltext_match function to fulltext_match_score
				// which has return type float32 instead of bool
				projNode.ProjectList[i] = builder.getFullTextMatchScoreExpr(expr)
			}
		default:
		}
	}

	return projids, ftidxs
}

func (builder *QueryBuilder) getFullTextMatchScoreExpr(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()

	// get args(exprs) & types
	argsLength := len(fn.Args)
	argsType := make([]types.Type, argsLength)
	for idx, expr := range fn.Args {
		argsType[idx] = makeTypeByPlan2Expr(expr)
	}

	var funcID int64
	var returnType types.Type

	funcname := "fulltext_match_score"

	// get function definition
	fGet, err := function.GetFunctionByName(builder.GetContext(), funcname, argsType)
	if err != nil {
		panic(err)
	}

	funcID = fGet.GetEncodedOverloadID()
	returnType = fGet.GetReturnType()
	exprType := makePlan2Type(&returnType)
	exprType.NotNullable = function.DeduceNotNullable(funcID, fn.Args)
	newExpr := &Expr{
		Typ: exprType,
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: getFunctionObjRef(funcID, funcname),
				Args: fn.Args,
			},
		},
	}

	return newExpr
}
