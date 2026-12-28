// Copyright 2023 Matrix Origin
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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

const (
	UnsupportedIndexCondition = 0
	EqualIndexCondition       = 1
	NonEqualIndexCondition    = 2
	SpatialIndexCondition     = 3
	RangeIndexCondition       = 4
	KeySetIndexCondition      = 5

	// MaxOverFetchFactor is the maximum multiplier for over-fetching candidates
	// in auto mode vector search. This cap prevents excessive memory usage and
	// candidate processing when filter selectivity is very low (e.g., 0.001).
	// Value of 100 means we fetch at most 100x the original LIMIT value.
	MaxOverFetchFactor = 100.0
)

var spatialIndexPredicateNames = map[string]struct{}{
	"st_contains":   {},
	"st_coveredby":  {},
	"st_covers":     {},
	"st_crosses":    {},
	"st_disjoint":   {},
	"st_equals":     {},
	"st_intersects": {},
	"st_overlaps":   {},
	"st_touches":    {},
	"st_within":     {},
}

var spatialIndexDistanceComparisonNames = map[string]struct{}{
	"<":  {},
	"<=": {},
	"=":  {},
	">=": {},
	">":  {},
}

type specialIndexKind uint8

const (
	specialIndexKindFullText specialIndexKind = 1 << iota
	specialIndexKindVector
	specialIndexKindEquiVector
)

type specialIndexGuard struct {
	fulltextPage *plan.Node
	kinds        specialIndexKind
	scanNodeIDs  []int32
}

type regularIndexTopSortContext struct {
	sortNode         *plan.Node
	sortProjectNode  *plan.Node
	scanNode         *plan.Node
	pushOrderedLimit bool
}

// calculatePostFilterOverFetchFactor returns the over-fetch multiplier based on limit size
// for vector index queries with post-filtering (filters applied after index search).
// Smaller limits need more over-fetching due to higher variance in filtering results.
func calculatePostFilterOverFetchFactor(originalLimit uint64) float64 {
	if originalLimit < 10 {
		return 5.0 // Small limits: 5x
	} else if originalLimit < 50 {
		return 2.0 // Medium limits: 2x
	} else if originalLimit < 100 {
		return 1.5 // Large limits: 1.5x
	} else if originalLimit < 200 {
		return 1.3 // Very large limits: 1.3x
	} else {
		return 1.2 // Huge limits: 1.2x
	}
}

// calculateFilteredPostModeOverFetchFactor returns a fixed, more conservative
// multiplier for filtered post mode. It intentionally avoids statistics-based
// heuristics so the behavior is predictable across plans.
func calculateFilteredPostModeOverFetchFactor(originalLimit uint64) float64 {
	if originalLimit < 50 {
		return 5.0
	} else if originalLimit < 100 {
		return 2.0
	} else if originalLimit < 200 {
		return 1.5
	} else {
		return 1.3
	}
}

func calculateOverFetchLimit(originalLimit uint64, factor float64) uint64 {
	if originalLimit == 0 {
		return 0
	}
	if factor < 1 {
		factor = 1
	}
	multiplied := originalLimit
	if factor > 1 {
		product := float64(originalLimit) * factor
		if product >= float64(math.MaxUint64) {
			multiplied = math.MaxUint64
		} else {
			multiplied = uint64(product)
		}
	}

	withFloor := originalLimit
	if originalLimit > math.MaxUint64-10 {
		withFloor = math.MaxUint64
	} else {
		withFloor += 10
	}
	return max(multiplied, withFloor)
}

func containsDynamicParam(expr *plan.Expr) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_P, *plan.Expr_V:
		return true
	case *plan.Expr_F:
		for _, subExpr := range exprImpl.F.Args {
			if containsDynamicParam(subExpr) {
				return true
			}
		}
	}
	return false
}

// copyScanForIndexPrefilter gives the qualified-PK producer its own bindings
// and predicates. Keep the original scan intact until the rewrite is usable.
func (builder *QueryBuilder) copyScanForIndexPrefilter(ctx *BindContext, scan *Node, filters []*Expr) int32 {
	source := *scan
	source.FilterList = filters
	producer := DeepCopyNode(&source)
	producer.ScanSnapshot = DeepCopySnapshot(scan.ScanSnapshot)
	builder.rebindScanNode(producer)
	id := builder.appendNode(producer, ctx)
	builder.inheritIndexHints(id, scan.NodeId)
	if _, ok := builder.indexHintOwnerByNode[id]; ok && !producer.IndexScanInfo.IsIndexScan {
		// This is an independent read with its own bindings and filters. Its
		// index accesses must return to this scan, not to the original owner.
		builder.indexHintOwnerByNode[id] = id
	}
	return id
}

func isRuntimeConstExpr(expr *plan.Expr) bool {
	return function.IsRuntimeConstant(expr)
}

func checkSpatialIndexFilter(expr *plan.Expr) *plan.ColRef {
	if expr == nil {
		return nil
	}
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 {
		return nil
	}
	if _, ok := spatialIndexPredicateNames[catalog.ToLower(fn.Func.ObjName)]; !ok {
		return checkSpatialIndexDistanceFilter(fn)
	}
	return checkSpatialIndexPredicateFilter(fn)
}

func checkSpatialIndexPredicateFilter(fn *plan.Function) *plan.ColRef {
	if fn == nil || len(fn.Args) != 2 {
		return nil
	}
	if col := fn.Args[0].GetCol(); col != nil && isRuntimeConstExpr(fn.Args[1]) {
		return col
	}
	if col := fn.Args[1].GetCol(); col != nil && isRuntimeConstExpr(fn.Args[0]) {
		return col
	}
	return nil
}

func checkSpatialIndexDistanceFilter(fn *plan.Function) *plan.ColRef {
	if fn == nil || len(fn.Args) != 2 {
		return nil
	}
	if _, ok := spatialIndexDistanceComparisonNames[fn.Func.ObjName]; !ok {
		return nil
	}
	if isRuntimeConstExpr(fn.Args[1]) {
		if col := checkSpatialDistanceExpr(fn.Args[0]); col != nil {
			return col
		}
	}
	if isRuntimeConstExpr(fn.Args[0]) {
		if col := checkSpatialDistanceExpr(fn.Args[1]); col != nil {
			return col
		}
	}
	return nil
}

func checkSpatialDistanceExpr(expr *plan.Expr) *plan.ColRef {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 || catalog.ToLower(fn.Func.ObjName) != "st_distance" {
		return nil
	}
	return checkSpatialIndexPredicateFilter(fn)
}

func findSpatialIndexFilter(idxDef *IndexDef, node *plan.Node) int32 {
	targetColPos, ok := node.TableDef.Name2ColIndex[indexPrimaryPartName(idxDef)]
	if !ok {
		return -1
	}
	for i := range node.FilterList {
		col := checkSpatialIndexFilter(node.FilterList[i])
		if col != nil && col.ColPos == targetColPos {
			return int32(i)
		}
	}
	return -1
}

func buildSpatialIndexColMap(idxDef *IndexDef, node *plan.Node, idxTag int32, idxTableDef *plan.TableDef) map[[2]int32]*plan.Expr {
	partColPos := node.TableDef.Name2ColIndex[indexPrimaryPartName(idxDef)]
	pkColPos := node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
	partKey := [2]int32{node.BindingTags[0], partColPos}
	pkKey := [2]int32{node.BindingTags[0], pkColPos}
	return map[[2]int32]*plan.Expr{
		partKey: GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0),
		pkKey:   GetColExpr(idxTableDef.Cols[1].Typ, idxTag, 1),
	}
}

func exprUsesOnlyMappedCols(expr *plan.Expr, projMap map[[2]int32]*plan.Expr) bool {
	if expr == nil {
		return true
	}
	switch ne := expr.Expr.(type) {
	case *plan.Expr_Col:
		_, ok := projMap[[2]int32{ne.Col.RelPos, ne.Col.ColPos}]
		return ok
	case *plan.Expr_F:
		for _, arg := range ne.F.Args {
			if !exprUsesOnlyMappedCols(arg, projMap) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		// replaceColumnsForExpr does not rewrite list elements.
		return isRuntimeConstExpr(expr)
	case *plan.Expr_W, *plan.Expr_Corr, *plan.Expr_Sub, *plan.Expr_Raw:
		return false
	default:
		return true
	}
}

func (builder *QueryBuilder) prepareSpecialIndexGuards(rootID int32) {
	builder.vectorCandidateAuto = nil
	if builder.protectedScans == nil {
		builder.protectedScans = make(map[int32]int)
	} else {
		for k := range builder.protectedScans {
			delete(builder.protectedScans, k)
		}
	}

	if builder.projectSpecialGuards == nil {
		builder.projectSpecialGuards = make(map[int32]*specialIndexGuard)
	} else {
		for k := range builder.projectSpecialGuards {
			delete(builder.projectSpecialGuards, k)
		}
	}

	builder.collectSpecialIndexGuards(rootID)
}

func (builder *QueryBuilder) resetSpecialIndexGuards() {
	builder.vectorCandidateAuto = nil
	if builder.protectedScans != nil {
		for k := range builder.protectedScans {
			delete(builder.protectedScans, k)
		}
	}
	if builder.projectSpecialGuards != nil {
		for k := range builder.projectSpecialGuards {
			delete(builder.projectSpecialGuards, k)
		}
	}
}

func (builder *QueryBuilder) collectSpecialIndexGuards(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_PROJECT {
		if scanIDs := builder.detectFullTextGuard(node); len(scanIDs) > 0 {
			builder.registerProjectGuard(node.NodeId, specialIndexKindFullText, scanIDs)
		}
		if scanIDs := builder.detectVectorGuard(node); len(scanIDs) > 0 {
			builder.registerProjectGuard(node.NodeId, specialIndexKindVector, scanIDs)
		}
		if scanIDs := builder.detectScalarVectorGuard(node); len(scanIDs) > 0 {
			builder.registerProjectGuard(node.NodeId, specialIndexKindVector, scanIDs)
		}
		if scanIDs := builder.detectEquiVectorJoinGuard(node); len(scanIDs) > 0 {
			builder.registerProjectGuard(node.NodeId, specialIndexKindEquiVector, scanIDs)
		}
	}

	for _, childID := range node.Children {
		builder.collectSpecialIndexGuards(childID)
	}
}

func (builder *QueryBuilder) registerProjectGuard(projID int32, kind specialIndexKind, scanIDs []int32) {
	if len(scanIDs) == 0 {
		return
	}
	if builder.projectSpecialGuards == nil {
		builder.projectSpecialGuards = make(map[int32]*specialIndexGuard)
	}
	if builder.protectedScans == nil {
		builder.protectedScans = make(map[int32]int)
	}

	guard, ok := builder.projectSpecialGuards[projID]
	if !ok {
		guard = &specialIndexGuard{}
		builder.projectSpecialGuards[projID] = guard
	}
	guard.kinds |= kind
	for _, scanID := range scanIDs {
		if !containsInt32(guard.scanNodeIDs, scanID) {
			guard.scanNodeIDs = append(guard.scanNodeIDs, scanID)
		}
		builder.protectedScans[scanID]++
	}
}

func (builder *QueryBuilder) clearProjectGuard(projID int32) {
	if builder.projectSpecialGuards == nil {
		return
	}
	guard, ok := builder.projectSpecialGuards[projID]
	if !ok {
		return
	}

	if builder.protectedScans != nil {
		for _, scanID := range guard.scanNodeIDs {
			if cnt, ok := builder.protectedScans[scanID]; ok {
				if cnt <= 1 {
					delete(builder.protectedScans, scanID)
				} else {
					builder.protectedScans[scanID] = cnt - 1
				}
			}
		}
	}

	delete(builder.projectSpecialGuards, projID)
}

func (builder *QueryBuilder) isScanProtected(scanID int32) bool {
	if builder == nil || builder.protectedScans == nil {
		return false
	}
	return builder.protectedScans[scanID] > 0
}

func (builder *QueryBuilder) suspendScanProtection(scanID int32) func() {
	if builder == nil || builder.protectedScans == nil {
		return func() {}
	}

	originalCount, wasProtected := builder.protectedScans[scanID]
	if wasProtected {
		delete(builder.protectedScans, scanID)
	}

	return func() {
		currentCount, stillProtected := builder.protectedScans[scanID]
		switch {
		case wasProtected && stillProtected:
			builder.protectedScans[scanID] = originalCount + currentCount
		case wasProtected:
			builder.protectedScans[scanID] = originalCount
		case stillProtected:
			builder.protectedScans[scanID] = currentCount
		default:
			delete(builder.protectedScans, scanID)
		}
	}
}

func (builder *QueryBuilder) withSuspendedScanProtection(scanID int32, callback func()) {
	restore := builder.suspendScanProtection(scanID)
	defer restore()
	callback()
}

func containsInt32(list []int32, target int32) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) applyIndices(nodeID int32, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	var err error

	if builder.optimizerHints != nil && builder.optimizerHints.applyIndices != 0 {
		return nodeID, nil
	}

	node := builder.qry.Nodes[nodeID]
	// Remember the original scan so a user JOIN cannot be mistaken for the
	// PK lookup generated by the fulltext rewrite below this sort.
	var scoreScan *plan.Node
	if node.NodeType == plan.Node_SORT && node.Limit != nil && len(node.Children) == 1 {
		if guard := builder.projectSpecialGuards[node.Children[0]]; guard != nil && guard.kinds&specialIndexKindFullText != 0 {
			scoreScan = builder.resolveScanNodeFromProject(builder.qry.Nodes[node.Children[0]], 1)
			if scoreScan != nil {
				// The child rewrite runs first. Let it see the explicit ordering
				// before it builds an implicit sort and a second PK lookup.
				guard.fulltextPage = node
			}
		}
	}
	for i, childID := range node.Children {
		if node.NodeType == plan.Node_JOIN && joinCanConsumeIndexHints(node) &&
			builder.qry.Nodes[childID].NodeType == plan.Node_TABLE_SCAN && builder.scanForcesJoinIndex(childID) {
			continue
		}
		node.Children[i], err = builder.applyIndices(childID, colRefCnt, idxColMap)
		if err != nil {
			return -1, err
		}
	}
	replaceColumnsForNode(node, idxColMap)

	if scoreScan != nil {
		builder.pushFulltext2ScoreLimit(node, scoreScan)
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		return builder.applyIndicesForFilters(nodeID, node, colRefCnt, idxColMap), nil

	case plan.Node_JOIN:
		return builder.applyIndicesForJoins(nodeID, node, colRefCnt, idxColMap)

	case plan.Node_PROJECT:
		//NOTE: This is the entry point for vector index rule on SORT NODE.
		return builder.applyIndicesForProject(nodeID, node, colRefCnt, idxColMap)

	}

	return nodeID, nil
}

func joinCanConsumeIndexHints(node *plan.Node) bool {
	return node != nil && (node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_RIGHT ||
		node.JoinType == plan.Node_SEMI || (node.JoinType == plan.Node_ANTI && node.IsRightJoin))
}

func (builder *QueryBuilder) applyIndicesForFilters(nodeID int32, node *plan.Node,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) int32 {

	if len(node.FilterList) == 0 || len(node.TableDef.Indexes) == 0 {
		return nodeID
	}
	if builder.scanHasMatchedFullTextFilter(node) {
		return nodeID
	}
	if builder.isScanProtected(node.NodeId) {
		return nodeID
	}

	builder.useLowerIndexKeys(node, colRefCnt)
	// 1. Master Index Check
	{
		masterIndexes := make([]*plan.IndexDef, 0)
		for _, indexDef := range node.TableDef.Indexes {
			if indexDef.TableExist && !indexDef.Unique && catalog.IsMasterIndexAlgo(indexDef.IndexAlgo) {
				masterIndexes = append(masterIndexes, indexDef)
			}
		}
		masterIndexes = builder.filterIndexesByScanHints(node, masterIndexes)

		if len(masterIndexes) == 0 {
			goto END0
		}

		for _, expr := range node.FilterList {
			fn := expr.GetF()
			if fn == nil {
				goto END0
			}

			switch fn.Func.ObjName {
			case "=":
				if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
					fn.Args[0], fn.Args[1] = fn.Args[1], fn.Args[0]
				}

				if !isRuntimeConstExpr(fn.Args[1]) {
					goto END0
				}
			case "between":
			case "in":

			default:
				goto END0
			}

			col := fn.Args[0].GetCol()
			if col == nil {
				goto END0
			}
		}
		for _, indexDef := range masterIndexes {
			isAllFilterColumnsIncluded := true
			for _, expr := range node.FilterList {
				fn := expr.GetF()
				col := fn.Args[0].GetCol()
				if !isKeyPresentInList(col.Name, indexDef.Parts) {
					isAllFilterColumnsIncluded = false
					break
				}
			}
			if isAllFilterColumnsIncluded {
				return builder.applyIndicesForFiltersUsingMasterIndex(nodeID, node, indexDef)
			}
		}

	}
END0:
	// 2. Regular Index Check
	{
		return builder.applyIndicesForFiltersRegularIndex(nodeID, node, colRefCnt, idxColMap)
	}
}

func getColSeqFromColDef(tblCol *plan.ColDef) string {
	return fmt.Sprintf("%d", tblCol.GetSeqnum())
}

func (builder *QueryBuilder) applyIndicesForProject(nodeID int32, projNode *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (rootID int32, err error) {
	rootID = -1 // A planning panic must only release protection, not start another rewrite.
	defer func() {
		defer builder.clearProjectGuard(projNode.NodeId)
		if guard := builder.projectSpecialGuards[projNode.NodeId]; err == nil && rootID >= 0 && guard != nil && guard.kinds&specialIndexKindEquiVector != 0 {
			rootID = builder.applyDeferredEquiJoinIndexes(rootID, guard.scanNodeIDs, colRefCnt, idxColMap)
		}
	}()
	var vecCtx *vectorSortContext
	// FullText
	{
		// support the followings:
		// 1. project -> scan
		// 2. project -> sort -> scan
		// 3. project -> aggregate -> scan
		// try to find scanNode, sortNode from projNode
		var sortNode, aggNode *plan.Node
		sortNode = nil
		aggNode = nil
		scanNode := builder.resolveScanNodeFromProject(projNode, 1)
		if scanNode == nil {
			sortNode = builder.resolveSortNode(projNode, 1)
			if sortNode == nil {
				aggNode = builder.resolveAggNode(projNode, 1)
				if aggNode == nil {
					goto END_FULLTEXT
				}
			}

			if sortNode != nil {
				scanNode = builder.resolveScanNodeWithIndex(sortNode, 1)
				if scanNode == nil {
					goto END_FULLTEXT
				}
			}
			if aggNode != nil {
				scanNode = builder.resolveScanNodeWithIndex(aggNode, 1)
				if scanNode == nil {
					goto END_FULLTEXT
				}
			}
		}

		if aggNode != nil {
			// agg node and scan node present
			// get the list of filter that is fulltext_match func
			filterids, filter_ftidxs := builder.getFullTextMatchFiltersFromScanNode(scanNode)
			wrappedFTExprs, wrappedFTIdxs := builder.getWrappedFullText2Matches(nil, scanNode, filterids, nil)

			// apply the match indices (one unified pass handles a mix of MATCH + BM25)
			if len(filterids) > 0 || len(wrappedFTExprs) > 0 {
				return builder.applyIndicesForAggUsingFullTextIndex(nodeID, projNode, aggNode, scanNode,
					filterids, filter_ftidxs, wrappedFTExprs, wrappedFTIdxs, colRefCnt, idxColMap)
			}
		} else {
			// get the list of project that is fulltext_match func
			projids, proj_ftidxs := builder.getFullTextMatchFromProject(projNode, scanNode)

			// get the list of filter that is fulltext_match func
			filterids, filter_ftidxs := builder.getFullTextMatchFiltersFromScanNode(scanNode)
			wrappedFTExprs, wrappedFTIdxs := builder.getWrappedFullText2Matches(projNode, scanNode, filterids, projids)

			// apply the match indices (one unified pass handles a mix of MATCH + BM25)
			if len(filterids) > 0 || len(projids) > 0 || len(wrappedFTExprs) > 0 {
				return builder.applyIndicesForProjectionUsingFullTextIndex(nodeID, projNode, sortNode, scanNode,
					filterids, filter_ftidxs, projids, proj_ftidxs, wrappedFTExprs, wrappedFTIdxs,
					colRefCnt, idxColMap)
			}
		}
	}
END_FULLTEXT:

	// Vector search uses the page limit as its candidate budget. Count
	// over the exact stream instead when the client requested FOUND_ROWS.
	if !builder.sqlCalcFoundRows {
		if rewritten, err := builder.applyScalarVectorIndex(nodeID); rewritten != nodeID || err != nil {
			return rewritten, err
		}
		if rewritten, applied, err := builder.applyVectorIndexForEquiJoin(nodeID); applied || err != nil {
			return rewritten, err
		}

		// 1. Vector Index Check
		// Handle Queries like
		// SELECT id,embedding FROM tbl ORDER BY l2_distance(embedding, "[1,2,3]") LIMIT 10;
		vecCtx = builder.buildVectorSortContext(projNode)
		if vecCtx == nil {
			vecCtx = builder.buildVectorSortContextThroughJoin(projNode)
		}
		if vecCtx != nil {
			if rewritten, applied, err := builder.applyVectorIndexForSortContext(nodeID, vecCtx, colRefCnt, idxColMap); applied || err != nil {
				return rewritten, err
			}
			builder.stabilizeExactVectorSort(vecCtx)
		}
	}
	if guard := builder.projectSpecialGuards[nodeID]; guard != nil && guard.kinds&specialIndexKindEquiVector != 0 {
		// No special rewrite was adopted. Return the original subtree to the
		// ordinary index owner, including its FORCE JOIN-before-filter ordering
		// and error propagation. Do not revisit this PROJECT or an adopted ANN plan.
		builder.clearProjectGuard(nodeID)
		for i, childID := range projNode.Children {
			projNode.Children[i], err = builder.applyIndices(childID, colRefCnt, idxColMap)
			if err != nil {
				return -1, err
			}
		}
		replaceColumnsForNode(projNode, idxColMap)
	}
	// 2. Regular Index Check
	{
		if ctx := builder.buildRegularIndexTopSortContext(projNode); ctx != nil {
			builder.applyRegularIndexTopSort(ctx)
		}
		builder.pushRegularIndexBackfillTop(projNode, colRefCnt)
	}

	return nodeID, nil
}

// pushRegularIndexBackfillTop bounds keys before backfill only when the index
// can evaluate the complete predicate and a total logical SQL order. The final
// SQL Top remains in place. This is not a static reader limit across a JOIN.
func (builder *QueryBuilder) pushRegularIndexBackfillTop(projNode *plan.Node, colRefCnt map[[2]int32]int) {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.sqlCalcFoundRows {
		return
	}
	sortNode := builder.resolveSortNode(projNode, 1)
	if sortNode == nil || sortNode.RankOption != nil || len(sortNode.OrderBy) == 0 || len(sortNode.Children) != 1 {
		return
	}
	candidateLimit, ok := buildCandidateLimit(sortNode.Limit, sortNode.Offset)
	if !ok || !isPositiveLiteralLimit(candidateLimit) {
		return
	}
	candidateCount, _ := getLiteralUint64(candidateLimit)
	project := builder.qry.Nodes[sortNode.Children[0]]
	join := project
	if project.NodeType == plan.Node_PROJECT {
		if len(project.Children) != 1 || len(project.BindingTags) != 1 ||
			project.Limit != nil || project.Offset != nil || len(project.FilterList) != 0 {
			return
		}
		for _, expr := range project.ProjectList {
			if exprMayChangeWhenRepeated(expr) {
				return
			}
		}
		join = builder.qry.Nodes[project.Children[0]]
	}
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INDEX || len(join.Children) != 2 ||
		join.Limit != nil || join.Offset != nil || len(join.OnList) != 1 ||
		len(join.FilterList) != 0 || len(join.RuntimeFilterBuildList) != 0 {
		return
	}
	base, index := builder.qry.Nodes[join.Children[0]], builder.qry.Nodes[join.Children[1]]
	if base.NodeType != plan.Node_TABLE_SCAN || index.NodeType != plan.Node_TABLE_SCAN ||
		base.IndexScanInfo.IsIndexScan || !index.IndexScanInfo.IsIndexScan || index.IndexScanInfo.IsUnique ||
		base.TableDef == nil || base.TableDef.Pkey == nil || len(base.TableDef.Pkey.Names) == 0 ||
		index.TableDef == nil || len(index.TableDef.Cols) < 2 || len(base.BindingTags) != 1 || len(index.BindingTags) != 1 ||
		base.Limit != nil || base.Offset != nil || index.Limit != nil || index.Offset != nil || index.IndexReaderParam != nil ||
		len(base.RuntimeFilterProbeList) != 0 || len(index.RuntimeFilterProbeList) != 0 || len(index.RecvMsgList) != 0 {
		return
	}
	// Pay for another Top only when known SQL cardinality predicts at least
	// a majority reduction in backfill. Default statistics are not evidence.
	if !hasKnownScanCardinality(base.Stats) || !(base.Stats.Outcnt > 2*float64(candidateCount)) {
		return
	}
	// The generated filter also restricts the base scan. All three nodes
	// must be private among reachable consumers; orphan rewrites do not count.
	uses := builder.nodeUseCounts(builder.qry.Steps)
	if uses[join.NodeId] != 1 || uses[base.NodeId] != 1 || uses[index.NodeId] != 1 {
		return
	}
	pkPos, found := base.TableDef.Name2ColIndex[base.TableDef.Pkey.PkeyColName]
	if !found {
		return
	}
	on := join.OnList[0].GetF()
	if on == nil || on.Func == nil || on.Func.ObjName != "=" || len(on.Args) != 2 {
		return
	}
	left, right := on.Args[0].GetCol(), on.Args[1].GetCol()
	if left == nil || right == nil || left.RelPos != base.BindingTags[0] || left.ColPos != pkPos ||
		right.RelPos != index.BindingTags[0] || right.ColPos != 1 {
		return
	}
	var def *plan.IndexDef
	for _, candidate := range base.TableDef.Indexes {
		if usableRegularHintIndex(candidate) && sameIndexName(candidate.IndexName, index.IndexScanInfo.IndexName) {
			def = candidate
			break
		}
	}
	if def == nil {
		return
	}
	colMap, err := builder.regularIndexColumnMap(def, base, index.BindingTags[0], index.TableDef)
	if err != nil {
		return
	}
	// Bound the decoded values introduced by these exact rechecks as well as
	// the retained sort keys. The original access remains valid when declined.
	for ref, expr := range colMap {
		if !types.T(expr.Typ.Id).IsFixedLen() {
			delete(colMap, ref)
		}
	}
	for _, filter := range base.FilterList {
		if !exprUsesOnlyMappedCols(filter, colMap) || exprMayChangeWhenRepeated(filter) {
			return
		}
	}
	orders := make([]*plan.Expr, len(sortNode.OrderBy))
	orderColumns := make([]int32, len(orders))
	orderedColumns := make(map[int32]struct{}, len(orders))
	for i, spec := range sortNode.OrderBy {
		expr := spec.Expr
		if project.NodeType == plan.Node_PROJECT {
			ref := expr.GetCol()
			if ref == nil || ref.RelPos != project.BindingTags[0] || ref.ColPos < 0 || int(ref.ColPos) >= len(project.ProjectList) {
				return
			}
			expr = project.ProjectList[ref.ColPos]
		}
		col := expr.GetCol()
		if col == nil || col.RelPos != base.BindingTags[0] || !exprUsesOnlyMappedCols(expr, colMap) ||
			!types.T(expr.Typ.Id).IsFixedLen() || !encodedOrderMatchesSQLOrder(expr) {
			return
		}
		if _, repeated := orderedColumns[col.ColPos]; repeated {
			return
		}
		orderedColumns[col.ColPos] = struct{}{}
		orders[i] = expr
		orderColumns[i] = col.ColPos
	}
	for _, name := range base.TableDef.Pkey.Names {
		pos, exists := base.TableDef.Name2ColIndex[name]
		if !exists {
			return
		}
		if _, ordered := orderedColumns[pos]; !ordered {
			return
		}
	}
	natural := canUseNaturalBackfillOrder(def, base, orderColumns, sortNode.OrderBy)
	proven := matchingIndexPrefixEqualities(def, base, index)
	allProven := proven != nil || len(base.FilterList) == 0
	var filters []*plan.Expr
	for i, filter := range base.FilterList {
		if proven != nil && proven[i] {
			continue
		}
		allProven = false
		mapped := replaceColumnsForExpr(DeepCopyExpr(filter), colMap)
		if !slices.ContainsFunc(index.FilterList, func(existing *plan.Expr) bool {
			return exprStructuralEqual(existing, mapped)
		}) {
			filters = append(filters, mapped)
		}
	}
	canLimit := allProven && (len(index.FilterList) == 0 ||
		len(index.FilterList) == 1 && proven != nil)
	if len(filters) > 0 {
		increaseRefCntForExprList(filters, 1, colRefCnt)
		index.FilterList = append(index.FilterList, filters...)
		// Refresh the complete private input before Project/Top copies its
		// estimates; keep already selected scheduling contracts intact.
		ReCalcNodeStats(index.NodeId, builder, false, true, false)
	}
	// Publish ordinary Project/Top nodes, retaining the stored primary key.
	// Natural ordering reuses the existing hidden-key/ordered-reader owner.
	tag := builder.genNewBindTag()
	exprs := []*plan.Expr{GetColExpr(index.TableDef.Cols[1].Typ, index.BindingTags[0], 1)}
	var specs []*plan.OrderBySpec
	if natural {
		specs = []*plan.OrderBySpec{{Expr: GetColExpr(exprs[0].Typ, tag, 0), Flag: sortNode.OrderBy[0].Flag}}
	} else {
		specs = make([]*plan.OrderBySpec, len(orders))
		for i, original := range orders {
			expr := replaceColumnsForExpr(DeepCopyExpr(original), colMap)
			pos := int32(0)
			col := expr.GetCol()
			if col == nil || col.RelPos != index.BindingTags[0] || col.ColPos != 1 {
				pos = int32(len(exprs))
				exprs = append(exprs, expr)
			}
			specs[i] = &plan.OrderBySpec{Expr: GetColExpr(expr.Typ, tag, pos), Flag: sortNode.OrderBy[i].Flag}
		}
	}
	projectID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{index.NodeId}, BindingTags: []int32{tag}, ProjectList: exprs,
	}, builder.ctxByNode[index.NodeId])
	sortID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_SORT, Children: []int32{projectID}, OrderBy: specs, Limit: candidateLimit,
	}, builder.ctxByNode[index.NodeId])
	if natural {
		builder.applyRegularIndexTopSort(&regularIndexTopSortContext{
			sortNode: builder.qry.Nodes[sortID], sortProjectNode: builder.qry.Nodes[projectID],
			scanNode: index, pushOrderedLimit: canLimit,
		})
	}
	for _, spec := range builder.qry.Nodes[sortID].OrderBy {
		increaseRefCnt(spec.Expr, 1, colRefCnt)
	}
	increaseRefCntForExprList(builder.qry.Nodes[projectID].ProjectList, 1, colRefCnt)
	increaseRefCntForExprList(join.OnList, -1, colRefCnt)
	join.OnList[0] = replaceColumnsForExpr(DeepCopyExpr(join.OnList[0]), map[[2]int32]*plan.Expr{
		{index.BindingTags[0], 1}: GetColExpr(index.TableDef.Cols[1].Typ, tag, 0),
	})
	increaseRefCntForExprList(join.OnList, 1, colRefCnt)
	join.Children[1] = sortID
}

// canUseNaturalBackfillOrder proves the hidden key matches the complete SQL
// order. It does not authorize truncation before residual predicates.
func canUseNaturalBackfillOrder(def *plan.IndexDef, base *plan.Node, columns []int32, order []*plan.OrderBySpec) bool {
	if !indexOrderColumnsMatch(def, base, columns) {
		return false
	}
	for _, part := range def.Parts {
		pos, ok := base.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
		if !ok {
			return false
		}
		expr := GetColExpr(base.TableDef.Cols[pos].Typ, base.BindingTags[0], pos)
		if !types.T(expr.Typ.Id).IsFixedLen() || !encodedOrderMatchesSQLOrder(expr) {
			return false
		}
	}
	desc := order[0].Flag&plan.OrderBySpec_DESC != 0
	for _, spec := range order {
		if (spec.Flag&plan.OrderBySpec_DESC != 0) != desc ||
			desc && spec.Flag&plan.OrderBySpec_NULLS_FIRST != 0 ||
			!desc && spec.Flag&plan.OrderBySpec_NULLS_LAST != 0 {
			return false
		}
	}
	return true
}

// matchingIndexPrefixEqualities identifies SQL equalities already established
// by an exact encoded prefix. Other SQL and index predicates remain in place.
func matchingIndexPrefixEqualities(def *plan.IndexDef, base, index *plan.Node) []bool {
	if len(base.FilterList) == 0 {
		return nil
	}
	var prefix *plan.Function
	for _, filter := range index.FilterList {
		fn := filter.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "prefix_eq" || len(fn.Args) != 2 {
			continue
		}
		col := fn.Args[0].GetCol()
		serial := fn.Args[1].GetF()
		if col != nil && col.RelPos == index.BindingTags[0] && col.ColPos == 0 &&
			serial != nil && serial.Func != nil && serial.Func.ObjName == "serial_full" {
			prefix = serial
			break
		}
	}
	if prefix == nil || len(prefix.Args) == 0 || len(prefix.Args) > len(base.FilterList) || len(prefix.Args) > len(def.Parts) {
		return nil
	}
	lengths, err := catalog.IndexPrefixLengthsFromParamsWithError(def.IndexAlgoParams)
	if err != nil {
		return nil
	}
	matched := make([]bool, len(base.FilterList))
	for pos, value := range prefix.Args {
		name := catalog.ResolveAlias(def.Parts[pos])
		column, ok := base.TableDef.Name2ColIndex[name]
		if !ok || lengths[name] > 0 || !isStableRegularIndexCursor(value) {
			return nil
		}
		colExpr := GetColExpr(base.TableDef.Cols[column].Typ, base.BindingTags[0], column)
		if !types.T(colExpr.Typ.Id).IsFixedLen() || !encodedOrderMatchesSQLOrder(colExpr) {
			return nil
		}
		found := false
		for i, filter := range base.FilterList {
			eq := filter.GetF()
			if matched[i] || eq == nil || eq.Func == nil || eq.Func.ObjName != "=" || len(eq.Args) != 2 {
				continue
			}
			left, right := eq.Args[0], eq.Args[1]
			if left.GetCol() == nil {
				left, right = right, left
			}
			ref := left.GetCol()
			if ref != nil && ref.RelPos == base.BindingTags[0] && ref.ColPos == column &&
				exprStructuralEqual(right, value) {
				matched[i], found = true, true
				break
			}
		}
		if !found {
			return nil
		}
	}
	return matched
}

func (builder *QueryBuilder) buildRegularIndexTopSortContext(projNode *plan.Node) *regularIndexTopSortContext {
	sortNode := builder.resolveSortNode(projNode, 1)
	if sortNode == nil || len(sortNode.OrderBy) != 1 || sortNode.Limit == nil || sortNode.Offset != nil || sortNode.RankOption != nil {
		return nil
	}

	scanNode := builder.resolveScanNodeWithIndex(sortNode, 1)
	if scanNode == nil || len(scanNode.OrderBy) != 0 {
		return nil
	}
	if !builder.regularIndexScanAllowedByOrderHints(scanNode) {
		return nil
	}

	if len(sortNode.Children) != 1 {
		return nil
	}
	sortProjectNode := builder.qry.Nodes[sortNode.Children[0]]
	if sortProjectNode.NodeType != plan.Node_PROJECT || len(sortProjectNode.BindingTags) == 0 {
		return nil
	}

	orderByCol := sortNode.OrderBy[0].Expr.GetCol()
	if orderByCol == nil || orderByCol.RelPos != sortProjectNode.BindingTags[0] || int(orderByCol.ColPos) >= len(sortProjectNode.ProjectList) {
		return nil
	}

	orderExpr := sortProjectNode.ProjectList[orderByCol.ColPos]
	if !encodedOrderMatchesSQLOrder(orderExpr) {
		return nil
	}
	orderExprCol := orderExpr.GetCol()
	if !canUseRegularIndexHiddenSortKey(scanNode, orderExprCol) {
		return nil
	}
	pushOrderedLimit := canPushRegularIndexOrderedLimit(scanNode)
	if !pushOrderedLimit && isPositiveLiteralLimit(sortNode.Limit) {
		pushOrderedLimit = builder.rewriteRegularIndexCursorRangeFilter(scanNode)
	}

	return &regularIndexTopSortContext{
		sortNode:         sortNode,
		sortProjectNode:  sortProjectNode,
		scanNode:         scanNode,
		pushOrderedLimit: pushOrderedLimit,
	}
}

func usableRegularHintIndex(idxDef *plan.IndexDef) bool {
	return idxDef != nil && idxDef.TableExist && catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) && !isSpatialIndexDef(idxDef)
}

func indexLeadingColumnsMatch(idxDef *plan.IndexDef, tableDef *plan.TableDef, colPositions []int32) bool {
	if idxDef == nil || tableDef == nil || len(colPositions) == 0 || len(idxDef.Parts) < len(colPositions) {
		return false
	}
	for i, colPos := range colPositions {
		if colPos < 0 || int(colPos) >= len(tableDef.Cols) || catalog.ResolveAlias(idxDef.Parts[i]) != tableDef.Cols[colPos].Name {
			return false
		}
	}
	return true
}

// indexOrderColumnsMatch permits ORDER BY to start after a contiguous prefix
// fixed by equalities. A truncated or floating-point key cannot establish a
// single serialized prefix for this purpose.
func indexOrderColumnsMatch(idxDef *plan.IndexDef, scanNode *plan.Node, colPositions []int32) bool {
	if idxDef == nil || scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 || len(colPositions) == 0 {
		return false
	}
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	if err != nil {
		return false
	}
	fixed := 0
	for fixed < len(idxDef.Parts) {
		name := catalog.ResolveAlias(idxDef.Parts[fixed])
		pos, ok := scanNode.TableDef.Name2ColIndex[name]
		if !ok || pos < 0 || int(pos) >= len(scanNode.TableDef.Cols) || prefixLengths[name] > 0 {
			break
		}
		typ := types.T(scanNode.TableDef.Cols[pos].Typ.Id)
		if typ == types.T_float32 || typ == types.T_float64 || !filterListHasConstEqualityOnCol(scanNode.FilterList, scanNode.BindingTags[0], pos) {
			break
		}
		fixed++
	}
	next := fixed
	for _, pos := range colPositions {
		if pos < 0 || int(pos) >= len(scanNode.TableDef.Cols) {
			return false
		}
		name := scanNode.TableDef.Cols[pos].Name
		isFixed := false
		for i := 0; i < fixed; i++ {
			if catalog.ResolveAlias(idxDef.Parts[i]) == name {
				isFixed = true
				break
			}
		}
		if isFixed {
			continue
		}
		if next >= len(idxDef.Parts) || catalog.ResolveAlias(idxDef.Parts[next]) != name || prefixLengths[name] > 0 {
			return false
		}
		next++
	}
	return true
}

// A unique secondary index omits entries with any NULL key part. A full
// index scan is therefore complete only when all qualifying keys are non-NULL.
func hintedIndexScanComplete(idxDef *plan.IndexDef, node *plan.Node) bool {
	if idxDef == nil || node == nil || node.TableDef == nil {
		return false
	}
	if !idxDef.Unique {
		return true
	}
	if len(node.BindingTags) == 0 || len(idxDef.Parts) == 0 {
		return false
	}
	for _, part := range idxDef.Parts {
		pos, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
		if !ok || pos < 0 || int(pos) >= len(node.TableDef.Cols) || node.TableDef.Cols[pos] == nil {
			return false
		}
		if !node.TableDef.Cols[pos].Typ.NotNullable &&
			!filterListHasConstEqualityOnCol(node.FilterList, node.BindingTags[0], pos) &&
			!filterListHasIsNotNullOnCol(node.FilterList, node.BindingTags[0], pos) {
			return false
		}
	}
	return true
}

// IGNORE has precedence over FORCE for PRIMARY as for secondary indexes.
func hintForcesPrimary(scope indexHintScopeSet) bool {
	name := strings.ToLower(PrimaryKeyName)
	if _, ignored := scope.ignore[name]; ignored {
		return false
	}
	_, forced := scope.force[name]
	return forced
}

type forceIndexScope int

const (
	forceIndexForOrder forceIndexScope = iota
	forceIndexForGroup
)

type forceIndexRequirement struct {
	scope     forceIndexScope
	columns   []*plan.Expr
	orderFlag plan.OrderBySpec_OrderByFlag
	block     *BindContext
}

func (builder *QueryBuilder) applyScanOrderingAndHints(nodeID int32, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyScanOrderingAndHintsWithMemo(nodeID, nil, colRefCnt, idxColMap, make(map[forceIndexMemoKey]int32), builder.singleConsumerCheck(nodeID))
}

type forceIndexMemoKey struct {
	nodeID      int32
	requirement string
	scanWide    bool
}

func forceIndexRequirementKey(requirements []forceIndexRequirement) string {
	var key strings.Builder
	for _, requirement := range requirements {
		fmt.Fprintf(&key, "%d:%p:%d:", requirement.scope, requirement.block, requirement.orderFlag)
		for _, expr := range requirement.columns {
			if col := expr.GetCol(); col != nil {
				fmt.Fprintf(&key, "%d/%d,", col.RelPos, col.ColPos)
			} else {
				fmt.Fprintf(&key, "%s,", expr.String())
			}
		}
		key.WriteByte(';')
	}
	return key.String()
}

func (builder *QueryBuilder) applyScanOrderingAndHintsWithMemo(nodeID int32, requirements []forceIndexRequirement, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, memo map[forceIndexMemoKey]int32, singleConsumer func(int32) bool) (int32, error) {
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return nodeID, nil
	}
	nodeBlock := builder.ctxByNode[nodeID]

	localRequirements := requirements
	switch node.NodeType {
	case plan.Node_SORT:
		if len(builder.indexHintsByScan) > 0 && len(node.OrderBy) > 0 {
			columns := make([]*plan.Expr, len(node.OrderBy))
			flag := node.OrderBy[0].Flag
			sameDirection := true
			for i, orderBy := range node.OrderBy {
				columns[i] = DeepCopyExpr(orderBy.Expr)
				sameDirection = sameDirection && orderBy.Flag == flag
			}
			if !sameDirection {
				// The hint may still constrain access, but this index cannot supply
				// a mixed-direction order through one ordered scan.
				columns = nil
			}
			localRequirements = append(slices.Clone(localRequirements), forceIndexRequirement{
				scope: forceIndexForOrder, columns: columns, orderFlag: flag,
				block: nodeBlock,
			})
		}
	case plan.Node_AGG:
		if len(builder.indexHintsByScan) > 0 && len(node.GroupBy) > 0 {
			columns := make([]*plan.Expr, len(node.GroupBy))
			for i, groupBy := range node.GroupBy {
				columns[i] = DeepCopyExpr(groupBy)
			}
			localRequirements = append(slices.Clone(localRequirements), forceIndexRequirement{
				scope: forceIndexForGroup, columns: columns, block: nodeBlock,
			})
		}
	}

	key := forceIndexMemoKey{nodeID: nodeID, requirement: forceIndexRequirementKey(localRequirements)}
	if node.NodeType != plan.Node_TABLE_SCAN {
		if rewritten, ok := memo[key]; ok {
			return rewritten, nil
		}
	}
	if node.NodeType == plan.Node_SORT && (builder.optimizerHints == nil || builder.optimizerHints.applyIndices == 0) {
		inputID, err := builder.applyScanOrder(node, colRefCnt, idxColMap, singleConsumer)
		if err != nil {
			return -1, err
		}
		if inputID != nodeID {
			nodeID = inputID
			node = builder.qry.Nodes[nodeID]
		}
	}

	if node.NodeType == plan.Node_TABLE_SCAN {
		scanKey := forceIndexMemoKey{nodeID: nodeID, scanWide: true}
		if rewritten, ok := memo[scanKey]; ok {
			if rewritten == nodeID && !builder.isScanProtected(nodeID) {
				// An earlier consumer already kept the original scan. Do not
				// publish a covering map that would invalidate that consumer.
				builder.protectedScans[nodeID]++
			}
			return rewritten, nil
		}
		if rewritten, ok := memo[key]; ok {
			return rewritten, nil
		}
		rewritten, err := builder.applyForceIndexHintToScan(node, localRequirements, colRefCnt, idxColMap, memo)
		if err == nil {
			memo[key] = rewritten
			if rewritten == nodeID && !builder.isScanProtected(nodeID) && builder.scanHintsForceIndexes(node) {
				// Remember the unchanged scan only to detect a later consumer.
				// A single consumer still reaches the ordinary filter owner.
				memo[scanKey] = nodeID
			}
		}
		return rewritten, err
	}

	childRequirements := localRequirements
	if node.NodeType == plan.Node_PROJECT {
		childRequirements = translateForceIndexRequirementsThroughProject(node, localRequirements)
	}
	for i, childID := range node.Children {
		// A consumable JOIN owns forced access on its direct scan. Do not
		// publish covering-column replacements before that owner chooses the
		// join access path, even if ORDER BY has its own scoped hint.
		if node.NodeType == plan.Node_JOIN && joinCanConsumeIndexHints(node) &&
			builder.qry.Nodes[childID].NodeType == plan.Node_TABLE_SCAN && builder.scanForcesJoinIndex(childID) {
			continue
		}
		if node.NodeType == plan.Node_PROJECT && len(childRequirements) > 0 && childRequirements[0].block != nil &&
			builder.ctxByNode[childID] != childRequirements[0].block {
			newChildID, err := builder.applyScanOrderingAndHintsWithMemo(childID, nil, colRefCnt, idxColMap, memo, singleConsumer)
			if err != nil {
				return -1, err
			}
			node.Children[i] = newChildID
			continue
		}
		newChildID, err := builder.applyScanOrderingAndHintsWithMemo(childID, childRequirements, colRefCnt, idxColMap, memo, singleConsumer)
		if err != nil {
			return -1, err
		}
		node.Children[i] = newChildID
	}
	replaceColumnsForNode(node, idxColMap)
	memo[key] = nodeID
	return nodeID, nil
}

func translateForceIndexRequirementsThroughProject(projectNode *plan.Node, requirements []forceIndexRequirement) []forceIndexRequirement {
	if projectNode == nil || len(projectNode.BindingTags) == 0 {
		return requirements
	}
	translated := make([]forceIndexRequirement, 0, len(requirements))
	projectTag := projectNode.BindingTags[0]
	for _, requirement := range requirements {
		copyRequirement := requirement
		copyRequirement.columns = make([]*plan.Expr, len(requirement.columns))
		valid := true
		for i, expr := range requirement.columns {
			col := expr.GetCol()
			if col != nil && col.RelPos == projectTag {
				if col.ColPos < 0 || int(col.ColPos) >= len(projectNode.ProjectList) {
					valid = false
					break
				}
				copyRequirement.columns[i] = DeepCopyExpr(projectNode.ProjectList[col.ColPos])
			} else {
				copyRequirement.columns[i] = DeepCopyExpr(expr)
			}
		}
		if valid {
			translated = append(translated, copyRequirement)
		}
	}
	return translated
}

func (builder *QueryBuilder) applyForceIndexHintToScan(scanNode *plan.Node, requirements []forceIndexRequirement, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, memo map[forceIndexMemoKey]int32) (int32, error) {
	if scanNode == nil {
		return -1, nil
	}
	if scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 || scanNode.IndexScanInfo.IsIndexScan {
		return scanNode.NodeId, nil
	}
	hintSet := builder.indexHintsByScan[scanNode.NodeId]
	if hintSet == nil {
		return scanNode.NodeId, nil
	}
	// Preserve bounded filter access first, then matching order/group access.
	// Covering access is the final fallback; an unusable non-covering index
	// must not add an unfiltered scan and backfill solely because it is forced.
	plainOrderForce := false
	if hintSet.scan.forceSpecified && !hintForcesPrimary(hintSet.scan) &&
		!builder.isScanProtected(scanNode.NodeId) && !builder.scanHasMatchedFullTextFilter(scanNode) {
		for _, requirement := range requirements {
			if requirement.scope == forceIndexForOrder {
				plainOrderForce = true
				break
			}
		}
	}
	// Truncated index keys cannot safely participate in forced point selection.
	allowForcedFilter := plainOrderForce && regularIndexesHaveFullValueParts(builder.filterRegularIndexesByScanHints(scanNode, scanNode.TableDef.Indexes))
	if allowForcedFilter && len(scanNode.FilterList) > 0 {
		access := builder.applyIndicesForFilters(scanNode.NodeId, scanNode, colRefCnt, idxColMap)
		if access != scanNode.NodeId {
			builder.protectedScans[scanNode.NodeId]++
			memo[forceIndexMemoKey{nodeID: scanNode.NodeId, scanWide: true}] = access
			return access, nil
		}
	}
	// Raw secondary keys cannot be point-probed using UCA weights. For a
	// forced index with a matching equality, scan its complete decoded value
	// and evaluate the original comparison before backfilling the base row.
	if hintSet.scan.forceSpecified && !hintForcesPrimary(hintSet.scan) &&
		!builder.isScanProtected(scanNode.NodeId) && !builder.scanHasMatchedFullTextFilter(scanNode) {
		for _, idx := range builder.filterRegularIndexesByScanHints(scanNode, scanNode.TableDef.Indexes) {
			filter := forcedRawUCAEquality(idx, scanNode)
			if filter == nil {
				continue
			}
			access, index, err := builder.tryHintedIndexAccess(idx, scanNode, colRefCnt, idxColMap)
			if err != nil {
				return -1, err
			}
			if access == -1 {
				continue
			}
			if access != index {
				idxNode := builder.qry.Nodes[index]
				colMap, err := builder.regularIndexColumnMap(idx, scanNode, idxNode.BindingTags[0], idxNode.TableDef)
				if err != nil {
					return -1, err
				}
				if !exprUsesOnlyMappedCols(filter, colMap) {
					return -1, moerr.NewInternalError(builder.GetContext(), "UCA index filter has no decoded column")
				}
				idxNode.FilterList = []*plan.Expr{replaceColumnsForExpr(DeepCopyExpr(filter), colMap)}
			}
			builder.protectedScans[scanNode.NodeId]++
			memo[forceIndexMemoKey{nodeID: scanNode.NodeId, scanWide: true}] = access
			return access, nil
		}
	}
	for _, requirement := range requirements {
		if len(requirement.columns) == 0 {
			continue
		}
		scope := hintSet.order
		if requirement.scope == forceIndexForGroup {
			scope = hintSet.group
		}
		colPositions := make([]int32, len(requirement.columns))
		matchesScan := true
		for i, expr := range requirement.columns {
			col := expr.GetCol()
			if col == nil || col.RelPos != scanNode.BindingTags[0] {
				matchesScan = false
				break
			}
			colPositions[i] = col.ColPos
		}
		if !matchesScan {
			continue
		}
		if !scope.forceSpecified {
			continue
		}

		// FORCE PRIMARY keeps the base-table access and blocks ordinary secondary-index rewrites.
		if hintForcesPrimary(scope) && (!hintSet.scan.forceSpecified || hintForcesPrimary(hintSet.scan)) {
			builder.protectedScans[scanNode.NodeId]++
			return scanNode.NodeId, nil
		}
		indexes := filterIndexesByHintScope(scanNode.TableDef.Indexes, scope)
		if hintSet.scan.forceSpecified {
			indexes = filterIndexesByHintScope(indexes, hintSet.scan)
		}
		for _, idxDef := range indexes {
			matches := indexLeadingColumnsMatch(idxDef, scanNode.TableDef, colPositions)
			if requirement.scope == forceIndexForOrder {
				matches = indexOrderColumnsMatch(idxDef, scanNode, colPositions)
			}
			if !usableRegularHintIndex(idxDef) || !matches {
				continue
			}
			accessNodeID, idxNodeID, err := builder.tryHintedIndexAccess(idxDef, scanNode, colRefCnt, idxColMap)
			if err != nil {
				return -1, err
			}
			if accessNodeID == -1 {
				continue
			}
			builder.protectedScans[scanNode.NodeId]++
			if requirement.scope == forceIndexForOrder && !IsUnicodeCIIndex(idxDef) && encodedOrderMatchesSQLOrder(requirement.columns...) {
				idxNode := builder.qry.Nodes[idxNodeID]
				idxNode.OrderBy = []*plan.OrderBySpec{{
					Expr: GetColExpr(idxNode.TableDef.Cols[0].Typ, idxNode.BindingTags[0], 0),
					Flag: requirement.orderFlag,
				}}
			}
			return accessNodeID, nil
		}
		if plainOrderForce && requirement.scope == forceIndexForOrder {
			if !allowForcedFilter {
				builder.protectedScans[scanNode.NodeId]++
				return scanNode.NodeId, nil
			}
			return builder.applyForcedCoveringAccess(scanNode, colRefCnt, idxColMap, memo)
		}
		// This index cannot provide the requested ordering/grouping. Only an
		// eligible full-value bounded unique key set may use the filter phase;
		// exposing other point lookups can probe truncated prefix keys.
		filterIndexes := builder.filterRegularIndexesByScanHints(scanNode, scanNode.TableDef.Indexes)
		if !builder.scanHintsForceIndexes(scanNode) || !regularIndexesHaveFullValueParts(filterIndexes) ||
			!hasCompositeUniqueKeySetCandidate(filterIndexes, scanNode) {
			builder.protectedScans[scanNode.NodeId]++
		}
		return scanNode.NodeId, nil
	}
	if plainOrderForce {
		if !allowForcedFilter {
			builder.protectedScans[scanNode.NodeId]++
			return scanNode.NodeId, nil
		}
		return builder.applyForcedCoveringAccess(scanNode, colRefCnt, idxColMap, memo)
	}
	return scanNode.NodeId, nil
}

func hasCompositeUniqueKeySetCandidate(indexes []*IndexDef, node *plan.Node) bool {
	for _, idxDef := range indexes {
		if !usableRegularHintIndex(idxDef) {
			continue
		}
		if _, ok := completeUniqueKeySetFilters(idxDef, node, newIndexKeySetWorkBudget()); ok {
			return true
		}
	}
	return false
}

// Filter selection can choose any hinted regular index, including through the
// complete-equality fallback. Do not expose that phase to truncated keys.
func regularIndexesHaveFullValueParts(indexes []*IndexDef) bool {
	for _, idxDef := range indexes {
		if !usableRegularHintIndex(idxDef) {
			continue
		}
		if !regularIndexHasFullValueParts(idxDef) {
			return false
		}
	}
	return true
}

func regularIndexHasFullValueParts(idx *IndexDef) bool {
	lengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
	return err == nil && len(lengths) == 0
}

func (builder *QueryBuilder) applyForcedCoveringAccess(scanNode *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, memo map[forceIndexMemoKey]int32) (int32, error) {
	remember := func(access int32) (int32, error) {
		builder.protectedScans[scanNode.NodeId]++
		memo[forceIndexMemoKey{nodeID: scanNode.NodeId, scanWide: true}] = access
		return access, nil
	}
	for _, idxDef := range builder.filterRegularIndexesByScanHints(scanNode, scanNode.TableDef.Indexes) {
		if !hintedIndexScanComplete(idxDef, scanNode) {
			continue
		}
		access, err := builder.tryCoveringIndexScan(idxDef, scanNode, colRefCnt, idxColMap)
		if err != nil {
			return -1, err
		}
		if access != -1 {
			return remember(access)
		}
	}
	return remember(scanNode.NodeId)
}

func (builder *QueryBuilder) tryHintedIndexAccess(idxDef *plan.IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, int32, error) {
	if !hintedIndexScanComplete(idxDef, node) {
		return -1, -1, nil
	}
	idxNodeID, err := builder.tryCoveringIndexScan(idxDef, node, colRefCnt, idxColMap)
	if err != nil {
		return -1, -1, err
	}
	if idxNodeID != -1 {
		return idxNodeID, idxNodeID, nil
	}
	return builder.buildHintedIndexBackfillJoin(idxDef, node)
}

func (builder *QueryBuilder) buildHintedIndexBackfillJoin(idxDef *plan.IndexDef, node *plan.Node) (int32, int32, error) {
	if !usableRegularHintIndex(idxDef) || node == nil || node.TableDef == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 {
		return -1, -1, nil
	}
	snapshot := node.ScanSnapshot
	if snapshot == nil {
		snapshot = &Snapshot{}
	}
	pkIdx, ok := node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
	if !ok {
		return -1, -1, nil
	}
	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, err := builder.resolveScanIndex(node, idxDef, snapshot)
	if err != nil {
		return -1, -1, err
	}
	if idxObjRef == nil || idxTableDef == nil {
		if node.QueryPublicationRef != 0 {
			return -1, -1, nil
		}
		return -1, -1, moerr.NewInternalErrorf(builder.GetContext(), "index table metadata for %s is unavailable", idxDef.IndexName)
	}
	if len(idxTableDef.Cols) < 2 {
		return -1, -1, moerr.NewInternalErrorf(builder.GetContext(), "index table metadata for %s has invalid columns", idxDef.IndexName)
	}
	pkExpr := GetColExpr(node.TableDef.Cols[pkIdx].Typ, node.BindingTags[0], pkIdx)
	joinCond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(pkExpr),
		GetColExpr(pkExpr.Typ, idxTag, 1),
	})
	if err != nil {
		return -1, -1, err
	}
	builder.addNameByColRef(idxTag, idxTableDef)
	idxNodeID := builder.appendNode(&plan.Node{
		NodeType:     plan.Node_TABLE_SCAN,
		TableDef:     idxTableDef,
		ObjRef:       idxObjRef,
		ParentObjRef: DeepCopyObjectRef(node.ObjRef),
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan: true, IndexName: idxDef.IndexName, BelongToTable: node.ObjRef.ObjName,
			Parts: slices.Clone(idxDef.Parts), IsUnique: idxDef.Unique, IndexTableName: idxDef.IndexTableName,
		},
		BindingTags:         []int32{idxTag},
		ScanSnapshot:        node.ScanSnapshot,
		QueryPublicationRef: node.QueryPublicationRef,
		OriginViews:         append([]string(nil), node.OriginViews...),
		DirectView:          node.DirectView,
	}, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxNodeID, node.NodeId)
	joinNodeID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{node.NodeId, idxNodeID},
		JoinType: plan.Node_INDEX,
		OnList:   []*plan.Expr{joinCond},
	}, builder.ctxByNode[node.NodeId])
	return joinNodeID, idxNodeID, nil
}

func indexCoversScan(idxDef *plan.IndexDef, node *plan.Node, colRefCnt map[[2]int32]int) bool {
	for i, col := range node.TableDef.Cols {
		if colRefCnt[[2]int32{node.BindingTags[0], int32(i)}] == 0 {
			continue
		}
		covered := false
		for _, part := range idxDef.Parts {
			if catalog.ResolveAlias(part) == col.Name {
				covered = true
				break
			}
		}
		if idxDef.Unique && col.Name == node.TableDef.Pkey.PkeyColName {
			covered = true
		}
		if !covered {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) tryCoveringIndexScan(idxDef *plan.IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	if !usableRegularHintIndex(idxDef) || node == nil || len(node.BindingTags) == 0 || !indexCoversScan(idxDef, node, colRefCnt) {
		return -1, nil
	}

	snapshot := node.ScanSnapshot
	if snapshot == nil {
		snapshot = &Snapshot{}
	}
	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, err := builder.resolveScanIndex(node, idxDef, snapshot)
	if err != nil {
		return -1, err
	}
	if idxObjRef == nil || idxTableDef == nil {
		if node.QueryPublicationRef != 0 {
			return -1, nil
		}
		return -1, moerr.NewInternalErrorf(builder.GetContext(), "index table metadata for %s is unavailable", idxDef.IndexName)
	}
	if len(idxTableDef.Cols) < 2 {
		return -1, moerr.NewInternalErrorf(builder.GetContext(), "index table metadata for %s has invalid columns", idxDef.IndexName)
	}
	colMap, err := builder.regularIndexColumnMap(idxDef, node, idxTag, idxTableDef)
	if err != nil {
		return -1, err
	}
	for key, count := range colRefCnt {
		if key[0] == node.BindingTags[0] && count != 0 {
			if _, ok := colMap[key]; !ok {
				return -1, nil
			}
		}
	}
	newFilters := make([]*plan.Expr, len(node.FilterList))
	for i, filter := range node.FilterList {
		if !exprUsesOnlyMappedCols(filter, colMap) {
			return -1, nil
		}
		newFilters[i] = replaceColumnsForExpr(DeepCopyExpr(filter), colMap)
	}
	for key, expr := range colMap {
		idxColMap[key] = expr
	}
	builder.addNameByColRef(idxTag, idxTableDef)

	idxNode := &plan.Node{
		NodeType:     plan.Node_TABLE_SCAN,
		TableDef:     attachExplainIndexKeyCols(idxTableDef, node.TableDef, idxDef),
		ObjRef:       idxObjRef,
		ParentObjRef: DeepCopyObjectRef(node.ObjRef),
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan: true, IndexName: idxDef.IndexName, BelongToTable: node.ObjRef.ObjName,
			Parts: slices.Clone(idxDef.Parts), IsUnique: idxDef.Unique, IndexTableName: idxDef.IndexTableName,
		},
		FilterList:          newFilters,
		Limit:               node.Limit,
		Offset:              node.Offset,
		BindingTags:         []int32{idxTag},
		ScanSnapshot:        node.ScanSnapshot,
		QueryPublicationRef: node.QueryPublicationRef,
		OriginViews:         append([]string(nil), node.OriginViews...),
		DirectView:          node.DirectView,
	}
	builder.tightenCoveringIndexRange(idxDef, node, idxNode, colMap)
	idxNodeID := builder.appendNode(idxNode, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxNodeID, node.NodeId)
	return idxNodeID, nil
}

func canUseRegularIndexHiddenSortKey(scanNode *plan.Node, orderByCol *plan.ColRef) bool {
	if scanNode == nil || orderByCol == nil || !scanNode.IndexScanInfo.IsIndexScan || scanNode.IndexScanInfo.IsUnique || len(scanNode.BindingTags) == 0 {
		return false
	}

	// Non-unique regular secondary index tables are laid out as:
	//   col0 = hidden serialized key (index parts + base-table PK)
	//   col1 = base-table PK
	// Only under this layout can ORDER BY PK be rewritten to the hidden key safely.
	if len(scanNode.TableDef.Cols) < 2 ||
		scanNode.TableDef.Cols[0].Name != catalog.IndexTableIndexColName ||
		scanNode.TableDef.Cols[1].Name != catalog.IndexTablePrimaryColName {
		return false
	}

	if len(scanNode.IndexScanInfo.Parts) < 2 || len(scanNode.FilterList) == 0 {
		return false
	}

	if orderByCol.RelPos != scanNode.BindingTags[0] || orderByCol.ColPos != 1 {
		return false
	}

	numKeyParts := len(scanNode.IndexScanInfo.Parts) - 1
	return isRegularIndexFullPrefixEquality(scanNode.FilterList[0], numKeyParts)
}

func canPushRegularIndexOrderedLimit(scanNode *plan.Node) bool {
	if scanNode == nil || len(scanNode.IndexScanInfo.Parts) < 2 || len(scanNode.FilterList) != 1 {
		return false
	}
	// Static reader limit is valid only when index scan candidates exactly match the SQL filter.
	numKeyParts := len(scanNode.IndexScanInfo.Parts) - 1
	return isRegularIndexFullPrefixEquality(scanNode.FilterList[0], numKeyParts)
}

// encodedOrderMatchesSQLOrder reports whether encoded regular-index keys and
// storage metadata are proven to share the logical SQL ordering. Scalar float
// encoding has an identity order over NaN payloads, while SQL makes all NaNs
// peers and keeps them last in both directions, so encoded ordering cannot
// replace the logical sort or drive early truncation. Spatial keys must also
// retain the logical sort: storage zonemap comparisons do not support them.
func encodedOrderMatchesSQLOrder(orderExprs ...*plan.Expr) bool {
	for _, expr := range orderExprs {
		if expr == nil {
			return false
		}
		if typ := types.T(expr.Typ.Id); typ == types.T_geometry || typ == types.T_geometry32 {
			return false
		}
		switch types.T(expr.Typ.Id) {
		case types.T_float32, types.T_float64:
			return false
		}
	}
	return len(orderExprs) > 0
}

func isRegularIndexFullPrefixEquality(expr *plan.Expr, numKeyParts int) bool {
	if numKeyParts <= 0 || expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func.ObjName != "prefix_eq" || len(fn.Args) != 2 {
		return false
	}
	serialFn := fn.Args[1].GetF()
	return serialFn != nil && serialFn.Func.ObjName == "serial_full" && len(serialFn.Args) == numKeyParts
}

func (builder *QueryBuilder) rewriteRegularIndexCursorRangeFilter(scanNode *plan.Node) bool {
	if scanNode == nil || scanNode.TableDef == nil || !scanNode.IndexScanInfo.IsIndexScan || scanNode.IndexScanInfo.IsUnique ||
		len(scanNode.BindingTags) == 0 || len(scanNode.IndexScanInfo.Parts) < 2 || len(scanNode.TableDef.Cols) < 2 ||
		len(scanNode.FilterList) != 2 || scanNode.TableDef.Cols[0].Name != catalog.IndexTableIndexColName ||
		scanNode.TableDef.Cols[1].Name != catalog.IndexTablePrimaryColName {
		return false
	}

	numKeyParts := len(scanNode.IndexScanInfo.Parts) - 1
	prefixFilter := scanNode.FilterList[0]
	if !isRegularIndexFullPrefixEquality(prefixFilter, numKeyParts) {
		return false
	}
	prefixFn := prefixFilter.GetF()
	prefixSerial := prefixFn.Args[1].GetF()

	cursorFilter := scanNode.FilterList[1]
	cursorFn := cursorFilter.GetF()
	if cursorFn == nil {
		return false
	}
	cursorCol, _ := classifyRangeBound(cursorFn)
	cursorValue := rangeFilterConstValue(cursorFn)
	if cursorCol == nil || cursorCol.RelPos != scanNode.BindingTags[0] || cursorCol.ColPos != 1 ||
		!isStableRegularIndexCursor(cursorValue) {
		return false
	}
	pkType := scanNode.TableDef.Cols[1].Typ
	if !regularIndexCursorTypeMatches(cursorValue.Typ, pkType) {
		return false
	}

	boundArgs := append(DeepCopyExprList(prefixSerial.Args), DeepCopyExpr(cursorValue))
	bound, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", boundArgs)
	if err != nil {
		return false
	}
	prefix := DeepCopyExpr(prefixFn.Args[1])

	var left, right *plan.Expr
	var flag uint8
	switch canonicalRangeOp(cursorFn) {
	case "<":
		left, right, flag = prefix, bound, 2
	case "<=":
		left, right = prefix, bound
	case ">":
		left, right, flag = bound, prefix, 1
	case ">=":
		left, right = bound, prefix
	default:
		return false
	}

	rangeFilter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "prefix_in_range", []*plan.Expr{
		DeepCopyExpr(prefixFn.Args[0]),
		left,
		right,
		MakePlan2Uint8ConstExprWithType(flag),
	})
	if err != nil {
		return false
	}
	rangeFilter.Selectivity = prefixFilter.Selectivity * cursorFilter.Selectivity
	scanNode.FilterList[0] = rangeFilter
	return true
}

func regularIndexCursorTypeMatches(cursorType, pkType plan.Type) bool {
	if cursorType.Id != pkType.Id {
		return false
	}
	switch types.T(pkType.Id) {
	case types.T_float32, types.T_float64:
		// NaN does not form the same total order under SQL comparison and serialized-key ordering.
		return false
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return cursorType.Width == pkType.Width && cursorType.Scale == pkType.Scale
	default:
		return true
	}
}

func isStableRegularIndexCursor(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V:
		return true
	case *plan.Expr_F:
		return exprImpl.F != nil && exprImpl.F.Func != nil &&
			(exprImpl.F.Func.ObjName == "cast" || exprImpl.F.Func.ObjName == "cast_strict") &&
			len(exprImpl.F.Args) > 0 && isStableRegularIndexCursor(exprImpl.F.Args[0])
	default:
		return false
	}
}

func hasTopValueMessage(node *plan.Node) bool {
	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgTopValue) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) applyRegularIndexTopSort(ctx *regularIndexTopSortContext) {
	hiddenKeyName := builder.getColName(ctx.sortNode.OrderBy[0].Expr.GetCol())
	if hiddenKeyName == "" {
		hiddenKeyName = catalog.IndexTableIndexColName
	}

	projectHiddenKeyExpr := GetColExpr(ctx.scanNode.TableDef.Cols[0].Typ, ctx.scanNode.BindingTags[0], 0)
	projectHiddenKeyExpr.GetCol().Name = hiddenKeyName

	ctx.sortNode.OrderBy[0].Expr = builder.projectIndexSortKey(ctx.sortProjectNode, projectHiddenKeyExpr)

	scanHiddenKeyExpr := GetColExpr(ctx.scanNode.TableDef.Cols[0].Typ, ctx.scanNode.BindingTags[0], 0)
	scanHiddenKeyExpr.GetCol().Name = ctx.scanNode.TableDef.Cols[0].Name
	ctx.scanNode.OrderBy = append(ctx.scanNode.OrderBy, &plan.OrderBySpec{
		Expr: scanHiddenKeyExpr,
		Flag: ctx.sortNode.OrderBy[0].Flag,
	})
	if !builder.isForUpdate && !builder.sqlCalcFoundRows && ctx.sortNode.Offset == nil && ctx.sortNode.RankOption == nil && ctx.pushOrderedLimit {
		applyRegularIndexOrderedLimitParam(ctx.scanNode, ctx.scanNode.OrderBy[len(ctx.scanNode.OrderBy)-1], ctx.sortNode.Limit)
	}

	if !hasTopValueMessage(ctx.sortNode) {
		msgHeader := plan.MsgHeader{
			MsgTag:  builder.genNewMsgTag(),
			MsgType: int32(message.MsgTopValue),
		}
		ctx.sortNode.SendMsgList = append([]plan.MsgHeader{msgHeader}, ctx.sortNode.SendMsgList...)
		ctx.scanNode.RecvMsgList = append(ctx.scanNode.RecvMsgList, msgHeader)
	}
}

func applyRegularIndexOrderedLimitParam(scanNode *plan.Node, orderBy *plan.OrderBySpec, limit *plan.Expr) {
	if scanNode == nil || orderBy == nil || !isPositiveLiteralLimit(limit) {
		return
	}
	scanNode.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{DeepCopyOrderBySpec(orderBy)},
		Limit:   DeepCopyExpr(limit),
	}
}

func isPositiveLiteralLimit(limit *plan.Expr) bool {
	limitValue, literal := getLiteralUint64(limit)
	return literal && limitValue > 0 && limitValue <= maxVectorIndexTopPushdownLimit
}

func (builder *QueryBuilder) detectFullTextGuard(projNode *plan.Node) []int32 {
	var sortNode, aggNode *plan.Node
	scanNode := builder.resolveScanNodeFromProject(projNode, 1)
	if scanNode == nil {
		sortNode = builder.resolveSortNode(projNode, 1)
		if sortNode == nil {
			aggNode = builder.resolveAggNode(projNode, 1)
			if aggNode == nil {
				return nil
			}
		}

		if sortNode != nil {
			scanNode = builder.resolveScanNodeWithIndex(sortNode, 1)
			if scanNode == nil {
				return nil
			}
		}
		if aggNode != nil {
			scanNode = builder.resolveScanNodeWithIndex(aggNode, 1)
			if scanNode == nil {
				return nil
			}
		}
	}

	if scanNode == nil {
		return nil
	}

	if aggNode != nil {
		filterids, _ := builder.getFullTextMatchFiltersFromScanNode(scanNode)
		wrapped, _ := builder.getWrappedFullText2Matches(nil, scanNode, filterids, nil)
		if len(filterids) > 0 || len(wrapped) > 0 {
			return []int32{scanNode.NodeId}
		}
		return nil
	}

	projids, _ := builder.getFullTextMatchFromProject(projNode, scanNode)
	filterids, _ := builder.getFullTextMatchFiltersFromScanNode(scanNode)
	wrapped, _ := builder.getWrappedFullText2Matches(projNode, scanNode, filterids, projids)
	if len(filterids) > 0 || len(projids) > 0 || len(wrapped) > 0 {
		return []int32{scanNode.NodeId}
	}
	return nil
}

func (builder *QueryBuilder) detectVectorGuard(projNode *plan.Node) []int32 {
	vecCtx := builder.buildVectorSortContext(projNode)
	if vecCtx == nil {
		vecCtx = builder.buildVectorSortContextThroughJoin(projNode)
	}
	if vecCtx == nil || vecCtx.scanNode == nil {
		return nil
	}

	multiTableIndexes, err := builder.collectVectorIndexes(vecCtx.scanNode)
	if err != nil {
		return nil
	}
	if len(multiTableIndexes) == 0 {
		return nil
	}

	// Same plugin dispatch as applyIndicesForSort above — the canonical
	// algo set lives in the plugin registry. Hooks.CanApply is the
	// non-destructive probe (it folds prepareXxxIndexContext into a
	// bool); a true answer claims this scan as a vector-index guard
	// site for downstream stat / cardinality decisions.
	//
	// IsVectorIndexAlgo gate: indexplugin.Get matches fulltext too
	// (it's plugin-registered), but fulltext has no ANN ORDER BY
	// concept and must not be claimed as a vector-index guard. The
	// explicit predicate keeps that boundary even if the upstream
	// collectVectorIndexes filter is ever loosened.
	for _, multi := range multiTableIndexes {
		if !indexplugin.IsVectorIndexAlgo(multi.IndexAlgo) ||
			!vectorIndexSupportsContext(vecCtx, multi.IndexAlgo) {
			continue
		}
		p, ok := indexplugin.Get(multi.IndexAlgo)
		if !ok {
			continue
		}
		vctxExt, mtiExt := toPlanplugin(vecCtx, multi)
		applicable, err := p.Plan().CanApply(builder, vctxExt, mtiExt)
		if err != nil {
			return nil
		}
		if applicable {
			return []int32{vecCtx.scanNode.NodeId}
		}
	}
	return nil
}

func vectorIndexSupportsContext(vecCtx *vectorSortContext, algo string) bool {
	return vecCtx == nil || !vecCtx.hasMembership || algo == catalog.MoIndexIvfFlatAlgo.ToString()
}

func (builder *QueryBuilder) collectVectorIndexes(scanNode *plan.Node) (map[string]*MultiTableIndex, error) {
	multiTableIndexes := make(map[string]*MultiTableIndex)
	if scanNode == nil || scanNode.TableDef == nil {
		return multiTableIndexes, nil
	}

	for _, indexDef := range scanNode.TableDef.Indexes {
		if indexplugin.IsVectorIndexAlgo(indexDef.IndexAlgo) {
			if _, ok := multiTableIndexes[indexDef.IndexName]; !ok {
				multiTableIndexes[indexDef.IndexName] = &MultiTableIndex{
					IndexAlgo: catalog.ToLower(indexDef.IndexAlgo),
					IndexDefs: make(map[string]*plan.IndexDef),
				}
			}
			multiTableIndexes[indexDef.IndexName].IndexDefs[catalog.ToLower(indexDef.IndexAlgoTableType)] = indexDef
		}
	}

	for name, multiTableIndex := range multiTableIndexes {
		if err := validateVectorIndexDefGroup(builder.GetContext(), name, multiTableIndex); err != nil {
			return nil, err
		}
	}
	return multiTableIndexes, nil
}

func validateVectorIndexDefGroup(ctx context.Context, indexName string, multiTableIndex *MultiTableIndex) error {
	if multiTableIndex == nil || len(multiTableIndex.IndexDefs) == 0 {
		return nil
	}

	var reference *plan.IndexDef
	for _, indexDef := range multiTableIndex.IndexDefs {
		if indexDef == nil {
			continue
		}
		if reference == nil {
			reference = indexDef
			continue
		}
		if reference.IndexName != indexDef.IndexName ||
			catalog.ToLower(reference.IndexAlgo) != catalog.ToLower(indexDef.IndexAlgo) ||
			!slices.Equal(reference.Parts, indexDef.Parts) {
			return moerr.NewInternalErrorf(ctx, "inconsistent vector index metadata for index %s", indexName)
		}
		if catalog.ToLower(reference.IndexAlgo) == catalog.MoIndexIvfFlatAlgo.ToString() {
			referenceIncludedColumns, err := indexDefIncludedColumns(reference)
			if err != nil {
				return err
			}
			includedColumns, err := indexDefIncludedColumns(indexDef)
			if err != nil {
				return err
			}
			if !slices.Equal(referenceIncludedColumns, includedColumns) {
				return moerr.NewInternalErrorf(ctx, "inconsistent IVF-FLAT INCLUDE metadata for index %s", indexName)
			}
		}
	}
	if reference != nil {
		multiTableIndex.IndexAlgo = catalog.ToLower(reference.IndexAlgo)
	}
	return nil
}

func getVectorIndexIncludedColumns(multiTableIndex *MultiTableIndex) ([]string, error) {
	if multiTableIndex == nil || catalog.ToLower(multiTableIndex.IndexAlgo) != catalog.MoIndexIvfFlatAlgo.ToString() {
		return nil, nil
	}
	for _, tableType := range []string{
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		catalog.SystemSI_IVFFLAT_TblType_Metadata,
		catalog.SystemSI_IVFFLAT_TblType_Centroids,
	} {
		includedColumns, err := indexDefIncludedColumns(multiTableIndex.IndexDefs[tableType])
		if err != nil {
			return nil, err
		}
		if len(includedColumns) > 0 {
			return includedColumns, nil
		}
	}
	return nil, nil
}

// hasPrimaryKeyEquality proves equality on every distinct PK component using
// the same eligible equality classifier as index matching, without a fact map.
func hasPrimaryKeyEquality(node *plan.Node) bool {
	if node == nil || node.TableDef == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 {
		return false
	}
	table := node.TableDef
	parts := table.Pkey.Names
	if len(parts) == 0 || len(parts) > len(node.FilterList) {
		return false
	}
	for i, name := range parts {
		pos, ok := table.Name2ColIndex[name]
		if !ok || pos < 0 || int(pos) >= len(table.Cols) {
			return false
		}
		for _, previous := range parts[:i] {
			if table.Name2ColIndex[previous] == pos {
				return false
			}
		}
		found := false
		for _, filter := range node.FilterList {
			fn := filter.GetF()
			if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 || !hasNonNilFunctionArgs(fn, 2) {
				continue
			}
			kind, col := checkIndexFilter(fn)
			if kind == EqualIndexCondition && col.RelPos == node.BindingTags[0] && col.ColPos == pos {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) applyIndicesForFiltersRegularIndex(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) int32 {
	return builder.applyIndicesForFiltersRegularIndexCandidates(nodeID, node, colRefCnt, idxColMap, nil, true)
}

type synthOrRangeBinding struct {
	origIdx        int
	allowedIndexes map[string]struct{}
}

// addIndexOrRangeFilters exposes a union of bounded integer ranges to the
// regular-index matcher. Keep the SQL predicate as an exact residual: in_range
// is only a candidate-producing predicate, and the original comparisons own
// SQL evaluation (including NULL and conversion behavior).
// It returns a map from each synthesized filter index to its original OR filter
// index and the exact indexes allowed to match it. When single-column unique
// indexes exist on the column, only those unique indexes are bound; otherwise
// non-unique regular indexes whose leading key column matches are bound.
func (builder *QueryBuilder) addIndexOrRangeFilters(node *plan.Node, eligibleIndexes []*IndexDef) map[int]synthOrRangeBinding {
	if node == nil || node.TableDef == nil || len(eligibleIndexes) == 0 {
		return nil
	}
	var synthBindings map[int]synthOrRangeBinding
	initial := len(node.FilterList)
	for i := 0; i < initial; i++ {
		filter := node.FilterList[i]
		if filter == nil || filter.GetF() == nil || filter.GetF().Func.ObjName != "or" {
			continue
		}
		candidate, col, ok := builder.indexOrRangeCandidate(filter)
		if !ok || col == nil || len(node.BindingTags) == 0 || col.RelPos != node.BindingTags[0] ||
			col.ColPos < 0 || int(col.ColPos) >= len(node.TableDef.Cols) {
			continue
		}
		colName := node.TableDef.Cols[col.ColPos].Name
		var allowed map[string]struct{}
		for _, idx := range eligibleIndexes {
			if idx != nil && idx.Unique && idx.TableExist && len(idx.Parts) == 1 &&
				catalog.ResolveAlias(idx.Parts[0]) == colName {
				if allowed == nil {
					allowed = make(map[string]struct{})
				}
				allowed[idx.IndexName] = struct{}{}
			}
		}
		// Prefer single-column unique indexes whenever available. Otherwise
		// bind non-unique regular indexes whose leading column matches colName;
		// multi-column unique indexes remain excluded because NULL trailing
		// parts omit rows from the unique index table.
		if len(allowed) == 0 {
			for _, idx := range eligibleIndexes {
				if idx != nil && !idx.Unique && idx.TableExist && len(idx.Parts) >= 2 &&
					catalog.ResolveAlias(idx.Parts[0]) == colName {
					if allowed == nil {
						allowed = make(map[string]struct{})
					}
					allowed[idx.IndexName] = struct{}{}
				}
			}
		}
		if len(allowed) == 0 {
			continue
		}
		duplicate := false
		for _, existing := range node.FilterList {
			if exprStructuralEqual(existing, candidate) {
				duplicate = true
				break
			}
		}
		if !duplicate {
			candidate.Selectivity = filter.Selectivity
			synthIdx := len(node.FilterList)
			node.FilterList = append(node.FilterList, candidate)
			if synthBindings == nil {
				synthBindings = make(map[int]synthOrRangeBinding)
			}
			synthBindings[synthIdx] = synthOrRangeBinding{
				origIdx:        i,
				allowedIndexes: allowed,
			}
		}
	}
	return synthBindings
}

// indexOrRangeCandidate accepts only OR arms consisting of two opposing
// comparisons on the same integer column. Exact domain normalization prevents
// a comparison's implicit conversion from changing the candidate set.
func (builder *QueryBuilder) indexOrRangeCandidate(expr *plan.Expr) (*plan.Expr, *plan.ColRef, bool) {
	if expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return nil, nil, false
	}
	fn := expr.GetF()
	if fn.Func.ObjName == "or" {
		if len(fn.Args) < 2 {
			return nil, nil, false
		}
		args := make([]*plan.Expr, len(fn.Args))
		var column *plan.ColRef
		for i, arm := range fn.Args {
			candidate, col, ok := builder.indexOrRangeCandidate(arm)
			if !ok || column != nil && (col.RelPos != column.RelPos || col.ColPos != column.ColPos) {
				return nil, nil, false
			}
			args[i] = candidate
			column = col
		}
		candidate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "or", args)
		return candidate, column, err == nil
	}
	if fn.Func.ObjName != "and" || len(fn.Args) != 2 {
		return nil, nil, false
	}
	var lowerFn, upperFn *plan.Function
	var column *plan.ColRef
	for _, bound := range fn.Args {
		boundFn := bound.GetF()
		col, lower := classifyRangeBound(boundFn)
		if col == nil || !types.T(indexComparisonColumn(boundFn).Typ.Id).IsInteger() ||
			column != nil && (col.RelPos != column.RelPos || col.ColPos != column.ColPos) {
			return nil, nil, false
		}
		column = col
		if lower {
			if lowerFn != nil {
				return nil, nil, false
			}
			lowerFn = boundFn
		} else {
			if upperFn != nil {
				return nil, nil, false
			}
			upperFn = boundFn
		}
	}
	if lowerFn == nil || upperFn == nil {
		return nil, nil, false
	}
	colExpr := indexComparisonColumn(lowerFn)
	lower, err := normalizeIndexComparisonBound(builder.GetContext(), DeepCopyExpr(rangeFilterConstValue(lowerFn)), colExpr.Typ)
	if err != nil {
		return nil, nil, false
	}
	upper, err := normalizeIndexComparisonBound(builder.GetContext(), DeepCopyExpr(rangeFilterConstValue(upperFn)), colExpr.Typ)
	if err != nil {
		return nil, nil, false
	}
	var flag uint8
	if canonicalRangeOp(lowerFn) == ">" {
		flag |= 1
	}
	if canonicalRangeOp(upperFn) == "<" {
		flag |= 2
	}
	candidate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "in_range", []*plan.Expr{
		DeepCopyExpr(colExpr), lower, upper, MakePlan2Uint8ConstExprWithType(flag),
	})
	return candidate, column, err == nil
}

// boundedUniqueOrRange counts the largest possible number of keys represented
// by a synthesized union of integer ranges. It deliberately rejects dynamic
// bounds and ranges wider than the index lookup budget.
func boundedUniqueOrRange(expr *plan.Expr, maxKeys int) (int, bool) {
	remaining := uint64(maxKeys)
	var visit func(*plan.Expr) bool
	visit = func(e *plan.Expr) bool {
		if e == nil {
			return false
		}
		fn := e.GetF()
		if fn == nil || fn.Func == nil {
			return false
		}
		if fn.Func.ObjName == "or" {
			if len(fn.Args) < 2 {
				return false
			}
			for _, arg := range fn.Args {
				if !visit(arg) {
					return false
				}
			}
			return true
		}
		if fn.Func.ObjName != "in_range" || len(fn.Args) != 4 || fn.Args[0] == nil || fn.Args[0].GetCol() == nil ||
			fn.Args[1] == nil || fn.Args[2] == nil || fn.Args[3] == nil {
			return false
		}
		colType := types.T(fn.Args[0].Typ.Id)
		if !colType.IsInteger() {
			return false
		}
		bound := func(e *plan.Expr) (string, bool) {
			lit, typ, ok := unwrapConstLiteral(e)
			if !ok {
				return "", false
			}
			return normalizedIntegralLiteral(lit, typ, colType)
		}
		lower, ok := bound(fn.Args[1])
		if !ok {
			return false
		}
		upper, ok := bound(fn.Args[2])
		if !ok {
			return false
		}
		flag := fn.Args[3].GetLit()
		if flag == nil || flag.Isnull {
			return false
		}
		if _, ok := flag.Value.(*plan.Literal_U8Val); !ok || flag.GetU8Val() > 3 {
			return false
		}
		var width uint64
		if isUnsignedIntegralType(colType) {
			lo, err1 := strconv.ParseUint(lower, 10, 64)
			hi, err2 := strconv.ParseUint(upper, 10, 64)
			if err1 != nil || err2 != nil || hi < lo {
				return false
			}
			width = hi - lo
		} else {
			lo, err1 := strconv.ParseInt(lower, 10, 64)
			hi, err2 := strconv.ParseInt(upper, 10, 64)
			if err1 != nil || err2 != nil || hi < lo {
				return false
			}
			width = uint64(hi) - uint64(lo)
		}
		// The inclusive count can overflow only for the full int64/uint64
		// domain. Apply exclusive endpoints before comparing with the budget.
		if width == ^uint64(0) {
			return false
		}
		keys := width + 1
		if flag.GetU8Val()&1 != 0 {
			keys--
		}
		if flag.GetU8Val()&2 != 0 && keys > 0 {
			keys--
		}
		if keys > remaining {
			return false
		}
		remaining -= keys
		return true
	}
	if maxKeys <= 0 || expr == nil || !visit(expr) {
		return 0, false
	}
	return maxKeys - int(remaining), true
}

func hasOrderedPrimaryKey(table *plan.TableDef) bool {
	return table.ClusterBy == nil && table.Pkey != nil && !catalog.IsFakePkName(table.Pkey.PkeyColName)
}

// candidates restricts an existing scan selection to the indexes allowed by
// its JOIN owner. JOIN fallback cannot publish covering-column replacements
// after the parent has already consumed idxColMap.
func (builder *QueryBuilder) applyIndicesForFiltersRegularIndexCandidates(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, candidates map[string]struct{}, allowCovering bool) int32 {
	if len(node.FilterList) == 0 || len(node.TableDef.Indexes) == 0 {
		return nodeID
	}

	forceIndex := builder.scanHintsForceIndexes(node)
	pointBlocked := !forceIndex && hasPrimaryKeyEquality(node)
	if pointBlocked && hasOrderedPrimaryKey(node.TableDef) {
		// A real, physically ordered full PK is already a point lookup.
		// Do not build or score partial secondary candidates for a singleton.
		return nodeID
	}

	sortedSelectivity := 1.0
	for i := range node.FilterList {
		expr := node.FilterList[i]
		fn := expr.GetF()
		if fn == nil {
			continue
		}
		col := fn.Args[0].GetCol()
		if col == nil {
			continue
		}
		// Default statistics leave expression selectivities unset (zero).
		// Only actual estimates can justify a sorted-scan cost preference.
		if !forceIndex && hasKnownScanCardinality(node.Stats) &&
			GetSortOrder(node.TableDef, col.ColPos) == 0 && expr.Selectivity >= 0 && expr.Selectivity <= 0.001 {
			sortedSelectivity = min(sortedSelectivity, node.FilterList[i].Selectivity)
		}
	}

	indexes := make([]*IndexDef, 0, len(node.TableDef.Indexes))
	spatialIndexes := make([]*IndexDef, 0, len(node.TableDef.Indexes))
	for i := range node.TableDef.Indexes {
		if IsUnicodeCIIndex(node.TableDef.Indexes[i]) || !node.TableDef.Indexes[i].TableExist || !catalog.IsRegularIndexAlgo(node.TableDef.Indexes[i].IndexAlgo) {
			continue
		}
		if isSpatialIndexDef(node.TableDef.Indexes[i]) {
			spatialIndexes = append(spatialIndexes, node.TableDef.Indexes[i])
			continue
		}
		indexes = append(indexes, node.TableDef.Indexes[i])
	}
	indexes = builder.filterRegularIndexesByScanHints(node, indexes)
	spatialIndexes = builder.filterIndexesByScanHints(node, spatialIndexes)
	if candidates != nil {
		indexes = slices.DeleteFunc(indexes, func(idx *plan.IndexDef) bool {
			_, ok := candidates[sqlcompat.ToLower(idx.IndexName)]
			return !ok
		})
		spatialIndexes = nil
	}
	if len(indexes) == 0 && len(spatialIndexes) == 0 {
		return nodeID
	}

	originalFilters := node.FilterList
	origFilterLen := len(originalFilters)
	synthBindings := builder.addIndexOrRangeFilters(node, indexes)
	expandedFilters := node.FilterList
	var synthOrigins map[int]int
	if len(synthBindings) > 0 {
		synthOrigins = make(map[int]int, len(synthBindings))
		for k, b := range synthBindings {
			synthOrigins[k] = b.origIdx
		}
	}
	// Keep synthesized or(in_range, ...) out of node.FilterList during point/key-set
	// matching so unselected candidates can never leak into winning index scans.
	node.FilterList = originalFilters
	if len(synthBindings) > 0 {
		defer func() { node.FilterList = originalFilters }()
	}

	scanSnapshot := node.ScanSnapshot
	if scanSnapshot == nil {
		scanSnapshot = &Snapshot{}
	}

	// Preserve the sorted-scan preference for covering and range access.
	if allowCovering && sortedSelectivity == 1 {
		// Apply unique/secondary indices if only indexed column is referenced.
		// Expose each synthesized range union only to the index(es) bound to it.
		for i := range indexes {
			idxDef := indexes[i]
			var idxSynthOrigins map[int]int
			if len(synthBindings) > 0 {
				var idxFilters []*plan.Expr
				for synthIdx := origFilterLen; synthIdx < len(expandedFilters); synthIdx++ {
					binding, ok := synthBindings[synthIdx]
					if !ok {
						continue
					}
					if _, allowed := binding.allowedIndexes[idxDef.IndexName]; !allowed {
						continue
					}
					if idxFilters == nil {
						idxFilters = make([]*plan.Expr, origFilterLen, len(expandedFilters))
						copy(idxFilters, originalFilters)
						idxSynthOrigins = make(map[int]int)
					}
					idxSynthOrigins[len(idxFilters)] = binding.origIdx
					idxFilters = append(idxFilters, expandedFilters[synthIdx])
				}
				if idxFilters != nil {
					node.FilterList = idxFilters
				} else {
					node.FilterList = originalFilters
				}
			}
			ret := builder.tryIndexOnlyScanWithOrigFilters(idxDef, node, colRefCnt, idxColMap, scanSnapshot, origFilterLen, idxSynthOrigins)
			if ret != -1 {
				return ret
			}
		}
		node.FilterList = originalFilters
		for i := range spatialIndexes {
			ret := builder.trySpatialIndexOnlyScan(spatialIndexes[i], node, colRefCnt, idxColMap, scanSnapshot)
			if ret != -1 {
				return ret
			}
		}
	}
	// Small tables may not be flushed yet, or an index may not be more expensive.
	ignoreStats := forceIndex || node.Stats.TableCnt < 50000
	keySetBudget := newIndexKeySetWorkBudget()
	var declinedKeySets map[int]struct{}
	idxToChoose := -1
	var filterIdx []int32
	keySetSize := 0
	var sampleBuf [engine.MaxPointSampleCandidates]indexPointAccess
	group := sampleBuf[:0]
	if !pointBlocked {
		if allowCovering && !ignoreStats && !builder.isPrepareStatement && sortedSelectivity == 1 && len(spatialIndexes) == 0 &&
			len(indexes) >= 2 && len(indexes) <= len(sampleBuf) {
			idxToChoose, filterIdx, keySetSize = builder.selectPointIndexWithBudget(indexes, node, ignoreStats, sortedSelectivity, true, keySetBudget, declinedKeySets, &group)
		} else {
			idxToChoose, filterIdx, keySetSize = builder.selectPointIndexWithBudget(indexes, node, ignoreStats, sortedSelectivity, true, keySetBudget, declinedKeySets)
		}
	}
	selectEqualityFallback := func() {
		idxToChoose, filterIdx, keySetSize = builder.selectPointIndexWithBudget(indexes, node, ignoreStats, sortedSelectivity, false, keySetBudget, nil)
	}
	allowedByScanStats := func() bool {
		// A schema-proven singleton may bypass the broad-scan guard. A key
		// set is not a singleton, and must use the ordinary guard.
		singletonPoint := idxToChoose != -1 && keySetSize == 0 && indexes[idxToChoose].Unique &&
			len(filterIdx) == len(indexes[idxToChoose].Parts) && hasKnownScanCardinality(node.Stats)
		if ignoreStats || singletonPoint {
			return true
		}
		if catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) &&
			(node.Stats.Selectivity >= InFilterSelectivityLimit/2 || node.Stats.Outcnt >= InFilterCardLimitNonPK) {
			return false
		}
		return !(node.Stats.Selectivity >= InFilterSelectivityLimit ||
			node.Stats.Outcnt >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)))
	}
	// The OR estimate can be much broader than the actual number of keys in
	// bounded integer ranges. Reconsider a unique-index lookup using the
	// proven key count under the usual cost and sorted-scan guards.
	applyBoundedOrRange := func() (int32, bool) {
		for synthIdx := origFilterLen; synthIdx < len(expandedFilters); synthIdx++ {
			binding, ok := synthBindings[synthIdx]
			if !ok {
				continue
			}
			keyCount, ok := boundedUniqueOrRange(expandedFilters[synthIdx], InFilterCardLimitNonPK)
			if !ok || !hasKnownScanCardinality(node.Stats) ||
				!indexKeySetWorthwhile(builder.indexKeySetCostStats(node.Stats), keyCount, forceIndex) {
				continue
			}
			rows := float64(keyCount)
			selectivity := rows / node.Stats.TableCnt
			if catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) &&
				(selectivity >= InFilterSelectivityLimit/2 || rows >= InFilterCardLimitNonPK) {
				continue
			}
			if selectivity >= InFilterSelectivityLimit ||
				rows >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)) ||
				selectivity >= sortedSelectivity {
				continue
			}
			for _, idxDef := range indexes {
				if idxDef == nil || !idxDef.Unique || len(idxDef.Parts) != 1 {
					continue
				}
				if _, ok := binding.allowedIndexes[idxDef.IndexName]; !ok {
					continue
				}
				node.FilterList = expandedFilters
				retID, scanID := builder.applyIndexJoinWithOrigFilters(idxDef, node, NonEqualIndexCondition,
					[]int32{int32(synthIdx)}, scanSnapshot, origFilterLen, synthOrigins)
				if scanID >= 0 {
					return retID, true
				}
			}
		}
		node.FilterList = originalFilters
		return 0, false
	}
	if !allowedByScanStats() {
		// A rejected broad scan estimate can hide a complete unique key set,
		// including when a nonunique candidate was ranked first. Only admit
		// one after exact lowering establishes its actual candidate bound.
		if !pointBlocked {
			if retID, idxTableNodeID := builder.applyBoundedUniqueKeySet(indexes, node, scanSnapshot, sortedSelectivity, keySetBudget, declinedKeySets); idxTableNodeID >= 0 {
				return retID
			}
		}
		if retID, ok := applyBoundedOrRange(); ok {
			return retID
		}
		if keySetSize == 0 {
			return nodeID
		}
		// The key-set gate must not mask a previously usable equality point.
		selectEqualityFallback()
		if !allowedByScanStats() {
			return nodeID
		}
	}

	if idxToChoose >= 0 && keySetSize == 0 && len(group) > 1 {
		winner, sampled := builder.preferredPointIndex(node, indexes, group)
		propagateKeySetControlError(builder.GetContext(), context.Cause(builder.GetContext()))
		if winner >= 0 && group[winner].index != idxToChoose {
			access := group[winner]
			prepared, err := builder.prepareIndexJoin(indexes[access.index], node, EqualIndexCondition, access.filters, scanSnapshot)
			propagateKeySetControlError(builder.GetContext(), err)
			if err == nil && prepared != nil {
				// A cache-only sample has no reusable table-content proof.
				if sampled {
					node.NotCacheable = true
				}
				retID, _ := builder.publishIndexJoin(prepared, node, EqualIndexCondition, access.filters)
				return retID
			}
		}
	}

	// Apply unique/secondary indices for point select or a finite key set.
	for idxToChoose != -1 {
		condType := EqualIndexCondition
		var reservation *indexKeySetReservation
		if keySetSize > 0 {
			condType = KeySetIndexCondition
			work, ok := keySetBudget.estimate(node.FilterList, filterIdx)
			if !ok || !keySetBudget.charge(work) {
				// The candidate must not hide a cheaper key set or equality.
				if declinedKeySets == nil {
					declinedKeySets = make(map[int]struct{})
				}
				declinedKeySets[idxToChoose] = struct{}{}
				idxToChoose, filterIdx, keySetSize = builder.selectPointIndexWithBudget(indexes, node, ignoreStats, sortedSelectivity, true, keySetBudget, declinedKeySets)
				continue
			}
			reservation = &indexKeySetReservation{budget: keySetBudget, work: work}
		}
		retID, idxTableNodeID := int32(-1), int32(-1)
		if reservation != nil {
			prepared, err := builder.prepareIndexJoinWithBudget(indexes[idxToChoose], node, condType, filterIdx, scanSnapshot, reservation)
			propagateKeySetControlError(builder.GetContext(), err)
			if err == nil && prepared != nil {
				retID, idxTableNodeID = builder.publishIndexJoin(prepared, node, condType, filterIdx)
			}
		} else {
			retID, idxTableNodeID = builder.applyIndexJoin(indexes[idxToChoose], node, condType, filterIdx, scanSnapshot)
		}
		if idxTableNodeID >= 0 {
			return retID
		}
		if keySetSize == 0 {
			return nodeID
		}
		// Failed key-set lowering has published no nodes and changed no scan
		// state. Try another affordable key set or the prior equality path.
		if declinedKeySets == nil {
			declinedKeySets = make(map[int]struct{})
		}
		declinedKeySets[idxToChoose] = struct{}{}
		idxToChoose, filterIdx, keySetSize = builder.selectPointIndexWithBudget(indexes, node, ignoreStats, sortedSelectivity, true, keySetBudget, declinedKeySets)
		if !allowedByScanStats() {
			if retID, scanID := builder.applyBoundedUniqueKeySet(indexes, node, scanSnapshot, sortedSelectivity, keySetBudget, declinedKeySets); scanID >= 0 {
				return retID
			}
			selectEqualityFallback()
			if !allowedByScanStats() {
				return nodeID
			}
		}
	}

	if sortedSelectivity < 1 {
		return nodeID
	}
	if len(synthBindings) > 0 {
		node.FilterList = expandedFilters
	}
	idxToChoose, filterIdx = builder.getIndexForNonEquiCondWithSynth(indexes, node, synthBindings)
	if idxToChoose != -1 {
		condType := NonEqualIndexCondition
		if len(filterIdx) == 2 {
			condType = RangeIndexCondition
		}
		retID, idxTableNodeID := builder.applyIndexJoinWithOrigFilters(indexes[idxToChoose], node, condType, filterIdx, scanSnapshot, origFilterLen, synthOrigins)
		if idxTableNodeID >= 0 {
			return retID
		}
	}
	node.FilterList = originalFilters

	idxToChoose, filterIdx = builder.getIndexForSpatialCond(spatialIndexes, node)
	if idxToChoose != -1 {
		retID, _ := builder.applyIndexJoin(spatialIndexes[idxToChoose], node, SpatialIndexCondition, filterIdx, scanSnapshot)
		return retID
	}

	//no index applied
	return nodeID
}

// applyBoundedUniqueKeySet considers only complete unique key sets when the
// ordinary scan gate rejected the initially selected candidate. Preparation
// does not publish a node; an exact, non-NULL IN vector must exist before its
// deduplicated cardinality can justify admission or candidate ranking.
func (builder *QueryBuilder) applyBoundedUniqueKeySet(indexes []*IndexDef, node *plan.Node, snapshot *Snapshot, sortedSelectivity float64, budget *indexKeySetWorkBudget, declined map[int]struct{}) (int32, int32) {
	if retID, scanID, ok := builder.applyBoundedUniqueKeySetRanked(indexes, node, snapshot, sortedSelectivity, budget, declined); ok {
		return retID, scanID
	}
	return builder.applyBoundedUniqueKeySetExhaustive(indexes, node, snapshot, sortedSelectivity, budget, declined)
}

// Rank by the exact count of distinct serial encodings of the IN component,
// then materialize candidates in score order until one succeeds. The input
// count can be shared only by the same IN filter; prepared keys and filters
// always belong to their own ordered index. Any unproved input or mismatch
// returns to the exhaustive path before publishing a node.
func (builder *QueryBuilder) applyBoundedUniqueKeySetRanked(indexes []*IndexDef, node *plan.Node, snapshot *Snapshot, sortedSelectivity float64, budget *indexKeySetWorkBudget, declined map[int]struct{}) (int32, int32, bool) {
	if !hasKnownScanCardinality(node.Stats) {
		return -1, -1, true
	}
	type candidate struct {
		index       *IndexDef
		filters     []int32
		count       int
		selectivity float64
		work        uint64
	}
	candidates := []candidate{}
	counts := make(map[int32]int)
	for index, idxDef := range indexes {
		if _, skip := declined[index]; skip {
			continue
		}
		filters, ok := completeUniqueKeySetFilters(idxDef, node, budget)
		if !ok {
			continue
		}
		work, ok := budget.estimate(node.FilterList, filters)
		if !ok {
			continue
		}
		inPos := int32(-1)
		filterSelectivity := 1.0
		for _, pos := range filters {
			filter := node.FilterList[pos]
			fn := filter.GetF()
			if fn.Func.ObjName == "in" {
				inPos = pos
			} else {
				// A literal is invariant over every tuple. Dynamic or NULL
				// equality expressions keep the exhaustive fallback semantics.
				lit := fn.Args[1].GetLit()
				if lit == nil || lit.Isnull || lit.Src != nil {
					return -1, -1, false
				}
			}
			filterSelectivity *= filter.Selectivity
		}
		if inPos < 0 {
			return -1, -1, false
		}
		if !indexKeySetWorthwhile(builder.indexKeySetCostStats(node.Stats), budget.inputBound(node.FilterList[inPos]).count, builder.scanHintsForceIndexes(node)) {
			continue
		}
		if math.IsNaN(filterSelectivity) || math.IsInf(filterSelectivity, 0) || filterSelectivity < 0 || filterSelectivity > 1 {
			continue
		}
		count, exists := counts[inPos]
		if !exists {
			// Distinct counting can itself encode each IN component. Reserve
			// that work once per filter, including failed count attempts.
			if !budget.charge(budget.inputBound(node.FilterList[inPos]).bytes) {
				continue
			}
			count, ok = distinctKeySetComponentCount(node.FilterList[inPos])
			if !ok {
				return -1, -1, false
			}
			counts[inPos] = count
		}
		rows := float64(count)
		selectivity := rows / node.Stats.TableCnt
		if catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) &&
			(selectivity >= InFilterSelectivityLimit/2 || rows >= InFilterCardLimitNonPK) {
			continue
		}
		if selectivity >= InFilterSelectivityLimit ||
			rows >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)) {
			continue
		}
		selectivity = min(filterSelectivity, selectivity)
		if selectivity >= sortedSelectivity {
			continue
		}
		if len(candidates) == 0 {
			// Avoid allocating when no candidate is eligible.
			candidates = make([]candidate, 0, len(indexes))
		}
		candidates = append(candidates, candidate{index: idxDef, filters: filters, count: count, selectivity: selectivity, work: work})
	}
	slices.SortStableFunc(candidates, func(a, b candidate) int {
		if a.selectivity < b.selectivity {
			return -1
		}
		if a.selectivity > b.selectivity {
			return 1
		}
		return 0
	})
	for _, c := range candidates {
		if !budget.charge(c.work) {
			continue
		}
		prepared, err := builder.prepareIndexJoinWithBudget(c.index, node, KeySetIndexCondition, c.filters, snapshot, &indexKeySetReservation{budget: budget, work: c.work})
		propagateKeySetControlError(builder.GetContext(), err)
		if err != nil || prepared == nil {
			continue
		}
		count, ok := exactUniqueKeySetSize(prepared.idxFilter)
		if !ok {
			continue
		}
		if count != c.count {
			return -1, -1, false
		}
		retID, scanID := builder.publishIndexJoin(prepared, node, KeySetIndexCondition, c.filters)
		return retID, scanID, true
	}
	return -1, -1, true
}

func (builder *QueryBuilder) applyBoundedUniqueKeySetExhaustive(indexes []*IndexDef, node *plan.Node, snapshot *Snapshot, sortedSelectivity float64, budget *indexKeySetWorkBudget, declined map[int]struct{}) (int32, int32) {
	if !hasKnownScanCardinality(node.Stats) {
		return -1, -1
	}
	bestSelectivity := sortedSelectivity
	var best *preparedIndexJoin
	var bestFilters []int32
	for index, idxDef := range indexes {
		if _, skip := declined[index]; skip {
			continue
		}
		filters, ok := completeUniqueKeySetFilters(idxDef, node, budget)
		if !ok {
			continue
		}
		work, ok := budget.estimate(node.FilterList, filters)
		if !ok {
			continue
		}
		var count int
		for _, pos := range filters {
			if bound := budget.inputBound(node.FilterList[pos]); bound.ok {
				count = bound.count
				break
			}
		}
		if !indexKeySetWorthwhile(builder.indexKeySetCostStats(node.Stats), count, builder.scanHintsForceIndexes(node)) || !budget.charge(work) {
			continue
		}
		prepared, err := builder.prepareIndexJoinWithBudget(idxDef, node, KeySetIndexCondition, filters, snapshot, &indexKeySetReservation{budget: budget, work: work})
		propagateKeySetControlError(builder.GetContext(), err)
		if err != nil || prepared == nil {
			continue
		}
		keyCount, ok := exactUniqueKeySetSize(prepared.idxFilter)
		if !ok {
			continue
		}
		rows := float64(keyCount)
		selectivity := rows / node.Stats.TableCnt
		if catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) &&
			(selectivity >= InFilterSelectivityLimit/2 || rows >= InFilterCardLimitNonPK) {
			continue
		}
		if selectivity >= InFilterSelectivityLimit ||
			rows >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)) {
			continue
		}
		filterSelectivity := 1.0
		for _, pos := range filters {
			filterSelectivity *= node.FilterList[pos].Selectivity
		}
		if math.IsNaN(filterSelectivity) || math.IsInf(filterSelectivity, 0) || filterSelectivity < 0 || filterSelectivity > 1 {
			continue
		}
		candidateSelectivity := min(filterSelectivity, selectivity)
		if candidateSelectivity >= bestSelectivity {
			continue
		}
		bestSelectivity, best, bestFilters = candidateSelectivity, prepared, filters
	}
	if best == nil {
		return -1, -1
	}
	retID, idxTableNodeID := builder.publishIndexJoin(best, node, KeySetIndexCondition, bestFilters)
	return retID, idxTableNodeID
}

// regularIndexColumnMap describes the values available in a regular index scan.
// Build it from index and primary-key parts, independently of base-table width.
func (builder *QueryBuilder) regularIndexColumnMap(idxDef *IndexDef, node *plan.Node, idxTag int32, idxTable *plan.TableDef) (map[[2]int32]*plan.Expr, error) {
	partTransforms, err := indexPartTransforms(idxDef)
	if err != nil {
		return nil, err
	}
	colMap := make(map[[2]int32]*plan.Expr, len(idxDef.Parts)+len(node.TableDef.Pkey.Names))
	baseTag := node.BindingTags[0]
	pk := node.TableDef.Pkey
	if pos, ok := node.TableDef.Name2ColIndex[pk.PkeyColName]; ok {
		colMap[[2]int32{baseTag, pos}] = GetColExpr(idxTable.Cols[1].Typ, idxTag, 1)
	}
	for i, part := range idxDef.Parts {
		name := catalog.ResolveAlias(part)
		if partTransforms[name] != 0 {
			// A prefix or collation weight is not the original value. A full
			// PK component, if present, is mapped from the stored PK below.
			continue
		}
		pos, ok := node.TableDef.Name2ColIndex[name]
		if !ok {
			continue
		}
		key := [2]int32{baseTag, pos}
		if _, exists := colMap[key]; exists {
			continue
		}
		value := GetColExpr(idxTable.Cols[0].Typ, idxTag, 0)
		if len(idxDef.Parts) > 1 {
			var err error
			value, err = MakeSerialExtractExpr(builder.GetContext(), value, node.TableDef.Cols[pos].Typ, int64(i))
			if err != nil {
				return nil, err
			}
		}
		colMap[key] = value
	}
	for i, name := range pk.Names {
		pos, ok := node.TableDef.Name2ColIndex[name]
		if !ok {
			continue
		}
		key := [2]int32{baseTag, pos}
		if _, exists := colMap[key]; exists {
			continue
		}
		value := GetColExpr(idxTable.Cols[1].Typ, idxTag, 1)
		if len(pk.Names) > 1 {
			var err error
			value, err = MakeSerialExtractExpr(builder.GetContext(), value, node.TableDef.Cols[pos].Typ, int64(i))
			if err != nil {
				return nil, err
			}
		}
		colMap[key] = value
	}
	return colMap, nil
}

func (builder *QueryBuilder) applyExtraFiltersOnIndex(idxDef *IndexDef, node *plan.Node, idxTableNode *plan.Node, filterIdx []int32) {
	builder.applyExtraFiltersOnIndexWithOrigFilters(idxDef, node, idxTableNode, filterIdx, len(node.FilterList), nil)
}

func (builder *QueryBuilder) applyExtraFiltersOnIndexWithOrigFilters(idxDef *IndexDef, node *plan.Node, idxTableNode *plan.Node, filterIdx []int32, origFilterLen int, synthOrigins map[int]int) {
	if origFilterLen <= 0 || origFilterLen > len(node.FilterList) {
		origFilterLen = len(node.FilterList)
	}
	var coveredOrig map[int]struct{}
	for _, idx := range filterIdx {
		if orig, ok := synthOrigins[int(idx)]; ok {
			if coveredOrig == nil {
				coveredOrig = make(map[int]struct{})
			}
			coveredOrig[orig] = struct{}{}
		}
	}
	var colMap map[[2]int32]*plan.Expr
	for i := 0; i < origFilterLen; i++ {
		if slices.Contains(filterIdx, int32(i)) {
			continue
		}
		if _, covered := coveredOrig[i]; covered {
			continue
		}
		filter := node.FilterList[i]
		if colMap == nil {
			var err error
			colMap, err = builder.regularIndexColumnMap(idxDef, node, idxTableNode.BindingTags[0], idxTableNode.TableDef)
			if err != nil {
				// Optional pushdown must not publish a partially constructed map.
				return
			}
		}
		// The base scan retains the original predicate. Only duplicate a stable
		// predicate when every reference can be rewritten into the index scan.
		if !exprUsesOnlyMappedCols(filter, colMap) || exprMayChangeWhenRepeated(filter) {
			continue
		}
		idxTableNode.FilterList = append(idxTableNode.FilterList, replaceColumnsForExpr(DeepCopyExpr(filter), colMap))
	}
	builder.installSecondaryIndexPrefixRanges(idxDef, node, idxTableNode, filterIdx, colMap)
}

func (builder *QueryBuilder) installSecondaryIndexPrefixRanges(idxDef *IndexDef, node *plan.Node, idxTableNode *plan.Node, filterIdx []int32, colMap map[[2]int32]*plan.Expr) bool {
	if builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 2 {
		return false
	}
	bounds := builder.secondaryIndexPrefixRanges(idxDef, node, idxTableNode, filterIdx, colMap)
	if len(bounds) == 0 || !ExprIsZonemappable(builder.GetContext(), bounds[0]) {
		return false
	}
	lookup := bounds[0]
	if indexRangeFiltersAreTotal(node) {
		if combined := builder.combineIndexPrefixBounds(idxTableNode.FilterList[0], bounds); combined != nil && ExprIsZonemappable(builder.GetContext(), combined) {
			lookup = combined
		}
	}
	// Every bound includes the original equality prefix. Retain SQL residuals
	// on both scans while using the combined lookup when available.
	idxTableNode.FilterList[0] = lookup
	appendUniqueBlockFilter(idxTableNode, lookup, true)
	for _, bound := range bounds {
		if ExprIsZonemappable(builder.GetContext(), bound) {
			appendUniqueBlockFilter(idxTableNode, bound, true)
		}
	}
	return true
}

func tryMatchMoreLeadingFilters(idxDef *IndexDef, node *plan.Node, pos int32) []int32 {
	leadingPos := []int32{pos}
	for i := range idxDef.Parts {
		if i == 0 {
			continue //already hit
		}
		currentPos, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[i])]
		if !ok {
			break
		}
		found := false
		for j := range node.FilterList {
			kind, col := checkIndexFilter(node.FilterList[j].GetF())
			if kind == EqualIndexCondition && col.ColPos == currentPos {
				leadingPos = append(leadingPos, int32(j))
				found = true
				break
			}
		}
		// Composite index filters must match a contiguous leading prefix.
		// If any intermediate part is missing, stop matching immediately.
		if !found {
			break
		}
	}
	return leadingPos
}

func checkIndexFilter(fn *plan.Function) (int, *plan.ColRef) {
	if fn == nil {
		return UnsupportedIndexCondition, nil
	}
	switch fn.Func.ObjName {
	case "=":
		if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
			fn.Args[0], fn.Args[1] = fn.Args[1], fn.Args[0]
		}
		col := fn.Args[0].GetCol()
		if col != nil && isRuntimeConstExpr(fn.Args[1]) {
			// Serialized regular-index keys preserve the physical distinction
			// between -0 and +0. SQL equality does not, so using this predicate
			// as an index access condition can silently drop one of the zeros.
			// Fall back to the base scan until the access path compares decoded
			// floating-point values.
			if isFloatIndexFilterExpr(fn.Args[0]) {
				return UnsupportedIndexCondition, nil
			}
			return EqualIndexCondition, col
		}

	case "in":
		col := fn.Args[0].GetCol()
		if col != nil && len(fn.Args) == 2 && !isFloatIndexFilterExpr(fn.Args[0]) && isRuntimeConstExpr(fn.Args[1]) {
			return NonEqualIndexCondition, col
		}

	case "between":
		col := fn.Args[0].GetCol()
		if col != nil && len(fn.Args) == 3 && !isFloatIndexFilterExpr(fn.Args[0]) &&
			isRuntimeConstExpr(fn.Args[1]) && isRuntimeConstExpr(fn.Args[2]) {
			return NonEqualIndexCondition, col
		}

	case ">", ">=", "<", "<=":
		if fn.Args[0].GetCol() != nil && isRuntimeConstExpr(fn.Args[1]) {
			if isFloatIndexFilterExpr(fn.Args[0]) {
				return UnsupportedIndexCondition, nil
			}
			return NonEqualIndexCondition, fn.Args[0].GetCol()
		}
		if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
			if isFloatIndexFilterExpr(fn.Args[1]) {
				return UnsupportedIndexCondition, nil
			}
			return NonEqualIndexCondition, fn.Args[1].GetCol()
		}

	case "in_range":
		col := fn.Args[0].GetCol()
		if col != nil && !isFloatIndexFilterExpr(fn.Args[0]) &&
			isRuntimeConstExpr(fn.Args[1]) && isRuntimeConstExpr(fn.Args[2]) {
			return NonEqualIndexCondition, col
		}

	case "or":
		var col *plan.ColRef
		for i := range fn.Args {
			typ1, col1 := checkIndexFilter(fn.Args[i].GetF())
			if typ1 != NonEqualIndexCondition {
				return UnsupportedIndexCondition, nil
			}
			if col == nil {
				col = col1
			} else {
				if col.RelPos != col1.RelPos || col.ColPos != col1.ColPos {
					return UnsupportedIndexCondition, nil
				}
			}
		}
		return NonEqualIndexCondition, col
	}
	return UnsupportedIndexCondition, nil
}

func isFloatIndexFilterExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	typ := types.T(expr.Typ.Id)
	return typ == types.T_float32 || typ == types.T_float64
}

func findLeadingFilter(idxDef *IndexDef, node *plan.Node) ([]int32, bool) {
	leadingPos := node.TableDef.Name2ColIndex[idxDef.Parts[0]]
	for i := range node.FilterList {
		filterType, col := checkIndexFilter(node.FilterList[i].GetF())
		switch filterType {
		case EqualIndexCondition:
			if col.ColPos == leadingPos {
				return []int32{int32(i)}, true
			}
		case NonEqualIndexCondition:
			if col.ColPos == leadingPos {
				return []int32{int32(i)}, false
			}
		}
		continue
	}
	return nil, false
}

// bindOptionalIndexFunc declines an unconstructable optional access path while
// preserving cancellation and deadline errors from the planner.
func (builder *QueryBuilder) bindOptionalIndexFunc(name string, args []*plan.Expr) *plan.Expr {
	expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, args)
	propagateKeySetControlError(builder.GetContext(), err)
	if err != nil {
		return nil
	}
	return expr
}

func (builder *QueryBuilder) replaceEqualCondition(idxDef *IndexDef, filterList []*plan.Expr, filterPos []int32, idxTag int32, idxTableDef *plan.TableDef) *plan.Expr {
	numParts := len(idxDef.Parts)
	if numParts == 1 {
		expr := DeepCopyExpr(filterList[filterPos[0]])
		args := expr.GetF().Args
		args[0].GetCol().RelPos = idxTag
		args[0].GetCol().ColPos = 0
		return expr
	}

	compositeFilterSel := 1.0
	serialArgs := make([]*plan.Expr, len(filterPos))
	for i := range filterPos {
		filter := filterList[filterPos[i]]
		serialArgs[i] = DeepCopyExpr(filter.GetF().Args[1])
		compositeFilterSel *= filter.Selectivity
	}
	rightArg := builder.bindOptionalIndexFunc(indexTableLookupSerialFunc(idxDef), serialArgs)
	if rightArg == nil {
		return nil
	}
	name := "="
	if len(filterPos) < numParts {
		name = "prefix_eq"
	}
	leading := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	expr := builder.bindOptionalIndexFunc(name, []*plan.Expr{leading, rightArg})
	if expr != nil {
		expr.Selectivity = compositeFilterSel
	}
	return expr
}

func (builder *QueryBuilder) replaceNonEqualCondition(idxDef *IndexDef, filter *plan.Expr, idxTag int32, idxTableDef *plan.TableDef) *plan.Expr {
	numParts := len(idxDef.Parts)
	expr := DeepCopyExpr(filter)
	fn := expr.GetF()
	if fn.Func.ObjName == "or" {
		for i := range fn.Args {
			fn.Args[i] = builder.replaceNonEqualCondition(idxDef, fn.Args[i], idxTag, idxTableDef)
			if fn.Args[i] == nil {
				return nil
			}
		}
		return expr
	}

	commuted := false
	switch fn.Func.ObjName {
	case ">", ">=", "<", "<=":
		if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
			commuted = true
			fn.Args[0], fn.Args[1] = fn.Args[1], fn.Args[0]
			switch fn.Func.ObjName {
			case ">":
				fn.Func.ObjName = "<"
			case ">=":
				fn.Func.ObjName = "<="
			case "<":
				fn.Func.ObjName = ">"
			case "<=":
				fn.Func.ObjName = ">="
			}
		}
	}

	fn.Args[0].GetCol().RelPos = idxTag
	fn.Args[0].GetCol().ColPos = 0
	fn.Args[0].Typ = idxTableDef.Cols[0].Typ
	if numParts > 1 {
		name := fn.Func.ObjName
		positions := []int{1}
		switch name {
		case "between":
			name = "prefix_between"
			positions = []int{1, 2}
		case "in":
			name = "prefix_in"
		case "in_range":
			name = "prefix_in_range"
			positions = []int{1, 2}
			if indexFunctionComparesByteStringColumn(filter.GetF()) {
				var ok bool
				fn.Args[3], ok = closePrefixRangeLowerBound(fn.Args[3])
				if !ok {
					return nil
				}
			}
		}
		for _, pos := range positions {
			fn.Args[pos] = builder.bindOptionalIndexFunc(indexTableLookupSerialFunc(idxDef), []*plan.Expr{fn.Args[pos]})
			if fn.Args[pos] == nil {
				return nil
			}
		}
		expr = builder.bindOptionalIndexFunc(name, fn.Args)
	} else if commuted {
		// Swapping operands must also rebind the executable comparison overload.
		expr = builder.bindOptionalIndexFunc(fn.Func.ObjName, fn.Args)
	}
	if expr != nil {
		expr.Selectivity = filter.Selectivity
	}
	return expr
}

func (builder *QueryBuilder) replaceLeadingFilter(idxDef *IndexDef, filterList []*plan.Expr, leadingPos []int32, leadingEqualCond bool, idxTag int32, idxTableDef *plan.TableDef) *plan.Expr {
	if !leadingEqualCond { // a IN (1, 2, 3), a BETWEEN 1 AND 2
		return builder.replaceNonEqualCondition(idxDef, filterList[leadingPos[0]], idxTag, idxTableDef)
	}
	return builder.replaceEqualCondition(idxDef, filterList, leadingPos, idxTag, idxTableDef)
}

func needsIndexOnlyResidualLeadingFilters(idxDef *IndexDef, filterList []*plan.Expr, leadingPos []int32) bool {
	if indexTableLookupSerialFunc(idxDef) != "serial_full" {
		return false
	}
	for _, pos := range leadingPos {
		if pos < 0 || int(pos) >= len(filterList) {
			continue
		}
		if indexFilterNeedsDecodedResidual(filterList[pos]) {
			return true
		}
	}
	return false
}

func indexFilterNeedsDecodedResidual(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	// serial_full prefix comparisons can include an escaped-NUL peer of a
	// byte string. Keep the SQL predicate on decoded index values as an exact
	// recheck, just as for nullable runtime bounds.
	for _, arg := range fn.Args {
		if arg.GetCol() != nil && types.T(arg.Typ.Id).IsMySQLString() {
			return true
		}
	}
	switch fn.Func.ObjName {
	case "=":
		return len(fn.Args) > 1 && (runtimeConstMayBeNull(fn.Args[0]) || runtimeConstMayBeNull(fn.Args[1]))
	case "in":
		return len(fn.Args) > 1 && runtimeConstMayBeNull(fn.Args[1])
	case "between":
		return len(fn.Args) > 2 && (runtimeConstMayBeNull(fn.Args[1]) || runtimeConstMayBeNull(fn.Args[2]))
	case ">", ">=", "<", "<=":
		if len(fn.Args) < 2 {
			return false
		}
		op := canonicalRangeOp(fn)
		column := indexComparisonColumn(fn)
		if (op == "<" || op == "<=") && column != nil && !column.Typ.NotNullable {
			// serial_full stores NULL before every non-NULL upper bound.
			return true
		}
		return runtimeConstMayBeNull(fn.Args[0]) || runtimeConstMayBeNull(fn.Args[1])
	case "in_range":
		return len(fn.Args) > 2 && (runtimeConstMayBeNull(fn.Args[1]) || runtimeConstMayBeNull(fn.Args[2]))
	case "or":
		for _, arg := range fn.Args {
			if indexFilterNeedsDecodedResidual(arg) {
				return true
			}
		}
	}
	return false
}

func runtimeConstMayBeNull(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_P, *plan.Expr_V:
		return true
	case *plan.Expr_Lit:
		return exprImpl.Lit != nil && exprImpl.Lit.GetIsnull()
	case *plan.Expr_Vec:
		return literalVectorMayContainNull(exprImpl.Vec)
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false
		}
		for _, item := range exprImpl.List.List {
			if runtimeConstMayBeNull(item) {
				return true
			}
		}
	case *plan.Expr_F:
		if exprImpl.F == nil {
			return false
		}
		for _, arg := range exprImpl.F.Args {
			if runtimeConstMayBeNull(arg) {
				return true
			}
		}
	}
	return false
}

func literalVectorMayContainNull(literal *plan.LiteralVec) (mayContainNull bool) {
	// Malformed vectors are optional access predicates; keep the SQL residual.
	defer func() {
		if recover() != nil {
			mayContainNull = true
		}
	}()
	vec, _, ok := decodeLiteralVec(literal)
	return !ok || vec.IsConstNull() || vec.HasNull()
}

func (builder *QueryBuilder) tryIndexOnlyScan(idxDef *IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, scanSnapshot *Snapshot) int32 {
	return builder.tryIndexOnlyScanWithOrigFilters(idxDef, node, colRefCnt, idxColMap, scanSnapshot, len(node.FilterList), nil)
}

func (builder *QueryBuilder) tryIndexOnlyScanWithOrigFilters(idxDef *IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, scanSnapshot *Snapshot, origFilterLen int, synthOrigins map[int]int) int32 {
	if origFilterLen <= 0 || origFilterLen > len(node.FilterList) {
		origFilterLen = len(node.FilterList)
	}
	// check if this index contains all columns needed
	for i := range node.TableDef.Cols {
		if colRefCnt[[2]int32{node.BindingTags[0], int32(i)}] > 0 {
			colName := node.TableDef.Cols[i].Name
			found := false
			for j := range idxDef.Parts {
				if catalog.ResolveAlias(idxDef.Parts[j]) == colName {
					found = true
					break
				}
			}
			if !found {
				return -1
			}
		}
	}

	leadingPos, leadingEqualCond := findLeadingFilter(idxDef, node)
	if leadingPos == nil {
		//don't find leading filter, return
		return -1
	}
	if leadingEqualCond {
		leadingPos = tryMatchMoreLeadingFilters(idxDef, node, leadingPos[0])
	}
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	if err != nil {
		return -1
	}
	for i := range leadingPos {
		if prefixLengths[catalog.ResolveAlias(idxDef.Parts[i])] > 0 {
			// Full values cannot probe a truncated key, even if the column is
			// also available from a full primary-key component.
			return -1
		}
	}

	if !leadingEqualCond && node.Stats != nil && node.Stats.TableCnt >= 50000 {
		if node.Stats.Selectivity >= InFilterSelectivityLimit || node.Stats.Outcnt >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)) {
			return -1
		}
	}

	var coveredOrig map[int]struct{}
	for _, j := range leadingPos {
		if orig, ok := synthOrigins[int(j)]; ok {
			if coveredOrig == nil {
				coveredOrig = make(map[int]struct{})
			}
			coveredOrig[orig] = struct{}{}
		}
	}
	missFilterIdx := make([]int, 0, origFilterLen)
	for i := 0; i < origFilterLen; i++ {
		isLeading := false
		for _, j := range leadingPos {
			if i == int(j) {
				isLeading = true
				break
			}
		}
		if !isLeading {
			missFilterIdx = append(missFilterIdx, i)
		}
	}

	numParts := len(idxDef.Parts)
	if idxDef.Unique {
		if leadingEqualCond && len(leadingPos) < numParts {
			return -1
		}
		if !leadingEqualCond && numParts > 1 {
			return -1
		}
	}

	// For multi-part indexes, single <= or > with raw byte comparison is incorrect.
	// <= under-fetches (misses rows at boundary), > over-fetches.
	// Only allow these when paired (handled by getIndexForNonEquiCond).
	// This check recurses into OR arms to catch `col <= 5 OR col > 9`.
	if !leadingEqualCond && numParts > 1 && len(leadingPos) == 1 {
		fn := node.FilterList[leadingPos[0]].GetF()
		if fn != nil && hasUnsafeRangeOp(fn) {
			return -1
		}
	}

	numKeyParts := numParts
	if !idxDef.Unique {
		numKeyParts--
	}
	if numKeyParts == 0 {
		return -1
	}

	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, e := builder.resolveScanIndex(node, idxDef, scanSnapshot)
	if e != nil {
		panic(e)
	}
	if node.QueryPublicationRef != 0 && idxTableDef == nil {
		return -1
	}
	colMap, err := builder.regularIndexColumnMap(idxDef, node, idxTag, idxTableDef)
	if err != nil {
		return -1
	}
	for key, count := range colRefCnt {
		if key[0] == node.BindingTags[0] && count > 0 {
			if _, ok := colMap[key]; !ok {
				return -1
			}
		}
	}
	for _, filter := range node.FilterList[:origFilterLen] {
		if !exprUsesOnlyMappedCols(filter, colMap) {
			return -1
		}
	}
	indexFilters, ok := normalizeIndexAccessFilters(builder.GetContext(), idxDef, node.TableDef, node.FilterList, leadingPos, false)
	if !ok {
		return -1
	}
	newLeadingFilter := builder.replaceLeadingFilter(idxDef, indexFilters, leadingPos, leadingEqualCond, idxTag, idxTableDef)
	if newLeadingFilter == nil {
		return -1
	}
	for key, expr := range colMap {
		idxColMap[key] = expr
	}
	builder.addNameByColRef(idxTag, idxTableDef)

	newFilterList := make([]*plan.Expr, 0, len(node.FilterList))
	newFilterList = append(newFilterList, newLeadingFilter)
	if needsIndexOnlyResidualLeadingFilters(idxDef, node.FilterList, leadingPos) {
		// NULL key bytes and escaped-NUL prefixes are candidate supersets.
		// Recheck the original SQL predicate on decoded covering values.
		for _, idx := range leadingPos {
			residual := replaceColumnsForExpr(DeepCopyExpr(node.FilterList[idx]), idxColMap)
			// Lookup already accounts for this predicate's selectivity.
			residual.Selectivity = 1
			newFilterList = append(newFilterList, residual)
		}
	}
	for _, idx := range missFilterIdx {
		residual := replaceColumnsForExpr(DeepCopyExpr(node.FilterList[idx]), idxColMap)
		if _, covered := coveredOrig[idx]; covered {
			// Lookup already accounts for the synthesized range union's selectivity.
			residual.Selectivity = 1
		}
		newFilterList = append(newFilterList, residual)
	}

	// recod index table scan info
	idxScanInfo := plan.IndexScanInfo{
		IsIndexScan:    true,
		IndexName:      idxDef.IndexName,
		BelongToTable:  node.ObjRef.ObjName,
		Parts:          slices.Clone(idxDef.Parts),
		IsUnique:       idxDef.Unique,
		IndexTableName: idxDef.IndexTableName,
	}

	idxTableNode := &plan.Node{
		NodeType:            plan.Node_TABLE_SCAN,
		TableDef:            attachExplainIndexKeyCols(idxTableDef, node.TableDef, idxDef),
		IndexScanInfo:       idxScanInfo,
		ObjRef:              idxObjRef,
		ParentObjRef:        node.ObjRef,
		FilterList:          newFilterList,
		Limit:               node.Limit,
		Offset:              node.Offset,
		BindingTags:         []int32{idxTag},
		ScanSnapshot:        node.ScanSnapshot,
		QueryPublicationRef: node.QueryPublicationRef,
	}
	if leadingEqualCond && indexRangeFiltersAreTotal(node) {
		builder.installSecondaryIndexPrefixRanges(idxDef, node, idxTableNode, leadingPos, colMap)
	}
	idxTableNodeID := builder.appendNode(idxTableNode, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxTableNodeID, node.NodeId)

	return idxTableNodeID
}

func (builder *QueryBuilder) trySpatialIndexOnlyScan(idxDef *IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, scanSnapshot *Snapshot) int32 {
	if !isSpatialIndexDef(idxDef) || len(node.BindingTags) == 0 || len(node.FilterList) == 0 {
		return -1
	}

	filterIdx := findSpatialIndexFilter(idxDef, node)
	if filterIdx == -1 {
		return -1
	}

	partColIdx, ok := node.TableDef.Name2ColIndex[indexPrimaryPartName(idxDef)]
	if !ok {
		return -1
	}
	pkColIdx, ok := node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
	if !ok {
		return -1
	}

	for i := range node.TableDef.Cols {
		if colRefCnt[[2]int32{node.BindingTags[0], int32(i)}] == 0 {
			continue
		}
		if int32(i) != partColIdx && int32(i) != pkColIdx {
			return -1
		}
	}

	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(node.ObjRef, idxDef.IndexTableName, scanSnapshot)
	if err != nil {
		panic(err)
	}
	builder.addNameByColRef(idxTag, idxTableDef)

	spatialColMap := buildSpatialIndexColMap(idxDef, node, idxTag, idxTableDef)

	newFilterList := make([]*plan.Expr, 0, len(node.FilterList))
	for _, filter := range node.FilterList {
		if !exprUsesOnlyMappedCols(filter, spatialColMap) {
			return -1
		}
		newFilterList = append(newFilterList, replaceColumnsForExpr(DeepCopyExpr(filter), spatialColMap))
	}

	idxScanInfo := plan.IndexScanInfo{
		IsIndexScan:    true,
		IndexName:      idxDef.IndexName,
		BelongToTable:  node.ObjRef.ObjName,
		Parts:          slices.Clone(idxDef.Parts),
		IsUnique:       idxDef.Unique,
		IndexTableName: idxDef.IndexTableName,
	}

	idxTableNodeID := builder.appendNode(&plan.Node{
		NodeType:      plan.Node_TABLE_SCAN,
		TableDef:      attachExplainIndexKeyCols(idxTableDef, node.TableDef, idxDef),
		IndexScanInfo: idxScanInfo,
		ObjRef:        idxObjRef,
		ParentObjRef:  node.ObjRef,
		FilterList:    newFilterList,
		Limit:         node.Limit,
		Offset:        node.Offset,
		BindingTags:   []int32{idxTag},
		ScanSnapshot:  node.ScanSnapshot,
	}, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxTableNodeID, node.NodeId)

	for key, expr := range spatialColMap {
		idxColMap[key] = expr
	}
	forceScanNodeStatsTP(idxTableNodeID, builder)
	return idxTableNodeID
}

func (builder *QueryBuilder) getIndexForSpatialCond(indexes []*IndexDef, node *plan.Node) (int, []int32) {
	for i, idxDef := range indexes {
		if !isSpatialIndexDef(idxDef) {
			continue
		}
		if filterIdx := findSpatialIndexFilter(idxDef, node); filterIdx != -1 {
			return i, []int32{filterIdx}
		}
	}
	return -1, nil
}

func isLowerBoundOp(name string) bool {
	return name == ">=" || name == ">"
}

func isUpperBoundOp(name string) bool {
	return name == "<=" || name == "<"
}

// classifyRangeBound returns the column and whether the filter is a lower bound.
// Returns nil if the filter is not a range comparison with a column and constant.
func classifyRangeBound(fn *plan.Function) (col *plan.ColRef, isLower bool) {
	if fn == nil || fn.Func == nil || len(fn.Args) < 2 || fn.Args[0] == nil || fn.Args[1] == nil {
		return nil, false
	}
	op := canonicalRangeOp(fn)
	if !isLowerBoundOp(op) && !isUpperBoundOp(op) {
		return nil, false
	}
	if fn.Args[0].GetCol() != nil && isRuntimeConstExpr(fn.Args[1]) {
		return fn.Args[0].GetCol(), isLowerBoundOp(op)
	}
	if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
		return fn.Args[1].GetCol(), isLowerBoundOp(op)
	}
	return nil, false
}

func (builder *QueryBuilder) getIndexForNonEquiCond(indexes []*IndexDef, node *plan.Node) (int, []int32) {
	return builder.getIndexForNonEquiCondWithSynth(indexes, node, nil)
}

func (builder *QueryBuilder) getIndexForNonEquiCondWithSynth(indexes []*IndexDef, node *plan.Node, synthBindings map[int]synthOrRangeBinding) (int, []int32) {
	colPos2Idx := make(map[int32]int)
	validIdx := make([]bool, len(indexes))
	for i, idxDef := range indexes {
		numParts := len(idxDef.Parts)
		if !idxDef.Unique {
			numParts--
		}
		if numParts <= 0 {
			continue
		}
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		if err != nil || prefixLengths[catalog.ResolveAlias(idxDef.Parts[0])] > 0 {
			// The range/IN bounds below are full values, not index prefixes.
			continue
		}
		if idxDef.Unique && numParts == 1 {
			colPos2Idx[node.TableDef.Name2ColIndex[idxDef.Parts[0]]] = i
			validIdx[i] = true
		} else if !idxDef.Unique && numParts >= 1 {
			colPos2Idx[node.TableDef.Name2ColIndex[idxDef.Parts[0]]] = i
			validIdx[i] = true
		}
	}

	// First pass: detect paired range conditions on index leading columns.
	colLowerBounds := make(map[int32]int32) // colPos -> filter index
	colUpperBounds := make(map[int32]int32) // colPos -> filter index

	for i := range node.FilterList {
		fn := node.FilterList[i].GetF()
		if fn == nil || len(fn.Args) < 2 {
			continue
		}
		col, isLower := classifyRangeBound(fn)
		if col == nil {
			continue
		}
		if _, ok := colPos2Idx[col.ColPos]; !ok {
			continue
		}
		if isLower {
			colLowerBounds[col.ColPos] = int32(i)
		} else {
			colUpperBounds[col.ColPos] = int32(i)
		}
	}

	// Second pass: find non-equi conditions (in, between, in_range, or, single range ops)
	for i := range node.FilterList {
		fn := node.FilterList[i].GetF()
		filterType, col := checkIndexFilter(fn)
		if filterType == NonEqualIndexCondition {
			idxPos, ok := colPos2Idx[col.ColPos]
			binding, isSynth := synthBindings[i]
			if isSynth {
				// Synthesized OR-range candidates are bound exclusively to their
				// approved index(es). Prefer unique over non-unique and narrower
				// keys over wider composite keys regardless of index slice order.
				idxPos, ok = -1, false
				for j, idxDef := range indexes {
					if !validIdx[j] {
						continue
					}
					if _, allowed := binding.allowedIndexes[idxDef.IndexName]; !allowed {
						continue
					}
					if node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[0])] != col.ColPos {
						continue
					}
					if !ok || (idxDef.Unique && !indexes[idxPos].Unique) ||
						(idxDef.Unique == indexes[idxPos].Unique && len(idxDef.Parts) < len(indexes[idxPos].Parts)) {
						idxPos, ok = j, true
					}
				}
			}
			if !ok {
				continue
			}
			idxDef := indexes[idxPos]
			colType := node.TableDef.Cols[col.ColPos].Typ
			if indexTableStoresSerializedKey(idxDef) && !serializedIndexComparisonUsable(fn, colType) {
				continue
			}
			if rangeCol, _ := classifyRangeBound(fn); rangeCol != nil {
				lowerIdx, hasLower := colLowerBounds[rangeCol.ColPos]
				upperIdx, hasUpper := colUpperBounds[rangeCol.ColPos]
				if hasLower && hasUpper && int32(i) == min(lowerIdx, upperIdx) {
					lowerFn, upperFn := node.FilterList[lowerIdx].GetF(), node.FilterList[upperIdx].GetF()
					if indexTableStoresSerializedKey(idxDef) &&
						(!serializedIndexComparisonUsable(lowerFn, colType) ||
							!serializedIndexComparisonUsable(upperFn, colType)) {
						continue
					}
					if !indexTableStoresSerializedKey(idxDef) &&
						(mixedTemporalIndexComparison(lowerFn) || mixedTemporalIndexComparison(upperFn)) {
						continue
					}
					if shouldSkipLargeRangeIndexByStats(node) {
						continue
					}
					return idxPos, []int32{lowerIdx, upperIdx}
				}
			}
			if fn != nil {
				numParts := len(indexes[idxPos].Parts)
				if numParts > 1 && hasUnsafeRangeOp(fn) {
					continue
				}
				if (isRangeOp(fn) || isSynth) && shouldSkipLargeRangeIndexByStats(node) {
					continue
				}
			}
			return idxPos, []int32{int32(i)}
		}
	}
	return -1, nil
}

func shouldSkipLargeRangeIndexByStats(node *plan.Node) bool {
	if node == nil || node.Stats == nil || node.Stats.TableCnt < 50000 {
		return false
	}
	return node.Stats.Selectivity >= InFilterSelectivityLimit || node.Stats.Outcnt >= float64(InFilterCardLimitNonPK)
}

// hasUnsafeRangeOp returns true if fn (or any OR arm within it) uses <= or >
// which are unsafe on serialized multi-part composite index keys.
// For prefix-encoded keys, serial(v, pk) is always > serial(v) because
// the full key is longer. Therefore:
//   - >= is safe: serial(v, pk) >= serial(bound) correctly matches v >= bound
//   - <  is safe: serial(v, pk) < serial(bound) correctly matches v < bound
//   - <= is UNSAFE: serial(v, pk) <= serial(v) is always FALSE (under-fetches)
//   - >  is UNSAFE: serial(v, pk) > serial(v) is always TRUE (over-fetches)
//
// Only recurses into OR arms; AND arms are safe because checkIndexFilter pre-rejects
// any AND-nested expression that isn't a simple comparison on an indexed column.
func hasUnsafeRangeOp(fn *plan.Function) bool {
	if fn == nil {
		return false
	}
	if fn.Func.ObjName == "or" {
		for _, arg := range fn.Args {
			if hasUnsafeRangeOp(arg.GetF()) {
				return true
			}
		}
		return false
	}
	op := canonicalRangeOp(fn)
	return op == "<=" || op == ">"
}

func isRangeOp(fn *plan.Function) bool {
	switch fn.Func.ObjName {
	case ">=", ">", "<=", "<", "in_range":
		return true
	}
	return false
}

func canonicalRangeOp(fn *plan.Function) string {
	if fn == nil || fn.Func == nil {
		return ""
	}
	if len(fn.Args) < 2 || fn.Args[0] == nil || fn.Args[1] == nil {
		return fn.Func.ObjName
	}
	if fn.Args[0].GetCol() != nil && isRuntimeConstExpr(fn.Args[1]) {
		return fn.Func.ObjName
	}
	if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
		switch fn.Func.ObjName {
		case ">":
			return "<"
		case ">=":
			return "<="
		case "<":
			return ">"
		case "<=":
			return ">="
		}
	}
	return fn.Func.ObjName
}

func rangeFilterConstValue(fn *plan.Function) *plan.Expr {
	if len(fn.Args) < 2 {
		return nil
	}
	if fn.Args[0].GetCol() != nil && isRuntimeConstExpr(fn.Args[1]) {
		return fn.Args[1]
	}
	if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
		return fn.Args[0]
	}
	return nil
}

func (builder *QueryBuilder) replaceRangePairCondition(idxDef *IndexDef, filterList []*plan.Expr, filterIdx []int32, idxTag int32, idxTableDef *plan.TableDef) *plan.Expr {
	numParts := len(idxDef.Parts)
	lowerFn := filterList[filterIdx[0]].GetF()
	upperFn := filterList[filterIdx[1]].GetF()

	lowerOp := canonicalRangeOp(lowerFn)
	upperOp := canonicalRangeOp(upperFn)

	colExpr := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	lowerVal := DeepCopyExpr(rangeFilterConstValue(lowerFn))
	upperVal := DeepCopyExpr(rangeFilterConstValue(upperFn))

	compositeFilterSel := filterList[filterIdx[0]].Selectivity * filterList[filterIdx[1]].Selectivity
	if k0, ok0 := rangeSelectivityGroupKey(filterList[filterIdx[0]]); ok0 {
		if k1, ok1 := rangeSelectivityGroupKey(filterList[filterIdx[1]]); ok1 && k0 == k1 {
			if sel, ok := estimateConjunctiveRangeSelectivity(
				[]*plan.Expr{filterList[filterIdx[0]], filterList[filterIdx[1]]}, builder,
			); ok {
				compositeFilterSel = sel
			}
		}
	}

	if numParts > 1 {
		serialFunc := indexTableLookupSerialFunc(idxDef)
		lowerVal = builder.bindOptionalIndexFunc(serialFunc, []*plan.Expr{lowerVal})
		upperVal = builder.bindOptionalIndexFunc(serialFunc, []*plan.Expr{upperVal})
		if lowerVal == nil || upperVal == nil {
			return nil
		}
	}

	if lowerOp == ">=" && upperOp == "<=" {
		funcName := "between"
		if numParts > 1 {
			funcName = "prefix_between"
		}
		expr := builder.bindOptionalIndexFunc(funcName, []*plan.Expr{colExpr, lowerVal, upperVal})
		if expr != nil {
			expr.Selectivity = compositeFilterSel
		}
		return expr
	}

	var flag uint8
	if lowerOp == ">" {
		flag |= 1
	}
	if upperOp == "<" {
		flag |= 2
	}
	if numParts > 1 && indexFunctionComparesByteStringColumn(lowerFn) {
		// Prefix comparison can equate a string with an escaped-NUL peer.
		flag &^= 1
	}
	funcName := "in_range"
	if numParts > 1 {
		funcName = "prefix_in_range"
	}
	expr := builder.bindOptionalIndexFunc(funcName, []*plan.Expr{colExpr, lowerVal, upperVal, MakePlan2Uint8ConstExprWithType(flag)})
	if expr != nil {
		expr.Selectivity = compositeFilterSel
	}
	return expr
}

type preparedIndexJoin struct {
	idxDef      *IndexDef
	idxTag      int32
	idxObjRef   *ObjectRef
	idxTableDef *TableDef
	idxFilter   *plan.Expr
}

type indexKeySetReservation struct {
	budget *indexKeySetWorkBudget
	work   uint64
}

// Preserve cancellation and deadline identities while treating an unavailable
// optional key-set candidate like the existing broad-scan fallback does.
func propagateKeySetControlError(ctx context.Context, err error) {
	if err != nil && (ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		panic(err)
	}
}

// prepareIndexJoin may decline an optional key set without publishing a scan or
// changing the original node. Its exact key count can then be used for costing.
func (builder *QueryBuilder) prepareIndexJoin(idxDef *IndexDef, node *plan.Node, filterType int, filterIdx []int32, scanSnapshot *Snapshot) (*preparedIndexJoin, error) {
	return builder.prepareIndexJoinWithBudget(idxDef, node, filterType, filterIdx, scanSnapshot, nil)
}

func (builder *QueryBuilder) prepareIndexJoinWithBudget(idxDef *IndexDef, node *plan.Node, filterType int, filterIdx []int32, scanSnapshot *Snapshot, reservation *indexKeySetReservation) (*preparedIndexJoin, error) {
	if len(filterIdx) == 0 || filterType == RangeIndexCondition && len(filterIdx) < 2 {
		return nil, nil
	}
	for _, idx := range filterIdx {
		if idx < 0 || int(idx) >= len(node.FilterList) {
			return nil, nil
		}
	}
	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, err := builder.resolveScanIndex(node, idxDef, scanSnapshot)
	if err != nil {
		return nil, err
	}
	if (filterType == KeySetIndexCondition || node.QueryPublicationRef != 0) && (idxObjRef == nil || idxTableDef == nil) {
		return nil, nil
	}
	if reservation != nil && !reservation.budget.revalidate(node.FilterList, filterIdx, reservation.work, builder.indexKeySetCostStats(node.Stats), builder.scanHintsForceIndexes(node)) {
		return nil, nil
	}
	indexFilters := node.FilterList
	if filterType != SpatialIndexCondition {
		if !indexTableStoresSerializedKey(idxDef) && filterType == RangeIndexCondition &&
			(mixedTemporalIndexComparison(node.FilterList[filterIdx[0]].GetF()) ||
				mixedTemporalIndexComparison(node.FilterList[filterIdx[1]].GetF())) {
			return nil, nil
		}
		var ok bool
		indexFilters, ok = normalizeIndexAccessFilters(builder.GetContext(), idxDef, node.TableDef, node.FilterList, filterIdx, filterType == RangeIndexCondition)
		if !ok {
			return nil, nil
		}
	}
	var idxFilter *plan.Expr
	if filterType == EqualIndexCondition {
		idxFilter = builder.replaceEqualCondition(idxDef, indexFilters, filterIdx, idxTag, idxTableDef)
	} else if filterType == KeySetIndexCondition {
		idxFilter = builder.replaceKeySetCondition(idxDef, indexFilters, filterIdx, idxTag, idxTableDef)
	} else if filterType == SpatialIndexCondition {
		spatialColMap := buildSpatialIndexColMap(idxDef, node, idxTag, idxTableDef)
		idxFilter = replaceColumnsForExpr(DeepCopyExpr(node.FilterList[filterIdx[0]]), spatialColMap)
	} else if filterType == RangeIndexCondition {
		idxFilter = builder.replaceRangePairCondition(idxDef, indexFilters, filterIdx, idxTag, idxTableDef)
	} else {
		idxFilter = builder.replaceNonEqualCondition(idxDef, indexFilters[filterIdx[0]], idxTag, idxTableDef)
	}

	// A declined key-set lowering must not publish an invalid scan or mutate
	// the original scan. The caller will retry the ordinary access paths.
	if idxFilter == nil {
		return nil, nil
	}
	return &preparedIndexJoin{idxDef: idxDef, idxTag: idxTag, idxObjRef: idxObjRef, idxTableDef: idxTableDef, idxFilter: idxFilter}, nil
}

func (builder *QueryBuilder) applyIndexJoin(idxDef *IndexDef, node *plan.Node, filterType int, filterIdx []int32, scanSnapshot *Snapshot) (int32, int32) {
	return builder.applyIndexJoinWithOrigFilters(idxDef, node, filterType, filterIdx, scanSnapshot, len(node.FilterList), nil)
}

func (builder *QueryBuilder) applyIndexJoinWithOrigFilters(idxDef *IndexDef, node *plan.Node, filterType int, filterIdx []int32, scanSnapshot *Snapshot, origFilterLen int, synthOrigins map[int]int) (int32, int32) {
	prepared, err := builder.prepareIndexJoin(idxDef, node, filterType, filterIdx, scanSnapshot)
	if err != nil {
		panic(err)
	}
	if prepared == nil {
		return -1, -1
	}
	return builder.publishIndexJoinWithOrigFilters(prepared, node, filterType, filterIdx, origFilterLen, synthOrigins)
}

func (builder *QueryBuilder) publishIndexJoin(prepared *preparedIndexJoin, node *plan.Node, filterType int, filterIdx []int32) (int32, int32) {
	return builder.publishIndexJoinWithOrigFilters(prepared, node, filterType, filterIdx, len(node.FilterList), nil)
}

func (builder *QueryBuilder) publishIndexJoinWithOrigFilters(prepared *preparedIndexJoin, node *plan.Node, filterType int, filterIdx []int32, origFilterLen int, synthOrigins map[int]int) (int32, int32) {
	idxDef, idxTag := prepared.idxDef, prepared.idxTag
	idxObjRef, idxTableDef, idxFilter := prepared.idxObjRef, prepared.idxTableDef, prepared.idxFilter
	builder.addNameByColRef(idxTag, idxTableDef)

	// recod index table scan info
	idxScanInfo := plan.IndexScanInfo{
		IsIndexScan:    true,
		IndexName:      idxDef.IndexName,
		BelongToTable:  node.ObjRef.ObjName,
		Parts:          slices.Clone(idxDef.Parts),
		IsUnique:       idxDef.Unique,
		IndexTableName: idxDef.IndexTableName,
	}

	idxTableNode := &plan.Node{
		NodeType:            plan.Node_TABLE_SCAN,
		TableDef:            idxTableDef,
		ObjRef:              idxObjRef,
		IndexScanInfo:       idxScanInfo,
		ParentObjRef:        DeepCopyObjectRef(node.ObjRef),
		FilterList:          []*plan.Expr{idxFilter},
		BindingTags:         []int32{idxTag},
		ScanSnapshot:        node.ScanSnapshot,
		QueryPublicationRef: node.QueryPublicationRef,
	}
	// appendNode derives statistics. Publish the complete access predicate so
	// the scan and its parent join cannot retain a leading-prefix-only estimate.
	if filterType != SpatialIndexCondition {
		builder.applyExtraFiltersOnIndexWithOrigFilters(idxDef, node, idxTableNode, filterIdx, origFilterLen, synthOrigins)
	}
	idxTableNodeID := builder.appendNode(idxTableNode, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxTableNodeID, node.NodeId)
	if filterType == SpatialIndexCondition {
		forceScanNodeStatsTP(idxTableNodeID, builder)
	}

	pkIdx := node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
	pkExpr := GetColExpr(node.TableDef.Cols[pkIdx].Typ, node.BindingTags[0], pkIdx)

	joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(pkExpr),
		GetColExpr(pkExpr.Typ, idxTag, 1),
	})
	joinNode := &plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{node.NodeId, idxTableNodeID},
		JoinType: plan.Node_INDEX,
		OnList:   []*plan.Expr{joinCond},
	}
	joinNodeID := builder.appendNode(joinNode, builder.ctxByNode[node.NodeId])

	if len(node.FilterList) == 0 {
		idxTableNode.Limit, idxTableNode.Offset = node.Limit, node.Offset
	} else {
		joinNode.Limit, joinNode.Offset = node.Limit, node.Offset
	}
	node.Limit, node.Offset = nil, nil

	return joinNodeID, idxTableNodeID
}

// Default statistics carry a placeholder row count, not cardinality evidence.
func hasKnownScanCardinality(stats *plan.Stats) bool {
	return stats != nil && !IsDefaultStats(stats) && stats.TableCnt > 0 &&
		!math.IsNaN(stats.TableCnt) && !math.IsInf(stats.TableCnt, 0)
}

func (builder *QueryBuilder) getMostSelectiveIndexForPointSelect(indexes []*IndexDef, node *plan.Node, ignoreStats bool, maxSelectivity float64) (int, []int32, int) {
	return builder.getMostSelectiveIndexForPointSelectWithKeySets(indexes, node, ignoreStats, maxSelectivity, true)
}

func (builder *QueryBuilder) getMostSelectiveIndexForPointSelectWithKeySets(indexes []*IndexDef, node *plan.Node, ignoreStats bool, maxSelectivity float64, allowKeySet bool) (int, []int32, int) {
	return builder.selectPointIndexWithBudget(indexes, node, ignoreStats, maxSelectivity, allowKeySet, newIndexKeySetWorkBudget(), nil)
}

func (builder *QueryBuilder) selectPointIndexWithBudget(indexes []*IndexDef, node *plan.Node, ignoreStats bool, maxSelectivity float64, allowKeySet bool, budget *indexKeySetWorkBudget, declined map[int]struct{}, sampleCandidates ...*[]indexPointAccess) (int, []int32, int) {
	currentSel := maxSelectivity
	var sampleGroup *[]indexPointAccess
	if len(sampleCandidates) == 1 {
		sampleGroup = sampleCandidates[0]
	}
	currentIdx := -1
	knownCardinality := hasKnownScanCardinality(node.Stats)
	forced := builder.scanHintsForceIndexes(node)
	selectedUnknownStatsRank := 0
	savedFilterIdx := make([]int32, 0)
	savedKeySetSize := 0

	col2filter := make(map[int32]int32)
	inCol2filter := make(map[int32]int32)
	inFilterSize := make(map[int32]int)
	for i := range node.FilterList {
		filterType, col := checkIndexFilter(node.FilterList[i].GetF())
		if filterType == EqualIndexCondition {
			col2filter[col.ColPos] = int32(i)
			continue
		}
		fn := node.FilterList[i].GetF()
		if allowKeySet && fn != nil && fn.Func != nil && fn.Func.ObjName == "in" {
			if bound := budget.inputBound(node.FilterList[i]); bound.ok {
				inCol2filter[bound.column] = int32(i)
				inFilterSize[bound.column] = bound.count
			}
		}
	}

	filterIdx := make([]int32, 0, len(col2filter)+len(inCol2filter))
	var keySetFilterIdx []int32
	for i, idxDef := range indexes {
		numParts := len(idxDef.Parts)
		numKeyParts := numParts
		if !idxDef.Unique {
			numKeyParts--
		}
		if numKeyParts <= 0 {
			continue
		}
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		if err != nil {
			continue
		}

		filterIdx = filterIdx[:0]
		for j := 0; j < numKeyParts; j++ {
			tmpName := catalog.ResolveAlias(idxDef.Parts[j])
			if prefixLengths[tmpName] > 0 {
				// Equality lowering serializes the full value. Stop before a
				// truncated key part so the fallback cannot lose matching rows.
				break
			}
			colIdx := node.TableDef.Name2ColIndex[tmpName]
			idx, ok := col2filter[colIdx]
			if !ok || !regularIndexEqualityUsable(idxDef, node.TableDef, node.FilterList[idx].GetF(), j) {
				break
			}
			filterIdx = append(filterIdx, idx)
		}

		// A bounded IN on any one user key part completes a finite composite
		// key set when every other part is equality bound. Keep the original
		// equality-only candidate when this general form does not apply.
		candidateKeySetSize := 0
		_, wasDeclined := declined[i]
		if allowKeySet && !wasDeclined && numKeyParts > 1 && len(inCol2filter) > 0 && keySetIndexSupported(idxDef) {
			keySetFilterIdx = keySetFilterIdx[:0]
			inCount := 0
			for j := 0; j < numKeyParts; j++ {
				colIdx := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[j])]
				if idx, ok := col2filter[colIdx]; ok {
					if !regularIndexEqualityUsable(idxDef, node.TableDef, node.FilterList[idx].GetF(), j) {
						break
					}
					keySetFilterIdx = append(keySetFilterIdx, idx)
				} else if idx, ok := inCol2filter[colIdx]; ok {
					if indexTableStoresSerializedKey(idxDef) &&
						!serializedIndexComparisonUsable(node.FilterList[idx].GetF(), node.TableDef.Cols[colIdx].Typ) {
						break
					}
					keySetFilterIdx = append(keySetFilterIdx, idx)
					inCount++
					candidateKeySetSize = inFilterSize[colIdx]
				} else {
					break
				}
			}
			if inCount == 1 && len(keySetFilterIdx) == numKeyParts &&
				indexKeySetWorthwhile(builder.indexKeySetCostStats(node.Stats), candidateKeySetSize, forced) {
				if _, ok := budget.estimate(node.FilterList, keySetFilterIdx); ok {
					filterIdx = append(filterIdx[:0], keySetFilterIdx...)
				} else {
					candidateKeySetSize = 0
				}
			} else {
				candidateKeySetSize = 0
			}
		}

		usePartialIndex := false
		for _, idx := range filterIdx {
			filter := node.FilterList[idx]
			if ignoreStats || (filter.Selectivity <= InFilterSelectivityLimit && node.Stats.TableCnt*filter.Selectivity <= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt))) {
				usePartialIndex = true
			}
		}
		if len(filterIdx) < numParts && (idxDef.Unique || !usePartialIndex) {
			continue
		}

		completeUnique := idxDef.Unique && len(filterIdx) == len(idxDef.Parts)
		if !knownCardinality {
			// Unset/neutral estimates cannot compare unknown candidates. Prefer a
			// schema-proven singleton over a bounded unique key set, and either over
			// a nonunique/partial fallback. Equal ranks retain catalog order.
			candidateRank := 0
			if completeUnique {
				candidateRank = 1
				if candidateKeySetSize == 0 {
					candidateRank = 2
				}
			}
			if !ignoreStats || maxSelectivity != 1 ||
				(currentIdx != -1 && candidateRank <= selectedUnknownStatsRank) {
				continue
			}
			selectedUnknownStatsRank = candidateRank
		} else {
			compositeFilterSel := 1.0
			for k := range filterIdx {
				compositeFilterSel *= node.FilterList[filterIdx[k]].Selectivity
			}
			if math.IsNaN(compositeFilterSel) || math.IsInf(compositeFilterSel, 0) || compositeFilterSel < 0 || compositeFilterSel > 1 {
				continue
			}
			if completeUnique {
				maxRows := 1.0
				if candidateKeySetSize > 1 {
					maxRows = float64(candidateKeySetSize)
				}
				compositeFilterSel = min(compositeFilterSel, maxRows/node.Stats.TableCnt)
			}
			if sampleGroup != nil && compositeFilterSel < maxSelectivity {
				if idxDef.Unique || candidateKeySetSize != 0 || len(*sampleGroup) == cap(*sampleGroup) {
					*sampleGroup = (*sampleGroup)[:0]
					sampleGroup = nil
				} else {
					*sampleGroup = append(*sampleGroup, indexPointAccess{i, slices.Clone(filterIdx)})
				}
			}
			forceFallback := currentIdx == -1 && compositeFilterSel == 1 && builder.scanHintsForceIndexes(node)
			if compositeFilterSel >= currentSel && !forceFallback {
				continue
			}
			currentSel = compositeFilterSel
		}
		currentIdx = i
		savedFilterIdx = savedFilterIdx[:0]
		savedFilterIdx = append(savedFilterIdx, filterIdx...)
		savedKeySetSize = candidateKeySetSize
	}
	return currentIdx, savedFilterIdx, savedKeySetSize
}

func (builder *QueryBuilder) applyIndicesForJoins(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	sid := builder.compCtx.GetProcess().GetService()

	if changed, err := builder.applyFullTextFiltersForJoinChildren(nodeID, node, colRefCnt, idxColMap); err != nil || changed {
		return nodeID, err
	}

	if node.JoinType != plan.Node_INNER && node.JoinType != plan.Node_RIGHT && node.JoinType != plan.Node_SEMI &&
		(node.JoinType != plan.Node_ANTI || !node.IsRightJoin) {
		return nodeID, nil
	}
	leftForcesJoin := builder.scanForcesJoinIndex(node.Children[0])
	rightForcesJoin := builder.scanForcesJoinIndex(node.Children[1])
	if leftForcesJoin && builder.qry.Nodes[node.Children[0]].NodeType != plan.Node_TABLE_SCAN {
		leftAccess, err := builder.applyForcedJoinAccess(node.Children[0], colRefCnt, idxColMap)
		if err != nil {
			return -1, err
		}
		node.Children[0] = leftAccess
	}
	if rightForcesJoin && node.JoinType == plan.Node_INNER {
		rightAccess, err := builder.applyForcedJoinAccess(node.Children[1], colRefCnt, idxColMap)
		if err != nil {
			return -1, err
		}
		node.Children[1] = rightAccess
	}
	if rightForcesJoin && !leftForcesJoin {
		return nodeID, nil
	}

	leftChild := builder.qry.Nodes[node.Children[0]]
	if leftChild.NodeType != plan.Node_TABLE_SCAN {
		return nodeID, nil
	}
	if builder.isScanProtected(leftChild.NodeId) {
		return nodeID, nil
	}

	//----------------------------------------------------------------------
	//ts2 := leftChild.GetScanTS()

	scanSnapshot := leftChild.ScanSnapshot
	if scanSnapshot == nil {
		scanSnapshot = &Snapshot{}
	}
	//----------------------------------------------------------------------

	rightChild := builder.qry.Nodes[node.Children[1]]
	forceJoinIndex := false
	if hintSet := builder.indexHintsByScan[leftChild.NodeId]; hintSet != nil {
		forceJoinIndex = hintSet.join.forceSpecified
	}

	if !forceJoinIndex && rightChild.Stats.Selectivity > 0.5 {
		return nodeID, nil
	}

	if !forceJoinIndex && (rightChild.Stats.Outcnt > float64(GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt)) || rightChild.Stats.Outcnt > leftChild.Stats.Cost*0.1) {
		return nodeID, nil
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}

	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}

	type indexJoinCondition struct {
		exprIdx  int
		hashSlot int
	}
	col2Cond := make(map[int32]indexJoinCondition)
	hashSlot := 0
	for i, expr := range node.OnList {
		if !isEquiCond(expr, leftTags, rightTags) {
			continue
		}

		col := expr.GetF().Args[0].GetCol()
		if col == nil || len(leftChild.BindingTags) == 0 || col.RelPos != leftChild.BindingTags[0] ||
			col.ColPos < 0 || int(col.ColPos) >= len(leftChild.TableDef.Cols) || leftChild.TableDef.Cols[col.ColPos] == nil {
			hashSlot++
			continue
		}

		col2Cond[col.ColPos] = indexJoinCondition{
			exprIdx:  i,
			hashSlot: hashSlot,
		}
		hashSlot++
	}

	joinOnPK := true
	for _, part := range leftChild.TableDef.Pkey.Names {
		colIdx := leftChild.TableDef.Name2ColIndex[part]
		_, ok := col2Cond[colIdx]
		if !ok {
			joinOnPK = false
			break
		}
	}

	if joinOnPK {
		return builder.applyForcedJoinFilterFallback(nodeID, node, colRefCnt, idxColMap)
	}

	indexes := builder.filterRegularIndexesByJoinHints(leftChild, leftChild.TableDef.Indexes)
	condIdx := make([]indexJoinCondition, 0, len(col2Cond))
	// Preserve the existing priority of complete-key candidates. Partial
	// prefixes are fallbacks and must not displace them by catalog order.
selectIndex:
	for _, completeKey := range []bool{true, false} {
		for _, idxDef := range indexes {
			if !idxDef.TableExist || !catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) || isSpatialIndexDef(idxDef) {
				continue
			}

			prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
			if err != nil {
				continue
			}
			numParts := len(idxDef.Parts)
			numKeyParts := numParts
			if !idxDef.Unique {
				numKeyParts--
			}
			if numKeyParts == 0 {
				continue
			}

			condIdx = condIdx[:0]
			comparisonDomainSafe := true
			for i := 0; i < numKeyParts; i++ {
				tmpName := catalog.ResolveAlias(idxDef.Parts[i])
				// A full JOIN value cannot probe a truncated stored key. Any
				// earlier complete parts remain a safe contiguous prefix.
				if prefixLengths[tmpName] > 0 {
					break
				}
				colIdx, ok := leftChild.TableDef.Name2ColIndex[tmpName]
				if !ok {
					break
				}
				idx, ok := col2Cond[colIdx]
				if !ok {
					break
				}
				condition := node.OnList[idx.exprIdx].GetF()
				if !sameIndexComparisonDomain(makeTypeByPlan2Type(leftChild.TableDef.Cols[colIdx].Typ), makeTypeByPlan2Expr(condition.Args[1])) {
					comparisonDomainSafe = false
				}

				condIdx = append(condIdx, idx)
			}

			// Only a contiguous leading prefix can prune the serialized index key.
			if len(condIdx) == 0 {
				continue
			}
			if (len(condIdx) == numKeyParts) != completeKey {
				continue
			}

			idxObjRef, idxTableDef, err := builder.resolveScanIndex(leftChild, idxDef, scanSnapshot)
			if err != nil {
				return -1, err
			}
			if leftChild.QueryPublicationRef != 0 && idxTableDef == nil {
				continue
			}
			if idxObjRef == nil || idxTableDef == nil || len(idxTableDef.Cols) < 2 || leftChild.ObjRef == nil ||
				leftChild.TableDef.Pkey == nil || len(leftChild.BindingTags) == 0 {
				return -1, moerr.NewInternalErrorf(builder.GetContext(), "invalid metadata for index %s", idxDef.IndexName)
			}
			pkIdx, ok := leftChild.TableDef.Name2ColIndex[leftChild.TableDef.Pkey.PkeyColName]
			if !ok || pkIdx < 0 || int(pkIdx) >= len(leftChild.TableDef.Cols) {
				return -1, moerr.NewInternalErrorf(builder.GetContext(), "invalid primary key metadata for index %s", idxDef.IndexName)
			}

			idxTag := builder.genNewBindTag()
			builder.addNameByColRef(idxTag, idxTableDef)

			rfTag := builder.genNewMsgTag()

			var nodeProbeRuntimeFilter, nodeBuildRuntimeFilter *plan.RuntimeFilterSpec
			var hasRuntimeFilter bool
			if comparisonDomainSafe {
				var rfBuildExpr *plan.Expr
				var componentProbeExprs []*plan.Expr
				if numParts == 1 {
					condition := node.OnList[condIdx[0].exprIdx].GetF()
					rfBuildExpr = &plan.Expr{
						Typ: condition.Args[1].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: -1,
								ColPos: int32(condIdx[0].hashSlot),
							},
						},
					}
				} else {
					serialArgs := make([]*plan.Expr, len(condIdx))
					componentProbeExprs = make([]*plan.Expr, len(condIdx))
					for i := range condIdx {
						componentProbeExprs[i] =
							node.OnList[condIdx[i].exprIdx].GetF().Args[0]
						serialArgs[i] = &plan.Expr{
							Typ: node.OnList[condIdx[i].exprIdx].GetF().Args[1].Typ,
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: -1,
									ColPos: int32(condIdx[i].hashSlot),
								},
							},
						}
					}
					rfBuildExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), indexTableLookupSerialFunc(idxDef), serialArgs)
				}

				probeExpr := &plan.Expr{
					Typ: idxTableDef.Cols[0].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: idxTag,
							ColPos: 0,
						},
					},
				}
				if len(componentProbeExprs) == 0 {
					nodeProbeRuntimeFilter, nodeBuildRuntimeFilter, hasRuntimeFilter =
						builder.makeExactRuntimeFilterPair(
							rfTag,
							len(condIdx) < numParts,
							GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt),
							probeExpr,
							rfBuildExpr,
							false,
						)
				} else {
					nodeProbeRuntimeFilter, nodeBuildRuntimeFilter, hasRuntimeFilter =
						builder.makeSerializedExactRuntimeFilterPair(
							rfTag,
							len(condIdx) < numParts,
							GetInFilterCardLimitOnPK(sid, leftChild.Stats.TableCnt),
							probeExpr,
							rfBuildExpr,
							componentProbeExprs,
							false,
						)
				}
			}
			if !hasRuntimeFilter && (!forceJoinIndex || len(condIdx) < numKeyParts) {
				// The index lookup cost model assumes targeted runtime-filter
				// pruning. Without a materializable exact pair this rewrite would
				// scan the index table under a no-op PASS dependency. A partial key
				// has no bounded access without its exact prefix filter.
				continue
			}
			// Full-key FORCE INDEX remains an explicit request to use the index even
			// when its serialized lookup key has no proven exact-filter contract. Honor
			// the hint without publishing a no-op dependency or optimistic stats.

			// recod index table scan info
			idxScanInfo := plan.IndexScanInfo{
				IsIndexScan:    true,
				IndexName:      idxDef.IndexName,
				BelongToTable:  leftChild.ObjRef.ObjName,
				Parts:          slices.Clone(idxDef.Parts),
				IsUnique:       idxDef.Unique,
				IndexTableName: idxDef.IndexTableName,
			}

			idxTableNode := &plan.Node{
				NodeType:            plan.Node_TABLE_SCAN,
				TableDef:            idxTableDef,
				ObjRef:              idxObjRef,
				IndexScanInfo:       idxScanInfo,
				ParentObjRef:        DeepCopyObjectRef(leftChild.ObjRef),
				BindingTags:         []int32{idxTag},
				ScanSnapshot:        leftChild.ScanSnapshot,
				QueryPublicationRef: leftChild.QueryPublicationRef,
				OriginViews:         append([]string(nil), leftChild.OriginViews...),
				DirectView:          leftChild.DirectView,
			}
			if hasRuntimeFilter {
				idxTableNode.RuntimeFilterProbeList =
					[]*plan.RuntimeFilterSpec{nodeProbeRuntimeFilter}
			}
			// The index is another access path for the left scan. A JOIN context
			// can be absent or belong to an enclosing view, so authorization must
			// follow the original scan's complete view chain and direct view.
			idxTableNodeID := builder.appendNode(idxTableNode, builder.ctxByNode[leftChild.NodeId])
			builder.inheritIndexHints(idxTableNodeID, leftChild.NodeId)

			if hasRuntimeFilter {
				node.RuntimeFilterBuildList = append(
					node.RuntimeFilterBuildList, nodeBuildRuntimeFilter)
				recalcStatsByRuntimeFilter(builder.qry.Nodes[idxTableNodeID], node, builder)
			}

			pkExpr := &plan.Expr{
				Typ: leftChild.TableDef.Cols[pkIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: leftChild.BindingTags[0],
						ColPos: pkIdx,
					},
				},
			}
			pkJoinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
				pkExpr,
				{
					Typ: pkExpr.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: idxTag,
							ColPos: 1,
						},
					},
				},
			})

			idxJoinNodeID := builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{node.Children[0], idxTableNodeID},
				JoinType: plan.Node_INDEX,
				Limit:    leftChild.Limit,
				Offset:   leftChild.Offset,
				OnList:   []*plan.Expr{pkJoinCond},
			}, builder.ctxByNode[leftChild.NodeId])

			leftChild.Limit, leftChild.Offset = nil, nil

			node.Children[0] = idxJoinNodeID

			break selectIndex
		}
	}

	return builder.applyForcedJoinFilterFallback(nodeID, node, colRefCnt, idxColMap)
}

// A declined JOIN lookup may still use a legal static filter on the named
// index. Reuse the filter owner; an unusable index must not add a full backfill.
func (builder *QueryBuilder) applyForcedJoinFilterFallback(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	child := builder.qry.Nodes[node.Children[0]]
	if child.NodeType != plan.Node_TABLE_SCAN || child.IndexScanInfo.IsIndexScan ||
		!builder.scanHintsForceIndexes(child) || builder.isScanProtected(child.NodeId) ||
		builder.scanHasMatchedFullTextFilter(child) {
		return nodeID, nil
	}
	indexes := builder.filterRegularIndexesByJoinHints(child, child.TableDef.Indexes)
	indexes = builder.filterRegularIndexesByScanHints(child, indexes)
	publish := func(access int32) (int32, error) {
		if access != child.NodeId {
			builder.protectedScans[child.NodeId]++
			node.Children[0] = access
			// This JOIN has already consumed the column map before its child
			// access was selected. Only its owner may publish this replacement.
			replaceColumnsForNode(node, idxColMap)
		}
		return nodeID, nil
	}
	for _, idxDef := range indexes {
		if !hintedIndexScanComplete(idxDef, child) {
			continue
		}
		access, err := builder.tryCoveringIndexScan(idxDef, child, colRefCnt, idxColMap)
		if err != nil {
			return -1, err
		}
		if access != -1 {
			return publish(access)
		}
	}
	candidates := make(map[string]struct{}, len(indexes))
	for _, idxDef := range indexes {
		candidates[sqlcompat.ToLower(idxDef.IndexName)] = struct{}{}
	}
	access := builder.applyIndicesForFiltersRegularIndexCandidates(child.NodeId, child, colRefCnt, idxColMap, candidates, false)
	return publish(access)
}
func (builder *QueryBuilder) scanForcesJoinIndex(nodeID int32) bool {
	scan := builder.baseScanForIndexAccess(nodeID)
	if scan == nil {
		return false
	}
	hints := builder.indexHintsByScan[scan.NodeId]
	return hints != nil && hints.join.forceSpecified
}

func (builder *QueryBuilder) baseScanForIndexAccess(nodeID int32) *plan.Node {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil
	}
	if owner := builder.indexHintOwnerScan(nodeID); owner != nil {
		return owner
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return nil
	}
	if node.NodeType == plan.Node_TABLE_SCAN {
		return node
	}
	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_INDEX && len(node.Children) > 0 {
		return builder.baseScanForIndexAccess(node.Children[0])
	}
	return nil
}

func (builder *QueryBuilder) indexHintOwnerScan(nodeID int32) *plan.Node {
	visited := make(map[int32]struct{})
	for {
		ownerID, ok := builder.indexHintOwnerByNode[nodeID]
		if !ok || ownerID == nodeID {
			if !ok {
				return nil
			}
			if ownerID < 0 || int(ownerID) >= len(builder.qry.Nodes) {
				return nil
			}
			owner := builder.qry.Nodes[ownerID]
			if owner != nil && owner.NodeType == plan.Node_TABLE_SCAN {
				return owner
			}
			return nil
		}
		if _, seen := visited[nodeID]; seen {
			return nil
		}
		visited[nodeID] = struct{}{}
		nodeID = ownerID
	}
}

func (builder *QueryBuilder) applyForcedJoinAccess(accessID int32, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	scan := builder.baseScanForIndexAccess(accessID)
	if scan == nil || scan.TableDef == nil {
		return accessID, nil
	}
	indexes := builder.filterRegularIndexesByJoinHints(scan, scan.TableDef.Indexes)
	if builder.scanHintsForceIndexes(scan) {
		indexes = builder.filterRegularIndexesByScanHints(scan, indexes)
	}
	// Keep an already published eligible access, including a covering scan
	// whose column mapping may already be used by the parent.
	access := builder.qry.Nodes[accessID]
	indexScan := access
	if access.NodeType == plan.Node_JOIN && access.JoinType == plan.Node_INDEX && len(access.Children) > 1 {
		indexScan = builder.qry.Nodes[access.Children[1]]
	}
	if indexScan.IndexScanInfo.IsIndexScan {
		for _, idxDef := range indexes {
			if sameIndexName(indexScan.IndexScanInfo.IndexName, idxDef.IndexName) {
				return accessID, nil
			}
		}
	}
	if builder.scanHintsForceIndexes(scan) {
		if accessID == scan.NodeId && len(scan.FilterList) > 0 && !builder.isScanProtected(scan.NodeId) && !builder.scanHasMatchedFullTextFilter(scan) {
			candidates := make(map[string]struct{}, len(indexes))
			for _, idxDef := range indexes {
				candidates[sqlcompat.ToLower(idxDef.IndexName)] = struct{}{}
			}
			filtered := builder.applyIndicesForFiltersRegularIndexCandidates(scan.NodeId, scan, colRefCnt, idxColMap, candidates, false)
			if filtered != scan.NodeId {
				builder.protectedScans[scan.NodeId]++
				return filtered, nil
			}
		}
	}
	for _, idxDef := range indexes {
		if !usableRegularHintIndex(idxDef) || !hintedIndexScanComplete(idxDef, scan) {
			continue
		}
		forcedID, _, err := builder.buildHintedIndexBackfillJoin(idxDef, scan)
		if err != nil {
			return -1, err
		}
		if forcedID != -1 {
			builder.protectedScans[scan.NodeId]++
			return forcedID, nil
		}
	}
	return accessID, nil
}

const explainIndexKeyColsPropKey = "__mo_explain_index_key_cols"

type explainIndexKeyColMeta struct {
	Name    string `json:"n"`
	TypeId  int32  `json:"t"`
	Width   int32  `json:"w,omitempty"`
	Scale   int32  `json:"s,omitempty"`
	NotNull bool   `json:"nn,omitempty"`
}

// attachExplainIndexKeyCols clones idxTableDef and records the owning base
// table's logical key column types/nullability in a TableDef property so
// EXPLAIN FORMAT=TRADITIONAL can compute exact key_len even when an index-only
// rewrite removes the base table scan.
func attachExplainIndexKeyCols(idxTableDef, baseTableDef *plan.TableDef, idxDef *plan.IndexDef) *plan.TableDef {
	if idxTableDef == nil || baseTableDef == nil || idxDef == nil {
		return idxTableDef
	}
	metas := make([]explainIndexKeyColMeta, 0, len(idxDef.Parts))
	for _, part := range idxDef.Parts {
		if part == "" || strings.HasPrefix(part, catalog.AliasPrefix) {
			continue
		}
		if pos, ok := baseTableDef.Name2ColIndex[part]; ok && pos >= 0 && int(pos) < len(baseTableDef.Cols) && baseTableDef.Cols[pos] != nil {
			col := baseTableDef.Cols[pos]
			metas = append(metas, explainIndexKeyColMeta{
				Name:    col.Name,
				TypeId:  col.Typ.Id,
				Width:   col.Typ.Width,
				Scale:   col.Typ.Scale,
				NotNull: col.NotNull || col.Typ.NotNullable,
			})
		}
	}
	if len(metas) > 0 {
		if raw, err := json.Marshal(metas); err == nil {
			cloned := CloneTableDefForPlan(idxTableDef, true)
			props := make([]*plan.PropertyDef, 0, len(idxTableDef.Props)+1)
			for _, prop := range idxTableDef.Props {
				if prop != nil && prop.Key == explainIndexKeyColsPropKey {
					continue
				}
				props = append(props, prop)
			}
			props = append(props, &plan.PropertyDef{
				Key:   explainIndexKeyColsPropKey,
				Value: string(raw),
			})
			cloned.Props = props
			return cloned
		}
	}
	return idxTableDef
}
