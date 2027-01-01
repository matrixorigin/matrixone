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
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/geo"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"

	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"

	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"

	statspb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

const (
	UnsupportedIndexCondition    = 0
	EqualIndexCondition          = 1
	NonEqualIndexCondition       = 2
	SpatialIndexCondition        = 3
	RangeIndexCondition          = 4
	CompositeRangeIndexCondition = 5
	KeySetIndexCondition         = 6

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
	// The current R-tree key is an axis-aligned Cartesian envelope. A WGS84
	// geometry can cross the antimeridian, where its canonical envelope (for
	// example [-179,179]) does not contain points that are geographically
	// adjacent through +/-180. Using that envelope as an index candidate would
	// be unsound because the covering spatial scan can omit a true match. Keep
	// the exact SRID-aware predicate on the base table until the index key can
	// represent circular longitude intervals.
	if isGeodeticSpatialColumn(node.TableDef.Cols[targetColPos]) {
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

func isGeodeticSpatialColumn(col *plan.ColDef) bool {
	if col == nil {
		return false
	}
	if col.Typ.Id != int32(types.T_geometry) && col.Typ.Id != int32(types.T_geometry32) {
		return false
	}
	return col.Typ.Width == int32(geo.SRIDWGS84+1)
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
		for _, arg := range ne.List.List {
			if !exprUsesOnlyMappedCols(arg, projMap) {
				return false
			}
		}
		return true
	case *plan.Expr_W:
		if !exprUsesOnlyMappedCols(ne.W.WindowFunc, projMap) {
			return false
		}
		for _, arg := range ne.W.PartitionBy {
			if !exprUsesOnlyMappedCols(arg, projMap) {
				return false
			}
		}
		for _, order := range ne.W.OrderBy {
			if !exprUsesOnlyMappedCols(order.Expr, projMap) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func (builder *QueryBuilder) prepareSpecialIndexGuards(rootID int32) {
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

	clear(builder.projectAnchoredSorts)
	builder.collectSpecialIndexGuards(rootID)
}

func (builder *QueryBuilder) resetSpecialIndexGuards() {
	clear(builder.projectAnchoredSorts)
	clear(builder.fulltextBoundableJoins)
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
		if scanIDs := builder.detectEquiVectorJoinGuard(node); len(scanIDs) > 0 {
			builder.registerProjectGuard(node.NodeId, specialIndexKindVector, scanIDs)
		}
		// This pre-pass visits a node before its children, so claiming the Top-K here
		// settles the anchor for both the guard below and applyIndicesForSort.
		if len(node.Children) == 1 && builder.qry.Nodes[node.Children[0]].NodeType == plan.Node_SORT {
			builder.markProjectAnchoredSort(node.Children[0])
		}
	}
	if node.NodeType == plan.Node_SORT {
		if _, anchored := builder.projectAnchoredSorts[node.NodeId]; !anchored {
			if scanIDs := builder.detectVectorGuardFromSort(node); len(scanIDs) > 0 {
				builder.registerProjectGuard(node.NodeId, specialIndexKindVector, scanIDs)
			}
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

// markVectorRowFetchScan records scanID as the scan that fetches the rows of vector index
// candidates through the candidate runtime filter.
func (builder *QueryBuilder) markVectorRowFetchScan(scanID int32) {
	if builder.vectorRowFetchScans == nil {
		builder.vectorRowFetchScans = make(map[int32]struct{})
	}
	builder.vectorRowFetchScans[scanID] = struct{}{}
}

// isVectorRowFetchScan reports whether scanID fetches the rows of vector index candidates.
func (builder *QueryBuilder) isVectorRowFetchScan(scanID int32) bool {
	_, ok := builder.vectorRowFetchScans[scanID]
	return ok
}

func (builder *QueryBuilder) isScanProtected(scanID int32) bool {
	if builder == nil {
		return false
	}
	if _, ok := builder.updateTargetScans[scanID]; ok {
		return true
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
	nodeID, err := builder.applyIndicesWithOrder(nodeID, colRefCnt, idxColMap, false)
	if err != nil {
		return -1, err
	}
	if err := builder.checkPlanningCanceled(); err != nil {
		return -1, err
	}
	return nodeID, nil
}

// fullTextOrderOverwritten proves that an explicit ordering will replace a
// child's implicit relevance order before any consumer can observe it. Only
// PROJECT/FILTER with pure expressions are transparent; other operators
// conservatively end the proof.
// A SORT's own pagination observes its explicit order, so it is not a barrier
// to the proof that this SORT gives its children.
func fullTextOrderOverwritten(node *plan.Node, inherited bool) bool {
	switch node.NodeType {
	case plan.Node_SORT:
		if len(node.OrderBy) == 0 || node.RankOption != nil {
			return false
		}
		for _, order := range node.OrderBy {
			if order == nil || !fullTextOrderExprIsPure(order.Expr) {
				return false
			}
		}
		return true
	case plan.Node_PROJECT, plan.Node_FILTER:
		if !inherited || node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			return false
		}
		for _, exprs := range [][]*plan.Expr{node.ProjectList, node.FilterList} {
			for _, expr := range exprs {
				if !fullTextOrderExprIsPure(expr) {
					return false
				}
			}
		}
		return true
	default:
		return false
	}
}

// A sequence/volatile expression observes which row arrives first, even if a
// later sort hides input order. Do not use exprCanRemoveProject here: it keeps
// pure fulltext_match placeholders for binding ownership, not evaluation-order
// reasons. Their registered overloads are pure, and their arguments are checked
// recursively just like any other scalar function.
func fullTextOrderExprIsPure(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		// Python handlers have no purity declaration. The wrapper's registry
		// flags do not prove that a handler cannot observe evaluation order.
		overloadID := e.F.Func.Obj & function.DistinctMask
		functionID, _ := function.DecodeOverloadID(overloadID)
		if functionID == function.PYTHON_UDF {
			return false
		}
		overload, ok := function.GetFunctionByIdWithoutError(overloadID)
		if !ok || overload.IsAgg() || overload.CannotFold() || overload.IsRealTimeRelated() {
			return false
		}
		for _, arg := range e.F.Args {
			if !fullTextOrderExprIsPure(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if e.List == nil {
			return false
		}
		for _, item := range e.List.List {
			if !fullTextOrderExprIsPure(item) {
				return false
			}
		}
		return true
	case *plan.Expr_Lit, *plan.Expr_Col, *plan.Expr_Corr, *plan.Expr_P, *plan.Expr_T, *plan.Expr_Vec:
		return true
	default:
		// Session variables, subqueries, windows and unclassified expression forms
		// do not establish an order-independence proof.
		return false
	}
}

func (builder *QueryBuilder) applyIndicesWithOrder(nodeID int32, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, orderOverwritten bool) (int32, error) {
	if builder.isViewSchemaMemoScan(nodeID) {
		return nodeID, nil
	}
	if builder.optimizerHints != nil && builder.optimizerHints.applyIndices != 0 {
		return nodeID, nil
	}

	node := builder.qry.Nodes[nodeID]
	childOrderOverwritten := fullTextOrderOverwritten(node, orderOverwritten)
	// Only a direct score page can reuse the prefilter's PK. The inherited
	// order proof alone also crosses projections and filters.
	if node.NodeType == plan.Node_SORT && childOrderOverwritten && node.Limit != nil && len(node.Children) == 1 {
		if guard := builder.projectSpecialGuards[node.Children[0]]; guard != nil && guard.kinds&specialIndexKindFullText != 0 {
			guard.fulltextPage = node
		}
	}
	for i, childID := range node.Children {
		if node.NodeType == plan.Node_JOIN && joinCanConsumeIndexHints(node) &&
			builder.qry.Nodes[childID].NodeType == plan.Node_TABLE_SCAN && builder.scanForcesJoinIndex(childID) &&
			!scanHasFullTextBooleanComposition(builder.qry.Nodes[childID]) {
			continue
		}
		rewritten, err := builder.applyIndicesWithOrder(childID, colRefCnt, idxColMap, childOrderOverwritten)
		if err != nil {
			return -1, err
		}
		node.Children[i] = rewritten
	}
	if err := builder.rewriteFullTextBooleanConsumers(node); err != nil {
		return -1, err
	}
	replaceColumnsForNode(node, idxColMap)

	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if scanHasFullTextBooleanComposition(node) {
			return builder.applyFullTextBooleanComposition(nodeID, node, idxColMap)
		}
		// createQuery has finished its last leaf-statistics pass. Early vector
		// and copied fulltext scans use the conservative wrapper instead.
		return builder.applyIndicesForFiltersAtPhase(nodeID, node, colRefCnt, idxColMap, true)

	case plan.Node_JOIN:
		return builder.applyIndicesForJoins(nodeID, node, colRefCnt, idxColMap)

	case plan.Node_PROJECT:
		//NOTE: This is the entry point for vector index rule on SORT NODE.
		return builder.applyIndicesForProjectWithOrder(nodeID, node, colRefCnt, idxColMap, childOrderOverwritten)

	case plan.Node_SORT:
		// Second entry point for the vector rule: a Top-K SORT whose parent is not a
		// PROJECT (outer ORDER BY, or a join input) is invisible to the project-anchored
		// path above, and would otherwise fall back to a full scan + exact sort.
		return builder.applyIndicesForSort(nodeID, node, colRefCnt, idxColMap)

	case plan.Node_AGG:
		// Third fulltext anchor: an AGG -> SCAN(MATCH) whose parent is NOT a single-input
		// PROJECT. A flattened scalar subquery -- `select (select count(*) from t where
		// match(...) against(...))` -- becomes JOIN(SINGLE/LEFT) -> AGG -> SCAN, so the
		// project-anchored resolveFullTextIndexPath (which stops at the 2-input JOIN) never
		// reaches the AGG and the MATCH survives to execution as error 20105 (#27962).
		// Anchoring on the AGG itself rewrites it. When the AGG *does* sit under a PROJECT
		// (top-level `select count(*) ... where match`), this fires first during child
		// recursion and consumes the scan's MATCH filters, so the later PROJECT pass finds
		// none and no-ops -- no double rewrite.
		if scanNode := builder.resolveScanNodeWithIndex(node, 1); scanNode != nil {
			filterids, filterFTIdxs := builder.getFullTextMatchFiltersFromScanNode(scanNode)
			wrappedFTExprs, wrappedFTIdxs := builder.getWrappedFullTextMatches(node, scanNode, filterids, nil)
			if len(filterids) > 0 || len(wrappedFTExprs) > 0 {
				return builder.applyIndicesForAggUsingFullTextIndex(nodeID, nil, node, scanNode,
					filterids, filterFTIdxs, wrappedFTExprs, wrappedFTIdxs, colRefCnt, idxColMap)
			}
		}

	case plan.Node_WINDOW:
		// Fourth fulltext anchor: a WINDOW -> SCAN(MATCH). Adding a window function --
		// `select ..., row_number() over (...) from t where match(...) against(...)` -- puts a
		// WINDOW between the query block and the base scan, which the PROJECT-anchored
		// resolveFullTextIndexPath (SORT/AGG hops only) never sees, so the scan's fulltext_match
		// survives to execution as error 20105 (#28974). Anchor on the WINDOW like the AGG case:
		// its single child is the scan, so rewrite the scan's MATCH to the index scan and reparent.
		// Post-order recursion runs this before the PROJECT pass, which then finds no MATCH and
		// no-ops -- no double rewrite. resolveScanNodeUnderWindow descends the PARTITION node that
		// OVER(PARTITION BY ...) inserts between the window and the scan.
		if len(node.Children) == 1 {
			if scanNode := builder.resolveScanNodeUnderWindow(builder.qry.Nodes[node.Children[0]]); scanNode != nil {
				filterids, filterFTIdxs := builder.getFullTextMatchFiltersFromScanNode(scanNode)
				wrappedFTExprs, wrappedFTIdxs := builder.getWrappedFullTextMatches(nil, scanNode, filterids, nil)
				if len(filterids) > 0 || len(wrappedFTExprs) > 0 {
					return builder.applyIndicesForWindowUsingFullTextIndex(nodeID, node, scanNode,
						filterids, filterFTIdxs, wrappedFTExprs, wrappedFTIdxs, colRefCnt, idxColMap)
				}
			}
		}
		// A stacked outer window whose scan MATCH was already consumed by an inner window can
		// still carry that MATCH in its own OVER spec; resolve it against the scores served
		// below. No-op when nothing was served or the spec holds no MATCH.
		builder.rewriteWindowMatchesFromServed(node)

	case plan.Node_FILTER:
		// A FILTER above a WINDOW can retain a served fulltext_match that predicate pushdown could not
		// move below the window: it neither references a window column (which would land it in
		// WINDOW.FilterList, handled above) nor pushes onto the partition keys, so an outer
		// `... where score > 0` stays here as `fulltext_match(...) > 0`. Child recursion already
		// served the scan below and published its score (builder.ftJoinServed); rewrite the copy to
		// that score column in place, so it still evaluates post-window. Binding-tag-aware: a MATCH no
		// served scan answers is left intact and still raises 20105 (#28974 P2).
		builder.rewriteServedMatchesInFilterList(node)
	}

	return nodeID, nil
}

// applyVectorIndicesEarly splices ANN access paths before statistics, join
// ordering and distribution are finalized. Other secondary-index rewrites stay
// in the established late pass; this traversal handles only the two vector
// anchors and propagates their column remaps to ancestors.
func (builder *QueryBuilder) applyVectorIndicesEarly(
	nodeID int32,
	colRefCnt map[[2]int32]int,
	idxColMap map[[2]int32]*plan.Expr,
) (int32, error) {
	node := builder.qry.Nodes[nodeID]
	for i, childID := range node.Children {
		newChild, err := builder.applyVectorIndicesEarly(childID, colRefCnt, idxColMap)
		if err != nil {
			return nodeID, err
		}
		node.Children[i] = newChild
	}
	replaceColumnsForNode(node, idxColMap)

	switch node.NodeType {
	case plan.Node_PROJECT:
		if id, applied, err := builder.applyVectorIndexForEquiJoin(nodeID, true); applied || err != nil {
			return id, err
		}
		vecCtx := builder.buildVectorSortContext(node)
		if vecCtx == nil {
			vecCtx = builder.buildVectorSortContextThroughJoin(node)
		}
		if vecCtx == nil {
			return builder.applyScalarVectorIndex(nodeID)
		}
		newNodeID, handled, err := builder.applyLogicalVectorIndexForSortContext(nodeID, vecCtx, colRefCnt, idxColMap)
		if handled || err != nil {
			return newNodeID, err
		}
	case plan.Node_SORT:
		if _, projectOwned := builder.projectAnchoredSorts[nodeID]; projectOwned {
			return nodeID, nil
		}
		vecCtx := builder.buildVectorSortContextFromSort(node)
		if vecCtx == nil {
			return nodeID, nil
		}
		newNodeID, _, err := builder.applyLogicalVectorIndexForSortContext(nodeID, vecCtx, colRefCnt, idxColMap)
		return newNodeID, err
	}
	return nodeID, nil
}

func (builder *QueryBuilder) applyLogicalVectorIndexForSortContext(
	nodeID int32,
	vecCtx *vectorSortContext,
	colRefCnt map[[2]int32]int,
	idxColMap map[[2]int32]*plan.Expr,
) (int32, bool, error) {
	if vecCtx == nil || vecCtx.scanNode == nil {
		return nodeID, false, nil
	}
	indexes, err := builder.collectVectorIndexes(vecCtx.scanNode)
	if err != nil {
		return nodeID, true, err
	}
	if len(indexes) == 0 {
		return nodeID, false, nil
	}
	if err := builder.rejectNullVectorsForIndexes(vecCtx, indexes, colRefCnt); err != nil {
		return nodeID, true, err
	}
	opts := planplugin.ApplyForSortOpts{ColRefCnt: colRefCnt, IdxColMap: idxColMap}
	for _, multi := range indexes {
		p, ok := indexplugin.Get(multi.IndexAlgo)
		if !ok || !indexplugin.IsVectorIndexAlgo(multi.IndexAlgo) || !builder.vectorIndexSupportsContext(vecCtx, multi.IndexAlgo) {
			continue
		}
		logical, ok := p.Plan().(planplugin.LogicalSearchHooks)
		if !ok {
			continue
		}
		if err := builder.recordPreparedPluginDependencies(vecCtx.scanNode); err != nil {
			return nodeID, true, err
		}
		vctxExt, mtiExt := toPlanplugin(vecCtx, multi)
		newNodeID, applied, err := logical.BuildLogicalSearch(builder, vctxExt, mtiExt, nodeID, opts)
		if err != nil || applied {
			return newNodeID, true, err
		}
	}
	return nodeID, false, nil
}

func joinCanConsumeIndexHints(node *plan.Node) bool {
	return node != nil && (node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_RIGHT ||
		node.JoinType == plan.Node_SEMI || (node.JoinType == plan.Node_ANTI && node.IsRightJoin && !node.NullAwareList))
}

func (builder *QueryBuilder) applyIndicesForFilters(nodeID int32, node *plan.Node,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyIndicesForFiltersAtPhase(nodeID, node, colRefCnt, idxColMap, false)
}

func (builder *QueryBuilder) applyIndicesForFiltersAtPhase(nodeID int32, node *plan.Node,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, lateBaseStatsFinalized bool) (int32, error) {

	if len(node.FilterList) == 0 || len(node.TableDef.Indexes) == 0 {
		return nodeID, nil
	}
	if builder.scanHasMatchedFullTextFilter(node) {
		return nodeID, nil
	}
	if builder.isScanProtected(node.NodeId) {
		return nodeID, nil
	}
	if builder.isVectorRowFetchScan(node.NodeId) {
		// The candidate runtime filter bounds this scan to the candidate rows; a join
		// through a secondary index would replace that filter on the scan and read every
		// row the filter matches. Only an index-only scan, which reads no base rows, may
		// replace it.
		prev := builder.indexOnlyAccess
		builder.indexOnlyAccess = true
		defer func() { builder.indexOnlyAccess = prev }()
		return builder.applyIndicesForFiltersRegularIndexAtPhase(nodeID, node, colRefCnt, idxColMap, lateBaseStatsFinalized)
	}

	// 1. Master Index Check
	{
		masterIndexes := make([]*plan.IndexDef, 0)
		for _, indexDef := range node.TableDef.Indexes {
			if indexDef != nil && indexDef.TableExist && !indexDef.Unique && catalog.IsMasterIndexAlgo(indexDef.IndexAlgo) &&
				!indexUnsafeForRead(indexDef, node.TableDef) {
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
				return builder.applyIndicesForFiltersUsingMasterIndex(nodeID, node, indexDef), nil
			}
		}

	}
END0:
	// 2. Regular Index Check
	{
		return builder.applyIndicesForFiltersRegularIndexAtPhase(nodeID, node, colRefCnt, idxColMap, lateBaseStatsFinalized)
	}
}

func getColSeqFromColDef(tblCol *plan.ColDef) string {
	return fmt.Sprintf("%d", tblCol.GetSeqnum())
}

type fullTextIndexPath struct {
	sortNode   *plan.Node
	aggNode    *plan.Node
	havingNode *plan.Node // FILTER carrying HAVING between the project and the agg, if any
	scanNode   *plan.Node
}

// resolveFullTextIndexPath finds the fulltext rewrite boundary. Projection
// rewrites retain their direct SCAN and SORT -> SCAN shapes. Aggregate rewrites
// locate the semantic AGG -> SCAN boundary through a single-input ancestor
// chain, so operators above that boundary do not affect index eligibility.
func (builder *QueryBuilder) resolveFullTextIndexPath(projNode *plan.Node) *fullTextIndexPath {
	if scanNode := builder.resolveScanNodeFromProject(projNode, 1); scanNode != nil {
		return &fullTextIndexPath{scanNode: scanNode}
	}

	if sortNode := builder.resolveSortNode(projNode, 1); sortNode != nil {
		if scanNode := builder.resolveScanNodeWithIndex(sortNode, 1); scanNode != nil {
			return &fullTextIndexPath{sortNode: sortNode, scanNode: scanNode}
		}
	}

	var havingNode *plan.Node
	for node := projNode; node != nil && len(node.Children) == 1; node = builder.qry.Nodes[node.Children[0]] {
		if node.NodeType == plan.Node_FILTER {
			// The HAVING clause sits in a FILTER between the project and the agg
			// (appendAggNode). Its predicates are what can make an aggregate MATCH a driver.
			havingNode = node
			continue
		}
		// A cardinality/order/position-sensitive operator between a collected FILTER and the AGG
		// means that FILTER runs AFTER the barrier and is NOT this AGG's HAVING. Driving the index
		// below the AGG drops each group's non-matching rows before the barrier, which would
		// silently change a window function's row numbers, a FILL, a PARTITION, or which rows a
		// LIMIT keeps. Discard any FILTER collected above such a barrier (#29065).
		if isFullTextAggHavingBarrier(node) {
			havingNode = nil
		}
		if node.NodeType != plan.Node_AGG {
			continue
		}
		if scanNode := builder.resolveScanNodeWithIndex(node, 1); scanNode != nil {
			return &fullTextIndexPath{aggNode: node, havingNode: havingNode, scanNode: scanNode}
		}
	}
	return nil
}

// isFullTextAggHavingBarrier reports whether a single-input node between the projection and the AGG
// is cardinality/order/position-sensitive, so a FILTER sitting ABOVE it cannot be treated as the
// AGG's HAVING for fulltext-index driving. Driving drops each group's non-matching rows before this
// node, which would silently change a window function's output, a FILL, a PARTITION, or which rows a
// LIMIT keeps.
func isFullTextAggHavingBarrier(node *plan.Node) bool {
	switch node.NodeType {
	case plan.Node_WINDOW, plan.Node_TIME_WINDOW, plan.Node_FILL, plan.Node_PARTITION:
		return true
	}
	// LIMIT and OFFSET both change which rows survive: a FILTER above either cannot be
	// treated as the AGG's HAVING, because driving the index below drops each group's
	// non-matching rows before the paginating node keeps/skips rows.
	return node.Limit != nil || node.Offset != nil
}

func (builder *QueryBuilder) applyIndicesForProject(nodeID int32, projNode *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyIndicesForProjectWithOrder(nodeID, projNode, colRefCnt, idxColMap, false)
}

func (builder *QueryBuilder) applyIndicesForProjectWithOrder(nodeID int32, projNode *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, orderOverwritten bool) (int32, error) {
	defer builder.clearProjectGuard(projNode.NodeId)
	// FullText
	{
		// Rewrites either a direct projection path or the aggregate input/scan
		// boundary found through its single-input ancestors.
		path := builder.resolveFullTextIndexPath(projNode)
		// Turn json_extract comparisons on this scan into index probes BEFORE the
		// MATCH filters are collected below, so a probe is picked up by the very
		// same rewrite. Runs after scan-level index application, so adding a
		// fulltext filter here cannot suppress a master/regular index.
		if path != nil {
			builder.addJSONFulltextProbes(path.scanNode)
		}
		if path != nil && path.aggNode != nil {
			// agg node and scan node present
			// get the list of filter that is fulltext_match func
			filterids, filterFTIdxs := builder.getFullTextMatchFiltersFromScanNode(path.scanNode)

			// a MATCH wrapped in a larger expression drives the aggregate rewrite too:
			// `select count(*) from t where match(...) > 0.5` has no bare match at all.
			wrappedFTExprs, wrappedFTIdxs := builder.getWrappedFullTextMatches(
				path.aggNode, path.scanNode, filterids, nil)

			// #29065: a grouped query whose only MATCH is an aggregate -- `MAX(match) AS score ...
			// HAVING score > 0` / `HAVING MAX(match) > 0` -- has no scan-level driver, so the
			// aggregate MATCH proven present by the membership-implying HAVING must drive the index.
			var havingPreds []*plan.Expr
			if path.havingNode != nil {
				havingPreds = append(havingPreds, path.havingNode.FilterList...)
			}
			havingPreds = append(havingPreds, path.aggNode.FilterList...)
			aggExprs, aggFTIdxs := builder.getFullTextMatchFromAggHaving(
				havingPreds, path.aggNode, path.scanNode, fullTextDriverFuncs(path.scanNode, filterids, wrappedFTExprs))
			wrappedFTExprs = append(wrappedFTExprs, aggExprs...)
			wrappedFTIdxs = append(wrappedFTIdxs, aggFTIdxs...)

			// apply the match indices (one unified pass handles a mix of MATCH + BM25)
			if len(filterids) > 0 || len(wrappedFTExprs) > 0 {
				return builder.applyIndicesForAggUsingFullTextIndex(nodeID, projNode, path.aggNode, path.scanNode,
					filterids, filterFTIdxs, wrappedFTExprs, wrappedFTIdxs, colRefCnt, idxColMap)
			}
		} else if path != nil {
			// get the list of project that is fulltext_match func
			projids, projFTIdxs := builder.getFullTextMatchFromProject(projNode, path.scanNode)

			// get the list of filter that is fulltext_match func
			filterids, filterFTIdxs := builder.getFullTextMatchFiltersFromScanNode(path.scanNode)

			// MATCHes nested inside a larger expression drive the rewrite too. Without this a
			// query whose ONLY match is wrapped -- `where match(...) > 0.5`, or a projected
			// `round(match(...),3)` -- never enters the rewrite at all and throws 20105.
			wrappedFTExprs, wrappedFTIdxs := builder.getWrappedFullTextMatches(
				projNode, path.scanNode, filterids, projids)

			// apply the match indices (one unified pass handles a mix of MATCH + BM25)
			if len(filterids) > 0 || len(projids) > 0 || len(wrappedFTExprs) > 0 {
				return builder.applyIndicesForProjectionUsingFullTextIndex(nodeID, projNode, path.sortNode, path.scanNode,
					filterids, filterFTIdxs, projids, projFTIdxs, wrappedFTExprs, wrappedFTIdxs, colRefCnt, idxColMap, orderOverwritten)
			}
		} else {
			// No single scan under this project: a JOIN in between takes the per-child route,
			// which has no project node and so never replaced a MATCH in the select list.
			// The children were rewritten before this node was visited, so resolve against the
			// scans they built.
			//
			// Deliberately does NOT return: this only rewrites expressions in place, it builds
			// no node, so the vector-index section below must still get its turn. Returning
			// here cost a query that both projects a MATCH over a join and orders by a vector
			// distance its vector index, silently falling back to brute force.
			builder.resolveProjectMatchesOverJoin(projNode, builder.resolveSortNode(projNode, 1))
		}
	}

	// 1. Vector Index Check
	// Handle Queries like
	// SELECT id,embedding FROM tbl ORDER BY l2_distance(embedding, "[1,2,3]") LIMIT 10;
	//
	// ANN index rewrites use LIMIT as the candidate-search budget. That is not
	// compatible with SQL_CALC_FOUND_ROWS, which must count the complete exact
	// result before the top-level LIMIT. Keep the exact scan+sort plan instead.
	if !builder.sqlCalcFoundRows {
		if id, applied, err := builder.applyVectorIndexForEquiJoin(nodeID, false); applied || err != nil {
			return id, err
		}
		vecCtx := builder.buildVectorSortContext(projNode)
		if vecCtx == nil {
			vecCtx = builder.buildVectorSortContextThroughJoin(projNode)
		}
		if vecCtx == nil {
			if rewritten, err := builder.applyScalarVectorIndex(nodeID); err != nil || rewritten != nodeID {
				return rewritten, err
			}
		}
		if vecCtx != nil {
			newNodeID, handled, err := builder.applyVectorIndexForSortContext(nodeID, vecCtx, colRefCnt, idxColMap)
			if handled || err != nil {
				return newNodeID, err
			}
		}
	}
	// 2. Regular Index Check
	{
		if ctx := builder.buildRegularIndexTopSortContext(projNode); ctx != nil {
			builder.applyRegularIndexTopSort(ctx)
		}
	}

	return nodeID, nil
}

// applyVectorIndexForSortContext runs the plugin-mediated vector rewrite for an
// already-built context. Shared by both anchors: the PROJECT above a Top-K
// (applyIndicesForProject) and the Top-K SORT itself (applyIndicesForSort), so the two
// entry points cannot drift in which algorithms they dispatch to.
//
// handled=true means the caller must return immediately — either a plugin rewrote the
// tree, or this is a vector shape over a table with no vector index and there is nothing
// further to try.
func (builder *QueryBuilder) applyVectorIndexForSortContext(
	nodeID int32,
	vecCtx *vectorSortContext,
	colRefCnt map[[2]int32]int,
	idxColMap map[[2]int32]*plan.Expr,
) (int32, bool, error) {
	if vecCtx == nil {
		return nodeID, false, nil
	}
	if vecCtx.projNode == nil && idxColMap == nil {
		// A sort-anchored rewrite publishes its column remap through idxColMap — that is
		// the only way ancestors learn the CTE's distance column became the index score.
		// With no map the rewritten tree would keep dangling references to a PROJECT that
		// is no longer in the plan, so decline instead of writing to a nil map (a panic)
		// or dropping the remap (a wrong plan). The planner always supplies one; the
		// plugin-facing ApplyForSortOpts.IdxColMap does not enforce it.
		return nodeID, false, nil
	}
	multiTableIndexes, err := builder.collectVectorIndexes(vecCtx.scanNode)
	if err != nil {
		return nodeID, true, err
	}
	if len(multiTableIndexes) == 0 {
		// Matches the original project-anchored behaviour: a vector Top-K over a
		// table with no vector index is done here, it is not a regular-index shape.
		return nodeID, true, nil
	}
	// Preserve the dependency closure before a plugin is allowed to rewrite
	// away the owning TABLE_SCAN. The final plan shape cannot be used as the
	// source of truth after an index-only rewrite.
	if err := builder.recordPreparedPluginDependencies(vecCtx.scanNode); err != nil {
		return nodeID, true, err
	}

	if err := builder.rejectNullVectorsForIndexes(vecCtx, multiTableIndexes, colRefCnt); err != nil {
		return nodeID, true, err
	}

	multiTableIndexKeys := make([]string, 0, len(multiTableIndexes))
	for key := range multiTableIndexes {
		multiTableIndexKeys = append(multiTableIndexKeys, key)
	}

	// Plugin-mediated dispatch — every plugin-registered vector
	// index exposes Hooks.ApplyForSort, which routes back into the
	// builder's per-algo redirect (plugin_builder.go) and then into
	// the real body in apply_indices_<algo>.go. The pluginless
	// hardcoded switch was the bug surface that let CAGRA / IVF-PQ
	// drift behind HNSW / IVF-FLAT; one loop here keeps the algo
	// set canonical.
	opts := planplugin.ApplyForSortOpts{ColRefCnt: colRefCnt, IdxColMap: idxColMap}
	for _, multiTableIndexKey := range multiTableIndexKeys {
		multiTableIndex := multiTableIndexes[multiTableIndexKey]
		// Defence in depth: collectVectorIndexes already filters
		// via IsVectorIndexAlgo, but the dispatch site re-checks so
		// a future change that loosens collectVectorIndexes can't
		// silently route fulltext (or any other non-vector
		// plugin-registered algo) through the vector ANN rewrite
		// path. indexplugin.Get alone is not sufficient — fulltext
		// is plugin-registered too.
		if !indexplugin.IsVectorIndexAlgo(multiTableIndex.IndexAlgo) ||
			!builder.vectorIndexSupportsContext(vecCtx, multiTableIndex.IndexAlgo) {
			continue
		}
		p, ok := indexplugin.Get(multiTableIndex.IndexAlgo)
		if !ok {
			continue
		}
		vctxExt, mtiExt := toPlanplugin(vecCtx, multiTableIndex)
		newNodeID, applied, err := p.Plan().ApplyForSort(builder, vctxExt, mtiExt, nodeID, opts)
		if err != nil {
			return newNodeID, true, err
		}
		if applied {
			return newNodeID, true, nil
		}
	}

	builder.stabilizeExactVectorSort(vecCtx)
	return nodeID, false, nil
}

// markProjectAnchoredSort records that the PROJECT above this Top-K SORT will anchor the
// vector rewrite, so the SORT-anchored entry point must leave it alone.
func (builder *QueryBuilder) markProjectAnchoredSort(sortID int32) {
	if builder.projectAnchoredSorts == nil {
		builder.projectAnchoredSorts = make(map[int32]struct{})
	}
	builder.projectAnchoredSorts[sortID] = struct{}{}
}

// applyIndicesForSort is the SORT-anchored entry point for the vector rewrite. It fires
// for a Top-K whose parent is not a PROJECT — under an outer ORDER BY (#25967) or as a
// join input (#25974) — shapes the project-anchored path cannot see.
//
// It may return a DIFFERENT node id than it was given: the rewritten subtree replaces the
// Top-K, and applyIndices assigns the result back into the parent's Children. Dropping the
// return value orphans the rewrite.
func (builder *QueryBuilder) applyIndicesForSort(nodeID int32, sortNode *plan.Node,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	if builder.sqlCalcFoundRows {
		// The sort-anchored vector rewrite has the same ANN candidate cap as the
		// project-anchored path. Preserve the complete exact input stream.
		return nodeID, nil
	}
	// A covered fulltext rewrite may be below the explicit SQL score sort.
	// Preserve the original projection tags while checking that complete chain.
	builder.pushCoveredFulltext2ScoreLimitFromSort(sortNode)
	// The non-covered (base-table JOIN) analogue: push the score LIMIT top-k into the
	// fulltext2 search so it emits k rows instead of every match.
	builder.pushJoinFulltext2ScoreLimitFromSort(sortNode)
	if _, ok := builder.projectAnchoredSorts[nodeID]; ok {
		// The PROJECT above will anchor this Top-K with full column information.
		return nodeID, nil
	}
	defer builder.clearProjectGuard(nodeID)
	vecCtx := builder.buildVectorSortContextFromSort(sortNode)
	if vecCtx == nil {
		return nodeID, nil
	}
	newNodeID, _, err := builder.applyVectorIndexForSortContext(nodeID, vecCtx, colRefCnt, idxColMap)
	return newNodeID, err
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
	return idxDef != nil &&
		idxDef.TableExist &&
		catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) &&
		!isSpatialIndexDef(idxDef) &&
		regularIndexPrefixMetadataUsable(idxDef) &&
		!regularIndexHasDeclaredPrefix(idxDef)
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

func indexOrderColumnsMatch(idxDef *plan.IndexDef, scanNode *plan.Node, colPositions []int32) bool {
	if idxDef == nil || scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 || len(colPositions) == 0 {
		return false
	}

	fixedPrefix := 0
	for fixedPrefix < len(idxDef.Parts) && indexPartFixedByEquality(idxDef.Parts[fixedPrefix], scanNode) {
		fixedPrefix++
	}

	nextPart := fixedPrefix
	for _, colPos := range colPositions {
		if colPos < 0 || int(colPos) >= len(scanNode.TableDef.Cols) {
			return false
		}
		colName := scanNode.TableDef.Cols[colPos].Name
		fixedOrderColumn := false
		for i := 0; i < fixedPrefix; i++ {
			if catalog.ResolveAlias(idxDef.Parts[i]) == colName {
				fixedOrderColumn = true
				break
			}
		}
		if fixedOrderColumn {
			continue
		}
		if nextPart >= len(idxDef.Parts) || catalog.ResolveAlias(idxDef.Parts[nextPart]) != colName {
			return false
		}
		nextPart++
	}
	return true
}

func indexPartFixedByEquality(part string, scanNode *plan.Node) bool {
	colPos, ok := scanNode.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
	if !ok {
		return false
	}
	tag := scanNode.BindingTags[0]
	for _, filter := range scanNode.FilterList {
		fn := filter.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 || isJSONNumericComparisonArgs(fn.Args) {
			continue
		}
		leftCol := fn.Args[0].GetCol()
		rightCol := fn.Args[1].GetCol()
		if leftCol != nil && leftCol.RelPos == tag && leftCol.ColPos == colPos && isRuntimeConstExpr(fn.Args[1]) &&
			indexEqualityPinsSingleValue(scanNode.TableDef.Cols[colPos].Typ, fn.Args[1].Typ) {
			return true
		}
		if rightCol != nil && rightCol.RelPos == tag && rightCol.ColPos == colPos && isRuntimeConstExpr(fn.Args[0]) &&
			indexEqualityPinsSingleValue(scanNode.TableDef.Cols[colPos].Typ, fn.Args[0].Typ) {
			return true
		}
	}
	return false
}

func containsVolatileFunction(expr *plan.Expr) bool {
	return containsVolatileFunctionImpl(expr, false)
}

// A volatility policy applies to the whole expression, including the
// arguments of calls admitted as execution-stable.
type volatilityPolicy uint8

const (
	strictVolatility volatilityPolicy = iota
	guardedScalarLift
	rowOrderingLabel
)

func containsVolatileFunctionImpl(expr *plan.Expr, allowCandidateAccessIntegerPolicy bool) bool {
	if allowCandidateAccessIntegerPolicy {
		return containsVolatileFunctionAllowing(expr, guardedScalarLift)
	}
	return containsVolatileFunctionAllowing(expr, strictVolatility)
}

func containsVolatileFunctionAllowing(expr *plan.Expr, policy volatilityPolicy) bool {
	if expr == nil {
		return true
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Sub, *plan.Expr_Dependent:
		return true
	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil {
			return true
		}
		overloadID := exprImpl.F.Func.Obj & function.DistinctMask
		overload, ok := function.GetFunctionByIdWithoutError(overloadID)
		stablePolicy := false
		if ok && policy == guardedScalarLift && isTemporalIntegerPolicyCast(expr) {
			unstable, known := function.GetFunctionValueUnstableByID(overloadID)
			stablePolicy = known && !unstable && !overload.HasRowScopedDiagnostics() && !overload.IsRealTimeRelated()
		} else if ok && (policy == guardedScalarLift || policy == rowOrderingLabel) && validMySQLSpecialDisplayCall(exprImpl.F) {
			// The ENUM/SET label display of an operand under its own
			// declaration maps every ordinal the type admits to its label,
			// with no session input, clock or diagnostic (#35440). Its legacy
			// real-time flag keeps folding and cross-execution reuse off;
			// both rewrites operate within one execution.
			unstable, known := function.GetFunctionValueUnstableByID(overloadID)
			stablePolicy = known && !unstable && !overload.HasRowScopedDiagnostics()
		}
		if !ok || (overload.CannotFold() && !stablePolicy) || function.IsTemporalTextDiagnosticCall(expr) {
			return true
		}
		// Some external calls (e.g. llm_chat) have no volatility flag.
		// Require positive proof for every other call in a newly admitted row.
		if policy == rowOrderingLabel && !stablePolicy && !isProvenPureScalarFunction(exprImpl.F) {
			return true
		}
		for _, arg := range exprImpl.F.Args {
			if containsVolatileFunctionAllowing(arg, policy) {
				return true
			}
		}
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return true
		}
		for _, item := range exprImpl.List.List {
			if containsVolatileFunctionAllowing(item, policy) {
				return true
			}
		}
	case *plan.Expr_W:
		window := exprImpl.W
		if window == nil || containsVolatileFunctionAllowing(window.WindowFunc, policy) {
			return true
		}
		for _, expr := range window.PartitionBy {
			if containsVolatileFunctionAllowing(expr, policy) {
				return true
			}
		}
		for _, orderBy := range window.OrderBy {
			if containsVolatileFunctionAllowing(orderBy.GetExpr(), policy) {
				return true
			}
		}
		for _, bound := range []*plan.FrameBound{window.GetFrame().GetStart(), window.GetFrame().GetEnd()} {
			if value := bound.GetVal(); value != nil && containsVolatileFunctionAllowing(value, policy) {
				return true
			}
		}
	}

	return false
}

// ContainsVolatileFunction reports whether an expression can produce a new
// value or diagnostics on repeated evaluation. Storage-side filtering uses it to keep such
// predicates at the row-level execution boundary.
func ContainsVolatileFunction(expr *plan.Expr) bool {
	return containsVolatileFunction(expr)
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
		if len(builder.indexHintsByScan) != 0 && len(node.OrderBy) > 0 {
			columns := make([]*plan.Expr, len(node.OrderBy))
			flag := node.OrderBy[0].Flag
			sameDirection := true
			for i, orderBy := range node.OrderBy {
				columns[i] = DeepCopyExpr(orderBy.Expr)
				sameDirection = sameDirection && orderBy.Flag == flag
			}
			if sameDirection {
				localRequirements = append(slices.Clone(requirements), forceIndexRequirement{
					scope: forceIndexForOrder, columns: columns, orderFlag: flag,
					block: nodeBlock,
				})
			}
		}
	case plan.Node_AGG:
		if len(builder.indexHintsByScan) != 0 && len(node.GroupBy) > 0 {
			columns := make([]*plan.Expr, len(node.GroupBy))
			for i, groupBy := range node.GroupBy {
				columns[i] = DeepCopyExpr(groupBy)
			}
			localRequirements = append(slices.Clone(requirements), forceIndexRequirement{
				scope: forceIndexForGroup, columns: columns, block: nodeBlock,
			})
		}
	}

	key := forceIndexMemoKey{nodeID: nodeID, requirement: forceIndexRequirementKey(localRequirements)}
	if rewritten, ok := memo[key]; ok {
		return rewritten, nil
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
		rewritten, err := builder.applyForceIndexHintToScan(node, localRequirements, colRefCnt, idxColMap)
		if err == nil {
			memo[key] = rewritten
		}
		return rewritten, err
	}

	childRequirements := localRequirements
	if node.NodeType == plan.Node_PROJECT {
		childRequirements = translateForceIndexRequirementsThroughProject(node, localRequirements)
	}
	for i, childID := range node.Children {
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

func hasCompositeUniqueKeySetCandidate(indexes []*IndexDef, node *plan.Node) bool {
	budget := newIndexKeySetWorkBudget()
	for _, idxDef := range indexes {
		if !usableRegularHintIndex(idxDef) {
			continue
		}
		if _, ok := completeUniqueKeySetFilters(idxDef, node, budget); ok {
			return true
		}
	}
	return false
}

// Filter selection can choose any hinted regular index, including through the
// complete-equality fallback. Do not expose that phase to truncated keys.
func regularIndexesHaveFullValueParts(indexes []*IndexDef) bool {
	for _, idxDef := range indexes {
		if idxDef == nil || !idxDef.TableExist || !catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) {
			continue
		}
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		if err != nil || len(prefixLengths) > 0 {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) applyForceIndexHintToScan(scanNode *plan.Node, requirements []forceIndexRequirement, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	if scanNode == nil {
		return -1, nil
	}
	if scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 || scanNode.IndexScanInfo.IsIndexScan {
		return scanNode.NodeId, nil
	}
	// A vector row fetch reads the candidate rows by key; index hints apply to the
	// query's other scans of the table.
	if builder.isScanProtected(scanNode.NodeId) || builder.isVectorRowFetchScan(scanNode.NodeId) {
		return scanNode.NodeId, nil
	}
	hintSet := builder.indexHintsByScan[scanNode.NodeId]
	if hintSet == nil {
		return scanNode.NodeId, nil
	}
	for _, requirement := range requirements {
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
		if _, forcePrimary := scope.force[strings.ToLower(PrimaryKeyName)]; forcePrimary &&
			(!hintSet.join.forceSpecified || indexAllowedByHintScope(PrimaryKeyName, hintSet.join)) {
			builder.protectedScans[scanNode.NodeId]++
			return scanNode.NodeId, nil
		}
		indexes := filterIndexesByHintScope(scanNode.TableDef.Indexes, scope)
		for _, idxDef := range indexes {
			if !usableRegularHintIndex(idxDef) || indexUnsafeForRead(idxDef, scanNode.TableDef) ||
				(hintSet.join.forceSpecified && !indexAllowedByHintScope(idxDef.IndexName, hintSet.join)) {
				continue
			}
			columnsMatch := indexLeadingColumnsMatch(idxDef, scanNode.TableDef, colPositions)
			if requirement.scope == forceIndexForOrder {
				columnsMatch = indexOrderColumnsMatch(idxDef, scanNode, colPositions)
			}
			if !columnsMatch {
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
			if requirement.scope == forceIndexForOrder && encodedOrderMatchesSQLOrder(requirement.columns...) {
				idxNode := builder.qry.Nodes[idxNodeID]
				idxNode.OrderBy = []*plan.OrderBySpec{{
					Expr: GetColExpr(idxNode.TableDef.Cols[0].Typ, idxNode.BindingTags[0], 0),
					Flag: requirement.orderFlag,
				}}
			}
			return accessNodeID, nil
		}
		if hintSet.scan.forceSpecified {
			filterIndexes := builder.filterRegularIndexesByScanHints(scanNode, scanNode.TableDef.Indexes)
			if hasCompositeUniqueKeySetCandidate(filterIndexes, scanNode) {
				if regularIndexesHaveFullValueParts(filterIndexes) {
					// Let ordinary filter selection construct the bounded lookup. Publishing
					// the generic hinted fallback here would hide its exact key set.
					return scanNode.NodeId, nil
				}
				// A mixed full-value/prefix hint set must retain base access: the
				// ordinary phase can otherwise select a truncated equality probe.
				builder.protectedScans[scanNode.NodeId]++
				return scanNode.NodeId, nil
			}
		}
		if hintSet.join.forceSpecified {
			return builder.applyForcedHintAccessToScan(scanNode, hintSet.join, colRefCnt, idxColMap)
		}
		if requirement.scope == forceIndexForOrder && hintSet.scan.forceSpecified {
			// An unscoped FORCE INDEX constrains access as well as ordering. If the
			// named index cannot provide this ORDER BY, retain the forced access and
			// let the Sort enforce ordering. An explicit FORCE INDEX FOR ORDER BY has
			// no scan-scope fallback and therefore leaves base access unchanged.
			return builder.applyForcedHintAccessToScan(scanNode, hintSet.scan, colRefCnt, idxColMap)
		}
		// A FORCE hint that cannot provide the requested ordering/grouping still
		// excludes other secondary indexes from replacing the base scan.
		builder.protectedScans[scanNode.NodeId]++
		return scanNode.NodeId, nil
	}
	return scanNode.NodeId, nil
}

// applyForcedHintAccessToScan resolves a forced access scope before a covering
// access publishes hidden-column replacements to its ancestors. JOIN access
// has the same precedence that applyIndicesForJoins historically enforced, but
// choosing it here keeps the replacement atomic.
func (builder *QueryBuilder) applyForcedHintAccessToScan(scanNode *plan.Node, scope indexHintScopeSet,
	colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	if indexAllowedByHintScope(PrimaryKeyName, scope) {
		builder.protectedScans[scanNode.NodeId]++
		return scanNode.NodeId, nil
	}
	for _, idxDef := range filterIndexesByHintScope(scanNode.TableDef.Indexes, scope) {
		if !usableRegularHintIndex(idxDef) || indexUnsafeForRead(idxDef, scanNode.TableDef) {
			continue
		}
		accessNodeID, _, err := builder.tryHintedIndexAccess(idxDef, scanNode, colRefCnt, idxColMap)
		if err != nil {
			return -1, err
		}
		if accessNodeID == -1 {
			continue
		}
		builder.protectedScans[scanNode.NodeId]++
		return accessNodeID, nil
	}
	builder.protectedScans[scanNode.NodeId]++
	return scanNode.NodeId, nil
}

func (builder *QueryBuilder) tryHintedIndexAccess(idxDef *plan.IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, int32, error) {
	// The current index-table reader still probes serialized Unicode keys as
	// raw bytes. Do not turn an explicit hint into a wrong-result plan while
	// the physical probe path is being kept separate from generic SERIAL.
	if node != nil && indexUnsafeForRead(idxDef, node.TableDef) {
		return -1, -1, nil
	}
	idxNodeID, err := builder.tryCoveringIndexAccess(idxDef, node, colRefCnt, idxColMap)
	if err != nil {
		return -1, -1, err
	}
	if idxNodeID != -1 {
		return idxNodeID, idxNodeID, nil
	}
	return builder.buildHintedIndexBackfillJoin(idxDef, node)
}

func (builder *QueryBuilder) tryCoveringIndexAccess(idxDef *plan.IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	// Reuse the filter planner's packed range when changing its evaluation
	// domain is safe. Otherwise retain the logical predicates on the covering scan.
	if usableRegularHintIndex(idxDef) && node != nil && len(node.FilterList) != 0 && node.Stats != nil && node.TableDef != nil &&
		hintedIndexContainsQualifyingRows(idxDef, node) && regularIndexFiltersHaveStableEvaluation(node) {
		costCtx := builder.newEncodedRegularIndexCostContext(node, colRefCnt)
		if match, _ := builder.matchRegularIndexOnlyScan(idxDef, node, costCtx); match != nil && match.filterType != EqualIndexCondition {
			scanSnapshot := node.ScanSnapshot
			if scanSnapshot == nil {
				scanSnapshot = &Snapshot{}
			}
			idxNodeID, err := builder.applyRegularIndexOnlyScan(idxDef, node, idxColMap, scanSnapshot, match)
			if err != nil {
				return -1, err
			}
			if idxNodeID != -1 {
				return idxNodeID, nil
			}
		}
	}
	return builder.tryHintedCoveringIndexScan(idxDef, node, colRefCnt, idxColMap)
}

func (builder *QueryBuilder) buildHintedIndexBackfillJoin(idxDef *plan.IndexDef, node *plan.Node) (int32, int32, error) {
	if !usableRegularHintIndex(idxDef) || node == nil || node.TableDef == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 || !hintedIndexContainsQualifyingRows(idxDef, node) {
		return -1, -1, nil
	}
	if indexUnsafeForRead(idxDef, node.TableDef) {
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
	idxObjRef, idxTableDef, err := builder.resolveRegularScanIndex(node, idxDef, snapshot)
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
	}, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxNodeID, node.NodeId)
	forceScanNodeStatsTP(idxNodeID, builder)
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

func (builder *QueryBuilder) tryHintedCoveringIndexScan(idxDef *plan.IndexDef, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	if !usableRegularHintIndex(idxDef) || node == nil || node.TableDef == nil || len(node.BindingTags) == 0 || !hintedIndexContainsQualifyingRows(idxDef, node) {
		return -1, nil
	}
	// Serialized secondary-index keys contain UCA weights for native Unicode
	// collations. serial_extract cannot reconstruct the original text, so an
	// index-only/covering plan must keep the base-table row as the value source.
	if indexUnsafeForRead(idxDef, node.TableDef) {
		return -1, nil
	}
	if !indexCoversScan(idxDef, node, colRefCnt) {
		return -1, nil
	}

	snapshot := node.ScanSnapshot
	if snapshot == nil {
		snapshot = &Snapshot{}
	}
	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, err := builder.resolveRegularScanIndex(node, idxDef, snapshot)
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
	hiddenKey := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	colMap, ok, err := buildRegularIndexColumnMap(builder.GetContext(), node, idxDef, idxTableDef, hiddenKey, idxTag)
	if err != nil || !ok {
		return -1, err
	}
	if idxDef.Unique {
		pkIdx := node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
		colMap[[2]int32{node.BindingTags[0], pkIdx}] = GetColExpr(idxTableDef.Cols[1].Typ, idxTag, 1)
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
	scan := makeRegularIndexOnlyScan(node, idxDef, &plan.Node{
		NodeType: plan.Node_TABLE_SCAN, TableDef: idxTableDef, ObjRef: idxObjRef, BindingTags: []int32{idxTag},
		FilterList: newFilters, Limit: node.Limit, Offset: node.Offset, ScanSnapshot: node.ScanSnapshot,
	})
	return builder.appendRegularIndexOnlyScan(node, scan), nil
}

// indexUsesUnicodeCollation reports whether an index part is stored in the
// opaque native-collation comparison-key domain. Such a key is suitable for
// lookup, but not for projecting an original value or evaluating a residual
// predicate through serial_extract.
func indexUsesUnicodeCollation(idxDef *IndexDef, tableDef *TableDef) bool {
	if idxDef == nil || tableDef == nil {
		return false
	}
	for partPos := range idxDef.Parts {
		if indexPartUsesUnicodeCollation(idxDef, tableDef, partPos) {
			return true
		}
	}
	return false
}

func indexPartUsesUnicodeCollation(idxDef *IndexDef, tableDef *TableDef, partPos int) bool {
	if idxDef == nil || tableDef == nil || partPos < 0 || partPos >= len(idxDef.Parts) {
		return false
	}
	part := idxDef.Parts[partPos]
	colPos, ok := tableDef.Name2ColIndex[catalog.ResolveAlias(part)]
	if !ok || colPos < 0 || int(colPos) >= len(tableDef.Cols) {
		return false
	}
	return types.IsUnicodeCollation(uint8(tableDef.Cols[colPos].Typ.Charset))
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

// Only the physical sort key can cap a sorted block. Unfiltered base and
// covering scans admit every visible row. A filtered composite PK additionally
// admits literal reader bounds; a later residual could otherwise under-fill Top.
func canPushPrimaryKeyOrderedLimit(scanNode *plan.Node, orderByCol *plan.ColRef) bool {
	if scanNode == nil || scanNode.TableDef == nil || !hasOrderedPrimaryKey(scanNode.TableDef) ||
		orderByCol == nil || len(scanNode.BindingTags) == 0 || scanNode.Limit != nil || scanNode.Offset != nil ||
		scanNode.SampleFunc != nil || len(scanNode.RuntimeFilterProbeList) != 0 {
		return false
	}
	name := scanNode.TableDef.Pkey.PkeyColName
	pkPos, ok := scanNode.TableDef.Name2ColIndex[name]
	if !ok || orderByCol.RelPos != scanNode.BindingTags[0] || orderByCol.ColPos != pkPos ||
		pkPos < 0 || int(pkPos) >= len(scanNode.TableDef.Cols) {
		return false
	}
	if len(scanNode.FilterList) == 0 {
		return true
	}
	if scanNode.IndexScanInfo.IsIndexScan {
		// One complete reader range on the packed PK. A second SQL predicate
		// can reject range hits after the read, even when it uses the same key.
		if name != catalog.IndexTableIndexColName || len(scanNode.FilterList) != 1 {
			return false
		}
		fn := scanNode.FilterList[0].GetF()
		if fn == nil || fn.Func == nil || !(fn.Func.ObjName == "prefix_between" && len(fn.Args) == 3 || fn.Func.ObjName == "prefix_in_range" && len(fn.Args) == 4) {
			return false
		}
		col := fn.Args[0].GetCol()
		if col == nil || col.RelPos != orderByCol.RelPos || col.ColPos != pkPos {
			return false
		}
		for _, arg := range fn.Args[1:] {
			if !isRuntimeConstExpr(arg) || !regularIndexFixedInputs(arg) {
				return false
			}
		}
		return true
	}
	if name != catalog.CPrimaryKeyColName {
		return false
	}
	pkType := scanNode.TableDef.Cols[pkPos].Typ
	for _, filter := range scanNode.FilterList {
		fn := filter.GetF()
		filterCol, _ := classifyRangeBound(fn)
		bound := rangeFilterConstValue(fn)
		literalBound := false
		if bound != nil {
			_, _, literalBound = unwrapConstLiteral(bound)
		}
		if filterCol == nil || bound == nil || !literalBound ||
			filterCol.RelPos != orderByCol.RelPos || filterCol.ColPos != pkPos ||
			!regularIndexCursorTypeMatches(bound.Typ, pkType) {
			return false
		}
	}
	return true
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
// replace the logical sort or drive early truncation. Case-insensitive
// collations compare folded collation weights, while serialized hidden keys
// and block zonemaps keep raw bytes: 'b' sorts before 'C' under
// utf8mb4_general_ci although byte 0x62 > 0x43, so the physical order cannot
// replace the logical sort or drive byte-threshold pruning there either.
func encodedOrderMatchesSQLOrder(orderExprs ...*plan.Expr) bool {
	for _, expr := range orderExprs {
		if expr == nil {
			return false
		}
		switch types.T(expr.Typ.Id) {
		case types.T_float32, types.T_float64:
			return false
		}
		if types.IsCaseInsensitiveCollation(uint8(expr.Typ.Charset)) {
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
	return serialFn != nil && serialFn.Func.ObjName == indexTableComparisonSerialFunc() && len(serialFn.Args) == numKeyParts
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
	bound, err := BindFuncExprImplByPlanExpr(builder.GetContext(), indexTableComparisonSerialFunc(), boundArgs)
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

	ctx.sortNode.OrderBy[0].Expr = builder.projectIndexSortKey(ctx.sortProjectNode, projectHiddenKeyExpr, hiddenKeyName)

	scanHiddenKeyExpr := GetColExpr(ctx.scanNode.TableDef.Cols[0].Typ, ctx.scanNode.BindingTags[0], 0)
	scanHiddenKeyExpr.GetCol().Name = ctx.scanNode.TableDef.Cols[0].Name
	ctx.scanNode.OrderBy = append(ctx.scanNode.OrderBy, &plan.OrderBySpec{
		Expr: scanHiddenKeyExpr,
		Flag: ctx.sortNode.OrderBy[0].Flag,
	})
	if ctx.sortNode.Offset == nil && ctx.sortNode.RankOption == nil && ctx.pushOrderedLimit {
		builder.applyRegularIndexOrderedLimitParam(ctx.scanNode, ctx.scanNode.OrderBy[len(ctx.scanNode.OrderBy)-1], ctx.sortNode.Limit)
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

func (builder *QueryBuilder) applyRegularIndexOrderedLimitParam(scanNode *plan.Node, orderBy *plan.OrderBySpec, limit *plan.Expr) {
	if builder.sqlCalcFoundRows {
		return
	}
	applyRegularIndexOrderedLimitParam(scanNode, orderBy, limit)
}

func isPositiveLiteralLimit(limit *plan.Expr) bool {
	limitValue, literal := getLiteralUint64(limit)
	return literal && limitValue > 0 && limitValue <= maxVectorIndexTopPushdownLimit
}

// detectFullTextGuard reserves the scan that the fulltext rewrite is going to consume, so
// applyIndicesForFilters leaves it alone instead of turning it into a secondary-index scan
// first.
//
// Its predicate must stay identical to the one applyIndicesForProject rewrites on, wrapped
// MATCHes included. A scan whose only MATCH is wrapped -- a projected `round(match(...),3)`
// -- is just as much a fulltext scan as one with a bare MATCH, but it is invisible to
// getFullTextMatchFromProject. Left out, such a scan goes unprotected: with any ordinary
// index on a filtered column the regular-index rule rewrites it away, and by the time this
// project is visited resolveFullTextIndexPath no longer finds a base scan to serve the
// MATCH from -- so the MATCH survives into the executed plan and throws 20105. The bare
// form of the same query is protected and works, which is what makes the gap easy to miss.
func (builder *QueryBuilder) detectFullTextGuard(projNode *plan.Node) []int32 {
	path := builder.resolveFullTextIndexPath(projNode)
	if path == nil {
		return nil
	}

	if scanHasFullTextBooleanComposition(path.scanNode) {
		return []int32{path.scanNode.NodeId}
	}

	if path.aggNode != nil {
		filterids, _ := builder.getFullTextMatchFiltersFromScanNode(path.scanNode)
		wrappedExprs, _ := builder.getWrappedFullTextMatches(path.aggNode, path.scanNode, filterids, nil)
		if len(filterids) > 0 || len(wrappedExprs) > 0 {
			return []int32{path.scanNode.NodeId}
		}
		return nil
	}

	projids, _ := builder.getFullTextMatchFromProject(projNode, path.scanNode)
	filterids, _ := builder.getFullTextMatchFiltersFromScanNode(path.scanNode)
	wrappedExprs, _ := builder.getWrappedFullTextMatches(projNode, path.scanNode, filterids, projids)
	if len(filterids) > 0 || len(projids) > 0 || len(wrappedExprs) > 0 {
		return []int32{path.scanNode.NodeId}
	}
	return nil
}

func (builder *QueryBuilder) detectVectorGuard(projNode *plan.Node) []int32 {
	vecCtx := builder.buildVectorSortContext(projNode)
	if vecCtx == nil {
		vecCtx = builder.buildVectorSortContextThroughJoin(projNode)
	}
	return builder.detectVectorGuardForContext(vecCtx)
}

// detectVectorGuardFromSort is the SORT-anchored counterpart of detectVectorGuard. A
// Top-K reached only through the sort anchor (outer ORDER BY, join input) still owns its
// TABLE_SCAN and must reserve it: applyIndices is post-order, so without a guard entry
// applyIndicesForFilters rewrites that scan into a secondary-index join first, and by the
// time the sort anchor runs resolveScanNodeWithIndex finds a JOIN instead of a scan and
// the ANN rewrite silently never fires — leaving exactly the full-scan fallback #25967 /
// #25974 are about, for any inner query that also has an indexed filter.
func (builder *QueryBuilder) detectVectorGuardFromSort(sortNode *plan.Node) []int32 {
	return builder.detectVectorGuardForContext(builder.buildVectorSortContextFromSort(sortNode))
}

// vectorIndexSupportsContext reports whether algo may serve vecCtx. A membership join or a
// fulltext MATCH filter on the scan restricts the Top-K to a key set. An algorithm without
// the membership capability (indexplugin.SupportsMembership) only post-filters its
// candidates, which can drop rows of that Top-K, so it leaves such a query to the exact
// sort. An independent MATCH in the projection of the Top-K is served by the fulltext rewrite
// of that projection, which needs the scan directly under it, so no algorithm rewrites the scan.
func (builder *QueryBuilder) vectorIndexSupportsContext(vecCtx *vectorSortContext, algo string) bool {
	if vecCtx == nil || vecCtx.scanNode == nil {
		return true
	}
	var drivers []*plan.Function
	if exprListCallsFullTextMatch(vecCtx.scanNode.FilterList) {
		if scanHasFullTextBooleanComposition(vecCtx.scanNode) {
			return false
		}
		drivers = builder.scanFullTextDrivers(vecCtx.scanNode)
	}
	if builder.projectionHasIndependentFullTextMatch(vecCtx, drivers) {
		return false
	}
	membership := indexplugin.SupportsMembership(algo)
	if len(drivers) > 0 {
		return membership
	}
	return membership || !vecCtx.hasMembership
}

// checkVectorSearchMode rejects an explicit mode=pre, mode=iterative or mode=auto on an
// algorithm with neither the membership nor the index-filter capability, itopk or
// max_itopk above the algorithm's internal top-k limit, and nprobe or max_nprobe on an
// algorithm without the probe knobs capability.
func checkVectorSearchMode(ctx context.Context, vecCtx *vectorSortContext, algo string) error {
	if vecCtx == nil || vecCtx.rankOption == nil {
		return nil
	}
	switch mode := vecCtx.rankOption.Mode; mode {
	case "pre", "iterative", "auto":
		if !indexplugin.SupportsMembership(algo) && !indexplugin.SupportsIndexFilter(algo) {
			return moerr.NewNotSupportedf(ctx, "mode=%s on index type %s", mode, algo)
		}
	case ivfIterativeFilterMode:
		if algo != catalog.MoIndexIvfFlatAlgo.ToString() {
			return moerr.NewNotSupportedf(ctx, "mode=%s on index type %s", mode, algo)
		}
	}
	if err := indexplugin.CheckInternalTopK(ctx, algo, vecCtx.rankOption.Itopk, vecCtx.rankOption.MaxItopk); err != nil {
		return err
	}
	if !indexplugin.SupportsProbeKnobs(algo) {
		if vecCtx.rankOption.Nprobe != 0 {
			return moerr.NewNotSupportedf(ctx, "nprobe on index type %s", algo)
		}
		if vecCtx.rankOption.MaxNprobe != 0 {
			return moerr.NewNotSupportedf(ctx, "max_nprobe on index type %s", algo)
		}
	}
	return nil
}

// setIndexSearchScanKnobs copies the BY RANK options itopk, max_itopk and max_nprobe of
// vecCtx to spec.
func setIndexSearchScanKnobs(spec *plan.IndexSearchScan, vecCtx *vectorSortContext) {
	if spec == nil || vecCtx == nil || vecCtx.rankOption == nil {
		return
	}
	spec.InternalTopk = vecCtx.rankOption.Itopk
	spec.MaxInternalTopk = vecCtx.rankOption.MaxItopk
	spec.MaxNprobe = vecCtx.rankOption.MaxNprobe
}

func tableHasFullTextIndex(tableDef *plan.TableDef) bool {
	if tableDef == nil {
		return false
	}
	for _, idx := range tableDef.Indexes {
		if idx != nil && idx.TableExist &&
			(catalog.IsFullTextIndexAlgo(idx.IndexAlgo) || catalog.IsFullText2IndexAlgo(idx.IndexAlgo)) {
			return true
		}
	}
	return false
}

// scanFullTextDrivers returns the fulltext_match calls in scanNode.FilterList that drive
// fulltext index scans (bare filters and membership-implying wrapped filters).
func (builder *QueryBuilder) scanFullTextDrivers(scanNode *plan.Node) []*plan.Function {
	if scanNode == nil || len(scanNode.FilterList) == 0 || !tableHasFullTextIndex(scanNode.TableDef) {
		return nil
	}
	filterids, _ := builder.getFullTextMatchFiltersFromScanNode(scanNode)
	wrappedExprs, _ := builder.getWrappedFullTextMatches(nil, scanNode, filterids, nil)
	if len(filterids) == 0 && len(wrappedExprs) == 0 {
		return nil
	}
	return fullTextDriverFuncs(scanNode, filterids, wrappedExprs)
}

func (builder *QueryBuilder) fullTextMatchCoveredByDrivers(fn *plan.Function, drivers []*plan.Function) bool {
	for _, driver := range drivers {
		if builder.equalsFullTextMatchFuncSameTable(fn, driver) {
			return true
		}
	}
	return false
}

// projectionHasIndependentFullTextMatch reports whether the project above or below the
// Top-K of vecCtx holds a MATCH on vecCtx's scan that no driver in drivers already serves.
// A covered MATCH can reuse its filter's score after the vector rewrite. An independent one
// needs the fulltext projection rewrite directly above the scan, so the vector rewrite must
// leave the exact plan in place. Passing drivers == nil treats every MATCH served by
// scanNode's fulltext index as independent (for rewrites that wrap scanNode in a projection
// that drops score columns).
func (builder *QueryBuilder) projectionHasIndependentFullTextMatch(
	vecCtx *vectorSortContext,
	drivers []*plan.Function,
) bool {
	if vecCtx == nil || vecCtx.scanNode == nil || !tableHasFullTextIndex(vecCtx.scanNode.TableDef) {
		return false
	}
	scanNode := vecCtx.scanNode
	var childMap map[[2]int32]*plan.Expr
	var matches []*plan.Expr
	for _, proj := range []*plan.Node{vecCtx.projNode, vecCtx.childNode} {
		if proj == nil || proj.NodeType != plan.Node_PROJECT || !exprListCallsFullTextMatch(proj.ProjectList) {
			continue
		}
		matches = matches[:0]
		for _, expr := range proj.ProjectList {
			matches = collectNestedFullTextMatches(expr, matches)
		}
		// Resolve projNode's column references through a detachable childNode so
		// MATCH expressions are inspected in scanNode's binding space, matching
		// vectorRemapForChildProject.
		remap := proj == vecCtx.projNode && vecCtx.childNode != nil
		if remap && childMap == nil {
			childMap = buildIvfChildProjectionMap(vecCtx.childNode)
		}
		for _, match := range matches {
			if remap && len(childMap) > 0 {
				match = replaceColumnsForExpr(DeepCopyExpr(match), childMap)
			}
			fn := match.GetF()
			if builder.findMatchFullTextIndex(fn, scanNode) == nil {
				continue
			}
			if !builder.fullTextMatchCoveredByDrivers(fn, drivers) {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) detectVectorGuardForContext(vecCtx *vectorSortContext) []int32 {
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
		if !indexplugin.IsVectorIndexAlgo(multi.IndexAlgo) || !builder.vectorIndexSupportsContext(vecCtx, multi.IndexAlgo) {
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

func (builder *QueryBuilder) collectVectorIndexes(scanNode *plan.Node) (map[string]*MultiTableIndex, error) {
	multiTableIndexes := make(map[string]*MultiTableIndex)
	if scanNode == nil || scanNode.TableDef == nil {
		return multiTableIndexes, nil
	}

	for _, indexDef := range scanNode.TableDef.Indexes {
		if indexDef != nil && indexplugin.IsVectorIndexAlgo(indexDef.IndexAlgo) {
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

// regularIndexPrefixMetadataUsable validates the relationship between persisted
// prefix metadata and the logical index parts. Optional index access must fail
// closed when older DDL left a stale column-name key behind, or when the
// metadata is malformed; probing with the complete value can otherwise miss a
// physically truncated key.
func regularIndexPrefixMetadataUsable(idxDef *IndexDef) bool {
	if idxDef == nil || len(idxDef.Parts) == 0 {
		return false
	}
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	if err != nil {
		return false
	}
	for prefixPart := range prefixLengths {
		matched := false
		for _, part := range idxDef.Parts {
			if !catalog.IsAlias(part) && prefixPart == part {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func validateRegularIndexPrefixMetadata(idxDef *IndexDef) error {
	if regularIndexPrefixMetadataUsable(idxDef) {
		return nil
	}
	indexName := ""
	if idxDef != nil {
		indexName = idxDef.IndexName
	}
	return moerr.NewInvalidInputNoCtxf(
		"invalid prefix metadata for index %q; rebuild the index before writing to the table",
		indexName,
	)
}

func validateTableRegularIndexPrefixMetadata(tableDef *TableDef) error {
	if tableDef == nil {
		return nil
	}
	for _, idxDef := range tableDef.Indexes {
		if idxDef == nil || !idxDef.TableExist || !catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) {
			continue
		}
		if err := validateRegularIndexPrefixMetadata(idxDef); err != nil {
			return err
		}
	}
	return nil
}

func regularIndexHasDeclaredPrefix(idxDef *IndexDef) bool {
	if idxDef == nil {
		return true
	}
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	return err != nil || len(prefixLengths) > 0
}

func (builder *QueryBuilder) boundedUniqueKeySetWithinScanLimits(node *plan.Node, keySetSize int) bool {
	if node == nil || node.TableDef == nil || node.TableDef.Pkey == nil || keySetSize <= 0 || !hasKnownScanCardinality(node.Stats) {
		return false
	}
	rows := float64(keySetSize)
	selectivity := rows / node.Stats.TableCnt
	if catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) &&
		(selectivity >= InFilterSelectivityLimit/2 || rows >= InFilterCardLimitNonPK) {
		return false
	}
	return selectivity < InFilterSelectivityLimit &&
		rows < float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt))
}

// SelectiveInBackfillOption marks an optional hidden-index scan costed using
// base-table overlap. It carries no value-specific decision across executions.
const SelectiveInBackfillOption = "matrixone:selective_in_backfill"

type regularIndexAccessCandidate struct {
	indexPos           int
	shape              encodedRegularIndexCostShape
	filterType         int
	filterIdx          []int32
	leadingEqual       bool
	residualLeadingPos []int32
	keySetSize         int
	unknownStatsRank   int
	work               float64
	observation        *indexCostObservation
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

func hasOrderedPrimaryKey(table *plan.TableDef) bool {
	return table.ClusterBy == nil && table.Pkey != nil && !catalog.IsFakePkName(table.Pkey.PkeyColName)
}

func (builder *QueryBuilder) applyIndicesForFiltersRegularIndex(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {
	return builder.applyIndicesForFiltersRegularIndexAtPhase(nodeID, node, colRefCnt, idxColMap, false)
}

func (builder *QueryBuilder) applyIndicesForFiltersRegularIndexAtPhase(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr, lateBaseStatsFinalized bool) (int32, error) {
	builder.addFunctionalIndexFilters(node)
	originalFilters := node.FilterList
	// Search prefilters invoke the early planner on copies of the scan.
	// Their access path must not depend on a generated JSON probe.
	_, membership := builder.vectorMembershipScans[nodeID]
	if lateBaseStatsFinalized && !builder.isVectorRowFetchScan(nodeID) && !membership {
		builder.addGeneratedJSONIndexFilters(node)
	}
	if len(node.FilterList) > len(originalFilters) && node.Stats != nil {
		// The generated key is necessary, not independent of the residual.
		// Bound the access estimate without multiplying their selectivities.
		originalStats := node.Stats
		for _, probe := range node.FilterList[len(originalFilters):] {
			if sel := probe.Selectivity; finitePositive(sel) && sel < node.Stats.Selectivity {
				estimate := *node.Stats
				estimate.Selectivity = sel
				estimate.Outcnt = min(estimate.Outcnt, estimate.TableCnt*sel)
				node.Stats = &estimate
			}
		}
		defer func() { node.Stats = originalStats }()
	}
	builder.addUniqueIndexOrRangeFilters(node)
	if len(node.FilterList) != len(originalFilters) {
		// The synthesized predicates are only for index matching. Keep them out of
		// the executable base scan, regardless of which access path wins.
		defer func() { node.FilterList = originalFilters }()
	}
	budget := newIndexKeySetWorkBudget(builder.GetContext())
	budget.proc = builder.compCtx.GetProcess()
	return builder.applyIndicesForFiltersRegularIndexAttempt(nodeID, node, colRefCnt, idxColMap, lateBaseStatsFinalized, budget, nil)
}

// addUniqueIndexOrRangeFilters exposes a union of bounded ranges to the
// regular-index matcher. Keep the SQL predicate as an exact residual: in_range
// is only a candidate-producing predicate, and the original comparisons own
// SQL evaluation (including NULL and conversion behavior).
func (builder *QueryBuilder) addUniqueIndexOrRangeFilters(node *plan.Node) {
	if node == nil || node.TableDef == nil || len(node.TableDef.Indexes) == 0 {
		return
	}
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
		eligible := false
		for _, idx := range node.TableDef.Indexes {
			if idx != nil && idx.Unique && idx.TableExist && len(idx.Parts) == 1 &&
				catalog.ResolveAlias(idx.Parts[0]) == node.TableDef.Cols[col.ColPos].Name {
				eligible = true
				break
			}
		}
		if !eligible {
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
			node.FilterList = append(node.FilterList, candidate)
		}
	}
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

// A declined optional key set consumes its reservation and is retried without
// that index. The shared budget and decline set bound all attempts for one scan.
func (builder *QueryBuilder) applyIndicesForFiltersRegularIndexAttempt(
	nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr,
	lateBaseStatsFinalized bool, keySetBudget *indexKeySetWorkBudget, declinedKeySets map[int]struct{},
) (int32, error) {
	if len(node.FilterList) == 0 || len(node.TableDef.Indexes) == 0 {
		return nodeID, nil
	}

	forceIndex := builder.scanHintsForceIndexes(node)
	pointBlocked := !forceIndex && hasPrimaryKeyEquality(node)
	if pointBlocked && hasOrderedPrimaryKey(node.TableDef) {
		// A real, physically ordered full PK is already a point lookup.
		// Do not build or score partial secondary candidates for a singleton.
		return nodeID, nil
	}

	preferSortedScan := false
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
		if !forceIndex && node.Stats != nil && !IsDefaultStats(node.Stats) && finitePositive(node.Stats.TableCnt) &&
			sqlutil.GetSortOrder(node.TableDef, col.ColPos) == 0 && expr.Selectivity >= 0 && expr.Selectivity <= 0.001 {
			preferSortedScan = true
			break
		}
	}

	indexes := make([]*IndexDef, 0, len(node.TableDef.Indexes))
	spatialIndexes := make([]*IndexDef, 0, len(node.TableDef.Indexes))
	for i := range node.TableDef.Indexes {
		if node.TableDef.Indexes[i] == nil || !node.TableDef.Indexes[i].TableExist || !catalog.IsRegularIndexAlgo(node.TableDef.Indexes[i].IndexAlgo) {
			continue
		}
		if indexUsesVirtualTimestamp(node.TableDef.Indexes[i], node.TableDef) {
			continue
		}
		if isSpatialIndexDef(node.TableDef.Indexes[i]) {
			spatialIndexes = append(spatialIndexes, node.TableDef.Indexes[i])
			continue
		}
		if indexUnsafeForRead(node.TableDef.Indexes[i], node.TableDef) {
			// The physical key is in the tagged UCA domain, while the current
			// regular-index lookup builders still construct raw SERIAL probes.
			// Keep the base scan as the correctness-preserving fallback.
			continue
		}
		if !regularIndexPrefixMetadataUsable(node.TableDef.Indexes[i]) {
			continue
		}
		indexes = append(indexes, node.TableDef.Indexes[i])
	}
	indexes = builder.filterRegularIndexesByScanHints(node, indexes)
	spatialIndexes = builder.filterIndexesByScanHints(node, spatialIndexes)
	if len(indexes) == 0 && len(spatialIndexes) == 0 {
		return nodeID, nil
	}

	scanSnapshot := node.ScanSnapshot
	if scanSnapshot == nil {
		scanSnapshot = &Snapshot{}
	}

	//small table means this table maybe not flushed yet, or it's not worse to go index
	ignoreStats := forceIndex || node.Stats.TableCnt < 50000
	allowOrdinaryBackfill := true
	if !ignoreStats {
		if catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) {
			// for cluster by table, make it less prone to go index
			if node.Stats.Selectivity >= InFilterSelectivityLimit/2 || node.Stats.Outcnt >= InFilterCardLimitNonPK {
				allowOrdinaryBackfill = false
			}
		}
		if node.Stats.Selectivity >= InFilterSelectivityLimit || node.Stats.Outcnt >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)) {
			allowOrdinaryBackfill = false
		}
	}

	costCtx := builder.newEncodedRegularIndexCostContext(node, colRefCnt)
	costCtx.keySetBudget = keySetBudget
	best := regularIndexAccessCandidate{indexPos: -1, work: math.Inf(1)}
	fallback := regularIndexAccessCandidate{indexPos: -1}
	// At most one leading-prefix candidate is evaluated through the deferred path.
	var deferred *regularIndexAccessCandidate
	sawScorable := false
	var sampleGroup [engine.MaxPointSampleCandidates]indexPointAccess
	var sampleCount int
	sampleEligible := node.QueryPublicationRef == 0 && !ignoreStats && !preferSortedScan && !builder.isReusablePlan() && len(spatialIndexes) == 0 &&
		len(indexes) >= 2 && len(indexes) <= len(sampleGroup)
	prefixEvaluationChecked, prefixEvaluationSafe := false, false
	deferPrefixCandidate := func(candidate regularIndexAccessCandidate) {
		if deferred != nil || builder.indexOnlyAccess || ignoreStats || preferSortedScan || !costCtx.valid ||
			candidate.shape != encodedRegularIndexCostBackfill || candidate.filterType != EqualIndexCondition ||
			len(candidate.filterIdx) == 0 || len(node.OrderBy) != 0 || node.Limit != nil || node.Offset != nil || builder.isReusablePlan() {
			return
		}
		if !prefixEvaluationChecked {
			prefixEvaluationSafe = regularIndexFiltersHaveStableEvaluation(node)
			prefixEvaluationChecked = true
		}
		if !prefixEvaluationSafe {
			return
		}
		candidateCopy := candidate
		deferred = &candidateCopy
	}
	consider := func(candidate regularIndexAccessCandidate, affectsFallback bool) (bool, error) {
		if builder.indexOnlyAccess && candidate.shape != encodedRegularIndexCostIndexOnly {
			return true, nil
		}
		prefixCandidate := false
		for _, pos := range candidate.filterIdx {
			if !costCtx.filterFacts[pos].logicalPrefix {
				continue
			}
			prefixCandidate = true
			// New prefix access must preserve the evaluation domain of existing
			// predicates, including throwing bounds and residuals. Prove this
			// once per scan, only when a prefix candidate is actually considered.
			if !prefixEvaluationChecked {
				prefixEvaluationSafe = regularIndexFiltersHaveStableEvaluation(node)
				prefixEvaluationChecked = true
			}
			if !prefixEvaluationSafe {
				return true, nil
			}
			break
		}
		// Small independent scan inputs retain the established access paths. This
		// is a conservative admission budget, not a minimum physical block size.
		if prefixCandidate && !forceIndex && costCtx.valid && costCtx.baseRows <= float64(objectio.BlockMaxRows) {
			return true, nil
		}
		if candidate.shape == encodedRegularIndexCostBackfill && !prefixCandidate && !allowOrdinaryBackfill &&
			(candidate.filterType != KeySetIndexCondition ||
				!builder.boundedUniqueKeySetWithinScanLimits(node, candidate.keySetSize)) {
			deferPrefixCandidate(candidate)
			return true, nil
		}
		idxDef := indexes[candidate.indexPos]
		if !hasKnownScanCardinality(node.Stats) {
			switch {
			case candidate.filterType == EqualIndexCondition && idxDef.Unique && len(candidate.filterIdx) == len(idxDef.Parts):
				candidate.unknownStatsRank = 2
			case candidate.filterType == KeySetIndexCondition:
				candidate.unknownStatsRank = 1
			}
		}
		scoring := costCtx
		var estimate *encodedRegularIndexEstimate
		if access := candidate.observation; access != nil {
			ctx := builder.GetContext()
			if cause := context.Cause(ctx); cause != nil {
				return false, cause
			}
			if !spendIndexCostWork(ctx, &access.budget, len(access.full.Cols)+len(idxDef.Parts)) {
				return false, context.Cause(ctx)
			}
			// The private view shares resettable scratch, never a concurrent scorer.
			view := *costCtx
			view.baseWork = access.baseWork
			scoring = &view
			observed := access.estimate
			observed.fixedWork = 0
			estimate = &observed
			lower, skip, valid := scoring.scoreWithEstimateAndKeySet(idxDef, candidate.filterIdx, candidate.residualLeadingPos, candidate.shape, estimate, candidate.keySetSize)
			if valid && (skip || lower >= access.baseWork || best.indexPos != -1 && lower >= best.work) && len(access.scan.FilterList) == 1 {
				// Reuse the comparison owner's input proof after observation reentry.
				// The generated VARCHAR physical key is valid by construction.
				atom, ok := analyzeIndexComparison(ctx, access.scan.FilterList[0])
				if ok && atom == access.comparison && atom.column.Typ.ValidateCollation() == nil {
					return true, context.Cause(ctx)
				}
			}
			fixed, complete, err := necessaryIndexPredicateWork(ctx, idxDef, access)
			if cause := context.Cause(ctx); cause != nil {
				return false, cause
			}
			if err != nil || !complete {
				return false, err
			}
			estimate.fixedWork = fixed
		}
		work, skip, valid := scoring.scoreWithEstimateAndKeySet(idxDef, candidate.filterIdx, candidate.residualLeadingPos, candidate.shape, estimate, candidate.keySetSize)
		candidate.work = work
		if sampleEligible {
			if !valid || !skip && (candidate.observation != nil || candidate.filterType != EqualIndexCondition ||
				candidate.shape != encodedRegularIndexCostBackfill || idxDef.Unique || sampleCount == len(sampleGroup)) {
				sampleEligible = false
			} else if !skip {
				sampleGroup[sampleCount] = indexPointAccess{candidate.indexPos, candidate.filterIdx}
				sampleCount++
			}
		}
		if candidate.observation != nil {
			if valid && !skip && work < candidate.observation.baseWork && (best.indexPos == -1 || work < best.work) {
				best = candidate
			}
			return true, nil
		}
		if candidate.shape == encodedRegularIndexCostBackfill && !valid && !IsDefaultStats(node.Stats) && costCtx.backfillCapacityExceeded(node.Stats.Outcnt) {
			// Incomparable work cannot erase a known output lower bound.
			sawScorable = sawScorable || affectsFallback
			return true, nil
		}
		if valid && skip {
			sawScorable = sawScorable || affectsFallback
			return true, nil
		}
		// This new range path requires a comparable cost even on small tables.
		// Other access paths retain their established small-table policy.
		if prefixCandidate && !forceIndex {
			sawScorable = sawScorable || affectsFallback
			if !valid || skip || work >= costCtx.baseWork {
				deferPrefixCandidate(candidate)
			}
			if valid && !skip && work < costCtx.baseWork && (best.indexPos == -1 || work < best.work) {
				best = candidate
			}
			return true, nil
		}
		if preferSortedScan {
			// Preserve the sorted-scan shortcut unless a legal point lookup has
			// a known lower cost. Small-table policy alone is not that proof.
			if valid && !skip && work < costCtx.baseWork &&
				(best.indexPos == -1 || work < best.work) {
				best = candidate
			}
			return true, nil
		}
		if ignoreStats {
			// Default statistics cannot rank a bounded key set against a schema-proven
			// singleton by estimated cost. Once either point form is present, retain
			// catalog order within a rank and leave ordinary-only selection unchanged.
			if !hasKnownScanCardinality(node.Stats) && (candidate.unknownStatsRank > 0 || best.unknownStatsRank > 0) {
				if best.indexPos == -1 || candidate.unknownStatsRank > best.unknownStatsRank {
					best = candidate
				}
				return true, nil
			}
			// FORCE and small tables bypass cost rejection because their estimates
			// are not an automatic cross-shape selection oracle. Preserve the
			// established access-shape priority: any covering scan precedes every
			// backfill join, while the score still ranks candidates within one shape.
			if !valid {
				candidate.work = math.Inf(1)
			}
			if best.indexPos == -1 || candidate.shape < best.shape ||
				(candidate.shape == best.shape && candidate.work < best.work) {
				best = candidate
			}
			return true, nil
		}
		if !valid {
			if fallback.indexPos == -1 {
				fallback = candidate
			}
			return true, nil
		}
		sawScorable = sawScorable || affectsFallback
		if skip || (best.indexPos != -1 && work >= best.work) {
			return true, nil
		}
		best = candidate
		return true, nil
	}

	var necessaryIndexes []int
	var comparison indexComparison
	admitNecessary := !forceIndex && !ignoreStats && !preferSortedScan && len(indexes) <= engine.MaxIndexPlanningDefinitions &&
		builder.indexObservationAllowed(nodeID, lateBaseStatsFinalized) && builder.qry.ExecutionDependentAccess
	if admitNecessary {
		var ok bool
		if len(node.FilterList) == 1 {
			comparison, ok = analyzeIndexComparison(builder.GetContext(), node.FilterList[0])
		}
		admitNecessary = ok && comparison.necessaryRangeAllowed(builder.planningInput.intent.TimeZone)
	}
	for idx, idxDef := range indexes {
		if admitNecessary && !indexPlanningDefinitionFits(idxDef) {
			admitNecessary = false
			necessaryIndexes = nil
		}
		if admitNecessary && indexComparisonMatches(node, idxDef, comparison) && costCtx.indexCoversRequiredColumns(idxDef) {
			necessaryIndexes = append(necessaryIndexes, idx)
		}
		_, keySetDeclined := declinedKeySets[idx]
		if !preferSortedScan {
			for alternative, match := range builder.matchRegularIndexOnlyScans(idxDef, node, costCtx, !keySetDeclined) {
				if match == nil {
					continue
				}
				if _, err := consider(regularIndexAccessCandidate{
					indexPos: idx, shape: encodedRegularIndexCostIndexOnly,
					filterType: match.filterType, filterIdx: match.filterIdx,
					leadingEqual: match.leadingEqual, residualLeadingPos: match.residualLeadingPos,
					keySetSize: match.keySetSize,
				}, alternative == 0); err != nil {
					return nodeID, err
				}
			}
		}
		if !pointBlocked {
			if !keySetDeclined {
				if filterIdx, keySetSize := costCtx.matchUniqueKeySet(idxDef); len(filterIdx) > 0 {
					if _, err := consider(regularIndexAccessCandidate{
						indexPos: idx, shape: encodedRegularIndexCostBackfill,
						filterType: KeySetIndexCondition, filterIdx: filterIdx, keySetSize: keySetSize,
					}, true); err != nil {
						return nodeID, err
					}
				}
			}
			if filterIdx := costCtx.matchPointBackfill(idxDef, ignoreStats); len(filterIdx) > 0 {
				if _, err := consider(regularIndexAccessCandidate{
					indexPos: idx, shape: encodedRegularIndexCostBackfill,
					filterType: EqualIndexCondition, filterIdx: filterIdx,
				}, true); err != nil {
					return nodeID, err
				}
			} else if deferredFilterIdx := costCtx.matchDeferredPrefixBackfill(idxDef); len(deferredFilterIdx) > 0 {
				deferPrefixCandidate(regularIndexAccessCandidate{
					indexPos: idx, shape: encodedRegularIndexCostBackfill,
					filterType: EqualIndexCondition, filterIdx: deferredFilterIdx,
				})
			}
		}
		if preferSortedScan || functionalIndexColumn(node.TableDef, idxDef) != nil {
			continue
		}
		matches := costCtx.matchRangeBackfills(idxDef)
		if len(matches[1]) > 0 && costCtx.filterFacts[matches[0][0]].logicalPrefix {
			// Give ordinary access the tie, while either class can win on cost.
			matches[0], matches[1] = matches[1], matches[0]
		}
		for _, filterIdx := range matches {
			if len(filterIdx) == 0 {
				continue
			}
			filterType := NonEqualIndexCondition
			if len(filterIdx) == 2 {
				filterType = RangeIndexCondition
			}
			if _, err := consider(regularIndexAccessCandidate{
				indexPos: idx, shape: encodedRegularIndexCostBackfill,
				filterType: filterType, filterIdx: filterIdx,
			}, true); err != nil {
				return nodeID, err
			}
		}
	}
	if best.indexPos == -1 && !sawScorable {
		best = fallback
	}

	originalBest := best
	if sampleEligible && best.indexPos != -1 && sampleCount > 1 {
		group := sampleGroup[:sampleCount]
		if intervals, ok := builder.observePointIndexMatches(node, indexes, group); ok {
			var work [engine.MaxPointSampleCandidates]indexPointInterval
			for i, access := range group {
				idx := indexes[access.index]
				lower, _, lo := costCtx.scoreWithPointSample(idx, access.filters, nil, encodedRegularIndexCostBackfill, nil, 0, intervals[i].lower)
				upper, _, hi := costCtx.scoreWithPointSample(idx, access.filters, nil, encodedRegularIndexCostBackfill, nil, 0, intervals[i].upper)
				if !lo || !hi {
					sampleEligible = false
					break
				}
				work[i] = indexPointInterval{lower, upper}
			}
			if sampleEligible {
				winner := separatedPointSampleWinner(work[:sampleCount])
				// Sampled candidates keep every residual on the base scan.
				// The sampled key's lower bound also bounds the filter's build rows.
				if winner >= 0 && group[winner].index != best.indexPos &&
					!costCtx.backfillCapacityExceeded(node.Stats.TableCnt*intervals[winner].lower) {
					best.indexPos = group[winner].index
					best.filterIdx = group[winner].filters
				}
			}
		}
		if cause := context.Cause(builder.GetContext()); cause != nil {
			return nodeID, cause
		}
	}

	// Optional observations happen only after ordinary matching has finished.
	// Existing winners and unscorable fallbacks retain priority.
	if best.indexPos == -1 && fallback.indexPos == -1 && len(necessaryIndexes) > 0 {
		access, err := builder.observeIndexCost(nodeID, costCtx)
		if err != nil {
			return nodeID, err
		}
		if access != nil {
			for _, idx := range necessaryIndexes {
				complete, err := consider(regularIndexAccessCandidate{indexPos: idx, shape: encodedRegularIndexCostIndexOnly,
					filterIdx: []int32{0}, residualLeadingPos: []int32{0}, observation: access}, false)
				if err != nil {
					return nodeID, err
				}
				if !complete {
					best = regularIndexAccessCandidate{indexPos: -1, work: math.Inf(1)}
					break
				}
			}
		}
		if cause := context.Cause(builder.GetContext()); cause != nil {
			return nodeID, cause
		}
	}
	retryKeySet := func(failed int) (int32, error) {
		if declinedKeySets == nil {
			declinedKeySets = make(map[int]struct{})
		}
		declinedKeySets[failed] = struct{}{}
		return builder.applyIndicesForFiltersRegularIndexAttempt(
			nodeID, node, colRefCnt, idxColMap, lateBaseStatsFinalized, keySetBudget, declinedKeySets,
		)
	}
	reserveKeySet := func(candidate regularIndexAccessCandidate) *indexKeySetReservation {
		work, ok := keySetBudget.estimate(node.FilterList, candidate.filterIdx)
		if !ok || !keySetBudget.charge(work) {
			return nil
		}
		return &indexKeySetReservation{budget: keySetBudget, work: work}
	}
	if best.indexPos != -1 && best.shape == encodedRegularIndexCostIndexOnly {
		match := &regularIndexOnlyMatch{filterIdx: best.filterIdx, filterType: best.filterType, leadingEqual: best.leadingEqual, keySetSize: best.keySetSize, residualLeadingPos: best.residualLeadingPos, observation: best.observation}
		if best.filterType == KeySetIndexCondition {
			match.keySetReservation = reserveKeySet(best)
			if match.keySetReservation == nil {
				return retryKeySet(best.indexPos)
			}
		}
		if best.observation != nil || !forceIndex && !ignoreStats && !preferSortedScan && builder.indexObservationAllowed(nodeID, lateBaseStatsFinalized) {
			match.cost = costCtx
		}
		ret, err := builder.applyRegularIndexOnlyScan(indexes[best.indexPos], node, idxColMap, scanSnapshot, match)
		if err != nil {
			if best.filterType == KeySetIndexCondition {
				if control := keySetPlanningControlError(builder.GetContext(), err); control != nil {
					return nodeID, control
				}
				return retryKeySet(best.indexPos)
			}
			return nodeID, err
		}
		if ret != -1 {
			return ret, nil
		}
		if best.filterType == KeySetIndexCondition {
			return retryKeySet(best.indexPos)
		}
		return nodeID, nil
	}

	// Preserve the established priority of a covering spatial access over a
	// regular backfill join. Spatial candidates have a different cost domain.
	if !preferSortedScan {
		for i := range spatialIndexes {
			ret := builder.trySpatialIndexOnlyScan(spatialIndexes[i], node, colRefCnt, idxColMap, scanSnapshot)
			if ret != -1 {
				return ret, nil
			}
		}
	}
	if best.indexPos == -1 && deferred != nil {
		idxDef := indexes[deferred.indexPos]
		retID, idxTableNodeID, ok := builder.applyDeferredPrefixIndexJoin(nodeID, node, idxDef, *deferred, scanSnapshot, costCtx)
		if ok {
			builder.applyExtraFiltersOnIndex(idxDef, node, builder.qry.Nodes[idxTableNodeID], deferred.filterIdx)
			return retID, nil
		}
	}
	if best.indexPos != -1 {
		idxDef := indexes[best.indexPos]
		var reservation *indexKeySetReservation
		if best.filterType == KeySetIndexCondition {
			reservation = reserveKeySet(best)
			if reservation == nil {
				return retryKeySet(best.indexPos)
			}
		}
		var retID, idxTableNodeID int32
		if sampleEligible && originalBest.indexPos >= 0 && best.indexPos != originalBest.indexPos {
			retID, idxTableNodeID = builder.applyIndexJoinWithFallback(idxDef, node, best.filterType, best.filterIdx, scanSnapshot, true)
			if idxTableNodeID == -1 {
				best = originalBest
				idxDef = indexes[best.indexPos]
				retID, idxTableNodeID = builder.applyIndexJoin(idxDef, node, best.filterType, best.filterIdx, scanSnapshot)
			}
		} else {
			retID, idxTableNodeID = builder.applyIndexJoin(idxDef, node, best.filterType, best.filterIdx, scanSnapshot, reservation)
		}
		if idxTableNodeID != -1 {
			hidden := builder.qry.Nodes[idxTableNodeID]
			builder.applyExtraFiltersOnIndex(idxDef, node, hidden, best.filterIdx)
			if builder.qry.StmtType == plan.Query_SELECT && !forceIndex && !idxDef.Unique && costCtx.valid && costCtx.pointBackfillRows > costCtx.baseRows &&
				hidden.ExtraOptions == "" && len(hidden.FilterList) == 1 &&
				hidden.FilterList[0].GetF().GetFunc().GetObjName() == "prefix_in" {
				hidden.ExtraOptions = SelectiveInBackfillOption
			}
			return retID, nil
		}
		if best.filterType == KeySetIndexCondition {
			return retryKeySet(best.indexPos)
		}
	}

	if preferSortedScan || builder.indexOnlyAccess {
		return nodeID, nil
	}
	// Spatial backfill keeps its established policy; it is outside the regular
	// index scorer's byte/PK work model.
	if !ignoreStats && (node.Stats.Selectivity >= InFilterSelectivityLimit ||
		node.Stats.Outcnt >= float64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), node.Stats.TableCnt)) ||
		catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) && (node.Stats.Selectivity >= InFilterSelectivityLimit/2 || node.Stats.Outcnt >= InFilterCardLimitNonPK)) {
		return nodeID, nil
	}
	idxToChoose, filterIdx := builder.getIndexForSpatialCond(spatialIndexes, node)
	if idxToChoose != -1 {
		retID, _ := builder.applyIndexJoin(spatialIndexes[idxToChoose], node, SpatialIndexCondition, filterIdx, scanSnapshot)
		return retID, nil
	}

	return builder.applyRegularIndexMerge(node, indexes, colRefCnt, idxColMap, costCtx)
}

func (builder *QueryBuilder) applyExtraFiltersOnIndex(idxDef *IndexDef, node *plan.Node, idxTableNode *plan.Node, filterIdx []int32) {
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	if err != nil {
		// Invalid metadata must not make an optional filter pushdown affect query
		// correctness. The original filters remain on the base-table scan.
		return
	}

	for i := range node.FilterList {
		// if already in filterIdx, continue
		if slices.Contains(filterIdx, int32(i)) {
			continue
		}

		fn := node.FilterList[i].GetF()
		col := regularIndexBackfillResidualColumn(node.FilterList[i])
		if col == nil || col.RelPos != node.BindingTags[0] {
			continue
		}
		colArgIdx := 0
		if fn.Args[0].GetCol() != col {
			colArgIdx = 1
		}
		access := resolveRegularIndexBackfillResidualAccess(idxDef, node.TableDef, col.ColPos, prefixLengths, nil)
		switch access.source {
		case regularIndexResidualIndexKey:
			// A serial_extract of a Unicode index part returns the UCA weight
			// bytes, not the original text. Keep this optional pushdown on the
			// base-table scan and let the normal row comparator evaluate it.
			if indexPartUsesUnicodeCollation(idxDef, node.TableDef, access.position) {
				continue
			}
			idxColExpr := GetColExpr(idxTableNode.TableDef.Cols[0].Typ, idxTableNode.BindingTags[0], 0)
			mappedExpr := idxColExpr
			if indexTableStoresSerializedKey(idxDef) {
				var err error
				mappedExpr, err = MakeSerialExtractExpr(builder.GetContext(), idxColExpr, fn.Args[colArgIdx].Typ, int64(access.position))
				if err != nil {
					// Extra-filter pushdown is optional. The original filter remains on
					// the base table, so skip an unsupported serialized-key mapping.
					continue
				}
			}
			newFilter := DeepCopyExpr(node.FilterList[i])
			newFilter.GetF().Args[colArgIdx] = mappedExpr
			idxTableNode.FilterList = append(idxTableNode.FilterList, newFilter)
		case regularIndexResidualPhysicalPK:
			idxColExpr := GetColExpr(idxTableNode.TableDef.Cols[1].Typ, idxTableNode.BindingTags[0], 1)
			newFilter := DeepCopyExpr(node.FilterList[i])
			newFilter.GetF().Args[colArgIdx] = idxColExpr
			idxTableNode.FilterList = append(idxTableNode.FilterList, newFilter)
		case regularIndexResidualCompoundPK:
			idxColExpr := GetColExpr(idxTableNode.TableDef.Cols[1].Typ, idxTableNode.BindingTags[0], 1)
			deserialExpr, err := MakeSerialExtractExpr(builder.GetContext(), idxColExpr, fn.Args[colArgIdx].Typ, int64(access.position))
			if err != nil {
				continue
			}
			newFilter := DeepCopyExpr(node.FilterList[i])
			newFilter.GetF().Args[colArgIdx] = deserialExpr
			idxTableNode.FilterList = append(idxTableNode.FilterList, newFilter)
		}
	}
}

// regularIndexBoundColumn proves one direct column with scan-invariant bounds.
// Merely finding a column inside arithmetic or a cross-column predicate does
// not establish either block-layout selectivity or a movable index residual.
func regularIndexBoundColumn(fn *plan.Function) *plan.ColRef {
	if fn == nil || fn.Func == nil {
		return nil
	}
	if fn.Func.ObjName == "or" {
		var column *plan.ColRef
		for _, arm := range fn.Args {
			if arm == nil {
				return nil
			}
			col := regularIndexBoundColumn(arm.GetF())
			if col == nil || column != nil && (col.RelPos != column.RelPos || col.ColPos != column.ColPos) {
				return nil
			}
			column = col
		}
		return column
	}
	switch fn.Func.ObjName {
	case "=", "!=", "<>", "<", "<=", ">", ">=", "in", "between", "in_range", "prefix_eq", "like":
		column := indexComparisonColumn(fn)
		if column == nil {
			return nil
		}
		for _, arg := range fn.Args {
			if arg != column && !isRuntimeConstExpr(arg) {
				return nil
			}
		}
		return column.GetCol()

	}
	return nil
}

func regularIndexBackfillResidualColumn(expr *plan.Expr) *plan.ColRef {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || isJSONNumericComparisonArgs(fn.Args) || containsVolatileFunction(expr) || function.ContainsRowScopedConversion(expr) {
		return nil
	}
	if fn.Func.ObjName == "like" {
		return nil // Pattern evaluation can introduce errors on lookup false positives.
	}
	column := indexComparisonColumn(fn)
	if column == nil {
		return nil
	}
	for _, arg := range fn.Args {
		if arg != column && !regularIndexResidualValue(arg) {
			return nil
		}
	}

	// The materializer replaces exactly one argument. OR and unary filters
	// have no direct argument to replace and remain on the base scan.
	return regularIndexBoundColumn(fn)
}

// Runtime-constant is insufficient for optional pushdown: a deterministic call
// can throw on a lookup false positive that the base predicate would reject.
func regularIndexResidualValue(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch value := expr.Expr.(type) {
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_Vec:
		return true
	case *plan.Expr_List:
		for _, item := range value.List.List {
			if !regularIndexResidualValue(item) {
				return false
			}
		}
		return true
	}
	return false
}

func checkIndexFilter(fn *plan.Function) (int, *plan.ColRef) {
	if fn == nil || isJSONNumericComparisonArgs(fn.Args) {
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

	case "prefix_eq":
		if _, _, ok := logicalStringPrefix(fn); ok {
			return NonEqualIndexCondition, fn.Args[0].GetCol()
		}

	case "in", "between":
		col := fn.Args[0].GetCol()
		if col != nil && !isFloatIndexFilterExpr(fn.Args[0]) {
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
			if _, _, prefix := logicalStringPrefix(fn.Args[i].GetF()); prefix {
				return UnsupportedIndexCondition, nil
			}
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

func (builder *QueryBuilder) makeIndexLookupPartExpr(idxDef *IndexDef, partPos int, inputExpr *plan.Expr) (*plan.Expr, error) {
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
	if err != nil {
		return nil, err
	}
	if partPos < 0 || partPos >= len(idxDef.Parts) {
		return nil, moerr.NewInvalidInputNoCtxf("invalid index part position %d", partPos)
	}

	return builder.makeIndexPartExprFromInputExpr(inputExpr, idxDef.Parts[partPos], prefixLengths)
}

// lowerIndexComparisonLeaf lowers one proved component comparison into the
// physical index domain. Callers supply normalized or inverse-range bounds;
// this function neither casts a SQL bound nor grants comparison admission.
func lowerIndexComparisonLeaf(ctx context.Context, column, physical *plan.Expr, name string, values ...*plan.Expr) (*plan.Expr, error) {
	key := column
	if physical != nil {
		key = physical
		switch name {
		case "=":
			name = "prefix_eq"
		case "between":
			name = "prefix_between"
		}
	}
	args := make([]*plan.Expr, 1, len(values)+1)
	args[0] = DeepCopyExpr(key)
	for _, value := range values {
		value = DeepCopyExpr(value)
		if physical != nil {
			var err error
			value, err = BindFuncExprImplByPlanExpr(ctx, indexTableComparisonSerialFunc(), []*plan.Expr{value})
			if err != nil {
				return nil, err
			}
		}
		args = append(args, value)
	}
	return BindFuncExprImplByPlanExpr(ctx, name, args)
}

func (builder *QueryBuilder) replaceEqualCondition(idxDef *IndexDef, filterList []*plan.Expr, filterPos []int32, idxTag int32, idxTableDef *plan.TableDef) (*plan.Expr, error) {
	numParts := len(idxDef.Parts)
	if numParts == 1 { //directly equal
		expr := DeepCopyExpr(filterList[filterPos[0]])
		args := expr.GetF().Args
		args[0].GetCol().RelPos = idxTag
		args[0].GetCol().ColPos = 0
		args[0].GetCol().Name = idxTableDef.Cols[0].Name
		var err error
		args[1], err = builder.makeIndexLookupPartExpr(idxDef, 0, args[1])
		if err != nil {
			return nil, err
		}
		return expr, nil
	}

	// a=1 and b=2, change to prefix_eq
	compositeFilterSel := 1.0
	serialArgs := make([]*plan.Expr, len(filterPos))
	for i := range filterPos {
		filter := filterList[filterPos[i]]
		column := indexComparisonColumn(filter.GetF())
		if column == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing index comparison column")
		}
		filter, err := normalizeSerializedIndexComparison(builder.GetContext(), filter, column.Typ)
		if err != nil {
			return nil, err
		}
		serialArgs[i], err = builder.makeIndexLookupPartExpr(idxDef, i, filter.GetF().Args[1])
		if err != nil {
			return nil, err
		}
		duplicate := false
		for prior := 0; prior < i; prior++ {
			if filterPos[prior] == filterPos[i] {
				duplicate = true
				break
			}
		}
		if !duplicate {
			compositeFilterSel *= filter.Selectivity
		}
	}
	if len(serialArgs) == 1 {
		physical := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
		physical.GetCol().Name = idxTableDef.Cols[0].Name
		result, err := lowerIndexComparisonLeaf(builder.GetContext(), nil, physical, "=", serialArgs[0])
		if err == nil {
			result.Selectivity = compositeFilterSel
		}
		return result, err
	}
	rightArg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), indexTableComparisonSerialFunc(), serialArgs)
	if err != nil {
		return nil, err
	}

	funcName := "="
	if len(filterPos) < numParts {
		funcName = "prefix_eq"
	}
	leadingColExpr := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	leadingColExpr.GetCol().Name = idxTableDef.Cols[0].Name
	expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, []*plan.Expr{leadingColExpr, rightArg})
	if err != nil {
		return nil, err
	}
	expr.Selectivity = compositeFilterSel
	return expr, nil
}

func (builder *QueryBuilder) replaceNonEqualCondition(idxDef *IndexDef, filter *plan.Expr, idxTag int32, idxTableDef *plan.TableDef) (*plan.Expr, error) {
	if filter.GetF().Func.ObjName == "prefix_eq" {
		lowered, ok := stringPrefixRange(builder.GetContext(), filter.GetF())
		if !ok {
			return nil, moerr.NewInternalError(builder.GetContext(), "unsupported string prefix range")
		}
		lowered.Selectivity = filter.Selectivity
		filter = lowered
	}
	numParts := len(idxDef.Parts)
	expr := DeepCopyExpr(filter)
	if numParts > 1 {
		column := indexComparisonColumn(filter.GetF())
		if column != nil {
			var err error
			expr, err = normalizeSerializedIndexComparison(builder.GetContext(), filter, column.Typ)
			if err != nil {
				return nil, err
			}
		}
	}
	fn := expr.GetF()
	if fn.Func.ObjName == "or" {
		for i := range expr.GetF().Args {
			var err error
			expr.GetF().Args[i], err = builder.replaceNonEqualCondition(idxDef, filter.GetF().Args[i], idxTag, idxTableDef)
			if err != nil {
				return nil, err
			}
		}
		return expr, nil
	}
	comparesByteStringColumn := indexFunctionComparesByteStringColumn(fn)

	switch fn.Func.ObjName {
	case ">", ">=", "<", "<=":
		// Canonicalize: ensure column is on the left
		if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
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
	fn.Args[0].GetCol().Name = idxTableDef.Cols[0].Name
	fn.Args[0].Typ = idxTableDef.Cols[0].Typ
	if numParts > 1 {
		serialFunc := indexTableComparisonSerialFunc()
		var err error
		switch fn.Func.ObjName {
		case "between":
			expr, err = lowerIndexComparisonLeaf(builder.GetContext(), nil, fn.Args[0], "between", fn.Args[1], fn.Args[2])
		case "in":
			fn.Args[1], err = BindFuncExprImplByPlanExpr(builder.GetContext(), serialFunc, []*plan.Expr{fn.Args[1]})
			if err != nil {
				return nil, err
			}
			expr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "prefix_in", fn.Args)
		case ">", ">=", "<", "<=":
			expr, err = lowerIndexComparisonLeaf(builder.GetContext(), nil, fn.Args[0], fn.Func.ObjName, fn.Args[1])
		case "in_range":
			fn.Args[1], err = BindFuncExprImplByPlanExpr(builder.GetContext(), serialFunc, []*plan.Expr{fn.Args[1]})
			if err != nil {
				return nil, err
			}
			fn.Args[2], err = BindFuncExprImplByPlanExpr(builder.GetContext(), serialFunc, []*plan.Expr{fn.Args[2]})
			if err != nil {
				return nil, err
			}
			if comparesByteStringColumn {
				// PrefixCompare cannot distinguish an encoded byte string from a
				// longer value for which that encoding is a prefix.  An open lower
				// bound would therefore drop valid longer values.  Widen the index
				// candidate range to a closed lower bound; the original predicate is
				// retained as an exact residual on index-only scans or the base scan.
				fn.Args[3] = closePrefixRangeLowerBound(fn.Args[3])
			}
			expr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "prefix_in_range", fn.Args)
		}
		if err != nil {
			return nil, err
		}
	} else if fn.Func.ObjName == "between" || fn.Func.ObjName == ">" || fn.Func.ObjName == ">=" || fn.Func.ObjName == "<" || fn.Func.ObjName == "<=" {
		var err error
		expr, err = lowerIndexComparisonLeaf(builder.GetContext(), fn.Args[0], nil, fn.Func.ObjName, fn.Args[1:]...)
		if err != nil {
			return nil, err
		}
		expr.Selectivity = filter.Selectivity
	}
	return expr, nil
}

func (builder *QueryBuilder) replaceLeadingFilter(idxDef *IndexDef, filterList []*plan.Expr, leadingPos []int32, leadingEqualCond bool, idxTag int32, idxTableDef *plan.TableDef) (*plan.Expr, error) {
	if !leadingEqualCond { // a IN (1, 2, 3), a BETWEEN 1 AND 2
		return builder.replaceNonEqualCondition(idxDef, filterList[leadingPos[0]], idxTag, idxTableDef)
	}
	return builder.replaceEqualCondition(idxDef, filterList, leadingPos, idxTag, idxTableDef)
}

func indexOnlyResidualLeadingFilterPositions(idxDef *IndexDef, tableDef *plan.TableDef, filterList []*plan.Expr, leadingPos []int32, lookupFilter *plan.Expr) []int32 {
	return indexOnlyResidualLeadingFilterPositionsForPrefix(
		idxDef, tableDef, filterList, leadingPos, indexLookupUsesPrefixComparison(lookupFilter),
	)
}

func indexOnlyResidualLeadingFilterPositionsForPrefix(idxDef *IndexDef, tableDef *plan.TableDef, filterList []*plan.Expr, leadingPos []int32, usesPrefixComparison bool) []int32 {
	return serializedLookupResidualLeadingFilterPositions(tableDef, filterList, leadingPos, usesPrefixComparison,
		indexTableStoresNullComponents(idxDef))
}

// Both regular indexes and compound primary/cluster keys must retain the SQL
// predicate whenever an encoded candidate is not an exact WHERE truth oracle.
func serializedLookupResidualLeadingFilterPositions(tableDef *plan.TableDef, filterList []*plan.Expr, leadingPos []int32, usesPrefixComparison, storesNulls bool) []int32 {
	residualPos := make([]int32, 0, len(leadingPos))
	isRangePair := rangePairFilterPositions(filterList, leadingPos)
	for _, pos := range leadingPos {
		if pos < 0 || int(pos) >= len(filterList) {
			continue
		}
		if logicalPrefixOnTable(filterList[pos].GetF(), tableDef) {
			if !stringPrefixRangeIsExact(filterList[pos].GetF()) {
				residualPos = append(residualPos, pos)
			}
			continue
		}
		// A paired lower bound already excludes stored NULLs.
		if storesNulls && !isRangePair && indexFilterNeedsDecodedNullResidual(filterList[pos]) && !slices.Contains(residualPos, pos) {
			residualPos = append(residualPos, pos)
		}
	}

	if len(leadingPos) == 0 || !usesPrefixComparison {
		return residualPos
	}
	if isRangePair {
		// A serialized range pair is widened for byte-string keys when needed.
		// Keep both SQL bounds as exact rechecks because either encoded endpoint
		// can share a prefix with a distinct stored value.
		for _, pos := range leadingPos {
			if pos >= 0 && int(pos) < len(filterList) &&
				indexFilterUsesPrefixAmbiguousStringColumn(tableDef, filterList[pos]) &&
				!slices.Contains(residualPos, pos) {
				residualPos = append(residualPos, pos)
			}
		}
		return residualPos
	}
	lastPos := leadingPos[len(leadingPos)-1]
	if lastPos < 0 || int(lastPos) >= len(filterList) {
		return residualPos
	}
	if logicalPrefixOnTable(filterList[lastPos].GetF(), tableDef) {
		return residualPos // The logical range was already proved or retained above.
	}
	if !indexFilterUsesPrefixAmbiguousStringColumn(tableDef, filterList[lastPos]) {
		return residualPos
	}
	for _, pos := range residualPos {
		if pos == lastPos {
			return residualPos
		}
	}
	return append(residualPos, lastPos)
}

func rangePairFilterPositions(filterList []*plan.Expr, filterPos []int32) bool {
	if len(filterPos) != 2 {
		return false
	}
	var firstCol, secondCol *plan.ColRef
	var firstLower, secondLower bool
	if filterPos[0] >= 0 && int(filterPos[0]) < len(filterList) {
		firstCol, firstLower = classifyRangeBound(filterList[filterPos[0]].GetF())
	}
	if filterPos[1] >= 0 && int(filterPos[1]) < len(filterList) {
		secondCol, secondLower = classifyRangeBound(filterList[filterPos[1]].GetF())
	}
	return firstCol != nil && secondCol != nil && firstLower != secondLower &&
		firstCol.RelPos == secondCol.RelPos && firstCol.ColPos == secondCol.ColPos
}

// indexOnlyLookupWillUsePrefixComparison predicts the lookup shape before an
// index-table binding tag is allocated. Candidate costing must account for the
// same exact residuals that applyRegularIndexOnlyScan will later materialize.
func indexOnlyLookupWillUsePrefixComparison(idxDef *IndexDef, filterList []*plan.Expr, leadingPos []int32, filterType int, leadingEqual bool) bool {
	if idxDef == nil || len(idxDef.Parts) <= 1 || len(leadingPos) == 0 {
		return false
	}
	if filterType == RangeIndexCondition || filterType == CompositeRangeIndexCondition {
		return true
	}
	if leadingEqual {
		return len(leadingPos) < len(idxDef.Parts)
	}
	pos := leadingPos[0]
	if pos < 0 || int(pos) >= len(filterList) {
		return false
	}
	return indexFilterWillBecomePrefixComparison(filterList[pos])
}

func indexFilterWillBecomePrefixComparison(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "prefix_eq":
		_, _, ok := logicalStringPrefix(fn)
		return ok
	case "between", "in", "in_range":
		return true
	case "or":
		for _, arg := range fn.Args {
			if indexFilterWillBecomePrefixComparison(arg) {
				return true
			}
		}
	}
	return false
}

func indexLookupUsesPrefixComparison(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "prefix_eq", "prefix_in", "prefix_between", "prefix_in_range":
		return true
	}
	for _, arg := range fn.Args {
		if indexLookupUsesPrefixComparison(arg) {
			return true
		}
	}
	return false
}

func indexFilterUsesPrefixAmbiguousStringColumn(tableDef *plan.TableDef, expr *plan.Expr) bool {
	if tableDef == nil || expr == nil {
		return false
	}
	if col := expr.GetCol(); col != nil && col.ColPos >= 0 && int(col.ColPos) < len(tableDef.Cols) {
		colDef := tableDef.Cols[col.ColPos]
		if colDef == nil {
			return false
		}
		oid := types.T(colDef.Typ.Id)
		// MySQL string types use Packer.EncodeStringType.
		// Its 0x00 terminator is also the first byte of an escaped embedded NUL,
		// so an encoded lookup value can prefix a distinct stored encoding.
		return oid.IsMySQLString()
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if indexFilterUsesPrefixAmbiguousStringColumn(tableDef, arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if indexFilterUsesPrefixAmbiguousStringColumn(tableDef, item) {
				return true
			}
		}
	}
	return false
}

func indexFunctionComparesByteStringColumn(fn *plan.Function) bool {
	if fn == nil {
		return false
	}
	for _, arg := range fn.Args {
		if arg.GetCol() == nil {
			continue
		}
		oid := types.T(arg.Typ.Id)
		return oid.IsMySQLString()
	}
	return false
}

func closePrefixRangeLowerBound(flagExpr *plan.Expr) *plan.Expr {
	if flagExpr == nil || flagExpr.GetLit() == nil {
		return flagExpr
	}
	flag := uint8(flagExpr.GetLit().GetU8Val())
	if flag&1 == 0 {
		return flagExpr
	}
	return MakePlan2Uint8ConstExprWithType(flag &^ 1)
}

// indexFilterNeedsDecodedNullResidual reports row-side NULL cases that cannot
// be represented by the encoded access predicate. Comparison operands use the
// NULL-propagating serial function, and prefix_in ignores NULL needles. A
// nullable stored key under a strict upper bound still sorts before a non-NULL
// bound and therefore needs SQL-semantic row evaluation.
func indexFilterNeedsDecodedNullResidual(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case ">", ">=", "<", "<=":
		if len(fn.Args) < 2 {
			return false
		}
		if op := canonicalRangeOp(fn); op != "<" && op != "<=" {
			return false
		}
		if fn.Args[0].GetCol() != nil && isRuntimeConstExpr(fn.Args[1]) {
			return !fn.Args[0].Typ.NotNullable
		}
		return isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil && !fn.Args[1].Typ.NotNullable
	case "or":
		for _, arg := range fn.Args {
			if indexFilterNeedsDecodedNullResidual(arg) {
				return true
			}
		}
	}
	return false
}

const (
	regularIndexPredicateRowWork = 1.0
	regularIndexJoinFixedWork    = 64.0
	regularIndexUnknownRangeSel  = 0.1
	// Byte-equivalent CPU cost for one packed-key encoding/allocation. The
	// descriptor and payload bytes are charged separately per local reader.
	regularIndexKeyEncodingWork = 64.0
)

type encodedIndexFilterFact struct {
	refs               []int32
	directCol          int32
	unknownRangeBounds bool
	logicalPrefix      bool
	prefixKnown        bool
	prefixUpper        float64
}

type encodedRegularIndexCostContext struct {
	builder   *QueryBuilder
	node      *plan.Node
	colRefCnt map[[2]int32]int
	relPos    int32
	valid     bool
	force     bool

	statsTableCnt     float64
	baseRows          float64
	pointBackfillRows float64
	pkProbeRowsPerKey float64
	outputRows        float64
	baseWidth         float64
	outputWidth       float64
	outputCols        int
	baseWork          float64
	baseUpperWork     float64

	columnWidths  []float64
	serialWidths  []float64
	filterFacts   []encodedIndexFilterFact
	filterRefs    []int
	equalFilters  []int32
	firstEquals   []int32
	firstFilters  []int32
	firstPrefixes []int32
	filterTypes   []int
	rangeFilters  [][]int32
	lowerFilters  []int32
	upperFilters  []int32
	requiredCols  []int32

	unknownRangeLowerSelectivities map[int32]float64
	keySetBudget                   *indexKeySetWorkBudget

	leadingFilters []bool
	coveredCols    []bool
	partPositions  []int
	extractRefs    []int
	compoundRefs   []int
	partWidths     []float64
	touchedLeading []int32
	touchedCovered []int32
	touchedParts   []int32
	touchedExtract []int32
}

func regularIndexPartPosition(idxDef *IndexDef, tableDef *plan.TableDef, colPos int32) (int, bool) {
	position := 0
	found := false
	for partPos, part := range idxDef.Parts {
		if pos, ok := tableDef.Name2ColIndex[catalog.ResolveAlias(part)]; ok && pos == colPos {
			position = partPos
			found = true
		}
	}
	return position, found
}

type regularIndexBackfillResidualSource uint8

const (
	regularIndexResidualUnavailable regularIndexBackfillResidualSource = iota
	regularIndexResidualIndexKey
	regularIndexResidualPhysicalPK
	regularIndexResidualCompoundPK
)

type regularIndexBackfillResidualAccess struct {
	source   regularIndexBackfillResidualSource
	position int
}

// resolveRegularIndexBackfillResidualAccess is the single source of truth for
// both materializing an extra predicate on an index table and costing that
// predicate. A residual can read an exact index-key part, the separately stored
// physical primary key, or one component serialized inside a compound primary
// key. Prefix-index parts are deliberately unavailable because they are lossy.
// Valid serialized index keys and compound PKs are VARCHAR, and extraction
// positions are INT64; these are the serial_extract binder preconditions.
// Materialization still fails safely if catalog metadata violates them.
func resolveRegularIndexBackfillResidualAccess(
	idxDef *IndexDef,
	tableDef *plan.TableDef,
	colPos int32,
	prefixLengths map[string]int,
	knownPartPositions []int,
) regularIndexBackfillResidualAccess {
	if idxDef == nil || tableDef == nil || tableDef.Pkey == nil || colPos < 0 {
		return regularIndexBackfillResidualAccess{}
	}
	partPos := -1
	if int(colPos) < len(knownPartPositions) {
		partPos = knownPartPositions[colPos]
	} else if resolvedPos, ok := regularIndexPartPosition(idxDef, tableDef, colPos); ok {
		partPos = resolvedPos
	}
	if partPos >= len(idxDef.Parts) {
		return regularIndexBackfillResidualAccess{}
	}
	if partPos >= 0 {
		partName := catalog.ResolveAlias(idxDef.Parts[partPos])
		if prefixLengths[partName] > 0 {
			return regularIndexBackfillResidualAccess{}
		}
		return regularIndexBackfillResidualAccess{source: regularIndexResidualIndexKey, position: partPos}
	}

	if len(tableDef.Pkey.Names) == 1 {
		if pkPos, ok := tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName]; ok && pkPos == colPos {
			return regularIndexBackfillResidualAccess{source: regularIndexResidualPhysicalPK}
		}
		return regularIndexBackfillResidualAccess{}
	}
	for componentPos, name := range tableDef.Pkey.Names {
		if pkPos, ok := tableDef.Name2ColIndex[name]; ok && pkPos == colPos {
			return regularIndexBackfillResidualAccess{source: regularIndexResidualCompoundPK, position: componentPos}
		}
	}
	return regularIndexBackfillResidualAccess{}
}

type encodedRegularIndexCostShape uint8

const (
	encodedRegularIndexCostIndexOnly encodedRegularIndexCostShape = iota
	encodedRegularIndexCostBackfill
)

func collectEncodedIndexFilterFact(expr *plan.Expr, relPos int32, fact *encodedIndexFilterFact, refs []int) {
	if expr == nil {
		return
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if exprImpl.Col.RelPos == relPos && exprImpl.Col.ColPos >= 0 && int(exprImpl.Col.ColPos) < len(refs) {
			fact.refs = append(fact.refs, exprImpl.Col.ColPos)
			refs[exprImpl.Col.ColPos]++
		}
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			collectEncodedIndexFilterFact(arg, relPos, fact, refs)
		}
	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			collectEncodedIndexFilterFact(arg, relPos, fact, refs)
		}
	case *plan.Expr_W:
		collectEncodedIndexFilterFact(exprImpl.W.WindowFunc, relPos, fact, refs)
		for _, arg := range exprImpl.W.PartitionBy {
			collectEncodedIndexFilterFact(arg, relPos, fact, refs)
		}
		for _, orderBy := range exprImpl.W.OrderBy {
			collectEncodedIndexFilterFact(orderBy.Expr, relPos, fact, refs)
		}
	}
}

func directEncodedIndexFilterCol(expr *plan.Expr, relPos int32, numCols int) int32 {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) < 2 {
		return -1
	}
	col := fn.Args[0].GetCol()
	if col == nil {
		col = fn.Args[1].GetCol()
	}
	if col == nil || col.RelPos != relPos || col.ColPos < 0 || int(col.ColPos) >= numCols {
		return -1
	}
	return col.ColPos
}

func estimatedRegularIndexColumnBytes(col *plan.ColDef, sizeMap map[string]uint64, tableCnt float64) float64 {
	if col == nil {
		return 0
	}
	if tableCnt > 0 {
		if totalBytes := sizeMap[col.Name]; totalBytes > 0 {
			return max(1, float64(totalBytes)/tableCnt)
		}
	}

	oid := types.T(col.Typ.Id)
	width := float64(oid.TypeLen())
	if oid.FixedLength() < 0 && col.Typ.Width > 0 && float64(col.Typ.Width) < width {
		width = float64(col.Typ.Width)
	}
	return max(1, width)
}

func estimatedRegularIndexPartBytes(col *plan.ColDef, sizeMap map[string]uint64, tableCnt float64) float64 {
	if col == nil {
		return 0
	}
	oid := types.T(col.Typ.Id)
	if oid.FixedLength() >= 0 {
		if bound, ok := function.SerialEncodedTypeSizeBound(types.New(oid, col.Typ.Width, col.Typ.Scale)); ok {
			return float64(bound)
		}
	}
	// Variable-size tuple values add the string-type code, bytes code, and
	// terminator. SizeMap supplies the vector footprint as a conservative payload
	// approximation; embedded-zero escapes are intentionally left unknown rather than assuming worst case.
	return estimatedRegularIndexColumnBytes(col, sizeMap, tableCnt) + 3
}

func (builder *QueryBuilder) newEncodedRegularIndexCostContext(
	node *plan.Node,
	colRefCnt map[[2]int32]int,
) *encodedRegularIndexCostContext {
	ctx := &encodedRegularIndexCostContext{builder: builder, node: node, colRefCnt: colRefCnt}
	if node == nil || node.Stats == nil || node.TableDef == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 {
		return ctx
	}

	ctx.relPos = node.BindingTags[0]
	ctx.keySetBudget = newIndexKeySetWorkBudget(builder.GetContext())
	ctx.keySetBudget.proc = builder.compCtx.GetProcess()
	ctx.force = builder.scanHintsForceIndexes(node)
	ctx.statsTableCnt = node.Stats.TableCnt
	var statsInfo *statspb.StatsInfo
	var sizeMap map[string]uint64
	if wrapper := builder.getStatsInfoByTableID(node.TableDef.TblId); wrapper != nil && wrapper.GetStats() != nil {
		statsInfo = wrapper.GetStats()
		if finitePositive(statsInfo.TableCnt) {
			ctx.statsTableCnt = statsInfo.TableCnt
			sizeMap = statsInfo.SizeMap
		}
	}

	numCols := len(node.TableDef.Cols)
	ctx.columnWidths = make([]float64, numCols)
	ctx.serialWidths = make([]float64, numCols)
	ctx.filterFacts = make([]encodedIndexFilterFact, len(node.FilterList))
	ctx.filterRefs = make([]int, numCols)
	ctx.equalFilters = make([]int32, numCols)
	ctx.firstEquals = make([]int32, numCols)
	ctx.firstFilters = make([]int32, numCols)
	ctx.firstPrefixes = make([]int32, numCols)
	ctx.filterTypes = make([]int, len(node.FilterList))
	ctx.rangeFilters = make([][]int32, numCols)
	ctx.lowerFilters = make([]int32, numCols)
	ctx.upperFilters = make([]int32, numCols)
	ctx.leadingFilters = make([]bool, len(node.FilterList))
	ctx.coveredCols = make([]bool, numCols)
	ctx.partPositions = make([]int, numCols)
	ctx.extractRefs = make([]int, numCols)
	ctx.compoundRefs = make([]int, numCols)
	for colPos := 0; colPos < numCols; colPos++ {
		ctx.equalFilters[colPos] = -1
		ctx.firstEquals[colPos] = -1
		ctx.firstFilters[colPos] = -1
		ctx.firstPrefixes[colPos] = -1
		ctx.lowerFilters[colPos] = -1
		ctx.upperFilters[colPos] = -1
		ctx.partPositions[colPos] = -1
		col := node.TableDef.Cols[colPos]
		ctx.columnWidths[colPos] = estimatedRegularIndexColumnBytes(col, sizeMap, ctx.statsTableCnt)
		ctx.serialWidths[colPos] = estimatedRegularIndexPartBytes(col, sizeMap, ctx.statsTableCnt)
	}
	hasLogicalPrefix := false
	for filterIdx, filter := range node.FilterList {
		fact := &ctx.filterFacts[filterIdx]
		fact.directCol = directEncodedIndexFilterCol(filter, ctx.relPos, numCols)
		fact.logicalPrefix = logicalPrefixOnTable(filter.GetF(), node.TableDef)
		hasLogicalPrefix = hasLogicalPrefix || fact.logicalPrefix
		if fact.logicalPrefix && fact.directCol >= 0 {
			fact.prefixUpper, fact.prefixKnown = stringPrefixSelectivity(filter.GetF(), statsInfo, node)
		}
		if containsDynamicParam(filter) {
			lowerSelectivity, hasUnknownBounds := encodedRegularIndexRangeLowerSelectivity(filter, builder, statsInfo)
			fact.unknownRangeBounds = hasUnknownBounds
			if hasUnknownBounds {
				if ctx.unknownRangeLowerSelectivities == nil {
					ctx.unknownRangeLowerSelectivities = make(map[int32]float64)
				}
				ctx.unknownRangeLowerSelectivities[int32(filterIdx)] = lowerSelectivity
			}
		}
		collectEncodedIndexFilterFact(filter, ctx.relPos, fact, ctx.filterRefs)
		filterType, col := checkIndexFilter(filter.GetF())
		if col != nil && col.ColPos >= 0 && int(col.ColPos) < numCols {
			ctx.filterTypes[filterIdx] = filterType
			if fact.logicalPrefix && filterType != UnsupportedIndexCondition && ctx.firstPrefixes[col.ColPos] < 0 {
				ctx.firstPrefixes[col.ColPos] = int32(filterIdx)
			}
			// A newly recognized prefix is a fallback, so it cannot hide a
			// previously supported equality/range on the same leading column.
			if filterType != UnsupportedIndexCondition && (ctx.firstFilters[col.ColPos] < 0 || ctx.filterFacts[ctx.firstFilters[col.ColPos]].logicalPrefix && !fact.logicalPrefix) {
				ctx.firstFilters[col.ColPos] = int32(filterIdx)
			}
			if filterType == EqualIndexCondition {
				ctx.equalFilters[col.ColPos] = int32(filterIdx)
				if ctx.firstEquals[col.ColPos] < 0 {
					ctx.firstEquals[col.ColPos] = int32(filterIdx)
				}
			} else if filterType == NonEqualIndexCondition {
				ctx.rangeFilters[col.ColPos] = append(ctx.rangeFilters[col.ColPos], int32(filterIdx))
			}
		}
		rangeCol, isLower := classifyRangeBound(filter.GetF())
		if rangeCol == nil || rangeCol.ColPos < 0 || int(rangeCol.ColPos) >= numCols {
			continue
		}
		if isLower {
			ctx.lowerFilters[rangeCol.ColPos] = int32(filterIdx)
		} else {
			ctx.upperFilters[rangeCol.ColPos] = int32(filterIdx)
		}
	}

	for colPos := 0; colPos < numCols; colPos++ {
		refs := max(colRefCnt[[2]int32{ctx.relPos, int32(colPos)}], ctx.filterRefs[colPos])
		if refs > 0 {
			ctx.baseWidth += ctx.columnWidths[colPos]
			ctx.requiredCols = append(ctx.requiredCols, int32(colPos))
		}
		if colRefCnt[[2]int32{ctx.relPos, int32(colPos)}] > ctx.filterRefs[colPos] {
			ctx.outputWidth += ctx.columnWidths[colPos]
			ctx.outputCols++
		}
	}
	ctx.baseRows = max(node.Stats.Outcnt, node.Stats.Cost)
	if node.Stats.BlockNum > 0 {
		// Cost is TableCnt * estimated block selectivity, while BlockNum is the
		// block-granular scan estimate. Charge selected blocks at the same
		// BlockMaxRows granularity used by scan pagination and runtime-filter stats,
		// without exceeding the table cardinality.
		selectedBlockRows := min(
			node.Stats.TableCnt,
			float64(node.Stats.BlockNum)*float64(objectio.BlockMaxRows),
		)
		ctx.baseRows = max(ctx.baseRows, selectedBlockRows)
	}
	if hasLogicalPrefix {
		// Row frequency does not establish skipped blocks. Physical ordering can
		// retain block estimates; ShuffleRange describes object-level ranges only.
		blockSel, objectSel := 1.0, 1.0
		objectCount := 0.0
		if StatsInfoUsableForCache(statsInfo) && statsInfo.TableCnt == node.Stats.TableCnt && StatsCacheEligible(builder.compCtx.GetProcess(), node.ScanSnapshot) &&
			statsInfo.AccurateObjectNumber > 0 && statsInfo.AccurateObjectNumber <= int64(statsInfo.BlockNumber) {
			objectCount = float64(statsInfo.AccurateObjectNumber)
		}
		for _, filter := range node.FilterList {
			if builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 2 {
				break
			}
			col := regularIndexBoundColumn(filter.GetF())
			if col == nil || col.RelPos != ctx.relPos || col.ColPos < 0 || int(col.ColPos) >= numCols {
				continue
			}
			sortOrder := sqlutil.GetSortOrder(node.TableDef, col.ColPos)
			if logicalPrefixOnTable(filter.GetF(), node.TableDef) && sortOrder != 0 {
				continue
			}
			selectivity := estimateFilterBlockSelectivity(builder.GetContext(), filter, node.TableDef, statsInfo)
			if sortOrder >= 0 {
				blockSel = andSelectivity(blockSel, selectivity)
				continue
			}
			if objectCount == 0 {
				continue
			}
			layout := statsInfo.ShuffleRangeMap[node.TableDef.Cols[col.ColPos].Name]
			if layout == nil || layout.Sz <= 0 || float64(layout.Sz) != statsInfo.TableCnt || layout.SampleRatio != 1 || math.IsNaN(layout.Overlap) || layout.Overlap < 0 || layout.Overlap > 1 {
				continue
			}
			// Eval counts overlaps between objects, excluding each object's self
			// contribution. Restore an average-object term, not a block-level claim.
			objectInput := min(1.0, layout.Overlap+1/objectCount)
			objectSel = andSelectivity(objectSel, max(selectivity, objectInput))
		}
		if objectCount > 0 {
			// Several object predicates must not multiply the same object's grain
			// into sub-object resolution. Independent sorted pruning remains useful.
			objectSel = max(objectSel, 1/objectCount)
		}
		blockSel = andSelectivity(blockSel, objectSel)
		ctx.baseRows = min(node.Stats.TableCnt, max(ctx.baseRows, node.Stats.TableCnt*blockSel))
	}

	ctx.outputRows = max(0, node.Stats.Outcnt)
	ctx.valid = finitePositive(node.Stats.TableCnt) && finitePositive(node.Stats.Cost) &&
		!math.IsNaN(node.Stats.Outcnt) && !math.IsInf(node.Stats.Outcnt, 0) && node.Stats.Outcnt >= 0 &&
		finitePositive(ctx.statsTableCnt) && finitePositive(ctx.baseRows) && finitePositive(ctx.baseWidth)
	if ctx.valid {
		// The control is the column-pruned storage read already represented by
		// Stats.Cost. Candidate-only stages below are additive work that the
		// control does not perform.
		baseRowWork := ctx.baseWidth + float64(len(node.FilterList))*regularIndexPredicateRowWork
		ctx.estimatePointBackfill(statsInfo)
		ctx.baseWork = ctx.baseRows * baseRowWork
		ctx.baseUpperWork = max(ctx.baseWork, node.Stats.TableCnt*baseRowWork)
		ctx.valid = finitePositive(ctx.baseWork) && finitePositive(ctx.baseUpperWork)
	}
	return ctx
}

// matchLeadingEqualityBackfill is the shape-only leading equality matcher.
// Selectivity admission belongs to the ordinary scorer or the deferred path,
// not to this shared structural match.
func (ctx *encodedRegularIndexCostContext) matchLeadingEqualityBackfill(idxDef *IndexDef) []int32 {
	if idxDef == nil || ctx.node == nil || ctx.node.TableDef == nil || ctx.node.Stats == nil {
		return nil
	}
	numKeyParts := len(idxDef.Parts)
	if !idxDef.Unique {
		numKeyParts--
	}
	if numKeyParts <= 0 {
		return nil
	}
	filterIdx := make([]int32, 0, numKeyParts)
	for partPos := 0; partPos < numKeyParts; partPos++ {
		colPos, ok := ctx.node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[partPos])]
		if !ok || colPos < 0 || int(colPos) >= len(ctx.equalFilters) {
			break
		}
		matchedFilter := ctx.equalFilters[colPos]
		if matchedFilter < 0 || !ctx.builder.regularIndexEqualityUsable(
			idxDef, ctx.node.TableDef, ctx.node.FilterList[matchedFilter].GetF(), partPos,
		) {
			break
		}
		filterIdx = append(filterIdx, matchedFilter)
	}
	return filterIdx
}

func (ctx *encodedRegularIndexCostContext) matchPointBackfill(idxDef *IndexDef, ignoreStats bool) []int32 {
	filterIdx := ctx.matchLeadingEqualityBackfill(idxDef)
	if len(filterIdx) == 0 {
		return nil
	}
	cardLimit := float64(GetInFilterCardLimitOnPK(
		ctx.builder.compCtx.GetProcess().GetService(), ctx.node.Stats.TableCnt,
	))
	usePartialIndex := false
	for _, matchedFilter := range filterIdx {
		filter := ctx.node.FilterList[matchedFilter]
		if ignoreStats || (filter.Selectivity <= InFilterSelectivityLimit && ctx.node.Stats.TableCnt*filter.Selectivity <= cardLimit) {
			usePartialIndex = true
		}
	}
	if len(filterIdx) < len(idxDef.Parts) && (idxDef.Unique || !usePartialIndex) {
		return nil
	}
	return filterIdx
}

// matchDeferredPrefixBackfill exposes a non-unique leading equality candidate
// that the legacy selectivity gate rejected before candidate construction.
func (ctx *encodedRegularIndexCostContext) matchDeferredPrefixBackfill(idxDef *IndexDef) []int32 {
	if idxDef == nil || idxDef.Unique || len(idxDef.Parts) < 2 {
		return nil
	}
	return ctx.matchLeadingEqualityBackfill(idxDef)
}

// matchUniqueKeySet recognizes one finite IN dimension together with equality
// bindings for every other part of a complete unique key. The input count is a
// safe cardinality upper bound; lowering may only reduce it by deduplication.
func (ctx *encodedRegularIndexCostContext) matchUniqueKeySet(idxDef *IndexDef) ([]int32, int) {
	if idxDef == nil || ctx.node == nil || ctx.node.TableDef == nil || ctx.keySetBudget == nil {
		return nil, 0
	}
	filterIdx, ok := completeUniqueKeySetFilters(idxDef, ctx.node, ctx.keySetBudget)
	if !ok {
		return nil, 0
	}
	keySetSize := 0
	for partPos, pos := range filterIdx {
		fn := ctx.node.FilterList[pos].GetF()
		if fn == nil || fn.Func == nil {
			return nil, 0
		}
		switch fn.Func.ObjName {
		case "=":
			if !ctx.builder.regularIndexEqualityUsable(idxDef, ctx.node.TableDef, fn, partPos) {
				return nil, 0
			}
		case "in":
			_, count, ok := indexKeySetFilter(ctx.node.FilterList[pos], ctx.builder.GetContext())
			if !ok {
				return nil, 0
			}
			keySetSize = count
		default:
			return nil, 0
		}
	}
	if keySetSize == 0 || !indexKeySetWorthwhile(
		ctx.builder.indexKeySetCostStats(ctx.node.Stats), keySetSize, ctx.force,
	) {
		return nil, 0
	}
	if _, ok := ctx.keySetBudget.estimate(ctx.node.FilterList, filterIdx); !ok {
		return nil, 0
	}
	return filterIdx, keySetSize
}

// matchRangeBackfills retains the historical first match and, if available,
// one match of the other class (ordinary range versus logical prefix).
// Same-class order and range-pair construction remain unchanged.
func (ctx *encodedRegularIndexCostContext) matchRangeBackfills(idxDef *IndexDef) (matches [2][]int32) {
	if idxDef == nil || ctx.node == nil || ctx.node.TableDef == nil {
		return matches
	}
	if regularIndexHasDeclaredPrefix(idxDef) {
		return matches
	}
	numKeyParts := len(idxDef.Parts)
	if !idxDef.Unique {
		numKeyParts--
	}
	if numKeyParts < 1 || (idxDef.Unique && numKeyParts != 1) {
		return matches
	}
	leadingColPos, ok := ctx.node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[0])]
	if !ok || leadingColPos < 0 || int(leadingColPos) >= len(ctx.node.TableDef.Cols) {
		return matches
	}
	for _, currentFilterPos := range ctx.rangeFilters[leadingColPos] {
		if len(matches[0]) > 0 && ctx.filterFacts[matches[0][0]].logicalPrefix == ctx.filterFacts[currentFilterPos].logicalPrefix {
			continue
		}
		currentFilterIdx := int(currentFilterPos)
		filter := ctx.node.FilterList[currentFilterIdx]
		fn := filter.GetF()
		var filterIdx []int32
		if rangeCol, _ := classifyRangeBound(fn); rangeCol != nil {
			lowerIdx := ctx.lowerFilters[leadingColPos]
			upperIdx := ctx.upperFilters[leadingColPos]
			if lowerIdx >= 0 && upperIdx >= 0 {
				if int32(currentFilterIdx) != min(lowerIdx, upperIdx) || shouldSkipLargeRangeIndexByStats(ctx.node) {
					continue
				}
				if !ctx.builder.regularIndexRangeFunctionsUsable(
					idxDef,
					ctx.node.TableDef,
					ctx.node.FilterList[lowerIdx].GetF(),
					ctx.node.FilterList[upperIdx].GetF(),
					true,
				) {
					continue
				}
				filterIdx = []int32{lowerIdx, upperIdx}
			}
		}
		if len(filterIdx) == 0 {
			if !ctx.builder.regularIndexRangeFunctionsUsable(idxDef, ctx.node.TableDef, fn, nil, false) {
				continue
			}
			if isRangeOp(fn) && shouldSkipLargeRangeIndexByStats(ctx.node) {
				continue
			}
			if ctx.filterFacts[currentFilterIdx].logicalPrefix && !ctx.prefixStatsUsable(currentFilterPos) {
				continue
			}
			filterIdx = []int32{int32(currentFilterIdx)}
		}
		if len(matches[0]) == 0 {
			matches[0] = filterIdx
		} else {
			matches[1] = filterIdx
			return matches
		}
	}
	return matches
}

// A different driving predicate can expose or suppress evaluation on rows.
// knownTotal contains exact expressions already proved by the rewriting owner;
// fixed-input/provenance validation still applies to those expressions.
func regularIndexFiltersHaveStableEvaluation(node *plan.Node, knownTotal ...*plan.Expr) bool {
	for _, filter := range node.FilterList {
		if !regularIndexFixedInputs(filter) {
			return false
		}
		if slices.Contains(knownTotal, filter) || logicalPrefixOnTable(filter.GetF(), node.TableDef) ||
			literalStringINIsTotal(filter, node) || isTruncationSafePredicateExpr(filter) {
			continue
		}
		return false
	}
	return true
}

// Native non-UCA VARCHAR IN uses a byte-key hash lookup, independently of
// SQL equality's identity-domain proof. Admit only its checked literal-vector
// shape here; physical index key compatibility remains the matcher's concern.
func literalStringINIsTotal(expr *plan.Expr, node *plan.Node) bool {
	fn := expr.GetF()
	if types.T(expr.Typ.Id) != types.T_bool || fn == nil || fn.Func == nil || fn.Func.ObjName != "in" || len(fn.Args) != 2 {
		return false
	}
	overloadID := fn.Func.Obj & function.DistinctMask
	id, _ := function.DecodeOverloadID(overloadID)
	overload, ok := function.GetFunctionByIdWithoutError(overloadID)
	if id != function.IN || !ok || overload.CannotFold() || overload.IsRealTimeRelated() {
		return false
	}
	for i := range 2 {
		argType, ok := overload.GetArgumentType(i)
		if !ok || argType != types.T_varchar {
			return false
		}
	}
	left, right := fn.Args[0], fn.Args[1]
	if left == nil || right == nil || left.GetCol() == nil || len(node.BindingTags) == 0 || left.GetCol().RelPos != node.BindingTags[0] ||
		types.T(left.Typ.Id) != types.T_varchar || left.Typ.Charset > math.MaxUint8 || left.Typ.CollationVersion > math.MaxUint8 {
		return false
	}
	_, domainOK := prefixStringDomain(left.Typ)
	leftType, err := types.TypeFromPlan(left.Typ)
	if !domainOK || err != nil || plan.RequireLegacyCollations(left.Typ) != nil {
		return false
	}
	payload := right.GetVec()
	if payload == nil || payload.StringSource != uint32(types.StringSourceLiteral) || payload.IsSerialized || payload.DecimalLiteralRequiresV82 {
		return false
	}
	vec, length, valid := decodeLiteralVec(payload)
	return valid && length > 0 && literalVecMatchesType(vec.GetType(), left.Typ) &&
		vec.GetType().Charset == leftType.Charset && vec.GetType().CollationVersion == leftType.CollationVersion
}

// Unlike aggregate truncation, changing lookup candidates may introduce the
// first resolution of a parameter/variable. Preserve its historical plan,
// including dynamic values hidden in lists or folded-literal provenance.
func regularIndexFixedInputs(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch value := expr.Expr.(type) {
	case *plan.Expr_Col:
		return value.Col != nil
	case *plan.Expr_Vec:
		return value.Vec != nil && value.Vec.StringSource == uint32(types.StringSourceLiteral) &&
			!value.Vec.IsSerialized && !value.Vec.DecimalLiteralRequiresV82
	case *plan.Expr_Lit:
		return value.Lit != nil && value.Lit.Src == nil
	case *plan.Expr_F:
		if value.F == nil {
			return false
		}
		for _, arg := range value.F.Args {
			if !regularIndexFixedInputs(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if value.List == nil {
			return false
		}
		for _, item := range value.List.List {
			if !regularIndexFixedInputs(item) {
				return false
			}
		}
		return true
	}
	return false
}

func (ctx *encodedRegularIndexCostContext) resetScratch() {
	for _, pos := range ctx.touchedLeading {
		ctx.leadingFilters[pos] = false
	}
	for _, pos := range ctx.touchedCovered {
		ctx.coveredCols[pos] = false
	}
	for _, pos := range ctx.touchedParts {
		ctx.partPositions[pos] = -1
	}
	for _, pos := range ctx.touchedExtract {
		ctx.extractRefs[pos] = 0
		ctx.compoundRefs[pos] = 0
	}
	ctx.touchedLeading = ctx.touchedLeading[:0]
	ctx.touchedCovered = ctx.touchedCovered[:0]
	ctx.touchedParts = ctx.touchedParts[:0]
	ctx.touchedExtract = ctx.touchedExtract[:0]
}

func (ctx *encodedRegularIndexCostContext) addExtractRef(colPos int32, compound bool) {
	if colPos < 0 || int(colPos) >= len(ctx.extractRefs) {
		return
	}
	if ctx.extractRefs[colPos] == 0 && ctx.compoundRefs[colPos] == 0 {
		ctx.touchedExtract = append(ctx.touchedExtract, colPos)
	}
	if compound {
		ctx.compoundRefs[colPos]++
	} else {
		ctx.extractRefs[colPos]++
	}
}

func encodedRegularIndexRangeLowerSelectivity(
	filter *plan.Expr,
	builder *QueryBuilder,
	statsInfo *statspb.StatsInfo,
) (lower float64, hasUnknownBounds bool) {
	if filter == nil {
		return 1, false
	}
	if !containsDynamicParam(filter) {
		return estimateExprSelectivity(filter, builder, statsInfo), false
	}
	fn := filter.GetF()
	if fn == nil || fn.Func == nil {
		return estimateExprSelectivity(filter, builder, statsInfo), false
	}

	switch fn.Func.ObjName {
	case ">", ">=", "<", "<=", "between", "in_range":
		return 0, true
	case "or":
		for _, arg := range fn.Args {
			argLower, argUnknown := encodedRegularIndexRangeLowerSelectivity(arg, builder, statsInfo)
			lower = max(lower, argLower)
			hasUnknownBounds = hasUnknownBounds || argUnknown
		}
		if hasUnknownBounds {
			// Every OR result contains each stable child result. The largest child
			// estimate is therefore conservative without assuming that known
			// branches are disjoint. Cap it at the parent estimate so stale child
			// statistics cannot make the lower estimate exceed the ranking point.
			return min(lower, estimateExprSelectivity(filter, builder, statsInfo)), true
		}
		return estimateExprSelectivity(filter, builder, statsInfo), false
	default:
		for _, arg := range fn.Args {
			if _, argUnknown := encodedRegularIndexRangeLowerSelectivity(arg, builder, statsInfo); argUnknown {
				// No non-OR parent guarantees that an unknown range preserves rows.
				return 0, true
			}
		}
	}
	return estimateExprSelectivity(filter, builder, statsInfo), false
}

func (ctx *encodedRegularIndexCostContext) backfillCapacityExceeded(rows float64) bool {
	if ctx.force || !finitePositive(ctx.node.Stats.TableCnt) || !finitePositive(rows) {
		return false
	}
	limit := float64(GetInFilterCardLimitOnPK(ctx.builder.compCtx.GetProcess().GetService(), ctx.node.Stats.TableCnt))
	if catalog.IsFakePkName(ctx.node.TableDef.Pkey.PkeyColName) {
		limit = min(limit, float64(InFilterCardLimitNonPK))
	}
	return rows > limit
}

// Each selected PK may occupy a separate data block. Saturate at the scan's
// independently pruned input budget; rows selected by the PK filter are not
// the same quantity as column blocks read to obtain those rows.
func regularIndexBackfillInputRows(scanRows, selectedRows float64) float64 {
	if selectedRows <= 0 || scanRows <= 0 {
		return 0
	}
	if selectedRows >= scanRows/float64(objectio.BlockMaxRows) {
		return scanRows
	}
	return min(scanRows, max(selectedRows, math.Ceil(selectedRows)*float64(objectio.BlockMaxRows)))
}

// An IN on a scattered, unordered column can match few rows while its zone
// maps retain most objects. Use measured overlap to price this alternative
// to a hidden-PK lookup, not as a change to row selectivity or scan pruning.
func (ctx *encodedRegularIndexCostContext) estimatePointBackfill(s *statspb.StatsInfo) {
	ctx.pointBackfillRows = ctx.baseRows
	node := ctx.node
	if node.Limit != nil || node.Offset != nil || !catalog.IsFakePkName(node.TableDef.Pkey.PkeyColName) || len(node.FilterList) != 1 ||
		node.FilterList[0].GetF().GetFunc().GetObjName() != "in" {
		return
	}
	col := ctx.filterFacts[0].directCol
	if col < 0 || sqlutil.GetSortOrder(node.TableDef, col) >= 0 ||
		ctx.builder.optimizerHints != nil && ctx.builder.optimizerHints.blockFilter == 2 ||
		!StatsCacheEligible(ctx.builder.compCtx.GetProcess(), node.ScanSnapshot) {
		return
	}
	if !StatsInfoUsableForCache(s) || s.TableCnt != node.Stats.TableCnt ||
		s.AccurateObjectNumber < 2 || s.AccurateObjectNumber > int64(s.BlockNumber) {
		return
	}
	layout := s.ShuffleRangeMap[node.TableDef.Cols[col].Name]
	if layout == nil || layout.Sz <= 0 || float64(layout.Sz) > s.TableCnt ||
		!finitePositive(layout.SampleRatio) || layout.SampleRatio > 1 ||
		!finitePositive(layout.Overlap) || layout.Overlap > 1 {
		return
	}
	// Overlap excludes the object's own range.
	objects := math.Round(float64(s.AccurateObjectNumber) * layout.SampleRatio)
	if objects < 2 {
		return
	}
	coverage := min(1.0, layout.Overlap+1/objects)
	// Overlapping objects can each contain locally ordered, easily pruned
	// blocks. Require independent block evidence before displacing the old
	// estimate. A paginated scan above also need not exhaust those blocks.
	if !finitePositive(layout.BlockSpanRatio) || layout.BlockSpanRatio > 1 {
		return
	}
	coverage *= layout.BlockSpanRatio
	// Credit only the excess of likely retained over likely pruned blocks.
	// This leaves localized scans alone and avoids discarding all evidence
	// just below the near-complete overlap threshold. Sz is sampled rows only.
	ctx.pointBackfillRows = max(ctx.baseRows, float64(layout.Sz)*(coverage-(1-coverage)))
	if ctx.pointBackfillRows == ctx.baseRows {
		return
	}

	// The runtime filter probes a different column. Even when the IN column
	// spans every block, hidden PK zone maps may prune most of them. Use the
	// same sample and include the key's own object in the overlap estimate.
	pk := s.ShuffleRangeMap[catalog.FakePrimaryKeyColName]
	if pk == nil || pk.Sz != layout.Sz || pk.SampleRatio != layout.SampleRatio ||
		!(pk.Overlap >= 0 && pk.Overlap <= 1) || !finitePositive(pk.BlockSpanRatio) || pk.BlockSpanRatio > 1 {
		return
	}
	ctx.pkProbeRowsPerKey = float64(pk.Sz) * min(1, pk.Overlap+1/objects) * pk.BlockSpanRatio
}

// backfillReadRows estimates PK probes and reads of the other required columns.
// The reader only fetches those other columns after finding a matching PK.
func (ctx *encodedRegularIndexCostContext) backfillReadRows(keys, scanRows float64, sortedPK, prefixAccess bool) (probeRows, lookupRows float64) {
	if keys <= 0 {
		return 0, 0
	}
	blockPruning := ctx.builder.optimizerHints == nil || ctx.builder.optimizerHints.blockFilter != 2
	if prefixAccess {
		lookupRows = max(keys, regularIndexBackfillInputRows(scanRows, keys))
		if sortedPK && blockPruning {
			return lookupRows, lookupRows
		}
		return scanRows, lookupRows
	}

	if sortedPK && blockPruning {
		// Cardinality alone gives no block footprint for an ordered lookup.
		return keys, keys
	}
	probeRows = ctx.node.Stats.TableCnt
	lookupBudget := probeRows
	if blockPruning {
		// The base scan still applies the original block filters before
		// materializing columns for successful probes.
		lookupBudget = scanRows
		if scanRows > ctx.baseRows {
			// Both alternatives retain the same IN block filter. When we
			// have a physical estimate, price PK probes on those blocks too.
			probeRows = scanRows
		}
	}
	lookupRows = max(keys, regularIndexBackfillInputRows(lookupBudget, keys))
	if ctx.pkProbeRowsPerKey > 0 {
		// Sum the per-key footprints without assuming shared blocks. A probe
		// must read at least the blocks charged for the matching payload.
		probeRows = min(probeRows, max(lookupRows, math.Ceil(keys)*ctx.pkProbeRowsPerKey))
	}
	return probeRows, lookupRows
}

// localScanReaders estimates local reader count using the same DOP policy as
// scan planning, capped by the query limit and estimated physical blocks.
func (ctx *encodedRegularIndexCostContext) localScanReaders() float64 {
	cpus := max(1, system.GoMaxProcs())
	if ctx.builder.qry != nil && ctx.builder.qry.MaxDop > 0 && ctx.builder.qry.MaxDop < int64(cpus) {
		cpus = int(ctx.builder.qry.MaxDop)
	}
	if cpus > math.MaxInt32 {
		cpus = math.MaxInt32
	}
	readers := calcDOP(int32(cpus), ctx.node.Stats, ctx.builder.isPrepareStatement)
	if blocks := ctx.node.Stats.BlockNum; blocks > 0 {
		readers = min(readers, blocks)
	}
	return float64(max(1, readers))
}

func regularIndexInSearchComparisons(keys float64) float64 {
	if keys <= 0 {
		return 0
	}
	if keys <= 4 {
		return keys
	}
	return math.Ceil(math.Log2(keys + 1))
}

// Building the in-memory filter creates a packed payload plus two []byte
// descriptor slices per reader. Width and reader count are cost estimates.
func regularIndexBackfillPrepareWork(keys, packedWidth, readers float64) float64 {
	const sliceBytes = 3 * (strconv.IntSize / 8)
	return keys * ((2*float64(sliceBytes)+packedWidth)*readers + regularIndexKeyEncodingWork)
}

// shouldSkipJoinIndexBackfill prices the rows returned by a lookup, not just
// the build keys. A small build can match most of a non-unique probe index and
// overflow the backfill filter, leaving a full scan behind an extra dependency.
func (ctx *encodedRegularIndexCostContext) shouldSkipJoinIndexBackfill(idxDef *IndexDef, buildRows float64) bool {
	numKeyParts := len(idxDef.Parts)
	if !idxDef.Unique {
		numKeyParts--
	}
	return ctx.shouldSkipJoinIndexBackfillForPrefix(idxDef, numKeyParts, buildRows)
}

// shouldSkipJoinIndexBackfillForPrefix estimates fanout from the matched
// leading key parts. A partial unique key can match many rows; uniqueness
// bounds fanout only when equality covers the complete declared key.
func (ctx *encodedRegularIndexCostContext) shouldSkipJoinIndexBackfillForPrefix(idxDef *IndexDef, matchedParts int, buildRows float64) bool {
	if !ctx.valid || ctx.force || IsDefaultStats(ctx.node.Stats) || !finitePositive(buildRows) {
		return false
	}
	// Removing index pruning exposes scan residuals to more rows. Preserve
	// the established path unless evaluating every residual is provably safe.
	if !regularIndexFiltersHaveStableEvaluation(ctx.node) {
		return false
	}
	declaredKeyParts := len(idxDef.Parts)
	if !idxDef.Unique {
		declaredKeyParts--
	}
	if matchedParts <= 0 || matchedParts > declaredKeyParts {
		return false
	}
	matches := min(ctx.node.Stats.TableCnt, buildRows)
	if !idxDef.Unique || matchedParts < declaredKeyParts {
		wrapper := ctx.builder.getStatsInfoByTableID(ctx.node.TableDef.TblId)
		if wrapper == nil || wrapper.GetStats() == nil || !finitePositive(wrapper.GetStats().TableCnt) {
			return false
		}
		stats := wrapper.GetStats()
		keyNDV := 1.0
		// matchedParts excludes the appended PK of a non-unique index. Only
		// the matched leading parts bound this lookup. Do not multiply
		// component NDVs: they can be correlated.
		for _, part := range idxDef.Parts[:matchedParts] {
			ndv := stats.NdvMap[catalog.ResolveAlias(part)]
			if !finitePositive(ndv) || ndv > stats.TableCnt {
				return false // Unknown statistics retain the established fallback.
			}
			keyNDV = max(keyNDV, ndv)
		}
		// Build rows bound distinct lookup keys, including when the build has
		// duplicates. Its input selectivity does not describe the probe domain.
		matches = min(ctx.node.Stats.TableCnt, buildRows*(ctx.node.Stats.TableCnt/keyNDV))
	}
	if ctx.backfillCapacityExceeded(matches) {
		return true
	}
	if ctx.node.Stats.TableCnt < 50000 {
		return false
	}
	pkPos, ok := ctx.node.TableDef.Name2ColIndex[ctx.node.TableDef.Pkey.PkeyColName]
	if !ok || pkPos < 0 || int(pkPos) >= len(ctx.columnWidths) {
		return false
	}
	encodedWidth := 0.0
	for _, part := range idxDef.Parts {
		colPos, ok := ctx.node.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
		if !ok || colPos < 0 || int(colPos) >= len(ctx.columnWidths) {
			return false
		}
		if len(idxDef.Parts) == 1 {
			encodedWidth += ctx.columnWidths[colPos]
		} else {
			encodedWidth += ctx.serialWidths[colPos]
		}
	}
	// Compare an optimistic lookup: index keys plus PKs, per-reader filter
	// preparation, and only matching base rows. Do not assume scattered PKs
	// or charge a second full scan; selective lookups must remain eligible.
	work := matches*(encodedWidth+ctx.columnWidths[pkPos]+ctx.baseWidth) +
		regularIndexBackfillPrepareWork(matches, ctx.serialWidths[pkPos], ctx.localScanReaders())
	return finitePositive(work) && work >= ctx.baseWork
}

func (ctx *encodedRegularIndexCostContext) score(
	idxDef *IndexDef,
	leadingPos []int32,
	residualLeadingPos []int32,
	shape encodedRegularIndexCostShape,
) (work float64, shouldReject bool, valid bool) {
	return ctx.scoreWithEstimate(idxDef, leadingPos, residualLeadingPos, shape, nil)
}

func (ctx *encodedRegularIndexCostContext) scoreWithEstimate(
	idxDef *IndexDef,
	leadingPos []int32,
	residualLeadingPos []int32,
	shape encodedRegularIndexCostShape,
	estimate *encodedRegularIndexEstimate,
) (work float64, shouldReject bool, valid bool) {
	return ctx.scoreWithEstimateAndKeySet(idxDef, leadingPos, residualLeadingPos, shape, estimate, 0)
}

func (ctx *encodedRegularIndexCostContext) scoreWithEstimateAndKeySet(
	idxDef *IndexDef,
	leadingPos []int32,
	residualLeadingPos []int32,
	shape encodedRegularIndexCostShape,
	estimate *encodedRegularIndexEstimate,
	keySetSize int,
) (work float64, shouldReject bool, valid bool) {
	return ctx.scoreWithPointSample(idxDef, leadingPos, residualLeadingPos, shape, estimate, keySetSize, -1)
}

// sampleSelectivity overrides only the ranking inputs. Admission always uses
// the native call above, before any sampled candidate comparisons.
func (ctx *encodedRegularIndexCostContext) scoreWithPointSample(
	idxDef *IndexDef,
	leadingPos, residualLeadingPos []int32,
	shape encodedRegularIndexCostShape,
	estimate *encodedRegularIndexEstimate,
	keySetSize int,
	sampleSelectivity float64,
) (work float64, shouldReject bool, valid bool) {
	if idxDef == nil || len(idxDef.Parts) == 0 || !ctx.valid {
		return 0, false, false
	}
	outputRows := ctx.outputRows
	if estimate != nil {
		if shape != encodedRegularIndexCostIndexOnly || len(leadingPos) != 1 || leadingPos[0] != estimate.filter ||
			!estimate.valid(ctx.node.Stats.TableCnt) {
			return 0, false, false
		}
		outputRows = estimate.outputRows
	}
	if keySetSize > 0 {
		outputRows = min(outputRows, float64(keySetSize))
	}
	ctx.resetScratch()
	if cap(ctx.partWidths) < len(idxDef.Parts) {
		ctx.partWidths = make([]float64, len(idxDef.Parts))
	} else {
		ctx.partWidths = ctx.partWidths[:len(idxDef.Parts)]
	}

	encodedWidth := 0.0
	for partPos, part := range idxDef.Parts {
		colPos, ok := ctx.node.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
		if !ok || colPos < 0 || int(colPos) >= len(ctx.columnWidths) {
			ctx.resetScratch()
			return 0, false, false
		}
		width := ctx.serialWidths[colPos]
		if len(idxDef.Parts) == 1 {
			width = ctx.columnWidths[colPos]
		}
		if !finitePositive(width) {
			ctx.resetScratch()
			return 0, false, false
		}
		ctx.partWidths[partPos] = width
		encodedWidth += width
		if ctx.partPositions[colPos] < 0 {
			ctx.touchedParts = append(ctx.touchedParts, colPos)
		}
		ctx.partPositions[colPos] = partPos
	}
	if !finitePositive(encodedWidth) {
		ctx.resetScratch()
		return 0, false, false
	}

	prefixAccess := false
	candidateSelectivity := 1.0
	boundedLeading := true
	lowerCandidateSelectivity := 1.0
	for _, pos := range leadingPos {
		if pos < 0 || int(pos) >= len(ctx.node.FilterList) {
			ctx.resetScratch()
			return 0, false, false
		}
		if ctx.leadingFilters[pos] {
			continue
		}
		selectivity := ctx.node.FilterList[pos].Selectivity
		if ctx.filterFacts[pos].logicalPrefix {
			prefixAccess = true
			if ctx.filterFacts[pos].prefixKnown {
				selectivity = ctx.filterFacts[pos].prefixUpper
			}
		}
		if estimate != nil && pos == estimate.filter {
			selectivity = estimate.selectivity
		}
		lowerSelectivity := selectivity
		if ctx.filterFacts[pos].unknownRangeBounds {
			boundedLeading = false
			// PREPARE has no range-bound values. The stats layer's optimistic dynamic
			// estimate keeps parameterized ranges usable, but it is too speculative to
			// rank one physical index ahead of a sibling with an NDV-backed equality.
			// Use the same neutral fallback as an otherwise unknown range estimate.
			selectivity = max(selectivity, regularIndexUnknownRangeSel)
			// Without the bound values there is no comparable absolute cardinality
			// estimate for this access path. Keep the estimate for relative index
			// ranking, but do not use it to eliminate every index candidate.
			lowerSelectivity = ctx.unknownRangeLowerSelectivities[pos]
		}
		if math.IsNaN(selectivity) || math.IsInf(selectivity, 0) || selectivity < 0 || selectivity > 1 ||
			math.IsNaN(lowerSelectivity) || math.IsInf(lowerSelectivity, 0) || lowerSelectivity < 0 || lowerSelectivity > 1 {
			ctx.resetScratch()
			return 0, false, false
		}
		ctx.leadingFilters[pos] = true
		ctx.touchedLeading = append(ctx.touchedLeading, pos)
		candidateSelectivity *= selectivity
		lowerCandidateSelectivity *= lowerSelectivity
	}
	if sampleSelectivity >= 0 {
		candidateSelectivity = sampleSelectivity
	}
	leadingCandidateRows := ctx.node.Stats.TableCnt * candidateSelectivity
	lowerCandidateRows := ctx.node.Stats.TableCnt * lowerCandidateSelectivity
	if keySetSize > 0 {
		leadingCandidateRows = min(leadingCandidateRows, float64(keySetSize))
		lowerCandidateRows = min(lowerCandidateRows, float64(keySetSize))
	}
	candidateRows := max(outputRows, leadingCandidateRows)
	if !finitePositive(candidateRows) {
		ctx.resetScratch()
		return 0, false, false
	}

	if shape == encodedRegularIndexCostIndexOnly && ctx.node.Limit != nil {
		hasResidual := len(residualLeadingPos) > 0
		for filterIdx := range ctx.node.FilterList {
			if !ctx.leadingFilters[filterIdx] {
				hasResidual = true
				break
			}
		}
		if !hasResidual {
			if candidateLimit, ok := buildCandidateLimit(ctx.node.Limit, ctx.node.Offset); ok {
				if literalLimit, ok := getLiteralUint64(candidateLimit); ok {
					candidateRows = min(candidateRows, float64(literalLimit))
				}
			}
		}
	}

	// Only predicates sharing the access column are correlated with it.
	// A prefix on an independently filtered covering column retains its normal
	// output estimate and cannot reprice an established equality access path.
	hasCorrelatedPrefix := false
	for _, fact := range ctx.filterFacts {
		if !fact.logicalPrefix || fact.directCol < 0 {
			continue
		}
		for _, pos := range ctx.touchedLeading {
			if fact.directCol == ctx.filterFacts[pos].directCol {
				hasCorrelatedPrefix = true
				break
			}
		}
		if hasCorrelatedPrefix {
			break
		}
	}

	hiddenRows := outputRows
	lowerHiddenRows := 0.0
	budgetRows := 0.0
	hiddenFilterCount := 1
	if shape == encodedRegularIndexCostIndexOnly {
		for filterIdx, fact := range ctx.filterFacts {
			if ctx.leadingFilters[filterIdx] {
				if !slices.Contains(residualLeadingPos, int32(filterIdx)) {
					continue
				}
				hiddenFilterCount++
			} else {
				hiddenFilterCount++
			}
			for _, colPos := range fact.refs {
				ctx.addExtractRef(colPos, false)
			}
		}
		if hasCorrelatedPrefix {
			hiddenRows = max(hiddenRows, leadingCandidateRows)
		}

		if len(ctx.unknownRangeLowerSelectivities) > 0 {
			lowerHiddenSelectivity := lowerCandidateSelectivity
			for filterIdx, fact := range ctx.filterFacts {
				if ctx.leadingFilters[filterIdx] {
					continue
				}
				selectivity := ctx.node.FilterList[filterIdx].Selectivity
				if fact.unknownRangeBounds {
					selectivity = ctx.unknownRangeLowerSelectivities[int32(filterIdx)]
				}
				if math.IsNaN(selectivity) || math.IsInf(selectivity, 0) || selectivity < 0 || selectivity > 1 {
					ctx.resetScratch()
					return 0, false, false
				}
				lowerHiddenSelectivity *= selectivity
			}
			lowerHiddenRows = ctx.node.Stats.TableCnt * lowerHiddenSelectivity
		}
	} else {
		prefixLengths, prefixErr := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		hiddenSelectivity := candidateSelectivity
		budgetSelectivity := candidateSelectivity
		lowerHiddenSelectivity := lowerCandidateSelectivity
		for filterIdx, fact := range ctx.filterFacts {
			if ctx.leadingFilters[filterIdx] || fact.directCol < 0 {
				continue
			}
			if prefixErr != nil {
				// Invalid optional-pushdown metadata has the same fail-safe
				// behavior as applyExtraFiltersOnIndex: leave every residual on
				// the base scan and do not credit its selectivity.
				continue
			}
			residualCol := regularIndexBackfillResidualColumn(ctx.node.FilterList[filterIdx])
			if residualCol == nil || residualCol.RelPos != ctx.relPos || residualCol.ColPos != fact.directCol {
				continue
			}
			access := resolveRegularIndexBackfillResidualAccess(
				idxDef, ctx.node.TableDef, fact.directCol, prefixLengths, ctx.partPositions,
			)
			switch access.source {
			case regularIndexResidualIndexKey:
				if indexTableStoresSerializedKey(idxDef) {
					ctx.addExtractRef(fact.directCol, false)
				}
			case regularIndexResidualCompoundPK:
				ctx.addExtractRef(fact.directCol, true)
			case regularIndexResidualPhysicalPK:
				// The physical PK is stored directly in index-table column 1.
			default:
				continue
			}
			selectivity := ctx.node.FilterList[filterIdx].Selectivity
			// Predicates on the prefix's own column are correlated. Execution alone
			// does not justify an independent reduction in transferred/backfill rows.
			for _, leadingPos := range ctx.touchedLeading {
				leading := ctx.filterFacts[leadingPos]
				if fact.directCol == leading.directCol && (fact.logicalPrefix || leading.logicalPrefix) {
					selectivity = 1
					break
				}
			}
			lowerSelectivity := selectivity
			if fact.unknownRangeBounds {
				lowerSelectivity = ctx.unknownRangeLowerSelectivities[int32(filterIdx)]
			}
			if math.IsNaN(selectivity) || math.IsInf(selectivity, 0) || selectivity < 0 || selectivity > 1 ||
				math.IsNaN(lowerSelectivity) || math.IsInf(lowerSelectivity, 0) || lowerSelectivity < 0 || lowerSelectivity > 1 {
				ctx.resetScratch()
				return 0, false, false
			}
			hiddenSelectivity *= selectivity
			if !fact.unknownRangeBounds {
				budgetSelectivity *= selectivity
			}
			lowerHiddenSelectivity *= lowerSelectivity
			hiddenFilterCount++
		}
		hiddenRows = max(outputRows, ctx.node.Stats.TableCnt*hiddenSelectivity)
		budgetRows = max(outputRows, ctx.node.Stats.TableCnt*budgetSelectivity)
		lowerHiddenRows = ctx.node.Stats.TableCnt * lowerHiddenSelectivity
	}
	if keySetSize > 0 {
		hiddenRows = min(hiddenRows, float64(keySetSize))
		budgetRows = min(budgetRows, float64(keySetSize))
		lowerHiddenRows = min(lowerHiddenRows, float64(keySetSize))
	}
	if math.IsNaN(hiddenRows) || math.IsInf(hiddenRows, 0) || hiddenRows < 0 {
		ctx.resetScratch()
		return 0, false, false
	}

	pkIdx, hasPK := ctx.node.TableDef.Name2ColIndex[ctx.node.TableDef.Pkey.PkeyColName]
	pkWidth := 0.0
	packedPKWidth := 0.0
	if hasPK && pkIdx >= 0 && int(pkIdx) < len(ctx.columnWidths) {
		pkWidth = ctx.columnWidths[pkIdx]
		packedPKWidth = ctx.serialWidths[pkIdx]
	}
	if shape == encodedRegularIndexCostBackfill && (!finitePositive(pkWidth) || !finitePositive(packedPKWidth)) {
		ctx.resetScratch()
		return 0, false, false
	}

	lookupOtherWidth := ctx.baseWidth
	if hasPK && slices.Contains(ctx.requiredCols, pkIdx) {
		lookupOtherWidth -= pkWidth
	}
	sortedPK := hasPK && !catalog.IsFakePkName(ctx.node.TableDef.Pkey.PkeyColName) && sqlutil.GetSortOrder(ctx.node.TableDef, pkIdx) == 0
	hiddenInputWidth := encodedWidth
	needsPhysicalPK := false
	if hasPK {
		totalPKRefs := max(ctx.colRefCnt[[2]int32{ctx.relPos, pkIdx}], ctx.filterRefs[pkIdx])
		needsPhysicalPK = max(0, totalPKRefs-ctx.filterRefs[pkIdx]) > 0 || ctx.extractRefs[pkIdx] > 0
	}
	if shape == encodedRegularIndexCostBackfill || needsPhysicalPK {
		hiddenInputWidth += pkWidth
	}
	hiddenOutputWidth := ctx.baseWidth
	if shape == encodedRegularIndexCostBackfill {
		hiddenOutputWidth = pkWidth
	}
	scanRows := ctx.baseRows
	if shape == encodedRegularIndexCostBackfill {
		scanRows = max(scanRows, ctx.pointBackfillRows)
	}
	calculateWork := func(candidateRows, hiddenRows, outputRows float64, optimistic bool) (float64, float64, bool) {
		inputRows := candidateRows
		if estimate != nil && estimate.blockInput {
			inputRows = indexBlockInputRows(ctx.node.Stats.TableCnt, candidateRows)
		}
		hiddenScanInput := inputRows * hiddenInputWidth
		admissionScanInput := hiddenScanInput
		if prefixAccess && ctx.builder.optimizerHints != nil && ctx.builder.optimizerHints.blockFilter == 2 {
			// Only new prefix access requires the conservative disabled-pruning
			// admission check. All candidates retain the common ranking score.
			admissionScanInput = max(hiddenScanInput, ctx.node.Stats.TableCnt*encodedWidth+candidateRows*(hiddenInputWidth-encodedWidth))
		}
		hiddenScanOutput := hiddenRows * hiddenOutputWidth
		hiddenPredicates := candidateRows * float64(hiddenFilterCount) * regularIndexPredicateRowWork
		commonWork := hiddenScanOutput + hiddenPredicates
		if estimate != nil {
			commonWork += estimate.fixedWork
		}

		prefixWidth := 0.0
		for partPos, part := range idxDef.Parts {
			prefixWidth += ctx.partWidths[partPos]
			colPos := ctx.node.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
			if ctx.partPositions[colPos] != partPos {
				continue
			}
			if shape == encodedRegularIndexCostIndexOnly {
				totalRefs := max(ctx.colRefCnt[[2]int32{ctx.relPos, colPos}], ctx.filterRefs[colPos])
				downstreamRefs := max(0, totalRefs-ctx.filterRefs[colPos])
				if len(idxDef.Parts) > 1 && colPos != pkIdx {
					extractWork := prefixWidth + ctx.columnWidths[colPos]
					commonWork += candidateRows * float64(ctx.extractRefs[colPos]) * extractWork
					commonWork += outputRows * float64(downstreamRefs) * extractWork
				}
			} else if refs := ctx.extractRefs[colPos]; refs > 0 {
				extractWork := prefixWidth + ctx.columnWidths[colPos]
				commonWork += candidateRows * float64(refs) * extractWork
			}
		}

		rankingBackfillWork, admissionBackfillWork := 0.0, 0.0
		if shape == encodedRegularIndexCostBackfill {
			compoundPrefixWidth := 0.0
			for _, name := range ctx.node.TableDef.Pkey.Names {
				componentIdx, ok := ctx.node.TableDef.Name2ColIndex[name]
				if !ok || componentIdx < 0 || int(componentIdx) >= len(ctx.columnWidths) {
					return 0, 0, false
				}
				compoundPrefixWidth += ctx.serialWidths[componentIdx]
				if refs := ctx.compoundRefs[componentIdx]; refs > 0 {
					extractWork := compoundPrefixWidth + ctx.columnWidths[componentIdx]
					commonWork += candidateRows * float64(refs) * extractWork
				}
			}

			baseInput := hiddenRows * ctx.baseWidth
			// Every backfill prepares a PK filter. Rank candidates at one reader
			// without guessing the selected keys' physical locality.
			rankingBackfillWork = baseInput + regularIndexBackfillPrepareWork(hiddenRows, packedPKWidth, 1)
			if optimistic {
				// Unknown range bounds retain the optimistic per-key estimate.
				admissionBackfillWork = baseInput + hiddenRows*regularIndexPredicateRowWork
			} else {
				probeRows, lookupRows := ctx.backfillReadRows(hiddenRows, scanRows, sortedPK, prefixAccess)
				probeInput := max(baseInput, lookupRows*lookupOtherWidth+probeRows*pkWidth)
				admissionBackfillWork = probeInput + regularIndexBackfillPrepareWork(hiddenRows, packedPKWidth, ctx.localScanReaders())
				if !sortedPK {
					admissionBackfillWork += probeRows * regularIndexInSearchComparisons(hiddenRows) * regularIndexPredicateRowWork
				}
			}
			baseChildPredicates := hiddenRows * float64(len(ctx.node.FilterList)) * regularIndexPredicateRowWork
			joinFixed := regularIndexJoinFixedWork + ctx.outputWidth + float64(ctx.outputCols)*regularIndexPredicateRowWork
			joinRows := outputRows * (ctx.outputWidth + regularIndexPredicateRowWork)
			commonWork += baseChildPredicates + joinFixed + joinRows
		}

		rankingWork := hiddenScanInput + commonWork + rankingBackfillWork
		admissionWork := admissionScanInput + commonWork + admissionBackfillWork
		valid := !math.IsNaN(rankingWork) && !math.IsInf(rankingWork, 0) && rankingWork >= 0 &&
			!math.IsNaN(admissionWork) && !math.IsInf(admissionWork, 0) && admissionWork >= 0
		return rankingWork, admissionWork, valid
	}

	// Prefix-correlated output estimates cannot discount downstream extraction
	// or join materialization after candidate/residual work has been charged.
	outputCostRows := outputRows
	if hasCorrelatedPrefix {
		outputCostRows = max(outputCostRows, hiddenRows)
	}
	indexWork, rejectionWork, validWork := calculateWork(candidateRows, hiddenRows, outputCostRows, false)
	baseComparisonWork := ctx.baseWork
	if scanRows > ctx.baseRows {
		// Both alternatives materialize deferred columns on matching blocks.
		// baseWork already includes every column on the original estimate.
		extraHitRows := max(0, regularIndexBackfillInputRows(scanRows, hiddenRows)-ctx.baseRows)
		eagerRowWork := regularIndexPredicateRowWork // the single IN predicate
		for _, pos := range ctx.requiredCols {
			if ctx.filterRefs[pos] != 0 || !IsLateMaterializationCandidate(ctx.node.TableDef.Cols[pos].Typ) {
				eagerRowWork += ctx.columnWidths[pos]
			} else {
				baseComparisonWork += extraHitRows * ctx.columnWidths[pos]
			}
		}
		baseComparisonWork += (scanRows - ctx.baseRows) * eagerRowWork
	}
	if len(ctx.unknownRangeLowerSelectivities) > 0 && validWork {
		// Compare uncertainty intervals instead of the ranking point estimate. An
		// unbound leading range may be empty, while an unbound residual can reduce
		// hidden rows only when this candidate can evaluate it before backfill.
		// Retain every stage whose work is independent of the unknown values. The
		// base upper bound is a complete column-pruned table scan. Rejection is safe
		// only when the index lower bound still dominates that upper bound.
		lowerOutputRows := 0.0
		if shape == encodedRegularIndexCostIndexOnly {
			// The stable-branch lower estimate entails index-only output rows as
			// well as lookup rows. Keep the downstream decoding work for those rows
			// in the uncertainty lower bound.
			lowerOutputRows = lowerHiddenRows
		}
		_, rejectionWork, validWork = calculateWork(lowerCandidateRows, lowerHiddenRows, lowerOutputRows, true)
		baseComparisonWork = ctx.baseUpperWork
	}
	overBudget := shape == encodedRegularIndexCostBackfill && boundedLeading && ctx.backfillCapacityExceeded(budgetRows)
	compareCost := prefixAccess || ctx.node.Stats.TableCnt >= 50000 && (shape == encodedRegularIndexCostBackfill || len(idxDef.Parts) >= 2)
	shouldReject = !ctx.force && (overBudget || compareCost && validWork && rejectionWork >= baseComparisonWork)
	ctx.resetScratch()
	if !validWork {
		return 0, false, false
	}
	return indexWork, shouldReject, true
}

// shouldSkipEncodedIndexOnlyScan is the covering-scan entry to the common
// automatic regular-index cost check.
func (builder *QueryBuilder) shouldSkipEncodedIndexOnlyScan(
	idxDef *IndexDef,
	node *plan.Node,
	colRefCnt map[[2]int32]int,
	leadingPos []int32,
	keepResidualLeading bool,
) bool {
	return builder.shouldSkipEncodedRegularIndex(idxDef, node, colRefCnt, leadingPos, keepResidualLeading, encodedRegularIndexCostIndexOnly)
}

// shouldSkipEncodedRegularIndex compares encoded-key scan, extraction, and
// (for an index join) base-row backfill work with the column-pruned base scan.
// Small tables retain access-shape priority while known backfill capacity
// still applies. FORCE INDEX bypasses both cost and capacity rejection.
func (builder *QueryBuilder) shouldSkipEncodedRegularIndex(
	idxDef *IndexDef,
	node *plan.Node,
	colRefCnt map[[2]int32]int,
	leadingPos []int32,
	keepResidualLeading bool,
	shape encodedRegularIndexCostShape,
	workOut ...*float64,
) bool {
	costCtx := builder.newEncodedRegularIndexCostContext(node, colRefCnt)
	var residualLeadingPos []int32
	if keepResidualLeading {
		residualLeadingPos = leadingPos
	}
	work, skip, _ := costCtx.score(idxDef, leadingPos, residualLeadingPos, shape)
	if len(workOut) > 0 && workOut[0] != nil {
		*workOut[0] = work
	}
	return skip
}

type regularIndexOnlyMatch struct {
	filterIdx          []int32
	filterType         int
	leadingEqual       bool
	keySetSize         int
	keySetReservation  *indexKeySetReservation
	residualLeadingPos []int32
	cost               *encodedRegularIndexCostContext
	observation        *indexCostObservation
}

func (ctx *encodedRegularIndexCostContext) indexCoversRequiredColumns(idxDef *IndexDef) bool {
	for _, part := range idxDef.Parts {
		colPos, ok := ctx.node.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
		if !ok || colPos < 0 || int(colPos) >= len(ctx.coveredCols) {
			for _, touched := range ctx.touchedCovered {
				ctx.coveredCols[touched] = false
			}
			ctx.touchedCovered = ctx.touchedCovered[:0]
			return false
		}
		if !ctx.coveredCols[colPos] {
			ctx.coveredCols[colPos] = true
			ctx.touchedCovered = append(ctx.touchedCovered, colPos)
		}
	}
	covered := true
	for _, colPos := range ctx.requiredCols {
		if !ctx.coveredCols[colPos] {
			covered = false
			break
		}
	}
	for _, touched := range ctx.touchedCovered {
		ctx.coveredCols[touched] = false
	}
	ctx.touchedCovered = ctx.touchedCovered[:0]
	return covered
}

// matchRegularIndexOnlyScans keeps the historical match first, then lets one
// logical-prefix alternative compete on cost. A rejected alternative must not
// suppress the historical fallback; equal costs retain the first match.
func (builder *QueryBuilder) matchRegularIndexOnlyScans(idxDef *IndexDef, node *plan.Node, costCtx *encodedRegularIndexCostContext, allowKeySet ...bool) (matches [2]*regularIndexOnlyMatch) {
	if idxDef == nil || len(idxDef.Parts) == 0 || node == nil || node.TableDef == nil {
		return matches
	}
	if len(allowKeySet) > 0 && allowKeySet[0] &&
		!indexUnsafeForRead(idxDef, node.TableDef) && !regularIndexHasDeclaredPrefix(idxDef) &&
		functionalIndexColumn(node.TableDef, idxDef) == nil && regularIndexFiltersHaveStableEvaluation(node) &&
		costCtx.indexCoversRequiredColumns(idxDef) {
		if filterIdx, keySetSize := costCtx.matchUniqueKeySet(idxDef); len(filterIdx) > 0 {
			matches[0] = &regularIndexOnlyMatch{
				filterIdx: filterIdx, filterType: KeySetIndexCondition,
				leadingEqual: true, keySetSize: keySetSize,
			}
			return matches
		}
	}
	matches[0], _ = builder.matchRegularIndexOnlyScan(idxDef, node, costCtx)
	col, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[0])]
	if !ok || col < 0 || int(col) >= len(costCtx.firstPrefixes) {
		return matches
	}
	prefix := costCtx.firstPrefixes[col]
	if prefix >= 0 && prefix != costCtx.firstFilters[col] {
		matches[1], _ = builder.matchRegularIndexOnlyScanWithLeadingFilter(idxDef, node, costCtx, prefix)
	}
	return matches
}

func (builder *QueryBuilder) matchRegularIndexOnlyScan(idxDef *IndexDef, node *plan.Node, costCtx *encodedRegularIndexCostContext) (*regularIndexOnlyMatch, bool) {
	if idxDef == nil || len(idxDef.Parts) == 0 || node == nil || node.TableDef == nil {
		return nil, false
	}
	col, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[0])]
	if !ok || col < 0 || int(col) >= len(costCtx.firstFilters) {
		return nil, false
	}
	return builder.matchRegularIndexOnlyScanWithLeadingFilter(idxDef, node, costCtx, costCtx.firstFilters[col])
}

func (builder *QueryBuilder) matchRegularIndexSuffixRange(
	idxDef *IndexDef,
	node *plan.Node,
	costCtx *encodedRegularIndexCostContext,
	partPos int,
) []int32 {
	numKeyParts := len(idxDef.Parts)
	if !idxDef.Unique {
		numKeyParts--
	}
	if partPos < 1 || partPos >= numKeyParts {
		return nil
	}
	colPos, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[partPos])]
	if !ok || colPos < 0 || int(colPos) >= len(costCtx.rangeFilters) {
		return nil
	}

	lowerPos, upperPos := costCtx.lowerFilters[colPos], costCtx.upperFilters[colPos]
	if lowerPos >= 0 && upperPos >= 0 {
		if builder.regularIndexRangeFunctionsUsableAtPart(
			idxDef, node.TableDef, partPos,
			node.FilterList[lowerPos].GetF(), node.FilterList[upperPos].GetF(), true,
		) {
			return []int32{lowerPos, upperPos}
		}
		return nil
	}
	for _, filterPos := range costCtx.rangeFilters[colPos] {
		fn := node.FilterList[filterPos].GetF()
		if fn == nil {
			continue
		}
		switch fn.Func.ObjName {
		case ">", ">=", "<", "<=", "between", "in_range":
		default:
			continue
		}
		if !builder.regularIndexRangeFunctionsUsableAtPart(idxDef, node.TableDef, partPos, fn, nil, true) {
			continue
		}
		return []int32{filterPos}
	}
	return nil
}

func (builder *QueryBuilder) matchRegularIndexOnlyScanWithLeadingFilter(
	idxDef *IndexDef,
	node *plan.Node,
	costCtx *encodedRegularIndexCostContext,
	firstFilter int32,
) (*regularIndexOnlyMatch, bool) {
	if idxDef == nil || len(idxDef.Parts) == 0 || node == nil || node.TableDef == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 {
		return nil, false
	}
	if indexUnsafeForRead(idxDef, node.TableDef) {
		return nil, false
	}
	if regularIndexHasDeclaredPrefix(idxDef) {
		return nil, false
	}
	if functionalIndexColumn(node.TableDef, idxDef) != nil {
		return nil, false
	}
	if !costCtx.indexCoversRequiredColumns(idxDef) {
		return nil, false
	}

	leadingColPos, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[0])]
	if !ok || leadingColPos < 0 || int(leadingColPos) >= len(costCtx.firstFilters) {
		return nil, false
	}
	if firstFilter < 0 {
		return nil, false
	}
	leadingEqual := costCtx.filterTypes[firstFilter] == EqualIndexCondition
	leadingPos := []int32{firstFilter}
	filterType := NonEqualIndexCondition
	if leadingEqual {
		if !builder.regularIndexEqualityUsable(idxDef, node.TableDef, node.FilterList[firstFilter].GetF(), 0) {
			return nil, false
		}
		filterType = EqualIndexCondition
		for partPos := 1; partPos < len(idxDef.Parts); partPos++ {
			colPos, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[partPos])]
			if !ok || colPos < 0 || int(colPos) >= len(costCtx.firstEquals) {
				break
			}
			filterPos := costCtx.firstEquals[colPos]
			if filterPos < 0 || !builder.regularIndexEqualityUsable(
				idxDef, node.TableDef, node.FilterList[filterPos].GetF(), partPos,
			) {
				break
			}
			leadingPos = append(leadingPos, filterPos)
		}
		if regularIndexFiltersHaveStableEvaluation(node) {
			if suffix := builder.matchRegularIndexSuffixRange(idxDef, node, costCtx, len(leadingPos)); len(suffix) > 0 {
				leadingPos = append(leadingPos, suffix...)
				filterType = CompositeRangeIndexCondition
			}
		}
	} else {
		lowerPos := costCtx.lowerFilters[leadingColPos]
		upperPos := costCtx.upperFilters[leadingColPos]
		if lowerPos >= 0 && upperPos >= 0 &&
			(firstFilter == lowerPos || firstFilter == upperPos) &&
			builder.regularIndexRangeFunctionsUsable(
				idxDef, node.TableDef,
				node.FilterList[lowerPos].GetF(), node.FilterList[upperPos].GetF(), true,
			) {
			leadingPos = []int32{lowerPos, upperPos}
			filterType = RangeIndexCondition
		}
	}
	if costCtx.filterFacts[firstFilter].logicalPrefix && !costCtx.prefixStatsUsable(firstFilter) {
		return nil, false
	}

	numParts := len(idxDef.Parts)
	if idxDef.Unique {
		if filterType == CompositeRangeIndexCondition {
			if !hintedIndexContainsQualifyingRows(idxDef, node) {
				return nil, false
			}
		} else if leadingEqual && len(leadingPos) < numParts {
			return nil, false
		}
		if !leadingEqual && numParts > 1 {
			return nil, false
		}
	}

	if !leadingEqual {
		firstFn := node.FilterList[leadingPos[0]].GetF()
		var secondFn *plan.Function
		allowUnsafeRange := false
		if filterType == RangeIndexCondition {
			secondFn = node.FilterList[leadingPos[1]].GetF()
			allowUnsafeRange = true
		}
		if !builder.regularIndexRangeFunctionsUsable(idxDef, node.TableDef, firstFn, secondFn, allowUnsafeRange) {
			return nil, false
		}
	}
	numKeyParts := numParts
	if !idxDef.Unique {
		numKeyParts--
	}
	if numKeyParts == 0 {
		return nil, false
	}
	residualLeadingPos := indexOnlyResidualLeadingFilterPositionsForPrefix(
		idxDef, node.TableDef, node.FilterList, leadingPos,
		indexOnlyLookupWillUsePrefixComparison(idxDef, node.FilterList, leadingPos, filterType, leadingEqual),
	)
	if filterType == CompositeRangeIndexCondition {
		// Keep the SQL suffix predicate as an exact row-side oracle. The encoded
		// lookup owns candidate pruning; the residual owns SQL comparison semantics.
		for _, pos := range leadingPos {
			needsExactRecheck := costCtx.filterTypes[pos] == NonEqualIndexCondition ||
				indexFilterUsesPrefixAmbiguousStringColumn(node.TableDef, node.FilterList[pos])
			if needsExactRecheck && !slices.Contains(residualLeadingPos, pos) {
				residualLeadingPos = append(residualLeadingPos, pos)
			}
		}
	}
	return &regularIndexOnlyMatch{
		filterIdx: leadingPos, filterType: filterType, leadingEqual: leadingEqual,
		residualLeadingPos: residualLeadingPos,
	}, true
}

func (builder *QueryBuilder) applyRegularIndexOnlyScan(idxDef *IndexDef, node *plan.Node, idxColMap map[[2]int32]*plan.Expr, scanSnapshot *Snapshot, match *regularIndexOnlyMatch) (int32, error) {
	indexNode, err := builder.buildRegularIndexOnlyScan(idxDef, node, idxColMap, scanSnapshot, match)
	if err != nil || indexNode == nil {
		return -1, err
	}
	id := builder.appendRegularIndexOnlyScan(node, indexNode)
	if match.observation != nil {
		builder.qry.Nodes[id].Stats.ForceOneCN = true
	}
	return id, nil
}

// Optional key-set candidates may decline an ordinary resolution or encoding
// error and try another access path. Cancellation and deadlines remain fatal.
func keySetPlanningControlError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if context.Cause(ctx) != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return regularIndexPlanningError(ctx, err)
	}
	return nil
}

// regularIndexPlanningError preserves a substantive error and the request's
// cancellation cause when an error wraps the context's cancellation sentinel.
func regularIndexPlanningError(ctx context.Context, err error) error {
	if ctx == nil {
		return err
	}
	cause := context.Cause(ctx)
	if cause == nil {
		return err
	}
	stop := ctx.Err()
	if err == nil || err == stop {
		return cause
	}
	if errors.Is(err, stop) && !errors.Is(err, cause) {
		return errors.Join(err, cause)
	}
	return err
}

// buildRegularIndexColumnMap constructs a private physical index mapping. Each
// caller owns its publication and the surrounding scan-construction contract.
func buildRegularIndexColumnMap(
	ctx context.Context, source *plan.Node, index *IndexDef, hidden *plan.TableDef, leading *plan.Expr, tag int32,
) (map[[2]int32]*plan.Expr, bool, error) {
	if ctx == nil || source == nil || source.TableDef == nil || source.TableDef.Pkey == nil || len(source.BindingTags) == 0 ||
		index == nil || len(index.Parts) == 0 || hidden == nil || leading == nil || leading.GetCol() == nil {
		return nil, false, nil
	}
	if err := context.Cause(ctx); err != nil {
		return nil, false, err
	}
	mapping := make(map[[2]int32]*plan.Expr, len(index.Parts))
	for i, part := range index.Parts {
		if err := context.Cause(ctx); err != nil {
			return nil, false, err
		}
		name := catalog.ResolveAlias(part)
		pos, ok := source.TableDef.Name2ColIndex[name]
		if !ok || pos < 0 || int(pos) >= len(source.TableDef.Cols) || source.TableDef.Cols[pos] == nil {
			return nil, false, nil
		}
		key := [2]int32{source.BindingTags[0], pos}
		switch {
		case len(index.Parts) == 1:
			mapping[key] = leading
		case name == source.TableDef.Pkey.PkeyColName:
			if len(hidden.Cols) < 2 || hidden.Cols[1] == nil {
				return nil, false, nil
			}
			mapping[key] = GetColExpr(hidden.Cols[1].Typ, tag, 1)
		default:
			value, err := MakeSerialExtractExpr(ctx, DeepCopyExpr(leading), source.TableDef.Cols[pos].Typ, int64(i))
			if err != nil {
				return nil, false, err
			}
			mapping[key] = value
		}
	}
	return mapping, true, nil
}

// 先构造、后发布，使多分支访问在任一分支失败时仍保留完整原计划。
func (builder *QueryBuilder) buildRegularIndexOnlyScan(
	idxDef *IndexDef, node *plan.Node, idxColMap map[[2]int32]*plan.Expr,
	scanSnapshot *Snapshot, match *regularIndexOnlyMatch,
) (result *plan.Node, err error) {
	necessary := match.observation != nil
	defer func() {
		if result == nil {
			ctx := builder.compCtx.GetContext()
			if necessary && ctx != nil {
				if cause := context.Cause(ctx); cause != nil {
					err = cause
				}
			} else if !necessary {
				err = regularIndexPlanningError(ctx, err)
			}
		}
	}()
	var resolver CompilerContext
	var hidden TableResolution
	access := match.observation
	if necessary {
		if node.QueryPublicationRef != 0 ||
			access.budget <= 0 || access.scan != node || match.cost == nil || match.cost.node != node || idxColMap == nil || node.ObjRef == nil ||
			node.TableDef == nil || node.Stats == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 || len(node.ProjectList) != 0 ||
			node.NodeId < 0 || int(node.NodeId) >= len(builder.ctxByNode) || builder.qry.Nodes[node.NodeId] != node ||
			!match.cost.indexCoversRequiredColumns(idxDef) || builder.nextBindTag == math.MaxInt32 {
			return nil, nil
		}
		resolver = builder.borrowingCompiler()
		if resolver == nil || !resolver.BorrowedTableStillCurrent(builder.compCtx.GetProcess(), access.borrow) || !builder.planningInput.intent.MatchesProcess(builder.compCtx.GetProcess()) {
			return nil, nil
		}
	}
	// Ordinary access allocates and resolves at its established error boundary.
	// Necessary access reserves a private tag until its final publication proof.
	idxTag := builder.nextBindTag + 1
	if !necessary {
		idxTag = builder.genNewBindTag()
	}
	var idxObjRef *plan.ObjectRef
	var idxTableDef *plan.TableDef
	if necessary {
		idxObjRef, idxTableDef, err = resolver.ResolveIndexTableByRef(node.ObjRef, idxDef.IndexTableName, scanSnapshot, &hidden)
	} else {
		idxObjRef, idxTableDef, err = builder.resolveRegularScanIndex(node, idxDef, scanSnapshot)
	}
	if err != nil {
		return nil, err
	}
	if idxObjRef == nil || idxTableDef == nil || len(idxTableDef.Cols) < 2 ||
		idxTableDef.Cols[0] == nil || idxTableDef.Cols[1] == nil {
		if necessary || node.QueryPublicationRef != 0 {
			return nil, nil
		}
		return nil, moerr.NewInternalError(builder.GetContext(), "missing regular index table metadata")
	}
	if match.filterType == KeySetIndexCondition {
		if match.keySetReservation == nil || !match.keySetReservation.budget.revalidate(
			node.FilterList, match.filterIdx, match.keySetReservation.work,
			builder.indexKeySetCostStats(node.Stats), builder.scanHintsForceIndexes(node),
		) {
			return nil, nil
		}
	}
	var hint *plan.Expr
	if necessary {
		proc := builder.compCtx.GetProcess()
		if builder.borrowingCompiler() != resolver || idxObjRef.Obj <= 0 || uint64(idxObjRef.Obj) != idxTableDef.TblId ||
			idxObjRef.PubInfo != nil || idxObjRef.SubscriptionName != "" || IsSnapshotValid(idxObjRef.Snapshot) || idxTableDef.IsTemporary ||
			hidden.Borrow == nil || !resolver.BorrowedTableStillCurrent(proc, hidden.Borrow) {
			return nil, nil
		}
		comparison, ok, cause := indexCandidateOperands(builder.GetContext(), builder.qry, node.NodeId, idxDef, 0)
		if cause != nil || !ok {
			return nil, cause
		}
		hint, ok, err = makeNecessaryIndexHint(builder.GetContext(), comparison, idxDef, idxTableDef, idxTag)
		if err != nil || !ok {
			return nil, err
		}
		for _, col := range idxTableDef.Cols {
			if col == nil {
				return nil, nil
			}
		}
	} else if match.cost != nil {
		useBase, cause := builder.observedBaseCheaper(node, idxDef, match)
		if cause != nil || useBase {
			return nil, cause
		}
	}
	leadingColExpr := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	if necessary {
		leadingColExpr.GetCol().Name = idxTableDef.Cols[0].Name
	}
	var leading *plan.Expr
	if !necessary {
		if match.filterType == KeySetIndexCondition {
			leading = builder.replaceKeySetCondition(idxDef, node.FilterList, match.filterIdx, idxTag, idxTableDef)
			if leading == nil {
				return nil, nil
			}
		} else if match.filterType == RangeIndexCondition {
			leading, err = builder.replaceRangePairCondition(idxDef, node.FilterList, match.filterIdx, idxTag, idxTableDef)
		} else if match.filterType == CompositeRangeIndexCondition {
			leading, err = builder.replaceCompositeRangeCondition(idxDef, node.FilterList, match.filterIdx, idxTag, idxTableDef)
		} else {
			leading, err = builder.replaceLeadingFilter(idxDef, node.FilterList, match.filterIdx, match.leadingEqual, idxTag, idxTableDef)
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			return nil, nil
		} // Existing ordinary optional-binding behavior.
	}
	var mappingCtx context.Context
	if len(idxDef.Parts) == 1 && !necessary {
		mappingCtx = builder.compCtx.GetContext()
		if mappingCtx == nil {
			mappingCtx = context.Background()
		}
	} else {
		mappingCtx = builder.GetContext()
	}
	mapping, ok, cause := buildRegularIndexColumnMap(mappingCtx, node, idxDef, idxTableDef, leadingColExpr, idxTag)
	if cause != nil {
		return nil, cause
	}
	if !ok {
		return nil, nil
	}
	filters := make([]*plan.Expr, 0, 1+len(node.FilterList)+len(match.residualLeadingPos))
	if necessary {
		for _, filter := range node.FilterList {
			if !indexResidualColumnsMapped(filter, mapping) {
				return nil, nil
			}
			filters = append(filters, replaceColumnsForExpr(DeepCopyExpr(filter), mapping))
		}
		valid, cause := access.provider.VerifyIndexPair(builder.GetContext(), access.borrow.Read, engine.IndexPairCheck{
			BaseRef: node.ObjRef, HiddenRef: idxObjRef, BaseFull: access.full, BaseScan: node.TableDef, HiddenFull: idxTableDef, Index: idxDef, Column: access.column,
			Hidden: hidden.Borrow.Relation, HiddenRead: hidden.Borrow.Read}, &access.budget)
		if cause != nil {
			return nil, cause
		}
		proc := builder.compCtx.GetProcess()
		if !valid || access.budget <= 0 || builder.nextBindTag != idxTag-1 || builder.qry.Nodes[node.NodeId] != node ||
			builder.borrowingCompiler() != resolver || access.borrow.Read.Op != proc.GetTxnOperator() ||
			!resolver.BorrowedTableStillCurrent(proc, access.borrow) || !resolver.BorrowedTableStillCurrent(proc, hidden.Borrow) ||
			!builder.planningInput.intent.MatchesProcess(proc) {
			return nil, nil
		}
		if cause := context.Cause(builder.GetContext()); cause != nil {
			return nil, cause
		}
		builder.genNewBindTag()
	} else {
		if cause := regularIndexPlanningError(builder.compCtx.GetContext(), nil); cause != nil {
			return nil, cause
		}
		// Preserve existing remaps from the caller when rewriting ordinary filters.
		for key, value := range mapping {
			idxColMap[key] = value
		}
		filters = append(filters, leading)
		for _, idx := range match.residualLeadingPos {
			residual := replaceColumnsForExpr(DeepCopyExpr(node.FilterList[idx]), idxColMap)
			residual.Selectivity = 1
			filters = append(filters, residual)
		}
		for idx, filter := range node.FilterList {
			if !slices.Contains(match.filterIdx, int32(idx)) {
				filters = append(filters, replaceColumnsForExpr(filter, idxColMap))
			}
		}
	}
	if necessary {
		for key, value := range mapping {
			idxColMap[key] = value
		}
	}
	result = makeRegularIndexOnlyScan(node, idxDef, &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: idxTableDef, ObjRef: idxObjRef,
		FilterList: filters, Limit: node.Limit, Offset: node.Offset, BindingTags: []int32{idxTag}, ScanSnapshot: node.ScanSnapshot})
	if necessary {
		result.BlockFilterList = []*plan.Expr{hint}
		result.IndexScanInfo.RequiresCapturedExecution = true
	}
	return result, nil
}

// observedBaseCheaper is a final-phase refinement of an ordinary scored winner.
// Its caller has already performed the mandatory hidden-table resolution.
func (builder *QueryBuilder) observedBaseCheaper(node *plan.Node, index *IndexDef, match *regularIndexOnlyMatch) (bool, error) {
	ctx := builder.GetContext()
	if !builder.indexObservationAllowed(node.NodeId, true) || len(node.FilterList) != 1 || len(node.BlockFilterList) != 1 || len(match.filterIdx) != 1 || match.filterIdx[0] != 0 ||
		match.cost == nil || !match.cost.valid || node.NodeId < 0 || int(node.NodeId) >= len(builder.qry.Nodes) || builder.qry.Nodes[node.NodeId] != node {
		return false, nil
	}
	comparison, ok := analyzeIndexComparison(ctx, node.FilterList[0])
	if !ok || comparison.domain != indexComparisonRaw || !makeTypeByPlan2Expr(comparison.column).IsIntOrUint() || comparison.bound.GetLit() == nil ||
		!indexComparisonMatches(node, index, comparison) || !match.cost.indexCoversRequiredColumns(index) {
		return false, nil
	}
	if _, _, valid := match.cost.score(index, match.filterIdx, match.residualLeadingPos, encodedRegularIndexCostIndexOnly); !valid {
		return false, nil
	}
	access, err := builder.observeIndexCost(node.NodeId, match.cost)
	if cause := context.Cause(ctx); cause != nil {
		return false, cause
	}
	if err != nil || access == nil {
		return false, nil
	}
	estimate := access.estimate
	// The refinement must not make an existing winner look cheaper by reducing
	// its established filter or output estimate.
	estimate.selectivity = max(estimate.selectivity, node.FilterList[0].Selectivity)
	estimate.outputRows = max(estimate.outputRows, match.cost.outputRows)
	cost := *match.cost
	cost.baseWork = access.baseWork
	work, _, valid := cost.scoreWithEstimate(index, match.filterIdx, match.residualLeadingPos, encodedRegularIndexCostIndexOnly, &estimate)
	return valid && access.baseWork < work, nil
}

func makeRegularIndexOnlyScan(source *plan.Node, index *IndexDef, scan *plan.Node) *plan.Node {
	scan.ParentObjRef = source.ObjRef
	scan.QueryPublicationRef = source.QueryPublicationRef
	scan.IndexScanInfo = plan.IndexScanInfo{IsIndexScan: true, IndexName: index.IndexName,
		BelongToTable: source.ObjRef.ObjName, Parts: slices.Clone(index.Parts),
		IsUnique: index.Unique, IndexTableName: index.IndexTableName}
	return scan
}

// nameRegularIndexOnlyScan records the source binding independently of the
// physical column names used by text EXPLAIN and scan consumers.
func (builder *QueryBuilder) nameRegularIndexOnlyScan(source, scan *plan.Node) {
	tag := scan.BindingTags[0]
	builder.addNameByColRef(tag, scan.TableDef)
	sourceTag := source.BindingTags[0]
	if alias, ok := builder.scanTableAliasByTag[sourceTag]; ok {
		builder.scanTableAliasByTag[tag] = alias
		return
	}
	var tableName string
	if ctx := builder.ctxByNode[source.NodeId]; ctx != nil {
		if binding := ctx.bindingByTag[sourceTag]; binding != nil {
			tableName = binding.table
		}
	}
	if tableName == "" && len(source.TableDef.Cols) > 0 {
		tableName = qualifiedColumnTableName(builder.nameByColRef[[2]int32{sourceTag, 0}], source.TableDef.Cols[0].Name)
	}
	if tableName != "" {
		builder.scanTableAliasByTag[tag] = tableName
	}
}

// appendRegularIndexOnlyScan publishes an already constructed scan.
func (builder *QueryBuilder) appendRegularIndexOnlyScan(source, scan *plan.Node) int32 {
	builder.nameRegularIndexOnlyScan(source, scan)
	id := builder.appendNode(scan, builder.ctxByNode[source.NodeId])
	builder.inheritIndexHints(id, source.NodeId)
	forceScanNodeStatsTP(id, builder)
	return id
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
	idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(node.ObjRef, idxDef.IndexTableName, scanSnapshot, nil)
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

	builder.inheritScanTableAlias(node.BindingTags[0], idxTag)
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
		TableDef:      idxTableDef,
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
	if fn == nil || fn.Func == nil || len(fn.Args) < 2 || fn.Args[0] == nil || fn.Args[1] == nil ||
		isJSONNumericComparisonArgs(fn.Args) {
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

// regularIndexRangeFunctionsUsable is the shared semantic gate for a range
// lookup against one physical regular index. Direct unique keys compare values
// in their declared type and need no serialized-key restrictions. Composite
// keys must encode every DECIMAL bound losslessly; a lone <= or > is unsafe
// because the persisted key has a longer suffix. Opposing paired bounds may
// use those operators because replaceRangePairCondition emits one bounded
// prefix range.
func (builder *QueryBuilder) regularIndexRangeFunctionsUsable(
	idxDef *IndexDef,
	tableDef *plan.TableDef,
	first *plan.Function,
	second *plan.Function,
	allowUnsafeRange bool,
) bool {
	return builder.regularIndexRangeFunctionsUsableAtPart(idxDef, tableDef, 0, first, second, allowUnsafeRange)
}

func (builder *QueryBuilder) regularIndexRangeFunctionsUsableAtPart(
	idxDef *IndexDef,
	tableDef *plan.TableDef,
	partPos int,
	first *plan.Function,
	second *plan.Function,
	allowUnsafeRange bool,
) bool {
	if idxDef == nil || tableDef == nil || partPos < 0 || partPos >= len(idxDef.Parts) || first == nil {
		return false
	}
	if first.Func.ObjName == "prefix_eq" {
		if !logicalPrefixOnTable(first, tableDef) {
			return false
		}
		lowered, ok := stringPrefixRange(builder.GetContext(), first)
		return ok && second == nil && builder.regularIndexRangeFunctionsUsableAtPart(idxDef, tableDef, partPos, lowered.GetF(), nil, false)
	}

	if !indexTableStoresSerializedKey(idxDef) {
		// A pair may be rebound as IN_RANGE, which compares raw values and
		// cannot convert mixed DATETIME/TIMESTAMP operands.
		return partPos == 0 && (second == nil || !mixedTemporalIndexComparison(first) && !mixedTemporalIndexComparison(second))
	}
	indexedColPos, ok := tableDef.Name2ColIndex[catalog.ResolveAlias(idxDef.Parts[partPos])]
	if !ok || indexedColPos < 0 || int(indexedColPos) >= len(tableDef.Cols) {
		return false
	}
	indexedPartType := tableDef.Cols[indexedColPos].Typ
	if !serializedIndexComparisonUsable(builder.GetContext(), first, indexedPartType) ||
		(second != nil && !serializedIndexComparisonUsable(builder.GetContext(), second, indexedPartType)) {
		return false
	}
	if !allowUnsafeRange && (hasUnsafeRangeOp(first) || (second != nil && hasUnsafeRangeOp(second))) {
		return false
	}
	return true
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

func rangeFilterColumnType(fn *plan.Function) (plan.Type, bool) {
	if len(fn.Args) < 2 {
		return plan.Type{}, false
	}
	if fn.Args[0].GetCol() != nil && isRuntimeConstExpr(fn.Args[1]) {
		return fn.Args[0].Typ, true
	}
	if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
		return fn.Args[1].Typ, true
	}
	return plan.Type{}, false
}

func (builder *QueryBuilder) replaceRangePairCondition(idxDef *IndexDef, filterList []*plan.Expr, filterIdx []int32, idxTag int32, idxTableDef *plan.TableDef) (*plan.Expr, error) {
	numParts := len(idxDef.Parts)
	lowerFn := filterList[filterIdx[0]].GetF()
	upperFn := filterList[filterIdx[1]].GetF()
	if numParts == 1 && (mixedTemporalIndexComparison(lowerFn) || mixedTemporalIndexComparison(upperFn)) {
		return nil, moerr.NewInternalError(builder.GetContext(), "unsupported mixed temporal index range pair")
	}

	lowerOp := canonicalRangeOp(lowerFn)
	upperOp := canonicalRangeOp(upperFn)

	colExpr := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	colExpr.GetCol().Name = idxTableDef.Cols[0].Name
	lowerVal := DeepCopyExpr(rangeFilterConstValue(lowerFn))
	upperVal := DeepCopyExpr(rangeFilterConstValue(upperFn))

	compositeFilterSel := filterList[filterIdx[0]].Selectivity * filterList[filterIdx[1]].Selectivity

	if numParts > 1 {
		lowerType, lowerOK := rangeFilterColumnType(lowerFn)
		upperType, upperOK := rangeFilterColumnType(upperFn)
		if !lowerOK || !upperOK {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing index range column")
		}
		var err error
		lowerVal, err = normalizeIndexComparisonBound(builder.GetContext(), lowerVal, lowerType)
		if err != nil {
			return nil, err
		}
		upperVal, err = normalizeIndexComparisonBound(builder.GetContext(), upperVal, upperType)
		if err != nil {
			return nil, err
		}
		serialFunc := indexTableComparisonSerialFunc()
		lowerVal, err = BindFuncExprImplByPlanExpr(builder.GetContext(), serialFunc, []*plan.Expr{lowerVal})
		if err != nil {
			return nil, err
		}
		upperVal, err = BindFuncExprImplByPlanExpr(builder.GetContext(), serialFunc, []*plan.Expr{upperVal})
		if err != nil {
			return nil, err
		}
	}

	if lowerOp == ">=" && upperOp == "<=" {
		funcName := "between"
		if numParts > 1 {
			funcName = "prefix_between"
		}
		expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, []*plan.Expr{colExpr, lowerVal, upperVal})
		if err != nil {
			return nil, err
		}
		expr.Selectivity = compositeFilterSel
		return expr, nil
	}

	var flag uint8
	if lowerOp == ">" {
		flag |= 1
	}
	if upperOp == "<" {
		flag |= 2
	}
	if numParts > 1 && indexFunctionComparesByteStringColumn(lowerFn) {
		// See replaceNonEqualCondition: make the prefix condition a candidate
		// superset when the original lower bound is open.
		flag &^= 1
	}
	funcName := "in_range"
	if numParts > 1 {
		funcName = "prefix_in_range"
	}
	expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, []*plan.Expr{colExpr, lowerVal, upperVal, MakePlan2Uint8ConstExprWithType(flag)})
	if err != nil {
		return nil, err
	}
	expr.Selectivity = compositeFilterSel
	return expr, nil
}

// replaceCompositeRangeCondition bounds an equality prefix by a range on the
// next key part. The prefix endpoint keeps the lookup inside that equality
// group while the full endpoint supplies the suffix bound.
func (builder *QueryBuilder) replaceCompositeRangeCondition(
	idxDef *IndexDef,
	filterList []*plan.Expr,
	filterIdx []int32,
	idxTag int32,
	idxTableDef *plan.TableDef,
) (*plan.Expr, error) {
	if idxDef == nil || idxTableDef == nil || len(idxTableDef.Cols) == 0 || len(filterIdx) < 2 {
		return nil, moerr.NewInternalError(builder.GetContext(), "invalid composite index range")
	}

	suffixStart := len(filterIdx) - 1
	if len(filterIdx) >= 3 {
		firstPos, secondPos := filterIdx[len(filterIdx)-2], filterIdx[len(filterIdx)-1]
		if firstPos >= 0 && secondPos >= 0 && int(firstPos) < len(filterList) && int(secondPos) < len(filterList) {
			firstCol, firstLower := classifyRangeBound(filterList[firstPos].GetF())
			secondCol, secondLower := classifyRangeBound(filterList[secondPos].GetF())
			if firstCol != nil && secondCol != nil && firstLower != secondLower &&
				firstCol.RelPos == secondCol.RelPos && firstCol.ColPos == secondCol.ColPos {
				suffixStart = len(filterIdx) - 2
			}
		}
	}
	if suffixStart < 1 || suffixStart >= len(idxDef.Parts) {
		return nil, moerr.NewInternalError(builder.GetContext(), "invalid composite index range prefix")
	}

	lookupFilters := make([]*plan.Expr, len(filterIdx))
	prefixArgs := make([]*plan.Expr, suffixStart)
	selectivity := 1.0
	for i, pos := range filterIdx {
		if pos < 0 || int(pos) >= len(filterList) {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid composite index range filter")
		}
		filter := filterList[pos]
		column := indexComparisonColumn(filter.GetF())
		if column == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing composite index range column")
		}
		normalized, err := normalizeSerializedIndexComparison(builder.GetContext(), filter, column.Typ)
		if err != nil {
			return nil, err
		}
		lookupFilters[i] = normalized
		selectivity *= filter.Selectivity
		if i < suffixStart {
			if normalized.GetF() == nil || normalized.GetF().Func.ObjName != "=" {
				return nil, moerr.NewInternalError(builder.GetContext(), "invalid composite index equality prefix")
			}
			value := rangeFilterConstValue(normalized.GetF())
			if value == nil {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing composite index equality bound")
			}
			prefixArgs[i], err = builder.makeIndexLookupPartExpr(idxDef, i, value)
			if err != nil {
				return nil, err
			}
		}
	}

	ctx := builder.GetContext()
	serialFunc := indexTableComparisonSerialFunc()
	prefix, err := BindFuncExprImplByPlanExpr(ctx, serialFunc, DeepCopyExprList(prefixArgs))
	if err != nil {
		return nil, err
	}
	bindBound := func(value *plan.Expr) (*plan.Expr, error) {
		args := append(DeepCopyExprList(prefixArgs), DeepCopyExpr(value))
		return BindFuncExprImplByPlanExpr(ctx, serialFunc, args)
	}
	physical := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
	physical.GetCol().Name = idxTableDef.Cols[0].Name
	fullKey := suffixStart == len(idxDef.Parts)-1

	var result *plan.Expr
	suffixFilters := lookupFilters[suffixStart:]
	if len(suffixFilters) == 1 {
		fn := suffixFilters[0].GetF()
		switch fn.Func.ObjName {
		case "between", "in_range":
			left, err := bindBound(fn.Args[1])
			if err != nil {
				return nil, err
			}
			right, err := bindBound(fn.Args[2])
			if err != nil {
				return nil, err
			}
			if fn.Func.ObjName == "between" {
				name := "prefix_between"
				if fullKey {
					name = "between"
				}
				result, err = BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{physical, left, right})
			} else {
				name := "prefix_in_range"
				flag := DeepCopyExpr(fn.Args[3])
				if fullKey {
					name = "in_range"
				} else if indexFunctionComparesByteStringColumn(fn) {
					flag = closePrefixRangeLowerBound(flag)
				}
				result, err = BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{physical, left, right, flag})
			}
			if err != nil {
				return nil, err
			}
		default:
			op := canonicalRangeOp(fn)
			value := rangeFilterConstValue(fn)
			if value == nil {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing composite index range bound")
			}
			bound, err := bindBound(value)
			if err != nil {
				return nil, err
			}
			var left, right *plan.Expr
			var flag uint8
			switch op {
			case "<":
				left, right, flag = prefix, bound, 2
			case "<=":
				left, right = prefix, bound
			case ">":
				left, right, flag = bound, prefix, 1
			case ">=":
				left, right = bound, prefix
			default:
				return nil, moerr.NewInternalError(builder.GetContext(), "unsupported composite index range operator")
			}
			if indexFunctionComparesByteStringColumn(fn) {
				flag &^= 1
			}
			result, err = BindFuncExprImplByPlanExpr(ctx, "prefix_in_range", []*plan.Expr{
				physical, left, right, MakePlan2Uint8ConstExprWithType(flag),
			})
			if err != nil {
				return nil, err
			}
		}
	} else if len(suffixFilters) == 2 {
		lowerFn, upperFn := suffixFilters[0].GetF(), suffixFilters[1].GetF()
		if _, lower := classifyRangeBound(lowerFn); !lower {
			lowerFn, upperFn = upperFn, lowerFn
		}
		lowerValue := rangeFilterConstValue(lowerFn)
		upperValue := rangeFilterConstValue(upperFn)
		if lowerValue == nil || upperValue == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing composite index range pair")
		}
		left, err := bindBound(lowerValue)
		if err != nil {
			return nil, err
		}
		right, err := bindBound(upperValue)
		if err != nil {
			return nil, err
		}
		lowerOp, upperOp := canonicalRangeOp(lowerFn), canonicalRangeOp(upperFn)
		if lowerOp == ">=" && upperOp == "<=" {
			name := "prefix_between"
			if fullKey {
				name = "between"
			}
			result, err = BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{physical, left, right})
		} else {
			var flag uint8
			if lowerOp == ">" {
				flag |= 1
			}
			if upperOp == "<" {
				flag |= 2
			}
			name := "prefix_in_range"
			flagExpr := MakePlan2Uint8ConstExprWithType(flag)
			if fullKey {
				name = "in_range"
			} else if indexFunctionComparesByteStringColumn(lowerFn) {
				flagExpr = closePrefixRangeLowerBound(flagExpr)
			}
			result, err = BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{physical, left, right, flagExpr})
		}
		if err != nil {
			return nil, err
		}
	} else {
		return nil, moerr.NewInternalError(builder.GetContext(), "invalid composite index suffix range")
	}
	result.Selectivity = selectivity
	return result, nil
}

func (builder *QueryBuilder) applyIndexJoin(idxDef *IndexDef, node *plan.Node, filterType int, filterIdx []int32, scanSnapshot *Snapshot, keySetReservations ...*indexKeySetReservation) (int32, int32) {
	return builder.applyIndexJoinWithFallback(idxDef, node, filterType, filterIdx, scanSnapshot, false, keySetReservations...)
}

func (builder *QueryBuilder) applyIndexJoinWithFallback(idxDef *IndexDef, node *plan.Node, filterType int, filterIdx []int32, scanSnapshot *Snapshot, sampled bool, keySetReservations ...*indexKeySetReservation) (int32, int32) {
	if node == nil {
		return -1, -1
	}
	if indexUsesVirtualTimestamp(idxDef, node.TableDef) {
		return node.NodeId, -1
	}
	idxTag := builder.genNewBindTag()
	idxObjRef, idxTableDef, err := builder.resolveRegularScanIndex(node, idxDef, scanSnapshot)
	if err != nil {
		if (sampled || filterType == KeySetIndexCondition) && keySetPlanningControlError(builder.GetContext(), err) == nil {
			return node.NodeId, -1
		}
		panic(err)
	}
	if (sampled || node.QueryPublicationRef != 0) && (idxObjRef == nil || idxTableDef == nil) {
		return node.NodeId, -1
	}
	if filterType == KeySetIndexCondition {
		if idxObjRef == nil || idxTableDef == nil || len(keySetReservations) != 1 || keySetReservations[0] == nil {
			return node.NodeId, -1
		}
		reservation := keySetReservations[0]
		if !reservation.budget.revalidate(
			node.FilterList, filterIdx, reservation.work,
			builder.indexKeySetCostStats(node.Stats), builder.scanHintsForceIndexes(node),
		) {
			return node.NodeId, -1
		}
	}

	var idxFilter *plan.Expr
	if filterType == EqualIndexCondition {
		idxFilter, err = builder.replaceEqualCondition(idxDef, node.FilterList, filterIdx, idxTag, idxTableDef)
		if err != nil {
			return node.NodeId, -1
		}
	} else if filterType == KeySetIndexCondition {
		idxFilter = builder.replaceKeySetCondition(idxDef, node.FilterList, filterIdx, idxTag, idxTableDef)
		if idxFilter == nil {
			return node.NodeId, -1
		}
	} else if filterType == SpatialIndexCondition {
		spatialColMap := buildSpatialIndexColMap(idxDef, node, idxTag, idxTableDef)
		idxFilter = replaceColumnsForExpr(DeepCopyExpr(node.FilterList[filterIdx[0]]), spatialColMap)
	} else if filterType == RangeIndexCondition {
		idxFilter, err = builder.replaceRangePairCondition(idxDef, node.FilterList, filterIdx, idxTag, idxTableDef)
	} else {
		idxFilter, err = builder.replaceNonEqualCondition(idxDef, node.FilterList[filterIdx[0]], idxTag, idxTableDef)
	}
	if err != nil {
		return node.NodeId, -1
	}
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
	idxTableNodeID := builder.appendNode(idxTableNode, builder.ctxByNode[node.NodeId])
	builder.inheritIndexHints(idxTableNodeID, node.NodeId)
	forceScanNodeStatsTP(idxTableNodeID, builder)

	pkIdx := node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
	pkExpr := GetColExpr(node.TableDef.Cols[pkIdx].Typ, node.BindingTags[0], pkIdx)
	pkExpr.GetCol().Name = node.TableDef.Pkey.PkeyColName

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

func (builder *QueryBuilder) applyIndicesForJoins(nodeID int32, node *plan.Node, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (resultNodeID int32, err error) {
	sid := builder.compCtx.GetProcess().GetService()

	if changed, err := builder.applyFullTextFiltersForJoinChildren(nodeID, node, colRefCnt, idxColMap); err != nil || changed {
		return nodeID, err
	}

	// An index join on the list of a RIGHT ANTI join filters it by the outer
	// keys and drops NULL list keys, which a null-aware join must see.
	if node.JoinType != plan.Node_INNER && node.JoinType != plan.Node_RIGHT && node.JoinType != plan.Node_SEMI &&
		(node.JoinType != plan.Node_ANTI || !node.IsRightJoin || node.NullAwareList) {
		return nodeID, nil
	}
	leftForcesJoin := builder.scanForcesJoinIndex(node.Children[0])
	rightForcesJoin := builder.scanForcesJoinIndex(node.Children[1])
	if leftForcesJoin && builder.qry.Nodes[node.Children[0]].NodeType != plan.Node_TABLE_SCAN {
		leftAccess, err := builder.applyForcedJoinAccess(node.Children[0])
		if err != nil {
			return -1, err
		}
		node.Children[0] = leftAccess
	}
	if _, normalized := builder.normalizedForcedJoins[nodeID]; normalized && leftForcesJoin && !rightForcesJoin {
		forcedAccessID := node.Children[0]
		if builder.qry.Nodes[forcedAccessID].NodeType == plan.Node_TABLE_SCAN {
			originalOnList := DeepCopyExprList(node.OnList)
			defer func() {
				// A normalized hint still has its legacy generic access contract.
				// Install it only when bounded admission made no access-path change;
				// metadata errors retain the original atomic error behavior.
				if err != nil {
					node.Children[0] = forcedAccessID
					node.OnList = originalOnList
					return
				}
				if resultNodeID != nodeID || node.Children[0] != forcedAccessID {
					return
				}
				forcedID, fallbackErr := builder.applyForcedJoinAccess(forcedAccessID)
				if fallbackErr != nil {
					node.OnList = originalOnList
					resultNodeID, err = -1, fallbackErr
					return
				}
				node.Children[0] = forcedID
			}()
		}
	}
	if node.JoinType == plan.Node_INNER && rightForcesJoin {
		rightAccess, err := builder.applyForcedJoinAccess(node.Children[1])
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
		builder.considerRecursiveIndex(node, colRefCnt)
		return nodeID, nil
	}
	if builder.isScanProtected(leftChild.NodeId) || builder.isVectorRowFetchScan(leftChild.NodeId) {
		return nodeID, nil
	}

	//----------------------------------------------------------------------
	//ts2 := leftChild.GetScanTS()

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

	candidate, err := builder.findJoinIndexCandidate(
		node, leftChild, rightChild, node.Children[0], node.Children[1],
		colRefCnt, forceJoinIndex, false)
	if err != nil {
		return -1, err
	}
	if candidate == nil {
		return nodeID, nil
	}
	pkIdx := leftChild.TableDef.Name2ColIndex[leftChild.TableDef.Pkey.PkeyColName]
	idxDef := candidate.idxDef
	idxObjRef := candidate.idxObjRef
	idxTableDef := candidate.idxTableDef
	idxTag := candidate.idxTag
	nodeProbeRuntimeFilter := candidate.probeRuntimeFilter
	nodeBuildRuntimeFilter := candidate.buildRuntimeFilter
	hasRuntimeFilter := candidate.hasRuntimeFilter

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
		NodeType:      plan.Node_TABLE_SCAN,
		TableDef:      idxTableDef,
		ObjRef:        idxObjRef,
		IndexScanInfo: idxScanInfo,
		ParentObjRef:  DeepCopyObjectRef(leftChild.ObjRef),
		BindingTags:   []int32{idxTag},
		ScanSnapshot:  leftChild.ScanSnapshot,
		ViewPath:      append([]*plan.ViewStep(nil), leftChild.ViewPath...),
	}
	if hasRuntimeFilter {
		idxTableNode.RuntimeFilterProbeList =
			[]*plan.RuntimeFilterSpec{nodeProbeRuntimeFilter}
	}
	// The index is another access path for the left scan. A JOIN context
	// can be absent or belong to an enclosing view, so authorization must
	// follow the original scan's complete view path.
	idxTableNodeID := builder.appendNode(idxTableNode, builder.ctxByNode[leftChild.NodeId])
	builder.inheritIndexHints(idxTableNodeID, leftChild.NodeId)

	if hasRuntimeFilter {
		node.RuntimeFilterBuildList = append(
			node.RuntimeFilterBuildList, nodeBuildRuntimeFilter)
		recalcStatsByRuntimeFilter(builder.qry.Nodes[idxTableNodeID], node, builder)
	}

	pkExpr := GetColExpr(leftChild.TableDef.Cols[pkIdx].Typ, leftChild.BindingTags[0], pkIdx)
	pkJoinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		pkExpr,
		GetColExpr(pkExpr.Typ, idxTag, 1),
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

	return nodeID, nil
}

type indexJoinCondition struct {
	exprIdx  int
	hashSlot int
}

type joinIndexCandidate struct {
	idxDef             *IndexDef
	idxObjRef          *ObjectRef
	idxTableDef        *TableDef
	idxTag             int32
	probeRuntimeFilter *plan.RuntimeFilterSpec
	buildRuntimeFilter *plan.RuntimeFilterSpec
	hasRuntimeFilter   bool
}

// findJoinIndexCandidate selects and validates the access path used by both
// forced-orientation preflight and the actual index rewrite. Preflight copies
// the ON expressions and uses local tag placeholders, so a rejected candidate
// cannot reorder predicates, consume plan tags, or publish planner metadata.
func (builder *QueryBuilder) findJoinIndexCandidate(
	node *plan.Node,
	leftChild, rightChild *plan.Node,
	leftInputID, rightInputID int32,
	colRefCnt map[[2]int32]int,
	forceJoinIndex, preflight bool,
) (*joinIndexCandidate, error) {
	// This join access resolves a new probe scan via the caller's catalog.
	if leftChild.QueryPublicationRef != 0 {
		return nil, nil
	}
	sid := builder.compCtx.GetProcess().GetService()
	scanSnapshot := leftChild.ScanSnapshot
	if scanSnapshot == nil {
		scanSnapshot = &Snapshot{}
	}
	onList := node.OnList
	if preflight {
		onList = DeepCopyExprList(onList)
	}
	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(leftInputID) {
		leftTags[tag] = true
	}

	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(rightInputID) {
		rightTags[tag] = true
	}

	col2Cond := make(map[int32]indexJoinCondition)
	hashSlot := 0
	for i, expr := range onList {
		if !isEquiCond(expr, leftTags, rightTags) {
			continue
		}

		col := expr.GetF().Args[0].GetCol()
		if col == nil {
			hashSlot++
			continue
		}

		col2Cond[col.ColPos] = indexJoinCondition{
			exprIdx:  i,
			hashSlot: hashSlot,
		}
		hashSlot++
	}

	if leftChild.TableDef == nil || leftChild.TableDef.Pkey == nil {
		return nil, nil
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
		return nil, nil
	}

	indexes := builder.filterRegularIndexesByJoinHints(leftChild, leftChild.TableDef.Indexes)
	condIdx := make([]indexJoinCondition, 0, len(col2Cond))
	var costCtx *encodedRegularIndexCostContext
	// Preserve the existing priority of complete-key candidates. Partial
	// prefixes are fallbacks and must not displace them by catalog order.
	for _, completeKey := range []bool{true, false} {
		for _, idxDef := range indexes {
			if idxDef == nil || !idxDef.TableExist ||
				!catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) ||
				isSpatialIndexDef(idxDef) ||
				indexUnsafeForRead(idxDef, leftChild.TableDef) ||
				!regularIndexPrefixMetadataUsable(idxDef) ||
				regularIndexHasDeclaredPrefix(idxDef) {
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
			for i := 0; i < numKeyParts; i++ {
				tmpName := catalog.ResolveAlias(idxDef.Parts[i])
				colIdx := leftChild.TableDef.Name2ColIndex[tmpName]
				idx, ok := col2Cond[colIdx]
				if !ok {
					break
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
			if !forceJoinIndex {
				if costCtx == nil {
					costCtx = builder.newEncodedRegularIndexCostContext(leftChild, colRefCnt)
				}
				if costCtx.shouldSkipJoinIndexBackfillForPrefix(idxDef, len(condIdx), rightChild.Stats.Outcnt) {
					continue
				}
			}

			idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(leftChild.ObjRef, idxDef.IndexTableName, scanSnapshot, nil)
			if err != nil {
				return nil, err
			}
			if idxObjRef == nil || idxTableDef == nil || len(idxTableDef.Cols) < 2 || leftChild.ObjRef == nil ||
				leftChild.TableDef.Pkey == nil || len(leftChild.BindingTags) == 0 {
				return nil, moerr.NewInternalErrorf(builder.GetContext(), "invalid metadata for index %s", idxDef.IndexName)
			}
			pkIdx, ok := leftChild.TableDef.Name2ColIndex[leftChild.TableDef.Pkey.PkeyColName]
			if !ok || pkIdx < 0 || int(pkIdx) >= len(leftChild.TableDef.Cols) {
				return nil, moerr.NewInternalErrorf(builder.GetContext(), "invalid primary key metadata for index %s", idxDef.IndexName)
			}

			idxTag, rfTag := int32(0), int32(0)
			if !preflight {
				idxTag = builder.genNewBindTag()
				builder.addNameByColRef(idxTag, idxTableDef)
				rfTag = builder.genNewMsgTag()
			}

			var rfBuildExpr *plan.Expr
			var componentProbeExprs []*plan.Expr
			if numParts == 1 {
				condition := onList[condIdx[0].exprIdx].GetF()
				rfBuildExpr = GetColExpr(condition.Args[1].Typ, -1, int32(condIdx[0].hashSlot))
			} else {
				serialArgs := make([]*plan.Expr, len(condIdx))
				componentProbeExprs = make([]*plan.Expr, len(condIdx))
				for i := range condIdx {
					componentProbeExprs[i] =
						onList[condIdx[i].exprIdx].GetF().Args[0]
					serialArgs[i] = GetColExpr(onList[condIdx[i].exprIdx].GetF().Args[1].Typ, -1, int32(condIdx[i].hashSlot))
				}
				rfBuildExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), indexTableStoredKeySerialFunc(idxDef), serialArgs)
			}

			probeExpr := GetColExpr(idxTableDef.Cols[0].Typ, idxTag, 0)
			var nodeProbeRuntimeFilter, nodeBuildRuntimeFilter *plan.RuntimeFilterSpec
			var hasRuntimeFilter bool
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
			if !hasRuntimeFilter {
				if preflight && forceJoinIndex && len(condIdx) == numKeyParts {
					// Complete forced keys retain their legacy generic fallback priority.
					// Do not displace one with a lower-priority partial prefix merely to
					// justify changing the physical join orientation.
					return nil, nil
				}
				if preflight || !forceJoinIndex || len(condIdx) < numKeyParts {
					// The index lookup cost model assumes targeted runtime-filter
					// pruning. Without a materializable exact pair this rewrite would
					// scan the index table under a no-op PASS dependency. A partial key
					// has no bounded access without its exact prefix filter.
					continue
				}
			}
			// Full-key FORCE INDEX remains an explicit request to use the index even
			// when its serialized lookup key has no proven exact-filter contract. Honor
			// the hint without publishing a no-op dependency or optimistic stats.

			return &joinIndexCandidate{
				idxDef:             idxDef,
				idxObjRef:          idxObjRef,
				idxTableDef:        idxTableDef,
				idxTag:             idxTag,
				probeRuntimeFilter: nodeProbeRuntimeFilter,
				buildRuntimeFilter: nodeBuildRuntimeFilter,
				hasRuntimeFilter:   hasRuntimeFilter,
			}, nil
		}
	}
	return nil, nil
}

// normalizeForcedJoinProbeSide runs with the established physical right-join
// swap, before final statistics and shuffle decisions. Runtime filters flow
// from child 1 to child 0, so a forced table with lookup keys from the other
// input must be the probe side to use a bounded index join.
func (builder *QueryBuilder) normalizeForcedJoinProbeSide(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	if node == nil || node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER ||
		node.IsRightJoin || len(node.Children) != 2 || len(node.RuntimeFilterBuildList) > 0 {
		return
	}
	if _, ok := builder.fulltextBoundableJoins[nodeID]; ok {
		return
	}
	if builder.scanForcesJoinIndex(node.Children[0]) || !builder.scanForcesJoinIndex(node.Children[1]) {
		return
	}

	forcedScan := builder.qry.Nodes[node.Children[1]]
	if forcedScan == nil || forcedScan.NodeType != plan.Node_TABLE_SCAN || forcedScan.TableDef == nil ||
		forcedScan.IndexScanInfo.IsIndexScan {
		return
	}
	hints := builder.indexHintsByScan[forcedScan.NodeId]
	if hints == nil || indexAllowedByHintScope(PrimaryKeyName, hints.join) {
		return
	}

	// These inputs own physical build direction independently of cardinality.
	// Moving them here would invalidate their drain or recursive-evaluation contract.
	for _, childID := range node.Children {
		if builder.joinInputContainsCTEHashBuildScan(childID, make(map[int32]bool)) ||
			builder.hasRecursiveScan(builder.qry.Nodes[childID]) {
			return
		}
	}
	if builder.qry.Nodes[node.Children[0]].NodeType == plan.Node_FUNCTION_SCAN {
		return
	}

	if builder.isScanProtected(forcedScan.NodeId) {
		return
	}
	candidate, err := builder.findJoinIndexCandidate(
		node, forcedScan, builder.qry.Nodes[node.Children[0]],
		forcedScan.NodeId, node.Children[0], nil, true, true)
	if err != nil || candidate == nil {
		// Without a constructible exact lookup this remains generic forced-index
		// access. Preserve the build/probe orientation chosen by cardinality.
		return
	}

	node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
	if builder.normalizedForcedJoins == nil {
		builder.normalizedForcedJoins = make(map[int32]struct{})
	}
	builder.normalizedForcedJoins[nodeID] = struct{}{}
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

func (builder *QueryBuilder) applyForcedJoinAccess(accessID int32) (int32, error) {
	scan := builder.baseScanForIndexAccess(accessID)
	if scan == nil || scan.TableDef == nil || builder.isVectorRowFetchScan(scan.NodeId) {
		return accessID, nil
	}
	// PRIMARY is represented by the base scan itself, not by TableDef.Indexes.
	primaryAllowed := false
	if !scan.IndexScanInfo.IsIndexScan {
		if hints := builder.indexHintsByScan[scan.NodeId]; hints != nil && hints.join.forceSpecified {
			primaryAllowed = indexAllowedByHintScope(PrimaryKeyName, hints.join)
		}
	}
	if accessID == scan.NodeId && primaryAllowed {
		builder.protectedScans[scan.NodeId]++
		return accessID, nil
	}
	indexes := builder.filterRegularIndexesByJoinHints(scan, scan.TableDef.Indexes)
	for _, idxDef := range indexes {
		if !usableRegularHintIndex(idxDef) || indexUnsafeForRead(idxDef, scan.TableDef) {
			continue
		}
		if builder.indexAccessUsesIndex(accessID, idxDef.IndexName) {
			builder.protectedScans[scan.NodeId]++
			return accessID, nil
		}
	}
	if primaryAllowed {
		builder.protectedScans[scan.NodeId]++
		return scan.NodeId, nil
	}
	for _, idxDef := range indexes {
		if !usableRegularHintIndex(idxDef) || indexUnsafeForRead(idxDef, scan.TableDef) {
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

func (builder *QueryBuilder) indexAccessUsesIndex(nodeID int32, indexName string) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}
	if node.NodeType == plan.Node_TABLE_SCAN {
		return node.IndexScanInfo.IsIndexScan && IndexNamesEqual(node.IndexScanInfo.IndexName, indexName)
	}
	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INDEX {
		return false
	}
	for _, childID := range node.Children {
		if builder.indexAccessUsesIndex(childID, indexName) {
			return true
		}
	}
	return false
}

// UNIQUE hidden tables omit rows with any NULL key component. Column coverage
// alone cannot make them a complete row source, even under FORCE INDEX.
func hintedIndexContainsQualifyingRows(index *plan.IndexDef, node *plan.Node) bool {
	if !index.Unique {
		return true
	}
	if node.TableDef == nil || len(node.BindingTags) == 0 || len(index.Parts) == 0 {
		return false
	}
	for _, part := range index.Parts {
		position, ok := node.TableDef.Name2ColIndex[catalog.ResolveAlias(part)]
		if !ok || position < 0 || int(position) >= len(node.TableDef.Cols) {
			return false
		}
		column := node.TableDef.Cols[position]
		if column.Typ.NotNullable && (column.Default == nil || !column.Default.NullAbility) {
			continue
		}
		proven := false
		for _, filter := range node.FilterList {
			if filterRejectsTargetNull(filter, node.BindingTags[0], position) {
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

func filterRejectsTargetNull(expr *plan.Expr, tag, position int32) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "and":
		for _, arg := range fn.Args {
			if filterRejectsTargetNull(arg, tag, position) {
				return true
			}
		}
	case "or":
		if len(fn.Args) == 0 {
			return false
		}
		for _, arg := range fn.Args {
			if !filterRejectsTargetNull(arg, tag, position) {
				return false
			}
		}
		return true
	case "isnotnull", "is_not_null", "in", "not_in", "between":
		return len(fn.Args) > 0 && nullPreservingTarget(fn.Args[0], tag, position)
	case "=", "<>", "!=", "<", "<=", ">", ">=":
		return len(fn.Args) == 2 && (nullPreservingTarget(fn.Args[0], tag, position) || nullPreservingTarget(fn.Args[1], tag, position))
	}
	return false
}

func nullPreservingTarget(expr *plan.Expr, tag, position int32) bool {
	for expr != nil {
		if col := expr.GetCol(); col != nil {
			return col.RelPos == tag && col.ColPos == position
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 {
			return false
		}
		expr = fn.Args[0]
	}
	return false
}

// CapturedExecutionIndexScan identifies a physical index scan whose access was
// admitted for a particular execution.
func CapturedExecutionIndexScan(node *plan.Node) bool {
	return node != nil && node.NodeType == plan.Node_TABLE_SCAN && node.IndexScanInfo.IsIndexScan && NodeRequiresCapturedExecution(node)
}

// NodeRequiresCapturedExecution also observes malformed nodes so preflight can
// reject a misplaced requirement before any execution work is published.
func NodeRequiresCapturedExecution(node *plan.Node) bool {
	return node != nil && node.IndexScanInfo.RequiresCapturedExecution
}

// HasCapturedExecutionAccess checks for the physical execution requirement.
func HasCapturedExecutionAccess(p *plan.Plan) bool {
	if p == nil {
		return false
	}
	query := p.GetQuery()
	if query == nil {
		return false
	}
	for _, node := range query.Nodes {
		if NodeRequiresCapturedExecution(node) {
			return true
		}
	}
	return false
}

// HasCapturedExecutionIndexScans additionally requires a physical index scan.
func HasCapturedExecutionIndexScans(query *plan.Query) bool {
	if query == nil {
		return false
	}
	for _, node := range query.Nodes {
		if CapturedExecutionIndexScan(node) {
			return true
		}
	}
	return false
}
