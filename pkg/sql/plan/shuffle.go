// Copyright 2022 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

const (
	threshHoldForShuffleGroup       = 64000
	threshHoldForRightJoinShuffle   = 8192
	threshHoldForShuffleJoin        = 120000
	threshHoldForHybirdShuffle      = 4000000
	threshHoldForHashShuffle        = 2000000
	ShuffleThreshHoldOfNDV          = 50000
	ShuffleTypeThreshHoldLowerLimit = 16
	ShuffleTypeThreshHoldUpperLimit = 1024
	shuffleDistinctGroupMinNDV      = 64

	overlapThreshold = 0.95
	uniformThreshold = 0.3
)

const (
	ShuffleToRegIndex        int32 = 0
	ShuffleToLocalMatchedReg int32 = 1
	ShuffleToMultiMatchedReg int32 = 2
)

func GetHashColumn(expr *plan.Expr) (*plan.ColRef, int32) {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		// support shuffle on serial_full/serial function expressions used in secondary index joins
		if exprImpl.F.Func.ObjName == "serial_full" || exprImpl.F.Func.ObjName == "serial" {
			return nil, expr.Typ.Id
		}
		return nil, -1
	case *plan.Expr_Col:
		return exprImpl.Col, expr.Typ.Id
	}
	return nil, -1
}

func reusableShuffleChild(
	col *plan.ColRef,
	node *plan.Node,
	builder *QueryBuilder,
	afterRemap bool,
) (*plan.Node, bool) {
	if col == nil || node == nil || builder == nil || builder.qry == nil ||
		len(node.Children) == 0 {
		return nil, false
	}
	childID := node.Children[0]
	if childID < 0 || int(childID) >= len(builder.qry.Nodes) {
		return nil, false
	}
	child := builder.qry.Nodes[childID]
	if reusableJoinShuffleChild(col, node, child, builder, afterRemap) {
		return child, true
	}
	if child == nil || child.NodeType != plan.Node_AGG || child.Stats == nil ||
		child.Stats.HashmapStats == nil || !child.Stats.HashmapStats.Shuffle ||
		child.Stats.HashmapStats.ShuffleColIdx < 0 ||
		int(child.Stats.HashmapStats.ShuffleColIdx) >= len(child.GroupBy) {
		return nil, false
	}

	shuffleColIdx := child.Stats.HashmapStats.ShuffleColIdx
	if afterRemap {
		// Aggregate group keys are exposed as RelPos -1. ColPos retains the
		// original group-by index even when ProjectList is compacted, while the
		// join column position refers to the compacted output slot.
		if col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(child.ProjectList) {
			return nil, false
		}
		projectCol := child.ProjectList[col.ColPos].GetCol()
		if projectCol == nil || projectCol.RelPos != -1 || projectCol.ColPos != shuffleColIdx {
			return nil, false
		}
		return child, true
	}

	if builder.tag2Table[col.RelPos] != nil || len(child.BindingTags) == 0 ||
		col.RelPos != child.BindingTags[0] || col.ColPos != shuffleColIdx {
		return nil, false
	}
	groupCol := child.GroupBy[shuffleColIdx].GetCol()
	if groupCol == nil || builder.tag2Table[groupCol.RelPos] == nil {
		return nil, false
	}
	return child, true
}

// reusableJoinShuffleChild proves both distribution lineage through a join and
// that the resulting ownership scope satisfies the consumer. A shuffled join
// remains partitioned by its logical-left equality key. Hybrid shuffle owns
// that key only within each CN: another join can reuse it because its build side
// is sent to every CN's matching bucket, but an aggregate needs one owner for
// the key across the whole cluster.
//
// Keep this deliberately narrower than general equivalence propagation:
// right/full preserving joins, expressions, and keys projected from the build
// side fail closed because unmatched rows do not preserve those properties.
func reusableJoinShuffleChild(
	col *plan.ColRef,
	consumer *plan.Node,
	child *plan.Node,
	builder *QueryBuilder,
	afterRemap bool,
) bool {
	if col == nil || consumer == nil || child == nil || builder == nil || builder.qry == nil ||
		child.NodeType != plan.Node_JOIN || child.IsRightJoin ||
		child.Stats == nil || child.Stats.HashmapStats == nil ||
		!child.Stats.HashmapStats.Shuffle {
		return false
	}
	// Join-chain lineage reuse belongs to the outer/ANTI rollout cohort.
	// Aggregate reuse predates that cohort and keeps its established rollback
	// behavior, subject to the stricter ownership check below.
	if consumer.NodeType == plan.Node_JOIN && builder.outerAntiPlanningDisabled() {
		return false
	}
	if consumer.NodeType == plan.Node_AGG &&
		child.Stats.HashmapStats.ShuffleTypeForMultiCN == plan.ShuffleTypeForMultiCN_Hybrid {
		return false
	}
	switch child.JoinType {
	case plan.Node_INNER, plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI:
	default:
		return false
	}

	shuffleIdx := child.Stats.HashmapStats.ShuffleColIdx
	if shuffleIdx < 0 || int(shuffleIdx) >= len(child.OnList) {
		return false
	}
	fn := child.OnList[shuffleIdx].GetF()
	if fn == nil || len(fn.Args) != 2 {
		return false
	}

	if afterRemap {
		if col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(child.ProjectList) {
			return false
		}
		outputCol := child.ProjectList[col.ColPos].GetCol()
		if outputCol == nil {
			return false
		}
		for _, arg := range fn.Args {
			keyCol := arg.GetCol()
			if keyCol != nil && keyCol.RelPos == 0 &&
				outputCol.RelPos == keyCol.RelPos && outputCol.ColPos == keyCol.ColPos {
				return true
			}
		}
		return false
	}

	if len(child.Children) != 2 {
		return false
	}
	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(child.Children[0]) {
		leftTags[tag] = true
	}
	for _, arg := range fn.Args {
		keyCol := arg.GetCol()
		if keyCol != nil && leftTags[keyCol.RelPos] &&
			col.RelPos == keyCol.RelPos && col.ColPos == keyCol.ColPos {
			return true
		}
	}
	return false
}

func resetShuffleStrategy(hashmapStats *plan.HashMapStats) {
	hashmapStats.ShuffleType = plan.ShuffleType_Hash
	hashmapStats.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Simple
	hashmapStats.ShuffleColMin = 0
	hashmapStats.ShuffleColMax = 0
	hashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	hashmapStats.Nullcnt = 0
	hashmapStats.Ranges = nil
	hashmapStats.StringRanges = nil
}

func reuseShuffleStrategy(hashmapStats *plan.HashMapStats, child *plan.Node) {
	childStats := child.Stats.HashmapStats
	hashmapStats.ShuffleMethod = plan.ShuffleMethod_Reuse
	hashmapStats.ShuffleType = childStats.ShuffleType
	hashmapStats.ShuffleTypeForMultiCN = childStats.ShuffleTypeForMultiCN
	hashmapStats.ShuffleColMin = childStats.ShuffleColMin
	hashmapStats.ShuffleColMax = childStats.ShuffleColMax
	hashmapStats.Ranges = childStats.Ranges
	hashmapStats.Nullcnt = childStats.Nullcnt
}

// restoreRangeStrategyAfterRemap carries only range boundaries derived for the
// same join condition before remapping. remapAllColRefs mutates OnList
// expressions in place and never reorders them, so ShuffleColIdx remains the
// stable condition identity across tempOptimizeForDML. Physical Reuse and the
// multi-CN Hybrid decision are deliberately excluded: both depend on the
// current child topology and must be proved again.
func restoreRangeStrategyAfterRemap(
	hashmapStats, previous *plan.HashMapStats,
	candidateIdx int32,
) bool {
	if previous == nil || previous.ShuffleColIdx != candidateIdx ||
		previous.ShuffleType != plan.ShuffleType_Range {
		return false
	}
	hashmapStats.ShuffleType = plan.ShuffleType_Range
	hashmapStats.ShuffleColMin = previous.ShuffleColMin
	hashmapStats.ShuffleColMax = previous.ShuffleColMax
	hashmapStats.Ranges = previous.Ranges
	hashmapStats.Nullcnt = previous.Nullcnt
	return true
}

func maybeSorted(node *plan.Node, builder *QueryBuilder, tag int32) bool {
	// for scan node, primary key and cluster by may be sorted
	if node.NodeType == plan.Node_TABLE_SCAN {
		return node.BindingTags[0] == tag
	}
	// for inner join, if left child may be sorted, then inner join may be sorted
	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_INNER {
		leftChild := builder.qry.Nodes[node.Children[0]]
		return maybeSorted(leftChild, builder, tag)
	}
	return false
}

func determineShuffleType(col *plan.ColRef, node *plan.Node, builder *QueryBuilder) {
	determineShuffleTypeWithColRefMode(col, node, builder, false)
}

func determineShuffleTypeWithColRefMode(
	col *plan.ColRef,
	node *plan.Node,
	builder *QueryBuilder,
	afterRemap bool,
) {
	// Every planning pass starts from a normal hash strategy. Candidate-specific
	// range/reuse state must be proved again for the current column.
	resetShuffleStrategy(node.Stats.HashmapStats)

	if col == nil || builder == nil {
		return
	}

	if child, reusable := reusableShuffleChild(col, node, builder, afterRemap); reusable {
		// String range ownership is derived from an eight-byte prefix.  A
		// downstream aggregate must not inherit that lossy distribution, but a
		// reusable full-key hash distribution remains valid and useful.
		if !isStringAggregateShuffleKey(node, col) ||
			child.Stats.HashmapStats.ShuffleType != plan.ShuffleType_Range {
			reuseShuffleStrategy(node.Stats.HashmapStats, child)
			return
		}
	}
	determineNonReusableShuffleType(col, node, builder, afterRemap)
}

func isStringAggregateShuffleKey(node *plan.Node, col *plan.ColRef) bool {
	if node == nil || node.NodeType != plan.Node_AGG || col == nil {
		return false
	}
	for _, groupBy := range node.GroupBy {
		if groupBy == nil {
			continue
		}
		groupCol, typ := GetHashColumn(groupBy)
		if groupCol == nil || groupCol.RelPos != col.RelPos || groupCol.ColPos != col.ColPos {
			continue
		}
		switch types.T(typ) {
		case types.T_char, types.T_varchar, types.T_text:
			return true
		default:
			return false
		}
	}
	return false
}

func determineNonReusableShuffleType(
	col *plan.ColRef,
	node *plan.Node,
	builder *QueryBuilder,
	afterRemap bool,
) {
	if col == nil || builder == nil {
		return
	}
	// Global binding tags and table statistics are no longer addressable after
	// remapping. If reuse was not structurally re-proved above, hash shuffle is
	// the only strategy that can be derived from the late plan safely.
	if afterRemap {
		return
	}

	tableDef, ok := builder.tag2Table[col.RelPos]
	if !ok {
		return
	}

	colName := tableDef.Cols[col.ColPos].Name

	// for shuffle join, if left child is not sorted, the cost will be very high
	// should use complex shuffle type
	if node.NodeType == plan.Node_JOIN {
		leftSorted := true
		if util.GetSortOrder(tableDef, col.ColPos) != 0 {
			leftSorted = false
		}
		if !maybeSorted(builder.qry.Nodes[node.Children[0]], builder, col.RelPos) {
			leftSorted = false
		}
		if !leftSorted {
			leftCost := builder.qry.Nodes[node.Children[0]].Stats.Outcnt
			rightCost := builder.qry.Nodes[node.Children[1]].Stats.Outcnt
			if node.IsRightJoin {
				// its better for right join to go shuffle, but can not go complex shuffle
				if node.JoinType != plan.Node_DEDUP && leftCost > ShuffleTypeThreshHoldUpperLimit*rightCost {
					return
				}
			} else if leftCost > ShuffleTypeThreshHoldLowerLimit*rightCost {
				node.Stats.HashmapStats.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Hybrid
			}
		}
	}

	w := builder.getStatsInfoByTableID(tableDef.TblId)
	if w == nil || w.GetStats() == nil {
		return
	}
	s := w.GetStats()
	if isStringAggregateShuffleKey(node, col) {
		// ShuffleRange for strings is encoded with only the first eight bytes,
		// while equality and hash aggregation use the complete value.  Without
		// a full-key quantile sketch, the range metadata cannot prove balanced
		// aggregate ownership.  Keep the existing hash/no-shuffle decision and
		// leave range strategy available to joins and numeric keys.
		return
	}
	if node.NodeType == plan.Node_AGG {
		if shouldUseHashShuffle(s.ShuffleRangeMap[colName]) {
			return
		}
	}
	minVal, hasMin := s.MinValMap[colName]
	maxVal, hasMax := s.MaxValMap[colName]
	if !hasMin || !hasMax {
		return
	}
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleColMin = int64(minVal)
	node.Stats.HashmapStats.ShuffleColMax = int64(maxVal)
	node.Stats.HashmapStats.Ranges = shouldUseShuffleRanges(s.ShuffleRangeMap[colName], colName)
	node.Stats.HashmapStats.Nullcnt = int64(s.NullCntMap[colName])
}

// to determine if join need to go shuffle
func determineShuffleForJoin(node *plan.Node, builder *QueryBuilder) {
	determineShuffleForJoinWithColRefMode(node, builder, false)
}

func buildsMembershipFilter(node *plan.Node) bool {
	for _, spec := range node.RuntimeFilterBuildList {
		if spec.GetUseMembershipFilter() {
			return true
		}
	}
	return false
}

func isSupportedShuffleJoinKeyType(typ int32) bool {
	switch types.T(typ) {
	case types.T_int64, types.T_int32, types.T_int16,
		types.T_uint64, types.T_uint32, types.T_uint16,
		types.T_varchar, types.T_char, types.T_text:
		return true
	default:
		return false
	}
}

// ShuffleJoinCandidateSurvivesRecheck is the existing per-key admission check.
// The caller must construct a complete join strategy before calling it.
func ShuffleJoinCandidateSurvivesRecheck(node *plan.Node, ndv float64) bool {
	hashmapStats := node.Stats.HashmapStats
	if hashmapStats.ShuffleType == plan.ShuffleType_Hash && hashmapStats.HashmapSize < threshHoldForHashShuffle {
		return false
	}
	if hashmapStats.ShuffleType == plan.ShuffleType_Range && hashmapStats.Ranges == nil &&
		hashmapStats.ShuffleColMax-hashmapStats.ShuffleColMin < 100000 {
		return false
	}
	if hashmapStats.ShuffleMethod != plan.ShuffleMethod_Reuse &&
		ndv >= 0 && ndv < ShuffleThreshHoldOfNDV {
		return false
	}
	if hashmapStats.ShuffleType == plan.ShuffleType_Hash &&
		node.JoinType == plan.Node_DEDUP && node.IsRightJoin {
		return false
	}
	return true
}

// planShuffleJoinCandidate applies the existing candidate-specific shuffle
// rules to a copy of the join statistics. Candidate selection must use the
// same range/hash recheck as the final plan; otherwise an apparently valid
// condition can be rejected later and hide a usable condition after it. The
// returned statistics are reused by the caller so the selected candidate is
// not planned twice.
func planShuffleJoinCandidate(
	node *plan.Node,
	builder *QueryBuilder,
	condition *plan.Expr,
	leftHashCol, rightHashCol *plan.ColRef,
	afterRemap bool,
	candidateIdx int32,
	previousHashmapStats *plan.HashMapStats,
) (plan.HashMapStats, bool) {
	candidateNode := *node
	candidateStats := *node.Stats
	// HashmapSize and HashOnPK describe the join itself. All shuffle-strategy
	// fields are candidate-local and must not leak from a previous key or pass.
	candidateHashmapStats := plan.HashMapStats{
		HashmapSize:   node.Stats.HashmapStats.HashmapSize,
		HashOnPK:      node.Stats.HashmapStats.HashOnPK,
		ShuffleColIdx: -1,
	}
	candidateNode.Stats = &candidateStats
	candidateStats.HashmapStats = &candidateHashmapStats
	resetShuffleStrategy(&candidateHashmapStats)

	isExprBasedShuffle := leftHashCol == nil || rightHashCol == nil
	if isExprBasedShuffle {
		// Expressions cannot reuse an aggregate column partition. Shortcut the
		// same known-low NDV guard used by the final check.
		if condition.Ndv >= 0 && condition.Ndv < ShuffleThreshHoldOfNDV {
			return candidateHashmapStats, false
		}
	} else {
		child, reusable := reusableShuffleChild(leftHashCol, &candidateNode, builder, afterRemap)
		if reusable {
			reuseShuffleStrategy(&candidateHashmapStats, child)
		} else {
			// Reuse is the only exception to the low-NDV guard. Check it once,
			// before looking up range statistics for a candidate that cannot win.
			if condition.Ndv >= 0 && condition.Ndv < ShuffleThreshHoldOfNDV {
				return candidateHashmapStats, false
			}
			if !afterRemap || !restoreRangeStrategyAfterRemap(
				&candidateHashmapStats, previousHashmapStats, candidateIdx,
			) {
				determineNonReusableShuffleType(leftHashCol, &candidateNode, builder, afterRemap)
			}
		}
	}
	return candidateHashmapStats, ShuffleJoinCandidateSurvivesRecheck(&candidateNode, condition.Ndv)
}

// selectShuffleJoinCondition prefers a condition that can reuse the probe's
// existing partitioning. Among conditions that require a new shuffle, it keeps
// the first eligible condition so predicate order remains the stable tie-break.
func selectShuffleJoinCondition(
	node *plan.Node,
	builder *QueryBuilder,
	onList []*plan.Expr,
	leftTags, rightTags map[int32]bool,
	afterRemap bool,
	previousHashmapStats *plan.HashMapStats,
) (int, plan.HashMapStats) {
	preferReuse := !builder.outerAntiPlanningDisabled()
	firstSupportedIdx := -1
	var firstSupportedStats plan.HashMapStats
	firstEligibleIdx := -1
	var firstEligibleStats plan.HashMapStats

	for i, condition := range onList {
		fn := condition.GetF()
		if fn == nil || len(fn.Args) != 2 {
			continue
		}

		isEqui := isEquiCond(condition, leftTags, rightTags)
		if afterRemap {
			isEqui = IsEquiJoinCondition(condition)
		}
		if !isEqui {
			continue
		}

		leftHashCol, leftType := GetHashColumn(fn.Args[0])
		rightHashCol, rightType := GetHashColumn(fn.Args[1])
		if (leftHashCol == nil && leftType == -1) ||
			(rightHashCol == nil && rightType == -1) ||
			!isSupportedShuffleJoinKeyType(leftType) {
			continue
		}

		candidateStats, eligible := planShuffleJoinCandidate(
			node, builder, condition, leftHashCol, rightHashCol, afterRemap,
			int32(i), previousHashmapStats,
		)
		if firstSupportedIdx == -1 {
			firstSupportedIdx = i
			firstSupportedStats = candidateStats
		}
		if eligible {
			if !preferReuse || candidateStats.ShuffleMethod == plan.ShuffleMethod_Reuse {
				return i, candidateStats
			}
			if firstEligibleIdx == -1 {
				firstEligibleIdx = i
				firstEligibleStats = candidateStats
			}
		}
	}

	if firstEligibleIdx != -1 {
		return firstEligibleIdx, firstEligibleStats
	}
	return firstSupportedIdx, firstSupportedStats
}

// determineShuffleForJoinWithColRefMode plans join shuffle either before or
// after column remapping. Normal optimizer plans use binding tags to identify
// the two join sides. Late DML/index-maintenance plans are appended after
// createQuery has remapped column references to local RelPos 0/1, so they must
// use the positional form instead.
func determineShuffleForJoinWithColRefMode(node *plan.Node, builder *QueryBuilder, afterRemap bool) {
	var previousHashmapStats *plan.HashMapStats
	if afterRemap {
		previous := *node.Stats.HashmapStats
		previousHashmapStats = &previous
	}
	// do not shuffle by default
	node.Stats.HashmapStats.Shuffle = false
	node.Stats.HashmapStats.ShuffleColIdx = -1
	resetShuffleStrategy(node.Stats.HashmapStats)
	if node.NodeType != plan.Node_JOIN {
		return
	}
	// Recursive members exchange a complete frontier each round. A shuffle
	// dispatch can forward its Last marker while partial bucket batches are
	// still buffered, letting a member completion overtake its rows. Keep the
	// recursive subtree on the join's broadcast path so the round marker remains
	// ordered after all frontier data.
	if builder.hasRecursiveScan(node) {
		return
	}
	// A join that builds a membership runtime filter builds it once from its whole
	// build side; a shuffle build has one partial build per bucket.
	if buildsMembershipFilter(node) {
		return
	}

	switch node.JoinType {
	case plan.Node_DEDUP:
		dedupJoinCtx := node.GetDedupJoinCtx()
		if len(dedupJoinCtx.GetOldColCaptureList()) > 0 {
			return
		}
		if (node.OnDuplicateAction == plan.Node_FAIL || node.OnDuplicateAction == plan.Node_IGNORE) && len(dedupJoinCtx.GetOldColList()) > 0 {
			return
		}

		if node.IsRightJoin {
			leftChild := builder.qry.Nodes[node.Children[0]]
			if leftChild.Stats.Outcnt <= 200000 {
				return
			}
		} else {
			rightChild := builder.qry.Nodes[node.Children[1]]
			if rightChild.Stats.Outcnt > 320000 && !dedupJoinUsesUnsupportedFloatShuffle(node) {
				// Large DEDUP joins normally use hash shuffle. FLOAT hash shuffle is
				// not supported yet, so those joins stay single-CN and spill locally.
				node.Stats.HashmapStats.Shuffle = true
				node.Stats.HashmapStats.ShuffleColIdx = 0
				node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash
			}

			return
		}

	case plan.Node_INNER, plan.Node_ANTI, plan.Node_SEMI, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_OUTER, plan.Node_MARK,
		plan.Node_ASOF, plan.Node_ASOF_LEFT:

	default:
		return
	}

	// for now, if join children is merge group or filter, do not allow shuffle
	if dontShuffle(builder.qry.Nodes[node.Children[0]], builder) || dontShuffle(builder.qry.Nodes[node.Children[1]], builder) {
		return
	}

	// Join ordering keeps the expected cardinality, while shuffle admission
	// must be safe when a residual inequality retains far more than its 5%
	// heuristic. Use the pre-filter input only during topology selection, then
	// restore the estimate consumed by runtime-filter planning and EXPLAIN.
	buildChild := node.Children[1]
	if node.JoinType == plan.Node_DEDUP && node.IsRightJoin {
		buildChild = node.Children[0]
	}
	estimatedHashmapSize := node.Stats.HashmapStats.HashmapSize
	capacityHashmapSize, hasCapacityBound := residualInequalityBuildCapacityBound(buildChild, builder)
	if hasCapacityBound && capacityHashmapSize > estimatedHashmapSize {
		node.Stats.HashmapStats.HashmapSize = capacityHashmapSize
		defer func() {
			node.Stats.HashmapStats.HashmapSize = estimatedHashmapSize
		}()
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}
	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}
	if node.JoinType == plan.Node_MARK && !markJoinSupportsShuffle(node, builder, leftTags, rightTags, afterRemap) {
		return
	}
	idx, candidateHashmapStats := selectShuffleJoinCondition(
		node, builder, node.OnList, leftTags, rightTags, afterRemap,
		previousHashmapStats,
	)
	if idx == -1 {
		return
	}
	if node.IsRightJoin {
		rows := node.Stats.HashmapStats.HashmapSize
		if node.JoinType == plan.Node_SEMI || node.JoinType == plan.Node_ANTI {
			// A non-shuffled right semi/anti join gathers the entire probe.
			// Few-key estimates can compound across INNER joins (TPC-H Q21).
			// Use the pre-bound build estimate only for shuffle admission.
			build := builder.qry.Nodes[buildChild]
			if build.NodeType == plan.Node_JOIN && build.JoinType == plan.Node_INNER {
				rows = max(rows, builder.capacityRows[build])
			}
		}
		if rows < threshHoldForRightJoinShuffle {
			return
		}
	} else {
		leftchild := builder.qry.Nodes[node.Children[0]]
		rightchild := builder.qry.Nodes[node.Children[1]]
		factor := math.Pow((leftchild.Stats.Outcnt / rightchild.Stats.Outcnt), 0.4)
		if node.Stats.HashmapStats.HashmapSize < threshHoldForShuffleJoin*factor {
			return
		}
	}

	// get the column of left child
	var expr0, expr1 *plan.Expr
	cond := node.OnList[idx]
	switch condImpl := cond.Expr.(type) {
	case *plan.Expr_F:
		expr0 = condImpl.F.Args[0]
		expr1 = condImpl.F.Args[1]
	}

	leftHashCol, typ := GetHashColumn(expr0)
	if leftHashCol == nil && typ == -1 {
		return
	}
	rightHashCol, rightTyp := GetHashColumn(expr1)
	if rightHashCol == nil && rightTyp == -1 {
		return
	}

	// Only integer and string keys are supported by the shuffle executor.
	isExprBasedShuffle := leftHashCol == nil || rightHashCol == nil
	if isSupportedShuffleJoinKeyType(typ) {
		candidateHashmapStats.ShuffleColIdx = int32(idx)
		candidateHashmapStats.Shuffle = true
		*node.Stats.HashmapStats = candidateHashmapStats
		// For expression-based shuffle (serial_full/serial in join condition):
		// Force hash shuffle because range shuffle depends on column stats (min/max/ranges)
		// which don't apply to expression results. Hash shuffle works universally.
		if isExprBasedShuffle {
			node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash
			if node.OnList[idx].Ndv < 0 {
				node.OnList[idx].Ndv = node.Stats.HashmapStats.HashmapSize
			}
		}
	}

	//recheck shuffle plan
	if node.Stats.HashmapStats.Shuffle {
		if !ShuffleJoinCandidateSurvivesRecheck(node, node.OnList[idx].Ndv) {
			node.Stats.HashmapStats.Shuffle = false
		}

		if node.JoinType == plan.Node_DEDUP && node.IsRightJoin && node.Stats.HashmapStats.ShuffleType == plan.ShuffleType_Range {
			rightChild := builder.qry.Nodes[node.Children[1]]
			rightChild.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
			rightChild.Stats.HashmapStats.ShuffleColIdx = node.Stats.HashmapStats.ShuffleColIdx
			rightChild.Stats.HashmapStats.ShuffleColMin = node.Stats.HashmapStats.ShuffleColMin
			rightChild.Stats.HashmapStats.ShuffleColMax = node.Stats.HashmapStats.ShuffleColMax
			rightChild.Stats.HashmapStats.Ranges = node.Stats.HashmapStats.Ranges
			rightChild.Stats.HashmapStats.StringRanges = nil
		}
	}
}

// markJoinSupportsShuffle reports whether bucket-local hash state is enough to
// preserve MARK's three-valued result. Unlike broadcast MARK joins, shuffle
// buckets do not share the global build row count or the global build-NULL
// fact. Requiring every equality operand to be effectively NOT NULL after
// child materialization removes both global dependencies: exact matches are
// co-located and every non-match is FALSE.
func markJoinSupportsShuffle(
	node *plan.Node,
	builder *QueryBuilder,
	leftTags, rightTags map[int32]bool,
	afterRemap bool,
) bool {
	if node == nil || node.JoinType != plan.Node_MARK ||
		len(node.Children) != 2 || len(node.OnList) == 0 {
		return false
	}
	var left, right *plan.Node
	if afterRemap {
		if builder == nil || builder.qry == nil || len(node.Children) != 2 ||
			node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) ||
			node.Children[1] < 0 || int(node.Children[1]) >= len(builder.qry.Nodes) {
			return false
		}
		left = builder.qry.Nodes[node.Children[0]]
		right = builder.qry.Nodes[node.Children[1]]
	}
	for _, condition := range node.OnList {
		fn := condition.GetF()
		if fn == nil || len(fn.Args) != 2 {
			return false
		}
		isEqui := isEquiCond(condition, leftTags, rightTags)
		if afterRemap {
			isEqui = IsEquiJoinCondition(condition)
		}
		if !isEqui {
			return false
		}
		if afterRemap {
			if !IsJoinExprProvenNotNullable(fn.Args[0], left, right) ||
				!IsJoinExprProvenNotNullable(fn.Args[1], left, right) {
				return false
			}
		} else {
			for _, arg := range fn.Args {
				leftRef := exprRefsAnyTag(arg, leftTags)
				rightRef := exprRefsAnyTag(arg, rightTags)
				if leftRef == rightRef {
					return false
				}
				childID := node.Children[1]
				if leftRef {
					childID = node.Children[0]
				}
				if !builder.exprEffectivelyNotNullableBeforeRemap(arg, childID) {
					return false
				}
			}
		}
	}
	return true
}

func (builder *QueryBuilder) exprEffectivelyNotNullableBeforeRemap(expr *plan.Expr, nodeID int32) bool {
	return exprProvenNotNullableWithColResolver(expr, func(colExpr *plan.Expr) bool {
		if colExpr == nil || !colExpr.Typ.NotNullable {
			return false
		}
		return builder.colRefEffectivelyNotNullableBeforeRemap(colExpr.GetCol(), nodeID)
	})
}

func (builder *QueryBuilder) colRefEffectivelyNotNullableBeforeRemap(
	col *plan.ColRef,
	nodeID int32,
) bool {
	if builder == nil || builder.qry == nil || col == nil ||
		nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}

	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}

	switch node.NodeType {
	case plan.Node_SINK_SCAN:
		if len(node.BindingTags) > 0 && node.BindingTags[0] == col.RelPos {
			return builder.sinkScanOutputEffectivelyNotNullableBeforeRemap(
				node,
				int(col.ColPos),
			)
		}
	case plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
		if len(node.BindingTags) > 0 && node.BindingTags[0] == col.RelPos {
			if col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
				return false
			}
			return node.ProjectList[col.ColPos].Typ.NotNullable
		}
	}

	if expr, childID, materialized := materializedOutputExprBeforeRemap(node, col); materialized {
		if expr == nil || childID < 0 {
			return false
		}
		return builder.exprEffectivelyNotNullableBeforeRemap(
			expr,
			childID,
		)
	}

	// WINDOW and its PARTITION helper reuse the window binding tag while
	// stacking operators, and FILL passes the time-window binding through.
	// None of those tags proves the referenced value non-NULL: trace the
	// materialized slot into its producer instead of accepting this generic
	// bind-time fast path.
	if node.NodeType != plan.Node_WINDOW &&
		node.NodeType != plan.Node_PARTITION &&
		node.NodeType != plan.Node_FILL {
		for _, bindingTag := range node.BindingTags {
			if bindingTag == col.RelPos {
				return true
			}
		}
	}

	for childIdx, childID := range node.Children {
		if !builder.nodeContainsBindingTag(childID, col.RelPos) {
			continue
		}
		if nodeNullExtendsChild(node, childIdx) {
			return false
		}
		return builder.colRefEffectivelyNotNullableBeforeRemap(col, childID)
	}

	return false
}

func (builder *QueryBuilder) sinkScanOutputEffectivelyNotNullableBeforeRemap(
	node *plan.Node,
	colPos int,
) bool {
	if builder == nil || builder.qry == nil || node == nil ||
		node.NodeType != plan.Node_SINK_SCAN || colPos < 0 ||
		len(node.SourceStep) == 0 {
		return false
	}
	for _, sourceStep := range node.SourceStep {
		if sourceStep < 0 || int(sourceStep) >= len(builder.qry.Steps) ||
			!builder.outputSlotEffectivelyNotNullableBeforeRemap(
				builder.qry.Steps[sourceStep],
				colPos,
			) {
			return false
		}
	}
	return true
}

// materializedOutputExprBeforeRemap resolves output slots whose runtime value
// is computed from a child expression. Bind-time column types are insufficient
// at these boundaries because an outer join below the materializer can make a
// NOT NULL base column nullable.
//
// The bool distinguishes "this node owns the binding but the slot is invalid"
// from "this node does not own the binding". The former must fail closed rather
// than fall through to the generic binding-tag check.
func materializedOutputExprBeforeRemap(
	node *plan.Node,
	col *plan.ColRef,
) (expr *plan.Expr, childID int32, materialized bool) {
	if node == nil || col == nil || len(node.Children) != 1 {
		return nil, -1, false
	}

	childID = node.Children[0]
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_MATERIAL:
		if len(node.BindingTags) == 0 || node.BindingTags[0] != col.RelPos {
			return nil, -1, false
		}
		if col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
			return nil, -1, true
		}
		return node.ProjectList[col.ColPos], childID, true

	case plan.Node_AGG, plan.Node_SAMPLE:
		if len(node.BindingTags) < 2 {
			return nil, -1, false
		}
		if node.BindingTags[0] == col.RelPos {
			if col.ColPos < 0 || int(col.ColPos) >= len(node.GroupBy) {
				return nil, -1, true
			}
			return node.GroupBy[col.ColPos], childID, true
		}
		if node.BindingTags[1] == col.RelPos {
			if col.ColPos < 0 || int(col.ColPos) >= len(node.AggList) {
				return nil, -1, true
			}
			return node.AggList[col.ColPos], childID, true
		}
		return nil, -1, false

	case plan.Node_TIME_WINDOW:
		if len(node.BindingTags) < 2 {
			return nil, -1, false
		}
		if node.BindingTags[0] == col.RelPos {
			if col.ColPos < 0 || int(col.ColPos) >= len(node.AggList) {
				return nil, -1, true
			}
			return node.AggList[col.ColPos], childID, true
		}
		if node.BindingTags[1] == col.RelPos {
			for _, partitionExpr := range node.TimeWindowPartitionBy {
				partitionCol := partitionExpr.GetCol()
				if partitionCol != nil &&
					partitionCol.RelPos == col.RelPos &&
					partitionCol.ColPos == col.ColPos {
					return partitionExpr, childID, true
				}
			}
			return nil, -1, true
		}
		return nil, -1, false

	case plan.Node_WINDOW:
		if len(node.BindingTags) == 0 || node.BindingTags[0] != col.RelPos ||
			col.ColPos != node.GetWindowIdx() {
			return nil, -1, false
		}
		if len(node.WinSpecList) != 1 {
			return nil, -1, true
		}
		return node.WinSpecList[0], childID, true
	}

	return nil, -1, false
}

func (builder *QueryBuilder) nodeContainsBindingTag(nodeID, tag int32) bool {
	if builder == nil || builder.qry == nil ||
		nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}
	for _, bindingTag := range node.BindingTags {
		if bindingTag == tag {
			return true
		}
	}
	for _, childID := range node.Children {
		if builder.nodeContainsBindingTag(childID, tag) {
			return true
		}
	}
	return false
}

func dedupJoinUsesUnsupportedFloatShuffle(node *plan.Node) bool {
	if len(node.OnList) == 0 {
		return false
	}
	condition := node.OnList[0].GetF()
	if condition == nil || len(condition.Args) == 0 {
		return false
	}
	keyType := types.T(condition.Args[0].Typ.Id)
	return keyType == types.T_float32 || keyType == types.T_float64
}

// find mergegroup or mergegroup->filter node
func dontShuffle(node *plan.Node, builder *QueryBuilder) bool {
	if node.NodeType == plan.Node_AGG && !node.Stats.HashmapStats.Shuffle {
		return true
	}
	if node.NodeType == plan.Node_FILTER {
		if builder.qry.Nodes[node.Children[0]].NodeType == plan.Node_AGG && !builder.qry.Nodes[node.Children[0]].Stats.HashmapStats.Shuffle {
			return true
		}
	}
	return false
}

// to determine if groupby need to go shuffle
func determineShuffleForGroupBy(node *plan.Node, builder *QueryBuilder, afterRemap bool) {
	// Reprove every decision when planning is repeated or references are remapped.
	node.Stats.HashmapStats.ShuffleColIdx = -1
	node.Stats.HashmapStats.Shuffle = false

	if node.NodeType != plan.Node_AGG {
		return
	}
	if len(node.GroupBy) == 0 {
		return
	}
	if builder != nil {
		if _, ok := builder.distinctKeyLocalPreAggs[node]; ok {
			resetShuffleStrategy(node.Stats.HashmapStats)
			return
		}
		if idx, ok := builder.distinctKeyShuffleCols[node]; ok &&
			idx >= 0 && int(idx) < len(node.GroupBy) {
			resetShuffleStrategy(node.Stats.HashmapStats)
			node.Stats.HashmapStats.Shuffle = true
			node.Stats.HashmapStats.ShuffleColIdx = idx
			return
		}
	}
	// Non-COUNT DISTINCT states cannot be combined by MergeGroup today. DOP
	// planning therefore keeps the complete aggregate on one CN. A shuffle in
	// front of that single owner adds hashing and dispatch without exposing any
	// parallel aggregate owner, so it is never a useful group-shuffle topology.
	if RequiresSingleStageDistinctAgg(node) {
		return
	}

	// The split rule admits only large strict-prefix ROLLUPs. Its coarser
	// aggregate includes the empty set, so no data key can distribute every
	// level; preserve local partial aggregation and MergeGroup. For ordinary
	// grouping-set plans, especially smaller inputs, a shuffle can still be
	// cheaper than merging partial groups.
	if _, splitCoarse := builder.splitGroupingSetCoarseAggs[node]; splitCoarse {
		resetShuffleStrategy(node.Stats.HashmapStats)
		return
	}
	child := builder.qry.Nodes[node.Children[0]]

	// Reusing an aggregate owner adds no exchange. Prove key lineage before
	// applying the admission costs for establishing a new distribution.
	if child.NodeType == plan.Node_AGG {
		for i, expr := range node.GroupBy {
			if i < len(node.GroupingFlag) && !node.GroupingFlag[i] {
				continue
			}
			col, _ := GetHashColumn(expr)
			if owner, ok := reusableShuffleChild(col, node, builder, afterRemap); ok {
				if isStringAggregateShuffleKey(node, col) && owner.Stats.HashmapStats.ShuffleType == plan.ShuffleType_Range {
					continue
				}
				node.Stats.HashmapStats.ShuffleColIdx = int32(i)
				node.Stats.HashmapStats.Shuffle = true
				reuseShuffleStrategy(node.Stats.HashmapStats, owner)
				return
			}
		}
		// Keep local reduction before MergeGroup when the keys differ. Marginal
		// NDV does not bound the unreduced rows assigned to a hot group.
		return
	}

	if dontShuffle(child, builder) {
		return
	}

	standardShuffle := groupShuffleByCardinality(node.Stats.HashmapStats.HashmapSize,
		node.Stats.Outcnt/node.Stats.Selectivity/child.Stats.Outcnt, groupShuffleWorkers(child, builder))

	// The ordinary group estimate only accounts for the final number of groups.
	// A mergeable COUNT(DISTINCT) also retains its exact argument set, which can
	// be orders of magnitude larger. Compare that state with the input using the
	// same reduction-factor model: shuffling a large input is justified only when
	// the retained exact state is itself a material fraction of that input.
	_, distinctStateShuffle := shouldShuffleDistinctState(node, child, builder)
	spillPressureShuffle := !standardShuffle && !distinctStateShuffle && shouldShuffleGroupState(node, child, builder)
	if !standardShuffle && !distinctStateShuffle && !spillPressureShuffle {
		return
	}
	// A new hash distribution must pay for itself unless the group state does.
	hashAdmitted := node.Stats.HashmapStats.HashmapSize >= threshHoldForHashShuffle ||
		distinctStateShuffle || spillPressureShuffle

	// Any logical group-by column is constant for a physical equality key, so
	// it remains a valid distribution key even when it is omitted from the
	// local hash table. Preserve the highest-NDV choice to avoid skewing a
	// composite primary key on one of its lower-cardinality components.
	// boundDeterminedGroupNDVs caps a dependent at its single-column key's
	// NDV, so ties are common; groupShuffleKeyRank breaks them.
	idx, rank := -1, groupShuffleKeyUnranked
	highestNDV := float64(0)
	for i := range node.GroupBy {
		// Grouping-set branches replace inactive keys with the rollup
		// constant inside Group. A shuffle must happen before Group, so an
		// inactive key is not a valid distribution key: all rows would be
		// partitioned by their raw values and then collapse to one logical
		// group without a downstream MergeGroup. An empty grouping set has no
		// safe key and must retain the ordinary merge topology.
		if i < len(node.GroupingFlag) && !node.GroupingFlag[i] {
			continue
		}
		if idx < 0 || node.GroupBy[i].Ndv > highestNDV {
			highestNDV = node.GroupBy[i].Ndv
			idx, rank = i, groupShuffleKeyUnranked
			continue
		}
		if node.GroupBy[i].Ndv < highestNDV {
			continue
		}
		if rank == groupShuffleKeyUnranked {
			rank = groupShuffleKeyRank(node, builder, idx, afterRemap, hashAdmitted)
		}
		if r := groupShuffleKeyRank(node, builder, i, afterRemap, hashAdmitted); r > rank {
			idx, rank = i, r
		}
	}
	if idx < 0 {
		return
	}
	minimumGroupNDV := float64(ShuffleThreshHoldOfNDV)
	if spillPressureShuffle && !standardShuffle && !distinctStateShuffle {
		highestNDV = estimateNDVAfterSelection(highestNDV, child.Stats)
	}
	if distinctStateShuffle {
		// Keep enough logical groups to expose useful parallel ownership.
		// Hash/range shuffle then sends every row for one logical group to exactly
		// one Group operator, removing the exact-state MergeGroup altogether.
		minimumGroupNDV = shuffleDistinctGroupMinNDV
		highestNDV = estimateNDVAfterSelection(highestNDV, child.Stats)
	}
	if highestNDV < minimumGroupNDV {
		return
	}

	hashCol, typ := GetHashColumn(node.GroupBy[idx])
	if hashCol == nil || !groupShuffleSupportsType(typ) {
		return
	}
	node.Stats.HashmapStats.ShuffleColIdx = int32(idx)
	node.Stats.HashmapStats.Shuffle = true
	determineShuffleTypeWithColRefMode(hashCol, node, builder, afterRemap)
	if node.Stats.HashmapStats.ShuffleType == plan.ShuffleType_Hash && !hashAdmitted {
		node.Stats.HashmapStats.Shuffle = false
	}
}

// groupShuffleSupportsType reports whether a group shuffle can distribute on a
// key of this type. For now only integer and string types are supported.
func groupShuffleSupportsType(typ int32) bool {
	switch types.T(typ) {
	case types.T_int64, types.T_int32, types.T_int16, types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text:
		return true
	}
	return false
}

// Ranks of group keys with the same NDV, lowest first. The first key of the
// highest rank becomes the distribution key.
const (
	groupShuffleKeyUnranked = iota - 1
	// The group shuffle cannot distribute on the key, or the strategy it would
	// use is rejected, so choosing it would give up the shuffle.
	groupShuffleKeyUnusable
	groupShuffleKeyDependent
	// A physical key is what a join below is most likely partitioned on.
	groupShuffleKeyPhysical
	// The child is already distributed on the key, so no exchange is added.
	groupShuffleKeyReused
)

// groupShuffleKeyRank ranks a key by the strategy the group shuffle would
// actually use on it. The strategy is derived as the final decision derives it,
// then the node's strategy is put back.
func groupShuffleKeyRank(
	node *plan.Node,
	builder *QueryBuilder,
	groupByPos int,
	afterRemap bool,
	hashAdmitted bool,
) int {
	col, typ := GetHashColumn(node.GroupBy[groupByPos])
	if col == nil || !groupShuffleSupportsType(typ) {
		return groupShuffleKeyUnusable
	}
	// The exchange hashes a CHAR value's stored bytes, but the group compares
	// CHAR values without their trailing spaces, so equal values can reach
	// different owners. The tie-break must not move the distribution to such a
	// key; a CHAR key listed first is still chosen as before.
	if types.T(typ) == types.T_char {
		return groupShuffleKeyUnusable
	}
	hashmapStats := node.Stats.HashmapStats
	saved := *hashmapStats
	determineShuffleTypeWithColRefMode(col, node, builder, afterRemap)
	shuffleType, method := hashmapStats.ShuffleType, hashmapStats.ShuffleMethod
	*hashmapStats = saved
	if shuffleType == plan.ShuffleType_Hash && !hashAdmitted {
		return groupShuffleKeyUnusable
	}
	if method == plan.ShuffleMethod_Reuse {
		return groupShuffleKeyReused
	}
	if isPhysicalGroupByKey(node, groupByPos) {
		return groupShuffleKeyPhysical
	}
	return groupShuffleKeyDependent
}

// groupShuffleByCardinality reports whether groups are enough to shuffle a
// Group whose output is reduction times its input. Each of the workers partial
// Groups sees only its share of the input, so the reduction that saves a
// MergeGroup is per worker, not over the whole input: 11M rows into 500k
// groups on 8 workers leaves 8 x 500k partial groups.
func groupShuffleByCardinality(groups, reduction float64, workers int32) bool {
	if workers > 1 && reduction < 1 {
		reduction = min(1, reduction*float64(workers))
	}
	return groups >= threshHoldForShuffleGroup/math.Pow(reduction, 0.8)
}

// groupShuffleWorkers is the number of partial Group operators over child.
func groupShuffleWorkers(child *plan.Node, builder *QueryBuilder) int32 {
	if builder == nil || builder.qry == nil || child.Stats == nil {
		return 1
	}
	cpus := int32(system.GoMaxProcs())
	if builder.qry.MaxDop > 0 && builder.qry.MaxDop < int64(cpus) {
		cpus = int32(builder.qry.MaxDop)
	}
	return calcDOP(cpus, child.Stats, builder.isPrepareStatement)
}

// shouldShuffleGroupState recognizes replicated fixed-size group state that is
// expected to spill locally but fit with complete ownership after shuffle. This
// is a cost estimate, not allocation admission: runtime Group owns that budget.
// Unknown state layouts retain the existing cardinality-based policy.
func shouldShuffleGroupState(node, child *plan.Node, builder *QueryBuilder) bool {
	if builder == nil || builder.qry == nil || node.Stats == nil ||
		node.Stats.HashmapStats == nil || child.Stats == nil ||
		IsDefaultStats(node.Stats) || IsDefaultStats(child.Stats) ||
		len(node.GroupBy) == 0 || hasInactiveGroupingColumn(node.GroupingFlag) ||
		(len(node.GroupingFlag) != 0 && len(node.GroupingFlag) != len(node.GroupBy)) {
		return false
	}
	// Dynamic grouping expansion has runtime-owned key/state layout.
	if _, expands := DecodeGroupingSetExpandOption(child.ExtraOptions); expands {
		return false
	}
	rows, groups := child.Stats.Outcnt, node.Stats.HashmapStats.HashmapSize
	if rows <= 0 || groups <= 0 || math.IsNaN(rows) || math.IsNaN(groups) ||
		math.IsInf(rows, 0) || math.IsInf(groups, 0) || rows >= math.MaxInt64 || groups >= math.MaxInt64 {
		return false
	}
	workers := groupShuffleWorkers(child, builder)
	if workers <= 1 {
		return false
	}
	budget := colexec.ResolveSpillThreshold(node.SpillMem)
	// Group's small thresholds count groups, not bytes (unlike ShouldSpill).
	if budget < 10000 {
		return false
	}
	groups = min(groups, rows)
	partial := math.Ceil(min(groups, rows/float64(workers)))
	partitioned := math.Ceil(groups / float64(workers))
	if partial <= partitioned {
		return false
	}

	payload, known := knownFixedGroupStatePayload(node.GroupBy, node.AggList)
	if !known {
		return false
	}

	keys := node.GroupByHashKey
	if len(keys) >= len(node.GroupBy) && len(keys) != 0 {
		return false
	}
	keyCount := len(keys)
	if keyCount == 0 {
		keyCount = len(node.GroupBy)
	}
	// Match Group's codec choice: if any physical key is nullable, every
	// component includes a NULL marker. Logical dependent outputs still consume
	// payload above even when they are omitted from the physical equality key.
	keyWidth := float64(0)
	nullable := false
	seen := make(map[int32]struct{}, len(keys))
	for i := 0; i < keyCount; i++ {
		idx := int32(i)
		if len(keys) > 0 {
			idx = keys[i]
			if idx < 0 || int(idx) >= len(node.GroupBy) {
				return false
			}
			if _, duplicate := seen[idx]; duplicate {
				return false
			}
			seen[idx] = struct{}{}
		}
		expr := node.GroupBy[idx]
		width, _ := fixedTypeRetainedBytes(types.T(expr.Typ.Id))
		keyWidth += width
		nullable = nullable || !expr.Typ.NotNullable
	}
	if nullable {
		keyWidth += float64(keyCount)
	}
	estimateCells := hashtable.EstimateStringHashMapSize
	if keyWidth <= 8 {
		estimateCells = hashtable.EstimateInt64HashMapSize
	}
	retained := func(count float64) float64 {
		return float64(estimateCells(uint64(count))) + count*payload
	}
	return retained(partial) > float64(budget) && retained(partitioned) <= float64(budget)
}

// knownFixedGroupStatePayload bounds both optional distribution costing and
// logical key pruning to the same known state and raw input transport domain.
// Other aggregate layouts remain owned by their executors.
func knownFixedGroupStatePayload(groups, aggregates []*plan.Expr) (float64, bool) {
	payload := float64(0)
	for _, expr := range groups {
		if expr == nil {
			return 0, false
		}
		width, ok := shuffleGroupInputWidth(expr)
		if !ok {
			return 0, false
		}
		payload += width
	}
	for _, expr := range aggregates {
		if expr == nil || expr.Typ.Id != int32(types.T_int64) {
			return 0, false
		}
		agg := expr.GetF()
		if agg == nil || agg.Func == nil || uint64(agg.Func.Obj)&function.Distinct != 0 ||
			len(agg.Args) != 1 || agg.Args[0] == nil {
			return 0, false
		}
		id, overload := function.DecodeOverloadID(agg.Func.Obj)
		if (id != function.COUNT && id != function.STARCOUNT) || overload != 0 {
			return 0, false
		}
		if _, knownInput := shuffleGroupInputWidth(agg.Args[0]); !knownInput {
			return 0, false
		}
		// COUNT and STARCOUNT each retain one INT64 vector, without auxiliary state.
		payload += float64(types.T_int64.TypeLen())
	}

	return payload, true
}

// Group evaluates its expressions after shuffle. A fixed-width expression can
// still read a wide source vector (for example COUNT(length(text_col))). Keep
// the optional state-only cost model on inputs with known raw transport width.
func shuffleGroupInputWidth(expr *plan.Expr) (float64, bool) {
	if expr == nil || expr.PreparedNumeric != nil {
		return 0, false
	}
	if expr.GetCol() == nil {
		lit := expr.GetLit()
		if lit == nil || lit.Src != nil {
			return 0, false
		}
	}
	return fixedTypeRetainedBytes(types.T(expr.Typ.Id))
}

func countDistinctStateNDV(node *plan.Node, builder *QueryBuilder) float64 {
	maxNDV := float64(-1)
	if node == nil {
		return maxNDV
	}
	for _, expr := range node.AggList {
		if expr == nil {
			continue
		}
		agg := expr.GetF()
		if agg == nil || agg.Func == nil ||
			uint64(agg.Func.Obj)&function.Distinct == 0 {
			continue
		}
		baseID := int64(uint64(agg.Func.Obj) & function.DistinctMask)
		functionID, _ := function.DecodeOverloadID(baseID)
		if functionID != function.COUNT {
			continue
		}
		for _, arg := range agg.Args {
			if arg == nil {
				continue
			}
			// Aggregate arguments do not normally have Expr.Ndv populated by
			// ReCalcNodeStats. Resolve the estimate through the same table/expression
			// statistics path used elsewhere in the planner. Retain Expr.Ndv as a
			// fallback for remapped or synthesized expressions whose source column
			// is no longer available in tag2Table.
			maxNDV = max(maxNDV, arg.Ndv, getExprNdv(arg, builder))
		}
	}
	return maxNDV
}

func shouldShuffleDistinctState(
	node *plan.Node,
	child *plan.Node,
	builder *QueryBuilder,
) (float64, bool) {
	if child == nil || child.Stats == nil || child.Stats.Outcnt <= 0 {
		return -1, false
	}
	distinctStateRows := estimateNDVAfterSelection(
		countDistinctStateNDV(node, builder), child.Stats)
	if distinctStateRows <= 0 {
		return distinctStateRows, false
	}
	distinctRatio := distinctStateRows / child.Stats.Outcnt
	distinctFactor := 1 / math.Pow(distinctRatio, 0.8)
	return distinctStateRows,
		distinctStateRows >= threshHoldForShuffleGroup*distinctFactor
}

// shouldUseDistinctKeyPreAggregation selects the complement of complete final-
// group ownership. The selected topology preserves the existing local pair
// Group, then distributes only its surviving (group keys, DISTINCT key) rows.
func shouldUseDistinctKeyPreAggregation(node *plan.Node, builder *QueryBuilder) bool {
	if node == nil || builder == nil || builder.qry == nil || builder.compCtx == nil ||
		len(node.Children) != 1 || node.Children[0] < 0 ||
		int(node.Children[0]) >= len(builder.qry.Nodes) {
		return false
	}
	child := builder.qry.Nodes[node.Children[0]]
	distinctRows, shouldShuffle := shouldShuffleDistinctState(node, child, builder)
	if !shouldShuffle || distinctRows < shuffleDistinctGroupMinNDV {
		return false
	}
	if len(node.GroupBy) == 0 {
		return true
	}
	highestGroupNDV := float64(-1)
	activeGroupKeys := 0
	for i, groupBy := range node.GroupBy {
		if i < len(node.GroupingFlag) && !node.GroupingFlag[i] {
			continue
		}
		activeGroupKeys++
		ndv := max(groupBy.Ndv, getExprNdv(groupBy, builder))
		estimatedNDV := estimateNDVAfterSelection(ndv, child.Stats)
		if estimatedNDV <= 0 {
			return false
		}
		highestGroupNDV = max(highestGroupNDV, estimatedNDV)
	}
	return activeGroupKeys > 0 && highestGroupNDV < shuffleDistinctGroupMinNDV
}

func estimateNDVAfterSelection(ndv float64, stats *plan.Stats) float64 {
	if ndv <= 0 || math.IsNaN(ndv) || math.IsInf(ndv, 0) ||
		stats == nil || stats.Outcnt <= 0 ||
		math.IsNaN(stats.Outcnt) || math.IsInf(stats.Outcnt, 0) {
		return -1
	}
	estimate := min(ndv, stats.Outcnt)
	selectivity := stats.Selectivity
	// Zero is also the protobuf/default value for an unavailable estimate. Do
	// not turn missing statistics into a certain empty result.
	if selectivity > 0 && selectivity < 1 &&
		!math.IsNaN(selectivity) && !math.IsInf(selectivity, 0) {
		estimate = min(estimate, ndv*math.Pow(selectivity, 0.8))
	}
	return estimate
}

// default shuffle type for scan is hash
// for table with primary key, and ndv of first column in primary key is high enough, use range shuffle
// only support integer type
func determineShuffleForScan(node *plan.Node, builder *QueryBuilder) {
	node.Stats.HashmapStats.StringRanges = nil
	node.Stats.HashmapStats.Shuffle = true
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash
	if builder.optimizerHints != nil && builder.optimizerHints.determineShuffle == 2 { // always go hashshuffle for scan
		return
	}
	w := builder.getStatsInfoByTableID(node.TableDef.TblId)
	if w == nil || w.GetStats() == nil {
		return
	}

	var firstSortColName string
	if node.TableDef.ClusterBy != nil {
		firstSortColName = util.GetClusterByFirstColumn(node.TableDef.ClusterBy.Name)
	} else {
		// Catalog-only scans retain identity for cache invalidation without
		// loading sort-key metadata. Cached statistics do not prove a key;
		// keep hash shuffle unless the definition supplies that evidence.
		pkey := node.TableDef.Pkey
		if pkey == nil || len(pkey.Names) == 0 || pkey.PkeyColName == catalog.FakePrimaryKeyColName {
			return
		}
		firstSortColName = pkey.Names[0]
	}

	s := w.GetStats()
	if s.NdvMap[firstSortColName] < ShuffleThreshHoldOfNDV {
		return
	}
	minVal, hasMin := s.MinValMap[firstSortColName]
	maxVal, hasMax := s.MaxValMap[firstSortColName]
	if !hasMin || !hasMax {
		return
	}
	firstSortColID, ok := node.TableDef.Name2ColIndex[firstSortColName]
	if !ok {
		return
	}
	columnType := types.T(node.TableDef.Cols[firstSortColID].Typ.Id)
	switch columnType {
	case types.T_int64, types.T_int32, types.T_int16, types.T_uint64,
		types.T_uint32, types.T_uint16, types.T_char, types.T_varchar, types.T_text:
		node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
		node.Stats.HashmapStats.ShuffleColIdx = node.TableDef.Cols[firstSortColID].Typ.Id // actually this is specially used for sort key column type
		node.Stats.HashmapStats.ShuffleColMin = int64(minVal)
		node.Stats.HashmapStats.ShuffleColMax = int64(maxVal)
		histogram := s.ShuffleRangeMap[firstSortColName]
		if columnType.IsMySQLString() && histogram != nil && histogram.IsStrType &&
			histogram.Uniform < uniformThreshold && len(histogram.StringResult) > 0 {
			node.Stats.HashmapStats.StringRanges = histogram.StringResult
			node.Stats.HashmapStats.Ranges = nil
		} else {
			node.Stats.HashmapStats.Ranges = shouldUseShuffleRanges(histogram, firstSortColName)
		}
		node.Stats.HashmapStats.Nullcnt = int64(s.NullCntMap[firstSortColName])
	}
}

func determineShuffleMethod(nodeID int32, builder *QueryBuilder) {
	determineShuffleMethodWithColRefMode(nodeID, builder, false)
}

func determineShuffleMethodAfterRemap(nodeID int32, builder *QueryBuilder) {
	determineShuffleMethodWithColRefMode(nodeID, builder, true)
}

func determineShuffleMethodWithColRefMode(nodeID int32, builder *QueryBuilder, afterRemap bool) {
	if builder.optimizerHints != nil && builder.optimizerHints.determineShuffle == 1 {
		return
	}
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			determineShuffleMethodWithColRefMode(child, builder, afterRemap)
		}
	}
	switch node.NodeType {
	case plan.Node_AGG:
		determineShuffleForGroupBy(node, builder, afterRemap)
	case plan.Node_TABLE_SCAN:
		determineShuffleForScan(node, builder)
	case plan.Node_JOIN:
		determineShuffleForJoinWithColRefMode(node, builder, afterRemap)
	default:
	}
}

// second pass of determine shuffle
func determineShuffleMethod2(nodeID, parentID int32, builder *QueryBuilder) {
	if builder.optimizerHints != nil && builder.optimizerHints.determineShuffle == 1 {
		return
	}
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			determineShuffleMethod2(child, nodeID, builder)
		}
	}
	if parentID == -1 {
		return
	}
	parent := builder.qry.Nodes[parentID]

	if node.NodeType == plan.Node_JOIN && node.Stats.HashmapStats.ShuffleTypeForMultiCN == plan.ShuffleTypeForMultiCN_Hybrid {
		if parent.NodeType == plan.Node_AGG && parent.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse {
			// Hybrid keeps the probe key local to each CN. It can feed another
			// hybrid join, but a grouped aggregate needs one cluster-global owner
			// for every key. Normalize stale or future invalid reuse decisions.
			parent.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			parent.Stats.HashmapStats.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Simple
		}
		if node.Stats.HashmapStats.HashmapSize <= threshHoldForHybirdShuffle {
			node.Stats.HashmapStats.Shuffle = false
			if parent.NodeType == plan.Node_AGG {
				parent.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			}
		}
	}
}

func shouldUseHashShuffle(s *pb.ShuffleRange) bool {
	if s == nil || math.IsNaN(s.Overlap) {
		return true
	}
	if s.Overlap > overlapThreshold && s.Result == nil {
		return true
	}
	return false
}

func shouldUseShuffleRanges(s *pb.ShuffleRange, colname string) []float64 {
	if s == nil || math.IsNaN(s.Uniform) || s.Result == nil {
		return nil
	}
	if s.Uniform < uniformThreshold {
		return s.Result
	}
	return nil
}
