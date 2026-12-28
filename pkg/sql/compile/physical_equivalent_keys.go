// Copyright 2026 Matrix Origin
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

package compile

import (
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
)

// rangeInputs are estimates for a fixed join placement. No scope,
// mutable predicate or runtime grant crosses into the cost policy.
type rangeInputs struct {
	owners        []string
	lanes         int
	probe, build  projectedInput
	buildRiskRows physical.Quantity
}

func (c *Compile) selectRangeShuffleKey(node, left, right *plan.Node, probe, build []*Scope, workers engine.Nodes) *plan.Node {
	q := c.pn.GetQuery()
	h := node.GetStats().GetHashmapStats()
	if c.execType != plan2.ExecTypeAP_MULTICN || len(workers) < 2 || len(workers) != len(c.cnList) || c.isPrepare || c.proc == nil ||
		left == nil || right == nil || len(node.OnList) < 2 || h.GetShuffleType() != plan.ShuffleType_Range ||
		!canChangeRangeKey(q, node) || node.Stats.Dop <= 0 {
		return node
	}
	if !c.broadcastJoinUsesHash(joinWithPrivateConditions(node)) {
		return node
	}
	local := c.currentCNWorker().ID
	r := rangeInputs{lanes: int(node.Stats.Dop)}
	if local == "" || r.lanes > math.MaxInt32/len(workers) {
		return node
	}
	for _, w := range workers {
		if w.Id == "" || w.Mcpu <= 0 || slices.Contains(r.owners, w.Id) {
			return node
		}
		r.owners = append(r.owners, w.Id)
	}
	if !slices.Contains(r.owners, local) {
		return node
	}
	po, ok := stageOwners(probe, workers)
	if !ok || len(po) < 2 {
		return node
	}
	if _, ok := stageOwners(build, workers); !ok {
		return node
	}
	limit := c.localQueryRemaining()
	if limit == 0 {
		return node
	}
	r.probe, r.build = projectInput(left), projectInput(right)
	r.buildRiskRows = r.build.Rows
	if bound, ok := plan2.ResidualInequalityBuildCapacityBound(q, right.NodeId); ok && r.build.Rows.Known && finiteEstimate(bound) {
		r.buildRiskRows = physical.Known(max(r.build.Rows.Value, bound))
	}
	keys := joinRangeKeys(q, node, left, right, probe, build, workers)
	return r.chooseKey(q, node, keys, physical.Known(float64(limit)))
}

// The reference is the incumbent; rank only alternatives we can actually
// lower. No second trial policy runs alongside the real selector.
func (r rangeInputs) chooseKey(q *plan.Query, node *plan.Node, keys []joinRangeKey, limit physical.Quantity) *plan.Node {
	ref := int(node.Stats.HashmapStats.ShuffleColIdx)
	idx := slices.IndexFunc(keys, func(k joinRangeKey) bool { return k.Condition == ref })
	if idx < 0 || len(keys) < 2 {
		return node
	}
	best, ok := r.cost(node.Stats, keys[idx])
	if !ok || !best.Remote.Dense.Known || !best.Remote.Declared.Known {
		return node
	}
	selected := node
	for _, key := range keys {
		if key.Condition == ref || !key.Probe.Known || !key.Build.Known || !key.NDV.Known || key.NDV.Value < plan2.ShuffleThreshHoldOfNDV {
			continue
		}
		candidate := equivalentRangeKeyNode(q, node, key)
		if candidate == nil {
			continue
		}
		work, ok := r.cost(candidate.Stats, key)
		if ok && work.PreferTo(best, limit) {
			best, selected = work, candidate
		}
	}
	if selected != node {
		selected.OnList = plan2.DeepCopyExprList(node.OnList)
		if !plan2.IsEquiJoinCondition(selected.OnList[selected.Stats.HashmapStats.ShuffleColIdx]) {
			return node
		}
	}
	return selected
}

// Existing consumers of a reused shuffle layout have already planned its
// key. Until general property propagation can replan them, do not alter it.
func canChangeRangeKey(q *plan.Query, node *plan.Node) bool {
	h := node.GetStats().GetHashmapStats()
	if q == nil || h == nil || !h.Shuffle || h.ShuffleMethod != plan.ShuffleMethod_Normal ||
		h.ShuffleTypeForMultiCN != plan.ShuffleTypeForMultiCN_Simple || node.JoinType != plan.Node_INNER ||
		node.IsRightJoin || node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 {
		return false
	}
	if len(node.RuntimeFilterBuildList) != 1 || len(node.RuntimeFilterProbeList) != 1 {
		return false
	}
	a, b := node.RuntimeFilterBuildList[0], node.RuntimeFilterProbeList[0]
	if a == nil || b == nil || a.Tag != b.Tag || a.Expr != nil || b.Expr != nil || a.BuildExpr != nil || b.BuildExpr != nil {
		return false
	}
	for _, parent := range q.Nodes {
		if parent == nil || !slices.Contains(parent.Children, node.NodeId) {
			continue
		}
		p := parent.GetStats().GetHashmapStats()
		if p != nil && p.Shuffle && p.ShuffleMethod == plan.ShuffleMethod_Reuse {
			return false
		}
	}
	return true
}

// Construct only the candidate routing metadata, preserving all join
// predicates and logical statistics. The scan's range metadata already uses
// the same representation consumed by constructShuffleOperatorForJoin.
func equivalentRangeKeyNode(q *plan.Query, node *plan.Node, key joinRangeKey) *plan.Node {
	id := key.Probe.ScanNode
	if q == nil || node == nil || node.GetStats().GetHashmapStats() == nil || !key.NDV.Known ||
		!key.Probe.Known || id < 0 || int(id) >= len(q.Nodes) || key.Condition < 0 || key.Condition >= len(node.OnList) {
		return nil
	}
	scan := q.Nodes[id].GetStats().GetHashmapStats()
	if scan == nil || scan.ShuffleType != plan.ShuffleType_Range || scan.ShuffleColIdx != key.Type {
		return nil
	}
	copyNode, stats, h := *node, *node.Stats, *node.Stats.HashmapStats
	h.ShuffleColIdx, h.ShuffleColMin, h.ShuffleColMax = int32(key.Condition), scan.ShuffleColMin, scan.ShuffleColMax
	h.Ranges, h.Nullcnt, h.StringRanges = scan.Ranges, scan.Nullcnt, nil
	stats.HashmapStats, copyNode.Stats = &h, &stats
	if !plan2.ShuffleJoinCandidateSurvivesRecheck(&copyNode, key.NDV.Value) {
		return nil
	}
	return &copyNode
}

func (r rangeInputs) cost(stats *plan.Stats, key joinRangeKey) (physical.EquivalentRangeKeyCost, bool) {
	owners, lanes := len(r.owners), r.lanes
	buckets := owners * lanes
	h := stats.GetHashmapStats()
	signed, unsigned := routing.RangeBoundaries(types.T(key.Type), stats, buckets)
	target, ok := integralKeyLayout(key.Type, h.ShuffleColMin, h.ShuffleColMax, buckets, signed, unsigned)
	if !ok {
		return physical.EquivalentRangeKeyCost{}, false
	}
	work := physical.EquivalentRangeKeyCost{
		Probe: rangeKeySide(key.Probe, target, r.owners, lanes),
		Build: rangeKeySide(key.Build, target, r.owners, lanes)}
	work.Remote = r.probe.payload().Scale(work.Probe.RemoteFraction).Add(r.build.payload().Scale(work.Build.RemoteFraction))
	if r.buildRiskRows.Known {
		// Scenario component projection: charge each lane as if it held the
		// busiest bucket. It is not a bound on a real skewed build or on peak
		// query memory. Also expose the key-independent one-bucket risk case.
		rows := r.buildRiskRows.Value * work.Build.PeakBucketFraction * float64(lanes)
		if finiteEstimate(rows) {
			work.RiskResidentPerOwner = buildResident(physical.Known(rows), r.build.DeclaredRowBytes, lanes, lanes)
		}
		work.AllRowsSingleBucket = buildResident(r.buildRiskRows, r.build.DeclaredRowBytes, 1, 1)
	}
	return work, true
}

func rangeKeySide(source scanRangeAffinity, target physical.IntegralRangeLayout, owners []string, lanes int) physical.RangeKeySideCost {
	// Explicit unknown-distribution comparison scenario, not a proof.
	result := physical.RangeKeySideCost{RangeRoutingScenario: physical.RangeRoutingScenario{
		RemoteFraction: 1 - 1/float64(len(owners)), PeakBucketFraction: 1 / float64(len(owners)*lanes), PeakOwnerFraction: 1 / float64(len(owners)),
	}}
	if !source.Known || source.Nulls != 0 || !slices.Equal(source.Owners, owners) {
		return result
	}
	layout, ok := integralKeyLayout(source.Type, source.Min, source.Max, len(owners), source.SignedCuts, source.UnsignedCuts)
	if !ok {
		return result
	}
	if scenario, valid := physical.EstimateRangeRouting(layout, target, lanes); valid {
		result.UsesRangeScenario, result.RangeRoutingScenario = true, scenario
	}
	return result
}

func integralKeyLayout(typ int32, minKey, maxKey int64, buckets int, signed []int64, unsigned []uint64) (physical.IntegralRangeLayout, bool) {
	t := types.T(typ)
	if t.IsSignedInt() {
		if len(unsigned) > 0 {
			return physical.IntegralRangeLayout{}, false
		}
		ordered := func(v int64) uint64 { return uint64(v) ^ (uint64(1) << 63) }
		cuts := make([]uint64, len(signed))
		for i, v := range signed {
			cuts[i] = ordered(v)
		}
		return physical.IntegralRangeCuts(ordered(minKey), ordered(maxKey), buckets, cuts)
	}
	if t.IsUnsignedInt() && len(signed) == 0 {
		return physical.IntegralRangeCuts(uint64(minKey), uint64(maxKey), buckets, unsigned)
	}
	return physical.IntegralRangeLayout{}, false
}
