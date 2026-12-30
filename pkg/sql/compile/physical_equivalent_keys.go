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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
)

// shuffleRoute describes only a legal global repartition.
// The winning key's locality is also the baseline for other deliveries.
type shuffleRoute struct {
	node         *plan.Node
	cost         physical.JoinCost
	probe, build physical.RangeKeySideCost
}

func (r joinPricing) chooseKey(q *plan.Query, node *plan.Node, keys []joinRangeKey, limit physical.Quantity) shuffleRoute {
	h := node.Stats.HashmapStats
	ref := int(h.ShuffleColIdx)
	idx := slices.IndexFunc(keys, func(k joinRangeKey) bool { return k.Condition == ref })
	if idx < 0 {
		return shuffleRoute{node: node}
	}
	best := r.route(node, keys[idx])
	if h.ShuffleType != plan.ShuffleType_Range || !types.T(keys[idx].Type).IsInteger() || !best.cost.Remote.Dense.Known {
		return best
	}
	for _, key := range keys {
		if key.Condition == ref || !key.Probe.Known || !key.Build.Known || !key.NDV.Known || key.NDV.Value < plan2.ShuffleThreshHoldOfNDV {
			continue
		}
		candidate := equivalentRangeKeyNode(q, node, key)
		if candidate == nil {
			continue
		}
		work := r.route(candidate, key)
		if work.probe.UsesRangeScenario && work.build.UsesRangeScenario &&
			work.probe.PeakBucketFraction < 1 && work.build.PeakBucketFraction < 1 &&
			work.cost.PreferTo(best.cost, limit) {
			best = work
		}
	}
	return best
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

func (r joinPricing) route(node *plan.Node, key joinRangeKey) shuffleRoute {
	h := node.Stats.HashmapStats
	work := shuffleRoute{node: node}
	var target physical.IntegralRangeLayout
	if h.ShuffleType == plan.ShuffleType_Range && types.T(key.Type).IsInteger() {
		buckets := len(r.owners) * r.lanes
		signed, unsigned := routing.RangeBoundaries(types.T(key.Type), node.Stats, buckets)
		var ok bool
		target, ok = integralKeyLayout(key.Type, h.ShuffleColMin, h.ShuffleColMax, buckets, signed, unsigned)
		if !ok {
			return work
		}
	} else {
		// A row hash or an unmodelled domain gives no range evidence.
		key.Probe, key.Build = scanRangeAffinity{}, scanRangeAffinity{}
	}
	work.probe = rangeKeySide(key.Probe, target, r.owners, r.lanes)
	work.build = rangeKeySide(key.Build, target, r.owners, r.lanes)
	work.cost = r.Shuffle(work.probe.RemoteFraction, work.build.RemoteFraction, r.resident(work.build.PeakBucketFraction))
	return work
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
