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

package physical

import (
	"math"
	"slices"
)

// IntegralRangeLayout is an ordered integer key domain and inclusive routing
// cuts. Signed values must first be mapped monotonically to uint64. The
// first/last buckets receive out-of-domain values too; Min/Max describe the
// estimated data domain, not routing restrictions.
type IntegralRangeLayout struct {
	Min, Max uint64
	Cuts     []uint64
}

// IntegralRangeCuts reproduces the integer min/max router's floor step.
// Histogram cuts, when provided, already have inclusive-end semantics.
func IntegralRangeCuts(minKey, maxKey uint64, buckets int, histogram []uint64) (IntegralRangeLayout, bool) {
	layout := IntegralRangeLayout{Min: minKey, Max: maxKey}
	if minKey > maxKey || buckets < 1 {
		return layout, false
	}
	if len(histogram) != 0 {
		if len(histogram) != buckets-1 || !slices.IsSorted(histogram) {
			return layout, false
		}
		layout.Cuts = histogram
		return layout, true
	}
	if buckets == 1 {
		return layout, true
	}
	step := (maxKey - minKey) / uint64(buckets)
	if step == 0 {
		return layout, false
	}
	layout.Cuts = make([]uint64, buckets-1)
	for i := range layout.Cuts {
		layout.Cuts[i] = minKey + step*uint64(i+1) - 1
	}
	return layout, true
}

// RangeRoutingScenario assumes uniform integral key values over the source
// domain and ideal key-based source ownership. An object's midpoint owner and
// skew/filters/NULLs may differ; these fractions are not row-share proofs.
type RangeRoutingScenario struct {
	RemoteFraction     float64
	PeakBucketFraction float64
	PeakOwnerFraction  float64
}

// RangeKeySideCost distinguishes a range-based work scenario from the
// uniform-owner fallback used when source affinity is unknown.
type RangeKeySideCost struct {
	UsesRangeScenario bool
	RangeRoutingScenario
}

type EquivalentRangeKeyCost struct {
	Probe, Build         RangeKeySideCost
	Remote               Transfer
	RiskResidentPerOwner Quantity
	AllRowsSingleBucket  Quantity
}

// PreferTo compares only equivalent, legal range routes. An assumed
// uniform distribution is allowed on the reference, not on the alternative.
func (key EquivalentRangeKeyCost) PreferTo(reference EquivalentRangeKeyCost, available Quantity) bool {
	return key.Probe.UsesRangeScenario && key.Build.UsesRangeScenario &&
		key.Probe.PeakBucketFraction < 1 && key.Build.PeakBucketFraction < 1 &&
		key.RiskResidentPerOwner.valid() && key.AllRowsSingleBucket.valid() &&
		key.Remote.PreferTo(reference.Remote, Known(max(key.RiskResidentPerOwner.Value, key.AllRowsSingleBucket.Value)), available)
}

// EstimateRangeRouting compares a scan layout (one bucket per owner) with
// an execution layout (lanes contiguous buckets per owner, same owner order).
// All counts are clipped to the source data domain, including the unbounded
// first/last target intervals. No individual keys are enumerated.
func EstimateRangeRouting(source, target IntegralRangeLayout, lanes int) (RangeRoutingScenario, bool) {
	owners := len(source.Cuts) + 1
	if source.Min > source.Max || target.Min > target.Max || lanes <= 0 || owners > math.MaxInt/lanes ||
		len(target.Cuts)+1 != owners*lanes || !slices.IsSorted(source.Cuts) || !slices.IsSorted(target.Cuts) {
		return RangeRoutingScenario{}, false
	}
	total := intervalValues(source.Min, source.Max)
	var result RangeRoutingScenario
	var local, ownerCount float64
	for i := 0; i <= len(target.Cuts); i++ {
		lo, hi, ok := clippedBucket(source.Min, source.Max, target.Cuts, i)
		if ok {
			count := intervalValues(lo, hi)
			ownerCount += count
			result.PeakBucketFraction = max(result.PeakBucketFraction, count/total)
			if sl, sh, valid := clippedBucket(source.Min, source.Max, source.Cuts, i/lanes); valid {
				local += intervalValues(max(lo, sl), min(hi, sh))
			}
		}
		if (i+1)%lanes == 0 {
			result.PeakOwnerFraction = max(result.PeakOwnerFraction, ownerCount/total)
			ownerCount = 0
		}
	}
	result.RemoteFraction = max(0, min(1, 1-local/total))
	return result, true
}

func intervalValues(lo, hi uint64) float64 {
	if hi < lo {
		return 0
	}
	return float64(hi-lo) + 1
}

func clippedBucket(lo, hi uint64, cuts []uint64, bucket int) (uint64, uint64, bool) {
	if bucket > 0 {
		prev := cuts[bucket-1]
		if prev == math.MaxUint64 {
			return 0, 0, false
		}
		lo = max(lo, prev+1)
	}
	if bucket < len(cuts) {
		hi = min(hi, cuts[bucket])
	}
	return lo, hi, lo <= hi
}
