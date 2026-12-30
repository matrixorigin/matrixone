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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEstimateRangeRoutingMatchesIntegralKeyEnumeration(t *testing.T) {
	for _, c := range []struct {
		name                                       string
		sourceMin, sourceMax, targetMin, targetMax uint64
		owners, lanes                              int
	}{
		{"aligned", 1, 101, 1, 101, 2, 2},
		{"different-cuts", 1, 100, 31, 80, 2, 3},
		{"outside-target-domain", 1, 100, 1, 12, 3, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			source, ok := IntegralRangeCuts(c.sourceMin, c.sourceMax, c.owners, nil)
			require.True(t, ok)
			target, ok := IntegralRangeCuts(c.targetMin, c.targetMax, c.owners*c.lanes, nil)
			require.True(t, ok)
			got, ok := EstimateRangeRouting(source, target, c.lanes)
			require.True(t, ok)
			// Independent oracle: execute the min/max routing formula for each
			// key in a tiny domain, rather than intersect interval endpoints.
			route := func(key, lo, hi uint64, n int) int {
				if key <= lo {
					return 0
				}
				if key >= hi {
					return n - 1
				}
				return min(n-1, int((key-lo)/((hi-lo)/uint64(n))))
			}
			var remote int
			bucketCounts, ownerCounts := make([]int, c.owners*c.lanes), make([]int, c.owners)
			for k := c.sourceMin; k <= c.sourceMax; k++ {
				a, b := route(k, c.sourceMin, c.sourceMax, c.owners), route(k, c.targetMin, c.targetMax, c.owners*c.lanes)
				if a != b/c.lanes {
					remote++
				}
				bucketCounts[b]++
				ownerCounts[b/c.lanes]++
			}
			total := float64(c.sourceMax - c.sourceMin + 1)
			peak := func(xs []int) float64 {
				n := 0
				for _, x := range xs {
					n = max(n, x)
				}
				return float64(n) / total
			}
			require.InDelta(t, float64(remote)/total, got.RemoteFraction, 1e-12)
			require.InDelta(t, peak(bucketCounts), got.PeakBucketFraction, 1e-12)
			require.InDelta(t, peak(ownerCounts), got.PeakOwnerFraction, 1e-12)
		})
	}
}

func TestRangeRoutingHistogramAndFullDomain(t *testing.T) {
	source, ok := IntegralRangeCuts(0, math.MaxUint64, 2, []uint64{math.MaxInt64})
	require.True(t, ok)
	target, ok := IntegralRangeCuts(0, math.MaxUint64, 4, []uint64{0, math.MaxInt64, math.MaxInt64})
	require.True(t, ok)
	got, ok := EstimateRangeRouting(source, target, 2)
	require.True(t, ok)
	require.Equal(t, 0.0, got.RemoteFraction)
	require.InDelta(t, 0.5, got.PeakBucketFraction, 1e-12)
	require.InDelta(t, 0.5, got.PeakOwnerFraction, 1e-12)
	_, ok = IntegralRangeCuts(0, 10, 20, nil)
	require.False(t, ok)
	_, ok = IntegralRangeCuts(0, 10, 3, []uint64{4, 3})
	require.False(t, ok)
	_, ok = EstimateRangeRouting(source, target, 1)
	require.False(t, ok)
}
