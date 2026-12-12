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

package graphbench

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func measurement(query string, latencyMS []int64, plan PhysicalPlan, logical LogicalSummary) Measurement {
	m := Measurement{Case: "c", Row: rowSelective, Query: query, CNs: 1, Logical: logical}
	for _, ms := range latencyMS {
		m.LatencyNS = append(m.LatencyNS, ms*1e6)
	}
	m.Physical = []PhysicalPlan{plan}
	return m
}

func shape(scans, joins int) (PhysicalPlan, LogicalSummary) {
	p := PhysicalPlan{BuildPlanNS: 1e6, MemoryBytes: 1000, Operators: map[string]int{"tablescan": scans, "hash join": joins}, Addresses: map[string]int{"cn0": 1}}
	l := LogicalSummary{Counts: map[string]int{"Table Scan": scans, "Join": joins}, Scanned: map[string]int64{"t": 100}, JoinRows: 10}
	return p, l
}

func TestEvaluateAcceptanceRules(t *testing.T) {
	p, l := shape(2, 1)
	base := measurement("matching", []int64{10, 10, 10}, p, l)

	// Same shape, within 10% and within the planning slack: pass.
	v := Evaluate([]Measurement{measurement("graph", []int64{10, 11, 10}, p, l), base})
	require.Len(t, v, 1)
	require.True(t, v[0].SameShape)
	require.Empty(t, v[0].Failures)

	// 20% slower with the same shape fails.
	v = Evaluate([]Measurement{measurement("graph", []int64{12, 12, 12}, p, l), base})
	require.Contains(t, v[0].Failures, "median latency 1.20x")

	// Planning: 2 ms absolute slack wins over 20% of 1 ms.
	slow := p
	slow.BuildPlanNS = 3.5e6
	v = Evaluate([]Measurement{measurement("graph", []int64{10}, slow, l), base})
	require.Equal(t, []string{"planning 3.500 ms > 3.000 ms allowed"}, v[0].Failures)

	// An extra scan is a regression and a shape mismatch.
	p3, l3 := shape(3, 1)
	v = Evaluate([]Measurement{measurement("graph", []int64{5}, p3, l3), base})
	require.False(t, v[0].SameShape)
	require.Contains(t, v[0].Failures, "extra tablescan: 3 > 2")
	require.Contains(t, v[0].Failures, "plan shape differs from the matching baseline")

	// The same shape must scan the same rows.
	l2 := l
	l2.Scanned = map[string]int64{"t": 101}
	v = Evaluate([]Measurement{measurement("graph", []int64{10}, p, l2), base})
	require.Contains(t, v[0].Failures, "scanned rows differ: map[t:101] vs map[t:100]")
}

func TestPercentile(t *testing.T) {
	xs := []int64{5, 1, 4, 2, 3, 6, 7, 8, 9, 10}
	require.Equal(t, float64(5), percentile(xs, percentileMedian))
	require.Equal(t, float64(10), percentile(xs, percentileTail))
	require.Equal(t, float64(0), percentile(nil, percentileMedian))
}

func TestBatches(t *testing.T) {
	require.Equal(t, [][2]int64{{0, 4}, {5, 9}, {10, 11}}, batches(12, 5))
	// One load batch; the first row is skipped.
	require.Equal(t, []string{"insert into t select result from generate_series(1, 11) g"}, insertSeries("t", 1, 12, "result"))
	require.Len(t, insertSeries("t", 0, 2*loadBatch+1, "result"), 3)
}
