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
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
)

// Acceptance thresholds of the design doc's "Performance acceptance".
const (
	maxLatencyRatio  = 1.10 // median execution time, same plan shape
	maxMemoryRatio   = 1.10 // peak memory, same plan shape
	planSlackRatio   = 1.20 // planning time, relative ...
	planSlackAbsNS   = 2e6  // ... or absolute, whichever is larger
	nanosPerMilli    = 1e6
	percentileMedian = 0.50
	percentileTail   = 0.95
)

// Verdict compares a case's graph query with one of its baselines.
type Verdict struct {
	Case, Row, Baseline string
	CNs                 int
	Matching            bool // the baseline whose plan the graph plan must equal

	GraphMedianMS, BaseMedianMS float64
	GraphP95MS, BaseP95MS       float64
	GraphPlanMS, BasePlanMS     float64
	GraphMemory, BaseMemory     int64
	GraphNetwork, BaseNetwork   int64
	GraphSpill, BaseSpill       int64
	GraphNodes, BaseNodes       int // compute nodes the plan ran on

	SameShape bool
	Failures  []string // violated acceptance rules
}

func (v Verdict) Pass() bool { return len(v.Failures) == 0 }

// percentile returns the nearest-rank percentile of xs.
func percentile(xs []int64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	i := int(p*float64(len(s))+0.5) - 1
	i = max(0, min(i, len(s)-1))
	return float64(s[i])
}

func medianOf(plans []PhysicalPlan, field func(PhysicalPlan) int64) int64 {
	xs := make([]int64, len(plans))
	for i, p := range plans {
		xs[i] = field(p)
	}
	return int64(percentile(xs, percentileMedian))
}

// Evaluate applies the acceptance rules to a case's measurements: the graph
// query is ms[0] and each later entry is a baseline.
func Evaluate(ms []Measurement) []Verdict {
	g := ms[0]
	out := make([]Verdict, 0, len(ms)-1)
	for i, b := range ms[1:] {
		v := Verdict{
			Case: g.Case, Row: g.Row, Baseline: b.Query, CNs: g.CNs, Matching: i == 0,
			GraphMedianMS: percentile(g.LatencyNS, percentileMedian) / nanosPerMilli,
			BaseMedianMS:  percentile(b.LatencyNS, percentileMedian) / nanosPerMilli,
			GraphP95MS:    percentile(g.LatencyNS, percentileTail) / nanosPerMilli,
			BaseP95MS:     percentile(b.LatencyNS, percentileTail) / nanosPerMilli,
		}
		gPlan := medianOf(g.Physical, func(p PhysicalPlan) int64 { return p.BuildPlanNS })
		bPlan := medianOf(b.Physical, func(p PhysicalPlan) int64 { return p.BuildPlanNS })
		v.GraphPlanMS, v.BasePlanMS = float64(gPlan)/nanosPerMilli, float64(bPlan)/nanosPerMilli
		v.GraphMemory = medianOf(g.Physical, func(p PhysicalPlan) int64 { return p.MemoryBytes })
		v.BaseMemory = medianOf(b.Physical, func(p PhysicalPlan) int64 { return p.MemoryBytes })
		v.GraphNetwork = medianOf(g.Physical, func(p PhysicalPlan) int64 { return p.NetworkBytes })
		v.BaseNetwork = medianOf(b.Physical, func(p PhysicalPlan) int64 { return p.NetworkBytes })
		v.GraphSpill = medianOf(g.Physical, func(p PhysicalPlan) int64 { return p.SpillBytes })
		v.BaseSpill = medianOf(b.Physical, func(p PhysicalPlan) int64 { return p.SpillBytes })
		gLast, bLast := g.Physical[len(g.Physical)-1], b.Physical[len(b.Physical)-1]
		v.GraphNodes, v.BaseNodes = len(gLast.Addresses), len(bLast.Addresses)

		fail := func(format string, args ...any) { v.Failures = append(v.Failures, fmt.Sprintf(format, args...)) }
		if limit := max(float64(bPlan)+planSlackAbsNS, float64(bPlan)*planSlackRatio); float64(gPlan) > limit {
			fail("planning %.3f ms > %.3f ms allowed", v.GraphPlanMS, limit/nanosPerMilli)
		}
		// Extra scans, joins or exchanges are regressions even when timings pass.
		gShape, bShape := gLast.ShapeOperators(), bLast.ShapeOperators()
		for _, op := range slices.Sorted(maps.Keys(gShape)) {
			if gShape[op] > bShape[op] {
				fail("extra %s: %d > %d", op, gShape[op], bShape[op])
			}
		}
		if v.GraphSpill > v.BaseSpill {
			fail("extra spill: %d > %d bytes", v.GraphSpill, v.BaseSpill)
		}
		v.SameShape = maps.Equal(gShape, bShape) &&
			g.Logical.Counts["Table Scan"] == b.Logical.Counts["Table Scan"] &&
			g.Logical.Counts["Join"] == b.Logical.Counts["Join"]
		if v.SameShape {
			if !maps.Equal(g.Logical.Scanned, b.Logical.Scanned) {
				fail("scanned rows differ: %v vs %v", g.Logical.Scanned, b.Logical.Scanned)
			}
			if g.Logical.JoinRows != b.Logical.JoinRows {
				fail("join rows differ: %d vs %d", g.Logical.JoinRows, b.Logical.JoinRows)
			}
			if v.GraphNetwork != v.BaseNetwork {
				fail("network bytes differ: %d vs %d", v.GraphNetwork, v.BaseNetwork)
			}
			if v.BaseMedianMS > 0 && v.GraphMedianMS > v.BaseMedianMS*maxLatencyRatio {
				fail("median latency %.2fx", v.GraphMedianMS/v.BaseMedianMS)
			}
			if v.BaseMemory > 0 && float64(v.GraphMemory) > float64(v.BaseMemory)*maxMemoryRatio {
				fail("memory %.2fx", float64(v.GraphMemory)/float64(v.BaseMemory))
			}
		} else if v.Matching {
			fail("plan shape differs from the matching baseline")
		}
		out = append(out, v)
	}
	return out
}

// Markdown renders verdicts as a table; only matching baselines decide pass.
func Markdown(title string, verdicts []Verdict) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## %s\n\n", title)
	b.WriteString("| Case | Row | CNs | Baseline | Median ms graph / base | p95 ms graph / base | Plan ms graph / base | Memory graph / base | Network graph / base | Nodes | Same shape | Result |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	sort.SliceStable(verdicts, func(i, j int) bool { return verdicts[i].Case < verdicts[j].Case })
	for _, v := range verdicts {
		result := "pass"
		if !v.Pass() {
			result = "FAIL: " + strings.Join(v.Failures, "; ")
		}
		if !v.Matching {
			result = "reference (" + result + ")"
		}
		fmt.Fprintf(&b, "| %s | %s | %d | %s | %.2f / %.2f | %.2f / %.2f | %.3f / %.3f | %d / %d | %d / %d | %d / %d | %t | %s |\n",
			v.Case, v.Row, v.CNs, v.Baseline, v.GraphMedianMS, v.BaseMedianMS, v.GraphP95MS, v.BaseP95MS,
			v.GraphPlanMS, v.BasePlanMS, v.GraphMemory, v.BaseMemory, v.GraphNetwork, v.BaseNetwork,
			v.GraphNodes, v.BaseNodes, v.SameShape, result)
	}
	return b.String()
}
