// Copyright 2026 Matrix Origin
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

package explain

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

// CardinalityLines snapshots a completed local SELECT while its physical
// operators still belong to the execution. Only the text survives release.
// Actual output can reflect effects such as an early LIMIT. The first gap
// follows plan order from inputs to consumers, not elapsed time.
func CardinalityLines(q *plan.Query, phy *models.PhyPlan) []string {
	if q == nil || q.StmtType != plan.Query_SELECT || phy == nil || len(phy.RemoteScope) != 0 ||
		phy.Partial.Interrupted || phy.Partial.RemoteMissing || phy.RetryTime != 0 ||
		phy.Resource != nil && (phy.Resource.MissingFragmentCount != 0 || phy.Resource.AttemptCount > 1 || phy.Resource.Quality != 0) {
		return nil
	}

	measured := make([]nodeMeasurement, len(q.Nodes))
	collectMeasurements(phy.LocalScope, measured)
	var lines []string
	seen := make([]bool, len(q.Nodes))
	first := true
	var visit func(int32, *plan.Node)
	visit = func(id int32, parent *plan.Node) {
		if id < 0 || int(id) >= len(q.Nodes) || seen[id] {
			return
		}
		n := q.Nodes[id]
		if n == nil || n.NodeId != id {
			return
		}
		seen[id] = true
		for _, child := range n.Children {
			visit(child, n)
		}
		m := &measured[id]
		if !m.output || m.incomplete || n.AnalyzeInfo == nil || n.AnalyzeInfo.OutputRows != m.rows ||
			n.Stats == nil || sqlplan.IsDefaultStats(n.Stats) || !validEstimate(n.Stats.Outcnt) {
			return
		}
		var line strings.Builder
		estimate := n.Stats.Outcnt
		fmt.Fprintf(&line, "Cardinality[%d] estimatedRows=%.8g actualRows=%d", id, estimate, m.rows)
		if describeDifference(&line, estimate, float64(m.rows)) && first {
			line.WriteString(" firstLargeGap=true")
			first = false
		}
		describeScopeTimes(&line, "major", n.AnalyzeInfo.TimeConsumedArrayMajor)
		if parent != nil {
			fmt.Fprintf(&line, " parent=[%d]", parent.NodeId)
		}
		if n.NodeType == plan.Node_JOIN {
			fmt.Fprintf(&line, " join=%s", joinTypeName(n))
			if m.builds > 0 && !m.buildIncomplete {
				if h := n.Stats.HashmapStats; h != nil && h.HashmapSize > 1 && validEstimate(h.HashmapSize) {
					fmt.Fprintf(&line, " plannedHashmapSize=%.8g", h.HashmapSize)
				}
				fmt.Fprintf(&line, " hashBuilds=%d buildInputRows=%d buildOperatorBytes=%d",
					m.builds, m.input, m.memory)
				describeScopeTimes(&line, "build", n.AnalyzeInfo.TimeConsumedArrayMinor)
			}
		}
		lines = append(lines, line.String())
	}
	for _, id := range q.Steps {
		visit(id, nil)
	}
	return lines
}

func validEstimate(n float64) bool {
	return n >= 0 && !math.IsInf(n, 1)
}

// Report direction without inventing a finite multiplier at zero. Highlight
// a tenfold discrepancy only when at least a thousand rows separate the two
// counts, so a tiny result cannot hide a large downstream miss.
func describeDifference(line *strings.Builder, estimate, actual float64) bool {
	if estimate == actual {
		return false
	}
	direction := "overestimate"
	if actual > estimate {
		direction = "underestimate"
	}
	lo, hi := min(estimate, actual), max(estimate, actual)
	if lo == 0 || math.IsInf(hi/lo, 1) {
		fmt.Fprintf(line, " %s", direction)
	} else {
		fmt.Fprintf(line, " %s=%.6gx", direction, hi/lo)
	}
	return hi-lo >= 1000 && hi >= 10*lo
}

// Scopes may run concurrently. Keep each sample intact for the next reader.
func describeScopeTimes(line *strings.Builder, name string, samples []int64) {
	if len(samples) < 2 {
		return
	}
	times := slices.Clone(samples)
	slices.Sort(times)
	if times[0] < 0 {
		return
	}
	lo, hi := times[(len(times)-1)/2], times[len(times)/2]
	fmt.Fprintf(line, " %sScopes=[count=%d,medianNs=%d,maxNs=%d]", name, len(times), lo+(hi-lo)/2, times[len(times)-1])
}

type nodeMeasurement struct {
	rows, input, memory                 int64
	builds                              int
	output, incomplete, buildIncomplete bool
}

// AnalyzeInfo is allocated for every node, even one that never ran. Use the
// same IsLast output boundary as the compiler and require actual calls.
// Physical hash builds have their own input and memory counters. Summed
// across operators, these are neither distinct key counts nor peak memory.
func collectMeasurements(scopes []models.PhyScope, measured []nodeMeasurement) {
	var visit func(*models.PhyOperator)
	visit = func(op *models.PhyOperator) {
		if op == nil {
			return
		}
		if i := op.NodeIdx; i >= 0 && i < len(measured) {
			m, s := &measured[i], op.OpStats
			if op.IsLast {
				if s == nil || s.CallNum <= 0 || s.OutputRows < 0 || s.OutputRows > math.MaxInt64-m.rows {
					m.incomplete = true
				} else {
					m.output = true
					m.rows += s.OutputRows
				}
			}
			if op.OpName == vm.HashBuild.String() {
				if s == nil || s.CallNum <= 0 || s.InputRows < 0 || s.InputRows > math.MaxInt64-m.input ||
					s.MemorySize < 0 || s.MemorySize > math.MaxInt64-m.memory {
					m.buildIncomplete = true
				} else {
					m.builds++
					m.input += s.InputRows
					m.memory += s.MemorySize
				}
			}
		}
		for _, child := range op.Children {
			visit(child)
		}
	}
	for i := range scopes {
		if !parallelTemplate(&scopes[i]) {
			visit(scopes[i].RootOperator)
		}
		collectMeasurements(scopes[i].PreScopes, measured)
	}
}

// compile.newParallelScope keeps an unused pipeline above a rootless
// gather whose children execute copies of the pipeline. The template's
// IsLast and build operators have no counters. Exclude that template
// only when every worker matches. Missing counters on an actual worker
// must still invalidate the measurement.
func parallelTemplate(s *models.PhyScope) bool {
	if s.Mcpu <= 1 || s.RootOperator == nil || len(s.PreScopes) == 0 {
		return false
	}
	gather := &s.PreScopes[len(s.PreScopes)-1]
	if gather.Mcpu != 0 || gather.RootOperator != nil || len(gather.PreScopes) != int(s.Mcpu) {
		return false
	}
	for i := range gather.PreScopes {
		worker := &gather.PreScopes[i]
		if worker.Mcpu != 1 || !matchesWorker(s.RootOperator, worker.RootOperator) {
			return false
		}
	}
	return true
}

func matchesWorker(template, worker *models.PhyOperator) bool {
	if template == nil || worker == nil || template.OpStats != nil ||
		template.OpName != worker.OpName || template.NodeIdx != worker.NodeIdx ||
		template.IsFirst != worker.IsFirst || template.IsLast != worker.IsLast ||
		len(template.Children) != len(worker.Children) {
		return false
	}
	for i, child := range template.Children {
		if !matchesWorker(child, worker.Children[i]) {
			return false
		}
	}
	return true
}
