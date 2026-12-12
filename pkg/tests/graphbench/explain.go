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

// Package graphbench compares GRAPH_TABLE queries with hand-written SQL, as
// docs/design/sql-pgq-one-multi-hops.md ("Performance acceptance") specifies.
// The cluster-driving entry point is behind the graphbench build tag; see
// README.md for how to run it.
package graphbench

import (
	"regexp"
	"strconv"
	"strings"
)

// LogicalOp is one operator of EXPLAIN ANALYZE output.
type LogicalOp struct {
	Kind       string // e.g. "Join", "Table Scan", "Union All"
	Table      string // the scanned table of a Table Scan
	InputRows  int64
	OutputRows int64
}

// PhysicalPlan holds the statement statistics of EXPLAIN PHYPLAN ANALYZE.
type PhysicalPlan struct {
	MemoryBytes  int64
	SpillBytes   int64
	DiskBytes    int64
	NetworkBytes int64
	BuildPlanNS  int64          // planning: bind and optimize
	CompileNS    int64          // physical compilation
	Operators    map[string]int // pipeline operator name -> count
	Addresses    map[string]int // compute node address -> scopes placed there
}

var (
	analyzeRows  = regexp.MustCompile(`inputRows=(\d+) outputRows=(\d+)`)
	overviewStat = regexp.MustCompile(`(MemoryUsage|SpillSize|DiskI/O|NewWorkI/O):\s*(\d+)B`)
	cpuDetail    = regexp.MustCompile(`(BuildPlan|Compile)\((\d+)\)`)
	scopeAddr    = regexp.MustCompile(`addr:([^,\s)]+)`)
	pipelineOp   = regexp.MustCompile(`└── (.+?) CallNum:`)
)

// splitLines flattens result rows that may themselves hold several lines.
func splitLines(rows []string) []string {
	lines := make([]string, 0, len(rows))
	for _, row := range rows {
		lines = append(lines, strings.Split(row, "\n")...)
	}
	return lines
}

// ParseLogical reads the operators of EXPLAIN ANALYZE text output. An
// operator line is the first line or a line introduced by "->"; its
// "Analyze:" line follows it.
func ParseLogical(rows []string) []LogicalOp {
	var ops []LogicalOp
	for i, raw := range splitLines(rows) {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "Analyze:") {
			if m := analyzeRows.FindStringSubmatch(line); m != nil && len(ops) > 0 {
				ops[len(ops)-1].InputRows, _ = strconv.ParseInt(m[1], 10, 64)
				ops[len(ops)-1].OutputRows, _ = strconv.ParseInt(m[2], 10, 64)
			}
			continue
		}
		if i > 0 && !strings.HasPrefix(line, "->") {
			continue // an attribute of the operator above
		}
		name := strings.TrimSpace(strings.TrimPrefix(line, "->"))
		op := LogicalOp{Kind: name}
		if kind, table, ok := strings.Cut(name, " on "); ok {
			op.Kind, op.Table = kind, table
		}
		ops = append(ops, op)
	}
	return ops
}

// LogicalSummary aggregates the operators that the acceptance rules compare.
type LogicalSummary struct {
	Counts   map[string]int   // operator kind -> count
	Scanned  map[string]int64 // table -> rows read by its scans
	JoinRows int64            // rows produced by all joins
}

func SummarizeLogical(ops []LogicalOp) LogicalSummary {
	s := LogicalSummary{Counts: map[string]int{}, Scanned: map[string]int64{}}
	for _, op := range ops {
		s.Counts[op.Kind]++
		switch op.Kind {
		case "Table Scan":
			s.Scanned[op.Table] += op.InputRows
		case "Join":
			s.JoinRows += op.OutputRows
		}
	}
	return s
}

// ParsePhysical reads EXPLAIN PHYPLAN ANALYZE text output.
func ParsePhysical(rows []string) PhysicalPlan {
	p := PhysicalPlan{Operators: map[string]int{}, Addresses: map[string]int{}}
	overviewDone := false
	for _, line := range splitLines(rows) {
		if !overviewDone {
			for _, m := range overviewStat.FindAllStringSubmatch(line, -1) {
				v, _ := strconv.ParseInt(m[2], 10, 64)
				switch m[1] {
				case "MemoryUsage":
					p.MemoryBytes = v
				case "SpillSize":
					p.SpillBytes = v
				case "DiskI/O":
					p.DiskBytes = v
				case "NewWorkI/O":
					p.NetworkBytes = v
				}
				overviewDone = true
			}
		}
		for _, m := range cpuDetail.FindAllStringSubmatch(line, -1) {
			v, _ := strconv.ParseInt(m[2], 10, 64)
			if m[1] == "BuildPlan" {
				p.BuildPlanNS = v
			} else {
				p.CompileNS = v
			}
		}
		if strings.Contains(line, "Scope ") {
			if m := scopeAddr.FindStringSubmatch(line); m != nil {
				p.Addresses[m[1]]++
			}
		}
		if m := pipelineOp.FindStringSubmatch(line); m != nil {
			p.Operators[m[1]]++
		}
	}
	return p
}

// shapeOperators are the pipeline operators whose counts must match for two
// plans to have the same scans, joins and exchanges.
func isShapeOperator(name string) bool {
	for _, key := range []string{"tablescan", "join", "build", "shuffle", "dispatch", "merge", "connector", "union"} {
		if strings.Contains(name, key) {
			return true
		}
	}
	return false
}

// ShapeOperators keeps the scan, join and exchange operators of a plan.
func (p PhysicalPlan) ShapeOperators() map[string]int {
	out := map[string]int{}
	for name, n := range p.Operators {
		if isShapeOperator(name) {
			out[name] = n
		}
	}
	return out
}
