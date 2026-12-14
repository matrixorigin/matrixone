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
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The fixtures are real output for a one-hop GRAPH_TABLE query over a
// separate edge table: three scans and two joins on one compute node.
func readFixture(t *testing.T, name string) []string {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	require.NoError(t, err)
	return strings.Split(strings.TrimRight(string(data), "\n"), "\n")
}

func TestParseLogical(t *testing.T) {
	ops := ParseLogical(readFixture(t, "explain_analyze.txt"))
	require.Len(t, ops, 6)
	require.Equal(t, LogicalOp{Kind: "Project", InputRows: 2, OutputRows: 2}, ops[0])
	s := SummarizeLogical(ops)
	require.Equal(t, map[string]int{"Project": 1, "Join": 2, "Table Scan": 3}, s.Counts)
	require.Equal(t, map[string]int64{"pgq_probe_explain.acct": 7, "pgq_probe_explain.xfer": 8}, s.Scanned)
	require.Equal(t, int64(5), s.JoinRows)
}

func TestParsePhysical(t *testing.T) {
	p := ParsePhysical(readFixture(t, "explain_phyplan_analyze.txt"))
	require.Equal(t, int64(66298), p.MemoryBytes)
	require.Zero(t, p.SpillBytes)
	require.Zero(t, p.NetworkBytes)
	require.Equal(t, int64(257084), p.BuildPlanNS)
	require.Equal(t, int64(44167), p.CompileNS)
	require.Equal(t, map[string]int{"127.0.0.1:10100": 3}, p.Addresses)
	require.Equal(t, map[string]int{"tablescan": 3, "hash join": 2, "hash build": 2}, p.ShapeOperators())
	require.Equal(t, 1, p.Operators["projection"])
}

func TestDigestIgnoresOrder(t *testing.T) {
	a, b := Digest{}, Digest{}
	for _, row := range []string{"x|1", "y|2", "x|1"} {
		a.Add(row)
	}
	for _, row := range []string{"x|1", "x|1", "y|2"} {
		b.Add(row)
	}
	require.Equal(t, a, b)
	c := Digest{}
	c.Add("x|1")
	c.Add("y|2")
	require.NotEqual(t, a, c, "multiplicity counts")
}
