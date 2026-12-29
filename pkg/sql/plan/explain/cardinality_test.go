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
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func measuredOutput(id int, rows int64) *models.PhyOperator {
	return &models.PhyOperator{NodeIdx: id, IsLast: true, OpName: vm.TableScan.String(),
		OpStats: &process.OperatorStats{CallNum: 1, OutputRows: rows}}
}

func TestCardinalityLines(t *testing.T) {
	// Q16's supplier scan feeds the build of a hash-on-PK ANTI join.
	// Model the upstream join as one materialized probe input.
	scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, NodeId: 3, TableDef: &plan.TableDef{Name: "supplier"},
		Stats:       &plan.Stats{Outcnt: 200000, HashmapStats: &plan.HashMapStats{}},
		AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 479, TimeConsumedArrayMajor: []int64{11, 7, 17, 5}}}
	left := &plan.Node{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{Name: "probe"},
		Stats: &plan.Stats{Outcnt: 11064375, HashmapStats: &plan.HashMapStats{}}, AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 11886996}}
	anti := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI, NodeId: 4, Children: []int32{2, 3},
		Stats:       &plan.Stats{Outcnt: 5532187.5, HashmapStats: &plan.HashMapStats{HashmapSize: 200000, HashOnPK: true}},
		AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 11881344, TimeConsumedArrayMajor: []int64{9, 4, 6}}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{4}, Nodes: []*plan.Node{{NodeId: 0}, {NodeId: 1}, left, scan, anti}}
	probe := measuredOutput(4, 11881344)
	probe.OpName = vm.HashJoin.String()
	// Internal batches count toward neither side's logical output.
	probe.Children = []*models.PhyOperator{{NodeIdx: 4, OpStats: &process.OperatorStats{CallNum: 9, OutputRows: 2000}}, measuredOutput(2, 11886996)}
	build := &models.PhyOperator{OpName: vm.HashBuild.String(), NodeIdx: 4, OpStats: &process.OperatorStats{CallNum: 1, InputRows: 479, MemorySize: 18365}}
	phy := &models.PhyPlan{LocalScope: []models.PhyScope{{RootOperator: probe, PreScopes: []models.PhyScope{
		{RootOperator: build}, {RootOperator: measuredOutput(3, 100)}, {RootOperator: measuredOutput(3, 100)},
		{RootOperator: measuredOutput(3, 140)}, {RootOperator: measuredOutput(3, 139)}}}}}
	lines := CardinalityLines(q, phy)
	require.Equal(t, []string{
		"Cardinality[2] estimatedRows=11064375 actualRows=11886996 underestimate=1.07435x parent=[4]",
		"Cardinality[3] estimatedRows=200000 actualRows=479 overestimate=417.537x firstLargeGap=true majorScopes=[count=4,medianNs=9,maxNs=17] parent=[4]",
		"Cardinality[4] estimatedRows=5532187.5 actualRows=11881344 underestimate=2.14768x majorScopes=[count=3,medianNs=6,maxNs=9] join=ANTI plannedHashmapSize=200000 hashBuilds=1 buildInputRows=479 buildOperatorBytes=18365",
	}, lines)

	opts := &ExplainOptions{Analyze: true, Verbose: true, Cardinality: lines,
		CheckExpr: []string{"Cardinality\\[3\\] estimatedRows=200000 actualRows=479 .*firstLargeGap=true", "join=ANTI .*buildInputRows=479"}}
	render := func() string {
		buf := NewExplainDataBuffer()
		require.NoError(t, NewExplainQueryImpl(q).ExplainPlan(t.Context(), buf, opts))
		return buf.ToString()
	}
	text := render()
	require.Equal(t, text, render())
	require.Equal(t, []int64{11, 7, 17, 5}, scan.AnalyzeInfo.TimeConsumedArrayMajor)
	opts.CheckExpr = nil
	opts.ResultRowsOnly = true
	opts.ResultRowsLine = "Result: outputRows=5"
	hidden := render()
	require.Contains(t, hidden, opts.ResultRowsLine)
	require.NotContains(t, hidden, "Cardinality[")
	require.NotContains(t, hidden, "479")
	opts.ResultRowsOnly = false
	opts.Verbose = false
	require.NotContains(t, render(), "Cardinality[")
	opts.Analyze, opts.Verbose = false, true
	require.NotContains(t, render(), "Cardinality[")
	// Detached lines are independent of a subsequent reset or replay.
	anti.Stats.Outcnt = 10000
	require.Equal(t, 1, strings.Count(strings.Join(CardinalityLines(q, phy), " "), "firstLargeGap"))
	build.OpStats.MemorySize = -1
	require.NotContains(t, strings.Join(CardinalityLines(q, phy), " "), "buildInputRows")
	require.Contains(t, lines[2], "buildInputRows=479")
}

func TestCardinalityCoverage(t *testing.T) {
	n := &plan.Node{Stats: &plan.Stats{Outcnt: 0}, AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 2000,
		TimeConsumedArrayMajor: []int64{math.MaxInt64, math.MaxInt64 - 2}}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0, 0, -1, 6}, Nodes: []*plan.Node{n}}
	root := measuredOutput(0, 2000)
	p := &models.PhyPlan{LocalScope: []models.PhyScope{{RootOperator: root}}}
	lines := CardinalityLines(q, p)
	require.Equal(t, []string{"Cardinality[0] estimatedRows=0 actualRows=2000 underestimate firstLargeGap=true majorScopes=[count=2,medianNs=9223372036854775806,maxNs=9223372036854775807]"}, lines)
	for _, rows := range []float64{math.NaN(), math.Inf(1), -1} {
		n.Stats.Outcnt = rows
		require.Empty(t, CardinalityLines(q, p))
	}
	n.Stats = sqlplan.DefaultStats()
	require.Empty(t, CardinalityLines(q, p))
	n.Stats = &plan.Stats{Outcnt: 2000}
	root.Children = []*models.PhyOperator{measuredOutput(0, math.MaxInt64)}
	require.Empty(t, CardinalityLines(q, p))
	root.Children = nil
	root.OpStats.OutputRows = 0
	require.Empty(t, CardinalityLines(q, p))
	n.AnalyzeInfo.OutputRows = 0
	require.Contains(t, strings.Join(CardinalityLines(q, p), " "), "actualRows=0 overestimate firstLargeGap=true")
	root.IsLast = false
	require.Empty(t, CardinalityLines(q, p))
	root.IsLast = true
	root.OpStats.CallNum = 0
	require.Empty(t, CardinalityLines(q, p))
	root.OpStats.CallNum = 1
	n.NodeId = 2
	require.Empty(t, CardinalityLines(q, p))
	n.NodeId = 0
	p.RetryTime = 1
	require.Empty(t, CardinalityLines(q, p))
	p.RetryTime = 0
	p.Partial.Interrupted = true
	require.Empty(t, CardinalityLines(q, p))
	p.Partial.Interrupted = false
	p.Resource = &resource.StatementResourceSummary{Quality: resource.QualityPartial}
	require.Empty(t, CardinalityLines(q, p))
	p.Resource = nil
	p.RemoteScope = p.LocalScope
	require.Empty(t, CardinalityLines(q, p))
}

func TestCardinalityParallelTemplate(t *testing.T) {
	scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{Outcnt: 200000},
		AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 479}}
	join := &plan.Node{NodeId: 1, NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI, Children: []int32{2, 0},
		Stats: &plan.Stats{Outcnt: 200}, AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 150}}
	probeInput := &plan.Node{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 200}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{1}, Nodes: []*plan.Node{scan, join, probeInput}}
	pipeline := func(rows int64) *models.PhyOperator {
		return &models.PhyOperator{OpName: vm.HashBuild.String(), NodeIdx: 1, IsFirst: true,
			OpStats: &process.OperatorStats{CallNum: 1, InputRows: rows}, Children: []*models.PhyOperator{measuredOutput(0, rows)}}
	}
	// The template carries the same logical boundaries as the workers.
	template := pipeline(0)
	template.OpStats = nil
	template.Children[0].OpStats = nil
	workers := []models.PhyScope{{Mcpu: 1, RootOperator: pipeline(200)}, {Mcpu: 1, RootOperator: pipeline(279)}}
	source := models.PhyScope{Mcpu: 2, RootOperator: template, PreScopes: []models.PhyScope{{PreScopes: workers}}}
	probe := measuredOutput(1, 150)
	probe.OpName = vm.HashJoin.String()
	probe.Children = []*models.PhyOperator{measuredOutput(2, 200)}
	phy := &models.PhyPlan{LocalScope: []models.PhyScope{{Mcpu: 1, RootOperator: probe, PreScopes: []models.PhyScope{source}}}}
	lines := CardinalityLines(q, phy)
	require.Len(t, lines, 2)
	require.Contains(t, lines[0], "actualRows=479")
	require.Contains(t, lines[1], "hashBuilds=2 buildInputRows=479")

	// The totals can agree even with one missing worker. No partial
	// measurement should pass merely by ignoring every nil OpStats.
	workers[1].RootOperator.Children[0].OpStats = nil
	scan.AnalyzeInfo.OutputRows = 200
	lines = CardinalityLines(q, phy)
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], "Cardinality[1]")
	workers[1].RootOperator = pipeline(279)
	scan.AnalyzeInfo.OutputRows = 479
	workers[1].RootOperator.OpName = vm.IndexBuild.String()
	lines = CardinalityLines(q, phy)
	require.Len(t, lines, 1)
	require.NotContains(t, lines[0], "hashBuilds")
}
