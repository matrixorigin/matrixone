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

package plan

import (
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	statsinfo "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

// sinkScanGroupBy builds sql over a partsupp with 80M rows and returns the
// only group by that reads a Sink Scan, with that scan.
func sinkScanGroupBy(t *testing.T, sql string) (group, scan *planpb.Node) {
	t.Helper()
	mock := NewMockCompilerContext(true, newPlanTestProcess(t))
	cache := NewStatsCache()
	cache.Set(mock.tables["partsupp"].TblId, &statsinfo.StatsInfo{
		TableCnt: 80_000_000,
		NdvMap: map[string]float64{
			"ps_partkey": 20_000_000, "ps_suppkey": 1_000_000,
			"ps_availqty": 9_999, "ps_supplycost": 99_901,
		},
	})
	ctx := &groupingSetStatsCompilerContext{MockCompilerContext: mock, statsCache: cache}
	qry := buildSharedGroupingSetPlanWithContext(t, sql, ctx)

	var groups []*planpb.Node
	for _, node := range qry.Nodes {
		if node.NodeType == planpb.Node_AGG && len(node.GroupBy) > 0 &&
			qry.Nodes[node.Children[0]].NodeType == planpb.Node_SINK_SCAN {
			groups = append(groups, node)
		}
	}
	require.Len(t, groups, 1, "the group by reads the shared CTE")
	group, scan = groups[0], qry.Nodes[groups[0].Children[0]]
	t.Logf("sink scan rows %.0f, groups %.0f, shuffle %v",
		scan.Stats.Outcnt, group.Stats.Outcnt, group.Stats.HashmapStats.GetShuffle())
	return group, scan
}

// A group by over a shared CTE estimates its groups from the NDV of the
// producer's columns, as it does over the table itself.
func TestGroupBySinkScanUsesProducerNDV(t *testing.T) {
	// The C1 query: ps_partkey has 20M values in 80M rows.
	group, scan := sinkScanGroupBy(t, `with x as (select ps_partkey, ps_suppkey, ps_supplycost from partsupp where ps_availqty < 500)
		select count(*), sum(a.ps_suppkey), sum(b.m)
		from x a join (select ps_partkey, min(ps_supplycost) m from x group by ps_partkey) b
		on a.ps_partkey = b.ps_partkey and a.ps_supplycost = b.m`)
	require.Greater(t, group.Stats.Outcnt, scan.Stats.Outcnt/10, "the groups are many")
	require.LessOrEqual(t, group.Stats.Outcnt, scan.Stats.Outcnt)
	require.True(t, group.Stats.HashmapStats.GetShuffle(), "millions of groups are shuffled")

	// The estimate comes from the grouped column, not the producer's first
	// one: ps_availqty has 9,999 values, ps_partkey before it 20M.
	group, scan = sinkScanGroupBy(t, `with x as (select ps_partkey, ps_availqty, ps_supplycost from partsupp where ps_availqty < 500)
		select count(*), sum(a.ps_partkey), sum(b.m)
		from x a join (select ps_availqty, min(ps_supplycost) m from x group by ps_availqty) b
		on a.ps_availqty = b.ps_availqty and a.ps_supplycost = b.m`)
	require.Greater(t, group.Stats.Outcnt, 1.0)
	require.LessOrEqual(t, group.Stats.Outcnt, 9_999.0)
	require.False(t, group.Stats.HashmapStats.GetShuffle())
}

// A computed value of the producer keeps its unknown NDV: CASE over ps_partkey
// has two values, not the 20M of its first argument.
func TestGroupBySinkScanComputedKeyKeepsUnknownNDV(t *testing.T) {
	group, _ := sinkScanGroupBy(t, `with x as (select case when ps_partkey = 1 then 1 else 0 end k, ps_supplycost from partsupp where ps_availqty < 500)
		select count(*), sum(b.m)
		from x a join (select k, min(ps_supplycost) m from x group by k) b
		on a.k = b.k and a.ps_supplycost = b.m`)
	require.Less(t, group.Stats.Outcnt, 10.0)
	require.False(t, group.Stats.HashmapStats.GetShuffle())
}
