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

// A group by over a shared CTE estimates its groups from the NDV of the
// producer's columns, as it does over the table itself.
func TestGroupBySinkScanUsesProducerNDV(t *testing.T) {
	const sql = `with x as (select ps_partkey, ps_suppkey, ps_supplycost from partsupp where ps_availqty < 500)
		select count(*), sum(a.ps_suppkey), sum(b.m)
		from x a join (select ps_partkey, min(ps_supplycost) m from x group by ps_partkey) b
		on a.ps_partkey = b.ps_partkey and a.ps_supplycost = b.m`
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
	scan := qry.Nodes[groups[0].Children[0]]
	t.Logf("sink scan rows %.0f, groups %.0f", scan.Stats.Outcnt, groups[0].Stats.Outcnt)
	require.Greater(t, groups[0].Stats.Outcnt, scan.Stats.Outcnt/10,
		"ps_partkey has 20M values in 80M rows: the groups are many")
	require.LessOrEqual(t, groups[0].Stats.Outcnt, scan.Stats.Outcnt)
}
