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

package plan

import (
	"os"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// A join-build domain's wait depends on the tree's shape, not on the other
// joins' semantics, so an outer join elsewhere in the tree must not keep the
// domains below it from being planned. TPC-H Q20 joins the aggregated lineitem
// to partsupp with an outer join; below it, two SEMI joins probe lineitem (87M
// rows at SF100) and partsupp (80M) against the 'forest%' parts, and neither
// scan was filtered. The planner may build either input of the outer join, so
// the tree must admit it as a LEFT join and as a RIGHT join.
func TestJoinBuildDomainsBelowARightJoin(t *testing.T) {
	sql, err := os.ReadFile("tpch/q20.sql")
	require.NoError(t, err)
	query := optimizeTPCHWithStats(t, string(sql), nil)

	requireSemiDomains := func(domains []*planpb.LocalRuntimeFilterDomain) {
		t.Helper()
		for _, target := range []struct{ table, column string }{
			{"lineitem", "l_partkey"},
			{"partsupp", "ps_partkey"},
		} {
			found := false
			for _, d := range domains {
				source := query.Nodes[d.SourceScanNodeId]
				for _, tg := range d.Targets {
					if query.Nodes[tg.ScanNodeId].TableDef.Name == target.table && tg.ColumnName == target.column {
						require.Equal(t, planpb.Node_JOIN, source.NodeType)
						require.Equal(t, planpb.Node_SEMI, source.JoinType)
						found = true
					}
				}
			}
			require.True(t, found, "%s.%s takes its SEMI join's build domain", target.table, target.column)
		}
	}

	var outer *planpb.Node
	for _, n := range query.Nodes {
		if n.NodeType == planpb.Node_JOIN && (n.JoinType == planpb.Node_LEFT || n.JoinType == planpb.Node_RIGHT) {
			require.Nil(t, outer, "Q20 has one outer join")
			outer = n
		}
	}
	require.NotNil(t, outer, "the plan must keep Q20's outer join")
	requireSemiDomains(query.LocalRuntimeFilterDomains)
	require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains),
		"compilation revalidates every planned domain")

	// Turn the outer join to the other orientation and derive the domains
	// again: a RIGHT join builds the preserved input, a LEFT join the other.
	outer.Children[0], outer.Children[1] = outer.Children[1], outer.Children[0]
	if outer.JoinType == planpb.Node_LEFT {
		outer.JoinType, outer.IsRightJoin = planpb.Node_RIGHT, true
	} else {
		outer.JoinType, outer.IsRightJoin = planpb.Node_LEFT, false
	}
	_, builds := localRuntimeFilterDomainCandidates(query, nil)
	requireSemiDomains(builds)
}
