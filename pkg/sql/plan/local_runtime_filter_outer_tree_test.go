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
// joins' semantics, so an outer RIGHT join elsewhere in the tree must not
// keep the domains below it from being planned. TPC-H Q20 joins the
// aggregated lineitem to partsupp with a RIGHT join; below it, two SEMI joins
// probe lineitem (87M rows at SF100) and partsupp (80M) against the 'forest%'
// parts, and neither scan was filtered.
func TestJoinBuildDomainsBelowARightJoin(t *testing.T) {
	sql, err := os.ReadFile("tpch/q20.sql")
	require.NoError(t, err)
	query := optimizeTPCHWithStats(t, string(sql), nil)

	right := false
	for _, n := range query.Nodes {
		if n.NodeType == planpb.Node_JOIN && n.JoinType == planpb.Node_RIGHT {
			right = true
		}
	}
	require.True(t, right, "the plan must keep Q20's outer RIGHT join")

	for _, target := range []struct{ table, column string }{
		{"lineitem", "l_partkey"},
		{"partsupp", "ps_partkey"},
	} {
		found := false
		for _, d := range query.LocalRuntimeFilterDomains {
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
	require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains),
		"compilation revalidates every planned domain")
}
