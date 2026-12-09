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

// A join-build domain may have up to JoinBuildDomainMaxPass as many build rows
// as its probe has rows, the same bound it is held to at runtime against the
// probe's NDV. TPC-H Q14 probes part (20M rows at SF100) with one month of
// lineitem (7.4M rows, 37%), about 31% of the part keys: it gets the domain.
func TestJoinBuildDomainAdmitsBuildsUpToMaxPass(t *testing.T) {
	sql, err := os.ReadFile("tpch/q14.sql")
	require.NoError(t, err)
	query := optimizeTPCHWithStats(t, string(sql), nil)
	found := false
	for _, d := range query.LocalRuntimeFilterDomains {
		source := query.Nodes[d.SourceScanNodeId]
		for _, target := range d.Targets {
			scan := query.Nodes[target.ScanNodeId]
			if scan.TableDef.Name != "part" || target.ColumnName != "p_partkey" {
				continue
			}
			require.Equal(t, planpb.Node_JOIN, source.NodeType)
			build := query.Nodes[source.Children[1]]
			ratio := build.Stats.Outcnt / scan.Stats.Outcnt
			require.Greater(t, ratio, 0.3, "the case must lie between the old and the new bound")
			require.Less(t, ratio, JoinBuildDomainMaxPass)
			found = true
		}
	}
	require.True(t, found, "part.p_partkey takes its join's build domain")
	require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains))
}
