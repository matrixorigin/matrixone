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
	"strings"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// An exact IN runtime filter on an ordinary column publishes PASS once its
// build has more keys than the IN limit, so it filters nothing. TPC-H Q17 at
// SF100 builds 20,031 part keys against the 10,000-key limit for
// lineitem.l_partkey: on the Spark both lineitem scans returned all 600M rows
// and the hash probe took 47% of the CPU.
//
// The planner only estimates the keys, and the join-build domain is not bound
// for a prepared statement or a multi-CN plan. So the exact IN stays planned,
// for HashBuild to publish when the actual keys fit, and the domain is planned
// beside it only when the planner expects it to PASS.
func TestRuntimeFilterOverInLimitAddsTheJoinBuildDomain(t *testing.T) {
	sql, err := os.ReadFile("tpch/q17.sql")
	require.NoError(t, err)
	for _, test := range []struct {
		name, sql string
		// Whether the part keys expected past part's predicates fit an IN.
		exactIN bool
	}{
		// 20M parts / (25 brands * 40 containers) = 20,000 keys.
		{name: "build above the IN limit", sql: string(sql), exactIN: false},
		// Control: a part key range small enough for an exact IN.
		{name: "build within the IN limit", sql: strings.Replace(string(sql),
			"and p_container = 'LG BAG'", "and p_container = 'LG BAG' and p_partkey <= 1000", 1), exactIN: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Contains(t, test.sql, "p_container")
			require.Equal(t, test.exactIN, strings.Contains(test.sql, "p_partkey <="))
			query := optimizeTPCHWithStats(t, test.sql, nil)
			scans := 0
			for _, n := range query.Nodes {
				if n.NodeType != planpb.Node_TABLE_SCAN || n.TableDef.Name != "lineitem" {
					continue
				}
				scans++
				var join *planpb.Node
				for _, j := range query.Nodes {
					if j.NodeType == planpb.Node_JOIN && j.Children[0] == n.NodeId {
						join = j
					}
				}
				require.NotNil(t, join)
				require.True(t, join.Stats.HashmapStats.HashOnPK, "part keys are unique in the build")
				require.Equal(t, test.exactIN, join.Stats.HashmapStats.HashmapSize <= InFilterCardLimitNonPK,
					"the case must put the expected part keys on its side of the IN limit")
				require.Len(t, n.RuntimeFilterProbeList, 1, "lineitem scan %d: exact IN runtime filter", n.NodeId)
				require.Equal(t, "lineitem.l_partkey", n.RuntimeFilterProbeList[0].Expr.GetCol().Name)
				require.Len(t, join.RuntimeFilterBuildList, 1)
				require.Equal(t, n.RuntimeFilterProbeList[0].Tag, join.RuntimeFilterBuildList[0].Tag)
				require.Equal(t, int32(InFilterCardLimitNonPK), join.RuntimeFilterBuildList[0].UpperLimit)
				require.Equal(t, !test.exactIN, exactRuntimeFilterExpectedToPass(join, join.RuntimeFilterBuildList[0]))
				if !test.exactIN {
					// A filter expected to PASS takes nothing off the scan.
					require.Equal(t, n.Stats.TableCnt, n.Stats.Outcnt, "lineitem scan %d: estimate", n.NodeId)
				}
				domain := false
				for _, d := range query.LocalRuntimeFilterDomains {
					for _, target := range d.Targets {
						if target.ScanNodeId == n.NodeId && target.ColumnName == "l_partkey" {
							domain = true
							require.Equal(t, join.NodeId, d.SourceScanNodeId, "the domain of the scan's own join")
						}
					}
				}
				require.Equal(t, !test.exactIN, domain, "lineitem scan %d: l_partkey domain", n.NodeId)
			}
			require.Equal(t, 2, scans)
			require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains))
		})
	}
}

// HashmapSize counts build rows, but HashBuild's IN limit counts distinct keys.
// A build with duplicate keys can exceed the limit in rows and still fit it in
// keys: 20,000 partsupp rows carry 5,000 part keys, so the exact IN is not
// expected to PASS, and the scan gets no domain beside it.
func TestRuntimeFilterDuplicateBuildKeysKeepTheExactIN(t *testing.T) {
	query := optimizeTPCHWithStats(t, "select sum(l_extendedprice) from lineitem, partsupp "+
		"where l_partkey = ps_partkey and ps_partkey <= 5000", nil)
	var scan, join *planpb.Node
	for _, n := range query.Nodes {
		if n.NodeType == planpb.Node_TABLE_SCAN && n.TableDef.Name == "lineitem" {
			scan = n
		}
	}
	require.NotNil(t, scan)
	for _, n := range query.Nodes {
		if n.NodeType == planpb.Node_JOIN && n.Children[0] == scan.NodeId {
			join = n
		}
	}
	require.NotNil(t, join)
	require.False(t, join.Stats.HashmapStats.HashOnPK, "ps_partkey repeats in the build")
	require.Greater(t, join.Stats.HashmapStats.HashmapSize, float64(InFilterCardLimitNonPK),
		"the build rows must exceed the IN limit")
	require.Len(t, scan.RuntimeFilterProbeList, 1)
	require.Equal(t, "lineitem.l_partkey", scan.RuntimeFilterProbeList[0].Expr.GetCol().Name)
	require.Len(t, join.RuntimeFilterBuildList, 1)
	require.False(t, exactRuntimeFilterExpectedToPass(join, join.RuntimeFilterBuildList[0]))
	for _, d := range query.LocalRuntimeFilterDomains {
		for _, target := range d.Targets {
			require.NotEqual(t, scan.NodeId, target.ScanNodeId, "no domain beside an IN that may filter")
		}
	}
}
