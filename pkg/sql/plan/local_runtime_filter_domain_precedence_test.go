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
	"fmt"
	"os"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// scanColumnDomains returns the source node of every local domain that
// targets table.column, in query.
func scanColumnDomains(query *planpb.Query, table, column string) []*planpb.Node {
	var sources []*planpb.Node
	for _, d := range query.LocalRuntimeFilterDomains {
		for _, target := range d.Targets {
			scan := query.Nodes[target.ScanNodeId]
			if scan.TableDef.Name == table && target.ColumnName == column {
				sources = append(sources, query.Nodes[d.SourceScanNodeId])
			}
		}
	}
	return sources
}

// When a scan column could take its keys from a filtered scan or from the
// build of the join it is probed into, the domain with fewer keys must win.
// In TPC-H Q3 and Q5 lineitem joins orders after orders joined customer, so
// the join's build holds a fraction of the filtered orders keys. On the Spark
// at SF100 the filtered orders held 49% (Q3) and 15% (Q5) of the order keys,
// above the 10% at which a scan-sourced domain switches itself off, so
// lineitem went unfiltered and its 323M / 600M rows were all probed. The
// join builds held 9.7% and 3%.
func TestLineitemTakesTheTighterOrderKeyDomain(t *testing.T) {
	for _, test := range []struct {
		query  int
		source planpb.Node_NodeType
	}{
		{3, planpb.Node_JOIN},
		{5, planpb.Node_JOIN},
		// Control: Q10 joins lineitem with the filtered orders scan itself,
		// so the join builds on the same keys and the scan source stays.
		{10, planpb.Node_TABLE_SCAN},
	} {
		t.Run(fmt.Sprintf("q%d", test.query), func(t *testing.T) {
			sql, err := os.ReadFile(fmt.Sprintf("tpch/q%d.sql", test.query))
			require.NoError(t, err)
			query := optimizeTPCHWithStats(t, string(sql), nil)
			sources := scanColumnDomains(query, "lineitem", "l_orderkey")
			displaced := LocalDomainDisplaced(query, query.LocalRuntimeFilterDomains)
			if test.source == planpb.Node_TABLE_SCAN {
				require.Len(t, sources, 1, "one domain filters lineitem.l_orderkey")
				require.Equal(t, test.source, sources[0].NodeType)
				require.Empty(t, displaced)
			} else {
				// The orders scan domain keeps lineitem only as the fallback
				// should the join's domain not fit the budget.
				require.Len(t, sources, 2)
				require.Len(t, displaced, 1)
				for scan, builds := range displaced {
					require.Equal(t, planpb.Node_TABLE_SCAN, query.Nodes[scan.SourceScanNodeId].NodeType)
					require.Len(t, builds, 1, "the join build is preferred for lineitem.l_orderkey")
					require.Equal(t, test.source, query.Nodes[builds[0].SourceScanNodeId].NodeType)
				}
			}
			require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains),
				"compilation revalidates every planned domain")
		})
	}
}

// Compilation has no statistics, so it must not repeat the planner's choice
// between a scan-sourced domain and a join-build domain: without the NDV gate
// it would admit a build the planner rejected, let it take a target of the scan
// domain, and then reject the planned scan domain whole, losing its other,
// selective target. The fixture's scan domain passes 4 keys to probe scans 0
// and 3; the lower join builds on 3 of them and probes scan 0.
func TestLocalDomainRevalidationKeepsThePlannerChoice(t *testing.T) {
	for _, test := range []struct {
		name    string
		ndv     float64 // of scan 0's key; scan 3's is 1000
		sources []int32
		targets int
	}{
		// 3 build keys / 3 = 1 is above JoinBuildDomainMaxPass, so the
		// planner keeps the scan domain on both targets.
		{"planner rejects the build", 3, []int32{1}, 2},
		// 3 / 1000 passes, and the build's 3 keys beat the scan's 4. Scan 0
		// stays in the scan domain too, as the fallback should compilation
		// find no room for two filters.
		{"planner takes the build", 1000, []int32{1, 2}, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			q := localDomainTestQuery()
			typ := planpb.Type{Id: int32(types.T_int64)}
			q.Nodes = append(q.Nodes, &planpb.Node{NodeId: 5, NodeType: planpb.Node_PROJECT, Children: []int32{1},
				ProjectList: []*planpb.Expr{GetColExpr(typ, 0, 0), GetColExpr(typ, 0, 1)},
				Stats:       &planpb.Stats{Outcnt: 3}})
			q.Nodes[2].Children[1] = 5
			q.Nodes[2].Stats = &planpb.Stats{HashmapStats: &planpb.HashMapStats{}}
			q.LocalRuntimeFilterDomains = LocalRuntimeFilterDomains(q, func(n *planpb.Node, _ string) float64 {
				if n.NodeId == 0 {
					return test.ndv
				}
				return 1000
			})
			var sources []int32
			targets := 0
			for _, d := range q.LocalRuntimeFilterDomains {
				sources = append(sources, d.SourceScanNodeId)
				targets += len(d.Targets)
			}
			require.Equal(t, test.sources, sources)
			require.Equal(t, test.targets, targets)
			displaced := LocalDomainDisplaced(q, q.LocalRuntimeFilterDomains)
			if len(test.sources) == 1 {
				require.Empty(t, displaced)
			} else {
				require.Len(t, displaced, 1)
				builds := displaced[q.LocalRuntimeFilterDomains[0]]
				require.Len(t, builds, 1, "the scan domain yields scan 0 to the build")
				require.Same(t, q.LocalRuntimeFilterDomains[1], builds[0])
				require.Equal(t, int32(0), builds[0].Targets[0].ScanNodeId)
			}
			require.Equal(t, q.LocalRuntimeFilterDomains, ValidLocalRuntimeFilterDomains(q),
				"compilation revalidates every planned domain")
		})
	}
}

// Compilation keeps the hints' sources independent: a hint that targets
// another hint's source scan is dropped, as planning drops such a target. In the
// fixture, scan 0 is a filtered source on its primary key "other", which scan 3
// joins, while the "key" domain sourced at scan 1 also targets scan 0.
func TestLocalDomainRevalidationKeepsSourcesIndependent(t *testing.T) {
	q := localDomainTestQuery()
	probe := q.Nodes[0]
	probe.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "other", Names: []string{"other"}}
	probe.FilterList = []*planpb.Expr{makePlan2BoolConstExprWithType(true)}
	probe.Stats.Outcnt = 100
	ndv := func(*planpb.Node, string) float64 { return 1000 }

	q.LocalRuntimeFilterDomains = LocalRuntimeFilterDomains(q, ndv)
	require.Len(t, q.LocalRuntimeFilterDomains, 2)
	for _, d := range q.LocalRuntimeFilterDomains {
		require.Len(t, d.Targets, 1, "planning dropped scan 0 from the key domain")
		require.Equal(t, int32(3), d.Targets[0].ScanNodeId)
	}
	require.Equal(t, q.LocalRuntimeFilterDomains, ValidLocalRuntimeFilterDomains(q))

	// Each candidate alone is a valid hint; together, the key domain would
	// make source scan 0 wait for scan 1's domain.
	scans, _ := localRuntimeFilterDomainCandidates(q, ndv)
	require.Len(t, scans, 2)
	q.LocalRuntimeFilterDomains = scans
	valid := ValidLocalRuntimeFilterDomains(q)
	require.Len(t, valid, 1)
	require.Equal(t, int32(0), valid[0].SourceScanNodeId)
}
