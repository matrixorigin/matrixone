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
			require.Len(t, sources, 1, "one domain filters lineitem.l_orderkey")
			require.Equal(t, test.source, sources[0].NodeType)
			require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains),
				"compilation revalidates every planned domain")
		})
	}
}
