// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

// aggOverScan plans a query of the TPC-H tables and returns its first
// aggregation that reads a table scan. lineitem has the key (l_orderkey,
// l_linenumber), orders has one key column.
func aggOverScan(t *testing.T, sql string) (agg, scan *plan.Node) {
	ctx := plan2.NewMockOptimizer(true, newPlanTestProcess(t)).CurrentContext()
	statements, err := mysql.Parse(context.Background(), sql, 1)
	require.NoError(t, err)
	defer statements[0].Free()
	built, err := plan2.BuildPlan(ctx, statements[0], false, nil)
	require.NoError(t, err)
	nodes := built.GetQuery().Nodes
	for _, node := range nodes {
		if node.NodeType == plan.Node_AGG && nodes[node.Children[0]].NodeType == plan.Node_TABLE_SCAN {
			scan = nodes[node.Children[0]]
			if len(scan.TableDef.Pkey.Names) > 1 {
				// The mock catalog has its own name for the packed key.
				scan.TableDef.Pkey.PkeyColName = catalog.CPrimaryKeyColName
			}
			return node, scan
		}
	}
	t.Fatal("no aggregation over a table scan")
	return nil, nil
}

func TestGroupHavingOfScanShapes(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		aggs int // aggregates HAVING reads; -1: the scan cannot apply it
	}{
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 300", 1},
		{"select l_orderkey, max(l_shipdate) from lineitem where l_partkey > 5 group by l_orderkey having count(*) < 3", 1},
		{"select l_orderkey, min(l_shipdate) from lineitem group by l_orderkey having sum(l_quantity) - min(l_quantity) > 3 or not count(l_partkey) = 2", 3},
		{"select l_orderkey from lineitem group by l_orderkey having cast(max(l_partkey) as decimal(20,0)) > 2", 1},
		{"select l_orderkey from lineitem group by l_orderkey having cast(max(l_partkey) as decimal(1,0)) > 2", -1},
		{"select l_orderkey from lineitem group by l_orderkey having cast(max(l_partkey) as signed) > 2", 1},
		{"select l_orderkey from lineitem group by l_orderkey having cast(sum(l_quantity) as signed) > 2", -1},
		{"select l_orderkey, sum(l_quantity) from lineitem group by l_orderkey", -1},
		{"select l_partkey from lineitem group by l_partkey having sum(l_quantity) > 300", -1},
		{"select l_linenumber from lineitem group by l_linenumber having sum(l_quantity) > 300", -1},
		{"select l_orderkey from lineitem group by l_orderkey, l_linenumber having sum(l_quantity) > 300", -1},
		{"select l_orderkey from lineitem group by l_orderkey with rollup having sum(l_quantity) > 300", -1},
		{"select l_orderkey + 0 from lineitem group by l_orderkey + 0 having sum(l_quantity) > 300", -1},
		{"select o_orderkey from orders group by o_orderkey having sum(o_totalprice) > 300", -1},
		{"select l_orderkey from lineitem group by l_orderkey having count(distinct l_partkey) > 3", -1},
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_quantity * l_discount) > 3", -1},
		{"select l_orderkey from lineitem group by l_orderkey having max(l_comment) > 'a'", -1},
		{"select l_orderkey, max(l_comment) from lineitem group by l_orderkey having count(*) > 3", -1},
		{"select l_orderkey from lineitem group by l_orderkey having bit_xor(l_partkey) > 3", -1},
		{"select l_orderkey from lineitem group by l_orderkey having starcount(l_partkey) > 1", 1},
		{"select l_orderkey from lineitem group by l_orderkey having starcount(l_partkey + 9223372036854775806) > 1", -1},
		{"select l_orderkey, starcount(l_partkey + 9223372036854775806) from lineitem group by l_orderkey having sum(l_quantity) > 300", -1},
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) / 2 > 3", -1},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			agg, scan := aggOverScan(t, tc.sql)
			spec := groupHavingOfScan(agg, scan)
			if tc.aggs < 0 {
				require.Nil(t, spec)
				return
			}
			require.NotNil(t, spec)
			require.Equal(t, "l_orderkey", scan.TableDef.Cols[spec.Key].Name)
			require.Len(t, spec.Aggs, len(agg.AggList))
			read := 0
			for _, a := range spec.Aggs {
				if a.Op != table_scan.RunUnused {
					read++
				}
			}
			require.Equal(t, tc.aggs, read)
		})
	}
}

// A filter above the scan removes rows after the scan has counted them, so the
// scan must not decide about groups.
func TestApplyHavingInScanNeedsTheScanAsRoot(t *testing.T) {
	agg, scan := aggOverScan(t, "select l_orderkey from lineitem group by l_orderkey having count(*) < 3")
	c := NewMockCompile(t)
	source := table_scan.NewArgument()
	defer source.Release()
	s := newScope(Remote)
	s.DataSource = &Source{node: scan}
	s.setRootOperator(source)
	restrict := filter.NewArgument()
	defer restrict.Release()
	above := newScope(Remote)
	above.DataSource = &Source{node: scan}
	other := table_scan.NewArgument()
	defer other.Release()
	above.setRootOperator(other)
	above.setRootOperator(restrict)

	c.applyHavingInScan(agg, scan, []*Scope{s, above})
	require.NotNil(t, source.GroupHaving)
	require.True(t, s.DataSource.markKeyRuns)
	require.Nil(t, other.GroupHaving)
	require.False(t, above.DataSource.markKeyRuns)

	copied := dupOperator(source, 0, 1).(*table_scan.TableScan)
	defer copied.Release()
	require.Same(t, source.GroupHaving, copied.GroupHaving)
}
