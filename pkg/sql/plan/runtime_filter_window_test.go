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
	"testing"

	"github.com/stretchr/testify/require"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// insertBelow puts a node of the given type between parent and its child.
func insertBelow(q *planpb.Query, nodeType planpb.Node_NodeType, parent int32, child int) *planpb.Node {
	input := q.Nodes[q.Nodes[parent].Children[child]]
	node := &planpb.Node{NodeId: int32(len(q.Nodes)), NodeType: nodeType, Children: []int32{input.NodeId},
		ProjectList: DeepCopyExprList(input.ProjectList), Stats: DeepCopyStats(input.Stats)}
	q.Nodes = append(q.Nodes, node)
	q.Nodes[parent].Children[child] = node.NodeId
	return node
}

// windowAbove makes a window over the query's root the new root.
func windowAbove(q *planpb.Query, nodeTypes ...planpb.Node_NodeType) *planpb.Node {
	var node *planpb.Node
	for _, nodeType := range nodeTypes {
		node = &planpb.Node{NodeId: int32(len(q.Nodes)), NodeType: nodeType, Children: []int32{q.Steps[0]}}
		q.Nodes = append(q.Nodes, node)
		q.Steps[0] = node.NodeId
	}
	return node
}

// A window function must not switch off the join filters of a query. TPC-H Q11
// written with sum(sum(x)) OVER () read all 80M partsupp rows at SF100 instead
// of the 3.5M of the joined suppliers.
func TestRuntimeFilterDomainsWithAWindow(t *testing.T) {
	ndv := func(*planpb.Node, string) float64 { return 100000 }
	for name, newQuery := range map[string]func() *planpb.Query{
		"join build": func() *planpb.Query { return joinDomainTestQuery(planpb.Node_INNER, false) },
		"scan":       localDomainTestQuery,
	} {
		want := LocalRuntimeFilterDomains(newQuery(), ndv)
		require.NotEmpty(t, want)
		for _, tc := range []struct {
			name string
			edit func(*planpb.Query)
			want []*planpb.LocalRuntimeFilterDomain
		}{
			{name: "window above", want: want, edit: func(q *planpb.Query) { windowAbove(q, planpb.Node_WINDOW) }},
			{name: "partitioned window above", want: want, edit: func(q *planpb.Query) {
				windowAbove(q, planpb.Node_PARTITION, planpb.Node_WINDOW)
			}},
			{name: "barrier", edit: func(q *planpb.Query) { windowAbove(q, planpb.Node_WINDOW).FilterIsBarrier = true }},
			{name: "correlated window", edit: func(q *planpb.Query) {
				windowAbove(q, planpb.Node_WINDOW).WinSpecList = []*planpb.Expr{{Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{}}}}
			}},
			{name: "reads another step", edit: func(q *planpb.Query) {
				windowAbove(q, planpb.Node_WINDOW).SourceStep = []int32{0}
			}},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				q := newQuery()
				tc.edit(q)
				domains := LocalRuntimeFilterDomains(q, ndv)
				require.Equal(t, tc.want, domains)
				require.Equal(t, tc.want, ValidLocalRuntimeFilterDomains(withDomains(q, domains)))
			})
		}
	}
}

// The join above a window drops a row only after the window has read it, so its
// filter must not reject the row below the window.
func TestRuntimeFiltersDoNotCrossAWindow(t *testing.T) {
	ndv := func(*planpb.Node, string) float64 { return 100000 }
	for _, nodeType := range []planpb.Node_NodeType{planpb.Node_WINDOW, planpb.Node_PARTITION} {
		t.Run(nodeType.String(), func(t *testing.T) {
			q := joinDomainTestQuery(planpb.Node_INNER, false)
			insertBelow(q, nodeType, 2, 0)
			require.Empty(t, LocalRuntimeFilterDomains(q, ndv), "join build")

			// The domain's keys come from scan 1, and the window reads scan 0.
			// Only the fact scan of the upper join may be filtered, if any.
			q = localDomainTestQuery()
			insertBelow(q, nodeType, 2, 0)
			for _, domain := range LocalRuntimeFilterDomains(q, ndv) {
				for _, target := range domain.Targets {
					require.NotEqual(t, int32(0), target.ScanNodeId)
				}
			}
			// With the window over the lower join, nothing links it to the fact.
			q = localDomainTestQuery()
			insertBelow(q, nodeType, 4, 1)
			for _, domain := range LocalRuntimeFilterDomains(q, ndv) {
				for _, target := range domain.Targets {
					require.NotEqual(t, int32(3), target.ScanNodeId)
				}
			}

			setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))
			b := newDeepRuntimeFilterTestBuilder(t)
			insertBelow(b.qry, nodeType, 2, 0)
			b.generateRuntimeFilters(2)
			require.Empty(t, b.qry.Nodes[2].RuntimeFilterBuildList)
			require.Empty(t, b.qry.Nodes[0].RuntimeFilterProbeList)
		})
	}
}

func TestDeepRuntimeFilterBelowAWindow(t *testing.T) {
	setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))
	b := newDeepRuntimeFilterTestBuilder(t)
	windowAbove(b.qry, planpb.Node_PARTITION, planpb.Node_WINDOW)
	b.generateRuntimeFilters(b.qry.Steps[0])
	join, scan := b.qry.Nodes[2], b.qry.Nodes[0]
	require.Len(t, join.RuntimeFilterBuildList, 1)
	require.Len(t, scan.RuntimeFilterProbeList, 1)
	tags, safe := DeepOrdinaryRuntimeFilterTags(b.qry)
	require.True(t, safe)
	require.Equal(t, []int32{join.RuntimeFilterBuildList[0].Tag}, tags)
}

// The same through the planner: Q11's join below sum(sum(x)) OVER () and Q2's
// below min(x) OVER (PARTITION BY ...).
func TestRuntimeFilterDomainsOfPlannedWindows(t *testing.T) {
	for name, sql := range map[string]string{
		"total": `select * from (
			select ps_partkey, sum(ps_supplycost * ps_availqty) as value,
				sum(sum(ps_supplycost * ps_availqty)) over () as total
			from partsupp, supplier, nation
			where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'GERMANY'
			group by ps_partkey) t
			where value > total * 0.0000010000 order by value desc`,
		"partitioned": `select * from (
			select p_partkey, s_name, ps_supplycost, min(ps_supplycost) over (partition by p_partkey) as lowest
			from part, supplier, partsupp, nation, region
			where p_partkey = ps_partkey and s_suppkey = ps_suppkey and p_size = 15 and p_type like '%BRASS'
				and s_nationkey = n_nationkey and n_regionkey = r_regionkey and r_name = 'EUROPE') t
			where ps_supplycost = lowest`,
	} {
		t.Run(name, func(t *testing.T) {
			query := optimizeTPCHWithStats(t, sql, nil)
			windows, filtered := 0, false
			for _, n := range query.Nodes {
				if n.NodeType == planpb.Node_WINDOW {
					windows++
				}
			}
			for _, d := range query.LocalRuntimeFilterDomains {
				for _, target := range d.Targets {
					filtered = filtered || query.Nodes[target.ScanNodeId].TableDef.Name == "partsupp"
				}
			}
			require.Equal(t, 1, windows)
			require.True(t, filtered, "partsupp takes a join's keys")
			require.Len(t, ValidLocalRuntimeFilterDomains(query), len(query.LocalRuntimeFilterDomains))
		})
	}
}
