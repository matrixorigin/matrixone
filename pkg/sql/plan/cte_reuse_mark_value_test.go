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
	"github.com/stretchr/testify/require"
)

// LDBC BI 13: the Zombies CTE is read by the outer query, by a join inside a
// derived table, and by a CASE WHEN EXISTS over it. The EXISTS is a value, so
// it stays a MARK join, which reads its whole right input before probing and
// emits every left row. All three readers share one producer.
func TestCTEReuseThroughExistsAsValue(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	const zombies = `with z as (select c_custkey zid from nation join customer on c_nationkey = n_nationkey
	  left join orders on c_custkey = o_custkey and o_orderdate >= date '1995-01-01'
	  where n_name = 'INDIA' group by c_custkey having count(o_orderkey) < 5) `
	count := func(sql string) (sinks, readers int) {
		logicPlan, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		for nodeID := range cteReachablePlanNodes(query) {
			switch query.Nodes[nodeID].NodeType {
			case planpb.Node_SINK:
				sinks++
			case planpb.Node_SINK_SCAN:
				readers++
			}
		}
		return
	}

	sinks, readers := count(zombies + `select z.zid, coalesce(t.cnt, 0), coalesce(t.zc, 0) from z left join (
	  select z.zid, count(*) cnt, sum(case when exists (select 1 from z zl where zl.zid = p.c_custkey) then 1 else 0 end) zc
	  from customer p, lineitem l, orders m, z
	  where z.zid = m.o_custkey and p.c_custkey = l.l_suppkey and m.o_orderkey = l.l_orderkey
	  group by z.zid) t on z.zid = t.zid order by 2 desc limit 100`)
	require.Equal(t, 1, sinks)
	require.Equal(t, 3, readers)

	// EXISTS as a filter: the existing positive-marker proof still applies.
	sinks, readers = count(zombies + `select z.zid from z
	  where exists (select 1 from z zl where zl.zid = z.zid + 1)`)
	require.Equal(t, 1, sinks)
	require.Equal(t, 2, readers)
}

// A filter that reads the marker, directly or through a projection, may turn
// the MARK join into a SEMI or ANTI join, which can skip its left input.
func TestCTEMarkMayBecomeFilterJoin(t *testing.T) {
	marker := &planpb.Expr{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10}}}
	projected := &planpb.Expr{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 20}}}
	other := &planpb.Expr{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	for _, tc := range []struct {
		name   string
		parent *planpb.Node
		top    *planpb.Node
		want   bool
	}{
		{"aggregate value", &planpb.Node{NodeType: planpb.Node_AGG, AggList: []*planpb.Expr{marker}}, nil, false},
		{"filter on the marker", &planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{marker}}, nil, true},
		{"filter on another column", &planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{other}}, nil, false},
		{"filter on a projected marker",
			&planpb.Node{NodeType: planpb.Node_PROJECT, BindingTags: []int32{20}, ProjectList: []*planpb.Expr{marker}},
			&planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{projected}}, true},
		{"join condition on a projected marker",
			&planpb.Node{NodeType: planpb.Node_PROJECT, BindingTags: []int32{20}, ProjectList: []*planpb.Expr{marker}},
			&planpb.Node{NodeType: planpb.Node_JOIN, OnList: []*planpb.Expr{projected}}, true},
		{"filter on a grouping key of the marker",
			&planpb.Node{NodeType: planpb.Node_AGG, BindingTags: []int32{20, 21}, GroupBy: []*planpb.Expr{marker}},
			&planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{projected}}, true},
		{"projection without the marker",
			&planpb.Node{NodeType: planpb.Node_PROJECT, BindingTags: []int32{20}, ProjectList: []*planpb.Expr{other}},
			&planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{projected}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{
				{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN},
				{NodeId: 1, NodeType: planpb.Node_TABLE_SCAN},
				{NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_MARK, Children: []int32{0, 1}, BindingTags: []int32{10}},
			}}}
			tc.parent.NodeId, tc.parent.Children = 3, []int32{2}
			builder.qry.Nodes = append(builder.qry.Nodes, tc.parent)
			parents := map[int32][]int32{0: {2}, 1: {2}, 2: {3}}
			if tc.top != nil {
				tc.top.NodeId, tc.top.Children = 4, []int32{3}
				builder.qry.Nodes = append(builder.qry.Nodes, tc.top)
				parents[3] = []int32{4}
			}
			require.Equal(t, tc.want, builder.cteMarkMayBecomeFilterJoin(2, parents))
			require.Equal(t, !tc.want, builder.cteMarkJoinBuildsRight(2, parents))
		})
	}
}
