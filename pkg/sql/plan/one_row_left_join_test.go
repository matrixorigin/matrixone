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

// liveJoins returns the joins reachable from the query's steps.
func liveJoins(query *planpb.Query) []*planpb.Node {
	seen := map[int32]bool{}
	var joins []*planpb.Node
	var walk func(int32)
	walk = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		n := query.Nodes[id]
		if n.NodeType == planpb.Node_JOIN {
			joins = append(joins, n)
		}
		for _, c := range n.Children {
			walk(c)
		}
	}
	for _, step := range query.Steps {
		walk(step)
	}
	return joins
}

func joinTypes(query *planpb.Query) []planpb.Node_JoinType {
	joins := liveJoins(query)
	types := make([]planpb.Node_JoinType, 0, len(joins))
	for _, n := range joins {
		types = append(types, n.JoinType)
	}
	return types
}

// A scalar subquery is planned as a LEFT JOIN on TRUE. When its side always
// yields exactly one row and a filter equates it with the other side, the
// join is INNER on that equality. The one-row property is what makes the
// rewrite correct; the equality is what makes it worth doing.
func TestOneRowLeftJoinBecomesInnerOnEquality(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		inner bool
	}{
		{name: "equality", inner: true,
			sql: "select s_suppkey from supplier where s_acctbal = (select max(s_acctbal) from supplier)"},
		{name: "equality-reversed", inner: true,
			sql: "select s_suppkey from supplier where (select max(s_acctbal) from supplier) = s_acctbal"},
		// A non-strict right argument still keeps every pairing: the
		// subquery side always has its one row.
		{name: "equality-non-strict", inner: true,
			sql: "select s_suppkey from supplier where s_acctbal = coalesce((select max(s_acctbal) from supplier), 0)"},
		// No equality: the INNER join would be a product join.
		{name: "inequality",
			sql: "select s_suppkey from supplier where s_acctbal > (select avg(s_acctbal) from supplier)"},
		// HAVING can remove the only row; the LEFT JOIN then yields NULL,
		// which coalesce turns into a match an INNER join would lose.
		{name: "having",
			sql: "select s_suppkey from supplier where s_acctbal = coalesce((select max(s_acctbal) from supplier having max(s_acctbal) < 0), 0)"},
		{name: "limit-zero",
			sql: "select s_suppkey from supplier where s_acctbal = coalesce((select max(s_acctbal) from supplier limit 0), 0)"},
		{name: "grouped",
			sql: "select s_suppkey from supplier where s_acctbal = coalesce((select max(s_acctbal) from supplier group by s_nationkey limit 1), 0)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			types := joinTypes(optimizeTPCHWithStats(t, tc.sql, nil))
			require.NotEmpty(t, types)
			if tc.inner {
				require.NotContains(t, types, planpb.Node_LEFT)
				return
			}
			require.Contains(t, types, planpb.Node_LEFT)
		})
	}
}

// Q15's step 2 selects the suppliers whose revenue equals the maximum. With
// the join INNER, the one-row maximum joins the revenue view first, so the
// supplier join sees only the matching rows.
func TestQ15JoinsTheMaximumFirst(t *testing.T) {
	sql, err := os.ReadFile("tpch/q15.sql")
	require.NoError(t, err)
	query := optimizeTPCHWithStats(t, strings.TrimSpace(string(sql)), nil)
	joins := liveJoins(query)
	require.NotEmpty(t, joins)
	var first *planpb.Node
	for _, n := range joins {
		require.NotEqual(t, planpb.Node_LEFT, n.JoinType)
		var agg, sink bool
		for _, c := range n.Children {
			child := query.Nodes[c]
			agg = agg || child.NodeType == planpb.Node_AGG && len(child.GroupBy) == 0
			sink = sink || child.NodeType == planpb.Node_SINK_SCAN
		}
		if agg && sink {
			first = n
		}
	}
	require.NotNil(t, first, "the revenue view joins its maximum directly")
	require.NotEmpty(t, first.OnList, "the join has the equality as its condition")
	for _, n := range joins {
		if n != first {
			require.Contains(t, n.Children, first.NodeId, "the supplier join reads the filtered view")
		}
	}
}
