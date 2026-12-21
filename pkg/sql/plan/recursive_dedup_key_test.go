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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// planWithDedupKeys plans sql after giving its n-th CTE the n-th key list, as
// a lowering does for the CTEs it generates. withOf finds the WITH clause.
func planWithDedupKeys(t *testing.T, sql string, withOf func(*tree.Select) *tree.With, keys ...[]int32) (*planpb.Query, error) {
	t.Helper()
	stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	with := withOf(stmts[0].(*tree.Select))
	for i, key := range keys {
		with.CTEs[i].DedupKeys = key
	}
	logicPlan, err := BuildPlan(NewMockOptimizer(false, newPlanTestProcess(t)).CurrentContext(), stmts[0], false, nil)
	return logicPlan.GetQuery(), err
}

func statementWith(s *tree.Select) *tree.With { return s.With }

// projectedSubqueryWith returns the WITH of the scalar subquery in the last
// select item.
func projectedSubqueryWith(s *tree.Select) *tree.With {
	exprs := s.Select.(*tree.SelectClause).Exprs
	return exprs[len(exprs)-1].Expr.(*tree.Subquery).Select.(*tree.ParenSelect).Select.With
}

func recursiveCTENodes(query *planpb.Query) (nodes []*planpb.Node) {
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_RECURSIVE_CTE {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

const shortestPathsCTE = `with recursive paths(src, note, dst, hops) as (
	select a, a+b, b, 1 from cte_test.t1
	union distinct
	select p.src, p.note, e.b, p.hops+1 from paths p join cte_test.t1 e on e.a = p.dst
) `

func TestRecursiveDedupKeySurvivesColumnPruning(t *testing.T) {
	for _, tail := range []string{
		"select * from paths",
		"select hops from paths",
		"select note from paths where dst = 3",
		"select count(*) from paths",
		"select x.hops from paths x join paths y on x.dst = y.src",
	} {
		t.Run(tail, func(t *testing.T) {
			query, err := planWithDedupKeys(t, shortestPathsCTE+tail, statementWith, []int32{2, 0})
			require.NoError(t, err)
			nodes := recursiveCTENodes(query)
			require.Len(t, nodes, 1)
			require.True(t, nodes[0].RecursiveUnionDistinct)
			require.Equal(t, []int32{2, 0}, nodes[0].RecursiveDedupKey)
			require.Len(t, nodes[0].SourceStep, 2)
			for _, step := range nodes[0].SourceStep {
				// A sink sends its child's rows unchanged.
				sink := query.Nodes[query.Steps[step]]
				rows := query.Nodes[sink.Children[0]].ProjectList
				require.Len(t, rows, 4)
				require.Len(t, sink.ProjectList, 4)
				for _, key := range nodes[0].RecursiveDedupKey {
					require.Equal(t, key, sink.ProjectList[key].GetCol().ColPos)
					require.True(t, proto.Equal(&nodes[0].ProjectList[key].Typ, &rows[key].Typ))
				}
			}
		})
	}
}

func TestRemapRecursiveDedupKeys(t *testing.T) {
	newBuilder := func() (*QueryBuilder, *planpb.Node) {
		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, true)
		node := &planpb.Node{NodeType: planpb.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1}, RecursiveDedupKey: []int32{3, 1}}
		builder.qry.Nodes = []*planpb.Node{node}
		return builder, node
	}
	builder, node := newBuilder()
	require.NoError(t, builder.remapRecursiveDedupKeys(map[[2]int32]int{{0, 3}: 2, {1, 3}: 2, {0, 1}: 0, {1, 1}: 0}))
	require.Equal(t, []int32{2, 0}, node.RecursiveDedupKey)

	for name, positions := range map[string]map[[2]int32]int{
		"pruned from the anchor": {{1, 3}: 0, {0, 1}: 0, {1, 1}: 0},
		"pruned from a member":   {{0, 3}: 0, {0, 1}: 0, {1, 1}: 0},
		"different positions":    {{0, 3}: 1, {1, 3}: 2, {0, 1}: 0, {1, 1}: 0},
	} {
		builder, _ = newBuilder()
		require.ErrorContains(t, builder.remapRecursiveDedupKeys(positions), "disagree on dedup key 3", name)
	}
}

// The key is the only thing a keyed CTE changes in the plan.
func TestRecursiveDedupKeyLeavesRestOfPlan(t *testing.T) {
	keyed, err := planWithDedupKeys(t, shortestPathsCTE+"select hops from paths", statementWith, []int32{0, 2})
	require.NoError(t, err)
	whole, err := planWithDedupKeys(t, shortestPathsCTE+"select hops from paths", statementWith)
	require.NoError(t, err)
	require.Nil(t, recursiveCTENodes(whole)[0].RecursiveDedupKey)
	require.False(t, proto.Equal(whole, keyed))
	recursiveCTENodes(keyed)[0].RecursiveDedupKey = nil
	require.Equal(t, whole.String(), keyed.String())
}

func TestRecursiveCTEsDifferingInDedupKeysStayApart(t *testing.T) {
	named := func(name string) string {
		return name + "(src, dst, hops) as (select 1, 2, 0 union select src, dst, hops+1 from " + name + " where hops < 3)"
	}
	query, err := planWithDedupKeys(t, "with recursive "+named("x")+", "+named("y")+", "+named("z")+
		" select * from x, y, z, x x2", statementWith, []int32{0}, []int32{0, 1}, nil)
	require.NoError(t, err)
	nodes := recursiveCTENodes(query)
	keys := make([][]int32, 0, len(nodes))
	for _, node := range nodes {
		keys = append(keys, node.RecursiveDedupKey)
	}
	require.ElementsMatch(t, [][]int32{{0}, {0, 1}, nil}, keys, "one producer for each CTE")
}

func TestRecursiveDedupKeyCopies(t *testing.T) {
	stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, shortestPathsCTE+"select * from paths", 1)
	require.NoError(t, err)
	stmt := stmts[0].(*tree.Select)
	text := tree.String(stmt, dialect.MYSQL)
	stmt.With.CTEs[0].DedupKeys = []int32{0, 2}
	require.Equal(t, text, tree.String(stmt, dialect.MYSQL), "the keys have no SQL form")
	clone := DeepCopySelect(stmt)
	clone.With.CTEs[0].DedupKeys[0] = 1
	require.Equal(t, []int32{1, 2}, clone.With.CTEs[0].DedupKeys)
	require.Equal(t, []int32{0, 2}, stmt.With.CTEs[0].DedupKeys)

	node := &planpb.Node{NodeType: planpb.Node_RECURSIVE_CTE, RecursiveUnionDistinct: true, RecursiveDedupKey: []int32{0, 2}}
	copied := DeepCopyNode(node)
	require.True(t, proto.Equal(node, copied))
	copied.RecursiveDedupKey[0] = 1
	require.Equal(t, []int32{0, 2}, node.RecursiveDedupKey)

	encoded, err := node.Marshal()
	require.NoError(t, err)
	var decoded planpb.Node
	require.NoError(t, decoded.Unmarshal(encoded))
	require.Equal(t, node.RecursiveDedupKey, decoded.RecursiveDedupKey)
}

func TestRecursiveDedupKeyRejectsInvalidUse(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		keys      []int32
	}{
		{"position past the row", shortestPathsCTE + "select * from paths", []int32{0, 4}},
		{"negative position", shortestPathsCTE + "select * from paths", []int32{-1}},
		{"repeated position", shortestPathsCTE + "select * from paths", []int32{0, 0}},
		{"union all", "with recursive r(n) as (select 1 union all select n+1 from r where n<3) select * from r", []int32{0}},
		{"no recursion", "with recursive r(n) as (select 1) select * from r", []int32{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := planWithDedupKeys(t, tc.sql, statementWith, tc.keys)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
			require.ErrorContains(t, err, "dedup keys")
		})
	}
}

// A correlated recursive CTE runs once for all outer rows, with the identity
// and parameters of the outer row added to its rows. They belong to the key:
// without them a key found for one outer row hides it from the others.
func TestRecursiveDedupKeyKeepsOuterRowsApart(t *testing.T) {
	query, err := planWithDedupKeys(t, `select p.n_nationkey, (with recursive r(n, hops) as (
		select p.n_regionkey, 0 union distinct select n, hops+1 from r where n is not null
	) select count(*) from r) from tpch.nation p`, projectedSubqueryWith, []int32{0})
	require.NoError(t, err)
	assertReachablePlanHasNoCorrelatedExpr(t, query)
	nodes := recursiveCTENodes(query)
	require.Len(t, nodes, 1)
	require.Greater(t, len(nodes[0].ProjectList), 2, "the rows must carry the outer row")
	want := []int32{0}
	for pos := 2; pos < len(nodes[0].ProjectList); pos++ {
		want = append(want, int32(pos))
	}
	require.Equal(t, want, nodes[0].RecursiveDedupKey)
	for _, step := range nodes[0].SourceStep {
		sink := query.Nodes[query.Steps[step]]
		require.Len(t, query.Nodes[sink.Children[0]].ProjectList, len(nodes[0].ProjectList))
	}
}
