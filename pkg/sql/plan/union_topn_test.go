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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
)

func buildUnionTopNQuery(t *testing.T, sql string) *planpb.Query {
	t.Helper()
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	return built.GetQuery()
}

func findTopAboveUnionAll(q *planpb.Query) (*planpb.Node, *planpb.Node) {
	var foundSort, foundUnion *planpb.Node
	var visit func(int32)
	visit = func(nodeID int32) {
		if foundSort != nil || nodeID < 0 || int(nodeID) >= len(q.Nodes) {
			return
		}
		node := q.Nodes[nodeID]
		if node.NodeType == planpb.Node_SORT && len(node.Children) == 1 {
			child := q.Nodes[node.Children[0]]
			if child.NodeType == planpb.Node_UNION_ALL {
				foundSort, foundUnion = node, child
				return
			}
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	for _, step := range q.Steps {
		visit(step)
	}
	return foundSort, foundUnion
}

func findFirstUnionAll(q *planpb.Query) *planpb.Node {
	var found *planpb.Node
	var visit func(int32)
	visit = func(nodeID int32) {
		if found != nil || nodeID < 0 || int(nodeID) >= len(q.Nodes) {
			return
		}
		node := q.Nodes[nodeID]
		if node.NodeType == planpb.Node_UNION_ALL {
			found = node
			return
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	for _, step := range q.Steps {
		visit(step)
	}
	return found
}

func requireLiteralLimit(t *testing.T, node *planpb.Node, expected uint64) {
	t.Helper()
	value, ok := getLiteralUint64(node.Limit)
	require.True(t, ok)
	require.Equal(t, expected, value)
}

func TestUnionAllTopNPushesBranchCandidates(t *testing.T) {
	q := buildUnionTopNQuery(t,
		"select a from (select 1 as a union all select 2 as a) u order by a+0 limit 8")
	global, union := findTopAboveUnionAll(q)
	require.NotNil(t, global)
	require.NotNil(t, union)
	requireLiteralLimit(t, global, 8)
	require.Nil(t, global.Offset)
	require.Len(t, union.Children, 2)
	for _, childID := range union.Children {
		branch := q.Nodes[childID]
		require.Equal(t, planpb.Node_SORT, branch.NodeType)
		requireLiteralLimit(t, branch, 8)
		require.Nil(t, branch.Offset)
		require.Len(t, branch.OrderBy, 1)
	}
}

func TestUnionAllTopNPreservesGlobalOffset(t *testing.T) {
	q := buildUnionTopNQuery(t,
		"select a from (select 1 as a union all select 2 as a) u order by a+0 limit 8 offset 4")
	global, union := findTopAboveUnionAll(q)
	require.NotNil(t, global)
	require.NotNil(t, union)
	requireLiteralLimit(t, global, 8)
	requireLiteralLimit(t, &planpb.Node{Limit: global.Offset}, 4)
	for _, childID := range union.Children {
		branch := q.Nodes[childID]
		require.Equal(t, planpb.Node_SORT, branch.NodeType)
		requireLiteralLimit(t, branch, 12)
		require.Nil(t, branch.Offset)
	}
}

func TestUnionAllTopNRejectsUnsafeShapes(t *testing.T) {
	for _, sql := range []string{
		"select a from (select 1 as a union all select 2 as a) u order by rand() limit 8",
		"select a from (select 1 as a union all select 2 as a) u order by a limit 0",
		"select v from (select 0 as v union all select 1 as v) u order by v, 1/v limit 1",
	} {
		t.Run(sql, func(t *testing.T) {
			q := buildUnionTopNQuery(t, sql)
			union := findFirstUnionAll(q)
			require.NotNil(t, union)
			for _, childID := range union.Children {
				require.NotEqual(t, planpb.Node_SORT, q.Nodes[childID].NodeType)
			}
		})
	}
}

func countUnionTopNSorts(q *planpb.Query) int {
	count := 0
	seen := make(map[int32]bool)
	var visit func(int32)
	visit = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(q.Nodes) || seen[nodeID] {
			return
		}
		seen[nodeID] = true
		node := q.Nodes[nodeID]
		if node.NodeType == planpb.Node_SORT {
			count++
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	for _, step := range q.Steps {
		visit(step)
	}
	return count
}

func TestUnionAllTopNDoesNotDuplicateBoundedBranches(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sql       string
		wantSorts int
	}{
		{
			name:      "both branches bounded",
			sql:       "select a from ((select 1 as a order by a+0 limit 8) union all (select 2 as a order by a+0 limit 8)) u order by a+0 limit 8",
			wantSorts: 3,
		},
		{
			name:      "one branch bounded",
			sql:       "select a from ((select 1 as a order by a+0 limit 8) union all select 2 as a) u order by a+0 limit 8",
			wantSorts: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := buildUnionTopNQuery(t, tc.sql)
			require.Equal(t, tc.wantSorts, countUnionTopNSorts(q))
		})
	}
}
