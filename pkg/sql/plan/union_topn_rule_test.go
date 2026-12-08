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

func unionTopNTestCol(tag, pos int32) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag, ColPos: pos}}}
}

func unionTopNTestLimit(value uint64) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
		Value: &planpb.Literal_U64Val{U64Val: value},
	}}}
}

func newUnionTopNRuleFixture(t *testing.T) (*QueryBuilder, int32, *planpb.Node) {
	unionTag := int32(100)
	leftTag := int32(101)
	rightTag := int32(102)
	left := &planpb.Node{
		NodeId: 0, NodeType: planpb.Node_PROJECT,
		BindingTags: []int32{leftTag},
		ProjectList: []*planpb.Expr{unionTopNTestCol(leftTag, 0)},
	}
	right := &planpb.Node{
		NodeId: 1, NodeType: planpb.Node_PROJECT,
		BindingTags: []int32{rightTag},
		ProjectList: []*planpb.Expr{unionTopNTestCol(rightTag, 0)},
	}
	union := &planpb.Node{
		NodeId: 2, NodeType: planpb.Node_UNION_ALL, Children: []int32{0, 1},
		BindingTags: []int32{unionTag},
		ProjectList: []*planpb.Expr{unionTopNTestCol(unionTag, 0)},
	}
	sort := &planpb.Node{
		NodeId: 3, NodeType: planpb.Node_SORT, Children: []int32{2},
		OrderBy: []*planpb.OrderBySpec{{Expr: unionTopNTestCol(unionTag, 0)}},
		Limit:   unionTopNTestLimit(8),
	}
	q := &planpb.Query{Nodes: []*planpb.Node{left, right, union, sort}, Steps: []int32{3}}
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	builder.qry = q
	return builder, 3, union
}

func TestUnionAllTopNRuleRejectsSharedConsumers(t *testing.T) {
	t.Run("another Step", func(t *testing.T) {
		builder, sortID, union := newUnionTopNRuleFixture(t)
		builder.qry.Steps = append(builder.qry.Steps, sortID)
		require.False(t, builder.pushdownTopThroughUnionAll(sortID, 0))
		for _, childID := range union.Children {
			require.NotEqual(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
		}
	})
	t.Run("shared root in another Step", func(t *testing.T) {
		builder, sortID, union := newUnionTopNRuleFixture(t)
		other := DeepCopyNode(builder.qry.Nodes[sortID])
		other.NodeId = int32(len(builder.qry.Nodes))
		builder.qry.Nodes = append(builder.qry.Nodes, other)
		builder.qry.Steps = []int32{sortID, other.NodeId}
		require.False(t, builder.pushdownTopThroughUnionAll(sortID, 0))
		for _, childID := range union.Children {
			require.NotEqual(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
		}
	})
	t.Run("same DAG", func(t *testing.T) {
		builder, sortID, union := newUnionTopNRuleFixture(t)
		other := DeepCopyNode(builder.qry.Nodes[sortID])
		other.NodeId = int32(len(builder.qry.Nodes))
		root := &planpb.Node{
			NodeId: other.NodeId + 1, NodeType: planpb.Node_UNION_ALL,
			Children: []int32{sortID, other.NodeId}, BindingTags: []int32{999},
			ProjectList: union.ProjectList,
		}
		builder.qry.Nodes = append(builder.qry.Nodes, other, root)
		builder.qry.Steps = []int32{root.NodeId}
		require.False(t, builder.pushdownTopThroughUnionAll(root.NodeId, 0))
		for _, childID := range union.Children {
			require.NotEqual(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
		}
	})
}

func TestUnionAllTopNRuleUsesCurrentRootForUseCounts(t *testing.T) {
	builder, sortID, union := newUnionTopNRuleFixture(t)
	builder.qry.Steps[0] = -1
	require.True(t, builder.pushdownTopThroughUnionAll(sortID, 0))
	for _, childID := range union.Children {
		require.Equal(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
	}
}

func TestUnionAllTopNRuleRejectsSpecialSortAndOffset(t *testing.T) {
	t.Run("rank option", func(t *testing.T) {
		builder, sortID, union := newUnionTopNRuleFixture(t)
		builder.qry.Nodes[sortID].RankOption = &planpb.RankOption{}
		require.False(t, builder.pushdownTopThroughUnionAll(sortID, 0))
		for _, childID := range union.Children {
			require.NotEqual(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
		}
	})
	t.Run("unsupported offset", func(t *testing.T) {
		builder, sortID, union := newUnionTopNRuleFixture(t)
		builder.qry.Nodes[sortID].Offset = &planpb.Expr{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
			Value: &planpb.Literal_I64Val{I64Val: 1},
		}}}
		require.False(t, builder.pushdownTopThroughUnionAll(sortID, 0))
		for _, childID := range union.Children {
			require.NotEqual(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
		}
	})
	t.Run("dynamic limit", func(t *testing.T) {
		builder, sortID, union := newUnionTopNRuleFixture(t)
		builder.qry.Nodes[sortID].Limit = &planpb.Expr{Expr: &planpb.Expr_P{}}
		require.False(t, builder.pushdownTopThroughUnionAll(sortID, 0))
		for _, childID := range union.Children {
			require.NotEqual(t, planpb.Node_SORT, builder.qry.Nodes[childID].NodeType)
		}
	})
}

func TestUnionAllTopNRulePreservesOrderSpec(t *testing.T) {
	builder, sortID, union := newUnionTopNRuleFixture(t)
	spec := builder.qry.Nodes[sortID].OrderBy[0]
	spec.Collation = "utf8mb4_bin"
	spec.Flag = planpb.OrderBySpec_DESC | planpb.OrderBySpec_NULLS_LAST
	require.True(t, builder.pushdownTopThroughUnionAll(sortID, 0))
	for _, childID := range union.Children {
		branch := builder.qry.Nodes[childID]
		require.Equal(t, spec.Collation, branch.OrderBy[0].Collation)
		require.Equal(t, spec.Flag, branch.OrderBy[0].Flag)
	}
}

func TestUnionAllTopNRuleHandlesNestedUnion(t *testing.T) {
	q := buildUnionTopNQuery(t,
		"select a from (select 1 as a union all select 2 as a union all select 3 as a) u order by a+0 limit 2")
	_, outer := findTopAboveUnionAll(q)
	require.NotNil(t, outer)
	left := q.Nodes[outer.Children[0]]
	require.Equal(t, planpb.Node_SORT, left.NodeType)
	nested := q.Nodes[left.Children[0]]
	require.Equal(t, planpb.Node_UNION_ALL, nested.NodeType)
	for _, childID := range nested.Children {
		require.Equal(t, planpb.Node_SORT, q.Nodes[childID].NodeType)
	}
	require.Equal(t, planpb.Node_SORT, q.Nodes[outer.Children[1]].NodeType)
}

func TestUnionAllTopNDoesNotReevaluateVolatileBranchProjection(t *testing.T) {
	q := buildUnionTopNQuery(t,
		"select a from (select rand() as a union all select 1 as a) u order by a limit 8")
	union := findFirstUnionAll(q)
	require.NotNil(t, union)
	for _, childID := range union.Children {
		branch := q.Nodes[childID]
		require.Equal(t, planpb.Node_SORT, branch.NodeType)
		for _, order := range branch.OrderBy {
			require.False(t, ContainsVolatileFunction(order.Expr))
		}
	}
}
