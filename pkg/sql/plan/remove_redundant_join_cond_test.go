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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func makeRedundantJoinCondEquality(t *testing.T, leftRel, rightRel int32) *planpb.Expr {
	colType := types.T_int32.ToType().PlanType()
	expr := mustBindFunction(t, context.Background(), "=", []*planpb.Expr{
		GetColExpr(colType, leftRel, 0),
		GetColExpr(colType, rightRel, 0),
	})
	return expr
}

func makeRedundantJoinCondPlan(t *testing.T, childType, parentType planpb.Node_JoinType, reversed bool) (*QueryBuilder, *planpb.Node) {
	ac := makeRedundantJoinCondEquality(t, 0, 2)
	bc := makeRedundantJoinCondEquality(t, 1, 2)
	if reversed {
		ac, bc = bc, ac
	}
	root := &planpb.Node{
		NodeId: 0, NodeType: planpb.Node_JOIN, JoinType: parentType,
		Children: []int32{1, 2}, OnList: []*planpb.Expr{ac, bc},
	}
	child := &planpb.Node{
		NodeId: 1, NodeType: planpb.Node_JOIN, JoinType: childType,
		Children: []int32{3, 4}, OnList: []*planpb.Expr{makeRedundantJoinCondEquality(t, 0, 1)},
	}
	nodes := []*planpb.Node{
		root,
		child,
		{NodeId: 2, NodeType: planpb.Node_TABLE_SCAN},
		{NodeId: 3, NodeType: planpb.Node_TABLE_SCAN},
		{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN},
	}
	return &QueryBuilder{qry: &planpb.Query{Nodes: nodes}}, root
}

func TestRemoveRedundantJoinCondDoesNotCrossOuterJoin(t *testing.T) {
	joinTypes := []planpb.Node_JoinType{
		planpb.Node_LEFT,
		planpb.Node_RIGHT,
		planpb.Node_OUTER,
		planpb.Node_ASOF_LEFT,
		planpb.Node_SINGLE,
	}
	for _, joinType := range joinTypes {
		for _, reversed := range []bool{false, true} {
			name := joinType.String() + "/forward"
			if reversed {
				name = joinType.String() + "/reversed"
			}
			t.Run(name, func(t *testing.T) {
				builder, root := makeRedundantJoinCondPlan(t, joinType, planpb.Node_LEFT, reversed)
				builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
				require.Len(t, root.OnList, 2, "NULL-rejecting predicate must not be removed")
			})
		}
	}
}

func TestRemoveRedundantJoinCondKeepsInnerJoinClosure(t *testing.T) {
	builder, root := makeRedundantJoinCondPlan(t, planpb.Node_INNER, planpb.Node_INNER, false)
	builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
	require.Len(t, root.OnList, 1, "INNER join transitive redundancy should still be removed")
}

func TestRemoveRedundantJoinCondWithinOuterJoinOnList(t *testing.T) {
	root := &planpb.Node{
		NodeId: 0, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT,
		OnList: []*planpb.Expr{
			makeRedundantJoinCondEquality(t, 0, 1),
			makeRedundantJoinCondEquality(t, 0, 2),
			makeRedundantJoinCondEquality(t, 1, 2),
		},
	}
	builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{root}}}
	builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
	require.Len(t, root.OnList, 2, "deduplication within the same ON clause should be preserved")
}

func TestRemoveRedundantJoinCondSelfEquality(t *testing.T) {
	self := makeRedundantJoinCondEquality(t, 0, 0)
	key := makeRedundantJoinCondEquality(t, 1, 2)
	root := &planpb.Node{
		NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT,
		OnList: []*planpb.Expr{
			key, self,
			makeRedundantJoinCondEquality(t, 0, 0), // duplicate
			makeRedundantJoinCondEquality(t, 1, 1), // implied by the join key
		},
	}
	builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{root}}}
	builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
	require.Equal(t, []*planpb.Expr{key, self}, root.OnList)
}

func TestRemoveRedundantJoinCondDoesNotCrossOuterJoinWithoutOnList(t *testing.T) {
	builder, root := makeRedundantJoinCondPlan(t, planpb.Node_LEFT, planpb.Node_LEFT, false)
	builder.qry.Nodes[1].OnList = nil
	builder.qry.Nodes[3] = &planpb.Node{
		NodeId: 3, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER,
		OnList: []*planpb.Expr{makeRedundantJoinCondEquality(t, 0, 1)},
	}
	builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
	require.Len(t, root.OnList, 2, "an early return must not leak the child equality closure")
}

func TestRemoveRedundantJoinCondTupleIn(t *testing.T) {
	for _, tc := range []struct {
		join planpb.Node_JoinType
		want int
	}{
		{planpb.Node_MARK, 2},
		{planpb.Node_ANTI, 2},
		{planpb.Node_INNER, 1},
		{planpb.Node_SEMI, 1},
	} {
		t.Run(tc.join.String(), func(t *testing.T) {
			// Both joins compare (x,y) with (k,k). Only a successful
			// match in the lower join proves x = y for the next check.
			builder, root := makeRedundantJoinCondPlan(t, tc.join, planpb.Node_MARK, false)
			child := builder.qry.Nodes[1]
			child.OnList = []*planpb.Expr{
				makeRedundantJoinCondEquality(t, 0, 3),
				makeRedundantJoinCondEquality(t, 1, 3),
			}
			builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
			require.Len(t, child.OnList, 2)
			require.Len(t, root.OnList, tc.want)
		})
	}
}

func TestRemoveRedundantJoinCondNullableCycle(t *testing.T) {
	// (a,b,b,a) = (c,c,d,d). With a=1, b=c=NULL, d=2 only a=d is false.
	// Each comparison can be the last edge of the cycle.
	edges := []*planpb.Expr{
		makeRedundantJoinCondEquality(t, 0, 2),
		makeRedundantJoinCondEquality(t, 1, 2),
		makeRedundantJoinCondEquality(t, 1, 3),
		makeRedundantJoinCondEquality(t, 0, 3),
	}
	for _, join := range []planpb.Node_JoinType{planpb.Node_MARK, planpb.Node_ANTI} {
		t.Run(join.String(), func(t *testing.T) {
			for i := range edges {
				want := append(append([]*planpb.Expr{}, edges[i:]...), edges[:i]...)
				root := &planpb.Node{
					NodeType: planpb.Node_JOIN, JoinType: join,
					OnList: append(want, makeRedundantJoinCondEquality(t, 2, 0)),
				}
				builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{root}}}
				builder.removeRedundantJoinCond(0, make(map[[2]int32]int), nil)
				require.Equal(t, want, root.OnList)
			}
		})
	}
}

func TestRemoveRedundantJoinCondPreservesInputEquality(t *testing.T) {
	for _, join := range []planpb.Node_JoinType{planpb.Node_MARK, planpb.Node_ANTI} {
		t.Run(join.String(), func(t *testing.T) {
			// An INNER join proves x = y. Both the intervening join and
			// the final tuple IN can use it to keep a single hash key.
			builder, root := makeRedundantJoinCondPlan(t, join, planpb.Node_MARK, false)
			child := builder.qry.Nodes[1]
			input := builder.qry.Nodes[child.Children[0]]
			input.NodeType, input.JoinType = planpb.Node_JOIN, planpb.Node_INNER
			input.OnList = child.OnList
			child.OnList = []*planpb.Expr{
				makeRedundantJoinCondEquality(t, 0, 3),
				makeRedundantJoinCondEquality(t, 1, 3),
			}
			cols := make(map[[2]int32]int)
			groups := builder.removeRedundantJoinCond(0, cols, nil)
			require.Len(t, child.OnList, 1)
			require.Len(t, root.OnList, 1)
			// Neither join's subquery key belongs to the input group.
			require.Len(t, cols, 2)
			require.Len(t, groups, 2)
		})
	}
}
