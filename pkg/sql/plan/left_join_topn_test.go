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

func newLeftJoinTopNTestBuilder(t *testing.T) (*QueryBuilder, *planpb.Node, int32, int32) {
	t.Helper()
	builder := NewQueryBuilder(
		planpb.Query_SELECT,
		NewMockCompilerContext(true, newPlanTestProcess(t)),
		false,
		true,
	)
	leftTag := builder.GenNewBindTag()
	rightTag := builder.GenNewBindTag()
	left := &planpb.Node{
		NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{leftTag},
	}
	right := &planpb.Node{
		NodeId: 1, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{rightTag},
	}
	join := &planpb.Node{
		NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT,
		Children: []int32{0, 1},
	}
	sort := &planpb.Node{
		NodeId: 3, NodeType: planpb.Node_SORT, Children: []int32{2},
		OrderBy: []*planpb.OrderBySpec{{Expr: leftJoinTopNTestColumn(leftTag)}},
		Limit:   MakePlan2Uint64ConstExprWithType(1),
		Offset:  MakePlan2Uint64ConstExprWithType(1),
	}
	builder.qry.Nodes = []*planpb.Node{left, right, join, sort}
	return builder, join, leftTag, rightTag
}

func leftJoinTopNTestColumn(tag int32) *planpb.Expr {
	return &planpb.Expr{
		// Deliberately nullable: nullability alone must not decide admission.
		Typ:  planpb.Type{Id: int32(types.T_int64)},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag}},
	}
}

func bindLeftJoinTopNTestExpr(
	t *testing.T,
	name string,
	args ...*planpb.Expr,
) *planpb.Expr {
	t.Helper()
	expr, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
	require.NoError(t, err)
	return expr
}

func leftJoinTopNTestEquality(t *testing.T, leftTag, rightTag int32) *planpb.Expr {
	return bindLeftJoinTopNTestExpr(
		t,
		"=",
		leftJoinTopNTestColumn(leftTag),
		leftJoinTopNTestColumn(rightTag),
	)
}

func TestLeftJoinTopNRejectsEffectfulOnExpressions(t *testing.T) {
	for _, kind := range []string{
		"nullable-left-abs",
		"right-abs",
		"nested-nextval",
		"prepared-abs",
	} {
		t.Run(kind, func(t *testing.T) {
			builder, join, leftTag, rightTag := newLeftJoinTopNTestBuilder(t)
			var predicate *planpb.Expr
			switch kind {
			case "nullable-left-abs", "right-abs":
				tag := leftTag
				if kind == "right-abs" {
					tag = rightTag
				}
				abs := bindLeftJoinTopNTestExpr(t, "abs", leftJoinTopNTestColumn(tag))
				predicate = bindLeftJoinTopNTestExpr(
					t, ">", abs, MakePlan2Int64ConstExprWithType(0),
				)
			case "nested-nextval":
				nextval := bindLeftJoinTopNTestExpr(t, "nextval",
					MakePlan2StringConstExprWithType("left_join_topn_seq"),
					MakePlan2StringConstExprWithType("test"),
				)
				predicate = bindLeftJoinTopNTestExpr(t, "isnull", nextval)
			case "prepared-abs":
				param := &planpb.Expr{
					Typ:  planpb.Type{Id: int32(types.T_int64)},
					Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
				}
				abs := bindLeftJoinTopNTestExpr(t, "abs", param)
				predicate = bindLeftJoinTopNTestExpr(
					t, ">", abs, MakePlan2Int64ConstExprWithType(0),
				)
			}
			require.False(t, isTruncationSafePredicateExpr(predicate), kind)
			join.OnList = []*planpb.Expr{
				leftJoinTopNTestEquality(t, leftTag, rightTag),
				predicate,
			}

			builder.pushdownTopThroughLeftJoin(3)

			require.Equal(t, []int32{0, 1}, join.Children,
				"an ON expression whose diagnostics or effects depend on the left-row domain must stay above TopN")
			require.Len(t, builder.qry.Nodes, 4)
		})
	}
}

func TestLeftJoinTopNKeepsDeterministicCandidates(t *testing.T) {
	for _, kind := range []string{
		"equijoin-only",
		"nullable-left-comparison",
		"right-comparison",
	} {
		t.Run(kind, func(t *testing.T) {
			builder, join, leftTag, rightTag := newLeftJoinTopNTestBuilder(t)
			join.OnList = []*planpb.Expr{leftJoinTopNTestEquality(t, leftTag, rightTag)}
			if kind != "equijoin-only" {
				tag := leftTag
				if kind == "right-comparison" {
					tag = rightTag
				}
				predicate := bindLeftJoinTopNTestExpr(t, ">",
					leftJoinTopNTestColumn(tag), MakePlan2Int64ConstExprWithType(0))
				require.True(t, isTruncationSafePredicateExpr(predicate))
				join.OnList = append(join.OnList, predicate)
			}

			builder.pushdownTopThroughLeftJoin(3)

			require.Len(t, builder.qry.Nodes, 5)
			require.Equal(t, []int32{4, 1}, join.Children)
			pushed := builder.qry.Nodes[4]
			require.Equal(t, []int32{0}, pushed.Children)
			require.Nil(t, pushed.Offset)
			require.Equal(t, uint64(2), pushed.Limit.GetLit().GetU64Val(),
				"the pushed candidate must include the outer OFFSET")
			require.Equal(t, uint64(1), builder.qry.Nodes[3].Limit.GetLit().GetU64Val())
			require.Equal(t, uint64(1), builder.qry.Nodes[3].Offset.GetLit().GetU64Val())
		})
	}
}

func TestLeftJoinTopNRejectsVolatilePagination(t *testing.T) {
	for _, kind := range []string{"limit", "nested-limit", "offset"} {
		t.Run(kind, func(t *testing.T) {
			builder, join, leftTag, rightTag := newLeftJoinTopNTestBuilder(t)
			join.OnList = []*planpb.Expr{leftJoinTopNTestEquality(t, leftTag, rightTag)}
			sort := builder.qry.Nodes[3]
			nextval := bindLeftJoinTopNTestExpr(t, "nextval",
				MakePlan2StringConstExprWithType("left_join_topn_seq"),
				MakePlan2StringConstExprWithType("test"),
			)
			require.True(t, ContainsVolatileFunction(nextval))
			switch kind {
			case "limit":
				sort.Limit = nextval
				sort.Offset = nil
			case "nested-limit":
				sort.Limit = bindLeftJoinTopNTestExpr(t, "isnull", nextval)
				sort.Offset = nil
			case "offset":
				sort.Offset = nextval
			}

			builder.pushdownTopThroughLeftJoin(3)

			require.Equal(t, []int32{0, 1}, join.Children,
				"volatile pagination must have one execution owner above the LEFT JOIN")
			require.Len(t, builder.qry.Nodes, 4)
		})
	}
}
