// Copyright 2022 Matrix Origin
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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func TestSetParentRejectsJoinGraphCycle(t *testing.T) {
	vertices := makeJoinVertices(3)
	setParent(0, 1, vertices)
	setParent(1, 2, vertices)

	setParent(2, 0, vertices)

	require.Equal(t, int32(-1), vertices[2].parent)
	require.False(t, vertices[0].children[2])
	require.True(t, findParent(0, 2, vertices))
	require.False(t, findParent(2, 0, vertices))
}

func TestJoinGraphWalksTerminateOnExistingCycle(t *testing.T) {
	vertices := makeJoinVertices(3)
	vertices[0].parent = 1
	vertices[1].parent = 2
	vertices[2].parent = 1
	vertices[1].children[2] = true
	vertices[2].children[1] = true

	require.False(t, findParent(0, 0, vertices))
	require.False(t, findSelectivityInChildren(1, vertices))
}

func TestJoinGraphWalksIgnoreInvalidVertexIDs(t *testing.T) {
	vertices := makeJoinVertices(2)
	vertices[0].parent = 3
	vertices[0].children[3] = true

	require.False(t, findParent(0, 1, vertices))
	require.False(t, findSelectivityInChildren(0, vertices))
}

func TestJoinSideIncludesListReferences(t *testing.T) {
	col := func(tag int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag}}}
	}
	list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		col(2), col(3),
	}}}}
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{col(1), list}}}}
	left, right := map[int32]bool{1: true}, map[int32]bool{2: true}

	require.Equal(t, int8(JoinSideBoth), getJoinSide(expr, left, right, 0))
	require.Equal(t, int8(JoinSideBoth|JoinSideOuter), getJoinSideWithOuterScope(expr, left, right, 0))
	require.ElementsMatch(t, []int32{1, 2, 3}, GetBindings(expr))

	list.GetList().List = append(list.GetList().List, &plan.Expr{
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 4, Depth: 1}},
	})
	require.Equal(t, int8(JoinSideBoth|JoinSideCorrelated), getJoinSide(expr, left, right, 0))

	// A nested query has its own scope; its child must not be mistaken for an
	// ordinary left-side reference and pushed below the join.
	subquery := &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{Child: col(1)}}}
	for _, opaque := range []*plan.Expr{
		subquery,
		{Expr: &plan.Expr_W{W: &plan.WindowSpec{WindowFunc: col(1)}}},
		{Expr: &plan.Expr_Raw{Raw: &plan.RawColRef{}}},
		{Expr: &plan.Expr_F{}},
		nil,
	} {
		require.Equal(t, int8(JoinSideBoth|JoinSideOuter), getJoinSide(opaque, left, right, 0))
	}
}

func TestBatchPairFilterEligibility(t *testing.T) {
	for _, tc := range []struct {
		filter string
		batch  bool
	}{
		{"cast(nextval('s') as signed) < 0", true},
		{"cast(nextval('s') as signed) % 2 = 1", true},
		{"rand() < 0.5e0", true},
		{"case when l.o_orderkey=r.o_orderkey then rand() < 0.5e0 else false end", false},
		{"nextval('s') <> r.o_comment", true},
		{"cast(nextval(l.o_comment) as signed) > 0", true},
		{"cast(nextval(l.o_comment) as signed) > cast(r.o_comment as signed)", false},
		{"cast(nextval('s') as signed) = l.o_orderkey", true},
		{"cast(nextval('s') as signed) > r.o_orderkey", true},
		{"cast(nextval('s') as signed) > cast(r.o_orderkey as tinyint)", false},
		{"nextval('s') = nextval('s')", false},
		{"nextval('s') = currval('s')", false},
		{"cast(concat('bad', nextval('s')) as signed) < 0", false},
	} {
		t.Run(tc.filter, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false), t,
				"select count(r.o_orderkey) from tpch.orders l left join tpch.orders r "+
					"on l.o_orderkey=r.o_orderkey and "+tc.filter)
			require.NoError(t, err)
			q := p.GetQuery()
			var filters []*plan.Expr
			for id := range cteReachablePlanNodes(q) {
				for _, cond := range q.Nodes[id].OnList {
					if HashJoinKeySide(cond) < 0 {
						filters = append(filters, cond)
					}
				}
			}
			require.Len(t, filters, 1)
			_, ok := BatchPairFilterColumns(filters[0], false)
			require.Equal(t, tc.batch, ok)
			// SINGLE can stop early. Never prefetch a generator, even
			// inside a CASE that references both inputs.
			_, ok = BatchPairFilterColumns(filters[0], true)
			require.False(t, ok)
		})
	}
}

func TestHasColExprRejectsMixedInputs(t *testing.T) {
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: pos}}}
	}
	call := func(args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: args}}}
	}
	list := func(args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: args}}}
	}
	literal := makePlan2Int64ConstExprWithType(1)
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want int32
	}{
		{"same input", call(col(0), literal, col(0)), 0},
		{"both inputs", call(col(0), col(1)), -1},
		{"both inputs reversed", call(col(1), col(0)), -1},
		{"nested mixed input", call(call(col(0), col(1)), col(0)), -1},
		{"list mixed input", call(col(0), list(literal, col(1))), -1},
		{"opaque input", call(col(0), &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}}), -1},
		{"constant", call(literal), -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, HasColExpr(tc.expr, -1))
		})
	}
	require.EqualValues(t, -1, HasColExpr(call(col(1)), 0))
	require.EqualValues(t, 0, HasColExpr(call(literal), 0))

	equal := func(left, right *plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.EQUAL, 0)},
			Args: []*plan.Expr{left, right},
		}}}
	}
	require.False(t, IsEquiJoin2([]*plan.Expr{equal(call(col(0), col(1)), col(1))}))
	require.True(t, IsEquiJoin2([]*plan.Expr{equal(col(0), col(1))}))
}

func makeJoinVertices(n int) []*joinVertex {
	vertices := make([]*joinVertex, n)
	for i := range vertices {
		vertices[i] = &joinVertex{
			node: &plan.Node{
				Stats: &plan.Stats{
					Selectivity: 1,
					Outcnt:      1,
				},
			},
			children: make(map[int32]bool),
			parent:   -1,
		}
	}
	return vertices
}
