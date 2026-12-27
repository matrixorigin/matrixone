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

var unobservedLeftJoinIntType = planpb.Type{Id: int32(types.T_int64), NotNullable: true}

func unobservedLeftJoinBind(t *testing.T, name string, args ...*planpb.Expr) *planpb.Expr {
	t.Helper()
	expr, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
	require.NoError(t, err)
	return expr
}

func unobservedLeftJoinCol(tag int32) *planpb.Expr {
	return GetColExpr(unobservedLeftJoinIntType, tag, 0)
}

func unobservedLeftJoinRand(t *testing.T) *planpb.Expr {
	random := unobservedLeftJoinBind(t, "rand")
	require.True(t, ContainsVolatileFunction(random))
	return random
}

// unobservedLeftJoinPlan builds
//
//	3 AGG(GroupBy [t.c0]) -> 2 LEFT JOIN(ON t.c0 = r.c0) -> {0 SCAN t(tag 1), 1 SCAN r(tag 2)}
//
// without any HashOnPK proof.
func unobservedLeftJoinPlan(t *testing.T) *QueryBuilder {
	return &QueryBuilder{qry: &planpb.Query{StmtType: planpb.Query_SELECT, Nodes: []*planpb.Node{
		{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{1}},
		{NodeId: 1, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{2}},
		{
			NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{0, 1},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1), unobservedLeftJoinCol(2))},
		},
		{
			NodeId: 3, NodeType: planpb.Node_AGG, Children: []int32{2}, BindingTags: []int32{3, 4},
			GroupBy: []*planpb.Expr{unobservedLeftJoinCol(1)},
		},
	}}}
}

// insertAboveJoin places node between the Aggregate (3) and the join (2).
func insertAboveJoin(builder *QueryBuilder, node *planpb.Node) {
	node.NodeId = int32(len(builder.qry.Nodes))
	node.Children = []int32{2}
	builder.qry.Nodes = append(builder.qry.Nodes, node)
	builder.qry.Nodes[3].Children[0] = node.NodeId
}

// unobservedLeftJoinNestRight replaces the right input of the LEFT JOIN (2)
// by a joinType join of r (1) and a new scan s (tag 5).
func unobservedLeftJoinNestRight(t *testing.T, builder *QueryBuilder, joinType planpb.Node_JoinType) {
	scan := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: scan, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}},
		&planpb.Node{
			NodeId: scan + 1, NodeType: planpb.Node_JOIN, JoinType: joinType, Children: []int32{1, scan},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(2), unobservedLeftJoinCol(5))},
		})
	builder.qry.Nodes[2].Children[1] = scan + 1
}

func unobservedLeftJoinMod(t *testing.T, dividend, divisor *planpb.Expr) *planpb.Expr {
	return unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1), unobservedLeftJoinBind(t, "%", dividend, divisor))
}

func TestUnobservedLeftJoinRemoval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, builder *QueryBuilder)
		keep   bool
	}{
		{name: "distinct"},
		{name: "scalar min max", mutate: func(t *testing.T, b *QueryBuilder) {
			agg := b.qry.Nodes[3]
			agg.GroupBy = nil
			agg.AggList = []*planpb.Expr{
				unobservedLeftJoinBind(t, "min", unobservedLeftJoinCol(1)),
				unobservedLeftJoinBind(t, "max", unobservedLeftJoinCol(1)),
			}
		}},
		{name: "count", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].AggList = []*planpb.Expr{unobservedLeftJoinBind(t, "count", unobservedLeftJoinCol(1))}
		}},
		{name: "aggregate config", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			min := unobservedLeftJoinBind(t, "min", unobservedLeftJoinCol(1))
			min.GetF().AggConfig = &planpb.AggregateConfig{}
			b.qry.Nodes[3].AggList = []*planpb.Expr{min}
		}},
		{name: "volatile aggregate argument", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].AggList = []*planpb.Expr{unobservedLeftJoinBind(t, "max", unobservedLeftJoinRand(t))}
		}},
		{name: "non function aggregate", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].AggList = []*planpb.Expr{unobservedLeftJoinCol(1)}
		}},
		{name: "aggregate limit", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].Limit = makePlan2Int64ConstExprWithType(1)
		}},
		{name: "rollup", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].GroupingFlag = []bool{true}
		}},
		{name: "volatile group key", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].GroupBy = append(b.qry.Nodes[3].GroupBy, unobservedLeftJoinRand(t))
		}},
		{name: "non select", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.StmtType = planpb.Query_INSERT
		}},
		{name: "for update", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.isForUpdate = true
		}},
		{name: "removal hint", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.optimizerHints = &OptimizerHints{removeEffectLessLeftJoins: 1}
		}},
		{name: "stable project and filter", mutate: func(t *testing.T, b *QueryBuilder) {
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{unobservedLeftJoinCol(1)}})
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{
				unobservedLeftJoinBind(t, ">", unobservedLeftJoinCol(1), makePlan2Int64ConstExprWithType(0)),
			}})
		}},
		{name: "fallible filter", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_FILTER, FilterList: []*planpb.Expr{
				unobservedLeftJoinMod(t, unobservedLeftJoinCol(1), makePlan2Int64ConstExprWithType(0)),
			}})
		}},
		{name: "fallible project", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{
				unobservedLeftJoinBind(t, "%", unobservedLeftJoinCol(1), makePlan2Int64ConstExprWithType(0)),
			}})
		}},
		{name: "volatile project", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{
				unobservedLeftJoinCol(1), unobservedLeftJoinRand(t),
			}})
		}},
		{name: "project limit", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{unobservedLeftJoinCol(1)},
				Limit: makePlan2Int64ConstExprWithType(1)})
		}},
		{name: "sort on path", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			insertAboveJoin(b, &planpb.Node{NodeType: planpb.Node_SORT})
		}},
		{name: "right column referenced", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[3].GroupBy = append(b.qry.Nodes[3].GroupBy, unobservedLeftJoinCol(2))
		}},
		{name: "volatile on", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = append(b.qry.Nodes[2].OnList,
				unobservedLeftJoinBind(t, ">", unobservedLeftJoinRand(t), makePlan2Float64ConstExprWithType(0.5)))
		}},
		{name: "on mod by literal", mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{
				unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(257)),
			}
		}},
		{name: "on mod conjunction", mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinBind(t, "and",
				unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(257)),
				unobservedLeftJoinBind(t, "<", unobservedLeftJoinCol(1),
					unobservedLeftJoinBind(t, "%", unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(-7))),
			)}
		}},
		{name: "on mod by zero", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{
				unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(0)),
			}
		}},
		{name: "on mod by minus one", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{
				unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(-1)),
			}
		}},
		{name: "on mod by column", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{
				unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), unobservedLeftJoinCol(1)),
			}
		}},
		{name: "on mod by prepared literal", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			divisor := makePlan2Int64ConstExprWithType(257)
			divisor.GetLit().Src = unobservedLeftJoinCol(1)
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), divisor)}
		}},
		{name: "on mod by marked literal", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			divisor := makePlan2Int64ConstExprWithType(257)
			divisor.AuxId = -1
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), divisor)}
		}},
		{name: "on mod of failing dividend", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinMod(t,
				unobservedLeftJoinBind(t, "abs", unobservedLeftJoinCol(2)), makePlan2Int64ConstExprWithType(257))}
		}},
		{name: "on division", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1),
				unobservedLeftJoinBind(t, "div", unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(257)))}
		}},
		{name: "on non boolean", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinCol(2)}
		}},
		{name: "on or of mod", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			mod := unobservedLeftJoinMod(t, unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(257))
			b.qry.Nodes[2].OnList = []*planpb.Expr{unobservedLeftJoinBind(t, "or", mod, mod)}
		}},
		{name: "right subtree non total filter", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[1].FilterList = []*planpb.Expr{unobservedLeftJoinBind(t, ">",
				unobservedLeftJoinBind(t, "abs", unobservedLeftJoinCol(2)), makePlan2Int64ConstExprWithType(0))}
		}},
		{name: "right subtree total filter", mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[1].FilterList = []*planpb.Expr{
				unobservedLeftJoinBind(t, ">", unobservedLeftJoinCol(2), makePlan2Int64ConstExprWithType(0))}
		}},
		{name: "right subtree single join", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			unobservedLeftJoinNestRight(t, b, planpb.Node_SINGLE)
		}},
		{name: "right subtree inner join", mutate: func(t *testing.T, b *QueryBuilder) {
			unobservedLeftJoinNestRight(t, b, planpb.Node_INNER)
		}},
		{name: "join filter", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].FilterList = []*planpb.Expr{
				unobservedLeftJoinBind(t, ">", unobservedLeftJoinCol(1), makePlan2Int64ConstExprWithType(0))}
		}},
		{name: "join non total projection", keep: true, mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].ProjectList = []*planpb.Expr{unobservedLeftJoinBind(t, "abs", unobservedLeftJoinCol(1))}
		}},
		{name: "join total projection", mutate: func(t *testing.T, b *QueryBuilder) {
			b.qry.Nodes[2].ProjectList = []*planpb.Expr{unobservedLeftJoinCol(1)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := unobservedLeftJoinPlan(t)
			if tc.mutate != nil {
				tc.mutate(t, builder)
			}
			tagCnt := make(map[int32]int)
			require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, tagCnt))
			for tag, cnt := range tagCnt {
				require.Zero(t, cnt, "tag %d", tag)
			}
			want := int32(0)
			if tc.keep {
				want = 2
			}
			var below *planpb.Node
			for id := builder.qry.Nodes[3].Children[0]; ; id = builder.qry.Nodes[id].Children[0] {
				below = builder.qry.Nodes[id]
				if below.NodeType != planpb.Node_PROJECT && below.NodeType != planpb.Node_FILTER &&
					below.NodeType != planpb.Node_SORT {
					break
				}
			}
			require.Equal(t, want, below.NodeId)
		})
	}
}

func TestUnobservedLeftJoinNested(t *testing.T) {
	// (t LEFT JOIN r1) LEFT JOIN r2 below DISTINCT t.c0: both joins go.
	builder := unobservedLeftJoinPlan(t)
	nodes := builder.qry.Nodes
	builder.qry.Nodes = append(nodes,
		&planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}},
		&planpb.Node{
			NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{2, 4},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1), unobservedLeftJoinCol(5))},
		},
	)
	builder.qry.Nodes[3].Children[0] = 5
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
	require.Equal(t, int32(0), builder.qry.Nodes[3].Children[0])

	// Observing r2 keeps the outer join but the inner one still goes.
	builder = unobservedLeftJoinPlan(t)
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}},
		&planpb.Node{
			NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{2, 4},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1), unobservedLeftJoinCol(5))},
		},
	)
	builder.qry.Nodes[3].Children[0] = 5
	builder.qry.Nodes[3].GroupBy = append(builder.qry.Nodes[3].GroupBy, unobservedLeftJoinCol(5))
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
	require.Equal(t, int32(5), builder.qry.Nodes[3].Children[0])
	require.Equal(t, []int32{0, 4}, builder.qry.Nodes[5].Children)
}

func TestUnobservedLeftJoinContextDoesNotLeak(t *testing.T) {
	// The nullable input of a kept LEFT JOIN decides which rows exist, so its
	// own LEFT JOIN needs a cardinality proof.
	builder := unobservedLeftJoinPlan(t)
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}},
		&planpb.Node{
			NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{4, 2},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(5), unobservedLeftJoinCol(1))},
		},
	)
	builder.qry.Nodes[3].Children[0] = 5
	builder.qry.Nodes[3].GroupBy = []*planpb.Expr{unobservedLeftJoinCol(5), unobservedLeftJoinCol(1)}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
	require.Equal(t, []int32{4, 2}, builder.qry.Nodes[5].Children)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children)

	// Inner joins and volatile LEFT JOINs on the path also clear the context.
	for _, mutate := range []func(*planpb.Node){
		func(join *planpb.Node) { join.JoinType = planpb.Node_INNER },
		func(join *planpb.Node) {
			join.OnList = append(join.OnList, unobservedLeftJoinBind(t, ">", unobservedLeftJoinRand(t), makePlan2Float64ConstExprWithType(0.5)))
		},
	} {
		builder = unobservedLeftJoinPlan(t)
		builder.qry.Nodes = append(builder.qry.Nodes,
			&planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}},
			&planpb.Node{
				NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{2, 4},
				OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1), unobservedLeftJoinCol(5))},
			},
		)
		mutate(builder.qry.Nodes[5])
		builder.qry.Nodes[3].Children[0] = 5
		builder.qry.Nodes[3].GroupBy = append(builder.qry.Nodes[3].GroupBy, unobservedLeftJoinCol(5))
		require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
		require.Equal(t, []int32{2, 4}, builder.qry.Nodes[5].Children)
	}
}

func TestUnobservedLeftJoinRequiresExclusiveOwnership(t *testing.T) {
	// Step 0: AGG(GroupBy t.c0) -> PROJECT 4 -> LEFT JOIN 2; Step 1 counts the
	// rows of the same PROJECT, so the join fan-out stays observable.
	builder := unobservedLeftJoinPlan(t)
	insertAboveJoin(builder, &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{unobservedLeftJoinCol(1)}})
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeId: 5, NodeType: planpb.Node_AGG, Children: []int32{4}, BindingTags: []int32{6, 7},
		AggList: []*planpb.Expr{unobservedLeftJoinBind(t, "count", unobservedLeftJoinCol(1))},
	})
	builder.qry.Steps = []int32{3, 5}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoinsInStep(3, make(map[int32]int), 0))
	require.Equal(t, []int32{2}, builder.qry.Nodes[4].Children)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children)

	// A kept LEFT JOIN 5 shared with a COUNT consumer: its removable left
	// input, LEFT JOIN 2, must stay because the COUNT sees its fan-out.
	builder = unobservedLeftJoinPlan(t)
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}},
		&planpb.Node{
			NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{2, 4},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(1), unobservedLeftJoinCol(5))},
		},
		&planpb.Node{NodeId: 6, NodeType: planpb.Node_AGG, Children: []int32{5}, BindingTags: []int32{8, 9},
			AggList: []*planpb.Expr{unobservedLeftJoinBind(t, "count", unobservedLeftJoinCol(5))}},
	)
	builder.qry.Nodes[3].Children[0] = 5
	builder.qry.Nodes[3].GroupBy = append(builder.qry.Nodes[3].GroupBy, unobservedLeftJoinCol(5))
	builder.qry.Steps = []int32{3, 6}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
	require.Equal(t, []int32{2, 4}, builder.qry.Nodes[5].Children)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children)

	// The same join below a second parent in one step is shared as well.
	builder = unobservedLeftJoinPlan(t)
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeId: 4, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{3, 2},
	})
	builder.qry.Steps = []int32{4}
	builder.removeEffectlessLeftJoinsInStep(4, make(map[int32]int), 0)
	require.Equal(t, []int32{2}, builder.qry.Nodes[3].Children)
}

// unobservedLeftJoinHashOnPK appends a HashOnPK LEFT JOIN {left, new scan}
// with an unobserved right side and returns its id.
func unobservedLeftJoinHashOnPK(t *testing.T, builder *QueryBuilder, left, leftTag, rightTag int32) int32 {
	scan := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: scan, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{rightTag}},
		&planpb.Node{
			NodeId: scan + 1, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{left, scan},
			OnList: []*planpb.Expr{unobservedLeftJoinBind(t, "=", unobservedLeftJoinCol(leftTag), unobservedLeftJoinCol(rightTag))},
			Stats:  &planpb.Stats{HashmapStats: &planpb.HashMapStats{HashOnPK: true}},
		},
	)
	return scan + 1
}

func TestUnobservedLeftJoinOwnershipAfterRewire(t *testing.T) {
	// Step 0: 7 INNER JOIN{3, 3}; 3 AGG -> 6 HashOnPK LEFT JOIN{4, 5};
	// 4 PROJECT -> 2 LEFT JOIN. Step 1: 8 AGG(count) -> 6.
	// The first visit of AGG 3 removes join 6, so PROJECT 4 is read by both
	// AGG 3 and join 6 (step 1). The second visit of AGG 3 must not treat
	// PROJECT 4 as exclusively owned, or step 1's COUNT loses join 2's fan-out.
	builder := unobservedLeftJoinPlan(t)
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeId: 4, NodeType: planpb.Node_PROJECT, Children: []int32{2},
		ProjectList: []*planpb.Expr{unobservedLeftJoinCol(1)},
	})
	require.Equal(t, int32(6), unobservedLeftJoinHashOnPK(t, builder, 4, 1, 6))
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: 7, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{3, 3}},
		&planpb.Node{NodeId: 8, NodeType: planpb.Node_AGG, Children: []int32{6}, BindingTags: []int32{8, 9},
			AggList: []*planpb.Expr{unobservedLeftJoinBind(t, "count", unobservedLeftJoinCol(1))}},
	)
	builder.qry.Nodes[3].Children[0] = 6
	builder.qry.Steps = []int32{7, 8}
	builder.removeEffectlessLeftJoinsInStep(7, make(map[int32]int), 0)
	require.Equal(t, []int32{4}, builder.qry.Nodes[3].Children, "HashOnPK join 6 removed under AGG 3")
	require.Equal(t, []int32{4, 5}, builder.qry.Nodes[6].Children, "join 6 still read by step 1")
	require.Equal(t, []int32{2}, builder.qry.Nodes[4].Children, "PROJECT 4 is shared; join 2 must stay")
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[2].Children)

	// Control: 6 INNER JOIN{8, 3}; 8 AGG -> 5 HashOnPK LEFT JOIN{7 SCAN, 4}.
	// AGG 8 builds the counts and join 5 is removed first; the exclusively
	// owned chain AGG 3 -> LEFT JOIN 2 visited afterwards is still removed.
	builder = unobservedLeftJoinPlan(t)
	require.Equal(t, int32(5), unobservedLeftJoinHashOnPK(t, builder, 7, 10, 5))
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: 6, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{8, 3}},
		&planpb.Node{NodeId: 7, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{10}},
		&planpb.Node{NodeId: 8, NodeType: planpb.Node_AGG, Children: []int32{5}, BindingTags: []int32{12, 13},
			GroupBy: []*planpb.Expr{unobservedLeftJoinCol(10)}},
	)
	builder.qry.Steps = []int32{6}
	require.Equal(t, int32(6), builder.removeEffectlessLeftJoinsInStep(6, make(map[int32]int), 0))
	require.Equal(t, []int32{7}, builder.qry.Nodes[8].Children, "HashOnPK join 5 removed first")
	require.Equal(t, []int32{0}, builder.qry.Nodes[3].Children, "owned join 2 removed afterwards")
}

func TestLeftJoinOwnershipRewired(t *testing.T) {
	builder := unobservedLeftJoinPlan(t)
	ownership := builder.newLeftJoinOwnership(3, -1)
	// Before the counts exist a rewire is a no-op; they are built from the
	// current tree later.
	ownership.rewired(0)
	require.Nil(t, ownership.uses)
	require.True(t, ownership.singleConsumer(0))
	ownership.rewired(0)
	require.Equal(t, 2, ownership.uses[0])
	require.False(t, ownership.singleConsumer(0))
}

func TestUnobservedLeftJoinStepRoots(t *testing.T) {
	// A stale Steps entry is replaced by the current root of that step.
	builder := unobservedLeftJoinPlan(t)
	builder.qry.Steps = []int32{2}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoinsInStep(3, make(map[int32]int), 0))
	require.Equal(t, []int32{0}, builder.qry.Nodes[3].Children)

	// Without a step index the unknown root is added, so the stale entry
	// still counts as a consumer and the join stays.
	builder = unobservedLeftJoinPlan(t)
	builder.qry.Steps = []int32{2}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
	require.Equal(t, []int32{2}, builder.qry.Nodes[3].Children)

	// An exclusively owned chain in a multi-step query is still rewritten.
	builder = unobservedLeftJoinPlan(t)
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{NodeId: 4, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{5}})
	builder.qry.Steps = []int32{4, 3}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoinsInStep(3, make(map[int32]int), 1))
	require.Equal(t, []int32{0}, builder.qry.Nodes[3].Children)

	builder = unobservedLeftJoinPlan(t)
	builder.qry.Steps = []int32{3}
	require.Equal(t, int32(3), builder.removeEffectlessLeftJoins(3, make(map[int32]int)))
	require.Equal(t, []int32{0}, builder.qry.Nodes[3].Children)
}

func TestUnobservedLeftJoinSQL(t *testing.T) {
	for _, tc := range []struct {
		name, sql, hint         string
		keepJoin, singleInRight bool
	}{
		{name: "distinct", sql: "select distinct c_nationkey from customer left join orders on o_custkey = c_custkey"},
		{name: "distinct mod", sql: "select distinct c_nationkey from customer left join orders on o_orderkey % 257 = c_custkey"},
		{name: "outer min max", sql: "select count(*), min(d), max(d) from (select distinct c_nationkey d from customer " +
			"left join orders on o_orderkey % 257 = c_custkey) q"},
		{name: "derived filter and projection", sql: "select count(*), min(x), max(x) from (select distinct q.d + 1 x from " +
			"(select c_nationkey d from customer left join orders on o_orderkey % 257 = c_custkey) q where q.d > 0) p"},
		{name: "nested", sql: "select distinct c_nationkey from (customer left join orders on o_orderkey % 257 = c_custkey) " +
			"left join nation on n_nationkey % 13 = c_custkey"},
		{name: "warning in distinct key", keepJoin: true,
			sql: "select distinct cast(c_name as signed) from customer left join orders on o_custkey = c_custkey"},
		{name: "warning in aggregate argument", keepJoin: true,
			sql: "select max(cast(c_name as signed)) from customer left join orders on o_custkey = c_custkey"},
		{name: "external call", keepJoin: true,
			sql: "select distinct llm_chat('echo', '', '', '', c_name) from customer left join orders on o_custkey = c_custkey"},
		{name: "count consumer", keepJoin: true,
			sql: "select c_nationkey, count(*) from customer left join orders on o_custkey = c_custkey group by c_nationkey"},
		{name: "right column observed", keepJoin: true,
			sql: "select distinct c_nationkey, o_orderkey from customer left join orders on o_custkey = c_custkey"},
		// The LIMIT is pushed onto the DISTINCT Aggregate, which then counts
		// rows and no longer starts a duplicate-insensitive context.
		{name: "distinct limit", keepJoin: true,
			sql: "select distinct c_nationkey from customer left join orders on o_custkey = c_custkey limit 3"},
		{name: "removal hint", keepJoin: true, hint: "removeEffectLessLeftJoins=1",
			sql: "select distinct c_nationkey from customer left join orders on o_custkey = c_custkey"},
		// The correlated scalar subquery becomes a SINGLE join, which fails
		// when an outer row has more than one match. Removing the right input
		// would suppress that error.
		{name: "scalar subquery in right input", keepJoin: true, singleInRight: true,
			sql: "select distinct c_custkey from customer left join (select (select o_orderkey from orders " +
				"where o_custkey = n_nationkey) x from nation) d on d.x = c_custkey"},
		{name: "inner join right input",
			sql: "select distinct c_custkey from customer left join (select o_orderkey x from nation " +
				"join orders on o_custkey = n_nationkey) d on d.x = c_custkey"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			if tc.hint != "" {
				setPlanTestGlobalVariable(t, mock.CurrentContext().GetProcess().GetService(), "optimizer_hints", tc.hint)
			}
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.keepJoin, reachablePlanHasNodeType(p.GetQuery(), planpb.Node_JOIN))
			if tc.singleInRight {
				query := p.GetQuery()
				join := firstReachableNode(query, planpb.Node_JOIN)
				require.Equal(t, planpb.Node_LEFT, join.JoinType)
				right := &planpb.Query{Nodes: query.Nodes, Steps: []int32{join.Children[1]}}
				require.True(t, reachablePlanHasJoinType(right, planpb.Node_SINGLE),
					"the right input must hold the SINGLE join this case pins")
			}
		})
	}
}
