// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestFullJoinWindowOwner(t *testing.T) {
	c := newDistinctSetTestCompile(t)
	t.Cleanup(c.proc.Free)
	col := func(side, slot int32) *plan.Expr {
		return plan2.GetColExpr(types.T_int64.ToType().PlanType(), side, slot)
	}
	fn := func(name string, args ...*plan.Expr) *plan.Expr {
		e, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, name, args)
		require.NoError(t, err)
		return e
	}
	left, right, other := col(0, 2), col(1, 4), col(1, 3)
	j := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_OUTER, OnList: []*plan.Expr{fn("=", left, right)},
		ProjectList: []*plan.Expr{other, right, left}, Stats: &plan.Stats{Dop: 4, HashmapStats: &plan.HashMapStats{Shuffle: true}}}
	part := &plan.Node{OrderBy: []*plan.OrderBySpec{{Expr: col(0, 1)}}}
	p := &plan.Node{}
	a, b := col(0, 2), col(0, 1)
	for _, tc := range []struct {
		name string
		key  *plan.Expr
		ok   bool
	}{
		{"coalesced", fn("coalesce", a, b), true},
		{"swapped CASE", fn("case", fn("isnotnull", b), b, a), true},
		{"one side only", a, false},
		{"unrelated condition", fn("case", fn("isnotnull", col(0, 0)), a, b), false},
		{"other build column", fn("coalesce", a, col(0, 0)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p.ProjectList = []*plan.Expr{col(0, 0), tc.key}
			require.Equal(t, tc.ok, fullJoinOwnsWindowKey(p, j, part))
		})
	}
	s := &Scope{}
	h := &hashjoin.HashJoin{IsShuffle: true, JoinType: plan.Node_OUTER, ShuffleIdx: -1}
	s.RootOp = h
	s.setRootOperator(&projection.Projection{})
	s.NodeInfo.Mcpu = 4
	require.True(t, isWindowJoinOwner(s, 0, 1, 4))
	h.IsShuffle = false
	require.False(t, isWindowJoinOwner(s, 0, 1, 4))
	h.IsShuffle = true
	h.ShuffleIdx = 2
	s.NodeInfo.Mcpu = 1
	require.True(t, isWindowJoinOwner(s, 2, 4, 4))
	require.False(t, isWindowJoinOwner(s, 1, 4, 4))
}

func TestWindowReusesGroupBucketOwnership(t *testing.T) {
	for _, tc := range []struct {
		name              string
		edit              func(*Compile, []*plan.Node)
		eligible          bool
		mcpu              int
		lostPhysicalOwner bool
		shortLayout       bool
		distributed       bool
	}{
		{name: "same grouping key", eligible: true},
		{name: "auto shares the stage across physical lanes", eligible: true, mcpu: 4, edit: func(_ *Compile, ns []*plan.Node) {
			ns[3].SpillMem = 0
		}},
		{name: "automatic threshold resolved on each CN", eligible: true, distributed: true, edit: func(_ *Compile, ns []*plan.Node) {
			ns[3].SpillMem = 0
		}},
		{name: "complete CN buckets", eligible: true, distributed: true},
		{name: "missing one lane on every CN", eligible: true, distributed: true, shortLayout: true,
			edit: func(_ *Compile, ns []*plan.Node) { ns[1].Stats.Dop = 3 }},
		{name: "missing remote owner", eligible: true, distributed: true, lostPhysicalOwner: true},
		{name: "ordinary window retains binder tag", eligible: true, distributed: true, edit: func(_ *Compile, ns []*plan.Node) {
			ns[3].WinSpecList[0].GetW().PartitionBy[0] = plan2.GetColExpr(types.T_int64.ToType().PlanType(), 11, 0)
		}},
		{name: "parallel scope retains its owners", eligible: true, mcpu: 4},
		{name: "logical shuffle but physical owner lost", eligible: true, lostPhysicalOwner: true},
		{name: "different key", edit: func(_ *Compile, ns []*plan.Node) { ns[1].Stats.HashmapStats.ShuffleColIdx = 1 }},
		{name: "same slot with changed type", edit: func(_ *Compile, ns []*plan.Node) {
			ns[1].ProjectList[0].Typ = types.T_int32.ToType().PlanType()
		}},
		{name: "rollup key", edit: func(_ *Compile, ns []*plan.Node) { ns[1].GroupingFlag[0] = false }},
		{name: "multi CN", edit: func(c *Compile, _ []*plan.Node) { c.cnList = append(c.cnList, engine.Node{Addr: "remote"}) }},
		{name: "bounded partition", edit: func(_ *Compile, ns []*plan.Node) { ns[2].Limit = plan2.MakePlan2Uint64ConstExprWithType(1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDistinctSetTestCompile(t)
			t.Cleanup(c.proc.Free)
			c.isPrepare, c.addr, c.ncpu = false, "127.0.0.1:18000", 16
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 16}}
			col := plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 0)
			fn, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "sum", []*plan.Expr{col})
			require.NoError(t, err)
			nodes := []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_VALUE_SCAN},
				{NodeId: 1, NodeType: plan.Node_AGG, Children: []int32{0}, GroupBy: []*plan.Expr{col},
					GroupingFlag: []bool{true}, ProjectList: []*plan.Expr{plan2.GetColExpr(col.Typ, -1, 0)},
					Stats: &plan.Stats{Dop: 2, HashmapStats: &plan.HashMapStats{Shuffle: true}}},
				{NodeId: 2, NodeType: plan.Node_PARTITION, Children: []int32{1}, OrderBy: []*plan.OrderBySpec{{Expr: col}}, ProjectList: []*plan.Expr{col}},
				{NodeId: 3, NodeType: plan.Node_WINDOW, Children: []int32{2}, SpillMem: 512 << 20,
					WinSpecList: []*plan.Expr{{Expr: &plan.Expr_W{W: &plan.WindowSpec{Name: "sum", WindowFunc: fn, PartitionBy: []*plan.Expr{col}}}}}},
			}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT, Nodes: nodes, Steps: []int32{3}}}}
			if tc.distributed {
				c.cnList = append(c.cnList, engine.Node{Addr: "peer:18000", Mcpu: 16})
				c.execType = plan2.ExecTypeAP_MULTICN
			}
			if tc.edit != nil {
				tc.edit(c, nodes)
			}
			if nodes[3].SpillMem == 0 {
				setOwnedSetMembershipTestBudget(t, c, 4<<30)
			}
			part := c.windowGroupPartition(nodes[3], nodes)
			if !tc.eligible {
				require.Nil(t, part)
				return
			}
			require.NotNil(t, part)
			require.Same(t, nodes[2], part.partition)
			before := proto.Clone(c.pn)
			count := 2
			if tc.distributed {
				count = 4 // two buckets on each CN
			}
			scopes := newDistinctSetTestScopes(c, count)
			if tc.mcpu > 0 {
				scopes[0].NodeInfo.Mcpu = tc.mcpu
			}
			for i, scope := range scopes {
				scope.NodeInfo.Addr = c.addr
				if tc.distributed && !tc.lostPhysicalOwner {
					scope.NodeInfo.Addr = c.cnList[i/2].Addr
				}
				if !tc.distributed && tc.lostPhysicalOwner {
					continue
				}
				g := group.NewArgument()
				g.NeedEval = true
				scope.setRootOperator(g)
			}
			out := c.compileGroupPartitionWindow(nodes[3], part, scopes)
			t.Cleanup(func() {
				for _, scope := range out {
					scope.FreeOperator(c)
					scope.release()
				}
			})
			if tc.lostPhysicalOwner || tc.shortLayout {
				require.Len(t, out, 1)
				require.True(t, proto.Equal(before, c.pn))
				return
			}
			require.Len(t, out, count)
			var spill int64
			for _, scope := range out {
				op := scope.RootOp
				for {
					if _, ok := op.(*window.Window); ok {
						break
					}
					op = op.GetOperatorBase().GetChildren(0)
				}
				spill += op.(*window.Window).SpillThreshold * int64(scope.NodeInfo.Mcpu)
				op = op.GetOperatorBase().GetChildren(0)
				for {
					if _, ok := op.(*partition.Partition); ok {
						break
					}
					op = op.GetOperatorBase().GetChildren(0)
				}
				require.IsType(t, &partition.Partition{}, op)
			}
			if tc.distributed && nodes[3].SpillMem == 0 {
				require.Zero(t, spill)
			} else if nodes[3].SpillMem == 0 {
				require.Positive(t, spill)
				require.LessOrEqual(t, spill, int64(512<<20))
			} else {
				require.LessOrEqual(t, spill, nodes[3].SpillMem)
				require.Greater(t, spill, nodes[3].SpillMem-8)
			}
			require.True(t, proto.Equal(before, c.pn))
		})
	}
}
