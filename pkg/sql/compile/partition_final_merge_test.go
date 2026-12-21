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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func finalMergeTestKey(typ types.Type, pos int32, ndv float64) *plan.Expr {
	key := plan2.GetColExpr(typ.PlanType(), 0, pos)
	key.Ndv = ndv
	return key
}

func TestPartitionFinalMerge(t *testing.T) {
	count := aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountColumn, false,
		[]*plan.Expr{plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 3)}, nil)
	sketch := aggexec.MakeAggFunctionExpression(aggexec.AggIdOfApproxCountDistinct, false,
		[]*plan.Expr{plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 3)}, nil)
	for _, tc := range []struct {
		name   string
		edit   func(*Compile, *plan.Node, []*Scope)
		ncpu   int
		budget uint64
		aggs   []aggexec.AggFuncExecExpression
		route  []int32
		owners int
		states int
	}{
		{name: "tpch q16 keys", route: []int32{0, 1, 2}, owners: 8},
		{name: "partial state columns", aggs: []aggexec.AggFuncExecExpression{count}, route: []int32{0, 1, 2}, owners: 8, states: 1},
		{name: "encoded sketch state", aggs: []aggexec.AggFuncExecExpression{count, sketch}},
		{name: "owners capped by cpus", ncpu: 3, route: []int32{0, 1, 2}, owners: 3},
		{name: "max dop caps owners", edit: func(c *Compile, _ *plan.Node, _ []*Scope) {
			c.pn.GetQuery().MaxDop = 2
		}, route: []int32{0, 1, 2}, owners: 2},
		{name: "spill threshold caps owners", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.SpillMem = 3 * 128 << 20
		}, route: []int32{0, 1, 2}, owners: 3},
		{name: "small explicit spill", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.SpillMem = 256<<20 - 1
		}},
		{name: "memory budget caps owners", budget: 3*2*(128<<20) + (64 << 20), route: []int32{0, 1, 2}, owners: 3},
		{name: "ucs collation is payload", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy[1].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
		}, route: []int32{0, 2}, owners: 8},
		{name: "pad space is payload", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy[0].Typ.PadSpace = true
		}, route: []int32{1, 2}, owners: 8},
		{name: "decimal is payload", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy[2] = finalMergeTestKey(types.New(types.T_decimal64, 10, 2), 2, 50)
		}, route: []int32{0, 1}, owners: 8},
		{name: "routing keys too few for the owners", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy[0].Typ.PadSpace, n.GroupBy[1].Typ.PadSpace = true, true
			n.GroupBy[2].Ndv = 4
			n.GroupBy[1].Ndv = 1 << 20
		}},
		{name: "no routing key", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy, n.GroupingFlag = n.GroupBy[:1], nil
			n.GroupBy[0].Typ.PadSpace = true
			n.GroupBy[0].Ndv = 4 << 20
		}},
		{name: "small statistics bound", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy[1].Ndv = 2
		}},
		{name: "unknown key ndv", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupBy[2].Ndv = 0
		}},
		{name: "row estimate is not the bound", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.Stats.Outcnt = 1
		}, route: []int32{0, 1, 2}, owners: 8},
		{name: "rolled-up key", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupingFlag[1] = false
		}},
		{name: "grouping sentinel from another stage", edit: func(c *Compile, _ *plan.Node, _ []*Scope) {
			q := c.pn.GetQuery()
			q.Nodes = append(q.Nodes, &plan.Node{ExtraOptions: plan2.EncodeSortRollupOption()})
		}},
		{name: "alternate comparison key", edit: func(_ *Compile, n *plan.Node, _ []*Scope) {
			n.GroupByHashKey = []int32{0}
		}},
		{name: "tp query", edit: func(c *Compile, _ *plan.Node, _ []*Scope) {
			c.execType = plan2.ExecTypeTP
		}},
		{name: "prepared compile", edit: func(c *Compile, _ *plan.Node, _ []*Scope) {
			c.isPrepare = true
		}},
		{name: "several cns", edit: func(c *Compile, _ *plan.Node, _ []*Scope) {
			c.cnList = append(c.cnList, engine.Node{Addr: "127.0.0.1:18001", Mcpu: 8})
		}},
		{name: "two lanes stay under the bound", edit: func(_ *Compile, _ *plan.Node, ss []*Scope) {
			ss[0].NodeInfo.Mcpu, ss[1].NodeInfo.Mcpu = 1, 1
		}},
		{name: "scan partial results", edit: func(_ *Compile, _ *plan.Node, ss []*Scope) {
			ss[0].HasPartialResults = true
		}},
		{name: "input not a partial group", edit: func(_ *Compile, _ *plan.Node, ss []*Scope) {
			ss[0].RootOp = ss[0].RootOp.GetOperatorBase().GetChildren(0)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDistinctSetTestCompile(t)
			t.Cleanup(c.proc.Free)
			c.isPrepare, c.addr, c.ncpu = false, "127.0.0.1:18000", 16
			if tc.ncpu > 0 {
				c.ncpu = tc.ncpu
			}
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: c.ncpu}}
			budget := uint64(16 << 30)
			if tc.budget > 0 {
				budget = tc.budget
			}
			setOwnedSetMembershipTestBudget(t, c, budget)
			child := &plan.Node{}
			// TPC-H Q16's final aggregate: p_brand, p_type (utf8mb4_general_ci), p_size.
			n := &plan.Node{NodeType: plan.Node_AGG, Children: []int32{0},
				GroupBy: []*plan.Expr{
					finalMergeTestKey(types.NewWithCharset(types.T_char, 10, 0, types.CharsetUTF8), 0, 25),
					finalMergeTestKey(types.NewWithCharset(types.T_varchar, 25, 0, types.CharsetUTF8), 1, 150),
					finalMergeTestKey(types.T_int32.ToType(), 2, 50),
				},
				GroupingFlag: []bool{true, true, true},
				Stats:        &plan.Stats{Outcnt: 187_500, HashmapStats: &plan.HashMapStats{}},
				SpillMem:     2 << 30}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
				StmtType: plan.Query_SELECT, Nodes: []*plan.Node{child, n}}}}
			ss := newDistinctSetTestScopes(c, 2)
			for _, input := range ss {
				input.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 16}
				g := group.NewArgument()
				g.GroupBy = n.GroupBy
				input.setRootOperator(g)
			}
			if tc.edit != nil {
				tc.edit(c, n, ss)
			}

			roots := []vm.Operator{ss[0].RootOp, ss[1].RootOp}
			final := c.tryPartitionFinalMerge(n, child, ss, tc.aggs, false, int32(group.HStr), true)
			if tc.route == nil {
				require.Nil(t, final)
				for i, input := range ss {
					require.False(t, input.IsEnd, "a refusal leaves the inputs unchanged")
					require.Same(t, roots[i], input.RootOp)
					input.FreeOperator(c)
					input.release()
				}
				return
			}
			require.NotNil(t, final)
			defer func() { final.FreeOperator(c); final.release() }()

			owners := final.PreScopes
			require.Len(t, owners, tc.owners)
			for _, owner := range owners {
				mg := owner.RootOp.GetOperatorBase().GetChildren(0).(*group.MergeGroup)
				require.Equal(t, n.SpillMem/int64(tc.owners), mg.SpillMem)
				require.GreaterOrEqual(t, mg.SpillMem, int64(128<<20))
				require.Equal(t, int32(group.HStr), mg.PartialHashMode)
				require.True(t, mg.PartialKeyNullable)
				require.False(t, mg.GroupingAware)
				require.False(t, mg.EmptyGroupingSet)
				require.Len(t, owner.Proc.Reg.MergeReceivers, tc.owners)
				for _, reg := range owner.Proc.Reg.MergeReceivers {
					require.Equal(t, 1, reg.NilBatchCnt)
				}
			}
			routers := owners[0].PreScopes
			require.Len(t, routers, tc.owners)
			for _, router := range routers {
				require.True(t, router.IsEnd)
				require.Len(t, router.Proc.Reg.MergeReceivers, len(ss))
				send := router.RootOp.(*dispatch.Dispatch)
				require.Equal(t, dispatch.ShuffleToAllFunc, send.FuncId)
				require.Equal(t, plan2.ShuffleToRegIndex, send.ShuffleType)
				require.Len(t, send.LocalRegs, tc.owners)
				require.Empty(t, send.RemoteRegs)
				route := send.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
				require.Equal(t, tc.route, route.ShuffleKeyColumns)
				require.Equal(t, int32(tc.owners), route.BucketNum)
				require.True(t, route.DrainAllBuckets)
				require.True(t, route.OwnedOutput)
				require.Equal(t, len(n.GroupBy)+tc.states, route.OwnedColumnCount)
				require.Equal(t, int32(plan.ShuffleType_Hash), route.ShuffleType)
			}
			require.Equal(t, ss, routers[0].PreScopes)
			for _, input := range ss {
				require.True(t, input.IsEnd)
				feed := input.RootOp.(*dispatch.Dispatch)
				require.Equal(t, dispatch.SendToAnyLocalFunc, feed.FuncId)
				require.Len(t, feed.LocalRegs, tc.owners)
				require.IsType(t, &group.Group{}, feed.GetOperatorBase().GetChildren(0))
			}
		})
	}
}

// The owner's hash table trims CHAR's trailing spaces and compares other
// bytewise strings as they are; the route must send equal keys to one owner.
func TestFinalMergeRouteMatchesGroupEquality(t *testing.T) {
	mp := mpool.MustNewZero()
	hashOf := func(typ types.Type, value string, null bool) uint64 {
		vec := vector.NewVec(typ, mp)
		defer vec.Free(mp)
		require.NoError(t, vector.AppendBytes(vec, []byte(value), null, mp))
		hashes := make([]uint64, 1)
		keycodec.ComputeXXHash([]*vector.Vector{vec}, hashes, 0)
		return hashes[0]
	}
	char := types.NewWithCharset(types.T_char, 10, 0, types.CharsetUTF8)
	require.Equal(t, hashOf(char, "Brand#1", false), hashOf(char, "Brand#1   ", false))
	require.Equal(t, hashOf(char, "x", true), hashOf(char, "y", true))
	varchar := types.NewWithCharset(types.T_varchar, 25, 0, types.CharsetUTF8)
	require.NotEqual(t, hashOf(varchar, "a", false), hashOf(varchar, "a ", false))
	require.Equal(t, hashOf(varchar, "x", true), hashOf(varchar, "y", true))
}
