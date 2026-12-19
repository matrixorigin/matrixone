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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestPartitionFinalDistinct(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(*plan.Node)
		route []int32
	}{
		{"partial layout is remapped", nil, []int32{0, 1}},
		{"general_ci payload only", func(n *plan.Node) { n.GroupBy[0].Typ.Charset = uint32(types.CharsetUTF8) }, []int32{1}},
		{"unproved collation", func(n *plan.Node) { n.GroupBy[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI) }, nil},
		{"no fixed key", func(n *plan.Node) { n.GroupBy, n.GroupingFlag = n.GroupBy[:1], n.GroupingFlag[:1] }, nil},
		{"alternate comparison key", func(n *plan.Node) { n.GroupByHashKey = []int32{0} }, nil},
		{"inactive grouping key", func(n *plan.Node) { n.GroupingFlag[1] = false }, nil},
		{"missing route cardinality", func(n *plan.Node) { n.GroupBy[1].Ndv = 0 }, nil},
		{"auto spill", func(n *plan.Node) { n.SpillMem = 0 }, []int32{0, 1}},
		{"small explicit spill", func(n *plan.Node) { n.SpillMem = 255 << 20 }, nil},
		{"small distinct state", func(n *plan.Node) { n.Stats.Outcnt = 100 }, nil},
		{"key slots alone exceed stage spill", func(n *plan.Node) {
			rowSize := types.MustTypeFromPlan(n.GroupBy[0].Typ).TypeSize() + types.MustTypeFromPlan(n.GroupBy[1].Typ).TypeSize()
			n.Stats.Outcnt = float64(n.SpillMem/int64(rowSize) + 1)
		}, nil},
		{"aggregate state not raw keys", func(n *plan.Node) { n.AggList = []*plan.Expr{plan2.MakePlan2Int64ConstExprWithType(0)} }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDistinctSetTestCompile(t)
			t.Cleanup(c.proc.Free)
			c.isPrepare, c.addr, c.ncpu = false, "127.0.0.1:18000", 8
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 8}}
			setOwnedSetMembershipTestBudget(t, c, 4<<30)
			d := plan2.GetColExpr(types.T_date.ToType().PlanType(), 0, 0)
			d.Ndv = 365
			s := plan2.GetColExpr(types.NewWithCharset(types.T_char, 20, 0, types.CharsetLegacy).PlanType(), 0, 1)
			child := &plan.Node{ProjectList: []*plan.Expr{d, s}}
			n := &plan.Node{NodeType: plan.Node_AGG, Children: []int32{0}, GroupBy: []*plan.Expr{s, d}, GroupingFlag: []bool{true, true},
				Stats: &plan.Stats{Outcnt: 8_000_000, HashmapStats: &plan.HashMapStats{}}, SpillMem: 256 << 20}
			q := &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{child, n}}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: q}}
			if tc.edit != nil {
				tc.edit(n)
			}
			ss := newDistinctSetTestScopes(c, 2)
			for _, input := range ss {
				input.NodeInfo.Addr = c.addr
				g := group.NewArgument()
				g.GroupBy = n.GroupBy
				input.setRootOperator(g)
			}
			if tc.route != nil {
				for _, provenance := range []*plan.Node{
					{GroupingFlag: []bool{false}},
					{ExtraOptions: plan2.EncodeSortRollupOption()},
				} {
					q.Nodes = append(q.Nodes, provenance)
					require.Nil(t, c.tryPartitionFinalDistinct(n, child, ss), "a grouping sentinel from another stage is not plain NULL")
					q.Nodes = q.Nodes[:len(q.Nodes)-1]
				}
			}
			final := c.tryPartitionFinalDistinct(n, child, ss)
			if tc.route == nil {
				defer func() {
					for _, input := range ss {
						input.FreeOperator(c)
						input.release()
					}
				}()
				require.Nil(t, final)
				return
			}
			require.NotNil(t, final)
			defer func() { final.FreeOperator(c); final.release() }()
			require.Len(t, final.PreScopes, 2)
			for _, owner := range final.PreScopes {
				g := owner.RootOp.GetOperatorBase().GetChildren(0).(*group.Group)
				require.True(t, g.NeedEval)
				require.Equal(t, n.SpillMem/int64(len(final.PreScopes)), g.SpillMem)
				require.Len(t, g.GroupBy, len(n.GroupBy))
				for i, k := range g.GroupBy {
					require.Equal(t, int32(i), k.GetCol().ColPos)
					require.Equal(t, n.GroupBy[i].Typ, k.Typ)
				}
			}
			feed := final.PreScopes[0].PreScopes[0]
			sh := feed.RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
			require.True(t, sh.OwnedOutput)
			require.Equal(t, tc.route, sh.ShuffleKeyColumns)
			require.Len(t, feed.PreScopes, len(ss))
			for _, input := range feed.PreScopes {
				require.False(t, input.RootOp.GetOperatorBase().GetChildren(0).(*group.Group).NeedEval)
			}
		})
	}
}
