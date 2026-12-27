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

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersectall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestCompileSetMembershipOwnership(t *testing.T) {
	const local = "127.0.0.1:6001"
	const peer = "127.0.0.2:6001"
	peerLanes := [2]int{2, 1}
	for _, tc := range []struct {
		name        string
		nodeType    plan.Node_NodeType
		opType      vm.OpType
		leftScopes  int
		rightScopes int
		canonical   bool
		shuffle     bool
	}{
		{name: "minus", nodeType: plan.Node_MINUS, opType: vm.Minus, leftScopes: 2, rightScopes: 2},
		{name: "intersect", nodeType: plan.Node_INTERSECT, opType: vm.Intersect, leftScopes: 2, rightScopes: 2},
		{name: "except_all", nodeType: plan.Node_MINUS_ALL, opType: vm.MinusAll, leftScopes: 2, rightScopes: 2, canonical: true},
		{name: "except_all_single", nodeType: plan.Node_MINUS_ALL, opType: vm.MinusAll, leftScopes: 1, rightScopes: 1},
		{name: "intersect_all", nodeType: plan.Node_INTERSECT_ALL, opType: vm.IntersectAll, leftScopes: 2, rightScopes: 2},
		{name: "unrouted_shuffle_flag", nodeType: plan.Node_MINUS, opType: vm.Minus, leftScopes: 2, rightScopes: 2, shuffle: true},
		{name: "canonical_key", nodeType: plan.Node_INTERSECT_ALL, opType: vm.IntersectAll, leftScopes: 2, rightScopes: 2, canonical: true},
		{name: "single_scope", nodeType: plan.Node_INTERSECT_ALL, opType: vm.IntersectAll, leftScopes: 1, rightScopes: 1},
		{name: "one_left_two_right", nodeType: plan.Node_MINUS, opType: vm.Minus, leftScopes: 1, rightScopes: 2},
		{name: "two_left_one_right", nodeType: plan.Node_MINUS, opType: vm.Minus, leftScopes: 2, rightScopes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tag := t.Name()
			require.JSONEq(t, "[]", mpool.ReportMemUsage(tag))
			t.Cleanup(func() {
				require.JSONEq(t, "[]", mpool.ReportMemUsage(tag), "fixture pool registration delta")
			})
			pool := mpool.MustNew(tag)
			t.Cleanup(func() { mpool.DeleteMPool(pool) })
			require.NotEqual(t, "[]", mpool.ReportMemUsage(tag))
			c := &Compile{proc: testutil.NewProcessWithMPool(t, "", pool), ncpu: system.GoMaxProcs()}
			t.Cleanup(c.proc.Free)
			c.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
			c.addr = local
			c.execType = plan2.ExecTypeAP_ONECN
			c.cnList = engine.Nodes{{Addr: local, Mcpu: 2}}
			direct := tc.leftScopes == 1 && tc.rightScopes == 1
			if !direct {
				c.execType = plan2.ExecTypeAP_MULTICN
				c.cnList = append(c.cnList, engine.Node{Addr: peer, Mcpu: 2})
			}
			newInput := func(addr string, lanes int) *Scope {
				scope := newScope(Normal)
				scope.NodeInfo = engine.Node{Addr: addr, Mcpu: lanes}
				scope.Proc = c.proc.NewNoContextChildProc(0)
				scope.RootOp = value_scan.NewArgument()
				return scope
			}
			left, right := []*Scope{newInput(local, 1)}, []*Scope{newInput(local, 1)}
			if tc.leftScopes == 2 {
				left = append(left, newInput(peer, peerLanes[0]))
			}
			if tc.rightScopes == 2 {
				right = append(right, newInput(peer, peerLanes[1]))
			}

			typ := plan.Type{Id: int32(types.T_int64)}
			if tc.canonical {
				typ = plan.Type{Id: int32(types.T_varchar), Width: 8, EnumEncoding: uint32(types.CharsetUTF8)}
			}
			visible := plan2.GetColExpr(typ, 0, 0)
			node := &plan.Node{
				NodeType:    tc.nodeType,
				ProjectList: []*plan.Expr{visible},
				Stats:       &plan.Stats{Dop: 2, HashmapStats: &plan.HashMapStats{Shuffle: tc.shuffle}},
			}
			scopes, err := c.compileMinusAndIntersect(node, left, right, tc.nodeType)
			t.Cleanup(func() {
				if len(scopes) == 0 {
					scopes = append(left, right...)
				}
				for _, scope := range scopes {
					scope.FreeOperator(c)
					scope.release()
				}
			})
			require.NoError(t, err)
			require.Len(t, scopes, 1, "both complete operands must have one set owner")
			require.Equal(t, tc.shuffle, node.Stats.HashmapStats.Shuffle)
			owner := scopes[0]
			require.Equal(t, local, owner.NodeInfo.Addr)
			require.Equal(t, 1, owner.NodeInfo.Mcpu)
			require.Len(t, owner.Proc.Reg.MergeReceivers, 2)
			require.NotSame(t, owner.Proc.Reg.MergeReceivers[0], owner.Proc.Reg.MergeReceivers[1])
			require.Len(t, owner.PreScopes, 2)
			require.False(t, c.anal.isFirst)
			require.True(t, c.hasMergeOp)

			op := owner.RootOp
			if tc.canonical {
				trim, ok := op.(*projection.Projection)
				require.True(t, ok)
				require.Equal(t, []*plan.Expr{visible}, trim.ProjectList)
				op = trim.GetChildren(0)
				membership, ok := op.(*intersectall.IntersectAll)
				require.True(t, ok)
				require.Equal(t, []int32{1}, membership.HashKey)
			}
			require.Equal(t, tc.opType, op.OpType())
			require.Len(t, op.GetOperatorBase().Children, 2)
			for i, inputs := range [][]*Scope{left, right} {
				partial, ok := op.GetOperatorBase().GetChildren(i).(*merge.Merge)
				require.True(t, ok)
				require.True(t, partial.Partial)
				require.Equal(t, int32(i), partial.StartIDX)
				require.Equal(t, int32(i+1), partial.EndIDX)

				feeder := owner.PreScopes[i]
				receiver := owner.Proc.Reg.MergeReceivers[i]
				if direct {
					require.Same(t, inputs[0], feeder)
					conn, ok := feeder.RootOp.(*connector.Connector)
					require.True(t, ok)
					require.Same(t, receiver, conn.Reg)
					require.Equal(t, c.anal.curNodeIdx, conn.GetIdx())
					require.False(t, conn.GetIsFirst())
					require.Zero(t, receiver.NilBatchCnt, "zero defaults to one End")
					continue
				}

				require.True(t, feeder.IsEnd)
				gather, ok := feeder.RootOp.(*dispatch.Dispatch)
				require.True(t, ok)
				require.EqualValues(t, dispatch.SendToAllLocalFunc, gather.FuncId)
				require.Empty(t, gather.RemoteRegs)
				require.Len(t, gather.LocalRegs, 1)
				require.Same(t, receiver, gather.LocalRegs[0])
				require.Equal(t, 1, receiver.NilBatchCnt)
				require.Equal(t, c.anal.curNodeIdx, gather.GetIdx())
				require.False(t, gather.GetIsFirst())
				require.Len(t, gather.Children, 1)
				require.Equal(t, vm.Merge, gather.GetChildren(0).OpType())
				require.Len(t, feeder.Proc.Reg.MergeReceivers, len(inputs))
				require.Len(t, feeder.PreScopes, len(inputs))
				for j, input := range inputs {
					require.Same(t, input, feeder.PreScopes[j])
					if j == 1 {
						require.Equal(t, peerLanes[i], input.NodeInfo.Mcpu, "the peer scan keeps its lanes")
					}
					conn, ok := input.RootOp.(*connector.Connector)
					require.True(t, ok)
					require.Same(t, feeder.Proc.Reg.MergeReceivers[j], conn.Reg)
					source := conn.GetChildren(0)
					if tc.canonical {
						keys, ok := source.(*projection.Projection)
						require.True(t, ok)
						require.Len(t, keys.ProjectList, 2)
						require.Equal(t, visible, keys.ProjectList[0])
						call := keys.ProjectList[1].GetF()
						require.NotNil(t, call)
						require.Equal(t, "_enum_general_ci_key", call.Func.ObjName)
						require.Equal(t, []*plan.Expr{visible}, call.Args)
						source = keys.GetChildren(0)
					}
					require.Equal(t, vm.ValueScan, source.OpType())
				}
			}
		})
	}
}

func TestSetEqualityKeysKeepBoundUnicodeAndExistingSlots(t *testing.T) {
	c := &Compile{proc: testutil.NewProcess(t)}
	text := plan.Type{Id: int32(types.T_varchar), EnumEncoding: types.EnumCollationGeneralCI}
	u, g := plan2.GetColExpr(text, 0, 0), plan2.GetColExpr(text, 0, 1)
	raw := plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 2)
	weight, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "_unicode_ci_key", []*plan.Expr{u})
	require.NoError(t, err)
	in := []*plan.Expr{u, g, raw}
	node := &plan.Node{GroupBy: []*plan.Expr{weight, g, raw}}
	out, keys, err := c.setEqualityKeys(in, node)
	require.NoError(t, err)
	require.Equal(t, []int32{2, 3, 4}, keys)
	require.Equal(t, in, out[:3])
	require.Equal(t, "_unicode_ci_key", out[3].GetF().Func.ObjName)
	require.Equal(t, "_enum_general_ci_key", out[4].GetF().Func.ObjName)

	// A preselected shadow slot replaces the corresponding display value.
	node.GroupByHashKey = []int32{0, 2}
	out, keys, err = c.setEqualityKeys(in, node)
	require.NoError(t, err)
	require.Equal(t, []int32{2, 3}, keys)
	require.Equal(t, "_unicode_ci_key", out[3].GetF().Func.ObjName)
	require.NotSame(t, weight, out[3])
	node.GroupByHashKey = []int32{0, 3}
	_, _, err = c.setEqualityKeys(in, node)
	require.ErrorContains(t, err, "invalid set-operation equality key")
	_, _, err = c.setEqualityKeys(in[:2], node)
	require.ErrorContains(t, err, "invalid set-operation group width")
}
