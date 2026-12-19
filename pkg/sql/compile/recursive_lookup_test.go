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

	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lookupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// The scan of a recursive lookup has a scope outside the scope tree. Releasing
// the tree must release it too: the pool checker panics on a lost scope.
func TestRecursiveLookupReleasesItsScan(t *testing.T) {
	bigint := plan.Type{Id: int32(types.T_int64)}
	col := func(rel, pos int32) *plan.Expr {
		return &plan.Expr{Typ: bigint, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos}}}
	}
	c := NewMockCompile(t)
	c.anal = newAnalyzeModule()
	on, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "=", []*plan.Expr{col(0, 0), col(1, 1)})
	require.NoError(t, err)
	scan := &plan.Node{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{},
		Stats: &plan.Stats{TableCnt: 1 << 20, BlockNum: 128},
		TableDef: &plan.TableDef{
			Cols: []*plan.ColDef{{Name: "dst", Typ: bigint}, {Name: "src", Typ: bigint}},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "src", Names: []string{"src"}},
		},
		ProjectList: []*plan.Expr{col(0, 0), col(0, 1)}}
	left := &plan.Node{NodeType: plan.Node_RECURSIVE_SCAN, Stats: &plan.Stats{}, ProjectList: []*plan.Expr{col(0, 0)}}
	join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}, OnList: []*plan.Expr{on}, SendMsgList: []plan.MsgHeader{{MsgType: int32(message.MsgJoinMap), MsgTag: 1}}, ProjectList: []*plan.Expr{col(1, 0)}}

	reuse.RunReuseTests(func() {
		probe := newScope(Merge)
		probe.NodeInfo = engine.Node{Mcpu: 1}
		probe.setRootOperator(mergerecursive.NewArgument())
		ok, err := c.compileRecursiveLookupJoin(join, []*plan.Node{left, scan, join}, 2, []*Scope{probe})
		require.NoError(t, err)
		require.True(t, ok)
		op, isLookup := probe.RootOp.(*lookupjoin.LookupJoin)
		require.True(t, isLookup)
		// EXPLAIN ANALYZE takes a node's output rows from its last operator.
		require.True(t, op.GetChildren(1).GetOperatorBase().GetChildren(0).GetOperatorBase().IsLast)
		release := op.ReleaseScan
		released := 0
		op.ReleaseScan = func() { released++; release() }
		ReleaseScopes([]*Scope{probe})
		require.Equal(t, 1, released)
		op.Release()
		require.Equal(t, 1, released)
	})
}
