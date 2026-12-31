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
	"context"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lookupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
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

func TestRecursiveLookupCoveringBudget(t *testing.T) {
	// The ordinary scan reads only a four-byte dst. The packed index
	// reads a 24-byte key and the eight-byte primary key. Four blocks
	// fit at exactly 2^21 rows, even though the plan projects only dst.
	for _, rows := range []int{1<<21 - 1, 1 << 21} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			c := NewMockCompile(t)
			c.anal = newAnalyzeModule()
			c.addr, c.execType = "local", plan2.ExecTypeAP_ONECN
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
			ctrl := gomock.NewController(t)
			eng := mock_frontend.NewMockEngine(ctrl)
			c.e = eng
			db := mock_frontend.NewMockDatabase(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(db, nil).AnyTimes()
			idx := mock_frontend.NewMockRelation(ctrl)
			db.EXPECT().Relation(gomock.Any(), "idx_dst", c.proc).Return(idx, nil)
			idx.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
				Name: "idx_dst", Cols: []*plan.ColDef{
					{Name: catalog.IndexTableIndexColName, Typ: types.T_varchar.ToType().PlanType()},
					{Name: catalog.IndexTablePrimaryColName, Typ: types.T_int64.ToType().PlanType()},
				},
			})
			if rows == 1<<21 {
				db.EXPECT().Relation(gomock.Any(), "edges", c.proc).Return(mock_frontend.NewMockRelation(ctrl), nil)
			}

			key := types.T_int32.ToType().PlanType()
			col := func(rel int32) *plan.Expr { return plan2.GetColExpr(key, rel, 0) }
			on, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "=", []*plan.Expr{col(0), col(1)})
			require.NoError(t, err)
			left := &plan.Node{NodeType: plan.Node_RECURSIVE_SCAN, Stats: &plan.Stats{Outcnt: 1}, ProjectList: []*plan.Expr{col(0)}}
			scan := &plan.Node{
				NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "db", ObjName: "edges"},
				Stats: &plan.Stats{TableCnt: float64(rows), BlockNum: 256, Dop: 4},
				TableDef: &plan.TableDef{Name: "edges", Cols: []*plan.ColDef{{Name: "dst", Typ: key}},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}},
				IndexScanInfo: plan.IndexScanInfo{IndexTableName: "idx_dst", Parts: []string{"dst", catalog.CreateAlias("id")}},
				ProjectList:   []*plan.Expr{col(0)},
			}
			join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1},
				Stats: &plan.Stats{Outcnt: 4, HashmapStats: &plan.HashMapStats{}}, OnList: []*plan.Expr{on},
				SendMsgList: []plan.MsgHeader{{MsgType: int32(message.MsgJoinMap), MsgTag: 1}}, ProjectList: []*plan.Expr{col(1)}}
			probe := newScope(Merge)
			defer ReleaseScopes([]*Scope{probe})
			probe.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
			input := mergerecursive.NewArgument()
			probe.setRootOperator(input)
			ok, err := c.compileRecursiveLookupJoin(join, []*plan.Node{left, scan, join}, 2, []*Scope{probe})
			require.NoError(t, err)
			if rows < 1<<21 {
				require.False(t, ok)
				require.Same(t, input, probe.RootOp)
				require.Empty(t, probe.PreScopes)
				return
			}
			require.True(t, ok)
			require.Len(t, probe.PreScopes, 1)
			full := probe.PreScopes[0]
			require.Same(t, probe.RootOp, full.lookupBuild)
			require.True(t, full.lookupBuild.MatchPrefix)
			require.Len(t, full.PreScopes, 1)
			require.Equal(t, 4, full.PreScopes[0].NodeInfo.Mcpu)
			require.Same(t, scan, full.PreScopes[0].DataSource.node)
		})
	}
}

func TestLastLookupRound(t *testing.T) {
	for _, tc := range []struct {
		name, start, union, next, predicate string
		want                                int64
	}{
		{"bounded", "0", "union all", "d + 1", "d < 5", 5},
		{"nonzero start", "3", "union all", "d + 1", "d < 7", 4},
		{"distinct", "0", "union", "d + 1", "d < 5", 0},
		{"other column", "0", "union all", "v + 1", "d < 5", 0},
		{"no progress", "0", "union all", "d", "d < 5", 0},
		{"other stride", "0", "union all", "d + 2", "d < 5", 0},
		{"different bound", "0", "union all", "d + 1", "d <= 5", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := fmt.Sprintf(`with recursive r(v,d) as (
				select cast(1 as bigint), %s %s
				select l_partkey, %s from r join lineitem on l_orderkey = r.v where %s
			) select * from r`, tc.start, tc.union, tc.next, tc.predicate)
			stmts, err := mysql.Parse(context.Background(), sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			opt := plan2.NewMockOptimizer(testutil.NewPlanProcess(t))
			q, err := opt.Optimize(stmts[0])
			require.NoError(t, err)
			// The optimizer can leave a superseded join in q.Nodes. Follow
			// the recursive member's sink to the join that will execute.
			require.GreaterOrEqual(t, len(q.Steps), 2)
			sink := q.Nodes[q.Steps[1]]
			require.Equal(t, plan.Node_SINK, sink.NodeType)
			require.Len(t, sink.Children, 1)
			project := q.Nodes[sink.Children[0]]
			require.Equal(t, plan.Node_PROJECT, project.NodeType)
			require.Len(t, project.Children, 1)
			join := q.Nodes[project.Children[0]]
			require.Equal(t, plan.Node_JOIN, join.NodeType)
			require.Equal(t, tc.want, lastLookupRound(q, join))
		})
	}
}
