// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/offset"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestRecursiveCTEZeroLimitRetainsReceivers(t *testing.T) {
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
	c.stepRegs = make(map[int32][][2]int32)
	query := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1}, Limit: plan2.MakePlan2Uint64ConstExprWithType(0)},
		{NodeType: plan.Node_SINK},
		{NodeType: plan.Node_SINK, RecursiveCte: true},
	}, Steps: []int32{1, 2}}
	c.anal = &AnalyzeModule{qry: query}
	require.NoError(t, c.compileSinkScan(query, 0))
	scopes, err := c.compilePlanScope(2, 0, query.Nodes)
	require.NoError(t, err)
	t.Cleanup(func() { ReleaseScopes(scopes) })
	require.Len(t, scopes, 1)
	receivers := 0
	require.NoError(t, vm.HandleAllOp(scopes[0].RootOp, func(_ vm.Operator, op vm.Operator) error {
		if _, ok := op.(*merge.Merge); ok {
			receivers++
		}
		return nil
	}))
	require.Equal(t, 2, receivers, "zero limit must retain both seed and feedback receivers for cleanup")
	require.Len(t, scopes[0].Proc.Reg.MergeReceivers, 2)
	require.False(t, c.canUseLiteralLimitZeroFastPath(query.Nodes[0]))
	require.True(t, c.canUseLiteralLimitZeroFastPath(&plan.Node{NodeType: plan.Node_PROJECT, Limit: query.Nodes[0].Limit}))
}

func TestResultSortZeroLimitSkipsRecursiveProducers(t *testing.T) {
	const cte = "with recursive r(n) as (select 1 union all select n + 1 from r where n < 5) "
	for _, tc := range []struct {
		name     string
		sql      string
		zero     bool
		sortPage bool
	}{
		{"derived zero", "select * from (select n from r order by n) d limit 0", true, false},
		{"derived zero with offset", "select * from (select n from r order by n) d limit 0 offset 1", true, false},
		{"zero above inner page", "select * from (select n from r order by n limit 2 offset 1) d limit 0", true, false},
		{"nested projections", "select * from (select * from (select n from r order by n) d) e limit 0", true, false},
		{"derived positive", "select * from (select n from r order by n) d limit 2", false, false},
		{"direct zero", "select n from r order by n limit 0", true, true},
		{"direct zero with offset", "select n from r order by n limit 0 offset 1", true, true},
		{"direct positive", "select n from r order by n limit 1", false, true},
		{"found rows", "select sql_calc_found_rows n from r order by n limit 0", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			t.Cleanup(c.proc.Free)
			optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(t))
			stmts, err := mysql.Parse(c.proc.Ctx, cte+tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			logical, err := plan2.BuildPlan(optimizer.CurrentContext(), stmts[0], false, nil)
			require.NoError(t, err)
			query := logical.GetQuery()
			require.Greater(t, len(query.Steps), 1, "the public SQL must retain producer steps")
			c.pn, c.stmt = logical, stmts[0]
			c.foundRowsOwnerNode = c.selectFoundRowsOwnerNode(query)
			c.anal = &AnalyzeModule{qry: query}
			rootID := query.Steps[query.MainOutputStep()]
			root := query.Nodes[rootID]
			limitOwner := root
			if tc.sortPage {
				require.Nil(t, root.Limit)
				require.Len(t, root.Children, 1)
				limitOwner = query.Nodes[root.Children[0]]
				require.Equal(t, plan.Node_SORT, limitOwner.NodeType)
			}
			require.Equal(t, tc.zero, c.canUseLiteralLimitZeroFastPath(limitOwner))
			if !tc.zero {
				require.Zero(t, c.firstStepToCompile(query), "results or FOUND_ROWS still need the producers")
				return
			}
			require.Equal(t, len(query.Steps)-1, c.firstStepToCompile(query),
				"zero demand must omit the entire producer graph, not only the final consumer")
			scopes, err := c.compilePlanScope(int32(query.MainOutputStep()), rootID, query.Nodes)
			require.NoError(t, err)
			t.Cleanup(func() { ReleaseScopes(scopes) })
			require.Len(t, scopes, 1)
			require.Empty(t, scopes[0].PreScopes)
			require.Empty(t, scopes[0].Proc.Reg.MergeReceivers)
		})
	}
}

func TestRecursiveCTEConsumerOffset(t *testing.T) {
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
	c.stepRegs = make(map[int32][][2]int32)
	query := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, Offset: plan2.MakePlan2Uint64ConstExprWithType(1)},
		{NodeType: plan.Node_SINK, RecursiveSink: true},
	}, Steps: []int32{1}}
	c.anal = &AnalyzeModule{qry: query}
	require.NoError(t, c.compileSinkScan(query, 0))
	scopes, err := c.compilePlanScope(1, 0, query.Nodes)
	require.NoError(t, err)
	t.Cleanup(func() { ReleaseScopes(scopes) })
	require.Len(t, scopes, 1)
	window, ok := scopes[0].RootOp.(*offset.Offset)
	require.True(t, ok, "SINK_SCAN must implement the result-only offset")
	require.Equal(t, uint64(1), window.OffsetExpr.GetLit().GetU64Val())
	require.Nil(t, window.PaginationShare)
}

func TestRecursiveCTEVolatileOffsetSharesExecutionMemo(t *testing.T) {
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
	c.stepRegs = make(map[int32][][2]int32)
	offsetExpr := volatilePaginationTestExpr()
	offsetExpr.AuxId = -41
	recursiveQuery := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1}, Limit: plan2.DeepCopyExpr(offsetExpr)},
		{NodeType: plan.Node_SINK},
		{NodeType: plan.Node_SINK, RecursiveCte: true},
	}, Steps: []int32{1, 2}}
	c.anal = &AnalyzeModule{qry: recursiveQuery}
	require.NoError(t, c.compileSinkScan(recursiveQuery, 0))
	recursiveScopes, err := c.compilePlanScope(2, 0, recursiveQuery.Nodes)
	require.NoError(t, err)
	t.Cleanup(func() { ReleaseScopes(recursiveScopes) })
	require.Len(t, recursiveScopes, 1)
	prefixLimit, ok := recursiveScopes[0].RootOp.(*limit.Limit)
	require.True(t, ok)
	require.NotNil(t, prefixLimit.PaginationShare)

	c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
	c.stepRegs = make(map[int32][][2]int32)
	consumerQuery := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, Offset: offsetExpr},
		{NodeType: plan.Node_SINK, RecursiveSink: true},
	}, Steps: []int32{1}}
	c.anal = &AnalyzeModule{qry: consumerQuery}
	require.NoError(t, c.compileSinkScan(consumerQuery, 0))
	consumerScopes, err := c.compilePlanScope(1, 0, consumerQuery.Nodes)
	require.NoError(t, err)
	t.Cleanup(func() { ReleaseScopes(consumerScopes) })
	require.Len(t, consumerScopes, 1)
	consumerOffset, ok := consumerScopes[0].RootOp.(*offset.Offset)
	require.True(t, ok)
	require.Same(t, prefixLimit.PaginationShare, consumerOffset.PaginationShare)
}

func TestRecursiveMinimumRechecksLimit(t *testing.T) {
	const sql = `with recursive r(s,v,d) as (
        select a,a,0 from bvt_test1.t1 where a in (1,3)
        union select s,e.a,d+1 from r join bvt_test1.t1 e on e.b=v where d<5
    ) select z,count(*) from (select min(d) z from r group by s,v) f group by z`
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	q, err := plan2.NewBaseOptimizer(plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
	require.NoError(t, err)
	var minimum *plan.Node
	for _, node := range q.Nodes {
		if plan2.RecursiveMinimumBound(q, node) != 0 {
			minimum = node
		}
	}
	require.NotNil(t, minimum)
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.anal = &AnalyzeModule{qry: q}
	c.execType = plan2.GetExecType(q, false, true)
	require.False(t, c.IsTpQuery())
	for _, tc := range []struct {
		limit           int64
		prepare, bypass bool
	}{{5, false, true}, {4, false, false}, {6, false, true}, {5, true, false}} {
		c.isPrepare = tc.prepare
		c.proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return tc.limit, nil })
		scope := c.newEmptyMergeScope()
		scope.Proc = c.proc.NewNoContextChildProc(0)
		scope.setRootOperator(merge.NewArgument())
		ss := c.compileTPGroup(minimum, []*Scope{scope}, q.Nodes)
		t.Cleanup(func() { ReleaseScopes(ss) })
		require.Equal(t, tc.bypass, ss[0].RootOp.OpType() == vm.Merge, tc)
	}
}
