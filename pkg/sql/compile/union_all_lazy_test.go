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
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/unionall"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newLazyUnionAllTestCompile(t *testing.T) *Compile {
	c := NewMockCompile(t)
	c.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
	c.isPrepare = true
	c.counterSet = &perfcounter.CounterSet{}
	return c
}

func newLazyUnionAllLeaf(c *Compile, op vm.Operator) *Scope {
	return &Scope{
		Magic:    Normal,
		NodeInfo: engine.Node{Mcpu: 1},
		Proc:     c.proc.NewNoContextChildProc(0),
		RootOp:   op,
	}
}

type preparingLazyUnionAllOperator struct {
	*colexec.MockOperator
	prepareCalls *atomic.Int32
}

func (op *preparingLazyUnionAllOperator) Prepare(proc *process.Process) error {
	op.prepareCalls.Add(1)
	return op.MockOperator.Prepare(proc)
}

func newPreparingLazyUnionAllLeaf(
	c *Compile,
	bat *batch.Batch,
	prepareCalls *atomic.Int32,
) *Scope {
	mock := colexec.NewMockOperator()
	if bat != nil {
		mock.WithBatchs([]*batch.Batch{bat})
	}
	return newLazyUnionAllLeaf(c, &preparingLazyUnionAllOperator{
		MockOperator: mock,
		prepareCalls: prepareCalls,
	})
}

func newLazyUnionAllInt8Batch(c *Compile, values ...int8) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeInt8Vector(values, nil, c.proc.Mp())
	bat.SetRowCount(len(values))
	return bat
}

func freeLazyUnionAllTestScope(c *Compile, scope *Scope) {
	scope.FreeOperator(c)
	scope.release()
	c.proc.Free()
}

func TestCompileUnionAllKeepsConcurrentTopologyWithoutDemand(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	left := newLazyUnionAllLeaf(c, colexec.NewMockOperator())
	right := newLazyUnionAllLeaf(c, colexec.NewMockOperator())

	result := c.compileUnionAll(&planpb.Node{}, []*Scope{left}, []*Scope{right}, false)
	require.Len(t, result, 1)
	root := result[0]
	require.False(t, root.LazyPreScopes)
	require.Len(t, root.PreScopes, 2)
	require.Same(t, left, root.PreScopes[0])
	require.Same(t, right, root.PreScopes[1])

	unionOp, ok := root.RootOp.(*unionall.UnionAll)
	require.True(t, ok)
	require.Zero(t, unionOp.SequentialBranches)
	mergeOp, ok := unionOp.GetChildren(0).(*merge.Merge)
	require.True(t, ok)
	require.False(t, mergeOp.Partial)

	freeLazyUnionAllTestScope(c, root)
}

func TestCompileUnionAllBuildsLazyBranchScopesWithDemand(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	left := newLazyUnionAllLeaf(c, colexec.NewMockOperator())
	right := newLazyUnionAllLeaf(c, colexec.NewMockOperator())

	root := c.compileUnionAll(
		&planpb.Node{}, []*Scope{left}, []*Scope{right}, true,
	)[0]
	require.True(t, root.LazyPreScopes)
	require.Len(t, root.PreScopes, 2)
	require.IsType(t, &merge.Merge{}, root.PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
	require.IsType(t, &merge.Merge{}, root.PreScopes[1].RootOp.GetOperatorBase().GetChildren(0))

	unionOp := root.RootOp.(*unionall.UnionAll)
	require.Equal(t, 2, unionOp.SequentialBranches)
	mergeOp := unionOp.GetChildren(0).(*merge.Merge)
	require.True(t, mergeOp.Partial)
	require.Equal(t, int32(0), mergeOp.StartIDX)
	require.Equal(t, int32(1), mergeOp.EndIDX)

	freeLazyUnionAllTestScope(c, root)
}

func TestLazyUnionAllLimitReleasesUnstartedMaterializedReader(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	source := materialized.NewSource(2)
	require.NoError(t, source.Begin(c.proc.Mp()))
	input := newLazyUnionAllInt8Batch(c, 7)
	for range 4 {
		require.NoError(t, source.Append(input))
	}
	source.Finish(nil)
	require.Positive(t, source.CurrentBytes())

	newReader := func(readerID int) *Scope {
		reader := merge.NewArgument().WithSinkScan(true)
		reader.MaterializedSource = source
		reader.MaterializedReaderID = readerID
		return newLazyUnionAllLeaf(c, reader)
	}
	root := c.compileUnionAll(
		&planpb.Node{}, []*Scope{newReader(0)}, []*Scope{newReader(1)}, true,
	)[0]
	root = c.compileLimit(&planpb.Node{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}, []*Scope{root})[0]
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	// Four retained batches exceed the ordinary two-reader broadcast spool's
	// two slots. LIMIT starts only reader 0; scope teardown must also release
	// reader 1 even though its branch pipeline was never submitted.
	require.NoError(t, root.MergeRun(c))
	require.Zero(t, source.CurrentBytes())
	require.NoError(t, source.Begin(c.proc.Mp()),
		"all producer and reader owners must be retired before prepared reuse")
	source.Finish(nil)
	source.ReleaseReader(0)
	source.ReleaseReader(1)

	input.Clean(c.proc.Mp())
	freeLazyUnionAllTestScope(c, root)
}

func TestStreamingUnionAllDemandStopsAtBlockingOperators(t *testing.T) {
	limit := plan2.MakePlan2Uint64ConstExprWithType(1)
	tests := []struct {
		name        string
		node        *planpb.Node
		outerDemand bool
		want        bool
	}{
		{name: "project limit", node: &planpb.Node{NodeType: planpb.Node_PROJECT, Limit: limit}, want: true},
		{name: "filter from parent", node: &planpb.Node{NodeType: planpb.Node_FILTER}, outerDemand: true, want: true},
		{name: "offset carrier from parent", node: &planpb.Node{NodeType: planpb.Node_SORT, Offset: limit}, outerDemand: true, want: true},
		{name: "union limit", node: &planpb.Node{NodeType: planpb.Node_UNION_ALL, Limit: limit}, want: true},
		{name: "ordered union", node: &planpb.Node{NodeType: planpb.Node_UNION_ALL, Limit: limit, OrderBy: []*planpb.OrderBySpec{{}}}},
		{name: "assertion", node: &planpb.Node{NodeType: planpb.Node_ASSERT}, outerDemand: true},
		{name: "barrier filter", node: &planpb.Node{NodeType: planpb.Node_FILTER, FilterIsBarrier: true}, outerDemand: true},
		{name: "window", node: &planpb.Node{NodeType: planpb.Node_WINDOW}, outerDemand: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, streamingUnionAllDemand(test.node, test.outerDemand))
		})
	}
}

func nestedUnionAllPlanNodes(withLimit bool) []*planpb.Node {
	nodes := []*planpb.Node{
		{NodeType: planpb.Node_VALUE_SCAN},
		{NodeType: planpb.Node_VALUE_SCAN},
		{NodeType: planpb.Node_UNION_ALL, Children: []int32{0, 1}},
		{NodeType: planpb.Node_VALUE_SCAN},
		{NodeType: planpb.Node_UNION_ALL, Children: []int32{2, 3}},
	}
	if withLimit {
		nodes = append(nodes, &planpb.Node{
			NodeType: planpb.Node_PROJECT,
			Children: []int32{4},
			Limit:    plan2.MakePlan2Uint64ConstExprWithType(1),
		})
	}
	return nodes
}

func TestCompilePlanScopePropagatesLimitToNestedUnionAll(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	nodes := nestedUnionAllPlanNodes(true)

	scopes, err := c.compilePlanScope(0, int32(len(nodes)-1), nodes)
	require.NoError(t, err)
	require.Len(t, scopes, 1)
	outer := scopes[0]
	require.True(t, outer.LazyPreScopes)
	require.Len(t, outer.PreScopes, 3)

	var outerUnion *unionall.UnionAll
	require.NoError(t, vm.HandleAllOp(outer.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if candidate, ok := op.(*unionall.UnionAll); ok {
			outerUnion = candidate
		}
		return nil
	}))
	require.NotNil(t, outerUnion)
	require.Equal(t, 3, outerUnion.SequentialBranches)

	for i, branch := range outer.PreScopes {
		branchConnector, ok := branch.RootOp.(*connector.Connector)
		require.True(t, ok)
		child := branchConnector.GetOperatorBase().GetChildren(0)
		if i < 2 {
			marker, ok := child.(*unionall.UnionAll)
			require.True(t, ok)
			require.Equal(t, 2, marker.GetOperatorBase().Idx)
			require.Zero(t, marker.SequentialBranches)
			child = marker.GetOperatorBase().GetChildren(0)
		}
		require.IsType(t, &merge.Merge{}, child)
	}

	freeLazyUnionAllTestScope(c, outer)
}

func TestLazyUnionAllDoesNotAbsorbNestedLimit(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	inner := c.compileUnionAll(
		&planpb.Node{},
		[]*Scope{newLazyUnionAllLeaf(c, colexec.NewMockOperator())},
		[]*Scope{newLazyUnionAllLeaf(c, colexec.NewMockOperator())},
		true,
	)[0]
	inner = c.compileLimit(&planpb.Node{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}, []*Scope{inner})[0]
	outer := c.compileUnionAll(
		&planpb.Node{},
		[]*Scope{inner},
		[]*Scope{newLazyUnionAllLeaf(c, colexec.NewMockOperator())},
		true,
	)[0]

	require.True(t, outer.LazyPreScopes)
	require.Len(t, outer.PreScopes, 2)
	require.Len(t, outer.PreScopes[0].PreScopes, 1)
	require.Same(t, inner, outer.PreScopes[0].PreScopes[0])
	require.True(t, inner.LazyPreScopes)

	freeLazyUnionAllTestScope(c, outer)
}

func TestCompilePlanScopeKeepsNestedUnionAllConcurrentWithoutLimit(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	nodes := nestedUnionAllPlanNodes(false)

	scopes, err := c.compilePlanScope(0, int32(len(nodes)-1), nodes)
	require.NoError(t, err)
	require.Len(t, scopes, 1)
	outer := scopes[0]
	require.False(t, outer.LazyPreScopes)
	require.Len(t, outer.PreScopes, 2)
	inner := outer.PreScopes[0]
	require.False(t, inner.LazyPreScopes)
	require.Len(t, inner.PreScopes, 2)

	freeLazyUnionAllTestScope(c, outer)
}

func TestCompileParallelUnionAllInputPreservesNestedBranches(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	c.execType = plan2.ExecTypeAP_ONECN
	nodes := nestedUnionAllPlanNodes(false)

	scopes, err := c.compileParallelUnionAllInput(0, int32(len(nodes)-1), nodes)
	require.NoError(t, err)
	require.Len(t, scopes, 3)
	for i, branch := range scopes {
		require.False(t, branch.LazyPreScopes)
		require.Empty(t, branch.PreScopes)
		unionMarkers := 0
		require.NoError(t, vm.HandleAllOp(branch.RootOp, func(_ vm.Operator, op vm.Operator) error {
			if _, ok := op.(*unionall.UnionAll); ok {
				unionMarkers++
			}
			return nil
		}))
		if i < 2 {
			require.Equal(t, 2, unionMarkers)
		} else {
			require.Equal(t, 1, unionMarkers)
		}
		branch.FreeOperator(c)
		branch.release()
	}
	c.proc.Free()
}

func TestCompileParallelUnionAllInputKeepsTPSingleScope(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	c.execType = plan2.ExecTypeTP
	var scopes []*Scope
	t.Cleanup(func() {
		for _, scope := range scopes {
			scope.FreeOperator(c)
			scope.release()
		}
		c.proc.Free()
	})
	nodes := nestedUnionAllPlanNodes(false)
	var err error
	scopes, err = c.compileParallelUnionAllInput(0, int32(len(nodes)-1), nodes)
	require.NoError(t, err)
	require.Len(t, scopes, 1)
	require.Len(t, scopes[0].PreScopes, 2)
	require.Len(t, scopes[0].PreScopes[0].PreScopes, 2)
}

func TestParallelUnionAllInputRequiresPureConcatenation(t *testing.T) {
	newUnion := func() *planpb.Node {
		return &planpb.Node{
			NodeType: planpb.Node_UNION_ALL,
			Children: []int32{0, 1},
		}
	}
	require.True(t, canPreserveParallelUnionAllBranches(newUnion()))

	for _, test := range []struct {
		name   string
		mutate func(*planpb.Node)
	}{
		{"limit", func(node *planpb.Node) { node.Limit = plan2.MakePlan2Uint64ConstExprWithType(1) }},
		{"offset", func(node *planpb.Node) { node.Offset = plan2.MakePlan2Uint64ConstExprWithType(1) }},
		{"order", func(node *planpb.Node) { node.OrderBy = []*planpb.OrderBySpec{{}} }},
		{"filter", func(node *planpb.Node) { node.FilterList = []*planpb.Expr{plan2.MakePlan2BoolConstExprWithType(true)} }},
		{"barrier", func(node *planpb.Node) { node.FilterIsBarrier = true }},
		{"wrong node type", func(node *planpb.Node) { node.NodeType = planpb.Node_UNION }},
		{"missing branch", func(node *planpb.Node) { node.Children = node.Children[:1] }},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := newUnion()
			test.mutate(node)
			require.False(t, canPreserveParallelUnionAllBranches(node))
		})
	}
}

func TestScalarUnionAllRunsBranchesInStatementOrder(t *testing.T) {
	compilerCtx := plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(t))
	statements, err := mysql.Parse(
		compilerCtx.GetContext(),
		"SELECT 3 UNION ALL SELECT 1 UNION ALL SELECT 2",
		1,
	)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	logicPlan, err := plan2.BuildPlan(compilerCtx, statements[0], false, nil)
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	require.Len(t, query.Steps, 1)

	c := newLazyUnionAllTestCompile(t)
	c.pn = logicPlan
	nodes, rootIdx := query.Nodes, query.Steps[0]
	require.Equal(t, planpb.Node_PROJECT, nodes[rootIdx].NodeType)
	require.Len(t, nodes[rootIdx].Children, 1)
	unionIdx := nodes[rootIdx].Children[0]
	require.Truef(t, orderedScalarUnionAll(unionIdx, nodes), "unexpected scalar UNION ALL plan: %v", query)
	var valueScan *planpb.Node
	for _, node := range nodes {
		if node.NodeType == planpb.Node_VALUE_SCAN {
			valueScan = node
			break
		}
	}
	require.NotNil(t, valueScan)
	valueScan.RowsetData = &planpb.RowsetData{}
	require.False(t, orderedScalarUnionAll(unionIdx, nodes), "VALUES inputs keep the general UNION ALL topology")
	valueScan.RowsetData = nil

	scopes, err := c.compilePlanScope(0, rootIdx, nodes)
	require.NoError(t, err)
	require.Len(t, scopes, 1)
	root := scopes[0]
	require.True(t, root.LazyPreScopes)
	require.Len(t, root.PreScopes, 3)
	var unionOp *unionall.UnionAll
	require.NoError(t, vm.HandleAllOp(root.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if candidate, ok := op.(*unionall.UnionAll); ok && candidate.SequentialBranches > 0 {
			unionOp = candidate
		}
		return nil
	}))
	require.NotNil(t, unionOp)
	require.Equal(t, 3, unionOp.SequentialBranches)

	var got []int64
	root.setRootOperator(output.NewArgument().WithFunc(
		func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
			if bat == nil {
				return nil
			}
			got = append(got, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
			return nil
		},
	))
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	require.NoError(t, root.MergeRun(c))
	require.Equal(t, []int64{3, 1, 2}, got)

	freeLazyUnionAllTestScope(c, root)
}

func TestUnionNestedTopClearsAllocationOwners(t *testing.T) {
	compilerCtx := plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(t))
	statements, err := mysql.Parse(compilerCtx.GetContext(),
		"select count(*), cast(sum(x) as signed) from ((select 1 x union select 1+0 union select 2 order by x limit 2) union select 3 union select 4) u", 1)
	require.NoError(t, err)
	logicPlan, err := plan2.BuildPlan(compilerCtx, statements[0], false, nil)
	require.NoError(t, err)
	c := newLazyUnionAllTestCompile(t)
	c.isPrepare = false
	c.pn = logicPlan
	c.MessageBoard = message.NewMessageBoard()
	t.Cleanup(func() {
		c.FreeOperator()
		_ = c.finishAllocationAccountAttempt()
		for _, scope := range c.scopes {
			scope.release()
		}
		c.proc.Free()
	})
	query := logicPlan.GetQuery()
	c.anal.qry = query
	c.scopes, err = c.compilePlanScope(0, query.Steps[0], query.Nodes)
	require.NoError(t, err)
	require.Len(t, c.scopes, 1)
	var got []int64
	c.scopes[0].setRootOperator(output.NewArgument().WithFunc(func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil {
			for _, vec := range bat.Vecs {
				got = append(got, vector.GetFixedAtWithTypeCheck[int64](vec, 0))
			}
		}
		return nil
	}))
	c.InitPipelineContextToExecuteQuery()
	require.NoError(t, c.scopes[0].InitAllDataSource(c))
	require.NoError(t, c.ensureAllocationAccountLifecycle(func(mpool.AllocationAccountTerminalSnapshot) {}))
	_, err = c.beginAllocationAccountAttempt()
	require.NoError(t, err)
	require.NoError(t, c.scopes[0].MergeRun(c))
	require.NoError(t, c.finishAllocationAccountAttempt())
	require.Equal(t, []int64{4, 10}, got)
}

func TestScalarUnionAllInsideJoinKeepsConcurrentTopology(t *testing.T) {
	nodes := []*planpb.Node{
		{NodeType: planpb.Node_VALUE_SCAN},
		{NodeType: planpb.Node_PROJECT, Children: []int32{0}},
		{NodeType: planpb.Node_VALUE_SCAN},
		{NodeType: planpb.Node_PROJECT, Children: []int32{2}},
		{NodeType: planpb.Node_UNION_ALL, Children: []int32{1, 3}},
		{NodeType: planpb.Node_TABLE_SCAN},
		{NodeType: planpb.Node_JOIN, Children: []int32{4, 5}},
		{NodeType: planpb.Node_PROJECT, Children: []int32{6}},
	}
	query := &planpb.Query{Steps: []int32{7}, Nodes: nodes}

	require.True(t, orderedScalarUnionAll(4, nodes))
	require.False(t, orderedScalarUnionAllResult(0, 4, query))

	query.Steps[0] = 7
	nodes[7].Children[0] = 4
	require.True(t, orderedScalarUnionAllResult(0, 4, query))
}

func TestOrderedScalarUnionAllRejectsMalformedPlans(t *testing.T) {
	tests := []struct {
		name    string
		nodeIdx int32
		nodes   []*planpb.Node
	}{
		{name: "negative node index", nodeIdx: -1},
		{name: "node index past end", nodeIdx: 1, nodes: []*planpb.Node{{}}},
		{name: "nil node", nodes: []*planpb.Node{nil}},
		{name: "unsupported node type", nodes: []*planpb.Node{{NodeType: planpb.Node_TABLE_SCAN}}},
		{name: "union without two children", nodes: []*planpb.Node{{NodeType: planpb.Node_UNION_ALL}}},
		{name: "project without one child", nodes: []*planpb.Node{{NodeType: planpb.Node_PROJECT}}},
		{
			name:  "project with invalid child",
			nodes: []*planpb.Node{{NodeType: planpb.Node_PROJECT, Children: []int32{1}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.False(t, orderedScalarUnionAll(test.nodeIdx, test.nodes))
		})
	}
}

func TestOrderedScalarUnionAllResultRejectsMalformedPlans(t *testing.T) {
	tests := []struct {
		name    string
		step    int32
		nodeIdx int32
		query   *planpb.Query
	}{
		{name: "nil query"},
		{name: "negative step", step: -1, query: &planpb.Query{}},
		{name: "step past end", step: 1, query: &planpb.Query{Steps: []int32{0}}},
		{name: "negative node index", nodeIdx: -1, query: &planpb.Query{Steps: []int32{0}}},
		{
			name:    "node index past end",
			nodeIdx: 1,
			query:   &planpb.Query{Steps: []int32{0}, Nodes: []*planpb.Node{{}}},
		},
		{
			name:  "invalid result root",
			query: &planpb.Query{Steps: []int32{1}, Nodes: []*planpb.Node{{}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.False(t, orderedScalarUnionAllResult(test.step, test.nodeIdx, test.query))
		})
	}
}

func compileNestedLazyUnionAllTestScope(
	c *Compile,
	first *Scope,
	second *Scope,
	third *Scope,
	limit *planpb.Expr,
) *Scope {
	inner := c.compileUnionAll(
		&planpb.Node{}, []*Scope{first}, []*Scope{second}, true,
	)[0]
	outer := c.compileUnionAll(
		&planpb.Node{}, []*Scope{inner}, []*Scope{third}, true,
	)[0]
	if limit != nil {
		outer = c.compileLimit(&planpb.Node{Limit: limit}, []*Scope{outer})[0]
	}
	return outer
}

func TestLazyNestedUnionAllLimitStartsOnlyFirstLeaf(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	var firstPrepares, secondPrepares, thirdPrepares atomic.Int32
	root := compileNestedLazyUnionAllTestScope(
		c,
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 1, 1), &firstPrepares),
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 2), &secondPrepares),
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 3), &thirdPrepares),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	require.NoError(t, root.MergeRun(c))
	require.Equal(t, int32(1), firstPrepares.Load())
	require.Zero(t, secondPrepares.Load())
	require.Zero(t, thirdPrepares.Load())

	freeLazyUnionAllTestScope(c, root)
}

func TestLazyNestedUnionAllEmptyFirstLeafAdvancesOnce(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	var firstPrepares, secondPrepares, thirdPrepares atomic.Int32
	root := compileNestedLazyUnionAllTestScope(
		c,
		newPreparingLazyUnionAllLeaf(c, nil, &firstPrepares),
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 2, 2), &secondPrepares),
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 3), &thirdPrepares),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	require.NoError(t, root.MergeRun(c))
	require.Equal(t, int32(1), firstPrepares.Load())
	require.Equal(t, int32(1), secondPrepares.Load())
	require.Zero(t, thirdPrepares.Load())

	freeLazyUnionAllTestScope(c, root)
}

func TestLazyNestedUnionAllExhaustionStartsEveryLeafOnce(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	var firstPrepares, secondPrepares, thirdPrepares atomic.Int32
	root := compileNestedLazyUnionAllTestScope(
		c,
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 1), &firstPrepares),
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 2), &secondPrepares),
		newPreparingLazyUnionAllLeaf(c, newLazyUnionAllInt8Batch(c, 3), &thirdPrepares),
		nil,
	)
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	require.NoError(t, root.MergeRun(c))
	require.Equal(t, int32(1), firstPrepares.Load())
	require.Equal(t, int32(1), secondPrepares.Load())
	require.Equal(t, int32(1), thirdPrepares.Load())

	freeLazyUnionAllTestScope(c, root)
}

func TestLazyUnionAllLimitLeavesSecondBranchUnstarted(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	leftBatch := batch.NewWithSize(1)
	leftBatch.Vecs[0] = testutil.MakeInt8Vector([]int8{1, 1}, nil, c.proc.Mp())
	leftBatch.SetRowCount(2)
	rightBatch := batch.NewWithSize(1)
	rightBatch.Vecs[0] = testutil.MakeInt8Vector([]int8{2, 2}, nil, c.proc.Mp())
	rightBatch.SetRowCount(2)

	var leftCalls atomic.Int32
	var rightCalls atomic.Int32
	leftOp := colexec.NewMockOperator().WithBatchs([]*batch.Batch{leftBatch}).
		WithBatchCallback(func(int) { leftCalls.Add(1) })
	rightOp := colexec.NewMockOperator().WithBatchs([]*batch.Batch{rightBatch}).
		WithBatchCallback(func(int) { rightCalls.Add(1) })
	root := c.compileUnionAll(
		&planpb.Node{},
		[]*Scope{newLazyUnionAllLeaf(c, leftOp)},
		[]*Scope{newLazyUnionAllLeaf(c, rightOp)},
		true,
	)[0]
	root = c.compileLimit(&planpb.Node{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(1),
	}, []*Scope{root})[0]
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	require.NoError(t, root.MergeRun(c))
	require.Equal(t, int32(1), leftCalls.Load())
	require.Zero(t, rightCalls.Load())

	freeLazyUnionAllTestScope(c, root)
}

func TestLazyUnionAllStartsSecondBranchAfterFirstExhausts(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	rightBatch := batch.NewWithSize(1)
	rightBatch.Vecs[0] = testutil.MakeInt8Vector([]int8{2}, nil, c.proc.Mp())
	rightBatch.SetRowCount(1)

	var rightCalls atomic.Int32
	leftOp := colexec.NewMockOperator()
	rightOp := colexec.NewMockOperator().WithBatchs([]*batch.Batch{rightBatch}).
		WithBatchCallback(func(int) { rightCalls.Add(1) })
	root := c.compileUnionAll(
		&planpb.Node{},
		[]*Scope{newLazyUnionAllLeaf(c, leftOp)},
		[]*Scope{newLazyUnionAllLeaf(c, rightOp)},
		true,
	)[0]
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	require.NoError(t, root.MergeRun(c))
	require.Equal(t, int32(1), rightCalls.Load())

	freeLazyUnionAllTestScope(c, root)
}

func TestLazyUnionAllCancellationLeavesSecondBranchUnstarted(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	leftBatch := batch.NewWithSize(1)
	leftBatch.Vecs[0] = testutil.MakeInt8Vector([]int8{1}, nil, c.proc.Mp())
	leftBatch.SetRowCount(1)
	rightBatch := batch.NewWithSize(1)
	rightBatch.Vecs[0] = testutil.MakeInt8Vector([]int8{2}, nil, c.proc.Mp())
	rightBatch.SetRowCount(1)

	var rightCalls atomic.Int32
	leftOp := colexec.NewMockOperator().WithBatchs([]*batch.Batch{leftBatch}).
		WithBatchCallback(func(int) {
			if c.proc.Cancel != nil {
				c.proc.Cancel(context.Canceled)
			}
		})
	rightOp := colexec.NewMockOperator().WithBatchs([]*batch.Batch{rightBatch}).
		WithBatchCallback(func(int) { rightCalls.Add(1) })
	root := c.compileUnionAll(
		&planpb.Node{},
		[]*Scope{newLazyUnionAllLeaf(c, leftOp)},
		[]*Scope{newLazyUnionAllLeaf(c, rightOp)},
		true,
	)[0]
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()

	_ = root.MergeRun(c)
	require.Zero(t, rightCalls.Load())

	freeLazyUnionAllTestScope(c, root)
}

// With workers on other CNs only, a branch of a UNION ALL that must read on the
// coordinator is not on any node of the worker set. Its rows must reach every
// shuffle above all the same: a join on either side, and an aggregate that
// shuffles the join's output again, reuses its buckets, or reads the UNION ALL.
func TestShufflesKeepCoordinatorBranchOfUnionAll(t *testing.T) {
	sources := map[string]func() *planpb.Node{
		"foreign table": func() *planpb.Node { return foreignTestNode("select 1") },
		"literal":       func() *planpb.Node { return &planpb.Node{NodeType: planpb.Node_VALUE_SCAN} },
	}
	for source, newSource := range sources {
		for _, dop := range []int32{1, 4} {
			for _, plan := range []string{
				"probe", "build", "group above probe", "group above build",
				"reusing group above probe", "reusing group above build", "group",
			} {
				t.Run(fmt.Sprintf("%s %s dop %d", source, plan, dop), func(t *testing.T) {
					testCoordinatorBranchOfUnionAll(t, newSource(), plan, dop)
				})
			}
		}
	}
}

func testCoordinatorBranchOfUnionAll(t *testing.T, source *planpb.Node, plan string, dop int32) {
	c := newLazyUnionAllTestCompile(t)
	c.isPrepare = false
	c.proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) { return "", nil })
	c.execType = plan2.ExecTypeAP_MULTICN
	c.addr = "cn-local:6001"
	c.cnList = engine.Nodes{{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: int(dop)}}
	c.e = newStubEngineForGenerateNodes("testdb", "t")
	typ := planpb.Type{Id: int32(types.T_int64)}
	col := func(rel, pos int32) *planpb.Expr {
		return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rel, ColPos: pos, Name: "k"}}}
	}
	scan := func() *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "testdb", ObjName: "t"},
			TableDef: &planpb.TableDef{Name: "t", Cols: []*planpb.ColDef{{Name: "k", Typ: typ}, {Name: "v", Typ: typ}}}}
	}
	on, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "=", []*planpb.Expr{col(0, 0), col(1, 0)})
	require.NoError(t, err)
	const remote, local, union, other, joinID = 0, 1, 2, 3, 4
	nodes := []*planpb.Node{scan(), source, {NodeType: planpb.Node_UNION_ALL, Children: []int32{remote, local}}}
	want := map[int]map[string]int{remote: {"cn-remote:6001": 1}, local: {"cn-local:6001": 1}}
	if plan != "group" {
		children := []int32{other, union}
		if strings.HasSuffix(plan, "probe") {
			children = []int32{union, other}
		}
		nodes = append(nodes, scan(), &planpb.Node{NodeType: planpb.Node_JOIN, Children: children, OnList: []*planpb.Expr{on},
			SendMsgList: []planpb.MsgHeader{{MsgType: int32(message.MsgJoinMap), MsgTag: 1}}})
		want[other] = map[string]int{"cn-remote:6001": 1}
	}
	if strings.Contains(plan, "group") {
		key := int32(1) // not the key of the join
		if strings.HasPrefix(plan, "reusing") {
			key = 0
		}
		nodes = append(nodes, &planpb.Node{NodeType: planpb.Node_AGG, Children: []int32{int32(len(nodes) - 1)},
			GroupBy: []*planpb.Expr{col(0, key)}})
	}
	root := int32(len(nodes) - 1)
	for i, node := range nodes {
		node.NodeId = int32(i)
		node.ProjectList = []*planpb.Expr{col(0, 0), col(0, 1)}
		node.Stats = &planpb.Stats{Dop: dop, BlockNum: 1 << 10, Outcnt: 1 << 22, HashmapStats: &planpb.HashMapStats{}}
		if node.NodeType == planpb.Node_JOIN || node.NodeType == planpb.Node_AGG {
			node.Stats.HashmapStats = &planpb.HashMapStats{Shuffle: true,
				ShuffleType: planpb.ShuffleType_Hash, HashmapSize: 1 << 22}
		}
		if node.NodeType == planpb.Node_AGG {
			node.ProjectList = []*planpb.Expr{col(-1, 0)}
			if strings.HasPrefix(plan, "reusing") {
				node.Stats.HashmapStats.ShuffleMethod = planpb.ShuffleMethod_Reuse
			}
		}
	}
	c.pn = &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: nodes, Steps: []int32{root}}}}
	c.anal.qry = c.pn.GetQuery()

	scopes, err := c.compilePlanScope(0, root, nodes)
	require.NoError(t, err)
	got := map[int]map[string]int{} // by plan node, the scopes that read it on each CN
	for _, s := range requireConnectedScopes(t, scopes) {
		_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
			base := op.GetOperatorBase()
			if id := base.GetIdx(); want[id] != nil && base.NumChildren() == 0 && op.OpType() != vm.Merge {
				if got[id] == nil {
					got[id] = map[string]int{}
				}
				got[id][s.NodeInfo.Addr]++
			}
			return nil
		})
	}
	require.Equal(t, want, got)
}

// requireConnectedScopes returns all scopes of the trees. It checks that every
// receiver gets as many end signals from them as it waits for; with fewer it
// waits forever. A sender in the same CN gives one per worker. The result of a
// scope on another CN arrives as one stream.
func requireConnectedScopes(t *testing.T, roots []*Scope) []*Scope {
	var all []*Scope
	seen := map[*Scope]bool{}
	var visit func(s *Scope)
	visit = func(s *Scope) {
		require.False(t, seen[s], "a scope runs once")
		seen[s] = true
		all = append(all, s)
		for _, pre := range s.PreScopes {
			visit(pre)
		}
	}
	for _, s := range roots {
		visit(s)
	}
	local, remote := map[*process.WaitRegister][]*Scope{}, map[uuid.UUID][]*Scope{}
	for _, s := range all {
		switch op := s.RootOp.(type) {
		case *connector.Connector:
			local[op.Reg] = append(local[op.Reg], s)
		case *dispatch.Dispatch:
			for _, reg := range op.LocalRegs {
				local[reg] = append(local[reg], s)
			}
			for _, info := range op.RemoteRegs {
				remote[info.Uuid] = append(remote[info.Uuid], s)
			}
		}
	}
	for _, s := range all {
		byUUID := map[int]uuid.UUID{}
		for _, info := range s.RemoteReceivRegInfos {
			byUUID[info.Idx] = info.Uuid
		}
		for i, reg := range s.Proc.Reg.MergeReceivers {
			senders := local[reg]
			if id, ok := byUUID[i]; ok {
				senders = append(senders, remote[id]...)
			}
			ends := 0
			for _, sender := range senders {
				if sameExecutionNode(sender.NodeInfo, s.NodeInfo) {
					ends += max(1, sender.NodeInfo.Mcpu)
				} else {
					ends++
				}
			}
			require.Equal(t, max(1, reg.NilBatchCnt), ends, "end signals for receiver %d of a scope on %s", i, s.NodeInfo.Addr)
		}
	}
	return all
}

func TestShuffleJoinWithLazyUnionAllProbe(t *testing.T) {
	// Even a request to reuse the probe partition must leave the lazy
	// branch list intact when the join falls back to shuffle receivers.
	for _, method := range []planpb.ShuffleMethod{planpb.ShuffleMethod_Normal, planpb.ShuffleMethod_Reuse} {
		t.Run(method.String(), func(t *testing.T) {
			testShuffleJoinWithLazyUnionAllProbe(t, method)
		})
	}
}

func testShuffleJoinWithLazyUnionAllProbe(t *testing.T, method planpb.ShuffleMethod) {
	c := newLazyUnionAllTestCompile(t)
	defer c.proc.Free()
	c.execType = plan2.ExecTypeAP_ONECN
	c.addr = "local:6001"
	c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 1}}
	c.MessageBoard = message.NewMessageBoard()
	c.proc.SetMessageBoard(c.MessageBoard)
	defer c.MessageBoard.CloseAndDrain()

	// SELECT b.k FROM (SELECT 1 AS k UNION ALL SELECT 2 LIMIT 1) a
	// LEFT JOIN (SELECT 1 AS k) b ON a.k = b.k, with a one-bucket shuffle.
	scan := func(k int64) *planpb.Node {
		return &planpb.Node{
			NodeType:    planpb.Node_VALUE_SCAN,
			ProjectList: []*planpb.Expr{plan2.MakePlan2Int64ConstExprWithType(k)},
		}
	}
	union := &planpb.Node{
		NodeType:    planpb.Node_UNION_ALL,
		Children:    []int32{0, 1},
		Limit:       plan2.MakePlan2Uint64ConstExprWithType(1),
		ProjectList: []*planpb.Expr{makeMarkJoinTestColumn(0, 0, false)},
	}
	join := newShuffleJoinTestNode(1)
	join.JoinType = planpb.Node_LEFT
	join.Stats.HashmapStats.ShuffleMethod = method
	join.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 2}}
	join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 2}}
	join.Children = []int32{2, 3}
	join.ProjectList = []*planpb.Expr{makeMarkJoinTestColumn(1, 0, false)}
	nodes := []*planpb.Node{scan(1), scan(2), union, scan(1), join}
	for i, node := range nodes {
		node.NodeId = int32(i)
		if node.Stats == nil {
			node.Stats = &planpb.Stats{Dop: 1, HashmapStats: &planpb.HashMapStats{}}
		}
	}
	c.pn = &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: nodes, Steps: []int32{join.NodeId}}}}
	scopes, err := c.compilePlanScope(0, join.NodeId, nodes)
	require.NoError(t, err)
	defer ReleaseScopes(scopes)
	c.scopes = scopes
	defer c.FreeOperator()
	require.Len(t, scopes, 1)
	root := scopes[0]
	require.False(t, root.LazyPreScopes, "the join must start its build independently")
	lazy := 0
	for _, s := range requireConnectedScopes(t, scopes) {
		if s.LazyPreScopes {
			lazy++
			require.Len(t, s.PreScopes, 2, "only UNION ALL branches belong to the lazy scope")
		}
	}
	require.Equal(t, 1, lazy)

	var got []int64
	root.setRootOperator(output.NewArgument().WithFunc(func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil && bat.RowCount() > 0 {
			got = append(got, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
		}
		return nil
	}))
	ctx, cancel := context.WithTimeout(c.proc.GetTopContext(), 10*time.Second)
	defer cancel()
	c.proc.ReplaceTopCtx(ctx)
	c.InitPipelineContextToExecuteQuery()
	require.NoError(t, c.ensureAllocationAccountLifecycle(func(mpool.AllocationAccountTerminalSnapshot) {}))
	_, err = c.beginAllocationAccountAttempt()
	require.NoError(t, err)
	defer func() { require.NoError(t, c.finishAllocationAccountAttempt()) }()
	require.NoError(t, root.MergeRun(c))
	require.Equal(t, []int64{1}, got)
}

func TestMultiProbeBroadcastJoinWithLazyUnionAllProbe(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	c.execType = plan2.ExecTypeAP_MULTICN
	c.addr = "local:6001"
	c.cnList = engine.Nodes{
		{Id: "b", Addr: "cn-b:6001", Mcpu: 2},
		{Id: "c", Addr: "cn-c:6001", Mcpu: 3},
	}
	ctrl := gomock.NewController(t)
	db := mock_frontend.NewMockDatabase(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "testdb", gomock.Any()).Return(db, nil).Times(2)
	for _, name := range []string{"fact", "dimension"} {
		db.EXPECT().Relation(gomock.Any(), name, gomock.Any()).Return(newStubRelation(name), nil)
	}
	c.e = eng

	// SELECT p.k FROM ((SELECT 1 AS k UNION ALL SELECT 2 LIMIT 1)
	// UNION ALL SELECT k FROM fact) p JOIN dimension d ON p.k = d.k.
	value := func(k int64) *planpb.Node {
		return &planpb.Node{
			NodeType:    planpb.Node_VALUE_SCAN,
			ProjectList: []*planpb.Expr{plan2.MakePlan2Int64ConstExprWithType(k)},
		}
	}
	scan := func(name string) *planpb.Node {
		col := makeMarkJoinTestColumn(0, 0, false)
		return &planpb.Node{
			NodeType:    planpb.Node_TABLE_SCAN,
			ObjRef:      &planpb.ObjectRef{SchemaName: "testdb", ObjName: name},
			TableDef:    &planpb.TableDef{Name: name, Cols: []*planpb.ColDef{{Name: "k", Typ: col.Typ}}},
			ProjectList: []*planpb.Expr{col},
			Stats:       &planpb.Stats{BlockNum: int32(plan2.BlockThresholdForOneCN + 1), Dop: 2, HashmapStats: &planpb.HashMapStats{}},
		}
	}
	union := func(left, right int32) *planpb.Node {
		return &planpb.Node{
			NodeType:    planpb.Node_UNION_ALL,
			Children:    []int32{left, right},
			ProjectList: []*planpb.Expr{makeMarkJoinTestColumn(0, 0, false)},
		}
	}
	inner := union(0, 1)
	inner.Limit = plan2.MakePlan2Uint64ConstExprWithType(1)
	outer := union(2, 3)
	join := newShuffleJoinTestNode(1)
	join.Stats.HashmapStats.Shuffle = false
	join.Children = []int32{4, 5}
	join.ProjectList = outer.ProjectList
	nodes := []*planpb.Node{value(1), value(2), inner, scan("fact"), outer, scan("dimension"), join}
	for i, node := range nodes {
		node.NodeId = int32(i)
		if node.Stats == nil {
			node.Stats = &planpb.Stats{Dop: 1, HashmapStats: &planpb.HashMapStats{}}
		}
	}
	c.pn = &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: nodes, Steps: []int32{join.NodeId}}}}

	joined, err := c.compilePlanScope(0, join.NodeId, nodes)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, probe := range joined {
			probe.FreeOperator(c)
		}
		ReleaseScopes(joined)
	})
	require.Len(t, joined, 3)
	for i, remote := range joined[1:] {
		require.Equal(t, Remote, remote.Magic)
		require.Equal(t, c.cnList[i].Addr, remote.NodeInfo.Addr)
		require.Equal(t, vm.HashJoin, remote.RootOp.OpType())
		require.Len(t, remote.PreScopes, 1, "only the local build is added to a remote scan")
	}

	owner := joined[0]
	require.Equal(t, c.addr, owner.NodeInfo.Addr)
	require.False(t, owner.LazyPreScopes, "the coordinator probe must start Dispatch and HashBuild outside lazy branch admission")
	require.Equal(t, vm.HashJoin, owner.RootOp.OpType())
	require.Len(t, owner.PreScopes, 3)
	lazy := owner.PreScopes[0]
	require.True(t, lazy.LazyPreScopes)
	require.Len(t, lazy.PreScopes, 2)
	require.Len(t, lazy.Proc.Reg.MergeReceivers, 2)
	for i, branch := range lazy.PreScopes {
		conn := branch.RootOp.(*connector.Connector)
		require.Same(t, lazy.Proc.Reg.MergeReceivers[i], conn.Reg)
		require.Len(t, branch.PreScopes, 1)
		require.Same(t, nodes[i], branch.PreScopes[0].DataSource.node, "the lazy branch order follows the logical UNION")
	}
	sequentialUnions := 0
	require.NoError(t, vm.HandleAllOp(lazy.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if union, ok := op.(*unionall.UnionAll); ok && union.SequentialBranches != 0 {
			require.Equal(t, 2, union.SequentialBranches)
			sequentialUnions++
		}
		require.NotEqual(t, vm.HashJoin, op.OpType())
		return nil
	}))
	require.Equal(t, 1, sequentialUnions)
	require.Len(t, owner.Proc.Reg.MergeReceivers, 1)
	require.Same(t, owner.Proc.Reg.MergeReceivers[0], lazy.RootOp.(*connector.Connector).Reg)
	sender := owner.PreScopes[1].RootOp.(*dispatch.Dispatch)
	localBuild := owner.PreScopes[2]
	hash := localBuild.RootOp.(*hashbuild.HashBuild)
	require.EqualValues(t, 1, hash.JoinMapRefCnt)
	require.Len(t, sender.LocalRegs, 1)
	require.Same(t, localBuild.Proc.Reg.MergeReceivers[0], sender.LocalRegs[0])
	require.Len(t, sender.RemoteRegs, 2)
	requireConnectedScopes(t, joined)
}

// Every pipeline is in exactly one group, also when its node is not a worker.
func TestMergeScopesByStageNodesKeepsScopesOfOtherNodes(t *testing.T) {
	c := NewMockCompile(t)
	c.anal = &AnalyzeModule{qry: &planpb.Query{}}
	newScopeOn := func(addr string) *Scope {
		s := newScope(Remote)
		s.NodeInfo = engine.Node{Addr: addr, Mcpu: 1}
		s.setRootOperator(colexec.NewMockOperator())
		return s
	}
	remote, local1, local2 := newScopeOn("cn-remote:6001"), newScopeOn("cn-local:6001"), newScopeOn("cn-local:6001")
	groups := c.mergeScopesByStageNodes([]*Scope{local1, remote, local2},
		engine.Nodes{{Addr: "cn-remote:6001", Mcpu: 8}, {Addr: "cn-idle:6001", Mcpu: 8}})
	require.Len(t, groups, 2)
	require.Equal(t, "cn-remote:6001", groups[0].NodeInfo.Addr)
	require.Equal(t, []*Scope{remote}, groups[0].PreScopes)
	require.Equal(t, "cn-local:6001", groups[1].NodeInfo.Addr)
	require.Equal(t, []*Scope{local1, local2}, groups[1].PreScopes)
}

func TestMembershipShuffleBoundsUnionAllFeeders(t *testing.T) {
	for _, kind := range []planpb.Node_JoinType{planpb.Node_SEMI, planpb.Node_ANTI} {
		for _, tc := range []struct{ branches, feeders int }{{2, 2}, {3, 1}} {
			t.Run(fmt.Sprintf("%s/%d", kind, tc.branches), func(t *testing.T) {
				c := newLazyUnionAllTestCompile(t)
				defer c.proc.Free()
				c.execType = plan2.ExecTypeAP_ONECN
				c.addr = "cn-local:6001"
				c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 2}}
				c.e = newStubEngineForGenerateNodes("testdb", "t")

				// A two-worker scan and one or two serial inputs. Serial inputs
				// alone would be merged by the generic shuffle fallback.
				typ := types.T_int64.ToType().PlanType()
				nodes := nestedUnionAllPlanNodes(false)[:2*tc.branches-1]
				nodes[0] = &planpb.Node{NodeType: planpb.Node_TABLE_SCAN,
					ObjRef:   &planpb.ObjectRef{SchemaName: "testdb", ObjName: "t"},
					TableDef: &planpb.TableDef{Name: "t", Cols: []*planpb.ColDef{{Name: "k", Typ: typ}}}}
				join := newShuffleJoinTestNode(2)
				join.JoinType = kind
				join.Stats.HashmapStats.ShuffleMethod = planpb.ShuffleMethod_Normal
				join.Children = []int32{int32(len(nodes) - 1), int32(len(nodes))}
				nodes = append(nodes, &planpb.Node{NodeType: planpb.Node_VALUE_SCAN}, join)
				for i, n := range nodes {
					n.NodeId = int32(i)
					n.ProjectList = []*planpb.Expr{plan2.GetColExpr(typ, 0, 0)}
					if n != join {
						n.Stats = &planpb.Stats{Dop: 2, HashmapStats: &planpb.HashMapStats{}}
					}
				}
				c.pn = &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: nodes, Steps: []int32{join.NodeId}}}}
				scopes, err := c.compilePlanScope(0, join.NodeId, nodes)
				require.NoError(t, err)
				defer ReleaseScopes(scopes)
				c.scopes = scopes
				defer c.FreeOperator()
				requireConnectedScopes(t, scopes)
				require.Len(t, scopes, 2)
				for _, s := range scopes {
					require.Len(t, s.Proc.Reg.MergeReceivers, tc.feeders)
				}
			})
		}
	}
}

// Every pipeline of a shuffle join's input shuffles its own rows, also the
// branches of a UNION ALL on the build side. Merged into one stream, a single
// thread would shuffle the whole input.
func TestShuffleJoinKeepsInputPipelinesApart(t *testing.T) {
	const apart, merged = 3, 1
	for _, test := range []struct {
		name     string
		joinType planpb.Node_JoinType
		dop      int32
		exec     plan2.ExecType
		edit     func(union *planpb.Node)
		probe    int // pipelines that shuffle the probe input, a UNION ALL of three scans
		build    int // the same for the build input
	}{
		{name: "INNER", dop: 4, exec: plan2.ExecTypeAP_ONECN, probe: apart, build: apart},
		{name: "LEFT keeps one stream per UNION ALL", joinType: planpb.Node_LEFT, dop: 4,
			exec: plan2.ExecTypeAP_ONECN, probe: merged, build: merged},
		{name: "more pipelines than workers", dop: 2, exec: plan2.ExecTypeAP_ONECN, probe: merged, build: merged},
		{name: "TP", dop: 4, exec: plan2.ExecTypeTP, probe: merged, build: merged},
		{name: "LIMIT on the UNION ALL", dop: 4, exec: plan2.ExecTypeAP_ONECN, probe: merged, build: merged,
			edit: func(union *planpb.Node) { union.Limit = plan2.MakePlan2Uint64ConstExprWithType(1) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newLazyUnionAllTestCompile(t)
			c.execType = test.exec
			c.addr = "cn-local:6001"
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: int(test.dop)}}
			typ := planpb.Type{Id: int32(types.T_int64)}
			col := func(rel int32) *planpb.Expr {
				return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rel}}}
			}
			on, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "=", []*planpb.Expr{col(0), col(1)})
			require.NoError(t, err)
			probe, build := nestedUnionAllPlanNodes(false), nestedUnionAllPlanNodes(false)
			for _, node := range build {
				for i := range node.Children {
					node.Children[i] += int32(len(probe))
				}
			}
			probeID, buildID, joinID := len(probe)-1, len(probe)+len(build)-1, len(probe)+len(build)
			nodes := append(append(probe, build...), &planpb.Node{
				NodeType: planpb.Node_JOIN, JoinType: test.joinType, Children: []int32{int32(probeID), int32(buildID)},
				OnList:      []*planpb.Expr{on},
				SendMsgList: []planpb.MsgHeader{{MsgType: int32(message.MsgJoinMap), MsgTag: 1}}})
			for i, node := range nodes {
				node.NodeId = int32(i)
				node.ProjectList = []*planpb.Expr{col(0)}
				node.Stats = &planpb.Stats{Dop: test.dop, HashmapStats: &planpb.HashMapStats{}}
			}
			nodes[joinID].Stats.HashmapStats = &planpb.HashMapStats{Shuffle: true,
				ShuffleType: planpb.ShuffleType_Hash, HashmapSize: 1 << 22}
			if test.edit != nil {
				test.edit(nodes[probeID])
				test.edit(nodes[buildID])
			}
			c.pn = &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: nodes, Steps: []int32{int32(joinID)}}}}

			scopes, err := c.compilePlanScope(0, int32(joinID), nodes)
			require.NoError(t, err)
			shuffles := map[int]int{} // by the UNION ALL whose rows are shuffled
			var visit func(s *Scope) int
			visit = func(s *Scope) int {
				union := -1
				for _, pre := range s.PreScopes {
					if id := visit(pre); id >= 0 {
						union = id
					}
				}
				shuffle := false
				_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
					if id := op.GetOperatorBase().GetIdx(); id == probeID || id == buildID {
						union = id
					}
					shuffle = shuffle || op.OpType() == vm.Shuffle
					return nil
				})
				if !shuffle {
					return union
				}
				shuffles[union]++
				return -1
			}
			for _, s := range scopes {
				visit(s)
			}
			require.Equal(t, map[int]int{probeID: test.probe, buildID: test.build}, shuffles)
			for _, s := range scopes {
				s.FreeOperator(c)
				s.release()
			}
			c.proc.Free()
		})
	}
}

// With workers on other CNs only, a branch of a UNION ALL that must read on the
// coordinator is not on any node of the worker set. On the build side of a
// shuffled INNER join its rows must reach the join all the same.
func TestShuffleJoinKeepsCoordinatorBranchOfBuildUnion(t *testing.T) {
	for _, dop := range []int32{1, 4} {
		t.Run(fmt.Sprintf("dop %d", dop), func(t *testing.T) {
			c := newLazyUnionAllTestCompile(t)
			c.isPrepare = false
			c.proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) { return "", nil })
			c.execType = plan2.ExecTypeAP_MULTICN
			c.addr = "cn-local:6001"
			c.cnList = engine.Nodes{{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: int(dop)}}
			c.e = newStubEngineForGenerateNodes("testdb", "t")
			typ := planpb.Type{Id: int32(types.T_int64)}
			col := func(rel int32) *planpb.Expr {
				return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rel, Name: "k"}}}
			}
			scan := func() *planpb.Node {
				return &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "testdb", ObjName: "t"},
					TableDef: &planpb.TableDef{Name: "t", Cols: []*planpb.ColDef{{Name: "k", Typ: typ}}}}
			}
			on, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "=", []*planpb.Expr{col(0), col(1)})
			require.NoError(t, err)
			const remote, local, union, other, joinID = 0, 1, 2, 3, 4
			nodes := []*planpb.Node{scan(), foreignTestNode("select 1"),
				{NodeType: planpb.Node_UNION_ALL, Children: []int32{remote, local}}, scan(),
				{NodeType: planpb.Node_JOIN, Children: []int32{other, union}, OnList: []*planpb.Expr{on},
					SendMsgList: []planpb.MsgHeader{{MsgType: int32(message.MsgJoinMap), MsgTag: 1}}}}
			for i, node := range nodes {
				node.NodeId = int32(i)
				node.ProjectList = []*planpb.Expr{col(0)}
				node.Stats = &planpb.Stats{Dop: dop, BlockNum: 1 << 10, Outcnt: 1 << 22, HashmapStats: &planpb.HashMapStats{}}
			}
			nodes[joinID].Stats.HashmapStats = &planpb.HashMapStats{Shuffle: true,
				ShuffleType: planpb.ShuffleType_Hash, HashmapSize: 1 << 22}
			c.pn = &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: nodes, Steps: []int32{joinID}}}}
			c.anal.qry = c.pn.GetQuery()

			scopes, err := c.compilePlanScope(0, joinID, nodes)
			require.NoError(t, err)
			sources := map[int]map[string]int{} // by plan node, the scopes that read it on each CN
			seen := map[*Scope]bool{}
			var visit func(s *Scope)
			visit = func(s *Scope) {
				require.False(t, seen[s], "a scope runs once")
				seen[s] = true
				_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
					if id := op.GetOperatorBase().GetIdx(); (id == remote || id == local || id == other) && op.GetOperatorBase().NumChildren() == 0 {
						if sources[id] == nil {
							sources[id] = map[string]int{}
						}
						sources[id][s.NodeInfo.Addr]++
					}
					return nil
				})
				for _, pre := range s.PreScopes {
					visit(pre)
				}
			}
			for _, s := range scopes {
				visit(s)
			}
			require.Equal(t, map[int]map[string]int{
				remote: {"cn-remote:6001": 1}, local: {"cn-local:6001": 1}, other: {"cn-remote:6001": 1}}, sources)
		})
	}
}
