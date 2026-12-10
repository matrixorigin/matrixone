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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dedupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// A node's input rows sum the rows of its operators flagged IsFirst
// (applyOpStatsToNode). Each input stream must therefore be counted by exactly
// one operator: either at its source, before any redistribution, or by the
// operator that consumes it (the join for the probe, the build for the build).

// countedAtSource counts the operators of node idx in s's own operator chain
// that count the stream as input, leaving out the stream's consumers.
func countedAtSource(s *Scope, idx int) int {
	n := 0
	var walk func(op vm.Operator)
	walk = func(op vm.Operator) {
		if op == nil {
			return
		}
		base := op.GetOperatorBase()
		switch op.(type) {
		case *hashjoin.HashJoin, *hashbuild.HashBuild:
		default:
			if base.Idx == idx && base.IsFirst {
				n++
			}
		}
		for i := 0; i < base.NumChildren(); i++ {
			walk(base.GetChildren(i))
		}
	}
	walk(s.RootOp)
	return n
}

// countedByConsumer returns 1 if the consumers of type T of node idx count
// their input, 0 if not; every parallel copy must agree.
func countedByConsumer[T vm.Operator](t *testing.T, scopes []*Scope, idx int) int {
	var flags []bool
	seen := map[*Scope]bool{}
	var walkOp func(op vm.Operator)
	walkOp = func(op vm.Operator) {
		if op == nil {
			return
		}
		base := op.GetOperatorBase()
		if _, ok := op.(T); ok && base.Idx == idx {
			flags = append(flags, base.IsFirst)
		}
		for i := 0; i < base.NumChildren(); i++ {
			walkOp(base.GetChildren(i))
		}
	}
	var walkScope func(s *Scope)
	walkScope = func(s *Scope) {
		if s == nil || seen[s] {
			return
		}
		seen[s] = true
		walkOp(s.RootOp)
		for _, pre := range s.PreScopes {
			walkScope(pre)
		}
	}
	for _, s := range scopes {
		walkScope(s)
	}
	require.NotEmpty(t, flags, "no consumer of node %d", idx)
	for _, f := range flags[1:] {
		require.Equal(t, flags[0], f, "parallel consumers disagree")
	}
	if flags[0] {
		return 1
	}
	return 0
}

func TestShuffleJoinCountsEachInputStreamOnce(t *testing.T) {
	const dop = int32(4)
	const nodeIdx = 7
	oneCN := engine.Nodes{{Id: "cn1", Addr: "cn1:6001", Mcpu: int(dop)}}
	twoCN := engine.Nodes{{Id: "cn1", Addr: "cn1:6001", Mcpu: int(dop)}, {Id: "cn2", Addr: "cn2:6001", Mcpu: int(dop)}}
	for _, tc := range []struct {
		name   string
		nodes  engine.Nodes
		method plan.ShuffleMethod
		// probes returns the probe input scopes; build is one scope.
		probes func(t *testing.T) []*Scope
		build  func(t *testing.T) *Scope
	}{
		{"local", oneCN, plan.ShuffleMethod_Normal,
			func(t *testing.T) []*Scope { return []*Scope{newShuffleJoinTestScope(t, oneCN[0], int(dop))} },
			func(t *testing.T) *Scope { return newShuffleJoinTestScope(t, oneCN[0], int(dop)) }},
		{"local reusing the probe partition", oneCN, plan.ShuffleMethod_Reuse,
			func(t *testing.T) []*Scope { return []*Scope{newShuffleJoinTestScope(t, oneCN[0], int(dop))} },
			func(t *testing.T) *Scope { return newShuffleJoinTestScope(t, oneCN[0], int(dop)) }},
		{"distributed", twoCN, plan.ShuffleMethod_Normal,
			func(t *testing.T) []*Scope { return []*Scope{newShuffleJoinTestScope(t, twoCN[0], 1)} },
			func(t *testing.T) *Scope { return newShuffleJoinTestScope(t, twoCN[1], 1) }},
		{"distributed reusing the probe partition", twoCN, plan.ShuffleMethod_Reuse,
			func(t *testing.T) []*Scope {
				// One Mcpu=1 scope per global bucket, ordered by CN.
				ss := make([]*Scope, 0, len(twoCN)*int(dop))
				for i := 0; i < len(twoCN)*int(dop); i++ {
					ss = append(ss, newShuffleJoinTestScope(t, twoCN[i/int(dop)], 1))
				}
				return ss
			},
			func(t *testing.T) *Scope { return newShuffleJoinTestScope(t, twoCN[1], 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, tc.nodes)
			if len(tc.nodes) > 1 {
				c.execType = plan2.ExecTypeAP_MULTICN
			}
			// setAnalyzeCurrent opens the node before its operators are built.
			c.anal.curNodeIdx, c.anal.isFirst = nodeIdx, true
			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = tc.method
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			probes, build := tc.probes(t), tc.build(t)

			result := c.compileShuffleJoin(node, left, right, probes, []*Scope{build})

			byJoin := countedByConsumer[*hashjoin.HashJoin](t, result, nodeIdx)
			byBuild := countedByConsumer[*hashbuild.HashBuild](t, result, nodeIdx)
			for i, p := range probes {
				require.Equal(t, 1, countedAtSource(p, nodeIdx)+byJoin,
					"probe partition %d is counted once", i)
			}
			require.Equal(t, 1, countedAtSource(build, nodeIdx)+byBuild, "the build stream is counted once")
			require.False(t, c.anal.isFirst, "the node's first flag is consumed")
		})
	}
}

func TestLocalShuffleGroupCountsItsInputOnce(t *testing.T) {
	const nodeIdx = 5
	c := newCompileForShuffleGroupTest(t)
	c.anal.curNodeIdx, c.anal.isFirst = nodeIdx, true
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 16)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	groupOp, ok := result[0].RootOp.(*group.Group)
	require.True(t, ok, "the local shuffle path")
	require.True(t, groupOp.GetOperatorBase().IsFirst, "the group consumes every shuffled row")
	shuffleOp, ok := groupOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.False(t, shuffleOp.GetOperatorBase().IsFirst)
	require.False(t, c.anal.isFirst, "a later operator of the node must not count the input again")
}

// A sink is the root of its own step, so nothing above it marks its
// operator last; without the flag its output rows are dropped.
func TestSinkStepCountsItsOutput(t *testing.T) {
	c := NewMockCompile(t)
	c.anal = &AnalyzeModule{}
	input := newScope(Normal)
	input.NodeInfo.Mcpu = 1
	input.Proc = c.proc.NewNoContextChildProc(0)
	input.setRootOperator(colexec.NewMockOperator())
	qry := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_SINK}},
	}

	compiled, err := c.compileSteps(qry, []*Scope{input}, 0)

	require.NoError(t, err)
	require.Len(t, compiled, 1)
	require.True(t, compiled[0].RootOp.GetOperatorBase().IsLast)
}

// A scope with more than one worker runs duplicates of its operators. A
// duplicate that loses its node identity charges its time to node 0 and drops
// its input rows, as the shuffle builds of TPC-H Q9 did.
func TestDupOperatorKeepsAnalyzeIdentity(t *testing.T) {
	for _, op := range []vm.Operator{
		hashbuild.NewArgument(),
		dedupjoin.NewArgument(),
		hashjoin.NewArgument(),
		group.NewArgument(),
		shuffle.NewArgument(),
	} {
		op.GetOperatorBase().SetAnalyzeControl(7, true)
		op.GetOperatorBase().IsLast = true

		dup := dupOperator(op, 1, 4)

		base := dup.GetOperatorBase()
		require.Equal(t, 7, base.Idx, "%T", op)
		require.True(t, base.IsFirst, "%T", op)
		require.True(t, base.IsLast, "%T", op)
		require.Equal(t, int32(1), base.ParallelID, "%T", op)
		require.Equal(t, int32(4), base.MaxParallel, "%T", op)
	}
}

// A recursive CTE's MergeCTE pulls the anchor and every recursive member
// through its own analyzer, so it alone counts the node's input. Its merge
// receivers count nothing, but their time belongs to the CTE node, not node 0.
func TestRecursiveCTECountsItsInputOnce(t *testing.T) {
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
	c.stepRegs = make(map[int32][][2]int32)
	const cteIdx = 3
	query := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_SINK},
		{NodeType: plan.Node_SINK, RecursiveSink: true},
		{NodeType: plan.Node_SINK, RecursiveSink: true},
		{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1, 2}},
	}, Steps: []int32{0, 1, 2}}
	c.anal = &AnalyzeModule{qry: query}
	require.NoError(t, c.compileSinkScan(query, cteIdx))

	scopes, err := c.compilePlanScope(2, cteIdx, query.Nodes)
	require.NoError(t, err)
	t.Cleanup(func() { ReleaseScopes(scopes) })
	require.Len(t, scopes, 1)

	var cte *mergecte.MergeCTE
	receivers := 0
	require.NoError(t, vm.HandleAllOp(scopes[0].RootOp, func(_ vm.Operator, op vm.Operator) error {
		base := op.GetOperatorBase()
		require.Equal(t, cteIdx, base.Idx, "%T", op)
		switch v := op.(type) {
		case *mergecte.MergeCTE:
			cte = v
		case *merge.Merge:
			receivers++
			require.False(t, base.IsFirst, "a merge receiver must not count the input again")
		}
		return nil
	}))
	require.NotNil(t, cte)
	require.Equal(t, 2, receivers, "one receiver for the anchor, one for the recursive members")
	require.True(t, cte.IsFirst, "MergeCTE counts the anchor and recursive rows")
	require.False(t, c.anal.isFirst, "a later operator of the node must not count the input again")
}
