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
	"cmp"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	windowop "github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// Exercise placement and lowering independently of logical join eligibility.
func (c *Compile) compileShuffleJoin(node, left, right *plan.Node, probe, build []*Scope) []*Scope {
	pin := cmp.Or(c.inputDependencies(probe).pinned, c.inputDependencies(build).pinned)
	p := c.planShuffleJoin(node, left, right, probe, build, pin, false)
	return c.lowerShuffleJoin(node, left, right, probe, build, *p, false)
}

func (c *Compile) shuffleJoinStageNodes(probe, build []*Scope) (engine.Nodes, bool) {
	pin := cmp.Or(c.inputDependencies(probe).pinned, c.inputDependencies(build).pinned)
	return c.shuffleReceivers(probe, build, pin)
}

func sinkScanDependencyNode(scopes []*Scope) (engine.Node, bool) {
	if pin := new(Compile).inputDependencies(scopes).pinned; pin != nil {
		return *pin, true
	}
	return engine.Node{}, false
}

func scopesContainOperator(scopes []*Scope, target vm.OpType) bool {
	return walkScopes(scopes, func(s *Scope) bool {
		found := false
		_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
			found = found || op.OpType() == target
			return nil
		})
		return found
	})
}

func (c *Compile) newShuffleJoinScopeList(
	probeScopes, buildScopes []*Scope,
	node *plan.Node,
) []*Scope {
	return c.newShuffleJoinScopeListAt(
		probeScopes, buildScopes, node, c.shuffleStageNodes(probeScopes), false)
}

func (c *Compile) newShuffleJoinScopeListAt(
	probeScopes, buildScopes []*Scope,
	node *plan.Node,
	cnlist engine.Nodes,
	attachRemoteSources bool,
) []*Scope {
	return c.newShuffleJoinScopeListAtSides(
		probeScopes, buildScopes, node, *c.distributedJoinPlacement(node, probeScopes, cnlist, attachRemoteSources, true))
}

func TestBroadcastJoinInputColocation(t *testing.T) {
	nodes := engine.Nodes{{Id: "local", Addr: "local:6001", Mcpu: 1}, {Id: "remote", Addr: "remote:6001", Mcpu: 1}, {Id: "other", Addr: "other:6001", Mcpu: 1}}
	for _, tc := range []struct {
		name                      string
		probe, build, probeCPU    int
		sink, multiple, wantLocal bool
	}{
		{name: "already local", wantLocal: true},
		{name: "local parallel sink", probeCPU: 4, sink: true},
		{name: "multiple local sink probes", sink: true, multiple: true},
		{name: "same remote", probe: 1, build: 1},
		{name: "remote build local probe", build: 1, wantLocal: true},
		{name: "different remote build", probe: 1, build: 2, wantLocal: true},
		{name: "relocatable local build", probe: 1},
		{name: "local sink build", probe: 1, sink: true, wantLocal: true},
		{name: "local sink multiple probes", probe: 1, sink: true, multiple: true, wantLocal: true},
		{name: "ordinary distributed probes", probe: 1, build: 2, multiple: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, nodes)
			makeScope := func(index int, sink bool) *Scope {
				s := newScope(Remote)
				if index == 0 {
					s.Magic = Merge
				}
				s.NodeInfo = scopeNodeWithMcpu(nodes[index], 1)
				s.Proc = c.proc.NewNoContextChildProc(0)
				s.setRootOperator(merge.NewArgument().WithSinkScan(sink))
				return s
			}
			probe := []*Scope{makeScope(tc.probe, false)}
			build := []*Scope{makeScope(tc.build, tc.sink)}
			defer func() { ReleaseScopes(probe); ReleaseScopes(build) }()
			if tc.multiple {
				probe = append(probe, makeScope(tc.probe, false))
			}
			if tc.probeCPU != 0 {
				probe[0].NodeInfo.Mcpu = tc.probeCPU
			}
			oldProbe, oldBuild := probe[0], build[0]
			oldProbeCount, oldCPU := len(probe), probe[0].NodeInfo.Mcpu
			probe, build = c.colocateBroadcastJoinInputs(probe, build, c.inputDependencies(build).pinned != nil)
			if tc.wantLocal {
				require.True(t, c.scopesRunOnCoordinator(probe))
				require.True(t, c.scopesRunOnCoordinator(build))
				if tc.probe != 0 {
					require.Contains(t, probe[0].PreScopes, oldProbe)
				}
				if tc.build != 0 {
					require.Contains(t, build[0].PreScopes, oldBuild)
				}
			} else {
				require.Len(t, probe, oldProbeCount)
				require.Equal(t, oldCPU, probe[0].NodeInfo.Mcpu)
				require.Same(t, oldProbe, probe[0])
				require.Same(t, oldBuild, build[0])
			}
		})
	}
}

func TestForcedBroadcastJoinColocatesFinalProbeAndBuild(t *testing.T) {
	nodes := engine.Nodes{{Id: "local", Addr: "local:6001", Mcpu: 1}, {Id: "remote", Addr: "remote:6001", Mcpu: 1}}
	for _, tc := range []struct {
		name      string
		joinType  plan.Node_JoinType
		right     bool
		forced    bool
		localSink bool
	}{
		{"full outer", plan.Node_OUTER, true, true, false},
		{"right", plan.Node_RIGHT, true, true, false},
		{"full outer local sink", plan.Node_OUTER, true, true, true},
		{"right dedup", plan.Node_DEDUP, true, true, false},
		{"left dedup", plan.Node_DEDUP, false, true, false},
		{"inner control", plan.Node_INNER, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, nodes)
			probes := []*Scope{newShuffleJoinTestScope(t, nodes[1], 1), newShuffleJoinTestScope(t, nodes[1], 1)}
			build := newShuffleJoinTestScope(t, nodes[1], 1)
			if tc.localSink {
				build = newShuffleJoinTestScope(t, nodes[0], 1)
				build.setRootOperator(merge.NewArgument().WithSinkScan(true))
			}
			node := newShuffleJoinTestNode(1)
			node.JoinType = tc.joinType
			node.IsRightJoin = tc.right
			if tc.joinType == plan.Node_DEDUP {
				node.DedupJoinCtx = &plan.DedupJoinCtx{}
			}
			node.Stats.HashmapStats.Shuffle = false
			node.OnList = []*plan.Expr{makeMarkJoinTestCondition(t, "=", 0, true)}
			left := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(0, 0, true)}}
			right := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(1, 0, true)}}
			result := c.compileJoin(node, left, right, probes, []*Scope{build})
			defer ReleaseScopes(result)
			if !tc.forced {
				require.Len(t, result, len(probes))
				require.Equal(t, nodes[1].Addr, result[0].NodeInfo.Addr)
				return
			}
			require.Len(t, result, 1)
			require.Equal(t, nodes[0].Addr, result[0].NodeInfo.Addr)
			require.Equal(t, nodes[0].Addr, result[0].PreScopes[len(result[0].PreScopes)-1].NodeInfo.Addr)
			require.IsType(t, &hashbuild.HashBuild{}, result[0].PreScopes[len(result[0].PreScopes)-1].RootOp)
			if !tc.localSink {
				require.Equal(t, nodes[1].Addr, build.NodeInfo.Addr, "scan remains remote")
			}
			for _, probe := range probes {
				require.Equal(t, nodes[1].Addr, probe.NodeInfo.Addr, "probe scan remains remote")
			}
		})
	}
}

func TestCompileJoinKeepsWindowStageLocal(t *testing.T) {
	for _, side := range []string{"probe", "build"} {
		t.Run(side, func(t *testing.T) {
			nodes := engine.Nodes{{Addr: "local:6001", Mcpu: 1}, {Addr: "remote:6001", Mcpu: 1}}
			c := newCompileForShuffleJoinTest(t, nodes)
			probeScan := newRemoteMergeInputForTest(c, nodes[1], 0)
			buildScan := newRemoteMergeInputForTest(c, nodes[1], 0)
			probe, build := []*Scope{probeScan}, []*Scope{buildScan}
			if side == "probe" {
				probe = c.compileWin(newRowNumberWindowNodeForTest(), probe)
			} else {
				build = c.compileWin(newRowNumberWindowNodeForTest(), build)
			}
			node := newShuffleJoinTestNode(2)
			node.OnList = []*plan.Expr{makeMarkJoinTestCondition(t, "=", 0, true)}
			left := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(0, 0, true)}}
			right := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(1, 0, true)}}
			result := c.compileJoin(node, left, right, probe, build)
			defer ReleaseScopes(result)
			require.Len(t, result, 1)
			require.False(t, node.Stats.HashmapStats.Shuffle)
			require.True(t, c.scopesRunOnCoordinator(result))
			require.True(t, scopesContainOperator(result, vm.Window))
			require.Equal(t, nodes[1].Addr, probeScan.NodeInfo.Addr)
			require.Equal(t, nodes[1].Addr, buildScan.NodeInfo.Addr)
		})
	}
}

func TestJoinWindowStagePlacement(t *testing.T) {
	nodes := engine.Nodes{{Id: "local", Addr: "local:6001", Mcpu: 1}, {Id: "remote", Addr: "remote:6001", Mcpu: 1}}
	c := newCompileForShuffleJoinTest(t, nodes)
	makeScope := func(index int) *Scope {
		s := newScope(Remote)
		s.NodeInfo = scopeNodeWithMcpu(nodes[index], 1)
		s.Proc = c.proc.NewNoContextChildProc(0)
		s.setRootOperator(merge.NewArgument())
		return s
	}
	local, remote, parallel := makeScope(0), makeScope(1), makeScope(0)
	parallel.NodeInfo.Mcpu = 4
	defer ReleaseScopes([]*Scope{local, remote, parallel})
	node := newShuffleJoinTestNode(1)
	node.Stats.HashmapStats.Shuffle = false
	require.False(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{remote}).gather)
	local.setRootOperator(windowop.NewArgument())
	require.False(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{local}).gather)
	require.False(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{parallel}, []*Scope{local}).gather)
	require.True(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{remote}).gather)
	require.True(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{remote}, []*Scope{local}).gather)
	node.Stats.HashmapStats.Shuffle = true
	require.True(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{local}).gather)
	c.cnList = nodes[:1]
	choice := c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{local})
	require.False(t, choice.gather)
	require.NotNil(t, choice.shuffle)
	require.True(t, choice.shuffle.layout.reuseProbe, "one complete receiver with planned reuse")
	node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	choice = c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{local})
	require.NotNil(t, choice.shuffle)
	require.Equal(t, mergeShuffleInputs, choice.shuffle.inputs, "no packed shuffle without both producer widths")
	require.False(t, choice.shuffle.layout.reuseProbe)
	require.False(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{parallel}, []*Scope{local}).gather)
	require.True(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{remote}).gather)
	pinned := makeScope(1)
	pinned.RootOp.(*merge.Merge).SinkScan = true
	local.PreScopes = append(local.PreScopes, pinned)
	require.True(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{local}).gather)
	c.cnList = nodes[1:]
	require.True(t, c.selectPhysicalJoin(node, nil, nil, []*Scope{local}, []*Scope{local}).gather)
}

func TestLocalRepartitionConsumesIndependentWindowStreams(t *testing.T) {
	nodes := engine.Nodes{{Id: "local", Addr: "local:6001", Mcpu: 2}, {Id: "peer", Addr: "peer:6001", Mcpu: 2}}
	c := newCompileForShuffleJoinTest(t, nodes)
	c.ncpu, c.isPrepare, c.execType = 2, false, plan2.ExecTypeAP_MULTICN
	c.proc.Base.Lim.Size = 64 << 20
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT}}}
	join := newShuffleJoinTestNode(2)
	require.Zero(t, c.localRepartitionBuckets(join)) // existing layout must survive reuse
	join.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	buckets := c.localRepartitionBuckets(join)
	require.Equal(t, 2, buckets)

	col := makeMarkJoinTestColumn(0, 0, true)
	win := newRowNumberWindowNodeForTest()
	win.NodeType, win.SpillMem = plan.Node_WINDOW, 256<<20
	win.Stats = &plan.Stats{Outcnt: 1e6, TableCnt: 1e6}
	win.ProjectList = []*plan.Expr{col}
	win.WinSpecList[0].GetW().PartitionBy = win.ProjectList
	win.Limit = plan2.MakePlan2Uint64ConstExprWithType(3)
	require.False(t, c.preferLocalWindowStreams(win, 2, buckets))
	win.Limit = nil

	src := newShuffleJoinTestScope(t, nodes[0], 1)
	src.setRootOperator(partition.NewArgument())
	require.Equal(t, 2, c.parallelPartitionWindow(win, []*Scope{src}))
	require.True(t, c.preferLocalWindowStreams(win, 2, buckets))
	probe := c.compileWinForConsumer(win, []*Scope{src}, buckets)
	require.Len(t, probe, 2)
	build := []*Scope{newShuffleJoinTestScope(t, nodes[0], 1)}
	build[0].NodeInfo.Addr = nodes[1].Addr
	right := &plan.Node{Stats: &plan.Stats{Dop: 2}, ProjectList: []*plan.Expr{makeMarkJoinTestColumn(1, 0, true)}}
	require.True(t, c.selectPhysicalJoin(join, win, right, probe, build).gather)
	require.True(t, join.Stats.HashmapStats.Shuffle, "selection must not mutate the reference plan")
	build[0].NodeInfo.Addr = nodes[0].Addr
	require.Equal(t, nodes[:1], c.selectPhysicalJoin(join, win, right, probe, build).shuffle.nodes)
	result := c.compileJoin(join, win, right, probe, build)
	t.Cleanup(func() { ReleaseScopes(result) })
	require.Len(t, result, buckets)
	for _, bucket := range result {
		require.Len(t, bucket.Proc.Reg.MergeReceivers, 2)
		require.Len(t, bucket.PreScopes[0].Proc.Reg.MergeReceivers, 1)
		require.Equal(t, c.addr, bucket.NodeInfo.Addr)
	}
}

func TestCompileLocalShuffleKeepsWindowInputs(t *testing.T) {
	const dop = int32(2)
	nodes := engine.Nodes{{Id: "local", Addr: "local:6001", Mcpu: int(dop)}}
	t.Run("one CN", func(t *testing.T) {
		checkLocalWindowShuffle(t, nodes, dop)
	})
	t.Run("two CNs with complete local window outputs", func(t *testing.T) {
		checkLocalWindowShuffle(t, append(nodes, engine.Node{Id: "remote", Addr: "remote:6001", Mcpu: int(dop)}), dop)
	})
}

func checkLocalWindowShuffle(t *testing.T, nodes engine.Nodes, dop int32) {
	t.Helper()
	c := newCompileForShuffleJoinTest(t, nodes)
	probe := c.compileWin(newRowNumberWindowNodeForTest(), []*Scope{newShuffleJoinTestScope(t, nodes[0], 1)})
	build := c.compileWin(newRowNumberWindowNodeForTest(), []*Scope{newShuffleJoinTestScope(t, nodes[0], 1)})
	join := newShuffleJoinTestNode(dop)
	if len(nodes) > 1 {
		join.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	}
	join.JoinType = plan.Node_OUTER
	left := &plan.Node{Stats: &plan.Stats{Dop: dop}, ProjectList: []*plan.Expr{makeMarkJoinTestColumn(0, 0, true)}}
	right := &plan.Node{Stats: &plan.Stats{Dop: dop}, ProjectList: []*plan.Expr{makeMarkJoinTestColumn(1, 0, true)}}
	join.OnList = []*plan.Expr{makeMarkJoinTestCondition(t, "=", 0, true)}
	result := c.compileJoin(join, left, right, probe, build)
	t.Cleanup(func() { ReleaseScopes(result) })
	require.True(t, join.Stats.HashmapStats.Shuffle)
	require.Len(t, result, int(dop))
	require.True(t, scopesContainOperator(result, vm.Window))
	for _, scope := range result {
		require.Equal(t, c.addr, scope.NodeInfo.Addr)
	}
}
