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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/loopjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	windowop "github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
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

func TestMultiProbeBroadcastJoinDispatchOwnership(t *testing.T) {
	local := engine.Node{Addr: "cn-a:6001", Mcpu: 1}
	b := engine.Node{Addr: "cn-b:6001", Mcpu: 3}
	cn := engine.Node{Addr: "cn-c:6001", Mcpu: 5}
	for _, tc := range []struct {
		name   string
		probes engine.Nodes
		inputs engine.Nodes
		owner  engine.Node
		ends   []int
	}{
		{"remote_parallel", engine.Nodes{b, cn}, engine.Nodes{b}, b, []int{3}},
		{"remote_parallel_reversed", engine.Nodes{cn, b}, engine.Nodes{cn}, cn, []int{5}},
		{"mixed_inputs", engine.Nodes{b, cn}, engine.Nodes{b, cn, local}, b, []int{3, 1, 1}},
		{"coordinator_probe", engine.Nodes{b, local}, engine.Nodes{b}, local, []int{1}},
		{"serial_on_second_probe", engine.Nodes{b, cn}, engine.Nodes{scopeNodeWithMcpu(cn, 1)}, cn, nil},
		{"serial_on_other_cn", engine.Nodes{b, cn}, engine.Nodes{local}, b, []int{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, tc.probes)
			c.addr = local.Addr
			c.execType = plan2.ExecTypeAP_MULTICN
			probes := make([]*Scope, len(tc.probes))
			inputs := make([]*Scope, len(tc.inputs))
			for i, probe := range tc.probes {
				probes[i] = newBroadcastPlacementScope(c, probe, hashjoin.NewArgument())
				probes[i].RootOp.(*hashjoin.HashJoin).EqConds = [][]*plan.Expr{nil, nil}
			}
			for i, input := range tc.inputs {
				inputs[i] = newBroadcastPlacementScope(c, input, table_scan.NewArgument())
			}
			node := &plan.Node{Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
			stages := c.compileBuildSideForBroadcastJoin(node, probes, inputs)
			t.Cleanup(func() { ReleaseScopes(stages) })
			require.Equal(t, probes, stages)
			var source, localBuild, peerBuild *Scope
			for _, stage := range stages {
				require.Nil(t, findPipelineExternalLocalReceiver(stage))
				for _, pre := range stage.PreScopes {
					if pre.RootOp.OpType() == vm.Dispatch && len(tc.ends) > 0 {
						for _, input := range pre.PreScopes {
							require.True(t, input.RootOp.(*connector.Connector).MergeSmallBatches)
						}
					}
				}
				decoded := roundTripBroadcastPlacementScope(t, c, stage)
				require.Equal(t, stage.NodeInfo.Addr, decoded.NodeInfo.Addr)
				for _, pre := range decoded.PreScopes {
					switch op := pre.RootOp.(type) {
					case *dispatch.Dispatch:
						require.Nil(t, source)
						assert.Equal(t, tc.owner.Addr, decoded.NodeInfo.Addr)
						source = pre
					case *hashbuild.HashBuild:
						require.Equal(t, decoded.NodeInfo.Addr, pre.NodeInfo.Addr)
						require.Equal(t, decoded.RootOp.(*hashjoin.HashJoin).JoinMapTag, op.JoinMapTag)
						require.EqualValues(t, decoded.NodeInfo.Mcpu, op.JoinMapRefCnt)
						if decoded.NodeInfo.Addr == tc.owner.Addr {
							localBuild = pre
						} else {
							peerBuild = pre
						}
					}
				}
			}
			require.NotNil(t, source)
			require.NotNil(t, localBuild)
			require.NotNil(t, peerBuild)
			assert.Equal(t, tc.owner.Addr, source.NodeInfo.Addr)
			sender := source.RootOp.(*dispatch.Dispatch)
			if len(tc.ends) == 0 {
				require.Empty(t, source.PreScopes)
				require.IsType(t, &table_scan.TableScan{}, sender.GetChildren(0))
			} else {
				require.Equal(t, Merge, source.Magic)
				require.IsType(t, &merge.Merge{}, sender.GetChildren(0))
				require.Len(t, source.PreScopes, len(tc.ends))
				for i, input := range source.PreScopes {
					require.Equal(t, Remote, input.Magic)
					require.Equal(t, tc.inputs[i].Addr, input.NodeInfo.Addr)
					require.Equal(t, tc.inputs[i].Mcpu, input.NodeInfo.Mcpu)
					edge := source.Proc.Reg.MergeReceivers[i]
					conn := input.RootOp.(*connector.Connector)
					require.Same(t, edge, conn.Reg)
					assert.Equal(t, tc.ends[i], edge.NilBatchCnt, "input %d", i)
				}
			}
			if assert.Len(t, sender.LocalRegs, 1) {
				require.Same(t, localBuild.Proc.Reg.MergeReceivers[0], sender.LocalRegs[0])
				require.Equal(t, 1, sender.LocalRegs[0].NilBatchCnt)
			}
			assert.Empty(t, localBuild.RemoteReceivRegInfos)
			checkBroadcastRemoteEdge(t, tc.owner.Addr, sender, peerBuild)
		})
	}
}

func newBroadcastPlacementScope(c *Compile, node engine.Node, op vm.Operator) *Scope {
	scope := newScope(Remote)
	scope.NodeInfo = node
	scope.Proc = c.proc.NewNoContextChildProc(0)
	scope.setRootOperator(op)
	return scope
}

func roundTripBroadcastPlacementScope(t *testing.T, c *Compile, stage *Scope) *Scope {
	t.Helper()
	wireScope, _ := getScopeForRemoteRunEncoding(stage)
	data, err := encodeScope(wireScope)
	require.NoError(t, err)
	decoded, err := decodeScope(data, c.proc, false, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		decoded.FreeOperator(c)
		decoded.release()
	})
	return decoded
}

func checkBroadcastRemoteEdge(t *testing.T, senderAddr string, sender *dispatch.Dispatch, build *Scope) {
	t.Helper()
	require.Len(t, build.RemoteReceivRegInfos, 1)
	receiver := build.RemoteReceivRegInfos[0]
	require.Equal(t, 0, receiver.Idx)
	assert.Equal(t, senderAddr, receiver.FromAddr)
	for _, remote := range sender.RemoteRegs {
		if remote.Uuid == receiver.Uuid {
			require.Equal(t, build.NodeInfo.Addr, remote.NodeAddr)
			edge := build.Proc.Reg.MergeReceivers[receiver.Idx]
			require.True(t, edge.TrySendEnd())
			require.False(t, edge.TrySendEnd(), "the remote stream has exactly one terminal")
			return
		}
	}
	t.Errorf("receiver %s has no matching dispatch target", receiver.Uuid)
}

func TestMultiProbeBroadcastJoinCoordinatorDependency(t *testing.T) {
	local := engine.Node{Addr: "cn-a:6001", Mcpu: 4}
	b := engine.Node{Addr: "cn-b:6001", Mcpu: 3}
	cn := engine.Node{Addr: "cn-c:6001", Mcpu: 5}
	for _, tc := range []struct {
		name          string
		probes        engine.Nodes
		loop          bool
		tableFunction bool
		assembled     bool
	}{
		{name: "independent_builds", probes: engine.Nodes{b, cn}},
		{name: "shared_hash_build", probes: engine.Nodes{b, b, cn}},
		{name: "shared_loop_build", probes: engine.Nodes{b, cn, cn}, loop: true},
		{name: "parallel_table_function", probes: engine.Nodes{b, cn}, tableFunction: true},
		{name: "assembled_remote_on_coordinator", probes: engine.Nodes{b, cn}, assembled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, engine.Nodes{b, cn})
			c.addr = local.Addr
			c.execType = plan2.ExecTypeAP_MULTICN
			const tag = 27
			buildFilter := &plan.RuntimeFilterSpec{Tag: 28}
			node := &plan.Node{
				Stats:                  &plan.Stats{HashmapStats: &plan.HashMapStats{}},
				RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{buildFilter},
			}
			joinMapRefs := map[string]int{}
			probes := make([]*Scope, len(tc.probes))
			for i, probe := range tc.probes {
				var op vm.Operator
				if tc.loop {
					arg := loopjoin.NewArgument()
					arg.JoinMapTag = tag
					op = arg
				} else {
					arg := hashjoin.NewArgument()
					arg.EqConds = [][]*plan.Expr{nil, nil}
					arg.JoinMapTag = tag
					op = arg
				}
				probes[i] = newBroadcastPlacementScope(c, probe, op)
				joinMapRefs[probe.Addr] += probe.Mcpu
			}

			var input, source *Scope
			if tc.tableFunction {
				input = newBroadcastPlacementScope(c, local, table_function.NewArgument())
				input.IsTbFunc = true
			} else {
				input = newBroadcastPlacementScope(c, local, table_scan.NewArgument())
				if tc.assembled {
					source = c.newMergeScopeByCN([]*Scope{input}, local)
				} else {
					source = c.newMergeScope([]*Scope{input})
				}
			}
			rootInput := source
			if rootInput == nil {
				rootInput = input
			}

			stages := c.compileBuildSideForBroadcastJoin(node, probes, []*Scope{rootInput})
			require.Equal(t, probes, stages)
			stages = c.finishProductBuilds(stages, true)
			t.Cleanup(func() { ReleaseScopes(stages) })
			require.Len(t, stages, 1)
			owner := stages[0]
			require.Equal(t, local.Addr, owner.NodeInfo.Addr)
			require.True(t, owner.ConcurrentPreScopes)
			require.Len(t, owner.Proc.Reg.MergeReceivers, len(probes), "source is absent from the result receivers")
			job := owner.PreScopes[len(owner.PreScopes)-1]
			if tc.tableFunction {
				source = job
			}
			shared := len(tc.probes) > 2
			if shared {
				require.Len(t, job.Proc.Reg.MergeReceivers, len(joinMapRefs))
				require.Contains(t, job.PreScopes, source)
			} else {
				require.Same(t, source, job, "source is directly owned by the query region")
			}
			require.Equal(t, local.Addr, source.NodeInfo.Addr)
			if tc.assembled {
				require.Equal(t, Remote, source.Magic)
				require.True(t, input.IsEnd)
			} else {
				require.Equal(t, Merge, source.Magic)
			}
			require.Same(t, input, source.PreScopes[0])
			require.Equal(t, local.Mcpu, source.Proc.Reg.MergeReceivers[0].NilBatchCnt)
			require.Same(t, source.Proc.Reg.MergeReceivers[0], input.RootOp.(*connector.Connector).Reg)
			sender := source.RootOp.(*dispatch.Dispatch)
			require.Empty(t, sender.LocalRegs)
			require.Len(t, sender.RemoteRegs, len(joinMapRefs))

			var buildScopes []*Scope
			if shared {
				for _, build := range job.PreScopes {
					if build != source {
						buildScopes = append(buildScopes, build)
					}
				}
				for _, probe := range probes {
					require.Empty(t, probe.PreScopes)
				}
			} else {
				for _, probe := range probes {
					require.Len(t, probe.PreScopes, 1)
					buildScopes = append(buildScopes, probe.PreScopes[0])
				}
			}
			require.Len(t, buildScopes, len(joinMapRefs))
			for _, build := range buildScopes {
				require.Empty(t, build.PreScopes)
				wireRoot := build
				if !shared {
					for _, probe := range probes {
						if probe.PreScopes[0] == build {
							wireRoot = probe
							break
						}
					}
				}
				wire := roundTripBroadcastPlacementScope(t, c, wireRoot)
				if !shared {
					wire = wire.PreScopes[0]
				}
				op := wire.RootOp.(*hashbuild.HashBuild)
				require.EqualValues(t, joinMapRefs[wire.NodeInfo.Addr], op.JoinMapRefCnt)
				require.EqualValues(t, tag, op.JoinMapTag)
				require.Equal(t, buildFilter.Tag, op.RuntimeFilterSpec.GetTag())
				checkBroadcastRemoteEdge(t, local.Addr, sender, wire)
			}
			c.buildScopeContext(owner, context.Background())
			owner.Proc.Cancel(context.Canceled)
			require.ErrorIs(t, context.Cause(source.Proc.Ctx), context.Canceled)
			require.ErrorIs(t, context.Cause(input.Proc.Ctx), context.Canceled)
		})
	}
}
