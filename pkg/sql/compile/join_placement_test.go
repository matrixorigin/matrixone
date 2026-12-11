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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dedupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsert"
	windowop "github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestReplaceDedupDispatchPreservesRemoteProbe(t *testing.T) {
	localCN := engine.Node{Addr: "local:6001", Mcpu: 1}
	peer := engine.Node{Addr: "remote:6001", Mcpu: 1}
	c := newCompileForShuffleJoinTest(t, engine.Nodes{localCN, peer})

	probe := newScope(Remote)
	probe.NodeInfo = peer
	probe.Proc = c.proc.NewNoContextChildProc(0)
	dedup := dedupjoin.NewArgument()
	dedup.Conditions = make([][]*plan.Expr, 2)
	probe.setRootOperator(dedup)

	source := c.newEmptyMergeScope()
	source.Proc = c.proc.NewNoContextChildProc(0)
	pre := preinsert.NewArgument()
	pre.ReplaceAutoIncrementColumn = 1
	source.setRootOperator(pre)
	result := []*Scope{probe, source}
	t.Cleanup(func() { ReleaseScopes(result) })

	filter := &plan.RuntimeFilterSpec{Tag: 42}
	join := &plan.Node{JoinType: plan.Node_DEDUP,
		DedupJoinCtx:           &plan.DedupJoinCtx{DedupBuildKeepLast: true},
		Stats:                  &plan.Stats{HashmapStats: &plan.HashMapStats{}},
		RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{filter},
	}
	probes, sources := []*Scope{probe}, []*Scope{source}
	require.True(t, c.canDispatchReplaceDedupBuild(join, probes, sources))
	probe.NodeInfo = localCN
	require.False(t, c.canDispatchReplaceDedupBuild(join, probes, sources))
	probe.NodeInfo = peer
	require.False(t, c.canDispatchReplaceDedupBuild(join, []*Scope{probe, probe}, sources))
	pre.ReplaceAutoIncrementColumn = 0
	require.False(t, c.canDispatchReplaceDedupBuild(join, probes, sources))
	pre.ReplaceAutoIncrementColumn = 1

	c.dispatchReplaceDedupBuild(join, probe, source)
	require.Len(t, probe.PreScopes, 1)
	remoteBuild := probe.PreScopes[0]
	require.Equal(t, peer, remoteBuild.NodeInfo)
	require.Same(t, filter, remoteBuild.RootOp.(*hashbuild.HashBuild).RuntimeFilterSpec)
	require.Empty(t, remoteBuild.PreScopes)
	sender := source.RootOp.(*dispatch.Dispatch)
	require.Len(t, sender.RemoteRegs, 1)
	require.Equal(t, peer.Addr, sender.RemoteRegs[0].NodeAddr)
	require.Len(t, remoteBuild.RemoteReceivRegInfos, 1)
	require.Equal(t, sender.RemoteRegs[0].Uuid, remoteBuild.RemoteReceivRegInfos[0].Uuid)
	require.Equal(t, localCN.Addr, remoteBuild.RemoteReceivRegInfos[0].FromAddr)
	_, err := encodeScope(probe)
	require.NoError(t, err)

	result = c.finishProductBuilds(probes, true)
	require.Len(t, result, 1)
	require.True(t, result[0].ConcurrentPreScopes)
	require.Equal(t, []*Scope{probe, source}, result[0].PreScopes)
	require.True(t, c.auxiliaryProductScopes[source])
	require.Equal(t, localCN.Addr, source.NodeInfo.Addr)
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
			probe, build = c.colocateBroadcastJoinInputs(probe, build)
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
	require.False(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{remote}))
	local.setRootOperator(windowop.NewArgument())
	require.False(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{local}))
	require.False(t, c.joinNeedsLocalWindow(node, []*Scope{parallel}, []*Scope{local}))
	require.True(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{remote}))
	require.True(t, c.joinNeedsLocalWindow(node, []*Scope{remote}, []*Scope{local}))
	node.Stats.HashmapStats.Shuffle = true
	require.True(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{local}))
	c.cnList = nodes[:1]
	require.False(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{local}))
	require.False(t, c.joinNeedsLocalWindow(node, []*Scope{parallel}, []*Scope{local}))
	require.True(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{remote}))
	pinned := makeScope(1)
	pinned.RootOp.(*merge.Merge).SinkScan = true
	local.PreScopes = append(local.PreScopes, pinned)
	require.True(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{local}))
	c.cnList = nodes[1:]
	require.True(t, c.joinNeedsLocalWindow(node, []*Scope{local}, []*Scope{local}))
}

func TestCompileLocalShuffleKeepsWindowInputs(t *testing.T) {
	const dop = int32(2)
	nodes := engine.Nodes{{Id: "local", Addr: "local:6001", Mcpu: int(dop)}}
	c := newCompileForShuffleJoinTest(t, nodes)
	probe := c.compileWin(newRowNumberWindowNodeForTest(), []*Scope{newShuffleJoinTestScope(t, nodes[0], 1)})
	build := c.compileWin(newRowNumberWindowNodeForTest(), []*Scope{newShuffleJoinTestScope(t, nodes[0], 1)})
	join := newShuffleJoinTestNode(dop)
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
