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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBroadcastJoinStageRetainsInputOwnership(t *testing.T) {
	local := engine.Node{Id: "coord", Addr: "cn-coord:6001", Mcpu: 1}
	remote := engine.Node{Id: "worker", Addr: "cn-worker:6001", Mcpu: 1}
	peer := engine.Node{Id: "peer", Addr: "cn-peer:6001", Mcpu: 1}
	for _, tc := range []struct {
		name             string
		probes           []engine.Node
		build            engine.Node
		sink             bool
		fullOuter        bool
		wantLocal        bool
		preserveProbe    bool
		wantRemoteInputs int
		windowBuild      bool
		distributed      bool
		extraBuild       bool
		shuffle          bool
	}{
		{name: "remote_probe_local_sink", probes: []engine.Node{remote}, sink: true, wantLocal: true, wantRemoteInputs: 1},
		{name: "local_parallel_probe_local_sink", probes: []engine.Node{scopeNodeWithMcpu(local, 4)}, sink: true, wantLocal: true, preserveProbe: true},
		{name: "remote_probe_and_build", probes: []engine.Node{remote}, build: remote, preserveProbe: true},
		{name: "local_probe_remote_build", probes: []engine.Node{local}, build: remote, wantLocal: true, preserveProbe: true, wantRemoteInputs: 1},
		{name: "forced_single_cn_full_outer", probes: []engine.Node{local, remote}, build: remote, fullOuter: true, wantLocal: true, wantRemoteInputs: 2},
		{name: "remote_probe_local_window", probes: []engine.Node{remote}, build: local, windowBuild: true, wantLocal: true, wantRemoteInputs: 1},
		{name: "window_owner_first", probes: []engine.Node{local, remote}, build: local, windowBuild: true, distributed: true},
		{name: "window_owner_last", probes: []engine.Node{remote, local}, build: local, windowBuild: true, distributed: true},
		{name: "window_and_peer_build_input", probes: []engine.Node{local, remote}, build: local, windowBuild: true, distributed: true, extraBuild: true},
		{name: "no_probe_owns_window", probes: []engine.Node{remote, peer}, build: local, windowBuild: true, wantLocal: true, wantRemoteInputs: 2},
		{name: "shuffle_with_window", probes: []engine.Node{remote, local}, build: local, windowBuild: true, shuffle: true, wantLocal: true, wantRemoteInputs: 1},
		{name: "forced_single_with_window", probes: []engine.Node{remote, local}, build: local, windowBuild: true, fullOuter: true, wantLocal: true, wantRemoteInputs: 1},
		{name: "sink_owner_first", probes: []engine.Node{local, remote}, sink: true, distributed: true},
		{name: "sink_owner_last", probes: []engine.Node{remote, local}, sink: true, distributed: true},
		{name: "sink_and_peer_build_input", probes: []engine.Node{remote, local}, sink: true, distributed: true, extraBuild: true},
		{name: "no_probe_owns_sink", probes: []engine.Node{remote, peer}, sink: true, wantLocal: true, wantRemoteInputs: 2},
		{name: "forced_single_with_sink_owner", probes: []engine.Node{remote, local}, sink: true, fullOuter: true, wantLocal: true, wantRemoteInputs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, engine.Nodes{remote})
			c.addr = local.Addr
			c.execType = plan2.ExecTypeAP_MULTICN
			c.nodeRegs = make(map[[2]int32]*process.WaitRegister)
			c.stepRegs = make(map[int32][][2]int32)
			colType := types.T_int64.ToType()
			col := func(rel int32) *plan.Expr {
				return &plan.Expr{Typ: plan.Type{Id: int32(colType.Oid)},
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: 0}}}
			}
			eq, err := planfunction.GetFunctionByName(context.Background(), "=", []types.Type{colType, colType})
			require.NoError(t, err)
			join := newShuffleJoinTestNode(1)
			join.Stats.HashmapStats.Shuffle = tc.shuffle
			if tc.fullOuter {
				join.JoinType, join.IsRightJoin = plan.Node_OUTER, true
			}
			join.OnList[0].GetF().Func = &plan.ObjectRef{ObjName: "=", Obj: eq.GetEncodedOverloadID()}
			join.OnList[0].GetF().Args = []*plan.Expr{col(0), col(1)}
			left := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{col(0)}}
			right := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{col(0)}}
			newScan := func(worker engine.Node) *Scope {
				s := newScope(Remote)
				s.NodeInfo = worker
				s.Proc = c.proc.NewNoContextChildProc(0)
				s.setRootOperator(table_scan.NewArgument().WithTypes([]plan.Type{{Id: int32(colType.Oid)}}))
				return s
			}
			var probes, result []*Scope
			for _, node := range tc.probes {
				probes = append(probes, newScan(node))
			}
			var build, producer, extra *Scope
			var edge *process.WaitRegister
			t.Cleanup(func() {
				inputs := append([]*Scope{build, extra}, probes...)
				for _, input := range inputs {
					if input == nil {
						continue
					}
					owned := false
					for _, root := range result {
						owned = owned || walkScopeTree(root, func(s *Scope) bool { return s == input })
					}
					if !owned {
						input.release()
					}
				}
				for _, root := range result {
					root.release()
				}
			})
			if tc.sink {
				right.NodeType = plan.Node_SINK_SCAN
				right.SourceStep = []int32{0}
				sink := &plan.Node{NodeType: plan.Node_SINK}
				qry := &plan.Query{Nodes: []*plan.Node{sink, right}, Steps: []int32{0, 1}}
				c.anal.qry = qry
				require.NoError(t, c.compileSinkScan(qry, 1))
				builds, err := c.compileSinkScanNode(right, 1)
				require.NoError(t, err)
				require.Len(t, builds, 1)
				build = builds[0]
				producer = newScan(local)
				t.Cleanup(producer.release)
				_, err = c.compileSinkNode(sink, []*Scope{producer}, 0)
				require.NoError(t, err)
				edge = build.Proc.Reg.MergeReceivers[0]
				require.Same(t, edge, producer.RootOp.(*dispatch.Dispatch).LocalRegs[0])
			} else {
				build = newScan(tc.build)
				if tc.windowBuild {
					build.Magic = Merge
					build.setRootOperator(window.NewArgument())
				}
			}
			builds := []*Scope{build}
			if tc.extraBuild {
				extra = newScan(remote)
				builds = append(builds, extra)
			}
			result = c.compileJoin(join, left, right, probes, builds)
			if tc.sink {
				require.Same(t, edge, build.Proc.Reg.MergeReceivers[0])
				require.Same(t, edge, producer.RootOp.(*dispatch.Dispatch).LocalRegs[0], "step sender must target retained live register")
			}
			if tc.distributed {
				checkTwoCNBroadcast(t, c.addr, probes, builds, result)
				if tc.windowBuild {
					require.True(t, build.ipAddrMatch(c.addr))
					require.IsType(t, &window.Window{}, build.RootOp.GetOperatorBase().GetChildren(0))
				}
				return
			}
			require.Len(t, result, 1)
			stage := result[0]
			require.IsType(t, &hashjoin.HashJoin{}, stage.RootOp)
			require.Equal(t, tc.wantLocal, stage.ipAddrMatch(c.addr), "JoinMap is process-local")
			if tc.preserveProbe {
				require.Same(t, probes[0], stage)
				if tc.sink {
					require.Equal(t, 4, stage.NodeInfo.Mcpu, "local parallelism must be retained")
				}
			}
			buildCount := 0
			for _, scope := range stage.PreScopes {
				if _, isBuild := scope.RootOp.(*hashbuild.HashBuild); isBuild {
					buildCount++
					require.Equal(t, stage.NodeInfo.Addr, scope.NodeInfo.Addr)
				}
			}
			require.Equal(t, 1, buildCount)
			if tc.sink {
				require.IsType(t, &merge.Merge{}, build.RootOp.GetOperatorBase().GetChildren(0))
			}
			remoteInputs := 0
			walkScopeTree(stage, func(s *Scope) bool {
				if s == stage || s.ipAddrMatch(c.addr) || !tc.wantLocal {
					return false
				}
				remoteInputs++
				require.IsType(t, &connector.Connector{}, s.RootOp, "ship batches instead of a JoinMap or local step channel")
				input, withoutOutput := getScopeForRemoteRunEncoding(s)
				require.False(t, withoutOutput)
				wire, err := encodeScope(input)
				require.NoError(t, err)
				decoded, err := decodeScope(wire, testutil.NewProcess(t), true, nil)
				require.NoError(t, err)
				t.Cleanup(decoded.release)
				require.IsType(t, &table_scan.TableScan{}, decoded.RootOp)
				require.Empty(t, decoded.Proc.Reg.MergeReceivers, "remote scan must not require an unshipped producer")
				return false
			})
			require.Equal(t, tc.wantRemoteInputs, remoteInputs)
		})
	}
}

func checkTwoCNBroadcast(t *testing.T, coordinator string, probes, builds, stages []*Scope) {
	t.Helper()
	require.Len(t, stages, 2)
	var local, peer *Scope
	for i, stage := range stages {
		require.Same(t, probes[i], stage)
		require.IsType(t, &hashjoin.HashJoin{}, stage.RootOp)
		if stage.ipAddrMatch(coordinator) {
			local = stage
		} else {
			peer = stage
		}
	}
	require.NotNil(t, local)
	require.NotNil(t, peer)
	require.Len(t, local.PreScopes, 2)
	var source, localBuild *Scope
	for _, s := range local.PreScopes {
		switch s.RootOp.(type) {
		case *dispatch.Dispatch:
			source = s
		case *hashbuild.HashBuild:
			localBuild = s
		}
	}
	require.NotNil(t, source, "broadcast build batches, not peer probe rows")
	require.NotNil(t, localBuild)
	if len(builds) == 1 {
		require.Same(t, builds[0], source)
	} else {
		require.Len(t, source.PreScopes, len(builds))
		for i := range builds {
			require.Same(t, builds[i], source.PreScopes[i])
		}
	}
	sender := source.RootOp.(*dispatch.Dispatch)
	require.Len(t, sender.LocalRegs, 1)
	require.Same(t, sender.LocalRegs[0], localBuild.Proc.Reg.MergeReceivers[0])
	require.Len(t, sender.RemoteRegs, 1)
	require.Equal(t, peer.NodeInfo.Addr, sender.RemoteRegs[0].NodeAddr)

	wire, err := encodeScope(peer)
	require.NoError(t, err)
	decoded, err := decodeScope(wire, testutil.NewProcess(t), true, nil)
	require.NoError(t, err)
	t.Cleanup(decoded.release)
	require.IsType(t, &hashjoin.HashJoin{}, decoded.RootOp)
	require.Len(t, decoded.PreScopes, 1)
	peerBuild := decoded.PreScopes[0]
	require.IsType(t, &hashbuild.HashBuild{}, peerBuild.RootOp)
	require.Equal(t, peer.NodeInfo.Addr, peerBuild.NodeInfo.Addr)
	require.Equal(t, decoded.RootOp.(*hashjoin.HashJoin).JoinMapTag, peerBuild.RootOp.(*hashbuild.HashBuild).JoinMapTag)
	require.Len(t, peerBuild.RemoteReceivRegInfos, 1)
	receiver := peerBuild.RemoteReceivRegInfos[0]
	require.Equal(t, sender.RemoteRegs[0].Uuid, receiver.Uuid)
	require.Equal(t, source.NodeInfo.Addr, receiver.FromAddr)
}

func TestMultiProbeBroadcastJoinDispatchOwnership(t *testing.T) {
	coordinator := engine.Node{Id: "a", Addr: "cn-a:6001", Mcpu: 1}
	workerB := engine.Node{Id: "b", Addr: "cn-b:6001", Mcpu: 3}
	workerC := engine.Node{Id: "c", Addr: "cn-c:6001", Mcpu: 5}
	workerD := engine.Node{Id: "d", Addr: "cn-d:6001", Mcpu: 1}
	for _, tc := range []struct {
		name        string
		probes      engine.Nodes
		inputs      engine.Nodes
		sender      engine.Node
		senderEnds  []int
		nestedInput bool
	}{
		{
			name:   "parallel_build_on_first_probe",
			probes: engine.Nodes{workerB, workerC}, inputs: engine.Nodes{workerB},
			sender: workerB, senderEnds: []int{3},
		},
		{
			name:   "reversed_probes",
			probes: engine.Nodes{workerC, workerB}, inputs: engine.Nodes{workerC},
			sender: workerC, senderEnds: []int{5},
		},
		{
			name:   "local_and_remote_parallel_build_inputs",
			probes: engine.Nodes{workerB, workerC}, inputs: engine.Nodes{workerB, workerC, coordinator},
			sender: workerB, senderEnds: []int{3, 1, 1},
		},
		{
			name:   "coordinator_probe_owns_parallel_merge",
			probes: engine.Nodes{workerB, coordinator}, inputs: engine.Nodes{workerB},
			sender: coordinator, senderEnds: []int{1},
		},
		{
			name:   "serial_build_matches_second_probe",
			probes: engine.Nodes{workerB, workerC}, inputs: engine.Nodes{scopeNodeWithMcpu(workerC, 1)},
			sender: workerC,
		},
		{
			name:   "serial_build_on_another_cn",
			probes: engine.Nodes{workerB, workerC}, inputs: engine.Nodes{coordinator},
			sender: workerB, senderEnds: []int{1},
		},
		{
			name:   "assembled_build_on_another_worker",
			probes: engine.Nodes{workerB, workerC}, inputs: engine.Nodes{workerD},
			sender: workerB, senderEnds: []int{1}, nestedInput: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, tc.probes)
			c.addr = coordinator.Addr
			c.execType = plan2.ExecTypeAP_MULTICN
			newScan := func(worker engine.Node) *Scope {
				s := newScope(Remote)
				s.NodeInfo = worker
				s.Proc = c.proc.NewNoContextChildProc(0)
				s.setRootOperator(table_scan.NewArgument().WithTypes([]plan.Type{{Id: int32(types.T_int64)}}))
				return s
			}
			probes := []*Scope{newScan(tc.probes[0]), newScan(tc.probes[1])}
			inputs := make([]*Scope, len(tc.inputs))
			for i, input := range tc.inputs {
				if tc.nestedInput {
					scan := newScan(scopeNodeWithMcpu(input, 4))
					inputs[i] = c.newMergeScopeByCN([]*Scope{scan}, input)
				} else {
					inputs[i] = newScan(input)
				}
			}
			join := newShuffleJoinTestNode(1)
			join.Stats.HashmapStats.Shuffle = false
			left := &plan.Node{ProjectList: []*plan.Expr{join.OnList[0].GetF().Args[0]}}
			right := &plan.Node{ProjectList: []*plan.Expr{join.OnList[0].GetF().Args[1]}}
			stages := c.compileJoin(join, left, right, probes, inputs)
			for _, stage := range stages {
				t.Cleanup(stage.release)
			}
			require.Len(t, stages, 2)

			var sender, localBuild, peerBuild *Scope
			for i, stage := range stages {
				require.Same(t, probes[i], stage)
				require.Nil(t, findPipelineExternalLocalReceiver(stage))
				wire, err := encodeScope(stage)
				require.NoError(t, err)
				decoded, err := decodeScope(wire, testutil.NewProcess(t), true, nil)
				require.NoError(t, err)
				t.Cleanup(decoded.release)
				require.Equal(t, tc.probes[i].Addr, decoded.NodeInfo.Addr)
				probe := decoded.RootOp.(*hashjoin.HashJoin)
				for _, pre := range decoded.PreScopes {
					switch op := pre.RootOp.(type) {
					case *dispatch.Dispatch:
						require.Nil(t, sender, "only one probe tree may dispatch the build")
						assert.Equal(t, tc.sender.Addr, decoded.NodeInfo.Addr, "dispatch belongs to this probe tree")
						sender = pre
					case *hashbuild.HashBuild:
						require.Equal(t, tc.probes[i].Addr, pre.NodeInfo.Addr)
						require.Equal(t, probe.JoinMapTag, op.JoinMapTag)
						require.EqualValues(t, tc.probes[i].Mcpu, op.JoinMapRefCnt)
						if decoded.NodeInfo.Addr == tc.sender.Addr {
							localBuild = pre
						} else {
							peerBuild = pre
						}
					}
				}
			}
			require.NotNil(t, sender)
			require.NotNil(t, localBuild)
			require.NotNil(t, peerBuild)
			assert.Equal(t, tc.sender.Addr, sender.NodeInfo.Addr, "dispatch address must match its execution CN")
			if len(tc.senderEnds) == 0 {
				require.Empty(t, sender.PreScopes)
				require.IsType(t, &table_scan.TableScan{}, sender.RootOp.GetOperatorBase().GetChildren(0))
			} else if assert.Len(t, sender.PreScopes, len(tc.senderEnds)) {
				require.Equal(t, Merge, sender.Magic)
				require.IsType(t, &merge.Merge{}, sender.RootOp.GetOperatorBase().GetChildren(0))
				for i, input := range sender.PreScopes {
					require.Equal(t, Remote, input.Magic)
					require.Equal(t, tc.inputs[i].Addr, input.NodeInfo.Addr)
					require.Equal(t, tc.inputs[i].Mcpu, input.NodeInfo.Mcpu)
					reg := sender.Proc.Reg.MergeReceivers[i]
					require.Same(t, reg, input.RootOp.(*connector.Connector).Reg)
					assert.Equal(t, tc.senderEnds[i], reg.NilBatchCnt, "input %d terminal senders", i)
					if tc.nestedInput {
						require.Len(t, input.PreScopes, 1)
						require.Equal(t, tc.inputs[i].Addr, input.PreScopes[0].NodeInfo.Addr)
						require.Equal(t, 4, input.Proc.Reg.MergeReceivers[0].NilBatchCnt)
						require.Same(t, input.Proc.Reg.MergeReceivers[0], input.PreScopes[0].RootOp.(*connector.Connector).Reg)
					}
				}
			}

			dispatchOp := sender.RootOp.(*dispatch.Dispatch)
			if assert.Len(t, dispatchOp.LocalRegs, 1) {
				require.Same(t, localBuild.Proc.Reg.MergeReceivers[0], dispatchOp.LocalRegs[0])
				require.Equal(t, 1, dispatchOp.LocalRegs[0].NilBatchCnt)
			}
			assert.Empty(t, localBuild.RemoteReceivRegInfos)
			if assert.Len(t, dispatchOp.RemoteRegs, 1) && assert.Len(t, peerBuild.RemoteReceivRegInfos, 1) {
				require.Equal(t, peerBuild.NodeInfo.Addr, dispatchOp.RemoteRegs[0].NodeAddr)
				reg := peerBuild.RemoteReceivRegInfos[0]
				require.Equal(t, dispatchOp.RemoteRegs[0].Uuid, reg.Uuid)
				require.Equal(t, 0, reg.Idx)
				require.Equal(t, tc.sender.Addr, reg.FromAddr)
				edge := peerBuild.Proc.Reg.MergeReceivers[reg.Idx]
				require.True(t, edge.TrySendEnd())
				require.False(t, edge.TrySendEnd(), "one remote terminal must complete the edge")
			}
		})
	}
}

func TestMultiProbeBroadcastKeepsCoordinatorBuildAndWorkerProbes(t *testing.T) {
	const filterTag int32 = 27
	local := engine.Node{Id: "a", Addr: "cn-a:6001", Mcpu: 2}
	workers := engine.Nodes{
		{Id: "b", Addr: "cn-b:6001", Mcpu: 3},
		{Id: "c", Addr: "cn-c:6001", Mcpu: 5},
	}
	for _, tc := range []struct {
		name          string
		runtimeFilter bool
		shuffleGroup  bool
		tableFunction bool
		intersection  bool
		writeStep     bool
	}{
		{name: "runtime_filter", runtimeFilter: true},
		{name: "no_runtime_filter"},
		{name: "under_shuffle_group", runtimeFilter: true, shuffleGroup: true},
		{name: "local_parallel_table_function", runtimeFilter: true, tableFunction: true},
		{name: "assembled_local_remote_scope", runtimeFilter: true, intersection: true},
		{name: "write_step_keeps_worker_roots", runtimeFilter: true, writeStep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, workers)
			c.addr = local.Addr
			c.execType = plan2.ExecTypeAP_MULTICN

			join := newShuffleJoinTestNode(2)
			join.Stats.HashmapStats.Shuffle = false
			probeKey, buildKey := join.OnList[0].GetF().Args[0], join.OnList[0].GetF().Args[1]
			left := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{probeKey}}
			right := &plan.Node{ProjectList: []*plan.Expr{buildKey}}
			if tc.runtimeFilter {
				left.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: filterTag, Expr: probeKey}}
				join.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: filterTag, BuildExpr: buildKey}}
			}

			newScan := func(node engine.Node) *Scope {
				s := newScope(Remote)
				s.NodeInfo = node
				s.Proc = c.proc.NewNoContextChildProc(0)
				s.setRootOperator(table_scan.NewArgument().WithTypes([]plan.Type{{Id: int32(types.T_int64)}}))
				return s
			}
			probes := make([]*Scope, len(workers))
			for i, worker := range workers {
				probes[i] = newScan(worker)
				probes[i].DataSource = &Source{node: left, RuntimeFilterSpecs: left.RuntimeFilterProbeList}
			}

			var buildInput *Scope
			var setOp *intersect.Intersect
			switch {
			case tc.intersection:
				setScopes, err := c.compileMinusAndIntersect(right, []*Scope{newScan(local)}, []*Scope{newScan(local)}, plan.Node_INTERSECT)
				require.NoError(t, err)
				require.Len(t, setScopes, 1)
				buildInput = setScopes[0]
				require.Equal(t, Remote, buildInput.Magic)
				require.Equal(t, local.Addr, buildInput.NodeInfo.Addr)
				setOp = buildInput.RootOp.(*intersect.Intersect)
				require.Equal(t, 2, setOp.NumChildren())
			case tc.tableFunction:
				buildInput = newScope(Remote)
				buildInput.NodeInfo = local
				buildInput.Proc = c.proc.NewNoContextChildProc(0)
				buildInput.IsTbFunc = true
				buildInput.setRootOperator(table_function.NewArgument())
			default:
				buildInput = c.newMergeScope([]*Scope{newScan(local)})
			}

			joined := c.compileJoin(join, left, right, probes, []*Scope{buildInput})
			roots := append([]*Scope(nil), joined...)
			var shuffleGroup *plan.Node
			if tc.shuffleGroup {
				shuffleGroup = &plan.Node{
					NodeType: plan.Node_AGG,
					GroupBy:  []*plan.Expr{probeKey},
					Children: []int32{0},
					Stats: &plan.Stats{Dop: 1, HashmapStats: &plan.HashMapStats{
						Shuffle: true, ShuffleType: plan.ShuffleType_Hash, ShuffleMethod: plan.ShuffleMethod_Normal,
					}},
				}
				roots = c.compileShuffleGroup(shuffleGroup, roots, []*plan.Node{join})
			}
			top := join
			if shuffleGroup != nil {
				top = shuffleGroup
			}
			query := &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{top}}
			if tc.writeStep {
				query.StmtType = plan.Query_INSERT
			}
			stages, err := c.compileSteps(query, roots, 0)
			require.NoError(t, err)
			t.Cleanup(func() {
				releaseRoots := append([]*Scope(nil), stages...)
				for _, candidate := range append(joined, buildInput) {
					owned := false
					for _, s := range releaseRoots {
						owned = owned || walkScopeTree(s, func(visited *Scope) bool { return visited == candidate })
					}
					if !owned {
						releaseRoots = append(releaseRoots, candidate)
					}
				}
				ReleaseScopes(releaseRoots)
			})
			require.Empty(t, c.coordinatorBroadcastBuilds, "build ownership transfers to this step")
			if tc.runtimeFilter {
				topology := collectRuntimeFilterTopology(stages, []int32{filterTag})
				var consumerAddrs, producerAddrs []string
				for _, consumer := range topology.consumers[filterTag] {
					consumerAddrs = append(consumerAddrs, consumer.NodeInfo.Addr)
				}
				assert.ElementsMatch(t, []string{workers[0].Addr, workers[1].Addr}, consumerAddrs)
				for _, producer := range topology.producers[filterTag] {
					producerAddrs = append(producerAddrs, producer.NodeInfo.Addr)
				}
				assert.ElementsMatch(t, []string{workers[0].Addr, workers[1].Addr}, producerAddrs)
			}
			require.Len(t, joined, len(probes), "probes must remain separate until the caller merges their output")
			for i, probe := range probes {
				require.Same(t, probe, joined[i])
			}
			var sender *Scope
			if tc.writeStep {
				require.Len(t, stages, len(workers)+1)
				for i, probe := range probes {
					require.Same(t, probe, stages[i])
				}
				sender = stages[len(workers)]
			} else {
				require.Len(t, stages, 1)
				result := stages[0]
				require.Equal(t, local.Addr, result.NodeInfo.Addr)
				require.Len(t, result.Proc.Reg.MergeReceivers, len(workers))
				for _, edge := range result.Proc.Reg.MergeReceivers {
					require.Equal(t, 1, edge.NilBatchCnt)
				}
				require.Len(t, result.PreScopes, len(workers)+1, "the build is a dependency without a result receiver")
				sender = result.PreScopes[len(workers)]
				result.buildContextFromParentCtx(context.Background())
				result.Proc.Cancel(nil)
				require.ErrorIs(t, sender.Proc.Ctx.Err(), context.Canceled)
			}
			require.Equal(t, local.Addr, sender.NodeInfo.Addr)
			require.IsType(t, &dispatch.Dispatch{}, sender.RootOp)
			dispatchOp := sender.RootOp.(*dispatch.Dispatch)
			require.Empty(t, dispatchOp.LocalRegs)
			require.Len(t, dispatchOp.RemoteRegs, len(workers))
			switch {
			case tc.intersection:
				require.Same(t, buildInput, sender)
				require.Same(t, setOp, dispatchOp.GetChildren(0))
				require.Equal(t, 2, setOp.NumChildren())
				require.Len(t, sender.PreScopes, 2)
				for i, feeder := range sender.PreScopes {
					require.Equal(t, local.Addr, feeder.NodeInfo.Addr)
					feed := feeder.RootOp.(*dispatch.Dispatch)
					require.Empty(t, feed.RemoteRegs)
					require.Len(t, feed.LocalRegs, 1)
					require.Same(t, sender.Proc.Reg.MergeReceivers[i], feed.LocalRegs[0])
					require.Equal(t, 1, feed.LocalRegs[0].NilBatchCnt)
					require.Equal(t, local.Mcpu, feeder.Proc.Reg.MergeReceivers[0].NilBatchCnt)
				}
			case tc.tableFunction:
				require.Equal(t, Merge, sender.Magic)
				require.Len(t, sender.PreScopes, 1)
				require.Same(t, buildInput, sender.PreScopes[0])
				require.True(t, buildInput.IsTbFunc)
				require.Equal(t, local.Mcpu, sender.Proc.Reg.MergeReceivers[0].NilBatchCnt)
			default:
				require.Same(t, buildInput, sender)
				require.Equal(t, local.Mcpu, sender.Proc.Reg.MergeReceivers[0].NilBatchCnt)
				require.Same(t, sender.Proc.Reg.MergeReceivers[0], sender.PreScopes[0].RootOp.(*connector.Connector).Reg)
			}
			for i, probe := range probes {
				reachable := false
				for _, root := range stages {
					reachable = reachable || walkScopeTree(root, func(s *Scope) bool { return s == probe })
				}
				require.True(t, reachable)
				require.False(t, walkScopeTree(probe, func(s *Scope) bool { return s == sender }),
					"the coordinator pipeline must stay out of the worker execution tree")
				require.Len(t, probe.PreScopes, 1)
				workerBuild := probe.PreScopes[0]
				require.Equal(t, workers[i].Addr, workerBuild.NodeInfo.Addr)
				hashBuild := workerBuild.RootOp.(*hashbuild.HashBuild)
				require.EqualValues(t, workers[i].Mcpu, hashBuild.JoinMapRefCnt)
				require.Len(t, workerBuild.RemoteReceivRegInfos, 1)
				reg := workerBuild.RemoteReceivRegInfos[0]
				require.Equal(t, sender.NodeInfo.Addr, reg.FromAddr)
				require.Equal(t, dispatchOp.RemoteRegs[i].NodeAddr, workerBuild.NodeInfo.Addr)
				require.Equal(t, dispatchOp.RemoteRegs[i].Uuid, reg.Uuid)
			}
		})
	}
}
