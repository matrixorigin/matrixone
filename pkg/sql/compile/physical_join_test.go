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

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	windowop "github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func TestCoordinatorBuildDelivery(t *testing.T) {
	workers := engine.Nodes{{Id: "a", Addr: "local:6001", Mcpu: 4}, {Id: "b", Addr: "remote:6001", Mcpu: 4}}
	for _, tc := range []struct {
		name       string
		rows       float64
		wantProbes int
	}{
		{"small complete build", 20, 2},
		{"expensive copies", 80000, 1},
		{"unknown build", -1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, workers)
			c.execType = plan2.ExecTypeAP_MULTICN
			lock := mock_lock.NewMockLockService(gomock.NewController(t))
			lock.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: "a"}).AnyTimes()
			c.proc.Base.LockService = lock
			c.proc.Base.Lim.Size = 1 << 30
			node := newShuffleJoinTestNode(4)
			node.Stats.HashmapStats.Shuffle = false
			node.JoinType = plan.Node_SEMI
			left := &plan.Node{Stats: &plan.Stats{Outcnt: 100000}, ProjectList: []*plan.Expr{makeMarkJoinTestColumn(0, 0, true)}}
			right := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(1, 0, true)}}
			if tc.rows >= 0 {
				right.Stats = &plan.Stats{Outcnt: tc.rows}
			}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{left, right, node}}}}
			// Remote comes first: attaching the source to probe[0] would encode Window remotely.
			probes := []*Scope{newShuffleJoinTestScope(t, workers[1], 4), newShuffleJoinTestScope(t, workers[0], 4)}
			build := newShuffleJoinTestScope(t, workers[0], 1)
			build.setRootOperator(windowop.NewArgument())
			choice := c.selectPhysicalJoin(node, left, right, probes, []*Scope{build})
			require.Equal(t, tc.wantProbes == 1, choice.gather)
			require.Nil(t, choice.shuffle)
			require.False(t, build.IsEnd, "selection must not attach senders")
			result := c.compileJoin(node, left, right, probes, []*Scope{build})
			defer ReleaseScopes(result)
			require.Len(t, result, tc.wantProbes)
			for _, s := range result {
				require.Equal(t, s.NodeInfo.Addr == c.addr, scopesContainOperator([]*Scope{s}, vm.Window))
				require.True(t, scopesContainOperator([]*Scope{s}, vm.HashBuild))
			}
		})
	}
}

func TestJoinDistributionLowering(t *testing.T) {
	workers := engine.Nodes{{Id: "a", Addr: "a:6001", Mcpu: 2}, {Id: "b", Addr: "b:6001", Mcpu: 2}}
	for _, tc := range []struct {
		name       string
		buildRows  float64
		localProbe bool
		want       physical.JoinDistribution
	}{
		{"small build, independent probe", 3000, false, physical.Broadcast},
		{"comparable inputs", 9000, false, physical.Shuffle},
		{"probe already local", 100, true, physical.Gather},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, workers)
			c.execType = plan2.ExecTypeAP_MULTICN
			lock := mock_lock.NewMockLockService(gomock.NewController(t))
			lock.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: "a"}).AnyTimes()
			c.proc.Base.LockService = lock
			c.proc.Base.Lim.Size = 1 << 30
			node := newShuffleJoinTestNode(2)
			node.NodeId, node.Children = 2, []int32{0, 1}
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			node.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: 7}}
			node.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: 7}}
			scan := func(id int32, rows float64, owners engine.Nodes) (*plan.Node, []*Scope) {
				s := &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{makeMarkJoinTestColumn(0, 0, true)},
					Stats: &plan.Stats{Outcnt: rows, HashmapStats: &plan.HashMapStats{Shuffle: true, ShuffleType: plan.ShuffleType_Hash}}}
				scopes := make([]*Scope, len(owners))
				for i, w := range owners {
					scopes[i] = newShuffleJoinTestScope(t, w, 2)
					scopes[i].NodeInfo.CNIDX, scopes[i].NodeInfo.CNCNT = int32(i), int32(len(owners))
					scopes[i].DataSource = &Source{node: s}
				}
				return s, scopes
			}
			probeOwners := workers
			if tc.localProbe {
				probeOwners = workers[:1]
			}
			left, probe := scan(0, 10000, probeOwners)
			right, build := scan(1, tc.buildRows, workers)
			q := &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{left, right, node}}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: q}}
			selectPlan := func() physicalJoinChoice {
				c.joinRequirements = collectJoinRequirements(q)
				return c.selectPhysicalJoin(node, left, right, probe, build)
			}
			if tc.localProbe {
				h := node.Stats.HashmapStats
				h.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Hybrid
				require.True(t, selectPlan().gather, "remove an existing copy on a worker with no probe")
				h.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Simple
			}
			if tc.want == physical.Broadcast {
				// Losing locality evidence cannot make replication cheaper.
				probe[1].DataSource = nil
				require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, selectPlan().shuffle.layout.routing)
				probe[1].DataSource = &Source{node: left}
				node.NodeId = 1
				require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, selectPlan().shuffle.layout.routing)
				node.NodeId = 2
				// If the build were aligned, broadcasting would do
				// more work (6,000 rows vs 5,000).
				build[1].DataSource = nil
				require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, selectPlan().shuffle.layout.routing)
				build[1].DataSource = &Source{node: right}
				node.RuntimeFilterBuildList[0].MustApply = true
				require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, selectPlan().shuffle.layout.routing)
				node.RuntimeFilterBuildList[0].MustApply = false
				left.RuntimeFilterProbeList = node.RuntimeFilterProbeList
				require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, selectPlan().shuffle.layout.routing)
				left.RuntimeFilterProbeList = nil
				args := node.OnList[0].GetF().Args
				args[0], args[1] = args[1], args[0]
				selected := selectPlan()
				require.EqualValues(t, 0, selected.node.OnList[0].GetF().Args[0].GetCol().RelPos)
				require.EqualValues(t, 1, args[0].GetCol().RelPos)
				require.Equal(t, plan.ShuffleTypeForMultiCN_Hybrid, selected.node.Stats.HashmapStats.ShuffleTypeForMultiCN)
			}
			before := c.proc.ExecutionResourceSnapshot()
			choice := selectPlan()
			require.Equal(t, before, c.proc.ExecutionResourceSnapshot())
			require.Equal(t, tc.want == physical.Gather, choice.gather)
			require.Equal(t, choice.node.Stats.HashmapStats.ShuffleTypeForMultiCN, choice.shuffle.layout.routing)
			require.False(t, probe[0].IsEnd)
			require.False(t, build[0].IsEnd)
			require.Empty(t, probe[0].PreScopes)
			ss := c.compileJoin(node, left, right, probe, build)
			t.Cleanup(func() { ReleaseScopes(ss) })
			expectedOwners := 2
			if tc.want == physical.Gather {
				expectedOwners = 1
			}
			require.Len(t, ss, expectedOwners*2)
			for i, s := range ss {
				require.Equal(t, workers[i/2].Addr, s.NodeInfo.Addr)
				hb := s.PreScopes[0].RootOp.(*hashbuild.HashBuild)
				require.True(t, hb.IsShuffle)
				require.EqualValues(t, 7, hb.RuntimeFilterSpec.Tag)
			}
			routes := make(map[int32]int)
			walkScopes(ss, func(s *Scope) bool {
				if op, ok := s.RootOp.(*dispatch.Dispatch); ok {
					routes[op.ShuffleType]++
				}
				return false
			})
			if tc.want == physical.Broadcast {
				require.Equal(t, map[int32]int{plan2.ShuffleToLocalMatchedReg: 2, plan2.ShuffleToMultiMatchedReg: 2}, routes)
			} else {
				require.Equal(t, map[int32]int{plan2.ShuffleToRegIndex: expectedOwners * 2}, routes)
			}
			require.True(t, node.Stats.HashmapStats.Shuffle)
			require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, node.Stats.HashmapStats.ShuffleTypeForMultiCN)
		})
	}
}

func TestMarkPlacementKeepsPredicateOrientationPrivate(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn:6001", Mcpu: 1}})
	node := newShuffleJoinTestNode(1)
	node.JoinType = plan.Node_MARK
	node.OnList = []*plan.Expr{makeMarkJoinTestCondition(t, "=", 0, true)}
	args := node.OnList[0].GetF().Args
	args[0], args[1] = args[1], args[0]
	left := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(0, 0, true)}}
	right := &plan.Node{ProjectList: []*plan.Expr{makeMarkJoinTestColumn(1, 0, true)}}
	input := func() []*Scope { return []*Scope{{NodeInfo: c.cnList[0], RootOp: colexec.NewMockOperator()}} }
	choice := c.selectPhysicalJoin(node, left, right, input(), input())
	require.NotNil(t, choice.shuffle)
	require.EqualValues(t, 1, args[0].GetCol().RelPos, "the logical equality is right = left")
	require.EqualValues(t, 0, choice.node.OnList[0].GetF().Args[0].GetCol().RelPos, "execution needs probe first")
}

func TestProjectedInputUsesMaterializedSlots(t *testing.T) {
	node := &plan.Node{NodeId: 10, Stats: &plan.Stats{Outcnt: 100, Rowsize: 10000},
		ProjectList: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
			{Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
		}}
	got := projectInput(node)
	require.Equal(t, physical.Known(100), got.Rows)
	require.Equal(t, physical.Known(8+types.VarlenaSize), got.DenseRowBytes)
	require.Equal(t, physical.Known(8+types.VarlenaSize+80+1), got.DeclaredRowBytes)
	// A missing/unsupported declaration cannot become a guessed exact width.
	node.ProjectList[1].Typ.Width = 0
	got = projectInput(node)
	require.False(t, got.DeclaredRowBytes.Known)
	require.False(t, got.DenseRowBytes.Known)
	node.Stats = plan2.DefaultStats()
	require.False(t, projectInput(node).Rows.Known)
}

func TestStageOwnersPreservesPhysicalIdentity(t *testing.T) {
	workers := engine.Nodes{{Id: "a", Addr: "a:1", Mcpu: 14}, {Id: "b", Addr: "b:1", Mcpu: 14}}
	scopes := []*Scope{
		{NodeInfo: engine.Node{Id: "b", Addr: "b:1", Mcpu: 1}, RootOp: colexec.NewMockOperator()},
		{NodeInfo: engine.Node{Id: "a", Addr: "a:1", Mcpu: 4}, RootOp: colexec.NewMockOperator()},
		{NodeInfo: engine.Node{Id: "b", Addr: "b:1", Mcpu: 3}, RootOp: colexec.NewMockOperator()},
	}
	owners, ok := stageOwners(scopes, workers)
	require.True(t, ok)
	require.Equal(t, map[string]bool{"a": true, "b": true}, owners)
	// Repeating one lane per worker has the right count and addresses,
	// but neither stream can serve two different buckets.
	a, b := scopes[1], scopes[0]
	_, ok = stageOwners([]*Scope{a, a, b}, workers)
	require.False(t, ok)
	conflict := &Scope{NodeInfo: a.NodeInfo, RootOp: colexec.NewMockOperator()}
	conflict.NodeInfo.Addr = "obsolete:1"
	_, ok = stageOwners([]*Scope{conflict, b}, workers)
	require.False(t, ok)
	a.NodeInfo.Mcpu = 1
	require.True(t, deliveredLanes([]*Scope{a, b}, workers).matches(1))
	require.False(t, deliveredLanes([]*Scope{a, a, b, b}, workers).matches(2))
	// A scope with a nonselected owner never extends the scheduled set.
	scopes[0].NodeInfo = engine.Node{Id: "c", Addr: "c:1", Mcpu: 1}
	_, ok = stageOwners(scopes, workers)
	require.False(t, ok)
}

func TestSelectPhysicalJoinUsesActualRangeOwners(t *testing.T) {
	workers := engine.Nodes{{Id: "a", Addr: "a:1", Mcpu: 4}, {Id: "b", Addr: "b:1", Mcpu: 4}}
	c := newCompileForShuffleJoinTest(t, workers)
	c.execType = plan2.ExecTypeAP_MULTICN
	lock := mock_lock.NewMockLockService(gomock.NewController(t))
	lock.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: "a"}).AnyTimes()
	c.proc.Base.LockService = lock
	c.proc.Base.Lim.Size = 1 << 30
	typ := plan.Type{Id: int32(types.T_int64)}
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	scan := func(id int32, rows float64) *plan.Node {
		return &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN,
			TableDef:    &plan.TableDef{Cols: []*plan.ColDef{{Name: "other", Typ: typ}, {Name: "key", Typ: typ}}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "key", Names: []string{"key"}}},
			ProjectList: []*plan.Expr{col(0), col(1)},
			Stats: &plan.Stats{TableCnt: rows, Outcnt: rows, HashmapStats: &plan.HashMapStats{Shuffle: true, ShuffleType: plan.ShuffleType_Range,
				ShuffleColIdx: typ.Id, ShuffleColMin: 1, ShuffleColMax: 300001}},
		}
	}
	left, right := scan(0, 1000000), scan(1, 100000)
	node := newShuffleJoinTestNode(2)
	node.NodeId, node.Children = 2, []int32{0, 1}
	h := node.Stats.HashmapStats
	h.ShuffleType, h.ShuffleMethod, h.ShuffleColMin, h.ShuffleColMax = plan.ShuffleType_Range, plan.ShuffleMethod_Normal, 1, 1000000
	node.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: 1}}
	node.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: 1}}
	alt := plan2.DeepCopyExpr(node.OnList[0])
	alt.GetF().Args[0].GetCol().ColPos, alt.GetF().Args[1].GetCol().ColPos, alt.Ndv = 1, 1, 200000
	node.OnList = append(node.OnList, alt)
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{left, right, node}}}}
	scopes := func(scan *plan.Node) []*Scope {
		result := make([]*Scope, len(workers))
		for i, w := range workers {
			w.CNCNT, w.CNIDX = int32(len(workers)), int32(i)
			result[i] = &Scope{NodeInfo: w, RootOp: colexec.NewMockOperator(), DataSource: &Source{node: scan}}
		}
		return result
	}
	probe, build := scopes(left), scopes(right)
	// A surviving downstream consumer needs the original key.
	parent := &plan.Node{NodeId: 3, Children: []int32{2}, Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{ShuffleMethod: plan.ShuffleMethod_Reuse}}}
	c.pn.GetQuery().Nodes = append(c.pn.GetQuery().Nodes, parent)
	args := node.OnList[0].GetF().Args
	args[0], args[1] = args[1], args[0]
	before := c.proc.ExecutionResourceSnapshot()
	selectNode := func() *plan.Node {
		c.joinRequirements = collectJoinRequirements(c.pn.GetQuery())
		return c.selectPhysicalJoin(node, left, right, probe, build).node
	}
	selected := selectNode()
	require.NotSame(t, node, selected)
	require.EqualValues(t, 1, selected.Stats.HashmapStats.ShuffleColIdx)
	require.EqualValues(t, 0, h.ShuffleColIdx)
	require.Equal(t, before, c.proc.ExecutionResourceSnapshot())
	require.EqualValues(t, 1, node.OnList[0].GetF().Args[0].GetCol().RelPos)
	// The same alignment must be able to displace a replicated build,
	// without changing the original join's delivery or selected key.
	h.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Hybrid
	global := selectNode().Stats.HashmapStats
	require.Equal(t, plan.ShuffleTypeForMultiCN_Simple, global.ShuffleTypeForMultiCN)
	require.EqualValues(t, 1, global.ShuffleColIdx)
	require.Equal(t, plan.ShuffleTypeForMultiCN_Hybrid, h.ShuffleTypeForMultiCN)
	h.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Simple
	c.pn.GetQuery().StmtType = plan.Query_UPDATE
	require.Same(t, node, selectNode(), "do not replan a DML join")
	c.pn.GetQuery().StmtType = plan.Query_SELECT
	parent.Stats.HashmapStats.Shuffle = true
	require.Same(t, node, selectNode(), "consumer requires the reference shuffle key")
	parent.Stats.HashmapStats.Shuffle = false
	build[1].DataSource = nil
	require.Same(t, node, selectNode(), "unknown build affinity")
	build[1].DataSource = &Source{node: right}
	c.execType = plan2.ExecTypeAP_ONECN
	require.Same(t, node, selectNode(), "single-CN path")
	c.execType = plan2.ExecTypeAP_MULTICN
	setOwnedSetMembershipTestBudget(t, c, 1<<30)
	reserve, err := c.proc.GetExecutionTransientMemoryAdmission()
	require.NoError(t, err)
	hold, err := reserve(1<<30 - 1)
	require.NoError(t, err)
	t.Cleanup(func() { hold.Release() })
	before = c.proc.ExecutionResourceSnapshot()
	require.Same(t, node, selectNode(), "the configured cap is not the remaining headroom")
	require.Equal(t, before, c.proc.ExecutionResourceSnapshot(), "costing cannot reserve memory")
}
