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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

func TestDeepRuntimeFilterPhysicalAdmission(t *testing.T) {
	const tag int32 = 7
	for _, tc := range []struct {
		name          string
		edit          func(*Compile, *Scope, *Scope)
		keep          bool
		unsafeLogical bool
	}{
		{name: "complete local AP producer", keep: true},
		{name: "unproved logical dependency order", unsafeLogical: true},
		{name: "remote placement", edit: func(_ *Compile, _, p *Scope) { p.NodeInfo.Addr = "remote:6001" }},
		{name: "different board", edit: func(_ *Compile, _, p *Scope) {
			p.Proc = testutil.NewPlanProcess(t)
			p.Proc.SetMessageBoard(message.NewMessageBoard())
		}},
		{name: "lazy startup", edit: func(_ *Compile, c, _ *Scope) { c.LazyPreScopes = true }},
		{name: "unstarted prescope", edit: func(_ *Compile, c, _ *Scope) { c.Magic = Normal }},
		{name: "serial execution, producer finishes first", keep: true, edit: func(c *Compile, _, _ *Scope) { c.execType = plan2.ExecTypeTP }},
		{name: "unproved complete input", edit: func(c *Compile, _, _ *Scope) { c.completeBroadcastBuilds = nil }},
		{name: "cloned publisher", edit: func(_ *Compile, _, p *Scope) {
			scan := table_scan.NewArgument()
			t.Cleanup(scan.Release)
			p.RootOp.AppendChild(scan)
			p.NodeInfo.Mcpu = 4
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Compile{proc: testutil.NewPlanProcess(t), addr: "local:6001", execType: plan2.ExecTypeAP_ONECN,
				completeBroadcastBuilds: make(map[vm.Operator]bool)}
			c.proc.SetMessageBoard(message.NewMessageBoard())
			cn := engine.Node{Id: "local", Addr: c.addr, Mcpu: 1}
			consumer := makeRuntimeFilterConsumerScope(tag, cn)
			consumer.Proc = c.proc.NewNoContextChildProc(0)
			logical := consumer.DataSource.node
			producer, build := makeRuntimeFilterProducerScope(tag, cn)
			t.Cleanup(build.Release)
			producer.Proc = c.proc.NewNoContextChildProc(0)
			consumer.PreScopes = []*Scope{producer}
			c.noteCompleteBroadcastBuild(build)
			if tc.edit != nil {
				tc.edit(c, consumer, producer)
			}
			c.validateDeepRuntimeFilterTopology([]int32{tag}, !tc.unsafeLogical, []*Scope{consumer})
			if tc.keep {
				require.Len(t, consumer.DataSource.RuntimeFilterSpecs, 1)
				require.NotNil(t, build.RuntimeFilterSpec)
				return
			}
			require.Empty(t, consumer.DataSource.RuntimeFilterSpecs)
			require.Empty(t, consumer.DataSource.node.RuntimeFilterProbeList)
			require.Nil(t, build.RuntimeFilterSpec)
			require.Len(t, logical.RuntimeFilterProbeList, 1, "plan reuse retains the logical pair")
			// Revalidation cannot restore the pair; the source view remains
			// disabled until a fresh compilation from the logical template.
			c.validateDeepRuntimeFilterTopology([]int32{tag}, true, []*Scope{consumer})
			require.Empty(t, collectRuntimeFilterTopology([]*Scope{consumer}, []int32{tag}).consumers[tag])
			require.Nil(t, build.RuntimeFilterSpec)
		})
	}
}

// A TP query runs pre-scopes from last to first on one goroutine. A scan keeps
// its filter only when the scope that builds the filter has finished by then.
func TestDeepRuntimeFilterSerialOrder(t *testing.T) {
	const tag int32 = 7
	for _, tc := range []struct {
		name     string
		arrange  func(scan, producer *Scope) []*Scope
		serial   bool
		wantKeep bool
	}{
		{"producer below the scan", func(scan, producer *Scope) []*Scope {
			scan.PreScopes = []*Scope{{Magic: Merge, PreScopes: []*Scope{producer}}}
			return []*Scope{scan}
		}, true, true},
		{"producer is a later sibling", func(scan, producer *Scope) []*Scope {
			return []*Scope{{Magic: Merge, PreScopes: []*Scope{scan, producer}}}
		}, true, true},
		{"producer is an earlier sibling", func(scan, producer *Scope) []*Scope {
			return []*Scope{{Magic: Merge, PreScopes: []*Scope{producer, scan}}}
		}, true, false},
		{"producer is an earlier sibling, parallel query", func(scan, producer *Scope) []*Scope {
			return []*Scope{{Magic: Merge, PreScopes: []*Scope{producer, scan}}}
		}, false, true},
		{"another step", func(scan, producer *Scope) []*Scope { return []*Scope{producer, scan} }, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Compile{proc: testutil.NewPlanProcess(t), addr: "local:6001", execType: plan2.ExecTypeAP_ONECN,
				completeBroadcastBuilds: make(map[vm.Operator]bool)}
			if tc.serial {
				c.execType = plan2.ExecTypeTP
			}
			c.proc.SetMessageBoard(message.NewMessageBoard())
			cn := engine.Node{Id: "local", Addr: c.addr, Mcpu: 1}
			scan := makeRuntimeFilterConsumerScope(tag, cn)
			producer, build := makeRuntimeFilterProducerScope(tag, cn)
			t.Cleanup(build.Release)
			c.noteCompleteBroadcastBuild(build)
			roots := tc.arrange(scan, producer)
			var prepare func([]*Scope)
			prepare = func(scopes []*Scope) {
				for _, scope := range scopes {
					scope.Proc = c.proc.NewNoContextChildProc(0)
					prepare(scope.PreScopes)
				}
			}
			prepare(roots)
			c.validateDeepRuntimeFilterTopology([]int32{tag}, true, roots)
			require.Equal(t, tc.wantKeep, build.RuntimeFilterSpec != nil)
			require.Equal(t, tc.wantKeep, len(scan.DataSource.RuntimeFilterSpecs) == 1)
		})
	}
}

func TestDeepRuntimeFilterDistributedAdmission(t *testing.T) {
	const tag int32 = 7
	for _, tc := range []struct {
		name string
		keep bool
	}{
		{name: "complete publisher on each CN", keep: true},
		{name: "missing remote publisher"},
		{name: "duplicate remote publisher"},
		{name: "remote reentry to coordinator"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := engine.Node{Id: "local", Addr: "local:6001", Mcpu: 1}
			remote := engine.Node{Id: "remote", Addr: "remote:6001", Mcpu: 1}
			c := &Compile{proc: testutil.NewPlanProcess(t), addr: local.Addr,
				execType: plan2.ExecTypeAP_MULTICN, cnList: engine.Nodes{local, remote},
				completeBroadcastBuilds: make(map[vm.Operator]bool)}
			c.proc.SetMessageBoard(message.NewMessageBoard())
			roots := make([]*Scope, 0, len(c.cnList))
			builds := make([]*hashbuild.HashBuild, 0, len(c.cnList))
			addProducer := func(consumer *Scope, cn engine.Node) *hashbuild.HashBuild {
				producer, build := makeRuntimeFilterProducerScope(tag, cn)
				t.Cleanup(build.Release)
				producer.Magic = Remote
				producer.Proc = c.proc.NewNoContextChildProc(0)
				consumer.PreScopes = append(consumer.PreScopes, producer)
				c.noteCompleteBroadcastBuild(build)
				builds = append(builds, build)
				return build
			}
			for _, cn := range c.cnList {
				consumer := makeRuntimeFilterConsumerScope(tag, cn)
				consumer.Magic = Remote
				consumer.Proc = c.proc.NewNoContextChildProc(0)
				roots = append(roots, consumer)
				addProducer(consumer, cn)
			}
			switch tc.name {
			case "missing remote publisher":
				builds[1].RuntimeFilterSpec = nil
			case "duplicate remote publisher":
				addProducer(roots[1], remote)
			case "remote reentry to coordinator":
				roots[1].PreScopes = append(roots[1].PreScopes, &Scope{
					Magic: Remote, NodeInfo: local, Proc: c.proc.NewNoContextChildProc(0),
				})
			}
			c.validateDeepRuntimeFilterTopology([]int32{tag}, true, roots)
			for _, consumer := range roots {
				if tc.keep {
					require.Len(t, consumer.DataSource.RuntimeFilterSpecs, 1)
				} else {
					require.Empty(t, consumer.DataSource.RuntimeFilterSpecs)
					require.Empty(t, consumer.DataSource.node.RuntimeFilterProbeList)
				}
			}
			for _, build := range builds {
				if tc.keep {
					require.NotNil(t, build.RuntimeFilterSpec)
				} else {
					require.Nil(t, build.RuntimeFilterSpec)
				}
			}
		})
	}
}

// compileBuildSideForBroadcastJoin is the completeness owner. Exercise that
// real path with a parallel source, rather than labelling a partial map safe.
func TestDeepRuntimeFilterCompleteBroadcastBuild(t *testing.T) {
	const tag int32 = 7
	c := NewMockCompile(t)
	c.addr, c.execType = "local:6001", plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{qry: &plan.Query{}}
	c.cnList = engine.Nodes{{Id: "local", Addr: c.addr, Mcpu: 4}}
	c.proc.SetMessageBoard(message.NewMessageBoard())
	c.completeBroadcastBuilds = make(map[vm.Operator]bool)
	input := newScope(Remote)
	var probe *Scope
	t.Cleanup(func() {
		if probe == nil || !ivfFragmentContains(probe, input) {
			input.FreeOperator(c)
			input.release()
		}
		if probe != nil {
			probe.FreeOperator(c)
			probe.release()
		}
		c.proc.Free()
	})
	input.Proc = c.proc.NewNoContextChildProc(0)
	input.setRootOperator(table_scan.NewArgument())
	input.NodeInfo = engine.Node{Id: "local", Addr: c.addr, Mcpu: 4}
	probe = newScope(Remote)
	probe.Proc = c.proc.NewNoContextChildProc(0)
	join := hashjoin.NewArgument()
	join.EqConds = [][]*plan.Expr{nil, nil}
	probe.setRootOperator(join)
	probe.NodeInfo = engine.Node{Id: "local", Addr: c.addr, Mcpu: 4}
	probe.DataSource = makeRuntimeFilterConsumerScope(tag, probe.NodeInfo).DataSource
	probe.RootOp.(*hashjoin.HashJoin).RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{Tag: tag, Expr: &plan.Expr{}}}
	c.compileBuildSideForBroadcastJoin(&plan.Node{Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}, []*Scope{probe}, []*Scope{input})
	producer := probe.PreScopes[0]
	require.Equal(t, 1, producer.NodeInfo.Mcpu)
	count := 0
	_ = vm.HandleAllOp(producer.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if c.completeBroadcastBuilds[op] {
			count++
		}
		return nil
	})
	require.Equal(t, 1, count)
	c.validateDeepRuntimeFilterTopology([]int32{tag}, true, []*Scope{probe})
	require.Len(t, probe.DataSource.RuntimeFilterSpecs, 1)
}

func TestDeepRuntimeFilterCompilesAcrossInnerShuffle(t *testing.T) {
	const tag int32 = 7
	c := newLazyUnionAllTestCompile(t)
	c.isPrepare = false
	c.execType, c.addr = plan2.ExecTypeAP_ONECN, "local:6001"
	c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
	c.e = newStubEngineForGenerateNodes("testdb", "t")
	c.proc.SetMessageBoard(message.NewMessageBoard())
	col := plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 0)
	nodes := make([]*plan.Node, 5)
	for _, id := range []int32{0, 1, 3} {
		nodes[id] = &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN,
			TableDef:    &plan.TableDef{Name: "t", Cols: []*plan.ColDef{{Name: "k", Typ: col.Typ}}},
			ObjRef:      &plan.ObjectRef{SchemaName: "testdb", ObjName: "t"},
			ProjectList: []*plan.Expr{plan2.DeepCopyExpr(col)}, Stats: &plan.Stats{Dop: 4}}
	}
	lower := newShuffleJoinTestNode(4)
	lower.NodeId, lower.Children = 2, []int32{1, 0}
	lower.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	retained := plan2.DeepCopyExpr(col)
	retained.GetCol().RelPos = 1 // target scan is the lower join's build side
	lower.ProjectList = []*plan.Expr{retained}
	nodes[2] = lower
	outer := plan2.DeepCopyNode(lower)
	outer.NodeId, outer.Children = 4, []int32{2, 3}
	outer.Stats.HashmapStats = &plan.HashMapStats{}
	outer.ProjectList = []*plan.Expr{plan2.DeepCopyExpr(col)}
	outer.SendMsgList[0].MsgTag = 2
	buildExpr := plan2.GetColExpr(col.Typ, -1, 0)
	outer.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: tag, BuildExpr: buildExpr,
		UpperLimit: 3, ProbeType: &col.Typ, KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1}}
	nodes[0].RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: tag, Expr: plan2.DeepCopyExpr(col)}}
	nodes[4] = outer
	query := &plan.Query{StmtType: plan.Query_SELECT, Nodes: nodes, Steps: []int32{4}}
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
	c.initAnalyzeModule(query)
	tags, safe := plan2.DeepOrdinaryRuntimeFilterTags(query)
	require.True(t, safe)
	require.Equal(t, []int32{tag}, tags)
	c.completeBroadcastBuilds = make(map[vm.Operator]bool)
	var scopes []*Scope
	t.Cleanup(func() {
		for _, scope := range scopes {
			scope.FreeOperator(c)
			scope.release()
		}
		c.proc.Free()
	})
	var err error
	scopes, err = c.compileProductRegion(0, 4, nodes, false, query)
	require.NoError(t, err)
	c.validateDeepRuntimeFilterTopology(tags, safe, scopes)
	physical := collectRuntimeFilterTopology(scopes, tags)
	require.Len(t, physical.producers[tag], 1, "complete broadcast survives lower shuffle")
	require.NotEmpty(t, physical.consumers[tag], "the descendant scan must retain its matched wait")
}

// Every branch of a UNION ALL that no LIMIT can stop starts by itself, so the
// filter of a join in one branch survives compilation. A lazy UNION ALL starts
// its branches in turn and loses it.
func TestDeepRuntimeFilterCompilesUnderUnionAll(t *testing.T) {
	const tag int32 = 7
	for _, tc := range []struct {
		name  string
		limit bool
	}{{name: "concurrent branches"}, {name: "branches in turn", limit: true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newLazyUnionAllTestCompile(t)
			c.isPrepare = false
			c.execType, c.addr = plan2.ExecTypeAP_ONECN, "local:6001"
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
			c.e = newStubEngineForGenerateNodes("testdb", "t")
			c.proc.SetMessageBoard(message.NewMessageBoard())
			col := plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 0)
			scan := func(id int32) *plan.Node {
				return &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN,
					TableDef:    &plan.TableDef{Name: "t", Cols: []*plan.ColDef{{Name: "k", Typ: col.Typ}}},
					ObjRef:      &plan.ObjectRef{SchemaName: "testdb", ObjName: "t"},
					ProjectList: []*plan.Expr{plan2.DeepCopyExpr(col)}, Stats: &plan.Stats{Dop: 4}}
			}
			join := func(id, probe, build int32) *plan.Node {
				node := newShuffleJoinTestNode(4)
				node.NodeId, node.Children = id, []int32{probe, build}
				node.Stats.HashmapStats = &plan.HashMapStats{}
				node.ProjectList = []*plan.Expr{plan2.DeepCopyExpr(col)}
				node.SendMsgList[0].MsgTag = id
				return node
			}
			// (t0 JOIN t1 JOIN t3) UNION ALL t5, where the outer join filters t0.
			nodes := []*plan.Node{scan(0), scan(1), join(2, 0, 1), scan(3), join(4, 2, 3), scan(5),
				{NodeId: 6, NodeType: plan.Node_UNION_ALL, Children: []int32{4, 5},
					ProjectList: []*plan.Expr{plan2.DeepCopyExpr(col)}, Stats: &plan.Stats{Dop: 4}}}
			nodes[4].RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: tag, BuildExpr: plan2.GetColExpr(col.Typ, -1, 0),
				UpperLimit: 3, ProbeType: &col.Typ, KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1}}
			nodes[0].RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: tag, Expr: plan2.DeepCopyExpr(col)}}
			if tc.limit {
				nodes[6].Limit = plan2.MakePlan2Uint64ConstExprWithType(1)
			}
			query := &plan.Query{StmtType: plan.Query_SELECT, Nodes: nodes, Steps: []int32{6}}
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
			c.initAnalyzeModule(query)
			tags, safe := plan2.DeepOrdinaryRuntimeFilterTags(query)
			require.True(t, safe)
			require.Equal(t, []int32{tag}, tags)
			c.completeBroadcastBuilds = make(map[vm.Operator]bool)
			var scopes []*Scope
			t.Cleanup(func() {
				for _, scope := range scopes {
					scope.FreeOperator(c)
					scope.release()
				}
				c.proc.Free()
			})
			var err error
			scopes, err = c.compilePlanScope(0, 6, nodes)
			require.NoError(t, err)
			c.validateDeepRuntimeFilterTopology(tags, safe, scopes)
			physical := collectRuntimeFilterTopology(scopes, tags)
			if tc.limit {
				require.Empty(t, physical.producers[tag])
				require.Empty(t, physical.consumers[tag])
				return
			}
			require.Len(t, physical.producers[tag], 1)
			require.NotEmpty(t, physical.consumers[tag])
		})
	}
}
