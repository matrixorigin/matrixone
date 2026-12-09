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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// The planner may move one target of a two-target scan domain to the tighter
// domain of the join that probes it. The split then needs two filters where
// the shared domain needs one, and only compilation knows whether the query's
// domain budget holds both. When it does not, or the join's build cannot be a
// source, the shared domain must keep the target rather than leave it
// unfiltered.
//
// Plan: a filtered scan 1 (the source) feeds a domain on scans 0 and 3; join 2
// probes scan 0 and builds on scan 1's rows after a projection.
func TestLocalDomainSplitFallsBackToTheSharedDomain(t *testing.T) {
	for _, tc := range []struct {
		name          string
		source, build float64 // estimated keys of the scan domain and the join build
		edit          func(*hashbuild.HashBuild)
		split         bool
	}{
		{name: "split fits", source: 2e6, build: 1.5e6, split: true},
		// 20M and 15M keys each need a 32 MiB filter: two exceed the 64 MiB
		// query cap, one fits.
		{name: "split exceeds the budget", source: 20e6, build: 15e6},
		{name: "join build cannot be a source", source: 2e6, build: 1.5e6, edit: func(b *hashbuild.HashBuild) {
			b.Conditions = append(b.Conditions, b.Conditions[0])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := localDomainSplitQuery(tc.source, tc.build)
			q.LocalRuntimeFilterDomains = plan2.LocalRuntimeFilterDomains(q, func(*plan.Node, string) float64 { return 250e6 })
			require.Len(t, plan2.LocalDomainDisplaced(q, q.LocalRuntimeFilterDomains), 1, "the planner prefers the join build for scan 0")

			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			cn := engine.Node{Addr: "local", Mcpu: 1}
			scan := func(id int32) (*table_scan.TableScan, *Scope) {
				op := table_scan.NewArgument()
				t.Cleanup(op.Release)
				op.SetAnalyzeControl(int(id), true)
				return op, &Scope{Magic: Remote, NodeInfo: cn, Proc: proc, RootOp: op, DataSource: &Source{node: q.Nodes[id]}}
			}
			probeOp, probe := scan(0)
			sourceOp, source := scan(1)
			factOp, fact := scan(3)
			source.Magic = Normal
			build := hashbuild.NewArgument()
			t.Cleanup(build.Release)
			build.SetAnalyzeControl(2, true)
			build.NeedHashMap = true
			build.Conditions = []*plan.Expr{plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0)}
			if tc.edit != nil {
				tc.edit(build)
			}
			probe.PreScopes = []*Scope{source, {Magic: Merge, NodeInfo: cn, Proc: proc, RootOp: build}}
			fact.PreScopes = []*Scope{probe}
			c := &Compile{addr: "local", cnList: engine.Nodes{cn}, proc: proc, execType: plan2.ExecTypeAP_ONECN}
			t.Cleanup(func() {
				for _, d := range c.localRuntimeDomains {
					d.Close()
				}
			})
			c.bindLocalRuntimeFilterDomains(q, []*Scope{fact})

			require.Len(t, sourceOp.LocalDomainBuilds, 1)
			shared := sourceOp.LocalDomainBuilds[0].Domain
			require.Len(t, factOp.LocalDomainProbes, 1, "scan 3 keeps the scan domain")
			require.Same(t, shared, factOp.LocalDomainProbes[0].Domain)
			require.Len(t, probeOp.LocalDomainProbes, 1, "scan 0 is filtered exactly once")
			if tc.split {
				require.NotNil(t, build.LocalDomain)
				require.Same(t, build.LocalDomain, probeOp.LocalDomainProbes[0].Domain)
				require.Len(t, c.localRuntimeDomains, 2)
			} else {
				require.Nil(t, build.LocalDomain)
				require.Same(t, shared, probeOp.LocalDomainProbes[0].Domain)
				require.Len(t, c.localRuntimeDomains, 1)
			}
		})
	}

	// The budget case is the one the review computed: each filter alone fits,
	// both do not.
	_, scanPeak := runtimefilter.NewLocalDomain(types.T_int64, 20e6, 1, 2, 250e6)
	_, buildPeak := runtimefilter.NewLocalDomain(types.T_int64, 15e6, 1, 1, 250e6)
	_, restPeak := runtimefilter.NewLocalDomain(types.T_int64, 20e6, 1, 1, 250e6)
	require.LessOrEqual(t, scanPeak, runtimefilter.LocalDomainQueryCap)
	require.Greater(t, buildPeak+restPeak, runtimefilter.LocalDomainQueryCap)
}

// localDomainSplitQuery plans scans 0 and 3 (100M rows each) against a filtered
// scan 1 of source rows. Join 2 probes scan 0 with a build of build rows taken
// from scan 1 through projection 5; join 4 probes scan 3 with join 2's output.
func localDomainSplitQuery(source, build float64) *plan.Query {
	typ := plan.Type{Id: int32(types.T_int64)}
	col := func(rel, pos int32) *plan.Expr { return plan2.GetColExpr(typ, rel, pos) }
	eq := func(leftRel, rightRel, leftPos, rightPos int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool), NotNullable: true}, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "=", Obj: function.EncodeOverloadID(int32(function.EQUAL), 0)},
			Args: []*plan.Expr{col(leftRel, leftPos), col(rightRel, rightPos)},
		}}}
	}
	scan := func(id int32, rows float64) *plan.Node {
		return &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{col(0, 0), col(0, 1)},
			TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "key", Typ: typ}, {Name: "other", Typ: typ}}},
			Stats:    &plan.Stats{Outcnt: rows, TableCnt: rows}}
	}
	probe, filtered, fact := scan(0, 100e6), scan(1, 200e6), scan(3, 100e6)
	filtered.Stats.Outcnt = source
	filtered.TableDef.Pkey = &plan.PrimaryKeyDef{PkeyColName: "key", Names: []string{"key"}}
	filtered.FilterList = []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)}
	lower := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 5},
		OnList: []*plan.Expr{eq(0, 1, 0, 0)}, ProjectList: []*plan.Expr{col(0, 0), col(0, 1), col(1, 0)},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
	upper := &plan.Node{NodeId: 4, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{3, 2},
		OnList: []*plan.Expr{eq(0, 1, 0, 2), eq(0, 1, 1, 1)}, ProjectList: []*plan.Expr{col(0, 0)}}
	project := &plan.Node{NodeId: 5, NodeType: plan.Node_PROJECT, Children: []int32{1},
		ProjectList: []*plan.Expr{col(0, 0), col(0, 1)}, Stats: &plan.Stats{Outcnt: build}}
	return &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{4},
		Nodes: []*plan.Node{probe, filtered, lower, fact, upper, project}}
}
