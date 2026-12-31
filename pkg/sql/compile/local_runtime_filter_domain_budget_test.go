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
	"math"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// The planner may move one target of a two-target scan domain to the tighter
// domain of the join that probes it. The split then needs two filters where
// the shared domain needs one, and only compilation knows whether the query's
// domain budget holds both. When it does not, or the join's build cannot be a
// source, the shared domain must keep the target rather than leave it
// unfiltered. The split may also spend only what the domains admitted
// without it leave: a later domain that fits beside the shared domain must
// not lose its filter to the split.
//
// Plan: a filtered scan 1 (the source) feeds a domain on scans 0 and 3; join 2
// probes scan 0 and builds on scan 1's rows after a projection. With
// unrelated keys, a filtered scan 6 also feeds a domain on scan 7.
func TestLocalDomainSplitFallsBackToTheSharedDomain(t *testing.T) {
	for _, tc := range []struct {
		name          string
		source, build float64 // estimated keys of the scan domain and the join build
		unrelated     float64 // estimated keys of a later scan domain, if any
		edit          func(*hashbuild.HashBuild)
		split         bool
		live          uint64  // memory available when the query runs; 0 is ample
		refused       bool    // the build domain is refused that memory
		single        bool    // scan 0 is the scan domain's only target
		ndv           float64 // distinct keys of every target; 0 is 250M
		replaced      bool    // the shared domain does not run
	}{
		{name: "split fits", source: 2e6, build: 1.5e6, split: true},
		// 20M and 15M keys each need a 32 MiB filter: two exceed the 64 MiB
		// query cap, one fits.
		{name: "split exceeds the budget", source: 20e6, build: 15e6},
		{name: "split and a later domain fit", source: 2e6, build: 1.5e6, unrelated: 1e6, split: true},
		// 20M keys need 32 MiB, 10M keys 16 MiB: the shared domain and the
		// later one fit, the split and the later one do not.
		{name: "split would displace a later domain", source: 20e6, build: 10e6, unrelated: 10e6},
		// The split fits the query cap (32 MiB + 16 MiB), but only 40 MiB is
		// free when the query runs: the shared domain must get it.
		{name: "split fits the cap but not the live memory", source: 20e6, build: 10e6, split: true, live: 40 << 20, refused: true},
		// The build domain takes the shared domain's only target. 20M keys
		// are 13% of the target's 150M, above the 10% a scan domain may pass,
		// so the shared domain is expected to give up: it does not run, and
		// the two 32 MiB filters are never both charged beside the later
		// 16 MiB one.
		{name: "split takes every target of a domain expected to pass", source: 20e6, build: 15e6, unrelated: 10e6, ndv: 150e6,
			split: true, single: true, replaced: true, live: runtimefilter.LocalDomainQueryCap},
		// A shared domain expected to filter its only target stays as the
		// fallback: the build domain can still give up after it is admitted.
		{name: "split takes every target of a domain expected to filter", source: 2e6, build: 1.5e6, split: true, single: true},
		// Such a fallback is not given up for a build domain that does not
		// fit beside it: 20M keys are 8% of the target's.
		{name: "split would replace a domain expected to filter", source: 20e6, build: 15e6, unrelated: 10e6, single: true},
		{name: "join build cannot be a source", source: 2e6, build: 1.5e6, edit: func(b *hashbuild.HashBuild) {
			b.Conditions = append(b.Conditions, b.Conditions[0])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := localDomainSplitQuery(tc.source, tc.build, tc.unrelated)
			if tc.single {
				// Join 4 no longer equates scan 3's key with the source's.
				q.Nodes[4].OnList = q.Nodes[4].OnList[1:]
			}
			q.LocalRuntimeFilterDomains = plan2.LocalRuntimeFilterDomains(q, func(*plan.Node, string) float64 {
				if tc.ndv != 0 {
					return tc.ndv
				}
				return 250e6
			})
			require.Len(t, plan2.LocalDomainDisplaced(q, q.LocalRuntimeFilterDomains), 1, "the planner prefers the join build for scan 0")
			for _, d := range q.LocalRuntimeFilterDomains {
				d.KeyBitmap = true // only a join-build domain uses it
			}

			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			live := tc.live
			if live == 0 {
				live = 1 << 30
			}
			generation, err := process.MustNewExecutionResourceBudget(live, live).OpenGeneration(1)
			require.NoError(t, err)
			t.Cleanup(generation.Close)
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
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
			var laterSourceOp, laterTargetOp *table_scan.TableScan
			if tc.unrelated != 0 {
				var laterSource, laterTarget *Scope
				laterSourceOp, laterSource = scan(6)
				laterTargetOp, laterTarget = scan(7)
				laterSource.Magic = Normal
				laterTarget.PreScopes = []*Scope{laterSource}
				fact.PreScopes = append(fact.PreScopes, laterTarget)
			}
			c := &Compile{addr: "local", cnList: engine.Nodes{cn}, proc: proc, execType: plan2.ExecTypeAP_ONECN}
			t.Cleanup(func() {
				for _, d := range c.localRuntimeDomains {
					d.Close()
				}
			})
			c.bindLocalRuntimeFilterDomains(q, []*Scope{fact})

			require.Len(t, sourceOp.LocalDomainBuilds, 1)
			shared := sourceOp.LocalDomainBuilds[0].Domain
			if tc.single {
				require.Empty(t, factOp.LocalDomainProbes)
			} else {
				require.Len(t, factOp.LocalDomainProbes, 1, "scan 3 keeps the scan domain")
				require.Same(t, shared, factOp.LocalDomainProbes[0].Domain)
				require.Nil(t, factOp.LocalDomainProbes[0].Unless)
			}
			domains := 1
			if tc.unrelated != 0 {
				require.Len(t, laterSourceOp.LocalDomainBuilds, 1, "the later domain keeps its filter")
				require.Len(t, laterTargetOp.LocalDomainProbes, 1)
				require.Same(t, laterSourceOp.LocalDomainBuilds[0].Domain, laterTargetOp.LocalDomainProbes[0].Domain)
				domains++
			}
			if tc.split {
				require.NotNil(t, build.LocalDomain)
				// Scan 0 keeps the shared domain as the fallback of the build
				// domain and uses exactly one of the two.
				require.Len(t, probeOp.LocalDomainProbes, 2)
				require.Same(t, shared, probeOp.LocalDomainProbes[0].Domain)
				require.Same(t, build.LocalDomain, probeOp.LocalDomainProbes[0].Unless)
				require.Same(t, build.LocalDomain, probeOp.LocalDomainProbes[1].Domain)
				require.Nil(t, probeOp.LocalDomainProbes[1].Unless)
				require.False(t, build.LocalDomain.WantsProbeRows(), "a filter with a fallback stays a bloom filter")
				domains++
			} else {
				require.Nil(t, build.LocalDomain)
				require.Len(t, probeOp.LocalDomainProbes, 1, "scan 0 is filtered exactly once")
				require.Same(t, shared, probeOp.LocalDomainProbes[0].Domain)
				require.Nil(t, probeOp.LocalDomainProbes[0].Unless)
			}
			require.Len(t, c.localRuntimeDomains, domains)
			if !tc.split {
				return
			}
			// The build's operator starts first: the worst order for the
			// shared domain, which must still reserve before the build domain.
			require.NoError(t, build.LocalDomain.PrepareProbe(proc))
			require.Equal(t, tc.refused, build.LocalDomain.AdmissionRefused())
			if !tc.refused {
				// The build filter keeps its headroom over the estimate.
				ndv := tc.ndv
				if ndv == 0 {
					ndv = 250e6
				}
				want, ok := bloomfilter.BlockedFilterBytes(int64(math.Ceil(joinBuildDomainKeys(tc.build, ndv))))
				require.True(t, ok)
				require.Equal(t, want, build.LocalDomain.Snapshot().FilterBytes)
			}
			require.Equal(t, !tc.refused, build.LocalDomain.Enabled())
			require.False(t, shared.AdmissionRefused())
			require.LessOrEqual(t, generation.Snapshot().PeakUsed, runtimefilter.LocalDomainQueryCap)
			if tc.replaced {
				require.Equal(t, runtimefilter.LocalDomainReplaced, shared.Snapshot().PassReason)
				return
			}
			require.True(t, shared.Enabled(), "scan 3, and scan 0 if the build domain is refused, keep the shared filter")
			if tc.refused {
				return
			}
			// The build gives up after admission: the shared domain is still
			// there for scan 0 (LocalDomainBinding.Unless).
			buildSource, err := build.LocalDomain.Begin(proc, 0, 1)
			require.NoError(t, err)
			buildSource.Complete(true)
			require.False(t, build.LocalDomain.Enabled())
			sharedSource, err := shared.Begin(proc, 0, 1)
			require.NoError(t, err)
			sharedSource.Complete(false)
			bloom, _, err := shared.Wait(proc.Ctx)
			require.NoError(t, err)
			require.NotNil(t, bloom, "the fallback completes with a filter")
		})
	}

	// The budget case is the one the review computed: each filter alone fits,
	// both do not.
	_, scanPeak := runtimefilter.NewLocalDomain(types.T_int64, 20e6, 1, 2, 250e6)
	_, buildPeak := runtimefilter.NewLocalDomain(types.T_int64, 15e6, 1, 1, 250e6)
	_, restPeak := runtimefilter.NewLocalDomain(types.T_int64, 20e6, 1, 1, 250e6)
	require.LessOrEqual(t, scanPeak, runtimefilter.LocalDomainQueryCap)
	require.Greater(t, buildPeak+restPeak, runtimefilter.LocalDomainQueryCap)

	// The displacement case: the split alone fits, and so do the shared
	// domain and the later one, but not the split and the later one.
	_, buildPeak = runtimefilter.NewLocalDomain(types.T_int64, 10e6, 1, 1, 250e6)
	_, laterPeak := runtimefilter.NewLocalDomain(types.T_int64, 10e6, 1, 1, 250e6)
	require.LessOrEqual(t, restPeak+buildPeak, runtimefilter.LocalDomainQueryCap)
	require.LessOrEqual(t, scanPeak+laterPeak, runtimefilter.LocalDomainQueryCap)
	require.Greater(t, restPeak+buildPeak+laterPeak, runtimefilter.LocalDomainQueryCap)
}

// A join-build filter is sized with headroom over the planner's estimate when
// the budget holds it, and for the estimate when only that fits, alongside the
// admissions made with it. Nothing is admitted when even the estimate does not
// fit, or when one admission cannot run.
func TestFitLocalDomainsFallsBackToTheEstimate(t *testing.T) {
	domain := func(rows, filterKeys int64) localDomainAdmission {
		d, peak := runtimefilter.NewSizedLocalDomain(types.T_int64, rows, filterKeys, 1, 1, 250e6)
		require.NotNil(t, d)
		t.Cleanup(d.Close)
		return localDomainAdmission{domain: d, peak: peak}
	}
	estimate := domain(1e6, 1e6)
	build := domain(1e6, int64(joinBuildDomainKeys(1e6, 250e6)))
	build.estimate = &estimate
	scan := domain(2e6, 2e6)
	require.Greater(t, build.peak, estimate.peak, "1M keys get headroom")

	got, ok := fitLocalDomains(build.peak+scan.peak, build, scan)
	require.True(t, ok)
	require.Same(t, build.domain, got[0].domain, "the headroom fits")
	require.Same(t, scan.domain, got[1].domain)

	got, ok = fitLocalDomains(build.peak+scan.peak-1, build, scan)
	require.True(t, ok)
	require.Same(t, estimate.domain, got[0].domain, "only the estimate fits")
	require.Same(t, scan.domain, got[1].domain)

	_, ok = fitLocalDomains(estimate.peak+scan.peak-1, build, scan)
	require.False(t, ok, "not even the estimate fits")

	// A join-build domain that takes a target from a scan domain reserves
	// after every other domain. It keeps that place at the smaller size: with
	// it lost, the domains get no shared admission and a build that starts
	// first can take the memory a domain admitted before it needs.
	target := &plan.LocalRuntimeFilterTarget{ScanNodeId: 0, ColumnName: "k"}
	moved := &plan.LocalRuntimeFilterDomain{SourceScanNodeId: 2, Targets: []*plan.LocalRuntimeFilterTarget{target}}
	parts := splitLocalDomain(&plan.LocalRuntimeFilterDomain{SourceScanNodeId: 1, Targets: []*plan.LocalRuntimeFilterTarget{target}},
		[]*plan.LocalRuntimeFilterDomain{moved}, func(*plan.LocalRuntimeFilterDomain) localDomainAdmission { return build })
	require.Len(t, parts, 1, "the scan domain keeps no target of its own")
	require.True(t, parts[0].preferred)
	got, ok = fitLocalDomains(build.peak, parts[0])
	require.True(t, ok)
	require.Same(t, build.domain, got[0].domain)
	require.True(t, got[0].preferred)
	got, ok = fitLocalDomains(build.peak+scan.peak-1, parts[0], scan)
	require.True(t, ok)
	require.Same(t, estimate.domain, got[0].domain, "only the estimate fits")
	require.True(t, got[0].preferred, "the smaller filter keeps the build domain's place")
	require.False(t, got[1].preferred, "a scan domain stays in the baseline")
	_, ok = fitLocalDomains(scan.peak-1, scan)
	require.False(t, ok, "a scan domain has no smaller size")
	_, ok = fitLocalDomains(math.MaxUint64/2, build, localDomainAdmission{})
	require.False(t, ok, "an admission that cannot run")
}

// localDomainSplitQuery plans scans 0 and 3 (100M rows each) against a filtered
// scan 1 of source rows. Join 2 probes scan 0 with a build of build rows taken
// from scan 1 through projection 5; join 4 probes scan 3 with join 2's output.
// With unrelated rows, join 8 probes scan 7 (100M rows) with a filtered scan 6
// of unrelated rows, and join 9 joins it to join 4 on the other column, which
// no domain sources.
func localDomainSplitQuery(source, build, unrelated float64) *plan.Query {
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
		OnList: []*plan.Expr{eq(0, 1, 0, 2), eq(0, 1, 1, 1)}, ProjectList: []*plan.Expr{col(0, 0), col(0, 1)}}
	project := &plan.Node{NodeId: 5, NodeType: plan.Node_PROJECT, Children: []int32{1},
		ProjectList: []*plan.Expr{col(0, 0), col(0, 1)}, Stats: &plan.Stats{Outcnt: build}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{4},
		Nodes: []*plan.Node{probe, filtered, lower, fact, upper, project}}
	if unrelated == 0 {
		return q
	}
	laterSource, laterTarget := scan(6, 200e6), scan(7, 100e6)
	laterSource.Stats.Outcnt = unrelated
	laterSource.TableDef.Pkey = &plan.PrimaryKeyDef{PkeyColName: "key", Names: []string{"key"}}
	laterSource.FilterList = []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)}
	later := &plan.Node{NodeId: 8, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{7, 6},
		OnList: []*plan.Expr{eq(0, 1, 0, 0)}, ProjectList: []*plan.Expr{col(0, 0), col(0, 1)},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
	top := &plan.Node{NodeId: 9, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{4, 8},
		OnList: []*plan.Expr{eq(0, 1, 1, 1)}, ProjectList: []*plan.Expr{col(0, 0)}}
	q.Steps = []int32{9}
	q.Nodes = append(q.Nodes, laterSource, laterTarget, later, top)
	return q
}

// Rebind the same plan with a different estimate. Only the first execution
// retires the fallback, so only that build can overwrite the filter.
func TestExactKeySetFallbackPerExecution(t *testing.T) {
	q := localDomainSplitQuery(2e6, 1.5e6, 0)
	q.Nodes[4].OnList = q.Nodes[4].OnList[1:]
	q.LocalRuntimeFilterDomains = plan2.LocalRuntimeFilterDomains(q, func(*plan.Node, string) float64 { return 250e6 })
	require.Len(t, plan2.LocalDomainDisplaced(q, q.LocalRuntimeFilterDomains), 1)
	c := Compile{affectRows: &atomic.Uint64{}}
	var last *runtimefilter.LocalDomain
	for _, ndv := range []float64{15e6, 250e6} {
		for _, d := range q.LocalRuntimeFilterDomains {
			d.KeyBitmap = true
			for _, target := range d.Targets {
				target.ProbeNdv = ndv
			}
		}
		proc := testutil.NewProcess(t)
		proc.SetMessageBoard(message.NewMessageBoard())
		g, err := process.MustNewExecutionResourceBudget(64<<20, 64<<20).OpenGeneration(1)
		require.NoError(t, err)
		t.Cleanup(g.Close)
		require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
		cn := engine.Node{Addr: "local", Mcpu: 1}
		c.addr, c.cnList, c.proc, c.execType = cn.Addr, engine.Nodes{cn}, proc, plan2.ExecTypeAP_ONECN
		c.MessageBoard = proc.GetMessageBoard()
		scan := func(id int32) *Scope {
			op := table_scan.NewArgument()
			t.Cleanup(op.Release)
			op.SetAnalyzeControl(int(id), true)
			return &Scope{Magic: Normal, NodeInfo: cn, Proc: proc, RootOp: op, DataSource: &Source{node: q.Nodes[id]}}
		}
		probe, source := scan(0), scan(1)
		build, join := hashbuild.NewArgument(), hashjoin.NewArgument()
		t.Cleanup(build.Release)
		t.Cleanup(join.Release)
		build.SetAnalyzeControl(2, true)
		join.SetAnalyzeControl(2, true)
		build.NeedHashMap, build.HashOnPK = true, true
		build.Conditions = []*plan.Expr{plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0)}
		join.JoinType, join.HashOnPK = plan.Node_INNER, true
		join.EqConds = [][]*plan.Expr{build.Conditions, build.Conditions}
		join.AppendChild(probe.RootOp)
		probe.Magic, probe.RootOp = Remote, join
		probe.PreScopes = []*Scope{source, {Magic: Merge, NodeInfo: cn, Proc: proc, RootOp: build}}
		c.bindLocalRuntimeFilterDomains(q, []*Scope{probe})
		d := build.LocalDomain
		require.NotNil(t, d)
		if last != nil {
			require.NotSame(t, last, d)
			_, err := last.Begin(proc, 0, 1)
			require.Error(t, err)
		}
		src, err := d.Begin(proc, 0, 1)
		require.NoError(t, err)
		require.True(t, src.WantsExactKeySet())
		b := batch.NewWithSize(1)
		b.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 3}, nil, proc.Mp())
		b.SetRowCount(2)
		require.NoError(t, src.AddVector(proc.Ctx, b.Vecs[0], 2))
		set, err := src.TryExactKeySet(proc.Ctx, []*batch.Batch{b}, 0)
		require.NoError(t, err)
		src.Complete(false)
		shared := source.RootOp.(*table_scan.TableScan).LocalDomainBuilds[0].Domain
		if last == nil {
			require.Equal(t, runtimefilter.LocalDomainReplaced, shared.Snapshot().PassReason)
			require.NotNil(t, set)
			set.Free()
		} else {
			require.True(t, shared.Enabled())
			require.Nil(t, set)
			bloom, _, err := d.Wait(proc.Ctx)
			require.NoError(t, err)
			require.NotNil(t, bloom)
			var mask [2]byte
			require.True(t, bloom.TestFixedVectorInto(b.Vecs[0], mask[:]))
			require.Equal(t, [2]byte{1, 1}, mask)
		}
		b.Clean(proc.Mp())
		last = d
		c.clear()
	}
}
