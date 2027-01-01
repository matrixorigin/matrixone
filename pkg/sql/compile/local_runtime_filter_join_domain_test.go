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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func joinDomainTestBuild(workers int) localDomainBuild {
	key := plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 1)
	return localDomainBuild{build: &hashbuild.HashBuild{NeedHashMap: true, Conditions: []*plan.Expr{key}}, workers: workers}
}

// Every running build of the join must be a source, or the domain never
// completes and its probe scan waits forever.
func TestJoinBuildDomainSources(t *testing.T) {
	keyType := int32(types.T_int64)
	for _, tc := range []struct {
		name    string
		builds  func() []localDomainBuild
		sources int
	}{
		{name: "one build copied per worker", sources: 18, builds: func() []localDomainBuild {
			return []localDomainBuild{joinDomainTestBuild(18)}
		}},
		{name: "one build per bucket", sources: 3, builds: func() []localDomainBuild {
			return []localDomainBuild{joinDomainTestBuild(1), joinDomainTestBuild(1), joinDomainTestBuild(1)}
		}},
		{name: "copied bucket builds cannot be counted", builds: func() []localDomainBuild {
			return []localDomainBuild{joinDomainTestBuild(1), joinDomainTestBuild(4)}
		}},
		{name: "no build found", builds: func() []localDomainBuild { return nil }},
		{name: "composite key", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.Conditions = append(b.build.Conditions, b.build.Conditions[0])
			return []localDomainBuild{b}
		}},
		{name: "computed key", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.Conditions[0] = plan2.MakePlan2Int64ConstExprWithType(1)
			return []localDomainBuild{b}
		}},
		{name: "key of another type", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.Conditions[0].Typ.Id = int32(types.T_int32)
			return []localDomainBuild{b}
		}},
		{name: "dedup build", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.IsDedup = true
			return []localDomainBuild{b}
		}},
		{name: "build without a map", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.NeedHashMap = false
			return []localDomainBuild{b}
		}},
		{name: "join that owns an ON diagnostic", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(18)
			b.build.JoinDiagnostic = new(colexec.DeferredJoinDiagnostic)
			return []localDomainBuild{b}
		}},
		{name: "one bucket build of a join that owns an ON diagnostic", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.JoinDiagnostic = new(colexec.DeferredJoinDiagnostic)
			return []localDomainBuild{joinDomainTestBuild(1), b}
		}},
		{name: "already a source", builds: func() []localDomainBuild {
			b := joinDomainTestBuild(1)
			b.build.LocalDomain = &runtimefilter.LocalDomain{}
			return []localDomainBuild{b}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.sources, joinBuildDomainSources(tc.builds(), keyType))
		})
	}
}

// ParallelRun runs copies of a scope's operators: each copy of a bound build
// must stay a source, identified by its worker.
func TestDupHashBuildKeepsLocalDomainBinding(t *testing.T) {
	domain := &runtimefilter.LocalDomain{}
	source := joinDomainTestBuild(4).build
	source.LocalDomain = domain
	for worker := range 4 {
		copied := dupOperator(source, worker, 4).(*hashbuild.HashBuild)
		require.Same(t, domain, copied.LocalDomain)
		require.Zero(t, copied.LocalDomainSources, "a single build's copies are identified by parallelism")
		require.Equal(t, int32(worker), copied.ParallelID)
		require.Equal(t, int32(4), copied.GetMaxParallel())
		copied.Release()
	}

	source.LocalDomainID, source.LocalDomainSources = 2, 3
	copied := dupOperator(source, 0, 1).(*hashbuild.HashBuild)
	require.Equal(t, 2, copied.LocalDomainID)
	require.Equal(t, 3, copied.LocalDomainSources)
	copied.Release()
}

// A join-build domain's filter is sized with headroom over the estimate, up to
// the build the domain still accepts (JoinBuildDomainMaxPass of the probe NDV).
func TestJoinBuildDomainKeys(t *testing.T) {
	for _, tc := range []struct{ estimate, ndv, want float64 }{
		{210_000, 15_000_000, 1_680_000},    // TPC-H Q22: 1.9M actual keys still get ~10 bits each
		{5_000_000, 150_000_000, 5_000_000}, // past 4 MiB: the estimate's own size
		{500_000, 150_000_000, 3_355_443},   // 8x would pass 4 MiB of filter
		{2_970_000, 20_000_000, 3_355_443},  // TPC-H Q16: still the 4 MiB its estimate needs
		{1_000, 10_000, 8_000},              // 8x the estimate
		{2_000, 10_000, 9_000},              // capped by the accepted build
		{1_000, 1_000, 1_000},               // never below the estimate
		{20_000, 15_000, 20_000},            // the estimate already exceeds the accepted build
	} {
		require.Equal(t, tc.want, joinBuildDomainKeys(tc.estimate, tc.ndv), "%+v", tc)
	}
}

// An estimate above what the domain's memory cap can size is clamped to the
// largest filter that fits, not refused: TPC-H Q9 estimates 120M build rows
// for 32.6M.
func TestJoinBuildDomainFittingRows(t *testing.T) {
	typ := types.T_int64
	const sources, probes, ndv = 10, 10, 150e6
	require.Equal(t, float64(1e6), joinBuildDomainFittingRows(typ, 1e6, sources, probes, ndv), "a fitting estimate is kept")
	fitted := joinBuildDomainFittingRows(typ, 120e6, sources, probes, ndv)
	require.Less(t, fitted, 120e6)
	domain, peak := runtimefilter.NewLocalDomain(typ, int64(fitted), sources, probes, ndv)
	require.NotNil(t, domain, "the clamped estimate fits")
	require.LessOrEqual(t, peak, runtimefilter.LocalDomainQueryCap)
	domain, _ = runtimefilter.NewLocalDomain(typ, int64(fitted)+1<<20, sources, probes, ndv)
	require.Nil(t, domain, "the clamp is the largest that fits, up to the allocator's size classes")
	require.Equal(t, float64(1), joinBuildDomainFittingRows(typ, 1, sources, probes, ndv))
}

func TestOrderedBitmapUsesUncappedBuildEstimate(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int64)}
	node := &plan.Node{NodeType: plan.Node_JOIN, Children: []int32{0, 1},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{HashmapSize: 42e6}}}
	q := &plan.Query{Nodes: []*plan.Node{
		{TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "key", Typ: typ}}}},
		{}, node,
	}}
	d := &plan.LocalRuntimeFilterDomain{SourceScanNodeId: 2, KeyType: typ.Id,
		Targets: []*plan.LocalRuntimeFilterTarget{{ScanNodeId: 0, ColumnName: "key", ProbeNdv: 150e6}}}
	scans := map[int32][]localDomainScan{0: {{scan: &table_scan.TableScan{}, worker: 10}}}
	builds := map[int32][]localDomainBuild{2: {joinDomainTestBuild(10)}}
	score := func(rows float64) float64 {
		d.BuildRows = rows
		a := prepareLocalDomain(q, d, scans, builds, nil, nil)
		require.NotNil(t, a.domain)
		defer a.domain.Close()
		require.EqualValues(t, 26_843_545, a.domain.Snapshot().EstimatedRows)
		return a.domain.OrderedBitmapCost(0, 603979775, 150e6, joinBuildDomainRows(q, d), true).Score
	}
	require.Greater(t, score(42e6), score(120e6))
	require.Positive(t, score(120e6))
	require.Zero(t, score(130e6))
}

// The planner predicts which scan-sourced domains switch themselves off.
func TestScanDomainMaxPassAgrees(t *testing.T) {
	require.Equal(t, runtimefilter.ScanDomainMaxPass, plan2.ScanDomainMaxPass)
}

// The compiler has already independently proved the logical domain. This
// covers the internal physical ownership contract and actual wire roundtrip.
func TestDistributedJoinDomainFragmentOwnership(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int64)}
	node := &plan.Node{NodeId: 0, NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "key", Typ: typ}}}}
	q := &plan.Query{Nodes: []*plan.Node{node, {}, {NodeType: plan.Node_JOIN, Children: []int32{0, 1},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{HashmapSize: 12}}}}}
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"complete fragment pairs", true},
		{"retained capacity exceeds budget", true},
		{"missing remote build", false},
		{"separate remote fragment", false},
		{"duplicate remote build", false},
		{"incomplete broadcast proof", false},
		{"build requires unfiltered list facts", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			defer proc.Free()
			proc.SetMessageBoard(message.NewMessageBoard())
			closeDomains := func(c *Compile) {
				for _, domain := range c.localRuntimeDomains {
					domain.Close()
				}
			}
			c := &Compile{addr: "local:6001", proc: proc, execType: plan2.ExecTypeAP_MULTICN,
				cnList:                  engine.Nodes{{Addr: "local:6001", Mcpu: 2}, {Addr: "peer:6001", Mcpu: 2}},
				completeBroadcastBuilds: make(map[vm.Operator]bool)}
			defer closeDomains(c)
			makeBuild := func(cn engine.Node) *Scope {
				cn.Mcpu = 1
				build := hashbuild.NewArgument()
				t.Cleanup(build.Release)
				build.NeedHashMap, build.Conditions = true, []*plan.Expr{plan2.GetColExpr(typ, 0, 0)}
				build.SetIdx(2)
				c.noteCompleteBroadcastBuild(build)
				return &Scope{Magic: Remote, NodeInfo: cn, Proc: proc.NewNoContextChildProc(0), RootOp: build}
			}
			makePair := func(cn engine.Node) *Scope {
				scan := table_scan.NewArgument().WithTypes([]plan.Type{typ})
				t.Cleanup(scan.Release)
				scan.SetIdx(0)
				return &Scope{Magic: Remote, NodeInfo: cn, Proc: proc.NewNoContextChildProc(0), RootOp: scan,
					DataSource: &Source{node: node}, PreScopes: []*Scope{makeBuild(cn)}}
			}
			local, remote := makePair(c.cnList[0]), makePair(c.cnList[1])
			group := membershipcollect.NewGroup(0, true)
			defer group.Free()
			local.PreScopes[0].RootOp.(*hashbuild.HashBuild).MembershipGroup = group
			d := &plan.LocalRuntimeFilterDomain{SourceScanNodeId: 2, KeyType: typ.Id, BuildRows: 4096,
				Targets: []*plan.LocalRuntimeFilterTarget{{ScanNodeId: 0, ColumnName: "key", ProbeNdv: 20000}}}
			wantRows := int64(d.BuildRows)
			roots := []*Scope{local, remote}
			switch tc.name {
			case "retained capacity exceeds budget":
				d.BuildRows = 100_000_000
				wantRows = 12 // Fall back to the original hashmap estimate on both ends.
			case "missing remote build":
				remote.PreScopes = nil
			case "separate remote fragment":
				roots = append(roots, remote.PreScopes[0])
				remote.PreScopes = nil
			case "duplicate remote build":
				remote.PreScopes = append(remote.PreScopes, makeBuild(c.cnList[1]))
			case "incomplete broadcast proof":
				delete(c.completeBroadcastBuilds, remote.PreScopes[0].RootOp)
			case "build requires unfiltered list facts":
				remote.PreScopes[0].RootOp.(*hashbuild.HashBuild).NullAwareOuter = true
			}
			c.bindDistributedJoinDomains(q, roots, []*plan.LocalRuntimeFilterDomain{d})
			require.Equal(t, !tc.want, group.Consumes(), "only a bound domain needs all input batches")
			if !tc.want {
				require.Empty(t, c.localRuntimeDomains)
				require.Empty(t, remote.localJoinDomains)
				return
			}
			require.Len(t, c.localRuntimeDomains, 1)
			require.Same(t, c.localRuntimeDomains[0], local.RootOp.(*table_scan.TableScan).LocalDomainProbes[0].Domain)
			require.Empty(t, remote.RootOp.(*table_scan.TableScan).LocalDomainProbes)
			require.Len(t, remote.localJoinDomains, 1)
			require.Equal(t, wantRows, c.localRuntimeDomains[0].Snapshot().EstimatedRows)
			require.Equal(t, wantRows, remote.localJoinDomains[0].EstimatedRows)
			data, err := encodeScope(remote)
			require.NoError(t, err)
			peerProc := testutil.NewPlanProcess(t)
			defer peerProc.Free()
			peerProc.SetMessageBoard(message.NewMessageBoard())
			budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
			generation, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer generation.Close()
			require.NoError(t, peerProc.SetExecutionResourceBudgetForTesting(generation))
			peer := &Compile{addr: remote.NodeInfo.Addr, proc: peerProc}
			decoded, err := decodeScope(data, peerProc, true, newStubEngine())
			require.NoError(t, err)
			defer decoded.release()
			defer closeDomains(peer)
			peer.bindRemoteJoinDomains(decoded)
			require.Len(t, peer.localRuntimeDomains, 1)
			require.NotSame(t, c.localRuntimeDomains[0], peer.localRuntimeDomains[0])
			require.Same(t, peer.localRuntimeDomains[0], decoded.RootOp.(*table_scan.TableScan).LocalDomainProbes[0].Domain)
			require.Same(t, peer.localRuntimeDomains[0], decoded.PreScopes[0].RootOp.(*hashbuild.HashBuild).LocalDomain)
			require.Empty(t, decoded.localJoinDomains)
			// Decoded sibling processes must share the fragment resource
			// generation, not the coordinator or another RPC's budget.
			domain := peer.localRuntimeDomains[0]
			require.Equal(t, wantRows, domain.Snapshot().EstimatedRows)
			require.NoError(t, domain.PrepareProbe(decoded.Proc))
			source, err := domain.Begin(decoded.PreScopes[0].Proc, 0, 1)
			require.NoError(t, err)
			require.Positive(t, generation.Snapshot().Used)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, _, err = domain.Wait(ctx)
			require.ErrorIs(t, err, context.Canceled)
			source.Complete(true)
			filter, empty, err := domain.Wait(context.Background())
			require.NoError(t, err)
			require.Nil(t, filter)
			require.False(t, empty)
			domain.Close()
			require.Zero(t, generation.Snapshot().Used)
		})
	}
}
