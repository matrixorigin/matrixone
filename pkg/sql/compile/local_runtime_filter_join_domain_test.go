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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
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

// The planner predicts which scan-sourced domains switch themselves off.
func TestScanDomainMaxPassAgrees(t *testing.T) {
	require.Equal(t, runtimefilter.ScanDomainMaxPass, plan2.ScanDomainMaxPass)
}
