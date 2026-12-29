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

package hashbuild

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// localDomainQuery is the execution generation and message board that the
// builds of one query share.
type localDomainQuery struct {
	generation *process.ExecutionResourceGeneration
	board      *message.MessageBoard
}

func newLocalDomainQuery(t *testing.T) localDomainQuery {
	budget := process.MustNewExecutionResourceBudget(16<<20, 16<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	t.Cleanup(generation.Close)
	return localDomainQuery{generation: generation, board: message.NewMessageBoard()}
}

// localDomainBuild is a hash build of q keyed on an int64 column, bound as
// source id of count of domain.
func localDomainBuild(t *testing.T, q localDomainQuery, domain *runtimefilter.LocalDomain, id, count int) buildTestCase {
	typ := types.T_int64.ToType()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
	tc.proc.SetMessageBoard(q.board)
	require.NoError(t, tc.proc.SetExecutionResourceBudgetForTesting(q.generation))
	tc.arg.LocalDomain, tc.arg.LocalDomainID, tc.arg.LocalDomainSources = domain, id, count
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	return tc
}

func sendKeys(t *testing.T, tc buildTestCase, keys []int64, nulls []uint64) {
	vec := testutil.MakeInt64Vector(keys, nulls, tc.proc.Mp())
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(len(keys))
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, tc.proc.Mp())
}

func domainMembers(t *testing.T, domain *runtimefilter.LocalDomain, tc buildTestCase, keys []int64) []uint8 {
	bloom, empty, err := domain.Wait(waitContext(t))
	require.NoError(t, err)
	require.False(t, empty)
	require.NotNil(t, bloom)
	vec := testutil.MakeInt64Vector(keys, nil, tc.proc.Mp())
	defer vec.Free(tc.proc.Mp())
	mask := make([]uint8, len(keys))
	require.True(t, bloom.TestFixedVectorInto(vec, mask))
	return mask
}

func sealed(domain *runtimefilter.LocalDomain) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err := domain.Wait(ctx)
	return err == nil
}

func TestHashBuildFeedsItsJoinLocalDomain(t *testing.T) {
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1e6)
	require.NotNil(t, domain)
	t.Cleanup(domain.Close)
	tc := localDomainBuild(t, newLocalDomainQuery(t), domain, 0, 0)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	// The key of a NULL row (here 50) never matches, so it is not added.
	sendKeys(t, tc, []int64{10, 20, 50}, []uint64{2})
	sendKeys(t, tc, []int64{30, 40}, nil)
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(batch.EmptyBatch, nil, tc.proc.Mp())
	tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	require.Equal(t, []uint8{1, 1, 1, 1, 0, 0}, domainMembers(t, domain, tc, []int64{10, 20, 30, 40, 50, 1_000_000}))
	rows, _, _ := domain.Stats()
	require.Equal(t, int64(4), rows, "non-NULL build keys")
	stats := tc.arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(5), stats["RuntimeDomainBuildRows"])

	tc.arg.Reset(tc.proc, false, nil)
	require.Nil(t, tc.arg.LocalDomain, "the binding belongs to one execution")
	tc.marg.Reset(tc.proc, false, nil)
	tc.arg.Free(tc.proc, false, nil)
}

// A copy of the join's only compiled build is source ParallelID of
// MaxParallel, like a parallel table scan.
func TestHashBuildCopiesAreLocalDomainSourcesByParallelism(t *testing.T) {
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 2, 1, 1e6)
	require.NotNil(t, domain)
	t.Cleanup(domain.Close)
	builds := make([]buildTestCase, 0, 2)
	q := newLocalDomainQuery(t)
	for worker := range 2 {
		tc := localDomainBuild(t, q, domain, 0, 0)
		tc.arg.SetInfo(&vm.OperatorInfo{ParallelID: int32(worker), MaxParallel: 2})
		require.NoError(t, tc.marg.Prepare(tc.proc))
		require.NoError(t, tc.arg.Prepare(tc.proc))
		builds = append(builds, tc)
	}
	for worker, tc := range builds {
		sendKeys(t, tc, []int64{int64(worker + 1)}, nil)
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
		_, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.Equal(t, worker == 1, sealed(domain), "the domain waits for every build")
	}
	require.Equal(t, []uint8{1, 1}, domainMembers(t, domain, builds[0], []int64{1, 2}))
	for _, tc := range builds {
		tc.arg.Reset(tc.proc, false, nil)
		tc.marg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
	}
}

// The first of two sources drains its hashes without sizing the filter.
// Its share of the domain's build time is exactly that drain.
func TestHashBuildReportsBufferedFlush(t *testing.T) {
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 2, 1, 1e6)
	require.NotNil(t, domain)
	tc := localDomainBuild(t, newLocalDomainQuery(t), domain, 0, 2)
	t.Cleanup(domain.Close)
	require.NoError(t, tc.arg.Prepare(tc.proc))
	t.Cleanup(func() { tc.arg.Free(tc.proc, false, nil) })
	bat := batch.NewWithSize(1)
	t.Cleanup(func() { bat.Clean(tc.proc.Mp()) })
	bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2}, nil, tc.proc.Mp())
	bat.SetRowCount(2)
	require.NoError(t, tc.arg.addLocalDomainKeys(tc.proc, bat))
	add := tc.arg.ctr.domainElapsed
	_, before, _ := domain.Stats()
	tc.arg.completeLocalDomain(false)
	tc.arg.completeLocalDomain(true)
	_, after, _ := domain.Stats()
	stats := tc.arg.OpAnalyzer.GetOpStats().ExtraStats
	require.Equal(t, int64(2), stats["RuntimeDomainBuildRows"])
	require.Equal(t, int64(add+after-before), stats["RuntimeDomainBuildElapsedNs"])
}

// A build that stops before its input ends cannot vouch for the keys it did
// not see: it releases the probe scans with PASS.
func TestHashBuildStoppedEarlyPassesItsLocalDomain(t *testing.T) {
	for _, stop := range []string{"reset", "free"} {
		t.Run(stop, func(t *testing.T) {
			domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1e6)
			require.NotNil(t, domain)
			t.Cleanup(domain.Close)
			tc := localDomainBuild(t, newLocalDomainQuery(t), domain, 0, 1)
			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.False(t, sealed(domain))
			if stop == "reset" {
				tc.arg.Reset(tc.proc, true, context.Canceled)
			} else {
				tc.arg.Free(tc.proc, true, context.Canceled)
			}
			bloom, empty, err := domain.Wait(waitContext(t))
			require.NoError(t, err)
			require.Nil(t, bloom, "no rejection without the whole build")
			require.False(t, empty)
			require.Equal(t, runtimefilter.LocalDomainPartial, domain.Snapshot().PassReason)
			if stop == "reset" {
				tc.arg.Free(tc.proc, false, nil)
			}
		})
	}
}

// Only a key column can be added batch by batch; a build whose batch lacks
// it passes instead of guessing.
func TestHashBuildLocalDomainNeedsItsKeyColumn(t *testing.T) {
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1e6)
	require.NotNil(t, domain)
	t.Cleanup(domain.Close)
	tc := localDomainBuild(t, newLocalDomainQuery(t), domain, 0, 1)
	require.NoError(t, tc.arg.Prepare(tc.proc))
	empty := batch.NewWithSize(0)
	empty.SetRowCount(1)
	require.NoError(t, tc.arg.addLocalDomainKeys(tc.proc, empty))
	bloom, _, err := domain.Wait(waitContext(t))
	require.NoError(t, err)
	require.Nil(t, bloom)
	tc.arg.Free(tc.proc, false, nil)
}

// waitContext bounds a wait, so a source that never completes fails the test
// instead of hanging it.
func waitContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A build offers its published table to a domain that plans a bitmap, whose
// probe then replaces its bloom filter from that table.
func TestHashBuildOffersItsTable(t *testing.T) {
	for _, needBatches := range []bool{true, false} {
		q := newLocalDomainQuery(t)
		domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1e9)
		t.Cleanup(domain.Close)
		domain.PlanBitmap()
		tc := localDomainBuild(t, q, domain, 0, 1)
		tc.arg.NeedBatches = needBatches
		require.NoError(t, tc.marg.Prepare(tc.proc))
		require.NoError(t, tc.arg.Prepare(tc.proc))
		sendKeys(t, tc, []int64{5, 6, 900}, nil)
		tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
		_, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		bloom, _, err := domain.Wait(waitContext(t))
		require.NoError(t, err)
		domain.AddProbeRows(1 << 28)
		probe := domain.NewProbe(bloom)
		keys := make([]int64, 8192)
		copy(keys, []int64{4, 5, 6, 7, 900, 901})
		for i := 6; i < len(keys); i++ {
			keys[i] = 1000 + int64(i)
		}
		vec := testutil.MakeInt64Vector(keys, nil, tc.proc.Mp())
		mask := make([]uint8, vec.Length())
		for i := range int64(5) { // the counts of four batches decide before the fifth
			require.Equal(t, runtimefilter.LocalDomainTested, probe.Test(waitContext(t), vec, mask, (i+1)*8192, nil))
		}
		selected := make([]uint8, 3)
		tested := probe.TestSelected(vec, []int64{1, 2, 4}, selected)
		vec.Free(tc.proc.Mp())
		require.Equal(t, !needBatches, tested)
		stats := tc.arg.OpAnalyzer.GetOpStats().ExtraStats
		if needBatches {
			require.Zero(t, stats["RuntimeDomainBitmapNoBatches"])
			require.Equal(t, []uint8{0, 1, 1, 0, 1, 0, 0, 0}, mask[:8])
			require.EqualValues(t, 8192, probe.Stats().Rows)
		} else {
			require.EqualValues(t, 1, stats["RuntimeDomainBitmapNoBatches"])
			require.Equal(t, []uint8{1, 1, 1}, selected)
			require.Zero(t, probe.Stats().Rows)
		}
		tc.arg.Reset(tc.proc, false, nil)
		tc.marg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
	}
}

func TestHashBuildBitmapDeclinesSpill(t *testing.T) {
	domain, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 1, 1, 1e9)
	t.Cleanup(domain.Close)
	domain.PlanBitmap()
	build := &HashBuild{LocalDomain: domain, NeedBatches: true}
	build.OpAnalyzer = process.NewAnalyzer(0, true, false, "hash build")
	build.offerLocalDomainTable(&message.JoinMap{}, true)
	require.False(t, domain.WantsProbeRows())
	require.EqualValues(t, 1, build.OpAnalyzer.GetOpStats().ExtraStats["RuntimeDomainBitmapSpilled"])
}
