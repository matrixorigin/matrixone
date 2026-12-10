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

package runtimefilter

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func localDomainTestProcess(t *testing.T, capacity uint64) (*process.Process, *process.ExecutionResourceGeneration) {
	t.Helper()
	proc := testutil.NewProcess(t)
	proc.SetMessageBoard(message.NewMessageBoard())
	t.Cleanup(proc.Free)
	budget := process.MustNewExecutionResourceBudget(capacity, capacity)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	t.Cleanup(g.Close)
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
	return proc, g
}

func TestLocalDomainCompleteAndIndependentFanout(t *testing.T) {
	proc, g := localDomainTestProcess(t, 16<<20)
	d, peak := NewLocalDomain(types.T_int64, 1000, 2, 8, 1000000)
	require.NotNil(t, d)
	t.Cleanup(d.Close)
	require.NoError(t, d.PrepareProbe(proc))
	keys := testutil.MakeInt64Vector([]int64{1, 10001}, nil, proc.Mp())
	t.Cleanup(func() { keys.Free(proc.Mp()) })
	first, err := d.Begin(proc, 0, 2)
	require.NoError(t, err)
	require.NoError(t, first.AddVector(proc.Ctx, keys, 2))
	first.Complete(false)
	select {
	case <-d.done:
		t.Fatal("partial source domain cannot be published")
	default:
	}
	second, err := d.Begin(proc, 1, 2)
	require.NoError(t, err)
	require.NoError(t, second.AddVector(proc.Ctx, keys, 2))
	second.Complete(false)
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.False(t, empty)
	mask := make([]uint8, 2)
	require.True(t, bloom.TestFixedVectorInto(keys, mask))
	require.Equal(t, []uint8{1, 1}, mask)
	require.Equal(t, peak, g.Snapshot().Used)
	first.Complete(true)
	d.Close()
	d.Close()
	require.Zero(t, g.Snapshot().Used)
}

func TestLocalDomainFallbackAndCancellation(t *testing.T) {
	for _, name := range []string{"empty", "budget", "partial", "cancel", "closed-generation"} {
		t.Run(name, func(t *testing.T) {
			capacity := uint64(16 << 20)
			if name == "budget" {
				capacity = 1
			}
			proc, g := localDomainTestProcess(t, capacity)
			d, _ := NewLocalDomain(types.T_int64, 1000, 2, 4, 1000000)
			t.Cleanup(d.Close)
			if name == "closed-generation" {
				g.Close()
				_, err := d.Begin(proc, 0, 2)
				require.ErrorIs(t, err, process.ErrExecutionResourceClosed)
				_, empty, waitErr := d.Wait(proc.Ctx)
				require.ErrorIs(t, waitErr, process.ErrExecutionResourceClosed)
				require.False(t, empty)
				return
			}
			first, err := d.Begin(proc, 0, 2)
			require.NoError(t, err)
			if name == "cancel" {
				ctx, cancel := context.WithCancel(proc.Ctx)
				cancel()
				_, _, err := d.Wait(ctx)
				require.ErrorIs(t, err, context.Canceled)
				return
			}
			first.Complete(name == "partial")
			if name == "empty" {
				second, err := d.Begin(proc, 1, 2)
				require.NoError(t, err)
				second.Complete(false)
			}
			bloom, empty, err := d.Wait(proc.Ctx)
			require.NoError(t, err)
			if name == "empty" {
				require.NotNil(t, bloom)
				require.True(t, empty)
			} else {
				require.Nil(t, bloom)
				require.False(t, empty, "fallback must never prove an empty domain")
			}
			d.Close()
			require.Zero(t, g.Snapshot().Used)
		})
	}
}

func TestLocalDomainSourceIdentity(t *testing.T) {
	proc, _ := localDomainTestProcess(t, 16<<20)
	d, _ := NewLocalDomain(types.T_uint64, 1000, 2, 1, 1000000)
	t.Cleanup(d.Close)
	first, err := d.Begin(proc, 0, 2)
	require.NoError(t, err)
	_, err = d.Begin(proc, 0, 2)
	require.Error(t, err, "duplicate identity cannot count twice toward completion")
	_, err = d.Begin(proc, 1, 1)
	require.Error(t, err, "source fanout must agree")
	first.Complete(true)
	_, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.False(t, empty)
}

func TestLocalDomainConcurrentSources(t *testing.T) {
	proc, g := localDomainTestProcess(t, 16<<20)
	d, _ := NewLocalDomain(types.T_int64, 1000, 8, 16, 1000000)
	t.Cleanup(d.Close)
	keys := testutil.MakeInt64Vector([]int64{1, 10001}, nil, proc.Mp())
	t.Cleanup(func() { keys.Free(proc.Mp()) })
	var wg sync.WaitGroup
	errors := make(chan error, 8)
	for id := range 8 {
		wg.Go(func() {
			p, err := d.Begin(proc, id, 8)
			if err == nil {
				err = p.AddVector(proc.Ctx, keys, 2)
				p.Complete(err != nil)
			}
			errors <- err
		})
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.False(t, empty)
	mask := make([]uint8, 2)
	require.True(t, bloom.TestFixedVectorInto(keys, mask))
	require.Equal(t, []uint8{1, 1}, mask)
	rows, _, _ := d.Stats()
	require.Equal(t, int64(16), rows)
	d.Close()
	require.Zero(t, g.Snapshot().Used)
}

func TestLocalDomainCompletedCardinalityAdmission(t *testing.T) {
	proc, _ := localDomainTestProcess(t, 16<<20)
	// The estimate fails the 10% ratio. Actual completed keys may still qualify.
	d, _ := NewLocalDomain(types.T_int64, 20, 1, 2, 101)
	require.NotNil(t, d)
	t.Cleanup(d.Close)
	keys := testutil.MakeInt64Vector([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil, proc.Mp())
	t.Cleanup(func() { keys.Free(proc.Mp()) })
	source, err := d.Begin(proc, 0, 1)
	require.NoError(t, err)
	require.NoError(t, source.AddVector(proc.Ctx, keys, 10))
	require.False(t, d.ProbeEligible(101), "partial membership cannot authorize rejection")
	source.Complete(false)
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.NotNil(t, bloom)
	require.False(t, empty)
	require.True(t, d.ProbeEligible(101))
	for _, ndv := range []float64{100, 1, 0, math.NaN(), math.Inf(1)} {
		require.False(t, d.ProbeEligible(ndv), "each probe keeps the strict known 10%% bound")
	}
	snapshot := d.Snapshot()
	require.Equal(t, int64(20), snapshot.EstimatedRows)
	require.Equal(t, int64(10), snapshot.ObservedRows)
	require.Equal(t, 1, snapshot.Finished)
}

func TestLocalDomainFitsFilterToObservedKeys(t *testing.T) {
	proc, g := localDomainTestProcess(t, 16<<20)
	// Estimated 1M keys; 1000 arrive, from two sources.
	d, peak := NewLocalDomain(types.T_int64, 1_000_000, 2, 1, 1e9)
	require.NotNil(t, d)
	t.Cleanup(d.Close)
	direct, ok := bloomfilter.NewBlockedFilter(1000)
	require.True(t, ok)
	t.Cleanup(direct.Free)

	values := make([]int64, 1000)
	for i := range values {
		values[i] = int64(i) * 7919
	}
	var keys [2]*vector.Vector
	for id := range keys {
		keys[id] = testutil.MakeInt64Vector(values[id*500:(id+1)*500], nil, proc.Mp())
		t.Cleanup(func() { keys[id].Free(proc.Mp()) })
		source, err := d.Begin(proc, id, 2)
		require.NoError(t, err)
		require.NoError(t, source.AddVector(proc.Ctx, keys[id], 500))
		source.Complete(false)
	}
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.False(t, empty)
	snapshot := d.Snapshot()
	require.Equal(t, direct.Bytes(), snapshot.FilterBytes, "the published filter fits the 1000 keys, not the estimate")
	require.Equal(t, peak, snapshot.PeakBytes)
	require.Equal(t, peak, g.Snapshot().Used, "the reservation still covers the allocation made before the build")
	for _, vec := range keys {
		mask := make([]uint8, vec.Length())
		require.True(t, bloom.TestFixedVectorInto(vec, mask))
		require.NotContains(t, mask, uint8(0), "no key is lost when the filter shrinks")
	}
}

func TestLocalDomainUnprofitableSourcePassesEarly(t *testing.T) {
	proc, _ := localDomainTestProcess(t, 16<<20)
	d, _ := NewLocalDomain(types.T_int64, 20, 2, 2, 100)
	t.Cleanup(d.Close)
	keys := testutil.MakeInt64Vector([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil, proc.Mp())
	t.Cleanup(func() { keys.Free(proc.Mp()) })
	source, err := d.Begin(proc, 0, 2)
	require.NoError(t, err)
	require.NoError(t, source.AddVector(proc.Ctx, keys, 10))
	// The second producer has not even started; PASS needs no absence proof.
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.Nil(t, bloom)
	require.False(t, empty)
	require.Equal(t, LocalDomainUnprofitable, d.Snapshot().PassReason)
	require.False(t, d.ProbeEligible(100))
	second, err := d.Begin(proc, 1, 2)
	require.NoError(t, err)
	require.NoError(t, second.AddVector(proc.Ctx, keys, 10), "normal source execution continues")
	source.Complete(false)
	second.Complete(false)
}

// A join-build domain may pass a larger share of the probe keys: 10 keys of
// 50 stay profitable under a 0.5 bound (not under the default 0.1), and the
// bound still turns the domain into PASS once reached.
func TestLocalDomainMaxPass(t *testing.T) {
	proc, _ := localDomainTestProcess(t, 16<<20)
	keys := testutil.MakeInt64Vector([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil, proc.Mp())
	t.Cleanup(func() { keys.Free(proc.Mp()) })

	d, _ := NewLocalDomain(types.T_int64, 20, 1, 1, 50)
	t.Cleanup(d.Close)
	d.SetMaxPass(.5)
	source, err := d.Begin(proc, 0, 1)
	require.NoError(t, err)
	require.NoError(t, source.AddVector(proc.Ctx, keys, 10))
	source.Complete(false)
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.NotNil(t, bloom, "20% of the probe NDV is under the 0.5 bound")
	require.False(t, empty)
	require.True(t, d.ProbeEligible(50))
	require.False(t, d.ProbeEligible(20), "10 keys over an NDV of 20 reach the bound")

	d2, _ := NewLocalDomain(types.T_int64, 20, 1, 1, 50)
	t.Cleanup(d2.Close)
	source2, err := d2.Begin(proc, 0, 1)
	require.NoError(t, err)
	require.NoError(t, source2.AddVector(proc.Ctx, keys, 10))
	source2.Complete(false)
	require.Equal(t, LocalDomainUnprofitable, d2.Snapshot().PassReason, "the default bound is 0.1")
}

// A join-build domain preferred for a target of a scan domain is admitted
// with the query's other domains: they reserve first, whichever operator
// starts first, and a shared domain whose every target moved returns its
// memory only when the build domains hold theirs.
func TestLocalDomainAdmissionReservesBaselineFirst(t *testing.T) {
	// 20M keys need about 32 MiB, 10M keys about 16 MiB.
	newDomains := func() (shared, later, build *LocalDomain) {
		shared, _ = NewLocalDomain(types.T_int64, 20e6, 1, 2, 250e6)
		later, _ = NewLocalDomain(types.T_int64, 10e6, 1, 1, 250e6)
		build, _ = NewLocalDomain(types.T_int64, 10e6, 1, 1, 250e6)
		for _, d := range []*LocalDomain{shared, later, build} {
			require.NotNil(t, d)
			t.Cleanup(d.Close)
		}
		return
	}
	for _, tc := range []struct {
		name     string
		capacity uint64
		later    bool // an unrelated baseline domain takes part
		replace  bool // the build domain covers every target of shared
		refused  bool // the build domain is refused
	}{
		{name: "both fit", capacity: 64 << 20},
		{name: "only the shared domain fits", capacity: 40 << 20, refused: true},
		{name: "a later baseline domain is served before the build domain", capacity: 56 << 20, later: true, refused: true},
		{name: "the build domain replaces the shared domain", capacity: 64 << 20, replace: true},
		{name: "a refused build domain replaces nothing", capacity: 40 << 20, replace: true, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, g := localDomainTestProcess(t, tc.capacity)
			shared, later, build := newDomains()
			baseline := []*LocalDomain{shared}
			want := shared.peak
			if tc.later {
				baseline = append(baseline, later)
				want += later.peak
			}
			admission := NewLocalDomainAdmission(baseline, []*LocalDomain{build})
			if tc.replace {
				admission.Replace(shared, build)
			}
			// The build domain's operator starts first.
			require.NoError(t, build.PrepareProbe(proc))
			require.Equal(t, tc.refused, build.AdmissionRefused())
			require.Equal(t, !tc.refused, build.Enabled())
			replaced := tc.replace && !tc.refused
			require.Equal(t, !replaced, shared.Enabled())
			require.False(t, shared.AdmissionRefused())
			if tc.later {
				require.True(t, later.Enabled())
			}
			if replaced {
				want = 0
				require.Equal(t, LocalDomainReplaced, shared.Snapshot().PassReason)
			}
			if !tc.refused {
				want += build.peak
			}
			require.Equal(t, want, g.Snapshot().Used)

			// A replaced domain's source and probes pass without work.
			source, err := shared.Begin(proc, 0, 1)
			require.NoError(t, err)
			source.Complete(false)
			bloom, empty, err := shared.Wait(proc.Ctx)
			require.NoError(t, err)
			require.False(t, empty && replaced)
			require.Equal(t, replaced, bloom == nil)
			for _, d := range []*LocalDomain{shared, later, build} {
				d.Close()
			}
			require.Zero(t, g.Snapshot().Used)
		})
	}
}
