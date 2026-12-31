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
	// The first completion only drains this source. The last completion
	// also sizes and publishes the filter, which is domain-wide work.
	_, before, _ := d.Stats()
	flush := first.Complete(false)
	_, after, _ := d.Stats()
	require.Equal(t, after-before, flush)
	require.Zero(t, first.Complete(false))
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

// Sources add their keys at the same time, under the read lock: no key is
// lost, and the observed count is exact. A Close racing the adds frees the
// filter only once no add is running.
func TestLocalDomainConcurrentSourcesDistinctKeys(t *testing.T) {
	proc, g := localDomainTestProcess(t, 16<<20)
	const sources, batches, perBatch = 8, 4, 500
	d, peak := NewLocalDomain(types.T_int64, sources*batches*perBatch, sources, 1, 100_000_000)
	t.Cleanup(d.Close)
	vecs := make([][]*vector.Vector, sources)
	for id := range vecs {
		for b := range batches {
			keys := make([]int64, perBatch)
			for i := range keys {
				keys[i] = int64(((id*batches+b)*perBatch + i) * 7)
			}
			vec := testutil.MakeInt64Vector(keys, nil, proc.Mp())
			t.Cleanup(func() { vec.Free(proc.Mp()) })
			vecs[id] = append(vecs[id], vec)
		}
	}
	// The reservation covers a scratch for each source that adds at the same
	// time, beside the filter and the stripe locks; one source needs neither.
	filter, ok := bloomfilter.BlockedFilterBytes(sources * batches * perBatch)
	require.True(t, ok)
	const probe = LocalDomainBatchRows*9 + 256
	require.Equal(t, filter+probe+sources*(128+bloomfilter.BlockedFilterScratchBytes)+bloomfilter.BlockedFilterLocksBytes, peak)
	_, single := NewLocalDomain(types.T_int64, sources*batches*perBatch, 1, 1, 100_000_000)
	require.Equal(t, filter+probe+128, single)
	var wg sync.WaitGroup
	failed := make([]error, sources)
	for id := range sources {
		wg.Go(func() {
			p, err := d.Begin(proc, id, sources)
			for _, vec := range vecs[id] {
				if err == nil {
					err = p.AddVector(proc.Ctx, vec, perBatch)
				}
			}
			if err == nil {
				p.Complete(false)
			}
			failed[id] = err
		})
	}
	wg.Wait()
	for _, err := range failed {
		require.NoError(t, err)
	}
	require.Equal(t, peak, g.Snapshot().Used, "the sources' scratch is reserved while they add")
	bloom, empty, err := d.Wait(proc.Ctx)
	require.NoError(t, err)
	require.False(t, empty)
	for id := range vecs {
		for _, vec := range vecs[id] {
			mask := make([]uint8, perBatch)
			require.True(t, bloom.TestFixedVectorInto(vec, mask))
			for _, found := range mask {
				require.Equal(t, uint8(1), found, "no key is lost")
			}
		}
	}
	rows, _, _ := d.Stats()
	require.Equal(t, int64(sources*batches*perBatch), rows)
	d.Close()
	require.Zero(t, g.Snapshot().Used)

	// A budget one byte short of the peak, scratch included, refuses the
	// domain; the peak itself admits it.
	for _, short := range []uint64{1, 0} {
		tightProc, tight := localDomainTestProcess(t, peak-short)
		bounded, _ := NewLocalDomain(types.T_int64, sources*batches*perBatch, sources, 1, 100_000_000)
		t.Cleanup(bounded.Close)
		_, err := bounded.Begin(tightProc, 0, sources)
		require.NoError(t, err)
		require.Equal(t, short != 0, bounded.AdmissionRefused())
		require.Equal(t, short == 0, bounded.Enabled())
		if short == 0 {
			require.Equal(t, peak, tight.Snapshot().Used)
		}
	}

	racing, _ := NewLocalDomain(types.T_int64, sources*batches*perBatch, sources, 1, 100_000_000)
	t.Cleanup(racing.Close)
	for id := range sources {
		wg.Go(func() {
			p, err := racing.Begin(proc, id, sources)
			if err != nil {
				return
			}
			for _, vec := range vecs[id] {
				if p.AddVector(proc.Ctx, vec, perBatch) != nil {
					return
				}
			}
		})
	}
	racing.Close()
	wg.Wait()
	require.Zero(t, g.Snapshot().Used)
}

// A source can finish after another source disabled the filter or the
// execution closed it. No buffered tail may be written after that point.
func TestLocalDomainBufferedCompletion(t *testing.T) {
	proc, g := localDomainTestProcess(t, 16<<20)
	keys := testutil.MakeInt64Vector([]int64{42}, nil, proc.Mp())
	t.Cleanup(func() { keys.Free(proc.Mp()) })
	for _, stop := range []string{"partial", "closed"} {
		t.Run(stop, func(t *testing.T) {
			d, _ := NewLocalDomain(types.T_int64, 1000, 2, 1, 100000)
			require.NotNil(t, d)
			t.Cleanup(d.Close)
			a, err := d.Begin(proc, 0, 2)
			require.NoError(t, err)
			b, err := d.Begin(proc, 1, 2)
			require.NoError(t, err)
			require.NoError(t, a.AddVector(proc.Ctx, keys, 1))
			if stop == "closed" {
				d.Close()
			} else {
				b.Complete(true)
			}
			require.Zero(t, a.Complete(false))
			require.Zero(t, a.Complete(false))
			require.Nil(t, a.scratch)
			if stop == "partial" {
				mask := []uint8{1}
				require.True(t, d.bloom.TestFixedVectorInto(keys, mask))
				require.Zero(t, mask[0], "a disabled domain discards pending hashes")
			}
			f, empty, err := d.Wait(proc.Ctx)
			require.NoError(t, err)
			require.Nil(t, f)
			require.False(t, empty)
			d.Close()
			require.Zero(t, g.Snapshot().Used)
		})
	}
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

// The same 48K keys fit in 64 KiB. An extra size class cuts false
// positives when these keys cover little of the probe domain.
func TestLocalDomainSelectiveFilterFit(t *testing.T) {
	const rows = 6 * LocalDomainBatchRows
	const estimate = 250_000
	const limit = 128 << 10
	for _, tc := range []struct {
		name             string
		count, estimated int
		ndv, maxPass     float64
		bitmap           bool
		want             uint64
	}{
		{name: "selective", count: rows, estimated: estimate, ndv: rows*200 + 1, want: limit},
		// 0.5% actual keys plus the observed false positives fit below
		// 0.6%. Using the padded count for admission would exceed it.
		{name: "actual keys determine admission", count: rows, estimated: estimate, ndv: rows*200 + 1, maxPass: 0.006, want: limit},
		{name: "at density cutoff", count: rows, estimated: estimate, ndv: rows * 200, want: limit / 2},
		{name: "no spare capacity", count: rows, estimated: rows, ndv: 20e6, want: limit / 2},
		{name: "bitmap trial", count: rows, estimated: estimate, ndv: 20e6, bitmap: true, want: limit / 2},
		{name: "already enough bits", count: 5 * LocalDomainBatchRows, estimated: estimate, ndv: 20e6, want: limit / 2},
		{name: "at size cutoff", count: 1 << 16, estimated: estimate, ndv: 20e6, want: limit},
		{name: "larger filter keeps normal sizing", count: 2 * rows, estimated: estimate, ndv: 20e6, want: limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, g := localDomainTestProcess(t, 16<<20)
			d, peak := NewLocalDomain(types.T_int64, int64(tc.estimated), 1, 1, tc.ndv)
			require.NotNil(t, d)
			t.Cleanup(d.Close)
			if tc.maxPass > 0 {
				d.SetMaxPass(tc.maxPass)
			}
			if tc.bitmap {
				d.PlanBitmap()
			}
			source, err := d.Begin(proc, 0, 1)
			require.NoError(t, err)
			storage := d.bloom.Storage()
			// Build on even keys. Probe the adjacent absent odd keys too.
			keys := func(start, parity int) *vector.Vector {
				values := make([]int64, LocalDomainBatchRows)
				for i := range values {
					values[i] = int64(2*(i+start) + parity)
				}
				v := testutil.MakeInt64Vector(values, nil, proc.Mp())
				t.Cleanup(func() { v.Free(proc.Mp()) })
				return v
			}
			added := make([]*vector.Vector, 0, tc.count/LocalDomainBatchRows)
			for offset := 0; offset < tc.count; offset += LocalDomainBatchRows {
				v := keys(offset, 0)
				require.NoError(t, source.AddVector(proc.Ctx, v, v.Length()))
				added = append(added, v)
			}
			source.Complete(false)
			bloom, empty, err := d.Wait(proc.Ctx)
			require.NoError(t, err)
			require.False(t, empty)
			require.NotNil(t, bloom)
			require.Equal(t, tc.want, bloom.Bytes())
			require.Same(t, &storage[0], &bloom.Storage()[0])
			require.Equal(t, int64(tc.count), d.Snapshot().ObservedRows)
			require.Equal(t, peak, g.Snapshot().Used)
			mask := make([]uint8, LocalDomainBatchRows)
			falsePositives := 0
			for i, v := range added {
				require.True(t, bloom.TestFixedVectorInto(v, mask))
				require.NotContains(t, mask, uint8(0))
				require.True(t, bloom.TestFixedVectorInto(keys(i*LocalDomainBatchRows, 1), mask))
				for _, hit := range mask {
					falsePositives += int(hit)
				}
			}
			if tc.count == rows && tc.want == limit {
				require.Less(t, falsePositives, rows/1000)
				require.Less(t, bloom.FalsePositiveRate(), 0.001)
			}
			d.Close()
			require.Zero(t, g.Snapshot().Used)
		})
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
// starts first. A build domain that covers every target of the shared domain
// runs on that domain's reservation, so the two are never both charged.
func TestLocalDomainAdmissionReservesBaselineFirst(t *testing.T) {
	// 20M and 15M keys need a filter of about 32 MiB, 10M keys about 16 MiB.
	const large, medium, small = 20e6, 15e6, 10e6
	for _, tc := range []struct {
		name          string
		shared, build int64
		capacity      uint64 // 0: exactly what the admitted domains may hold
		later         bool   // an unrelated baseline domain takes part
		replace       bool   // the build domain covers every target of shared
		refused       bool   // the build domain is refused
	}{
		{name: "both fit", shared: large, build: small, capacity: 64 << 20},
		{name: "only the shared domain fits", shared: large, build: small, capacity: 40 << 20, refused: true},
		{name: "a later baseline domain is served before the build domain", shared: large, build: small, capacity: 56 << 20, later: true, refused: true},
		{name: "the build domain replaces the shared domain", shared: large, build: small, replace: true},
		// The review's case: 20M, 15M and 10M keys. Reserving the build domain
		// before the shared domain is released would need all three at once.
		{name: "a replacement holds no more than the larger side", shared: large, build: medium, later: true, replace: true},
		{name: "a larger build domain adds only the difference", shared: small, build: large, later: true, replace: true},
		{name: "a refused build domain replaces nothing", shared: small, build: large, capacity: 40 << 20, later: true, replace: true, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared, _ := NewLocalDomain(types.T_int64, tc.shared, 1, 2, 250e6)
			later, _ := NewLocalDomain(types.T_int64, small, 1, 1, 250e6)
			build, _ := NewLocalDomain(types.T_int64, tc.build, 1, 1, 250e6)
			for _, d := range []*LocalDomain{shared, later, build} {
				require.NotNil(t, d)
				t.Cleanup(d.Close)
			}
			baseline := []*LocalDomain{shared}
			want := shared.peak
			if tc.later {
				baseline = append(baseline, later)
				want += later.peak
			}
			replaced := tc.replace && !tc.refused
			switch {
			case replaced:
				want += max(shared.peak, build.peak) - shared.peak
			case !tc.refused:
				want += build.peak
			}
			capacity := tc.capacity
			if capacity == 0 {
				capacity = want
			}
			proc, g := localDomainTestProcess(t, capacity)
			admission := NewLocalDomainAdmission(baseline, []*LocalDomain{build})
			if tc.replace {
				admission.Replace(shared, build)
			}
			// The build domain's operator starts first.
			require.NoError(t, build.PrepareProbe(proc))
			require.Equal(t, tc.refused, build.AdmissionRefused())
			require.Equal(t, !tc.refused, build.Enabled())
			require.Equal(t, !replaced, shared.Enabled())
			require.False(t, shared.AdmissionRefused())
			if tc.later {
				require.True(t, later.Enabled())
			}
			if replaced {
				require.Equal(t, LocalDomainReplaced, shared.Snapshot().PassReason)
			}
			require.Equal(t, want, g.Snapshot().Used)
			require.Equal(t, want, g.Snapshot().PeakUsed, "no reservation is held only for a moment")

			// A replaced domain's source and probes pass without work.
			source, err := shared.Begin(proc, 0, 1)
			require.NoError(t, err)
			source.Complete(false)
			bloom, empty, err := shared.Wait(proc.Ctx)
			require.NoError(t, err)
			require.False(t, empty && replaced)
			require.Equal(t, replaced, bloom == nil)
			// The build domain's own operators find it admitted.
			require.NoError(t, build.PrepareProbe(proc))
			require.Equal(t, want, g.Snapshot().Used)
			for _, d := range []*LocalDomain{shared, later, build} {
				d.Close()
			}
			require.Zero(t, g.Snapshot().Used)
		})
	}
}

// A filter sized for far fewer keys than its sources add passes most absent
// keys. Completion measures that and turns the domain into PASS; the same
// filter at its sized load stays active.
func TestLocalDomainSaturatedFilterPasses(t *testing.T) {
	proc, _ := localDomainTestProcess(t, 16<<20)
	for _, tc := range []struct {
		keys   int64
		active bool
	}{{1_000, true}, {50_000, false}} {
		d, _ := NewLocalDomain(types.T_int64, 1_000, 1, 1, 1e9)
		t.Cleanup(d.Close)
		source, err := d.Begin(proc, 0, 1)
		require.NoError(t, err)
		values := make([]int64, 0, LocalDomainBatchRows)
		for k := int64(0); k < tc.keys; k++ {
			values = append(values, k*7919+1)
			if len(values) == cap(values) || k == tc.keys-1 {
				vec := testutil.MakeInt64Vector(values, nil, proc.Mp())
				require.NoError(t, source.AddVector(proc.Ctx, vec, len(values)))
				vec.Free(proc.Mp())
				values = values[:0]
			}
		}
		source.Complete(false)
		bloom, _, err := d.Wait(proc.Ctx)
		require.NoError(t, err)
		if tc.active {
			require.NotNil(t, bloom, "%d keys", tc.keys)
			require.Equal(t, LocalDomainActive, d.Snapshot().PassReason)
			continue
		}
		require.Nil(t, bloom, "%d keys", tc.keys)
		require.Equal(t, LocalDomainUnprofitable, d.Snapshot().PassReason)
	}
}

// A sized domain reserves and allocates its filter for filterKeys while
// reporting the planner's estimate; it never sizes below the estimate.
func TestSizedLocalDomain(t *testing.T) {
	proc, _ := localDomainTestProcess(t, 16<<20)
	plain, plainPeak := NewLocalDomain(types.T_int64, 1_000, 1, 1, 1e9)
	t.Cleanup(plain.Close)
	sized, sizedPeak := NewSizedLocalDomain(types.T_int64, 1_000, 8_000, 1, 1, 1e9)
	require.NotNil(t, sized)
	t.Cleanup(sized.Close)
	require.Greater(t, sizedPeak, plainPeak)
	require.NoError(t, sized.PrepareProbe(proc))
	snapshot := sized.Snapshot()
	require.EqualValues(t, 1_000, snapshot.EstimatedRows)
	wantBytes, ok := bloomfilter.BlockedFilterBytes(8_000)
	require.True(t, ok)
	require.Equal(t, wantBytes, snapshot.FilterBytes)
	d, _ := NewSizedLocalDomain(types.T_int64, 1_000, 999, 1, 1, 1e9)
	require.Nil(t, d)
}
