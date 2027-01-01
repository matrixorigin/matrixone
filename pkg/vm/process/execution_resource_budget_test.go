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

package process

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
)

// testPhysicalAllocation exercises the capacity controller at the same
// acquire/free boundary used by MPool without exposing a second production
// reservation API.
type testPhysicalAllocation struct {
	generation *ExecutionResourceGeneration
	size       uint64
	released   atomic.Bool
}

type testTransientAdmissionGuard struct {
	mu       sync.Mutex
	held     atomic.Bool
	resolved atomic.Int32
	stopped  atomic.Bool
	budget   *ExecutionResourceBudget
	dropErr  bool
}

func (g *testTransientAdmissionGuard) Lock() {
	g.mu.Lock()
	g.held.Store(true)
}

func (g *testTransientAdmissionGuard) Unlock() {
	g.held.Store(false)
	g.mu.Unlock()
}

func (g *testTransientAdmissionGuard) ResolveAdmissionFailure(err error, stopped bool) error {
	// Snapshot takes the budget mutex, proving it was released before the
	// owner's terminal result is resolved.
	g.budget.Snapshot()
	g.resolved.Add(1)
	g.stopped.Store(stopped)
	if g.dropErr {
		return nil
	}
	return err
}

func TestGuardedTransientMemoryAdmission(t *testing.T) {
	budget := MustNewExecutionResourceBudget(4096, 1024)
	guard := &testTransientAdmissionGuard{budget: budget}
	budget.SetAggregateCapProvider(func() (uint64, error) {
		if guard.held.Load() {
			return 0, errors.New("provider ran under admission guard")
		}
		return 4096, nil
	})
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	defer budget.Close()
	reservation, err := generation.ReserveTransientMemoryGuarded(512, nil, guard)
	require.NoError(t, err)
	require.True(t, reservation.Release())
	require.Zero(t, guard.resolved.Load())
	done := make(chan struct{})
	close(done)
	result := make(chan error, 1)
	go func() {
		_, err := generation.ReserveTransientMemoryGuarded(2048, done, guard)
		result <- err
	}()
	select {
	case err := <-result:
		require.ErrorIs(t, err, ErrExecutionResourceAdmission)
	case <-time.After(5 * time.Second):
		t.Fatal("guarded rejection did not release the budget mutex")
	}
	require.Equal(t, int32(1), guard.resolved.Load())
	require.True(t, guard.stopped.Load())
	require.False(t, guard.held.Load())
	guard.dropErr = true
	reservation, err = generation.ReserveTransientMemoryGuarded(2048, nil, guard)
	require.Nil(t, reservation)
	require.ErrorIs(t, err, ErrExecutionResourceAdmission)
	require.Zero(t, generation.Used())
}

func TestExecutionResourceBudgetObserverDimensionsAreFixed(t *testing.T) {
	components := [...]string{"memory", "recovery_memory", "spill_disk", "spill_fd"}
	events := [...]string{"reserve", "release", "reconcile", "reject"}
	scopes := [...]string{"query", "cn"}
	want := len(components) * len(events) * len(scopes)
	if len(executionResourceBudgetObservers) != want {
		t.Fatalf("observer count = %d, want %d", len(executionResourceBudgetObservers), want)
	}
	for _, component := range components {
		for _, event := range events {
			for _, scope := range scopes {
				key := executionResourceBudgetMetricKey{component: component, event: event, scope: scope}
				if executionResourceBudgetObservers[key] == nil {
					t.Fatalf("missing fixed observer: %+v", key)
				}
			}
		}
	}
	unknown := executionResourceBudgetMetricKey{component: "unknown", event: "reserve", scope: "query"}
	if executionResourceBudgetObservers[unknown] != nil {
		t.Fatal("unknown dimensions must not create a metric observer")
	}
}

func acquireTestPhysicalAllocation(
	generation *ExecutionResourceGeneration,
	size uint64,
) (*testPhysicalAllocation, error) {
	if err := generation.AcquireAllocationCapacity(size); err != nil {
		return nil, err
	}
	return &testPhysicalAllocation{generation: generation, size: size}, nil
}

func (a *testPhysicalAllocation) Release() bool {
	if a == nil || a.generation == nil || !a.released.CompareAndSwap(false, true) {
		return false
	}
	a.generation.ReleaseAllocationCapacity(a.size)
	return true
}

func TestExecutionResourceBudgetPhysicalAllocationLimit(t *testing.T) {
	budget := MustNewExecutionResourceBudget(math.MaxUint64, math.MaxUint64)
	generation, err := budget.OpenGeneration(1)
	if err != nil {
		t.Fatal(err)
	}
	allocation, err := acquireTestPhysicalAllocation(generation, math.MaxUint64)
	if err != nil {
		t.Fatalf("exact limit rejected: %v", err)
	}
	if _, err = acquireTestPhysicalAllocation(generation, 1); !errors.Is(err, ErrExecutionResourceAdmission) {
		t.Fatalf("limit+1 error = %v", err)
	}
	if budget.AggregateUsed() != math.MaxUint64 || generation.Used() != math.MaxUint64 {
		t.Fatal("failed admission changed the physical allocation ledger")
	}
	if !allocation.Release() || allocation.Release() {
		t.Fatal("physical allocation must release exactly once")
	}
	if budget.AggregateUsed() != 0 || generation.Used() != 0 {
		t.Fatal("physical allocation release leaked capacity")
	}
}

func TestExecutionResourceGenerationAvailableMemory(t *testing.T) {
	budget := MustNewExecutionResourceBudget(100, 80)
	first, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer first.Close()
	second, err := budget.OpenGeneration(2)
	require.NoError(t, err)
	defer second.Close()

	available, err := first.AvailableMemory()
	require.NoError(t, err)
	require.Equal(t, uint64(80), available)
	require.NoError(t, first.AcquireAllocationCapacity(20))
	require.NoError(t, second.AcquireAllocationCapacity(50))
	available, err = first.AvailableMemory()
	require.NoError(t, err)
	require.Equal(t, uint64(30), available, "the shared CN limit is tighter than the query limit")
	require.NoError(t, budget.UpdateAggregateCap(60))
	available, err = first.AvailableMemory()
	require.NoError(t, err, "a live CN cap may shrink below already admitted usage")
	require.Zero(t, available)
	require.NoError(t, budget.UpdateAggregateCap(100))
	second.ReleaseAllocationCapacity(50)
	available, err = first.AvailableMemory()
	require.NoError(t, err)
	require.Equal(t, uint64(60), available)
	first.ReleaseAllocationCapacity(20)
	first.Close()
	_, err = first.AvailableMemory()
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
	var missing *ExecutionResourceGeneration
	_, err = missing.AvailableMemory()
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
}

func TestExecutionResourceGenerationHalfMemoryFree(t *testing.T) {
	budget := MustNewExecutionResourceBudget(100, 80)
	first, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer first.Close()
	second, err := budget.OpenGeneration(2)
	require.NoError(t, err)
	defer second.Close()

	require.True(t, first.HalfMemoryFree())
	require.NoError(t, first.AcquireAllocationCapacity(40))
	require.True(t, first.HalfMemoryFree())
	require.NoError(t, first.AcquireAllocationCapacity(1))
	require.False(t, first.HalfMemoryFree(), "the statement uses more than half of its limit")
	require.True(t, second.HalfMemoryFree())
	require.NoError(t, second.AcquireAllocationCapacity(10))
	require.False(t, second.HalfMemoryFree(), "both together use more than half of the CN's memory")
	first.ReleaseAllocationCapacity(41)
	require.True(t, second.HalfMemoryFree())
	second.ReleaseAllocationCapacity(10)
	second.Close()
	require.False(t, second.HalfMemoryFree())
	var missing *ExecutionResourceGeneration
	require.False(t, missing.HalfMemoryFree())
}

func TestExecutionResourceBudgetAdmissionIdentifiesResource(t *testing.T) {
	b := MustNewExecutionResourceBudget(10, 10)
	g, err := b.OpenGenerationWithSpillCaps(1, 10, 5, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)

	tests := []struct {
		name string
		want ExecutionResourceComponent
		call func() error
	}{
		{
			name: "memory",
			want: ExecutionResourceComponentMemory,
			call: func() error {
				return g.AcquireAllocationCapacity(11)
			},
		},
		{
			name: "spill disk",
			want: ExecutionResourceComponentSpillDisk,
			call: func() error {
				_, reserveErr := g.ReserveSpillDisk(6)
				return reserveErr
			},
		},
		{
			name: "spill fd",
			want: ExecutionResourceComponentSpillFD,
			call: func() error {
				_, reserveErr := g.ReserveSpillFD(2)
				return reserveErr
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var budgetErr *ExecutionResourceError
			if err := test.call(); !errors.As(err, &budgetErr) {
				t.Fatalf("error=%v, want typed admission", err)
			}
			if budgetErr.Kind != ExecutionResourceErrorAdmission || budgetErr.Component != test.want {
				t.Fatalf("admission kind/resource=(%d,%d), want=(%d,%d)",
					budgetErr.Kind, budgetErr.Component, ExecutionResourceErrorAdmission, test.want)
			}
		})
	}
}

func TestExecutionResourceBudgetAllocationAccountIsSoleOwner(t *testing.T) {
	budget := MustNewExecutionResourceBudget(10, 10)
	generation, err := budget.OpenGeneration(1)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := mpool.NewAllocationAccountRegistry(1, 2)
	if err != nil {
		t.Fatal(err)
	}
	account, err := registry.OpenWithController(11, generation)
	if err != nil {
		t.Fatal(err)
	}
	mp := mpool.MustNewZero()

	buffer, err := mp.AllocAccounted(10, account, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if generation.Used() != 10 || account.Snapshot().Used != 10 {
		t.Fatal("physical allocation was not charged exactly once")
	}
	if _, err = mp.AllocAccounted(1, account, 1, 1); !errors.Is(err, ErrExecutionResourceAdmission) ||
		!errors.Is(err, mpool.ErrAllocationAccountCapacity) {
		t.Fatalf("capacity error = %v", err)
	}
	if generation.Used() != 10 || account.Snapshot().Used != 10 ||
		registry.LiveAllocationMetadata() != 1 {
		t.Fatal("failed allocation changed account state")
	}

	generation.Close()
	if _, err = mp.AllocAccounted(1, account, 1, 1); !errors.Is(err, mpool.ErrAllocationAccountSealed) {
		t.Fatalf("closed generation error = %v", err)
	}
	mp.Free(buffer)
	if generation.Used() != 0 || account.Snapshot().Used != 0 {
		t.Fatal("MPool.Free did not release the sole charge")
	}
	account.Seal()
	if _, err = registry.Finalize(account); err != nil {
		t.Fatal(err)
	}
}

const (
	optionalPayload  uint64 = 75_502_224
	optionalMargin          = 64<<20 + optionalPayload
	optionalRequired        = optionalPayload + optionalMargin
)

func TestOptionalMemoryBackingRetirement(t *testing.T) {
	const (
		retired  = 2 << 20
		ordinary = 35_610_368
		initial  = 281 << 20
	)
	available := uint64(initial)
	b := NewMemoryHeadroomBudgetForTesting(512<<20, 0, func() (uint64, bool) { return available, true })
	a, err := b.OpenGeneration(1)
	require.NoError(t, err)
	defer a.Close()
	c, err := b.OpenGeneration(2)
	require.NoError(t, err)
	defer c.Close()
	registry, err := a.AllocationAccountRegistry()
	require.NoError(t, err)
	account, err := registry.OpenWithController(retired, a)
	require.NoError(t, err)
	defer func() {
		account.Seal()
		_, err := registry.Finalize(account)
		require.NoError(t, err)
	}()
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	buf, err := mp.AllocAccounted(retired, account, 1, 1)
	require.NoError(t, err)
	freeBuffer := sync.OnceFunc(func() { mp.Free(buf) })
	defer freeBuffer()
	first, err := a.ReserveOptionalMemory(optionalPayload, optionalMargin)
	defer first.Release()
	require.NoError(t, err)
	require.NotNil(t, first)

	// Recreate the two observations of the old decision. Retiring MPool
	// backing needs no budget lock. Returning its charge does.
	done := make(chan struct{})
	// Join the free on every exit, before the deferred releases above.
	var freeing sync.WaitGroup
	defer freeing.Wait()
	func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		before, measured, _ := b.physicalGrowthHeadroomLocked()
		require.True(t, measured)
		require.Equal(t, initial-optionalPayload, before)
		require.Greater(t, before, optionalRequired)
		freeing.Go(func() {
			defer close(done)
			freeBuffer()
		})
		require.Eventually(t, func() bool {
			return b.memoryHeadroomBacking.RetainedCapacity() == 0
		}, 30*time.Second, time.Millisecond)
		after, measured, _ := b.physicalGrowthHeadroomLocked()
		require.True(t, measured)
		require.Equal(t, initial-optionalPayload-retired, after)
		require.Less(t, after, optionalRequired)
		require.Equal(t, optionalPayload+retired, b.aggregateUsed)
		// Neither snapshot admits both margins. The old second check
		// subtracted optionalRequired from after and admitted the bitmap.
		for _, free := range []uint64{before, after} {
			r := c.reserveOptionalMemoryLocked(optionalPayload, optionalMargin, free, true)
			t.Cleanup(func() { r.Release() })
			require.Nil(t, r)
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("MPool charge was not returned")
	}
	second, err := c.ReserveOptionalMemory(optionalPayload, optionalMargin)
	defer second.Release()
	require.NoError(t, err)
	require.Nil(t, second)
	require.Zero(t, c.Used())
	// Next OS sample sees the first bitmap. Both ordinary domains must
	// remain admitted together, even without native backing credit.
	available = initial - optionalPayload
	left, err := a.ReserveTransientMemory(ordinary)
	defer left.Release()
	require.NoError(t, err)
	right, err := c.ReserveTransientMemory(ordinary)
	defer right.Release()
	require.NoError(t, err)
	require.Equal(t, optionalPayload+2*ordinary, b.aggregateUsed)
	require.True(t, left.Release())
	require.True(t, right.Release())
	require.True(t, first.Release())
	require.False(t, first.Release())
	require.Zero(t, b.optionalHeadroom)
	require.Zero(t, b.aggregateUsed)
}

func TestOptionalMemoryHeadroom(t *testing.T) {
	const shared = 2 * optionalRequired
	for _, tc := range []struct {
		name                string
		query, cn, physical uint64
		admit               bool
	}{
		{"exact", optionalRequired, shared, shared, true},
		{"query", optionalRequired - 1, shared, shared, false},
		{"cn", optionalRequired, shared - 1, shared, false},
		{"physical", optionalRequired, shared, shared - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewMemoryHeadroomBudgetForTesting(tc.cn, 0, func() (uint64, bool) { return tc.physical, true })
			a, err := b.OpenGeneration(1)
			require.NoError(t, err)
			defer a.Close()
			c, err := b.OpenGenerationWithCap(2, tc.query)
			require.NoError(t, err)
			defer c.Close()
			first, err := a.ReserveOptionalMemory(optionalPayload, optionalMargin)
			defer first.Release()
			require.NoError(t, err)
			require.NotNil(t, first)
			second, err := c.ReserveOptionalMemory(optionalPayload, optionalMargin)
			defer second.Release()
			require.NoError(t, err)
			require.Equal(t, tc.admit, second != nil)
			require.Equal(t, tc.admit, second.Release())
			require.Zero(t, c.Used())
			require.Equal(t, optionalMargin, b.optionalHeadroom)
			require.True(t, first.Release())
			require.Zero(t, b.aggregateUsed)
			require.Zero(t, b.optionalHeadroom)
		})
	}
}

// A failed measurement is neither exhausted nor ample memory. Ordinary work
// continues on the ledger. Optional work waits for a valid observation.
func TestOptionalMemoryUnavailableMeasurement(t *testing.T) {
	available, measured := uint64(math.MaxUint64), false
	b := NewMemoryHeadroomBudgetForTesting(512<<20, 0, func() (uint64, bool) { return available, measured })
	g, err := b.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	reserve := func(admit bool) {
		t.Helper()
		r, err := g.ReserveOptionalMemory(optionalPayload, optionalMargin)
		defer r.Release()
		require.NoError(t, err)
		require.Equal(t, admit, r != nil)
		if !admit {
			require.Zero(t, g.Used())
			require.Zero(t, b.optionalHeadroom)
		}
	}
	reserve(false)
	ordinary, err := g.ReserveTransientMemory(optionalPayload)
	defer ordinary.Release()
	require.NoError(t, err)
	require.True(t, ordinary.Release())
	measured, available = true, optionalRequired
	reserve(true)
	available--
	reserve(false)
	// Losing the measurement again must not reuse the last valid sample.
	available = math.MaxUint64
	reserve(true)
	measured = false
	reserve(false)
	require.Zero(t, g.Used())
}

func TestOptionalMemoryOverflow(t *testing.T) {
	b := MustNewExecutionResourceBudget(math.MaxUint64, math.MaxUint64)
	g, err := b.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	first, err := g.ReserveOptionalMemory(1, math.MaxUint64-1)
	defer first.Release()
	require.NoError(t, err)
	require.NotNil(t, first)
	second, err := g.ReserveOptionalMemory(2, 0)
	defer second.Release()
	require.NoError(t, err)
	require.Nil(t, second)
	_, err = g.ReserveOptionalMemory(1, math.MaxUint64)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	g.Close()
	_, err = g.ReserveOptionalMemory(1, 0)
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
}

func TestExecutionResourceBudgetTransientMemoryReservation(t *testing.T) {
	budget := MustNewExecutionResourceBudget(10, 10)
	generation, err := budget.OpenGeneration(1)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := generation.ReserveTransientMemory(6)
	if err != nil {
		t.Fatal(err)
	}
	if generation.Used() != 6 {
		t.Fatalf("used = %d, want 6", generation.Used())
	}
	if _, err = generation.ReserveTransientMemory(5); !errors.Is(err, ErrExecutionResourceAdmission) {
		t.Fatalf("capacity error = %v", err)
	}
	if !reservation.Release() || reservation.Release() || generation.Used() != 0 {
		t.Fatal("transient reservation was not released exactly once")
	}
	reservation, err = generation.ReserveTransientMemory(10)
	if err != nil {
		t.Fatal(err)
	}
	generation.Close()
	if _, err = generation.ReserveTransientMemory(1); !errors.Is(err, ErrExecutionResourceClosed) {
		t.Fatalf("closed generation error = %v", err)
	}
	if !reservation.Release() || generation.Used() != 0 {
		t.Fatal("closed generation did not accept the live token release")
	}
}

func TestExecutionResourceAllocationAccountRegistryBounds(t *testing.T) {
	budget := MustNewExecutionResourceBudget(16<<10, 16<<10)
	first, err := budget.OpenGeneration(1)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := first.AllocationAccountRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if registry.GenerationCapacity() != executionResourceAllocationGenerationSlots ||
		registry.MaxAllocationMetadata() != 16<<10 {
		t.Fatal("allocation registry does not follow byte-conservation bounds")
	}
	second, err := budget.OpenGeneration(2)
	if err != nil {
		t.Fatal(err)
	}
	shared, err := second.AllocationAccountRegistry()
	if err != nil || shared != registry {
		t.Fatal("one CN budget created multiple allocation registries")
	}

	large := MustNewExecutionResourceBudget(executionResourceAllocationMetadataMaxSlots+1, executionResourceAllocationMetadataMaxSlots+1)
	largeGeneration, err := large.OpenGeneration(1)
	if err != nil {
		t.Fatal(err)
	}
	largeRegistry, err := largeGeneration.AllocationAccountRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if largeRegistry.MaxAllocationMetadata() != executionResourceAllocationMetadataMaxSlots {
		t.Fatal("allocation metadata exceeded its fixed headroom")
	}
}

func TestExecutionResourceBudgetQueryRejectRollsBackCN(t *testing.T) {
	budget := MustNewExecutionResourceBudget(10, 4)
	first, _ := budget.OpenGeneration(1)
	second, _ := budget.OpenGeneration(2)
	allocation, err := acquireTestPhysicalAllocation(first, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = acquireTestPhysicalAllocation(second, 7); !errors.Is(err, ErrExecutionResourceAdmission) {
		t.Fatalf("query rejection error = %v", err)
	}
	if budget.AggregateUsed() != 4 || second.Used() != 0 {
		t.Fatal("query rejection did not roll back the CN charge")
	}
	allocation.Release()
}

func TestExecutionResourceBudgetConcurrentPhysicalAllocations(t *testing.T) {
	const workers = 64
	budget := MustNewExecutionResourceBudget(workers, workers)
	allocations := make(chan *testPhysicalAllocation, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		generation, err := budget.OpenGeneration(uint64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			allocation, acquireErr := acquireTestPhysicalAllocation(generation, 1)
			if acquireErr != nil {
				t.Errorf("acquire: %v", acquireErr)
				return
			}
			allocations <- allocation
		}()
	}
	wg.Wait()
	close(allocations)
	if budget.AggregateUsed() != workers {
		t.Fatalf("aggregate used = %d", budget.AggregateUsed())
	}
	for allocation := range allocations {
		allocation.Release()
	}
	if budget.AggregateUsed() != 0 {
		t.Fatal("concurrent physical allocations leaked")
	}
}

func TestExecutionResourceGenerationIsolationAndClose(t *testing.T) {
	budget := MustNewExecutionResourceBudget(8, 8)
	oldGeneration, _ := budget.OpenGeneration(1)
	oldAllocation, _ := acquireTestPhysicalAllocation(oldGeneration, 6)
	oldGeneration.Close()
	if _, err := acquireTestPhysicalAllocation(oldGeneration, 1); !errors.Is(err, ErrExecutionResourceClosed) {
		t.Fatalf("closed generation error = %v", err)
	}
	newGeneration, _ := budget.OpenGeneration(2)
	newAllocation, err := acquireTestPhysicalAllocation(newGeneration, 2)
	if err != nil {
		t.Fatal(err)
	}
	oldAllocation.Release()
	if newGeneration.Used() != 2 || budget.AggregateUsed() != 2 {
		t.Fatal("old generation release affected the new generation")
	}
	newAllocation.Release()
	budget.Close()
	if _, err = budget.OpenGeneration(3); !errors.Is(err, ErrExecutionResourceClosed) {
		t.Fatalf("closed budget error = %v", err)
	}
}

func TestExecutionResourceBudgetLiveCapRefresh(t *testing.T) {
	budget := MustNewExecutionResourceBudget(10, 10)
	var capValue atomic.Uint64
	capValue.Store(10)
	var calls atomic.Uint64
	budget.SetAggregateCapProvider(func() (uint64, error) {
		calls.Add(1)
		return capValue.Load(), nil
	})
	budget.capRefreshTTL = time.Hour
	generation, _ := budget.OpenGeneration(1)
	first, err := acquireTestPhysicalAllocation(generation, 8)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("provider calls = %d", calls.Load())
	}
	capValue.Store(6)
	cachedAllocation, err := acquireTestPhysicalAllocation(generation, 1)
	if err != nil {
		t.Fatalf("cached cap should remain valid: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatal("cached fast path sampled the provider")
	}
	first.Release()
	cachedAllocation.Release()
	// Invalidate the cache to model the next observation interval.
	budget.mu.Lock()
	budget.capCached = false
	budget.mu.Unlock()
	if _, err = acquireTestPhysicalAllocation(generation, 7); !errors.Is(err, ErrExecutionResourceAdmission) {
		t.Fatalf("shrunk live cap error = %v", err)
	}
	if budget.AggregateCap() != 6 {
		t.Fatalf("aggregate cap = %d", budget.AggregateCap())
	}
}

func TestExecutionResourceBudgetSpillLedgers(t *testing.T) {
	budget := MustNewExecutionResourceBudget(64, 64)
	generation, _ := budget.OpenGeneration(1)
	disk, err := generation.ReserveSpillDisk(100)
	if err != nil {
		t.Fatal(err)
	}
	fd, err := generation.ReserveSpillFD(2)
	if err != nil {
		t.Fatal(err)
	}
	if err = disk.Grow(25); err != nil || disk.Size() != 125 {
		t.Fatalf("disk grow: size=%d err=%v", disk.Size(), err)
	}
	if ok, reconcileErr := disk.ReconcileDown(40); !ok || reconcileErr != nil {
		t.Fatalf("disk reconcile: ok=%v err=%v", ok, reconcileErr)
	}
	generation.Close()
	if _, err = generation.ReserveSpillDisk(1); !errors.Is(err, ErrExecutionResourceClosed) {
		t.Fatalf("closed spill error = %v", err)
	}
	disk.Release()
	fd.Release()
	if budget.SpillDiskUsed() != 0 || budget.SpillFDUsed() != 0 {
		t.Fatal("spill reservations leaked")
	}
}

func TestExecutionResourceBudgetAvailableSpillResources(t *testing.T) {
	var absent *ExecutionResourceGeneration
	_, _, err := absent.AvailableSpillResources()
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	budget := MustNewExecutionResourceBudget(1024, 1024)
	t.Cleanup(budget.Close)
	require.NoError(t, budget.SetSpillCaps(256, 4))
	first, err := budget.OpenGenerationWithSpillCaps(1, 1024, 128, 2)
	require.NoError(t, err)
	t.Cleanup(first.Close)
	other, err := budget.OpenGenerationWithSpillCaps(2, 1024, 256, 4)
	require.NoError(t, err)
	t.Cleanup(other.Close)
	firstDisk, err := first.ReserveSpillDisk(32)
	require.NoError(t, err)
	t.Cleanup(func() { firstDisk.Release() })
	firstFD, err := first.ReserveSpillFD(1)
	require.NoError(t, err)
	t.Cleanup(func() { firstFD.Release() })
	otherDisk, err := other.ReserveSpillDisk(200)
	require.NoError(t, err)
	t.Cleanup(func() { otherDisk.Release() })
	otherFD, err := other.ReserveSpillFD(2)
	require.NoError(t, err)
	t.Cleanup(func() { otherFD.Release() })

	disk, fds, err := first.AvailableSpillResources()
	require.NoError(t, err)
	require.Equal(t, uint64(24), disk)
	require.Equal(t, uint64(1), fds)
	require.NoError(t, otherDisk.Grow(24))
	lastFD, err := other.ReserveSpillFD(1)
	require.NoError(t, err)
	t.Cleanup(func() { lastFD.Release() })
	disk, fds, err = first.AvailableSpillResources()
	require.NoError(t, err)
	require.Zero(t, disk)
	require.Zero(t, fds)
	otherDisk.Release()
	otherFD.Release()
	lastFD.Release()
	disk, fds, err = first.AvailableSpillResources()
	require.NoError(t, err)
	require.Equal(t, uint64(96), disk)
	require.Equal(t, uint64(1), fds)
	first.Close()
	_, _, err = first.AvailableSpillResources()
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
}

func TestExecutionResourceBudgetAvailableSpillResourcesConcurrent(t *testing.T) {
	budget := MustNewExecutionResourceBudget(1024, 1024)
	t.Cleanup(budget.Close)
	require.NoError(t, budget.SetSpillCaps(256, 4))
	generation, err := budget.OpenGenerationWithSpillCaps(1, 1024, 256, 4)
	require.NoError(t, err)
	t.Cleanup(generation.Close)
	start := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		<-start
		for range 1000 {
			disk, err := generation.ReserveSpillDisk(1)
			if err != nil {
				done <- err
				return
			}
			fd, err := generation.ReserveSpillFD(1)
			if err != nil {
				disk.Release()
				done <- err
				return
			}
			fd.Release()
			disk.Release()
		}
		done <- nil
	}()
	close(start)
	var snapshotErr error
	for range 1000 {
		disk, fds, err := generation.AvailableSpillResources()
		if err != nil || disk > 256 || fds > 4 {
			snapshotErr = fmt.Errorf("invalid spill availability: disk=%d fds=%d err=%v", disk, fds, err)
			break
		}
	}
	require.NoError(t, <-done)
	require.NoError(t, snapshotErr)
}

func TestExecutionResourceBudgetSpillReleaseRejectsLedgerUnderflow(t *testing.T) {
	for _, test := range []struct {
		name    string
		reserve func(*ExecutionResourceGeneration) (func() bool, error)
		corrupt func(*ExecutionResourceBudget, *ExecutionResourceGeneration)
	}{
		{
			name: "disk",
			reserve: func(generation *ExecutionResourceGeneration) (func() bool, error) {
				reservation, err := generation.ReserveSpillDisk(2)
				return reservation.Release, err
			},
			corrupt: func(budget *ExecutionResourceBudget, generation *ExecutionResourceGeneration) {
				generation.spillDiskUsed = 1
				budget.spillDiskUsed = 1
			},
		},
		{
			name: "fd",
			reserve: func(generation *ExecutionResourceGeneration) (func() bool, error) {
				reservation, err := generation.ReserveSpillFD(2)
				return reservation.Release, err
			},
			corrupt: func(budget *ExecutionResourceBudget, generation *ExecutionResourceGeneration) {
				generation.spillFDUsed = 1
				budget.spillFDUsed = 1
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			budget := MustNewExecutionResourceBudget(64, 64)
			generation, err := budget.OpenGeneration(1)
			if err != nil {
				t.Fatal(err)
			}
			release, err := test.reserve(generation)
			if err != nil {
				t.Fatal(err)
			}
			budget.mu.Lock()
			test.corrupt(budget, generation)
			budget.mu.Unlock()
			defer func() {
				if recover() == nil {
					t.Fatal("corrupt spill ledger release did not panic")
				}
			}()
			release()
		})
	}
}

func TestClampSpillFDCapBoundaries(t *testing.T) {
	for _, test := range []struct {
		configured, limit uint64
		known             bool
		want              uint64
	}{
		{2048, 1 << 20, false, 0},
		{0, 1024, true, 0},
		{2048, 64, true, 0},
		{2048, 65, true, 1},
		{2048, 128, true, 64},
		{2048, 1024, true, 768},
		{10, 1024, true, 10},
		{2048, math.MaxUint64, true, 2048},
	} {
		if got := clampSpillFDCap(test.configured, test.limit, test.known); got != test.want {
			t.Fatalf("clampSpillFDCap(%d, %d, %v) = %d, want %d",
				test.configured, test.limit, test.known, got, test.want)
		}
	}
}

func TestSetExecutionResourceBudgetForTesting(t *testing.T) {
	var nilProc *Process
	require.ErrorIs(t, nilProc.SetExecutionResourceBudgetForTesting(nil), ErrExecutionResourceInvalid)
	proc := &Process{Base: &BaseProcess{}}
	require.ErrorIs(t, proc.SetExecutionResourceBudgetForTesting(nil), ErrExecutionResourceInvalid)
	budget := MustNewExecutionResourceBudget(1000, 800)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
	got, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	require.Same(t, generation, got)
	require.ErrorIs(t, proc.SetExecutionResourceBudgetForTesting(generation), ErrExecutionResourceInvalid)
	generation.Close()
	require.ErrorIs(t, (&Process{Base: &BaseProcess{}}).SetExecutionResourceBudgetForTesting(generation), ErrExecutionResourceInvalid)
}

type budgetLockService struct {
	lockservice.LockService
	id string
}

func (ls budgetLockService) GetConfig() lockservice.Config {
	return lockservice.Config{ServiceID: ls.id}
}

func TestNamedCNBudgetIndependentOfLocalBudget(t *testing.T) {
	const id = "__process_local_cn__"
	isolateLocalCNBudget(t)
	local := &Process{Base: &BaseProcess{}}
	named := &Process{Base: &BaseProcess{LockService: budgetLockService{id: id}}}
	localGen, err := local.GetExecutionResourceBudget()
	require.NoError(t, err)
	defer localGen.Close()
	namedGen, err := named.GetExecutionResourceBudget()
	require.NoError(t, err)
	defer namedGen.Close()
	ReleaseCNExecutionResourceBudget("")
	require.False(t, localGen.Closed())
	ReleaseCNExecutionResourceBudget(id)
	require.True(t, namedGen.Closed())
	require.False(t, localGen.Closed())
	require.NotSame(t, localGen.budget, namedGen.budget)
	token, err := localGen.ReserveTransientMemory(1)
	require.NoError(t, err)
	token.Release()
}

func TestGetExecutionResourceBudgetInitializesAndReusesCNAggregate(t *testing.T) {
	isolateLocalCNBudget(t)

	first := &Process{Base: &BaseProcess{Lim: Limitation{Size: 2 << 20, SpillSize: 4 << 20}}}
	firstGeneration, err := first.GetExecutionResourceBudget()
	if err != nil {
		t.Fatal(err)
	}
	if firstGeneration.Cap() != 2<<20 || firstGeneration.SpillDiskCap() != 4<<20 {
		t.Fatalf("first generation limits: %+v", firstGeneration.Snapshot())
	}
	if cached, cachedErr := first.GetExecutionResourceBudget(); cachedErr != nil || cached != firstGeneration {
		t.Fatal("process generation was not cached")
	}
	second := &Process{Base: &BaseProcess{Lim: Limitation{Size: 1 << 20}}}
	secondGeneration, err := second.GetExecutionResourceBudget()
	if err != nil {
		t.Fatal(err)
	}
	if secondGeneration == firstGeneration || secondGeneration.budget != firstGeneration.budget ||
		secondGeneration.Cap() != 1<<20 {
		t.Fatal("second process did not reuse the CN aggregate")
	}
	firstGeneration.Close()
	secondGeneration.Close()
	firstGeneration.budget.Close()
}

func TestResolveExecutionMemoryCeiling(t *testing.T) {
	const gib = uint64(1 << 30)
	ceiling, err := ResolveExecutionMemoryCeiling(ExecutionMemoryCeilingInputs{
		CgroupMemoryMax:       20 * gib,
		HostMemTotal:          10 * gib,
		GlobalMpoolCap:        30 * gib,
		FileCacheHint:         gib,
		ProcessLimitationSize: 2 * gib,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ceiling.EffectiveCN != 10*gib || ceiling.Reserve != 4*gib ||
		ceiling.CNMemoryCap != 6*gib || ceiling.QueryCap != 2*gib {
		t.Fatalf("ceiling = %+v", ceiling)
	}
	if _, err = ResolveExecutionMemoryCeiling(ExecutionMemoryCeilingInputs{
		CgroupMemoryMax: math.MaxUint64,
	}); !errors.Is(err, ErrExecutionMemoryCeilingMissing) {
		t.Fatalf("missing finite source error = %v", err)
	}
	if small, smallErr := ResolveExecutionMemoryCeiling(ExecutionMemoryCeilingInputs{
		HostMemTotal:  3 * gib,
		FileCacheHint: 3 * gib,
	}); smallErr != nil || small.CNMemoryCap != 3*gib/20 || small.QueryCap != small.CNMemoryCap {
		t.Fatalf("small-CN ceiling = %+v, err=%v", small, smallErr)
	}
}

func TestExecutionMemoryHeadroomSafety(t *testing.T) {
	const gib = uint64(1 << 30)
	tests := []struct {
		name    string
		ceiling ExecutionMemoryCeiling
		want    uint64
	}{
		{
			name:    "minimum runtime margin",
			ceiling: ExecutionMemoryCeiling{EffectiveCN: 12 * gib, Reserve: 4 * gib},
			want:    gib,
		},
		{
			name:    "five percent on a large CN",
			ceiling: ExecutionMemoryCeiling{EffectiveCN: 100 * gib, Reserve: 20 * gib},
			want:    5 * gib,
		},
		{
			name:    "bounded by the startup reserve",
			ceiling: ExecutionMemoryCeiling{EffectiveCN: 2 * gib, Reserve: gib / 2},
			want:    gib / 2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := executionMemoryHeadroomSafety(test.ceiling); got != test.want {
				t.Fatalf("safety = %d, want %d", got, test.want)
			}
		})
	}
}

func TestExecutionResourceBudgetUsesCurrentMemoryInputs(t *testing.T) {
	previous := executionResourceProcessMemoryInputs
	executionResourceProcessMemoryInputs = ExecutionMemoryCeilingInputs{HostMemTotal: 8 << 30}
	t.Cleanup(func() { executionResourceProcessMemoryInputs = previous })
	previousHint := fileservice.GlobalMemoryCacheSizeHint.Load()
	fileservice.GlobalMemoryCacheSizeHint.Store(1 << 30)
	t.Cleanup(func() { fileservice.GlobalMemoryCacheSizeHint.Store(previousHint) })

	inputs := executionResourceProcessMemoryInputs
	inputs.FileCacheHint = uint64(fileservice.GlobalMemoryCacheSizeHint.Load())
	ceiling, err := ResolveExecutionMemoryCeiling(inputs)
	if err != nil || ceiling.CNMemoryCap == 0 {
		t.Fatalf("current memory inputs did not produce a finite cap: %+v %v", ceiling, err)
	}
	proc := &Process{Base: &BaseProcess{Lim: Limitation{Size: 2 << 20}}}
	before := proc.ExecutionResourceSnapshot()
	cap, err := proc.ExecutionQueryCapHint()
	require.NoError(t, err)
	require.EqualValues(t, 2<<20, cap)
	require.Equal(t, before, proc.ExecutionResourceSnapshot(), "planning must not open a generation")
}

func BenchmarkExecutionResourceBudgetAllocationAccount(b *testing.B) {
	for _, accounted := range []bool{false, true} {
		mode := "unaccounted"
		if accounted {
			mode = "accounted"
		}
		for _, size := range []int{64, 4 << 10, 64 << 10} {
			b.Run(mode+"/alloc-free/"+fmt.Sprint(size), func(b *testing.B) {
				mp := mpool.MustNewZero()
				var generation *ExecutionResourceGeneration
				var registry *mpool.AllocationAccountRegistry
				var account *mpool.AllocationAccount
				if accounted {
					budget := MustNewExecutionResourceBudget(math.MaxUint64, math.MaxUint64)
					var err error
					generation, err = budget.OpenGeneration(1)
					if err != nil {
						b.Fatal(err)
					}
					registry, err = mpool.NewAllocationAccountRegistry(1, 2)
					if err != nil {
						b.Fatal(err)
					}
					account, err = registry.OpenWithController(math.MaxInt64, generation)
					if err != nil {
						b.Fatal(err)
					}
				}

				b.ReportAllocs()
				b.SetBytes(int64(size))
				b.ResetTimer()
				for range b.N {
					var allocation []byte
					var err error
					if accounted {
						allocation, err = mp.AllocAccounted(size, account, 1, 1)
					} else {
						allocation, err = mp.Alloc(size, true)
					}
					if err != nil {
						b.Fatal(err)
					}
					mp.Free(allocation)
				}
				b.StopTimer()
				if accounted {
					if generation.Used() != 0 || account.Snapshot().Used != 0 {
						b.Fatal("physical allocation capacity leaked")
					}
					if _, _, err := registry.CompleteTerminal(account); err != nil {
						b.Fatal(err)
					}
					generation.Close()
				}
			})
		}
	}
}
