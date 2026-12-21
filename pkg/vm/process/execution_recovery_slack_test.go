// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package process

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// requireRecoverySlackLedger checks the slack bookkeeping: the budget's total
// is the sum over the generations it lists, a generation is listed exactly
// when it holds slack, and the rest of the ledger still covers every floor.
func requireRecoverySlackLedger(t *testing.T, b *ExecutionResourceBudget, generations ...*ExecutionResourceGeneration) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	requireRecoverySlackLedgerLocked(t, b, generations...)
	b.syncAllRecoverySlackLocked()
	requireRecoverySlackLedgerLocked(t, b, generations...)
}

func requireRecoverySlackLedgerLocked(t *testing.T, b *ExecutionResourceBudget, generations ...*ExecutionResourceGeneration) {
	t.Helper()
	for _, g := range generations {
		require.LessOrEqual(t, g.recoverySlackLeft.Load()&^recoverySlackFrozen, g.recoverySlack,
			"the undrawn slack is part of the slack the ledger counts")
		_, listed := b.recoverySlackOwners[g]
		require.Equal(t, g.recoverySlack != 0, listed)
		require.LessOrEqual(t, g.recoverySlack, g.used)
		require.LessOrEqual(t, g.recoveryCapacityUnused, g.used-g.recoverySlack)
	}
	total := uint64(0)
	for g := range b.recoverySlackOwners {
		require.NotZero(t, g.recoverySlack)
		total += g.recoverySlack
	}
	require.Equal(t, total, b.recoverySlack)
	require.LessOrEqual(t, b.recoverySlack, b.aggregateUsed)
	require.LessOrEqual(t, b.recoveryCapacityUnused, b.aggregateUsed-b.recoverySlack)
}

// recoverySlack returns g's undrawn slack.
func recoverySlack(b *ExecutionResourceBudget, g *ExecutionResourceGeneration) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	g.syncRecoverySlackLocked()
	return g.recoverySlack
}

// A floor raised in small increments is exact after every raise, holds at
// most one step of slack, and takes the admission path once per step.
func TestRecoverySlackAmortizesFloorRaises(t *testing.T) {
	const raise, step, raises = uint64(2 << 10), uint64(64 << 10), 320
	budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, recovery.Close()) }()

	for i := uint64(1); i <= raises; i++ {
		require.NoError(t, recovery.EnsureCapacityInSteps(i*raise, step))
		capacity, _ := recovery.Snapshot()
		require.Equal(t, i*raise, capacity, "the floor stays exact")
		require.Equal(t, i*raise, g.Used(), "slack is not reported as used")
		require.LessOrEqual(t, recoverySlack(budget, g), step)
		requireRecoverySlackLedger(t, budget, g)
	}
	// One admission charges a raise plus a step; the next 32 raises draw on it.
	require.Equal(t, uint64(10), g.Snapshot().ReserveCount)
	require.Equal(t, raises*raise, g.Snapshot().PeakUsed)

	// An exact raise does not touch the slack.
	slack := recoverySlack(budget, g)
	require.NotZero(t, slack)
	floor := raises*raise + 1
	require.NoError(t, recovery.EnsureCapacity(floor))
	require.Equal(t, slack, recoverySlack(budget, g))

	// A raise larger than the slack uses all of it and admits the rest with a
	// new step.
	floor += slack + raise
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	capacity, _ := recovery.Snapshot()
	require.Equal(t, floor, capacity)
	require.Equal(t, floor, g.Used())
	require.Equal(t, step, recoverySlack(budget, g))
	require.Equal(t, uint64(12), g.Snapshot().ReserveCount)
	requireRecoverySlackLedger(t, budget, g)
}

// Slack never rejects required work, whichever of the two arrives first, at
// each check that can reject it: the query cap, the CN cap and the memory
// sample.
func TestRecoverySlackNeverRejectsRequiredWork(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	type setup struct {
		budget       *ExecutionResourceBudget
		owner, other *ExecutionResourceGeneration
		room         uint64 // bytes required work may take beside the floor
	}
	open := func(t *testing.T, check string) setup {
		const capacity = uint64(1 << 20)
		var s setup
		var err error
		switch check {
		case "query cap":
			s.budget = MustNewExecutionResourceBudget(2*capacity, capacity)
		case "CN cap":
			s.budget = MustNewExecutionResourceBudget(capacity, capacity)
		case "memory sample":
			s.budget = MustNewExecutionResourceBudget(4*capacity, 4*capacity)
			s.budget.memoryHeadroomProvider = func() (uint64, bool) { return capacity + 100, true }
			s.budget.memoryHeadroomSafety = 100
			s.budget.memoryHeadroomTTL = time.Hour
			now := time.Unix(1, 0)
			s.budget.memoryHeadroomNow = func() time.Time { return now }
		}
		s.owner, err = s.budget.OpenGeneration(1)
		require.NoError(t, err)
		t.Cleanup(s.owner.Close)
		s.other = s.owner
		if check != "query cap" {
			s.other, err = s.budget.OpenGeneration(2)
			require.NoError(t, err)
			t.Cleanup(s.other.Close)
		}
		if check == "memory sample" {
			// Cache a sample, as an earlier admission would.
			require.NoError(t, s.other.AcquireAllocationCapacity(1))
			s.other.ReleaseAllocationCapacity(1)
		}
		s.room = capacity - floor
		return s
	}
	for _, check := range []string{"query cap", "CN cap", "memory sample"} {
		t.Run(check+"/floor first", func(t *testing.T) {
			s := open(t, check)
			recovery, err := NewExecutionRecoveryCapacity(s.owner)
			require.NoError(t, err)
			defer func() { require.NoError(t, recovery.Close()) }()

			require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
			require.Equal(t, step, recoverySlack(s.budget, s.owner),
				"the budget had room, so the raise took a step of slack")

			require.NoError(t, s.other.AcquireAllocationCapacity(s.room),
				"required work that fits beside the exact floor is admitted")
			require.Zero(t, recoverySlack(s.budget, s.owner), "the slack was reclaimed")
			require.Zero(t, s.other.Snapshot().RejectCount)
			s.other.ReleaseAllocationCapacity(s.room)
			require.Error(t, s.other.AcquireAllocationCapacity(s.room+1),
				"the floor itself stays reserved")
			capacity, _ := recovery.Snapshot()
			require.Equal(t, floor, capacity)
			requireRecoverySlackLedger(t, s.budget, s.owner, s.other)
		})
		t.Run(check+"/required work first", func(t *testing.T) {
			s := open(t, check)
			recovery, err := NewExecutionRecoveryCapacity(s.owner)
			require.NoError(t, err)
			defer func() { require.NoError(t, recovery.Close()) }()

			require.NoError(t, s.other.AcquireAllocationCapacity(s.room))
			defer s.other.ReleaseAllocationCapacity(s.room)
			require.NoError(t, recovery.EnsureCapacityInSteps(floor, step),
				"the exact floor is admitted when the step does not fit")
			require.Zero(t, recoverySlack(s.budget, s.owner))
			require.Zero(t, s.owner.Snapshot().RejectCount,
				"a step that does not fit is not a rejection")
			require.Error(t, recovery.EnsureCapacityInSteps(floor+1, step),
				"a floor the budget cannot hold is still rejected")
			capacity, _ := recovery.Snapshot()
			require.Equal(t, floor, capacity)
			requireRecoverySlackLedger(t, s.budget, s.owner, s.other)
		})
	}
}

// While the CN's usage is above a lowered cap, new reservations fail until
// releases bring usage back under it (UpdateAggregateCap). A floor raise that
// slack could cover is one of them: it is admitted exactly when the exact
// raise is, and the slack is released either way.
func TestRecoverySlackHonorsALoweredCap(t *testing.T) {
	const floor, raise, step = uint64(4 << 10), uint64(2 << 10), uint64(64 << 10)
	for _, tc := range []struct {
		name     string
		cap      uint64
		admitted bool
	}{
		{name: "the raise does not fit", cap: floor + raise - 1},
		{name: "the raise fits", cap: floor + raise, admitted: true},
	} {
		for _, stepped := range []bool{false, true} {
			name := tc.name + "/exact raise"
			if stepped {
				name = tc.name + "/stepped raise"
			}
			t.Run(name, func(t *testing.T) {
				budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
				g, err := budget.OpenGeneration(1)
				require.NoError(t, err)
				defer g.Close()
				recovery, err := NewExecutionRecoveryCapacity(g)
				require.NoError(t, err)
				defer func() { require.NoError(t, recovery.Close()) }()
				require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
				require.Equal(t, step, recoverySlack(budget, g))

				require.NoError(t, budget.UpdateAggregateCap(tc.cap))
				if stepped {
					err = recovery.EnsureCapacityInSteps(floor+raise, step)
				} else {
					err = recovery.EnsureCapacity(floor + raise)
				}
				capacity, _ := recovery.Snapshot()
				if tc.admitted {
					require.NoError(t, err)
					require.Equal(t, floor+raise, capacity)
				} else {
					require.Error(t, err)
					require.Equal(t, floor, capacity)
				}
				require.Zero(t, recoverySlack(budget, g))
				requireRecoverySlackLedger(t, budget, g)
			})
		}
	}
}

// Slack is admitted only from the cached CN cap and memory sample. A raise
// that would need either refreshed is admitted exactly, by the path that
// refreshes it.
func TestRecoverySlackNeedsNoRefresh(t *testing.T) {
	for _, source := range []string{"memory sample", "CN cap"} {
		t.Run(source, func(t *testing.T) {
			budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
			now := time.Unix(1, 0)
			switch source {
			case "memory sample":
				budget.memoryHeadroomProvider = func() (uint64, bool) { return 1 << 30, true }
				budget.memoryHeadroomSafety = 100
				budget.memoryHeadroomTTL = time.Second
				budget.memoryHeadroomNow = func() time.Time { return now }
			case "CN cap":
				budget.SetAggregateCapProvider(func() (uint64, error) { return 1 << 30, nil })
				budget.capRefreshTTL = time.Second
				budget.capNow = func() time.Time { return now }
			}
			g, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer g.Close()
			recovery, err := NewExecutionRecoveryCapacity(g)
			require.NoError(t, err)
			defer func() { require.NoError(t, recovery.Close()) }()

			require.NoError(t, recovery.EnsureCapacityInSteps(100, 1000))
			require.Zero(t, recoverySlack(budget, g), "nothing was cached yet")
			require.NoError(t, recovery.EnsureCapacityInSteps(200, 1000))
			require.Equal(t, uint64(1000), recoverySlack(budget, g))
			require.NoError(t, recovery.EnsureCapacityInSteps(1200, 1000))
			require.Zero(t, recoverySlack(budget, g), "the raise drew all of it")
			now = now.Add(2 * time.Second)
			require.NoError(t, recovery.EnsureCapacityInSteps(1400, 1000))
			require.Zero(t, recoverySlack(budget, g), "the cache expired")
			capacity, _ := recovery.Snapshot()
			require.Equal(t, uint64(1400), capacity)
			requireRecoverySlackLedger(t, budget, g)
		})
	}
}

// No reader of the ledger counts slack.
func TestRecoverySlackIsNotReported(t *testing.T) {
	const capacity, floor, step = uint64(1 << 20), uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(capacity, capacity)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	participant, err := g.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	defer participant.Release()
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, recovery.Close()) }()

	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	require.Equal(t, step, recoverySlack(budget, g))

	require.Equal(t, floor, g.Used())
	require.Equal(t, floor, g.Snapshot().Used)
	require.Equal(t, floor, g.Snapshot().PeakUsed)
	require.Equal(t, floor, budget.AggregateUsed())
	require.Equal(t, floor, budget.Snapshot().AggregateUsed)
	available, err := g.AvailableMemory()
	require.NoError(t, err)
	require.Equal(t, capacity-floor, available)
	limit, err := participant.RetainedLimit(0)
	require.NoError(t, err)
	require.Equal(t, capacity-floor, limit)
}

// Closing a generation releases its slack; its floors stay until their
// owners close them.
func TestRecoverySlackIsReleasedWithItsGeneration(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	require.Equal(t, step, recoverySlack(budget, g))

	g.Close()
	require.Zero(t, recoverySlack(budget, g))
	requireRecoverySlackLedger(t, budget, g)
	budget.mu.Lock()
	require.Equal(t, floor, budget.aggregateUsed)
	budget.mu.Unlock()
	require.Error(t, recovery.EnsureCapacityInSteps(2*floor, step))

	require.NoError(t, recovery.Close())
	budget.mu.Lock()
	require.Zero(t, budget.aggregateUsed)
	require.Zero(t, budget.recoveryCapacityUnused)
	require.Empty(t, budget.recoverySlackOwners)
	budget.mu.Unlock()
}

// Closing any recovery capacity of a generation releases the generation's
// slack, so slack does not outlive the floors it serves.
func TestRecoverySlackIsReleasedWhenARecoveryCapacityCloses(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	first, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	second, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, second.Close()) }()

	require.NoError(t, first.EnsureCapacityInSteps(floor, step))
	require.NoError(t, second.EnsureCapacityInSteps(floor, step))
	require.Equal(t, step-floor, recoverySlack(budget, g),
		"the second floor drew on the first one's slack")

	require.NoError(t, first.Close())
	require.Zero(t, recoverySlack(budget, g))
	requireRecoverySlackLedger(t, budget, g)
	budget.mu.Lock()
	require.Equal(t, floor, budget.aggregateUsed, "only the second floor remains")
	budget.mu.Unlock()

	require.NoError(t, second.EnsureCapacityInSteps(2*floor, step),
		"a later raise refills the slack")
	require.Equal(t, step, recoverySlack(budget, g))
}

// Stepped raises, physical borrows, trims and closes of recovery capacities,
// and required work of another generation run concurrently; the ledger stays
// consistent and drains to zero.
func TestRecoverySlackUnderConcurrentAdmission(t *testing.T) {
	// Four floors of up to 128 KiB and a step of slack leave room for one
	// 448 KiB allocation, which then fits only once the slack is released;
	// two overlapping allocations do not both fit.
	const (
		capacity   = uint64(1 << 20)
		step       = uint64(64 << 10)
		raise      = uint64(2 << 10)
		maxFloor   = uint64(128 << 10)
		allocation = uint64(448 << 10)
	)
	budget := MustNewExecutionResourceBudget(capacity, capacity)
	owner, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	other, err := budget.OpenGeneration(2)
	require.NoError(t, err)

	start := make(chan struct{})
	var wg sync.WaitGroup
	recoveries := make([]*ExecutionRecoveryCapacity, 4)
	for i := range recoveries {
		recoveries[i], err = NewExecutionRecoveryCapacity(owner)
		require.NoError(t, err)
		wg.Add(1)
		go func(r *ExecutionRecoveryCapacity) {
			defer wg.Done()
			<-start
			for range 20 {
				for floor := raise; floor <= maxFloor; floor += raise {
					if r.EnsureCapacityInSteps(floor, step) != nil {
						break
					}
					if r.AcquireAllocationCapacity(raise) == nil {
						r.ReleaseAllocationCapacity(raise)
					}
				}
				if _, err := r.TrimUnusedCapacity(); err != nil {
					panic(err)
				}
			}
		}(recoveries[i])
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for range 100 {
			r, err := NewExecutionRecoveryCapacity(owner)
			if err != nil {
				panic(err)
			}
			_ = r.EnsureCapacityInSteps(raise, step)
			if err := r.Close(); err != nil {
				panic(err)
			}
		}
	}()
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 500 {
				if other.AcquireAllocationCapacity(allocation) == nil {
					other.ReleaseAllocationCapacity(allocation)
				}
			}
		}()
	}
	// Readers sync the ledger while the floors draw on the slack.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for range 500 {
			if owner.Used() > capacity || budget.Snapshot().AggregateUsed > capacity {
				panic("a reader counted slack")
			}
		}
	}()
	close(start)
	wg.Wait()
	requireRecoverySlackLedger(t, budget, owner, other)

	for _, r := range recoveries {
		require.NoError(t, r.Close())
	}
	owner.Close()
	other.Close()
	budget.mu.Lock()
	defer budget.mu.Unlock()
	require.Zero(t, budget.aggregateUsed)
	require.Zero(t, budget.recoverySlack)
	require.Zero(t, budget.recoveryCapacityUnused)
	require.Empty(t, budget.recoverySlackOwners)
}

// Slack belongs to the generation: a raise of any of its recovery capacities
// draws what another one's raise admitted. Those bytes are already charged,
// so the raise succeeds even when the memory sample has no room for anything
// new.
func TestRecoverySlackIsSharedUnderPressure(t *testing.T) {
	const floor, raise, step = uint64(4 << 10), uint64(16), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
	available := uint64(1 << 30)
	now := time.Unix(1, 0)
	budget.memoryHeadroomProvider = func() (uint64, bool) { return available, true }
	budget.memoryHeadroomSafety = 100
	budget.memoryHeadroomTTL = time.Second
	budget.memoryHeadroomNow = func() time.Time { return now }
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	holder, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, holder.Close()) }()
	raiser, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, raiser.Close()) }()

	// Cache a sample, then let the holder take a step of slack.
	require.NoError(t, g.AcquireAllocationCapacity(1))
	g.ReleaseAllocationCapacity(1)
	require.NoError(t, holder.EnsureCapacityInSteps(floor, step))
	require.Equal(t, step, recoverySlack(budget, g))
	budget.mu.Lock()
	charged := budget.aggregateUsed
	budget.mu.Unlock()

	// The process has no room left, and the cached sample has expired.
	available = 0
	now = now.Add(2 * time.Second)
	require.NoError(t, raiser.EnsureCapacityInSteps(raise, step),
		"the raise draws the generation's slack")
	capacity, _ := raiser.Snapshot()
	require.Equal(t, raise, capacity)
	require.Equal(t, step-raise, recoverySlack(budget, g))
	budget.mu.Lock()
	require.Equal(t, charged, budget.aggregateUsed, "nothing new was charged")
	budget.mu.Unlock()
	require.Zero(t, g.Snapshot().RejectCount)
	require.Equal(t, floor+raise, g.Used())
	requireRecoverySlackLedger(t, budget, g)

	// Both capacities still draw what is left.
	require.NoError(t, holder.EnsureCapacityInSteps(floor+raise, step))
	require.NoError(t, raiser.EnsureCapacityInSteps(2*raise, step))
	require.Equal(t, step-3*raise, recoverySlack(budget, g))
	requireRecoverySlackLedger(t, budget, g)

	// More than all the slack still fails, as the exact raise does.
	require.Error(t, raiser.EnsureCapacityInSteps(2*raise+step, step))
	capacity, _ = raiser.Snapshot()
	require.Equal(t, 2*raise, capacity)
	requireRecoverySlackLedger(t, budget, g)
}

// A raise that the slack covers does not take the budget's lock.
func TestRecoverySlackDrawTakesNoBudgetLock(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, recovery.Close()) }()
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))

	done := make(chan error)
	budget.mu.Lock()
	go func() { done <- recovery.EnsureCapacityInSteps(2*floor, step) }()
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		budget.mu.Unlock()
		t.Fatal("a raise within the slack waited for the budget's lock")
	}
	budget.mu.Unlock()
	require.NoError(t, err)
	capacity, _ := recovery.Snapshot()
	require.Equal(t, 2*floor, capacity)
	require.Equal(t, 2*floor, g.Used(), "the reader saw the draw")
	require.Equal(t, 2*floor, g.Snapshot().PeakUsed)
	require.Equal(t, step-floor, recoverySlack(budget, g))
	require.Equal(t, uint64(1), g.Snapshot().ReserveCount)
	requireRecoverySlackLedger(t, budget, g)
}

// A draw counts toward the peak even when other memory is released before
// anything reads the ledger.
func TestRecoverySlackDrawCountsTowardThePeak(t *testing.T) {
	const floor, step, other = uint64(4 << 10), uint64(64 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	require.NoError(t, g.AcquireAllocationCapacity(other))
	require.NoError(t, recovery.EnsureCapacityInSteps(floor+step, step))
	g.ReleaseAllocationCapacity(other)
	require.NoError(t, recovery.Close())
	require.Equal(t, floor+step+other, g.Snapshot().PeakUsed)
	require.Zero(t, g.Used())
	requireRecoverySlackLedger(t, budget, g)
}

// A cap lowered below the CN's usage stops lock-free draws: the raise takes
// the locked path, which applies the cap. Draws resume once a raise there
// finds the CN within its cap again.
func TestRecoverySlackDrawsStopAboveALoweredCap(t *testing.T) {
	const floor, raise, step = uint64(4 << 10), uint64(2 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	defer func() { require.NoError(t, recovery.Close()) }()
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))

	require.NoError(t, budget.UpdateAggregateCap(floor))
	require.Error(t, recovery.EnsureCapacityInSteps(floor+raise, step),
		"the CN is above the cap, so the slack is not drawn")
	capacity, _ := recovery.Snapshot()
	require.Equal(t, floor, capacity)

	require.NoError(t, budget.UpdateAggregateCap(1<<20))
	require.NoError(t, recovery.EnsureCapacityInSteps(floor+raise, step))
	require.Zero(t, g.recoverySlackLeft.Load()&recoverySlackFrozen,
		"the locked path found the CN within its cap and unfroze the slack")
	require.NoError(t, recovery.EnsureCapacityInSteps(floor+2*raise, step))
	requireRecoverySlackLedger(t, budget, g)
}

// A step too large for the balance to hold beside the frozen bit is not
// admitted as slack: the raise is admitted exactly, and closing returns all.
func TestRecoverySlackRefusesAStepThatReachesTheFrozenBit(t *testing.T) {
	for _, step := range []uint64{recoverySlackFrozen, math.MaxUint64 - 1} {
		t.Run(fmt.Sprintf("step=%d", step), func(t *testing.T) {
			budget := MustNewExecutionResourceBudget(math.MaxUint64, math.MaxUint64)
			g, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer g.Close()
			recovery, err := NewExecutionRecoveryCapacity(g)
			require.NoError(t, err)
			require.NoError(t, recovery.EnsureCapacityInSteps(1, step))
			require.Zero(t, recoverySlack(budget, g))
			require.Equal(t, uint64(1), g.Used())
			requireRecoverySlackLedger(t, budget, g)

			require.NoError(t, recovery.Close())
			require.Zero(t, g.Used())
			budget.mu.Lock()
			require.Zero(t, budget.aggregateUsed)
			require.Zero(t, budget.recoveryCapacityUnused)
			budget.mu.Unlock()
			require.NoError(t, g.AcquireAllocationCapacity(1<<20))
			g.ReleaseAllocationCapacity(1 << 20)
		})
	}
}

// The CN-wide readers see every generation's draws, and leave the balances
// drawable; above a lowered cap they leave them frozen.
func TestRecoverySlackCNReadersSyncEveryGeneration(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	generations := make([]*ExecutionResourceGeneration, 2)
	recoveries := make([]*ExecutionRecoveryCapacity, 2)
	for i := range generations {
		g, err := budget.OpenGeneration(uint64(i + 1))
		require.NoError(t, err)
		defer g.Close()
		r, err := NewExecutionRecoveryCapacity(g)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		require.NoError(t, r.EnsureCapacityInSteps(floor, step))
		generations[i], recoveries[i] = g, r
	}
	for _, r := range recoveries {
		require.NoError(t, r.EnsureCapacityInSteps(2*floor, step))
	}
	for _, g := range generations {
		require.Equal(t, step-floor, g.recoverySlackLeft.Load(), "both raises drew without the lock")
	}
	require.Equal(t, 4*floor, budget.AggregateUsed())
	require.Equal(t, 4*floor, budget.Snapshot().AggregateUsed)
	for _, g := range generations {
		require.Zero(t, g.recoverySlackLeft.Load()&recoverySlackFrozen)
		require.True(t, g.drawRecoverySlack(1), "the reader left the slack drawable")
	}
	requireRecoverySlackLedger(t, budget, generations...)

	budget.mu.Lock()
	budget.aggregateCap = 4 * floor
	budget.holdRecoverySlackAboveCapLocked()
	budget.mu.Unlock()
	require.Equal(t, 4*floor+2, budget.AggregateUsed())
	for _, g := range generations {
		require.NotZero(t, g.recoverySlackLeft.Load()&recoverySlackFrozen,
			"above the lowered cap the reader keeps the slack frozen")
	}
}

// The advisory readers of one generation see another generation's draws.
func TestRecoverySlackAdvisoryReadersSeeOtherGenerations(t *testing.T) {
	const floor, step = uint64(16), uint64(64 << 10)
	const capacity = floor + step
	budget := MustNewExecutionResourceBudget(capacity, capacity)
	drawer, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer drawer.Close()
	reader, err := budget.OpenGeneration(2)
	require.NoError(t, err)
	defer reader.Close()
	participant, err := reader.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	defer participant.Release()
	recovery, err := NewExecutionRecoveryCapacity(drawer)
	require.NoError(t, err)
	defer func() { require.NoError(t, recovery.Close()) }()

	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	require.NoError(t, recovery.EnsureCapacityInSteps(capacity, step),
		"the raise drew all the slack without the lock")
	available, err := reader.AvailableMemory()
	require.NoError(t, err)
	require.Zero(t, available)
	limit, err := participant.RetainedLimit(0)
	require.NoError(t, err)
	require.Zero(t, limit)
	require.Error(t, reader.AcquireAllocationCapacity(1))
}

// The advisory readers sync only generations that drew since their last
// read; a closed generation is unlisted.
func TestRecoverySlackAdvisoryReadersSkipIdleGenerations(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
	idle := make([]*ExecutionResourceGeneration, 8)
	for i := range idle {
		g, err := budget.OpenGeneration(uint64(i + 10))
		require.NoError(t, err)
		defer g.Close()
		r, err := NewExecutionRecoveryCapacity(g)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		require.NoError(t, r.EnsureCapacityInSteps(floor, step))
		idle[i] = g
	}
	drawer, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	recovery, err := NewExecutionRecoveryCapacity(drawer)
	require.NoError(t, err)
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	budget.mu.Lock()
	require.Empty(t, budget.recoverySlackDrawn, "slack admitted on the locked path is already synced")
	budget.mu.Unlock()

	require.NoError(t, recovery.EnsureCapacityInSteps(2*floor, step))
	budget.mu.Lock()
	require.Len(t, budget.recoverySlackDrawn, 1, "only the generation that drew is listed")
	budget.mu.Unlock()
	available, err := drawer.AvailableMemory()
	require.NoError(t, err)
	require.Equal(t, uint64(1<<30)-uint64(len(idle))*floor-2*floor, available)
	budget.mu.Lock()
	require.Empty(t, budget.recoverySlackDrawn)
	require.False(t, drawer.recoverySlackDrawn.Load())
	budget.mu.Unlock()

	require.NoError(t, recovery.EnsureCapacityInSteps(3*floor, step))
	require.NoError(t, recovery.Close())
	drawer.Close()
	budget.mu.Lock()
	require.Empty(t, budget.recoverySlackDrawn, "closing unlists the generation")
	budget.mu.Unlock()
	requireRecoverySlackLedger(t, budget, idle...)
}

// A raise that returned before an advisory read began is counted by that
// read, while other raises of the same generation draw concurrently.
func TestRecoverySlackAdvisoryReadersSeeCompletedDraws(t *testing.T) {
	const raise, step, workers, raises = uint64(16), uint64(64 << 10), 8, 4000
	budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
	drawer, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer drawer.Close()
	reader, err := budget.OpenGeneration(2)
	require.NoError(t, err)
	defer reader.Close()

	var completed atomic.Uint64
	var wg sync.WaitGroup
	recoveries := make([]*ExecutionRecoveryCapacity, workers)
	for i := range recoveries {
		recoveries[i], err = NewExecutionRecoveryCapacity(drawer)
		require.NoError(t, err)
		wg.Add(1)
		go func(r *ExecutionRecoveryCapacity) {
			defer wg.Done()
			for j := uint64(1); j <= raises; j++ {
				if err := r.EnsureCapacityInSteps(j*raise, step); err != nil {
					panic(err)
				}
				completed.Add(raise)
			}
		}(recoveries[i])
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	for reading := true; reading; {
		select {
		case <-done:
			reading = false
		default:
		}
		floors := completed.Load()
		available, err := reader.AvailableMemory()
		require.NoError(t, err)
		require.LessOrEqual(t, available, uint64(1<<30)-floors,
			"a read missed a raise that returned before it began")
	}
	for _, r := range recoveries {
		require.NoError(t, r.Close())
	}
	requireRecoverySlackLedger(t, budget, drawer, reader)
}

// A generation whose slack was released is unlisted even if its owner never
// closes it, as a one-shot process does not.
func TestRecoverySlackDrawnListEndsWithTheSlack(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
	for i := range 32 {
		g, err := budget.OpenGeneration(uint64(i + 1))
		require.NoError(t, err)
		recovery, err := NewExecutionRecoveryCapacity(g)
		require.NoError(t, err)
		require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
		require.NoError(t, recovery.EnsureCapacityInSteps(2*floor, step))
		require.NoError(t, recovery.Close())
	}
	budget.mu.Lock()
	defer budget.mu.Unlock()
	require.Empty(t, budget.recoverySlackDrawn)
	require.Empty(t, budget.recoverySlackOwners)
	require.Zero(t, budget.aggregateUsed)
}

// A draw prepared from a read before the cap was lowered cannot complete
// after it: the freeze changes the balance, so its CAS fails. This holds for
// each way the cap is lowered.
func TestRecoverySlackFreezeFailsADrawInFlight(t *testing.T) {
	const floor, raise, step = uint64(4 << 10), uint64(2 << 10), uint64(64 << 10)
	for _, how := range []string{"UpdateAggregateCap", "provider refresh", "observed CN cap"} {
		t.Run(how, func(t *testing.T) {
			budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
			g, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			defer g.Close()
			recovery, err := NewExecutionRecoveryCapacity(g)
			require.NoError(t, err)
			defer func() { require.NoError(t, recovery.Close()) }()
			require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))

			// The raise has read the balance and is about to CAS.
			left := g.recoverySlackLeft.Load()
			require.Equal(t, step, left)

			lowered := floor + raise - 1
			switch how {
			case "UpdateAggregateCap":
				require.NoError(t, budget.UpdateAggregateCap(lowered))
			case "provider refresh":
				budget.SetAggregateCapProvider(func() (uint64, error) { return lowered, nil })
				_, _, _, err = budget.refreshAggregateCap(true, 0)
				require.NoError(t, err)
			case "observed CN cap":
				budget.mu.Lock()
				budget.aggregateCap = lowered
				budget.holdRecoverySlackAboveCapLocked()
				budget.mu.Unlock()
			}
			require.False(t, g.recoverySlackLeft.CompareAndSwap(left, left-raise),
				"the freeze fails a CAS prepared before it")
			require.False(t, g.drawRecoverySlack(raise))
			require.Error(t, recovery.EnsureCapacityInSteps(floor+raise, step),
				"the locked path applies the lowered cap")
			capacity, _ := recovery.Snapshot()
			require.Equal(t, floor, capacity)
			requireRecoverySlackLedger(t, budget, g)
		})
	}
}

// Closing the budget releases the slack, and later raises do not draw on it.
func TestRecoverySlackIsReleasedWithItsBudget(t *testing.T) {
	const floor, step = uint64(4 << 10), uint64(64 << 10)
	budget := MustNewExecutionResourceBudget(1<<20, 1<<20)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	recovery, err := NewExecutionRecoveryCapacity(g)
	require.NoError(t, err)
	require.NoError(t, recovery.EnsureCapacityInSteps(floor, step))
	require.Equal(t, step, recoverySlack(budget, g))

	budget.Close()
	require.Zero(t, recoverySlack(budget, g))
	require.Error(t, recovery.EnsureCapacityInSteps(2*floor, step))
	require.NoError(t, recovery.Close())
	budget.mu.Lock()
	defer budget.mu.Unlock()
	require.Zero(t, budget.aggregateUsed)
	require.Zero(t, budget.recoveryCapacityUnused)
	require.Empty(t, budget.recoverySlackOwners)
}

// BenchmarkRecoveryFloorRaisesAcrossWorkers models the group workers of one
// statement: each raises its own floor by one 64-group chunk of hashes at a
// time, as TPC-H Q18's aggregate does about 2.3M times per statement.
func BenchmarkRecoveryFloorRaisesAcrossWorkers(b *testing.B) {
	const raise, step = uint64(512), uint64(64 << 10)
	for _, workers := range []int{1, 8, 18} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			budget := MustNewExecutionResourceBudget(1<<40, 1<<40)
			g, err := budget.OpenGeneration(1)
			require.NoError(b, err)
			defer g.Close()
			recoveries := make([]*ExecutionRecoveryCapacity, workers)
			for i := range recoveries {
				recoveries[i], err = NewExecutionRecoveryCapacity(g)
				require.NoError(b, err)
			}
			perWorker := b.N/workers + 1
			b.ResetTimer()
			var wg sync.WaitGroup
			for _, r := range recoveries {
				wg.Add(1)
				go func(r *ExecutionRecoveryCapacity) {
					defer wg.Done()
					for i := 1; i <= perWorker; i++ {
						if err := r.EnsureCapacityInSteps(uint64(i)*raise, step); err != nil {
							panic(err)
						}
					}
				}(r)
			}
			wg.Wait()
			b.StopTimer()
			for _, r := range recoveries {
				require.NoError(b, r.Close())
			}
		})
	}
}
