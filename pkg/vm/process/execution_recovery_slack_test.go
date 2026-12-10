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
	"sync"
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
	for _, g := range generations {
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

func recoverySlack(b *ExecutionResourceBudget, g *ExecutionResourceGeneration) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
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
