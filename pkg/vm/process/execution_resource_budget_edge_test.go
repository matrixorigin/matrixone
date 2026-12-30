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
	"math"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

func TestExecutionResourceErrorAndNilReceiverContracts(t *testing.T) {
	var nilErr *ExecutionResourceError
	require.Equal(t, "<nil>", nilErr.Error())
	require.NoError(t, nilErr.Unwrap())
	require.False(t, nilErr.Is(ErrExecutionResourceInvalid))

	tests := []struct {
		kind   ExecutionResourceErrorKind
		target error
	}{
		{ExecutionResourceErrorAdmission, ErrExecutionResourceAdmission},
		{ExecutionResourceErrorClosed, ErrExecutionResourceClosed},
		{ExecutionResourceErrorInvalid, ErrExecutionResourceInvalid},
		{ExecutionResourceErrorCeilingMissing, ErrExecutionMemoryCeilingMissing},
	}
	for _, tc := range tests {
		err := &ExecutionResourceError{
			Kind: tc.kind, Requested: 3, Used: 4, Cap: 5,
		}
		require.NotEmpty(t, err.Error())
		require.ErrorIs(t, err, tc.target)
		require.ErrorIs(t, err.Unwrap(), tc.target)
		require.False(t, err.Is(errors.New("different")))
	}
	custom := &ExecutionResourceError{Message: "custom resource failure"}
	require.Equal(t, custom.Message, custom.Error())
	unknown := &ExecutionResourceError{Kind: ExecutionResourceErrorKind(255)}
	require.Contains(t, unknown.Error(), "unknown kind")
	require.ErrorIs(t, unknown.Unwrap(), ErrExecutionResourceInvalid)

	var budget *ExecutionResourceBudget
	require.True(t, budget.Snapshot().Closed)
	require.Zero(t, budget.SpillDiskCap())
	require.Zero(t, budget.SpillDiskUsed())
	require.Zero(t, budget.SpillFDCap())
	require.Zero(t, budget.SpillFDUsed())
	require.Zero(t, budget.AggregateCap())
	require.Zero(t, budget.QueryCap())
	require.Zero(t, budget.AggregateUsed())
	require.True(t, budget.Closed())
	budget.Close()
	require.ErrorIs(t, budget.SetSpillCaps(1, 1), ErrExecutionResourceInvalid)
	require.ErrorIs(t, budget.raiseSpillDiskCapToExplicitLimit(1), ErrExecutionResourceInvalid)
	_, err := budget.OpenGeneration(1)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	_, err = budget.OpenGenerationWithCap(1, 1)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	_, err = budget.openProcessGeneration(1, 1, 0)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)

	var generation *ExecutionResourceGeneration
	require.Zero(t, generation.ID())
	require.Zero(t, generation.Cap())
	require.Zero(t, generation.Used())
	require.Zero(t, generation.Peak())
	require.Zero(t, generation.RejectCount())
	require.Zero(t, generation.SpillDiskCap())
	require.Zero(t, generation.SpillDiskUsed())
	require.Zero(t, generation.SpillFDCap())
	require.Zero(t, generation.SpillFDUsed())
	require.True(t, generation.Snapshot().Closed)
	require.True(t, generation.Closed())
	generation.Close()
	require.NoError(t, generation.AcquireAllocationCapacity(0))
	require.ErrorIs(t, generation.AcquireAllocationCapacity(1), mpool.ErrAllocationAccountInvariant)
	_, err = generation.AllocationAccountRegistry()
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	_, err = generation.ReserveSpillDisk(1)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	_, err = generation.ReserveSpillFD(1)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)

	var disk *ExecutionSpillDiskReservation
	var fd *ExecutionSpillFDReservation
	require.Zero(t, disk.Size())
	require.Zero(t, fd.Size())
	require.False(t, disk.Release())
	require.False(t, fd.Release())
	require.ErrorIs(t, disk.Grow(1), ErrExecutionSpillReservationInactive)
	ok, err := disk.ReconcileDown(0)
	require.False(t, ok)
	require.ErrorIs(t, err, ErrExecutionSpillReservationInactive)
}

func TestExecutionResourceBudgetUnhappyPathMatrix(t *testing.T) {
	for _, tc := range []struct {
		aggregate uint64
		query     uint64
	}{
		{0, 1}, {1, 0}, {1, 2},
	} {
		_, err := NewExecutionResourceBudget(tc.aggregate, tc.query)
		require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	}
	require.Panics(t, func() { MustNewExecutionResourceBudget(1, 2) })

	budget := MustNewExecutionResourceBudget(1024, 256)
	require.NoError(t, budget.raiseSpillDiskCapToExplicitLimit(0))
	oldDiskCap := budget.SpillDiskCap()
	require.NoError(t, budget.raiseSpillDiskCapToExplicitLimit(oldDiskCap+1))
	require.Equal(t, oldDiskCap+1, budget.SpillDiskCap())
	require.NoError(t, budget.SetSpillCaps(16, 2))

	generation, err := budget.OpenGenerationWithSpillCaps(1, 128, 8, 1)
	require.NoError(t, err)
	disk, err := generation.ReserveSpillDisk(8)
	require.NoError(t, err)
	require.Equal(t, uint64(8), disk.Size())
	_, err = generation.ReserveSpillDisk(1)
	require.ErrorIs(t, err, ErrExecutionResourceAdmission)
	require.ErrorIs(t, disk.Grow(1), ErrExecutionResourceAdmission)
	require.NoError(t, disk.Grow(0))
	ok, err := disk.ReconcileDown(9)
	require.False(t, ok)
	require.ErrorIs(t, err, ErrExecutionSpillReservationUpward)
	ok, err = disk.ReconcileDown(3)
	require.True(t, ok)
	require.NoError(t, err)
	require.Equal(t, uint64(3), disk.Size())
	require.True(t, disk.Release())
	require.False(t, disk.Release())
	require.ErrorIs(t, disk.Grow(1), ErrExecutionSpillReservationInactive)
	ok, err = disk.ReconcileDown(0)
	require.False(t, ok)
	require.ErrorIs(t, err, ErrExecutionSpillReservationInactive)

	fd, err := generation.ReserveSpillFD(1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), fd.Size())
	_, err = generation.ReserveSpillFD(1)
	require.ErrorIs(t, err, ErrExecutionResourceAdmission)
	require.True(t, fd.Release())
	require.False(t, fd.Release())

	require.NoError(t, generation.AcquireAllocationCapacity(128))
	require.ErrorIs(t, generation.AcquireAllocationCapacity(1), mpool.ErrAllocationAccountCapacity)
	generation.ReleaseAllocationCapacity(128)
	require.NoError(t, generation.AcquireAllocationCapacity(0))
	generation.Close()
	require.ErrorIs(t, generation.AcquireAllocationCapacity(1), mpool.ErrAllocationAccountSealed)
	_, err = generation.ReserveSpillDisk(1)
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
	_, err = generation.ReserveSpillFD(1)
	require.ErrorIs(t, err, ErrExecutionResourceClosed)

	_, err = budget.OpenGenerationWithCap(2, 0)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	_, err = budget.OpenGenerationWithCap(2, 2048)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	budget.Close()
	require.ErrorIs(t, budget.raiseSpillDiskCapToExplicitLimit(1), ErrExecutionResourceClosed)
	_, err = budget.OpenGeneration(2)
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
	_, err = budget.OpenGenerationWithCap(2, 1)
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
	_, err = budget.openProcessGeneration(2, 1, 0)
	require.ErrorIs(t, err, ErrExecutionResourceClosed)
}

func TestResolveExecutionMemoryCeilingBoundarySources(t *testing.T) {
	_, err := ResolveExecutionMemoryCeiling(ExecutionMemoryCeilingInputs{
		CgroupMemoryMax: math.MaxUint64,
		HostMemTotal:    math.MaxUint64,
	})
	require.ErrorIs(t, err, ErrExecutionMemoryCeilingMissing)

	ceiling, err := ResolveExecutionMemoryCeiling(ExecutionMemoryCeilingInputs{
		CgroupMemoryMax:       10,
		HostMemTotal:          20,
		GlobalMpoolCap:        30,
		FileCacheHint:         9,
		ProcessLimitationSize: 1,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(10), ceiling.EffectiveCN)
	require.Equal(t, uint64(1), ceiling.QueryCap)
}

func TestExecutionResourceLiveReservationRejectsCapShrinkAndClose(t *testing.T) {
	budget := MustNewExecutionResourceBudget(1024, 1024)
	require.NoError(t, budget.SetSpillCaps(64, 4))
	generation, err := budget.OpenGenerationWithSpillCaps(1, 1024, 64, 4)
	require.NoError(t, err)
	disk, err := generation.ReserveSpillDisk(32)
	require.NoError(t, err)
	fd, err := generation.ReserveSpillFD(2)
	require.NoError(t, err)
	require.ErrorIs(t, budget.SetSpillCaps(31, 4), ErrExecutionResourceAdmission)
	require.ErrorIs(t, budget.SetSpillCaps(64, 1), ErrExecutionResourceAdmission)

	generation.Close()
	require.ErrorIs(t, disk.Grow(1), ErrExecutionResourceClosed)
	require.True(t, disk.Release())
	require.True(t, fd.Release())
	budget.Close()
}

func TestAutomaticSpillDiskCapBoundaries(t *testing.T) {
	const gib = uint64(1 << 30)
	for _, tc := range []struct{ available, want uint64 }{
		{0, 0},
		{1, 0},
		{128 << 20, 0},
		{200 << 20, 0},
		{512 << 20, 0},
		{512<<20 + 1, 0},
		{513 << 20, 0},
		{513<<20 + 768<<10, 0},
		{550 << 20, 0},
		{576<<20 - 1, 0},
		{576 << 20, 64 << 20},
		{576<<20 + 1, 64<<20 + 1},
		{768 << 20, 256 << 20},
		{gib, 512 << 20},
		{2 * gib, gib},
		{4 * gib, 2 * gib},
		{10 * gib, 5 * gib},
		{14 * gib, 7 * gib},
		{16 * gib, 8 * gib},
		{20 * gib, 10 * gib},
		{32 * gib, 16 * gib},
		{48 * gib, 32 * gib},
		{64 * gib, 48 * gib},
		{100 * gib, 75 * gib},
		{2 << 40, 1 << 40},
		{4 << 40, 1 << 40},
		{math.MaxUint64, 1 << 40},
	} {
		require.Equal(t, tc.want, automaticSpillDiskCap(tc.available), "available=%d", tc.available)
	}
}

func TestAutomaticSpillDiskCapMonotonic(t *testing.T) {
	// Only the first full chunk can increase the cap by more than one byte.
	const firstChunk = 576 << 20
	for _, pivot := range []uint64{512 << 20, firstChunk, 1 << 30, 16 << 30, 32 << 30, 64 << 30, (1 << 40) * 4 / 3} {
		for n := pivot - 8; n <= pivot+8; n++ {
			before, after := automaticSpillDiskCap(n-1), automaticSpillDiskCap(n)
			if after < before || (n != firstChunk && after > before+1) {
				t.Fatalf("available=%d: cap changed from %d to %d in one byte", n, before, after)
			}
		}
	}
}

func TestAutomaticSpillDiskCapSmallVolume(t *testing.T) {
	const gib = uint64(1 << 30)
	budget := MustNewExecutionResourceBudget(gib, gib)
	t.Cleanup(budget.Close)
	refresh := func(free, want uint64) {
		t.Helper()
		require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return free }))
		require.Equal(t, want, budget.SpillDiskCap())
	}
	refresh(14*gib, 7*gib)
	g, err := budget.openProcessGeneration(1, gib, 0)
	require.NoError(t, err)
	t.Cleanup(g.Close)
	require.Equal(t, 7*gib, g.SpillDiskCap())

	// Group opens an empty file and grows its charge on flush. Hash build
	// reserves its first payload directly.
	group, err := g.ReserveSpillDisk(0)
	require.NoError(t, err)
	t.Cleanup(func() { group.Release() })
	require.NoError(t, group.Grow(65535))
	build, err := g.ReserveSpillDisk(28728)
	require.NoError(t, err)
	t.Cleanup(func() { build.Release() })
	const used = uint64(65535 + 28728)
	require.Equal(t, used, budget.SpillDiskUsed())

	refresh(14*gib-used, 7*gib)    // Add back our own writes exactly once.
	refresh(math.MaxUint64, 7*gib) // Saturate the sum without enlarging a live cap.
	refresh(4*gib-used, 2*gib)
	refresh(128<<20, used) // External pressure may stop growth, never revoke live bytes.
	require.ErrorIs(t, group.Grow(1), ErrExecutionResourceAdmission)
	require.Equal(t, used, g.SpillDiskUsed())
	require.True(t, group.Release())
	require.True(t, build.Release())
	require.Zero(t, budget.SpillDiskUsed())
	refresh(128<<20, 0)
	_, err = g.ReserveSpillDisk(1)
	require.ErrorIs(t, err, ErrExecutionResourceAdmission)

	// Reconstructing 600 MiB permits an 88 MiB budget, less than the
	// 100 MiB already owned. Keep those bytes without granting new ones.
	refresh(gib, 512<<20)
	live, err := g.ReserveSpillDisk(100 << 20)
	require.NoError(t, err)
	t.Cleanup(func() { live.Release() })
	refresh(512<<20+1, 100<<20+1)
	refresh(500<<20, 100<<20)
	remaining, _, err := g.AvailableSpillResources()
	require.NoError(t, err)
	require.Zero(t, remaining)
	require.ErrorIs(t, live.Grow(1), ErrExecutionResourceAdmission)
	denied, err := g.ReserveSpillDisk(1)
	require.ErrorIs(t, err, ErrExecutionResourceAdmission)
	require.Nil(t, denied)
	require.Equal(t, uint64(100<<20), budget.SpillDiskUsed())
	require.True(t, live.Release())
	require.Zero(t, g.SpillDiskUsed())
	require.Zero(t, budget.SpillDiskUsed())

	refresh(550<<20, 0)
	// A configured single byte remains a real limit even below the reserve.
	require.NoError(t, budget.raiseSpillDiskCapToExplicitLimit(1))
	refresh(128<<20, 1)
	explicit, err := budget.openProcessGeneration(2, gib, 1)
	require.NoError(t, err)
	t.Cleanup(explicit.Close)
	refresh(4*gib, 2*gib)
	one, err := explicit.ReserveSpillDisk(1)
	require.NoError(t, err)
	t.Cleanup(func() { one.Release() })
	require.ErrorIs(t, one.Grow(1), ErrExecutionResourceAdmission)
}

func TestAutomaticSpillDiskCapConcurrentReservations(t *testing.T) {
	budget := MustNewExecutionResourceBudget(1<<30, 1<<30)
	t.Cleanup(budget.Close)
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 1 << 30 }))
	g, err := budget.openProcessGeneration(1, 1<<30, 0)
	require.NoError(t, err)
	t.Cleanup(g.Close)

	// Eight contenders for four slots. Hold every success until all have
	// attempted admission, so the outcome does not depend on scheduling.
	var wg sync.WaitGroup
	var tokens [8]*ExecutionSpillDiskReservation
	var errs [8]error
	for i := range tokens {
		wg.Go(func() { tokens[i], errs[i] = g.ReserveSpillDisk(128 << 20) })
	}
	wg.Wait()
	peak := budget.SpillDiskUsed()
	for _, token := range tokens {
		if token != nil {
			wg.Go(func() { token.Release() })
		}
	}
	wg.Wait()
	require.Equal(t, uint64(512<<20), peak)
	require.Equal(t, uint64(4), g.RejectCount())
	for i, err := range errs {
		if tokens[i] == nil {
			require.ErrorIs(t, err, ErrExecutionResourceAdmission)
		} else {
			require.NoError(t, err)
		}
	}
	require.Zero(t, g.SpillDiskUsed())
	require.Zero(t, budget.SpillDiskUsed())
}

func TestAutomaticSpillDiskCapTracksIdleStorageWithoutGrowingLiveEnvelope(t *testing.T) {
	budget := MustNewExecutionResourceBudget(1024, 1024)
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 64 << 30 }))
	generation, err := budget.openProcessGeneration(1, 1024, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(48<<30), generation.SpillDiskCap())
	disk, err := generation.ReserveSpillDisk(8 << 30)
	require.NoError(t, err)

	// The physical sample has fallen by exactly the bytes owned by this ledger.
	// Reconstructing the pre-spill capacity keeps the envelope stable instead
	// of double-counting the query's own spill as external disk consumption.
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 56 << 30 }))
	require.Equal(t, uint64(48<<30), budget.SpillDiskCap())

	// Sixteen GiB of real external consumption reduces the reconstructed idle
	// capacity from 64 to 48 GiB. The 16 GiB headroom target then tightens the
	// cap to 32 GiB.
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 40 << 30 }))
	require.Equal(t, uint64(32<<30), budget.SpillDiskCap())

	// A concurrent statement cannot repeatedly enlarge the envelope from a
	// fresh free-space sample while spill admitted by the first one is live.
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 120 << 30 }))
	require.Equal(t, uint64(32<<30), budget.SpillDiskCap())

	require.True(t, disk.Release())
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 128 << 30 }))
	require.Equal(t, uint64(96<<30), budget.SpillDiskCap())
	second, err := budget.openProcessGeneration(2, 1024, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(96<<30), second.SpillDiskCap())

	require.NoError(t, budget.raiseSpillDiskCapToExplicitLimit(128<<30))
	require.NoError(t, budget.refreshAutomaticSpillDiskCap(func() uint64 { return 32 << 30 }))
	require.Equal(t, uint64(128<<30), budget.SpillDiskCap())
}

func TestExecutionResourceRefreshRejectsZeroCeiling(t *testing.T) {
	var nilBudget *ExecutionResourceBudget
	_, _, _, err := nilBudget.refreshAggregateCap(false, 0)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)
	require.ErrorIs(t, nilBudget.UpdateAggregateCap(1), ErrExecutionResourceInvalid)

	budget := MustNewExecutionResourceBudget(1024, 1024)
	budget.SetAggregateCapProvider(func() (uint64, error) {
		return 0, nil
	})
	_, _, _, err = budget.refreshAggregateCap(true, 0)
	require.ErrorIs(t, err, ErrExecutionMemoryCeilingMissing)
	budget.Close()
}

func TestExecutionRecoveryCapacityReusableSlotLifecycle(t *testing.T) {
	_, err := NewExecutionRecoveryCapacity(nil)
	require.ErrorIs(t, err, ErrExecutionResourceInvalid)

	budget := MustNewExecutionResourceBudget(1024, 512)
	first, err := budget.OpenGenerationWithCap(1, 256)
	require.NoError(t, err)
	secondBudget := MustNewExecutionResourceBudget(1024, 512)
	second, err := secondBudget.OpenGenerationWithCap(2, 256)
	require.NoError(t, err)

	slot := NewExecutionRecoveryCapacitySlot()
	require.ErrorIs(t, slot.EnsureCapacity(1), ErrExecutionSpillReservationInactive)
	require.ErrorIs(t, slot.AcquireAllocationCapacity(1), mpool.ErrAllocationAccountSealed)
	require.NoError(t, slot.Activate(first))
	require.NoError(t, slot.Activate(first))
	require.ErrorIs(t, slot.Activate(second), ErrExecutionResourceInvalid)
	require.NoError(t, slot.EnsureCapacity(32))
	require.NoError(t, slot.EnsureCapacity(16))
	require.NoError(t, slot.AcquireAllocationCapacity(16))
	require.NoError(t, slot.AcquireAllocationCapacity(32))
	capacity, borrowed := slot.Snapshot()
	require.Equal(t, uint64(48), capacity)
	require.Equal(t, uint64(48), borrowed)
	require.ErrorIs(t, slot.Close(), mpool.ErrAllocationAccountLive)
	require.Panics(t, func() { slot.ReleaseAllocationCapacity(49) })
	slot.ReleaseAllocationCapacity(48)
	require.NoError(t, slot.Close())
	require.NoError(t, slot.Close())

	// The stable slot address is reusable only after the previous generation's
	// recovery floor and all physical borrowers have drained.
	require.NoError(t, slot.Activate(second))
	require.NoError(t, slot.AcquireAllocationCapacity(8))
	slot.ReleaseAllocationCapacity(8)
	require.NoError(t, slot.Close())

	first.Close()
	second.Close()
	budget.Close()
	secondBudget.Close()
}
