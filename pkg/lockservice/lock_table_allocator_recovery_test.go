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

package lockservice

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type resetTrackingClient struct {
	Client
	resets   atomic.Int32
	resetErr error
}

func (c *resetTrackingClient) ResetBackend(context.Context, string) error {
	c.resets.Add(1)
	return c.resetErr
}

func (c *resetTrackingClient) Close() error { return nil }

type membershipTrackingClient struct {
	resetTrackingClient
	inventory *client
	checks    int
	sends     int
}

func (c *membershipTrackingClient) activeTxnOwnerPresent(ctx context.Context, sid string) (bool, error) {
	c.checks++
	return c.inventory.activeTxnOwnerPresent(ctx, sid)
}

func (c *membershipTrackingClient) Send(context.Context, *pb.Request) (*pb.Response, error) {
	c.sends++
	resp := acquireResponse()
	resp.GetActiveTxn.Valid = true
	resp.GetActiveTxn.Txn = [][]byte{[]byte("orphan")}
	return resp, nil
}

func TestAbsentActiveTxnOwnerQuiescesUntilMembershipReturns(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		tracking := &membershipTrackingClient{inventory: a.client.(*client)}
		require.NoError(t, a.client.Close())
		a.client = tracking
		sid := getServiceIdentifier("departed", 1)
		ctl := a.getCtl(sid)
		ctl.tryCannotCommit("orphan")

		// Forty-five default cleaner sweeps correspond to fifteen minutes.
		// Membership-only checks must send no RPC and create no reset/log storm.
		for range 45 {
			a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Hour)
		}
		require.Equal(t, 45, tracking.checks)
		require.Zero(t, tracking.sends)
		require.Zero(t, tracking.resets.Load())
		require.Zero(t, logs.FilterMessage("active txn owner absent; retaining commit fences").Len())
		require.Zero(t, logs.FilterLevelExact(zap.ErrorLevel).Len())
		require.False(t, a.HasInvalidService(sid), "membership absence is not retirement evidence")
		_, absent := a.ownerAbsentSince.Load(sid)
		require.True(t, absent, "absence still needs a bounded cleanup lifecycle")
		_, exists := ctl.getCommitState("orphan")
		require.True(t, exists, "absence must not stand in for a negative GetActiveTxn response")
		_, err := a.Valid(sid, []byte("late"), nil)
		require.NoError(t, err, "unknown membership must not fence a new owner")
		_, absent = a.ownerAbsentSince.Load(sid)
		require.False(t, absent, "admission itself is positive owner evidence")
		a.FinishCommit(sid, []byte("late"))

		tracking.inventory.cluster.AddCN(metadata.CNService{
			ServiceID: "departed", LockServiceAddress: "restored:1234",
		})
		a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Hour)
		require.Equal(t, 1, tracking.sends, "membership restoration must allow the next sweep to probe")
		_, absent = a.ownerAbsentSince.Load(sid)
		require.False(t, absent, "a successful owner probe clears cleanup-only absence")
		_, exists = ctl.getCommitState("orphan")
		require.True(t, exists)
		a.resumeService(sid)
		_, err = a.Valid(sid, []byte("new"), nil)
		require.NoError(t, err)
		a.FinishCommit(sid, []byte("new"))

		tracking.inventory.cluster.RemoveCN("departed")
		a.inactiveService.Store(sid, time.Now().Add(-2*time.Hour))
		a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Hour)
		// The first absent observation starts the cleanup-only marker. The next
		// sweep observes both old markers and performs their expiry transition.
		a.ownerAbsentSince.Store(sid, time.Now().Add(-2*time.Hour))
		a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Hour)
		_, exists = a.ctl.Load(sid)
		require.False(t, exists, "skipping network probes must not skip local expiry")
		require.False(t, a.HasInvalidService(sid))
		require.Equal(t, 1, tracking.sends)
	}, func(a *lockTableAllocator) {
		a.logger = log.GetServiceLogger(zap.New(core), metadata.ServiceType_TN, "")
	})
}

func TestAbsentActiveTxnObservationCannotRefenceAfterResume(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		ctl := a.getCtl("s1")
		ctl.tryCannotCommit("orphan")
		a.cleanCommitStateOnce(context.Background(), func(context.Context, string) (bool, [][]byte, error) {
			a.resumeService("s1")
			return false, nil, errActiveTxnOwnerAbsent
		}, time.Hour)
		_, absent := a.ownerAbsentSince.Load("s1")
		require.False(t, absent, "a pre-Resume observation cannot age the resumed controller")
		require.False(t, a.HasInvalidService("s1"))
		_, exists := ctl.getCommitState("orphan")
		require.True(t, exists)
	})
}

func TestCleanCommitStateRetriesTransientBackendClose(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &resetTrackingClient{}
		require.NoError(t, a.client.Close())
		a.client = client
		c := a.getCtl("s1")
		require.Equal(t, cannotCommitState, c.tryCannotCommit("active"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				if calls.Add(1) == 1 {
					return false, nil, moerr.NewBackendClosedNoCtx()
				}
				return true, [][]byte{[]byte("active")}, nil
			},
			time.Hour,
		)

		require.Equal(t, int32(2), calls.Load())
		require.Equal(t, int32(1), client.resets.Load())
		require.False(t, a.HasInvalidService("s1"))
		_, ok := c.getCommitState("active")
		require.True(t, ok)
	})
}

func TestCleanCommitStateConfirmsInvalidAfterEndpointReset(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &resetTrackingClient{}
		require.NoError(t, a.client.Close())
		a.client = client
		ctl := a.getCtl("s1")
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("active"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				if calls.Add(1) == 1 {
					// Simulate a stale recovery IP now owned by another CN.
					return false, nil, nil
				}
				return true, [][]byte{[]byte("active")}, nil
			},
			time.Hour,
		)

		require.Equal(t, int32(2), calls.Load())
		require.Equal(t, int32(1), client.resets.Load())
		_, ok := ctl.getCommitState("active")
		require.True(t, ok, "a response from the stale endpoint deleted live state")
	})
}

func TestCleanCommitStateAcceptsConfirmedInvalidService(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &resetTrackingClient{}
		require.NoError(t, a.client.Close())
		a.client = client
		ctl := a.getCtl("s1")
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("old"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return false, nil, nil
			},
			time.Hour,
		)

		require.Equal(t, int32(2), calls.Load())
		require.Equal(t, int32(1), client.resets.Load())
		_, ok := ctl.getCommitState("old")
		require.False(t, ok)
	})
}

func TestCleanCommitStatePreservesStateWhenNegativeConfirmationResetFails(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &resetTrackingClient{resetErr: moerr.NewBackendClosedNoCtx()}
		require.NoError(t, a.client.Close())
		a.client = client
		ctl := a.getCtl("s1")
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("live"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return false, nil, nil
			},
			time.Hour,
		)

		require.Equal(t, int32(1), calls.Load())
		require.Equal(t, int32(1), client.resets.Load())
		require.False(t, a.HasInvalidService("s1"))
		_, ok := ctl.getCommitState("live")
		require.True(t, ok, "failed reset must leave control state unknown")
	})
}

func TestCleanCommitStateFencesAfterBoundedConnectionFailures(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		c := a.getCtl("s1")
		require.Equal(t, cannotCommitState, c.tryCannotCommit("orphan"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return false, nil, moerr.NewBackendCannotConnectNoCtx("s1")
			},
			time.Hour,
		)

		require.Equal(t, int32(getActiveTxnMaxAttempts), calls.Load())
		require.True(t, a.HasInvalidService("s1"))
		_, ok := c.getCommitState("orphan")
		require.True(t, ok, "unknown service must retain cannot-commit tombstones")
	})
}

func TestCleanCommitStateExpiresRetiredEpochWithoutProbe(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const sid = "retired-without-ctl"
		a.Get(sid, 0, 1, 1, pb.Sharding_None)
		binds := a.getServiceBinds(sid)
		generation, _ := binds.timeoutSnapshot(time.Now(), 0)
		require.True(t, a.disableTableBindsAtGeneration(binds, generation, nil, 0))
		require.NotZero(t, a.retiredEpoch[sid].epoch)
		_, exists := a.ctl.Load(sid)
		require.False(t, exists)

		calls := 0
		probe := func(context.Context, string) (bool, [][]byte, error) {
			calls++
			return false, nil, moerr.NewBackendClosedNoCtx()
		}
		a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
		require.Zero(t, calls, "retired-only state has no commit controller to reconcile")
		require.NotZero(t, a.retiredEpoch[sid].epoch, "unexpired retirement fence must remain")

		retired := a.retiredEpoch[sid]
		retired.since = time.Now().Add(-2 * time.Hour)
		a.retiredEpoch[sid] = retired
		a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
		require.Zero(t, calls, "local expiry must not probe the retired service")
		_, exists = a.retiredEpoch[sid]
		require.False(t, exists, "expired retirement fence should be removed")
	})
}

func TestCleanCommitStatePersistentDisconnectExpires(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		c := a.getCtl("s1")
		require.Equal(t, cannotCommitState, c.tryCannotCommit("orphan"))
		// Inject elapsed time instead of depending on the background timer.
		firstDisconnect := time.Now().Add(-30 * time.Minute)
		a.inactiveService.Store("s1", firstDisconnect)
		calls := 0
		probe := func(context.Context, string) (bool, [][]byte, error) {
			calls++
			return false, nil, moerr.NewBackendCannotConnectNoCtx("s1")
		}
		for range 2 {
			a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
			observed, ok := a.inactiveService.Load("s1")
			require.True(t, ok)
			require.Equal(t, firstDisconnect, observed, "retry extended disconnect retention")
			_, err := a.Valid("s1", []byte("late"), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))
		}
		require.Equal(t, 2*getActiveTxnMaxAttempts, calls)
		// The same first-disconnect time is now beyond the selected retention.
		a.cleanCommitStateOnce(context.Background(), probe, time.Minute)
		require.False(t, a.HasInvalidService("s1"))
		_, exists := a.ctl.Load("s1")
		require.False(t, exists)
		calls = 0
		a.cleanCommitStateOnce(context.Background(), probe, time.Minute)
		require.Zero(t, calls, "expired owner remained in the probe set")
	})
}

func TestCleanCommitStateExpiryDoesNotRequireSuccessfulProbe(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unknown", moerr.NewInternalErrorNoCtx("unknown owner state")},
		{"connection", moerr.NewBackendClosedNoCtx()},
		{"negative_with_failed_reset", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
				require.NoError(t, a.client.Close())
				a.client = &resetTrackingClient{resetErr: moerr.NewBackendClosedNoCtx()}
				a.getCtl("s1").tryCannotCommit("orphan")
				a.inactiveService.Store("s1", time.Now().Add(-2*time.Hour))
				// A service can also have an inactive marker without any ctl.
				a.inactiveService.Store("marker-only", time.Now().Add(-2*time.Hour))
				calls := 0
				a.cleanCommitStateOnce(context.Background(), func(_ context.Context, sid string) (bool, [][]byte, error) {
					require.Equal(t, "s1", sid)
					calls++
					return false, nil, tc.err
				}, time.Hour)
				require.Positive(t, calls)
				require.False(t, a.HasInvalidService("s1"))
				require.False(t, a.HasInvalidService("marker-only"))
				_, exists := a.ctl.Load("s1")
				require.False(t, exists)
			})
		})
	}
}

func TestAbsentActiveTxnOwnerKeepsPendingBindUnknown(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		for _, serviceID := range []string{"pending-owner", "live-owner"} {
			a.Get(serviceID, 0, 1, 0, pb.Sharding_None)
			if serviceID == "live-owner" {
				require.True(t, a.KeepLockTableBind(serviceID))
			}
			ctl := a.getCtl(serviceID)
			require.Equal(t, cannotCommitState, ctl.tryCannotCommit("orphan"))

			a.cleanCommitStateOnce(context.Background(), func(context.Context, string) (bool, [][]byte, error) {
				return false, nil, errActiveTxnOwnerAbsent
			}, time.Hour)

			require.False(t, a.HasInvalidService(serviceID),
				"a bind without a published membership record is still pending")
			_, err := a.Valid(serviceID, []byte("orphan"), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan),
				"absence must not erase the orphan tombstone")
			_, err = a.Valid(serviceID, []byte("new"), nil)
			require.NoError(t, err)
			a.FinishCommit(serviceID, []byte("new"))
		}
	})
}

func TestAbsentActiveTxnOwnerPreservesExistingFence(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const serviceID = "already-fenced"
		ctl := a.getCtl(serviceID)
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("orphan"))
		a.AddInvalidService(serviceID)

		a.cleanCommitStateOnce(context.Background(), func(context.Context, string) (bool, [][]byte, error) {
			return false, nil, errActiveTxnOwnerAbsent
		}, time.Hour)

		require.True(t, a.HasInvalidService(serviceID),
			"an unknown observation must not clear an existing fence")
		_, err := a.Valid(serviceID, []byte("new"), nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))
	})
}

func TestAbsentActiveTxnOwnerCleanupOnlyStateExpires(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const serviceID = "never-published-owner"
		ctl := a.getCtl(serviceID)
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("orphan"))
		probe := func(context.Context, string) (bool, [][]byte, error) {
			return false, nil, errActiveTxnOwnerAbsent
		}

		// The first absent observation starts a cleanup-only retention window. It
		// must not fence admission, and it is not eligible for same-sweep expiry.
		a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
		require.False(t, a.HasInvalidService(serviceID))
		_, exists := a.ownerAbsentSince.Load(serviceID)
		require.True(t, exists)

		// Backdate the marker created by the real absent transition instead of
		// relying on a sub-microsecond sleep to cross the retention boundary.
		a.inactiveMu.Lock()
		a.ownerAbsentSince.Store(serviceID, time.Now().Add(-2*time.Hour))
		a.inactiveMu.Unlock()
		// The following sweep may reap the controller once the bounded retention
		// has elapsed, even though no allocator bind was ever published.
		a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
		_, exists = a.ctl.Load(serviceID)
		require.False(t, exists)
		_, exists = a.ownerAbsentSince.Load(serviceID)
		require.False(t, exists)
	})
}

type resumeDuringValidationClient struct {
	Client
	allocator *lockTableAllocator
	serviceID string
}

func (c *resumeDuringValidationClient) Send(
	context.Context,
	*pb.Request,
) (*pb.Response, error) {
	resp := acquireResponse()
	resp.ValidateService.OK = false
	return resp, nil
}

func (c *resumeDuringValidationClient) ResetValidationBackend(
	context.Context,
	string,
) error {
	c.allocator.resumeService(c.serviceID)
	return nil
}

func (c *resumeDuringValidationClient) Close() error { return nil }

func TestTimeoutRetirementCannotRefenceAfterResume(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const serviceID = "resume-during-retirement"
		const tableID = uint64(1)
		a.Get(serviceID, 0, tableID, 0, pb.Sharding_None)
		binds := a.getServiceBinds(serviceID)
		ctl := a.getCtl(serviceID)
		ctl.tryCannotCommit("orphan")
		binds.Lock()
		binds.lastKeepaliveTime = time.Now().Add(-3 * time.Hour)
		binds.Unlock()

		client := &resumeDuringValidationClient{allocator: a, serviceID: serviceID}
		require.NoError(t, a.client.Close())
		a.client = client
		timeoutBinds := a.getTimeoutBinds(time.Now())
		require.Len(t, timeoutBinds, 1)
		require.Same(t, ctl, timeoutBinds[0].ctl)
		require.True(t, a.validateTimeoutBinds(context.Background(), timeoutBinds))
		require.Same(t, binds, a.getServiceBinds(serviceID),
			"a stale timeout result must not remove a resumed bind")
		require.False(t, binds.disabled)
		require.False(t, a.HasInvalidService(serviceID),
			"a stale timeout result must not re-fence a resumed owner")
	})
}

func TestTimeoutRetirementRejectsNewControllerEvidence(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		prepare := func(serviceID string, tableID uint64, createCtl, saturateEpoch bool) (timedOutServiceBinds, *serviceBinds) {
			a.Get(serviceID, 0, tableID, 0, pb.Sharding_None)
			var ctl *commitCtl
			if createCtl {
				ctl = a.getCtl(serviceID)
				if saturateEpoch {
					ctl.mu.Lock()
					ctl.recoveryEpoch = ^uint64(0)
					ctl.mu.Unlock()
				}
			}
			binds := a.getServiceBinds(serviceID)
			binds.Lock()
			binds.lastKeepaliveTime = time.Now().Add(-3 * time.Hour)
			binds.Unlock()
			timeoutBinds := a.getTimeoutBinds(time.Now())
			for _, timeoutBind := range timeoutBinds {
				if timeoutBind.binds == binds {
					return timeoutBind, binds
				}
			}
			t.Fatalf("timed-out bind %q was not captured", serviceID)
			return timedOutServiceBinds{}, binds
		}

		t.Run("controller-created-after-snapshot", func(t *testing.T) {
			timedOut, binds := prepare("controller-created-after-snapshot", 1, false, false)
			require.Nil(t, timedOut.ctl)
			a.getCtl(binds.serviceID)
			require.False(t, a.disableTableBindsAtGeneration(
				binds, timedOut.keepaliveGeneration, timedOut.ctl, timedOut.recoveryEpoch))
			require.Same(t, binds, a.getServiceBinds(binds.serviceID))
			require.False(t, a.HasInvalidService(binds.serviceID))
		})

		t.Run("controller-replaced-after-snapshot", func(t *testing.T) {
			timedOut, binds := prepare("controller-replaced-after-snapshot", 2, true, false)
			oldCtl := timedOut.ctl
			require.NotNil(t, oldCtl)
			a.ctlMu.Lock()
			a.ctl.Delete(binds.serviceID)
			a.getCtl(binds.serviceID)
			a.ctlMu.Unlock()
			require.False(t, a.disableTableBindsAtGeneration(
				binds, timedOut.keepaliveGeneration, oldCtl, timedOut.recoveryEpoch))
			require.Same(t, binds, a.getServiceBinds(binds.serviceID))
			require.False(t, a.HasInvalidService(binds.serviceID))
		})

		t.Run("recovery-epoch-saturated", func(t *testing.T) {
			timedOut, binds := prepare("recovery-epoch-saturated", 3, true, true)
			ctl := timedOut.ctl
			require.NotNil(t, ctl)
			require.Equal(t, ^uint64(0), timedOut.recoveryEpoch)
			require.False(t, a.disableTableBindsAtGeneration(
				binds, timedOut.keepaliveGeneration, timedOut.ctl, timedOut.recoveryEpoch))
			require.Same(t, binds, a.getServiceBinds(binds.serviceID))
			require.False(t, a.HasInvalidService(binds.serviceID))
		})
	})
}

func TestDisableTableBindsAtGenerationFencesRetiredOwner(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		for _, serviceID := range []string{"retired-pending", "retired-live"} {
			a.Get(serviceID, 0, 1, 0, pb.Sharding_None)
			binds := a.getServiceBinds(serviceID)
			if serviceID == "retired-live" {
				require.True(t, a.KeepLockTableBind(serviceID))
			}
			ctl := a.getCtl(serviceID)
			require.Equal(t, cannotCommitState, ctl.tryCannotCommit("orphan"))
			generation, timedOut := binds.timeoutSnapshot(time.Now(), 0)
			require.True(t, timedOut)

			require.True(t, a.disableTableBindsAtGeneration(
				binds, generation, ctl, ctl.currentRecoveryEpoch()))
			require.True(t, a.HasInvalidService(serviceID),
				"validated bind retirement must fence every bind generation")
			require.Nil(t, a.getServiceBinds(serviceID))
			_, err := a.Valid(serviceID, []byte("late"), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan) ||
				moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))

			a.resumeService(serviceID)
			_, err = a.Valid(serviceID, []byte("late-resume"), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
			fresh := a.getBind(serviceID, 0, 1, 0, pb.Sharding_None, true)
			meta := CommitRequestMeta{Recovery: RecoveryStamp{AllocatorID: a.allocatorID, Epoch: a.retiredEpoch[serviceID].epoch}}
			invalid, err := a.Valid(serviceID, []byte("new"), []pb.LockTable{fresh}, meta)
			require.NoError(t, err)
			require.Empty(t, invalid)
			a.FinishCommit(serviceID, []byte("new"))
		}
	})
}

func TestCleanCommitStateExpiryPreservesFreshRecoveryEpoch(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unknown", moerr.NewInternalErrorNoCtx("unknown owner state")},
		{"connection", moerr.NewBackendClosedNoCtx()},
		{"successful_empty_snapshot", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
				c := a.getCtl("s1")
				c.tryCannotCommit("orphan")
				a.inactiveService.Store("s1", time.Now().Add(-2*time.Hour))
				var once sync.Once
				a.cleanCommitStateOnce(context.Background(), func(context.Context, string) (bool, [][]byte, error) {
					once.Do(func() {
						a.resumeService("s1")
						a.AddInvalidService("s1")
					})
					return true, nil, tc.err
				}, time.Hour)
				require.True(t, a.HasInvalidService("s1"))
				_, exists := c.getCommitState("orphan")
				require.True(t, exists, "old sweep deleted a fresh epoch's fence")
				a.resumeService("s1")
				_, err := a.Valid("s1", []byte("orphan"), nil)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
				meta := CommitRequestMeta{Recovery: RecoveryStamp{
					AllocatorID: a.allocatorID, Epoch: a.retiredEpoch["s1"].epoch,
				}}
				_, err = a.Valid("s1", []byte("new"), nil, meta)
				require.NoError(t, err)
				a.FinishCommit("s1", []byte("new"))
			})
		})
	}
}

func TestCleanCommitStateExpiryPreservesNewStateAndCommitSafety(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		c := a.getCtl("s1")
		c.tryCannotCommit("old")
		require.Equal(t, committingState, c.beginCommit("inflight"))
		c.tryCannotCommit("unknown", commitFence{
			persist: true, expiresAt: time.Now().Add(time.Hour).UnixNano(), commitSequence: 10,
		})
		a.inactiveService.Store("s1", time.Now().Add(-2*time.Hour))
		a.cleanCommitStateOnce(context.Background(), func(context.Context, string) (bool, [][]byte, error) {
			a.AddCannotCommit([]pb.OrphanTxn{{Service: "s1", Txn: [][]byte{[]byte("new")}}})
			return false, nil, moerr.NewInternalErrorNoCtx("unknown owner state")
		}, time.Hour)
		require.False(t, a.HasInvalidService("s1"))
		_, exists := c.getCommitState("old")
		require.False(t, exists)
		state, exists := c.getCommitState("inflight")
		require.True(t, exists)
		require.Equal(t, uint32(1), state.inflight)
		_, err := a.Valid("s1", []byte("new"), nil, CommitRequestMeta{Sequence: 11})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		_, err = a.Valid("s1", []byte("late-unknown"), nil, CommitRequestMeta{Sequence: 10})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		_, err = a.Valid("s1", []byte("fresh"), nil, CommitRequestMeta{Sequence: 11})
		require.NoError(t, err)
		a.FinishCommit("s1", []byte("fresh"))
		a.FinishCommit("s1", []byte("inflight"))
	})
}

func TestCleanCommitStateExpiryPreservesReplacementCtl(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("s1").tryCannotCommit("old")
		a.inactiveService.Store("s1", time.Now().Add(-2*time.Hour))
		var replacement *commitCtl
		a.cleanCommitStateOnce(context.Background(), func(context.Context, string) (bool, [][]byte, error) {
			// Simulate an intervening cleanup and a new ctl with a lower watermark.
			a.ctlMu.Lock()
			a.inactiveMu.Lock()
			a.ctl.Delete("s1")
			a.inactiveService.Delete("s1")
			replacement = a.getCtl("s1")
			replacement.tryCannotCommit("new")
			a.inactiveMu.Unlock()
			a.ctlMu.Unlock()
			return true, nil, nil
		}, time.Hour)
		current, exists := a.ctl.Load("s1")
		require.True(t, exists)
		require.Same(t, replacement, current)
		_, err := a.Valid("s1", []byte("new"), nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
	})
}

func TestCleanCommitStateRetriesDeadlineExceeded(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &resetTrackingClient{}
		require.NoError(t, a.client.Close())
		a.client = client
		a.getCtl("s1")

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return false, nil, context.DeadlineExceeded
			},
			time.Hour,
		)

		require.Equal(t, int32(getActiveTxnMaxAttempts), calls.Load())
		require.Equal(t, int32(getActiveTxnMaxAttempts), client.resets.Load())
		require.True(t, a.HasInvalidService("s1"))
	})
}

func TestCleanCommitStateDoesNotLoopOnUnknownError(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		c := a.getCtl("s1")
		require.Equal(t, cannotCommitState, c.tryCannotCommit("orphan"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return false, nil, moerr.NewInternalErrorNoCtx("injected jitter")
			},
			time.Hour,
		)

		require.Equal(t, int32(1), calls.Load())
		require.False(t, a.HasInvalidService("s1"))
		_, ok := c.getCommitState("orphan")
		require.True(t, ok)
	})
}

func TestCleanCommitStateCannotRefenceAfterResume(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("s1")
		a.AddInvalidService("s1")

		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		var once sync.Once
		go func() {
			defer close(done)
			a.cleanCommitStateOnce(
				context.Background(),
				func(context.Context, string) (bool, [][]byte, error) {
					once.Do(func() { close(entered) })
					<-release
					return false, nil, moerr.NewBackendClosedNoCtx()
				},
				time.Hour,
			)
		}()

		<-entered
		a.resumeService("s1")
		close(release)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cleanup did not terminate")
		}
		require.False(t, a.HasInvalidService("s1"),
			"a pre-resume cleanup result fenced the resumed incarnation")
	})
}

func TestCleanCommitStateHonorsCanceledContext(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("s1")
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			ctx,
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return true, nil, nil
			},
			time.Hour,
		)
		require.Zero(t, calls.Load())
	})
}

func TestCleanCommitStateCancellationStopsConnectionRetries(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("s1")
		ctx, cancel := context.WithCancel(context.Background())

		var calls atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			a.cleanCommitStateOnce(
				ctx,
				func(context.Context, string) (bool, [][]byte, error) {
					calls.Add(1)
					cancel()
					return false, nil, moerr.NewBackendClosedNoCtx()
				},
				time.Hour,
			)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("cleanup did not stop after context cancellation")
		}
		require.Equal(t, int32(1), calls.Load())
		require.False(t, a.HasInvalidService("s1"))
	})
}

func TestCleanCommitStateIsolatesServices(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("healthy")
		a.getCtl("disconnected")

		var mu sync.Mutex
		calls := make(map[string]int)
		a.cleanCommitStateOnce(
			context.Background(),
			func(_ context.Context, sid string) (bool, [][]byte, error) {
				mu.Lock()
				calls[sid]++
				mu.Unlock()
				if sid == "disconnected" {
					return false, nil, moerr.NewBackendClosedNoCtx()
				}
				return true, nil, nil
			},
			time.Hour,
		)

		require.False(t, a.HasInvalidService("healthy"))
		require.True(t, a.HasInvalidService("disconnected"))
		require.Equal(t, 1, calls["healthy"])
		require.Equal(t, getActiveTxnMaxAttempts, calls["disconnected"])
	})
}

func TestResumeEpochIsScopedToService(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		ctl1 := a.getCtl("s1")
		ctl2 := a.getCtl("s2")
		epoch1 := ctl1.currentRecoveryEpoch()
		epoch2 := ctl2.currentRecoveryEpoch()

		a.resumeService("s1")

		require.False(t, a.markServiceInactive("s1", ctl1, epoch1, true))
		require.True(t, a.markServiceInactive("s2", ctl2, epoch2, true))
		require.False(t, a.HasInvalidService("s1"))
		require.True(t, a.HasInvalidService("s2"))
	})
}

func TestRecoveryEpochOverflowFailsOpen(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		ctl := a.getCtl("s1")
		ctl.mu.Lock()
		ctl.recoveryEpoch = ^uint64(0)
		ctl.mu.Unlock()

		a.AddInvalidService("s1")
		a.resumeService("s1")
		require.False(t, a.markServiceInactive("s1", ctl, ^uint64(0), true))
		require.False(t, a.HasInvalidService("s1"))
	})
}

func TestFenceCannotInterleaveCommitAdmission(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		ctl := a.getCtl("s1")
		ctl.mu.Lock()
		ctlLocked := true
		defer func() {
			if ctlLocked {
				ctl.mu.Unlock()
			}
		}()

		validDone := make(chan error, 1)
		go func() {
			_, err := a.Valid("s1", []byte("txn"), nil)
			validDone <- err
		}()

		// Valid holds the recovery read lock while waiting to register its
		// commit. This proves fencing cannot linearize between the admission
		// check and beginCommit.
		require.Eventually(t, func() bool {
			if !a.inactiveMu.TryLock() {
				return true
			}
			a.inactiveMu.Unlock()
			return false
		}, 5*time.Second, time.Millisecond)

		fenceStarted := make(chan struct{})
		fenceDone := make(chan struct{})
		go func() {
			close(fenceStarted)
			a.AddInvalidService("s1")
			close(fenceDone)
		}()
		<-fenceStarted

		ctl.mu.Unlock()
		ctlLocked = false
		select {
		case err := <-validDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("commit admission did not finish")
		}
		select {
		case <-fenceDone:
		case <-time.After(5 * time.Second):
			t.Fatal("fence did not finish")
		}
		require.True(t, a.HasInvalidService("s1"))
		require.True(t, ctl.finishCommit("txn"))
	})
}

func BenchmarkValidDuringRecoveryChanges(b *testing.B) {
	a := &lockTableAllocator{}
	a.mu.services = make(map[string]*serviceBinds)
	a.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
	txnID := []byte("txn")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := a.Valid("s1", txnID, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestNewInactiveGenerationRefreshesRetirementExpiry(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const serviceID = "reconnected-source"
		a.Get(serviceID, 0, 1, 1, pb.Sharding_None)
		oldBinds := a.getServiceBinds(serviceID)
		oldCtl := a.getCtl(serviceID)
		generation, _ := oldBinds.timeoutSnapshot(time.Now(), 0)
		require.True(t, a.disableTableBindsAtGeneration(
			oldBinds, generation, oldCtl, oldCtl.currentRecoveryEpoch(),
		))
		oldInactiveAt := time.Now().Add(-24*time.Hour + time.Minute)
		a.inactiveService.Store(serviceID, oldInactiveAt)

		fresh := a.getBind(serviceID, 0, 1, 1, pb.Sharding_None, true)
		require.Greater(t, fresh.SourceEpoch, oldBinds.sourceEpoch)
		newCtl := a.getCtl(serviceID)
		require.True(t, a.markServiceInactive(
			serviceID, newCtl, newCtl.currentRecoveryEpoch(), true,
		))
		value, ok := a.inactiveService.Load(serviceID)
		require.True(t, ok)
		newInactiveAt := value.(time.Time)
		require.True(t, newInactiveAt.After(oldInactiveAt))
		require.Equal(t, fresh.SourceEpoch, a.retiredEpoch[serviceID].epoch)
		require.True(t, a.retiredEpoch[serviceID].since.After(oldInactiveAt))

		oldSnapshot := commitCleanupSnapshot{ctl: newCtl, inactiveAt: oldInactiveAt}
		a.applyCommitCleanup(serviceID, oldSnapshot, nil, true, 24*time.Hour)
		require.True(t, a.HasInvalidService(serviceID))
		value, ok = a.inactiveService.Load(serviceID)
		require.True(t, ok)
		require.Equal(t, newInactiveAt, value.(time.Time))
	})
}

func TestRetirementEpochSurvivesSecondDisconnectAndResume(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		sid := getServiceIdentifier("source", 1700000000000000000)
		a.Get("owner", 0, 42, 42, pb.Sharding_None)
		old := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		prior := CommitRequestMeta{DeadlineUnixNano: time.Now().Add(time.Minute).UnixNano(), Sequence: 1}
		first := retireSourceForTest(t, a, sid)
		fresh := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		first.DeadlineUnixNano, first.Sequence = prior.DeadlineUnixNano, 3
		require.True(t, validAndFinish(a, sid, "fresh-before-second-outage", []pb.LockTable{fresh}, first))

		// The three failed active-txn probes transition the re-registered
		// service into the ordinary disconnect state without disabling its bind.
		ctl := a.getCtl(sid)
		require.True(t, a.markServiceInactive(sid, ctl, ctl.currentRecoveryEpoch(), true))
		secondEpoch := a.retiredEpoch[sid].epoch
		require.Equal(t, fresh.SourceEpoch, secondEpoch)
		_, err := a.Valid(sid, []byte("old-bindless"), nil, prior)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))

		a.resumeService(sid)
		_, err = a.Valid(sid, []byte("old-bindless-after-resume"), nil, prior)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		invalid, err := a.Valid(sid, []byte("old-takes-fresh-bind"), []pb.LockTable{fresh}, first)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan) || len(invalid) != 0)

		rejoined := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		require.Greater(t, rejoined.SourceEpoch, fresh.SourceEpoch)
		secondEpoch = a.retiredEpoch[sid].epoch
		freshRecovery := first
		freshRecovery.Recovery.Epoch = secondEpoch
		freshRecovery.Sequence = 5
		require.True(t, validAndFinish(a, sid, "new-after-resume", []pb.LockTable{rejoined}, freshRecovery))

		require.True(t, a.markServiceInactive(sid, ctl, ctl.currentRecoveryEpoch(), true))
		a.resumeService(sid)
		thirdEpoch := a.retiredEpoch[sid].epoch
		require.Greater(t, thirdEpoch, secondEpoch)
		rejoinedAgain := a.getBind(sid, 0, 42, 42, pb.Sharding_None, true)
		_, err = a.Valid(sid, []byte("previous-generation"), nil, freshRecovery)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		latest := freshRecovery
		latest.Recovery.Epoch, latest.Sequence = thirdEpoch, 6
		require.True(t, validAndFinish(a, sid, "latest-generation", []pb.LockTable{rejoinedAgain}, latest))
		_, err = a.Valid(sid, []byte("old-bind"), []pb.LockTable{old}, prior)
		require.NoError(t, err)
	})
}

func validAndFinish(a *lockTableAllocator, sid, txn string, binds []pb.LockTable, meta CommitRequestMeta) bool {
	invalid, err := a.Valid(sid, []byte(txn), binds, meta)
	if err != nil || len(invalid) != 0 {
		return false
	}
	a.FinishCommit(sid, []byte(txn))
	return true
}
