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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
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

func TestCleanCommitStateSkipsActiveTxnProbeWithoutRejectedTombstones(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("empty")
		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				calls.Add(1)
				return false, nil, nil
			},
			time.Hour,
		)
		require.Zero(t, calls.Load())
		_, exists := a.ctl.Load("empty")
		require.False(t, exists)
	})
}

func TestCleanCommitStateRetainsOrphanWithoutFencingAndExpiresAfterUnreachableWindow(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		require.NoError(t, a.client.Close())
		client := &resetTrackingClient{}
		a.client = client
		ctl := a.getCtl("s1")
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("orphan"))
		probe := func(context.Context, string) (bool, [][]byte, error) {
			return false, nil, moerr.NewBackendCannotConnectNoCtx("s1")
		}

		a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
		require.False(t, a.HasInvalidService("s1"))
		require.Equal(t, int32(1), client.resets.Load())
		_, err := a.Valid("s1", []byte("healthy"), nil)
		require.NoError(t, err)
		a.FinishCommit("s1", []byte("healthy"), nil)
		_, err = a.Valid("s1", []byte("orphan"), nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))

		a.cleanCommitStateOnce(context.Background(), probe, time.Hour)
		first, ok := a.ownerAbsentSince.Load("s1")
		require.True(t, ok)
		require.WithinDuration(t, time.Now(), first.(time.Time), time.Second)

		a.ownerAbsentSince.Store("s1", time.Now().Add(-2*time.Hour))
		a.cleanCommitStateOnce(context.Background(), probe, time.Minute)
		_, err = a.Valid("s1", []byte("orphan"), nil)
		require.NoError(t, err, "expired cleanup-only unreachable state must release orphan retention")
	})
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
		_, exists := ctl.getCtlState("orphan")
		require.True(t, exists, "absence must not stand in for a negative GetActiveTxn response")
		_, err := a.Valid(sid, []byte("late"), nil)
		require.NoError(t, err, "unknown membership must not fence a new owner")
		_, absent = a.ownerAbsentSince.Load(sid)
		require.False(t, absent, "admission itself is positive owner evidence")
		a.FinishCommit(sid, []byte("late"), nil)

		tracking.inventory.cluster.AddCN(metadata.CNService{
			ServiceID: "departed", LockServiceAddress: "restored:1234",
		})
		a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Hour)
		require.Equal(t, 1, tracking.sends, "membership restoration must allow the next sweep to probe")
		_, absent = a.ownerAbsentSince.Load(sid)
		require.False(t, absent, "a successful owner probe clears cleanup-only absence")
		_, exists = ctl.getCtlState("orphan")
		require.True(t, exists)
		a.resumeService(sid)
		_, err = a.Valid(sid, []byte("new"), nil)
		require.NoError(t, err)
		a.FinishCommit(sid, []byte("new"), nil)

		tracking.inventory.cluster.RemoveCN("departed")
		a.inactiveService.Store(sid, time.Now().Add(-2*time.Hour))
		a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Nanosecond)
		// The first absent observation starts the cleanup-only marker. The next
		// sweep observes both old markers and performs their expiry transition.
		a.cleanCommitStateOnce(context.Background(), a.getActiveTxn, time.Nanosecond)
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
		require.False(t, a.HasInvalidService("s1"))
		_, exists := ctl.getCtlState("orphan")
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
		_, ok := c.getCtlState("active")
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
		_, ok := ctl.getCtlState("active")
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
		_, ok := ctl.getCtlState("old")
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
		_, ok := ctl.getCtlState("live")
		require.True(t, ok, "failed reset must leave control state unknown")
	})
}

func TestCleanCommitStatePreservesOrphanAfterFailedResetAndNegativeReply(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &resetTrackingClient{resetErr: moerr.NewBackendClosedNoCtx()}
		require.NoError(t, a.client.Close())
		a.client = client
		bind := a.Get("s1", 0, 1, 1, pb.Sharding_None)
		require.True(t, bind.Valid)
		binds := []pb.LockTable{bind}

		ctl := a.getCtl("s1")
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("orphan"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				switch calls.Add(1) {
				case 1, 2:
					return false, nil, moerr.NewBackendClosedNoCtx()
				default:
					// Stale address reassigned to another CN replies Valid=false.
					return false, nil, nil
				}
			},
			time.Hour,
		)

		require.Equal(t, int32(getActiveTxnMaxAttempts), calls.Load())
		require.Equal(t, int32(2), client.resets.Load())
		require.False(t, a.HasInvalidService("s1"))
		state, ok := ctl.getCtlState("orphan")
		require.True(t, ok, "unconfirmed Valid=false after failed reset must not delete orphan tombstone")
		require.Equal(t, cannotCommitState, state)

		_, err := a.Valid("s1", []byte("orphan"), binds)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))

		invalid, err := a.Valid("s1", []byte("healthy"), binds)
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit("s1", []byte("healthy"), binds)
	})
}

type flakyResetTrackingClient struct {
	Client
	resets     atomic.Int32
	failResets int32
}

func (c *flakyResetTrackingClient) ResetBackend(context.Context, string) error {
	if c.resets.Add(1) <= c.failResets {
		return moerr.NewBackendClosedNoCtx()
	}
	return nil
}

func (c *flakyResetTrackingClient) Close() error { return nil }

func TestCleanCommitStateRetriesResetBeforeConfirmingNegativeReply(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		client := &flakyResetTrackingClient{failResets: 1}
		require.NoError(t, a.client.Close())
		a.client = client
		ctl := a.getCtl("s1")
		require.Equal(t, cannotCommitState, ctl.tryCannotCommit("live"))

		var calls atomic.Int32
		a.cleanCommitStateOnce(
			context.Background(),
			func(context.Context, string) (bool, [][]byte, error) {
				switch calls.Add(1) {
				case 1:
					return false, nil, moerr.NewBackendClosedNoCtx()
				case 2:
					// First reset failed; stale endpoint replies Valid=false.
					// Allocator must retry ResetBackend before trusting it.
					return false, nil, nil
				default:
					// After second reset succeeds, real owner confirms live txn.
					return true, [][]byte{[]byte("live")}, nil
				}
			},
			time.Hour,
		)

		require.Equal(t, int32(3), calls.Load())
		require.Equal(t, int32(2), client.resets.Load())
		_, ok := ctl.getCtlState("live")
		require.True(t, ok)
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
		require.False(t, a.HasInvalidService("s1"))
		_, ok := c.getCtlState("orphan")
		require.True(t, ok, "unknown service must retain cannot-commit tombstones")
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
				old := time.Now().Add(-2 * time.Hour)
				a.inactiveService.Store("s1", old)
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
			a.FinishCommit(serviceID, []byte("new"), nil)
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
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))

			a.resumeService(serviceID)
			_, err = a.Valid(serviceID, []byte("new"), nil)
			require.NoError(t, err)
			a.FinishCommit(serviceID, []byte("new"), nil)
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
				_, exists := c.getCtlState("orphan")
				require.True(t, exists, "old sweep deleted a fresh epoch's fence")
				a.resumeService("s1")
				_, err := a.Valid("s1", []byte("orphan"), nil)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
				_, err = a.Valid("s1", []byte("new"), nil)
				require.NoError(t, err)
				a.FinishCommit("s1", []byte("new"), nil)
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
		_, exists := c.getCtlState("old")
		require.False(t, exists)
		state, exists := c.getCtlState("inflight")
		require.True(t, exists)
		require.Equal(t, committingState, state)
		_, err := a.Valid("s1", []byte("new"), nil, CommitRequestMeta{Sequence: 11})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		_, err = a.Valid("s1", []byte("late-unknown"), nil, CommitRequestMeta{Sequence: 10})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		_, err = a.Valid("s1", []byte("fresh"), nil, CommitRequestMeta{Sequence: 11})
		require.NoError(t, err)
		a.FinishCommit("s1", []byte("fresh"), nil)
		a.FinishCommit("s1", []byte("inflight"), nil)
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
		a.getCtl("s1").tryCannotCommit("orphan")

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
		require.Equal(t, int32(1), client.resets.Load())
		require.False(t, a.HasInvalidService("s1"))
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
		_, ok := c.getCtlState("orphan")
		require.True(t, ok)
	})
}

func TestCleanCommitStateCannotRefenceAfterResume(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.getCtl("s1").tryCannotCommit("orphan")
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
		a.getCtl("s1").tryCannotCommit("orphan")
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
		a.getCtl("s1").tryCannotCommit("orphan")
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
		a.getCtl("healthy").tryCannotCommit("orphan-healthy")
		a.getCtl("disconnected").tryCannotCommit("orphan-disconnected")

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
		require.False(t, a.HasInvalidService("disconnected"))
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
		require.True(t, ctl.finishCommit("txn", nil))
	})
}

func TestAllocatorValidRejectsExpiredCommitAfterFenceExpires(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		bind := a.Get("s1", 0, 103, 103, pb.Sharding_None)
		require.True(t, bind.Valid)
		binds := []pb.LockTable{bind}

		// Simulate a Commit that passed TN's outer deadline check, paused while
		// its fence expired and Resume ran, and then reached allocator.Valid.
		expiredDeadline := time.Now().Add(-20 * time.Millisecond)
		a.AddInvalidService("s1")
		a.resumeService("s1")

		_, err := a.Valid("s1", []byte("delayed-expired-commit"), binds, CommitRequestMeta{
			DeadlineUnixNano: expiredDeadline.UnixNano(),
			Sequence:         1,
			ClockOffset:      10 * time.Millisecond,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNotActive))

		// A fresh Commit with an unexpired deadline is still admitted.
		invalid, err := a.Valid("s1", []byte("fresh-commit"), binds, CommitRequestMeta{
			DeadlineUnixNano: time.Now().Add(time.Minute).UnixNano(),
			Sequence:         2,
			ClockOffset:      10 * time.Millisecond,
		})
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit("s1", []byte("fresh-commit"), binds)
	})
}

func TestAllocatorValidRejectsCommitWithHeterogeneousClockOffsets(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const (
			cnMaxOffset = 500 * time.Millisecond
			tnMaxOffset = 2 * time.Second
		)
		a.clock = clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, tnMaxOffset)

		bind := a.Get("s1", 0, 106, 106, pb.Sharding_None)
		require.True(t, bind.Valid)
		binds := []pb.LockTable{bind}

		// CN configured with MaxOffset=500ms computes fence expiry = D + 1s,
		// while TN configured with MaxOffset=2s admits Commits until D + 2s.
		// Choose D = now - 1.5s so CN's raw expiry (D + 1s) is already in the
		// past while TN's admission window (D + 2s) is still open.
		commitDeadline := time.Now().Add(-1500 * time.Millisecond)
		cnFenceGrace := unknownCommitFenceMinimumGrace
		if cnMaxOffset > cnFenceGrace/2 {
			cnFenceGrace = cnMaxOffset * 2
		}
		cnFenceExpiry := commitDeadline.Add(cnFenceGrace)
		require.True(t, cnFenceExpiry.Before(time.Now()))
		require.True(t, commitDeadline.Add(tnMaxOffset).After(time.Now()))

		committing := a.AddCannotCommit([]pb.OrphanTxn{{
			Service:          "s1",
			Txn:              [][]byte{[]byte("heterogeneous-clock-txn")},
			Persist:          true,
			ExpireAtUnixNano: cnFenceExpiry.UnixNano(),
			CommitSequence:   10,
		}})
		require.Empty(t, committing)

		// Even after CN Resume and past D + 1s, the allocator extended the
		// persistent fence by TN's MaxOffset (D + 3s) and rejects seq 10.
		a.AddInvalidService("s1")
		a.resumeService("s1")
		_, err := a.Valid("s1", []byte("heterogeneous-clock-txn"), binds, CommitRequestMeta{
			DeadlineUnixNano: commitDeadline.UnixNano(),
			Sequence:         10,
			ClockOffset:      tnMaxOffset,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))

		// Once D + tnMaxOffset has elapsed, the deadline check inside
		// beginCommitWithBinds rejects even without a persistent fence.
		_, err = a.Valid("s1", []byte("past-tn-window"), binds, CommitRequestMeta{
			DeadlineUnixNano: time.Now().Add(-tnMaxOffset - 50*time.Millisecond).UnixNano(),
			Sequence:         11,
			ClockOffset:      tnMaxOffset,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNotActive))
	})
}

func TestAllocatorAddCannotCommitPersistsSequenceFenceWhileCommitting(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		bind := a.Get("s1", 0, 107, 107, pb.Sharding_None)
		require.True(t, bind.Valid)
		binds := []pb.LockTable{bind}

		deadline := time.Now().Add(time.Minute)
		invalid, err := a.Valid("s1", []byte("inflight"), binds, CommitRequestMeta{
			DeadlineUnixNano: deadline.UnixNano(),
			Sequence:         10,
		})
		require.NoError(t, err)
		require.Empty(t, invalid)

		committing := a.AddCannotCommit([]pb.OrphanTxn{{
			Service:          "s1",
			Txn:              [][]byte{[]byte("inflight")},
			Persist:          true,
			ExpireAtUnixNano: deadline.UnixNano(),
			CommitSequence:   10,
		}})
		require.Equal(t, [][]byte{[]byte("inflight")}, committing)

		a.FinishCommit("s1", []byte("inflight"), binds)

		// Persistent sequence fence must remain active after the in-flight commit
		// settles, rejecting commits at or below sequence 10 while admitting 11.
		_, err = a.Valid("s1", []byte("late-seq-10"), binds, CommitRequestMeta{
			DeadlineUnixNano: deadline.UnixNano(),
			Sequence:         10,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))

		invalid, err = a.Valid("s1", []byte("fresh-seq-11"), binds, CommitRequestMeta{
			DeadlineUnixNano: deadline.UnixNano(),
			Sequence:         11,
		})
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit("s1", []byte("fresh-seq-11"), binds)
	})
}

func BenchmarkValidDuringRecoveryChanges(b *testing.B) {
	a := &lockTableAllocator{}
	a.mu.services = make(map[string]*serviceBinds)
	a.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
	var next atomic.Uint64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		txnID := []byte(fmt.Sprint(next.Add(1)))
		for pb.Next() {
			_, err := a.Valid("s1", txnID, nil)
			if err != nil {
				b.Fatal(err)
			}
			a.FinishCommit("s1", txnID, nil)
		}
	})
}
