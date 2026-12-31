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

package taskservice

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/stretchr/testify/require"
)

func TestDaemonTaskLeaseLifecycleAndSingleflight(t *testing.T) {
	base := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	// Each subtest owns its clock. Only the concurrent test below runs workers.
	newLease := func(t *testing.T, renew func(context.Context) error, onRevoked func()) (*daemonTaskLease, func(time.Duration)) {
		lease := newDaemonTaskLease(t.Context(), base, 6*time.Second, 5*time.Second, renew, onRevoked, nil)
		now := base
		lease.now = func() time.Time { return now }
		return lease, func(d time.Duration) { now = now.Add(d) }
	}

	t.Run("fast_path_and_synchronous_renewal", func(t *testing.T) {
		calls := 0
		lease, advance := newLease(t, func(context.Context) error {
			calls++
			return nil
		}, nil)
		advance(2 * time.Second)
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Zero(t, calls)

		advance(time.Second) // The exact expiry is outside the safe window.
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Equal(t, 1, calls)
		advance(2 * time.Second)
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Equal(t, 1, calls)
	})

	t.Run("slow_renewal_reply_fails_closed", func(t *testing.T) {
		now := base.Add(4 * time.Second)
		lease := newDaemonTaskLease(t.Context(), base, 6*time.Second, 5*time.Second, func(context.Context) error {
			now = now.Add(4 * time.Second)
			return nil
		}, nil, nil)
		lease.now = func() time.Time { return now }
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseUnverified)
	})

	t.Run("transient_storage_error_fails_closed_without_revoking", func(t *testing.T) {
		var failure error = context.DeadlineExceeded
		lease, advance := newLease(t, func(context.Context) error { return failure }, func() {
			t.Error("transient failure revoked the lease")
		})
		advance(4 * time.Second)
		err := lease.EnsureValid(t.Context())
		require.ErrorIs(t, err, ErrTaskLeaseUnverified)
		// Keep metadata timeouts distinct from target-database timeouts.
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, failure.Error())
		failure = nil
		require.NoError(t, lease.EnsureValid(t.Context()))
	})

	t.Run("superseded_revokes_permanently_and_notifies_once", func(t *testing.T) {
		calls, revoked := 0, 0
		lease, advance := newLease(t, func(ctx context.Context) error {
			calls++
			return moerr.NewInvalidTask(ctx, "old-cn", 1)
		}, func() { revoked++ })
		advance(4 * time.Second)
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
		require.ErrorIs(t, lease.Renew(t.Context()), ErrTaskLeaseLost)
		require.Equal(t, 1, calls)
		require.Equal(t, 1, revoked)
	})

	t.Run("revocation_during_renewal_wins_over_success", func(t *testing.T) {
		var lease *daemonTaskLease
		lease, _ = newLease(t, func(context.Context) error {
			lease.Revoke()
			return nil
		}, nil)
		require.ErrorIs(t, lease.Renew(t.Context()), ErrTaskLeaseLost)
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
	})

	t.Run("disabled_task_framework_fails_closed_without_revoking", func(t *testing.T) {
		disabled := true
		lease := newDaemonTaskLease(t.Context(), base, 6*time.Second, 5*time.Second,
			func(context.Context) error {
				require.False(t, disabled)
				return nil
			}, nil, func() bool { return disabled })
		lease.now = func() time.Time { return base.Add(4 * time.Second) }
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseUnverified)
		disabled = false
		require.NoError(t, lease.EnsureValid(t.Context()))
	})

	t.Run("singleflight_coalesces_concurrent_callers_and_isolates_waiter_cancel", func(t *testing.T) {
		synctest.Test(t, testLeaseSingleflight)
	})
}

func testLeaseSingleflight(t *testing.T) {
	blocked := make(chan struct{})
	release := sync.OnceFunc(func() { close(blocked) })
	defer release() // synctest joins all workers, including on FailNow.

	var calls atomic.Int32
	lease := newDaemonTaskLease(t.Context(), time.Now().Add(-time.Minute), 6*time.Second, 5*time.Second,
		func(ctx context.Context) error {
			calls.Add(1)
			select {
			case <-blocked:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, nil, nil)
	start := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { done <- lease.EnsureValid(ctx) }()
		synctest.Wait() // All callers must be blocked before cancellation.
		require.Empty(t, done)
		return done
	}
	result := func(done <-chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(time.Minute):
			t.Fatal("lease check did not return")
			return nil
		}
	}

	ownerCtx, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	waitCtx, cancelWait := context.WithCancel(t.Context())
	defer cancelWait()
	owner := start(ownerCtx)
	waiter := start(waitCtx)
	other := start(t.Context())
	cancelWait()
	require.ErrorIs(t, result(waiter), context.Canceled)
	require.Empty(t, owner)
	require.Empty(t, other)

	// Canceling the initiating caller must not cancel the shared RPC or
	// authorize that caller to commit after the RPC eventually succeeds.
	cancelOwner()
	release()
	require.ErrorIs(t, result(owner), context.Canceled)
	require.NoError(t, result(other))
	require.Equal(t, int32(1), calls.Load())
}

func TestDaemonTaskRunnerLeaseTakeoverOrderings(t *testing.T) {
	for _, tc := range []struct {
		name           string
		heartbeatFirst bool
	}{
		{name: "ensure_valid_before_heartbeat", heartbeatFirst: false},
		{name: "heartbeat_before_ensure_valid", heartbeatFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newDaemonHandleTestRunner(t)
			t.Cleanup(r.stopper.Stop)
			t.Cleanup(func() {
				if r.leaseBaseCancel != nil {
					r.leaseBaseCancel()
				}
			})

			dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
			dt.Metadata.ID = "lease-takeover-" + tc.name
			mustAddTestDaemonTask(t, store, 1, dt)

			execCtxCh := make(chan context.Context, 1)
			ref := &daemonTask{
				task: dt,
				executor: func(ctx context.Context, _ task.Task) error {
					execCtxCh <- ctx
					<-ctx.Done()
					return nil
				},
			}
			require.NoError(t, newStartTask(r, ref).Handle(t.Context()))

			var execCtx context.Context
			select {
			case execCtx = <-execCtxCh:
			case <-time.After(5 * time.Second):
				t.Fatal("executor context not delivered")
			}
			lease := TaskLeaseFromContext(execCtx)
			require.NotNil(t, lease)
			require.NoError(t, lease.EnsureValid(t.Context()))

			// Simulate another CN taking over ownership in storage.
			rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
			rows[0].TaskRunner = "successor-cn"
			rows[0].LastHeartbeat = time.Now()
			mustUpdateTestDaemonTask(t, store, 1, rows)

			if tc.heartbeatFirst {
				r.doSendHeartbeat(t.Context())
				// Lease is revoked immediately upon ErrInvalidTask.
				require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
			} else {
				// Simulate process freeze past safeWindow while heartbeat has not run yet.
				realLease := lease.(*daemonTaskLease)
				realLease.now = func() time.Time {
					return time.Now().Add(r.options.heartbeatTimeout)
				}
				require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
			}

			select {
			case <-execCtx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("superseded executor context was not canceled")
			}
			require.Eventually(t, func() bool {
				_, ok := r.getDaemonTask(dt.ID)
				return !ok
			}, 5*time.Second, time.Millisecond)
		})
	}
}
