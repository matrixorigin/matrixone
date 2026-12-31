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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/stretchr/testify/require"
)

func TestDaemonTaskLeaseLifecycleAndSingleflight(t *testing.T) {
	base := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	current := base
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return current
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		current = current.Add(d)
		nowMu.Unlock()
	}

	t.Run("fast_path_and_synchronous_renewal", func(t *testing.T) {
		var renewCalls atomic.Int32
		lease := newDaemonTaskLease(
			t.Context(),
			base,
			6*time.Second,
			5*time.Second,
			func(context.Context) error {
				renewCalls.Add(1)
				return nil
			},
			nil,
			nil,
		)
		lease.now = nowFn

		// Within safeWindow (3s): zero storage RPCs.
		advance(2 * time.Second)
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Equal(t, int32(0), renewCalls.Load())

		// Past safeWindow (3s): synchronously renews and advances grant.
		advance(2 * time.Second) // t = +4s
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Equal(t, int32(1), renewCalls.Load())

		// Newly granted safe window (+4s .. +7s): back on fast path.
		advance(2 * time.Second) // t = +6s
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Equal(t, int32(1), renewCalls.Load())
	})

	t.Run("slow_renewal_reply_fails_closed", func(t *testing.T) {
		current = base
		lease := newDaemonTaskLease(
			t.Context(),
			base,
			6*time.Second,
			5*time.Second,
			func(context.Context) error {
				// Simulate the process freezing for 4s (> safeWindow 3s) while
				// the heartbeat RPC reply is in flight.
				advance(4 * time.Second)
				return nil
			},
			nil,
			nil,
		)
		lease.now = nowFn

		advance(4 * time.Second)
		err := lease.EnsureValid(t.Context())
		require.ErrorIs(t, err, ErrTaskLeaseUnverified)
	})

	t.Run("transient_storage_error_fails_closed_without_revoking", func(t *testing.T) {
		current = base
		var revoked atomic.Int32
		var fail atomic.Bool
		fail.Store(true)
		lease := newDaemonTaskLease(
			t.Context(),
			base,
			6*time.Second,
			5*time.Second,
			func(context.Context) error {
				if fail.Load() {
					return context.DeadlineExceeded
				}
				return nil
			},
			func() { revoked.Add(1) },
			nil,
		)
		lease.now = nowFn

		advance(4 * time.Second)
		err := lease.EnsureValid(t.Context())
		require.ErrorIs(t, err, ErrTaskLeaseUnverified)
		// Do not wrap transport/deadline errors so SQL retry classifiers treat
		// metadata-store failures distinctly from target-database timeouts.
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, int32(0), revoked.Load())

		// Storage recovers while this runner still owns the lease.
		fail.Store(false)
		require.NoError(t, lease.EnsureValid(t.Context()))
		require.Equal(t, int32(0), revoked.Load())
	})

	t.Run("superseded_revokes_permanently_and_notifies_once", func(t *testing.T) {
		current = base
		var renewCalls, revoked atomic.Int32
		lease := newDaemonTaskLease(
			t.Context(),
			base,
			6*time.Second,
			5*time.Second,
			func(ctx context.Context) error {
				renewCalls.Add(1)
				return moerr.NewInvalidTask(ctx, "old-cn", 1)
			},
			func() { revoked.Add(1) },
			nil,
		)
		lease.now = nowFn

		advance(4 * time.Second)
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
		require.Equal(t, int32(1), renewCalls.Load())
		require.Equal(t, int32(1), revoked.Load())

		// Subsequent calls fail fast without touching storage.
		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseLost)
		require.ErrorIs(t, lease.Renew(t.Context()), ErrTaskLeaseLost)
		require.Equal(t, int32(1), renewCalls.Load())
		require.Equal(t, int32(1), revoked.Load())
	})

	t.Run("singleflight_coalesces_concurrent_callers_and_isolates_waiter_cancel", func(t *testing.T) {
		current = base
		started := make(chan struct{})
		release := make(chan struct{})
		var renewCalls atomic.Int32
		lease := newDaemonTaskLease(
			t.Context(),
			base,
			6*time.Second,
			5*time.Second,
			func(context.Context) error {
				if renewCalls.Add(1) == 1 {
					close(started)
				}
				<-release
				return nil
			},
			nil,
			nil,
		)
		lease.now = nowFn
		advance(4 * time.Second)

		leaderDone := make(chan error, 1)
		go func() { leaderDone <- lease.EnsureValid(t.Context()) }()
		<-started

		cancelCtx, cancel := context.WithCancel(t.Context())
		canceledDone := make(chan error, 1)
		go func() { canceledDone <- lease.EnsureValid(cancelCtx) }()

		followerDone := make(chan error, 1)
		go func() { followerDone <- lease.EnsureValid(t.Context()) }()

		cancel()
		require.ErrorIs(t, <-canceledDone, context.Canceled)

		close(release)
		require.NoError(t, <-leaderDone)
		require.NoError(t, <-followerDone)
		require.Equal(t, int32(1), renewCalls.Load())
	})

	t.Run("disabled_task_framework_fails_closed_without_revoking", func(t *testing.T) {
		current = base
		var renewCalls, revoked atomic.Int32
		lease := newDaemonTaskLease(
			t.Context(),
			base,
			6*time.Second,
			5*time.Second,
			func(context.Context) error {
				renewCalls.Add(1)
				return nil
			},
			func() { revoked.Add(1) },
			func() bool { return true },
		)
		lease.now = nowFn
		advance(4 * time.Second)

		require.ErrorIs(t, lease.EnsureValid(t.Context()), ErrTaskLeaseUnverified)
		require.Equal(t, int32(0), renewCalls.Load())
		require.Equal(t, int32(0), revoked.Load())
	})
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

			gotLease := make(chan TaskLease, 1)
			execCtxCh := make(chan context.Context, 1)
			ref := &daemonTask{
				task: dt,
				executor: func(ctx context.Context, _ task.Task) error {
					gotLease <- TaskLeaseFromContext(ctx)
					execCtxCh <- ctx
					<-ctx.Done()
					return nil
				},
			}
			require.NoError(t, newStartTask(r, ref).Handle(t.Context()))

			var lease TaskLease
			var execCtx context.Context
			select {
			case lease = <-gotLease:
			case <-time.After(5 * time.Second):
				t.Fatal("executor did not start")
			}
			select {
			case execCtx = <-execCtxCh:
			case <-time.After(5 * time.Second):
				t.Fatal("executor context not delivered")
			}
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

			// Context helper nil checks.
			require.Nil(t, TaskLeaseFromContext(context.Background()))
			require.True(t, errors.Is(ErrTaskLeaseLost, ErrTaskLeaseLost))
		})
	}
}
