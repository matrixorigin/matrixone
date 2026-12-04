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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestDeferredUnlockHealthyContention(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"healthy-owner", "healthy-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const (
				tableID     = uint64(4201)
				concurrency = defaultMaxDeferredUnlocks + 32
			)
			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			ready := make(chan struct{}, concurrency)
			release := make(chan struct{})
			errs := make(chan error, concurrency)

			var wg sync.WaitGroup
			wg.Add(concurrency)
			for i := range concurrency {
				txnID := []byte(fmt.Sprintf("healthy-bounded-%03d", i))
				go func() {
					defer wg.Done()
					if err := WaitDeferredUnlockCapacity(ctx, origin); err != nil {
						errs <- err
						return
					}
					if _, err := origin.Lock(ctx, tableID, [][]byte{{1}}, txnID, newTestRowSharedOptions()); err != nil {
						errs <- err
						return
					}
					ready <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						errs <- ctx.Err()
						return
					}
					unlockCtx, stop := context.WithTimeout(ctx, 5*time.Second)
					defer stop()
					if err := UnlockBounded(unlockCtx, origin, txnID, timestamp.Timestamp{}); err != nil {
						errs <- err
					}
				}()
			}

			for range concurrency {
				select {
				case <-ready:
				case err := <-errs:
					t.Fatalf("healthy bounded-unlock transaction failed before barrier: %v", err)
				case <-ctx.Done():
					t.Fatal("timed out waiting for all concurrent healthy transactions to hold locks")
				}
			}
			close(release)
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}

			require.Zero(t, origin.deferredUnlock.pendingCount())
			origin.deferredUnlock.mu.Lock()
			sweeperRuns := origin.deferredUnlock.sweeperRuns
			origin.deferredUnlock.mu.Unlock()
			require.Zero(t, sweeperRuns, "healthy inline unlocks must not spawn deferred cleanup")

			exclusiveTxn := []byte("healthy-exclusive-after")
			_, err := owner.Lock(ctx, tableID, [][]byte{{1}}, exclusiveTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
		})
}

func TestDeferredUnlockBacklogWaitCancelAndRecovery(t *testing.T) {
	var blocked atomic.Bool
	runLockServiceTestsWithAdjustConfig(t, []string{"backlog-owner", "backlog-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const (
				tableID    = uint64(4202)
				maxPending = 4
			)
			origin.deferredUnlock.mu.Lock()
			origin.deferredUnlock.maxPending = maxPending
			origin.deferredUnlock.retryDelay = 40 * time.Millisecond
			origin.deferredUnlock.attemptWait = 80 * time.Millisecond
			origin.deferredUnlock.mu.Unlock()

			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			txns := make([][]byte, maxPending)
			for i := range maxPending {
				txns[i] = []byte(fmt.Sprintf("stuck-unlock-%02d", i))
				require.NoError(t, WaitDeferredUnlockCapacity(ctx, origin))
				_, err := origin.Lock(ctx, tableID, [][]byte{{1}}, txns[i], newTestRowSharedOptions())
				require.NoError(t, err)
			}

			blocked.Store(true)
			for _, txnID := range txns {
				unlockCtx, stop := context.WithTimeout(ctx, 60*time.Millisecond)
				err := UnlockBounded(unlockCtx, origin, txnID, timestamp.Timestamp{})
				stop()
				require.NoError(t, err)
				require.True(t, origin.externalTxns.contains(txnID))
			}
			require.Equal(t, maxPending, origin.deferredUnlock.pendingCount())
			origin.deferredUnlock.mu.Lock()
			require.Equal(t, 1, origin.deferredUnlock.sweeperRuns)
			origin.deferredUnlock.mu.Unlock()

			// A new admission wait must block while deferred backlog is full and
			// return promptly when canceled, rather than failing with ErrAllCNServersBusy.
			cancelCtx, cancelWaiter := context.WithCancel(ctx)
			canceledDone := make(chan error, 1)
			go func() {
				canceledDone <- WaitDeferredUnlockCapacity(cancelCtx, origin)
			}()
			select {
			case err := <-canceledDone:
				t.Fatalf("admission waiter returned before cancel while backlog was full: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			cancelWaiter()
			select {
			case err := <-canceledDone:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(2 * time.Second):
				t.Fatal("canceled admission waiter did not return promptly")
			}

			// A second waiter must resume automatically once remote unlock recovers.
			recoverDone := make(chan error, 1)
			go func() {
				recoverDone <- WaitDeferredUnlockCapacity(ctx, origin)
			}()
			select {
			case err := <-recoverDone:
				t.Fatalf("recovery waiter returned while remote unlock was still blocked: %v", err)
			case <-time.After(100 * time.Millisecond):
			}

			blocked.Store(false)
			select {
			case err := <-recoverDone:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("admission waiter did not unblock after remote unlock recovered")
			}
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0
			}, 5*time.Second, 20*time.Millisecond)
			for _, txnID := range txns {
				require.False(t, origin.externalTxns.contains(txnID))
			}

			exclusiveTxn := []byte("recovered-exclusive")
			_, err := owner.Lock(ctx, tableID, [][]byte{{1}}, exclusiveTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			if cfg.ServiceID == "backlog-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, WithServerMessageFilter(func(req *pb.Request) bool {
					if blocked.Load() && (req.Method == pb.Method_Unlock || req.Method == pb.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		})
}

func TestDeferredUnlockCloseWakesWaitersAndStopsCleanly(t *testing.T) {
	var blocked atomic.Bool
	runLockServiceTestsWithAdjustConfig(t, []string{"close-owner", "close-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const (
				tableID    = uint64(4203)
				maxPending = 2
			)
			origin.deferredUnlock.mu.Lock()
			origin.deferredUnlock.maxPending = maxPending
			origin.deferredUnlock.retryDelay = 40 * time.Millisecond
			origin.deferredUnlock.attemptWait = 80 * time.Millisecond
			origin.deferredUnlock.mu.Unlock()

			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			blocked.Store(true)
			for i := range maxPending {
				txnID := []byte(fmt.Sprintf("close-stuck-%02d", i))
				_, err := origin.Lock(ctx, tableID, [][]byte{{1}}, txnID, newTestRowSharedOptions())
				require.NoError(t, err)
				unlockCtx, stop := context.WithTimeout(ctx, 60*time.Millisecond)
				err = UnlockBounded(unlockCtx, origin, txnID, timestamp.Timestamp{})
				stop()
				require.NoError(t, err)
			}
			require.Equal(t, maxPending, origin.deferredUnlock.pendingCount())

			waiterDone := make(chan error, 1)
			go func() {
				waiterDone <- WaitDeferredUnlockCapacity(ctx, origin)
			}()
			select {
			case err := <-waiterDone:
				t.Fatalf("waiter returned before service close: %v", err)
			case <-time.After(80 * time.Millisecond):
			}

			closed := make(chan error, 1)
			go func() {
				closed <- origin.Close()
			}()
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("lockservice Close stalled on pending deferred unlocks")
			}
			select {
			case err := <-waiterDone:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendClosed), "unexpected err: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("waiter did not wake on lockservice Close")
			}
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			if cfg.ServiceID == "close-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, WithServerMessageFilter(func(req *pb.Request) bool {
					if blocked.Load() && (req.Method == pb.Method_Unlock || req.Method == pb.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		})
}
