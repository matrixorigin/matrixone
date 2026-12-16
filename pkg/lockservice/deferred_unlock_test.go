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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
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
					token, err := AcquireBoundedUnlock(ctx, origin)
					if err != nil {
						errs <- err
						return
					}
					defer token.Release()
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
					if err := token.Unlock(unlockCtx, txnID, timestamp.Timestamp{}); err != nil {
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
			require.Zero(t, origin.deferredUnlock.inflightCount())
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

func TestDeferredUnlockProxyWaitRespectsDeadline(t *testing.T) {
	var blocked atomic.Bool
	seen := make(chan struct{}, 1)
	runLockServiceTestsWithAdjustConfig(t, []string{"proxy-wait-owner", "proxy-wait-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const tableID = uint64(4205)
			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)
			ordinary, bounded := []byte("ordinary-unlock"), []byte("bounded-unlock")
			token, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			defer token.Release()
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, ordinary, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = origin.Lock(ctx, tableID, [][]byte{{2}}, bounded, newTestRowSharedOptions())
			require.NoError(t, err)
			require.IsType(t, &localLockTableProxy{}, origin.tableGroups.get(0, tableID))

			ordinaryDone := make(chan error, 1)
			blocked.Store(true)
			defer blocked.Store(false)
			go func() {
				ordinaryDone <- origin.Unlock(ctx, ordinary, timestamp.Timestamp{})
			}()
			select {
			case <-seen:
			case <-ctx.Done():
				t.Fatal("ordinary unlock did not reach the remote owner")
			}

			unlockCtx, stop := context.WithTimeout(ctx, 50*time.Millisecond)
			defer stop()
			boundedDone := make(chan error, 1)
			go func() {
				boundedDone <- token.Unlock(unlockCtx, bounded, timestamp.Timestamp{})
			}()
			select {
			case err := <-boundedDone:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Error("bounded unlock did not return while another transaction held the proxy lock")
			}
			if !t.Failed() {
				require.True(t, origin.externalTxns.contains(bounded))
				require.Equal(t, 1, origin.deferredUnlock.pendingCount())
			}

			blocked.Store(false)
			select {
			case err := <-ordinaryDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("ordinary unlock did not finish after recovery")
			}
			if t.Failed() {
				select {
				case <-boundedDone:
				case <-ctx.Done():
				}
				return
			}
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0 && !origin.externalTxns.contains(bounded)
			}, 5*time.Second, 20*time.Millisecond)
			exclusive := []byte("proxy-recovery-probe")
			_, err = owner.Lock(ctx, tableID, [][]byte{{1}, {2}}, exclusive, newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, exclusive, timestamp.Timestamp{}))
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.EnableRemoteLocalProxy = true
			if cfg.ServiceID == "proxy-wait-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, WithServerMessageFilter(func(req *pb.Request) bool {
					if !blocked.Load() || req.Method != pb.Method_Unlock {
						return true
					}
					select {
					case seen <- struct{}{}:
					default:
					}
					return false
				}))
			}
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
			origin.deferredUnlock.maxTotal = 16
			origin.deferredUnlock.retryDelay = 40 * time.Millisecond
			origin.deferredUnlock.attemptWait = 80 * time.Millisecond
			origin.deferredUnlock.mu.Unlock()

			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			txns := make([][]byte, maxPending)
			tokens := make([]*BoundedUnlockToken, maxPending)
			for i := range maxPending {
				txns[i] = []byte(fmt.Sprintf("stuck-unlock-%02d", i))
				var err error
				tokens[i], err = AcquireBoundedUnlock(ctx, origin)
				require.NoError(t, err)
				_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txns[i], newTestRowSharedOptions())
				require.NoError(t, err)
			}

			blocked.Store(true)
			for i, txnID := range txns {
				unlockCtx, stop := context.WithTimeout(ctx, 60*time.Millisecond)
				err := tokens[i].Unlock(unlockCtx, txnID, timestamp.Timestamp{})
				stop()
				require.NoError(t, err)
				require.True(t, origin.externalTxns.contains(txnID))
			}
			require.Equal(t, maxPending, origin.deferredUnlock.pendingCount())
			require.Zero(t, origin.deferredUnlock.inflightCount())
			origin.deferredUnlock.mu.Lock()
			require.Equal(t, 1, origin.deferredUnlock.sweeperRuns)
			origin.deferredUnlock.mu.Unlock()

			// A new admission wait must block while deferred backlog is full and
			// return promptly when canceled, rather than failing with ErrAllCNServersBusy.
			cancelCtx, cancelWaiter := context.WithCancel(ctx)
			canceledDone := make(chan error, 1)
			go func() {
				tok, err := AcquireBoundedUnlock(cancelCtx, origin)
				if tok != nil {
					tok.Release()
				}
				canceledDone <- err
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
			recoverTok := make(chan *BoundedUnlockToken, 1)
			recoverErr := make(chan error, 1)
			go func() {
				tok, err := AcquireBoundedUnlock(ctx, origin)
				if err != nil {
					recoverErr <- err
					return
				}
				recoverTok <- tok
			}()
			select {
			case err := <-recoverErr:
				t.Fatalf("recovery waiter failed while remote unlock was blocked: %v", err)
			case tok := <-recoverTok:
				tok.Release()
				t.Fatal("recovery waiter returned while remote unlock was still blocked")
			case <-time.After(100 * time.Millisecond):
			}

			blocked.Store(false)
			select {
			case err := <-recoverErr:
				t.Fatalf("recovery waiter failed after recovery: %v", err)
			case tok := <-recoverTok:
				tok.Release()
			case <-time.After(5 * time.Second):
				t.Fatal("admission waiter did not unblock after remote unlock recovered")
			}
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0
			}, 5*time.Second, 20*time.Millisecond)
			require.Zero(t, origin.deferredUnlock.inflightCount())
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

func TestDeferredUnlockInflightExceedingPendingLimitTransitionsCleanly(t *testing.T) {
	var blocked atomic.Bool
	runLockServiceTestsWithAdjustConfig(t, []string{"burst-owner", "burst-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const (
				tableID    = uint64(4204)
				maxPending = 4
				maxTotal   = 10
				inflightN  = 8 // exceeds maxPending while staying within maxTotal
			)
			origin.deferredUnlock.mu.Lock()
			origin.deferredUnlock.maxPending = maxPending
			origin.deferredUnlock.maxTotal = maxTotal
			origin.deferredUnlock.retryDelay = 40 * time.Millisecond
			origin.deferredUnlock.attemptWait = 80 * time.Millisecond
			origin.deferredUnlock.mu.Unlock()

			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			// Fill to maxTotal while healthy to verify the hard cap even when pending == 0.
			tokens := make([]*BoundedUnlockToken, maxTotal)
			txns := make([][]byte, maxTotal)
			for i := range maxTotal {
				var err error
				tokens[i], err = AcquireBoundedUnlock(ctx, origin)
				require.NoError(t, err)
				txns[i] = []byte(fmt.Sprintf("burst-txn-%02d", i))
				if i < inflightN {
					_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txns[i], newTestRowSharedOptions())
					require.NoError(t, err)
				}
			}
			require.Equal(t, maxTotal, origin.deferredUnlock.inflightCount())

			capCtx, cancelCap := context.WithCancel(ctx)
			capErr := make(chan error, 1)
			go func() {
				tok, err := AcquireBoundedUnlock(capCtx, origin)
				if tok != nil {
					tok.Release()
				}
				capErr <- err
			}()
			select {
			case err := <-capErr:
				t.Fatalf("admission above maxTotal should wait cancellably, got %v", err)
			case <-time.After(80 * time.Millisecond):
			}
			cancelCap()
			require.ErrorIs(t, <-capErr, context.Canceled)

			// Release the 2 unused tokens; keep inflightN (> maxPending) active and
			// abruptly block remote unlocks to exercise the healthy->degraded transition.
			for i := inflightN; i < maxTotal; i++ {
				tokens[i].Release()
			}
			blocked.Store(true)
			var wg sync.WaitGroup
			wg.Add(inflightN)
			for i := range inflightN {
				go func() {
					defer wg.Done()
					unlockCtx, stop := context.WithTimeout(ctx, 60*time.Millisecond)
					defer stop()
					require.NoError(t, tokens[i].Unlock(unlockCtx, txns[i], timestamp.Timestamp{}))
				}()
			}
			wg.Wait()

			require.Equal(t, inflightN, origin.deferredUnlock.pendingCount())
			require.Zero(t, origin.deferredUnlock.inflightCount())

			// New work must block while pending (8) >= maxPending (4), then resume on recovery.
			waitTok := make(chan *BoundedUnlockToken, 1)
			waitErr := make(chan error, 1)
			go func() {
				tok, err := AcquireBoundedUnlock(ctx, origin)
				if err != nil {
					waitErr <- err
					return
				}
				waitTok <- tok
			}()
			select {
			case err := <-waitErr:
				t.Fatalf("waiter failed while degraded: %v", err)
			case tok := <-waitTok:
				tok.Release()
				t.Fatal("waiter admitted while pending exceeded maxPending")
			case <-time.After(80 * time.Millisecond):
			}

			blocked.Store(false)
			select {
			case err := <-waitErr:
				t.Fatalf("waiter failed after recovery: %v", err)
			case tok := <-waitTok:
				tok.Release()
			case <-time.After(5 * time.Second):
				t.Fatal("waiter did not unblock after recovery")
			}
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0
			}, 5*time.Second, 20*time.Millisecond)
			require.Zero(t, origin.deferredUnlock.inflightCount())
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			if cfg.ServiceID == "burst-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, WithServerMessageFilter(func(req *pb.Request) bool {
					if blocked.Load() && (req.Method == pb.Method_Unlock || req.Method == pb.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		})
}

func TestDeferredUnlockSweeperRelinquishesOwnershipOnce(t *testing.T) {
	var blocked atomic.Bool
	runLockServiceTestsWithAdjustConfig(t, []string{"gen-owner", "gen-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const tableID = uint64(4205)
			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			pausedBeforeDefer := make(chan struct{})
			resumeOldDefer := make(chan struct{})
			var hookOnce sync.Once
			origin.deferredUnlock.mu.Lock()
			origin.deferredUnlock.retryDelay = 30 * time.Millisecond
			origin.deferredUnlock.attemptWait = 60 * time.Millisecond
			origin.deferredUnlock.beforeDeferExit = func() {
				hookOnce.Do(func() {
					close(pausedBeforeDefer)
					<-resumeOldDefer
				})
			}
			origin.deferredUnlock.mu.Unlock()

			// Step 1: enqueue one stuck unlock so sweeper gen=1 starts, then recover it
			// so gen=1 drains the empty queue and pauses right before its defer runs.
			tok1, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			txn1 := []byte("gen-txn-1")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txn1, newTestRowSharedOptions())
			require.NoError(t, err)
			blocked.Store(true)
			u1Ctx, stop1 := context.WithTimeout(ctx, 50*time.Millisecond)
			require.NoError(t, tok1.Unlock(u1Ctx, txn1, timestamp.Timestamp{}))
			stop1()
			blocked.Store(false)

			select {
			case <-pausedBeforeDefer:
			case <-time.After(5 * time.Second):
				t.Fatal("first sweeper did not reach drain exit hook")
			}

			// Step 2: while gen=1 is paused before its defer, enqueue txn2 so successor
			// gen=2 starts and sets workerRunning=true.
			blocked.Store(true)
			tok2, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			txn2 := []byte("gen-txn-2")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txn2, newTestRowSharedOptions())
			require.NoError(t, err)
			u2Ctx, stop2 := context.WithTimeout(ctx, 50*time.Millisecond)
			require.NoError(t, tok2.Unlock(u2Ctx, txn2, timestamp.Timestamp{}))
			stop2()

			// Step 3: let gen=1 run its defer. It must NOT clear gen=2's workerRunning flag.
			close(resumeOldDefer)
			require.Eventually(t, func() bool {
				origin.deferredUnlock.mu.Lock()
				defer origin.deferredUnlock.mu.Unlock()
				return origin.deferredUnlock.activeSweepers == 1
			}, 3*time.Second, 10*time.Millisecond)

			origin.deferredUnlock.mu.Lock()
			runningAfterOldDefer := origin.deferredUnlock.workerRunning
			origin.deferredUnlock.mu.Unlock()
			require.True(t, runningAfterOldDefer, "draining sweeper defer must not clear successor ownership")

			// Step 4: enqueue txn3 while gen=2 is active; it must reuse gen=2 instead of
			// starting a second overlapping sweeper.
			tok3, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			txn3 := []byte("gen-txn-3")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txn3, newTestRowSharedOptions())
			require.NoError(t, err)
			u3Ctx, stop3 := context.WithTimeout(ctx, 50*time.Millisecond)
			require.NoError(t, tok3.Unlock(u3Ctx, txn3, timestamp.Timestamp{}))
			stop3()

			origin.deferredUnlock.mu.Lock()
			runs := origin.deferredUnlock.sweeperRuns
			origin.deferredUnlock.mu.Unlock()
			require.Equal(t, 2, runs, "re-enqueue must reuse active successor sweeper without starting a third")

			blocked.Store(false)
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0
			}, 5*time.Second, 20*time.Millisecond)
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			if cfg.ServiceID == "gen-owner" {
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
			basePending := testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge)
			origin.deferredUnlock.mu.Lock()
			origin.deferredUnlock.maxPending = maxPending
			origin.deferredUnlock.maxTotal = 8
			origin.deferredUnlock.retryDelay = 40 * time.Millisecond
			origin.deferredUnlock.attemptWait = 80 * time.Millisecond
			origin.deferredUnlock.mu.Unlock()

			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			blocked.Store(true)
			for i := range maxPending {
				tok, err := AcquireBoundedUnlock(ctx, origin)
				require.NoError(t, err)
				txnID := []byte(fmt.Sprintf("close-stuck-%02d", i))
				_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txnID, newTestRowSharedOptions())
				require.NoError(t, err)
				unlockCtx, stop := context.WithTimeout(ctx, 60*time.Millisecond)
				err = tok.Unlock(unlockCtx, txnID, timestamp.Timestamp{})
				stop()
				require.NoError(t, err)
			}
			require.Equal(t, maxPending, origin.deferredUnlock.pendingCount())

			waiterDone := make(chan error, 1)
			go func() {
				tok, err := AcquireBoundedUnlock(ctx, origin)
				if tok != nil {
					tok.Release()
				}
				waiterDone <- err
			}()
			select {
			case err := <-waiterDone:
				t.Fatalf("waiter returned before service close: %v", err)
			case <-time.After(80 * time.Millisecond):
			}

			// Hold Close between sealing service admission and stopping the task
			// runner, while the sweeper still has pending work.
			require.True(t, origin.beginResolverAdmission())
			releaseAdmission := sync.OnceFunc(origin.endResolverAdmission)
			defer releaseAdmission()
			closed := make(chan error, 1)
			go func() {
				closed <- origin.Close()
			}()
			select {
			case <-origin.lifecycle.ctx.Done():
			case <-ctx.Done():
				t.Fatal("service admission was not sealed")
			}
			select {
			case err := <-waiterDone:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendClosed), "unexpected err: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("waiter did not wake on lockservice Close")
			}
			require.Eventually(t, func() bool {
				origin.deferredUnlock.mu.Lock()
				defer origin.deferredUnlock.mu.Unlock()
				return !origin.deferredUnlock.workerRunning && origin.deferredUnlock.activeSweepers == 0
			}, 3*time.Second, 10*time.Millisecond, "deferred unlock sweeper kept running after service admission closed")
			require.Equal(t, maxPending, origin.deferredUnlock.pendingCount())
			require.True(t, origin.externalTxns.contains([]byte("close-stuck-00")))
			require.Equal(t, basePending+maxPending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			releaseAdmission()
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("lockservice Close stalled on pending deferred unlocks")
			}
			require.Zero(t, origin.deferredUnlock.pendingCount())
			require.False(t, origin.externalTxns.contains([]byte("close-stuck-00")))
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))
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

func TestBoundedUnlockStatusAndMetrics(t *testing.T) {
	var blocked atomic.Bool
	var failWaitOnce atomic.Bool
	injectedWaitErr := errors.New("injected inline unlock wait failure")

	runLockServiceTestsWithAdjustConfig(t, []string{"status-owner", "status-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const tableID = uint64(4206)
			origin.deferredUnlock.mu.Lock()
			origin.deferredUnlock.retryDelay = 30 * time.Millisecond
			origin.deferredUnlock.attemptWait = 60 * time.Millisecond
			origin.deferredUnlock.mu.Unlock()
			origin.option.wait = func(context.Context) error {
				if failWaitOnce.CompareAndSwap(true, false) {
					return injectedWaitErr
				}
				return nil
			}

			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			baseEnqueued := testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter)
			baseRetryFail := testutil.ToFloat64(v2.LockServiceDeferredUnlockRetryFailureCounter)
			basePending := testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge)

			// 1. Healthy inline unlock reports BoundedUnlockInlineReleased and does
			// not touch deferred unlock metrics.
			inlineTok, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			inlineTxn := []byte("status-inline")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, inlineTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			uCtx, uCancel := context.WithTimeout(ctx, 2*time.Second)
			st, err := inlineTok.UnlockWithStatus(uCtx, inlineTxn, timestamp.Timestamp{})
			uCancel()
			require.NoError(t, err)
			require.Equal(t, BoundedUnlockInlineReleased, st)
			require.Equal(t, "inline_released", st.String())
			require.Zero(t, origin.deferredUnlock.inflightCount())
			require.Zero(t, origin.deferredUnlock.pendingCount())
			require.Equal(t, baseEnqueued, testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter))
			require.Equal(t, baseRetryFail, testutil.ToFloat64(v2.LockServiceDeferredUnlockRetryFailureCounter))
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			// 2. Timed-out remote unlock reports BoundedUnlockDeferredQueued with nil
			// error, updates metrics cleanly, avoids drift on duplicate enqueue, and
			// returns pending gauge to baseline after sweeper drain.
			blocked.Store(true)
			timeoutTok, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			timeoutTxn := []byte("status-timeout")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, timeoutTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			tCtx, tCancel := context.WithTimeout(ctx, 50*time.Millisecond)
			st, err = timeoutTok.UnlockWithStatus(tCtx, timeoutTxn, timestamp.Timestamp{})
			tCancel()
			require.NoError(t, err)
			require.Equal(t, BoundedUnlockDeferredQueued, st)
			require.Equal(t, "deferred_queued", st.String())
			require.Equal(t, 1, origin.deferredUnlock.pendingCount())
			require.Equal(t, baseEnqueued+1, testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter))
			require.Equal(t, basePending+1, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			// Wait for at least one sweeper retry failure to be observed.
			require.Eventually(t, func() bool {
				return testutil.ToFloat64(v2.LockServiceDeferredUnlockRetryFailureCounter) > baseRetryFail
			}, 3*time.Second, 20*time.Millisecond)

			// Duplicate enqueue for the same txn must not drift pending gauge or
			// double-count enqueued total.
			queued, err := origin.enqueueDeferredUnlock(timeoutTxn, timestamp.Timestamp{}, nil)
			require.NoError(t, err)
			require.True(t, queued)
			require.Equal(t, 1, origin.deferredUnlock.pendingCount())
			require.Equal(t, baseEnqueued+1, testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter))
			require.Equal(t, basePending+1, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			blocked.Store(false)
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0
			}, 5*time.Second, 20*time.Millisecond)
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			// 3. Non-timeout inline error (ctx.Err() == nil) still hands off to the
			// deferred sweeper and reports BoundedUnlockDeferredQueued alongside the
			// inline error.
			errTok, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			errTxn := []byte("status-non-timeout-err")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, errTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			failWaitOnce.Store(true)
			st, err = errTok.UnlockWithStatus(ctx, errTxn, timestamp.Timestamp{})
			require.ErrorIs(t, err, injectedWaitErr)
			require.Equal(t, BoundedUnlockDeferredQueued, st)
			require.Equal(t, baseEnqueued+2, testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter))
			require.Eventually(t, func() bool {
				return origin.deferredUnlock.pendingCount() == 0
			}, 5*time.Second, 20*time.Millisecond)
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			// 4. Nil token and empty txnID report BoundedUnlockFailed without leaking
			// inflight tokens or drifting metrics.
			var nilTok *BoundedUnlockToken
			st, err = nilTok.UnlockWithStatus(ctx, []byte("x"), timestamp.Timestamp{})
			require.Error(t, err)
			require.Equal(t, BoundedUnlockFailed, st)
			require.Equal(t, "failed", st.String())

			emptyTok, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			st, err = emptyTok.UnlockWithStatus(ctx, nil, timestamp.Timestamp{})
			require.Error(t, err)
			require.Equal(t, BoundedUnlockFailed, st)
			require.Zero(t, origin.deferredUnlock.inflightCount())
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			// 5. Close clears pending deferred entries back to baseline gauge, and a
			// token unlocked after Close NEVER reports BoundedUnlockInlineReleased.
			closingTok, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			closingTxn := []byte("status-after-close")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, closingTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			blocked.Store(true)
			for i := range 2 {
				stuckTok, acquireErr := AcquireBoundedUnlock(ctx, origin)
				require.NoError(t, acquireErr)
				stuckTxn := []byte(fmt.Sprintf("status-close-stuck-%d", i))
				_, lockErr := origin.Lock(ctx, tableID, [][]byte{{1}}, stuckTxn, newTestRowSharedOptions())
				require.NoError(t, lockErr)
				sCtx, sCancel := context.WithTimeout(ctx, 50*time.Millisecond)
				stuckStatus, unlockErr := stuckTok.UnlockWithStatus(sCtx, stuckTxn, timestamp.Timestamp{})
				sCancel()
				require.NoError(t, unlockErr)
				require.Equal(t, BoundedUnlockDeferredQueued, stuckStatus)
			}
			require.Equal(t, 2, origin.deferredUnlock.pendingCount())
			require.Equal(t, basePending+2, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			require.NoError(t, origin.Close())
			require.Zero(t, origin.deferredUnlock.pendingCount())
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))

			st, err = closingTok.UnlockWithStatus(ctx, closingTxn, timestamp.Timestamp{})
			require.NoError(t, err)
			require.Equal(t, BoundedUnlockFailed, st)
			require.NotEqual(t, BoundedUnlockInlineReleased, st)
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			if cfg.ServiceID == "status-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, WithServerMessageFilter(func(req *pb.Request) bool {
					if blocked.Load() && (req.Method == pb.Method_Unlock || req.Method == pb.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		})
}

func TestBoundedUnlockFailedOnStopperRejectionNoGaugeDrift(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"stopper-owner", "stopper-origin"}, time.Hour,
		func(allocator *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const tableID = uint64(4207)
			bind := allocator.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, bind.Valid)

			baseEnqueued := testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter)
			basePending := testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge)

			tok, err := AcquireBoundedUnlock(ctx, origin)
			require.NoError(t, err)
			txnID := []byte("stopper-rejected-txn")
			_, err = origin.Lock(ctx, tableID, [][]byte{{1}}, txnID, newTestRowSharedOptions())
			require.NoError(t, err)

			// Stop only the stopper while lifecycle.closing remains false to deterministically
			// exercise the RunNamedTask failure rollback path.
			origin.stopper.Stop()

			canceledCtx, cancelNow := context.WithCancel(ctx)
			cancelNow()
			st, err := tok.UnlockWithStatus(canceledCtx, txnID, timestamp.Timestamp{})
			require.Error(t, err)
			require.Equal(t, BoundedUnlockFailed, st)
			require.Zero(t, origin.deferredUnlock.pendingCount())
			require.Zero(t, origin.deferredUnlock.inflightCount())
			require.False(t, origin.externalTxns.contains(txnID))
			require.Equal(t, baseEnqueued, testutil.ToFloat64(v2.LockServiceDeferredUnlockEnqueuedCounter))
			require.Equal(t, basePending, testutil.ToFloat64(v2.LockServiceDeferredUnlockPendingGauge))
		}, func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
		})
}
