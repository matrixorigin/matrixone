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

package client

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestBoundedTxnUnlockHealthyConcurrency(t *testing.T) {
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"bounded-healthy-origin", "bounded-healthy-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			const (
				tableID     = uint64(2510801)
				concurrency = 96
			)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			sender := newTestTxnSender()
			defer func() { require.NoError(t, sender.Close()) }()
			c := NewTxnClient(
				"",
				sender,
				WithTimestampWaiter(immediateTimestampWaiter{}),
				WithLockService(origin),
				WithMaxActiveTxn(256),
			).(*txnClient)
			c.Resume()
			defer func() { require.NoError(t, c.Close()) }()

			ready := make(chan struct{}, concurrency)
			release := make(chan struct{})
			errs := make(chan error, concurrency)

			var wg sync.WaitGroup
			wg.Add(concurrency)
			for i := range concurrency {
				lockRemote := i%2 == 0
				go func() {
					defer wg.Done()
					op, err := c.New(
						ctx,
						timestamp.Timestamp{},
						WithTxnMode(txn.TxnMode_Pessimistic),
						WithTxnIsolation(txn.TxnIsolation_RC),
						WithBoundedTxnUnlock(time.Second),
					)
					if err != nil {
						errs <- err
						return
					}
					op.AddWorkspace(&trackingWorkspace{readonly: true})
					if lockRemote {
						res, err := origin.Lock(ctx, tableID, [][]byte{{1}}, op.Txn().ID, lock.LockOptions{
							Granularity: lock.Granularity_Row,
							Mode:        lock.LockMode_Shared,
							Policy:      lock.WaitPolicy_Wait,
						})
						if err != nil {
							_ = op.Rollback(ctx)
							errs <- err
							return
						}
						if err := op.AddLockTable(res.LockedOn); err != nil {
							_ = op.Rollback(ctx)
							errs <- err
							return
						}
					}
					ready <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						_ = op.Rollback(ctx)
						errs <- ctx.Err()
						return
					}
					if err := op.Rollback(ctx); err != nil {
						errs <- err
					}
				}()
			}

			for range concurrency {
				select {
				case <-ready:
				case err := <-errs:
					t.Fatalf("healthy concurrent bounded-unlock txn failed: %v", err)
				case <-ctx.Done():
					t.Fatal("timed out waiting for healthy concurrent transactions")
				}
			}
			close(release)
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}

			exclusiveTxn := []byte("bounded-healthy-exclusive")
			_, err := owner.Lock(ctx, tableID, [][]byte{{1}}, exclusiveTxn, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				Policy:      lock.WaitPolicy_Wait,
			})
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
		},
		nil,
	)
}

func TestBoundedTxnUnlockDegradedWaitCancelAndRecover(t *testing.T) {
	var blocked atomic.Bool
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"bounded-degraded-origin", "bounded-degraded-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			const (
				tableID   = uint64(2510802)
				inflightN = 80 // > 64 internal transactions (bypassing maxActiveTxn) in flight at transition
			)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			sender := newTestTxnSender()
			defer func() { require.NoError(t, sender.Close()) }()
			c := NewTxnClient(
				"",
				sender,
				WithTimestampWaiter(immediateTimestampWaiter{}),
				WithLockService(origin),
				// Deliberately keep user maxActiveTxn tiny so internal transactions
				// (like CDC registration) exercise lockservice's own admission bound.
				WithMaxActiveTxn(4),
			).(*txnClient)
			c.Resume()
			defer func() { require.NoError(t, c.Close()) }()

			ops := make([]TxnOperator, inflightN)
			for i := range inflightN {
				op, err := c.New(
					ctx,
					timestamp.Timestamp{},
					WithTxnMode(txn.TxnMode_Pessimistic),
					WithTxnIsolation(txn.TxnIsolation_RC),
					WithBoundedTxnUnlock(40*time.Millisecond),
				)
				require.NoError(t, err)
				op.AddWorkspace(&trackingWorkspace{readonly: true})
				res, err := origin.Lock(ctx, tableID, [][]byte{{1}}, op.Txn().ID, lock.LockOptions{
					Granularity: lock.Granularity_Row,
					Mode:        lock.LockMode_Shared,
					Policy:      lock.WaitPolicy_Wait,
				})
				require.NoError(t, err)
				require.NoError(t, op.AddLockTable(res.LockedOn))
				ops[i] = op
			}

			blocked.Store(true)
			var wg sync.WaitGroup
			wg.Add(inflightN)
			for _, op := range ops {
				go func() {
					defer wg.Done()
					require.NoError(t, op.Rollback(ctx))
				}()
			}
			wg.Wait()

			// With deferred cleanup full, a new bounded-unlock transaction must wait
			// cancellably rather than immediately rejecting with ErrAllCNServersBusy.
			cancelCtx, cancelNew := context.WithCancel(ctx)
			canceledErr := make(chan error, 1)
			go func() {
				_, err := c.New(
					cancelCtx,
					timestamp.Timestamp{},
					WithTxnMode(txn.TxnMode_Pessimistic),
					WithTxnIsolation(txn.TxnIsolation_RC),
					WithBoundedTxnUnlock(time.Second),
				)
				canceledErr <- err
			}()
			select {
			case err := <-canceledErr:
				require.False(t, moerr.IsMoErrCode(err, moerr.ErrAllCNServersBusy), "unexpected immediate rejection: %v", err)
				t.Fatalf("new bounded-unlock txn returned before cancel: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			cancelNew()
			select {
			case err := <-canceledErr:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(2 * time.Second):
				t.Fatal("canceled bounded-unlock admission did not return promptly")
			}

			// A waiting transaction must resume automatically once remote unlock recovers.
			recovered := make(chan TxnOperator, 1)
			recoverErr := make(chan error, 1)
			go func() {
				op, err := c.New(
					ctx,
					timestamp.Timestamp{},
					WithTxnMode(txn.TxnMode_Pessimistic),
					WithTxnIsolation(txn.TxnIsolation_RC),
					WithBoundedTxnUnlock(time.Second),
				)
				if err != nil {
					recoverErr <- err
					return
				}
				recovered <- op
			}()
			select {
			case err := <-recoverErr:
				t.Fatalf("waiting txn failed while remote unlock was blocked: %v", err)
			case op := <-recovered:
				_ = op.Rollback(ctx)
				t.Fatal("waiting txn admitted while deferred cleanup backlog was still full")
			case <-time.After(100 * time.Millisecond):
			}

			blocked.Store(false)
			var op TxnOperator
			select {
			case err := <-recoverErr:
				t.Fatalf("waiting txn failed after recovery: %v", err)
			case op = <-recovered:
			case <-time.After(10 * time.Second):
				t.Fatal("waiting txn did not unblock after remote unlock recovered")
			}
			op.AddWorkspace(&trackingWorkspace{readonly: true})
			require.NoError(t, op.Rollback(ctx))

			exclusiveTxn := []byte("bounded-degraded-exclusive")
			require.Eventually(t, func() bool {
				lockCtx, stop := context.WithTimeout(ctx, 200*time.Millisecond)
				defer stop()
				_, err := owner.Lock(lockCtx, tableID, [][]byte{{1}}, exclusiveTxn, lock.LockOptions{
					Granularity: lock.Granularity_Row,
					Mode:        lock.LockMode_Exclusive,
					Policy:      lock.WaitPolicy_FastFail,
					NoWait:      true,
				})
				if err != nil {
					return false
				}
				require.NoError(t, owner.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
				return true
			}, 10*time.Second, 50*time.Millisecond)
		},
		func(cfg *lockservice.Config) {
			if cfg.ServiceID == "bounded-degraded-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, lockservice.WithServerMessageFilter(func(req *lock.Request) bool {
					if blocked.Load() && (req.Method == lock.Method_Unlock || req.Method == lock.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		},
	)
}

func TestBoundedTxnUnlockStatusCommitRollbackAndReset(t *testing.T) {
	var blocked atomic.Bool
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"bounded-status-origin", "bounded-status-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			const tableID = uint64(2510803)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			sender := newTestTxnSender()
			defer func() { require.NoError(t, sender.Close()) }()
			c := NewTxnClient(
				"",
				sender,
				WithTimestampWaiter(immediateTimestampWaiter{}),
				WithLockService(origin),
				WithMaxActiveTxn(64),
			).(*txnClient)
			c.Resume()
			defer func() { require.NoError(t, c.Close()) }()

			lockRemote := func(op TxnOperator) {
				op.AddWorkspace(&trackingWorkspace{readonly: true})
				res, err := origin.Lock(ctx, tableID, [][]byte{{1}}, op.Txn().ID, lock.LockOptions{
					Granularity: lock.Granularity_Row,
					Mode:        lock.LockMode_Shared,
					Policy:      lock.WaitPolicy_Wait,
				})
				require.NoError(t, err)
				require.NoError(t, op.AddLockTable(res.LockedOn))
			}

			// 1. Ordinary (non-bounded) transaction stays BoundedUnlockNone.
			plainOp, err := c.New(
				ctx,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
			)
			require.NoError(t, err)
			lockRemote(plainOp)
			require.Equal(t, lockservice.BoundedUnlockNone, LastBoundedUnlockStatus(plainOp))
			require.NoError(t, plainOp.Rollback(ctx))
			require.Equal(t, lockservice.BoundedUnlockNone, LastBoundedUnlockStatus(plainOp))

			// 2. Healthy Commit records BoundedUnlockInlineReleased.
			commitOp, err := c.New(
				ctx,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
				WithBoundedTxnUnlock(time.Second),
			)
			require.NoError(t, err)
			lockRemote(commitOp)
			require.Equal(t, lockservice.BoundedUnlockNone, LastBoundedUnlockStatus(commitOp))
			require.NoError(t, commitOp.Commit(ctx))
			require.Equal(t, lockservice.BoundedUnlockInlineReleased, LastBoundedUnlockStatus(commitOp))

			// 3. Healthy Rollback records BoundedUnlockInlineReleased and RestartTxn
			// resets status back to BoundedUnlockNone.
			rbOp, err := c.New(
				ctx,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
				WithBoundedTxnUnlock(time.Second),
			)
			require.NoError(t, err)
			lockRemote(rbOp)
			require.NoError(t, rbOp.Rollback(ctx))
			require.Equal(t, lockservice.BoundedUnlockInlineReleased, LastBoundedUnlockStatus(rbOp))

			restartedOp, err := c.RestartTxn(
				ctx,
				rbOp,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
			)
			require.NoError(t, err)
			require.Equal(t, lockservice.BoundedUnlockNone, LastBoundedUnlockStatus(restartedOp))
			lockRemote(restartedOp)
			require.NoError(t, restartedOp.Rollback(ctx))
			require.Equal(t, lockservice.BoundedUnlockNone, LastBoundedUnlockStatus(restartedOp))

			// 4. Unreachable remote unlock timeout records BoundedUnlockDeferredQueued
			// on both Rollback and Commit.
			blocked.Store(true)
			defer blocked.Store(false)

			degradedRbOp, err := c.New(
				ctx,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
				WithBoundedTxnUnlock(40*time.Millisecond),
			)
			require.NoError(t, err)
			lockRemote(degradedRbOp)
			require.NoError(t, degradedRbOp.Rollback(ctx))
			require.Equal(t, lockservice.BoundedUnlockDeferredQueued, LastBoundedUnlockStatus(degradedRbOp))

			degradedCommitOp, err := c.New(
				ctx,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
				WithBoundedTxnUnlock(40*time.Millisecond),
			)
			require.NoError(t, err)
			lockRemote(degradedCommitOp)
			require.NoError(t, degradedCommitOp.Commit(ctx))
			require.Equal(t, lockservice.BoundedUnlockDeferredQueued, LastBoundedUnlockStatus(degradedCommitOp))

			// 5. Closing lockservice before Rollback records BoundedUnlockFailed
			// (never InlineReleased) and seals operator reuse.
			closingOp, err := c.New(
				ctx,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
				WithBoundedTxnUnlock(time.Second),
			)
			require.NoError(t, err)
			lockRemote(closingOp)
			require.NoError(t, origin.Close())
			require.NoError(t, closingOp.Rollback(ctx))
			require.Equal(t, lockservice.BoundedUnlockFailed, LastBoundedUnlockStatus(closingOp))
			_, restartErr := c.RestartTxn(
				ctx,
				closingOp,
				timestamp.Timestamp{},
				WithTxnMode(txn.TxnMode_Pessimistic),
				WithTxnIsolation(txn.TxnIsolation_RC),
			)
			require.Error(t, restartErr)
		},
		func(cfg *lockservice.Config) {
			if cfg.ServiceID == "bounded-status-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, lockservice.WithServerMessageFilter(func(req *lock.Request) bool {
					if blocked.Load() && (req.Method == lock.Method_Unlock || req.Method == lock.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		},
	)
}
