// Copyright 2023 Matrix Origin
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

package lockservice

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

// unlockAfterApplyErrorTable simulates an owner that applies an Unlock before
// the source CN loses the response.
type unlockAfterApplyErrorTable struct {
	lockTable
	err error
}

// unlockBeforeApplyErrorTable simulates a request that fails before the owner
// receives it.
type unlockBeforeApplyErrorTable struct {
	lockTable
	err error
}

type recordingUnlockTable struct {
	lockTable
	mutations []pb.ExtraMutation
}

type blockingProxyLockTable struct {
	lockTable
	bind    pb.LockTable
	started chan struct{}
	release chan struct{}
	err     error
}

func (t *blockingProxyLockTable) lock(
	ctx context.Context,
	_ *activeTxn,
	_ [][]byte,
	_ LockOptions,
	cb func(pb.Result, error),
) {
	select {
	case t.started <- struct{}{}:
	default:
	}
	select {
	case <-t.release:
		cb(pb.Result{SharedRow: t.err == nil}, t.err)
	case <-ctx.Done():
		cb(pb.Result{}, ctx.Err())
	}
}

func (t *blockingProxyLockTable) getBind() pb.LockTable {
	return t.bind
}

func (t *blockingProxyLockTable) unlock(*activeTxn, *cowSlice, timestamp.Timestamp, ...pb.ExtraMutation) {
}

func (t *blockingProxyLockTable) close(closeReason) {}

func (t *recordingUnlockTable) unlockWithContext(
	ctx context.Context,
	txn *activeTxn,
	locks *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation,
) error {
	t.mutations = append(t.mutations, mutations...)
	if unlocker, ok := t.lockTable.(contextUnlocker); ok {
		return unlocker.unlockWithContext(ctx, txn, locks, commitTS, mutations...)
	}
	t.lockTable.unlock(txn, locks, commitTS, mutations...)
	return nil
}

func (t *unlockAfterApplyErrorTable) unlockWithContext(
	ctx context.Context,
	txn *activeTxn,
	locks *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation,
) error {
	if unlocker, ok := t.lockTable.(contextUnlocker); ok {
		if err := unlocker.unlockWithContext(ctx, txn, locks, commitTS, mutations...); err != nil {
			return err
		}
	} else {
		t.lockTable.unlock(txn, locks, commitTS, mutations...)
	}
	return t.err
}

func (t *unlockBeforeApplyErrorTable) unlockWithContext(
	_ context.Context,
	_ *activeTxn,
	_ *cowSlice,
	_ timestamp.Timestamp,
	_ ...pb.ExtraMutation,
) error {
	return t.err
}

// withProxyTestTxnIter replaces the frontend transaction iterator for a synthetic
// client. The holder snapshots live transaction IDs under its shard locks, so
// RPCs can enumerate them while test goroutines acquire and release locks.
func withProxyTestTxnIter(serviceID string) Option {
	return func(s *service) {
		if s.cfg.ServiceID == serviceID {
			s.cfg.TxnIterFunc = func(visit func([]byte) bool) {
				for _, id := range s.activeTxnHolder.getAllTxnID() {
					if !visit(id) {
						return
					}
				}
			}
		}
	}
}

func TestSharedLockLeaderExit(t *testing.T) {
	reuse.RunReuseTests(func() {
		for _, tc := range []struct {
			name    string
			want    error
			sendErr error
		}{
			{"canceled at entry", context.Canceled, nil},
			{"caller deadline", context.DeadlineExceeded, nil},
			{"lock deadline", ErrLockTimeout, nil},
			{"closing", ErrTxnNotFound, nil},
			{"canceled after admission expiry", context.Canceled, moerr.NewRemoteLockAdmissionExpired(t.Context())},
			{"delivery unknown", context.Canceled, context.Canceled},
		} {
			t.Run(tc.name, func(t *testing.T) {
				logger := getLogger("")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				leader := newActiveTxnLocked([]byte("leader"), "leader", newFixedSlicePool(4), "")
				defer reuse.Free(leader, nil)
				defer leader.Unlock()
				batch := &sharedOps{}
				batch.add("local", leader, false, logger)
				same := batch.add("local", leader, false, logger)
				defer same.close("test", logger)
				other := batch.add("local", &activeTxn{txnID: []byte("other")}, false, logger)
				defer other.close("test", logger)
				opts := LockOptions{LockOptions: newTestRowSharedOptions(), shared: batch}
				sends := 0
				client := &forwardTestClient{send: func(context.Context, *pb.Request) (*pb.Response, error) {
					sends++
					cancel()
					return nil, tc.sendErr
				}}
				bind := pb.LockTable{ServiceID: "remote", Valid: true}
				remote := newRemoteLockTable("local", time.Second, bind, client, nil, logger)
				leader.lockTableBindTouched(remote.bind, remote)
				switch tc.want {
				case context.Canceled:
					if tc.sendErr == nil {
						cancel()
					}
				case context.DeadlineExceeded:
					var stop context.CancelFunc
					ctx, stop = context.WithDeadline(ctx, time.Now().Add(-time.Second))
					defer stop()
				case ErrLockTimeout:
					opts.LockWaitDeadline = time.Now().Add(-time.Second).UnixNano()
				case ErrTxnNotFound:
					leader.closing.Store(true)
				}
				remote.lock(ctx, leader, [][]byte{{1}}, opts, func(r pb.Result, err error) {
					require.ErrorIs(t, err, tc.want)
					batch.done(r, err, logger)
				})
				require.ErrorIs(t, same.wait(t.Context(), logger).err, tc.want)
				err := other.wait(t.Context(), logger).err
				cutoff, cleanup := leader.remoteCutoffs[remote]
				if tc.sendErr == context.Canceled {
					require.ErrorIs(t, err, errProxyRetryAtOwner)
					require.Positive(t, cutoff, "delivery is uncertain")
				} else {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
					require.Zero(t, cutoff)
				}
				if tc.sendErr == nil {
					require.Zero(t, sends)
					require.Empty(t, leader.lockHolders[bind.Group].tableBindIntents)
				} else {
					require.Equal(t, 1, sends)
				}
				require.Equal(t, tc.sendErr != nil, cleanup)
			})
		}
	})
}

func TestProxySharedLockFollowers(t *testing.T) {
	remoteErr := errors.New("remote lock failed")
	fence := moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	reuse.RunReuseTests(func() {
		for _, tc := range []struct {
			name                   string
			leaderErr, followerErr error
		}{
			{"grant", nil, nil},
			{"remote error", remoteErr, remoteErr},
			{"leader fenced", fence, ErrLockTableBindChanged},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bind := pb.LockTable{Table: 1, ServiceID: "remote", Valid: true, Version: 1}
				remote := &blockingProxyLockTable{
					bind: bind, started: make(chan struct{}, 1), release: make(chan struct{}), err: tc.leaderErr,
				}
				proxy := newLockTableProxy("local", remote, getLogger("")).(*localLockTableProxy)
				rows := [][]byte{[]byte("row")}
				ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
				var wg sync.WaitGroup
				followerDone := make(chan struct{})
				start := func(ctx context.Context, id string, budget time.Duration) (*activeTxn, <-chan error) {
					txn := newActiveTxn([]byte(id), id, newFixedSlicePool(4), "")
					t.Cleanup(func() { reuse.Free(txn, nil) })
					done := make(chan error, 1)
					wg.Go(func() {
						opts := LockOptions{LockOptions: newTestRowSharedOptions()}
						if budget > 0 {
							opts.LockWaitDeadline = time.Now().Add(budget).UnixNano()
						}
						txn.Lock()
						txn.lockTableBindTouched(bind, proxy)
						var result error
						calls := 0
						proxy.lock(ctx, txn, rows, opts, func(_ pb.Result, err error) {
							// A forwarded leader can block during its success recheck.
							// Followers must be able to finish while it is blocked.
							if id == "survivor" {
								close(followerDone)
							}
							if id == "leader" && err == nil {
								select {
								case <-followerDone:
								case <-ctx.Done():
									t.Error("leader callback blocked the follower")
								}
							}
							calls++
							result = err
						})
						txn.Unlock()
						if calls != 1 {
							t.Errorf("%s received %d callbacks", id, calls)
						}
						done <- result
					})
					return txn, done
				}
				defer wg.Wait()
				defer stop()
				first, leader := start(ctx, "leader", 0)
				select {
				case <-remote.started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				live, survivor := start(ctx, "survivor", 0)
				cancelCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				canceled, done := start(cancelCtx, "canceled", 0)
				require.Eventually(t, func() bool {
					proxy.mu.Lock()
					defer proxy.mu.Unlock()
					ops := proxy.mu.holders["row"]
					return ops != nil && len(ops.txns) == 3
				}, time.Second, time.Millisecond)

				// Both timeouts and explicit cancellation must leave the same
				// shared RPC available to the surviving follower.
				short, expired := start(ctx, "short", 20*time.Millisecond)
				require.ErrorIs(t, <-expired, ErrLockTimeout)
				callerCtx, end := context.WithTimeout(ctx, 20*time.Millisecond)
				defer end()
				caller, early := start(callerCtx, "caller", time.Second)
				require.ErrorIs(t, <-early, context.DeadlineExceeded)
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
				// Cancellation can also win before the proxy registers a waiter.
				preCanceled, skipped := start(cancelCtx, "pre-canceled", 0)
				require.ErrorIs(t, <-skipped, context.Canceled)
				proxy.mu.Lock()
				ops := proxy.mu.holders["row"]
				intact := ops != nil && len(ops.txns) == 2 && ops.txns[0] == first && ops.txns[1] == live
				proxy.mu.Unlock()
				require.True(t, intact, "only the leader and surviving follower may receive the grant")
				close(remote.release)
				require.ErrorIs(t, <-leader, tc.leaderErr)
				followerErr := <-survivor
				require.ErrorIs(t, followerErr, tc.followerErr)
				require.False(t, moerr.IsLockTableBindChangedForFencedTxn(followerErr))
				for _, txn := range []*activeTxn{short, caller, canceled, preCanceled} {
					require.Zero(t, txn.remoteInFlight)
					require.Empty(t, txn.proxyWaits)
					require.Empty(t, txn.lockHolders[bind.Group].tableBindIntents)
					require.Empty(t, txn.lockHolders[bind.Group].tableBinds)
				}
			})
		}
	})
}

func TestProxySharedLock(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			s1 := s[0]
			s2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*1000000)
			defer cancel()

			option := newTestRowSharedOptions()
			rows := newTestRows(1)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			txn3 := newTestTxnID(3)
			txn4 := newTestTxnID(4)
			// txn5 := newTestTxnID(5)

			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, rows, txn1, option)
			require.NoError(t, err, err)
			require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

			v := s1.tableGroups.get(0, tableID)
			lt := v.(*localLockTable)

			// s2 will enable shared remote proxy
			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, rows, txn2, option)
			require.NoError(t, err)
			checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
			v = s2.tableGroups.get(0, tableID)
			ltp := v.(*localLockTableProxy)
			require.Equal(t, ltp.mu.currentHolder[string(rows[0])], txn2)
			require.Equal(t, 1, len(ltp.mu.holders[string(rows[0])].txns))
			require.Equal(t, ltp.mu.holders[string(rows[0])].txns[0].txnID, txn2)
			require.True(t, ltp.mu.holders[string(rows[0])].waiters[0] == nil)

			_, err = s2.Lock(ctx, tableID, rows, txn3, option)
			require.NoError(t, err)
			checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
			require.Equal(t, ltp.mu.currentHolder[string(rows[0])], txn2)
			require.Equal(t, 2, len(ltp.mu.holders[string(rows[0])].txns))
			require.Equal(t, ltp.mu.holders[string(rows[0])].txns[1].txnID, txn3)
			require.True(t, ltp.mu.holders[string(rows[0])].waiters[1] == nil)

			_, err = s2.Lock(ctx, tableID, rows, txn4, option)
			require.NoError(t, err)
			checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
			require.Equal(t, ltp.mu.currentHolder[string(rows[0])], txn2)
			require.Equal(t, 3, len(ltp.mu.holders[string(rows[0])].txns))
			require.Equal(t, ltp.mu.holders[string(rows[0])].txns[2].txnID, txn4)
			require.True(t, ltp.mu.holders[string(rows[0])].waiters[2] == nil)

			// require.NoError(t, s2.Unlock(ctx, txn2, timestamp.Timestamp{}))
			// checkLock(t, lt, rows[0], [][]byte{txn4}, nil, nil)
			// require.Equal(t, ltp.mu.currentHolder[string(rows[0])], txn4)

			// require.NoError(t, s2.Unlock(ctx, txn4, timestamp.Timestamp{}))
			// checkLock(t, lt, rows[0], [][]byte{txn3}, nil, nil)
			// require.Equal(t, ltp.mu.currentHolder[string(rows[0])], txn3)

			// require.NoError(t, s2.Unlock(ctx, txn3, timestamp.Timestamp{}))
			// checkLock(t, lt, rows[0], [][]byte{}, nil, nil)
			// require.Empty(t, ltp.mu.currentHolder)

			// _, err = s1.Lock(ctx, tableID, rows, txn5, newTestRowExclusiveOptions())
			// require.NoError(t, err, err)
			// require.NoError(t, s1.Unlock(ctx, txn5, timestamp.Timestamp{}))
		},
	)
}

func TestProxySharedUnlock(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			s1 := s[0]
			s2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*1000000)
			defer cancel()

			option := newTestRowSharedOptions()
			rows := newTestRows(1)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			txn3 := newTestTxnID(3)
			txn4 := newTestTxnID(3)

			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, rows, txn1, option)
			require.NoError(t, err, err)
			require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

			v := s1.tableGroups.get(0, tableID)
			lt := v.(*localLockTable)

			// s2 will enable shared remote proxy
			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, rows, txn2, option)
			require.NoError(t, err)

			_, err = s2.Lock(ctx, tableID, rows, txn3, option)
			require.NoError(t, err)
			require.NoError(t, s2.Unlock(ctx, txn3, timestamp.Timestamp{}))

			require.NoError(t, s2.Unlock(ctx, txn2, timestamp.Timestamp{}))
			checkLock(t, lt, rows[0], [][]byte{}, nil, nil)

			_, err = s1.Lock(ctx, tableID, rows, txn4, newTestRowExclusiveOptions())
			require.NoError(t, err, err)
			require.NoError(t, s1.Unlock(ctx, txn4, timestamp.Timestamp{}))
		},
	)
}

func TestUnknownCommitYieldsWithoutChangingProxyHolder(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			seedTxn := []byte("seed")
			timedOutTxn := []byte("timed-out")
			survivorTxn := []byte("survivor")
			s1 := services[0]
			s2 := services[1]

			// Make s1 the table owner, then consolidate two shared holders on
			// s2 behind one remote holder.
			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, [][]byte{row}, seedTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, timedOutTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, survivorTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			proxy := s2.tableGroups.get(0, tableID).(*localLockTableProxy)
			timedOut := s2.activeTxnHolder.getActiveTxn(timedOutTxn, false, "")
			survivor := s2.activeTxnHolder.getActiveTxn(survivorTxn, false, "")
			require.NotNil(t, timedOut)
			require.NotNil(t, survivor)
			s2.unknownCommitResolver.mu.Lock()
			s2.unknownCommitResolver.mu.pending[string(timedOutTxn)] = unknownCommitTxn{
				id: timedOutTxn,
			}
			s2.unknownCommitResolver.mu.Unlock()

			// The resolver must yield while the source transaction is busy,
			// preserving the proxy and owner holder for its next attempt.
			timedOut.Lock()
			releaseTxn := sync.OnceFunc(timedOut.Unlock)
			defer releaseTxn()
			unlocked := make(chan error, 1)
			go func() {
				unlocked <- s2.unlockUnknownCommit(ctx, timedOutTxn, timestamp.Timestamp{})
			}()
			select {
			case err := <-unlocked:
				require.ErrorIs(t, err, ErrLockTimeout)
			case <-ctx.Done():
				t.Fatal("unknown-commit cleanup waited for the source transaction mutex")
			}
			releaseTxn()

			// The failed handoff cannot publish survivor as the remote holder.
			// Keeping the old source txn active makes CheckActiveTxn report it as
			// live even after the frontend transaction is gone.
			proxy.mu.RLock()
			shared := proxy.mu.holders[string(row)]
			require.NotNil(t, shared)
			require.Len(t, shared.txns, 2)
			require.Same(t, timedOut, shared.txns[0])
			require.Same(t, survivor, shared.txns[1])
			require.Equal(t, timedOutTxn, proxy.mu.currentHolder[string(row)])
			proxy.mu.RUnlock()

			holder, ok, err := s1.tableGroups.get(0, tableID).getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, timedOutTxn, holder.TxnID)

			// Exercise the owner-side orphan path. The unknown-commit resolver
			// still owns the source holder, so the owner must not use
			// CannotCommit to release it before ReplaceTo has been acknowledged.
			owner := s1.tableGroups.get(0, tableID).(*localLockTable)
			s1.activeTxnHolder.keepRemoteLockBindActive(s2.serviceID, owner.bind)
			s1.events.checkOrphan(checkOrphan{
				wait: waitTooLong,
				key:  row,
				lt:   owner,
				txn:  pb.WaitTxn{TxnID: []byte("owner-waiter"), CreatedOn: s1.serviceID},
			})

			holder, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, timedOutTxn, holder.TxnID)
		},
	)
}

func TestProxyUnlockRetryIgnoresNewOwnerAfterLostLastHolderResponse(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			seedTxn := []byte("seed")
			timedOutTxn := []byte("timed-out")
			newOwnerTxn := []byte("new-owner")
			s1 := services[0]
			s2 := services[1]

			// Make s1 the table owner, then acquire one shared proxy holder on s2.
			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, [][]byte{row}, seedTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, timedOutTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			proxy := s2.tableGroups.get(0, tableID).(*localLockTableProxy)
			owner := s1.tableGroups.get(0, tableID).(*localLockTable)
			// Join the keeper before replacing the published proxy's remote.
			require.NoError(t, s2.remote.keeper.Close())
			remote := proxy.remote
			proxy.remote = &unlockAfterApplyErrorTable{
				lockTable: remote,
				err:       errors.New("unlock response lost"),
			}

			// The owner executes the first Unlock, but the source does not receive
			// the response and therefore retains the old proxy holder for retry.
			err = s2.unlockUnknownCommit(ctx, timedOutTxn, timestamp.Timestamp{})
			require.EqualError(t, err, "unlock response lost")

			holder, ok, err := owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.False(t, ok)
			require.Empty(t, holder.TxnID)

			// A different owner-local transaction may acquire the row before the
			// source retries its already-applied Unlock.
			_, err = s1.Lock(ctx, tableID, [][]byte{row}, newOwnerTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)

			proxy.remote = remote
			require.NoError(t, s2.unlockUnknownCommit(ctx, timedOutTxn, timestamp.Timestamp{}))

			holder, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, newOwnerTxn, holder.TxnID)
			require.NoError(t, s1.Unlock(ctx, newOwnerTxn, timestamp.Timestamp{}))
		},
	)
}

func TestProxyLostLastHolderResponseRoutesLateSharerThroughOwner(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			seedTxn := []byte("seed")
			unknownTxn := []byte("unknown")
			exclusiveTxn := []byte("exclusive")
			lateSharerTxn := []byte("late-sharer")
			s1 := services[0]
			s2 := services[1]

			// Make s1 the owner and leave one proxied shared holder on s2.
			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, [][]byte{row}, seedTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, unknownTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			proxy := s2.tableGroups.get(0, tableID).(*localLockTableProxy)
			owner := s1.tableGroups.get(0, tableID).(*localLockTable)
			// Join the keeper before replacing the published proxy's remote.
			require.NoError(t, s2.remote.keeper.Close())
			remote := proxy.remote
			proxy.remote = &unlockAfterApplyErrorTable{
				lockTable: remote,
				err:       errors.New("unlock response lost"),
			}

			// The owner removes the last shared holder, but s2 cannot observe the
			// acknowledgement and retains it for an idempotent retry.
			err = s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{})
			require.EqualError(t, err, "unlock response lost")
			_, ok, err := owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.False(t, ok)
			proxy.mu.RLock()
			pendingValue, pendingUnlock := proxy.mu.pendingRemoteHolders[string(row)]
			proxy.mu.RUnlock()
			require.True(t, pendingUnlock)
			require.Nil(t, pendingValue)

			// An owner-local exclusive can acquire before the proxy retries.
			_, err = s1.Lock(ctx, tableID, [][]byte{row}, exclusiveTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)

			// A late proxy sharer must reach the owner and wait behind that
			// exclusive instead of using the stale local shared holder.
			proxy.remote = remote
			lateSharerDone := make(chan error, 1)
			go func() {
				_, err := s2.Lock(ctx, tableID, [][]byte{row}, lateSharerTxn, newTestRowSharedOptions())
				lateSharerDone <- err
			}()
			waitWaiters(t, s1, tableID, row, 1)

			// Converging the stale last-holder removal must preserve both the
			// exclusive holder and its queued late sharer.
			require.NoError(t, s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{}))
			holder, ok, err := owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, exclusiveTxn, holder.TxnID)
			proxy.mu.RLock()
			_, pendingUnlock = proxy.mu.pendingRemoteHolders[string(row)]
			proxy.mu.RUnlock()
			require.False(t, pendingUnlock)

			require.NoError(t, s1.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
			select {
			case err := <-lateSharerDone:
				require.NoError(t, err)
			case <-ctx.Done():
				require.NoError(t, ctx.Err())
			}
			holder, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, lateSharerTxn, holder.TxnID)

			// A new cached representative must not turn the late sharer's
			// direct grant into a skipped unlock on re-entry.
			rep := []byte("new-representative")
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, rep, newTestRowSharedOptions())
			require.NoError(t, err)
			defer func() { require.NoError(t, s2.Unlock(ctx, rep, timestamp.Timestamp{})) }()
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, lateSharerTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s2.Unlock(ctx, lateSharerTxn, timestamp.Timestamp{}))
			checkLock(t, owner, row, [][]byte{rep}, nil, nil)
			require.NoError(t, s2.Unlock(ctx, rep, timestamp.Timestamp{}))
			write := newTestRowExclusiveOptions()
			write.Policy = pb.WaitPolicy_FastFail
			_, err = s1.Lock(ctx, tableID, [][]byte{row}, exclusiveTxn, write)
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
		},
		withProxyTestTxnIter("s2"),
	)
}

func TestProxySurvivorUnlockReleasesLostHandoffHolder(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			seedTxn := []byte("seed")
			unknownTxn := []byte("unknown")
			survivorTxn := []byte("survivor")
			s1 := services[0]
			s2 := services[1]

			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, [][]byte{row}, seedTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, unknownTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, survivorTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			proxy := s2.tableGroups.get(0, tableID).(*localLockTableProxy)
			owner := s1.tableGroups.get(0, tableID).(*localLockTable)
			// Join the keeper before replacing the published proxy's remote.
			require.NoError(t, s2.remote.keeper.Close())
			remote := proxy.remote
			proxy.remote = &unlockAfterApplyErrorTable{
				lockTable: remote,
				err:       errors.New("unlock response lost"),
			}

			// The owner applies unknown -> survivor, but s2 loses the response
			// and therefore still records unknown as its current remote holder.
			err = s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{})
			require.EqualError(t, err, "unlock response lost")
			holder, ok, err := owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, survivorTxn, holder.TxnID)
			proxy.mu.RLock()
			require.Equal(t, unknownTxn, proxy.mu.currentHolder[string(row)])
			require.Equal(t, survivorTxn, proxy.mu.pendingRemoteHolders[string(row)])
			proxy.mu.RUnlock()
			require.True(t, s1.activeTxnHolder.hasActiveTxn(survivorTxn))

			recordingRemote := &recordingUnlockTable{lockTable: remote}
			proxy.remote = recordingRemote
			// A normal survivor Unlock must not be skipped merely because the
			// proxy has not acknowledged the previous handoff. It conditionally
			// transfers the owner back to unknown, allowing the resolver retry to
			// release it instead of leaving survivor at the remote owner.
			require.NoError(t, s2.Unlock(ctx, survivorTxn, timestamp.Timestamp{}))
			require.Len(t, recordingRemote.mutations, 1)
			require.Equal(t, row, recordingRemote.mutations[0].Key)
			require.Equal(t, unknownTxn, recordingRemote.mutations[0].ReplaceTo)
			require.False(t, s1.activeTxnHolder.hasActiveTxn(survivorTxn))
			holder, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, unknownTxn, holder.TxnID)

			require.NoError(t, s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{}))
			_, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.False(t, ok)
		},
	)
}

func TestProxySurvivorUnlockHandlesUnappliedHandoff(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			seedTxn := []byte("seed")
			unknownTxn := []byte("unknown")
			survivorTxn := []byte("survivor")
			s1 := services[0]
			s2 := services[1]

			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, [][]byte{row}, seedTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, unknownTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, survivorTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			proxy := s2.tableGroups.get(0, tableID).(*localLockTableProxy)
			owner := s1.tableGroups.get(0, tableID).(*localLockTable)
			// Join the keeper before replacing the published proxy's remote.
			require.NoError(t, s2.remote.keeper.Close())
			remote := proxy.remote
			proxy.remote = &unlockBeforeApplyErrorTable{
				lockTable: remote,
				err:       errors.New("unlock request lost"),
			}

			err = s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{})
			require.EqualError(t, err, "unlock request lost")
			holder, ok, err := owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, unknownTxn, holder.TxnID)

			proxy.remote = remote
			require.NoError(t, s2.Unlock(ctx, survivorTxn, timestamp.Timestamp{}))
			holder, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, unknownTxn, holder.TxnID)

			require.NoError(t, s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{}))
			_, ok, err = owner.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.False(t, ok)
		},
	)
}

func TestProxyRetryPreservesAppliedHandoffRepresentative(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			seedTxn := []byte("seed")
			unknownTxn := []byte("unknown")
			firstReplacementTxn := []byte("first-replacement")
			lateSharerTxn := []byte("late-sharer")
			exclusiveTxn := []byte("exclusive")
			s1 := services[0]
			s2 := services[1]

			s1.cfg.EnableRemoteLocalProxy = true
			_, err := s1.Lock(ctx, tableID, [][]byte{row}, seedTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			s2.cfg.EnableRemoteLocalProxy = true
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, unknownTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, firstReplacementTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			proxy := s2.tableGroups.get(0, tableID).(*localLockTableProxy)
			owner := s1.tableGroups.get(0, tableID).(*localLockTable)
			// Join the keeper before replacing the published proxy's remote.
			require.NoError(t, s2.remote.keeper.Close())
			remote := proxy.remote
			proxy.remote = &unlockAfterApplyErrorTable{
				lockTable: remote,
				err:       errors.New("handoff response lost"),
			}

			// The owner has already moved unknown -> firstReplacement, but the
			// proxy still records unknown and must retry that same representative.
			err = s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{})
			require.EqualError(t, err, "handoff response lost")

			// A later reader acquires its own owner grant while the original
			// handoff remains uncertain. The retry must keep its fixed target.
			proxy.remote = remote
			_, err = s2.Lock(ctx, tableID, [][]byte{row}, lateSharerTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			require.NoError(t, s2.unlockUnknownCommit(ctx, unknownTxn, timestamp.Timestamp{}))

			checkLock(t, owner, row, [][]byte{firstReplacementTxn, lateSharerTxn}, nil, nil)
			require.NoError(t, owner.getLock(ctx, row, pb.WaitTxn{}, func(lock Lock) {
				require.True(t, lock.isShared())
				require.Equal(t, 2, lock.holders.size())
			}))
			requireOwnerLedgerRows(t, s1, tableID, firstReplacementTxn, [][]byte{row})
			requireOwnerLedgerRows(t, s1, tableID, lateSharerTxn, [][]byte{row})
			func() {
				proxy.mu.RLock()
				defer proxy.mu.RUnlock()
				require.Equal(t, firstReplacementTxn, proxy.mu.currentHolder[string(row)])
				require.Empty(t, proxy.mu.pendingRemoteHolders)
				require.Empty(t, proxy.mu.handoffDone)
				require.Equal(t, 1, proxy.mu.cachedEntries)
				require.Zero(t, proxy.mu.cachedTxnEntries[string(lateSharerTxn)])
			}()

			// Let the first replacement finish. The late sharer's independent
			// owner grant must remain, and the finished holder must disappear.
			require.NoError(t, s2.Unlock(ctx, firstReplacementTxn, timestamp.Timestamp{}))
			checkLock(t, owner, row, [][]byte{lateSharerTxn}, nil, nil)
			require.NoError(t, owner.getLock(ctx, row, pb.WaitTxn{}, func(lock Lock) {
				require.True(t, lock.isShared())
				require.Equal(t, 1, lock.holders.size())
			}))

			// In the real service, an ordinary live txn is reported by the
			// frontend iterator. Keep the late sharer visible while exercising the
			// owner orphan check for the finished first replacement.
			s2.cfg.TxnIterFunc = func(fn func([]byte) bool) {
				fn(lateSharerTxn)
			}
			s1.activeTxnHolder.keepRemoteLockBindActive(s2.serviceID, owner.bind)
			s1.events.checkOrphan(checkOrphan{
				wait: waitTooLong,
				key:  row,
				lt:   owner,
				txn:  pb.WaitTxn{TxnID: []byte("owner-waiter"), CreatedOn: s1.serviceID},
			})

			type result struct {
				err error
			}
			exclusiveDone := make(chan result, 1)
			// Waiter notification is asynchronous. Give this phase its own budget
			// so setup time or temporary runner starvation cannot consume it.
			exclusiveCtx, exclusiveCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer exclusiveCancel()
			go func() {
				_, err := s1.Lock(exclusiveCtx, tableID, [][]byte{row}, exclusiveTxn, newTestRowExclusiveOptions())
				exclusiveDone <- result{err: err}
			}()
			waitWaiters(t, s1, tableID, row, 1)
			require.Never(t, func() bool {
				select {
				case r := <-exclusiveDone:
					require.NoError(t, r.err)
					return true
				default:
					return false
				}
			}, 100*time.Millisecond, time.Millisecond)

			require.NoError(t, s2.Unlock(ctx, lateSharerTxn, timestamp.Timestamp{}))
			select {
			case r := <-exclusiveDone:
				require.NoError(t, r.err)
			case <-exclusiveCtx.Done():
				require.NoError(t, exclusiveCtx.Err())
			}
			require.NoError(t, s1.Unlock(ctx, exclusiveTxn, timestamp.Timestamp{}))
			checkLock(t, owner, row, nil, nil, nil)
			func() {
				proxy.mu.RLock()
				defer proxy.mu.RUnlock()
				require.Empty(t, proxy.mu.holders)
				require.Empty(t, proxy.mu.currentHolder)
				require.Empty(t, proxy.mu.pendingRemoteHolders)
				require.Empty(t, proxy.mu.handoffDone)
				require.Empty(t, proxy.mu.cachedTxnEntries)
				require.Empty(t, proxy.mu.directOwnerConfirmed)
				require.Zero(t, proxy.mu.cachedEntries)
			}()
		},
	)
}

func TestSameOwnerProxyHandoffSurvivesOrdinaryTableRelease(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "source"}, func(_ *lockTableAllocator, services []*service) {
		owner, source := services[0], services[1]
		source.cfg.EnableRemoteLocalProxy = true
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const ordinary, shared = 990, 991
		row := []byte("same-row")
		rows := [][]byte{row}
		exclusive := newTestRowExclusiveOptions()
		exclusive.Policy = pb.WaitPolicy_FastFail
		for _, table := range []uint64{ordinary, shared} {
			_, err := owner.Lock(ctx, table, rows, []byte("seed"), exclusive)
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
		}

		representative, surviving := []byte("representative"), []byte("surviving")
		_, err := source.Lock(ctx, ordinary, rows, representative, exclusive)
		require.NoError(t, err)
		_, err = source.Lock(ctx, shared, rows, representative, newTestRowSharedOptions())
		require.NoError(t, err)
		_, err = source.Lock(ctx, shared, rows, surviving, newTestRowSharedOptions())
		require.NoError(t, err)
		require.NoError(t, source.Unlock(ctx, representative, timestamp.Timestamp{}))

		holder, held, err := owner.GetLockHolder(ctx, shared, row, exclusive)
		require.NoError(t, err)
		require.True(t, held)
		require.Equal(t, surviving, holder.TxnID)
		owner.mu.RLock()
		refs := owner.mu.lockTableRef[0][shared]
		owner.mu.RUnlock()
		require.EqualValues(t, 1, refs)
		_, err = owner.Lock(ctx, shared, rows, []byte("challenger"), exclusive)
		require.Error(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("challenger"), timestamp.Timestamp{}))

		require.NoError(t, source.Unlock(ctx, surviving, timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, shared, rows, []byte("challenger"), exclusive)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("challenger"), timestamp.Timestamp{}))
	})
}

func TestHandoffStagesAllReplacementLedgersBeforeChangingOwner(t *testing.T) {
	runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, nodes []*service) {
		s := nodes[0]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1032
		a, b, c := []byte("old"), []byte("replacement-1"), []byte("replacement-2")
		row1, row2, row3 := []byte{1}, []byte{2}, []byte{3}
		opts := newTestRowSharedOptions()
		_, err := s.Lock(ctx, table, [][]byte{row1, row2}, a, opts)
		require.NoError(t, err)
		_, err = s.Lock(ctx, table, [][]byte{row3}, c, opts)
		require.NoError(t, err)
		bind := s.tableGroups.get(0, table).getBind()
		cTxn := s.activeTxnHolder.getActiveTxn(c, false, "")
		request := pb.UnlockRequest{TxnID: a, Mutations: []pb.ExtraMutation{
			{Key: row1, ReplaceTo: b},
			{Key: row2, ReplaceTo: c},
		}}
		check := func(row, expected []byte) {
			holder, ok, err := s.GetLockHolder(ctx, table, row, opts)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, expected, holder.TxnID)
		}

		cTxn.Lock()
		err = s.unlockRemoteTable(ctx, bind, request)
		cTxn.Unlock()
		require.ErrorIs(t, err, ErrLockTimeout)
		require.False(t, s.activeTxnHolder.hasActiveTxn(b), "failed preflight registered an empty holder")
		check(row1, a)
		check(row2, a)

		cTxn.Lock()
		originalPool := cTxn.fsp
		cTxn.fsp = newFixedSlicePool(1)
		cTxn.Unlock()
		err = s.unlockRemoteTable(ctx, bind, request)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade), "%v", err)
		require.False(t, s.activeTxnHolder.hasActiveTxn(b), "failed reservation registered an empty holder")
		check(row1, a)
		check(row2, a)

		cTxn.Lock()
		cTxn.fsp = originalPool
		cTxn.Unlock()
		require.NoError(t, s.unlockRemoteTable(ctx, bind, request))
		check(row1, b)
		check(row2, c)
		require.NoError(t, s.unlockRemoteTable(ctx, bind, pb.UnlockRequest{TxnID: b}))
		require.NoError(t, s.unlockRemoteTable(ctx, bind, pb.UnlockRequest{TxnID: c}))
		for _, row := range [][]byte{row1, row2, row3} {
			_, held, err := s.GetLockHolder(ctx, table, row, opts)
			require.NoError(t, err)
			require.False(t, held)
		}
	})
}

type handoffReservationProbe struct {
	Client
	rejected chan struct{}
}

func (c *handoffReservationProbe) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	resp, err := c.Client.Send(ctx, req)
	if req.Method == pb.Method_Unlock && moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) {
		select {
		case c.rejected <- struct{}{}:
		default:
		}
	}
	return resp, err
}

func TestProxyHandoffCapacityAllowsReplacementCleanup(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "source"}, func(_ *lockTableAllocator, nodes []*service) {
		owner, source := nodes[0], nodes[1]
		source.cfg.EnableRemoteLocalProxy = true
		probe := &handoffReservationProbe{Client: source.remote.client, rejected: make(chan struct{}, 1)}
		source.remote.client = probe
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1033
		a, b := []byte("old-holder"), []byte("replacement")
		row1, row2 := []byte{1}, []byte{2}
		opts := newTestRowSharedOptions()
		_, err := owner.Lock(ctx, table, [][]byte{row1}, []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))

		_, err = source.Lock(ctx, table, [][]byte{row2}, b, opts)
		require.NoError(t, err)
		_, err = source.Lock(ctx, table, [][]byte{row1}, a, opts)
		require.NoError(t, err)
		_, err = source.Lock(ctx, table, [][]byte{row1}, b, opts)
		require.NoError(t, err)

		bOwner := owner.activeTxnHolder.getActiveTxn(b, false, "")
		bOwner.Lock()
		bOwner.fsp = newFixedSlicePool(1)
		bOwner.Unlock()

		aDone := make(chan error, 1)
		go func() { aDone <- source.Unlock(ctx, a, timestamp.Timestamp{}) }()
		select {
		case <-probe.rejected:
		case <-ctx.Done():
			t.Fatal("handoff did not reach the owner capacity limit")
		}
		bDone := make(chan error, 1)
		go func() { bDone <- source.Unlock(ctx, b, timestamp.Timestamp{}) }()
		for _, done := range []chan error{bDone, aDone} {
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("proxy blocked cleanup of a replacement after definite rejection")
			}
		}
		for _, row := range [][]byte{row1, row2} {
			_, held, err := owner.GetLockHolder(ctx, table, row, opts)
			require.NoError(t, err)
			require.False(t, held)
		}
	})
}

func TestHandoffReplacementKeepsOriginalTableInstance(t *testing.T) {
	runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, nodes []*service) {
		owner := nodes[0]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1790
		oldID, replacementID := []byte("old"), []byte("replacement")
		opts := newTestRowSharedOptions()
		rows := newTestRows(1)
		_, err := owner.Lock(ctx, table, rows, oldID, opts)
		require.NoError(t, err)
		old := owner.tableGroups.get(0, table).(*localLockTable)
		oldTxn := owner.activeTxnHolder.getActiveTxn(oldID, false, "")
		adopting, resume := make(chan struct{}), make(chan struct{})
		continueAdoption := sync.OnceFunc(func() { close(resume) })
		defer continueAdoption()
		handedOff := make(chan error, 1)
		go func() {
			oldTxn.Lock()
			defer oldTxn.Unlock()
			keys := oldTxn.lockHolders[0].tableKeys[table]
			handedOff <- old.releaseLocks(oldTxn, keys, timestamp.Timestamp{}, handoffLocalUnlock,
				func(group uint32, table uint64) {
					close(adopting)
					<-resume
					owner.incRef(group, table)
				}, pb.ExtraMutation{Key: rows[0], ReplaceTo: replacementID})
		}()
		select {
		case <-adopting:
		case <-ctx.Done():
			t.Fatal("handoff did not reach reference adoption")
		}
		// Retirement can proceed once the physical handoff releases the table
		// mutex. The new instance must see the replacement's old intent.
		removed, err := owner.CloseRemoteLockTable(0, table, old.bind.Version)
		require.NoError(t, err)
		require.True(t, removed)
		nextRows := newTestRows(2)
		recreated, err := owner.getLockTableWithCreate(ctx, 0, table, nextRows, opts.Sharding)
		require.NoError(t, err)
		require.NotSame(t, old, recreated)
		require.True(t, old.bind.Equal(recreated.getBind()))
		locked := make(chan error, 1)
		go func() {
			_, err := owner.Lock(ctx, table, nextRows, replacementID, opts)
			locked <- err
		}()
		continueAdoption()
		require.NoError(t, <-handedOff)
		err = <-locked
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		_, held, err := owner.GetLockHolder(ctx, table, nextRows[0], opts)
		require.NoError(t, err)
		require.False(t, held)
		require.NoError(t, owner.Unlock(ctx, oldID, timestamp.Timestamp{}))
		require.NoError(t, owner.Unlock(ctx, replacementID, timestamp.Timestamp{}))
		owner.mu.RLock()
		refs := owner.mu.lockTableRef[0][table]
		owner.mu.RUnlock()
		require.Zero(t, refs)
	})
}

func TestProxySharedHandoffAllowsAnotherReader(t *testing.T) {
	const table = uint64(18)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx := t.Context()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		rows := [][]byte{{1}}
		leader, follower, reader := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		shared := newTestRowSharedOptions()
		shared.Policy = pb.WaitPolicy_FastFail
		_, err := owner.Lock(ctx, table, rows, reader, shared)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, reader, timestamp.Timestamp{}))

		_, err = client.Lock(ctx, table, rows, leader, shared)
		require.NoError(t, err)
		_, err = client.Lock(ctx, table, rows, follower, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Unlock(ctx, follower, timestamp.Timestamp{})) }()
		exclusive := shared.WithMode(pb.LockMode_Exclusive)
		_, err = client.Lock(ctx, table, rows, leader, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		_, err = client.Lock(ctx, table, [][]byte{{0}, {2}}, follower, newTestRangeExclusiveOptions())
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		require.NoError(t, client.Unlock(ctx, leader, timestamp.Timestamp{}))

		_, err = owner.Lock(ctx, table, rows, reader, shared)
		require.NoError(t, err, "the surviving transaction acquired a shared lock")
		require.NoError(t, owner.Unlock(ctx, reader, timestamp.Timestamp{}))
	})
}

func TestProxyExactRowsUseOwnerThroughUnlock(t *testing.T) {
	const table = uint64(17)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		shared := newTestRowSharedOptions()
		rows := [][]byte{{1}, {3}}
		proxyTxn, exactTxn := newTestTxnID(1), newTestTxnID(2)
		_, err := owner.Lock(ctx, table, rows[:1], proxyTxn, shared)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, proxyTxn, timestamp.Timestamp{}))
		_, err = client.Lock(ctx, table, rows[:1], proxyTxn, shared)
		require.NoError(t, err)
		_, err = client.Lock(ctx, table, rows, exactTxn, shared.WithExactRows())
		require.NoError(t, err)
		// Revisiting a point as an ordinary reader must keep its direct ownership.
		_, err = client.Lock(ctx, table, rows[:1], exactTxn, shared)
		require.NoError(t, err)
		_, err = client.Lock(ctx, table, rows[:1], proxyTxn, shared.WithExactRows())
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		// Restore replays both grants in one transaction. Pin the route on
		// the ordinary request while a different transaction uses the proxy.
		restoreTxn := newTestTxnID(4)
		restoreShared := shared
		restoreShared.BypassLocalProxy = true
		_, err = client.Lock(ctx, table, rows[:1], restoreTxn, restoreShared)
		require.NoError(t, err)
		_, err = client.Lock(ctx, table, rows, restoreTxn, restoreShared.WithExactRows())
		require.NoError(t, err)
		require.NoError(t, client.Unlock(ctx, restoreTxn, timestamp.Timestamp{}))
		require.NoError(t, client.Unlock(ctx, proxyTxn, timestamp.Timestamp{}))
		exclusive := newTestRowExclusiveOptions()
		exclusive.Policy = pb.WaitPolicy_FastFail
		writer := newTestTxnID(3)
		_, err = owner.Lock(ctx, table, rows[:1], writer, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict))
		require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
		require.NoError(t, client.Unlock(ctx, exactTxn, timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, table, rows, writer, exclusive)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
	})
}

func TestProxySharedBatchUsesOwner(t *testing.T) {
	const table = uint64(19)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		ctx := t.Context()
		keys := [][]byte{{1}, {2}}
		reader, writer := newTestTxnID(1), newTestTxnID(2)
		write := newTestRowExclusiveOptions()
		write.Policy = pb.WaitPolicy_FastFail
		_, err := owner.Lock(ctx, table, keys, writer, write)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
		_, err = client.Lock(ctx, table, keys, reader, newTestRowSharedOptions())
		require.NoError(t, err)
		_, err = owner.Lock(ctx, table, keys[1:], writer, write)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		require.NoError(t, client.Unlock(ctx, reader, timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, table, keys, writer, write)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
	})
}

func TestProxySQLSharedPromotionUsesOwner(t *testing.T) {
	const table = uint64(19)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx := t.Context()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		rows := [][]byte{{1}}
		leader, follower, reader := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		shared := newTestRowSharedOptions()
		shared.Policy = pb.WaitPolicy_FastFail
		shared.BypassLocalProxy = true
		_, err := owner.Lock(ctx, table, rows, reader, shared)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, reader, timestamp.Timestamp{}))
		for _, txn := range [][]byte{leader, follower} {
			_, err = client.Lock(ctx, table, rows, txn, shared)
			require.NoError(t, err)
		}
		write := newTestRowExclusiveOptions()
		write.Policy = pb.WaitPolicy_FastFail
		_, err = client.Lock(ctx, table, rows, leader, write)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		require.NoError(t, client.Unlock(ctx, follower, timestamp.Timestamp{}))
		_, err = client.Lock(ctx, table, rows, leader, write)
		require.NoError(t, err)
		_, err = owner.Lock(ctx, table, rows, reader, shared)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		require.NoError(t, client.Unlock(ctx, leader, timestamp.Timestamp{}))
		require.NoError(t, owner.Unlock(ctx, reader, timestamp.Timestamp{}))
	})
}

func TestProxyCachedSharedThenOwner(t *testing.T) {
	const table = uint64(20)
	keys := [][]byte{{1}, {2}, {3}}
	for _, tc := range []struct {
		name          string
		request       [][]byte
		protected     [][]byte
		bypass        bool
		granularity   pb.Granularity
		peer          bool
		readerFirst   bool
		failOnLastRow bool
		upgrade       bool
	}{
		{name: "for-share-new-key-commit", request: keys[1:2], protected: keys[:2], bypass: true, peer: true, readerFirst: true},
		{name: "fk-batch", request: keys[1:], protected: keys},
		{name: "for-share-cached-key-rollback", request: keys[:1], protected: keys[:1], bypass: true, peer: true},
		{name: "for-share-cached-key-upgrade", request: keys[:1], protected: keys[:1], bypass: true, upgrade: true},
		{name: "range-after-sole-reader", request: [][]byte{{0}, {3}}, protected: keys, bypass: true, granularity: pb.Granularity_Range},
		{name: "fk-batch-partial-failure", request: keys, protected: keys[:2], peer: true, failOnLastRow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				reader, peer, writer := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
				cleanup := func(s *service, txnID []byte) {
					require.NoError(t, s.Unlock(context.Background(), txnID, timestamp.Timestamp{}))
				}
				defer cleanup(owner, writer)
				defer cleanup(client, peer)
				defer cleanup(client, reader)

				write := newTestRowExclusiveOptions()
				write.Policy = pb.WaitPolicy_FastFail
				_, err := owner.Lock(ctx, table, keys, writer, write)
				require.NoError(t, err)
				require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))

				shared := newTestRowSharedOptions()
				if tc.peer && !tc.readerFirst {
					_, err = client.Lock(ctx, table, keys[:1], peer, shared)
					require.NoError(t, err)
				}
				_, err = client.Lock(ctx, table, keys[:1], reader, shared)
				require.NoError(t, err)
				if tc.peer && tc.readerFirst {
					_, err = client.Lock(ctx, table, keys[:1], peer, shared)
					require.NoError(t, err)
				}
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				representative := reader
				if tc.peer && !tc.readerFirst {
					representative = peer
				}
				local := owner.tableGroups.get(0, table).(*localLockTable)
				checkLock(t, local, keys[0], [][]byte{representative}, nil, nil)
				proxy.mu.RLock()
				cacheHolder := proxy.mu.currentHolder[string(keys[0])]
				proxy.mu.RUnlock()
				require.Equal(t, representative, cacheHolder)

				if tc.readerFirst {
					rangeRead := newTestRangeSharedOptions()
					rangeRead.BypassLocalProxy = true
					_, err = client.Lock(ctx, table, [][]byte{{0}, {3}}, reader, rangeRead)
					require.ErrorIs(t, err, ErrMergeRangeLockNotSupport)
				}

				followup := shared
				followup.BypassLocalProxy = tc.bypass
				followup.Granularity = tc.granularity
				if tc.failOnLastRow {
					followup.Policy = pb.WaitPolicy_FastFail
					_, err = owner.Lock(ctx, table, keys[2:], writer, write)
					require.NoError(t, err)
				}
				_, err = client.Lock(ctx, table, tc.request, reader, followup)
				if tc.failOnLastRow {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
					require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
				} else {
					require.NoError(t, err)
				}
				if tc.peer && !tc.readerFirst {
					// Both readers must now be visible, even if the batch failed
					// after the owner acquired its first rows.
					checkLock(t, local, keys[0], [][]byte{peer, reader}, nil, nil)
				}

				tryWrite := func(row []byte, blocked bool) {
					t.Helper()
					_, err := owner.Lock(ctx, table, [][]byte{row}, writer, write)
					if blocked {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%x: %v", row, err)
					} else {
						require.NoError(t, err)
					}
					require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
				}
				for _, row := range tc.protected {
					tryWrite(row, true)
				}
				if tc.upgrade {
					_, err = client.Lock(ctx, table, keys[:1], reader, write)
					require.NoError(t, err)
					shared.Policy = pb.WaitPolicy_FastFail
					_, err = client.Lock(ctx, table, keys[:1], peer, shared)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
					require.NoError(t, client.Unlock(ctx, peer, timestamp.Timestamp{}))
				}

				var commitTS timestamp.Timestamp
				var writerDone <-chan error
				if tc.readerFirst {
					commitTS.PhysicalTime = 100
					waitCtx, stop := context.WithCancel(ctx)
					done := make(chan error, 1)
					writerDone = done
					go func() {
						defer close(done)
						_, err := owner.Lock(waitCtx, table, keys[1:2], writer, newTestRowExclusiveOptions())
						done <- err
					}()
					defer func() {
						stop()
						for range done {
						}
					}()
					require.NoError(t, waitLocalWaiters(local, keys[1], 1))
				}
				require.NoError(t, client.Unlock(ctx, reader, commitTS))
				if writerDone != nil {
					require.NoError(t, <-writerDone)
					require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
				}
				if tc.peer {
					checkLock(t, local, keys[0], [][]byte{peer}, nil, nil)
					tryWrite(keys[0], true)
					// The owner's direct grant is gone independently of the proxy cohort.
					tryWrite(keys[1], false)
					require.NoError(t, client.Unlock(ctx, peer, timestamp.Timestamp{}))
				}
				for _, row := range keys {
					tryWrite(row, false)
				}
				proxy.mu.RLock()
				_, cached := proxy.mu.currentHolder[string(keys[0])]
				proxy.mu.RUnlock()
				require.False(t, cached)
			}, withProxyTestTxnIter("client"))
		})
	}
}

func TestProxyHandoffToExistingOwnerHolder(t *testing.T) {
	const table = uint64(21)
	for _, cleanup := range []string{"detached", "orphan", "promotion", "promotion-with-peer", "promotion-fast-fail"} {
		t.Run(cleanup, func(t *testing.T) {
			rows := [][]byte{[]byte("100")}
			leader, follower, peer2, other := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(5)
			var handoffToFollower, handoffToPeer2, plainUnlockSeen atomic.Bool
			observeUnlock := func(s *service) {
				if s.cfg.ServiceID == "client" {
					s.cfg.EnableRemoteLocalProxy = true
					return
				}
				s.option.serverOpts = append(s.option.serverOpts, WithServerMessageFilter(func(req *pb.Request) bool {
					if req.Method == pb.Method_Unlock && req.Unlock.TableScoped && req.LockTable.Table == table {
						mutations := req.Unlock.Mutations
						switch string(req.Unlock.TxnID) {
						case string(leader):
							if len(mutations) == 1 && string(mutations[0].Key) == string(rows[0]) {
								if string(mutations[0].ReplaceTo) == string(follower) {
									handoffToFollower.Store(true)
								}
								if string(mutations[0].ReplaceTo) == string(peer2) {
									handoffToPeer2.Store(true)
								}
							}
						case string(follower):
							plainUnlockSeen.Store(len(mutations) == 0)
						}
					}
					return true
				}))
			}
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				shared := newTestRowSharedOptions()
				unlock := func(s *service, id []byte) {
					require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
				}

				_, err := owner.Lock(ctx, table, rows, other, shared)
				require.NoError(t, err)
				unlock(owner, other)
				local := owner.tableGroups.get(0, table).(*localLockTable)

				_, err = client.Lock(ctx, table, rows, leader, shared)
				require.NoError(t, err)
				defer unlock(client, leader)
				_, err = client.Lock(ctx, table, rows, follower, shared)
				require.NoError(t, err)
				defer unlock(client, follower)
				if cleanup == "promotion-with-peer" {
					_, err = client.Lock(ctx, table, rows, peer2, shared)
					require.NoError(t, err)
					defer unlock(client, peer2)
				}
				require.False(t, owner.activeTxnHolder.hasActiveTxn(follower))
				bypass := shared
				bypass.BypassLocalProxy = true
				_, err = client.Lock(ctx, table, rows, follower, bypass)
				require.NoError(t, err)
				checkLock(t, local, rows[0], [][]byte{leader, follower}, nil, nil)

				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				switch cleanup {
				case "promotion", "promotion-with-peer":
					promoted := make(chan error, 1)
					waitCtx, stop := context.WithCancel(ctx)
					go func() {
						defer close(promoted)
						_, err := client.Lock(waitCtx, table, rows, follower, newTestRowExclusiveOptions())
						promoted <- err
					}()
					defer func() {
						stop()
						for range promoted {
						}
					}()
					require.NoError(t, waitLocalWaiters(local, rows[0], 1))
					unlock(client, leader)
					if cleanup == "promotion-with-peer" {
						require.True(t, handoffToPeer2.Load(), "expected leader to hand off cached cohort to peer2")
						select {
						case err := <-promoted:
							t.Fatalf("follower promoted while peer2 still held shared lock: %v", err)
						case <-time.After(50 * time.Millisecond):
						}
						unlock(client, peer2)
					}
					select {
					case err := <-promoted:
						require.NoError(t, err)
					case <-ctx.Done():
						t.Fatal("the last holder's promotion was not woken")
					}
					require.NoError(t, local.getLock(ctx, rows[0], pb.WaitTxn{}, func(lock Lock) {
						require.False(t, lock.isShared())
					}))
					requireOwnerLedgerRows(t, owner, table, follower, rows)
					checkLock(t, local, rows[0], [][]byte{follower}, nil, nil)
					unlock(client, follower)
					require.True(t, plainUnlockSeen.Load(), "expected promoted follower to unlock cleanly without proxy mutations")
					checkLock(t, local, rows[0], nil, nil, nil)
					return
				case "promotion-fast-fail":
					fastWrite := newTestRowExclusiveOptions()
					fastWrite.Policy = pb.WaitPolicy_FastFail
					_, err = client.Lock(ctx, table, rows, follower, fastWrite)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "expected lock conflict, got %v", err)
					unlock(client, leader)
					// Settling the cached registration must preserve follower's direct shared grant.
					checkLock(t, local, rows[0], [][]byte{follower}, nil, nil)
					_, err = owner.Lock(ctx, table, rows, other, fastWrite)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "direct grant lost after failed promotion: %v", err)
					unlock(owner, other)
					unlock(client, follower)
					checkLock(t, local, rows[0], nil, nil, nil)
					return
				default:
					unlock(client, leader)
				}
				require.True(t, handoffToFollower.Load(), "expected the leader to send ReplaceTo for the follower")
				requireOwnerLedgerRows(t, owner, table, follower, rows)
				checkLock(t, local, rows[0], [][]byte{follower}, nil, nil)
				_, err = owner.Lock(ctx, table, rows, other, shared)
				require.NoError(t, err)
				defer unlock(owner, other)
				if cleanup == "detached" {
					txn := client.activeTxnHolder.getActiveTxn(follower, false, "")
					txn.Lock()
					hold := txn.getHoldLocksLocked(0)
					route := hold.proxyRoutes[table]
					detached, err := proxy.detachCachedGrants(ctx, txn, hold, table, rows, LockOptions{LockOptions: newTestRowExclusiveOptions()})
					txn.Unlock()
					require.NoError(t, err)
					require.Equal(t, proxyRouteMixed, route)
					require.True(t, detached)
					unlock(client, follower)
					require.True(t, plainUnlockSeen.Load(), "expected an owner unlock with no mutations")
				} else {
					// Exercise owner-side orphan cleanup without proxy mutations.
					unlock(owner, follower)
				}
				require.False(t, owner.activeTxnHolder.hasActiveTxn(follower))
				require.NoError(t, local.getLock(ctx, rows[0], pb.WaitTxn{}, func(lock Lock) {
					require.Equal(t, 1, lock.holders.size())
					require.True(t, lock.holders.contains(other))
				}))
				checkLock(t, local, rows[0], [][]byte{other}, nil, nil)
			}, withProxyTestTxnIter("client"), observeUnlock)
		})
	}
}

func TestProxyPromotionAfterHandoffWithCachedPeer(t *testing.T) {
	const table = uint64(29)
	for _, cancelPromotion := range []bool{false, true} {
		name := "blocked-promotion"
		if cancelPromotion {
			name = "canceled-promotion"
		}
		t.Run(name, func(t *testing.T) {
			rows := [][]byte{[]byte("100")}
			leader, peer, follower, reader := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4)
			other := newTestTxnID(5)
			ownerExclusive, ownerShared := make(chan struct{}), make(chan struct{})
			var exclusiveOnce, sharedOnce sync.Once
			observe := func(s *service) {
				if s.cfg.ServiceID == "client" {
					s.cfg.EnableRemoteLocalProxy = true
					return
				}
				s.option.serverOpts = append(s.option.serverOpts, WithServerMessageFilter(func(req *pb.Request) bool {
					if req.Method == pb.Method_Lock && req.LockTable.Table == table {
						if string(req.Lock.TxnID) == string(follower) && req.Lock.Options.Mode == pb.LockMode_Exclusive {
							exclusiveOnce.Do(func() { close(ownerExclusive) })
						}
						if string(req.Lock.TxnID) == string(reader) && req.Lock.Options.Mode == pb.LockMode_Shared {
							sharedOnce.Do(func() { close(ownerShared) })
						}
					}
					return true
				}))
			}
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				shared := newTestRowSharedOptions()
				bypass := shared
				bypass.BypassLocalProxy = true
				unlock := func(s *service, id []byte) {
					t.Helper()
					require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
				}

				_, err := owner.Lock(ctx, table, rows, other, shared)
				require.NoError(t, err)
				unlock(owner, other)
				for _, id := range [][]byte{leader, peer, follower} {
					_, err = client.Lock(ctx, table, rows, id, shared)
					require.NoError(t, err)
					defer unlock(client, id)
				}
				for _, id := range [][]byte{peer, follower} {
					_, err = client.Lock(ctx, table, rows, id, bypass)
					require.NoError(t, err)
				}
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				var cohort *sharedOps
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					cohort = proxy.mu.holders[string(rows[0])]
					require.Equal(t, leader, proxy.mu.currentHolder[string(rows[0])])
					require.Equal(t, 3, proxy.mu.cachedEntries)
					require.Len(t, proxy.mu.directOwnerConfirmed[string(rows[0])], 2)
				}()
				unlock(client, leader)
				checkLock(t, local, rows[0], [][]byte{peer, follower}, nil, nil)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Empty(t, cohort.txns)
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
					require.Zero(t, proxy.mu.cachedEntries)
					require.Empty(t, proxy.mu.directOwnerConfirmed)
				}()

				promoted := make(chan error, 1)
				waitCtx, stop := context.WithCancel(ctx)
				go func() {
					defer close(promoted)
					_, err := client.Lock(waitCtx, table, rows, follower, newTestRowExclusiveOptions())
					promoted <- err
				}()
				defer func() {
					stop()
					for range promoted {
					}
				}()
				select {
				case err := <-promoted:
					t.Fatalf("promotion returned before owner dispatch: %v", err)
				case <-ownerExclusive:
				case <-ctx.Done():
					t.Fatal("exclusive request did not reach the owner")
				}
				require.NoError(t, waitLocalWaiters(local, rows[0], 1))
				if cancelPromotion {
					stop()
					select {
					case err := <-promoted:
						require.Error(t, err)
					case <-ctx.Done():
						t.Fatal("promotion cancellation did not return")
					}
				}

				// A fresh ordinary reader must go to the owner while both direct
				// readers remain, even when the promotion's RPC has been canceled.
				readCtx, stopRead := context.WithTimeout(ctx, 2*time.Second)
				defer stopRead()
				_, err = client.Lock(readCtx, table, rows, reader, shared)
				require.NoError(t, err)
				defer unlock(client, reader)
				select {
				case <-ownerShared:
				default:
					t.Fatal("new shared request did not reach the owner")
				}
				requireOwnerLedgerRows(t, owner, table, reader, rows)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Empty(t, cohort.txns)
					require.Empty(t, proxy.mu.directOwnerConfirmed[string(rows[0])])
					require.Equal(t, 1, proxy.mu.cachedEntries)
					require.Equal(t, reader, proxy.mu.currentHolder[string(rows[0])])
				}()

				// The evicted peer can reacquire its owner grant without joining
				// the new cache cohort. The promotion must still wait for reader.
				_, err = client.Lock(ctx, table, rows, peer, shared)
				require.NoError(t, err)
				unlock(client, peer)
				if !cancelPromotion {
					require.NoError(t, waitLocalWaiters(local, rows[0], 1))
					select {
					case err := <-promoted:
						t.Fatalf("promotion completed while the third reader held its grant: %v", err)
					default:
					}
				}
				unlock(client, reader)
				if !cancelPromotion {
					select {
					case err := <-promoted:
						require.NoError(t, err)
					case <-ctx.Done():
						t.Fatal("releasing both direct and cached peers did not wake the promotion")
					}
					require.NoError(t, local.getLock(ctx, rows[0], pb.WaitTxn{}, func(lock Lock) {
						require.False(t, lock.isShared())
					}))
				}
				requireOwnerLedgerRows(t, owner, table, follower, rows)
				unlock(client, follower)
				checkLock(t, local, rows[0], nil, nil, nil)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Zero(t, proxy.mu.cachedEntries)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
				}()
			}, withProxyTestTxnIter("client"), observe)
		})
	}
}

func TestProxyLateReadersAfterCompletedHandoff(t *testing.T) {
	const table = uint64(37)
	for _, tc := range []struct {
		name                 string
		multiple             bool
		fastFail             bool
		cancel               bool
		deadline             bool
		retained             bool
		confirmationInFlight bool
	}{
		{name: "single-reader"},
		{name: "multiple-readers", multiple: true},
		{name: "fast-fail", fastFail: true},
		{name: "cancellation", cancel: true},
		{name: "deadline", deadline: true},
		{name: "direct-representative-with-cache-only-peer", retained: true},
		{name: "confirmation-in-flight", confirmationInFlight: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				rows := newTestRows(1)
				row := rows[0]
				key := string(row)
				seed, leader, upgrader, reader, reader2 := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4), newTestTxnID(5)
				shared := newTestRowSharedOptions()
				exclusive := newTestRowExclusiveOptions()
				unlock := func(s *service, id []byte) {
					t.Helper()
					require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
				}
				_, err := owner.Lock(ctx, table, rows, seed, shared)
				require.NoError(t, err)
				unlock(owner, seed)
				first, follower := leader, upgrader
				if tc.retained {
					first, follower = upgrader, leader
				}
				for _, id := range [][]byte{first, follower} {
					_, err = client.Lock(ctx, table, rows, id, shared)
					require.NoError(t, err)
					defer unlock(client, id)
				}
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				// A normal representative still serves cache hits without an
				// owner grant. A cache-only follower cannot promote.
				checkLock(t, local, row, [][]byte{first}, nil, nil)
				require.False(t, owner.activeTxnHolder.hasActiveTxn(follower))
				_, err = client.Lock(ctx, table, rows, follower, exclusive)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				bypass := shared
				bypass.BypassLocalProxy = true
				var finishDirect func()
				var directErr error
				if tc.confirmationInFlight {
					// Stop after the owner grants S and before the client records
					// it. The handoff can complete while confirmation is pending.
					require.NoError(t, client.remote.keeper.Close())
					txn := client.activeTxnHolder.getActiveTxn(upgrader, false, "")
					require.NotNil(t, txn)
					entered, release := make(chan struct{}), make(chan struct{})
					done := make(chan error, 1)
					txn.Lock()
					txn.beforeLockAdded = func([]byte, [][]byte) error {
						close(entered)
						<-release
						return nil
					}
					txn.Unlock()
					go func() {
						_, err := client.Lock(ctx, table, rows, upgrader, bypass)
						done <- err
					}()
					finishDirect = sync.OnceFunc(func() {
						close(release)
						directErr = <-done
						txn.Lock()
						txn.beforeLockAdded = nil
						txn.Unlock()
					})
					defer finishDirect()
					select {
					case <-entered:
					case <-ctx.Done():
						t.Fatal("direct grant did not reach its local ledger callback")
					}
				} else {
					_, err = client.Lock(ctx, table, rows, upgrader, bypass)
					require.NoError(t, err)
				}
				requireOwnerLedgerRows(t, owner, table, upgrader, rows)
				var cohort *sharedOps
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					cohort = proxy.mu.holders[key]
					require.NotNil(t, cohort)
					require.Equal(t, 2, proxy.mu.cachedEntries)
				}()
				if !tc.retained {
					// Finish the handoff before the newcomer or promotion starts.
					unlock(client, leader)
					checkLock(t, local, row, [][]byte{upgrader}, nil, nil)
					requireOwnerLedgerRows(t, owner, table, upgrader, rows)
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.Empty(t, proxy.mu.pendingRemoteHolders)
						require.Empty(t, proxy.mu.handoffDone)
						require.Zero(t, cohort.detachWaiters)
						if tc.confirmationInFlight {
							require.Same(t, cohort, proxy.mu.holders[key])
							require.Equal(t, upgrader, proxy.mu.currentHolder[key])
							require.Empty(t, proxy.mu.directOwnerConfirmed)
						}
					}()
				}
				_, err = client.Lock(ctx, table, rows, reader, shared)
				require.NoError(t, err)
				defer unlock(client, reader)
				// R3 must have independent owner coverage before P asks for X.
				checkLock(t, local, row, [][]byte{upgrader, reader}, nil, nil)
				requireOwnerLedgerRows(t, owner, table, reader, rows)
				if tc.retained {
					// A confirmed representative may still protect an earlier
					// cache-only peer. Admission must close without evicting it.
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.Same(t, cohort, proxy.mu.holders[key])
						require.Equal(t, 2, proxy.mu.cachedEntries)
						require.Zero(t, proxy.mu.cachedTxnEntries[string(reader)])
						require.Equal(t, upgrader, proxy.mu.currentHolder[key])
					}()
					require.False(t, owner.activeTxnHolder.hasActiveTxn(leader))
					unlock(client, leader)
				}
				if tc.confirmationInFlight {
					finishDirect()
					require.NoError(t, directErr)
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.Equal(t, 1, proxy.mu.cachedTxnEntries[string(upgrader)])
						require.Zero(t, proxy.mu.cachedTxnEntries[string(reader)])
						require.Len(t, proxy.mu.directOwnerConfirmed[key], 1)
					}()
				} else {
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.Empty(t, cohort.txns)
						require.Zero(t, proxy.mu.cachedTxnEntries[string(upgrader)])
						require.Empty(t, proxy.mu.directOwnerConfirmed)
					}()
				}
				if tc.multiple {
					_, err = client.Lock(ctx, table, rows, reader2, shared)
					require.NoError(t, err)
					defer unlock(client, reader2)
					// The second newcomer shares R3's fresh owner grant. Its
					// coverage must survive R3's subsequent handoff.
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.Equal(t, reader, proxy.mu.currentHolder[key])
						require.Equal(t, 1, proxy.mu.cachedTxnEntries[string(reader2)])
					}()
				}
				if tc.fastFail {
					exclusive.Policy = pb.WaitPolicy_FastFail
					_, err = client.Lock(ctx, table, rows, upgrader, exclusive)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
				} else {
					var waitCtx context.Context
					var stop context.CancelFunc
					if tc.deadline {
						waitCtx, stop = context.WithTimeout(ctx, time.Second)
					} else {
						waitCtx, stop = context.WithCancel(ctx)
					}
					promoted := make(chan error, 1)
					go func() {
						defer close(promoted)
						_, err := client.Lock(waitCtx, table, rows, upgrader, exclusive)
						promoted <- err
					}()
					defer func() {
						stop()
						for range promoted {
						}
					}()
					waitAtOwner := func(holder []byte) {
						t.Helper()
						var earlyErr error
						var returned bool
						require.Eventually(t, func() bool {
							select {
							case earlyErr = <-promoted:
								returned = true
								return true
							default:
							}
							local.mu.RLock()
							defer local.mu.RUnlock()
							lock, ok := local.mu.store.Get(row)
							return ok && lock.waiters.size() == 1
						}, 3*time.Second, time.Millisecond)
						require.NoError(t, earlyErr)
						require.False(t, returned, "promotion returned while a shared reader remained")
						local.mu.RLock()
						defer local.mu.RUnlock()
						lock, ok := local.mu.store.Get(row)
						require.True(t, ok)
						require.True(t, lock.isShared())
						require.Equal(t, 2, lock.holders.size())
						require.True(t, lock.holders.contains(upgrader))
						require.True(t, lock.holders.contains(holder))
						lock.waiters.iter(func(w *waiter) bool {
							require.Equal(t, upgrader, w.txn.TxnID)
							return true
						})
					}
					waitAtOwner(reader)
					if tc.cancel {
						stop()
					} else if !tc.deadline {
						unlock(client, reader)
						if tc.multiple {
							requireOwnerLedgerRows(t, owner, table, reader2, rows)
							waitAtOwner(reader2)
							unlock(client, reader2)
						}
					}
					select {
					case err = <-promoted:
					case <-ctx.Done():
						t.Fatal("promotion did not return")
					}
					switch {
					case tc.cancel:
						require.ErrorIs(t, err, context.Canceled)
					case tc.deadline:
						require.ErrorIs(t, err, context.DeadlineExceeded)
					default:
						require.NoError(t, err)
						checkLock(t, local, row, [][]byte{upgrader}, nil, nil)
						require.NoError(t, local.getLock(ctx, row, pb.WaitTxn{}, func(lock Lock) {
							require.False(t, lock.isShared())
						}))
					}
				}
				if tc.fastFail || tc.cancel || tc.deadline {
					// A failed promotion must leave both shared grants intact.
					func() {
						local.mu.RLock()
						defer local.mu.RUnlock()
						lock, ok := local.mu.store.Get(row)
						require.True(t, ok)
						require.True(t, lock.isShared())
						require.Equal(t, 2, lock.holders.size())
						require.True(t, lock.holders.contains(upgrader))
						require.True(t, lock.holders.contains(reader))
					}()
				}
				requireOwnerLedgerRows(t, owner, table, upgrader, rows)
				func() {
					txn := client.activeTxnHolder.getActiveTxn(upgrader, false, "")
					require.NotNil(t, txn)
					txn.Lock()
					defer txn.Unlock()
					require.Zero(t, txn.handoffWaiters)
					require.Zero(t, txn.remoteInFlight)
				}()
				unlock(client, upgrader)
				unlock(client, reader)
				for _, id := range [][]byte{leader, upgrader, reader, reader2} {
					require.False(t, client.activeTxnHolder.hasActiveTxn(id))
					require.False(t, owner.activeTxnHolder.hasActiveTxn(id))
				}
				func() {
					local.mu.RLock()
					defer local.mu.RUnlock()
					require.Zero(t, local.mu.store.Len())
				}()
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
					require.Empty(t, proxy.mu.pendingRemoteHolders)
					require.Empty(t, proxy.mu.handoffDone)
					require.Empty(t, proxy.mu.directOwnerConfirmed)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Zero(t, proxy.mu.cachedEntries)
					require.False(t, proxy.mu.releaseBusy)
					require.Nil(t, proxy.mu.releaseDone)
				}()
			}, withProxyTestTxnIter("client"), func(s *service) {
				if s.cfg.ServiceID == "client" {
					s.cfg.EnableRemoteLocalProxy = true
				}
			})
		})
	}
}

func TestProxyConcurrentDirectConfirmationAndPromotion(t *testing.T) {
	const table = uint64(32)
	rows := newTestRows(1, 2, 3, 4, 5, 6, 7, 8)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		representative, peer := newTestTxnID(1), newTestTxnID(2)
		other := newTestTxnID(5)
		shared := newTestRowSharedOptions()
		bypass := shared
		bypass.BypassLocalProxy = true
		unlock := func(s *service, id []byte) {
			t.Helper()
			require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
		}
		_, err := owner.Lock(ctx, table, rows, other, shared)
		require.NoError(t, err)
		unlock(owner, other)
		for _, id := range [][]byte{representative, peer} {
			for _, row := range rows {
				_, err = client.Lock(ctx, table, [][]byte{row}, id, shared)
				require.NoError(t, err)
			}
			defer unlock(client, id)
		}
		// Confirm the representative while a cache-only peer still needs it,
		// then confirm that peer so promotion can detach the live cohort.
		for _, id := range [][]byte{representative, peer} {
			_, err = client.Lock(ctx, table, rows, id, bypass)
			require.NoError(t, err)
		}
		proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
		local := owner.tableGroups.get(0, table).(*localLockTable)
		cohorts := make([]*sharedOps, 0, len(rows))
		func() {
			proxy.mu.RLock()
			defer proxy.mu.RUnlock()
			for _, row := range rows {
				ops := proxy.mu.holders[string(row)]
				require.Len(t, proxy.mu.directOwnerConfirmed[string(row)], 2)
				require.Equal(t, representative, proxy.mu.currentHolder[string(row)])
				cohorts = append(cohorts, ops)
			}
		}()

		// A direct batch's successful callback updates the peer's row ledger
		// while the representative independently detaches and promotes those
		// same cohorts. Start both without ordering their callbacks on txn.Lock.
		start := make(chan struct{})
		confirmed, promoted := make(chan error, 1), make(chan error, 1)
		waitCtx, stop := context.WithCancel(ctx)
		go func() {
			defer close(confirmed)
			<-start
			_, err := client.Lock(waitCtx, table, rows, peer, bypass)
			confirmed <- err
		}()
		go func() {
			defer close(promoted)
			<-start
			_, err := client.Lock(waitCtx, table, rows, representative, newTestRowExclusiveOptions())
			promoted <- err
		}()
		defer func() {
			stop()
			for range confirmed {
			}
			for range promoted {
			}
		}()
		close(start)
		require.NoError(t, <-confirmed)
		require.NoError(t, waitLocalWaiters(local, rows[0], 1))
		func() {
			proxy.mu.RLock()
			defer proxy.mu.RUnlock()
			require.Zero(t, proxy.mu.cachedEntries)
			require.Empty(t, proxy.mu.cachedTxnEntries)
			require.Empty(t, proxy.mu.holders)
			for _, ops := range cohorts {
				require.Empty(t, proxy.mu.directOwnerConfirmed[string(ops.key)])
				require.Empty(t, ops.txns)
			}
		}()
		unlock(client, peer)
		select {
		case err := <-promoted:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("promotion did not complete after the direct peer unlocked")
		}
		unlock(client, representative)
		for _, row := range rows {
			checkLock(t, local, row, nil, nil, nil)
		}
	}, withProxyTestTxnIter("client"))
}

func TestProxyPromotionPreservesCacheOnlySurvivors(t *testing.T) {
	const table = uint64(33)
	for _, directPeer := range []bool{false, true} {
		name := "two-cache-only"
		if directPeer {
			name = "direct-and-cache-only"
		}
		t.Run(name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx := t.Context()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				rows := newTestRows(1)
				leader, peer, cached, representative := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4)
				other := newTestTxnID(5)
				shared := newTestRowSharedOptions()
				unlock := func(s *service, id []byte) {
					t.Helper()
					require.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{}))
				}
				_, err := owner.Lock(ctx, table, rows, other, shared)
				require.NoError(t, err)
				unlock(owner, other)
				for _, id := range [][]byte{leader, peer, cached, representative} {
					_, err = client.Lock(ctx, table, rows, id, shared)
					require.NoError(t, err)
					defer unlock(client, id)
				}
				if directPeer {
					bypass := shared
					bypass.BypassLocalProxy = true
					_, err = client.Lock(ctx, table, rows, peer, bypass)
					require.NoError(t, err)
				}
				unlock(client, leader)
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				_, err = client.Lock(ctx, table, rows, representative, newTestRowExclusiveOptions())
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Equal(t, representative, proxy.mu.currentHolder[string(rows[0])])
					require.Equal(t, 3, proxy.mu.cachedEntries)
					require.Len(t, proxy.mu.holders[string(rows[0])].txns, 3)
				}()
				// The owner's representative must still hand off to the cache-only
				// survivor so an exclusive owner cannot enter before that unlock.
				unlock(client, representative)
				unlock(client, peer)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				checkLock(t, local, rows[0], [][]byte{cached}, nil, nil)
				write := newTestRowExclusiveOptions()
				write.Policy = pb.WaitPolicy_FastFail
				_, err = owner.Lock(ctx, table, rows, other, write)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
				unlock(owner, other)
				unlock(client, cached)
				checkLock(t, local, rows[0], nil, nil, nil)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Zero(t, proxy.mu.cachedEntries)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Empty(t, proxy.mu.holders)
				}()
			})
		})
	}
}

type failedDirectProxyLockTable struct {
	immediateProxyLockTable
}

func (t *failedDirectProxyLockTable) lock(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	opts LockOptions,
	cb func(pb.Result, error),
) {
	if opts.shared == nil {
		cb(pb.Result{}, errors.New("injected direct batch failure"))
		return
	}
	t.immediateProxyLockTable.lock(ctx, txn, rows, opts, cb)
}

func TestHandoffReplacementConsidersFailedOwnerAttempt(t *testing.T) {
	ctx := t.Context()
	remote := &failedDirectProxyLockTable{immediateProxyLockTable{
		bind: pb.LockTable{ServiceID: "remote", Table: 30, Valid: true, Version: 1},
	}}
	proxy := newLockTableProxy("local", remote, getLogger("")).(*localLockTableProxy)
	leader := newActiveTxn([]byte("leader"), "leader", newFixedSlicePool(8), "")
	clean := newActiveTxn([]byte("clean"), "clean", newFixedSlicePool(8), "")
	attempted := newActiveTxn([]byte("attempted"), "attempted", newFixedSlicePool(8), "")
	t.Cleanup(func() {
		reuse.Free(leader, nil)
		reuse.Free(clean, nil)
		reuse.Free(attempted, nil)
	})
	rows := [][]byte{{1}, {2}}
	shared := LockOptions{LockOptions: newTestRowSharedOptions()}
	for _, txn := range []*activeTxn{leader, clean, attempted} {
		txn.Lock()
		proxy.lock(ctx, txn, rows[:1], shared, func(_ pb.Result, err error) { require.NoError(t, err) })
		txn.Unlock()
	}

	attempted.Lock()
	var directErr error
	proxy.lock(ctx, attempted, rows, shared, func(_ pb.Result, err error) { directErr = err })
	attempted.Unlock()
	require.Error(t, directErr)

	proxy.mu.Lock()
	ops := proxy.mu.holders[string(rows[0])]
	require.True(t, ops.hasOwnerAttempt(attempted))
	replacement, found := proxy.handoffReplacement(leader, ops)
	require.True(t, found)
	require.Equal(t, clean.txnID, replacement)
	ops.remove(attempted)
	require.False(t, ops.hasOwnerAttempt(attempted))
	proxy.mu.Unlock()
}

func TestSharedOpsDonePrunesOwnerAttempts(t *testing.T) {
	txn := newActiveTxn([]byte("canceled"), "canceled", newFixedSlicePool(8), "")
	t.Cleanup(func() { reuse.Free(txn, nil) })
	w := acquireWaiter(pb.WaitTxn{TxnID: txn.txnID}, "test done compaction", getLogger(""))
	defer w.close("test done compaction", getLogger(""))
	ops := &sharedOps{
		txns:    []*activeTxn{txn},
		waiters: []*waiter{w},
	}
	ops.markOwnerAttempt(txn)

	// A non-blocking waiter cannot be notified, so done compacts its
	// registration away even when the cached acquisition itself succeeded.
	ops.done(pb.Result{SharedRow: true}, nil, getLogger(""))
	require.Empty(t, ops.txns)
	require.Empty(t, ops.waiters)
	require.Empty(t, ops.ownerAttempts)
}

func TestHandoffDeduplicatesSourceLedger(t *testing.T) {
	const table = uint64(22)
	for _, staged := range []bool{false, true} {
		name := "ordinary"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
				ctx := t.Context()
				owner := ss[0]
				source, target := newTestTxnID(1), newTestTxnID(2)
				rows := newTestRows(100, 101)
				shared := newTestRowSharedOptions()
				_, err := owner.Lock(ctx, table, rows, source, shared)
				require.NoError(t, err)
				defer func() { require.NoError(t, owner.Unlock(ctx, source, timestamp.Timestamp{})) }()
				_, err = owner.Lock(ctx, table, rows[:1], target, shared)
				require.NoError(t, err)
				defer func() { require.NoError(t, owner.Unlock(ctx, target, timestamp.Timestamp{})) }()
				// Seed a repeated ledger row as an older handoff could have done.
				bind := owner.tableGroups.get(0, table).getBind()
				txn := owner.activeTxnHolder.getActiveTxn(source, false, "")
				txn.Lock()
				err = txn.lockAdded(bind.Group, bind, rows[1:], owner.logger)
				txn.Unlock()
				require.NoError(t, err)

				request := pb.UnlockRequest{TxnID: source, Mutations: []pb.ExtraMutation{
					{Key: rows[0], ReplaceTo: target},
					{Key: rows[1], ReplaceTo: target},
				}}
				if staged {
					require.NoError(t, owner.unlockRemoteTable(ctx, bind, request))
				} else {
					require.NoError(t, owner.Unlock(ctx, source, timestamp.Timestamp{}, request.Mutations...))
				}
				requireOwnerLedgerRows(t, owner, table, target, rows)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				for _, row := range rows {
					checkLock(t, local, row, [][]byte{target}, nil, nil)
				}
				require.NoError(t, owner.Unlock(ctx, target, timestamp.Timestamp{}))
				for _, row := range rows {
					checkLock(t, local, row, nil, nil, nil)
				}
			})
		})
	}
}

func requireOwnerLedgerRows(t *testing.T, owner *service, table uint64, id []byte, expected [][]byte) {
	t.Helper()
	txn := owner.activeTxnHolder.getActiveTxn(id, false, "")
	require.NotNil(t, txn)
	txn.RLock()
	defer txn.RUnlock()
	hold := txn.lockHolders[0]
	require.NotNil(t, hold)
	keys := hold.tableKeys[table]
	require.NotNil(t, keys)
	snapshot := keys.slice()
	defer snapshot.unref()
	var rows [][]byte
	snapshot.iter(func(row []byte) bool {
		rows = append(rows, row)
		return true
	})
	require.ElementsMatch(t, expected, rows)
}

func TestProxyMixedLocksUnrelatedExclusiveRow(t *testing.T) {
	const table = uint64(23)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		cached := [][]byte{[]byte("100")}
		batch := [][]byte{[]byte("101"), []byte("102")}
		unrelated := [][]byte{[]byte("999")}
		leader, follower, writer := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		shared := newTestRowSharedOptions()
		exclusive := newTestRowExclusiveOptions()
		exclusive.Policy = pb.WaitPolicy_FastFail
		unlock := func(s *service, id []byte) {
			require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
		}

		_, err := owner.Lock(ctx, table, cached, writer, shared)
		require.NoError(t, err)
		defer unlock(owner, writer)
		unlock(owner, writer)
		local := owner.tableGroups.get(0, table).(*localLockTable)
		_, err = client.Lock(ctx, table, cached, leader, shared)
		require.NoError(t, err)
		defer unlock(client, leader)
		_, err = client.Lock(ctx, table, cached, follower, shared)
		require.NoError(t, err)
		defer unlock(client, follower)

		_, err = client.Lock(ctx, table, batch, leader, shared)
		require.NoError(t, err)
		// An exclusive request that overlaps the active cache cohort still fails.
		_, err = client.Lock(ctx, table, cached, leader, newTestRowExclusiveOptions())
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		_, err = client.Lock(ctx, table, unrelated, leader, newTestRowExclusiveOptions())
		require.NoError(t, err)
		_, err = owner.Lock(ctx, table, unrelated, writer, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		unlock(owner, writer)

		require.NoError(t, client.Unlock(ctx, leader, timestamp.Timestamp{PhysicalTime: 100}))
		checkLock(t, local, cached[0], [][]byte{follower}, nil, nil)
		_, err = owner.Lock(ctx, table, cached, writer, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		unlock(owner, writer)
		_, err = owner.Lock(ctx, table, append(batch, unrelated...), writer, exclusive)
		require.NoError(t, err)
		unlock(owner, writer)
		unlock(client, follower)
		_, err = owner.Lock(ctx, table, cached, writer, exclusive)
		require.NoError(t, err)
	})
}

type handoffPrepareGate struct {
	activeTxnHolder
	beforePrepare func()
}

func (h handoffPrepareGate) prepareHandoffTxn(id []byte, remoteService string) (activeTxnEntry, bool) {
	h.beforePrepare()
	return h.activeTxnHolder.prepareHandoffTxn(id, remoteService)
}

func TestHandoffRechecksRowsAfterDirectAcquire(t *testing.T) {
	const table = uint64(24)
	runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner := ss[0]
		source, target := newTestTxnID(1), newTestTxnID(2)
		rows := newTestRows(100, 101)
		shared := newTestRowSharedOptions()
		_, err := owner.Lock(ctx, table, rows, source, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, owner.Unlock(ctx, source, timestamp.Timestamp{})) }()
		_, err = owner.Lock(ctx, table, rows[:1], target, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, owner.Unlock(ctx, target, timestamp.Timestamp{})) }()
		local := owner.tableGroups.get(0, table).(*localLockTable)
		request := pb.UnlockRequest{TxnID: source, Mutations: []pb.ExtraMutation{
			{Key: rows[0], ReplaceTo: target},
			{Key: rows[1], ReplaceTo: target},
		}}
		preparing, resume := make(chan struct{}), make(chan struct{})
		local.txnHolder = handoffPrepareGate{
			activeTxnHolder: owner.activeTxnHolder,
			beforePrepare: func() {
				close(preparing)
				<-resume
			},
		}
		done := make(chan error, 1)
		go func() {
			done <- owner.unlockRemoteTable(ctx, local.bind, request)
			close(done)
		}()
		resumeOnce := sync.OnceFunc(func() { close(resume) })
		defer func() {
			resumeOnce()
			for range done {
			}
		}()
		select {
		case <-preparing:
		case <-ctx.Done():
			t.Fatal("handoff did not reach target preparation")
		}
		_, err = owner.Lock(ctx, table, rows[1:], target, shared)
		require.NoError(t, err)
		resumeOnce()
		require.ErrorIs(t, <-done, ErrLockTimeout)
		requireOwnerLedgerRows(t, owner, table, target, rows)
		for _, row := range rows {
			checkLock(t, local, row, [][]byte{source, target}, nil, nil)
		}

		local.txnHolder = owner.activeTxnHolder
		require.NoError(t, owner.unlockRemoteTable(ctx, local.bind, request))
		requireOwnerLedgerRows(t, owner, table, target, rows)
		for _, row := range rows {
			checkLock(t, local, row, [][]byte{target}, nil, nil)
		}
	})
}

func TestProxyExclusiveReentryDoesNotShare(t *testing.T) {
	const table = uint64(25)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		rows := [][]byte{{1}}
		seed, leader, follower := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		exclusive := newTestRowExclusiveOptions()
		shared := newTestRowSharedOptions()
		shared.Policy = pb.WaitPolicy_FastFail

		_, err := owner.Lock(ctx, table, rows, seed, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, owner.Unlock(t.Context(), seed, timestamp.Timestamp{})) }()
		require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))

		_, err = client.Lock(ctx, table, rows, leader, exclusive)
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Unlock(t.Context(), leader, timestamp.Timestamp{})) }()
		_, err = client.Lock(ctx, table, rows, leader, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Unlock(t.Context(), follower, timestamp.Timestamp{})) }()
		_, err = client.Lock(ctx, table, rows, follower, shared)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)

		require.NoError(t, client.Unlock(ctx, leader, timestamp.Timestamp{}))
		_, err = client.Lock(ctx, table, rows, follower, shared)
		require.NoError(t, err)
	})
}

func TestProxyCoveringRangeRetainsSecondReader(t *testing.T) {
	const table = uint64(26)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		rangeReader, first, second, writer := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4)
		point := [][]byte{{1}}
		shared := newTestRowSharedOptions()
		sharedRange := shared
		sharedRange.Granularity = pb.Granularity_Range
		exclusive := newTestRowExclusiveOptions()
		exclusive.Policy = pb.WaitPolicy_FastFail

		_, err := owner.Lock(ctx, table, [][]byte{{0}, {3}}, rangeReader, sharedRange)
		require.NoError(t, err)
		defer func() { require.NoError(t, owner.Unlock(t.Context(), rangeReader, timestamp.Timestamp{})) }()
		_, err = client.Lock(ctx, table, point, first, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Unlock(t.Context(), first, timestamp.Timestamp{})) }()
		_, err = client.Lock(ctx, table, point, second, shared)
		require.NoError(t, err)
		defer func() { require.NoError(t, client.Unlock(t.Context(), second, timestamp.Timestamp{})) }()

		require.NoError(t, client.Unlock(ctx, first, timestamp.Timestamp{}))
		require.NoError(t, owner.Unlock(ctx, rangeReader, timestamp.Timestamp{}))
		defer func() { require.NoError(t, owner.Unlock(t.Context(), writer, timestamp.Timestamp{})) }()
		_, err = owner.Lock(ctx, table, point, writer, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
		require.NoError(t, client.Unlock(ctx, second, timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, table, point, writer, exclusive)
		require.NoError(t, err)
	})
}

type pinningProxyLockTable struct {
	*blockingProxyLockTable
	calls atomic.Int32
}

type immediateProxyLockTable struct {
	bind pb.LockTable
}

func (t *immediateProxyLockTable) lock(
	_ context.Context,
	txn *activeTxn,
	rows [][]byte,
	opts LockOptions,
	cb func(pb.Result, error),
) {
	txn.remoteInFlight++
	txn.Unlock()
	txn.Lock()
	txn.finishRemoteLock()
	if err := txn.recordRemoteLocks(t.bind, rows, getLogger(""), true, opts.ExactRows); err != nil {
		cb(pb.Result{}, err)
		return
	}
	result := pb.Result{}
	if opts.Mode == pb.LockMode_Shared {
		result.SharedRow = len(rows) == 1
	}
	cb(result, nil)
}

func (t *immediateProxyLockTable) getBind() pb.LockTable {
	return t.bind
}

func (t *immediateProxyLockTable) close(closeReason) {}

func (t *immediateProxyLockTable) unlock(*activeTxn, *cowSlice, timestamp.Timestamp, ...pb.ExtraMutation) {
}

func (t *immediateProxyLockTable) getLock(context.Context, []byte, pb.WaitTxn, func(Lock)) error {
	return nil
}

func (t *immediateProxyLockTable) getLockHolder(context.Context, []byte) (pb.WaitTxn, bool, error) {
	return pb.WaitTxn{}, false, nil
}

func (t *pinningProxyLockTable) lock(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	opts LockOptions,
	cb func(pb.Result, error),
) {
	txn.remoteInFlight++
	txn.Unlock()
	call := t.calls.Add(1)
	if call == 1 {
		close(t.started)
		select {
		case <-t.release:
		case <-ctx.Done():
			txn.Lock()
			txn.finishRemoteLock()
			cb(pb.Result{}, ctx.Err())
			return
		}
	}
	txn.Lock()
	txn.finishRemoteLock()
	result := pb.Result{}
	if opts.Mode == pb.LockMode_Shared {
		result.SharedRow = len(rows) == 1
	}
	cb(result, nil)
}

func TestProxyExclusiveBatchPinsOwnerBeforeConcurrentSharedRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	remote := &pinningProxyLockTable{
		blockingProxyLockTable: &blockingProxyLockTable{
			bind:    pb.LockTable{ServiceID: "remote", Table: 27, Valid: true, Version: 1},
			started: make(chan struct{}),
			release: make(chan struct{}),
		},
	}
	proxy := newLockTableProxy("local", remote, getLogger("")).(*localLockTableProxy)
	rows := [][]byte{{1}, {2}}
	upgrader := newActiveTxn([]byte("upgrader"), "upgrader", newFixedSlicePool(8), "")
	follower := newActiveTxn([]byte("follower"), "follower", newFixedSlicePool(8), "")
	t.Cleanup(func() {
		reuse.Free(upgrader, nil)
		reuse.Free(follower, nil)
	})
	exclusive := LockOptions{LockOptions: newTestRowExclusiveOptions()}
	shared := LockOptions{LockOptions: newTestRowSharedOptions()}

	batchDone := make(chan error, 1)
	go func() {
		upgrader.Lock()
		defer upgrader.Unlock()
		proxy.lock(ctx, upgrader, rows, exclusive, func(_ pb.Result, err error) {
			batchDone <- err
		})
	}()
	select {
	case <-remote.started:
	case <-ctx.Done():
		t.Fatal("exclusive batch did not enter the owner")
	}

	upgrader.Lock()
	proxy.lock(ctx, upgrader, rows[1:], shared, func(_ pb.Result, err error) {
		require.NoError(t, err)
	})
	hold := upgrader.getHoldLocksLocked(0)
	require.Equal(t, proxyRouteOwner, hold.proxyRoutes[27])
	proxy.mu.RLock()
	_, cached := proxy.mu.holders[string(rows[1])]
	proxy.mu.RUnlock()
	require.False(t, cached, "in-flight X must not publish a cached S representative")
	upgrader.Unlock()

	// A separate ordinary reader may use the cache, but it must be its own
	// cohort. The in-flight exclusive transaction remains owner-routed.
	follower.Lock()
	proxy.lock(ctx, follower, rows[1:], shared, func(_ pb.Result, err error) {
		require.NoError(t, err)
	})
	follower.Unlock()
	proxy.mu.RLock()
	ops := proxy.mu.holders[string(rows[1])]
	require.Len(t, ops.txns, 1)
	require.Equal(t, follower, ops.txns[0])
	proxy.mu.RUnlock()

	close(remote.release)
	require.NoError(t, <-batchDone)
	upgrader.Lock()
	upgrader.Unlock()
}

func TestProxyUnrelatedCachedReaderDoesNotBlockSoleHolderUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	remote := &immediateProxyLockTable{bind: pb.LockTable{ServiceID: "remote", Table: 28, Valid: true, Version: 1}}
	proxy := newLockTableProxy("local", remote, getLogger("")).(*localLockTableProxy)
	reader := newActiveTxn([]byte("reader"), "reader", newFixedSlicePool(8), "")
	peer := newActiveTxn([]byte("peer"), "peer", newFixedSlicePool(8), "")
	probe := newActiveTxn([]byte("probe"), "probe", newFixedSlicePool(8), "")
	t.Cleanup(func() {
		reuse.Free(reader, nil)
		reuse.Free(peer, nil)
		reuse.Free(probe, nil)
	})
	rows := [][]byte{{1}, {2}}
	shared := LockOptions{LockOptions: newTestRowSharedOptions()}
	exclusive := LockOptions{LockOptions: newTestRowExclusiveOptions()}

	reader.Lock()
	proxy.lock(ctx, reader, rows[:1], shared, func(_ pb.Result, err error) { require.NoError(t, err) })
	proxy.lock(ctx, reader, rows[1:], shared, func(_ pb.Result, err error) { require.NoError(t, err) })
	reader.Unlock()
	proxy.mu.Lock()
	proxy.mu.currentHolder[string(rows[0])] = reader.txnID
	proxy.mu.currentHolder[string(rows[1])] = reader.txnID
	proxy.mu.Unlock()
	peer.Lock()
	proxy.lock(ctx, peer, rows[:1], shared, func(_ pb.Result, err error) { require.NoError(t, err) })
	peer.Unlock()

	reader.Lock()
	proxy.lock(ctx, reader, rows[1:], exclusive, func(_ pb.Result, err error) { require.NoError(t, err) })
	hold := reader.getHoldLocksLocked(0)
	require.Equal(t, proxyRouteMixed, hold.proxyRoutes[28])
	reader.Unlock()
	proxy.mu.RLock()
	row1 := proxy.mu.holders[string(rows[0])]
	_, row2Cached := proxy.mu.holders[string(rows[1])]
	proxy.mu.RUnlock()
	require.NotNil(t, row1)
	require.Len(t, row1.txns, 2, "the unrelated cached key must retain both readers")
	require.False(t, row2Cached, "the upgraded key must be detached before owner routing")

	probe.Lock()
	proxy.lock(ctx, probe, rows[1:], shared, func(_ pb.Result, err error) { require.NoError(t, err) })
	probe.Unlock()
}

func TestProxySharedRangeDoesNotDowngradeExclusivePointOrRange(t *testing.T) {
	runtime.RunTest("", func(rt runtime.Runtime) {
		lt := newLocalLockTable(
			pb.LockTable{Table: 29, ServiceID: "owner"},
			nil,
			nil,
			rt.Clock(),
			nil,
			getLogger(""),
		).(*localLockTable)
		txn := newActiveTxn([]byte("txn"), "txn", newFixedSlicePool(8), "")
		t.Cleanup(func() { reuse.Free(txn, nil) })
		txn.Lock()
		defer txn.Unlock()
		start, end := []byte{1}, []byte{2}
		exclusive := &lockContext{
			ctx:     context.Background(),
			txn:     txn,
			waitTxn: pb.WaitTxn{TxnID: txn.txnID},
			opts:    LockOptions{LockOptions: newTestRangeExclusiveOptions()},
		}
		lt.mu.Lock()
		_, _, err := lt.addRangeLockLocked(exclusive, start, end)
		lt.mu.Unlock()
		require.NoError(t, err)
		lt.mu.RLock()
		first, ok := lt.mu.store.Get(start)
		lt.mu.RUnlock()
		require.True(t, ok)
		require.True(t, first.holders.contains(txn.txnID))
		shared := &lockContext{
			ctx:     context.Background(),
			txn:     txn,
			waitTxn: pb.WaitTxn{TxnID: txn.txnID},
			opts:    LockOptions{LockOptions: newTestRangeSharedOptions()},
		}
		lt.mu.Lock()
		_, _, err = lt.addRangeLockLocked(shared, start, end)
		lt.mu.Unlock()
		require.NoError(t, err)
		lt.mu.RLock()
		lockStart, okStart := lt.mu.store.Get(start)
		lockEnd, okEnd := lt.mu.store.Get(end)
		lt.mu.RUnlock()
		require.True(t, okStart)
		require.True(t, okEnd)
		require.False(t, lockStart.isShared(), "shared range merge downgraded the existing exclusive range start")
		require.False(t, lockEnd.isShared(), "shared range merge downgraded the existing exclusive range end")

		// A wider shared range overlapping an exclusive lock must also widen to
		// exclusive rather than downgrading or rejecting the transaction's own
		// metadata range escalation.
		wideStart, wideEnd := []byte{0}, []byte{3}
		lt.mu.Lock()
		_, _, err = lt.addRangeLockLocked(shared, wideStart, wideEnd)
		lt.mu.Unlock()
		require.NoError(t, err)
		lt.mu.RLock()
		wideStartLock, okWideStart := lt.mu.store.Get(wideStart)
		wideEndLock, okWideEnd := lt.mu.store.Get(wideEnd)
		lt.mu.RUnlock()
		require.True(t, okWideStart)
		require.True(t, okWideEnd)
		require.False(t, wideStartLock.isShared(), "wider shared range merge downgraded the existing exclusive range start")
		require.False(t, wideEndLock.isShared(), "wider shared range merge downgraded the existing exclusive range end")
	})
}

func TestSharedRangeDisjointExclusiveRemainsShared(t *testing.T) {
	t.Run("disjoint-point", func(t *testing.T) {
		runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
			ctx := t.Context()
			owner := ss[0]
			const table = uint64(31)
			txn1, txn2 := newTestTxnID(1), newTestTxnID(2)
			defer func() {
				require.NoError(t, owner.Unlock(context.Background(), txn2, timestamp.Timestamp{}))
				require.NoError(t, owner.Unlock(context.Background(), txn1, timestamp.Timestamp{}))
			}()

			// Exclusive point at {5} is strictly disjoint from shared range [{1}, {4}].
			_, err := owner.Lock(ctx, table, [][]byte{{5}}, txn1, newTestRowExclusiveOptions())
			require.NoError(t, err)
			_, err = owner.Lock(ctx, table, [][]byte{{1}, {4}}, txn1, newTestRangeSharedOptions())
			require.NoError(t, err)

			local := owner.tableGroups.get(0, table).(*localLockTable)
			local.mu.RLock()
			startLock, okStart := local.mu.store.Get([]byte{1})
			endLock, okEnd := local.mu.store.Get([]byte{4})
			pointLock, okPoint := local.mu.store.Get([]byte{5})
			local.mu.RUnlock()
			require.True(t, okStart && okEnd && okPoint)
			require.True(t, startLock.isShared(), "disjoint exclusive point leaked exclusivity into shared range start")
			require.True(t, endLock.isShared(), "disjoint exclusive point leaked exclusivity into shared range end")
			require.False(t, pointLock.isShared(), "disjoint exclusive point must remain exclusive")

			// Another reader must still be able to share the range [{1}, {4}].
			sharedFast := newTestRowSharedOptions()
			sharedFast.Policy = pb.WaitPolicy_FastFail
			_, err = owner.Lock(ctx, table, [][]byte{{2}}, txn2, sharedFast)
			require.NoError(t, err)
		})
	})

	t.Run("disjoint-range", func(t *testing.T) {
		runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
			ctx := t.Context()
			owner := ss[0]
			const table = uint64(32)
			txn1 := newTestTxnID(1)
			defer func() { require.NoError(t, owner.Unlock(context.Background(), txn1, timestamp.Timestamp{})) }()

			_, err := owner.Lock(ctx, table, [][]byte{{5}, {8}}, txn1, newTestRangeExclusiveOptions())
			require.NoError(t, err)
			_, err = owner.Lock(ctx, table, [][]byte{{1}, {4}}, txn1, newTestRangeSharedOptions())
			require.NoError(t, err)

			local := owner.tableGroups.get(0, table).(*localLockTable)
			local.mu.RLock()
			s1, ok1 := local.mu.store.Get([]byte{1})
			e1, ok2 := local.mu.store.Get([]byte{4})
			s2, ok3 := local.mu.store.Get([]byte{5})
			e2, ok4 := local.mu.store.Get([]byte{8})
			local.mu.RUnlock()
			require.True(t, ok1 && ok2 && ok3 && ok4)
			require.True(t, s1.isShared() && e1.isShared(), "disjoint exclusive range leaked exclusivity into shared range")
			require.False(t, s2.isShared() || e2.isShared(), "disjoint exclusive range must remain exclusive")
		})
	})

	t.Run("overlapping-point-control", func(t *testing.T) {
		runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
			ctx := t.Context()
			owner := ss[0]
			const table = uint64(33)
			txn1 := newTestTxnID(1)
			defer func() { require.NoError(t, owner.Unlock(context.Background(), txn1, timestamp.Timestamp{})) }()

			// Overlapping exclusive point {2} inside [{1}, {4}] must widen the merged range to exclusive.
			_, err := owner.Lock(ctx, table, [][]byte{{2}}, txn1, newTestRowExclusiveOptions())
			require.NoError(t, err)
			_, err = owner.Lock(ctx, table, [][]byte{{1}, {4}}, txn1, newTestRangeSharedOptions())
			require.NoError(t, err)

			local := owner.tableGroups.get(0, table).(*localLockTable)
			local.mu.RLock()
			startLock, okStart := local.mu.store.Get([]byte{1})
			endLock, okEnd := local.mu.store.Get([]byte{4})
			_, okPoint := local.mu.store.Get([]byte{2})
			local.mu.RUnlock()
			require.True(t, okStart && okEnd)
			require.False(t, okPoint, "overlapping exclusive point should have been consumed into the merged range")
			require.False(t, startLock.isShared() || endLock.isShared(), "overlapping exclusive point must keep merged range exclusive")
		})
	})
}

func TestSharedPointOnRangeReleaseUnblocksPromotion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		point []byte
	}{
		{name: "lower-endpoint", point: []byte{1}},
		{name: "interior-point", point: []byte{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner := ss[0]
				const table = uint64(34)
				txn1, txn2 := newTestTxnID(1), newTestTxnID(2)
				defer func() {
					require.NoError(t, owner.Unlock(context.Background(), txn2, timestamp.Timestamp{}))
					require.NoError(t, owner.Unlock(context.Background(), txn1, timestamp.Timestamp{}))
				}()

				_, err := owner.Lock(ctx, table, [][]byte{{1}, {3}}, txn1, newTestRangeSharedOptions())
				require.NoError(t, err)
				_, err = owner.Lock(ctx, table, [][]byte{tc.point}, txn2, newTestRowSharedOptions())
				require.NoError(t, err)

				local := owner.tableGroups.get(0, table).(*localLockTable)
				promoted := make(chan error, 1)
				waitCtx, stop := context.WithCancel(ctx)
				go func() {
					defer close(promoted)
					_, err := owner.Lock(waitCtx, table, [][]byte{tc.point}, txn1, newTestRowExclusiveOptions())
					promoted <- err
				}()
				defer func() {
					stop()
					for range promoted {
					}
				}()

				require.NoError(t, waitLocalWaiters(local, []byte{3}, 1))
				require.NoError(t, owner.Unlock(ctx, txn2, timestamp.Timestamp{}))

				select {
				case err := <-promoted:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatalf("departing reader on %s failed to unblock range promotion", tc.name)
				}

				local.mu.RLock()
				startLock, okStart := local.mu.store.Get([]byte{1})
				endLock, okEnd := local.mu.store.Get([]byte{3})
				local.mu.RUnlock()
				require.True(t, okStart && okEnd)
				require.Equal(t, 1, endLock.holders.size())
				require.True(t, endLock.holders.contains(txn1))
				require.False(t, startLock.isShared(), "range start must be exclusive after promotion")
				require.False(t, endLock.isShared(), "range end must be exclusive after promotion")
			})
		})
	}

	t.Run("range-owner-unlocks-before-lower-endpoint-reader", func(t *testing.T) {
		runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, ss []*service) {
			ctx := t.Context()
			owner := ss[0]
			const table = uint64(35)
			txn1, txn2 := newTestTxnID(1), newTestTxnID(2)
			defer func() {
				require.NoError(t, owner.Unlock(context.Background(), txn2, timestamp.Timestamp{}))
				require.NoError(t, owner.Unlock(context.Background(), txn1, timestamp.Timestamp{}))
			}()

			// Also hold an unrelated row lock {9} on txn1 to verify unlock resets startKey
			// when releasing a shared range that still has another holder.
			_, err := owner.Lock(ctx, table, [][]byte{{1}, {3}}, txn1, newTestRangeSharedOptions())
			require.NoError(t, err)
			_, err = owner.Lock(ctx, table, [][]byte{{9}}, txn1, newTestRowExclusiveOptions())
			require.NoError(t, err)
			_, err = owner.Lock(ctx, table, [][]byte{{1}}, txn2, newTestRowSharedOptions())
			require.NoError(t, err)

			require.NoError(t, owner.Unlock(ctx, txn1, timestamp.Timestamp{}))
			local := owner.tableGroups.get(0, table).(*localLockTable)
			local.mu.RLock()
			_, okRow9 := local.mu.store.Get([]byte{9})
			endLock, okEnd := local.mu.store.Get([]byte{3})
			local.mu.RUnlock()
			require.False(t, okRow9)
			require.True(t, okEnd)
			require.Equal(t, 1, endLock.holders.size())
			require.True(t, endLock.holders.contains(txn2))

			require.NoError(t, owner.Unlock(ctx, txn2, timestamp.Timestamp{}))
			local.mu.RLock()
			_, okStartAfter := local.mu.store.Get([]byte{1})
			_, okEndAfter := local.mu.store.Get([]byte{3})
			local.mu.RUnlock()
			require.False(t, okStartAfter, "orphaned range-start left in store after last reader unlocked")
			require.False(t, okEndAfter, "range-end left in store after last reader unlocked")
		})
	})
}

func TestProxyOwnerWakesQueuedOrdinarySharedReadersTogether(t *testing.T) {
	const table = uint64(30)
	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx := t.Context()
		owner, client := ss[0], ss[1]
		client.cfg.EnableRemoteLocalProxy = true
		row := [][]byte{{1}}
		blocker, first, second := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		exclusive := newTestRowExclusiveOptions()
		shared := newTestRowSharedOptions()
		shared.BypassLocalProxy = true
		shared.Policy = pb.WaitPolicy_Wait

		_, err := owner.Lock(ctx, table, row, blocker, exclusive)
		require.NoError(t, err)
		local := owner.tableGroups.get(0, table).(*localLockTable)
		firstDone := make(chan error, 1)
		secondDone := make(chan error, 1)
		go func() {
			_, lockErr := client.Lock(ctx, table, row, first, shared)
			firstDone <- lockErr
		}()
		go func() {
			_, lockErr := client.Lock(ctx, table, row, second, shared)
			secondDone <- lockErr
		}()
		require.NoError(t, waitLocalWaiters(local, row[0], 2))
		require.NoError(t, owner.Unlock(ctx, blocker, timestamp.Timestamp{}))
		select {
		case err = <-firstDone:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("first shared waiter did not wake")
		}
		select {
		case err = <-secondDone:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("second shared waiter did not wake after first promotion")
		}
		require.NoError(t, client.Unlock(ctx, first, timestamp.Timestamp{}))
		require.NoError(t, client.Unlock(ctx, second, timestamp.Timestamp{}))
	}, withProxyTestTxnIter("client"))
}

type retryProxyLockTable struct {
	*blockingProxyLockTable
	attempts  atomic.Int32
	leaderErr error
}

func (r *retryProxyLockTable) lock(ctx context.Context, _ *activeTxn, _ [][]byte, _ LockOptions, cb func(pb.Result, error)) {
	if r.attempts.Add(1) == 1 {
		close(r.started)
		<-ctx.Done()
		cb(pb.Result{}, r.leaderErr)
		return
	}
	cb(pb.Result{SharedRow: true}, ctx.Err())
}

func TestProxyCancelledLeaderRetriesLiveFollower(t *testing.T) {
	for _, leaderErr := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(leaderErr.Error(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			leaderCtx, cancelLeader := context.WithCancel(ctx)
			defer cancelLeader()
			remote := &retryProxyLockTable{
				blockingProxyLockTable: &blockingProxyLockTable{
					bind:    pb.LockTable{ServiceID: "remote", Table: 1, Valid: true, Version: 1},
					started: make(chan struct{}),
				},
				leaderErr: leaderErr,
			}
			proxy := newLockTableProxy("local", remote, getLogger("")).(*localLockTableProxy)
			rows := [][]byte{[]byte("row")}
			opts := LockOptions{LockOptions: newTestRowSharedOptions()}
			first := newActiveTxn([]byte("first"), "first", newFixedSlicePool(4), "")
			t.Cleanup(func() { reuse.Free(first, nil) })
			second := newActiveTxn([]byte("second"), "second", newFixedSlicePool(4), "")
			t.Cleanup(func() { reuse.Free(second, nil) })
			firstDone := make(chan error, 1)
			secondDone := make(chan error, 1)
			lock := func(ctx context.Context, txn *activeTxn, done chan<- error) {
				txn.Lock()
				defer txn.Unlock()
				proxy.lock(ctx, txn, rows, opts, func(_ pb.Result, err error) { done <- err })
			}
			var wg sync.WaitGroup
			defer func() {
				cancel()
				wg.Wait()
			}()
			wg.Go(func() { lock(leaderCtx, first, firstDone) })
			select {
			case <-remote.started:
			case <-ctx.Done():
				t.Fatal("leader did not enter owner acquisition")
			}
			wg.Go(func() { lock(ctx, second, secondDone) })
			require.Eventually(t, func() bool {
				proxy.mu.Lock()
				defer proxy.mu.Unlock()
				ops := proxy.mu.holders[string(rows[0])]
				return ops != nil && len(ops.txns) == 2 && ops.waiters[1] != nil
			}, time.Second, time.Millisecond)
			cancelLeader()
			select {
			case err := <-firstDone:
				require.ErrorIs(t, err, leaderErr)
			case <-ctx.Done():
				t.Fatal("leader did not finish")
			}
			select {
			case err := <-secondDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("follower did not finish")
			}
			require.Equal(t, int32(2), remote.attempts.Load())
			require.NoError(t, ctx.Err())
		})
	}
}

func TestProxySharedCompletionSkipsCanceledDuplicate(t *testing.T) {
	reuse.RunReuseTests(func() {
		logger := getLogger("")
		txn := &activeTxn{txnID: []byte("same")}
		ops := &sharedOps{}
		ops.add("local", txn, false, logger)
		w := ops.add("local", txn, false, logger)
		defer w.close("test", logger)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, w.wait(ctx, logger).err, context.Canceled)
		ops.done(pb.Result{SharedRow: true}, nil, logger)
		require.Len(t, ops.txns, 1)
		require.Same(t, txn, ops.txns[0])
		require.Len(t, ops.waiters, 1)
	})
}

func TestProxyRetryAtOwnerMarksMixedAndReleasesOwnerGrant(t *testing.T) {
	const table = uint64(25)
	rows := [][]byte{[]byte("row")}
	blocker, leader, follower, rep, writer :=
		newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4), newTestTxnID(5)

	enableProxy := func(s *service) {
		if s.cfg.ServiceID == "client" {
			s.cfg.EnableRemoteLocalProxy = true
		}
	}

	runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		owner, client := ss[0], ss[1]
		shared := newTestRowSharedOptions()
		exclusive := newTestRowExclusiveOptions()
		unlock := func(s *service, id []byte) {
			require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
		}

		// Prime table binding on owner and client, then hold X on owner to stall leader.
		_, err := owner.Lock(ctx, table, rows, blocker, exclusive)
		require.NoError(t, err)
		blockerUnlocked := false
		defer func() {
			if !blockerUnlocked {
				unlock(owner, blocker)
			}
		}()
		local := owner.tableGroups.get(0, table).(*localLockTable)

		// Establish client's proxy table entry on another key so proxy is live.
		otherRows := [][]byte{[]byte("prime")}
		primeTxn := newTestTxnID(6)
		_, err = client.Lock(ctx, table, otherRows, primeTxn, shared)
		require.NoError(t, err)
		unlock(client, primeTxn)
		proxy := client.tableGroups.get(0, table).(*localLockTableProxy)

		leaderCtx, cancelLeader := context.WithCancel(ctx)
		defer cancelLeader()
		leaderDone := make(chan error, 1)
		go func() {
			_, lockErr := client.Lock(leaderCtx, table, rows, leader, shared)
			leaderDone <- lockErr
		}()
		require.NoError(t, waitLocalWaiters(local, rows[0], 1))

		followerDone := make(chan error, 1)
		go func() {
			_, lockErr := client.Lock(ctx, table, rows, follower, shared)
			followerDone <- lockErr
		}()
		require.Eventually(t, func() bool {
			proxy.mu.Lock()
			defer proxy.mu.Unlock()
			ops := proxy.mu.holders[string(rows[0])]
			return ops != nil && len(ops.txns) == 2 && ops.waiters[1] != nil
		}, 2*time.Second, time.Millisecond)

		// Cancel leader so follower receives errProxyRetryAtOwner and retries directly at owner.
		cancelLeader()
		require.ErrorIs(t, <-leaderDone, context.Canceled)
		unlock(client, leader)

		unlock(owner, blocker)
		blockerUnlocked = true
		require.NoError(t, <-followerDone)
		followerUnlocked := false
		defer func() {
			if !followerUnlocked {
				unlock(client, follower)
			}
		}()

		// Follower must hold direct S at owner and have upgraded route to proxyRouteMixed.
		checkLock(t, local, rows[0], [][]byte{follower}, nil, nil)
		ftxn := client.activeTxnHolder.getActiveTxn(follower, false, "")
		require.NotNil(t, ftxn)
		ftxn.Lock()
		route := ftxn.getHoldLocksLocked(0).proxyRoutes[table]
		ftxn.Unlock()
		require.Equal(t, proxyRouteMixed, route)

		// Third txn becomes the cached representative on the same row.
		_, err = client.Lock(ctx, table, rows, rep, shared)
		require.NoError(t, err)
		repUnlocked := false
		defer func() {
			if !repUnlocked {
				unlock(client, rep)
			}
		}()
		checkLock(t, local, rows[0], [][]byte{follower, rep}, nil, nil)

		// Follower re-requests S on the same row, then unlocks before representative.
		_, err = client.Lock(ctx, table, rows, follower, shared)
		require.NoError(t, err)
		unlock(client, follower)
		followerUnlocked = true

		// Owner must have released follower's direct S grant immediately while rep holds S.
		checkLock(t, local, rows[0], [][]byte{rep}, nil, nil)

		// Once rep unlocks, an exclusive FastFail lock at owner must succeed immediately.
		unlock(client, rep)
		repUnlocked = true
		fastX := newTestRowExclusiveOptions()
		fastX.Policy = pb.WaitPolicy_FastFail
		_, err = owner.Lock(ctx, table, rows, writer, fastX)
		require.NoError(t, err)
		unlock(owner, writer)
	}, withProxyTestTxnIter("client"), enableProxy)
}

func TestProxyCachedGrantMembershipPromotion(t *testing.T) {
	const table = uint64(34)
	for _, tc := range []struct {
		name string
		peer bool
	}{
		{name: "sole-cached-holder"},
		{name: "disjoint-cached-holder", peer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				rows := newTestRows(1, 2, 3, 4)
				upgrader, peer, probe := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
				shared := newTestRowSharedOptions()
				shared.Policy = pb.WaitPolicy_FastFail
				exclusive := newTestRowExclusiveOptions()
				exclusive.Policy = pb.WaitPolicy_FastFail
				unlock := func(s *service, id []byte) {
					t.Helper()
					require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
				}
				_, err := owner.Lock(ctx, table, rows[:1], probe, shared)
				require.NoError(t, err)
				unlock(owner, probe)

				_, err = client.Lock(ctx, table, rows[:1], upgrader, shared)
				require.NoError(t, err)
				defer unlock(client, upgrader)
				if tc.peer {
					_, err = client.Lock(ctx, table, rows[1:2], peer, shared)
					require.NoError(t, err)
					defer unlock(client, peer)
				}
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				route := func(id []byte) proxyRoute {
					txn := client.activeTxnHolder.getActiveTxn(id, false, "")
					require.NotNil(t, txn)
					txn.Lock()
					defer txn.Unlock()
					return txn.getHoldLocksLocked(0).proxyRoutes[table]
				}

				// An unrelated exclusive request must retain the caller's mixed
				// route until its existing shared registration can be detached.
				_, err = client.Lock(ctx, table, rows[2:3], upgrader, exclusive)
				require.NoError(t, err)
				mixedRoute := route(upgrader)
				_, err = client.Lock(ctx, table, rows[:1], upgrader, exclusive)
				require.NoError(t, err)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Zero(t, proxy.mu.cachedTxnEntries[string(upgrader)])
					require.NotContains(t, proxy.mu.holders, string(rows[0]))
					require.NotContains(t, proxy.mu.currentHolder, string(rows[0]))
					if tc.peer {
						require.Equal(t, 1, proxy.mu.cachedEntries)
						require.Equal(t, 1, proxy.mu.cachedTxnEntries[string(peer)])
						require.Equal(t, peer, proxy.mu.currentHolder[string(rows[1])])
					} else {
						require.Zero(t, proxy.mu.cachedEntries)
					}
				}()
				require.Equal(t, proxyRouteMixed, mixedRoute)
				require.Equal(t, proxyRouteOwner, route(upgrader))
				require.NoError(t, local.getLock(ctx, rows[0], pb.WaitTxn{}, func(lock Lock) {
					require.False(t, lock.isShared())
				}))

				// A failed shared request leaves a cached route with no registration.
				// Its disjoint exclusive request must use the owner-only route,
				// even while another transaction still has a cached grant.
				_, err = client.Lock(ctx, table, rows[:1], probe, shared)
				defer unlock(client, probe)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%v", err)
				require.Equal(t, proxyRouteCached, route(probe))
				_, err = client.Lock(ctx, table, rows[3:], probe, exclusive)
				require.NoError(t, err)
				require.Equal(t, proxyRouteOwner, route(probe))
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Zero(t, proxy.mu.cachedTxnEntries[string(probe)])
					require.NotContains(t, proxy.mu.holders, string(rows[3]))
					if tc.peer {
						require.Equal(t, 1, proxy.mu.cachedEntries)
						require.Equal(t, peer, proxy.mu.currentHolder[string(rows[1])])
					} else {
						require.Zero(t, proxy.mu.cachedEntries)
					}
				}()
			})
		})
	}
}

// pausedProxyHandoffTable holds the source's first owner unlock at the RPC
// boundary, after the proxy has published the pending handoff.
type pausedProxyHandoffTable struct {
	lockTable
	entered        chan struct{}
	release        chan struct{}
	unlockErr      error
	paused         atomic.Bool
	exclusiveCalls atomic.Int32
}

func (t *pausedProxyHandoffTable) unlockWithContext(
	ctx context.Context,
	txn *activeTxn,
	locks *cowSlice,
	commitTS timestamp.Timestamp,
	mutations ...pb.ExtraMutation,
) error {
	if t.paused.CompareAndSwap(false, true) {
		close(t.entered)
		select {
		case <-t.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		if t.unlockErr != nil {
			return t.unlockErr
		}
	}
	return t.lockTable.(contextUnlocker).unlockWithContext(ctx, txn, locks, commitTS, mutations...)
}

func (t *pausedProxyHandoffTable) lock(
	ctx context.Context,
	txn *activeTxn,
	rows [][]byte,
	options LockOptions,
	cb func(pb.Result, error),
) {
	if options.Mode == pb.LockMode_Exclusive {
		t.exclusiveCalls.Add(1)
	}
	t.lockTable.lock(ctx, txn, rows, options, cb)
}

func TestProxyPromotionDuringPendingHandoff(t *testing.T) {
	const table = uint64(36)
	lost := errors.New("handoff response lost")
	for _, tc := range []struct {
		name        string
		cachedOnly  bool
		partial     bool
		fastFail    bool
		rangeLock   bool
		cancel      bool
		deadline    bool
		unlockErr   error
		closeProxy  bool
		rebind      bool
		thirdReader string
	}{
		{name: "row-batch"},
		{name: "third-reader-before-handoff", thirdReader: "before-handoff"},
		{name: "third-reader-before-park", thirdReader: "before-park"},
		{name: "third-reader-after-park", thirdReader: "after-park"},
		{name: "third-reader-after-ack", thirdReader: "after-ack"},
		{name: "third-reader-uncertain-handoff", thirdReader: "uncertain", unlockErr: lost},
		{name: "range", rangeLock: true},
		{name: "cancellation", cancel: true},
		{name: "deadline", deadline: true},
		{name: "fast-fail", fastFail: true},
		{name: "cached-only", cachedOnly: true},
		{name: "partially-confirmed-batch", partial: true},
		{name: "rollback", unlockErr: resolverUnlockDeferred{}},
		{name: "uncertain-response", unlockErr: lost},
		{name: "close", closeProxy: true},
		{name: "bind-replacement", rebind: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				rows := newTestRows(1, 2)
				seed, leader, upgrader := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
				reader := newTestTxnID(4)
				shared := newTestRowSharedOptions()
				unlock := func(s *service, id []byte) {
					t.Helper()
					require.NoError(t, s.unlockWithContext(ctx, id, timestamp.Timestamp{}))
				}
				_, err := owner.Lock(ctx, table, rows, seed, shared)
				require.NoError(t, err)
				unlock(owner, seed)
				lockReader := func() {
					t.Helper()
					_, err := client.Lock(ctx, table, rows[:1], reader, shared)
					require.NoError(t, err)
				}
				// Register cleanup before any of the schedules can acquire R3.
				if tc.thirdReader != "" {
					defer unlock(client, reader)
				}
				for i, id := range [][]byte{leader, upgrader} {
					if tc.thirdReader == "before-handoff" && i == 1 {
						// R3 registers before P, so last-reader selection alone would
						// pick P. The clean cache-only reader must be preferred.
						lockReader()
					}
					for _, row := range rows {
						_, err := client.Lock(ctx, table, [][]byte{row}, id, shared)
						require.NoError(t, err)
					}
					defer unlock(client, id)
				}
				if !tc.cachedOnly {
					bypass := shared
					bypass.BypassLocalProxy = true
					directRows := rows
					if tc.partial {
						directRows = rows[:1]
					}
					_, err = client.Lock(ctx, table, directRows, upgrader, bypass)
					require.NoError(t, err)
				}
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				txn := client.activeTxnHolder.getActiveTxn(upgrader, false, "")
				require.NotNil(t, txn)

				// The keeper reads proxy.remote, so join it before installing the
				// gate and keep the gate installed until both requests have joined.
				require.NoError(t, client.remote.keeper.Close())
				remote := proxy.remote
				gate := &pausedProxyHandoffTable{
					lockTable: remote,
					entered:   make(chan struct{}),
					release:   make(chan struct{}),
					unlockErr: tc.unlockErr,
				}
				proxy.remote = gate
				resume := sync.OnceFunc(func() { close(gate.release) })
				released := make(chan error, 1)
				go func() {
					defer close(released)
					released <- client.unlockUnknownCommit(ctx, leader, timestamp.Timestamp{})
				}()
				defer func() {
					resume()
					for range released {
					}
					proxy.remote = remote
				}()
				select {
				case <-gate.entered:
				case <-ctx.Done():
					t.Fatal("release never reached the handoff RPC")
				}

				notifications := make(map[string]<-chan struct{}, len(rows))
				cohorts := make(map[string]*sharedOps, len(rows))
				checkPending := func() {
					t.Helper()
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Len(t, proxy.mu.handoffDone, len(rows))
					require.Len(t, proxy.mu.pendingRemoteHolders, len(rows))
					entries := 2 * len(rows)
					if tc.thirdReader == "before-handoff" {
						entries++
					}
					require.Equal(t, entries, proxy.mu.cachedEntries)
					for i, row := range rows {
						key := string(row)
						done := proxy.mu.handoffDone[key]
						require.NotNil(t, done)
						if previous := notifications[key]; previous != nil {
							require.Equal(t, previous, (<-chan struct{})(done))
						} else {
							notifications[key] = done
							cohorts[key] = proxy.mu.holders[key]
						}
						select {
						case <-done:
							t.Fatal("handoff notified before the RPC completed")
						default:
						}
						require.Equal(t, leader, proxy.mu.currentHolder[key])
						if tc.thirdReader == "before-handoff" && i == 0 {
							require.Equal(t, reader, proxy.mu.pendingRemoteHolders[key])
							require.Len(t, proxy.mu.holders[key].txns, 3)
						} else {
							require.Equal(t, upgrader, proxy.mu.pendingRemoteHolders[key])
							require.Len(t, proxy.mu.holders[key].txns, 2)
						}
						require.Equal(t, !tc.cachedOnly && (!tc.partial || i == 0), proxy.hasDirectOwnerConfirmedLocked(txn, key))
					}
				}
				checkPending()
				if tc.thirdReader == "before-park" {
					lockReader()
				}
				checkNotificationsClosed := func() {
					t.Helper()
					for row, done := range notifications {
						select {
						case <-done:
						default:
							t.Fatalf("handoff notification for %q remains open", row)
						}
					}
				}
				options := newTestRowExclusiveOptions()
				if tc.fastFail {
					options.Policy = pb.WaitPolicy_FastFail
				}
				if tc.rangeLock {
					options.Granularity = pb.Granularity_Range
				}
				var waitCtx context.Context
				var stop context.CancelFunc
				if tc.deadline {
					waitCtx, stop = context.WithTimeout(ctx, time.Second)
				} else {
					waitCtx, stop = context.WithCancel(ctx)
				}
				promoted := make(chan error, 1)
				go func() {
					defer close(promoted)
					_, err := client.Lock(waitCtx, table, rows, upgrader, options)
					promoted <- err
				}()
				defer func() {
					stop()
					resume()
					for range promoted {
					}
				}()
				result := func(ch <-chan error) error {
					t.Helper()
					select {
					case err := <-ch:
						return err
					case <-ctx.Done():
						t.Fatal("operation did not return")
						return ctx.Err()
					}
				}

				if !tc.fastFail && !tc.cachedOnly && !tc.partial {
					// A pinned transaction with no owner dispatch proves Lock is
					// waiting inside the proxy, rather than at the physical lock.
					require.Eventually(t, func() bool {
						if !txn.TryLock() {
							return false
						}
						defer txn.Unlock()
						return txn.handoffWaiters == 1 && txn.remoteInFlight == 0
					}, 3*time.Second, time.Millisecond)
					require.Zero(t, gate.exclusiveCalls.Load())
					if tc.thirdReader != "before-park" {
						checkPending()
					}
					if tc.thirdReader == "after-park" {
						lockReader()
					}
				}

				switch {
				case tc.cancel:
					stop()
					require.ErrorIs(t, result(promoted), context.Canceled)
				case tc.deadline:
					require.ErrorIs(t, result(promoted), context.DeadlineExceeded)
				case tc.fastFail:
					require.True(t, moerr.IsMoErrCode(result(promoted), moerr.ErrLockConflict))
				case tc.cachedOnly, tc.partial:
					require.True(t, moerr.IsMoErrCode(result(promoted), moerr.ErrNotSupported))
				case tc.closeProxy, tc.rebind:
					retired := make(chan struct{})
					go func() {
						defer close(retired)
						if tc.rebind {
							bind := proxy.getBind()
							bind.Version++
							client.handleBindChanged(bind)
						} else {
							proxy.close(closeReasonServiceClose)
						}
					}()
					defer func() {
						stop()
						resume()
						<-retired
					}()
					err := result(promoted)
					require.True(t, err == ErrLockTableBindChanged || moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
					select {
					case <-retired:
					case <-ctx.Done():
						t.Fatal("proxy retirement did not complete")
					}
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.True(t, proxy.mu.closed)
						require.Empty(t, proxy.mu.handoffDone)
					}()
					checkNotificationsClosed()
				}
				promotionReturned := tc.cancel || tc.deadline || tc.fastFail || tc.cachedOnly || tc.partial || tc.closeProxy || tc.rebind
				if promotionReturned {
					require.Zero(t, gate.exclusiveCalls.Load())
					if !tc.closeProxy && !tc.rebind {
						checkPending()
					}
					func() {
						txn.Lock()
						defer txn.Unlock()
						require.Zero(t, txn.handoffWaiters)
						require.Zero(t, txn.remoteInFlight)
					}()
				}

				if tc.thirdReader == "after-ack" {
					// Keep P parked after the acknowledgement removes the pending
					// marker, until R3 has acquired its lock.
					func() {
						txn.Lock()
						defer txn.Unlock()
						resume()
						err = result(released)
						checkNotificationsClosed()
						func() {
							proxy.mu.RLock()
							defer proxy.mu.RUnlock()
							require.Empty(t, proxy.mu.pendingRemoteHolders)
						}()
						lockReader()
					}()
				} else {
					resume()
					err = result(released)
					checkNotificationsClosed()
				}
				if tc.unlockErr != nil {
					require.ErrorIs(t, err, tc.unlockErr)
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						require.Empty(t, proxy.mu.handoffDone)
						if tc.unlockErr == lost {
							require.Len(t, proxy.mu.pendingRemoteHolders, len(rows))
						} else {
							require.Empty(t, proxy.mu.pendingRemoteHolders)
						}
					}()
					if tc.unlockErr == lost {
						require.True(t, moerr.IsMoErrCode(result(promoted), moerr.ErrNotSupported))
						require.Zero(t, gate.exclusiveCalls.Load())
						promotionReturned = true
						if tc.thirdReader == "uncertain" {
							lockReader()
							func() {
								proxy.mu.RLock()
								defer proxy.mu.RUnlock()
								require.Empty(t, proxy.mu.handoffDone)
								require.Equal(t, upgrader, proxy.mu.pendingRemoteHolders[string(rows[0])])
								require.Zero(t, proxy.mu.cachedTxnEntries[string(reader)])
							}()
							checkLock(t, local, rows[0], [][]byte{leader, upgrader, reader}, nil, nil)
							requireOwnerLedgerRows(t, owner, table, reader, rows[:1])
						}
					} else {
						// Rollback leaves the original grant in place. The
						// confirmed follower may now wait at the actual owner.
						require.NoError(t, waitLocalWaiters(local, rows[0], 1))
					}
					unlock(client, leader)
				} else {
					require.NoError(t, err)
				}
				if tc.thirdReader != "" && !promotionReturned {
					// Observe P at the owner while R3 still holds its S grant. A
					// return before that point is a failure, including ErrNotSupported.
					var earlyErr error
					var returned bool
					require.Eventually(t, func() bool {
						select {
						case earlyErr = <-promoted:
							returned = true
							return true
						default:
						}
						local.mu.RLock()
						defer local.mu.RUnlock()
						lock, ok := local.mu.store.Get(rows[0])
						return ok && lock.waiters.size() == 1
					}, 3*time.Second, time.Millisecond)
					require.NoError(t, earlyErr)
					require.False(t, returned, "exclusive promotion returned before the third reader released")
					require.EqualValues(t, 1, gate.exclusiveCalls.Load())
					func() {
						local.mu.RLock()
						defer local.mu.RUnlock()
						lock, ok := local.mu.store.Get(rows[0])
						require.True(t, ok)
						require.True(t, lock.isShared())
						require.Equal(t, 2, lock.holders.size())
						require.True(t, lock.holders.contains(upgrader))
						require.True(t, lock.holders.contains(reader))
						lock.waiters.iter(func(w *waiter) bool {
							require.Equal(t, upgrader, w.txn.TxnID)
							return true
						})
					}()
					requireOwnerLedgerRows(t, owner, table, reader, rows[:1])
					func() {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						if tc.thirdReader == "before-handoff" {
							require.Equal(t, reader, proxy.mu.currentHolder[string(rows[0])])
							require.Equal(t, 1, proxy.mu.cachedTxnEntries[string(reader)])
						} else {
							require.Zero(t, proxy.mu.cachedTxnEntries[string(reader)])
						}
					}()
				}
				if tc.thirdReader != "" {
					unlock(client, reader)
				}
				if !promotionReturned {
					require.NoError(t, result(promoted))
					require.EqualValues(t, 1, gate.exclusiveCalls.Load())
					for _, row := range rows {
						checkLock(t, local, row, [][]byte{upgrader}, nil, nil)
						require.NoError(t, local.getLock(ctx, row, pb.WaitTxn{}, func(lock Lock) {
							require.False(t, lock.isShared())
						}))
					}
				}
				func() {
					txn.Lock()
					defer txn.Unlock()
					require.Zero(t, txn.handoffWaiters)
					require.Zero(t, txn.remoteInFlight)
				}()
				unlock(client, upgrader)
				for _, row := range rows {
					checkLock(t, local, row, nil, nil, nil)
				}
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Empty(t, proxy.mu.handoffDone)
					require.Empty(t, proxy.mu.pendingRemoteHolders)
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
					require.Empty(t, proxy.mu.directOwnerConfirmed)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Zero(t, proxy.mu.cachedEntries)
					require.False(t, proxy.mu.releaseBusy)
					require.Nil(t, proxy.mu.releaseDone)
					for _, cohort := range cohorts {
						require.Zero(t, cohort.detachWaiters)
					}
				}()
			}, withProxyTestTxnIter("client"))
		})
	}
}

func TestProxyConcurrentPromotionsDuringPendingHandoff(t *testing.T) {
	const table = uint64(36)
	for _, tc := range []struct {
		name        string
		independent bool
		overlap     bool
		cancel      bool
		abort       bool
		closeTxn    bool
	}{
		{name: "split"},
		{name: "split-cancel", cancel: true},
		{name: "independent", independent: true},
		{name: "overlap", independent: true, overlap: true},
		{name: "overlap-cancel", independent: true, overlap: true, cancel: true},
		{name: "overlap-abort", independent: true, overlap: true, abort: true},
		{name: "overlap-unlock", independent: true, overlap: true, closeTxn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				rows := newTestRows(1, 2, 3)
				leader, upgrader, other := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
				shared := newTestRowSharedOptions()
				exclusive := newTestRowExclusiveOptions()
				unlock := func(s *service, id []byte) {
					t.Helper()
					require.NoError(t, s.unlockWithContext(ctx, id, timestamp.Timestamp{}))
				}
				_, err := owner.Lock(ctx, table, rows, other, shared)
				require.NoError(t, err)
				unlock(owner, other)

				defer unlock(client, leader)
				for _, row := range rows[:2] {
					_, err := client.Lock(ctx, table, [][]byte{row}, leader, shared)
					require.NoError(t, err)
				}
				defer unlock(client, upgrader)
				for _, row := range rows {
					_, err := client.Lock(ctx, table, [][]byte{row}, upgrader, shared)
					require.NoError(t, err)
				}

				// Make A and B redundant followers, and C a confirmed sole
				// representative. The first bypass keeps the mixed route.
				bypass := shared
				bypass.BypassLocalProxy = true
				_, err = client.Lock(ctx, table, rows[:2], upgrader, bypass)
				require.NoError(t, err)
				_, err = client.Lock(ctx, table, rows[2:], upgrader, bypass)
				require.NoError(t, err)
				if tc.overlap {
					// Keep the real sibling promotion RPC in flight until A has
					// left the handoff wait and subscribed to the RPC's completion.
					_, err = owner.Lock(ctx, table, rows[2:], other, shared)
					require.NoError(t, err)
					defer unlock(owner, other)
				}

				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				txn := client.activeTxnHolder.getActiveTxn(upgrader, false, "")
				require.NotNil(t, txn)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					for _, row := range rows {
						require.True(t, proxy.hasDirectOwnerConfirmedLocked(txn, string(row)))
					}
				}()

				require.NoError(t, client.remote.keeper.Close())
				remote := proxy.remote
				gate := &pausedProxyHandoffTable{
					lockTable: remote,
					entered:   make(chan struct{}),
					release:   make(chan struct{}),
				}
				proxy.remote = gate
				resume := sync.OnceFunc(func() { close(gate.release) })
				waitCtx, stop := context.WithCancel(ctx)
				var workers sync.WaitGroup
				defer func() {
					stop()
					resume()
					workers.Wait()
					proxy.remote = remote
				}()
				start := func(fn func() error) <-chan error {
					done := make(chan error, 1)
					workers.Go(func() { done <- fn() })
					return done
				}
				result := func(ch <-chan error) error {
					t.Helper()
					select {
					case err := <-ch:
						return err
					case <-ctx.Done():
						t.Fatal("operation did not return")
						return ctx.Err()
					}
				}
				waitPins := func(passive, active int, waitingForRPC bool) {
					t.Helper()
					require.Eventually(t, func() bool {
						if !txn.TryLock() {
							return false
						}
						defer txn.Unlock()
						return txn.handoffWaiters == passive && txn.remoteInFlight == active &&
							(txn.remoteIdle != nil) == waitingForRPC &&
							(passive != 0 || txn.handoffStop == nil) &&
							(passive != 0 || active != 0 || txn.remoteDrained == nil)
					}, 3*time.Second, time.Millisecond)
				}
				checkMode := func(row []byte, mode pb.LockMode) {
					t.Helper()
					checkLock(t, local, row, [][]byte{upgrader}, nil, nil)
					require.NoError(t, local.getLock(ctx, row, pb.WaitTxn{}, func(lock Lock) {
						require.Equal(t, 1, lock.holders.size())
						require.Equal(t, mode == pb.LockMode_Shared, lock.isShared())
					}))
				}

				released := start(func() error {
					return client.unlockUnknownCommit(waitCtx, leader, timestamp.Timestamp{})
				})
				select {
				case <-gate.entered:
				case <-ctx.Done():
					t.Fatal("release never reached the handoff RPC")
				}
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Len(t, proxy.mu.handoffDone, 2)
					require.Len(t, proxy.mu.pendingRemoteHolders, 2)
				}()

				aCtx, cancelA := context.WithCancel(waitCtx)
				defer cancelA()
				a := start(func() error {
					_, err := client.Lock(aCtx, table, rows[:1], upgrader, exclusive)
					return err
				})
				waitPins(1, 0, false)
				require.Zero(t, gate.exclusiveCalls.Load())

				secondRow := rows[1:2]
				if tc.independent {
					secondRow = rows[2:]
				}
				bCtx, cancelB := context.WithCancel(waitCtx)
				defer cancelB()
				b := start(func() error {
					_, err := client.Lock(bCtx, table, secondRow, upgrader, exclusive)
					return err
				})

				switch {
				case tc.overlap:
					require.NoError(t, waitLocalWaiters(local, rows[2], 1))
					waitPins(1, 1, false)
					require.EqualValues(t, 1, gate.exclusiveCalls.Load())
				case tc.independent:
					require.NoError(t, result(b))
					checkMode(rows[2], pb.LockMode_Exclusive)
					waitPins(1, 0, false)
					require.EqualValues(t, 1, gate.exclusiveCalls.Load())
				default:
					waitPins(2, 0, false)
					require.Zero(t, gate.exclusiveCalls.Load())
					if tc.cancel {
						cancelB()
						require.ErrorIs(t, result(b), context.Canceled)
						waitPins(1, 0, false)
						require.Zero(t, gate.exclusiveCalls.Load())
					}
				}
				// A and (when applicable) B still have their active handoffs.
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Len(t, proxy.mu.handoffDone, 2)
					require.Len(t, proxy.mu.pendingRemoteHolders, 2)
				}()

				resume()
				require.NoError(t, result(released))
				if tc.overlap {
					waitPins(1, 1, true)
					require.EqualValues(t, 1, gate.exclusiveCalls.Load())
					switch {
					case tc.cancel:
						cancelA()
						require.ErrorIs(t, result(a), context.Canceled)
					case tc.abort:
						client.abortDeadlockTxn(pb.WaitTxn{TxnID: upgrader}, ErrDeadLockDetected)
						require.ErrorIs(t, result(a), ErrDeadLockDetected)
					case tc.closeTxn:
						closed := start(func() error {
							return client.unlockWithContext(waitCtx, upgrader, timestamp.Timestamp{})
						})
						require.ErrorIs(t, result(a), ErrTxnNotFound)
						// The closing transaction must still join the real owner
						// RPC. Its completion can safely record the grant.
						waitPins(0, 1, true)
						unlock(owner, other)
						require.ErrorIs(t, result(b), ErrTxnNotFound)
						require.NoError(t, result(closed))
					}
					if !tc.closeTxn {
						if tc.cancel || tc.abort {
							waitPins(0, 1, true)
						}
						unlock(owner, other)
						require.NoError(t, result(b))
						checkMode(rows[2], pb.LockMode_Exclusive)
					}
				}
				if !tc.closeTxn && !(tc.overlap && (tc.cancel || tc.abort)) {
					require.NoError(t, result(a))
					checkMode(rows[0], pb.LockMode_Exclusive)
				}
				if !tc.independent && !tc.cancel {
					require.NoError(t, result(b))
					checkMode(rows[1], pb.LockMode_Exclusive)
				}
				expectedCalls := int32(2)
				if tc.cancel || tc.abort || tc.closeTxn {
					expectedCalls = 1
				}
				require.Equal(t, expectedCalls, gate.exclusiveCalls.Load())
				if !tc.closeTxn {
					waitPins(0, 0, false)
					if tc.overlap && (tc.cancel || tc.abort) {
						checkMode(rows[0], pb.LockMode_Shared)
					}
					if !tc.independent && tc.cancel {
						checkMode(rows[1], pb.LockMode_Shared)
					}
					unlock(client, upgrader)
				}
				for _, row := range rows {
					checkLock(t, local, row, nil, nil, nil)
				}
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Empty(t, proxy.mu.handoffDone)
					require.Empty(t, proxy.mu.pendingRemoteHolders)
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
					require.Empty(t, proxy.mu.directOwnerConfirmed)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Zero(t, proxy.mu.cachedEntries)
				}()
			}, withProxyTestTxnIter("client"))
		})
	}
}

func TestProxyNormalUnlockDuringBindingRefresh(t *testing.T) {
	const table = uint64(37)
	type siblingAdmissionKey struct{}
	for _, cancelUnlock := range []bool{false, true} {
		name := "refresh"
		if cancelUnlock {
			name = "cancel-and-retry"
		}
		t.Run(name, func(t *testing.T) {
			siblingAdmitted, resumeSibling := make(chan struct{}), make(chan struct{})
			allowSibling := sync.OnceFunc(func() { close(resumeSibling) })
			runLockServiceTests(t, []string{"owner", "client"}, func(alloc *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				rows := newTestRows(1, 2)
				seed, leader, upgrader, probe := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4)
				shared, exclusive := newTestRowSharedOptions(), newTestRowExclusiveOptions()
				_, err := owner.Lock(ctx, table, rows, seed, shared)
				require.NoError(t, err)
				require.NoError(t, owner.UnlockWithContext(ctx, seed, timestamp.Timestamp{}))
				for _, id := range [][]byte{leader, upgrader} {
					for _, row := range rows {
						_, err := client.Lock(ctx, table, [][]byte{row}, id, shared)
						require.NoError(t, err)
					}
				}
				bypass := shared
				bypass.BypassLocalProxy = true
				_, err = client.Lock(ctx, table, rows, upgrader, bypass)
				require.NoError(t, err)

				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				local := owner.tableGroups.get(0, table).(*localLockTable)
				remote := proxy.remote.(*remoteLockTable)
				entry := client.activeTxnHolder.lookupClosingTxn(upgrader)
				txn := entry.txn
				require.NotNil(t, txn)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					for _, row := range rows {
						require.Equal(t, leader, proxy.mu.currentHolder[string(row)])
						require.True(t, proxy.hasDirectOwnerConfirmedLocked(txn, string(row)))
					}
				}()

				// Gate the real transport and the refresh acknowledgement. On a
				// failed assertion, resume the RPC without publishing a new bind.
				require.NoError(t, client.remote.keeper.Close())
				oldBind := proxy.getBind()
				newBind := oldBind
				newBind.Version++
				epoch := client.allocatorStateSnapshot()
				entered, resumeLeader := make(chan struct{}), make(chan struct{})
				published, finishLeader := make(chan struct{}), make(chan struct{})
				allowLeader := sync.OnceFunc(func() { close(resumeLeader) })
				finishRefresh := sync.OnceFunc(func() { close(finishLeader) })
				notifyPublished := sync.OnceFunc(func() { close(published) })
				var publish, failed, refreshed atomic.Bool
				var exclusiveCalls, upgraderReleases atomic.Int32
				rpcClient, bindHandler := remote.client, remote.allocatorBindChangedHandler
				remote.client = &forwardTestClient{
					Client: rpcClient,
					send: func(rpcCtx context.Context, req *pb.Request) (*pb.Response, error) {
						switch req.Method {
						case pb.Method_Unlock:
							if string(req.Unlock.TxnID) == string(upgrader) {
								upgraderReleases.Add(1)
							}
							if string(req.Unlock.TxnID) == string(leader) && failed.CompareAndSwap(false, true) {
								close(entered)
								select {
								case <-resumeLeader:
								case <-rpcCtx.Done():
									return nil, rpcCtx.Err()
								}
								if publish.Load() {
									alloc.mu.Lock()
									alloc.mu.lockTables[oldBind.Group][table] = newBind
									alloc.mu.Unlock()
									owner.handleBindChanged(newBind)
									return nil, io.ErrUnexpectedEOF
								}
							}
						case pb.Method_Lock:
							if req.Lock.Options.Mode == pb.LockMode_Exclusive {
								exclusiveCalls.Add(1)
							}
						case pb.Method_GetBind:
							resp, err := rpcClient.Send(rpcCtx, req)
							if err == nil && resp.GetBind.LockTable.Equal(newBind) &&
								resp.GetBind.AllocatorID == epoch.id && resp.GetBind.AllocatorVersion == epoch.version {
								refreshed.Store(true)
							}
							return resp, err
						}
						return rpcClient.Send(rpcCtx, req)
					},
				}
				remote.allocatorBindChangedHandler = func(source string, old, next pb.LockTable, allocator, request allocatorState) error {
					err := bindHandler(source, old, next, allocator, request)
					if source == "remote-bind-refresh" && err == nil && next.Equal(newBind) {
						notifyPublished()
						<-finishLeader
					}
					return err
				}
				var workers sync.WaitGroup
				defer func() {
					cancel()
					allowSibling()
					allowLeader()
					finishRefresh()
					workers.Wait()
					remote.client, remote.allocatorBindChangedHandler = rpcClient, bindHandler
				}()
				start := func(fn func() error) <-chan error {
					done := make(chan error, 1)
					workers.Go(func() { done <- fn() })
					return done
				}
				await := func(ch <-chan struct{}) {
					t.Helper()
					select {
					case <-ch:
					case <-ctx.Done():
						t.Fatal("operation did not reach its gate")
					}
				}
				result := func(ch <-chan error) error {
					t.Helper()
					select {
					case err := <-ch:
						return err
					case <-ctx.Done():
						t.Fatal("operation did not return")
						return ctx.Err()
					}
				}
				waitRelease := func(previous <-chan struct{}) <-chan struct{} {
					t.Helper()
					var done <-chan struct{}
					require.Eventually(t, func() bool {
						proxy.mu.RLock()
						defer proxy.mu.RUnlock()
						done = proxy.mu.releaseDone
						return proxy.mu.releaseBusy && done != nil && done != previous
					}, 3*time.Second, time.Millisecond)
					return done
				}

				l := start(func() error { return client.UnlockWithContext(ctx, leader, timestamp.Timestamp{}) })
				await(entered)
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.True(t, proxy.mu.releaseBusy)
					require.Len(t, proxy.mu.handoffDone, 2)
					require.Len(t, proxy.mu.pendingRemoteHolders, 2)
				}()
				a := start(func() error {
					_, err := client.Lock(ctx, table, rows[:1], upgrader, exclusive)
					return err
				})
				require.Eventually(t, func() bool {
					if !txn.TryLock() {
						return false
					}
					defer txn.Unlock()
					return txn.handoffWaiters == 1 && txn.remoteInFlight == 0
				}, 3*time.Second, time.Millisecond)
				require.Zero(t, exclusiveCalls.Load())
				b := start(func() error {
					_, err := client.Lock(context.WithValue(ctx, siblingAdmissionKey{}, true), table, rows[1:], upgrader, exclusive)
					return err
				})
				await(siblingAdmitted)
				unlockCtx, cancelWait := context.WithCancel(ctx)
				defer cancelWait()
				u := start(func() error {
					if cancelUnlock {
						return client.UnlockWithContext(unlockCtx, upgrader, timestamp.Timestamp{})
					}
					return client.Unlock(ctx, upgrader, timestamp.Timestamp{})
				})
				require.ErrorIs(t, result(a), ErrTxnNotFound)
				waiting := waitRelease(nil)
				allowSibling()
				// B must reject the closing generation before L is permitted to
				// enter binding publication. Otherwise the three-way cycle hangs.
				require.ErrorIs(t, result(b), ErrTxnNotFound)
				require.Zero(t, exclusiveCalls.Load())
				require.Zero(t, upgraderReleases.Load())
				if cancelUnlock {
					cancelWait()
					require.ErrorIs(t, result(u), context.Canceled)
					current := client.activeTxnHolder.lookupClosingTxn(upgrader)
					require.Same(t, txn, current.txn)
					require.Equal(t, entry.generation, current.generation)
					func() {
						txn.Lock()
						defer txn.Unlock()
						require.True(t, txn.closing.Load())
						require.False(t, txn.hasPendingRemoteWork())
						require.NotNil(t, txn.lockHolders[0].tableKeys[table])
					}()
					require.ErrorIs(t, client.unlockUnknownCommit(ctx, upgrader, timestamp.Timestamp{}), ErrLockTimeout)
					u = start(func() error { return client.UnlockWithContext(ctx, upgrader, timestamp.Timestamp{}) })
				}
				publish.Store(true)
				allowLeader()
				await(published)
				require.True(t, refreshed.Load())
				require.Equal(t, epoch, client.allocatorStateSnapshot())
				require.Equal(t, newBind, client.tableGroups.get(0, table).getBind())
				// Retirement wakes the old subscription, but the target cannot
				// send its own release until L acknowledges the handoff.
				await(waiting)
				waitRelease(waiting)
				require.Zero(t, upgraderReleases.Load())
				finishRefresh()
				require.NoError(t, result(l))
				require.NoError(t, result(u))
				require.Positive(t, upgraderReleases.Load())
				require.False(t, client.activeTxnHolder.hasActiveTxn(leader))
				require.False(t, client.activeTxnHolder.hasActiveTxn(upgrader))
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.True(t, proxy.mu.closed)
					require.False(t, proxy.mu.releaseBusy)
					require.Nil(t, proxy.mu.releaseDone)
					require.Empty(t, proxy.mu.handoffDone)
					require.Empty(t, proxy.mu.pendingRemoteHolders)
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
					require.Empty(t, proxy.mu.directOwnerConfirmed)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Zero(t, proxy.mu.cachedEntries)
				}()
				for _, row := range rows {
					checkLock(t, local, row, nil, nil, nil)
				}
				locked, err := client.Lock(ctx, table, rows[:1], probe, shared)
				require.NoError(t, err)
				require.Equal(t, newBind, locked.LockedOn)
				require.NoError(t, client.UnlockWithContext(ctx, probe, timestamp.Timestamp{}))
			}, WithWait(func(ctx context.Context) error {
				if ctx.Value(siblingAdmissionKey{}) == nil {
					return nil
				}
				close(siblingAdmitted)
				select {
				case <-resumeSibling:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}))
		})
	}
}

func TestProxyUnlockBindingRefresh(t *testing.T) {
	const table = uint64(35)
	for _, tc := range []struct {
		name          string
		resolver      bool
		pendingTarget bool
	}{
		{name: "last-holder"},
		{name: "resolver-handoff", resolver: true},
		{name: "pending-handoff-target", pendingTarget: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "client"}, func(alloc *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				owner, client := ss[0], ss[1]
				client.cfg.EnableRemoteLocalProxy = true
				rows := newTestRows(1)
				seed, leader, follower, probe := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3), newTestTxnID(4)
				shared := newTestRowSharedOptions()
				_, err := owner.Lock(ctx, table, rows, seed, shared)
				require.NoError(t, err)
				require.NoError(t, owner.unlockWithContext(ctx, seed, timestamp.Timestamp{}))

				_, err = client.Lock(ctx, table, rows, leader, shared)
				require.NoError(t, err)
				proxy := client.tableGroups.get(0, table).(*localLockTableProxy)
				remote := proxy.remote.(*remoteLockTable)
				if tc.resolver || tc.pendingTarget {
					_, err = client.Lock(ctx, table, rows, follower, shared)
					require.NoError(t, err)
				}

				releasing := leader
				third := newTestTxnID(5)
				ledgerErr := errors.New("third reader ledger append failed")
				var thirdErr error
				var finishThird func()
				if tc.pendingTarget {
					// Join the keeper before replacing the published proxy's remote.
					require.NoError(t, client.remote.keeper.Close())

					// The first handoff was applied, but its acknowledgement was
					// lost. Exercise the pending representative's own release.
					lost := errors.New("handoff response lost")
					proxy.remote = &unlockAfterApplyErrorTable{lockTable: remote, err: lost}
					err := client.unlockUnknownCommit(ctx, leader, timestamp.Timestamp{})
					proxy.remote = remote
					require.ErrorIs(t, err, lost)
					proxy.mu.RLock()
					pending := proxy.mu.pendingRemoteHolders[string(rows[0])]
					proxy.mu.RUnlock()
					require.Equal(t, follower, pending)
					releasing = follower

					// Register a third reader while the first handoff is
					// pending. Its ledger append will fail during the
					// target's release RPC.
					reader := client.activeTxnHolder.getActiveTxn(third, true, "")
					require.NotNil(t, reader)
					entered, release := make(chan struct{}), make(chan struct{})
					done := make(chan error, 1)
					reader.Lock()
					reader.beforeLockAdded = func([]byte, [][]byte) error {
						close(entered)
						<-release
						return ledgerErr
					}
					reader.Unlock()
					go func() {
						_, err := client.Lock(ctx, table, rows, third, shared)
						done <- err
					}()
					finishThird = sync.OnceFunc(func() {
						close(release)
						thirdErr = <-done
						reader.Lock()
						reader.beforeLockAdded = nil
						reader.Unlock()
					})
					defer finishThird()
					select {
					case <-entered:
					case <-ctx.Done():
						finishThird()
						t.Fatal("third reader did not reach its ledger append")
					}
				}

				oldBind := proxy.getBind()
				newBind := oldBind
				newBind.Version++
				epoch := client.allocatorStateSnapshot()
				rpcClient := remote.client
				var failedUnlock, refreshed, staged, restored bool
				var competingReleaseErr error
				remote.client = &forwardTestClient{
					Client: rpcClient,
					send: func(rpcCtx context.Context, req *pb.Request) (*pb.Response, error) {
						switch req.Method {
						case pb.Method_Unlock:
							if !failedUnlock {
								failedUnlock = true
								if tc.pendingTarget {
									if !proxy.mu.TryRLock() {
										cancel()
										return nil, rpcCtx.Err()
									}
									proxy.mu.RUnlock()
									restored = len(req.Unlock.Mutations) == 1 &&
										string(req.Unlock.Mutations[0].ReplaceTo) == string(leader)
									finishThird()
								}
								if tc.resolver {
									// A resolver visiting the selected target must
									// yield until this handoff is acknowledged.
									competingReleaseErr = client.unlockUnknownCommit(ctx, follower, timestamp.Timestamp{})
								}
								// Publish the new binding only when the old proxy
								// sends Unlock, so its own refresh must retire it.
								alloc.mu.Lock()
								alloc.mu.lockTables[oldBind.Group][table] = newBind
								alloc.mu.Unlock()
								owner.handleBindChanged(newBind)
								return nil, io.ErrUnexpectedEOF
							}
						case pb.Method_GetBind:
							// Bound the regression itself: if Unlock still
							// holds the proxy mutex, returning the new bind
							// would deadlock before the context can be checked.
							if !proxy.mu.TryRLock() {
								cancel()
								return nil, rpcCtx.Err()
							}
							_, staged = proxy.mu.pendingRemoteHolders[string(rows[0])]
							proxy.mu.RUnlock()
							resp, err := rpcClient.Send(rpcCtx, req)
							if err == nil {
								refreshed = resp.GetBind.LockTable.Equal(newBind) &&
									resp.GetBind.AllocatorID == epoch.id &&
									resp.GetBind.AllocatorVersion == epoch.version
							}
							return resp, err
						}
						return rpcClient.Send(rpcCtx, req)
					},
				}

				if tc.resolver {
					resolverCtx := context.WithValue(ctx, resolverContextKey{}, client.unknownCommitResolver)
					err = client.unlockUnknownCommit(resolverCtx, releasing, timestamp.Timestamp{})
				} else {
					err = client.unlockWithContext(ctx, releasing, timestamp.Timestamp{})
				}
				remote.client = rpcClient
				if tc.pendingTarget {
					finishThird()
				}
				require.NoError(t, err)
				if tc.pendingTarget {
					require.True(t, restored, "pending target must restore the original representative")
					require.ErrorIs(t, thirdErr, ledgerErr)
				}
				require.True(t, failedUnlock)
				if tc.resolver {
					require.ErrorIs(t, competingReleaseErr, ErrLockTimeout)
				}
				require.True(t, staged, "handoff must be staged before the RPC")
				require.True(t, refreshed, "GetBind must return the new version in the same allocator epoch")
				require.False(t, client.activeTxnHolder.hasActiveTxn(releasing))
				next := client.tableGroups.get(0, table)
				require.NotSame(t, proxy, next)
				require.Equal(t, newBind, next.getBind())
				require.Equal(t, epoch, client.allocatorStateSnapshot())

				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.True(t, proxy.mu.closed)
					require.Zero(t, proxy.mu.cachedEntries)
					require.Empty(t, proxy.mu.cachedTxnEntries)
					require.Empty(t, proxy.mu.directOwnerConfirmed)
					require.Empty(t, proxy.mu.pendingRemoteHolders)
				}()

				if tc.resolver {
					require.NoError(t, client.unlockWithContext(ctx, follower, timestamp.Timestamp{}))
				}
				if tc.pendingTarget {
					require.NoError(t, client.unlockUnknownCommit(ctx, leader, timestamp.Timestamp{}))
					require.NoError(t, client.unlockWithContext(ctx, third, timestamp.Timestamp{}))
				}
				func() {
					proxy.mu.RLock()
					defer proxy.mu.RUnlock()
					require.Empty(t, proxy.mu.holders)
					require.Empty(t, proxy.mu.currentHolder)
					require.Empty(t, proxy.mu.pendingRemoteHolders)
				}()
				// The new proxy can cache a fresh grant on the same row.
				result, err := client.Lock(ctx, table, rows, probe, shared)
				require.NoError(t, err)
				require.Equal(t, newBind, result.LockedOn)
				require.NoError(t, client.unlockWithContext(ctx, probe, timestamp.Timestamp{}))
			})
		})
	}
}

func TestProxyCachedRegistrationIndexLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	remote := &blockingProxyLockTable{
		bind:    pb.LockTable{ServiceID: "remote", Table: 31, Valid: true, Version: 1},
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	proxy := newLockTableProxy("local", remote, getLogger("")).(*localLockTableProxy)
	newTxn := func(id string) *activeTxn {
		txn := newActiveTxn([]byte(id), id, newFixedSlicePool(8), "")
		t.Cleanup(func() { reuse.Free(txn, nil) })
		return txn
	}
	inFlight, peer := newTxn("in-flight"), newTxn("peer")
	rows := [][]byte{[]byte("fk")}
	shared := LockOptions{LockOptions: newTestRowSharedOptions()}
	bypass := shared
	bypass.BypassLocalProxy = true
	lock := func(proxy *localLockTableProxy, txn *activeTxn, rows [][]byte, opts LockOptions) error {
		txn.Lock()
		defer txn.Unlock()
		var err error
		proxy.lock(ctx, txn, rows, opts, func(_ pb.Result, e error) {
			err = e
			// The blocking test owner supplies the reply, but does not record
			// the leader's row in its originating transaction.
			bind := proxy.getBind()
			if err == nil && txn.getHoldLocksLocked(bind.Group).tableKeys[bind.Table] == nil {
				err = txn.lockAdded(bind.Group, bind, rows, getLogger(""))
			}
		})
		return err
	}
	unlock := func(proxy *localLockTableProxy, txn *activeTxn) {
		txn.Lock()
		defer txn.Unlock()
		bind := proxy.getBind()
		proxy.unlock(txn, txn.getHoldLocksLocked(bind.Group).tableKeys[bind.Table], timestamp.Timestamp{})
	}
	locked := make(chan error, 1)
	go func() { locked <- lock(proxy, inFlight, rows, shared) }()
	var started bool
	select {
	case <-remote.started:
		started = true
	case <-ctx.Done():
	}
	proxy.mu.RLock()
	entries := proxy.mu.cachedEntries
	txnEntries := proxy.mu.cachedTxnEntries[string(inFlight.txnID)]
	proxy.mu.RUnlock()
	inFlightCached := proxy.hasAnyCachedGrant(inFlight)
	peerCached := proxy.hasAnyCachedGrant(peer)
	close(remote.release)
	err := <-locked
	require.True(t, started, "shared registration did not reach the owner")
	require.NoError(t, err)
	require.Equal(t, 1, entries, "in-flight registration must be indexed")
	require.Equal(t, 1, txnEntries)
	require.True(t, inFlightCached, "the caller's in-flight registration is indexed")
	require.False(t, peerCached)

	// Exercise membership and direct confirmations through real proxy lock
	// and unlock entry points, including removal of a mixed-route follower.
	require.NoError(t, lock(proxy, peer, rows, shared))
	require.NoError(t, lock(proxy, peer, rows, bypass))
	proxy.mu.RLock()
	ops := proxy.mu.holders[string(rows[0])]
	require.Equal(t, 2, proxy.mu.cachedEntries)
	require.Len(t, proxy.mu.directOwnerConfirmed[string(rows[0])], 1)
	proxy.mu.RUnlock()
	require.True(t, proxy.hasAnyCachedGrant(inFlight))
	require.True(t, proxy.hasAnyCachedGrant(peer))
	unlock(proxy, peer)
	proxy.mu.RLock()
	require.Equal(t, 1, proxy.mu.cachedEntries)
	require.Empty(t, proxy.mu.directOwnerConfirmed[string(ops.key)])
	proxy.mu.RUnlock()
	require.True(t, proxy.hasAnyCachedGrant(inFlight))
	require.False(t, proxy.hasAnyCachedGrant(peer))
	unlock(proxy, inFlight)
	require.False(t, proxy.hasAnyCachedGrant(inFlight))
	proxy.mu.RLock()
	require.Zero(t, proxy.mu.cachedEntries)
	require.Empty(t, proxy.mu.cachedTxnEntries)
	require.Empty(t, proxy.mu.holders)
	proxy.mu.RUnlock()

	// An owner error evicts the actual in-flight registration.
	remote.err = errors.New("owner failed")
	require.ErrorIs(t, lock(proxy, newTxn("failed"), rows, shared), remote.err)
	proxy.mu.RLock()
	require.Zero(t, proxy.mu.cachedEntries)
	require.Empty(t, proxy.mu.cachedTxnEntries)
	require.Empty(t, proxy.mu.holders)
	proxy.mu.RUnlock()
	remote.err = nil

	// Replace a proxy with a live cached cohort and a confirmed direct peer.
	// Its original holder state must survive until old-route unlock, while
	// both membership and confirmation indices retire immediately.
	leader, direct := newTxn("old-leader"), newTxn("old-direct")
	require.NoError(t, lock(proxy, leader, rows, shared))
	require.NoError(t, lock(proxy, direct, rows, shared))
	require.NoError(t, lock(proxy, direct, rows, bypass))
	proxy.mu.RLock()
	ops = proxy.mu.holders[string(rows[0])]
	require.Equal(t, 2, proxy.mu.cachedEntries)
	require.Len(t, proxy.mu.directOwnerConfirmed[string(rows[0])], 1)
	proxy.mu.RUnlock()

	// Start another owner request before rebind and complete its confirmation
	// afterwards. A late success must never resurrect the retired index.
	remote.started = make(chan struct{}, 1)
	remote.release = make(chan struct{})
	go func() { locked <- lock(proxy, direct, rows, bypass) }()
	started = false
	select {
	case <-remote.started:
		started = true
	case <-ctx.Done():
	}
	tables := &lockTableHolders{service: "local", logger: getLogger(""), holders: make(map[uint32]*lockTableHolder)}
	tables.set(0, remote.bind.Table, proxy)
	nextBind := remote.bind
	nextBind.Version++
	next := newLockTableProxy("local", &immediateProxyLockTable{bind: nextBind}, getLogger("")).(*localLockTableProxy)
	installed := tables.set(0, nextBind.Table, next)
	close(remote.release)
	err = <-locked
	require.True(t, started, "direct request did not reach the owner")
	require.Same(t, next, installed)
	require.NoError(t, err)
	proxy.mu.RLock()
	require.Zero(t, proxy.mu.cachedEntries)
	require.Empty(t, proxy.mu.cachedTxnEntries)
	require.Empty(t, proxy.mu.directOwnerConfirmed[string(ops.key)])
	proxy.mu.RUnlock()
	unlock(proxy, leader)
	unlock(proxy, direct)
	proxy.mu.RLock()
	require.Empty(t, proxy.mu.holders)
	require.Empty(t, proxy.mu.currentHolder)
	require.Zero(t, proxy.mu.cachedEntries)
	proxy.mu.RUnlock()

	// The replacement has an independent membership lifecycle and retiring
	// it via service close must also clear a live registration.
	replacement := newTxn("replacement")
	require.NoError(t, lock(next, replacement, rows, shared))
	next.mu.RLock()
	require.Equal(t, 1, next.mu.cachedEntries)
	next.mu.RUnlock()
	next.close(closeReasonServiceClose)
	next.mu.RLock()
	require.Zero(t, next.mu.cachedEntries)
	require.Empty(t, next.mu.cachedTxnEntries)
	next.mu.RUnlock()
	unlock(next, replacement)
}
