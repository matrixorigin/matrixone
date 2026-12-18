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
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestForwardLock(t *testing.T) {
	for _, enableProxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote-local-proxy=%t", enableProxy), func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(
				t,
				[]string{"s1", "s2"},
				time.Second*10,
				func(_ *lockTableAllocator, s []*service) {
					tableID := uint64(10)

					l1 := s[0]
					l2 := s[1]
					ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
					defer cancel()

					_, err := l2.getLockTableWithCreate(context.Background(), 0, tableID, nil, pb.Sharding_None)
					require.NoError(t, err)

					txn1 := []byte("txn1")
					row1 := []byte{1}

					_, err = l1.Lock(ctx, tableID, [][]byte{row1}, txn1, pb.LockOptions{
						Granularity: pb.Granularity_Row,
						Mode:        pb.LockMode_Exclusive,
						Policy:      pb.WaitPolicy_Wait,
						ForwardTo:   l2.serviceID,
					})
					require.NoError(t, err)

					txn := l2.activeTxnHolder.getActiveTxn(txn1, false, "")
					require.NotNil(t, txn)
					require.Empty(t, txn.remoteService,
						"ForwardTo owns the transaction's lock lifecycle")
					holder, ok, err := l2.tableGroups.get(0, tableID).getLockHolder(ctx, row1)
					require.NoError(t, err)
					require.True(t, ok)
					require.Equal(t, l2.serviceID, holder.CreatedOn,
						"owner-side orphan detection must treat the forwarded lock as local")
					_, proxied := l1.tableGroups.get(0, tableID).(*localLockTableProxy)
					require.Equal(t, enableProxy, proxied,
						"the proxy-enabled case must exercise the proxy route")
					require.Empty(t, l1.collectRemoteLockBinds(nil),
						"the mirror CN must not heartbeat a bind owned locally by ForwardTo")
					require.NoError(t, l2.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.False(t, l2.activeTxnHolder.hasActiveTxn(txn1))
				},
				func(cfg *Config) {
					cfg.EnableRemoteLocalProxy = enableProxy
				},
			)
		})
	}
}

func TestRemoteTryLockConflictReturnsOwnerBindingAndUnlocksPrefix(t *testing.T) {
	runLockServiceTests(t, []string{"try-lock-origin", "try-lock-owner"},
		func(_ *lockTableAllocator, services []*service) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const tableID = uint64(26791)
			_, err := owner.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			remoteTable, err := origin.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			require.Equal(t, owner.serviceID, remoteTable.getBind().ServiceID)
			ownerTable := owner.tableGroups.get(0, tableID).(*localLockTable)

			holderTxn := []byte("remote-try-lock-holder")
			probeTxn := []byte("remote-try-lock-probe")
			_, err = owner.Lock(ctx, tableID, newTestRows(2), holderTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			defer func() { require.NoError(t, owner.Unlock(ctx, holderTxn, timestamp.Timestamp{})) }()

			options := newTestRowExclusiveOptions()
			options.NoWait = true
			options.Policy = pb.WaitPolicy_FastFail
			result, err := origin.Lock(ctx, tableID, newTestRows(1, 2), probeTxn, options)
			require.ErrorIs(t, err, ErrLockConflict)
			require.True(t, result.LockedOn.Valid)
			require.Equal(t, owner.serviceID, result.LockedOn.ServiceID)
			checkLock(t, ownerTable, []byte{1}, [][]byte{probeTxn}, nil, nil)
			checkLock(t, ownerTable, []byte{2}, [][]byte{holderTxn}, nil, nil)

			probe := origin.activeTxnHolder.getActiveTxn(probeTxn, false, "")
			require.NotNil(t, probe)
			probe.RLock()
			require.True(t, probe.isRemoteUnlockRequiredLocked(0, tableID))
			require.True(t, probe.isBatchUnlockSupportedLocked(0, tableID))
			require.True(t, probe.hasOwnerLocalWaitSnapshotLocked(0, tableID))
			probe.RUnlock()

			require.NoError(t, origin.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
			checkLock(t, ownerTable, []byte{1}, nil, nil, nil)
			checkLock(t, ownerTable, []byte{2}, [][]byte{holderTxn}, nil, nil)
		})
}

func TestRemoteFirstReadOnlyTryLockConflictStillRegistersCleanupRoute(t *testing.T) {
	runLockServiceTests(t, []string{"try-lock-readonly-origin", "try-lock-readonly-owner"},
		func(_ *lockTableAllocator, services []*service) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const tableID = uint64(26792)
			_, err := owner.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			remoteTable, err := origin.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			require.Equal(t, owner.serviceID, remoteTable.getBind().ServiceID)
			ownerTable := owner.tableGroups.get(0, tableID).(*localLockTable)

			holderTxn := []byte("readonly-try-lock-holder")
			probeTxn := []byte("readonly-first-try-lock-conflict")
			_, err = owner.Lock(ctx, tableID, newTestRows(7), holderTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			defer func() { require.NoError(t, owner.Unlock(ctx, holderTxn, timestamp.Timestamp{})) }()

			options := newTestRowExclusiveOptions()
			options.NoWait = true
			options.Policy = pb.WaitPolicy_FastFail
			result, err := origin.Lock(ctx, tableID, newTestRows(7), probeTxn, options)
			require.ErrorIs(t, err, ErrLockConflict)
			require.True(t, result.LockedOn.Valid)
			require.Equal(t, owner.serviceID, result.LockedOn.ServiceID)
			checkLock(t, ownerTable, []byte{7}, [][]byte{holderTxn}, nil, nil)

			// This first read-only attempt granted no rows, but it still needs a
			// registered owner route so transaction termination can retire the
			// owner-side txn created while recording the negative acknowledgement.
			probe := origin.activeTxnHolder.getActiveTxn(probeTxn, false, "")
			require.NotNil(t, probe)
			probe.RLock()
			require.True(t, probe.isRemoteUnlockRequiredLocked(0, tableID))
			require.True(t, probe.isBatchUnlockSupportedLocked(0, tableID))
			require.True(t, probe.hasOwnerLocalWaitSnapshotLocked(0, tableID))
			probe.RUnlock()

			require.NoError(t, origin.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
			require.False(t, owner.activeTxnHolder.hasActiveTxn(probeTxn))
			checkLock(t, ownerTable, []byte{7}, [][]byte{holderTxn}, nil, nil)
		})
}

func TestTryLockMethodsMissingOnOldPeerHaveNoAdmissionSideEffect(t *testing.T) {
	for _, method := range []pb.Method{pb.Method_TryLock, pb.Method_ForwardTryLock} {
		t.Run(method.String(), func(t *testing.T) {
			runLockServiceTests(t, []string{"old-try-origin", "old-try-owner"},
				func(_ *lockTableAllocator, services []*service) {
					origin, owner := services[0], services[1]
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()

					const tableID = uint64(26793)
					_, err := owner.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
					require.NoError(t, err)
					remoteTable, err := origin.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
					require.NoError(t, err)
					require.Equal(t, owner.serviceID, remoteTable.getBind().ServiceID)
					ownerTable := owner.tableGroups.get(0, tableID).(*localLockTable)

					// Model an older server which has no capability-bearing RPC
					// method. Its dispatch layer rejects before handleRemoteLock can
					// create an owner transaction or acquire the row.
					oldPeer := owner.remote.server.(*server)
					delete(oldPeer.handlers, method)
					probeTxn := []byte("old-peer-no-wait-probe-" + method.String())
					options := newTestRowExclusiveOptions()
					options.NoWait = true
					options.Policy = pb.WaitPolicy_FastFail
					var result pb.Result
					if method == pb.Method_TryLock {
						result, err = origin.Lock(ctx, tableID, newTestRows(11), probeTxn, options)
					} else {
						options.ForwardTo = owner.serviceID
						result, err = origin.Lock(ctx, tableID, newTestRows(11), probeTxn, options)
					}
					require.Error(t, err)
					require.True(t, result.LockedOn.Valid,
						"the caller still needs the known table binding for transaction cleanup")
					require.Nil(t, owner.activeTxnHolder.getActiveTxn(probeTxn, false, ""))
					checkLock(t, ownerTable, []byte{11}, nil, nil, nil)
				})
		})
	}
}

func TestForwardLockLetsForwardTargetHeartbeatThirdPartyOwner(t *testing.T) {
	for _, enableProxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote-local-proxy=%t", enableProxy), func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(
				t,
				[]string{"source", "target", "owner"},
				time.Second*10,
				func(_ *lockTableAllocator, services []*service) {
					source := services[0]
					target := services[1]
					owner := services[2]
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()

					const tableID = uint64(12)
					_, err := owner.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
					require.NoError(t, err)
					_, err = target.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
					require.NoError(t, err)
					txnID := []byte("forwarded-through-target")
					_, err = source.Lock(ctx, tableID, [][]byte{{1}}, txnID, pb.LockOptions{
						Granularity: pb.Granularity_Row,
						Mode:        pb.LockMode_Exclusive,
						Policy:      pb.WaitPolicy_Wait,
						ForwardTo:   target.serviceID,
					})
					require.NoError(t, err)

					bind := owner.tableGroups.get(0, tableID).getBind()
					targetBind := target.tableGroups.get(0, tableID).getBind()
					require.Equal(t, bind, targetBind)
					require.Empty(t, source.collectRemoteLockBinds(nil),
						"the source did not send the lock RPC to the third-party owner")
					require.Equal(t, []pb.LockTable{bind}, target.collectRemoteLockBinds(nil),
						"the forwarding target owns the remote bind lifetime")
					txn := target.activeTxnHolder.getActiveTxn(txnID, false, "")
					require.NotNil(t, txn)
					require.Empty(t, txn.remoteService)
					remoteTxn := owner.activeTxnHolder.getActiveTxn(txnID, false, "")
					require.NotNil(t, remoteTxn)
					require.Equal(t, target.serviceID, remoteTxn.remoteService)
					_, proxied := target.tableGroups.get(0, tableID).(*localLockTableProxy)
					require.Equal(t, enableProxy, proxied,
						"the proxy-enabled case must exercise ForwardTo's proxy route")

					require.NoError(t, target.Unlock(ctx, txnID, timestamp.Timestamp{}))
					require.Empty(t, target.collectRemoteLockBinds(nil))
					require.False(t, owner.activeTxnHolder.hasActiveTxn(txnID),
						"ForwardTo Unlock must release the third-party owner lock")
				},
				func(cfg *Config) {
					cfg.EnableRemoteLocalProxy = enableProxy
				},
			)
		})
	}
}

func TestForwardLockBudgetAcrossRequests(t *testing.T) {
	tests := []struct {
		name string
		mode pb.LockMode
	}{
		{name: "exclusive", mode: pb.LockMode_Exclusive},
		{name: "shared", mode: pb.LockMode_Shared},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(
				t,
				[]string{"s1", "s2"},
				time.Second*10,
				func(_ *lockTableAllocator, services []*service) {
					origin := services[0]
					owner := services[1]
					ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
					defer cancel()

					const tableID = uint64(26632)
					_, err := owner.getLockTableWithCreate(
						ctx, 0, tableID, nil, pb.Sharding_None)
					require.NoError(t, err)

					opts := newTestRowExclusiveOptions()
					opts.Mode = tt.mode
					opts.ForwardTo = owner.serviceID
					txnID := []byte("forward-budget-txn")
					for _, rows := range [][][]byte{
						{{1}, {2}},
						{{4}},
						{{5}},
					} {
						_, err = origin.Lock(ctx, tableID, rows, txnID, opts)
						require.NoError(t, err)
					}

					txn := owner.activeTxnHolder.getActiveTxn(txnID, false, "")
					require.NotNil(t, txn)
					txn.RLock()
					lockCount := txn.lockHolders[0].tableKeys[tableID].mustGet().len()
					txn.RUnlock()
					expectedLockCount := 2
					if tt.mode == pb.LockMode_Shared {
						expectedLockCount = 4
					}
					require.Equal(t, expectedLockCount, lockCount)

					lt := owner.tableGroups.get(0, tableID).(*localLockTable)
					lt.mu.RLock()
					start, hasStart := lt.mu.store.Get([]byte{1})
					end, hasEnd := lt.mu.store.Get([]byte{5})
					lt.mu.RUnlock()
					require.True(t, hasStart)
					require.True(t, hasEnd)
					if tt.mode == pb.LockMode_Exclusive {
						require.True(t, start.isLockRangeStart())
						require.True(t, end.isLockRangeEnd())
					} else {
						require.True(t, start.isLockRow())
						require.True(t, end.isLockRow())
					}
					require.NoError(t, owner.Unlock(ctx, txnID, timestamp.Timestamp{}))
				},
				func(c *Config) {
					c.MaxLockRowCount = 3
				})
		})
	}
}

func TestForwardMixedModeBudgetKeepsExactOwnership(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(_ *lockTableAllocator, services []*service) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			const table = uint64(26713)
			_, err := owner.getLockTableWithCreate(ctx, 0, table, nil, pb.Sharding_None)
			require.NoError(t, err)

			txnA := []byte("forward-mixed-a")
			txnB := []byte("forward-mixed-b")
			shared := newTestRowSharedOptions()
			shared.ForwardTo = owner.serviceID
			_, err = origin.Lock(ctx, table, newTestRows(1, 2), txnA, shared)
			require.NoError(t, err)
			_, err = origin.Lock(ctx, table, newTestRows(1), txnA, shared)
			require.NoError(t, err)
			_, err = owner.Lock(ctx, table, newTestRows(1), txnB, newTestRowSharedOptions())
			require.NoError(t, err)

			exclusive := newTestRowExclusiveOptions()
			exclusive.Policy = pb.WaitPolicy_FastFail
			exclusive.ForwardTo = owner.serviceID
			_, err = origin.Lock(ctx, table, newTestRows(3, 4), txnA, exclusive)
			require.NoError(t, err)
			_, err = origin.Lock(ctx, table, newTestRows(5), txnA, exclusive)
			require.NoError(t, err)

			requireExactTxnTableBookkeeping(t, owner, txnA, table, 5)
			requireExactMixedModeLockStore(t, owner, table)
			require.NoError(t, owner.Unlock(ctx, txnB, timestamp.Timestamp{}))
			require.NoError(t, owner.Unlock(ctx, txnA, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.MaxLockRowCount = 3
			c.MaxFixedSliceSize = 8
		},
	)
}

func TestForwardLockUsesEffectiveLockDeadline(t *testing.T) {
	holderTxn := []byte("holder")
	waiterTxn := []byte("waiter")
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(_ *lockTableAllocator, services []*service) {
			origin := services[0]
			owner := services[1]
			const tableID = uint64(11)
			_, err := owner.getLockTableWithCreate(context.Background(), 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)

			options := newTestRowExclusiveOptions()
			options.ForwardTo = owner.serviceID
			// Forwarded txns are normally created by the frontend txn lifecycle on
			// the origin CN. Register both here so owner-side orphan detection sees
			// the same liveness state as production while the waiter is blocked.
			origin.activeTxnHolder.getActiveTxn(holderTxn, true, "")
			origin.activeTxnHolder.getActiveTxn(waiterTxn, true, "")

			// A deadline-less background context previously reached morpc.Send
			// unchanged and panicked. Service entry must inject and propagate the
			// effective safety deadline to the forwarded RPC. Establish this
			// uncontended holder separately from the one-second budget asserted by
			// the waiter below: each Lock call owns an independent wait budget.
			_, err = origin.Lock(context.Background(), tableID, [][]byte{{1}}, holderTxn, options)
			require.NoError(t, err)

			options.LockWaitTimeout = 1
			start := time.Now()
			_, err = origin.Lock(context.Background(), tableID, [][]byte{{1}}, waiterTxn, options)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout), "unexpected error: %v", err)
			require.GreaterOrEqual(t, time.Since(start), time.Second)
			require.Less(t, time.Since(start), 3*time.Second)
		},
		func(c *Config) {
			c.TxnIterFunc = newTestTxnIterFunc(holderTxn, waiterTxn)
		},
	)
}

func TestForwardLockDeadlineCancelsLockTableAllocationWait(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			const (
				group   = uint32(0)
				tableID = uint64(24917)
			)
			waitC := make(chan struct{})
			s.mu.Lock()
			if s.mu.allocating[group] == nil {
				s.mu.allocating[group] = make(map[uint64]chan struct{})
			}
			s.mu.allocating[group][tableID] = waitC
			s.mu.Unlock()
			defer func() {
				s.mu.Lock()
				delete(s.mu.allocating[group], tableID)
				s.mu.Unlock()
				close(waitC)
			}()

			options := newTestRowExclusiveOptions()
			options.LockWaitTimeout = 60
			options.LockWaitDeadline = time.Now().Add(100 * time.Millisecond).UnixNano()
			resultC := make(chan error, 1)
			go func() {
				_, err := s.forwardLock(
					context.Background(),
					tableID,
					[][]byte{{1}},
					[]byte("forward-bind-waiter"),
					options)
				resultC <- err
			}()

			select {
			case err := <-resultC:
				require.ErrorIs(t, err, ErrLockTimeout)
			case <-time.After(2 * time.Second):
				require.Fail(t, "forwarded lock budget did not cancel the allocation wait")
			}
		},
	)
}

func TestNewLockRPCContextPreservesEarlierParentDeadline(t *testing.T) {
	parent, cancelParent := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelParent()
	parentDeadline, ok := parent.Deadline()
	require.True(t, ok)

	rpcCtx, cancelRPC := newLockRPCContext(parent, pb.LockOptions{
		LockWaitTimeout:  60,
		LockWaitDeadline: time.Now().Add(time.Second).UnixNano(),
	})
	defer cancelRPC()
	rpcDeadline, ok := rpcCtx.Deadline()
	require.True(t, ok)
	require.Equal(t, parentDeadline, rpcDeadline)
}

func TestDeadLockWithForward(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}
			row2 := []byte{2}

			mustAddTestLock(t, ctx, l1, 1, txn1, [][]byte{row1}, pb.Granularity_Row)
			_, err := l1.Lock(ctx, 1, [][]byte{row2}, txn2, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
				ForwardTo:   l2.serviceID,
			})
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				maybeAddTestLockWithDeadlock(t, ctx, l1, 1, txn1, [][]byte{row2},
					pb.Granularity_Row)
				require.NoError(t, l1.Unlock(ctx, txn1, timestamp.Timestamp{}))
			}()
			go func() {
				defer wg.Done()
				maybeAddTestLockWithDeadlock(t, ctx, l2, 1, txn2, [][]byte{row1},
					pb.Granularity_Row)
				require.NoError(t, l2.Unlock(ctx, txn2, timestamp.Timestamp{}))
			}()
			wg.Wait()
		},
	)
}

func TestForwardLockRejectsFencedTxn(t *testing.T) {
	runLockServiceTests(t, []string{"mirror", "target"}, func(_ *lockTableAllocator, ss []*service) {
		mirror, target := ss[0], ss[1]
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		id := []byte("forward-fenced")
		const table = 26790
		_, err := target.Lock(ctx, table, newTestRows(1), id, newTestRowExclusiveOptions())
		require.NoError(t, err)
		txn := target.activeTxnHolder.getActiveTxn(id, false, "")
		require.NotNil(t, txn)
		txn.Lock()
		txn.markBindChangedLocked(target.logger)
		txn.Unlock()
		opts := newTestRowExclusiveOptions()
		opts.ForwardTo = target.serviceID
		_, err = mirror.Lock(ctx, table, newTestRows(2), id, opts)
		require.True(t, moerr.IsFencedTxnLockRejected(err), "%v", err)
		require.NoError(t, target.Unlock(ctx, id, timestamp.Timestamp{}))
	})
}
