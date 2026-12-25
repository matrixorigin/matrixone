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

package lockservice

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestFastFailMultiRowAtomicNoPartialGrant(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(101)
			runner(t, table, func(ctx context.Context, s *service, lt *localLockTable) {
				row0 := newTestRows(0)
				row1 := newTestRows(1)
				row2 := newTestRows(2)
				rows12 := newTestRows(1, 2)
				txn1 := newTestTxnID(1)
				txn2 := newTestTxnID(2)
				txn3 := newTestTxnID(3)

				exOpts := newTestRowExclusiveOptions().WithExactRows()
				exFast := exOpts
				exFast.Policy = pb.WaitPolicy_FastFail

				// txn1 locks row2; txn2 already holds row0 from an earlier statement.
				_, err := s.Lock(ctx, table, row2, txn1, exOpts)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{})) }()

				_, err = s.Lock(ctx, table, row0, txn2, exOpts)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{})) }()

				// txn2 attempts multi-row FastFail on [row1, row2] -> must fail with ErrLockConflict
				// without leaking a partial grant on row1 or disturbing earlier row0 or waiters.
				_, err = s.Lock(ctx, table, rows12, txn2, exFast)
				require.ErrorIs(t, err, ErrLockConflict)

				// row1 must NOT be locked in store and txn3 must acquire row1 immediately.
				lt.mu.RLock()
				_, row1Locked := lt.mu.store.Get(row1[0])
				row2Lock, row2OK := lt.mu.store.Get(row2[0])
				row2Waiters := 0
				if row2OK {
					row2Waiters = row2Lock.waiters.size()
				}
				lt.mu.RUnlock()
				require.False(t, row1Locked, "failed multi-row FastFail must not leak row1 lock")
				require.True(t, row2OK)
				require.Equal(t, 0, row2Waiters, "FastFail must never enqueue a waiter")

				_, err = s.Lock(ctx, table, row1, txn3, exFast)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{})) }()

				// Earlier row0 lock of txn2 must still be preserved.
				_, err = s.Lock(ctx, table, row0, txn3, exFast)
				require.ErrorIs(t, err, ErrLockConflict)
			})
		})
	}
}

func TestFastFailMultiRowNoPrematureSharedUpgrade(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(102)
			runner(t, table, func(ctx context.Context, s *service, lt *localLockTable) {
				row1 := newTestRows(1)
				row2 := newTestRows(2)
				rows12 := newTestRows(1, 2)
				txn1 := newTestTxnID(1)
				txn2 := newTestTxnID(2)
				txn3 := newTestTxnID(3)

				shOpts := newTestRowSharedOptions().WithExactRows()
				exOpts := newTestRowExclusiveOptions().WithExactRows()
				shFast := shOpts
				shFast.Policy = pb.WaitPolicy_FastFail
				exFast := exOpts
				exFast.Policy = pb.WaitPolicy_FastFail

				// txn2 holds row1 Shared alone; txn1 holds row2 Exclusive.
				_, err := s.Lock(ctx, table, row1, txn2, shOpts)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{})) }()

				_, err = s.Lock(ctx, table, row2, txn1, exOpts)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{})) }()

				// txn2 tries Exclusive FastFail on [row1, row2] -> conflicts on row2, so row1 must stay Shared.
				_, err = s.Lock(ctx, table, rows12, txn2, exFast)
				require.ErrorIs(t, err, ErrLockConflict)

				// txn3 can still acquire Shared on row1 because row1 was not prematurely upgraded to Exclusive.
				_, err = s.Lock(ctx, table, row1, txn3, shFast)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{})) }()
			})
		})
	}
}

func TestFastFailSharedUpgradeConflictAndSelfReentrance(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(103)
			runner(t, table, func(ctx context.Context, s *service, lt *localLockTable) {
				row0 := newTestRows(0)
				row1 := newTestRows(1)
				txn1 := newTestTxnID(1)
				txn2 := newTestTxnID(2)

				shFast := newTestRowSharedOptions().WithExactRows()
				shFast.Policy = pb.WaitPolicy_FastFail
				exFast := newTestRowExclusiveOptions().WithExactRows()
				exFast.Policy = pb.WaitPolicy_FastFail

				// Both txn1 and txn2 hold row1 Shared; txn2 also holds row0 Exclusive.
				_, err := s.Lock(ctx, table, row1, txn1, shFast)
				require.NoError(t, err)
				_, err = s.Lock(ctx, table, row0, txn2, exFast)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{})) }()
				_, err = s.Lock(ctx, table, row1, txn2, shFast)
				require.NoError(t, err)

				// Upgrading shared row1 to Exclusive FastFail while txn1 also holds Shared must fail cleanly.
				_, err = s.Lock(ctx, table, row1, txn2, exFast)
				require.ErrorIs(t, err, ErrLockConflict)

				// txn2 retains both row0 Exclusive and row1 Shared (txn1 cannot upgrade row1 either).
				_, err = s.Lock(ctx, table, row1, txn1, exFast)
				require.ErrorIs(t, err, ErrLockConflict)
				_, err = s.Lock(ctx, table, row0, txn1, exFast)
				require.ErrorIs(t, err, ErrLockConflict)

				// Once txn1 unlocks, txn2 is sole Shared holder and can upgrade to Exclusive via FastFail.
				require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
				_, err = s.Lock(ctx, table, row1, txn2, exFast)
				require.NoError(t, err)

				// Self-reentrant Exclusive and Shared FastFail on own Exclusive lock succeed without downgrading.
				_, err = s.Lock(ctx, table, row1, txn2, exFast)
				require.NoError(t, err)
				_, err = s.Lock(ctx, table, row1, txn2, shFast)
				require.NoError(t, err)

				lt.mu.RLock()
				l, ok := lt.mu.store.Get(row1[0])
				lt.mu.RUnlock()
				require.True(t, ok)
				require.False(t, l.isShared(), "re-entrant Shared FastFail must not downgrade Exclusive lock")
			})
		})
	}
}

func TestFastFailSharedRespectsExclusiveWaiterAndCleanQueue(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(104)
			runner(t, table, func(ctx context.Context, s *service, lt *localLockTable) {
				row1 := newTestRows(1)
				txnHolder := newTestTxnID(1)
				txnWriter := newTestTxnID(2)
				txnFastReader := newTestTxnID(3)

				shOpts := newTestRowSharedOptions().WithExactRows()
				exOpts := newTestRowExclusiveOptions().WithExactRows()
				shFast := shOpts
				shFast.Policy = pb.WaitPolicy_FastFail

				_, err := s.Lock(ctx, table, row1, txnHolder, shOpts)
				require.NoError(t, err)

				writerDone := make(chan error, 1)
				go func() {
					_, lockErr := s.Lock(ctx, table, row1, txnWriter, exOpts)
					writerDone <- lockErr
				}()

				require.Eventually(t, func() bool {
					lt.mu.RLock()
					defer lt.mu.RUnlock()
					l, ok := lt.mu.store.Get(row1[0])
					return ok && l.waiters.size() == 1
				}, 5*time.Second, 10*time.Millisecond)

				// ExactRows Shared FastFail must not jump ahead of the queued Exclusive waiter.
				_, err = s.Lock(ctx, table, row1, txnFastReader, shFast)
				require.ErrorIs(t, err, ErrLockConflict)
				defer func() { require.NoError(t, s.Unlock(ctx, txnFastReader, timestamp.Timestamp{})) }()

				lt.mu.RLock()
				l, ok := lt.mu.store.Get(row1[0])
				waiters := l.waiters.size()
				lt.mu.RUnlock()
				require.True(t, ok)
				require.Equal(t, 1, waiters, "FastFail must not leave a phantom waiter in queue")

				require.NoError(t, s.Unlock(ctx, txnHolder, timestamp.Timestamp{}))
				require.NoError(t, <-writerDone)
				require.NoError(t, s.Unlock(ctx, txnWriter, timestamp.Timestamp{}))
			})
		})
	}
}

func TestFastFailExactRowsConflictsCoveringRange(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(105)
			runner(t, table, func(ctx context.Context, s *service, lt *localLockTable) {
				txnRange := newTestTxnID(1)
				txnPoint := newTestTxnID(2)

				_, err := s.Lock(ctx, table, newTestRows(1, 5), txnRange, newTestRangeSharedOptions())
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Unlock(ctx, txnRange, timestamp.Timestamp{})) }()

				shFast := newTestRowSharedOptions().WithExactRows()
				shFast.Policy = pb.WaitPolicy_FastFail
				_, err = s.Lock(ctx, table, newTestRows(2, 3), txnPoint, shFast)
				require.ErrorIs(t, err, ErrLockConflict)
				defer func() { require.NoError(t, s.Unlock(ctx, txnPoint, timestamp.Timestamp{})) }()
			})
		})
	}
}

func TestRemoteFastFailConflictBoundedAndNoSpuriousGetBind(t *testing.T) {
	binding := pb.LockTable{ServiceID: "s1", Table: 106, Valid: true, Version: 1}
	var getBindCalls atomic.Int32
	var unlockCalls atomic.Int32
	runRemoteLockTableTests(
		t,
		binding,
		func(s Server) {
			s.RegisterMethodHandler(pb.Method_Lock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				writeResponse(getLogger(""), cancel, resp, ErrLockConflict, cs)
			})
			s.RegisterMethodHandler(pb.Method_GetBind, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				getBindCalls.Add(1)
				writeResponse(getLogger(""), cancel, resp, nil, cs)
			})
			s.RegisterMethodHandler(pb.Method_Unlock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				unlockCalls.Add(1)
				writeResponse(getLogger(""), cancel, resp, nil, cs)
			})
		},
		func(l *remoteLockTable, _ Server) {
			txnID := []byte("remote-nowait-txn")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			defer reuse.Free(txn, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			opts := LockOptions{
				LockOptions: newTestRowExclusiveOptions().WithExactRows(),
			}
			opts.Policy = pb.WaitPolicy_FastFail

			txn.Lock()
			txn.lockTableBindTouched(binding, l)
			for i := 0; i < 8; i++ {
				var gotErr error
				l.lock(ctx, txn, newTestRows(1, 2), opts, func(_ pb.Result, err error) {
					gotErr = err
				})
				require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrLockConflict), "got: %v", gotErr)
			}
			// Repeated remote conflicts must not accumulate rows in tableKeys or trigger TN GetBind.
			h := txn.lockHolders[binding.Group]
			require.Nil(t, h.tableKeys[binding.Table])
			require.Equal(t, int32(0), getBindCalls.Load())
			cutoff, hasCutoff := txn.remoteCutoffs[l]
			require.True(t, hasCutoff)
			require.Equal(t, int64(0), cutoff)
			// Closing still sends table-scoped Unlock for mixed-version cleanup safety.
			err := txn.closeWithoutFreeWithContext(ctx, txnID, timestamp.Timestamp{}, func(uint32, uint64) (lockTable, error) {
				return l, nil
			}, getLogger(""))
			txn.Unlock()
			require.NoError(t, err)
			require.Equal(t, int32(1), unlockCalls.Load())
		},
		func(pb.LockTable) {},
	)
}

func TestMultiCNRemoteFastFailMultiRowAtomic(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ownerSvc := ss[0]
		remoteSvc := ss[1]
		table := uint64(107)
		row0 := newTestRows(0)
		row1 := newTestRows(1)
		row2 := newTestRows(2)
		rows12 := newTestRows(1, 2)
		txn1 := newTestTxnID(1)
		txn2 := newTestTxnID(2)
		txn3 := newTestTxnID(3)

		exOpts := newTestRowExclusiveOptions().WithExactRows()
		exOpts.BypassLocalProxy = true
		exFast := exOpts
		exFast.Policy = pb.WaitPolicy_FastFail

		// Pin table ownership on ownerSvc (s1) with txn1 locking row2.
		_, err := ownerSvc.Lock(ctx, table, row2, txn1, exOpts)
		require.NoError(t, err)
		defer func() { require.NoError(t, ownerSvc.Unlock(ctx, txn1, timestamp.Timestamp{})) }()

		// Remote CN (s2) acquires row0 earlier in txn2, then fails FastFail on [row1, row2].
		_, err = remoteSvc.Lock(ctx, table, row0, txn2, exOpts)
		require.NoError(t, err)
		defer func() { require.NoError(t, remoteSvc.Unlock(ctx, txn2, timestamp.Timestamp{})) }()

		_, err = remoteSvc.Lock(ctx, table, rows12, txn2, exFast)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "got: %v", err)

		// Another txn on s2 immediately acquires row1 -> zero leaked partial grant on owner s1.
		_, err = remoteSvc.Lock(ctx, table, row1, txn3, exFast)
		require.NoError(t, err)
		defer func() { require.NoError(t, remoteSvc.Unlock(ctx, txn3, timestamp.Timestamp{})) }()

		// txn2 still holds earlier row0 lock.
		_, err = remoteSvc.Lock(ctx, table, row0, txn3, exFast)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "got: %v", err)
	})
}

func TestFastFailForwardLockMultiRowAtomic(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ownerSvc := ss[0]
		mirrorSvc := ss[1]
		table := uint64(108)
		row1 := newTestRows(1)
		row2 := newTestRows(2)
		rows12 := newTestRows(1, 2)
		txn1 := newTestTxnID(1)
		txn2 := newTestTxnID(2)
		txn3 := newTestTxnID(3)

		// Pin table on s1 and hold row2 with txn1.
		exOpts := newTestRowExclusiveOptions().WithExactRows()
		_, err := ownerSvc.Lock(ctx, table, row2, txn1, exOpts)
		require.NoError(t, err)
		defer func() { require.NoError(t, ownerSvc.Unlock(ctx, txn1, timestamp.Timestamp{})) }()

		// Forwarded FastFail lock from s2 -> coordinator s1 conflicts on row2 with zero partial grant on row1.
		fwdFast := exOpts
		fwdFast.Policy = pb.WaitPolicy_FastFail
		fwdFast.ForwardTo = ownerSvc.serviceID
		_, err = mirrorSvc.Lock(ctx, table, rows12, txn2, fwdFast)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "got: %v", err)

		// Third txn immediately acquires row1 -> zero leaked partial grant via ForwardLock.
		exFast := exOpts
		exFast.Policy = pb.WaitPolicy_FastFail
		_, err = ownerSvc.Lock(ctx, table, row1, txn3, exFast)
		require.NoError(t, err)
		require.NoError(t, ownerSvc.Unlock(ctx, txn3, timestamp.Timestamp{}))
	})
}

func TestFastFailRangeConflictNoWaiterAndEmptyLockGC(t *testing.T) {
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s := ss[0]
		const table = uint64(109)

		// Pin local lock table and inject an empty stale lock entry at key 1.
		row1 := newTestRows(1)
		row2 := newTestRows(2)
		row3 := newTestRows(3)
		txn1 := newTestTxnID(1)
		txn2 := newTestTxnID(2)
		_, err := s.Lock(ctx, table, row2, txn1, newTestRowExclusiveOptions().WithExactRows())
		require.NoError(t, err)
		defer func() { require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{})) }()

		lt := s.tableGroups.get(0, table)
		require.NotNil(t, lt)
		local := lt.(*localLockTable)
		local.mu.Lock()
		local.mu.store.Add(row1[0], Lock{
			value:   flagLockRow | flagLockExclusiveMode,
			holders: newHolders(),
			waiters: newWaiterQueue(),
		})
		local.mu.Unlock()

		// FastFail pre-check deletes the empty entry and acquires row1 cleanly.
		exFast := newTestRowExclusiveOptions().WithExactRows()
		exFast.Policy = pb.WaitPolicy_FastFail
		_, err = s.Lock(ctx, table, row1, txn2, exFast)
		require.NoError(t, err)
		defer func() { require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{})) }()

		// Range FastFail conflict must fail immediately without enqueuing any waiter.
		rangeFast := pb.LockOptions{
			Granularity: pb.Granularity_Range,
			Mode:        pb.LockMode_Exclusive,
			Policy:      pb.WaitPolicy_FastFail,
		}
		_, err = s.Lock(ctx, table, [][]byte{row1[0], row3[0]}, newTestTxnID(3), rangeFast)
		require.ErrorIs(t, err, ErrLockConflict)
		local.mu.Lock()
		l2, ok := local.mu.store.Get(row2[0])
		require.True(t, ok)
		require.Equal(t, 0, l2.waiters.size())
		local.mu.Unlock()
	})
}

func TestRemoteNonConflictErrorStillRecordsRemoteLocks(t *testing.T) {
	binding := pb.LockTable{ServiceID: "s1", Table: 110, Valid: true, Version: 1}
	runRemoteLockTableTests(
		t,
		binding,
		func(s Server) {
			s.RegisterMethodHandler(pb.Method_Lock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				writeResponse(getLogger(""), cancel, resp, ErrRemoteLockWaitTimeout, cs)
			})
		},
		func(l *remoteLockTable, _ Server) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			txnID := []byte("remote-timeout-txn")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			defer reuse.Free(txn, nil)
			opts := LockOptions{
				LockOptions: newTestRowExclusiveOptions().WithExactRows(),
			}
			opts.Policy = pb.WaitPolicy_FastFail
			txn.Lock()
			txn.lockTableBindTouched(binding, l)
			var gotErr error
			l.lock(ctx, txn, newTestRows(1), opts, func(_ pb.Result, err error) {
				gotErr = err
			})
			require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrRemoteLockWaitTimeout), "got: %v", gotErr)
			require.NotNil(t, txn.lockHolders[binding.Group].tableKeys[binding.Table])
			txn.Unlock()
		},
		func(pb.LockTable) {},
	)
}

func TestFastFailSameTxnSharedRangeDoesNotWidenExclusiveScope(t *testing.T) {
	for _, remote := range []bool{false, true} {
		modeName := "local"
		if remote {
			modeName = "remote"
		}
		t.Run(modeName, func(t *testing.T) {
			services := []string{"owner"}
			if remote {
				services = []string{"owner", "client"}
			}
			runLockServiceTests(t, services, func(_ *lockTableAllocator, ss []*service) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				owner := ss[0]
				caller := ss[0]
				if remote {
					caller = ss[1]
				}

				for idx, pointKey := range []byte{1, 3, 5} {
					table := uint64(120 + idx)
					tx1 := newTestTxnID(uint8(10 + idx*3))
					tx2 := newTestTxnID(uint8(11 + idx*3))
					tx3 := newTestTxnID(uint8(12 + idx*3))

					// Pin table ownership on owner.
					initTxn := newTestTxnID(uint8(90 + idx))
					_, err := owner.Lock(ctx, table, newTestRows(9), initTxn, newTestRowExclusiveOptions())
					require.NoError(t, err)
					require.NoError(t, owner.Unlock(ctx, initTxn, timestamp.Timestamp{}))

					// tx1 holds a covering Shared Range [1, 5].
					_, err = caller.Lock(ctx, table, newTestRows(1, 5), tx1, newTestRangeSharedOptions())
					require.NoError(t, err)

					// Control: another txn can share-lock unrelated row 4 before any point request.
					probeShared := newTestRowSharedOptions()
					probeShared.Policy = pb.WaitPolicy_FastFail
					_, err = owner.Lock(ctx, table, newTestRows(4), tx2, probeShared)
					require.NoError(t, err)
					require.NoError(t, owner.Unlock(ctx, tx2, timestamp.Timestamp{}))

					// Same-mode Shared ExactRows+FastFail re-entrance on point inside own Shared range succeeds.
					shFast := newTestRowSharedOptions().WithExactRows()
					shFast.Policy = pb.WaitPolicy_FastFail
					shFast.BypassLocalProxy = true
					_, err = caller.Lock(ctx, table, [][]byte{{pointKey}}, tx1, shFast)
					require.NoError(t, err)

					// Exclusive ExactRows+FastFail on [uncontested row 7, point inside sole-held Shared range]
					// must fail closed without upgrading the covering range OR partially granting row 7.
					exFast := newTestRowExclusiveOptions().WithExactRows()
					exFast.Policy = pb.WaitPolicy_FastFail
					exFast.BypassLocalProxy = true
					_, err = caller.Lock(ctx, table, [][]byte{{7}, {pointKey}}, tx1, exFast)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "point=%d got: %v", pointKey, err)

					// Verify both range endpoints stay Shared, row 7 was NOT partially granted,
					// and unrelated row 4 remains share-lockable.
					lt := owner.tableGroups.get(0, table).(*localLockTable)
					lt.mu.RLock()
					startLock, ok1 := lt.mu.store.Get([]byte{1})
					endLock, ok5 := lt.mu.store.Get([]byte{5})
					_, hasRow7 := lt.mu.store.Get([]byte{7})
					lt.mu.RUnlock()
					require.True(t, ok1 && ok5)
					require.True(t, startLock.isShared(), "range start must remain Shared")
					require.True(t, endLock.isShared(), "range end must remain Shared")
					require.False(t, hasRow7, "uncontested row 7 must not be partially granted")

					_, err = owner.Lock(ctx, table, newTestRows(7), tx2, exFast)
					require.NoError(t, err, "uncontested row 7 must stay exclusively lockable by another txn")
					require.NoError(t, owner.Unlock(ctx, tx2, timestamp.Timestamp{}))

					_, err = owner.Lock(ctx, table, newTestRows(4), tx2, probeShared)
					require.NoError(t, err, "unrelated row 4 must stay share-lockable")
					require.NoError(t, owner.Unlock(ctx, tx2, timestamp.Timestamp{}))

					// Multi-reader shared range: tx3 joins [1, 5] Shared -> tx1 Exclusive ExactRows+FastFail conflicts.
					_, err = owner.Lock(ctx, table, newTestRows(1, 5), tx3, newTestRangeSharedOptions())
					require.NoError(t, err)
					_, err = caller.Lock(ctx, table, [][]byte{{pointKey}}, tx1, exFast)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "multi-reader shared range must conflict, got: %v", err)
					require.NoError(t, owner.Unlock(ctx, tx3, timestamp.Timestamp{}))
					require.NoError(t, caller.Unlock(ctx, tx1, timestamp.Timestamp{}))

					// Sufficient-mode re-entrance: own Exclusive range [1, 5] allows Exclusive and Shared point NOWAIT.
					txEx := newTestTxnID(uint8(50 + idx))
					_, err = caller.Lock(ctx, table, newTestRows(1, 5), txEx, newTestRangeExclusiveOptions())
					require.NoError(t, err)
					_, err = caller.Lock(ctx, table, [][]byte{{pointKey}}, txEx, exFast)
					require.NoError(t, err)
					_, err = caller.Lock(ctx, table, [][]byte{{pointKey}}, txEx, shFast)
					require.NoError(t, err)
					lt.mu.RLock()
					startLock, _ = lt.mu.store.Get([]byte{1})
					endLock, _ = lt.mu.store.Get([]byte{5})
					lt.mu.RUnlock()
					require.False(t, startLock.isShared(), "exclusive range start must not downgrade")
					require.False(t, endLock.isShared(), "exclusive range end must not downgrade")
					require.NoError(t, caller.Unlock(ctx, txEx, timestamp.Timestamp{}))
				}
			})
		})
	}
}

const boundedCleanupTimeout = 5 * time.Second

// remoteHookSlot installs a single immutable startup hook on the target service
// via NewLockService options (before initRemote starts RPC workers) and swaps
// active barriers atomically so live service option fields are never mutated.
type remoteHookSlot struct {
	ownerID string
	active  atomic.Pointer[remoteHookBarrier]
}

func newRemoteHookSlot(ownerID string) (*remoteHookSlot, Option) {
	slot := &remoteHookSlot{ownerID: ownerID}
	opt := func(s *service) {
		if s.cfg.ServiceID == ownerID {
			s.option.beforeRemoteLockBindCheck = func() {
				if b := slot.active.Load(); b != nil {
					b.wait()
				}
			}
		}
	}
	return slot, opt
}

type remoteHookBarrier struct {
	ctx         context.Context
	slot        *remoteHookSlot
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func (s *remoteHookSlot) Arm(ctx context.Context) *remoteHookBarrier {
	b := &remoteHookBarrier{
		ctx:     ctx,
		slot:    s,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	s.active.Store(b)
	return b
}

func (b *remoteHookBarrier) wait() {
	b.enterOnce.Do(func() {
		close(b.entered)
		select {
		case <-b.release:
		case <-b.ctx.Done():
		}
	})
}

func (b *remoteHookBarrier) Release() {
	b.releaseOnce.Do(func() {
		close(b.release)
	})
}

func (b *remoteHookBarrier) Close() {
	b.slot.active.CompareAndSwap(b, nil)
	b.Release()
}

func (b *remoteHookBarrier) WaitEntered(
	ctx context.Context,
	earlyErrCh <-chan error,
) (entered bool, earlyErr error, waitErr error) {
	select {
	case <-b.entered:
		return true, nil, nil
	case err := <-earlyErrCh:
		return false, err, nil
	case <-ctx.Done():
		return false, nil, ctx.Err()
	}
}

func boundedUnlock(t *testing.T, svc *service, txnID []byte) {
	t.Helper()
	uCtx, cancel := context.WithTimeout(context.Background(), boundedCleanupTimeout)
	defer cancel()
	require.NoError(t, svc.UnlockWithContext(uCtx, txnID, timestamp.Timestamp{}))
}

func drainWorkerErrBounded(errCh <-chan error) {
	drainCtx, cancel := context.WithTimeout(context.Background(), boundedCleanupTimeout)
	defer cancel()
	select {
	case <-errCh:
	case <-drainCtx.Done():
	}
}

type unlockTimeoutClient struct {
	Client
	table    uint64
	fail     atomic.Bool
	attempts atomic.Int32
}

func (c *unlockTimeoutClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method == pb.Method_Unlock && req.LockTable.Table == c.table && c.fail.Load() {
		c.attempts.Add(1)
		return nil, ErrLockTimeout
	}
	return c.Client.Send(ctx, req)
}

func waitChanErr(ctx context.Context, ch <-chan error) (error, error) {
	select {
	case err := <-ch:
		return err, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func waitConditionBounded(ctx context.Context, timeout time.Duration, cond func() bool) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if cond() {
			return true
		}
		select {
		case <-deadline.C:
			return cond()
		case <-ctx.Done():
			return cond()
		case <-ticker.C:
		}
	}
}

func TestFastFailRemoteConflictRespectsDeadlockAbortPrecedence(t *testing.T) {
	hookSlot, hookOpt := newRemoteHookSlot("owner")
	runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		owner, requester := ss[0], ss[1]
		const table = uint64(130)
		row0, row1, row2 := newTestRows(0), newTestRows(1), newTestRows(2)
		rows12 := newTestRows(1, 2)

		exOpts := newTestRowExclusiveOptions().WithExactRows()
		exOpts.BypassLocalProxy = true
		exFast := exOpts
		exFast.Policy = pb.WaitPolicy_FastFail

		holder := newTestTxnID(1)
		_, err := owner.Lock(ctx, table, row2, holder, exOpts)
		require.NoError(t, err)
		defer boundedUnlock(t, owner, holder)

		// Subtest 1: Deadlock abort arrives while remote ExactRows+FastFail conflict RPC is in flight.
		t.Run("AbortBeforeConflictReturns", func(t *testing.T) {
			txnT := newTestTxnID(2)
			probe := newTestTxnID(3)
			_, err := requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			txnTUnlocked := false
			defer func() {
				if !txnTUnlocked {
					boundedUnlock(t, requester, txnT)
				}
			}()

			barrier := hookSlot.Arm(ctx)
			errCh := make(chan error, 1)
			workerDrained := false
			defer func() {
				barrier.Close()
				if !workerDrained {
					drainWorkerErrBounded(errCh)
				}
			}()
			go func() {
				_, lockErr := requester.Lock(ctx, table, rows12, txnT, exFast)
				errCh <- lockErr
			}()

			entered, earlyErr, waitErr := barrier.WaitEntered(ctx, errCh)
			if !entered && waitErr == nil {
				workerDrained = true
			}
			require.NoError(t, waitErr)
			require.True(t, entered, "RPC exited before entering owner hook: %v", earlyErr)

			requester.abortDeadlockTxn(pb.WaitTxn{TxnID: txnT}, ErrDeadLockDetected)
			at := requester.activeTxnHolder.getActiveTxn(txnT, false, "")
			require.NotNil(t, at)
			var deadlockFound, closing, fenced bool
			func() {
				at.Lock()
				defer at.Unlock()
				deadlockFound = at.deadlockFound
				closing = at.closing.Load()
				fenced = at.isFenced()
			}()
			require.True(t, deadlockFound)
			require.False(t, closing)
			require.False(t, fenced)

			barrier.Close()
			gotErr, waitErr := waitChanErr(ctx, errCh)
			workerDrained = waitErr == nil
			require.NoError(t, waitErr)
			require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrDeadLockDetected), "expected ErrDeadLockDetected, got: %v", gotErr)

			// Row 1 must have zero leaked lock on owner.
			_, err = owner.Lock(ctx, table, row1, probe, exFast)
			require.NoError(t, err)
			boundedUnlock(t, owner, probe)
			boundedUnlock(t, requester, txnT)
			txnTUnlocked = true
			// Prior row 0 must also be cleanly released after Unlock.
			_, err = owner.Lock(ctx, table, row0, probe, exFast)
			require.NoError(t, err)
			boundedUnlock(t, owner, probe)
		})

		// Subtest 2: Control without abort returns ErrLockConflict; abort afterwards causes next call to return deadlock.
		t.Run("NoAbortControlThenConflictBeforeAbort", func(t *testing.T) {
			txnC := newTestTxnID(4)
			probe := newTestTxnID(5)
			_, err := requester.Lock(ctx, table, row0, txnC, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, requester, txnC)

			_, err = requester.Lock(ctx, table, rows12, txnC, exFast)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "expected ErrLockConflict, got: %v", err)

			// Row 0 still held, row 1 free.
			_, err = owner.Lock(ctx, table, row1, probe, exFast)
			require.NoError(t, err)
			boundedUnlock(t, owner, probe)
			_, err = owner.Lock(ctx, table, row0, probe, exFast)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict))

			// Conflict before abort: abort now makes subsequent request observe ErrDeadLockDetected.
			requester.abortDeadlockTxn(pb.WaitTxn{TxnID: txnC}, ErrDeadLockDetected)
			_, err = requester.Lock(ctx, table, rows12, txnC, exFast)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected), "expected ErrDeadLockDetected, got: %v", err)
		})
	}, hookOpt)
}

func TestFastFailBindChangeAndUnlockPrecedenceOnConflict(t *testing.T) {
	row0, row1, row2 := newTestRows(0), newTestRows(1), newTestRows(2)
	rows12 := newTestRows(1, 2)
	exOpts := newTestRowExclusiveOptions().WithExactRows()
	exOpts.BypassLocalProxy = true
	exFast := exOpts
	exFast.Policy = pb.WaitPolicy_FastFail

	runRemoteCase := func(
		t *testing.T,
		table uint64,
		mutate func(ctx context.Context, owner, requester *service, txnT []byte, oldBind pb.LockTable) func(),
		assertErr func(t *testing.T, err error),
		skipFinalUnlock bool,
	) {
		hookSlot, hookOpt := newRemoteHookSlot("owner")
		runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			owner, requester := ss[0], ss[1]
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)
			probe := newTestTxnID(3)

			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			// Establish active txnT and cached remote route on requester.
			_, err = requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			txnTUnlocked := false
			defer func() {
				if !txnTUnlocked {
					boundedUnlock(t, requester, txnT)
				}
			}()
			oldBind := requester.tableGroups.get(0, table).getBind()

			barrier := hookSlot.Arm(ctx)
			errCh := make(chan error, 1)
			workerDrained := false
			defer func() {
				barrier.Close()
				if !workerDrained {
					drainWorkerErrBounded(errCh)
				}
			}()
			go func() {
				_, lockErr := requester.Lock(ctx, table, rows12, txnT, exFast)
				errCh <- lockErr
			}()

			entered, earlyErr, waitErr := barrier.WaitEntered(ctx, errCh)
			if !entered && waitErr == nil {
				workerDrained = true
			}
			require.NoError(t, waitErr)
			require.True(t, entered, "RPC exited before entering owner hook: %v", earlyErr)

			waitMutate := mutate(ctx, owner, requester, txnT, oldBind)
			barrier.Close()

			gotErr, waitErr := waitChanErr(ctx, errCh)
			workerDrained = waitErr == nil
			require.NoError(t, waitErr)
			if waitMutate != nil {
				waitMutate()
			}
			assertErr(t, gotErr)

			// Verify zero leaked lock on row 1 and zero queued waiters on row 2.
			local := owner.tableGroups.get(0, table).(*localLockTable)
			local.mu.RLock()
			_, hasRow1 := local.mu.store.Get(row1[0])
			l2, hasRow2 := local.mu.store.Get(row2[0])
			waitersOn2 := 0
			if hasRow2 && l2.waiters != nil {
				waitersOn2 = l2.waiters.size()
			}
			local.mu.RUnlock()
			require.False(t, hasRow1, "row 1 must not be partially granted")
			require.Equal(t, 0, waitersOn2, "FastFail must leave zero waiters")

			if !skipFinalUnlock {
				boundedUnlock(t, requester, txnT)
			}
			txnTUnlocked = true
			_, err = owner.Lock(ctx, table, newTestRows(0, 1), probe, exFast)
			require.NoError(t, err)
			boundedUnlock(t, owner, probe)
		}, hookOpt)
	}

	t.Run("RemoteSameOwnerVersionBumpFencesConflict", func(t *testing.T) {
		runRemoteCase(t, 131, func(ctx context.Context, _, requester *service, txnT []byte, oldBind pb.LockTable) func() {
			newBind := oldBind
			newBind.Version++
			requester.handleBindChanged(newBind)
			at := requester.activeTxnHolder.getActiveTxn(txnT, false, "")
			require.NotNil(t, at)
			require.True(t, waitConditionBounded(ctx, 2*time.Second, at.isFenced))
			return nil
		}, func(t *testing.T, err error) {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "got: %v", err)
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "got: %v", err)
		}, false)
	})

	t.Run("RemoteOwnerSwapFencesConflict", func(t *testing.T) {
		runRemoteCase(t, 132, func(ctx context.Context, _, requester *service, txnT []byte, oldBind pb.LockTable) func() {
			newBind := oldBind
			newBind.Version++
			newBind.ServiceID = "new-owner-service"
			requester.handleBindChanged(newBind)
			at := requester.activeTxnHolder.getActiveTxn(txnT, false, "")
			require.NotNil(t, at)
			require.True(t, waitConditionBounded(ctx, 2*time.Second, at.isFenced))
			return nil
		}, func(t *testing.T, err error) {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "got: %v", err)
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "got: %v", err)
		}, false)
	})

	t.Run("RemoteConcurrentUnlockClosingWinsOverConflict", func(t *testing.T) {
		runRemoteCase(t, 133, func(ctx context.Context, _, requester *service, txnT []byte, _ pb.LockTable) func() {
			at := requester.activeTxnHolder.getActiveTxn(txnT, false, "")
			require.NotNil(t, at)
			unlockDone := make(chan error, 1)
			go func() {
				unlockDone <- requester.UnlockWithContext(ctx, txnT, timestamp.Timestamp{})
			}()
			require.True(t, waitConditionBounded(ctx, 2*time.Second, at.closing.Load))
			return func() {
				unlockErr, waitErr := waitChanErr(ctx, unlockDone)
				require.NoError(t, waitErr)
				require.NoError(t, unlockErr)
				require.Nil(t, requester.activeTxnHolder.getActiveTxn(txnT, false, ""))
			}
		}, func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrTxnNotFound, "expected ErrTxnNotFound, got: %v", err)
		}, true)
	})

	t.Run("ForwardLockBindChangeWinsOverConflict", func(t *testing.T) {
		hookSlot, hookOpt := newRemoteHookSlot("owner")
		runLockServiceTests(t, []string{"owner", "coord", "mirror"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			owner, coord, mirror := ss[0], ss[1], ss[2]
			const table = uint64(134)
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)
			probe := newTestTxnID(3)

			// Pin table ownership on owner and hold row 2.
			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			// Pre-warm mirror -> coord -> owner forwarded remote route with row 0.
			fwdOpts := exOpts
			fwdOpts.ForwardTo = coord.serviceID
			_, err = mirror.Lock(ctx, table, row0, txnT, fwdOpts)
			require.NoError(t, err)
			txnTUnlocked := false
			defer func() {
				if !txnTUnlocked {
					boundedUnlock(t, coord, txnT)
				}
			}()
			oldBind := coord.tableGroups.get(0, table).getBind()
			require.Equal(t, owner.serviceID, oldBind.ServiceID)

			// Pause owner's remote lock handler while coord -> owner RPC is in flight.
			barrier := hookSlot.Arm(ctx)
			errCh := make(chan error, 1)
			workerDrained := false
			defer func() {
				barrier.Close()
				if !workerDrained {
					drainWorkerErrBounded(errCh)
				}
			}()

			fwdFast := exFast
			fwdFast.ForwardTo = coord.serviceID
			go func() {
				_, lockErr := mirror.Lock(ctx, table, rows12, txnT, fwdFast)
				errCh <- lockErr
			}()

			entered, earlyErr, waitErr := barrier.WaitEntered(ctx, errCh)
			if !entered && waitErr == nil {
				workerDrained = true
			}
			require.NoError(t, waitErr)
			require.True(t, entered, "forwarded RPC exited before entering owner hook: %v", earlyErr)

			newBind := oldBind
			newBind.Version++
			newBind.ServiceID = "new-owner-after-forward"
			coord.handleBindChanged(newBind)
			at := coord.activeTxnHolder.getActiveTxn(txnT, false, "")
			require.NotNil(t, at)
			require.True(t, waitConditionBounded(ctx, 2*time.Second, at.isFenced))
			barrier.Close()

			gotErr, waitErr := waitChanErr(ctx, errCh)
			workerDrained = waitErr == nil
			require.NoError(t, waitErr)
			require.False(t, moerr.IsMoErrCode(gotErr, moerr.ErrLockConflict), "bind change must not return ErrLockConflict, got: %v", gotErr)
			require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrLockTableBindChanged), "expected ErrLockTableBindChanged, got: %v", gotErr)

			// Verify zero leaked lock on row 1 and zero queued waiters on row 2 at owner.
			local := owner.tableGroups.get(0, table).(*localLockTable)
			local.mu.RLock()
			_, hasRow1 := local.mu.store.Get(row1[0])
			l2, hasRow2 := local.mu.store.Get(row2[0])
			waitersOn2 := 0
			if hasRow2 && l2.waiters != nil {
				waitersOn2 = l2.waiters.size()
			}
			local.mu.RUnlock()
			require.False(t, hasRow1, "row 1 must not be partially granted on forwarded conflict")
			require.Equal(t, 0, waitersOn2, "FastFail must leave zero waiters on forwarded conflict")

			boundedUnlock(t, coord, txnT)
			txnTUnlocked = true
			_, err = owner.Lock(ctx, table, newTestRows(0, 1), probe, exFast)
			require.NoError(t, err)
			boundedUnlock(t, owner, probe)
		}, hookOpt)
	})
}

func TestFastFailBarrierBoundedNegativeExits(t *testing.T) {
	row0, row2 := newTestRows(0), newTestRows(2)
	rows12 := newTestRows(1, 2)
	exOpts := newTestRowExclusiveOptions().WithExactRows()
	exOpts.BypassLocalProxy = true
	exFast := exOpts
	exFast.Policy = pb.WaitPolicy_FastFail

	t.Run("EarlyRPCReturnBeforeHook", func(t *testing.T) {
		hookSlot, hookOpt := newRemoteHookSlot("owner")
		runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			owner, requester := ss[0], ss[1]
			const table = uint64(135)
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)

			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			_, err = requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, requester, txnT)

			// Abort txnT before Lock so requester fails locally without reaching owner's hook.
			requester.abortDeadlockTxn(pb.WaitTxn{TxnID: txnT}, ErrDeadLockDetected)

			barrier := hookSlot.Arm(ctx)
			errCh := make(chan error, 1)
			workerDrained := false
			defer func() {
				barrier.Close()
				if !workerDrained {
					drainWorkerErrBounded(errCh)
				}
			}()
			go func() {
				_, lockErr := requester.Lock(ctx, table, rows12, txnT, exFast)
				errCh <- lockErr
			}()

			start := time.Now()
			entered, earlyErr, waitErr := barrier.WaitEntered(ctx, errCh)
			if !entered && waitErr == nil {
				workerDrained = true
			}
			require.NoError(t, waitErr)
			require.False(t, entered, "aborted txn must return before entering owner hook")
			require.True(t, moerr.IsMoErrCode(earlyErr, moerr.ErrDeadLockDetected), "got: %v", earlyErr)
			require.Less(t, time.Since(start), 2*time.Second)
		}, hookOpt)
	})

	t.Run("FenceNeverPublishesExitsBoundedAndCleansOwnerWorker", func(t *testing.T) {
		hookSlot, hookOpt := newRemoteHookSlot("owner")
		runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			owner, requester := ss[0], ss[1]
			const table = uint64(136)
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)

			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			_, err = requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, requester, txnT)
			oldBind := requester.tableGroups.get(0, table).getBind()

			errCh := make(chan error, 1)
			workerDrained := false
			defer func() {
				if !workerDrained {
					drainWorkerErrBounded(errCh)
				}
			}()
			start := time.Now()
			func() {
				barrier := hookSlot.Arm(ctx)
				defer barrier.Close()

				go func() {
					_, lockErr := requester.Lock(ctx, table, rows12, txnT, exFast)
					errCh <- lockErr
				}()

				entered, earlyErr, waitErr := barrier.WaitEntered(ctx, errCh)
				if !entered && waitErr == nil {
					workerDrained = true
				}
				require.NoError(t, waitErr)
				require.True(t, entered, "unexpected early exit: %v", earlyErr)

				// Inject unchanged binding so fence never publishes; exit early via defer barrier.Close().
				requester.handleBindChanged(oldBind)
				at := requester.activeTxnHolder.getActiveTxn(txnT, false, "")
				require.NotNil(t, at)
				require.False(t, waitConditionBounded(ctx, 50*time.Millisecond, at.isFenced))
			}()

			gotErr, waitErr := waitChanErr(ctx, errCh)
			workerDrained = waitErr == nil
			require.NoError(t, waitErr)
			require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrLockConflict), "got: %v", gotErr)
			require.Less(t, time.Since(start), 2*time.Second)
		}, hookOpt)
	})

	t.Run("ClosingNeverTriggersExitsBoundedAndCleansOwnerWorker", func(t *testing.T) {
		hookSlot, hookOpt := newRemoteHookSlot("owner")
		runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			owner, requester := ss[0], ss[1]
			const table = uint64(137)
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)

			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			_, err = requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, requester, txnT)

			errCh := make(chan error, 1)
			workerDrained := false
			defer func() {
				if !workerDrained {
					drainWorkerErrBounded(errCh)
				}
			}()
			start := time.Now()
			func() {
				barrier := hookSlot.Arm(ctx)
				defer barrier.Close()

				go func() {
					_, lockErr := requester.Lock(ctx, table, rows12, txnT, exFast)
					errCh <- lockErr
				}()

				entered, earlyErr, waitErr := barrier.WaitEntered(ctx, errCh)
				if !entered && waitErr == nil {
					workerDrained = true
				}
				require.NoError(t, waitErr)
				require.True(t, entered, "unexpected early exit: %v", earlyErr)

				// Do not trigger Unlock; closing stays false and defer barrier.Close() unblocks owner worker.
				at := requester.activeTxnHolder.getActiveTxn(txnT, false, "")
				require.NotNil(t, at)
				require.False(t, waitConditionBounded(ctx, 50*time.Millisecond, at.closing.Load))
			}()

			gotErr, waitErr := waitChanErr(ctx, errCh)
			workerDrained = waitErr == nil
			require.NoError(t, waitErr)
			require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrLockConflict), "got: %v", gotErr)
			require.Less(t, time.Since(start), 2*time.Second)
		}, hookOpt)
	})

	t.Run("UnlockTimeoutExitsBoundedViaUnlockWithContext", func(t *testing.T) {
		runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			owner, requester := ss[0], ss[1]
			const table = uint64(138)
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)
			probe := newTestTxnID(3)

			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			faultClient := &unlockTimeoutClient{
				Client: requester.remote.client,
				table:  table,
			}
			requester.remote.client = faultClient
			defer faultClient.fail.Store(false)

			_, err = requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			txnTUnlocked := false
			defer func() {
				faultClient.fail.Store(false)
				if !txnTUnlocked {
					boundedUnlock(t, requester, txnT)
				}
			}()

			faultClient.fail.Store(true)
			shortCtx, shortCancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer shortCancel()
			start := time.Now()
			err = requester.UnlockWithContext(shortCtx, txnT, timestamp.Timestamp{})
			elapsed := time.Since(start)
			require.Error(t, err)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Less(t, elapsed, 2*time.Second, "UnlockWithContext must honor bounded context on ErrLockWaitTimeout")
			require.GreaterOrEqual(t, faultClient.attempts.Load(), int32(1))

			// Rescue cleanup after clearing the injected timeout releases row 0 cleanly.
			faultClient.fail.Store(false)
			boundedUnlock(t, requester, txnT)
			txnTUnlocked = true
			_, err = owner.Lock(ctx, table, row0, probe, exFast)
			require.NoError(t, err)
			boundedUnlock(t, owner, probe)
		})
	})

	t.Run("LateHandlerAfterWaiterCancelNoRaceAndNoStaleBleed", func(t *testing.T) {
		hookSlot, hookOpt := newRemoteHookSlot("owner")
		runLockServiceTests(t, []string{"owner", "requester"}, func(_ *lockTableAllocator, ss []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			owner, requester := ss[0], ss[1]
			const table = uint64(139)
			holder := newTestTxnID(1)
			txnT := newTestTxnID(2)

			_, err := owner.Lock(ctx, table, row2, holder, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, owner, holder)

			_, err = requester.Lock(ctx, table, row0, txnT, exOpts)
			require.NoError(t, err)
			defer boundedUnlock(t, requester, txnT)

			// Exercise both (a) entered-then-concurrent cancel+close and (b) unawaited
			// rapid cancel+close so a late owner handler races barrier teardown.
			for iter := 0; iter < 8; iter++ {
				iterCtx, iterCancel := context.WithTimeout(ctx, 3*time.Second)
				reqCtx, reqCancel := context.WithTimeout(iterCtx, 2*time.Second)
				barrier := hookSlot.Arm(iterCtx)
				errCh := make(chan error, 1)
				go func() {
					_, lockErr := requester.Lock(reqCtx, table, rows12, txnT, exFast)
					errCh <- lockErr
				}()

				if iter%2 == 0 {
					entered, _, waitErr := barrier.WaitEntered(iterCtx, errCh)
					require.NoError(t, waitErr)
					if entered {
						var wg sync.WaitGroup
						wg.Add(2)
						go func() {
							defer wg.Done()
							reqCancel()
						}()
						go func() {
							defer wg.Done()
							barrier.Close()
						}()
						wg.Wait()
						_, waitErr = waitChanErr(iterCtx, errCh)
						require.NoError(t, waitErr)
					} else {
						barrier.Close()
					}
				} else {
					// Race immediate waiter cancellation and barrier close against in-flight RPC delivery.
					reqCancel()
					barrier.Close()
					_, waitErr := waitChanErr(iterCtx, errCh)
					require.NoError(t, waitErr)
				}
				reqCancel()
				iterCancel()
			}

			require.Nil(t, hookSlot.active.Load(), "closed barrier must not remain armed in hook slot")
			start := time.Now()
			_, err = requester.Lock(ctx, table, rows12, txnT, exFast)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "subsequent request must not hit stale barrier, got: %v", err)
			require.Less(t, time.Since(start), 2*time.Second)
		}, hookOpt)
	})
}
