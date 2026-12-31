// Copyright 2024 Matrix Origin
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
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func TestUnlockOrphanTxn(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte{1}
			txn2 := []byte{2}
			table1 := uint64(1)

			// table1 on l1
			mustAddTestLock(t, ctx, l1, table1, txn1, [][]byte{{1}}, pb.Granularity_Row)

			// txn2 lock row 2 on remote.
			mustAddTestLock(t, ctx, l2, table1, txn2, [][]byte{{2}}, pb.Granularity_Row)
			// l2 shutdown
			assert.NoError(t, l2.Close())

			// wait until txn2 unlocked
			for {
				txn := l1.activeTxnHolder.getActiveTxn(txn2, false, "")
				if txn == nil {
					return
				}
				time.Sleep(time.Millisecond * 100)
			}
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = time.Second
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 100
		},
	)
}

func TestRemoteSessionLockIsNotUnlockedAsOrphan(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(_ *lockTableAllocator, s []*service) {
			owner := s[0]
			session := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
			defer cancel()

			const table = uint64(27380)
			row := [][]byte{[]byte("session-lock")}
			holderTxn := []byte("mo-user-level-lock\x00sys:session\x00name\x0045\x00nonce")
			waiterTxn := []byte("waiter")
			warmupTxn := []byte("warmup")

			// Bind the table to the intended owner before the remote session
			// creates the holder.
			mustAddTestLock(t, ctx, owner, table, warmupTxn,
				[][]byte{[]byte("warmup-row")}, pb.Granularity_Row)
			require.NoError(t, owner.Unlock(ctx, warmupTxn, timestamp.Timestamp{}))

			require.NoError(t, session.RegisterExternalTxn(holderTxn))
			defer session.UnregisterExternalTxn(holderTxn)

			// The first service owns the table; the session on s2 holds its row
			// remotely. Unlike a transaction, a user-level lock is intentionally
			// absent from Config.TxnIterFunc while its SQL session remains alive.
			mustAddTestLock(t, ctx, session, table, holderTxn, row, pb.Granularity_Row)
			bind, err := owner.GetLockTableBind(0, table)
			require.NoError(t, err)
			require.Equal(t, owner.GetServiceID(), bind.ServiceID)

			waiterDone := make(chan error, 1)
			go func() {
				_, err := owner.Lock(ctx, table, row, waiterTxn, newTestRowExclusiveOptions())
				waiterDone <- err
			}()
			require.NoError(t, WaitWaiters(owner, 0, table, row[0], 1))

			lockTable, err := owner.getLockTable(ctx, 0, table)
			require.NoError(t, err)
			lt := lockTable.(*localLockTable)
			require.True(t, owner.activeTxnHolder.hasRemoteLockBind(
				session.GetServiceID(),
				lt.getBind(),
				owner.cfg.RemoteLockTimeout.Duration,
			), "the test must exercise remote transaction liveness, not dead-service recovery")
			// Run the same orphan check synchronously so this assertion cannot
			// pass merely because the background checker was not scheduled yet.
			owner.events.checkOrphan(checkOrphan{
				lt:  lt,
				key: row[0],
			})
			holder, exists, err := owner.GetLockHolder(
				ctx,
				table,
				row[0],
				newTestRowExclusiveOptions(),
			)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, holderTxn, holder.TxnID,
				"the live remote session must remain the lock holder")

			require.NoError(t, session.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			session.UnregisterExternalTxn(holderTxn)
			select {
			case err := <-waiterDone:
				require.NoError(t, err)
			case <-ctx.Done():
				require.NoError(t, ctx.Err())
			}
			require.NoError(t, owner.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
		},
		nil,
	)
}

func TestCannotUnlockOrphanTxnWithCommunicationInterruption(t *testing.T) {
	var pause atomic.Bool
	remoteLockTimeout := time.Second
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte{1}
			txn2 := []byte{2}
			table1 := uint64(1)

			// table1 on l1
			mustAddTestLock(t, ctx, l1, table1, txn1, [][]byte{{1}}, pb.Granularity_Row)

			// txn2 lock row 2 on remote.
			mustAddTestLock(t, ctx, l2, table1, txn2, [][]byte{{2}}, pb.Granularity_Row)

			// skip all keep remote lock request and valid service request
			pause.Store(true)

			time.Sleep(remoteLockTimeout * 2)
			txn := l1.activeTxnHolder.getActiveTxn(txn2, false, "")
			assert.NotNil(t, txn)
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = remoteLockTimeout
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 100
			c.RPC.BackendOptions = append(c.RPC.BackendOptions,
				morpc.WithBackendFilter(
					func(req morpc.Message, _ string) bool {
						if m, ok := req.(*pb.Request); ok {
							skip := pause.Load() &&
								(m.Method == pb.Method_KeepRemoteLock ||
									m.Method == pb.Method_ValidateService)
							return !skip
						}
						return true
					}))
		},
	)
}

func TestCannotUnlockOrphanTxnWithCommittingInAllocator(t *testing.T) {
	txn1 := []byte{1}
	txn2 := []byte{2}
	activeTxns := [][]byte{txn1, txn2}

	remoteLockTimeout := time.Second
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10000)
			defer cancel()

			txn1 := []byte{1}
			txn2 := []byte{2}
			table1 := uint64(1)

			alloc.getCtl(l1.GetServiceID()).beginCommit(string(txn1))
			alloc.getCtl(l2.GetServiceID()).beginCommit(string(txn2))

			// table1 on l1
			mustAddTestLock(t, ctx, l1, table1, txn1, [][]byte{{1}}, pb.Granularity_Row)
			// txn2 lock row 2 on remote.
			mustAddTestLock(t, ctx, l2, table1, txn2, [][]byte{{2}}, pb.Granularity_Row)

			require.NoError(t, l2.Close())

			time.Sleep(remoteLockTimeout * 2)
			txn := l1.activeTxnHolder.getActiveTxn(txn2, false, "")
			assert.NotNil(t, txn)
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = remoteLockTimeout
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 100
			c.TxnIterFunc = newTestTxnIterFunc(activeTxns...)
		},
	)
}

func TestUnlockOrphanTxnWithServiceRestart(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte{1}
			txn2 := []byte{2}
			table1 := uint64(1)

			// table1 on l1
			mustAddTestLock(t, ctx, l1, table1, txn1, [][]byte{{1}}, pb.Granularity_Row)

			// txn2 lock row 2 on remote.
			mustAddTestLock(t, ctx, l2, table1, txn2, [][]byte{{2}}, pb.Granularity_Row)

			// l2 restart
			assert.NoError(t, l2.Close())
			cfg := l2.cfg
			l22 := NewLockService(cfg)
			defer l22.Close()

			// wait until txn2 unlocked
			for {
				txn := l1.activeTxnHolder.getActiveTxn(txn2, false, "")
				if txn == nil {
					return
				}
				time.Sleep(time.Millisecond * 100)
			}
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = time.Second
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 100
		},
	)
}

func TestUnlockOrphanTxnWhenBindHeartbeatMissing(t *testing.T) {
	remoteLockTimeout := time.Millisecond * 200
	activeTxns := [][]byte{[]byte("anchor"), []byte("holder"), []byte("waiter")}
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			anchorTxn := []byte("anchor")
			holderTxn := []byte("holder")
			waiterTxn := []byte("waiter")
			table1 := uint64(1)
			row1 := []byte{1}
			row2 := []byte{2}

			mustAddTestLock(t, ctx, l1, table1, anchorTxn, [][]byte{row2}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, l2, table1, holderTxn, [][]byte{row1}, pb.Granularity_Row)
			require.NotNil(t, l1.activeTxnHolder.getActiveTxn(holderTxn, false, ""))

			// Route-cache eviction no longer stops a live transaction's bind
			// heartbeat. Stop the keeper explicitly to exercise the missing-heartbeat
			// orphan path.
			require.NoError(t, l2.remote.keeper.Close())
			l2.tableGroups.removeWithFilter(func(id uint64, _ lockTable) bool {
				return id == table1
			}, closeReasonBindChanged)

			doneC := make(chan struct{})
			go func() {
				defer close(doneC)
				mustAddTestLock(t, ctx, l1, table1, waiterTxn, [][]byte{row1}, pb.Granularity_Row)
			}()

			select {
			case <-doneC:
			case <-ctx.Done():
				require.FailNow(t, "waiter txn still blocked after bind heartbeat timeout")
			}

			require.Eventually(t, func() bool {
				return l1.activeTxnHolder.getActiveTxn(holderTxn, false, "") == nil
			}, time.Second*3, time.Millisecond*50)
			require.NoError(t, l1.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, anchorTxn, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = remoteLockTimeout
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 50
			c.TxnIterFunc = newTestTxnIterFunc(activeTxns...)
		},
	)
}

func TestKeepRemoteLockRefreshesAllRemoteBinds(t *testing.T) {
	remoteLockTimeout := time.Millisecond * 200
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			anchor1 := []byte("anchor1")
			anchor2 := []byte("anchor2")
			holder1 := []byte("holder1")
			holder2 := []byte("holder2")
			row1 := []byte{1}
			row2 := []byte{2}
			table1 := uint64(1)
			table2 := uint64(2)

			mustAddTestLock(t, ctx, l1, table1, anchor1, [][]byte{row2}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, l1, table2, anchor2, [][]byte{row2}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, l2, table1, holder1, [][]byte{row1}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, l2, table2, holder2, [][]byte{row1}, pb.Granularity_Row)

			bind1 := l1.tableGroups.get(0, table1).getBind()
			bind2 := l1.tableGroups.get(0, table2).getBind()

			require.Eventually(t, func() bool {
				return l1.activeTxnHolder.hasRemoteLockBind(l2.serviceID, bind1, remoteLockTimeout) &&
					l1.activeTxnHolder.hasRemoteLockBind(l2.serviceID, bind2, remoteLockTimeout)
			}, time.Second*3, time.Millisecond*50)

			time.Sleep(remoteLockTimeout * 2)

			require.True(t, l1.activeTxnHolder.hasRemoteLockBind(l2.serviceID, bind1, remoteLockTimeout))
			require.True(t, l1.activeTxnHolder.hasRemoteLockBind(l2.serviceID, bind2, remoteLockTimeout))

			require.NoError(t, l2.Unlock(ctx, holder1, timestamp.Timestamp{}))
			require.NoError(t, l2.Unlock(ctx, holder2, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, anchor1, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, anchor2, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = remoteLockTimeout
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 50
		},
	)
}

func TestCannotUnlockStaleBindTxnWithCommittingInAllocator(t *testing.T) {
	remoteLockTimeout := time.Millisecond * 200
	activeTxns := [][]byte{[]byte("anchor"), []byte("holder"), []byte("waiter")}
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			anchorTxn := []byte("anchor")
			holderTxn := []byte("holder")
			waiterTxn := []byte("waiter")
			table1 := uint64(1)
			row1 := []byte{1}
			row2 := []byte{2}

			mustAddTestLock(t, ctx, l1, table1, anchorTxn, [][]byte{row2}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, l2, table1, holderTxn, [][]byte{row1}, pb.Granularity_Row)
			alloc.getCtl(l2.GetServiceID()).beginCommit(string(holderTxn))

			l2.tableGroups.removeWithFilter(func(id uint64, _ lockTable) bool {
				return id == table1
			}, closeReasonBindChanged)

			doneC := make(chan struct{})
			go func() {
				defer close(doneC)
				mustAddTestLock(t, ctx, l1, table1, waiterTxn, [][]byte{row1}, pb.Granularity_Row)
			}()

			select {
			case <-doneC:
				require.FailNow(t, "waiter txn was unlocked while holder txn was still committing")
			case <-time.After(remoteLockTimeout * 3):
			}

			require.NotNil(t, l1.activeTxnHolder.getActiveTxn(holderTxn, false, ""))
			require.NoError(t, l1.Unlock(ctx, holderTxn, timestamp.Timestamp{}))

			select {
			case <-doneC:
			case <-ctx.Done():
				require.FailNow(t, "waiter txn did not resume after holder unlock")
			}

			require.NoError(t, l1.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, anchorTxn, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = remoteLockTimeout
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 50
			c.TxnIterFunc = newTestTxnIterFunc(activeTxns...)
		},
	)
}

func TestUnlockLiveBindRemoteTxnWithFenceWhenCannotCommit(t *testing.T) {
	remoteLockTimeout := time.Millisecond * 200
	anchorTxn := []byte("anchor")
	holderTxn := []byte("holder")
	waiterTxn := []byte("waiter")
	exposeHolder := atomic.Bool{}
	exposeHolder.Store(true)

	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table1 := uint64(1)
			row1 := []byte{1}
			row2 := []byte{2}

			mustAddTestLock(t, ctx, l1, table1, anchorTxn, [][]byte{row2}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, l2, table1, holderTxn, [][]byte{row1}, pb.Granularity_Row)

			bind := l1.tableGroups.get(0, table1).getBind()
			require.Eventually(t, func() bool {
				return l1.activeTxnHolder.hasRemoteLockBind(l2.serviceID, bind, remoteLockTimeout)
			}, time.Second*3, time.Millisecond*50)

			exposeHolder.Store(false)
			resultC := make(chan pb.Result, 1)
			go func() {
				resultC <- mustAddTestLock(t, ctx, l1, table1, waiterTxn, [][]byte{row1}, pb.Granularity_Row)
			}()

			var result pb.Result
			select {
			case result = <-resultC:
			case <-ctx.Done():
				require.FailNow(t, "waiter txn did not resume after fenced orphan unlock")
			}

			require.True(t, result.HasConflict)
			require.True(t, result.HasPrevCommit)
			require.False(t, result.Timestamp.IsEmpty())

			require.NoError(t, l2.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, anchorTxn, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.RemoteLockTimeout.Duration = remoteLockTimeout
			c.KeepRemoteLockDuration.Duration = time.Millisecond * 50
			c.TxnIterFunc = func(f func([]byte) bool) {
				if exposeHolder.Load() && !f(holderTxn) {
					return
				}
				for _, txn := range [][]byte{anchorTxn, waiterTxn} {
					if !f(txn) {
						return
					}
				}
			}
		},
	)
}

type delayedValidationClient struct {
	Client
	beforeFailure func(string)
}

func (c delayedValidationClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method == pb.Method_ValidateService {
		c.beforeFailure(req.ValidateService.ServiceID)
		return nil, moerr.NewBackendCannotConnectNoCtx()
	}
	return c.Client.Send(ctx, req)
}

func TestRemoteLockDuringTimeoutValidation(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2"}, 10*time.Second,
		func(alloc *lockTableAllocator, services []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			owner, peer := services[0], services[1]
			anchor, old, fresh := []byte("anchor"), []byte("old"), []byte("fresh")
			mustAddTestLock(t, ctx, owner, 1, anchor, [][]byte{{1}}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, peer, 1, old, [][]byte{{2}}, pb.Granularity_Row)
			h := owner.activeTxnHolder.(*mapBasedTxnHolder)
			h.mu.Lock()
			h.mu.remoteServices[peer.serviceID].Value.(*remote).time = time.Now().Add(-time.Minute)
			h.mu.Unlock()

			// Deliver a real remote Lock before a delayed validation failure.
			probed := false
			client := owner.remote.client
			defer func() { owner.remote.client = client }()
			owner.remote.client = delayedValidationClient{client, func(sid string) {
				require.Equal(t, peer.serviceID, sid)
				probed = true
				mustAddTestLock(t, ctx, peer, 1, fresh, [][]byte{{3}}, pb.Granularity_Row)
			}}
			fences := make(map[string]timestamp.Timestamp)
			removed := h.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fences, time.Second)
			require.True(t, probed)
			binds := []pb.LockTable{owner.tableGroups.get(0, 1).getBind()}
			invalid, err := alloc.Valid(peer.serviceID, fresh, binds)
			require.NoError(t, err)
			require.Empty(t, invalid)
			alloc.FinishCommit(peer.serviceID, fresh, binds)
			require.Empty(t, removed)
			require.Empty(t, fences)
			require.NoError(t, peer.Unlock(ctx, fresh, timestamp.Timestamp{}))
			require.NoError(t, peer.Unlock(ctx, old, timestamp.Timestamp{}))
			require.NoError(t, owner.Unlock(ctx, anchor, timestamp.Timestamp{}))
		}, func(c *Config) {
			c.RemoteLockTimeout.Duration = time.Hour
			c.KeepRemoteLockDuration.Duration = time.Minute
		})
}

func TestGetTimeoutRemoveTxnMixedActivity(t *testing.T) {
	var h *mapBasedTxnHolder
	fence := timestamp.Timestamp{PhysicalTime: 10}
	committing, abandoned := []byte("committing"), []byte("abandoned")
	h = newMapBasedTxnHandler("owner", getLogger(""), newFixedSlicePool(16),
		func(sid string) (bool, error) {
			if sid == "renewed" {
				h.keepRemoteActiveTxn(sid)
			}
			return false, nil
		},
		func(orphans []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			require.Len(t, orphans, 1)
			require.Equal(t, "stale", orphans[0].Service)
			require.ElementsMatch(t, [][]byte{committing, abandoned}, orphans[0].Txn)
			return pb.CannotCommitResponse{CommittingTxn: [][]byte{committing}, FenceTS: fence}, nil
		}, nil).(*mapBasedTxnHolder)
	defer h.close()
	h.getActiveTxn([]byte("live"), true, "renewed")
	h.getActiveTxn(committing, true, "stale")
	h.getActiveTxn(abandoned, true, "stale")
	for _, e := range h.mu.remoteServices {
		e.Value.(*remote).time = time.Now().Add(-time.Minute)
	}
	fences := make(map[string]timestamp.Timestamp)
	removed := h.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fences, time.Second)
	require.Equal(t, [][]byte{abandoned}, removed)
	require.Equal(t, map[string]timestamp.Timestamp{string(abandoned): fence}, fences)
	require.Contains(t, h.mu.remoteServices, "renewed")
}

func TestHeartbeatDuringOrphanNotification(t *testing.T) {
	var h *mapBasedTxnHolder
	fence := timestamp.Timestamp{PhysicalTime: 10}
	h = newMapBasedTxnHandler("owner", getLogger(""), newFixedSlicePool(16),
		func(string) (bool, error) { return false, moerr.NewBackendCannotConnectNoCtx() },
		func(orphans []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			h.keepRemoteActiveTxn("peer")
			return pb.CannotCommitResponse{FenceTS: fence}, nil
		}, nil).(*mapBasedTxnHolder)
	defer h.close()
	txn := []byte("old")
	h.getActiveTxn(txn, true, "peer")
	h.mu.remoteServices["peer"].Value.(*remote).time = time.Now().Add(-time.Minute)
	fences := make(map[string]timestamp.Timestamp)
	removed := h.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fences, time.Second)
	// An issued TN fence still applies, but the renewed peer must stay tracked.
	require.Equal(t, [][]byte{txn}, removed)
	require.Equal(t, fence, fences[string(txn)])
	require.Contains(t, h.mu.remoteServices, "peer")
	require.Equal(t, 1, h.mu.dequeue.Len())
}

func TestGetTimeoutRemoveTxn(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{FenceTS: timestamp.Timestamp{PhysicalTime: 10}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)

	txnID1 := []byte("txn1")
	hold.getActiveTxn(txnID1, true, "s1")
	txnID2 := []byte("txn2")
	hold.getActiveTxn(txnID2, true, "s2")

	// s1(now-10s), s2(now-5s)
	now := time.Now()
	hold.mu.remoteServices["s1"].Value.(*remote).time = now.Add(-time.Second * 10)
	hold.mu.remoteServices["s2"].Value.(*remote).time = now.Add(-time.Second * 5)

	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	txns := hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*20)
	assert.Equal(t, 0, len(txns))

	// s1 timeout
	txns = hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*8)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID1))
	hold.mu.RLock()
	assert.Equal(t, 1, hold.mu.dequeue.Len())
	assert.Equal(t, 1, len(hold.mu.remoteServices))
	hold.mu.RUnlock()

	// s2 timeout
	txns = hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*2)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID2))
	hold.mu.RLock()
	assert.Equal(t, 0, hold.mu.dequeue.Len())
	assert.Equal(t, 0, len(hold.mu.remoteServices))
	hold.mu.RUnlock()
}

func TestGetTimeoutRemoveTxnWithValid(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return sid == "s1", nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{FenceTS: timestamp.Timestamp{PhysicalTime: 10}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)

	txnID1 := []byte("txn1")
	hold.getActiveTxn(txnID1, true, "s1")
	txnID2 := []byte("txn2")
	hold.getActiveTxn(txnID2, true, "s2")

	// s1(now-10s), s2(now-5s)
	now := time.Now()
	hold.mu.remoteServices["s1"].Value.(*remote).time = now.Add(-time.Second * 10)
	hold.mu.remoteServices["s2"].Value.(*remote).time = now.Add(-time.Second * 5)

	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	txns := hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*20)
	assert.Equal(t, 0, len(txns))
	hold.mu.RLock()
	assert.Equal(t, 2, hold.mu.dequeue.Len())
	assert.Equal(t, 2, len(hold.mu.remoteServices))
	hold.mu.RUnlock()

	// s1 timeout
	txns = hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*8)
	assert.Equal(t, 0, len(txns))
	hold.mu.RLock()
	assert.Equal(t, 2, hold.mu.dequeue.Len())
	assert.Equal(t, 2, len(hold.mu.remoteServices))
	hold.mu.RUnlock()

	// s2 timeout
	txns = hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*2)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID2))
	hold.mu.RLock()
	assert.Equal(t, 1, hold.mu.dequeue.Len())
	assert.Equal(t, 1, len(hold.mu.remoteServices))
	hold.mu.RUnlock()
}

func TestGetTimeoutRemoveTxnWithValidErrorAndNotifyOK(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, ErrTxnNotFound },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{FenceTS: timestamp.Timestamp{PhysicalTime: 10}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)

	txnID1 := []byte("txn1")
	hold.getActiveTxn(txnID1, true, "s1")

	// s1(now-10s)
	now := time.Now()
	hold.mu.remoteServices["s1"].Value.(*remote).time = now.Add(-time.Second * 10)

	// s1 timeout
	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	txns := hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*8)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID1))
	hold.mu.RLock()
	assert.Equal(t, 0, hold.mu.dequeue.Len())
	assert.Equal(t, 0, len(hold.mu.remoteServices))
	hold.mu.RUnlock()
}

func TestGetTimeoutRemoveTxnWithValidErrorAndNotifyFailed(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, ErrTxnNotFound },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{}, ErrTxnNotFound
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)

	txnID1 := []byte("txn1")
	hold.getActiveTxn(txnID1, true, "s1")

	// s1(now-10s)
	now := time.Now()
	hold.mu.remoteServices["s1"].Value.(*remote).time = now.Add(-time.Second * 10)

	// s1 timeout
	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	txns := hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*8)
	assert.Equal(t, 0, len(txns))
	assert.Empty(t, fenceTSByTxn)
	hold.mu.RLock()
	assert.Equal(t, 1, hold.mu.dequeue.Len())
	assert.Equal(t, 1, len(hold.mu.remoteServices))
	hold.mu.RUnlock()
}

func TestCannotCommitTxnCanBeRemovedWithNotInActiveTxn(t *testing.T) {
	var mu sync.Mutex
	var actives [][]byte

	fn := func(f func(txn []byte) bool) {
		mu.Lock()
		defer mu.Unlock()
		for _, txn := range actives {
			if !f(txn) {
				return
			}
		}
	}

	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Millisecond*20,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			mu.Lock()
			actives = append(actives, []byte{1}, []byte{2})
			mu.Unlock()

			alloc.AddCannotCommit([]pb.OrphanTxn{
				{
					Service: l1.serviceID,
					Txn:     [][]byte{{1}, {3}},
				},
			})

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			ok, err := l1.IsOrphanTxn(ctx, []byte{1})
			require.NoError(t, err)
			require.True(t, ok)

			ok, err = l1.IsOrphanTxn(ctx, []byte{2})
			require.NoError(t, err)
			require.False(t, ok)

			// wait txn 3 removed
			for {
				v, ok := alloc.ctl.Load(l1.serviceID)
				require.True(t, ok)

				c := v.(*commitCtl)
				_, ok = c.getCtlState(string([]byte{1}))
				if c.size() == 1 && ok {
					return
				}
				time.Sleep(time.Millisecond * 10)
			}
		},
		func(c *Config) {
			c.TxnIterFunc = fn
		},
	)
}

func TestCannotCommitTxnCanBeRemovedWithRestart(t *testing.T) {
	var mu sync.Mutex
	var actives [][]byte

	fn := func(f func(txn []byte) bool) {
		mu.Lock()
		defer mu.Unlock()
		for _, txn := range actives {
			if !f(txn) {
				return
			}
		}
	}

	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Millisecond*20,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			mu.Lock()
			actives = append(actives, []byte{1}, []byte{3})
			mu.Unlock()

			alloc.AddCannotCommit([]pb.OrphanTxn{
				{
					Service: l1.serviceID,
					Txn:     [][]byte{{1}, {3}},
				},
			})

			cfg := l1.GetConfig()
			require.NoError(t, l1.Close())
			l1 = NewLockService(cfg).(*service)
			defer func() {
				l1.Close()
			}()

			// wait txn 3 removed
			for {
				n := 0
				alloc.ctl.Range(func(key, value any) bool {
					n++
					return true
				})

				if n == 0 {
					return
				}
				time.Sleep(time.Millisecond * 10)
			}
		},
		func(c *Config) {
			c.TxnIterFunc = fn
			c.removeDisconnectDuration = time.Millisecond * 50
		},
	)
}

func TestCannotHungWithUnstableNetwork(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2", "s3"},
		time.Second*10,
		func(alloc *lockTableAllocator, services []*service) {
			s1 := services[0]
			s2 := services[1]
			s3 := services[2]

			tableID := uint64(10)
			rows := newTestRows(1)
			txn1 := newTestTxnID(1)
			opts := newTestRowExclusiveOptions()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			_, err := s1.Lock(ctx, tableID, rows, txn1, opts)
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

			const workers = 3
			// Keep this as a bounded hung regression, not a lockservice load test.
			const iterations = 32

			type workerResult struct {
				idx           int
				completed     int
				lockSuccesses int64
				lockErrors    int64
				err           error
			}

			var wg sync.WaitGroup
			progress := make([]atomic.Int64, workers)
			lockSuccesses := make([]atomic.Int64, workers)
			lockErrors := make([]atomic.Int64, workers)
			results := make(chan workerResult, workers)
			fn := func(s *service, idx int) {
				result := workerResult{idx: idx}
				defer func() {
					results <- result
					wg.Done()
				}()

				for i := 0; i < iterations; i++ {
					txnID := append([]byte{byte(idx)}, buf.Int2Bytes(i)...)
					ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
					_, err := s.Lock(ctx, tableID, rows, txnID, opts)
					cancel()
					if err != nil {
						result.lockErrors++
						lockErrors[idx].Add(1)
					} else {
						result.lockSuccesses++
						lockSuccesses[idx].Add(1)
					}

					ctx, cancel = context.WithTimeout(context.Background(), time.Second*5)
					if err := s.Unlock(ctx, txnID, timestamp.Timestamp{}); err != nil {
						cancel()
						result.err = err
						return
					}
					cancel()

					result.completed = i + 1
					progress[idx].Store(int64(result.completed))
				}
			}

			wg.Add(workers)
			go fn(s1, 0)
			go fn(s2, 1)
			go fn(s3, 2)

			doneC := make(chan struct{})
			go func() {
				wg.Wait()
				close(doneC)
			}()

			select {
			case <-doneC:
			case <-time.After(time.Second * 20):
				t.Errorf("unstable-network lock workers did not finish: progress=[%d,%d,%d], lockSuccesses=[%d,%d,%d], lockErrors=[%d,%d,%d]",
					progress[0].Load(), progress[1].Load(), progress[2].Load(),
					lockSuccesses[0].Load(), lockSuccesses[1].Load(), lockSuccesses[2].Load(),
					lockErrors[0].Load(), lockErrors[1].Load(), lockErrors[2].Load())
				return
			}

			close(results)
			for result := range results {
				require.NoErrorf(t, result.err, "worker %d stopped after %d/%d iterations with %d lock errors",
					result.idx, result.completed, iterations, result.lockErrors)
				require.Equalf(t, iterations, result.completed, "worker %d did not complete all iterations", result.idx)
				require.Positivef(t, result.lockSuccesses, "worker %d never acquired a lock successfully; completed=%d/%d, lockErrors=%d",
					result.idx, result.completed, iterations, result.lockErrors)
			}
		},
		func(c *Config) {
			// close the connection after every 5 messages received
			c.disconnectAfterRead = 5
			c.RemoteLockTimeout.Duration = time.Millisecond * 200
		})
}

func TestOrphanTxnHolderCanBeRelease(t *testing.T) {
	ch := make(chan struct{})
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second*5)
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			s1 := s[0]
			s2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			txn3 := []byte("txn3")
			table := uint64(10)
			rows := newTestRows(1)

			mustAddTestLock(t, ctx, s1, table, txn1, rows, pb.Granularity_Row)
			require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

			_, err := s2.Lock(ctx2, table, rows, txn2, newTestRowExclusiveOptions())
			require.Error(t, err)

			// make unlock use new connection
			client := s2.remote.client.(*client)
			require.NoError(t, client.client.CloseBackend())
			require.NoError(t, s2.Unlock(ctx, txn2, timestamp.Timestamp{}))
			close(ch)

			v, err := s1.getLockTable(context.Background(), 0, table)
			require.NoError(t, err)
			lt := v.(*localLockTable)

		OUT:
			for {
				select {
				case <-ctx.Done():
					t.Fail()
					return
				default:
					lt.mu.RLock()
					_, ok := lt.mu.store.Get(rows[0])
					lt.mu.RUnlock()
					if ok {
						break OUT
					}
				}
				time.Sleep(time.Millisecond * 10)
			}

			mustAddTestLock(t, ctx, s1, table, txn3, rows, pb.Granularity_Row)
			require.NoError(t, s1.Unlock(ctx, txn3, timestamp.Timestamp{}))
		},
		func(s *service) {
			s.option.serverOpts = append(s.option.serverOpts,
				WithServerMessageFilter(func(r *pb.Request) bool {
					// make handle lock after unlock
					if r.Method == pb.Method_Lock {
						cancel2()
						<-ch
					}
					return true
				}))
		},
	)
}

func TestValidTxnWithLocalTxn(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) {
			require.FailNow(t, "local txn should not validate a remote service")
			return false, nil
		},
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			require.FailNow(t, "local txn should not notify cannot commit")
			return pb.CannotCommitResponse{}, nil
		},
		func(pb.WaitTxn) (bool, error) {
			require.FailNow(t, "local txn should not run a remote active-txn check")
			return false, nil
		},
	).(*mapBasedTxnHolder)
	defer hold.close()
	require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s1"}))
}

func TestValidTxnWithValidRemoteTxn(t *testing.T) {
	var checks atomic.Int32
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) {
			require.FailNow(t, "active-txn check should not validate a remote service")
			return false, nil
		},
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			require.FailNow(t, "active remote txn should not notify cannot commit")
			return pb.CannotCommitResponse{}, nil
		},
		func(txn pb.WaitTxn) (bool, error) {
			checks.Add(1)
			require.Equal(t, "s0", txn.CreatedOn)
			return true, nil
		},
	).(*mapBasedTxnHolder)
	defer hold.close()
	require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"}))
	require.Equal(t, int32(1), checks.Load())
}

func TestValidTxnCheckErrorDoesNotFence(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "backend closed", err: moerr.NewBackendClosedNoCtx()},
		{name: "backend cannot connect", err: moerr.NewBackendCannotConnectNoCtx("target")},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
		{name: "unclassified error", err: moerr.NewInternalErrorNoCtx("active txn check failed")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var notified atomic.Int32
			hold := newMapBasedTxnHandler(
				"source",
				getLogger(""),
				newFixedSlicePool(16),
				func(string) (bool, error) { return true, nil },
				func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
					notified.Add(1)
					return pb.CannotCommitResponse{
						FenceTS: timestamp.Timestamp{PhysicalTime: 10},
					}, nil
				},
				func(pb.WaitTxn) (bool, error) { return false, test.err },
			).(*mapBasedTxnHolder)
			defer hold.close()

			require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{
				TxnID:     []byte("live"),
				CreatedOn: "target",
			}))
			require.Zero(t, notified.Load(),
				"an indeterminate check must not install a cannot-commit fence")
		})
	}
}

func TestValidTxnCheckErrorThenConfirmedInactive(t *testing.T) {
	var checks atomic.Int32
	var notified atomic.Int32
	hold := newMapBasedTxnHandler(
		"source",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			notified.Add(1)
			return pb.CannotCommitResponse{
				FenceTS: timestamp.Timestamp{PhysicalTime: 10},
			}, nil
		},
		func(pb.WaitTxn) (bool, error) {
			if checks.Add(1) == 1 {
				return false, morpc.ErrBackendCreateTimeout
			}
			return false, nil
		},
	).(*mapBasedTxnHolder)
	defer hold.close()
	txn := pb.WaitTxn{TxnID: []byte("orphan"), CreatedOn: "target"}

	require.True(t, hold.isValidRemoteTxn(txn),
		"an indeterminate observation must keep the transaction live")
	require.Zero(t, notified.Load())
	require.False(t, hold.isValidRemoteTxn(txn),
		"a later authoritative inactive result may be fenced")
	require.Equal(t, int32(1), notified.Load())
}

func TestConcurrentValidTxnCheckErrorsDoNotFence(t *testing.T) {
	const checks = 32
	var notified atomic.Int32
	hold := newMapBasedTxnHandler(
		"source",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			notified.Add(1)
			return pb.CannotCommitResponse{
				FenceTS: timestamp.Timestamp{PhysicalTime: 10},
			}, nil
		},
		func(pb.WaitTxn) (bool, error) {
			return false, moerr.NewBackendClosedNoCtx()
		},
	).(*mapBasedTxnHolder)
	defer hold.close()

	results := make(chan bool, checks)
	var wg sync.WaitGroup
	for i := 0; i < checks; i++ {
		wg.Add(1)
		go func(id byte) {
			defer wg.Done()
			results <- hold.isValidRemoteTxn(pb.WaitTxn{
				TxnID:     []byte{id},
				CreatedOn: "target",
			})
		}(byte(i))
	}
	wg.Wait()
	close(results)

	for valid := range results {
		require.True(t, valid)
	}
	require.Zero(t, notified.Load(),
		"a burst of failed observations must not create any cannot-commit fences")
}

func TestValidTxnWithInvalidRemoteTxn(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{FenceTS: timestamp.Timestamp{PhysicalTime: 10}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) {
			return false, nil
		},
	).(*mapBasedTxnHolder)
	require.False(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"}))
}

func TestValidTxnWithInactiveRemoteTxnAndNotifyFoundCommitting(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{CommittingTxn: [][]byte{{1}}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) {
			return false, nil
		},
	).(*mapBasedTxnHolder)
	require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"}))
}

func TestValidTxnWithInvalidRemoteTxnAndNotifyOK(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
		func(txn pb.WaitTxn) (bool, error) {
			return false, ErrTxnNotFound
		},
	).(*mapBasedTxnHolder)
	require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"}))
}

func TestValidTxnWithInvalidRemoteTxnAndNotifyFailed(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{}, ErrLockConflict
		},
		func(txn pb.WaitTxn) (bool, error) {
			return false, ErrTxnNotFound
		},
	).(*mapBasedTxnHolder)
	require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"}))
}

func TestValidTxnWithInvalidRemoteTxnAndNotifyFoundCommitting(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{CommittingTxn: [][]byte{{1}}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) {
			return false, ErrTxnNotFound
		},
	).(*mapBasedTxnHolder)
	require.True(t, hold.isValidRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"}))
}

func TestCanUnlockRemoteTxnWithNotifyOK(t *testing.T) {
	fenceTS := timestamp.Timestamp{PhysicalTime: 10}
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{FenceTS: fenceTS}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)
	canUnlock, actualFenceTS := hold.canUnlockRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"})
	require.True(t, canUnlock)
	require.Equal(t, fenceTS, actualFenceTS)
}

func TestCanUnlockRemoteTxnWithLocalTxn(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			require.FailNow(t, "local txn should not notify cannot commit")
			return pb.CannotCommitResponse{}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)
	canUnlock, fenceTS := hold.canUnlockRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s1"})
	require.False(t, canUnlock)
	require.True(t, fenceTS.IsEmpty())
}

func TestCanUnlockRemoteTxnWithNotifyFailed(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{}, ErrLockConflict
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)
	canUnlock, _ := hold.canUnlockRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"})
	require.False(t, canUnlock)
}

func TestCanUnlockRemoteTxnWithoutFence(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)
	canUnlock, fenceTS := hold.canUnlockRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"})
	require.False(t, canUnlock)
	require.True(t, fenceTS.IsEmpty())
}

func TestCanUnlockRemoteTxnWithNotifyFoundCommitting(t *testing.T) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{CommittingTxn: [][]byte{{1}}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)
	canUnlock, _ := hold.canUnlockRemoteTxn(pb.WaitTxn{TxnID: []byte{1}, CreatedOn: "s0"})
	require.False(t, canUnlock)
}

func TestActiveRemoteTxnSurvivesOrphanCheck(t *testing.T) {
	holder, remote, follower := []byte("holder"), []byte("remote"), []byte("follower")
	var active atomic.Bool
	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2"}, 10*time.Second,
		func(_ *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			const table = uint64(30361)
			opts := newTestRowExclusiveOptions()

			cleanup := func(s *service, txn []byte) {
				assert.NoError(t, s.Unlock(context.Background(), txn, timestamp.Timestamp{}))
			}
			_, err := owner.Lock(ctx, table, newTestRows(9), holder, opts)
			require.NoError(t, err)
			defer cleanup(owner, holder)
			value, err := owner.getLockTable(ctx, 0, table)
			require.NoError(t, err)
			lt := value.(*localLockTable)

			remoteWaiting, followerWaiting := make(chan struct{}), make(chan struct{})
			var remoteOnce, followerOnce sync.Once
			restore := SetWaiterEnqueuedHookForTest(func(id uint64, txn []byte, holders [][]byte) {
				if id != table || len(holders) != 1 {
					return
				}
				switch {
				case bytes.Equal(txn, remote) && bytes.Equal(holders[0], holder):
					remoteOnce.Do(func() { close(remoteWaiting) })
				case bytes.Equal(txn, follower) && bytes.Equal(holders[0], remote):
					followerOnce.Do(func() { close(followerWaiting) })
				}
			})
			defer restore()

			startLock := func(s *service, txn []byte, rows ...byte) (<-chan error, func()) {
				requestCtx, cancelRequest := context.WithCancel(ctx)
				result, stopped := make(chan error, 1), make(chan struct{})
				go func() {
					defer close(stopped)
					_, err := s.Lock(requestCtx, table, newTestRows(rows...), txn, opts)
					result <- err
				}()
				return result, func() {
					cancelRequest()
					<-stopped
					cleanup(s, txn)
				}
			}
			waitForQueue := func(txn []byte, enqueued <-chan struct{}, result <-chan error) {
				t.Helper()
				select {
				case <-enqueued:
				case err := <-result:
					t.Fatalf("txn %s returned before waiting: %v", txn, err)
				case <-ctx.Done():
					t.Fatalf("txn %s did not enter the wait queue: %v", txn, ctx.Err())
				}
			}
			waitForGrant := func(txn []byte, result <-chan error) {
				t.Helper()
				select {
				case err := <-result:
					require.NoError(t, err, "txn %s", txn)
				case <-ctx.Done():
					t.Fatalf("txn %s was not granted the lock: %v", txn, ctx.Err())
				}
			}

			// Keep the source transaction visible for the entire Lock/Unlock round.
			active.Store(true)
			defer active.Store(false)
			remoteResult, stopRemote := startLock(origin, remote, 7, 9)
			defer stopRemote()
			waitForQueue(remote, remoteWaiting, remoteResult)
			followerResult, stopFollower := startLock(owner, follower, 7)
			defer stopFollower()
			waitForQueue(follower, followerWaiting, followerResult)

			require.True(t, owner.activeTxnHolder.hasRemoteLockBind(
				origin.serviceID, lt.bind, owner.cfg.RemoteLockTimeout.Duration))
			probe := pb.WaitTxn{TxnID: remote, CreatedOn: origin.serviceID}
			valid, live, err := sendRemoteActiveTxnCheck(ctx, owner.remote.client, probe)
			require.NoError(t, err)
			require.True(t, valid)
			require.True(t, live)
			// The follower makes row 7 a probe target while the remote transaction
			// holds it and waits on row 9.
			owner.events.checkOrphan(checkOrphan{lt: lt, key: []byte{7}})

			require.NoError(t, owner.Unlock(ctx, holder, timestamp.Timestamp{}))
			waitForGrant(remote, remoteResult)
			require.NoError(t, origin.Unlock(ctx, remote, timestamp.Timestamp{}))
			active.Store(false)
			waitForGrant(follower, followerResult)
			require.NoError(t, owner.Unlock(ctx, follower, timestamp.Timestamp{}))
			lt.mu.RLock()
			remaining := lt.mu.store.Len()
			lt.mu.RUnlock()
			require.Zero(t, remaining)
		},
		func(cfg *Config) {
			if cfg.ServiceID == "s2" {
				iterate := newTestTxnIterFunc(remote)
				cfg.TxnIterFunc = func(visit func([]byte) bool) {
					if active.Load() {
						iterate(visit)
					}
				}
			}
		})
}

func TestOrphanCleanupCompletesPendingRemoteLock(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			const table = uint64(30361)
			holder, orphan, follower := []byte("holder"), []byte("orphan"), []byte("follower")
			opts := newTestRowExclusiveOptions()
			_, err := owner.Lock(ctx, table, newTestRows(9), holder, opts)
			require.NoError(t, err)
			defer func() { assert.NoError(t, owner.Unlock(context.Background(), holder, timestamp.Timestamp{})) }()
			require.NoError(t, origin.RegisterExternalTxn(orphan))
			defer origin.UnregisterExternalTxn(orphan)

			orphanWaiting, followerWaiting := make(chan struct{}), make(chan struct{})
			var orphanOnce, followerOnce sync.Once
			restore := SetWaiterEnqueuedHookForTest(func(id uint64, txn []byte, _ [][]byte) {
				if id != table {
					return
				}
				switch string(txn) {
				case string(orphan):
					orphanOnce.Do(func() { close(orphanWaiting) })
				case string(follower):
					followerOnce.Do(func() { close(followerWaiting) })
				}
			})
			defer restore()
			var wg sync.WaitGroup
			defer func() {
				cancel()
				assert.NoError(t, owner.Unlock(context.Background(), holder, timestamp.Timestamp{}))
				assert.NoError(t, origin.Unlock(context.Background(), orphan, timestamp.Timestamp{}))
				wg.Wait()
				assert.NoError(t, owner.Unlock(context.Background(), follower, timestamp.Timestamp{}))
			}()
			orphanDone, followerDone := make(chan error, 1), make(chan error, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := origin.Lock(ctx, table, newTestRows(7, 9), orphan, opts)
				orphanDone <- err
			}()
			wait := func(phase <-chan struct{}) {
				t.Helper()
				select {
				case <-phase:
				case <-ctx.Done():
					t.Fatal("lock request did not enter its wait queue")
				}
			}
			wait(orphanWaiting)
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := owner.Lock(ctx, table, newTestRows(7), follower, opts)
				followerDone <- err
			}()
			wait(followerWaiting)
			value, err := owner.getLockTable(ctx, 0, table)
			require.NoError(t, err)
			lt := value.(*localLockTable)
			require.True(t, owner.activeTxnHolder.hasRemoteLockBind(
				origin.serviceID, lt.bind, owner.cfg.RemoteLockTimeout.Duration))
			// Model a real orphan only after its partial ownership and pending
			// async Lock are established. Exercise the queued consumer path.
			origin.UnregisterExternalTxn(orphan)
			owner.events.checkOrphanC <- checkOrphan{lt: lt, key: []byte{7}}
			select {
			case err := <-orphanDone:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
				require.EqualError(t, err, ErrTxnNotFound.Error())
			case <-ctx.Done():
				t.Fatal("orphan cleanup did not complete its pending remote Lock")
			}
			select {
			case err := <-followerDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("accepted follower notification did not grant the released row")
			}
			// Join any remaining closure bookkeeping after the follower grant.
			// Callback completion and transaction retirement have distinct owners.
			require.NoError(t, owner.Unlock(ctx, orphan, timestamp.Timestamp{}))
			require.Nil(t, owner.activeTxnHolder.getActiveTxn(orphan, false, ""))
			checkLock(t, lt, []byte{7}, [][]byte{follower}, nil, nil)
			checkLock(t, lt, []byte{9}, [][]byte{holder}, nil, nil)
			require.NoError(t, origin.Unlock(ctx, orphan, timestamp.Timestamp{}))
			require.NoError(t, owner.Unlock(ctx, follower, timestamp.Timestamp{}))
			require.NoError(t, owner.Unlock(ctx, holder, timestamp.Timestamp{}))
			lt.mu.RLock()
			remaining := lt.mu.store.Len()
			lt.mu.RUnlock()
			require.Zero(t, remaining)
		})
}
