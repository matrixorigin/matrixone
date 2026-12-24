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
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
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
			c.TxnIterFunc = func(f func([]byte) bool) {
				for _, txn := range activeTxns {
					if !f(txn) {
						return
					}
				}
			}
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
			c.TxnIterFunc = func(f func([]byte) bool) {
				for _, txn := range activeTxns {
					if !f(txn) {
						return
					}
				}
			}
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
			c.TxnIterFunc = func(f func([]byte) bool) {
				for _, txn := range activeTxns {
					if !f(txn) {
						return
					}
				}
			}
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

func finishTimeoutHolder(t *testing.T, hold *mapBasedTxnHolder, id []byte) {
	t.Helper()
	sweep := func() [][]byte {
		return hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, make(map[string]timestamp.Timestamp), 2*time.Second)
	}
	require.Contains(t, sweep(), id, "discovery must not consume the retry")
	txn := hold.deleteActiveTxn(id)
	require.NotNil(t, txn)
	reuse.Free(txn, nil)
	require.NotContains(t, sweep(), id)
}

func TestRemotePublicationCancelsTimeoutPruning(t *testing.T) {
	h := newMapBasedTxnHandler("owner", getLogger(""), newFixedSlicePool(16), nil, nil, nil).(*mapBasedTxnHolder)
	defer h.close()
	id := []byte("existing")
	h.getActiveTxn(id, true, "source")
	txn := h.deleteActiveTxn(id)
	require.NotNil(t, txn)
	// The worker has scanned this shard and is about to prune an empty source.
	e := h.mu.remoteServices["source"]
	require.NotNil(t, e)
	e.Value.prune = true
	require.True(t, h.restoreActiveTxn(txn))
	require.False(t, e.Value.prune)
	e.Value.prune = true
	h.getActiveTxn([]byte("new"), true, "source")
	require.False(t, e.Value.prune)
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
	hold.mu.remoteServices["s1"].Value.time = now.Add(-time.Second * 10)
	hold.mu.remoteServices["s2"].Value.time = now.Add(-time.Second * 5)

	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	txns := hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*20)
	assert.Equal(t, 0, len(txns))

	// s1 timeout
	txns = hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*8)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID1))
	finishTimeoutHolder(t, hold, txnID1)
	hold.mu.RLock()
	assert.Equal(t, 1, hold.mu.dequeue.Len())
	assert.Equal(t, 1, len(hold.mu.remoteServices))
	hold.mu.RUnlock()

	// s2 timeout
	txns = hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*2)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID2))
	finishTimeoutHolder(t, hold, txnID2)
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
	hold.mu.remoteServices["s1"].Value.time = now.Add(-time.Second * 10)
	hold.mu.remoteServices["s2"].Value.time = now.Add(-time.Second * 5)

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
	finishTimeoutHolder(t, hold, txnID2)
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
	hold.mu.remoteServices["s1"].Value.time = now.Add(-time.Second * 10)

	// s1 timeout
	fenceTSByTxn := make(map[string]timestamp.Timestamp)
	txns := hold.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fenceTSByTxn, time.Second*8)
	assert.Equal(t, 1, len(txns))
	assert.Contains(t, fenceTSByTxn, string(txnID1))
	finishTimeoutHolder(t, hold, txnID1)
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
	hold.mu.remoteServices["s1"].Value.time = now.Add(-time.Second * 10)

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
				_, ok = c.getCommitState(string([]byte{1}))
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

func setRemoteAdmissionWindow(t *testing.T, window time.Duration) {
	t.Helper()
	previous := remoteLockAdmissionWindow
	remoteLockAdmissionWindow = window
	t.Cleanup(func() { remoteLockAdmissionWindow = previous })
}

func TestCannotHungWithUnstableNetwork(t *testing.T) {
	setRemoteAdmissionWindow(t, 200*time.Millisecond)
	var lostLock, lostUnlock atomic.Bool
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

			var progress [workers]atomic.Int64
			type workerResult struct {
				idx                int
				lockErr, unlockErr error
			}
			done := make(chan workerResult, workers)
			workerCtx, stop := context.WithCancel(t.Context())
			defer stop()
			run := func(s *service, idx int) {
				result := workerResult{idx: idx}
				defer func() { done <- result }()
				for i := 0; i < iterations; i++ {
					txnID := append([]byte{byte(idx)}, buf.Int2Bytes(i)...)
					ctx, cancel := context.WithTimeout(workerCtx, 5*time.Second)
					_, result.lockErr = s.Lock(ctx, tableID, rows, txnID, opts)
					cancel()
					// Even a lost grant must be released before the next attempt.
					result.unlockErr = s.Unlock(workerCtx, txnID, timestamp.Timestamp{})
					if result.unlockErr != nil {
						return
					}
					if s == s2 && i == 0 {
						if !moerr.IsMoErrCode(result.lockErr, moerr.ErrBackendClosed) {
							return
						}
					} else if result.lockErr != nil {
						return
					}
					progress[idx].Add(1)
				}
			}

			go run(s1, 0)
			go run(s2, 1)
			go run(s3, 2)

			watchdog := time.After(20 * time.Second)
			for range workers {
				select {
				case result := <-done:
					assert.Equalf(t, int64(iterations), progress[result.idx].Load(),
						"worker %d stopped: lock=%v unlock=%v", result.idx, result.lockErr, result.unlockErr)
				case <-watchdog:
					t.Fatalf("lock workers stalled: progress=[%d,%d,%d], lostLock=%t, lostUnlock=%t",
						progress[0].Load(), progress[1].Load(), progress[2].Load(), lostLock.Load(), lostUnlock.Load())
				}
			}
			require.True(t, lostLock.Load(), "missing Lock response loss")
			require.True(t, lostUnlock.Load(), "missing Unlock response loss")

			// Completion must leave the row immediately lockable by a fresh transaction.
			probe := newTestTxnID(2)
			probeOpts := newTestRowExclusiveOptions()
			probeOpts.Policy = pb.WaitPolicy_FastFail
			_, err = s1.Lock(t.Context(), tableID, rows, probe, probeOpts)
			require.NoError(t, err)
			require.NoError(t, s1.Unlock(t.Context(), probe, timestamp.Timestamp{}))
		},
		func(c *Config) {
			// One lost grant and one lost unlock acknowledgement on distinct
			// clients. Reconnects and unrelated RPCs cannot rearm the faults.
			var lost *atomic.Bool
			var method pb.Method
			switch c.ServiceID {
			case "s2":
				lost, method = &lostLock, pb.Method_Lock
			case "s3":
				lost, method = &lostUnlock, pb.Method_Unlock
			}
			if lost != nil {
				c.RPC.BackendOptions = append(c.RPC.BackendOptions, morpc.WithDisconnectOnResponse(func(msg morpc.Message) bool {
					r, ok := msg.(*pb.Response)
					return ok && r.Method == method && len(r.Error) == 0 && r.NewBind == nil && lost.CompareAndSwap(false, true)
				}))
			}
			c.RemoteLockTimeout.Duration = time.Millisecond * 200
		})
}

func TestRetireRemoteAdmissionBeforeDeadline(t *testing.T) {
	h := &mapBasedTxnHolder{}
	id := []byte("canceled")
	shard := h.getActiveTxnShard(string(id))
	cutoff := time.Now().Add(time.Hour).UnixNano()
	require.True(t, h.retireRemoteAdmission(id, cutoff))
	// A pooled RPC buffer can be reused as soon as Unlock returns.
	id[0] = 'x'
	id = []byte("canceled")
	require.True(t, h.retireRemoteAdmission(id, cutoff-1))
	require.Nil(t, h.admitRemoteTxn(id, "owner", cutoff))
	require.True(t, h.remoteAdmissionExpired(id, cutoff))
	require.False(t, h.remoteAdmissionExpired(id, cutoff+1))
	require.False(t, shard.admissionExpired("other", cutoff))
	require.False(t, h.remoteAdmissionExpired(id, 0))
	require.False(t, h.retireRemoteAdmission(make([]byte, maxRetiredTxnIDBytes+1), cutoff))

	// A live fence cannot be evicted to make room for another cancellation.
	for i := 1; i < maxRetiredTxnsPerShard; i++ {
		shard.retiredTxns[string(rune(i))] = cutoff
	}
	delete(shard.retiredTxns, string(id))
	shard.retiredTxns["other"] = cutoff
	require.False(t, h.retireRemoteAdmission(id, cutoff))
	require.True(t, shard.admissionExpired("other", cutoff))
	expired := time.Now().Add(-time.Second).UnixNano()
	shard.retiredTxns["other"] = expired
	require.True(t, h.retireRemoteAdmission(id, cutoff))
	require.Equal(t, expired, shard.retiredAdmissionDeadline)
	require.Len(t, shard.retiredTxns, maxRetiredTxnsPerShard)
}

func TestLateRemoteLockCannotGrantAfterSourceUnlock(t *testing.T) {
	setRemoteAdmissionWindow(t, 500*time.Millisecond)
	runLockServiceTests(t, []string{"origin", "owner"}, func(_ *lockTableAllocator, nodes []*service) {
		source, owner := nodes[0], nodes[1]
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		id, row := []byte("late"), []byte("row")
		opts := newTestRowExclusiveOptions()
		const table = 988
		seed := []byte("seed")
		_, err := owner.Lock(ctx, table, [][]byte{row}, seed, opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))
		gate := make(chan struct{})
		entered := make(chan struct{})
		var first sync.Once
		owner.option.beforeRemoteLockBindCheck = func() { first.Do(func() { close(entered); <-gate }) }
		released := false
		defer func() {
			if !released {
				close(gate)
			}
		}()
		callCtx, cancelCall := context.WithCancel(ctx)
		defer cancelCall()
		done := make(chan error, 1)
		go func() { _, err := source.Lock(callCtx, table, [][]byte{row}, id, opts); done <- err }()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("request did not reach owner")
		}
		cancelCall()
		select {
		case err := <-done:
			require.Error(t, err)
		case <-ctx.Done():
			t.Fatal("source Lock did not return")
		}
		require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{}))
		close(gate)
		released = true
		require.Eventually(t, func() bool {
			owner.mu.RLock()
			defer owner.mu.RUnlock()
			return owner.mu.lockAdmissions == 0
		}, time.Second, time.Millisecond, "the delayed owner handler must finish before inspecting the row")
		id2 := []byte("contender")
		opts.Policy = pb.WaitPolicy_FastFail
		_, err = source.Lock(ctx, table, [][]byte{row}, id2, opts)
		require.NoError(t, err)
		require.NoError(t, source.Unlock(ctx, id2, timestamp.Timestamp{}))
		_, locked, err := owner.GetLockHolder(ctx, table, row, opts)
		require.NoError(t, err)
		require.False(t, locked)
	})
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
