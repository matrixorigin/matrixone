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
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLockBlockedOnRemote(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)

			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}

			// txn1 hold lock row1 on l1
			mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)
			c := make(chan struct{})
			go func() {
				// txn2 try lock row1 on l2
				mustAddTestLock(t, ctx, l2, tableID, txn2, [][]byte{row1}, pb.Granularity_Row)
				close(c)
			}()
			waitWaiters(t, l1, tableID, row1, 1)
			require.NoError(t, l1.Unlock(ctx, txn1, timestamp.Timestamp{}))
			<-c
		},
	)
}

func TestFetchWhoWaitingMeUsesActiveRemoteWaiterSnapshots(t *testing.T) {
	const tableID = uint64(10)
	row := []byte("row")
	seedTxn := []byte("seed")
	holderTxn := []byte("remote-holder")
	activeWaiterTxn := []byte("active-waiter")

	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2", "s3"},
		10*time.Second,
		func(_ *lockTableAllocator, s []*service) {
			owner := s[0]
			holderService := s[1]
			waiterService := s[2]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// Bind the table to owner, then acquire it through holderService so
			// fetchWhoWaitingMe has to query a remote lock table.
			mustAddTestLock(t, ctx, owner, tableID, seedTxn, [][]byte{row}, pb.Granularity_Row)
			require.NoError(t, owner.Unlock(ctx, seedTxn, timestamp.Timestamp{}))
			mustAddTestLock(t, ctx, holderService, tableID, holderTxn, [][]byte{row}, pb.Granularity_Row)

			// The waiter must remain live until the holder is explicitly released.
			// Reusing ctx here couples queue admission to all setup RPCs above: once
			// that deadline expires, Lock returns before it can enter owner's queue
			// and the old unbounded waitWaiters call spins forever.
			// Lock may cross MORPC, whose Future contract requires a deadline.
			// Give the waiter a budget independent from and larger than setup while
			// retaining a hard bound if admission or cleanup regresses.
			waiterCtx, cancelWaiter := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelWaiter()
			waitResult := make(chan error, 1)
			holderReleased := false
			waiterDone := false
			go func() {
				_, err := waiterService.Lock(
					waiterCtx,
					tableID,
					[][]byte{row},
					activeWaiterTxn,
					newTestRowExclusiveOptions(),
				)
				waitResult <- err
			}()
			// Public Unlock deliberately retries remote cleanup with a background
			// context. This liveness test uses the internal context-aware path so its
			// release and failure cleanup remain bounded by their test deadlines.
			defer func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cleanupCancel()
				if !holderReleased {
					_ = holderService.unlockWithContext(cleanupCtx, holderTxn, timestamp.Timestamp{})
				}
				cancelWaiter()
				if !waiterDone {
					select {
					case <-waitResult:
					case <-cleanupCtx.Done():
						t.Errorf("remote waiter did not exit during cleanup: %v", cleanupCtx.Err())
					}
				}
				// A failed remote Lock can still have reached the owner and is recorded
				// locally for exactly this compensating unlock. It is also safe after a
				// successful unlock, where the transaction is already absent.
				_ = waiterService.unlockWithContext(cleanupCtx, activeWaiterTxn, timestamp.Timestamp{})
			}()

			// This is test admission synchronization, not part of the behavior under
			// test. Keep it bounded so an unexpected routing failure produces a
			// useful failure instead of consuming the package's 40-minute timeout.
			require.Eventually(t, func() bool {
				lt, err := owner.getLockTable(context.Background(), 0, tableID)
				if err != nil {
					return false
				}
				local, ok := lt.(*localLockTable)
				if !ok {
					return false
				}
				local.mu.Lock()
				defer local.mu.Unlock()
				lock, ok := local.mu.store.Get(row)
				return ok && lock.waiters.size() == 1
			}, 10*time.Second, 10*time.Millisecond, "active remote waiter did not reach owner queue")
			lt, err := owner.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			local := lt.(*localLockTable)
			local.mu.RLock()
			ownerLock, ownerLockFound := local.mu.store.Get(row)
			var ownerGeneration uint64
			if ownerLockFound {
				ownerLock.waiters.iter(func(w *waiter) bool {
					if bytes.Equal(w.txn.TxnID, activeWaiterTxn) {
						ownerGeneration = w.waitTxn().WaitGeneration
						return false
					}
					return true
				})
			}
			local.mu.RUnlock()
			require.True(t, ownerLockFound)
			require.NotZero(t, ownerGeneration, "the owning CN assigns a wait generation")
			logger := getLogger("")

			completedWaiter := acquireWaiter(pb.WaitTxn{TxnID: []byte("completed")}, "test", logger)
			completedWaiter.setStatus(completed)
			notifiedWaiter := acquireWaiter(pb.WaitTxn{TxnID: []byte("notified")}, "test", logger)
			notifiedWaiter.setStatus(notified)
			local.mu.Lock()
			lock, ok := local.mu.store.Get(row)
			if !ok {
				local.mu.Unlock()
				t.Fatal("owner lock disappeared before remote snapshot")
			}
			lock.addWaiter(logger, completedWaiter)
			lock.addWaiter(logger, notifiedWaiter)
			local.mu.Unlock()
			defer func() {
				local.mu.Lock()
				lock, ok := local.mu.store.Get(row)
				if ok {
					removed, _ := lock.waiters.remove(completedWaiter)
					require.True(t, removed)
					removed, _ = lock.waiters.remove(notifiedWaiter)
					require.True(t, removed)
				}
				local.mu.Unlock()
				completedWaiter.close("test", logger)
				notifiedWaiter.close("test", logger)
			}()

			txn := holderService.activeTxnHolder.getActiveTxn(holderTxn, false, "")
			require.NotNil(t, txn)
			var waitingTxnIDs [][]byte
			var waitingTxnGenerations []uint64
			ok, err = txn.fetchWhoWaitingMe(
				context.Background(),
				holderService.serviceID,
				holderTxn,
				func(waitTxn pb.WaitTxn, waiterAddress string) bool {
					waitingTxnIDs = append(waitingTxnIDs, waitTxn.TxnID)
					waitingTxnGenerations = append(waitingTxnGenerations, waitTxn.WaitGeneration)
					require.Equal(t, owner.serviceID, waiterAddress)
					return true
				},
				func(ctx context.Context, group uint32, table uint64) (lockTable, error) {
					return holderService.getLockTable(ctx, group, table)
				},
			)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, [][]byte{activeWaiterTxn}, waitingTxnIDs)
			require.NotZero(t, waitingTxnGenerations[0], "remote lock snapshots preserve wait generation")

			releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer releaseCancel()
			require.NoError(t, holderService.unlockWithContext(releaseCtx, holderTxn, timestamp.Timestamp{}))
			holderReleased = true
			select {
			case err := <-waitResult:
				waiterDone = true
				require.NoError(t, err)
			case <-releaseCtx.Done():
				t.Fatalf("remote waiter did not acquire after holder release: %v", releaseCtx.Err())
			}
			require.NoError(t, waiterService.unlockWithContext(releaseCtx, activeWaiterTxn, timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			// CheckActiveTxn gets its authoritative transaction liveness from
			// TxnIterFunc in production. Keep the synthetic remote transactions
			// visible so the orphan checker cannot legitimately remove the lock
			// before this test snapshots its waiters.
			cfg.TxnIterFunc = func(fn func([]byte) bool) {
				for _, txnID := range [][]byte{holderTxn, activeWaiterTxn} {
					if !fn(txnID) {
						return
					}
				}
			}
		},
	)
}

func TestWaitLocalWaitersIsBounded(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const tableID = uint64(10)
			row := []byte("row")
			txnID := []byte("holder")
			mustAddTestLock(t, ctx, s[0], tableID, txnID, [][]byte{row}, pb.Granularity_Row)

			lt, err := s[0].getLockTable(ctx, 0, tableID)
			require.NoError(t, err)
			err = waitLocalWaitersWithTimeout(lt.(*localLockTable), row, 1, 20*time.Millisecond)
			require.EqualError(t, err, "internal error: timed out waiting for 1 local lock waiters, observed 0")

			require.NoError(t, s[0].Unlock(ctx, txnID, timestamp.Timestamp{}))
		},
	)
}

func TestGetLocalLockTableUsesGetLockHolderLookupInputs(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]
			originTableID := uint64(10)
			row := []byte("row1")
			tableID := ShardingByRow(row)
			bind := alloc.Get(l.serviceID, 0, tableID, originTableID, pb.Sharding_ByRow)
			req := &pb.Request{
				Method:    pb.Method_GetLockHolder,
				LockTable: bind,
			}
			req.GetLockHolder.Row = row
			req.GetLockHolder.Sharding = pb.Sharding_ByRow
			resp := &pb.Response{}

			lt, err := l.getLocalLockTable(context.Background(), req, resp)
			require.NoError(t, err)
			require.NotNil(t, lt)
			require.Equal(t, bind, lt.getBind())
		},
	)
}

func TestRemoteLockResponseLogFieldsDoNotRetainRequest(t *testing.T) {
	req := &pb.Request{
		LockTable: pb.LockTable{
			Group:       1,
			Table:       2,
			OriginTable: 3,
			ServiceID:   "bind-service",
			Version:     4,
		},
		Lock: pb.LockRequest{
			TxnID:     []byte{0x01, 0x02},
			ServiceID: "caller-service",
			Rows:      [][]byte{{1}, {2}},
		},
	}
	logFields := remoteLockResponseLogFields(req)

	req.Reset()
	fields := logFields()
	values := make(map[string]any, len(fields))
	for _, field := range fields {
		if field.String != "" {
			values[field.Key] = field.String
			continue
		}
		values[field.Key] = field.Integer
	}

	require.Equal(t, "0102", values["txn"])
	require.Equal(t, "1-2(3)-bind-service-4", values["bind"])
	require.Equal(t, "caller-service", values["caller-service"])
	require.Equal(t, int64(2), values["row-count"])
}

func TestLockResultWithNoConflictOnRemote(t *testing.T) {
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

			// txn1 hold lock row1 on l1
			mustAddTestLock(t, ctx, l1, 1, txn1, [][]byte{row1}, pb.Granularity_Row)
			c := make(chan struct{})
			go func() {
				// txn2 try lock row1 on l2
				res := mustAddTestLock(t, ctx, l2, 1, txn2, [][]byte{row2}, pb.Granularity_Row)
				require.False(t, res.Timestamp.IsEmpty())
				close(c)
			}()
			<-c
		},
	)
}

func TestLockResultWithConflictAndTxnCommittedOnRemote(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)

			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// txn1 hold lock row1 on l1
			mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)
			c := make(chan struct{})
			go func() {
				defer close(c)
				// txn2 try lock row1 on l2
				// blocked by txn1
				res, err := l2.Lock(
					ctx,
					tableID,
					[][]byte{row1},
					txn2,
					option)
				require.NoError(t, err)
				assert.True(
					t,
					!res.Timestamp.IsEmpty())
			}()
			waitWaiters(t, l1, tableID, row1, 1)
			require.NoError(t, l1.Unlock(
				ctx,
				txn1,
				timestamp.Timestamp{PhysicalTime: 1}))
			<-c
		},
	)
}

func TestLockResultWithConflictAndTxnAbortedOnRemote(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)

			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// txn1 hold lock row1 on l1
			mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)
			c := make(chan struct{})
			go func() {
				defer close(c)
				// txn2 try lock row1 on l2
				// blocked by txn1
				res, err := l2.Lock(
					ctx,
					tableID,
					[][]byte{row1},
					txn2,
					option)
				require.NoError(t, err)
				assert.False(t, res.Timestamp.IsEmpty())
			}()
			waitWaiters(t, l1, tableID, row1, 1)
			require.NoError(t, l1.Unlock(ctx, txn1, timestamp.Timestamp{}))
			<-c
		},
	)
}

func TestFencedTxnPrecedesDrainAdmission(t *testing.T) {
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, services []*service) {
		s := services[0]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		txnID := []byte("fenced-before-drain")
		options := newTestRowExclusiveOptions()
		_, err := s.Lock(ctx, 301, [][]byte{{1}}, txnID, options)
		require.NoError(t, err)
		txn := s.activeTxnHolder.getActiveTxn(txnID, false, "")
		newBind := s.tableGroups.get(0, 301).getBind()
		newBind.Version++
		require.True(t, txn.fenceByBindChanged(newBind, s.logger))
		s.setStatus(pb.Status_ServiceLockWaiting)
		defer s.setStatus(pb.Status_ServiceLockEnable)

		_, err = s.Lock(ctx, 302, [][]byte{{1}}, txnID, options)
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		for _, method := range []pb.Method{pb.Method_Lock, pb.Method_ForwardLock} {
			req := &pb.Request{Method: method, LockTable: pb.LockTable{Table: 302}, Lock: pb.LockRequest{
				TxnID: txnID, ServiceID: "remote", Rows: [][]byte{{1}}, Options: options,
			}}
			resp := acquireResponse()
			cs := &testClientSession{ctx: context.Background()}
			if method == pb.Method_Lock {
				s.handleRemoteLock(ctx, nil, req, resp, cs)
			} else {
				s.handleForwardLock(ctx, nil, req, resp, cs)
			}
			require.True(t, cs.writeCalled)
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(resp.UnwrapError()))
			releaseResponse(resp)
		}
		require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
	})
}

// staleBindRefreshClient fails only the source lookup of the requested table
// after its old binding has been cached.
type staleBindRefreshClient struct {
	Client
	table     uint64
	fail      atomic.Bool
	refreshes atomic.Int32
	unlocks   atomic.Int32
}

func (c *staleBindRefreshClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.LockTable.Table == c.table && req.Method == pb.Method_Unlock {
		c.unlocks.Add(1)
	}
	if req.Method == pb.Method_GetBind && req.GetBind.Table == c.table && c.fail.Load() {
		c.refreshes.Add(1)
		return nil, moerr.NewInternalErrorNoCtx("allocator unavailable")
	}
	return c.Client.Send(ctx, req)
}

func TestRemoteLockReturnsFenceBeforeStaleBind(t *testing.T) {
	for _, scenario := range []string{"stale-request", "updated-during-request", "removed-during-request"} {
		t.Run(scenario, func(t *testing.T) {
			runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, services []*service) {
				owner, source := services[0], services[1]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				const heldTable, requestedTable = 301, 302
				options := newTestRowExclusiveOptions()
				fenced := []byte("fenced-txn")
				rows := [][]byte{{1}}

				// Give the owner a transaction to fence through a different table.
				_, err := owner.Lock(ctx, heldTable, rows, fenced, options)
				require.NoError(t, err)
				defer func() { require.NoError(t, owner.Unlock(ctx, fenced, timestamp.Timestamp{})) }()
				seed := []byte("seed")
				_, err = owner.Lock(ctx, requestedTable, rows, seed, options)
				require.NoError(t, err)
				require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))

				client := &staleBindRefreshClient{Client: source.remote.client, table: requestedTable}
				source.remote.client = client
				table, err := source.getLockTableWithCreate(ctx, 0, requestedTable, rows, pb.Sharding_None)
				require.NoError(t, err)
				newBind := table.getBind()
				require.Equal(t, owner.serviceID, newBind.ServiceID)
				newBind.Version++
				client.fail.Store(true)

				// A successful refresh could fence the source locally and hide a
				// missing wire marker. Keep the old source binding during the test.
				switch scenario {
				case "stale-request":
					owner.handleBindChanged(newBind)
					healthy := []byte("healthy-txn")
					_, err = source.Lock(ctx, requestedTable, rows, healthy, options)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "%v", err)
					require.False(t, moerr.IsLockTableBindChangedForFencedTxn(err))
					require.NoError(t, source.Unlock(ctx, healthy, timestamp.Timestamp{}))
				case "updated-during-request":
					owner.option.beforeRemoteLockBindCheck = func() { owner.handleBindChanged(newBind) }
				case "removed-during-request":
					owner.option.beforeRemoteLockBindCheck = func() {
						owner.tableGroups.removeWithFilter(func(table uint64, _ lockTable) bool {
							return table == requestedTable
						}, closeReasonBindChanged)
					}
				}
				defer func() { owner.option.beforeRemoteLockBindCheck = nil }()

				fenceBind := owner.tableGroups.get(0, heldTable).getBind()
				fenceBind.Version++
				owner.fenceByBindChanged(fenceBind)
				prev := client.refreshes.Load()
				_, err = source.Lock(ctx, requestedTable, rows, fenced, options)
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
				require.Equal(t, prev+1, client.refreshes.Load())
				require.NoError(t, source.Unlock(ctx, fenced, timestamp.Timestamp{}))
				if scenario != "removed-during-request" {
					require.Zero(t, client.unlocks.Load(), "NewBind rejection did not acquire a lock")
				}
			})
		})
	}
}

type cancelableBindRefreshClient struct {
	Client
	started chan struct{}
}

func (c *cancelableBindRefreshClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method != pb.Method_GetBind {
		return c.Client.Send(ctx, req)
	}
	close(c.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRemoteLockKeepsBindChangeWhenRefreshIsCanceled(t *testing.T) {
	runLockServiceTests(t, []string{"origin", "owner"}, func(_ *lockTableAllocator, services []*service) {
		origin, owner := services[0], services[1]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		const heldTable, requestedTable = 301, 302
		options := newTestRowExclusiveOptions()
		rows := [][]byte{{1}}
		for _, table := range []uint64{heldTable, requestedTable} {
			seed := []byte("seed")
			_, err := owner.Lock(ctx, table, rows, seed, options)
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))
		}
		txnID := []byte("remote-txn")
		_, err := origin.Lock(ctx, heldTable, rows, txnID, options)
		require.NoError(t, err)
		defer func() { assert.NoError(t, origin.Unlock(ctx, txnID, timestamp.Timestamp{})) }()

		stale := owner.tableGroups.get(0, requestedTable).getBind()
		stale.Version--
		remote := origin.createLockTableByBind(stale).(*remoteLockTable)
		refresh := &cancelableBindRefreshClient{Client: remote.client, started: make(chan struct{})}
		remote.client = refresh
		origin.tableGroups.set(stale.Group, stale.Table, remote)

		lockCtx, cancelLock := context.WithCancel(ctx)
		defer cancelLock()
		done := make(chan error, 1)
		go func() {
			_, err := origin.Lock(lockCtx, requestedTable, rows, txnID, options)
			done <- err
		}()
		select {
		case <-refresh.started:
		case <-ctx.Done():
			t.Fatal("source did not receive the stale-binding rejection")
		}

		// The owner fences a previously acquired binding after returning NewBind.
		changed := owner.tableGroups.get(0, heldTable).getBind()
		changed.Version++
		owner.fenceByBindChanged(changed)
		require.True(t, owner.activeTxnHolder.isTxnFenced(txnID))
		require.False(t, origin.activeTxnHolder.isTxnFenced(txnID))
		cancelLock()

		select {
		case err := <-done:
			require.ErrorIs(t, err, ErrLockTableBindChanged)
		case <-ctx.Done():
			t.Fatal("source did not stop the canceled refresh")
		}
	})
}

func TestHandleForwardLockRejectsWhenServiceCannotLock(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			s.setStatus(pb.Status_ServiceCanRestart)

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: pb.LockTable{Table: 10},
				Lock: pb.LockRequest{
					TxnID:     []byte("txn1"),
					ServiceID: "remote-service",
					Rows:      [][]byte{{1}},
					Options:   newTestRowExclusiveOptions(),
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: context.Background()}

			s.handleForwardLock(context.Background(), nil, req, resp, cs)
			require.True(t, cs.writeCalled)
			require.False(t, cs.closeCalled)
			err := resp.UnwrapError()
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart))
			require.EqualError(t, err, moerr.NewRetryForCNRollingRestart().Error())
		},
	)
}

func TestHandleForwardLockDoesNotHoldBindChangeLockWhileWaitingForBind(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, services []*service) {
			s := services[0]
			group := uint32(0)
			table := uint64(24905)
			bind := pb.LockTable{
				Group:       group,
				Table:       table,
				OriginTable: table,
				ServiceID:   s.serviceID,
				Valid:       true,
				Version:     alloc.version,
				AllocatorID: alloc.allocatorID,
			}
			waitC := make(chan struct{})
			s.mu.Lock()
			s.mu.allocating[group] = map[uint64]chan struct{}{table: waitC}
			s.mu.Unlock()

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: bind,
				Lock: pb.LockRequest{
					TxnID:     []byte("forward-waiting-bind"),
					ServiceID: "remote-service",
					Rows:      [][]byte{{1}},
					Options:   newTestRowExclusiveOptions(),
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: context.Background()}

			done := make(chan struct{})
			go func() {
				defer close(done)
				s.handleForwardLock(context.Background(), nil, req, resp, cs)
			}()
			time.Sleep(20 * time.Millisecond)

			published := make(chan struct{})
			go func() {
				defer close(published)
				s.bindChangeMu.Lock()
				s.tableGroups.set(group, table, s.createLockTableByBind(bind))
				s.bindChangeMu.Unlock()
				s.mu.Lock()
				delete(s.mu.allocating[group], table)
				s.mu.Unlock()
				close(waitC)
			}()

			select {
			case <-published:
			case <-time.After(time.Second):
				require.Fail(t, "bind publish blocked while forwarded lock waited for allocation")
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				require.Fail(t, "forwarded lock did not finish after bind publish")
			}
			require.True(t, cs.writeCalled)
			require.NoError(t, resp.UnwrapError())
			s.mu.Lock()
			lockAdmissions := s.mu.lockAdmissions
			s.mu.Unlock()
			require.Zero(t, lockAdmissions)
		},
	)
}

type blockingWriteClientSession struct {
	*testClientSession

	writeStarted chan struct{}
	releaseWrite chan struct{}
	startOnce    sync.Once
}

func (s *blockingWriteClientSession) Write(
	ctx context.Context,
	response morpc.Message,
) error {
	s.startOnce.Do(func() {
		close(s.writeStarted)
	})
	select {
	case <-s.releaseWrite:
		return s.testClientSession.Write(ctx, response)
	case <-ctx.Done():
		return ctx.Err()
	}
}

type closeCanceledLockClient struct {
	Client
	started chan struct{}
}

func (c *closeCanceledLockClient) Send(
	ctx context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	if req.Method != pb.Method_Lock {
		return nil, moerr.NewInternalErrorNoCtx("unexpected method")
	}
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestHandleForwardLockRemoteSendCanceledByServiceClose(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			client := &closeCanceledLockClient{
				started: make(chan struct{}, 1),
			}
			bind := pb.LockTable{
				Group:       0,
				Table:       24920,
				OriginTable: 24920,
				ServiceID:   "remote-service",
				Version:     1,
				Valid:       true,
			}
			s.tableGroups.set(
				bind.Group,
				bind.Table,
				newRemoteLockTable(
					s.serviceID,
					time.Second,
					bind,
					client,
					s.handleBindChanged,
					s.logger,
				),
			)

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: bind,
				Lock: pb.LockRequest{
					TxnID:     []byte("remote-forward-close"),
					ServiceID: "requesting-service",
					Rows:      [][]byte{{1}},
					Options:   newTestRowExclusiveOptions(),
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: context.Background()}

			handlerDone := make(chan struct{})
			go func() {
				s.handleForwardLock(context.Background(), nil, req, resp, cs)
				close(handlerDone)
			}()
			select {
			case <-client.started:
			case <-time.After(5 * time.Second):
				t.Fatal("forwarded remote lock did not enter Client.Send")
			}

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- s.Close()
			}()
			select {
			case err := <-closeDone:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("service Close did not cancel the forwarded remote Send")
			}
			select {
			case <-handlerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("forwarded lock handler outlived service Close")
			}
			require.True(t, cs.writeCalled)
			require.ErrorContains(t, resp.UnwrapError(), context.Canceled.Error())
			s.mu.Lock()
			lockAdmissions := s.mu.lockAdmissions
			s.mu.Unlock()
			require.Zero(t, lockAdmissions)
		},
	)
}

func TestHandleForwardLockCloseWaitsForAsyncCallback(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			tableID := uint64(24919)
			row := []byte{1}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			mustAddTestLock(
				t,
				ctx,
				s,
				tableID,
				[]byte("holder"),
				[][]byte{row},
				pb.Granularity_Row,
			)
			l := s.tableGroups.get(0, tableID)
			require.NotNil(t, l)
			local, ok := l.(*localLockTable)
			require.True(t, ok)

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: l.getBind(),
				Lock: pb.LockRequest{
					TxnID:     []byte("async-forward-waiter"),
					ServiceID: "remote-service",
					Rows:      [][]byte{row},
					Options:   newTestRowExclusiveOptions(),
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &blockingWriteClientSession{
				testClientSession: &testClientSession{ctx: context.Background()},
				writeStarted:      make(chan struct{}),
				releaseWrite:      make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() {
				releaseOnce.Do(func() {
					close(cs.releaseWrite)
				})
			}
			defer release()

			// The conflict queues the async callback and lets the RPC handler
			// return. Its admission must remain owned by that callback.
			s.handleForwardLock(context.Background(), nil, req, resp, cs)
			require.NoError(t, waitLocalWaitersWithTimeout(local, row, 1, time.Second))
			s.mu.Lock()
			lockAdmissions := s.mu.lockAdmissions
			s.mu.Unlock()
			require.Equal(t, uint64(1), lockAdmissions)

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- s.Close()
			}()

			select {
			case <-cs.writeStarted:
			case err := <-closeDone:
				require.Failf(t, "service close returned before callback", "error: %v", err)
			case <-time.After(5 * time.Second):
				require.Fail(t, "service close did not cancel the forwarded lock")
			}

			s.mu.Lock()
			lockAdmissions = s.mu.lockAdmissions
			s.mu.Unlock()
			require.Equal(t, uint64(1), lockAdmissions)
			select {
			case err := <-closeDone:
				require.Failf(t, "service close returned before callback completed", "error: %v", err)
			default:
			}

			release()
			select {
			case err := <-closeDone:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				require.Fail(t, "service close did not wait for callback completion")
			}
			require.True(t, cs.writeCalled)
			require.Error(t, resp.UnwrapError())
			s.mu.Lock()
			lockAdmissions = s.mu.lockAdmissions
			s.mu.Unlock()
			require.Zero(t, lockAdmissions)
		},
	)
}

func TestRemoteLockHandlersDeadlineCancelsLockTableAllocationWait(t *testing.T) {
	tests := []struct {
		name   string
		method pb.Method
		handle func(*service, context.Context, *pb.Request, *pb.Response, morpc.ClientSession)
	}{
		{
			name:   "remote lock",
			method: pb.Method_Lock,
			handle: func(s *service, ctx context.Context, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				s.handleRemoteLock(ctx, nil, req, resp, cs)
			},
		},
		{
			name:   "forward lock",
			method: pb.Method_ForwardLock,
			handle: func(s *service, ctx context.Context, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				s.handleForwardLock(ctx, nil, req, resp, cs)
			},
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(
				t,
				[]string{"s1"},
				func(alloc *lockTableAllocator, services []*service) {
					s := services[0]
					group := uint32(0)
					tableID := uint64(24918 + i)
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
					req := &pb.Request{
						RequestID: 1,
						Method:    tc.method,
						LockTable: pb.LockTable{
							Group:       group,
							Table:       tableID,
							OriginTable: tableID,
							ServiceID:   s.serviceID,
							Valid:       true,
							Version:     alloc.version,
							AllocatorID: alloc.allocatorID,
						},
						Lock: pb.LockRequest{
							TxnID:     []byte("owner-bind-waiter"),
							ServiceID: "remote-service",
							Rows:      [][]byte{{1}},
							Options:   options,
						},
					}
					resp := acquireResponse()
					defer releaseResponse(resp)
					cs := &testClientSession{ctx: context.Background()}
					done := make(chan struct{})
					go func() {
						defer close(done)
						tc.handle(s, context.Background(), req, resp, cs)
					}()

					select {
					case <-done:
						require.True(t, cs.writeCalled)
						require.True(t, moerr.IsMoErrCode(resp.UnwrapError(), moerr.ErrLockWaitTimeout))
						s.mu.Lock()
						lockAdmissions := s.mu.lockAdmissions
						s.mu.Unlock()
						require.Zero(t, lockAdmissions)
					case <-time.After(2 * time.Second):
						require.Fail(t, "owner lock budget did not cancel the allocation wait")
					}
				},
			)
		})
	}
}

func TestGetActiveTxnWithRemote(t *testing.T) {
	reuse.RunReuseTests(func() {
		hold := newMapBasedTxnHandler(
			"s1",
			getLogger(""),
			newFixedSlicePool(16),
			func(sid string) (bool, error) { return true, nil },
			func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
			func(txn pb.WaitTxn) (bool, error) { return true, nil },
		).(*mapBasedTxnHolder)
		defer hold.close()

		txnID := []byte("txn1")
		st := time.Now()
		txn := hold.getActiveTxn(txnID, true, "s1")
		assert.NotNil(t, txn)
		assert.Equal(t, "s1", txn.remoteService)
		assert.Equal(t, 1, len(hold.mu.remoteServices))
		assert.Equal(t, 1, hold.mu.dequeue.Len())
		e := hold.mu.dequeue.PopFront()
		assert.Equal(t, "s1", e.Value.id)
		assert.True(t, e.Value.time.After(st))
	})
}

func TestMapBasedTxnHolderConcurrentGetAndDelete(t *testing.T) {
	reuse.RunReuseTests(func() {
		hold := newMapBasedTxnHandler(
			"s1",
			getLogger(""),
			newFixedSlicePool(16),
			func(string) (bool, error) { return true, nil },
			func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
			func(pb.WaitTxn) (bool, error) { return true, nil },
		).(*mapBasedTxnHolder)
		defer hold.close()

		const workers = 100
		start := make(chan struct{})
		results := make(chan *activeTxn, workers)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				results <- hold.getActiveTxn([]byte("same-txn"), true, "")
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		var first *activeTxn
		for txn := range results {
			if first == nil {
				first = txn
			}
			require.Same(t, first, txn)
		}
		require.Equal(t, int64(1), hold.activeTxnCount.Load())

		created := make(chan []byte, workers)
		start = make(chan struct{})
		for i := range workers {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				txnID := []byte(fmt.Sprintf("txn-%d", i))
				if hold.getActiveTxn(txnID, true, "") != nil {
					created <- txnID
				}
			}(i)
		}
		close(start)
		wg.Wait()
		close(created)
		txnIDs := make([][]byte, 0, workers)
		for txnID := range created {
			txnIDs = append(txnIDs, txnID)
		}
		require.Len(t, txnIDs, workers)
		require.Equal(t, int64(workers+1), hold.activeTxnCount.Load())

		deleted := make(chan *activeTxn, workers)
		start = make(chan struct{})
		for _, txnID := range txnIDs {
			wg.Add(1)
			go func(txnID []byte) {
				defer wg.Done()
				<-start
				deleted <- hold.deleteActiveTxn(txnID)
			}(txnID)
		}
		close(start)
		wg.Wait()
		close(deleted)
		for txn := range deleted {
			require.NotNil(t, txn)
			reuse.Free(txn, nil)
		}
		for _, txnID := range txnIDs {
			require.Nil(t, hold.deleteActiveTxn(txnID))
		}
		require.Equal(t, int64(1), hold.activeTxnCount.Load())
	})
}

func TestMapBasedTxnHolderFenceReleasesShardWhileTxnIsBusy(t *testing.T) {
	reuse.RunReuseTests(func() {
		hold := newMapBasedTxnHandler(
			"s1",
			getLogger(""),
			newFixedSlicePool(16),
			func(string) (bool, error) { return true, nil },
			func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
				return pb.CannotCommitResponse{}, nil
			},
			func(pb.WaitTxn) (bool, error) { return true, nil },
		).(*mapBasedTxnHolder)
		defer hold.close()

		bind := pb.LockTable{
			Group: 0, Table: 24766, ServiceID: "s1", Version: 1, Valid: true,
		}
		txnID := []byte("busy-bind-fence")
		txn := hold.getActiveTxn(txnID, true, "")
		txn.Lock()
		txnLocked := true
		defer func() {
			if txnLocked {
				txn.Unlock()
			}
		}()
		require.NoError(t, txn.lockAdded(bind.Group, bind, [][]byte{{1}}, hold.logger))

		fenceEntered := make(chan struct{}, 1)
		hold.beforeFenceTxnLock = func(candidate *activeTxn) {
			if candidate == txn {
				select {
				case fenceEntered <- struct{}{}:
				default:
				}
			}
		}
		fenceDone := make(chan int, 1)
		changedBind := bind
		changedBind.Version++
		go func() {
			fenceDone <- hold.fenceByBindChanged(changedBind)
		}()
		<-fenceEntered

		shard := hold.getActiveTxnShard(string(txnID))
		require.Eventually(t, func() bool {
			if !shard.TryLock() {
				return false
			}
			shard.Unlock()
			return true
		}, time.Second, time.Millisecond,
			"bind fencing must not retain the shard while waiting for txn.Lock")

		txn.Unlock()
		txnLocked = false
		select {
		case count := <-fenceDone:
			require.Equal(t, 1, count)
		case <-time.After(time.Second):
			t.Fatal("bind fencing did not resume after the transaction unlocked")
		}
		txn.RLock()
		require.True(t, txn.isFenced())
		txn.RUnlock()
	})
}

func TestMapBasedTxnHolderVisitsAndClosesAllShards(t *testing.T) {
	reuse.RunReuseTests(func() {
		hold := newMapBasedTxnHandler(
			"s1",
			getLogger(""),
			newFixedSlicePool(16),
			func(string) (bool, error) { return true, nil },
			func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
			func(pb.WaitTxn) (bool, error) { return true, nil },
		).(*mapBasedTxnHolder)

		idsByShard := make(map[*activeTxnShard][]byte, activeTxnHolderShards)
		for i := 0; len(idsByShard) < activeTxnHolderShards; i++ {
			txnID := []byte(fmt.Sprintf("sharded-txn-%d", i))
			shard := hold.getActiveTxnShard(string(txnID))
			if _, ok := idsByShard[shard]; !ok {
				idsByShard[shard] = txnID
			}
		}

		expected := make(map[string]struct{}, activeTxnHolderShards)
		for _, txnID := range idsByShard {
			expected[string(txnID)] = struct{}{}
			require.NotNil(t, hold.getActiveTxn(txnID, true, ""))
		}
		require.False(t, hold.empty())
		require.Equal(t, int64(activeTxnHolderShards), hold.activeTxnCount.Load())

		actual := make(map[string]struct{}, activeTxnHolderShards)
		for _, txnID := range hold.getAllTxnID() {
			actual[string(txnID)] = struct{}{}
		}
		require.Equal(t, expected, actual)

		hold.close()
		require.True(t, hold.empty())
		require.Empty(t, hold.getAllTxnID())
		for _, txnID := range idsByShard {
			require.False(t, hold.hasActiveTxn(txnID))
		}
	})
}

func TestMapBasedTxnHolderRestoreActiveTxnUsesShardAndCount(t *testing.T) {
	reuse.RunReuseTests(func() {
		hold := newMapBasedTxnHandler(
			"s1",
			getLogger(""),
			newFixedSlicePool(16),
			func(string) (bool, error) { return true, nil },
			func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
			func(pb.WaitTxn) (bool, error) { return true, nil },
		).(*mapBasedTxnHolder)
		defer hold.close()

		txnID := []byte("restore-sharded-txn")
		txn := hold.getActiveTxn(txnID, true, "remote-1")
		require.Equal(t, int64(1), hold.activeTxnCount.Load())
		require.Same(t, txn, hold.deleteActiveTxn(txnID))
		require.Equal(t, int64(0), hold.activeTxnCount.Load())

		require.True(t, hold.restoreActiveTxn(txn))
		require.Equal(t, int64(1), hold.activeTxnCount.Load())
		require.Same(t, txn, hold.getActiveTxn(txnID, false, ""))

		require.True(t, hold.restoreActiveTxn(txn))
		require.Equal(t, int64(1), hold.activeTxnCount.Load())

		other := newActiveTxn(txnID, txn.txnKey, hold.fsp, "remote-2")
		require.False(t, hold.restoreActiveTxn(other))
		reuse.Free(other, nil)
		require.Equal(t, int64(1), hold.activeTxnCount.Load())
	})
}

func BenchmarkMapBasedTxnHolderConcurrent(b *testing.B) {
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
		func(pb.WaitTxn) (bool, error) { return true, nil },
	).(*mapBasedTxnHolder)
	b.Cleanup(hold.close)

	var next atomic.Uint64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			txnID := []byte(fmt.Sprintf("txn-%d", next.Add(1)))
			hold.getActiveTxn(txnID, true, "")
			reuse.Free(hold.deleteActiveTxn(txnID), nil)
		}
	})
}

func TestHandleCheckActiveTxn(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			visited := 0
			s.cfg.TxnIterFunc = func(fn func([]byte) bool) {
				for _, txnID := range [][]byte{
					[]byte("txn1"),
					[]byte("txn2"),
					[]byte("txn3"),
				} {
					visited++
					if !fn(txnID) {
						return
					}
				}
			}

			req := &pb.Request{
				Method: pb.Method_CheckActiveTxn,
				CheckActiveTxn: pb.CheckActiveTxnRequest{
					ServiceID: s.serviceID,
					Txn:       []byte("txn2"),
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: context.Background()}

			s.handleCheckActiveTxn(context.Background(), nil, req, resp, cs)

			require.True(t, cs.writeCalled)
			require.True(t, resp.CheckActiveTxn.Valid)
			require.True(t, resp.CheckActiveTxn.Active)
			require.Equal(t, 2, visited)
		},
	)
}

func TestHandleCheckActiveTxnKeepsOnlyUnknownCommitCleanupActive(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			txnID := []byte("txn1")
			s.activeTxnHolder.getActiveTxn(txnID, true, "")

			req := &pb.Request{
				Method: pb.Method_CheckActiveTxn,
				CheckActiveTxn: pb.CheckActiveTxnRequest{
					ServiceID: s.serviceID,
					Txn:       txnID,
				},
			}
			cs := &testClientSession{ctx: context.Background()}

			resp := acquireResponse()
			s.handleCheckActiveTxn(context.Background(), nil, req, resp, cs)
			require.True(t, resp.CheckActiveTxn.Valid)
			require.False(t, resp.CheckActiveTxn.Active)
			releaseResponse(resp)

			s.unknownCommitResolver.mu.Lock()
			s.unknownCommitResolver.mu.pending[string(txnID)] = unknownCommitTxn{id: txnID}
			s.unknownCommitResolver.mu.Unlock()

			resp = acquireResponse()
			defer releaseResponse(resp)
			s.handleCheckActiveTxn(context.Background(), nil, req, resp, cs)
			require.True(t, resp.CheckActiveTxn.Valid)
			require.True(t, resp.CheckActiveTxn.Active)
		},
	)
}

func TestValidRemoteTxnUsesCheckActiveTxn(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			source := services[0]
			target := services[1]
			target.cfg.TxnIterFunc = func(fn func([]byte) bool) {
				require.False(t, fn([]byte("txn1")))
			}

			valid := source.activeTxnHolder.isValidRemoteTxn(pb.WaitTxn{
				TxnID:     []byte("txn1"),
				CreatedOn: target.serviceID,
			})
			require.True(t, valid)
		},
	)
}

type scriptedActiveTxnClient struct {
	Client
	calls      atomic.Int32
	resets     atomic.Int32
	resetErr   error
	afterReset pb.CheckActiveTxnResponse
}

func (c *scriptedActiveTxnClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	if req.Method != pb.Method_CheckActiveTxn {
		return nil, moerr.NewInternalErrorNoCtx("unexpected active-txn method")
	}
	resp := acquireResponse()
	if c.calls.Add(1) == 1 {
		// The stale endpoint belongs to a different CN incarnation.
		resp.CheckActiveTxn.Valid = false
		return resp, nil
	}
	resp.CheckActiveTxn = c.afterReset
	return resp, nil
}

func (c *scriptedActiveTxnClient) ResetBackend(context.Context, string) error {
	c.resets.Add(1)
	return c.resetErr
}

func (c *scriptedActiveTxnClient) Close() error { return nil }

func TestValidRemoteTxnRecoversStaleCheckActiveTxnEndpoint(t *testing.T) {
	client := &scriptedActiveTxnClient{
		afterReset: pb.CheckActiveTxnResponse{Valid: true, Active: true},
	}
	var notified atomic.Int32
	holder := newMapBasedTxnHandler(
		"source",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			notified.Add(1)
			return pb.CannotCommitResponse{}, nil
		},
		func(txn pb.WaitTxn) (bool, error) {
			return checkRemoteActiveTxn(client, txn)
		},
	).(*mapBasedTxnHolder)
	defer holder.close()

	require.True(t, holder.isValidRemoteTxn(pb.WaitTxn{
		TxnID:     []byte("live"),
		CreatedOn: "target",
	}))
	require.Equal(t, int32(2), client.calls.Load())
	require.Equal(t, int32(1), client.resets.Load())
	require.Zero(t, notified.Load(), "recovered live txn reached unlock fencing")
}

func TestValidRemoteTxnStaysLiveWhenEndpointResetFails(t *testing.T) {
	client := &scriptedActiveTxnClient{resetErr: moerr.NewBackendClosedNoCtx()}
	var notified atomic.Int32
	holder := newMapBasedTxnHandler(
		"source",
		getLogger(""),
		newFixedSlicePool(16),
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			notified.Add(1)
			return pb.CannotCommitResponse{}, nil
		},
		func(txn pb.WaitTxn) (bool, error) {
			return checkRemoteActiveTxn(client, txn)
		},
	).(*mapBasedTxnHolder)
	defer holder.close()

	require.True(t, holder.isValidRemoteTxn(pb.WaitTxn{
		TxnID:     []byte("live"),
		CreatedOn: "target",
	}))
	require.Equal(t, int32(1), client.calls.Load())
	require.Equal(t, int32(1), client.resets.Load())
	require.Zero(t, notified.Load(), "unknown routing must not reach unlock fencing")
}

func TestValidRemoteTxnFallsBackToGetActiveTxn(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			source := services[0]
			target := services[1]
			target.cfg.TxnIterFunc = func(fn func([]byte) bool) {
				require.True(t, fn([]byte("txn1")))
			}
			target.remote.server.RegisterMethodHandler(
				pb.Method_CheckActiveTxn,
				func(_ context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
					writeResponse(
						target.logger,
						cancel,
						resp,
						moerr.NewNotSupportedNoCtx("check active txn"),
						cs,
					)
				},
			)

			valid := source.activeTxnHolder.isValidRemoteTxn(pb.WaitTxn{
				TxnID:     []byte("txn1"),
				CreatedOn: target.serviceID,
			})
			require.True(t, valid)
		},
	)
}

func TestValidRemoteTxnFallsBackToGetActiveTxnMiss(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			source := services[0]
			target := services[1]
			target.cfg.TxnIterFunc = func(fn func([]byte) bool) {
				require.True(t, fn([]byte("txn2")))
			}
			target.remote.server.RegisterMethodHandler(
				pb.Method_CheckActiveTxn,
				func(_ context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
					writeResponse(
						target.logger,
						cancel,
						resp,
						moerr.NewNotSupportedNoCtx("check active txn"),
						cs,
					)
				},
			)

			valid := source.activeTxnHolder.isValidRemoteTxn(pb.WaitTxn{
				TxnID:     []byte("txn1"),
				CreatedOn: target.serviceID,
			})
			require.False(t, valid)
		},
	)
}

func TestKeepRemoteActiveTxn(t *testing.T) {
	reuse.RunReuseTests(func() {
		hold := newMapBasedTxnHandler(
			"s1",
			getLogger(""),
			newFixedSlicePool(16),
			func(sid string) (bool, error) { return false, nil },
			func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) { return pb.CannotCommitResponse{}, nil },
			func(txn pb.WaitTxn) (bool, error) { return true, nil },
		).(*mapBasedTxnHolder)
		defer hold.close()

		txnID1 := []byte("txn1")
		txnID2 := []byte("txn2")
		hold.getActiveTxn(txnID1, true, "s1")
		hold.getActiveTxn(txnID2, true, "s2")
		var ids []string
		hold.mu.dequeue.Iter(0, func(r remote) bool {
			ids = append(ids, r.id)
			return true
		})
		assert.Equal(t, []string{"s1", "s2"}, ids)

		hold.keepRemoteActiveTxn("s1")
		ids = ids[:0]
		hold.mu.dequeue.Iter(0, func(r remote) bool {
			ids = append(ids, r.id)
			return true
		})
		assert.Equal(t, []string{"s2", "s1"}, ids)
	})
}

func TestLockWithBindIsStale(t *testing.T) {
	runBindChangedTests(
		t,
		true,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, _ *service,
			table uint64) {
			txnID2 := []byte("txn2")
			_, err := l2.Lock(ctx, table, [][]byte{{3}}, txnID2, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) ||
				moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound))

			checkBind(
				t,
				pb.LockTable{ServiceID: l1.serviceID, Version: alloc.version + 1, Table: table, OriginTable: table, Valid: true, AllocatorID: alloc.allocatorID},
				l2)
		},
	)
}

func TestUnlockWithBindIsStable(t *testing.T) {
	runBindChangedTests(
		t,
		true,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, _ *service,
			table uint64) {

			txnID2 := []byte("txn2")
			l2.Unlock(ctx, txnID2, timestamp.Timestamp{})

			bind := l2.tableGroups.get(0, table).getBind()
			require.Equal(t, l1.serviceID, bind.ServiceID)
			require.Equal(t, table, bind.Table)
			require.Equal(t, table, bind.OriginTable)
			require.True(t, bind.Valid)
			require.True(t,
				bind.Version == alloc.version || bind.Version == alloc.version+1,
				"bind can stay unchanged or be refreshed asynchronously by keepRemoteLock, got %s",
				bind.DebugString())
		},
	)
}

func TestGetLockWithBindIsStable(t *testing.T) {
	runBindChangedTests(
		t,
		true,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, _ *service,
			table uint64) {

			txnID2 := []byte("txn2")
			lt, err := l2.getLockTable(context.Background(), 0, table)
			require.NoError(t, err)
			_ = lt.getLock(context.Background(), txnID2, pb.WaitTxn{TxnID: []byte{1}}, func(l Lock) {})

			checkBind(
				t,
				pb.LockTable{ServiceID: l1.serviceID, Version: alloc.version + 1, Table: table, OriginTable: table, Valid: true, AllocatorID: alloc.allocatorID},
				l2)
		},
	)
}

func TestLockWithBindTimeout(t *testing.T) {
	runBindChangedTests(
		t,
		false,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, _ *service,
			table uint64) {
			// stop l1 let old bind invalid
			require.NoError(t, l1.Close())

			waitBindDisabled(t, alloc, l1.serviceID)

			txnID2 := []byte("txn2")
			// l2 holds the old bind. Once bind change is detected, the old txn is fenced
			// and the caller must retry with a new txn.
			_, err := l2.Lock(ctx, table, [][]byte{{3}}, txnID2, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			_, err = l2.Lock(ctx, table, [][]byte{{3}}, txnID2, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			txnID3 := []byte("txn3")
			_, err = l2.Lock(ctx, table, [][]byte{{3}}, txnID3, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.NoError(t, err)
			require.NoError(t, l2.Unlock(ctx, txnID2, timestamp.Timestamp{}))
			require.NoError(t, l2.Unlock(ctx, txnID3, timestamp.Timestamp{}))

			l := l2.tableGroups.get(0, table)
			assert.Equal(t, l2.serviceID, l.getBind().ServiceID)
		},
	)
}

func TestUnlockWithBindTimeout(t *testing.T) {
	runBindChangedTests(
		t,
		false,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, _ *service,
			table uint64) {
			// stop l1 let old bind invalid
			require.NoError(t, l1.Close())

			waitBindDisabled(t, alloc, l1.serviceID)

			txnID2 := []byte("txn2")
			assert.NoError(t, l2.Unlock(ctx, txnID2, timestamp.Timestamp{}))
			// l2 get the bind
			l := l2.tableGroups.get(0, table)
			assert.Equal(t, l2.serviceID, l.getBind().ServiceID)
		},
	)
}

func TestGetLockWithBindTimeout(t *testing.T) {
	runBindChangedTests(
		t,
		false,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, _ *service,
			table uint64) {
			// stop l1 let old bind invalid
			require.NoError(t, l1.Close())

			waitBindDisabled(t, alloc, l1.serviceID)

			txnID2 := []byte("txn2")
			lt, err := l2.getLockTable(context.Background(), 0, table)
			require.NoError(t, err)
			_ = lt.getLock(context.Background(), txnID2, pb.WaitTxn{TxnID: []byte{1}}, func(l Lock) {})
			// l2 get the bind
			l := l2.tableGroups.get(0, table)
			assert.Equal(t, l2.serviceID, l.getBind().ServiceID)
		},
	)
}

// Capture the deadline at dispatch and the owner reply before generic
// error handling can turn an unrelated failure into a successful refresh.
type bindNotFoundObserver struct {
	Client
	txnID     []byte
	serviceID string
	calls     int
	deadline  time.Time
	reply     error
}

func (c *bindNotFoundObserver) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method != pb.Method_Lock || req.LockTable.ServiceID != c.serviceID || !bytes.Equal(req.Lock.TxnID, c.txnID) {
		return c.Client.Send(ctx, req)
	}
	c.calls++
	c.deadline, _ = ctx.Deadline()
	resp, err := c.Client.Send(ctx, req)
	c.reply = err
	return resp, err
}

func TestLockWithBindNotFound(t *testing.T) {
	runBindChangedTests(
		t,
		false,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, l3 *service,
			table uint64) {

			// Join the source keeper before installing the stale route. Otherwise
			// KeepRemoteLock can populate s3's cache before txn3 and turn the
			// missing-table response into a NewBind reply. s1 still renews its bind.
			require.NoError(t, l2.remote.keeper.Close())

			txnID3 := []byte("txn3")
			observer := &bindNotFoundObserver{Client: l2.remote.client, txnID: txnID3, serviceID: l3.serviceID}
			l2.remote.client = observer

			// change l2's bind to s3, no bind in s3
			l2.handleBindChanged(pb.LockTable{
				Table:       table,
				ServiceID:   l3.serviceID,
				Valid:       true,
				Version:     alloc.version + 1,
				OriginTable: table,
			})

			// txn2 already holds a lock under s1. Changing the cached bind
			// fences it locally, without repairing the stale route to s3.
			rows := newTestRows(3)
			opts := newTestRowExclusiveOptions()
			txnID2 := []byte("txn2")
			_, err := l2.Lock(ctx, table, rows, txnID2, opts)
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
			require.Equal(t, l3.serviceID, l2.tableGroups.get(0, table).getBind().ServiceID)

			// Only a fresh transaction reaches s3 and refreshes from the allocator.
			// Use the fixture deadline for real RPCs. TestRemoteBindNotFoundDeadline
			// checks the 200ms boundary independently of scheduling and dial time.
			callerDeadline, ok := ctx.Deadline()
			require.True(t, ok)
			_, err = l2.Lock(ctx, table, rows, txnID3, opts)
			require.Equal(t, 1, observer.calls, "expected one txn3 Lock to s3")
			require.True(t, observer.deadline.Equal(callerDeadline),
				"txn3 Lock deadline changed from %v to %v", callerDeadline, observer.deadline)
			require.True(t, moerr.IsMoErrCode(observer.reply, moerr.ErrLockTableNotFound), "s3 reply: %v", observer.reply)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "%v", err)

			checkBind(
				t,
				pb.LockTable{ServiceID: l1.serviceID, Version: alloc.version, Table: table, OriginTable: table, Valid: true, AllocatorID: alloc.allocatorID},
				l2)

			require.NoError(t, l2.Unlock(ctx, txnID3, timestamp.Timestamp{}))
			require.NoError(t, l2.Unlock(ctx, txnID2, timestamp.Timestamp{}))
		},
	)
}

func TestUnlockReleasesOriginalOwnerAfterCacheRebind(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "source", "new-cache-route"}, func(_ *lockTableAllocator, nodes []*service) {
		owner, source, newRoute := nodes[0], nodes[1], nodes[2]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1023
		row := []byte{2}
		rows := [][]byte{row}
		opts := newTestRowExclusiveOptions()
		seed, id := []byte("seed"), []byte("remote-holder")
		_, err := owner.Lock(ctx, table, rows, seed, opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))
		_, err = source.Lock(ctx, table, rows, id, opts)
		require.NoError(t, err)

		bind := source.tableGroups.get(0, table).getBind()
		bind.ServiceID = newRoute.serviceID
		source.handleBindChanged(bind)
		require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{}))
		_, held, err := owner.GetLockHolder(ctx, table, row, opts)
		require.NoError(t, err)
		require.False(t, held, "physical release must target the original owner")
	})
}

func TestGetLockWithBindNotFound(t *testing.T) {
	runBindChangedTests(
		t,
		false,
		func(
			ctx context.Context,
			alloc *lockTableAllocator,
			l1, l2, l3 *service,
			table uint64) {

			// change l2's bind to s3, no bind in s3
			l2.handleBindChanged(pb.LockTable{
				Table:       table,
				ServiceID:   l3.serviceID,
				Valid:       true,
				Version:     alloc.version,
				OriginTable: table,
			})

			txnID2 := []byte("txn2")
			lt, err := l2.getLockTable(context.Background(), 0, table)
			require.NoError(t, err)
			_ = lt.getLock(context.Background(), txnID2, pb.WaitTxn{TxnID: []byte{1}}, func(l Lock) {})

			checkBind(
				t,
				pb.LockTable{ServiceID: l1.serviceID, Version: alloc.version, Table: table, OriginTable: table, Valid: true, AllocatorID: alloc.allocatorID},
				l2)
		},
	)
}

func TestIssue12554(t *testing.T) {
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
			table := uint64(10)

			// txn1 hold lock row1 on l1
			mustAddTestLock(t, ctx, l1, table, txn1, [][]byte{row1}, pb.Granularity_Row)

			oldBind := alloc.Get(l1.serviceID, 0, table, 0, pb.Sharding_None)
			// mock l1 restart, changed serviceID
			l1.serviceID = getServiceIdentifier("s1", time.Now().UnixNano())
			l1.tableGroups.removeWithFilter(func(u uint64, lt lockTable) bool { return u == table }, closeReasonBindChanged)
			newLockTable := l1.createLockTableByBind(oldBind)
			l1.tableGroups.set(0, table, newLockTable)

			_, err := l2.Lock(ctx, table, [][]byte{row1}, txn2, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			assert.Nil(t, l1.tableGroups.get(0, table))
		},
	)
}

func TestRemoteLockRechecksBindChangedAfterGetLocalLockTable(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table := uint64(12555)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, table, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))

			oldBind := l1.tableGroups.get(0, table).getBind()
			newBind := oldBind
			newBind.ServiceID = "new-lock-owner"
			newBind.Version++

			var changed atomic.Bool
			l1.option.beforeRemoteLockBindCheck = func() {
				if changed.CompareAndSwap(false, true) {
					alloc.mu.Lock()
					alloc.getLockTablesLocked(newBind.Group)[newBind.Table] = newBind
					alloc.mu.Unlock()
					l1.handleBindChanged(newBind)
				}
			}
			defer func() {
				l1.option.beforeRemoteLockBindCheck = nil
			}()

			_, err = l2.Lock(ctx, table, newTestRows(2), newTestTxnID(2), option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.True(t, changed.Load())
			checkBind(t, newBind, l1)
			checkBind(t, newBind, l2)
		},
	)
}

func TestIssue14346(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			s1 := s[0]
			s2 := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			table := uint64(10)
			rows := newTestRows(1)

			// txn1 hold lock row1 on s1
			mustAddTestLock(t, ctx, s1, table, txn1, rows, pb.Granularity_Row)
			require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

			// txn1 hold lock row1 on s2
			mustAddTestLock(t, ctx, s2, table, txn2, rows, pb.Granularity_Row)
			require.NoError(t, s2.Unlock(ctx, txn2, timestamp.Timestamp{}))

			// remove s1
			clusterservice.GetMOCluster(s1.GetConfig().ServiceID).RemoveCN("s1")
			clusterservice.GetMOCluster(s2.GetConfig().ServiceID).RemoveCN("s1")

			// wait bind remove on s2
			for {
				select {
				case <-ctx.Done():
					t.Fatal("timeout waiting for bind removal on s2")
				default:
					v, err := s2.getLockTable(context.Background(), 0, table)
					require.NoError(t, err)
					if v == nil {
						return
					}
					time.Sleep(time.Millisecond * 100)
				}
			}
		},
	)
}

func runBindChangedTests(
	t *testing.T,
	makeBindChanged bool,
	fn func(
		ctx context.Context,
		alloc *lockTableAllocator,
		l1, l2, l3 *service,
		table uint64)) {
	var skip atomic.Bool
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2", "s3"},
		time.Second,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]
			l3 := s[2]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			// l2 owns RPC backends to l1 and l3. Close the client side before
			// those servers; otherwise a backend reset can race leak detection
			// while the shared test helper closes services in creation order.
			defer func() {
				assert.NoError(t, l2.Close())
				assert.NoError(t, l3.Close())
			}()

			// Reproduce the transient failure seen in CI deterministically. A
			// first remote lock can lose the race with asynchronous backend
			// creation and return ErrBackendClosed after its bounded wait.
			l2.remote.client = &failOnceSendClient{
				Client: l2.remote.client,
				method: pb.Method_Lock,
				err:    moerr.NewBackendClosedNoCtx(),
			}

			txnID1 := []byte("txn1")
			txnID2 := []byte("txn2")
			table1 := uint64(10)
			// make table bind on l1
			mustAddTestLock(t, ctx, l1, table1, txnID1, [][]byte{{1}}, pb.Granularity_Row)

			// l2 gets table1's bind over RPC. The backend is started
			// asynchronously, so use the operation itself as the readiness
			// barrier instead of assuming it is ready within one RPC attempt.
			mustAddTestLockWithBackendRetry(
				t,
				ctx,
				l2,
				table1,
				txnID2,
				[][]byte{{2}},
				pb.Granularity_Row)
			v, err := l2.getLockTable(context.Background(), 0, table1)
			require.NoError(t, err)
			require.Equal(t, l1.serviceID, v.getBind().ServiceID)

			if makeBindChanged {
				// stop l1 keep lock bind
				skip.Store(true)
				lt, err := l1.getLockTable(context.Background(), 0, table1)
				require.NoError(t, err)
				old := lt.getBind()
				waitBindDisabled(t, alloc, l1.serviceID)
				skip.Store(false)

				// make l1 get bind again, but version is changed
				waitBindChanged(t, old, l1)
				// Wait for a period of time to ensure that all RPC requests are completed
				time.Sleep(time.Millisecond * 100)
			}

			fn(ctx, alloc, l1, l2, l3, table1)
		},
		func(c *Config) {
			c.KeepBindDuration.Duration = time.Second
			c.KeepRemoteLockDuration.Duration = time.Second

			c.RPC.BackendOptions = append(c.RPC.BackendOptions,
				morpc.WithBackendFilter(func(m morpc.Message, s string) bool {
					if req, ok := m.(*pb.Request); ok && req.Method == pb.Method_KeepLockTableBind &&
						getUUIDFromServiceIdentifier(req.KeepLockTableBind.ServiceID) == "s1" {
						return !skip.Load()
					}
					return true
				}))
		},
	)
}

type failOnceSendClient struct {
	Client
	method pb.Method
	err    error
	failed atomic.Bool
}

func (c *failOnceSendClient) Send(
	ctx context.Context,
	request *pb.Request,
) (*pb.Response, error) {
	if request.Method == c.method && c.failed.CompareAndSwap(false, true) {
		return nil, c.err
	}
	return c.Client.Send(ctx, request)
}

func mustAddTestLockWithBackendRetry(
	t *testing.T,
	ctx context.Context,
	s *service,
	table uint64,
	txnID []byte,
	lock [][]byte,
	granularity pb.Granularity,
) pb.Result {
	t.Helper()
	for {
		result, err := s.Lock(ctx, table, lock, txnID, pb.LockOptions{
			Granularity: granularity,
			Mode:        pb.LockMode_Exclusive,
			Policy:      pb.WaitPolicy_Wait,
		})
		if err == nil {
			return result
		}
		if !moerr.IsMoErrCode(err, moerr.ErrBackendClosed) &&
			!moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) {
			require.NoError(t, err)
			return pb.Result{}
		}

		select {
		case <-ctx.Done():
			require.NoError(t, ctx.Err(), "last lock error: %v", err)
			return pb.Result{}
		case <-time.After(time.Millisecond * 10):
		}
	}
}

func waitBindDisabled(_ *testing.T, alloc *lockTableAllocator, sid string) {
	b := alloc.getServiceBinds(sid)
	if b == nil {
		return
	}
	b.disable()
	alloc.disableTableBinds(b)
}

func waitBindChanged(
	t *testing.T,
	old pb.LockTable,
	l *service) {
	for {
		lt, err := l.getLockTableWithCreate(context.Background(), 0, old.Table, nil, pb.Sharding_None)
		require.NoError(t, err)
		new := lt.getBind()
		if new.Changed(old) {
			return
		}
		time.Sleep(time.Millisecond * 100)
	}
}

func checkBind(
	t *testing.T,
	bind pb.LockTable,
	s *service) {
	l := s.tableGroups.get(0, bind.Table)
	assert.Equal(t, bind, l.getBind())
}

// TestRemoteLockWaitTimeout_PrecisionIndependentOfLazyCheck verifies that
// the async lock_wait_timeout fires at the waiter's own deadline, NOT on
// the coarse defaultLazyCheckDuration tick.  It temporarily sets the
// global lazy-check interval to 10s, so without the precise AfterFunc
// timer the test would timeout or take >10s.
func TestRemoteLockWaitTimeout_PrecisionIndependentOfLazyCheck(t *testing.T) {
	// Force the lazy-check interval to 10s so any enforcement that relies
	// only on the periodic check() tick would take ≥10s.
	orig := defaultLazyCheckDuration.Load().(time.Duration)
	defaultLazyCheckDuration.Store(10 * time.Second)
	defer defaultLazyCheckDuration.Store(orig)

	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			l1 := s[0] // lock-table owner
			l2 := s[1] // remote CN
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}

			// txn1 holds the lock.
			mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)

			// txn2 on remote CN requests with 1-second timeout.
			// With the check tick at 10s, a coarse-tick-only approach
			// would need >10s.  The precise AfterFunc timer must fire at ~1s.
			start := time.Now()
			_, err := l2.Lock(
				ctx, tableID, [][]byte{row1}, txn2,
				pb.LockOptions{
					Granularity:     pb.Granularity_Row,
					Mode:            pb.LockMode_Exclusive,
					Policy:          pb.WaitPolicy_Wait,
					LockWaitTimeout: 1,
				})
			elapsed := time.Since(start)

			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout),
				"expected lock-timeout, got %v", err)
			// Must fire well before the 10s coarse tick.
			require.Less(t, elapsed, 3*time.Second,
				"precise timer should fire at ~1s, elapsed=%v", elapsed)
		},
	)
}

func TestRemoteOwnerLocalDeadlockFastPathBreaksPartialLockRing(t *testing.T) {
	txn1 := []byte("txn1")
	txn2 := []byte("txn2")
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			owner := s[0]
			origin := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			// Pin the lock table to s1, then use s2 as the remote origin.
			mustAddTestLock(t, ctx, owner, tableID, []byte("pin"), [][]byte{{0}}, pb.Granularity_Row)
			require.NoError(t, owner.Unlock(ctx, []byte("pin"), timestamp.Timestamp{}))

			row1 := []byte{1}
			row2 := []byte{2}
			opt := newTestRowExclusiveOptions()

			mustAddTestLock(t, ctx, origin, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)
			mustAddTestLock(t, ctx, origin, tableID, txn2, [][]byte{row2}, pb.Granularity_Row)

			errC := make(chan error, 1)
			go func() {
				_, err := origin.Lock(ctx, tableID, [][]byte{row2}, txn1, opt)
				errC <- err
			}()
			require.NoError(t, WaitWaiters(owner, 0, tableID, row2, 1))

			_, err := origin.Lock(ctx, tableID, [][]byte{row1}, txn2, opt)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected), "got %v", err)
			require.NoError(t, origin.Unlock(ctx, txn2, timestamp.Timestamp{}))

			require.NoError(t, <-errC)
			require.NoError(t, origin.Unlock(ctx, txn1, timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			cfg.TxnIterFunc = func(fn func([]byte) bool) {
				fn(txn1)
				fn(txn2)
			}
		},
	)
}

func TestRemoteLockTransactionRejectionsReachCaller(t *testing.T) {
	forwardedTxn := []byte("forwarded-deadlock-victim")
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"source", "owner"},
		10*time.Second,
		func(alloc *lockTableAllocator, services []*service) {
			source, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestResponseTimeout)
			defer cancel()

			const tableID = 10
			remoteTxn := []byte("remote-deadlock-victim")
			missingTxn := []byte("missing-forwarded-txn")
			forwardedRow, remoteRow, rejectedRow := []byte{1}, []byte{2}, []byte{3}
			options := newTestRowExclusiveOptions()
			forwardOptions := options
			forwardOptions.ForwardTo = owner.serviceID

			unlock := func(s *service, txnID, row []byte) {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), rpcTestResponseTimeout)
				defer cancel()
				assert.NoError(t, s.Unlock(cleanupCtx, txnID, timestamp.Timestamp{}))
				_, held, err := owner.GetLockHolder(cleanupCtx, tableID, row, options)
				assert.NoError(t, err)
				assert.False(t, held, "transaction %q still holds its row after unlock", txnID)
			}

			bound, err := owner.Lock(ctx, tableID, [][]byte{forwardedRow}, forwardedTxn, options)
			require.NoError(t, err)
			defer unlock(owner, forwardedTxn, forwardedRow)
			require.Equal(t, owner.serviceID, bound.LockedOn.ServiceID)

			remote := mustAddTestLockWithBackendRetry(t, ctx, source, tableID, remoteTxn, [][]byte{remoteRow}, pb.Granularity_Row)
			defer unlock(source, remoteTxn, remoteRow)
			expected := bound.LockedOn
			expected.SourceEpoch = alloc.getServiceBinds(source.serviceID).sourceEpoch
			require.NotZero(t, expected.SourceEpoch)
			require.Equal(t, expected, remote.LockedOn)

			// Deliver the same abort notification sent by the deadlock detector
			// before each victim's next lock request reaches the owner.
			for _, txnID := range [][]byte{remoteTxn, forwardedTxn} {
				ok, err := source.abortRemoteDeadlockTxn(pb.WaitTxn{TxnID: txnID, WaiterAddress: owner.serviceID})
				require.NoError(t, err)
				require.True(t, ok)
			}

			for _, tc := range []struct {
				name    string
				method  pb.Method
				txnID   []byte
				options pb.LockOptions
				want    *moerr.Error
			}{
				{"remote deadlock victim", pb.Method_Lock, remoteTxn, options, ErrDeadLockDetected},
				{"forwarded deadlock victim", pb.Method_ForwardLock, forwardedTxn, forwardOptions, ErrDeadLockDetected},
				{"missing forwarded transaction", pb.Method_ForwardLock, missingTxn, forwardOptions, ErrTxnNotFound},
			} {
				t.Run(tc.name, func(t *testing.T) {
					resp, err := source.remote.client.Send(ctx, &pb.Request{
						Method:    tc.method,
						LockTable: bound.LockedOn,
						Lock: pb.LockRequest{
							TxnID:     tc.txnID,
							ServiceID: source.serviceID,
							Rows:      [][]byte{rejectedRow},
							Options:   tc.options,
						},
					})
					if resp != nil {
						releaseResponse(resp)
					}
					require.EqualError(t, err, tc.want.Error())
					require.True(t, moerr.IsMoErrCode(err, tc.want.ErrorCode()), "got %v", err)
					_, held, err := owner.GetLockHolder(ctx, tableID, rejectedRow, options)
					require.NoError(t, err)
					require.False(t, held)
				})
			}
			require.Nil(t, owner.activeTxnHolder.getActiveTxn(missingTxn, false, ""))
			for _, heldLock := range []struct{ row, txnID []byte }{
				{forwardedRow, forwardedTxn},
				{remoteRow, remoteTxn},
			} {
				holder, held, err := owner.GetLockHolder(ctx, tableID, heldLock.row, options)
				require.NoError(t, err)
				require.True(t, held)
				require.Equal(t, heldLock.txnID, holder.TxnID)
			}
		},
		func(cfg *Config) {
			if cfg.ServiceID == "owner" {
				cfg.ForwardedLockAdmission = func(id []byte) bool { return bytes.Equal(id, forwardedTxn) }
			}
		},
	)
}

func TestRemoteLockOwnerWaitTimeoutReturnsDedicatedError(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			owner := s[0]
			origin := s[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}
			mustAddTestLock(t, ctx, owner, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)

			opt := newTestRowExclusiveOptions()
			opt.LockWaitTimeout = 0
			start := time.Now()
			_, err := origin.Lock(ctx, tableID, [][]byte{row1}, txn2, opt)
			elapsed := time.Since(start)

			require.True(t, moerr.IsMoErrCode(err, moerr.ErrRemoteLockWaitTimeout), "got %v", err)
			require.GreaterOrEqual(t, elapsed, 100*time.Millisecond)
			require.Less(t, elapsed, 2*time.Second)
			require.NoError(t, origin.Unlock(ctx, txn2, timestamp.Timestamp{}))
			require.NoError(t, owner.Unlock(ctx, txn1, timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			cfg.RemoteLockOwnerWaitTimeout = &toml.Duration{Duration: 100 * time.Millisecond}
		},
	)
}

// TestRemoteLockWaitTimeout_ReturnsLockTimeout ensures that in a multi-CN
// deployment, when txn2 on a remote CN waits on a lock held by txn1 on the
// lock-table owner CN, txn2 receives ErrLockTimeout (lock timeout) after
// LockWaitTimeout elapses, NOT a retryable connectivity/backend error.
//
// Before the fix, the client-side RPC deadline was set to exactly
// LockWaitTimeout. The lock-table owner started its own wait budget only
// after receiving the RPC, so the client deadline could fire before the
// owner returned ErrLockTimeout.  When that happened the client saw a
// retryable error instead of lock-timeout.
func TestRemoteLockWaitTimeout_ReturnsLockTimeout(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			l1 := s[0] // lock-table owner
			l2 := s[1] // remote CN
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			row1 := []byte{1}

			// txn1 acquires and holds the lock on the owner.
			mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)

			// txn2 on the remote CN tries to lock the same row with a 1-second
			// LockWaitTimeout.
			opt := pb.LockOptions{
				Granularity:     pb.Granularity_Row,
				Mode:            pb.LockMode_Exclusive,
				Policy:          pb.WaitPolicy_Wait,
				LockWaitTimeout: 1, // 1 second
			}

			start := time.Now()
			_, err := l2.Lock(ctx, tableID, [][]byte{row1}, txn2, opt)
			elapsed := time.Since(start)

			require.Error(t, err)
			// Must receive lock-timeout, not connectivity/backend error.
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout),
				"expected ErrLockWaitTimeout, got %v", err)
			require.Contains(t, err.Error(), "Lock wait timeout exceeded",
				"expected lock timeout message, got %v", err)
			require.GreaterOrEqual(t, elapsed, time.Second,
				"should have waited at least LockWaitTimeout")
			// With the lazy check interval at 50ms in tests, the async timeout
			// should be detected very close to LockWaitTimeout.  Allow a
			// generous upper bound to absorb scheduling jitter.
			require.Less(t, elapsed, 5*time.Second,
				"should not wait beyond LockWaitTimeout + check interval")
		},
	)
}

func TestCrossCNDeadlockBeforeLazyCheck(t *testing.T) {
	t.Run("direct", func(t *testing.T) { testPromptCrossCNDeadlock(t, false, nil) })
	t.Run("requeued", func(t *testing.T) { testPromptCrossCNDeadlock(t, true, nil) })
	t.Run("transient-fetch-error", func(t *testing.T) {
		testPromptCrossCNDeadlock(t, false, func(d *detector) {
			d.edgeService = unknownWaitEdges{d.edgeService}
			fetch := d.waitTxnsFetchFunc
			var failed atomic.Bool
			d.waitTxnsFetchFunc = func(ctx context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				if failed.CompareAndSwap(false, true) {
					return false, context.DeadlineExceeded
				}
				return fetch(ctx, txn, w)
			}
		})
	})
}

func testPromptCrossCNDeadlock(t *testing.T, requeue bool, configure func(*detector)) {
	defer defaultLazyCheckDuration.Store(defaultLazyCheckDuration.Load())
	ids := [][]byte{[]byte("t1"), []byte("t2")}
	if requeue {
		ids = append(ids, []byte("gate1"), []byte("gate2"))
	}
	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2"}, 10*time.Second,
		func(_ *lockTableAllocator, s []*service) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if configure != nil {
				for _, svc := range s {
					configure(svc.deadlockDetector)
				}
			}
			rows := [][]byte{{2}}
			tables := []uint64{10, 20}
			// Each transaction owns its first table locally and waits remotely on the other.
			var wg sync.WaitGroup
			released := -1
			for i, id := range ids[:2] {
				mustAddTestLock(t, ctx, s[i], tables[i], id, rows, pb.Granularity_Row)
				defer func() {
					if i != released {
						s[i].Unlock(ctx, id, timestamp.Timestamp{})
					}
				}()
			}
			waitCtx, cancelWait := context.WithCancel(ctx)
			defer wg.Wait()
			defer cancelWait()
			type result struct {
				index int
				err   error
			}
			done := make(chan result, 2)
			var advance func()
			if requeue {
				// Block both requests on row 1 before they reach the cycle on row 2.
				rows = [][]byte{{1}, {2}}
				for i := range 2 {
					mustAddTestLock(t, ctx, s[i], tables[i], ids[i+2], rows[:1], pb.Granularity_Row)
				}
				resume := make(chan struct{})
				release := sync.OnceFunc(func() { close(resume) })
				defer release()
				var fetched, submitted [2]chan struct{}
				for i, svc := range s {
					fetched[i], submitted[i] = pauseFirstGraphRead(svc.deadlockDetector, ids[i], resume)
				}
				advance = func() {
					// Keep both old traversals active until both new edges reach enqueue.
					for _, ch := range fetched {
						select {
						case <-ch:
						case <-ctx.Done():
							t.Fatal("first graph read timed out")
						}
					}
					for i := range 2 {
						require.NoError(t, s[i].Unlock(ctx, ids[i+2], timestamp.Timestamp{}))
					}
					for _, ch := range submitted {
						select {
						case <-ch:
						case <-ctx.Done():
							t.Fatal("second wait was not submitted")
						}
					}
					release()
				}
			}
			start := time.Now()
			for i, id := range ids[:2] {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := s[i].Lock(waitCtx, tables[1-i], rows, id, newTestRowExclusiveOptions())
					done <- result{i, err}
				}()
			}
			if advance != nil {
				advance()
			}
			select {
			case victim := <-done:
				t.Logf("victim after %v", time.Since(start))
				require.Less(t, time.Since(start), 2*time.Second)
				require.True(t, moerr.IsMoErrCode(victim.err, moerr.ErrDeadLockDetected), "got %v", victim.err)
				require.NoError(t, s[victim.index].Unlock(ctx, ids[victim.index], timestamp.Timestamp{}))
				released = victim.index
			case <-time.After(2 * time.Second):
				t.Fatal("cross-CN cycle did not resolve before lazy detection")
			}
			select {
			case survivor := <-done:
				require.NoError(t, survivor.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}, func(cfg *Config) {
			// The test harness otherwise shortens the production sweep to 50 ms.
			defaultLazyCheckDuration.Store(5 * time.Second)
			cfg.TxnIterFunc = func(fn func([]byte) bool) {
				for _, id := range ids {
					if !fn(id) {
						return
					}
				}
			}
		})
}

// Hold the old graph snapshot until the new row's holder reaches enqueue.
func pauseFirstGraphRead(d *detector, holderID []byte, resume <-chan struct{}) (chan struct{}, chan struct{}) {
	fetched, submitted := make(chan struct{}), make(chan struct{})
	d.edgeService = unknownWaitEdges{d.edgeService}
	fetch := d.waitTxnsFetchFunc
	var first atomic.Bool
	d.waitTxnsFetchFunc = func(c context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
		ok, err := fetch(c, txn, w)
		if first.CompareAndSwap(false, true) {
			close(fetched)
			select {
			case <-resume:
			case <-c.Done():
			}
		}
		return ok, err
	}
	notify := sync.OnceFunc(func() { close(submitted) })
	d.mu.Lock()
	d.mu.preCheckFunc = func(holder []byte, _ pb.WaitTxn) error {
		if bytes.Equal(holder, holderID) {
			notify()
		}
		return nil
	}
	d.mu.Unlock()

	return fetched, submitted
}
