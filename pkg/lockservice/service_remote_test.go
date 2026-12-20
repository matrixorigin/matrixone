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
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLockProtocolCapabilitiesFollowProtocolVersion(t *testing.T) {
	moruntime.RunTest("", func(rt moruntime.Runtime) {
		value, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
		require.True(t, ok)
		defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, value)

		// v27 belongs to ASOF JOIN and must not accidentally enable the lock
		// capability introduced by this PR.
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion27)
		require.False(t, supportsLockProtocolV28(""))
		err := checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_GetTxnWaitingListOnLockTable,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion28)
		require.True(t, supportsLockProtocolV28(""))
		require.False(t, supportsLockProtocolV31(""))
		err = checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_BatchUnlock,
		})
		require.Error(t, err)

		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion30)
		require.True(t, supportsLockProtocolV28(""))
		require.False(t, supportsLockProtocolV31(""))
		err = checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_BatchUnlock,
		})
		require.Error(t, err)

		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion31)
		require.True(t, supportsLockProtocolV28(""))
		require.True(t, supportsLockProtocolV31(""))
		require.False(t, supportsLockProtocolV99(""))
		require.NoError(t, checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_BatchUnlock,
		}))
		err = checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_LockWriterFair,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion98)
		require.False(t, supportsLockProtocolV99(""))
		err = checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_LockWriterFair,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion99)
		require.True(t, supportsLockProtocolV99(""))
		require.NoError(t, checkMethodVersion(context.Background(), "", &pb.Request{
			Method: pb.Method_LockWriterFair,
		}))
		for _, version := range []int64{defines.MORPCVersion99, defines.MORPCVersion100, defines.MORPCVersion101, defines.MORPCVersion102, defines.MORPCVersion103, defines.MORPCVersion104} {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
			for _, method := range []pb.Method{pb.Method_BeginDrain, pb.Method_QueryDrain} {
				err := checkMethodVersion(context.Background(), "", &pb.Request{Method: method})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
			}
		}
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion105)
		for _, method := range []pb.Method{pb.Method_BeginDrain, pb.Method_QueryDrain} {
			require.NoError(t, checkMethodVersion(context.Background(), "", &pb.Request{Method: method}))
		}

		// Protocols through v122 predate nonblocking lock admission.
		for _, version := range []int64{defines.MORPCVersion113, defines.MORPCVersion114, defines.MORPCVersion115, defines.MORPCVersion116, defines.MORPCVersion117, defines.MORPCVersion118, defines.MORPCVersion119, defines.MORPCVersion120, defines.MORPCVersion121, defines.MORPCVersion122} {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
			require.False(t, supportsNonblockingLockProtocol(""))
			for _, method := range []pb.Method{pb.Method_TryLock, pb.Method_ForwardTryLock} {
				err := checkMethodVersion(context.Background(), "", &pb.Request{Method: method})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported),
					"old protocol peers must reject nonblocking lock admission before dispatch")
			}
		}
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion123)
		require.True(t, supportsNonblockingLockProtocol(""))
		for _, method := range []pb.Method{pb.Method_TryLock, pb.Method_ForwardTryLock} {
			require.NoError(t, checkMethodVersion(context.Background(), "", &pb.Request{Method: method}))
		}

		s := &service{
			serviceID: "",
			cfg: Config{
				EnableRemoteLocalProxy: true,
			},
			logger: getLogger(""),
		}
		bind := pb.LockTable{
			Group:     0,
			Table:     26711,
			ServiceID: "remote-owner",
			Valid:     true,
		}

		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion27)
		legacy := s.createLockTableByBind(bind)
		require.IsType(t, &remoteLockTable{}, legacy,
			"mixed versions must not create table-scoped proxy handoffs")

		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion31)
		negotiated := s.createLockTableByBind(bind)
		require.IsType(t, &localLockTableProxy{}, negotiated)
	})
}

func TestOwnerLocalSnapshotRejectsTablesOwnedByAnotherService(t *testing.T) {
	s := &service{serviceID: "snapshot-owner"}
	s.tableGroups = &lockTableHolders{
		service: s.serviceID,
		logger:  getLogger(""),
		holders: map[uint32]*lockTableHolder{},
	}
	remote := &remoteLockTable{bind: pb.LockTable{
		Group:     1,
		Table:     26710,
		ServiceID: "other-owner",
		Valid:     true,
	}}
	s.tableGroups.set(1, 26710, remote)

	l, err := s.getOwnerLocalSnapshotLockTable(context.Background(), 1, 26710)
	require.ErrorIs(t, err, ErrLockTableBindChanged)
	require.Nil(t, l)

	remote.bind.ServiceID = s.serviceID
	l, err = s.getOwnerLocalSnapshotLockTable(context.Background(), 1, 26710)
	require.Error(t, err)
	require.Nil(t, l)
}

type bindResponseClient struct {
	Client
	send func(context.Context, *pb.Request) (*pb.Response, error)
}

func (c *bindResponseClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	return c.send(ctx, req)
}

func TestGetBindResponseValidation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sharding pb.Sharding
		change   func(*pb.LockTable)
		invalid  bool
	}{
		{"invalid", pb.Sharding_None, func(b *pb.LockTable) { b.Valid = false }, true},
		{"empty-owner", pb.Sharding_None, func(b *pb.LockTable) { b.ServiceID = "" }, true},
		{"wrong-group", pb.Sharding_None, func(b *pb.LockTable) { b.Group++ }, true},
		{"wrong-table", pb.Sharding_None, func(b *pb.LockTable) { b.Table++ }, true},
		{"local-owner", pb.Sharding_None, func(b *pb.LockTable) { b.ServiceID = "requester" }, false},
		{"remote-owner", pb.Sharding_None, func(*pb.LockTable) {}, false},
		{"row-shard", pb.Sharding_ByRow, func(*pb.LockTable) {}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const group = uint32(2)
			const originTable = uint64(42)
			table := originTable
			if tc.sharding == pb.Sharding_ByRow {
				table = ShardingByRow([]byte("key"))
			}
			expected := pb.LockTable{Group: group, Table: table, OriginTable: originTable,
				Sharding: tc.sharding, ServiceID: "owner", Valid: true}
			tc.change(&expected)
			client := &bindResponseClient{send: func(_ context.Context, req *pb.Request) (*pb.Response, error) {
				require.Equal(t, group, req.GetBind.Group)
				require.Equal(t, table, req.GetBind.Table)
				require.Equal(t, originTable, req.GetBind.OriginTable)
				require.Equal(t, tc.sharding, req.GetBind.Sharding)
				resp := acquireResponse()
				resp.GetBind.LockTable = expected
				resp.GetBind.AllocatorID, resp.GetBind.AllocatorVersion = "allocator", 1
				return resp, nil
			}}
			bind, allocator, err := getLockTableBindWithContext(context.Background(), client,
				group, table, originTable, "requester", tc.sharding)
			if tc.invalid {
				require.ErrorIs(t, err, ErrLockTableBindChanged)
				require.Equal(t, pb.LockTable{}, bind)
				require.Equal(t, allocatorState{}, allocator)
			} else {
				require.NoError(t, err)
				require.Equal(t, expected, bind)
				require.Equal(t, allocatorState{id: "allocator", version: 1}, allocator)
			}
		})
	}
}

// Done is evaluated when the waiter reaches its allocation-channel select.
// Observe that phase without sleeps or an extra production hook.
type bindAllocationWaitContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *bindAllocationWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestGetBindInvalidResponseReleasesAllocation(t *testing.T) {
	moruntime.RunTest("", func(_ moruntime.Runtime) {
		const table = uint64(42)
		logger := getLogger("")
		s := &service{serviceID: "requester", logger: logger}
		s.tableGroups = &lockTableHolders{service: s.serviceID, logger: logger,
			holders: make(map[uint32]*lockTableHolder)}
		s.mu.allocating = make(map[uint32]map[uint64]chan struct{})
		entered, resume := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		s.remote.client = &bindResponseClient{send: func(ctx context.Context, _ *pb.Request) (*pb.Response, error) {
			if calls.Add(1) == 1 {
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return acquireResponse(), nil
			}
			resp := acquireResponse()
			resp.GetBind.LockTable = pb.LockTable{Table: table, OriginTable: table, Valid: true, ServiceID: "remote"}
			return resp, nil
		}}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done, waiterDone := make(chan struct{}), make(chan struct{})
		var release sync.Once
		var allocationErr, waiterErr error
		var allocated, waited lockTable
		waiterStarted := false
		defer func() {
			release.Do(func() { close(resume) })
			cancel()
			<-done
			if waiterStarted {
				<-waiterDone
			}
		}()
		go func() {
			defer close(done)
			allocated, allocationErr = s.getLockTableWithCreateContext(ctx, 0, table, nil, pb.Sharding_None)
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("allocator request did not start")
		}
		allocation := s.getAllocatingC(0, table, false)
		require.NotNil(t, allocation)
		waiterStarted = true
		waitCtx := &bindAllocationWaitContext{Context: ctx, entered: make(chan struct{})}
		go func() {
			defer close(waiterDone)
			waited, waiterErr = s.waitLockTableBindWithContext(waitCtx, 0, table, false)
		}()
		select {
		case <-waitCtx.entered:
		case <-ctx.Done():
			t.Fatal("waiter did not reach allocation barrier")
		}
		release.Do(func() { close(resume) })
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("invalid bind did not release requester")
		}
		select {
		case <-waiterDone:
		case <-ctx.Done():
			t.Fatal("invalid bind did not release waiter")
		}
		require.ErrorIs(t, allocationErr, ErrLockTableBindChanged)
		require.Nil(t, allocated)
		require.NoError(t, waiterErr)
		require.Nil(t, waited)
		require.Nil(t, s.tableGroups.get(0, table))
		require.Nil(t, s.getAllocatingC(0, table, false))
		select {
		case <-allocation:
		default:
			t.Fatal("allocation channel was not closed")
		}
		recovered, err := s.getLockTableWithCreateContext(ctx, 0, table, nil, pb.Sharding_None)
		require.NoError(t, err)
		require.NotNil(t, recovered)
		defer recovered.close(closeReasonServiceClose)
		require.Equal(t, "remote", recovered.getBind().ServiceID)
		require.Same(t, recovered, s.tableGroups.get(0, table))
		require.Nil(t, s.getAllocatingC(0, table, false))
		require.Equal(t, int32(2), calls.Load())
	})
}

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
			ok, err = txn.fetchWhoWaitingMe(
				context.Background(),
				holderService.serviceID,
				holderTxn,
				func(waitTxn pb.WaitTxn, waiterAddress string) bool {
					waitingTxnIDs = append(waitingTxnIDs, waitTxn.TxnID)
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
			cfg.TxnIterFunc = newTestTxnIterFunc(holderTxn, activeWaiterTxn)
		},
	)
}

func TestOwnerLocalSnapshotsDoNotCrossSaturateWaitingListWorkers(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"snapshot-origin-a", "snapshot-origin-b"},
		func(_ *lockTableAllocator, services []*service) {
			a := services[0]
			b := services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			type remoteTxn struct {
				origin *service
				caller *service
				id     []byte
			}
			txns := make([]remoteTxn, 0, 2*fetchWhoWaitingListTaskCount)
			for idx := 0; idx < fetchWhoWaitingListTaskCount; idx++ {
				tableOnA := uint64(26800 + idx)
				seedA := []byte(fmt.Sprintf("seed-a-%d", idx))
				rowA := []byte(fmt.Sprintf("row-a-%d", idx))
				_, err := a.Lock(ctx, tableOnA, [][]byte{rowA}, seedA, newTestRowExclusiveOptions())
				require.NoError(t, err)
				require.NoError(t, a.Unlock(ctx, seedA, timestamp.Timestamp{}))
				originBTxn := []byte(fmt.Sprintf("origin-b-%d", idx))
				_, err = b.Lock(ctx, tableOnA, [][]byte{rowA}, originBTxn, newTestRowExclusiveOptions())
				require.NoError(t, err)
				txns = append(txns, remoteTxn{origin: b, caller: a, id: originBTxn})

				tableOnB := uint64(26900 + idx)
				seedB := []byte(fmt.Sprintf("seed-b-%d", idx))
				rowB := []byte(fmt.Sprintf("row-b-%d", idx))
				_, err = b.Lock(ctx, tableOnB, [][]byte{rowB}, seedB, newTestRowExclusiveOptions())
				require.NoError(t, err)
				require.NoError(t, b.Unlock(ctx, seedB, timestamp.Timestamp{}))
				originATxn := []byte(fmt.Sprintf("origin-a-%d", idx))
				_, err = a.Lock(ctx, tableOnB, [][]byte{rowB}, originATxn, newTestRowExclusiveOptions())
				require.NoError(t, err)
				txns = append(txns, remoteTxn{origin: a, caller: b, id: originATxn})
			}

			for _, value := range txns {
				txn := value.origin.activeTxnHolder.getActiveTxn(value.id, false, "")
				require.NotNil(t, txn)
				txn.RLock()
				negotiated := false
				for _, holder := range txn.lockHolders {
					if len(holder.ownerLocalWaitSnapshots()) > 0 {
						negotiated = true
						break
					}
				}
				txn.RUnlock()
				require.True(t, negotiated,
					"test requires the v28 owner-local capability")
			}

			start := make(chan struct{})
			results := make(chan error, len(txns))
			for _, value := range txns {
				go func() {
					<-start
					_, err := value.caller.getTxnWaitingListOnRemote(
						ctx,
						value.id,
						value.origin.serviceID,
					)
					results <- err
				}()
			}
			close(start)
			for range txns {
				select {
				case err := <-results:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatalf("cross-owner snapshots saturated the waiting-list workers: %v", ctx.Err())
				}
			}

			for _, value := range txns {
				require.NoError(t, value.origin.Unlock(ctx, value.id, timestamp.Timestamp{}))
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

func TestKeepRemoteLockRejectsRequestRoutedToReplacementCN(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"replacement-cn"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			bind := pb.LockTable{
				Group:       0,
				Table:       27707,
				OriginTable: 27707,
				ServiceID:   getServiceIdentifier("departed-cn", 1),
				Version:     1,
				Valid:       true,
			}
			require.NotEqual(t,
				getUUIDFromServiceIdentifier(s.serviceID),
				getUUIDFromServiceIdentifier(bind.ServiceID))
			s.tableGroups.set(bind.Group, bind.Table, s.createLockTableByBind(bind))

			req := &pb.Request{
				Method:    pb.Method_KeepRemoteLock,
				LockTable: bind,
			}
			req.KeepRemoteLock.ServiceID = "source-cn"
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: context.Background()}

			s.handleKeepRemoteLock(context.Background(), nil, req, resp, cs)

			require.True(t, cs.writeCalled)
			require.True(t,
				moerr.IsMoErrCode(resp.UnwrapError(), moerr.ErrLockTableBindChanged))
			require.False(t, s.activeTxnHolder.hasRemoteLockBind(
				req.KeepRemoteLock.ServiceID, bind, time.Hour))
		},
	)
}

func TestKeepRemoteLockNotFoundCanRecoverSameBind(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"owner"},
		func(alloc *lockTableAllocator, services []*service) {
			s := services[0]
			const table = uint64(27709)
			bind := alloc.Get(
				s.serviceID,
				0,
				table,
				table,
				pb.Sharding_None,
			)
			req := &pb.Request{
				Method:    pb.Method_KeepRemoteLock,
				LockTable: bind,
			}
			req.KeepRemoteLock.ServiceID = "source"

			alloc.server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					_ *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession,
				) {
					writeResponse(
						alloc.logger,
						cancel,
						resp,
						moerr.NewInternalErrorNoCtx("transient allocator failure"),
						cs,
					)
				})

			resp := acquireResponse()
			cs := &testClientSession{ctx: context.Background()}
			s.handleKeepRemoteLock(context.Background(), nil, req, resp, cs)
			require.True(t, cs.writeCalled)
			require.True(t,
				moerr.IsMoErrCode(resp.UnwrapError(), moerr.ErrLockTableNotFound))
			require.Nil(t, s.tableGroups.get(bind.Group, bind.Table))
			releaseResponse(resp)

			alloc.server.RegisterMethodHandler(pb.Method_GetBind, alloc.handleGetBind)
			resp = acquireResponse()
			defer releaseResponse(resp)
			cs = &testClientSession{ctx: context.Background()}
			s.handleKeepRemoteLock(context.Background(), nil, req, resp, cs)
			require.True(t, cs.writeCalled)
			require.NoError(t, resp.UnwrapError())
			require.Equal(t, bind, s.tableGroups.get(bind.Group, bind.Table).getBind())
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
			res := mustAddTestLock(t, ctx, l2, 1, txn2, [][]byte{row2}, pb.Granularity_Row)
			require.False(t, res.Timestamp.IsEmpty())
			require.False(t, res.HasConflict)
			require.False(t, res.HasPrevCommit)
			require.True(t, res.NewLockAdd)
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
			held := mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)
			commitTS := held.Timestamp.Next()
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
				assert.Equal(t, commitTS, res.Timestamp)
				assert.True(t, res.HasConflict)
				assert.True(t, res.HasPrevCommit)
				assert.True(t, res.NewLockAdd)
			}()
			waitWaiters(t, l1, tableID, row1, 1)
			require.NoError(t, l1.Unlock(
				ctx,
				txn1,
				commitTS))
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
			held := mustAddTestLock(t, ctx, l1, tableID, txn1, [][]byte{row1}, pb.Granularity_Row)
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
				// Aborting the holder preserves the lock table's committed watermark.
				assert.Equal(t, held.Timestamp, res.Timestamp)
				assert.True(t, res.HasConflict)
				assert.True(t, res.HasPrevCommit)
				assert.True(t, res.NewLockAdd)
			}()
			waitWaiters(t, l1, tableID, row1, 1)
			require.NoError(t, l1.Unlock(ctx, txn1, timestamp.Timestamp{}))
			<-c
		},
	)
}

func TestHandleForwardLockRejectsWhenServiceCannotLock(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			s.setStatus(pb.Status_ServiceCanRestart)
			options := newTestRowExclusiveOptions()
			options.ForwardTo = s.serviceID

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: pb.LockTable{Table: 10},
				Lock: pb.LockRequest{
					TxnID:     []byte("txn1"),
					ServiceID: "remote-service",
					Rows:      [][]byte{{1}},
					Options:   options,
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: context.Background()}

			s.handleForwardLock(context.Background(), nil, req, resp, cs)
			require.True(t, cs.writeCalled)
			require.False(t, cs.closeCalled)
			require.True(t, moerr.IsMoErrCode(resp.UnwrapError(), moerr.ErrRetryForCNRollingRestart))
		},
	)
}

func TestHandleForwardLockRejectsStaleTargetIncarnation(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx := context.Background()
			const tableID = uint64(24921)
			row := []byte{1}
			_, err := s.getLockTableWithCreate(ctx, 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			l := s.tableGroups.get(0, tableID)
			require.NotNil(t, l)

			staleTarget := getServiceIdentifier(getUUIDFromServiceIdentifier(s.serviceID), 1)
			require.NotEqual(t, s.serviceID, staleTarget)
			require.Equal(t,
				getUUIDFromServiceIdentifier(s.serviceID),
				getUUIDFromServiceIdentifier(staleTarget))
			options := newTestRowExclusiveOptions()
			options.ForwardTo = staleTarget
			txnID := []byte("stale-forward-target")
			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: l.getBind(),
				Lock: pb.LockRequest{
					TxnID:     txnID,
					ServiceID: "mirror-service",
					Rows:      [][]byte{row},
					Options:   options,
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			cs := &testClientSession{ctx: ctx}

			s.handleForwardLock(ctx, nil, req, resp, cs)

			require.True(t, cs.writeCalled)
			require.True(t,
				moerr.IsMoErrCode(resp.UnwrapError(), moerr.ErrRetryForCNRollingRestart))
			require.False(t, s.activeTxnHolder.hasActiveTxn(txnID))
			require.Empty(t, s.collectRemoteLockBinds(nil))
			_, ok, err := l.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.False(t, ok)
			s.mu.Lock()
			lockAdmissions := s.mu.lockAdmissions
			s.mu.Unlock()
			require.Zero(t, lockAdmissions)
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
			options := newTestRowExclusiveOptions()
			options.ForwardTo = s.serviceID

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: bind,
				Lock: pb.LockRequest{
					TxnID:     []byte("forward-waiting-bind"),
					ServiceID: "remote-service",
					Rows:      [][]byte{{1}},
					Options:   options,
				},
			}
			resp := acquireResponse()
			defer releaseResponse(resp)
			// Service-close cancellation is orthogonal to this test's bind
			// allocation wait. Disable the wrapper so the parent context's Done
			// call is the actual wait select below.
			serviceCtx := s.lifecycle.ctx
			s.lifecycle.Lock()
			s.lifecycle.ctx = nil
			s.lifecycle.Unlock()
			defer func() {
				s.lifecycle.Lock()
				s.lifecycle.ctx = serviceCtx
				s.lifecycle.Unlock()
			}()
			// The default safety ceiling derives another context before table
			// lookup. Disable it here so the barrier below observes the real
			// allocation wait rather than context construction.
			maxLockWaitDuration := s.cfg.MaxLockWaitDuration.Duration
			s.cfg.MaxLockWaitDuration.Duration = 0
			defer func() {
				s.cfg.MaxLockWaitDuration.Duration = maxLockWaitDuration
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			waitCtx := &bindAllocationWaitContext{
				Context: ctx,
				entered: make(chan struct{}),
			}
			cs := &testClientSession{ctx: ctx}

			done := make(chan struct{})
			var releaseWait sync.Once
			releaseAllocation := func() {
				s.mu.Lock()
				delete(s.mu.allocating[group], table)
				s.mu.Unlock()
				releaseWait.Do(func() { close(waitC) })
			}
			defer func() {
				cancel()
				releaseAllocation()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Errorf("forwarded lock did not finish during cleanup")
				}
			}()
			go func() {
				defer close(done)
				s.handleForwardLock(waitCtx, nil, req, resp, cs)
			}()
			select {
			case <-waitCtx.entered:
			case <-ctx.Done():
				t.Fatal("forwarded lock did not reach the bind allocation wait")
			}

			published := make(chan struct{})
			go func() {
				defer close(published)
				s.bindChangeMu.Lock()
				s.tableGroups.set(group, table, s.createLockTableByBind(bind))
				s.bindChangeMu.Unlock()
				releaseAllocation()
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
					bind,
					client,
					s.handleBindChanged,
					s.logger,
				),
			)
			options := newTestRowExclusiveOptions()
			options.ForwardTo = s.serviceID

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: bind,
				Lock: pb.LockRequest{
					TxnID:     []byte("remote-forward-close"),
					ServiceID: "requesting-service",
					Rows:      [][]byte{{1}},
					Options:   options,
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
			options := newTestRowExclusiveOptions()
			options.ForwardTo = s.serviceID

			req := &pb.Request{
				RequestID: 1,
				Method:    pb.Method_ForwardLock,
				LockTable: l.getBind(),
				Lock: pb.LockRequest{
					TxnID:     []byte("async-forward-waiter"),
					ServiceID: "remote-service",
					Rows:      [][]byte{row},
					Options:   options,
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

func TestRemoteLockHandlersRejectReusedSameIDGeneration(t *testing.T) {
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
				func(_ *lockTableAllocator, services []*service) {
					s := services[0]
					tableID := uint64(2670600 + i)
					seedTxn := []byte(fmt.Sprintf("generation-seed-%d", i))
					mustAddTestLock(t, context.Background(), s, tableID, seedTxn,
						[][]byte{{1}}, pb.Granularity_Row)
					require.NoError(t, s.Unlock(
						context.Background(), seedTxn, timestamp.Timestamp{}))

					l := s.tableGroups.get(0, tableID)
					require.NotNil(t, l)
					bind := l.getBind()
					txnID := []byte(fmt.Sprintf("reused-remote-generation-%d", i))
					baseHolder := s.activeTxnHolder
					oldTxn := baseHolder.getActiveTxn(txnID, true, "remote-origin")
					oldGeneration := oldTxn.generation
					hooked := &generationSnapshotHookTxnHolder{
						activeTxnHolder: baseHolder,
						firstCaptured:   make(chan struct{}),
						releaseFirst:    make(chan struct{}),
						captureFree:     true,
					}
					s.activeTxnHolder = hooked
					var releaseOnce sync.Once
					defer func() {
						releaseOnce.Do(func() { close(hooked.releaseFirst) })
						hooked.releaseCapturedTxn()
					}()

					req := &pb.Request{
						RequestID: 1,
						Method:    tc.method,
						LockTable: bind,
						Lock: pb.LockRequest{
							TxnID:     txnID,
							ServiceID: "remote-origin",
							Rows:      [][]byte{{2}},
							Options:   newTestRowExclusiveOptions(),
						},
					}
					if tc.method == pb.Method_ForwardLock {
						req.Lock.Options.ForwardTo = s.serviceID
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
					case <-hooked.firstCaptured:
					case <-time.After(5 * time.Second):
						require.FailNow(t, "remote handler did not capture transaction generation")
					}

					removed := baseHolder.deleteActiveTxn(txnID)
					require.Same(t, oldTxn, removed)
					hooked.freeActiveTxn(removed)
					reused := hooked.reuseCapturedTxn(txnID, s.fsp)
					require.Same(t, oldTxn, reused)
					require.Greater(t, reused.generation, oldGeneration)
					require.True(t, baseHolder.restoreActiveTxn(reused))

					releaseOnce.Do(func() { close(hooked.releaseFirst) })
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						require.FailNow(t, "remote handler did not reject stale generation")
					}
					require.True(t, cs.writeCalled)
					responseErr := resp.UnwrapError()
					require.True(t, moerr.IsMoErrCode(responseErr, moerr.ErrInvalidState))
					require.ErrorContains(t, responseErr, "txn not found")

					current, generation := baseHolder.getActiveTxnWithGeneration(
						txnID, false, "")
					require.Same(t, reused, current)
					require.Equal(t, reused.generation, generation)
					reused.Lock()
					require.Empty(t, reused.lockHolders,
						"stale remote work must not publish locks into the replacement generation")
					require.False(t, reused.closing.Load())
					reused.Unlock()

					require.Same(t, reused, baseHolder.deleteActiveTxn(txnID))
					baseHolder.freeActiveTxn(reused)
				},
			)
		})
	}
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
					if tc.method == pb.Method_ForwardLock {
						options.ForwardTo = s.serviceID
					}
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
		r := hold.mu.dequeue.Front().Value.(*remote)
		assert.Equal(t, "s1", r.id)
		assert.True(t, r.time.After(st))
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
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			[][]byte{{1}},
			newTestRowExclusiveOptions(),
			hold.logger,
		))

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
		require.True(t, txn.bindChanged)
		txn.RUnlock()
	})
}

func TestMapBasedTxnHolderFenceSkipsClosingTransactionsOnly(t *testing.T) {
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
			Group: 0, Table: 24767, ServiceID: "s1", Version: 1, Valid: true,
		}
		closingTxn := hold.getActiveTxn([]byte("closing-bind-refresh"), true, "")
		otherTxn := hold.getActiveTxn([]byte("other-bind-holder"), true, "")
		for _, txn := range []*activeTxn{closingTxn, otherTxn} {
			txn.Lock()
			require.NoError(t, txn.lockAdded(
				bind.Group,
				bind,
				[][]byte{{1}},
				newTestRowExclusiveOptions(),
				hold.logger,
			))
			txn.Unlock()
		}

		closingTxn.Lock()
		closingTxnLocked := true
		defer func() {
			if closingTxnLocked {
				closingTxn.Unlock()
			}
		}()
		closingTxn.closing.Store(true)

		changedBind := bind
		changedBind.Version++
		fenceDone := make(chan int, 1)
		go func() {
			fenceDone <- hold.fenceByBindChanged(changedBind)
		}()
		select {
		case count := <-fenceDone:
			require.Equal(t, 1, count,
				"every affected transaction except the cleanup initiator must be fenced")
		case <-time.After(time.Second):
			t.Fatal("bind refresh waited on its own closing transaction")
		}

		require.False(t, closingTxn.bindChanged)
		closingTxn.Unlock()
		closingTxnLocked = false

		otherTxn.RLock()
		require.True(t, otherTxn.bindChanged)
		otherTxn.RUnlock()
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

func TestExternalTxnLivenessCoversActiveTxnQueriesAndLocalRecovery(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			txnID := []byte("session-level-lock")
			s.cfg.TxnIterFunc = func(func([]byte) bool) {}
			require.NoError(t, s.RegisterExternalTxn(txnID))
			defer s.UnregisterExternalTxn(txnID)

			checkReq := &pb.Request{
				Method: pb.Method_CheckActiveTxn,
				CheckActiveTxn: pb.CheckActiveTxnRequest{
					ServiceID: s.serviceID,
					Txn:       txnID,
				},
			}
			checkResp := acquireResponse()
			defer releaseResponse(checkResp)
			s.handleCheckActiveTxn(
				context.Background(),
				nil,
				checkReq,
				checkResp,
				&testClientSession{ctx: context.Background()},
			)
			require.True(t, checkResp.CheckActiveTxn.Valid)
			require.True(t, checkResp.CheckActiveTxn.Active)

			getReq := &pb.Request{
				Method: pb.Method_GetActiveTxn,
				GetActiveTxn: pb.GetActiveTxnRequest{
					ServiceID: s.serviceID,
				},
			}
			getResp := acquireResponse()
			defer releaseResponse(getResp)
			s.handleGetActiveTxn(
				context.Background(),
				nil,
				getReq,
				getResp,
				&testClientSession{ctx: context.Background()},
			)
			require.True(t, getResp.GetActiveTxn.Valid)
			require.Equal(t, [][]byte{txnID}, getResp.GetActiveTxn.Txn)

			canUnlock, _ := s.canUnlockLocalTxn(txnID)
			require.False(t, canUnlock,
				"local orphan recovery must preserve externally owned lock txns")

			s.UnregisterExternalTxn(txnID)
			checkResp = acquireResponse()
			defer releaseResponse(checkResp)
			s.handleCheckActiveTxn(
				context.Background(),
				nil,
				checkReq,
				checkResp,
				&testClientSession{ctx: context.Background()},
			)
			require.True(t, checkResp.CheckActiveTxn.Valid)
			require.False(t, checkResp.CheckActiveTxn.Active)
		},
	)
}

func TestExternalTxnLivenessIsClearedOnServiceClose(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			txnID := []byte("session-level-lock")
			require.NoError(t, s.RegisterExternalTxn(txnID))
			require.True(t, s.externalTxns.contains(txnID))

			require.NoError(t, s.Close())
			require.False(t, s.externalTxns.contains(txnID))
			require.Error(t, s.RegisterExternalTxn(txnID))
			require.Error(t, s.RegisterExternalTxn(nil))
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
		for e := hold.mu.dequeue.Front(); e != nil; e = e.Next() {
			ids = append(ids, e.Value.(*remote).id)
		}
		assert.Equal(t, []string{"s1", "s2"}, ids)

		hold.keepRemoteActiveTxn("s1")
		ids = ids[:0]
		for e := hold.mu.dequeue.Front(); e != nil; e = e.Next() {
			ids = append(ids, e.Value.(*remote).id)
		}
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
			require.NoError(t, l2.UnlockWithContext(ctx, txnID2, timestamp.Timestamp{}))
			require.False(t, l1.activeTxnHolder.hasActiveTxn(txnID2),
				"unlock must close the owner ledger recorded on the old bind generation")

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

			// The stale backend may fail at write before detecting owner shutdown.
			remote := l2.tableGroups.get(0, table).(*remoteLockTable)
			failed := &failOnceSendClient{
				Client: remote.client, method: pb.Method_Unlock,
				err: &net.OpError{Op: "write", Net: "unix", Err: syscall.EPIPE},
			}
			remote.client = failed

			txnID2 := []byte("txn2")
			require.NoError(t, l2.Unlock(ctx, txnID2, timestamp.Timestamp{}))
			require.True(t, failed.failed.Load(), "injected write failure was not exercised")
			require.Nil(t, l2.activeTxnHolder.getActiveTxn(txnID2, false, ""))
			// Cleanup observes the retired generation without creating a new
			// local owner. Actual acquisition owns replacement allocation.
			require.Nil(t, l2.tableGroups.get(0, table))
			require.False(t, alloc.lookupBind(pb.GetBindRequest{Table: table}).Valid)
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

func TestLockWithBindNotFound(t *testing.T) {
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
				Version:     alloc.version + 1,
				OriginTable: table,
			})

			txnID2 := []byte("txn2")
			_, err := l2.Lock(ctx, table, [][]byte{{3}}, txnID2, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			// After bind changed, handleError updates the bind and returns ErrLockTableBindChanged
			// to signal that the caller should retry with the new bind
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			txnID3 := []byte("txn3")
			lockCtx, cancel := context.WithTimeout(ctx, time.Millisecond*200)
			defer cancel()
			_, err = l2.Lock(lockCtx, table, [][]byte{{3}}, txnID3, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			checkBind(
				t,
				pb.LockTable{ServiceID: l1.serviceID, Version: alloc.version, Table: table, OriginTable: table, Valid: true, AllocatorID: alloc.allocatorID},
				l2)

			require.NoError(t, l2.Unlock(ctx, txnID3, timestamp.Timestamp{}))
			require.NoError(t, l2.Unlock(ctx, txnID2, timestamp.Timestamp{}))
		},
	)
}

func TestUnlockWithBindNotFound(t *testing.T) {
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
			l2.Unlock(ctx, txnID2, timestamp.Timestamp{})

			checkBind(
				t,
				pb.LockTable{Table: table, ServiceID: l3.serviceID, Valid: true, Version: alloc.version, OriginTable: table},
				l2)
		},
	)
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

func TestInactiveRemoteRouteCacheDoesNotDriveHeartbeat(t *testing.T) {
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
			require.Empty(t, s2.collectRemoteLockBinds(nil))
			keeper := s2.remote.keeper.(*lockTableKeeper)
			require.NoError(t, keeper.Close())

			// remove s1
			clusterservice.GetMOCluster(s1.GetConfig().ServiceID).RemoveCN("s1")
			clusterservice.GetMOCluster(s2.GetConfig().ServiceID).RemoveCN("s1")
			futures, binds := keeper.doKeepRemoteLock(context.Background(), nil, nil)
			require.Empty(t, futures)
			require.Empty(t, binds)

			// An idle route never keeps an owner-side lease alive. Once its CN
			// leaves inventory, the background keeper also discards that route
			// before the next transaction can record the departed generation.
			v, err := s2.getLockTable(context.Background(), 0, table)
			require.NoError(t, err)
			require.Nil(t, v)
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
			mustAddTestLockAfterInjectedBackendFailure(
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
				waitBindChanged(t, ctx, old, l1)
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

func mustAddTestLockAfterInjectedBackendFailure(
	t *testing.T,
	ctx context.Context,
	s *service,
	table uint64,
	txnID []byte,
	lock [][]byte,
	granularity pb.Granularity,
) pb.Result {
	t.Helper()
	options := pb.LockOptions{
		Granularity: granularity,
		Mode:        pb.LockMode_Exclusive,
		Policy:      pb.WaitPolicy_Wait,
	}
	result, err := s.Lock(ctx, table, lock, txnID, options)
	if err == nil {
		return result
	}
	// failOnceSendClient injects exactly one transport failure. The second
	// operation is the explicit readiness barrier; a polling retry loop would
	// hide a backend lifecycle regression and add scheduler-dependent delay.
	require.True(t,
		moerr.IsMoErrCode(err, moerr.ErrBackendClosed) ||
			moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect),
		"unexpected first lock error: %v", err)
	result, err = s.Lock(ctx, table, lock, txnID, options)
	require.NoError(t, err, "lock must succeed after the injected transport failure")
	return result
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
	ctx context.Context,
	old pb.LockTable,
	l *service) {
	t.Helper()
	keeper, ok := l.remote.keeper.(*lockTableKeeper)
	require.True(t, ok, "lock service must use the real table keeper")
	// Drive the same keepalive that normally invalidates the retired local
	// generation. Its synchronous completion is the lifecycle barrier; polling
	// and sleeping cannot establish that all prior bind RPCs have settled.
	keeper.doKeepLockTableBind(ctx)
	lt, err := l.getLockTableWithCreate(ctx, 0, old.Table, nil, pb.Sharding_None)
	require.NoError(t, err)
	require.True(t, lt.getBind().Changed(old),
		"keepalive did not retire the old bind generation")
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
			ownerTxn := owner.activeTxnHolder.getActiveTxn(txn2, false, "")
			require.NotNil(t, ownerTxn)
			ownerTxn.RLock()
			require.True(t, ownerTxn.deadlockFound)
			lockOpsCtx := ownerTxn.lockOpsCtx
			ownerTxn.RUnlock()
			require.ErrorIs(t, lockOpsCtx.Err(), context.Canceled,
				"owner-local deadlock must cancel every admitted operation in the transaction generation")
			ownerTable := owner.tableGroups.get(0, tableID)
			require.NotNil(t, ownerTable)
			ownerTxn.Lock()
			err = owner.checkBindChangedBeforeLockSuccess(
				ownerTxn, txn2, ownerTable.getBind())
			ownerTxn.Unlock()
			require.ErrorIs(t, err, ErrDeadLockDetected,
				"a terminal deadlock must reject every later success publication")
			require.NoError(t, origin.Unlock(ctx, txn2, timestamp.Timestamp{}))

			require.NoError(t, <-errC)
			require.NoError(t, origin.Unlock(ctx, txn1, timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)
		},
	)
}

func TestRemoteOwnerLocalDeadlockNormalizesEveryPendingOperation(t *testing.T) {
	txn1 := []byte("terminal-txn1")
	txn2 := []byte("terminal-txn2")
	txn3 := []byte("terminal-txn3")
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(_ *lockTableAllocator, s []*service) {
			const tableID = uint64(26780)
			owner, origin := s[0], s[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// Pin the table to owner and build txn1 -> txn2. txn2 also has an
			// independent pending operation on txn3 when txn2 -> txn1 closes the
			// cycle. Both txn2 operations must report the durable deadlock state,
			// regardless of whether context cancellation or waiter notification wins.
			mustAddTestLock(t, ctx, owner, tableID, []byte("pin"), [][]byte{{0}}, pb.Granularity_Row)
			require.NoError(t, owner.Unlock(ctx, []byte("pin"), timestamp.Timestamp{}))
			opt := newTestRowExclusiveOptions()
			for txnID, row := range map[string]byte{
				string(txn1): 1,
				string(txn2): 2,
				string(txn3): 3,
			} {
				_, err := origin.Lock(ctx, tableID, [][]byte{{row}}, []byte(txnID), opt)
				require.NoError(t, err)
			}

			lockAsync := func(txnID []byte, row byte) <-chan error {
				done := make(chan error, 1)
				go func() {
					_, err := origin.Lock(ctx, tableID, [][]byte{{row}}, txnID, opt)
					done <- err
				}()
				return done
			}
			txn2Pending := lockAsync(txn2, 3)
			require.NoError(t, WaitWaiters(owner, 0, tableID, []byte{3}, 1))
			txn1Pending := lockAsync(txn1, 2)
			require.NoError(t, WaitWaiters(owner, 0, tableID, []byte{2}, 1))

			_, err := origin.Lock(ctx, tableID, [][]byte{{1}}, txn2, opt)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected),
				"expected direct deadlock error, got %v", err)
			pendingErr := <-txn2Pending
			require.True(t, moerr.IsMoErrCode(pendingErr, moerr.ErrDeadLockDetected),
				"terminal state must override a racing context cancellation, got %v", pendingErr)

			require.NoError(t, origin.Unlock(ctx, txn2, timestamp.Timestamp{}))
			require.NoError(t, <-txn1Pending)
			require.NoError(t, origin.Unlock(ctx, txn1, timestamp.Timestamp{}))
			require.NoError(t, origin.Unlock(ctx, txn3, timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)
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

func TestNoWaitFatalBindFenceRetainsReadOnlyCleanupRoute(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, services []*service) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			ownerRuntime := moruntime.ServiceRuntime(owner.cfg.ServiceID)
			require.NotNil(t, ownerRuntime)
			oldVersion, ok := ownerRuntime.GetGlobalVariables(moruntime.MOProtocolVersion)
			require.True(t, ok)
			ownerRuntime.SetGlobalVariables(
				moruntime.MOProtocolVersion,
				defines.MORPCVersion123,
			)
			defer ownerRuntime.SetGlobalVariables(moruntime.MOProtocolVersion, oldVersion)

			const tableID = uint64(2510701)
			ownerBind := alloc.Get(
				owner.serviceID,
				0,
				tableID,
				tableID,
				pb.Sharding_None,
			)
			require.True(t, ownerBind.Valid)
			require.Equal(t, owner.serviceID, ownerBind.ServiceID)

			holderTxn := []byte("fatal-nowait-owner")
			probeTxn := []byte("fatal-nowait-readonly-probe")
			_, err := owner.Lock(
				ctx,
				tableID,
				newTestRows(2),
				holderTxn,
				newTestRowExclusiveOptions(),
			)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, owner.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			}()

			before, err := origin.GetLockTableBind(0, tableID)
			require.NoError(t, err)
			require.False(t, before.Valid, "the first request must start with an unknown origin route")

			var downgraded atomic.Bool
			owner.option.beforeRemoteLockBindCheck = func() {
				if downgraded.CompareAndSwap(false, true) {
					// Method admission accepted the nonblocking protocol. Downgrade after
					// admission but before row 1 is granted and row 2 conflicts.
					ownerRuntime.SetGlobalVariables(
						moruntime.MOProtocolVersion,
						defines.MORPCVersion123-1,
					)
				}
			}
			defer func() { owner.option.beforeRemoteLockBindCheck = nil }()

			noWait := newTestRowExclusiveOptions()
			noWait.NoWait = true
			noWait.Policy = pb.WaitPolicy_FastFail
			result, err := origin.Lock(
				ctx,
				tableID,
				newTestRows(1, 2),
				probeTxn,
				noWait,
			)
			require.True(t, downgraded.Load(), "request must pass method admission before version change")
			require.ErrorIs(t, err, ErrLockTableBindChanged,
				"late capability loss must remain fatal, never become a direct conflict")
			require.True(t, result.LockedOn.Valid,
				"fatal result must retain the selected route for cleanup")
			require.Equal(t, ownerBind, result.LockedOn)
			require.Equal(t, pb.Result{LockedOn: ownerBind}, result)

			require.NotNil(t, origin.activeTxnHolder.getActiveTxn(probeTxn, false, ""),
				"origin cleanup witness must remain until Unlock")
			require.NotNil(t, owner.activeTxnHolder.getActiveTxn(probeTxn, false, ""),
				"owner prefix must remain tracked until Unlock")
			prefix, found, err := owner.GetLockHolder(
				ctx,
				tableID,
				newTestRows(1)[0],
				newTestRowExclusiveOptions(),
			)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, probeTxn, prefix.TxnID)

			// The caller uses LockedOn only to register an unlock route. Unlock
			// removes the partial owner prefix and retires both active transactions.
			ownerRuntime.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion123)
			require.NoError(t, origin.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
			_, found, err = owner.GetLockHolder(
				ctx,
				tableID,
				newTestRows(1)[0],
				newTestRowExclusiveOptions(),
			)
			require.NoError(t, err)
			require.False(t, found, "the cleanup route must release the acquired prefix")
			require.Nil(t, origin.activeTxnHolder.getActiveTxn(probeTxn, false, ""))
			require.Nil(t, owner.activeTxnHolder.getActiveTxn(probeTxn, false, ""))
			origin.mu.RLock()
			_, refRetained := origin.mu.remoteBindRefs[makeRemoteBindKey(ownerBind)]
			origin.mu.RUnlock()
			require.False(t, refRetained, "successful Unlock must retire the binding reference")
		},
	)
}

func TestAsyncRemoteLockCompletionUsesPooledRequestSnapshot(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, services []*service) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			holderTxn := []byte("request-snapshot-holder")
			ordinaryTxn := []byte("request-snapshot-ordinary")
			nowaitHolderTxn := []byte("request-snapshot-nowait-holder")
			noWaitTxn := []byte("request-snapshot-nowait")
			defer func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cleanupCancel()
				_ = origin.unlockWithContext(cleanupCtx, ordinaryTxn, timestamp.Timestamp{})
				_ = origin.unlockWithContext(cleanupCtx, noWaitTxn, timestamp.Timestamp{})
				_ = owner.unlockWithContext(cleanupCtx, holderTxn, timestamp.Timestamp{})
				_ = owner.unlockWithContext(cleanupCtx, nowaitHolderTxn, timestamp.Timestamp{})
			}()

			const tableID = uint64(2510702)
			ownerBind := alloc.Get(owner.serviceID, 0, tableID, tableID, pb.Sharding_None)
			require.True(t, ownerBind.Valid)
			require.Equal(t, owner.serviceID, ownerBind.ServiceID)

			ownerRuntime := moruntime.ServiceRuntime(owner.cfg.ServiceID)
			require.NotNil(t, ownerRuntime)
			oldVersion, ok := ownerRuntime.GetGlobalVariables(moruntime.MOProtocolVersion)
			require.True(t, ok)
			ownerRuntime.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion123)
			defer ownerRuntime.SetGlobalVariables(moruntime.MOProtocolVersion, oldVersion)

			row := []byte{1}
			seedTxn := []byte("request-snapshot-seed")
			mustAddTestLock(t, ctx, owner, tableID, seedTxn, [][]byte{{0}}, pb.Granularity_Row)
			require.NoError(t, owner.Unlock(ctx, seedTxn, timestamp.Timestamp{}))

			_, err := owner.Lock(ctx, tableID, [][]byte{row}, holderTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			ordinaryDone := make(chan error, 1)
			go func() {
				_, lockErr := origin.Lock(ctx, tableID, [][]byte{row}, ordinaryTxn, newTestRowExclusiveOptions())
				ordinaryDone <- lockErr
			}()
			require.NoError(t, WaitWaiters(owner, 0, tableID, row, 1))
			// The ordinary lock completes only after the server's async handler
			// has returned and its RPC request has gone back to the object pool.
			require.NoError(t, owner.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			select {
			case err = <-ordinaryDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatalf("ordinary remote lock did not finish after holder release: %v", ctx.Err())
			}
			require.NoError(t, origin.Unlock(ctx, ordinaryTxn, timestamp.Timestamp{}))

			// A conflicting TryLock uses the same pooled RPC boundary and must
			// retain its physical cleanup route after the callback is dispatched.
			_, err = owner.Lock(ctx, tableID, [][]byte{row}, nowaitHolderTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			noWait := newTestRowExclusiveOptions()
			noWait.NoWait = true
			noWait.Policy = pb.WaitPolicy_FastFail
			result, err := origin.Lock(ctx, tableID, [][]byte{row}, noWaitTxn, noWait)
			require.ErrorIs(t, err, ErrLockConflict)
			require.True(t, result.LockedOn.Valid,
				"a settled remote no-wait conflict must preserve its cleanup route")
			require.NoError(t, origin.Unlock(ctx, noWaitTxn, timestamp.Timestamp{}))
			require.NoError(t, owner.Unlock(ctx, nowaitHolderTxn, timestamp.Timestamp{}))
		},
	)
}

// The first lookup returns a stale address only after a second transaction
// has refreshed the table. No request should reach that address.
type delayedOwnerDiscovery struct {
	clusterservice.MOCluster
	waiting atomic.Bool
	arrived chan struct{}
	resume  chan struct{}
}

func (d *delayedOwnerDiscovery) GetCNServiceWithoutWorkingState(sel clusterservice.Selector, apply func(metadata.CNService) bool) {
	if d.waiting.CompareAndSwap(false, true) {
		close(d.arrived)
		<-d.resume
		apply(metadata.CNService{ServiceID: "removed", LockServiceAddress: "stale-address"})
		return
	}
	d.MOCluster.GetCNServiceWithoutWorkingState(sel, apply)
}

type staleOwnerTransport struct {
	morpc.RPCClient
	sent atomic.Bool
}

func (c *staleOwnerTransport) Send(ctx context.Context, addr string, msg morpc.Message) (*morpc.Future, error) {
	if addr == "stale-address" {
		c.sent.Store(true)
		return nil, syscall.ECONNRESET
	}
	return c.RPCClient.Send(ctx, addr, msg)
}

func TestConcurrentFirstLocksAfterOwnerRemoval(t *testing.T) {
	runLockServiceTests(t, []string{"survivor"}, func(alloc *lockTableAllocator, services []*service) {
		s := services[0]
		const table = uint64(2)
		removed := getServiceIdentifier("removed", time.Now().UnixNano())
		old := alloc.Get(removed, 0, table, table, pb.Sharding_None)
		remote := s.createLockTableByBind(old).(*remoteLockTable)
		c := remote.client.(*client)
		d := &delayedOwnerDiscovery{MOCluster: c.cluster, arrived: make(chan struct{}), resume: make(chan struct{})}
		transport := &staleOwnerTransport{RPCClient: c.client}
		remote.client = &client{service: c.service, logger: c.logger, cluster: d, client: transport}
		s.tableGroups.set(0, table, remote)
		alloc.disableTableBinds(alloc.getServiceBinds(removed))

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		lock := func(id string) error {
			_, err := s.Lock(ctx, table, [][]byte{[]byte(id)}, []byte(id), newTestRowSharedOptions())
			return err
		}
		for _, id := range []string{"slow", "fast"} {
			defer func() { assert.NoError(t, s.Unlock(ctx, []byte(id), timestamp.Timestamp{})) }()
		}
		done := make(chan error, 1)
		go func() { done <- lock("slow") }()
		select {
		case <-d.arrived:
		case <-ctx.Done():
			close(d.resume)
			t.Fatal(ctx.Err())
		}
		fast := lock("fast")
		close(d.resume)
		slow := <-done
		require.False(t, transport.sent.Load())
		require.Same(t, ErrLockRouteRefreshed, fast)
		require.Same(t, ErrLockRouteRefreshed, slow)
		require.NoError(t, lock("fast"))
		require.NoError(t, lock("slow"))
	})
}

// Publication and dispatch must have exactly one winner. Once dispatch wins,
// even a lost reply needs an unlock route to the original owner.
func TestFirstLockDispatchFence(t *testing.T) {
	for _, owner := range []string{"owner", "replacement", "missing"} {
		for _, timing := range []string{"before-send", "during-send", "after-send"} {
			t.Run(owner+"/"+timing, func(t *testing.T) {
				id := []byte("dispatch")
				txn := newActiveTxn(id, string(id), newFixedSlicePool(8), "")
				defer reuse.Free(txn, nil)
				old := pb.LockTable{ServiceID: getServiceIdentifier("owner", 1700000000000000000), Table: 1, Version: 1, Valid: true}
				next := old
				next.ServiceID = getServiceIdentifier(owner, 1700000000000000001)
				next.Version++
				txn.Lock()
				require.True(t, txn.lockTableBindTouched(old))
				_, cancel := context.WithCancel(t.Context())
				defer cancel()
				txn.startBindRPCLocked(old, bindUnsent, cancel)
				txn.Unlock()
				if timing != "before-send" {
					require.True(t, txn.canSendBind(old))
					if timing == "after-send" {
						txn.markBindSubmitted(old, getLogger(""))
					}
				}
				var fenced bool
				if owner == "missing" {
					txn.Lock()
					fenced = txn.fenceByExactBindLocked(old, remoteBindKey{}, getLogger(""))
					txn.Unlock()
				} else {
					fenced = txn.fenceByBindChanged(next, getLogger(""))
				}
				if timing == "before-send" {
					require.False(t, fenced)
					require.False(t, txn.canSendBind(old))
					txn.Lock()
					defer txn.Unlock()
					require.False(t, txn.fenceByExactBindLocked(old, makeRemoteBindKey(next), getLogger("")))
					return
				}
				if timing == "during-send" {
					require.False(t, fenced)
					txn.markBindSubmitted(old, getLogger(""))
				}
				txn.Lock()
				defer txn.Unlock()
				require.Equal(t, owner == "missing", txn.bindChanged)
				require.NoError(t, txn.finishBindReplyLocked(old, newTestRows(1), newTestRowSharedOptions(), getLogger("")))
				require.True(t, txn.bindChanged)
				require.True(t, txn.isRemoteUnlockRequiredLocked(old.Group, old.Table))
				require.Equal(t, old, txn.lockHolders[old.Group].tableBinds[old.Table])
			})
		}
	}
}

type delayedBindLookup struct {
	morpc.RPCClient
	arrived chan struct{}
	resume  chan struct{}
}

func (c *delayedBindLookup) Send(ctx context.Context, addr string, msg morpc.Message) (*morpc.Future, error) {
	if msg.(*pb.Request).Method == pb.Method_GetBind {
		close(c.arrived)
		select {
		case <-c.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.RPCClient.Send(ctx, addr, msg)
}

// Invalidation must interrupt a real remote waiter before its blocker releases.
func TestInvalidatedOwnerInterruptsSubmittedLock(t *testing.T) {
	for _, mode := range []string{"missing", "replaced", "proxy-replaced"} {
		t.Run(mode, func(t *testing.T) {
			runLockServiceTests(t, []string{"source", "owner", "next"}, func(a *lockTableAllocator, services []*service) {
				s, owner := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				keeper := s.remote.keeper.(*lockTableKeeper)
				require.NoError(t, keeper.Close())
				rows := newTestRows(1)
				id, holder := []byte("request"), []byte("holder")
				opts := newTestRowExclusiveOptions()
				_, err := owner.Lock(ctx, 1, rows, holder, opts)
				require.NoError(t, err)
				defer func() { assert.NoError(t, owner.Unlock(ctx, holder, timestamp.Timestamp{})) }()
				defer func() { assert.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{})) }()
				if mode == "proxy-replaced" {
					s.cfg.EnableRemoteLocalProxy = true
					opts = newTestRowSharedOptions()
				}
				done := make(chan error, 1)
				go func() { _, err := s.Lock(ctx, 1, rows, id, opts); done <- err }()
				waitWaiters(t, owner, 1, rows[0], 1)
				if mode == "missing" {
					c := s.remote.client.(*client)
					keeper.client = &client{service: c.service, logger: c.logger, client: c.client, cluster: &refreshOnDemandCluster{MOCluster: c.cluster}}
					keeper.doKeepRemoteLock(ctx, nil, nil)
				} else {
					// Keep the old owner alive and blocked while TN replaces its route.
					require.NoError(t, owner.remote.keeper.Close())
					old := a.GetLatest(0, 1)
					a.disableTableBinds(a.getServiceBinds(old.ServiceID))
					next := a.Get(services[2].serviceID, 0, 1, 1, pb.Sharding_None)
					keeper.maybeHandleRemoteBindChanged(ctx, old, true)
					require.Equal(t, next, s.tableGroups.get(0, 1).getBind())
				}
				require.Empty(t, s.collectRemoteLockBinds(nil))
				select {
				case err := <-done:
					require.NoError(t, ctx.Err())
					require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
				case <-time.After(2 * time.Second):
					t.Fatal("accepted lock outlived owner invalidation")
				}
				_, err = s.Lock(ctx, 2, rows, id, opts)
				require.True(t, moerr.IsFencedTxnLockRejected(err), "%v", err)
			})
		})
	}
}

// Pause the first GetBind after discovery failed. A keeper tick or a queued
// proxy reader must not turn an unsent request into a lost grant.
func TestFirstLockAfterOwnerRemoval(t *testing.T) {
	for _, scenario := range []string{"direct", "keeper", "shared-proxy", "joined-owner"} {
		t.Run(scenario, func(t *testing.T) {
			runLockServiceTests(t, []string{"survivor", "joined"}, func(alloc *lockTableAllocator, services []*service) {
				s := services[0]
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				keeper := s.remote.keeper.(*lockTableKeeper)
				require.NoError(t, keeper.Close()) // Drive keeper work at the barrier below.
				removed := getServiceIdentifier("removed", time.Now().UnixNano())
				old := alloc.Get(removed, 0, 1, 1, pb.Sharding_None)
				require.True(t, old.Valid)
				remote := s.createLockTableByBind(old).(*remoteLockTable)
				c := remote.client.(*client)
				lookup := &delayedBindLookup{RPCClient: c.client, arrived: make(chan struct{}), resume: make(chan struct{})}
				remote.client = &client{service: c.service, logger: c.logger, cluster: c.cluster, client: lookup}
				ids := []string{"leader"}
				var table lockTable = remote
				if scenario == "shared-proxy" {
					table = newLockTableProxy(s.serviceID, s.cfg.ServiceID, remote, s.logger)
					ids = append(ids, "follower")
				}
				s.tableGroups.set(0, 1, table)
				alloc.disableTableBinds(alloc.getServiceBinds(removed))
				target := s.serviceID
				if scenario == "joined-owner" {
					// TN and discovery know this owner before the next keeper snapshot.
					owners := []string{"survivor", "removed"}
					keeper.client = &idleRouteTestClient{Client: c, owners: &owners}
					keeper.keepIdleRemoteRoutes(ctx)
					target = services[1].serviceID
					alloc.Get(target, 0, 1, 1, pb.Sharding_None)
				}

				const key = "catalog"
				lock := func(id string) (pb.Result, error) {
					return s.Lock(ctx, 1, [][]byte{[]byte(key)}, []byte(id), newTestRowSharedOptions())
				}
				for _, id := range ids {
					defer func() { assert.NoError(t, s.Unlock(ctx, []byte(id), timestamp.Timestamp{})) }()
				}
				var requests sync.WaitGroup
				done := make(chan error, len(ids))
				start := func(id string) {
					requests.Go(func() { _, err := lock(id); done <- err })
				}
				resume := sync.OnceFunc(func() { close(lookup.resume) })
				defer requests.Wait()
				defer resume()
				start("leader")
				select {
				case <-lookup.arrived:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				switch scenario {
				case "keeper":
					keeper.doKeepRemoteLock(ctx, nil, nil)
				case "shared-proxy":
					proxy := table.(*localLockTableProxy)
					start("follower")
					require.Eventually(t, func() bool {
						proxy.mu.Lock()
						defer proxy.mu.Unlock()
						v := proxy.mu.holders[key]
						return v != nil && len(v.pending) == 2
					}, 5*time.Second, time.Millisecond)
				}
				resume()
				for range ids {
					require.Same(t, ErrLockRouteRefreshed, <-done)
				}
				if scenario == "joined-owner" {
					require.Nil(t, s.tableGroups.get(0, 1))
				}
				s.mu.RLock()
				_, retained := s.mu.remoteBindRefs[makeRemoteBindKey(old)]
				s.mu.RUnlock()
				require.False(t, retained)
				for _, id := range ids {
					result, err := lock(id)
					require.NoError(t, err)
					require.Equal(t, target, result.LockedOn.ServiceID)
					require.Greater(t, result.LockedOn.Version, old.Version)
				}
			})
		})
	}
}

// Both requests can pass admission before either reply arrives. The second
// reply must fence the transaction even when both table routes are current.
func TestRemoteOwnerConcurrentGrants(t *testing.T) {
	const ts = 1700000000000000000
	s := &service{tableGroups: &lockTableHolders{holders: make(map[uint32]*lockTableHolder)}}
	binds := []pb.LockTable{
		{Table: 1, ServiceID: getServiceIdentifier("other", ts), Valid: true},
		{Table: 2, ServiceID: getServiceIdentifier("owner", ts), Valid: true},
		{Table: 3, Group: 1, ServiceID: getServiceIdentifier("owner", ts+1), Valid: true},
	}
	for _, bind := range binds {
		s.tableGroups.set(bind.Group, bind.Table, &remoteLockTable{bind: bind})
	}
	id := []byte("concurrent")
	txn := newActiveTxn(id, string(id), newFixedSlicePool(8), "")
	defer reuse.Free(txn, nil)
	check := func(first, second int) {
		txn.Lock()
		defer txn.Unlock()
		for _, bind := range binds {
			require.NoError(t, s.acquireTxnBindRef(txn, bind, &lockAdmission{}))
		}
		require.NoError(t, s.checkBindChangedBeforeLockSuccess(txn, id, binds[0]))
		require.NoError(t, s.checkBindChangedBeforeLockSuccess(txn, id, binds[first]))
		err := s.checkBindChangedBeforeLockSuccess(txn, id, binds[second])
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		txn.reset()
		s.releaseTxnBindRefs(binds)
	}
	check(1, 2)
	initActiveTxn(txn, id, string(id), txn.fsp, "")
	check(2, 1)
}

// Another transaction can publish A's new route after the first attempt
// retired its intent. TN can still consider B valid on the old instance.
func TestRemoteOwnerRestartBetweenLockAttempts(t *testing.T) {
	for _, tc := range []struct {
		name             string
		refresh, restart bool
	}{
		{name: "unchanged-then-restart", restart: true},
		{name: "redirect-then-restart", refresh: true, restart: true},
		{name: "live-migration"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"origin", "owner"}, func(alloc *lockTableAllocator, services []*service) {
				s, owner := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				id := []byte("retry")
				defer func() { assert.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{})) }()
				lock := func(table uint64) (pb.Result, error) {
					return s.Lock(ctx, table, newTestRows(1), id, newTestRowExclusiveOptions())
				}
				ts, uuid := parseServiceID(owner.serviceID)
				old := alloc.Get(getServiceIdentifier("removed", ts), 0, 1, 1, pb.Sharding_None)
				s.tableGroups.set(0, 1, s.createLockTableByBind(old))
				b := alloc.Get(owner.serviceID, 0, 2, 2, pb.Sharding_None)
				grant, err := lock(2)
				require.NoError(t, err)
				require.Equal(t, b, grant.LockedOn)

				if tc.refresh {
					alloc.disableTableBinds(alloc.getServiceBinds(old.ServiceID))
					alloc.Get(owner.serviceID, 0, 1, 1, pb.Sharding_None)
					_, err = lock(1)
					require.Same(t, ErrLockRouteRefreshed, err)
				} else {
					_, err = lock(1)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect), "%v", err)
					alloc.disableTableBinds(alloc.getServiceBinds(old.ServiceID))
				}

				target := owner.serviceID
				if tc.restart {
					require.NoError(t, owner.Unlock(ctx, id, timestamp.Timestamp{}))
					target = getServiceIdentifier(uuid, ts+1)
				}
				next := alloc.Get(target, 0, 1, 1, pb.Sharding_None)
				require.Equal(t, target, next.ServiceID)
				s.handleBindChanged(next)
				require.Equal(t, b, alloc.GetLatest(0, 2))
				result, err := lock(1)
				if !tc.restart {
					require.NoError(t, err)
					require.Equal(t, next, result.LockedOn)
					return
				}
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "retry: %v", err)
				_, err = lock(2)
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "prior table: %v", err)
			})
		})
	}
}

// A's RPC never leaves discovery. While A is looking up its replacement,
// the same transaction acquires B on T1. TN moves A to T2 but still records
// B at T1, so commit validation alone cannot detect the lost grant.
func TestUnsentLockFencesGrantDuringRefresh(t *testing.T) {
	for _, tc := range []struct {
		name               string
		migrate, loseGrant bool
	}{
		{name: "restart", loseGrant: true},
		{name: "migration-lost", migrate: true, loseGrant: true},
		{name: "migration-live", migrate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"origin", "owner"}, func(alloc *lockTableAllocator, services []*service) {
				s, owner := services[0], services[1]
				ts, uuid := parseServiceID(owner.serviceID)
				oldID := uuid
				if tc.migrate {
					oldID = "removed"
				}
				old := alloc.Get(getServiceIdentifier(oldID, ts-1), 0, 1, 1, pb.Sharding_None)
				remote := s.createLockTableByBind(old).(*remoteLockTable)
				c := remote.client.(*client)
				lookup := &delayedBindLookup{RPCClient: c.client, arrived: make(chan struct{}), resume: make(chan struct{})}
				// Only A sees a discovery miss. B uses normal discovery and RPC.
				remote.client = &client{service: c.service, logger: c.logger, cluster: &refreshOnDemandCluster{MOCluster: c.cluster}, client: lookup}
				s.tableGroups.set(0, 1, remote)
				b := alloc.Get(owner.serviceID, 0, 2, 2, pb.Sharding_None)
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				id := []byte("grant-during-refresh")
				defer func() { assert.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{})) }()
				lock := func(table uint64) (pb.Result, error) {
					return s.Lock(ctx, table, [][]byte{[]byte("row")}, id, newTestRowExclusiveOptions())
				}
				done := make(chan error, 1)
				go func() { _, err := lock(1); done <- err }()
				select {
				case <-lookup.arrived:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				grant, err := lock(2)
				// Drop the physical grant without invalidating B at the allocator.
				var lost error
				replacement := owner.serviceID
				if tc.loseGrant {
					lost = owner.Unlock(ctx, id, timestamp.Timestamp{})
					replacement = getServiceIdentifier(uuid, ts+1)
				}
				if tc.migrate {
					alloc.disableTableBinds(alloc.getServiceBinds(old.ServiceID))
				}
				next := alloc.Get(replacement, 0, 1, 1, pb.Sharding_None)
				close(lookup.resume)
				first := <-done
				require.NoError(t, err)
				require.Equal(t, b, grant.LockedOn)
				require.NoError(t, lost)
				require.Equal(t, replacement, next.ServiceID)
				if !tc.loseGrant {
					require.Same(t, ErrLockRouteRefreshed, first)
					acquired, err := lock(1)
					require.NoError(t, err)
					require.Equal(t, next, acquired.LockedOn)
					return
				}
				require.False(t, owner.activeTxnHolder.hasActiveTxn(id))
				require.Equal(t, b, alloc.GetLatest(0, 2))

				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(first), "expected terminal fence, got %v", first)
				_, err = lock(1)
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "retry must stay fenced, got %v", err)
			})
		})
	}
}

// TN rebinds tables independently. A stale route to T0 can coexist with
// a grant on T1 even after T2 has taken over the first table.
func TestUnsentLockFencesIntermediateOwnerGrant(t *testing.T) {
	runLockServiceTests(t, []string{"survivor"}, func(alloc *lockTableAllocator, services []*service) {
		s := services[0]
		ts := time.Now().UnixNano()
		old := alloc.Get(getServiceIdentifier("removed", ts-2), 0, 1, 1, pb.Sharding_None)
		held := alloc.Get(getServiceIdentifier("removed", ts-1), 1, 2, 2, pb.Sharding_None)
		next := alloc.Get(getServiceIdentifier("removed", ts), 0, 1, 1, pb.Sharding_None)
		require.NotEqual(t, old.ServiceID, next.ServiceID)
		s.tableGroups.set(0, 1, s.createLockTableByBind(old))

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		id := []byte("intermediate-grant")
		defer func() { assert.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{})) }()
		txn := s.activeTxnHolder.getActiveTxn(id, true, "")
		s.bindChangeMu.RLock()
		txn.Lock()
		ok := s.acquireRemoteTxnBindRef(txn, held, &lockAdmission{})
		if ok {
			txn.lockHolders[held.Group].tableBinds[held.Table] = held
		}
		txn.Unlock()
		s.bindChangeMu.RUnlock()
		require.True(t, ok)

		// Discovery cannot resolve the removed CN. The unsubmitted request
		// must not discard the evidence needed to fence the T1 grant.
		_, err := s.Lock(ctx, 1, [][]byte{[]byte("row")}, id, newTestRowExclusiveOptions())
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "expected terminal fence, got %v", err)
	})
}

func TestUnsentLockRetainsPriorOwnerDependency(t *testing.T) {
	s := &service{}
	txn := &activeTxn{RWMutex: &sync.RWMutex{}, lockHolders: make(map[uint32]*tableLockHolder)}
	txn.Lock()
	defer txn.Unlock()
	bind := pb.LockTable{ServiceID: getServiceIdentifier("owner", time.Now().UnixNano()), Table: 1, Version: 1, Valid: true}
	require.True(t, s.acquireRemoteTxnBindRef(txn, bind, &lockAdmission{}))
	next := bind
	next.Table++
	require.True(t, s.acquireRemoteTxnBindRef(txn, next, &lockAdmission{}))
	require.False(t, s.tryRetireBindIntentLocked(txn, next))
	require.Contains(t, s.mu.remoteBindRefs, makeRemoteBindKey(next))
	require.Contains(t, txn.lockHolders[next.Group].tableBindIntents, next.Table)
}

func TestFirstLockAfterOwnerRestart(t *testing.T) {
	for _, route := range []string{"direct", "proxy", "forward", "forward-proxy"} {
		t.Run(route, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "survivor", "source"}, func(alloc *lockTableAllocator, services []*service) {
				owner, origin := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				const table = uint64(1)
				ts, uuid := parseServiceID(owner.serviceID)
				old := alloc.Get(getServiceIdentifier(uuid, ts-1), 0, table, table, pb.Sharding_None)
				require.True(t, old.Valid)
				proxy := route == "proxy" || route == "forward-proxy"
				origin.cfg.EnableRemoteLocalProxy = proxy
				cached := origin.createLockTableByBind(old)
				_, proxied := cached.(*localLockTableProxy)
				require.Equal(t, proxy, proxied)
				origin.tableGroups.set(0, table, cached)
				txn := []byte("first-ddl")
				defer func() { assert.NoError(t, origin.Unlock(ctx, txn, timestamp.Timestamp{})) }()
				opts := pb.LockOptions{Granularity: pb.Granularity_Row, Mode: pb.LockMode_Exclusive, Policy: pb.WaitPolicy_Wait}
				caller := origin
				if route == "forward" || route == "forward-proxy" {
					caller = services[2]
					opts.ForwardTo = origin.serviceID
				}
				if proxy {
					opts.Mode = pb.LockMode_Shared
				}
				rows := [][]byte{[]byte("database")}
				_, err := caller.Lock(ctx, table, rows, txn, opts)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "%v", err)
				require.False(t, owner.activeTxnHolder.hasActiveTxn(txn))
				origin.mu.RLock()
				_, retained := origin.mu.remoteBindRefs[makeRemoteBindKey(old)]
				origin.mu.RUnlock()
				require.False(t, retained)
				result, err := caller.Lock(ctx, table, rows, txn, opts)
				require.NoError(t, err)
				require.Equal(t, owner.serviceID, result.LockedOn.ServiceID)
				require.Greater(t, result.LockedOn.Version, old.Version)
				require.True(t, owner.activeTxnHolder.hasActiveTxn(txn))
			})
		})
	}
}

func TestRedirectRetainsSharedOrUncertainIntent(t *testing.T) {
	testRejectedBindIntent(t, false)
}

func TestWriterFairRejectionRetainsSharedOrUncertainIntent(t *testing.T) {
	testRejectedBindIntent(t, true)
}

func testRejectedBindIntent(t *testing.T, writerFair bool) {
	t.Helper()
	for _, scenario := range []string{"overlap", "grant", "unknown", "closing", "other table", "stale dependency", "stale destination", "route replaced"} {
		t.Run(scenario, func(t *testing.T) {
			s := &service{}
			bind := pb.LockTable{ServiceID: getServiceIdentifier("owner", 1699999999999999999), Table: 1, Version: 1, Valid: true}
			txn := &activeTxn{RWMutex: &sync.RWMutex{}, lockHolders: make(map[uint32]*tableLockHolder)}
			s.bindChangeMu.RLock()
			defer s.bindChangeMu.RUnlock()
			txn.Lock()
			defer txn.Unlock()
			var first lockAdmission
			require.True(t, s.acquireRemoteTxnBindRef(txn, bind, &first))
			require.Same(t, s, first.firstRemoteBind)

			successor := bind
			successor.ServiceID = getServiceIdentifier("owner", 1700000000000000000)
			if scenario == "stale destination" {
				successor.ServiceID = getServiceIdentifier("destination", 1700000000000000000)
			}
			successor.Version++
			s.tableGroups = &lockTableHolders{holders: make(map[uint32]*lockTableHolder)}
			s.tableGroups.set(bind.Group, bind.Table, &remoteLockTable{bind: successor})
			_, cancel := context.WithCancel(t.Context())
			defer cancel()
			txn.startBindRPCLocked(bind, bindSubmitted, cancel)
			require.False(t, txn.fenceByBindChangedLocked(successor, s.logger))

			settle := func() {
				var err error
				if writerFair {
					err = s.prepareWriterFairFallbackLocked(txn, bind)
				} else {
					err = s.settleRedirectedBindLocked(txn, bind, successor)
				}
				if scenario == "other table" {
					require.Same(t, ErrLockRouteRefreshed, err)
				} else {
					require.Same(t, ErrLockTableBindChanged, err)
					require.True(t, txn.bindChanged)
				}
			}
			h := txn.lockHolders[bind.Group]
			switch scenario {
			case "other table":
				other := bind
				other.Table++
				other.ServiceID = "healthy-owner"
				require.True(t, s.acquireRemoteTxnBindRef(txn, other, &lockAdmission{}))
				settle()
				require.NotContains(t, h.tableBindIntents, bind.Table)
				require.NotContains(t, s.mu.remoteBindRefs, makeRemoteBindKey(bind))
				require.Equal(t, other, h.tableBindIntents[other.Table].bind())
				require.Contains(t, s.mu.remoteBindRefs, makeRemoteBindKey(other))
				return
			case "stale dependency", "stale destination":
				other := bind
				other.Table++
				if scenario == "stale destination" {
					// A pending intent on an earlier destination generation appeared
					// after publication but before the negative reply was settled.
					other.ServiceID = getServiceIdentifier("destination", 1699999999999999999)
				}
				require.True(t, s.acquireRemoteTxnBindRef(txn, other, &lockAdmission{}))
			case "route replaced":
				newer := successor
				newer.Version++
				s.tableGroups.set(bind.Group, bind.Table, &remoteLockTable{bind: newer})
			case "overlap":
				var next lockAdmission
				require.True(t, s.acquireRemoteTxnBindRef(txn, bind, &next))
				require.Nil(t, next.firstRemoteBind)
			case "grant":
				h.tableBinds[bind.Table] = bind
			case "unknown":
				txn.markRemoteUnlockRequiredLocked(bind.Group, bind.Table)
			case "closing":
				txn.closing.Store(true)
			}
			settle()
			require.True(t, txn.bindChanged)
			require.Equal(t, bind, h.tableBindIntents[bind.Table].bind())
			require.Contains(t, s.mu.remoteBindRefs, makeRemoteBindKey(bind))
		})
	}
}

// Hold one owner reply until another transaction has published the replacement
// bind. A delayed grant and a lost reply must both retain the old cleanup route.
type delayedRestartClient struct {
	Client
	arrived, resume chan struct{}
	outcome         string
	staleOwner      string
}

func (c *delayedRestartClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method == pb.Method_GetBind && c.outcome == "refresh-failed" && req.GetBind.ServiceID != "" {
		select {
		case <-c.resume:
			return nil, syscall.ECONNRESET
		default:
		}
	}
	resp, err := c.Client.Send(ctx, req)
	if req.Method != pb.Method_Lock || string(req.Lock.TxnID) != "slow" || err != nil || resp.NewBind == nil {
		return resp, err
	}
	if c.staleOwner != "" {
		resp.NewBind.ServiceID = c.staleOwner
	}
	close(c.arrived)
	select {
	case <-c.resume:
	case <-ctx.Done():
		releaseResponse(resp)
		return nil, ctx.Err()
	}
	switch c.outcome {
	case "lost":
		releaseResponse(resp)
		return nil, syscall.ECONNRESET
	case "grant":
		resp.NewBind = nil
		resp.Lock.Result.LockedOn = req.LockTable
	}
	return resp, nil
}

// A retry hint and a terminal fence have the same wire error code.
func requireFirstLockOutcome(t *testing.T, err error, fenced bool) {
	t.Helper()
	if fenced {
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
	} else {
		require.Same(t, ErrLockRouteRefreshed, err)
	}
}

func TestConcurrentFirstLocksAfterOwnerRestart(t *testing.T) {
	for _, outcome := range []string{"redirect", "keeper", "lost", "grant", "prior grant", "prior intent", "different owner"} {
		t.Run(outcome, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "origin"}, func(alloc *lockTableAllocator, services []*service) {
				owner, origin := services[0], services[1]
				if outcome == "keeper" {
					require.NoError(t, origin.remote.keeper.Close())
				}
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				ts, uuid := parseServiceID(owner.serviceID)
				old := alloc.Get(getServiceIdentifier(uuid, ts-1), 0, 1, 1, pb.Sharding_None)
				remote := origin.createLockTableByBind(old).(*remoteLockTable)
				client := &delayedRestartClient{Client: remote.client, arrived: make(chan struct{}), resume: make(chan struct{}), outcome: outcome}
				remote.client = client
				origin.tableGroups.set(0, 1, remote)
				lock := func(id string) error {
					_, err := origin.Lock(ctx, 1, [][]byte{[]byte(id)}, []byte(id), pb.LockOptions{Granularity: pb.Granularity_Row, Mode: pb.LockMode_Exclusive, Policy: pb.WaitPolicy_Wait})
					return err
				}
				for _, id := range []string{"slow", "fast", "fresh"} {
					defer func() { assert.NoError(t, origin.Unlock(ctx, []byte(id), timestamp.Timestamp{})) }()
				}
				// Table 2 keeps its original binding while table 1 moves. Exercise
				// both reply orders with the same pre-existing transaction state.
				prior := outcome == "prior grant" || outcome == "prior intent"
				if prior || outcome == "different owner" {
					sid := old.ServiceID
					if !prior {
						sid = getServiceIdentifier("other", ts)
					}
					other := alloc.Get(sid, 1, 2, 2, pb.Sharding_None)
					for _, id := range []string{"slow", "fast"} {
						if id == "fast" && outcome == "prior intent" {
							// Let fast publish the replacement before slow receives its reply.
							continue
						}
						txn := origin.activeTxnHolder.getActiveTxn([]byte(id), true, "")
						origin.bindChangeMu.RLock()
						txn.Lock()
						ok := origin.acquireRemoteTxnBindRef(txn, other, &lockAdmission{})
						if ok && outcome == "prior grant" {
							txn.lockHolders[1].tableBinds[2] = other
						}
						txn.Unlock()
						origin.bindChangeMu.RUnlock()
						require.True(t, ok)
					}
				}
				done := make(chan error, 1)
				go func() { done <- lock("slow") }()
				select {
				case <-client.arrived:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if outcome == "keeper" {
					// Publish the restart through a heartbeat before the lock
					// reply proves that the old generation granted nothing.
					keeper := origin.remote.keeper.(*lockTableKeeper)
					keeper.doKeepRemoteLock(ctx, nil, nil)
					current := origin.tableGroups.get(old.Group, old.Table)
					heartbeats := origin.collectRemoteLockBinds(nil)
					close(client.resume)
					require.Same(t, ErrLockRouteRefreshed, <-done)
					require.NotNil(t, current)
					require.Equal(t, owner.serviceID, current.getBind().ServiceID)
					require.Empty(t, heartbeats, "stop heartbeating the old generation before the reply")
					origin.mu.RLock()
					_, retained := origin.mu.remoteBindRefs[makeRemoteBindKey(old)]
					origin.mu.RUnlock()
					require.False(t, retained, "the no-grant reply releases the old reference")
					require.NoError(t, lock("slow"))
					return
				}
				fast := lock("fast")
				close(client.resume)
				slowErr := <-done
				requireFirstLockOutcome(t, slowErr, prior || outcome == "lost" || outcome == "grant")
				requireFirstLockOutcome(t, fast, outcome == "prior grant")
				if prior {
					if outcome == "prior grant" {
						require.ErrorIs(t, lock("fast"), ErrLockTableBindChanged)
					} else {
						require.NoError(t, lock("fast"))
					}
					require.ErrorIs(t, lock("slow"), ErrLockTableBindChanged)
					return
				}
				require.NoError(t, lock("fast"))
				require.NoError(t, lock("fresh"))
				if outcome == "redirect" || outcome == "different owner" {
					require.NoError(t, lock("slow"))
					return
				}
				require.ErrorIs(t, lock("slow"), ErrLockTableBindChanged)
				txn := origin.activeTxnHolder.getActiveTxn([]byte("slow"), false, "")
				require.NotNil(t, txn)
				txn.Lock()
				defer txn.Unlock()
				require.True(t, txn.isRemoteUnlockRequiredLocked(0, 1))
				require.Equal(t, old, txn.lockHolders[0].tableBinds[1])
			})
		})
	}
}

// TN can still report a valid bind for the prior table when only the
// redirected table has been rebound. A negative reply cannot save that grant.
func TestRestartRedirectWithPriorOwnerDependency(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		cases := []string{"granted", "cross-group", "uncertain", "pending", "healthy", "earlier-grant", "earlier-uncertain", "earlier-pending", "intermediate", "current", "stale-grant", "stale-uncertain", "stale-pending"}
		if delayed {
			cases = append(cases, "superseded", "republished", "refresh-failed")
		}
		for _, prior := range cases {
			t.Run(fmt.Sprintf("delayed=%t/%s", delayed, prior), func(t *testing.T) {
				runLockServiceTests(t, []string{"owner", "origin", "healthy"}, func(alloc *lockTableAllocator, services []*service) {
					owner, origin, healthy := services[0], services[1], services[2]
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					ts, uuid := parseServiceID(owner.serviceID)
					old := alloc.Get(getServiceIdentifier(uuid, ts-2), 0, 1, 1, pb.Sharding_None)
					remote := origin.createLockTableByBind(old).(*remoteLockTable)
					client := &delayedRestartClient{Client: remote.client, arrived: make(chan struct{}), resume: make(chan struct{})}
					if delayed {
						client.outcome = prior
						remote.client = client
					}
					origin.tableGroups.set(0, 1, remote)
					id := []byte("slow")
					defer func() { assert.NoError(t, origin.Unlock(ctx, id, timestamp.Timestamp{})) }()
					opts := pb.LockOptions{Granularity: pb.Granularity_Row, Mode: pb.LockMode_Exclusive, Policy: pb.WaitPolicy_Wait}
					// Seed the origin ledger as it would stand immediately after a crash.
					group, table := uint32(0), uint64(2)
					if prior == "cross-group" {
						group, table = 1, 1
					}
					serviceID := old.ServiceID
					switch prior {
					case "healthy", "republished":
						serviceID = healthy.serviceID
					case "earlier-grant", "earlier-uncertain", "earlier-pending":
						serviceID = getServiceIdentifier(uuid, ts-3)
					case "intermediate", "stale-grant", "stale-uncertain", "stale-pending":
						serviceID = getServiceIdentifier(uuid, ts-1)
						if prior != "intermediate" {
							// Owner reported t1 but TN already knows about t2.
							client.staleOwner = serviceID
							remote.client = client
							if !delayed {
								close(client.resume)
							}
						}
					case "current", "superseded", "refresh-failed":
						serviceID = owner.serviceID
					}
					previous := alloc.Get(serviceID, group, table, table, pb.Sharding_None)
					origin.tableGroups.set(group, table, origin.createLockTableByBind(previous))
					txn := origin.activeTxnHolder.getActiveTxn(id, true, "")
					func() {
						origin.bindChangeMu.RLock()
						defer origin.bindChangeMu.RUnlock()
						txn.Lock()
						defer txn.Unlock()
						require.True(t, origin.acquireRemoteTxnBindRef(txn, previous, &lockAdmission{}))
						if prior != "pending" && prior != "earlier-pending" && prior != "stale-pending" {
							txn.markRemoteUnlockRequiredLocked(group, table)
							require.NoError(t, txn.ensureRemoteLockTableTracked(group, previous, [][]byte{{1}}, opts, prior != "uncertain" && prior != "earlier-uncertain" && prior != "stale-uncertain", origin.logger))
						}
					}()
					lock := func(txnID []byte) error {
						_, err := origin.Lock(ctx, 1, [][]byte{txnID}, txnID, opts)
						return err
					}
					retryable := prior == "healthy" || prior == "current"
					expectedOwner := owner.serviceID
					if delayed {
						done := make(chan error, 1)
						go func() { done <- lock(id) }()
						select {
						case <-client.arrived:
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
						fast := []byte("fast")
						defer func() { assert.NoError(t, origin.Unlock(ctx, fast, timestamp.Timestamp{})) }()
						err := lock(fast)
						if prior == "superseded" || prior == "republished" {
							// A second restart supersedes the first publication. Even if
							// the new route is already local, the delayed RPC belongs to t0.
							first := alloc.GetLatest(0, 1)
							expectedOwner = getServiceIdentifier(uuid, ts+1)
							second := alloc.Get(expectedOwner, 0, 1, 1, pb.Sharding_None)
							if prior == "republished" {
								state := origin.allocatorStateSnapshot()
								require.NoError(t, origin.handleBindChangedFromAllocator(ctx, "test", first, second, state, state))
								require.Equal(t, second, origin.tableGroups.get(0, 1).getBind())
							}
						}
						close(client.resume)
						requireFirstLockOutcome(t, <-done, !retryable)
						require.Same(t, ErrLockRouteRefreshed, err)
					} else {
						requireFirstLockOutcome(t, lock(id), !retryable)
					}
					require.Equal(t, previous, alloc.GetLatest(group, table))
					require.Equal(t, expectedOwner, alloc.GetLatest(0, 1).ServiceID)
					if retryable {
						require.NoError(t, lock(id))
						return
					}
					// Check before retry: another Lock can independently fence the transaction.
					txn.Lock()
					fenced := txn.bindChanged
					txn.Unlock()
					require.True(t, fenced)
					require.ErrorIs(t, lock(id), ErrLockTableBindChanged)
					txn.Lock()
					defer txn.Unlock()
					require.Equal(t, previous, txn.lockHolders[group].tableBindIntents[table].bind())
				})
			})
		}
	}
}

func TestRemoteOwnerFenceStopsOriginAndPreservesUnlock(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "origin"}, func(_ *lockTableAllocator, services []*service) {
		owner, origin := services[0], services[1]
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		const table = 26789
		id := []byte("fenced")
		rows := newTestRows(1)
		opts := newTestRowExclusiveOptions()
		mustAddTestLock(t, ctx, owner, table, []byte("pin"), newTestRows(2), pb.Granularity_Row)
		require.NoError(t, owner.Unlock(ctx, []byte("pin"), timestamp.Timestamp{}))
		_, err := origin.Lock(ctx, table, rows, id, opts)
		require.NoError(t, err)

		// Only the physical owner has observed the fence. Its reply must cross
		// the RPC boundary without being downgraded to a routing error.
		txn := owner.activeTxnHolder.getActiveTxn(id, false, "")
		require.NotNil(t, txn)
		txn.Lock()
		txn.markBindChangedLocked(owner.logger)
		txn.Unlock()
		_, err = origin.Lock(ctx, table, newTestRows(3), id, opts)
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		_, err = origin.Lock(ctx, table+1, rows, id, opts)
		require.True(t, moerr.IsFencedTxnLockRejected(err), "%v", err)
		require.NoError(t, origin.Unlock(ctx, id, timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, table, rows, []byte("fresh"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("fresh"), timestamp.Timestamp{}))
	})
}

// Publish the restart after dispatch but before the caller consumes the reply.
type restartOnLockSend struct {
	morpc.RPCClient
	unsent    bool
	downgrade func()
	publish   func()
	methods   []pb.Method
}

func (c *restartOnLockSend) Send(ctx context.Context, addr string, msg morpc.Message) (*morpc.Future, error) {
	method := msg.(*pb.Request).Method
	if method != pb.Method_Lock && method != pb.Method_LockWriterFair {
		return c.RPCClient.Send(ctx, addr, msg)
	}
	c.methods = append(c.methods, method)
	if c.unsent {
		// Backend creation failed before MORPC accepted the request.
		c.publish()
		return nil, syscall.ECONNRESET
	}
	c.downgrade()
	f, err := c.RPCClient.Send(ctx, addr, msg)
	if err == nil {
		c.publish()
	}
	return f, err
}

func TestWriterFairRejectionDuringOwnerRestart(t *testing.T) {
	testFirstLockDuringRestart(t, pb.Method_LockWriterFair, false)
}

func TestUnsubmittedLockDuringOwnerRestart(t *testing.T) {
	testFirstLockDuringRestart(t, pb.Method_Lock, true)
}

func TestOrdinaryLockDuringOwnerDowngrade(t *testing.T) {
	testFirstLockDuringRestart(t, pb.Method_Lock, false)
}

func testFirstLockDuringRestart(t *testing.T, method pb.Method, unsent bool) {
	t.Helper()
	runLockServiceTests(t, []string{"origin", "owner"}, func(alloc *lockTableAllocator, services []*service) {
		s, owner := services[0], services[1]
		rt := moruntime.ServiceRuntime(owner.cfg.ServiceID)
		version, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
		require.True(t, ok)
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion123)
		defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
		ts, uuid := parseServiceID(owner.serviceID)
		old := alloc.Get(getServiceIdentifier(uuid, ts-1), 0, 1, 1, pb.Sharding_None)
		remote := s.createLockTableByBind(old).(*remoteLockTable)
		c := remote.client.(*client)
		transport := &restartOnLockSend{
			RPCClient: c.client,
			unsent:    unsent,
			// Both services use the fixture's runtime. Downgrade only after
			// the origin has passed its local capability check.
			downgrade: func() { rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion98) },
			publish: func() {
				alloc.disableTableBinds(alloc.getServiceBinds(old.ServiceID))
				s.handleBindChanged(alloc.Get(owner.serviceID, 0, 1, 1, pb.Sharding_None))
			},
		}
		remote.client = &client{service: c.service, logger: c.logger, cluster: c.cluster, client: transport}
		s.tableGroups.set(0, 1, remote)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		id := []byte("first-lock-restart")
		defer func() { assert.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{})) }()
		opts := newTestRowExclusiveOptions()
		if method == pb.Method_LockWriterFair {
			opts = newTestRowSharedOptions()
			opts.WriterFair = true
		}
		_, err := s.Lock(ctx, 1, newTestRows(1), id, opts)
		require.Equal(t, []pb.Method{method}, transport.methods)
		require.Same(t, ErrLockRouteRefreshed, err)
		require.False(t, owner.activeTxnHolder.hasActiveTxn(id))
		s.mu.RLock()
		_, retained := s.mu.remoteBindRefs[makeRemoteBindKey(old)]
		s.mu.RUnlock()
		require.False(t, retained)
		result, err := s.Lock(ctx, 1, newTestRows(1), id, opts)
		require.NoError(t, err)
		require.Equal(t, owner.serviceID, result.LockedOn.ServiceID)
		require.True(t, owner.activeTxnHolder.hasActiveTxn(id))
	})
}
