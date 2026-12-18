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
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/stretchr/testify/assert"
)

type blockingUnlockClient struct {
	unlockStarted chan struct{}
}

type deterministicUnlockErrorClient struct {
	err   error
	calls atomic.Int32
}

func (c *deterministicUnlockErrorClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	if req.Method != pb.Method_Unlock {
		return nil, errors.New("unexpected request")
	}
	c.calls.Add(1)
	return nil, c.err
}

func (c *deterministicUnlockErrorClient) AsyncSend(
	context.Context,
	*pb.Request,
) (*morpc.Future, error) {
	return nil, errors.New("unexpected async request")
}

func (c *deterministicUnlockErrorClient) Close() error { return nil }

type connectionUnlockErrorClient struct {
	deterministicUnlockErrorClient
	bind        pb.LockTable
	bindCalls   atomic.Int32
	failUnlocks int32
}

func (c *connectionUnlockErrorClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	switch req.Method {
	case pb.Method_Unlock:
		if c.calls.Add(1) <= c.failUnlocks {
			return nil, c.err
		}
		return &pb.Response{}, nil
	case pb.Method_GetBind:
		c.bindCalls.Add(1)
		resp := &pb.Response{}
		resp.GetBind.LockTable = c.bind
		return resp, nil
	default:
		return nil, errors.New("unexpected request")
	}
}

func TestIsRetryErrorTreatsLocalBackendGenerationErrorsAsAmbiguous(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		retry bool
	}{
		{
			name:  "exact backend create timeout",
			err:   morpc.ErrBackendCreateTimeout,
			retry: true,
		},
		{
			name: "wrapped exact backend create timeout",
			err: errors.Join(
				errors.New("cleanup failed"),
				morpc.ErrBackendCreateTimeout,
			),
			retry: true,
		},
		{
			name:  "backend closed by concurrent reset",
			err:   moerr.NewBackendClosedNoCtx(),
			retry: true,
		},
		{
			name:  "backend cannot connect",
			err:   moerr.NewBackendCannotConnectNoCtx(),
			retry: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.retry, isRetryError(test.err))
		})
	}
}

func (c *blockingUnlockClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method != pb.Method_Unlock {
		return nil, io.ErrClosedPipe
	}
	select {
	case c.unlockStarted <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *blockingUnlockClient) AsyncSend(context.Context, *pb.Request) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *blockingUnlockClient) Close() error { return nil }

type blockingBindRefreshClient struct {
	bindRefreshStarted chan struct{}
	unlockError        error
}

func (c *blockingBindRefreshClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	switch req.Method {
	case pb.Method_Unlock, pb.Method_GetTxnLock:
		if c.unlockError != nil {
			return nil, c.unlockError
		}
		return nil, io.ErrUnexpectedEOF
	case pb.Method_GetBind:
		select {
		case c.bindRefreshStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	default:
		return nil, io.ErrClosedPipe
	}
}

func (c *blockingBindRefreshClient) AsyncSend(context.Context, *pb.Request) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *blockingBindRefreshClient) Close() error { return nil }

type blockingGetLockClient struct {
	started chan struct{}
}

func (c *blockingGetLockClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method != pb.Method_GetTxnLock {
		return nil, io.ErrClosedPipe
	}
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *blockingGetLockClient) AsyncSend(context.Context, *pb.Request) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *blockingGetLockClient) Close() error { return nil }

type retryingGetLockClient struct {
	bind    pb.LockTable
	started chan struct{}
	release chan struct{}
}

// lostCoarsenedLockClient models the one state a lock client cannot resolve
// from the RPC result: the owner may have accepted the request just before the
// response was lost, or may never have received it.
type lostCoarsenedLockClient struct {
	bind pb.LockTable
}

type loseNthLockResponseClient struct {
	Client
	dropAt atomic.Int32
	locks  atomic.Int32
}

type ownerTxnSnapshotClient struct {
	waiter        pb.WaitTxn
	snapshotCalls int
	target        string
	err           error
}

type legacyLockOwnerClient struct {
	bind               pb.LockTable
	waiter             pb.WaitTxn
	lockRows           [][]byte
	lockOptions        pb.LockOptions
	lockCalls          int
	dropFirstLockReply bool
	getTxnLockCalls    int
	ownerSnapshotCalls int
}

type changingOwnerCapabilityClient struct {
	lockCalls int
}

type writerFairFallbackClient struct {
	methods []pb.Method
	opts    []pb.LockOptions
	newBind *pb.LockTable
}

type writerFairTransportErrorClient struct {
	bind    pb.LockTable
	methods []pb.Method
}

func (c *writerFairFallbackClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	c.methods = append(c.methods, req.Method)
	c.opts = append(c.opts, req.Lock.Options)
	if req.Method == pb.Method_LockWriterFair {
		return nil, moerr.NewNotSupportedNoCtx("legacy owner")
	}
	if req.Method != pb.Method_Lock {
		return nil, io.ErrClosedPipe
	}
	resp := acquireResponse()
	if c.newBind != nil {
		resp.NewBind = c.newBind
		return resp, nil
	}
	resp.Lock.Result.NewLockAdd = true
	resp.Lock.TxnWaitingListOnLockTableSupported = true
	resp.Lock.BatchUnlockSupported = true
	return resp, nil
}

func (c *writerFairFallbackClient) AsyncSend(
	context.Context,
	*pb.Request,
) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *writerFairFallbackClient) Close() error { return nil }

func (c *writerFairTransportErrorClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	c.methods = append(c.methods, req.Method)
	switch req.Method {
	case pb.Method_LockWriterFair:
		return nil, io.ErrUnexpectedEOF
	case pb.Method_GetBind:
		resp := &pb.Response{}
		resp.GetBind.LockTable = c.bind
		resp.GetBind.AllocatorID = c.bind.AllocatorID
		resp.GetBind.AllocatorVersion = c.bind.Version
		return resp, nil
	default:
		return nil, io.ErrClosedPipe
	}
}

func (c *writerFairTransportErrorClient) AsyncSend(
	context.Context,
	*pb.Request,
) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *writerFairTransportErrorClient) Close() error { return nil }

func TestRemoteWriterFairLockFallsBackToExclusiveBeforeLegacyAdmission(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26790,
			OriginTable: 26790,
			ServiceID:   "legacy-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		client := &writerFairFallbackClient{}
		remote := newRemoteLockTable(
			"new-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("writer-fair-fallback")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)

		txn.Lock()
		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			newTestRows(1),
			LockOptions{LockOptions: pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
				WriterFair:  true,
			}},
			func(_ pb.Result, err error) { lockErr = err },
		)
		require.NoError(t, lockErr)
		require.Equal(t,
			[]pb.Method{pb.Method_LockWriterFair, pb.Method_Lock},
			client.methods,
		)
		require.Equal(t, pb.LockMode_Shared, client.opts[0].Mode)
		require.True(t, client.opts[0].WriterFair)
		require.Equal(t, pb.LockMode_Exclusive, client.opts[1].Mode)
		require.False(t, client.opts[1].WriterFair)
		txn.Unlock()
	})
}

func TestRemoteWriterFairLockDoesNotFallbackAfterTransportError(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26791,
			OriginTable: 26791,
			ServiceID:   "indeterminate-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		client := &writerFairTransportErrorClient{bind: bind}
		remote := newRemoteLockTable(
			"new-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("writer-fair-indeterminate")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)

		txn.Lock()
		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			newTestRows(1),
			LockOptions{LockOptions: pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
				WriterFair:  true,
			}},
			func(_ pb.Result, err error) { lockErr = err },
		)
		require.True(t, moerr.IsMoErrCode(lockErr, moerr.ErrBackendCannotConnect))
		require.Equal(t,
			[]pb.Method{pb.Method_LockWriterFair, pb.Method_GetBind},
			client.methods,
		)
		holder := txn.lockHolders[bind.Group]
		require.NotNil(t, holder)
		require.Contains(t, holder.remoteUnlockRequiredTables(), bind.Table)
		txn.Unlock()
	})
}

func TestRemoteWriterFairExclusiveFallbackPreservesBindChange(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26792,
			OriginTable: 26792,
			ServiceID:   "legacy-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		newBind := bind
		newBind.ServiceID = "replacement-owner"
		newBind.Version++
		client := &writerFairFallbackClient{newBind: &newBind}
		var observedBind pb.LockTable
		remote := newRemoteLockTable(
			"new-origin",
			bind,
			client,
			func(value pb.LockTable) { observedBind = value },
			getLogger(""),
		)
		txnID := []byte("writer-fair-bind-change")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)

		txn.Lock()
		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			newTestRows(1),
			LockOptions{LockOptions: pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
				WriterFair:  true,
			}},
			func(_ pb.Result, err error) { lockErr = err },
		)
		require.ErrorIs(t, lockErr, ErrLockTableBindChanged)
		require.Equal(t,
			[]pb.Method{pb.Method_LockWriterFair, pb.Method_Lock},
			client.methods,
		)
		require.Equal(t, newBind, observedBind)
		txn.Unlock()
	})
}

func (c *changingOwnerCapabilityClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	if req.Method != pb.Method_Lock {
		return nil, io.ErrClosedPipe
	}
	c.lockCalls++
	resp := acquireResponse()
	resp.Lock.Result.NewLockAdd = true
	resp.Lock.TxnWaitingListOnLockTableSupported = c.lockCalls == 1
	return resp, nil
}

func (c *changingOwnerCapabilityClient) AsyncSend(
	context.Context,
	*pb.Request,
) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *changingOwnerCapabilityClient) Close() error { return nil }

func (c *legacyLockOwnerClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	switch req.Method {
	case pb.Method_Lock:
		c.lockCalls++
		c.lockRows = make([][]byte, len(req.Lock.Rows))
		for idx := range req.Lock.Rows {
			c.lockRows[idx] = append([]byte(nil), req.Lock.Rows[idx]...)
		}
		c.lockOptions = req.Lock.Options
		if c.dropFirstLockReply && c.lockCalls == 1 {
			return nil, io.ErrUnexpectedEOF
		}
		resp := acquireResponse()
		resp.Lock.Result.NewLockAdd = c.lockCalls == 1
		// A pre-v28 owner has no capability field on the wire, which decodes
		// to false in the new client.
		return resp, nil
	case pb.Method_GetTxnLock:
		c.getTxnLockCalls++
		resp := acquireResponse()
		resp.GetTxnLock.Value = int32(flagLockRow | flagLockExclusiveMode)
		resp.GetTxnLock.WaitingList = append(resp.GetTxnLock.WaitingList, c.waiter)
		return resp, nil
	case pb.Method_GetTxnWaitingListOnLockTable:
		c.ownerSnapshotCalls++
		return nil, moerr.NewNotSupportedNoCtx("legacy lock owner")
	default:
		return nil, io.ErrClosedPipe
	}
}

func (c *legacyLockOwnerClient) AsyncSend(
	context.Context,
	*pb.Request,
) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *legacyLockOwnerClient) Close() error { return nil }

func (c *ownerTxnSnapshotClient) Send(
	_ context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	if req.Method != pb.Method_GetTxnWaitingListOnLockTable {
		return nil, io.ErrClosedPipe
	}
	if c.err != nil {
		return nil, c.err
	}
	resp := acquireResponse()
	c.snapshotCalls++
	c.target = req.GetWaitingList.Txn.CreatedOn
	resp.GetWaitingList.WaitingList = append(
		resp.GetWaitingList.WaitingList,
		c.waiter,
	)
	return resp, nil
}

func (c *ownerTxnSnapshotClient) AsyncSend(
	context.Context,
	*pb.Request,
) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *ownerTxnSnapshotClient) Close() error { return nil }

func (c *loseNthLockResponseClient) Send(
	ctx context.Context,
	req *pb.Request,
) (*pb.Response, error) {
	resp, err := c.Client.Send(ctx, req)
	if err != nil || req.Method != pb.Method_Lock ||
		c.locks.Add(1) != c.dropAt.Load() {
		return resp, err
	}
	// The owner has completed the request. Drop only its response to exercise
	// the transport state that the origin cannot distinguish from no delivery.
	releaseResponse(resp)
	return nil, io.ErrUnexpectedEOF
}

func (c *lostCoarsenedLockClient) Send(_ context.Context, req *pb.Request) (*pb.Response, error) {
	switch req.Method {
	case pb.Method_Lock:
		return nil, io.ErrUnexpectedEOF
	case pb.Method_GetBind:
		resp := &pb.Response{}
		resp.GetBind.LockTable = c.bind
		resp.GetBind.AllocatorID = c.bind.AllocatorID
		resp.GetBind.AllocatorVersion = c.bind.Version
		return resp, nil
	default:
		return nil, io.ErrClosedPipe
	}
}

func (c *lostCoarsenedLockClient) AsyncSend(context.Context, *pb.Request) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *lostCoarsenedLockClient) Close() error { return nil }

func (c *retryingGetLockClient) Send(_ context.Context, req *pb.Request) (*pb.Response, error) {
	switch req.Method {
	case pb.Method_GetTxnLock:
		select {
		case c.started <- struct{}{}:
		default:
		}
		select {
		case <-c.release:
			return &pb.Response{}, nil
		default:
			return nil, io.ErrUnexpectedEOF
		}
	case pb.Method_GetBind:
		resp := &pb.Response{}
		resp.GetBind.LockTable = c.bind
		resp.GetBind.AllocatorID = c.bind.AllocatorID
		resp.GetBind.AllocatorVersion = c.bind.Version
		return resp, nil
	default:
		return nil, io.ErrClosedPipe
	}
}

func (c *retryingGetLockClient) AsyncSend(context.Context, *pb.Request) (*morpc.Future, error) {
	return nil, io.ErrClosedPipe
}

func (c *retryingGetLockClient) Close() error { return nil }

func TestRemoteCoarsenedLockTransportFailureKeepsBoundedRouting(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26646,
			OriginTable: 26646,
			ServiceID:   "owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		remote := newRemoteLockTable(
			"origin",
			bind,
			&lostCoarsenedLockClient{bind: bind},
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("lost-coarsened-range")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(6), "")
		defer reuse.Free(txn, nil)

		oldRows := newTestRows(1, 2, 5, 7)
		txn.Lock()
		require.NoError(t, txn.lockAdded(bind.Group, bind, oldRows, pb.LockOptions{}, getLogger("")))

		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			newTestRows(1, 8),
			LockOptions{
				LockOptions: pb.LockOptions{
					Granularity: pb.Granularity_Range,
					Mode:        pb.LockMode_Exclusive,
					Policy:      pb.WaitPolicy_Wait,
				},
				replaceTxnLocks: true,
			},
			func(_ pb.Result, err error) { lockErr = err },
		)
		require.Error(t, lockErr)

		// Remote unlock is by transaction ID, so the existing table entry is the
		// complete cleanup route for either owner outcome. The indeterminate path
		// must not consume capacity by appending speculative endpoints.
		locks := txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		require.Equal(t, oldRows, locks.all())
		locks.unref()
		txn.Unlock()
	})
}

func TestRemoteRepeatedRangeLostReplacementResponseStillUnlocks(t *testing.T) {
	holderTxn := []byte("remote-repeat-range")
	waiterTxn := []byte("remote-repeat-range-waiter")
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1", "s2"},
		time.Second*10,
		func(_ *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			const table = uint64(26761)
			_, err := owner.getLockTableWithCreate(
				ctx, 0, table, nil, pb.Sharding_None)
			require.NoError(t, err)

			client := &loseNthLockResponseClient{Client: origin.remote.client}
			client.dropAt.Store(3)
			origin.remote.client = client

			rangeOptions := newTestRangeExclusiveOptions()
			for range 2 {
				_, err = origin.Lock(
					ctx, table, newTestRows(1, 2), holderTxn, rangeOptions)
				require.NoError(t, err)
			}

			for idx, s := range []*service{owner, origin} {
				txn := s.activeTxnHolder.getActiveTxn(holderTxn, false, "")
				require.NotNil(t, txn)
				txn.RLock()
				keys := txn.lockHolders[0].tableKeys[table].slice()
				txn.RUnlock()
				expected := newTestRows(1, 2)
				if idx == 1 {
					// A v28 origin owns only the bounded route; the physical owner
					// keeps the complete range representation and wait-for graph.
					expected = expected[:1]
				}
				require.Equal(t, expected, keys.all())
				keys.unref()
			}

			_, err = origin.Lock(
				ctx, table, newTestRows(3), holderTxn, newTestRowExclusiveOptions())
			require.Error(t, err, "the owner response must be lost after commit")

			lt := owner.tableGroups.get(0, table).(*localLockTable)
			lt.mu.RLock()
			start, hasStart := lt.mu.store.Get(newTestRows(1)[0])
			end, hasEnd := lt.mu.store.Get(newTestRows(3)[0])
			lt.mu.RUnlock()
			require.True(t, hasStart)
			require.True(t, hasEnd)
			require.True(t, start.isLockRangeStart())
			require.True(t, end.isLockRangeEnd())

			// The origin keeps its bounded table route. The owner-side ledger is the
			// authoritative deadlock snapshot and unlock by txnID releases the owner's
			// committed replacement even though the response never arrived.
			originTxn := origin.activeTxnHolder.getActiveTxn(holderTxn, false, "")
			require.NotNil(t, originTxn)
			originTxn.RLock()
			originKeys := originTxn.lockHolders[0].tableKeys[table].slice()
			originTxn.RUnlock()
			require.Equal(t, newTestRows(1), originKeys.all())
			originKeys.unref()

			waiterDone := make(chan error, 1)
			go func() {
				_, lockErr := owner.Lock(
					ctx, table, newTestRows(3), waiterTxn,
					newTestRowExclusiveOptions())
				waiterDone <- lockErr
			}()
			waitWaiters(t, owner, table, newTestRows(3)[0], 1)

			seen := make(map[string]struct{})
			ok, err := originTxn.fetchWhoWaitingMe(
				ctx,
				origin.serviceID,
				holderTxn,
				func(waiter pb.WaitTxn, _ string) bool {
					seen[string(waiter.TxnID)] = struct{}{}
					return true
				},
				origin.getLockTable,
			)
			require.NoError(t, err)
			require.True(t, ok)
			require.Contains(t, seen, string(waiterTxn))

			require.NoError(t, origin.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			require.NoError(t, <-waiterDone)
			require.NoError(t, owner.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
			probeTxn := []byte("remote-repeat-range-probe")
			probe := newTestRangeExclusiveOptions()
			probe.Policy = pb.WaitPolicy_FastFail
			_, err = owner.Lock(ctx, table, newTestRows(1, 3), probeTxn, probe)
			require.NoError(t, err, "the lost-response replacement leaked")
			require.NoError(t, owner.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.MaxLockRowCount = 2
			c.MaxFixedSliceSize = 4
			c.TxnIterFunc = newTestTxnIterFunc(holderTxn, waiterTxn)
		},
	)
}

func TestRemoteExactRetryUsesAuthoritativeOwnerSnapshot(t *testing.T) {
	holderTxn := []byte("remote-exact-holder")
	waiterTxns := [][]byte{
		[]byte("remote-exact-waiter-2"),
		[]byte("remote-exact-waiter-3"),
	}
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"owner", "origin"},
		time.Second*10,
		func(_ *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			const table = uint64(26768)
			_, err := owner.getLockTableWithCreate(
				ctx, 0, table, nil, pb.Sharding_None)
			require.NoError(t, err)

			client := &loseNthLockResponseClient{Client: origin.remote.client}
			client.dropAt.Store(1)
			origin.remote.client = client

			rows := newTestRows(1, 2, 3)
			_, err = origin.Lock(
				ctx, table, rows, holderTxn, newTestRowExclusiveOptions())
			require.Error(t, err, "the owner response must be lost after commit")
			_, err = origin.Lock(
				ctx, table, rows, holderTxn, newTestRowExclusiveOptions())
			require.NoError(t, err, "the re-entrant retry must observe owner success")

			originTxn := origin.activeTxnHolder.getActiveTxn(holderTxn, false, "")
			require.NotNil(t, originTxn)
			originTxn.RLock()
			route := originTxn.lockHolders[0].tableKeys[table].slice()
			originTxn.RUnlock()
			require.Equal(t, rows[:1], route.all())
			route.unref()

			type waiterResult struct {
				txnID []byte
				err   error
			}
			waiterDone := make(chan waiterResult, len(waiterTxns))
			for idx, txnID := range waiterTxns {
				row := rows[idx+1]
				go func(txnID, row []byte) {
					_, lockErr := owner.Lock(
						ctx, table, [][]byte{row}, txnID,
						newTestRowExclusiveOptions())
					waiterDone <- waiterResult{txnID: txnID, err: lockErr}
				}(txnID, row)
				waitWaiters(t, owner, table, row, 1)
			}

			seen := make(map[string]struct{})
			ok, err := originTxn.fetchWhoWaitingMe(
				ctx,
				origin.serviceID,
				holderTxn,
				func(waiter pb.WaitTxn, _ string) bool {
					seen[string(waiter.TxnID)] = struct{}{}
					return true
				},
				origin.getLockTable,
			)
			require.NoError(t, err)
			require.True(t, ok)
			for _, txnID := range waiterTxns {
				require.Contains(t, seen, string(txnID))
			}

			require.NoError(t, origin.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			for range waiterTxns {
				result := <-waiterDone
				require.NoError(t, result.err)
				require.NoError(t, owner.Unlock(ctx, result.txnID, timestamp.Timestamp{}))
			}
		},
		func(c *Config) {
			c.MaxLockRowCount = 8
			c.MaxFixedSliceSize = 8
			c.TxnIterFunc = newTestTxnIterFunc(
				append([][]byte{holderTxn}, waiterTxns...)...)
		},
	)
}

func TestRemoteOwnerSnapshotCompactsOriginLedgerAcrossCapacitySkew(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"owner", "origin"},
		time.Second*10,
		func(_ *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			// Model two independently valid rolling configurations. Shared locks
			// stay exact at the owner, whose fixed slice can hold this request; the
			// v28 origin needs only a bounded table route because owner-side state
			// is authoritative for both wait-for traversal and transaction unlock.
			origin.cfg.MaxFixedSliceSize = 4
			origin.fsp = newFixedSlicePool(4)
			origin.activeTxnHolder.(*mapBasedTxnHolder).fsp = origin.fsp

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			const table = uint64(26775)
			_, err := owner.getLockTableWithCreate(
				ctx, 0, table, nil, pb.Sharding_None)
			require.NoError(t, err)

			compatibleTxn := []byte("remote-capacity-compatible-holder")
			_, err = owner.Lock(
				ctx, table, newTestRows(3), compatibleTxn,
				newTestRowSharedOptions())
			require.NoError(t, err)

			holderTxn := []byte("remote-capacity-holder")
			rows := newTestRows(1, 2, 3, 4, 5)
			_, err = origin.Lock(
				ctx, table, rows, holderTxn, newTestRowSharedOptions())
			require.NoError(t, err,
				"a negotiated owner snapshot must not turn physical success into an origin capacity error")
			ownerTxn := owner.activeTxnHolder.getActiveTxn(holderTxn, false, "")
			require.NotNil(t, ownerTxn)
			ownerTxn.RLock()
			ownerKeys := ownerTxn.lockHolders[0].tableKeys[table].slice()
			ownerTxn.RUnlock()
			require.Equal(t, rows, ownerKeys.all())
			ownerKeys.unref()

			originTxn := origin.activeTxnHolder.getActiveTxn(holderTxn, false, "")
			require.NotNil(t, originTxn)
			originTxn.RLock()
			holder := originTxn.lockHolders[0]
			route := holder.tableKeys[table].slice()
			_, negotiated := holder.ownerLocalWaitSnapshots()[table]
			originTxn.RUnlock()
			require.True(t, negotiated)
			require.Equal(t, rows[:1], route.all())
			route.unref()

			require.NoError(t, origin.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			require.Nil(t, owner.activeTxnHolder.getActiveTxn(holderTxn, false, ""),
				"table-scoped remote unlock must release every owner-side exact row")
			require.NoError(t, owner.Unlock(ctx, compatibleTxn, timestamp.Timestamp{}))

			probeTxn := []byte("remote-capacity-probe")
			probeOptions := newTestRowExclusiveOptions()
			probeOptions.Policy = pb.WaitPolicy_FastFail
			_, err = owner.Lock(ctx, table, rows, probeTxn, probeOptions)
			require.NoError(t, err)
			require.NoError(t, owner.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.MaxLockRowCount = 4
			c.MaxFixedSliceSize = 8
		},
	)
}

func TestRemoteCoarseningUsesOwnerRepresentationForDeadlockProbes(t *testing.T) {
	holderTxn := []byte("remote-divergent-holder")
	waiterTxn := []byte("remote-divergent-interior-waiter")
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"owner", "origin"},
		time.Second*10,
		func(_ *lockTableAllocator, services []*service) {
			owner, origin := services[0], services[1]
			// Model a rolling configuration boundary: the origin wants to
			// coarsen sooner, while the authoritative owner can still retain the
			// complete Exact request.
			origin.cfg.MaxLockRowCount = 2

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			const table = uint64(26769)
			_, err := owner.getLockTableWithCreate(
				ctx, 0, table, nil, pb.Sharding_None)
			require.NoError(t, err)

			rows := newTestRows(1, 2, 3)
			_, err = origin.Lock(
				ctx, table, rows, holderTxn, newTestRowExclusiveOptions())
			require.NoError(t, err)
			defer func() {
				_ = origin.Unlock(context.Background(), holderTxn, timestamp.Timestamp{})
			}()

			waiterDone := make(chan error, 1)
			go func() {
				_, lockErr := owner.Lock(
					ctx,
					table,
					newTestRows(2),
					waiterTxn,
					newTestRowExclusiveOptions(),
				)
				waiterDone <- lockErr
			}()
			waitWaiters(t, owner, table, newTestRows(2)[0], 1)

			originTxn := origin.activeTxnHolder.getActiveTxn(holderTxn, false, "")
			require.NotNil(t, originTxn)
			seen := make(map[string]struct{})
			ok, err := originTxn.fetchWhoWaitingMe(
				ctx,
				origin.serviceID,
				holderTxn,
				func(waiter pb.WaitTxn, _ string) bool {
					seen[string(waiter.TxnID)] = struct{}{}
					return true
				},
				origin.getLockTable,
			)
			require.NoError(t, err)
			require.True(t, ok)
			require.Contains(t, seen, string(waiterTxn))

			require.NoError(t, origin.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			require.NoError(t, <-waiterDone)
			require.NoError(t, owner.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
		},
		func(c *Config) {
			c.MaxLockRowCount = 8
			c.MaxFixedSliceSize = 8
			c.TxnIterFunc = newTestTxnIterFunc(holderTxn, waiterTxn)
		},
	)
}

func TestRemoteTxnSnapshotUsesNegotiatedOwnerLocalRPC(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26770,
			OriginTable: 26770,
			ServiceID:   "legacy-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		row := newTestRows(7)[0]
		waiter := pb.WaitTxn{
			TxnID:     []byte("legacy-owner-waiter"),
			CreatedOn: "waiter-origin",
		}
		client := &ownerTxnSnapshotClient{waiter: waiter}
		remote := newRemoteLockTable(
			"origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)

		holderTxnID := []byte("legacy-owner-holder")
		txn := newActiveTxn(
			holderTxnID,
			string(holderTxnID),
			newFixedSlicePool(8),
			"",
		)
		defer reuse.Free(txn, nil)
		txn.Lock()
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			[][]byte{row},
			newTestRowExclusiveOptions(),
			getLogger(""),
		))
		txn.markOwnerLocalWaitSnapshotLocked(bind.Group, bind.Table)
		txn.Unlock()

		seen := make(map[string]struct{})
		ok, err := txn.fetchWhoWaitingMe(
			context.Background(),
			"origin",
			holderTxnID,
			func(value pb.WaitTxn, _ string) bool {
				seen[string(value.TxnID)] = struct{}{}
				return true
			},
			func(context.Context, uint32, uint64) (lockTable, error) {
				return remote, nil
			},
		)
		require.NoError(t, err)
		require.True(t, ok)
		require.Contains(t, seen, string(waiter.TxnID))
		require.Equal(t, 1, client.snapshotCalls)
		require.Equal(t, bind.ServiceID, client.target)
	})
}

func TestOwnerSnapshotCapabilityLossFencesTransaction(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26773,
			OriginTable: 26773,
			ServiceID:   "owner-after-downgrade",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		client := &ownerTxnSnapshotClient{
			err: moerr.NewNotSupportedNoCtx("owner-local snapshot disabled"),
		}
		remote := newRemoteLockTable(
			"snapshot-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)

		txnID := []byte("snapshot-capability-loss")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)
		txn.Lock()
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			newTestRows(1),
			newTestRowExclusiveOptions(),
			getLogger(""),
		))
		txn.markOwnerLocalWaitSnapshotLocked(bind.Group, bind.Table)
		txn.Unlock()

		ok, err := txn.fetchWhoWaitingMe(
			context.Background(),
			"snapshot-origin",
			txnID,
			func(pb.WaitTxn, string) bool { return true },
			func(context.Context, uint32, uint64) (lockTable, error) {
				return remote, nil
			},
		)
		require.False(t, ok)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
		txn.RLock()
		require.True(t, txn.bindChanged,
			"a negotiated capability loss must fence future lock operations")
		txn.RUnlock()
	})
}

func TestNewOriginKeepsExactTraversalAgainstLegacyOwner(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26771,
			OriginTable: 26771,
			ServiceID:   "legacy-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		logicalRows := newTestRows(1, 3, 5, 7)
		waiter := pb.WaitTxn{TxnID: []byte("legacy-waiter"), CreatedOn: "legacy-origin"}
		client := &legacyLockOwnerClient{bind: bind, waiter: waiter}
		remote := newRemoteLockTable(
			"new-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)

		txnID := []byte("new-origin-txn")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)
		txn.Lock()
		rows, opts, replace := txn.coarsenLockRequest(
			bind.Group,
			bind.Table,
			logicalRows,
			newTestRowExclusiveOptions(),
			2,
		)
		require.True(t, replace)
		require.Len(t, rows, 2)

		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			rows,
			LockOptions{
				LockOptions:     opts,
				replaceTxnLocks: true,
				originalRows:    logicalRows,
				originalOptions: newTestRowExclusiveOptions(),
			},
			func(_ pb.Result, err error) { lockErr = err },
		)
		require.NoError(t, lockErr)
		txn.Unlock()

		// The new origin must not send its local compact plan to an owner whose
		// capability is unknown. That keeps an old owner's physical locks and
		// the origin's legacy GetTxnLock probes in the same exact representation.
		require.Equal(t, logicalRows, client.lockRows)
		require.Equal(t, pb.Granularity_Row, client.lockOptions.Granularity)
		txn.RLock()
		holder := txn.lockHolders[bind.Group]
		_, negotiated := holder.ownerLocalWaitSnapshots()[bind.Table]
		recorded := holder.tableKeys[bind.Table].slice()
		txn.RUnlock()
		require.False(t, negotiated)
		require.Equal(t, logicalRows, recorded.all())
		recorded.unref()

		seen := make(map[string]struct{})
		ok, err := txn.fetchWhoWaitingMe(
			context.Background(),
			"new-origin",
			txnID,
			func(value pb.WaitTxn, _ string) bool {
				seen[string(value.TxnID)] = struct{}{}
				return true
			},
			func(context.Context, uint32, uint64) (lockTable, error) {
				return remote, nil
			},
		)
		require.NoError(t, err)
		require.True(t, ok)
		require.Contains(t, seen, string(waiter.TxnID))
		require.Equal(t, len(logicalRows), client.getTxnLockCalls)
		require.Zero(t, client.ownerSnapshotCalls)
	})
}

func TestLegacyOwnerRetryRepairsExactProbeLedger(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26774,
			OriginTable: 26774,
			ServiceID:   "legacy-owner-after-lost-response",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		logicalRows := newTestRows(1, 3, 5, 7)
		waiter := pb.WaitTxn{TxnID: []byte("legacy-retry-waiter"), CreatedOn: "waiter-origin"}
		client := &legacyLockOwnerClient{
			bind:               bind,
			waiter:             waiter,
			dropFirstLockReply: true,
		}
		remote := newRemoteLockTable(
			"new-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)

		txnID := []byte("legacy-lost-response-txn")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(4), "")
		defer reuse.Free(txn, nil)
		txn.Lock()
		rows, opts, replace := txn.coarsenLockRequest(
			bind.Group,
			bind.Table,
			logicalRows,
			newTestRowExclusiveOptions(),
			2,
		)
		require.True(t, replace)
		lockOpts := LockOptions{
			LockOptions:     opts,
			replaceTxnLocks: true,
			originalRows:    logicalRows,
			originalOptions: newTestRowExclusiveOptions(),
		}
		lockOnce := func() error {
			var lockErr error
			remote.lock(
				context.Background(),
				txn,
				rows,
				lockOpts,
				func(_ pb.Result, err error) { lockErr = err },
			)
			return lockErr
		}
		require.Error(t, lockOnce(),
			"the first owner success is intentionally ambiguous")
		require.NoError(t, lockOnce(),
			"the acknowledged re-entry must repair legacy probe coverage")
		txn.Unlock()

		txn.RLock()
		holder := txn.lockHolders[bind.Group]
		recorded := holder.tableKeys[bind.Table].slice()
		uncertain := len(holder.uncertainLockKeys()[bind.Table])
		txn.RUnlock()
		require.Equal(t, logicalRows, recorded.all())
		recorded.unref()
		require.Zero(t, uncertain)

		seen := make(map[string]struct{})
		ok, err := txn.fetchWhoWaitingMe(
			context.Background(),
			"new-origin",
			txnID,
			func(value pb.WaitTxn, _ string) bool {
				seen[string(value.TxnID)] = struct{}{}
				return true
			},
			func(context.Context, uint32, uint64) (lockTable, error) {
				return remote, nil
			},
		)
		require.NoError(t, err)
		require.True(t, ok)
		require.Contains(t, seen, string(waiter.TxnID))
		require.Equal(t, len(logicalRows), client.getTxnLockCalls)
		require.Zero(t, client.ownerSnapshotCalls)
	})
}

func TestLegacyOwnerProbeCapacityFailureFencesTransaction(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26775,
			OriginTable: 26775,
			ServiceID:   "larger-legacy-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		client := &legacyLockOwnerClient{bind: bind}
		remote := newRemoteLockTable(
			"smaller-new-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("legacy-capacity-fence")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(4), "")
		defer reuse.Free(txn, nil)

		txn.Lock()
		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			newTestRows(1, 2, 3, 4, 5),
			LockOptions{LockOptions: newTestRowExclusiveOptions()},
			func(_ pb.Result, err error) { lockErr = err },
		)
		txn.Unlock()
		require.Error(t, lockErr)

		txn.RLock()
		require.True(t, txn.bindChanged)
		holder := txn.lockHolders[bind.Group]
		route := holder.tableKeys[bind.Table].slice()
		txn.RUnlock()
		require.Len(t, route.all(), 1,
			"an unsafe legacy probe overflow may retain only a bounded cleanup route")
		route.unref()
	})
}

func TestNegotiatedOwnerSnapshotCapabilityCannotDowngradeInTxn(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26772,
			OriginTable: 26772,
			ServiceID:   "changing-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		client := &changingOwnerCapabilityClient{}
		remote := newRemoteLockTable(
			"origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("capability-generation")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)

		lockOne := func(row byte) error {
			var lockErr error
			txn.Lock()
			remote.lock(
				context.Background(),
				txn,
				newTestRows(row),
				LockOptions{LockOptions: newTestRowExclusiveOptions()},
				func(_ pb.Result, err error) { lockErr = err },
			)
			txn.Unlock()
			return lockErr
		}

		require.NoError(t, lockOne(1))
		txn.RLock()
		require.True(t, txn.hasOwnerLocalWaitSnapshotLocked(bind.Group, bind.Table))
		txn.RUnlock()

		require.ErrorIs(t, lockOne(2), ErrLockTableBindChanged)
		txn.RLock()
		require.True(t, txn.bindChanged)
		require.True(t, txn.hasOwnerLocalWaitSnapshotLocked(bind.Group, bind.Table))
		recorded := txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		txn.RUnlock()
		require.Equal(t, newTestRows(1), recorded.all(),
			"downgrade must not reinterpret the existing owner-snapshot ledger")
		recorded.unref()
	})
}

func TestProxyPhysicalHolderRequiresV28OwnerCapability(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26773,
			OriginTable: 26773,
			ServiceID:   "legacy-proxy-owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		client := &legacyLockOwnerClient{bind: bind}
		remote := newRemoteLockTable(
			"proxy-origin",
			bind,
			client,
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("proxy-capability-fence")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(4), "")
		defer reuse.Free(txn, nil)

		txn.Lock()
		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			newTestRows(1),
			LockOptions{
				LockOptions:                   newTestRowSharedOptions(),
				requireOwnerLocalWaitSnapshot: true,
			},
			func(_ pb.Result, err error) { lockErr = err },
		)
		txn.Unlock()
		require.ErrorIs(t, lockErr, ErrLockTableBindChanged)

		txn.RLock()
		require.True(t, txn.bindChanged)
		require.True(t, txn.isRemoteUnlockRequiredLocked(bind.Group, bind.Table))
		route := txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		txn.RUnlock()
		require.Equal(t, newTestRows(1), route.all(),
			"a rejected proxy generation must retain its already-granted cleanup route")
		route.unref()
	})
}

func TestRemoteMixedModeTransportFailureKeepsExistingCleanupRoute(t *testing.T) {
	reuse.RunReuseTests(func() {
		bind := pb.LockTable{
			Group:       0,
			Table:       26714,
			OriginTable: 26714,
			ServiceID:   "owner",
			Version:     1,
			Valid:       true,
			AllocatorID: "allocator",
		}
		remote := newRemoteLockTable(
			"origin",
			bind,
			&lostCoarsenedLockClient{bind: bind},
			func(pb.LockTable) {},
			getLogger(""),
		)
		txnID := []byte("lost-mixed-exact-rows")
		txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
		defer reuse.Free(txn, nil)

		shared := newTestRowSharedOptions()
		oldRows := newTestRows(1, 2, 5, 7)
		incomingRows := newTestRows(8, 9)
		exclusive := newTestRowExclusiveOptions()
		txn.Lock()
		require.NoError(t, txn.lockAdded(
			bind.Group,
			bind,
			oldRows,
			shared,
			getLogger(""),
		))
		rows, opts, replaceTxnLocks := txn.coarsenLockRequest(
			bind.Group,
			bind.Table,
			incomingRows,
			exclusive,
			3,
		)
		require.False(t, replaceTxnLocks)
		require.Equal(t, incomingRows, rows)

		var lockErr error
		remote.lock(
			context.Background(),
			txn,
			rows,
			LockOptions{LockOptions: opts},
			func(_ pb.Result, err error) { lockErr = err },
		)
		require.Error(t, lockErr)

		// The existing table route is sufficient for cleanup. An indeterminate
		// request must not grow the origin ledger speculatively or create a
		// confirmed wait-for probe.
		locks := txn.lockHolders[bind.Group].tableKeys[bind.Table].slice()
		require.Equal(t, oldRows, locks.all())
		locks.unref()
		require.Empty(t, txn.lockHolders[bind.Group].uncertainLockKeys())
		require.Contains(t,
			txn.lockHolders[bind.Group].nonCoarsenableTables(),
			bind.Table,
		)
		txn.Unlock()
	})
}

func TestRemoteGetLockWithContextStopsOnCancellation(t *testing.T) {
	client := &blockingGetLockClient{started: make(chan struct{}, 1)}
	remote := newRemoteLockTable(
		"s1",
		pb.LockTable{ServiceID: "s2", Table: 1, Valid: true},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	called := false
	go func() {
		done <- remote.getLock(ctx, []byte("row"), pb.WaitTxn{TxnID: []byte("txn")}, func(Lock) {
			called = true
		})
	}()
	<-client.started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.False(t, called)
}

func TestRemoteGetLockPreservesCancellationDuringBindRefresh(t *testing.T) {
	client := &blockingBindRefreshClient{bindRefreshStarted: make(chan struct{}, 1)}
	remote := newRemoteLockTable(
		"s1",
		pb.LockTable{ServiceID: "s2", Table: 1, OriginTable: 1, Valid: true},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- remote.getLock(ctx, []byte("row"), pb.WaitTxn{TxnID: []byte("txn")}, func(Lock) {})
	}()
	<-client.bindRefreshStarted
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestDeadlockDetectorCloseCancelsRemoteGetLockRetry(t *testing.T) {
	bind := pb.LockTable{
		Group:       0,
		Table:       1,
		OriginTable: 1,
		ServiceID:   "s2",
		Version:     1,
		Valid:       true,
		AllocatorID: "allocator-1",
	}
	client := &retryingGetLockClient{
		bind:    bind,
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	remote := newRemoteLockTable(
		"s1",
		bind,
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	callbackCalled := make(chan struct{}, 1)
	abortCalled := make(chan struct{}, 1)
	d := newDeadlockDetector(
		getLogger(""),
		func(ctx context.Context, _ pb.WaitTxn, _ *waiters) (bool, error) {
			err := remote.getLock(ctx, []byte("row"), pb.WaitTxn{TxnID: []byte("holder")}, func(Lock) {
				callbackCalled <- struct{}{}
			})
			return err == nil, err
		},
		func(pb.WaitTxn, error) { abortCalled <- struct{}{} },
	)
	require.NoError(t, d.check([]byte("holder"), pb.WaitTxn{TxnID: []byte("waiter")}))
	<-client.started

	closed := make(chan struct{})
	go func() {
		d.close()
		close(closed)
	}()

	returnedPromptly := false
	select {
	case <-closed:
		returnedPromptly = true
	case <-time.After(time.Second):
		close(client.release)
		<-closed
	}
	require.True(t, returnedPromptly, "detector close remained blocked in remote GetTxnLock retry")
	select {
	case <-callbackCalled:
		t.Fatal("remote lock callback ran after detector cancellation")
	default:
	}
	select {
	case <-abortCalled:
		t.Fatal("deadlock abort callback ran after detector cancellation")
	default:
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	require.Empty(t, d.mu.activeCheckTxn)
}

func TestDeadlockDetectorRemoteGetLockTimeoutReleasesWorkers(t *testing.T) {
	oldTimeout := remoteLockSnapshotTimeout
	remoteLockSnapshotTimeout = 100 * time.Millisecond
	defer func() { remoteLockSnapshotTimeout = oldTimeout }()

	client := &blockingGetLockClient{started: make(chan struct{}, deadlockCheckTaskCount+1)}
	remote := newRemoteLockTable(
		"s1",
		pb.LockTable{ServiceID: "s2", Table: 1, Valid: true},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	type result struct {
		txnID string
		err   error
	}
	finished := make(chan result, deadlockCheckTaskCount+1)
	abortCalled := make(chan struct{}, 1)
	d := newDeadlockDetector(
		getLogger(""),
		func(ctx context.Context, txn pb.WaitTxn, _ *waiters) (bool, error) {
			err := remote.getLock(ctx, []byte("row"), txn, func(Lock) {})
			finished <- result{txnID: string(txn.TxnID), err: err}
			return false, err
		},
		func(pb.WaitTxn, error) { abortCalled <- struct{}{} },
	)
	defer d.close()

	for i := 0; i < deadlockCheckTaskCount; i++ {
		txnID := []byte{byte(i + 1)}
		require.NoError(t, d.check([]byte("holder"), pb.WaitTxn{TxnID: txnID}))
	}
	for i := 0; i < deadlockCheckTaskCount; i++ {
		select {
		case <-client.started:
		case <-time.After(time.Second):
			t.Fatal("deadlock detector worker did not start remote snapshot lookup")
		}
	}

	require.NoError(t, d.check([]byte("holder"), pb.WaitTxn{TxnID: []byte("next")}))
	seenNext := false
	for i := 0; i < deadlockCheckTaskCount+1; i++ {
		select {
		case r := <-finished:
			require.ErrorIs(t, r.err, context.DeadlineExceeded)
			seenNext = seenNext || r.txnID == "next"
		case <-time.After(time.Second):
			t.Fatal("remote snapshot timeout did not release detector workers")
		}
	}
	require.True(t, seenNext, "queued deadlock check was not processed")
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return len(d.mu.activeCheckTxn) == 0
	}, time.Second, time.Millisecond)
	select {
	case <-abortCalled:
		t.Fatal("deadlock abort callback ran after a snapshot timeout")
	default:
	}
}

func TestRemoteUnlockWithContextStopsOnCancellation(t *testing.T) {
	defer leaktest.AfterTest(t)()

	client := &blockingUnlockClient{unlockStarted: make(chan struct{}, 1)}
	failed := &failOnceSendClient{Client: client, method: pb.Method_Unlock, err: &net.OpError{Op: "write", Net: "unix", Err: syscall.EPIPE}}

	remote := newRemoteLockTable(
		"s1",
		pb.LockTable{ServiceID: "s2", Table: 1},
		failed,
		func(pb.LockTable) {},
		getLogger(""),
	)
	txnID := []byte("unknown-commit")
	txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- remote.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{})
	}()
	defer func() {
		cancel()
		<-finished
		reuse.Free(txn, nil)
	}()

	select {
	case <-client.unlockStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "remote unlock did not start")
	}
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		require.FailNow(t, "remote unlock ignored cancellation")
	}
}

func TestRemoteUnlockReturnsDeterministicOwnerErrorWithoutRetryLoop(t *testing.T) {
	client := &deterministicUnlockErrorClient{err: ErrTxnNotFound}
	remote := newRemoteLockTable(
		"s1",
		pb.LockTable{ServiceID: "s2", Table: 1},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	txnID := []byte("deterministic-owner-rejection")
	txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")
	defer reuse.Free(txn, nil)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := remote.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{})
	require.ErrorIs(t, err, ErrTxnNotFound)
	require.Equal(t, int32(1), client.calls.Load(),
		"a deterministic owner rejection must be returned, not replayed forever")
}

type coldUnlockClient struct {
	Client
	bind    pb.LockTable
	methods []pb.Method
	unlock  func(context.Context, *pb.Request) error
}

func (c *coldUnlockClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	c.methods = append(c.methods, req.Method)
	switch req.Method {
	case pb.Method_Lock:
		resp := acquireResponse()
		resp.Lock.Result.LockedOn = c.bind
		resp.Lock.Result.NewLockAdd = true
		return resp, nil
	case pb.Method_GetBind:
		resp := acquireResponse()
		resp.GetBind.LockTable = c.bind
		return resp, nil
	case pb.Method_Unlock:
		if err := c.unlock(ctx, req); err != nil {
			return nil, err
		}
		return acquireResponse(), nil
	default:
		return nil, errors.New("unexpected cold unlock RPC")
	}
}

func TestColdUnlockTimeoutRetainsTxnUntilAck(t *testing.T) {
	logger := getLogger("")
	fsp := newFixedSlicePool(16)
	s := &service{
		serviceID:        "origin",
		logger:           logger,
		fsp:              fsp,
		clock:            clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, 0),
		tableGroups:      &lockTableHolders{service: "origin", logger: logger, holders: make(map[uint32]*lockTableHolder)},
		activeTxnHolder:  newMapBasedTxnHandler("origin", logger, fsp, nil, nil, nil),
		deadlockDetector: &detector{},
	}
	s.cfg.MaxLockRowCount = 16
	s.mu.lockTableRef = make(map[uint32]refs.KeyedCount[uint64])
	s.mu.remoteBindRefs = make(map[remoteBindKey]remoteBindRef)
	s.mu.status = pb.Status_ServiceLockEnable
	s.lifecycle.ctx, s.lifecycle.cancel = context.WithCancel(t.Context())
	defer s.lifecycle.cancel()
	bind := pb.LockTable{Table: 2, OriginTable: 2, ServiceID: "owner", Version: 1, Valid: true}
	transport := &coldUnlockClient{bind: bind}
	s.remote.client = transport
	s.tableGroups.set(0, bind.Table, newRemoteLockTable(s.serviceID, bind, transport, nil, logger))
	id := []byte("cold-replacement")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := s.Lock(ctx, bind.Table, newTestRows(1), id, newTestRowExclusiveOptions())
	require.NoError(t, err)
	s.checkCanMoveGroupTables()
	attempt := 0
	transport.unlock = func(ctx context.Context, req *pb.Request) error {
		attempt++
		require.NoError(t, ctx.Err())
		require.Equal(t, id, req.Unlock.TxnID)
		require.Equal(t, bind, req.LockTable)
		require.False(t, s.activeTxnHolder.empty())
		require.Len(t, s.mu.remoteBindRefs, 1)
		require.True(t, s.isStatus(pb.Status_ServiceLockWaiting))
		if attempt == 1 {
			return moerr.NewRPCTimeoutNoCtx()
		}
		return nil
	}
	require.NoError(t, s.UnlockWithContext(ctx, id, timestamp.Timestamp{}))
	require.Equal(t, []pb.Method{pb.Method_Lock, pb.Method_Unlock, pb.Method_GetBind, pb.Method_Unlock}, transport.methods)
	require.True(t, s.activeTxnHolder.empty())
	require.Empty(t, s.mu.remoteBindRefs)
	require.True(t, s.isStatus(pb.Status_ServiceUnLockSucc))
}

func TestRemoteUnlockConnectionFailureRefreshesBind(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{"broken pipe", &net.OpError{Op: "write", Net: "tcp", Err: &os.SyscallError{Syscall: "write", Err: syscall.EPIPE}}},
		{"connection reset", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}},
		{"wrapped broken pipe", errors.Join(errors.New("RPC send failed"), syscall.EPIPE)},
		{"typed connection reset", moerr.NewConnectionReset(context.Background())},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, changed := range []bool{false, true} {
				name := "same owner retry"
				if changed {
					name = "reassigned owner cleanup"
				}
				t.Run(name, func(t *testing.T) {
					bind := pb.LockTable{ServiceID: "s2", Table: 1, OriginTable: 1, Valid: true, Version: 1}
					newBind := bind
					if changed {
						newBind.ServiceID = "s1"
						newBind.Version++
					}
					client := &connectionUnlockErrorClient{
						deterministicUnlockErrorClient: deterministicUnlockErrorClient{err: test.err},
						bind:                           newBind, failUnlocks: 1,
					}
					var replacements []pb.LockTable
					remote := newRemoteLockTable("s1", bind, client,
						func(b pb.LockTable) { replacements = append(replacements, b) }, getLogger(""))
					txn := newActiveTxn([]byte("transport-unlock"), "s1", newFixedSlicePool(8), "")
					defer reuse.Free(txn, nil)
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					require.NoError(t, remote.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{}))
					require.Equal(t, int32(1), client.bindCalls.Load())
					if changed {
						require.Equal(t, int32(1), client.calls.Load())
						require.Equal(t, []pb.LockTable{newBind}, replacements)
					} else {
						require.Equal(t, int32(2), client.calls.Load())
						require.Empty(t, replacements)
					}
				})
			}
		})
	}
}

func TestRemoteUnlockWithContextCancelsBindRefresh(t *testing.T) {
	defer leaktest.AfterTest(t)()

	client := &blockingBindRefreshClient{
		bindRefreshStarted: make(chan struct{}, 1),
		unlockError:        &net.OpError{Op: "write", Net: "unix", Err: syscall.EPIPE},
	}
	remote := newRemoteLockTable(
		"s1",
		pb.LockTable{ServiceID: "s2", Table: 1},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	txnID := []byte("unknown-commit-bind-refresh")
	txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- remote.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{})
	}()

	select {
	case <-client.bindRefreshStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "remote unlock did not start bind refresh")
	}
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		require.FailNow(t, "remote bind refresh ignored cancellation")
	}
}

func TestRemoteNewBindRefreshHonorsContext(t *testing.T) {
	defer leaktest.AfterTest(t)()

	client := &blockingBindRefreshClient{bindRefreshStarted: make(chan struct{}, 1)}
	bind := pb.LockTable{
		Group: 0, Table: 1, OriginTable: 1,
		ServiceID: "s2", Version: 1, Valid: true,
	}
	newBind := bind
	newBind.ServiceID = "s3"
	newBind.Version++
	remote := newRemoteLockTable(
		"s1",
		bind,
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	remote.allocatorStateProvider = func() allocatorState { return allocatorState{} }
	remote.allocatorBindChangedHandler = func(
		context.Context,
		string,
		pb.LockTable,
		pb.LockTable,
		allocatorState,
		allocatorState,
	) error {
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- remote.maybeHandleBindChanged(ctx, &pb.Response{NewBind: &newBind})
	}()

	select {
	case <-client.bindRefreshStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "remote bind refresh did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		require.FailNow(t, "remote bind refresh ignored cancellation")
	}
}

func TestLockRemote(t *testing.T) {
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			txn.Lock()
			defer txn.Unlock()
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				assert.NoError(t, err)
			})
			reuse.Free(txn, nil)
		},
		func(lt pb.LockTable) {},
	)
}

func TestLockRemoteChecksBindChangedAfterRPC(t *testing.T) {
	reqArrived := make(chan struct{})
	releaseResp := make(chan struct{})
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1", Table: 1, Valid: true, Version: 1},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					close(reqArrived)
					<-releaseResp
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			defer reuse.Free(txn, nil)

			errC := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
				defer cancel()
				txn.Lock()
				defer txn.Unlock()
				l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
					errC <- err
				})
			}()

			<-reqArrived
			txn.Lock()
			txn.bindChanged = true
			txn.Unlock()
			close(releaseResp)

			err := <-errC
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			txn.Lock()
			require.Empty(t, txn.getHoldLocksLocked(0).tableBinds)
			txn.Unlock()
		},
		func(lt pb.LockTable) {},
	)
}

func TestIssue20747(t *testing.T) {
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					writeResponse(getLogger(""), cancel, resp, io.EOF, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			txn.Lock()
			defer txn.Unlock()
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect))
			})
			reuse.Free(txn, nil)
		},
		func(lt pb.LockTable) {},
	)
}

func TestLockRemoteWithContextTimeoutTracksLockForUnlock(t *testing.T) {
	unlockCalled := make(chan struct{})
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					// Simulate a slow or dropped response. The server just waits for
					// the client context to expire.
					<-ctx.Done()
				},
			)
			s.RegisterMethodHandler(
				pb.Method_Unlock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					close(unlockCalled)
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn-timeout")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			closed := false
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			txn.Lock()
			defer func() {
				txn.Unlock()
				if !closed {
					reuse.Free(txn, nil)
				}
			}()

			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			})
			holder := txn.getHoldLocksLocked(l.bind.Group)
			require.Contains(t, holder.tableKeys, l.bind.Table)
			require.Contains(t, holder.tableBinds, l.bind.Table)
			require.Contains(t, holder.uncertainLockKeys()[l.bind.Table], string([]byte{1}))

			require.NoError(t, txn.close(txnID, timestamp.Timestamp{}, func(pb.LockTable) (lockTable, error) {
				return l, nil
			}, l.logger))
			closed = true
			select {
			case <-unlockCalled:
			default:
				require.Fail(t, "expected remote unlock")
			}
		},
		func(lt pb.LockTable) {},
	)
}

func TestLockRemoteWithCanceledContextBeforeSendSkipsRemoteTracking(t *testing.T) {
	bind := pb.LockTable{ServiceID: "s1", Valid: true}
	lockCalled := make(chan struct{}, 1)
	unlockCalled := make(chan struct{}, 1)
	runRemoteLockTableTests(
		t,
		bind,
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					lockCalled <- struct{}{}
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
			s.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = bind
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
			s.RegisterMethodHandler(
				pb.Method_Unlock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					unlockCalled <- struct{}{}
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn-canceled-before-send")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			closed := false
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			txn.Lock()
			defer func() {
				txn.Unlock()
				if !closed {
					reuse.Free(txn, nil)
				}
			}()

			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				require.Error(t, err)
			})
			holder := txn.getHoldLocksLocked(l.bind.Group)
			require.NotContains(t, holder.tableKeys, l.bind.Table)
			require.NotContains(t, holder.tableBinds, l.bind.Table)

			require.NoError(t, txn.close(txnID, timestamp.Timestamp{}, func(pb.LockTable) (lockTable, error) {
				return l, nil
			}, l.logger))
			closed = true
			select {
			case <-unlockCalled:
				require.Fail(t, "remote unlock should not be sent when the lock request was never attempted")
			default:
			}
			select {
			case <-lockCalled:
				require.Fail(t, "lock request should not be sent after caller context is already canceled")
			default:
			}
		},
		func(lt pb.LockTable) {},
	)
}

func TestRemoteNewBindFromNewAllocatorPurgesStaleBinds(t *testing.T) {
	runRPCTests(
		t,
		func(c Client, server Server) {
			logger := getLogger("")
			oldAllocator := allocatorState{id: "old-allocator", version: 100}
			newAllocator := allocatorState{id: "new-allocator", version: 90}
			staleA := pb.LockTable{
				Group:       0,
				Table:       1,
				OriginTable: 1,
				ServiceID:   "old-service",
				Version:     oldAllocator.version,
				Valid:       true,
				AllocatorID: oldAllocator.id,
			}
			currentA := pb.LockTable{
				Group:       0,
				Table:       3,
				OriginTable: 3,
				ServiceID:   "new-service-a",
				Version:     newAllocator.version,
				Valid:       true,
				AllocatorID: newAllocator.id,
			}
			oldB := pb.LockTable{
				Group:       0,
				Table:       2,
				OriginTable: 2,
				ServiceID:   "old-service",
				Version:     oldAllocator.version,
				Valid:       true,
				AllocatorID: oldAllocator.id,
			}
			newB := oldB
			newB.ServiceID = "new-service-b"
			newB.Version = newAllocator.version + 1
			newB.AllocatorID = newAllocator.id

			server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = newB
					resp.GetBind.AllocatorID = newAllocator.id
					resp.GetBind.AllocatorVersion = newAllocator.version
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)

			svc := &service{
				serviceID: "s1",
				logger:    logger,
			}
			svc.tableGroups = &lockTableHolders{
				service: svc.serviceID,
				logger:  logger,
				holders: map[uint32]*lockTableHolder{},
			}
			svc.lastAllocatorID = oldAllocator.id
			svc.lastAllocatorVersion = oldAllocator.version
			svc.tableGroups.set(staleA.Group, staleA.Table, newRemoteLockTable(
				svc.serviceID,
				staleA,
				nil,
				svc.handleBindChanged,
				logger,
			))
			svc.tableGroups.set(currentA.Group, currentA.Table, newRemoteLockTable(
				svc.serviceID,
				currentA,
				nil,
				svc.handleBindChanged,
				logger,
			))
			remote := newRemoteLockTable(
				svc.serviceID,
				oldB,
				c,
				svc.handleBindChanged,
				logger,
			)
			remote.allocatorStateProvider = svc.allocatorStateSnapshot
			remote.allocatorBindChangedHandler = svc.handleBindChangedFromAllocator

			err := remote.maybeHandleBindChanged(
				context.Background(),
				&pb.Response{NewBind: &newB},
			)
			require.ErrorIs(t, err, ErrLockTableBindChanged)
			require.Nil(t, svc.tableGroups.get(staleA.Group, staleA.Table))
			require.NotNil(t, svc.tableGroups.get(currentA.Group, currentA.Table))
			require.NotNil(t, svc.tableGroups.get(newB.Group, newB.Table))
			require.Equal(t, newAllocator.id, svc.lastAllocatorID)
			require.Equal(t, newAllocator.version, svc.lastAllocatorVersion)

			removed, accepted := svc.observeAllocatorStateWithHoldersFromSnapshot(
				"remote-new-bind-same-epoch",
				newAllocator,
				allocatorState{},
				false,
				svc.tableGroups)
			require.True(t, accepted)
			require.Zero(t, removed)
			require.NotNil(t, svc.tableGroups.get(currentA.Group, currentA.Table))
		},
	)
}

func TestRemoteLateNewBindDoesNotRepublishSupersededAllocator(t *testing.T) {
	runRPCTests(
		t,
		func(c Client, server Server) {
			oldAllocator := allocatorState{id: "old-remote-response", version: 100}
			newAllocator := allocatorState{id: "new-remote-response", version: 90}
			oldBind := pb.LockTable{
				Group:       0,
				Table:       1,
				OriginTable: 1,
				ServiceID:   "s2",
				Version:     oldAllocator.version,
				Valid:       true,
				AllocatorID: oldAllocator.id,
			}
			lateBind := oldBind
			lateBind.ServiceID = "s3"
			lateBind.Version++
			currentBind := oldBind
			currentBind.ServiceID = "s4"
			currentBind.Version = newAllocator.version
			currentBind.AllocatorID = newAllocator.id

			server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = currentBind
					resp.GetBind.AllocatorID = newAllocator.id
					resp.GetBind.AllocatorVersion = newAllocator.version
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				})

			logger := getLogger("")
			svc := &service{serviceID: "s1", logger: logger}
			svc.tableGroups = &lockTableHolders{
				service: svc.serviceID,
				logger:  logger,
				holders: map[uint32]*lockTableHolder{},
			}
			svc.allocatorVersionMu.Lock()
			svc.lastAllocatorID = newAllocator.id
			svc.lastAllocatorVersion = newAllocator.version
			svc.addSupersededAllocatorIDLocked(oldAllocator.id)
			svc.allocatorVersionMu.Unlock()

			remote := newRemoteLockTable(
				svc.serviceID,
				oldBind,
				c,
				svc.handleBindChanged,
				logger,
			)
			remote.allocatorStateProvider = svc.allocatorStateSnapshot
			remote.allocatorBindChangedHandler = svc.handleBindChangedFromAllocator

			err := remote.maybeHandleBindChanged(
				context.Background(),
				&pb.Response{NewBind: &lateBind},
			)
			require.ErrorIs(t, err, ErrLockTableBindChanged)
			got := svc.tableGroups.get(currentBind.Group, currentBind.Table)
			require.NotNil(t, got)
			require.Equal(t, currentBind, got.getBind())
			require.Equal(t, newAllocator.id, svc.lastAllocatorID)
			require.Equal(t, newAllocator.version, svc.lastAllocatorVersion)
		},
	)
}

func TestRemoteNewBindRefreshFailureDoesNotPublishResponse(t *testing.T) {
	runRPCTests(
		t,
		func(c Client, server Server) {
			oldBind := pb.LockTable{
				Group:       0,
				Table:       1,
				OriginTable: 1,
				ServiceID:   "s2",
				Version:     1,
				Valid:       true,
				AllocatorID: "old-allocator",
			}
			responseBind := oldBind
			responseBind.ServiceID = "s3"
			responseBind.Version++

			server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					writeResponse(
						getLogger(""),
						cancel,
						resp,
						moerr.NewInternalErrorNoCtx("allocator unavailable"),
						cs,
					)
				})

			published := 0
			remote := newRemoteLockTable(
				"s1",
				oldBind,
				c,
				func(pb.LockTable) { published++ },
				getLogger(""),
			)
			remote.allocatorStateProvider = func() allocatorState {
				return allocatorState{id: "current-allocator", version: 2}
			}
			remote.allocatorBindChangedHandler = func(
				context.Context,
				string,
				pb.LockTable,
				pb.LockTable,
				allocatorState,
				allocatorState,
			) error {
				published++
				return nil
			}

			err := remote.maybeHandleBindChanged(
				context.Background(),
				&pb.Response{NewBind: &responseBind},
			)
			require.ErrorIs(t, err, ErrLockTableBindChanged)
			require.Zero(t, published)
		},
	)
}

func TestRemoteLockPreservesCleanupRouteOnCapacityError(t *testing.T) {
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					// The owner must report that this request created ownership;
					// otherwise the origin correctly has nothing new to record.
					resp.Lock.Result.NewLockAdd = true
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(4), "")
			rows := newTestRows(1, 2, 3, 4, 5)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			txn.Lock()
			defer txn.Unlock()
			l.lock(ctx, txn, rows, LockOptions{}, func(r pb.Result, err error) {
				assert.Error(t, err)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrLockCapacityExceeded))
			})
			holder := txn.lockHolders[l.bind.Group]
			require.NotNil(t, holder)
			route := holder.tableKeys[l.bind.Table].slice()
			require.Equal(t, rows[:1], route.all(),
				"an acknowledged owner must remain reachable after probe-ledger overflow")
			route.unref()
			require.Contains(t, holder.remoteUnlockRequiredTables(), l.bind.Table)
			reuse.Free(txn, nil)
		},
		func(lt pb.LockTable) {},
	)
}

func TestUnlockRemote(t *testing.T) {
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Unlock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			l.unlock(txn, nil, timestamp.Timestamp{})
			reuse.Free(txn, nil)
		},
		func(lt pb.LockTable) {},
	)
}

func TestUnlockRemoteWithRetry(t *testing.T) {
	n := 0
	c := make(chan struct{})
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Unlock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					n++
					if n == 1 {
						writeResponse(getLogger(""), cancel, resp, moerr.NewRPCTimeout(ctx), cs)
						return
					}
					close(c)
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
			s.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = pb.LockTable{
						ServiceID: "s1",
						Valid:     true,
					}
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			defer reuse.Free(txn, nil)
			failed := &failOnceSendClient{Client: l.client, method: pb.Method_Unlock, err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}
			l.client = failed
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			require.NoError(t, l.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{}))
			require.True(t, failed.failed.Load())
			select {
			case <-c:
			default:
				t.Fatal("unlock returned before the owner acknowledged cleanup")
			}
			// Receiving c synchronizes with the handler before reading its count.
			require.Equal(t, 2, n, "valid bind must still retry the owner")

		},
		func(lt pb.LockTable) {},
	)
}

func TestRemoteBindRefreshRejectsSupersededAllocatorBind(t *testing.T) {
	runRPCTests(
		t,
		func(c Client, server Server) {
			oldAllocator := allocatorState{id: "old-remote-refresh", version: 100}
			newAllocator := allocatorState{id: "new-remote-refresh", version: 90}
			oldBind := pb.LockTable{
				Group:       0,
				Table:       1,
				OriginTable: 1,
				ServiceID:   "s2",
				Version:     oldAllocator.version,
				Valid:       true,
				AllocatorID: oldAllocator.id,
			}
			staleBind := oldBind
			staleBind.ServiceID = "s3"
			staleBind.Version++

			server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = staleBind
					resp.GetBind.AllocatorID = oldAllocator.id
					resp.GetBind.AllocatorVersion = oldAllocator.version
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)

			logger := getLogger("")
			svc := &service{
				serviceID: "s1",
				logger:    logger,
			}
			svc.tableGroups = &lockTableHolders{service: svc.serviceID, logger: logger, holders: map[uint32]*lockTableHolder{}}
			svc.allocatorVersionMu.Lock()
			svc.lastAllocatorID = newAllocator.id
			svc.lastAllocatorVersion = newAllocator.version
			svc.addSupersededAllocatorIDLocked(oldAllocator.id)
			svc.allocatorVersionMu.Unlock()

			l := newRemoteLockTable(svc.serviceID, oldBind, c, svc.handleBindChanged, logger)
			l.allocatorStateProvider = svc.allocatorStateSnapshot
			l.allocatorBindChangedHandler = svc.handleBindChangedFromAllocator

			err := l.handleErrorWithContext(context.Background(), moerr.NewRPCTimeoutNoCtx(), true)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.Nil(t, svc.tableGroups.get(oldBind.Group, oldBind.Table))
			require.Equal(t, newAllocator.id, svc.lastAllocatorID)
			require.Equal(t, newAllocator.version, svc.lastAllocatorVersion)
		},
	)
}

func TestRemoteRetryBackoffCapped(t *testing.T) {
	oldInitial := remoteRetryInitialBackoff
	oldMaxBackoff := remoteRetryMaxBackoff
	remoteRetryInitialBackoff = time.Millisecond
	remoteRetryMaxBackoff = 5 * time.Millisecond
	defer func() {
		remoteRetryInitialBackoff = oldInitial
		remoteRetryMaxBackoff = oldMaxBackoff
	}()

	assert.Equal(t, 2*time.Millisecond, nextRemoteRetryBackoff(time.Millisecond))
	assert.Equal(t, 5*time.Millisecond, nextRemoteRetryBackoff(4*time.Millisecond))
	assert.Equal(t, time.Millisecond, nextRemoteRetryBackoff(0))
}

func TestGetLockRemoteWithRetry(t *testing.T) {
	oldInitial := remoteRetryInitialBackoff
	oldMaxBackoff := remoteRetryMaxBackoff
	remoteRetryInitialBackoff = time.Millisecond
	remoteRetryMaxBackoff = time.Millisecond
	defer func() {
		remoteRetryInitialBackoff = oldInitial
		remoteRetryMaxBackoff = oldMaxBackoff
	}()

	n := 0
	called := false
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1"},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_GetTxnLock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					n++
					if n == 1 {
						writeResponse(getLogger(""), cancel, resp, moerr.NewRPCTimeout(ctx), cs)
						return
					}
					resp.GetTxnLock.Value = int32(pb.Granularity_Row)
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
			s.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = pb.LockTable{
						ServiceID: "s1",
						Valid:     true,
					}
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			_ = l.getLock(context.Background(), []byte("row1"), pb.WaitTxn{TxnID: []byte("txn1")}, func(lock Lock) {
				called = true
				assert.Equal(t, byte(pb.Granularity_Row), lock.value)
			})
			assert.True(t, called)
			assert.Equal(t, 2, n)
		},
		func(lt pb.LockTable) {},
	)
}

func TestGetLockHolderRemoteReturnsBindChangedAfterBindRefresh(t *testing.T) {
	oldInitial := remoteRetryInitialBackoff
	oldMaxBackoff := remoteRetryMaxBackoff
	remoteRetryInitialBackoff = time.Millisecond
	remoteRetryMaxBackoff = time.Millisecond
	defer func() {
		remoteRetryInitialBackoff = oldInitial
		remoteRetryMaxBackoff = oldMaxBackoff
	}()

	n := 0
	refreshedBind := pb.LockTable{ServiceID: "s1", Table: 1, Version: 2, Valid: true}
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1", Table: 1, Version: 1},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_GetLockHolder,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					n++
					writeResponse(getLogger(""), cancel, resp, moerr.NewRPCTimeout(ctx), cs)
				},
			)
			s.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = refreshedBind
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			_, ok, err := l.getLockHolder(context.Background(), []byte("row1"))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.False(t, ok)
			require.Equal(t, 1, n)
		},
		func(lt pb.LockTable) {},
	)
}

func TestGetLockHolderRemoteCarriesSharding(t *testing.T) {
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1", Table: 1, Sharding: pb.Sharding_ByRow},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_GetLockHolder,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					require.Equal(t, pb.Sharding_ByRow, req.GetLockHolder.Sharding)
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			_, ok, err := l.getLockHolder(context.Background(), []byte("row1"))
			require.NoError(t, err)
			require.False(t, ok)
		},
		func(lt pb.LockTable) {},
	)
}

func TestGetLockHolderRemoteStopsRetryWhenContextCanceled(t *testing.T) {
	oldInitial := remoteRetryInitialBackoff
	oldMaxBackoff := remoteRetryMaxBackoff
	remoteRetryInitialBackoff = time.Millisecond
	remoteRetryMaxBackoff = time.Millisecond
	defer func() {
		remoteRetryInitialBackoff = oldInitial
		remoteRetryMaxBackoff = oldMaxBackoff
	}()

	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1", Table: 1, Version: 1},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_GetLockHolder,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					writeResponse(getLogger(""), cancel, resp, moerr.NewRPCTimeout(ctx), cs)
				},
			)
			s.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = req.LockTable
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, ok, err := l.getLockHolder(ctx, []byte("row1"))
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, ok)
		},
		func(lt pb.LockTable) {},
	)
}

func TestRemoteWithBindChanged(t *testing.T) {
	newBind := pb.LockTable{
		ServiceID: "s2",
		Table:     1,
		Version:   2,
		Valid:     true,
	}

	c := make(chan pb.LockTable, 1)
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1", Table: 1, Version: 1},
		func(s Server) {
			s.RegisterMethodHandler(
				pb.Method_Lock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.NewBind = &newBind
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)

			s.RegisterMethodHandler(
				pb.Method_Unlock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.NewBind = &newBind
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)

			s.RegisterMethodHandler(
				pb.Method_GetTxnLock,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.NewBind = &newBind
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)

			// A transport error is followed by an allocator bind refresh.
			// Register that half of the protocol as well so the test covers
			// both a direct NewBind response and recovery after a request
			// fails before reaching the owner.
			s.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = newBind
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				},
			)
		},
		func(l *remoteLockTable, s Server) {
			txnID := []byte("txn1")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			txn.Lock()
			var lockErr error
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				lockErr = err
			})
			require.ErrorIs(t, lockErr, ErrLockTableBindChanged)
			requireRemoteBindChanged(t, ctx, c, newBind)

			// Reproduce the original CI path deterministically: the first
			// owner request fails during backend admission. The refresh must
			// still observe the new allocator bind and notify the caller.
			l.client = &failOnceSendClient{
				Client: l.client,
				method: pb.Method_Lock,
				err:    moerr.NewBackendClosedNoCtx(),
			}
			lockErr = nil
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				lockErr = err
			})
			require.ErrorIs(t, lockErr, ErrLockTableBindChanged)
			requireRemoteBindChanged(t, ctx, c, newBind)
			txn.Unlock()

			require.NoError(t, l.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{}))
			requireRemoteBindChanged(t, ctx, c, newBind)

			require.ErrorIs(t,
				l.getLock(ctx, txnID, pb.WaitTxn{TxnID: []byte{1}}, nil),
				ErrLockTableBindChanged)
			requireRemoteBindChanged(t, ctx, c, newBind)
			originalClient := l.client
			defer func() { l.client = originalClient }()
			for _, method := range []pb.Method{pb.Method_Lock, pb.Method_Unlock, pb.Method_GetTxnLock} {
				failed := &failOnceSendClient{Client: originalClient, method: method,
					err: &net.OpError{Op: "write", Net: "unix", Err: syscall.EPIPE}}
				l.client = failed
				switch method {
				case pb.Method_Lock:
					txn.Lock()
					l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(_ pb.Result, err error) { lockErr = err })
					txn.Unlock()
					require.ErrorIs(t, lockErr, ErrLockTableBindChanged)
				case pb.Method_Unlock:
					require.NoError(t, l.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{}))
				case pb.Method_GetTxnLock:
					require.ErrorIs(t, l.getLock(ctx, txnID, pb.WaitTxn{TxnID: []byte{1}}, nil), ErrLockTableBindChanged)
				}
				require.True(t, failed.failed.Load(), "method %s did not exercise transport failure", method)
				requireRemoteBindChanged(t, ctx, c, newBind)
			}

			reuse.Free(txn, nil)
		},
		func(bind pb.LockTable) {
			c <- bind
		},
	)
}

func requireRemoteBindChanged(
	t *testing.T,
	ctx context.Context,
	changed <-chan pb.LockTable,
	expected pb.LockTable,
) {
	t.Helper()
	select {
	case actual := <-changed:
		require.Equal(t, expected, actual)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for remote bind change: %v", context.Cause(ctx))
	}
}

func TestRetryRemoteLockError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "net timeout error",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded},
			want: true,
		},
		{
			name: "io EOF error",
			err:  io.EOF,
			want: true,
		},
		{
			name: "io unexpected EOF error",
			err:  io.ErrUnexpectedEOF,
			want: true,
		},
		{
			name: "os deadline exceeded error",
			err:  os.ErrDeadlineExceeded,
			want: true,
		},
		{
			name: "context deadline exceeded error",
			err:  context.DeadlineExceeded,
			want: true,
		},
		{
			name: "moerr unexpected EOF error",
			err:  moerr.NewUnexpectedEOF(context.Background(), "test"),
			want: true,
		},
		{name: "broken pipe", err: syscall.EPIPE, want: true},
		{name: "wrapped write broken pipe", err: fmt.Errorf("send: %w", &net.OpError{Op: "write", Net: "unix", Err: &os.SyscallError{Syscall: "write", Err: syscall.EPIPE}}), want: true},
		{name: "connection reset", err: syscall.ECONNRESET, want: true},
		{name: "wrapped read reset", err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, want: true},
		{name: "closed connection", err: net.ErrClosed, want: true},
		{name: "wrapped closed connection", err: fmt.Errorf("send: %w", net.ErrClosed), want: true},
		{name: "nil", err: nil, want: false},
		{name: "canceled", err: context.Canceled, want: false},
		{name: "owner rejection", err: ErrTxnNotFound, want: false},
		{name: "unsupported request", err: moerr.NewNotSupportedNoCtx("unsupported"), want: false},
		{name: "permission denied", err: &net.OpError{Op: "write", Net: "unix", Err: os.ErrPermission}, want: false},
		{name: "text alone", err: errors.New("broken pipe"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := retryRemoteLockError(tt.err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.want, retryRemoteUnlockError(tt.err))
		})
	}
}

func runRemoteLockTableTests(
	t *testing.T,
	binding pb.LockTable,
	register func(s Server),
	fn func(l *remoteLockTable, s Server),
	changed func(pb.LockTable)) {
	defer leaktest.AfterTest(t)()
	runRPCTests(t, func(c Client, s Server) {
		register(s)
		l := newRemoteLockTable(
			"",
			binding,
			c,
			changed,
			getLogger(""),
		)
		defer l.close(closeReasonServiceClose)
		fn(l, s)
	})
}
