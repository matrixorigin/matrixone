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
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/assert"
)

type blockingUnlockClient struct {
	unlockStarted chan struct{}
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
}

func (c *blockingBindRefreshClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	switch req.Method {
	case pb.Method_Unlock, pb.Method_GetTxnLock:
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

func TestRemoteGetLockWithContextStopsOnCancellation(t *testing.T) {
	client := &blockingGetLockClient{started: make(chan struct{}, 1)}
	remote := newRemoteLockTable(
		"s1",
		time.Second,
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
		time.Second,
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
		time.Second,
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
		time.Second,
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
	remote := newRemoteLockTable(
		"s1",
		time.Second,
		pb.LockTable{ServiceID: "s2", Table: 1},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	txnID := []byte("unknown-commit")
	txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- remote.unlockWithContext(ctx, txn, nil, timestamp.Timestamp{})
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

func TestRemoteUnlockWithContextCancelsBindRefresh(t *testing.T) {
	defer leaktest.AfterTest(t)()

	client := &blockingBindRefreshClient{bindRefreshStarted: make(chan struct{}, 1)}
	remote := newRemoteLockTable(
		"s1",
		time.Second,
		pb.LockTable{ServiceID: "s2", Table: 1},
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	txnID := []byte("unknown-commit-bind-refresh")
	txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(8), "")

	ctx, cancel := context.WithCancel(context.Background())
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
		time.Second,
		bind,
		client,
		func(pb.LockTable) {},
		getLogger(""),
	)
	remote.allocatorStateProvider = func() allocatorState { return allocatorState{} }
	remote.allocatorBindChangedHandler = func(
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
	var proxyShared atomic.Bool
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
					proxyShared.Store(req.Lock.ProxyShared)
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
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{proxyShared: true}, func(r pb.Result, err error) {
				assert.NoError(t, err)
			})
			require.True(t, proxyShared.Load(), "forwarded remote locks must preserve proxy cohort evidence")
			reuse.Free(txn, nil)
		},
		func(lt pb.LockTable) {},
	)
}

func TestLockRemoteFencedErrorRetainsCleanup(t *testing.T) {
	for _, failRefresh := range []bool{false, true} {
		t.Run(fmt.Sprintf("refresh-fails=%t", failRefresh), func(t *testing.T) {
			binding := pb.LockTable{ServiceID: "s1", Table: 1, Valid: true, Version: 1}
			unlockCalled := make(chan struct{}, 1)
			var getBindCalls atomic.Int32
			runRemoteLockTableTests(
				t,
				binding,
				func(s Server) {
					s.RegisterMethodHandler(pb.Method_Lock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
						writeResponse(getLogger(""), cancel, resp, moerr.NewLockTableBindChangedForFencedTxnNoCtx(), cs)
					})
					s.RegisterMethodHandler(pb.Method_Unlock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
						unlockCalled <- struct{}{}
						writeResponse(getLogger(""), cancel, resp, nil, cs)
					})
					s.RegisterMethodHandler(pb.Method_GetBind, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
						getBindCalls.Add(1)
						if failRefresh {
							writeResponse(getLogger(""), cancel, resp, moerr.NewInternalErrorNoCtx("allocator unavailable"), cs)
							return
						}
						resp.GetBind.LockTable = binding
						writeResponse(getLogger(""), cancel, resp, nil, cs)
					})
				},
				func(l *remoteLockTable, _ Server) {
					txnID := []byte("txn-fenced")
					txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					txn.Lock()
					defer txn.Unlock()
					l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(_ pb.Result, err error) {
						require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
					})
					require.EqualValues(t, 1, getBindCalls.Load())
					holder := txn.getHoldLocksLocked(l.bind.Group)
					require.Contains(t, holder.uncertainLockKeys[l.bind.Table], string([]byte{1}))
					require.NoError(t, txn.close(txnID, timestamp.Timestamp{}, func(uint32, uint64) (lockTable, error) {
						return l, nil
					}, l.logger))
					select {
					case <-unlockCalled:
					default:
						t.Fatal("expected remote unlock")
					}
				},
				func(pb.LockTable) { t.Error("same allocator bind must not be published as changed") },
			)
		})
	}
}

func TestLockRemoteFencedErrorSurvivesCallerCancellationDuringRefresh(t *testing.T) {
	getBindStarted := make(chan struct{})
	releaseGetBind := make(chan struct{})
	getBindDone := make(chan struct{})
	unlockCalled := make(chan struct{}, 1)
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseGetBind) }) }
	runRemoteLockTableTests(
		t,
		pb.LockTable{ServiceID: "s1", Table: 1, Valid: true, Version: 1},
		func(s Server) {
			s.RegisterMethodHandler(pb.Method_Lock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				writeResponse(getLogger(""), cancel, resp, moerr.NewLockTableBindChangedForFencedTxnNoCtx(), cs)
			})
			s.RegisterMethodHandler(pb.Method_GetBind, func(ctx context.Context, cancel context.CancelFunc, _ *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				defer close(getBindDone)
				close(getBindStarted)
				select {
				case <-releaseGetBind:
				case <-ctx.Done():
				}
				writeResponse(getLogger(""), cancel, resp, context.Canceled, cs)
			})
			s.RegisterMethodHandler(pb.Method_Unlock, func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				unlockCalled <- struct{}{}
				writeResponse(getLogger(""), cancel, resp, nil, cs)
			})
		},
		func(l *remoteLockTable, _ Server) {
			txnID := []byte("txn-fenced-cancel")
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(32), "")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer func() {
				cancel()
				release()
			}()
			go func() {
				select {
				case <-getBindStarted:
					cancel()
					release()
				case <-ctx.Done():
				}
			}()
			txn.Lock()
			defer txn.Unlock()
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(_ pb.Result, err error) {
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
			})
			select {
			case <-getBindDone:
			case <-time.After(time.Second):
				t.Fatal("GetBind handler did not exit")
			}
			require.NoError(t, txn.close(txnID, timestamp.Timestamp{}, func(uint32, uint64) (lockTable, error) {
				return l, nil
			}, l.logger))
			select {
			case <-unlockCalled:
			default:
				t.Fatal("expected remote unlock")
			}
		},
		func(pb.LockTable) { t.Error("unchanged bind must not be published") },
	)
}

// delayLockResponse lets the real owner acquire a lock before the caller
// processes its response.
type delayLockResponse struct {
	Client
	acquired chan struct{}
	release  chan struct{}
}

func (c *delayLockResponse) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	resp, err := c.Client.Send(ctx, req)
	if req.Method == pb.Method_Lock && err == nil {
		close(c.acquired)
		select {
		case <-c.release:
		case <-ctx.Done():
		}
	}
	return resp, err
}

func TestLockRemoteChecksBindChangedAfterRPC(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, services []*service) {
		origin, owner := services[0], services[1]
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		options := newTestRowExclusiveOptions()
		txnID := []byte("txn-fenced-during-rpc")
		row := []byte("row")
		const tableA, tableB uint64 = 201, 202

		// The transaction has an old binding to A, while B is owned remotely.
		_, err := origin.Lock(ctx, tableA, [][]byte{{1}}, txnID, options)
		require.NoError(t, err)
		_, err = owner.Lock(ctx, tableB, [][]byte{row}, []byte("seed"), options)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
		l, err := origin.getLockTableWithCreate(ctx, 0, tableB, [][]byte{row}, pb.Sharding_None)
		require.NoError(t, err)
		bindB := l.getBind()
		require.Equal(t, owner.serviceID, bindB.ServiceID)
		client := &delayLockResponse{Client: origin.remote.client, acquired: make(chan struct{}), release: make(chan struct{})}
		remote := newRemoteLockTable(origin.serviceID, time.Second, bindB, client, origin.handleBindChanged, origin.logger)
		txn := origin.activeTxnHolder.getActiveTxn(txnID, false, "")
		require.NotNil(t, txn)
		done := make(chan error, 1)
		go func() {
			txn.Lock()
			defer txn.Unlock()
			remote.lock(ctx, txn, [][]byte{row}, LockOptions{LockOptions: options}, func(_ pb.Result, e error) { done <- e })
		}()
		select {
		case <-client.acquired:
		case <-ctx.Done():
			t.Fatal("remote lock did not complete")
		}
		holder, found, err := owner.GetLockHolder(ctx, tableB, row, options)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, txnID, holder.TxnID)

		changedA := origin.tableGroups.get(0, tableA).getBind()
		changedA.Version++
		require.True(t, txn.fenceByBindChanged(changedA, origin.logger))
		close(client.release)
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(<-done))
		require.NoError(t, origin.Unlock(ctx, txnID, timestamp.Timestamp{}))
		// Cleanup of a lock granted before its fenced response is a separate
		// lifecycle issue; the fixture owns the owner-side lock here.
		require.NoError(t, owner.Unlock(ctx, txnID, timestamp.Timestamp{}))
	})
}

type countingLockClient struct {
	Client
	lockRequests atomic.Int32
}

func (c *countingLockClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method == pb.Method_Lock {
		c.lockRequests.Add(1)
	}
	return c.Client.Send(ctx, req)
}

func (c *countingLockClient) AsyncSend(ctx context.Context, req *pb.Request) (*morpc.Future, error) {
	return c.Client.AsyncSend(ctx, req)
}

type cancelAfterGetBindClient struct {
	Client
	cancel context.CancelFunc
	done   atomic.Bool
}

func (c *cancelAfterGetBindClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	resp, err := c.Client.Send(ctx, req)
	if req.Method == pb.Method_GetBind && err == nil && c.done.CompareAndSwap(false, true) {
		c.cancel()
	}
	return resp, err
}

func (c *cancelAfterGetBindClient) AsyncSend(ctx context.Context, req *pb.Request) (*morpc.Future, error) {
	return c.Client.AsyncSend(ctx, req)
}

func TestFencedRemoteLockRefreshesBindingBeforeReturning(t *testing.T) {
	runLockServiceTests(t, []string{"source", "old-owner", "new-owner"}, func(alloc *lockTableAllocator, services []*service) {
		source, oldOwner, newOwner := services[0], services[1], services[2]
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		const fenceTable, targetTable = 197101, 197102
		opts := newTestRowExclusiveOptions()
		fencedID := []byte("fenced-txn")
		_, err := oldOwner.Lock(ctx, fenceTable, [][]byte{[]byte("fence")}, fencedID, opts)
		require.NoError(t, err)
		_, err = oldOwner.Lock(ctx, targetTable, [][]byte{[]byte("seed")}, []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, oldOwner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))

		client := &countingLockClient{Client: source.remote.client}
		source.remote.client = client
		_, err = source.getLockTableWithCreate(ctx, 0, targetTable, [][]byte{[]byte("warm")}, pb.Sharding_None)
		require.NoError(t, err)
		oldBind := source.tableGroups.get(0, targetTable).getBind()
		require.Equal(t, oldOwner.serviceID, oldBind.ServiceID)

		// The allocator has advanced, but the source and old owner have not
		// observed the new target bind yet.
		alloc.mu.Lock()
		newBind := alloc.getLockTablesLocked(0)[targetTable]
		newBind.ServiceID = newOwner.serviceID
		newBind.Version++
		alloc.getLockTablesLocked(0)[targetTable] = newBind
		alloc.mu.Unlock()

		fenceBind := oldOwner.tableGroups.get(0, fenceTable).getBind()
		fenceBind.Version++
		oldOwner.fenceByBindChanged(fenceBind)
		_, err = source.Lock(ctx, targetTable, [][]byte{[]byte("first")}, fencedID, opts)
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		require.EqualValues(t, 1, client.lockRequests.Load(), "the fenced txn must not retry Lock")
		require.True(t, oldBind.Changed(source.tableGroups.get(0, targetTable).getBind()))
		require.Equal(t, newBind, source.tableGroups.get(0, targetTable).getBind())
		require.NoError(t, source.Unlock(ctx, fencedID, timestamp.Timestamp{}))

		result, err := source.Lock(ctx, targetTable, [][]byte{[]byte("successor")}, []byte("successor-txn"), opts)
		require.NoError(t, err)
		require.Equal(t, newOwner.serviceID, result.LockedOn.ServiceID)
		require.NoError(t, source.Unlock(ctx, []byte("successor-txn"), timestamp.Timestamp{}))
		require.NoError(t, oldOwner.Unlock(ctx, fencedID, timestamp.Timestamp{}))
	})
}

func TestFencedRemoteLockKeepsTerminalErrorIfRefreshFencesBeforeCancel(t *testing.T) {
	runLockServiceTests(t, []string{"source", "old-owner", "new-owner"}, func(alloc *lockTableAllocator, services []*service) {
		source, oldOwner, newOwner := services[0], services[1], services[2]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const fenceTable, targetTable = 197111, 197112
		opts := newTestRowExclusiveOptions()
		txnID := []byte("fenced-cancel-txn")
		_, err := oldOwner.Lock(context.Background(), fenceTable, [][]byte{[]byte("fence")}, txnID, opts)
		require.NoError(t, err)
		_, err = oldOwner.Lock(context.Background(), targetTable, [][]byte{[]byte("seed")}, []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, oldOwner.Unlock(context.Background(), []byte("seed"), timestamp.Timestamp{}))

		_, err = source.getLockTableWithCreate(context.Background(), 0, targetTable, [][]byte{[]byte("warm")}, pb.Sharding_None)
		require.NoError(t, err)
		oldBind := source.tableGroups.get(0, targetTable).getBind()
		counting := &countingLockClient{Client: source.remote.client}
		client := &cancelAfterGetBindClient{Client: counting, cancel: cancel}
		source.remote.client = client
		l := source.tableGroups.get(0, targetTable).(*remoteLockTable)
		l.client = client
		alloc.mu.Lock()
		newBind := alloc.getLockTablesLocked(0)[targetTable]
		newBind.ServiceID = newOwner.serviceID
		newBind.Version++
		alloc.getLockTablesLocked(0)[targetTable] = newBind
		alloc.mu.Unlock()
		fenceBind := oldOwner.tableGroups.get(0, fenceTable).getBind()
		fenceBind.Version++
		oldOwner.fenceByBindChanged(fenceBind)

		txn := source.activeTxnHolder.getActiveTxn(txnID, true, "")
		func() {
			txn.Lock()
			defer txn.Unlock()
			l.lock(ctx, txn, [][]byte{[]byte("first")}, LockOptions{LockOptions: opts}, func(_ pb.Result, lockErr error) {
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(lockErr), "%v", lockErr)
			})
			require.True(t, errors.Is(ctx.Err(), context.Canceled))
			require.True(t, oldBind.Changed(source.tableGroups.get(0, targetTable).getBind()))
			require.Equal(t, newBind, source.tableGroups.get(0, targetTable).getBind())
			require.EqualValues(t, 1, counting.lockRequests.Load())
		}()

		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		require.NoError(t, source.Unlock(cleanupCtx, txnID, timestamp.Timestamp{}))
		require.NoError(t, oldOwner.Unlock(cleanupCtx, txnID, timestamp.Timestamp{}))
	})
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

// remoteLockDeadlineContext exposes the injected deadline through Err, which
// is what the RPC future reads when Done closes.
type remoteLockDeadlineContext struct{ context.Context }

func (c remoteLockDeadlineContext) Err() error {
	return context.Cause(c.Context)
}

func TestLockRemoteWithContextTimeoutTracksLockForUnlock(t *testing.T) {
	// Bound a missing RPC separately from the deadline triggered by the handler.
	guard, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	ctx, expire := context.WithCancelCause(guard)
	defer expire(nil)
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
					// Only a dispatched lock can require remote cleanup. Drop the
					// reply and expire the caller after the request reaches the owner.
					defer releaseResponse(resp)
					if cancel != nil {
						defer cancel()
					}
					expire(context.DeadlineExceeded)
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
			txn.Lock()
			defer func() {
				txn.Unlock()
				if !closed {
					reuse.Free(txn, nil)
				}
			}()

			l.lock(remoteLockDeadlineContext{ctx}, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			})
			require.NoError(t, guard.Err(), "lock RPC did not reach the handler in time")
			holder := txn.getHoldLocksLocked(l.bind.Group)
			require.Contains(t, holder.tableKeys, l.bind.Table)
			require.Contains(t, holder.tableBinds, l.bind.Table)
			require.Contains(t, holder.uncertainLockKeys[l.bind.Table], string([]byte{1}))

			require.NoError(t, txn.close(txnID, timestamp.Timestamp{}, func(uint32, uint64) (lockTable, error) {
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

			require.True(t, txn.lockTableBindTouched(l.bind, l))
			l.lock(ctx, txn, [][]byte{{1}}, LockOptions{}, func(r pb.Result, err error) {
				require.Error(t, err)
			})
			holder := txn.getHoldLocksLocked(l.bind.Group)
			require.NotContains(t, holder.tableKeys, l.bind.Table)
			require.NotContains(t, holder.tableBinds, l.bind.Table)

			require.NotContains(t, holder.tableBindIntents, l.bind.Table)
			require.NoError(t, txn.close(txnID, timestamp.Timestamp{}, func(uint32, uint64) (lockTable, error) {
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
			svc.lastAllocatorState.Store(&oldAllocator)
			svc.tableGroups.set(staleA.Group, staleA.Table, newRemoteLockTable(
				svc.serviceID,
				time.Second,
				staleA,
				nil,
				svc.handleBindChanged,
				logger,
			))
			svc.tableGroups.set(currentA.Group, currentA.Table, newRemoteLockTable(
				svc.serviceID,
				time.Second,
				currentA,
				nil,
				svc.handleBindChanged,
				logger,
			))
			remote := newRemoteLockTable(
				svc.serviceID,
				time.Second,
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
			require.Equal(t, newAllocator.id, svc.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, svc.allocatorStateSnapshot().version)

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
			svc.lastAllocatorState.Store(&newAllocator)
			svc.addSupersededAllocatorIDLocked(oldAllocator.id)
			svc.allocatorVersionMu.Unlock()

			remote := newRemoteLockTable(
				svc.serviceID,
				time.Second,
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
			require.Equal(t, newAllocator.id, svc.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, svc.allocatorStateSnapshot().version)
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
				time.Second,
				oldBind,
				c,
				func(pb.LockTable) { published++ },
				getLogger(""),
			)
			remote.allocatorStateProvider = func() allocatorState {
				return allocatorState{id: "current-allocator", version: 2}
			}
			remote.allocatorBindChangedHandler = func(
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

func TestLockRemoteWithNeedUpgrade(t *testing.T) {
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
			txn := newActiveTxn(txnID, string(txnID), newFixedSlicePool(4), "")
			rows := newTestRows(1, 2, 3, 4, 5)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			txn.Lock()
			defer txn.Unlock()
			l.lock(ctx, txn, rows, LockOptions{}, func(r pb.Result, err error) {
				assert.Error(t, err)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade))
			})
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
			l.unlock(txn, nil, timestamp.Timestamp{})
			<-c
			reuse.Free(txn, nil)
		},
		func(lt pb.LockTable) {},
	)
}

type bindNotFoundClient struct {
	Client
	owner, requested               pb.LockTable
	lockDelay, lookupDelay         time.Duration
	lockDeadlines, lookupDeadlines []time.Time
}

func (c *bindNotFoundClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	deadline, _ := ctx.Deadline()
	delay := c.lockDelay
	switch req.Method {
	case pb.Method_Lock:
		c.requested = req.LockTable
		c.lockDeadlines = append(c.lockDeadlines, deadline)
	case pb.Method_GetBind:
		c.lookupDeadlines = append(c.lookupDeadlines, deadline)
		delay = c.lookupDelay
	default:
		panic("unexpected RPC: " + req.Method.String())
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(delay):
	}
	if req.Method == pb.Method_Lock {
		return nil, ErrLockTableNotFound
	}
	resp := acquireResponse()
	resp.GetBind.LockTable = c.owner
	return resp, nil
}

func TestRemoteBindNotFoundDeadline(t *testing.T) {
	// The transaction and its lock keys share pools with checked service tests.
	// Keep the checker active through Free and run its GC outside virtual time.
	reuse.RunReuseTests(func() { testRemoteBindNotFoundDeadline(t) })
}

func testRemoteBindNotFoundDeadline(t *testing.T) {
	const budget = 200 * time.Millisecond
	for _, tc := range []struct {
		name                   string
		lockDelay, lookupDelay time.Duration
	}{
		{"refresh", 100 * time.Millisecond, 50 * time.Millisecond},
		{"expired during lock", 250 * time.Millisecond, 0},
		{"expired during refresh", 100 * time.Millisecond, 150 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				owner := pb.LockTable{ServiceID: "s1", Table: 10, OriginTable: 10, Version: 1, Valid: true}
				stale := owner
				stale.ServiceID = "s3"
				stale.Version++
				client := &bindNotFoundClient{owner: owner, lockDelay: tc.lockDelay, lookupDelay: tc.lookupDelay}
				var published pb.LockTable
				remote := newRemoteLockTable("s2", time.Second, stale, client, func(b pb.LockTable) { published = b }, getLogger(""))
				txn := newActiveTxn([]byte("txn3"), "txn3", newFixedSlicePool(32), "")
				defer reuse.Free(txn, nil)
				txn.Lock()
				defer txn.Unlock()

				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), budget)
				defer cancel()
				// As in service.Lock, the lock wait ceiling is later than the caller deadline.
				opts := newTestRowExclusiveOptions()
				opts.LockWaitDeadline = start.Add(time.Second).UnixNano()
				var lockErr error
				remote.lock(ctx, txn, newTestRows(3), LockOptions{LockOptions: opts}, func(_ pb.Result, err error) {
					lockErr = err
				})

				// Both hops share the original deadline. A fresh timeout on GetBind
				// would let the second hop spend another full budget.
				deadline := start.Add(budget)
				require.Equal(t, stale, client.requested)
				require.Equal(t, []time.Time{deadline}, client.lockDeadlines)
				if tc.lockDelay < budget {
					require.Equal(t, []time.Time{deadline}, client.lookupDeadlines)
				} else {
					require.Empty(t, client.lookupDeadlines)
				}
				total := tc.lockDelay + tc.lookupDelay
				require.Equal(t, min(total, budget), time.Since(start))
				if total > budget {
					require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
					require.ErrorIs(t, lockErr, context.DeadlineExceeded)
					require.Zero(t, published)
					return
				}
				require.NoError(t, ctx.Err())
				require.ErrorIs(t, lockErr, ErrLockTableBindChanged)
				require.Equal(t, owner, published)
			})
		})
	}
}

func TestRemoteBindRefreshHonorsBackendRetryBudget(t *testing.T) {
	client := &blockingBindRefreshClient{bindRefreshStarted: make(chan struct{}, 1)}
	remote := newRemoteLockTable("s1", time.Second,
		pb.LockTable{ServiceID: "s2", Table: 1, OriginTable: 1, Valid: true},
		client, func(pb.LockTable) {}, getLogger(""))
	parent, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(50*time.Millisecond))
	backendErr := moerr.NewBackendCannotConnectNoCtx("retryable")
	start := time.Now()
	err := remote.handleErrorWithContext(ctx, backendErr, true)
	require.ErrorIs(t, err, backendErr)
	require.Less(t, time.Since(start), 500*time.Millisecond)
	require.NoError(t, parent.Err())
}

func TestRemoteBindRefreshDoesNotStartAfterBackendBudgetExpires(t *testing.T) {
	client := &blockingBindRefreshClient{bindRefreshStarted: make(chan struct{}, 1)}
	remote := newRemoteLockTable("s1", time.Second,
		pb.LockTable{ServiceID: "s2", Table: 1, OriginTable: 1, Valid: true},
		client, func(pb.LockTable) {}, getLogger(""))
	ctx := morpc.WithBackendWaitDeadline(context.Background(), time.Now().Add(-time.Second))
	backendErr := moerr.NewBackendCannotConnectNoCtx("retryable")
	require.ErrorIs(t, remote.handleErrorWithContext(ctx, backendErr, true), backendErr)
	select {
	case <-client.bindRefreshStarted:
		t.Fatal("started allocator lookup after the retry budget expired")
	default:
	}
}

func TestRemoteBindRefreshPreservesEarlierCallerDeadline(t *testing.T) {
	client := &blockingBindRefreshClient{bindRefreshStarted: make(chan struct{}, 1)}
	remote := newRemoteLockTable("s1", time.Second,
		pb.LockTable{ServiceID: "s2", Table: 1, OriginTable: 1, Valid: true},
		client, func(pb.LockTable) {}, getLogger(""))
	parent, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	ctx := morpc.WithBackendWaitDeadline(parent, time.Now().Add(time.Second))
	err := remote.handleErrorWithContext(ctx, moerr.NewBackendCannotConnectNoCtx("retryable"), true)
	require.ErrorIs(t, err, context.DeadlineExceeded)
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
			svc.lastAllocatorState.Store(&newAllocator)
			svc.addSupersededAllocatorIDLocked(oldAllocator.id)
			svc.allocatorVersionMu.Unlock()

			l := newRemoteLockTable(svc.serviceID, time.Second, oldBind, c, svc.handleBindChanged, logger)
			l.allocatorStateProvider = svc.allocatorStateSnapshot
			l.allocatorBindChangedHandler = svc.handleBindChangedFromAllocator

			err := l.handleErrorWithContext(context.Background(), moerr.NewRPCTimeoutNoCtx(), true)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.Nil(t, svc.tableGroups.get(oldBind.Group, oldBind.Table))
			require.Equal(t, newAllocator.id, svc.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, svc.allocatorStateSnapshot().version)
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
	refreshedBind := pb.LockTable{ServiceID: "s1", Table: 1, Version: 2}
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := retryRemoteLockError(tt.err)
			assert.Equal(t, tt.want, got)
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
			time.Second,
			binding,
			c,
			changed,
			getLogger(""),
		)
		defer l.close(closeReasonServiceClose)
		fn(l, s)
	})
}

type grantedLockResponseGate struct {
	Client
	acquired, release chan struct{}
	once              sync.Once
	lost              bool
}

func (c *grantedLockResponseGate) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	resp, err := c.Client.Send(ctx, req)
	if req.Method == pb.Method_Lock && err == nil {
		c.once.Do(func() {
			close(c.acquired)
			select {
			case <-c.release:
			case <-ctx.Done():
			}
			if c.lost {
				releaseResponse(resp)
				resp, err = nil, context.Canceled
			}
		})
	}
	return resp, err
}
func TestFencedRemoteGrantIsReleasedWithOrWithoutReply(t *testing.T) {
	for _, lost := range []bool{false, true} {
		name := "reply"
		if lost {
			name = "lost"
		}
		t.Run(name, func(t *testing.T) {
			testFencedRemoteGrantRelease(t, lost, false)
		})
		t.Run(name+"/exact-segments", func(t *testing.T) {
			testFencedRemoteGrantRelease(t, lost, true)
		})
	}
}

func testFencedRemoteGrantRelease(t *testing.T, lost, exact bool) {
	setRemoteAdmissionWindow(t, 500*time.Millisecond)

	runLockServiceTests(t, []string{"origin", "owner"}, func(_ *lockTableAllocator, ss []*service) {
		origin, owner := ss[0], ss[1]
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		id := []byte("txn")
		rows := [][]byte{[]byte("row")}
		opts := newTestRowExclusiveOptions()
		if exact {
			origin.activeTxnHolder.(*mapBasedTxnHolder).fsp = newFixedSlicePool(2)
			rows = newTestRows(1, 2, 3)
			opts = opts.WithExactRows()
		}
		_, err := origin.Lock(ctx, 201, [][]byte{{1}}, id, opts)
		require.NoError(t, err)
		_, err = owner.Lock(ctx, 202, rows[:1], []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
		l, err := origin.getLockTableWithCreate(ctx, 0, 202, rows[:1], pb.Sharding_None)
		require.NoError(t, err)
		gate := &grantedLockResponseGate{Client: origin.remote.client, acquired: make(chan struct{}), release: make(chan struct{}), lost: lost}
		resume := sync.OnceFunc(func() { close(gate.release) })
		defer resume()
		remote := newRemoteLockTable(origin.serviceID, time.Second, l.getBind(), gate, origin.handleBindChanged, origin.logger)
		txn := origin.activeTxnHolder.getActiveTxn(id, false, "")
		done := make(chan error, 1)
		go func() {
			txn.Lock()
			defer txn.Unlock()
			remote.lock(ctx, txn, rows, LockOptions{LockOptions: opts}, func(_ pb.Result, e error) { done <- e })
		}()
		select {
		case <-gate.acquired:
		case <-ctx.Done():
			t.Fatal("owner did not grant")
		}
		holder, found, err := owner.GetLockHolder(ctx, 202, rows[len(rows)-1], opts)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, id, holder.TxnID)
		changed := origin.tableGroups.get(0, 201).getBind()
		changed.Version++
		require.True(t, txn.fenceByBindChanged(changed, origin.logger))
		resume()
		require.True(t, moerr.IsMoErrCode(<-done, moerr.ErrLockTableBindChanged))
		if exact {
			// A fenced grant is recorded for cleanup, including keys beyond one segment.
			func() {
				txn.Lock()
				defer txn.Unlock()
				ledger := txn.getHoldLocksLocked(0)
				tracked := ledger.tableKeys[202]
				require.NotNil(t, tracked)
				require.Equal(t, rows, tracked.mustGet().all())
				require.Len(t, ledger.uncertainLockKeys[202], len(rows))
			}()
		}
		require.NoError(t, origin.Unlock(ctx, id, timestamp.Timestamp{}))
		for _, row := range rows {
			_, retained, err := owner.GetLockHolder(ctx, 202, row, opts)
			require.NoError(t, err)
			require.False(t, retained, "owner still holds row %x after source transaction unlock", row)
		}
		require.NoError(t, owner.Unlock(ctx, id, timestamp.Timestamp{}))
	})
}

func TestRemoteLockUpgradeDoesNotDelayRelease(t *testing.T) {
	t.Run("completed", func(t *testing.T) { testRemoteLockUpgradeRelease(t, false) })
	t.Run("earlier reply lost", func(t *testing.T) { testRemoteLockUpgradeRelease(t, true) })
}

func testRemoteLockUpgradeRelease(t *testing.T, lost bool) {
	runLockServiceTests(t, []string{"owner", "source"}, func(_ *lockTableAllocator, nodes []*service) {
		owner, source := nodes[0], nodes[1]
		owner.activeTxnHolder.(*mapBasedTxnHolder).fsp = newFixedSlicePool(4)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1441
		seed, id := []byte("seed"), []byte("upgrade")
		options := newTestRowExclusiveOptions()
		_, err := owner.Lock(ctx, table, newTestRows(0), seed, options)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))

		firstOptions := options
		if lost {
			gate := &grantedLockResponseGate{
				Client: source.remote.client, acquired: make(chan struct{}),
				release: make(chan struct{}), lost: true,
			}
			close(gate.release)
			source.remote.client = gate
			deadline, _ := ctx.Deadline()
			firstOptions.LockWaitDeadline = deadline.UnixNano()
		}
		_, err = source.Lock(ctx, table, newTestRows(1), id, firstOptions)
		if lost {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.NoError(t, err)
		}

		_, err = source.Lock(ctx, table, newTestRows(2, 3, 4, 5, 6), id, options)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade), "%v", err)
		rangeOptions := options
		rangeOptions.Granularity = pb.Granularity_Range
		_, err = source.Lock(ctx, table, newTestRows(0, 9), id, rangeOptions)
		require.NoError(t, err)

		// A later successful range upgrade must neither delay cleanup nor
		// erase the fence for an earlier Lock whose response was lost.
		unlockCtx, cancelUnlock := context.WithTimeout(ctx, time.Second)
		defer cancelUnlock()
		require.NoError(t, source.unlockWithContext(unlockCtx, id, timestamp.Timestamp{PhysicalTime: 20}))
		if lost {
			require.NoError(t, ctx.Err())
			require.True(t, owner.activeTxnHolder.remoteAdmissionExpired(id, firstOptions.LockWaitDeadline))
		}
		_, held, err := owner.GetLockHolder(ctx, table, newTestRows(9)[0], options)
		require.NoError(t, err)
		require.False(t, held)
	})
}

func TestAdmittedWaiterReleasesOwnerAfterTableClose(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "source"}, func(_ *lockTableAllocator, nodes []*service) {
		owner, source := nodes[0], nodes[1]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1788
		row := newTestRows(1)
		opts := newTestRowExclusiveOptions()
		_, err := owner.Lock(ctx, table, row, []byte("blocker"), opts)
		require.NoError(t, err)
		id := []byte("never-granted")
		stopped := make(chan error, 1)
		go func() { _, err := source.Lock(ctx, table, row, id, opts); stopped <- err }()
		waitWaiters(t, owner, table, row[0], 1)
		bind := owner.tableGroups.get(0, table).getBind()
		removed, err := owner.CloseRemoteLockTable(0, table, bind.Version)
		require.NoError(t, err)
		require.True(t, removed)
		select {
		case err := <-stopped:
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound), "%v", err)
		case <-ctx.Done():
			t.Fatal("waiter did not return")
		}
		require.True(t, owner.activeTxnHolder.hasActiveTxn(id))
		require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{}))
		require.False(t, owner.activeTxnHolder.hasActiveTxn(id), "owner holder still registered")
	})
}

type expiringLockAdmissionClient struct {
	Client
	expireAll bool
	cutoffs   []int64
	deadlines []int64
}

func (c *expiringLockAdmissionClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method != pb.Method_Lock {
		return c.Client.Send(ctx, req)
	}
	c.cutoffs = append(c.cutoffs, req.Lock.AdmissionDeadline)
	c.deadlines = append(c.deadlines, req.Lock.Options.LockWaitDeadline)
	if c.expireAll || len(c.cutoffs) == 1 {
		// Emulate a request that reached the authoritative owner after its
		// admission window, independent of CI scheduling and wall clock.
		prior := req.Lock.AdmissionDeadline
		req.Lock.AdmissionDeadline = 1
		defer func() { req.Lock.AdmissionDeadline = prior }()
	}
	return c.Client.Send(ctx, req)
}

func TestRemoteAdmissionExpiryRetriesWithinOriginalDeadline(t *testing.T) {
	for _, expireAll := range []bool{false, true} {
		name := "retry succeeds"
		if expireAll {
			name = "original budget expires"
		}
		t.Run(name, func(t *testing.T) {
			runLockServiceTests(t, []string{"owner", "source"}, func(_ *lockTableAllocator, nodes []*service) {
				owner, source := nodes[0], nodes[1]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				const table = 1789
				row := newTestRows(1)
				opts := newTestRowExclusiveOptions()
				seed, id := []byte("seed"), []byte("delayed")
				_, err := owner.Lock(ctx, table, row, seed, opts)
				require.NoError(t, err)
				require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))
				// Warm the route so the test measures admission rather than
				// installing the lock service's backend.
				_, err = source.getLockTableWithCreate(ctx, 0, table, row, opts.Sharding)
				require.NoError(t, err)
				remote := source.tableGroups.get(0, table).(*remoteLockTable)
				probe := &expiringLockAdmissionClient{Client: remote.client, expireAll: expireAll}
				remote.client = probe

				budget := 3 * time.Second
				if expireAll {
					budget = 250 * time.Millisecond
				}
				opts.LockWaitDeadline = time.Now().Add(budget).UnixNano()
				// A range lock specifically verifies retry keeps the actual
				// dispatched request instead of reverting to the row input.
				opts.Granularity = pb.Granularity_Range
				_, err = source.Lock(ctx, table, newTestRows(1, 9), id, opts)
				if expireAll {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout), "%v", err)
					require.GreaterOrEqual(t, time.Now().UnixNano(), opts.LockWaitDeadline)
					require.LessOrEqual(t, len(probe.cutoffs), 6, "sustained expiry must back off")
				} else {
					require.NoError(t, err)
					require.Len(t, probe.cutoffs, 2)
				}
				require.GreaterOrEqual(t, len(probe.cutoffs), 2)
				for i, cutoff := range probe.cutoffs {
					require.Greater(t, cutoff, int64(1))
					require.LessOrEqual(t, cutoff, opts.LockWaitDeadline)
					require.Equal(t, opts.LockWaitDeadline, probe.deadlines[i])
				}
				holder, held, err := owner.GetLockHolder(ctx, table, newTestRows(9)[0], opts)
				require.NoError(t, err)
				require.Equal(t, !expireAll, held)
				if held {
					require.Equal(t, id, holder.TxnID)
				}
				require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{}))
				require.False(t, owner.activeTxnHolder.hasActiveTxn(id))
			})
		})
	}
}
