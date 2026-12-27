// Copyright 2022 Matrix Origin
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

package client

import (
	"context"
	"errors"
	"fmt"
	goruntime "runtime"
	"sync"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"golang.org/x/time/rate"
)

type blockingTimestampWaiter struct {
	entered chan struct{}
}

type legacyBlockingTimestampWaiter struct {
	entered chan struct{}
}

type immediateTimestampWaiter struct{}

type observedWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

type blockingTxnRateLimiter struct {
	entered chan struct{}
}

type txnCreateResult struct {
	op  TxnOperator
	err error
}

func (l *blockingTxnRateLimiter) Wait(ctx, closeCtx context.Context) error {
	select {
	case l.entered <- struct{}{}:
	default:
	}
	if closeCtx == nil {
		<-ctx.Done()
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-closeCtx.Done():
		return closeCtx.Err()
	}
}

func finishAbortScanWhileShardLocked(
	t *testing.T,
	client *txnClient,
	shard *activeTxnShard,
) {
	t.Helper()
	shard.Lock()
	locked := true
	defer func() {
		if locked {
			shard.Unlock()
		}
	}()

	client.markAllActiveTxnAborted()
	require.Eventually(t, func() bool {
		client.mu.RLock()
		defer client.mu.RUnlock()
		return client.mu.waitMarkAllActiveAbortedC != nil
	}, 5*time.Second, 10*time.Millisecond)
	shard.Unlock()
	locked = false
	require.Eventually(t, func() bool {
		client.mu.RLock()
		defer client.mu.RUnlock()
		return client.mu.waitMarkAllActiveAbortedC == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func txnMarkedAborted(op *txnOperator) bool {
	op.mu.RLock()
	defer op.mu.RUnlock()
	return op.markAbortedLocked()
}

func (c *observedWaitContext) Done() <-chan struct{} {
	c.once.Do(func() {
		close(c.waiting)
	})
	return c.Context.Done()
}

type blockingCloseTxnSender struct {
	*testTxnSender
	closeStarted chan struct{}
	closeRelease chan struct{}
	closeErr     error
	mu           sync.Mutex
	closeCalls   int
}

func (s *blockingCloseTxnSender) Close() error {
	s.mu.Lock()
	s.closeCalls++
	s.mu.Unlock()
	select {
	case s.closeStarted <- struct{}{}:
	default:
	}
	<-s.closeRelease
	return s.closeErr
}

func (s *blockingCloseTxnSender) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCalls
}

func (w *blockingTimestampWaiter) GetTimestamp(ctx context.Context, _ timestamp.Timestamp) (timestamp.Timestamp, error) {
	return w.GetTimestampWithClose(ctx, timestamp.Timestamp{}, nil)
}

func (w *blockingTimestampWaiter) GetTimestampWithClose(
	ctx context.Context,
	_ timestamp.Timestamp,
	closeC <-chan struct{},
) (timestamp.Timestamp, error) {
	select {
	case w.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return timestamp.Timestamp{}, ctx.Err()
	case <-closeC:
		return timestamp.Timestamp{}, moerr.NewClientClosedNoCtx()
	}
}

func (w *blockingTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (w *blockingTimestampWaiter) Close()                                   {}
func (w *blockingTimestampWaiter) LatestTS() timestamp.Timestamp            { return timestamp.Timestamp{} }

func (w *legacyBlockingTimestampWaiter) GetTimestamp(ctx context.Context, _ timestamp.Timestamp) (timestamp.Timestamp, error) {
	select {
	case w.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return timestamp.Timestamp{}, ctx.Err()
}

func (w *legacyBlockingTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (w *legacyBlockingTimestampWaiter) Close()                                   {}
func (w *legacyBlockingTimestampWaiter) LatestTS() timestamp.Timestamp            { return timestamp.Timestamp{} }

func (immediateTimestampWaiter) GetTimestamp(
	_ context.Context,
	ts timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	return ts.Next(), nil
}

func (immediateTimestampWaiter) GetTimestampWithClose(
	_ context.Context,
	ts timestamp.Timestamp,
	_ <-chan struct{},
) (timestamp.Timestamp, error) {
	return ts.Next(), nil
}

func (immediateTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (immediateTimestampWaiter) Close()                                   {}
func (immediateTimestampWaiter) LatestTS() timestamp.Timestamp            { return timestamp.Timestamp{} }

type snapshotTimestampWaiter struct {
	called         int
	got            timestamp.Timestamp
	err            error
	waitForContext bool
}

func (w *snapshotTimestampWaiter) GetTimestamp(
	ctx context.Context,
	ts timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	w.called++
	w.got = ts
	if w.waitForContext {
		<-ctx.Done()
		return timestamp.Timestamp{}, ctx.Err()
	}
	return ts, w.err
}

func (*snapshotTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (*snapshotTimestampWaiter) Close()                                   {}
func (*snapshotTimestampWaiter) LatestTS() timestamp.Timestamp            { return timestamp.Timestamp{} }

// selectedSuccessTimestampWaiter models the valid notify-vs-cancel ordering
// where notification wins the waiter's select, but the successful return is
// delayed until after the transaction client has closed.
type selectedSuccessTimestampWaiter struct {
	entered  chan struct{}
	notify   chan struct{}
	selected chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (w *selectedSuccessTimestampWaiter) GetTimestamp(
	ctx context.Context,
	ts timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	close(w.entered)
	select {
	case <-ctx.Done():
		return timestamp.Timestamp{}, ctx.Err()
	case <-w.notify:
		close(w.selected)
	}
	<-w.release
	return ts, nil
}

func (w *selectedSuccessTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {
	w.once.Do(func() { close(w.notify) })
}
func (*selectedSuccessTimestampWaiter) Close()                        {}
func (*selectedSuccessTimestampWaiter) LatestTS() timestamp.Timestamp { return timestamp.Timestamp{} }

func TestAdjustClient(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	assert.NotNil(t, c.generator)
	assert.NotNil(t, c.limiter)
	// Verify sharded activeTxns are initialized
	for i := range c.activeTxns {
		assert.NotNil(t, c.activeTxns[i].txns)
	}
}

func TestNewWithSnapshotWaitsForLocalLogtail(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)))
	runtime.SetupServiceBasedRuntime("", rt)

	target := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7}
	waitErr := errors.New("wait logtail failed")

	tests := []struct {
		name       string
		snapshotTS timestamp.Timestamp
		waiter     *snapshotTimestampWaiter
		wantErr    error
		wantCalls  int
	}{
		{
			name:       "waits through snapshot timestamp",
			snapshotTS: target,
			waiter:     &snapshotTimestampWaiter{},
			wantCalls:  1,
		},
		{
			name:       "propagates wait failure",
			snapshotTS: target,
			waiter:     &snapshotTimestampWaiter{err: waitErr},
			wantErr:    waitErr,
			wantCalls:  1,
		},
		{
			name:      "skips empty snapshot timestamp",
			waiter:    &snapshotTimestampWaiter{err: waitErr},
			wantCalls: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewTxnClient(
				"",
				newTestTxnSender(),
				WithTimestampWaiter(tt.waiter),
			)
			op, release, err := c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{
				Txn: txn.TxnMeta{
					ID:         []byte("remote-txn"),
					SnapshotTS: tt.snapshotTS,
				},
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Nil(t, op)
			} else {
				require.NoError(t, err)
				require.NotNil(t, op)
			}
			if err == nil {
				require.Equal(t, tt.snapshotTS, c.MinTimestamp())
				release()
			}
			require.True(t, c.MinTimestamp().IsEmpty())
			require.Equal(t, tt.wantCalls, tt.waiter.called)
			if tt.wantCalls > 0 {
				require.Equal(t, tt.snapshotTS.Prev(), tt.waiter.got)
			}
		})
	}
}

func TestNewWithSnapshotWithoutTimestampWaiter(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)))
	runtime.SetupServiceBasedRuntime("", rt)

	c := NewTxnClient("", newTestTxnSender())
	op, release, err := c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{
		Txn: txn.TxnMeta{
			ID:         []byte("remote-txn"),
			SnapshotTS: timestamp.Timestamp{PhysicalTime: 100},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, op)
	ts := op.SnapshotTS()
	_, other, err := c.NewWithSnapshot(t.Context(), txn.CNTxnSnapshot{Txn: op.Txn()})
	require.NoError(t, err)
	release()
	release()
	require.Equal(t, ts, c.MinTimestamp())
	other()
	require.True(t, c.MinTimestamp().IsEmpty())
}

func TestNewWithSnapshotPropagatesContextCancellation(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)))
	runtime.SetupServiceBasedRuntime("", rt)

	waiter := &snapshotTimestampWaiter{waitForContext: true}
	c := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(waiter))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	op, _, err := c.NewWithSnapshot(ctx, txn.CNTxnSnapshot{
		Txn: txn.TxnMeta{
			ID:         []byte("remote-txn"),
			SnapshotTS: timestamp.Timestamp{PhysicalTime: 100},
		},
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, op)
	require.Equal(t, 1, waiter.called)
	require.True(t, c.MinTimestamp().IsEmpty())
}

func TestNewWithSnapshotRejectsSuccessSelectedBeforeClientClose(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)))
	runtime.SetupServiceBasedRuntime("", rt)

	waiter := &selectedSuccessTimestampWaiter{
		entered:  make(chan struct{}),
		notify:   make(chan struct{}),
		selected: make(chan struct{}),
		release:  make(chan struct{}),
	}
	c := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(waiter))
	released := false
	defer func() {
		if !released {
			close(waiter.release)
		}
	}()
	resultC := make(chan txnCreateResult, 1)
	go func() {
		op, _, err := c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{
			Txn: txn.TxnMeta{
				ID:         []byte("remote-txn"),
				SnapshotTS: timestamp.Timestamp{PhysicalTime: 100},
			},
		})
		resultC <- txnCreateResult{op: op, err: err}
	}()

	select {
	case <-waiter.entered:
	case <-time.After(time.Second):
		t.Fatal("NewWithSnapshot did not enter the timestamp wait")
	}
	waiter.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: 100})
	select {
	case <-waiter.selected:
	case <-time.After(time.Second):
		t.Fatal("timestamp wait did not select the successful notification")
	}
	closeErrC := make(chan error, 1)
	go func() { closeErrC <- c.Close() }()
	select {
	case err := <-closeErrC:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("client Close was blocked by the timestamp wait")
	}
	close(waiter.release)
	released = true

	select {
	case result := <-resultC:
		require.Nil(t, result.op)
		require.True(t, moerr.IsMoErrCode(result.err, moerr.ErrClientClosed))
	case <-time.After(time.Second):
		t.Fatal("NewWithSnapshot did not finish after releasing selected success")
	}
}

func TestZeroValueClientShardedMaps(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()

	// Create a mock txnOperator
	op := &txnOperator{}
	op.reset.txnID = []byte("test1")

	// Should not panic when accessing sharded maps
	c.addActiveTxn(op)
	assert.Equal(t, int64(1), c.atomic.activeTxnCount.Load())

	gotOp, ok := c.getActiveTxn("test1")
	assert.True(t, ok)
	assert.NotNil(t, gotOp)

	c.removeActiveTxn("test1")
	assert.Equal(t, int64(0), c.atomic.activeTxnCount.Load())
}

func TestIterTxnIDs(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()

	activeOp := &txnOperator{}
	activeOp.reset.txnID = []byte("active")
	c.addActiveTxn(activeOp)

	waitOp := &txnOperator{}
	waitOp.reset.txnID = []byte("waiting")
	c.mu.Lock()
	c.mu.waitActiveTxns = append(c.mu.waitActiveTxns, waitOp)
	c.mu.Unlock()

	got := make(map[string]bool)
	c.IterTxnIDs(func(txnID []byte) bool {
		got[string(txnID)] = true
		txnID[0] = 'x'
		return true
	})

	require.True(t, got["active"])
	require.True(t, got["waiting"])
	require.Equal(t, []byte("waiting"), waitOp.reset.txnID)
	_, ok := c.getActiveTxn("active")
	require.True(t, ok)
}

func TestWaitActiveQueueClearsRemovedSlots(t *testing.T) {
	first := &txnOperator{}
	first.reset.txnID = []byte("first")
	second := &txnOperator{}
	second.reset.txnID = []byte("second")
	c := &txnClient{}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.mu.waitActiveTxns = make([]*txnOperator, 2, 4)
	c.mu.waitActiveTxns[0] = first
	c.mu.waitActiveTxns[1] = second
	require.True(t, c.removeFromWaitActiveLocked(first.reset.txnID))
	require.Len(t, c.mu.waitActiveTxns, 1)
	require.Same(t, second, c.mu.waitActiveTxns[0])
	require.Nil(t, c.mu.waitActiveTxns[:cap(c.mu.waitActiveTxns)][1])
}

func TestPromoteWaitersSkipsCanceledAndPreservesFIFO(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	client := &txnClient{maxActiveTxn: 2}
	client.adjust()
	newWaiting := func(id string) *txnOperator {
		op := &txnOperator{}
		op.reset.txnID = []byte(id)
		op.reset.waiter = newActiveTxnWaiter()
		return op
	}
	firstCanceled := newWaiting("first-canceled")
	first := newWaiting("first")
	secondCanceled := newWaiting("second-canceled")
	second := newWaiting("second")
	third := newWaiting("third")
	require.ErrorIs(t, firstCanceled.reset.waiter.abort(context.Canceled), context.Canceled)
	require.ErrorIs(t, secondCanceled.reset.waiter.abort(context.Canceled), context.Canceled)

	client.mu.Lock()
	defer client.mu.Unlock()
	queue := []*txnOperator{firstCanceled, first, secondCanceled, second, third}
	client.mu.waitActiveTxns = queue
	client.mu.users = 2

	client.releaseUserTxnLocked()
	require.Equal(t, 2, client.mu.users)
	require.Equal(t, []*txnOperator{secondCanceled, second, third}, client.mu.waitActiveTxns)
	active, ok := client.getActiveTxn("first")
	require.True(t, ok)
	require.Same(t, first, active)

	client.releaseUserTxnLocked()
	require.Equal(t, 2, client.mu.users)
	require.Equal(t, []*txnOperator{third}, client.mu.waitActiveTxns)
	active, ok = client.getActiveTxn("second")
	require.True(t, ok)
	require.Same(t, second, active)
	require.Equal(t, int64(2), client.atomic.activeTxnCount.Load())
	for _, op := range queue[:4] {
		require.Nil(t, op)
	}
}

func TestNewTxnAndReset(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 {
			return 1
		}, 0)))
	runtime.SetupServiceBasedRuntime("", rt)
	c := NewTxnClient("", newTestTxnSender())
	c.Resume()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tx, err := c.New(ctx, newTestTimestamp(0))
	require.NoError(t, err)
	require.NotNil(t, tx)
	txnMeta := tx.(*txnOperator).mu.txn
	assert.Equal(t, timestamp.Timestamp{PhysicalTime: 0}, txnMeta.SnapshotTS)
	assert.NotEmpty(t, txnMeta.ID)
	assert.Equal(t, txn.TxnStatus_Active, txnMeta.Status)

	require.NoError(t, tx.Rollback(ctx))

	// Create a new transaction (object pool will reuse the freed operator)
	tx, err = c.New(ctx, newTestTimestamp(0))
	require.NoError(t, err)
	require.NotNil(t, tx)
	txnMeta = tx.(*txnOperator).mu.txn
	assert.Equal(t, timestamp.Timestamp{PhysicalTime: 0}, txnMeta.SnapshotTS)
	assert.NotEmpty(t, txnMeta.ID)
	assert.Equal(t, txn.TxnStatus_Active, txnMeta.Status)
}

func TestRestartTxnRejectsPendingRunningSQLCleanup(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := c.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		tc := op.(*txnOperator)
		closedC := make(chan struct{})
		tc.AppendEventCallback(ClosedEvent, TxnEventCallback{Func: func(context.Context, TxnOperator, TxnEvent, any) error {
			close(closedC)
			return nil
		}})

		_, runningCancel := context.WithCancel(context.Background())
		runningToken := mustEnterRunSQL(t, tc, runningCancel, "stuck sql")
		commitCtx, cancelCommit := context.WithCancel(ctx)
		cancelCommit()
		require.ErrorIs(t, tc.Commit(commitCtx), context.Canceled)

		_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))

		tc.ExitRunSqlWithToken(runningToken)
		select {
		case <-closedC:
		case <-time.After(time.Second):
			t.Fatal("deferred rollback did not close the transaction")
		}
		require.Eventually(t, func() bool {
			tc.mu.RLock()
			defer tc.mu.RUnlock()
			return tc.mu.terminalOutcome == txnTerminalOutcomeSucceeded
		}, time.Second, time.Millisecond)

		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, restarted.Rollback(ctx))
	})
}

func TestRestartTxnRejectsFailedDeferredRollback(t *testing.T) {
	tests := []struct {
		name         string
		workspaceErr error
		sendErr      error
		unlockErr    error
	}{
		{name: "workspace", workspaceErr: assert.AnError},
		{name: "tn rollback", sendErr: assert.AnError},
		{name: "unlock", unlockErr: assert.AnError},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			RunTxnTests(func(c TxnClient, sender rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client := c.(*txnClient)
				op, err := c.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				tc := op.(*txnOperator)
				workspace := &trackingWorkspace{rollbackErr: test.workspaceErr}
				lockService := &trackingUnlockLockService{unlockErr: test.unlockErr}
				tc.AddWorkspace(workspace)
				tc.lockService = lockService
				tc.mu.Lock()
				tc.mu.txn.TNShards = []metadata.TNShard{{TNShardRecord: metadata.TNShardRecord{ShardID: 1}}}
				tc.mu.txn.Mode = txn.TxnMode_Pessimistic
				tc.mu.Unlock()

				if test.sendErr != nil {
					sender.(*testTxnSender).setManual(func(result *rpc.SendResult, _ error) (*rpc.SendResult, error) {
						result.Release()
						return nil, test.sendErr
					})
				}

				_, runningCancel := context.WithCancel(context.Background())
				runningToken := mustEnterRunSQL(t, tc, runningCancel, "stuck sql")
				commitCtx, cancelCommit := context.WithCancel(ctx)
				cancelCommit()
				require.ErrorIs(t, tc.Commit(commitCtx), context.Canceled)
				tc.ExitRunSqlWithToken(runningToken)

				require.Eventually(t, func() bool {
					tc.mu.RLock()
					defer tc.mu.RUnlock()
					return tc.mu.terminalOutcome == txnTerminalOutcomeFailed
				}, time.Second, time.Millisecond)
				require.Equal(t, 1, workspace.rollbackCount)
				require.Equal(t, 1, lockService.unlockCount)
				requests := sender.(*testTxnSender).getLastRequests()
				require.Len(t, requests, 1)
				require.Equal(t, txn.TxnMethod_Rollback, requests[0].Method)

				for range 2 {
					_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
				}
				_, err = tc.TryEnterRunSqlWithTokenAndSQL(nil, "after failed cleanup")
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
			})
		})
	}
}

func TestRestartTxnRejectsFailedSynchronousTerminalCall(t *testing.T) {
	actions := []struct {
		name string
		run  func(context.Context, *txnOperator) error
	}{
		{name: "commit", run: func(ctx context.Context, tc *txnOperator) error {
			return tc.Commit(ctx)
		}},
		{name: "rollback", run: func(ctx context.Context, tc *txnOperator) error {
			return tc.Rollback(ctx)
		}},
		{name: "write-and-commit", run: func(ctx context.Context, tc *txnOperator) error {
			result, err := tc.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
			if result != nil {
				result.Release()
			}
			return err
		}},
	}

	for _, action := range actions {
		t.Run(action.name, func(t *testing.T) {
			RunTxnTests(func(c TxnClient, sender rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client := c.(*txnClient)
				op, err := c.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				tc := op.(*txnOperator)
				tc.mu.Lock()
				tc.mu.txn.TNShards = []metadata.TNShard{{TNShardRecord: metadata.TNShardRecord{ShardID: 1}}}
				oldTxnID := append([]byte(nil), tc.reset.txnID...)
				tc.mu.Unlock()
				sender.(*testTxnSender).setManual(func(result *rpc.SendResult, _ error) (*rpc.SendResult, error) {
					result.Release()
					return nil, assert.AnError
				})

				require.ErrorIs(t, action.run(ctx, tc), assert.AnError)
				tc.mu.RLock()
				require.True(t, tc.mu.closed)
				require.Equal(t, txnTerminalOutcomeFailed, tc.mu.terminalOutcome)
				tc.mu.RUnlock()

				for range 2 {
					_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
				}
				require.Equal(t, oldTxnID, tc.reset.txnID)
				_, err = tc.TryEnterRunSqlWithTokenAndSQL(nil, "after failed terminal call")
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
			})
		})
	}
}

func TestRestartTxnRejectsAbnormalTerminalFinalization(t *testing.T) {
	panicValue := "injected terminal panic"
	exits := []struct {
		name          string
		action        func()
		expectedPanic any
	}{
		{
			name: "panic",
			action: func() {
				panic(panicValue)
			},
			expectedPanic: panicValue,
		},
		{
			name:   "goexit",
			action: goruntime.Goexit,
		},
	}
	terminalCalls := []struct {
		name string
		run  func(context.Context, *txnOperator) error
	}{
		{
			name: "commit",
			run:  func(ctx context.Context, tc *txnOperator) error { return tc.Commit(ctx) },
		},
		{
			name: "write-and-commit",
			run: func(ctx context.Context, tc *txnOperator) error {
				result, err := tc.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
				if result != nil {
					result.Release()
				}
				return err
			},
		},
	}
	phases := []struct {
		name   string
		inject func(*txnOperator, *trackingWorkspace, func())
	}{
		{
			name: "workspace-finalize",
			inject: func(_ *txnOperator, workspace *trackingWorkspace, action func()) {
				workspace.finalizeAction = action
			},
		},
		{
			name: "closed-callback",
			inject: func(tc *txnOperator, _ *trackingWorkspace, action func()) {
				tc.AppendEventCallback(ClosedEvent, TxnEventCallback{Func: func(context.Context, TxnOperator, TxnEvent, any) error {
					action()
					return nil
				}})
			},
		},
	}

	for _, terminalCall := range terminalCalls {
		for _, phase := range phases {
			for _, exit := range exits {
				t.Run(terminalCall.name+"/"+phase.name+"/"+exit.name, func(t *testing.T) {
					RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						client := c.(*txnClient)
						op, err := client.New(ctx, timestamp.Timestamp{})
						require.NoError(t, err)
						tc := op.(*txnOperator)
						workspace := &trackingWorkspace{
							commitRequests: []txn.TxnRequest{newTNRequest(1, 1)},
						}
						phase.inject(tc, workspace, exit.action)
						tc.AddWorkspace(workspace)
						oldTxnID := append([]byte(nil), tc.reset.txnID...)

						returned := make(chan error, 1)
						recovered := make(chan any, 1)
						done := make(chan struct{})
						go func() {
							defer close(done)
							defer func() { recovered <- recover() }()
							returned <- terminalCall.run(ctx, tc)
						}()
						select {
						case <-done:
						case <-ctx.Done():
							t.Fatal("terminal call did not finish its abnormal exit")
						}
						require.Equal(t, exit.expectedPanic, <-recovered)
						select {
						case err := <-returned:
							t.Fatalf("terminal call returned normally: %v", err)
						default:
						}

						tc.mu.RLock()
						require.True(t, tc.mu.closed)
						require.Equal(t, txnTerminalOutcomeFailed, tc.mu.terminalOutcome)
						tc.mu.RUnlock()
						require.Equal(t, 1, workspace.finalizeCount)
						require.Equal(t, oldTxnID, tc.reset.txnID)
						require.Same(t, workspace, tc.reset.workspace)

						for range 2 {
							_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
						}
						_, err = tc.TryEnterRunSqlWithTokenAndSQL(nil, "after abnormal terminal exit")
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
					})
				})
			}
		}
	}
}

func TestRestartTxnRejectsPanicAfterWorkspaceFinalization(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		tc := op.(*txnOperator)
		workspace := &trackingWorkspace{commitRequests: []txn.TxnRequest{newTNRequest(1, 1)}}
		tc.AddWorkspace(workspace)
		panicValue := "injected commit cost callback panic"
		costEventCalled := false
		tc.AppendEventCallback(CommitEvent, TxnEventCallback{Func: func(_ context.Context, _ TxnOperator, event TxnEvent, _ any) error {
			if event.CostEvent {
				costEventCalled = true
				panic(panicValue)
			}
			return nil
		}})

		var recovered any
		func() {
			defer func() { recovered = recover() }()
			err = tc.Commit(ctx)
		}()
		require.Equal(t, panicValue, recovered)
		require.NoError(t, err)
		require.True(t, costEventCalled)
		require.Equal(t, 1, workspace.finalizeCount)

		tc.mu.RLock()
		require.True(t, tc.mu.closed)
		require.Equal(t, txnTerminalOutcomeFailed, tc.mu.terminalOutcome)
		tc.mu.RUnlock()
		_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
	})
}

func TestCloseAsAbortedDoesNotPublishSuccessAfterAbnormalCallback(t *testing.T) {
	panicValue := "injected closed callback panic"
	exits := []struct {
		name          string
		callback      func()
		expectedPanic any
	}{
		{
			name: "panic",
			callback: func() {
				panic(panicValue)
			},
			expectedPanic: panicValue,
		},
		{
			name:     "goexit",
			callback: goruntime.Goexit,
		},
	}

	for _, exit := range exits {
		t.Run(exit.name, func(t *testing.T) {
			RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client := c.(*txnClient)
				op, err := client.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				tc := op.(*txnOperator)
				tc.AppendEventCallback(ClosedEvent, TxnEventCallback{Func: func(context.Context, TxnOperator, TxnEvent, any) error {
					exit.callback()
					return nil
				}})

				returned := make(chan struct{}, 1)
				recovered := make(chan any, 1)
				done := make(chan struct{})
				go func() {
					defer close(done)
					defer func() { recovered <- recover() }()
					tc.closeAsAborted(ctx, assert.AnError)
					returned <- struct{}{}
				}()
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("closeAsAborted did not finish its abnormal exit")
				}
				require.Equal(t, exit.expectedPanic, <-recovered)
				select {
				case <-returned:
					t.Fatal("closeAsAborted returned normally")
				default:
				}

				tc.mu.RLock()
				require.True(t, tc.mu.closed)
				require.Equal(t, txnTerminalOutcomeFailed, tc.mu.terminalOutcome)
				tc.mu.RUnlock()
				_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
			})
		})
	}
}

func TestRestartTxnRejectsCommitWithFailedUnlock(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := c.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		tc := op.(*txnOperator)
		workspace := &trackingWorkspace{commitRequests: []txn.TxnRequest{newTNRequest(1, 1)}}
		lockService := &trackingUnlockLockService{unlockErr: assert.AnError}
		tc.AddWorkspace(workspace)
		tc.lockService = lockService
		tc.mu.Lock()
		tc.mu.txn.Mode = txn.TxnMode_Pessimistic
		tc.mu.Unlock()

		// TN commit is authoritative, so preserve the successful Commit result
		// and workspace finalization. Only reuse is rejected because old locks
		// still have no confirmed cleanup owner.
		require.NoError(t, tc.Commit(ctx))
		require.Equal(t, 1, workspace.finalizeCount)
		require.Zero(t, workspace.rollbackCount)
		require.Equal(t, 1, lockService.unlockCount)
		tc.mu.RLock()
		require.True(t, tc.mu.closed)
		require.Equal(t, txn.TxnStatus_Committed, tc.mu.txn.Status)
		require.Equal(t, txnTerminalOutcomeFailed, tc.mu.terminalOutcome)
		tc.mu.RUnlock()

		_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), err)
	})
}

func TestRestartTxnAfterSuccessfulWriteAndCommit(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := c.New(ctx, timestamp.Timestamp{}, WithCatalogMaintenance())
		require.NoError(t, err)
		require.True(t, op.TxnOptions().CatalogMaintenance())
		result, err := op.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
		require.NoError(t, err)
		if result != nil {
			result.Release()
		}

		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.NoError(t, err)
		require.False(t, restarted.TxnOptions().CatalogMaintenance())
		require.NoError(t, restarted.Rollback(ctx))
	})
}

func TestRestartTxnRejectsActiveOperator(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		op, err := c.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)

		_, err = c.(*txnClient).RestartTxn(ctx, op, timestamp.Timestamp{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
		require.NoError(t, op.Rollback(ctx))
	})
}

func TestRestartTxnImmediatelyAfterLastRunSQLExit(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		client := c.(*txnClient)

		for range 128 {
			op, err := client.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			tc := op.(*txnOperator)

			runningCtx, runningCancel := context.WithCancel(context.Background())
			token := mustEnterRunSQL(t, tc, runningCancel, "last old-generation sql")
			commitC := make(chan error, 1)
			go func() {
				commitC <- tc.Commit(ctx)
			}()

			// Cancellation proves Commit sealed the tracker and is waiting for
			// this token, without relying on scheduler timing.
			select {
			case <-runningCtx.Done():
			case <-ctx.Done():
				t.Fatal("commit did not wait for running SQL")
			}

			exitDone := make(chan struct{})
			go func() {
				tc.ExitRunSqlWithToken(token)
				close(exitDone)
			}()
			require.NoError(t, <-commitC)

			// Restart as soon as the drain notification releases Commit. Do not
			// wait for the Exit caller to return: it must have no old-generation
			// state access remaining after publishing the drain.
			restarted, err := client.RestartTxn(ctx, tc, timestamp.Timestamp{})
			require.NoError(t, err)
			<-exitDone

			newTC := restarted.(*txnOperator)
			newToken := mustEnterRunSQL(t, newTC, nil, "new-generation sql")
			require.NotEqual(t, token, newToken)
			newTC.ExitRunSqlWithToken(newToken)
			require.NoError(t, restarted.Rollback(ctx))
		}
	})
}

func TestRestartTxnKeepsRunSQLSealedUntilAdmissionCompletes(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, op.Rollback(ctx))

		registrationErr := make(chan error, 1)
		terminalErr := make(chan error, 1)
		client.txnOpenedCallbacks = []func(TxnOperator){func(opened TxnOperator) {
			_, sqlCancel := context.WithCancel(context.Background())
			token, err := TryEnterRunSqlWithTokenAndSQL(opened, sqlCancel, "late old-generation sql")
			require.Zero(t, token)
			registrationErr <- err
			terminalErr <- opened.Commit(ctx)
		}}

		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.NoError(t, err)
		require.True(t, moerr.IsMoErrCode(<-registrationErr, moerr.ErrTxnClosed))
		require.True(t, moerr.IsMoErrCode(<-terminalErr, moerr.ErrTxnClosed))

		_, sqlCancel := context.WithCancel(context.Background())
		token, err := TryEnterRunSqlWithTokenAndSQL(restarted, sqlCancel, "new-generation sql")
		require.NoError(t, err)
		require.NotZero(t, token)
		restarted.ExitRunSqlWithToken(token)
		sqlCancel()
		require.NoError(t, restarted.Rollback(ctx))
	})
}

func TestRestartTxnDoesNotRetainAbortFlag(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		client := tc.(*txnClient)
		op, err := client.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		old := op.(*txnOperator)
		old.addFlag(AbortedFlag)
		require.NoError(t, old.Rollback(context.Background()))

		restarted, err := client.RestartTxn(
			context.Background(),
			old,
			timestamp.Timestamp{})
		require.NoError(t, err)
		current := restarted.(*txnOperator)
		require.False(t, txnMarkedAborted(current))
		require.NoError(t, current.Rollback(context.Background()))
	})
}

func TestAbortScanDoesNotMarkRestartedGeneration(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := tc.(*txnClient)

		op, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		old := op.(*txnOperator)

		// Split the real worker path at its ownership boundary: collect the old
		// generation, then delay the mutation until the same operator pointer has
		// been reused by RestartTxn.
		collected := client.collectActiveTxnGenerationsBefore(
			old.reset.createAt.Add(time.Nanosecond))
		require.Len(t, collected, 1)
		require.Same(t, old, collected[0].op)

		require.NoError(t, old.Rollback(ctx))
		restarted, err := client.RestartTxn(ctx, old, timestamp.Timestamp{})
		require.NoError(t, err)
		current := restarted.(*txnOperator)
		require.Same(t, old, current)

		require.False(t, collected[0].markAborted())
		require.False(t, txnMarkedAborted(current))
		result, err := current.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
		require.NoError(t, err)
		if result != nil {
			result.Release()
		}
	})
}

func TestRestartTxnAdmissionFailureLeavesOperatorClosed(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, op.Rollback(ctx))

		canceledCtx, cancelRestart := context.WithCancel(ctx)
		cancelRestart()
		_, err = client.RestartTxn(canceledCtx, op, timestamp.Timestamp{})
		require.ErrorIs(t, err, context.Canceled)

		tc := op.(*txnOperator)
		tc.mu.RLock()
		require.True(t, tc.mu.closed)
		require.Equal(t, txn.TxnStatus_Aborted, tc.mu.txn.Status)
		tc.mu.RUnlock()

		rejectedCtx, rejectedCancel := context.WithCancel(context.Background())
		token, err := tc.TryEnterRunSqlWithTokenAndSQL(rejectedCancel, "sql after failed restart")
		require.Zero(t, token)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
		select {
		case <-rejectedCtx.Done():
		case <-time.After(time.Second):
			t.Fatal("failed restart did not keep the SQL gate sealed")
		}

		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, restarted.Rollback(ctx))
	})
}

func TestRestartTxnCanceledSnapshotReleasesAdmission(t *testing.T) {
	waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)
		op, err := client.New(ctx, timestamp.Timestamp{}, WithUserTxn())
		require.NoError(t, err)
		require.NoError(t, op.Rollback(ctx))

		client.timestampWaiter = waiter
		restartCtx, cancelRestart := context.WithCancel(ctx)
		errC := make(chan error, 1)
		go func() {
			_, err := client.RestartTxn(restartCtx, op, timestamp.Timestamp{}, WithUserTxn())
			errC <- err
		}()

		select {
		case <-waiter.entered:
		case <-ctx.Done():
			t.Fatal("restart did not enter snapshot acquisition")
		}
		cancelRestart()
		require.ErrorIs(t, <-errC, context.Canceled)

		require.Zero(t, client.atomic.activeTxnCount.Load())
		client.mu.RLock()
		require.Zero(t, client.mu.users)
		require.Empty(t, client.mu.waitActiveTxns)
		client.mu.RUnlock()

		// Failure closes the generation without poisoning operator reuse.
		client.timestampWaiter = nil
		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{}, WithUserTxn())
		require.NoError(t, err)
		require.NoError(t, restarted.Rollback(ctx))
	}, WithMaxActiveTxn(1))
}

func TestRestartTxnCanceledMaxActiveWaitReleasesAdmission(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := c.(*txnClient)

		reusable, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, reusable.Rollback(ctx))
		holder, err := client.New(ctx, timestamp.Timestamp{}, WithUserTxn())
		require.NoError(t, err)

		restartCtx, cancelRestart := context.WithCancel(ctx)
		errC := make(chan error, 1)
		go func() {
			_, err := client.RestartTxn(
				restartCtx,
				reusable,
				timestamp.Timestamp{},
				WithUserTxn(),
				WithSkipPushClientReady(),
			)
			errC <- err
		}()

		require.Eventually(t, func() bool {
			client.mu.RLock()
			defer client.mu.RUnlock()
			return len(client.mu.waitActiveTxns) == 1
		}, time.Second, time.Millisecond)
		cancelRestart()
		require.ErrorIs(t, <-errC, context.Canceled)

		client.mu.RLock()
		require.Equal(t, 1, client.mu.users)
		require.Empty(t, client.mu.waitActiveTxns)
		client.mu.RUnlock()
		require.Equal(t, int64(1), client.atomic.activeTxnCount.Load())

		require.NoError(t, holder.Rollback(ctx))
		restarted, err := client.RestartTxn(ctx, reusable, timestamp.Timestamp{}, WithUserTxn())
		require.NoError(t, err)
		require.NoError(t, restarted.Rollback(ctx))
	}, WithMaxActiveTxn(1))
}

func TestRestartTxnCannotReopenRunSQLAfterConcurrentClose(t *testing.T) {
	op := &txnOperator{}
	op.reset.txnID = []byte("restart")
	op.reset.runSQLTracker.seal()
	op.mu.closed = true

	err := op.openRunSQLAfterRestart()
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
	_, err = op.TryEnterRunSqlWithTokenAndSQL(nil, "select 1")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
}

func TestRestartTxnFinalizationRejectsClosedClient(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	client := NewTxnClient("", newTestTxnSender()).(*txnClient)
	client.Resume()

	op, err := client.New(
		context.Background(),
		timestamp.Timestamp{},
		WithUserTxn())
	require.NoError(t, err)
	operator := op.(*txnOperator)
	require.NoError(t, operator.Rollback(context.Background()))
	require.NoError(t, operator.claimRestart())
	operator.initForRestart(
		client.newTxnMeta(),
		client.getTxnOptions([]TxnOption{WithUserTxn()})...)
	admitted, err := client.doCreateTxn(
		context.Background(),
		operator,
		timestamp.Timestamp{})
	require.NoError(t, err)
	require.Same(t, operator, admitted)
	require.Equal(t, int64(1), client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	users := client.mu.users
	client.mu.RUnlock()
	require.Equal(t, 1, users)

	require.NoError(t, client.Close())
	err = client.completeRestartTxn(context.Background(), operator)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
	require.Zero(t, client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	users = client.mu.users
	client.mu.RUnlock()
	require.Zero(t, users)
	operator.mu.RLock()
	closed := operator.mu.closed
	operator.mu.RUnlock()
	require.True(t, closed)
	_, err = operator.TryEnterRunSqlWithTokenAndSQL(nil, "select 1")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
}

func TestRestartTxnFinalizationLinearizesBeforeClientClose(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	sender := &blockingCloseTxnSender{
		testTxnSender: newTestTxnSender(),
		closeStarted:  make(chan struct{}, 1),
		closeRelease:  make(chan struct{}),
	}
	client := NewTxnClient("", sender).(*txnClient)
	client.Resume()

	op, err := client.New(
		context.Background(),
		timestamp.Timestamp{},
		WithUserTxn(),
	)
	require.NoError(t, err)
	require.NoError(t, op.Rollback(context.Background()))
	operator := op.(*txnOperator)
	require.NoError(t, operator.claimRestart())
	operator.initForRestart(
		client.newTxnMeta(),
		client.getTxnOptions([]TxnOption{WithUserTxn()})...,
	)
	admitted, err := client.doCreateTxn(
		context.Background(),
		operator,
		timestamp.Timestamp{},
	)
	require.NoError(t, err)
	require.Same(t, operator, admitted)

	operator.reset.runSQLTracker.mu.Lock()
	trackerLocked := true
	closeReleased := false
	defer func() {
		if trackerLocked {
			operator.reset.runSQLTracker.mu.Unlock()
		}
		if !closeReleased {
			close(sender.closeRelease)
		}
	}()

	restartDone := make(chan error, 1)
	go func() {
		restartDone <- client.completeRestartTxn(context.Background(), operator)
	}()
	require.Eventually(t, func() bool {
		if client.lifecycle.gate.TryLock() {
			client.lifecycle.gate.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond)

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- client.Close()
	}()
	require.Eventually(t, func() bool {
		if client.lifecycle.gate.TryRLock() {
			client.lifecycle.gate.RUnlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond)
	require.False(t, client.isClosed())
	select {
	case <-sender.closeStarted:
		t.Fatal("Close passed restart finalization before its gates opened")
	default:
	}

	operator.reset.runSQLTracker.mu.Unlock()
	trackerLocked = false
	require.NoError(t, <-restartDone)
	select {
	case <-sender.closeStarted:
	case <-time.After(time.Second):
		t.Fatal("Close did not proceed after restart finalization")
	}
	require.True(t, client.isClosed())
	require.NoError(t, operator.Rollback(context.Background()))

	close(sender.closeRelease)
	closeReleased = true
	require.NoError(t, <-closeDone)
	require.Zero(t, client.atomic.activeTxnCount.Load())
}

func TestRestartTxnClaimsClosedOperatorOnce(t *testing.T) {
	op := &txnOperator{}
	op.reset.runSQLTracker.seal()
	op.mu.closed = true
	op.mu.terminalOutcome = txnTerminalOutcomeSucceeded

	start := make(chan struct{})
	results := make(chan error, 2)
	for i := 0; i < cap(results); i++ {
		go func() {
			<-start
			results <- op.claimRestart()
		}()
	}
	close(start)

	successes := 0
	for i := 0; i < cap(results); i++ {
		err := <-results
		if err == nil {
			successes++
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
		}
	}
	require.Equal(t, 1, successes)
}

func TestNewTxnWithNormalStateWait(t *testing.T) {
	defer leaktest.AfterTest(t)()
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 {
			return 1
		}, 0)))
	runtime.SetupServiceBasedRuntime("", rt)
	c := NewTxnClient("", newTestTxnSender())
	defer func() {
		require.NoError(t, c.Close())
	}()

	// Do not resume the txn client for now.
	// c.Resume()
	const waiters = 4
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	waitContexts := make([]*observedWaitContext, 0, waiters)
	for i := 0; i < waiters; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		waitCtx := &observedWaitContext{
			Context: ctx,
			waiting: make(chan struct{}),
		}
		waitContexts = append(waitContexts, waitCtx)
		wg.Add(1)
		go func(ctx context.Context) {
			defer wg.Done()
			tx, err := c.New(ctx, newTestTimestamp(0))
			if err != nil {
				errs <- err
				return
			}
			txnMeta := tx.(*txnOperator).mu.txn
			if txnMeta.SnapshotTS.PhysicalTime != 0 || len(txnMeta.ID) == 0 || txnMeta.Status != txn.TxnStatus_Active {
				errs <- assert.AnError
			}
		}(waitCtx)
	}
	for _, waitCtx := range waitContexts {
		select {
		case <-waitCtx.waiting:
		case <-time.After(time.Second):
			t.Fatal("New did not reach the paused wait")
		}
	}
	// Resume it now.
	c.Resume()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestNewTxnWithNormalStateNoWait(t *testing.T) {
	defer leaktest.AfterTest(t)()
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 {
			return 1
		}, 0)))
	runtime.SetupServiceBasedRuntime("", rt)
	c := NewTxnClient("", newTestTxnSender(), WithNormalStateNoWait(true))
	defer func() {
		require.NoError(t, c.Close())
	}()

	// Do not resume the txn client.
	// c.Resume()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
			defer cancel()
			tx, err := c.New(ctx, newTestTimestamp(0))
			assert.Error(t, err)
			assert.Nil(t, tx)
		}()
	}
	wg.Wait()
}

func TestNewTxnWithSnapshotTS(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 {
			return 1
		}, 0)))
	runtime.SetupServiceBasedRuntime("", rt)
	c := NewTxnClient("", newTestTxnSender())
	c.Resume()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.New(ctx, newTestTimestamp(0), WithSnapshotTS(timestamp.Timestamp{PhysicalTime: 10}))
	require.NoError(t, err)
	require.NotNil(t, tx)
	txnMeta := tx.(*txnOperator).mu.txn
	assert.Equal(t, timestamp.Timestamp{PhysicalTime: 10}, txnMeta.SnapshotTS)
	assert.NotEmpty(t, txnMeta.ID)
	assert.Equal(t, txn.TxnStatus_Active, txnMeta.Status)
}

func TestTxnClientPauseAndResume(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 {
			return 1
		}, 0)))
	runtime.SetupServiceBasedRuntime("", rt)
	c := NewTxnClient("", newTestTxnSender())

	c.Pause()
	require.Equal(t, paused, c.(*txnClient).mu.state)
	c.Resume()
	require.Equal(t, normal, c.(*txnClient).mu.state)
}

func TestLimit(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, ts rpc.TxnSender) {
			ctx := context.Background()

			c := make(chan struct{})
			c2 := make(chan struct{})
			n := 0
			go func() {
				defer close(c2)
				for {
					select {
					case <-c:
						return
					default:
						op, err := tc.New(ctx, newTestTimestamp(0))
						require.NoError(t, err)
						require.NoError(t, op.Rollback(ctx))
						n++
					}
				}
			}()
			time.Sleep(time.Millisecond * 200)
			close(c)
			<-c2
			require.True(t, n < 5)
		},
		WithTxnLimit(1))
}

func TestTxnLimitWaitCancellationClosesUnadmittedRestart(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	tc := NewTxnClient("", newTestTxnSender())
	defer func() { require.NoError(t, tc.Close()) }()
	tc.Resume()
	client := tc.(*txnClient)

	op, err := tc.New(context.Background(), timestamp.Timestamp{})
	require.NoError(t, err)
	require.NoError(t, op.Rollback(context.Background()))

	limiter := &blockingTxnRateLimiter{entered: make(chan struct{}, 1)}
	client.limiter = limiter
	ctx, cancel := context.WithCancel(context.Background())
	resultC := make(chan txnCreateResult, 1)
	go func() {
		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		resultC <- txnCreateResult{op: restarted, err: err}
	}()

	select {
	case <-limiter.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("RestartTxn did not enter the rate-limit wait")
	}
	cancel()
	var result txnCreateResult
	select {
	case result = <-resultC:
	case <-time.After(5 * time.Second):
		t.Fatal("RestartTxn did not return after rate-limit cancellation")
	}
	require.Nil(t, result.op)
	require.ErrorIs(t, result.err, context.Canceled)
	require.Zero(t, client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	require.Zero(t, client.mu.users)
	require.Empty(t, client.mu.waitActiveTxns)
	client.mu.RUnlock()

	// The canceled, unadmitted generation is terminally closed and can be
	// reused by a later explicit restart.
	client.limiter = unlimitedTxnRateLimiter{}
	restarted, err := client.RestartTxn(context.Background(), op, timestamp.Timestamp{})
	require.NoError(t, err)
	require.NoError(t, restarted.Rollback(context.Background()))
}

func TestTxnLimitWaitUnblockedByClientClose(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	tc := NewTxnClient("", newTestTxnSender())
	defer func() { require.NoError(t, tc.Close()) }()
	tc.Resume()
	client := tc.(*txnClient)
	limiter := &blockingTxnRateLimiter{entered: make(chan struct{}, 1)}
	client.limiter = limiter

	errC := make(chan error, 1)
	go func() {
		_, err := tc.New(context.Background(), timestamp.Timestamp{})
		errC <- err
	}()
	select {
	case <-limiter.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("New did not enter the rate-limit wait")
	}

	require.NoError(t, tc.Close())
	select {
	case err := <-errC:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
	case <-time.After(5 * time.Second):
		t.Fatal("client Close did not unblock the rate-limit wait")
	}
	require.Zero(t, client.atomic.activeTxnCount.Load())
}

func TestWaitTxnRateLimitHonorsContextDeadline(t *testing.T) {
	limiter := rate.NewLimiter(0, 1)
	require.True(t, limiter.Allow())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := waitTxnRateLimit(limiter, ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestMaxActiveTxnWithWaitPrevClosed(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, ts rpc.TxnSender) {
			ctx := context.Background()
			op1, err := tc.New(ctx, newTestTimestamp(0), WithUserTxn())
			require.NoError(t, err)

			c := make(chan struct{})
			go func() {
				defer close(c)
				_, err = tc.New(ctx, newTestTimestamp(0), WithUserTxn())
				require.NoError(t, err)
			}()

			require.NoError(t, op1.Rollback(ctx))
			<-c
		},
		WithMaxActiveTxn(1))
}

func TestConcurrentOpenCloseTxn(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, ts rpc.TxnSender) {
			ctx := context.Background()
			const goroutines = 50
			const iterations = 100

			var wg sync.WaitGroup
			wg.Add(goroutines)

			for i := 0; i < goroutines; i++ {
				go func() {
					defer wg.Done()
					for j := 0; j < iterations; j++ {
						op, err := tc.New(ctx, newTestTimestamp(0))
						require.NoError(t, err)
						require.NoError(t, op.Rollback(ctx))
					}
				}()
			}

			wg.Wait()

			// Verify final state is consistent
			v := tc.(*txnClient)
			assert.Equal(t, int64(0), v.atomic.activeTxnCount.Load())
			v.mu.RLock()
			assert.Equal(t, 0, v.mu.users)
			assert.Equal(t, 0, len(v.mu.waitActiveTxns))
			v.mu.RUnlock()
		})
}

func TestMaxActiveTxnWithWaitTimeout(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, ts rpc.TxnSender) {
			ctx := context.Background()
			op1, err := tc.New(ctx, newTestTimestamp(0), WithUserTxn())
			require.NoError(t, err)
			defer func() {
				require.NoError(t, op1.Rollback(ctx))
			}()

			ctx2, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err = tc.New(ctx2, newTestTimestamp(0), WithUserTxn())
			require.Error(t, err)

			v := tc.(*txnClient)
			v.mu.Lock()
			defer v.mu.Unlock()
			require.Equal(t, 0, len(v.mu.waitActiveTxns))
		},
		WithMaxActiveTxn(1),
	)
}

func TestCloseUnblocksMaxActiveNew(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			_, err := tc.New(ctx, timestamp.Timestamp{}, WithUserTxn())
			require.NoError(t, err)

			errC := make(chan error, 1)
			go func() {
				_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
				errC <- err
			}()

			client := tc.(*txnClient)
			require.Eventually(t, func() bool {
				client.mu.RLock()
				defer client.mu.RUnlock()
				return len(client.mu.waitActiveTxns) == 1
			}, time.Second, time.Millisecond)

			require.NoError(t, tc.Close())
			select {
			case err := <-errC:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			case <-time.After(time.Second):
				t.Fatal("max-active New did not return after client close")
			}

			client.mu.RLock()
			defer client.mu.RUnlock()
			require.Empty(t, client.mu.waitActiveTxns)
		},
		WithMaxActiveTxn(1),
	)
}

func TestCloseUnblocksAllMaxActiveWaiters(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
			require.NoError(t, err)

			const waiters = 8
			errs := make(chan error, waiters)
			for range waiters {
				go func() {
					_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
					errs <- err
				}()
			}

			client := tc.(*txnClient)
			require.Eventually(t, func() bool {
				client.mu.RLock()
				defer client.mu.RUnlock()
				return len(client.mu.waitActiveTxns) == waiters
			}, time.Second, time.Millisecond)

			require.NoError(t, tc.Close())
			for range waiters {
				select {
				case err := <-errs:
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
				case <-time.After(time.Second):
					t.Fatal("queued New did not return after client close")
				}
			}
			client.mu.RLock()
			defer client.mu.RUnlock()
			require.Empty(t, client.mu.waitActiveTxns)
		},
		WithMaxActiveTxn(1),
	)
}

func TestCloseCancelsQueuedSnapshotWait(t *testing.T) {
	waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			_, err := tc.New(
				context.Background(),
				timestamp.Timestamp{},
				WithUserTxn(),
				WithSkipPushClientReady())
			require.NoError(t, err)

			errC := make(chan error, 1)
			go func() {
				_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
				errC <- err
			}()

			select {
			case <-waiter.entered:
			case <-time.After(time.Second):
				t.Fatal("queued transaction did not enter snapshot wait")
			}

			require.NoError(t, tc.Close())
			select {
			case err := <-errC:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			case <-time.After(time.Second):
				t.Fatal("queued snapshot wait did not return after client close")
			}
		},
		WithMaxActiveTxn(1),
		WithTimestampWaiter(waiter),
	)
}

func TestCloseCancelsAdmittedSnapshotWait(t *testing.T) {
	waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			errC := make(chan error, 1)
			go func() {
				_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
				errC <- err
			}()

			select {
			case <-waiter.entered:
			case <-time.After(time.Second):
				t.Fatal("admitted transaction did not enter snapshot wait")
			}

			require.NoError(t, tc.Close())
			select {
			case err := <-errC:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			case <-time.After(time.Second):
				t.Fatal("admitted snapshot wait did not return after client close")
			}
			require.Zero(t, tc.(*txnClient).atomic.activeTxnCount.Load())
		},
		WithTimestampWaiter(waiter),
	)
}

func TestCloseCancelsRealTimestampWait(t *testing.T) {
	tw := NewTimestampWaiter(runtime.DefaultRuntime().Logger()).(*timestampWaiter)
	defer tw.Close()
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			errC := make(chan error, 1)
			go func() {
				_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
				errC <- err
			}()

			require.Eventually(t, func() bool {
				tw.mu.Lock()
				defer tw.mu.Unlock()
				return len(tw.mu.waiters) == 1
			}, time.Second, time.Millisecond)
			require.NoError(t, tc.Close())
			select {
			case err := <-errC:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			case <-time.After(time.Second):
				t.Fatal("real timestamp wait did not return after client close")
			}
			tw.mu.Lock()
			defer tw.mu.Unlock()
			require.Empty(t, tw.mu.waiters)
		},
		WithTimestampWaiter(tw),
	)
}

func TestCloseDuringAdmittedNewCleansActiveState(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	opened := make(chan struct{}, 1)
	release := make(chan struct{})
	c := NewTxnClient(
		"",
		newTestTxnSender(),
		WithTxnOpenedCallback([]func(TxnOperator){func(TxnOperator) {
			opened <- struct{}{}
			<-release
		}}),
	)
	c.Resume()

	errC := make(chan error, 1)
	go func() {
		_, err := c.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
		errC <- err
	}()
	select {
	case <-opened:
	case <-time.After(time.Second):
		t.Fatal("New did not finish admission")
	}

	require.NoError(t, c.Close())
	close(release)
	select {
	case err := <-errC:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
	case <-time.After(time.Second):
		t.Fatal("admitted New did not return after client close")
	}

	client := c.(*txnClient)
	require.Zero(t, client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	defer client.mu.RUnlock()
	require.Zero(t, client.mu.users)
	require.Empty(t, client.mu.waitActiveTxns)
}

func TestCloseCancelsLegacySnapshotWait(t *testing.T) {
	waiter := &legacyBlockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			errC := make(chan error, 1)
			go func() {
				_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
				errC <- err
			}()

			select {
			case <-waiter.entered:
			case <-time.After(time.Second):
				t.Fatal("legacy waiter did not enter snapshot wait")
			}

			require.NoError(t, tc.Close())
			select {
			case err := <-errC:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			case <-time.After(time.Second):
				t.Fatal("legacy snapshot wait did not return after client close")
			}
		},
		WithTimestampWaiter(waiter),
	)
}

func TestCloseCancelsWaitLogTailAppliedAt(t *testing.T) {
	waiter := &legacyBlockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			client := tc.(*txnClient)
			errC := make(chan error, 1)
			go func() {
				_, err := client.WaitLogTailAppliedAt(context.Background(), timestamp.Timestamp{})
				errC <- err
			}()

			select {
			case <-waiter.entered:
			case <-time.After(time.Second):
				t.Fatal("WaitLogTailAppliedAt did not enter timestamp wait")
			}

			require.NoError(t, tc.Close())
			select {
			case err := <-errC:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			case <-time.After(time.Second):
				t.Fatal("WaitLogTailAppliedAt did not return after client close")
			}
		},
		WithTimestampWaiter(waiter),
	)
}

// queueUserTxn returns once the snapshot has been assigned and New is
// waiting for a slot. The caller owns cancellation and the result.
func queueUserTxn(
	t *testing.T, ctx context.Context, c TxnClient, at timestamp.Timestamp, isolation txn.TxnIsolation,
) <-chan txnCreateResult {
	t.Helper()
	queued := make(chan struct{})
	result := make(chan txnCreateResult, 1)
	go func() {
		op, err := c.New(ctx, at, WithUserTxn(), WithTxnIsolation(isolation),
			WithWaitActiveHandle(func() { close(queued) }))
		result <- txnCreateResult{op: op, err: err}
	}()
	select {
	case <-queued:
	case early := <-result:
		t.Fatalf("New returned before waiting for a slot: %v", early.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return result
}

func TestCanceledMaxActiveWaitRemovesQueueEntry(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		holder, err := c.New(ctx, timestamp.Timestamp{PhysicalTime: 10}, WithUserTxn())
		require.NoError(t, err)
		defer holder.Rollback(ctx)

		at := timestamp.Timestamp{PhysicalTime: 20}
		waitCtx, stop := context.WithCancel(ctx)
		defer stop()
		result := queueUserTxn(t, waitCtx, c, at, txn.TxnIsolation_SI)
		require.NoError(t, holder.UpdateSnapshot(ctx, at.Next()))
		require.Equal(t, at.Next(), c.MinTimestamp())

		stop()
		select {
		case created := <-result:
			require.ErrorIs(t, created.err, context.Canceled)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.Empty(t, c.GetState().WaitActiveTxns)
		require.Equal(t, holder.SnapshotTS(), c.MinTimestamp())
	}, WithMaxActiveTxn(1), WithTimestampWaiter(immediateTimestampWaiter{}), WithEnableSacrificingFreshness())
}

func TestCanceledMaxActivePromotionReleasesOwnership(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			ctx := context.Background()
			active, err := tc.New(ctx, timestamp.Timestamp{}, WithUserTxn())
			require.NoError(t, err)

			client := tc.(*txnClient)
			activeShard := client.getActiveTxnShard(string(active.Txn().ID))
			var meta txn.TxnMeta
			for {
				meta = client.newTxnMeta()
				if client.getActiveTxnShard(string(meta.ID)) != activeShard {
					break
				}
			}

			waitEntered := make(chan struct{})
			waiting := newTxnOperator(
				client.sid,
				client.clock,
				client.sender,
				meta,
				client.getTxnOptions([]TxnOption{
					WithUserTxn(),
					WithWaitActiveHandle(func() { close(waitEntered) }),
				})...)
			waitCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			waitErrC := make(chan error, 1)
			go func() {
				_, err := client.doCreateTxn(waitCtx, waiting, timestamp.Timestamp{})
				waitErrC <- err
			}()

			select {
			case <-waitEntered:
			case <-time.After(time.Second):
				t.Fatal("queued transaction did not enter active wait")
			}

			// Stop promotion exactly after it claims/dequeues the waiter and before
			// addActiveTxn can publish ownership.
			waitingShard := client.getActiveTxnShard(string(meta.ID))
			waitingShard.Lock()
			shardLocked := true
			defer func() {
				if shardLocked {
					waitingShard.Unlock()
				}
			}()

			activeCloseErrC := make(chan error, 1)
			go func() { activeCloseErrC <- active.Rollback(ctx) }()
			require.Eventually(t, func() bool {
				waiting.reset.waiter.mu.Lock()
				defer waiting.reset.waiter.mu.Unlock()
				return waiting.reset.waiter.mu.state == activeTxnPromoting
			}, time.Second, time.Millisecond)

			cancel()
			require.Eventually(t, func() bool {
				waiting.reset.waiter.mu.Lock()
				defer waiting.reset.waiter.mu.Unlock()
				return waiting.reset.waiter.mu.state == activeTxnPromotionCanceled
			}, time.Second, time.Millisecond)
			select {
			case err := <-waitErrC:
				t.Fatalf("canceled creator returned before active publication: %v", err)
			default:
			}

			waitingShard.Unlock()
			shardLocked = false
			select {
			case err := <-activeCloseErrC:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("active rollback did not finish after promotion publication")
			}
			select {
			case err := <-waitErrC:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("canceled promotion did not finish after active publication")
			}

			require.Zero(t, client.atomic.activeTxnCount.Load())
			client.mu.RLock()
			require.Zero(t, client.mu.users)
			require.Empty(t, client.mu.waitActiveTxns)
			client.mu.RUnlock()
			_, exists := client.getActiveTxn(string(meta.ID))
			require.False(t, exists)

			// The canceled promotion must return its max-active capacity.
			next, err := tc.New(ctx, timestamp.Timestamp{}, WithUserTxn())
			require.NoError(t, err)
			require.NoError(t, next.Rollback(ctx))
		},
		WithMaxActiveTxn(1),
	)
}

func TestQueuedSnapshotFailureDuringPromotionReleasesOwnership(t *testing.T) {
	waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			ctx := context.Background()
			active, err := tc.New(
				ctx,
				timestamp.Timestamp{},
				WithUserTxn(),
				WithSkipPushClientReady())
			require.NoError(t, err)

			client := tc.(*txnClient)
			activeShard := client.getActiveTxnShard(string(active.Txn().ID))
			var meta txn.TxnMeta
			for {
				meta = client.newTxnMeta()
				if client.getActiveTxnShard(string(meta.ID)) != activeShard {
					break
				}
			}
			waiting := newTxnOperator(
				client.sid,
				client.clock,
				client.sender,
				meta,
				client.getTxnOptions([]TxnOption{WithUserTxn()})...)
			waitCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			waitErrC := make(chan error, 1)
			go func() {
				_, err := client.doCreateTxn(waitCtx, waiting, timestamp.Timestamp{})
				waitErrC <- err
			}()

			select {
			case <-waiter.entered:
			case <-time.After(time.Second):
				t.Fatal("queued transaction did not enter snapshot acquisition")
			}

			// Hold the target shard so the active owner can claim and dequeue the
			// transaction but cannot publish it yet.
			waitingShard := client.getActiveTxnShard(string(meta.ID))
			waitingShard.Lock()
			shardLocked := true
			defer func() {
				if shardLocked {
					waitingShard.Unlock()
				}
			}()

			activeCloseErrC := make(chan error, 1)
			go func() { activeCloseErrC <- active.Rollback(ctx) }()
			require.Eventually(t, func() bool {
				waiting.reset.waiter.mu.Lock()
				defer waiting.reset.waiter.mu.Unlock()
				return waiting.reset.waiter.mu.state == activeTxnPromoting
			}, time.Second, time.Millisecond)

			cancel()
			require.Eventually(t, func() bool {
				waiting.reset.waiter.mu.Lock()
				defer waiting.reset.waiter.mu.Unlock()
				return waiting.reset.waiter.mu.state == activeTxnPromotionCanceled
			}, time.Second, time.Millisecond)
			select {
			case err := <-waitErrC:
				t.Fatalf("snapshot failure returned before active publication: %v", err)
			default:
			}

			waitingShard.Unlock()
			shardLocked = false
			select {
			case err := <-activeCloseErrC:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("active rollback did not finish after snapshot-failure promotion")
			}
			select {
			case err := <-waitErrC:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("snapshot failure did not finish after active publication")
			}

			require.Zero(t, client.atomic.activeTxnCount.Load())
			client.mu.RLock()
			require.Zero(t, client.mu.users)
			require.Empty(t, client.mu.waitActiveTxns)
			client.mu.RUnlock()
			_, exists := client.getActiveTxn(string(meta.ID))
			require.False(t, exists)

			next, err := tc.New(
				ctx,
				timestamp.Timestamp{},
				WithUserTxn(),
				WithSkipPushClientReady())
			require.NoError(t, err)
			require.NoError(t, next.Rollback(ctx))
		},
		WithMaxActiveTxn(1),
		WithTimestampWaiter(waiter),
	)
}

func TestOpenTxnWithWaitPausedDisabled(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	c.mu.state = paused

	op := &txnOperator{}
	op.opts.options = op.opts.options.WithDisableWaitPaused()

	require.Error(t, c.openTxn(context.Background(), op))
}

func TestOpenTxnSkipReadyStillRejectsCanceledContext(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	c.mu.state = normal

	op := &txnOperator{}
	op.reset.txnID = []byte("canceled-skip-ready")
	WithSkipPushClientReady()(op)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, c.openTxn(ctx, op), context.Canceled)
	require.Zero(t, c.atomic.activeTxnCount.Load())
	c.mu.RLock()
	require.Zero(t, c.mu.users)
	require.Empty(t, c.mu.waitActiveTxns)
	c.mu.RUnlock()
}

func TestCloseTxnWithAbortAllCheck(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	c.mu.state = normal

	// Create and add a txn
	op := &txnOperator{}
	op.reset.txnID = []byte("test-txn")
	op.reset.createAt = time.Now()
	c.addActiveTxn(op)

	// Verify txn is in active map
	_, ok := c.getActiveTxn("test-txn")
	require.True(t, ok)

	// Close with ErrCannotCommitOnInvalidCN should mark all active txns aborted
	// The txn should still be in map when markAllActiveTxnAborted is called
	event := TxnEvent{
		Txn: txn.TxnMeta{ID: []byte("test-txn")},
		Err: moerr.NewCannotCommitOnInvalidCNNoCtx(),
	}
	_ = c.closeTxn(context.Background(), op, event, nil)

	// Verify txn is removed after close
	_, ok = c.getActiveTxn("test-txn")
	require.False(t, ok)
}

func TestNewWithUpdateSnapshotTimeout(t *testing.T) {
	rt := runtime.NewRuntime(metadata.ServiceType_CN, "",
		logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 {
			return 1
		}, 0)))
	runtime.SetupServiceBasedRuntime("", rt)
	c := NewTxnClient(
		"",
		newTestTxnSender(),
		WithEnableSacrificingFreshness(),
		WithTimestampWaiter(NewTimestampWaiter(rt.Logger())),
	)
	c.Resume()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, err := c.New(ctx, newTestTimestamp(10000))
	assert.Error(t, err)
	v := c.(*txnClient)
	v.mu.Lock()
	assert.Equal(t, 0, len(v.mu.waitActiveTxns))
	v.mu.Unlock()
}

func TestWaitAbortMarked(t *testing.T) {
	var fp *FootPrints
	assert.Equal(t, "", fp.String())
	c := make(chan struct{})
	tc := &txnClient{}
	tc.mu.waitMarkAllActiveAbortedC = c
	tc.mu.state = normal
	// Initialize sharded activeTxns
	for i := range tc.activeTxns {
		tc.activeTxns[i].txns = make(map[string]*txnOperator)
	}
	go func() {
		close(c)
	}()
	op := &txnOperator{}
	require.NoError(t, tc.openTxn(context.Background(), op))
}

func TestDirectAdmissionPublishedAfterAbortScanIsMarked(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	tc := NewTxnClient("", newTestTxnSender())
	defer func() { require.NoError(t, tc.Close()) }()
	tc.Resume()
	client := tc.(*txnClient)

	active, err := tc.New(context.Background(), timestamp.Timestamp{})
	require.NoError(t, err)
	client.Pause()

	waitCtx := &observedWaitContext{
		Context: context.Background(),
		waiting: make(chan struct{}),
	}
	resultC := make(chan txnCreateResult, 1)
	go func() {
		created, err := tc.New(waitCtx, timestamp.Timestamp{})
		resultC <- txnCreateResult{op: created, err: err}
	}()

	select {
	case <-waitCtx.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("direct admission did not pause before publication")
	}

	// Keep the abort worker inside its scan until its barrier is observable.
	// The paused transaction is older than the abort observation but is not in
	// the active map, so only the creator-side handshake can mark it.
	activeShard := client.getActiveTxnShard(string(active.Txn().ID))
	finishAbortScanWhileShardLocked(t, client, activeShard)

	client.Resume()
	var result txnCreateResult
	select {
	case result = <-resultC:
	case <-time.After(5 * time.Second):
		t.Fatal("direct admission did not finish after resume")
	}
	require.NoError(t, result.err)
	created := result.op
	op := created.(*txnOperator)
	require.True(t, txnMarkedAborted(op))

	require.NoError(t, active.Rollback(context.Background()))
	require.NoError(t, created.Rollback(context.Background()))
}

func TestQueuedAdmissionPublishedAfterAbortScanIsMarked(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			client := tc.(*txnClient)
			active, err := tc.New(
				context.Background(),
				timestamp.Timestamp{},
				WithUserTxn())
			require.NoError(t, err)

			waitEntered := make(chan struct{})
			resultC := make(chan txnCreateResult, 1)
			go func() {
				created, err := tc.New(
					context.Background(),
					timestamp.Timestamp{},
					WithUserTxn(),
					WithWaitActiveHandle(func() { close(waitEntered) }))
				resultC <- txnCreateResult{op: created, err: err}
			}()

			select {
			case <-waitEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("queued admission did not reach the active wait")
			}

			// Finish an abort scan while the queued transaction is unpublished.
			// Promotion after this point must retain the abort observation.
			activeShard := client.getActiveTxnShard(string(active.Txn().ID))
			finishAbortScanWhileShardLocked(t, client, activeShard)

			require.NoError(t, active.Rollback(context.Background()))
			var result txnCreateResult
			select {
			case result = <-resultC:
			case <-time.After(5 * time.Second):
				t.Fatal("queued admission did not finish after promotion")
			}
			require.NoError(t, result.err)
			created := result.op
			op := created.(*txnOperator)
			require.True(t, txnMarkedAborted(op))
			require.NoError(t, created.Rollback(context.Background()))
		},
		WithMaxActiveTxn(1))
}

func TestOpenTxnReturnsWhenPausedContextCanceled(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := NewTxnClient("", newTestTxnSender())
	defer func() { require.NoError(t, c.Close()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := c.New(ctx, timestamp.Timestamp{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestCloseUnblocksPausedNew(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := NewTxnClient("", newTestTxnSender())
	ctx := &observedWaitContext{
		Context: context.Background(),
		waiting: make(chan struct{}),
	}
	errC := make(chan error, 1)
	go func() {
		_, err := c.New(ctx, timestamp.Timestamp{})
		errC <- err
	}()

	select {
	case <-ctx.waiting:
	case <-time.After(time.Second):
		t.Fatal("paused New did not reach the wait")
	}
	require.NoError(t, c.Close())
	select {
	case err := <-errC:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
	case <-time.After(time.Second):
		t.Fatal("paused New did not return after client close")
	}
}

func TestCloseUnblocksAbortMarkingNew(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := NewTxnClient("", newTestTxnSender())
	c.Resume()
	client := c.(*txnClient)
	client.mu.Lock()
	client.mu.waitMarkAllActiveAbortedC = make(chan struct{})
	client.mu.Unlock()

	ctx := &observedWaitContext{
		Context: context.Background(),
		waiting: make(chan struct{}),
	}
	errC := make(chan error, 1)
	go func() {
		_, err := c.New(ctx, timestamp.Timestamp{})
		errC <- err
	}()

	select {
	case <-ctx.waiting:
	case <-time.After(time.Second):
		t.Fatal("New did not reach the abort-marking wait")
	}
	require.NoError(t, c.Close())
	select {
	case err := <-errC:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
	case <-time.After(time.Second):
		t.Fatal("abort-marking New did not return after client close")
	}
}

func TestClosedClientRejectsNewAndSnapshot(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := NewTxnClient("", newTestTxnSender())
	require.NoError(t, c.Close())

	_, err := c.New(context.Background(), timestamp.Timestamp{})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
	_, _, err = c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
}

func TestConcurrentCloseClosesSenderOnce(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	sender := &blockingCloseTxnSender{
		testTxnSender: newTestTxnSender(),
		closeStarted:  make(chan struct{}, 1),
		closeRelease:  make(chan struct{}),
		closeErr:      assert.AnError,
	}
	c := NewTxnClient("", sender)

	first := make(chan error, 1)
	second := make(chan error, 1)
	go func() { first <- c.Close() }()
	select {
	case <-sender.closeStarted:
	case <-time.After(time.Second):
		t.Fatal("first Close did not reach sender close")
	}
	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		second <- c.Close()
	}()
	<-secondStarted
	close(sender.closeRelease)
	require.ErrorIs(t, <-first, assert.AnError)
	require.ErrorIs(t, <-second, assert.AnError)
	require.Equal(t, 1, sender.calls())
}

func TestCloseIsIdempotentAndPauseResumeAfterCloseAreNoOps(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	release := make(chan struct{})
	close(release)
	sender := &blockingCloseTxnSender{
		testTxnSender: newTestTxnSender(),
		closeStarted:  make(chan struct{}, 1),
		closeRelease:  release,
		closeErr:      assert.AnError,
	}
	client := NewTxnClient("", sender).(*txnClient)

	require.ErrorIs(t, client.Close(), assert.AnError)
	require.ErrorIs(t, client.Close(), assert.AnError)
	require.Equal(t, 1, sender.calls())

	client.mu.RLock()
	state := client.mu.state
	client.mu.RUnlock()
	client.Pause()
	client.Resume()
	client.mu.RLock()
	require.Equal(t, state, client.mu.state)
	client.mu.RUnlock()
	require.True(t, client.isClosed())
}

func TestActiveTxnWaiterConcurrentComplete(t *testing.T) {
	w := newActiveTxnWaiter()
	start := make(chan struct{})
	done := make(chan struct{}, 2)
	for _, err := range []error{assert.AnError, context.Canceled} {
		go func() {
			<-start
			w.complete(err)
			done <- struct{}{}
		}()
	}
	close(start)
	<-done
	<-done

	err := w.wait(context.Background())
	require.True(t, errors.Is(err, assert.AnError) || errors.Is(err, context.Canceled))
	result, completed := w.result()
	require.True(t, completed)
	require.ErrorIs(t, result, err)
}

func TestWithCloseContextPropagatesClientClose(t *testing.T) {
	client := &txnClient{}
	client.closeCtx, client.closeCancel = context.WithCancel(context.Background())
	ctx, cancel := client.withCloseContext(context.Background())
	defer cancel()

	client.closeCancel()
	select {
	case <-ctx.Done():
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("derived context did not observe client close")
	}
}

func TestOpenTxnReturnsWhenAbortMarkingContextCanceled(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	c.mu.state = normal
	c.mu.waitMarkAllActiveAbortedC = make(chan struct{})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, c.openTxn(ctx, &txnOperator{}), context.DeadlineExceeded)
}

func TestMarkAllActiveTxnAbortedRetainsLatestObservation(t *testing.T) {
	c := &txnClient{abortC: make(chan struct{}, 1)}
	c.markAllActiveTxnAborted()
	latest := time.Now().Add(time.Hour)
	c.atomic.latestAbortAt.Store(&latest)
	c.markAllActiveTxnAborted()

	require.Len(t, c.abortC, 1)
	require.Equal(t, latest, *c.atomic.latestAbortAt.Load())
}

func BenchmarkTxnClientNewRollbackParallel(b *testing.B) {
	benchmarkTxnClientNewRollbackParallel(b, 1)
}

func BenchmarkTxnClientNewRollbackHighContention(b *testing.B) {
	benchmarkTxnClientNewRollbackParallel(b, 10)
}

func benchmarkTxnClientNewRollbackParallel(b *testing.B, parallelism int) {
	rt := runtime.NewRuntime(
		metadata.ServiceType_CN,
		"",
		logutil.GetPanicLoggerWithLevel(zapcore.ErrorLevel),
		runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)),
	)
	runtime.SetupServiceBasedRuntime("", rt)
	client := NewTxnClient(
		"",
		newTestTxnSender(),
		WithTimestampWaiter(immediateTimestampWaiter{}),
	)
	defer func() {
		if err := client.Close(); err != nil {
			b.Fatal(err)
		}
	}()
	client.Resume()

	ctx := context.Background()
	b.ReportAllocs()
	b.SetParallelism(parallelism)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			op, err := client.New(
				ctx,
				timestamp.Timestamp{},
				WithUserTxn(),
			)
			if err != nil {
				b.Fatal(err)
			}
			token := op.EnterRunSqlWithTokenAndSQL(nil, "select 1")
			op.ExitRunSqlWithToken(token)
			if err := op.Rollback(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.StopTimer()
}

func TestFreshSnapshotsRespectSessionMinimum(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx := t.Context()
		now, _ := c.(*txnClient).clock.Now()
		future := timestamp.Timestamp{PhysicalTime: now.PhysicalTime + int64(time.Hour), LogicalTime: 7}
		for _, minimum := range []timestamp.Timestamp{{}, future} {
			op, err := c.New(ctx, minimum)
			require.NoError(t, err)
			snapshot := op.SnapshotTS()
			require.NoError(t, op.Rollback(ctx))
			read, err := c.(ReadSnapshotClient).ReadSnapshot(ctx, minimum)
			require.NoError(t, err)
			for _, ts := range []timestamp.Timestamp{snapshot, read} {
				require.True(t, ts.Greater(now), "fresh read must include local time")
				require.True(t, ts.Greater(minimum), "read must include the remote commit")
			}
		}
	}, WithTimestampWaiter(immediateTimestampWaiter{}))
}

func TestReadSnapshotAndFixedReadOnlyView(t *testing.T) {
	tw := NewTimestampWaiter(runtime.DefaultRuntime().Logger())
	defer tw.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	latest := timestamp.Timestamp{PhysicalTime: 200}
	tw.NotifyLatestCommitTS(latest)
	_, err := tw.GetTimestamp(ctx, latest)
	require.NoError(t, err)
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		reader := c.(ReadSnapshotClient)
		snapshot, err := reader.ReadSnapshot(ctx, timestamp.Timestamp{PhysicalTime: 100})
		require.NoError(t, err)
		require.Equal(t, latest.Next(), snapshot)
		require.Empty(t, c.GetState().ActiveTxns, "a visibility read must not register an operator")

		fixed := timestamp.Timestamp{PhysicalTime: 101}
		op, err := c.New(ctx, timestamp.Timestamp{}, WithReadOnlySnapshot(fixed))
		require.NoError(t, err)
		require.Equal(t, fixed, op.SnapshotTS(), "a newer applied frontier must not relabel an older read")
		require.True(t, op.TxnOptions().ReadOnly())
		require.Equal(t, txn.TxnIsolation_SI, op.Txn().Isolation)
		require.NoError(t, op.UpdateSnapshot(ctx, latest.Next()))
		require.Equal(t, fixed, op.SnapshotTS())
		require.NoError(t, op.Rollback(ctx))
		require.Empty(t, c.GetState().ActiveTxns)

		op, err = c.New(ctx, timestamp.Timestamp{}, WithReadOnlySnapshot(fixed), WithUserTxn())
		require.Error(t, err)
		require.Nil(t, op)
		require.Empty(t, c.GetState().ActiveTxns, "rejected fixed-view admission must release client ownership")
	}, WithTimestampWaiter(tw), WithEnableSacrificingFreshness())
}

func TestReadSnapshotCloseCancelsVisibilityWait(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
			entered := make(chan struct{}, 1)
			var waiter TimestampWaiter = &blockingTimestampWaiter{entered: entered}
			if legacy {
				waiter = &legacyBlockingTimestampWaiter{entered: entered}
			}
			RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
				done := make(chan error, 1)
				go func() {
					_, err := c.(ReadSnapshotClient).ReadSnapshot(context.Background(), timestamp.Timestamp{})
					done <- err
				}()
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("read snapshot did not enter visibility wait")
				}
				require.NoError(t, c.Close())
				select {
				case err := <-done:
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
				case <-time.After(time.Second):
					t.Fatal("client close did not cancel the metadata reader")
				}
				require.Empty(t, c.GetState().ActiveTxns)
			}, WithTimestampWaiter(waiter), WithEnableSacrificingFreshness())
		})
	}
}

func TestMinTimestampSkipsUnassignedReaders(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	// Shards are scanned in order. Put an unassigned operator after both
	// admitted readers, so a zero timestamp cannot mask the minimum.
	for i, ts := range []int64{20, 10, 0} {
		op := &txnOperator{}
		op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: ts})
		c.activeTxns[i].txns["reader"] = op
	}
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 10}, c.MinTimestamp())
	for i := range 2 {
		delete(c.activeTxns[i].txns, "reader")
	}
	require.True(t, c.MinTimestamp().IsEmpty())
}

func TestMinTimestampDuringSnapshotUpdate(t *testing.T) {
	waiter := &selectedSuccessTimestampWaiter{
		entered: make(chan struct{}), notify: make(chan struct{}),
		selected: make(chan struct{}), release: make(chan struct{}),
	}
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		initial := timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 7}
		op, err := c.New(ctx, timestamp.Timestamp{}, WithSkipPushClientReady(), WithSnapshotTS(initial))
		require.NoError(t, err)
		release := sync.OnceFunc(func() { close(waiter.release) })
		defer release()
		next := initial.Next()
		updated := make(chan error, 1)
		go func() { updated <- op.UpdateSnapshot(ctx, next) }()
		waiter.NotifyLatestCommitTS(next)
		select {
		case <-waiter.selected:
		case <-ctx.Done():
			t.Fatal("snapshot update did not reach the waiter")
		}
		// The waiter holds the operator lock. Polling must return the old
		// snapshot until UpdateSnapshot installs the new one.
		minimum := make(chan timestamp.Timestamp, 1)
		go func() { minimum <- c.MinTimestamp() }()
		select {
		case ts := <-minimum:
			require.Equal(t, initial, ts)
		case <-ctx.Done():
			t.Fatal("GC waited for logtail application")
		}
		release()
		require.NoError(t, <-updated)
		require.Equal(t, next, c.MinTimestamp())
		require.NoError(t, op.Rollback(ctx))
		require.True(t, c.MinTimestamp().IsEmpty())
	}, WithTimestampWaiter(waiter))
}

func TestQueuedSnapshotFirstRead(t *testing.T) {
	for _, isolation := range []txn.TxnIsolation{txn.TxnIsolation_SI, txn.TxnIsolation_RC} {
		t.Run(isolation.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			waiter := NewTimestampWaiter(runtime.DefaultRuntime().Logger())
			defer waiter.Close()
			RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
				start := timestamp.Timestamp{PhysicalTime: 10}
				waiter.NotifyLatestCommitTS(start)
				holder, err := c.New(ctx, start, WithUserTxn(), WithTxnIsolation(txn.TxnIsolation_RC))
				require.NoError(t, err)
				releaseSlot := sync.OnceFunc(func() { require.NoError(t, holder.Rollback(ctx)) })
				defer releaseSlot()

				at := timestamp.Timestamp{PhysicalTime: 20}
				waiter.NotifyLatestCommitTS(at)
				result := queueUserTxn(t, ctx, c, at, isolation)

				// An RC statement releases the only older snapshot. GC may only
				// fence the checkpoint if no reader still needs it.
				latest := timestamp.Timestamp{PhysicalTime: 40}
				waiter.NotifyLatestCommitTS(latest)
				require.NoError(t, holder.UpdateSnapshot(ctx, latest))
				checkpoint := timestamp.Timestamp{PhysicalTime: 30}
				minimum := c.MinTimestamp()
				if minimum.IsEmpty() || minimum.Greater(checkpoint) {
					c.FenceRemoteSnapshots(checkpoint)
				}
				releaseSlot()
				var op TxnOperator
				select {
				case created := <-result:
					require.NoError(t, created.err)
					op = created.op
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				defer op.Rollback(ctx)
				require.Equal(t, at.Next(), op.SnapshotTS())
				require.Equal(t, at.Next(), c.MinTimestamp())

				// RC refreshes at statement start. SI retains its admission snapshot.
				want := at.Next()
				if isolation == txn.TxnIsolation_RC {
					require.NoError(t, op.UpdateSnapshot(ctx, timestamp.Timestamp{}))
					want = latest.Next()
				}
				snapshot, err := op.Snapshot()
				require.NoError(t, err)
				remote, release, err := c.NewWithSnapshot(ctx, snapshot)
				require.NoError(t, err)
				defer release()
				res, err := remote.Read(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
				require.NoError(t, err)
				defer res.Release()
				require.Len(t, res.Responses, 1)
				require.Equal(t, want, res.Responses[0].Txn.SnapshotTS)
				require.Equal(t, at.Next(), minimum)
			}, WithMaxActiveTxn(1), WithTimestampWaiter(waiter), WithEnableSacrificingFreshness())
		})
	}
}

func TestGCRemoteCutoffSerializesMirrorAdmission(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ts := timestamp.Timestamp{PhysicalTime: 10, LogicalTime: 1}
		snap := txn.CNTxnSnapshot{Txn: txn.TxnMeta{ID: []byte("remote"), SnapshotTS: ts}}
		// The caller must retain its pin even though the clock moves forward.
		_, done, err := c.NewWithSnapshot(t.Context(), snap)
		require.NoError(t, err)
		require.Equal(t, ts, c.FenceRemoteSnapshots(ts))
		require.Equal(t, ts, c.FenceRemoteSnapshots(ts.Prev()))
		require.Equal(t, ts, c.MinTimestamp())
		// A delayed fragment of the same transaction cannot open a table.
		_, release, err := c.NewWithSnapshot(t.Context(), snap)
		require.ErrorContains(t, err, "GC admission cutoff")
		require.Nil(t, release)
		require.Equal(t, ts, c.MinTimestamp())
		done()
		require.True(t, c.MinTimestamp().IsEmpty())
		snap.Txn.SnapshotTS = ts.Next()
		_, release, err = c.NewWithSnapshot(t.Context(), snap)
		require.NoError(t, err)
		require.Equal(t, ts.Next(), c.MinTimestamp())
		release()
		require.True(t, c.MinTimestamp().IsEmpty())
	}, WithTimestampWaiter(&snapshotTimestampWaiter{}))
}
