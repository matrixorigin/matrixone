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
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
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

func TestSyncLatestCommitTSContext(t *testing.T) {
	t.Run("cancellation preserves watermark", func(t *testing.T) {
		waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
		client := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(waiter)).(*txnClient)
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		ts := newTestTimestamp(42)
		go func() { done <- client.SyncLatestCommitTSContext(ctx, ts) }()
		<-waiter.entered
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Equal(t, ts, client.GetLatestCommitTS())
		require.Zero(t, client.GetSyncLatestCommitTSTimes())
	})

	t.Run("success is monotonic", func(t *testing.T) {
		client := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(immediateTimestampWaiter{})).(*txnClient)
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		high, low := newTestTimestamp(42), newTestTimestamp(7)
		require.NoError(t, client.SyncLatestCommitTSContext(context.Background(), high))
		require.NoError(t, client.SyncLatestCommitTSContext(context.Background(), low))
		require.Equal(t, high, client.GetLatestCommitTS())
		require.EqualValues(t, 2, client.GetSyncLatestCommitTSTimes())
	})
}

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

func TestGetLatestSnapshotPolicyAndOwnership(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	for _, freshness := range []bool{false, true} {
		for _, cnConsistency := range []bool{false, true} {
			for _, minimum := range []int64{50, 200} {
				waiter := &snapshotTimestampWaiter{}
				c := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(waiter)).(*txnClient)
				c.Resume()
				t.Cleanup(func() { _ = c.Close() })
				c.clock = clock.NewHLCClock(func() int64 { return 100 }, 0)
				c.enableSacrificingFreshness = !freshness
				c.enableCNBasedConsistency = cnConsistency
				c.atomic.latestCommitTS.Store(&timestamp.Timestamp{PhysicalTime: 150})
				want := minimum
				if freshness && want < 100 {
					want = 100
				} else if !freshness && cnConsistency && want < 150 {
					want = 150
				}
				got, err := c.GetLatestSnapshot(context.Background(), timestamp.Timestamp{PhysicalTime: minimum})
				require.NoError(t, err)
				require.Equal(t, timestamp.Timestamp{PhysicalTime: want}, waiter.got)
				require.Equal(t, waiter.got, got, "the waiter owns exclusive snapshot presentation")
				require.Zero(t, c.atomic.activeTxnCount.Load())
				require.Zero(t, c.mu.users)
				require.Zero(t, c.mu.waitActiveTxns.size)
				require.NoError(t, c.Close())
			}
		}
	}
	c := NewTxnClient("", newTestTxnSender())
	c.Resume()
	defer c.Close()
	got, err := c.GetLatestSnapshot(context.Background(), timestamp.Timestamp{PhysicalTime: 200})
	require.NoError(t, err)
	require.True(t, got.IsEmpty(), "without a timestamp waiter no visibility proof exists")
}

func TestGetLatestSnapshotAdmissionWaits(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	for _, scenario := range []struct{ phase, exit string }{
		{"pause", "resume"}, {"pause", "cancel"}, {"pause", "close"},
		{"limiter", "cancel"}, {"limiter", "close"},
	} {
		t.Run(scenario.phase+"/"+scenario.exit, func(t *testing.T) {
			c := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(immediateTimestampWaiter{})).(*txnClient)
			ctx, cancel := context.WithCancel(context.Background())
			observed := &observedWaitContext{Context: ctx, waiting: make(chan struct{})}
			waiting := observed.waiting
			if scenario.phase == "limiter" {
				c.Resume()
				limiter := &blockingTxnRateLimiter{entered: make(chan struct{}, 1)}
				c.limiter = limiter
				waiting = limiter.entered
			}
			t.Cleanup(func() { cancel(); _ = c.Close() })
			type result struct {
				snapshot timestamp.Timestamp
				err      error
			}
			completed := make(chan result, 1)
			go func() {
				snapshot, err := c.GetLatestSnapshot(observed, timestamp.Timestamp{})
				completed <- result{snapshot, err}
			}()
			select {
			case <-waiting:
			case <-time.After(time.Second):
				t.Fatal("snapshot did not enter admission wait")
			}
			switch scenario.exit {
			case "resume":
				c.Resume()
			case "cancel":
				cancel()
			case "close":
				require.NoError(t, c.Close())
			}
			select {
			case got := <-completed:
				switch scenario.exit {
				case "resume":
					require.NoError(t, got.err)
					require.False(t, got.snapshot.IsEmpty())
				case "cancel":
					require.ErrorIs(t, got.err, context.Canceled)
					require.True(t, got.snapshot.IsEmpty())
				case "close":
					require.True(t, moerr.IsMoErrCode(got.err, moerr.ErrClientClosed))
					require.True(t, got.snapshot.IsEmpty())
				}
			case <-time.After(time.Second):
				t.Fatal("snapshot remained blocked after admission ended")
			}
			require.Zero(t, c.atomic.activeTxnCount.Load())
		})
	}
}

func TestGetLatestSnapshotRejectsLateSuccess(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	for _, closeClient := range []bool{false, true} {
		waiter := &selectedSuccessTimestampWaiter{
			entered: make(chan struct{}), notify: make(chan struct{}),
			selected: make(chan struct{}), release: make(chan struct{}),
		}
		c := NewTxnClient("", newTestTxnSender(), WithTimestampWaiter(waiter))
		c.Resume()
		ctx, cancel := context.WithCancel(context.Background())
		release := sync.OnceFunc(func() { close(waiter.release) })
		t.Cleanup(func() { cancel(); release(); _ = c.Close() })
		result := make(chan error, 1)
		go func() {
			snapshot, err := c.GetLatestSnapshot(ctx, timestamp.Timestamp{PhysicalTime: 100})
			if !snapshot.IsEmpty() {
				result <- errors.New("published a snapshot after close/cancel")
				return
			}
			result <- err
		}()
		select {
		case <-waiter.entered:
		case <-time.After(time.Second):
			t.Fatal("snapshot did not enter timestamp wait")
		}
		waiter.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: 100})
		select {
		case <-waiter.selected:
		case <-time.After(time.Second):
			t.Fatal("waiter did not select success")
		}
		if closeClient {
			require.NoError(t, c.Close())
		} else {
			cancel()
		}
		release()
		select {
		case err := <-result:
			if closeClient {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed))
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
		case <-time.After(time.Second):
			t.Fatal("snapshot did not finish")
		}
		cancel()
		require.NoError(t, c.Close())
	}
}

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
			op, err := c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{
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
	op, err := c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{
		Txn: txn.TxnMeta{
			ID:         []byte("remote-txn"),
			SnapshotTS: timestamp.Timestamp{PhysicalTime: 100},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, op)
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
	op, err := c.NewWithSnapshot(ctx, txn.CNTxnSnapshot{
		Txn: txn.TxnMeta{
			ID:         []byte("remote-txn"),
			SnapshotTS: timestamp.Timestamp{PhysicalTime: 100},
		},
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, op)
	require.Equal(t, 1, waiter.called)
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
		op, err := c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{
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
	waitOp.reset.waiter = newActiveTxnWaiter()
	c.mu.waitActiveTxns.pushBack(waitOp)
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

func TestWaitActiveQueueClearsRemovedLinks(t *testing.T) {
	for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}, {1, 0, 2}} {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			c := &txnClient{}
			ops := []*txnOperator{{}, {}, {}}
			removed := make([]bool, len(ops))
			for _, op := range ops {
				op.reset.waiter = newActiveTxnWaiter()
				c.mu.waitActiveTxns.pushBack(op)
			}
			other := activeTxnQueue{}
			require.False(t, other.remove(ops[0]))
			require.False(t, c.mu.waitActiveTxns.remove(&txnOperator{}))
			for i, index := range order {
				op := ops[index]
				require.True(t, c.mu.waitActiveTxns.remove(op))
				require.False(t, c.mu.waitActiveTxns.remove(op))
				require.Nil(t, op.reset.waiter.queue)
				require.Nil(t, op.reset.waiter.prev)
				require.Nil(t, op.reset.waiter.next)
				require.Equal(t, len(ops)-i-1, c.mu.waitActiveTxns.size)
				removed[index] = true
				var expected []*txnOperator
				for j, candidate := range ops {
					if !removed[j] {
						expected = append(expected, candidate)
					}
				}
				remaining := c.mu.waitActiveTxns.appendTo(nil)
				require.Equal(t, expected, remaining, "deletion preserves survivor FIFO")
				require.Len(t, remaining, c.mu.waitActiveTxns.size)
				for j, kept := range remaining {
					require.Same(t, &c.mu.waitActiveTxns, kept.reset.waiter.queue)
					if j == 0 {
						require.Nil(t, kept.reset.waiter.prev)
					} else {
						require.Same(t, remaining[j-1], kept.reset.waiter.prev)
					}
					if j+1 == len(remaining) {
						require.Nil(t, kept.reset.waiter.next)
					} else {
						require.Same(t, remaining[j+1], kept.reset.waiter.next)
					}
				}
			}
			require.Nil(t, c.mu.waitActiveTxns.head)
			require.Nil(t, c.mu.waitActiveTxns.tail)
		})
	}
}

func TestWaitActiveQueueDrainKeepsWaiterGeneration(t *testing.T) {
	c := &txnClient{}
	op := &txnOperator{}
	old := newActiveTxnWaiter()
	op.reset.waiter = old
	c.mu.waitActiveTxns.pushBack(op)
	require.ErrorIs(t, old.abort(context.Canceled), context.Canceled)
	drained := c.mu.waitActiveTxns.drain()
	require.Equal(t, []*activeTxnWaiter{old}, drained)
	require.Nil(t, old.queue)
	require.Nil(t, old.prev)
	require.Nil(t, old.next)
	require.Zero(t, c.mu.waitActiveTxns.size)
	op.reset.waiter = newActiveTxnWaiter()
	c.mu.waitActiveTxns.pushBack(op)
	for _, w := range drained {
		w.complete(moerr.NewClientClosedNoCtx())
	}
	_, done := op.reset.waiter.result()
	require.False(t, done, "old shutdown notification must not complete a reused generation")
	require.True(t, c.mu.waitActiveTxns.remove(op))
}

func TestClaimWaitActiveOpsSkipsCanceledAndPreservesFIFO(t *testing.T) {
	client := &txnClient{}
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
	tailCanceled := newWaiting("tail-canceled")
	for _, op := range []*txnOperator{firstCanceled, secondCanceled, tailCanceled} {
		require.ErrorIs(t, op.reset.waiter.abort(context.Canceled), context.Canceled)
	}
	for _, op := range []*txnOperator{firstCanceled, first, secondCanceled, second, third, tailCanceled} {
		client.mu.waitActiveTxns.pushBack(op)
	}

	// Promotion must not inspect an untouched waiter, even when that waiter's
	// cancellation owner holds its mutex. Cleanup also joins on a fatal failure.
	third.reset.waiter.mu.Lock()
	completed := make(chan []*txnOperator, 1)
	joined := make(chan struct{})
	t.Cleanup(func() { third.reset.waiter.mu.Unlock(); <-joined })
	go func() {
		defer close(joined)
		client.mu.Lock()
		claimed := client.claimWaitActiveOpsLocked(2)
		client.mu.Unlock()
		completed <- claimed
	}()
	select {
	case claimed := <-completed:
		require.Equal(t, []*txnOperator{first, second}, claimed)
	case <-time.After(time.Second):
		t.Fatal("promotion inspected an untouched tail waiter")
	}
	require.Equal(t, []*txnOperator{third, tailCanceled}, client.mu.waitActiveTxns.appendTo(nil))
	for _, detached := range []*txnOperator{firstCanceled, first, secondCanceled, second} {
		require.Nil(t, detached.reset.waiter.queue)
		require.Nil(t, detached.reset.waiter.prev)
		require.Nil(t, detached.reset.waiter.next)
	}

	// Tail cancellation is removed by its existing ClosedEvent owner, without
	// requiring another available slot or a promoter to sweep the suffix.
	client.mu.Lock()
	defer client.mu.Unlock()
	for _, limit := range []int{0, -1} {
		require.Empty(t, client.claimWaitActiveOpsLocked(limit))
		require.Equal(t, []*txnOperator{third, tailCanceled}, client.mu.waitActiveTxns.appendTo(nil))
	}
	require.True(t, client.mu.waitActiveTxns.remove(tailCanceled))
	require.Equal(t, []*txnOperator{third}, client.mu.waitActiveTxns.appendTo(nil))
	require.Nil(t, tailCanceled.reset.waiter.queue)
	require.Nil(t, tailCanceled.reset.waiter.prev)
	require.Nil(t, tailCanceled.reset.waiter.next)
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
		id := append([]byte(nil), tc.Txn().ID...)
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
		require.False(t, tc.IsAbortedTxnCleanupComplete(id))

		_, err = client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))

		tc.ExitRunSqlWithToken(runningToken)
		select {
		case <-closedC:
		case <-time.After(time.Second):
			t.Fatal("deferred rollback did not close the transaction")
		}
		require.Eventually(t, func() bool {
			return tc.IsAbortedTxnCleanupComplete(id)
		}, time.Second, time.Millisecond)

		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, restarted.Rollback(ctx))
		require.False(t, tc.IsAbortedTxnCleanupComplete(id))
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
				require.False(t, tc.IsAbortedTxnCleanupComplete(tc.Txn().ID))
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
				require.False(t, tc.IsAbortedTxnCleanupComplete(oldTxnID))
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
						require.False(t, tc.IsAbortedTxnCleanupComplete(oldTxnID))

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
				require.False(t, tc.IsAbortedTxnCleanupComplete(tc.Txn().ID))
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
		op, err := c.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		result, err := op.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
		require.NoError(t, err)
		if result != nil {
			result.Release()
		}

		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
		require.NoError(t, err)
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

		waiter := &selectedSuccessTimestampWaiter{
			entered: make(chan struct{}), notify: make(chan struct{}),
			selected: make(chan struct{}), release: make(chan struct{}),
		}
		client.timestampWaiter = waiter
		close(waiter.notify)
		var release sync.Once
		defer release.Do(func() { close(waiter.release) })
		resultC := make(chan txnCreateResult, 1)
		go func() {
			restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{})
			resultC <- txnCreateResult{op: restarted, err: err}
		}()
		select {
		case <-waiter.selected:
		case <-ctx.Done():
			t.Fatal("restart did not enter snapshot admission")
		}
		_, lateCancel := context.WithCancel(context.Background())
		defer lateCancel()
		token, err := TryEnterRunSqlWithTokenAndSQL(op, lateCancel, "late old-generation sql")
		require.Zero(t, token)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
		require.True(t, moerr.IsMoErrCode(op.Commit(ctx), moerr.ErrTxnClosed))
		release.Do(func() { close(waiter.release) })
		var result txnCreateResult
		select {
		case result = <-resultC:
		case <-ctx.Done():
			t.Fatal("restart did not finish snapshot admission")
		}
		require.NoError(t, result.err)
		restarted := result.op

		_, sqlCancel := context.WithCancel(context.Background())
		token, err = TryEnterRunSqlWithTokenAndSQL(restarted, sqlCancel, "new-generation sql")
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

func TestAbortScanDoesNotCancelCommittedSQL(t *testing.T) {
	for _, method := range []string{"Commit", "WriteAndCommit"} {
		t.Run(method, func(t *testing.T) {
			RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client := tc.(*txnClient)
				op, err := client.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				sqlCtx, cancelSQL := context.WithCancelCause(ctx)
				defer cancelSQL(nil)
				token, err := TryEnterRunSqlWithTokenAndSQLCause(op, cancelSQL, "set autocommit=1")
				require.NoError(t, err)

				// The scan observes a live transaction, but delivers the fence
				// after commit and before the frontend releases its own token.
				cutoff := op.(*txnOperator).reset.admittedAt.Add(time.Nanosecond)
				collected := client.collectActiveTxnGenerationsBefore(cutoff)
				require.Len(t, collected, 1)
				commitCtx := WithRunSQLSkipToken(sqlCtx, token)
				if method == "Commit" {
					require.NoError(t, op.Commit(commitCtx))
				} else {
					result, err := op.WriteAndCommit(commitCtx, []txn.TxnRequest{newTNRequest(1, 1)})
					require.NoError(t, err)
					if result != nil {
						result.Release()
					}
				}

				marked, retry := collected[0].tryMarkAborted(moerr.NewCannotCommitOnInvalidCNNoCtx())
				require.False(t, retry)
				require.NoError(t, ExitRunSQLWithCause(op, token, false))
				require.NoError(t, context.Cause(sqlCtx))
				require.False(t, marked)
			})
		})
	}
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
			old.reset.admittedAt.Add(time.Nanosecond))
		require.Len(t, collected, 1)
		require.Same(t, old, collected[0].op)

		require.NoError(t, old.Rollback(ctx))
		restarted, err := client.RestartTxn(ctx, old, timestamp.Timestamp{})
		require.NoError(t, err)
		current := restarted.(*txnOperator)
		require.Same(t, old, current)

		marked, retry := collected[0].tryMarkAborted(nil)
		require.False(t, marked)
		require.False(t, retry)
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
		require.Zero(t, client.mu.waitActiveTxns.size)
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
			return client.mu.waitActiveTxns.size == 1
		}, time.Second, time.Millisecond)
		cancelRestart()
		require.ErrorIs(t, <-errC, context.Canceled)

		client.mu.RLock()
		require.Equal(t, 1, client.mu.users)
		require.Zero(t, client.mu.waitActiveTxns.size)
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

func TestRestartTxnCannotReopenRunSQLAfterConcurrentAbort(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	client := NewTxnClient("", newTestTxnSender()).(*txnClient)
	defer func() { require.NoError(t, client.Close()) }()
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

	reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
	require.True(t, operator.markAbortedIfGeneration(
		string(operator.reset.txnID), operator.reset.createAt, reason))

	err = client.completeRestartTxn(context.Background(), operator)
	require.ErrorIs(t, err, reason)
	require.Zero(t, client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	users := client.mu.users
	client.mu.RUnlock()
	require.Zero(t, users)
	operator.mu.RLock()
	closed := operator.mu.closed
	operator.mu.RUnlock()
	require.True(t, closed)

	_, err = operator.TryEnterRunSqlWithTokenAndSQLCause(nil, "select 1")
	require.ErrorIs(t, err, reason)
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
	require.Zero(t, client.mu.waitActiveTxns.size)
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
			assert.Equal(t, 0, v.mu.waitActiveTxns.size)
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
			require.Equal(t, 0, v.mu.waitActiveTxns.size)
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
				return client.mu.waitActiveTxns.size == 1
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
			require.Zero(t, client.mu.waitActiveTxns.size)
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
				return client.mu.waitActiveTxns.size == waiters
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
			require.Zero(t, client.mu.waitActiveTxns.size)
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
			client := tc.(*txnClient)
			require.Zero(t, client.atomic.activeTxnCount.Load())
			client.mu.RLock()
			defer client.mu.RUnlock()
			require.Zero(t, client.mu.users)
			require.Zero(t, client.mu.waitActiveTxns.size)
		},
		WithTimestampWaiter(waiter),
	)
}

func TestRequestCancelCleansAdmittedSnapshotWait(t *testing.T) {
	waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			errC := make(chan error, 1)
			go func() {
				_, err := tc.New(ctx, timestamp.Timestamp{}, WithUserTxn())
				errC <- err
			}()

			select {
			case <-waiter.entered:
			case <-time.After(time.Second):
				t.Fatal("admitted transaction did not enter snapshot wait")
			}
			cancel()

			select {
			case err := <-errC:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("admitted snapshot wait did not return after request cancellation")
			}

			client := tc.(*txnClient)
			require.Zero(t, client.atomic.activeTxnCount.Load())
			client.mu.RLock()
			defer client.mu.RUnlock()
			require.Zero(t, client.mu.users)
			require.Zero(t, client.mu.waitActiveTxns.size)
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
	tests := []struct {
		name      string
		newWaiter func() (TimestampWaiter, <-chan struct{})
	}{
		{
			name: "close-aware waiter",
			newWaiter: func() (TimestampWaiter, <-chan struct{}) {
				waiter := &blockingTimestampWaiter{entered: make(chan struct{}, 1)}
				return waiter, waiter.entered
			},
		},
		{
			name: "legacy waiter",
			newWaiter: func() (TimestampWaiter, <-chan struct{}) {
				waiter := &legacyBlockingTimestampWaiter{entered: make(chan struct{}, 1)}
				return waiter, waiter.entered
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			waiter, entered := tt.newWaiter()
			RunTxnTests(
				func(tc TxnClient, _ rpc.TxnSender) {
					client := tc.(*txnClient)
					errC := make(chan error, 1)
					go func() {
						_, err := client.WaitLogTailAppliedAt(context.Background(), timestamp.Timestamp{})
						errC <- err
					}()

					select {
					case <-entered:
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
		})
	}
}

func TestCanceledMaxActiveWaitRemovesQueueEntry(t *testing.T) {
	RunTxnTests(
		func(tc TxnClient, _ rpc.TxnSender) {
			_, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
			require.NoError(t, err)

			client := tc.(*txnClient)
			op := newTxnOperator(
				client.sid,
				client.logger,
				client.clock,
				client.sender,
				client.newTxnMeta(),
				client.getTxnOptions([]TxnOption{WithUserTxn()})...)
			waitCtx, cancel := context.WithCancel(context.Background())
			errC := make(chan error, 1)
			go func() {
				_, err := client.doCreateTxn(waitCtx, op, timestamp.Timestamp{})
				errC <- err
			}()

			require.Eventually(t, func() bool {
				client.mu.RLock()
				defer client.mu.RUnlock()
				return client.mu.waitActiveTxns.size == 1
			}, time.Second, time.Millisecond)
			cancel()

			select {
			case err = <-errC:
			case <-time.After(time.Second):
				t.Fatal("canceled max-active New did not return")
			}
			require.ErrorIs(t, err, context.Canceled)

			require.Eventually(t, func() bool {
				client.mu.RLock()
				defer client.mu.RUnlock()
				return client.mu.waitActiveTxns.size == 0
			}, time.Second, time.Millisecond)
		},
		WithMaxActiveTxn(1),
	)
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
				client.logger,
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
			require.Zero(t, client.mu.waitActiveTxns.size)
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
				client.logger,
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
			require.Zero(t, client.mu.waitActiveTxns.size)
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
	require.Zero(t, c.mu.waitActiveTxns.size)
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
	assert.Equal(t, 0, v.mu.waitActiveTxns.size)
	v.mu.Unlock()
}

func TestDetermineTxnSnapshotHonorsMinimum(t *testing.T) {
	tests := []struct {
		name                       string
		enableSacrificingFreshness bool
		minimum                    timestamp.Timestamp
		want                       timestamp.Timestamp
	}{
		{
			name:    "freshness mode preserves a later caller minimum",
			minimum: timestamp.Timestamp{PhysicalTime: 200, LogicalTime: 7},
			want:    timestamp.Timestamp{PhysicalTime: 200, LogicalTime: 7},
		},
		{
			name:    "freshness mode advances an older caller minimum",
			minimum: timestamp.Timestamp{PhysicalTime: 50},
			want:    timestamp.Timestamp{PhysicalTime: 100},
		},
		{
			name:                       "sacrificing freshness keeps caller minimum",
			enableSacrificingFreshness: true,
			minimum:                    timestamp.Timestamp{PhysicalTime: 50},
			want:                       timestamp.Timestamp{PhysicalTime: 50},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &txnClient{
				clock:                      clock.NewHLCClock(func() int64 { return 100 }, 0),
				enableSacrificingFreshness: tt.enableSacrificingFreshness,
			}
			require.Equal(t, tt.want, client.determineTxnSnapshot(tt.minimum))
		})
	}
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

type fixedTxnIDGenerator struct {
	id []byte
}

func (g fixedTxnIDGenerator) Generate() []byte {
	return append([]byte(nil), g.id...)
}

func TestDirectAdmissionPublishedAfterAbortScanIsMarked(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	targetID := []byte("direct-admission-race-txn")
	tc := NewTxnClient("", newTestTxnSender())
	defer func() { require.NoError(t, tc.Close()) }()
	tc.Resume()
	client := tc.(*txnClient)
	client.generator = fixedTxnIDGenerator{id: targetID}

	// Park the creator strictly between openReadyTxnLocked (which releases
	// client.mu and records the admission cutoff) and addActiveTxn (which
	// publishes op into its shard). Storing latestAbortObservation while the
	// shard is locked without waking the worker isolates the creator-side
	// markTxnAbortedIfObserved handshake.
	targetShard := client.getActiveTxnShard(string(targetID))
	targetShard.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			targetShard.Unlock()
		}
	}()

	resultC := make(chan txnCreateResult, 1)
	go func() {
		created, err := tc.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
		resultC <- txnCreateResult{op: created, err: err}
	}()

	require.Eventually(t, func() bool {
		client.mu.RLock()
		defer client.mu.RUnlock()
		return client.mu.users == 1
	}, 5*time.Second, time.Millisecond)

	reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
	client.mu.RLock()
	cutoff := client.mu.lastAdmittedAt.Add(time.Nanosecond)
	client.mu.RUnlock()
	client.atomic.latestAbortObservation.Store(&abortObservation{
		at:  cutoff,
		err: reason,
	})

	targetShard.Unlock()
	unlocked = true

	var result txnCreateResult
	select {
	case result = <-resultC:
	case <-time.After(5 * time.Second):
		t.Fatal("direct admission did not finish after shard unlock")
	}
	require.Error(t, result.err)
	var abortErr *moerr.Error
	require.ErrorAs(t, result.err, &abortErr)
	require.Equal(t, moerr.ErrCannotCommitOnInvalidCN, abortErr.ErrorCode())
	require.Nil(t, result.op)
	require.Zero(t, client.atomic.activeTxnCount.Load())
	client.mu.RLock()
	users := client.mu.users
	client.mu.RUnlock()
	require.Zero(t, users)
}

type admissionWaitContext struct {
	context.Context
	waits chan struct{}
}

func (c *admissionWaitContext) Done() <-chan struct{} {
	select {
	case c.waits <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestPausedAdmissionRechecksAbortBarrier(t *testing.T) {
	for _, entry := range []string{"New", "RestartTxn", "GetLatestSnapshot"} {
		t.Run(entry, func(t *testing.T) {
			RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				client := tc.(*txnClient)
				var reusable TxnOperator
				if entry == "RestartTxn" {
					var err error
					reusable, err = client.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					require.NoError(t, reusable.Rollback(ctx))
				}
				service := &blockingResumeLockService{entered: make(chan struct{}), release: make(chan struct{})}
				release := sync.OnceFunc(func() { close(service.release) })
				defer release()
				client.lockService = service
				client.Pause()
				waitCtx := &admissionWaitContext{Context: ctx, waits: make(chan struct{}, 1)}
				done := make(chan txnCreateResult, 1)
				go func() {
					var op TxnOperator
					var err error
					switch entry {
					case "New":
						op, err = client.New(waitCtx, timestamp.Timestamp{}, WithTxnMode(txn.TxnMode_Optimistic))
					case "RestartTxn":
						op, err = client.RestartTxn(waitCtx, reusable, timestamp.Timestamp{}, WithTxnMode(txn.TxnMode_Optimistic))
					case "GetLatestSnapshot":
						_, err = client.GetLatestSnapshot(waitCtx, timestamp.Timestamp{})
					}
					done <- txnCreateResult{op: op, err: err}
				}()
				select {
				case <-waitCtx.waits:
				case <-ctx.Done():
					t.Fatal("did not reach pause wait")
				}
				client.markAllActiveTxnAborted()
				select {
				case <-service.entered:
				case <-ctx.Done():
					t.Fatal("lock service did not enter Resume")
				}
				client.Resume()
				select {
				case <-waitCtx.waits:
				case <-done:
					t.Fatal("admission returned before lock service resumed")
				case <-ctx.Done():
					t.Fatal("did not wait on abort barrier")
				}
				release()
				select {
				case result := <-done:
					require.NoError(t, result.err)
					if entry != "GetLatestSnapshot" {
						require.NoError(t, result.op.Commit(ctx))
					}
				case <-ctx.Done():
					t.Fatal("admission remained blocked after Resume")
				}
			})
		})
	}
}

func TestIterTxnsOverviewAcrossRestartAdmission(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := tc.(*txnClient)
		op, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		// Retain the same snapshot as IterTxns after releasing the shard locks.
		ops := client.getAllTxnOperators()
		require.Len(t, ops, 1)
		require.NoError(t, op.Rollback(ctx))
		client.Pause()
		waitCtx := &observedWaitContext{Context: ctx, waiting: make(chan struct{})}
		done := make(chan txnCreateResult, 1)
		go func() {
			restarted, err := client.RestartTxn(waitCtx, op, timestamp.Timestamp{})
			done <- txnCreateResult{op: restarted, err: err}
		}()
		select {
		case <-waitCtx.waiting:
		case <-ctx.Done():
			t.Fatal("restart did not pause")
		}
		created := ops[0].GetOverview().CreateAt
		client.Resume()
		// This read is deliberately unordered with the admission transition.
		require.Equal(t, created, ops[0].GetOverview().CreateAt)
		select {
		case result := <-done:
			require.NoError(t, result.err)
			require.Equal(t, created, ops[0].GetOverview().CreateAt)
			require.NoError(t, result.op.Rollback(ctx))
		case <-ctx.Done():
			t.Fatal("restart remained blocked")
		}
	})
}

func TestPausedNewTxnSurvivesCompletedAbortScan(t *testing.T) {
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

	// Complete an abort wave while the new transaction is still paused before
	// admission. Once unpaused, it enters in the post-Resume epoch and must not
	// be killed by the earlier completed abort observation.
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
	require.NotNil(t, result.op)
	require.NoError(t, result.op.(*txnOperator).checkStatus(false))
	require.NoError(t, result.op.Rollback(context.Background()))
	require.NoError(t, active.Rollback(context.Background()))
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

func TestPausedAdmissionCancelAndRetry(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := NewTxnClient("", newTestTxnSender())
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	waitCtx := &observedWaitContext{Context: ctx, waiting: make(chan struct{})}
	result := make(chan txnCreateResult, 1)
	go func() {
		op, err := c.New(waitCtx, timestamp.Timestamp{})
		result <- txnCreateResult{op: op, err: err}
	}()
	select {
	case <-waitCtx.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("admission did not reach the paused wait")
	}
	cancel()
	select {
	case got := <-result:
		require.ErrorIs(t, got.err, context.Canceled)
		require.Nil(t, got.op)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled admission did not return")
	}
	c.Resume()
	op, err := c.New(context.Background(), timestamp.Timestamp{})
	require.NoError(t, err)
	require.NoError(t, op.Rollback(context.Background()))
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
	_, err = c.NewWithSnapshot(context.Background(), txn.CNTxnSnapshot{})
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
	c.atomic.latestAbortObservation.Store(&abortObservation{at: latest})
	c.markAllActiveTxnAborted()

	require.Len(t, c.abortC, 1)
	require.Equal(t, latest, c.atomic.latestAbortObservation.Load().at)
}

func TestAbortWorkerUsesObservationTimestampForActiveTxnCutoff(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		client := tc.(*txnClient)
		oldTxn, err := client.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		oldOp := oldTxn.(*txnOperator)
		defer func() { require.NoError(t, oldTxn.Rollback(context.Background())) }()

		observedAt := oldOp.reset.admittedAt.Add(time.Nanosecond)
		newTxn, err := client.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		defer func() { require.NoError(t, newTxn.Rollback(context.Background())) }()
		newOp := newTxn.(*txnOperator)
		require.True(t, oldOp.reset.admittedAt.Before(observedAt))
		require.True(t, newOp.reset.admittedAt.After(observedAt))

		// Hold the old transaction's shard so the worker cannot finish before
		// the test observes its barrier. This makes the worker execution, rather
		// than the shared observation pointer, the synchronization point.
		shard := client.getActiveTxnShard(string(oldOp.reset.txnID))
		shard.Lock()
		reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
		client.atomic.latestAbortObservation.Store(&abortObservation{
			at:  observedAt,
			err: reason,
		})
		client.markAllActiveTxnAborted(abortObservation{at: observedAt, err: reason})

		// The worker must consume the wakeup and reach its scan before the
		// cutoff assertions below. Merely reading latestAbortObservation can
		// succeed before the worker runs.
		workerStarted := assert.Eventually(t, func() bool {
			client.mu.RLock()
			defer client.mu.RUnlock()
			return client.mu.waitMarkAllActiveAbortedC != nil
		}, 5*time.Second, 10*time.Millisecond)
		shard.Unlock()
		require.True(t, workerStarted)
		workerFinished := assert.Eventually(t, func() bool {
			client.mu.RLock()
			defer client.mu.RUnlock()
			return client.mu.waitMarkAllActiveAbortedC == nil
		}, 5*time.Second, 10*time.Millisecond)
		require.True(t, workerFinished)

		require.True(t, txnMarkedAborted(oldOp))
		require.False(t, txnMarkedAborted(newOp))
	})
}

func TestMarkAbortedCancelsCauseAwareRunningSQL(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithCancelCause(context.Background())
		op, err := tc.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		operator := op.(*txnOperator)
		token, err := operator.TryEnterRunSqlWithTokenAndSQLCause(cancel, "blocked sql")
		require.NoError(t, err)
		reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
		require.True(t, operator.markAbortedIfGeneration(
			string(operator.reset.txnID), operator.reset.createAt, reason))
		select {
		case <-ctx.Done():
			require.ErrorIs(t, context.Cause(ctx), reason)
		case <-time.After(time.Second):
			t.Fatal("running SQL was not canceled with the invalid-CN cause")
		}
		operator.ExitRunSqlWithToken(token)
		_, err = operator.TryEnterRunSqlWithTokenAndSQLCause(nil, "after abort")
		require.ErrorIs(t, err, reason)
		require.ErrorIs(t, operator.checkStatus(false), reason)
		require.NoError(t, operator.Rollback(context.Background()))
	})
}

func TestLocallyAbortedClosedEventDoesNotStartSecondAbortWave(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	client := &txnClient{abortC: make(chan struct{}, 1)}
	client.adjust()
	client.mu.state = normal
	op := &txnOperator{}
	op.reset.txnID = []byte("txn2")
	op.reset.createAt = time.Now()
	op.mu.txn.ID = append([]byte(nil), op.reset.txnID...)
	client.addActiveTxn(op)

	err := moerr.NewCannotCommitOnInvalidCNNoCtx()
	require.NoError(t, client.closeTxn(context.Background(), op, TxnEvent{
		Txn:            txn.TxnMeta{ID: op.reset.txnID},
		Err:            err,
		LocallyAborted: true,
	}, nil))
	require.Empty(t, client.abortC)
	require.Nil(t, client.atomic.latestAbortObservation.Load())
}

func TestAbortedCommitShortCircuitsWorkspaceAndDoesNotRollbackTwice(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		op, err := tc.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		operator := op.(*txnOperator)
		workspace := &trackingWorkspace{}
		operator.AddWorkspace(workspace)
		reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
		require.True(t, operator.markAbortedIfGeneration(
			string(operator.reset.txnID), operator.reset.createAt, reason))
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = operator.WriteAndCommit(ctx, nil)
		require.ErrorIs(t, err, reason)
		require.Zero(t, workspace.commitCount)
		require.Equal(t, 1, workspace.rollbackCount)
		_, err = operator.WriteAndCommit(ctx, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
		require.Equal(t, 1, workspace.rollbackCount)
	})
}

func TestAbortedCommitPreservesSingleRollbackOwnerWithDeferredRollback(t *testing.T) {
	testSingleRollbackOwner(t, (*txnOperator).Commit, true, moerr.ErrCannotCommitOnInvalidCN)
}

func TestOrphanCommitYieldsToDeferredRollback(t *testing.T) {
	t.Run("Commit", func(t *testing.T) {
		testSingleRollbackOwner(t, (*txnOperator).Commit, true, moerr.ErrCannotCommitOrphan)
	})
	t.Run("WriteAndCommit", func(t *testing.T) {
		testSingleRollbackOwner(t, func(op *txnOperator, ctx context.Context) error {
			resp, err := op.WriteAndCommit(ctx, nil)
			if resp != nil {
				resp.Release()
			}
			return err
		}, true, moerr.ErrCannotCommitOrphan)
	})
}

func TestPublicRollbackPreservesSingleRollbackOwnerWithDeferredRollback(t *testing.T) {
	t.Run("deferred first", func(t *testing.T) {
		testSingleRollbackOwner(t, (*txnOperator).Rollback, true, moerr.ErrTxnClosed)
	})
	t.Run("public first", func(t *testing.T) {
		testSingleRollbackOwner(t, (*txnOperator).Rollback, false, 0)
	})
}

func testSingleRollbackOwner(t *testing.T, terminal func(*txnOperator, context.Context) error, deferredFirst bool, wantErr uint16) {
	t.Helper()
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		op, err := tc.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		operator := op.(*txnOperator)
		workspace := &blockingRollbackWorkspace{
			started: make(chan struct{}, 1),
			release: make(chan struct{}),
		}
		var releaseOnce sync.Once
		releaseRollback := func() {
			releaseOnce.Do(func() {
				close(workspace.release)
			})
		}
		defer releaseRollback()
		operator.AddWorkspace(workspace)

		_, sqlCancel := context.WithCancelCause(context.Background())
		defer sqlCancel(nil)
		token, err := operator.TryEnterRunSqlWithTokenAndSQLCause(sqlCancel, "select sleep(30)")
		require.NoError(t, err)

		// Wait until the public terminal call is blocked on the SQL token.
		result := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			result <- terminal(operator, ctx)
		}()
		require.Eventually(t, func() bool {
			return operator.terminalCall.Load() == uint32(txnTerminalCallActive) &&
				operator.reset.runSQLTracker.sealed.Load()
		}, time.Second, time.Millisecond)

		reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
		if wantErr == moerr.ErrCannotCommitOrphan {
			// Statement failures can request rollback without a local CN abort.
			reason = moerr.NewCannotCommitOrphanNoCtx()
		} else {
			require.True(t, operator.markAbortedIfGeneration(
				string(operator.reset.txnID), operator.reset.createAt, reason))
		}

		if deferredFirst {
			operator.RollbackAfterRunningSQL(reason)
			require.Equal(t, uint32(txnTerminalCallActive), operator.terminalCall.Load())
		}
		operator.ExitRunSqlWithToken(token)

		select {
		case <-workspace.started:
		case <-time.After(2 * time.Second):
			t.Fatal("rollback did not start")
		}
		if deferredFirst {
			// The public waiter must yield even before deferred cleanup closes the txn.
			select {
			case err := <-result:
				if wantErr == reason.ErrorCode() {
					require.ErrorIs(t, err, reason)
				} else {
					require.True(t, moerr.IsMoErrCode(err, wantErr))
				}
			case <-time.After(2 * time.Second):
				t.Fatal("public call did not yield to deferred rollback")
			}
		} else {
			// Public Rollback must own cleanup before it touches the workspace.
			operator.mu.RLock()
			action := operator.mu.terminalAction
			operator.mu.RUnlock()
			require.Equal(t, txnTerminalActionRollbackAfterRunningSQL, action)
			operator.RollbackAfterRunningSQL(reason)
			require.Equal(t, uint32(txnTerminalCallActive), operator.terminalCall.Load())
			releaseRollback()
			require.NoError(t, <-result)
		}

		client := tc.(*txnClient)
		if deferredFirst {
			_, err = client.RestartTxn(context.Background(), op, timestamp.Timestamp{})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed))
		}
		releaseRollback()
		require.Eventually(t, func() bool {
			operator.mu.RLock()
			defer operator.mu.RUnlock()
			return operator.mu.closed && operator.mu.terminalOutcome == txnTerminalOutcomeSucceeded
		}, 2*time.Second, time.Millisecond)
		require.Zero(t, workspace.commitCount)
		require.Equal(t, 1, workspace.rollbackCount)
		restarted, err := client.RestartTxn(context.Background(), op, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, restarted.Rollback(context.Background()))
	})
}

func TestReadOnlyTransactionIsExemptFromLocalAbort(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		op, err := tc.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		operator := op.(*txnOperator)
		operator.mu.Lock()
		operator.opts.options = operator.opts.options.WithReadOnly()
		operator.mu.Unlock()
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		token, err := operator.TryEnterRunSqlWithTokenAndSQLCause(cancel, "read only sql")
		require.NoError(t, err)
		require.False(t, operator.markAbortedIfGeneration(
			string(operator.reset.txnID), operator.reset.createAt,
			moerr.NewCannotCommitOnInvalidCNNoCtx()))
		select {
		case <-ctx.Done():
			t.Fatal("read-only SQL was canceled by an invalid-CN observation")
		default:
		}
		require.NoError(t, operator.checkStatus(false))
		operator.ExitRunSqlWithToken(token)
		require.NoError(t, operator.Rollback(context.Background()))
	})
}

type blockingResumeLockService struct {
	lockservice.LockService
	entered chan struct{}
	release chan struct{}
	err     error
}

func (s *blockingResumeLockService) Resume() error {
	close(s.entered)
	<-s.release
	return s.err
}

func (s *blockingResumeLockService) GetServiceID() string { return "test-service" }

func TestAbortScanRetriesBusyGeneration(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		other, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer other.Rollback(ctx)
		query, stop := context.WithCancelCause(ctx)
		defer stop(nil)
		token, err := TryEnterRunSqlWithTokenAndSQLCause(other, stop, "select sleep(30)")
		require.NoError(t, err)
		defer other.ExitRunSqlWithToken(token)

		busy := op.(*txnOperator)
		busy.mu.Lock()
		tc.(*txnClient).markAllActiveTxnAborted()
		<-query.Done()
		busy.mu.Unlock()
		require.True(t, moerr.IsMoErrCode(context.Cause(query), moerr.ErrCannotCommitOnInvalidCN))
		require.Eventually(t, func() bool {
			return moerr.IsMoErrCode(busy.abortErr(), moerr.ErrCannotCommitOnInvalidCN)
		}, time.Second, time.Millisecond)
	})
}

func TestAbortScanFencesPendingCommitBeforeResume(t *testing.T) {
	for _, method := range []string{"Commit", "WriteAndCommit"} {
		t.Run(method, func(t *testing.T) {
			runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
			lockservice.RunLockServicesForTest(zapcore.ErrorLevel, []string{"abort-origin", "abort-owner"}, time.Hour,
				func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
					origin := services[0]
					serviceID := origin.GetServiceID()
					bind := allocator.Get(services[1].GetServiceID(), 0, 1, 1, lock.Sharding_None)
					require.True(t, bind.Valid)
					binds := []lock.LockTable{bind}
					sender := newTestTxnSender()
					client := NewTxnClient("", sender, WithLockService(origin)).(*txnClient)
					defer client.Close()
					client.Resume()
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					pending, err := client.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					if method == "Commit" {
						resp, err := pending.Write(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
						require.NoError(t, err)
						if resp != nil {
							resp.Release()
						}
					}
					running, err := client.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer running.Rollback(ctx)
					query, stop := context.WithCancelCause(ctx)
					defer stop(nil)
					token, err := TryEnterRunSqlWithTokenAndSQLCause(running, stop, "select sleep(30)")
					require.NoError(t, err)
					defer running.ExitRunSqlWithToken(token)

					// Pause the first commit immediately before TN admission. Only admitted
					// writes enter the simulated store, using the real remote table binding.
					sent, release := make(chan struct{}), make(chan struct{})
					var visible [][]byte
					sender.setManual(func(result *rpc.SendResult, err error) (*rpc.SendResult, error) {
						last := result.Responses[len(result.Responses)-1]
						if last.Method != txn.TxnMethod_Commit {
							return result, err
						}
						select {
						case <-sent:
						default:
							close(sent)
							select {
							case <-release:
							case <-ctx.Done():
								return nil, ctx.Err()
							}
						}
						id := last.Txn.ID
						invalid, err := allocator.Valid(serviceID, id, binds)
						if err != nil {
							return nil, err
						}
						if len(invalid) > 0 {
							return nil, fmt.Errorf("unexpected invalid binding: %v", invalid)
						}
						defer allocator.FinishCommit(serviceID, id, binds)
						visible = append(visible, id)
						return result, nil
					})
					done := make(chan error, 1)
					releaseCommit := sync.OnceFunc(func() { close(release) })
					defer releaseCommit()
					go func() {
						if method == "Commit" {
							done <- pending.Commit(ctx)
							return
						}
						resp, err := pending.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
						if resp != nil {
							resp.Release()
						}
						done <- err
					}()
					select {
					case <-sent:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					allocator.AddInvalidService(serviceID)
					client.markAllActiveTxnAborted()
					select {
					case <-query.Done():
					case <-time.After(time.Second):
						t.Fatal("pending commit blocked SQL cancellation")
					}
					require.True(t, moerr.IsMoErrCode(context.Cause(query), moerr.ErrCannotCommitOnInvalidCN))
					assert.Never(t, func() bool { return !allocator.HasInvalidService(serviceID) }, 50*time.Millisecond, time.Millisecond)
					releaseCommit()
					require.True(t, moerr.IsMoErrCode(<-done, moerr.ErrCannotCommitOnInvalidCN))
					require.Eventually(t, func() bool { return !allocator.HasInvalidService(serviceID) }, time.Second, time.Millisecond)
					fresh, err := client.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					freshID := fresh.Txn().ID
					resp, err := fresh.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
					require.NoError(t, err)
					if resp != nil {
						resp.Release()
					}
					require.Equal(t, [][]byte{freshID}, visible)
				}, nil)
		})
	}
}

func TestFencedInternalCommitBeforeAdmission(t *testing.T) {
	for _, method := range []string{"Commit", "WriteAndCommit"} {
		t.Run(method, func(t *testing.T) {
			RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				op, err := tc.New(ctx, timestamp.Timestamp{}, WithTxnMode(txn.TxnMode_Pessimistic))
				require.NoError(t, err)
				operator := op.(*txnOperator)
				ws := &trackingWorkspace{}
				operator.AddWorkspace(ws)
				reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
				require.True(t, operator.markAbortedIfGeneration(string(operator.reset.txnID), operator.reset.createAt, reason))
				operator.reset.tryAcquireUnknownCommit = func() bool {
					t.Error("fenced commit attempted admission")
					return false
				}
				if method == "Commit" {
					err = op.Commit(ctx)
				} else {
					_, err = op.WriteAndCommit(ctx, nil)
				}
				require.ErrorIs(t, err, reason)
				require.Zero(t, ws.commitCount)
				require.Equal(t, 1, ws.rollbackCount)
			}, WithLockService(&unknownCommitResolverLockService{}))
		})
	}
}

func TestAbortAdmissionWaitsForResumeBeforeOpeningNewTxn(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		client := tc.(*txnClient)
		service := &blockingResumeLockService{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		client.lockService = service
		client.markAllActiveTxnAborted()
		select {
		case <-service.entered:
		case <-time.After(time.Second):
			t.Fatal("abort worker did not reach Resume")
		}

		createdC := make(chan txnCreateResult, 1)
		go func() {
			created, err := client.New(context.Background(), timestamp.Timestamp{})
			createdC <- txnCreateResult{op: created, err: err}
		}()
		select {
		case result := <-createdC:
			t.Fatalf("New bypassed the Resume barrier: %v", result.err)
		case <-time.After(50 * time.Millisecond):
		}
		close(service.release)
		select {
		case result := <-createdC:
			require.NoError(t, result.err)
			createdOp := result.op.(*txnOperator)
			createdOp.mu.Lock()
			createdOp.mu.txn.Mode = txn.TxnMode_Optimistic
			createdOp.mu.Unlock()
			require.NoError(t, result.op.Rollback(context.Background()))
		case <-time.After(time.Second):
			t.Fatal("New did not open after Resume returned")
		}
	})
}

func TestAbortAdmissionReleasesBarrierWhenResumeFails(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		client := tc.(*txnClient)
		active, err := client.New(context.Background(), timestamp.Timestamp{})
		require.NoError(t, err)
		activeOp := active.(*txnOperator)
		activeOp.mu.Lock()
		activeOp.mu.txn.Mode = txn.TxnMode_Optimistic
		activeOp.mu.Unlock()

		service := &blockingResumeLockService{
			entered: make(chan struct{}),
			release: make(chan struct{}),
			err:     moerr.NewBackendClosedNoCtx(),
		}
		client.lockService = service
		client.markAllActiveTxnAborted()
		select {
		case <-service.entered:
		case <-time.After(time.Second):
			t.Fatal("abort worker did not reach Resume")
		}

		createdC := make(chan txnCreateResult, 1)
		go func() {
			created, err := client.New(context.Background(), timestamp.Timestamp{})
			createdC <- txnCreateResult{op: created, err: err}
		}()
		close(service.release)
		select {
		case result := <-createdC:
			require.NoError(t, result.err)
			createdOp := result.op.(*txnOperator)
			createdOp.mu.Lock()
			createdOp.mu.txn.Mode = txn.TxnMode_Optimistic
			createdOp.mu.Unlock()
			require.NoError(t, result.op.Rollback(context.Background()))
		case <-time.After(time.Second):
			t.Fatal("New deadlocked after Resume returned an error")
		}

		require.True(t, moerr.IsMoErrCode(activeOp.checkStatus(false), moerr.ErrCannotCommitOnInvalidCN))
		require.NoError(t, active.Rollback(context.Background()))
	})
}

func TestNewAndRestartWaitingOnAbortBarrierSurviveConcurrentSecondObservation(t *testing.T) {
	for _, entry := range []string{"New", "RestartTxn"} {
		t.Run(entry, func(t *testing.T) {
			runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
			lockservice.RunLockServicesForTest(zapcore.ErrorLevel, []string{"obs2-origin", "obs2-owner"}, time.Hour,
				func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
					origin := services[0]
					serviceID := origin.GetServiceID()
					bind := allocator.Get(services[1].GetServiceID(), 0, 1, 1, lock.Sharding_None)
					require.True(t, bind.Valid)
					binds := []lock.LockTable{bind}
					sender := newTestTxnSender()
					client := NewTxnClient("", sender, WithLockService(origin)).(*txnClient)
					defer func() { require.NoError(t, client.Close()) }()
					client.Resume()
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()

					var reusable TxnOperator
					if entry == "RestartTxn" {
						var err error
						reusable, err = client.New(ctx, timestamp.Timestamp{})
						require.NoError(t, err)
						require.NoError(t, reusable.Rollback(ctx))
					}

					pending, err := client.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					resp, err := pending.Write(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
					require.NoError(t, err)
					if resp != nil {
						resp.Release()
					}

					sent, release := make(chan struct{}), make(chan struct{})
					var visible [][]byte
					sender.setManual(func(result *rpc.SendResult, err error) (*rpc.SendResult, error) {
						last := result.Responses[len(result.Responses)-1]
						if last.Method != txn.TxnMethod_Commit {
							return result, err
						}
						select {
						case <-sent:
						default:
							close(sent)
							select {
							case <-release:
							case <-ctx.Done():
								return nil, ctx.Err()
							}
						}
						id := last.Txn.ID
						invalid, err := allocator.Valid(serviceID, id, binds)
						if err != nil {
							return nil, err
						}
						if len(invalid) > 0 {
							return nil, fmt.Errorf("unexpected invalid binding: %v", invalid)
						}
						defer allocator.FinishCommit(serviceID, id, binds)
						visible = append(visible, id)
						return result, nil
					})

					pendingDone := make(chan error, 1)
					releasePending := sync.OnceFunc(func() { close(release) })
					defer releasePending()
					go func() {
						pendingDone <- pending.Commit(ctx)
					}()
					select {
					case <-sent:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}

					// Fence CN and trigger obs1 while pending still holds op.mu in Commit.
					// Round 1 installs waitMarkAllActiveAbortedC and stays blocked draining pending.
					allocator.AddInvalidService(serviceID)
					client.markAllActiveTxnAborted()
					require.Eventually(t, func() bool {
						client.mu.RLock()
						defer client.mu.RUnlock()
						return client.mu.waitMarkAllActiveAbortedC != nil
					}, time.Second, time.Millisecond)

					// Start New/RestartTxn while barrier1 is active so it blocks on the
					// barrier before pending emits obs2.
					waitCtx := &observedWaitContext{
						Context: ctx,
						waiting: make(chan struct{}),
					}
					createdC := make(chan txnCreateResult, 1)
					go func() {
						var (
							op  TxnOperator
							err error
						)
						if entry == "RestartTxn" {
							op, err = client.RestartTxn(waitCtx, reusable, timestamp.Timestamp{})
						} else {
							op, err = client.New(waitCtx, timestamp.Timestamp{})
						}
						createdC <- txnCreateResult{op: op, err: err}
					}()
					select {
					case <-waitCtx.waiting:
					case <-ctx.Done():
						t.Fatalf("%s did not reach the abort barrier", entry)
					}

					// Release pending so TN rejects it with ErrCannotCommitOnInvalidCN and
					// pending's closeTxn records obs2 after New/RestartTxn already started.
					releasePending()
					require.True(t, moerr.IsMoErrCode(<-pendingDone, moerr.ErrCannotCommitOnInvalidCN))

					var created txnCreateResult
					select {
					case created = <-createdC:
					case <-ctx.Done():
						t.Fatalf("%s did not return after Resume", entry)
					}
					require.NoError(t, created.err)
					require.NotNil(t, created.op)
					require.False(t, allocator.HasInvalidService(serviceID))
					require.NoError(t, created.op.(*txnOperator).checkStatus(false))

					freshID := created.op.Txn().ID
					commitResp, err := created.op.WriteAndCommit(ctx, []txn.TxnRequest{newTNRequest(1, 1)})
					require.NoError(t, err)
					if commitResp != nil {
						commitResp.Release()
					}
					require.Equal(t, [][]byte{freshID}, visible)
				}, nil)
		})
	}
}

func TestAbortObservationInstallsBarrierSynchronouslyBeforeWorkerRuns(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := tc.(*txnClient)

		active, err := client.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer func() { require.NoError(t, active.Rollback(ctx)) }()

		// Join the abort worker without closing the client. Only the producer
		// can install the barrier until this test drains the wakeup below.
		client.stopper.Stop()
		client.markAllActiveTxnAborted()
		client.mu.RLock()
		barrier := client.mu.waitMarkAllActiveAbortedC
		client.mu.RUnlock()
		require.NotNil(t, barrier, "markAllActiveTxnAborted must install the barrier synchronously")
		select {
		case <-barrier:
			t.Fatal("abort barrier closed before the worker ran")
		default:
		}

		waitCtx := &observedWaitContext{
			Context: ctx,
			waiting: make(chan struct{}),
		}
		createdC := make(chan txnCreateResult, 1)
		go func() {
			op, err := client.New(waitCtx, timestamp.Timestamp{})
			createdC <- txnCreateResult{op: op, err: err}
		}()
		select {
		case <-waitCtx.waiting:
		case <-ctx.Done():
			t.Fatal("New did not block on the synchronously installed abort barrier")
		}

		select {
		case <-client.abortC:
			client.drainAbortObservations(ctx)
		default:
			t.Fatal("missing abort worker wakeup")
		}

		var created txnCreateResult
		select {
		case created = <-createdC:
		case <-ctx.Done():
			t.Fatal("New did not unblock after abort scan completed")
		}
		require.NoError(t, created.err)
		require.NotNil(t, created.op)
		require.NoError(t, created.op.(*txnOperator).checkStatus(false))
		require.True(t, txnMarkedAborted(active.(*txnOperator)))
		require.NoError(t, created.op.Rollback(ctx))
	})
}

func TestQueuedWaitActiveTxnNotPromotedWhileAbortBarrierActive(t *testing.T) {
	RunTxnTests(func(tc TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := tc.(*txnClient)
		service := &blockingResumeLockService{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		releaseResume := sync.OnceFunc(func() { close(service.release) })
		defer releaseResume()
		client.lockService = service

		active, err := client.New(ctx, timestamp.Timestamp{}, WithUserTxn())
		require.NoError(t, err)
		activeOp := active.(*txnOperator)
		activeOp.mu.Lock()
		activeOp.mu.txn.Mode = txn.TxnMode_Optimistic
		activeOp.mu.Unlock()

		waitEntered := make(chan struct{})
		queuedC := make(chan txnCreateResult, 1)
		go func() {
			op, err := client.New(
				ctx,
				timestamp.Timestamp{},
				WithUserTxn(),
				WithWaitActiveHandle(func() { close(waitEntered) }),
			)
			queuedC <- txnCreateResult{op: op, err: err}
		}()
		select {
		case <-waitEntered:
		case <-ctx.Done():
			t.Fatal("queued transaction did not enter waitActiveTxns")
		}

		client.markAllActiveTxnAborted()
		select {
		case <-service.entered:
		case <-ctx.Done():
			t.Fatal("abort worker did not reach Resume")
		}

		// Rollback releases the user slot synchronously. While Resume is
		// blocked, the waiter must still be queued with no slot reserved.
		require.NoError(t, active.Rollback(ctx))
		client.mu.RLock()
		barrier := client.mu.waitMarkAllActiveAbortedC
		users := client.mu.users
		queued := client.mu.waitActiveTxns.size
		head := client.mu.waitActiveTxns.head
		client.mu.RUnlock()
		require.NotNil(t, barrier)
		require.Zero(t, users)
		require.Equal(t, 1, queued)
		require.NotNil(t, head)
		waiter := head.reset.waiter
		require.NotNil(t, waiter)
		waiter.mu.Lock()
		state := waiter.mu.state
		waiter.mu.Unlock()
		require.Equal(t, activeTxnQueued, state)

		releaseResume()
		var got txnCreateResult
		select {
		case got = <-queuedC:
		case <-ctx.Done():
			t.Fatal("queued txn was not promoted after Resume cleared the barrier")
		}
		require.NoError(t, got.err)
		require.NotNil(t, got.op)
		queuedOp := got.op.(*txnOperator)
		require.Same(t, head, queuedOp)
		queuedOp.mu.Lock()
		queuedOp.mu.txn.Mode = txn.TxnMode_Optimistic
		queuedOp.mu.Unlock()
		require.True(t, txnMarkedAborted(queuedOp))
		require.NoError(t, got.op.Rollback(ctx))
		client.mu.RLock()
		users = client.mu.users
		queued = client.mu.waitActiveTxns.size
		client.mu.RUnlock()
		require.Zero(t, users)
		require.Zero(t, queued)
	}, WithMaxActiveTxn(1))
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

// Canceled suffix creators retain their own cleanup even when a live FIFO head
// is promoted before their ClosedEvent callbacks acquire queue ownership.
func TestCanceledSuffixCleanupAfterPromotion(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := NewTxnClient("", newTestTxnSender(), WithMaxActiveTxn(1), WithTimestampWaiter(immediateTimestampWaiter{})).(*txnClient)
	c.Resume()
	const tails = 4
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	enteredClose := make(chan struct{}, tails)
	originalClose := c.defaultEventCallbacks.closed[1].Func
	c.defaultEventCallbacks.closed[1].Func = func(ctx context.Context, op TxnOperator, event TxnEvent, value any) error {
		if errors.Is(event.Err, context.Canceled) {
			enteredClose <- struct{}{}
			<-release
		}
		return originalClose(ctx, op, event, value)
	}
	var wg sync.WaitGroup
	cancels := make([]context.CancelFunc, 0, tails)
	t.Cleanup(func() {
		for _, cancel := range cancels {
			cancel()
		}
		unblock()
		_ = c.Close()
		wg.Wait()
	})
	active, err := c.New(context.Background(), timestamp.Timestamp{}, WithUserTxn())
	require.NoError(t, err)
	type result struct {
		op  TxnOperator
		err error
	}
	queue := func(ctx context.Context) <-chan result {
		ready := make(chan struct{})
		done := make(chan result, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			op, err := c.New(ctx, timestamp.Timestamp{}, WithUserTxn(), WithWaitActiveHandle(func() { close(ready) }))
			done <- result{op, err}
		}()
		select {
		case <-ready:
		case <-time.After(10 * time.Second):
			t.Fatal("New did not queue")
		}
		return done
	}
	head := queue(context.Background())
	results := make([]<-chan result, 0, tails)
	for range tails {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		results = append(results, queue(ctx))
	}
	for _, cancel := range cancels {
		cancel()
	}
	for range tails {
		select {
		case <-enteredClose:
		case <-time.After(10 * time.Second):
			t.Fatal("cancellation did not reach ClosedEvent owner")
		}
	}
	require.NoError(t, active.Rollback(context.Background()))
	var next TxnOperator
	select {
	case r := <-head:
		require.NoError(t, r.err)
		next = r.op
	case <-time.After(10 * time.Second):
		t.Fatal("live head not promoted")
	}
	c.mu.RLock()
	retained := c.mu.waitActiveTxns.size
	c.mu.RUnlock()
	t.Cleanup(func() { _ = next.Rollback(context.Background()) })
	require.Equal(t, tails, retained, "all canceled suffix owners survive the new prefix-only promotion")
	unblock()
	for _, done := range results {
		select {
		case r := <-done:
			require.ErrorIs(t, r.err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("creator did not finish cleanup")
		}
	}
	c.mu.RLock()
	retained = c.mu.waitActiveTxns.size
	c.mu.RUnlock()
	require.Zero(t, retained)
	require.NoError(t, next.Rollback(context.Background()))
	require.Zero(t, c.atomic.activeTxnCount.Load())
	c.mu.RLock()
	users := c.mu.users
	c.mu.RUnlock()
	require.Zero(t, users, "all user admission reservations were released")
}

func TestClosedClientRejectsMetadataBeforeRetiredRuntimeLookup(t *testing.T) {
	sid := t.Name()
	rt := runtime.NewRuntime(metadata.ServiceType_CN, sid, logutil.GetPanicLogger(),
		runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)))
	runtime.SetupServiceBasedRuntime(sid, rt)
	t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime(sid, rt) })
	c := NewTxnClient(sid, newTestTxnSender())
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	c.Resume()
	ctx := context.Background()
	op, err := c.New(ctx, timestamp.Timestamp{})
	require.NoError(t, err)
	require.NoError(t, op.Rollback(ctx))
	require.NoError(t, c.Close())
	require.True(t, runtime.CompareAndDeleteServiceBasedRuntime(sid, rt))
	for _, create := range []func() (TxnOperator, error){
		func() (TxnOperator, error) { return c.New(ctx, timestamp.Timestamp{}) },
		func() (TxnOperator, error) { return c.(*txnClient).RestartTxn(ctx, op, timestamp.Timestamp{}) },
	} {
		got, err := create()
		require.Nil(t, got)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), err)
	}
}

func TestNewUsesClientLoggerAfterRuntimeRetirement(t *testing.T) {
	for _, state := range []string{"retained", "retired", "replaced", "public-New"} {
		t.Run(state, func(t *testing.T) {
			sid := t.Name()
			rt := runtime.NewRuntime(metadata.ServiceType_CN, sid, logutil.GetPanicLogger(),
				runtime.WithClock(clock.NewHLCClock(func() int64 { return 1 }, 0)))
			runtime.SetupServiceBasedRuntime(sid, rt)
			t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime(sid, rt) })
			sender := newTestTxnSender()
			c := NewTxnClient(sid, sender).(*txnClient)
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			c.Resume()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var op *txnOperator
			var created TxnOperator
			var err error
			if state == "public-New" {
				entered := make(chan *txnOperator, 1)
				release := make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				result := make(chan txnCreateResult, 1)
				joined := false
				t.Cleanup(func() {
					unblock()
					if !joined {
						select {
						case <-result:
						case <-time.After(5 * time.Second):
							t.Error("New did not finish after releasing the option")
						}
					}
				})
				go func() {
					got, err := c.New(ctx, timestamp.Timestamp{}, func(op *txnOperator) {
						entered <- op
						<-release
					})
					result <- txnCreateResult{op: got, err: err}
				}()
				select {
				case op = <-entered:
				case <-ctx.Done():
					t.Fatal("New did not reach operator initialization")
				}
				// The option holds op.mu; Close must finish without waiting for it.
				closed := make(chan error, 1)
				go func() { closed <- c.Close() }()
				select {
				case err := <-closed:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("Close waited for an unadmitted operator")
				}
				require.True(t, runtime.CompareAndDeleteServiceBasedRuntime(sid, rt))
				unblock()
				select {
				case got := <-result:
					created, err, joined = got.op, got.err, true
				case <-ctx.Done():
					t.Fatal("New did not finish after retirement")
				}
			} else {
				// Exercise the exact post-metadata boundary without scheduler timing.
				meta, metaErr := c.snapshotTxnMeta()
				require.NoError(t, metaErr)
				require.NoError(t, c.Close())
				if state != "retained" {
					require.True(t, runtime.CompareAndDeleteServiceBasedRuntime(sid, rt))
				}
				if state == "replaced" {
					replacement := runtime.NewRuntime(metadata.ServiceType_CN, sid, logutil.GetPanicLogger())
					runtime.SetupServiceBasedRuntime(sid, replacement)
					t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime(sid, replacement) })
					require.Same(t, replacement, runtime.ServiceRuntime(sid))
					require.NotSame(t, c.logger, replacement.Logger())
				}
				op = newTxnOperator(sid, c.logger, c.clock, c.sender, meta, c.getTxnOptions(nil)...)
				created, err = c.doCreateTxn(ctx, op, timestamp.Timestamp{})
			}
			require.Same(t, c.logger, op.logger)
			require.Nil(t, created)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrClientClosed), err)
			op.mu.RLock()
			closed, status := op.mu.closed, op.mu.txn.Status
			op.mu.RUnlock()
			require.True(t, closed)
			require.Equal(t, txn.TxnStatus_Aborted, status)
			require.True(t, op.reset.runSQLTracker.sealed.Load())
			require.Equal(t, uint32(txnTerminalCallSealed), op.terminalCall.Load())
			users, active, waiting := txnAdmissionCounts(c)
			require.Zero(t, users)
			require.Zero(t, active)
			require.Zero(t, waiting)
			require.Empty(t, sender.getLastRequests())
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

func TestGCSnapshotsBoundedAndComplete(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	ts := func(n uint32) timestamp.Timestamp {
		return timestamp.Timestamp{PhysicalTime: 100, LogicalTime: n}
	}
	for i, snapshot := range []timestamp.Timestamp{ts(7), ts(6), ts(7), {}, ts(5), ts(2)} {
		op := &txnOperator{}
		op.SetSnapshotTS(snapshot)
		c.activeTxns[i].txns["reader"] = op
	}
	minimum, points, complete := c.GCSnapshots(ts(6), 3)
	require.True(t, complete)
	require.Equal(t, ts(2), minimum)
	require.ElementsMatch(t, []timestamp.Timestamp{ts(2), ts(5), ts(6)}, points)
	minimum, points, complete = c.GCSnapshots(ts(7), 4)
	require.True(t, complete)
	require.Len(t, points, 4)
	require.Equal(t, ts(2), minimum)
	// Overflow before the last shard. Its older minimum must still win.
	minimum, points, complete = c.GCSnapshots(ts(7), 1)
	require.False(t, complete)
	require.Nil(t, points)
	require.Equal(t, ts(2), minimum)
	minimum, points, complete = c.GCSnapshots(ts(1), 1)
	require.True(t, complete)
	require.Empty(t, points)
	require.Equal(t, ts(2), minimum)
}

func TestGCSnapshotsCoverQueuedReaderThroughPublication(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{maxActiveTxn: 1}
	c.adjust()
	ts := timestamp.Timestamp{PhysicalTime: 27}
	op := &txnOperator{}
	op.reset.txnID = []byte("queued")
	op.reset.waiter = newActiveTxnWaiter()
	op.SetSnapshotTS(ts)
	c.mu.waitActiveTxns.pushBack(op)
	check := func() {
		t.Helper()
		minimum, points, complete := c.GCSnapshots(ts, 1)
		require.True(t, complete)
		require.Equal(t, ts, minimum)
		require.Equal(t, []timestamp.Timestamp{ts}, points)
	}
	check()
	c.mu.Lock()
	ops := c.promoteWaitActiveTxnsLocked()
	c.mu.Unlock()
	require.Len(t, ops, 1)
	require.Zero(t, c.mu.waitActiveTxns.size)
	check() // The waiter has not yet been notified.
	c.activateWaitActiveTxns(ops)
	check()
	c.removeActiveTxn("queued")
	require.True(t, c.MinTimestamp().IsEmpty())
}

func TestGCSnapshotsKeepRCChildViewsUntilNextStatement(t *testing.T) {
	RunTxnTests(func(c TxnClient, _ rpc.TxnSender) {
		ctx := t.Context()
		client := c.(*txnClient)
		ts := func(n int64) timestamp.Timestamp { return timestamp.Timestamp{PhysicalTime: n} }
		op, err := c.New(ctx, timestamp.Timestamp{}, WithSkipPushClientReady(), WithSnapshotTS(ts(10)))
		require.NoError(t, err)
		tc := op.(*txnOperator)
		tc.BeginStatementCallbacks()
		// The child can still be reading at 10 after repeated lock conflicts.
		tc.SetSnapshotTS(ts(20))
		tc.SetSnapshotTS(ts(30))
		minimum, points, complete := client.GCSnapshots(ts(25), 10)
		require.True(t, complete)
		require.Equal(t, ts(10), minimum)
		require.ElementsMatch(t, []timestamp.Timestamp{ts(10), ts(20)}, points)
		require.Equal(t, ts(30), c.MinTimestamp())
		tc.BeginStatementCallbacks()
		minimum, points, complete = client.GCSnapshots(ts(25), 10)
		require.True(t, complete)
		require.Equal(t, ts(30), minimum)
		require.Empty(t, points)

		for n := 1; n <= maxPriorSnapshots+1; n++ {
			tc.SetSnapshotTS(ts(30 + int64(n)))
		}
		_, points, complete = client.GCSnapshots(ts(30+maxPriorSnapshots-1), 64)
		require.True(t, complete)
		require.Len(t, points, maxPriorSnapshots)
		minimum, points, complete = client.GCSnapshots(ts(30+maxPriorSnapshots), 64)
		require.False(t, complete)
		require.Equal(t, ts(30), minimum)
		require.Nil(t, points)
		require.NoError(t, op.Rollback(ctx))
		restarted, err := client.RestartTxn(ctx, op, timestamp.Timestamp{}, WithSkipPushClientReady(), WithSnapshotTS(ts(200)))
		require.NoError(t, err)
		minimum, points, complete = client.GCSnapshots(ts(100), 64)
		require.True(t, complete)
		require.Empty(t, points)
		require.Equal(t, ts(200), minimum)
		require.NoError(t, restarted.Rollback(ctx))
	})
}

func TestGCSnapshotsConcurrentStatementHandoff(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	c := &txnClient{}
	c.adjust()
	op := &txnOperator{}
	op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: 8})
	c.activeTxns[0].txns["reader"] = op
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := int64(9); i <= 1024; i++ {
			if i%8 == 1 {
				op.BeginStatementCallbacks()
			}
			op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: i})
		}
	}()
	defer func() { <-done }()
	end := timestamp.Timestamp{PhysicalTime: 1024}
	for range 128 {
		minimum, points, complete := c.GCSnapshots(end, 9)
		require.True(t, complete)
		require.NotEmpty(t, points)
		// Each statement inherits the last point from its predecessor,
		// then advances eight times.
		require.Zero(t, minimum.PhysicalTime%8)
		// All points in a report must belong to one statement, including
		// the immutable prefix read after releasing the snapshot lock.
		for _, point := range points {
			require.GreaterOrEqual(t, point.PhysicalTime, minimum.PhysicalTime)
			require.Less(t, point.PhysicalTime, minimum.PhysicalTime+int64(len(points)))
		}
	}
}
