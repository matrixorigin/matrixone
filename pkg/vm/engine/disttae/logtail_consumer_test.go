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

package disttae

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

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	log "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
)

type barrierTimestampWaiter struct {
	get func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error)
}

func bindMockUnsubscribeToClient(s *logTailSubscriber) {
	s.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
		return s.sendUnSubscribe(ctx, id)
	}
}

type observedDoneContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *observedDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestReconnectHandlerConcurrentUpdate(t *testing.T) {
	var c PushClient
	var calls atomic.Int64
	handler := func() { calls.Add(1) }
	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		<-start
		for range 1000 {
			c.SetReconnectHandler(handler)
			c.SetReconnectHandler(nil)
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		for range 1000 {
			c.notifyReconnect()
		}
	}()
	close(start)
	workers.Wait()
	c.SetReconnectHandler(handler)
	c.notifyReconnect()
	require.Positive(t, calls.Load())

	// A callback can change the handler; notification must not retain the lock.
	done := make(chan struct{})
	c.SetReconnectHandler(func() {
		c.SetReconnectHandler(nil)
		close(done)
	})
	go c.notifyReconnect()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconnect callback could not update its handler")
	}
}

func (w *barrierTimestampWaiter) GetTimestamp(
	ctx context.Context, ts timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	return w.get(ctx, ts)
}
func (*barrierTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (*barrierTimestampWaiter) Close()                                   {}
func (*barrierTimestampWaiter) LatestTS() timestamp.Timestamp            { return timestamp.Timestamp{} }

type delayedAdmissionWaiter struct {
	client.TimestampWaiter
	published timestamp.Timestamp
	pending   timestamp.Timestamp
}

func (w *delayedAdmissionWaiter) LatestTS() timestamp.Timestamp { return w.published }
func (w *delayedAdmissionWaiter) NotifyLatestCommitTS(ts timestamp.Timestamp) {
	w.pending = ts
}

func TestPushClient_LogtailAdmissionWatermark(t *testing.T) {
	waiter := &delayedAdmissionWaiter{published: timestamp.Timestamp{PhysicalTime: 99}}
	c := &PushClient{timestampWaiter: waiter}
	c.receivedLogTailTime.initLogTailTimestamp(waiter)
	require.Empty(t, c.latestLogtailAdmissionTime(), "startup has no usable watermark")
	c.receivedLogTailTime.ready.Store(true)

	applied := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 5}
	for i := range c.receivedLogTailTime.tList {
		c.receivedLogTailTime.updateTimestamp(i, applied, time.Now())
	}
	require.Equal(t, applied, c.LatestLogtailAppliedTime())
	require.Equal(t, applied, waiter.pending)
	require.Equal(t, waiter.published, c.latestLogtailAdmissionTime(), "apply cannot lead snapshot admission")

	waiter.published = waiter.pending
	require.Equal(t, applied, c.latestLogtailAdmissionTime())

	c.receivedLogTailTime.ready.Store(false)
	require.Empty(t, c.latestLogtailAdmissionTime())
	c.receivedLogTailTime.initLogTailTimestamp(waiter)
	c.receivedLogTailTime.ready.Store(true)
	require.Empty(t, c.latestLogtailAdmissionTime(), "the prior admission time cannot lead replay")
}

func TestPushClient_LatestLogtailAppliedTime(t *testing.T) {
	var c PushClient
	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	c.receivedLogTailTime.initLogTailTimestamp(tw)
	ts := timestamp.Timestamp{
		PhysicalTime: 100,
		LogicalTime:  200,
	}
	for i := range c.receivedLogTailTime.tList {
		c.receivedLogTailTime.updateTimestamp(i, ts, time.Now())
	}
	assert.Equal(t, ts, c.LatestLogtailAppliedTime())
}

func TestAcquireAppliedLogtailReadBarrier(t *testing.T) {
	frontier := timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 2}
	waiter := &barrierTimestampWaiter{get: func(
		_ context.Context, target timestamp.Timestamp,
	) (timestamp.Timestamp, error) {
		require.Equal(t, frontier, target)
		return target.Next(), nil
	}}

	got, err := acquireAppliedLogtailReadBarrier(
		t.Context(), waiter, func(context.Context) (timestamp.Timestamp, error) {
			return frontier, nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, frontier, got)
}

func TestAcquireAppliedLogtailReadBarrierFailsClosed(t *testing.T) {
	frontier := timestamp.Timestamp{PhysicalTime: 20}
	wantErr := moerr.NewInternalErrorNoCtx("barrier failed")

	t.Run("missing waiter", func(t *testing.T) {
		_, err := acquireAppliedLogtailReadBarrier(
			t.Context(), nil, func(context.Context) (timestamp.Timestamp, error) {
				t.Fatal("barrier must not run without an apply waiter")
				return timestamp.Timestamp{}, nil
			},
		)
		require.ErrorContains(t, err, "waiter is not initialized")
	})

	t.Run("barrier failure", func(t *testing.T) {
		waiter := &barrierTimestampWaiter{get: func(
			context.Context, timestamp.Timestamp,
		) (timestamp.Timestamp, error) {
			t.Fatal("apply wait must not run after barrier failure")
			return timestamp.Timestamp{}, nil
		}}
		_, err := acquireAppliedLogtailReadBarrier(
			t.Context(), waiter, func(context.Context) (timestamp.Timestamp, error) {
				return timestamp.Timestamp{}, wantErr
			},
		)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("apply waiter regresses", func(t *testing.T) {
		waiter := &barrierTimestampWaiter{get: func(
			context.Context, timestamp.Timestamp,
		) (timestamp.Timestamp, error) {
			return timestamp.Timestamp{PhysicalTime: 19}, nil
		}}
		_, err := acquireAppliedLogtailReadBarrier(
			t.Context(), waiter, func(context.Context) (timestamp.Timestamp, error) {
				return frontier, nil
			},
		)
		require.ErrorContains(t, err, "before read barrier")
	})
}

func TestPushClient_GetState(t *testing.T) {
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	c.receivedLogTailTime.initLogTailTimestamp(tw)
	ts := timestamp.Timestamp{
		PhysicalTime: 100,
		LogicalTime:  200,
	}
	for i := range c.receivedLogTailTime.tList {
		c.receivedLogTailTime.updateTimestamp(i, ts, time.Now())
	}
	c.subscribed.setTableSubscribed(1000, 2000)
	st := c.GetState()
	fmt.Println(st)
	assert.Equal(t, ts, st.LatestTS)
	assert.Equal(t, 1, len(st.SubTables))
	table, ok := st.SubTables[2000]
	assert.True(t, ok)
	assert.Equal(t, uint64(1000), table.DBID)
	assert.Equal(t, Subscribed, table.SubState)
}

// should ensure that subscribe and unsubscribe methods are effective.
func TestSubscribedTable(t *testing.T) {
	var subscribeRecord subscribedTable

	subscribeRecord.m = make(map[uint64]*subEntry)
	subscribeRecord.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}
	assert.Equal(t, 0, len(subscribeRecord.m))

	tbls := []struct {
		db uint64
		tb uint64
	}{
		{db: 0, tb: 1},
		{db: 0, tb: 2},
		{db: 0, tb: 3},
		{db: 0, tb: 4},
		{db: 0, tb: 1},
	}
	for _, tbl := range tbls {
		subscribeRecord.setTableSubscribed(tbl.db, tbl.tb)
		_ = subscribeRecord.eng.GetOrCreateLatestPart(context.Background(), 0, tbl.db, tbl.tb)
	}
	assert.Equal(t, 4, len(subscribeRecord.m))
	assert.Equal(t, true, subscribeRecord.isSubscribed(tbls[0].db, tbls[0].tb))
	for _, tbl := range tbls {
		subscribeRecord.setTableUnsubscribe(tbl.db, tbl.tb)
	}
	assert.Equal(t, 0, len(subscribeRecord.m))
}

func TestBlockInfoSlice(t *testing.T) {
	var data []byte
	s := string(data)
	cnt := len(s)
	assert.Equal(t, 0, cnt)

	data1 := data[:0]
	cnt = len(data1)
	assert.Equal(t, 0, cnt)

	blkSlice := objectio.BlockInfoSlice(data)
	assert.Equal(t, 0, len(blkSlice))
	cnt = blkSlice.Len()
	assert.Equal(t, 0, cnt)

	data = []byte{1, 2, 3, 4, 5, 6, 7, 8}
	data1 = data[:0]
	assert.Equal(t, 0, len(data1))

}

func TestDca(t *testing.T) {
	pClient := &PushClient{}
	var applied []int

	assert.True(t, pClient.dcaTryDelay(false, func() { applied = append(applied, -1) }))
	pClient.dcaReset()
	assert.Nil(t, pClient.dca.flist, "reset must release queued closures")
	assert.True(t, pClient.dcaTryDelay(true, func() { applied = append(applied, -2) }))
	assert.True(t, pClient.dcaTryDelay(false, func() { applied = append(applied, 1) }))
	assert.True(t, pClient.dcaTryDelay(false, func() { applied = append(applied, 2) }))
	pClient.dcaConfirmAndApply()
	assert.Nil(t, pClient.dca.flist, "confirmation must release applied closures")
	pClient.dcaConfirmAndApply()
	assert.Equal(t, []int{1, 2}, applied)
	assert.False(t, pClient.dcaTryDelay(false, func() {}))
}

type testHAKeeperClient struct {
	sync.RWMutex
	value log.ClusterDetails
}

func (c *testHAKeeperClient) addTN(state log.NodeState, serviceID, logtailAddr string) {
	c.Lock()
	defer c.Unlock()
	c.value.TNStores = append(c.value.TNStores, log.TNStore{
		UUID:                 serviceID,
		State:                state,
		LogtailServerAddress: logtailAddr,
	})
}

func (c *testHAKeeperClient) GetClusterDetails(ctx context.Context) (log.ClusterDetails, error) {
	c.Lock()
	defer c.Unlock()
	return c.value, nil
}

func TestGetLogTailServiceAddr(t *testing.T) {
	e := &Engine{}

	t.Run("ok1", func(t *testing.T) {
		clusterClient := &testHAKeeperClient{}
		moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
		t.Cleanup(moc.Close)
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		clusterClient.addTN(log.NormalState, "tn1", "a")
		moc.ForceRefresh(true)
		addr, err := e.getLogTailServiceAddr(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "a", addr)
	})

	t.Run("ok2", func(t *testing.T) {
		clusterClient := &testHAKeeperClient{}
		moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
		t.Cleanup(moc.Close)
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		go func() {
			time.Sleep(time.Millisecond * 50)
			clusterClient.addTN(log.NormalState, "tn1", "a")
			moc.ForceRefresh(true)
		}()
		addr, err := e.getLogTailServiceAddr(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "a", addr)
	})

	t.Run("fail, empty addr", func(t *testing.T) {
		orig := defaultGetLogTailAddrTimeoutDuration
		defaultGetLogTailAddrTimeoutDuration = time.Millisecond * 50
		defer func() {
			defaultGetLogTailAddrTimeoutDuration = orig
		}()
		clusterClient := &testHAKeeperClient{}
		moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
		t.Cleanup(moc.Close)
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		clusterClient.addTN(log.NormalState, "tn1", "")
		moc.ForceRefresh(true)
		assert.Panics(t, func() {
			e.getLogTailServiceAddr(context.Background())
		})
	})

	t.Run("fail, no tn", func(t *testing.T) {
		orig := defaultGetLogTailAddrTimeoutDuration
		defaultGetLogTailAddrTimeoutDuration = time.Millisecond * 50
		defer func() {
			defaultGetLogTailAddrTimeoutDuration = orig
		}()
		clusterClient := &testHAKeeperClient{}
		moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
		t.Cleanup(moc.Close)
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		assert.Panics(t, func() {
			e.getLogTailServiceAddr(context.Background())
		})
	})
}

func TestWaitServerReady(t *testing.T) {
	temp := os.TempDir()
	origServerTimeout := defaultServerTimeout
	origDialServerInterval := defaultDialServerInterval
	origDialServerTimeout := defaultDialServerTimeout
	defer func() {
		defaultDialServerInterval = origDialServerInterval
		defaultDialServerTimeout = origDialServerTimeout
		defaultServerTimeout = origServerTimeout
	}()

	t.Run("ok", func(t *testing.T) {
		remoteAddr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
		assert.NoError(t, os.RemoveAll(remoteAddr))
		l, err := net.Listen("unix", remoteAddr)
		assert.NoError(t, err)
		assert.NotNil(t, l)
		defer func() {
			assert.NoError(t, l.Close())
		}()
		waitServerReady(context.Background(), remoteAddr)
	})

	t.Run("retry", func(t *testing.T) {
		defaultDialServerInterval = time.Millisecond * 30
		remoteAddr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
		assert.NoError(t, os.RemoveAll(remoteAddr))
		c := make(chan struct{})
		go func() {
			time.Sleep(time.Millisecond * 100)
			l, err := net.Listen("unix", remoteAddr)
			assert.NoError(t, err)
			assert.NotNil(t, l)
			defer func() {
				assert.NoError(t, l.Close())
			}()
			<-c
		}()
		waitServerReady(context.Background(), remoteAddr)
		c <- struct{}{}
	})

	t.Run("fail", func(t *testing.T) {
		defaultDialServerInterval = time.Millisecond * 30
		defaultServerTimeout = time.Millisecond * 500
		remoteAddr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
		assert.NoError(t, os.RemoveAll(remoteAddr))
		assert.Panics(t, func() {
			waitServerReady(context.Background(), remoteAddr)
		})
	})
}

func TestPushClient_UnsubscribeTableSendErrorRetry(t *testing.T) {
	c := subscriptionDiagnosticsFixture(t)
	subscriber := c.subscriber
	ent := &subEntry{dbID: diagnosticDB, state: Subscribed}
	lastTs := time.Now().UnixNano()
	ent.lastTs.Store(lastTs)
	c.subscribed.m[diagnosticCold] = ent
	c.eng.GetOrCreateLatestPart(t.Context(), 0, diagnosticDB, diagnosticCold)

	sendErr := errors.New("injected manual unsubscribe send error")
	var unsubscribeSends atomic.Int32
	var subscribeSends atomic.Int32
	var reconnects atomic.Int32
	var sendWithoutLock atomic.Bool
	var sentIDs []api.TableID
	var sentStates []SubscribeState
	c.SetReconnectHandler(func() { reconnects.Add(1) })
	c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
		subscribeSends.Add(1)
		return nil
	}
	c.subscriber.sendUnSubscribe = func(_ context.Context, id api.TableID) error {
		if c.subscribed.rw.TryRLock() {
			sendWithoutLock.Store(true)
			c.subscribed.rw.RUnlock()
		}
		sentIDs = append(sentIDs, id)
		sentStates = append(sentStates, ent.state)
		if unsubscribeSends.Add(1) == 1 {
			return sendErr
		}
		return nil
	}

	// The entry's actual database ID, not the caller's stale ID, is sent. The
	// synchronous error is returned unchanged after restoring a retryable state.
	err := c.UnsubscribeTable(t.Context(), 0, diagnosticDB+1, diagnosticCold)
	require.Same(t, sendErr, err)
	require.Equal(t, int32(1), unsubscribeSends.Load())
	require.Equal(t, []api.TableID{{DbId: diagnosticDB, TbId: diagnosticCold}}, sentIDs)
	require.Equal(t, []SubscribeState{Unsubscribing}, sentStates)
	require.True(t, sendWithoutLock.Load())
	require.Same(t, ent, c.subscribed.m[diagnosticCold])
	require.Equal(t, Subscribed, ent.state)
	require.Equal(t, lastTs, ent.lastTs.Load())

	// A subsequent subscribe uses this client's existing subscription and does
	// not wait for an unsubscribe ack, reconnect, or send a duplicate request.
	require.NoError(t, c.TryToSubscribeTable(
		t.Context(), 0, diagnosticDB, diagnosticCold, "db", "cold"))
	require.Zero(t, subscribeSends.Load())
	require.Equal(t, int32(1), unsubscribeSends.Load())
	require.Same(t, subscriber, c.subscriber)
	require.Zero(t, reconnects.Load())
	require.Equal(t, Subscribed, ent.state)
	require.Equal(t, lastTs, ent.lastTs.Load())

	// Retrying sends once more. Success remains Unsubscribing until the ack.
	require.NoError(t, c.UnsubscribeTable(t.Context(), 0, diagnosticDB+1, diagnosticCold))
	require.Equal(t, int32(2), unsubscribeSends.Load())
	require.Equal(t, []api.TableID{
		{DbId: diagnosticDB, TbId: diagnosticCold},
		{DbId: diagnosticDB, TbId: diagnosticCold},
	}, sentIDs)
	require.Equal(t, []SubscribeState{Unsubscribing, Unsubscribing}, sentStates)
	require.True(t, sendWithoutLock.Load())
	require.Same(t, subscriber, c.subscriber)
	require.Zero(t, reconnects.Load())
	require.Same(t, ent, c.subscribed.m[diagnosticCold])
	require.Equal(t, Unsubscribing, ent.state)
	require.Equal(t, lastTs, ent.lastTs.Load())

	c.subscribed.setTableUnsubscribe(diagnosticDB, diagnosticCold)
	require.NotContains(t, c.subscribed.m, diagnosticCold)
	require.NoError(t, c.UnsubscribeTable(t.Context(), 0, diagnosticDB+1, diagnosticCold))
	require.Equal(t, int32(2), unsubscribeSends.Load())
	require.Zero(t, subscribeSends.Load())
	require.Zero(t, reconnects.Load())
}

func TestPushClient_DoGCUnusedTable(t *testing.T) {
	initFn := func(ctx context.Context, c *PushClient) {
		c.eng = &Engine{}
		c.eng.globalStats = newTestGlobalStats(ctx, c.eng, nil)
		c.subscriber = &logTailSubscriber{}
		c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
		c.subscriber.setReady()
		c.subscribed.m = make(map[uint64]*subEntry)
	}

	t.Run("unsubscribe - should not unsub", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var c PushClient
		initFn(ctx, &c)
		ent := &subEntry{dbID: catalog.MO_CATALOG_ID, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-time.Hour * 2).UnixNano())
		c.subscribed.m[2] = ent
		c.doGCUnusedTable(ctx)
		assert.Equal(t, 1, len(c.subscribed.m))
		_, ok := c.subscribed.m[2]
		assert.True(t, ok)
	})

	t.Run("unsubscribe - not subscribed state", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var c PushClient
		initFn(ctx, &c)
		ent := &subEntry{dbID: 1000, state: Subscribing}
		ent.lastTs.Store(time.Now().Add(-time.Hour * 2).UnixNano())
		c.subscribed.m[200] = ent
		c.doGCUnusedTable(ctx)
		assert.Equal(t, 1, len(c.subscribed.m))
		_, ok := c.subscribed.m[200]
		assert.True(t, ok)
	})

	t.Run("unsubscribe - ok", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var c PushClient
		initFn(ctx, &c)
		var tid uint64 = 200
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-time.Hour * 2).UnixNano())
		c.subscribed.m[tid] = ent
		ch := make(chan struct{})
		bindMockUnsubscribeToClient(c.subscriber)
		c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
			go func() {
				c.subscribed.rw.Lock()
				defer c.subscribed.rw.Unlock()
				delete(c.subscribed.m, id.TbId)
				ch <- struct{}{}
			}()
			return nil
		}
		c.doGCUnusedTable(ctx)
		<-ch
		assert.Equal(t, 0, len(c.subscribed.m))
	})

	t.Run("unsubscribe - fail", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var c PushClient
		initFn(ctx, &c)
		var tid uint64 = 200
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-time.Hour * 2).UnixNano())
		c.subscribed.m[tid] = ent
		ch := make(chan struct{})
		bindMockUnsubscribeToClient(c.subscriber)
		c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
			go func() {
				ch <- struct{}{}
			}()
			return io.EOF
		}
		c.doGCUnusedTable(ctx)
		<-ch
		assert.Equal(t, 1, len(c.subscribed.m))
		_, ok := c.subscribed.m[tid]
		assert.True(t, ok)
	})
}

func TestPushClient_PartitionStateGCTicker(t *testing.T) {
	orig := gcPartitionStateTicker
	gcPartitionStateTicker = time.Millisecond
	defer func() {
		gcPartitionStateTicker = orig
	}()

	startPStateGCTicker := func(t *testing.T, c *PushClient, ctx context.Context) <-chan struct{} {
		return startTickerForTest(t, func() {
			c.partitionStateGCTicker(ctx, nil)
		})
	}

	t.Run("subscriber nil", func(t *testing.T) {
		var c PushClient
		ctx, cancel := context.WithCancel(context.Background())
		done := startPStateGCTicker(t, &c, ctx)
		cancel()
		waitTickerStopped(t, done)
	})

	t.Run("context done", func(t *testing.T) {
		var c PushClient
		c.subscriber = &logTailSubscriber{}
		ctx, cancel := context.WithCancel(context.Background())

		done := startPStateGCTicker(t, &c, ctx)
		cancel()
		waitTickerStopped(t, done)
	})
}

func startTickerForTest(t *testing.T, run func()) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	started := make(chan struct{})
	go func() {
		close(started)
		defer close(done)
		run()
	}()
	<-started
	return done
}

func waitTickerStopped(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ticker goroutine did not stop")
	}
}

func TestPushClient_DoGCPartitionState(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var c PushClient
	c.eng = &Engine{
		partitions: map[[2]uint64]*logtailreplay.Partition{},
	}
	c.eng.catalog.Store(cache.NewCatalog())
	ps := logtailreplay.NewPartition("", nil, 0, 0, 300, nil)
	state := ps.Snapshot()
	assert.NotNil(t, state)

	m := mpool.MustNew("test")
	packer := types.NewPacker()
	defer packer.Close()
	rowBatch := &batch.Batch{
		Vecs: []*vector.Vector{
			testutil.MakeVarcharVector([]string{"a", "b", "c"}, nil, m),
		},
	}
	rowBatch.SetRowCount(3)
	ibat, iattrs, err := fillRandomRowidAndZeroTs(rowBatch, []string{"varchar_column"}, m)
	assert.NoError(t, err)
	state.HandleRowsInsert(ctx, ibat, iattrs, 0, packer, m)
	assert.Equal(t, 3, state.ApproxInMemRows())
	state.UpdateDuration(types.BuildTS(10, 10), types.MaxTs())
	c.eng.partitions[[2]uint64{200, 300}] = ps
	c.doGCPartitionState(ctx, c.eng)
	assert.Equal(t, 3, state.ApproxInMemRows())
}

func TestPushClient_LoadAndConsumeLatestCkp(t *testing.T) {
	ctx, cancel := context.WithTimeoutCause(
		context.Background(),
		5*time.Minute,
		moerr.NewInternalErrorNoCtx("ut tester"))
	defer cancel()
	sid := "s1"
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(sid, rt)

	clusterClient := &testHAKeeperClient{}
	moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
	runtime.ServiceRuntime(sid).SetGlobalVariables(
		runtime.ClusterService,
		moc,
	)

	lk := lockservice.NewLockService(lockservice.Config{
		ServiceID: sid,
	})
	defer lk.Close()
	rt.SetGlobalVariables(runtime.LockService, lk)

	catalog.SetupDefines(sid)

	// Create Engine and PushClient for testing
	mp, err := mpool.NewMPool(sid, 1024*1024, mpool.NoFixed)
	assert.NoError(t, err)
	sender, err := rpc.NewSender(rpc.Config{}, rt)
	require.NoError(t, err)
	cli := client.NewTxnClient(sid, sender)
	defer cli.Close()

	// Create Engine
	var e *Engine
	e = New(
		ctx,
		sid,
		mp,
		nil,
		cli,
		nil,
		nil,
		4,
		func(owner *Engine) { e = owner },
	)
	defer e.Close()

	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	c := &PushClient{
		eng:             e,
		serviceID:       sid,
		timestampWaiter: tw,
		subscriber:      &logTailSubscriber{},
		subscribed:      subscribedTable{m: make(map[uint64]*subEntry)},
	}
	c.receivedLogTailTime.initLogTailTimestamp(tw)

	// Test Case 1.1: Table is subscribed with SubRspReceived state, LazyLoadLatestCkp succeeds
	dbID1, tableID1 := uint64(1), uint64(1)
	c.SetSubscribeState(dbID1, tableID1, SubRspReceived)
	state, err := c.loadAndConsumeLatestCkp(ctx, 0, tableID1, "table1", dbID1, "db1")
	assert.NoError(t, err)
	assert.Equal(t, Subscribed, state)

	// Test Case 1.2: Table is subscribed with Subscribed state
	dbID12, tableID12 := uint64(12), uint64(12)
	c.SetSubscribeState(dbID12, tableID12, Subscribed)
	state, err = c.loadAndConsumeLatestCkp(ctx, 0, tableID12, "table12", dbID12, "db12")
	assert.NoError(t, err)
	assert.Equal(t, Subscribed, state)

	// Test Case 2.1: Table is not subscribed, subscriber is not ready
	dbID21, tableID21 := uint64(21), uint64(21)
	c.subscriber = &logTailSubscriber{} // not ready state
	state, err = c.loadAndConsumeLatestCkp(ctx, 0, tableID21, "table21", dbID21, "db21")
	assert.NoError(t, err)
	assert.Equal(t, Unsubscribed, state)

	// Test Case 2.2: Table is not subscribed, subscriber is ready and subscribeTable succeeds
	dbID22, tableID22 := uint64(22), uint64(22)
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	c.subscriber.sendSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}
	state, _, err = c.toSubIfUnsubscribedAttempt(ctx, 0, dbID22, tableID22)
	assert.NoError(t, err)
	assert.Equal(t, Subscribing, state)

	// Test Case 2.3: Table is not subscribed, subscriber is ready but subscribeTable fails
	dbID23, tableID23 := uint64(23), uint64(23)
	c.subscriber.sendSubscribe = func(ctx context.Context, id api.TableID) error {
		return moerr.NewInternalErrorNoCtx("mock subscribe error")
	}
	state, _, err = c.toSubIfUnsubscribedAttempt(ctx, 0, dbID23, tableID23)
	assert.Error(t, err)
	assert.Equal(t, Unsubscribed, state)

	// Test Case 3: Table exists but has other state (Unsubscribing)
	dbID3, tableID3 := uint64(3), uint64(3)
	c.SetSubscribeState(dbID3, tableID3, Unsubscribing)
	state, err = c.loadAndConsumeLatestCkp(ctx, 0, tableID3, "table3", dbID3, "db3")
	assert.NoError(t, err)
	assert.Equal(t, Unsubscribing, state)
}

func TestPushClientCloseJoinsOwnedWorkers(t *testing.T) {
	c := &PushClient{}
	ctx := c.start(context.Background())
	workerDone := make(chan struct{})
	c.runOwned(func() {
		<-ctx.Done()
		close(workerDone)
	})

	require.NoError(t, c.Close())
	select {
	case <-workerDone:
	default:
		t.Fatal("push client close returned before its worker observed cancellation")
	}
	require.NoError(t, c.Close())
}

func TestRoutineControllerCloseStopsBlockedSend(t *testing.T) {
	c := &PushClient{consumeErrC: make(chan error, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rc := c.createRoutineToConsumeLogTails(ctx, 0, 1, nil)
	rc.close()
	rc.wait()

	// The consumer owns the lifecycle of its signal channel. A late dispatch
	// must observe the completed owner instead of blocking on a full queue.
	rc.sendTableLogTail(logtail.TableLogtail{}, time.Now())
}

// TestRoutineControllerSendMethods verifies that routine controller send methods work correctly
func TestRoutineControllerSendMethods(t *testing.T) {
	t.Run("routineController initialization with pools", func(t *testing.T) {
		rc := &routineController{
			routineId:  1,
			closeChan:  make(chan bool, 1), // Buffered channel to avoid blocking
			signalChan: make(chan routineControlCmd, 5),
			cmdLogPool: sync.Pool{
				New: func() any {
					return &cmdToConsumeLog{}
				},
			},
			cmdTimePool: sync.Pool{
				New: func() any {
					return &cmdToUpdateTime{}
				},
			},
		}

		// Verify that existing pools are properly initialized
		assert.NotNil(t, rc.cmdLogPool.New)
		assert.NotNil(t, rc.cmdTimePool.New)

		// Ensure cleanup to avoid goroutine leaks
		defer func() {
			select {
			case rc.closeChan <- true:
			default:
			}
			// Drain signalChan to prevent blocking
			for len(rc.signalChan) > 0 {
				<-rc.signalChan
			}
		}()
	})

	t.Run("sendSubscribeResponse creates commands correctly", func(t *testing.T) {
		rc := &routineController{
			routineId:  1,
			closeChan:  make(chan bool, 1), // Buffered channel to avoid blocking
			signalChan: make(chan routineControlCmd, 5),
		}

		// Ensure cleanup
		defer func() {
			select {
			case rc.closeChan <- true:
			default:
			}
			// Drain signalChan to prevent blocking
			for len(rc.signalChan) > 0 {
				<-rc.signalChan
			}
		}()

		// Call sendSubscribeResponse multiple times
		ctx := context.Background()
		for i := 0; i < 3; i++ {
			rc.sendSubscribeResponse(ctx, &logtail.SubscribeResponse{}, time.Now())
		}

		// Verify that commands were added to the channel
		assert.Equal(t, 3, len(rc.signalChan))

		// Drain the channel and verify the commands
		for i := 0; i < 3; i++ {
			cmd := <-rc.signalChan
			assert.IsType(t, &cmdToConsumeSub{}, cmd)
		}
	})

	t.Run("sendUnSubscribeResponse creates commands correctly", func(t *testing.T) {
		rc := &routineController{
			routineId:  1,
			closeChan:  make(chan bool, 1), // Buffered channel to avoid blocking
			signalChan: make(chan routineControlCmd, 5),
		}

		// Ensure cleanup
		defer func() {
			select {
			case rc.closeChan <- true:
			default:
			}
			// Drain signalChan to prevent blocking
			for len(rc.signalChan) > 0 {
				<-rc.signalChan
			}
		}()

		peer := &service.LogtailClient{}
		// Call sendUnSubscribeResponse multiple times
		for i := 0; i < 3; i++ {
			rc.sendUnSubscribeResponse(&logtail.UnSubscribeResponse{}, time.Now(), peer)
		}

		// Verify that commands were added to the channel
		assert.Equal(t, 3, len(rc.signalChan))

		// Drain the channel and verify the commands
		for i := 0; i < 3; i++ {
			cmd := <-rc.signalChan
			assert.IsType(t, &cmdToConsumeUnSub{}, cmd)
			assert.Same(t, peer, cmd.(*cmdToConsumeUnSub).client)
		}
	})

	t.Run("sendTableLogTail creates commands correctly", func(t *testing.T) {
		rc := &routineController{
			routineId:  1,
			closeChan:  make(chan bool, 1), // Buffered channel to avoid blocking
			signalChan: make(chan routineControlCmd, 5),
			cmdLogPool: sync.Pool{
				New: func() any {
					return &cmdToConsumeLog{}
				},
			},
		}

		// Ensure cleanup
		defer func() {
			select {
			case rc.closeChan <- true:
			default:
			}
			// Drain signalChan to prevent blocking
			for len(rc.signalChan) > 0 {
				<-rc.signalChan
			}
		}()

		// Call sendTableLogTail multiple times
		for i := 0; i < 3; i++ {
			rc.sendTableLogTail(logtail.TableLogtail{}, time.Now())
		}

		// Verify that commands were added to the channel
		assert.Equal(t, 3, len(rc.signalChan))

		// Drain the channel and verify the commands
		for i := 0; i < 3; i++ {
			cmd := <-rc.signalChan
			assert.IsType(t, &cmdToConsumeLog{}, cmd)
		}
	})

	t.Run("updateTimeFromT creates commands correctly", func(t *testing.T) {
		rc := &routineController{
			routineId:  1,
			closeChan:  make(chan bool, 1), // Buffered channel to avoid blocking
			signalChan: make(chan routineControlCmd, 5),
			cmdTimePool: sync.Pool{
				New: func() any {
					return &cmdToUpdateTime{}
				},
			},
		}

		// Ensure cleanup
		defer func() {
			select {
			case rc.closeChan <- true:
			default:
			}
			// Drain signalChan to prevent blocking
			for len(rc.signalChan) > 0 {
				<-rc.signalChan
			}
		}()

		// Call updateTimeFromT multiple times
		for i := 0; i < 3; i++ {
			rc.updateTimeFromT(timestamp.Timestamp{
				PhysicalTime: 123456,
				LogicalTime:  1,
				NodeID:       1,
			}, time.Now())
		}

		// Verify that commands were added to the channel
		assert.Equal(t, 3, len(rc.signalChan))

		// Drain the channel and verify the commands
		for i := 0; i < 3; i++ {
			cmd := <-rc.signalChan
			assert.IsType(t, &cmdToUpdateTime{}, cmd)
		}
	})
}

func TestDispatchUpdateResponseCoalescesTimestampCommands(t *testing.T) {
	ctx := context.Background()
	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	defer tw.Close()

	e := &Engine{}
	e.pClient.receivedLogTailTime.initLogTailTimestamp(tw)

	recRoutines := newTestRoutineControllers(8)

	to := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	response := &logtail.UpdateResponse{
		To: &to,
		LogtailList: []logtail.TableLogtail{
			{Table: &api.TableID{DbId: 10, TbId: 101}},
			{Table: &api.TableID{DbId: 10, TbId: 105}},
			{Table: &api.TableID{DbId: 10, TbId: 102}},
		},
	}
	require.NoError(t, dispatchUpdateResponse(ctx, e, response, recRoutines, time.Now()))

	require.Equal(t, 2, len(recRoutines[1].signalChan))
	cmd := (<-recRoutines[1].signalChan).(*cmdToConsumeLog)
	assert.False(t, cmd.notifyApplied)
	cmd = (<-recRoutines[1].signalChan).(*cmdToConsumeLog)
	assert.True(t, cmd.notifyApplied)
	assert.Equal(t, to, cmd.applied)

	require.Equal(t, 1, len(recRoutines[2].signalChan))
	cmd = (<-recRoutines[2].signalChan).(*cmdToConsumeLog)
	assert.True(t, cmd.notifyApplied)
	assert.Equal(t, to, cmd.applied)

	require.Equal(t, 1, len(recRoutines[0].signalChan))
	_, ok := (<-recRoutines[0].signalChan).(*cmdToUpdateTime)
	assert.True(t, ok)
	require.Equal(t, 1, len(recRoutines[3].signalChan))
	_, ok = (<-recRoutines[3].signalChan).(*cmdToUpdateTime)
	assert.True(t, ok)
}

func TestDispatchUpdateResponseAdvancesTimestampAfterLastLogtail(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	defer tw.Close()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	packer := types.NewPacker()
	t.Cleanup(packer.Close)

	e := &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{tailC: make(chan statsLogtail, 8)},
		mp:          mp,
		packerPool: fileservice.NewPool(1,
			func() *types.Packer { return packer },
			func(p *types.Packer) { p.Reset() }, nil),
	}
	e.catalog.Store(cache.NewCatalog())
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			101: {dbID: 10, state: Subscribed},
			105: {dbID: 10, state: Subscribed},
			109: {dbID: 10, state: Subscribing},
		},
	}
	e.pClient.receivedLogTailTime.initLogTailTimestamp(tw)
	e.pClient.receivedLogTailTime.ready.Store(true)
	rowBatch := &batch.Batch{
		Vecs: []*vector.Vector{testutil.MakeVarcharVector([]string{"a"}, nil, mp)},
	}
	t.Cleanup(func() { rowBatch.Clean(mp) })
	rowBatch.SetRowCount(1)
	rows, rowAttrs, err := fillRandomRowidAndZeroTs(rowBatch, []string{"pk"}, mp)
	require.NoError(t, err)

	recRoutines := newTestRoutineControllers(8)
	to := timestamp.Timestamp{PhysicalTime: 200, LogicalTime: 1}
	response := &logtail.UpdateResponse{
		To: &to,
		LogtailList: []logtail.TableLogtail{
			{Table: &api.TableID{DbId: 10, TbId: 101, DbName: "db", TbName: "t1"},
				Commands: []api.Entry{{EntryType: api.Entry_Insert, TableId: 101, TableName: "t1", Attrs: rowAttrs, Bat: api.NewEncodedBatch(rows)}}},
			{Table: &api.TableID{DbId: 10, TbId: 105, DbName: "db", TbName: "t2"},
				Commands: []api.Entry{{EntryType: api.Entry_Insert, TableId: 105, TableName: "t2", Attrs: rowAttrs, Bat: api.NewEncodedBatch(rows)}}},
		},
	}
	require.NoError(t, dispatchUpdateResponse(ctx, e, response, recRoutines, time.Now()))
	assert.True(t, e.pClient.subscribed.hasPendingUpdate(10, 101))
	assert.True(t, e.pClient.subscribed.hasPendingUpdate(10, 105))
	// A subscription advances every consumer only after its preceding payloads.
	subscribedAt := timestamp.Timestamp{PhysicalTime: 300}
	require.NoError(t, dispatchSubscribeResponse(ctx, e, &logtail.SubscribeResponse{
		Logtail: logtail.TableLogtail{
			Ts: &subscribedAt, Table: &api.TableID{DbId: 10, TbId: 109, DbName: "db", TbName: "t3"},
		},
	}, recRoutines, time.Now()))
	for i, controller := range recRoutines {
		if i == 1 {
			continue
		}
		for len(controller.signalChan) > 0 {
			require.NoError(t, (<-controller.signalChan).action(ctx, e, controller))
		}
	}
	require.True(t, tw.LatestTS().IsEmpty(), "queued payloads must prevent early snapshot admission")

	cmd := (<-recRoutines[1].signalChan).(*cmdToConsumeLog)
	require.False(t, cmd.notifyApplied)
	require.NoError(t, cmd.action(ctx, e, recRoutines[1]))
	assert.False(t, e.pClient.subscribed.hasPendingUpdate(10, 101))
	assert.True(t, e.pClient.subscribed.hasPendingUpdate(10, 105))
	expectedApplied := types.TimestampToTS(to)
	applied := e.GetOrCreateLatestPart(ctx, 0, 10, 101).Snapshot().GetAppliedTo()
	assert.True(t, applied.EQ(&expectedApplied))
	assert.Equal(t, 1, e.GetOrCreateLatestPart(ctx, 0, 10, 101).Snapshot().ApproxInMemRows())
	assert.Equal(t, timestamp.Timestamp{}, e.pClient.receivedLogTailTime.tList[1].Load().(timestamp.Timestamp))

	cmd = (<-recRoutines[1].signalChan).(*cmdToConsumeLog)
	require.True(t, cmd.notifyApplied)
	require.NoError(t, cmd.action(ctx, e, recRoutines[1]))
	assert.False(t, e.pClient.subscribed.hasPendingUpdate(10, 105))
	applied = e.GetOrCreateLatestPart(ctx, 0, 10, 105).Snapshot().GetAppliedTo()
	assert.True(t, applied.EQ(&expectedApplied))
	assert.Equal(t, 1, e.GetOrCreateLatestPart(ctx, 0, 10, 105).Snapshot().ApproxInMemRows())
	assert.Equal(t, to, e.pClient.receivedLogTailTime.tList[1].Load().(timestamp.Timestamp))

	snapshot, err := tw.GetTimestamp(ctx, to)
	require.NoError(t, err)
	require.Equal(t, to.Next(), snapshot)
	e.pClient.validLogTailMustApplied(snapshot)
	require.NoError(t, (<-recRoutines[1].signalChan).action(ctx, e, recRoutines[1]))
	require.Equal(t, to, e.pClient.receivedLogTailTime.getTimestamp(), "subscription must precede its progress")
	require.NoError(t, (<-recRoutines[1].signalChan).action(ctx, e, recRoutines[1]))
	snapshot, err = tw.GetTimestamp(ctx, subscribedAt)
	require.NoError(t, err)
	require.Equal(t, subscribedAt.Next(), snapshot)
	e.pClient.validLogTailMustApplied(snapshot)
}

func TestCanServeTableSnapshotBlocksPendingUpdate(t *testing.T) {
	e := &Engine{}
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}

	ps := logtailreplay.NewPartitionState("test", false, 42, false)
	ps.UpdateDuration(types.TS{}, types.MaxTs())

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	pendingTo := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 0}

	assert.True(t, e.pClient.canServeTableSnapshot(10, 42, ps, snapshot))

	e.pClient.subscribed.setTablePendingUpdate(10, 42, pendingTo)
	assert.False(t, e.pClient.canServeTableSnapshot(10, 42, ps, snapshot))

	newerPending := timestamp.Timestamp{PhysicalTime: 101, LogicalTime: 0}
	e.pClient.subscribed.setTablePendingUpdate(10, 42, newerPending)
	e.pClient.subscribed.clearTablePendingUpdate(10, 42, pendingTo)
	assert.True(t, e.pClient.subscribed.hasPendingUpdate(10, 42))

	ps.UpdateAppliedTo(types.TimestampToTS(snapshot.Prev()))
	assert.True(t, e.pClient.canServeTableSnapshot(10, 42, ps, snapshot))
}

func TestWaitCanServeTableSnapshotWaitsForPendingUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	e := &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{tailC: make(chan statsLogtail, 8)},
	}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	pendingTo := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 0}
	e.pClient.subscribed.setTablePendingUpdate(10, 42, pendingTo)
	initial, pending := e.pClient.getSubscribedSnapshotAndPending(ctx, 0, 10, 42)

	go func() {
		time.Sleep(10 * time.Millisecond)
		state, done := part.MutateState()
		state.UpdateAppliedTo(types.TimestampToTS(snapshot.Prev()))
		done()
	}()

	ps, ok, err := e.pClient.waitCanServeTableSnapshot(
		ctx, 0, 10, 42, initial, pending, snapshot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, ps)
	expectedApplied := types.TimestampToTS(snapshot.Prev())
	applied := ps.GetAppliedTo()
	assert.True(t, applied.EQ(&expectedApplied))
}

func TestWaitCanServeTableSnapshotUsesInitialCaptureWithoutRetry(t *testing.T) {
	ctx := context.Background()
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()
	initial := part.Snapshot()

	// A later partition state makes an accidental first-iteration recapture
	// observable by pointer identity. No pending update means the initial
	// coupled capture is already sufficient to serve this snapshot.
	state, done = part.MutateState()
	state.UpdateAppliedTo(types.BuildTS(200, 0))
	done()
	recaptured := part.Snapshot()
	require.NotSame(t, initial, recaptured)

	ps, ok, err := e.pClient.waitCanServeTableSnapshot(
		ctx,
		0,
		10,
		42,
		initial,
		false,
		timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1},
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, initial, ps)
}

func TestToSubscribeTableReturnsCoupledPendingSnapshot(t *testing.T) {
	ctx := context.Background()
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()
	e.pClient.subscribed.setTablePendingUpdate(
		10, 42, timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 0},
	)

	pending := false
	ps, err := e.pClient.toSubscribeTable(ctx, 0, 42, "t", 10, "db", &pending)
	require.NoError(t, err)
	require.NotNil(t, ps)
	require.True(t, pending)
}

func TestToSubscribeTableReturnsInjectedFailure(t *testing.T) {
	ctx := context.Background()
	fault.Enable()
	t.Cleanup(func() { fault.Disable() })
	rmFault, err := objectio.InjectLogging(
		objectio.FJ_CNSubscribeTableFail, "db", "t", 0, true,
	)
	require.NoError(t, err)
	t.Cleanup(rmFault)

	_, err = (&PushClient{}).toSubscribeTable(ctx, 0, 42, "t", 10, "db")
	require.ErrorContains(t, err, "injected subscribe table err")
	accessTime := int64(1)
	_, err = (&PushClient{}).toSubscribeTableWithAccessTime(ctx, 0, 42, "t", 10, "db", &accessTime)
	require.ErrorContains(t, err, "injected subscribe table err")
	require.EqualValues(t, 1, accessTime, "failure precedes even idle bookkeeping")
}

func TestCatalogProofSubscriptionAccessTime(t *testing.T) {
	ctx := t.Context()
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{eng: e, m: map[uint64]*subEntry{
		42: {dbID: 10, state: Subscribed},
		44: {dbID: 10, state: Subscribed},
	}}
	e.pClient.subscriber = &logTailSubscriber{}
	e.pClient.subscribed.setTablePendingUpdate(10, 42, timestamp.Timestamp{PhysicalTime: 100})
	var accessTime int64
	for _, id := range []uint64{42, 44} {
		pending := false
		ps, err := e.pClient.toSubscribeTableWithAccessTime(ctx, 0, id, "t", 10, "db", &accessTime, &pending)
		require.NoError(t, err)
		require.NotNil(t, ps)
		require.Equal(t, id == 42, pending, "sharing idle time cannot share pending state")
		require.NotZero(t, accessTime)
		require.Equal(t, accessTime, e.pClient.subscribed.m[id].lastTs.Load())
	}
	require.Equal(t, e.pClient.subscribed.m[42].lastTs.Load(), e.pClient.subscribed.m[44].lastTs.Load(),
		"consecutive warm tables use the same idle sample")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := e.pClient.toSubscribeTableWithAccessTime(canceled, 0, 43, "cold", 10, "db", &accessTime)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, accessTime, "a cold/waiting access invalidates the earlier idle sample")
	e.pClient.subscribed.m[44].lastTs.Store(0)
	_, err = e.pClient.toSubscribeTableWithAccessTime(ctx, 0, 44, "t", 10, "db", &accessTime)
	require.NoError(t, err)
	require.NotZero(t, accessTime)
	require.Equal(t, accessTime, e.pClient.subscribed.m[44].lastTs.Load())
}

func TestWaitCanServeTableSnapshotRefreshesAfterPendingApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	e.pClient.subscribed.setTablePendingUpdate(10, 42, snapshot.Prev())
	stale := part.Snapshot()

	state, done = part.MutateState()
	state.UpdateAppliedTo(types.TimestampToTS(snapshot.Prev()))
	done()
	e.pClient.subscribed.clearTablePendingUpdate(10, 42, snapshot.Prev())

	ps, ok, err := e.pClient.waitCanServeTableSnapshot(ctx, 0, 10, 42, stale, true, snapshot)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, ps)
	expected := types.TimestampToTS(snapshot.Prev())
	applied := ps.GetAppliedTo()
	require.True(t, applied.GE(&expected),
		"the readiness proof must refresh a snapshot captured before pending apply")
	staleApplied := stale.GetAppliedTo()
	require.False(t, staleApplied.GE(&expected), "the setup must retain the pre-apply snapshot")
}

func TestGetSubscribedSnapshotAndPendingRejectsInvalidSubscription(t *testing.T) {
	ctx := context.Background()

	for _, test := range []struct {
		name  string
		entry *subEntry
	}{
		{
			name: "subscription reset",
		},
		{
			name:  "database changed",
			entry: &subEntry{dbID: 11, state: Subscribed},
		},
		{
			name:  "unsubscribing",
			entry: &subEntry{dbID: 10, state: Unsubscribing},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := &Engine{}
			e.pClient.eng = e
			e.pClient.subscribed = subscribedTable{
				eng: e,
				m:   map[uint64]*subEntry{},
			}
			if test.entry != nil {
				e.pClient.subscribed.m[42] = test.entry
			}

			ps, pending := e.pClient.getSubscribedSnapshotAndPending(ctx, 0, 10, 42)
			require.Nil(t, ps)
			require.False(t, pending)
		})
	}
}

func TestPKCheckSnapshotRejectsResetSubscriptionGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}
	e.pClient.receivedLogTailTime.ready.Store(true)

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()
	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	e.pClient.subscribed.setTablePendingUpdate(10, 42, snapshot.Prev())
	stale := part.Snapshot()

	// Reconnect resets the subscription generation before replacing partitions.
	e.pClient.subscribed.rw.Lock()
	e.pClient.subscribed.m = make(map[uint64]*subEntry)
	e.pClient.subscribed.rw.Unlock()

	ps, ok, subState, pending := e.pClient.getSubscribedSnapshotForPKCheck(ctx, 0, 10, 42)
	require.Nil(t, ps)
	require.False(t, ok, "a snapshot from a reset subscription generation is not ready")
	require.Equal(t, Unsubscribed, subState)
	require.False(t, pending)

	// The stale snapshot itself still covers the timestamp. The generation
	// check above is what prevents the PK path from treating it as current.
	canServe, _ := canServeTableSnapshotWithPending(stale, snapshot, false)
	require.True(t, canServe)
}

func TestPKCheckSnapshotRefreshesAfterPendingApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}
	e.pClient.receivedLogTailTime.ready.Store(true)

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()
	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	e.pClient.subscribed.setTablePendingUpdate(10, 42, snapshot.Prev())
	stale := part.Snapshot()

	state, done = part.MutateState()
	state.UpdateAppliedTo(types.TimestampToTS(snapshot.Prev()))
	done()
	e.pClient.subscribed.clearTablePendingUpdate(10, 42, snapshot.Prev())

	ps, ok, subState, pending := e.pClient.getSubscribedSnapshotForPKCheck(ctx, 0, 10, 42)
	require.True(t, ok)
	require.Equal(t, Subscribed, subState)
	require.False(t, pending)
	applied := ps.GetAppliedTo()
	expected := types.TimestampToTS(snapshot.Prev())
	require.True(t, applied.GE(&expected),
		"the readiness proof must return the state that observed the applied update")
	staleApplied := stale.GetAppliedTo()
	require.False(t, staleApplied.GE(&expected), "the setup must retain the pre-apply snapshot")
	require.Positive(t, e.pClient.subscribed.m[42].lastTs.Load(),
		"PK checks must keep write-only subscriptions active for GC")
}

func TestPKCheckSnapshotRejectsClosedPushClientAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{
		eng: e,
		m: map[uint64]*subEntry{
			42: {dbID: 10, state: Subscribed},
		},
	}
	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()

	ps, ok, subState, pending := e.pClient.getSubscribedSnapshotForPKCheck(ctx, 0, 10, 42)
	require.Nil(t, ps)
	require.False(t, ok)
	require.Equal(t, InvalidSubState, subState)
	require.False(t, pending)

	e.pClient.receivedLogTailTime.ready.Store(true)
	ps, ok, subState, pending = e.pClient.getSubscribedSnapshotForPKCheck(ctx, 0, 10, 42)
	require.NotNil(t, ps)
	require.True(t, ok)
	require.Equal(t, Subscribed, subState)
	require.False(t, pending)
}

type waitReadyObservedContext struct {
	context.Context
	checked chan struct{}
	once    sync.Once
}

func (c *waitReadyObservedContext) Err() error {
	err := c.Context.Err()
	if err == nil {
		c.once.Do(func() { close(c.checked) })
	}
	return err
}

func TestLogTailSubscriberWaitReadyReturnsOnContextCancel(t *testing.T) {
	subscriber := newLogTailSubscriber()
	base, cancel := context.WithCancel(context.Background())
	ctx := &waitReadyObservedContext{
		Context: base,
		checked: make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() {
		done <- subscriber.waitReady(ctx)
	}()

	select {
	case <-ctx.checked:
	case <-time.After(time.Second):
		t.Fatal("waitReady did not reach its wait loop")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		// Release the waiter so a failed assertion does not leak the goroutine.
		subscriber.setReady()
		t.Fatal("waitReady did not observe context cancellation")
	}
}

func TestLogTailSubscriberWaitReadyClientDoesNotExposeInitializingClient(t *testing.T) {
	subscriber := newLogTailSubscriber()
	subscriber.swapClient(&service.LogtailClient{})
	base, cancel := context.WithCancel(context.Background())
	ctx := &waitReadyObservedContext{
		Context: base,
		checked: make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() {
		_, err := subscriber.waitReadyClient(ctx)
		done <- err
	}()

	select {
	case <-ctx.checked:
	case <-time.After(time.Second):
		t.Fatal("waitReadyClient did not reach its wait loop")
	}
	select {
	case err := <-done:
		t.Fatalf("initializing client escaped before ready: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		subscriber.setReady()
		t.Fatal("waitReadyClient did not observe context cancellation")
	}
}

func newTestRoutineControllers(buffer int) []*routineController {
	recRoutines := make([]*routineController, consumerNumber)
	for i := range recRoutines {
		recRoutines[i] = &routineController{
			routineId:  i,
			signalChan: make(chan routineControlCmd, buffer),
			cmdLogPool: sync.Pool{
				New: func() any {
					return &cmdToConsumeLog{}
				},
			},
			cmdTimePool: sync.Pool{
				New: func() any {
					return &cmdToUpdateTime{}
				},
			},
		}
	}
	return recRoutines
}

// TestCommandActions verifies that command actions can be created and their basic functionality works
func TestCommandActions(t *testing.T) {
	t.Run("cmdToConsumeSub creation and basic properties", func(t *testing.T) {
		// Test that we can create a cmdToConsumeSub command
		log := &logtail.SubscribeResponse{
			Logtail: logtail.TableLogtail{
				// Set some basic properties for TableLogtail if needed
			},
		}
		receiveAt := time.Now()

		cmd := &cmdToConsumeSub{
			log:       log,
			receiveAt: receiveAt,
		}

		// Verify the command has the correct properties
		assert.Equal(t, log, cmd.log)
		assert.Equal(t, receiveAt, cmd.receiveAt)
	})

	t.Run("cmdToConsumeUnSub creation and basic properties", func(t *testing.T) {
		// Test that we can create a cmdToConsumeUnSub command
		log := &logtail.UnSubscribeResponse{
			Table: &api.TableID{
				DbId: 1,
				TbId: 2,
			},
		}
		receiveAt := time.Now()

		cmd := &cmdToConsumeUnSub{
			log:       log,
			receiveAt: receiveAt,
		}

		// Verify the command has the correct properties
		assert.Equal(t, log, cmd.log)
		assert.Equal(t, receiveAt, cmd.receiveAt)
	})

}

// =============================================================================
// Tests for subscribedTable with RWMutex and atomic timestamp (Solution E)
// =============================================================================

// TestSubEntry_AtomicTimestamp tests atomic timestamp operations
func TestSubEntry_AtomicTimestamp(t *testing.T) {
	t.Run("basic atomic operations", func(t *testing.T) {
		ent := &subEntry{
			dbID:  100,
			state: Subscribed,
		}
		now := time.Now().UnixNano()
		ent.lastTs.Store(now)

		assert.Equal(t, now, ent.lastTs.Load())
		assert.Equal(t, uint64(100), ent.dbID)
		assert.Equal(t, Subscribed, ent.state)
	})

	t.Run("concurrent atomic updates", func(t *testing.T) {
		ent := &subEntry{
			dbID:  100,
			state: Subscribed,
		}
		ent.lastTs.Store(time.Now().UnixNano())

		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					ent.lastTs.Store(time.Now().UnixNano())
					_ = ent.lastTs.Load()
				}
			}()
		}
		wg.Wait()
		// No race condition should occur
	})
}

// TestSubscribedTable_RWMutex tests RWMutex behavior
func TestSubscribedTable_RWMutex(t *testing.T) {
	t.Run("concurrent reads", func(t *testing.T) {
		s := &subscribedTable{
			m: make(map[uint64]*subEntry),
		}
		// Add some entries
		for i := uint64(0); i < 10; i++ {
			ent := &subEntry{dbID: i, state: Subscribed}
			ent.lastTs.Store(time.Now().UnixNano())
			s.m[i] = ent
		}

		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					s.rw.RLock()
					for _, ent := range s.m {
						_ = ent.state
						_ = ent.lastTs.Load()
					}
					s.rw.RUnlock()
				}
			}()
		}
		wg.Wait()
	})

	t.Run("read-write contention", func(t *testing.T) {
		s := &subscribedTable{
			m: make(map[uint64]*subEntry),
		}
		ent := &subEntry{dbID: 1, state: Subscribed}
		ent.lastTs.Store(time.Now().UnixNano())
		s.m[1] = ent

		var wg sync.WaitGroup
		var readCount atomic.Int32

		// Readers
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					s.rw.RLock()
					if e, ok := s.m[1]; ok {
						_ = e.state
						e.lastTs.Store(time.Now().UnixNano())
						readCount.Add(1)
					}
					s.rw.RUnlock()
				}
			}()
		}

		// Writer
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				s.rw.Lock()
				s.m[1].state = Subscribed
				s.rw.Unlock()
			}
		}()

		wg.Wait()
		// Verify readers ran
		assert.True(t, readCount.Load() > 0, "readers should have executed")
	})
}

// TestIsSubscribed_Concurrent tests concurrent isSubscribed calls
func TestIsSubscribed_Concurrent(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	// Setup subscribed table
	ent := &subEntry{dbID: 1, state: Subscribed}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_, ok, state := c.isSubscribed(ctx, 0, 1, 100)
				assert.True(t, ok)
				assert.Equal(t, Subscribed, state)
			}
		}()
	}
	wg.Wait()
}

// TestIsSubscribed_StateChangeAfterPartitionCreate tests that isSubscribed correctly
// handles concurrent state changes and maintains consistency
func TestIsSubscribed_StateChangeAfterPartitionCreate(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	ent := &subEntry{dbID: 1, state: Subscribed}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup
	var mu sync.Mutex
	okCount, failCount := 0, 0

	// Reader goroutines
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_, ok, state := c.isSubscribed(ctx, 0, 1, 100)
				mu.Lock()
				if ok {
					assert.Equal(t, Subscribed, state)
					okCount++
				} else {
					assert.Contains(t, []SubscribeState{Unsubscribing, Unsubscribed}, state)
					failCount++
				}
				mu.Unlock()
			}
		}()
	}

	// State changer - toggle between Subscribed and Unsubscribing
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 50; j++ {
			c.subscribed.rw.Lock()
			if c.subscribed.m[100].state == Subscribed {
				c.subscribed.m[100].state = Unsubscribing
			} else {
				c.subscribed.m[100].state = Subscribed
			}
			c.subscribed.rw.Unlock()
		}
	}()

	wg.Wait()

	t.Logf("Results: ok=%d, fail=%d", okCount, failCount)
	// Verify total count and that both ok and fail states are valid
	assert.Equal(t, 100, okCount+failCount, "should have 100 total results")
}

// TestIsSubscribed_TimestampSampling tests that timestamp is only updated when > 1 minute old
func TestIsSubscribed_TimestampSampling(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	t.Run("recent timestamp not updated", func(t *testing.T) {
		now := time.Now().UnixNano()
		ent := &subEntry{dbID: 1, state: Subscribed}
		ent.lastTs.Store(now)
		c.subscribed.m[100] = ent

		c.isSubscribed(ctx, 0, 1, 100)

		// Timestamp should not change (within 1 minute)
		assert.Equal(t, now, ent.lastTs.Load())
	})

	t.Run("old timestamp updated", func(t *testing.T) {
		oldTime := time.Now().Add(-2 * time.Minute).UnixNano()
		ent := &subEntry{dbID: 1, state: Subscribed}
		ent.lastTs.Store(oldTime)
		c.subscribed.m[101] = ent

		c.isSubscribed(ctx, 0, 1, 101)

		// Timestamp should be updated
		assert.True(t, ent.lastTs.Load() > oldTime)
	})
}

// TestDoGCUnusedTable_ConcurrentAccess tests GC with concurrent reads
func TestDoGCUnusedTable_ConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	// Track unsubscribe calls
	var unsubCalls sync.Map
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		unsubCalls.Store(id.TbId, true)
		return nil
	}

	// Add old entries that should be GC'd
	for i := uint64(200); i < 210; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}

	// Add recent entries that should NOT be GC'd
	for i := uint64(300); i < 310; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().UnixNano())
		c.subscribed.m[i] = ent
	}

	var wg sync.WaitGroup

	// Concurrent readers
	stop := make(chan struct{})
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					c.subscribed.rw.RLock()
					for _, ent := range c.subscribed.m {
						_ = ent.state
						_ = ent.lastTs.Load()
					}
					c.subscribed.rw.RUnlock()
				}
			}
		}()
	}

	// Run GC
	c.doGCUnusedTable(ctx)

	close(stop)
	wg.Wait()

	// Verify old entries were marked for unsubscribe
	for i := uint64(200); i < 210; i++ {
		_, called := unsubCalls.Load(i)
		assert.True(t, called, "table %d should be unsubscribed", i)
	}

	// Verify recent entries were NOT unsubscribed
	for i := uint64(300); i < 310; i++ {
		_, called := unsubCalls.Load(i)
		assert.False(t, called, "table %d should NOT be unsubscribed", i)
	}
}

// TestDoGCUnusedTable_RaceWithIsSubscribed tests that GC Phase 2 re-check
// prevents unsubscribing recently accessed tables
func TestDoGCUnusedTable_RaceWithIsSubscribed(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var unsubCalled atomic.Int32
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		unsubCalled.Add(1)
		return nil
	}

	// Add entry with old timestamp
	ent := &subEntry{dbID: 1000, state: Subscribed}
	ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.m[500] = ent

	var wg sync.WaitGroup

	// Concurrently update timestamp (simulating isSubscribed calls)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				ent.lastTs.Store(time.Now().UnixNano())
			}
		}()
	}

	// Run GC concurrently
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.doGCUnusedTable(ctx)
	}()

	wg.Wait()

	// Either the table was unsubscribed (GC won the race) or not (timestamp update won)
	// Both outcomes are valid - the test verifies no crash/panic occurs
	t.Logf("Unsubscribe called: %d times", unsubCalled.Load())
}

// TestSubscribedTable_StateTransitions tests state machine transitions
func TestSubscribedTable_StateTransitions(t *testing.T) {
	s := &subscribedTable{
		m:   make(map[uint64]*subEntry),
		eng: &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}},
	}

	t.Run("subscribe flow", func(t *testing.T) {
		// Unsubscribed -> Subscribing -> SubRspReceived -> Subscribed
		s.m[1] = &subEntry{dbID: 100, state: Subscribing}

		s.setTableSubRspReceived(100, 1)
		assert.Equal(t, SubRspReceived, s.m[1].state)

		s.setTableSubscribed(100, 1)
		assert.Equal(t, Subscribed, s.m[1].state)
	})

	t.Run("unsubscribe flow", func(t *testing.T) {
		ent := &subEntry{dbID: 100, state: Subscribed}
		ent.lastTs.Store(time.Now().UnixNano())
		s.m[2] = ent

		// Mark as unsubscribing
		s.rw.Lock()
		s.m[2].state = Unsubscribing
		s.rw.Unlock()

		assert.Equal(t, Unsubscribing, s.m[2].state)

		// Complete unsubscribe
		s.setTableUnsubscribe(100, 2)
		_, exists := s.m[2]
		assert.False(t, exists)
	})

	t.Run("table not exist", func(t *testing.T) {
		s.setTableSubNotExist(100, 3)
		assert.Equal(t, SubRspTableNotExist, s.m[3].state)
	})
}

// TestGetState_Concurrent tests concurrent GetState calls
func TestGetState_Concurrent(t *testing.T) {
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	c.receivedLogTailTime.initLogTailTimestamp(tw)

	// Add entries
	for i := uint64(0); i < 100; i++ {
		ent := &subEntry{dbID: i, state: Subscribed}
		ent.lastTs.Store(time.Now().UnixNano())
		c.subscribed.m[i] = ent
	}

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				state := c.GetState()
				assert.Equal(t, 100, len(state.SubTables))
			}
		}()
	}
	wg.Wait()
}

// TestIsSubscribed_NotFound tests isSubscribed with non-existent table
func TestIsSubscribed_NotFound(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	_, ok, state := c.isSubscribed(ctx, 0, 1, 999)
	assert.False(t, ok)
	assert.Equal(t, Unsubscribed, state)
}

func TestPushClientDisconnectDoesNotRetireOwner(t *testing.T) {
	c := &PushClient{}
	require.NoError(t, c.Disconnect())
	require.False(t, c.closed.Load())
	require.NoError(t, c.Close())
}

type closeRaceStream struct {
	recv   chan morpc.Message
	closed chan struct{}
	once   sync.Once
}

func newCloseRaceStream() *closeRaceStream {
	return &closeRaceStream{
		recv:   make(chan morpc.Message),
		closed: make(chan struct{}),
	}
}

func (s *closeRaceStream) ID() uint64 { return 1 }

func (s *closeRaceStream) Send(context.Context, morpc.Message) error { return nil }

func (s *closeRaceStream) Receive() (chan morpc.Message, error) { return s.recv, nil }

func (s *closeRaceStream) Close(bool) error {
	s.once.Do(func() {
		close(s.closed)
		close(s.recv)
	})
	return nil
}

func TestPushClientCloseRacingInitDoesNotPublishTransport(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	stream := newCloseRaceStream()
	c := &PushClient{}
	ownerCtx := c.start(context.Background())
	t.Cleanup(func() { unblock(); _ = c.Close() })
	c.LogtailRPCClientFactory = func(
		context.Context,
		string,
		string,
		morpc.RPCClient,
	) (morpc.RPCClient, morpc.Stream, error) {
		close(started)
		<-release
		return nil, stream, nil
	}

	initDone := make(chan error, 1)
	go func() {
		initDone <- c.init(ownerCtx, "addr", nil, &Engine{service: "test"})
	}()
	<-started

	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	<-ownerCtx.Done()
	select {
	case <-closeDone:
		t.Fatal("close returned before admitted initialization finished")
	default:
	}
	unblock()

	require.ErrorIs(t, <-initDone, context.Canceled)
	require.NoError(t, <-closeDone)
	select {
	case <-stream.closed:
	default:
		t.Fatal("transport was published after owner close")
	}
}

// TestIsSubscribed_DifferentStates tests isSubscribed with different states
func TestIsSubscribed_DifferentStates(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	states := []SubscribeState{Subscribing, SubRspReceived, Unsubscribing, SubRspTableNotExist}
	for i, s := range states {
		ent := &subEntry{dbID: 1, state: s}
		ent.lastTs.Store(time.Now().UnixNano())
		c.subscribed.m[uint64(i)] = ent
	}

	for i, expectedState := range states {
		_, ok, state := c.isSubscribed(ctx, 0, 1, uint64(i))
		assert.False(t, ok)
		assert.Equal(t, expectedState, state)
	}
}

// TestConcurrentSubscribeUnsubscribe tests concurrent subscribe and unsubscribe operations
func TestConcurrentSubscribeUnsubscribe(t *testing.T) {
	s := &subscribedTable{
		m:   make(map[uint64]*subEntry),
		eng: &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}},
	}

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(2)
		tblId := uint64(i)

		// Subscribe
		go func() {
			defer wg.Done()
			s.setTableSubscribed(100, tblId)
		}()

		// Unsubscribe (may or may not find the entry)
		go func() {
			defer wg.Done()
			time.Sleep(time.Microsecond * 10)
			s.setTableUnsubscribe(100, tblId)
		}()
	}
	wg.Wait()
}

// TestDoGCUnusedTable_ProtectedTables tests that system tables are not GC'd
func TestDoGCUnusedTable_ProtectedTables(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var unsubCalled atomic.Bool
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		unsubCalled.Store(true)
		return nil
	}

	// Add system table (should be protected)
	ent := &subEntry{dbID: catalog.MO_CATALOG_ID, state: Subscribed}
	ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.m[catalog.MO_DATABASE_ID] = ent

	c.doGCUnusedTable(ctx)

	assert.False(t, unsubCalled.Load(), "system table should not be unsubscribed")
}

// TestDoGCUnusedTable_NonSubscribedState tests that non-Subscribed entries are skipped
func TestDoGCUnusedTable_NonSubscribedState(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var unsubCalled atomic.Bool
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		unsubCalled.Store(true)
		return nil
	}

	// Add entry with Subscribing state (should be skipped)
	ent := &subEntry{dbID: 1000, state: Subscribing}
	ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.m[600] = ent

	c.doGCUnusedTable(ctx)

	assert.False(t, unsubCalled.Load(), "non-Subscribed entry should not be unsubscribed")
}

// =============================================================================
// Additional tests for edge cases and complex concurrent scenarios
// =============================================================================

// TestGC_ConcurrentWithSubscribe tests GC running while new subscriptions are being added
func TestGC_ConcurrentWithSubscribe(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var gcCount atomic.Int32
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		gcCount.Add(1)
		return nil
	}

	// Add old entries
	for i := uint64(100); i < 150; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}

	var wg sync.WaitGroup

	// GC goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			c.doGCUnusedTable(ctx)
			time.Sleep(time.Microsecond * 100)
		}
	}()

	// Subscribe goroutine - adding new entries
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(200); i < 300; i++ {
			c.subscribed.setTableSubscribed(2000, i)
			time.Sleep(time.Microsecond * 10)
		}
	}()

	wg.Wait()

	// New subscriptions should not be affected by GC
	c.subscribed.rw.RLock()
	newCount := 0
	for id := range c.subscribed.m {
		if id >= 200 && id < 300 {
			newCount++
		}
	}
	c.subscribed.rw.RUnlock()
	assert.Equal(t, 100, newCount, "all new subscriptions should exist")
}

// TestGC_ConcurrentWithUnsubscribe tests GC running while unsubscriptions are happening
func TestGC_ConcurrentWithUnsubscribe(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	// Add entries
	for i := uint64(100); i < 200; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}

	var wg sync.WaitGroup

	// GC goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			c.doGCUnusedTable(ctx)
			time.Sleep(time.Microsecond * 50)
		}
	}()

	// Manual unsubscribe goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(100); i < 150; i++ {
			c.subscribed.setTableUnsubscribe(1000, i)
			time.Sleep(time.Microsecond * 10)
		}
	}()

	wg.Wait()
	// No panic or race condition should occur
}

// TestTripleConcurrent_Subscribe_Unsubscribe_Read tests three-way concurrent operations
func TestTripleConcurrent_Subscribe_Unsubscribe_Read(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}
	c.subscribed.eng = c.eng

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Reader goroutines
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for j := uint64(0); j < 100; j++ {
						c.isSubscribed(ctx, 0, 1000, j)
					}
				}
			}
		}()
	}

	// Subscribe goroutines
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for j := uint64(0); j < 50; j++ {
						c.subscribed.setTableSubscribed(1000, j+uint64(offset*50))
					}
				}
			}
		}(i)
	}

	// Unsubscribe goroutines
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for j := uint64(0); j < 30; j++ {
						c.subscribed.setTableUnsubscribe(1000, j+uint64(offset*30))
					}
				}
			}
		}(i)
	}

	// Run for a short time
	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
	// No panic or race condition should occur
}

// TestGC_TimestampUpdateBetweenPhases tests the race between GC phases and isSubscribed
func TestGC_TimestampUpdateBetweenPhases(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var gcCalled atomic.Int32
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		gcCalled.Add(1)
		return nil
	}

	// Add entry with old timestamp
	ent := &subEntry{dbID: 1000, state: Subscribed}
	ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.m[999] = ent

	// First GC - should try to unsubscribe (timestamp is old)
	c.doGCUnusedTable(ctx)
	firstGCCalls := gcCalled.Load()
	assert.Equal(t, int32(1), firstGCCalls, "first GC should call sendUnSubscribe")

	// Now update timestamp to simulate active access
	ent.lastTs.Store(time.Now().UnixNano())
	// Reset state to Subscribed (simulating the entry was re-subscribed or GC was reverted)
	ent.state = Subscribed

	// Second GC - should NOT try to unsubscribe (timestamp is recent)
	c.doGCUnusedTable(ctx)
	secondGCCalls := gcCalled.Load()
	assert.Equal(t, firstGCCalls, secondGCCalls, "second GC should not call sendUnSubscribe for recently accessed table")
}

// TestEmptyMap_Operations tests operations on empty map
func TestEmptyMap_Operations(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	// GC on empty map
	c.doGCUnusedTable(ctx)

	// isSubscribed on empty map
	_, ok, state := c.isSubscribed(ctx, 0, 1, 999)
	assert.False(t, ok)
	assert.Equal(t, Unsubscribed, state)

	// GetState on empty map
	st := c.GetState()
	assert.Equal(t, 0, len(st.SubTables))

	// IsSubscribed on empty map
	assert.False(t, c.IsSubscribed(999))
}

// TestHighConcurrency_StressTest tests under high concurrency load
func TestHighConcurrency_StressTest(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	var wg sync.WaitGroup
	const goroutines = 10
	const operations = 100

	// Mixed operations
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < operations; j++ {
				tblId := uint64((id*operations + j) % 50)
				switch j % 5 {
				case 0:
					c.subscribed.setTableSubscribed(1000, tblId)
				case 1:
					c.isSubscribed(ctx, 0, 1000, tblId)
				case 2:
					c.IsSubscribed(tblId)
				case 3:
					c.GetState()
				case 4:
					c.subscribed.setTableUnsubscribe(1000, tblId)
				}
			}
		}(i)
	}

	wg.Wait()
	// No panic or race condition should occur
}

// A table that waits for its turn in a sweep stays subscribed, and is not
// unsubscribed if it is used in the meantime.
func TestSweepUnsubscribesInChunks(t *testing.T) {
	ctx := t.Context()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	const count = 3 * unsubscribeChunk
	for i := range uint64(count) {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}
	sent, used := 0, 0
	c.subscriber.sendUnSubscribe = func(context.Context, api.TableID) error {
		sent++
		if sent > 1 {
			return nil
		}
		c.subscribed.rw.Lock()
		defer c.subscribed.rw.Unlock()
		for _, ent := range c.subscribed.m {
			if ent.state == Subscribed {
				ent.lastTs.Store(time.Now().UnixNano())
				used++
			}
		}
		return nil
	}
	c.doGCUnusedTable(ctx)
	require.Equal(t, count-unsubscribeChunk, used)
	require.Equal(t, unsubscribeChunk, sent)
}

// TestGC_FailedUnsubscribe tests GC behavior when unsubscribe fails
func TestGC_FailedUnsubscribe(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var failCount atomic.Int32
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		failCount.Add(1)
		return moerr.NewInternalErrorNoCtx("network error")
	}

	// Add old entries
	for i := uint64(100); i < 110; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}

	c.doGCUnusedTable(ctx)

	// All entries should have been attempted
	assert.Equal(t, int32(10), failCount.Load())

	// Entries should be reverted to Subscribed (for retry) since all failed
	c.subscribed.rw.RLock()
	for i := uint64(100); i < 110; i++ {
		assert.Equal(t, Subscribed, c.subscribed.m[i].state)
	}
	c.subscribed.rw.RUnlock()
}

// TestStateTransition_InvalidTransitions tests handling of invalid state transitions
func TestStateTransition_InvalidTransitions(t *testing.T) {
	s := &subscribedTable{
		m:   make(map[uint64]*subEntry),
		eng: &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}},
	}

	// Set to Subscribing
	s.m[1] = &subEntry{dbID: 100, state: Subscribing}

	// Try to unsubscribe while Subscribing (should still work - just deletes)
	s.setTableUnsubscribe(100, 1)
	_, exists := s.m[1]
	assert.False(t, exists)

	// Set to Unsubscribing
	ent := &subEntry{dbID: 100, state: Unsubscribing}
	ent.lastTs.Store(time.Now().UnixNano())
	s.m[2] = ent

	// isSubscribed should return false for Unsubscribing state
	ok := s.isSubscribed(100, 2)
	assert.False(t, ok)
}

// TestConcurrent_GC_Subscribe_Unsubscribe_Read tests all four operations concurrently
func TestConcurrent_GC_Subscribe_Unsubscribe_Read(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	// Pre-populate with some old entries for GC
	for i := uint64(0); i < 50; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// GC goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				c.doGCUnusedTable(ctx)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Subscribe goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(100); i < 200; i++ {
					c.subscribed.setTableSubscribed(2000, i)
				}
			}
		}
	}()

	// Unsubscribe goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(100); i < 150; i++ {
					c.subscribed.setTableUnsubscribe(2000, i)
				}
			}
		}
	}()

	// Read goroutines
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for j := uint64(0); j < 200; j++ {
						c.isSubscribed(ctx, 0, 1000, j)
						c.IsSubscribed(j)
					}
				}
			}
		}()
	}

	// GetState goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = c.GetState()
			}
		}
	}()

	// Run for a short time
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	// No panic or race condition should occur
}

// TestIsSubscribed_PartitionCreation tests that partition is created correctly
func TestIsSubscribed_PartitionCreation(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	// Add subscribed entry
	ent := &subEntry{dbID: 1, state: Subscribed}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	// Call isSubscribed
	ps, ok, state := c.isSubscribed(ctx, 0, 1, 100)
	assert.True(t, ok)
	assert.Equal(t, Subscribed, state)
	assert.NotNil(t, ps)

	// Verify partition was created
	c.eng.Lock()
	_, exists := c.eng.partitions[[2]uint64{1, 100}]
	c.eng.Unlock()
	assert.True(t, exists)
}

// =============================================================================
// Tests for complex write operations that require Lock (not RLock)
// These are the reasons why original implementation used Mutex instead of RWMutex
// =============================================================================

// TestToSubIfUnsubscribed_Concurrent tests concurrent toSubIfUnsubscribed calls
// This operation does read-then-write, requiring exclusive lock
func TestToSubIfUnsubscribed_Concurrent(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	// Mock sendSubscribe to avoid nil pointer
	c.subscriber.sendSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	var wg sync.WaitGroup
	var successCount atomic.Int32

	// Multiple goroutines trying to subscribe the same table
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			state, err := c.toSubIfUnsubscribed(ctx, 1000, 100)
			if err == nil && (state == Subscribing || state == Subscribed) {
				successCount.Add(1)
			}
		}()
	}

	wg.Wait()

	// All should succeed (either got Subscribing or found already Subscribed)
	assert.Equal(t, int32(10), successCount.Load())

	// Table should exist in map
	c.subscribed.rw.RLock()
	_, exists := c.subscribed.m[100]
	c.subscribed.rw.RUnlock()
	assert.True(t, exists)
}

func TestToSubIfUnsubscribedPreservesStateInstalledWhileWaitingReady(t *testing.T) {
	testCases := []struct {
		name  string
		state SubscribeState
	}{
		{name: "subscribing", state: Subscribing},
		{name: "response received", state: SubRspReceived},
		{name: "subscribed", state: Subscribed},
		{name: "unsubscribing", state: Unsubscribing},
		{name: "table not found", state: SubRspTableNotExist},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			const (
				dbID    = uint64(1000)
				tableID = uint64(100)
			)

			var c PushClient
			c.subscribed.m = make(map[uint64]*subEntry)
			c.subscriber = newLogTailSubscriber()

			var sendCount atomic.Int32
			c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
				sendCount.Add(1)
				return nil
			}

			baseCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := &waitReadyObservedContext{
				Context: baseCtx,
				checked: make(chan struct{}),
			}
			type result struct {
				state SubscribeState
				err   error
			}
			done := make(chan result, 1)
			go func() {
				state, err := c.toSubIfUnsubscribed(ctx, dbID, tableID)
				done <- result{state: state, err: err}
			}()

			select {
			case <-ctx.checked:
			case <-time.After(time.Second):
				c.subscriber.setReady()
				t.Fatal("subscription did not wait for subscriber readiness")
			}

			entry := &subEntry{dbID: dbID, state: tc.state}
			c.subscribed.rw.Lock()
			c.subscribed.m[tableID] = entry
			c.subscribed.rw.Unlock()
			c.subscriber.setReady()

			select {
			case res := <-done:
				require.NoError(t, res.err)
				require.Equal(t, tc.state, res.state)
			case <-time.After(time.Second):
				cancel()
				t.Fatal("subscription did not finish after subscriber became ready")
			}
			require.Equal(t, int32(0), sendCount.Load())

			c.subscribed.rw.RLock()
			got := c.subscribed.m[tableID]
			c.subscribed.rw.RUnlock()
			require.Same(t, entry, got)
		})
	}
}

func TestToSubIfUnsubscribedConcurrentWaitReadySingleSend(t *testing.T) {
	const (
		dbID       = uint64(1000)
		tableID    = uint64(100)
		goroutines = 8
	)

	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscriber = newLogTailSubscriber()

	var sendCount atomic.Int32
	c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
		sendCount.Add(1)
		return nil
	}

	type result struct {
		state SubscribeState
		err   error
	}
	results := make(chan result, goroutines)
	contexts := make([]*waitReadyObservedContext, 0, goroutines)
	cancels := make([]context.CancelFunc, 0, goroutines)
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
		c.subscriber.setReady()
	}()

	for range goroutines {
		baseCtx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		ctx := &waitReadyObservedContext{
			Context: baseCtx,
			checked: make(chan struct{}),
		}
		contexts = append(contexts, ctx)
		go func() {
			state, err := c.toSubIfUnsubscribed(ctx, dbID, tableID)
			results <- result{state: state, err: err}
		}()
	}

	for _, ctx := range contexts {
		select {
		case <-ctx.checked:
		case <-time.After(time.Second):
			t.Fatal("not all subscriptions reached the readiness wait")
		}
	}
	c.subscriber.setReady()

	for range goroutines {
		select {
		case res := <-results:
			require.NoError(t, res.err)
			require.Equal(t, Subscribing, res.state)
		case <-time.After(time.Second):
			t.Fatal("subscription did not finish after subscriber became ready")
		}
	}
	require.Equal(t, int32(1), sendCount.Load())

	c.subscribed.rw.RLock()
	entry := c.subscribed.m[tableID]
	c.subscribed.rw.RUnlock()
	require.NotNil(t, entry)
	require.Equal(t, Subscribing, entry.state)
}

func TestSubscriptionSendFailurePreservesReplacement(t *testing.T) {
	c := &PushClient{subscriber: newLogTailSubscriber()}
	c.subscriber.setReady()
	c.subscribed.m = make(map[uint64]*subEntry)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	failure := errors.New("old connection closed")
	c.subscriber.sendSubscribe = func(ctx context.Context, _ api.TableID) error {
		close(started)
		select {
		case <-release:
			return failure
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := c.toSubIfUnsubscribedAttempt(ctx, 0, 10, 100)
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Waiters join the existing attempt even before the send returns.
	state, old, created, err := c.trySubscribe(ctx, 0, 10, 100, nil)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, Subscribing, state)
	replacement := &subEntry{dbID: 10, state: Subscribing}
	c.subscribed.rw.Lock()
	c.subscribed.m[100] = replacement
	c.subscribed.rw.Unlock()
	close(release)
	require.ErrorIs(t, <-done, failure)
	require.NotSame(t, old, replacement)
	require.Same(t, replacement, c.subscribed.m[100])
}

// TestLoadAndConsumeLatestCkp_Concurrent tests concurrent loadAndConsumeLatestCkp calls
func TestLoadAndConsumeLatestCkp_Concurrent(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	// Pre-set table to SubRspReceived state
	ent := &subEntry{dbID: 1000, state: SubRspReceived}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup
	var successCount atomic.Int32

	// Multiple goroutines trying to consume checkpoint
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			state, err := c.loadAndConsumeLatestCkp(ctx, 0, 100, "test", 1000, "db")
			if err == nil && state == Subscribed {
				successCount.Add(1)
			}
		}()
	}

	wg.Wait()

	// All should succeed
	assert.Equal(t, int32(10), successCount.Load())

	// State should be Subscribed
	c.subscribed.rw.RLock()
	assert.Equal(t, Subscribed, c.subscribed.m[100].state)
	c.subscribed.rw.RUnlock()
}

func TestFailedCheckpointReplayRetiresSubscriptionBeforeRetry(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.eng = &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
	c.subscribed.eng = c.eng
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived}}
	c.subscriber = newLogTailSubscriber()
	c.subscriber.setReady()
	var sends int
	c.subscriber.sendUnSubscribeForClient = func(_ context.Context, _ *service.LogtailClient, id api.TableID) error {
		require.Equal(t, api.TableID{DbId: dbID, TbId: tableID}, id)
		sends++
		return nil
	}

	// A caller canceled before the lookup did not own this response.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.toSubscribeTable(ctx, 0, tableID, "t", dbID, "db")
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, c.subscribed.m[tableID].retrySubscribe)

	// A canceled replay of the observed response must retire its own entry.
	_, err = c.replayObservedCheckpoint(ctx, 0, tableID, "t", dbID, "db", false, c.subscribed.m[tableID])
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, c.subscribed.m[tableID].retrySubscribe)

	state, err := c.loadAndConsumeLatestCkp(context.Background(), 0, tableID, "t", dbID, "db")
	require.NoError(t, err)
	require.Equal(t, Unsubscribing, state)
	require.Equal(t, 1, sends)
	require.Equal(t, Unsubscribing, c.subscribed.m[tableID].state)
	oldPart := &logtailreplay.Partition{}
	c.eng.partitions[[2]uint64{dbID, tableID}] = oldPart
	c.subscriber.sendSubscribe = func(_ context.Context, id api.TableID) error {
		require.Equal(t, api.TableID{DbId: dbID, TbId: tableID}, id)
		sends++
		return nil
	}
	state, _, created, err := c.trySubscribe(context.Background(), 0, dbID, tableID, nil)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, Unsubscribing, state)
	require.Equal(t, 1, sends, "fresh subscription must wait for TN ack")

	// A late response must not revive the checkpoint while TN retires it.
	c.subscribed.setTableSubRspReceived(dbID, tableID)
	require.Equal(t, Unsubscribing, c.subscribed.m[tableID].state)
	c.subscribed.setTableUnsubscribeFromClient(dbID, tableID, nil)
	require.NotContains(t, c.subscribed.m, tableID)
	require.NotContains(t, c.eng.partitions, [2]uint64{dbID, tableID})
	state, _, created, err = c.trySubscribe(context.Background(), 0, dbID, tableID, nil)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, Subscribing, state)
	require.Equal(t, 2, sends)
	c.subscribed.setTableSubRspReceived(dbID, tableID)
	require.False(t, c.subscribed.m[tableID].retrySubscribe)
	state, err = c.loadAndConsumeLatestCkp(context.Background(), 0, tableID, "t", dbID, "db")
	require.NoError(t, err)
	require.Equal(t, Subscribed, state)
	require.NotSame(t, oldPart, c.eng.partitions[[2]uint64{dbID, tableID}])
}

func TestFailedCheckpointReplayUnsubscribeSendFailureCanRetry(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived, retrySubscribe: true}}
	c.subscriber = newLogTailSubscriber()
	c.subscriber.sendUnSubscribeForClient = func(context.Context, *service.LogtailClient, api.TableID) error {
		return moerr.NewInternalErrorNoCtx("send failed")
	}
	state, err := c.loadAndConsumeLatestCkp(context.Background(), 0, tableID, "t", dbID, "db")
	require.Error(t, err)
	require.Equal(t, InvalidSubState, state)
	require.Equal(t, SubRspReceived, c.subscribed.m[tableID].state)
	require.True(t, c.subscribed.m[tableID].retrySubscribe)
}

func TestFailedCheckpointReplayIsolatesBlockedUnsubscribe(t *testing.T) {
	const dbID, failed, healthy = uint64(1000), uint64(100), uint64(101)
	part := logtailreplay.NewPartition("", nil, 0, dbID, healthy, nil)
	e := &Engine{partitions: map[[2]uint64]*logtailreplay.Partition{{dbID, healthy}: part}}
	c := &e.pClient
	c.eng = e
	c.subscribed.m = map[uint64]*subEntry{
		failed:  {dbID: dbID, state: SubRspReceived, retrySubscribe: true},
		healthy: {dbID: dbID, state: SubRspReceived},
	}
	c.subscriber = newLogTailSubscriber()
	c.subscriber.setReady()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	var sends atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, _ api.TableID) error {
		if sends.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	retry := func() (SubscribeState, error) {
		return c.loadAndConsumeLatestCkp(ctx, 0, failed, "a", dbID, "db")
	}
	done := make(chan checkpointLoadResult, 1)
	go func() {
		state, err := retry()
		done <- checkpointLoadResult{state, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// B can finish locally while A is still sending. A second waiter on A
	// observes the claimed entry without issuing another unsubscribe.
	ps, err := c.toSubscribeTable(ctx, 0, healthy, "b", dbID, "db")
	require.NoError(t, err)
	require.Same(t, part.Snapshot(), ps)
	state, err := retry()
	require.NoError(t, err)
	require.Equal(t, Unsubscribing, state)
	close(release)
	r := <-done
	require.NoError(t, r.err)
	require.Equal(t, Unsubscribing, r.state)
	require.Equal(t, int32(1), sends.Load())
}

func TestCanceledSubscribeResponsePreservesRetryMarker(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.eng = &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
	c.subscribed.eng = c.eng
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscriber = newLogTailSubscriber()
	c.subscriber.setReady()
	sent := make(chan struct{})
	c.subscriber.sendSubscribe = func(_ context.Context, id api.TableID) error {
		require.Equal(t, api.TableID{DbId: dbID, TbId: tableID}, id)
		close(sent)
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := c.toSubscribeTable(ctx, 0, tableID, "t", dbID, "db")
		result <- err
	}()
	<-sent
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Equal(t, Subscribing, c.subscribed.m[tableID].state)
	require.True(t, c.subscribed.m[tableID].retrySubscribe)

	// The TN response arrives with a checkpoint after the query has given up.
	part := logtailreplay.NewPartition("", nil, 0, dbID, tableID, nil)
	require.NoError(t, part.Lock(context.Background()))
	checkpointState, publish := part.MutateState()
	checkpointState.AppendCheckpoint("invalid;invalid", part)
	publish()
	part.Unlock()
	c.eng.partitions[[2]uint64{dbID, tableID}] = part
	c.subscribed.setTableSubRspReceived(dbID, tableID)
	require.Equal(t, SubRspReceived, c.subscribed.m[tableID].state)
	require.True(t, c.subscribed.m[tableID].retrySubscribe)
	var unsubs int
	c.subscriber.sendUnSubscribeForClient = func(context.Context, *service.LogtailClient, api.TableID) error {
		unsubs++
		return nil
	}
	state, err := c.loadAndConsumeLatestCkp(context.Background(), 0, tableID, "t", dbID, "db")
	require.NoError(t, err)
	require.Equal(t, Unsubscribing, state)
	require.Equal(t, 1, unsubs)
}

func TestCanceledSubscribeWaitDoesNotMarkReplacement(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: Subscribing}}
	c.subscriber = newLogTailSubscriber()
	attempt := c.subscribed.m[tableID]
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, _, err := c.waitForSubscriptionChange(ctx, 0, dbID, tableID, Subscribing, attempt)
		result <- err
	}()
	replacement := &subEntry{dbID: dbID, state: Subscribing}
	c.subscribed.rw.Lock()
	c.subscribed.m[tableID] = replacement
	c.subscribed.rw.Unlock()
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.False(t, replacement.retrySubscribe)
}

func TestCanceledSubscribeWaitAfterResponseMarksOriginalAttempt(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.eng = &Engine{}
	c.subscribed.eng = c.eng
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: Subscribing}}
	attempt := c.subscribed.m[tableID]
	c.subscribed.setTableSubRspReceived(dbID, tableID)
	require.Same(t, attempt, c.subscribed.m[tableID])
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := c.waitForSubscriptionChange(ctx, 0, dbID, tableID, Subscribing, attempt)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, attempt.retrySubscribe)
}

func TestCanceledSubscribeAfterUnsubscribeRetryMarksReplacement(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
	c := &e.pClient
	c.eng = e
	c.subscribed.eng = e
	old := &subEntry{dbID: dbID, state: Unsubscribing}
	c.subscribed.m = map[uint64]*subEntry{tableID: old}
	c.subscriber = newLogTailSubscriber()
	c.subscriber.setReady()
	sent := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
		close(sent)
		<-release
		return nil
	}
	base, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx := &observedDoneContext{Context: base, entered: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		_, err := c.toSubscribeTable(ctx, 0, tableID, "t", dbID, "db")
		result <- err
	}()
	select {
	case <-ctx.entered: // the caller reached the unsubscribe wait with the old entry
	case <-base.Done():
		t.Fatal("caller did not reach unsubscribe wait")
	}
	c.subscribed.setTableUnsubscribeFromClient(dbID, tableID, nil)
	select {
	case <-sent: // the retry created and sent a replacement subscription
	case <-base.Done():
		t.Fatal("replacement subscription was not sent")
	}
	cancel()
	unblock()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled subscription did not return")
	}
	require.NotSame(t, old, c.subscribed.m[tableID])
	require.Equal(t, Subscribing, c.subscribed.m[tableID].state)
	require.True(t, c.subscribed.m[tableID].retrySubscribe)
}

func TestDeferredUnsubscribeStaysOnOriginalClient(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
	c := &e.pClient
	c.eng = e
	c.subscribed.eng = c.eng
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived, retrySubscribe: true}}
	c.subscriber = newLogTailSubscriber()
	oldClient, newClient := &service.LogtailClient{}, &service.LogtailClient{}
	c.subscriber.swapClient(oldClient)
	entered := make(chan *service.LogtailClient, 1)
	release := make(chan struct{})
	c.subscriber.sendUnSubscribeForClient = func(_ context.Context, client *service.LogtailClient, _ api.TableID) error {
		entered <- client
		<-release
		return nil
	}
	type result struct {
		state SubscribeState
		err   error
	}
	done := make(chan result, 1)
	go func() {
		state, err := c.loadAndConsumeLatestCkp(context.Background(), 0, tableID, "t", dbID, "db")
		done <- result{state, err}
	}()
	require.Same(t, oldClient, <-entered)
	c.subscriber.swapClient(newClient)
	replacement := &subEntry{dbID: dbID, state: Unsubscribing, unsubscribe: &unsubscribeRequest{client: newClient}}
	c.subscribed.rw.Lock()
	c.subscribed.m[tableID] = replacement
	c.subscribed.rw.Unlock()
	close(release)
	r := <-done
	require.NoError(t, r.err)
	require.Equal(t, Unsubscribing, r.state)
	oldAck := &cmdToConsumeUnSub{log: &logtail.UnSubscribeResponse{Table: &api.TableID{DbId: dbID, TbId: tableID}}, client: oldClient}
	require.NoError(t, oldAck.action(context.Background(), e, nil))
	require.Same(t, replacement, c.subscribed.m[tableID])
	newAck := &cmdToConsumeUnSub{log: &logtail.UnSubscribeResponse{Table: &api.TableID{DbId: dbID, TbId: tableID}}, client: newClient}
	require.NoError(t, newAck.action(context.Background(), e, nil))
	require.NotContains(t, c.subscribed.m, tableID)
}

func TestGCUnsubscribeStaysOnOriginalClient(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
	c := &e.pClient
	c.eng = e
	c.subscribed.eng = e
	old := &subEntry{dbID: dbID, state: Subscribed}
	old.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.m = map[uint64]*subEntry{tableID: old}
	c.subscriber = newLogTailSubscriber()
	oldClient, newClient := &service.LogtailClient{}, &service.LogtailClient{}
	c.subscriber.swapClient(oldClient)
	entered := make(chan *service.LogtailClient, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	c.subscriber.sendUnSubscribeForClient = func(_ context.Context, client *service.LogtailClient, _ api.TableID) error {
		entered <- client
		<-release
		return nil
	}
	done := make(chan struct{})
	go func() {
		c.doGCUnusedTable(context.Background())
		close(done)
	}()
	select {
	case peer := <-entered:
		require.Same(t, oldClient, peer)
	case <-time.After(5 * time.Second):
		t.Fatal("GC did not send unsubscribe")
	}
	c.subscriber.swapClient(newClient)
	replacement := &subEntry{dbID: dbID, state: Unsubscribing, unsubscribe: &unsubscribeRequest{client: newClient}}
	c.subscribed.rw.Lock()
	c.subscribed.m[tableID] = replacement
	c.subscribed.rw.Unlock()
	unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("GC did not finish sending unsubscribe")
	}
	oldAck := &cmdToConsumeUnSub{log: &logtail.UnSubscribeResponse{Table: &api.TableID{DbId: dbID, TbId: tableID}}, client: oldClient}
	require.NoError(t, oldAck.action(context.Background(), e, nil))
	require.Same(t, replacement, c.subscribed.m[tableID])
	newAck := &cmdToConsumeUnSub{log: &logtail.UnSubscribeResponse{Table: &api.TableID{DbId: dbID, TbId: tableID}}, client: newClient}
	require.NoError(t, newAck.action(context.Background(), e, nil))
	require.NotContains(t, c.subscribed.m, tableID)
}

func TestGCUnusedFailedCheckpointSubscription(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.eng = &Engine{}
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived, retrySubscribe: true}}
	c.subscribed.m[tableID].lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscriber = newLogTailSubscriber()
	var sends int
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(context.Context, api.TableID) error {
		sends++
		return moerr.NewInternalErrorNoCtx("send failed")
	}
	c.doGCUnusedTable(context.Background())
	require.Equal(t, 1, sends)
	require.Equal(t, SubRspReceived, c.subscribed.m[tableID].state)
	require.True(t, c.subscribed.m[tableID].retrySubscribe)

	// A failed send backs off, then retries when the entry ages again.
	c.doGCUnusedTable(context.Background())
	require.Equal(t, 1, sends)
	c.subscribed.m[tableID].lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(context.Context, api.TableID) error {
		sends++
		return nil
	}
	c.doGCUnusedTable(context.Background())
	require.Equal(t, 2, sends)
	require.Equal(t, Unsubscribing, c.subscribed.m[tableID].state)
}

// TestConcurrent_ReadWrite_SameTable tests concurrent read and write on same table
// This is the core reason why we need careful locking
func TestConcurrent_ReadWrite_SameTable(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	// Pre-set table
	ent := &subEntry{dbID: 1000, state: Subscribed}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Reader: isSubscribed (RLock)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				c.isSubscribed(ctx, 0, 1000, 100)
			}
		}
	}()

	// Reader: IsSubscribed (RLock)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				c.IsSubscribed(100)
			}
		}
	}()

	// Writer: state changes (Lock)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			select {
			case <-stop:
				return
			default:
				// Simulate state transitions
				c.subscribed.rw.Lock()
				if ent, ok := c.subscribed.m[100]; ok {
					if ent.state == Subscribed {
						ent.state = Unsubscribing
					} else {
						ent.state = Subscribed
					}
				}
				c.subscribed.rw.Unlock()
				time.Sleep(time.Microsecond * 100)
			}
		}
	}()

	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	// No race condition should occur
}

// TestLockUnlockRelock_Pattern tests the unlock-then-relock pattern in toSubIfUnsubscribed
// This is a tricky pattern that was one reason for using Mutex
func TestLockUnlockRelock_Pattern(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	// NOT setting ready - this will trigger the unlock-relock pattern
	c.subscriber.sendSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	var wg sync.WaitGroup

	// Multiple goroutines hitting the unlock-relock path
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// This will try to wait for subscriber ready, triggering unlock-relock
			c.toSubIfUnsubscribed(ctx, 1000, uint64(id))
		}(i)
	}

	// Another goroutine doing reads
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				c.subscribed.rw.RLock()
				_ = len(c.subscribed.m)
				c.subscribed.rw.RUnlock()
			}
		}
	}()

	// Set subscriber ready after a short delay
	go func() {
		time.Sleep(10 * time.Millisecond)
		c.subscriber.setReady()
	}()

	wg.Wait()
	// No deadlock should occur
}

// TestAllWriteOperations_Concurrent tests all write operations running concurrently
func TestAllWriteOperations_Concurrent(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		return nil
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// setTableSubscribed
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(0); i < 50; i++ {
					c.subscribed.setTableSubscribed(1000, i)
				}
			}
		}
	}()

	// setTableSubRspReceived
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(50); i < 100; i++ {
					c.subscribed.setTableSubRspReceived(1000, i)
				}
			}
		}
	}()

	// setTableUnsubscribe
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(0); i < 30; i++ {
					c.subscribed.setTableUnsubscribe(1000, i)
				}
			}
		}
	}()

	// clearTable
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(30); i < 50; i++ {
					c.subscribed.clearTable(1000, i)
				}
			}
		}
	}()

	// isSubscribed (read)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for i := uint64(0); i < 100; i++ {
					c.isSubscribed(ctx, 0, 1000, i)
				}
			}
		}
	}()

	// GetState (read)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = c.GetState()
			}
		}
	}()

	// doGCUnusedTable
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				c.doGCUnusedTable(ctx)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
	// No race condition or deadlock should occur
}

// TestIsSubscribed_ShortCriticalSection tests that isSubscribed maintains atomicity
func TestIsSubscribed_Atomicity(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}
	c.subscribed.eng = c.eng

	// Add subscribed entry
	ent := &subEntry{dbID: 1, state: Subscribed}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup

	// Reader: call isSubscribed
	wg.Add(1)
	go func() {
		defer wg.Done()
		ps, ok, state := c.isSubscribed(ctx, 0, 1, 100)
		// Should get valid result
		assert.True(t, ok)
		assert.Equal(t, Subscribed, state)
		assert.NotNil(t, ps)
	}()

	wg.Wait()
}

// TestGC_FailureRetry tests that GC reverts state on failure for retry
func TestGC_FailureRetry(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var callCount atomic.Int32
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		callCount.Add(1)
		return moerr.NewInternalErrorNoCtx("network error")
	}

	// Add old entry
	ent := &subEntry{dbID: 1000, state: Subscribed}
	ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.m[100] = ent

	// First GC round - should fail and revert state with backoff
	c.doGCUnusedTable(ctx)
	assert.Equal(t, int32(1), callCount.Load())

	// State should be reverted to Subscribed, and due again one tick later
	c.subscribed.rw.RLock()
	assert.Equal(t, Subscribed, c.subscribed.m[100].state)
	age := time.Since(time.Unix(0, c.subscribed.m[100].lastTs.Load()))
	assert.InDelta(t, defaultUnsubscribeIdleTime-unsubscribeProcessTicker, age, float64(10*time.Second))
	c.subscribed.rw.RUnlock()

	// Second GC round - should skip due to backoff (not old enough)
	c.doGCUnusedTable(ctx)
	assert.Equal(t, int32(1), callCount.Load()) // no new call

	// Manually expire the timestamp to test retry
	c.subscribed.rw.Lock()
	c.subscribed.m[100].lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscribed.rw.Unlock()

	// Third GC round - should retry now
	c.doGCUnusedTable(ctx)
	assert.Equal(t, int32(2), callCount.Load())

	// State should still be Subscribed (failed again)
	c.subscribed.rw.RLock()
	assert.Equal(t, Subscribed, c.subscribed.m[100].state)
	c.subscribed.rw.RUnlock()
}

// TestGC_PartialFailure tests GC with some successes and some failures
func TestGC_PartialFailure(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: newTestGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	// Fail for odd table IDs, succeed for even
	bindMockUnsubscribeToClient(c.subscriber)
	c.subscriber.sendUnSubscribe = func(ctx context.Context, id api.TableID) error {
		if id.TbId%2 == 1 {
			return moerr.NewInternalErrorNoCtx("network error")
		}
		return nil
	}

	// Add old entries
	for i := uint64(100); i < 110; i++ {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
		c.subscribed.m[i] = ent
	}

	c.doGCUnusedTable(ctx)

	// Check states
	c.subscribed.rw.RLock()
	for i := uint64(100); i < 110; i++ {
		ent := c.subscribed.m[i]
		if i%2 == 0 {
			// Even: success, should be Unsubscribing (waiting for response)
			assert.Equal(t, Unsubscribing, ent.state, "table %d should be Unsubscribing", i)
		} else {
			// Odd: failed, should be reverted to Subscribed
			assert.Equal(t, Subscribed, ent.state, "table %d should be Subscribed (reverted)", i)
		}
	}
	c.subscribed.rw.RUnlock()
}

// TestIsSubscribed_StateChangeAfterCheck tests the TOCTOU scenario where
// state changes between RUnlock and GetOrCreateLatestPart call.
// This is acceptable behavior - the returned partition is still valid.
func TestIsSubscribed_StateChangeAfterCheck(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{},
	}

	ent := &subEntry{dbID: 1, state: Subscribed}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup
	results := make(chan bool, 1000)

	// Make sure every reader observes the initial Subscribed state at least once
	// before we start flapping.
	var readersStarted sync.WaitGroup
	readersStarted.Add(10)
	startFlapping := make(chan struct{})
	const phases = 6
	phaseStart := make([]chan struct{}, phases)
	for i := 0; i < phases; i++ {
		phaseStart[i] = make(chan struct{})
	}
	var phaseDone [phases]sync.WaitGroup
	for i := 0; i < phases; i++ {
		phaseDone[i].Add(10)
	}

	// Reader goroutines
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// First read happens before flapping
			ps, ok, state := c.isSubscribed(ctx, 0, 1, 100)
			if ok {
				assert.NotNil(t, ps)
				results <- true
			} else {
				assert.Contains(t, []SubscribeState{Unsubscribed, Subscribing, Unsubscribing}, state)
				results <- false
			}
			readersStarted.Done()

			// Wait for state changes to begin
			<-startFlapping

			for p := 0; p < phases; p++ {
				<-phaseStart[p]
				ps, ok, state := c.isSubscribed(ctx, 0, 1, 100)
				if ok {
					assert.NotNil(t, ps)
					results <- true
				} else {
					assert.Contains(t, []SubscribeState{Unsubscribed, Subscribing, Unsubscribing}, state)
					results <- false
				}
				phaseDone[p].Done()
			}
		}()
	}

	// State changer goroutine - rapidly toggle state after all readers took
	// their initial read.
	wg.Add(1)
	go func() {
		defer wg.Done()
		readersStarted.Wait()
		close(startFlapping)
		for p := 0; p < phases; p++ {
			c.subscribed.rw.Lock()
			if p%2 == 0 {
				c.subscribed.m[100].state = Unsubscribing
			} else {
				c.subscribed.m[100].state = Subscribed
			}
			c.subscribed.rw.Unlock()
			close(phaseStart[p])
			phaseDone[p].Wait()
		}
	}()

	wg.Wait()
	close(results)

	// Count results - we should see a mix of true/false
	trueCount, falseCount := 0, 0
	for r := range results {
		if r {
			trueCount++
		} else {
			falseCount++
		}
	}
	t.Logf("Results: ok=%d, not_ok=%d", trueCount, falseCount)
	// Both should be non-zero in a proper concurrent test (initial read guarantees >=10)
	assert.True(t, trueCount >= 10, "should have successful reads")
	assert.True(t, falseCount > 0, "should observe non-subscribed states as well")
}

func TestWaitCanServeTableSnapshotCancellation(t *testing.T) {
	ps := logtailreplay.NewPartitionState("test", false, 42, false)
	ps.UpdateDuration(types.TS{}, types.MaxTs())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var client PushClient
	state, ready, err := client.waitCanServeTableSnapshot(ctx, 0, 10, 42, ps, true,
		timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ready)
	require.Nil(t, state, "cancellation cannot admit a stale pre-apply snapshot")
}

// Closing the owner must release readiness waits even when their producers
// have not published a timestamp or service inventory.
func TestPushClientCloseCancelsTimestampWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{}
		ctx := c.start(context.Background())
		result := make(chan error, 1)
		require.True(t, c.runOwned(func() { result <- c.waitTimestamp(ctx) }))
		synctest.Wait()
		require.NoError(t, c.Close())
		require.ErrorIs(t, <-result, context.Canceled)
	})
}

func TestPushClientReadinessCancellation(t *testing.T) {
	t.Run("missing cluster", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			e := &Engine{service: t.Name()}
			result := make(chan error, 1)
			go func() { _, err := e.getLogTailServiceAddr(ctx); result <- err }()
			synctest.Wait()
			cancel()
			require.ErrorIs(t, <-result, context.Canceled)
		})
	})
	t.Run("canceled startup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		e := &Engine{service: t.Name()}
		require.ErrorIs(t, e.InitLogTailPushModel(ctx, nil), context.Canceled)
		require.Nil(t, e.pClient.subscriber)
		require.NoError(t, e.pClient.Close())
	})
	t.Run("server", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, waitServerReady(ctx, FakeLogtailServerAddress), context.Canceled)
		require.NoError(t, waitServerReady(context.Background(), FakeLogtailServerAddress))
	})
}

func TestPushClientCloseDuringConsumerPublication(t *testing.T) {
	c := &PushClient{receiver: make([]*routineController, consumerNumber)}
	ctx := c.start(context.Background())
	publish := make(chan struct{})
	require.True(t, c.runOwned(func() {
		<-publish
		c.startConsumers(ctx, &Engine{})
	}))
	close(publish)
	require.NoError(t, c.Close())
	for _, receiver := range c.receiver {
		require.NotNil(t, receiver)
		select {
		case <-receiver.done:
		default:
			t.Fatal("consumer survived terminal close")
		}
	}
}

func TestPushClientInitAfterCloseRejectsTransport(t *testing.T) {
	c := &PushClient{}
	ctx := c.start(context.Background())
	require.NoError(t, c.Close())
	c.LogtailRPCClientFactory = func(context.Context, string, string, morpc.RPCClient) (morpc.RPCClient, morpc.Stream, error) {
		t.Fatal("closed owner admitted transport initialization")
		return nil, nil, nil
	}
	require.ErrorIs(t, c.init(ctx, "addr", nil, &Engine{}), context.Canceled)
	require.Nil(t, c.subscriber)
}

func TestPushClientTimestampReadiness(t *testing.T) {
	t.Run("published", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := &PushClient{}
			c.receivedLogTailTime.initLogTailTimestamp(nil)
			for i := range c.receivedLogTailTime.tList {
				c.receivedLogTailTime.tList[i].Store(timestamp.Timestamp{PhysicalTime: 1})
			}
			require.NoError(t, c.waitTimestamp(context.Background()))
		})
	})
	t.Run("live owner timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := &PushClient{}
			require.PanicsWithValue(t, "cannot receive timestamp", func() {
				_ = c.waitTimestamp(context.Background())
			})
		})
	})
}

func TestWaitServerReadyDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, waitServerReady(ctx, t.TempDir()+"/missing.sock"), context.DeadlineExceeded)
}

// Leave the built-in cluster's first refresh pending until its owner closes.
// This reaches the readiness wait below the address poll, not only its ticker.
type pendingLogtailClusterClient struct {
	*testHAKeeperClient
	started chan struct{}
}

func (c *pendingLogtailClusterClient) GetClusterDetails(ctx context.Context) (log.ClusterDetails, error) {
	close(c.started)
	<-ctx.Done()
	return log.ClusterDetails{}, ctx.Err()
}

func TestLogtailInventoryWaitCancellation(t *testing.T) {
	for _, initialRefresh := range []bool{false, true} {
		t.Run(fmt.Sprintf("initial refresh pending=%v", initialRefresh), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sid := t.Name()
				rt := runtime.NewRuntime(metadata.ServiceType_CN, sid, logutil.GetGlobalLogger())
				runtime.SetupServiceBasedRuntime(sid, rt)
				client := &pendingLogtailClusterClient{testHAKeeperClient: &testHAKeeperClient{}, started: make(chan struct{})}
				var opts []clusterservice.Option
				if !initialRefresh {
					opts = append(opts, clusterservice.WithDisableRefresh())
				}
				cluster := clusterservice.NewMOCluster(sid, client, time.Hour, opts...)
				t.Cleanup(cluster.Close)
				rt.SetGlobalVariables(runtime.ClusterService, cluster)
				if initialRefresh {
					<-client.started
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				result := make(chan error, 1)
				go func() { _, err := (&Engine{service: sid}).getLogTailServiceAddr(ctx); result <- err }()
				synctest.Wait()
				cancel()
				require.ErrorIs(t, <-result, context.Canceled)
			})
		})
	}
}

func TestLogtailStreamFailurePreservesClientOwnership(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	t.Run("acquired client", func(t *testing.T) {
		gauge := v2.NewRPCClientActiveGaugeByName("logtail-client")
		before := promtestutil.ToFloat64(gauge)
		rpcClient, stream, err := DefaultNewRpcStreamToTnLogTailService(ctx, "", "unused", nil)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, rpcClient)
		require.Nil(t, stream)
		require.Equal(t, before, promtestutil.ToFloat64(gauge), "failed creation retained an acquired RPC client")
	})
	t.Run("incoming client", func(t *testing.T) {
		// Cancellation is checked before backend creation, so this control
		// requires no backend or socket. Only its caller may close the client.
		client, err := morpc.NewClient("logtail-unwind-control", nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		gauge := v2.NewRPCClientActiveGaugeByName("logtail-unwind-control")
		before := promtestutil.ToFloat64(gauge)
		_, _, err = DefaultNewRpcStreamToTnLogTailService(ctx, "", "unused", client)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, before, promtestutil.ToFloat64(gauge), "stream failure closed the caller's RPC client")
	})
}

// Retired generations share consumeErrC. Reconnect consumes one error to
// trigger recovery, but does not drain the remaining consumerNumber-1 errors.
// Use a real update command blocked on the real partition lock; owner close
// cancels that lock acquisition, producing a real consumer error.
func TestEngineCloseWithPriorGenerationConsumerErrors(t *testing.T) {
	for _, pending := range []int{0, consumerNumber - 1} {
		t.Run(fmt.Sprint(pending), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
				c := &e.pClient
				ctx := c.start(context.Background())
				e.globalStats = &GlobalStats{ctx: ctx}
				c.consumeErrC = make(chan error, consumerNumber)
				for range pending {
					c.consumeErrC <- errors.New("previous generation apply failure")
				}
				part := logtailreplay.NewPartition("", nil, 0, 10, 20, nil)
				e.partitions[[2]uint64{10, 20}] = part
				require.NoError(t, part.Lock(context.Background()))
				defer part.Unlock()
				for i := 0; i < 2; i++ {
					rc := c.createRoutineToConsumeLogTails(ctx, i, 1, e)
					rc.sendTableLogTail(logtail.TableLogtail{Table: &api.TableID{DbId: 10, TbId: 20}}, time.Now())
				}
				synctest.Wait() // Both production actions are blocked in Partition.Lock.
				done := make(chan error, 1)
				go func() { done <- e.Close() }()
				synctest.Wait()
				blocked := false
				select {
				case err := <-done:
					require.NoError(t, err)
				default:
					blocked = true
				}
				// Retire every test worker even when the contract is violated.
				if blocked {
					for {
						select {
						case err := <-done:
							require.NoError(t, err)
							t.Errorf("Engine.Close blocked on consumer error reporting after owner cancellation, prior errors=%d", pending)
							return
						case <-c.consumeErrC:
						}
					}
				}
			})
		})
	}
}

// Inject the command failure only; production consumers own reporting and retirement.
type failingConsumerCommand func() error

func (cmd failingConsumerCommand) action(context.Context, *Engine, *routineController) error {
	return cmd()
}

func TestLogtailConsumerPreservesLiveOwnerError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{consumeErrC: make(chan error, 1)}
		ctx := c.start(context.Background())
		defer c.Close()
		prior := errors.New("previous consumer failure")
		failure := errors.New("current apply failure")
		c.consumeErrC <- prior
		rc := c.createRoutineToConsumeLogTails(ctx, 0, 1, nil)
		applied := 0
		require.True(t, rc.send(failingConsumerCommand(func() error { return failure })))
		synctest.Wait() // Error reporting is blocked on the full queue, not cancellation.
		require.True(t, rc.send(failingConsumerCommand(func() error { applied++; return nil })))
		require.ErrorIs(t, <-c.consumeErrC, prior)
		synctest.Wait()
		select {
		case err := <-c.consumeErrC:
			require.ErrorIs(t, err, failure)
		default:
			t.Fatal("live-owner apply error was discarded")
		}
		require.Zero(t, applied, "consumer must stop applying commands after failure")
		rc.close()
		rc.wait()
	})
}

// The cache's column-only-update proof depends on this dispatcher ordering,
// including when reconnect buffers updates until the catalog snapshot is ready.
func TestDispatchCatalogUpdateOrdersTablesBeforeColumns(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		t.Run(fmt.Sprintf("delayed=%v", delayed), func(t *testing.T) {
			ctx := t.Context()
			tw := client.NewTimestampWaiter(runtime.GetLogger(""))
			defer tw.Close()
			mp := mpool.MustNewZeroNoFixed()
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			packer := types.NewPacker()
			t.Cleanup(packer.Close)
			e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition),
				globalStats: &GlobalStats{tailC: make(chan statsLogtail, 16)}, mp: mp,
				packerPool: fileservice.NewPool(1, func() *types.Packer { return packer }, func(p *types.Packer) { p.Reset() }, nil)}
			e.catalog.Store(cache.NewCatalog())
			e.pClient.receivedLogTailTime.initLogTailTimestamp(tw)
			if !delayed {
				e.pClient.dcaConfirmAndApply()
			}
			routines := newTestRoutineControllers(16)
			makeTail := func(bat *batch.Batch, id uint64, name string, seq uint32, at int64) logtail.TableLogtail {
				t.Helper()
				_, attrs, err := fillRandomRowidAndZeroTs(bat, catalogTupleAttrsForTest(id), mp)
				require.NoError(t, err)
				ts := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[cache.MO_TIMESTAMP_IDX])
				for i := range ts {
					ts[i] = types.BuildTS(at, 0)
				}
				// Re-encode: the commit timestamps changed after the fill.
				encoded, err := batch.MarshalVectors(bat.Vecs)
				require.NoError(t, err)
				t.Cleanup(func() { bat.Clean(mp) })
				return logtail.TableLogtail{Table: &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: id, DbName: catalog.MO_CATALOG, TbName: name, PrimarySeqnum: seq},
					Commands: []api.Entry{{EntryType: api.Entry_Insert, TableId: id, TableName: name, DatabaseId: catalog.MO_CATALOG_ID, DatabaseName: catalog.MO_CATALOG, Attrs: attrs, Bat: api.NewEncodedBatch(encoded)}}}
			}
			cols, err := catalog.GenColumnsFromDefs(7, "t", "db", 90, 80, []engine.TableDef{&engine.AttributeDef{Attr: engine.Attribute{Name: "n", Type: types.T_uint64.ToType()}}})
			require.NoError(t, err)
			cols[0].IsUnsigned = 0
			for _, at := range []int64{100, 200} {
				cols[0].Comment = fmt.Sprint(at)
				cb, err := catalog.GenCreateColumnTuples(cols, mp, packer)
				require.NoError(t, err)
				tb, err := catalog.GenCreateTableTuple(catalog.Table{AccountId: 7, TableId: 90, DatabaseId: 80, TableName: "t", DatabaseName: "db", Version: uint32(at)}, mp, packer)
				require.NoError(t, err)
				to := timestamp.Timestamp{PhysicalTime: at}
				// Deliberately put the column event first in the incoming atomic response.
				response := &logtail.UpdateResponse{To: &to, LogtailList: []logtail.TableLogtail{
					makeTail(cb, catalog.MO_COLUMNS_ID, catalog.MO_COLUMNS, catalog.MO_COLUMNS_ATT_CPKEY_IDX, at),
					makeTail(tb, catalog.MO_TABLES_ID, catalog.MO_TABLES, catalog.MO_TABLES_CPKEY_IDX, at)}}
				require.NoError(t, dispatchUpdateResponse(ctx, e, response, routines, time.Now()))
			}
			q := &cache.TableItem{AccountId: 7, DatabaseId: 80, Name: "t", Ts: timestamp.Timestamp{PhysicalTime: 300}}
			if delayed {
				require.False(t, e.GetLatestCatalogCache().GetTable(q))
				e.pClient.dcaConfirmAndApply()
			}
			require.True(t, e.GetLatestCatalogCache().GetTable(q))
			require.NotNil(t, q.ReadPlanTableDef())
			require.Equal(t, "200", q.ReadPlanTableDef().Cols[0].Comment)
			// Both versions must have been initialized, not only the last buffered one.
			q.Ts.PhysicalTime = 100
			require.True(t, e.GetLatestCatalogCache().GetTable(q))
			require.NotNil(t, q.ReadPlanTableDef())
			require.Equal(t, "100", q.ReadPlanTableDef().Cols[0].Comment)
			cols[0].IsUnsigned = 1
			cb, err := catalog.GenCreateColumnTuples(cols[:1], mp, packer)
			require.NoError(t, err)
			to := timestamp.Timestamp{PhysicalTime: 300}
			require.NoError(t, dispatchUpdateResponse(ctx, e, &logtail.UpdateResponse{To: &to, LogtailList: []logtail.TableLogtail{
				makeTail(cb, catalog.MO_COLUMNS_ID, catalog.MO_COLUMNS, catalog.MO_COLUMNS_ATT_CPKEY_IDX, 300)}}, routines, time.Now()))
			q.Ts = to
			require.True(t, e.GetLatestCatalogCache().GetTable(q))
			require.Equal(t, uint32(200), q.Version)
			require.Equal(t, "200", q.ReadPlanTableDef().Cols[0].Comment)
		})
	}
}

// catalogTupleAttrsForTest names the columns of a catalog tuple batch built
// for the catalog table id.
func catalogTupleAttrsForTest(id uint64) []string {
	switch id {
	case catalog.MO_DATABASE_ID:
		return catalog.MoDatabaseSchema
	case catalog.MO_COLUMNS_ID:
		return catalog.MoColumnsSchema
	default:
		return catalog.MoTablesSchema
	}
}

func (c *PushClient) toSubIfUnsubscribed(ctx context.Context, dbId, tblId uint64) (SubscribeState, error) {
	state, _, err := c.toSubIfUnsubscribedAttempt(ctx, 0, dbId, tblId)
	return state, err
}

// Simulate unconditional removal in tests that do not use a transport.
func (s *subscribedTable) setTableUnsubscribe(dbId, tblId uint64) {
	s.rw.Lock()
	defer s.rw.Unlock()
	s.eng.cleanMemoryTableWithTable(dbId, tblId)
	delete(s.m, tblId)
}

// Fixtures can force a disconnect while a checkpoint is being loaded.
func (s *subscribedTable) clearTable(_, tableID uint64) {
	s.rw.Lock()
	defer s.rw.Unlock()
	delete(s.m, tableID)
}

// Pass the observed entry to checkpoint replay as the subscription loop does for a job.
func (c *PushClient) loadAndConsumeLatestCkp(ctx context.Context, accID, tableID uint64, name string, dbID uint64, dbName string) (SubscribeState, error) {
	_, expected := c.subscribed.pollEntry(tableID, nil)
	return c.replayObservedCheckpoint(ctx, accID, tableID, name, dbID, dbName, false, expected)
}

func TestUnsubscribeTableSharesEnqueueResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{subscriber: newLogTailSubscriber()}
		c.subscribed.m = make(map[uint64]*subEntry)
		c.SetSubscribeState(10, 100, Subscribed)
		c.receivedLogTailTime.ready.Store(true)
		peer := &service.LogtailClient{}
		c.subscriber.swapClient(peer)
		c.subscriber.setReady()
		sends := 0
		c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, client *service.LogtailClient, id api.TableID) error {
			assert.Same(t, peer, client)
			assert.Equal(t, api.TableID{DbId: 10, TbId: 100}, id)
			sends++
			if sends == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}
		unsubscribe := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { done <- c.UnsubscribeTable(ctx, 0, 10, 100) }()
			synctest.Wait()
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		owner := unsubscribe(ctx)
		follower := unsubscribe(t.Context())
		require.Empty(t, follower, "no request has entered the queue")
		require.True(t, c.IsSubscribed(100), "the sender must release the table lock")

		other, stop := context.WithCancel(t.Context())
		waiter := unsubscribe(other)
		stop()
		require.ErrorIs(t, <-waiter, context.Canceled)
		require.Empty(t, owner)
		cancel()
		require.ErrorIs(t, <-owner, context.Canceled)
		require.ErrorIs(t, <-follower, context.Canceled)
		require.Equal(t, Subscribed, c.subscribed.m[100].state)

		// A successful retry completes admission for subsequent callers
		// even though no ACK has arrived yet.
		require.NoError(t, c.UnsubscribeTable(t.Context(), 0, 10, 100))
		require.NoError(t, c.UnsubscribeTable(t.Context(), 0, 10, 100))
		require.Equal(t, Unsubscribing, c.subscribed.m[100].state)
		require.Equal(t, 2, sends)
	})
}

func TestSubscriptionPollSharesReadLock(t *testing.T) {
	var c PushClient
	ent := &subEntry{state: Subscribing}
	c.subscribed.m = map[uint64]*subEntry{2: ent}
	// Simulate a concurrent logtail reader. Polls of existing records must
	// not queue a writer and block other readers.
	c.subscribed.rw.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ok, state, current, err := c.pollSubscriptionChange(t.Context(), 0, 1, 2, Subscribing, ent)
		assert.NoError(t, err)
		assert.False(t, ok)
		assert.Equal(t, Subscribing, state)
		assert.Same(t, ent, current)
		ok, state, current, err = c.pollSubscriptionChange(t.Context(), 0, 1, 2, Unsubscribing, ent)
		assert.Same(t, ent, current)
		assert.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, Subscribing, state)
	}()
	select {
	case <-done:
		c.subscribed.rw.RUnlock()
	case <-time.After(2 * time.Second):
		c.subscribed.rw.RUnlock()
		<-done
		t.Fatal("polling an existing subscription required a write lock")
	}
}

func TestCanceledSubscriptionPollDoesNotAdoptAnotherRequest(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	for _, tc := range []struct {
		name          string
		waiting, next SubscribeState
	}{
		{"response after replacement", Subscribing, SubRspReceived},
		{"another caller resubscribed", Unsubscribing, Subscribing},
		{"another caller received a response", Unsubscribing, SubRspReceived},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c PushClient
			c.subscribed.m = make(map[uint64]*subEntry)
			c.SetSubscribeState(dbID, tableID, tc.waiting)
			// The ticker already won the select. Cancellation and replacement
			// happen before the poll gets to read the new entry.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			c.SetSubscribeState(dbID, tableID, tc.next)
			changed, _, current, err := c.pollSubscriptionChange(ctx, 0, dbID, tableID, tc.waiting, nil)
			require.ErrorIs(t, err, context.Canceled)
			require.True(t, changed)
			require.Nil(t, current)
			require.False(t, c.subscribed.m[tableID].retrySubscribe)
		})
	}
}

func TestSubscriptionWaitHandsOffOnlyTheObservedResponse(t *testing.T) {
	const dbID, tableID = uint64(10), uint64(100)
	for _, waiting := range []SubscribeState{Subscribing, Unsubscribing} {
		var c PushClient
		c.subscribed.m = make(map[uint64]*subEntry)
		c.SetSubscribeState(dbID, tableID, waiting)
		old := c.subscribed.m[tableID]
		c.subscribed.setTableSubNotExist(dbID, tableID)
		state, response, err := c.waitForSubscriptionChange(t.Context(), 0, dbID, tableID, waiting, old)
		require.NoError(t, err)
		require.Equal(t, SubRspTableNotExist, state)
		require.Same(t, c.subscribed.m[tableID], response)

		// Another waiter can consume the same error and start over first.
		c.subscribed.clearMissingTable(tableID, response)
		c.SetSubscribeState(dbID, tableID, Subscribing)
		replacement := c.subscribed.m[tableID]
		c.subscribed.clearMissingTable(tableID, response)
		require.Same(t, replacement, c.subscribed.m[tableID])
	}
}

func TestSubscriptionLostBeforeSnapshot(t *testing.T) {
	for _, mode := range []string{"replacement", "resubscribe", "cancel", "canceled rejoin", "send failure"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const dbID, tableID = uint64(1000), uint64(100)
				var c PushClient
				c.eng = &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
				c.subscribed.eng = c.eng
				c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived}}
				c.subscriber = newLogTailSubscriber()
				c.subscriber.setReady()
				sends := 0
				c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
					sends++
					if mode == "resubscribe" {
						return nil
					}
					return io.ErrClosedPipe
				}

				// Pause replay at its deferred gate release, after publishing Subscribed.
				gate := make(chan struct{})
				c.checkpointReplay = gate
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var ps *logtailreplay.PartitionState
				var pending bool
				var err error
				done := make(chan struct{})
				go func() {
					defer close(done)
					ps, err = c.subscribeTable(ctx, 0, tableID, "t", dbID, "db", false, nil, &pending)
				}()
				<-gate
				synctest.Wait()
				require.Equal(t, Subscribed, c.subscribed.m[tableID].state)
				c.subscriber.setNotReady()
				delete(c.subscribed.m, tableID)
				delete(c.eng.partitions, [2]uint64{dbID, tableID})
				c.checkpointReplay = nil
				if mode == "canceled rejoin" {
					cancel()
					c.SetSubscribeState(dbID, tableID, SubRspReceived)
					c.subscriber.setReady()
				}
				close(gate)
				synctest.Wait()

				switch mode {
				case "resubscribe":
					c.subscriber.setReady()
					synctest.Wait()
					require.Equal(t, 1, sends)
					c.subscribed.setTableSubRspReceived(dbID, tableID)
					<-done
					require.NoError(t, err)
					require.NotNil(t, ps)
					require.Same(t, c.eng.partitions[[2]uint64{dbID, tableID}].Snapshot(), ps)
					require.False(t, pending)
					require.Equal(t, 1, sends)
				case "replacement":
					part := c.eng.GetOrCreateLatestPart(ctx, 0, dbID, tableID)
					ent := &subEntry{dbID: dbID, state: Subscribed}

					ent.pendingTo.Store(&timestamp.Timestamp{PhysicalTime: 1})
					c.subscribed.m[tableID] = ent
					c.subscriber.setReady()
					<-done
					require.NoError(t, err)
					require.Same(t, part.Snapshot(), ps)
					require.True(t, pending)
					require.Zero(t, sends)
				case "cancel", "canceled rejoin":
					cancel()
					<-done
					require.ErrorIs(t, err, context.Canceled)
					require.Nil(t, ps)
					require.Zero(t, sends)
					if mode == "canceled rejoin" {
						require.False(t, c.subscribed.m[tableID].retrySubscribe)
					}
				case "send failure":
					c.subscriber.setReady()
					<-done
					require.ErrorIs(t, err, io.ErrClosedPipe)
					require.Nil(t, ps)
					require.Equal(t, 1, sends)
					require.Empty(t, c.subscribed.m)
				}
			})
		})
	}
}

func TestCancellationBeforeJoiningExistingAttempt(t *testing.T) {
	var c PushClient
	c.subscribed.m = map[uint64]*subEntry{2: {dbID: 1, state: SubRspReceived}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := c.toSubIfUnsubscribedAttempt(ctx, 0, 1, 2)
	require.ErrorIs(t, err, context.Canceled)
}

func TestConcurrentSubscriptionPollKeepsAttempt(t *testing.T) {
	for _, waiting := range []SubscribeState{Subscribing, Unsubscribing} {
		var c PushClient
		entry := &subEntry{dbID: 1000, state: waiting}
		c.subscribed.m = map[uint64]*subEntry{100: entry}

		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				changed, state, current, err := c.pollSubscriptionChange(t.Context(), 0, 1000, 100, waiting, entry)
				assert.NoError(t, err)
				assert.False(t, changed)
				assert.Equal(t, waiting, state)
				assert.Same(t, entry, current)
			})
		}
		wg.Wait()
	}
}

// newMemoryTestClient returns a client with subscribed tables, by ID, and the
// list of the tables that it unsubscribes.
func newMemoryTestClient(t *testing.T, budget int, lastUsed map[uint64]time.Time) (*PushClient, *[]uint64) {
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	e.config.openTablesBudget = budget
	c := &e.pClient
	c.eng = e
	c.subscribed = subscribedTable{eng: e, m: make(map[uint64]*subEntry)}
	for id, used := range lastUsed {
		ent := &subEntry{dbID: 1000, state: Subscribed}
		ent.lastTs.Store(used.UnixNano())
		c.subscribed.m[id] = ent
		e.GetOrCreateLatestPart(t.Context(), 0, 1000, id)
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	bindMockUnsubscribeToClient(c.subscriber)
	var dropped []uint64
	c.subscriber.sendUnSubscribe = func(_ context.Context, id api.TableID) error {
		dropped = append(dropped, id.TbId)
		return nil
	}
	return c, &dropped
}

func TestUnsubscribeIdleTime(t *testing.T) {
	now := time.Now()
	used := map[uint64]time.Time{
		100: now.Add(-10 * time.Second), 101: now.Add(-time.Minute),
		102: now.Add(-30 * time.Minute), 103: now.Add(-2 * time.Hour),
	}
	for _, tc := range []struct {
		idle time.Duration
		want []uint64
	}{
		{0, []uint64{103}},
		{10 * time.Minute, []uint64{102, 103}},
		{4 * time.Hour, nil},
		{time.Second, []uint64{101, 102, 103}}, // the minimum is 30 seconds
	} {
		c, dropped := newMemoryTestClient(t, 0, used)
		WithUnsubscribeIdleTime(tc.idle)(c.eng)
		c.doGCUnusedTable(t.Context())
		require.ElementsMatch(t, tc.want, *dropped, tc.idle)
	}
}

func TestUnsubscribeByMemoryBudget(t *testing.T) {
	size := logtailreplay.NewPartitionState("", false, 0, false).ApproxMemory()
	now := time.Now()
	idle := map[uint64]time.Time{}
	for i := range uint64(16) {
		idle[100+i] = now.Add(-time.Duration(i+1) * time.Minute)
	}
	for _, tc := range []struct {
		name     string
		budget   int
		lastUsed map[uint64]time.Time
		want     []uint64
	}{
		{"no limit", 0, idle, nil},
		{"all fit", 16 * size, idle, nil},
		// 7/8 of the budget are 7 tables.
		{"least recently used", 8 * size, idle, []uint64{107, 108, 109, 110, 111, 112, 113, 114, 115}},
		{"used just now", size, map[uint64]time.Time{100: now, 101: now, 102: now.Add(-time.Minute)}, []uint64{102}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, dropped := newMemoryTestClient(t, tc.budget, tc.lastUsed)
			c.doGCUnusedTable(t.Context())
			require.ElementsMatch(t, tc.want, *dropped)
		})
	}
}

func TestSubscribeForJobIsNoUse(t *testing.T) {
	used := time.Now().Add(-10 * time.Minute)
	c, dropped := newMemoryTestClient(t, 0, map[uint64]time.Time{100: used})

	// A table that queries use keeps its access time.
	ps, err := c.subscribeForJob(t.Context(), 0, 100, "t100", 1000, "db")
	require.NoError(t, err)
	require.NotNil(t, ps)
	require.Equal(t, used.UnixNano(), c.subscribed.m[100].lastTs.Load())

	// Only the job needs the table: the next sweep drops it.
	subscribe := func(id uint64) {
		c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
			c.subscribed.setTableSubRspReceived(1000, id)
			return nil
		}
		ps, err = c.subscribeForJob(t.Context(), 0, id, "t", 1000, "db")
		require.NoError(t, err)
		require.NotNil(t, ps)
	}
	subscribe(101)
	c.doGCUnusedTable(t.Context())
	require.Equal(t, []uint64{101}, *dropped)

	// Unless a query uses it in the meantime.
	subscribe(102)
	_, err = c.toSubscribeTable(t.Context(), 0, 102, "t", 1000, "db")
	require.NoError(t, err)
	c.doGCUnusedTable(t.Context())
	require.Equal(t, []uint64{101}, *dropped)
}

// A job and queries can share a subscription in each of its states. Only the
// queries may change the access time.
func TestSubscribeForJobKeepsAccessTimeOfQueries(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	job := func(c *PushClient) {
		ps, err := c.subscribeForJob(t.Context(), 0, tableID, "t", dbID, "db")
		require.NoError(t, err)
		require.NotNil(t, ps)
	}
	query := func(c *PushClient) {
		ps, err := c.toSubscribeTable(t.Context(), 0, tableID, "t", dbID, "db")
		require.NoError(t, err)
		require.NotNil(t, ps)
	}
	respond := func(c *PushClient) { c.subscribed.setTableSubRspReceived(dbID, tableID) }

	t.Run("query uses the table while the job subscribes it", func(t *testing.T) {
		c, dropped := newMemoryTestClient(t, 0, nil)
		var used int64
		c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
			respond(c)
			query(c)
			used = c.subscribed.m[tableID].lastTs.Load()
			return nil
		}
		job(c)
		require.Positive(t, used)
		require.Equal(t, used, c.subscribed.m[tableID].lastTs.Load())
		c.doGCUnusedTable(t.Context())
		require.Empty(t, *dropped)
	})

	t.Run("job completes the subscription of a query", func(t *testing.T) {
		used := time.Now().Add(-10 * time.Minute)
		c, _ := newMemoryTestClient(t, 0, map[uint64]time.Time{tableID: used})
		ent := c.subscribed.m[tableID]
		ent.state = Subscribing
		respond(c)
		job(c)
		require.Equal(t, Subscribed, ent.state)
		require.Equal(t, used.UnixNano(), ent.lastTs.Load())

		// A repeated response replaces the entry.
		respond(c)
		job(c)
		require.NotSame(t, ent, c.subscribed.m[tableID])
		require.Equal(t, used.UnixNano(), c.subscribed.m[tableID].lastTs.Load())
	})

	t.Run("query that waits for the subscription of a job is a use", func(t *testing.T) {
		c, _ := newMemoryTestClient(t, 0, nil)
		ent := &subEntry{dbID: dbID, state: Subscribing}
		c.subscribed.m[tableID] = ent
		done := make(chan error, 1)
		go func() {
			_, err := c.toSubscribeTable(t.Context(), 0, tableID, "t", dbID, "db")
			done <- err
		}()
		require.Eventually(t, func() bool { return ent.lastTs.Load() > 0 }, 10*time.Second, time.Millisecond)
		respond(c)
		require.NoError(t, <-done)
	})
}
