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
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	mock_morpc "github.com/matrixorigin/matrixone/pkg/common/morpc/mock_morpc"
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
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
)

type observedDoneContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *observedDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestCheckPeerReadBarrierReady(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := mock_morpc.NewMockStream(ctrl)
	stream.EXPECT().Receive().Return(make(chan morpc.Message), nil)
	stream.EXPECT().Close(true).AnyTimes().Return(nil)
	peer, err := service.NewLogtailClient(t.Context(), stream)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	c := &PushClient{subscriber: newLogTailSubscriber()}
	c.subscriber.swapClient(peer)
	c.subscriber.setReady()
	c.receivedLogTailTime.ready.Store(true)
	require.NoError(t, c.checkPeerReadBarrierReady(t.Context(), peer))
	c.mu.paused = true
	require.Error(t, c.checkPeerReadBarrierReady(t.Context(), peer))
	c.mu.paused = false
	c.receivedLogTailTime.ready.Store(false)
	require.Error(t, c.checkPeerReadBarrierReady(t.Context(), peer))
	c.receivedLogTailTime.ready.Store(true)
	c.subscriber.setNotReady()
	require.Error(t, c.checkPeerReadBarrierReady(t.Context(), peer))
	c.subscriber.setReady()
	c.subscriber.swapClient(nil)
	require.Error(t, c.checkPeerReadBarrierReady(t.Context(), peer))
	c.subscriber.swapClient(peer)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, c.checkPeerReadBarrierReady(canceled, peer), context.Canceled)
	require.NoError(t, peer.Close())
	require.Error(t, c.checkPeerReadBarrierReady(t.Context(), peer))
}

// waitReadyClient checks Err under the subscriber lock, allowing a test to
// replace the peer immediately after its lookup has captured the old client.
type indexPeerLookupContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *indexPeerLookupContext) Err() error {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Err()
}

func TestAcquirePeerLogtailReadBarrierUsesCapturedPeer(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := mock_morpc.NewMockStream(ctrl)
	recvC := make(chan morpc.Message, 4)
	stream.EXPECT().Receive().Return(recvC, nil)
	stream.EXPECT().ID().AnyTimes().Return(uint64(1))
	stream.EXPECT().Close(true).AnyTimes().Return(nil)
	frontier := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	var failSend atomic.Bool
	encode := func(response *service.LogtailResponse) (*service.LogtailResponseSegment, error) {
		payload, err := response.Marshal()
		if err != nil {
			return nil, err
		}
		return &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload}}, nil
	}
	stream.EXPECT().Send(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, message morpc.Message) error {
		if failSend.Load() {
			return moerr.NewInternalErrorNoCtx("injected barrier send failure")
		}
		id := message.(*service.LogtailRequest).GetReadBarrier().BarrierId
		segment, err := encode(&service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{Response: &logtail.LogtailResponse_ReadBarrierResponse{ReadBarrierResponse: &logtail.ReadBarrierResponse{BarrierId: id, Timestamp: &frontier}}}})
		if err == nil {
			recvC <- segment
		}
		return err
	})
	peer, err := service.NewLogtailClient(t.Context(), stream)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	sub, err := encode(&service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{Response: &logtail.LogtailResponse_SubscribeResponse{SubscribeResponse: &logtail.SubscribeResponse{SupportsReadBarrier: true}}}})
	require.NoError(t, err)
	recvC <- sub
	_, err = peer.Receive(t.Context())
	require.NoError(t, err)
	recvCtx, stopRecv := context.WithCancel(t.Context())
	recvDone := make(chan error, 1)
	go func() { _, e := peer.Receive(recvCtx); recvDone <- e }()
	defer func() { stopRecv(); <-recvDone }()
	c := &PushClient{subscriber: newLogTailSubscriber()}
	c.subscriber.swapClient(peer)
	c.subscriber.setReady()
	c.receivedLogTailTime.ready.Store(true)
	c.timestampWaiter = &barrierTimestampWaiter{get: func(_ context.Context, target timestamp.Timestamp) (timestamp.Timestamp, error) {
		assert.Equal(t, frontier, target)
		return target.Next(), nil
	}}
	got, supported, err := c.AcquirePeerLogtailReadBarrier(t.Context())
	require.NoError(t, err)
	require.True(t, supported)
	require.Equal(t, frontier, got)

	// An unadvertised response must not survive replacement by a new peer.
	oldStream := mock_morpc.NewMockStream(ctrl)
	oldResponses := make(chan morpc.Message, 1)
	oldStream.EXPECT().Receive().Return(oldResponses, nil)
	oldStream.EXPECT().Close(true).AnyTimes().Return(nil)
	oldPeer, err := service.NewLogtailClient(t.Context(), oldStream)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, oldPeer.Close()) })
	c.subscriber.swapClient(oldPeer)
	lookupCtx := &indexPeerLookupContext{Context: t.Context(), entered: make(chan struct{})}
	type result struct {
		supported bool
		err       error
	}
	done := make(chan result, 1)
	go func() { _, ok, e := c.AcquirePeerLogtailReadBarrier(lookupCtx); done <- result{ok, e} }()
	select {
	case <-lookupCtx.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("old peer was not captured")
	}
	c.subscriber.swapClient(peer)
	oldSubscription, err := encode(&service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
		Response: &logtail.LogtailResponse_SubscribeResponse{SubscribeResponse: &logtail.SubscribeResponse{}},
	}})
	require.NoError(t, err)
	oldResponses <- oldSubscription
	_, err = oldPeer.Receive(t.Context())
	require.NoError(t, err)
	select {
	case result := <-done:
		require.False(t, result.supported)
		require.Error(t, result.err, "a replaced peer cannot select legacy behavior")
	case <-time.After(5 * time.Second):
		t.Fatal("old peer negotiation did not finish")
	}
	got, supported, err = c.AcquirePeerLogtailReadBarrier(t.Context())
	require.NoError(t, err)
	require.True(t, supported)
	require.Equal(t, frontier, got)

	entered := make(chan struct{})
	release := make(chan struct{})
	c.timestampWaiter = &barrierTimestampWaiter{get: func(ctx context.Context, target timestamp.Timestamp) (timestamp.Timestamp, error) {
		close(entered)
		select {
		case <-release:
			return target.Next(), nil
		case <-ctx.Done():
			return timestamp.Timestamp{}, ctx.Err()
		}
	}}
	done = make(chan result, 1)
	go func() { _, supported, e := c.AcquirePeerLogtailReadBarrier(t.Context()); done <- result{supported, e} }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("barrier did not reach the waiter")
	}
	c.subscriber.swapClient(nil)
	close(release)
	select {
	case got := <-done:
		require.True(t, got.supported)
		require.Error(t, got.err)
	case <-time.After(5 * time.Second):
		t.Fatal("barrier did not observe peer replacement")
	}

	c.subscriber.swapClient(peer)
	failSend.Store(true)
	_, supported, err = c.AcquirePeerLogtailReadBarrier(t.Context())
	require.True(t, supported, "a failed supported barrier must not select the legacy fallback")
	require.Error(t, err)
}

func TestAcquirePeerLogtailReadBarrierDoesNotSendToOldTN(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := mock_morpc.NewMockStream(ctrl)
	recvC := make(chan morpc.Message, 1)
	stream.EXPECT().Receive().Return(recvC, nil)
	stream.EXPECT().Close(true).AnyTimes().Return(nil)
	peer, err := service.NewLogtailClient(t.Context(), stream)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	response := &service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
		Response: &logtail.LogtailResponse_SubscribeResponse{
			SubscribeResponse: &logtail.SubscribeResponse{},
		},
	}}
	payload, err := response.Marshal()
	require.NoError(t, err)
	recvC <- &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{
		MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload,
	}}
	_, err = peer.Receive(t.Context())
	require.NoError(t, err)

	c := &PushClient{subscriber: newLogTailSubscriber()}
	c.subscriber.swapClient(peer)
	c.subscriber.setReady()
	c.receivedLogTailTime.ready.Store(true)
	_, supported, err := c.AcquirePeerLogtailReadBarrier(t.Context())
	require.NoError(t, err)
	require.False(t, supported)
	// The mock has no Send expectation: any barrier sent to the old peer fails the test.
}

/*
func mockLogtail(table api.TableID, ts timestamp.Timestamp) logtail.TableLogtail {
	return logtail.TableLogtail{
		CkpLocation: "",
		Table:       &table,
		Ts:          &ts,
		Commands: []api.Entry{
			{
				DatabaseId:   table.DbId,
				TableId:      table.TbId,
				TableName:    table.TbName,
				DatabaseName: table.DbName,
			},
		},
	}
}

type logtailer struct {
	tables []api.TableID
}

func mockLocktailer(tables ...api.TableID) taelogtail.Logtailer {
	return &logtailer{
		tables: tables,
	}
}

func (m *logtailer) RangeLogtail(
	ctx context.Context, from, to timestamp.Timestamp,
) ([]logtail.TableLogtail, []func(), error) {
	tails := make([]logtail.TableLogtail, 0, len(m.tables))
	for _, table := range m.tables {
		tails = append(tails, mockLogtail(table, to))
	}
	return tails, nil, nil
}

func (m *logtailer) RegisterCallback(cb func(from, to timestamp.Timestamp, closeCB func(), tails ...logtail.TableLogtail) error) {
}

func (m *logtailer) ReadBarrier(context.Context) (timestamp.Timestamp, error) {
	frontier, _ := m.Now()
	return frontier, nil
}

func (m *logtailer) TableLogtail(
	ctx context.Context, table api.TableID, from, to timestamp.Timestamp,
) (logtail.TableLogtail, func(), error) {
	for _, t := range m.tables {
		if t.String() == table.String() {
			return mockLogtail(table, to), nil, nil
		}
	}
	table.DbName = "d1"
	table.TbName = "t2"
	return logtail.TableLogtail{
		CkpLocation: "",
		Table:       &table,
		Ts:          &to,
		Commands: []api.Entry{
			{
				DatabaseId:   table.DbId,
				TableId:      table.TbId,
				TableName:    table.TbName,
				DatabaseName: table.DbName,
			},
		},
	}, nil, nil
}

func (m *logtailer) Now() (timestamp.Timestamp, timestamp.Timestamp) {
	panic("not implemented")
}

func startLogtailServer(
	t *testing.T, address string, rt runtime.Runtime, tables ...api.TableID,
) func() {
	logtailer := mockLocktailer(tables...)

	// construct logtail server
	logtailServer, err := service.NewLogtailServer(
		address, options.NewDefaultLogtailServerCfg(), logtailer, rt, nil,
		service.WithServerCollectInterval(20*time.Millisecond),
		service.WithServerSendTimeout(5*time.Second),
		service.WithServerEnableChecksum(true),
		service.WithServerMaxMessageSize(32+7),
	)
	require.NoError(t, err)

	// start logtail server
	err = logtailServer.Start()
	require.NoError(t, err)

	// generate incremental logtail
	go func() {
		from := timestamp.Timestamp{}

		for {
			now, _ := rt.Clock().Now()

			tails := make([]logtail.TableLogtail, 0, len(tables))
			for _, table := range tables {
				tails = append(tails, mockLogtail(table, now))
			}

			err := logtailServer.NotifyLogtail(from, now, nil, tails...)
			if err != nil {
				return
			}
			from = now

			time.Sleep(10 * time.Millisecond)
		}
	}()

	stop := func() {
		err := logtailServer.Close()
		require.NoError(t, err)
	}
	return stop
}

func runTestWithLogTailServer(t *testing.T, test func(ctx context.Context, e *Engine)) {
	defer leaktest.AfterTest(t)()
	tempDir := os.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sid := "s1"
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(sid, rt)

	serverAddr := fmt.Sprintf("unix://%s/%d.sock", tempDir, time.Now().Nanosecond())
	assert.NoError(t, os.RemoveAll(serverAddr))
	clusterClient := &testHAKeeperClient{}
	clusterClient.addTN(log.NormalState, "tn1", serverAddr)

	cluster := clusterservice.NewMOCluster(
		sid,
		clusterClient,
		time.Hour,
	)
	defer cluster.Close()
	cluster.ForceRefresh(true)
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	lk := lockservice.NewLockService(lockservice.Config{
		ServiceID: sid,
	})
	defer lk.Close()
	rt.SetGlobalVariables(runtime.LockService, lk)
	mp, err := mpool.NewMPool(sid, 1024*1024, 0)
	catalog.SetupDefines(sid)
	assert.NoError(t, err)
	sender, err := rpc.NewSender(rpc.Config{}, rt)
	require.NoError(t, err)
	cli := client.NewTxnClient(sid, sender)
	defer cli.Close()
	e := New(
		ctx,
		sid,
		mp,
		nil,
		cli,
		nil,
		nil,
		4,
	)
	e.skipConsume = true
	defer e.Close()

	colexec.NewServer("")

	stop := startLogtailServer(t, serverAddr, rt)
	defer stop()

	tw := client.NewTimestampWaiter(runtime.ServiceRuntime(sid).Logger())
	defer tw.Close()
	assert.NoError(t, e.InitLogTailPushModel(ctx, tw))
	defer e.PushClient().Disconnect()
	test(ctx, e)
}
*/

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

	// A callback can replace itself; notification must not retain the lock.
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

type barrierTimestampWaiter struct {
	get func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error)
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

	c.invalidateReadContinuity()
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

func TestAcquirePeerTableReadSnapshotWaitsForActualApply(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := mock_morpc.NewMockStream(ctrl)
	recvC := make(chan morpc.Message, 4)
	stream.EXPECT().Receive().Return(recvC, nil)
	stream.EXPECT().ID().AnyTimes().Return(uint64(1))
	stream.EXPECT().Close(true).AnyTimes().Return(nil)
	frontier := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 2}
	table := api.TableID{DbId: 1, TbId: 2, AccId: 3, DbName: "mo_catalog", TbName: "mo_mysql_compatibility_mode"}
	requestSent := make(chan struct{}, 1)
	encode := func(response *service.LogtailResponse) (*service.LogtailResponseSegment, error) {
		payload, err := response.Marshal()
		if err != nil {
			return nil, err
		}
		return &service.LogtailResponseSegment{MessageSegment: logtail.MessageSegment{MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 1, Payload: payload}}, nil
	}
	stream.EXPECT().Send(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, message morpc.Message) error {
		request := message.(*service.LogtailRequest).GetReadBarrier()
		if request == nil || request.GetTableReadTarget() == nil {
			return fmt.Errorf("expected table read target request")
		}
		if got := request.GetTableReadTarget(); got.DbId != table.DbId || got.TbId != table.TbId || got.AccId != table.AccId {
			return fmt.Errorf("unexpected table read target: %+v", got)
		}
		response, err := encode(&service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
			Response: &logtail.LogtailResponse_ReadBarrierResponse{ReadBarrierResponse: &logtail.ReadBarrierResponse{
				BarrierId: request.BarrierId, Timestamp: &frontier,
			}},
		}})
		if err != nil {
			return err
		}
		recvC <- response
		requestSent <- struct{}{}
		return nil
	})
	peer, err := service.NewLogtailClient(t.Context(), stream)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	sub, err := encode(&service.LogtailResponse{LogtailResponse: logtail.LogtailResponse{
		Response: &logtail.LogtailResponse_SubscribeResponse{SubscribeResponse: &logtail.SubscribeResponse{
			SupportsReadBarrier: true, SupportsTableReadTarget: true,
		}},
	}})
	require.NoError(t, err)
	recvC <- sub
	_, err = peer.Receive(t.Context())
	require.NoError(t, err)
	recvCtx, stopRecv := context.WithCancel(t.Context())
	recvDone := make(chan error, 1)
	go func() {
		for {
			_, recvErr := peer.Receive(recvCtx)
			if recvErr != nil {
				recvDone <- recvErr
				return
			}
		}
	}()
	defer func() { stopRecv(); <-recvDone }()

	client := &PushClient{
		subscriber:      newLogTailSubscriber(),
		timestampWaiter: &barrierTimestampWaiter{get: func(_ context.Context, target timestamp.Timestamp) (timestamp.Timestamp, error) { return target, nil }},
	}
	client.replayVersion.Store(nextReplayVersion.Add(1))
	expectedGeneration := client.replayVersion.Load()
	client.subscriber.swapClient(peer)
	client.subscriber.setReady()
	client.receivedLogTailTime.tList = make([]atomic.Value, consumerNumber+1)
	for i := range client.receivedLogTailTime.tList {
		client.receivedLogTailTime.tList[i].Store(frontier.Prev())
	}
	client.receivedLogTailTime.timestampWaiter = client.timestampWaiter
	client.receivedLogTailTime.ready.Store(true)
	type result struct {
		snapshot   timestamp.Timestamp
		generation uint64
		supported  bool
		err        error
	}
	done := make(chan result, 1)
	go func() {
		snapshot, generation, supported, acquireErr := client.AcquirePeerTableReadSnapshot(t.Context(), table, timestamp.Timestamp{})
		done <- result{snapshot: snapshot, generation: generation, supported: supported, err: acquireErr}
	}()
	select {
	case <-requestSent:
	case <-time.After(5 * time.Second):
		t.Fatal("table target request was not sent")
	}
	require.Eventually(t, func() bool {
		return client.receivedLogTailTime.progressWaiters.Load() > 0
	}, 5*time.Second, time.Millisecond)
	select {
	case got := <-done:
		t.Fatalf("returned before target logtail was applied: %+v", got)
	default:
	}
	for i := range client.receivedLogTailTime.tList {
		client.receivedLogTailTime.updateTimestamp(i, frontier, time.Now())
	}
	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.True(t, got.supported)
		require.Equal(t, expectedGeneration, got.generation)
		require.Equal(t, frontier.Next(), got.snapshot)
	case <-time.After(5 * time.Second):
		t.Fatal("did not finish after applying target logtail")
	}

	for i := range client.receivedLogTailTime.tList {
		client.receivedLogTailTime.tList[i].Store(frontier.Prev())
	}
	done = make(chan result, 1)
	go func() {
		snapshot, generation, supported, acquireErr := client.AcquirePeerTableReadSnapshot(t.Context(), table, timestamp.Timestamp{})
		done <- result{snapshot: snapshot, generation: generation, supported: supported, err: acquireErr}
	}()
	select {
	case <-requestSent:
	case <-time.After(5 * time.Second):
		t.Fatal("second table target request was not sent")
	}
	client.invalidateReadContinuity()
	select {
	case got := <-done:
		require.Error(t, got.err, "replay reset must release a wait tied to the previous generation")
	case <-time.After(5 * time.Second):
		t.Fatal("replay reset did not release the table target wait")
	}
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
		ok, state, current, created, err := c.isNotSubscribingAttempt(t.Context(), 1, 2)
		assert.NoError(t, err)
		assert.False(t, ok)
		assert.Equal(t, Subscribing, state)
		assert.Same(t, ent, current)
		assert.False(t, created)
		ok, state, err = c.isNotUnsubscribing(t.Context(), 1, 2)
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
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		clusterClient.addTN(log.NormalState, "tn1", "a")
		moc.ForceRefresh(true)
		assert.Equal(t, "a", e.getLogTailServiceAddr())
	})

	t.Run("ok2", func(t *testing.T) {
		clusterClient := &testHAKeeperClient{}
		moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		go func() {
			time.Sleep(time.Millisecond * 50)
			clusterClient.addTN(log.NormalState, "tn1", "a")
			moc.ForceRefresh(true)
		}()
		assert.Equal(t, "a", e.getLogTailServiceAddr())
	})

	t.Run("fail, empty addr", func(t *testing.T) {
		orig := defaultGetLogTailAddrTimeoutDuration
		defaultGetLogTailAddrTimeoutDuration = time.Millisecond * 50
		defer func() {
			defaultGetLogTailAddrTimeoutDuration = orig
		}()
		clusterClient := &testHAKeeperClient{}
		moc := clusterservice.NewMOCluster("", clusterClient, time.Hour)
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		clusterClient.addTN(log.NormalState, "tn1", "")
		moc.ForceRefresh(true)
		assert.Panics(t, func() {
			e.getLogTailServiceAddr()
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
		runtime.ServiceRuntime("").SetGlobalVariables(
			runtime.ClusterService,
			moc,
		)
		assert.Panics(t, func() {
			e.getLogTailServiceAddr()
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
		waitServerReady(remoteAddr)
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
		waitServerReady(remoteAddr)
		c <- struct{}{}
	})

	t.Run("fail", func(t *testing.T) {
		defaultDialServerInterval = time.Millisecond * 30
		defaultServerTimeout = time.Millisecond * 500
		remoteAddr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
		assert.NoError(t, os.RemoveAll(remoteAddr))
		assert.Panics(t, func() {
			waitServerReady(remoteAddr)
		})
	})
}

/*
func TestPushClient_UnsubscribeTable(t *testing.T) {
	runTestWithLogTailServer(t, func(ctx context.Context, e *Engine) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pClient := e.PushClient()
		assert.NoError(t, pClient.subscriber.waitReady(ctx))
		e.PushClient().UnsubscribeTable(ctx, 1, 2)
		time.Sleep(time.Second * 2)
	})
}
*/

func TestPushClient_UnusedTableGCTicker(t *testing.T) {
	orig := unsubscribeProcessTicker
	unsubscribeProcessTicker = time.Millisecond
	defer func() {
		unsubscribeProcessTicker = orig
	}()
	t.Run("subscriber nil", func(t *testing.T) {
		var c PushClient
		ctx, cancel := context.WithCancel(context.Background())
		done := startTickerForTest(t, func() {
			c.unusedTableGCTicker(ctx)
		})
		time.Sleep(time.Millisecond * 10)
		cancel()
		waitTickerStopped(t, done)
	})

	t.Run("context done", func(t *testing.T) {
		var c PushClient
		c.subscriber = &logTailSubscriber{}
		ctx, cancel := context.WithCancel(context.Background())
		done := startTickerForTest(t, func() {
			c.unusedTableGCTicker(ctx)
		})
		time.Sleep(time.Millisecond * 10)
		cancel()
		waitTickerStopped(t, done)
	})
}

func TestPushClient_DoGCUnusedTable(t *testing.T) {
	initFn := func(ctx context.Context, c *PushClient) {
		c.eng = &Engine{}
		c.eng.globalStats = NewGlobalStats(ctx, c.eng, nil)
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
		c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		time.Sleep(time.Millisecond * 10)
		cancel()
		waitTickerStopped(t, done)
	})

	t.Run("context done", func(t *testing.T) {
		var c PushClient
		c.subscriber = &logTailSubscriber{}
		ctx, cancel := context.WithCancel(context.Background())

		done := startPStateGCTicker(t, &c, ctx)

		time.Sleep(time.Millisecond * 10)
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
		Attrs: []string{"varchar_column"},
	}
	rowBatch.SetRowCount(3)
	ibat, err := fillRandomRowidAndZeroTs(rowBatch, m)
	assert.NoError(t, err)
	state.HandleRowsInsert(ctx, ibat, 0, packer, m)
	assert.Equal(t, 3, state.ApproxInMemRows())
	state.UpdateDuration(types.BuildTS(10, 10), types.MaxTs())
	c.eng.partitions[[2]uint64{200, 300}] = ps
	before, _ := state.ContentVersion()
	c.doGCPartitionState(ctx, c.eng)
	current := ps.Snapshot()
	after, _ := current.ContentVersion()
	assert.Equal(t, before+1, after)
	assert.Equal(t, 3, current.ApproxInMemRows())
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
	e := New(
		ctx,
		sid,
		mp,
		nil,
		cli,
		nil,
		nil,
		4,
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

	// Reconnect cleared the table. Only the outer loop can retry after
	// releasing the replay gate.
	state, err = c.loadAndConsumeLatestCkp(ctx, 0, 21, "table21", 21, "db21")
	require.NoError(t, err)
	require.Equal(t, Unsubscribed, state)
	require.Empty(t, c.checkpointReplay)

	// Test Case 3: Table exists but has other state (Unsubscribing)
	dbID3, tableID3 := uint64(3), uint64(3)
	c.SetSubscribeState(dbID3, tableID3, Unsubscribing)
	state, err = c.loadAndConsumeLatestCkp(ctx, 0, tableID3, "table3", dbID3, "db3")
	assert.NoError(t, err)
	assert.Equal(t, Unsubscribing, state)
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
		globalStats: &GlobalStats{tailC: make(chan *logtail.TableLogtail, 8)},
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
		Vecs:  []*vector.Vector{testutil.MakeVarcharVector([]string{"a"}, nil, mp)},
		Attrs: []string{"pk"},
	}
	t.Cleanup(func() { rowBatch.Clean(mp) })
	rowBatch.SetRowCount(1)
	rows, err := fillRandomRowidAndZeroTs(rowBatch, mp)
	require.NoError(t, err)

	recRoutines := newTestRoutineControllers(8)
	to := timestamp.Timestamp{PhysicalTime: 200, LogicalTime: 1}
	response := &logtail.UpdateResponse{
		To: &to,
		LogtailList: []logtail.TableLogtail{
			{Table: &api.TableID{DbId: 10, TbId: 101, DbName: "db", TbName: "t1"},
				Commands: []api.Entry{{EntryType: api.Entry_Insert, TableId: 101, TableName: "t1", Bat: rows}}},
			{Table: &api.TableID{DbId: 10, TbId: 105, DbName: "db", TbName: "t2"},
				Commands: []api.Entry{{EntryType: api.Entry_Insert, TableId: 105, TableName: "t2", Bat: rows}}},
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

func TestAppliedSnapshotWaitsForReplayDuringSubscription(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctrl := gomock.NewController(t)
	stream := mock_morpc.NewMockStream(ctrl)
	stream.EXPECT().Receive().Return(make(chan morpc.Message), nil)
	stream.EXPECT().Close(true).AnyTimes().Return(nil)
	peer, err := service.NewLogtailClient(ctx, stream)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peer.Close()) })

	replayed := timestamp.Timestamp{PhysicalTime: 100}
	update := timestamp.Timestamp{PhysicalTime: 150}
	oldWatermark := timestamp.Timestamp{PhysicalTime: 200}
	waiter := client.NewTimestampWaiter(runtime.GetLogger(""))
	defer waiter.Close()
	waiter.NotifyLatestCommitTS(oldWatermark)
	e := &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: &GlobalStats{tailC: make(chan *logtail.TableLogtail, 8)},
		skipConsume: true,
	}
	c := &e.pClient
	c.eng = e
	c.subscriber = newLogTailSubscriber()
	c.subscriber.swapClient(peer)
	c.subscriber.setReady()
	c.subscribed = subscribedTable{eng: e, m: make(map[uint64]*subEntry)}
	c.receivedLogTailTime.initLogTailTimestamp(waiter)
	for i := range c.receivedLogTailTime.tList {
		c.receivedLogTailTime.tList[i].Store(replayed)
	}
	c.replayVersion.Store(nextReplayVersion.Add(1))
	c.receivedLogTailTime.ready.Store(true)

	part := e.GetOrCreateLatestPart(ctx, 0, 10, 42)
	state, publish := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	state.UpdateAppliedTo(types.TimestampToTS(replayed))
	state.RecordContentChange(types.TimestampToTS(replayed))
	publish()
	c.subscribed.setTableSubRspReceived(10, 42)
	routines := newTestRoutineControllers(4)
	table := &api.TableID{DbId: 10, TbId: 42, DbName: "db", TbName: "policy"}
	require.NoError(t, dispatchUpdateResponse(ctx, e, &logtail.UpdateResponse{
		To: &update,
		LogtailList: []logtail.TableLogtail{{
			Table: table, Commands: []api.Entry{{}},
		}},
	}, routines, time.Now()))
	// Subscription completion can occur after dispatch but before the queued
	// update is applied. The old transaction waiter is already ahead of both.
	c.subscribed.setTableSubscribed(10, 42)
	oldSnapshot, err := waiter.GetTimestamp(ctx, update)
	require.NoError(t, err)
	require.Equal(t, oldWatermark.Next(), oldSnapshot)
	dependencies := []engine.TableContentDependency{{DatabaseID: 10, TableID: 42}}
	var before, after [1]engine.TableContentVersion
	require.True(t, e.ReadTableContentVersions(ctx, replayed.Next(), dependencies, before[:]))

	done := make(chan struct {
		snapshot timestamp.Timestamp
		err      error
	}, 1)
	go func() {
		snapshot, waitErr := c.WaitLogtailAppliedSnapshot(ctx, oldWatermark)
		done <- struct {
			snapshot timestamp.Timestamp
			err      error
		}{snapshot, waitErr}
	}()
	require.Eventually(t, func() bool { return c.receivedLogTailTime.progressWaiters.Load() > 0 }, 5*time.Second, time.Millisecond)
	select {
	case result := <-done:
		t.Fatalf("returned before current replay applied the update: %+v", result)
	default:
	}
	require.NoError(t, dispatchUpdateResponse(ctx, e, &logtail.UpdateResponse{To: &oldWatermark}, routines, time.Now()))
	for _, routine := range routines {
		for len(routine.signalChan) > 0 {
			require.NoError(t, (<-routine.signalChan).action(ctx, e, routine))
		}
	}
	select {
	case result := <-done:
		require.NoError(t, result.err)
		require.Equal(t, oldWatermark.Next(), result.snapshot)
		require.True(t, e.ReadTableContentVersions(ctx, result.snapshot, dependencies, after[:]))
		require.NotEqual(t, before[0].Revision, after[0].Revision)
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not observe applied replay")
	}

	go func() {
		snapshot, waitErr := c.WaitLogtailAppliedSnapshot(ctx, oldWatermark.Next())
		done <- struct {
			snapshot timestamp.Timestamp
			err      error
		}{snapshot, waitErr}
	}()
	require.Eventually(t, func() bool { return c.receivedLogTailTime.progressWaiters.Load() > 0 }, 5*time.Second, time.Millisecond)
	c.invalidateReadContinuity()
	select {
	case result := <-done:
		require.Error(t, result.err, "a reset must invalidate the in-flight snapshot")
		require.True(t, result.snapshot.IsEmpty())
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot wait did not observe replay reset")
	}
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
		globalStats: &GlobalStats{tailC: make(chan *logtail.TableLogtail, 8)},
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

func TestSubscriptionLogObservationTime(t *testing.T) {
	cfg := logutil.GetDefaultConfig()
	cfg.DisableLog = true
	restore := logutil.SetupMOLoggerForTest(&cfg)
	t.Cleanup(func() { require.True(t, restore()) })

	service := t.Name()
	s := &subscribedTable{eng: &Engine{service: service}, m: make(map[uint64]*subEntry)}
	report := logutil.GetReportZapFunc()
	t.Cleanup(func() { logutil.SetLogReporter(&logutil.TraceReporter{ReportZap: report}) })
	var received atomic.Int64
	logutil.SetLogReporter(&logutil.TraceReporter{
		ReportZap: func(enc zapcore.Encoder, entry zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
			if entry.Message == "logtail.consumer.set.table.sub.rsp.received" {
				for _, field := range fields {
					if field.Key == "service" && field.String == service && s.rw.TryLock() {
						s.rw.Unlock()
						received.Store(entry.Time.UnixNano())
					}
				}
			}
			return report(enc, entry, fields)
		},
	})
	s.setTableSubRspReceived(10, 42)
	require.NotZero(t, received.Load(), "the sink must run outside the subscription lock")
	require.Equal(t, s.m[42].lastTs.Load(), received.Load())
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

// ======================================================================// Tests for subscribedTable with RWMutex and atomic timestamp (Solution E)
// ======================================================================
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	// Track unsubscribe calls
	var unsubCalls sync.Map
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var unsubCalled atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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

// Repeated missing-table responses must clear only their own subscription.
// The engine integration test covers real RPC responses separately.
func TestMissingTableSubscriptionCleanupRepeated(t *testing.T) {
	const dbID, validID, missingID = uint64(100), uint64(1), uint64(2)
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.SetSubscribeState(dbID, validID, Subscribed)
	for i := 0; i < 1000; i++ {
		c.SetSubscribeState(dbID, missingID, SubRspTableNotExist)
		err := c.TryToSubscribeTable(context.Background(), 0, dbID, missingID, "db", "missing")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "iteration %d: %v", i, err)
		c.subscribed.rw.RLock()
		_, exists := c.subscribed.m[missingID]
		valid := c.subscribed.m[validID]
		c.subscribed.rw.RUnlock()
		require.False(t, exists, "iteration %d must clear the missing table", i)
		require.NotNil(t, valid)
		require.Equal(t, Subscribed, valid.state)
	}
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var unsubCalled atomic.Bool
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var unsubCalled atomic.Bool
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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

// ======================================================================// Additional tests for edge cases and complex concurrent scenarios
// ======================================================================
// TestGC_ConcurrentWithSubscribe tests GC running while new subscriptions are being added
func TestGC_ConcurrentWithSubscribe(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var gcCount atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var gcCalled atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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

// TestGC_FailedUnsubscribe tests GC behavior when unsubscribe fails
func TestGC_FailedUnsubscribe(t *testing.T) {
	ctx := context.Background()
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.eng = &Engine{
		partitions:  make(map[[2]uint64]*logtailreplay.Partition),
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var failCount atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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

// ======================================================================// Tests for complex write operations that require Lock (not RLock)
// These are the reasons why original implementation used Mutex instead of RWMutex
// ======================================================================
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
	for _, tc := range []struct {
		name  string
		state SubscribeState
	}{
		{name: "subscribing", state: Subscribing},
		{name: "response received", state: SubRspReceived},
		{name: "subscribed", state: Subscribed},
		{name: "unsubscribing", state: Unsubscribing},
		{name: "table not found", state: SubRspTableNotExist},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const dbID, tableID = uint64(1000), uint64(100)
			var c PushClient
			c.subscribed.m = make(map[uint64]*subEntry)
			c.subscriber = newLogTailSubscriber()
			var sendCount atomic.Int32
			c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
				sendCount.Add(1)
				return nil
			}

			baseCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			ctx := &waitReadyObservedContext{Context: baseCtx, checked: make(chan struct{})}
			type result struct {
				state SubscribeState
				err   error
			}
			done := make(chan result, 1)
			var workers sync.WaitGroup
			defer func() {
				cancel()
				c.subscriber.setReady()
				workers.Wait()
			}()
			workers.Add(1)
			go func() {
				defer workers.Done()
				state, err := c.toSubIfUnsubscribed(ctx, dbID, tableID)
				done <- result{state, err}
			}()
			select {
			case <-ctx.checked:
			case <-baseCtx.Done():
				t.Fatal("subscription never reached waitReady")
			}

			// Install another owner's entry after this caller released the lock.
			c.subscribed.rw.Lock()
			entry := c.subscribed.newEntry(dbID, tableID, tc.state)
			entry.lastTs.Store(1234)
			if tc.state == Subscribed || tc.state == Unsubscribing {
				entry.partition = &logtailreplay.Partition{}
				entry.pendingTo.Store(&timestamp.Timestamp{PhysicalTime: 42})
			}
			c.subscribed.m[tableID] = entry
			incarnation := c.subscribed.nextIncarnation
			partition, pending := entry.partition, entry.pendingTo.Load()
			c.subscribed.rw.Unlock()
			c.subscriber.setReady()

			select {
			case res := <-done:
				require.NoError(t, res.err)
				require.Equal(t, tc.state, res.state)
			case <-baseCtx.Done():
				t.Fatal("subscription did not return after readiness")
			}
			workers.Wait()
			require.Zero(t, sendCount.Load())
			c.subscribed.rw.RLock()
			got, nextIncarnation := c.subscribed.m[tableID], c.subscribed.nextIncarnation
			c.subscribed.rw.RUnlock()
			require.Same(t, entry, got)
			require.Equal(t, incarnation, nextIncarnation)
			require.Equal(t, incarnation, got.incarnation)
			require.Equal(t, int64(1234), got.lastTs.Load())
			require.Same(t, partition, got.partition)
			require.Same(t, pending, got.pendingTo.Load())

			if tc.state == SubRspReceived {
				state, _, err := c.waitUntilSubscribingChanged(baseCtx, dbID, tableID, entry)
				require.NoError(t, err)
				require.Equal(t, SubRspReceived, state)
				state, err = c.toSubIfUnsubscribed(baseCtx, dbID, tableID)
				require.NoError(t, err)
				require.Equal(t, SubRspReceived, state)
				require.Zero(t, sendCount.Load())
			}
		})
	}
}

func TestToSubIfUnsubscribedConcurrentWaitReadySingleSend(t *testing.T) {
	const dbID, tableID, goroutines = uint64(1000), uint64(100), 8
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscriber = newLogTailSubscriber()
	requests := make(chan api.TableID, goroutines)
	c.subscriber.sendSubscribe = func(_ context.Context, id api.TableID) error {
		requests <- id
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	type result struct {
		state SubscribeState
		err   error
	}
	results := make(chan result, goroutines)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		c.subscriber.setReady()
		workers.Wait()
	}()
	contexts := make([]*waitReadyObservedContext, 0, goroutines)
	for range goroutines {
		observed := &waitReadyObservedContext{Context: ctx, checked: make(chan struct{})}
		contexts = append(contexts, observed)
		workers.Add(1)
		go func() {
			defer workers.Done()
			state, err := c.toSubIfUnsubscribed(observed, dbID, tableID)
			results <- result{state, err}
		}()
	}
	for _, observed := range contexts {
		select {
		case <-observed.checked:
		case <-ctx.Done():
			t.Fatal("not all subscriptions reached waitReady")
		}
	}
	c.subscriber.setReady()
	for range goroutines {
		select {
		case res := <-results:
			require.NoError(t, res.err)
			require.Equal(t, Subscribing, res.state)
		case <-ctx.Done():
			t.Fatal("subscription did not return after readiness")
		}
	}
	workers.Wait()
	require.Len(t, requests, 1)
	require.Equal(t, api.TableID{DbId: dbID, TbId: tableID}, <-requests)
	require.Len(t, c.subscribed.m, 1)
	require.Equal(t, Subscribing, c.subscribed.m[tableID].state)
	require.Equal(t, uint64(1), c.subscribed.m[tableID].incarnation)
	require.Equal(t, uint64(1), c.subscribed.nextIncarnation)
}

func TestToSubIfUnsubscribedCanceledWaitCanRetry(t *testing.T) {
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscriber = newLogTailSubscriber()
	var sends atomic.Int32
	c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
		sends.Add(1)
		return nil
	}
	base, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	ctx := &waitReadyObservedContext{Context: base, checked: make(chan struct{})}
	type result struct {
		state SubscribeState
		err   error
	}
	done := make(chan result, 1)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		c.subscriber.setReady()
		workers.Wait()
	}()
	workers.Add(1)
	go func() {
		defer workers.Done()
		state, err := c.toSubIfUnsubscribed(ctx, 1000, 100)
		done <- result{state, err}
	}()
	select {
	case <-ctx.checked:
	case <-base.Done():
		t.Fatal("subscription never reached waitReady")
	}
	cancel()
	select {
	case res := <-done:
		require.ErrorIs(t, res.err, context.Canceled)
		require.Equal(t, InvalidSubState, res.state)
	case <-time.After(10 * time.Second):
		t.Fatal("subscription did not observe cancellation")
	}
	workers.Wait()
	require.Empty(t, c.subscribed.m)
	require.Zero(t, c.subscribed.nextIncarnation)
	require.Zero(t, sends.Load())
	c.subscriber.setReady()
	state, err := c.toSubIfUnsubscribed(context.Background(), 1000, 100)
	require.NoError(t, err)
	require.Equal(t, Subscribing, state)
	require.Equal(t, int32(1), sends.Load())
	require.Equal(t, uint64(1), c.subscribed.m[100].incarnation)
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

func TestSubscribeQueueDoesNotBlockOtherTables(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &PushClient{subscriber: newLogTailSubscriber()}
		c.eng = &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition), globalStats: &GlobalStats{}}
		c.subscribed.eng = c.eng
		c.subscribed.m = make(map[uint64]*subEntry)
		c.SetSubscribeState(10, 100, Subscribed)
		c.subscriber.setReady()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sends := 0
		c.subscriber.sendSubscribe = func(ctx context.Context, id api.TableID) error {
			sends++
			<-ctx.Done()
			return ctx.Err()
		}
		done := make(chan error, 1)
		go func() { done <- c.TryToSubscribeTable(ctx, 0, 10, 101, "db", "cold") }()
		synctest.Wait()
		require.Equal(t, 1, sends)
		// Fail immediately if a regression would otherwise hang the lookup.
		require.True(t, c.subscribed.rw.TryRLock())
		c.subscribed.rw.RUnlock()
		require.NoError(t, c.TryToSubscribeTable(t.Context(), 0, 10, 100, "db", "warm"))
		changed, state, err := c.isNotSubscribing(t.Context(), 10, 101)
		require.NoError(t, err)
		require.False(t, changed)
		require.Equal(t, Subscribing, state)
		require.Equal(t, 1, sends)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.NotContains(t, c.subscribed.m, uint64(101))
	})
}

func TestSubscribeSendFailureOnlyRemovesItsPendingEntry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state SubscribeState
	}{
		{"response received", SubRspReceived},
		{"replacement pending", Subscribing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &PushClient{subscriber: newLogTailSubscriber()}
			c.subscribed.eng = &Engine{}
			c.subscribed.m = make(map[uint64]*subEntry)
			c.subscriber.setReady()
			var current *subEntry
			c.subscriber.sendSubscribe = func(_ context.Context, id api.TableID) error {
				require.True(t, c.subscribed.rw.TryLock())
				c.subscribed.rw.Unlock()
				if tc.state == SubRspReceived {
					c.subscribed.setTableSubRspReceived(id.DbId, id.TbId)
				} else {
					c.SetSubscribeState(id.DbId, id.TbId, Subscribing)
				}
				_, current = c.subscribed.pollEntry(id.TbId)
				return io.ErrClosedPipe
			}
			_, _, err := c.isNotUnsubscribing(t.Context(), 10, 100)
			require.ErrorIs(t, err, io.ErrClosedPipe)
			state, ent := c.subscribed.pollEntry(100)
			require.Equal(t, tc.state, state)
			require.Same(t, current, ent)
		})
	}
}

func TestToSubIfUnsubscribedSendFailureCanRetry(t *testing.T) {
	var c PushClient
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscriber = newLogTailSubscriber()
	c.subscriber.setReady()
	failure := moerr.NewInternalErrorNoCtx("subscribe send failed")
	var sends int
	c.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
		sends++
		if sends == 1 {
			return failure
		}
		return nil
	}
	state, err := c.toSubIfUnsubscribed(context.Background(), 1000, 100)
	require.ErrorIs(t, err, failure)
	require.Equal(t, Unsubscribed, state)
	require.Empty(t, c.subscribed.m)
	require.Equal(t, uint64(1), c.subscribed.nextIncarnation)
	state, err = c.toSubIfUnsubscribed(context.Background(), 1000, 100)
	require.NoError(t, err)
	require.Equal(t, Subscribing, state)
	require.Equal(t, 2, sends)
	require.Equal(t, uint64(2), c.subscribed.m[100].incarnation)
}

// TestIsNotSubscribing_Concurrent tests concurrent isNotSubscribing calls
func TestIsNotSubscribing_Concurrent(t *testing.T) {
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

	// Pre-set table to Subscribing state
	c.subscribed.m[100] = &subEntry{dbID: 1000, state: Subscribing}

	var wg sync.WaitGroup
	var subscribingCount atomic.Int32

	// Multiple goroutines checking if table is subscribing
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, state, _ := c.isNotSubscribing(ctx, 1000, 100)
			if !ok && state == Subscribing {
				subscribingCount.Add(1)
			}
		}()
	}

	wg.Wait()

	// All should see Subscribing state
	assert.Equal(t, int32(20), subscribingCount.Load())
}

// TestIsNotUnsubscribing_Concurrent tests concurrent isNotUnsubscribing calls
func TestIsNotUnsubscribing_Concurrent(t *testing.T) {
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

	// Pre-set table to Unsubscribing state
	ent := &subEntry{dbID: 1000, state: Unsubscribing}
	ent.lastTs.Store(time.Now().UnixNano())
	c.subscribed.m[100] = ent

	var wg sync.WaitGroup
	var unsubscribingCount atomic.Int32

	// Multiple goroutines checking if table is unsubscribing
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, state, _ := c.isNotUnsubscribing(ctx, 1000, 100)
			if !ok && state == Unsubscribing {
				unsubscribingCount.Add(1)
			}
		}()
	}

	wg.Wait()

	// All should see Unsubscribing state
	assert.Equal(t, int32(20), unsubscribingCount.Load())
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

func TestSubscriptionLostBeforeSnapshot(t *testing.T) {
	for _, mode := range []string{"replacement", "resubscribe", "cancel", "send failure"} {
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
					ps, err = c.toSubscribeTable(ctx, 0, tableID, "t", dbID, "db", &pending)
				}()
				<-gate
				synctest.Wait()
				require.Equal(t, Subscribed, c.subscribed.m[tableID].state)
				c.subscriber.setNotReady()
				delete(c.subscribed.m, tableID)
				delete(c.eng.partitions, [2]uint64{dbID, tableID})
				c.checkpointReplay = nil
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
					require.Same(t, c.subscribed.m[tableID].partition.Snapshot(), ps)
					require.False(t, pending)
					require.Equal(t, 1, sends)
				case "replacement":
					part := c.eng.GetOrCreateLatestPart(ctx, 0, dbID, tableID)
					ent := c.subscribed.newEntry(dbID, tableID, Subscribed)
					ent.partition = part
					ent.pendingTo.Store(&timestamp.Timestamp{PhysicalTime: 1})
					c.subscribed.m[tableID] = ent
					c.subscriber.setReady()
					<-done
					require.NoError(t, err)
					require.Same(t, part.Snapshot(), ps)
					require.True(t, pending)
					require.Zero(t, sends)
				case "cancel":
					cancel()
					<-done
					require.ErrorIs(t, err, context.Canceled)
					require.Nil(t, ps)
					require.Zero(t, sends)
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

	// Cancellation after the response arrived leaves its checkpoint unusable.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.toSubscribeTable(ctx, 0, tableID, "t", dbID, "db")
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
	ok, state, err := c.isNotUnsubscribing(context.Background(), dbID, tableID)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, Unsubscribing, state)
	require.Equal(t, 1, sends, "fresh subscription must wait for TN ack")

	// A late response must not revive the checkpoint while TN retires it.
	c.subscribed.setTableSubRspReceived(dbID, tableID)
	require.Equal(t, Unsubscribing, c.subscribed.m[tableID].state)
	c.subscribed.setTableUnsubscribe(dbID, tableID)
	require.NotContains(t, c.subscribed.m, tableID)
	require.NotContains(t, c.eng.partitions, [2]uint64{dbID, tableID})
	ok, state, err = c.isNotUnsubscribing(context.Background(), dbID, tableID)
	require.NoError(t, err)
	require.True(t, ok)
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

func TestFailedCheckpointReplayConcurrentRetrySendsOneUnsubscribe(t *testing.T) {
	const dbID, tableID = uint64(1000), uint64(100)
	var c PushClient
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived, retrySubscribe: true}}
	c.subscriber = newLogTailSubscriber()
	started := make(chan struct{})
	release := make(chan struct{})
	var sends atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(context.Context, *service.LogtailClient, api.TableID) error {
		sends.Add(1)
		close(started)
		<-release
		return nil
	}
	type result struct {
		state SubscribeState
		err   error
	}
	results := make(chan result, 2)
	retry := func() {
		state, err := c.loadAndConsumeLatestCkp(context.Background(), 0, tableID, "t", dbID, "db")
		results <- result{state, err}
	}
	go retry()
	<-started
	go retry()
	close(release)
	for range 2 {
		r := <-results
		require.NoError(t, r.err)
		require.Equal(t, Unsubscribing, r.state)
	}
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
		_, _, err := c.waitUntilSubscribingChanged(ctx, dbID, tableID, attempt)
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
	_, _, err := c.waitUntilSubscribingChanged(ctx, dbID, tableID, attempt)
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
	c.subscribed.setTableUnsubscribe(dbID, tableID)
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
	require.Empty(t, c.checkpointReplay, "retry must not retain the replay gate during network admission")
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
	c.subscribed.m = map[uint64]*subEntry{tableID: {dbID: dbID, state: SubRspReceived, retrySubscribe: true}}
	c.subscribed.m[tableID].lastTs.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	c.subscriber = newLogTailSubscriber()
	var sends int
	c.subscriber.sendUnSubscribeForClient = func(context.Context, *service.LogtailClient, api.TableID) error {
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
	c.subscriber.sendUnSubscribeForClient = func(context.Context, *service.LogtailClient, api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	var callCount atomic.Int32
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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

	// State should be reverted to Subscribed with ~40min old timestamp (backoff for 20min)
	c.subscribed.rw.RLock()
	assert.Equal(t, Subscribed, c.subscribed.m[100].state)
	// Timestamp should be set to ~40min ago (unsubscribeTimer - unsubscribeProcessTicker = 60-20 = 40min)
	age := time.Now().UnixNano() - c.subscribed.m[100].lastTs.Load()
	assert.True(t, age > int64(30*time.Minute) && age < int64(50*time.Minute), "backoff timestamp should be ~40min old")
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
		globalStats: NewGlobalStats(ctx, nil, nil),
	}
	c.subscribed.eng = c.eng
	c.subscriber = &logTailSubscriber{}
	c.subscriber.mu.cond = sync.NewCond(&c.subscriber.mu)
	c.subscriber.setReady()

	// Fail for odd table IDs, succeed for even
	c.subscriber.sendUnSubscribeForClient = func(ctx context.Context, _ *service.LogtailClient, id api.TableID) error {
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
