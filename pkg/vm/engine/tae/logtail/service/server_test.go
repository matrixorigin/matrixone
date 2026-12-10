// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/tests"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	taelogtail "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/stretchr/testify/require"
)

func TestService(t *testing.T) {
	tableA := mockTable(1, 1, 1)
	tableB := mockTable(2, 2, 2)
	tableC := mockTable(3, 3, 3)

	addrs, err := tests.GetAddressBatch("127.0.0.1", 1)
	require.NoError(t, err)

	address := addrs[0]
	rt := mockRuntime()

	/* ---- construct logtail server ---- */
	stop := startLogtailServer(t, address, rt, tableA, tableB, tableC)
	defer stop()

	/* ---- construct logtail client ---- */
	codec := morpc.NewMessageCodec(
		"",
		func() morpc.Message { return &LogtailResponseSegment{} },
		morpc.WithCodecEnableChecksum(),
		morpc.WithCodecMaxBodySize(16*mpool.KB),
	)
	bf := morpc.NewGoettyBasedBackendFactory(codec)
	rpcClient, err := morpc.NewClient("", bf, morpc.WithClientMaxBackendPerHost(1))
	require.NoError(t, err)

	rpcStream, err := rpcClient.NewStream(context.Background(), address, false)
	require.NoError(t, err)

	logtailClient, err := NewLogtailClient(context.TODO(), rpcStream, WithClientRequestPerSecond(100))
	require.NoError(t, err)
	defer func() {
		err := logtailClient.Close()
		require.NoError(t, err)
	}()

	/* ---- send subscription request via logtail client ---- */
	{
		t.Log("===> send subscription request via logtail client")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := logtailClient.Subscribe(ctx, tableA)
		require.NoError(t, err)
	}

	/* ---- wait subscription response via logtail client ---- */
	{
		t.Log("===> wait subscription response via logtail client")
		resp, err := logtailClient.Receive(context.Background())
		require.NoError(t, err)
		defer resp.Release()
		require.NotNil(t, resp.GetSubscribeResponse())
		require.Equal(t, tableA.String(), resp.GetSubscribeResponse().Logtail.Table.String())
	}

	/* ---- wait update response via logtail client ---- */
	{
		t.Log("===> wait update response via logtail client")
		resp, err := logtailClient.Receive(context.Background())
		require.NoError(t, err)
		defer resp.Release()
		require.NotNil(t, resp.GetUpdateResponse())
		require.Equal(t, 1, len(resp.GetUpdateResponse().LogtailList))
		require.Equal(t, tableA.String(), resp.GetUpdateResponse().LogtailList[0].Table.String())
	}

	/* ---- send unsubscription request via logtail client ---- */
	{
		t.Log("===> send unsubscription request via logtail client")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := logtailClient.Unsubscribe(ctx, tableA)
		require.NoError(t, err)
	}

	/* ---- wait unsubscription response via logtail client ---- */
	{
		t.Log("===> wait unsubscription response via logtail client")
		for {
			resp, err := logtailClient.Receive(context.Background())
			require.NoError(t, err)
			unsubscribed := resp.GetUnsubscribeResponse()
			if unsubscribed != nil {
				require.Equal(t, tableA.String(), unsubscribed.Table.String())
			}
			resp.Release()
			if unsubscribed != nil {
				break
			}
		}
	}
}

func TestReadBarrierResponseFollowsEarlierLogtailUpdate(t *testing.T) {
	frontier := timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 2}
	logtailer := &controlledLogtailer{
		now: frontier,
		barrierFn: func(context.Context) (timestamp.Timestamp, error) {
			return frontier, nil
		},
	}
	server := newUnitLogtailServerWithStart(t, logtailer, false)
	server.readBarrierSlots = make(chan struct{}, 1)
	startUnitLogtailServer(t, server, logtailer)
	transport := newCaptureSession()
	stream := newCaptureStream(transport)
	session, err := server.getSession(stream)
	require.NoError(t, err)

	table := mockTable(1, 2, 3)
	id := MarshalTableID(&table)
	repeated, generation := session.RegisterWithGeneration(id, table)
	require.False(t, repeated)
	completed, err := session.CompleteSubscription(
		t.Context(), id, generation, mockLogtail(table, timestamp.Timestamp{}), nil,
	)
	require.True(t, completed)
	require.NoError(t, err)
	require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse())

	from := timestamp.Timestamp{PhysicalTime: 10, LogicalTime: 1}
	tail := mockLogtail(table, frontier)
	require.NoError(t, logtailer.notify(from, frontier, nil, tail))
	require.NoError(t, server.onReadBarrier(
		t.Context(), stream, &logtail.ReadBarrierRequest{BarrierId: 7},
	))

	update := receiveCapturedLogtailResponse(t, transport)
	require.NotNil(t, update.GetUpdateResponse())
	require.Equal(t, frontier, *update.GetUpdateResponse().To)

	barrier := receiveCapturedLogtailResponse(t, transport).GetReadBarrierResponse()
	require.NotNil(t, barrier)
	require.Equal(t, uint64(7), barrier.BarrierId)
	require.Equal(t, frontier, *barrier.Timestamp)
	// Receiving the response does not wait for the publisher's deferred release.
	// Reacquire the sole slot to synchronize with release and detect a leak.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	select {
	case server.readBarrierSlots <- struct{}{}:
		<-server.readBarrierSlots
	case <-ctx.Done():
		t.Fatal("the end-to-end admission slot was not released after response hand-off")
	}
}

func TestReadBarrierServerAdmissionHonorsCancellation(t *testing.T) {
	barrierCalled := false
	logtailer := &controlledLogtailer{
		barrierFn: func(context.Context) (timestamp.Timestamp, error) {
			barrierCalled = true
			return timestamp.Timestamp{}, nil
		},
	}
	server := newUnitLogtailServer(t, logtailer)
	server.readBarrierSlots = make(chan struct{}, 1)
	server.readBarrierSlots <- struct{}{}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := server.onReadBarrier(
		ctx,
		newCaptureStream(newCaptureSession()),
		&logtail.ReadBarrierRequest{BarrierId: 1},
	)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, barrierCalled)
	require.Len(t, server.readBarrierSlots, 1,
		"a canceled waiter must not release another request's slot")
	<-server.readBarrierSlots
}

func TestReadBarrierForcesFilteredProgressBeforeResponse(t *testing.T) {
	frontier := timestamp.Timestamp{PhysicalTime: 30, LogicalTime: 3}
	logtailer := &controlledLogtailer{
		now: frontier,
		barrierFn: func(context.Context) (timestamp.Timestamp, error) {
			return frontier, nil
		},
	}
	server := newUnitLogtailServer(t, logtailer)
	transport := newCaptureSession()
	stream := newCaptureStream(transport)
	session, err := server.getSession(stream)
	require.NoError(t, err)

	subscribed := mockTable(1, 2, 3)
	id := MarshalTableID(&subscribed)
	repeated, generation := session.RegisterWithGeneration(id, subscribed)
	require.False(t, repeated)
	completed, err := session.CompleteSubscription(
		t.Context(), id, generation, mockLogtail(subscribed, timestamp.Timestamp{}), nil,
	)
	require.True(t, completed)
	require.NoError(t, err)
	require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse())

	// Initialize the session frontier below the barrier, then publish a commit
	// for an unsubscribed table. Publish deliberately filters that tail and its
	// periodic heartbeat is not due, so the barrier must supply progress.
	from := timestamp.Timestamp{PhysicalTime: 10, LogicalTime: 1}
	visible := timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 2}
	require.NoError(t, logtailer.notify(
		from, visible, nil, mockLogtail(subscribed, visible),
	))
	update := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
	require.NotNil(t, update)
	require.Equal(t, visible, *update.To)

	unsubscribed := mockTable(9, 9, 9)
	require.NoError(t, logtailer.notify(
		visible, frontier, nil, mockLogtail(unsubscribed, frontier),
	))
	require.NoError(t, server.onReadBarrier(
		t.Context(), stream, &logtail.ReadBarrierRequest{BarrierId: 8},
	))

	progress := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
	require.NotNil(t, progress)
	require.Empty(t, progress.LogtailList)
	require.Equal(t, visible, *progress.From)
	require.Equal(t, frontier, *progress.To)

	barrier := receiveCapturedLogtailResponse(t, transport).GetReadBarrierResponse()
	require.NotNil(t, barrier)
	require.Equal(t, uint64(8), barrier.BarrierId)
	require.Equal(t, frontier, *barrier.Timestamp)
}

func TestActivationForcesFilteredProgressBeforeAck(t *testing.T) {
	server := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
	transport := newCaptureSession()
	session, err := server.getSession(newCaptureStream(transport))
	require.NoError(t, err)
	t.Cleanup(session.PostClean)
	table := lazyCatalogTableIDs[0]
	require.NoError(t, session.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table: &table, LazyCatalog: true, InitialActiveAccounts: []uint32{0},
	}))
	id := MarshalTableID(&table)
	_, generation := session.RegisterWithGeneration(id, table)
	from := timestamp.Timestamp{PhysicalTime: 10}
	ok, err := session.CompleteSubscription(t.Context(), id, generation, mockLogtail(table, from), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse())
	to := from.Next()
	server.publishEvent(t.Context(), event{to: to, logtails: []logtail.TableLogtail{mockLogtail(mockTable(9, 9, 9), to)}})
	require.True(t, session.beginLazyCatalogActivation(7, 1))
	phase := &catalogActivationHistory{activation: catalogActivation{timeout: time.Second, accountID: 7, seq: 1, session: session}}
	for i, table := range lazyCatalogTableIDs {
		phase.tails[i] = mockLogtail(table, from)
	}
	require.True(t, server.beginActivationRound(t.Context(), phase))
	server.finishActivationRound(t.Context(), *(<-server.event.C).activation)
	progress := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
	require.NotNil(t, progress)
	require.Empty(t, progress.LogtailList)
	require.Equal(t, to, *progress.To)
	ack := receiveCapturedLogtailResponse(t, transport).GetActivateAccountForCatalogResponse()
	require.NotNil(t, ack)
	require.Equal(t, to, *ack.TargetTs)
}

func TestReadBarrierDoesNotRegressNewerSessionProgress(t *testing.T) {
	for _, tc := range []struct {
		name         string
		subscription bool
		barrier      int64
	}{
		{"update/older-barrier", false, 30},
		{"subscription/older-barrier", true, 30},
		{"subscription/equal-barrier", true, 40},
		{"subscription/newer-barrier", true, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			barrierFrontier := timestamp.Timestamp{PhysicalTime: tc.barrier}
			newerFrontier := timestamp.Timestamp{PhysicalTime: 40}
			// The single publisher owns incremental, subscription and barrier
			// admission. Drive that owner synchronously: a transport write can
			// finish before Publish commits its frontier.
			server := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
			transport := newCaptureSession()
			stream := newCaptureStream(transport)
			session, err := server.getSession(stream)
			require.NoError(t, err)

			table := mockTable(1, 2, 3)
			id := MarshalTableID(&table)
			repeated, generation := session.RegisterWithGeneration(id, table)
			require.False(t, repeated)
			completed, err := session.CompleteSubscription(
				t.Context(), id, generation, mockLogtail(table, timestamp.Timestamp{}), nil,
			)
			require.True(t, completed)
			require.NoError(t, err)
			require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse())

			// Establish incremental progress before a newer subscription, as a session
			// can filter later updates before receiving another table's snapshot.
			initial := timestamp.Timestamp{PhysicalTime: 20}
			server.publishEvent(t.Context(), event{
				to: initial, logtails: []logtail.TableLogtail{mockLogtail(table, initial)},
			})
			update := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
			require.NotNil(t, update)
			require.Equal(t, initial, *update.To)
			if tc.subscription {
				newTable := mockTable(1, 4, 3)
				newID := MarshalTableID(&newTable)
				repeated, generation := session.RegisterWithGeneration(newID, newTable)
				require.False(t, repeated)
				completed, err := session.CompleteSubscription(
					t.Context(), newID, generation, mockLogtail(newTable, newerFrontier), nil,
				)
				require.True(t, completed)
				require.NoError(t, err)
				subscribe := receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse()
				require.NotNil(t, subscribe)
				require.Equal(t, newerFrontier, *subscribe.Logtail.Ts)
			} else {
				server.publishEvent(t.Context(), event{
					to: newerFrontier, logtails: []logtail.TableLogtail{mockLogtail(table, newerFrontier)},
				})
				update := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
				require.NotNil(t, update)
				require.Equal(t, newerFrontier, *update.To)
			}

			server.sendReadBarrier(t.Context(), readBarrierEvent{
				timeout: time.Second, barrierID: 9, timestamp: barrierFrontier, session: session,
			})
			if newerFrontier.Less(barrierFrontier) {
				progress := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
				require.NotNil(t, progress)
				require.Equal(t, newerFrontier, *progress.From)
				require.Equal(t, barrierFrontier, *progress.To)
			}
			barrier := receiveCapturedLogtailResponse(t, transport).GetReadBarrierResponse()
			require.NotNil(t, barrier)
			require.Equal(t, uint64(9), barrier.BarrierId)
			require.Equal(t, barrierFrontier, *barrier.Timestamp)
			require.Empty(t, transport.writes, "barrier must not enqueue a regressing update")
		})
	}
}

func TestNewLogtailServerRejectsSmallRPCMessageSize(t *testing.T) {
	cfg := options.NewDefaultLogtailServerCfg()
	cfg.RpcMaxMessageSize = 1

	require.NotPanics(t, func() {
		server, err := NewLogtailServer(
			"127.0.0.1:0", cfg, mockLocktailer(), mockRuntime(), nil)
		require.Nil(t, server)
		require.Error(t, err)
	})
}

func TestNewLogtailServerValidatesFinalOptionMessageSize(t *testing.T) {
	cfg := options.NewDefaultLogtailServerCfg()

	require.NotPanics(t, func() {
		server, err := NewLogtailServer(
			"127.0.0.1:0", cfg, mockLocktailer(), mockRuntime(), nil,
			WithServerMaxMessageSize(1))
		require.Nil(t, server)
		require.Error(t, err)
	})
}

func TestServiceRemovesSessionAfterClientDisconnect(t *testing.T) {
	addresses, err := tests.GetAddressBatch("127.0.0.1", 1)
	require.NoError(t, err)
	address := addresses[0]
	server, err := NewLogtailServer(
		address, options.NewDefaultLogtailServerCfg(), mockLocktailer(mockTable(1, 1, 1)), mockRuntime(), nil,
		WithServerHeartbeatInterval(50*time.Millisecond),
	)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() { require.NoError(t, server.Close()) })

	codec := morpc.NewMessageCodec(
		"", func() morpc.Message { return &LogtailResponseSegment{} },
		morpc.WithCodecEnableChecksum(), morpc.WithCodecMaxBodySize(16*mpool.KB),
	)
	bf := morpc.NewGoettyBasedBackendFactory(codec)
	rpcClient, err := morpc.NewClient("", bf, morpc.WithClientMaxBackendPerHost(1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rpcClient.Close()) })
	stream, err := rpcClient.NewStream(context.Background(), address, false)
	require.NoError(t, err)
	client, err := NewLogtailClient(context.Background(), stream)
	require.NoError(t, err)
	require.NoError(t, client.Subscribe(context.Background(), mockTable(1, 1, 1)))
	require.Eventually(t, func() bool { return len(server.ssmgr.ListSession()) == 1 }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, client.Close())
	require.Eventually(t, func() bool { return len(server.ssmgr.ListSession()) == 0 }, 5*time.Second, 10*time.Millisecond)
}

type logtailer struct {
	tables []api.TableID
}

type tableLogtailer struct {
	tails map[uint64]logtail.TableLogtail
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
	return logtail.TableLogtail{CkpLocation: "checkpoint", Table: &table, Ts: &to}, nil, nil
}

func (m *logtailer) Now() (timestamp.Timestamp, timestamp.Timestamp) {
	return timestamp.Timestamp{}, timestamp.Timestamp{}
}

func (m *tableLogtailer) ReadBarrier(context.Context) (timestamp.Timestamp, error) {
	_, ts := m.Now()
	return ts, nil
}

func (m *tableLogtailer) RangeLogtail(
	ctx context.Context, from, to timestamp.Timestamp,
) ([]logtail.TableLogtail, []func(), error) {
	return nil, nil, nil
}

func (m *tableLogtailer) RegisterCallback(cb func(from, to timestamp.Timestamp, closeCB func(), tails ...logtail.TableLogtail) error) {
}

func (m *tableLogtailer) TableLogtail(
	ctx context.Context, table api.TableID, from, to timestamp.Timestamp,
) (logtail.TableLogtail, func(), error) {
	if tail, ok := m.tails[table.TbId]; ok {
		tailCopy := tail
		if tailCopy.Table == nil {
			tailCopy.Table = &table
		}
		if tailCopy.Ts == nil {
			ts := to
			tailCopy.Ts = &ts
		}
		return tailCopy, func() {}, nil
	}
	return logtail.TableLogtail{Table: &table, Ts: &to}, func() {}, nil
}

func (m *tableLogtailer) Now() (timestamp.Timestamp, timestamp.Timestamp) {
	panic("not implemented")
}

func mockRuntime() runtime.Runtime {
	return runtime.NewRuntime(
		metadata.ServiceType_TN,
		"",
		logutil.GetLogger(),
		runtime.WithClock(
			clock.NewHLCClock(
				func() int64 { return time.Now().UTC().UnixNano() },
				time.Duration(math.MaxInt64),
			),
		),
	)
}
func mockTable(dbID, tbID, ptID uint64) api.TableID {
	return api.TableID{
		DbId:        dbID,
		TbId:        tbID,
		PartitionId: ptID,
	}
}

func mockTimestamp(physical int64, logical uint32) timestamp.Timestamp {
	return timestamp.Timestamp{
		PhysicalTime: physical,
		LogicalTime:  logical,
	}
}

func startLogtailServer(
	t *testing.T, address string, rt runtime.Runtime, tables ...api.TableID,
) func() {
	logtailer := mockLocktailer(tables...)

	/* ---- construct logtail server ---- */
	logtailServer, err := NewLogtailServer(
		address, options.NewDefaultLogtailServerCfg(), logtailer, rt, nil,
		WithServerCollectInterval(20*time.Millisecond),
		WithServerSendTimeout(5*time.Second),
		WithServerEnableChecksum(true),
		WithServerMaxMessageSize(32+7),
	)
	require.NoError(t, err)

	/* ---- start logtail server ---- */
	err = logtailServer.Start()
	require.NoError(t, err)

	/* ---- generate incremental logtail ---- */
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

func TestOnActivateAccountForCatalogQueuesWork(t *testing.T) {
	server, stream, session := newActivationQueueTestServer(t, 1)

	err := server.onActivateAccountForCatalog(context.Background(), stream, &logtail.ActivateAccountForCatalogRequest{
		AccountId: 10,
		Seq:       7,
	})
	require.NoError(t, err)

	select {
	case act := <-server.activationReqChan:
		require.Equal(t, uint32(10), act.accountID)
		require.Equal(t, uint64(7), act.seq)
		require.Same(t, session, act.session)
	case <-time.After(time.Second):
		t.Fatal("activation request was not queued")
	}
}

func TestOnActivateAccountForCatalogQueueFailureCleansSessionState(t *testing.T) {
	server, stream, session := newActivationQueueTestServer(t, 0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := server.onActivateAccountForCatalog(ctx, stream, &logtail.ActivateAccountForCatalogRequest{
		AccountId: 10,
		Seq:       7,
	})
	require.Error(t, err)
	_, ok := session.lazyCatalog.activatingSeqByAccount[10]
	require.False(t, ok)
}

func TestGetSubLogtailPhaseFiltersLazyCatalogRowsEarly(t *testing.T) {
	table := api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID}
	server := &LogtailServer{
		logger: mockMOLogger(),
		logtailer: &tableLogtailer{
			tails: map[uint64]logtail.TableLogtail{
				catalog.MO_COLUMNS_ID: {
					Table:       &table,
					Ts:          &timestamp.Timestamp{PhysicalTime: 10},
					CkpLocation: "ckp:phase1",
					Commands: []api.Entry{
						mustCatalogColumnInsertEntry(t, []uint32{0, 10, 20}),
					},
				},
			},
		},
	}

	session := newCatalogTestSession(t)
	require.NoError(t, session.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table:                 &table,
		LazyCatalog:           true,
		InitialActiveAccounts: []uint32{10},
	}))

	phase, err := server.getSubLogtailPhase(context.Background(), subscription{
		timeout: time.Second,
		tableID: MarshalTableID(&table),
		req: &logtail.SubscribeRequest{
			Table:       &table,
			LazyCatalog: true,
		},
		session: session,
	}, timestamp.Timestamp{}, timestamp.Timestamp{PhysicalTime: 10})
	require.NoError(t, err)
	t.Cleanup(func() {
		if phase.closeCB != nil {
			phase.closeCB()
		}
	})
	require.Equal(t, "ckp:phase1", phase.tail.CkpLocation)
	require.Len(t, phase.tail.Commands, 1)
	require.Equal(t, []uint32{10}, mustAccountIDsFromEntry(t, phase.tail.Commands[0]))
}

func TestPullActivationPhase1FiltersRowsBeforeEnqueue(t *testing.T) {
	table := api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID}
	server := &LogtailServer{
		logger: mockMOLogger(),
		logtailer: &tableLogtailer{tails: map[uint64]logtail.TableLogtail{
			catalog.MO_COLUMNS_ID: {
				Table:       &table,
				Ts:          &timestamp.Timestamp{PhysicalTime: 10},
				CkpLocation: "ckp:phase1",
				Commands: []api.Entry{
					mustCatalogColumnInsertEntry(t, []uint32{0, 10, 20}),
				},
			},
		}},
		waterline:          NewWaterliner(),
		rootCtx:            context.Background(),
		activationTailChan: make(chan *catalogActivationHistory, 1),
		pullWorkerPool:     make(chan struct{}, 1),
	}
	server.waterline.Advance(timestamp.Timestamp{PhysicalTime: 10})

	session := newCatalogTestSession(t)
	require.NoError(t, session.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table:                 &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_TABLES_ID},
		LazyCatalog:           true,
		InitialActiveAccounts: []uint32{0},
	}))

	server.pullActivationPhase1(context.Background(), catalogActivation{
		timeout:   time.Second,
		accountID: 10,
		seq:       7,
		session:   session,
	})

	select {
	case phase := <-server.activationTailChan:
		t.Cleanup(phase.closeAll)
		require.Equal(t, "ckp:phase1", phase.tails[2].CkpLocation)
		require.Len(t, phase.tails[2].Commands, 1)
		require.Equal(t, []uint32{10}, mustAccountIDsFromEntry(t, phase.tails[2].Commands[0]))
	case <-time.After(time.Second):
		t.Fatal("activation phase1 was not enqueued")
	}
}

func newActivationQueueTestServer(t *testing.T, queueCap int) (*LogtailServer, morpcStream, *Session) {
	t.Helper()

	server := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
	server.activationReqChan = make(chan catalogActivation, queueCap)

	stream := mockMorpcStream(&normalStream{}, 1, 1024)
	session, err := server.getSession(stream)
	require.NoError(t, err)
	t.Cleanup(session.PostClean)
	require.NoError(t, session.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table:                 &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_TABLES_ID},
		LazyCatalog:           true,
		InitialActiveAccounts: []uint32{0},
	}))
	return server, stream, session
}

func TestLogtailServerCloseDrainsCatalogActivation(t *testing.T) {
	server, stream, session := newActivationQueueTestServer(t, 1)
	require.NoError(t, server.onActivateAccountForCatalog(t.Context(), stream,
		&logtail.ActivateAccountForCatalogRequest{AccountId: 10, Seq: 1}))
	require.True(t, session.beginLazyCatalogActivation(20, 2))
	var released atomic.Int32
	phase := &catalogActivationHistory{
		activation: catalogActivation{accountID: 20, seq: 2, session: session},
	}
	phase.closeCBs[0] = func() { released.Add(1) }
	server.activationTailChan <- phase

	require.NoError(t, server.Close())
	require.Empty(t, server.activationReqChan)
	require.Empty(t, server.activationTailChan)
	require.Empty(t, session.lazyCatalog.activatingSeqByAccount)
	require.Equal(t, int32(1), released.Load())
}
