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

package cnservice

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/bootstrap"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice/cnclient"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/morpc/mock_morpc"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/frontend/test/mock_incr"
	"github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/address"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type closeErrorMOServer struct {
	err error
}

func (s closeErrorMOServer) GetRoutineManager() *frontend.RoutineManager {
	return nil
}

func (s closeErrorMOServer) Start() error {
	return nil
}

func (s closeErrorMOServer) Stop() error {
	return s.err
}

type listeningMOServer struct {
	listener net.Listener
}

func (s *listeningMOServer) GetRoutineManager() *frontend.RoutineManager {
	return nil
}

func (s *listeningMOServer) Start() error {
	return nil
}

func (s *listeningMOServer) Stop() error {
	return s.listener.Close()
}

type closeOnlyRPCServer struct {
	closeErr error
	onClose  func()
}

func (s closeOnlyRPCServer) Start() error {
	return nil
}

func (s closeOnlyRPCServer) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	return s.closeErr
}

type closeRecordingTraceService struct {
	trace.Service
	closed chan struct{}
}

func (s *closeRecordingTraceService) Close() {
	close(s.closed)
	s.Service.Close()
}

func (s closeOnlyRPCServer) RegisterRequestHandler(
	func(context.Context, morpc.RPCMessage, uint64, morpc.ClientSession) error,
) {
}

type statementObjectCloseEngine struct {
	engine.Engine
	closeObjects func() error
}

type gcDrainEngine struct {
	engine.Engine
	closeGC func() error
}

func (e gcDrainEngine) CloseGCPool() error { return e.closeGC() }

func TestFailedEngineInitClosesGCPool(t *testing.T) {
	poolErr := errors.New("pool drain failed")
	for _, failure := range []error{nil, poolErr} {
		moruntime.RunTest(t.Name(), func(rt moruntime.Runtime) {
			locks := mock_lock.NewMockLockService(gomock.NewController(t))
			locks.EXPECT().Close().Return(nil).Times(2)
			hk := &gcReaderKeeper{}
			closed := false
			// No SQL frontend or pipeline server has been constructed yet.
			s := &service{cfg: &Config{UUID: t.Name()}, logger: zap.NewNop(), stopper: stopper.NewStopper(t.Name()),
				lockService:     locks,
				_hakeeperClient: hk,
				moCluster:       clusterservice.NewMOCluster(t.Name(), hk, time.Hour, clusterservice.WithDisableRefresh()),
				storeEngine:     gcDrainEngine{closeGC: func() error { closed = true; return failure }},
				_txnClient:      &gcReaderTxns{},
			}
			s.gcReader.Generation = "registered"
			require.ErrorIs(t, s.closeService(), failure)
			require.True(t, closed)
			if failure != nil {
				require.Empty(t, hk.updates)
			} else {
				require.Len(t, hk.updates, 1)
				require.Equal(t, s.gcReader, hk.updates[0].Reader)
			}
		})
	}
}

type statsDrainEngine struct {
	engine.Engine
	entered chan struct{}
	release chan struct{}
}

func (e statsDrainEngine) CloseStats() {
	close(e.entered)
	<-e.release
}

func TestServiceCloseDrainsStatsBeforeTransactionDependencies(t *testing.T) {
	moruntime.RunTest(t.Name(), func(rt moruntime.Runtime) {
		ctrl := gomock.NewController(t)
		locks := mock_lock.NewMockLockService(ctrl)
		locks.EXPECT().Close().Return(nil).Times(2)
		stats := statsDrainEngine{entered: make(chan struct{}), release: make(chan struct{})}
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().Close().DoAndReturn(func() error {
			select {
			case <-stats.release:
				return nil
			default:
				return errors.New("transaction client closed before statistics drained")
			}
		})
		autoIncrement := mock_incr.NewMockAutoIncrementService(ctrl)
		autoIncrement.EXPECT().Close().Do(func() {
			select {
			case <-stats.release:
			default:
				t.Error("auto-increment closed before statistics drained")
			}
		})
		s := &service{
			cfg: &Config{UUID: t.Name()}, logger: zap.NewNop(),
			stopper: stopper.NewStopper(t.Name()), mo: closeErrorMOServer{},
			server: closeOnlyRPCServer{}, lockService: locks, storeEngine: stats,
			_txnClient: txnClient, incrservice: autoIncrement,
		}
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		select {
		case <-stats.entered:
		case <-time.After(time.Second):
			t.Fatal("statistics drain did not start")
		}
		select {
		case <-closed:
			t.Fatal("CN closed before statistics drained")
		default:
		}
		close(stats.release)
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("CN did not finish closing")
		}
	})
}

func (e statementObjectCloseEngine) CloseStatementObjects() error { return e.closeObjects() }

func TestCloseStatementObjectsForwardsFailureAndAllowsOtherEngines(t *testing.T) {
	s := &service{}
	require.NoError(t, s.closeStatementObjects())
	s.storeEngine = &struct{ engine.Engine }{}
	require.NoError(t, s.closeStatementObjects())
	cleanupErr := errors.New("statement object shutdown failed")
	s.storeEngine = statementObjectCloseEngine{closeObjects: func() error { return cleanupErr }}
	require.ErrorIs(t, s.closeStatementObjects(), cleanupErr)
}

func TestCloseCNServiceStepsAttemptsAllAndAggregatesErrors(t *testing.T) {
	bootstrapErr := errors.New("bootstrap close failed")
	gossipErr := errors.New("gossip leave failed")

	var calls []string
	steps := []struct {
		name string
		err  error
	}{
		{name: "bootstrap", err: bootstrapErr},
		{name: "frontend"},
		{name: "task"},
		{name: "rpcs"},
		{name: "io-pipeline"},
		{name: "gossip", err: gossipErr},
		{name: "pipeline-server"},
		{name: "lock-service"},
		{name: "shard-service"},
		{name: "pipeline-client"},
	}

	closeSteps := make([]func() error, 0, len(steps))
	for _, step := range steps {
		closeSteps = append(closeSteps, func() error {
			calls = append(calls, step.name)
			return step.err
		})
	}

	err := closeCNServiceSteps(closeSteps...)
	require.ErrorIs(t, err, bootstrapErr)
	require.ErrorIs(t, err, gossipErr)
	require.Equal(t, []string{
		"bootstrap",
		"frontend",
		"task",
		"rpcs",
		"io-pipeline",
		"gossip",
		"pipeline-server",
		"lock-service",
		"shard-service",
		"pipeline-client",
	}, calls)
}

func TestServiceCloseDrainsAutoIncrementBeforeTxnRPC(t *testing.T) {
	moruntime.RunTest(t.Name(), func(rt moruntime.Runtime) {
		ctrl := gomock.NewController(t)
		locks := mock_lock.NewMockLockService(ctrl)
		locks.EXPECT().Close().Return(nil).Times(2)

		waiter := client.NewTimestampWaiter(rt.Logger())
		t.Cleanup(waiter.Close)
		commitTS := timestamp.Timestamp{PhysicalTime: 1}
		drainResult := make(chan error, 1)
		allocationDrained := false
		gcDrained := false
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().Close().DoAndReturn(func() error {
			if !gcDrained {
				return errors.New("transaction client closed before GC drained")
			}
			return nil
		})
		autoIncrement := mock_incr.NewMockAutoIncrementService(ctrl)
		autoIncrement.EXPECT().Close().Do(func() {
			waiter.NotifyLatestCommitTS(commitTS)
			allocationDrained = <-drainResult == nil
		})
		s := &service{
			cfg:             &Config{UUID: t.Name()},
			logger:          zap.NewNop(),
			stopper:         stopper.NewStopper(t.Name()),
			mo:              closeErrorMOServer{},
			server:          closeOnlyRPCServer{},
			lockService:     locks,
			_txnClient:      txnClient,
			timestampWaiter: waiter,
			incrservice:     autoIncrement,
			storeEngine: gcDrainEngine{closeGC: func() error {
				require.True(t, allocationDrained)
				gcDrained = true
				return nil
			}},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		go func() {
			_, err := waiter.GetTimestamp(ctx, commitTS)
			drainResult <- err
		}()
		require.NoError(t, s.Close())
		require.True(t, allocationDrained, "auto-increment wait must complete before the waiter closes")
	})
}

func TestServiceCloseDoesNotHangOnNeverReadyClusterAfterEarlyError(t *testing.T) {
	moruntime.RunTest(
		t.Name(),
		func(rt moruntime.Runtime) {
			frontendErr := errors.New("frontend close failed")
			refreshErr := errors.New("hakeeper refresh failed")
			hc := &testHAKClient{clusterErr: refreshErr}
			moCluster := clusterservice.NewMOCluster(t.Name(), hc, time.Hour)
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ls := mock_lock.NewMockLockService(ctrl)
			ls.EXPECT().Close().Return(nil).Times(2)
			sv := &service{
				cfg:              &Config{UUID: t.Name()},
				logger:           zap.NewNop(),
				stopper:          stopper.NewStopper("test-cn-close"),
				bootstrapService: &testBootService{},
				mo:               closeErrorMOServer{err: frontendErr},
				_hakeeperClient:  hc,
				moCluster:        moCluster,
				server:           closeOnlyRPCServer{},
				lockService:      ls,
			}

			done := make(chan error, 1)
			go func() {
				done <- sv.Close()
			}()

			select {
			case err := <-done:
				require.ErrorIs(t, err, frontendErr)
				require.Equal(t, 1, hc.closed)
			case <-time.After(time.Second):
				t.Fatal("service.Close blocked on never-ready cluster")
			}
		},
	)
}

func TestMakeRSSCacheEvictorEvictsMemoryCacheOnly(t *testing.T) {
	oldMemoryEvictor := evictMemoryCachesToCapacityPercent
	defer func() {
		evictMemoryCachesToCapacityPercent = oldMemoryEvictor
	}()

	memoryStarted := make(chan struct{})
	releaseMemory := make(chan struct{})

	evictMemoryCachesToCapacityPercent = func(ctx context.Context, targetPercent int64) map[string]int64 {
		close(memoryStarted)
		select {
		case <-releaseMemory:
		case <-ctx.Done():
		}
		return nil
	}

	done := make(chan struct{})
	go func() {
		makeRSSCacheEvictor(time.Second)(context.Background(), 50)
		close(done)
	}()

	require.Eventually(t, func() bool {
		select {
		case <-memoryStarted:
			return true
		default:
			return false
		}
	}, time.Second, time.Millisecond)

	close(releaseMemory)
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, time.Second, time.Millisecond)
}

func Test_InitServer(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := &Config{
		UUID:     "dd1dccb4-4d3c-41f8-b482-5251dc7a41bf",
		PortBase: 18000,
	}

	srv := &service{
		metadata: metadata.CNStore{
			UUID: cfg.UUID,
		},
		cfg: cfg,
		responsePool: &sync.Pool{
			New: func() any {
				return &pipeline.Message{}
			},
		},
		addressMgr: address.NewAddressManager(cfg.ServiceHost, cfg.PortBase),
	}
	srv.addressMgr.Register(0)

	WithTaskStorageFactory(nil)(srv)
	handler := func(
		ctx context.Context,
		cnAddr string,
		message morpc.Message,
		cs morpc.ClientSession,
		engine engine.Engine,
		fs fileservice.FileService,
		lockService lockservice.LockService,
		queryClient qclient.QueryClient,
		hakeeper logservice.CNHAKeeperClient,
		udfService udf.Service,
		cli client.TxnClient,
		aicm *defines.AutoIncrCacheManager,
		mAcquirer func() morpc.Message) error {
		return nil
	}
	WithMessageHandle(handler)(srv)

	require.Equal(t, srv.ID(), cfg.UUID)
	require.Equal(t, srv.SQLAddress(), cfg.SQLAddress)

	msg := &pipeline.Message{}

	srv.releaseMessage(msg)
	message := srv.acquireMessage()
	require.Equal(t, message.(*pipeline.Message).Sid, msg.Sid)

	var err error
	ctx := context.TODO()
	session := mock_morpc.NewMockClientSession(ctrl)
	msg.Cmd = pipeline.Method_PipelineMessage
	session.EXPECT().CreateCacheWithCancel(gomock.Any(), uint64(0), gomock.Any()).Return(&testMessageCache{}, nil)
	session.EXPECT().CreateCache(gomock.Any(), uint64(0)).Return(&testMessageCache{}, nil)
	session.EXPECT().DeleteCache(uint64(0)).Times(1)

	msg.Sid = pipeline.Status_WaitingNext
	err = srv.handleRequest(
		ctx,
		morpc.RPCMessage{
			Ctx:     ctx,
			Cancel:  func() {},
			Message: msg,
		},
		0,
		session,
	)
	require.Nil(t, err)

	msg.Sid = pipeline.Status_Last
	err = srv.handleRequest(
		ctx,
		morpc.RPCMessage{
			Ctx:     ctx,
			Cancel:  func() {},
			Message: msg,
		},
		0,
		session,
	)
	require.Nil(t, err)
}

type testMessageCache struct {
	cache []morpc.Message
}

func TestHandleAssemblePipelineDeletesCacheAndRejectsMixedNegotiation(t *testing.T) {
	t.Run("assembles and deletes", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		session := mock_morpc.NewMockClientSession(ctrl)
		ctx := context.Background()
		cache := &testMessageCache{cache: []morpc.Message{
			&pipeline.Message{Id: 42, Cmd: pipeline.Method_PipelineMessage, Data: []byte("a"), RequestedTeardownMode: pipeline.StreamTeardownMode_FinishAck},
			&pipeline.Message{Id: 42, Cmd: pipeline.Method_PipelineMessage, Data: []byte("b"), RequestedTeardownMode: pipeline.StreamTeardownMode_FinishAck},
		}}
		session.EXPECT().CreateCache(ctx, uint64(42)).Return(cache, nil)
		session.EXPECT().DeleteCache(uint64(42))
		final := &pipeline.Message{Id: 42, Cmd: pipeline.Method_PipelineMessage, Data: []byte("c"), RequestedTeardownMode: pipeline.StreamTeardownMode_FinishAck}
		require.NoError(t, handleAssemblePipeline(ctx, final, session))
		require.Equal(t, []byte("abc"), final.GetData())
	})

	t.Run("mixed teardown mode is protocol error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		session := mock_morpc.NewMockClientSession(ctrl)
		ctx := context.Background()
		cache := &testMessageCache{cache: []morpc.Message{
			&pipeline.Message{Id: 43, Cmd: pipeline.Method_PipelineMessage, RequestedTeardownMode: pipeline.StreamTeardownMode_LegacyClose},
		}}
		session.EXPECT().CreateCache(ctx, uint64(43)).Return(cache, nil)
		session.EXPECT().DeleteCache(uint64(43))
		final := &pipeline.Message{Id: 43, Cmd: pipeline.Method_PipelineMessage, RequestedTeardownMode: pipeline.StreamTeardownMode_FinishAck}
		require.Error(t, handleAssemblePipeline(ctx, final, session))
	})

	for _, tt := range []struct {
		name     string
		fragment *pipeline.Message
		final    *pipeline.Message
	}{
		{
			name: "mixed batch count credit is protocol error",
			fragment: &pipeline.Message{Id: 44, Cmd: pipeline.Method_PipelineMessage,
				RequestedTeardownMode:     pipeline.StreamTeardownMode_FinishAck,
				RequestedBatchCreditCount: 7, RequestedBatchCreditBytes: 1024},
			final: &pipeline.Message{Id: 44, Cmd: pipeline.Method_PipelineMessage,
				RequestedTeardownMode:     pipeline.StreamTeardownMode_FinishAck,
				RequestedBatchCreditCount: 8, RequestedBatchCreditBytes: 1024},
		},
		{
			name: "mixed batch byte credit is protocol error",
			fragment: &pipeline.Message{Id: 45, Cmd: pipeline.Method_PipelineMessage,
				RequestedTeardownMode:     pipeline.StreamTeardownMode_FinishAck,
				RequestedBatchCreditCount: 8, RequestedBatchCreditBytes: 1024},
			final: &pipeline.Message{Id: 45, Cmd: pipeline.Method_PipelineMessage,
				RequestedTeardownMode:     pipeline.StreamTeardownMode_FinishAck,
				RequestedBatchCreditCount: 8, RequestedBatchCreditBytes: 2048},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			session := mock_morpc.NewMockClientSession(ctrl)
			ctx := context.Background()
			cache := &testMessageCache{cache: []morpc.Message{tt.fragment}}
			session.EXPECT().CreateCache(ctx, tt.final.GetID()).Return(cache, nil)
			session.EXPECT().DeleteCache(tt.final.GetID())
			require.Error(t, handleAssemblePipeline(ctx, tt.final, session))
		})
	}
}

func (c *testMessageCache) Add(val morpc.Message) error {
	c.cache = append(c.cache, val)
	return nil
}

func (c *testMessageCache) Len() (int, error) {
	return len(c.cache), nil
}

func (c *testMessageCache) Pop() (morpc.Message, bool, error) {
	if len(c.cache) == 0 {
		return nil, false, nil
	}
	ret := c.cache[0]
	c.cache = c.cache[1:]
	return ret, true, nil
}

func (c *testMessageCache) Close() {
}

var _ bootstrap.Service = new(testBootService)

type testBootService struct {
	choice         int
	closeCount     int
	closeErr       error
	bootstrapErr   error
	bootstrapCount atomic.Int32
	bootstrapHook  func()
	maybeUpgrade   func()
}

func (boot *testBootService) Bootstrap(ctx context.Context) error {
	boot.bootstrapCount.Add(1)
	if boot.bootstrapHook != nil {
		boot.bootstrapHook()
	}
	return boot.bootstrapErr
}

func (boot *testBootService) BootstrapUpgrade(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (boot *testBootService) MaybeUpgradeTenant(ctx context.Context, tenantFetchFunc func() (int32, string, error), txnOp client.TxnOperator) (bool, error) {
	if boot.maybeUpgrade != nil {
		boot.maybeUpgrade()
	}
	if boot.choice == 1 {
		return false, moerr.NewInternalErrorNoCtx("return_err")
	}
	return true, nil
}

func (boot *testBootService) UpgradeTenant(ctx context.Context, tenantName string, retryCount uint32, isALLAccount bool) (bool, error) {
	if boot.choice == 1 {
		return false, moerr.NewInternalErrorNoCtx("return_err")
	}
	return true, nil
}

func (boot *testBootService) GetFinalVersion() string {
	return "2.0.0"
}

func (boot *testBootService) GetFinalVersionOffset() int32 {
	//TODO implement me
	panic("implement me")
}

func (boot *testBootService) Close() error {
	boot.closeCount++
	return boot.closeErr
}

func TestServiceStartBootstrapFailureCanBeRolledBack(t *testing.T) {
	moruntime.RunTest(
		t.Name(),
		func(rt moruntime.Runtime) {
			bootstrapErr := errors.New("bootstrap connection reset")
			bootstrapEntered := make(chan struct{})
			releaseBootstrap := make(chan struct{})
			boot := &testBootService{
				bootstrapErr: bootstrapErr,
				bootstrapHook: func() {
					close(bootstrapEntered)
					<-releaseBootstrap
				},
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			listenerAddr := listener.Addr().String()
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ls := mock_lock.NewMockLockService(ctrl)
			ls.EXPECT().Close().Return(nil).Times(2)
			txn := mock_frontend.NewMockTxnClient(ctrl)
			txn.EXPECT().Close().Return(nil)
			cfg := &Config{UUID: t.Name()}
			cfg.Txn.Trace.BufferSize = 1
			s := &service{
				cfg:              cfg,
				logger:           zap.NewNop(),
				stopper:          stopper.NewStopper("test-bootstrap-failure"),
				bootstrapService: boot,
				mo:               &listeningMOServer{listener: listener},
				server:           closeOnlyRPCServer{},
				lockService:      ls,
				_txnClient:       txn,
			}
			s.options.traceDataPath = t.TempDir()

			stopped := make(chan struct{})
			require.NoError(t, s.stopper.RunTask(func(ctx context.Context) {
				<-ctx.Done()
				close(stopped)
			}))

			startDone := make(chan error, 1)
			go func() {
				startDone <- s.Start()
			}()
			<-bootstrapEntered
			if s.lifecycleMu.TryLock() {
				s.lifecycleMu.Unlock()
				t.Fatal("Start did not own the lifecycle transition")
			}
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- s.Close()
			}()
			close(releaseBootstrap)

			err = <-startDone
			require.ErrorIs(t, err, bootstrapErr)
			require.NoError(t, <-closeDone)
			require.Nil(t, s.incrservice)
			require.Nil(t, s.txnTraceService)
			_, ok := rt.GetGlobalVariables(moruntime.AutoIncrementService)
			require.False(t, ok)
			_, ok = rt.GetGlobalVariables(moruntime.TxnTraceService)
			require.False(t, ok)

			err = s.Start()
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
			require.Equal(t, int32(1), boot.bootstrapCount.Load())
			require.Nil(t, s.incrservice)
			require.Nil(t, s.txnTraceService)
			_, ok = rt.GetGlobalVariables(moruntime.AutoIncrementService)
			require.False(t, ok)
			_, ok = rt.GetGlobalVariables(moruntime.TxnTraceService)
			require.False(t, ok)

			require.NoError(t, s.Close())
			require.Equal(t, 1, boot.closeCount)
			reused, err := net.Listen("tcp", listenerAddr)
			require.NoError(t, err)
			require.NoError(t, reused.Close())
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("rollback did not stop CN tasks")
			}
		},
	)
}

func TestBootstrapRetirementWaitsForTenantUpgradeConsumer(t *testing.T) {
	consumerEntered := make(chan struct{})
	releaseConsumer := make(chan struct{})
	closeAttempted := make(chan struct{})
	boot := &testBootService{
		maybeUpgrade: func() {
			close(consumerEntered)
			<-releaseConsumer
		},
	}
	s := &service{
		bootstrapService: boot,
		beforeBootstrapClose: func() {
			close(closeAttempted)
		},
	}

	upgradeDone := make(chan error, 1)
	go func() {
		upgradeDone <- s.CheckTenantUpgrade(context.Background(), 1)
	}()
	<-consumerEntered

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- s.closeBootstrapService()
	}()
	<-closeAttempted
	select {
	case err := <-closeDone:
		t.Fatalf("bootstrap retired while tenant upgrade was active: %v", err)
	default:
	}

	close(releaseConsumer)
	require.NoError(t, <-upgradeDone)
	require.NoError(t, <-closeDone)
	require.Equal(t, 1, boot.closeCount)
	require.Empty(t, s.GetFinalVersion())
	require.Error(t, s.CheckTenantUpgrade(context.Background(), 1))
}

func TestServiceCloseWaitsForTraceProducers(t *testing.T) {
	moruntime.RunTest(
		t.Name(),
		func(rt moruntime.Runtime) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ls := mock_lock.NewMockLockService(ctrl)
			ls.EXPECT().Close().Return(nil).Times(2)

			traceService, err := trace.NewService(
				t.TempDir(),
				t.Name(),
				nil,
				rt.Clock(),
				nil,
				trace.WithEnable(true, []uint64{1}),
				trace.WithBufferSize(8),
			)
			require.NoError(t, err)
			recordingTrace := &closeRecordingTraceService{
				Service: traceService,
				closed:  make(chan struct{}),
			}
			rt.SetGlobalVariables(moruntime.TxnTraceService, recordingTrace)

			startFinalEvent := make(chan struct{})
			finalEventSubmitted := make(chan struct{})
			objectCloseCalls := 0
			s := &service{
				cfg:             &Config{UUID: t.Name()},
				logger:          zap.NewNop(),
				stopper:         stopper.NewStopper("test-trace-close-order"),
				txnTraceService: recordingTrace,
				mo:              closeErrorMOServer{},
				server: closeOnlyRPCServer{onClose: func() {
					close(startFinalEvent)
				}},
				lockService: ls,
				storeEngine: statementObjectCloseEngine{closeObjects: func() error {
					select {
					case <-finalEventSubmitted:
					default:
						t.Error("object cleanup ran before pipeline handlers joined")
					}
					select {
					case <-recordingTrace.closed:
						t.Error("object cleanup ran after dependent service teardown")
					default:
					}
					objectCloseCalls++
					return nil
				}},
			}

			s.pipelines.wg.Add(1)
			go func() {
				defer s.pipelines.wg.Done()
				<-startFinalEvent
				select {
				case <-recordingTrace.closed:
					t.Error("trace closed before pipeline producer stopped")
				default:
				}
				recordingTrace.ApplyFlush(
					[]byte("txn"),
					1,
					timestamp.Timestamp{PhysicalTime: 1},
					timestamp.Timestamp{PhysicalTime: 2},
					1,
				)
				close(finalEventSubmitted)
			}()

			require.NoError(t, s.Close())
			require.NoError(t, s.Close())
			require.Equal(t, 1, objectCloseCalls)
			select {
			case <-finalEventSubmitted:
			default:
				t.Fatal("CN close returned before the final trace event was submitted")
			}
			select {
			case <-recordingTrace.closed:
			default:
				t.Fatal("trace service was not closed")
			}
		},
	)
}

func TestPipelineAdmissionRejectsRequestAlreadyReadDuringClose(t *testing.T) {
	moruntime.RunTest(t.Name(), func(moruntime.Runtime) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := listener.Addr().String()
		require.NoError(t, listener.Close())

		requestEntered := make(chan struct{})
		allowAdmission := make(chan struct{})
		requestHandled := make(chan struct{}, 1)
		s := &service{}
		_, release, admitted := s.admitPipelineHandler(context.Background())
		require.True(t, admitted)
		release()
		s.pipelines.beforeAdmission = func() {
			close(requestEntered)
			<-allowAdmission
		}
		s.requestHandler = func(
			context.Context,
			string,
			morpc.Message,
			morpc.ClientSession,
			engine.Engine,
			fileservice.FileService,
			lockservice.LockService,
			qclient.QueryClient,
			logservice.CNHAKeeperClient,
			udf.Service,
			client.TxnClient,
			*defines.AutoIncrCacheManager,
			func() morpc.Message,
		) error {
			requestHandled <- struct{}{}
			return nil
		}

		rpcServer, err := morpc.NewRPCServer(
			"test-pipeline-admission",
			addr,
			morpc.NewMessageCodec(t.Name(), func() morpc.Message {
				return cnclient.AcquireMessage()
			}),
			morpc.WithServerGoettyOptions(
				goetty.WithSessionReleaseMsgFunc(func(v any) {
					message := v.(morpc.RPCMessage)
					if !message.InternalMessage() {
						cnclient.ReleaseMessage(message.Message.(*pipeline.Message))
					}
				}),
			),
		)
		require.NoError(t, err)
		rpcServer.RegisterRequestHandler(s.handleRequest)
		require.NoError(t, rpcServer.Start())

		pipelineClient, err := cnclient.NewPipelineClient(t.Name(), "", &cnclient.PipelineConfig{})
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pipelineClient.Close())
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stream, err := pipelineClient.NewStream(ctx, addr)
		require.NoError(t, err)
		receiveC, err := stream.Receive()
		require.NoError(t, err)
		defer func() {
			require.NoError(t, stream.Close(true))
		}()

		message := &pipeline.Message{
			Id:  stream.ID(),
			Sid: pipeline.Status_Last,
		}
		require.NoError(t, stream.Send(ctx, message))
		select {
		case <-requestEntered:
		case <-ctx.Done():
			t.Fatal("RPC request did not reach the pre-admission hook")
		}

		require.NoError(t, s.closePipelineAdmission())
		require.NoError(t, rpcServer.Close())
		require.NoError(t, s.waitPipelineHandlers())
		close(allowAdmission)

		select {
		case response := <-receiveC:
			require.Nil(t, response)
		case <-ctx.Done():
			t.Fatal("RPC session did not terminate after admission rejected the request")
		}
		select {
		case <-requestHandled:
			t.Fatal("request entered pipeline execution after admission was closed")
		default:
		}
	})
}

func TestFragmentedPipelineCacheSurvivesHandlerRelease(t *testing.T) {
	moruntime.RunTest(t.Name(), func(moruntime.Runtime) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := listener.Addr().String()
		require.NoError(t, listener.Close())

		firstFragmentAdmitted := make(chan struct{})
		cacheScanned := make(chan struct{}, 4)
		assembled := make(chan []byte, 1)
		var admissions atomic.Int32
		s := &service{cfg: &Config{UUID: t.Name()}}
		s.pipelines.beforeAdmission = func() {
			if admissions.Add(1) == 1 {
				close(firstFragmentAdmitted)
			}
		}
		s.requestHandler = func(
			_ context.Context,
			_ string,
			message morpc.Message,
			_ morpc.ClientSession,
			_ engine.Engine,
			_ fileservice.FileService,
			_ lockservice.LockService,
			_ qclient.QueryClient,
			_ logservice.CNHAKeeperClient,
			_ udf.Service,
			_ client.TxnClient,
			_ *defines.AutoIncrCacheManager,
			_ func() morpc.Message,
		) error {
			assembled <- append([]byte(nil), message.(*pipeline.Message).GetData()...)
			return nil
		}

		rpcServer, err := morpc.NewRPCServer(
			"test-fragmented-pipeline-cache",
			addr,
			morpc.NewMessageCodec(t.Name(), func() morpc.Message {
				return cnclient.AcquireMessage()
			}),
			morpc.WithServerGoettyOptions(
				goetty.WithSessionReleaseMsgFunc(func(v any) {
					message := v.(morpc.RPCMessage)
					if !message.InternalMessage() {
						cnclient.ReleaseMessage(message.Message.(*pipeline.Message))
					}
				}),
			),
			morpc.WithServerDisableAutoCancelContext(),
			morpc.WithServerMessageCacheScanHookForTesting(func() {
				select {
				case cacheScanned <- struct{}{}:
				default:
				}
			}),
		)
		require.NoError(t, err)
		rpcServer.RegisterRequestHandler(s.handleRequest)
		require.NoError(t, rpcServer.Start())
		defer func() { require.NoError(t, rpcServer.Close()) }()

		pipelineClient, err := cnclient.NewPipelineClient(t.Name(), "", &cnclient.PipelineConfig{})
		require.NoError(t, err)
		defer func() { require.NoError(t, pipelineClient.Close()) }()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stream, err := pipelineClient.NewStream(ctx, addr)
		require.NoError(t, err)
		defer func() { require.NoError(t, stream.Close(true)) }()

		require.NoError(t, stream.Send(ctx, &pipeline.Message{
			Id:   stream.ID(),
			Cmd:  pipeline.Method_PipelineMessage,
			Sid:  pipeline.Status_WaitingNext,
			Data: []byte("first-"),
		}))
		select {
		case <-firstFragmentAdmitted:
		case <-ctx.Done():
			t.Fatal("first fragment was not admitted")
		}
		// Observe two completed MORPC cleanup scans. The fragmented cache must
		// survive both after the first per-handler context has been released.
		for range 2 {
			select {
			case <-cacheScanned:
			case <-ctx.Done():
				t.Fatal("message cache timeout scan did not run")
			}
		}
		require.NoError(t, stream.Send(ctx, &pipeline.Message{
			Id:   stream.ID(),
			Cmd:  pipeline.Method_PipelineMessage,
			Sid:  pipeline.Status_Last,
			Data: []byte("last"),
		}))
		select {
		case data := <-assembled:
			require.Equal(t, []byte("first-last"), data)
		case <-ctx.Done():
			t.Fatal("fragmented pipeline was not assembled")
		}
	})
}

func TestServiceCloseCancelsAdmittedPipeline(t *testing.T) {
	moruntime.RunTest(t.Name(), func(moruntime.Runtime) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ls := mock_lock.NewMockLockService(ctrl)
		ls.EXPECT().Close().Return(nil).Times(2)

		handlerStarted := make(chan struct{})
		handlerExited := make(chan struct{})
		var cancelCount atomic.Int32
		s := &service{
			cfg:         &Config{UUID: t.Name()},
			logger:      zap.NewNop(),
			stopper:     stopper.NewStopper("test-pipeline-cancel"),
			mo:          closeErrorMOServer{},
			server:      closeOnlyRPCServer{},
			lockService: ls,
		}
		s.requestHandler = func(
			ctx context.Context,
			_ string,
			_ morpc.Message,
			_ morpc.ClientSession,
			_ engine.Engine,
			_ fileservice.FileService,
			_ lockservice.LockService,
			_ qclient.QueryClient,
			_ logservice.CNHAKeeperClient,
			_ udf.Service,
			_ client.TxnClient,
			_ *defines.AutoIncrCacheManager,
			_ func() morpc.Message,
		) error {
			close(handlerStarted)
			<-ctx.Done()
			close(handlerExited)
			return ctx.Err()
		}

		err := s.handleRequest(
			context.Background(),
			morpc.RPCMessage{
				Message: &pipeline.Message{Sid: pipeline.Status_Last},
				Cancel:  func() { cancelCount.Add(1) },
			},
			0,
			nil,
		)
		require.NoError(t, err)
		select {
		case <-handlerStarted:
		case <-time.After(time.Second):
			t.Fatal("pipeline handler did not start")
		}

		closed := make(chan error, 1)
		go func() {
			closed <- s.Close()
		}()
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("CN close did not cancel the admitted pipeline")
		}
		select {
		case <-handlerExited:
		default:
			t.Fatal("CN close returned before the canceled pipeline exited")
		}
		require.Equal(t, int32(1), cancelCount.Load())
	})
}

func TestPipelineAdmissionRejectCancelsRequestOnce(t *testing.T) {
	s := &service{}
	require.NoError(t, s.closePipelineAdmission())
	var cancelCount atomic.Int32
	err := s.handleRequest(
		context.Background(),
		morpc.RPCMessage{
			Message: &pipeline.Message{Sid: pipeline.Status_Last},
			Cancel:  func() { cancelCount.Add(1) },
		},
		0,
		nil,
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrServiceUnavailable))
	require.Equal(t, int32(1), cancelCount.Load())
}

func TestPipelineEarlyReturnCancelsRequestOnce(t *testing.T) {
	t.Run("invalid fragment command", func(t *testing.T) {
		s := &service{}
		var cancelCount atomic.Int32
		err := s.handleRequest(
			context.Background(),
			morpc.RPCMessage{
				Message: &pipeline.Message{Sid: pipeline.Status_WaitingNext},
				Cancel:  func() { cancelCount.Add(1) },
			},
			0,
			nil,
		)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		require.Equal(t, int32(1), cancelCount.Load())
	})

	t.Run("assembly failure", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		session := mock_morpc.NewMockClientSession(ctrl)
		cache := &testMessageCache{cache: []morpc.Message{
			&pipeline.Message{
				Cmd:                   pipeline.Method_PipelineMessage,
				RequestedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
			},
		}}
		session.EXPECT().CreateCache(gomock.Any(), uint64(1)).Return(cache, nil)
		session.EXPECT().DeleteCache(uint64(1))
		s := &service{}
		var cancelCount atomic.Int32
		err := s.handleRequest(
			context.Background(),
			morpc.RPCMessage{
				Message: &pipeline.Message{
					Id:  1,
					Cmd: pipeline.Method_PipelineMessage,
					Sid: pipeline.Status_Last,
				},
				Cancel: func() { cancelCount.Add(1) },
			},
			0,
			session,
		)
		require.Error(t, err)
		require.Equal(t, int32(1), cancelCount.Load())
	})
}

func Test_tenant(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	boot := &testBootService{}

	sv := &service{
		bootstrapService: boot,
	}

	err := sv.CheckTenantUpgrade(ctx, 3)
	assert.Nil(t, err)

	err = sv.UpgradeTenant(ctx, "acc3", 1, true)
	assert.Nil(t, err)

	boot.choice = 1
	err = sv.CheckTenantUpgrade(ctx, 3)
	assert.Error(t, err)

	err = sv.UpgradeTenant(ctx, "acc3", 1, true)
	assert.Error(t, err)
}

func TestServiceCloseDrainsCDCCleanupBeforeRetiringGCReader(t *testing.T) {
	moruntime.RunTest(t.Name(), func(rt moruntime.Runtime) {
		ctrl := gomock.NewController(t)
		exec := mock_executor.NewMockSQLExecutor(ctrl)
		locks := mock_lock.NewMockLockService(ctrl)
		locks.EXPECT().Close().Return(nil).Times(2)
		hk := &gcReaderKeeper{}
		txns := mock_frontend.NewMockTxnClient(ctrl)
		entered, canceled, release, rolledBack := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })
		exec.EXPECT().Exec(gomock.Any(), cdc.CDCSQLBuilder.DeleteOrphanWatermarkSQL(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
				close(entered)
				<-ctx.Done()
				close(canceled)
				<-release
				close(rolledBack)
				return executor.Result{}, ctx.Err()
			})
		txns.EXPECT().Close().DoAndReturn(func() error {
			select {
			case <-rolledBack:
				return nil
			default:
				return errors.New("transaction client closed during CDC rollback")
			}
		})
		txns.EXPECT().MinTimestamp().DoAndReturn(func() timestamp.Timestamp {
			select {
			case <-rolledBack:
				return timestamp.Timestamp{}
			default:
				return timestamp.Timestamp{PhysicalTime: 42}
			}
		})
		s := &service{
			cfg: &Config{UUID: t.Name()}, logger: zap.NewNop(), stopper: stopper.NewStopper(t.Name()),
			lockService: locks, _txnClient: txns, _hakeeperClient: hk, sqlExecutor: exec,
			moCluster: clusterservice.NewMOCluster(t.Name(), hk, time.Hour, clusterservice.WithDisableRefresh()),
		}
		s.gcReader.Generation = "registered"
		s.tableDetector = cdc.InitTableDetector(rt, s.sqlExecutor, cdc.WithTableDetectorCleanupPeriod(time.Millisecond))
		d := cdc.GetTableDetector(t.Name())
		cb := func(map[uint32]cdc.TblMap) error { return nil }
		require.True(t, d.RegisterIfAbsent("task", 1, nil, nil, cb))
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("cleanup did not start")
		}
		runner := &crossDrainingRunner{testRunner: &testRunner{}, started: make(chan struct{}), otherCanceled: make(chan struct{})}
		s.task.runner = runner
		releaseRunner := sync.OnceFunc(func() { close(runner.otherCanceled) })
		defer releaseRunner()
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		select {
		case <-runner.started:
		case <-time.After(5 * time.Second):
			t.Fatal("CN did not stop its task runner")
		}
		ownerStopped := make(chan struct{})
		go func() { s.stopper.Stop(); close(ownerStopped) }()
		select {
		case <-ownerStopped:
		case <-time.After(5 * time.Second):
			t.Fatal("CN stopper did not finish while runner was draining")
		}
		// An already claimed task can finish registration until its runner exits.
		require.True(t, d.RegisterIfAbsent("claimed", 1, nil, nil, cb))
		releaseRunner()
		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("CN did not cancel cleanup")
		}
		late := make(chan bool, 1)
		go func() { late <- d.RegisterIfAbsent("late", 1, nil, nil, cb) }()
		select {
		case accepted := <-late:
			require.False(t, accepted)
		case <-time.After(5 * time.Second):
			t.Fatal("late registration blocked on rollback")
		}
		releaseOnce.Do(func() { close(release) })
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("CN did not close after rollback")
		}
		require.Len(t, hk.updates, 1)
		require.Equal(t, s.gcReader, hk.updates[0].Reader)
	})
}
