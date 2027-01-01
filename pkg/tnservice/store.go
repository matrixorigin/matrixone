// Copyright 2021 - 2022 Matrix Origin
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

package tnservice

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/shardservice"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/txn/service"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/address"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/status"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

var (
	retryCreateStorageInterval = time.Second * 5
)

// FJ_TNStoreHandlersDrained is triggered after all accepted TN handlers have
// left the active set and before replica, WAL, and storage teardown starts.
const FJ_TNStoreHandlersDrained = "fj/tn/store/handlers-drained"

// txnServerLifecycle is deliberately kept private so adding the ordered
// shutdown hooks does not change the public rpc.TxnServer contract. The
// production RPC server implements it; a server without these hooks cannot be
// safely drained before the TN storage is closed.
type txnServerLifecycle interface {
	Quiesce() error
	Drain(context.Context) error
}

// WithConfigAdjust set adjust config func
func WithConfigAdjust(adjustConfigFunc func(c *Config)) Option {
	return func(s *store) {
		s.options.adjustConfigFunc = adjustConfigFunc
	}
}

// WithBackendFilter set filtering txn.TxnRequest sent to other DNShard
func WithBackendFilter(filter func(morpc.Message, string) bool) Option {
	return func(s *store) {
		s.options.backendFilter = filter
	}
}

// WithHAKeeperClientFactory set hakeeper client factory
func WithHAKeeperClientFactory(factory func() (logservice.TNHAKeeperClient, error)) Option {
	return func(s *store) {
		s.options.hakeekerClientFactory = factory
	}
}

// WithLogServiceClientFactory set log service client factory
func WithLogServiceClientFactory(factory func(metadata.TNShard) (logservice.Client, error)) Option {
	return func(s *store) {
		s.options.logServiceClientFactory = factory
	}
}

// WithTaskStorageFactory setup the special task strorage factory
func WithTaskStorageFactory(factory taskservice.TaskStorageFactory) Option {
	return func(s *store) {
		s.task.storageFactory = factory
	}
}

// WithEmbeddedHeartbeatWakeup lets a single-TN test cluster share the
// existing heartbeat signal with its local HAKeeper. The cluster owns this
// buffered channel and never closes it, including across service restarts.
func WithEmbeddedHeartbeatWakeup(wakeup chan struct{}) Option {
	return func(s *store) {
		if cap(wakeup) > 0 {
			s.heartbeatWakeup = wakeup
		}
	}
}

// WithConfigData saves the data from the config file
func WithConfigData(data map[string]*logservicepb.ConfigItem) Option {
	return func(s *store) {
		if s.config == nil {
			s.config = util.NewConfigData(data)
		} else {
			util.MergeConfig(s.config, data)
		}
	}
}

type store struct {
	cfg                 *Config
	security            *morpc.Security
	rt                  runtime.Runtime
	sender              rpc.TxnSender
	server              rpc.TxnServer
	hakeeperClient      logservice.TNHAKeeperClient
	fileService         fileservice.FileService
	metadataFileService fileservice.ReplaceableFileService
	lockTableAllocator  lockservice.LockTableAllocator
	shardServer         shardservice.ShardServer
	moCluster           clusterservice.MOCluster
	replicas            *sync.Map
	stopper             *stopper.Stopper
	closeOnce           sync.Once
	closeErr            error
	quiesced            atomic.Bool
	localHandlers       localHandlerLifecycle
	heartbeatInFlight   atomic.Bool
	commandPollNeeded   atomic.Bool
	commandPollWakeup   chan struct{}
	heartbeatWakeup     chan struct{}
	commandMu           sync.Mutex
	lastCommandBatchID  uint64
	ackedCommandBatchID atomic.Uint64
	appliedCommandIDs   map[logservice.ScheduleCommandIdentity]struct{}
	lastCommandHash     [32]byte
	legacyDedupeArmed   bool

	options struct {
		logServiceClientFactory func(metadata.TNShard) (logservice.Client, error)
		hakeekerClientFactory   func() (logservice.TNHAKeeperClient, error)
		backendFilter           func(msg morpc.Message, backendAddr string) bool
		adjustConfigFunc        func(c *Config)
	}

	mu struct {
		sync.RWMutex
		metadata metadata.TNStore
	}

	task struct {
		sync.RWMutex
		serviceCreated bool
		serviceHolder  taskservice.TaskServiceHolder
		storageFactory taskservice.TaskStorageFactory
	}

	addressMgr address.AddressManager

	config *util.ConfigData
	// queryService for getting cache info from tnservice
	queryService queryservice.QueryService

	queryClient client.QueryClient
}

// localHandlerLifecycle covers requests dispatched through TxnSender's local
// fast path.  A sender may cache a handler, so checking quiesced only during
// lookup is insufficient; every invocation must acquire this lease.
type localHandlerLifecycle struct {
	sync.Mutex
	quiesced bool
	active   int
	zero     chan struct{}
}

func (s *store) quiesceLocalHandlers() {
	s.localHandlers.Lock()
	if s.localHandlers.zero == nil {
		s.localHandlers.zero = make(chan struct{})
	}
	s.localHandlers.quiesced = true
	if s.localHandlers.active == 0 {
		select {
		case <-s.localHandlers.zero:
		default:
			close(s.localHandlers.zero)
		}
	}
	s.localHandlers.Unlock()
}

func (s *store) acquireLocalHandler() (func(), bool) {
	s.localHandlers.Lock()
	defer s.localHandlers.Unlock()
	if s.localHandlers.zero == nil {
		s.localHandlers.zero = make(chan struct{})
	}
	if s.localHandlers.quiesced {
		return nil, false
	}
	if s.localHandlers.active == 0 {
		// A closed zero channel belongs to the previous drain epoch.  Keep a
		// fresh channel for the handler that is about to become active.
		select {
		case <-s.localHandlers.zero:
			s.localHandlers.zero = make(chan struct{})
		default:
		}
	}
	s.localHandlers.active++
	return func() { s.releaseLocalHandler() }, true
}

func (s *store) releaseLocalHandler() {
	s.localHandlers.Lock()
	if s.localHandlers.active > 0 {
		s.localHandlers.active--
	}
	if s.localHandlers.quiesced && s.localHandlers.active == 0 {
		select {
		case <-s.localHandlers.zero:
		default:
			close(s.localHandlers.zero)
		}
	}
	s.localHandlers.Unlock()
}

func (s *store) drainLocalHandlers(ctx context.Context) error {
	s.localHandlers.Lock()
	if s.localHandlers.zero == nil {
		s.localHandlers.zero = make(chan struct{})
		if s.localHandlers.active == 0 {
			close(s.localHandlers.zero)
		}
	}
	zero := s.localHandlers.zero
	s.localHandlers.Unlock()
	select {
	case <-zero:
		return nil
	case <-ctx.Done():
		return errors.Join(rpc.ErrTxnDrainTimeout, ctx.Err())
	}
}

// NewService create TN Service
func NewService(
	cfg *Config,
	rt runtime.Runtime,
	fileService fileservice.FileService,
	publish func(Service),
	opts ...Option) (result Service, err error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if publish == nil {
		return nil, moerr.NewInvalidStateNoCtx("TN service requires an owner")
	}
	security, err := morpc.NewTNSecurity(cfg.Security)
	if err != nil {
		return nil, err
	}

	configKVMap, _ := dumpTnConfig(*cfg)
	opts = append(opts, WithConfigData(configKVMap))
	security.Apply(&cfg.RPC)

	// start common stuff
	engine.InitTAEMPool()

	// get metadata fs
	metadataFS, err := fileservice.Get[fileservice.ReplaceableFileService](fileService, defines.LocalFileServiceName)
	if err != nil {
		return nil, err
	}

	s := &store{
		cfg:                 cfg,
		security:            security,
		rt:                  rt,
		fileService:         fileService,
		metadataFileService: metadataFS,
		heartbeatWakeup:     make(chan struct{}, 1),
		addressMgr:          address.NewAddressManager(cfg.ServiceHost, cfg.PortBase),
	}
	constructed := false
	defer func() {
		if !constructed {
			if closeErr := s.Close(); closeErr != nil {
				result = s
				s.rt.Logger().Error("failed to retire TN construction", zap.Error(closeErr))
			}
		}
	}()
	publish(s)
	for _, opt := range opts {
		opt(s)
	}
	s.registerServices()
	s.replicas = &sync.Map{}
	s.stopper = stopper.NewStopper("dn-store",
		stopper.WithLogger(s.rt.Logger().RawLogger()))
	s.mu.metadata = metadata.TNStore{UUID: cfg.UUID}
	if s.options.adjustConfigFunc != nil {
		s.options.adjustConfigFunc(s.cfg)
	}

	if err := s.initClocker(); err != nil {
		return nil, err
	}
	if err := s.initHAKeeperClient(); err != nil {
		return nil, err
	}
	s.initLockTableAllocator()
	s.initShardServer()
	if err := s.initTxnSender(); err != nil {
		return nil, err
	}
	if err := s.initTxnServer(s.sender); err != nil {
		return nil, err
	}
	if err := s.initMetadata(); err != nil {
		return nil, err
	}
	if s.queryClient, err = client.NewQueryClient(s.cfg.UUID, s.cfg.RPC); err != nil {
		return nil, err
	}

	if err := s.initQueryService(cfg.InStandalone); err != nil {
		return nil, err
	}

	s.initTaskHolder()
	s.initSqlWriterFactory()
	s.setupStatusServer()
	ioutil.Start(cfg.UUID)
	constructed = true
	return s, nil
}

func (s *store) Start() error {
	if s.quiesced.Load() {
		return moerr.NewInvalidStateNoCtx("TN service is closed")
	}
	if err := s.startTNShards(); err != nil {
		return err
	}
	if err := s.server.Start(); err != nil {
		return err
	}
	if s.queryService != nil {
		if err := s.queryService.Start(); err != nil {
			return err
		}
	}
	s.rt.SubLogger(runtime.SystemInit).Info("dn heartbeat task started")
	return s.stopper.RunTask(s.controlTask)
}

func (s *store) Close() error {
	s.closeOnce.Do(func() { s.closeErr = s.close() })
	return s.closeErr
}

func (s *store) drainHandlers(ctx context.Context) error {
	// Stop accepting new RPCs first, but keep replicas, WAL and storage alive
	// while already accepted handlers finish. This prevents an in-flight commit
	// from observing a cancelled replica context before WAL durability settles.
	s.quiesced.Store(true)
	s.quiesceLocalHandlers()
	if s.server != nil {
		lifecycle, ok := s.server.(txnServerLifecycle)
		if !ok {
			return moerr.NewInternalErrorNoCtx("txn server does not support lifecycle drain")
		}
		if err := lifecycle.Quiesce(); err != nil {
			return err
		}
		if err := lifecycle.Drain(ctx); err != nil {
			return err
		}
	}
	return s.drainLocalHandlers(ctx)
}

func (s *store) close() error {
	// Both network and cached local dispatch share the same drain budget.
	// Starting a fresh local deadline after network drain could double it.
	drainCtx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	err := s.drainHandlers(drainCtx)
	cancel()
	if err != nil {
		return err
	}
	fault.TriggerFault(FJ_TNStoreHandlersDrained)

	// No handler can acquire a replica after the drain gate. It is now safe to
	// cancel replica start contexts and close their storage.
	if s.replicas != nil {
		s.replicas.Range(func(_, value any) bool {
			r := value.(*replica)
			r.cancelStart(false)
			return true
		})
	}
	if s.stopper != nil {
		s.stopper.Stop()
	}
	if s.moCluster != nil {
		s.moCluster.Close()
		runtime.ServiceRuntime(s.cfg.UUID).CompareAndDeleteGlobalVariables(runtime.ClusterService, s.moCluster)
	}

	err = nil
	if s.queryService != nil {
		err = errors.Join(err, s.queryService.Close())
	}
	if s.shardServer != nil {
		err = errors.Join(err, s.shardServer.Close())
	}
	if s.server != nil {
		err = errors.Join(err, s.server.Close())
	}
	if s.replicas != nil {
		s.replicas.Range(func(_, value any) bool {
			r := value.(*replica)
			err = errors.Join(err, r.close(false))
			return true
		})
	}
	s.task.RLock()
	ts := s.task.serviceHolder
	s.task.RUnlock()
	if ts != nil {
		err = errors.Join(err, ts.Close())
	}
	if s.sender != nil {
		err = errors.Join(err, s.sender.Close())
	}
	if s.lockTableAllocator != nil {
		err = errors.Join(err, s.lockTableAllocator.Close())
	}
	if s.hakeeperClient != nil {
		err = errors.Join(err, s.hakeeperClient.Close())
	}
	if s.queryClient != nil {
		err = errors.Join(err, s.queryClient.Close())
	}
	// stop I/O pipeline
	ioutil.Stop(s.cfg.UUID)
	return err
}

func (s *store) StartTNReplica(shard metadata.TNShard) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.createReplicaLocked(shard)
}

func (s *store) CloseTNReplica(shard metadata.TNShard) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.removeReplicaLocked(shard.ShardID)
}

func (s *store) startTNShards() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, shard := range s.mu.metadata.Shards {
		if err := s.createReplicaLocked(shard); err != nil {
			return err
		}
	}
	return nil
}

func (s *store) getTNShardInfo() []logservicepb.TNShardInfo {
	var shards []logservicepb.TNShardInfo
	s.replicas.Range(func(_, value any) bool {
		r := value.(*replica)
		if !r.started() {
			return true
		}
		shards = append(shards, logservicepb.TNShardInfo{
			ShardID:   r.shard.ShardID,
			ReplicaID: r.shard.ReplicaID,
		})
		return true
	})
	return shards
}

func (s *store) createReplicaLocked(shard metadata.TNShard) error {
	r := newReplica(shard, s.rt)
	v, ok := s.replicas.LoadOrStore(shard.ShardID, r)
	if ok {
		s.rt.Logger().Debug("DNShard already created",
			zap.String("new", shard.DebugString()),
			zap.String("exist", v.(*replica).shard.DebugString()))
		return nil
	}

	err := s.stopper.RunTask(func(stopperCtx context.Context) {
		stopCancelPropagation := propagateReplicaStopperCancellation(stopperCtx, r)
		defer stopCancelPropagation()

		for {
			select {
			case <-stopperCtx.Done():
				r.cancelStart(false)
				r.finishStart(stopperCtx.Err())
				return
			case <-r.createCtx.Done():
				r.finishStart(r.createCtx.Err())
				return
			default:
				storage, err := s.createTxnStorage(r.createCtx, shard, s.server)
				if err != nil {
					r.logger.Error("start DNShard failed",
						zap.Error(err))
					if err := waitCreateRetry(stopperCtx, r.createCtx); err != nil {
						if stopperCtx.Err() != nil {
							r.cancelStart(false)
						}
						r.finishStart(err)
						return
					}
					continue
				}

				if stopperCtx.Err() != nil {
					r.cancelStart(false)
				}
				if !r.reserveStart() {
					if err := r.closeStorage(storage); err != nil {
						r.logger.Error("close canceled DNShard storage failed",
							zap.Error(err))
					}
					r.finishStart(r.createCtx.Err())
					return
				}

				err = r.startReserved(
					service.NewTxnService(
						s.cfg.UUID,
						shard,
						storage,
						s.sender,
						s.cfg.Txn.ZombieTimeout.Duration,
						s.lockTableAllocator,
					),
				)
				if err != nil {
					r.logger.Fatal("start DNShard failed",
						zap.Error(err))
				}
				if err == nil && r.started() {
					s.notifyHeartbeat()
				}
				return
			}
		}
	})
	if err != nil {
		r.cancelStart(false)
		r.finishStart(err)
		s.replicas.CompareAndDelete(shard.ShardID, r)
		return err
	}

	s.addTNShardLocked(shard)
	return nil
}

func propagateReplicaStopperCancellation(
	stopperCtx context.Context,
	r *replica,
) func() bool {
	return context.AfterFunc(stopperCtx, func() {
		r.cancelStart(false)
	})
}

func waitCreateRetry(stopperCtx, createCtx context.Context) error {
	timer := time.NewTimer(retryCreateStorageInterval)
	defer timer.Stop()
	select {
	case <-stopperCtx.Done():
		return stopperCtx.Err()
	case <-createCtx.Done():
		return createCtx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *store) removeReplicaLocked(tnShardID uint64) error {
	if r := s.getReplica(tnShardID); r != nil {
		err := r.close(true)
		s.replicas.CompareAndDelete(tnShardID, r)
		s.removeTNShardLocked(tnShardID)
		return err
	}
	return nil
}

func (s *store) getReplica(id uint64) *replica {
	v, ok := s.replicas.Load(id)
	if !ok {
		return nil
	}
	return v.(*replica)
}

func (s *store) initTxnSender() error {
	s.cfg.RPC.BackendOptions = append(s.cfg.RPC.BackendOptions,
		morpc.WithBackendFilter(func(m morpc.Message, backendAddr string) bool {
			return s.options.backendFilter == nil || s.options.backendFilter(m.(*txn.TxnRequest), backendAddr)
		}))
	cfg := s.cfg.RPC
	cfg.BackendOptions = append(slices.Clone(cfg.BackendOptions), morpc.WithBackendSecurity(s.security.ForTN()))
	sender, err := rpc.NewSender(
		cfg,
		s.rt,
		rpc.WithSenderLocalDispatch(s.dispatchLocalRequest))
	if err != nil {
		return err
	}
	s.sender = sender
	return nil
}

func (s *store) initTxnServer(sender rpc.TxnSender) error {
	server, err := rpc.NewTxnServer(
		s.txnServiceListenAddr(),
		s.rt,
		rpc.WithServerQueueBufferSize(s.cfg.RPC.ServerBufferQueueSize),
		rpc.WithServerQueueWorkers(s.cfg.RPC.ServerWorkers),
		rpc.WithServerMaxMessageSize(int(s.cfg.RPC.MaxMessageSize)),
		rpc.WithServerEnableCompress(s.cfg.RPC.EnableCompress),
		rpc.WithServerSecurity(s.security),
		rpc.WithTxnSender(sender))
	if err != nil {
		return err
	}
	s.server = server
	s.registerRPCHandlers()
	return nil
}

func (s *store) initClocker() error {
	if s.rt.Clock() == nil {
		return moerr.NewBadConfigNoCtx("missing txn clock")
	}
	return nil
}

func (s *store) initLockTableAllocator() {
	lockservice.NewLockTableAllocator(
		s.cfg.UUID,
		s.lockServiceListenAddr(),
		s.cfg.LockService.KeepBindTimeout.Duration,
		s.cfg.RPC,
		func(owner lockservice.LockTableAllocator) { s.lockTableAllocator = owner },
	)
}

func (s *store) initShardServer() {
	if !s.cfg.ShardService.Enable {
		return
	}

	s.cfg.ShardService.RPC = s.cfg.RPC
	s.cfg.ShardService.ListenAddress = s.shardServiceListenAddr()
	shardservice.NewShardServer(s.cfg.ShardService, s.rt.Logger(), func(owner shardservice.ShardServer) { s.shardServer = owner })
}

func (s *store) initHAKeeperClient() error {
	if s.options.hakeekerClientFactory != nil {
		client, err := s.options.hakeekerClientFactory()
		if err != nil {
			return err
		}
		s.hakeeperClient = client
		s.initClusterService()
		return nil
	}

	ctx, cancel := context.WithTimeoutCause(context.Background(), s.cfg.HAKeeper.DiscoveryTimeout.Duration, moerr.CauseInitHAKeeperClient)
	defer cancel()
	client, err := logservice.NewTNHAKeeperClient(ctx, s.cfg.UUID, s.cfg.HAKeeper.ClientConfig)
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	s.hakeeperClient = client
	s.initClusterService()
	return nil
}

func (s *store) initClusterService() {
	s.moCluster = clusterservice.NewMOCluster(
		s.cfg.UUID,
		s.hakeeperClient,
		s.cfg.Cluster.RefreshInterval.Duration,
	)
	runtime.ServiceRuntime(s.cfg.UUID).SetGlobalVariables(runtime.ClusterService, s.moCluster)
}

// initQueryService
// inStandalone:
//
//	true: tn is boosted in a standalone cluster. cn has a queryservice already.
//	false: tn is boosted in an independent process. tn needs a queryservice.
func (s *store) initQueryService(inStandalone bool) error {
	if inStandalone {
		return nil
	}
	var err error
	s.queryService, err = queryservice.NewQueryService(s.cfg.UUID,
		s.queryServiceListenAddr(), s.cfg.RPC)
	if err != nil {
		return err
	}
	s.initQueryCommandHandler()
	return nil
}

func (s *store) initQueryCommandHandler() {
	s.queryService.AddHandleFunc(query.CmdMethod_GetCacheInfo, s.handleGetCacheInfo, false)
	s.queryService.AddHandleFunc(query.CmdMethod_GetLatestBind, s.handleGetLatestBind, false)
}

func (s *store) handleGetCacheInfo(ctx context.Context, req *query.Request, resp *query.Response, _ *morpc.Buffer) error {
	resp.GetCacheInfoResponse = new(query.GetCacheInfoResponse)
	perfcounter.GetCacheStats(func(infos []*query.CacheInfo) {
		for _, info := range infos {
			if info != nil {
				resp.GetCacheInfoResponse.CacheInfoList = append(resp.GetCacheInfoResponse.CacheInfoList, info)
			}
		}
	})

	return nil
}

func (s *store) handleGetLatestBind(ctx context.Context, req *query.Request, resp *query.Response, _ *morpc.Buffer) error {
	resp.GetLatestBind = &query.GetLatestBindResponse{
		Bind: s.lockTableAllocator.GetLatest(
			req.GetLatestBind.GroupID,
			req.GetLatestBind.TableID).
			DebugString(),
	}
	return nil
}

func (s *store) setupStatusServer() {
	ss, ok := runtime.ServiceRuntime(s.cfg.UUID).GetGlobalVariables(runtime.StatusServer)
	if ok {
		ss.(*status.Server).SetHAKeeperClient(s.hakeeperClient)
	}

}

func (s *store) GetLockTableAllocator() lockservice.LockTableAllocator {
	return s.lockTableAllocator
}
