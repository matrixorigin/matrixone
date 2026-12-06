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

/*
Package logservice implement MO's LogService component.
*/
package logservice

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/lni/dragonboat/v4"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/checkers/tnservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

const (
	LogServiceRPCName = "logservice-server"
)

type Lsn = uint64

type LogRecord = pb.LogRecord

// TODO: move this to a better place
func firstError(err1 error, err2 error) error {
	if err1 != nil {
		return err1
	}
	return err2
}

// Service is the top layer component of a log service node. It manages the
// underlying log store which in turn manages all log shards including the
// HAKeeper shard. The Log Service component communicates with LogService
// clients owned by TN nodes and the HAKeeper service via network, it can
// be considered as the interface layer of the LogService.
type Service struct {
	cfg         Config
	runtime     runtime.Runtime
	store       *store
	server      morpc.RPCServer
	pool        *sync.Pool
	respPool    *sync.Pool
	stopper     *stopper.Stopper
	haClient    LogHAKeeperClient
	fileService fileservice.FileService
	heartbeatC  chan struct{}
	options     struct {
		// morpc client would filter remote backend via this
		backendFilter func(msg morpc.Message, backendAddr string) bool
	}

	task struct {
		sync.RWMutex
		created        bool
		holder         taskservice.TaskServiceHolder
		storageFactory taskservice.TaskStorageFactory
	}

	config      *util.ConfigData
	walRecovery struct {
		configured  bool
		coordinator bool
		pending     atomic.Bool
	}

	// dataSync is used to sync data to other modules.
	dataSync DataSync

	closeOnce sync.Once
	closeErr  error
}

func NewService(
	cfg Config,
	fileService fileservice.FileService,
	shutdownC chan struct{},
	opts ...Option,
) (*Service, error) {
	cfg.Fill()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	configKVMap, _ := dumpLogConfig(cfg)
	opts = append(opts, WithConfigData(configKVMap))

	service := &Service{
		cfg:         cfg,
		stopper:     stopper.NewStopper("log-service"),
		fileService: fileService,
		heartbeatC:  make(chan struct{}, 1),
	}
	constructed := false
	defer func() {
		if !constructed {
			if err := service.Close(); err != nil {
				logutil.GetGlobalLogger().Error(
					"failed to close log service construction",
					zap.Error(err),
				)
			}
		}
	}()
	for _, opt := range opts {
		opt(service)
	}
	if service.runtime == nil {
		service.runtime = runtime.DefaultRuntime()
	}

	tnservice.InitCheckState(cfg.UUID)

	var onReplicaChanged func(shardID uint64, replicaID uint64, typ ChangeType)
	if service.dataSync != nil {
		onReplicaChanged = service.dataSync.NotifyReplicaID
	}
	store, err := newLogStore(cfg, service.getTaskService, onReplicaChanged, service.runtime, fileService)
	if err != nil {
		service.runtime.Logger().Error("failed to create log store", zap.Error(err))
		return nil, err
	}
	service.store = store
	store.bootstrapCommandsAdded = service.requestHeartbeat
	if err := store.loadMetadata(); err != nil {
		return nil, err
	}
	startCtx, cancelStart := context.WithCancel(context.Background())
	if shutdownC != nil {
		done := make(chan struct{})
		defer close(done)
		go func() {
			select {
			case <-shutdownC:
				cancelStart()
			case <-done:
			}
		}()
	}
	defer cancelStart()
	if err := store.startReplicas(startCtx); err != nil {
		return nil, err
	}
	pool := &sync.Pool{}
	pool.New = func() interface{} {
		return &RPCRequest{pool: pool}
	}
	respPool := &sync.Pool{}
	respPool.New = func() interface{} {
		return &RPCResponse{pool: respPool}
	}
	mf := func() morpc.Message {
		return pool.Get().(*RPCRequest)
	}

	var codecOpts []morpc.CodecOption
	codecOpts = append(codecOpts, morpc.WithCodecPayloadCopyBufferSize(16*1024),
		morpc.WithCodecEnableChecksum(),
		morpc.WithCodecMaxBodySize(int(cfg.RPC.MaxMessageSize)))
	if cfg.RPC.EnableCompress {
		codecOpts = append(codecOpts, morpc.WithCodecEnableCompress(malloc.GetDefault(nil)))
	}

	// TODO: check and fix all these magic numbers
	codec := morpc.NewMessageCodec(cfg.UUID, mf, codecOpts...)
	server, err := morpc.NewRPCServer(LogServiceRPCName, cfg.LogServiceListenAddr(), codec,
		morpc.WithServerGoettyOptions(goetty.WithSessionReleaseMsgFunc(func(i interface{}) {
			msg := i.(morpc.RPCMessage)
			if !msg.InternalMessage() {
				respPool.Put(msg.Message)
			}
		})),
		morpc.WithServerLogger(service.runtime.Logger().RawLogger()),
	)
	if err != nil {
		return nil, err
	}

	service.server = server
	service.pool = pool
	service.respPool = respPool
	if cfg.BootstrapConfig.Restore.Enabled {
		// Set this before the heartbeat worker starts. The status is carried in
		// LogStore heartbeats, so whichever HAKeeper replica becomes leader can
		// keep the cluster out of Running state until replay completes.
		service.walRecovery.configured = true
		service.walRecovery.coordinator = cfg.BootstrapConfig.Restore.WALDataPath != ""
		service.walRecovery.pending.Store(true)
	}

	server.RegisterRequestHandler(service.handleRPCRequest)
	// TODO: before making the service available to the outside world, restore all
	// replicas already known to the local store
	if err := server.Start(); err != nil {
		service.runtime.SubLogger(runtime.SystemInit).Error("failed to start the server", zap.Error(err))
		return nil, err
	}
	// start the heartbeat worker
	if !cfg.DisableWorkers {
		if err := service.stopper.RunNamedTask("log-heartbeat-worker", func(ctx context.Context) {
			service.runtime.SubLogger(runtime.SystemInit).Info("logservice heartbeat worker started")

			// transfer morpc options via context
			ctx = SetBackendOptions(ctx, service.getBackendOptions()...)
			ctx = SetClientOptions(ctx, service.getClientOptions()...)
			service.heartbeatWorker(ctx)
		}); err != nil {
			return nil, err
		}
	}
	service.initTaskHolder()
	service.initSqlWriterFactory()
	constructed = true
	return service, nil
}

// NewServiceWithRetry mainly used in tests which create new service.
// If an error occurred and the error is syscall.EADDRINUSE, retry to
// create a new service instance.
func NewServiceWithRetry(
	genCfg func() Config,
	fileService fileservice.FileService,
	shutdownC chan struct{},
	opts ...Option,
) (*Service, error) {
	for {
		s, err := NewService(genCfg(), fileService, shutdownC, opts...)
		if err != nil {
			if strings.Contains(err.Error(), "address already in use") {
				continue
			}
			return nil, err
		}
		return s, nil
	}
}

func (s *Service) Start() error {
	return nil
}

func (s *Service) Close() (err error) {
	s.closeOnce.Do(func() {
		s.stopper.Stop()
		if s.haClient != nil {
			s.closeErr = firstError(s.closeErr, s.haClient.Close())
		}
		if s.server != nil {
			s.closeErr = firstError(s.closeErr, s.server.Close())
		}
		if s.store != nil {
			s.closeErr = firstError(s.closeErr, s.store.close())
		}
		s.task.RLock()
		ts := s.task.holder
		s.task.RUnlock()
		if ts != nil {
			s.closeErr = firstError(s.closeErr, ts.Close())
		}
		// Log RPC handlers append to dataSync. Close the RPC ingress before
		// retiring that consumer so no accepted request can use it after close.
		if s.dataSync != nil {
			s.closeErr = firstError(s.closeErr, s.dataSync.Close())
		}
	})
	return s.closeErr
}

func (s *Service) ID() string {
	return s.store.id()
}

func (s *Service) handleRPCRequest(
	ctx context.Context,
	msg morpc.RPCMessage,
	seq uint64,
	cs morpc.ClientSession) error {
	ctx, span := trace.Debug(ctx, "Service.handleRPCRequest")
	defer span.End()

	req := msg.Message
	rr, ok := req.(*RPCRequest)
	if !ok {
		panic("unexpected message type")
	}
	defer rr.Release()
	resp, records := s.handle(ctx, rr.Request, rr.GetPayloadField())
	if s.cfg.EnableFaultInjection && resp.ErrorCode == 0 && fault.Status() &&
		shouldDropLogServiceReply(ctx, rr.Method) {
		return nil
	}
	var recs []byte
	if len(records.Records) > 0 {
		recs = MustMarshal(&records)
	}
	resp.RequestID = rr.RequestID
	response := s.respPool.Get().(*RPCResponse)
	response.Response = resp
	response.payload = recs
	return cs.Write(ctx, response)
}

func (s *Service) handle(ctx context.Context, req pb.Request,
	payload []byte) (pb.Response, pb.LogRecordResponse) {
	ctx, span := trace.Debug(ctx, "Service.handle."+req.Method.String())
	defer span.End()
	switch req.Method {
	case pb.TSO_UPDATE:
		return s.handleTsoUpdate(ctx, req), pb.LogRecordResponse{}
	case pb.APPEND:
		return s.handleAppend(ctx, req, payload, false), pb.LogRecordResponse{}
	case pb.APPEND_WAL:
		return s.handleAppend(ctx, req, payload, true), pb.LogRecordResponse{}
	case pb.READ:
		return s.handleRead(ctx, req)
	case pb.TRUNCATE:
		return s.handleTruncate(ctx, req), pb.LogRecordResponse{}
	case pb.TRUNCATE_WAL:
		return s.handleTruncateWAL(ctx, req), pb.LogRecordResponse{}
	case pb.GET_TRUNCATE:
		return s.handleGetTruncatedIndex(ctx, req), pb.LogRecordResponse{}
	case pb.UPDATE_LEASEHOLDER_ID:
		return s.handleUpdateLeaseholderID(ctx, req), pb.LogRecordResponse{}
	case pb.CONNECT:
		return s.handleConnect(ctx, req), pb.LogRecordResponse{}
	case pb.CONNECT_RO:
		return s.handleConnectRO(ctx, req), pb.LogRecordResponse{}
	case pb.LOG_HEARTBEAT:
		return s.handleLogHeartbeat(ctx, req), pb.LogRecordResponse{}
	case pb.CN_HEARTBEAT:
		return s.handleCNHeartbeat(ctx, req), pb.LogRecordResponse{}
	case pb.CN_ALLOCATE_ID:
		return s.handleCNAllocateID(ctx, req), pb.LogRecordResponse{}
	case pb.TN_HEARTBEAT:
		return s.handleTNHeartbeat(ctx, req), pb.LogRecordResponse{}
	case pb.CHECK_HAKEEPER:
		return s.handleCheckHAKeeper(ctx, req), pb.LogRecordResponse{}
	case pb.GET_CLUSTER_DETAILS:
		return s.handleGetClusterDetails(ctx, req), pb.LogRecordResponse{}
	case pb.GET_CLUSTER_STATE:
		return s.handleGetCheckerState(ctx, req), pb.LogRecordResponse{}
	case pb.GET_SHARD_INFO:
		return s.handleGetShardInfo(ctx, req), pb.LogRecordResponse{}
	case pb.GET_COMMITTED_SHARD_MEMBERSHIP:
		return s.handleGetCommittedShardMembership(ctx, req), pb.LogRecordResponse{}
	case pb.UPDATE_CN_LABEL:
		return s.handleUpdateCNLabel(ctx, req), pb.LogRecordResponse{}
	case pb.UPDATE_CN_WORK_STATE:
		return s.handleUpdateCNWorkState(ctx, req), pb.LogRecordResponse{}
	case pb.PATCH_CN_STORE:
		return s.handlePatchCNStore(ctx, req), pb.LogRecordResponse{}
	case pb.DELETE_CN_STORE:
		return s.handleDeleteCNStore(ctx, req), pb.LogRecordResponse{}
	case pb.PROXY_HEARTBEAT:
		return s.handleProxyHeartbeat(ctx, req), pb.LogRecordResponse{}
	case pb.UPDATE_NON_VOTING_REPLICA_NUM:
		return s.handleUpdateNonVotingReplicaNum(ctx, req), pb.LogRecordResponse{}
	case pb.UPDATE_NON_VOTING_LOCALITY:
		return s.handleUpdateNonVotingLocality(ctx, req), pb.LogRecordResponse{}
	case pb.GET_LATEST_LSN:
		return s.handleGetLatestLsn(ctx, req), pb.LogRecordResponse{}
	case pb.SET_REQUIRED_LSN:
		return s.handleSetRequiredLsn(ctx, req), pb.LogRecordResponse{}
	case pb.SET_REQUIRED_LSN_IF_CURRENT:
		return s.handleSetRequiredLsnIfCurrent(ctx, req), pb.LogRecordResponse{}
	case pb.CLAIM_REQUIRED_LSN:
		return s.handleClaimRequiredLsn(ctx, req), pb.LogRecordResponse{}
	case pb.GET_REQUIRED_LSN:
		return s.handleGetRequiredLsn(ctx, req), pb.LogRecordResponse{}
	case pb.GET_LEADER_ID:
		return s.handleGetLeaderID(ctx, req), pb.LogRecordResponse{}
	case pb.CHECK_HEALTH:
		return s.handleCheckHealth(ctx, req), pb.LogRecordResponse{}
	case pb.READ_LSN:
		return s.handleReadLsn(ctx, req)
	case pb.FAULT_INJECT:
		return s.handleFaultInject(ctx, req), pb.LogRecordResponse{}
	case pb.GET_SCHEDULE_COMMANDS:
		return s.handleGetScheduleCommands(ctx, req), pb.LogRecordResponse{}
	default:
		resp := getResponse(req)
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewNotSupported(ctx,
				fmt.Sprintf("logservice method type %d", req.Method)))
		return resp, pb.LogRecordResponse{}
	}
}

func getResponse(req pb.Request) pb.Response {
	return pb.Response{Method: req.Method}
}

func (s *Service) handleFaultInject(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if !s.cfg.EnableFaultInjection {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewNotSupported(ctx, "logservice fault injection is disabled"))
		return resp
	}
	if req.FaultInjectRequest == nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewNotSupported(ctx, "missing fault injection request"))
		return resp
	}
	resp.FaultInjectResult = fault.HandleFaultInject(ctx,
		req.FaultInjectRequest.Method, req.FaultInjectRequest.Parameters)
	return resp
}

func shouldDropLogServiceReply(ctx context.Context, method pb.MethodType) bool {
	var point string
	switch method {
	case pb.APPEND:
		point = "logservice_append_reply_lost"
	case pb.APPEND_WAL:
		point = "logservice_append_wal_reply_lost"
	case pb.READ:
		point = "logservice_read_reply_lost"
	case pb.GET_TRUNCATE:
		point = "logservice_get_truncate_reply_lost"
	case pb.LOG_HEARTBEAT:
		point = "logservice_log_heartbeat_reply_lost"
	default:
		return false
	}
	_, _, hit := fault.TriggerFaultWithContext(ctx, point)
	if hit {
		logutil.Info("logservice reply loss injected", zap.String("fault_point", point))
	}
	return hit
}

func (s *Service) handleGetScheduleCommands(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	query := req.ScheduleCommandQuery
	if query == nil || query.UUID == "" {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewInvalidInput(ctx, "missing schedule command query"))
		return resp
	}
	if query.ServiceType != pb.CNService && query.ServiceType != pb.TNService {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewInvalidInputf(ctx, "unsupported schedule command service type %s", query.ServiceType.String()))
		return resp
	}
	batch, err := s.store.getCommandBatch(ctx, query.UUID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	for _, command := range batch.Commands {
		if command.ServiceType != query.ServiceType {
			resp.ErrorCode, resp.ErrorMessage = toErrorCode(
				moerr.NewInternalErrorf(ctx,
					"schedule command for %s returned to %s",
					command.ServiceType.String(), query.ServiceType.String()))
			return resp
		}
	}
	// A batch installed before every HAKeeper replica understood stable delivery
	// IDs cannot be safely deduplicated against a concurrent heartbeat response
	// or generation rollover. Let the acknowledged heartbeat path migrate it;
	// protocol activation (or a later existing TickUpdate after snapshot
	// recovery) also fills the IDs without adding a delivery-specific Raft write.
	if len(batch.Commands) > 0 && !ScheduleCommandBatchHasStableIDs(batch) {
		resp.CommandBatch = &pb.CommandBatch{}
		return resp
	}
	resp.CommandBatch = &batch
	return resp
}

func (s *Service) handleGetShardInfo(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if result, ok := s.getShardInfo(
		ctx,
		req.LogRequest.ShardID,
		req.LogRequest.IncludeExpiredReplicaAddresses,
		req.LogRequest.ExcludeHardDownReplicaAddresses,
	); !ok {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(dragonboat.ErrShardNotFound)
	} else {
		resp.ShardInfo = &result
	}
	return resp
}

// handleGetCommittedShardMembership reads Raft membership through a quorum.
// Gossip and heartbeat membership can both lag a committed ADD; a restart
// decision must never treat their agreement as proof that a voter was removed.
func (s *Service) handleGetCommittedShardMembership(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	membership, err := s.store.nh.SyncGetShardMembership(ctx, req.LogRequest.ShardID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	result := pb.ShardInfoQueryResult{
		ShardID:  req.LogRequest.ShardID,
		Epoch:    membership.ConfigChangeID,
		Replicas: make(map[uint64]pb.ReplicaInfo, len(membership.Nodes)),
	}
	for replicaID, uuid := range membership.Nodes {
		result.Replicas[replicaID] = pb.ReplicaInfo{UUID: uuid}
	}
	// Data-shard startup may have competing local voting and non-voting
	// records. Include both roles so a quorum-backed read can identify the
	// current record. Keep HAKeeper's bootstrap response voting-only: its
	// initial-membership-prefix check is defined over voters.
	if req.LogRequest.ShardID != hakeeper.DefaultHAKeeperShardID {
		for replicaID, uuid := range membership.NonVotings {
			result.Replicas[replicaID] = pb.ReplicaInfo{UUID: uuid}
		}
	}
	resp.ShardInfo = &result
	return resp
}

func (s *Service) handleGetClusterDetails(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if v, err := s.store.getClusterDetails(ctx); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.ClusterDetails = &v
	}
	return resp
}

func (s *Service) handleGetCheckerState(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if v, err := s.store.getCheckerState(); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.CheckerState = v
	}
	return resp
}

func (s *Service) handleTsoUpdate(ctx context.Context, req pb.Request) pb.Response {
	r := req.TsoRequest
	resp := getResponse(req)
	if v, err := s.store.tsoUpdate(ctx, r.Count); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.TsoResponse = &pb.TsoResponse{Value: v}
	}
	return resp
}

func (s *Service) handleUpdateLeaseholderID(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.getOrExtendTNLease(ctx, r.ShardID, r.TNID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleConnect(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.getOrExtendTNLease(ctx, r.ShardID, r.TNID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleConnectRO(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	// we only check whether the specified shard is available
	if _, err := s.store.getTruncatedLsn(ctx, r.ShardID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleAppend(ctx context.Context, req pb.Request, payload []byte, walRequest ...bool) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	wal := len(walRequest) != 0 && walRequest[0]
	if s.cfg.EnableFaultInjection && fault.Status() {
		point := "logservice_append_before_commit"
		if wal {
			point = "logservice_append_wal_before_commit"
		}
		if _, _, hit := fault.TriggerFaultWithContext(ctx, point); hit {
			resp.ErrorCode, resp.ErrorMessage = toErrorCode(dragonboat.ErrTimeout)
			return resp
		}
	}
	lsn, err := s.store.append(ctx, r.ShardID, payload, wal)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.Lsn = lsn
		s.onAppend(ctx, req, lsn, payload)
	}
	return resp
}

func (s *Service) onAppend(ctx context.Context, req pb.Request, lsn Lsn, payload []byte) {
	if s.dataSync != nil && req.LogRequest.TNID > 0 { // send the data only from the TN
		s.dataSync.Append(ctx, lsn, payload)
	}
}

func (s *Service) handleRead(ctx context.Context, req pb.Request) (pb.Response, pb.LogRecordResponse) {
	r := req.LogRequest
	resp := getResponse(req)
	records, lsn, err := s.store.queryLog(ctx, r.ShardID, r.Lsn, r.MaxSize)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.LastLsn = lsn
	}
	return resp, pb.LogRecordResponse{Records: records}
}

func (s *Service) handleReadLsn(ctx context.Context, req pb.Request) (pb.Response, pb.LogRecordResponse) {
	r := req.LogRequest
	resp := getResponse(req)
	lsn, err := s.store.queryLogLsn(ctx, r.ShardID, r.TS)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.Lsn = lsn
	}
	return resp, pb.LogRecordResponse{}
}

func (s *Service) handleTruncate(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.truncateLog(ctx, r.ShardID, r.Lsn, r.TNID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleTruncateWAL(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.truncateWAL(ctx, r.ShardID, r.Lsn, r.CheckpointedDSN, r.TNID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleGetTruncatedIndex(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	state, err := s.store.getWALTruncate(ctx, r.ShardID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.Lsn = state.psn
		resp.LogResponse.CheckpointedDSN = state.dsn
	}
	return resp
}

// TODO: add tests to see what happens when request is sent to non hakeeper stores
func (s *Service) handleLogHeartbeat(ctx context.Context, req pb.Request) pb.Response {
	start := time.Now()
	defer func() {
		v2.LogHeartbeatRecvHistogram.Observe(time.Since(start).Seconds())
	}()
	hb := req.LogHeartbeat
	resp := getResponse(req)
	if cb, err := s.store.addLogStoreHeartbeat(ctx, *hb); err != nil {
		v2.LogHeartbeatRecvFailureCounter.Inc()
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	} else {
		resp.CommandBatch = &cb
	}
	return resp
}

func (s *Service) handleCNHeartbeat(ctx context.Context, req pb.Request) pb.Response {
	start := time.Now()
	defer func() {
		v2.CNHeartbeatRecvHistogram.Observe(time.Since(start).Seconds())
	}()
	hb := req.CNHeartbeat
	resp := getResponse(req)
	if cb, err := s.store.addCNStoreHeartbeat(ctx, *hb); err != nil {
		v2.CNHeartbeatRecvFailureCounter.Inc()
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	} else {
		resp.CommandBatch = &cb
	}
	return resp
}

func (s *Service) handleCNAllocateID(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	firstID, err := s.store.cnAllocateID(ctx, *req.CNAllocateID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	resp.AllocateID = &pb.AllocateIDResponse{FirstID: firstID}
	return resp
}

func (s *Service) handleTNHeartbeat(ctx context.Context, req pb.Request) pb.Response {
	start := time.Now()
	defer func() {
		v2.TNHeartbeatRecvHistogram.Observe(time.Since(start).Seconds())
	}()
	hb := req.TNHeartbeat
	resp := getResponse(req)
	if cb, err := s.store.addTNStoreHeartbeat(ctx, *hb); err != nil {
		v2.TNHeartbeatRecvFailureCounter.Inc()
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	} else {
		resp.CommandBatch = &cb
	}
	return resp
}

func (s *Service) handleCheckHAKeeper(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if atomic.LoadUint64(&s.store.haKeeperReplicaID) != 0 {
		resp.IsHAKeeper = true
		delivery, err := s.store.getCommandDeliveryState(ctx)
		if err == nil && delivery.Enabled {
			s.store.commandDeliveryEnabled.Store(true)
		}
	}
	return resp
}

func (s *Service) handleUpdateCNLabel(ctx context.Context, req pb.Request) pb.Response {
	label := req.CNStoreLabel
	resp := getResponse(req)
	if err := s.store.updateCNLabel(ctx, *label); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	return resp
}

func (s *Service) handleUpdateCNWorkState(ctx context.Context, req pb.Request) pb.Response {
	workState := req.CNWorkState
	resp := getResponse(req)
	if err := s.store.updateCNWorkState(ctx, *workState); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	return resp
}

func (s *Service) handlePatchCNStore(ctx context.Context, req pb.Request) pb.Response {
	stateLabel := req.CNStateLabel
	resp := getResponse(req)
	if err := s.store.patchCNStore(ctx, *stateLabel); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	return resp
}

func (s *Service) handleDeleteCNStore(ctx context.Context, req pb.Request) pb.Response {
	cnStore := req.DeleteCNStore
	resp := getResponse(req)
	if err := s.store.deleteCNStore(ctx, *cnStore); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	return resp
}

func (s *Service) handleProxyHeartbeat(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if cb, err := s.store.addProxyHeartbeat(ctx, *req.ProxyHeartbeat); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	} else {
		resp.CommandBatch = &cb
	}
	return resp
}

func (s *Service) handleUpdateNonVotingReplicaNum(ctx context.Context, req pb.Request) pb.Response {
	num := req.NonVotingReplicaNum
	resp := getResponse(req)
	if err := s.store.updateNonVotingReplicaNum(ctx, num); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	return resp
}

func (s *Service) handleUpdateNonVotingLocality(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if err := s.store.updateNonVotingLocality(ctx, *req.NonVotingLocality); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
		return resp
	}
	return resp
}

func (s *Service) handleGetLatestLsn(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	lsn, err := s.store.getLatestLsn(ctx, r.ShardID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.Lsn = lsn
	}
	return resp
}

func (s *Service) handleSetRequiredLsn(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.setRequiredLsn(ctx, r.ShardID, r.Lsn); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleSetRequiredLsnIfCurrent(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.setRequiredLsnIfCurrent(ctx, r.ShardID, r.Lsn,
		r.ExpectedRequiredLsn, r.RequiredLsnRevision, r.RequiredLsnOwner); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleClaimRequiredLsn(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	if err := s.store.claimRequiredLsn(ctx, r.ShardID, r.ExpectedRequiredLsn,
		r.RequiredLsnRevision, r.RequiredLsnOwner,
		r.RequiredLsnLeaderTerm, r.RequiredLsnLeaderID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) handleGetRequiredLsn(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	state, err := s.store.getRequiredLsnState(ctx, r.ShardID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.Lsn = state.lsn
		resp.LogResponse.RequiredLsnRevision = state.revision
		resp.LogResponse.RequiredLsnOwner = state.owner
	}
	return resp
}

func (s *Service) handleGetLeaderID(ctx context.Context, req pb.Request) pb.Response {
	r := req.LogRequest
	resp := getResponse(req)
	leaderID, term, err := s.store.leaderState(r.ShardID)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	} else {
		resp.LogResponse.LeaderID = leaderID
		resp.LogResponse.LeaderTerm = term
	}
	return resp
}

func (s *Service) handleAddLogShard(cmd pb.ScheduleCommand) {
	shardID := cmd.AddLogShard.ShardID
	var wg sync.WaitGroup
	wg.Add(1)
	if err := s.stopper.RunNamedTask("add new log shard", func(ctx context.Context) {
		defer wg.Done()
		ctx, cancel := context.WithTimeoutCause(ctx, time.Second*3, moerr.CauseHandleAddLogShard)
		defer cancel()
		if err := s.store.addLogShard(ctx, pb.AddLogShard{ShardID: shardID}); err != nil {
			err = moerr.AttachCause(ctx, err)
			s.runtime.Logger().Error("failed to add shard",
				zap.Uint64("shard ID", shardID),
				zap.Error(err),
			)
		}
	}); err != nil {
		s.runtime.Logger().Error("failed to create add log shard task",
			zap.Uint64("shard ID", shardID),
			zap.Error(err),
		)
		wg.Done()
	}
	wg.Wait()
}

func (s *Service) handleBootstrapShard(cmd pb.ScheduleCommand) {
	start := cmd.BootstrapShard
	if cmd.UUID != s.ID() || start.Join || start.InitialMembers[start.ReplicaID] != s.ID() {
		return
	}
	replica := pb.Replica{UUID: cmd.UUID, ShardID: start.ShardID, ReplicaID: start.ReplicaID}
	persisted := s.store.nh.HasNodeInfo(start.ShardID, start.ReplicaID)
	if !s.store.canStartScheduledReplica(replica, false, persisted, start.InitialMembers) {
		s.runtime.Logger().Warn("ignoring bootstrap without current replica membership",
			zap.Uint64("shard ID", start.ShardID), zap.Uint64("replicaID", start.ReplicaID))
		return
	}
	if err := s.store.startReplica(
		start.ShardID,
		start.ReplicaID,
		start.InitialMembers,
		false,
	); err != nil {
		s.runtime.Logger().Error("failed to bootstrap shard",
			zap.Uint64("shard ID", start.ShardID),
			zap.Error(err),
		)
	}
}

func (s *Service) handleCheckHealth(_ context.Context, req pb.Request) pb.Response {
	r := req.CheckHealth
	resp := getResponse(req)
	if err := s.store.checkHealth(r.ShardID); err != nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(err)
	}
	return resp
}

func (s *Service) getBackendOptions() []morpc.BackendOption {
	return []morpc.BackendOption{
		morpc.WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
			m, ok := msg.(*RPCRequest)
			if !ok {
				return true
			}
			return s.options.backendFilter == nil || s.options.backendFilter(m, backendAddr)
		}),
	}
}

// NB: leave an empty method for future extension.
func (s *Service) getClientOptions() []morpc.ClientOption {
	return []morpc.ClientOption{}
}
