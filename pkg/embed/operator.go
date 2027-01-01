// Copyright 2021-2024 Matrix Origin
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

package embed

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/gossip"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/status"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type operator struct {
	sync.RWMutex
	startup startControl

	sid         string
	cfg         ServiceConfig
	index       int
	serviceType metadata.ServiceType
	state       state
	testing     bool

	// Test-owned bootstrap handlers allow a real CN restart to cross an
	// interrupted upgrade target without rewriting persisted upgrade records.
	testingCNOptions  []cnservice.Option
	testingLogOptions []logservice.Option
	testingTNWakeup   chan struct{}

	reset struct {
		svc        service
		cancelCN   context.CancelFunc
		shutdownC  chan struct{}
		stopper    *stopper.Stopper
		rt         runtime.Runtime
		gossipNode *gossip.Node
		clock      clock.Clock
		logger     *zap.Logger
		fs         fileServiceCloser
	}
}

type service interface {
	Start() error
	Close() error
}

type fileServiceCloser interface {
	Close(context.Context)
}

const (
	defaultHAKeeperRunningTimeout = 2 * time.Minute
	testingHAKeeperRunningTimeout = 5 * time.Minute
	defaultAnyShardReadyTimeout   = 30 * time.Second
	testingAnyShardReadyTimeout   = 5 * time.Minute
)

func newService(
	file string,
	index int,
	adjust func(*operator),
	testing bool,
) (*operator, error) {
	cfg := newServiceConfig()
	if err := parseConfigFromFile(file, &cfg); err != nil {
		return nil, err
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}

	op := &operator{
		cfg:         cfg,
		index:       index,
		sid:         cfg.mustGetServiceUUID(),
		serviceType: cfg.mustGetServiceType(),
		testing:     testing,
	}
	if adjust != nil {
		adjust(op)
	}
	op.sid = op.cfg.mustGetServiceUUID()
	return op, nil
}

func (op *operator) Index() int {
	return op.index
}

func (op *operator) ServiceID() string {
	return op.sid
}

func (op *operator) ServiceType() metadata.ServiceType {
	return op.serviceType
}

func (op *operator) RawService() interface{} {
	op.RLock()
	defer op.RUnlock()
	return op.reset.svc
}

func (op *operator) Close() error {
	op.startup.stop()
	defer op.startup.stopped()
	op.Lock()
	defer op.Unlock()

	if op.state == stopped && !op.needsCleanupLocked() {
		return nil
	}

	var err error
	if op.reset.svc != nil {
		err = op.reset.svc.Close()
		if !closeComplete(op.reset.svc, err) {
			// A service may return a drain timeout while accepted requests still
			// use its storage and WAL dependencies.  Keep every cleanup owner
			// reachable and let the caller retry or fail-stop; closing the
			// stopper or file service here would destroy those dependencies.
			return errors.Join(err, moerr.NewInvalidStateNoCtx("service cleanup is incomplete"))
		}
		op.reset.svc = nil
	}
	if op.reset.cancelCN != nil {
		op.reset.cancelCN()
		op.reset.cancelCN = nil
	}
	if op.reset.stopper != nil {
		op.reset.stopper.Stop()
		op.reset.stopper = nil
	}
	if op.reset.fs != nil {
		op.reset.fs.Close(context.Background())
		op.reset.fs = nil
	}
	if op.reset.rt != nil {
		// The operator serializes restart. Only the owner that finished draining
		// the CN may retire its service-ID keyed state, including on rollback.
		if runtime.CompareAndDeleteServiceBasedRuntime(op.sid, op.reset.rt) && op.serviceType == metadata.ServiceType_CN {
			frontend.ReleaseServerLevelVars(op.sid)
			process.ReleaseCNExecutionResourceBudget(op.sid)
		}
		op.reset.rt = nil
	}
	op.reset.shutdownC = nil
	op.state = stopped
	return err
}

// Completion is an ownership contract, independent of diagnostics. Unknown
// implementations retain the legacy nil-error contract and fail closed on error.
func closeComplete(owner any, err error) bool {
	if owner, ok := owner.(interface{ CloseComplete() bool }); ok {
		return owner.CloseComplete()
	}
	return err == nil
}

func (op *operator) needsCleanup() bool {
	op.RLock()
	defer op.RUnlock()
	return op.needsCleanupLocked()
}

func (op *operator) needsCleanupLocked() bool {
	return op.reset.svc != nil ||
		op.reset.cancelCN != nil ||
		op.reset.stopper != nil ||
		op.reset.fs != nil ||
		op.reset.rt != nil
}

func (op *operator) Start() error { return op.StartContext(context.Background()) }

func (op *operator) StartContext(parent context.Context) (err error) {
	startCtx, err := op.startup.begin(parent)
	if err != nil {
		return err
	}
	defer func() { op.startup.finish(startCtx, err) }()
	op.Lock()
	defer op.Unlock()
	if err = startCtx.Err(); err != nil {
		return err
	}

	if op.state == started {
		return moerr.NewInvalidStateNoCtx("service already started")
	}
	if op.needsCleanupLocked() {
		return moerr.NewInvalidStateNoCtx("service cleanup is incomplete")
	}
	configuredType, err := op.cfg.getServiceType()
	if err != nil {
		return err
	}
	if configuredType != op.serviceType {
		return moerr.NewBadConfigNoCtxf(
			"service type cannot be changed after operator creation: %s to %s",
			op.serviceType.String(),
			configuredType.String(),
		)
	}
	// WithPreStart and ServiceOperator.Adjust intentionally run after the
	// configuration file is loaded. Revalidate the adjusted clock and
	// authentication contract before creating any service-owned resources.
	if err := op.cfg.validateClockConfiguration(); err != nil {
		return err
	}
	if err := op.cfg.initHAKeeperSecurity(op.serviceType); err != nil {
		return err
	}
	// Authentication validation applies frontend defaults. Preserve an explicit
	// testing socket choice, including empty (TCP-only), on either outcome.
	unixAddress := op.cfg.CN.Frontend.UnixSocketAddress
	authErr := op.cfg.validateAuthenticationClockBudgetFor(op.serviceType)
	if op.testing && op.serviceType == metadata.ServiceType_CN {
		op.cfg.CN.Frontend.UnixSocketAddress = unixAddress
	}
	if authErr != nil {
		return authErr
	}

	if err := op.init(); err != nil {
		return err
	}

	fs, err := op.cfg.createFileService(
		startCtx,
		op.serviceType,
		op.sid,
	)
	if err != nil {
		return err
	}
	op.reset.fs = fs

	// start up system module to do some calculation.
	system.Run(op.reset.stopper)

	switch op.serviceType {
	case metadata.ServiceType_CN:
		err = op.startCNServiceLocked(fs)
	case metadata.ServiceType_TN:
		err = op.startTNServiceLocked(fs)
	case metadata.ServiceType_LOG:
		err = op.startLogServiceLocked(fs)
	default:
		panic("unknown service type")
	}

	if err != nil {
		return err
	}

	op.state = started
	return nil
}

func (op *operator) Adjust(
	fn func(*ServiceConfig),
) {
	op.Lock()
	defer op.Unlock()

	fn(&op.cfg)
}

func (op *operator) GetServiceConfig() ServiceConfig {
	op.RLock()
	defer op.RUnlock()
	return op.cfg
}

func (op *operator) startLogServiceLocked(
	fs fileservice.FileService,
) error {
	commonConfigKVMap, _ := dumpCommonConfig(op.cfg)
	options := []logservice.Option{
		logservice.WithRuntime(op.reset.rt),
		logservice.WithConfigData(commonConfigKVMap),
	}
	if op.testing {
		options = append(options, op.testingLogOptions...)
		options = append(options, logservice.WithEmbeddedTNWakeup(op.testingTNWakeup))
	}
	s, err := logservice.NewService(
		op.cfg.getLogServiceConfig(),
		fs,
		op.reset.shutdownC,
		options...,
	)
	if err != nil {
		return err
	}
	if err := op.startConstructedServiceLocked(s); err != nil {
		return err
	}
	if op.cfg.LogService.BootstrapConfig.BootstrapCluster {
		op.reset.logger.Info("bootstrapping hakeeper...")
		if err := s.BootstrapHAKeeper(context.Background(), op.cfg.LogService); err != nil {
			return err
		}
	}
	return nil
}

func (op *operator) startTNServiceLocked(
	fs fileservice.FileService,
) error {
	if err := op.waitClusterConditionLocked(op.waitHAKeeperRunningLocked); err != nil {
		return err
	}
	return op.startTNServiceAfterReadyLocked(fs)
}

// startTNServiceAfterReadyLocked is the construction handoff after the
// HAKeeper readiness gate. Keeping the constructor path separate lets tests
// exercise the production owner publication and rollback boundary without
// manufacturing a second constructor flow.
func (op *operator) startTNServiceAfterReadyLocked(
	fs fileservice.FileService,
) error {
	op.cfg.initMetaCache()
	c := op.cfg.getTNServiceConfig()
	//notify the tn service it is in the standalone cluster
	c.InStandalone = op.cfg.IsStandalone
	commonConfigKVMap, _ := dumpCommonConfig(op.cfg)
	options := []tnservice.Option{tnservice.WithConfigData(commonConfigKVMap)}
	if op.testingTNWakeup != nil {
		options = append(options, tnservice.WithEmbeddedHeartbeatWakeup(op.testingTNWakeup))
	}
	s, err := tnservice.NewService(
		&c,
		op.reset.rt,
		fs,
		func(owner tnservice.Service) { op.reset.svc = owner },
		options...,
	)
	if err != nil {
		return err
	}
	if err := op.startConstructedServiceLocked(s); err != nil {
		return err
	}
	return nil
}

func (op *operator) startCNServiceLocked(
	fs fileservice.FileService,
) error {
	c := op.cfg.getCNServiceConfig()
	if err := op.waitClusterConditionLocked(op.waitAnyShardReadyLocked); err != nil {
		return err
	}
	op.cfg.initMetaCache()
	commonConfigKVMap, _ := dumpCommonConfig(op.cfg)
	options := []cnservice.Option{
		cnservice.WithLogger(op.reset.logger),
		cnservice.WithMessageHandle(compile.CnServerMessageHandler),
		cnservice.WithConfigData(commonConfigKVMap),
	}
	if op.testing {
		options = append(options, op.testingCNOptions...)
		// CN construction defaults the configuration again. Apply the caller's
		// testing choice after those defaults, before frontend listeners exist.
		options = append(options, cnservice.WithFrontendUnixSocketAddress(c.Frontend.UnixSocketAddress))
	}
	// NewService also uses its context for engine workers such as logtail.
	// Allow shutdown to interrupt construction, then let Service.Close drain
	// SQL producers before cancelling those dependencies. StartContext still
	// receives the interruptible startup context.
	startCtx := op.startup.context()
	cnCtx, cancel := context.WithCancel(context.WithoutCancel(startCtx))
	op.reset.cancelCN = cancel
	stopCancel := context.AfterFunc(startCtx, cancel)
	s, err := cnservice.NewService(
		&c,
		cnCtx,
		fs,
		op.reset.gossipNode,
		func(owner cnservice.Service) { op.reset.svc = owner },
		options...,
	)
	stopCancel()
	if err != nil {
		return err
	}
	return op.startConstructedServiceLocked(s)
}

func (op *operator) startConstructedServiceLocked(s service) error {
	// Start may fail after the concrete service has opened listeners or started
	// goroutines. Transfer ownership before calling it so rollback can always
	// reach Close.
	op.reset.svc = s
	if starter, ok := s.(interface{ StartContext(context.Context) error }); ok {
		return starter.StartContext(op.startup.context())
	}
	return s.Start()
}

func (op *operator) init() error {
	if err := op.initLogger(); err != nil {
		return err
	}
	if err := op.initStopper(); err != nil {
		return err
	}
	if err := op.initClock(); err != nil {
		return err
	}
	if err := op.initRuntime(); err != nil {
		return nil
	}
	if err := op.setupGossip(); err != nil {
		return err
	}

	malloc.SetDefaultConfig(op.cfg.Malloc)

	op.reset.rt.SetGlobalVariables(
		runtime.StatusServer,
		status.NewServer(),
	)

	return nil
}

func (op *operator) initLogger() error {
	logger, err := logutil.NewMOLogger(&op.cfg.Log)
	if err != nil {
		return err
	}
	op.reset.logger = logger.With(zap.String("service", op.sid))
	return nil
}

func (op *operator) initStopper() error {
	op.reset.shutdownC = make(chan struct{})
	op.reset.stopper = stopper.NewStopper(
		fmt.Sprintf("%s/%s", op.serviceType.String(), op.sid),
		stopper.WithLogger(op.reset.logger),
	)
	return nil
}

func (op *operator) initClock() error {
	clock, err := newClock(
		op.cfg,
		op.reset.stopper,
	)
	if err != nil {
		return err
	}
	op.reset.clock = clock
	return nil
}

func (op *operator) initRuntime() error {
	rt := runtime.NewRuntime(
		op.serviceType,
		op.sid,
		op.reset.logger,
		runtime.WithClock(op.reset.clock),
	)
	runtime.SetupServiceBasedRuntime(op.sid, rt)
	if op.testing {
		runtime.SetupServiceRuntimeTestingContext(op.sid)
	}
	catalog.SetupDefines(op.sid)
	op.reset.rt = rt
	return nil
}

func (op *operator) setupGossip() error {
	if op.serviceType != metadata.ServiceType_CN {
		return nil
	}

	gossipNode, err := gossip.NewNode(
		context.Background(),
		op.sid,
	)
	if err != nil {
		return err
	}
	// These clients only connect to other CNs.
	security, err := morpc.NewCNSecurity(op.cfg.CN.Security, func(string) bool { return false })
	if err != nil {
		return err
	}
	for i := range op.cfg.FileServices {
		security.Apply(&op.cfg.FileServices[i].Cache.RPC)
		op.cfg.FileServices[i].Cache.KeyRouterFactory = gossipNode.DistKeyCacheGetter()
		op.cfg.FileServices[i].Cache.QueryClient, err = client.NewQueryClient(
			op.cfg.CN.UUID,
			op.cfg.FileServices[i].Cache.RPC,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

func (op *operator) waitClusterConditionLocked(
	waitFunc func(logservice.CNHAKeeperClient) error,
) error {
	return op.waitClusterConditionWithClientFactory(
		op.waitHAKeeperReadyLocked,
		waitFunc,
	)
}

func (op *operator) waitClusterConditionWithClientFactory(
	getClient func() (logservice.CNHAKeeperClient, error),
	waitFunc func(logservice.CNHAKeeperClient) error,
) error {
	client, err := getClient()
	if err != nil {
		return err
	}
	defer func() {
		if err := client.Close(); err != nil {
			op.reset.logger.Error("close hakeeper client failed", zap.Error(err))
		}
	}()
	return waitFunc(client)
}

func (op *operator) waitHAKeeperRunningLocked(
	client logservice.CNHAKeeperClient,
) error {
	ctx, cancel := context.WithTimeoutCause(
		op.startup.context(),
		op.hakeeperRunningTimeout(),
		moerr.CauseWaitHAKeeperRunningLocked,
	)
	defer cancel()
	return op.waitHAKeeperRunning(ctx, client)
}

func (op *operator) waitHAKeeperRunning(
	ctx context.Context,
	client logservice.CNHAKeeperClient,
) error {
	// wait HAKeeper running
	for {
		state, err := client.GetClusterState(ctx)
		if errors.Is(err, context.DeadlineExceeded) {
			return moerr.AttachCause(ctx, err)
		}
		if moerr.IsMoErrCode(err, moerr.ErrNoHAKeeper) ||
			state.State != logpb.HAKeeperRunning {
			// not ready
			op.reset.logger.Info("hakeeper not ready, retry")
			if err := waitStartupRetry(ctx, op.cfg.HAKeeperRunningRetryInterval.Duration); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

func (op *operator) hakeeperRunningTimeout() time.Duration {
	if op.testing {
		return testingHAKeeperRunningTimeout
	}
	return defaultHAKeeperRunningTimeout
}

func (op *operator) waitAnyShardReadyLocked(client logservice.CNHAKeeperClient) error {
	ctx, cancel := context.WithTimeoutCause(
		op.startup.context(),
		op.anyShardReadyTimeout(),
		moerr.CauseWaitAnyShardReadyLocked,
	)
	defer cancel()
	return op.waitAnyShardReady(ctx, client)
}

func (op *operator) anyShardReadyTimeout() time.Duration {
	if op.testing {
		return testingAnyShardReadyTimeout
	}
	return defaultAnyShardReadyTimeout
}

func (op *operator) waitAnyShardReady(ctx context.Context, client logservice.CNHAKeeperClient) error {
	// wait shard ready
	for {
		if ok, err := func() (bool, error) {
			details, err := client.GetClusterDetails(ctx)
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					err = moerr.AttachCause(ctx, err)
					op.reset.logger.Error(
						"wait TN ready timeout",
						zap.Error(err),
					)
					return false, err
				}
				op.reset.logger.Error(
					"failed to get cluster details",
					zap.Error(err),
				)
				return false, nil
			}
			for _, store := range details.TNStores {
				if len(store.Shards) > 0 {
					return true, nil
				}
			}
			op.reset.logger.Info("shard not ready")
			return false, nil
		}(); err != nil {
			return err
		} else if ok {
			op.reset.logger.Info("shard ready")
			return nil
		}
		if err := waitStartupRetry(ctx, op.cfg.TNShardReadyRetryInterval.Duration); err != nil {
			return err
		}
	}
}

func waitStartupRetry(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return moerr.AttachCause(ctx, ctx.Err())
	case <-timer.C:
		return nil
	}
}

func (op *operator) waitHAKeeperReadyLocked() (logservice.CNHAKeeperClient, error) {
	ctx, cancel := context.WithTimeoutCause(op.startup.context(), time.Minute*5, moerr.CauseWaitHAKeeperReadyLocked2)
	defer cancel()
	return waitHAKeeperClient(ctx, func(ctx context.Context) (logservice.CNHAKeeperClient, error) {
		client, err := logservice.NewCNHAKeeperClient(
			ctx,
			op.sid,
			op.cfg.HAKeeperClient,
		)
		if err != nil {
			err = moerr.AttachCause(ctx, err)
			op.reset.logger.Error(
				"hakeeper not ready",
				zap.Error(err),
			)
			return nil, err
		}
		return client, nil
	})
}

// Each attempt shares the owner's deadline; a failed attempt never sleeps
// beyond cancellation. A successful client is transferred to the caller.
func waitHAKeeperClient(ctx context.Context, create func(context.Context) (logservice.CNHAKeeperClient, error)) (logservice.CNHAKeeperClient, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, moerr.AttachCause(ctx, ctx.Err())
		default:
			attempt, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseWaitHAKeeperReadyLocked)
			client, err := create(attempt)
			cancel()
			if err == nil {
				if ctx.Err() != nil {
					return nil, errors.Join(moerr.AttachCause(ctx, ctx.Err()), client.Close())
				}
				return client, nil
			}
			if err := waitStartupRetry(ctx, time.Second); err != nil {
				return nil, err
			}
		}
	}
}
