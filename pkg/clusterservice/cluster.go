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

package clusterservice

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

// GetMOCluster get mo cluster from process level runtime
func GetMOCluster(
	service string,
) MOCluster {
	timeout := time.Second * 10
	now := time.Now()
	for {
		v, ok := runtime.ServiceRuntime(service).GetGlobalVariables(runtime.ClusterService)
		if !ok {
			if time.Since(now) > timeout {
				panic("no mocluster service " + service)
			}
			time.Sleep(time.Second)
			continue
		}
		return v.(MOCluster)
	}
}

// GetMOClusterWithContext returns the service-scoped cluster without making a
// query path wait past its cancellation or the legacy ten-second startup
// bound. GetMOCluster remains available for callers that require its panic
// contract.
func GetMOClusterWithContext(ctx context.Context, service string) (MOCluster, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cluster, ready, err := lookupMOCluster(service); ready || err != nil {
		return cluster, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if cluster, ready, err := lookupMOCluster(service); ready || err != nil {
				return cluster, err
			}
		}
	}
}

// GetCNServiceWithoutWorkingStateWithContext is the admission-aware,
// context-aware snapshot counterpart of MOCluster.GetCNServiceWithoutWorkingState.
// It ignores WorkState, but never exposes a CN that is not globally routable.
func GetCNServiceWithoutWorkingStateWithContext(
	ctx context.Context,
	service MOCluster,
	selector Selector,
	apply func(metadata.CNService) bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if service == nil {
		return moerr.NewInternalErrorNoCtx("mocluster service is not initialized")
	}
	if builtIn, ok := service.(*cluster); ok {
		if err := builtIn.waitReadyWithContext(ctx); err != nil {
			return err
		}
		if selector.regexpCache == nil && builtIn.regexpCache != nil {
			selector.regexpCache = builtIn.regexpCache
		}
		services := builtIn.services.Load()
		for _, cn := range services.cn {
			if viewMetadataAdmissionAllowsCN(services, cn) &&
				selector.filterCN(cn) && !apply(cn) {
				break
			}
		}
		return ctx.Err()
	}

	service.GetCNServiceWithoutWorkingState(selector, apply)
	return ctx.Err()
}

// GetCNServiceRawWithContext returns the unadmitted built-in inventory. It is
// intentionally narrow: callers must be bootstrap or internal control-plane
// protocols whose listeners are live before public admission and whose own
// request identities fence stale service generations. Query scheduling and
// other new-work routing must use the admission-aware inventory instead.
func GetCNServiceRawWithContext(
	ctx context.Context,
	service MOCluster,
	selector Selector,
	apply func(metadata.CNService) bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if service == nil {
		return moerr.NewInternalErrorNoCtx("mocluster service is not initialized")
	}
	builtIn, ok := service.(*cluster)
	if !ok {
		// External implementations cannot expose the built-in snapshot directly.
		// Retain their existing synchronous inventory contract and cancellation
		// checks; implementations that apply extra admission policy remain safe.
		service.GetCNServiceWithoutWorkingState(selector, apply)
		return ctx.Err()
	}
	if err := builtIn.waitReadyWithContext(ctx); err != nil {
		return err
	}
	if selector.regexpCache == nil && builtIn.regexpCache != nil {
		selector.regexpCache = builtIn.regexpCache
	}
	for _, cn := range builtIn.services.Load().cn {
		if selector.filterCN(cn) && !apply(cn) {
			break
		}
	}
	return ctx.Err()
}

// GetAllTNServicesWithContext returns a TN service snapshot without waiting
// past ctx for the built-in cluster's initial HAKeeper refresh.
func GetAllTNServicesWithContext(
	ctx context.Context,
	service MOCluster,
) ([]metadata.TNService, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if service == nil {
		return nil, moerr.NewInternalErrorNoCtx("mocluster service is not initialized")
	}
	if builtIn, ok := service.(*cluster); ok {
		if err := builtIn.waitReadyWithContext(ctx); err != nil {
			return nil, err
		}
		services := builtIn.services.Load()
		return append([]metadata.TNService(nil), services.tn...), ctx.Err()
	}

	services := service.GetAllTNServices()
	return services, ctx.Err()
}

func lookupMOCluster(service string) (MOCluster, bool, error) {
	rt := runtime.ServiceRuntime(service)
	if rt == nil {
		return nil, false, nil
	}
	value, ok := rt.GetGlobalVariables(runtime.ClusterService)
	if !ok {
		return nil, false, nil
	}
	cluster, ok := value.(MOCluster)
	if !ok || cluster == nil {
		return nil, false, moerr.NewInternalErrorNoCtxf(
			"invalid mocluster service %s", service)
	}
	return cluster, true, nil
}

// Option options for create cluster
type Option func(*cluster)

// WithServices set init cn and tn services
func WithServices(
	cnServices []metadata.CNService,
	tnServices []metadata.TNService) Option {
	return func(c *cluster) {
		new := c.copyServices()
		new.addCN(cnServices)
		new.addTN(tnServices)
		c.services.Store(new)
	}
}

// WithDisableRefresh disable refresh from hakeeper
func WithDisableRefresh() Option {
	return func(c *cluster) {
		c.options.disableRefresh = true
	}
}

type cluster struct {
	logger          *log.MOLogger
	stopper         *stopper.Stopper
	refreshGateOnce sync.Once
	refreshGateC    chan struct{}
	client          ClusterClient
	refreshInterval time.Duration
	forceRefreshC   chan struct{}
	readyOnce       sync.Once
	readyC          chan struct{}
	// ready is a fast-path flag for waitReady() to avoid channel operations.
	// Reading from a closed channel still requires runtime mutex acquisition,
	// which causes significant contention under high concurrency (observed 241s/5.79%
	// mutex contention in production). Using atomic.Bool eliminates this overhead.
	// Close also sets ready to release callers that are waiting for the first
	// refresh while the cluster is shutting down.
	//
	// Correctness: readyOnce.Do guarantees that ready.Store(true) happens before
	// close(readyC), so if readyC is closed (i.e., <-readyC returns), ready is
	// guaranteed to be true. If ready.Load() returns false, we fall back to channel wait.
	ready       atomic.Bool
	services    atomic.Pointer[services]
	regexpCache *regexpCache
	options     struct {
		disableRefresh bool
	}
}

// NewMOCluster create a MOCluter by HAKeeperClient. MoCluster synchronizes
// information from HAKeeper and forcibly refreshes the information once every
// refreshInterval.
//
// TODO(fagongzi): extend hakeeper to support event-driven original message changes
func NewMOCluster(
	service string,
	client ClusterClient,
	refreshInterval time.Duration,
	opts ...Option) MOCluster {
	logger := runtime.ServiceRuntime(service).Logger().Named("mo-cluster")
	c := &cluster{
		logger:          logger,
		stopper:         stopper.NewStopper("mo-cluster", stopper.WithLogger(logger.RawLogger())),
		client:          client,
		forceRefreshC:   make(chan struct{}, 1),
		readyC:          make(chan struct{}),
		refreshInterval: refreshInterval,
		regexpCache:     newRegexCache(cacheTTL),
	}

	c.services.Store(&services{})

	for _, opt := range opts {
		opt(c)
	}
	if !c.options.disableRefresh {
		if err := c.stopper.RunTask(c.refreshTask); err != nil {
			panic(err)
		}
	} else {
		c.readyOnce.Do(func() {
			c.ready.Store(true)
			close(c.readyC)
		})
	}
	if err := c.stopper.RunTask(c.regexpCacheGC); err != nil {
		c.logger.Error("failed to start regex cache gc task", zap.Error(err))
	}
	return c
}

func (c *cluster) regexpCacheGC(ctx context.Context) {
	ticker := time.NewTicker(time.Hour * 5)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if c.regexpCache != nil {
				c.regexpCache.gc()
				c.logger.Info("regex cache gc")
			}
		}
	}
}

func (c *cluster) GetCNService(selector Selector, apply func(metadata.CNService) bool) {
	c.waitReady()
	if selector.regexpCache == nil && c.regexpCache != nil {
		selector.regexpCache = c.regexpCache
	}
	s := c.services.Load()
	for _, cn := range s.cn {
		if !viewMetadataAdmissionAllowsCN(s, cn) {
			continue
		}
		// If the all field is false, the work state of CN service MUST be
		// working, and then we could do the filter job. If the state is not
		// working, means that the CN may be marked as draining and is going
		// to be removed, or has been removed.
		// The state Unknown is allowed here to make many test cases pass, and
		// it does not affect the function.
		if (selector.all || cn.WorkState == metadata.WorkState_Working ||
			cn.WorkState == metadata.WorkState_Unknown) &&
			selector.filterCN(cn) {
			if !apply(cn) {
				return
			}
		}
	}
}

func (c *cluster) GetCNServiceWithoutWorkingState(selector Selector, apply func(metadata.CNService) bool) {
	c.waitReady()

	if selector.regexpCache == nil && c.regexpCache != nil {
		selector.regexpCache = c.regexpCache
	}
	s := c.services.Load()
	for _, cn := range s.cn {
		if viewMetadataAdmissionAllowsCN(s, cn) && selector.filterCN(cn) {
			if !apply(cn) {
				return
			}
		}
	}
}

func viewMetadataAdmissionAllowsCN(s *services, cn metadata.CNService) bool {
	return !(s.viewMetadataAdmission.Preparing || s.viewMetadataAdmission.Enabled) ||
		cn.ViewMetadataAdmissionReady
}

func (c *cluster) GetTNService(selector Selector, apply func(metadata.TNService) bool) {
	c.waitReady()
	if selector.regexpCache == nil && c.regexpCache != nil {
		selector.regexpCache = c.regexpCache
	}
	s := c.services.Load()
	for _, tn := range s.tn {
		if selector.filterTN(tn) {
			if !apply(tn) {
				return
			}
		}
	}
}

func (c *cluster) GetAllTNServices() []metadata.TNService {
	c.waitReady()
	s := c.services.Load()
	return s.tn
}

func (c *cluster) ForceRefresh(sync bool) {
	if c.options.disableRefresh {
		return
	}
	if sync {
		c.refreshAndLog(context.Background())
		return
	}

	select {
	case c.forceRefreshC <- struct{}{}:
	default:
	}
}

// Refresh obtains and publishes a new HAKeeper snapshot, or returns the reason
// why freshness could not be established. Unlike ForceRefresh, this method is
// suitable for callers whose correctness depends on a successful refresh.
func (c *cluster) Refresh(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.options.disableRefresh {
		// WithDisableRefresh makes the supplied static snapshot authoritative.
		return nil
	}
	ctx, cancel := context.WithTimeoutCause(ctx, c.refreshInterval, moerr.CauseRefresh)
	defer cancel()
	return c.refreshWithContext(ctx)
}

func (c *cluster) Close() {
	c.stopper.Stop()
	// A failed initial refresh leaves readiness waiters blocked. Once the
	// refresh task has stopped, release them so shutdown does not depend on
	// HAKeeper becoming available.
	c.readyOnce.Do(func() {
		c.ready.Store(true)
		close(c.readyC)
	})
}

// DebugUpdateCNLabel implements the MOCluster interface.
func (c *cluster) DebugUpdateCNLabel(uuid string, kvs map[string][]string) error {
	ctx, cancel := context.WithTimeoutCause(context.TODO(), time.Second*3, moerr.CauseDebugUpdateCNLabel)
	defer cancel()
	return c.DebugUpdateCNLabelWithContext(ctx, uuid, kvs)
}

// DebugUpdateCNLabelWithContext submits a CN label update using the caller's
// deadline. The legacy method above remains the default for existing
// operational callers.
func (c *cluster) DebugUpdateCNLabelWithContext(ctx context.Context, uuid string, kvs map[string][]string) error {
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("nil context")
	}
	if _, ok := ctx.Deadline(); !ok {
		return moerr.NewInvalidInput(ctx, "HAKeeper client context deadline not set")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	convert := make(map[string]metadata.LabelList)
	for k, v := range kvs {
		convert[k] = metadata.LabelList{Labels: v}
	}
	label := logpb.CNStoreLabel{
		UUID:   uuid,
		Labels: convert,
	}
	proxyClient := c.client.(labelSupportedClient)
	if err := proxyClient.UpdateCNLabel(ctx, label); err != nil {
		return moerr.AttachCause(ctx, err)
	}
	return nil
}

func (c *cluster) DebugUpdateCNWorkState(uuid string, state int) error {
	ctx, cancel := context.WithTimeoutCause(context.TODO(), time.Second*3, moerr.CauseDebugUpdateCNWorkState)
	defer cancel()
	return c.DebugUpdateCNWorkStateWithContext(ctx, uuid, state)
}

// DebugUpdateCNWorkStateWithContext submits a CN work-state update using the
// caller's deadline. The legacy method above remains the default for existing
// operational callers.
func (c *cluster) DebugUpdateCNWorkStateWithContext(ctx context.Context, uuid string, state int) error {
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("nil context")
	}
	if _, ok := ctx.Deadline(); !ok {
		return moerr.NewInvalidInput(ctx, "HAKeeper client context deadline not set")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wstate := logpb.CNWorkState{
		UUID:  uuid,
		State: metadata.WorkState(state),
	}
	proxyClient := c.client.(labelSupportedClient)
	if err := proxyClient.UpdateCNWorkState(ctx, wstate); err != nil {
		return moerr.AttachCause(ctx, err)
	}
	return nil
}

func (c *cluster) RemoveCN(id string) {
	new := c.copyServices()
	values := new.cn[:0]
	for _, s := range new.cn {
		if s.ServiceID != id {
			values = append(values, s)
		}
	}
	new.cn = values
	c.services.Store(new)
}

func (c *cluster) AddCN(s metadata.CNService) {
	new := c.copyServices()
	new.cn = append(new.cn, s)
	c.services.Store(new)
}

func (c *cluster) UpdateCN(s metadata.CNService) {
	new := c.copyServices()
	for i := range new.cn {
		if new.cn[i].ServiceID == s.ServiceID {
			new.cn[i] = s
			break
		}
	}
	c.services.Store(new)
}

// waitReady blocks until the cluster has completed its first refresh from HAKeeper
// or is closing. This ensures that service discovery calls don't return empty
// results during startup, while allowing shutdown to finish if HAKeeper never
// supplied an initial snapshot.
//
// Performance optimization: We use atomic.Bool as a fast-path to avoid the overhead
// of channel receive operations. Even reading from a closed channel requires acquiring
// a runtime mutex, which becomes a bottleneck under high concurrency.
//
// The fast-path is safe because:
//   - If ready.Load() returns true, readyC is guaranteed to be closed (set in same sync.Once)
//   - If ready.Load() returns false, we fall back to blocking on readyC
//   - There's no race: ready is only set to true after readyC is closed
func (c *cluster) waitReady() {
	// Fast path: avoid channel operation overhead after cluster is ready.
	// This eliminates ~5.79% mutex contention observed in production workloads.
	if c.ready.Load() {
		return
	}
	// Slow path: block until first refresh completes or shutdown releases waiters.
	// Only happens during startup.
	<-c.readyC
}

func (c *cluster) waitReadyWithContext(ctx context.Context) error {
	if c.ready.Load() {
		return nil
	}
	select {
	case <-c.readyC:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *cluster) refreshTask(ctx context.Context) {
	c.ForceRefresh(false)

	timer := time.NewTimer(c.refreshInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("refresh cluster details task stopped")
			return
		case <-timer.C:
			c.refreshAndLog(ctx)
			timer.Reset(c.refreshInterval)
		case <-c.forceRefreshC:
			c.refreshAndLog(ctx)
		}
	}
}

func (c *cluster) refreshAndLog(parent context.Context) {
	if err := c.Refresh(parent); err != nil {
		c.logger.Error("failed to refresh cluster details from hakeeper",
			zap.Error(err))
	}
}

func (c *cluster) refreshWithContext(ctx context.Context) error {
	defer c.logger.LogAction("refresh from hakeeper",
		log.DefaultLogOptions().WithLevel(zap.DebugLevel))()

	// Serialize snapshots so an older concurrent HAKeeper response cannot
	// overwrite a newer one. Admission is context-aware: freshness callers must
	// not wait past their own deadline behind another refresh.
	if err := c.acquireRefresh(ctx); err != nil {
		return moerr.AttachCause(ctx, err)
	}
	defer c.releaseRefresh()

	details, err := c.client.GetClusterDetails(ctx)
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}

	c.logger.Debug("refresh cluster details from hakeeper",
		zap.Int("cn-count", len(details.CNStores)),
		zap.Int("dn-count", len(details.TNStores)))

	new := &services{}
	if details.ViewMetadataAdmission != nil {
		new.viewMetadataAdmission = *details.ViewMetadataAdmission
	}
	for _, cn := range details.CNStores {
		v := newCNService(cn)
		new.addCN([]metadata.CNService{v})
		if c.logger.Enabled(zap.DebugLevel) {
			c.logger.Debug("cn service added", zap.String("cn", v.DebugString()))
		}
	}
	// sort as the tick, with the bigger one at the front.
	slices.SortFunc(details.TNStores, func(a, b logpb.TNStore) int {
		return cmp.Compare(b.Tick, a.Tick)
	})
	for _, tn := range details.TNStores {
		v := newTNService(tn)
		new.addTN([]metadata.TNService{v})
		if c.logger.Enabled(zap.DebugLevel) {
			c.logger.Debug("dn service added", zap.String("dn", v.DebugString()))
		}
	}
	// if there are multiple tn services, only take the first one, which has
	// the biggest tick.
	if len(new.tn) > 1 {
		new.tn = new.tn[:1]
	}
	c.services.Store(new)
	c.readyOnce.Do(func() {
		c.ready.Store(true)
		close(c.readyC)
	})
	return nil
}

func (c *cluster) acquireRefresh(ctx context.Context) error {
	c.refreshGateOnce.Do(func() {
		c.refreshGateC = make(chan struct{}, 1)
		c.refreshGateC <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.refreshGateC:
		return nil
	}
}

func (c *cluster) releaseRefresh() {
	c.refreshGateC <- struct{}{}
}

func (c *cluster) copyServices() *services {
	new := &services{}
	old := c.services.Load()
	if old != nil {
		new.addCN(old.cn)
		new.addTN(old.tn)
		new.viewMetadataAdmission = old.viewMetadataAdmission
	}
	return new
}

func newCNService(cn logpb.CNStore) metadata.CNService {
	return metadata.CNService{
		ServiceID:              cn.UUID,
		PipelineServiceAddress: cn.ServiceAddress,
		SQLAddress:             cn.SQLAddress,
		LockServiceAddress:     cn.LockServiceAddress,
		ShardServiceAddress:    cn.ShardServiceAddress,
		WorkState:              cn.WorkState,
		Labels:                 cn.Labels,
		ComputeGroup:           cn.ComputeGroup,
		ComputeGroupAccount:    cn.ComputeGroupAccount,
		QueryAddress:           cn.QueryAddress,
		CommitID:               cn.CommitID,
		// why set this cfg, cc https://github.com/matrixorigin/matrixone/issues/16537
		// should be used in getCNList
		CPUTotal:                        cn.Resource.CPUTotal,
		MemTotal:                        cn.Resource.MemTotal,
		ViewMetadataAdmissionGeneration: cn.ViewMetadataAdmissionGeneration,
		ViewMetadataAdmissionReady:      cn.ViewMetadataAdmissionReady,
		ViewMetadataObservedEpoch:       cn.ViewMetadataObservedEpoch,
	}
}

func newTNService(tn logpb.TNStore) metadata.TNService {
	v := metadata.TNService{
		ServiceID:                   tn.UUID,
		TxnServiceAddress:           tn.ServiceAddress,
		LogTailServiceAddress:       tn.LogtailServerAddress,
		LockServiceAddress:          tn.LockServiceAddress,
		QueryAddress:                tn.QueryAddress,
		ShardServiceAddress:         tn.ShardServiceAddress,
		AutoIncrEpochFenceSupported: tn.AutoIncrEpochFenceSupported,
	}
	v.Shards = make([]metadata.TNShard, 0, len(tn.Shards))
	for _, s := range tn.Shards {
		v.Shards = append(v.Shards, metadata.TNShard{
			TNShardRecord: metadata.TNShardRecord{ShardID: s.ShardID},
			ReplicaID:     s.ReplicaID,
		})
	}
	return v
}

type services struct {
	cn                    []metadata.CNService
	tn                    []metadata.TNService
	viewMetadataAdmission logpb.ViewMetadataAdmission
}

func (c *cluster) GetViewMetadataAdmission() logpb.ViewMetadataAdmission {
	c.waitReady()
	return c.services.Load().viewMetadataAdmission
}

func (s *services) addCN(values []metadata.CNService) {
	s.cn = append(s.cn, values...)
}

func (s *services) addTN(values []metadata.TNService) {
	s.tn = append(s.tn, values...)
}
