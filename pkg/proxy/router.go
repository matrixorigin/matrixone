// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"context"
	"errors"
	"time"

	"github.com/petermattis/goid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/route"
)

const (
	tenantLabelKey = "account"
)

var (
	// noCNServerErr indicates that there are no available CN servers.
	noCNServerErr = moerr.NewInternalErrorNoCtx("no available CN server")
	// allCNServersBusyErr indicates that all CN servers are busy, possibly due to too many active transactions
	allCNServersBusyErr = moerr.NewAllCNServersBusyNoCtx()
)

// Router is an interface to select CN server and connects to it.
type Router interface {
	// Route selects the best CN server according to the clientInfo.
	// This is the only method that allocate *CNServer, and other
	// SelectXXX method in this interface select CNServer from the
	// ones it allocated.
	// filter is a function which is used to do more checks whether the
	// CN server is a proper one. If it returns true, means that CN
	// server is not a valid one.
	Route(ctx context.Context, sid string, client clientInfo, filter func(string) bool) (*CNServer, error)

	// SelectByConnID selects the CN server which has the connection ID.
	SelectByConnID(connID uint32) (*CNServer, error)

	// AllServers returns all CN servers. Note that the request user have to be
	// sys tenant.
	AllServers(sid string) ([]*CNServer, error)

	// Connect connects to the CN server and returns the connection.
	// It should take a handshakeResp as a parameter, which is the auth
	// request from client including tenant, username, database and others.
	Connect(c *CNServer, handshakeResp *frontend.Packet, t *tunnel) (ServerConn, []byte, error)
}

// routeSelectedConnector is implemented by routers that distinguish
// Route-selected new-session connects from internal/admin connects. The
// former should feed success/failure back into the CN health breaker; the
// latter must not mutate breaker state because they bypass the Route/probe
// state machine.
type routeSelectedConnector interface {
	ConnectRouteSelected(c *CNServer, handshakeResp *frontend.Packet, t *tunnel) (ServerConn, []byte, error)
}

// contextConnector and contextRouteSelectedConnector keep Router source
// compatibility while allowing connection phases that own transient memory to
// propagate their lifecycle context through dial and backend authentication.
type contextConnector interface {
	ConnectContext(
		ctx context.Context,
		c *CNServer,
		handshakeResp *frontend.Packet,
		t *tunnel,
	) (ServerConn, []byte, error)
}

type contextRouteSelectedConnector interface {
	ConnectRouteSelectedContext(
		ctx context.Context,
		c *CNServer,
		handshakeResp *frontend.Packet,
		t *tunnel,
	) (ServerConn, []byte, error)
}

type probeReleaser interface {
	releaseRouteProbe(cn *CNServer)
}

func releaseRouterProbe(r Router, cn *CNServer) {
	if r == nil || cn == nil {
		return
	}
	if pr, ok := r.(probeReleaser); ok {
		pr.releaseRouteProbe(cn)
	}
}

func connectRouterWithContext(
	ctx context.Context,
	r Router,
	cn *CNServer,
	handshakeResp *frontend.Packet,
	t *tunnel,
	routeSelected bool,
) (ServerConn, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cause := operationContextCause(ctx); cause != nil {
		return nil, nil, cause
	}
	if routeSelected {
		if rr, ok := r.(contextRouteSelectedConnector); ok {
			return rr.ConnectRouteSelectedContext(ctx, cn, handshakeResp, t)
		}
		if rr, ok := r.(routeSelectedConnector); ok {
			return rr.ConnectRouteSelected(cn, handshakeResp, t)
		}
	}
	if rr, ok := r.(contextConnector); ok {
		return rr.ConnectContext(ctx, cn, handshakeResp, t)
	}
	return r.Connect(cn, handshakeResp, t)
}

// transferRouter is implemented by routers that want session transfer /
// migration traffic to select a target CN without consuming a breaker-managed
// recovery probe. The transfer path is control-plane traffic, not a new
// client-session connect.
type transferRouter interface {
	RouteForTransfer(ctx context.Context, sid string, client clientInfo, source transferSource, filter func(string) bool) (*CNServer, error)
}

// computeGroupResolver is implemented by routers that know the compute groups. It
// sets the group that the client names, and the hash that includes it. This is
// done once for a connection, before it gets its first CN.
type computeGroupResolver interface {
	resolveComputeGroup(ctx context.Context, c *clientInfo) error
}

// transferSource identifies the current backend and why the reservation wants
// to move it. addr is the socket peer. cn holds the CN's advertised address.
// The zero value is used when establishing a session.
type transferSource struct {
	addr string
	cn   *CNServer
	typ  transferType
}

func (s transferSource) matches(id, addr string) bool {
	return s.addr != "" && addr == s.addr ||
		s.cn != nil && (s.cn.uuid != "" && s.cn.uuid == id || s.cn.addr != "" && s.cn.addr == addr)
}

func (s transferSource) excludes(id, addr string, filter func(string) bool) bool {
	return s.matches(id, addr) || filter != nil && filter(addr)
}

// A plugin recommendation identifies the live source by its registered
// endpoint. A resolved socket peer is only a fallback when no endpoint was
// registered.
func (s transferSource) isCurrentBackend(id, addr string) bool {
	endpoint := s.addr
	if s.cn != nil {
		if s.cn.uuid != "" && s.cn.uuid != id {
			return false
		}
		if s.cn.addr != "" {
			endpoint = s.cn.addr
		}
	}
	return endpoint != "" && endpoint == addr
}

// cacheReuseChecker is implemented by routers that can decide whether a cached
// backend connection is still eligible for a fresh client login. Cached reuse
// must honor the same CN health policy as a new session route.
type cacheReuseChecker interface {
	CanReuseCachedCN(cn *CNServer, client clientInfo) bool
}

// RefreshableRouter is a router that can be refreshed to get latest route strategy
type RefreshableRouter interface {
	Router

	Refresh(sync bool)
}

// router can route the client connections to backend CN servers.
// Also, it can balance the load between CN servers so there is a
// rebalancer in it.
type router struct {
	rebalancer *rebalancer
	moCluster  clusterservice.MOCluster
	refresh    clusterRefresh
	sqlRouter  SQLRouter
	test       bool

	// timeout configs.
	connectTimeout time.Duration
	authTimeout    time.Duration

	// health is the per-CN circuit breaker used to skip CN servers that are
	// temporarily unable to accept new connections. It may be nil, which
	// disables the feature.
	health *cnHealthChecker
	// healthDisabled, when true, leaves health nil after construction.
	healthDisabled bool
	// healthOpts are applied when the default health checker is built.
	healthOpts []cnHealthOption

	// sessionAllocator is shared by all client and backend protocol sessions
	// owned by this Proxy instance.
	sessionAllocator frontend.Allocator
}

const (
	clusterRefreshInterval = 200 * time.Millisecond
	clusterRefreshTimeout  = time.Second
)

// clusterRefresh limits the refreshes that connections without a CN ask for.
type clusterRefresh struct {
	running chan struct{} // holds an element during a refresh
	done    time.Time     // end of the last one
}

// refreshCluster gets the CN servers from HAKeeper again, unless that has just
// been done. Connections that arrive during a refresh wait for it and share it.
func (r *router) refreshCluster(ctx context.Context) {
	cluster, ok := r.moCluster.(clusterservice.AuthoritativeRefresher)
	if !ok {
		return
	}
	started := time.Now()
	select {
	case r.refresh.running <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-r.refresh.running }()
	if started.Sub(r.refresh.done) < clusterRefreshInterval {
		return
	}
	ctx, cancel := context.WithTimeoutCause(ctx, clusterRefreshTimeout, moerr.CauseRefresh)
	defer cancel()
	if err := cluster.Refresh(ctx); err != nil {
		logutil.Warn("proxy failed to refresh the CN servers", zap.Error(err))
	}
	r.refresh.done = time.Now()
}

type routeOption func(*router)

var _ Router = (*router)(nil)

func withConnectTimeout(t time.Duration) routeOption {
	return func(r *router) {
		r.connectTimeout = t
	}
}

func withAuthTimeout(t time.Duration) routeOption {
	return func(r *router) {
		r.authTimeout = t
	}
}

func withSessionAllocator(allocator frontend.Allocator) routeOption {
	return func(r *router) {
		r.sessionAllocator = allocator
	}
}

func withCNHealthChecker(health *cnHealthChecker) routeOption {
	return func(r *router) {
		r.health = health
		r.healthDisabled = health == nil
	}
}

// withCNHealthCheckFailThreshold sets how many consecutive connect failures
// trip a CN's health breaker.
func withCNHealthCheckFailThreshold(threshold int) routeOption {
	return func(r *router) {
		r.healthOpts = append(r.healthOpts, withCNHealthFailThreshold(threshold))
	}
}

// withCNHealthCheckProbeWindow sets the half-open probe slot lifetime.
func withCNHealthCheckProbeWindow(d time.Duration) routeOption {
	return func(r *router) {
		r.healthOpts = append(r.healthOpts, withCNHealthProbeWindow(d))
	}
}

// newCNConnector creates a Router.
func newRouter(
	mc clusterservice.MOCluster,
	r *rebalancer,
	sqlRouter SQLRouter,
	test bool,
	opts ...routeOption,
) Router {
	rt := &router{
		rebalancer: r,
		moCluster:  mc,
		refresh:    clusterRefresh{running: make(chan struct{}, 1)},
		sqlRouter:  sqlRouter,
		test:       test,
	}
	for _, opt := range opts {
		opt(rt)
	}
	if rt.authTimeout == 0 { // for test
		rt.authTimeout = defaultAuthTimeout / 3
	}
	if rt.health == nil && !rt.healthDisabled {
		rt.health = newCNHealthChecker(rt.healthOpts...)
	}
	return rt
}

// SelectByConnID implements the Router interface.
func (r *router) SelectByConnID(connID uint32) (*CNServer, error) {
	cn, err := r.sqlRouter.GetCNServerByConnID(connID)
	if err != nil {
		logutil.Errorf("failed to get cn server by conn id %d goId %d: %v", connID, goid.Get(), err)
		return nil, err
	}
	if cn == nil {
		return nil, noCNServerErr
	}
	// Return a new CNServer instance for temporary connection.
	return &CNServer{
		connID: cn.connID,
		salt:   cn.salt,
		uuid:   cn.uuid,
		addr:   cn.addr,
	}, nil
}

// AllServers implements the Router interface.
func (r *router) AllServers(sid string) ([]*CNServer, error) {
	var cns []*CNServer
	route.RouteForSuperTenant(
		sid,
		clusterservice.NewSelectAll(), "dump", nil,
		func(s *metadata.CNService) {
			cns = append(cns, &CNServer{
				uuid:                s.ServiceID,
				addr:                s.SQLAddress,
				admissionGeneration: s.ViewMetadataAdmissionGeneration,
			})
		})
	return cns, nil
}

// selectForSuperTenant is used to select CN servers for sys tenant.
// For more detail, see route.RouteForSuperTenant.
func (r *router) selectForSuperTenant(sid string, c clientInfo, filter func(string) bool) []*CNServer {
	var cns []*CNServer
	route.RouteForSuperTenant(
		sid,
		c.labelInfo.genSelector(clusterservice.EQ_Globbing), c.username, filter,
		func(s *metadata.CNService) {
			cns = append(cns, cnForClient(c, s))
		})
	return cns
}

// selectForCommonTenant is used to select CN servers for common tenant.
// For more detail, see route.RouteForCommonTenant.
func (r *router) selectForCommonTenant(
	sid string,
	c clientInfo,
	filter func(string) bool,
) []*CNServer {
	var cns []*CNServer
	route.RouteForCommonTenant(
		sid,
		c.labelInfo.genSelector(clusterservice.EQ_Globbing), filter, func(s *metadata.CNService) {
			cns = append(cns, cnForClient(c, s))
		},
	)
	return cns
}

func (r *router) routeCandidates(sid string, c clientInfo, filter func(string) bool) []*CNServer {
	var cns []*CNServer
	if c.ComputeGroup != "" {
		_ = c.visitCNs(context.Background(), r.moCluster, r.workingCNs(), nil, c.username, func(s *metadata.CNService) {
			if filter == nil || !filter(s.SQLAddress) {
				cns = append(cns, cnForClient(c, s))
			}
		})
	} else if c.isSuperTenant() {
		cns = r.selectForSuperTenant(sid, c, filter)
	} else {
		cns = r.selectForCommonTenant(sid, c, filter)
	}
	return cns
}

func (r *router) workingCNs() []metadata.CNService {
	var cns []metadata.CNService
	r.moCluster.GetCNService(clusterservice.NewSelector(), func(cn metadata.CNService) bool {
		cns = append(cns, cn)
		return true
	})
	return cns
}

// resolveComputeGroup implements computeGroupResolver. The error does not tell
// whether another account has the group.
func (r *router) resolveComputeGroup(ctx context.Context, c *clientInfo) error {
	if c.ComputeGroup == "" || c.Group != nil {
		return nil
	}
	group, ok := c.findComputeGroup(r.moCluster)
	if !ok {
		// A CN that has just started is not known before the next refresh.
		r.refreshCluster(ctx)
		if group, ok = c.findComputeGroup(r.moCluster); !ok {
			return withCode(moerr.NewInvalidInputNoCtxf(
				"compute group '%s' does not exist or is not available to account '%s'",
				c.ComputeGroup, c.tenantName()), codeAuthFailed)
		}
	}
	c.Group = &group
	var err error
	c.hash, err = c.getHash()
	return err
}

// Route implements the Router interface.
func (r *router) Route(ctx context.Context, sid string, c clientInfo, filter func(string) bool) (*CNServer, error) {
	cns := r.routeCandidates(sid, c, filter)
	if len(cns) == 0 {
		// A CN that has just started is not known before the next refresh.
		r.refreshCluster(ctx)
		cns = r.routeCandidates(sid, c, filter)
	}
	cnCount := len(cns)
	v2.ProxyAvailableBackendServerNumGauge.
		WithLabelValues(string(c.Tenant)).Set(float64(cnCount))

	if cnCount == 0 {
		return nil, noCNServerErr
	}

	// Apply the CN health circuit breaker. This skips CN servers that are
	// temporarily unable to accept connections (e.g. overloaded), so new
	// connections do not keep paying the auth timeout on a known-bad CN.
	candidates, allBusy := r.health.pick(cns)
	if allBusy {
		// Every candidate CN is temporarily unhealthy. Fast-fail with a
		// busy error instead of hanging on a doomed connection or returning
		// a misleading "no available CN server" error. The breaker will let
		// a half-open probe through once a cooldown expires, so the cluster
		// recovers automatically.
		return nil, allCNServersBusyErr
	}

	if len(candidates) == 1 {
		// A single candidate is either the only healthy CN or a half-open
		// probe. In both cases return it directly: routing it through
		// selectOne is unnecessary, and for a probe it would risk dropping
		// the reserved probe slot (see pick's invariants).
		candidates[0].hash = c.hash
		return candidates[0], nil
	}

	s := r.rebalancer.connManager.selectWithResources(c.hash, candidates, r.rebalancer.resources.snapshot())
	if s == nil {
		return nil, ErrNoAvailableCNServers
	}
	// Set the label hash for the select one.
	s.hash = c.hash
	return s, nil
}

// RouteForTransfer chooses a destination without reserving a health probe.
func (r *router) RouteForTransfer(
	ctx context.Context, _ string, c clientInfo, source transferSource, filter func(string) bool,
) (*CNServer, error) {
	return r.routeForTransfer(ctx, c, source, filter, nil)
}

// Source validation and destination selection use the same discovery snapshot.
// In particular, excluding the source must not change the preferred tier.
func (r *router) routeForTransfer(
	ctx context.Context, c clientInfo, source transferSource, filter func(string) bool, recommended *metadata.CNService,
) (*CNServer, error) {
	var working []metadata.CNService
	var pluginTarget *CNServer
	var pluginKeepsSource bool
	var sourcePresent, sourceServing, sourceDraining bool
	err := clusterservice.GetCNServiceWithoutWorkingStateWithContext(ctx, r.moCluster, clusterservice.NewSelector(),
		func(cn metadata.CNService) bool {
			serving := canRouteToCN(cn)
			if source.matches(cn.ServiceID, cn.SQLAddress) {
				sourcePresent, sourceServing, sourceDraining = true, serving, isDraining(cn)
			}
			if serving {
				working = append(working, cn)
				if recommended != nil && recommended.ServiceID == cn.ServiceID && recommended.SQLAddress == cn.SQLAddress &&
					c.inComputeGroup(r.moCluster, cn) {
					if source.typ == transferByEvacuation && source.isCurrentBackend(cn.ServiceID, cn.SQLAddress) {
						// The plugin currently selects this serving backend. Excluding
						// it as a transfer destination must not turn a valid source
						// into an evacuation, even if it began with Bypass.
						pluginKeepsSource = true
					} else if !source.excludes(cn.ServiceID, cn.SQLAddress, filter) {
						pluginTarget = cnForClient(c, &cn)
						pluginTarget.pluginSelected = true
					}
				}
			}
			return true
		})
	if err != nil {
		return nil, err
	}
	if source.typ == transferByScaling && sourcePresent && !sourceDraining ||
		source.typ == transferByEvacuation && sourceServing &&
			(source.cn != nil && source.cn.pluginSelected || pluginKeepsSource) {
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}

	var cns []*CNServer
	var sourceEligible bool
	plan := plannedMove(ctx)
	var pool []string
	var tierCount int
	err = c.visitCNs(ctx, r.moCluster, working, nil, c.username, func(cn *metadata.CNService) {
		tierCount++
		if plan != nil {
			pool = append(pool, cn.ServiceID)
		}
		sourceEligible = sourceEligible || source.matches(cn.ServiceID, cn.SQLAddress)
		if pluginTarget == nil && !source.excludes(cn.ServiceID, cn.SQLAddress, filter) {
			cns = append(cns, cnForClient(c, cn))
		}
	})
	if err != nil {
		return nil, err
	}
	if sourceEligible && (source.typ == transferByEvacuation ||
		source.typ == transferByRebalance && tierCount == 1) {
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if plan != nil {
		if !sourceEligible || source.cn == nil || source.cn.uuid != plan.source || recommended != nil {
			return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
		}
		return r.routeMove(plan, c, cns, pool, nil)
	}
	if pluginTarget != nil {
		return pluginTarget, nil
	}

	if len(cns) == 0 {
		v2.ProxyAvailableBackendServerNumGauge.
			WithLabelValues(string(c.Tenant)).Set(0)
		return nil, noCNServerErr
	}
	// Skip CNs whose health breaker is open without reserving a half-open
	// probe: transfers are control-plane traffic and must not consume a probe
	// slot, nor should selectOne route them onto a tripped CN merely because
	// its connection count dropped during cooldown.
	if r.health != nil {
		healthy := make([]*CNServer, 0, len(cns))
		for _, cn := range cns {
			if r.health.canRouteWithoutProbe(cn.uuid) {
				healthy = append(healthy, cn)
			}
		}
		if len(healthy) == 0 {
			v2.ProxyAvailableBackendServerNumGauge.
				WithLabelValues(string(c.Tenant)).Set(0)
			return nil, allCNServersBusyErr
		}
		cns = healthy
	}

	cnCount := len(cns)
	v2.ProxyAvailableBackendServerNumGauge.
		WithLabelValues(string(c.Tenant)).Set(float64(cnCount))

	if cnCount == 1 {
		cns[0].hash = c.hash
		return cns[0], nil
	}

	s := r.rebalancer.connManager.selectOne(c.hash, cns)
	if s == nil {
		return nil, ErrNoAvailableCNServers
	}
	s.hash = c.hash
	return s, nil
}

// CanReuseCachedCN implements cacheReuseChecker. Cached connections must pass
// the same cluster-eligibility and health gates as a newly routed session.
func (r *router) CanReuseCachedCN(cn *CNServer, client clientInfo) bool {
	if cn == nil {
		return true
	}
	if !r.health.canRouteWithoutProbe(cn.uuid) || r.moCluster == nil {
		return false
	}

	candidates := r.workingCNs()
	if len(candidates) == 0 {
		return false
	}

	// Apply the exact fresh-session routing policy to the current metadata for
	// all working CNs. The full snapshot is required because labeled and empty
	// CNs form priority tiers: whether a cached fallback remains eligible can
	// change when another CN is added or removed.
	eligible := false
	err := client.visitCNs(context.Background(), r.moCluster, candidates, nil, client.username, func(service *metadata.CNService) {
		if service.ServiceID == cn.uuid &&
			service.ViewMetadataAdmissionGeneration == cn.admissionGeneration {
			eligible = true
		}
	})
	return err == nil && eligible
}

func cnForClient(client clientInfo, cn *metadata.CNService) *CNServer {
	return &CNServer{
		reqLabel:            client.labelInfo,
		cnLabel:             cn.Labels,
		uuid:                cn.ServiceID,
		addr:                cn.SQLAddress,
		hash:                client.hash,
		admissionGeneration: cn.ViewMetadataAdmissionGeneration,
	}
}

func (r *router) connect(
	ctx context.Context,
	cn *CNServer,
	handshakeResp *frontend.Packet,
	t *tunnel,
	accountHealth bool,
) (ServerConn, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Creates a server connection.
	sc, err := newServerConnContext(
		ctx, cn, t, r.rebalancer, r.connectTimeout, r.sessionAllocator,
	)
	if err != nil {
		// Connection failed, remove the placeholder that was added in selectOne.
		r.rebalancer.connManager.cancelSelection(cn)
		// Only Route-selected session connects feed back into the breaker, and
		// only timeout/overload-like failures should be classified as
		// temporarily unhealthy. Hard dial failures (ECONNREFUSED, etc.) keep
		// their old semantics instead of being globally reclassified as
		// "busy", while still releasing any reserved half-open probe slot.
		if accountHealth {
			if isTimeoutErr(err) && !errors.Is(ctx.Err(), context.Canceled) {
				r.health.reportFailure(cn)
			} else {
				r.health.releaseProbe(cn)
			}
		}
		return nil, nil, err
	}

	// For test, ignore handshake phase.
	if r.test {
		sc.registerTunnel()
		if accountHealth {
			r.health.reportSuccess(cn)
		}
		// The second value should be recognized OK packet.
		return sc, makeOKPacket(8), nil
	}

	// Use the handshakeResp, which is auth request from client, to communicate
	// with CN server.
	var respBytes []byte
	var handshakeInfo backendHandshakeInfo
	clientCap := handshakePacketCapability(handshakeResp)
	_, err = func() (*frontend.Packet, error) {
		start := time.Now()
		result := "success"
		v2.ProxyBackendHandshakeInflightGauge.Inc()
		defer func() {
			v2.ProxyBackendHandshakeInflightGauge.Dec()
			v2.ProxyBackendHandshakeDurationHistogram.
				WithLabelValues(result).
				Observe(time.Since(start).Seconds())
		}()
		resp, err := sc.HandleHandshakeContext(ctx, handshakeResp, r.authTimeout)
		if err != nil {
			result = "error"
			if isTimeoutErr(err) {
				result = "timeout"
			}
			return nil, err
		}
		respBytes = packetToBytes(resp)
		handshakeInfo = classifyBackendHandshakeWithCap(respBytes, clientCap)
		if handshakeInfo.class != backendHandshakeAccepted {
			result = "error"
		}
		return resp, nil
	}()
	if err != nil {
		_ = sc.Close()
		// Handshake failed, remove the placeholder that was added in selectOne.
		r.rebalancer.connManager.cancelSelection(cn)
		if accountHealth {
			if isTimeoutErr(err) && !errors.Is(ctx.Err(), context.Canceled) {
				// A handshake timeout (most commonly an overloaded CN stuck on
				// login/session creation) marks the CN temporarily unhealthy.
				// Caller/proxy context cancellation is health-neutral and only
				// releases any reserved half-open probe slot.
				r.health.reportFailure(cn)
			} else {
				r.health.releaseProbe(cn)
			}
		}
		return nil, nil, err
	}

	switch handshakeInfo.class {
	case backendHandshakeAccepted:
		// After handshake with backend CN server, set the connID of serverConn.
		cn.connID = sc.ConnID()
		// After connect succeed, track the connection.
		sc.registerTunnel()
		if accountHealth {
			// The Route-selected CN accepted a new session: close its breaker if
			// it was open.
			r.health.reportSuccess(cn)
		}
		return sc, respBytes, nil

	case backendHandshakeUnavailable:
		_ = sc.Close()
		r.rebalancer.connManager.cancelSelection(cn)
		if accountHealth {
			r.health.reportFailure(cn)
		}
		return nil, nil, newBackendUnavailableConnectErr(cn, handshakeInfo)

	case backendHandshakeRejected:
		_ = sc.Close()
		r.rebalancer.connManager.cancelSelection(cn)
		if accountHealth {
			r.health.releaseProbe(cn)
		}
		return nil, nil, newBackendRejectedErr(cn, handshakeInfo)

	default:
		_ = sc.Close()
		r.rebalancer.connManager.cancelSelection(cn)
		if accountHealth {
			r.health.releaseProbe(cn)
		}
		return nil, nil, newBackendProtocolErr(cn, handshakeInfo, len(respBytes))
	}
}

// Connect implements the Router interface. It is used by internal/admin paths
// (kill, upgrade, temp exec) and therefore does NOT mutate the CN health
// breaker.
func (r *router) releaseRouteProbe(cn *CNServer) {
	r.health.releaseProbe(cn)
}

func (r *router) Connect(
	cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	return r.connect(context.Background(), cn, handshakeResp, t, false)
}

func (r *router) ConnectContext(
	ctx context.Context, cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	return r.connect(ctx, cn, handshakeResp, t, false)
}

// ConnectRouteSelected is used only for Route-selected new-session connects.
// Those connects feed timeout/overload failures and successes back into the
// CN health breaker.
func (r *router) ConnectRouteSelected(
	cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	return r.connect(context.Background(), cn, handshakeResp, t, true)
}

func (r *router) ConnectRouteSelectedContext(
	ctx context.Context, cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	return r.connect(ctx, cn, handshakeResp, t, true)
}

// Refresh refreshes the router
func (r *router) Refresh(sync bool) {
	r.moCluster.ForceRefresh(sync)
}
