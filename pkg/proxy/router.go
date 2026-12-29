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
	"slices"
	"time"

	"github.com/petermattis/goid"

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
	RouteForTransfer(ctx context.Context, sid string, client clientInfo, filter func(string) bool) (*CNServer, error)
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

// withCNHealthCheckDisabled disables the CN health circuit breaker.
func withCNHealthCheckDisabled() routeOption {
	return func(r *router) {
		r.healthDisabled = true
	}
}

// withCNHealthCheckCooldown sets the base and max cooldown of the CN health
// circuit breaker.
func withCNHealthCheckCooldown(base, max time.Duration) routeOption {
	return func(r *router) {
		r.healthOpts = append(r.healthOpts, withCNHealthCooldown(base, max))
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
		sqlRouter:  sqlRouter,
		test:       test,
	}
	for _, opt := range opts {
		opt(rt)
	}
	if rt.authTimeout == 0 { // for test
		rt.authTimeout = defaultAuthTimeout / 3
	}
	if !rt.healthDisabled {
		rt.health = newCNHealthChecker(rt.healthOpts...)
	}
	if r != nil && r.load != nil {
		r.health.Store(rt.health)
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
				uuid: s.ServiceID,
				addr: s.SQLAddress,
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
			cns = append(cns, &CNServer{
				reqLabel: c.labelInfo,
				cnLabel:  s.Labels,
				uuid:     s.ServiceID,
				addr:     s.SQLAddress,
			})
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
			cns = append(cns, &CNServer{
				reqLabel: c.labelInfo,
				cnLabel:  s.Labels,
				uuid:     s.ServiceID,
				addr:     s.SQLAddress,
			})
		},
	)
	return cns
}

func (r *router) routeCandidates(sid string, c clientInfo, filter func(string) bool) []*CNServer {
	var cns []*CNServer
	if c.isSuperTenant() {
		cns = r.selectForSuperTenant(sid, c, filter)
	} else {
		cns = r.selectForCommonTenant(sid, c, filter)
	}
	return cns
}

// Route implements the Router interface.
func (r *router) Route(ctx context.Context, sid string, c clientInfo, filter func(string) bool) (*CNServer, error) {
	cns := r.routeCandidates(sid, c, filter)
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

// RouteForTransfer selects a CN for migration within the current route tier.
// Transfer traffic bypasses the breaker so it leaves recovery probes to new sessions.
func (r *router) RouteForTransfer(
	ctx context.Context, sid string, c clientInfo, filter func(string) bool,
) (*CNServer, error) {
	// Exclusions apply within the resolved tier. An excluded source or a failed
	// destination is still part of the cluster's tenant placement.
	cns := r.routeCandidates(sid, c, nil)
	if plan := plannedMove(ctx); plan != nil {
		ids := make([]string, 0, len(cns))
		for _, cn := range cns {
			ids = append(ids, cn.uuid)
		}
		return r.routeMove(plan, c, cns, ids, filter)
	}
	if filter != nil {
		cns = slices.DeleteFunc(cns, func(cn *CNServer) bool { return filter(cn.addr) })
	}
	cnCount := len(cns)
	v2.ProxyAvailableBackendServerNumGauge.
		WithLabelValues(string(c.Tenant)).Set(float64(cnCount))

	if cnCount == 0 {
		return nil, noCNServerErr
	}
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
	if !r.health.canReuseCachedCN(cn.uuid) || r.moCluster == nil {
		return false
	}

	candidates := make([]metadata.CNService, 0)
	r.moCluster.GetCNService(
		clusterservice.NewSelector(),
		func(service metadata.CNService) bool {
			candidates = append(candidates, service)
			return true
		},
	)
	if len(candidates) == 0 {
		return false
	}

	// Apply the exact fresh-session routing policy to the current metadata for
	// all working CNs. The full snapshot is required because labeled and empty
	// CNs form priority tiers: whether a cached fallback remains eligible can
	// change when another CN is added or removed.
	eligible, err := preferredTierContains(context.Background(), candidates, client, cn.uuid)
	return err == nil && eligible
}

// transferStillNeeded rechecks drain and evacuation requests against current
// discovery before either the worker or a client response starts migration.
func transferStillNeeded(ctx context.Context, mc clusterservice.MOCluster, client clientInfo, source *CNServer, typ transferType) bool {
	if typ == transferByScaling || source.pluginSelected {
		needed := true
		err := clusterservice.GetCNServiceWithoutWorkingStateWithContext(ctx, mc,
			clusterservice.NewServiceIDSelector(source.uuid), func(cn metadata.CNService) bool {
				if typ == transferByScaling {
					needed = isDraining(cn)
				} else {
					needed = !canRouteToCN(cn)
				}
				return false
			})
		return err == nil && needed
	}

	var candidates []metadata.CNService
	err := clusterservice.GetCNServiceWithoutWorkingStateWithContext(ctx, mc, clusterservice.NewSelector(),
		func(cn metadata.CNService) bool {
			if canRouteToCN(cn) {
				candidates = append(candidates, cn)
			}
			return true
		})
	if err != nil {
		return false
	}
	eligible, err := preferredTierContains(ctx, candidates, client, source.uuid)
	return err == nil && !eligible
}

func preferredTierContains(
	ctx context.Context, candidates []metadata.CNService, client clientInfo, source string,
) (bool, error) {
	eligible := false
	selector := client.labelInfo.genSelector(clusterservice.EQ_Globbing)
	appendFn := func(service *metadata.CNService) {
		if service.ServiceID == source {
			eligible = true
		}
	}
	var err error
	if client.isSuperTenant() {
		err = route.RouteForSuperTenantCandidates(ctx, candidates, selector, client.username, nil, appendFn)
	} else {
		err = route.RouteForCommonTenantCandidates(ctx, candidates, selector, nil, appendFn)
	}
	return eligible, err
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
	if accountHealth {
		defer r.health.endConnect(r.health.beginConnect(cn))
	}
	// Creates a server connection.
	sc, err := newServerConnContext(
		ctx, cn, r.rebalancer, r.connectTimeout, r.sessionAllocator,
	)
	if err != nil {
		// Connection failed, remove the placeholder that was added in selectOne.
		r.rebalancer.connManager.cancelSelection(cn)
		// Only Route-selected session connects feed back into the breaker, and
		// only timeout/overload-like failures should be classified as
		// temporarily unhealthy. Hard dial failures (ECONNREFUSED, etc.) keep
		// their old semantics instead of being globally reclassified as
		// "busy".
		if accountHealth && isTimeoutErr(err) {
			r.health.reportFailure(cn)
		}
		return nil, nil, err
	}

	// For test, ignore handshake phase.
	if r.test {
		sc.register(r.rebalancer.connManager, t)
		if accountHealth {
			r.health.reportSuccess(cn)
		}
		// The second value should be recognized OK packet.
		return sc, makeOKPacket(8), nil
	}

	// Use the handshakeResp, which is auth request from client, to communicate
	// with CN server.
	resp, err := func() (*frontend.Packet, error) {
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
		}
		return resp, err
	}()
	if err != nil {
		_ = sc.Close()
		// Handshake failed, remove the placeholder that was added in selectOne.
		r.rebalancer.connManager.cancelSelection(cn)
		if accountHealth && isTimeoutErr(err) {
			// A handshake timeout (most commonly an overloaded CN stuck on
			// login/session creation) marks the CN temporarily unhealthy.
			r.health.reportFailure(cn)
		}
		return nil, nil, err
	}
	// After connect succeed, track the connection.
	sc.register(r.rebalancer.connManager, t)
	if accountHealth {
		// The Route-selected CN accepted a new session: close its breaker if
		// it was open.
		r.health.reportSuccess(cn)
	}

	return sc, packetToBytes(resp), nil
}

// Connect implements the Router interface. It is used by internal/admin paths
// (kill, upgrade, temp exec) and therefore does NOT mutate the CN health
// breaker.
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
