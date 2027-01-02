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
	"fmt"
	"io"
	"net"

	"github.com/fagongzi/goetty/v2"
	"github.com/petermattis/goid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	moconfig "github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// handler is the proxy service handler.
type handler struct {
	ctx     context.Context
	logger  *log.MOLogger
	config  Config
	stopper *stopper.Stopper
	// moCluster is the CN server cache, and is used to filter
	// CN servers by label.
	moCluster clusterservice.MOCluster
	// router select the best CN server and connects to it.
	router Router
	// plugin owns the optional RPC client used by the decorated router.
	plugin *rpcPlugin
	// rebalancer is the global rebalancer.
	rebalancer *rebalancer
	// counterSet counts the events in proxy.
	counterSet *counterSet
	// haKeeperClient is the client to communicate with HAKeeper.
	haKeeperClient logservice.ProxyHAKeeperClient
	// ipNetList is the list of ip net, which is parsed from CIDRs.
	ipNetList []*net.IPNet
	// SQLWorker works for the SQL selection. It connects to some
	// CN server and query for some information.
	sqlWorker SQLWorker
	// queryClient is the client which could send RPC request to query server.
	queryClient client.QueryClient
	// connCache is the cache of server connections.
	connCache ConnCache
	// sessionAllocator owns all MySQL protocol buffers retained by this Proxy.
	// Sharing it avoids one ManagedAllocator (and its arenas) per connection.
	sessionAllocator frontend.Allocator
	// connectionLimiter bounds aggregate and per-tenant live connections.
	connectionLimiter *connectionLimiter
	// protocolMemoryLimiter serializes phase overlap against the headroom left
	// after steady per-connection protocol memory has been reserved.
	protocolMemoryLimiter *protocolMemoryLimiter
}

var ErrNoAvailableCNServers = moerr.NewInternalErrorNoCtx("no available CN servers")

// newProxyHandler creates a new proxy handler.
func newProxyHandler(
	ctx context.Context,
	rt runtime.Runtime,
	cfg Config,
	st *stopper.Stopper,
	cs *counterSet,
	haKeeperClient logservice.ProxyHAKeeperClient,
	test bool,
) (*handler, error) {
	protocolMemoryLimiter, err := newProtocolMemoryLimiter(&cfg)
	if err != nil {
		return nil, err
	}
	frontendParameters := &moconfig.FrontendParameters{
		GuestMmuLimitation: int64(protocolMemoryLimiter.budget.managedBytes),
	}
	sessionAllocator := frontend.NewSessionAllocator(
		moconfig.NewParameterUnit(frontendParameters, nil, nil, nil),
	)

	// Create the MO cluster. It starts private background tasks immediately, so
	// keep local ownership until the complete handler has been constructed.
	clusterClient := haKeeperClient
	var resources *resourceClient
	if cfg.resourceAwareEnabled() {
		resources = &resourceClient{ProxyHAKeeperClient: haKeeperClient}
		clusterClient = resources
	}
	mc := clusterservice.NewMOCluster(cfg.UUID, clusterClient, cfg.Cluster.RefreshInterval.Duration)
	constructed := false
	var pluginClient *rpcPlugin
	var queryClient client.QueryClient
	defer func() {
		if constructed {
			return
		}
		if queryClient != nil {
			_ = queryClient.Close()
		}
		if pluginClient != nil {
			_ = pluginClient.Close()
		}
		mc.Close()
	}()

	// Create fallible standalone clients before starting rebalancer tasks.
	if cfg.Plugin != nil {
		pluginClient, err = newRPCPlugin(cfg.UUID, cfg.Plugin.Backend, cfg.Plugin.Timeout)
		if err != nil {
			return nil, err
		}
	}
	security, err := morpc.NewProxySecurity(cfg.Security)
	if err != nil {
		return nil, err
	}
	queryClient, err = client.NewQueryClient(cfg.UUID, morpc.Config{BackendOptions: security.BackendOptions()})
	if err != nil {
		return nil, err
	}

	// Share the router's breaker with load balancing before the rebalancer starts.
	var health *cnHealthChecker
	if test {
		health = newCNHealthChecker()
	} else if !cfg.CNHealthCheckDisabled {
		health = newCNHealthChecker(
			withCNHealthCooldown(cfg.CNHealthCheckBaseCooldown.Duration, cfg.CNHealthCheckMaxCooldown.Duration),
			withCNHealthFailThreshold(cfg.CNHealthCheckFailThreshold),
			// The probe slot must outlive a full connect and auth attempt.
			withCNHealthProbeWindow(cfg.ConnectTimeout.Duration+cfg.AuthTimeout.Duration),
		)
	}

	// Create the rebalancer.
	var opts []rebalancerOption
	opts = append(opts,
		withRebalancerInterval(cfg.RebalanceInterval.Duration),
		withRebalancerTolerance(cfg.RebalanceTolerance),
	)
	if cfg.loadAwareEnabled() {
		opts = append(opts, withLoadBalancing(resources, health))
	}
	if cfg.RebalanceDisabled {
		opts = append(opts, withRebalancerDisabled())
	}

	re, err := newRebalancer(st, rt.Logger(), mc, opts...)
	if err != nil {
		return nil, err
	}

	// The SQL worker is mainly used in router currently.
	sw := newSQLWorker()

	var ru Router
	if test {
		ru = newRouter(mc, re, re.connManager, false,
			withSessionAllocator(sessionAllocator),
			withCNHealthChecker(health))
	} else {
		ru = newRouter(mc, re, sw, false,
			withSessionAllocator(sessionAllocator),
			withConnectTimeout(cfg.ConnectTimeout.Duration),
			withAuthTimeout(cfg.AuthTimeout.Duration),
			withCNHealthChecker(health))
	}

	// Decorate the router if plugin is enabled.
	if pluginClient != nil {
		ru = newPluginRouter(cfg.UUID, ru, pluginClient)
	}

	var ipNetList []*net.IPNet
	for _, cidr := range cfg.InternalCIDRs {
		_, ipNet, err := net.ParseCIDR(cidr)
		if err != nil {
			rt.Logger().Error("failed to parse CIDR",
				zap.String("CIDR", cidr),
				zap.Error(err))
		} else {
			ipNetList = append(ipNetList, ipNet)
		}
	}
	maxConnections := cfg.MaxConnections
	if maxConnections == 0 {
		maxConnections = defaultMaxConnections
	}
	maxConnectionsPerTenant := cfg.MaxConnectionsPerTenant
	if maxConnectionsPerTenant == 0 {
		maxConnectionsPerTenant = min(defaultMaxConnectionsPerTenant, maxConnections)
	}
	h := &handler{
		ctx:              ctx,
		logger:           rt.Logger(),
		config:           cfg,
		stopper:          st,
		moCluster:        mc,
		counterSet:       cs,
		router:           ru,
		plugin:           pluginClient,
		rebalancer:       re,
		haKeeperClient:   haKeeperClient,
		ipNetList:        ipNetList,
		sqlWorker:        sw,
		queryClient:      queryClient,
		sessionAllocator: sessionAllocator,
		connectionLimiter: newConnectionLimiter(
			maxConnections,
			maxConnectionsPerTenant,
		),
		protocolMemoryLimiter: protocolMemoryLimiter,
	}
	if h.config.ConnCacheEnabled && h.config.Plugin == nil {
		var cacheOpts []connCacheOption
		cacheOpts = append(cacheOpts,
			withMOCluster(mc),
			withQueryClient(queryClient),
			withCounterSet(cs),
		)
		if checker, ok := ru.(cacheReuseChecker); ok {
			cacheOpts = append(cacheOpts, withCanReuseCN(checker.CanReuseCachedCN))
		}
		h.connCache = newConnCache(ctx, cfg.UUID, rt.Logger(), cacheOpts...)
	} else if h.config.ConnCacheEnabled && h.config.Plugin != nil {
		rt.Logger().Warn("proxy conn cache disabled because plugin routing is enabled")
	}
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	constructed = true
	return h, nil
}

// handle handles the incoming connection.
func (h *handler) handle(c goetty.IOSession) error {
	h.logger.Info("new connection comes", zap.Uint64("session ID", c.ID()))
	v2.ProxyConnectAcceptedCounter.Inc()
	h.counterSet.connAccepted.Add(1)
	defer func() {
		v2.ProxyConnectClosedCounter.Inc()
	}()

	admission, preadmitted := takeConnectionAdmission(c.RawConn())
	if !preadmitted {
		var ok bool
		admission, ok = h.connectionLimiter.acquire()
		if !ok {
			v2.ProxyConnectRejectCounter.Inc()
			writeConnectionLimitError(c.RawConn())
			return nil
		}
	} else if admission == nil {
		// Goetty shutdown may close the raw connection immediately before the
		// handler begins. In that ordering the connection wrapper remains the
		// lease owner and has already released it.
		v2.ProxyConnectRejectCounter.Inc()
		return nil
	}
	defer admission.release()

	v2.ProxyConnectionsCurrentGauge.Inc()
	h.counterSet.connTotal.Add(1)
	defer func() {
		v2.ProxyConnectionsCurrentGauge.Dec()
		h.counterSet.connTotal.Add(-1)
	}()

	// Create a new tunnel to manage client connection and server connection.
	tunnelOptions := []tunnelOption{
		withRealConn(),
		withRebalancePolicy(RebalancePolicyMapping[h.config.RebalancePolicy]),
		withRebalancer(h.rebalancer),
		withConnCacheEnabled(h.connCache != nil),
	}
	if h.connCache != nil {
		tunnelOptions = append(tunnelOptions, withCacheReuseBarrier())
	}
	t := newTunnel(h.ctx, h.logger, h.counterSet, tunnelOptions...)
	var cc ClientConn
	var sc ServerConn
	var st *stopper.Stopper
	defer func() {
		if cc != nil && cc.RawConn() != nil {
			if err := cc.RawConn().Close(); err != nil && !logutil.IsExpectedConnectionCloseError(err) {
				h.logger.Error("failed to close tcp connection", zap.Uint32("ConnID", cc.ConnID()), zap.String("phase", "interrupt"), zap.Error(err))
			}
		}
		_ = t.Close()
		if st != nil {
			st.Stop()
		}
		if sc != nil {
			cached := false
			if clientConn, ok := cc.(*clientConn); ok && h.connCache != nil {
				cached = clientConn.isConnCached()
			}
			if !cached {
				serverC := t.getServerConn()
				if serverC == nil {
					serverC = sc
				}
				_ = serverC.Close()
			}
		}
		// A cached backend cannot be reused and client state cannot be released
		// until all forwarding and transfer work for this tunnel has stopped.
		t.workers.Wait()
		if cc != nil {
			_ = cc.Close()
		}
		t.markCacheReuseReady()
	}()

	cc, err := newClientConn(
		h.ctx,
		&h.config,
		h.logger,
		h.counterSet,
		c,
		h.haKeeperClient,
		h.moCluster,
		h.router,
		t,
		h.ipNetList,
		h.queryClient,
		h.connCache,
		withClientConnAllocator(h.sessionAllocator),
		withClientConnAdmission(admission),
		withClientConnProtocolMemoryLimiter(h.protocolMemoryLimiter),
	)
	if err != nil {
		h.logger.Error("failed to create client conn", zap.Error(err))
		return err
	}
	h.logger.Debug("client conn created")

	// client builds connections with a best CN server and returns
	// the server connection.
	sc, err = cc.BuildConnWithServer(h.ctx, transferSource{})
	if err != nil {
		if isConnEndErr(err) {
			return nil
		}
		if isProxyAdmissionError(err) {
			v2.ProxyConnectRejectCounter.Inc()
			h.logger.Debug("connection rejected during handshake", zap.Error(err))
			cc.SendErrToClient(err)
			return nil
		}
		h.logger.Error("failed to create server conn", zap.Error(err))
		h.counterSet.updateWithErr(err)
		cc.SendErrToClient(err)
		return err
	}
	h.logger.Debug("server conn created")

	goId := goid.Get()

	h.logger.Info("build connection",
		zap.String("client->proxy", fmt.Sprintf("%s -> %s", cc.RawConn().RemoteAddr(), cc.RawConn().LocalAddr())),
		zap.String("proxy->server", fmt.Sprintf("%s -> %s", sc.RawConn().LocalAddr(), sc.RawConn().RemoteAddr())),
		zap.Uint32("conn ID", cc.ConnID()),
		zap.Uint64("session ID", c.ID()),
		zap.Int64("goId", goId),
	)

	st = stopper.NewStopper("proxy-conn-handle", stopper.WithLogger(h.logger.RawLogger()))
	// Starts the event handler go-routine to handle the events comes from tunnel data flow,
	// such as, kill connection event.
	if err := st.RunNamedTask("event-handler", func(ctx context.Context) {
		for {
			select {
			case e := <-t.reqC:
				if err := cc.HandleEvent(ctx, e, t.respC); err != nil {
					h.logger.Error("failed to handle event",
						zap.Any("event", e), zap.Error(err))
				}
			case r := <-t.respC:
				if len(r) > 0 {
					t.mu.Lock()
					// We must call this method because it locks writeMu.
					if err := t.mu.serverConn.writeDataDirectly(cc.RawConn(), r); err != nil {
						h.logger.Error("failed to write event response",
							zap.Any("response", r), zap.Error(err))
					}
					t.mu.Unlock()
				}
			case <-ctx.Done():
				h.logger.Debug("event handler stopped.")
				return
			}
		}
	}); err != nil {
		return err
	}

	if err := t.run(cc, sc); err != nil {
		if h.ctx.Err() != nil {
			h.cleanupBackendOnClientDisconnect(io.EOF, cc, t)
		}
		return err
	}
	return h.waitForTunnel(cc, t, c.ID(), goId)
}

func (h *handler) waitForTunnel(cc ClientConn, t *tunnel, sessionID uint64, goId int64) error {
	var err error
	select {
	case err = <-t.errC:
	case <-h.ctx.Done():
		// Preserve an already-published transport error over a later stop.
		select {
		case err = <-t.errC:
		default:
			err = h.ctx.Err()
		}
	}
	if contextErr := h.ctx.Err(); contextErr != nil && errors.Is(err, contextErr) {
		// A pipe can label its parent's cancellation as a server disconnect;
		// it does not prove that a forwarded statement has stopped on the CN.
		h.cleanupBackendOnClientDisconnect(io.EOF, cc, t)
		return err
	}
	return h.handleTunnelErr(err, cc, t, sessionID, goId)
}

func (h *handler) rejectBeforeSession(conn net.Conn) {
	v2.ProxyConnectAcceptedCounter.Inc()
	v2.ProxyConnectRejectCounter.Inc()
	v2.ProxyConnectClosedCounter.Inc()
	h.counterSet.connAccepted.Add(1)
	writeConnectionLimitError(conn)
}

func (h *handler) handleTunnelErr(err error, cc ClientConn, t *tunnel, sessionID uint64, goId int64) error {
	clientDisconnect := getErrorCode(err) == codeClientDisconnect
	if !clientDisconnect && t != nil && t.hasInFlightClientRequest() {
		clientDisconnect = (isEOFErr(err) || isConnEndErr(err)) &&
			getErrorCode(err) != codeServerDisconnect
	}
	if clientDisconnect {
		h.cleanupBackendOnClientDisconnect(err, cc, t)
	}
	if isEOFErr(err) || isConnEndErr(err) {
		h.logger.Info("connection closed",
			zap.Uint32("Conn ID", cc.ConnID()),
			zap.Uint64("session ID", sessionID),
			zap.Int64("goId", goId),
		)
		return nil
	}
	h.counterSet.updateWithErr(err)
	h.logger.Error("proxy handle error",
		zap.Uint32("Conn ID", cc.ConnID()),
		zap.Uint64("session ID", sessionID),
		zap.Int64("goId", goId),
		zap.Error(err),
	)
	return err
}

func (h *handler) cleanupBackendOnClientDisconnect(err error, cc ClientConn, t *tunnel) {
	if cc == nil || getErrorCode(err) == codeServerDisconnect ||
		(getErrorCode(err) != codeClientDisconnect && !isEOFErr(err) && !isConnEndErr(err)) {
		return
	}
	var currentSC ServerConn
	if t != nil {
		// Error publication can precede Close. Seal migration publication before
		// selecting the terminal backend for synchronous disconnect cleanup.
		_ = t.Close()
		currentSC = t.getServerConn()
	}
	if t != nil && t.hasExpectedCacheQuit() {
		return
	}
	if t != nil && t.hasExpectedClientQuit() {
		h.closeBackendAfterClientDisconnect(cc, currentSC)
		return
	}
	if isEOFErr(err) || isConnEndErr(err) {
		if t == nil || !t.hasInFlightClientRequest() {
			h.closeBackendAfterClientDisconnect(cc, currentSC)
			return
		}
	}
	// Close the captured backend before any control-plane notification. The
	// notification is bounded and best-effort, but it must not keep the CN
	// transport (and its processlist row) alive while it waits.
	h.closeBackendAfterClientDisconnect(cc, currentSC)
	if err := cc.KillCurrentBackendConn(currentSC); err != nil {
		h.logger.Warn("failed to kill backend connection after client disconnect",
			zap.Uint32("Conn ID", cc.ConnID()),
			zap.Error(err),
		)
	}
}

func (h *handler) closeBackendAfterClientDisconnect(cc ClientConn, sc ServerConn) {
	if sc == nil {
		return
	}
	if err := sc.Close(); err != nil {
		h.logger.Warn("failed to close backend connection after client disconnect",
			zap.Uint32("Conn ID", cc.ConnID()),
			zap.Error(err),
		)
	}
}

// closeDependencies runs after the server has joined its connection handlers.
func (h *handler) closeDependencies() {
	if h != nil {
		if h.connCache != nil {
			_ = h.connCache.Close()
		}
		if h.queryClient != nil {
			_ = h.queryClient.Close()
		}
		if h.plugin != nil {
			_ = h.plugin.Close()
		}
		_ = h.haKeeperClient.Close()
	}
}
