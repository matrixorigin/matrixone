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
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plugin"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// pluginRouter is a router implementation that uses external plugin to select CN server.
type pluginRouter struct {
	sid string
	// Router is a delegated impl that is used when plugin flags a Bypass action
	Router
	// plugin is the plugin that is used to select CN server
	plugin Plugin
}

func (r *pluginRouter) admittedPluginCN(
	selected *metadata.CNService,
	ci clientInfo,
) (*CNServer, bool) {
	if selected == nil {
		return nil, false
	}
	base, ok := r.Router.(*router)
	if !ok || base.moCluster == nil {
		// Test/plugin adapters without the production cluster router retain the
		// existing contract. Production always takes the branch below.
		return &CNServer{
			reqLabel:       ci.labelInfo,
			cnLabel:        selected.Labels,
			pluginSelected: true,
			uuid:           selected.ServiceID,
			addr:           selected.SQLAddress,
			hash:           ci.hash,
		}, true
	}
	var current metadata.CNService
	found := false
	base.moCluster.GetCNService(
		clusterservice.NewServiceIDSelector(selected.ServiceID),
		func(service metadata.CNService) bool {
			if service.SQLAddress == selected.SQLAddress {
				current = service
				found = true
			}
			return false
		},
	)
	if !found || !ci.inComputeGroup(base.moCluster, current) {
		return nil, false
	}
	cn := cnForClient(ci, &current)
	cn.pluginSelected = true
	return cn, true
}

func newPluginRouter(sid string, r Router, p Plugin) *pluginRouter {
	return &pluginRouter{
		sid:    sid,
		Router: r,
		plugin: p,
	}
}

// ConnectRouteSelected preserves Route-selected session semantics (notably CN
// health accounting) when the router is wrapped by a plugin router.
func (r *pluginRouter) ConnectRouteSelected(
	cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	if rr, ok := r.Router.(routeSelectedConnector); ok {
		return rr.ConnectRouteSelected(cn, handshakeResp, t)
	}
	return r.Router.Connect(cn, handshakeResp, t)
}

func (r *pluginRouter) resolveComputeGroup(ctx context.Context, c *clientInfo) error {
	if rr, ok := r.Router.(computeGroupResolver); ok {
		return rr.resolveComputeGroup(ctx, c)
	}
	return nil
}

func (r *pluginRouter) ConnectContext(
	ctx context.Context, cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	if rr, ok := r.Router.(contextConnector); ok {
		return rr.ConnectContext(ctx, cn, handshakeResp, t)
	}
	return r.Router.Connect(cn, handshakeResp, t)
}

func (r *pluginRouter) releaseRouteProbe(cn *CNServer) {
	releaseRouterProbe(r.Router, cn)
}

func (r *pluginRouter) ConnectRouteSelectedContext(
	ctx context.Context, cn *CNServer, handshakeResp *frontend.Packet, t *tunnel,
) (ServerConn, []byte, error) {
	if rr, ok := r.Router.(contextRouteSelectedConnector); ok {
		return rr.ConnectRouteSelectedContext(ctx, cn, handshakeResp, t)
	}
	if rr, ok := r.Router.(routeSelectedConnector); ok {
		return rr.ConnectRouteSelected(cn, handshakeResp, t)
	}
	return r.ConnectContext(ctx, cn, handshakeResp, t)
}

// RouteForTransfer preserves plugin routing semantics for session transfer /
// migration, but intentionally bypasses the breaker/probe gate: transfer
// traffic must not consume a recovery probe that belongs to new-session
// routing.
func (r *pluginRouter) RouteForTransfer(
	ctx context.Context, sid string, ci clientInfo, source transferSource, filter func(string) bool,
) (*CNServer, error) {
	re, err := r.plugin.RecommendCN(ctx, ci)
	if err != nil {
		return nil, err
	}
	if re.Updated {
		if rr, ok := r.Router.(RefreshableRouter); ok {
			rr.Refresh(false)
		}
	}
	switch re.Action {
	case plugin.Select:
		if plannedMove(ctx) != nil {
			return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
		}
		if re.CN == nil {
			return nil, moerr.NewInternalErrorNoCtx("no CN server selected")
		}
		if base, ok := r.Router.(*router); ok && base.moCluster != nil {
			cn, err := base.routeForTransfer(ctx, ci, source, filter, re.CN)
			if err == nil && cn.pluginSelected {
				v2.ProxyConnectSelectCounter.Inc()
			}
			return cn, err
		}
		if !source.excludes(re.CN.ServiceID, re.CN.SQLAddress, filter) {
			if cn, admitted := r.admittedPluginCN(re.CN, ci); admitted {
				v2.ProxyConnectSelectCounter.Inc()
				return cn, nil
			}
		}
	case plugin.Reject:
		v2.ProxyConnectRejectCounter.Inc()
		return nil, withCode(moerr.NewInfoNoCtx(re.Message), codeAuthFailed)
	case plugin.Bypass:
		sid = r.sid
	default:
		return nil, moerr.NewInternalErrorNoCtxf("unknown recommended action %d", re.Action)
	}
	if rr, ok := r.Router.(transferRouter); ok {
		return rr.RouteForTransfer(ctx, sid, ci, source, filter)
	}
	return r.Router.Route(ctx, sid, ci, filter)
}

func (r *pluginRouter) CanReuseCachedCN(cn *CNServer, client clientInfo) bool {
	if rr, ok := r.Router.(cacheReuseChecker); ok {
		return rr.CanReuseCachedCN(cn, client)
	}
	return true
}

// Route implements Router.Route.
func (r *pluginRouter) Route(
	ctx context.Context, sid string, ci clientInfo, filter func(uuid string) bool,
) (*CNServer, error) {
	re, err := r.plugin.RecommendCN(ctx, ci)
	if err != nil {
		return nil, err
	}
	if re.Updated {
		// plugin signals that a state updated has happened, request a refresh if the delegated router is refreshable
		if rr, ok := r.Router.(RefreshableRouter); ok {
			rr.Refresh(false)
		}
	}
	switch re.Action {
	case plugin.Select:
		if re.CN == nil {
			return nil, moerr.NewInternalErrorNoCtx("no CN server selected")
		}
		// selected CN should be filtered out, fall back to the delegated router
		if filter != nil && filter(re.CN.SQLAddress) {
			return r.Router.Route(ctx, sid, ci, filter)
		}
		cn, admitted := r.admittedPluginCN(re.CN, ci)
		if !admitted {
			return r.Router.Route(ctx, sid, ci, filter)
		}
		v2.ProxyConnectSelectCounter.Inc()
		// In plugin mode, a plugin-selected CN must still honor the same
		// breaker/probe gate as normal routing: a CN in active cooldown should
		// be skipped, an expired breaker should get at most one half-open
		// probe, and an all-unhealthy candidate set should fast-fail with the
		// busy error. Otherwise every fresh session would keep hitting the same
		// known-bad plugin-selected CN until Connect times out.
		if rr, ok := r.Router.(*router); ok && rr.health != nil {
			candidates, allBusy := rr.health.pick([]*CNServer{cn})
			if allBusy {
				// The plugin-selected CN is still in active cooldown. Fall back
				// to the delegated router and exclude this CN so another healthy
				// peer (if any) can still be chosen.
				prevFilter := filter
				filter = func(addr string) bool {
					if addr == re.CN.SQLAddress {
						return true
					}
					return prevFilter != nil && prevFilter(addr)
				}
				cn, err := r.Router.Route(ctx, sid, ci, filter)
				// If excluding the selected CN leaves no candidates, preserve the
				// breaker semantics: the reason this plugin-selected path failed
				// is that its chosen CN is cooling down, not that the cluster has
				// no CNs at all.
				if err != nil && moerr.IsSameMoErr(err, noCNServerErr) {
					return nil, allCNServersBusyErr
				}
				return cn, err
			}
			// pick's invariant guarantees non-empty candidates when !allBusy.
			if len(candidates) > 0 {
				candidates[0].hash = ci.hash
				return candidates[0], nil
			}
		}
		return cn, nil
	case plugin.Reject:
		v2.ProxyConnectRejectCounter.Inc()
		return nil, withCode(moerr.NewInfoNoCtx(re.Message),
			codeAuthFailed)
	case plugin.Bypass:
		return r.Router.Route(ctx, r.sid, ci, filter)
	default:
		return nil, moerr.NewInternalErrorNoCtxf("unknown recommended action %d", re.Action)
	}
}

// Plugin is the interface of proxy plugin.
type Plugin interface {
	// RecommendCN returns the recommended CN server.
	RecommendCN(ctx context.Context, client clientInfo) (*plugin.Recommendation, error)
}

type rpcPlugin struct {
	client  morpc.RPCClient
	backend string
	timeout time.Duration
}

func newRPCPlugin(sid string, backend string, timeout time.Duration) (*rpcPlugin, error) {
	codec := morpc.NewMessageCodec(
		sid,
		func() morpc.Message {
			return &plugin.Response{}
		},
	)
	backendOpts := []morpc.BackendOption{
		morpc.WithBackendConnectTimeout(timeout),
		morpc.WithBackendHasPayloadResponse(),
		morpc.WithBackendLogger(logutil.GetGlobalLogger().Named("plugin-backend")),
	}
	bf := morpc.NewGoettyBasedBackendFactory(codec, backendOpts...)

	clientOpts := []morpc.ClientOption{
		morpc.WithClientInitBackends([]string{backend}, []int{1}),
		morpc.WithClientMaxBackendPerHost(10),
		morpc.WithClientLogger(logutil.GetGlobalLogger()),
	}
	cli, err := morpc.NewClient("plugin-client", bf, clientOpts...)
	if err != nil {
		return nil, err
	}
	return &rpcPlugin{client: cli, backend: backend, timeout: timeout}, nil
}

func (p *rpcPlugin) RecommendCN(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
	labels := ci.labelInfo.allLabels()
	if ci.ComputeGroup != "" {
		labels[clusterservice.ComputeGroupKey] = ci.ComputeGroup
	}
	resp, err := p.request(ctx, &plugin.Request{ClientInfo: &plugin.ClientInfo{
		Tenant:        string(ci.Tenant),
		Username:      ci.username,
		OriginIP:      ci.originIP.String(),
		LabelSelector: labels,
	}})
	if err != nil {
		return nil, err
	}
	return resp.Recommendation, nil
}

func (p *rpcPlugin) Close() error {
	return p.client.Close()
}

func (p *rpcPlugin) request(ctx context.Context, req *plugin.Request) (*plugin.Response, error) {
	cc, cancel := context.WithTimeoutCause(ctx, p.timeout, moerr.CauseRequest)
	defer cancel()
	f, err := p.client.Send(cc, p.backend, req)
	if err != nil {
		return nil, moerr.AttachCause(ctx, err)
	}
	defer f.Close()
	resp, err := f.Get()
	if err != nil {
		return nil, err
	}
	return resp.(*plugin.Response), nil
}
