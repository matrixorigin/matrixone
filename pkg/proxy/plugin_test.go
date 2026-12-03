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
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plugin"
	"github.com/stretchr/testify/require"
)

var _ Router = (*pluginRouter)(nil)

type cacheReuseTestRouter struct {
	routeErrRouter
	client clientInfo
	result bool
}

func (r *cacheReuseTestRouter) CanReuseCachedCN(_ *CNServer, client clientInfo) bool {
	r.client = client
	return r.result
}

type mockPlugin struct {
	mockRecommendCNFn func(ctx context.Context, clientInfo clientInfo) (*plugin.Recommendation, error)
}

func (p *mockPlugin) RecommendCN(ctx context.Context, clientInfo clientInfo) (*plugin.Recommendation, error) {
	if p.mockRecommendCNFn != nil {
		return p.mockRecommendCNFn(ctx, clientInfo)
	}
	return &plugin.Recommendation{
		Action: plugin.Bypass,
	}, nil
}

type mockRouter struct {
	mockRouteFn func(ctx context.Context, ci clientInfo) (*CNServer, error)

	refreshCount       int
	connectCount       int
	routeSelectedCount int
}

func (r *mockRouter) Route(ctx context.Context, sid string, ci clientInfo, f func(string) bool) (*CNServer, error) {
	if r.mockRouteFn != nil {
		return r.mockRouteFn(ctx, ci)
	}
	return nil, nil
}

func (r *mockRouter) SelectByConnID(connID uint32) (*CNServer, error) {
	return nil, nil
}

func (r *mockRouter) Connect(c *CNServer, handshakeResp *frontend.Packet, t *tunnel) (ServerConn, []byte, error) {
	r.connectCount++
	return nil, nil, nil
}

func (r *mockRouter) ConnectRouteSelected(c *CNServer, handshakeResp *frontend.Packet, t *tunnel) (ServerConn, []byte, error) {
	r.routeSelectedCount++
	return r.Connect(c, handshakeResp, t)
}

func (r *mockRouter) AllServers(sid string) ([]*CNServer, error) {
	return nil, nil
}

func (r *mockRouter) Refresh(sync bool) {
	r.refreshCount++
}

type contextRecordingRouter struct {
	mockRouter
	connectContextCount       int
	routeSelectedContextCount int
}

func (r *contextRecordingRouter) ConnectContext(
	context.Context, *CNServer, *frontend.Packet, *tunnel,
) (ServerConn, []byte, error) {
	r.connectContextCount++
	return nil, []byte("context"), nil
}

func (r *contextRecordingRouter) ConnectRouteSelectedContext(
	context.Context, *CNServer, *frontend.Packet, *tunnel,
) (ServerConn, []byte, error) {
	r.routeSelectedContextCount++
	return nil, []byte("selected-context"), nil
}

func TestPluginRouter_PropagatesConnectionContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cn := &CNServer{}
	pack := &frontend.Packet{}
	tun := &tunnel{}

	contextual := &contextRecordingRouter{}
	pr := newPluginRouter("", contextual, nil)
	_, response, err := pr.ConnectContext(ctx, cn, pack, tun)
	require.NoError(t, err)
	require.Equal(t, []byte("context"), response)
	_, response, err = pr.ConnectRouteSelectedContext(ctx, cn, pack, tun)
	require.NoError(t, err)
	require.Equal(t, []byte("selected-context"), response)
	require.Equal(t, 1, contextual.connectContextCount)
	require.Equal(t, 1, contextual.routeSelectedContextCount)
	require.Zero(t, contextual.connectCount)
	require.Zero(t, contextual.routeSelectedCount)

	legacy := &mockRouter{}
	legacyPR := newPluginRouter("", legacy, nil)
	_, _, err = legacyPR.ConnectContext(ctx, cn, pack, tun)
	require.NoError(t, err)
	_, _, err = legacyPR.ConnectRouteSelectedContext(ctx, cn, pack, tun)
	require.NoError(t, err)
	require.Equal(t, 2, legacy.connectCount)
	require.Equal(t, 1, legacy.routeSelectedCount)
}

func TestPluginRouterCanReuseCachedCNDelegatesClientInfo(t *testing.T) {
	delegate := &cacheReuseTestRouter{result: false}
	router := newPluginRouter("", delegate, nil)
	client := clientInfo{labelInfo: labelInfo{Tenant: "tenant1"}}

	require.False(t, router.CanReuseCachedCN(&CNServer{uuid: "cn1"}, client))
	require.Equal(t, client, delegate.client)
}

func TestPluginRouter_SelectHonorsBreaker(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	defer st.Stop()
	hc := &mockHAKeeperClient{}
	hc.updateCN("cn0", "8.8.8.8:6001", map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	mc.ForceRefresh(true)
	re := testRebalancer(t, st, logger, mc)

	base := newRouter(mc, re, newMockSQLWorker(), true, withCNHealthCheckFailThreshold(1)).(*router)
	// Trip the plugin-selected CN and leave it in active cooldown. Since this
	// is the only CN in the cluster, pluginRouter must surface allBusy.
	base.health.reportFailure("cn0", "8.8.8.8:6001")

	p := &mockPlugin{mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
		return &plugin.Recommendation{
			Action: plugin.Select,
			CN: &metadata.CNService{
				ServiceID:  "cn0",
				SQLAddress: "8.8.8.8:6001",
			},
		}, nil
	}}
	pr := newPluginRouter("", base, p)

	cn, err := pr.Route(context.TODO(), "", clientInfo{labelInfo: labelInfo{Tenant: "t1"}}, nil)
	require.Error(t, err)
	require.Nil(t, cn)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrAllCNServersBusy),
		"expected plugin-selected tripped CN to respect all-busy semantics, got: %v", err)
}

func TestPluginRouter_SelectBypassesBreakerOnTransfer(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	defer st.Stop()
	hc := &mockHAKeeperClient{}
	hc.updateCN("cn0", "8.8.8.8:6001", map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	mc.ForceRefresh(true)
	re := testRebalancer(t, st, logger, mc)

	base := newRouter(mc, re, newMockSQLWorker(), true, withCNHealthCheckFailThreshold(1)).(*router)
	base.health.reportFailure("cn0", "8.8.8.8:6001")

	p := &mockPlugin{mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
		return &plugin.Recommendation{
			Action: plugin.Select,
			CN: &metadata.CNService{
				ServiceID:  "cn0",
				SQLAddress: "8.8.8.8:6001",
			},
		}, nil
	}}
	pr := newPluginRouter("", base, p)
	tr, ok := any(pr).(transferRouter)
	require.True(t, ok)
	cn, err := tr.RouteForTransfer(context.TODO(), "", clientInfo{labelInfo: labelInfo{Tenant: "t1"}}, transferSource{}, nil)
	require.NoError(t, err)
	require.NotNil(t, cn)
	require.Equal(t, "cn0", cn.uuid)
	require.True(t, cn.pluginSelected)
}

func TestPluginRouter_Route(t *testing.T) {
	defer leaktest.AfterTest(t)()

	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	tests := []struct {
		name              string
		mockRouteFn       func(ctx context.Context, ci clientInfo) (*CNServer, error)
		mockRecommendCNFn func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error)
		expectErr         bool
		expectUUID        string
		expectPluginRoute bool
		expectRefresh     int
		filter            func(prevAddr string) bool
	}{{
		name: "recommend select CN",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action: plugin.Select,
				CN: &metadata.CNService{
					ServiceID: "cn0",
				},
			}, nil
		},
		expectUUID:        "cn0",
		expectPluginRoute: true,
	}, {
		name: "recommend bypass",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action: plugin.Bypass,
			}, nil
		},
		mockRouteFn: func(ctx context.Context, ci clientInfo) (*CNServer, error) {
			return &CNServer{uuid: "cn1"}, nil
		},
		expectUUID: "cn1",
	}, {
		name: "recommend reject",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action:  plugin.Reject,
				Message: "IP not in whitelist",
			}, nil
		},
		expectErr: true,
	}, {
		name: "error after bypass",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action: plugin.Bypass,
			}, nil
		},
		mockRouteFn: func(ctx context.Context, ci clientInfo) (*CNServer, error) {
			return nil, moerr.NewInternalErrorNoCtx("boom")
		},
		expectErr: true,
	}, {
		name: "unknown action",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action: -1,
			}, nil
		},
		expectErr: true,
	}, {
		name: "error recommend",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return nil, moerr.NewInternalErrorNoCtx("boom")
		},
		expectErr: true,
	}, {
		name: "refresh",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action: plugin.Select,
				CN: &metadata.CNService{
					ServiceID: "cn0",
				},
				Updated: true,
			}, nil
		},
		expectUUID:        "cn0",
		expectPluginRoute: true,
		expectRefresh:     1,
	}, {
		name: "filter out current CN",
		mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{
				Action: plugin.Select,
				CN: &metadata.CNService{
					ServiceID:  "cn0",
					SQLAddress: "8.8.8.8:6001",
				},
				Updated: true,
			}, nil
		},
		mockRouteFn: func(ctx context.Context, ci clientInfo) (*CNServer, error) {
			return &CNServer{uuid: "cn1"}, nil
		},
		expectRefresh: 1,
		expectUUID:    "cn1",
		filter: func(addr string) bool {
			return addr == "8.8.8.8:6001"
		},
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &mockPlugin{mockRecommendCNFn: tt.mockRecommendCNFn}
			r := &mockRouter{mockRouteFn: tt.mockRouteFn}
			pr := newPluginRouter("", r, p)
			cn, err := pr.Route(context.TODO(), "", clientInfo{}, tt.filter)
			if tt.expectErr {
				require.Error(t, err)
				require.Nil(t, cn)
			} else {
				require.NotNil(t, cn)
				require.Equal(t, tt.expectUUID, cn.uuid)
				require.Equal(t, tt.expectPluginRoute, cn.pluginSelected)
			}
			require.Equal(t, r.refreshCount, tt.expectRefresh)
		})
	}
}

func TestPluginRouter_SelectCooldownFallsBackToDelegatedRoute(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	defer st.Stop()
	hc := &mockHAKeeperClient{}
	// Two CNs for the same tenant.
	hc.updateCN("cn0", "8.8.8.8:6001", map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	hc.updateCN("cn1", "8.8.8.8:6002", map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	mc.ForceRefresh(true)
	re := testRebalancer(t, st, logger, mc)

	base := newRouter(mc, re, newMockSQLWorker(), true, withCNHealthCheckFailThreshold(1)).(*router)
	// Trip the plugin-selected CN so pluginRouter must not return it.
	base.health.reportFailure("cn0", "8.8.8.8:6001")

	p := &mockPlugin{mockRecommendCNFn: func(ctx context.Context, ci clientInfo) (*plugin.Recommendation, error) {
		return &plugin.Recommendation{
			Action: plugin.Select,
			CN: &metadata.CNService{
				ServiceID:  "cn0",
				SQLAddress: "8.8.8.8:6001",
			},
		}, nil
	}}
	pr := newPluginRouter("", base, p)
	cn, err := pr.Route(context.TODO(), "", clientInfo{labelInfo: labelInfo{Tenant: "t1"}}, nil)
	require.NoError(t, err)
	require.NotNil(t, cn)
	require.Equal(t, "cn1", cn.uuid)
}

func TestPluginRouter_SelectPendingAdmissionFallsBackToReadyCN(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	defer st.Stop()
	hc := &mockHAKeeperClient{value: logservicepb.ClusterDetails{
		ViewMetadataAdmission: &logservicepb.ViewMetadataAdmission{
			Enabled: true,
			Epoch:   4,
		},
		CNStores: []logservicepb.CNStore{
			{
				UUID:                            "pending-cn",
				SQLAddress:                      "8.8.8.8:6001",
				WorkState:                       metadata.WorkState_Working,
				ViewMetadataAdmissionGeneration: 20,
			},
			{
				UUID:                            "ready-cn",
				SQLAddress:                      "8.8.8.8:6002",
				WorkState:                       metadata.WorkState_Working,
				ViewMetadataAdmissionGeneration: 21,
				ViewMetadataAdmissionReady:      true,
			},
		},
	}}
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	mc.ForceRefresh(true)
	re := testRebalancer(t, st, rt.Logger(), mc)
	base := newRouter(mc, re, newMockSQLWorker(), true).(*router)
	p := &mockPlugin{mockRecommendCNFn: func(context.Context, clientInfo) (*plugin.Recommendation, error) {
		return &plugin.Recommendation{
			Action: plugin.Select,
			CN: &metadata.CNService{
				ServiceID:  "pending-cn",
				SQLAddress: "8.8.8.8:6001",
			},
		}, nil
	}}
	pr := newPluginRouter("", base, p)

	cn, err := pr.Route(context.Background(), "", clientInfo{}, nil)
	require.NoError(t, err)
	require.Equal(t, "ready-cn", cn.uuid)
	require.Equal(t, uint64(21), cn.admissionGeneration)
}

func TestRPCPlugin(t *testing.T) {
	defer leaktest.AfterTest(t)()

	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	tests := []struct {
		name       string
		response   *plugin.Recommendation
		expectErr  bool
		expectUUID string
	}{{
		name:     "plugin bypass",
		response: &plugin.Recommendation{Action: plugin.Bypass},
	}, {
		name: "plugin select",
		response: &plugin.Recommendation{
			Action: plugin.Select,
			CN: &metadata.CNService{
				ServiceID: "cn0",
			},
		},
	}, {
		name: "plugin reject",
		response: &plugin.Recommendation{
			Action:  plugin.Reject,
			Message: "boom",
		},
	},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			addr := "unix:///tmp/plugin.sock"
			s, err := morpc.NewRPCServer("test-plugin-server",
				addr,
				morpc.NewMessageCodec(
					"",
					func() morpc.Message {
						return &plugin.Request{}
					},
				),
			)
			require.NoError(t, err)
			s.RegisterRequestHandler(func(ctx context.Context, msg morpc.RPCMessage, sequence uint64, cs morpc.ClientSession) error {
				request := msg.Message
				r, ok := request.(*plugin.Request)
				require.True(t, ok)
				return cs.Write(ctx, &plugin.Response{
					RequestID:      r.RequestID,
					Recommendation: tt.response,
				})
			})
			require.NoError(t, s.Start())
			defer func() {
				require.NoError(t, s.Close())
			}()
			p, err := newRPCPlugin("", addr, time.Second)
			defer func() {
				require.NoError(t, p.Close())
			}()
			require.NoError(t, err)
			rec, err := p.RecommendCN(ctx, clientInfo{})
			require.NoError(t, err)
			require.Equal(t, tt.response.Action, rec.Action)
		})
	}
}
