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
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pluginpb "github.com/matrixorigin/matrixone/pkg/pb/plugin"
)

type noRefreshCluster struct{ clusterservice.MOCluster }

// Pause after the collector has observed discovery, before it can use the view.
type gatedDiscoveryCluster struct {
	clusterservice.MOCluster
	once             sync.Once
	observed, resume chan struct{}
}

func (c *gatedDiscoveryCluster) GetCNService(s clusterservice.Selector, apply func(metadata.CNService) bool) {
	c.MOCluster.GetCNService(s, apply)
	c.pause()
}

func (c *gatedDiscoveryCluster) GetCNServiceWithoutWorkingState(s clusterservice.Selector, apply func(metadata.CNService) bool) {
	c.MOCluster.GetCNServiceWithoutWorkingState(s, apply)
	c.pause()
}

func (c *gatedDiscoveryCluster) pause() {
	c.once.Do(func() {
		close(c.observed)
		<-c.resume
	})
}

func (r *rebalancer) collectTunnels(hash LabelHash) []*tunnel {
	candidates := r.collectRebalanceRequests(context.Background(), hash, r.startRebalancePass())
	tunnels := make([]*tunnel, 0, len(candidates))
	for _, candidate := range candidates {
		tunnels = append(tunnels, candidate.tunnel)
	}
	return tunnels
}

type failedRefreshCluster struct{ clusterservice.MOCluster }

func (failedRefreshCluster) Refresh(context.Context) error { return context.DeadlineExceeded }

type countingRefreshCluster struct {
	clusterservice.MOCluster
	calls int
}

func (c *countingRefreshCluster) Refresh(context.Context) error {
	c.calls++
	return context.DeadlineExceeded
}

type gatedRefreshCluster struct {
	clusterservice.MOCluster
	entered chan struct{}
	release chan struct{}
}

func (c gatedRefreshCluster) Refresh(ctx context.Context) error {
	err := c.MOCluster.(clusterservice.AuthoritativeRefresher).Refresh(ctx)
	close(c.entered)
	select {
	case <-c.release:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type blockingRefreshCluster struct {
	clusterservice.MOCluster
	entered chan struct{}
}

func (c blockingRefreshCluster) Refresh(ctx context.Context) error {
	close(c.entered)
	<-ctx.Done()
	return ctx.Err()
}

func testRebalancer(
	t *testing.T, st *stopper.Stopper, logger *log.MOLogger, mc clusterservice.MOCluster,
) *rebalancer {
	var opts []rebalancerOption
	opts = append(opts,
		withRebalancerInterval(200*time.Millisecond),
		withRebalancerTolerance(0.3),
	)
	re, err := newRebalancer(st, logger, mc, opts...)
	require.NoError(t, err)
	return re
}

func TestCollectTunnels(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	logger := rt.Logger()
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	defer st.Stop()
	ha := LabelHash("hash1")
	reqLabel := newLabelInfo("t1", map[string]string{
		"k1": "v1",
		"k2": "v2",
	})
	cnLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
		"k1":           {Labels: []string{"v1"}},
		"k2":           {Labels: []string{"v2"}},
	}

	cn11 := prepareCN("cn11", hc, ha, reqLabel, cnLabels)
	cn12 := prepareCN("cn12", hc, ha, reqLabel, cnLabels)
	_ = prepareCN("cn13", hc, ha, reqLabel, cnLabels)
	mc.ForceRefresh(true)

	t.Run("tolerance-0.1", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0.1
		tu1 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu1)
		tu2 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu2)
		tu3 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu3)
		tu4 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu4)
		tu5 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn12, tu5)
		require.Equal(t, 2, len(re.collectTunnels(ha)))
	})

	t.Run("tolerance-0.3", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0.3
		tu1 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu1)
		tu2 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu2)
		tu3 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu3)
		tu4 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu4)
		require.Equal(t, 2, len(re.collectTunnels(ha)))
	})

	t.Run("tolerance-0.8", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0.8
		tu1 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu1)
		tu2 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu2)
		tu3 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu3)
		tu4 := newTunnel(ctx, logger, nil)
		re.connManager.connect(cn11, tu4)
		require.Equal(t, 1, len(re.collectTunnels(ha)))
	})
}

func TestCollectTunnels_Mixed(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	st := stopper.NewStopper("test-proxy", stopper.WithLogger(rt.Logger().RawLogger()))
	defer st.Stop()
	ha := LabelHash("hash1")
	cs := newCounterSet()
	reqLabel := newLabelInfo("t1", map[string]string{
		"k1": "v1",
	})
	cnLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
		"k1":           {Labels: []string{"v1"}},
	}

	t.Run("balance-in-shared", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()
		hc := &mockHAKeeperClient{}
		mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
		defer mc.Close()
		rt.SetGlobalVariables(runtime.ClusterService, mc)

		shared01 := prepareCN("shared01", hc, ha, reqLabel, nil)
		shared02 := prepareCN("shared02", hc, ha, reqLabel, nil)
		mc.ForceRefresh(true)

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0
		tu1 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared01, tu1)
		tu2 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared01, tu2)
		tu3 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared01, tu3)
		tu4 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared02, tu4)
		require.Equal(t, 1, len(re.collectTunnels(ha)))
	})

	t.Run("balance-in-selected", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()
		hc := &mockHAKeeperClient{}
		mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
		defer mc.Close()
		rt.SetGlobalVariables(runtime.ClusterService, mc)

		_ = prepareCN("shared01", hc, ha, reqLabel, nil)
		_ = prepareCN("shared02", hc, ha, reqLabel, nil)
		tenant01 := prepareCN("tenant01", hc, ha, reqLabel, cnLabels)
		tenant02 := prepareCN("tenant02", hc, ha, reqLabel, cnLabels)
		mc.ForceRefresh(true)

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0
		tu1 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant01, tu1)
		tu2 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant01, tu2)
		tu3 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant01, tu3)
		tu4 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant02, tu4)
		require.Equal(t, 1, len(re.collectTunnels(ha)))
	})

	t.Run("migrate-tunnels-to-selected", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()
		hc := &mockHAKeeperClient{}
		mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
		defer mc.Close()
		rt.SetGlobalVariables(runtime.ClusterService, mc)

		shared01 := prepareCN("shared01", hc, ha, reqLabel, nil)
		shared02 := prepareCN("shared02", hc, ha, reqLabel, nil)
		_ = prepareCN("tenant01", hc, ha, reqLabel, cnLabels)
		mc.ForceRefresh(true)

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0
		tu1 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared01, tu1)
		tu2 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared01, tu2)
		tu3 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared02, tu3)
		tu4 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared02, tu4)
		require.Equal(t, 4, len(re.collectTunnels(ha)))
	})

	t.Run("mixed-tunnels", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.TODO())
		defer cancel()
		hc := &mockHAKeeperClient{}
		mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
		defer mc.Close()
		rt.SetGlobalVariables(runtime.ClusterService, mc)

		shared01 := prepareCN("shared01", hc, ha, reqLabel, nil)
		_ = prepareCN("shared02", hc, ha, reqLabel, nil)
		tenant01 := prepareCN("tenant01", hc, ha, reqLabel, cnLabels)
		tenant02 := prepareCN("tenant02", hc, ha, reqLabel, cnLabels)
		mc.ForceRefresh(true)

		re := testRebalancer(t, st, logger, mc)
		re.tolerance = 0
		tu1 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant01, tu1)
		tu2 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant01, tu2)
		tu3 := newTunnel(ctx, logger, cs)
		re.connManager.connect(tenant02, tu3)
		tu4 := newTunnel(ctx, logger, cs)
		re.connManager.connect(shared01, tu4)
		// tenant01 2 connections
		// tenant02 1 connection
		// shared01 1 connection
		// shared02 0 connection
		// expect migrating tu4 to tenant02 in this case
		tunnels := re.collectTunnels(ha)
		require.Equal(t, 1, len(tunnels))
		require.Equal(t, tu4, tunnels[0])
	})
}

func TestCollectTunnelsSourceOutsideCurrentRoute(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("source-outside-route")
	tenantLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	}
	otherLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t2"}},
	}
	for _, tc := range []struct {
		name           string
		change         func(*mockHAKeeperClient)
		withTarget     bool
		wantMove       bool
		pluginSelected bool
	}{
		{"source removed", func(hc *mockHAKeeperClient) {
			hc.Lock()
			hc.value.CNStores = hc.value.CNStores[1:]
			hc.Unlock()
		}, true, true, false},
		{"plugin-selected source removed", func(hc *mockHAKeeperClient) {
			hc.Lock()
			hc.value.CNStores = hc.value.CNStores[1:]
			hc.Unlock()
		}, true, true, true},
		{"source draining", func(hc *mockHAKeeperClient) {
			hc.Lock()
			hc.value.CNStores[0].WorkState = metadata.WorkState_Draining
			hc.Unlock()
		}, true, true, false},
		{"plugin-selected source draining", func(hc *mockHAKeeperClient) {
			hc.Lock()
			hc.value.CNStores[0].WorkState = metadata.WorkState_Draining
			hc.Unlock()
		}, true, true, true},
		{"source relabeled", func(hc *mockHAKeeperClient) {
			hc.updateCN("source", "source-addr", otherLabels)
		}, true, true, false},
		{"plugin-selected source stays eligible", func(hc *mockHAKeeperClient) {
			hc.updateCN("source", "source-addr", otherLabels)
		}, true, false, true},
		{"source is sole tenant target", func(hc *mockHAKeeperClient) {
			hc.updateCN("source", "source-addr", tenantLabels)
		}, false, false, false},
		{"shared fallback remains eligible", func(_ *mockHAKeeperClient) {}, false, false, false},
		{"no target", func(hc *mockHAKeeperClient) {
			hc.Lock()
			hc.value.CNStores = nil
			hc.Unlock()
		}, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hc := &mockHAKeeperClient{}
			mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
			defer mc.Close()
			rt.SetGlobalVariables(runtime.ClusterService, mc)
			source := prepareCN("source", hc, hash, labels, nil)
			source.pluginSelected = tc.pluginSelected
			if tc.withTarget {
				prepareCN("target", hc, hash, labels, tenantLabels)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			re := &rebalancer{mc: mc, connManager: newConnManager(), tolerance: 0}
			tunnels := []*tunnel{newTunnel(ctx, rt.Logger(), nil), newTunnel(ctx, rt.Logger(), nil)}
			for _, tun := range tunnels {
				re.connManager.connect(source, tun)
			}
			tc.change(hc)
			mc.ForceRefresh(true)
			got := re.collectTunnels(hash)
			if tc.wantMove {
				require.Len(t, got, len(tunnels))
				seen := make(map[*tunnel]bool, len(got))
				for _, tun := range got {
					require.False(t, seen[tun], "same tunnel selected twice")
					seen[tun] = true
				}
				for _, tun := range tunnels {
					require.True(t, seen[tun], "source tunnel was not selected")
				}
			} else {
				require.Empty(t, got)
			}
		})
	}
}

func TestRebalanceRejectsSupersededRegistration(t *testing.T) {
	logger := runtime.DefaultRuntime().Logger()
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	label := newLabelInfo("t1", nil)
	hash := LabelHash("registration")
	source := &CNServer{uuid: "source", addr: "source-addr", hash: hash, reqLabel: label}
	target := &CNServer{uuid: "target", addr: "target-addr", hash: hash, reqLabel: label}
	hc.updateCN(target.uuid, target.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	for _, tc := range []struct {
		name   string
		next   *CNServer
		queued bool
	}{
		{name: "unchanged", queued: true},
		{name: "moved to eligible CN", next: target},
		{name: "reconnected to same CN", next: source},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue := make(chan transferRequest, 1)
			manager := newConnManager()
			re := &rebalancer{mc: mc, connManager: manager, tunnelDeliver: newTunnelDeliver(queue, logger, manager)}
			tun := newTunnel(t.Context(), logger, nil)
			t.Cleanup(func() { require.NoError(t, tun.Close()) })
			tun.cc = &clientConn{}
			tun.mu.started = true
			tun.mu.sc = &mockServerConn{cn: source}
			re.connManager.connect(source, tun)
			candidates := re.collectRebalanceRequests(t.Context(), hash, re.startRebalancePass())
			require.Len(t, candidates, 1)
			last := source
			if tc.next != nil {
				// A competing migration finishes between selection and queue admission.
				re.connManager.disconnect(source, tun)
				re.connManager.connect(tc.next, tun)
				tun.mu.sc = &mockServerConn{cn: tc.next}
				last = tc.next
			}
			defer re.connManager.disconnect(last, tun)
			re.tunnelDeliver.deliver(candidates[0])
			require.Equal(t, tc.queued, tun.mu.inTransfer)
			if tc.queued {
				require.Len(t, queue, 1)
				require.Equal(t, candidates[0], <-queue)
			} else {
				require.Empty(t, queue)
			}
		})
	}
}

func TestRebalanceCancelsObsoleteEvacuation(t *testing.T) {
	rt := runtime.DefaultRuntime()
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	t.Cleanup(mc.Close)
	hash := LabelHash("evacuation")
	label := newLabelInfo("t1", nil)
	preferred := map[string]metadata.LabelList{tenantLabelKey: {Labels: []string{"t1"}}}
	other := map[string]metadata.LabelList{tenantLabelKey: {Labels: []string{"t2"}}}
	source := prepareCN("source", hc, hash, label, other)
	prepareCN("peer", hc, hash, label, preferred)
	for _, deferred := range []bool{false, true} {
		name := "waiting in queue"
		if deferred {
			name = "waiting for transaction"
		}
		t.Run(name, func(t *testing.T) {
			hc.updateCN(source.uuid, source.addr, other)
			mc.ForceRefresh(true)
			manager := newConnManager()
			queue := make(chan transferRequest, 1)
			re := &rebalancer{mc: mc, connManager: manager,
				tunnelDeliver: newTunnelDeliver(queue, rt.Logger(), manager)}
			tun := newTunnel(t.Context(), rt.Logger(), newCounterSet(), withRebalancer(re))
			t.Cleanup(func() { require.NoError(t, tun.Close()) })
			tun.cc = &clientConn{}
			tun.mu.started = true
			tun.mu.sc = &mockServerConn{cn: source}
			tun.mu.csp = &pipe{}
			tun.mu.scp = &pipe{src: newMySQLConn("", nil, 0, nil, nil, false, 0)}
			tun.mu.scp.mu.inTxn = true
			manager.connect(source, tun)
			re.doRebalanceContext(t.Context())
			require.Len(t, queue, 1)
			request := <-queue
			if deferred {
				require.ErrorIs(t, tun.transfer(t.Context(), request.typ), moerr.GetOkExpectedNotSafeToStartTransfer())
				require.True(t, tun.hasTransferIntent())
			}

			// Both CNs are eligible again. Destination selection could still
			// find a peer, but this evacuation has lost its reason to move.
			hc.updateCN(source.uuid, source.addr, preferred)
			mc.ForceRefresh(true)
			if deferred {
				require.NoError(t, tun.transferSync(t.Context()))
			} else {
				require.NoError(t, tun.transfer(t.Context(), request.typ))
				require.Zero(t, tun.counterSet.connMigrationRequested.Load())
			}
			require.False(t, tun.hasTransferIntent())
			require.False(t, tun.mu.inTransfer)
		})
	}
}

func TestTransferRouteKeepsCurrentTenantTier(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	tenant := map[string]metadata.LabelList{tenantLabelKey: {Labels: []string{"t1"}}}
	hc.updateCN("current", "current-addr", tenant)
	hc.updateCN("peer", "peer-addr", tenant)
	hc.updateCN("shared", "shared-addr", nil)
	mc.ForceRefresh(true)
	mgr := newConnManager()
	r := newRouter(mc, &rebalancer{connManager: mgr}, mgr, false).(*router)
	ci := clientInfo{labelInfo: newLabelInfo("t1", nil)}
	excludeCurrent := func(addr string) bool { return addr == "current-addr" }

	cn, err := r.RouteForTransfer(t.Context(), "", ci, excludeCurrent)
	require.NoError(t, err)
	require.Equal(t, "peer", cn.uuid)
	_, err = r.RouteForTransfer(t.Context(), "", ci, func(addr string) bool {
		return addr != "shared-addr"
	})
	require.ErrorIs(t, err, noCNServerErr, "retry exclusions cannot change the route tier")

	// The peer leaves after the move was planned. The current CN is still
	// eligible, so filtering its address must not make shared the best tier.
	require.NoError(t, hc.updateCNWorkState(t.Context(), logpb.CNWorkState{
		UUID: "peer", State: metadata.WorkState_Draining,
	}))
	mc.ForceRefresh(true)
	_, err = r.RouteForTransfer(t.Context(), "", ci, excludeCurrent)
	require.ErrorIs(t, err, noCNServerErr)

	// Once the current CN is draining too, shared really is the best tier.
	require.NoError(t, hc.updateCNWorkState(t.Context(), logpb.CNWorkState{
		UUID: "current", State: metadata.WorkState_Draining,
	}))
	mc.ForceRefresh(true)
	cn, err = r.RouteForTransfer(t.Context(), "", ci, excludeCurrent)
	require.NoError(t, err)
	require.Equal(t, "shared", cn.uuid)
}

func TestCollectTunnelsDoesNotSelectLateBuiltinRegistration(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("late-builtin")
	prepareCN("shared", hc, hash, labels, nil)
	mc.ForceRefresh(true)
	gate := &gatedDiscoveryCluster{MOCluster: mc, observed: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(gate.resume) })
	defer resume()
	re := &rebalancer{mc: gate, connManager: newConnManager()}
	oldTunnel := newTunnel(t.Context(), rt.Logger(), nil)
	re.connManager.connect(&CNServer{uuid: "removed", hash: hash, reqLabel: labels}, oldTunnel)

	result := make(chan []*tunnel, 1)
	go func() { result <- re.collectTunnels(hash) }()
	select {
	case <-gate.observed:
	case <-time.After(3 * time.Second):
		t.Fatal("collector did not read discovery")
	}
	prepareCN("tenant", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	router := newRouter(mc, re, nil, true)
	cn, err := router.Route(t.Context(), "", clientInfo{labelInfo: labels, hash: hash}, nil)
	require.NoError(t, err)
	require.Equal(t, "tenant", cn.uuid)
	lateTunnel := newTunnel(t.Context(), rt.Logger(), nil)
	re.connManager.connect(cn, lateTunnel)
	resume()
	select {
	case got := <-result:
		require.Equal(t, []*tunnel{oldTunnel}, got, "only the obsolete registration may be rebalanced")
	case <-time.After(3 * time.Second):
		t.Fatal("collection did not finish")
	}
}

func TestCollectTunnelsUsesSysSessionFallback(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("sys", nil)
	hash := LabelHash("sys-fallback")
	target := prepareCN("tenant", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	source := &CNServer{uuid: "removed", addr: "old", hash: hash, reqLabel: labels}
	re := &rebalancer{mc: mc, connManager: newConnManager()}
	router := newRouter(mc, re, nil, true).(transferRouter)
	expected := make([]*tunnel, 0, 2)
	for _, username := range []string{"operator", "root", "DUMP"} {
		client := clientInfo{labelInfo: labels, hash: hash, username: username}
		tun := newTunnel(t.Context(), rt.Logger(), nil)
		tun.cc = &clientConn{clientInfo: client}
		re.connManager.connect(source, tun)
		cn, err := router.RouteForTransfer(t.Context(), "", client, func(addr string) bool { return addr == source.addr })
		if username == "operator" {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, target.uuid, cn.uuid)
		expected = append(expected, tun)
	}
	require.ElementsMatch(t, expected, re.collectTunnels(hash))
}

func TestCollectTunnelsUnknownWorkStateMatchesRouting(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("unknown-work-state")
	tenantLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	}
	for _, tc := range []struct {
		name         string
		sourceLabels map[string]metadata.LabelList
		sourceState  metadata.WorkState
		withTarget   bool
		targetState  metadata.WorkState
		wantMove     bool
	}{
		{"unknown matching source", tenantLabels, metadata.WorkState_Unknown, true, metadata.WorkState_Working, false},
		{"unknown tenant target", nil, metadata.WorkState_Working, true, metadata.WorkState_Unknown, true},
		{"unknown shared fallback", nil, metadata.WorkState_Unknown, false, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hc := &mockHAKeeperClient{}
			mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
			defer mc.Close()
			rt.SetGlobalVariables(runtime.ClusterService, mc)
			source := prepareCN("source", hc, hash, labels, tc.sourceLabels)
			if tc.withTarget {
				prepareCN("target", hc, hash, labels, tenantLabels)
			}
			hc.Lock()
			hc.value.CNStores[0].WorkState = tc.sourceState
			if tc.withTarget {
				hc.value.CNStores[1].WorkState = tc.targetState
			}
			hc.Unlock()
			mc.ForceRefresh(true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tunnel := newTunnel(ctx, rt.Logger(), nil)
			re := &rebalancer{mc: mc, connManager: newConnManager()}
			re.connManager.connect(source, tunnel)
			got := re.collectTunnels(hash)
			if tc.wantMove {
				require.Len(t, got, 1)
				require.True(t, got[0] == tunnel)
			} else {
				require.Empty(t, got)
			}
		})
	}
}

func TestCollectTunnelsMixedRouteOrigins(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("mixed-route-origins")
	source := prepareCN("source", hc, hash, labels, nil)
	prepareCN("target", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	re := &rebalancer{mc: mc, connManager: newConnManager()}
	builtin := newTunnel(ctx, rt.Logger(), nil)
	pluginTunnel := newTunnel(ctx, rt.Logger(), nil)
	re.connManager.connect(source, builtin)
	pluginSource := *source
	pluginSource.pluginSelected = true
	re.connManager.connect(&pluginSource, pluginTunnel)
	got := re.collectTunnels(hash)
	require.Len(t, got, 1)
	require.True(t, got[0] == builtin)
}

func TestCollectTunnelsPluginSessionsDoNotMaskBuiltinImbalance(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, 3*time.Second)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("plugin-balance")
	tenantLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	}
	a := prepareCN("a", hc, hash, labels, tenantLabels)
	prepareCN("b", hc, hash, labels, tenantLabels)
	shared := prepareCN("shared", hc, hash, labels, nil)
	shared.pluginSelected = true
	mc.ForceRefresh(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	re := &rebalancer{mc: mc, connManager: newConnManager(), tolerance: 0.3}
	builtin := make(map[*tunnel]bool)
	for range 10 {
		tun := newTunnel(ctx, rt.Logger(), nil)
		builtin[tun] = true
		re.connManager.connect(a, tun)
		re.connManager.connect(shared, newTunnel(ctx, rt.Logger(), nil))
	}
	got := re.collectTunnels(hash)
	require.Len(t, got, 3)
	for _, tun := range got {
		require.True(t, builtin[tun], "plugin-selected tunnel was rebalanced")
	}
	for tun := range builtin {
		if tun != got[0] && tun != got[1] {
			tun.deferMigration(moerr.GetOkExpectedNotSafeToStartTransfer(), time.Now())
		}
	}
	require.ElementsMatch(t, got[:2], re.collectTunnels(hash))
}

func TestCollectTunnelsPluginSourceNeedsFreshSnapshot(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("plugin-freshness")
	prepareCN("target", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	// HAKeeper knows the just-admitted source, but the published snapshot does not.
	source := prepareCN("source", hc, hash, labels, nil)
	source.pluginSelected = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tun := newTunnel(ctx, rt.Logger(), nil)
	manager := newConnManager()
	manager.connect(source, tun)
	for _, tc := range []struct {
		name string
		mc   clusterservice.MOCluster
	}{
		{"no authoritative refresh", noRefreshCluster{mc}},
		{"refresh failed", failedRefreshCluster{mc}},
		{"refresh succeeds", mc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := &rebalancer{mc: tc.mc, connManager: manager}
			require.Empty(t, re.collectTunnels(hash))
		})
	}
	// After a successful refresh confirms actual removal, evacuation is safe.
	hc.Lock()
	hc.value.CNStores = hc.value.CNStores[:1]
	hc.Unlock()
	mc.ForceRefresh(true)
	re := &rebalancer{mc: mc, connManager: manager}
	require.Equal(t, []*tunnel{tun}, re.collectTunnels(hash))
}

func TestCollectTunnelsPluginOnlyTarget(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", map[string]string{"k": "wanted"})
	hash := LabelHash("plugin-only-target")
	source := prepareCN("source", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
		"k":            {Labels: []string{"wanted"}},
	})
	source.pluginSelected = true
	pluginLabels := map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
		"k":            {Labels: []string{"plugin"}},
	}
	target := prepareCN("target", hc, hash, labels, pluginLabels)
	hc.Lock()
	hc.value.CNStores = hc.value.CNStores[1:]
	hc.Unlock()
	mc.ForceRefresh(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := newConnManager()
	var recommended *metadata.CNService
	pr := newPluginRouter("", &mockRouter{}, &mockPlugin{mockRecommendCNFn: func(_ context.Context, ci clientInfo) (*pluginpb.Recommendation, error) {
		if recommended == nil || ci.username == "blocked" {
			return &pluginpb.Recommendation{Action: pluginpb.Reject}, nil
		}
		return &pluginpb.Recommendation{Action: pluginpb.Select, CN: recommended}, nil
	}})
	tun := newTunnel(ctx, rt.Logger(), nil)
	tun.mu.Lock()
	tun.cc = &clientConn{router: pr, clientInfo: clientInfo{labelInfo: labels, hash: hash, username: "allowed"}}
	tun.mu.Unlock()
	manager.connect(source, tun)
	re := &rebalancer{mc: mc, connManager: manager}
	require.Empty(t, re.collectTunnels(hash), "plugin rejected the only available target")
	recommended = &metadata.CNService{ServiceID: "source", SQLAddress: source.addr}
	require.Empty(t, re.collectTunnels(hash), "plugin still recommends the old source")
	recommended = &metadata.CNService{ServiceID: target.uuid, SQLAddress: target.addr}
	require.Equal(t, []*tunnel{tun}, re.collectTunnels(hash))
	blocked := newTunnel(ctx, rt.Logger(), nil)
	blocked.mu.Lock()
	blocked.cc = &clientConn{router: pr, clientInfo: clientInfo{labelInfo: labels, hash: hash, username: "blocked"}}
	blocked.mu.Unlock()
	manager.connect(source, blocked)
	require.Equal(t, []*tunnel{tun}, re.collectTunnels(hash), "plugin must inspect each client's username")

	// Waits in the event handler must not stall the whole pass.
	func() {
		tun.mu.Lock()
		defer tun.mu.Unlock()
		result := make(chan []*tunnel, 1)
		go func() { result <- re.collectTunnels(hash) }()
		select {
		case got := <-result:
			require.Empty(t, got)
		case <-time.After(3 * time.Second):
			t.Fatal("collector waited for a busy tunnel")
		}
	}()

	// Test admission as well as selection for a registration removed while
	// the collector is waiting on the plugin.
	queue := make(chan transferRequest, 1)
	re.tunnelDeliver = newTunnelDeliver(queue, rt.Logger(), manager)
	tun.mu.started = true
	tun.mu.sc = &mockServerConn{cn: source}
	blocked.mu.started = true
	blocked.mu.sc = &mockServerConn{cn: source}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	pr.plugin = &mockPlugin{mockRecommendCNFn: func(ctx context.Context, _ clientInfo) (*pluginpb.Recommendation, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return &pluginpb.Recommendation{Action: pluginpb.Select, CN: recommended}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		re.doRebalanceContext(ctx)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("plugin probe did not start")
	}
	disconnected := make(chan struct{})
	go func() {
		manager.disconnect(source, tun)
		manager.disconnect(source, blocked)
		close(disconnected)
	}()
	select {
	case <-disconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("plugin probe held the connection-manager lock")
	}
	close(release)
	select {
	case <-done:
		require.Empty(t, queue, "a removed registration was queued")
	case <-time.After(3 * time.Second):
		t.Fatal("plugin probe did not finish")
	}

	// An initially bypassed session can have a plugin-only destination after
	// its serving CN is relabeled. The plugin owns its RPC timeout.
	source.pluginSelected = false
	hc.updateCN(source.uuid, source.addr, pluginLabels)
	mc.ForceRefresh(true)
	manager.connect(source, tun)
	probeCtx, cancelProbe := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelProbe()
	deadline, _ := probeCtx.Deadline()
	pr.plugin = &mockPlugin{mockRecommendCNFn: func(ctx context.Context, _ clientInfo) (*pluginpb.Recommendation, error) {
		got, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, deadline, got)
		return &pluginpb.Recommendation{Action: pluginpb.Select, CN: recommended}, nil
	}}
	pass := re.startRebalancePass()
	candidates := re.collectRebalanceRequests(probeCtx, hash, pass)
	require.Len(t, candidates, 1)
	require.Same(t, tun, candidates[0].tunnel)
}

func TestRebalanceSharesFailedRefreshAcrossLabels(t *testing.T) {
	rt := runtime.DefaultRuntime()
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	view := &countingRefreshCluster{MOCluster: mc}
	re := &rebalancer{mc: view, connManager: newConnManager()}
	for _, hash := range []LabelHash{"a", "b"} {
		re.connManager.connect(&CNServer{uuid: "missing", hash: hash, pluginSelected: true},
			newTunnel(t.Context(), rt.Logger(), nil))
	}
	re.doRebalanceContext(t.Context())
	require.Equal(t, 1, view.calls)
}

func TestCollectTunnelsFreshnessAppliesOnlyToObservedRegistrations(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("refresh-registration")
	prepareCN("target", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	old := &CNServer{uuid: "old", hash: hash, reqLabel: labels, pluginSelected: true}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := newConnManager()
	oldTunnel := newTunnel(ctx, rt.Logger(), nil)
	manager.connect(old, oldTunnel)
	gate := gatedRefreshCluster{MOCluster: mc, entered: make(chan struct{}), release: make(chan struct{})}
	re := &rebalancer{mc: gate, connManager: manager}
	result := make(chan []*tunnel, 1)
	go func() { result <- re.collectTunnels(hash) }()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not finish")
	}
	// This source is admitted after the refresh and remains absent from the
	// published snapshot. It must not borrow the old source's removal evidence.
	newSource := prepareCN("new", hc, hash, labels, nil)
	newSource.pluginSelected = true
	newTunnel := newTunnel(ctx, rt.Logger(), nil)
	manager.connect(newSource, newTunnel)
	close(gate.release)
	select {
	case got := <-result:
		require.Equal(t, []*tunnel{oldTunnel}, got)
	case <-time.After(3 * time.Second):
		t.Fatal("collection did not finish")
	}
}

func TestCollectTunnelsRefreshHonorsCancellation(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	mc := clusterservice.NewMOCluster("", hc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	labels := newLabelInfo("t1", nil)
	hash := LabelHash("refresh-cancel")
	prepareCN("target", hc, hash, labels, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	mc.ForceRefresh(true)
	manager := newConnManager()
	manager.connect(&CNServer{uuid: "missing", hash: hash, reqLabel: labels, pluginSelected: true},
		newTunnel(context.Background(), rt.Logger(), nil))
	gate := blockingRefreshCluster{MOCluster: mc, entered: make(chan struct{})}
	re := &rebalancer{mc: gate, connManager: manager}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan []transferRequest, 1)
	go func() {
		pass := re.startRebalancePass()
		result <- re.collectRebalanceRequests(ctx, hash, pass)
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not start")
	}
	cancel()
	select {
	case got := <-result:
		require.Empty(t, got)
	case <-time.After(3 * time.Second):
		t.Fatal("collection ignored cancellation")
	}
}

func TestDoRebalance(t *testing.T) {
	defer leaktest.AfterTest(t)()

	var err error
	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	frontend.InitServerLevelVars("")
	frontend.SetSessionAlloc("", frontend.NewSessionAllocator(newTestPu()))
	temp := os.TempDir()
	// Construct backend CN servers.
	addr1 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr1))
	cn11 := testMakeCNServer("cn11", addr1, 0, "",
		newLabelInfo("t1", map[string]string{
			"k1": "v1",
			"k2": "v2",
		}),
	)
	frontend.InitServerLevelVars(cn11.uuid)
	frontend.SetSessionAlloc(cn11.uuid, frontend.NewSessionAllocator(newTestPu()))
	li := labelInfo{
		Tenant: "t1",
		Labels: map[string]string{
			"k1": "v1",
			"k2": "v2",
		},
	}
	cn11.hash, err = li.getHash()
	require.NoError(t, err)
	tp.hc.updateCN("cn11", cn11.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
		"k1":           {Labels: []string{"v1"}},
		"k2":           {Labels: []string{"v2"}},
	})
	stopFn11 := startTestCNServer(t, tp.ctx, addr1, nil)
	defer func() {
		require.NoError(t, stopFn11())
	}()

	addr2 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr2))
	cn12 := testMakeCNServer("cn12", addr2, 0, "",
		newLabelInfo("t1", map[string]string{
			"k1": "v1",
			"k2": "v2",
		}),
	)
	frontend.InitServerLevelVars(cn12.uuid)
	frontend.SetSessionAlloc(cn12.uuid, frontend.NewSessionAllocator(newTestPu()))
	cn12.hash, err = li.getHash()
	require.NoError(t, err)
	tp.hc.updateCN("cn12", cn12.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
		"k1":           {Labels: []string{"v1"}},
		"k2":           {Labels: []string{"v2"}},
	})
	stopFn12 := startTestCNServer(t, tp.ctx, addr2, nil)
	defer func() {
		require.NoError(t, stopFn12())
	}()
	tp.mc.ForceRefresh(true)

	ctx, cancel := context.WithTimeout(tp.ctx, 10*time.Second)
	defer cancel()

	ci := clientInfo{
		labelInfo: li,
		username:  "test",
		originIP:  net.ParseIP("127.0.0.1"),
	}
	// There 2 servers cn11 and cn12. 4 connections are all on cn11, and the
	// toleration is 0.3, so there will be 3 connections on cn11 and 1 connection
	// on cn12 at last.
	cleanup := testStartNClients(t, tp, ci, cn11, 4)
	defer cleanup()

	waitForCounts := func(source, target int) {
		t.Helper()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				t.Fatalf("rebalance did not reach %d/%d connections", source, target)
			case <-tick.C:
				manager := tp.re.connManager
				manager.Lock()
				tunnels := manager.conns[cn11.hash].cnTunnels
				matched := tunnels["cn11"].count() == source && tunnels["cn12"].count() == target
				manager.Unlock()
				if matched {
					return
				}
			}
		}
	}
	waitForCounts(3, 1)

	// The same live sessions must leave cn11 once it no longer serves t1,
	// even though the remaining target can absorb every session on its own.
	tp.hc.updateCN("cn11", cn11.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"other"}},
		"k1":           {Labels: []string{"v1"}},
		"k2":           {Labels: []string{"v2"}},
	})
	tp.mc.ForceRefresh(true)
	waitForCounts(0, 4)
}

func prepareCN(uid string, hc *mockHAKeeperClient, ha LabelHash, reLabels labelInfo, cnLabels map[string]metadata.LabelList) *CNServer {
	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	_ = os.RemoveAll(addr)
	cn := testMakeCNServer(uid, addr, 0, ha, reLabels)
	hc.updateCN(uid, cn.addr, cnLabels)
	return cn
}
