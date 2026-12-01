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
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

func testRebalancer(
	t *testing.T, st *stopper.Stopper, logger *log.MOLogger, mc clusterservice.MOCluster,
) *rebalancer {
	opts := make([]rebalancerOption, 0, 2)
	opts = append(opts,
		withRebalancerInterval(200*time.Millisecond),
		withRebalancerTolerance(0.3),
	)
	re, err := newRebalancer("", st, logger, mc, opts...)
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
			re := &rebalancer{sid: "", mc: mc, connManager: newConnManager(), tolerance: 0}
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
			re := &rebalancer{sid: "", mc: mc, connManager: newConnManager()}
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
	re := &rebalancer{sid: "", mc: mc, connManager: newConnManager()}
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

	tick := time.NewTicker(time.Millisecond * 200)
	for {
		select {
		case <-ctx.Done():
			require.Fail(t, "rebalance failed")
		case <-tick.C:
			tunnels := tp.re.connManager.getCNTunnels(cn11.hash)
			tp.re.connManager.Lock()
			if tunnels["cn11"].count() == 3 && tunnels["cn12"].count() == 1 {
				tp.re.connManager.Unlock()
				return
			}
			tp.re.connManager.Unlock()
		}
	}
}

func TestRebalanceFallbackToNewlyLabeledCN(t *testing.T) {
	defer leaktest.AfterTest(t)()

	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	frontend.InitServerLevelVars("")
	frontend.SetSessionAlloc("", frontend.NewSessionAllocator(newTestPu()))

	li := newLabelInfo("t1", nil)
	hash, err := li.getHash()
	require.NoError(t, err)
	ci := clientInfo{
		labelInfo: li,
		username:  "test",
		originIP:  net.ParseIP("127.0.0.1"),
		hash:      hash,
	}

	temp := os.TempDir()
	addr1 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr1))
	cn1 := testMakeCNServer("cn1", addr1, 0, hash, li)
	frontend.InitServerLevelVars(cn1.uuid)
	frontend.SetSessionAlloc(cn1.uuid, frontend.NewSessionAllocator(newTestPu()))
	tp.hc.updateCN(cn1.uuid, cn1.addr, nil)
	stopCN1 := startTestCNServer(t, tp.ctx, addr1, nil)
	defer func() { require.NoError(t, stopCN1()) }()

	addr2 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr2))
	cn2 := testMakeCNServer("cn2", addr2, 0, hash, li)
	frontend.InitServerLevelVars(cn2.uuid)
	frontend.SetSessionAlloc(cn2.uuid, frontend.NewSessionAllocator(newTestPu()))
	tp.hc.updateCN(cn2.uuid, cn2.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"other"}},
	})
	stopCN2 := startTestCNServer(t, tp.ctx, addr2, nil)
	defer func() { require.NoError(t, stopCN2()) }()
	tp.mc.ForceRefresh(true)

	selected, err := tp.ru.Route(tp.ctx, "", ci, nil)
	require.NoError(t, err)
	require.Equal(t, cn1.uuid, selected.uuid)
	selected.salt = testSlat
	clientProxy, client := net.Pipe()
	defer func() { require.NoError(t, client.Close()) }()
	tu := newTunnel(tp.ctx, tp.logger, tp.counterSet)
	sc, _, err := tp.ru.Connect(selected, testPacket, tu)
	require.NoError(t, err)
	cc := newMockClientConn(clientProxy, "t1", ci, tp.ru, tu)
	require.NoError(t, tu.run(cc, sc))
	defer func() {
		_ = tu.Close()
		_ = sc.Close()
	}()

	tp.hc.updateCN(cn2.uuid, cn2.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
	tp.mc.ForceRefresh(true)
	fresh, err := tp.ru.Route(tp.ctx, "", ci, nil)
	require.NoError(t, err)
	require.Equal(t, cn2.uuid, fresh.uuid)

	tp.re.doRebalance()
	require.Eventually(t, func() bool {
		tp.re.connManager.Lock()
		defer tp.re.connManager.Unlock()
		tunnels := tp.re.connManager.conns[hash].cnTunnels
		return tunnels[cn1.uuid].count() == 0 &&
			tunnels[cn2.uuid].count() == 1 &&
			tp.counterSet.connMigrationRequested.Load() == 1 &&
			tp.counterSet.connMigrationSuccess.Load() == 1
	}, 10*time.Second, 20*time.Millisecond)

	require.NoError(t, client.SetDeadline(time.Now().Add(3*time.Second)))
	_, err = client.Write(makeSimplePacket("select 1"))
	require.NoError(t, err)
	response, err := readProxyTestPacket(client)
	require.NoError(t, err)
	require.True(t, isOKPacket(response))
	require.Equal(t, byte(1), response[3], "response must start a new MySQL packet sequence")
}

func prepareCN(uid string, hc *mockHAKeeperClient, ha LabelHash, reLabels labelInfo, cnLabels map[string]metadata.LabelList) *CNServer {
	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	_ = os.RemoveAll(addr)
	cn := testMakeCNServer(uid, addr, 0, ha, reLabels)
	hc.updateCN(uid, cn.addr, cnLabels)
	return cn
}
