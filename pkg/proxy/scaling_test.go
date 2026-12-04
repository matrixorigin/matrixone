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
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestDoScalingIn(t *testing.T) {
	defer leaktest.AfterTest(t)()

	var err error
	tp := newTestProxyHandler(t)
	defer tp.closeFn()

	temp := os.TempDir()
	// Construct backend CN servers.
	addr1 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr1))
	tenantName := "t1"
	cn11 := testMakeCNServer("cn11", addr1, 0, "",
		newLabelInfo(Tenant(tenantName), map[string]string{}),
	)
	li := labelInfo{
		Tenant: Tenant(tenantName),
	}
	cn11.hash, err = li.getHash()
	require.NoError(t, err)
	tp.hc.updateCN("cn11", cn11.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{tenantName}},
	})
	stopFn11 := startTestCNServer(t, tp.ctx, addr1, nil)
	defer func() {
		require.NoError(t, stopFn11())
	}()

	addr2 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr2))
	cn12 := testMakeCNServer("cn12", addr2, 0, "",
		newLabelInfo(Tenant(tenantName), map[string]string{}),
	)
	cn12.hash, err = li.getHash()
	require.NoError(t, err)
	tp.hc.updateCN("cn12", cn12.addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{tenantName}},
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
	cleanup1 := testStartNClients(t, tp, ci, cn11, 2)
	defer cleanup1()

	cleanup2 := testStartNClients(t, tp, ci, cn12, 2)
	defer cleanup2()

	err = tp.hc.updateCNWorkState(ctx, logpb.CNWorkState{
		UUID:  cn11.uuid,
		State: metadata.WorkState_Draining,
	})
	require.NoError(t, err)
	tp.mc.ForceRefresh(true)

	tick := time.NewTicker(time.Millisecond * 200)
	for {
		select {
		case <-ctx.Done():
			require.Fail(t, "scaling in failed")
		case <-tick.C:
			tunnels1 := tp.re.connManager.getTunnelsByCNID(cn11.uuid)
			tunnels2 := tp.re.connManager.getTunnelsByCNID(cn12.uuid)
			tp.re.connManager.Lock()
			if len(tunnels1) == 0 && len(tunnels2) == 4 {
				tp.re.connManager.Unlock()
				return
			}
			tp.re.connManager.Unlock()
		}
	}
}

func TestScalingRetainsUnqueuedDrain(t *testing.T) {
	for _, reason := range []string{"busy", "full"} {
		t.Run(reason, func(t *testing.T) {
			logger := runtime.DefaultRuntime().Logger()
			hc := &mockHAKeeperClient{}
			hc.updateCN("draining", "draining-addr", nil)
			require.NoError(t, hc.updateCNWorkState(t.Context(), logpb.CNWorkState{
				UUID: "draining", State: metadata.WorkState_Draining,
			}))
			mc := clusterservice.NewMOCluster("", hc, time.Hour)
			defer mc.Close()
			mc.ForceRefresh(true)
			queue := make(chan transferRequest, 1)
			manager := newConnManager()
			s := newScaling(manager, newTunnelDeliver(queue, logger, manager), mc, logger, false)
			tun := newTunnel(t.Context(), logger, nil, withRebalancePolicy(RebalancePolicyPassive))
			defer func() { require.NoError(t, tun.Close()) }()
			tun.cc = &clientConn{}
			tun.mu.started = true
			source := &CNServer{uuid: "draining", pluginSelected: true}
			tun.mu.sc = &mockServerConn{cn: source}
			manager.connect(source, tun)
			if reason == "busy" {
				func() {
					tun.mu.Lock()
					defer tun.mu.Unlock()
					done := make(chan struct{})
					go func() {
						s.doScaling(t.Context())
						close(done)
					}()
					select {
					case <-done:
					case <-time.After(3 * time.Second):
						t.Fatal("scaling waited on a busy tunnel")
					}
				}()
			} else {
				queue <- transferRequest{}
				s.doScaling(t.Context())
				require.Equal(t, transferRequest{}, <-queue)
			}
			require.False(t, tun.mu.inTransfer)
			require.Empty(t, queue)
			hc.Lock()
			hc.value.CNStores = nil
			hc.Unlock()
			mc.ForceRefresh(true)
			s.doScaling(t.Context())
			require.Len(t, queue, 1, "retain the drain after discovery removes the source")
			require.Equal(t, transferRequest{tunnel: tun, source: source.uuid, typ: transferByScaling}, <-queue)

			manager.disconnect(source, tun)
			s.doScaling(t.Context())
			require.Empty(t, s.draining)
		})
	}
}
