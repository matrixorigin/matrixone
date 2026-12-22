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
	"math"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plugin"
	"github.com/stretchr/testify/require"
)

func TestResourceHeartbeat(t *testing.T) {
	for _, bad := range []float64{-1, 11, math.NaN(), math.Inf(1)} {
		require.Equal(t, unknownPressure, nextPressure(10, bad, sustainedPressure))
	}
	require.Equal(t, unknownPressure, nextPressure(0, 0, sustainedPressure))
	require.Equal(t, mediumPressure, nextPressure(100, 15, highPressure))
	require.Equal(t, sustainedPressure, nextPressure(100, 15, sustainedPressure))
	require.Equal(t, lowPressure, nextPressure(100, 20, sustainedPressure))
	now := time.Now()
	cn := pb.CNStore{UUID: "a", UpTime: 10, Resource: pb.Resource{CPUTotal: 10, CPUAvailable: 1, MemTotal: 100, MemAvailable: 0}}
	var s resourceSnapshot
	for i := 1; i <= 3; i++ {
		cn.Tick = uint64(i)
		s = s.refresh([]pb.CNStore{cn}, now)
		require.Equal(t, i == 3, s.sample("a", now).hot())
	}
	require.Equal(t, sustainedPressure, s["a"].memory)
	later := now.Add(resourceTTL)
	s = s.refresh([]pb.CNStore{cn}, later)
	require.False(t, s.sample("a", later).hot())
	cn.Tick++
	n := s.refresh([]pb.CNStore{cn}, later)
	require.Equal(t, highPressure, n["a"].cpu)
	cn.Resource.MemAvailable = 101
	cn.Tick++
	n = n.refresh([]pb.CNStore{cn}, later)
	require.Equal(t, unknownPressure, n["a"].memory)
	require.Equal(t, sustainedPressure, n["a"].cpu)
	require.Empty(t, n.refresh(nil, later))
	cn.Tick--
	require.False(t, n.refresh([]pb.CNStore{cn}, later)["a"].hot())
	cn.Tick += 2
	cn.UpTime++
	require.False(t, n.refresh([]pb.CNStore{cn}, later)["a"].hot())
	cn.State = pb.TimeoutState
	require.Empty(t, n.refresh([]pb.CNStore{cn}, later))
}

func TestResourceReservations(t *testing.T) {
	now := time.Now()
	cold := resourceSample{advanced: now, cpu: lowPressure, memory: lowPressure}
	for _, hot := range []resourceSample{{advanced: now, cpu: sustainedPressure, memory: lowPressure}, {advanced: now, cpu: lowPressure, memory: sustainedPressure}} {
		s := resourceSnapshot{"a": hot, "b": cold}
		m := newConnManager()
		m.pending = make(map[string]int)
		pick := func(h LabelHash) *CNServer {
			return m.selectWithResources(h, []*CNServer{{uuid: "a", hash: h}, {uuid: "b", hash: h}}, s)
		}
		require.Equal(t, "b", pick("first").uuid)
		require.Equal(t, "b", pick("second").uuid)
		require.Equal(t, "a", pick("third").uuid)
		require.Equal(t, "a", pick("first").uuid)
		var wg sync.WaitGroup
		for i := range 100 {
			wg.Go(func() { pick(LabelHash(fmt.Sprint(i))) })
		}
		wg.Wait()
		require.LessOrEqual(t, m.pending["b"]-m.pending["a"], 2)
		require.GreaterOrEqual(t, m.pending["b"], m.pending["a"])
		for _, other := range []resourceSample{hot, {}, {advanced: now.Add(-resourceTTL), cpu: lowPressure, memory: lowPressure}} {
			m = newConnManager()
			s["b"] = other
			require.Equal(t, "a", pick("fresh").uuid)
		}
	}
}

func TestResourceRouting(t *testing.T) {
	previous := runtime.ServiceRuntime("")
	defer runtime.SetupServiceBasedRuntime("", previous)
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	hc := &mockHAKeeperClient{}
	for _, id := range []string{"a", "b"} {
		hc.updateCN(id, id+":6001", map[string]metadata.LabelList{tenantLabelKey: {Labels: []string{"tenant"}}})
	}
	rc := &resourceClient{ProxyHAKeeperClient: hc}
	mc := clusterservice.NewMOCluster("", rc, time.Hour)
	defer mc.Close()
	rt.SetGlobalVariables(runtime.ClusterService, mc)
	m := newConnManager()
	re := &rebalancer{connManager: m, resources: rc, queue: make(chan transferRequest, 4), interval: time.Second, tolerance: .3}
	withLoadBalancing(rc, nil)(re)
	re.tunnelDeliver = newTunnelDeliver(re.queue, rt.Logger(), m)
	r := newRouter(mc, re, newMockSQLWorker(), true).(*router)
	c := clientInfo{labelInfo: labelInfo{Tenant: "tenant"}}
	update := func(hot string) {
		hc.Lock()
		for i := range hc.value.CNStores {
			cn := &hc.value.CNStores[i]
			cn.Tick++
			cn.Resource = pb.Resource{CPUTotal: 10, CPUAvailable: 9, MemTotal: 100, MemAvailable: 75}
			if cn.UUID == hot {
				cn.Resource.CPUAvailable = 0
			}
		}
		hc.Unlock()
		mc.ForceRefresh(true)
	}
	for range 3 {
		update("a")
	}
	cn, err := r.Route(t.Context(), "", c, nil)
	require.NoError(t, err)
	require.Equal(t, "b", cn.uuid)
	m.cancelSelection(cn)
	id := "a\x00b"
	plan := &loadMove{pool: id, source: "a", target: "b", until: time.Now().Add(time.Minute)}
	ctx := context.WithValue(t.Context(), moveKey{}, plan)
	for range 2 {
		update("b")
	}
	_, err = r.RouteForTransfer(ctx, "", c, transferSource{cn: &CNServer{uuid: "a", addr: "a:6001"}, typ: transferByRebalance}, nil)
	require.Error(t, err)
	require.Empty(t, m.pending)
	p := newPoolLoad([]string{"a", "b"})
	for _, h := range []LabelHash{"1", "2"} {
		tu := &tunnel{}
		tu.mu.started = true
		cn := &CNServer{uuid: "a", hash: h}
		tu.mu.sc = &mockServerConn{cn: cn}
		m.connect(cn, tu)
		p.add(loadSession{t: tu, hash: h, source: "a", sequence: m.rebalanceCutoff()}, 2)
	}
	re.balancePool(id, p, poolHistory{}, 2)
	require.Empty(t, re.queue)
	update("")
	re.balancePool(id, p, poolHistory{}, 2)
	require.Len(t, re.queue, 1)
	cn, err = r.RouteForTransfer(ctx, "", c, transferSource{cn: &CNServer{uuid: "a", addr: "a:6001"}, typ: transferByRebalance}, nil)
	require.NoError(t, err)
	require.Equal(t, "b", cn.uuid)
	m.cancelSelection(cn)
	require.Empty(t, m.pending)
	pr := newPluginRouter("", r, &mockPlugin{mockRecommendCNFn: func(context.Context, clientInfo) (*plugin.Recommendation, error) {
		return &plugin.Recommendation{Action: plugin.Select, CN: &metadata.CNService{ServiceID: "b", SQLAddress: "b:6001"}}, nil
	}})
	_, err = pr.RouteForTransfer(ctx, "", c, transferSource{cn: &CNServer{uuid: "a", addr: "a:6001"}, typ: transferByRebalance}, nil)
	require.Error(t, err)
	r.health = &cnHealthChecker{breakers: map[string]*cnBreaker{"b": {openUntil: time.Now().Add(time.Minute)}}}
	_, err = r.RouteForTransfer(ctx, "", c, transferSource{cn: &CNServer{uuid: "a", addr: "a:6001"}, typ: transferByRebalance}, nil)
	require.Error(t, err)
	r.health = nil
	plan.pool = "changed"
	_, err = r.RouteForTransfer(ctx, "", c, transferSource{cn: &CNServer{uuid: "a", addr: "a:6001"}, typ: transferByRebalance}, nil)
	require.Error(t, err)
	require.Empty(t, m.pending)
}

type resourceTestClient struct {
	mockHAKeeperClient
	get func() (pb.ClusterDetails, error)
}

func (c *resourceTestClient) GetClusterDetails(context.Context) (pb.ClusterDetails, error) {
	return c.get()
}

func TestResourceRefreshRace(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	hc := &resourceTestClient{}
	rc := &resourceClient{ProxyHAKeeperClient: hc}
	var once sync.Mutex
	stale := true
	hc.get = func() (pb.ClusterDetails, error) {
		once.Lock()
		first := stale
		stale = false
		once.Unlock()
		tick := uint64(10)
		if first {
			close(entered)
			<-release
			tick = 1
		}
		return pb.ClusterDetails{CNStores: []pb.CNStore{{UUID: "a", Tick: tick}}}, nil
	}
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = rc.GetClusterDetails(t.Context()) })
	<-entered
	for range 20 {
		wg.Go(func() { _, _ = rc.GetClusterDetails(t.Context()); _ = rc.snapshot()["a"] })
	}
	_, err := rc.GetClusterDetails(t.Context())
	require.NoError(t, err)
	close(release)
	wg.Wait()
	require.Equal(t, uint64(10), rc.snapshot()["a"].tick)
	hc.get = func() (pb.ClusterDetails, error) { return pb.ClusterDetails{}, errors.New("unavailable") }
	_, err = rc.GetClusterDetails(t.Context())
	require.Error(t, err)
	require.Equal(t, uint64(10), rc.snapshot()["a"].tick)
}
