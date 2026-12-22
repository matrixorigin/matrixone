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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/stretchr/testify/require"
)

func TestLoadAwareReservations(t *testing.T) {
	m := newConnManager()
	cns := []*CNServer{{uuid: "a"}, {uuid: "b"}}
	require.Equal(t, "a", m.selectOne("first", cns).uuid)
	require.Equal(t, "a", m.selectOne("second", cns).uuid)
	m = newConnManager()
	m.pending = make(map[string]int)
	const n = 100
	var wg sync.WaitGroup
	got := make([]*CNServer, n)
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hash := LabelHash(fmt.Sprint(i))
			got[i] = m.selectOne(hash, []*CNServer{{uuid: "a", hash: hash}, {uuid: "b", hash: hash}})
		}()
	}
	wg.Wait()
	require.Equal(t, map[string]int{"a": 50, "b": 50}, m.pending)
	for _, cn := range got {
		if cn.uuid == "b" {
			m.cancelSelection(cn)
			continue
		}
		m.connect(cn, &tunnel{ctx: context.Background()})
	}
	require.Empty(t, m.pending)
	require.Equal(t, "b", m.selectOne("fresh", cns).uuid)
	// A second connection for this group must still prefer a.
	require.Equal(t, "a", m.selectOne("fresh", cns).uuid)
}

func TestLoadAwareRegistration(t *testing.T) {
	m := newConnManager()
	q := make(chan transferRequest, 1)
	r := &rebalancer{connManager: m, interval: time.Second, queue: q, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	source := &CNServer{uuid: "a", hash: "g"}
	tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
	tu.mu.sc = &mockServerConn{cn: source}
	tu.mu.started = true
	m.connect(source, tu)
	cutoff := m.rebalanceCutoff()
	require.Empty(t, m.loadSessions(cutoff-1))
	sessions := m.loadSessions(cutoff)
	require.Len(t, sessions, 1)
	now := time.Now()
	require.True(t, r.scheduleMove(sessions[0], "pool", "b", now, true))
	plan := tu.activeMove.Load()
	require.NotNil(t, plan)
	require.True(t, tu.validMove(plan))
	m.disconnect(source, tu)
	m.connect(source, tu)
	require.False(t, tu.validMove(plan))
	require.False(t, r.scheduleMove(sessions[0], "pool", "b", now, true))
	require.True(t, r.tunnelDeliver.deliver(transferRequest{source: "a", tunnel: tu, typ: transferByScaling}))
	require.Nil(t, tu.activeMove.Load())
	require.Equal(t, transferByScaling, (<-q).typ)
	tu.mu.inTransfer = false
	tu.nextMove = time.Time{}
	fresh := m.loadSessions(m.rebalanceCutoff())[0]
	q <- transferRequest{}
	require.False(t, r.scheduleMove(fresh, "pool", "b", now, false))
	require.False(t, tu.mu.inTransfer)
	<-q
	require.True(t, r.scheduleMove(fresh, "pool", "b", now, false))
	request := <-q
	request.move.until = now.Add(-time.Minute)
	require.NoError(t, tu.transfer(context.WithValue(t.Context(), moveKey{}, request.move), request.typ))
	require.False(t, tu.mu.inTransfer)
	require.False(t, tu.hasTransferIntent())
	tu.activeMove.Store(request.move)
	require.Nil(t, tu.claimActiveMove())
	require.Nil(t, tu.activeMove.Load())
}

func TestLoadAwareHotSessions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		full  string
		empty string
	}{
		{name: "two CNs", full: "b"},
		{name: "expansion with full CN first", full: "b", empty: "c"},
		{name: "expansion with empty CN first", full: "c", empty: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testLoadAwareHotSessions(t, tc.full, tc.empty)
		})
	}
}

func testLoadAwareHotSessions(t *testing.T, full, empty string) {
	m := newConnManager()
	q := make(chan transferRequest, 1)
	r := &rebalancer{connManager: m, interval: time.Second, queue: q, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	ids := []string{full, "a"}
	active := map[string]int{"a": 3, full: 1}
	target := full
	if empty != "" {
		ids = append(ids, empty)
		active["a"], active[full] = 2, 0
		target = empty
	}
	id := poolKey(ids)
	p := newPoolLoad(ids)
	for _, node := range []string{"a", full} {
		for i := range 4 {
			cn := &CNServer{uuid: node, hash: "g"}
			tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
			tu.mu.started = true
			tu.mu.sc = &mockServerConn{cn: cn}
			m.connect(cn, tu)
			if i < active[node] {
				tu.completed.Store(10)
			}
		}
	}
	for _, s := range m.loadSessions(m.rebalanceCutoff()) {
		p.add(s, 2)
	}
	h := r.balancePool(id, p, poolHistory{}, 2)
	require.Equal(t, "a", h.hot)
	require.Equal(t, target, h.cold)
	h = r.balancePool(id, p, h, 2)
	r.balancePool(id, p, h, 2)
	moved := 0
	for _, s := range p.sessions {
		if plan := s.t.claimActiveMove(); plan != nil {
			require.Equal(t, "a", plan.source)
			require.Equal(t, target, plan.target)
			require.True(t, s.t.validMove(plan))
			moved++
		}
	}
	require.Equal(t, 1, moved)
}

func TestLoadAwareNoBorrowedReservation(t *testing.T) {
	m := newConnManager()
	m.pending = make(map[string]int)
	cn := m.selectOne("g", []*CNServer{{uuid: "a", hash: "g"}})
	other := &CNServer{uuid: "a", hash: "g", pluginSelected: true}
	m.cancelSelection(other)
	m.connect(other, &tunnel{ctx: t.Context()})
	require.Equal(t, 1, m.pending["a"])
	require.Empty(t, m.loadSessions(m.rebalanceCutoff()))
	m.cancelSelection(cn)
	m.cancelSelection(cn)
	require.Empty(t, m.pending)
}

func TestLoadAwareDestinationHealth(t *testing.T) {
	for _, tc := range []struct {
		name      string
		unhealthy string
		healthy   string
	}{
		{name: "unhealthy CN first", unhealthy: "b", healthy: "c"},
		{name: "healthy CN first", unhealthy: "c", healthy: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("active", func(t *testing.T) {
				testLoadAwareDestinationHealth(t, tc.unhealthy, tc.healthy, true)
			})
			t.Run("idle", func(t *testing.T) {
				testLoadAwareDestinationHealth(t, tc.unhealthy, tc.healthy, false)
			})
		})
	}
}

func testLoadAwareDestinationHealth(t *testing.T, unhealthy, healthy string, active bool) {
	m := newConnManager()
	q := make(chan transferRequest, 1)
	r := &rebalancer{connManager: m, interval: time.Minute, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	rt := newRouter(nil, r, m, true, withCNHealthCheckFailThreshold(1),
		withCNHealthCheckCooldown(time.Minute, time.Minute)).(*router)
	rt.health.fail(unhealthy)

	ids := []string{"a", unhealthy, healthy}
	id := poolKey(ids)
	p := newPoolLoad(ids)
	for _, hash := range []LabelHash{"g1", "g2"} {
		cn := &CNServer{uuid: "a", hash: hash}
		tu := &tunnel{ctx: t.Context(), cc: &clientConn{}, rebalancePolicy: RebalancePolicyActive}
		tu.mu.started = true
		tu.mu.sc = &mockServerConn{cn: cn}
		m.connect(cn, tu)
		if active {
			tu.completed.Store(2)
		}
	}
	for _, s := range m.loadSessions(m.rebalanceCutoff()) {
		p.add(s, 2)
	}

	history := r.balancePool(id, p, poolHistory{}, 2)
	if active {
		require.Equal(t, healthy, history.cold)
		r.balancePool(id, p, history, 2)
		var targets []string
		for _, s := range p.sessions {
			if plan := s.t.activeMove.Load(); plan != nil {
				targets = append(targets, plan.target)
			}
		}
		require.Equal(t, []string{healthy}, targets)
	} else {
		require.Len(t, q, 1)
		require.Equal(t, healthy, (<-q).move.target)
	}
}
