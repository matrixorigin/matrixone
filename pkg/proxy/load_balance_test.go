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
	"github.com/matrixorigin/matrixone/pkg/frontend"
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
	withLoadBalancing(nil, nil)(r)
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

func TestLoadAwareLowRateRecovery(t *testing.T) {
	const threshold = 10
	for _, source := range []string{"a", "b"} {
		for _, requests := range []uint64{0, 1, 2, 3, threshold - 1, threshold} {
			t.Run(fmt.Sprintf("source=%s/requests=%d", source, requests), func(t *testing.T) {
				m := newConnManager()
				q := make(chan transferRequest, 32)
				r := &rebalancer{connManager: m, interval: 10 * time.Second, tolerance: .3}
				r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
				withLoadBalancing(nil, nil)(r)
				ids := []string{"a", "b"}
				id := poolKey(ids)
				// All labels are within their individual limits after the other
				// CN returns. Only the aggregate connection count is skewed.
				for i := range 32 {
					cn := &CNServer{uuid: source, hash: LabelHash(fmt.Sprint(i))}
					tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
					tu.mu.started = true
					tu.mu.sc = &mockServerConn{cn: cn}
					tu.completed.Store(requests)
					m.connect(cn, tu)
				}
				p := newPoolLoad(ids)
				for _, s := range m.loadSessions(m.rebalanceCutoff()) {
					p.add(s, threshold)
				}
				history := r.balancePool(id, p, poolHistory{}, threshold)
				if requests == threshold {
					require.Equal(t, 32, p.active[source])
					require.NotEmpty(t, history, "active moves require confirmation")
					require.Empty(t, q)
					return
				}
				require.Zero(t, p.active[source])
				require.Empty(t, history)
				require.Len(t, q, 8)
				cancelMove := func(req transferRequest) {
					t.Helper()
					require.False(t, req.move.active)
					require.Equal(t, source, req.move.source)
					require.Contains(t, ids, req.move.target)
					require.NotEqual(t, source, req.move.target)
					require.True(t, req.tunnel.validMove(req.move))
					ctx := context.WithValue(t.Context(), moveKey{}, req.move)
					require.NoError(t, req.tunnel.transfer(ctx, req.typ))
					require.False(t, req.tunnel.mu.inTransfer)
					require.False(t, req.tunnel.hasTransferIntent())
				}
				// Cancel one move immediately and keep the others queued
				// across a sample that clears the intervening completions.
				for _, s := range p.sessions {
					s.t.completed.Add(1)
				}
				cancelMove(<-q)
				next := m.loadSessions(m.rebalanceCutoff())
				require.Len(t, next, len(p.sessions))
				for _, s := range next {
					require.Equal(t, uint64(1), s.requests)
					require.Zero(t, s.t.completed.Load())
				}
				for len(q) > 0 {
					cancelMove(<-q)
				}
			})
		}
	}
}

func TestLoadAwareHotSessions(t *testing.T) {
	m := newConnManager()
	q := make(chan transferRequest, 1)
	r := &rebalancer{connManager: m, interval: time.Second, queue: q, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil, nil)(r)
	ids := []string{"b", "a"}
	id := poolKey(ids)
	p := newPoolLoad(ids)
	for _, node := range ids {
		for i := range 4 {
			cn := &CNServer{uuid: node, hash: "g"}
			tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
			tu.mu.started = true
			tu.mu.sc = &mockServerConn{cn: cn}
			m.connect(cn, tu)
			if i == 0 || node == "a" && i < 3 {
				tu.completed.Store(10)
			}
		}
	}
	for _, s := range m.loadSessions(m.rebalanceCutoff()) {
		p.add(s, 2)
	}
	h := r.balancePool(id, p, poolHistory{}, 2)
	require.Equal(t, "a", h.hot)
	h = r.balancePool(id, p, h, 2)
	r.balancePool(id, p, h, 2)
	moved := 0
	for _, s := range p.sessions {
		if plan := s.t.claimActiveMove(); plan != nil {
			require.Equal(t, "a", plan.source)
			require.Equal(t, "b", plan.target)
			require.True(t, s.t.validMove(plan))
			moved++
		}
	}
	require.Equal(t, 1, moved)
}

func TestLoadAwareExpansionUsesColdCNWithCapacity(t *testing.T) {
	for _, tc := range []struct {
		name, full, empty string
	}{
		{name: "full-sorts-first", full: "b", empty: "c"},
		{name: "empty-sorts-first", full: "c", empty: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const hot = "a"
			const minRequests = 2
			m := newConnManager()
			q := make(chan transferRequest, 1)
			r := &rebalancer{connManager: m, interval: time.Minute, queue: q, tolerance: .3}
			r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
			withLoadBalancing(nil, nil)(r)

			// An expansion from two to three CNs puts the per-group limit
			// at four. Both old CNs are at the limit, so the count pass
			// has no excess to migrate.
			ids := []string{hot, tc.full, tc.empty}
			id := poolKey(ids)
			p := newPoolLoad(ids)
			for _, node := range []string{hot, tc.full} {
				for i := range 4 {
					cn := &CNServer{uuid: node, hash: "g"}
					tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
					tu.mu.started = true
					tu.mu.sc = &mockServerConn{cn: cn}
					m.connect(cn, tu)
					if node == hot && i < 2 {
						tu.completed.Store(minRequests)
					}
				}
			}
			for _, s := range m.loadSessions(m.rebalanceCutoff()) {
				p.add(s, minRequests)
			}

			history := r.balancePool(id, p, poolHistory{}, minRequests)
			for _, s := range p.sessions {
				require.Nil(t, s.t.activeMove.Load(), "first pass only records the skew")
			}
			history = r.balancePool(id, p, history, minRequests)
			require.False(t, history.cooldown.IsZero())
			require.Equal(t, history, r.balancePool(id, p, history, minRequests))

			moves := 0
			for _, s := range p.sessions {
				if plan := s.t.activeMove.Load(); plan != nil {
					require.Equal(t, tc.empty, plan.target)
					require.Equal(t, hot, plan.source)
					require.GreaterOrEqual(t, s.requests, uint64(minRequests))
					require.True(t, s.t.validMove(plan))
					moves++
				}
			}
			require.Equal(t, 1, moves)
			require.Empty(t, q)
		})
	}
}

func TestLoadAwareMovesSkipCNWithOpenBreaker(t *testing.T) {
	for _, tc := range []struct {
		name, blocked, healthy string
		hotActive, peerActive  int
		noImprovement          bool
	}{
		{name: "active/blocked-first", blocked: "b", healthy: "c", hotActive: 2},
		{name: "active/healthy-first", blocked: "c", healthy: "b", hotActive: 2},
		{name: "active/blocked-minimum", blocked: "b", healthy: "c", hotActive: 3, peerActive: 1},
		{name: "active/no-improvement", blocked: "b", healthy: "c", hotActive: 2, peerActive: 1, noImprovement: true},
		{name: "idle/blocked-first", blocked: "b", healthy: "c"},
		{name: "idle/healthy-first", blocked: "c", healthy: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const hot = "a"
			const minRequests = 2
			clock := newFakeClock()
			health := newTestBreaker(clock)
			health.fail(tc.blocked)
			m := newConnManager()
			q := make(chan transferRequest, 1)
			r := &rebalancer{connManager: m, interval: time.Minute, queue: q, tolerance: .3}
			r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
			withLoadBalancing(nil, health)(r)
			router := newRouter(nil, r, m, true, withCNHealthChecker(health)).(*router)

			peerTotal := 2
			if tc.noImprovement {
				peerTotal = 3
			}
			ids, p := registeredLoadPool(t, r, map[string]int{hot: 4, tc.blocked: peerTotal, tc.healthy: peerTotal},
				map[string]int{hot: tc.hotActive, tc.healthy: tc.peerActive}, minRequests)
			id := poolKey(ids)

			var plan *loadMove
			history := r.balancePool(id, p, poolHistory{}, minRequests)
			if tc.noImprovement {
				require.Equal(t, poolHistory{}, history)
				require.Empty(t, q)
				for _, s := range p.sessions {
					require.Nil(t, s.t.activeMove.Load())
				}
				return
			}
			if tc.hotActive > 0 {
				require.Equal(t, tc.healthy, history.cold)
				// An elapsed breaker cooldown still needs a login probe.
				clock.advance(health.baseCooldown)
				history = r.balancePool(id, p, history, minRequests)
				require.False(t, history.cooldown.IsZero())
				for _, s := range p.sessions {
					if move := s.t.activeMove.Load(); move != nil {
						require.Nil(t, plan)
						plan = move
					}
				}
				require.Empty(t, q)
			} else {
				require.Len(t, q, 1)
				plan = (<-q).move
				clock.advance(health.baseCooldown)
			}
			require.NotNil(t, plan)
			require.Equal(t, tc.healthy, plan.target)

			// Migration planning leaves the recovery slot available for login.
			require.False(t, health.canRouteWithoutProbe(tc.blocked))
			probes, busy := health.pick([]*CNServer{{uuid: tc.blocked, addr: tc.blocked + "-addr"}})
			require.False(t, busy)
			require.Len(t, probes, 1)
			health.reportSuccess(probes[0])
			require.True(t, health.canRouteWithoutProbe(tc.blocked))

			// If the selected target trips after planning, the router must
			// still refuse the move.
			candidates := []*CNServer{{uuid: tc.healthy}}
			dest, err := router.routeMove(plan, clientInfo{}, candidates, ids, nil)
			require.NoError(t, err)
			require.NotNil(t, dest)
			m.cancelSelection(dest)
			health.fail(tc.healthy)
			dest, err = router.routeMove(plan, clientInfo{}, candidates, ids, nil)
			require.Error(t, err)
			require.Nil(t, dest)
		})
	}
}

func TestLoadAwareIdleMovesSkipPressuredCN(t *testing.T) {
	for _, tc := range []struct {
		name, pressured, cool string
	}{
		{name: "pressured-first", pressured: "b", cool: "c"},
		{name: "cool-first", pressured: "c", cool: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const source = "a"
			const minRequests = 2
			now := time.Now()
			cool := resourceSample{advanced: now, cpu: lowPressure, memory: lowPressure}
			pressured := resourceSample{advanced: now, cpu: sustainedPressure, memory: lowPressure}
			snapshot := resourceSnapshot{source: cool, tc.pressured: pressured, tc.cool: cool}
			resources := &resourceClient{}
			resources.latest.Store(&snapshot)

			m := newConnManager()
			q := make(chan transferRequest, 1)
			r := &rebalancer{connManager: m, interval: time.Minute, queue: q, tolerance: .3}
			r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
			withLoadBalancing(resources, nil)(r)
			ids, p := registeredLoadPool(t, r, map[string]int{source: 4, tc.pressured: 2, tc.cool: 2}, nil, minRequests)

			r.balancePool(poolKey(ids), p, poolHistory{}, minRequests)
			require.Len(t, q, 1)
			plan := (<-q).move
			require.NotNil(t, plan)
			require.False(t, plan.active)
			require.Equal(t, source, plan.source)
			require.Equal(t, tc.cool, plan.target)
		})
	}
}

func registeredLoadPool(t *testing.T, r *rebalancer, totals, active map[string]int, minRequests uint64) ([]string, *poolLoad) {
	t.Helper()
	ids := make([]string, 0, len(totals))
	for node, total := range totals {
		ids = append(ids, node)
		for i := range total {
			cn := &CNServer{uuid: node, hash: "g"}
			tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
			tu.mu.started = true
			tu.mu.sc = &mockServerConn{cn: cn}
			r.connManager.connect(cn, tu)
			if i < active[node] {
				tu.completed.Store(minRequests)
			}
		}
	}
	p := newPoolLoad(ids)
	for _, s := range r.connManager.loadSessions(r.connManager.rebalanceCutoff()) {
		p.add(s, minRequests)
	}
	return ids, p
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

func TestLoadAwareRotation(t *testing.T) {
	m := newConnManager()
	m.pending = make(map[string]int)
	for _, id := range []string{"a", "b", "c", "a"} {
		cn := m.selectOne("g", []*CNServer{{uuid: "c", hash: "g"}, {uuid: "a", hash: "g"}, {uuid: "b", hash: "g"}})
		require.Equal(t, id, cn.uuid)
		m.cancelSelection(cn)
	}
}

func TestLoadAwareWaitsForTerminalResponse(t *testing.T) {
	tu := &tunnel{rebalancer: &rebalancer{load: &loadBalancer{}}, rebalancePolicy: RebalancePolicyActive}
	plan := &loadMove{active: true, until: time.Now().Add(time.Minute)}
	tu.activeMove.Store(plan)
	tu.trackClientRequest(makeStmtCommandPacket(frontend.COM_STMT_FETCH, 41, 2, 0, 0, 0))
	for _, row := range [][]byte{makeBinaryBigIntRow(528384), makeBinaryBigIntRow(1)} {
		tu.trackServerResponse(row)
		require.False(t, tu.activeMoveReady())
		require.Nil(t, tu.claimActiveMove())
		require.Same(t, plan, tu.activeMove.Load())
		require.Zero(t, tu.completed.Load())
	}
	tu.trackServerResponse(makeLegacyEOFPacket(frontend.SERVER_STATUS_LAST_ROW_SENT))
	require.True(t, tu.activeMoveReady())
	require.Equal(t, uint64(1), tu.completed.Load())
	require.Same(t, plan, tu.claimActiveMove())
	require.Nil(t, tu.claimActiveMove())
}
