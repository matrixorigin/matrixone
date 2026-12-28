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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
	withLoadBalancing(nil)(r)
	source := &CNServer{uuid: "a", hash: "g"}
	tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
	tu.mu.sc = &mockServerConn{cn: source}
	tu.mu.csp, tu.mu.scp = &pipe{}, &pipe{}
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

type moveTestClient struct {
	ClientConn
	err error
}

func (c moveTestClient) BuildConnWithServer(context.Context, string) (ServerConn, error) {
	return nil, c.err
}

func TestLoadAwareDestinationCancellation(t *testing.T) {
	r := &rebalancer{connManager: newConnManager()}
	tu := addLoadAwareTestSession(t, r, "a", "g", 1)
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	tu.mu.serverConn = &MySQLConn{Conn: a}
	session := r.connManager.loadSessions(r.connManager.rebalanceCutoff())[0]
	require.True(t, tu.loadMoveEligible(time.Now(), false))
	plan := &loadMove{source: "a", target: "b", hash: session.hash, sequence: session.sequence, sample: session.sample, until: time.Now().Add(time.Minute)}
	ctx := context.WithValue(t.Context(), moveKey{}, plan)
	// The pool changed after scheduling, before connecting to the target.
	_, err := (&router{}).routeMove(plan, clientInfo{}, nil, []string{"a"}, nil)
	require.ErrorIs(t, err, errMoveCanceled)
	for _, refusal := range []error{err, moerr.GetOkExpectedNotSafeToStartTransfer()} {
		tu.cc = moveTestClient{err: refusal}
		tu.mu.inTransfer = true
		require.True(t, isMigrationRefusal(tu.doReplaceConnection(ctx, false)))
		tu.finishTransfer(time.Now())
		require.False(t, tu.mu.inTransfer)
		require.Equal(t, refusal == errMoveCanceled, tu.loadMoveEligible(time.Now(), false))
	}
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
				withLoadBalancing(nil)(r)
				ids := []string{"a", "b"}
				id := poolKey(ids)
				// All labels are within their individual limits after the other
				// CN returns. Only the aggregate connection count is skewed.
				for i := range 32 {
					addLoadAwareTestSession(t, r, source, LabelHash(fmt.Sprint(i)), requests)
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
				for len(q) > 0 {
					req := <-q
					require.False(t, req.move.active)
					require.Equal(t, source, req.move.source)
					require.Contains(t, ids, req.move.target)
					require.NotEqual(t, source, req.move.target)
					require.True(t, req.tunnel.validMove(req.move))
					// A new completion after sampling cancels the queued move.
					req.tunnel.completed.Add(1)
					ctx := context.WithValue(t.Context(), moveKey{}, req.move)
					require.NoError(t, req.tunnel.transfer(ctx, req.typ))
					require.False(t, req.tunnel.mu.inTransfer)
					require.False(t, req.tunnel.hasTransferIntent())
				}
			})
		}
	}
}

func TestLoadAwareCountMoveAcrossSamples(t *testing.T) {
	m := newConnManager()
	q := make(chan transferRequest, 6)
	r := &rebalancer{connManager: m, interval: 10 * time.Second, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	ids := []string{"a", "b"}
	for i := range 6 {
		addLoadAwareTestSession(t, r, "a", LabelHash(fmt.Sprint(i)), 1)
	}
	sample := func() {
		p := newPoolLoad(ids)
		for _, s := range m.loadSessions(m.rebalanceCutoff()) {
			p.add(s, 10)
		}
		r.balancePool(poolKey(ids), p, poolHistory{}, 10)
	}
	sample()
	require.Len(t, q, 3)
	pending := make([]transferRequest, 0, 3)
	for range 3 {
		req := <-q
		req.tunnel.completed.Add(1)
		pending = append(pending, req)
	}
	sample()
	require.Len(t, q, 3)
	for i, req := range pending {
		require.False(t, req.tunnel.validMove(req.move))
		ctx := context.WithValue(t.Context(), moveKey{}, req.move)
		if i == 0 {
			require.NoError(t, req.tunnel.transfer(ctx, req.typ))
		} else {
			// Simulate a worker already past admission when the sample changed.
			require.True(t, isMigrationRefusal(req.tunnel.doReplaceConnection(ctx, false)))
			req.tunnel.finishTransfer(time.Now())
		}
		require.False(t, req.tunnel.migrationDeferred(time.Now()))
		require.True(t, req.tunnel.loadMoveEligible(req.move.cooldown, false))
		require.False(t, req.tunnel.mu.inTransfer)
		require.False(t, req.tunnel.hasTransferIntent())
	}
}

func TestLoadAwareHotSessions(t *testing.T) {
	for _, tc := range []struct {
		name       string
		total      []int
		active     []int
		target     string
		idleTarget string
	}{
		{name: "two CNs", total: []int{4, 4}, active: []int{3, 1}, target: "b"},
		{name: "expansion with full CN first", total: []int{4, 4, 0}, active: []int{2, 0, 0}, target: "c"},
		{name: "expansion with empty CN first", total: []int{4, 0, 4}, active: []int{2, 0, 0}, target: "b"},
		{name: "non-tied with full CN first", total: []int{4, 4, 1}, active: []int{3, 0, 1}, target: "c"},
		{name: "non-tied with spare CN first", total: []int{4, 1, 4}, active: []int{3, 1, 0}, target: "b"},
		{name: "prefer lower active count among feasible CNs", total: []int{3, 1, 1}, active: []int{3, 1, 0}, target: "c"},
		{name: "prefer first UUID among equally feasible CNs", total: []int{3, 1, 1}, active: []int{2, 0, 0}, target: "b"},
		{name: "gap too small", total: []int{4, 4}, active: []int{2, 1}},
		{name: "only idle move feasible", total: []int{4, 4, 1}, active: []int{2, 0, 1}, idleTarget: "c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testLoadAwareHotSessions(t, tc.total, tc.active, tc.target, tc.idleTarget)
		})
	}
}

func testLoadAwareHotSessions(t *testing.T, total, active []int, target, idleTarget string) {
	m := newConnManager()
	q := make(chan transferRequest, 1)
	r := &rebalancer{connManager: m, interval: time.Second, queue: q, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	ids := []string{"a", "b", "c"}[:len(total)]
	id := poolKey(ids)
	p := newPoolLoad(ids)
	for n, node := range ids {
		for i := range total[n] {
			requests := uint64(0)
			if i < active[n] {
				requests = 10
			}
			addLoadAwareTestSession(t, r, node, "g", requests)
		}
	}
	for _, s := range m.loadSessions(m.rebalanceCutoff()) {
		p.add(s, 2)
	}
	h := r.balancePool(id, p, poolHistory{}, 2)
	if idleTarget != "" {
		require.Empty(t, h)
		require.Len(t, q, 1)
		move := (<-q).move
		require.Equal(t, idleTarget, move.target)
		require.False(t, move.active)
		for _, s := range p.sessions {
			require.Nil(t, s.t.activeMove.Load())
		}
		return
	}
	if target != "" {
		require.Contains(t, h.destinations["a"], target)
	} else {
		require.Empty(t, h.destinations)
	}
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
	if target == "" {
		require.Zero(t, moved)
		require.Empty(t, q)
	} else {
		require.Equal(t, 1, moved)
		require.Empty(t, q)
	}
}

func addLoadAwareTestSession(t *testing.T, r *rebalancer, node string, hash LabelHash, requests uint64) *tunnel {
	cn := &CNServer{uuid: node, hash: hash}
	tu := &tunnel{cc: &clientConn{}, rebalancer: r, rebalancePolicy: RebalancePolicyActive, ctx: t.Context()}
	tu.logger = runtime.DefaultRuntime().Logger()
	tu.counterSet = newCounterSet()
	tu.mu.started = true
	tu.mu.sc = &mockServerConn{cn: cn}
	tu.mu.csp, tu.mu.scp = &pipe{}, &pipe{}
	tu.completed.Store(requests)
	r.connManager.connect(cn, tu)
	return tu
}

type loadAwareTestGroup struct {
	node     string
	hash     LabelHash
	count    int
	requests uint64
}

func TestLoadAwareTiedSources(t *testing.T) {
	for _, eligible := range []string{"a", "b"} {
		blocked := "a"
		if eligible == "a" {
			blocked = "b"
		}
		t.Run("active eligible "+eligible, func(t *testing.T) {
			// Both sources have two active sessions. Only eligible can move
			// to c: g1 is at its limit there, but g2 has room.
			testLoadAwareSources(t, true, eligible, "", nil, []loadAwareTestGroup{
				{blocked, "g1", 2, 10}, {blocked, "g2", 2, 0},
				{eligible, "g2", 2, 10}, {eligible, "g2", 2, 0},
				{"c", "g1", 2, 0}, {"c", "g2", 2, 0},
			})
		})
		t.Run("idle eligible "+eligible, func(t *testing.T) {
			// Both sources have two connections, but only one is out of cooldown.
			testLoadAwareSources(t, false, eligible, "", func(tu *tunnel, g loadAwareTestGroup) {
				if g.node == blocked {
					tu.nextMove = time.Now().Add(time.Minute)
				}
			}, []loadAwareTestGroup{
				{blocked, "g", 2, 1}, {eligible, "g", 2, 0},
			})
		})
	}
	t.Run("active source UUID tie", func(t *testing.T) {
		testLoadAwareSources(t, true, "a", "", nil, []loadAwareTestGroup{
			{"a", "g", 2, 10}, {"b", "g", 2, 10},
		})
	})
	t.Run("idle source UUID tie", func(t *testing.T) {
		testLoadAwareSources(t, false, "a", "", nil, []loadAwareTestGroup{
			{"a", "g", 2, 0}, {"b", "g", 2, 0},
		})
	})
	t.Run("no feasible active source", func(t *testing.T) {
		testLoadAwareSources(t, true, "", "", nil, []loadAwareTestGroup{
			{"a", "g1", 2, 10}, {"b", "g2", 2, 10},
			{"a", "g3", 2, 0}, {"b", "g3", 2, 0},
			{"c", "g1", 2, 0}, {"c", "g2", 2, 0},
		})
	})
	t.Run("all low-rate sessions in transactions", func(t *testing.T) {
		testLoadAwareSources(t, false, "", "", func(tu *tunnel, _ loadAwareTestGroup) {
			tu.mu.scp.mu.inTxn = true
		}, []loadAwareTestGroup{
			{"a", "g", 2, 1}, {"b", "g", 2, 1},
		})
	})
}

func TestLoadAwareRankedSources(t *testing.T) {
	for _, tc := range []struct {
		name   string
		active bool
		groups []loadAwareTestGroup
	}{
		{
			name: "active", active: true,
			// Active counts are 3/2/0 with total counts 5/4/5. The hottest
			// source cannot move to b (gap one) or c (g1 at capacity).
			groups: []loadAwareTestGroup{
				{"a", "g1", 3, 10}, {"a", "g2", 2, 0},
				{"b", "g2", 2, 10}, {"b", "g2", 2, 0},
				{"c", "g1", 3, 0}, {"c", "g2", 2, 0},
			},
		},
		{
			name: "idle",
			// Total counts are 3/2/0, but a is still in cooldown.
			groups: []loadAwareTestGroup{{"a", "g", 3, 1}, {"b", "g", 2, 0}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configure := func(tu *tunnel, g loadAwareTestGroup) {
				if !tc.active && g.node == "a" {
					tu.nextMove = time.Now().Add(time.Minute)
				}
			}
			t.Run("fallback to feasible source", func(t *testing.T) {
				testLoadAwareSources(t, tc.active, "b", "", configure, tc.groups)
			})
			t.Run("destination unavailable", func(t *testing.T) {
				testLoadAwareSources(t, tc.active, "", "c", configure, tc.groups)
			})
		})
	}
	t.Run("prefer busier active source", func(t *testing.T) {
		testLoadAwareSources(t, true, "b", "", nil, []loadAwareTestGroup{
			{"a", "g", 2, 10}, {"b", "g", 3, 10},
		})
	})
	t.Run("prefer busier idle source", func(t *testing.T) {
		testLoadAwareSources(t, false, "b", "", nil, []loadAwareTestGroup{
			{"a", "g", 2, 0}, {"b", "g", 3, 0},
		})
	})
}

// Keep totals at 3/2/0. In the count case only one session on a is
// outside cooldown, so its state determines whether a can be used.
func testLoadAwareSourceState(t *testing.T, active bool, source, unavailable string, setState func(*tunnel)) {
	t.Helper()
	groups := []loadAwareTestGroup{{"a", "g", 2, 0}, {"a", "g", 1, 1}, {"b", "g", 2, 0}}
	if active {
		groups = []loadAwareTestGroup{{"a", "g", 3, 10}, {"b", "g", 2, 10}}
	}
	testLoadAwareSources(t, active, source, unavailable, func(tu *tunnel, g loadAwareTestGroup) {
		if g.node != "a" {
			return
		}
		if g.requests == 0 {
			tu.nextMove = time.Now().Add(time.Minute)
			return
		}
		setState(tu)
	}, groups)
}

func TestLoadAwareDeferredSources(t *testing.T) {
	deferUntilActivity := func(tu *tunnel) {
		tu.deferMigration(moerr.GetOkExpectedNotSafeToStartTransfer(), time.Now())
	}
	deferForRetry := func(tu *tunnel) {
		tu.deferMigration(moerr.GetOkExpectedMigrationPolicyChanged(), time.Now())
	}
	pendDrain := func(tu *tunnel) {
		tu.transferIntent.Store(uint32(transferByScaling))
	}
	for _, tc := range []struct {
		name, source, unavailable string
		active                    bool
		setState                  func(*tunnel)
	}{
		{name: "idle deferred", source: "b", setState: deferUntilActivity},
		{name: "idle destination unavailable", unavailable: "c", setState: deferUntilActivity},
		{name: "idle activity restores eligibility", source: "a", setState: func(tu *tunnel) {
			deferUntilActivity(tu)
			tu.observeMigrationClientActivity(frontend.COM_QUERY)
		}},
		{name: "active deferred", active: true, source: "b", setState: deferForRetry},
		{name: "active deferral expired", active: true, source: "a", setState: func(tu *tunnel) {
			tu.deferMigration(moerr.GetOkExpectedMigrationPolicyChanged(), time.Now().Add(-migrationRetryInterval))
		}},
		{name: "idle pending drain", source: "b", setState: pendDrain},
		{name: "active pending drain", active: true, source: "b", setState: pendDrain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testLoadAwareSourceState(t, tc.active, tc.source, tc.unavailable, tc.setState)
		})
	}
}

func TestLoadAwareTransactionSources(t *testing.T) {
	m := newConnManager()
	q := make(chan transferRequest, 8)
	r := &rebalancer{connManager: m, interval: time.Minute, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	a := addLoadAwareTestSession(t, r, "a", "g", 0)
	for range 2 {
		addLoadAwareTestSession(t, r, "a", "g", 1).nextMove = time.Now().Add(time.Minute)
	}
	addLoadAwareTestSession(t, r, "b", "g", 0)
	addLoadAwareTestSession(t, r, "b", "g", 0)
	ids := []string{"a", "b", "c"}
	id := poolKey(ids)
	balance := func(source string) transferRequest {
		p := newPoolLoad(ids)
		for _, s := range m.loadSessions(m.rebalanceCutoff()) {
			p.add(s, 2)
		}
		require.Equal(t, map[string]int{"a": 3, "b": 2, "c": 0}, p.total)
		require.Empty(t, r.balancePool(id, p, poolHistory{}, 2))
		require.Len(t, q, 1)
		request := <-q
		require.Equal(t, source, request.source)
		require.Equal(t, "c", request.move.target)
		return request
	}

	// The transaction starts after planning. Only the worker can make the
	// final decision, and its refusal must not stall the next balancing pass.
	request := balance("a")
	require.Same(t, a, request.tunnel)
	selected := loadSession{t: a, hash: request.move.hash, source: request.source, sequence: request.sequence}
	a.mu.scp.mu.inTxn = true
	err := a.transfer(context.WithValue(t.Context(), moveKey{}, request.move), request.typ)
	require.Equal(t, moerr.GetOkExpectedNotSafeToStartTransfer(), err)
	require.False(t, a.mu.inTransfer)
	require.False(t, a.hasTransferIntent())

	request = balance("b")
	request.tunnel.finishTransferAttempt(noTransferIntent, false)
	// The original source is still ineligible after both cooldowns expire.
	request.tunnel.nextMove = time.Time{}
	a.nextMove = time.Time{}
	require.False(t, r.scheduleMove(selected, id, "c", time.Now(), false))
	require.Empty(t, q)
	request = balance("b")
	request.tunnel.finishTransferAttempt(noTransferIntent, false)
	a.mu.scp.mu.inTxn = false
	balance("a")
}

func TestLoadAwareUnavailableSources(t *testing.T) {
	for _, tc := range []struct {
		name, source, unavailable string
		active                    bool
		setState                  func(*tunnel)
	}{
		{name: "idle transaction", source: "b", setState: func(tu *tunnel) { tu.mu.scp.mu.inTxn = true }},
		{name: "idle transaction and unavailable destination", unavailable: "c", setState: func(tu *tunnel) { tu.mu.scp.mu.inTxn = true }},
		{name: "idle cooldown", source: "b", setState: func(tu *tunnel) { tu.nextMove = time.Now().Add(time.Minute) }},
		{name: "idle inflight request", source: "b", setState: func(tu *tunnel) { tu.requestBoundary.inFlight = true }},
		{name: "idle client packet outstanding", source: "b", setState: func(tu *tunnel) { tu.mu.csp.mu.lastCmdTime = time.Now() }},
		{name: "active transaction", active: true, source: "b", setState: func(tu *tunnel) { tu.mu.scp.mu.inTxn = true }},
		{name: "active inflight request", active: true, source: "a", setState: func(tu *tunnel) { tu.requestBoundary.inFlight = true }},
		{name: "active transaction inflight request", active: true, source: "b", setState: func(tu *tunnel) {
			tu.mu.scp.mu.inTxn = true
			tu.requestBoundary.inFlight = true
		}},
		{name: "active ambiguous request", active: true, source: "b", setState: func(tu *tunnel) { tu.requestBoundary.ambiguous = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testLoadAwareSourceState(t, tc.active, tc.source, tc.unavailable, tc.setState)
		})
	}
}

func TestLoadAwareBusySource(t *testing.T) {
	testLoadAwareSources(t, false, "b", "", func(tu *tunnel, g loadAwareTestGroup) {
		if g.node == "a" {
			tu.mu.scp.mu.Lock()
			t.Cleanup(tu.mu.scp.mu.Unlock)
		}
	}, []loadAwareTestGroup{{"a", "g", 3, 0}, {"b", "g", 2, 0}})
}

func TestLoadAwareAlternatingDestinations(t *testing.T) {
	for _, first := range []string{"b", "c"} {
		for _, down := range []bool{false, true} {
			t.Run(fmt.Sprintf("first=%s/down=%t", first, down), func(t *testing.T) {
				m := newConnManager()
				q := make(chan transferRequest, 8)
				r := &rebalancer{connManager: m, interval: 10 * time.Second, tolerance: .3}
				r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
				withLoadBalancing(nil)(r)
				rt := newRouter(nil, r, m, true, withCNHealthCheckFailThreshold(1), withCNHealthCheckCooldown(time.Minute, time.Minute)).(*router)
				ids := []string{"a", "b", "c", "d"}
				id := poolKey(ids)
				var history poolHistory
				sessions := make([]*tunnel, 0, 5)
				for _, node := range []string{"a", "a", "b", "c", "d"} {
					sessions = append(sessions, addLoadAwareTestSession(t, r, node, "g", 0))
				}
				for tick := range 2 {
					if down && tick == 1 {
						rt.health.fail("d")
					}
					for j, tu := range sessions {
						busy := j < 2 || (j == 2 || j == 3) && ((ids[j-1] != first) == (tick == 0))
						if busy {
							tu.completed.Store(20)
						}
					}
					p := newPoolLoad(ids)
					for _, s := range m.loadSessions(m.rebalanceCutoff()) {
						p.add(s, 10)
					}
					history = r.balancePool(id, p, history, 10)
					var moves []string
					for _, tu := range sessions {
						if plan := tu.activeMove.Load(); plan != nil {
							require.True(t, tu.validMove(plan))
							moves = append(moves, plan.source+">"+plan.target)
						}
					}
					require.Empty(t, q)
					if tick == 0 || down {
						require.Empty(t, moves)
						continue
					}
					require.Equal(t, []string{"a>d"}, moves)
					require.False(t, history.cooldown.IsZero())
				}
			})
		}
	}
}

func TestLoadAwareActiveConfirmation(t *testing.T) {
	type observation struct {
		aInTxn, bInTxn, dInTxn bool
		destinationDown        bool
		transientSkew          bool
		observed               []string
		scheduled              string
	}
	for _, tc := range []struct {
		name         string
		secondHeavy  bool
		observations []observation
	}{
		{
			name:        "two heavier sources alternate starting with a",
			secondHeavy: true,
			observations: []observation{
				{dInTxn: true, observed: []string{"a", "b"}},
				{aInTxn: true, scheduled: "b"},
			},
		},
		{
			name:        "two heavier sources alternate starting with d",
			secondHeavy: true,
			observations: []observation{
				{aInTxn: true, observed: []string{"b", "d"}},
				{dInTxn: true, scheduled: "b"},
			},
		},
		{
			name: "continuously eligible source confirms when heavier source recovers",
			observations: []observation{
				{aInTxn: true, observed: []string{"b"}},
				{scheduled: "b"},
			},
		},
		{
			name: "ineligible previous source replaced before confirmation",
			observations: []observation{
				{bInTxn: true, observed: []string{"a"}},
				{aInTxn: true, observed: []string{"b"}},
				{scheduled: "b"},
			},
		},
		{
			name: "destination becomes unavailable before confirmation",
			observations: []observation{
				{aInTxn: true, observed: []string{"b"}},
				{destinationDown: true},
			},
		},
		{
			name: "transient skew must be observed again",
			observations: []observation{
				{aInTxn: true, observed: []string{"b"}},
				{transientSkew: true},
				{aInTxn: true, observed: []string{"b"}},
				{scheduled: "b"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newConnManager()
			q := make(chan transferRequest, 8)
			r := &rebalancer{connManager: m, interval: 10 * time.Second, tolerance: .3}
			r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
			withLoadBalancing(nil)(r)
			rt := newRouter(nil, r, m, true, withCNHealthCheckFailThreshold(1),
				withCNHealthCheckCooldown(time.Minute, time.Minute)).(*router)
			ids := []string{"a", "b", "c"}
			if tc.secondHeavy {
				ids = append(ids, "d")
			}
			id := poolKey(ids)
			tunnels := []*tunnel{
				addLoadAwareTestSession(t, r, "a", "g", 0),
				addLoadAwareTestSession(t, r, "a", "g", 0),
				addLoadAwareTestSession(t, r, "a", "g", 0),
				addLoadAwareTestSession(t, r, "b", "g", 0),
				addLoadAwareTestSession(t, r, "b", "g", 0),
			}
			if tc.secondHeavy {
				for range 3 {
					tunnels = append(tunnels, addLoadAwareTestSession(t, r, "d", "g", 0))
				}
			}
			var history poolHistory
			for i, obs := range tc.observations {
				if obs.destinationDown {
					rt.health.fail("c")
				}
				for j, tu := range tunnels {
					tu.mu.scp.mu.inTxn = j < 3 && obs.aInTxn ||
						j >= 3 && j < 5 && obs.bInTxn || j >= 5 && obs.dInTxn
					requests := uint64(20)
					if obs.transientSkew && j != 0 && j != 3 {
						requests = 1
						// Isolate active confirmation from independent count moves.
						tu.mu.scp.mu.inTxn = true
					}
					tu.completed.Store(requests)
				}
				p := newPoolLoad(ids)
				for _, s := range m.loadSessions(m.rebalanceCutoff()) {
					p.add(s, 10)
				}
				history = r.balancePool(id, p, history, 10)
				var scheduled []string
				for _, tu := range tunnels {
					if plan := tu.activeMove.Load(); plan != nil {
						scheduled = append(scheduled, plan.source)
						require.Equal(t, "c", plan.target, "observation %d", i+1)
						require.True(t, tu.validMove(plan))
					}
				}
				require.Empty(t, q, "observation %d", i+1)
				if obs.scheduled != "" {
					require.Equal(t, []string{obs.scheduled}, scheduled, "observation %d", i+1)
					require.False(t, history.cooldown.IsZero())
					require.Empty(t, history.destinations)
					require.Equal(t, history, r.balancePool(id, p, history, 10))
					continue
				}
				require.Empty(t, scheduled, "observation %d", i+1)
				wantHistory := poolHistory{}
				if len(obs.observed) != 0 {
					wantHistory.destinations = make(map[string]moveTargets, len(obs.observed))
					for _, source := range obs.observed {
						wantHistory.destinations[source] = moveTargets{"c": {}}
					}
				}
				require.Equal(t, wantHistory, history, "observation %d", i+1)
			}
		})
	}
}

func testLoadAwareSources(t *testing.T, active bool, source, unavailable string, configure func(*tunnel, loadAwareTestGroup), groups []loadAwareTestGroup) {
	m := newConnManager()
	q := make(chan transferRequest, 8)
	r := &rebalancer{connManager: m, interval: time.Minute, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	if unavailable != "" {
		rt := newRouter(nil, r, m, true, withCNHealthCheckFailThreshold(1),
			withCNHealthCheckCooldown(time.Minute, time.Minute)).(*router)
		rt.health.fail(unavailable)
	}
	ids := []string{"a", "b", "c"}
	id := poolKey(ids)
	p := newPoolLoad(ids)
	expectedSessions := 0
	expectedTotal := map[string]int{"a": 0, "b": 0, "c": 0}
	expectedActive := map[string]int{"a": 0, "b": 0, "c": 0}
	for _, g := range groups {
		expectedSessions += g.count
		expectedTotal[g.node] += g.count
		if g.requests >= 2 {
			expectedActive[g.node] += g.count
		}
		for range g.count {
			tu := addLoadAwareTestSession(t, r, g.node, g.hash, g.requests)
			if configure != nil {
				configure(tu, g)
			}
		}
	}
	for _, s := range m.loadSessions(m.rebalanceCutoff()) {
		p.add(s, 2)
	}
	require.Len(t, p.sessions, expectedSessions, "deferred or pending sessions still contribute to load")
	require.Equal(t, expectedTotal, p.total)
	require.Equal(t, expectedActive, p.active)
	history := r.balancePool(id, p, poolHistory{}, 2)
	for _, s := range p.sessions {
		require.Nil(t, s.t.activeMove.Load(), "active moves require two observations")
	}
	if active && source != "" {
		require.Contains(t, history.destinations[source], "c")
		require.Empty(t, q)
		history = r.balancePool(id, p, history, 2)
		require.False(t, history.cooldown.IsZero())
		require.Equal(t, history, r.balancePool(id, p, history, 2))
		moved := 0
		for _, s := range p.sessions {
			if plan := s.t.claimActiveMove(); plan != nil {
				require.Equal(t, source, plan.source)
				require.Equal(t, "c", plan.target)
				require.True(t, s.t.validMove(plan))
				moved++
			}
		}
		require.Equal(t, 1, moved)
		require.Empty(t, q)
		return
	}
	require.Empty(t, history)
	if source == "" {
		require.Empty(t, q)
		return
	}
	require.Len(t, q, 1)
	move := (<-q).move
	require.Equal(t, source, move.source)
	require.Equal(t, "c", move.target)
	require.False(t, move.active)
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
				testLoadAwareDestination(t, tc.unhealthy, tc.healthy, true, false)
			})
			t.Run("idle", func(t *testing.T) {
				testLoadAwareDestination(t, tc.unhealthy, tc.healthy, false, false)
			})
		})
	}
}

func TestLoadAwareDestinationPressure(t *testing.T) {
	for _, tc := range []struct {
		name              string
		blocked, eligible string
	}{
		{name: "high pressure CN first", blocked: "b", eligible: "c"},
		{name: "low pressure CN first", blocked: "c", eligible: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("active", func(t *testing.T) {
				testLoadAwareDestination(t, tc.blocked, tc.eligible, true, true)
			})
			t.Run("idle", func(t *testing.T) {
				testLoadAwareDestination(t, tc.blocked, tc.eligible, false, true)
			})
		})
	}
}

func testLoadAwareDestination(t *testing.T, blocked, eligible string, active, usePressure bool) {
	m := newConnManager()
	q := make(chan transferRequest, 1)
	r := &rebalancer{connManager: m, interval: time.Minute, tolerance: .3}
	r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
	withLoadBalancing(nil)(r)
	rt := newRouter(nil, r, m, true, withCNHealthCheckFailThreshold(1),
		withCNHealthCheckCooldown(time.Minute, time.Minute)).(*router)
	if usePressure {
		now := time.Now()
		snapshot := resourceSnapshot{
			"a":      {advanced: now, cpu: lowPressure, memory: lowPressure},
			blocked:  {advanced: now, cpu: sustainedPressure, memory: lowPressure},
			eligible: {advanced: now, cpu: lowPressure, memory: lowPressure},
		}
		r.resources = &resourceClient{}
		r.resources.latest.Store(&snapshot)
	} else {
		rt.health.fail(blocked)
	}

	ids := []string{"a", blocked, eligible}
	id := poolKey(ids)
	p := newPoolLoad(ids)
	for _, hash := range []LabelHash{"g1", "g2"} {
		requests := uint64(0)
		if active {
			requests = 2
		}
		addLoadAwareTestSession(t, r, "a", hash, requests)
	}
	for _, s := range m.loadSessions(m.rebalanceCutoff()) {
		p.add(s, 2)
	}

	history := r.balancePool(id, p, poolHistory{}, 2)
	if active {
		require.Equal(t, map[string]moveTargets{"a": {eligible: {}}}, history.destinations)
		r.balancePool(id, p, history, 2)
		var targets []string
		for _, s := range p.sessions {
			if plan := s.t.activeMove.Load(); plan != nil {
				targets = append(targets, plan.target)
			}
		}
		require.Equal(t, []string{eligible}, targets)
	} else {
		require.Len(t, q, 1)
		require.Equal(t, eligible, (<-q).move.target)
	}
}

func TestLoadAwareIdleDestinationFairness(t *testing.T) {
	for _, tc := range []struct {
		blocked, eligible string
	}{
		{blocked: "b", eligible: "c"},
		{blocked: "c", eligible: "b"},
	} {
		t.Run("eligible "+tc.eligible, func(t *testing.T) {
			m := newConnManager()
			q := make(chan transferRequest, 1)
			r := &rebalancer{connManager: m, interval: time.Minute, tolerance: .3}
			r.tunnelDeliver = newTunnelDeliver(q, runtime.DefaultRuntime().Logger(), m)
			withLoadBalancing(nil)(r)
			// Only the g2 session on a is outside cooldown. Its group is already balanced
			// between a and blocked, but can move to eligible.
			for range 2 {
				addLoadAwareTestSession(t, r, "a", "g1", 1).nextMove = time.Now().Add(time.Minute)
			}
			addLoadAwareTestSession(t, r, "a", "g2", 0)
			addLoadAwareTestSession(t, r, tc.blocked, "g2", 0)
			addLoadAwareTestSession(t, r, tc.eligible, "g1", 0)
			ids := []string{"a", tc.blocked, tc.eligible}
			id := poolKey(ids)
			p := newPoolLoad(ids)
			for _, s := range m.loadSessions(m.rebalanceCutoff()) {
				p.add(s, 2)
			}
			r.balancePool(id, p, poolHistory{}, 2)
			require.Len(t, q, 1)
			move := (<-q).move
			require.Equal(t, tc.eligible, move.target)
			require.Equal(t, LabelHash("g2"), move.hash)
		})
	}
}
