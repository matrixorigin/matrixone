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
	"math"
	"sort"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/route"
)

// loadBalancer is owned by the periodic rebalancer. History is replaced on
// each tick, so departed pools cannot accumulate.
type loadBalancer struct {
	history map[string]poolHistory
	health  *cnHealthChecker
}

type poolHistory struct {
	hot, cold string
	cooldown  time.Time
}

func withLoadBalancing(resources *resourceClient, health *cnHealthChecker) rebalancerOption {
	return func(r *rebalancer) {
		r.load = &loadBalancer{health: health}
		r.resources = resources
		r.connManager.pending = make(map[string]int)
	}
}

type moveKey struct{}
type loadMove struct {
	hash                 LabelHash
	sequence, sample     uint64
	active               bool
	cooldown             time.Time
	pool, source, target string
	until                time.Time
}

func plannedMove(ctx context.Context) *loadMove {
	if ctx == nil {
		return nil
	}
	plan, _ := ctx.Value(moveKey{}).(*loadMove)
	return plan
}

// Candidate order may change between cluster refreshes.
func poolKey(ids []string) string {
	sort.Strings(ids)
	return strings.Join(ids, "\x00")
}

// Pool membership is computed before excluding the previous backend.
func (r *router) routeMove(plan *loadMove, c clientInfo, cns []*CNServer, ids []string, filter func(string) bool) (*CNServer, error) {
	if !time.Now().After(plan.until) && poolKey(ids) == plan.pool && !r.rebalancer.avoidMove(plan.source, plan.target) && r.health.canRouteWithoutProbe(plan.target) {
		for _, cn := range cns {
			if cn.uuid == plan.target && (filter == nil || !filter(cn.addr)) {
				cn.hash = c.hash
				return r.rebalancer.connManager.selectOne(c.hash, []*CNServer{cn}), nil
			}
		}
	}
	return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
}

type loadSession struct {
	t                          *tunnel
	hash                       LabelHash
	label                      labelInfo
	username, source           string
	sequence, sample, requests uint64
}

// Use the same registration boundary as the ordinary per-label pass.
// Never take a tunnel lock or resolve routes under the manager lock.
func (m *connManager) loadSessions(cutoff uint64) []loadSession {
	m.Lock()
	defer m.Unlock()
	sessions := make([]loadSession, 0, len(m.connIDServers))
	for h, ci := range m.conns {
		for source, set := range ci.cnTunnels {
			for t, reg := range set {
				if reg.sequence == 0 || reg.sequence > cutoff || reg.origin != routeOriginBuiltin || t.connCacheEnabled || t.rebalancePolicy != RebalancePolicyActive {
					continue
				}
				// Invalidate queued count moves before clearing the evidence
				// of completions since their sample.
				sample := t.loadSample.Add(1)
				sessions = append(sessions, loadSession{t, h, ci.label, reg.username, source, reg.sequence, sample, t.completed.Swap(0)})
			}
		}
	}
	return sessions
}

type poolLoad struct {
	total, active map[string]int
	groups        map[LabelHash]map[string]int
	sessions      []loadSession
}

func newPoolLoad(ids []string) *poolLoad {
	p := &poolLoad{total: make(map[string]int), active: make(map[string]int), groups: make(map[LabelHash]map[string]int)}
	for _, id := range ids {
		p.total[id] = 0
		p.active[id] = 0
	}
	return p
}

func (p *poolLoad) add(s loadSession, minRequests uint64) {
	if _, ok := p.total[s.source]; !ok {
		return
	}
	p.total[s.source]++
	if s.requests >= minRequests {
		p.active[s.source]++
	}
	h := s.hash
	if p.groups[h] == nil {
		p.groups[h] = make(map[string]int)
	}
	p.groups[h][s.source]++
	p.sessions = append(p.sessions, s)
}

func (r *rebalancer) balancePools(ctx context.Context, pass *rebalancePass) {
	pools := make(map[string]*poolLoad)
	type routeKey struct {
		hash LabelHash
		user string
	}
	resolved := make(map[routeKey]*poolLoad)
	// Exclude occasional probes and idle monitoring from sustained load.
	minRequests := uint64(max(2, math.Ceil(r.interval.Seconds())))
	for _, s := range r.connManager.loadSessions(pass.cutoff) {
		if ctx.Err() != nil {
			return
		}
		key := routeKey{s.hash, s.username}
		p, ok := resolved[key]
		if !ok {
			var ids []string
			visit := func(cn *metadata.CNService) { ids = append(ids, cn.ServiceID) }
			selector := pass.matcher.Bind(s.label.genSelector(clusterservice.EQ_Globbing))
			var err error
			if s.label.isSuperTenant() {
				err = route.RouteForSuperTenantCandidates(ctx, pass.candidates, selector, s.username, nil, visit)
			} else {
				err = route.RouteForCommonTenantCandidates(ctx, pass.candidates, selector, nil, visit)
			}
			if err != nil {
				return
			}
			if len(ids) > 1 {
				id := poolKey(ids)
				p = pools[id]
				if p == nil {
					p = newPoolLoad(ids)
					pools[id] = p
				}
			}
			resolved[key] = p
		}
		if p != nil {
			p.add(s, minRequests)
		}
	}
	next := make(map[string]poolHistory, len(pools))
	for id, p := range pools {
		next[id] = r.balancePool(id, p, r.load.history[id], minRequests)
	}
	r.load.history = next
}

func extremes(counts map[string]int) (hot, cold string) {
	for id, n := range counts {
		if hot == "" || n > counts[hot] || n == counts[hot] && id < hot {
			hot = id
		}
		if cold == "" || n < counts[cold] || n == counts[cold] && id < cold {
			cold = id
		}
	}
	return
}

func (r *rebalancer) balancePool(id string, p *poolLoad, prev poolHistory, minRequests uint64) poolHistory {
	now := time.Now()
	if now.Before(prev.cooldown) {
		return prev
	}
	// Do not compete with ordinary per-label corrections.
	limits := make(map[LabelHash]int, len(p.groups))
	for h, g := range p.groups {
		total, peak := 0, 0
		for _, n := range g {
			total += n
			peak = max(peak, n)
		}
		limits[h] = int(math.Ceil(float64(total) / float64(len(p.total)) * (1 + r.tolerance)))
		if peak > limits[h] {
			return poolHistory{}
		}
	}
	hot, cold := extremes(p.active)
	if p.active[hot]-p.active[cold] >= 2 {
		if cold := r.moveDestination(p, limits, hot, minRequests, true); cold != "" {
			if prev.hot != hot || prev.cold != cold {
				return poolHistory{hot: hot, cold: cold}
			}
			for _, s := range p.sessions {
				h := s.hash
				if s.source == hot && s.requests >= minRequests && p.groups[h][cold] < limits[h] && r.scheduleMove(s, id, cold, now, true) {
					return poolHistory{cooldown: now.Add(2 * r.interval)}
				}
			}
			return prev
		}
	}
	// Below-threshold sessions can correct count skew between requests.
	// The sample describes the previous interval. Transfer still requires
	// a quiescent session and no new completions since sampling.
	const maxMoves = 8
	hot, cold = extremes(p.total)
	if p.total[hot]-p.total[cold] < 2 {
		return poolHistory{}
	}
	cold = r.moveDestination(p, limits, hot, minRequests, false)
	if cold == "" {
		return poolHistory{}
	}
	budget := min(maxMoves, (p.total[hot]-p.total[cold])/2)
	for _, s := range p.sessions {
		if budget == 0 {
			break
		}
		g := p.groups[s.hash]
		if s.source != hot || s.requests >= minRequests || g[hot] <= g[cold] {
			continue
		}
		if r.scheduleMove(s, id, cold, now, false) {
			g[hot]--
			g[cold]++
			budget--
		}
	}
	return poolHistory{}
}

func (r *rebalancer) moveDestination(p *poolLoad, limits map[LabelHash]int, hot string, minRequests uint64, active bool) string {
	counts := p.total
	if active {
		counts = p.active
	}
	// Record how many sessions each destination may already have from a
	// movable label group. Count moves must not increase group skew.
	groupLimits := make(map[LabelHash]int)
	for _, s := range p.sessions {
		if s.source != hot {
			continue
		}
		if active && s.requests >= minRequests {
			groupLimits[s.hash] = limits[s.hash]
		} else if !active && s.requests < minRequests {
			groupLimits[s.hash] = p.groups[s.hash][hot]
		}
	}

	// Rank only destinations that can improve the skew and accept a move.
	var target string
	for id, count := range counts {
		if counts[hot]-count < 2 ||
			target != "" && (count > counts[target] || count == counts[target] && id >= target) ||
			!r.load.health.canRouteWithoutProbe(id) || r.avoidMove(hot, id) {
			continue
		}
		for h, limit := range groupLimits {
			if p.groups[h][id] < limit {
				target = id
				break
			}
		}
	}
	return target
}

func (r *rebalancer) scheduleMove(s loadSession, id, target string, now time.Time, active bool) bool {
	plan := &loadMove{hash: s.hash, sequence: s.sequence, sample: s.sample, active: active, pool: id, source: s.source, target: target, until: now.Add(r.interval), cooldown: now.Add(2 * r.interval)}
	return r.tunnelDeliver.deliver(transferRequest{tunnel: s.t, source: s.source, sequence: s.sequence, typ: transferByRebalance, move: plan})
}

// An intermediate packet must not consume the one-shot suggestion. The
// normal gate will still validate the full client state before migration.
func (t *tunnel) activeMoveReady() bool {
	return t.activeMove.Load() != nil && !t.hasInFlightClientRequest()
}

// Use the normal sync gate and migration reservation. A load hint never
// becomes a persistent retry intent or supersedes a drain.
func (t *tunnel) claimActiveMove() *loadMove {
	if !t.activeMoveReady() {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	move := t.activeMove.Swap(nil)
	if move == nil || t.mu.closed || t.mu.inTransfer || t.hasTransferIntent() || time.Now().After(move.until) {
		return nil
	}
	t.mu.inTransfer = true
	return move
}

// Called under the transfer reservation, which keeps the source stable.
func (t *tunnel) validMove(plan *loadMove) bool {
	return !time.Now().After(plan.until) && t.rebalancer.connManager.hasRegistration(plan.hash, plan.source, t, plan.sequence)
}
