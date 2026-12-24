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
}

type poolHistory struct {
	hot, cold string
	cooldown  time.Time
}

func withLoadBalancing(resources *resourceClient) rebalancerOption {
	return func(r *rebalancer) {
		r.load = &loadBalancer{}
		r.resources = resources
		r.connManager.pending = make(map[string]int)
	}
}

type moveKey struct{}
type loadMove struct {
	hash                 LabelHash
	sequence             uint64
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
	if !time.Now().After(plan.until) && poolKey(ids) == plan.pool && !r.rebalancer.avoidMove(plan.source, plan.target) && r.health.canReuseCachedCN(plan.target) {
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
	t                  *tunnel
	hash               LabelHash
	label              labelInfo
	username, source   string
	sequence, requests uint64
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
				sessions = append(sessions, loadSession{t, h, ci.label, reg.username, source, reg.sequence, t.completed.Swap(0)})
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

// Group eligible sessions in one pass. Confirm a previous pair if it still
// improves the balance, otherwise rank feasible pairs by load, then UUID.
func (r *rebalancer) loadPair(p *poolLoad, limits map[LabelHash]int, minRequests uint64, now time.Time, active bool, prev poolHistory) (string, string) {
	counts := p.total
	if active {
		counts = p.active
	}
	peak, floor := 0, len(p.sessions)
	for _, n := range counts {
		peak = max(peak, n)
		floor = min(floor, n)
	}
	if peak-floor < 2 {
		return "", ""
	}

	groupsBySource := make(map[string]map[LabelHash]struct{})
	var sources []string
	for _, s := range p.sessions {
		if counts[s.source]-floor < 2 || (active && s.requests < minRequests) || (!active && s.requests != 0) ||
			!s.t.loadMoveEligible(now, active) {
			continue
		}
		groups := groupsBySource[s.source]
		if groups == nil {
			groups = make(map[LabelHash]struct{})
			groupsBySource[s.source] = groups
			sources = append(sources, s.source)
		}
		groups[s.hash] = struct{}{}
	}
	// A changing rank cannot invalidate an otherwise feasible observation.
	if groups := groupsBySource[prev.hot]; prev.cold != "" && len(groups) != 0 {
		if target := r.loadDestination(p, limits, counts, prev.hot, groups, active, prev.cold); target != "" {
			return prev.hot, target
		}
	}
	sort.Slice(sources, func(i, j int) bool {
		a, b := sources[i], sources[j]
		if counts[a] != counts[b] {
			return counts[a] > counts[b]
		}
		return a < b
	})
	for _, source := range sources {
		if target := r.loadDestination(p, limits, counts, source, groupsBySource[source], active, ""); target != "" {
			return source, target
		}
	}
	return "", ""
}

// Rank destinations that can receive at least one selected source session, or
// check just the specified destination when confirming a previous move.
func (r *rebalancer) loadDestination(p *poolLoad, limits map[LabelHash]int, counts map[string]int, source string, groups map[LabelHash]struct{}, active bool, onlyTarget string) string {
	health := r.health.Load()
	var target string
	for id, n := range counts {
		if (onlyTarget != "" && id != onlyTarget) || counts[source]-n < 2 || !health.canReuseCachedCN(id) || r.avoidMove(source, id) {
			continue
		}
		for h := range groups {
			g := p.groups[h]
			if g[id] >= limits[h] || !active && g[source] <= g[id] {
				continue
			}
			if target == "" || n < counts[target] || n == counts[target] && id < target {
				target = id
			}
			break
		}
	}
	return target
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
	hot, cold := r.loadPair(p, limits, minRequests, now, true, prev)
	if cold != "" {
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
	// Idle moves must strictly improve pool counts without increasing
	// per-label skew. Account for each reservation before picking the next.
	const maxMoves = 8
	hot, cold = r.loadPair(p, limits, minRequests, now, false, poolHistory{})
	if cold == "" {
		return poolHistory{}
	}
	budget := min(maxMoves, (p.total[hot]-p.total[cold])/2)
	for _, s := range p.sessions {
		if budget == 0 {
			break
		}
		g := p.groups[s.hash]
		if s.source != hot || s.requests != 0 || g[hot] <= g[cold] {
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

func (r *rebalancer) scheduleMove(s loadSession, id, target string, now time.Time, active bool) bool {
	plan := &loadMove{hash: s.hash, sequence: s.sequence, active: active, pool: id, source: s.source, target: target, until: now.Add(r.interval), cooldown: now.Add(2 * r.interval)}
	return r.tunnelDeliver.deliver(transferRequest{tunnel: s.t, source: s.source, sequence: s.sequence, typ: transferByRebalance, move: plan})
}

// Exclude sessions that cannot accept a load move from candidate ranking,
// while retaining their contribution to all load and capacity counts.
func (t *tunnel) loadMoveEligible(now time.Time, active bool) bool {
	if t.migrationDeferred(now) || t.hasTransferIntent() || !t.mu.TryLock() {
		return false
	}
	defer t.mu.Unlock()
	return !t.mu.closed && t.mu.started && !t.mu.inTransfer && t.mu.sc != nil &&
		t.loadMoveReadyLocked(now, active)
}

// Called with t.mu held, both during planning and before delivery. Use the
// same lock order as canStartTransfer, without waiting for the data path.
// The worker still checks the actual transfer boundary before migration.
func (t *tunnel) loadMoveReadyLocked(now time.Time, active bool) bool {
	if t.migrationDeferred(now) || t.hasTransferIntent() || now.Before(t.nextMove) {
		return false
	}
	csp, scp := t.mu.csp, t.mu.scp
	if csp == nil || scp == nil || !csp.mu.TryLock() {
		return false
	}
	defer csp.mu.Unlock()
	if !scp.mu.TryLock() {
		return false
	}
	defer scp.mu.Unlock()
	if !t.requestBoundary.TryLock() {
		return false
	}
	defer t.requestBoundary.Unlock()
	if t.requestBoundary.ambiguous || !scp.safeToTransferLocked() {
		return false
	}
	// Active hints can wait for an in-flight response to reach a safe
	// synchronous transfer boundary. Idle moves require a quiescent session.
	return active || !t.requestBoundary.inFlight &&
		!scp.mu.lastCmdTime.Before(csp.mu.lastCmdTime) && t.completed.Load() == 0
}

// Use the normal sync gate and migration reservation. A load hint never
// becomes a persistent retry intent or supersedes a drain.
func (t *tunnel) claimActiveMove() *loadMove {
	if t.activeMove.Load() == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	move := t.activeMove.Swap(nil)
	if move == nil || t.mu.closed || t.mu.inTransfer || t.hasTransferIntent() || time.Now().After(move.until) || t.migrationDeferred(time.Now()) {
		return nil
	}
	t.mu.inTransfer = true
	return move
}

// Called under the transfer reservation, which keeps the source stable.
func (t *tunnel) validMove(plan *loadMove) bool {
	return !time.Now().After(plan.until) && t.rebalancer.connManager.hasRegistration(plan.hash, plan.source, t, plan.sequence)
}
