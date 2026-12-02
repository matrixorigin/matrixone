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
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pluginpb "github.com/matrixorigin/matrixone/pkg/pb/plugin"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/route"
	"go.uber.org/zap"
)

const (
	// The default rebalancer queue size is 1024.
	defaultQueueSize = 1024
)

type rebalancer struct {
	stopper *stopper.Stopper
	logger  *log.MOLogger
	// diagnosticLogger aggregates repeated backend connection failures across
	// all connections owned by this proxy.
	diagnosticLogger *logutil.RateLimitedLogger
	// mc is MO-Cluster instance, which is used to get CN servers.
	mc clusterservice.MOCluster
	// connManager is used to track the connections on the CN servers.
	connManager *connManager
	// scaling is used to scale in the CN servers gracefully.
	scaling *scaling
	// queue takes the tunnels which need to do migration.
	queue chan *tunnel
	// tunnelDeliver is used to deliver tunnels to the queue.
	tunnelDeliver *tunnelDeliver
	// If disabled is true, rebalance does nothing.
	disabled bool
	// interval indicates that how often the rebalance is act.
	interval time.Duration
	// tolerance is the tolerance that is used to calculate tunnels need
	// to migrate to other CN servers.  For example, if tolerance is 0.3,
	// and the average of tunnels is 10, then if there are 15 tunnels on
	// a CN server, 2 tunnels will do migration.
	tolerance float64
}

// rebalancerOption defines the function to set options of rebalancer.
type rebalancerOption func(*rebalancer)

// withRebalancerDisabled sets if rebalancer is disabled.
func withRebalancerDisabled() rebalancerOption {
	return func(r *rebalancer) {
		r.disabled = true
	}
}

// withRebalancerInterval sets the interval
func withRebalancerInterval(interval time.Duration) rebalancerOption {
	return func(r *rebalancer) {
		r.interval = interval
	}
}

// withRebalancerTolerance sets the tolerance of rebalancer.
func withRebalancerTolerance(tolerance float64) rebalancerOption {
	return func(r *rebalancer) {
		r.tolerance = tolerance
	}
}

// newRebalancer creates a new rebalancer.
func newRebalancer(
	stopper *stopper.Stopper,
	logger *log.MOLogger,
	mc clusterservice.MOCluster,
	opts ...rebalancerOption,
) (*rebalancer, error) {
	r := &rebalancer{
		stopper:     stopper,
		logger:      logger,
		connManager: newConnManager(),
		mc:          mc,
		queue:       make(chan *tunnel, defaultQueueSize),
	}
	if logger != nil {
		r.diagnosticLogger = logutil.NewRateLimitedLogger(logger.RawLogger())
	} else {
		r.diagnosticLogger = logutil.NewRateLimitedLogger(logutil.GetGlobalLogger())
	}
	r.tunnelDeliver = newTunnelDeliver(r.queue, logger)
	for _, opt := range opts {
		opt(r)
	}
	r.scaling = newScaling(r.connManager, r.tunnelDeliver, mc, logger, r.disabled)

	// Starts the transfer go-routine to handle the transfer request.
	if err := r.stopper.RunNamedTask("rebalaner-transfer", r.handleTransfer); err != nil {
		return nil, err
	}
	// Starts the runner go-routine to check the tunnels that need to transfer.
	if err := r.stopper.RunNamedTask("rebalancer-runner", r.run); err != nil {
		return nil, err
	}
	// Starts the scaling go-routine to check the CN service that need to do scaling.
	if err := r.stopper.RunNamedTask("scaling", r.scaling.run); err != nil {
		return nil, err
	}
	return r, nil
}

// run begins the loop to check if there are any connections need to
// be rebalanced.
func (r *rebalancer) run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.doRebalanceContext(ctx)
		case <-ctx.Done():
			r.logger.Info("rebalancer runner ended")
			return
		}
	}
}

func (r *rebalancer) doRebalanceContext(ctx context.Context) {
	if r.disabled || ctx.Err() != nil {
		return
	}
	hashes := r.connManager.getLabelHashes()
	if len(hashes) == 0 {
		return
	}
	pass := r.startRebalancePass()
	for _, hash := range hashes {
		if ctx.Err() != nil {
			return
		}
		candidates := r.collectRebalanceCandidatesContext(ctx, hash, pass)
		v2.ProxyConnectionsNeedToTransferGauge.Set(float64(len(candidates)))
		for _, candidate := range candidates {
			if ctx.Err() != nil {
				return
			}
			r.tunnelDeliver.deliverRebalanceCandidate(candidate)
		}
	}
}

type rebalancePass struct {
	cutoff       uint64
	matcher      clusterservice.SelectorMatcher
	candidates   []metadata.CNService
	byID         map[string]metadata.CNService
	refreshTried bool
	refreshed    bool
	probeUntil   time.Time
}

func (r *rebalancer) startRebalancePass() *rebalancePass {
	// Observe the registration boundary before reading discovery. A backend
	// registered later can have been selected using a newer view.
	pass := &rebalancePass{cutoff: r.connManager.rebalanceCutoff()}
	pass.readDiscovery(r.mc)
	return pass
}

func (p *rebalancePass) readDiscovery(mc clusterservice.MOCluster) {
	clear(p.byID)
	if p.byID == nil {
		p.byID = make(map[string]metadata.CNService)
	}
	p.candidates = p.candidates[:0]
	mc.GetCNServiceWithoutWorkingState(clusterservice.NewSelector(), func(cn metadata.CNService) bool {
		p.byID[cn.ServiceID] = cn
		if canRouteToCN(cn) {
			p.candidates = append(p.candidates, cn)
		}
		return true
	})
}

func canRouteToCN(cn metadata.CNService) bool {
	return cn.WorkState == metadata.WorkState_Working || cn.WorkState == metadata.WorkState_Unknown
}

func (r *rebalancer) hasMissingPluginSource(hash LabelHash, pass *rebalancePass) bool {
	r.connManager.Lock()
	defer r.connManager.Unlock()
	ci := r.connManager.conns[hash]
	if ci == nil {
		return false
	}
	for source, tuns := range ci.cnTunnels {
		if _, present := pass.byID[source]; present {
			continue
		}
		for _, reg := range tuns {
			if reg.origin == routeOriginPlugin && reg.sequence <= pass.cutoff {
				return true
			}
		}
	}
	return false
}

type rebalanceCandidate struct {
	source string
	tunnel *tunnel
	reg    tunnelRegistration
	hash   LabelHash
	// evacuate marks a source outside the selected route. Its eligibility
	// must be checked again when the queued transfer actually starts.
	evacuate bool
}

func (r *rebalancer) collectTunnelsContext(ctx context.Context, hash LabelHash, pass *rebalancePass) []*tunnel {
	candidates := r.collectRebalanceCandidatesContext(ctx, hash, pass)
	tunnels := make([]*tunnel, 0, len(candidates))
	for _, candidate := range candidates {
		tunnels = append(tunnels, candidate.tunnel)
	}
	return tunnels
}

func (r *rebalancer) collectRebalanceCandidatesContext(ctx context.Context, hash LabelHash, pass *rebalancePass) []rebalanceCandidate {
	if ctx.Err() != nil {
		return nil
	}
	// Plugin admission can precede discovery. Confirm absence once per pass;
	// a known draining CN needs no refresh to establish its state.
	if !pass.refreshTried && r.hasMissingPluginSource(hash, pass) {
		pass.refreshTried = true
		if refresher, ok := r.mc.(clusterservice.AuthoritativeRefresher); ok {
			refreshCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := refresher.Refresh(refreshCtx)
			cancel()
			if err == nil {
				pass.refreshed = true
				pass.readDiscovery(r.mc)
			}
		}
	}
	if ctx.Err() != nil {
		return nil
	}

	label := r.connManager.getLabelInfo(hash)
	selected := make(map[string]struct{})
	appendCN := func(cn *metadata.CNService) { selected[cn.ServiceID] = struct{}{} }
	selector := pass.matcher.Bind(label.genSelector(clusterservice.EQ_Globbing))
	if label.isSuperTenant() {
		// When the ordinary sys tiers are empty, the session's own user
		// determines whether it may use the final privileged tier.
		_ = route.RouteForSuperTenantCandidates(ctx, pass.candidates, selector, "", nil, appendCN)
	} else {
		_ = route.RouteForCommonTenantCandidates(ctx, pass.candidates, selector, nil, appendCN)
	}
	if ctx.Err() != nil {
		return nil
	}

	result, needsTarget := r.selectRebalanceTunnels(hash, pass, selected)
	for _, candidate := range needsTarget {
		if ctx.Err() != nil {
			return nil
		}
		if !pass.hasTarget(ctx, candidate, label.isSuperTenant()) {
			continue
		}
		// A plugin RPC can overlap disconnect or a new backend registration.
		r.connManager.Lock()
		ci := r.connManager.conns[hash]
		current := ci != nil && ci.cnTunnels[candidate.source][candidate.tunnel] == candidate.reg
		r.connManager.Unlock()
		if current {
			result = append(result, candidate)
		}
	}
	return result
}

func (r *rebalancer) selectRebalanceTunnels(
	hash LabelHash, pass *rebalancePass, selected map[string]struct{},
) ([]rebalanceCandidate, []rebalanceCandidate) {
	r.connManager.Lock()
	defer r.connManager.Unlock()
	ci := r.connManager.conns[hash]
	if ci == nil {
		return nil, nil
	}

	var upperLimit, pluginUpperLimit int
	if len(selected) > 0 {
		var routeCount, total int
		for source, tuns := range ci.cnTunnels {
			_, inRoute := selected[source]
			for _, reg := range tuns {
				if reg.sequence > pass.cutoff {
					continue
				}
				total++
				if inRoute || reg.origin == routeOriginBuiltin {
					routeCount++
				}
			}
		}
		limit := func(count int) int {
			avg := float64(count) / float64(len(selected))
			return int(math.Max(1, math.Ceil(avg*(1+r.tolerance))))
		}
		upperLimit, pluginUpperLimit = limit(routeCount), limit(total)
	}

	var result []rebalanceCandidate
	var needsTarget []rebalanceCandidate
	for source, tuns := range ci.cnTunnels {
		if _, inRoute := selected[source]; inRoute {
			excess := tuns.countWithoutIntent(pass.cutoff, false) - upperLimit
			for _, tun := range pickTunnels(tuns, excess, pass.cutoff, false) {
				result = append(result, rebalanceCandidate{source: source, tunnel: tun, reg: tuns[tun], hash: hash})
			}
			continue
		}

		cn, present := pass.byID[source]
		serving := present && canRouteToCN(cn)
		for tun, reg := range tuns {
			if reg.sequence == 0 || reg.sequence > pass.cutoff {
				continue
			}
			if reg.origin == routeOriginPlugin && (serving || !present && !pass.refreshed) {
				continue
			}
			if len(selected) > 0 {
				result = append(result, rebalanceCandidate{source: source, tunnel: tun, reg: reg, hash: hash, evacuate: true})
			} else if len(pass.candidates) > 0 {
				needsTarget = append(needsTarget, rebalanceCandidate{source: source, tunnel: tun, reg: reg, hash: hash, evacuate: true})
			}
		}
		if serving && len(selected) > 0 {
			// Preserve load balancing on live plugin-selected sources without
			// treating a label mismatch as a reason to evacuate them.
			excess := tuns.countWithoutIntent(pass.cutoff, true) - pluginUpperLimit
			for _, tun := range pickTunnels(tuns, excess, pass.cutoff, true) {
				result = append(result, rebalanceCandidate{source: source, tunnel: tun, reg: tuns[tun], hash: hash})
			}
		}
	}
	return result, needsTarget
}

func (p *rebalancePass) hasTarget(ctx context.Context, candidate rebalanceCandidate, superTenant bool) bool {
	tun := candidate.tunnel
	// The event handler can hold this lock during a client write. A busy
	// tunnel can be reconsidered in the next pass.
	if !tun.mu.TryLock() {
		return false
	}
	cc, ok := tun.cc.(*clientConn)
	if !ok || tun.mu.closed || tun.mu.inTransfer {
		tun.mu.Unlock()
		return false
	}
	client, router := cc.clientInfo, cc.router
	tun.mu.Unlock()

	source, present := p.byID[candidate.source]
	if superTenant && route.CanUsePrivilegedCNFallback(client.username) {
		// The collector only comes here when the normal sys tiers are empty.
		// Any working source remains legal for this user.
		return !present || !canRouteToCN(source)
	}

	pr, ok := router.(*pluginRouter)
	if !ok || pr.plugin == nil || ctx.Err() != nil {
		return false
	}
	// Bound how long a pass starts additional probes. Each admitted RPC
	// retains the plugin's configured timeout and observes proxy shutdown.
	now := time.Now()
	if p.probeUntil.IsZero() {
		p.probeUntil = now.Add(2 * time.Second)
	} else if !now.Before(p.probeUntil) {
		return false
	}
	rec, err := pr.plugin.RecommendCN(ctx, client)
	if err != nil || rec == nil || rec.Action != pluginpb.Select || rec.CN == nil ||
		rec.CN.ServiceID == candidate.source || present && rec.CN.SQLAddress == source.SQLAddress {
		return false
	}
	target, ok := p.byID[rec.CN.ServiceID]
	return ok && canRouteToCN(target) && target.SQLAddress == rec.CN.SQLAddress
}

// A queued selection may outlive both its backend registration and the CN
// labels that made its source look obsolete. Check both before transferring.
func (r *rebalancer) shouldTransferCandidate(ctx context.Context, candidate rebalanceCandidate) bool {
	if ctx.Err() != nil {
		return false
	}
	r.connManager.Lock()
	ci := r.connManager.conns[candidate.hash]
	var current tunnelRegistration
	var registered bool
	var label labelInfo
	if ci != nil {
		current, registered = ci.cnTunnels[candidate.source][candidate.tunnel]
		label = ci.label
	}
	r.connManager.Unlock()
	if !registered || current != candidate.reg {
		return false
	}
	var source metadata.CNService
	var sourcePresent bool
	cns := make([]metadata.CNService, 0)
	r.mc.GetCNServiceWithoutWorkingState(clusterservice.NewSelector(), func(cn metadata.CNService) bool {
		if cn.ServiceID == candidate.source {
			source, sourcePresent = cn, true
		}
		if canRouteToCN(cn) {
			cns = append(cns, cn)
		}
		return true
	})
	if candidate.reg.origin == routeOriginPlugin && candidate.evacuate {
		return !sourcePresent || !canRouteToCN(source)
	}
	if !sourcePresent || !canRouteToCN(source) {
		return true
	}

	var username string
	candidate.tunnel.mu.Lock()
	if cc, ok := candidate.tunnel.cc.(*clientConn); ok {
		username = cc.clientInfo.username
	}
	candidate.tunnel.mu.Unlock()
	selector := label.genSelector(clusterservice.EQ_Globbing)
	eligible := false
	eligibleCount := 0
	appendCN := func(cn *metadata.CNService) {
		eligibleCount++
		if cn.ServiceID == candidate.source {
			eligible = true
		}
	}
	var err error
	if label.isSuperTenant() {
		err = route.RouteForSuperTenantCandidates(ctx, cns, selector, username, nil, appendCN)
	} else {
		err = route.RouteForCommonTenantCandidates(ctx, cns, selector, nil, appendCN)
	}
	if err != nil {
		return false
	}
	if candidate.evacuate {
		return !eligible
	}
	// A balancing choice also becomes stale when its only other tenant CN
	// leaves the route. Excluding the remaining source would hit fallback.
	return !eligible || eligibleCount > 1
}

// handlerTransfer gets the tunnel transfer request from queue and handles it.
func (r *rebalancer) handleTransfer(ctx context.Context) {
	for {
		select {
		case tun := <-r.queue:
			v2.ProxyTransferQueueSizeGauge.Set(float64(len(r.queue)))
			if err := r.handleQueuedTransfer(ctx, tun); err != nil {
				if !moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer) {
					r.logger.Error("failed to do transfer", zap.Error(err))
				}
			}

		case <-ctx.Done():
			r.logger.Info("rebalancer transfer ended.")
			return
		}
	}
}

func (r *rebalancer) handleQueuedTransfer(ctx context.Context, tun *tunnel) error {
	tun.mu.Lock()
	candidate := tun.mu.rebalanceCandidate
	tun.mu.Unlock()
	if candidate != nil && !r.shouldTransferCandidate(ctx, *candidate) {
		tun.finishTransferAttempt()
		return nil
	}
	return tun.transfer(ctx)
}
