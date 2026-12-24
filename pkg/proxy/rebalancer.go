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
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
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
	load      *loadBalancer
	resources *resourceClient
	// The router publishes its breaker after the rebalance worker starts.
	health  atomic.Pointer[cnHealthChecker]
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
	// queue owns admitted migration requests.
	queue chan transferRequest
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
		queue:       make(chan transferRequest, defaultQueueSize),
	}
	if logger != nil {
		r.diagnosticLogger = logutil.NewRateLimitedLogger(logger.RawLogger())
	} else {
		r.diagnosticLogger = logutil.NewRateLimitedLogger(logutil.GetGlobalLogger())
	}
	r.tunnelDeliver = newTunnelDeliver(r.queue, logger, r.connManager)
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
		requests := r.collectRebalanceRequests(ctx, hash, pass)
		v2.ProxyConnectionsNeedToTransferGauge.Set(float64(len(requests)))
		for _, request := range requests {
			if ctx.Err() != nil {
				return
			}
			r.tunnelDeliver.deliver(request)
		}
	}
	if r.load != nil {
		r.balancePools(ctx, pass)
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
	// Requests are sent by value, so a pass can reuse these buffers for each
	// label group.
	requests []transferRequest
	probes   []transferRequest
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

func (r *rebalancer) collectRebalanceRequests(ctx context.Context, hash LabelHash, pass *rebalancePass) []transferRequest {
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

	r.selectRebalanceTunnels(hash, pass, selected)
	for _, candidate := range pass.probes {
		if ctx.Err() != nil {
			return nil
		}
		if pass.hasTarget(ctx, candidate, label.isSuperTenant()) {
			pass.requests = append(pass.requests, candidate)
		}
	}
	return pass.requests
}

func (r *rebalancer) selectRebalanceTunnels(hash LabelHash, pass *rebalancePass, selected map[string]struct{}) {
	pass.requests = pass.requests[:0]
	pass.probes = pass.probes[:0]
	r.connManager.Lock()
	defer r.connManager.Unlock()
	ci := r.connManager.conns[hash]
	if ci == nil {
		return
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

	now := time.Now()
	for source, tuns := range ci.cnTunnels {
		if _, inRoute := selected[source]; inRoute {
			excess := tuns.countWithoutIntent(pass.cutoff, false) - upperLimit
			pass.appendBalanceRequests(source, tuns, excess, now, false)
			continue
		}

		cn, present := pass.byID[source]
		serving := present && canRouteToCN(cn)
		for tun, reg := range tuns {
			if reg.sequence == 0 || reg.sequence > pass.cutoff || tun.migrationDeferred(now) {
				continue
			}
			if reg.origin == routeOriginPlugin && (serving || !present && !pass.refreshed) {
				continue
			}
			evacuation := transferRequest{tunnel: tun, source: source, sequence: reg.sequence, typ: transferByEvacuation}
			if len(selected) > 0 {
				pass.requests = append(pass.requests, evacuation)
			} else if len(pass.candidates) > 0 {
				pass.probes = append(pass.probes, evacuation)
			}
		}
		if serving && len(selected) > 0 {
			// Preserve load balancing on live plugin-selected sources without
			// treating a label mismatch as a reason to evacuate them.
			excess := tuns.countWithoutIntent(pass.cutoff, true) - pluginUpperLimit
			pass.appendBalanceRequests(source, tuns, excess, now, true)
		}
	}
}

func (p *rebalancePass) appendBalanceRequests(source string, tuns tunnelSet, excess int, now time.Time, pluginOnly bool) {
	if excess <= 0 {
		return
	}
	for tun, reg := range tuns {
		if reg.sequence == 0 || reg.sequence > p.cutoff || pluginOnly && reg.origin != routeOriginPlugin ||
			tun.migrationDeferred(now) {
			continue
		}
		p.requests = append(p.requests, transferRequest{tunnel: tun, source: source, sequence: reg.sequence, typ: transferByRebalance})
		// Pending intent is already excluded from the excess count, but
		// queueing those tunnels can migrate them without client activity.
		if !tun.hasTransferIntent() {
			excess--
			if excess == 0 {
				return
			}
		}
	}
}

func (p *rebalancePass) hasTarget(ctx context.Context, candidate transferRequest, superTenant bool) bool {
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

// handlerTransfer gets the tunnel transfer request from queue and handles it.
func (r *rebalancer) handleTransfer(ctx context.Context) {
	for {
		select {
		case request := <-r.queue:
			v2.ProxyTransferQueueSizeGauge.Set(float64(len(r.queue)))
			if ctx.Err() != nil {
				request.tunnel.finishTransferAttempt(noTransferIntent, false)
				return
			}
			attempt := ctx
			if request.move != nil {
				attempt = context.WithValue(ctx, moveKey{}, request.move)
			}
			if err := request.tunnel.transfer(attempt, request.typ); err != nil {
				if !isMigrationRefusal(err) {
					r.logger.Error("failed to do transfer", zap.Error(err))
				}
			}

		case <-ctx.Done():
			r.logger.Info("rebalancer transfer ended.")
			return
		}
	}
}
