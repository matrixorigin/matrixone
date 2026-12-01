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
	sid     string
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
	tunnelDeliver TunnelDeliver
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
	sid string,
	stopper *stopper.Stopper,
	logger *log.MOLogger,
	mc clusterservice.MOCluster,
	opts ...rebalancerOption,
) (*rebalancer, error) {
	r := &rebalancer{
		sid:         sid,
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

// doRebalance do the real rebalance work by tenants.
func (r *rebalancer) doRebalance() {
	r.doRebalanceContext(context.Background())
}

func (r *rebalancer) doRebalanceContext(ctx context.Context) {
	// Re-balance is disabled, nothing to do.
	if r.disabled {
		return
	}
	hashes := r.connManager.getLabelHashes()
	for _, h := range hashes {
		if ctx.Err() != nil {
			return
		}
		r.rebalanceByHashContext(ctx, h)
	}
}

func (r *rebalancer) rebalanceByHash(hash LabelHash) {
	r.rebalanceByHashContext(context.Background(), hash)
}

func (r *rebalancer) rebalanceByHashContext(ctx context.Context, hash LabelHash) {
	// Collect the tunnels that need to migrate.
	tuns := r.collectTunnelsContext(ctx, hash)
	if ctx.Err() != nil {
		return
	}
	v2.ProxyConnectionsNeedToTransferGauge.Set(float64(len(tuns)))

	// Put the tunnels to the queue.
	for _, t := range tuns {
		if ctx.Err() != nil {
			return
		}
		r.tunnelDeliver.Deliver(t, transferByRebalance)
	}
}

func (r *rebalancer) collectTunnels(hash LabelHash) []*tunnel {
	return r.collectTunnelsContext(context.Background(), hash)
}

func (r *rebalancer) collectTunnelsContext(parent context.Context, hash LabelHash) []*tunnel {
	if parent.Err() != nil {
		return nil
	}
	// get CN servers from mocluster for this label.
	li := r.connManager.getLabelInfo(hash)
	tuns := r.connManager.getCNTunnels(hash)
	if tuns == nil {
		return nil
	}
	// Routing and plugin RPCs must run without the connection-manager lock.
	var cns, emptyCNs map[string]struct{}
	var liveCNs map[string]metadata.CNService
	readSnapshot := func() {
		// CNs are the CN server UUIDs that match the given labelHash
		cns = make(map[string]struct{})
		// emptyCNs are the fallback CN UUIDs that used to serve the connections when there is no CN match the label hash
		emptyCNs = make(map[string]struct{})
		// liveCNs keeps plugin-selected sources eligible even when their labels do
		// not match the built-in route. Removed or draining sources must still move.
		liveCNs = make(map[string]metadata.CNService)

		selector := li.genSelector(clusterservice.EQ_Globbing)
		appendFn := func(s *metadata.CNService) {
			if s.WorkState != metadata.WorkState_Working && s.WorkState != metadata.WorkState_Unknown {
				return
			}
			cns[s.ServiceID] = struct{}{}
		}
		if li.isSuperTenant() {
			route.RouteForSuperTenant(r.sid, selector, "", nil, appendFn)
		} else {
			route.RouteForCommonTenant(r.sid, selector, nil, appendFn)
		}

		r.mc.GetCNService(clusterservice.NewSelector(), func(s metadata.CNService) bool {
			if s.WorkState != metadata.WorkState_Working && s.WorkState != metadata.WorkState_Unknown {
				return true
			}
			liveCNs[s.ServiceID] = s
			if len(s.Labels) == 0 {
				emptyCNs[s.ServiceID] = struct{}{}
			}
			return true
		})
	}
	readSnapshot()

	// A missing plugin-selected CN may have been admitted while an asynchronous
	// cluster refresh was still pending. Only a successful synchronous refresh
	// establishes that it really disappeared.
	type pluginSourceTunnel struct {
		source string
		tun    *tunnel
	}
	initialMissingPlugin := make(map[pluginSourceTunnel]bool)
	r.connManager.Lock()
	for uuid, ts := range tuns {
		if _, live := liveCNs[uuid]; live {
			continue
		}
		for tun, origin := range ts {
			if origin == routeOriginPlugin {
				initialMissingPlugin[pluginSourceTunnel{uuid, tun}] = true
			}
		}
	}
	r.connManager.Unlock()
	missingPlugin := len(initialMissingPlugin) > 0
	pluginAbsenceConfirmed := true
	if missingPlugin {
		refresher, ok := r.mc.(clusterservice.AuthoritativeRefresher)
		if !ok {
			pluginAbsenceConfirmed = false
		} else {
			ctx, cancel := context.WithTimeout(parent, 2*time.Second)
			err := refresher.Refresh(ctx)
			cancel()
			pluginAbsenceConfirmed = err == nil
			if pluginAbsenceConfirmed {
				readSnapshot()
			}
		}
	}
	if parent.Err() != nil {
		return nil
	}
	knownDraining := make(map[string]bool)
	if missingPlugin {
		r.mc.GetCNServiceWithoutWorkingState(clusterservice.NewSelector(), func(s metadata.CNService) bool {
			if s.WorkState != metadata.WorkState_Working && s.WorkState != metadata.WorkState_Unknown {
				knownDraining[s.ServiceID] = true
			}
			return true
		})
	}

	// The current routing set determines which CNs may keep existing tunnels.
	selectedCNs := cns
	if len(selectedCNs) == 0 {
		// Preserve the shared-CN fallback when no CN was selected.
		selectedCNs = emptyCNs
	}
	desiredCnCount := len(selectedCNs)
	// A plugin may supply a legal destination even when the built-in selector
	// has no target. Probe those decisions outside the manager lock.
	pluginTargets := make(map[pluginSourceTunnel]bool)
	if desiredCnCount == 0 && missingPlugin && len(liveCNs) > 0 {
		var probes []pluginSourceTunnel
		r.connManager.Lock()
		for uuid, ts := range tuns {
			if _, live := liveCNs[uuid]; live {
				continue
			}
			if !pluginAbsenceConfirmed && !knownDraining[uuid] {
				continue
			}
			for tun, origin := range ts {
				if origin == routeOriginPlugin && initialMissingPlugin[pluginSourceTunnel{uuid, tun}] {
					probes = append(probes, pluginSourceTunnel{uuid, tun})
				}
			}
		}
		r.connManager.Unlock()
		ctx, cancel := context.WithTimeout(parent, 2*time.Second)
		for _, p := range probes {
			if ctx.Err() != nil {
				break
			}
			p.tun.mu.Lock()
			cc, ok := p.tun.cc.(*clientConn)
			var pr *pluginRouter
			var ci clientInfo
			if ok {
				pr, _ = cc.router.(*pluginRouter)
				ci = cc.clientInfo
			}
			p.tun.mu.Unlock()
			if pr == nil || pr.plugin == nil {
				continue
			}
			rec, err := pr.plugin.RecommendCN(ctx, ci)
			if err != nil || rec == nil || rec.Action != pluginpb.Select || rec.CN == nil || rec.CN.ServiceID == p.source {
				continue
			}
			if service, ok := liveCNs[rec.CN.ServiceID]; ok && service.SQLAddress == rec.CN.SQLAddress {
				pluginTargets[p] = true
			}
		}
		cancel()
	}
	if parent.Err() != nil {
		return nil
	}

	// Calculate the upper limit of tunnels that each CN server could take
	r.connManager.Lock()
	defer r.connManager.Unlock()
	// Sessions kept by a plugin on a CN outside the built-in route cannot be
	// redistributed across the selected CNs. Exclude them from that pool's
	// average so they do not hide an imbalance among its own CNs.
	tunnelCount := 0
	for uuid, ts := range tuns {
		_, selected := selectedCNs[uuid]
		for _, origin := range ts {
			if selected || origin == routeOriginBuiltin {
				tunnelCount++
			}
		}
	}
	upperLimit, pluginUpperLimit := 0, 0
	if desiredCnCount > 0 {
		avg := float64(tunnelCount) / float64(desiredCnCount)
		upperLimit = int(math.Max(1, math.Ceil(avg*(1+r.tolerance))))
		pluginAvg := float64(tuns.count()) / float64(desiredCnCount)
		pluginUpperLimit = int(math.Max(1, math.Ceil(pluginAvg*(1+r.tolerance))))
	}

	var ret []*tunnel
	// For each CN server, pick the tunnels that need to move to other
	// CN servers.
	for uuid, ts := range tuns {
		if _, selected := selectedCNs[uuid]; !selected {
			if _, live := liveCNs[uuid]; !live {
				// A removed or draining source cannot keep any tunnel, including
				// one that was originally selected by a plugin.
				eligible := make(tunnelSet)
				for tun, origin := range ts {
					if origin == routeOriginBuiltin && desiredCnCount > 0 ||
						origin == routeOriginPlugin && initialMissingPlugin[pluginSourceTunnel{uuid, tun}] &&
							(pluginAbsenceConfirmed || knownDraining[uuid]) &&
							(desiredCnCount > 0 || pluginTargets[pluginSourceTunnel{uuid, tun}]) {
						eligible.addWithOrigin(tun, origin)
					}
				}
				ret = append(ret, pickTunnels(eligible, eligible.count())...)
				continue
			}
			if desiredCnCount == 0 {
				continue
			}
			var pluginTunnels tunnelSet
			for tun, origin := range ts {
				if origin == routeOriginPlugin {
					if pluginTunnels == nil {
						pluginTunnels = make(tunnelSet)
					}
					pluginTunnels.addWithOrigin(tun, origin)
				} else {
					// The built-in route no longer selects this source.
					ret = append(ret, tun)
				}
			}
			// Preserve load balancing for plugin-selected connections without
			// overriding the plugin merely because its labels differ.
			if num := pluginTunnels.countWithoutIntent(); num > pluginUpperLimit {
				ret = append(ret, pickTunnels(pluginTunnels, num-pluginUpperLimit)...)
			}
			continue
		}
		if desiredCnCount == 0 {
			continue
		}
		num := ts.countWithoutIntent()
		if num > upperLimit {
			ret = append(ret, pickTunnels(ts, num-upperLimit)...)
		}
	}
	return ret
}

// handlerTransfer gets the tunnel transfer request from queue and handles it.
func (r *rebalancer) handleTransfer(ctx context.Context) {
	for {
		select {
		case tun := <-r.queue:
			v2.ProxyTransferQueueSizeGauge.Set(float64(len(r.queue)))
			if err := tun.transfer(ctx); err != nil {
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
