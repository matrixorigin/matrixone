// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"math"
	"slices"

	"github.com/gogo/protobuf/proto"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// joinPricing holds only facts about the inputs. Each alternative uses the
// same cardinalities, widths, stage owners and local capacity snapshot.
type joinPricing struct {
	physical.JoinInputs
	owners                    []string
	lanes                     int
	buildRiskRows, buildWidth physical.Quantity
}

func priceJoin(q *plan.Query, left, right *plan.Node) joinPricing {
	p, b := projectInput(left), projectInput(right)
	r := joinPricing{
		JoinInputs: physical.JoinInputs{
			Probe: p.payload(), Build: b.payload(),
			ProbeRows: p.Rows, BuildRows: b.Rows,
		},
		buildRiskRows: b.Rows, buildWidth: b.DeclaredRowBytes,
		lanes: 1,
	}
	if bound, ok := plan2.ResidualInequalityBuildCapacityBound(q, right.NodeId); ok && b.Rows.Known {
		r.buildRiskRows = physical.Known(max(b.Rows.Value, bound))
	}
	return r
}

// Charge each local lane at the busiest bucket's size. Also screen the
// all-rows-in-one-bucket case. Neither estimate is a runtime reservation.
func (r joinPricing) resident(peak float64) physical.Quantity {
	all := buildResident(r.buildRiskRows, r.buildWidth, 1, 1)
	lanes := buildResident(r.buildRiskRows.Scale(peak*float64(r.lanes)), r.buildWidth, r.lanes, r.lanes)
	if !all.Known || !lanes.Known {
		return physical.Quantity{}
	}
	return physical.Known(max(all.Value, lanes.Value))
}

func remoteShare(owners map[string]bool, local string) float64 {
	if !owners[local] {
		return 1
	}
	return 1 - 1/float64(len(owners))
}

// Collect requirements once per compilation, before lowering any consumer
// can change its metadata. Include every parent of a shared logical input.
type joinRequirements struct {
	reused  map[int32]bool
	tagUses map[int32]int
}

func collectJoinRequirements(q *plan.Query) *joinRequirements {
	r := &joinRequirements{reused: make(map[int32]bool), tagUses: make(map[int32]int)}
	for _, n := range q.Nodes {
		if n == nil {
			continue
		}
		if h := n.GetStats().GetHashmapStats(); h != nil && h.Shuffle && h.ShuffleMethod == plan.ShuffleMethod_Reuse {
			for _, child := range n.Children {
				r.reused[child] = true
			}
		}
		for _, spec := range n.RuntimeFilterBuildList {
			r.tagUses[spec.GetTag()]++
		}
		for _, spec := range n.RuntimeFilterProbeList {
			r.tagUses[spec.GetTag()]++
		}
	}
	return r
}

// A different distribution (including a different key) must not silently
// invalidate a parent that already relies on the logical partitioning.
// A bare pair of PASS tags is internal to the shuffled join; an executable
// filter is not. Only the former can follow a changed receiver set.
func (c *Compile) canChooseJoinDelivery(q *plan.Query, n *plan.Node) bool {
	if q == nil || q.StmtType != plan.Query_SELECT || n.IsRightJoin ||
		(n.JoinType != plan.Node_INNER && n.JoinType != plan.Node_SEMI) ||
		n.Limit != nil || n.Offset != nil || len(n.OrderBy) != 0 || len(n.OnList) == 0 {
		return false
	}
	h := n.Stats.HashmapStats
	if !h.Shuffle {
		return len(n.RuntimeFilterBuildList) == 0 && len(n.RuntimeFilterProbeList) == 0
	}
	if n.NodeId < 0 || int(n.NodeId) >= len(q.Nodes) || q.Nodes[n.NodeId] != n ||
		n.JoinType != plan.Node_INNER || h.ShuffleMethod != plan.ShuffleMethod_Normal ||
		(h.ShuffleType != plan.ShuffleType_Hash && h.ShuffleType != plan.ShuffleType_Range) ||
		(h.ShuffleTypeForMultiCN != plan.ShuffleTypeForMultiCN_Simple && h.ShuffleTypeForMultiCN != plan.ShuffleTypeForMultiCN_Hybrid) ||
		len(n.RuntimeFilterBuildList) != 1 || len(n.RuntimeFilterProbeList) != 1 {
		return false
	}
	tag := n.RuntimeFilterBuildList[0].GetTag()
	ready := &plan.RuntimeFilterSpec{Tag: tag}
	return tag > 0 && c.joinRequirements != nil && c.joinRequirements.tagUses[tag] == 2 &&
		!c.joinRequirements.reused[n.NodeId] && proto.Equal(n.RuntimeFilterBuildList[0], ready) &&
		proto.Equal(n.RuntimeFilterProbeList[0], ready)
}

// chooseJoinDelivery ranks only the deliveries supported by these scopes.
// Until the winner is known no candidate owns a receiver or a message.
func (c *Compile) chooseJoinDelivery(ref physicalJoinChoice, left, right *plan.Node, probe, build []*Scope) physicalJoinChoice {
	n, q := ref.node, c.pn.GetQuery()
	if c.execType != plan2.ExecTypeAP_MULTICN || c.isPrepare || c.proc == nil ||
		left == nil || right == nil || len(c.cnList) < 2 || c.sequencePublications[n.NodeId] {
		return ref
	}
	workers := c.cnList
	if ref.shuffle != nil {
		workers = ref.shuffle.nodes
		if len(workers) != len(c.cnList) || ref.shuffle.attachRemoteSources || n.Stats.Dop <= 0 ||
			int(n.Stats.Dop) > math.MaxInt32/len(workers) {
			return ref
		}
	} else if len(probe) < 2 || !c.joinInputsOnCoordinator(nil, build) {
		// Only a finished local build can be sent without an extra
		// cross-CN relay in the classic broadcast implementation.
		return ref
	}
	if !c.canChooseJoinDelivery(q, n) {
		return ref
	}
	// The equality check orients its operands in place. Price and lower
	// the same oriented keys, never write through a shared expression.
	n = joinWithPrivateConditions(n)
	for _, e := range n.OnList {
		args := e.GetF().GetArgs()
		if len(args) != 2 || args[0].GetCol() == nil || args[1].GetCol() == nil || !plan2.IsEquiJoinCondition(e) {
			return ref
		}
	}
	local := c.currentCNWorker().ID
	coordinator, ok := c.coordinatorQueryWorker()
	if !ok || local == "" || coordinator.Id != local {
		return ref
	}
	po, pok := stageOwners(probe, workers)
	bo, bok := stageOwners(build, workers)
	if !pok || !bok {
		return ref
	}
	limit := physical.Known(float64(c.localQueryRemaining()))
	if limit.Value == 0 {
		return ref
	}
	r := priceJoin(q, left, right)
	incumbent := ref.delivery()
	owners := len(po)
	var route shuffleRoute
	if ref.shuffle == nil {
		if owners != len(probe) || !po[local] || !bo[local] || colocatedProbe(probe, build[0]) == nil {
			return ref
		}
	} else {
		owners = len(workers)
		r.lanes = int(n.Stats.Dop)
		for _, w := range workers {
			if w.Id == "" || w.Mcpu <= 0 || slices.Contains(r.owners, w.Id) {
				return ref
			}
			r.owners = append(r.owners, w.Id)
		}
		keys := joinRangeKeys(q, n, left, right, probe, build, workers)
		route = r.chooseKey(q, n, keys, limit)
		if !route.cost.Remote.Dense.Known ||
			(!route.probe.UsesRangeScenario && len(po) > 1 && !objectHashInput(probe, workers)) {
			return ref
		}
		// Lost build locality must not invent savings. Give an incumbent
		// shuffle free build delivery; charge a challenger a full transfer.
		if !route.build.UsesRangeScenario && len(bo) > 1 && !objectHashInput(build, workers) {
			share := 0.0
			if incumbent != physical.Shuffle {
				share = 1
			}
			route.cost = r.Shuffle(route.probe.RemoteFraction, share, route.cost.Resident)
		}
	}
	offers := r.deliveries(incumbent, owners, po, bo, coordinator)
	offers[physical.Shuffle] = route.cost
	winner := offers.Choose(incumbent, limit)
	if winner == incumbent && (winner != physical.Shuffle || route.node == n) {
		return ref
	}
	if winner == physical.Shuffle {
		n = route.node
	}
	return c.withDelivery(ref, n, winner, coordinator, probe)
}

func (ref physicalJoinChoice) delivery() physical.JoinDistribution {
	if ref.gather {
		return physical.Gather
	}
	if ref.shuffle != nil && ref.shuffle.layout.routing == plan.ShuffleTypeForMultiCN_Simple {
		return physical.Shuffle
	}
	return physical.Broadcast
}

// Only the winning delivery gets an execution layout. Its private metadata
// and dispatch must agree; never rewrite the logical shuffle flag or key.
func (c *Compile) withDelivery(ref physicalJoinChoice, n *plan.Node, winner physical.JoinDistribution, coordinator engine.Node, probe []*Scope) physicalJoinChoice {
	ref.node, ref.gather = n, winner == physical.Gather
	if ref.shuffle == nil {
		return ref
	}
	targets := ref.shuffle.nodes
	stats, h := *n.Stats, *n.Stats.HashmapStats
	h.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Simple
	switch winner {
	case physical.Broadcast:
		h.ShuffleTypeForMultiCN = plan.ShuffleTypeForMultiCN_Hybrid
	case physical.Gather:
		targets = engine.Nodes{coordinator}
	}
	n.Stats, stats.HashmapStats = &stats, &h
	ref.shuffle = c.distributedJoinPlacement(n, probe, targets, false, true)
	return ref
}

// Both the direct and partitioned implementations can send a build or
// collect inputs. Do not add copies on idle workers, or invent local lanes.
func (r joinPricing) deliveries(incumbent physical.JoinDistribution, owners int, probe, build map[string]bool, coordinator engine.Node) physical.JoinAlternatives {
	var offers physical.JoinAlternatives
	resident := r.resident(1 / float64(r.lanes))
	// An existing hybrid may already send to idle workers. Count those
	// copies when considering removing them, but never introduce them.
	if incumbent == physical.Broadcast || len(probe) == owners {
		offers[physical.Broadcast] = r.Broadcast(owners, resident)
	}
	if r.lanes <= coordinator.Mcpu {
		offers[physical.Gather] = r.Gather(remoteShare(probe, coordinator.Id), remoteShare(build, coordinator.Id), resident)
	}
	return offers
}
