// Copyright 2026 Matrix Origin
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

package compile

import (
	"fmt"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/apply"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexbuild"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// runtimeFilterTopology is built after physical scopes have been constructed
// and before any local or remote pipeline starts. Runtime-filter messages are
// current-CN only. Local right-SINGLE filters therefore require one producer
// for the whole tag. Scalar-predicate filters may have one complete producer on
// each execution CN, provided every consumer has exactly one colocated producer.
type runtimeFilterTopology struct {
	producers map[int32][]*Scope
	consumers map[int32][]*Scope
	// applyConsumers are the consumers whose APPLY searches a vector index per
	// provider row with the tag's membership.
	applyConsumers map[int32]map[*Scope]struct{}
}

func nodeHasLocalRuntimeFilter(node *plan.Node) bool {
	if node == nil || node.NodeType != plan.Node_JOIN ||
		(node.JoinType != plan.Node_SINGLE && node.JoinType != plan.Node_SEMI) {
		return false
	}

	for _, spec := range node.RuntimeFilterBuildList {
		if node.JoinType == plan.Node_SEMI && (spec == nil || !spec.MustApply || !spec.UseMembershipFilter) {
			continue
		}
		if isLocalRuntimeFilterSpec(node, spec) {
			return true
		}
	}
	return false
}

func isLocalRuntimeFilterSpec(node *plan.Node, spec *plan.RuntimeFilterSpec) bool {
	if node == nil || spec == nil || spec.Tag <= 0 {
		return false
	}
	if spec.ScalarPredicate || (spec.MustApply && spec.UseMembershipFilter) {
		return true
	}
	if node.JoinType == plan.Node_INDEX {
		return spec.Expr != nil || spec.BuildExpr != nil
	}
	// Phase-1 right-SINGLE uses exact IN. Shuffle PASS specs have no
	// expression and do not participate in this local delivery contract.
	shuffled := node.Stats != nil && node.Stats.HashmapStats != nil &&
		node.Stats.HashmapStats.Shuffle
	return node.IsRightJoin && !shuffled &&
		(spec.Expr != nil || spec.BuildExpr != nil)
}

func localRuntimeFilterTags(qry *plan.Query, compiledNodeIDs []int32) []int32 {
	if qry == nil || len(compiledNodeIDs) == 0 {
		return nil
	}

	_, _, _, qualifiedIVF := plan2.RequiredIVFPlacement(qry)
	var tags []int32
	for _, nodeID := range compiledNodeIDs {
		if nodeID < 0 || int(nodeID) >= len(qry.Nodes) {
			continue
		}
		node := qry.Nodes[nodeID]
		if !nodeHasLocalRuntimeFilter(node) && !(qualifiedIVF && node != nil && node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_INDEX) {
			continue
		}
		for _, spec := range node.RuntimeFilterBuildList {
			if isLocalRuntimeFilterSpec(node, spec) {
				tags = append(tags, spec.Tag)
			}
		}
	}
	if len(tags) < 2 {
		return tags
	}

	sort.Slice(tags, func(i, j int) bool { return tags[i] < tags[j] })
	unique := tags[:1]
	for _, tag := range tags[1:] {
		if tag != unique[len(unique)-1] {
			unique = append(unique, tag)
		}
	}
	return unique
}

func scalarRuntimeFilterTags(qry *plan.Query, compiledNodeIDs []int32) map[int32]struct{} {
	tags := make(map[int32]struct{})
	if qry == nil {
		return tags
	}
	for _, nodeID := range compiledNodeIDs {
		if nodeID < 0 || int(nodeID) >= len(qry.Nodes) {
			continue
		}
		node := qry.Nodes[nodeID]
		if node == nil {
			continue
		}
		for _, spec := range node.RuntimeFilterBuildList {
			if spec != nil && spec.Tag > 0 && spec.ScalarPredicate {
				tags[spec.Tag] = struct{}{}
			}
		}
	}
	return tags
}

func collectRuntimeFilterTopology(roots []*Scope, tags []int32) runtimeFilterTopology {
	topology := runtimeFilterTopology{
		producers:      make(map[int32][]*Scope, len(tags)),
		consumers:      make(map[int32][]*Scope, len(tags)),
		applyConsumers: make(map[int32]map[*Scope]struct{}),
	}
	if len(tags) == 0 {
		return topology
	}

	tracked := make(map[int32]struct{}, len(tags))
	for _, tag := range tags {
		tracked[tag] = struct{}{}
	}

	visited := make(map[*Scope]struct{})
	var walkScope func(*Scope)
	walkScope = func(scope *Scope) {
		if scope == nil {
			return
		}
		if _, ok := visited[scope]; ok {
			return
		}
		visited[scope] = struct{}{}

		if scope.DataSource != nil {
			seenConsumerTags := make(map[int32]struct{})
			addConsumerSpecs := func(specs []*plan.RuntimeFilterSpec) {
				for _, spec := range specs {
					if spec == nil {
						continue
					}
					if _, ok := tracked[spec.Tag]; !ok {
						continue
					}
					if _, duplicate := seenConsumerTags[spec.Tag]; duplicate {
						continue
					}
					seenConsumerTags[spec.Tag] = struct{}{}
					topology.consumers[spec.Tag] = append(topology.consumers[spec.Tag], scope)
				}
			}
			addConsumerSpecs(scope.DataSource.RuntimeFilterSpecs)
			if scope.DataSource.node != nil {
				addConsumerSpecs(scope.DataSource.node.RuntimeFilterProbeList)
			}
		}

		_ = vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
			var spec *plan.RuntimeFilterSpec
			switch build := op.(type) {
			case *hashbuild.HashBuild:
				spec = build.RuntimeFilterSpec
			case *indexbuild.IndexBuild:
				spec = build.RuntimeFilterSpec
			case *apply.Apply:
				if consumer := build.MembershipSpec; consumer != nil {
					if _, ok := tracked[consumer.Tag]; ok {
						if topology.applyConsumers[consumer.Tag] == nil {
							topology.applyConsumers[consumer.Tag] = make(map[*Scope]struct{})
						}
						if _, duplicate := topology.applyConsumers[consumer.Tag][scope]; !duplicate {
							topology.applyConsumers[consumer.Tag][scope] = struct{}{}
							topology.consumers[consumer.Tag] = append(topology.consumers[consumer.Tag], scope)
						}
					}
				}
				return nil
			}
			if spec == nil {
				return nil
			}
			tag := spec.Tag
			if _, ok := tracked[tag]; ok {
				// ParallelRun clones the complete operator tree of a table-scan
				// pipeline. Count the HashBuild instances which will exist at run
				// time, not just the pre-expansion Scope visible during compile.
				multiplicity := 1
				if scope.NodeInfo.Mcpu > 1 && scope.isTableScan() {
					multiplicity = scope.NodeInfo.Mcpu
				}
				for range multiplicity {
					topology.producers[tag] = append(topology.producers[tag], scope)
				}
			}
			return nil
		})

		for _, preScope := range scope.PreScopes {
			walkScope(preScope)
		}
	}

	for _, root := range roots {
		walkScope(root)
	}
	return topology
}

// A complete broadcast build must still supply its local join even when no
// scan on that CN consumes its optional scalar predicate. Bind only the
// publication to the set of actual scan owners, before strict validation.
func (c *Compile) placeScalarPublishers(tag int32, topology runtimeFilterTopology, owners map[*Scope]string) {
	producers, consumers := topology.producers[tag], topology.consumers[tag]
	if len(producers) < 2 || len(consumers) == 0 || owners == nil {
		return
	}
	publishers := make(map[string]*hashbuild.HashBuild, len(producers))
	for _, scope := range producers {
		owner := owners[scope]
		b := c.completeFilterPublisher(scope, tag)
		if owner == "" || publishers[owner] != nil || b == nil ||
			!b.RuntimeFilterSpec.ScalarPredicate || b.RuntimeFilterSpec.MustApply {
			return
		}
		publishers[owner] = b
	}
	for _, scan := range consumers {
		owner := owners[scan]
		if _, ok := publishers[owner]; !ok {
			return
		}
		publishers[owner] = nil // keep this publisher, even for multiple scans
	}
	kept := producers[:0]
	for _, scope := range producers {
		if unused := publishers[owners[scope]]; unused != nil {
			unused.RuntimeFilterSpec = nil
		} else {
			kept = append(kept, scope)
		}
	}
	topology.producers[tag] = kept
}

func (c *Compile) validateLocalRuntimeFilterTopology(qry *plan.Query, roots []*Scope) error {
	compiledNodeIDs := c.compiledLocalRuntimeFilterNodes
	tags := localRuntimeFilterTags(qry, compiledNodeIDs)
	if len(tags) == 0 {
		return nil
	}

	topology := collectRuntimeFilterTopology(roots, tags)
	scalarTags := scalarRuntimeFilterTags(qry, compiledNodeIDs)
	var owners map[*Scope]string
	if len(scalarTags) != 0 && c.execType == plan2.ExecTypeAP_MULTICN {
		owners, _ = c.runtimeFilterBoardOwners(roots)
	}
	for _, tag := range tags {
		required := false
		for _, id := range compiledNodeIDs {
			if id < 0 || int(id) >= len(qry.Nodes) {
				continue
			}
			for _, spec := range qry.Nodes[id].GetRuntimeFilterBuildList() {
				required = required || (spec != nil && spec.Tag == tag && spec.MustApply && spec.UseMembershipFilter)
			}
		}
		if required {
			if err := requiredIVFTopologyError(tag, topology, roots); err != nil {
				return err
			}
			continue
		}
		_, scalar := scalarTags[tag]
		if scalar {
			c.placeScalarPublishers(tag, topology, owners)
		}
		if err := localRuntimeFilterTopologyError(tag, topology, scalar); err != nil {
			if scalar {
				disableOptionalRuntimeFilter(tag, topology)
				continue
			}
			return err
		}
	}
	return nil
}

func localRuntimeFilterTopologyError(
	tag int32,
	topology runtimeFilterTopology,
	allowOneProducerPerCN bool,
) error {
	producers := topology.producers[tag]
	consumers := topology.consumers[tag]
	if len(consumers) == 0 {
		return moerr.NewInternalErrorNoCtxf(
			"invalid local runtime-filter topology: tag %d has no scan consumer", tag)
	}
	if len(producers) == 0 {
		return moerr.NewInternalErrorNoCtxf(
			"invalid local runtime-filter topology: tag %d has no producer", tag)
	}
	if allowOneProducerPerCN {
		return perCNLocalRuntimeFilterTopologyError(tag, producers, consumers)
	}
	if len(producers) != 1 {
		return moerr.NewInternalErrorNoCtxf(
			"invalid local runtime-filter topology: tag %d has %d producers; expected exactly one colocated producer: %s",
			tag, len(producers), runtimeFilterScopeAddresses(producers))
	}

	producer := producers[0]
	for _, consumer := range consumers {
		if !sameRuntimeFilterExecutionNode(consumer.NodeInfo, producer.NodeInfo) {
			return moerr.NewInternalErrorNoCtxf(
				"invalid local runtime-filter topology: tag %d consumer %s cannot reach colocated producer %s",
				tag,
				runtimeFilterScopeAddress(consumer),
				runtimeFilterScopeAddress(producer))
		}
	}
	return nil
}

func perCNLocalRuntimeFilterTopologyError(
	tag int32,
	producers []*Scope,
	consumers []*Scope,
) error {
	for _, consumer := range consumers {
		colocated := 0
		for _, producer := range producers {
			if sameRuntimeFilterExecutionNode(consumer.NodeInfo, producer.NodeInfo) {
				colocated++
			}
		}
		if colocated != 1 {
			return moerr.NewInternalErrorNoCtxf(
				"invalid local runtime-filter topology: tag %d consumer %s has %d colocated producers; expected exactly one: %s",
				tag,
				runtimeFilterScopeAddress(consumer),
				colocated,
				runtimeFilterScopeAddresses(producers))
		}
	}

	for _, producer := range producers {
		colocated := false
		for _, consumer := range consumers {
			if sameRuntimeFilterExecutionNode(consumer.NodeInfo, producer.NodeInfo) {
				colocated = true
				break
			}
		}
		if !colocated {
			return moerr.NewInternalErrorNoCtxf(
				"invalid local runtime-filter topology: tag %d producer %s has no colocated scan consumer",
				tag,
				runtimeFilterScopeAddress(producer))
		}
	}
	return nil
}

// Broadcast placement can gather a join on the coordinator while its table
// scans remain distributed (for example, when the build reads a materialized
// CTE). The logical filter then has no publisher on some scan CNs. A scan
// waits for its tag before opening readers, and messages are current-CN only.
// Remove just those optional scan waits; colocated filters and join execution
// remain unchanged. Index, dedup and required filters have separate contracts.
func pruneUnreachableOptionalScanRuntimeFilters(qry *plan.Query, roots []*Scope) {
	if qry == nil {
		return
	}
	scanTags := make(map[int32]bool)
	for _, node := range qry.Nodes {
		if node == nil || node.NodeType != plan.Node_TABLE_SCAN {
			continue
		}
		for _, spec := range node.RuntimeFilterProbeList {
			if spec != nil && spec.Tag > 0 {
				scanTags[spec.Tag] = scanTags[spec.Tag] || spec.MustApply
			}
		}
	}
	if len(scanTags) == 0 {
		return
	}
	var tags []int32
	for _, node := range qry.Nodes {
		if node == nil || node.NodeType != plan.Node_JOIN ||
			node.JoinType == plan.Node_INDEX || node.JoinType == plan.Node_DEDUP {
			continue
		}
		for _, spec := range node.RuntimeFilterBuildList {
			if spec != nil && !spec.MustApply {
				if required, ok := scanTags[spec.Tag]; ok && !required {
					tags = append(tags, spec.Tag)
				}
			}
		}
	}
	topology := collectRuntimeFilterTopology(roots, tags)
	unreachableTags := make(map[int32]struct{})
	for _, tag := range tags {
		for _, consumer := range topology.consumers[tag] {
			reachable := false
			for _, producer := range topology.producers[tag] {
				if sameRuntimeFilterExecutionNode(consumer.NodeInfo, producer.NodeInfo) {
					reachable = true
					break
				}
			}
			if !reachable {
				removeRuntimeFilterScanConsumer(consumer, tag)
				unreachableTags[tag] = struct{}{}
			}
		}
	}
	if len(unreachableTags) == 0 {
		return
	}
	// CanSkipProbe is valid only when the membership filter has already
	// removed every non-matching probe row. A remote scan without a colocated
	// producer cannot apply that filter, even though the local hash build still
	// publishes the tag. Keep the SEMI join's exact hash probe in that case.
	visited := make(map[*Scope]struct{})
	var disableSkipProbe func(*Scope)
	disableSkipProbe = func(scope *Scope) {
		if scope == nil {
			return
		}
		if _, seen := visited[scope]; seen {
			return
		}
		visited[scope] = struct{}{}
		if scope.RootOp != nil {
			_ = vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
				join, ok := op.(*hashjoin.HashJoin)
				if !ok || !join.CanSkipProbe {
					return nil
				}
				for _, spec := range join.RuntimeFilterSpecs {
					if spec == nil {
						continue
					}
					if _, unreachable := unreachableTags[spec.Tag]; unreachable {
						join.CanSkipProbe = false
						break
					}
				}
				return nil
			})
		}
		for _, child := range scope.PreScopes {
			disableSkipProbe(child)
		}
	}
	for _, scope := range roots {
		disableSkipProbe(scope)
	}
}

func removeRuntimeFilterScanConsumer(consumer *Scope, tag int32) {
	if consumer == nil || consumer.DataSource == nil {
		return
	}
	withoutTag := func(specs []*plan.RuntimeFilterSpec) []*plan.RuntimeFilterSpec {
		kept := make([]*plan.RuntimeFilterSpec, 0, len(specs))
		for _, spec := range specs {
			if spec == nil || spec.Tag != tag {
				kept = append(kept, spec)
			}
		}
		return kept
	}
	consumer.DataSource.RuntimeFilterSpecs = withoutTag(consumer.DataSource.RuntimeFilterSpecs)
	if node := consumer.DataSource.node; node != nil {
		// Datasource initialization, scan clones and remote serialization
		// read this node again. Keep a per-source copy so they cannot
		// resurrect the disabled consumer, without mutating a reusable plan.
		private := *node
		private.RuntimeFilterProbeList = withoutTag(node.RuntimeFilterProbeList)
		consumer.DataSource.node = &private
	}
}

func disableOptionalRuntimeFilter(tag int32, topology runtimeFilterTopology) {
	// The publisher can be disabled only after removing every scan consumer.
	for _, consumer := range topology.consumers[tag] {
		removeRuntimeFilterScanConsumer(consumer, tag)
	}

	seen := make(map[*Scope]struct{})
	for _, producer := range topology.producers[tag] {
		if producer == nil {
			continue
		}
		if _, ok := seen[producer]; ok {
			continue
		}
		seen[producer] = struct{}{}
		_ = vm.HandleAllOp(producer.RootOp, func(_ vm.Operator, op vm.Operator) error {
			switch build := op.(type) {
			case *hashbuild.HashBuild:
				if build.RuntimeFilterSpec != nil && build.RuntimeFilterSpec.Tag == tag {
					build.RuntimeFilterSpec = nil
				}
			case *indexbuild.IndexBuild:
				if build.RuntimeFilterSpec != nil && build.RuntimeFilterSpec.Tag == tag {
					build.RuntimeFilterSpec = nil
				}
			}
			return nil
		})
	}
}

// requiredApplyTopologyError checks a required membership consumed by APPLY vector
// searches: one complete non-shuffle hash build, and every consumer an APPLY on its CN
// reading its message board.
func requiredApplyTopologyError(tag int32, producers, consumers []*Scope, applies map[*Scope]struct{}) error {
	if len(producers) != 1 || len(applies) != len(consumers) {
		return moerr.NewInternalErrorNoCtxf("required vector membership %d of APPLY needs one producer and only APPLY consumers", tag)
	}
	producer := producers[0]
	validBuild := false
	_ = vm.HandleAllOp(producer.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if build, ok := op.(*hashbuild.HashBuild); ok && !build.IsShuffle && build.RuntimeFilterSpec != nil &&
			build.RuntimeFilterSpec.Tag == tag && build.RuntimeFilterSpec.MustApply && build.RuntimeFilterSpec.UseMembershipFilter {
			validBuild = true
		}
		return nil
	})
	if !validBuild {
		return moerr.NewInternalErrorNoCtxf("required vector membership %d of APPLY must come from a complete non-shuffle hash build", tag)
	}
	for _, consumer := range consumers {
		if !sameRuntimeFilterExecutionNode(consumer.NodeInfo, producer.NodeInfo) ||
			consumer.Proc == nil || producer.Proc == nil || consumer.Proc.GetMessageBoard() == nil ||
			consumer.Proc.GetMessageBoard() != producer.Proc.GetMessageBoard() {
			return moerr.NewInternalErrorNoCtxf("required vector membership %d of APPLY is built outside its consumer's CN", tag)
		}
	}
	return nil
}

func sameRuntimeFilterExecutionNode(left, right engine.Node) bool {
	leftUnspecified := left.Id == "" && left.Addr == ""
	rightUnspecified := right.Id == "" && right.Addr == ""
	if leftUnspecified || rightUnspecified {
		// Standalone scopes may omit CN metadata entirely. A partially specified
		// pair is ambiguous and cannot prove current-CN delivery.
		return leftUnspecified && rightUnspecified
	}
	return sameExecutionNode(left, right)
}

func runtimeFilterScopeAddress(scope *Scope) string {
	if scope == nil {
		return "<nil>"
	}
	if scope.NodeInfo.Id != "" && scope.NodeInfo.Addr != "" {
		return fmt.Sprintf("%s(%s)", scope.NodeInfo.Id, scope.NodeInfo.Addr)
	}
	if scope.NodeInfo.Id != "" {
		return scope.NodeInfo.Id
	}
	if scope.NodeInfo.Addr != "" {
		return scope.NodeInfo.Addr
	}
	return "<local>"
}

func runtimeFilterScopeAddresses(scopes []*Scope) string {
	addresses := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		addresses = append(addresses, runtimeFilterScopeAddress(scope))
	}
	sort.Strings(addresses)
	return fmt.Sprintf("%v", addresses)
}

// Required membership cannot degrade to PASS: every entries shard needs one
// exact producer in its own fragment, fed by the same complete broadcast.
func requiredIVFTopologyError(tag int32, topology runtimeFilterTopology, roots []*Scope) error {
	producers, consumers := topology.producers[tag], topology.consumers[tag]
	if err := perCNLocalRuntimeFilterTopologyError(tag, producers, consumers); err != nil {
		return err
	}
	if applies := topology.applyConsumers[tag]; len(applies) > 0 {
		return requiredApplyTopologyError(tag, producers, consumers, applies)
	}
	if len(producers) == 0 || len(producers) != len(consumers) {
		return moerr.NewInternalErrorNoCtxf("required IVF tag %d needs one producer per reader", tag)
	}
	partitions := make(map[int32]bool)
	for _, consumer := range consumers {
		if consumer.DataSource == nil || !requiredVectorMembership(consumer.DataSource.node) || consumer.NodeInfo.Mcpu != 1 {
			// Local DOP readers share the existing single local producer.
			if len(consumers) == 1 && consumer.NodeInfo.CNCNT <= 1 {
				return nil
			}
			return moerr.NewInternalErrorNoCtx("invalid required IVF reader topology")
		}
		if consumer.NodeInfo.CNCNT <= 1 {
			if len(consumers) == 1 && len(producers) == 1 {
				return nil
			}
			return moerr.NewInternalErrorNoCtx("mixed local and distributed required IVF readers")
		}
		if consumer.NodeInfo.CNCNT != int32(len(consumers)) || consumer.NodeInfo.CNIDX < 0 || consumer.NodeInfo.CNIDX >= consumer.NodeInfo.CNCNT || partitions[consumer.NodeInfo.CNIDX] {
			return moerr.NewInternalErrorNoCtx("incomplete required IVF object partitions")
		}
		partitions[consumer.NodeInfo.CNIDX] = true
		var producer *Scope
		for _, p := range producers {
			if sameRuntimeFilterExecutionNode(p.NodeInfo, consumer.NodeInfo) {
				producer = p
			}
		}
		validBuild := false
		if producer != nil {
			_ = vm.HandleAllOp(producer.RootOp, func(_ vm.Operator, op vm.Operator) error {
				if build, ok := op.(*hashbuild.HashBuild); ok && !build.IsShuffle && build.RuntimeFilterSpec != nil && build.RuntimeFilterSpec.Tag == tag && build.RuntimeFilterSpec.MustApply && build.RuntimeFilterSpec.UseMembershipFilter {
					validBuild = true
				}
				return nil
			})
		}
		if !validBuild {
			return moerr.NewInternalErrorNoCtx("required IVF producer must be a complete non-shuffle hash build")
		}
		if producer == nil || producer.NodeInfo.Mcpu != 1 || consumer.Proc == nil || producer.Proc == nil || consumer.Proc.GetMessageBoard() == nil || consumer.Proc.GetMessageBoard() != producer.Proc.GetMessageBoard() || !ivfFragmentContains(consumer, producer) {
			return moerr.NewInternalErrorNoCtx("required IVF producer is outside the consumer fragment")
		}
	}
	var broadcasts []*dispatch.Dispatch
	invalidSender := false
	visited := make(map[*Scope]bool)
	var walk func(*Scope)
	walk = func(scope *Scope) {
		if scope == nil || visited[scope] {
			return
		}
		visited[scope] = true
		_ = vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
			if connector, ok := op.(*connector.Connector); ok {
				for _, p := range producers {
					if p.Proc != nil && len(p.Proc.Reg.MergeReceivers) == 1 && connector.Reg == p.Proc.Reg.MergeReceivers[0] {
						invalidSender = true
					}
				}
			}
			if d, ok := op.(*dispatch.Dispatch); ok {
				touches := false
				for _, p := range producers {
					touches = touches || ivfDispatchTargetCount(d, p) > 0
				}
				if touches {
					if !ivfBroadcastTargets(d, producers) {
						invalidSender = true
					} else {
						broadcasts = append(broadcasts, d)
					}
				}
			}
			return nil
		})
		for _, child := range scope.PreScopes {
			walk(child)
		}
	}
	for _, root := range roots {
		walk(root)
	}
	if invalidSender || len(broadcasts) != 1 {
		return moerr.NewInternalErrorNoCtx("required IVF needs one complete broadcast to all producers")
	}
	return nil
}

func ivfFragmentContains(consumer, producer *Scope) bool {
	if consumer == producer {
		return true
	}
	for _, child := range consumer.PreScopes {
		if sameRuntimeFilterExecutionNode(child.NodeInfo, consumer.NodeInfo) && ivfFragmentContains(child, producer) {
			return true
		}
	}
	return false
}

func ivfBroadcastTargets(d *dispatch.Dispatch, producers []*Scope) bool {
	if d.FuncId != dispatch.SendToAllFunc && d.FuncId != dispatch.SendToAllLocalFunc {
		return false
	}
	if d.FuncId == dispatch.SendToAllLocalFunc && len(d.RemoteRegs) != 0 {
		return false
	}
	if len(d.LocalRegs)+len(d.RemoteRegs) != len(producers) {
		return false
	}
	for _, p := range producers {
		if p.Proc == nil || len(p.Proc.Reg.MergeReceivers) != 1 || ivfDispatchTargetCount(d, p) != 1 {
			return false
		}
	}
	return true
}

func ivfDispatchTargetCount(d *dispatch.Dispatch, p *Scope) int {
	if p.Proc == nil || len(p.Proc.Reg.MergeReceivers) != 1 {
		return 0
	}
	matches := 0
	for _, reg := range d.LocalRegs {
		if reg == p.Proc.Reg.MergeReceivers[0] {
			matches++
		}
	}
	for _, reg := range d.RemoteRegs {
		for _, receiver := range p.RemoteReceivRegInfos {
			if receiver.Idx == 0 && receiver.Uuid == reg.Uuid && reg.NodeAddr == p.NodeInfo.Addr {
				matches++
			}
		}
	}
	return matches
}
