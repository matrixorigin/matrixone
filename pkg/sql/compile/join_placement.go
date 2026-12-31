// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// Use the same force-one-CN decision before and during probe compilation:
// build placement must follow the final probe owner, not the original scans.
func broadcastJoinForcesOneCN(node *plan.Node, isEq bool) bool {
	switch node.JoinType {
	case plan.Node_OUTER, plan.Node_DEDUP:
		return true
	case plan.Node_LEFT, plan.Node_RIGHT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE:
		return isEq && node.IsRightJoin
	default:
		return false
	}
}

// CN ownership, not local worker count, determines colocation. This differs
// from scopesRunOnCoordinator, which requires one single-worker pipeline.
func (c *Compile) joinInputsOnCoordinator(probe, build []*Scope) bool {
	for _, scopes := range [2][]*Scope{probe, build} {
		for _, scope := range scopes {
			if !sameExecutionAddr(scope.NodeInfo.Addr, c.addr) {
				return false
			}
		}
	}
	return true
}

// Do not move a coordinator Window. A distributed shuffle can consume
// windows already running on their complete partition owners.
func (c *Compile) joinNeedsLocalWindow(h *plan.HashMapStats, probe, build []*Scope, localInputs bool, p, b inputDependencies) bool {
	if !h.Shuffle && localInputs {
		return false
	}
	if localInputs && len(c.cnList) == 1 && sameExecutionAddr(c.cnList[0].Addr, c.addr) {
		// A coordinator-only shuffle never encodes the Window tree. Keep the
		// selected hash-join topology instead of silently forcing broadcast.
		// A CN-pinned source can add another receiver to shuffleJoinStageNodes;
		// retain the old fallback when that owner is not the coordinator.
		return p.pinnedRemote || b.pinnedRemote
	}
	if !localInputs && c.distributedWindowOwners() {
		// A normal exchange will route both sides anew. Do not require
		// matching keys or DOP, or treat this as permission to reuse.
		if h.Shuffle && h.ShuffleMethod == plan.ShuffleMethod_Normal &&
			h.ShuffleTypeForMultiCN == plan.ShuffleTypeForMultiCN_Simple &&
			deliveredLanes(probe, c.cnList).perWorker > 0 &&
			deliveredLanes(build, c.cnList).perWorker > 0 {
			return p.pinned != nil || b.pinned != nil
		}
	}
	return true
}

// The coordinator may be outside the selected worker set. Do not expand that
// set just because a local-only operator has already produced some rows there.
func (c *Compile) coordinatorQueryWorker() (engine.Node, bool) {
	if c.addr != "" {
		for _, worker := range c.cnList {
			if sameExecutionAddr(worker.Addr, c.addr) {
				return worker, true
			}
		}
	}
	return engine.Node{}, false
}

// Request independent streams only from immediate children. The actual
// placement still depends on the owner and dependencies of both inputs.
func (c *Compile) localRepartitionBuckets(node *plan.Node) int {
	if len(c.cnList) < 2 || c.execType != plan2.ExecTypeAP_MULTICN || c.isPrepare ||
		node.Stats == nil || node.Stats.HashmapStats == nil || !node.Stats.HashmapStats.Shuffle ||
		node.Stats.Dop <= 1 || node.Stats.HashmapStats.ShuffleMethod != plan.ShuffleMethod_Normal ||
		c.pn.GetQuery() == nil || c.pn.GetQuery().StmtType != plan.Query_SELECT {
		return 0
	}
	switch node.JoinType {
	case plan.Node_INNER, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_OUTER, plan.Node_SEMI, plan.Node_ANTI:
	default:
		return 0
	}
	worker, ok := c.coordinatorQueryWorker()
	if !ok || int(node.Stats.Dop) > worker.Mcpu || c.requiresCoordinator(node) ||
		hasODKUParentLookup(node) || containsStatementInvariantDiagnosticInList(c.proc, node.OnList) {
		return 0
	}
	return int(node.Stats.Dop)
}

func (c *Compile) localShuffleInput(scopes []*Scope, buckets int) bool {
	if len(scopes) == 1 {
		return c.scopesRunOnCoordinator(scopes)
	}
	if len(scopes) == 0 || len(scopes) > buckets {
		return false
	}
	for _, s := range scopes {
		if s == nil || s.IsEnd || s.IsRemote || s.HasPartialResults ||
			s.NodeInfo.Mcpu != 1 || !sameExecutionAddr(s.NodeInfo.Addr, c.addr) || s.RootOp == nil {
			return false
		}
		op := s.RootOp
		if op.OpType() == vm.Projection && op.GetOperatorBase().NumChildren() == 1 {
			op = op.GetOperatorBase().GetChildren(0)
		}
		if op.OpType() != vm.Window {
			return false
		}
	}
	return true
}

// shuffleReceivers keeps the SINK_SCAN producer on its owning CN while
// allowing the shuffle receivers to use every query worker. SINK_SCAN consumes
// an in-process PipelineEdge created for another query step, so its scope cannot
// be serialized to a remote CN. Including its owning CN in the receiver set lets
// attachShuffleDispatchSource keep that scope local; the following dispatch can
// still send buckets to hashbuild receivers on the other query workers.
func (c *Compile) shuffleReceivers(probeScopes, buildScopes []*Scope, pinned *engine.Node) (engine.Nodes, bool) {
	stageNodes := c.queryWorkerStageNodes()
	if pinned != nil {
		stageNode := *pinned
		if stageNode.Addr == "" {
			stageNode = c.materializeScheduledWorker(c.currentCNWorker())
		}
		stageNodes = appendStageNode(stageNodes, stageNode)
	}
	if len(stageNodes) == 0 {
		return stageNodes, pinned != nil
	}
	workers := len(stageNodes)
	stageNodes = appendInputNodes(stageNodes, probeScopes, buildScopes)
	return stageNodes, pinned != nil || len(stageNodes) > workers
}

// Input fan-in is independent of the layout's probe reuse and NULL routing.
type shuffleInputMode uint8

const (
	mergeShuffleInputs shuffleInputMode = iota // merge each input that needs routing
	keepLocalStreams                           // route both without a local fan-in
	packedLocalShuffle                         // use the local shared pool
)

type shuffleJoinPlacement struct {
	nodes               engine.Nodes
	layout              joinShuffleLayout
	inputs              shuffleInputMode
	attachRemoteSources bool
}

func (c *Compile) distributedJoinPlacement(node *plan.Node, probe []*Scope, targets engine.Nodes, attachRemote, logicalLeft bool) *shuffleJoinPlacement {
	return &shuffleJoinPlacement{
		nodes: targets, attachRemoteSources: attachRemote,
		layout: c.planJoinShuffle(node, logicalLeft, probe, targets),
	}
}

// Fix the receiver set before comparing routes. No operators or receivers
// are created until the join is lowered.
func (c *Compile) planShuffleJoin(
	node, left, right *plan.Node, leftscopes, rightscopes []*Scope,
	pinned *engine.Node, asofBuildLeft bool,
) *shuffleJoinPlacement {
	stageNodes, hasLocalDependency := c.shuffleReceivers(leftscopes, rightscopes, pinned)
	attachRemoteSources := hasLocalDependency
	if c.requiresCoordinator(node) {
		// ensureCoordinatorOnlyFunctions moved both inputs to the coordinator.
		// Receivers on other CNs would evaluate FOUND_ROWS() or user-level
		// locks in a rebuilt session that lacks their state. Keep every bucket
		// on the coordinator. A SINK_SCAN input still rules out local shuffle.
		stageNodes = c.coordinatorStageNodes()
		hasLocalDependency = pinned != nil
		attachRemoteSources = true
	}
	// Local shuffle appends the build to the physical probe's PreScopes.
	// A lazy UNION ALL starts only its own branches, so the build needs
	// a separate shuffle receiver to start it.
	probeScopes := leftscopes
	if asofBuildLeft {
		probeScopes = rightscopes
	}
	dop := node.Stats.Dop
	packed := !hasLocalDependency && dop > 0 && left.GetStats().GetDop() == dop && right.GetStats().GetDop() == dop &&
		len(stageNodes) == 1 && len(leftscopes) == 1 && len(rightscopes) == 1 &&
		!probeScopes[0].LazyPreScopes &&
		sameExecutionNode(leftscopes[0].NodeInfo, rightscopes[0].NodeInfo) &&
		leftscopes[0].NodeInfo.Mcpu == int(dop) && rightscopes[0].NodeInfo.Mcpu == int(dop)
	if packed {
		return &shuffleJoinPlacement{nodes: stageNodes, inputs: packedLocalShuffle}
	}
	if len(stageNodes) == 0 {
		stageNodes = c.shuffleStageNodes(probeScopes)
	}
	return c.distributedJoinPlacement(node, probeScopes, stageNodes, attachRemoteSources, !asofBuildLeft)
}

// Local Window pipelines need no remote encoding. Keep the original
// fallback for remote or pinned inputs and for existing shuffle reuse.
func (c *Compile) coordinatorWindowShuffle(node *plan.Node, probe, build []*Scope) (engine.Node, bool) {
	if len(c.cnList) < 2 || !node.Stats.HashmapStats.Shuffle ||
		node.Stats.Dop <= 1 || node.Stats.HashmapStats.ShuffleMethod != plan.ShuffleMethod_Normal {
		return engine.Node{}, false
	}
	buckets := 0
	if len(probe) > 1 || len(build) > 1 {
		buckets = c.localRepartitionBuckets(node)
	}
	if !c.localShuffleInput(probe, buckets) || !c.localShuffleInput(build, buckets) {
		return engine.Node{}, false
	}
	worker, ok := c.coordinatorQueryWorker()
	return worker, ok && int(node.Stats.Dop) <= worker.Mcpu
}

// Selection checks the same direct attachment that lowering will use.
func colocatedProbe(probes []*Scope, build *Scope) *Scope {
	for _, probe := range probes {
		if sameExecutionNode(probe.NodeInfo, build.NodeInfo) {
			return probe
		}
	}
	return nil
}

// JoinMap is a process-local dependency, not a remotely transported result.
// With a single probe, a remote build on another CN cannot publish its map to
// that probe. Merge batches first and construct both join operators locally.
// Local SINK_SCAN/foreign inputs must also stay with their owning process;
// attaching such a build below a remote probe does not relocate that state.
// Shuffle has its own owner-aware stage placement and does not use this path.
func (c *Compile) colocateBroadcastJoinInputs(probe, build []*Scope, hasLocalInput bool) ([]*Scope, []*Scope) {
	// Preserve already-local parallel pipelines and their probe fanout.
	if c.joinInputsOnCoordinator(probe, build) {
		return probe, build
	}
	remoteBuildMismatch := len(probe) == 1 && c.IsSingleScope(build) &&
		build[0].Magic == Remote && !sameExecutionNode(probe[0].NodeInfo, build[0].NodeInfo)
	if !hasLocalInput && !remoteBuildMismatch {
		return probe, build
	}
	if !c.scopesRunOnCoordinator(probe) {
		probe = []*Scope{c.newMergeScope(probe)}
	}
	if !c.scopesRunOnCoordinator(build) {
		build = []*Scope{c.newMergeScope(build)}
	}
	return probe, build
}

// Choose a home for Dispatch before its producer counts and receiver routes
// are wired. A Merge executes with its parent, so the owner must be a probe on
// the chosen CN or the coordinator's producer region.
func (c *Compile) multiProbeBroadcastBuild(probes, inputs []*Scope, skipMergeSmallBatches bool) (anchor, source *Scope) {
	coordinator := toEngineNode(c.currentCNWorker())
	keepOnCoordinator := false
	for _, input := range inputs {
		if input.Magic != Remote || input.NodeInfo.Addr == "" ||
			input.ipAddrMatch(c.addr) && (len(input.PreScopes) > 0 || input.IsTbFunc && input.NodeInfo.Mcpu > 1) {
			// A coordinator-local pipeline or its existing receivers must
			// stay on the process that owns them.
			keepOnCoordinator = true
		}
		if input.NodeInfo.Addr == "" {
			input.NodeInfo.Addr = c.addr
		}
	}
	for _, probe := range probes {
		if probe.NodeInfo.Addr == "" {
			probe.NodeInfo.Addr = c.addr
		}
	}

	for _, probe := range probes {
		if probe.ipAddrMatch(c.addr) {
			anchor = probe
			break
		}
	}
	if len(inputs) == 1 && inputs[0].NodeInfo.Mcpu == 1 {
		source = inputs[0]
		if owner := colocatedProbe(probes, source); owner != nil {
			return owner, source
		}
		if keepOnCoordinator && source.ipAddrMatch(c.addr) {
			return nil, source
		}
	}

	owner := coordinator
	if anchor == nil && !keepOnCoordinator {
		anchor = probes[0]
		owner = anchor.NodeInfo
	}
	inputs = c.mergeShuffleScopesIfNeeded(inputs, false)
	source = c.newMergeScopeOnNode(inputs, owner)
	// Build reads the entire input, so collecting small batches cannot
	// delay output rows.
	if !skipMergeSmallBatches {
		mergeSmallInputBatches(source)
	}
	return anchor, source
}
