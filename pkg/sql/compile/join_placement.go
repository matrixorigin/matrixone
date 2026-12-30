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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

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

// joinInputsOnCoordinator checks CN ownership, not local parallelism.
func (c *Compile) joinInputsOnCoordinator(probe, build []*Scope) bool {
	for _, scopes := range [2][]*Scope{probe, build} {
		for _, scope := range scopes {
			if !scope.ipAddrMatch(c.addr) {
				return false
			}
		}
	}
	return true
}

func (c *Compile) singleCoordinatorInput(scopes []*Scope) []*Scope {
	if len(scopes) == 1 && scopes[0].NodeInfo.Mcpu == 1 && scopes[0].ipAddrMatch(c.addr) {
		return scopes
	}
	return []*Scope{c.newMergeScope(scopes)}
}

// WINDOW has no remote instruction encoding. Its scope must stay on the CN
// where compileWin placed it; its output batches can be sent to other CNs.
func scopesContainWindow(inputs ...[]*Scope) bool {
	for _, scopes := range inputs {
		for _, scope := range scopes {
			if walkScopeTree(scope, func(s *Scope) bool {
				found := false
				if s.RootOp != nil {
					_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
						found = found || op.OpType() == vm.Window
						return nil
					})
				}
				return found
			}) {
				return true
			}
		}
	}
	return false
}

func broadcastInputNeedsCoordinator(inputs ...[]*Scope) bool {
	_, hasSink := sinkScanDependencyNode(inputs...)
	return hasSink || scopesContainWindow(inputs...)
}

// A single probe does not imply that its build publishes to the same
// MessageBoard. Likewise, a SINK_SCAN or foreign scan cannot follow a remote
// probe: its input is process-local. Keep the join on the coordinator but
// continue to send ordinary remote scan batches through their Merge edges.
// Shuffle already has its own owner-aware placement.
func (c *Compile) colocateBroadcastJoinInputs(probe, build []*Scope) ([]*Scope, []*Scope) {
	if c.joinInputsOnCoordinator(probe, build) {
		return probe, build
	}
	remoteBuildMismatch := len(probe) == 1 && c.IsSingleScope(build) &&
		build[0].Magic == Remote && !sameExecutionNode(probe[0].NodeInfo, build[0].NodeInfo)
	if !remoteBuildMismatch && !broadcastInputNeedsCoordinator(probe, build) {
		return probe, build
	}
	return c.singleCoordinatorInput(probe), c.singleCoordinatorInput(build)
}

// Multi-probe broadcast dispatches build batches to a HashBuild on each probe
// CN. Build scopes with coordinator-local execution or dependencies need a
// coordinator probe to host them.
func (c *Compile) placeMultiProbeBroadcastBuild(probe, build []*Scope) ([]*Scope, []*Scope) {
	if c.joinInputsOnCoordinator(probe, build) {
		return probe, build
	}
	if !broadcastInputNeedsCoordinator(build) {
		return probe, build
	}
	build = c.singleCoordinatorInput(build)
	for _, p := range probe {
		if sameExecutionNode(p.NodeInfo, build[0].NodeInfo) {
			// compileBuildSideForBroadcastJoin attaches to this probe, even
			// if it isn't the first one. Other CNs keep their own JoinMaps.
			return probe, build
		}
	}
	return c.singleCoordinatorInput(probe), build
}

func (c *Compile) multiProbeBroadcastBuildNeedsCoordinator(build []*Scope) bool {
	for _, scope := range build {
		// Existing local scopes have edges and operator state tied to the
		// coordinator. A Merge child runs wherever its parent runs.
		// Parallel table functions also have locally configured worker state
		// that RemoteRun does not encode.
		if scope.Magic != Remote || scope.NodeInfo.Addr == "" ||
			scope.IsTbFunc && scope.NodeInfo.Mcpu > 1 && scope.ipAddrMatch(c.addr) {
			return true
		}
	}
	return false
}

// Choose the host before wiring the Merge and Dispatch. Local inputs contribute
// one terminal per parallel pipeline; a RemoteRun bridge contributes one.
func (c *Compile) multiProbeBroadcastBuild(probe, build []*Scope) (host, source *Scope) {
	keepOnCoordinator := c.multiProbeBroadcastBuildNeedsCoordinator(build)
	if keepOnCoordinator {
		for _, scope := range build {
			if scope.NodeInfo.Addr == "" {
				scope.NodeInfo.Addr = c.addr
			}
		}
		build = c.singleCoordinatorInput(build)
	}

	if len(build) == 1 && build[0].NodeInfo.Mcpu == 1 {
		for _, p := range probe {
			if sameExecutionNode(p.NodeInfo, build[0].NodeInfo) {
				return p, build[0]
			}
		}
		if keepOnCoordinator {
			return nil, build[0]
		}
	}

	host = probe[0]
	coordinator := toEngineNode(c.currentCNWorker())
	for _, p := range probe {
		if sameExecutionNode(p.NodeInfo, coordinator) {
			host = p
			break
		}
	}
	build = c.mergeShuffleScopesIfNeeded(build, false)
	return host, c.newMergeScopeOnNode(build, host.NodeInfo)
}

// These sources feed the probes through Dispatch, so they must stay out of the
// result scopes while upper operators are being compiled. Once the step is
// complete, attach to its coordinator root when it has one. A step with
// multiple output roots runs the source alongside them.
func (c *Compile) attachCoordinatorBroadcastBuilds(scopes []*Scope) []*Scope {
	builds := c.coordinatorBroadcastBuilds
	c.coordinatorBroadcastBuilds = nil
	if len(builds) == 0 {
		return scopes
	}
	if len(scopes) == 1 && scopes[0].ipAddrMatch(c.addr) {
		root := scopes[0]
		switch root.Magic {
		case Merge, MergeInsert, MergeDelete, Remote:
			root.PreScopes = append(root.PreScopes, builds...)
			return scopes
		}
	}
	return append(scopes, builds...)
}
