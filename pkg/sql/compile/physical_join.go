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
	"cmp"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// Decide on complete inputs, before inserting a gather, allocating receivers
// or changing the join's shuffle metadata. A local-only subtree constrains its
// own execution. It need not constrain the delivery of its completed batches.
type physicalJoinChoice struct {
	node      *plan.Node
	gather    bool
	pinned    bool
	buildLeft bool
	shuffle   *shuffleJoinPlacement
}

func (c *Compile) selectPhysicalJoin(node, left, right *plan.Node, probe, build []*Scope) physicalJoinChoice {
	choice := physicalJoinChoice{node: node}
	choice.gather = hasODKUParentLookup(node) || containsStatementInvariantDiagnosticInList(c.proc, node.OnList)
	choice.buildLeft = shouldBuildLeftForAsof(node, left, right)
	local := c.joinInputsOnCoordinator(probe, build)
	h := node.Stats.HashmapStats
	if !choice.buildLeft && (choice.gather || (!h.Shuffle && local)) {
		return choice
	}

	p, b := c.inputDependencies(probe), c.inputDependencies(build)
	source := cmp.Or(p.pinned, b.pinned)
	choice.pinned = source != nil
	recursive := p.recursive || b.recursive
	choice.buildLeft = choice.buildLeft && !recursive
	if choice.gather {
		return choice
	}
	movable := !choice.pinned && !recursive
	if (p.window || b.window) && c.joinNeedsLocalWindow(h, probe, build, local, p, b) {
		if !movable {
			choice.gather = true
			return choice
		}
		if !h.Shuffle {
			choice.gather = p.window || !c.preferCoordinatorBuildDelivery(node, left, right, probe, build)
			return choice
		}
		owner, ok := c.coordinatorWindowShuffle(node, probe, build)
		if !ok {
			choice.gather = true
			return choice
		}
		choice.shuffle = c.distributedJoinPlacement(node, probe, engine.Nodes{owner}, false, !choice.buildLeft)
		choice.shuffle.inputs = keepLocalStreams
	}
	if !h.Shuffle {
		return choice
	}
	if node.JoinType == plan.Node_MARK {
		choice.node = joinWithPrivateConditions(node)
		if !canUseShuffleHashMarkJoinWithInputs(choice.node, left, right) {
			choice.shuffle = nil
			return choice
		}
	}
	if choice.shuffle == nil {
		choice.shuffle = c.planShuffleJoin(node, left, right, probe, build, source, choice.buildLeft)
		if movable && choice.shuffle.inputs == mergeShuffleInputs && !choice.shuffle.layout.reuseProbe {
			choice.node = c.selectRangeShuffleKey(choice.node, left, right, probe, build, choice.shuffle.nodes)
		}
	}
	return choice
}

// Equi-join checks can put the probe operand first. Keep that orientation
// local to the chosen physical operator, even if a candidate is rejected.
func joinWithPrivateConditions(node *plan.Node) *plan.Node {
	clone := *node
	clone.OnList = plan2.DeepCopyExprList(node.OnList)
	return &clone
}

// A coordinator-only producer need not pin its consumers. Existing broadcast
// lowering can attach the producer to the colocated probe and dispatch only
// its output batches. Each probe owner then constructs its own JoinMap.
func (c *Compile) preferCoordinatorBuildDelivery(node, left, right *plan.Node, probe, build []*Scope) bool {
	if c.execType != plan2.ExecTypeAP_MULTICN || c.isPrepare || c.proc == nil ||
		c.pn.GetQuery() == nil || c.pn.GetQuery().StmtType != plan.Query_SELECT ||
		node.IsRightJoin || (node.JoinType != plan.Node_INNER && node.JoinType != plan.Node_SEMI) ||
		node.Stats.HashmapStats.Shuffle || len(node.RuntimeFilterBuildList) != 0 || len(node.RuntimeFilterProbeList) != 0 ||
		len(probe) < 2 || !c.scopesRunOnCoordinator(build) {
		return false
	}
	// Do not replicate expression evaluation or change the ownership of
	// shared builds. IsEquiJoinCondition can reorient its arguments.
	if len(node.OnList) == 0 {
		return false
	}
	for _, expr := range node.OnList {
		args := expr.GetF().GetArgs()
		if len(args) != 2 || args[0].GetCol() == nil || args[1].GetCol() == nil ||
			!plan2.IsEquiJoinCondition(plan2.DeepCopyExpr(expr)) {
			return false
		}
	}
	workers := c.materializeScheduledWorkers(c.scheduledQueryWorkers())
	owners, ok := stageOwners(probe, workers)
	if !ok || len(owners) != len(probe) {
		return false
	}
	local := c.currentCNWorker().ID
	source, ok := stageOwners(build, workers)
	if !ok || !source[local] {
		return false
	}
	anchor := colocatedProbe(probe, build[0])
	if anchor == nil || !sameExecutionAddr(anchor.NodeInfo.Addr, c.addr) {
		return false
	}
	cap := c.localQueryRemaining()
	if cap == 0 {
		return false
	}
	p, b := projectInput(left), projectInput(right)
	return physical.PreferBuildDelivery(p.payload().Dense,
		b.payload().Declared, buildResident(b.Rows, b.DeclaredRowBytes, 1, 1),
		physical.Known(float64(cap)), len(owners))
}
