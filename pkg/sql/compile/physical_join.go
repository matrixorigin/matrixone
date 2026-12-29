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
			choice.gather = true
			if p.window {
				return choice
			}
			return c.chooseJoinDelivery(choice, left, right, probe, build)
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
		if movable && !choice.buildLeft {
			return c.chooseJoinDelivery(choice, left, right, probe, build)
		}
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
			return c.chooseJoinDelivery(choice, left, right, probe, build)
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
