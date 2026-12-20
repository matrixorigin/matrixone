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
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// materializedScanWorkers is how many workers read a materialized sink. The sink
// stores batches of up to BlockMaxRows rows, so more workers than that many
// batches would find nothing to read.
func (c *Compile) materializedScanWorkers(node *plan.Node, nodeIdx int32) int {
	if node.Stats == nil || c.IsTpQuery() {
		return 1
	}
	batches := int(min(node.Stats.Outcnt/objectio.BlockMaxRows, float64(c.ncpu)))
	workers := min(c.capFanoutByMaxDop(c.ncpu), int(node.Stats.Dop), batches)
	if workers <= 1 || c.materializedScanIsSerial(nodeIdx) {
		return 1
	}
	return workers
}

// materializedScanIsSerial reports whether the pipeline above a sink scan needs
// its rows from one worker:
//   - A LIMIT stops one worker at the first batches. Others would evaluate
//     expressions on later ones, which can fail for rows the query never needs.
//     A sort or a group by reads all its input first, so it ends that need.
//   - The loop join of a FULL OUTER JOIN without equality emits the unmatched
//     build rows once for each worker of its probe side. Operators below it
//     can keep several workers up to the join, a group by too, so nothing
//     below the join ends that need.
func (c *Compile) materializedScanIsSerial(scan int32) bool {
	if c.anal == nil || c.anal.qry == nil {
		return false
	}
	nodes := c.anal.qry.Nodes
	var find func(idx int32, limited, fullOuter bool) (found, result bool)
	find = func(idx int32, limited, fullOuter bool) (bool, bool) {
		if idx < 0 || int(idx) >= len(nodes) || nodes[idx] == nil {
			return false, false
		}
		node := nodes[idx]
		limited = limited || node.Limit != nil
		if idx == scan {
			return true, limited || fullOuter
		}
		if len(node.OrderBy) > 0 || node.NodeType == plan.Node_AGG {
			// It reads all its input first. A window also reads all its
			// input, but its workers can go on above it.
			limited = false
		}
		for i, child := range node.Children {
			childLimited, childFullOuter := limited, fullOuter
			if node.NodeType == plan.Node_JOIN {
				if i > 0 { // the build side
					childLimited, childFullOuter = false, false
				} else if node.JoinType == plan.Node_OUTER && !c.broadcastJoinUsesHash(node) {
					childFullOuter = true
				}
			}
			if found, result := find(child, childLimited, childFullOuter); found {
				return true, result
			}
		}
		return false, false
	}
	for _, root := range c.anal.qry.Steps {
		if found, serial := find(root, false, false); found {
			return serial
		}
	}
	return false
}
