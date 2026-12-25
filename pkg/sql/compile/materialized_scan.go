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
	ncpu := int(c.effectiveNCPU())
	batches := int(min(node.Stats.Outcnt/objectio.BlockMaxRows, float64(ncpu)))
	workers := min(c.capFanoutByMaxDop(ncpu), int(node.Stats.Dop), batches)
	if workers <= 1 || c.materializedScanIsSerial(nodeIdx) {
		return 1
	}
	return workers
}

// materializedScanIsSerial reports whether a sink scan keeps one worker.
// Several workers copy the pipeline above the scan, up to where it ends. That
// is safe only through operators that are known to work on any part of the
// rows: projections, filters and the probe side of a join, up to a group by, a
// sort or the build side of a join. Anything else keeps one worker:
//   - A LIMIT stops one worker at the first batches. Others would evaluate
//     expressions on later ones, which can fail for rows the query never needs.
//   - A FULL OUTER JOIN or a join that returns build rows keeps a bitmap of
//     matched build rows for each worker of its probe side, which the
//     statement's memory does not count yet.
//   - Other operators, such as a window, a sample, set operations or a write,
//     were never run on several readers of a sink.
func (c *Compile) materializedScanIsSerial(scan int32) bool {
	if c.anal == nil || c.anal.qry == nil {
		return false
	}
	if c.serialSinkScans == nil || c.serialSinkScansOf != c.anal.qry {
		c.serialSinkScans, c.serialSinkScansOf = c.findSerialSinkScans(c.anal.qry), c.anal.qry
	}
	return c.serialSinkScans[scan]
}

// findSerialSinkScans answers materializedScanIsSerial for every sink scan of
// the query in one walk.
func (c *Compile) findSerialSinkScans(qry *plan.Query) map[int32]bool {
	serial := make(map[int32]bool)
	type open struct {
		scan   int32
		serial bool
	}
	// walk returns the scans below idx whose pipeline goes on into idx's parent.
	var walk func(idx int32) []open
	walk = func(idx int32) []open {
		if idx < 0 || int(idx) >= len(qry.Nodes) || qry.Nodes[idx] == nil {
			return nil
		}
		node := qry.Nodes[idx]
		if node.NodeType == plan.Node_SINK_SCAN {
			return []open{{idx, node.Limit != nil}}
		}
		// A shuffled group by on one CN keeps the scan's workers: its pipeline
		// goes on (compileLocalShuffleGroup).
		shuffled := node.NodeType == plan.Node_AGG && node.Stats != nil &&
			node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle
		endsPipeline := len(node.OrderBy) > 0 || node.NodeType == plan.Node_AGG && !shuffled
		var scans []open
		for i, child := range node.Children {
			buildSide := node.NodeType == plan.Node_JOIN && i > 0
			for _, s := range walk(child) {
				if buildSide { // the hash build ends the pipeline
					serial[s.scan] = s.serial
					continue
				}
				// The limit of a group by or a sort applies to its own output.
				if !copiesSafely(node) || node.Limit != nil && !endsPipeline {
					s.serial = true
				}
				if endsPipeline {
					serial[s.scan] = s.serial
				} else {
					scans = append(scans, s)
				}
			}
		}
		return scans
	}
	for _, root := range qry.Steps {
		for _, s := range walk(root) {
			serial[s.scan] = s.serial
		}
	}
	return serial
}

// copiesSafely reports whether the scan's workers may each run a copy of node.
// A group by and a sort end their workers' pipeline: their own workers merge,
// except a shuffled group by, which keeps them.
func copiesSafely(node *plan.Node) bool {
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_AGG:
		return true
	case plan.Node_JOIN:
		// A FULL OUTER JOIN and a join that returns build rows (IsRightJoin)
		// keep a bitmap of matched build rows for each worker of the probe
		// side, which the statement's memory does not count yet.
		return node.JoinType != plan.Node_OUTER && !node.IsRightJoin
	case plan.Node_SORT:
		return len(node.OrderBy) > 0
	}
	return false
}
