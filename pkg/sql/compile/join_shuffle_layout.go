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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// A shuffle join can reuse the probe only if the existing buckets carry
// everything its consumers need. In particular, an ordinary GROUP BY
// partitions equal keys together but does not tell every bucket about NULL.
// Keep this decision local to a physical layout. A prepared query can run
// again with a different set of workers.
type joinShuffleLayout struct {
	buckets     int32
	probeIsLeft bool
	reuseProbe  bool
	sendRowMark bool
	routing     plan.ShuffleTypeForMultiCN
}

// A packed local pipeline has no separate receiver scopes. Distributed
// receivers need a canonical scope per bucket, even on a single CN.
func (c *Compile) planJoinShuffle(
	node *plan.Node, probeIsLeft bool, probes []*Scope, receivers engine.Nodes,
) joinShuffleLayout {
	stats := node.Stats.HashmapStats
	layout := joinShuffleLayout{
		buckets:     node.Stats.Dop,
		probeIsLeft: probeIsLeft,
		reuseProbe:  probeIsLeft && stats.ShuffleMethod == plan.ShuffleMethod_Reuse,
	}
	if len(receivers) > 0 {
		layout.buckets *= int32(len(receivers))
		layout.reuseProbe = layout.reuseProbe && canReuseDistributedShuffleJoin(probes, receivers, int(node.Stats.Dop))
		if len(receivers) > 1 {
			layout.routing = stats.ShuffleTypeForMultiCN
			// Multi-CN DEDUP merges the probe scopes before dispatch.
			if node.JoinType == plan.Node_DEDUP {
				layout.reuseProbe = false
			}
		}
		// Local buckets share hashjoin.ListFacts. Remote receivers instead
		// need a producer to signal a nonempty list to the outer NULL bucket.
		layout.sendRowMark = node.NullAwareOuter && (len(receivers) > 1 || !sameExecutionAddr(receivers[0].Addr, c.addr))
	}

	// A left ANTI always shuffles its list on the build side. For RIGHT
	// ANTI the list is the probe. Its shuffle copies a NULL key to every
	// bucket and sends any required row mark. With a single bucket the
	// join sees the entire list directly.
	if node.IsRightJoin && isNullAwareAnti(node) && layout.buckets > 1 {
		if node.NullAwareList || layout.sendRowMark || layout.routing == plan.ShuffleTypeForMultiCN_Hybrid {
			layout.reuseProbe = false
		}
		// A hybrid input owns keys only within each CN. Repartition both
		// sides globally so every unmatched build row has exactly one owner.
		layout.routing = plan.ShuffleTypeForMultiCN_Simple
	}
	return layout
}

// input chooses the logical key and the physical dependency together.
// ASOF can swap the build and probe. The build must never wait on itself.
func (layout joinShuffleLayout) input(node *plan.Node, probe bool) *shuffle.Shuffle {
	left := probe == layout.probeIsLeft
	op := constructShuffleOperatorForJoin(layout.buckets, node, left)
	op.SendRowMark = layout.sendRowMark && isNullAwareListShuffle(node, left)
	if !layout.probeIsLeft {
		op.RuntimeFilterSpec = nil
		if probe && len(node.RuntimeFilterProbeList) > 0 {
			op.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(node.RuntimeFilterProbeList[0])
		}
	}
	return op
}
