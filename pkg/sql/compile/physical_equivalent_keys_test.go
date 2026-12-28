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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestEquivalentShuffleKeyCosts(t *testing.T) {
	typ := int32(types.T_int64)
	node := newShuffleJoinTestNode(2)
	node.NodeId = 2
	node.Children = []int32{0, 1}
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	node.Stats.HashmapStats.ShuffleColMin = 1
	node.Stats.HashmapStats.ShuffleColMax = 1000000
	node.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: 1}}
	node.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: 1}}
	alt := plan2.DeepCopyExpr(node.OnList[0])
	alt.GetF().Args[0].GetCol().ColPos, alt.GetF().Args[1].GetCol().ColPos = 1, 1
	node.OnList = append(node.OnList, alt)
	affinity := func(id int32, lo, hi int64) scanRangeAffinity {
		return scanRangeAffinity{Known: true, ScanNode: id, Type: typ, Owners: []string{"a", "b"}, Min: lo, Max: hi}
	}
	probe, build := affinity(0, 1, 300001), affinity(1, 2, 300002)
	scan := func(a scanRangeAffinity) *plan.Node {
		return &plan.Node{NodeId: a.ScanNode, Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{Shuffle: true, ShuffleType: plan.ShuffleType_Range,
			ShuffleColIdx: a.Type, ShuffleColMin: a.Min, ShuffleColMax: a.Max}}}
	}
	parent := &plan.Node{NodeId: 3, Children: []int32{2}, Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
	q := &plan.Query{Nodes: []*plan.Node{scan(probe), scan(build), node, parent}}
	input := func(rows float64) projectedInput {
		return projectedInput{Rows: physical.Known(rows), DenseRowBytes: physical.Known(16), DeclaredRowBytes: physical.Known(32)}
	}
	r := rangeInputs{owners: []string{"a", "b"}, lanes: 2, probe: input(1000000), build: input(100000), buildRiskRows: physical.Known(100000)}
	keys := []joinRangeKey{{Condition: 0, Type: typ, NDV: physical.Known(1000000)},
		{Condition: 1, Type: typ, NDV: physical.Known(200000), Probe: probe, Build: build}}
	limit := physical.Known(1 << 30)
	selected := r.chooseKey(q, node, keys, limit)
	require.Same(t, node, r.chooseKey(q, node, keys, physical.Quantity{}))
	require.Same(t, node, r.chooseKey(q, node, keys, physical.Known(1)))
	require.NotSame(t, node, selected)
	require.EqualValues(t, 1, selected.Stats.HashmapStats.ShuffleColIdx)
	require.EqualValues(t, 0, node.Stats.HashmapStats.ShuffleColIdx)
	require.Equal(t, node.OnList, selected.OnList)
	require.Equal(t, node.RuntimeFilterBuildList, selected.RuntimeFilterBuildList)
	require.EqualValues(t, 1000000, node.Stats.HashmapStats.ShuffleColMax)
	// If the build domain falls entirely in one bucket, lower transfer
	// alone does not justify the change. Missing affinity isn't zero either.
	keys[1].Build = affinity(1, 100000000, 200000000)
	require.Same(t, node, r.chooseKey(q, node, keys, limit))
	keys[1].Build = scanRangeAffinity{}
	require.Same(t, node, r.chooseKey(q, node, keys, limit))
	work, ok := r.cost(selected.Stats, keys[1])
	require.True(t, ok)
	require.False(t, work.Build.UsesRangeScenario)
	require.Equal(t, 0.5, work.Build.RemoteFraction)
}
