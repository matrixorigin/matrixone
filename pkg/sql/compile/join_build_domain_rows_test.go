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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func TestJoinBuildDomainRowsKeepsPlannedCapacity(t *testing.T) {
	q := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{Outcnt: 1e8}},
		{NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{Outcnt: 7e6}},
		{NodeType: plan.Node_JOIN, Children: []int32{0, 1},
			Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{HashmapSize: 1.2e6}}},
	}}
	domain := &plan.LocalRuntimeFilterDomain{SourceScanNodeId: 2}
	require.Equal(t, 1.2e6, joinBuildDomainRows(q, domain), "the hashmap size")

	domain.BuildRows = 3.9e6
	require.Equal(t, 3.9e6, joinBuildDomainRows(q, domain), "the planned capacity, when larger")

	domain.BuildRows = 1e5
	require.Equal(t, 1.2e6, joinBuildDomainRows(q, domain), "never smaller than the hashmap size")

	q.Nodes[2].Stats.HashmapStats.HashmapSize = 0
	domain.BuildRows = 0
	require.Equal(t, 7e6, joinBuildDomainRows(q, domain), "the build input's rows when the size is unknown")
}
