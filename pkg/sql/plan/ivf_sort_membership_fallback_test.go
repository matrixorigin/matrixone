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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestDerivedPreparedIVFMembershipGuard(t *testing.T) {
	const sql = `prepare p from 'select id from (select id from scalar_vector_items where id in
		(select id from scalar_vector_provider) order by l2_distance(v,cast(? as vecf64(3))) limit 3) ranked order by id'`
	for _, tc := range []struct {
		name, params string
		guard        bool
	}{
		{"tolerant", `{"op_type":"vector_l2_ops","lists":"1","async":"true","max_bad_records":"2","quantization":"float16"}`, true},
		{"strict", `{"op_type":"vector_l2_ops","lists":"1","async":"true","max_bad_records":"0","quantization":"float16"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := scalarVectorPlanFixtureForIndex(t, sql, false, tc.params)
			var top *plan.Node
			for id := range reachableNodeIDsFrom(q, q.Steps[0]) {
				n := q.Nodes[id]
				if n.NodeType == plan.Node_SORT && n.Limit != nil {
					top = n
				}
				require.NotEqual(t, plan.Node_INDEX_SEARCH_SCAN, n.NodeType, "the outer order does not enable ANN")
			}
			require.NotNil(t, top)
			input := q.Nodes[top.Children[0]]
			require.Equal(t, tc.guard, input.ExtraOptions == ivfGuardedExactFilter)
			if tc.guard {
				require.Equal(t, plan.Node_FILTER, input.NodeType)
				input = q.Nodes[input.Children[0]]
			}
			require.Equal(t, plan.Node_SEMI, input.JoinType)
		})
	}
}
