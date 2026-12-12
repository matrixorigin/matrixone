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

package plan

import (
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestExistentialKeysThroughUnionAll(t *testing.T) {
	for _, tc := range []struct {
		name, left, right string
		want              bool
	}{
		{"columns", "n_regionkey as k", "n_nationkey", true},
		{"fallible left", "1 / n_regionkey as k", "n_nationkey", false},
		{"fallible right", "n_regionkey as k", "1 / n_nationkey", false},
		{"three branches", "n_regionkey as k from tpch.nation union all select n_nationkey", "n_nationkey", true},
		{"fallible first of three", "1 / n_regionkey as k from tpch.nation union all select n_nationkey", "n_nationkey", false},
		{"fallible middle of three", "n_regionkey as k from tpch.nation union all select 1 / n_nationkey", "n_nationkey", false},
		{"distinct union in a branch", "n_regionkey as k from tpch.nation union select n_nationkey", "n_nationkey", false},
		{"fallible in a nested right branch", "n_regionkey as k", "k from (select n_regionkey as k from tpch.nation union all select 1 / n_nationkey from tpch.nation) v union all select n_nationkey", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, `select case when exists (
				select 1 from tpch.region r where r.r_regionkey = u.k) then 1 else 0 end
				from (select `+tc.left+` from tpch.nation union all select `+tc.right+` from tpch.nation) u`)
			require.NoError(t, err)
			found := false
			for _, node := range reachableFlattenSubqueryNodes(p.GetQuery()) {
				if node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_MARK {
					found = true
					require.Equal(t, tc.want, node.MarkExistenceOnly)
					require.Equal(t, tc.want, IsEqualFunc(node.OnList[0].GetF().Func.Obj))
				}
			}
			require.True(t, found)
		})
	}
}
