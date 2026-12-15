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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRemoveDerivedDistinctBelowScalarMinMax(t *testing.T) {
	for _, tc := range []struct {
		name             string
		sql              string
		groupingOnlyAggs int
	}{
		{"scalar extrema", "select min(d), max(d) from (select distinct n_regionkey as d from nation) q", 0},
		{"projected cast", "select min(k) from (select distinct k, x from (select n_regionkey k, cast(n_name as signed) x from nation union all select 3, 5) a) q", 1},
		{"mixed", "select min(d), count(*) from (select distinct n_regionkey as d from nation) q", 1},
		{"limit", "select min(d) from (select distinct n_regionkey as d from nation limit 2) q", 1},
		{"computed", "select min(d) from (select distinct n_regionkey + 1 as d from nation) q", 1},
		{"volatile", "select min(d) from (select distinct rand() as d from nation) q", 1},
		{"text", "select min(d) from (select distinct n_name as d from nation) q", 1},
		{"grouped", "select d, min(d) from (select distinct n_regionkey as d from nation) q group by d", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)

			groupingOnlyAggs := 0
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_AGG && len(node.AggList) == 0 {
					groupingOnlyAggs++
				}
			}
			require.Equal(t, tc.groupingOnlyAggs, groupingOnlyAggs,
				"unexpected grouping-only aggregates:\n%s", logicPlan.GetQuery().String())
		})
	}
}
