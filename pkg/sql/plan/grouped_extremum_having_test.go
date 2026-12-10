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

func TestGroupedExtremumHaving(t *testing.T) {
	const grouped = "select c from bvt_test1.t1 group by c having "
	const projectedMax = "select c, max(b) from bvt_test1.t1 group by c having "
	const projectedMin = "select c, min(b) from bvt_test1.t1 group by c having "

	for _, tc := range []struct {
		name, sql string
		empty     bool
		filtered  bool
	}{
		{name: "contradiction", sql: grouped + "min(a) > max(a)", empty: true},
		{name: "reversed contradiction", sql: grouped + "max(a) < min(a)", empty: true},
		{name: "different arguments", sql: grouped + "min(a) > max(b)"},
		{name: "nonstrict", sql: grouped + "min(a) >= max(a)"},
		{name: "or", sql: grouped + "min(a) > max(a) or count(*) > 0"},
		{name: "and", sql: grouped + "min(a) > max(a) and c > 0"},
		{name: "distinct extrema", sql: grouped + "min(distinct a) > max(a)"},
		{name: "wrapped extrema", sql: grouped + "min(a + 1) > max(a + 1)"},
		{name: "rollup", sql: "select c from bvt_test1.t1 group by c with rollup having min(a) > max(a)"},
		{name: "effectful scan", sql: "select c from bvt_test1.t1 where rand() < 2 group by c having min(a) > max(a)"},
		{name: "limit", sql: grouped + "min(a) > max(a) limit 1"},
		{name: "max strict", sql: projectedMax + "max(b) > 0", filtered: true},
		{name: "max inclusive", sql: projectedMax + "max(b) >= 0", filtered: true},
		{name: "max strict reversed", sql: projectedMax + "0 < max(b)", filtered: true},
		{name: "max inclusive reversed", sql: projectedMax + "0 <= max(b)", filtered: true},
		{name: "min strict", sql: projectedMin + "min(b) < 0", filtered: true},
		{name: "min inclusive", sql: projectedMin + "min(b) <= 0", filtered: true},
		{name: "min strict reversed", sql: projectedMin + "0 > min(b)", filtered: true},
		{name: "min inclusive reversed", sql: projectedMin + "0 >= min(b)", filtered: true},
		{name: "text threshold", sql: projectedMax + "max(b) > '0'"},
		{name: "decimal threshold", sql: projectedMax + "max(b) > 0.0"},
		{name: "max universal", sql: projectedMax + "max(b) < 0"},
		{name: "min universal", sql: projectedMin + "min(b) > 0"},
		{name: "additional aggregates", sql: "select c,max(b),count(*),sum(b) from bvt_test1.t1 group by c having max(b) > 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true, newPlanTestProcess(t))
			p, err := runOneStmt(opt, t, tc.sql)
			require.NoError(t, err)
			var grouped, emptyScan, filteredScan, postFilter bool
			visitGroupedCountPlan(p.GetQuery(), func(node *plan.Node) {
				switch node.NodeType {
				case plan.Node_TABLE_SCAN:
					for _, predicate := range node.FilterList {
						if lit := predicate.GetLit(); lit != nil && !lit.Isnull && !lit.GetBval() {
							emptyScan = true
						}
						filteredScan = filteredScan || predicate.GetF() != nil
					}
				case plan.Node_AGG:
					grouped = grouped || len(node.GroupBy) > 0
					postFilter = postFilter || len(node.FilterList) > 0
				case plan.Node_FILTER:
					postFilter = true
				}
			})
			require.True(t, grouped)
			require.Equal(t, tc.empty, emptyScan, "literal-false scan predicate")
			if tc.name != "effectful scan" && tc.name != "and" {
				require.Equal(t, tc.filtered, filteredScan, "existential row predicate")
			}
			require.Equal(t, !tc.filtered, postFilter, "post-aggregate predicate")
		})
	}
}
