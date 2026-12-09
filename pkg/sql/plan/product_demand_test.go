// Copyright 2024 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestSelectProductDemand(t *testing.T) {
	for _, tc := range []struct {
		name, sql           string
		scanLimit, topLimit uint64
		topTable            string
		prepare             bool
	}{
		{
			name:      "cap both inputs",
			sql:       "select n_nationkey, r_regionkey from nation cross join region limit 8",
			scanLimit: 8,
		},
		{
			name:     "ordered nation with pagination",
			sql:      "select n_nationkey, r_name from nation cross join (select r_name from region where r_regionkey = 1) b order by n_nationkey desc limit 2 offset 3",
			topLimit: 5, topTable: "nation",
		},
		{
			name:     "ordered region with singleton on the left",
			sql:      "select n_name, r_regionkey from (select n_name from nation where n_nationkey = 1) a cross join region order by r_regionkey limit 2",
			topLimit: 2, topTable: "region",
		},
		{
			name: "unordered offset",
			sql:  "select n_nationkey, r_regionkey from nation cross join region limit 8 offset 2",
		},
		{
			name:    "dynamic limit",
			sql:     "select n_nationkey, r_regionkey from nation cross join region limit ?",
			prepare: true,
		},
		{
			name: "volatile projection",
			sql:  "select rand() from nation cross join region limit 8",
		},
		{
			name: "unproven singleton",
			sql:  "select n_nationkey, r_regionkey from nation cross join region order by n_nationkey limit 2",
		},
		{
			name: "nonunique order",
			sql:  "select n_nationkey, r_name from nation cross join (select r_name from region where r_regionkey = 1) b order by n_regionkey limit 2",
		},
		{
			name: "candidate limit above one block",
			sql:  "select n_nationkey, r_name from nation cross join (select r_name from region where r_regionkey = 1) b order by n_nationkey limit 2 offset 16384",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			p, err := BuildPlan(ctx, stmt, tc.prepare, nil)
			require.NoError(t, err)
			q := p.GetQuery()
			product := firstReachableNode(q, plan.Node_JOIN)
			require.NotNil(t, product)
			require.Empty(t, product.OnList)
			require.Len(t, product.Children, 2)

			var topCount int
			for _, id := range product.Children {
				input := q.Nodes[id]
				if input.NodeType == plan.Node_SORT {
					topCount++
					require.NotZero(t, tc.topLimit)
					require.Len(t, input.Children, 1)
					require.Equal(t, tc.topLimit, input.GetLimit().GetLit().GetU64Val())
					require.Nil(t, input.Offset)
					input = q.Nodes[input.Children[0]]
					require.Equal(t, tc.topTable, input.GetTableDef().GetName())
				}
				require.Equal(t, plan.Node_TABLE_SCAN, input.NodeType)
				if tc.scanLimit == 0 {
					require.Nil(t, input.Limit)
				} else {
					require.Equal(t, tc.scanLimit, input.GetLimit().GetLit().GetU64Val())
				}
			}
			if tc.topLimit == 0 {
				require.Zero(t, topCount)
			} else {
				require.Equal(t, 1, topCount)
			}
		})
	}
}
