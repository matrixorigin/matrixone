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

	"github.com/stretchr/testify/require"
)

func TestUnqualifiedStarJoinUsingOrder(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "explicit using",
			sql: "select * from (select 1 as id, 2 as left_only) l " +
				"right join (select 1 as id, 3 as right_only) r using (id)",
			want: []string{"id", "right_only", "left_only"},
		},
		{
			name: "natural right",
			sql: "select * from (select 1 as id, 2 as left_only) l " +
				"natural right join (select 1 as id, 3 as right_only) r",
			want: []string{"id", "right_only", "left_only"},
		},
		{
			name: "multiple using columns follow right operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"right join (select 2 as b, 1 as a, 20 as right_only) r using (a, b)",
			want: []string{"b", "a", "right_only", "left_only"},
		},
		{
			name: "multiple natural columns follow right operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"natural right join (select 2 as b, 1 as a, 20 as right_only) r",
			want: []string{"b", "a", "right_only", "left_only"},
		},
		{
			name: "merged column leads in the right operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"right join ((select 1 as a, 2 as b, 20 as mid_only) m " +
				"left join (select 2 as b, 30 as right_only) r using (b)) using (a, b)",
			want: []string{"b", "a", "mid_only", "right_only", "left_only"},
		},
		{
			name: "multiple using columns follow left operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"left join (select 2 as b, 1 as a, 20 as right_only) r using (b, a)",
			want: []string{"a", "b", "left_only", "right_only"},
		},
		{
			name: "natural left columns follow left operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"natural left join (select 2 as b, 1 as a, 20 as right_only) r",
			want: []string{"a", "b", "left_only", "right_only"},
		},
		{
			name: "natural inner columns follow left operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"natural join (select 2 as b, 1 as a, 20 as right_only) r",
			want: []string{"a", "b", "left_only", "right_only"},
		},
		{
			name: "nested right join using",
			sql: "select * from (select 1 as id, 2 as left_only) l " +
				"right join ((select 1 as id, 3 as mid_only) m " +
				"left join (select 1 as id, 4 as right_only) r using (id)) using (id)",
			want: []string{"id", "mid_only", "right_only", "left_only"},
		},
		{
			name: "right join on keeps existing order",
			sql: "select * from (select 1 as left_id, 2 as left_only) l " +
				"right join (select 1 as right_id, 3 as right_only) r " +
				"on l.left_id = r.right_id",
			want: []string{"left_id", "left_only", "right_id", "right_only"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false)
			p, err := runOneStmt(optimizer, t, test.sql)
			require.NoError(t, err)
			require.Equal(t, test.want, p.GetQuery().Headings)
		})
	}
}
