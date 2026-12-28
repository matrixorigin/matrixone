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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestIssue35901RebindKeepsColumnNames(t *testing.T) {
	for _, sql := range []string{
		"select n_regionkey + 1 from nation where n_regionkey = 7",
		"select (n_regionkey), +n_regionkey, -n_regionkey, abs(n_regionkey) from nation",
		"select count(*), max(n_regionkey) + 1 from nation",
		"select n_regionkey + 1 from nation group by n_regionkey + 1 order by n_regionkey + 1",
		"select * from (select n_regionkey + 1 from nation) d",
		"with c as (select n_regionkey + 1 from nation) select * from c",
		"select n_regionkey + 1 from nation union select n_regionkey + 2 from nation",
		"select (select max(n_regionkey) + 1 from nation) from nation",
		"select distinct n_regionkey + 1 from nation",
		"select sum(n_regionkey + 1) over (partition by n_name) from nation",
		"select n_regionkey + 1, count(*) from nation group by n_regionkey + 1 with rollup",
		"select n_regionkey + 1, count(*) from nation group by cube(n_regionkey + 1, n_name)",
		"select n_regionkey + 1, count(*) from nation group by grouping sets ((n_regionkey + 1), ())",
		"select n_regionkey + 1, rank() over (order by n_regionkey) from nation group by n_regionkey with rollup",
		"select t.n_regionkey + 1, n_regionkey * 2 as x from nation t",
		"select sample(n_regionkey + 1, 1 rows) from nation",
		"select sample((n_name), n_regionkey + 1, abs(n_nationkey), 50 percent) from nation",
		"select n_name, sample(n_regionkey + 1, 1 rows) from nation group by n_name",
		"select * from (select sample(n_regionkey + 1, 1 rows) from nation) d",
		"select n_name, sample(n_regionkey + 1, 1 rows) from nation group by n_name with rollup",
		"select n_name, sample(n_regionkey + 1, 1 rows) from nation group by grouping sets ((n_name), ())",
		"select n_name, sample((n_regionkey), abs(n_nationkey), 50 percent) from nation group by cube(n_name)",
		"select n_name, sample(n_regionkey + 1, 1 rows) from nation group by n_name with rollup order by n_name",
	} {
		t.Run(sql, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()

			ctx := NewMockOptimizer(testutil.NewProcess(t)).CurrentContext()
			first, err := BuildPlan(ctx, stmts[0], true, nil)
			require.NoError(t, err)
			want := first.GetQuery().GetHeadings()

			for i := 0; i < 2; i++ {
				again, err := BuildPlan(ctx, stmts[0], true, nil)
				require.NoError(t, err)
				require.Equal(t, want, again.GetQuery().GetHeadings())
			}
		})
	}
}

func TestIssue35901RebindKeepsPreparedParameterColumnNames(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{
			sql:  "select var_pop(n_regionkey), stddev_samp(n_regionkey) from nation where n_regionkey = ?",
			want: []string{"var_pop(n_regionkey)", "stddev_samp(n_regionkey)"},
		},
		{
			sql:  "select n_regionkey & ?, n_regionkey << ?, bit_count(n_regionkey) from nation where n_regionkey = 1",
			want: []string{"n_regionkey & ?", "n_regionkey << ?", "bit_count(n_regionkey)"},
		},
		{
			sql:  "select (? + 0.5) + n_regionkey from nation where n_regionkey = 0",
			want: []string{"(? + 0.5) + n_regionkey"},
		},
		{
			sql:  "select n_regionkey + (0.5 + ?) from nation where n_regionkey = 0",
			want: []string{"n_regionkey + (0.5 + ?)"},
		},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()

			ctx := NewMockOptimizer(testutil.NewProcess(t)).CurrentContext()
			for i := 0; i < 3; i++ {
				built, err := BuildPlan(ctx, stmts[0], true, nil)
				require.NoError(t, err)
				require.Equal(t, tc.want, built.GetQuery().GetHeadings())
			}
		})
	}
}
