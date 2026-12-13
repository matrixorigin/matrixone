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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// EXISTS and NOT EXISTS over a UNION ALL never return NULL: a NULL key matches
// nothing, and its row is kept. This holds for the hash join, and for a branch
// whose value may fail or is aggregated, which keeps the general join.
func TestExistsOverUnionAllResults(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const schema = "exists_union_all"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		for _, statement := range []string{
			"drop database if exists " + schema,
			"create database " + schema,
			"use " + schema,
			"create table a(id int primary key, x bigint, y bigint)",
			"create table b(x bigint, y bigint)",
			"insert into a values (1,1,1),(2,1,null),(3,null,1),(4,null,null),(5,2,3),(6,0,9)",
			"insert into b values (1,1),(1,1),(2,null),(null,3),(3,2)",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}

		const (
			first  = "select 1 as n, id, x, y from a"
			second = " union all select 2, id, y, x from a"
			third  = " union all select 3, id, x, x from a"
		)
		for _, tc := range []struct {
			name, from string
			hash       bool
			want       []string // n, id, EXISTS, NOT EXISTS
		}{
			{"two branches", first + second, true, []string{
				"1 1 1 0", "1 2 0 1", "1 3 0 1", "1 4 0 1", "1 5 0 1", "1 6 0 1",
				"2 1 1 0", "2 2 0 1", "2 3 0 1", "2 4 0 1", "2 5 1 0", "2 6 0 1",
			}},
			{"three branches", first + second + third, true, []string{
				"1 1 1 0", "1 2 0 1", "1 3 0 1", "1 4 0 1", "1 5 0 1", "1 6 0 1",
				"2 1 1 0", "2 2 0 1", "2 3 0 1", "2 4 0 1", "2 5 1 0", "2 6 0 1",
				"3 1 1 0", "3 2 1 0", "3 3 0 1", "3 4 0 1", "3 5 0 1", "3 6 0 1",
			}},
			{"limit in a branch", first + " union all (select 2, id, y, x from a order by id desc limit 2)", true, []string{
				"1 1 1 0", "1 2 0 1", "1 3 0 1", "1 4 0 1", "1 5 0 1", "1 6 0 1",
				"2 5 1 0", "2 6 0 1",
			}},
			{"grouped branch", first + " union all select 2, max(id), y, max(x) from a group by y", false, []string{
				"1 1 1 0", "1 2 0 1", "1 3 0 1", "1 4 0 1", "1 5 0 1", "1 6 0 1",
				"2 3 1 0", "2 4 0 1", "2 5 1 0", "2 6 0 1",
			}},
			// DIV keeps the column an integer, so only the planner's proof
			// can reject the hash join here.
			{"division by zero in the middle branch", first + " union all select 2, id, 1 div x, 1 from a" + third, false, []string{
				"1 1 1 0", "1 2 0 1", "1 3 0 1", "1 4 0 1", "1 5 0 1", "1 6 0 1",
				"2 1 1 0", "2 2 1 0", "2 3 0 1", "2 4 0 1", "2 5 0 1", "2 6 0 1",
				"3 1 1 0", "3 2 1 0", "3 3 0 1", "3 4 0 1", "3 5 0 1", "3 6 0 1",
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				query := "select u.n, u.id, " +
					"case when exists (select 1 from b where b.x = u.x and b.y = u.y) then 1 else 0 end, " +
					"case when not exists (select 1 from b where b.x = u.x and b.y = u.y) then 1 else 0 end " +
					"from (" + tc.from + ") u order by 1, 2"
				physical, err := testutils.QueryTextResult(ctx, conn, "explain phyplan "+query)
				require.NoError(t, err)
				operators := strings.ToLower(physical.Text)
				require.Equal(t, tc.hash, strings.Contains(operators, "hash join"), physical.Text)
				require.Equal(t, !tc.hash, strings.Contains(operators, "loop join"), physical.Text)

				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err)
				defer func() { require.NoError(t, rows.Close()) }()
				var got []string
				for rows.Next() {
					var n, id, exists, missing int64
					require.NoError(t, rows.Scan(&n, &id, &exists, &missing))
					got = append(got, fmt.Sprintf("%d %d %d %d", n, id, exists, missing))
				}
				require.NoError(t, rows.Err())
				require.Equal(t, tc.want, got)
			})
		}
	})
}
