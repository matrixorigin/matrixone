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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// EXISTS and NOT EXISTS over a UNION ALL never return NULL: a NULL key matches
// nothing. This holds for the hash join, and for a branch whose value may fail,
// which keeps the general join.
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

		const keys = "select 1 as n, id, x, y from a union all select 2, id, y, x from a"
		for _, tc := range []struct {
			name, from string
			want       []string
		}{
			{"two branches", keys, []string{"1 1", "2 1", "2 5"}},
			{"three branches", keys + " union all select 3, id, x, x from a", []string{"1 1", "2 1", "2 5", "3 1", "3 2"}},
			{"division by zero", "select 1 as n, id, x, y from a union all select 2, id, 1 / x, 1 from a union all select 3, id, x, x from a",
				[]string{"1 1", "2 1", "2 2", "3 1", "3 2"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, "select u.n, u.id, "+
					"case when exists (select 1 from b where b.x = u.x and b.y = u.y) then 1 else 0 end, "+
					"case when not exists (select 1 from b where b.x = u.x and b.y = u.y) then 1 else 0 end "+
					"from ("+tc.from+") u order by 1, 2")
				require.NoError(t, err)
				defer func() { require.NoError(t, rows.Close()) }()
				var matched []string
				for rows.Next() {
					var n, id, exists, missing int64
					require.NoError(t, rows.Scan(&n, &id, &exists, &missing))
					require.Equal(t, int64(1), exists+missing)
					if exists == 1 {
						matched = append(matched, fmt.Sprintf("%d %d", n, id))
					}
				}
				require.NoError(t, rows.Err())
				require.Equal(t, tc.want, matched)
			})
		}
	})
}
