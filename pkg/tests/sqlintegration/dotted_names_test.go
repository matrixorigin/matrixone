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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/embed"
)

// TestDottedNamesFindTheirColumn checks that a scan skips blocks by the right
// column when the table alias, the column name or both contain dots. The
// columns have disjoint ranges of values, so the zone maps of a wrong column
// exclude every block and the query loses its rows.
func TestDottedNamesFindTheirColumn(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const schema = "dotted_names"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		for _, q := range []string{
			"create database " + schema,
			"use " + schema,
			// pad is column 0, which an unresolved name used to mean.
			"create table t (pad bigint, s bigint, d bigint, v bigint, `x.v` bigint, primary key (s, d))",
			"insert into t select -result, 1000000 + result, 2000000 + result % 100, 3000000 + result, 4000000 + result from generate_series(1, 20000) g",
			"create table plain (pad bigint, s bigint, d bigint, v bigint, primary key (s, d))",
			"insert into plain select pad, s, d, v from t",
			"create table edge (pad bigint, src bigint, dst bigint, w bigint, primary key (src, dst))",
			"create table vertex (pad bigint, id bigint primary key, v bigint)",
			"insert into vertex select -result, 1000000 + result, 3000000 + result from generate_series(1, 20000) g",
			"insert into edge select -result, 1000000 + result, 1000001 + result, 5000000 + result from generate_series(1, 19999) g",
			"create property graph g vertex tables (vertex as vtx key (id) label n properties (id, v)) " +
				"edge tables (edge as edg key (src, dst) source key (src) references vtx (id) " +
				"destination key (dst) references vtx (id) label e properties (w))",
		} {
			_, err = conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		for _, table := range []string{"t", "plain", "vertex", "edge"} {
			var flushed string
			require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.%s')", schema, table)).Scan(&flushed))
			require.Contains(t, flushed, "OK")
		}

		for _, tc := range []struct {
			name, query string
			want        []string
		}{
			{"equality", "select s from plain as `p_1.1` where `p_1.1`.v = 3000007", []string{"1000007"}},
			{"range", "select count(*) from plain as `p_1.1` where `p_1.1`.v between 3000007 and 3000010", []string{"4"}},
			{"several dots", "select s from plain as `p.1.1.` where `p.1.1.`.v = 3000007", []string{"1000007"}},
			{"in list", "select s from plain as `p_1.1` where `p_1.1`.v in (3000007, 3019999) order by s", []string{"1000007", "1019999"}},
			{"or", "select s from plain as `p_1.1` where `p_1.1`.v = 3000007 or `p_1.1`.v > 3019999 order by s", []string{"1000007", "1020000"}},
			{"leading key equality", "select d from plain as `p_1.1` where `p_1.1`.s = 1000007", []string{"2000007"}},
			{"leading key range", "select count(*) from plain as `p_1.1` where `p_1.1`.s > 1019990", []string{"10"}},
			{"second key equality", "select count(*) from plain as `p_1.1` where `p_1.1`.d = 2000007", []string{"200"}},
			{"second key range", "select count(*) from plain as `p_1.1` where `p_1.1`.d >= 2000098", []string{"400"}},
			{"full key", "select v from plain as `p_1.1` where `p_1.1`.s = 1000007 and `p_1.1`.d = 2000007", []string{"3000007"}},
			{"order by key after filter", "select s from plain as `p_1.1` where `p_1.1`.v > 3000007 order by `p_1.1`.s limit 2", []string{"1000008", "1000009"}},
			{"order by key desc after filter", "select s from plain as `p_1.1` where `p_1.1`.v between 3000007 and 3019998 order by `p_1.1`.s desc limit 2", []string{"1019998", "1019997"}},

			// vertex has no filter on its blocks. Its one row makes the IN filter for plain.
			{"runtime filter", "select `p_1.1`.v from plain as `p_1.1` join vertex as w on `p_1.1`.s = w.id where w.v % 20000 = 7", []string{"3000007"}},

			{"dotted column and alias", "select s from t as `p_1.1` where `p_1.1`.`x.v` = 4000007", []string{"1000007"}},
			// "p.x.v" could be `x.v` of the alias p, or v of the alias `p.x`.
			{"alias ends like a column prefix", "select s from t as `p.x` where `p.x`.v = 3000007", []string{"1000007"}},

			{"graph vertex", "select * from graph_table(g match (`a.1` is n where `a.1`.v = 3000007) columns (`a.1`.id as id))", []string{"1000007"}},
			{"graph edge", "select * from graph_table(g match (a is n)-[`e.1` is e where `e.1`.w = 5000007]->(b is n) columns (b.id as id))", []string{"1000008"}},

			// These were right before the names were resolved by the table's
			// columns, and must stay right. In the last two, "x.v" could also
			// be the column `x.v`.
			{"control: order by key", "select s from plain as `p_1.1` order by `p_1.1`.s limit 2", []string{"1000001", "1000002"}},
			{"control: dotted column", "select s from t where `x.v` = 4000007", []string{"1000007"}},
			{"control: dotted column order", "select `x.v` from t as `p_1.1` order by `p_1.1`.`x.v` limit 2", []string{"4000001", "4000002"}},
			{"control: alias is a column prefix", "select s from t as x where x.v = 3000007", []string{"1000007"}},
			{"control: alias is a column prefix, order", "select v from t as x order by x.v limit 2", []string{"3000001", "3000002"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				assert.Equal(t, tc.want, graphRows(t, ctx, conn, tc.query), tc.query)
			})
		}

		// The planner must push the filters to the blocks, or the checks above
		// would pass without reading a zone map.
		plan := graphRows(t, ctx, conn, "explain select s from plain as `p_1.1` where `p_1.1`.v = 3000007")
		require.Contains(t, fmt.Sprint(plan), "Block Filter Cond: (p_1.1.v = 3000007)")
	})
}
