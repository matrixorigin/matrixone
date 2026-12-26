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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestLateralGuardMySQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=5s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		const database = "issue25376_guard"
		exec("create database " + database)
		defer exec("drop database " + database)
		exec("use " + database)

		exec("create table p(id int primary key, k int)")
		exec("insert into p values(1,10),(2,20)")
		exec("create table q(k int)")
		exec("insert into q values(1)")
		exec("create table dv(id int primary key, v decimal(12,0))")
		exec("insert into dv values(1,100000000),(2,1),(3,1)")
		exec("create table wsrc(id int primary key, v int)")
		exec("insert into wsrc values(1,10),(2,10),(3,20)")
		exec("create function lateral(x int) returns int language sql as '$1'")

		query := func(t *testing.T, q string) ([]string, error) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, q)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var got []string
			for rows.Next() {
				refs := make([]any, len(cols))
				values := make([]sql.NullString, len(cols))
				for i := range refs {
					refs[i] = &values[i]
				}
				require.NoError(t, rows.Scan(refs...))
				record := make([]string, len(cols))
				for i, val := range values {
					record[i] = "NULL"
					if val.Valid {
						record[i] = val.String
					}
				}
				got = append(got, strings.Join(record, ","))
			}
			return got, rows.Err()
		}

		for _, tc := range []struct {
			name, sql string
			want      []string
		}{
			{"comma_scalar_udf", "select 1, lateral((select 7))", []string{"1,7"}},
			{"ifnull_scalar_udf", "select ifnull(lateral((select 7)), 0)", []string{"7"}},
			{"paren_scalar_udf", "select (lateral((select 7)))", []string{"7"}},
			{"subquery_from_then_comma_udf", "select (select 1 from q), lateral((select 7))", []string{"1,7"}},
			{"comma_lateral_positive", "select p.id, x.k from p, lateral ((select p.k)) x order by p.id", []string{"1,10", "2,20"}},
			{"paren_lateral_positive", "select x.v from (lateral (select 7 v) x)", []string{"7"}},
			{"on_then_comma_lateral", "select x.k from q join q q2 on q.k = q2.k, lateral (select q.k) x", []string{"1"}},
			{"alias_id_not_brace", "select k lateral from q", []string{"1"}},
			{"allow_median_decimal", "select a.s, x.z from (select median(v) s from dv) a join lateral (select a.s z) x on true", []string{"1.0,1.0"}},
			{"allow_bit_xor", "select a.s, x.z from (select bit_xor(id) s from dv) a join lateral (select a.s z) x on true", []string{"0,0"}},
			{"allow_single_row_var_pop", "select a.id, a.s, x.z from (select id, var_pop(v) s from dv group by id) a join lateral (select a.s z) x on true order by a.id", []string{"1,0.000000,0.000000", "2,0.000000,0.000000", "3,0.000000,0.000000"}},
			{"cte_window_variant1", "with w as (select id, v, row_number() over (order by v) rn from wsrc) select b.id, y.z from w b join (select a.id, x.z from w a join lateral (select a.rn z) x on true) y on b.id = y.id order by b.id", []string{"1,1", "2,2", "3,3"}},
			{"cte_window_variant2", "with w as (select s.v, row_number() over (order by s.v) rn from (select v from wsrc) s) select b.rn, y.z from w b join (select a.rn, x.z from w a join lateral (select a.rn z) x on true) y on b.rn = y.rn order by b.rn", []string{"1,1", "2,2", "3,3"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := query(t, tc.sql)
				require.NoError(t, err, tc.sql)
				require.ElementsMatch(t, tc.want, got)
			})
		}

		t.Run("legacy_view_comma_scalar_subquery", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create view vl_sub as select 0 as pad, lateral((select 7)) as v")
			require.NoError(t, err)
			got, err := query(t, "select pad, v from vl_sub")
			require.NoError(t, err)
			require.Equal(t, []string{"0,7"}, got)
		})

		for _, tc := range []struct{ name, sql, msg string }{
			{"var_pop_decimal", "select a.s, x.z from (select var_pop(v) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"stddev_pop_decimal", "select a.s, x.z from (select stddev_pop(v) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"approx_percentile_decimal", "select a.s, x.z from (select approx_percentile(v, 0.5) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"avg_tw_cache_double", "select a.s, x.z from (select avg_tw_cache(cast(v as double)) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
		} {
			t.Run("reject_"+tc.name, func(t *testing.T) {
				_, err := query(t, tc.sql)
				require.ErrorContains(t, err, tc.msg)
			})
		}
	})
}
