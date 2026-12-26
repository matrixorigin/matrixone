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

func TestLateralBoundaryMySQL(t *testing.T) {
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
		const database = "issue25376_boundary"
		exec("create database " + database)
		defer exec("drop database " + database)
		exec("use " + database)
		var charset string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@character_set_client").Scan(&charset))
		require.Equal(t, "utf8mb4", charset)
		exec("create table p(id int primary key,k int)")
		exec("insert into p values(1,1),(2,1),(3,null)")
		exec("create table c(k int,v bigint)")
		exec("insert into c values(1,0),(1,-1),(2,8)")
		exec("create table q(k int)")
		exec("insert into q values(1)")
		exec("create table txt(k int,s varchar(8) collate utf8mb4_general_ci)")
		exec("insert into txt values(1,'a'),(1,'A'),(2,'7x')")
		exec("create table f(v double)")
		exec("insert into f values(1e16),(-1e16),(1)")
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
		const page = " (select d.v from (select v from c where c.k=p.k limit 2) d)"
		for _, tc := range []struct {
			name, sql string
			want      []string
		}{
			{"table", "select x.k from q join lateral (table q) x on true", []string{"1"}},
			{"table_union", "select x.k from q join lateral (table q union all select q.k+1) x on true", []string{"1", "2"}},
			{"cte", "with s as (select k,count(*) n from c group by k) select a.k,x.n from s a join lateral (select b.n from s b where b.k=a.k) x on true order by a.k", []string{"1,2", "2,1"}},
			{"window", "select p.id,x.k,x.z from p join lateral (select s.k,sum(s.v+p.k) over(partition by s.k) z from (select k,v from c) s) x on true where p.id=1", []string{"1,1,1", "1,1,1", "1,2,9"}},
			{"independent_arm", "select q.k,x.v from q join lateral ((select q.k+1 v) union all (select k from q limit 1)) x on true", []string{"1,2", "1,1"}},
			{"multi_window", "select q.k,x.v,x.s,x.n from q join lateral (select v,sum(v+q.k) over(partition by k) s,count(*) over(partition by v) n from c) x on true", []string{"1,0,1,1", "1,-1,1,1", "1,8,9,1"}},
			{"rollup", "select q.k,count(*),(select count(*) from (select c.k from c where c.k=q.k limit 1) d) from q group by q.k with rollup", []string{"1,1,1", "NULL,1,0"}},
			{"null_rollup", "select p.k,count(*),(select count(*) from (select c.k from c where c.k=p.k limit 1) d) from p group by p.k with rollup", []string{"1,2,1", "NULL,1,0", "NULL,3,0"}},
			{"subtotals", "select p.k,p.id,count(*),(select count(*) from (select c.k from c where c.k=p.id limit 1) d) from p where p.id<3 group by p.k,p.id with rollup", []string{"1,1,1,1", "1,2,1,1", "1,NULL,2,0", "NULL,NULL,2,0"}},
			{"case", "select p.id,case when p.id=1 then 0 in" + page + " else false end from p", []string{"1,1", "2,0", "3,0"}},
			{"empty", "select p.id,null in" + page + ",0 > all" + page + " from p", []string{"1,NULL,0", "2,NULL,0", "3,0,1"}},
			{"collation", "select a.s,a.s in (select d.s from (select b.s from txt b where b.k=a.k and binary b.s=binary 'a' limit 2) d) from txt a where a.k=1", []string{"a,1", "A,1"}},
			{"exact_sum", "select a.s,x.z from (select sum(v) s from c) a join lateral (select a.s z) x on true", []string{"7,7"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := query(t, tc.sql)
				require.NoError(t, err, tc.sql)
				require.ElementsMatch(t, tc.want, got)
			})
		}
		t.Run("empty_rollup", func(t *testing.T) {
			// Match the engine's empty ROLLUP cardinality and require an
			// empty COUNT for every subtotal it emits.
			const clause = " from q where q.k<0 group by q.k with rollup"
			want, err := query(t, "select q.k,count(*),0"+clause)
			require.NoError(t, err)
			got, err := query(t, "select q.k,count(*),(select count(*) from (select c.k from c where c.k=q.k limit 1) d)"+clause)
			require.NoError(t, err)
			require.ElementsMatch(t, want, got)
		})
		t.Run("legacy_insert", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create table lateral(k int)")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "insert into lateral (select 7)")
			require.NoError(t, err)
			got, err := query(t, "select k from lateral")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})
		t.Run("legacy_view", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create function lateral(x int) returns int language sql as '$1'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create view vl as select lateral((7)) as v")
			require.NoError(t, err)
			got, err := query(t, "select v from vl")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})
		t.Run("sequence", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create sequence `1` start 1")
			require.NoError(t, err)
			_, denied := query(t, "select case when p.id=1 then cast(nextval('1') as signed) < any"+page+" else false end from p")
			got, err := query(t, "select nextval('1')")
			require.NoError(t, err)
			require.Equal(t, []string{"1"}, got)
			require.ErrorContains(t, denied, "quantified")
		})
		for _, tc := range []struct{ name, sql, msg string }{
			{"float_replay", "select a.s,x.z from (select sum(v) s from f) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"ci_distinct", "select a.s,x.z from (select distinct s from txt) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"unsafe_case", "select case when p.id=1 then cast(if(p.id=1,'0','bad') as double) in" + page + " else false end from p", "unsafe comparison"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := query(t, tc.sql)
				require.ErrorContains(t, err, tc.msg)
			})
		}
	})
}
