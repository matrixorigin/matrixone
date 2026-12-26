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

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestLateralReplayMySQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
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
		const database = "issue25376_replay"
		exec("create database " + database)
		defer exec("drop database " + database)
		exec("use " + database)
		exec("create table p(id int primary key,k int)")
		exec("insert into p values(1,1),(2,2),(3,2),(4,null)")
		exec("create table c(id int primary key,k int,v int)")
		exec("insert into c values(1,1,10),(2,1,20),(3,2,30)")
		exec("create table t4(`lateral` int)")
		exec("insert into t4 values(7)")
		check := func(t *testing.T, q string, want ...string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, q)
			require.NoError(t, err, q)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var got []string
			for rows.Next() {
				values := make([]sql.NullString, len(cols))
				refs := make([]any, len(cols))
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
			require.NoError(t, rows.Err())
			require.ElementsMatch(t, want, got, q)
		}
		const sub = "(select d.v from (select v from c where c.k=p.k order by v limit 2) d)"
		for _, tc := range []struct {
			name, sql string
			want      []string
		}{
			{"case", "select p.id,case when p.k=2 then " + sub + " else 0 end from p", []string{"1,0", "2,30", "3,30", "4,0"}},
			{"if", "select p.id,if(p.k=2," + sub + ",0) from p", []string{"1,0", "2,30", "3,30", "4,0"}},
			{"ifnull", "select p.id,ifnull(nullif(p.k,2)," + sub + ") from p", []string{"1,1", "2,30", "3,30", "4,NULL"}},
			{"coalesce", "select p.id,coalesce(p.k," + sub + ",0) from p", []string{"1,1", "2,2", "3,2", "4,0"}},
			{"shared_key", "select p.id,case when id=2 then (select d.v from (select v from c where c.k=p.k order by v limit 2) d) else 0 end from p", []string{"1,0", "2,30", "3,0", "4,0"}},
			{"parenthesis", "select p.id,x.k from p join (lateral (select p.k) x(k)) on true", []string{"1,1", "2,2", "3,2", "4,NULL"}},
			{"independent", "select x.z from p right join lateral (select 7 z) x on false", []string{"7"}},
			{"multi_window", "select w.id,w.a,w.b,x.z from (select id,row_number() over(order by id) a,row_number() over(order by id desc) b from p) w join lateral (select w.a+w.b as z) x on true", []string{"1,1,4,5", "2,2,3,5", "3,3,2,5", "4,4,1,5"}},
			{"partition_window", "select w.id,x.z from (select id,row_number() over(partition by k order by id) a,row_number() over(partition by k order by id desc) b from p) w join lateral (select w.a+w.b z) x on true", []string{"1,2", "2,3", "3,3", "4,2"}},
			{"outer_group", "select p.id,(select count(*) from (select v from c where c.k=p.k limit 1) d) from p group by p.id", []string{"1,1", "2,1", "3,1", "4,0"}},
			{"outer_having", "select p.id from p group by p.id having exists(select 1 from (select v from c where c.k=p.k limit 1) d)", []string{"1", "2", "3"}},
			{"union_right", "select p.id,x.v from p join lateral ((select p.k v) union all (select v from c where c.k=p.k limit 1)) x on true where p.id>1", []string{"2,2", "2,30", "3,2", "3,30", "4,NULL"}},
			{"union_left", "select p.id,x.v from p join lateral ((select v from c where c.k=p.k limit 1) union (select p.k v)) x on true where p.id>1", []string{"2,2", "2,30", "3,2", "3,30", "4,NULL"}},
			{"union_hidden", "select p.id from p join lateral ((select p.k v) union all (select v from c where c.k=p.k limit 1 offset 1)) x on true", []string{"1", "1", "2", "3", "4"}},
			{"transparent", "select o.id from p o where exists (select 1 from (select c.k from c where c.v=o.k*10) a join lateral (select a.k+1 v) x on x.v>0)", []string{"1", "2", "3"}},
			{"on_subquery", "select p.id from p join lateral (select p.k k) x on exists(select 1 from (select v from c where c.k=x.k limit 1) d)", []string{"1", "2", "3"}},
			{"outer_comma", "select p.id from p where exists(select 1 from c, lateral (select p.k+c.v z) x where x.z>0)", []string{"1", "2", "3"}},
			{"unordered_page", "select p.id,x.v=y.z-p.id from p join lateral (select v from c where c.k=p.k limit 1) x on true join lateral (select p.id+x.v z) y on true", []string{"1,1", "2,1", "3,1"}},
			{"aggregate_branch", "select sum(case when p.k=2 then " + sub + " else 0 end) from p", []string{"60"}},
			{"no_match", "select p.id,x.n,x.v from p join lateral (select count(*) n,sum(v) v from c where c.k=p.k and c.id<0) x on true", []string{"1,0,NULL", "2,0,NULL", "3,0,NULL", "4,0,NULL"}},
			{"rank", "select a.id,x.z from (select id,rank() over(order by k) r from p where k is not null) a join lateral (select a.r+1 z) x on true", []string{"1,2", "2,3", "3,3"}},
			{"chain", "select p.id,x.v,y.z from p join lateral (select v from c where c.k=p.k order by c.id limit 1) x on true join lateral (select p.id+x.v z) y on true", []string{"1,10,11", "2,30,32", "3,30,33"}},
		} {
			t.Run(tc.name, func(t *testing.T) { check(t, tc.sql, tc.want...) })
		}
		t.Run("taken", func(t *testing.T) {
			var v sql.NullInt64
			err := conn.QueryRowContext(ctx, "select case when p.k=1 then "+sub+" else 0 end from p where p.id=1").Scan(&v)
			var me *mysql.MySQLError
			require.ErrorAs(t, err, &me)
			require.Equal(t, uint16(1242), me.Number)
		})
		for _, name := range []string{"t4.lateral", "lateral"} {
			t.Run("view_"+name, func(t *testing.T) {
				_, err := conn.ExecContext(ctx, "create view v4 as select "+name+" as v from t4")
				require.NoError(t, err)
				defer conn.ExecContext(ctx, "drop view v4")
				check(t, "select v from v4", "7")
			})
		}
		for i, bound := range []string{"limit nextval('1')", "limit 1 offset nextval('2')"} {
			t.Run(bound, func(t *testing.T) {
				name := fmt.Sprint(i + 1)
				_, err := conn.ExecContext(ctx, "create sequence `"+name+"` start 1")
				require.NoError(t, err)
				rows, err := conn.QueryContext(ctx, "select p.k,x.v from p join lateral (select v from c where c.k=p.k order by v "+bound+") x on true")
				if err == nil {
					defer rows.Close()
					for rows.Next() {
					}
					err = rows.Err()
				}
				check(t, "select nextval('"+name+"')", "1")
				require.ErrorContains(t, err, "LATERAL")
			})
		}
	})
}
