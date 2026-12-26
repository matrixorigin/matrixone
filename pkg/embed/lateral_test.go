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

func TestLateralMySQL(t *testing.T) {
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
		const database = "issue25376_lateral"
		exec("create database " + database)
		defer exec("drop database " + database)
		exec("use " + database)
		exec("create table p(id int primary key,k int,s varchar(10))")
		exec("insert into p values (1,1,'a'),(2,1,'b'),(3,2,'c'),(4,3,'d'),(5,null,'e')")
		exec("create table c(k int,v int,s varchar(10)) partition by hash(k) partitions 3")
		exec("insert into c values (1,7,'a1'),(1,7,'a2'),(1,3,'b1'),(2,9,'c1')")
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
		const match = " from c where c.k=p.k"
		const page = "select id,x.v from p left join lateral (select v" + match + " order by v desc,s limit "
		for _, tc := range []struct {
			name, q string
			want    []string
		}{
			{"implicit", "select id,x.m,x.n from p join lateral (select max(v), count(*)" + match + ") x(m,n) on true", []string{"1,7,3", "2,7,3", "3,9,1", "4,NULL,0", "5,NULL,0"}},
			{"explicit", "select id,x.n from p inner join lateral (select count(*) n" + match + " group by k) x on true", []string{"1,3", "2,3", "3,1"}},
			{"having", "select id,x.n from p left outer join lateral (select count(*) n" + match + " group by k having count(*)>1) x on true", []string{"1,3", "2,3", "3,NULL", "4,NULL", "5,NULL"}},
			{"page", page + "2 offset 1) x on true", []string{"1,7", "1,3", "2,7", "2,3", "3,NULL", "4,NULL", "5,NULL"}},
			{"on", page + "1) x on x.v<8", []string{"1,7", "2,7", "3,NULL", "4,NULL", "5,NULL"}},
			{"zero", page + "0) x on true", []string{"1,NULL", "2,NULL", "3,NULL", "4,NULL", "5,NULL"}},
			{"distinct", "select id,x.v from p, lateral (select distinct v" + match + ") x", []string{"1,7", "1,3", "2,7", "2,3", "3,9"}},
			{"union", "select id,x.v from p cross join lateral (select v" + match + " union select p.k) x", []string{"1,7", "1,3", "1,1", "2,7", "2,3", "2,1", "3,9", "3,2", "4,3", "5,NULL"}},
			{"union_all", "select id,x.v from p join lateral (select v" + match + " union all select p.k) x on true where id=1", []string{"1,7", "1,7", "1,3", "1,1"}},
			{"window", "select id,x.r from p join lateral (select row_number() over(order by s) r" + match + ") x on true", []string{"1,1", "1,2", "1,3", "2,1", "2,2", "2,3", "3,1"}},
			{"range", "select id,x.n from p, lateral (select count(*) n from c where (k between p.k and p.k+1 and v>3) or p.k is null) x", []string{"1,3", "2,3", "3,1", "4,0", "5,4"}},
			{"like", "select id,x.v from p, lateral (select v from c where c.s like concat(p.s,'%')) x", []string{"1,7", "1,7", "2,3", "3,9"}},
			{"chain", "select id,y.j from p join lateral (select p.k+1) x(i) on true left join lateral (select x.i+p.id) y(j) on true", []string{"1,3", "2,4", "3,6", "4,8", "5,NULL"}},
			{"nested", "select id,x.j from p join lateral (select y.j from c join lateral (select c.v+p.id) y(j) on true where c.k=p.k) x on true", []string{"1,8", "1,8", "1,4", "2,9", "2,9", "2,5", "3,12"}},
			{"cte", "with a as (select id,k from p where id<3) select id,x.v from a, lateral (select v from c where c.k=a.k and v<7) x", []string{"1,3", "2,3"}},
			{"empty", "select id,x.n from (select * from p where id<0) a, lateral (select count(*) n from c where c.k=a.k) x", nil},
			{"outer_select", "select id,(select count(*) from (select v" + match + " order by v limit 2) d) from p", []string{"1,2", "2,2", "3,1", "4,0", "5,0"}},
			{"outer_where", "select id from p where exists(select 1 from (select p.k as a) d where d.a=1)", []string{"1", "2"}},
			{"having_empty", "select id,x.n from p join lateral (select count(*) n" + match + " having count(*)=0) x on true", []string{"4,0", "5,0"}},
			{"outer_expression", "select id,x.n from p, lateral (select count(*)+p.id n" + match + ") x", []string{"1,4", "2,5", "3,4", "4,4", "5,5"}},
			{"comma_scope", "select p.id,x.j from p, c join lateral (select p.id+c.v j) x on true where c.k=p.k", []string{"1,8", "1,8", "1,4", "2,9", "2,9", "2,5", "3,12"}},
			{"deep", "select id from p where exists(select 1 where exists(select 1 from (select v" + match + ") d))", []string{"1", "2", "3"}},
			{"nested_exists", "select id,(select count(*) from (select a.id from p a where exists(select 1 from c where c.k=p.k and c.k=a.k) order by 1 limit 2) d) from p", []string{"1,2", "2,2", "3,1", "4,0", "5,0"}},
			{"membership", "select id from p where p.k in (select d.k from (select k" + match + " order by v limit 1) d)", []string{"1", "2", "3"}},
			{"early_stop", "select 1 from p join lateral (select v" + match + ") x on true limit 1", []string{"1"}},
		} {
			t.Run(tc.name, func(t *testing.T) { check(t, tc.q, tc.want...) })
		}
		t.Run("prepare", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "prepare lp from '"+page+"?) x on true'")
			require.NoError(t, err)
			defer conn.ExecContext(ctx, "deallocate prepare lp")
			_, err = conn.ExecContext(ctx, "set @n=1")
			require.NoError(t, err)
			check(t, "execute lp using @n", "1,7", "2,7", "3,9", "4,NULL", "5,NULL")
			_, err = conn.ExecContext(ctx, "set @n=0")
			require.NoError(t, err)
			check(t, "execute lp using @n", "1,NULL", "2,NULL", "3,NULL", "4,NULL", "5,NULL")
		})
		t.Run("view", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create view lp as "+page+"1) x on true")
			require.NoError(t, err)
			check(t, "select * from lp", "1,7", "2,7", "3,9", "4,NULL", "5,NULL")
		})
		for _, prefix := range []string{"explain ", "explain analyze "} {
			t.Run(prefix, func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, prefix+page+"1) x on true")
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				for rows.Next() {
				}
				require.NoError(t, rows.Err())
			})
		}
		t.Run("cardinality_error", func(t *testing.T) {
			var v sql.NullInt64
			err := conn.QueryRowContext(ctx, "select (select d.v from (select v"+match+" order by v limit 2) d) from p where p.id=1").Scan(&v)
			var me *mysql.MySQLError
			require.ErrorAs(t, err, &me)
			require.Equal(t, uint16(1242), me.Number)
			check(t, "select count(*) from c", "4")
		})
		t.Run("scope", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "select * from p join (select p.k) d on true")
			var me *mysql.MySQLError
			require.ErrorAs(t, err, &me)
			require.Equal(t, uint16(1054), me.Number)
			check(t, "select count(*) from p", "5")
		})
	})
}
