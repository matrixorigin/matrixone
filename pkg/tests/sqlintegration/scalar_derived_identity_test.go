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

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// Issue 35484: a scalar aggregate correlated through a range must return the
// same rows over a derived table as over a table holding that table's rows.
func TestCorrelatedScalarOverDerivedTable(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		defer cleanupSQLIntegration(t, cn, "drop database if exists scalar_derived_identity")
		for _, statement := range []string{
			"drop database if exists scalar_derived_identity",
			"create database scalar_derived_identity",
			"use scalar_derived_identity",
			"create table bag(k int, v int)",
			"insert into bag values(null,7),(null,7),(0,null),(2,10),(2,10),(3,5)",
			"create table uniq(k int, v int, unique key(k))",
			"insert into uniq values(null,1),(null,1),(1,1),(2,2)",
			"create table pair(k int, v int, w int, primary key(k,v))",
			"insert into pair values(1,1,5),(1,2,5),(2,1,5),(2,2,null)",
			"create table inner_rows(k int, v int)",
			"insert into inner_rows values(null,100),(1,1),(1,null),(2,2),(2,2),(3,9)",
		} {
			execSQLRequire(t, ctx, db, statement)
		}
		read := func(t *testing.T, query string) (columns, result []string) {
			t.Helper()
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			columns, err = rows.Columns()
			require.NoError(t, err)
			for rows.Next() {
				values := make([]sql.NullString, len(columns))
				args := make([]any, len(columns))
				for i := range values {
					args[i] = &values[i]
				}
				require.NoError(t, rows.Scan(args...))
				fields := make([]string, len(columns))
				for i, v := range values {
					fields[i] = "NULL"
					if v.Valid {
						fields[i] = v.String
					}
				}
				result = append(result, strings.Join(fields, ":"))
			}
			require.NoError(t, rows.Err(), query)
			return columns, result
		}
		consumers := []string{
			`select g.*, (select max(r.v) from inner_rows r where r.k<=g.k) m from %s g`,
			`select g.k, (select count(*) from inner_rows r where r.k<g.k) c, (select sum(r.v) from inner_rows r where r.k>=g.v) s from %s g`,
			`select * from %s g where (select max(r.v) from inner_rows r where r.k<=g.k)=2`,
			`select count(*) from %s g where (select count(r.v) from inner_rows r where r.k<=g.k)=0`,
			`select g.v, count(*) from %s g where (select max(r.v) from inner_rows r where r.k<=g.k)>0 group by g.v`,
			`select g.k, case when g.k>1 then (select max(r.v) from inner_rows r where r.k<=g.k) else -1 end x from %s g`,
			`select g.k, exists(select 1 from inner_rows r where r.k=g.k) e, (select min(r.v) from inner_rows r where r.k<=g.k) m from %s g`,
			`select h.k from (select * from %s g where (select max(r.v) from inner_rows r where r.k<=g.k)>1) h where h.v is not null`,
			`select o.k, (select max(x.v) from %s x where x.k<=o.k) m, (select count(*) from %[1]s x where x.k<=o.k) c from inner_rows o`,
			`select g.k from %s g where g.k > (select avg(r.k) from inner_rows r where r.v<=g.v)`,
		}
		for i, source := range []string{
			// One row per row of one table.
			`select k,v from bag`,
			`select k,v from bag where v is not null`,
			`select v as k,k as v from bag`,
			`select k,v from (select v,k from bag where k is not null) f where f.k>0`,
			`select k,k as v from bag`,
			`select k,v from bag order by v desc,k`,
			`select k,v from uniq`,
			`select v as k,k as v from uniq`,
			`select k,v from pair`,
			`select w as k,k as v from pair`,
			`select k,v from bag where k in (select k from uniq)`,
			`select k,v from bag where false`,
			// Rows of another kind.
			`select k,v+1 as v from bag`,
			`select k,v from bag union all select k,v from bag`,
			`select k,v from bag union select k,v from bag`,
			`select distinct k,v from bag`,
			`select k,max(v) as v from bag group by k`,
			`select a.k,b.v from bag a join bag b on a.k=b.k`,
			`select a.k,b.v from bag a left join uniq b on a.k=b.k`,
			`select k,v from bag order by k desc,v limit 3`,
			`select k,cast(row_number() over(order by k,v) as signed) as v from bag`,
		} {
			t.Run(source, func(t *testing.T) {
				table := fmt.Sprintf("source_%d", i)
				execSQLRequire(t, ctx, db, "create table "+table+"(k int,v int)")
				execSQLRequire(t, ctx, db, "insert into "+table+" "+source)
				for _, consumer := range consumers {
					columns, want := read(t, fmt.Sprintf(consumer, table))
					query := fmt.Sprintf(consumer, "("+source+")")
					gotColumns, got := read(t, query)
					require.Equal(t, columns, gotColumns, query)
					require.ElementsMatch(t, want, got, query)
				}
			})
		}
		t.Run("correlated derived table", func(t *testing.T) {
			for _, table := range []string{"bag", "uniq", "pair"} {
				const sub = `(select max(r.v) from inner_rows r where r.k<=g.k)>=o.v`
				_, want := read(t, `select o.k,o.v from inner_rows o where exists(select 1 from `+table+` g where g.k=o.k and `+sub+`)`)
				_, got := read(t, `select o.k,o.v from inner_rows o where exists(select 1 from (select k,v from `+table+` where k=o.k) g where `+sub+`)`)
				require.ElementsMatch(t, want, got, table)
			}
		})
		t.Run("more than one row", func(t *testing.T) {
			_, err := db.ExecContext(ctx, `select (select r.v from inner_rows r where r.k<=g.k) from (select k from bag) g`)
			var serverErr *mysql.MySQLError
			require.ErrorAs(t, err, &serverErr)
			require.EqualValues(t, 1242, serverErr.Number)
		})
		t.Run("unselected branch", func(t *testing.T) {
			execSQLRequire(t, ctx, db, "create table lowest(k bigint)")
			execSQLRequire(t, ctx, db, "insert into lowest values(-9223372036854775808)")
			for _, tables := range [][2]string{
				{"(select k from uniq where k>0)", "lowest"},
				{"(select k from uniq where k>0)", "(select k from lowest)"},
				{"(select k from uniq where k>0)", "(select k from lowest where abs(k)>0)"},
			} {
				query := `select case when g.k%s0 then (select max(i.k) from ` + tables[1] + ` i where abs(i.k)<=g.k) else 42 end from ` + tables[0] + ` g`
				_, got := read(t, fmt.Sprintf(query, "<"))
				require.Equal(t, []string{"42", "42"}, got)
				_, err := db.ExecContext(ctx, fmt.Sprintf(query, ">"))
				require.ErrorContains(t, err, "out of range", "a selected branch must still fail")
			}
		})
		t.Run("statements that store the rows", func(t *testing.T) {
			const query = `select * from (select k,v from bag) g where (select max(r.v) from inner_rows r where r.k<=g.k)>1`
			_, want := read(t, query)
			require.NotEmpty(t, want)
			execSQLRequire(t, ctx, db, "create table stored as "+query)
			execSQLRequire(t, ctx, db, "create view viewed as "+query)
			for _, name := range []string{"stored", "viewed"} {
				columns, got := read(t, "select * from "+name)
				require.Equal(t, []string{"k", "v"}, columns)
				require.ElementsMatch(t, want, got)
			}
		})
	})
}
