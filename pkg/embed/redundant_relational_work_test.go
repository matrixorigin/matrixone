// Copyright 2023 Matrix Origin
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
	"regexp"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestRedundantRelationalWorkSQL(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		query := func(t *testing.T, stmt string, args ...any) ([][]sql.NullString, []string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, stmt, args...)
			require.NoError(t, err, stmt)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			meta := make([]string, len(cols))
			for i, col := range cols {
				n, hasNull := col.Nullable()
				p, s, hasDecimal := col.DecimalSize()
				meta[i] = fmt.Sprintf("%s/%s/%t/%t/%d/%d/%t", col.Name(), col.DatabaseTypeName(), n, hasNull, p, s, hasDecimal)
			}
			var result [][]sql.NullString
			for rows.Next() {
				row := make([]sql.NullString, len(cols))
				dest := make([]any, len(cols))
				for i := range row {
					dest[i] = &row[i]
				}
				require.NoError(t, rows.Scan(dest...))
				result = append(result, row)
			}
			require.NoError(t, rows.Err(), stmt)
			return result, meta
		}
		explain := func(t *testing.T, prefix, stmt string) string {
			t.Helper()
			rows, _ := query(t, prefix+stmt)
			lines := make([]string, len(rows))
			for i, row := range rows {
				require.Len(t, row, 1)
				lines[i] = row[0].String
			}
			return strings.ToLower(strings.Join(lines, "\n"))
		}
		row := func(values ...string) []sql.NullString {
			result := make([]sql.NullString, len(values))
			for i, value := range values {
				result[i] = sql.NullString{String: value, Valid: true}
			}
			return result
		}

		exec("create database redundant_relational_work")
		defer exec("drop database redundant_relational_work")
		exec("use redundant_relational_work")
		exec("create table fact(k bigint not null primary key, v bigint not null)")
		exec("insert into fact values (1,1),(2,1),(3,2)")
		exec("create table l(k int not null primary key)")
		exec("create table r(id int not null primary key)")
		exec("insert into l values (-2147483648),(2),(3),(2147483647)")
		exec("insert into r values (-2147483648),(2),(2147483647)")
		exec("create table dup(k bigint, v bigint not null, seq int, primary key(v,seq))")
		exec("insert into dup values (1,1,1),(1,1,2),(null,1,3),(2,2,1)")

		t.Run("unique_count", func(t *testing.T) {
			const target = "select v,count(distinct k) as n from fact group by v order by v"
			const control = "select v,count(k) as n from fact group by v order by v"
			actual, actualMeta := query(t, target)
			expected, expectedMeta := query(t, control)
			require.Equal(t, [][]sql.NullString{row("1", "2"), row("2", "1")}, actual)
			require.Equal(t, expected, actual)
			require.Equal(t, expectedMeta, actualMeta)
			agg := regexp.MustCompile("(?m)^.*(aggregate functions|group key):.*$")
			controlPlan := agg.FindAllString(explain(t, "explain verbose ", control), -1)
			require.Len(t, controlPlan, 2)
			targetPlan := agg.FindAllString(explain(t, "explain verbose ", target), -1)
			require.Len(t, targetPlan, 2, targetPlan)
			require.NotContains(t, strings.Join(targetPlan, "\n"), "distinct")
			nonUnique, _ := query(t, "select v,count(distinct k),count(k) from dup group by v order by v")
			require.Equal(t, [][]sql.NullString{row("1", "1", "2"), row("2", "1", "1")}, nonUnique)
			multiplied, _ := query(t, "select f.v,count(distinct f.k),count(f.k) from fact f join dup d on f.v=d.v group by f.v order by f.v")
			require.Equal(t, [][]sql.NullString{row("1", "2", "6"), row("2", "1", "1")}, multiplied)
		})

		t.Run("implied_join_key", func(t *testing.T) {
			const direct = "select count(*),sum(l.k) from l join r on l.k=r.id"
			control := explain(t, "explain verbose ", direct)
			require.Contains(t, control, "hashonpk")
			for _, target := range []string{direct + " and l.k+0=r.id+0",
				"select count(*),sum(l.k) from l join r on r.id+0=0+l.k and l.k=r.id"} {
				got, _ := query(t, target)
				require.Equal(t, [][]sql.NullString{row("3", "1")}, got)
				plan := explain(t, "explain verbose ", target)
				require.Contains(t, plan, "hashonpk")
				joinCond := regexp.MustCompile("(?m)^.*join conds?:.*$")
				require.NotEmpty(t, joinCond.FindString(control), control)
				require.Equal(t, joinCond.FindString(control), joinCond.FindString(plan))
			}
			got, _ := query(t, direct+" and l.k+0=cast(r.id as signed)-1")
			require.Equal(t, [][]sql.NullString{{{String: "0", Valid: true}, {}}}, got)
			got, _ = query(t, "select count(*),sum(l.k) from l join r on l.k+0=r.id+0")
			require.Equal(t, [][]sql.NullString{row("3", "1")}, got)
		})

		t.Run("scalar_offset", func(t *testing.T) {
			const base = "select sum(k) as total from fact"
			got, meta := query(t, base+" limit 1 offset 1")
			_, controlMeta := query(t, base+" limit 0")
			require.Empty(t, got)
			require.Equal(t, controlMeta, meta)
			target := explain(t, "explain phyplan analyze ", base+" limit 1 offset 1")
			require.NotRegexp(t, "── (tablescan|group)\\b", target)
			require.Regexp(t, "── (tablescan|group)\\b", explain(t, "explain phyplan analyze ", base+" limit 1 offset 0"))
			got, _ = query(t, base+" limit 1 offset ?", 0)
			require.Equal(t, [][]sql.NullString{row("6")}, got)
			got, _ = query(t, "select sum(k) from fact group by v order by v limit 1 offset 1")
			require.Equal(t, [][]sql.NullString{row("3")}, got)
			require.Regexp(t, "── (tablescan|group)\\b",
				explain(t, "explain phyplan analyze ", "select sum(k+1) from fact limit 1 offset 1"))
		})

		t.Run("empty_minus_all", func(t *testing.T) {
			const target = "select k from (select k from l limit 0) e minus all select id from r"
			got, meta := query(t, target)
			_, controlMeta := query(t, "select k from l limit 0")
			require.Empty(t, got)
			require.Equal(t, controlMeta, meta)
			physical := explain(t, "explain phyplan analyze ", target)
			require.NotRegexp(t, "── (minus all|tablescan)\\b", physical)
			got, _ = query(t, "select k from (select k from l limit ?) e minus all select id from r", 4)
			require.Equal(t, [][]sql.NullString{row("3")}, got)
			const rhs = "select k from (select k from l limit 0) e minus all select id+1 from r where id<2147483647"
			require.Regexp(t, "── minus all\\b", explain(t, "explain phyplan analyze ", rhs))
		})

		t.Run("empty_minus_all_checks_right_table_privileges", func(t *testing.T) {
			exec("create role rw_plan_reader")
			defer exec("drop role rw_plan_reader")
			exec("grant connect on account * to rw_plan_reader")
			exec("grant select on table redundant_relational_work.l to rw_plan_reader")
			exec("create user rw_plan_user identified by '111' default role rw_plan_reader")
			defer exec("drop user rw_plan_user")
			dsn := fmt.Sprintf("rw_plan_user:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
			reader, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer reader.Close()
			const left = "select k from (select k from redundant_relational_work.l limit 0) e"
			const target = left + " minus all select id from redundant_relational_work.r"
			_, err = reader.ExecContext(ctx, left)
			require.NoError(t, err)
			_, err = reader.ExecContext(ctx, target)
			require.ErrorContains(t, err, "privilege")
			exec("grant select on table redundant_relational_work.r to rw_plan_reader")
			rows, err := reader.QueryContext(ctx, target)
			require.NoError(t, err)
			defer rows.Close()
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	})
}
