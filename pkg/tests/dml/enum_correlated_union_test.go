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

package dml

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestEnumCorrelatedUnionWithEquivalentMembers(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1)
		execSQLDB(t, ctx, db, "set session sql_mode=''")
		execSQLDB(t, ctx, db, "create table union_outer(k int)")
		execSQLDB(t, ctx, db, "create table union_inner(k int, e enum('one','ONE','two') collate utf8mb4_general_ci, g int)")
		execSQLDB(t, ctx, db, "insert into union_outer values (1),(2),(3),(4),(null)")
		execSQLDB(t, ctx, db, "insert into union_inner values (1,1,1),(2,2,1),(3,3,1)")
		intRows := func(t *testing.T, query string) []int {
			t.Helper()
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()
			var result []int
			for rows.Next() {
				var value int
				require.NoError(t, rows.Scan(&value))
				result = append(result, value)
			}
			require.NoError(t, rows.Err())
			return result
		}

		branch := "select distinct e from union_inner i where i.k<o.k"
		reversed := "select distinct e from union_inner i where o.k>i.k"
		ordinary := "select distinct k from union_inner i where i.k<o.k"
		notEqual := "select distinct e from union_inner i where i.k<>o.k"
		tuple := "select distinct e,g from union_inner i where i.k<o.k"
		upperOnly := "select distinct e from union_inner i where i.k<o.k and i.k=2"
		for _, test := range []struct {
			name, predicate string
			want            int
		}{
			{"exists", "exists ((" + branch + ") union (" + branch + "))", 3},
			{"not exists", "not exists ((" + branch + ") union (" + branch + "))", 2},
			{"exists outer operand first", "exists ((" + reversed + ") union (" + reversed + "))", 3},
			{"exists ordinary values", "exists ((" + ordinary + ") union all (" + ordinary + "))", 3},
			{"exists not equal", "exists ((" + notEqual + ") union (" + notEqual + "))", 4},
			{"in", "'one' in (" + branch + " union " + branch + ")", 3},
			{"in case insensitive", "'ONE' in (" + branch + " union " + branch + ")", 3},
			{"in binary", "binary 'ONE' in (" + upperOnly + " union " + upperOnly + ")", 2},
			{"in binary mismatch", "binary 'one' in (" + upperOnly + " union " + upperOnly + ")", 0},
			{"tuple in case insensitive", "('ONE',1) in (" + tuple + " union " + tuple + ")", 3},
		} {
			t.Run(test.name, func(t *testing.T) {
				var count int
				err := db.QueryRowContext(ctx, "select count(*) from union_outer o where "+test.predicate).Scan(&count)
				require.NoError(t, err)
				require.Equal(t, test.want, count)
			})
		}
		t.Run("grouping uses each outer row's matches", func(t *testing.T) {
			left := "select max(k) from union_inner i where i.k<o.k group by i.g having count(*)>=2"
			right := "select max(k) from union_inner i where i.k<o.k and i.k>0 group by i.g having count(*)>=2"
			var count int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from union_outer o where exists (("+left+") union ("+right+"))").Scan(&count))
			require.Equal(t, 2, count)
		})
		scalar := "(select distinct e from union_inner i where i.k<o.k union select distinct e from union_inner i where i.k<o.k)"
		t.Run("scalar equivalent members", func(t *testing.T) {
			var value string
			require.NoError(t, db.QueryRowContext(ctx, "select lower("+scalar+") from union_outer o where k=3").Scan(&value))
			require.Equal(t, "one", value)
		})
		t.Run("outer-filtered scalar distinct retains ENUM witnesses", func(t *testing.T) {
			from := " from union_outer o join union_inner a on a.k=1 where cast(a.g as char)='1' and o.k=? limit 1"
			for _, strategy := range []struct {
				name, predicate string
			}{
				{"range", "i.k<o.k"},
				{"equality and range", "i.g=a.g and i.k<o.k"},
			} {
				t.Run(strategy.name, func(t *testing.T) {
					scalar := "(select distinct e from union_inner i where " + strategy.predicate + ")"
					qualified := "(" + scalar + "+0) in (1,2)"
					stmt, err := db.PrepareContext(ctx, "select "+qualified+","+qualified+from)
					require.NoError(t, err)
					defer stmt.Close()

					// DISTINCT collapses 'one' and 'ONE'. Either label converts
					// to zero outside the scalar, so neither copy matches (1,2).
					var left, right bool
					checkSingle := func() {
						t.Helper()
						require.NoError(t, stmt.QueryRowContext(ctx, 3).Scan(&left, &right))
						require.False(t, left)
						require.False(t, right)
					}
					checkSingle()
					err = stmt.QueryRowContext(ctx, 4).Scan(&left, &right)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, err, &mysqlErr)
					require.Equal(t, uint16(1242), mysqlErr.Number)
					checkSingle()
				})
			}

			// Only the second member matches. Check its exact spelling and
			// distinguish arithmetic on the scalar label from arithmetic on e.
			match := " from union_inner i where i.k>=o.k and i.k<=2)"
			witness := "(select distinct e" + match
			query := "select " + witness + "," + witness + "+0,(select e+0" + match + from
			var label string
			var numeric, ordinal int
			require.NoError(t, db.QueryRowContext(ctx, query, 2).Scan(&label, &numeric, &ordinal))
			require.Equal(t, "ONE", label)
			require.Zero(t, numeric)
			require.Equal(t, 2, ordinal)
		})
		t.Run("scalar distinct values", func(t *testing.T) {
			var value string
			err := db.QueryRowContext(ctx, "select "+scalar+" from union_outer o where k=4").Scan(&value)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(1242), mysqlErr.Number)
		})
		t.Run("scalar union distinct applies after correlation", func(t *testing.T) {
			intBranch := "select g from union_inner i where i.k<o.k"
			enumBranch := "select e from union_inner i where i.k<o.k"
			intScalar := "( " + intBranch + " union " + intBranch + " )"
			enumScalar := "( " + enumBranch + " union " + enumBranch + " )"
			var number int
			err := db.QueryRowContext(ctx, "select "+intScalar+" from union_outer o where o.k=3").Scan(&number)
			require.NoError(t, err)
			require.Equal(t, 1, number)
			var value string
			err = db.QueryRowContext(ctx, "select lower("+enumScalar+") from union_outer o where o.k=3").Scan(&value)
			require.NoError(t, err)
			require.Equal(t, "one", value)
			err = db.QueryRowContext(ctx, "select "+intScalar+",lower("+enumScalar+") from union_outer o where o.k=3").Scan(&number, &value)
			require.NoError(t, err)
			require.Equal(t, 1, number)
			require.Equal(t, "one", value)

			var empty sql.NullString
			err = db.QueryRowContext(ctx, "select "+enumScalar+" from union_outer o where o.k=1").Scan(&empty)
			require.NoError(t, err)
			require.False(t, empty.Valid)

			multiBranch := "select k from union_inner i where i.k<o.k"
			err = db.QueryRowContext(ctx, "select ("+multiBranch+" union "+multiBranch+") from union_outer o where o.k=3").Scan(&number)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(1242), mysqlErr.Number)
		})
		t.Run("scalar union preserves repeated outer join rows", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table union_aux(k int)")
			execSQLDB(t, ctx, db, "insert into union_aux values (3),(3),(6),(null)")
			branch := "select g from union_inner i where i.k<o.k"
			t.Run("filtering join controls the outer domain", func(t *testing.T) {
				for _, from := range []string{
					"union_outer o join union_aux a on a.k=o.k",
					"union_aux a join union_outer o on a.k=o.k",
				} {
					query := "select (" + branch + " union " + branch + ") from " + from
					require.Equal(t, []int{1, 1}, intRows(t, query))
					require.Equal(t, []int{1, 1}, intRows(t, query+" where a.k=3"))
				}
				var query string
				for _, from := range []string{
					"union_outer o join union_aux a on a.k>o.k",
					"union_aux a join union_outer o on a.k>o.k",
				} {
					query = "select coalesce((" + branch + " union " + branch + "),-1) from " + from + " where a.k=3 order by 1"
					require.Equal(t, []int{-1, -1, 1, 1}, intRows(t, query))
				}
				query = "select (" + branch + " union " + branch + ") from union_outer o join union_aux a on true where o.k=3 and a.k is null"
				require.Equal(t, []int{1}, intRows(t, query))
				many := "select k from union_inner i where i.k<o.k"
				query = "select if(a.k=3,99,(" + many + " union " + many + ")) from union_outer o join union_aux a on true where o.k=3 and a.k=3"
				require.Equal(t, []int{99, 99}, intRows(t, query))
				query = "select if(a.k=3,99,(" + many + " union " + many + ")) from union_outer o join union_aux a on true where o.k=3 and a.k=6"
				var value int
				err := db.QueryRowContext(ctx, query).Scan(&value)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)
				query = "select count(*) from union_outer o join union_aux a on a.k=o.k where a.k=? and (" + branch + " union " + branch + ")=1"
				stmt, err := db.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer stmt.Close()
				for _, test := range []struct{ gate, want int }{{3, 2}, {6, 0}, {3, 2}} {
					var count int
					require.NoError(t, stmt.QueryRowContext(ctx, test.gate).Scan(&count))
					require.Equal(t, test.want, count)
				}
				agg := "select min(g) from union_inner i where i.k<o.k"
				query = "select (" + agg + " union " + agg + " and i.k>100) from union_outer o join union_aux a on a.k=o.k where o.k=3"
				err = db.QueryRowContext(ctx, query).Scan(&value)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)
				execSQLDB(t, ctx, db, "create table domain_empty(k int)")
				query = "select (" + branch + " union " + branch + ") from union_outer o join domain_empty a on true"
				require.Empty(t, intRows(t, query))
				execSQLDB(t, ctx, db, "create table domain_duplicate(id int primary key, k int)")
				execSQLDB(t, ctx, db, "insert into domain_duplicate values (1,3),(2,3)")
				query = "select (" + branch + " union " + branch + ") from domain_duplicate o join union_aux a on a.k=o.k"
				require.Equal(t, []int{1, 1, 1, 1}, intRows(t, query))
			})
			t.Run("outer join filters preserve null extension", func(t *testing.T) {
				for _, from := range []string{
					"union_outer o left join union_aux a on a.k=o.k",
					"union_aux a right join union_outer o on a.k=o.k",
				} {
					query := "select (" + branch + " union " + branch + ") from " + from + " where a.k=3"
					require.Equal(t, []int{1, 1}, intRows(t, query))
					query = "select coalesce((" + branch + " union " + branch + "),-1) from " + from + " where a.k is null order by 1"
					require.Equal(t, []int{-1, -1, 1, 1}, intRows(t, query))
					query = "select count(*) from " + from + " where a.k=3 and (" + branch + " union " + branch + ")=1"
					require.Equal(t, []int{2}, intRows(t, query))
					query = "select count(*) from " + from + " where a.k is null and coalesce((" + branch + " union " + branch + "),-1)=1"
					require.Equal(t, []int{2}, intRows(t, query))
				}
				execSQLDB(t, ctx, db, "create table domain_aux_required(k int not null)")
				execSQLDB(t, ctx, db, "insert into domain_aux_required values (3)")
				query := "select count(*) from union_outer o left join domain_aux_required a on a.k=o.k where a.k is null and coalesce((" + branch + " union " + branch + "),-1)=1"
				require.Equal(t, []int{2}, intRows(t, query))
				query = "select o.k from union_outer o left join union_aux a on a.k=o.k where a.k<=>? and coalesce((" + branch + " union " + branch + "),-1)=1 order by 1"
				stmt, err := db.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer stmt.Close()
				queryInts := func(gate any) []int {
					rows, err := stmt.QueryContext(ctx, gate)
					require.NoError(t, err)
					defer rows.Close()
					var got []int
					for rows.Next() {
						var value int
						require.NoError(t, rows.Scan(&value))
						got = append(got, value)
					}
					require.NoError(t, rows.Err())
					return got
				}
				for _, test := range []struct {
					gate any
					want []int
				}{{3, []int{3, 3}}, {nil, []int{2, 4}}, {3, []int{3, 3}}} {
					require.Equal(t, test.want, queryInts(test.gate))
				}
				query = "select count(*) from union_outer o left join union_aux a on a.k=o.k where a.k=? and (" + branch + " union " + branch + ")=1"
				equalStmt, err := db.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer equalStmt.Close()
				for _, test := range []struct {
					gate any
					want int
				}{{3, 2}, {nil, 0}, {3, 2}} {
					var count int
					require.NoError(t, equalStmt.QueryRowContext(ctx, test.gate).Scan(&count))
					require.Equal(t, test.want, count)
				}
				query = "select count(*) from union_outer o left join union_aux a on a.k=o.k where coalesce(a.k,?)=0 and (" + branch + " union " + branch + ")=1"
				coalesceStmt, err := db.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer coalesceStmt.Close()
				for _, test := range []struct{ gate, want int }{{0, 2}, {3, 0}, {0, 2}} {
					var count int
					require.NoError(t, coalesceStmt.QueryRowContext(ctx, test.gate).Scan(&count))
					require.Equal(t, test.want, count)
				}
			})
			for _, from := range []string{
				"union_outer o join union_aux a on a.k=o.k",
				"union_aux a join union_outer o on a.k=o.k",
			} {
				t.Run(from, func(t *testing.T) {
					query := "select (" + branch + " union " + branch + ") from " + from + " where o.k=3"
					require.Equal(t, []int{1, 1}, intRows(t, query))
				})
			}
			t.Run("null-extended source", func(t *testing.T) {
				query := "select (" + branch + " union " + branch + ") from union_aux a left join union_outer o on a.k=o.k where a.k=3"
				require.Equal(t, []int{1, 1}, intRows(t, query))
				query = "select coalesce((" + branch + " union " + branch + "),-1) from union_aux a left join union_outer o on a.k=o.k where a.k=6"
				require.Equal(t, []int{-1}, intRows(t, query))
				execSQLDB(t, ctx, db, "create table domain_required(k int not null)")
				execSQLDB(t, ctx, db, "insert into domain_required values (3),(4)")
				query = "select coalesce((" + branch + " union " + branch + "),-1) from union_aux a left join domain_required o on a.k=o.k where a.k=6"
				require.Equal(t, []int{-1}, intRows(t, query))
				query = "select (" + branch + " union " + branch + ") from domain_required o join union_aux a on a.k=o.k where o.k=3"
				require.Equal(t, []int{1, 1}, intRows(t, query))
				many := "select k from union_inner i where i.k<o.k"
				query = "select (" + many + " union " + many + ") from domain_required o join union_aux a on true where o.k=4 and a.k=6"
				var value int
				err := db.QueryRowContext(ctx, query).Scan(&value)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)
				emptyCount := "select count(*) from union_inner i where i.k<o.k and i.k>100"
				otherEmptyCount := "select count(*) from union_inner i where i.k<o.k and i.k<0"
				query = "select (" + emptyCount + " union " + otherEmptyCount + ") from domain_required o join union_aux a on a.k=o.k where o.k=3"
				require.Equal(t, []int{0, 0}, intRows(t, query))
				count := "select count(*) from union_inner i where i.k<o.k"
				query = "select (" + count + " union " + emptyCount + ") from domain_required o join union_aux a on a.k=o.k where o.k=3"
				err = db.QueryRowContext(ctx, query).Scan(&value)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)
			})
			t.Run("derived outer source", func(t *testing.T) {
				query := "select (" + branch + " union " + branch + ") from (select k from union_outer) o where o.k=3"
				require.Equal(t, []int{1}, intRows(t, query))
			})
			t.Run("correlation from both joined sources", func(t *testing.T) {
				branch := "select g from union_inner i where i.k<o.k and i.k<a.k"
				query := "select (" + branch + " union " + branch + ") from union_outer o join union_aux a on true where o.k=3 and a.k=3"
				require.Equal(t, []int{1, 1}, intRows(t, query))
				query = "select coalesce((" + branch + " union " + branch + "),-1) from union_outer o join union_aux a on true where o.k=3 and a.k is null"
				require.Equal(t, []int{-1}, intRows(t, query))
				query = "select (" + branch + " union all " + branch + ") from union_outer o join union_aux a on true where o.k=3 and a.k=3"
				var value int
				err := db.QueryRowContext(ctx, query).Scan(&value)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)

				agg := "select min(g) from union_inner i where i.k<o.k and i.k<a.k"
				query = "select (" + agg + " union " + agg + " and i.k>100) from union_outer o join union_aux a on true where o.k=3 and a.k=3"
				err = db.QueryRowContext(ctx, query).Scan(&value)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)

				query = "select count(*) from union_outer o join union_aux a on true where o.k=? and a.k=? and (" + branch + " union " + branch + ")=1"
				stmt, err := db.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer stmt.Close()
				for _, test := range []struct{ outer, gate, want int }{{3, 3, 2}, {1, 3, 0}, {3, 3, 2}} {
					require.NoError(t, stmt.QueryRowContext(ctx, test.outer, test.gate).Scan(&value))
					require.Equal(t, test.want, value)
				}
				execSQLDB(t, ctx, db, "create table domain_join_gate(k int)")
				execSQLDB(t, ctx, db, "insert into domain_join_gate values (3),(3),(null)")
				for _, from := range []string{
					"(union_outer o join union_aux a on a.k=o.k) join domain_join_gate c on c.k=a.k",
					"domain_join_gate c join (union_outer o join union_aux a on a.k=o.k) on c.k=a.k",
				} {
					query = "select (" + branch + " union " + branch + ") from " + from + " where o.k=3 and c.k=3"
					require.Equal(t, []int{1, 1, 1, 1}, intRows(t, query))
				}
				branch = "select g from union_inner i where i.k<cast(o.k as bigint)+cast(a.k as bigint)"
				query = "select (" + branch + " union " + branch + ") from union_outer o join union_aux a on true where o.k=1 and a.k=3"
				require.Equal(t, []int{1, 1}, intRows(t, query))
			})
			t.Run("bounded outer arithmetic", func(t *testing.T) {
				execSQLDB(t, ctx, db, "create table domain_bounds(k int)")
				execSQLDB(t, ctx, db, "insert into domain_bounds values (1),(2147483647)")
				branch := "select g from union_inner i where i.k<o.k+a.k"
				scalar := "(" + branch + " union " + branch + ")"
				from := " from domain_bounds o join union_aux a on true where "
				for _, filter := range []string{
					"o.k=1 and a.k=3",
					"o.k>=1 and o.k<=1 and a.k>2 and a.k<4",
				} {
					require.Equal(t, []int{1, 1}, intRows(t, "select "+scalar+from+filter))
				}
				singleSource := "select g from union_inner i where i.k<o.k+o.k"
				query := "select (" + singleSource + " union " + singleSource + ")" + from + "o.k=1 and a.k=3"
				require.Equal(t, []int{1, 1}, intRows(t, query))
				singleSource = "select g from union_inner i where i.k=o.k+o.k"
				query = "select (" + singleSource + " union " + singleSource + ")" + from + "o.k=1 and a.k=3"
				require.Equal(t, []int{1, 1}, intRows(t, query))
				var value int
				err := db.QueryRowContext(ctx, "select "+scalar+from+"o.k=2147483647 and a.k=3 limit 1").Scan(&value)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1690), mysqlErr.Number)

				// The first two outer rows match three different inner keys with
				// the same value. Only the next page demands the overflowing sum.
				page := from + "a.k=3 order by o.k limit 2"
				require.Equal(t, []int{1, 1}, intRows(t, "select "+scalar+page))
				err = db.QueryRowContext(ctx, "select "+scalar+page+" offset 2").Scan(&value)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1690), mysqlErr.Number)
				err = db.QueryRowContext(ctx, "select ("+branch+" union all "+branch+")"+page).Scan(&value)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)

				// While binding WHERE the point restriction has not yet been
				// applied to the probe. Its position must not affect the result.
				predicate := "(" + singleSource + " union " + singleSource + ")=1"
				for _, filter := range []string{
					predicate + " and o.k=1 and a.k=3",
					"o.k=1 and a.k=3 and " + predicate,
				} {
					require.Equal(t, []int{2}, intRows(t, "select count(*)"+from+filter))
				}

				// The bound applies to every probe row. The conversion, however,
				// must run only for matching keys in the selected branch.
				guarded := "select i.k from union_inner i where i.k=o.k+o.k and cast(if(i.k=2,'2','bad') as signed)>0"
				query = "select if(a.k=3,(" + guarded + " union all " + guarded + " and i.k<0),99)" + from
				require.Equal(t, []int{2, 2}, intRows(t, query+"1<=o.k and o.k<2 and a.k=3"))

				branch = "select k from union_inner i where i.k<o.k+a.k"
				scalar = "(" + branch + " union " + branch + ")"
				query = "select if(o.k=1,99," + scalar + ")" + from + "o.k=1 and a.k=3"
				require.Equal(t, []int{99, 99}, intRows(t, query))
				query = "select " + scalar + from + "o.k=1 and a.k=3 limit 1"
				err = db.QueryRowContext(ctx, query).Scan(&value)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)
			})
			t.Run("membership preserves unknown", func(t *testing.T) {
				execSQLDB(t, ctx, db, "create table domain_members(k int, v int)")
				execSQLDB(t, ctx, db, "insert into domain_members values (0,null),(1,null),(2,7)")
				branch := "select v from domain_members i where i.k<o.k and i.k<a.k"
				for _, test := range []struct {
					filter string
					want   sql.NullBool
				}{
					{"a.k=3", sql.NullBool{}},
					{"a.k <=> 3", sql.NullBool{}},
					{"a.k <=> null", sql.NullBool{Bool: true, Valid: true}},
				} {
					query := "select 9 not in (" + branch + " union all " + branch + ") from union_outer o join union_aux a on true where o.k=3 and " + test.filter + " limit 1"
					var got sql.NullBool
					require.NoError(t, db.QueryRowContext(ctx, query).Scan(&got))
					require.Equal(t, test.want, got)
				}
				// DISTINCT collapses repeated NULLs but must retain NULL alongside 7.
				scalar := "(" + branch + " union " + branch + ")"
				from := " from union_outer o join union_aux a on true where a.k=3 and "
				var count int
				require.NoError(t, db.QueryRowContext(ctx, "select count(*)"+from+"o.k=2 and "+scalar+" is null").Scan(&count))
				require.Equal(t, 2, count)
				var value sql.NullInt64
				err := db.QueryRowContext(ctx, "select "+scalar+from+"o.k=3 limit 1").Scan(&value)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1242), mysqlErr.Number)
				query := "select if(o.k=3,99," + scalar + ")" + from + "o.k=3"
				require.Equal(t, []int{99, 99}, intRows(t, query))
			})
		})
		t.Run("value domain keeps distinct string parameters", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table domain_outer(s varchar(10) collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "create table domain_gate(s varchar(10) collate utf8mb4_bin)")
			execSQLDB(t, ctx, db, "create table domain_inner(s varchar(10) collate utf8mb4_bin, v int)")
			execSQLDB(t, ctx, db, "insert into domain_outer values ('A'),('A'),('a'),(null)")
			execSQLDB(t, ctx, db, "insert into domain_gate values ('z'),(null)")
			execSQLDB(t, ctx, db, "insert into domain_inner values ('A',7),('A',7),('a',8),('a',8)")
			branch := "select v from domain_inner i where i.s=o.s and i.s<a.s"
			query := "select (" + branch + " union " + branch + ") from domain_outer o join domain_gate a on true where o.s is not null and a.s='z' order by binary o.s"
			require.Equal(t, []int{7, 7, 8}, intRows(t, query))
		})
		t.Run("value domain deduplicates identical NaN parameters", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table domain_float(f double)")
			execSQLDB(t, ctx, db, "insert into domain_float values (cast('NaN' as double)),(cast('NaN' as double))")
			branch := "select g from union_inner i where i.k<o.k and a.f is not null"
			query := "select (" + branch + " union " + branch + ") from union_outer o join domain_float a on true where o.k=3"
			require.Equal(t, []int{1, 1}, intRows(t, query))
		})
		t.Run("grandparent correlated union retains each scope", func(t *testing.T) {
			query := `select o.k from union_outer o
				where exists (select 1 from union_inner x where x.k=1 and exists (
					(select y.e from union_inner y where y.k=x.k and o.k=3)
					union
					(select z.e from union_inner z where z.k=x.k and o.k=2)
				)) order by o.k`
			require.Equal(t, []int{2, 3}, intRows(t, query))
		})
		t.Run("grandparent correlated not exists keeps empty and null gates", func(t *testing.T) {
			query := `select coalesce(o.k,-1) from union_outer o
				where exists (select 1 from union_inner x where x.k=1 and not exists (
					(select y.e from union_inner y where y.k=x.k and o.k=3)
					union
					(select z.e from union_inner z where z.k=x.k and o.k=2)
				)) order by 1`
			require.Equal(t, []int{-1, 1, 4}, intRows(t, query))
		})
		t.Run("grandparent correlation participates in an or filter", func(t *testing.T) {
			query := `select o.k from union_outer o
				where exists (select 1 from union_inner x where x.k=1 and (o.k=4 or exists (
					(select y.e from union_inner y where y.k=x.k and o.k=3)
					union
					(select z.e from union_inner z where z.k=x.k and o.k=2)
				))) order by o.k`
			require.Equal(t, []int{2, 3, 4}, intRows(t, query))
		})
		t.Run("projected grandparent correlated exists", func(t *testing.T) {
			query := `select coalesce(o.k,-1), exists (select 1 from union_inner x where x.k=1 and exists (
				(select y.e from union_inner y where y.k=x.k and o.k=3)
				union
				(select z.e from union_inner z where z.k=x.k and o.k=2)
			)) from union_outer o order by 1`
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()
			var got [][2]int
			for rows.Next() {
				var row [2]int
				require.NoError(t, rows.Scan(&row[0], &row[1]))
				got = append(got, row)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, [][2]int{{-1, 0}, {1, 0}, {2, 1}, {3, 1}, {4, 0}}, got)
		})
		t.Run("folded identical union keeps grandparent correlation", func(t *testing.T) {
			query := `select o.k from union_outer o
				where exists (select 1 from union_inner x where x.k=1 and exists (
					select y.e from union_inner y where y.k=x.k and o.k=3
					union
					select y.e from union_inner y where y.k=x.k and o.k=3
				)) order by o.k`
			require.Equal(t, []int{3}, intRows(t, query))
		})
		t.Run("duplicate outer rows and empty scalar results", func(t *testing.T) {
			execSQLDB(t, ctx, db, "insert into union_outer values (3)")
			var rows, values int
			query := "select count(*), count(v) from (select " + scalar + " as v from union_outer o where k<=3 or k is null) q"
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&rows, &values))
			require.Equal(t, 5, rows)
			require.Equal(t, 3, values)
		})
		t.Run("prepared text membership", func(t *testing.T) {
			var value bool
			query := "select ? in (" + branch + " union " + branch + ") from union_outer o where o.k=2"
			require.NoError(t, db.QueryRowContext(ctx, query, "ONE").Scan(&value))
			require.True(t, value)
		})
		t.Run("not in preserves null", func(t *testing.T) {
			execSQLDB(t, ctx, db, "insert into union_inner values (4,null,1)")
			branch := "select e from union_inner i where i.k=o.k"
			var value sql.NullBool
			query := "select 'ONE' not in (" + branch + " union " + branch + ") from union_outer o where o.k=4"
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&value))
			require.False(t, value.Valid)
		})
	})
}
