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
	"database/sql"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestUnicodeCIUniquePredicates(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		for _, tc := range []struct {
			name, inline, afterInsert string
		}{
			{"inline", ", unique key uk(customer)", ""},
			{"alter", "", "alter table t add unique index uk(customer)"},
			{"create", "", "create unique index uk on t(customer)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				db, _ := openBranchTestDatabase(t, c)
				exec := func(q string) {
					t.Helper()
					execSQLDB(t, ctx, db, q)
				}
				const customer = "customer varchar(64) collate utf8mb4_unicode_ci not null"
				const peer = "peer_name varchar(64) collate utf8mb4_unicode_ci not null"
				exec("create table t(id int primary key, " + customer + ", " + peer + ", fee int not null, marks int not null" + tc.inline + ")")
				// The unique key equates Maß with Mass, but Mas is a separate customer.
				exec("insert into t values (41,'Maß','MASS',100,0),(42,'Mas','MAS',200,0),(43,'Other','COFFEE',300,0)")
				if tc.afterInsert != "" {
					exec(tc.afterInsert)
				}
				exec("create table p(n int, " + customer + ")")
				exec("insert into p values (1,'Mass'),(2,'Mas'),(3,'OTHER')")

				checkEquality := func(table, left, right string, ids ...int) {
					t.Helper()
					for _, where := range []string{left + " = " + right, right + " = " + left} {
						query := "select id from " + table + " where " + where + " order by id"
						require.Equal(t, ids, queryIntColumn(t, ctx, db, query), query)
					}
				}

				if tc.name == "inline" {
					exec("create table mixed(id int, u varchar(32) collate utf8mb4_unicode_ci, g varchar(32) collate utf8mb4_general_ci)")
					exec("insert into mixed values (1,'Maß','MASS'),(2,'Mas','MAS')")
					// Widening a literal or typing NULL must not give it the
					// precedence of a user-written CAST.
					checkEquality("mixed", "if(u is null, 'x', u)", "'Mas'", 2)
					checkEquality("mixed", "coalesce(null, u)", "'Mass'", 1)
					checkEquality("mixed", "case when u is null then 'x' else u end", "'Mas'", 2)
					checkEquality("mixed", "if(u is null, 'x' collate utf8mb4_general_ci, u)", "'Mas'", 1, 2)
					checkEquality("mixed", "u", "cast('Mas' as char) collate utf8mb4_general_ci", 1, 2)
					checkEquality("mixed", "lower(u)", "lower(g)", 2)
					checkEquality("mixed", "lower(u)", "lower(g) collate utf8mb4_unicode_ci", 1, 2)
					checkEquality("mixed", "lower(u) collate utf8mb4_unicode_ci", "lower(g)", 1, 2)
					checkEquality("mixed", "lower(u)", "lower(g) collate utf8mb4_bin", 2)
					_, err := db.ExecContext(ctx, "select id from mixed where lower(u) collate utf8mb4_unicode_ci = lower(g) collate utf8mb4_general_ci")
					require.ErrorContains(t, err, "Illegal mix of collations")

					// Implicit columns keep their rank through a scalar. Literals
					// remain weaker, and an explicit COLLATE still wins.
					checkEquality("t", "customer", "(select g from mixed where id=2)", 41, 42)
					checkEquality("t cross join (select g from mixed where id=2) d", "customer", "d.g", 41, 42)
					checkEquality("t", "customer", "(select 'mas')", 42)
					checkEquality("t", "customer", "(select g collate utf8mb4_unicode_ci from mixed where id=2)", 42)
					checkEquality("t", "customer", "(select lower((select u from mixed where id=2)))", 42)
					const single = "select max(u) from mixed where id=2"
					checkEquality("t", "customer", "("+single+" union "+single+")", 42)
					checkUnicodeCIGrouping(t, db)
					t.Run("prepared text comparisons", func(t *testing.T) {
						checkPreparedTextCollation(t, db)
					})

					// CTAS must preserve the original strings when materializing an unindexed column.
					exec("create table copied as select n,customer from p")
					require.Equal(t, [][]string{{"Mass"}, {"Mas"}, {"OTHER"}},
						queryStringRows(t, ctx, db, "select customer from copied order by n"))
				}

				for _, pred := range []struct {
					where string
					ids   []int
				}{
					{"customer = 'Maß'", []int{41}},
					{"customer = 'Mass'", []int{41}},
					{"customer = 'Mas'", []int{42}},
					{"customer = 'OTHER'", []int{43}},
					{"customer collate utf8mb4_bin = 'Mass'", nil},
					{"customer = 'Mass' collate utf8mb4_bin", nil},
					{"customer in (select customer from p where n=1)", []int{41}},
					{"customer in (select customer from p where n=2)", []int{42}},
					// Each filter selects one row, so grouping and extrema must preserve membership.
					{"customer in (select customer from p where n=1 group by customer)", []int{41}},
					{"customer in (select customer from p where n=2 group by customer)", []int{42}},
					{"customer in (select min(customer) from p where n=1)", []int{41}},
					{"customer in (select min(customer) from p where n=2)", []int{42}},
					{"customer in (select max(customer) from p where n=1)", []int{41}},
					{"customer in (select max(customer) from p where n=2)", []int{42}},
					{"customer in (select first_value(customer) over (order by n) from p where n=2)", []int{42}},
					{"customer = (select lower(customer) from p where n=1)", []int{41}},
					{"customer = (select lower(customer) collate utf8mb4_general_ci from p where n=1)", nil},
					{"customer between (select lower(customer) from p where n=2) and (select lower(customer) from p where n=2)", []int{42}},
					{"customer in (select lower(customer) from p where n=1)", []int{41}},
					{"customer in (select lower(customer) from p where n=2)", []int{42}},
					{"customer = any (select lower(customer) from p where n=1)", []int{41}},
					{"customer not in (select lower(customer) from p where n=2)", []int{41, 43}},
					{"customer <> all (select lower(customer) from p where n=2)", []int{41, 43}},
					{"customer in (select lower(customer) from p order by n limit 1)", []int{41}},
					{"customer in (select v from (select lower(customer) as v from p order by n limit 1) x)", []int{41}},
					{"customer in (select customer from p where n=1 union all select lower(customer) from p where n=1)", []int{41}},
					{"customer in (select lower(customer) from p where n=1 union all select null)", []int{41}},
					{"(customer collate utf8mb4_general_ci,id) < any (select customer,0 from p where n=1)", []int{41, 42}},
					{"customer in (select lower(customer) collate utf8mb4_general_ci from p where n=2)", []int{41, 42}},
					{"lower(customer) collate utf8mb4_general_ci in (select lower(customer) from p where n=1)", nil},
					// Explicit general_ci equates Maß with Mas instead of Mass.
					{"customer collate utf8mb4_general_ci in (select customer from p where n=1)", nil},
					{"customer collate utf8mb4_general_ci in (select customer from p where n=2)", []int{41, 42}},
					{"customer collate utf8mb4_general_ci in (select customer from p where n=1 group by customer)", nil},
					{"customer collate utf8mb4_general_ci in (select customer from p where n=2 group by customer)", []int{41, 42}},
					{"exists (select 1 from p where n=2 and t.customer = p.customer)", []int{42}},
					{"exists (select 1 from p where n=2 and p.customer = t.customer)", []int{42}},
					{"customer in ('Mass','OTHER')", []int{41, 43}},
					{"customer between 'Mass' and 'Mass'", []int{41}},
					{"customer between 'Mas' and 'Mas'", []int{42}},
					{"customer not between 'Mas' and 'Mas'", []int{41, 43}},
				} {
					require.Equal(t, pred.ids, queryIntColumn(t, ctx, db, "select id from t where "+pred.where+" order by id"), pred.where)
				}

				// Inherited collation must survive functions on either side of equality.
				checkEquality("t", "customer", "lower(peer_name)", 41, 42)
				checkEquality("t", "customer", "lower(lower(peer_name))", 41, 42)
				checkEquality("t", "customer", "concat(lower(peer_name),'')", 41, 42)
				checkEquality("t", "customer", "case when id=43 then peer_name else lower(peer_name) end", 41, 42)
				checkEquality("t", "lower(customer)", "lower(peer_name)", 41, 42)
				checkEquality("t", "customer", "lower(peer_name) collate utf8mb4_bin")
				// Binary equality distinguishes maß from mass but still matches mas.
				checkEquality("t", "lower(customer)", "lower(peer_name) collate utf8mb4_bin", 42)

				// Each bit records which operand order actually updated the row.
				exec("update t set marks = marks + 1 where customer = lower(peer_name)")
				exec("update t set marks = marks + 2 where lower(peer_name) = customer")
				require.Equal(t, [][]string{{"41", "3"}, {"42", "3"}, {"43", "0"}},
					queryStringRows(t, ctx, db, "select id,marks from t order by id"))

				// Only the inherited Unicode comparison should update Maß for Mass.
				tx, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				_, err = tx.ExecContext(ctx, "update t set marks = marks + 4 where customer in (select lower(customer) from p where n=1)")
				require.NoError(t, err)
				_, err = tx.ExecContext(ctx, "update t set marks = marks + 8 where customer collate utf8mb4_general_ci in (select customer from p where n=1)")
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
				require.Equal(t, [][]string{{"41", "7"}, {"42", "3"}, {"43", "0"}},
					queryStringRows(t, ctx, db, "select id,marks from t order by id"))

				for _, join := range []string{
					"t join p on t.customer = p.customer",
					"p join t on p.customer = t.customer",
				} {
					rows := queryStringRows(t, ctx, db, "select t.id,p.n from "+join+" order by t.id,p.n")
					require.Equal(t, [][]string{{"41", "1"}, {"42", "2"}, {"43", "3"}}, rows, join)
				}

				const balances = "select id,fee from t order by id"
				exec("update t set fee = fee + 10 where customer = 'Mas'")
				exec("update t set fee = fee + 1 where customer = 'Mass'")
				require.Equal(t, [][]string{{"41", "101"}, {"42", "210"}, {"43", "300"}}, queryStringRows(t, ctx, db, balances))
				exec("delete from t where customer between 'Mas' and 'Mas'")
				require.Equal(t, [][]string{{"41", "101"}, {"43", "300"}}, queryStringRows(t, ctx, db, balances))
			})
		}
	})
}

func checkUnicodeCIGrouping(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := t.Context()
	// Unicode groups Maß with Mass, general_ci groups it with Mas.
	// Losing either representative before IN changes which rows match.
	for _, sub := range []string{
		"select u from mixed",
		"select u from mixed group by u",
		"select lower(u) from mixed group by lower(u)",
		"select distinct u from mixed",
		"select u from mixed where id=1 union select u from mixed where id=2",
		"select u from mixed union select u from mixed",
	} {
		require.Equal(t, []int{41, 42}, queryIntColumn(t, ctx, db, "select id from t where customer in ("+sub+") order by id"), sub)
		require.Equal(t, []int{43}, queryIntColumn(t, ctx, db, "select id from t where customer not in ("+sub+")"), sub)
	}
	require.Equal(t, [][]string{{"Maß"}, {"Mas"}},
		queryStringRows(t, ctx, db, "select u from mixed group by u order by min(id)"))
	require.Equal(t, []int{2}, queryIntColumn(t, ctx, db, "select count(*) from mixed group by u collate utf8mb4_general_ci"))
	require.Equal(t, []int{2}, queryIntColumn(t, ctx, db, "select count(distinct u) from mixed"))

	// Merging equal Unicode values must work too. NULL remains a
	// group but does not contribute to COUNT(DISTINCT).
	execSQLDB(t, ctx, db, "insert into mixed values (3,'Mass','MAß'),(4,null,null)")
	require.Equal(t, [][]string{{"1", "2"}, {"2", "1"}, {"4", "1"}},
		queryStringRows(t, ctx, db, "select min(id),count(*) from mixed group by u order by min(id)"))
	require.Equal(t, [][]string{{"1", "1"}, {"2", "2"}, {"4", "1"}},
		queryStringRows(t, ctx, db, "select min(id),count(*) from mixed group by g order by min(id)"))
	require.Equal(t, []int{1}, queryIntColumn(t, ctx, db, "select count(distinct u) from mixed where id<>2"))

	// Flattening must respect an override on the scalar, in either
	// direction. The two pairs have opposite DISTINCT cardinalities.
	for _, value := range []string{"u", "(select u)", "(select lower(u))"} {
		for _, tc := range []struct {
			collation string
			mas, mass int
		}{
			{"utf8mb4_general_ci", 1, 2},
			{"utf8mb4_unicode_ci", 2, 1},
		} {
			q := "select distinct " + value + " collate " + tc.collation + " from mixed where id in "
			require.Len(t, queryStringRows(t, ctx, db, q+"(1,2)"), tc.mas, q)
			require.Len(t, queryStringRows(t, ctx, db, q+"(1,3)"), tc.mass, q)
		}
	}

	t.Run("conditional result collation", func(t *testing.T) {
		const choice = "if(id=1,'Maß' collate utf8mb4_unicode_ci,u)"
		for _, expr := range []string{choice, "(select " + choice + ")"} {
			query := "select distinct " + expr + " from mixed where id in "
			require.Len(t, queryStringRows(t, ctx, db, query+"(1,2)"), 2, expr)
			require.Len(t, queryStringRows(t, ctx, db, query+"(1,3)"), 1, expr)
			require.Equal(t, []int{2}, queryIntColumn(t, ctx, db, "select count(distinct "+expr+") from mixed"), expr)
		}
	})

	// The same key governs set membership. A second output column
	// must still distinguish rows with the same Unicode key.
	for _, tc := range []struct {
		body string
		rows int
	}{
		{"select u from mixed where id=1 intersect select u from mixed where id=2", 0},
		{"select u from mixed where id=1 except select u from mixed where id=2", 1},
		{"select u from mixed where id=1 intersect select u from mixed where id=3", 1},
		{"select u from mixed where id=1 union select u from mixed where id=3", 1},
		{"select u from mixed where id=1 union all select u from mixed where id=3", 2},
		{"select g from mixed where id=2 union select g from mixed where id=3", 1},
		{"select id,u from mixed where id=1 union select id,u from mixed where id=3", 2},
	} {
		q := "select count(*) from (" + tc.body + ") as members"
		require.Equal(t, []int{tc.rows}, queryIntColumn(t, ctx, db, q), q)
	}
}

// mixed.u contains Maß, Mas, Mass and NULL. The general_ci column
// mixed.g has the same values in reverse order and uppercase.
func checkPreparedTextCollation(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := t.Context()
	for _, tc := range []struct {
		predicate       string
		mas, null, mass string
	}{
		{"u = ?", "2", "", "1,3"},
		{"u = ? collate utf8mb4_general_ci", "1,2", "", "3"},
		{"? collate utf8mb4_unicode_ci = g", "2", "", "1,3"},
		{"u = ? collate utf8mb4_bin", "2", "", "3"},
		{"u = lower(? collate utf8mb4_general_ci)", "1,2", "", "3"},
		{"u in (?)", "2", "", "1,3"},
		{"u in (?, 'Mass', 'x')", "1,2,3", "1,3", "1,3"},
		{"g in (? collate utf8mb4_unicode_ci, 'Mass')", "1,2,3", "1,3", "1,3"},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			stmt, err := db.PrepareContext(ctx, "select group_concat(id order by id) from mixed where "+tc.predicate)
			require.NoError(t, err)
			defer stmt.Close()
			for _, test := range []struct {
				value any
				want  string
			}{{"Mas", tc.mas}, {nil, tc.null}, {"Mass", tc.mass}} {
				var got sql.NullString
				require.NoError(t, stmt.QueryRowContext(ctx, test.value).Scan(&got))
				require.Equal(t, sql.NullString{String: test.want, Valid: test.want != ""}, got, test.value)
			}
		})
	}
	t.Run("enum labels and ordinals", func(t *testing.T) {
		execSQLDB(t, ctx, db, "create table labels(id int, e enum('other','Maß') collate utf8mb4_general_ci)")
		execSQLDB(t, ctx, db, "insert into labels values (1,'other'),(2,'Maß')")
		stmt, err := db.PrepareContext(ctx, "select id from labels where e = ? collate utf8mb4_unicode_ci")
		require.NoError(t, err)
		defer stmt.Close()
		var id int
		require.NoError(t, stmt.QueryRowContext(ctx, "Mass").Scan(&id))
		require.Equal(t, 2, id)
		require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&id))
		require.Equal(t, 1, id)
	})
	stmt, err := db.PrepareContext(ctx, "select id from mixed where u collate utf8mb4_unicode_ci = ? collate utf8mb4_general_ci")
	if stmt != nil {
		defer stmt.Close()
	}
	require.ErrorContains(t, err, "Illegal mix of collations")
}

func TestUnicodeCIRawIndexBackfill(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		for _, tc := range []struct{ name, ddl string }{
			{"compound", "alter table t add unique key uk(k,c)"},
			{"prefix", "create unique index uk on t(k(7))"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				db, _ := openBranchTestDatabase(t, c)
				execSQLDB(t, ctx, db, "create table t(id int primary key, k varchar(16) collate utf8mb4_unicode_ci, c int, v int default 0)")
				execSQLDB(t, ctx, db, "insert into t(id,k,c) values (1,'Maß',3),(2,'Mass',3)")
				check := func(n int) {
					t.Helper()
					require.Equal(t, []int{1, 2}, queryIntColumn(t, ctx, db, "select id from t where k='Mass' order by id"))
					execSQLDB(t, ctx, db, "update t set v=v+1 where k='Mass'")
					require.Equal(t, []int{n, n}, queryIntColumn(t, ctx, db, "select v from t order by id"))
				}
				check(1)
				// Neither key uses the full-column Unicode weight encoding.
				execSQLDB(t, ctx, db, tc.ddl)
				_, err := db.ExecContext(ctx, "insert into t(id,k,c) values (3,'Mass',3)")
				require.ErrorContains(t, err, "Duplicate entry")
				check(2)
				execSQLDB(t, ctx, db, "alter table t drop index uk")
				check(3)
			})
		}
	})
}
