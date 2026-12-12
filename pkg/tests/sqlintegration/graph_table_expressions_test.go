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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// graphOracleCase compares a GRAPH_TABLE query with a query written by hand
// from the graph definition, and both with the expected rows.
type graphOracleCase struct {
	name, graph, oracle string
	args                []any
	want                []string
}

func runGraphOracleCases(t *testing.T, ctx context.Context, conn *sql.Conn, cases []graphOracleCase) {
	t.Helper()
	for _, tc := range cases {
		got := graphRows(t, ctx, conn, tc.graph, tc.args...)
		require.ElementsMatch(t, tc.want, got, tc.name)
		require.ElementsMatch(t, got, graphRows(t, ctx, conn, tc.oracle, tc.args...), tc.name)
	}
}

// openBankGraph loads the bank graph of TestGraphTableMultiplicityAndNulls
// and the ownership graph, whose party label spans two element tables.
func openBankGraph(t *testing.T, ctx context.Context, cn embed.ServiceOperator, database string) (*sql.DB, *sql.Conn, func()) {
	t.Helper()
	db, conn := openGraphDatabase(t, ctx, cn, database)
	graphExec(t, ctx, conn,
		"create table acct (id int primary key, name varchar(8))",
		"insert into acct values (1, 'A'), (2, 'B'), (3, 'C'), (4, 'D'), (5, 'E'), (6, NULL)",
		"create table xfer (id int primary key, src int, dst int, amount int)",
		`insert into xfer values (1, 1, 2, 10), (2, 1, 2, 20), (10, 3, 3, 30), (20, 4, 5, 40),
			(21, 5, 4, 50), (30, NULL, 1, 60), (31, 1, 99, 70), (40, 6, 1, 80)`,
		"create table person (id int primary key, name varchar(8), salary int)",
		"insert into person values (1, 'P1', 100), (2, 'P2', NULL)",
		"create table company (id int primary key, name varchar(8))",
		"insert into company values (10, 'Co')",
		"create table owns (id int primary key, owner int, owned int)",
		"insert into owns values (1, 1, 10)")
	removeBank := registerGraph(t, ctx, conn, graphBankDecl)
	removeOwnership := registerGraph(t, ctx, conn, graphOwnershipDecl)
	return db, conn, func() {
		removeOwnership()
		removeBank()
		_ = conn.Close()
		cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		_ = db.Close()
	}
}

// bankJoin is the one-hop pattern (a)-[t]->(b) written as joins.
const bankJoin = "from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst"

func TestGraphTableScalarExpressions(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_scalar_exprs")
		defer done()

		// Unnamed items are named as the items of a derived table are.
		const items = "a.name, t.amount, b.name as b_name, t.amount * 2, upper(b.name)"
		columnNames := func(query string) []string {
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			require.NoError(t, rows.Err())
			return cols
		}
		require.Equal(t, []string{"name", "amount", "b_name", "t.amount * 2", "upper(b.name)"},
			columnNames(bankGraph("(a)-[t is transfer]->(b)", items)))
		require.Equal(t, columnNames("select * from (select "+items+" "+bankJoin+") d"),
			columnNames(bankGraph("(a)-[t is transfer]->(b)", items)))

		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"time units in predicates and projections",
				bankGraph("(a where timestampdiff(day, date '2024-02-28', date '2024-03-01') = a.id)",
					"extract(year from date '2024-02-28') as yr, date_add(date '2024-02-28', interval a.id day) as d"),
				"select 2024, date_add(date '2024-02-28', interval id day) from acct where id = 2",
				nil, []string{"2024|2024-03-01"}},
			{"functions, IN and BETWEEN in element predicates",
				bankGraph("(a is account where upper(a.name) in ('A', 'D'))-[t is transfer where t.amount between 15 and 45]->(b)",
					"concat(a.name, '>', b.name) as hop, t.amount * 2 + 1 as x, cast(t.amount as char) as s"),
				"select concat(a.name, '>', b.name), t.amount * 2 + 1, cast(t.amount as char) " + bankJoin +
					" where upper(a.name) in ('A', 'D') and t.amount between 15 and 45",
				nil, []string{"A>B|41|20", "D>E|81|40"}},
			{"CASE in the graph predicate and in COLUMNS",
				bankGraph("(a)-[t is transfer]->(b) where case when t.amount > 25 then a.name <> b.name else true end",
					"case when t.amount >= 40 then 'big' when t.amount >= 20 then 'mid' else 'small' end as band, t.amount"),
				"select case when t.amount >= 40 then 'big' when t.amount >= 20 then 'mid' else 'small' end, t.amount " + bankJoin +
					" where case when t.amount > 25 then a.name <> b.name else true end",
				nil, []string{"small|10", "mid|20", "big|40", "big|50"}},
			{"LIKE, NOT, IS NOT TRUE and arithmetic over NULL",
				bankGraph("(a)-[t is transfer]->(b) where not (b.name like 'A%') and (t.amount > 30) is not true",
					"concat(a.name, 'x') as ax, t.amount - a.id as d"),
				"select concat(a.name, 'x'), t.amount - a.id " + bankJoin + " where not (b.name like 'A%') and (t.amount > 30) is not true",
				nil, []string{"Ax|9", "Ax|19", "Cx|27"}},
			{"properties a branch does not expose are typed NULLs",
				"select * from graph_table(ownership match (v is party) columns (coalesce(v.salary, -1) + 1 as pay, lower(v.name) as n))",
				"select coalesce(salary, -1) + 1, lower(name) from person union all select 0, lower(name) from company",
				nil, []string{"101|p1", "0|p2", "0|co"}},
		})
		// Prepared parameters inside expressions. The graph and the oracle
		// bind them in different textual orders.
		require.ElementsMatch(t, []string{"46", "56", "86"}, graphRows(t, ctx, conn,
			bankGraph("(a)-[t is transfer where t.amount > ?]->(b)", "t.amount + ? as y"), 35, 6))
		require.ElementsMatch(t, []string{"46", "56", "86"}, graphRows(t, ctx, conn,
			"select t.amount + ? "+bankJoin+" where t.amount > ?", 6, 35))
	})
}

func TestGraphTableAggregates(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_aggregates")
		defer done()

		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"aggregates over every match",
				bankGraph("(a)-[t is transfer]->(b)", "count(*) as n, sum(t.amount) as total, min(b.name) as first, count(distinct a.id) as srcs, max(t.amount) - min(t.amount) as spread"),
				"select count(*), sum(t.amount), min(b.name), count(distinct a.id), max(t.amount) - min(t.amount) " + bankJoin,
				nil, []string{"6|230|A|5|70"}},
			{"no match: one row of empty aggregates",
				bankGraph("(a is account where a.name = 'Z')-[t is transfer]->(b)", "count(*) as n, sum(t.amount) as total"),
				"select count(*), sum(t.amount) " + bankJoin + " where a.name = 'Z'",
				nil, []string{"0|NULL"}},
			{"predicates apply before aggregation",
				bankGraph("(a where a.name <> 'C')-[t is transfer]->(b) where t.amount >= 40", "count(*) as n, avg(t.amount) as mean"),
				"select count(*), avg(t.amount) " + bankJoin + " where a.name <> 'C' and t.amount >= 40",
				nil, []string{"2|45.0000"}},
			{"an aggregate spans the branches of an either-direction edge",
				bankGraph("(a is account where a.name = 'D')-[t is transfer]-(b)", "count(*) as n, sum(t.amount) as total"),
				`select count(*), sum(amount) from (select t.amount ` + bankJoin + ` where a.name = 'D'
					union all select t.amount from acct a join xfer t on t.dst = a.id join acct b on b.id = t.src where a.name = 'D') u`,
				nil, []string{"2|90"}},
			{"an aggregate spans the element tables of a label",
				"select * from graph_table(ownership match (v is party) columns (count(*) as n, count(v.salary) as paid, max(v.name) as last))",
				"select count(*), count(salary), max(name) from (select name, salary from person union all select name, null from company) u",
				nil, []string{"3|1|P2"}},
			{"the enclosing query reads aggregated output",
				"select n * 10 from " + bankGraph("(a)-[t is transfer]->(b)", "count(*) as n")[len("select * from "):] + " g",
				"select count(*) * 10 " + bankJoin,
				nil, []string{"60"}},
		})

		// A property outside any aggregate follows the rules of the same SELECT
		// list written over the joins; by default both require GROUP BY. The
		// GRAPH_TABLE error names the property by its slot in the derived table.
		_, oracleErr := conn.ExecContext(ctx, "select a.name, count(*) "+bankJoin)
		require.ErrorContains(t, oracleErr, `column "a.name" must appear in the GROUP BY clause`)
		_, graphErr := conn.ExecContext(ctx, bankGraph("(a)-[t is transfer]->(b)", "a.name as name, count(*) as n"))
		require.ErrorContains(t, graphErr, `column "graph_table.a.name" must appear in the GROUP BY clause`)
	})
}

func TestGraphTableSubqueries(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_subqueries")
		defer done()

		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"an implicit derived column shadows the outer id",
				"select o.id, (select sum(n) from graph_table(bank match (a) columns ((select id from (select a.id) t) as n)) g) from acct o where o.id <= 2",
				"select o.id, (select sum(id) from acct) from acct o where o.id <= 2",
				nil, []string{"1|21", "2|21"}},
			{"ORDER BY and HAVING resolve a directly projected graph property like an explicit alias",
				bankGraph("(a where a.id <= 2)", "(select a.id order by id) as sorted_id, (select a.id group by a.id having id = 2) as matching_id"),
				bankGraph("(a where a.id <= 2)", "(select a.id as id order by id) as sorted_id, (select a.id as id group by a.id having id = 2) as matching_id"),
				nil, []string{"1|NULL", "2|2"}},
			{"parentheses in ORDER BY and unary plus in HAVING preserve the direct column",
				bankGraph("(a where a.id <= 2)", "(select (a.id) order by id) as sorted_id, (select +a.id group by a.id having id = 2) as matching_id"),
				"select id, case when id = 2 then id end from acct where id <= 2",
				nil, []string{"1|NULL", "2|2"}},
			{"a set operation orders by the implicit name of a correlated property",
				bankGraph("(a where a.id <= 2)", "(select a.id union all select 0 order by id desc limit 1) as hi"),
				"select id from acct where id <= 2",
				nil, []string{"1", "2"}},
			{"a derived column keeps its implicit expression heading",
				bankGraph("(a where a.id <= 2)", "(select f.`a.id + 1` from (select a.id + 1) f) as n"),
				"select id + 1 from acct where id <= 2",
				nil, []string{"2", "3"}},
			{"grouping sets keep the implicit name of a correlated property",
				bankGraph("(a where a.id <= 2)", "(select t.id from (select a.id group by a.id with rollup) t where t.id is not null) as r, "+
					"(select t.id from (select a.id group by cube(a.id)) t where t.id is not null) as c, "+
					"(select t.id from (select a.id group by grouping sets ((a.id), ())) t where t.id is not null) as s"),
				"select id, id, id from acct where id <= 2",
				nil, []string{"1|1|1", "2|2|2"}},
			{"a grouping set derived column shadows the outer id",
				"select o.id, (select sum(n) from graph_table(bank match (a) columns ((select id from (select a.id group by a.id with rollup) t where id is not null) as n)) g) from acct o where o.id <= 2",
				"select o.id, (select sum(id) from acct) from acct o where o.id <= 2",
				nil, []string{"1|21", "2|21"}},
			{"ORDER BY and HAVING over grouping sets use the implicit name",
				bankGraph("(a where a.id <= 2)", "(select a.id group by a.id with rollup order by id desc limit 1) as o, "+
					"(select (a.id) group by a.id with rollup order by id desc limit 1) as p, "+
					"(select a.id group by a.id with rollup order by grouping(a.id), id + 1 limit 1) as e, "+
					"(select distinct a.id group by a.id with rollup order by id desc limit 1) as d, "+
					"(select a.id group by a.id with rollup having id = 2) as h"),
				"select id, id, id, id, case when id = 2 then id end from acct where id <= 2",
				nil, []string{"1|1|1|1|NULL", "2|2|2|2|2"}},
			{"a window over grouping sets keeps implicit names",
				bankGraph("(a where a.id <= 2)", "(select t.id from (select a.id, row_number() over (order by a.id) as rn group by a.id with rollup order by id) t where t.id is not null) as x, "+
					"(select t.`a.id + 1` from (select a.id + 1, row_number() over (order by a.id) as rn group by a.id with rollup) t where t.`a.id + 1` is not null) as y"),
				"select id, id + 1 from acct where id <= 2",
				nil, []string{"1|2", "2|3"}},
			{"grouping sets keep an implicit expression heading",
				bankGraph("(a where a.id <= 2)", "(select t.`a.id + 1` from (select a.id + 1 group by a.id with rollup) t where t.`a.id + 1` is not null) as n"),
				"select id + 1 from acct where id <= 2",
				nil, []string{"2", "3"}},
			// Binding these expressions clones the subquery, with no grouping set.
			{"a cloned subquery keeps its implicit names",
				bankGraph("(a where a.id <= 2)", "(select (select t.id from (select a.id) t) as y order by y + 1) as x, "+
					"(select (select t.`a.id + 1` from (select a.id + 1) t) as y order by y + 1) as z, "+
					"(select row_number() over (order by (select t.id from (select a.id) t))) as rn"),
				"select id, id + 1, 1 from acct where id <= 2",
				nil, []string{"1|2|1", "2|3|1"}},
			{"HAVING sees the projected column even when an anonymous expression has the same heading",
				bankGraph("(a where a.id <= 2) where exists (select a.id + 1, t.`a.id + 1` from (select 5 as `a.id + 1`) t having `a.id + 1` = 5)", "a.id"),
				"select a.id from acct a where a.id <= 2 and exists (select a.id + 1, t.`a.id + 1` from (select 5 as `a.id + 1`) t having `a.id + 1` = 5)",
				nil, []string{"1", "2"}},
			{"an outer column has the same name as the generated placeholder",
				"select f.graph_match, (select count(*) from graph_table(bank match (a) where (select graph_match) = 2 columns (1 as dummy)) g) " +
					"from (select id as graph_match from acct where id <= 2) f",
				"select f.id, (select count(*) from acct where f.id = 2) from acct f where f.id <= 2",
				nil, []string{"1|0", "2|6"}},
			{"uncorrelated IN in the graph predicate",
				bankGraph("(a)-[t is transfer]->(b) where b.name in (select name from acct where id <= 2)", "t.amount"),
				"select t.amount " + bankJoin + " where b.name in (select name from acct where id <= 2)",
				nil, []string{"10", "20", "80"}},
			{"correlated EXISTS in a vertex predicate",
				bankGraph("(a where exists (select 1 from xfer x where x.dst = a.id and x.amount > 45))-[t is transfer]->(b)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where exists (select 1 from xfer x where x.dst = a.id and x.amount > 45)",
				nil, []string{"A|10", "A|20", "D|40"}},
			{"correlated subquery in an edge predicate",
				bankGraph("(a)-[t is transfer where (select count(*) from xfer x where x.amount > t.amount) <= 4]->(b)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where (select count(*) from xfer x where x.amount > t.amount) <= 4",
				nil, []string{"D|40", "E|50", "NULL|80"}},
			{"NOT EXISTS over two graph variables",
				bankGraph("(a)-[t is transfer]->(b) where not exists (select 1 from xfer x where x.src = b.id and x.amount > t.amount)", "a.name, b.name as b_name"),
				"select a.name, b.name " + bankJoin + " where not exists (select 1 from xfer x where x.src = b.id and x.amount > t.amount)",
				nil, []string{"A|B", "A|B", "C|C", "E|D", "NULL|A"}},
			{"correlated scalar subquery in COLUMNS",
				bankGraph("(a where a.name in ('A', 'D'))-[t is transfer]->(b)", "b.name, (select count(*) from xfer x where x.src = b.id) as out_degree"),
				"select b.name, (select count(*) from xfer x where x.src = b.id) " + bankJoin + " where a.name in ('A', 'D')",
				nil, []string{"B|0", "B|0", "E|1"}},
			{"a subquery table hides the graph variable of its name",
				bankGraph("(a where a.name = 'A')-[t is transfer]->(b)", "(select count(*) from acct a where a.id > 3) as big, a.name"),
				"select (select count(*) from acct a where a.id > 3), a.name " + bankJoin + " where a.name = 'A'",
				nil, []string{"3|A", "3|A"}},
			{"a subquery table named like the derived table",
				bankGraph("(a)-[t is transfer]->(b) where exists (select 1 from acct graph_table where graph_table.id = b.id and graph_table.name = 'E')", "a.name"),
				"select a.name " + bankJoin + " where exists (select 1 from acct graph_table where graph_table.id = b.id and graph_table.name = 'E')",
				nil, []string{"D"}},
			{"a common table expression inside a subquery",
				bankGraph("(a)-[t is transfer]->(b) where a.id in (with big as (select src from xfer where amount >= 40) select src from big)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where a.id in (with big as (select src from xfer where amount >= 40) select src from big)",
				nil, []string{"D|40", "E|50", "NULL|80", "A|10", "A|20"}},
			// A CTE hides a graph variable of its name only in a FROM clause
			// that reads it.
			{"an unused common table expression named like a variable",
				bankGraph("(a)-[t is transfer]->(b) where exists (with a as (select 1) select 1 where a.id = 1)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where exists (with a as (select 1) select 1 where a.id = 1)",
				nil, []string{"A|10", "A|20"}},
			{"a common table expression named like a variable and read",
				bankGraph("(a)-[t is transfer]->(b) where exists (with a as (select 4 as id) select 1 from a where a.id = b.id)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where exists (with a as (select 4 as id) select 1 from a where a.id = b.id)",
				nil, []string{"E|50"}},
			// The ORDER BY of a set operation names the operation's columns.
			{"a set operation ordered by its column",
				bankGraph("(a)-[t is transfer]->(b) where exists (select 1 as x union all select 2 order by x)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where exists (select 1 as x union all select 2 order by x)",
				nil, []string{"A|10", "A|20", "C|30", "D|40", "E|50", "NULL|80"}},
			{"a correlated set operation ordered by its column",
				bankGraph("(a)-[t is transfer]->(b) where t.amount in (select a.id * 10 as x union all select b.id * 10 order by x)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where t.amount in (select a.id * 10 as x union all select b.id * 10 order by x)",
				nil, []string{"A|10", "A|20", "C|30", "D|40", "E|50"}},
			{"a set operation ordered and limited in COLUMNS",
				bankGraph("(a)-[t is transfer]->(b)", "a.name, (select x from (select t.amount as x union all select 0 order by x desc limit 1) u) as top"),
				"select a.name, (select x from (select t.amount as x union all select 0 order by x desc limit 1) u) as top " + bankJoin,
				nil, []string{"A|10", "A|20", "C|30", "D|40", "E|50", "NULL|80"}},
			{"a GRAPH_TABLE nested in a subquery",
				bankGraph("(a)-[t is transfer]->(b) where a.id in (select x from graph_table(bank match (s)-[is transfer]->(d where d.name = 'B') columns (s.id as x)) g2)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where a.id in (select s.id from acct s join xfer e on e.src = s.id join acct d on d.id = e.dst where d.name = 'B')",
				nil, []string{"A|10", "A|20"}},
			{"subqueries and aggregates together",
				bankGraph("(a)-[t is transfer]->(b) where t.amount < (select avg(amount) from xfer)", "count(*) as n, (select count(*) from acct) as accounts"),
				"select count(*), (select count(*) from acct) " + bankJoin + " where t.amount < (select avg(amount) from xfer)",
				nil, []string{"4|6"}},
			{"a subquery over a property only some element tables expose",
				"select * from graph_table(ownership match (v is party) where v.salary >= (select min(salary) from person) columns (v.name))",
				"select name from person where salary >= (select min(salary) from person)",
				nil, []string{"P1"}},
			// A name that is neither a graph variable nor a subquery table
			// follows the correlation rules of any derived table.
			{"a subquery inside GRAPH_TABLE referencing the enclosing query",
				"select o.name, (select count(*) from " + bankGraph("(a)-[t is transfer]->(b) where b.id = (select o.id)", "t.amount")[len("select * from "):] + " g) from acct o",
				"select o.name, (select count(*) " + bankJoin + " where b.id = o.id) from acct o",
				nil, []string{"A|1", "B|2", "C|1", "D|1", "E|1", "NULL|0"}},
		})
	})
}

func TestGraphTableExpressionRejections(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_expr_rejections")
		defer done()
		for _, tc := range []struct{ query, err string }{
			// MySQL rejects duplicate column names of a derived table with ER_DUP_FIELDNAME.
			{bankGraph("(a)-[t is transfer]->(b)", "a.name, b.name"), "Error 1060 (42S21): Duplicate column name 'name'"},
			{bankGraph("(a)-[t is transfer]->(b)", "a.name, t.amount as NAME"), "Error 1060 (42S21): Duplicate column name 'NAME'"},
			{bankGraph("(a)-[t is transfer]->(b)", "t.amount + 1, t.amount + 1"), "Error 1060 (42S21): Duplicate column name 't.amount + 1'"},
			{bankGraph("(a)-[t is transfer]->(b) where exists (select 1 from generate_series(1, a.id) g)", "a.name"), "GRAPH_TABLE value a.id in the arguments of a table function"},
			{bankGraph("(a)-[t is transfer]->(b) where matchnum() > 1", "a.name"), "GRAPH_TABLE matchnum() outside COLUMNS"},
			{bankGraph("(a)-[t is transfer]->(b)", "element_id(a) as id"), "GRAPH_TABLE graph function element_id(a)"},
			{bankGraph("(a)-[t is transfer]->(b)", "a"), "GRAPH_TABLE element reference a"},
			{bankGraph("(a)-[t is transfer]->(b) where amount > 1", "a.name"), "GRAPH_TABLE property reference amount must be qualified by a graph variable"},
			// An unqualified name in a subquery belongs to the subquery; it must
			// not bind to the value the branches project for a.name.
			{bankGraph("(a)-[t is transfer]->(b) where exists (select 1 from xfer x where a_name = 'A')", "a.name"), "a_name"},
			{bankGraph("(a)", "(select graph_match) as x"), "graph_match"},
			{bankGraph("(a)", "(select sum(n) from graph_table(bank match (b) columns ((select graph_match) as n)) i) as x"), "graph_match"},
			{bankGraph("(a)", "a.id, (select `a.id`) as x"), "a.id"},
			{bankGraph("(a)", "matchnum() as m, (select `matchnum()`) as x"), "matchnum()"},
			// An expression does not export its input name, and an explicit
			// alias replaces a direct projection's natural output name.
			{bankGraph("(a)", "(select a.id + 1 order by id) as x"), "column id does not exist"},
			{bankGraph("(a)", "(select a.id as renamed order by id) as x"), "column id does not exist"},
			{bankGraph("(a)", "(select a.id + 1 group by a.id with rollup order by id limit 1) as x"), "column id does not exist"},
			{bankGraph("(a)", "(select a.id + 1 group by a.id with rollup having id = 2) as x"), "column id does not exist"},
			{bankGraph("(a)", "(select property_exists(a, name) order by `property_exists(a, name)`) as x"), "column property_exists(a, name) does not exist"},
			{bankGraph("(a) where exists (select a.id, t.n as id from (select 2 as n) t group by a.id, t.n with rollup order by id)", "a.name"), "Column 'id' in order clause is ambiguous"},
			{bankGraph("(a) where exists (select a.id, t.n as id from (select 2 as n) t order by id)", "a.name"), "Column 'id' in order clause is ambiguous"},
			{bankGraph("(a) where exists (select a.id, t.id from (select 2 as id) t having id = 2)", "a.name"), "Column 'id' in having clause is ambiguous"},
		} {
			err := graphQueryError(ctx, conn, tc.query)
			require.Error(t, err, tc.query)
			require.ErrorContains(t, err, tc.err, tc.query)
		}
		require.Equal(t, []string{"1"}, graphRows(t, ctx, conn, "select 1"))
	})
}
