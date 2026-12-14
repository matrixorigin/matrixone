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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// graphFrom turns bankGraph's query into its FROM item.
func graphFrom(query string) string { return query[len("select * from "):] }

func TestGraphTableWindowFunctions(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_windows")
		defer done()

		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"ROW_NUMBER over every match",
				bankGraph("(a)-[t is transfer]->(b)", "row_number() over (order by t.amount) as rn, t.amount"),
				"select row_number() over (order by t.amount), t.amount " + bankJoin,
				nil, []string{"1|10", "2|20", "3|30", "4|40", "5|50", "6|80"}},
			{"a partitioned aggregate window",
				bankGraph("(a)-[t is transfer]->(b)", "sum(t.amount) over (partition by a.name) as s, a.name"),
				"select sum(t.amount) over (partition by a.name), a.name " + bankJoin,
				nil, []string{"30|A", "30|A", "30|C", "40|D", "50|E", "80|NULL"}},
			{"a frame clause",
				bankGraph("(a)-[t is transfer]->(b)", "sum(t.amount) over (order by t.amount rows between 1 preceding and current row) as s"),
				"select sum(t.amount) over (order by t.amount rows between 1 preceding and current row) " + bankJoin,
				nil, []string{"10", "30", "50", "70", "90", "130"}},
			{"a window spans the branches of an either-direction edge",
				bankGraph("(a is account where a.name = 'D')-[t is transfer]-(b)", "count(*) over () as n, rank() over (order by t.amount desc) as r, t.amount"),
				`select count(*) over (), rank() over (order by amount desc), amount from (select t.amount ` + bankJoin + ` where a.name = 'D'
					union all select t.amount from acct a join xfer t on t.dst = a.id join acct b on b.id = t.src where a.name = 'D') u`,
				nil, []string{"2|2|40", "2|1|50"}},
			{"a window spans the element tables of a label",
				"select * from graph_table(ownership match (v is party) columns (v.name, dense_rank() over (order by v.salary) as r))",
				"select name, dense_rank() over (order by salary) from (select name, salary from person union all select name, null from company) u",
				nil, []string{"P2|1", "Co|1", "P1|2"}},
			{"a window over an aggregate",
				bankGraph("(a)-[t is transfer]->(b)", "count(*) as n, sum(count(*)) over () as total"),
				"select count(*), sum(count(*)) over () " + bankJoin,
				nil, []string{"6|6"}},
		})
	})
}

func TestGraphTableTableFunctionsInSubqueries(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_table_functions")
		defer done()

		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"a table function in a subquery",
				bankGraph("(a)-[t is transfer]->(b) where t.amount in (select result * 10 from generate_series(1, 3) g)", "a.name, t.amount"),
				"select a.name, t.amount " + bankJoin + " where t.amount in (select result * 10 from generate_series(1, 3) g)",
				nil, []string{"A|10", "A|20", "C|30"}},
			// A graph value reaches the table function through a table of the subquery.
			{"CROSS APPLY correlated through a subquery table",
				bankGraph("(a)-[t is transfer]->(b) where exists (select 1 from acct x cross apply generate_series(1, x.id) g where x.id = a.id and g.result = 4)", "a.name"),
				"select a.name " + bankJoin + " where exists (select 1 from acct x cross apply generate_series(1, x.id) g where x.id = a.id and g.result = 4)",
				nil, []string{"D", "E", "NULL"}},
		})
	})
}

func TestGraphTableMatchNumber(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_matchnum")
		defer done()

		// As in Oracle, a match number is unique to its match; numbers need not
		// be consecutive and their order is unspecified.
		require.Equal(t, []string{"6|6|230"}, graphRows(t, ctx, conn,
			"select count(*), count(distinct m), sum(amount) from "+
				graphFrom(bankGraph("(a)-[t is transfer]->(b)", "matchnum() as m, t.amount"))+" g where m > 0"))
		// Matches of both orientations of an either-direction edge are numbered together.
		require.Equal(t, []string{"2|2"}, graphRows(t, ctx, conn,
			"select count(*), count(distinct m) from "+
				graphFrom(bankGraph("(a is account where a.name = 'D')-[t is transfer]-(b)", "matchnum() as m"))+" g"))
		// Under aggregation, each match after every predicate, including one
		// with a subquery, still has its own number.
		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"MATCHNUM under aggregation after a predicate with a subquery",
				bankGraph("(a)-[t is transfer]->(b) where t.amount < (select avg(amount) from xfer)", "count(distinct matchnum()) as numbers, count(*) as n"),
				"select count(*), count(*) " + bankJoin + " where t.amount < (select avg(amount) from xfer)",
				nil, []string{"4|4"}},
		})
	})
}

func TestGraphTablePropertyExists(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		_, conn, done := openBankGraph(t, ctx, cn, "pgq_property_exists")
		defer done()

		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"existence per element table, not per value",
				"select * from graph_table(ownership match (v is party) columns (v.name, property_exists(v, salary) as paid))",
				"select name, true from person union all select name, false from company",
				nil, []string{"P1|1", "P2|1", "Co|0"}},
			{"in an element predicate",
				"select * from graph_table(ownership match (v is party where property_exists(v, salary)) columns (v.name))",
				"select name from person",
				nil, []string{"P1", "P2"}},
			// human does not name salary; payroll, another label of person, does.
			{"through any label of the element table",
				"select * from graph_table(ownership match (v is human) columns (v.name, property_exists(v, salary) as paid))",
				"select name, true from person",
				nil, []string{"P1|1", "P2|1"}},
			{"under aggregation",
				"select * from graph_table(ownership match (v is party) columns (sum(case when property_exists(v, salary) then 1 else 0 end) as paid))",
				"select count(*) from person",
				nil, []string{"2"}},
			{"for an edge",
				bankGraph("(a)-[t is transfer]->(b)", "property_exists(t, amount) as has_amount, property_exists(t, name) as has_name"),
				"select true, false " + bankJoin,
				nil, []string{"1|0", "1|0", "1|0", "1|0", "1|0", "1|0"}},
			// Oracle: FALSE when the property does not exist in any of the
			// labels, including a property no element table declares.
			{"for a property the graph does not declare",
				bankGraph("(a)-[t is transfer]->(b) where not property_exists(a, nope)", "property_exists(b, nope) as e"),
				"select false " + bankJoin,
				nil, []string{"0", "0", "0", "0", "0", "0"}},
		})
	})
}
