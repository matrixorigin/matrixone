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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

const graphBankDecl = `CREATE PROPERTY GRAPH bank
	VERTEX TABLES (acct AS account KEY (id) LABEL account PROPERTIES (id, name))
	EDGE TABLES (xfer AS transfer KEY (id)
		SOURCE KEY (src) REFERENCES account (id)
		DESTINATION KEY (dst) REFERENCES account (id)
		LABEL transfer PROPERTIES (amount))`

const graphOwnershipDecl = `CREATE PROPERTY GRAPH ownership
	VERTEX TABLES (
		person AS person KEY (id) LABEL party PROPERTIES (name) LABEL human PROPERTIES (name)
			LABEL payroll PROPERTIES (salary),
		company AS company KEY (id) LABEL party PROPERTIES (name))
	EDGE TABLES (owns AS owns KEY (id)
		SOURCE KEY (owner) REFERENCES person (id)
		DESTINATION KEY (owned) REFERENCES company (id)
		LABEL owns NO PROPERTIES)`

func bankGraph(match, columns string) string {
	return "select * from graph_table(bank match " + match + " columns (" + columns + "))"
}

// Each case compares the graph with joins written from the definition.
func TestGraphTableMultiplicityAndNulls(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_multiplicity"
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer conn.Close()
		graphExec(t, ctx, conn,
			"create table acct (id int primary key, name varchar(8))",
			"insert into acct values (1, 'A'), (2, 'B'), (3, 'C'), (4, 'D'), (5, 'E'), (6, NULL)",
			"create table xfer (id int primary key, src int, dst int, amount int)",
			`insert into xfer values
				(1, 1, 2, 10), (2, 1, 2, 20),    -- parallel edges A->B
				(10, 3, 3, 30),                  -- self-loop on C
				(20, 4, 5, 40), (21, 5, 4, 50),  -- two-cycle D<->E
				(30, NULL, 1, 60),               -- NULL source
				(31, 1, 99, 70),                 -- dangling destination
				(40, 6, 1, 80)                   -- from the account with a NULL name`)
		defer registerGraph(t, ctx, conn, graphBankDecl)()

		for _, tc := range []struct {
			name, graph, oracle string
			want                []string
		}{
			{"parallel edges keep duplicate values",
				bankGraph("(a is account where a.name = 'A')-[t is transfer]->(b is account)", "b.name as name"),
				"select b.name from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst where a.name = 'A'",
				[]string{"B", "B"}},
			{"edge property and graph-level predicate",
				bankGraph("(a is account)-[t is transfer]->(b is account) where a.name = 'A' and t.amount > 15", "b.name as name, t.amount as amount"),
				"select b.name, t.amount from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst where a.name = 'A' and t.amount > 15",
				[]string{"B|20"}},
			{"incoming edges",
				bankGraph("(b is account where b.name = 'B')<-[t is transfer]-(a is account)", "a.name as name, t.amount as amount"),
				"select a.name, t.amount from acct b join xfer t on t.dst = b.id join acct a on a.id = t.src where b.name = 'B'",
				[]string{"A|10", "A|20"}},
			{"NULL and dangling endpoints match nothing",
				bankGraph("(a)-[t is transfer]->(b)", "t.amount as amount"),
				"select t.amount from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst",
				[]string{"10", "20", "30", "40", "50", "80"}},
			{"NULL property under IS NULL",
				bankGraph("(a is account where a.name is null)-[is transfer]->(b)", "b.name as name"),
				"select b.name from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst where a.name is null",
				[]string{"A"}},
			{"NULL property under comparison",
				bankGraph("(a is account where a.name <> 'A')-[is transfer]->(b)", "a.name as name"),
				"select a.name from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst where a.name <> 'A'",
				[]string{"C", "D", "E"}},
			{"repeated variable closes a walk",
				bankGraph("(a is account)-[is transfer]->(b is account)-[is transfer]->(a)", "a.name as name"),
				`select a.name from acct a join xfer t1 on t1.src = a.id join acct b on b.id = t1.dst
					join xfer t2 on t2.src = b.id join acct a2 on a2.id = t2.dst where a2.id = a.id`,
				[]string{"C", "D", "E"}},
			{"either direction",
				bankGraph("(a is account where a.name = 'D')-[t is transfer]-(b)", "b.name as name, t.amount as amount"),
				`select b.name, t.amount from acct a join xfer t on t.src = a.id join acct b on b.id = t.dst where a.name = 'D'
					union all select b.name, t.amount from acct a join xfer t on t.dst = a.id join acct b on b.id = t.src where a.name = 'D'`,
				[]string{"E|40", "E|50"}},
		} {
			graph := graphRows(t, ctx, conn, tc.graph)
			require.ElementsMatch(t, tc.want, graph, tc.name)
			require.ElementsMatch(t, graph, graphRows(t, ctx, conn, tc.oracle), tc.name)
		}

		// An either-direction self-loop matches once per edge key.
		selfLoop := bankGraph("(a is account where a.name = 'C')-[t is transfer]-(b)", "t.amount as amount, b.name as name")
		require.ElementsMatch(t, []string{"30|C"}, graphRows(t, ctx, conn, selfLoop))
		graphExec(t, ctx, conn, "insert into xfer values (11, 3, 3, 31)")
		require.ElementsMatch(t, []string{"30|C", "31|C"}, graphRows(t, ctx, conn, selfLoop))
		// Reusing the vertex must keep both parallel edges, even when the
		// projection cannot distinguish them. Both local predicates still apply.
		require.ElementsMatch(t, []string{"C", "C"}, graphRows(t, ctx, conn,
			bankGraph("(a)-[is transfer]-(a)", "a.name as name")))
		require.ElementsMatch(t, []string{"31|C"}, graphRows(t, ctx, conn,
			bankGraph("(a)-[t is transfer where t.amount > 30]-(a where a.name = 'C')", "t.amount as amount, a.name as name")))
		require.Empty(t, graphRows(t, ctx, conn,
			bankGraph("(a where a.name = 'C')-[is transfer]-(a where a.name = 'D')", "a.name as name")))
		require.ElementsMatch(t, repeatRow("C", 4), graphRows(t, ctx, conn,
			bankGraph("(a)-[is transfer]-(a)-[is transfer]-(a)", "a.name as name")))
		// Default repeatable-elements semantics: one edge may supply both hops.
		require.ElementsMatch(t, repeatRow("C", 4), graphRows(t, ctx, conn,
			bankGraph("(a is account where a.name = 'C')-[is transfer]->(b)-[is transfer]->(c)", "c.name as name")))
	})
}

func TestGraphTableCompositeKeys(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_composite"
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer conn.Close()
		graphExec(t, ctx, conn,
			"create table dept (org int, id int, name varchar(8), primary key (org, id))",
			// Unequal components make a swapped join visible.
			"insert into dept values (1, 2, 'd12'), (2, 1, 'd21')",
			"create table member (id int primary key, name varchar(8))",
			"insert into member values (1, 'm1'), (2, 'm2')",
			// Endpoint columns are wider than the vertex key.
			"create table assign (id int primary key, member_id int, org bigint, dept_id bigint)",
			"insert into assign values (1, 1, 1, 2), (2, 2, 2, 1)")
		defer registerGraph(t, ctx, conn, `CREATE PROPERTY GRAPH staffing
			VERTEX TABLES (member AS member KEY (id) LABEL member PROPERTIES (name),
				dept AS dept KEY (org, id) LABEL dept PROPERTIES (name))
			EDGE TABLES (assign AS assigned KEY (id)
				SOURCE KEY (member_id) REFERENCES member (id)
				DESTINATION KEY (org, dept_id) REFERENCES dept (org, id)
				LABEL assigned NO PROPERTIES)`)()
		graph := graphRows(t, ctx, conn,
			"select * from graph_table(staffing match (m is member)-[is assigned]->(d is dept) columns (m.name as m, d.name as d))")
		require.ElementsMatch(t, []string{"m1|d12", "m2|d21"}, graph)
		require.ElementsMatch(t, graph, graphRows(t, ctx, conn, `select m.name, d.name from member m
			join assign a on a.member_id = m.id join dept d on d.org = a.org and d.id = a.dept_id`))

		// Sharing either key component alone does not make an edge a loop.
		graphExec(t, ctx, conn,
			"insert into dept values (1, 1, 'd11')",
			"create table link_dept (id int primary key, s1 int, s2 int, d1 int, d2 int)",
			"insert into link_dept values (1,1,1,1,1), (2,1,1,1,2), (3,1,1,2,1), (4,1,1,1,NULL)")
		defer registerGraph(t, ctx, conn, `CREATE PROPERTY GRAPH departments
			VERTEX TABLES (dept AS d KEY (org, id) LABEL dept PROPERTIES (name))
			EDGE TABLES (link_dept AS l KEY (id)
				SOURCE KEY (s1, s2) REFERENCES d (org, id)
				DESTINATION KEY (d1, d2) REFERENCES d (org, id)
				LABEL link PROPERTIES (id))`)()
		require.Equal(t, []string{"d11|1"}, graphRows(t, ctx, conn,
			"select * from graph_table(departments match (v)-[e is link]-(v) columns (v.name, e.id))"))
	})
}

func TestGraphTableLabelsAndTypedNulls(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_labels"
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer conn.Close()
		graphExec(t, ctx, conn,
			"create table person (id int primary key, name varchar(8), salary int)",
			"insert into person values (1, 'P1', 100), (2, 'P2', NULL)",
			"create table company (id int primary key, name varchar(8))",
			"insert into company values (10, 'Co')",
			"create table owns (id int primary key, owner int, owned int)",
			"insert into owns values (1, 1, 10)")
		defer registerGraph(t, ctx, conn, graphOwnershipDecl)()

		// Companies do not expose salary; their branch projects a typed NULL.
		require.ElementsMatch(t, []string{"P1|100", "P2|NULL", "Co|NULL"}, graphRows(t, ctx, conn,
			"select * from graph_table(ownership match (v is party) columns (v.name as name, v.salary as pay))"))
		// The typed NULL also takes part in predicates with SQL NULL semantics.
		require.ElementsMatch(t, []string{"P1"}, graphRows(t, ctx, conn,
			"select * from graph_table(ownership match (v is party) where v.salary > 50 columns (v.name as name))"))
		require.ElementsMatch(t, []string{"P2", "Co"}, graphRows(t, ctx, conn,
			"select * from graph_table(ownership match (v is party) where v.salary is null columns (v.name as name))"))
		types := graphColumnTypes(t, ctx, conn, "select * from graph_table(ownership match (v is party) columns (v.salary as pay))")
		require.Equal(t, "INT", types[0].DatabaseTypeName())
		// A person carries both labels of the disjunction and still matches once.
		require.ElementsMatch(t, []string{"P1", "P2", "Co"}, graphRows(t, ctx, conn,
			"select * from graph_table(ownership match (v is human|party) columns (v.name as name))"))
		require.ElementsMatch(t, []string{"P1|Co"}, graphRows(t, ctx, conn,
			"select * from graph_table(ownership match (a is party)-[is owns]->(b is party) columns (a.name as a, b.name as b))"))
		// owns never ends at a human: a valid, disconnected pattern under an outer join.
		require.ElementsMatch(t, []string{"P1|NULL", "P2|NULL"}, graphRows(t, ctx, conn, `select p.name, g.x from person p
			left join graph_table(ownership match (a is party)-[is owns]->(b is human) columns (a.name as x)) g on g.x = p.name`))

		// No owns edge starts where another one ends.
		require.Empty(t, graphRows(t, ctx, conn, "select * from graph_table(ownership match (a)-[is owns]->{2}(b) columns (b.name as n))"))
		err = graphQueryError(ctx, conn, "select * from graph_table(ownership match (a)-[is owns]->*(b) columns (b.name as n))")
		require.ErrorContains(t, err, "without an upper bound")
		require.Equal(t, []string{"1"}, graphRows(t, ctx, conn, "select 1"))
	})
}

// A declaration is visible only in its own account and database.
func TestGraphTableDeclarationScope(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		const (
			database = "pgq_scope"
			other    = "pgq_scope_other"
			account  = "pgq_scope_account"
		)
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop account if exists "+account,
			"drop database if exists "+database, "drop database if exists "+other)
		defer conn.Close()
		const table = "create table employee (id bigint primary key, name varchar(32), manager_id bigint)"
		graphExec(t, ctx, conn, table)
		defer registerGraph(t, ctx, conn, graphOrgDecl)()
		require.Empty(t, graphRows(t, ctx, conn, managerChain("Alice", 1)))

		execSQLRequire(t, ctx, db, "create database "+other)
		otherConn := graphConn(t, ctx, db, other)
		defer otherConn.Close()
		graphExec(t, ctx, otherConn, table)
		err = graphQueryError(ctx, otherConn, managerChain("Alice", 1))
		require.ErrorContains(t, err, "unknown property graph")

		execSQLRequire(t, ctx, db, "create account "+account+" admin_name 'admin' identified by '111'")
		tenant, err := sql.Open("mysql", fmt.Sprintf("%s#admin:111@tcp(127.0.0.1:%d)/", account, port))
		require.NoError(t, err)
		defer tenant.Close()
		execSQLRequire(t, ctx, tenant, "create database "+database)
		tenantConn := graphConn(t, ctx, tenant, database)
		defer tenantConn.Close()
		graphExec(t, ctx, tenantConn, table)
		err = graphQueryError(ctx, tenantConn, managerChain("Alice", 1))
		require.ErrorContains(t, err, "unknown property graph")
	})
}

// A graph query needs SELECT on every base table its lowered query reads,
// including the tables of a disconnected pattern that returns no rows.
func TestGraphTableBaseTablePrivileges(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		const (
			database = "pgq_privileges"
			role     = "pgq_reader_role"
			user     = "pgq_reader"
			password = "PgqReader01"
		)
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop user if exists "+user, "drop role if exists "+role,
			"drop database if exists "+database)
		defer conn.Close()
		graphExec(t, ctx, conn,
			"create table person (id int primary key, name varchar(8), salary int)",
			"insert into person values (1, 'P1', 100)",
			"create table company (id int primary key, name varchar(8))",
			"insert into company values (10, 'Co')",
			"create table owns (id int primary key, owner int, owned int)",
			"insert into owns values (1, 1, 10)")
		defer registerGraph(t, ctx, conn, graphOwnershipDecl)()
		for _, s := range []string{
			"create role " + role,
			"create user " + user + " identified by '" + password + "' default role " + role,
			"grant connect on account * to " + role,
			"grant select on table " + database + ".person to " + role,
			"grant select on table " + database + ".company to " + role,
			"grant select on property graph " + database + ".ownership to " + role,
		} {
			execSQLRequire(t, ctx, db, s)
		}
		reader, err := sql.Open("mysql", fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/%s", user, role, password, port, database))
		require.NoError(t, err)
		defer reader.Close()
		readerConn, err := reader.Conn(ctx)
		require.NoError(t, err)
		defer readerConn.Close()

		vertexOnly := "select * from graph_table(ownership match (v is party) columns (v.name as name))"
		connected := "select * from graph_table(ownership match (a is party)-[is owns]->(b is party) columns (b.name as name))"
		disconnected := "select * from graph_table(ownership match (a is party)-[is owns]->(b is human) columns (b.name as name))"
		require.ElementsMatch(t, []string{"P1", "Co"}, graphRows(t, ctx, readerConn, vertexOnly))
		for _, q := range []string{connected, disconnected} {
			err := graphQueryError(ctx, readerConn, q)
			require.ErrorContains(t, err, "privilege", q)
		}
		execSQLRequire(t, ctx, db, "grant select on table "+database+".owns to "+role)
		require.Equal(t, []string{"Co"}, graphRows(t, ctx, readerConn, connected))
		require.Empty(t, graphRows(t, ctx, readerConn, disconnected))
	})
}
