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

// SQL/PGQ GRAPH_TABLE queries over the worked example in
// docs/design/sql-pgq-one-multi-hops.md. Every graph result is compared, as a
// bag of rows, with SQL written independently from the graph definition.

const graphEmployeeRows = `insert into employee values
	(1, 'Robin', 6), (2, 'Alice', 1), (3, 'Alice', 1),
	(4, 'Alice', NULL), (5, 'Alice', 99), (6, 'Dana', 7),
	(7, 'Lee', NULL), (8, 'Alice', 9), (9, 'Kim', 10),
	(10, 'Pat', 99), (11, 'Sol', 11)`

const graphOrgDecl = `CREATE PROPERTY GRAPH org_graph
	VERTEX TABLES (employee AS people KEY (id) LABEL person PROPERTIES (name))
	EDGE TABLES (employee AS reports KEY (id)
		SOURCE KEY (id) REFERENCES people (id)
		DESTINATION KEY (manager_id) REFERENCES people (id)
		LABEL reports_to NO PROPERTIES)`

type graphQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// graphQueryError runs a query to its end and returns its error. Some errors
// surface only while the rows are read.
func graphQueryError(ctx context.Context, q graphQuerier, query string, args ...any) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

// graphColumnTypes returns the result column types of a query.
func graphColumnTypes(t *testing.T, ctx context.Context, q graphQuerier, query string) []*sql.ColumnType {
	t.Helper()
	rows, err := q.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()
	types, err := rows.ColumnTypes()
	require.NoError(t, err)
	require.NoError(t, rows.Err())
	return types
}

// graphRows returns every row with its columns joined by '|' and NULL spelled out.
func graphRows(t *testing.T, ctx context.Context, q graphQuerier, query string, args ...any) []string {
	t.Helper()
	rows, err := q.QueryContext(ctx, query, args...)
	require.NoError(t, err, query)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	values := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range values {
		ptrs[i] = &values[i]
	}
	out := []string{}
	for rows.Next() {
		require.NoError(t, rows.Scan(ptrs...))
		fields := make([]string, len(values))
		for i, v := range values {
			fields[i] = "NULL"
			if v.Valid {
				fields[i] = v.String
			}
		}
		out = append(out, strings.Join(fields, "|"))
	}
	require.NoError(t, rows.Err(), query)
	return out
}

// planOperators counts the operators of an EXPLAIN result by name. Operator
// lines are the root line and the lines introduced by "->"; the indented
// lines in between are attributes of the operator above them.
func planOperators(plan []string) map[string]int {
	counts := map[string]int{}
	for i, raw := range plan {
		line := strings.TrimSpace(raw)
		if i > 0 && !strings.HasPrefix(line, "->") {
			continue
		}
		name := strings.TrimSpace(strings.TrimPrefix(line, "->"))
		if j := strings.Index(name, " on "); j >= 0 {
			name = name[:j]
		}
		counts[name]++
	}
	return counts
}

func repeatRow(row string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = row
	}
	return out
}

// openGraphDatabase creates a database and returns the admin pool and a
// connection that uses it. The caller drops the database.
func openGraphDatabase(t *testing.T, ctx context.Context, cn embed.ServiceOperator, database string) (*sql.DB, *sql.Conn) {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	execSQLRequire(t, ctx, db, "create database "+database)
	return db, graphConn(t, ctx, db, database)
}

func graphConn(t *testing.T, ctx context.Context, db *sql.DB, database string) *sql.Conn {
	t.Helper()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	graphExec(t, ctx, conn, "use "+database)
	return conn
}

func graphExec(t *testing.T, ctx context.Context, conn *sql.Conn, statements ...string) {
	t.Helper()
	for _, s := range statements {
		_, err := conn.ExecContext(ctx, s)
		require.NoError(t, err, s)
	}
}

// registerGraph creates a graph in the connection's database. The returned
// function drops it again.
func registerGraph(t *testing.T, ctx context.Context, conn *sql.Conn, ddl string) func() {
	t.Helper()
	graphExec(t, ctx, conn, ddl)
	m := graphDeclName.FindStringSubmatch(ddl)
	require.NotNil(t, m, ddl)
	return func() { graphExec(t, ctx, conn, "drop property graph if exists "+m[1]) }
}

// managerGraph is GRAPH_TABLE with an explicitly written chain of hops.
func managerGraph(from string, hops int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "graph_table(org_graph match (a is person where a.name = '%s')", from)
	for i := 1; i <= hops; i++ {
		fmt.Fprintf(&b, "-[is reports_to]->(m%d is person)", i)
	}
	fmt.Fprintf(&b, " columns (m%d.name as manager_name))", hops)
	return b.String()
}

func managerChain(from string, hops int) string { return "select * from " + managerGraph(from, hops) }

// managerJoins spells out the same chain in SQL: with a separate alias for
// every edge role, or reading the edge from its source employee row.
func managerJoins(from string, hops int, edgeAliases bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "select m%d.name as manager_name from employee m0", hops)
	for i := 1; i <= hops; i++ {
		if edgeAliases {
			fmt.Fprintf(&b, " join employee r%d on r%d.id = m%d.id join employee m%d on m%d.id = r%d.manager_id", i, i, i-1, i, i, i)
		} else {
			fmt.Fprintf(&b, " join employee m%d on m%d.id = m%d.manager_id", i, i, i-1)
		}
	}
	fmt.Fprintf(&b, " where m0.name = '%s'", from)
	return b.String()
}

func TestGraphTableWorkedExample(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_worked_example"
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer conn.Close()
		graphExec(t, ctx, conn,
			"create table employee (id bigint primary key, name varchar(32), manager_id bigint)",
			graphEmployeeRows)
		defer registerGraph(t, ctx, conn, graphOrgDecl)()

		for _, tc := range []struct {
			from string
			hops int
			want []string
		}{
			{"Alice", 1, append(repeatRow("Robin", 2), "Kim")},
			{"Alice", 2, append(repeatRow("Dana", 2), "Pat")},
			{"Alice", 3, repeatRow("Lee", 2)},
			{"Sol", 4, []string{"Sol"}}, // a self-loop supplies every hop
			{"Lee", 1, []string{}},      // NULL manager
			{"Pat", 1, []string{}},      // dangling manager ID
		} {
			name := fmt.Sprintf("%s/%d-hops", tc.from, tc.hops)
			graph := graphRows(t, ctx, conn, managerChain(tc.from, tc.hops))
			require.ElementsMatch(t, tc.want, graph, name)
			require.ElementsMatch(t, graph, graphRows(t, ctx, conn, managerJoins(tc.from, tc.hops, true)), name)
			require.ElementsMatch(t, graph, graphRows(t, ctx, conn, managerJoins(tc.from, tc.hops, false)), name)
		}

		// The edge and both endpoints can use one employee scan. The other
		// endpoint must still enforce manager_id = id in either orientation.
		for _, hop := range []string{"-[is reports_to]-", "<-[is reports_to]-"} {
			query := "select * from graph_table(org_graph match (a)" + hop + "(a) columns (a.name))"
			require.Equal(t, []string{"Sol"}, graphRows(t, ctx, conn, query), hop)
		}

		types := graphColumnTypes(t, ctx, conn, managerChain("Alice", 1))
		require.Len(t, types, 1)
		require.Equal(t, "manager_name", types[0].Name())
		require.Equal(t, "VARCHAR", types[0].DatabaseTypeName())

		oneHop := managerGraph("Alice", 1)
		require.Equal(t, []string{"Kim|1", "Robin|2"}, graphRows(t, ctx, conn,
			"select manager_name, count(*) from "+oneHop+" as g group by manager_name order by manager_name"))
		require.Equal(t, []string{"Kim"}, graphRows(t, ctx, conn,
			"select manager_name from "+oneHop+" as g order by manager_name limit 1"))
		require.ElementsMatch(t, []string{"Robin|1", "Robin|1", "Kim|9"}, graphRows(t, ctx, conn,
			"select g.manager_name, e.id from "+oneHop+" as g join employee e on e.name = g.manager_name"))
		require.Equal(t, []string{"Robin|NULL"}, graphRows(t, ctx, conn, `select e.name, g.manager_name from employee e
			left join graph_table(org_graph match (a is person where a.name = 'Nobody')-[is reports_to]->(m is person)
			columns (m.name as manager_name)) g on g.manager_name = e.name where e.id = 1`))

		plan := strings.Join(graphRows(t, ctx, conn, "explain "+managerChain("Alice", 1)), "\n")
		require.Contains(t, plan, "Table Scan on "+database+".employee")
		require.Contains(t, plan, "Join")
		require.Contains(t, plan, "a_0.name = 'Alice'", "scans are named after graph variables")
		// The lowered plan has exactly the operators of the hand-written joins
		// that read each edge from its source row: no extra scan, join or union.
		for hops := 1; hops <= 3; hops++ {
			graphPlan := graphRows(t, ctx, conn, "explain "+managerChain("Alice", hops))
			joinPlan := graphRows(t, ctx, conn, "explain "+managerJoins("Alice", hops, false))
			require.Equal(t, planOperators(joinPlan), planOperators(graphPlan), "%d hops", hops)
			require.Equal(t, hops+1, planOperators(graphPlan)["Table Scan"], "%d hops", hops)
		}

		t.Run("prepared", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, `select * from graph_table(org_graph
				match (a is person where a.name = ?)-[is reports_to]->(m is person) columns (m.name as manager_name))`)
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				from string
				want []string
			}{{"Alice", append(repeatRow("Robin", 2), "Kim")}, {"Dana", []string{"Lee"}}, {"Alice", append(repeatRow("Robin", 2), "Kim")}} {
				got := func() []string {
					rows, err := stmt.QueryContext(ctx, tc.from)
					require.NoError(t, err)
					defer rows.Close()
					var names []string
					for rows.Next() {
						var name string
						require.NoError(t, rows.Scan(&name))
						names = append(names, name)
					}
					require.NoError(t, rows.Err())
					return names
				}()
				require.ElementsMatch(t, tc.want, got, tc.from)
			}
		})

	})
}

// A graph query and the equivalent joins read the same transaction snapshot.
func TestGraphTableSnapshotVisibility(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_snapshot"
		db, reader := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer reader.Close()
		graphExec(t, ctx, reader,
			"create table employee (id bigint primary key, name varchar(32), manager_id bigint)",
			graphEmployeeRows)
		defer registerGraph(t, ctx, reader, graphOrgDecl)()
		writer := graphConn(t, ctx, db, database)
		defer writer.Close()

		check := func(want []string, phase string) {
			t.Helper()
			graph := graphRows(t, ctx, reader, managerChain("Alice", 3))
			require.ElementsMatch(t, want, graph, phase)
			require.ElementsMatch(t, graph, graphRows(t, ctx, reader, managerJoins("Alice", 3, true)), phase)
		}
		graphExec(t, ctx, reader, "set transaction isolation level repeatable read", "begin")
		check(repeatRow("Lee", 2), "before the update")
		// Dana now reports to Kim: the middle edge of both three-hop walks.
		graphExec(t, ctx, writer, "update employee set manager_id = 9 where id = 6")
		check(repeatRow("Lee", 2), "same transaction after a concurrent commit")
		graphExec(t, ctx, reader, "commit")
		check(repeatRow("Kim", 2), "fresh transaction")
	})
}

// KILL QUERY stops a running graph query and leaves the connection usable.
func TestGraphTableKillQuery(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_kill"
		db, victim := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer victim.Close()
		graphExec(t, ctx, victim,
			"create table employee (id bigint primary key, name varchar(32), manager_id bigint)",
			graphEmployeeRows)
		defer registerGraph(t, ctx, victim, graphOrgDecl)()

		var id uint32
		require.NoError(t, victim.QueryRowContext(ctx, "select connection_id()").Scan(&id))
		const slow = "select sleep(5) from graph_table(org_graph match (a is person) columns (a.name as n))"
		done := make(chan error, 1)
		go func() {
			done <- graphQueryError(ctx, victim, slow)
		}()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for active := 0; active == 0; {
			require.NoError(t, db.QueryRowContext(ctx, fmt.Sprintf(
				"select count(*) from information_schema.processlist where conn_id=%d and info='%s'", id, slow)).Scan(&active))
			select {
			case <-ctx.Done():
				t.Fatal("graph query never became active:", ctx.Err())
			case <-tick.C:
			}
		}
		execSQLRequire(t, ctx, db, fmt.Sprintf("kill query %d", id))
		select {
		case err := <-done:
			var me *mysql.MySQLError
			require.ErrorAs(t, err, &me)
			require.Equal(t, uint16(1317), me.Number)
		case <-ctx.Done():
			t.Fatal("killed graph query did not return:", ctx.Err())
		}
		require.ElementsMatch(t, append(repeatRow("Robin", 2), "Kim"), graphRows(t, ctx, victim, managerChain("Alice", 1)))
	})
}
