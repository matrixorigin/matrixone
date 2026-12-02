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

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

const createOrgGraph = `CREATE PROPERTY GRAPH org_graph
    VERTEX TABLES (employee AS people KEY (id) LABEL person PROPERTIES (name))
    EDGE TABLES (employee AS reports KEY (id)
        SOURCE KEY (id) REFERENCES people (id)
        DESTINATION KEY (manager_id) REFERENCES people (id)
        LABEL reports_to NO PROPERTIES)`

type graphQueryForm struct{ name, sql string }

var oneHopQueries = [...]graphQueryForm{
	{"graph", `SELECT * FROM GRAPH_TABLE (
		org_graph MATCH (e IS person WHERE e.name = '%s')
		-[IS reports_to]->(m IS person) COLUMNS (m.name AS manager_name))`},
	// Match the general three-scan lowering's equality operand order:
	// the shuffle planner can choose a different key for the commuted equality.
	{"three_alias", `SELECT m.name AS manager_name FROM employee AS e
		JOIN employee AS r ON r.id = e.id JOIN employee AS m ON r.manager_id = m.id
		WHERE e.name = '%s'`},
	{"two_alias", `SELECT m.name AS manager_name FROM employee AS e
		JOIN employee AS m ON m.id = e.manager_id WHERE e.name = '%s'`},
}

func execOneHopSQL(t testing.TB, ctx context.Context, conn *sql.Conn, query string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, query)
	require.NoError(t, err, query)
}

func withOneHopGraph(t testing.TB, ctx context.Context, c embed.Cluster, database string, run func(*sql.Conn)) {
	t.Helper()
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	execOneHopSQL(t, ctx, conn, "create database "+database)
	defer func() {
		if err := cleanupSQLIntegrationCatalog(db, "drop database if exists "+database); err != nil {
			t.Errorf("cleaning up %s: %v", database, err)
		}
	}()
	execOneHopSQL(t, ctx, conn, "use "+database)
	execOneHopSQL(t, ctx, conn, "create table employee (id bigint primary key, name varchar(32), manager_id bigint)")

	execOneHopSQL(t, ctx, conn, createOrgGraph)
	run(conn)
}

// Read the original projection through EOF. Only correctness runs tally names.
func readManagerNames(t testing.TB, ctx context.Context, conn *sql.Conn, query string, counts map[string]int) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err, query)
	scanManagerNames(t, rows, counts)
}

func scanManagerNames(t testing.TB, rows *sql.Rows, counts map[string]int) {
	t.Helper()
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"manager_name"}, cols)
	var name sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		if counts != nil {
			counts[string(name)]++
		}
	}
	require.NoError(t, rows.Err())
}

func TestExplainOneHopGraphTable(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		withOneHopGraph(t, ctx, c, "pgq_one_hop", func(conn *sql.Conn) {
			execOneHopSQL(t, ctx, conn, "insert into employee values (1, 'Robin', null), (2, 'Alice', 1), (3, 'Alice', 1), (4, 'Alice', null), (5, 'Alice', 99)")
			for _, tc := range oneHopQueries {
				for _, filter := range []string{"Alice", "Robin"} {
					got, want := map[string]int{}, map[string]int{}
					if filter == "Alice" {
						want["Robin"] = 2
					}
					readManagerNames(t, ctx, conn, fmt.Sprintf(tc.sql, filter), got)
					require.Equal(t, want, got, "%s/%s", tc.name, filter)
				}
			}
			query := "EXPLAIN " + fmt.Sprintf(oneHopQueries[0].sql, "Alice")
			logical, err := testutils.QueryText(ctx, conn, query)
			require.NoError(t, err)
			require.Equal(t, 2, strings.Count(logical, "Table Scan on pgq_one_hop.employee"), logical)
			require.Equal(t, 1, strings.Count(logical, "Join Type: INNER"), logical)
			t.Logf("One-hop fixture EXPLAIN\n%s", logical)
			checkOneHopEdgeBindings(t, ctx, conn)
			checkGraphDDL(t, ctx, conn)
			execOneHopSQL(t, ctx, conn, "use mo_catalog")
			_, err = testutils.QueryText(ctx, conn, query)
			require.ErrorContains(t, err, "unknown property graph")
		})
	})
}

func checkOneHopEdgeBindings(t *testing.T, ctx context.Context, conn *sql.Conn) {
	t.Helper()
	execOneHopSQL(t, ctx, conn, "create table reporting (edge_id bigint primary key, employee_id bigint, boss_id bigint)")
	execOneHopSQL(t, ctx, conn, "insert into reporting values (10, 2, 1), (11, 2, 1)")
	execOneHopSQL(t, ctx, conn, `CREATE PROPERTY GRAPH edge_bindings
        VERTEX TABLES (employee AS people KEY (id) LABEL person PROPERTIES (name, id AS employee_no))
        EDGE TABLES (
            employee AS inline_edge KEY (id) SOURCE KEY (id) REFERENCES people (id)
              DESTINATION KEY (manager_id) REFERENCES people (id) LABEL inline_report PROPERTIES (id AS ref),
            reporting AS separate_edge KEY (edge_id) SOURCE KEY (employee_id) REFERENCES people (id)
              DESTINATION KEY (boss_id) REFERENCES people (id) LABEL separate_report PROPERTIES (edge_id AS ref))`)
	const query = `select concat(edge_no, '/', employee_name, '/', manager_name) from graph_table(
		edge_bindings match (e is person where e.employee_no = 2)-[r is %s where r.ref > 1]->(m is person)
		columns (r.ref as edge_no, e.name as employee_name, m.name as manager_name)) order by edge_no`
	for _, tc := range []struct {
		label, rows string
		scans       int
	}{
		{"inline_report", "2/Alice/Robin", 2},
		{"separate_report", "10/Alice/Robin\n11/Alice/Robin", 3},
	} {
		sql := fmt.Sprintf(query, tc.label)
		rows, err := testutils.QueryText(ctx, conn, sql)
		require.NoError(t, err)
		require.Equal(t, tc.rows, rows)
		logical, err := testutils.QueryText(ctx, conn, "explain "+sql)
		require.NoError(t, err)
		require.Equal(t, tc.scans, strings.Count(logical, "Table Scan on"), logical)
	}
	inline := fmt.Sprintf(query, "inline_report")
	rows, err := testutils.QueryText(ctx, conn, strings.Replace(inline, "r.ref > 1", "r.ref > 2", 1))
	require.NoError(t, err)
	require.Empty(t, rows, "the named edge's filter still applies on the shared scan")
	// Sharing the scan must not give the edge access to vertex-only properties.
	_, err = testutils.QueryText(ctx, conn, strings.Replace(inline, "r.ref > 1", "r.name = 'Alice'", 1))
	require.ErrorContains(t, err, "unknown graph property")
}

func checkGraphDDL(t *testing.T, ctx context.Context, conn *sql.Conn) {
	t.Helper()
	reversed := createDownwardGraph()
	for _, tc := range []struct{ from, to, msg string }{
		{"DESTINATION KEY (id)", "DESTINATION KEY (missing)", "unknown graph endpoint column"},
		{"REFERENCES people (id)", "REFERENCES reports (id)", "unknown vertex alias"},
		{"REFERENCES people (id)", "REFERENCES people (name)", "complete ordered key"},
		{"SOURCE KEY (manager_id)", "SOURCE KEY (manager_id,id)", "complete ordered key"},
		{"people KEY (id)", "people KEY (name)", "declared primary key"},
		{"PROPERTIES (name)", "PROPERTIES (missing)", "unknown graph property column"},
		{"PROPERTIES (name)", "PROPERTIES (name, id as name)", "duplicate graph property"},
		{"employee AS reports", "employee AS people", "duplicate graph element alias"},
	} {
		_, err := conn.ExecContext(ctx, strings.Replace(reversed, tc.from, tc.to, 1))
		require.ErrorContains(t, err, tc.msg)
	}
	_, err := conn.ExecContext(ctx, "EXPLAIN "+reversed)
	require.Error(t, err) // The dialect limits EXPLAIN to query and DML statements.
	execOneHopSQL(t, ctx, conn, "begin")
	execOneHopSQL(t, ctx, conn, reversed)
	execOneHopSQL(t, ctx, conn, "rollback")
	execOneHopSQL(t, ctx, conn, reversed)
	_, err = conn.ExecContext(ctx, strings.Replace(createOrgGraph, "org_graph", "downward", 1))
	require.ErrorContains(t, err, "already exists")
	downward := strings.Replace(fmt.Sprintf(oneHopQueries[0].sql, "Robin"), "org_graph", "downward", 1)
	got := map[string]int{}
	readManagerNames(t, ctx, conn, downward, got)
	require.Equal(t, map[string]int{"Alice": 2}, got)
	execOneHopSQL(t, ctx, conn, "update employee set manager_id = null where id = 2")
	got = map[string]int{}
	readManagerNames(t, ctx, conn, downward, got)
	require.Equal(t, map[string]int{"Alice": 1}, got)
}

func createDownwardGraph() string {
	return strings.NewReplacer("org_graph", "downward", "SOURCE KEY (id)", "SOURCE KEY (manager_id)",
		"DESTINATION KEY (manager_id)", "DESTINATION KEY (id)").Replace(createOrgGraph)
}
