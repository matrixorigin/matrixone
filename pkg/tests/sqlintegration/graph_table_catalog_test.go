// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlintegration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

// GRAPH_TABLE over graphs stored in the catalog: what a query needs to read a
// graph, what it sees after the graph or its tables change, and how a view
// over a graph travels with its database.

const pgManagers = "select * from graph_table(org_graph match (e is person)-[is reports_to]->(m is person) columns (e.name as name, m.name as manager_name))"

// A query needs SELECT on the graph and on every base table its pattern
// matches. Neither replaces the other, and a grant on the graph is a table
// grant on its relation.
func TestGraphTableRequiresGraphAndTablePrivileges(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database, role, user, password = "pgq_query_privs", "pgq_query_role", "pgq_query_user", "PgqQuery01"
		port := cn.GetServiceConfig().CN.Frontend.Port
		admin := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop user if exists "+user, "drop role if exists "+role, "drop database if exists "+database)
		pgExec(t, ctx, admin, "create database "+database, "use "+database, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph,
			"create role "+role, "create user "+user+" identified by '"+password+"' default role "+role,
			"grant connect on account * to "+role)
		reader := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/%s", user, role, password, port, database))
		denied := func(phase string) {
			t.Helper()
			_, err := reader.ExecContext(ctx, pgManagers)
			require.ErrorContains(t, err, "privilege", phase)
		}
		want := []string{"Alice|Robin"}
		require.Equal(t, want, pgRows(t, ctx, admin, pgManagers))

		denied("no grant")
		pgExec(t, ctx, admin, "grant select on property graph org_graph to "+role)
		denied("graph only")
		pgExec(t, ctx, admin, "revoke select on property graph org_graph from "+role, "grant select on table "+database+".employee to "+role)
		denied("table only")
		pgExec(t, ctx, admin, "grant select on property graph org_graph to "+role)
		require.Equal(t, want, pgRows(t, ctx, reader, pgManagers))
		// Revoke from another session while the ordinary SELECT is still warm.
		pgExec(t, ctx, admin, "revoke select on table "+database+".employee from "+role)
		denied("base table grant revoked")
		pgExec(t, ctx, admin, "grant select on table "+database+".employee to "+role)
		require.Equal(t, want, pgRows(t, ctx, reader, pgManagers))
		// A prepared query is authorized again on every execution.
		pgExec(t, ctx, reader, "prepare managers from '"+pgManagers+"'")
		require.Equal(t, want, pgRows(t, ctx, reader, "execute managers"))
		pgExec(t, ctx, admin, "revoke select on property graph org_graph from "+role)
		_, err = reader.ExecContext(ctx, "execute managers")
		require.ErrorContains(t, err, "privilege")
		denied("graph grant revoked")
		pgExec(t, ctx, admin, "grant select on table "+database+".org_graph to "+role)
		require.Equal(t, want, pgRows(t, ctx, reader, "execute managers"))
		// A graph recreated under the same name has no grants.
		pgExec(t, ctx, admin, "drop property graph org_graph", pgOrgGraph)
		denied("graph recreated")
	})
}

// A query binds the graph's stored declaration when it runs, so it follows
// the graph and its tables, also from a statement prepared before the change.
func TestGraphTableFollowsTheCatalog(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database = "pgq_query_catalog"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		pgExec(t, ctx, conn, "create database "+database, "use "+database, pgEmployeeTable,
			"create table mentor (id bigint primary key, name varchar(32), manager_id bigint)",
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)",
			"insert into mentor values (1, 'Dana', null), (2, 'Kim', 1)",
			pgOrgGraph, "prepare managers from '"+pgManagers+"'")
		execute := func() []string { return pgRows(t, ctx, conn, "execute managers") }
		failed := func(want string) {
			t.Helper()
			for _, query := range []string{pgManagers, "execute managers"} {
				_, err := conn.ExecContext(ctx, query)
				require.ErrorContains(t, err, want, query)
			}
		}
		require.Equal(t, []string{"Alice|Robin"}, execute())

		// DDL on the reader would clear its session cache. Change the graph
		// from a second connection without changing any table used by the join.
		writer := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/%s", cn.GetServiceConfig().CN.Frontend.Port, database))
		require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, conn, pgManagers))
		const withUnused = `create property graph org_graph
			vertex tables (employee as people key (id) label person properties (name),
				mentor as other key (id) label mentor properties (name))
			edge tables (employee as reports key (id)
				source key (manager_id) references people (id)
				destination key (id) references people (id) label reports_to no properties)`
		pgExec(t, ctx, writer, "drop property graph org_graph", withUnused)
		require.Equal(t, []string{"Robin|Alice"}, pgRows(t, ctx, conn, pgManagers))
		pgExec(t, ctx, writer, "alter table mentor rename column name to full_name")
		failed("property graph " + database + ".org_graph is invalid")
		pgExec(t, ctx, writer, "alter table mentor rename column full_name to name")
		require.Equal(t, []string{"Robin|Alice"}, pgRows(t, ctx, conn, pgManagers))
		pgExec(t, ctx, writer, "drop property graph org_graph")
		failed("unknown property graph")
		pgExec(t, ctx, writer, pgOrgGraph)
		require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, conn, pgManagers))

		// Both catalog entries stay valid when USE changes which graph is meant.
		const other = "pgq_query_other"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+other)
		pgExec(t, ctx, writer, "create database "+other, "use "+other, pgEmployeeTable,
			"insert into employee values (1, 'Dana', null), (2, 'Kim', 1)", pgOrgGraph)
		pgExec(t, ctx, conn, "use "+other)
		require.Equal(t, []string{"Kim|Dana"}, pgRows(t, ctx, conn, pgManagers))
		pgExec(t, ctx, conn, "use "+database)
		require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, conn, pgManagers))

		// The same name over other tables.
		pgExec(t, ctx, conn, "drop property graph org_graph", strings.ReplaceAll(pgOrgGraph, "employee", "mentor"))
		require.Equal(t, []string{"Kim|Dana"}, execute())
		require.Equal(t, []string{"Kim|Dana"}, pgRows(t, ctx, conn, pgManagers))
		pgExec(t, ctx, conn, "drop property graph org_graph")
		failed("unknown property graph")
		pgExec(t, ctx, conn, pgOrgGraph)
		require.Equal(t, []string{"Alice|Robin"}, execute())

		// An invalid graph cannot be queried, and can again once its tables fit.
		pgExec(t, ctx, conn, "alter table employee rename column name to full_name")
		failed("property graph " + database + ".org_graph is invalid")
		pgExec(t, ctx, conn, "alter table employee rename column full_name to name")
		require.Equal(t, []string{"Alice|Robin"}, execute())
		pgExec(t, ctx, conn, "alter table employee rename to staff")
		failed("is invalid")
		pgExec(t, ctx, conn, "alter table staff rename to employee", "insert into employee values (3, 'Pat', 2)")
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, execute())

		// A graph is read through GRAPH_TABLE only, and a temporary table of
		// its name does not stand in for it.
		_, err = conn.ExecContext(ctx, "select * from org_graph")
		require.ErrorContains(t, err, "is a property graph")
		_, err = conn.ExecContext(ctx, strings.Replace(pgManagers, "org_graph", "employee", 1))
		require.ErrorContains(t, err, "unknown property graph")
		pgExec(t, ctx, conn, "create temporary table org_graph (id int)")
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, pgRows(t, ctx, conn, pgManagers))
		pgExec(t, ctx, conn, "drop table org_graph")
		// Nor does a temporary table of a base table's name: the graph was
		// declared over the persistent table, and the query reads that one.
		pgExec(t, ctx, conn, "create temporary table employee (id bigint primary key, name varchar(32), manager_id bigint)",
			"insert into employee values (7, 'Temp', null), (8, 'Shadow', 7)")
		require.Equal(t, []string{"Shadow|Temp"}, pgRows(t, ctx, conn, "select e.name, m.name from employee e join employee m on m.id = e.manager_id"))
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, pgRows(t, ctx, conn, pgManagers))
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, execute())
		// A view created in that session reads the persistent table too, and
		// records it, so it is the same view once the temporary table is gone.
		pgExec(t, ctx, conn, "create view managers_shadowed as "+pgManagers)
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, pgRows(t, ctx, conn, "select * from managers_shadowed"))
		pgExec(t, ctx, conn, "drop table employee")
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, pgRows(t, ctx, conn, "select * from managers_shadowed"))
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, execute())
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
	})
}

// The index diagnostics depend on a table outside the graph declaration.
func TestGraphTableIndexStatsInvalidation(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database = "pgq_index_stats"
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		reader := pgOpen(t, ctx, dsn)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		pgExec(t, ctx, reader, "create database "+database, "use "+database,
			pgEmployeeTable, "insert into employee values (1, 'Robin', null)", pgOrgGraph,
			"create table stats_source (id int primary key, a int, b int, index idx(a))",
			"insert into stats_source values (1, 10, 20)")
		const query = `select g.name, s.index_type
			from graph_table(org_graph match (p is person) columns (p.name as name)) g
			cross join mo_index_stats('` + database + `', 'stats_source', 'idx') s`
		// Exercise the initial bind and reuse on the same connection.
		for range 2 {
			require.Equal(t, []string{"Robin|secondary"}, pgRows(t, ctx, reader, query))
		}

		// Keep the reader's plan warm. The writer binds this query for the
		// first time after replacing the index under the same name.
		writer := pgOpen(t, ctx, dsn+database)
		pgExec(t, ctx, writer, "drop index idx on stats_source", "create unique index idx on stats_source(b)")
		fresh := pgRows(t, ctx, writer, query)
		require.Equal(t, []string{"Robin|unique"}, fresh)
		for range 2 {
			require.Equal(t, fresh, pgRows(t, ctx, reader, query))
		}
	})
}

// A view over GRAPH_TABLE is bound again whenever it is read, like any view,
// so it follows its graph: dropped, recreated over another table with other
// column types, made INVALID and fitting again. The view's stored definition
// names the graph and the base tables the graph reads as its dependencies,
// also when temporary tables of the session have their names.
func TestGraphTableViewFollowsTheGraph(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database = "pgq_query_view_follow"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		pgExec(t, ctx, conn, "create database "+database, "use "+database, pgEmployeeTable,
			"create table mentor (id bigint primary key, name varchar(64), manager_id bigint)",
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)",
			"insert into mentor values (1, 'Dana', null), (2, 'Kim', 1)",
			pgOrgGraph, "create view managers as "+pgManagers)
		reads := func(view string, rows ...string) {
			t.Helper()
			require.Equal(t, rows, pgRows(t, ctx, conn, "select * from "+view))
			require.Equal(t, rows, pgRows(t, ctx, conn, "select * from "+database+"."+view))
		}
		columns := func(typ string) {
			t.Helper()
			require.Equal(t, []string{"name|" + typ, "manager_name|" + typ}, pgRows(t, ctx, conn,
				"select column_name, column_type from information_schema.columns where table_schema = '"+database+
					"' and table_name = 'managers' order by ordinal_position"))
		}
		fails := func(want string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, "select * from managers")
			require.ErrorContains(t, err, want)
		}
		dependencies := func(view string) []string {
			t.Helper()
			stored := pgRows(t, ctx, conn, "select viewdef from mo_catalog.mo_tables where reldatabase = '"+database+"' and relname = '"+view+"'")
			require.Len(t, stored, 1, view)
			var definition struct {
				Dependencies []struct {
					Database string `json:"database_name"`
					Relation string `json:"relation_name"`
					Kind     string `json:"relation_kind"`
				} `json:"dependencies"`
			}
			require.NoError(t, json.Unmarshal([]byte(stored[0]), &definition), stored[0])
			out := make([]string, 0, len(definition.Dependencies))
			for _, dependency := range definition.Dependencies {
				require.Equal(t, database, dependency.Database, dependency.Relation)
				out = append(out, dependency.Relation+"|"+dependency.Kind)
			}
			return out
		}

		require.ElementsMatch(t, []string{"org_graph|g", "employee|r"}, dependencies("managers"))
		reads("managers", "Alice|Robin")
		columns("varchar(32)")

		pgExec(t, ctx, conn, "drop property graph org_graph")
		fails("unknown property graph " + database + ".org_graph")
		// The same name over a table with wider names.
		pgExec(t, ctx, conn, strings.ReplaceAll(pgOrgGraph, "employee", "mentor"))
		reads("managers", "Kim|Dana")
		columns("varchar(64)")

		pgExec(t, ctx, conn, "alter table mentor rename column name to full_name")
		fails("property graph " + database + ".org_graph is invalid")
		pgExec(t, ctx, conn, "alter table mentor rename column full_name to name")
		reads("managers", "Kim|Dana")

		// Temporary tables named like the graph and its table do not stand in
		// for them: not in the view's rows, not in its dependencies, and not in
		// the plan, where the edge still shares its source vertex's scan.
		operators := planOperators(pgRows(t, ctx, conn, "explain "+pgManagers))
		require.Equal(t, 2, operators["Table Scan"])
		pgExec(t, ctx, conn, "create temporary table org_graph (id int)",
			"create temporary table mentor (id bigint primary key, name varchar(64), manager_id bigint)",
			"insert into mentor values (7, 'Temp', null), (8, 'Shadow', 7)",
			"create view managers_shadowed as "+pgManagers)
		reads("managers_shadowed", "Kim|Dana")
		require.Equal(t, operators, planOperators(pgRows(t, ctx, conn, "explain "+pgManagers)))
		pgExec(t, ctx, conn, "drop table org_graph", "drop table mentor")
		require.ElementsMatch(t, []string{"org_graph|g", "mentor|r"}, dependencies("managers_shadowed"))
		reads("managers_shadowed", "Kim|Dana")
	})
}

// A view can query a graph, with or without an alias on GRAPH_TABLE. Clone
// and restore recreate graphs before views, so such a view comes with them.
func TestGraphTableViewsCloneAndRestore(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		const source, clone = "pgq_query_views", "pgq_query_views_clone"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop snapshot if exists pgq_query_views_snap",
			"drop database if exists "+clone, "drop database if exists "+source)
		pgExec(t, ctx, conn, "create database "+source, "use "+source, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph,
			"create view managers as "+pgManagers,
			"create view managers_aliased as select g.name, g.manager_name from "+strings.TrimPrefix(pgManagers, "select * from ")+" as g",
			"create view two_graphs as select a.name as first_name, b.name as second_name from "+
				strings.TrimPrefix(pgManagers, "select * from ")+" a join "+strings.TrimPrefix(pgManagers, "select * from ")+" b on a.name = b.name")
		views := func(database string) {
			t.Helper()
			require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, conn, "select * from "+database+".managers"), database)
			require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, conn, "select * from "+database+".managers_aliased"), database)
			require.Equal(t, []string{"Alice|Alice"}, pgRows(t, ctx, conn, "select * from "+database+".two_graphs"), database)
		}
		views(source)

		pgExec(t, ctx, conn, "create database "+clone+" clone "+source)
		views(clone)
		// The clone's view reads the clone's graph and tables.
		pgExec(t, ctx, conn, "insert into "+clone+".employee values (3, 'Pat', 2)")
		require.ElementsMatch(t, []string{"Alice|Robin", "Pat|Alice"}, pgRows(t, ctx, conn, "select * from "+clone+".managers"))
		views(source)

		pgExec(t, ctx, conn, "create snapshot pgq_query_views_snap for database "+source,
			"drop view managers", "drop property graph org_graph", "delete from employee",
			"restore database "+source+" {snapshot='pgq_query_views_snap'}")
		views(source)
		require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, conn, pgManagers))
	})
}

// A view that runs as its definer reads a graph with the definer's
// privileges, as it reads a table: SELECT on the view is enough, while a
// direct query needs the reader's own grants.
func TestGraphTableViewRunsAsDefiner(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database, role, user, password = "pgq_query_definer", "pgq_definer_role", "pgq_definer_user", "PgqDefiner01"
		port := cn.GetServiceConfig().CN.Frontend.Port
		admin := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop user if exists "+user, "drop role if exists "+role, "drop database if exists "+database)
		pgExec(t, ctx, admin, "create database "+database, "use "+database, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph,
			"create sql security definer view managers as "+pgManagers,
			"create sql security definer view no_managers as "+pgManagers+" where 1 = 0",
			"create sql security invoker view managers_invoker as "+pgManagers,
			"create role "+role, "create user "+user+" identified by '"+password+"' default role "+role,
			"grant connect on account * to "+role,
			"grant select on table "+database+".managers to "+role,
			"grant select on table "+database+".no_managers to "+role,
			"grant select on table "+database+".managers_invoker to "+role)
		reader := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/%s", user, role, password, port, database))
		require.Equal(t, []string{"Alice|Robin"}, pgRows(t, ctx, reader, "select * from managers"))
		// Also when the optimizer leaves no scan of the view's tables.
		require.Empty(t, pgRows(t, ctx, reader, "select * from no_managers"))
		// A direct query needs the reader's own grants.
		_, err = reader.ExecContext(ctx, pgManagers)
		require.ErrorContains(t, err, "privilege")
		// A view over a graph is authorized as the same view over a table
		// is, for either kind of view security.
		pgExec(t, ctx, admin, "create sql security definer view staff as select name from employee",
			"create sql security invoker view staff_invoker as select name from employee",
			"grant select on table "+database+".staff to "+role, "grant select on table "+database+".staff_invoker to "+role)
		for graphView, tableView := range map[string]string{"managers": "staff", "managers_invoker": "staff_invoker"} {
			_, graphErr := reader.ExecContext(ctx, "select * from "+graphView)
			_, tableErr := reader.ExecContext(ctx, "select * from "+tableView)
			require.Equal(t, tableErr == nil, graphErr == nil, "%s: %v, %s: %v", graphView, graphErr, tableView, tableErr)
		}
	})
}

// A GRAPH_TABLE without an alias goes by graph_table, the next one in the same
// FROM clause by graph_table_2, whichever side of a join each is on. A stored
// view binds them the same way, and so does a subquery that names one.
func TestGraphTableImplicitNames(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database = "pgq_query_names"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		pgExec(t, ctx, conn, "create database "+database, "use "+database, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph)
		const people = "graph_table(org_graph match (%s is person) columns (%s.name as %s))"
		first, second := fmt.Sprintf(people, "a", "a", "x"), fmt.Sprintf(people, "b", "b", "y")
		pairs := []string{"Alice|Alice", "Alice|Robin", "Robin|Alice", "Robin|Robin"}

		require.ElementsMatch(t, pairs, pgRows(t, ctx, conn, "select * from "+first+" cross join "+second))
		require.ElementsMatch(t, pairs, pgRows(t, ctx, conn, "select graph_table.x, graph_table_2.y from "+first+" cross join "+second))
		require.ElementsMatch(t, pairs, pgRows(t, ctx, conn, "select graph_table.x, graph_table_2.y from "+first+", "+second))
		// A name another item of the clause goes by is skipped.
		require.ElementsMatch(t, pairs, pgRows(t, ctx, conn, "select graph_table.name, graph_table_2.x from employee graph_table cross join "+first))
		_, err = conn.ExecContext(ctx, "select graph_table_2.x from "+first)
		require.Error(t, err)

		pgExec(t, ctx, conn, "create view pairs as select * from "+first+" cross join "+second,
			"create view pairs_named as select graph_table_2.y as second_name, graph_table.x as first_name from "+first+" cross join "+second)
		require.ElementsMatch(t, pairs, pgRows(t, ctx, conn, "select * from pairs"))
		require.ElementsMatch(t, pairs, pgRows(t, ctx, conn, "select first_name, second_name from pairs_named"))
		// Read beside another GRAPH_TABLE, the view's names are still its own.
		require.Len(t, pgRows(t, ctx, conn, "select * from "+first+" cross join pairs"), 8)

		// An outer variable named graph_table is hidden by an inner
		// GRAPH_TABLE without an alias, as by any table of that name.
		require.ElementsMatch(t, []string{"Alice", "Robin"}, pgRows(t, ctx, conn,
			"select * from graph_table(org_graph match (graph_table is person) where exists (select 1 from "+
				fmt.Sprintf(people, "b", "b", "inner_name")+" where graph_table.inner_name = 'Alice') columns (graph_table.name as name))"))
		require.Empty(t, pgRows(t, ctx, conn,
			"select * from graph_table(org_graph match (graph_table is person) where exists (select 1 from "+
				fmt.Sprintf(people, "b", "b", "inner_name")+" where graph_table.inner_name = 'Nobody') columns (graph_table.name as name))"))
	})
}
