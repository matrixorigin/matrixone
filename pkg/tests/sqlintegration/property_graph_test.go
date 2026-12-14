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
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// A property graph is a relation with relkind 'g' whose rel_createsql is its
// quoted declaration. These tests cover its catalog row, the statements that
// must refuse it, its privileges, and how clone, dump and restore carry it.

const (
	pgEmployeeTable = "create table employee (id bigint primary key, name varchar(32), manager_id bigint)"
	pgOrgGraph      = `create property graph org_graph
		vertex tables (employee as people key (id) label person properties (name))
		edge tables (employee as reports key (id)
			source key (id) references people (id)
			destination key (manager_id) references people (id)
			label reports_to no properties)`
	pgOrgGraphStored = "create property graph `org_graph` vertex tables (`employee` as `people` key (`id`) label `person` properties (`name`))" +
		" edge tables (`employee` as `reports` key (`id`) source key (`id`) references `people` (`id`)" +
		" destination key (`manager_id`) references `people` (`id`) label `reports_to` no properties)"
)

type pgQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func pgExec(t *testing.T, ctx context.Context, q pgQuerier, statements ...string) {
	t.Helper()
	for _, s := range statements {
		_, err := q.ExecContext(ctx, s)
		require.NoError(t, err, s)
	}
}

// pgRows returns every row with its columns joined by '|'.
func pgRows(t *testing.T, ctx context.Context, q pgQuerier, query string) []string {
	t.Helper()
	rows, err := q.QueryContext(ctx, query)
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
			fields[i] = v.String
		}
		out = append(out, strings.Join(fields, "|"))
	}
	require.NoError(t, rows.Err(), query)
	return out
}

func pgOpen(t *testing.T, ctx context.Context, dsn string) *sql.Conn {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func pgGraphs(database string) string {
	return "select relname, rel_createsql from mo_catalog.mo_tables where reldatabase = '" + database + "' and relkind = 'g' order by relname"
}

func pgGraphGrants(role string) string {
	return "select t.reldatabase, t.relname, p.privilege_name, p.with_grant_option from mo_catalog.mo_role_privs p" +
		" join mo_catalog.mo_tables t on coalesce(t.rel_logical_id, t.rel_id) = p.obj_id" +
		" where p.role_name = '" + role + "' and p.obj_type = 'table' and t.relkind = 'g' order by 1, 2"
}

func TestPropertyGraphCatalog(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database, other = "pgq_catalog", "pgq_catalog_other"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database, "drop database if exists "+other)
		pgExec(t, ctx, conn, "create database "+database, "create database "+other, "use "+database, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph)

		// One catalog row, no columns, hidden from the table listings.
		require.Equal(t, []string{"org_graph|" + pgOrgGraphStored}, pgRows(t, ctx, conn, pgGraphs(database)))
		require.Equal(t, []string{"0"}, pgRows(t, ctx, conn, "select count(*) from mo_catalog.mo_columns where att_database = '"+database+"' and att_relname = 'org_graph' and att_is_hidden = 0"))
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, conn, "show property graphs from "+database))
		require.Empty(t, pgRows(t, ctx, conn, "show property graphs from "+other))
		require.Equal(t, []string{"employee"}, pgRows(t, ctx, conn, "show tables"))
		require.Equal(t, []string{"employee"}, pgRows(t, ctx, conn, "select table_name from information_schema.tables where table_schema = '"+database+"'"))
		for _, show := range []string{"show create property graph org_graph", "show create property graph " + database + ".org_graph", "show create table org_graph"} {
			require.Equal(t, []string{"org_graph|" + pgOrgGraphStored}, pgRows(t, ctx, conn, show), show)
		}

		// A graph shares the namespace of tables and views.
		for statement, want := range map[string]string{
			pgOrgGraph:                          "already exists",
			"create table org_graph (a int)":    "already exists",
			"create view org_graph as select 1": "already exists",
			"create property graph employee vertex tables (employee as e key (id) label person no properties)": "already exists",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.ErrorContains(t, err, want, statement)
		}
		pgExec(t, ctx, conn, strings.Replace(pgOrgGraph, "graph org_graph", "graph if not exists org_graph", 1))

		// The declaration is checked against the base tables when it is created.
		for statement, want := range map[string]string{
			"create property graph g vertex tables (nosuch as v key (id) label person no properties)":                                                                                                                                               "no such table",
			"create property graph g vertex tables (employee as v key (name) label person no properties)":                                                                                                                                           "primary key",
			"create property graph g vertex tables (employee as v key (id) label person properties (nosuch))":                                                                                                                                       "unknown graph property column",
			"create property graph g vertex tables (employee as v key (id) label person no properties, employee as v key (id) label person no properties)":                                                                                          "duplicate graph element alias",
			"create property graph g vertex tables (employee as v key (id) label person no properties) edge tables (employee as e key (id) source key (id) references w (id) destination key (manager_id) references v (id) label l no properties)": "unknown vertex element",
			"create property graph " + other + ".g vertex tables (employee as v key (id) label person no properties)":                                                                                                                               "no such table",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.ErrorContains(t, err, want, statement)
		}
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, conn, "show property graphs"))

		// Statements for tables and views refuse a graph and leave it in place.
		for _, statement := range []string{
			"select * from org_graph", "insert into org_graph values (1)", "update org_graph set a = 1", "delete from org_graph",
			"truncate table org_graph", "alter table org_graph add column a int", "create index i on org_graph (a)",
			"drop table org_graph",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.ErrorContains(t, err, "is a property graph", statement)
		}
		for _, statement := range []string{"drop view org_graph", "create table copy clone org_graph"} {
			_, err = conn.ExecContext(ctx, statement)
			require.Error(t, err, statement)
		}
		require.Equal(t, []string{"employee"}, pgRows(t, ctx, conn, "show tables"))
		pgExec(t, ctx, conn, "drop table if exists org_graph", "drop view if exists org_graph")
		_, err = conn.ExecContext(ctx, "drop property graph employee")
		require.ErrorContains(t, err, "unknown property graph")
		pgExec(t, ctx, conn, "drop property graph if exists employee")
		require.Equal(t, []string{"org_graph|" + pgOrgGraphStored}, pgRows(t, ctx, conn, pgGraphs(database)))
		require.Equal(t, []string{"2"}, pgRows(t, ctx, conn, "select count(*) from employee"))

		// A graph in another database is addressed by a qualified name.
		pgExec(t, ctx, conn, "create table "+other+".employee (id bigint primary key, name varchar(32), manager_id bigint)",
			strings.Replace(pgOrgGraph, "graph org_graph", "graph "+other+".org_graph", 1))
		require.Equal(t, []string{"org_graph|" + pgOrgGraphStored}, pgRows(t, ctx, conn, pgGraphs(other)))
		pgExec(t, ctx, conn, "drop property graph "+other+".org_graph")
		require.Empty(t, pgRows(t, ctx, conn, pgGraphs(other)))

		// Like a view, a graph does not pin its base tables, and a rolled-back
		// creation leaves nothing behind.
		pgExec(t, ctx, conn, "begin", "create property graph rolled vertex tables (employee as v key (id) label person no properties)", "rollback")
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
		pgExec(t, ctx, conn, "create property graph second vertex tables (employee as v key (id) label person no properties)")
		states := func() []string { return pgRows(t, ctx, conn, "show property graphs") }
		require.Equal(t, []string{"org_graph|VALID", "second|VALID"}, states())
		// The state is what the declaration gives against the tables as they
		// are: a change the graph does not use keeps it valid, one it uses
		// makes it invalid, and undoing that makes it valid again.
		pgExec(t, ctx, conn, "alter table employee add column note varchar(8)")
		require.Equal(t, []string{"org_graph|VALID", "second|VALID"}, states())
		pgExec(t, ctx, conn, "alter table employee rename column name to full_name")
		require.Equal(t, []string{"org_graph|INVALID", "second|VALID"}, states())
		pgExec(t, ctx, conn, "alter table employee rename column full_name to name")
		require.Equal(t, []string{"org_graph|VALID", "second|VALID"}, states())
		pgExec(t, ctx, conn, "alter table employee modify column manager_id varchar(20)")
		require.Equal(t, []string{"org_graph|INVALID", "second|VALID"}, states())
		pgExec(t, ctx, conn, "drop table employee")
		require.Equal(t, []string{"org_graph|INVALID", "second|INVALID"}, states())
		require.Len(t, pgRows(t, ctx, conn, "show create property graph org_graph"), 1)
		pgExec(t, ctx, conn, pgEmployeeTable)
		require.Equal(t, []string{"org_graph|VALID", "second|VALID"}, states())
		pgExec(t, ctx, conn, "drop table employee", "drop property graph second")
		pgExec(t, ctx, conn, "drop property graph org_graph")
		require.Empty(t, pgRows(t, ctx, conn, pgGraphs(database)))
		_, err = conn.ExecContext(ctx, "drop property graph org_graph")
		require.ErrorContains(t, err, "unknown property graph")

		// IF NOT EXISTS leaves an existing graph alone even when its tables are gone.
		pgExec(t, ctx, conn, pgEmployeeTable, pgOrgGraph, "drop table employee",
			strings.Replace(pgOrgGraph, "graph org_graph", "graph if not exists org_graph", 1))
		require.Equal(t, []string{"org_graph|INVALID"}, pgRows(t, ctx, conn, "show property graphs"))
		_, err = conn.ExecContext(ctx, strings.Replace(pgOrgGraph, "graph org_graph", "graph if not exists another", 1))
		require.ErrorContains(t, err, "no such table")
		pgExec(t, ctx, conn, "drop property graph org_graph")

		// A temporary table of the session never stands in for a graph or for a
		// base table: both are persistent, as is everything the graph DDL reads.
		pgExec(t, ctx, conn, pgEmployeeTable, "create temporary table shadow (id int primary key)")
		const overNothing = "create property graph if not exists %s vertex tables (nosuch as v key (id) label l no properties)"
		for _, name := range []string{"shadow", "neighbour"} {
			_, err = conn.ExecContext(ctx, fmt.Sprintf(overNothing, name))
			require.ErrorContains(t, err, "no such table", name)
		}
		require.Empty(t, pgRows(t, ctx, conn, "show property graphs"))
		pgExec(t, ctx, conn, "create property graph if not exists shadow vertex tables (employee as v key (id) label l no properties)")
		require.Equal(t, []string{"shadow|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
		require.Len(t, pgRows(t, ctx, conn, "show create property graph shadow"), 1)
		// A temporary table named like the base table changes nothing either.
		pgExec(t, ctx, conn, "create temporary table employee (other int)")
		require.Equal(t, []string{"shadow|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
		pgExec(t, ctx, conn, "create property graph beside vertex tables (employee as v key (id) label l no properties)")
		require.Equal(t, []string{"beside|VALID", "shadow|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
		pgExec(t, ctx, conn, "drop property graph shadow", "drop property graph beside")
		require.Empty(t, pgRows(t, ctx, conn, pgGraphs(database)))
		pgExec(t, ctx, conn, "drop table shadow", "drop table employee", "drop table employee")

		// Dropping a database drops its graphs.
		pgExec(t, ctx, conn, pgEmployeeTable, pgOrgGraph, "use "+other, "drop database "+database)
		require.Equal(t, []string{"0"}, pgRows(t, ctx, conn, "select count(*) from mo_catalog.mo_tables where reldatabase = '"+database+"'"))
	})
}

// Graph privileges are table privileges on the graph's relation, as for a
// view: GRANT ... ON PROPERTY GRAPH writes the row GRANT ... ON TABLE writes,
// and the graph is created and dropped under the view privileges of its
// database.
func TestPropertyGraphPrivileges(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database, role, user, password = "pgq_privs", "pgq_privs_role", "pgq_privs_user", "PgqPrivs01"
		port := cn.GetServiceConfig().CN.Frontend.Port
		admin := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop user if exists "+user, "drop role if exists "+role, "drop database if exists "+database)
		pgExec(t, ctx, admin, "create database "+database, "use "+database, pgEmployeeTable, pgOrgGraph,
			"create role "+role, "create user "+user+" identified by '"+password+"' default role "+role,
			"grant connect on account * to "+role)

		for statement, want := range map[string]string{
			"grant select on property graph " + database + ".employee to " + role: "unknown property graph",
			"grant select on property graph nosuch to " + role:                    "unknown property graph",
			"grant insert on property graph org_graph to " + role:                 "only SELECT",
			"grant select on property graph " + database + ".* to " + role:        "expected a named property graph",
		} {
			_, err := admin.ExecContext(ctx, statement)
			require.ErrorContains(t, err, want, statement)
		}
		require.Empty(t, pgRows(t, ctx, admin, pgGraphGrants(role)))

		pgExec(t, ctx, admin, "grant select on property graph org_graph to "+role+" with grant option")
		require.Equal(t, []string{database + "|org_graph|select|1"}, pgRows(t, ctx, admin, pgGraphGrants(role)))
		// SHOW GRANTS lists it as the table grant it is, and that grant replays.
		var shown []string
		for _, grant := range pgRows(t, ctx, admin, "show grants for role "+role) {
			if strings.Contains(grant, "org_graph") {
				shown = append(shown, grant)
			}
		}
		require.Equal(t, []string{"GRANT select ON table `" + database + "`.`org_graph` `" + role + "`"}, shown)
		pgExec(t, ctx, admin, "revoke select on property graph "+database+".org_graph from "+role)
		require.Empty(t, pgRows(t, ctx, admin, pgGraphGrants(role)))
		pgExec(t, ctx, admin, "grant select on table "+database+".org_graph to "+role+" with grant option")
		require.Equal(t, []string{database + "|org_graph|select|1"}, pgRows(t, ctx, admin, pgGraphGrants(role)))

		// Dropping the graph drops its grants; a new graph of that name has none.
		pgExec(t, ctx, admin, "drop property graph org_graph", pgOrgGraph)
		require.Empty(t, pgRows(t, ctx, admin, pgGraphGrants(role)))
		require.Equal(t, []string{"0"}, pgRows(t, ctx, admin, "select count(*) from mo_catalog.mo_role_privs where role_name = '"+role+"' and obj_type = 'table'"))

		// Creating and dropping need the view privileges of the database.
		reader := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/%s", user, role, password, port, database))
		const mine = "create property graph mine vertex tables (employee as v key (id) label person no properties)"
		for _, statement := range []string{mine, "drop property graph org_graph", "show create property graph org_graph", "show property graphs"} {
			_, err := reader.ExecContext(ctx, statement)
			require.ErrorContains(t, err, "privilege", statement)
		}
		pgExec(t, ctx, admin, "grant create view, drop view, show tables on database "+database+" to "+role)
		pgExec(t, ctx, reader, mine)
		require.Equal(t, []string{"mine|VALID", "org_graph|VALID"}, pgRows(t, ctx, reader, "show property graphs"))
		require.Len(t, pgRows(t, ctx, reader, "show create property graph mine"), 1)
		// The privilege is checked on the database the statement names, not
		// on the session's current one.
		elsewhere := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/", user, role, password, port))
		require.Equal(t, []string{"mine|VALID", "org_graph|VALID"}, pgRows(t, ctx, elsewhere, "show property graphs from "+database))
		require.Len(t, pgRows(t, ctx, elsewhere, "show create property graph "+database+".mine"), 1)
		pgExec(t, ctx, reader, "drop property graph mine")
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, admin, "show property graphs"))
	})
}

// A database clone carries graphs over the cloned tables. Grants are not
// copied, as for the tables and views of a cloned database.
func TestPropertyGraphDatabaseClone(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const source, clone, role = "pgq_clone_src", "pgq_clone_dst", "pgq_clone_role"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop role if exists "+role, "drop database if exists "+clone, "drop database if exists "+source)
		pgExec(t, ctx, conn, "create database "+source, "use "+source, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph,
			"create view staff as select name from employee",
			"create role "+role, "grant select on property graph org_graph to "+role,
			"create database "+clone+" clone "+source)

		want := []string{"org_graph|" + pgOrgGraphStored}
		require.Equal(t, want, pgRows(t, ctx, conn, pgGraphs(clone)))
		require.Equal(t, want, pgRows(t, ctx, conn, pgGraphs(source)))
		require.Equal(t, []string{"employee", "staff"}, pgRows(t, ctx, conn, "show tables from "+clone))
		require.Equal(t, []string{"2"}, pgRows(t, ctx, conn, "select count(*) from "+clone+".employee"))
		require.Equal(t, []string{"2"}, pgRows(t, ctx, conn, "select count(distinct rel_id) from mo_catalog.mo_tables where relkind = 'g' and reldatabase in ('"+source+"', '"+clone+"')"))
		require.Equal(t, []string{source + "|org_graph|select|0"}, pgRows(t, ctx, conn, pgGraphGrants(role)))

		// A graph that is INVALID in the source is cloned as it is.
		pgExec(t, ctx, conn, "create table gone (id int primary key)",
			"create property graph orphan vertex tables (gone as v key (id) label l no properties)", "drop table gone",
			"drop database "+clone, "create database "+clone+" clone "+source)
		require.Equal(t, []string{"org_graph|VALID", "orphan|INVALID"}, pgRows(t, ctx, conn, "show property graphs from "+clone))
		require.Equal(t, pgRows(t, ctx, conn, pgGraphs(source)), pgRows(t, ctx, conn, pgGraphs(clone)))
		pgExec(t, ctx, conn, "create table "+clone+".gone (id int primary key)")
		require.Equal(t, []string{"org_graph|VALID", "orphan|VALID"}, pgRows(t, ctx, conn, "show property graphs from "+clone))
		pgExec(t, ctx, conn, "drop property graph orphan", "drop property graph "+clone+".orphan")

		// The two graphs are independent.
		pgExec(t, ctx, conn, "drop property graph "+clone+".org_graph")
		require.Equal(t, want, pgRows(t, ctx, conn, pgGraphs(source)))
		pgExec(t, ctx, conn, "drop database "+clone, "create database "+clone+" clone "+source, "drop database "+source)
		require.Equal(t, want, pgRows(t, ctx, conn, pgGraphs(clone)))
	})
}

// A logical dump reads only SQL: SHOW CREATE TABLE, the rows, SHOW PROPERTY
// GRAPHS, SHOW CREATE PROPERTY GRAPH and SHOW GRANTS. Replaying that text in
// a fresh database gives a graph with the same declaration and grants. The
// graph has a composite vertex key and identifiers that need quoting.
func TestPropertyGraphDumpImportRoundTrip(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const source, target, role = "pgq_dump_src", "pgq_dump_dst", "pgq_dump_role"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop role if exists "+role, "drop database if exists "+source, "drop database if exists "+target)
		tables := []string{"member", "dept", "assign"}
		pgExec(t, ctx, conn, "create database "+source, "use "+source,
			"create table member (id int primary key, name varchar(8))",
			"insert into member values (1, 'm1'), (2, 'm2')",
			"create table dept (org int, id int, name varchar(8), primary key (org, id))",
			"insert into dept values (1, 2, 'd12'), (2, 1, 'd21')",
			"create table assign (id int primary key, member_id int, org int, dept_id int, `since year` int)",
			"insert into assign values (1, 1, 1, 2, 2020), (2, 1, 1, 2, 2021), (3, 2, 2, 1, 2022)",
			"create property graph `staff graph` vertex tables ("+
				"member as member key (id) label `select` properties (name), "+
				"dept as dept key (org, id) label dept properties (name)) "+
				"edge tables (assign as `works in` key (id) "+
				"source key (member_id) references member (id) "+
				"destination key (org, dept_id) references dept (org, id) "+
				"label assigned properties (`since year`))",
			"create role "+role,
			"grant select on property graph `staff graph` to "+role)

		dump := make([]string, 0, 2*len(tables)+1)
		for _, table := range tables {
			var name, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
			dump = append(dump, ddl, "insert into "+table+" select * from "+source+"."+table)
		}
		graphs := pgRows(t, ctx, conn, "show property graphs")
		require.Equal(t, []string{"staff graph|VALID"}, graphs)
		var name, declared string
		require.NoError(t, conn.QueryRowContext(ctx, "show create property graph `staff graph`").Scan(&name, &declared))
		require.Equal(t, "staff graph", name)
		require.Contains(t, declared, "label `select`")
		require.Contains(t, declared, "key (`org`, `dept_id`) references `dept` (`org`, `id`)")
		dump = append(dump, declared)
		// SHOW GRANTS names the graph; a dump turns each line into a GRANT.
		var grants []string
		for _, grant := range pgRows(t, ctx, conn, "show grants for role "+role) {
			if strings.Contains(grant, "staff graph") {
				require.Equal(t, "GRANT select ON table `"+source+"`.`staff graph` `"+role+"`", grant)
				grants = append(grants, "grant select on property graph `"+target+"`.`staff graph` to "+role)
			}
		}
		require.Len(t, grants, 1)

		pgExec(t, ctx, conn, "create database "+target, "use "+target)
		pgExec(t, ctx, conn, dump...)
		pgExec(t, ctx, conn, grants...)
		require.Equal(t, graphs, pgRows(t, ctx, conn, "show property graphs"))
		var imported string
		require.NoError(t, conn.QueryRowContext(ctx, "show create property graph `staff graph`").Scan(&name, &imported))
		require.Equal(t, declared, imported)
		require.ElementsMatch(t, []string{source + "|staff graph|select|0", target + "|staff graph|select|0"}, pgRows(t, ctx, conn, pgGraphGrants(role)))
		require.Equal(t, []string{"3"}, pgRows(t, ctx, conn, "select count(*) from assign"))
	})
}

// Snapshot, PITR and account restores recreate tables with new IDs. Graphs
// are replayed over them, and their grants follow the graph by name as the
// grants of tables do. A restore into another account carries the graphs.
func TestPropertyGraphRestore(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		const (
			database = "pgq_recover"
			source   = "pgq_recover_src"
			target   = "pgq_recover_dst"
			role     = "pgq_recover_role"
		)
		port := cn.GetServiceConfig().CN.Frontend.Port
		sys := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop snapshot if exists pgq_recover_account", "drop snapshot if exists pgq_recover_invalid_account", "drop account if exists "+source, "drop account if exists "+target)
		pgExec(t, ctx, sys, "create account "+source+" admin_name 'root' identified by '111'",
			"create account "+target+" admin_name 'root' identified by '111'")
		open := func(account string) *sql.Conn {
			return pgOpen(t, ctx, fmt.Sprintf("%s#root#accountadmin:111@tcp(127.0.0.1:%d)/", account, port))
		}
		tenant := open(source)
		pgExec(t, ctx, tenant, "create database "+database, "use "+database, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph,
			"create view staff as select name from employee",
			"create role "+role, "grant select on property graph org_graph to "+role,
			"create snapshot pgq_recover_db for database "+database,
			"create pitr pgq_recover_pitr for database "+database+" range 1 'h'")
		pgExec(t, ctx, sys, "create snapshot pgq_recover_account for account "+source)
		// PITR timestamps have a precision of one second.
		var previous, at string
		const clock = "select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s')"
		require.NoError(t, tenant.QueryRowContext(ctx, clock).Scan(&previous))
		require.Eventually(t, func() bool {
			err := tenant.QueryRowContext(ctx, clock).Scan(&at)
			return err == nil && at != previous
		}, 5*time.Second, 20*time.Millisecond)

		granted := []string{database + "|org_graph|select|0"}
		check := func(conn *sql.Conn, phase string, grants []string) {
			t.Helper()
			require.Equal(t, []string{"org_graph|" + pgOrgGraphStored}, pgRows(t, ctx, conn, pgGraphs(database)), phase)
			require.Equal(t, grants, pgRows(t, ctx, conn, pgGraphGrants(role)), phase)
			require.Equal(t, []string{"2"}, pgRows(t, ctx, conn, "select count(*) from "+database+".employee"), phase)
			require.Equal(t, []string{"2"}, pgRows(t, ctx, conn, "select count(*) from "+database+".staff"), phase)
		}
		check(tenant, "before", granted)

		// A database restore replaces the graph, and its grants follow it to
		// the new relation as the grants of a restored table do.
		pgExec(t, ctx, tenant, "delete from "+database+".employee")
		pgExec(t, ctx, tenant, "restore database "+database+" {snapshot='pgq_recover_db'}")
		check(tenant, "database snapshot", granted)
		pgExec(t, ctx, tenant, "delete from "+database+".employee")
		pgExec(t, ctx, tenant, "restore database "+database+" from pitr pgq_recover_pitr '"+at+"'")
		check(tenant, "database PITR", granted)

		// A dropped graph comes back. A database restore leaves the account's
		// grants as they are, so the grants dropped with the graph stay dropped.
		pgExec(t, ctx, tenant, "drop property graph "+database+".org_graph")
		require.Empty(t, pgRows(t, ctx, tenant, pgGraphs(database)))
		pgExec(t, ctx, tenant, "restore database "+database+" {snapshot='pgq_recover_db'}")
		check(tenant, "database snapshot after a drop", []string{})

		// An account restore also restores the grants of that time.
		pgExec(t, ctx, tenant, "drop property graph "+database+".org_graph")
		pgExec(t, ctx, sys, "restore account "+source+" {snapshot='pgq_recover_account'}")
		check(tenant, "account snapshot", granted)

		// A graph that is INVALID in a snapshot or at a PITR time is restored as
		// it is, at every level.
		pgExec(t, ctx, tenant, "create table "+database+".gone (id int primary key)",
			"create property graph "+database+".orphan vertex tables (gone as v key (id) label l no properties)",
			"drop table "+database+".gone",
			"create snapshot pgq_recover_invalid for database "+database)
		pgExec(t, ctx, sys, "create snapshot pgq_recover_invalid_account for account "+source)
		var invalidAt string
		require.NoError(t, tenant.QueryRowContext(ctx, clock).Scan(&previous))
		require.Eventually(t, func() bool {
			err := tenant.QueryRowContext(ctx, clock).Scan(&invalidAt)
			return err == nil && invalidAt != previous
		}, 5*time.Second, 20*time.Millisecond)
		states := []string{"org_graph|VALID", "orphan|INVALID"}
		for _, restore := range []struct {
			conn      *sql.Conn
			statement string
		}{
			{tenant, "restore database " + database + " {snapshot='pgq_recover_invalid'}"},
			{tenant, "restore database " + database + " from pitr pgq_recover_pitr '" + invalidAt + "'"},
			{sys, "restore account " + source + " {snapshot='pgq_recover_invalid_account'}"},
		} {
			pgExec(t, ctx, tenant, "drop property graph if exists "+database+".orphan")
			pgExec(t, ctx, restore.conn, restore.statement)
			require.Equal(t, states, pgRows(t, ctx, tenant, "show property graphs from "+database), restore.statement)
		}
		pgExec(t, ctx, tenant, "drop property graph "+database+".orphan", "drop snapshot pgq_recover_invalid")
		pgExec(t, ctx, sys, "drop snapshot pgq_recover_invalid_account")
		check(tenant, "after restoring an invalid graph", granted)

		pgExec(t, ctx, sys, "restore account "+source+" {snapshot='pgq_recover_account'} to account "+target)
		other := open(target)
		check(other, "another account", granted)
		pgExec(t, ctx, other, "drop property graph "+database+".org_graph")
		check(tenant, "after dropping the copy", granted)
	})
}

// The SQL/PGQ information schema views expand a graph's declaration when
// they are read, and a prepared SHOW PROPERTY GRAPHS does the same on every
// execution.
func TestPropertyGraphInformationSchema(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database, role, user, password = "pgq_views", "pgq_views_role", "pgq_views_user", "PgqViews01"
		port := cn.GetServiceConfig().CN.Frontend.Port
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop user if exists "+user, "drop role if exists "+role, "drop database if exists "+database)
		pgExec(t, ctx, conn, "create database "+database, "use "+database,
			"create table member (id int primary key, name varchar(8), age int)",
			"create table dept (org int, id int, name varchar(8), primary key (org, id))",
			// COLUMNS preserves the base column's case, while the graph stores "since".
			"create table assign (id int primary key, member_id int, org int, dept_id int, Since date)",
			"create property graph staffing vertex tables ("+
				"member as member key (id) label person properties (name, age) label named properties (name), "+
				"dept as dept key (org, id) label named properties (name)) "+
				"edge tables (assign as works_in key (id) "+
				"source key (member_id) references member (id) "+
				"destination key (org, dept_id) references dept (org, id) "+
				"label assigned properties (since))",
			"create role "+role, "create user "+user+" identified by '"+password+"' default role "+role,
			"grant connect on account * to "+role)
		view := func(q pgQuerier, name, columns, order string) []string {
			t.Helper()
			return pgRows(t, ctx, q, "select "+columns+" from information_schema."+name+" where property_graph_schema = '"+database+"' order by "+order)
		}
		const graph = "property_graph_catalog, property_graph_schema, property_graph_name"

		require.Equal(t, []string{"def|" + database + "|staffing|VALID"}, view(conn, "property_graphs", graph+", status", "3"))
		require.Equal(t, []string{
			"dept|VERTEX|def|" + database + "|dept|",
			"member|VERTEX|def|" + database + "|member|",
			"works_in|EDGE|def|" + database + "|assign|",
		}, view(conn, "pg_element_tables", "element_table_alias, element_table_kind, table_catalog, table_schema, table_name, element_table_definition", "1"))
		require.Equal(t, []string{"dept|org|1", "dept|id|2", "member|id|1", "works_in|id|1"},
			view(conn, "pg_element_table_key_columns", "element_table_alias, column_name, ordinal_position", "1, 3"))
		require.Equal(t, []string{
			"works_in|dept|DESTINATION|org|org|1",
			"works_in|dept|DESTINATION|dept_id|id|2",
			"works_in|member|SOURCE|member_id|id|1",
		}, view(conn, "pg_edge_table_components", "edge_table_alias, vertex_table_alias, edge_end, edge_table_column_name, vertex_table_column_name, ordinal_position", "3, 6"))
		require.Equal(t, []string{"dept|named", "member|named", "member|person", "works_in|assigned"},
			view(conn, "pg_element_table_labels", "element_table_alias, label_name", "1, 2"))
		require.Equal(t, []string{"assigned", "named", "person"}, view(conn, "pg_labels", "label_name", "1"))
		require.Equal(t, []string{"dept|name|`name`", "member|age|`age`", "member|name|`name`", "works_in|since|`since`"},
			view(conn, "pg_element_table_properties", "element_table_alias, property_name, property_expression", "1, 2"))
		require.Equal(t, []string{"assigned|since", "named|name", "person|age", "person|name"},
			view(conn, "pg_label_properties", "label_name, property_name", "1, 2"))
		require.Equal(t, []string{"age|int|age", "name|varchar|name", "since|date|since"},
			view(conn, "pg_property_data_types", "property_name, data_type, dtd_identifier", "1"))
		require.Equal(t, []string{"name|8"}, pgRows(t, ctx, conn,
			"select property_name, character_maximum_length from information_schema.pg_property_data_types where property_graph_schema = '"+database+"' and character_maximum_length is not null"))

		// Grants on a graph, and who may see the graph at all.
		reader := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/", user, role, password, port))
		require.Empty(t, view(reader, "property_graphs", graph, "3"))
		require.Empty(t, view(reader, "pg_element_tables", "element_table_alias", "1"))
		require.Empty(t, view(conn, "pg_property_graph_privileges", "grantee", "1"))
		pgExec(t, ctx, conn, "grant select on property graph "+database+".staffing to "+role+" with grant option")
		for _, session := range []pgQuerier{conn, reader} {
			require.Equal(t, []string{"dump|" + role + "|def|" + database + "|staffing|SELECT|YES"},
				view(session, "pg_property_graph_privileges", "grantor, grantee, "+graph+", privilege_type, is_grantable", "2"))
		}
		require.Equal(t, []string{"def|" + database + "|staffing"}, view(reader, "property_graphs", graph, "3"))
		require.Len(t, view(reader, "pg_element_tables", "element_table_alias", "1"), 3)
		// The reader sees the graph but not its base tables, so the types are unknown to it.
		require.Equal(t, []string{"age|", "name|", "since|"}, view(reader, "pg_property_data_types", "property_name, data_type", "1"))

		// The views follow the base tables, and an invalid graph is still described.
		pgExec(t, ctx, conn, "alter table member modify column age bigint")
		require.Equal(t, []string{"age|bigint|age", "name|varchar|name", "since|date|since"},
			view(conn, "pg_property_data_types", "property_name, data_type, dtd_identifier", "1"))
		pgExec(t, ctx, conn, "prepare graphs from 'show property graphs from "+database+"'")
		require.Equal(t, []string{"staffing|VALID"}, pgRows(t, ctx, conn, "execute graphs"))
		pgExec(t, ctx, conn, "drop table assign")
		require.Equal(t, []string{"staffing|INVALID"}, pgRows(t, ctx, conn, "execute graphs"))
		require.Equal(t, []string{"def|" + database + "|staffing|INVALID"}, view(conn, "property_graphs", graph+", status", "3"))
		require.Len(t, view(conn, "pg_element_tables", "element_table_alias", "1"), 3)
		require.Equal(t, []string{"age|bigint", "name|varchar", "since|"}, view(conn, "pg_property_data_types", "property_name, data_type", "1"))
		// A graph created after PREPARE appears, and a dropped one disappears.
		pgExec(t, ctx, conn, "create property graph members vertex tables (member as m key (id) label person no properties)")
		require.Equal(t, []string{"members|VALID", "staffing|INVALID"}, pgRows(t, ctx, conn, "execute graphs"))
		pgExec(t, ctx, conn, "drop property graph staffing")
		require.Equal(t, []string{"members|VALID"}, pgRows(t, ctx, conn, "execute graphs"))
		require.Equal(t, []string{"def|" + database + "|members|VALID"}, view(conn, "property_graphs", graph+", status", "3"))
		require.Empty(t, view(conn, "pg_property_graph_privileges", "grantee", "1"))

		// The function behind the views binds any declaration it is given, so
		// it is private to them and to SHOW PROPERTY GRAPHS.
		for _, session := range []pgQuerier{conn, reader} {
			for _, query := range []string{
				"select * from mo_property_graph_metadata('" + database + "', 'create property graph g vertex tables (member as m key (id) label l no properties)') m",
				"select * from mo_catalog.mo_tables t cross apply mo_property_graph_metadata(t.reldatabase, t.rel_createsql) m where t.relkind = 'g'",
			} {
				_, err := session.ExecContext(ctx, query)
				require.ErrorContains(t, err, "private to information_schema metadata views", query)
			}
		}
		_, err = conn.ExecContext(ctx, "create view "+database+".leak as select * from mo_property_graph_metadata('"+database+"', 'x') m")
		require.ErrorContains(t, err, "private to information_schema metadata views")
	})
}

// A database PITR restore leaves a database alone when another database
// references it by foreign key. Its graphs are then left alone too: a graph
// dropped after the restore point does not come back. Once nothing references
// the database, the same restore recreates it and its graphs.
func TestPropertyGraphPitrSkipsReferencedDatabase(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		const master, child, pitr = "pgq_pitr_master", "pgq_pitr_child", "pgq_pitr_master_pitr"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop pitr if exists "+pitr, "drop database if exists "+child, "drop database if exists "+master)
		pgExec(t, ctx, conn, "create database "+master, "use "+master, pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)", pgOrgGraph,
			"create database "+child,
			"create table "+child+".badge (id bigint primary key, employee_id bigint, foreign key (employee_id) references "+master+".employee (id))",
			"create pitr "+pitr+" for database "+master+" range 1 'h'")
		// PITR timestamps have a precision of one second.
		var previous, at string
		const clock = "select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s')"
		require.NoError(t, conn.QueryRowContext(ctx, clock).Scan(&previous))
		require.Eventually(t, func() bool {
			err := conn.QueryRowContext(ctx, clock).Scan(&at)
			return err == nil && at != previous
		}, 5*time.Second, 20*time.Millisecond)
		restore := "restore database " + master + " from pitr " + pitr + " '" + at + "'"

		pgExec(t, ctx, conn, "drop property graph "+master+".org_graph", "insert into "+master+".employee values (3, 'Pat', 2)", restore)
		require.Equal(t, []string{"3"}, pgRows(t, ctx, conn, "select count(*) from "+master+".employee"), "the database was left alone")
		require.Empty(t, pgRows(t, ctx, conn, pgGraphs(master)), "and so were its graphs")

		pgExec(t, ctx, conn, "drop database "+child, restore)
		require.Equal(t, []string{"2"}, pgRows(t, ctx, conn, "select count(*) from "+master+".employee"))
		require.Equal(t, []string{"org_graph|" + pgOrgGraphStored}, pgRows(t, ctx, conn, pgGraphs(master)))
	})
}

// A prepared CREATE or DROP PROPERTY GRAPH is bound again when it is executed.
// What binding finds, whether the declaration fits its tables and whether a
// persistent graph of the name exists, can be changed by another session
// without changing anything the prepared plan depends on.
func TestPropertyGraphPreparedDDLRebinds(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database = "pgq_prepared_ddl"
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		conn, other := pgOpen(t, ctx, dsn), pgOpen(t, ctx, dsn)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		pgExec(t, ctx, conn, "create database "+database, "use "+database, pgEmployeeTable)
		pgExec(t, ctx, other, "use "+database)

		// The element table is dropped by another session after PREPARE.
		pgExec(t, ctx, conn, "prepare make_graph from '"+strings.Join(strings.Fields(pgOrgGraph), " ")+"'")
		pgExec(t, ctx, other, "drop table employee")
		_, err = conn.ExecContext(ctx, "execute make_graph")
		require.ErrorContains(t, err, "employee")
		require.Empty(t, pgRows(t, ctx, conn, pgGraphs(database)), "an invalid graph was not created")
		pgExec(t, ctx, other, pgEmployeeTable)
		pgExec(t, ctx, conn, "execute make_graph")
		require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, conn, "show property graphs"))
		pgExec(t, ctx, conn, "drop property graph org_graph")

		// DROP is prepared while the session has a temporary table of the
		// graph's name and no graph exists; another session then creates it.
		pgExec(t, ctx, conn, "create temporary table org_graph (id int)",
			"prepare drop_graph from 'drop property graph if exists org_graph'")
		pgExec(t, ctx, other, pgOrgGraph)
		require.Len(t, pgRows(t, ctx, other, pgGraphs(database)), 1)
		pgExec(t, ctx, conn, "execute drop_graph")
		require.Empty(t, pgRows(t, ctx, other, pgGraphs(database)), "the persistent graph was dropped")
		require.Equal(t, []string{"0"}, pgRows(t, ctx, conn, "select count(*) from org_graph"), "the temporary table is still there")
	})
}

// A restore recreates a graph as the user and role that created it, as it does
// a table or a view, whoever runs the restore.
func TestPropertyGraphRestoreKeepsCreatorAndOwner(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		const database, role, user, password = "pgq_owner", "pgq_owner_role", "pgq_owner_user", "PgqOwner01"
		const snapshot, pitr = "pgq_owner_snap", "pgq_owner_pitr"
		port := cn.GetServiceConfig().CN.Frontend.Port
		admin := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop snapshot if exists "+snapshot, "drop pitr if exists "+pitr,
			"drop user if exists "+user, "drop role if exists "+role, "drop database if exists "+database)
		pgExec(t, ctx, admin, "create database "+database, "use "+database, pgEmployeeTable,
			"create role "+role, "create user "+user+" identified by '"+password+"' default role "+role,
			"grant connect on account * to "+role,
			"grant create view, drop view, show tables on database "+database+" to "+role,
			"grant select on table "+database+".employee to "+role)
		creator := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/%s", user, role, password, port, database))
		pgExec(t, ctx, creator, pgOrgGraph)

		const identity = "select cast(creator as char), cast(owner as char) from mo_catalog.mo_tables where reldatabase = '" + database + "' and relname = 'org_graph'"
		created := pgRows(t, ctx, admin, identity)
		require.Len(t, created, 1)
		adminIdentity := pgRows(t, ctx, admin, "select cast(creator as char), cast(owner as char) from mo_catalog.mo_tables where reldatabase = '"+database+"' and relname = 'employee'")
		require.NotEqual(t, adminIdentity, created, "the graph was created by another user and role than the administrator")
		visible := func(phase string) {
			t.Helper()
			require.Equal(t, created, pgRows(t, ctx, admin, identity), phase)
			require.Equal(t, []string{"org_graph|VALID"}, pgRows(t, ctx, creator, "show property graphs from "+database), phase)
		}

		pgExec(t, ctx, admin, "create snapshot "+snapshot+" for database "+database, "create pitr "+pitr+" for database "+database+" range 1 'h'")
		// PITR timestamps have a precision of one second.
		var previous, at string
		const clock = "select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s')"
		require.NoError(t, admin.QueryRowContext(ctx, clock).Scan(&previous))
		require.Eventually(t, func() bool {
			err := admin.QueryRowContext(ctx, clock).Scan(&at)
			return err == nil && at != previous
		}, 5*time.Second, 20*time.Millisecond)

		pgExec(t, ctx, admin, "restore database "+database+" {snapshot='"+snapshot+"'}")
		visible("database snapshot")
		pgExec(t, ctx, admin, "drop property graph "+database+".org_graph", "restore database "+database+" from pitr "+pitr+" '"+at+"'")
		visible("database PITR")
	})
}

// The metadata views read through a snapshot describe each graph against the
// tables of that snapshot: a graph that was valid then is VALID there, also
// after one of its tables is dropped, and a snapshot taken after the drop
// shows it INVALID as the current state does.
func TestPropertyGraphMetadataAtSnapshot(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		const account, database = "pgq_meta_snapshot", "pgq_meta"
		port := cn.GetServiceConfig().CN.Frontend.Port
		sys := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop account if exists "+account)
		pgExec(t, ctx, sys, "create account "+account+" admin_name 'root' identified by '111'")
		conn := pgOpen(t, ctx, fmt.Sprintf("%s#root#accountadmin:111@tcp(127.0.0.1:%d)/", account, port))
		pgExec(t, ctx, conn, "create database "+database, "use "+database, pgEmployeeTable, pgOrgGraph,
			"create snapshot pgq_meta_valid for account")
		status := func(at string) []string {
			t.Helper()
			return pgRows(t, ctx, conn, "select property_graph_name, status from information_schema.property_graphs"+at+
				" where property_graph_schema = '"+database+"'")
		}
		elements := func(at string) []string {
			t.Helper()
			return pgRows(t, ctx, conn, "select element_table_alias, element_table_kind, table_name from information_schema.pg_element_tables"+at+
				" where property_graph_schema = '"+database+"' order by element_table_alias")
		}
		const before, after = " {snapshot = 'pgq_meta_valid'}", " {snapshot = 'pgq_meta_invalid'}"
		valid, invalid := []string{"org_graph|VALID"}, []string{"org_graph|INVALID"}
		described := elements("")
		require.Len(t, described, 2)
		require.Equal(t, valid, status(""))
		require.Equal(t, valid, status(before))

		pgExec(t, ctx, conn, "drop table employee", "create snapshot pgq_meta_invalid for account")
		require.Equal(t, invalid, status(""))
		require.Equal(t, invalid, status(after))
		require.Equal(t, valid, status(before), "the graph and its table were valid at the snapshot")
		// The declaration's rows do not depend on the tables.
		require.Equal(t, described, elements(before))
		require.Equal(t, described, elements(after))

		// A graph created after a snapshot is not in it.
		pgExec(t, ctx, conn, pgEmployeeTable, "create property graph later vertex tables (employee as people key (id) label person no properties)")
		require.Equal(t, []string{"later|VALID", "org_graph|VALID"}, pgRows(t, ctx, conn,
			"select property_graph_name, status from information_schema.property_graphs where property_graph_schema = '"+database+"' order by 1"))
		require.Equal(t, valid, status(before))
		require.Equal(t, invalid, status(after))
	})
}

// A property graph has no data and no primary key, so the TN has no logtail for
// it. SQL that reads a relation's statistics or objects must answer for a graph
// as it does for a view. A subscription that skips the CN's check must fail at
// once, leaving the TN up and ordinary tables readable.
func TestPropertyGraphHasNoLogtail(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_logtail")
		pgExec(t, ctx, conn,
			"create database pgq_logtail", "use pgq_logtail", pgEmployeeTable,
			"insert into employee values (1, 'Robin', null), (2, 'Alice', 1)",
			pgOrgGraph, "create view staff as select * from employee")

		eng := cn.RawService().(cnservice.Service).GetEngine()
		stats := eng.(interface{ HandleMoTableStatsCtl(string) string })
		var move, old, force bool
		_, err = fmt.Sscanf(stats.HandleMoTableStatsCtl("echo_current_setting:true"), "move_on(%t), use_old_impl(%t), force_update(%t)", &move, &old, &force)
		require.NoError(t, err)
		defer func() {
			stats.HandleMoTableStatsCtl(fmt.Sprintf("use_old_impl:%t", old))
			stats.HandleMoTableStatsCtl(fmt.Sprintf("force_update:%t", force))
		}()

		// The CN gives up on a subscription after much longer than this.
		const prompt = 10 * time.Second
		query := func(q string) []string {
			qctx, stop := context.WithTimeout(ctx, prompt)
			defer stop()
			return pgRows(t, qctx, conn, q)
		}
		for _, policy := range []struct{ old, force bool }{{false, false}, {false, true}, {true, false}} {
			stats.HandleMoTableStatsCtl(fmt.Sprintf("use_old_impl:%t", policy.old))
			stats.HandleMoTableStatsCtl(fmt.Sprintf("force_update:%t", policy.force))
			for _, call := range []string{"mo_table_size('pgq_logtail', '%s')", "mo_table_rows('pgq_logtail', '%s')",
				"mo_table_col_max('pgq_logtail', '%s', 'id')", "mo_table_col_min('pgq_logtail', '%s', 'id')"} {
				require.Equal(t, query("select "+fmt.Sprintf(call, "staff")), query("select "+fmt.Sprintf(call, "org_graph")), "%s %+v", call, policy)
			}
		}
		// table_stats subscribes by table ID and leaves the refusal to the TN.
		require.Len(t, query("select * from table_stats('pgq_logtail.org_graph', 'get', '') s"), 1)

		subscribe := func(name string) error {
			var dbID, relID uint64
			require.NoError(t, conn.QueryRowContext(ctx, "select reldatabase_id, rel_id from mo_catalog.mo_tables where reldatabase = 'pgq_logtail' and relname = '"+name+"'").Scan(&dbID, &relID))
			sctx, stop := context.WithTimeout(ctx, prompt)
			defer stop()
			return eng.(engine.Engine).TryToSubscribeTable(sctx, 0, dbID, relID, "pgq_logtail", name)
		}
		for _, name := range []string{"org_graph", "staff"} {
			err = subscribe(name)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%s: %v", name, err)
		}
		pgExec(t, ctx, conn, "create table after_refusal (id int primary key)", "insert into after_refusal values (1), (2)")
		require.NoError(t, subscribe("after_refusal"))
		require.Equal(t, []string{"2"}, query("select count(*) from after_refusal"))
		require.Equal(t, []string{"Robin"}, query("select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->(m is person) columns (m.name as manager))"))
	})
}
