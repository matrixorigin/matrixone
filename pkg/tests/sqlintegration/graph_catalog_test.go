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

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestPropertyGraphSnapshotRestore(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx := t.Context()
		const graphDB = "pgq_restore"
		withOneHopGraph(t, ctx, cluster, graphDB, func(conn *sql.Conn) {
			execOneHopSQL(t, ctx, conn, "create database pgq_restore_plain")
			defer execOneHopSQL(t, ctx, conn, "drop database if exists pgq_restore_plain")
			execOneHopSQL(t, ctx, conn, "create table pgq_restore_plain.t (id int primary key)")
			execOneHopSQL(t, ctx, conn, "create snapshot pgq_restore_snap for account")
			defer execOneHopSQL(t, ctx, conn, "drop snapshot pgq_restore_snap")
			const snapshot = "{snapshot='pgq_restore_snap'}"
			const restoreEmployee = "restore table pgq_restore.employee" + snapshot
			_, err := conn.ExecContext(ctx, restoreEmployee)
			require.ErrorContains(t, err, "property graph org_graph")
			execOneHopSQL(t, ctx, conn, "drop property graph org_graph")
			execOneHopSQL(t, ctx, conn, "insert into employee values (1, 'Alice', null)")
			execOneHopSQL(t, ctx, conn, "insert into pgq_restore_plain.t values (1)")

			for _, target := range []string{"database " + graphDB, "account sys"} {
				_, err := conn.ExecContext(ctx, "restore "+target+snapshot)
				require.ErrorContains(t, err, "logical restore cannot rebind property graph org_graph")
			}
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from employee").Scan(&n))
			require.Equal(t, 1, n)

			execOneHopSQL(t, ctx, conn, restoreEmployee)
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from employee").Scan(&n))
			require.Zero(t, n)
			execOneHopSQL(t, ctx, conn, "restore database pgq_restore_plain"+snapshot)
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from pgq_restore_plain.t").Scan(&n))
			require.Zero(t, n)
		})
	})
}

func TestPropertyGraphCatalogLifecycle(t *testing.T) {
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	open := func(t *testing.T, index int, user, database string) (*sql.DB, *sql.Conn) {
		t.Helper()
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/%s", user, cn.GetServiceConfig().CN.Frontend.Port, database))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return db, conn
	}
	const database = "graph_catalog_lifecycle"
	firstDB, first := open(t, 0, "dump", "")
	execOneHopSQL(t, ctx, first, "create database "+database)
	execOneHopSQL(t, ctx, first, "use "+database)
	execOneHopSQL(t, ctx, first, "create table staff(id int primary key, name varchar(20), salary int)")
	execOneHopSQL(t, ctx, first, "create table agency(id int primary key, name varchar(20))")
	execOneHopSQL(t, ctx, first, "insert into staff values (1,'Alice',100)")
	execOneHopSQL(t, ctx, first, "insert into agency values (2,'Bob')")
	const ddl = "create property graph workforce vertex tables (staff as e key(id) label employee properties(salary as pay) label contractor properties(name), agency as a key(id) label contractor properties(name))"
	const query = "select worker, pay from graph_table(workforce match(v is contractor) columns(v.name as worker, v.pay as pay)) order by worker"
	const deps = "select count(*) from mo_catalog.mo_property_graph_dependencies d join mo_catalog.mo_tables t on d.relation_id=t.rel_id where t.reldatabase='" + database + "'"
	checkCount := func(conn *sql.Conn, q string, want int) {
		t.Helper()
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&n), q)
		require.Equal(t, want, n, q)
	}
	_, second := open(t, 1, "dump", database)
	t.Run("graph_key_and_identifier_admission", func(t *testing.T) {
		execOneHopSQL(t, ctx, first, "create table float_vertices(id double primary key)")
		t.Cleanup(func() { execOneHopSQL(t, ctx, first, "drop table float_vertices") })
		_, err := first.ExecContext(ctx, "create property graph `café` vertex tables (float_vertices as v key(id) label person no properties)")
		require.ErrorContains(t, err, "graph key float_vertices.id")
		execOneHopSQL(t, ctx, first, "create property graph `café` vertex tables (staff as v key(id) label person properties(name as `prénom`))")
		t.Cleanup(func() { execOneHopSQL(t, ctx, first, "drop property graph `café`") })
		var name, ddl string
		require.NoError(t, first.QueryRowContext(ctx, "show create property graph `café`").Scan(&name, &ddl))
		require.Equal(t, "café", name)
		require.Contains(t, ddl, "`prénom`")
	})
	t.Run("three_hop_snapshot", func(t *testing.T) {
		const dbName = "pgq_three_hop_snapshot"
		withOneHopGraph(t, ctx, cluster, dbName, func(reader *sql.Conn) {
			readerCN, err := cluster.GetCNService(0)
			require.NoError(t, err)
			writerCN, err := cluster.GetCNService(1)
			require.NoError(t, err)
			execOneHopSQL(t, ctx, reader, `insert into employee values
				(1,'Alice',3),(2,'Alice',3),(3,'Robin',4),
				(4,'Dana',6),(5,'Pat',7),(6,'Lee',null),(7,'Kim',null)`)
			testutils.WaitLogtailApplied(t, readerCN.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS(), writerCN)
			_, writer := open(t, 1, "dump", dbName)
			check := func(phase, manager string) {
				t.Helper()
				for _, form := range chainQueries(3, false) {
					got := map[string]int{}
					readManagerNames(t, ctx, reader, fmt.Sprintf(form.sql, "Alice"), got)
					require.Equal(t, map[string]int{manager: 2}, got, "%s/%s", phase, form.name)
				}
			}
			execOneHopSQL(t, ctx, reader, "set session transaction_isolation = 'REPEATABLE-READ'")
			execOneHopSQL(t, ctx, reader, "begin")
			defer execOneHopSQL(t, ctx, reader, "rollback")
			check("before update", "Lee")
			// Autocommit on the second CN changes the middle edge of both paths.
			execOneHopSQL(t, ctx, writer, "update employee set manager_id=5 where id=3")
			testutils.WaitLogtailApplied(t, writerCN.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS(), readerCN)
			check("after peer commit", "Lee")
			execOneHopSQL(t, ctx, reader, "commit")
			execOneHopSQL(t, ctx, reader, "begin")
			check("fresh transaction", "Kim")
		})
	})
	func() {
		if fault.Enable() {
			defer fault.Disable()
		}
		const point = "property_graph_after_definition_insert"
		require.NoError(t, fault.AddFaultPoint(ctx, point, ":::", "return", 0, "", false))
		defer func() { _, err := fault.RemoveFaultPoint(ctx, point); require.NoError(t, err) }()
		_, err := first.ExecContext(ctx, ddl)
		require.ErrorContains(t, err, "injected failure")
	}()
	checkCount(second, "select count(*) from mo_catalog.mo_property_graphs where graph_name='workforce'", 0)
	checkCount(second, deps, 0)
	execOneHopSQL(t, ctx, first, "begin")
	execOneHopSQL(t, ctx, first, ddl)
	_, err = second.ExecContext(ctx, query)
	require.ErrorContains(t, err, "unknown property graph")
	execOneHopSQL(t, ctx, first, "commit")
	check := func(conn *sql.Conn) {
		t.Helper()
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		for _, want := range []struct {
			name string
			pay  sql.NullInt64
		}{
			{"Alice", sql.NullInt64{Int64: 100, Valid: true}}, {"Bob", sql.NullInt64{}},
		} {
			require.True(t, rows.Next())
			var name string
			var pay sql.NullInt64
			require.NoError(t, rows.Scan(&name, &pay))
			require.Equal(t, want.name, name)
			require.Equal(t, want.pay, pay)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
	check(first)
	check(second)
	checkCount(second, deps, 2)
	var name, createSQL string
	require.NoError(t, second.QueryRowContext(ctx, "show create property graph workforce").Scan(&name, &createSQL))
	require.Equal(t, "workforce", name)
	require.Contains(t, createSQL, "`salary` as `pay`")
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	prepared, err := first.PrepareContext(ctx, query)
	require.NoError(t, err)
	defer prepared.Close()
	execOneHopSQL(t, ctx, second, "begin")
	execOneHopSQL(t, ctx, second, "drop property graph workforce")
	execOneHopSQL(t, ctx, second, "rollback")
	check(first)
	execOneHopSQL(t, ctx, second, "drop property graph workforce")
	_, err = first.ExecContext(ctx, query)
	require.ErrorContains(t, err, "unknown property graph")
	_, err = prepared.ExecContext(ctx)
	require.ErrorContains(t, err, "unknown property graph")
	checkCount(first, deps, 0)
	checkCount(first, "select count(*) from staff", 1)
	checkCount(first, "select count(*) from agency", 1)
	execOneHopSQL(t, ctx, first, "drop property graph if exists workforce")
	execOneHopSQL(t, ctx, first, createSQL)
	check(second)

	// Competing creates on different nodes must publish one complete graph.
	raceDDL := strings.Replace(ddl, "graph workforce", "graph contest", 1)
	start, results := make(chan struct{}), make(chan error, 2)
	for _, conn := range []*sql.Conn{first, second} {
		go func() { <-start; _, err := conn.ExecContext(ctx, raceDDL); results <- err }()
	}
	close(start)
	a, b := <-results, <-results
	require.NotEqual(t, a == nil, b == nil, "expected one committed create, got %v and %v", a, b)
	checkCount(first, deps, 4)
	execOneHopSQL(t, ctx, first, "drop property graph contest")
	checkCount(first, deps, 2)

	_, err = first.ExecContext(ctx, "alter table staff drop column salary")
	require.ErrorContains(t, err, "property graph workforce depends on staff.salary")
	t.Run("graph_select_authorization", func(t *testing.T) {
		execOneHopSQL(t, ctx, second, "create role pgq_reader")
		t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop role pgq_reader") })
		execOneHopSQL(t, ctx, second, "create user pgq_user identified by '111' default role pgq_reader")
		t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop user pgq_user") })
		execOneHopSQL(t, ctx, second, "grant connect on account * to pgq_reader")
		execOneHopSQL(t, ctx, second, "grant select on table "+database+".agency to pgq_reader")
		execOneHopSQL(t, ctx, second, "grant select on table "+database+".staff to pgq_reader")
		execOneHopSQL(t, ctx, second, "create property graph org_graph vertex tables (staff as s key(id) label employee properties(id, name))")
		t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop property graph org_graph") })
		_, reader := open(t, 0, "sys#pgq_user#pgq_reader", database)
		showGraph := func(conn *sql.Conn, graph string) (string, error) {
			var name, ddl string
			err := conn.QueryRowContext(ctx, "show create property graph "+graph).Scan(&name, &ddl)
			return ddl, err
		}
		t.Run("create_requires_all_sources", func(t *testing.T) {
			const create = "create property graph staff_links vertex tables (staff as v key(id) label person properties(id)) " +
				"edge tables (agency as e key(id) source key(id) references v(id) destination key(id) references v(id) label link no properties)"
			const graphs = "select count(*) from mo_catalog.mo_property_graphs where graph_name='staff_links'"
			count := func(query string) int {
				t.Helper()
				var n int
				require.NoError(t, second.QueryRowContext(ctx, query).Scan(&n))
				return n
			}
			existingDeps := count(deps)
			t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop property graph if exists staff_links") })
			denyCreate := func() {
				t.Helper()
				_, err := reader.ExecContext(ctx, create)
				require.ErrorContains(t, err, "do not have privilege")
				require.Equal(t, 0, count(graphs))
				require.Equal(t, existingDeps, count(deps))
			}
			denyCreate() // Both tables are readable, but the role cannot create a graph.
			execOneHopSQL(t, ctx, second, "grant all on database "+database+" to pgq_reader")
			t.Cleanup(func() { execOneHopSQL(t, ctx, second, "revoke all on database "+database+" from pgq_reader") })
			for _, table := range []string{"staff", "agency"} {
				func() {
					execOneHopSQL(t, ctx, second, "revoke select on table "+database+"."+table+" from pgq_reader")
					defer execOneHopSQL(t, ctx, second, "grant select on table "+database+"."+table+" to pgq_reader")
					denyCreate()
				}()
			}
			execOneHopSQL(t, ctx, reader, create)
			require.Equal(t, 1, count(graphs))
			require.Equal(t, existingDeps+2, count(deps))
			execOneHopSQL(t, ctx, reader, "set role public")
			defer execOneHopSQL(t, ctx, reader, "set role pgq_reader")
			ownerDDL, err := showGraph(reader, "staff_links")
			require.NoError(t, err)
			adminDDL, err := showGraph(second, "staff_links")
			require.NoError(t, err)
			require.Contains(t, ownerDDL, "`staff_links`")
			require.Equal(t, ownerDDL, adminDDL)
			execOneHopSQL(t, ctx, second, "drop property graph staff_links")
			execOneHopSQL(t, ctx, second, create)
			_, err = showGraph(reader, "staff_links")
			require.ErrorContains(t, err, "do not have privilege")
		})
		t.Run("drop_authorization", func(t *testing.T) {
			checkGraphDropAuthorization(t, ctx, database, second, reader, first)
		})
		t.Run("show_create_authorization", func(t *testing.T) {
			deny := func(graph string) {
				t.Helper()
				_, err := showGraph(reader, graph)
				require.ErrorContains(t, err, "do not have privilege", graph)
			}
			func() {
				execOneHopSQL(t, ctx, second, "grant show tables on database "+database+" to pgq_reader")
				defer execOneHopSQL(t, ctx, second, "revoke show tables on database "+database+" from pgq_reader")
				deny("org_graph")
				deny("workforce")
			}()
			execOneHopSQL(t, ctx, second, "create role pgq_inspector")
			t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop role pgq_inspector") })
			execOneHopSQL(t, ctx, second, "grant pgq_inspector to pgq_reader")
			execOneHopSQL(t, ctx, second, "grant select on property graph org_graph to pgq_inspector")
			execOneHopSQL(t, ctx, second, "revoke select on table "+database+".staff from pgq_reader")
			defer execOneHopSQL(t, ctx, second, "grant select on table "+database+".staff to pgq_reader")
			execOneHopSQL(t, ctx, reader, "set save_query_result=on")
			defer execOneHopSQL(t, ctx, reader, "set save_query_result=off")
			ddl, err := showGraph(reader, "org_graph")
			require.NoError(t, err)
			require.Contains(t, ddl, "`staff`")
			var savedID string
			require.NoError(t, reader.QueryRowContext(ctx, "select last_query_id()").Scan(&savedID))
			deny("workforce")
			execOneHopSQL(t, ctx, second, "revoke select on property graph org_graph from pgq_inspector")
			deny("org_graph")
			var count int
			err = reader.QueryRowContext(ctx, "select count(*) from result_scan('"+savedID+"') as r").Scan(&count)
			require.ErrorContains(t, err, "query id "+savedID+" not found")
		})
		checkGraphSelectAuthorization(t, ctx, second, reader, database)
		t.Run("grantors_and_information_schema", func(t *testing.T) {
			for _, role := range []string{"pgq_alice", "pgq_bob", "pgq_observer"} {
				execOneHopSQL(t, ctx, second, "create role "+role)
				t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop role if exists "+role) })
			}
			execOneHopSQL(t, ctx, second, "create user pgq_issuer identified by '111' default role pgq_observer")
			t.Cleanup(func() { execOneHopSQL(t, ctx, second, "drop user pgq_issuer") })
			execOneHopSQL(t, ctx, second, "grant pgq_alice, pgq_bob to pgq_issuer")
			_, issuer := open(t, 1, "sys#pgq_issuer#pgq_observer", database)
			checkIndependentGraphGrantors(t, ctx, database, second, reader, issuer)
		})
	})
	_, observer := open(t, 0, "dump", database)
	checkGraphBaseDDL(t, ctx, cluster, first, second, observer)
	// A tenant with the same database and graph names owns independent rows.
	const account = "pgq_catalog_tenant"
	execOneHopSQL(t, ctx, first, "create account "+account+" admin_name 'root' identified by '111'")
	var tenantID uint32
	require.NoError(t, first.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name = '"+account+"'").Scan(&tenantID))
	// The released 4.0.6 catalog has no property graph tables. Recreate that
	// input in this disposable tenant, then run the production upgrade owner.
	internal := testutils.GetSQLExecutor(cn)
	require.NoError(t, internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
		r, err := tx.Exec("drop view information_schema.PG_PROPERTY_GRAPH_PRIVILEGES", versions.UpgradeStatementOption(tenantID))
		if err != nil {
			return err
		}
		r.Close()
		for _, table := range []string{catalog.MOPropertyGraphGrants, catalog.MOPropertyGraphDependencies, catalog.MOPropertyGraphs} {
			r, err := tx.Exec("drop table mo_catalog."+table, versions.UpgradeStatementOption(tenantID))
			if err != nil {
				return err
			}
			r.Close()
		}
		return nil
	}, executor.Options{}.WithAccountID(tenantID).WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied()))
	upgrade := func() {
		t.Helper()
		require.NoError(t, internal.ExecTxn(ctx, func(tx executor.TxnExecutor) error {
			return v4_0_7.Handler.HandleTenantUpgrade(ctx, int32(tenantID), tx)
		}, executor.Options{}.WithAccountID(catalog.System_Account).WithDatabase(catalog.MO_CATALOG).WithWaitCommittedLogApplied()))
	}
	_, tenant := open(t, 0, account+"#root#accountadmin", "")
	// The account still has ordinary grants before its graph catalog is installed.
	beforeUpgrade, err := testutils.QueryText(ctx, tenant, "show grants for role accountadmin")
	require.NoError(t, err)
	require.NotEmpty(t, beforeUpgrade)
	upgrade()
	execOneHopSQL(t, ctx, tenant, "create database "+database)
	execOneHopSQL(t, ctx, tenant, "use "+database)
	_, err = tenant.ExecContext(ctx, "show create property graph workforce")
	require.ErrorContains(t, err, "unknown property graph")
	execOneHopSQL(t, ctx, tenant, "create table agency(id int primary key)")
	execOneHopSQL(t, ctx, tenant, "create property graph workforce vertex tables (agency as a key(id) label person properties(id))")
	upgrade() // Rerunning installation preserves the tenant graph.
	execOneHopSQL(t, ctx, tenant, "create role pgq_reader")
	execOneHopSQL(t, ctx, tenant, "grant select on property graph workforce to pgq_reader")
	tenantGrants, err := testutils.QueryText(ctx, tenant, "show grants for role pgq_reader")
	require.NoError(t, err)
	tenantGrant := "GRANT SELECT ON PROPERTY GRAPH `" + database + "`.`workforce` TO `pgq_reader`"
	require.Contains(t, strings.Split(tenantGrants, "\n"), tenantGrant)
	// Both accounts have this role and graph name. Only the tenant granted it.
	execOneHopSQL(t, ctx, first, "create role pgq_reader")
	execOneHopSQL(t, ctx, first, "grant select on table "+database+".staff to pgq_reader")
	sysGrants, err := testutils.QueryText(ctx, first, "show grants for role pgq_reader")
	require.NoError(t, err)
	require.Contains(t, sysGrants, "GRANT select ON table")
	require.NotContains(t, strings.Split(sysGrants, "\n"), tenantGrant)
	execOneHopSQL(t, ctx, first, "drop role pgq_reader")
	const visibleTenantGrant = "select count(*) from information_schema.PG_PROPERTY_GRAPH_PRIVILEGES where property_graph_name='workforce' and grantee='pgq_reader'"
	checkCount(tenant, visibleTenantGrant, 1)
	checkCount(first, visibleTenantGrant, 0)
	checkCount(tenant, "select count(*) from mo_catalog.mo_property_graph_grants", 1)
	checkCount(first, "select count(*) from mo_catalog.mo_property_graph_grants", 0)
	execOneHopSQL(t, ctx, tenant, "drop database "+database)
	checkCount(tenant, "select count(*) from mo_catalog.mo_property_graph_grants", 0)
	checkCount(tenant, "select count(*) from mo_catalog.mo_property_graph_dependencies", 0)
	checkCount(tenant, "select count(*) from mo_catalog.mo_property_graphs", 0)
	execOneHopSQL(t, ctx, tenant, "create database "+database)
	execOneHopSQL(t, ctx, tenant, "use "+database)
	execOneHopSQL(t, ctx, tenant, "create table agency(id int primary key)")
	execOneHopSQL(t, ctx, tenant, "create property graph workforce vertex tables(agency as a key(id) label person properties(id))")
	require.NoError(t, tenant.Close())
	execOneHopSQL(t, ctx, first, "drop account "+account)
	before := cn.RawService()
	require.NoError(t, first.Close())
	require.NoError(t, firstDB.Close())
	require.NoError(t, cn.Close())
	require.NoError(t, cn.Start())
	require.NotSame(t, before, cn.RawService())
	_, first = open(t, 0, "dump", database)
	check(first)
}

func checkIndependentGraphGrantors(t *testing.T, ctx context.Context, database string, admin, reader, issuer *sql.Conn) {
	t.Helper()
	const ddl = "create property graph ledger_graph vertex tables (staff as s key(id) label employee properties(name))"
	const grant = "grant select on property graph ledger_graph to "
	const revoke = "revoke select on property graph ledger_graph from pgq_reader"
	const query = "select n from graph_table(ledger_graph match(s is employee) columns(s.name as n))"
	execOneHopSQL(t, ctx, admin, ddl)
	t.Cleanup(func() { execOneHopSQL(t, ctx, admin, "drop property graph if exists ledger_graph") })
	for _, role := range []string{"pgq_alice", "pgq_bob"} {
		execOneHopSQL(t, ctx, admin, grant+role+" with grant option")
	}

	func() {
		rows, err := reader.QueryContext(ctx, "select * from information_schema.PG_PROPERTY_GRAPH_PRIVILEGES limit 0")
		require.NoError(t, err)
		defer rows.Close()
		columns, err := rows.Columns()
		require.NoError(t, err)
		for i := range columns {
			columns[i] = strings.ToUpper(columns[i])
		}
		require.Equal(t, []string{"GRANTOR", "GRANTEE", "PROPERTY_GRAPH_CATALOG", "PROPERTY_GRAPH_SCHEMA", "PROPERTY_GRAPH_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"}, columns)
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}()

	visible := func(conn *sql.Conn, grantee string) string {
		t.Helper()
		rows, err := testutils.QueryText(ctx, conn,
			"select concat_ws('|', grantor, grantee, property_graph_catalog, property_graph_schema, property_graph_name, privilege_type, is_grantable) "+
				"from information_schema.PG_PROPERTY_GRAPH_PRIVILEGES where property_graph_name='ledger_graph' and grantee='"+grantee+"' order by grantor")
		require.NoError(t, err)
		return rows
	}
	show := func() []string {
		t.Helper()
		text, err := testutils.QueryText(ctx, reader, "show grants")
		require.NoError(t, err)
		var lines []string
		for _, line := range strings.Split(text, "\n") {
			if strings.Contains(line, "`ledger_graph`") {
				lines = append(lines, line)
			}
		}
		return lines
	}
	a := "pgq_alice|pgq_reader|def|" + database + "|ledger_graph|SELECT|YES"
	b := "pgq_bob|pgq_reader|def|" + database + "|ledger_graph|SELECT|NO"
	execOneHopSQL(t, ctx, issuer, "set role pgq_alice")
	execOneHopSQL(t, ctx, issuer, grant+"pgq_reader with grant option")
	execOneHopSQL(t, ctx, issuer, "set role pgq_bob")
	execOneHopSQL(t, ctx, issuer, grant+"pgq_reader")
	execOneHopSQL(t, ctx, issuer, grant+"pgq_reader") // a repeat by the same role is idempotent
	require.Equal(t, b, visible(issuer, "pgq_reader"))
	require.Equal(t, a+"\n"+b, visible(reader, "pgq_reader"))
	line := "GRANT SELECT ON PROPERTY GRAPH `" + database + "`.`ledger_graph` TO `pgq_reader`"
	require.Equal(t, []string{line + " WITH GRANT OPTION"}, show())
	stmt, err := reader.PrepareContext(ctx, query)
	require.NoError(t, err)
	defer stmt.Close()
	var name string
	require.NoError(t, stmt.QueryRowContext(ctx).Scan(&name))
	require.Equal(t, "Alice", name)

	execOneHopSQL(t, ctx, issuer, "set role pgq_observer")
	require.Empty(t, visible(issuer, "pgq_reader"))
	execOneHopSQL(t, ctx, issuer, revoke)
	require.Equal(t, a+"\n"+b, visible(reader, "pgq_reader"))
	execOneHopSQL(t, ctx, admin, grant+"public")
	require.Equal(t, "moadmin|PUBLIC|def|"+database+"|ledger_graph|SELECT|NO", visible(issuer, "PUBLIC"))
	execOneHopSQL(t, ctx, admin, "revoke select on property graph ledger_graph from public")
	execOneHopSQL(t, ctx, admin, "grant pgq_reader to pgq_observer")
	require.Equal(t, a+"\n"+b, visible(issuer, "pgq_reader"))

	execOneHopSQL(t, ctx, issuer, "set role pgq_alice")
	execOneHopSQL(t, ctx, issuer, revoke)
	require.Empty(t, visible(issuer, "pgq_reader"))
	require.Equal(t, b, visible(reader, "pgq_reader"))
	require.Equal(t, []string{line}, show())
	require.NoError(t, stmt.QueryRowContext(ctx).Scan(&name))
	require.Equal(t, "Alice", name)
	execOneHopSQL(t, ctx, issuer, "set role pgq_bob")
	execOneHopSQL(t, ctx, issuer, revoke)
	require.Empty(t, visible(reader, "pgq_reader"))
	require.Empty(t, show())
	require.ErrorContains(t, stmt.QueryRowContext(ctx).Scan(&name), "do not have privilege")

	execOneHopSQL(t, ctx, issuer, grant+"pgq_reader")
	execOneHopSQL(t, ctx, issuer, "set role pgq_alice")
	execOneHopSQL(t, ctx, issuer, grant+"pgq_reader with grant option")
	execOneHopSQL(t, ctx, admin, revoke)
	require.Empty(t, visible(reader, "pgq_reader"))
	require.ErrorContains(t, stmt.QueryRowContext(ctx).Scan(&name), "do not have privilege")

	execOneHopSQL(t, ctx, issuer, "set role pgq_bob")
	execOneHopSQL(t, ctx, issuer, grant+"pgq_reader")
	execOneHopSQL(t, ctx, issuer, "set role pgq_observer")
	execOneHopSQL(t, ctx, admin, "drop role pgq_bob")
	require.Empty(t, visible(reader, "pgq_reader"))
	require.ErrorContains(t, stmt.QueryRowContext(ctx).Scan(&name), "do not have privilege")
}

func checkGraphSelectAuthorization(t *testing.T, ctx context.Context, admin, reader *sql.Conn, database string) {
	t.Helper()
	const employees = "graph_table(org_graph match (s is employee) columns (s.id as staff_id, s.name as staff_name))"
	const graphQuery = "select staff_name from " + employees
	// The right side is unique on staff_id and contributes no output. Its
	// table privilege is still required after the optimizer removes the scan.
	const prunedQuery = "select a.name from agency a left join " + employees + " g on g.staff_id = a.id"
	const denied = "do not have privilege"
	var got string
	for _, tc := range []struct{ query, want string }{
		{"select current_role()", "pgq_reader"},
		{"select name from staff", "Alice"},
		{"select name from agency", "Bob"},
	} {
		require.NoError(t, reader.QueryRowContext(ctx, tc.query).Scan(&got), tc.query)
		require.Equal(t, tc.want, got, tc.query)
	}
	require.NoError(t, admin.QueryRowContext(ctx, graphQuery).Scan(&got))
	require.Equal(t, "Alice", got)
	plan, err := testutils.QueryText(ctx, admin, "explain "+prunedQuery)
	require.NoError(t, err)
	require.Contains(t, plan, "Table Scan on "+database+".agency")
	require.NotContains(t, plan, "Table Scan on "+database+".staff")

	t.Run("base_grants_alone", func(t *testing.T) {
		require.ErrorContains(t, reader.QueryRowContext(ctx, graphQuery).Scan(&got), denied)
	})
	t.Run("show_graph_grants", func(t *testing.T) {
		const graph = "`reports``graph`"
		ddl := "create property graph " + graph + " vertex tables (staff as s key(id) label employee properties(id))"
		execOneHopSQL(t, ctx, admin, ddl)
		t.Cleanup(func() { execOneHopSQL(t, ctx, admin, "drop property graph if exists "+graph) })
		grant := "GRANT SELECT ON PROPERTY GRAPH `" + database + "`." + graph + " TO `pgq_reader`"
		execOneHopSQL(t, ctx, admin, grant)

		list := func(conn *sql.Conn, query, title string) []string {
			t.Helper()
			result, err := testutils.QueryTextResult(ctx, conn, query)
			require.NoError(t, err, query)
			require.Equal(t, title, result.ColumnName)
			return strings.Split(result.Text, "\n")
		}
		const roleQuery = "show grants for role pgq_reader"
		const roleTitle = "Grants for pgq_reader"
		lines := list(admin, roleQuery, roleTitle)
		require.Contains(t, lines, grant)
		require.Contains(t, lines, "GRANT select ON table `"+database+"`.`staff` `pgq_reader`")
		require.NotContains(t, list(admin, "show grants for role public", "Grants for public"), grant)

		execOneHopSQL(t, ctx, admin, grant+" WITH GRANT OPTION")
		for _, stmt := range []string{"show grants", "show grants for current_user()"} {
			require.Contains(t, list(reader, stmt, "Grants for pgq_user@localhost"), grant+" WITH GRANT OPTION")
		}
		require.Contains(t, list(admin, "show grants for 'pgq_user'", "Grants for pgq_user@localhost"), grant+" WITH GRANT OPTION")
		execOneHopSQL(t, ctx, admin, "revoke select on property graph "+graph+" from pgq_reader")
		require.NotContains(t, list(admin, roleQuery, roleTitle), grant+" WITH GRANT OPTION")
		execOneHopSQL(t, ctx, admin, grant)
		execOneHopSQL(t, ctx, admin, "drop property graph "+graph)
		execOneHopSQL(t, ctx, admin, ddl)
		require.NotContains(t, list(reader, "show grants", "Grants for pgq_user@localhost"), grant)
	})
	t.Run("prepared_handle_after_remote_revoke", func(t *testing.T) {
		grantGraph := "grant select on property graph " + database + ".org_graph to pgq_reader"
		execOneHopSQL(t, ctx, admin, grantGraph)
		prepared, err := reader.PrepareContext(ctx, graphQuery)
		require.NoError(t, err)
		defer prepared.Close()
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&got))
		require.Equal(t, "Alice", got)

		// Admin uses autocommit on CN 1. Keep the reader's original binary
		// prepared handle and active role on CN 0 across each grant change.
		execOneHopSQL(t, ctx, admin, "revoke select on property graph "+database+".org_graph from pgq_reader")
		require.ErrorContains(t, prepared.QueryRowContext(ctx).Scan(&got), denied)
		require.NoError(t, reader.QueryRowContext(ctx, "select name from staff").Scan(&got))
		execOneHopSQL(t, ctx, admin, grantGraph)
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&got))
		require.Equal(t, "Alice", got)

		pruned, err := reader.PrepareContext(ctx, prunedQuery)
		require.NoError(t, err)
		defer pruned.Close()
		require.NoError(t, pruned.QueryRowContext(ctx).Scan(&got))
		require.Equal(t, "Bob", got)
		execOneHopSQL(t, ctx, admin, "revoke select on table "+database+".staff from pgq_reader")
		require.ErrorContains(t, prepared.QueryRowContext(ctx).Scan(&got), denied)
		require.ErrorContains(t, pruned.QueryRowContext(ctx).Scan(&got), denied)
		require.NoError(t, reader.QueryRowContext(ctx, "select name from agency").Scan(&got))
		require.Equal(t, "Bob", got)

		execOneHopSQL(t, ctx, admin, "grant select on table "+database+".staff to pgq_reader")
		require.NoError(t, pruned.QueryRowContext(ctx).Scan(&got))
		require.Equal(t, "Bob", got)

		// A newly created graph gets a fresh identity. Rebind this same handle
		// to the replacement and require an explicit grant on it.
		execOneHopSQL(t, ctx, admin, "drop property graph org_graph")
		execOneHopSQL(t, ctx, admin, "create property graph org_graph vertex tables (agency as a key(id) label employee properties(id,name))")
		require.ErrorContains(t, prepared.QueryRowContext(ctx).Scan(&got), denied)
		execOneHopSQL(t, ctx, admin, grantGraph)
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&got))
		require.Equal(t, "Bob", got)
	})
	t.Run("object_scope_and_delegation", func(t *testing.T) {
		execOneHopSQL(t, ctx, admin, "grant select on property graph org_graph to pgq_reader")
		execOneHopSQL(t, ctx, admin, "create role pgq_graph_role")
		t.Cleanup(func() { execOneHopSQL(t, ctx, admin, "drop role pgq_graph_role") })
		execOneHopSQL(t, ctx, admin, "create property graph peer_graph vertex tables (staff as s key(id) label employee properties(id,name))")
		t.Cleanup(func() { execOneHopSQL(t, ctx, admin, "drop property graph peer_graph") })
		const both = "select a.staff_name, b.staff_name from " + employees + " a cross join graph_table(peer_graph match(s is employee) columns(s.name as staff_name)) b"
		var a, b string
		// Only one of the two named graphs has a grant.
		require.ErrorContains(t, reader.QueryRowContext(ctx, both).Scan(&a, &b), denied)
		_, err := reader.ExecContext(ctx, "grant select on property graph org_graph to pgq_graph_role")
		require.ErrorContains(t, err, denied)
		_, err = admin.ExecContext(ctx, "grant update on property graph peer_graph to pgq_reader")
		require.ErrorContains(t, err, "only SELECT")
		_, err = admin.ExecContext(ctx, "grant select on property graph "+database+".* to pgq_reader")
		require.ErrorContains(t, err, "named property graph")

		// The graph SELECT may come from an inherited role while base SELECT
		// comes from the active role. Delegation requires the exact graph's WGO.
		execOneHopSQL(t, ctx, admin, "grant select on property graph peer_graph to pgq_graph_role")
		execOneHopSQL(t, ctx, admin, "grant pgq_graph_role to pgq_reader")
		require.NoError(t, reader.QueryRowContext(ctx, both).Scan(&a, &b))
		require.Equal(t, "Alice", b)
		execOneHopSQL(t, ctx, admin, "grant select on property graph org_graph to pgq_reader with grant option")
		execOneHopSQL(t, ctx, admin, "grant select on property graph org_graph to pgq_reader")
		execOneHopSQL(t, ctx, reader, "grant select on property graph org_graph to pgq_graph_role")
		_, err = reader.ExecContext(ctx, "grant select on property graph peer_graph to pgq_graph_role")
		require.ErrorContains(t, err, denied)
	})
}

func checkGraphBaseDDL(t *testing.T, ctx context.Context, cluster embed.Cluster, first, second, observer *sql.Conn) {
	t.Helper()
	const ddl = "create property graph chain vertex tables (nodes as n key(id) label vertex properties(id)) edge tables (nodes as e key(id) source key(id) references n(id) destination key(parent) references n(id) label edge_type no properties)"
	const query = "select x from graph_table(chain match(v is vertex)-[is edge_type]->(w is vertex) columns(w.id as x))"
	fail := func(q string) {
		t.Helper()
		_, err := second.ExecContext(ctx, q)
		require.ErrorContains(t, err, "property graph chain depends", q)
	}
	execOneHopSQL(t, ctx, first, "create table nodes(id bigint primary key, parent bigint, spare int, note varchar(10))")
	execOneHopSQL(t, ctx, first, "insert into nodes values (1,1,1,'x')")
	execOneHopSQL(t, ctx, first, ddl)
	for _, q := range []string{"drop table nodes", "rename table nodes to moved", "alter table nodes rename to moved", "alter table nodes rename column parent to boss", "alter table nodes modify parent varchar(40)", "alter table nodes drop column parent, add column parent bigint", "alter table nodes drop primary key"} {
		fail(q)
	}
	execOneHopSQL(t, ctx, second, "alter table nodes rename column note to memo")
	var oldID, newID uint64
	const idQuery = "select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='nodes'"
	require.NoError(t, first.QueryRowContext(ctx, idQuery).Scan(&oldID))
	const copyAlter = "alter table nodes modify spare varchar(32)"
	execOneHopSQL(t, ctx, second, "begin")
	execOneHopSQL(t, ctx, second, copyAlter)
	execOneHopSQL(t, ctx, second, "rollback")
	require.NoError(t, first.QueryRowContext(ctx, idQuery).Scan(&newID))
	require.Equal(t, oldID, newID, "rollback must restore the source table")
	fail("drop table nodes")
	execOneHopSQL(t, ctx, second, copyAlter)
	require.NoError(t, first.QueryRowContext(ctx, idQuery).Scan(&newID))
	require.NotEqual(t, oldID, newID, "must exercise physical replacement")
	var value int
	require.NoError(t, first.QueryRowContext(ctx, query).Scan(&value))
	require.Equal(t, 1, value)
	fail("drop table nodes")
	execOneHopSQL(t, ctx, first, "truncate table nodes")
	execOneHopSQL(t, ctx, first, "insert into nodes values (2,2,'x','z')")
	writerCN, err := cluster.GetCNService(0)
	require.NoError(t, err)
	readerCN, err := cluster.GetCNService(1)
	require.NoError(t, err)
	testutils.WaitLogtailApplied(t, writerCN.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS(), readerCN)
	require.NoError(t, second.QueryRowContext(ctx, query).Scan(&value))
	require.Equal(t, 2, value)
	execOneHopSQL(t, ctx, first, "drop property graph chain")
	// A fixed ALTER snapshot that predates graph publication must not
	// remove a referenced column. The caller can retry in a fresh transaction.
	execOneHopSQL(t, ctx, second, "set session transaction_isolation = 'REPEATABLE-READ'")
	execOneHopSQL(t, ctx, second, "begin")
	var before int
	require.NoError(t, second.QueryRowContext(ctx, "select count(*) from nodes").Scan(&before))
	execOneHopSQL(t, ctx, first, ddl)
	_, staleErr := second.ExecContext(ctx, "alter table nodes modify parent varchar(40)")
	if staleErr == nil {
		_, staleErr = second.ExecContext(ctx, "commit")
	}
	require.Error(t, staleErr, "a stale ALTER must fail before publication")
	require.Contains(t, strings.ToLower(staleErr.Error()), "conflict")
	execOneHopSQL(t, ctx, second, "rollback")
	execOneHopSQL(t, ctx, second, "set session transaction_isolation = 'READ-COMMITTED'")
	require.NoError(t, first.QueryRowContext(ctx, query).Scan(&value))
	require.Equal(t, 2, value)
	execOneHopSQL(t, ctx, first, "drop property graph chain")
	// Run both winners through the remote wait path. The waiter binds again
	// under the newly committed catalog snapshot.
	waitForGraphDDL(t, ctx, first, second, observer, []string{ddl}, "drop table nodes", "property graph chain depends")
	execOneHopSQL(t, ctx, first, "drop property graph chain")
	waitForGraphDDL(t, ctx, first, second, observer, []string{"drop table nodes"}, ddl, "nodes")
	var name, declaration string
	err = second.QueryRowContext(ctx, "show create property graph chain").Scan(&name, &declaration)
	require.ErrorContains(t, err, "unknown property graph")
}

func checkGraphDropAuthorization(t *testing.T, ctx context.Context, database string, admin, creator, observer *sql.Conn) {
	t.Helper()
	const create = "create property graph removable vertex tables (staff as s key(id) label employee properties(id))"
	const drop = "drop property graph removable"
	const dropIfExists = "drop property graph if exists removable"
	const grant = "grant select on property graph removable to pgq_reader"
	const denied = "do not have privilege"
	graphID := func() string {
		t.Helper()
		var id string
		require.NoError(t, admin.QueryRowContext(ctx, "select cast(graph_id as varchar) from mo_catalog.mo_property_graphs where graph_name='removable'").Scan(&id))
		return id
	}
	checkRows := func(id string, want int) {
		t.Helper()
		for _, table := range []string{catalog.MOPropertyGraphs, catalog.MOPropertyGraphDependencies, catalog.MOPropertyGraphGrants} {
			var n int
			require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from mo_catalog."+table+" where graph_id=?", id).Scan(&n))
			require.Equal(t, want, n, table)
		}
	}
	execOneHopSQL(t, ctx, admin, "grant all on database "+database+" to pgq_reader")
	t.Cleanup(func() { execOneHopSQL(t, ctx, admin, "revoke all on database "+database+" from pgq_reader") })
	execOneHopSQL(t, ctx, creator, create)
	t.Cleanup(func() { execOneHopSQL(t, ctx, admin, dropIfExists) })
	oldID := graphID()
	waitForGraphDDL(t, ctx, admin, creator, observer, []string{drop, create}, dropIfExists, denied)
	replacementID := graphID()
	require.NotEqual(t, oldID, replacementID)
	execOneHopSQL(t, ctx, admin, grant)
	_, err := creator.ExecContext(ctx, drop)
	require.ErrorContains(t, err, denied)
	checkRows(replacementID, 1)

	execOneHopSQL(t, ctx, admin, drop)
	execOneHopSQL(t, ctx, creator, create)
	execOneHopSQL(t, ctx, admin, grant)
	ownedID := graphID()
	checkRows(ownedID, 1)
	execOneHopSQL(t, ctx, creator, "set role public")
	defer execOneHopSQL(t, ctx, creator, "set role pgq_reader")
	execOneHopSQL(t, ctx, creator, drop)
	checkRows(ownedID, 0)
	execOneHopSQL(t, ctx, creator, dropIfExists)
	_, err = creator.ExecContext(ctx, drop)
	require.ErrorContains(t, err, "unknown property graph")
}

func waitForGraphDDL(t *testing.T, ctx context.Context, holder, waiter, observer *sql.Conn, first []string, second, msg string) {
	t.Helper()
	tx, err := holder.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	for _, stmt := range first {
		_, err = tx.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := waiter.ExecContext(waitCtx, second); done <- err }()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for waited := 0; waited == 0; {
		select {
		case err := <-done:
			t.Fatalf("%s completed before %v committed: %v", second, first, err)
		case <-waitCtx.Done():
			t.Fatalf("%s never waited on %v", second, first)
		case <-tick.C:
			require.NoError(t, observer.QueryRowContext(waitCtx, "select count(*) from mo_catalog.mo_locks where txn_id<>'' and lock_wait in (select replace(txn_id,'-','') from information_schema.processlist where info=?)", second).Scan(&waited))
		}
	}
	require.NoError(t, tx.Commit())
	select {
	case err := <-done:
		require.ErrorContains(t, err, msg, second)
	case <-waitCtx.Done():
		t.Fatal(waitCtx.Err())
	}
}
