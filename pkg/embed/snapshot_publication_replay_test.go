// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/stretchr/testify/require"
)

// snapshotPublicationSubscriber is the one subscriber tenant shared by the
// snapshot-publication restore scenarios. Every scenario drops its own
// subscriptions, publications, snapshots and databases, and opens its own
// subscriber sessions, so only the tenant itself is shared.
const snapshotPublicationSubscriber = "pub_replay_sub"

// TestSnapshotPublicationRestore runs the snapshot-publication restore
// scenarios against one subscriber tenant on the shared single-CN fixture.
// Each scenario keeps its own subtest name and assertions.
func TestSnapshotPublicationRestore(t *testing.T) {
	// Reuse the same fixture as the surrounding SQL regressions. A second,
	// two-CN shared fixture cannot be admitted while that cluster is active.
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		admin := openIcebergTestDB(t, c)
		defer admin.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		_, err := admin.ExecContext(ctx, "create account "+snapshotPublicationSubscriber+" admin_name 'admin' identified by '111'")
		require.NoError(t, err)
		cancel()
		defer func() {
			_, err := admin.Exec("drop account " + snapshotPublicationSubscriber)
			require.NoError(t, err)
		}()
		// Scenarios are independent: each runs even if an earlier one failed.
		t.Run("TestSnapshotDatabasePublicationReplayBoundaries", func(t *testing.T) {
			testSnapshotDatabasePublicationReplayBoundaries(t, c, snapshotPublicationSubscriber)
		})
		t.Run("TestSnapshotEmptyPublicationTablesRestore", func(t *testing.T) {
			testSnapshotEmptyPublicationTablesRestore(t, c, snapshotPublicationSubscriber)
		})
		t.Run("TestSnapshotPublicationSkipsExternalTables", func(t *testing.T) {
			testSnapshotPublicationSkipsExternalTables(t, c, snapshotPublicationSubscriber)
		})
	})
}

// openSnapshotPublicationTenant opens a fresh session pool for a tenant
// admin. Scenarios never share a pool, so no session variable snapshot taken
// by one scenario reaches another.
func openSnapshotPublicationTenant(t *testing.T, c Cluster, account string) *sql.DB {
	t.Helper()
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("%s#admin:111@tcp(127.0.0.1:%d)/", account, cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	return db
}

func testSnapshotDatabasePublicationReplayBoundaries(t *testing.T, c Cluster, subAccount string) {
	admin := openIcebergTestDB(t, c)
	defer admin.Close()
	// View definitions below use the selected database for unqualified
	// dependencies; keep USE and CREATE/ALTER on the same session.
	admin.SetMaxOpenConns(1)
	subscriber := openSnapshotPublicationTenant(t, c, subAccount)
	defer subscriber.Close()
	for _, tc := range []struct {
		name, comment, database, publication, table    string
		externalFK                                     bool
		explicitTables                                 bool
		emptyAccounts                                  bool
		viewScope, privateViewSource, invalidViewScope bool
		caseSensitive, caseCollision                   bool
	}{
		{name: "quoted_database_publication_and_comment", comment: `owner's C:\new\table\`, database: "review-db", publication: "review-pub"},
		{name: "external_fk", comment: "live publication", externalFK: true},
		{name: "quoted_identifiers", database: "review-db", publication: "review-pub", table: "review-items", explicitTables: true},
		{name: "empty_accounts", comment: "owner's empty authorization", emptyAccounts: true},
		{name: "empty_quoted_tables", database: "review-empty-db", publication: "review-empty-pub", table: "review-items", explicitTables: true, emptyAccounts: true},
		{name: "complete_view_scope", explicitTables: true, viewScope: true},
		{name: "private_view_source", explicitTables: true, viewScope: true, privateViewSource: true},
		{name: "invalid_view_scope", explicitTables: true, viewScope: true, invalidViewScope: true},
		{name: "case_sensitive_noncollision", table: "PublishedT", explicitTables: true, caseSensitive: true},
		{name: "case_sensitive_collision", table: "PublishedT", explicitTables: true, caseSensitive: true, caseCollision: true},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			if tc.caseSensitive {
				for _, pool := range []*sql.DB{admin, subscriber} {
					var savedMode int64
					require.NoError(t, pool.QueryRowContext(ctx, "select @@global.lower_case_table_names").Scan(&savedMode))
					defer func() {
						cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
						defer cancel()
						_, err := pool.ExecContext(cleanupCtx, fmt.Sprintf("set global lower_case_table_names = %d", savedMode))
						require.NoError(t, err)
					}()
					_, err := pool.ExecContext(ctx, "set global lower_case_table_names = 0")
					require.NoError(t, err)
					// Variables are tenant-scoped and existing sessions retain
					// their initial snapshot. Reconnect both tenants' sessions.
					pool.SetMaxIdleConns(0)
					pool.SetMaxIdleConns(2)
					var sessionMode int64
					require.NoError(t, pool.QueryRowContext(ctx, "select @@lower_case_table_names").Scan(&sessionMode))
					require.Zero(t, sessionMode)
				}
			}
			dbName, pubName, tableName := tc.database, tc.publication, tc.table
			if dbName == "" {
				dbName = "pub_replay_" + tc.name
			}
			if pubName == "" {
				pubName = "pub_replay_pub"
			}
			if tableName == "" {
				tableName = "parent_t"
			}
			db, publication, table := sqlquote.Ident(dbName), sqlquote.Ident(pubName), sqlquote.Ident(tableName)
			external, snapshot := "pub_replay_external", "pub_replay_snapshot"
			exec := func(query string) {
				t.Helper()
				_, err := admin.ExecContext(ctx, query)
				require.NoError(t, err, query)
			}
			exec("create database " + db)
			defer func() {
				if tc.viewScope {
					_, err := admin.Exec("use mo_catalog")
					require.NoError(t, err)
				}
				for _, name := range []string{"subscribed", "denied_sub", "granted_sub"} {
					_, err := subscriber.Exec("drop database if exists " + name)
					require.NoError(t, err)
				}
				for _, query := range []string{"drop snapshot if exists " + snapshot, "drop publication if exists " + publication,
					"drop database if exists " + external, "drop database if exists " + db} {
					_, err := admin.ExecContext(context.Background(), query)
					require.NoError(t, err, query)
				}
			}()
			exec("create table " + db + "." + table + "(id int primary key)")
			exec("insert into " + db + "." + table + " values(1)")
			if tc.caseCollision {
				exec("create table " + db + ".publishedt(id int primary key)")
				exec("insert into " + db + ".publishedt values(901)")
			}
			publishOptions := " account all"
			if tc.emptyAccounts {
				publishOptions = " account " + subAccount
			}
			if tc.explicitTables {
				exec("create table " + db + ".`other-items`(id int primary key)")
				exec("insert into " + db + ".`other-items` values(1)")
				publishOptions = " table " + table + ",`other-items` account " + subAccount
			}
			if tc.viewScope {
				exec("use " + db)
				exec("create view scope_v as select id from " + table)
				publishOptions = " table " + table + ",`other-items`,scope_v account " + subAccount
			}
			exec("create publication " + publication + " database " + db + publishOptions + " comment " + sqlquote.String(tc.comment))
			_, err := subscriber.ExecContext(ctx, "create database subscribed from sys publication "+publication)
			require.NoError(t, err)
			if tc.caseCollision {
				var privateValue int
				require.NoError(t, admin.QueryRowContext(ctx, "select id from "+db+".publishedt").Scan(&privateValue))
				require.Equal(t, 901, privateValue, "the private table exists at the publisher")
				require.ErrorContains(t, subscriber.QueryRowContext(ctx, "select id from subscribed.publishedt").Scan(&privateValue),
					`table "publishedt" does not exist`, "the case-distinct private table must be hidden before restore")
			}
			if tc.emptyAccounts {
				exec("alter publication " + publication + " account drop " + subAccount)
				var accounts string
				require.NoError(t, admin.QueryRowContext(ctx, "select account_list from mo_catalog.mo_pubs where pub_name="+sqlquote.String(pubName)).Scan(&accounts))
				require.Empty(t, accounts, "supported ACCOUNT DROP must produce a zero-authorization snapshot")
			}
			if tc.externalFK {
				exec("create database " + external)
				exec("create table " + external + ".child_t(id int primary key,parent_id int,foreign key(parent_id) references " + db + ".parent_t(id))")
				exec("insert into " + external + ".child_t values(1,1)")
			}
			if tc.privateViewSource || tc.invalidViewScope {
				exec("create table private_t(id int primary key)")
				exec("insert into private_t values(7)")
				source := "private_t"
				if tc.invalidViewScope {
					// Valid in the publisher database, but not a supported
					// reference in a published view. Replay must reject atomically.
					source = db + "." + source
				}
				exec("alter view scope_v as select id from " + source)
			}
			exec("create snapshot " + snapshot + " for database " + db)
			exec("insert into " + db + "." + table + " values(2)")
			if tc.explicitTables {
				exec("insert into " + db + ".`other-items` values(2)")
			}
			if tc.emptyAccounts {
				// The live publication is authorized again; restore must
				// recover the snapshot's empty set, not preserve this grant.
				exec("alter publication " + publication + " account add " + subAccount)
				var liveRows int
				require.NoError(t, subscriber.QueryRowContext(ctx, "select count(*) from subscribed."+table).Scan(&liveRows))
				require.Equal(t, 2, liveRows)
			}
			wantComment := tc.comment
			if tc.externalFK {
				wantComment += " changed after snapshot"
				exec("alter publication " + publication + " comment " + sqlquote.String(wantComment))
			}
			for range 2 {
				restoreSQL := fmt.Sprintf("restore database %s{snapshot='%s'}", db, snapshot)
				if tc.invalidViewScope {
					_, err := admin.ExecContext(ctx, restoreSQL)
					require.ErrorContains(t, err, "with a qualified name, which its subscriber accounts cannot resolve")
					var rows int
					require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+db+"."+table).Scan(&rows))
					require.Equal(t, 2, rows, "scope rejection must roll back restored data")
					var tables string
					require.NoError(t, admin.QueryRowContext(ctx, "select table_list from mo_catalog.mo_pubs where pub_name="+sqlquote.String(pubName)).Scan(&tables))
					require.ElementsMatch(t, []string{tableName, "other-items", "scope_v"}, strings.Split(tables, ","))
					continue
				}
				_, err := admin.ExecContext(ctx, restoreSQL)
				if tc.externalFK {
					require.ErrorContains(t, err, "not supported: can not restore database '"+dbName+"' referenced by a foreign key constraint from another database")
					var parentIDs, childKeys string
					require.NoError(t, admin.QueryRowContext(ctx, "select group_concat(id order by id) from "+db+"."+table).Scan(&parentIDs))
					require.Equal(t, "1,2", parentIDs)
					require.NoError(t, admin.QueryRowContext(ctx, "select group_concat(concat(id, ':', parent_id) order by id) from "+external+".child_t").Scan(&childKeys))
					require.Equal(t, "1:1", childKeys)
				} else {
					require.NoError(t, err, restoreSQL)
					var rows int
					require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+db+"."+table).Scan(&rows))
					require.Equal(t, 1, rows)
				}
				if tc.caseCollision {
					var privateValue int
					require.NoError(t, admin.QueryRowContext(ctx, "select id from "+db+".publishedt").Scan(&privateValue))
					require.Equal(t, 901, privateValue, "private table data remains distinct")
					require.ErrorContains(t, subscriber.QueryRowContext(ctx, "select id from subscribed.publishedt").Scan(&privateValue),
						`table "publishedt" does not exist`, "restore must not grant the lowercase private table")
				}
				var subscribedRows int
				if tc.emptyAccounts {
					require.ErrorContains(t, subscriber.QueryRowContext(ctx, "select count(*) from subscribed."+table).Scan(&subscribedRows), "not allowed", "existing subscriber must lose authorization")
					_, err := subscriber.ExecContext(ctx, "create database denied_sub from sys publication "+publication)
					require.ErrorContains(t, err, "not allowed", "an empty authorization set must not allow a new subscription")
				} else if tc.externalFK {
					var parentIDs string
					require.NoError(t, subscriber.QueryRowContext(ctx, "select group_concat(id order by id) from subscribed."+table).Scan(&parentIDs))
					require.Equal(t, "1,2", parentIDs)
				} else {
					require.NoError(t, subscriber.QueryRowContext(ctx, "select count(*) from subscribed."+table).Scan(&subscribedRows))
					require.Equal(t, 1, subscribedRows)
					if tc.explicitTables {
						require.NoError(t, subscriber.QueryRowContext(ctx, "select count(*) from subscribed.`other-items`").Scan(&subscribedRows))
						require.Equal(t, 1, subscribedRows)
					}
					if tc.viewScope {
						var viewID int
						require.NoError(t, subscriber.QueryRowContext(ctx, "select id from subscribed.scope_v").Scan(&viewID))
						if tc.privateViewSource {
							require.Equal(t, 7, viewID)
						} else {
							require.Equal(t, 1, viewID)
						}
					}
				}
				func() {
					var restoredDB, restoredTables, restoredAccounts, comment string
					result, err := admin.QueryContext(ctx, "select database_name,table_list,account_list,comment from mo_catalog.mo_pubs where pub_name="+sqlquote.String(pubName))
					require.NoError(t, err)
					defer func() { require.NoError(t, result.Close()) }()
					require.True(t, result.Next())
					require.NoError(t, result.Scan(&restoredDB, &restoredTables, &restoredAccounts, &comment))
					require.Equal(t, dbName, restoredDB)
					if tc.explicitTables {
						wantTables := []string{tableName, "other-items"}
						if tc.viewScope {
							wantTables = append(wantTables, "scope_v")
						}
						require.ElementsMatch(t, wantTables, strings.Split(restoredTables, ","))
					} else {
						require.Equal(t, "*", restoredTables)
					}
					if tc.emptyAccounts {
						require.Empty(t, restoredAccounts)
					} else if tc.explicitTables {
						require.Equal(t, subAccount, restoredAccounts)
					} else {
						require.Equal(t, "all", restoredAccounts)
					}
					require.Equal(t, wantComment, comment)
					require.False(t, result.Next(), "exactly one publication must survive repeated restore")
					require.NoError(t, result.Err())
					require.NoError(t, result.Close())
				}()
			}
			if tc.emptyAccounts {
				exec("alter publication " + publication + " account add " + subAccount)
				var rows int
				require.NoError(t, subscriber.QueryRowContext(ctx, "select count(*) from subscribed."+table).Scan(&rows))
				require.Equal(t, 1, rows)
				_, err := subscriber.ExecContext(ctx, "drop database subscribed")
				require.NoError(t, err)
				_, err = subscriber.ExecContext(ctx, "create database granted_sub from sys publication "+publication)
				require.NoError(t, err)
				require.NoError(t, subscriber.QueryRowContext(ctx, "select count(*) from granted_sub."+table).Scan(&rows))
				require.Equal(t, 1, rows)
			}
		}) {
			// A failed scenario may leave shared catalog state behind.
			return
		}
	}
}

func testSnapshotEmptyPublicationTablesRestore(t *testing.T, c Cluster, subAccount string) {
	admin := openIcebergTestDB(t, c)
	defer admin.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	exec := func(t *testing.T, query string) {
		t.Helper()
		_, err := admin.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	cleanup := func(conn *sql.DB, query string, timeout time.Duration) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if _, err := conn.ExecContext(ctx, query); err != nil {
			t.Errorf("cleanup %q: %v", query, err)
		}
	}
	sub := openSnapshotPublicationTenant(t, c, subAccount)
	defer sub.Close()

	const db, snap = "`empty-tables`", "empty_tables_snapshot"
	exec(t, "create database "+db)
	defer cleanup(admin, "drop database "+db, 30*time.Second)
	exec(t, "create table "+db+".`private-t`(id int primary key)")
	exec(t, "insert into "+db+".`private-t` values(1)")
	exec(t, "create table "+db+".`published-t`(id int primary key)")

	cases := []struct{ name, grant, wantGrant string }{
		{"all", "all", "all"},
		{"named", subAccount, subAccount},
		{"empty", subAccount, ""},
	}
	// Restore operates on the database. Keep a distinct publication and
	// live subscription for each grant policy around the same snapshot.
	for _, tc := range cases {
		pub := sqlquote.Ident("empty-tables-" + tc.name)
		alias := "empty_tables_" + tc.name
		exec(t, "create publication "+pub+" database "+db+" table `published-t` account "+tc.grant+" comment 'owner''s zero tables'")
		defer cleanup(admin, "drop publication if exists "+pub, 30*time.Second)
		_, err := sub.ExecContext(ctx, "create database "+alias+" from sys publication "+pub)
		require.NoError(t, err)
		defer cleanup(sub, "drop database if exists "+alias, 30*time.Second)
	}
	exec(t, "drop table "+db+".`published-t`")
	exec(t, "alter publication `empty-tables-empty` account drop "+subAccount)
	assertSelection := func(t *testing.T, name, wantGrant string) {
		t.Helper()
		var all bool
		var tables, grants, comment string
		require.NoError(t, admin.QueryRowContext(ctx, "select all_table,table_list,account_list,comment from mo_catalog.mo_pubs where pub_name=?", name).Scan(&all, &tables, &grants, &comment))
		require.False(t, all)
		require.Empty(t, tables)
		require.Equal(t, wantGrant, grants)
		require.Equal(t, "owner's zero tables", comment)
	}
	for _, tc := range cases {
		assertSelection(t, "empty-tables-"+tc.name, tc.wantGrant)
	}
	exec(t, "create snapshot "+snap+" for database "+db)
	defer cleanup(admin, "drop snapshot "+snap, 30*time.Second)
	exec(t, "insert into "+db+".`private-t` values(2)")

	assertDenied := func(name, grant, table string) {
		t.Helper()
		_, err := sub.ExecContext(ctx, "select * from empty_tables_"+name+"."+sqlquote.Ident(table))
		want := table
		if grant == "" {
			want = "not allowed"
		}
		require.ErrorContains(t, err, want, "subscription %s, table %s", name, table)
	}
	for round := range 2 {
		t.Logf("database restore %d", round+1)
		exec(t, "restore database "+db+"{snapshot='"+snap+"'}")
		var rows int
		require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+db+".`private-t`").Scan(&rows))
		require.Equal(t, 1, rows)
		for _, tc := range cases {
			name := "empty-tables-" + tc.name
			assertSelection(t, name, tc.wantGrant)
			var alias, pubTables string
			require.NoError(t, admin.QueryRowContext(ctx, "select sub_name,pub_tables from mo_catalog.mo_subs where pub_name=? and sub_account_name=?", name, subAccount).Scan(&alias, &pubTables))
			require.Equal(t, "empty_tables_"+tc.name, alias, "subscription alias must retain its original publication")
			require.Empty(t, pubTables, "subscription %s must retain zero tables", name)
			assertDenied(tc.name, tc.wantGrant, "private-t")
		}
		// Reusing the former name must neither widen the selection to
		// ALL nor revive access through any of the subscription aliases.
		exec(t, "create table "+db+".`published-t`(id int primary key)")
		for _, tc := range cases {
			assertDenied(tc.name, tc.wantGrant, "published-t")
		}
	}
}

func testSnapshotPublicationSkipsExternalTables(t *testing.T, c Cluster, subAccount string) {
	admin := openIcebergTestDB(t, c)
	defer admin.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	mustExec := func(query string) {
		t.Helper()
		_, err := admin.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	mustExec("create account external_pub_owner admin_name 'admin' identified by '111'")
	cancel()
	defer func() {
		_, err := admin.Exec("drop account external_pub_owner")
		require.NoError(t, err)
	}()
	owner, sub := openSnapshotPublicationTenant(t, c, "external_pub_owner"), openSnapshotPublicationTenant(t, c, subAccount)
	owner.SetMaxOpenConns(1)
	defer owner.Close()
	defer sub.Close()
	type publicationCase struct {
		name, selection, want string
	}
	for _, fixture := range []struct {
		name           string
		unservableView bool
		publications   []publicationCase
	}{
		{name: "no_publication"},
		{name: "external_tables", publications: []publicationCase{
			{name: "all_tables", selection: "*", want: "*"},
			{name: "ordinary", selection: "base_t", want: "base_t"},
			{name: "external_only", selection: "`ext-t`"},
			{name: "mixed", selection: "base_t,`ext-t`", want: "base_t"},
		}},
		{name: "unservable_no_publication", unservableView: true},
		{name: "unservable_view", unservableView: true, publications: []publicationCase{
			{name: "unservable_all_tables", selection: "*", want: "*"},
			{name: "unservable_explicit", selection: "base_t,v_ft", want: "base_t"},
		}},
	} {
		if !t.Run(fixture.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			exec := func(query string) {
				t.Helper()
				_, err := owner.ExecContext(ctx, query)
				require.NoError(t, err, query)
			}
			const db, snap = "external_pub_db", "external_pub_snapshot"
			publicationName := func(tc publicationCase) string { return "external_pub_" + tc.name }
			aliasName := func(tc publicationCase) string { return "external_pub_subscription_" + tc.name }
			exec("create database " + db)
			defer func() {
				cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancelCleanup()
				cleanup := func(client *sql.DB, query string) {
					t.Helper()
					if _, err := client.ExecContext(cleanupCtx, query); err != nil {
						t.Errorf("cleanup %s: %v", query, err)
					}
				}
				for _, tc := range fixture.publications {
					cleanup(sub, "drop database if exists "+aliasName(tc))
					cleanup(owner, "drop publication if exists "+publicationName(tc))
				}
				cleanup(owner, "drop snapshot if exists "+snap)
				cleanup(owner, "drop database if exists "+db)
			}()
			exec("create table " + db + ".base_t(id int primary key, body text)")
			exec("insert into " + db + ".base_t(id) values(1)")
			exec("create external table " + db + ".`ext-t`(id int) infile{'filepath'='/unused-publication-test.csv','format'='csv'}")
			if fixture.unservableView {
				exec("use " + db)
				exec("create fulltext index ft_body on " + db + ".base_t(body)")
				exec("create view " + db + ".v_ft as select id from base_t where match(body) against('hello')")
			}
			for _, tc := range fixture.publications {
				selection := ""
				if tc.selection != "*" {
					selection = " table " + tc.selection
				}
				pub := publicationName(tc)
				exec("create publication " + pub + " database " + db + selection + " account " + subAccount + " comment 'external selection'")
				_, err := sub.ExecContext(ctx, "create database "+aliasName(tc)+" from external_pub_owner publication "+pub)
				require.NoError(t, err)
			}
			level := "database " + db
			if fixture.unservableView {
				exec("drop index ft_body on " + db + ".base_t")
			}
			exec("create snapshot " + snap + " for " + level)
			exec("insert into " + db + ".base_t(id) values(2)")
			for range 2 {
				exec("restore " + level + "{snapshot='" + snap + "'}")
				var rows int
				require.NoError(t, owner.QueryRowContext(ctx, "select count(*) from "+db+".base_t").Scan(&rows))
				require.Equal(t, 1, rows, "skipping an external table must not roll back the ordinary table restore")
				require.NoError(t, owner.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where reldatabase=? and relname='ext-t'", db).Scan(&rows))
				require.Zero(t, rows)
				if fixture.unservableView {
					require.NoError(t, owner.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where reldatabase=? and relname='v_ft'", db).Scan(&rows))
					require.Zero(t, rows, "restore deliberately omits the unservable FULLTEXT view")
				}
				for _, tc := range fixture.publications {
					pub, alias := publicationName(tc), aliasName(tc)
					var all bool
					var tables, grants, comment string
					require.NoError(t, admin.QueryRowContext(ctx, "select all_table,table_list,account_list,comment from mo_catalog.mo_pubs where account_name='external_pub_owner' and pub_name=?", pub).Scan(&all, &tables, &grants, &comment))
					require.Equal(t, tc.want == "*", all, tc.name)
					require.Equal(t, tc.want, tables, tc.name)
					require.Equal(t, subAccount, grants, tc.name)
					require.Equal(t, "external selection", comment, tc.name)
					var actualAlias, pubTables string
					require.NoError(t, admin.QueryRowContext(ctx, "select sub_name,pub_tables from mo_catalog.mo_subs where pub_account_name='external_pub_owner' and pub_name=? and sub_account_name=?", pub, subAccount).Scan(&actualAlias, &pubTables))
					require.Equal(t, alias, actualAlias, tc.name)
					require.Equal(t, tc.want, pubTables, tc.name)
					if tc.want != "" {
						require.NoError(t, sub.QueryRowContext(ctx, "select count(*) from "+alias+".base_t").Scan(&rows))
						require.Equal(t, 1, rows, tc.name)
					} else {
						_, err := sub.ExecContext(ctx, "select * from "+alias+".base_t")
						require.ErrorContains(t, err, "base_t", "external-only selection must not widen to ALL")
					}
				}
				if len(fixture.publications) == 0 {
					continue
				}
				exec("create table " + db + ".`ext-t`(id int primary key)")
				if fixture.unservableView {
					exec("use " + db)
					exec("create view " + db + ".v_ft as select id from base_t")
				}
				for _, tc := range fixture.publications {
					if tc.want == "*" {
						continue
					}
					alias := aliasName(tc)
					_, err := sub.ExecContext(ctx, "select * from "+alias+".`ext-t`")
					require.ErrorContains(t, err, "ext-t", "%s must not revive access to an excluded name", tc.name)
					if fixture.unservableView {
						_, err := sub.ExecContext(ctx, "select * from "+alias+".v_ft")
						require.ErrorContains(t, err, "v_ft", "%s must not revive access to an omitted view name", tc.name)
					}
				}
			}
		}) {
			// A failed scenario may leave shared catalog state behind.
			return
		}
	}
}
