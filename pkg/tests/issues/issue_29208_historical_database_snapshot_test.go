// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issues

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue29208HistoricalSnapshotKeepsLineage(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn0 := testutils.RequireCN(t, cluster, 0)
		cn1 := testutils.RequireCN(t, cluster, 1)
		sys := openIssue277xxDB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		for _, tc := range []struct {
			name, scope string
			explicit    bool
		}{
			{"explicit", "database", true},
			{"autocommit", "database", false},
			{"account", "account", false},
			{"cluster", "cluster", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				root := sys
				var worker *sql.DB
				if tc.explicit || tc.scope == "account" {
					account := "issue29208_historical_" + tc.name
					issue29208CreateAccount(t, ctx, sys, account)
					issue29208Visible(t, cn0, cn0)
					root = issue29208OpenTenant(t, account, cn0)
					worker = issue29208OpenTenant(t, account, cn1)
				} else {
					worker = openIssue277xxDB(t, cn1.GetServiceConfig().CN.Frontend.Port)
					defer worker.Close()
				}
				base := "issue29208_base_" + tc.name
				history := "issue29208_history_" + tc.name
				recovered := "issue29208_recovered_" + tc.name
				snapshot := "issue29208_only_history_" + tc.name
				testutils.RequireExec(t, ctx, root, "create database "+base)
				defer issue29208Cleanup(t, root, "drop database "+base)
				testutils.RequireExec(t, ctx, root, "create database "+history)
				testutils.RequireExec(t, ctx, root, "create table "+base+".source(id int primary key, v int)")
				testutils.RequireExec(t, ctx, root, "insert into "+base+".source values (1,7)")
				testutils.RequireExec(t, ctx, root, "data branch create table "+history+".prior from "+base+".source")
				testutils.RequireExec(t, ctx, root, "update "+history+".prior set v=8 where id=1")
				if !tc.explicit {
					// The snapshot will be younger than this generation, but its
					// branch still needs the earlier edge to reach the fork.
					testutils.RequireExec(t, ctx, root, "alter table "+base+".source modify column v int default 10, algorithm=copy")
				}
				scope := tc.scope
				if scope == "database" {
					scope += " " + history
				}
				testutils.RequireExec(t, ctx, root, "create snapshot "+snapshot+" for "+scope)
				defer issue29208Cleanup(t, root, "drop snapshot if exists "+snapshot)
				testutils.RequireExec(t, ctx, root, "drop database "+history)
				testutils.RequireExec(t, ctx, root, "insert into "+base+".source values (2,9)")
				issue29208Visible(t, cn0, cn1)

				alter := "/* cloud_nonuser */ alter table " + base + ".source modify column v int default 11, algorithm=copy"
				if tc.explicit {
					txn, err := worker.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer txn.Rollback()
					testutils.RequireExec(t, ctx, txn, alter)
					require.NoError(t, txn.Commit())
				} else {
					testutils.RequireExec(t, ctx, worker, alter)
				}
				issue29208Visible(t, cn1, cn0)

				// Dropping an independent snapshot runs lineage compaction while
				// the named snapshot is the sole historical owner.
				testutils.RequireExec(t, ctx, root, "create table "+base+".control(id int primary key)")
				control := "issue29208_control_" + tc.name
				testutils.RequireExec(t, ctx, root, "create snapshot "+control+" for table "+base+" control")
				testutils.RequireExec(t, ctx, root, "drop snapshot "+control)

				testutils.RequireExec(t, ctx, root,
					"data branch create database "+recovered+" from "+history+" {snapshot='"+snapshot+"'}")
				defer issue29208Cleanup(t, root, "drop database if exists "+recovered)
				testutils.RequireExec(t, ctx, root, "data branch diff "+recovered+".prior against "+base+".source output count")
				testutils.RequireExec(t, ctx, root, "data branch merge "+recovered+".prior into "+base+".source")
				for _, row := range []struct{ id, value int }{{1, 8}, {2, 9}} {
					var value int
					require.NoError(t, root.QueryRowContext(ctx, "select v from "+base+".source where id=?", row.id).Scan(&value))
					require.Equal(t, row.value, value)
				}
				var replacementID uint64
				require.NoError(t, root.QueryRowContext(ctx,
					"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='source'", base).Scan(&replacementID))
				testutils.RequireExec(t, ctx, root, "drop database "+recovered)
				if tc.scope != "database" {
					// This later cut still covers the account or cluster,
					// but the retired branch is no longer visible in it.
					later := snapshot + "_after_drop"
					testutils.RequireExec(t, ctx, root, "create snapshot "+later+" for "+tc.scope)
					defer issue29208Cleanup(t, root, "drop snapshot "+later)
				}
				testutils.RequireExec(t, ctx, root, "drop snapshot "+snapshot)
				var name string
				require.ErrorIs(t, sys.QueryRowContext(ctx,
					"select sname from mo_catalog.mo_snapshots where sname=?", databranchutils.BranchSnapshotName(replacementID)).Scan(&name), sql.ErrNoRows)
			})
		}
	})
}

func TestIssue29208CopyAlterMatchesTableSnapshotIdentity(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn := testutils.RequireCN(t, cluster, 0)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		const name = "issue29208_table_identity"
		testutils.RequireExec(t, ctx, db, "create database "+name)
		defer issue29208Cleanup(t, db, "drop database "+name)

		for _, recreated := range []bool{false, true} {
			table := "same_lineage"
			if recreated {
				table = "recreated"
			}
			t.Run(table, func(t *testing.T) {
				relation := name + "." + table
				snapshot := "issue29208_identity_" + table
				create := "create table " + relation + "(id int primary key, v int)"
				testutils.RequireExec(t, ctx, db, create)
				testutils.RequireExec(t, ctx, db, "insert into "+relation+" values(1,7)")
				testutils.RequireExec(t, ctx, db, "create snapshot "+snapshot+" for table "+name+" "+table)
				defer issue29208Cleanup(t, db, "drop snapshot "+snapshot)
				if recreated {
					testutils.RequireExec(t, ctx, db, "drop table "+relation)
					testutils.RequireExec(t, ctx, db, create)
					testutils.RequireExec(t, ctx, db, "insert into "+relation+" values(1,9)")
				} else {
					testutils.RequireExec(t, ctx, db, "alter table "+relation+" modify column v int default 9, algorithm=copy")
					newTable := table + "_renamed"
					testutils.RequireExec(t, ctx, db, "rename table "+relation+" to "+name+"."+newTable)
					relation = name + "." + newTable
				}

				_, err := db.ExecContext(ctx,
					"alter table "+relation+" drop column v, add column v int default 13, algorithm=copy")
				if recreated {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'v'")
				}
				var value int
				require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" where id=1").Scan(&value))
				if recreated {
					require.Equal(t, 13, value)
				} else {
					require.Equal(t, 7, value)
				}
				require.NoError(t, db.QueryRowContext(ctx,
					"select v from "+name+"."+table+" {snapshot='"+snapshot+"'} where id=1").Scan(&value))
				require.Equal(t, 7, value)
			})
		}
	})
}

// A snapshot of the old database must not own a later database with the
// same name, while it must still protect successive COPY generations.
func TestIssue29208CopyAlterMatchesDatabaseSnapshotIdentity(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn := testutils.RequireCN(t, cluster, 0)
		sys := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		const account = "issue29208_database_owner"
		testutils.RequireExec(t, ctx, sys, "create account "+account+" admin_name 'admin' identified by '111'")
		t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account "+account) })
		db := issue29208OpenTenant(t, account, cn)
		const database = "issue29208_database_identity"
		const relation = database + ".items"
		const snapshot = "issue29208_old_database"
		const create = "create table " + relation + "(id int primary key, v int)"
		const replace = "alter table " + relation + " drop column v, add column v int default 13, algorithm=copy"
		testutils.RequireExec(t, ctx, db, "create database "+database)
		defer issue29208Cleanup(t, db, "drop database if exists "+database)
		testutils.RequireExec(t, ctx, db, create)
		testutils.RequireExec(t, ctx, db, "insert into "+relation+" values (1,7)")
		testutils.RequireExec(t, ctx, db, "create snapshot "+snapshot+" for database "+database)
		defer issue29208Cleanup(t, db, "drop snapshot "+snapshot)
		testutils.RequireExec(t, ctx, db, "alter table "+relation+" modify column v int default 9, algorithm=copy")
		_, err := db.ExecContext(ctx, replace)
		require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'v'")

		testutils.RequireExec(t, ctx, db, "drop database "+database)
		testutils.RequireExec(t, ctx, db, "create database "+database)
		testutils.RequireExec(t, ctx, db, create)
		testutils.RequireExec(t, ctx, db, "insert into "+relation+" values (1,11)")
		testutils.RequireExec(t, ctx, db, replace)

		var value int
		require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" where id=1").Scan(&value))
		require.Equal(t, 13, value)
		require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" {snapshot='"+snapshot+"'} where id=1").Scan(&value))
		require.Equal(t, 7, value)
	})
}

func TestIssue29208CopyAlterChecksSnapshotTableMembership(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn := testutils.RequireCN(t, cluster, 0)
		sys := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const account = "issue29208_snapshot_membership"
		testutils.RequireExec(t, ctx, sys, "create account "+account+" admin_name 'admin' identified by '111'")
		t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account "+account) })
		tenant := issue29208OpenTenant(t, account, cn)

		for _, scope := range []string{"database", "account", "cluster"} {
			t.Run(scope, func(t *testing.T) {
				db := tenant
				if scope == "cluster" {
					db = sys
				}
				database := "issue29208_membership_" + scope
				snapshot := "issue29208_cut_" + scope
				original := database + ".items"
				late := database + ".later"
				create := func(relation string) {
					t.Helper()
					testutils.RequireExec(t, ctx, db, "create table "+relation+"(id int primary key, v int)")
					testutils.RequireExec(t, ctx, db, "insert into "+relation+" values (1,7)")
				}
				replace := func(relation string) string {
					return "alter table " + relation + " drop column v, add column v int default 13, algorithm=copy"
				}
				assertValue := func(relation string, want int) {
					t.Helper()
					var value int
					require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" where id=1").Scan(&value))
					require.Equal(t, want, value)
				}
				testutils.RequireExec(t, ctx, db, "create database "+database)
				defer issue29208Cleanup(t, db, "drop database if exists "+database)
				create(original)
				target := scope
				if scope == "database" {
					target += " " + database
				}
				testutils.RequireExec(t, ctx, db, "create snapshot "+snapshot+" for "+target)
				defer issue29208Cleanup(t, db, "drop snapshot "+snapshot)
				testutils.RequireExec(t, ctx, db, "alter table "+original+" modify column v int default 9, algorithm=copy")
				_, err := db.ExecContext(ctx, replace(original))
				require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'v'")

				create(late)
				txn, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer txn.Rollback()
				testutils.RequireExec(t, ctx, txn, "/* cloud_nonuser */ "+replace(late))
				require.NoError(t, txn.Commit())
				assertValue(late, 13)

				testutils.RequireExec(t, ctx, db, "drop table "+original)
				create(original)
				testutils.RequireExec(t, ctx, db, replace(original))
				assertValue(original, 13)
				assertValue(original+" {snapshot='"+snapshot+"'}", 7)
			})
		}
	})
}
