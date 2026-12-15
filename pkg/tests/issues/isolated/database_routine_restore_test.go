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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDatabaseRoutineRestore42(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(c *embed.ServiceConfig) { c.CN.Frontend.SkipCheckUser = false })
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx := t.Context()

	open := func(t *testing.T, cnIndex int, user, database string) *sql.DB {
		t.Helper()
		cn, err := cluster.GetCNService(cnIndex)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/%s", user, cn.GetServiceConfig().CN.Frontend.Port, database))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		require.Eventually(t, func() bool { return db.PingContext(ctx) == nil }, time.Minute, 100*time.Millisecond)
		return db
	}
	sys := open(t, 0, "dump", "")
	for _, mode := range []string{"snapshot", "pitr"} {
		t.Run(mode, func(t *testing.T) {
			exec := func(db *sql.DB, statements ...string) {
				t.Helper()
				for _, query := range statements {
					_, err := db.ExecContext(ctx, query)
					require.NoError(t, err, query)
				}
			}
			check := func(db *sql.DB, query string, want string) {
				t.Helper()
				var got string
				require.NoError(t, db.QueryRowContext(ctx, query).Scan(&got), query)
				require.Equal(t, want, got, query)
			}
			account, outsideAccount := "rr42_"+mode, "rr42_"+mode+"_other"
			exec(sys, "create account "+account+" admin_name 'root' identified by '111'",
				"create account "+outsideAccount+" admin_name 'root' identified by '111'")
			writer := open(t, 0, account+"#root#accountadmin", "")
			other := open(t, 1, outsideAccount+"#root#accountadmin", "")
			exec(writer,
				"create database routines",
				"create database otherdb",
				"create procedure otherdb.p() 'begin select 70 as id; end'",
				"create function otherdb.f_control() returns int language sql as '70'",
				"create table routines.t(id int primary key)",
				"insert into routines.t values (1)",
				"create procedure routines.p() 'begin select id from routines.t; end'",
				"create function routines.f() returns int language sql as 'select id from t limit 1'",
			)
			exec(other, "create database routines", "create procedure routines.p() 'begin select 80 as id; end'",
				"create function routines.f() returns int language sql as '80'")
			otherDB := open(t, 1, account+"#root#accountadmin", "otherdb")
			otherTenantDB := open(t, 1, outsideAccount+"#root#accountadmin", "routines")
			recovery := "restore database routines{snapshot='recover_routines'}"
			if mode == "snapshot" {
				exec(writer, "create snapshot recover_routines for database routines")
			} else {
				exec(writer, "create pitr recover_routines for database routines range 1 'h'")
				time.Sleep(time.Second)
				var point string
				require.NoError(t, writer.QueryRowContext(ctx, "select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s')").Scan(&point))
				time.Sleep(time.Second)
				recovery = "restore database routines from pitr recover_routines '" + point + "'"
			}
			exec(writer, "drop procedure routines.p", "drop function routines.f()",
				"create procedure routines.p_after() 'begin select 99 as id; end'",
				"create function routines.f_after() returns int language sql as 'select 99'",
				"update routines.t set id = 2")
			reader := open(t, 1, account+"#root#accountadmin", "")
			check(reader, "select id from routines.t", "2")
			check(reader, "call routines.p_after()", "99")

			fault.Enable()
			defer fault.Disable()
			require.NoError(t, fault.AddFaultPoint(ctx, "restore-after-database-routines", ":::", "echo", 0, "routines", false))
			_, err := writer.ExecContext(ctx, recovery)
			require.ErrorContains(t, err, "injected failure after database routine restore")
			_, err = fault.RemoveFaultPoint(ctx, "restore-after-database-routines")
			require.NoError(t, err)
			checkRollback := func() {
				check(reader, "select id from routines.t", "2")
				check(reader, "call routines.p_after()", "99")
				check(reader, "select name from mo_catalog.mo_user_defined_function where db = 'routines'", "f_after")
			}
			checkRollback()
			killDatabaseRoutineRestore42(t, ctx, writer, recovery, "restore-after-database-routines")
			checkRollback()

			for range 2 {
				exec(writer, recovery)
				check(reader, "select id from routines.t", "1")
				check(reader, "call routines.p()", "1")
				check(reader, "select name from mo_catalog.mo_stored_procedure where db = 'routines'", "p")
				check(reader, "select name from mo_catalog.mo_user_defined_function where db = 'routines'", "f")
				check(reader, "call otherdb.p()", "70")
				check(other, "call routines.p()", "80")
				check(otherDB, "select f_control()", "70")
				check(otherTenantDB, "select f()", "80")
			}
			routineReader := open(t, 1, account+"#root#accountadmin", "routines")
			check(routineReader, "select f()", "1")
		})
	}
}

func TestDatabaseRoutineRestore42AcrossGrantCatalogGC(t *testing.T) {
	dataPath := t.TempDir()
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithDataPath(dataPath), embed.WithPreStart(func(op embed.ServiceOperator) {
		switch op.ServiceType() {
		case metadata.ServiceType_CN:
			op.Adjust(func(c *embed.ServiceConfig) { c.CN.Frontend.SkipCheckUser = false })
		case metadata.ServiceType_TN:
			op.Adjust(func(c *embed.ServiceConfig) {
				tn := c.TN_please_use_getTNServiceConfig
				if tn == nil {
					tn = c.TNCompatible
				}
				tn.GCCfg.ScanGCInterval.Duration = 2 * time.Second
				tn.GCCfg.GCTTL.Duration = time.Millisecond
				tn.GCCfg.GCInMemoryTTL.Duration = time.Millisecond
				tn.Ckp.IncrementalInterval.Duration = 2 * time.Second
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx := t.Context()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	open := func(user string) *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		require.Eventually(t, func() bool { return db.PingContext(ctx) == nil }, time.Minute, 100*time.Millisecond)
		return db
	}
	exec := func(db *sql.DB, statements ...string) {
		t.Helper()
		for _, statement := range statements {
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
	}
	query := func(db *sql.DB, statement string) string {
		t.Helper()
		var result string
		require.NoError(t, db.QueryRowContext(ctx, statement).Scan(&result), statement)
		return result
	}
	objects := func(db *sql.DB, table, column string) []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, fmt.Sprintf("select object_name from metadata_scan('%s','%s') m", table, column))
		require.NoError(t, err)
		defer rows.Close()
		var files []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			files = append(files, filepath.Join(dataPath, "s3", name))
		}
		require.NoError(t, rows.Err())
		require.NotEmpty(t, files, table)
		return files
	}

	sys := open("dump")
	exec(sys, "create account routine_gc admin_name 'admin' identified by '111'")
	tenant := open("routine_gc#admin#accountadmin")
	exec(tenant, "create database routines", "create table routines.t(id int primary key)",
		"insert into routines.t values (1)", "create procedure routines.p() 'begin select id from routines.t; end'",
		"create function routines.f() returns int language sql as 'select id from t limit 1'")
	account := query(sys, "select account_id from mo_catalog.mo_account where account_name = 'routine_gc'")
	const userTable = "select rel_id from mo_catalog.mo_tables where reldatabase = 'mo_catalog' and relname = 'mo_user' and account_id = "
	const grantTable = "select rel_id from mo_catalog.mo_tables where reldatabase = 'mo_catalog' and relname = 'mo_user_grant' and account_id = "
	oldUserID := query(tenant, userTable+account)
	oldGrantID := query(tenant, grantTable+account)
	flushGrants := fmt.Sprintf("select mo_ctl('dn','flush','mo_catalog.mo_user_grant.%s')", account)
	exec(sys, flushGrants)
	oldGrantFiles := objects(tenant, "mo_catalog.mo_user_grant", "user_id")
	exec(tenant, "create snapshot routines_past for database routines",
		"drop procedure routines.p", "drop function routines.f()", "update routines.t set id = 2",
		"create user probe identified by '111'")
	exec(sys, flushGrants)
	catalogID := query(tenant, "select reldatabase_id from mo_catalog.mo_tables where rel_id = "+oldGrantID)
	exec(sys, fmt.Sprintf("select mo_ctl('dn','inspect','merge trigger -t %s.%s --kind l0 --l0-oneshot')", catalogID, oldGrantID))
	require.Eventually(t, func() bool {
		files := objects(tenant, "mo_catalog.mo_user_grant", "user_id")
		for _, file := range oldGrantFiles {
			if slices.Contains(files, file) {
				return false
			}
		}
		return true
	}, 45*time.Second, 200*time.Millisecond, "grant compaction must retire the original objects")
	exec(tenant, "create snapshot routines_rebuild for account routine_gc",
		"restore account routine_gc{snapshot='routines_rebuild'}", "drop snapshot routines_rebuild")
	require.NotEqual(t, oldUserID, query(tenant, userTable+account))
	require.NotEqual(t, oldGrantID, query(tenant, grantTable+account))
	for _, file := range oldGrantFiles {
		require.FileExists(t, file)
	}

	// The database snapshot is now the only recovery point. Observe actual disk
	// reclamation of a newer, unprotected object before checking the old grants.
	exec(sys, "create database routine_gc_probe", "create table routine_gc_probe.t(id int primary key)",
		"insert into routine_gc_probe.t values (1)", "select mo_ctl('dn','flush','routine_gc_probe.t')")
	probeFiles := objects(sys, "routine_gc_probe.t", "id")
	for _, file := range probeFiles {
		require.FileExists(t, file)
	}
	exec(sys, "select mo_ctl('dn','checkpoint','')", "drop table routine_gc_probe.t")
	waitForGC := func(files []string) {
		t.Helper()
		exec(sys, "select mo_ctl('dn','checkpoint','')")
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := sys.ExecContext(ctx, "select mo_ctl('dn','diskcleaner','force_gc')")
			if !assert.NoError(c, err) {
				return
			}
			for _, file := range files {
				assert.NoFileExists(c, file)
			}
		}, 3*time.Minute, 2*time.Second)
	}
	waitForGC(probeFiles)
	for _, file := range oldGrantFiles {
		require.FileExists(t, file)
	}
	require.Equal(t, "2", query(tenant, "select id from routines.t"))
	exec(tenant, "restore database routines{snapshot='routines_past'}")
	require.Equal(t, "1", query(tenant, "select id from routines.t"))
	require.Equal(t, "1", query(tenant, "call routines.p()"))
	conn, err := tenant.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "use routines")
	require.NoError(t, err)
	var restored int
	require.NoError(t, conn.QueryRowContext(ctx, "select f()").Scan(&restored))
	require.Equal(t, 1, restored)
	exec(tenant, "drop snapshot routines_past")
	waitForGC(oldGrantFiles)
}

func killDatabaseRoutineRestore42(t *testing.T, ctx context.Context, writer *sql.DB, restore, barrier string) {
	t.Helper()
	conn, err := writer.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	var connectionID uint64
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))

	queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	waiters := barrier + "-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, barrier, ":::", "wait", 0, "", false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), barrier) }()
	require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, barrier, false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), waiters) }()
	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(queryCtx, restore)
		done <- err
	}()
	require.Eventually(t, func() bool {
		count, _, enabled := fault.TriggerFault(waiters)
		return enabled && count == 1
	}, 10*time.Second, 10*time.Millisecond, "restore stalled before the post-replay barrier")
	_, err = writer.ExecContext(ctx, fmt.Sprintf("kill query %d", connectionID))
	require.NoError(t, err)
	select {
	case err := <-done:
		var sqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &sqlErr)
		// The 4.2 restore background executor returns context cancellation
		// through the generic MySQL error packet.
		require.Equal(t, uint16(moerr.ER_UNKNOWN_ERROR), sqlErr.Number)
		require.ErrorContains(t, err, context.Canceled.Error())
	case <-queryCtx.Done():
		t.Fatal("KILL QUERY did not interrupt routine restore")
	}
}
