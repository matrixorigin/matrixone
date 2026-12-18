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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssue34647RestoreForeignKeyBoundaries(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		open := func(index int) *sql.DB {
			cn, err := c.GetCNService(index)
			require.NoError(t, err)
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			return db
		}
		reader, restorer := open(0), open(1)
		defer reader.Close()
		defer restorer.Close()

		for _, tc := range []struct {
			name    string
			pitr    bool
			childDB string
			newRows bool
			table   bool
		}{
			{name: "snapshot/no_fk"},
			{name: "snapshot/same_db", childDB: "restore_fk_parent"},
			{name: "snapshot/cross_db", childDB: "restore_fk_child"},
			{name: "snapshot/cross_db_new_parent_key", childDB: "restore_fk_child", newRows: true},
			{name: "pitr/no_fk", pitr: true},
			{name: "pitr/same_db", pitr: true, childDB: "restore_fk_parent"},
			{name: "pitr/cross_db", pitr: true, childDB: "restore_fk_child"},
			{name: "pitr/cross_db_new_parent_key", pitr: true, childDB: "restore_fk_child", newRows: true},
			{name: "pitr/table", pitr: true, childDB: "restore_fk_parent", table: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				cleanup := func() {
					ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					defer cancel()
					for _, statement := range []string{
						"drop snapshot if exists restore_fk_point",
						"drop pitr if exists restore_fk_point",
						"drop database if exists restore_fk_child",
						"drop database if exists restore_fk_parent",
					} {
						_, err := reader.ExecContext(ctx, statement)
						assert.NoError(t, err, statement)
					}
				}
				cleanup()
				defer cleanup()
				exec := func(statement string) { execSQLRequire(t, ctx, reader, statement) }
				value := func(statement string) string {
					t.Helper()
					var got string
					require.NoError(t, reader.QueryRowContext(ctx, statement).Scan(&got), statement)
					return got
				}
				tableDefinition := func(table string) string {
					t.Helper()
					var name, ddl string
					require.NoError(t, reader.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
					return ddl
				}

				exec("create database restore_fk_parent")
				exec("create table restore_fk_parent.p (id int primary key, v varchar(20))")
				exec("insert into restore_fk_parent.p values (1, 'before')")
				exec("create table restore_fk_parent.audit_w (v varchar(20))")
				exec("insert into restore_fk_parent.audit_w values ('before')")
				if tc.childDB != "" {
					if tc.childDB == "restore_fk_child" {
						exec("create database restore_fk_child")
					}
					exec("create table " + tc.childDB + ".c (cid int primary key, pid int, constraint fk_p foreign key(pid) references restore_fk_parent.p(id))")
					exec("insert into " + tc.childDB + ".c values (1, 1)")
				}

				restore := "restore database restore_fk_parent {snapshot='restore_fk_point'}"
				var pitrSuffix string
				if tc.pitr {
					exec("create pitr restore_fk_point for database restore_fk_parent range 1 'h'")
					// PITR accepts whole seconds. Advance past the setup commits
					// before capturing a timestamp and making any changes.
					const clock = "select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s')"
					previous := value(clock)
					var at string
					require.Eventually(t, func() bool {
						err := reader.QueryRowContext(ctx, clock).Scan(&at)
						return err == nil && at != previous
					}, 5*time.Second, 25*time.Millisecond)
					pitrSuffix = " from pitr restore_fk_point '" + at + "'"
					restore = "restore database restore_fk_parent" + pitrSuffix
				} else {
					exec("create snapshot restore_fk_point for database restore_fk_parent")
				}

				exec("update restore_fk_parent.p set v = 'changed' where id = 1")
				exec("update restore_fk_parent.audit_w set v = 'changed'")
				if tc.newRows {
					exec("insert into restore_fk_parent.p values (2, 'post_point')")
					exec("insert into " + tc.childDB + ".c values (2, 2)")
				}
				definitions := map[string]string{
					"restore_fk_parent.p":       tableDefinition("restore_fk_parent.p"),
					"restore_fk_parent.audit_w": tableDefinition("restore_fk_parent.audit_w"),
				}
				if tc.childDB != "" {
					definitions[tc.childDB+".c"] = tableDefinition(tc.childDB + ".c")
				}
				if tc.table {
					restore = "restore database restore_fk_parent table p" + pitrSuffix
				}
				if tc.childDB == "restore_fk_child" && !tc.newRows {
					killRestoreWaitingOnDatabaseLock(t, ctx, reader, restorer, restore)
					require.Equal(t, "changed", value("select v from restore_fk_parent.p where id = 1"))
					require.Equal(t, "changed", value("select v from restore_fk_parent.audit_w"))
					for table, ddl := range definitions {
						require.Equal(t, ddl, tableDefinition(table), table)
					}
				}
				_, err := restorer.ExecContext(ctx, restore)

				parentRows, auditValue, childRows := "1:before", "before", "1:1"
				switch {
				case tc.table:
					assert.ErrorContains(t, err, "can not restore table 'restore_fk_parent.p' referenced by some foreign key constraint")
					parentRows, auditValue = "1:changed", "changed"
				case tc.childDB == "restore_fk_child":
					assert.ErrorContains(t, err, "can not restore database 'restore_fk_parent' referenced by a foreign key constraint from another database")
					parentRows, auditValue = "1:changed", "changed"
					if tc.newRows {
						parentRows, childRows = "1:changed,2:post_point", "1:1,2:2"
					}
				default:
					require.NoError(t, err)
					// CN1 committed the restore. Order CN0's first read after replay.
					waitForAuthCatalogReplay(t, ctx, c)
				}
				require.Equal(t, parentRows, value("select group_concat(concat(id, ':', v) order by id) from restore_fk_parent.p"))
				require.Equal(t, auditValue, value("select v from restore_fk_parent.audit_w"))
				for table, ddl := range definitions {
					require.Equal(t, ddl, tableDefinition(table), table)
				}
				if tc.childDB != "" {
					require.Equal(t, childRows, value("select group_concat(concat(cid, ':', pid) order by cid) from "+tc.childDB+".c"))
					require.Equal(t, "0", value("select count(*) from "+tc.childDB+".c c left join restore_fk_parent.p p on c.pid = p.id where p.id is null"))
					for _, check := range []struct {
						sql  string
						code uint16
					}{
						{"delete from restore_fk_parent.p where id = 1", 1451},
						{"insert into " + tc.childDB + ".c values (99, 99)", 1452},
					} {
						_, err := reader.ExecContext(ctx, check.sql)
						var mysqlErr *mysql.MySQLError
						require.ErrorAs(t, err, &mysqlErr, check.sql)
						require.Equal(t, check.code, mysqlErr.Number, check.sql)
					}
				}
				if tc.table {
					_, err := restorer.ExecContext(ctx, "restore database restore_fk_parent table audit_w"+pitrSuffix)
					require.NoError(t, err)
					waitForAuthCatalogReplay(t, ctx, c)
					require.Equal(t, "before", value("select v from restore_fk_parent.audit_w"))
					_, err = restorer.ExecContext(ctx, "restore database restore_fk_parent"+pitrSuffix)
					require.NoError(t, err)
					waitForAuthCatalogReplay(t, ctx, c)
					require.Equal(t, "before", value("select v from restore_fk_parent.p where id = 1"))
				}
			})
		}
	})
}

// Observe a real database-catalog lock waiter before canceling the server-side
// restore. Keep the holder open until the canceled statement has returned.
func killRestoreWaitingOnDatabaseLock(t *testing.T, ctx context.Context, reader, restorer *sql.DB, restore string) {
	t.Helper()
	var catalogID uint64
	require.NoError(t, reader.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase = 'mo_catalog' and relname = 'mo_database'").Scan(&catalogID))
	holder, err := reader.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer holder.Rollback()
	var database string
	require.NoError(t, holder.QueryRowContext(ctx,
		"select datname from mo_catalog.mo_database where account_id = 0 and datname = 'restore_fk_parent' for update").Scan(&database))
	require.Equal(t, "restore_fk_parent", database)

	session, err := restorer.Conn(ctx)
	require.NoError(t, err)
	waitCtx, cancel := context.WithCancel(ctx)
	defer func() { cancel(); session.Close() }()
	var connectionID uint64
	require.NoError(t, session.QueryRowContext(waitCtx, "select connection_id()").Scan(&connectionID))
	waiting := make(chan struct{})
	var once sync.Once
	undoHook := lockservice.SetWaiterEnqueuedHookForTest(func(tableID uint64, waiter []byte, holders [][]byte) {
		if tableID == catalogID && len(waiter) != 0 && len(holders) != 0 {
			once.Do(func() { close(waiting) })
		}
	})
	defer undoHook()
	done := make(chan error, 1)
	go func() {
		_, err := session.ExecContext(waitCtx, restore)
		done <- err
	}()
	select {
	case <-waiting:
	case err := <-done:
		t.Fatalf("restore completed before waiting for its database lock: %v", err)
	case <-waitCtx.Done():
		t.Fatal(waitCtx.Err())
	}
	execSQLRequire(t, ctx, restorer, fmt.Sprintf("kill query %d", connectionID))
	select {
	case err := <-done:
		require.Error(t, err)
	case <-waitCtx.Done():
		t.Fatal(waitCtx.Err())
	}
	require.NoError(t, holder.Rollback())
	var alive int
	require.NoError(t, session.QueryRowContext(ctx, "select 1").Scan(&alive))
	require.Equal(t, 1, alive)
}
