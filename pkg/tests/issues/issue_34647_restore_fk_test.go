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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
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
			{name: "snapshot/table_control", childDB: "restore_fk_parent", table: true},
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
				execRestore := func(statement string) error {
					t.Helper()
					// CN1 must see CN0's snapshot or PITR setup before it can restore.
					syncAuthenticatedClusterCommit(t, ctx, c)
					_, err := restorer.ExecContext(ctx, statement)
					if err == nil {
						// CN0 can still see the old table until it replays CN1's restore.
						syncAuthenticatedClusterCommit(t, ctx, c)
					}
					return err
				}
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
					if tc.pitr {
						restore = "restore database restore_fk_parent table p" + pitrSuffix
					} else {
						restore = "restore table restore_fk_parent.audit_w {snapshot='restore_fk_point'}"
					}
				}
				err := execRestore(restore)

				parentRows, auditValue, childRows := "1:before", "before", "1:1"
				switch {
				case tc.table && tc.pitr:
					assert.ErrorContains(t, err, "can not restore table 'restore_fk_parent.p' referenced by some foreign key constraint")
					parentRows, auditValue = "1:changed", "changed"
				case tc.table:
					require.NoError(t, err)
					parentRows = "1:changed"
				case tc.childDB == "restore_fk_child":
					assert.ErrorContains(t, err, "can not restore database 'restore_fk_parent' referenced by a foreign key constraint from another database")
					parentRows, auditValue = "1:changed", "changed"
					if tc.newRows {
						parentRows, childRows = "1:changed,2:post_point", "1:1,2:2"
					}
				default:
					require.NoError(t, err)
				}
				require.Equal(t, parentRows, value("select group_concat(concat(id, ':', v) order by id) from restore_fk_parent.p"))
				require.Equal(t, auditValue, value("select v from restore_fk_parent.audit_w"))
				for table, ddl := range definitions {
					require.Equal(t, ddl, tableDefinition(table), table)
				}
				if tc.childDB != "" {
					require.Equal(t, childRows, value("select group_concat(concat(cid, ':', pid) order by cid) from "+tc.childDB+".c"))
					require.Equal(t, "0", value("select count(*) from "+tc.childDB+".c c left join restore_fk_parent.p p on c.pid = p.id where p.id is null"))
					const parentError = "Cannot delete or update a parent row: a foreign key constraint fails"
					const childError = "Cannot add or update a child row: a foreign key constraint fails"
					for _, check := range []struct {
						sql     string
						code    uint16
						state   string
						message string
					}{
						{"delete from restore_fk_parent.p where id = 1", 1451, "23000", parentError},
						{"insert into " + tc.childDB + ".c values (99, 99)", 1452, "23000", childError},
						{"update restore_fk_parent.p set id = 99 where id = 1", 1451, "23000", parentError},
						{"update " + tc.childDB + ".c set pid = 99 where cid = 1", 1452, "23000", childError},
					} {
						_, err := reader.ExecContext(ctx, check.sql)
						var mysqlErr *mysql.MySQLError
						require.ErrorAs(t, err, &mysqlErr, check.sql)
						assert.Equal(t, check.code, mysqlErr.Number, check.sql)
						assert.Equal(t, check.state, string(mysqlErr.SQLState[:]), check.sql)
						assert.Equal(t, check.message, mysqlErr.Message, check.sql)
					}
				}
				if tc.table && tc.pitr {
					require.NoError(t, execRestore("restore database restore_fk_parent table audit_w"+pitrSuffix))
					require.Equal(t, "before", value("select v from restore_fk_parent.audit_w"))
					require.NoError(t, execRestore("restore database restore_fk_parent"+pitrSuffix))
					require.Equal(t, "before", value("select v from restore_fk_parent.p where id = 1"))
				}
			})
		}
	})
}
