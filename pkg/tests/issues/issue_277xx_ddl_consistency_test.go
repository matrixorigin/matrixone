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
	"strings"
	"sync"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue277xxDDLConsistency(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()

		cn0 := testutils.RequireCN(t, c, 0)
		cn1 := testutils.RequireCN(t, c, 1)
		db0 := openIssue277xxDB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer db0.Close()
		db1 := openIssue277xxDB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer db1.Close()

		t.Run("27735 qualified alter drop index without default database", func(t *testing.T) {
			const database = "issue_27735_qualified_drop"
			resetIssue277xxDatabase(t, ctx, db0, database)
			defer execSQLMaybe(t, ctx, db0, "drop database if exists `"+database+"`")
			testutils.RequireExec(t, ctx, db0,
				"create table `"+database+"`.`t` (id int primary key, v int, key idx_v(v))")
			testutils.RequireExec(t, ctx, db0, "insert into `"+database+"`.`t` values (1, 7)")

			testutils.RequireExec(t, ctx, db0, "alter table `"+database+"`.`t` drop index `idx_v`")
			require.Equal(t, 0, queryIssue277xxInt(t, ctx, db0,
				"select count(*) from mo_catalog.mo_indexes where table_id = "+
					"(select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = 't') "+
					"and name = 'idx_v'", database))
			require.Equal(t, 1, queryIssue277xxInt(t, ctx, db0,
				"select count(*) from `"+database+"`.`t`"))
		})

		t.Run("27658 primary key rename keeps public index metadata", func(t *testing.T) {
			const database = "issue_27658_rename_pk"
			resetIssue277xxDatabase(t, ctx, db0, database)
			defer execSQLMaybe(t, ctx, db0, "drop database if exists `"+database+"`")
			testutils.RequireExec(t, ctx, db0, "create table `"+database+"`.`t` (a int primary key, v int)")
			testutils.RequireExec(t, ctx, db0, "alter table `"+database+"`.`t` rename column a to renamed_a")

			var columnName string
			require.NoError(t, db0.QueryRowContext(ctx,
				"select column_name from mo_catalog.mo_indexes where table_id = "+
					"(select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = 't') "+
					"and name = 'PRIMARY'", database).Scan(&columnName))
			require.Equal(t, "renamed_a", columnName)
		})

		t.Run("27708 duplicate create does not bind old foreign keys to replacement", func(t *testing.T) {
			const database = "issue_27708_duplicate_fk"
			resetIssue277xxDatabase(t, ctx, db0, database)
			defer execSQLMaybe(t, ctx, db0, "drop database if exists `"+database+"`")
			testutils.RequireExec(t, ctx, db0, "create table `"+database+"`.`parent` (id int primary key)")
			testutils.RequireExec(t, ctx, db0, "create table `"+database+"`.`child` ("+
				"cid int primary key, pid int, constraint fk_p foreign key(pid) references `"+
				database+"`.`parent`(id))")

			_, err := db0.ExecContext(ctx, "create table `"+database+"`.`parent` (x int)")
			requireIssue277xxMySQLError(t, err, 1050)
			testutils.RequireExec(t, ctx, db0,
				"create table if not exists `"+database+"`.`parent` (x int)")
			require.Equal(t, 1, queryIssue277xxInt(t, ctx, db0,
				"select count(*) from mo_catalog.mo_columns where att_database = ? "+
					"and att_relname = 'parent' and attname = 'id'", database))
			require.Equal(t, 0, queryIssue277xxInt(t, ctx, db0,
				"select count(*) from mo_catalog.mo_columns where att_database = ? "+
					"and att_relname = 'parent' and attname = 'x'", database))
		})

		t.Run("27766 copy alter retains child foreign key enforcement", func(t *testing.T) {
			const database = "issue_27766_copy_fk"
			resetIssue277xxDatabase(t, ctx, db0, database)
			defer execSQLMaybe(t, ctx, db0, "drop database if exists `"+database+"`")
			testutils.RequireExec(t, ctx, db0, "create table `"+database+"`.`parent` (a int primary key)")
			testutils.RequireExec(t, ctx, db0, "create table `"+database+"`.`child` ("+
				"id int primary key, a int, constraint fk_x foreign key(a) references `"+
				database+"`.`parent`(a))")
			testutils.RequireExec(t, ctx, db0, "insert into `"+database+"`.`parent` values (1)")
			_, err := db0.ExecContext(ctx, "insert into `"+database+"`.`child` values (1, 9)")
			requireIssue277xxForeignKeyError(t, err)

			testutils.RequireExec(t, ctx, db0,
				"alter table `"+database+"`.`child` add column note varchar(10) default 'x'")
			var tableName, createSQL string
			require.NoError(t, db0.QueryRowContext(ctx,
				"show create table `"+database+"`.`child`").Scan(&tableName, &createSQL))
			require.Equal(t, "child", tableName)
			require.Contains(t, strings.ToUpper(createSQL), "FOREIGN KEY")
			testutils.RequireExec(t, ctx, db0,
				"insert into `"+database+"`.`child` values (2, 1, 'ok')")
			_, err = db0.ExecContext(ctx,
				"insert into `"+database+"`.`child` values (3, 9, 'bad')")
			requireIssue277xxForeignKeyError(t, err)

			// COPY the parent as well. The source relation's live reverse-FK state
			// must drive child-table ID/column remapping even when a planned
			// TableDef is behind the engine constraint generation.
			testutils.RequireExec(t, ctx, db0,
				"alter table `"+database+"`.`parent` add column parent_note varchar(10) default 'p'")
			testutils.RequireExec(t, ctx, db0,
				"insert into `"+database+"`.`child` values (4, 1, 'ok')")
			_, err = db0.ExecContext(ctx,
				"insert into `"+database+"`.`child` values (5, 9, 'bad')")
			requireIssue277xxForeignKeyError(t, err)
			require.Equal(t, 1, queryIssue277xxInt(t, ctx, db0,
				"select count(*) from mo_catalog.mo_foreign_keys where db_name = ? and table_name = 'child'",
				database))

			// The live empty set is authoritative too. A stale planned generation
			// must not resurrect a foreign key removed before another COPY ALTER.
			testutils.RequireExec(t, ctx, db0,
				"alter table `"+database+"`.`child` drop foreign key fk_x")
			testutils.RequireExec(t, ctx, db0,
				"alter table `"+database+"`.`child` add column after_drop int default 0")
			require.NoError(t, db0.QueryRowContext(ctx,
				"show create table `"+database+"`.`child`").Scan(&tableName, &createSQL))
			require.NotContains(t, strings.ToUpper(createSQL), "FOREIGN KEY")
			require.Equal(t, 0, queryIssue277xxInt(t, ctx, db0,
				"select count(*) from mo_catalog.mo_foreign_keys where db_name = ? and table_name = 'child'",
				database))
			testutils.RequireExec(t, ctx, db0,
				"insert into `"+database+"`.`child` values (6, 9, 'allowed', 0)")
		})

		t.Run("27725 concurrent alter conflict supports external retry", func(t *testing.T) {
			const database = "issue_27725_concurrent_alter"
			resetIssue277xxDatabase(t, ctx, db0, database)
			defer execSQLMaybe(t, ctx, db0, "drop database if exists `"+database+"`")
			testutils.RequireExec(t, ctx, db0,
				"create table `"+database+"`.`t` (id int primary key, v int, key idx_v(v))")
			testutils.RequireExec(t, ctx, db0, "insert into `"+database+"`.`t` values (1, 7)")
			testutils.RequireExec(t, ctx, db1, "select mo_ctl('cn', 'SYNCCOMMIT', '')")
			require.Equal(t, 1, queryIssue277xxInt(t, ctx, db1,
				"select count(*) from `"+database+"`.`t`"))

			for round := 1; round <= 2; round++ {
				statements := []string{
					fmt.Sprintf("alter table `%s`.`t` add column c_%d_0 int default 0", database, round),
					fmt.Sprintf("alter table `%s`.`t` add column c_%d_1 int default 1", database, round),
				}
				dbs := []*sql.DB{db0, db1}
				start := make(chan struct{})
				errs := make([]error, len(dbs))
				var wg sync.WaitGroup
				wg.Add(len(dbs))
				for i := range dbs {
					go func(i int) {
						defer wg.Done()
						<-start
						_, errs[i] = dbs[i].ExecContext(ctx, statements[i])
					}(i)
				}
				close(start)
				wg.Wait()
				for i, alterErr := range errs {
					if alterErr == nil {
						continue
					}
					var mysqlErr *mysql.MySQLError
					require.ErrorAsf(t, alterErr, &mysqlErr,
						"concurrent ALTER %d must expose a retryable conflict", i)
					if mysqlErr.Number == moerr.ErrLockConflict {
						require.Containsf(t, mysqlErr.Message,
							"lock options conflict, wait policy is fast fail",
							"concurrent ALTER %d must identify the pre-copy admission conflict", i)
						continue
					}
					require.Equalf(t, uint16(20601), mysqlErr.Number,
						"concurrent ALTER %d must not expose a stale index generation", i)
					require.Containsf(t, mysqlErr.Message,
						"ALTER COPY source changed after physical preparation: source admission changed",
						"concurrent ALTER %d must identify the post-copy source race", i)
				}

				for i, alterErr := range errs {
					if alterErr != nil {
						testutils.RequireExec(t, ctx, dbs[i], statements[i])
					}
				}
			}

			// Each ALTER commits on its own CN. An ALTER response only guarantees
			// visibility on the committing CN, so a read on CN0 can otherwise race
			// CN1's logtail application and observe three columns. Synchronize both
			// CNs to the latest commit before asserting the final image; this keeps
			// the concurrent ALTER window intact and does not retry the ALTERs.
			latestCommitTS := cn0.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
			cn1CommitTS := cn1.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
			if latestCommitTS.Less(cn1CommitTS) {
				latestCommitTS = cn1CommitTS
			}
			require.False(t, latestCommitTS.IsEmpty(), "concurrent ALTERs must publish a commit timestamp")
			testutils.WaitLogtailApplied(t, latestCommitTS, cn0)
			testutils.WaitLogtailApplied(t, latestCommitTS, cn1)

			expectedColumns := []string{"c_1_0", "c_1_1", "c_2_0", "c_2_1"}
			for i, db := range []*sql.DB{db0, db1} {
				require.Equal(t, expectedColumns, queryIssue277xxColumnNames(t, ctx, db, database),
					"CN%d must observe the complete committed catalog image", i)
				require.Equal(t, 1, queryIssue277xxInt(t, ctx, db,
					"select count(*) from `"+database+"`.`t` force index(idx_v) where v = 7"),
					"CN%d must resolve the final physical index", i)
				require.Equal(t, []int64{0, 1, 0, 1}, queryIssue277xxIntValues(t, ctx, db,
					"select c_1_0, c_1_1, c_2_0, c_2_1 from `"+database+"`.`t` where v = 7"),
					"CN%d must preserve defaults from both ALTERs", i)
			}
		})
	})
}

func openIssue277xxDB(t *testing.T, port int64) *sql.DB {
	t.Helper()
	db := testutils.OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	return db
}

func resetIssue277xxDatabase(t *testing.T, ctx context.Context, db *sql.DB, name string) {
	t.Helper()
	testutils.RequireExec(t, ctx, db, "drop database if exists `"+name+"`")
	testutils.RequireExec(t, ctx, db, "create database `"+name+"`")
}

func queryIssue277xxInt(t *testing.T, ctx context.Context, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var value int
	require.NoError(t, db.QueryRowContext(ctx, query, args...).Scan(&value), "query failed: %s", query)
	return value
}

func queryIssue277xxColumnNames(t *testing.T, ctx context.Context, db *sql.DB, database string) []string {
	t.Helper()
	rows, err := db.QueryContext(ctx,
		"select attname from mo_catalog.mo_columns where att_database = ? "+
			"and att_relname = 't' and attname like 'c\\_%' order by attname", database)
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
}

func queryIssue277xxIntValues(t *testing.T, ctx context.Context, db *sql.DB, query string) []int64 {
	t.Helper()
	values := make([]int64, 4)
	dest := make([]any, len(values))
	for i := range values {
		dest[i] = &values[i]
	}
	require.NoError(t, db.QueryRowContext(ctx, query).Scan(dest...), "query failed: %s", query)
	return values
}

func requireIssue277xxMySQLError(t *testing.T, err error, code uint16) {
	t.Helper()
	require.Error(t, err)
	var mysqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &mysqlErr)
	require.Equal(t, code, mysqlErr.Number)
}

func requireIssue277xxForeignKeyError(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "foreign key constraint fails")
}
