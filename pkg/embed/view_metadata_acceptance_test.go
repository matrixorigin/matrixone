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

package embed

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestViewMetadataMatchesSelectAfterSourceDDL(t *testing.T) {
	runStandaloneEmbedAcceptance(t, func(t *testing.T, port int) {
		sysDB := openEmbedAcceptanceSQLDB(t, port, "dump", "111", "")
		defer sysDB.Close()

		const account = "acc_vm_direct"
		mustExecAcceptance(t, sysDB, fmt.Sprintf("create account %s admin_name 'root' identified by '111'", account))

		tenantDB := openEmbedAcceptanceSQLDB(t, port, account+"#root", "111", "")
		defer tenantDB.Close()

		mustExecAcceptance(t, tenantDB, "create database app")
		mustExecAcceptance(t, tenantDB, "use app")
		mustExecAcceptance(t, tenantDB, "create table t (a int, b varchar(10))")
		mustExecAcceptance(t, tenantDB, "insert into t values (1, 'hello')")
		mustExecAcceptance(t, tenantDB, "create view v as select a, b from t")
		mustExecAcceptance(t, tenantDB, "create view v_star as select * from t")
		mustExecAcceptance(t, tenantDB, "create view v_nested as select a, b from v")

		// Alter base table schema; DESC, SHOW COLUMNS, and information_schema.COLUMNS
		// must immediately agree with SELECT without any account mode switch.
		mustExecAcceptance(t, tenantDB, "alter table app.t modify column b varchar(50)")
		mustExecAcceptance(t, tenantDB, "alter table app.t add column c int default 7")

		// 1. DESC app.v
		descCols := queryTwoCols(t, tenantDB, "desc app.v")
		require.Equal(t, [][2]string{{"a", "int"}, {"b", "varchar(50)"}}, descCols)

		// 2. SHOW COLUMNS FROM app.v
		showCols := queryTwoCols(t, tenantDB, "show columns from app.v")
		require.Equal(t, descCols, showCols)

		// 3. information_schema.COLUMNS for app.v and app.v_nested
		isCols := queryTwoCols(t, tenantDB,
			"select column_name, column_type from information_schema.columns where table_schema = 'app' and table_name = 'v' order by ordinal_position")
		require.Equal(t, descCols, isCols)

		nestedCols := queryTwoCols(t, tenantDB,
			"select column_name, column_type from information_schema.columns where table_schema = 'app' and table_name = 'v_nested' order by ordinal_position")
		require.Equal(t, descCols, nestedCols)

		// 4. SELECT from v, v_nested, and v_star must report the post-DDL column definitions
		// (matching DESC / SHOW COLUMNS / information_schema.COLUMNS) and read values wider than varchar(10).
		starCols := queryTwoCols(t, tenantDB,
			"select column_name, column_type from information_schema.columns where table_schema = 'app' and table_name = 'v_star' order by ordinal_position")
		require.Equal(t, [][2]string{{"a", "int"}, {"b", "varchar(50)"}}, starCols)

		const wideVal = "hello_wider_than_original_varchar10"
		mustExecAcceptance(t, tenantDB, fmt.Sprintf("insert into app.t (a, b) values (2, '%s')", wideVal))

		for i, viewName := range []string{"app.v", "app.v_nested", "app.v_star"} {
			selectProtoCols := querySelectProtoColumnTypes(t, tenantDB, "select * from "+viewName+" order by a")
			require.Equal(t, [][2]string{{"a", "int"}, {"b", "varchar"}}, selectProtoCols,
				"SELECT protocol column metadata for %s must match post-DDL column names and types", viewName)

			ctasTable := fmt.Sprintf("app.ctas_check_%d", i)
			mustExecAcceptance(t, tenantDB, fmt.Sprintf("create table %s as select * from %s", ctasTable, viewName))
			ctasCols := queryTwoCols(t, tenantDB, "desc "+ctasTable)
			require.Equal(t, descCols, ctasCols,
				"SELECT derived column definitions for %s must match post-DDL metadata (including varchar(50) width)", viewName)
		}

		var a int
		var b string
		require.NoError(t, tenantDB.QueryRow("select * from app.v_star where a = 2").Scan(&a, &b))
		require.Equal(t, 2, a)
		require.Equal(t, wideVal, b)

		// 5. Uncommitted view in explicit transaction is visible to DESC before COMMIT.
		tx, err := tenantDB.Begin()
		require.NoError(t, err)
		_, err = tx.Exec("create view app.v_uncommitted as select a, b from app.t")
		require.NoError(t, err)
		var uncommittedCols [][2]string
		func() {
			rows, queryErr := tx.Query("desc app.v_uncommitted")
			require.NoError(t, queryErr)
			defer rows.Close()
			for rows.Next() {
				var field, typ string
				var nullCol, keyCol, defCol, extraCol, commentCol sql.NullString
				require.NoError(t, rows.Scan(&field, &typ, &nullCol, &keyCol, &defCol, &extraCol, &commentCol))
				uncommittedCols = append(uncommittedCols, [2]string{field, strings.ToLower(typ)})
			}
			require.NoError(t, rows.Err())
		}()
		require.Equal(t, descCols, uncommittedCols)
		require.NoError(t, tx.Commit())

		// 6. Non-admin DML, SHOW, and PREPARE SET with view references under existing privileges.
		mustExecAcceptance(t, tenantDB, "create table app.sink (a int, b varchar(50))")
		mustExecAcceptance(t, tenantDB, "insert into app.sink select a, b from app.v")

		mustExecAcceptance(t, tenantDB, "create role r_upd")
		mustExecAcceptance(t, tenantDB, "create user u_upd identified by '111' default role r_upd")
		mustExecAcceptance(t, tenantDB, "grant update on table app.sink to r_upd")
		mustExecAcceptance(t, tenantDB, "grant select on view app.v to r_upd")

		updDB := openEmbedAcceptanceSQLDB(t, port, account+"#u_upd#r_upd", "111", "")
		defer updDB.Close()
		mustExecAcceptance(t, updDB, "update app.sink set a = 2 where exists (select 1 from app.v)")
		mustExecAcceptance(t, updDB, "prepare p_set from 'set @v = (select a from app.v limit 1)'")
		mustExecAcceptance(t, updDB, "execute p_set")
		mustExecAcceptance(t, updDB, "deallocate prepare p_set")

		mustExecAcceptance(t, tenantDB, "create role r_del")
		mustExecAcceptance(t, tenantDB, "create user u_del identified by '111' default role r_del")
		mustExecAcceptance(t, tenantDB, "grant delete on table app.sink to r_del")
		mustExecAcceptance(t, tenantDB, "grant select on view app.v to r_del")

		delDB := openEmbedAcceptanceSQLDB(t, port, account+"#u_del#r_del", "111", "")
		defer delDB.Close()
		mustExecAcceptance(t, delDB, "delete s from app.sink as s join app.v as v on s.b = v.b")

		var remaining int
		require.NoError(t, tenantDB.QueryRow("select count(*) from app.sink").Scan(&remaining))
		require.Equal(t, 0, remaining)
	})
}

func TestInformationSchemaColumnsBindsOnlyFilteredViews(t *testing.T) {
	runStandaloneEmbedAcceptance(t, func(t *testing.T, port int) {
		sysDB := openEmbedAcceptanceSQLDB(t, port, "dump", "111", "")
		defer sysDB.Close()

		const account = "acc_is_filter"
		mustExecAcceptance(t, sysDB, fmt.Sprintf("create account %s admin_name 'root' identified by '111'", account))

		tenantDB := openEmbedAcceptanceSQLDB(t, port, account+"#root", "111", "")
		defer tenantDB.Close()
		tenantDB.SetMaxOpenConns(1)

		mustExecAcceptance(t, tenantDB, "create database db1")
		mustExecAcceptance(t, tenantDB, "create database db2")
		mustExecAcceptance(t, tenantDB, "create table db1.t_good (a int, b varchar(20))")
		mustExecAcceptance(t, tenantDB, "create view db1.v_good as select a, b from db1.t_good")
		mustExecAcceptance(t, tenantDB, "create table db1.t_drop (x int)")
		mustExecAcceptance(t, tenantDB, "create view db1.v_broken as select x from db1.t_drop")
		mustExecAcceptance(t, tenantDB, "drop table db1.t_drop")
		mustExecAcceptance(t, tenantDB, "create table db2.t_drop2 (y int)")
		mustExecAcceptance(t, tenantDB, "create view db2.v_broken2 as select y from db2.t_drop2")
		mustExecAcceptance(t, tenantDB, "drop table db2.t_drop2")

		// 1. Literal table_schema + table_name filter must bind ONLY db1.v_good (zero warnings).
		cols := queryTwoCols(t, tenantDB,
			"select column_name, column_type from information_schema.columns where table_schema = 'db1' and table_name = 'v_good' order by ordinal_position")
		require.Equal(t, [][2]string{{"a", "int"}, {"b", "varchar(20)"}}, cols)
		warnings := queryWarnings(t, tenantDB)
		require.Empty(t, warnings, "literal schema+table filter must not bind unrelated broken views")

		// 2. DATABASE() + table_name filter must bind ONLY db1.v_good (zero warnings).
		mustExecAcceptance(t, tenantDB, "use db1")
		cols = queryTwoCols(t, tenantDB,
			"select column_name, column_type from information_schema.columns where table_schema = database() and table_name = 'v_good' order by ordinal_position")
		require.Equal(t, [][2]string{{"a", "int"}, {"b", "varchar(20)"}}, cols)
		warnings = queryWarnings(t, tenantDB)
		require.Empty(t, warnings, "DATABASE() + table_name filter must not bind unrelated broken views")

		// 3. DATABASE() schema-only filter must bind only db1 views (warns on db1.v_broken, not db2.v_broken2).
		cols = queryTwoCols(t, tenantDB,
			"select table_name, column_name from information_schema.columns where table_schema = database() and table_name like 'v_%' order by table_name, ordinal_position")
		require.Equal(t, [][2]string{{"v_good", "a"}, {"v_good", "b"}}, cols)
		warnings = queryWarnings(t, tenantDB)
		require.Len(t, warnings, 1)
		require.Contains(t, warnings[0], "db1.v_broken")
		require.NotContains(t, warnings[0], "db2.v_broken2")

		// 4. Inner join with DATABASE() schema filter must push past JOIN and bind only db1 views.
		mustExecAcceptance(t, tenantDB, "create table db1.pos_filter (pos int)")
		mustExecAcceptance(t, tenantDB, "insert into db1.pos_filter values (1), (2)")
		cols = queryTwoCols(t, tenantDB,
			"select c.table_name, c.column_name from information_schema.columns c join db1.pos_filter p on c.ordinal_position = p.pos where c.table_schema = database() and c.table_name like 'v_%' order by c.table_name, c.ordinal_position")
		require.Equal(t, [][2]string{{"v_good", "a"}, {"v_good", "b"}}, cols)
		warnings = queryWarnings(t, tenantDB)
		require.Len(t, warnings, 1)
		require.Contains(t, warnings[0], "db1.v_broken")
		require.NotContains(t, warnings[0], "db2.v_broken2")
	})
}

func runStandaloneEmbedAcceptance(t *testing.T, fn func(t *testing.T, port int)) {
	t.Helper()
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	// Use a short temp dir prefix so CN unix socket paths stay within macOS's
	// 104-byte sockaddr_un limit, and remove it only after cluster close completes.
	dataPath, err := os.MkdirTemp("", "mo-vm-")
	require.NoError(t, err)

	cluster, err := NewCluster(
		WithTesting(),
		WithTestAdmissionContext(t.Context()),
		WithCNCount(1),
		func(c *cluster) {
			c.options.dataPath = dataPath
		},
	)
	if err != nil {
		if cluster == nil || closeComplete(cluster, err) {
			err = errors.Join(err, os.RemoveAll(dataPath))
		}
		require.NoError(t, err)
	}
	defer func() {
		closeErr := cluster.Close()
		if closeComplete(cluster, closeErr) {
			closeErr = errors.Join(closeErr, os.RemoveAll(dataPath))
		}
		require.NoError(t, closeErr)
	}()
	require.NoError(t, cluster.Start())

	svc, err := cluster.GetCNService(0)
	require.NoError(t, err)
	fn(t, int(svc.GetServiceConfig().CN.Frontend.Port))
}

func openEmbedAcceptanceSQLDB(t *testing.T, port int, user, password, dbName string) *sql.DB {
	t.Helper()
	dsn := fmt.Sprintf("%s:%s@tcp(127.0.0.1:%d)/%s", user, password, port, dbName)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	require.NoError(t, db.Ping())
	return db
}

func mustExecAcceptance(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	_, err := db.Exec(query)
	require.NoError(t, err, query)
}

func querySelectProtoColumnTypes(t *testing.T, db *sql.DB, query string) [][2]string {
	t.Helper()
	rows, err := db.Query(query)
	require.NoError(t, err, query)
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	require.NoError(t, err)
	out := make([][2]string, 0, len(colTypes))
	for _, ct := range colTypes {
		out = append(out, [2]string{ct.Name(), strings.ToLower(ct.DatabaseTypeName())})
	}
	for rows.Next() {
	}
	require.NoError(t, rows.Err())
	return out
}

func queryTwoCols(t *testing.T, db *sql.DB, query string) [][2]string {
	t.Helper()
	rows, err := db.Query(query)
	require.NoError(t, err, query)
	defer rows.Close()

	cols, err := rows.Columns()
	require.NoError(t, err)
	var out [][2]string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		out = append(out, [2]string{vals[0].String, strings.ToLower(vals[1].String)})
	}
	require.NoError(t, rows.Err())
	return out
}

func queryWarnings(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query("show warnings")
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var level, msg string
		var code int
		require.NoError(t, rows.Scan(&level, &code, &msg))
		out = append(out, msg)
	}
	require.NoError(t, rows.Err())
	return out
}
