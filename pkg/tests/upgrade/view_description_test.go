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

package upgrade

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

func openViewDescriptionDB(t *testing.T, port int64, user string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("%s@tcp(127.0.0.1:%d)/", user, port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func cleanupViewDescriptionSQL(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	_, err := db.ExecContext(ctx, query)
	if err != nil {
		t.Errorf("view description cleanup %q: %v", query, err)
	}
}

func TestViewDescriptionPublicSQL(t *testing.T) {
	embed.RunSingleCNBaseClusterTests(t, func(cluster embed.Cluster) {
		setupCtx, setupCancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer setupCancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openViewDescriptionDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump:111")
		var viewName, viewDDL, charset, collation string
		require.NoError(t, db.QueryRowContext(setupCtx, "show create view information_schema.columns").Scan(
			&viewName, &viewDDL, &charset, &collation))
		require.Equal(t, "columns", viewName)
		require.Contains(t, strings.ToLower(viewDDL), "__mo_visible_subscription_views")
		require.Equal(t, "utf8mb4", charset)
		require.Equal(t, "utf8mb4_general_ci", collation)
		_, err = db.ExecContext(setupCtx, "create database view_description_test")
		require.NoError(t, err)
		defer cleanupViewDescriptionSQL(t, db, "drop database view_description_test")
		setupCancel()
		// Each phase owns its budget. A successful subtest (including its
		// cleanup) must not consume the next phase's execution context.
		if !t.Run("SHOW target replacement", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			testShowColumnsTargetReplacement(t, ctx, db)
		}) {
			return
		}
		if !t.Run("current schema consumers", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			testViewMetadataConsumers(t, ctx, db)
		}) {
			return
		}
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		exec := func(q string) { t.Helper(); _, err := db.ExecContext(ctx, q); require.NoError(t, err, q) }
		exec("create table view_description_test.src (x varchar(5), qty int not null default 7)")
		exec("create view view_description_test.v as select x as label, qty from view_description_test.src")
		describe := func(query string) [][]sql.NullString {
			t.Helper()
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()
			columns, err := rows.Columns()
			require.NoError(t, err)
			var result [][]sql.NullString
			for rows.Next() {
				values := make([]sql.NullString, len(columns))
				targets := make([]any, len(columns))
				for i := range targets {
					targets[i] = &values[i]
				}
				require.NoError(t, rows.Scan(targets...))
				result = append(result, values)
			}
			require.NoError(t, rows.Err())
			return result
		}
		before := describe("desc view_description_test.v")
		require.Len(t, before, 2)
		require.Equal(t, "varchar(5)", before[0][1].String)
		exec("alter table view_description_test.src modify column x varchar(60)")
		exec("alter table view_description_test.src modify column qty bigint not null default 9")
		after := describe("desc view_description_test.v")
		require.Len(t, after, 2)
		require.Equal(t, "varchar(60)", after[0][1].String)
		require.Equal(t, "9", after[1][4].String)
		require.Equal(t, "NO", after[1][2].String)
		filtered := describe("show columns from view_description_test.v like 'label'")
		require.Len(t, filtered, 1)
		require.Equal(t, "varchar(60)", filtered[0][1].String)
		filtered = describe("show columns from view_description_test.v where Field = 'qty'")
		require.Len(t, filtered, 1)
		require.Equal(t, "9", filtered[0][4].String)
		full := describe("show full columns from view_description_test.v")
		require.Len(t, full, 2)
		require.Equal(t, "varchar(60)", full[0][1].String)
		require.Equal(t, "9", full[1][5].String)
		var stored string
		require.NoError(t, db.QueryRowContext(ctx, "select mo_show_visible_bin(atttyp,3) from mo_catalog.mo_columns where att_database='view_description_test' and att_relname='v' and attname='label'").Scan(&stored))
		require.Equal(t, "varchar(5)", stored)
		// A prepared SHOW must not retain the VALUES rows produced by its first bind.
		showConn, err := db.Conn(ctx)
		require.NoError(t, err)
		func() {
			defer showConn.Close()
			showStmt, err := showConn.PrepareContext(ctx, "show columns from view_description_test.v")
			require.NoError(t, err)
			defer showStmt.Close()
			checkShow := func(want ...string) string {
				rows, err := showStmt.QueryContext(ctx)
				require.NoError(t, err)
				defer rows.Close()
				var got []string
				var firstType string
				for rows.Next() {
					var field, typ, nullable, key, defaultValue, extra, comment sql.NullString
					require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
					got = append(got, field.String)
					if len(got) == 1 {
						firstType = typ.String
					}
				}
				require.NoError(t, rows.Err())
				require.Equal(t, want, got)
				return firstType
			}
			require.Equal(t, "varchar(60)", checkShow("label", "qty"))
			writer, err := db.Conn(ctx)
			require.NoError(t, err)
			defer writer.Close()
			_, err = writer.ExecContext(ctx, "use view_description_test")
			require.NoError(t, err)
			_, err = writer.ExecContext(ctx, "alter view v as select qty as changed from src")
			require.NoError(t, err)
			checkShow("changed")
			_, err = writer.ExecContext(ctx, "alter view v as select x as label, qty from src")
			require.NoError(t, err)
			_, err = writer.ExecContext(ctx, "create view nested as select label from v")
			require.NoError(t, err)
			nestedStmt, err := showConn.PrepareContext(ctx, "show columns from view_description_test.nested")
			require.NoError(t, err)
			defer nestedStmt.Close()
			checkNested := func(want string) {
				rows, err := nestedStmt.QueryContext(ctx)
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				var field, typ, nullable, key, defaultValue, extra, comment sql.NullString
				require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
				require.Equal(t, "label", field.String)
				require.Equal(t, want, typ.String)
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}
			checkNested("varchar(60)")
			_, err = writer.ExecContext(ctx, "alter table src modify column x varchar(70)")
			require.NoError(t, err)
			require.Equal(t, "varchar(70)", checkShow("label", "qty"))
			checkNested("varchar(70)")
			_, err = writer.ExecContext(ctx, "drop table src")
			require.NoError(t, err)
			func() {
				rows, queryErr := showStmt.QueryContext(ctx)
				if rows != nil {
					defer rows.Close()
					require.NoError(t, rows.Err())
				}
				require.Error(t, queryErr, "prepared SHOW must reject a View whose source was dropped")
			}()
			_, err = writer.ExecContext(ctx, "create table src (x varchar(60), qty bigint not null default 9)")
			require.NoError(t, err)
			require.Equal(t, "varchar(60)", checkShow("label", "qty"))
		}()
		exec("create table view_description_test.unrelated_source (x int)")
		exec("create view view_description_test.unrelated_view as select x from view_description_test.unrelated_source")
		exec("drop table view_description_test.unrelated_source")
		var width int
		require.NoError(t, db.QueryRowContext(ctx, "select character_maximum_length from information_schema.columns where table_schema='view_description_test' and table_name='v' and column_name='label'").Scan(&width))
		require.Equal(t, 60, width)
		prepared, err := db.PrepareContext(ctx, "select character_maximum_length from information_schema.columns where table_schema='view_description_test' and table_name='v' and column_name='label'")
		require.NoError(t, err)
		defer func() { require.NoError(t, prepared.Close()) }()
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&width))
		require.Equal(t, 60, width)
		exec("create snapshot view_description_history for account")
		defer cleanupViewDescriptionSQL(t, db, "drop snapshot view_description_history")
		exec("drop table view_description_test.src")
		require.NoError(t, db.QueryRowContext(ctx,
			"select character_maximum_length from information_schema.columns {snapshot = 'view_description_history'} "+
				"where table_schema='view_description_test' and table_name='v' and column_name='label'").Scan(&width))
		require.Equal(t, 60, width, "historical metadata must bind the historical source after it is dropped")
		var invalidFields [7]sql.NullString
		err = db.QueryRowContext(ctx, "desc view_description_test.v").Scan(
			&invalidFields[0], &invalidFields[1], &invalidFields[2], &invalidFields[3],
			&invalidFields[4], &invalidFields[5], &invalidFields[6])
		require.Error(t, err)
		warningConn, err := db.Conn(ctx)
		require.NoError(t, err)
		func() {
			defer warningConn.Close()
			func() {
				rows, err := warningConn.QueryContext(ctx,
					"select column_name from information_schema.columns "+
						"where table_schema='view_description_test' and table_name='v'")
				require.NoError(t, err)
				defer rows.Close()
				require.False(t, rows.Next(), "invalid View metadata must not expose stored columns")
				require.NoError(t, rows.Err())
			}()
			warnings, err := warningConn.QueryContext(ctx, "show warnings")
			require.NoError(t, err)
			defer warnings.Close()
			require.True(t, warnings.Next())
			var level, message string
			var code int
			require.NoError(t, warnings.Scan(&level, &code, &message))
			require.Equal(t, "Warning", level)
			require.Equal(t, 1356, code)
			require.Contains(t, message, "view_description_test.v")
			require.NoError(t, warnings.Err())
		}()
		exec("create table view_description_test.src (x varchar(90), qty bigint not null default 11)")
		repaired := describe("desc view_description_test.v")
		require.Len(t, repaired, 2)
		require.Equal(t, "varchar(90)", repaired[0][1].String)
		require.Equal(t, "11", repaired[1][4].String)
		require.NoError(t, db.QueryRowContext(ctx, "select character_maximum_length from information_schema.columns where table_schema='view_description_test' and table_name='v' and column_name='label'").Scan(&width))
		require.Equal(t, 90, width)
		require.NoError(t, db.QueryRowContext(ctx,
			"select character_maximum_length from information_schema.columns {snapshot = 'view_description_history'} "+
				"where table_schema='view_description_test' and table_name='v' and column_name='label'").Scan(&width))
		require.Equal(t, 60, width, "CTE binding must not use the current source's replacement width")
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&width))
		require.Equal(t, 90, width, "prepared metadata reads must rebind the View")

		// A confirmed missing source database remains a skippable View error,
		// unlike a failed database lookup which must reach the caller unchanged.
		exec("create database view_description_source_db")
		exec("create table view_description_source_db.src (x int)")
		exec("create view view_description_test.missing_db_view as select x from view_description_source_db.src")
		sourceConn, err := db.Conn(ctx)
		require.NoError(t, err)
		func() {
			defer sourceConn.Close()
			_, err := sourceConn.ExecContext(ctx, "use view_description_source_db")
			require.NoError(t, err)
			_, err = sourceConn.ExecContext(ctx,
				"create view view_description_test.missing_default_db_view as select x from src")
			require.NoError(t, err)
		}()
		exec("drop database view_description_source_db")
		missingConn, err := db.Conn(ctx)
		require.NoError(t, err)
		func() {
			defer missingConn.Close()
			func() {
				rows, err := missingConn.QueryContext(ctx,
					"select column_name from information_schema.columns "+
						"where table_schema='view_description_test' and table_name in ('missing_db_view','missing_default_db_view')")
				require.NoError(t, err)
				defer rows.Close()
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}()
			warnings, err := missingConn.QueryContext(ctx, "show warnings")
			require.NoError(t, err)
			defer warnings.Close()
			var messages []string
			for warnings.Next() {
				var level, message string
				var code int
				require.NoError(t, warnings.Scan(&level, &code, &message))
				require.Equal(t, "Warning", level)
				require.Equal(t, 1356, code)
				messages = append(messages, message)
			}
			require.NoError(t, warnings.Err())
			allWarnings := strings.Join(messages, "\n")
			require.Contains(t, allWarnings, "missing_db_view")
			require.Contains(t, allWarnings, "missing_default_db_view")
		}()
	})
}

// Reuse the public metadata fixture: only two empty tables and two pinned
// sessions are needed to distinguish target invalidation from local ddlVersion.
func testShowColumnsTargetReplacement(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	writer, err := db.Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	exec := func(q string) {
		t.Helper()
		_, err := writer.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	exec("create table view_description_test.show_source (x varchar(5))")
	exec("create table view_description_test.show_target (x varchar(5))")
	// The enclosing fixture owns database teardown, including early failures.
	reader, err := db.Conn(ctx)
	require.NoError(t, err)
	defer reader.Close()
	const show = "show columns from view_description_test.show_target"
	prepared, err := reader.PrepareContext(ctx, show)
	require.NoError(t, err)
	defer prepared.Close()
	_, err = reader.ExecContext(ctx, "prepare show_target_stmt from '"+show+"'")
	require.NoError(t, err)
	defer func() {
		_, err := reader.ExecContext(ctx, "deallocate prepare show_target_stmt")
		require.NoError(t, err)
	}()
	check := func(want string) {
		t.Helper()
		for _, query := range []struct {
			name string
			run  func() (*sql.Rows, error)
		}{
			{"binary prepared", func() (*sql.Rows, error) { return prepared.QueryContext(ctx) }},
			{"SQL prepared", func() (*sql.Rows, error) { return reader.QueryContext(ctx, "execute show_target_stmt") }},
			{"COM_QUERY", func() (*sql.Rows, error) { return reader.QueryContext(ctx, show) }},
		} {
			func() {
				rows, err := query.run()
				require.NoError(t, err, query.name)
				defer rows.Close()
				require.True(t, rows.Next(), query.name)
				var field, typ, nullable, key, defaultValue, extra, comment sql.NullString
				require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
				require.Equal(t, "x", field.String, query.name)
				require.Equal(t, want, typ.String, query.name)
				require.False(t, rows.Next(), query.name)
				require.NoError(t, rows.Err(), query.name)
			}()
		}
	}
	check("varchar(5)")
	exec("drop table view_description_test.show_target")
	exec("create view view_description_test.show_target as select x from view_description_test.show_source")
	exec("alter table view_description_test.show_source modify column x varchar(60)")
	var width int
	require.NoError(t, writer.QueryRowContext(ctx,
		"select character_maximum_length from information_schema.columns "+
			"where table_schema='view_description_test' and table_name='show_target'").Scan(&width))
	require.Equal(t, 60, width, "execution-time metadata is the independent control")
	check("varchar(60)")
	// A rebuilt View plan must also notice replacement by an ordinary table.
	exec("drop view view_description_test.show_target")
	exec("create table view_description_test.show_target (x bigint)")
	exec("drop table view_description_test.show_source")
	check("bigint")
	exec("drop table view_description_test.show_target")
	rows, err := prepared.QueryContext(ctx)
	if rows != nil {
		defer rows.Close()
		require.NoError(t, rows.Err())
	}
	require.Error(t, err, "a missing SHOW target must not return an empty or stale description")
}

func TestViewDescriptionPrivileges(t *testing.T) {
	embed.RunSingleCNBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		admin := openViewDescriptionDB(t, port, "dump:111")
		exec := func(q string) { t.Helper(); _, err := admin.ExecContext(ctx, q); require.NoError(t, err, q) }
		exec("create database view_description_priv")
		defer exec("drop database view_description_priv")
		exec("create table view_description_priv.src (x varchar(60))")
		exec("create view view_description_priv.v as select x from view_description_priv.src")
		exec("create user view_description_reader identified by 'reader_pass'")
		defer exec("drop user view_description_reader")
		exec("create role view_description_role")
		defer exec("drop role view_description_role")
		exec("grant view_description_role to view_description_reader")
		exec("grant connect on account * to view_description_role")
		reader := openViewDescriptionDB(t, port, "view_description_reader:reader_pass")
		_, err = reader.ExecContext(ctx, "set role view_description_role")
		require.NoError(t, err)
		_, err = reader.ExecContext(ctx, "use view_description_priv")
		require.NoError(t, err)
		var width int
		err = reader.QueryRowContext(ctx, "select character_maximum_length from information_schema.columns where table_schema='view_description_priv' and table_name='v'").Scan(&width)
		require.Error(t, err, "an invisible View must not be bound or exposed")
		exec("grant show tables on database view_description_priv to view_description_role")
		require.NoError(t, reader.QueryRowContext(ctx, "select character_maximum_length from information_schema.columns where table_schema='view_description_priv' and table_name='v'").Scan(&width))
		require.Equal(t, 60, width)
		var sourceValue string
		err = reader.QueryRowContext(ctx, "select x from view_description_priv.src").Scan(&sourceValue)
		require.Error(t, err, "metadata visibility must not grant source-table SELECT")

		t.Run("historical data uses current authorization", func(t *testing.T) {
			exec := func(q string) {
				t.Helper()
				_, err := admin.ExecContext(ctx, q)
				require.NoError(t, err, q)
			}
			reader, err := reader.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reader.Close()) })
			_, err = reader.ExecContext(ctx, "set role view_description_role")
			require.NoError(t, err)
			exec("insert into view_description_priv.src values ('old')")
			exec("grant select on view view_description_priv.v to view_description_role")
			exec("create snapshot view_description_priv_history for account sys")
			t.Cleanup(func() { cleanupViewDescriptionSQL(t, admin, "drop snapshot view_description_priv_history") })
			exec("update view_description_priv.src set x='new'")
			exec("alter table view_description_priv.src modify column x varchar(90)")

			current := "select x from view_description_priv.v"
			historical := current + " {snapshot='view_description_priv_history'}"
			read := func(q, want string) {
				t.Helper()
				var value string
				require.NoError(t, reader.QueryRowContext(ctx, q).Scan(&value), q)
				require.Equal(t, want, value, q)
			}
			denied := func(row *sql.Row) {
				t.Helper()
				var value string
				require.ErrorContains(t, row.Scan(&value), "do not have privilege")
			}
			metadata := "select character_maximum_length from information_schema.columns " +
				"{snapshot='view_description_priv_history'} " +
				"where table_schema='view_description_priv' and table_name='v' and column_name='x'"
			read(current, "new")
			read(historical, "old")
			read(metadata, "60")
			denied(reader.QueryRowContext(ctx, "select x from view_description_priv.src"))

			prepared, err := reader.PrepareContext(ctx, historical)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, prepared.Close()) })
			readPrepared := func() {
				t.Helper()
				var value string
				require.NoError(t, prepared.QueryRowContext(ctx).Scan(&value))
				require.Equal(t, "old", value)
			}
			readPrepared()
			exec("revoke select on view view_description_priv.v from view_description_role")
			denied(reader.QueryRowContext(ctx, current))
			denied(reader.QueryRowContext(ctx, historical))
			denied(prepared.QueryRowContext(ctx))
			// SHOW permission remains independent of SELECT and uses the old schema.
			read(metadata, "60")
			exec("grant select on view view_description_priv.v to view_description_role")
			readPrepared()
			exec("revoke view_description_role from view_description_reader")
			denied(reader.QueryRowContext(ctx, historical))
			denied(prepared.QueryRowContext(ctx))
			exec("grant view_description_role to view_description_reader")
			read(historical, "old")
			readPrepared()
		})
	})
}

func TestViewDescriptionUdfDatabaseContext(t *testing.T) {
	embed.RunSingleCNBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openViewDescriptionDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump:111")
		_, err = db.ExecContext(ctx, "create database view_description_udf")
		require.NoError(t, err)
		defer func() {
			_, dropErr := db.ExecContext(ctx, "drop database view_description_udf")
			require.NoError(t, dropErr)
		}()
		definition, err := db.Conn(ctx)
		require.NoError(t, err)
		defer definition.Close()
		_, err = definition.ExecContext(ctx, "use view_description_udf")
		require.NoError(t, err)
		_, err = definition.ExecContext(ctx, "create function f_answer() returns int language sql as '42'")
		require.NoError(t, err)
		_, err = definition.ExecContext(ctx, "create view v as select f_answer() as answer")
		require.NoError(t, err)
		expectedType := "bigint"
		checkShow := func(query string) {
			t.Helper()
			rows, queryErr := definition.QueryContext(ctx, query)
			require.NoError(t, queryErr, query)
			defer rows.Close()
			columns, colErr := rows.Columns()
			require.NoError(t, colErr)
			require.GreaterOrEqual(t, len(columns), 2)
			require.True(t, rows.Next())
			values := make([]sql.NullString, len(columns))
			targets := make([]any, len(columns))
			for i := range targets {
				targets[i] = &values[i]
			}
			require.NoError(t, rows.Scan(targets...))
			require.Equal(t, "answer", values[0].String)
			require.Equal(t, expectedType, values[1].String)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}
		checkShow("desc view_description_udf.v")

		query := "select count(*) from information_schema.columns where table_schema='view_description_udf' and table_name='v'"
		var count int
		require.NoError(t, definition.QueryRowContext(ctx, query).Scan(&count))
		require.Equal(t, 1, count, "the View's own default database must keep working")
		_, err = definition.ExecContext(ctx, "use mo_catalog")
		require.NoError(t, err)
		require.NoError(t, definition.QueryRowContext(ctx, query).Scan(&count))
		require.Equal(t, 1, count, "another caller database must not change View UDF binding")
		checkShow("desc view_description_udf.v")
		checkShow("show full columns from view_description_udf.v")
		_, err = db.ExecContext(ctx, "create database view_description_udf_caller")
		require.NoError(t, err)
		defer func() {
			_, dropErr := db.ExecContext(ctx, "drop database view_description_udf_caller")
			require.NoError(t, dropErr)
		}()
		_, err = definition.ExecContext(ctx, "use view_description_udf_caller")
		require.NoError(t, err)
		_, err = definition.ExecContext(ctx, "prepare view_udf_columns from 'show columns from view_description_udf.v'")
		require.NoError(t, err)
		defer definition.ExecContext(ctx, "deallocate prepare view_udf_columns")
		checkShow("execute view_udf_columns")
		prepared, err := definition.PrepareContext(ctx, "show columns from view_description_udf.v")
		require.NoError(t, err)
		defer prepared.Close()
		checkPrepared := func() {
			t.Helper()
			var field, typ, nullable, key, defaultValue, extra, comment sql.NullString
			require.NoError(t, prepared.QueryRowContext(ctx).Scan(
				&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
			require.Equal(t, "answer", field.String)
			require.Equal(t, expectedType, typ.String)
		}
		checkShow("desc view_description_udf.v")
		checkPrepared()
		_, err = definition.ExecContext(ctx,
			"create function f_answer() returns varchar(20) language sql as 'repeat(\"x\",7)'")
		require.NoError(t, err)
		checkShow("desc view_description_udf.v")
		checkShow("show full columns from view_description_udf.v")
		checkPrepared()
		_, err = definition.ExecContext(ctx, "use mo_catalog")
		require.NoError(t, err)
		checkPrepared()
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&count))
		require.Equal(t, 1, count, "a caller without a default database must also resolve the View UDF")

		_, err = definition.ExecContext(ctx, "use view_description_udf")
		require.NoError(t, err)
		_, err = definition.ExecContext(ctx, "drop function f_answer()")
		require.NoError(t, err)
		_, err = definition.ExecContext(ctx,
			"create function f_answer() returns varchar(9) language sql as 'repeat(\"x\",9)'")
		require.NoError(t, err)
		_, err = definition.ExecContext(ctx, "use mo_catalog")
		require.NoError(t, err)
		expectedType = "varchar(9)"
		checkShow("show full columns from view_description_udf.v")
		checkShow("execute view_udf_columns")
		checkPrepared()

		for _, callerDatabase := range []string{"view_description_udf", catalog.MO_CATALOG, ""} {
			for _, statement := range []string{
				"desc view_description_udf.v", "show full columns from view_description_udf.v",
			} {
				result, execErr := testutils.GetSQLExecutor(cn).Exec(ctx, statement,
					executor.Options{}.WithDatabase(callerDatabase).WithAccountID(0))
				require.NoError(t, execErr, "internal %q without frontend delegate: database %q", statement, callerDatabase)
				func() {
					defer result.Close()
					var found bool
					result.ReadRows(func(n int, cols []*vector.Vector) bool {
						require.Equal(t, 1, n)
						require.Equal(t, "answer", executor.GetStringRows(cols[0])[0])
						require.Equal(t, expectedType, executor.GetStringRows(cols[1])[0])
						found = true
						return true
					})
					require.True(t, found)
				}()
			}

			result, execErr := testutils.GetSQLExecutor(cn).Exec(ctx, query,
				executor.Options{}.WithDatabase(callerDatabase).WithAccountID(0))
			require.NoError(t, execErr, "internal executor without frontend delegate: database %q", callerDatabase)
			func() {
				defer result.Close()
				var found bool
				result.ReadRows(func(n int, cols []*vector.Vector) bool {
					require.Equal(t, 1, n)
					require.Equal(t, int64(1), executor.GetFixedRows[int64](cols[0])[0])
					found = true
					return true
				})
				require.True(t, found)
			}()
		}
	})
}

// Fail after the real replacement, while leaving transaction ownership to ExecTxn.
// This proves rollback/retry against storage, unlike an in-memory SQL recorder.
type failedViewColumnsUpgradeTxn struct {
	executor.TxnExecutor
	failure error
}

func (txn failedViewColumnsUpgradeTxn) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	result, err := txn.TxnExecutor.Exec(sql, opts)
	if err == nil && sql == strings.Replace(sysview.InformationSchemaColumnsDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1) {
		result.Close()
		return executor.Result{}, txn.failure
	}
	return result, err
}

func testViewColumnsUpgradeRollback(t *testing.T, ctx context.Context, sqlExecutor executor.SQLExecutor, tenantID uint32, legacyDDL string) {
	t.Helper()
	// Run the tenant-upgrade transaction as the sys account, mirroring the production
	// driver (service.MaybeUpgradeTenant scopes the txn to System_Account and targets
	// the tenant via the tenantID passed to HandleTenantUpgrade, whose per-tenant
	// statements carry UpgradeStatementOption(tenantID)). An upgrade entry's cluster-wide
	// protocol-version check runs mo_ctl, which only the sys account may execute (#28985).
	opts := executor.Options{}.WithDatabase(catalog.MO_CATALOG).
		WithAccountID(catalog.System_Account).WithWaitCommittedLogApplied()
	definition := func() string {
		t.Helper()
		var exists bool
		var ddl string
		require.NoError(t, sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			var err error
			exists, ddl, err = versions.CheckViewDefinition(txn, tenantID, "information_schema", "columns")
			return err
		}, opts))
		require.True(t, exists, "failed migration must not leave COLUMNS missing")
		return ddl
	}
	require.Equal(t, legacyDDL, definition())
	entry := versions.InformationSchemaColumnsUpgradeEntry()
	injected := errors.New("injected COLUMNS creation failure")
	err := sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		return entry.Upgrade(failedViewColumnsUpgradeTxn{txn, injected}, tenantID)
	}, opts)
	require.ErrorIs(t, err, injected)
	require.Equal(t, legacyDDL, definition(), "the replacement must roll back on failure")
	for i := 0; i < 2; i++ {
		require.NoError(t, sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			if i == 1 {
				// Exact readiness must bypass DDL when the handler is replayed.
				txn = failedViewColumnsUpgradeTxn{txn, injected}
			}
			return entry.Upgrade(txn, tenantID)
		}, opts))
		require.Equal(t, strings.Replace(sysview.InformationSchemaColumnsDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1), definition())
	}
}

func TestViewDescriptionSubscription(t *testing.T) {
	embed.RunSingleCNBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer func() { cancel() }()
		// Every phase owns its execution budget: a slow runner needs longer than
		// one budget for all of them. Connections and prepared statements stay
		// open across the phases.
		nextPhase := func() {
			cancel()
			ctx, cancel = context.WithTimeout(context.Background(), 90*time.Second)
		}
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		sys := openViewDescriptionDB(t, port, "dump:111")
		exec := func(q string) { t.Helper(); _, err := sys.ExecContext(ctx, q); require.NoError(t, err, q) }
		cleanup := func(t *testing.T, db *sql.DB, q string) {
			t.Helper()
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			if _, err := db.ExecContext(cleanupCtx, q); err != nil {
				t.Errorf("cleanup %s: %v", q, err)
			}
		}
		// Verify teardown before the enclosing fixture destroys the cluster.
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			var count int
			require.NoError(t, sys.QueryRowContext(cleanupCtx,
				"select count(*) from mo_catalog.mo_account where account_name='view_description_sub'").Scan(&count))
			require.Zero(t, count, "the subscriber account must be removed")
			require.NoError(t, sys.QueryRowContext(cleanupCtx,
				"select count(*) from mo_catalog.mo_database where datname='view_description_pub'").Scan(&count))
			require.Zero(t, count, "the publisher database must be removed")
		}()
		exec("create account view_description_sub admin_name='admin' identified by '111'")
		defer cleanup(t, sys, "drop account view_description_sub")
		exec("create database view_description_pub")
		defer cleanup(t, sys, "drop database view_description_pub")
		exec("create table view_description_pub.src (x varchar(5) character set utf8mb4 collate utf8mb4_general_ci)")
		exec("insert into view_description_pub.src values ('old')")
		exec("create table view_description_pub.charset_src (mb4 varchar(5) character set utf8mb4 collate utf8mb4_general_ci, mb4_bin varchar(5) character set utf8mb4 collate utf8mb4_bin, legacy varchar(5) character set utf8, raw varbinary(5), txt text)")
		exec("create view view_description_pub.charset_v as select mb4, mb4_bin, legacy, raw, txt from view_description_pub.charset_src")
		exec("create table view_description_pub.bad_src (x int)")
		exec("create view view_description_pub.v as select x from view_description_pub.src")
		exec("create view view_description_pub.bad_view as select x from view_description_pub.bad_src")
		exec("create publication view_description_publication database view_description_pub account view_description_sub")
		defer cleanup(t, sys, "drop publication view_description_publication")
		subscriber := openViewDescriptionDB(t, port, "view_description_sub#admin#accountadmin:111")
		_, err = subscriber.ExecContext(ctx, "create database subscribed from sys publication view_description_publication")
		require.NoError(t, err)
		defer cleanup(t, subscriber, "drop database subscribed")
		t.Run("qualified publisher source without local database", func(t *testing.T) {
			var value string
			require.NoError(t, subscriber.QueryRowContext(ctx, "select x from subscribed.v").Scan(&value))
			require.Equal(t, "old", value)
		})
		// Simulate a tenant whose V58 COLUMNS definition has not yet been migrated,
		// while all SQL and table functions execute on this newer CN.
		var tenantID uint32
		require.NoError(t, sys.QueryRowContext(ctx,
			"select account_id from mo_catalog.mo_account where account_name='view_description_sub'").Scan(&tenantID))
		sqlExecutor := testutils.GetSQLExecutor(cn)
		replaceColumns := func(ctx context.Context, ddl string) error {
			return sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
				for _, statement := range []string{"drop view if exists information_schema.COLUMNS", ddl} {
					res, execErr := txn.Exec(statement, versions.UpgradeStatementOption(tenantID))
					if execErr != nil {
						return execErr
					}
					res.Close()
				}
				return nil
			}, executor.Options{}.WithDatabase(catalog.MO_CATALOG).
				WithAccountID(tenantID).WithWaitCommittedLogApplied())
		}
		// This test owns the subscriber. Dropping the account also removes its
		// COLUMNS view on failure, while the fixture quarantines failed scenarios.
		require.NoError(t, replaceColumns(ctx, sysview.InformationSchemaColumnsV58DDL()))
		var legacyColumn string
		require.NoError(t, subscriber.QueryRowContext(ctx,
			"select column_name from information_schema.columns where table_schema='subscribed' and table_name='v'").Scan(&legacyColumn))
		require.Equal(t, "x", legacyColumn)
		// The historical system template is still V58, but its View must be
		// described using the source visible at that snapshot after migration.
		exec("alter table view_description_pub.src modify column x varchar(7)")
		_, err = subscriber.ExecContext(ctx, "create snapshot view_description_legacy_columns for account")
		require.NoError(t, err)
		defer cleanup(t, subscriber, "drop snapshot view_description_legacy_columns")
		exec("alter table view_description_pub.src modify column x varchar(5)")
		// Compare the historical projection with the new one on the same CN.
		// Publisher View, subscription table and subscription View must all
		// agree on the supported character-set selector variants.
		type charsetColumn struct {
			name, charset, collation string
		}
		readCharsets := func(db *sql.DB, schema, table string) []charsetColumn {
			t.Helper()
			rows, err := db.QueryContext(ctx,
				"select column_name, character_set_name, collation_name from information_schema.columns "+
					"where table_schema=? and table_name=? order by ordinal_position", schema, table)
			require.NoError(t, err)
			defer rows.Close()
			var columns []charsetColumn
			for rows.Next() {
				var name string
				var charset, collation sql.NullString
				require.NoError(t, rows.Scan(&name, &charset, &collation))
				columns = append(columns, charsetColumn{name, charset.String, collation.String})
			}
			require.NoError(t, rows.Err())
			return columns
		}
		selectorRows, err := sys.QueryContext(ctx,
			"select internal_column_character_set(atttyp) from mo_catalog.mo_columns "+
				"where att_database='view_description_pub' and att_relname='charset_src' and attname in ('mb4','mb4_bin','legacy','raw')")
		require.NoError(t, err)
		var selectors []int64
		func() {
			defer selectorRows.Close()
			for selectorRows.Next() {
				var selector int64
				require.NoError(t, selectorRows.Scan(&selector))
				selectors = append(selectors, selector)
			}
			require.NoError(t, selectorRows.Err())
		}()
		// DDL exposes explicit utf8mb4-bin (1), binary (2), and utf8 /
		// utf8mb4-general (3). Legacy selector 0 is covered by the DDL UT.
		require.ElementsMatch(t, []int64{1, 2, 3, 3}, selectors)
		publisherTable := readCharsets(sys, "view_description_pub", "charset_src")
		require.Len(t, publisherTable, 5)
		publisherView := readCharsets(sys, "view_description_pub", "charset_v")
		require.Equal(t, publisherTable, publisherView)
		legacySubscriptionView := readCharsets(subscriber, "subscribed", "charset_v")
		require.Len(t, legacySubscriptionView, len(publisherView),
			"pre-refresh the subscriber must still project the same ordered column list")
		for i, c := range legacySubscriptionView {
			require.Equal(t, publisherView[i].name, c.name)
			if c.name != "raw" {
				require.Equal(t, publisherView[i], c,
					"non-binary column %q must match the publisher in every persisted COLUMNS generation", c.name)
				continue
			}
			// raw is the varbinary column (selector 2 of
			// internal_column_character_set). Until the subscriber's persisted
			// COLUMNS text is rebuilt by the V109/V118 MODIFY_VIEW refresh, the
			// historical selector projection renders 'binary'; the current
			// projection renders NULL (read as "" here, NullString). Both are
			// valid pre-refresh states; charset/collation must stay consistent.
			require.True(t, c.charset == "binary" || c.charset == "",
				"raw charset %q is neither the historical 'binary' projection nor the refreshed NULL", c.charset)
			require.Equal(t, c.charset, c.collation,
				"raw charset/collation must stay consistent in every projection")
		}
		require.Equal(t, "utf8mb4", publisherTable[0].charset)
		require.Equal(t, "utf8mb4_general_ci", publisherTable[0].collation)
		require.Equal(t, "", publisherTable[3].charset, "binary-family columns render NULL charset in information_schema (#31160)")
		require.Equal(t, "", publisherTable[3].collation, "binary-family columns render NULL collation in information_schema (#31160)")

		nextPhase() // upgrades of the COLUMNS view
		testViewColumnsUpgradeRollback(t, ctx, sqlExecutor, tenantID, sysview.InformationSchemaColumnsV58DDL())
		checkHistoricalColumnsWidth := func() {
			t.Helper()
			var historicalWidth int
			require.NoError(t, subscriber.QueryRowContext(ctx,
				"select character_maximum_length from information_schema.columns {snapshot='view_description_legacy_columns'} "+
					"where table_schema='subscribed' and table_name='v' and column_name='x'").Scan(&historicalWidth))
			require.Equal(t, 7, historicalWidth, "an old system template must not resurrect creation-time View columns")
		}
		// Both published and intermediate legacy definitions converge directly to
		// the final view, including rollback and repeated execution.
		checkHistoricalColumnsWidth()
		require.NoError(t, replaceColumns(ctx, sysview.InformationSchemaColumnsV100DDL()))
		testViewColumnsUpgradeRollback(t, ctx, sqlExecutor, tenantID, sysview.InformationSchemaColumnsV100DDL())
		require.Equal(t, publisherTable, readCharsets(subscriber, "subscribed", "charset_src"))
		refreshedSubscriptionView := readCharsets(subscriber, "subscribed", "charset_v")
		require.Equal(t, publisherView, refreshedSubscriptionView,
			"the V109/V118 refresh must converge the subscription projection to the publisher's NULL charset/collation (#31160)")
		for i, c := range legacySubscriptionView {
			if c.name == "raw" && c.charset == "binary" {
				require.NotEqual(t, c, refreshedSubscriptionView[i],
					"a column that still carried the historical 'binary' projection must be rewritten by the native refresh")
			}
		}
		checkHistoricalColumnsWidth()

		nextPhase() // historical Views
		// The snapshot belongs to the subscriber, but the View's source database
		// belongs to the publisher. Database existence and relation binding must
		// use the same account and historical timestamp.
		_, err = subscriber.ExecContext(ctx, "create snapshot view_description_sub_history for account")
		require.NoError(t, err)
		defer cleanup(t, subscriber, "drop snapshot view_description_sub_history")
		exec("alter table view_description_pub.src modify column x varchar(60)")
		checkHistoricalView := func(snapshotName string, wantWidth int) {
			t.Helper()
			conn, err := subscriber.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			var column string
			var width int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select column_name, character_maximum_length from information_schema.columns {snapshot = '"+snapshotName+"'} "+
					"where table_schema='subscribed' and table_name='v'").Scan(&column, &width))
			require.Equal(t, "x", column)
			require.Equal(t, wantWidth, width)
			warnings, err := conn.QueryContext(ctx, "show warnings")
			require.NoError(t, err)
			defer warnings.Close()
			for warnings.Next() {
				var level, message string
				var code int
				require.NoError(t, warnings.Scan(&level, &code, &message))
				require.NotEqual(t, 1356, code, "a valid historical subscription View must not be skipped")
			}
			require.NoError(t, warnings.Err())
		}
		checkHistoricalView("view_description_sub_history", 5)
		publisherConn, err := sys.Conn(ctx)
		require.NoError(t, err)
		defer publisherConn.Close()
		_, err = publisherConn.ExecContext(ctx, "use view_description_pub")
		require.NoError(t, err)
		_, err = publisherConn.ExecContext(ctx, "alter view v as select x as changed from src")
		require.NoError(t, err)
		checkHistoricalView("view_description_sub_history", 5)
		_, err = publisherConn.ExecContext(ctx, "drop view v")
		require.NoError(t, err)
		checkHistoricalView("view_description_sub_history", 5)
		_, err = publisherConn.ExecContext(ctx, "create view v as select x from src")
		require.NoError(t, err)
		// An unrelated same-named empty database in the subscriber must never
		// substitute for the publisher's source catalog at a later snapshot.
		_, err = subscriber.ExecContext(ctx, "create database view_description_pub")
		require.NoError(t, err)
		defer cleanup(t, subscriber, "drop database view_description_pub")
		var field, typ, nullable, key, defaultValue, extra, comment sql.NullString
		require.NoError(t, subscriber.QueryRowContext(ctx, "desc subscribed.v").Scan(
			&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
		require.Equal(t, "x", field.String)
		require.Equal(t, "varchar(60)", typ.String)
		showStmt, err := subscriber.PrepareContext(ctx, "show columns from subscribed.v")
		require.NoError(t, err)
		defer showStmt.Close()
		checkSubscribedShow := func(want string) {
			rows, err := showStmt.QueryContext(ctx)
			require.NoError(t, err)
			defer rows.Close()
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
			require.Equal(t, "x", field.String)
			require.Equal(t, want, typ.String)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}
		checkSubscribedShow("varchar(60)")
		checkSubscribedShow("varchar(60)")
		// System View columns remain sourced from the catalog, not regenerated
		// from the internal SQL used to populate the View.
		rows, err := subscriber.QueryContext(ctx, "desc mo_catalog.mo_variables")
		require.NoError(t, err)
		func() {
			defer rows.Close()
			var found bool
			for rows.Next() {
				require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &defaultValue, &extra, &comment))
				found = found || field.String == "configuration_id"
			}
			require.NoError(t, rows.Err())
			require.True(t, found)
		}()
		nextPhase() // invalid Views and privileges
		exec("drop table view_description_pub.bad_src")
		query := "select character_maximum_length from information_schema.columns where table_schema='subscribed' and table_name='v' and column_name='x'"
		var width int
		require.NoError(t, subscriber.QueryRowContext(ctx, query).Scan(&width), "a filtered-out invalid View must not be bound")
		require.Equal(t, 60, width)
		prepared, err := subscriber.PrepareContext(ctx, query)
		require.NoError(t, err)
		defer prepared.Close()
		_, err = subscriber.ExecContext(ctx, "create snapshot view_description_sub_same_name for account")
		require.NoError(t, err)
		defer cleanup(t, subscriber, "drop snapshot view_description_sub_same_name")
		exec("alter table view_description_pub.src modify column x varchar(90)")
		checkHistoricalView("view_description_sub_same_name", 60)
		checkSubscribedShow("varchar(90)")
		require.NoError(t, prepared.QueryRowContext(ctx).Scan(&width))
		require.Equal(t, 90, width)
		// Batch metadata scans omit invalid Views, but retain a diagnostic for
		// the client. Keep both queries on the same connection for SHOW WARNINGS.
		warningConn, err := subscriber.Conn(ctx)
		require.NoError(t, err)
		defer warningConn.Close()
		func() {
			rows, err := warningConn.QueryContext(ctx,
				"select distinct table_name from information_schema.columns where table_schema='subscribed'")
			require.NoError(t, err)
			defer rows.Close()
			var names []string
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				names = append(names, name)
			}
			require.NoError(t, rows.Err())
			require.Contains(t, names, "v")
			require.NotContains(t, names, "bad_view")
		}()
		func() {
			rows, err := warningConn.QueryContext(ctx, "show warnings")
			require.NoError(t, err)
			defer rows.Close()
			var found, warningCount int
			for rows.Next() {
				warningCount++
				var level, message string
				var code int
				require.NoError(t, rows.Scan(&level, &code, &message))
				if level == "Warning" && code == 1356 && strings.Contains(message, "bad_view") {
					found++
				}
			}
			require.NoError(t, rows.Err())
			require.Equal(t, 1, warningCount, "one warning per skipped View")
			require.Equal(t, 1, found, "the skipped invalid View must produce warning 1356")
		}()

		_, err = subscriber.ExecContext(ctx, "create role metadata_reader")
		require.NoError(t, err)
		_, err = subscriber.ExecContext(ctx, "create user metadata_user identified by 'reader_pass'")
		require.NoError(t, err)
		defer cleanup(t, subscriber, "drop user metadata_user")
		defer cleanup(t, subscriber, "drop role metadata_reader")
		_, err = subscriber.ExecContext(ctx, "grant metadata_reader to metadata_user")
		require.NoError(t, err)
		_, err = subscriber.ExecContext(ctx, "grant connect on account * to metadata_reader")
		require.NoError(t, err)
		reader := openViewDescriptionDB(t, port, "view_description_sub#metadata_user#metadata_reader:reader_pass")
		_, err = reader.ExecContext(ctx, "set role metadata_reader")
		require.NoError(t, err)
		defer reader.Close()
		err = reader.QueryRowContext(ctx, query).Scan(&width)
		require.Error(t, err, "an invisible subscription View must not be bound or exposed")
		hiddenConn, err := reader.Conn(ctx)
		require.NoError(t, err)
		defer hiddenConn.Close()
		func() {
			hiddenRows, queryErr := hiddenConn.QueryContext(ctx,
				"select table_name from information_schema.columns where table_schema='subscribed'")
			require.NoError(t, queryErr)
			defer hiddenRows.Close()
			for hiddenRows.Next() {
				var name string
				require.NoError(t, hiddenRows.Scan(&name))
				require.NotEqual(t, "bad_view", name)
			}
			require.NoError(t, hiddenRows.Err())
		}()
		hiddenWarnings, err := hiddenConn.QueryContext(ctx, "show warnings")
		require.NoError(t, err)
		defer hiddenWarnings.Close()
		for hiddenWarnings.Next() {
			var level, message string
			var code int
			require.NoError(t, hiddenWarnings.Scan(&level, &code, &message))
			require.NotContains(t, message, "bad_view", "hidden View names must not leak through warnings")
			require.NotEqual(t, 1356, code, "hidden Views must not be described")
		}
		require.NoError(t, hiddenWarnings.Err())
		_, err = subscriber.ExecContext(ctx, "grant show tables on database subscribed to metadata_reader")
		require.NoError(t, err)
		require.NoError(t, reader.QueryRowContext(ctx, query).Scan(&width))
		require.Equal(t, 90, width)
		// The following scenarios own their execution budgets. Ending the setup
		// budget here also exercises that independence on every run.
		cancel()
		if !t.Run("historical publication authorization and source", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			exec := func(t *testing.T, q string) {
				t.Helper()
				_, err := sys.ExecContext(ctx, q)
				require.NoError(t, err, q)
			}
			conn, err := subscriber.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			exec(t, "create database view_description_remapped")
			defer cleanup(t, sys, "drop database view_description_remapped")
			exec(t, "create table view_description_remapped.src (x varchar(37))")
			exec(t, "insert into view_description_remapped.src values ('remapped-value')")
			exec(t, "create view view_description_remapped.v as select x from view_description_remapped.src")
			_, err = conn.ExecContext(ctx, "create snapshot view_description_pub_auth for account")
			require.NoError(t, err)
			defer cleanup(t, subscriber, "drop snapshot view_description_pub_auth")
			exec(t, "alter table view_description_pub.src modify column x varchar(120)")
			exec(t, "update view_description_pub.src set x='new'")
			history := "select x from subscribed.v {snapshot='view_description_pub_auth'}"
			prepared, err := conn.PrepareContext(ctx, history)
			require.NoError(t, err)
			defer prepared.Close()
			check := func(t *testing.T, allowed bool) {
				t.Helper()
				var value string
				for _, query := range []func() *sql.Row{
					func() *sql.Row { return conn.QueryRowContext(ctx, history) },
					func() *sql.Row { return prepared.QueryRowContext(ctx) },
				} {
					err := query().Scan(&value)
					if allowed {
						require.NoError(t, err)
						require.Equal(t, "old", value)
					} else {
						require.Error(t, err)
					}
				}
				for _, hint := range []string{"", " {snapshot='view_description_pub_auth'}"} {
					var count int
					require.NoError(t, conn.QueryRowContext(ctx,
						"select count(*) from information_schema.columns"+hint+
							" where table_schema='subscribed' and table_name='v'").Scan(&count))
					if allowed {
						require.Equal(t, 1, count)
					} else {
						require.Zero(t, count, "historical schema must not revive current publication eligibility")
					}
				}
			}
			check(t, true)
			var historicalWidth int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select character_maximum_length from information_schema.columns {snapshot='view_description_pub_auth'} "+
					"where table_schema='subscribed' and table_name='v'").Scan(&historicalWidth))
			require.Equal(t, 90, historicalWidth, "current authorization must not replace historical schema T")
			for _, tc := range []struct{ name, revoke, restore string }{
				{"membership", "alter publication view_description_publication account drop view_description_sub", "alter publication view_description_publication account add view_description_sub"},
				{"table scope", "alter publication view_description_publication table src", "alter publication view_description_publication table src,v"},
				{"publication", "drop publication view_description_publication", "create publication view_description_publication database view_description_pub account view_description_sub"},
			} {
				if !t.Run(tc.name, func(t *testing.T) {
					exec(t, tc.revoke)
					defer cleanup(t, sys, tc.restore)
					check(t, false)
				}) {
					return
				}
				check(t, true)
			}
			if !t.Run("older data transaction uses current eligibility", func(t *testing.T) {
				_, err := conn.ExecContext(ctx, "set session transaction_isolation='REPEATABLE-READ'")
				require.NoError(t, err)
				tx, err := conn.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer tx.Rollback()
				var count int
				query := "select count(*) from information_schema.columns where table_schema='subscribed' and table_name='v'"
				require.NoError(t, tx.QueryRowContext(ctx, query).Scan(&count))
				require.Equal(t, 1, count)
				exec(t, "alter publication view_description_publication account drop view_description_sub")
				restored := false
				defer func() {
					if !restored {
						cleanup(t, sys, "alter publication view_description_publication account add view_description_sub")
					}
				}()
				require.NoError(t, tx.QueryRowContext(ctx, query).Scan(&count))
				require.Zero(t, count)
				var value string
				require.ErrorContains(t, tx.QueryRowContext(ctx, "select x from subscribed.v").Scan(&value), "not allowed to subscribe")
				require.ErrorContains(t, prepared.QueryRowContext(ctx).Scan(&value), "not allowed to subscribe")
				exec(t, "alter publication view_description_publication account add view_description_sub")
				restored = true
				require.NoError(t, tx.QueryRowContext(ctx, "select x from subscribed.v").Scan(&value))
				require.Equal(t, "new", value)
				require.NoError(t, prepared.QueryRowContext(ctx).Scan(&value))
				require.Equal(t, "old", value)
				require.NoError(t, tx.QueryRowContext(ctx, query).Scan(&count))
				require.Equal(t, 1, count)
			}) {
				return
			}
			// Authorization and source remapping own separate execution budgets.
			// Keep the prepared statement and connection across the phase boundary.
			cancel()
			sourceCtx, sourceCancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer sourceCancel()
			ctx = sourceCtx
			defer func() {
				cleanup(t, sys, "drop publication view_description_publication")
				cleanup(t, sys, "create publication view_description_publication database view_description_pub account view_description_sub")
			}()
			exec(t, "drop publication view_description_publication")
			exec(t, "create publication view_description_publication database view_description_remapped account view_description_sub")
			var value string
			require.NoError(t, prepared.QueryRowContext(ctx).Scan(&value))
			require.Equal(t, "remapped-value", value)
			var width int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select character_maximum_length from information_schema.columns {snapshot='view_description_pub_auth'} "+
					"where table_schema='subscribed' and table_name='v'").Scan(&width))
			require.Equal(t, 37, width, "historical columns must describe the source admitted by SELECT")
			t.Run("alias membership remains historical", func(t *testing.T) {
				_, err := subscriber.ExecContext(ctx, "drop database subscribed")
				require.NoError(t, err)
				defer cleanup(t, subscriber, "create database subscribed from sys publication view_description_publication")
				_, err = subscriber.ExecContext(ctx, "create database subscribed_late from sys publication view_description_publication")
				require.NoError(t, err)
				defer cleanup(t, subscriber, "drop database subscribed_late")
				var count int
				for _, tc := range []struct {
					name, hint string
					expected   int
				}{
					{"subscribed", "", 0},
					{"subscribed_late", "", 1},
					{"subscribed", "{snapshot='view_description_pub_auth'}", 1},
					{"subscribed_late", "{snapshot='view_description_pub_auth'}", 0},
				} {
					require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.columns "+tc.hint+
						" where table_schema=? and table_name='v'", tc.name).Scan(&count))
					require.Equal(t, tc.expected, count, tc.name+tc.hint)
				}
			})
		}) {
			return
		}
		if !t.Run("cached historical alias ignores denied current replacement", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			testHistoricalSubscriptionCachedAlias(t, ctx, sys, subscriber)
		}) {
			return
		}
		if !t.Run("cross-account snapshot metadata namespace", func(t *testing.T) {
			testSnapshotMetadataNamespace(t, sys, subscriber)
		}) {
			return
		}
		t.Run("historical foreign source remapping", func(t *testing.T) {
			testHistoricalSubscriptionForeignSource(t, sys, subscriber)
		})
	})
}
