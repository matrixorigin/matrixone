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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestShowCountWarningsErrors(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err)
		}
		fail := func(t *testing.T, stmt string, code uint16) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, code, mysqlErr.Number)
		}
		countOn := func(t *testing.T, conn *sql.Conn, stmt, column string, want uint64) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, stmt)
			require.NoError(t, err)
			defer rows.Close()
			columns, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, []string{column}, columns)
			require.True(t, rows.Next())
			var got uint64
			require.NoError(t, rows.Scan(&got))
			require.Equal(t, want, got)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}
		count := func(t *testing.T, stmt, column string, want uint64) {
			t.Helper()
			countOn(t, conn, stmt, column, want)
		}
		warningCount := func(t *testing.T, want uint64) {
			t.Helper()
			count(t, "SHOW COUNT(*) WARNINGS", "@@session.warning_count", want)
		}
		errorCount := func(t *testing.T, want uint64) {
			t.Helper()
			count(t, "SHOW COUNT(*) ERRORS", "@@session.error_count", want)
		}
		messages := func(t *testing.T, stmt string, levels ...string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, stmt)
			require.NoError(t, err)
			defer rows.Close()
			var got []string
			for rows.Next() {
				var level, message string
				var code uint16
				require.NoError(t, rows.Scan(&level, &code, &message))
				got = append(got, level)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, levels, got)
		}
		exec(t, "CREATE DATABASE diag_count_test")
		defer exec(t, "DROP DATABASE diag_count_test")
		exec(t, "USE diag_count_test")
		exec(t, "CREATE TABLE src (n INT PRIMARY KEY)")
		exec(t, "INSERT INTO src VALUES (1)")

		t.Run("warning_count_statement", func(t *testing.T) {
			exec(t, "CREATE TABLE IF NOT EXISTS src (n INT)")
			warningCount(t, 1)
			warningCount(t, 1)
			errorCount(t, 0)
			messages(t, "SHOW WARNINGS", "Note")
			count(t, "SELECT @@warning_count", "@@warning_count", 1)
			warningCount(t, 0)
		})
		t.Run("error_count_statement", func(t *testing.T) {
			fail(t, "CREATE TABLE src (n INT)", 1050)
			errorCount(t, 1)
			errorCount(t, 1)
			warningCount(t, 1)
			messages(t, "SHOW ERRORS LIMIT 1", "Error")
			messages(t, "SHOW WARNINGS", "Error")
			exec(t, "SELECT 1")
			errorCount(t, 0)
		})
		t.Run("error_count_variable", func(t *testing.T) {
			for _, variable := range []string{"@@error_count", "@@session.error_count", "@@local.error_count"} {
				fail(t, "CREATE TABLE src (n INT)", 1050)
				var got uint64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT "+variable).Scan(&got))
				require.EqualValues(t, 1, got)
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT "+variable).Scan(&got))
				require.Zero(t, got)
			}
			_, err := conn.ExecContext(ctx, "SET @@error_count = 1")
			require.ErrorContains(t, err, "read only")
			errorCount(t, 1)
		})
		t.Run("global_error_count_rejected", func(t *testing.T) {
			var value uint64
			require.ErrorContains(t, conn.QueryRowContext(ctx, "SELECT @@GLOBAL.error_count").Scan(&value), "system variable is session")
			errorCount(t, 1)
		})
		t.Run("failed_diagnostic_limit", func(t *testing.T) {
			for _, stmt := range []string{"SHOW WARNINGS LIMIT -1", "SHOW ERRORS LIMIT 1.5", "SHOW ERRORS LIMIT -1, 2"} {
				t.Run(stmt, func(t *testing.T) {
					exec(t, "CREATE TABLE IF NOT EXISTS src (n INT)")
					warningCount(t, 1)
					for i := 0; i < 3; i++ {
						_, err := conn.ExecContext(ctx, stmt)
						var mysqlErr *mysql.MySQLError
						require.ErrorAs(t, err, &mysqlErr)
						require.Contains(t, mysqlErr.Message, "SHOW diagnostics LIMIT")
						warningCount(t, 1)
						errorCount(t, 1)
						messages(t, "SHOW WARNINGS", "Error")
						var level, message string
						var code uint16
						require.NoError(t, conn.QueryRowContext(ctx, "SHOW ERRORS").Scan(&level, &code, &message))
						require.Equal(t, "Error", level)
						require.Equal(t, mysqlErr.Number, code)
						require.Equal(t, mysqlErr.Message, message)
					}
				})
			}
		})
		t.Run("mixed_conditions", func(t *testing.T) {
			exec(t, "SET sql_mode = ''")
			fail(t, "CREATE TABLE bad_enum (a ENUM('x','x'), b ENUM('y') DEFAULT 'missing')", 1067)
			warningCount(t, 2)
			errorCount(t, 1)
			messages(t, "SHOW ERRORS LIMIT 0,1", "Error")
			messages(t, "SHOW WARNINGS LIMIT 1 OFFSET 1", "Error")
			messages(t, "SHOW WARNINGS LIMIT 0")
			messages(t, "SHOW WARNINGS", "Note", "Error")
			var warnings, errors uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@warning_count, @@error_count").Scan(&warnings, &errors))
			require.EqualValues(t, 2, warnings)
			require.EqualValues(t, 1, errors)
			messages(t, "SHOW ERRORS")
		})
		t.Run("zero_retention", func(t *testing.T) {
			exec(t, "SET max_error_count = 0")
			defer exec(t, "SET max_error_count = DEFAULT")
			fail(t, "CREATE TABLE src (n INT)", 1050)
			warningCount(t, 1)
			errorCount(t, 1)
			messages(t, "SHOW WARNINGS")
			messages(t, "SHOW ERRORS")
			count(t, "SELECT @@error_count", "@@error_count", 1)
			errorCount(t, 0)
			exec(t, "CREATE TABLE IF NOT EXISTS src (n INT)")
			warningCount(t, 1)
			errorCount(t, 0)
		})
		t.Run("prepared_variable", func(t *testing.T) {
			exec(t, "PREPARE diag_read FROM 'SELECT @@error_count + @@warning_count AS total'")
			defer exec(t, "DEALLOCATE PREPARE diag_read")
			fail(t, "CREATE TABLE src (n INT)", 1050)
			count(t, "EXECUTE diag_read", "total", 2)
			count(t, "EXECUTE diag_read", "total", 0)
		})
		t.Run("prepared_binary_variable", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, "SELECT @@error_count")
			require.NoError(t, err)
			defer stmt.Close()
			fail(t, "CREATE TABLE src (n INT)", 1050)
			var value uint64
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&value))
			require.EqualValues(t, 1, value)
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&value))
			require.Zero(t, value)
		})
		t.Run("prepared_show_rejected", func(t *testing.T) {
			fail(t, "PREPARE diag_show FROM 'SHOW COUNT(*) ERRORS'", 1295)
			fail(t, "PREPARE diag_show FROM 'SHOW COUNT(*) WARNINGS'", 1295)
		})
		t.Run("procedure_scope", func(t *testing.T) {
			exec(t, "CREATE PROCEDURE diag_proc() 'BEGIN CREATE TABLE IF NOT EXISTS src (n INT); SELECT @@warning_count AS warning_total, @@error_count AS error_total; END'")
			defer exec(t, "DROP PROCEDURE diag_proc")
			var warnings, errors uint64
			require.NoError(t, conn.QueryRowContext(ctx, "CALL diag_proc()").Scan(&warnings, &errors))
			require.EqualValues(t, 1, warnings)
			require.Zero(t, errors)
		})
		t.Run("saved_diagnostic_counts", func(t *testing.T) {
			for _, tc := range []struct {
				name, stmt, header, producer string
				fails                        bool
			}{
				{"warnings", "SHOW COUNT(*) WARNINGS", "@@session.warning_count", "CREATE TABLE IF NOT EXISTS diag_count_test.src (n INT)", false},
				{"errors", "SHOW COUNT(*) ERRORS", "@@session.error_count", "CREATE TABLE diag_count_test.src (n INT)", true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					savedConn, err := db.Conn(ctx)
					require.NoError(t, err)
					defer savedConn.Close()
					_, err = savedConn.ExecContext(ctx, "SET save_query_result = 'on'")
					require.NoError(t, err)
					defer func() {
						_, err := savedConn.ExecContext(ctx, "SET save_query_result = 'off'")
						require.NoError(t, err)
					}()
					_, err = savedConn.ExecContext(ctx, tc.producer)
					if tc.fails {
						var mysqlErr *mysql.MySQLError
						require.ErrorAs(t, err, &mysqlErr)
						require.EqualValues(t, 1050, mysqlErr.Number)
					} else {
						require.NoError(t, err)
					}
					countOn(t, savedConn, tc.stmt, tc.header, 1)
					countOn(t, savedConn, "SELECT * FROM result_scan(last_query_id()) AS saved", tc.header, 1)
				})
			}
		})
		t.Run("show_variables", func(t *testing.T) {
			fail(t, "CREATE TABLE src (n INT)", 1050)
			var name, value string
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW SESSION VARIABLES LIKE 'error_count'").Scan(&name, &value))
			require.Equal(t, "error_count", name)
			require.Equal(t, "1", value)
			rows, err := conn.QueryContext(ctx, "SHOW GLOBAL VARIABLES LIKE 'error_count'")
			require.NoError(t, err)
			defer rows.Close()
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	})
}
