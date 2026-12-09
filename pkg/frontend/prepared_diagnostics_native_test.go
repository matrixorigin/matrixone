//go:build integration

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

package frontend_test

import (
	"context"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestUnsupportedPreparePreservesDiagnosticsNative(t *testing.T) {
	runNativeViewSchemaCluster(t, func(cn embed.ServiceOperator, _ cnservice.Service) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		db := openNativeViewSchemaSQL(t, ctx, cn, "dump:111", "")
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		assertWireError := func(t *testing.T, err error, code uint16, state string) {
			t.Helper()
			var wireErr *mysql.MySQLError
			require.ErrorAs(t, err, &wireErr)
			require.Equal(t, code, wireErr.Number)
			require.Equal(t, state, string(wireErr.SQLState[:]))
		}
		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec(t, "create database prepare_diagnostics")
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanupCtx, "drop database prepare_diagnostics")
			require.NoError(t, err)
		}()
		exec(t, "use prepare_diagnostics")
		exec(t, "create table t(id int primary key)")
		exec(t, "insert into t values (1)")
		exec(t, "set session mo_rollback_txn_on_error = 1")

		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, "insert into t values (2)")
		require.NoError(t, err)
		for _, query := range []string{"show warnings", "show errors"} {
			_, err := tx.ExecContext(ctx, "insert ignore into t values (1)")
			require.NoError(t, err)

			// Reproduce the two commands issued by a client which retries
			// ER_UNSUPPORTED_PS through the text protocol on this connection.
			prepared, err := tx.PrepareContext(ctx, query)
			if prepared != nil {
				prepared.Close()
			}
			assertWireError(t, err, 1295, "HY000")
			func() {
				rows, err := tx.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next(), query)
				var level, message string
				var code int
				require.NoError(t, rows.Scan(&level, &code, &message))
				require.Equal(t, "Warning", level)
				require.Equal(t, 1062, code)
				require.Contains(t, message, "Duplicate entry")
				require.False(t, rows.Next(), "the probe must not add its error to the diagnostics")
				require.NoError(t, rows.Err())
			}()
		}
		require.NoError(t, tx.Commit())
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t").Scan(&count))
		require.Equal(t, 2, count, "the failed probes must leave the open transaction intact")

		t.Run("SQL prepare capability", func(t *testing.T) {
			exec(t, "flush privileges")
			for _, query := range []string{
				"show warnings", "show errors", "show accounts", "flush privileges",
				"commit", "rollback", "lock tables missing read", "unlock tables",
			} {
				_, err := conn.ExecContext(ctx, "prepare p from '"+query+"'")
				assertWireError(t, err, 1295, "HY000")
			}
			exec(t, "lock tables t read")
			exec(t, "unlock tables")
		})

		t.Run("standalone compound block", func(t *testing.T) {
			const query = "begin select 1; end"
			prepared, err := conn.PrepareContext(ctx, query)
			if prepared != nil {
				defer prepared.Close()
			}
			assertWireError(t, err, 1064, "42000")
			exec(t, "set @prepare_sql = '"+query+"'")
			for _, source := range []string{"'" + query + "'", "@prepare_sql"} {
				_, err := conn.ExecContext(ctx, "prepare p from "+source)
				assertWireError(t, err, 1064, "42000")
			}
			_, err = conn.ExecContext(ctx, "execute p")
			require.ErrorContains(t, err, "prepared statement 'p' does not exist")
		})

		t.Run("extension prepare feature error", func(t *testing.T) {
			for _, tc := range []struct {
				query string
				text  string
			}{
				{"load some_ext", "'load some_ext'"},
				{"create extension pg as myext file '/missing.so'", "'create extension pg as myext file ''/missing.so'''"},
			} {
				t.Run(tc.query, func(t *testing.T) {
					prepared, err := conn.PrepareContext(ctx, tc.query)
					if prepared != nil {
						defer prepared.Close()
					}
					assertWireError(t, err, 20105, "HY000")
					require.ErrorContains(t, err, "extension statements are not supported in MatrixOne")

					exec(t, "set @prepare_sql = "+tc.text)
					for _, source := range []string{tc.text, "@prepare_sql"} {
						_, err := conn.ExecContext(ctx, "prepare rejected_extension from "+source)
						assertWireError(t, err, 20105, "HY000")
						require.ErrorContains(t, err, "extension statements are not supported in MatrixOne")
					}
					_, err = conn.ExecContext(ctx, "execute rejected_extension")
					require.ErrorContains(t, err, "prepared statement 'rejected_extension' does not exist")
				})
			}
		})

		for _, tc := range []struct {
			query string
			code  uint16
			state string
		}{
			{"commit", 1295, "HY000"},
			{"rollback", 1295, "HY000"},
			{"lock tables missing read", 1295, "HY000"},
			{"unlock tables", 1295, "HY000"},
			{"select from", 1064, "42000"},
			{"select * from missing", 1146, "42S02"},
		} {
			prepared, err := conn.PrepareContext(ctx, tc.query)
			if prepared != nil {
				prepared.Close()
			}
			assertWireError(t, err, tc.code, tc.state)
		}

		func() {
			prepared, err := conn.PrepareContext(ctx, "insert into t values (?)")
			require.NoError(t, err)
			defer prepared.Close()
			_, err = prepared.ExecContext(ctx, 3)
			require.NoError(t, err)
		}()
		exec(t, "create user prepare_diagnostics_reader identified by 'testpassword'")
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanupCtx, "drop user prepare_diagnostics_reader")
			require.NoError(t, err)
		}()
		reader := openNativeViewSchemaSQL(t, ctx, cn, "sys#prepare_diagnostics_reader:testpassword", "")
		const unauthorized = "select id from prepare_diagnostics.t"
		_, err = reader.ExecContext(ctx, unauthorized)
		var directErr *mysql.MySQLError
		require.ErrorAs(t, err, &directErr)
		require.Contains(t, directErr.Message, "privilege")
		prepared, err := reader.PrepareContext(ctx, unauthorized)
		if prepared != nil {
			prepared.Close()
		}
		assertWireError(t, err, directErr.Number, string(directErr.SQLState[:]))

		func() {
			prepared, err := conn.PrepareContext(ctx, "select id from t where id = ?")
			require.NoError(t, err)
			defer prepared.Close()
			var id int
			require.NoError(t, prepared.QueryRowContext(ctx, 3).Scan(&id))
			require.Equal(t, 3, id)
		}()
	})
}
