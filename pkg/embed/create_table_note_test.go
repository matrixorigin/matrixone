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
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateTableIfNotExistsNote1050(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		var wire bytes.Buffer
		network := t.Name()
		mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return &showColumnsCaptureConn{Conn: conn, reader: io.TeeReader(conn, &wire)}, nil
		})
		defer mysql.DeregisterDialContext(network)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/", network, cn.GetServiceConfig().CN.Frontend.Port))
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
		exec(t, "CREATE DATABASE note1050_test")
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP DATABASE note1050_test")
			require.NoError(t, err)
		}()
		exec(t, "USE note1050_test")
		exec(t, "CREATE TABLE src (n INT)")
		exec(t, "INSERT INTO src VALUES (7)")

		type diagnostic struct {
			level   string
			code    uint16
			message string
		}
		showWarnings := func(t *testing.T) []diagnostic {
			t.Helper()
			rows, err := conn.QueryContext(ctx, "SHOW WARNINGS")
			require.NoError(t, err)
			defer rows.Close()
			var diagnostics []diagnostic
			for rows.Next() {
				var d diagnostic
				require.NoError(t, rows.Scan(&d.level, &d.code, &d.message))
				diagnostics = append(diagnostics, d)
			}
			require.NoError(t, rows.Err())
			return diagnostics
		}
		checkCountAndClear := func(t *testing.T, want uint64) {
			t.Helper()
			var count uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@warning_count").Scan(&count))
			assert.Equal(t, want, count)
			require.Empty(t, showWarnings(t), "SELECT @@warning_count clears diagnostics")
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@warning_count").Scan(&count))
			require.Zero(t, count, "the preceding SELECT has no conditions")
		}
		failedStatement := func(t *testing.T, stmt string) diagnostic {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			return diagnostic{"Error", mysqlErr.Number, mysqlErr.Message}
		}

		check := func(t *testing.T, stmt, name string, want uint16) {
			t.Helper()
			wire.Reset()
			exec(t, stmt)
			packet := nextShowColumnsPacket(t, &wire)
			// These statements return small length-encoded affected-row and
			// last-insert-id values, followed by status and warning count.
			require.GreaterOrEqual(t, len(packet), 7)
			require.Zero(t, packet[0])
			require.Less(t, packet[1], byte(251))
			require.Less(t, packet[2], byte(251))
			assert.Equal(t, want, binary.LittleEndian.Uint16(packet[5:7]), "OK packet warning count")
			require.Empty(t, wire.Bytes())

			diagnostics := showWarnings(t)
			if want == 1 {
				assert.Equal(t, []diagnostic{{"Note", 1050, fmt.Sprintf("Table '%s' already exists", name)}}, diagnostics)
			} else {
				assert.Empty(t, diagnostics)
			}
			checkCountAndClear(t, uint64(want))
		}

		for _, tc := range []struct {
			name string
			ddl  string
		}{
			{"permanent", "CREATE TABLE IF NOT EXISTS permanent (n INT)"},
			{"temp_table", "CREATE TEMPORARY TABLE IF NOT EXISTS temp_table (n INT)"},
			{"ctas", "CREATE TABLE IF NOT EXISTS ctas AS SELECT n FROM src"},
			{"temp_ctas", "CREATE TEMPORARY TABLE IF NOT EXISTS temp_ctas AS SELECT n FROM src"},
			{"like_table", "CREATE TABLE IF NOT EXISTS like_table LIKE src"},
			{"temp_like", "CREATE TEMPORARY TABLE IF NOT EXISTS temp_like LIKE src"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				check(t, tc.ddl, tc.name, 0)
				check(t, tc.ddl, tc.name, 1)
				if tc.name == "ctas" || tc.name == "temp_ctas" {
					var count int
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tc.name).Scan(&count))
					require.Equal(t, 1, count, "skipped CTAS must not insert again")
				}
			})
		}

		t.Run("shadow", func(t *testing.T) {
			check(t, "CREATE TABLE IF NOT EXISTS shadowed (n INT)", "shadowed", 0)
			check(t, "CREATE TEMPORARY TABLE IF NOT EXISTS shadowed (n INT)", "shadowed", 0)
			check(t, "CREATE TABLE IF NOT EXISTS shadowed (n INT)", "shadowed", 1)
			check(t, "CREATE TEMPORARY TABLE IF NOT EXISTS shadowed AS SELECT n FROM src", "shadowed", 1)
			exec(t, "DROP TEMPORARY TABLE shadowed")
			check(t, "CREATE TABLE IF NOT EXISTS shadowed LIKE src", "shadowed", 1)
		})
		t.Run("notes_disabled", func(t *testing.T) {
			exec(t, "SET sql_notes = 0")
			defer exec(t, "SET sql_notes = 1")
			check(t, "CREATE TABLE IF NOT EXISTS permanent (n INT)", "permanent", 0)
		})
		t.Run("failing_statements", func(t *testing.T) {
			for _, tc := range []struct {
				name, stmt string
				code       uint16
			}{
				{"duplicate", "CREATE TABLE permanent (n INT)", 1050},
				{"missing_table", "SELECT * FROM absent_note1050", 1146},
				{"parse_error", "SELECT FROM", 1064},
				{"read_only", "SET @@warning_count = 1", 0},
			} {
				t.Run(tc.name, func(t *testing.T) {
					d := failedStatement(t, tc.stmt)
					if tc.code != 0 {
						require.Equal(t, tc.code, d.code)
					} else {
						require.Contains(t, d.message, "read only")
					}
					require.Equal(t, []diagnostic{d}, showWarnings(t))
					checkCountAndClear(t, 1)
				})
			}
		})
		t.Run("max_error_count_zero", func(t *testing.T) {
			exec(t, "SET max_error_count = 0")
			defer exec(t, "SET max_error_count = 1024")
			d := failedStatement(t, "CREATE TABLE permanent (n INT)")
			require.EqualValues(t, 1050, d.code)
			require.Empty(t, showWarnings(t))
			checkCountAndClear(t, 1)
		})
		t.Run("note_and_error", func(t *testing.T) {
			exec(t, "SET sql_mode = ''")
			d := failedStatement(t, "CREATE TABLE IF NOT EXISTS diag_missing (a ENUM('x','x'), b ENUM('y') DEFAULT 'missing')")
			require.EqualValues(t, 1067, d.code)
			require.Equal(t, []diagnostic{
				{"Note", 1291, "Column 'a' has duplicated value 'x' in ENUM"},
				d,
			}, showWarnings(t))
			checkCountAndClear(t, 2)
		})
		for _, name := range []string{"temp_table", "temp_ctas", "temp_like"} {
			exec(t, "DROP TEMPORARY TABLE "+name)
		}
	})
}
