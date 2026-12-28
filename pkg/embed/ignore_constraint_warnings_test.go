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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintWarningsWire(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		var wire bytes.Buffer
		network := strings.ReplaceAll(t.Name(), "/", "_")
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
		var okWarnings uint16
		exec := func(t *testing.T, stmt string, affected int64) {
			t.Helper()
			wire.Reset()
			res, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
			if affected >= 0 {
				actual, err := res.RowsAffected()
				require.NoError(t, err)
				require.Equal(t, affected, actual, stmt)
				payload := nextShowColumnsPacket(t, &wire)
				require.NotEmpty(t, payload)
				require.EqualValues(t, 0, payload[0])
				payload = payload[1:]
				for range 2 {
					_, size, ok := readLenEncInt(payload)
					require.True(t, ok)
					payload = payload[size:]
				}
				require.GreaterOrEqual(t, len(payload), 4)
				okWarnings = binary.LittleEndian.Uint16(payload[2:4])
			}
		}
		diagnostics := func(t *testing.T, code uint16, count uint64, retained int, snippets ...string) {
			t.Helper()
			require.EqualValues(t, min(count, uint64(65535)), okWarnings, "OK packet warning count")
			var total uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&total))
			require.Equal(t, count, total)
			rows, err := conn.QueryContext(ctx, "SHOW WARNINGS")
			require.NoError(t, err)
			defer rows.Close()
			var messages []string
			for rows.Next() {
				var level, message string
				var gotCode uint16
				require.NoError(t, rows.Scan(&level, &gotCode, &message))
				require.Equal(t, "Warning", level)
				require.Equal(t, code, gotCode)
				messages = append(messages, message)
			}
			require.NoError(t, rows.Err())
			require.Len(t, messages, retained)
			for _, snippet := range snippets {
				require.Contains(t, strings.Join(messages, "\n"), snippet)
			}
			require.NoError(t, rows.Close())
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@warning_count").Scan(&total))
			require.Equal(t, count, total)
		}
		exec(t, "CREATE DATABASE issue_28254_wire", -1)
		defer exec(t, "DROP DATABASE issue_28254_wire", -1)
		exec(t, "USE issue_28254_wire", -1)
		t.Run("named_check_insert", func(t *testing.T) {
			exec(t, "CREATE TABLE booking(id INT PRIMARY KEY, starts INT NOT NULL, ends INT, CONSTRAINT ck_window CHECK (ends > starts))", -1)
			exec(t, "INSERT IGNORE INTO booking VALUES(1,1,9),(2,3,2),(3,5,NULL),(4,6,8)", 3)
			diagnostics(t, 3819, 1, 1, "ck_window")
			var rows int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM booking WHERE id IN (1,3,4)").Scan(&rows))
			require.Equal(t, 3, rows)
		})
		t.Run("named_check_update", func(t *testing.T) {
			exec(t, "UPDATE IGNORE booking SET ends=5 WHERE id IN (1,4)", 1)
			diagnostics(t, 3819, 1, 1, "ck_window")
			var ends int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT ends FROM booking WHERE id=4").Scan(&ends))
			require.Equal(t, 8, ends)
			_, err := conn.ExecContext(ctx, "UPDATE booking SET ends=0 WHERE id=1")
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 3819, mysqlErr.Number)
		})
		t.Run("constant_check", func(t *testing.T) {
			exec(t, "CREATE TABLE never_ok(id INT PRIMARY KEY, CONSTRAINT ck_never CHECK(1=0))", -1)
			exec(t, "INSERT IGNORE INTO never_ok VALUES(1),(2),(3)", 0)
			diagnostics(t, 3819, 3, 3, "ck_never")
		})
		t.Run("existing_pk", func(t *testing.T) {
			exec(t, "CREATE TABLE stock(id INT PRIMARY KEY, qty TINYINT UNSIGNED)", -1)
			exec(t, "INSERT INTO stock VALUES(2,1),(3,2)", 2)
			exec(t, "INSERT IGNORE INTO stock VALUES(2,4)", 0)
			diagnostics(t, 1062, 1, 1, "Duplicate entry '2' for key 'id'")
		})
		t.Run("update_pk", func(t *testing.T) {
			exec(t, "UPDATE IGNORE stock SET id=2 WHERE id=3", 0)
			diagnostics(t, 1062, 1, 1, "Duplicate entry '2' for key 'id'")
		})
		t.Run("incoming_pk", func(t *testing.T) {
			exec(t, "INSERT IGNORE INTO stock VALUES (4,1),(4,2),(5,1),(5,2)", 2)
			diagnostics(t, 1062, 2, 2, "Duplicate entry '4'", "Duplicate entry '5'")
		})
		t.Run("composite_pk", func(t *testing.T) {
			exec(t, "CREATE TABLE composite_pk(a INT,b INT,PRIMARY KEY(a,b))", -1)
			exec(t, "INSERT INTO composite_pk VALUES(1,2)", 1)
			exec(t, "INSERT IGNORE INTO composite_pk VALUES(1,2),(2,3),(2,3)", 1)
			diagnostics(t, 1062, 2, 2, "(1,2)", "(2,3)", "(a,b)")
		})
		t.Run("unique", func(t *testing.T) {
			exec(t, "CREATE TABLE uq(id INT PRIMARY KEY,v INT UNIQUE)", -1)
			exec(t, "INSERT INTO uq VALUES(1,10),(2,20)", 2)
			exec(t, "INSERT IGNORE INTO uq VALUES(3,10)", 0)
			diagnostics(t, 1062, 1, 1, "Duplicate entry '10' for key 'v'")
			exec(t, "UPDATE IGNORE uq SET v=10 WHERE id=2", 0)
			diagnostics(t, 1062, 1, 1, "Duplicate entry '10' for key 'v'")
		})
		t.Run("multi_key_arbitration", func(t *testing.T) {
			exec(t, "CREATE TABLE multi_uq(id INT PRIMARY KEY,v INT UNIQUE)", -1)
			exec(t, "INSERT INTO multi_uq VALUES(1,10)", 1)
			exec(t, "INSERT IGNORE INTO multi_uq VALUES(1,11),(2,10),(3,30),(3,31),(4,30),(5,50)", 2)
			diagnostics(t, 1062, 4, 4, "Duplicate entry '1' for key 'id'", "Duplicate entry '10' for key 'v'", "Duplicate entry '3' for key 'id'", "Duplicate entry '30' for key 'v'")
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM multi_uq WHERE id IN (1,3,5)").Scan(&count))
			require.Equal(t, 3, count)
			exec(t, "UPDATE IGNORE multi_uq SET v=10 WHERE id IN (3,5)", 0)
			diagnostics(t, 1062, 2, 2, "Duplicate entry '10' for key 'v'")
		})
		t.Run("composite_unique", func(t *testing.T) {
			exec(t, "CREATE TABLE composite_uq(id INT PRIMARY KEY,a INT,b INT,UNIQUE KEY uk(a,b))", -1)
			exec(t, "INSERT INTO composite_uq VALUES(1,1,2)", 1)
			exec(t, "INSERT IGNORE INTO composite_uq VALUES(2,1,2)", 0)
			diagnostics(t, 1062, 1, 1, "(1,2)", "(a,b)")
			exec(t, "INSERT IGNORE INTO composite_uq VALUES(3,3,4),(4,3,4)", 1)
			diagnostics(t, 1062, 1, 1, "(3,4)", "(a,b)")
		})
		t.Run("bounded", func(t *testing.T) {
			exec(t, "SET max_error_count=1024", -1)
			exec(t, "INSERT IGNORE INTO stock VALUES "+strings.TrimSuffix(strings.Repeat("(2,1),", 70), ","), 0)
			diagnostics(t, 1062, 70, 64, "Duplicate entry '2'")
			exec(t, "SET max_error_count=0", -1)
			exec(t, "INSERT IGNORE INTO stock VALUES(2,1)", 0)
			diagnostics(t, 1062, 1, 0)
		})
	})
}
