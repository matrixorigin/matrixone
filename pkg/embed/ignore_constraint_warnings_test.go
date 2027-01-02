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
		readDiagnostics := func(t *testing.T, count uint64, retained int) []castWarningRow {
			t.Helper()
			require.EqualValues(t, min(count, uint64(65535)), okWarnings, "OK packet warning count")
			var total uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&total))
			require.Equal(t, count, total)
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, retained)
			for _, w := range warnings {
				require.Equal(t, "Warning", w.Level)
			}
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@warning_count").Scan(&total))
			require.Equal(t, count, total)
			return warnings
		}
		diagnostics := func(t *testing.T, code uint16, count uint64, retained int, snippets ...string) {
			t.Helper()
			warnings := readDiagnostics(t, count, retained)
			var messages []string
			for _, w := range warnings {
				require.Equal(t, code, w.Code)
				messages = append(messages, w.Message)
			}
			text := strings.Join(messages, "\n")
			for _, snippet := range snippets {
				require.Contains(t, text, snippet)
			}
		}
		exec(t, "CREATE DATABASE issue_28254_wire", -1)
		defer exec(t, "DROP DATABASE issue_28254_wire", -1)
		exec(t, "USE issue_28254_wire", -1)
		t.Run("foreign_key_insert", func(t *testing.T) {
			exec(t, "CREATE TABLE parent_fk(id INT PRIMARY KEY)", -1)
			exec(t, "INSERT INTO parent_fk VALUES (1)", 1)
			exec(t, "CREATE TABLE child_fk(id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent_fk(id), CONSTRAINT ck_id CHECK (id>0))", -1)
			// The single-row path has no input ordinal.
			exec(t, "INSERT IGNORE INTO child_fk VALUES (2,2)", 0)
			diagnostics(t, 1452, 1, 1)
			exec(t, "INSERT IGNORE INTO child_fk VALUES (5,1)", 1)
			diagnostics(t, 1452, 0, 0)
			exec(t, "INSERT IGNORE INTO child_fk VALUES (1,1),(2,2),(3,NULL)", 2)
			diagnostics(t, 1452, 1, 1, "foreign key constraint fails")
			exec(t, "SET max_error_count=1", -1)
			defer exec(t, "SET max_error_count=DEFAULT", -1)
			// Retain the first rejected input even though the FK filter precedes dedup.
			exec(t, "INSERT IGNORE INTO child_fk VALUES (1,1),(4,2),(-1,1)", 0)
			diagnostics(t, 1062, 3, 1)
			exec(t, "INSERT IGNORE INTO child_fk VALUES (4,2),(1,1),(-1,1)", 0)
			diagnostics(t, 1452, 3, 1)

			// A child with no explicit key or CHECK still needs input row numbers
			// to order FK rejections against assignment warnings.
			exec(t, "CREATE TABLE child_fk_no_pk(pid INT, v TINYINT, FOREIGN KEY(pid) REFERENCES parent_fk(id))", -1)
			for _, limit := range []int{0, 1, 2} {
				exec(t, fmt.Sprintf("SET max_error_count=%d", limit), -1)
				for _, tc := range []struct {
					values string
					codes  []uint16
				}{
					{"(1,0),(1,300),(2,0)", []uint16{1264, 1452}},
					{"(1,0),(2,0),(1,300)", []uint16{1452, 1264}},
				} {
					exec(t, "INSERT IGNORE INTO child_fk_no_pk VALUES "+tc.values, 2)
					warnings := readDiagnostics(t, 2, limit)
					for i, w := range warnings {
						require.Equal(t, tc.codes[i], w.Code, "values %s, limit %d, warning %d", tc.values, limit, i)
					}
				}
			}
		})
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
		t.Run("internal_assert_sql", func(t *testing.T) {
			exec(t, "CREATE TABLE assert_src(x INT)", -1)
			exec(t, "CREATE TABLE assert_dst(b BOOL)", -1)
			exec(t, "INSERT INTO assert_src VALUES(-1)", 1)
			for _, stmt := range []string{
				"INSERT IGNORE INTO assert_dst SELECT _check_constraint_assert(x > 0,'synthetic',TRUE) FROM assert_src",
				"SELECT _check_constraint_assert(FALSE,'synthetic',TRUE)",
				"SELECT _fk_ignore_check(FALSE, 1)",
				"PREPARE ps_bad FROM 'SELECT _check_constraint_assert(FALSE,''synthetic'',TRUE)'",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.Error(t, err, stmt)
			}
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM assert_dst").Scan(&count))
			require.Zero(t, count)
			var ok bool
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT _check_constraint_assert(TRUE,'legacy')").Scan(&ok))
			require.True(t, ok)
		})
		t.Run("legacy_assert_ddl", func(t *testing.T) {
			exec(t, "CREATE TABLE compat(x INT, CONSTRAINT ck CHECK(_check_constraint_assert(x > 0,'legacy')))", -1)
			exec(t, "CREATE TABLE compat_g(x INT, b BOOL GENERATED ALWAYS AS (_check_constraint_assert(x > 0,'legacy')) STORED)", -1)
			exec(t, "ALTER TABLE compat MODIFY COLUMN x BIGINT", -1)
			exec(t, "INSERT INTO compat VALUES(1)", 1)
			exec(t, "INSERT INTO compat_g(x) VALUES(1)", 1)
			var ok bool
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT b FROM compat_g").Scan(&ok))
			require.True(t, ok)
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
		t.Run("cascade_check_strict", func(t *testing.T) {
			exec(t, "CREATE TABLE parent(id INT PRIMARY KEY)", -1)
			exec(t, "CREATE TABLE child(id INT PRIMARY KEY,pid INT,allow_null INT,CONSTRAINT ck_child CHECK(pid IS NOT NULL OR allow_null=1),FOREIGN KEY(pid) REFERENCES parent(id) ON DELETE SET NULL)", -1)
			exec(t, "INSERT INTO parent VALUES(1),(2)", 2)
			exec(t, "INSERT INTO child VALUES(10,1,0),(20,2,1)", 2)
			for _, statement := range []string{"DELETE FROM parent WHERE id=1", "DELETE IGNORE FROM parent WHERE id=1"} {
				_, err := conn.ExecContext(ctx, statement)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.EqualValues(t, 3819, mysqlErr.Number)
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM child JOIN parent ON child.pid=parent.id WHERE child.id=10").Scan(&count))
				require.Equal(t, 1, count)
			}
			exec(t, "DELETE IGNORE FROM parent WHERE id=2", 1)
			diagnostics(t, 0, 0, 0)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM child WHERE id=20 AND pid IS NULL").Scan(&count))
			require.Equal(t, 1, count)
		})
		for _, tc := range []struct{ name, schema, old, incoming, snippet string }{
			{"unicode", "s VARCHAR(20) COLLATE utf8mb4_unicode_ci, UNIQUE KEY uk(s)", "'Cafe'", "'CAFE'", "CAFE"},
			{"enum", "s ENUM('red','blue'), UNIQUE KEY uk(s)", "'red'", "'red'", "red"},
			{"prefix", "s VARCHAR(20), UNIQUE KEY uk(s(3))", "'abc-old'", "'abc-new'", "abc"},
			{"composite_prefix", "s VARCHAR(20), n INT, UNIQUE KEY uk(s(3),n)", "'abc-old',1", "'abc-new',1", "abc"},
			{"composite_enum", "s ENUM('red','blue'), n INT, UNIQUE KEY uk(s,n)", "'red',1", "'red',1", "red"},
			{"binary_prefix", "s VARBINARY(20), UNIQUE KEY uk(s(3))", "'abc-old'", "'abc-new'", "abc"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "CREATE TABLE d_"+tc.name+"("+tc.schema+")", -1)
				exec(t, "CREATE TABLE src_"+tc.name+" LIKE d_"+tc.name, -1)
				exec(t, "INSERT INTO d_"+tc.name+" VALUES("+tc.old+")", 1)
				exec(t, "INSERT INTO src_"+tc.name+" VALUES("+tc.incoming+")", 1)
				exec(t, "INSERT IGNORE INTO d_"+tc.name+" SELECT * FROM src_"+tc.name, 0)
				diagnostics(t, 1062, 1, 1, tc.snippet)
				exec(t, "INSERT IGNORE INTO d_"+tc.name+" VALUES("+tc.incoming+"),("+tc.incoming+")", 0)
				diagnostics(t, 1062, 2, 2)
			})
		}
		t.Run("multi_key_update", func(t *testing.T) {
			exec(t, "CREATE TABLE multi_update_uq(id INT PRIMARY KEY,u INT UNIQUE,x INT,y INT,CONSTRAINT ck_x CHECK(x>0),CONSTRAINT ck_y CHECK(y>0))", -1)
			exec(t, "INSERT INTO multi_update_uq VALUES(1,10,1,1),(2,20,2,2),(3,30,3,3),(4,40,4,4)", 4)
			exec(t, "UPDATE IGNORE multi_update_uq SET id=1,u=10 WHERE id IN (2,3)", 0)
			diagnostics(t, 1062, 2, 2)
			exec(t, "UPDATE IGNORE multi_update_uq a JOIN multi_update_uq b ON a.id=b.id SET a.x=-1,a.y=-1,a.id=1,a.u=10,b.x=5 WHERE a.id=2", 1)
			diagnostics(t, 3819, 1, 1, "ck_x")
			exec(t, "UPDATE IGNORE multi_update_uq a JOIN multi_update_uq b ON a.id=2 AND b.id=3 SET a.id=1,a.u=10,b.id=1,b.u=10", 0)
			diagnostics(t, 1062, 2, 2)
			_, err := conn.ExecContext(ctx, "UPDATE multi_update_uq a JOIN multi_update_uq b ON a.id=b.id SET a.x=-1,b.y=6 WHERE a.id=2")
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 3819, mysqlErr.Number)
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM multi_update_uq WHERE id=2 AND u=20 AND x=5 AND y=2").Scan(&count))
			require.Equal(t, 1, count)
		})
		t.Run("multi_check_and_nullable_unique", func(t *testing.T) {
			exec(t, "CREATE TABLE nullable_uq(id INT PRIMARY KEY,a INT,b INT,x INT,y INT, UNIQUE KEY uk(a,b), CONSTRAINT ck_a CHECK(x>0),CONSTRAINT ck_b CHECK(y>0))", -1)
			exec(t, "INSERT INTO nullable_uq VALUES(1,1,2,1,1)", 1)
			exec(t, "INSERT IGNORE INTO nullable_uq VALUES(2,1,2,1,1),(3,NULL,2,2,2),(4,NULL,2,2,2)", 2)
			diagnostics(t, 1062, 1, 1, "(1,2)")
			exec(t, "INSERT IGNORE INTO nullable_uq VALUES(5,NULL,2,1,1),(6,NULL,2,NULL,NULL)", 2)
			diagnostics(t, 0, 0, 0)
			exec(t, "INSERT IGNORE INTO nullable_uq VALUES(7,3,4,-1,-1),(8,4,5,1,-1),(9,5,6,1,1)", 1)
			diagnostics(t, 3819, 2, 2, "ck_a", "ck_b")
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
