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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestIntegerAssignment15345Wire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, query string) sql.Result {
			t.Helper()
			result, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			return result
		}
		warningCount := func(t *testing.T, n int) {
			t.Helper()
			require.EqualValues(t, n, wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, n)
			for _, w := range warnings {
				require.EqualValues(t, 1264, w.Code)
				require.Equal(t, "Warning", w.Level)
			}
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&count))
			require.Equal(t, n, count)
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) ERRORS").Scan(&count))
			require.Zero(t, count)
		}
		value := func(t *testing.T, query, want string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&got))
			require.Equal(t, want, got, query)
		}
		t.Run("mixed values", func(t *testing.T) {
			exec(t, "CREATE TABLE stock(id INT PRIMARY KEY, qty TINYINT UNSIGNED)")
			exec(t, "INSERT INTO stock VALUES (2,1)")
			r := exec(t, "INSERT IGNORE INTO stock VALUES (1,300),(2,4),(3,-1),(4,NULL)")
			wireCount := wire.LastWarningCount(t)
			require.GreaterOrEqual(t, wireCount, uint16(2))
			var rangeWarnings []castWarningRow
			for _, w := range readShowWarnings(t, ctx, conn) {
				switch w.Code {
				case 1264:
					rangeWarnings = append(rangeWarnings, w)
				case 1062:
					require.Equal(t, "Warning", w.Level)
				default:
					t.Fatalf("unexpected diagnostic %+v", w)
				}
			}
			require.Len(t, rangeWarnings, 2)
			require.Contains(t, rangeWarnings[0].Message, "row 1")
			require.Contains(t, rangeWarnings[1].Message, "row 3")
			var conditions int
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&conditions))
			require.EqualValues(t, wireCount, conditions)
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) ERRORS").Scan(&conditions))
			require.Zero(t, conditions)
			affected, err := r.RowsAffected()
			require.NoError(t, err)
			require.EqualValues(t, 3, affected)
			value(t, "SELECT GROUP_CONCAT(CONCAT(id,':',COALESCE(CAST(qty AS CHAR),'NULL')) ORDER BY id) FROM stock", "1:255,2:1,3:0,4:NULL")
		})
		t.Run("standalone and update", func(t *testing.T) {
			exec(t, "CREATE TABLE standalone(id INT PRIMARY KEY, qty TINYINT UNSIGNED)")
			exec(t, "INSERT IGNORE INTO standalone VALUES (1,300)")
			warningCount(t, 1)
			value(t, "SELECT qty FROM standalone WHERE id=1", "255")
			exec(t, "INSERT IGNORE INTO standalone VALUES (2,-1)")
			warningCount(t, 1)
			value(t, "SELECT qty FROM standalone WHERE id=2", "0")
			exec(t, "UPDATE IGNORE standalone SET qty=300 WHERE id=2")
			warningCount(t, 1)
			value(t, "SELECT qty FROM standalone WHERE id=2", "255")
			exec(t, "UPDATE IGNORE standalone SET qty=-1 WHERE id=2")
			warningCount(t, 1)
			value(t, "SELECT qty FROM standalone WHERE id=2", "0")
		})
		t.Run("strict and explicit control", func(t *testing.T) {
			exec(t, "CREATE TABLE strict_control(id INT PRIMARY KEY, qty TINYINT UNSIGNED)")
			_, err := conn.ExecContext(ctx, "INSERT INTO strict_control VALUES (5,300)")
			var me *mysql.MySQLError
			require.True(t, errors.As(err, &me), "%v", err)
			require.EqualValues(t, 1264, me.Number)
			require.Equal(t, "22003", string(me.SQLState[:]))
			value(t, "SELECT COUNT(*) FROM strict_control", "0")
			value(t, "SELECT CAST(-1 AS UNSIGNED)", "18446744073709551615")
		})
		t.Run("prepared protocol", func(t *testing.T) {
			exec(t, "CREATE TABLE prepared_protocol(id INT PRIMARY KEY, qty TINYINT UNSIGNED)")
			stmt, err := conn.PrepareContext(ctx, "INSERT IGNORE INTO prepared_protocol VALUES (?,?)")
			require.NoError(t, err)
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx, 5, "300")
			require.NoError(t, err)
			warningCount(t, 1)
			value(t, "SELECT qty FROM prepared_protocol WHERE id=5", "255")
			_, err = stmt.ExecContext(ctx, 6, int64(-1))
			require.NoError(t, err)
			warningCount(t, 1)
			value(t, "SELECT qty FROM prepared_protocol WHERE id=6", "0")
			normal, err := conn.PrepareContext(ctx, "INSERT INTO prepared_protocol VALUES (?,?)")
			require.NoError(t, err)
			defer normal.Close()
			_, err = normal.ExecContext(ctx, 7, "300")
			var me *mysql.MySQLError
			require.True(t, errors.As(err, &me), "%v", err)
			require.EqualValues(t, 1264, me.Number)
			require.Equal(t, "22003", string(me.SQLState[:]))
			exec(t, "SET SESSION sql_mode=''")
			defer exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
			_, err = normal.ExecContext(ctx, 7, "300")
			require.NoError(t, err)
			warningCount(t, 1)
			value(t, "SELECT qty FROM prepared_protocol WHERE id=7", "255")
		})
		t.Run("prepared SQL", func(t *testing.T) {
			exec(t, "CREATE TABLE prepared_sql(v BIGINT UNSIGNED)")
			exec(t, "PREPARE ps FROM 'INSERT IGNORE INTO prepared_sql VALUES (?)'")
			defer exec(t, "DEALLOCATE PREPARE ps")
			exec(t, "SET @v='18446744073709551616'")
			exec(t, "EXECUTE ps USING @v")
			warningCount(t, 1)
			value(t, "SELECT v FROM prepared_sql", "18446744073709551615")
		})
		exec(t, "SET SESSION sql_mode=''")
		for i, tc := range []struct{ typ, high, low, max, min string }{
			{"TINYINT", "128", "-129", "127", "-128"},
			{"TINYINT(1)", "128", "-129", "127", "-128"},
			{"SMALLINT", "32768", "-32769", "32767", "-32768"},
			{"INT", "2147483648", "-2147483649", "2147483647", "-2147483648"},
			{"BIGINT", "9223372036854775808", "-9223372036854775809", "9223372036854775807", "-9223372036854775808"},
			{"TINYINT UNSIGNED", "256", "-1", "255", "0"},
			{"SMALLINT UNSIGNED", "65536", "-1", "65535", "0"},
			{"INT UNSIGNED", "4294967296", "-1", "4294967295", "0"},
			{"BIGINT UNSIGNED", "18446744073709551616", "-1", "18446744073709551615", "0"},
		} {
			t.Run(tc.typ, func(t *testing.T) {
				table := fmt.Sprintf("bounds%d", i)
				exec(t, "CREATE TABLE "+table+"(id INT PRIMARY KEY, v "+tc.typ+")")
				exec(t, "INSERT INTO "+table+" VALUES (1,"+tc.high+"),(2,"+tc.low+"),(3,"+tc.max+"),(4,"+tc.min+")")
				warningCount(t, 2)
				value(t, "SELECT GROUP_CONCAT(CAST(v AS CHAR) ORDER BY id) FROM "+table, strings.Join([]string{tc.max, tc.min, tc.max, tc.min}, ","))
			})
		}
		t.Run("typed insert select", func(t *testing.T) {
			exec(t, "CREATE TABLE typed_stock(id INT PRIMARY KEY, qty TINYINT UNSIGNED)")
			exec(t, "CREATE TABLE src(d DECIMAL(30,2),f FLOAT,g DOUBLE,s VARCHAR(40))")
			exec(t, "INSERT INTO src VALUES(300.50,-300.5,300.5,'18446744073709551616')")
			exec(t, "INSERT INTO typed_stock SELECT 7,d FROM src")
			warningCount(t, 1)
			exec(t, "INSERT INTO typed_stock SELECT 8,f FROM src")
			warningCount(t, 1)
			exec(t, "INSERT INTO typed_stock SELECT 9,g FROM src")
			warningCount(t, 1)
			exec(t, "INSERT INTO typed_stock SELECT 10,s FROM src")
			warningCount(t, 1)
			value(t, "SELECT GROUP_CONCAT(CAST(qty AS CHAR) ORDER BY id) FROM typed_stock", "255,0,255,255")
		})
	})
}
