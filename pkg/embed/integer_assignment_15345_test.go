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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestIntegerAssignment15345PGCastWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, _ *castWarningWireConn) {
		_, err := conn.ExecContext(ctx, "CREATE TABLE t1 (a INT, b VARCHAR(20), c DECIMAL(10,2))")
		require.NoError(t, err)
		for _, expr := range []string{"123.45::int", "(123.45::int)::int", "(-123.45)::int", "(+123.45)::int", "((-123.45)::int)::int"} {
			t.Run(expr, func(t *testing.T) {
				_, err := conn.ExecContext(ctx, "INSERT INTO t1 VALUES ("+expr+", 456::varchar, '789.12'::decimal(10,2))")
				t.Cleanup(func() {
					_, err := conn.ExecContext(ctx, "DELETE FROM t1")
					require.NoError(t, err)
				})
				require.ErrorContains(t, err, "invalid argument cast to int, bad value 123.45")
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1").Scan(&count))
				require.Zero(t, count)
			})
		}
		_, err = conn.ExecContext(ctx, "INSERT INTO t1 VALUES (123::int, 456::varchar, '789.12'::decimal(10,2))")
		require.NoError(t, err)
		var a int
		var b, c string
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT * FROM t1").Scan(&a, &b, &c))
		require.Equal(t, 123, a)
		require.Equal(t, "456", b)
		require.Equal(t, "789.12", c)
	})
}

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

func TestIntegerAssignment15345R2Wire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, cn ServiceOperator, database string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		scalar := func(t *testing.T, q, want string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got))
			require.Equal(t, want, got, q)
		}
		warningsAt := func(t *testing.T, rows ...int) {
			t.Helper()
			require.EqualValues(t, len(rows), wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, len(rows))
			for i, row := range rows {
				require.EqualValues(t, 1264, warnings[i].Code)
				require.True(t, strings.HasSuffix(warnings[i].Message, fmt.Sprintf("at row %d", row)), "%+v", warnings)
			}
		}
		t.Run("strict BVT", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
			exec(t, "CREATE TABLE strict_src(v DECIMAL(21,0))")
			for i, tc := range []struct{ dtype, oid, high, low string }{
				{"TINYINT", "int8", "128", "-129"},
				{"TINYINT(1)", "int8", "128", "-129"},
				{"SMALLINT", "int16", "32768", "-32769"},
				{"INT", "int32", "2147483648", "-2147483649"},
				{"BIGINT", "int64", "9223372036854775808", "-9223372036854775809"},
				{"TINYINT UNSIGNED", "uint8", "256", "-1"},
				{"SMALLINT UNSIGNED", "uint16", "65536", "-1"},
				{"INT UNSIGNED", "uint32", "4294967296", "-1"},
				{"BIGINT UNSIGNED", "uint64", "18446744073709551616", "-1"},
			} {
				t.Run(tc.dtype, func(t *testing.T) {
					table := fmt.Sprintf("strict_bvt%d", i)
					exec(t, "CREATE TABLE "+table+" (v "+tc.dtype+")")
					for _, v := range []string{tc.high, tc.low} {
						exec(t, "DELETE FROM strict_src")
						exec(t, "INSERT INTO strict_src VALUES ("+v+")")
						for _, q := range []string{"INSERT INTO " + table + " VALUES (" + v + ")", "INSERT INTO " + table + " SELECT v FROM strict_src"} {
							_, err := conn.ExecContext(ctx, q)
							var me *mysql.MySQLError
							require.ErrorAs(t, err, &me, q)
							require.EqualValues(t, 1264, me.Number, q)
							require.Equal(t, "22003", string(me.SQLState[:]), q)
							require.Equal(t, fmt.Sprintf("data out of range: data type %s, value '%s'", tc.oid, v), me.Message, q)
						}
					}
					scalar(t, "SELECT COUNT(*) FROM "+table, "0")
				})
			}
			for i, tc := range []struct{ source, target, oid, value string }{
				{"TINYINT UNSIGNED", "TINYINT", "int8", "128"},
				{"SMALLINT UNSIGNED", "SMALLINT", "int16", "32768"},
				{"INT UNSIGNED", "INT", "int32", "2147483648"},
				{"BIGINT UNSIGNED", "BIGINT", "int64", "9223372036854775808"},
			} {
				t.Run("typed_"+tc.target, func(t *testing.T) {
					src, dst := fmt.Sprintf("typed_strict_src%d", i), fmt.Sprintf("typed_strict_dst%d", i)
					exec(t, "CREATE TABLE "+src+"(a "+tc.source+")")
					exec(t, "CREATE TABLE "+dst+"(a "+tc.target+")")
					exec(t, "INSERT INTO "+src+" VALUES ("+tc.value+")")
					_, err := conn.ExecContext(ctx, "INSERT INTO "+dst+" SELECT a FROM "+src)
					var me *mysql.MySQLError
					require.ErrorAs(t, err, &me)
					require.EqualValues(t, 1264, me.Number)
					require.Equal(t, "22003", string(me.SQLState[:]))
					require.Equal(t, fmt.Sprintf("data out of range: data type %s, value '%s'", tc.oid, tc.value), me.Message)
					scalar(t, "SELECT COUNT(*) FROM "+dst, "0")
				})
			}
			exec(t, "CREATE TABLE strict_tinyone(v TINYINT(1))")
			for _, v := range []string{"127.5", "-128.5"} {
				_, err := conn.ExecContext(ctx, "INSERT INTO strict_tinyone VALUES ("+v+")")
				var me *mysql.MySQLError
				require.ErrorAs(t, err, &me)
				require.EqualValues(t, 1264, me.Number)
				require.Contains(t, me.Message, "data type tinyint, "+v)
			}
		})
		t.Run("lexical", func(t *testing.T) {
			exec(t, "CREATE TABLE lexical_r2(v BIGINT UNSIGNED)")
			for _, mode := range []string{"STRICT_TRANS_TABLES", ""} {
				exec(t, "SET SESSION sql_mode='"+mode+"'")
				for _, prefix := range []string{"INSERT", "INSERT IGNORE"} {
					for _, v := range []string{"1.5", "1e2", "0x10000000000000000Z", "0o2000000000000000000000Z", "0b1" + strings.Repeat("0", 64) + "2"} {
						_, err := conn.ExecContext(ctx, prefix+" INTO lexical_r2 VALUES ('"+v+"')")
						require.Error(t, err, "%s %s %s", mode, prefix, v)
					}
				}
			}
			scalar(t, "SELECT COUNT(*) FROM lexical_r2", "0")
			exec(t, "INSERT IGNORE INTO lexical_r2 VALUES ('0x10000000000000000')")
			warningsAt(t, 1)
			scalar(t, "SELECT CAST(v AS CHAR) FROM lexical_r2", "18446744073709551615")
			exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
		})
		t.Run("prepared projections", func(t *testing.T) {
			exec(t, "CREATE TABLE floats_r2(v BIGINT UNSIGNED)")
			for i, q := range []string{"INSERT IGNORE INTO floats_r2 VALUES (?)", "INSERT IGNORE INTO floats_r2 SELECT ?", "INSERT IGNORE INTO floats_r2 VALUES ROW(?)", "INSERT IGNORE INTO floats_r2 (VALUES ROW(?))", "INSERT INTO floats_r2 VALUES (?)", "INSERT INTO floats_r2 SELECT ?", "UPDATE IGNORE floats_r2 SET v=?"} {
				t.Run(fmt.Sprint(i), func(t *testing.T) {
					exec(t, "DELETE FROM floats_r2")
					if strings.HasPrefix(q, "UPDATE") {
						exec(t, "INSERT INTO floats_r2 VALUES (1)")
					}
					stmt, err := conn.PrepareContext(ctx, q)
					require.NoError(t, err, q)
					defer stmt.Close()
					_, err = stmt.ExecContext(ctx, math.Nextafter(math.Exp2(64), 0))
					require.NoError(t, err, q)
					warningsAt(t)
					scalar(t, "SELECT CAST(v AS CHAR) FROM floats_r2", "18446744073709549568")

					if !strings.HasPrefix(q, "UPDATE") {
						exec(t, "DELETE FROM floats_r2")
					}
					_, err = stmt.ExecContext(ctx, "18446744073709551616")
					if strings.Contains(q, "IGNORE") {
						require.NoError(t, err)
						warningsAt(t, 1)
						scalar(t, "SELECT CAST(v AS CHAR) FROM floats_r2", "18446744073709551615")
					} else {
						var me *mysql.MySQLError
						require.ErrorAs(t, err, &me)
						require.EqualValues(t, 1264, me.Number)
						require.Equal(t, "22003", string(me.SQLState[:]))
						scalar(t, "SELECT COUNT(*) FROM floats_r2", "0")
					}
				})
			}
		})
		t.Run("float32 wire", func(t *testing.T) {
			exec(t, "CREATE TABLE float32_r2(a INT,b INT,c INT,v BIGINT UNSIGNED)")
			network := fmt.Sprintf("integer-assignment-float32-%d", time.Now().UnixNano())
			mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
				raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				if err != nil {
					return nil, err
				}
				return jsonArrayInsertFloatConn{raw}, nil
			})
			defer mysql.DeregisterDialContext(network)
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/%s?interpolateParams=false", network, cn.GetServiceConfig().CN.Frontend.Port, database))
			require.NoError(t, err)
			defer db.Close()
			c, err := db.Conn(ctx)
			require.NoError(t, err)
			defer c.Close()
			stmt, err := c.PrepareContext(ctx, "INSERT IGNORE INTO float32_r2 VALUES (?,?,?,?)")
			require.NoError(t, err)
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx, 1, 2, 3, float64(100000008))
			require.NoError(t, err)
			require.Empty(t, readShowWarnings(t, ctx, c))
			scalar(t, "SELECT CAST(v AS CHAR) FROM float32_r2", "100000008")
		})
		t.Run("mixed literal row order", func(t *testing.T) {
			exec(t, "CREATE TABLE row_order_r2(id INT PRIMARY KEY,a TINYINT UNSIGNED,b TINYINT UNSIGNED)")
			exec(t, "INSERT IGNORE INTO row_order_r2 VALUES (1,0x100,1),(2,1,b'100000000'),(3,300,400)")
			warningsAt(t, 1, 2, 3, 3)
			scalar(t, "SELECT SUM(a)+SUM(b) FROM row_order_r2", "1022")
		})
		t.Run("prepared SQL numeric kinds", func(t *testing.T) {
			exec(t, "CREATE TABLE sql_param_r2(v BIGINT UNSIGNED)")
			exec(t, "PREPARE p_r2 FROM 'INSERT IGNORE INTO sql_param_r2 VALUES (?)'")
			defer exec(t, "DEALLOCATE PREPARE p_r2")
			exec(t, "SET @p_r2=CAST(100000008 AS FLOAT)")
			exec(t, "EXECUTE p_r2 USING @p_r2")
			warningsAt(t)
			scalar(t, "SELECT CAST(v AS CHAR) FROM sql_param_r2", "100000008")
			exec(t, "SET @p_r2='1e2'")
			_, err := conn.ExecContext(ctx, "EXECUTE p_r2 USING @p_r2")
			require.Error(t, err)
			scalar(t, "SELECT COUNT(*) FROM sql_param_r2", "1")
		})
		t.Run("generated columns", func(t *testing.T) {
			for _, storage := range []string{"STORED", "VIRTUAL"} {
				t.Run(storage, func(t *testing.T) {
					table := "gen_" + storage
					exec(t, "CREATE TABLE "+table+"(id INT PRIMARY KEY, n INT, g TINYINT UNSIGNED GENERATED ALWAYS AS (n) "+storage+")")
					_, err := conn.ExecContext(ctx, "INSERT INTO "+table+"(id,n) VALUES (1,300)")
					require.Error(t, err)
					exec(t, "INSERT IGNORE INTO "+table+"(id,n) VALUES (1,300)")
					warningsAt(t, 1)
					scalar(t, "SELECT g FROM "+table, "255")
					exec(t, "UPDATE IGNORE "+table+" SET n=-1")
					warningsAt(t, 1)
					scalar(t, "SELECT g FROM "+table, "0")
					exec(t, "SET SESSION sql_mode=''")
					defer exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
					exec(t, "INSERT INTO "+table+"(id,n) VALUES (2,300)")
					warningsAt(t, 1)
					scalar(t, "SELECT g FROM "+table+" WHERE id=2", "255")
				})
			}
		})
		t.Run("odku ordinals", func(t *testing.T) {
			exec(t, "CREATE TABLE odku_r2(id INT PRIMARY KEY,v TINYINT UNSIGNED)")
			exec(t, "INSERT INTO odku_r2 VALUES (1,1),(2,1)")
			exec(t, "SET SESSION sql_mode=''")
			defer exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
			exec(t, "INSERT INTO odku_r2 VALUES (1,1),(2,1) ON DUPLICATE KEY UPDATE v=300")
			warningsAt(t, 1, 2)
			scalar(t, "SELECT SUM(v) FROM odku_r2", "510")
		})
		t.Run("multi batch select", func(t *testing.T) {
			exec(t, "CREATE TABLE batches_r2(id INT PRIMARY KEY,v TINYINT UNSIGNED)")
			exec(t, "INSERT IGNORE INTO batches_r2 SELECT result,CASE WHEN result>=8192 THEN 300 ELSE 1 END FROM generate_series(1,8193) g")
			warningsAt(t, 8192, 8193)
			scalar(t, "SELECT SUM(v) FROM batches_r2", "8701")
		})
		t.Run("multi batch odku", func(t *testing.T) {
			exec(t, "CREATE TABLE odku_batches_r2(id INT PRIMARY KEY,v TINYINT UNSIGNED)")
			exec(t, "INSERT INTO odku_batches_r2 SELECT result,1 FROM generate_series(1,8193) g ORDER BY result")
			exec(t, "SET SESSION sql_mode=''")
			defer exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
			exec(t, "INSERT INTO odku_batches_r2 SELECT result,1 FROM generate_series(1,8193) g ORDER BY result ON DUPLICATE KEY UPDATE v=CASE WHEN id>=8192 THEN 300 ELSE 1 END")
			warningsAt(t, 8192, 8193)
			scalar(t, "SELECT SUM(v) FROM odku_batches_r2", "8701")
		})
		t.Run("multi batch update", func(t *testing.T) {
			exec(t, "CREATE TABLE update_r2(id INT PRIMARY KEY,v TINYINT UNSIGNED)")
			exec(t, "INSERT INTO update_r2 SELECT result,1 FROM generate_series(1,8192) g")
			exec(t, "INSERT INTO update_r2 VALUES (8193,1)")
			exec(t, "SELECT mo_ctl('dn','flush','"+database+".update_r2')")
			// NEXTVAL measures the actual input consumption order independently
			// of block scheduling. Sorting here would combine small batches.
			exec(t, "CREATE SEQUENCE update_ord START WITH 1")
			exec(t, "UPDATE IGNORE update_r2 SET v=CASE WHEN CAST(NEXTVAL('update_ord') AS UNSIGNED)>=8192 THEN 300 ELSE 1 END")
			warningsAt(t, 8192, 8193)
			scalar(t, "SELECT CURRVAL('update_ord')", "8193")
			scalar(t, "SELECT SUM(v) FROM update_r2", "8701")
		})
	})
}

func TestIntegerAssignment15345R3Wire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, query string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query, args...)
			require.NoError(t, err, query)
		}
		scalar := func(t *testing.T, query, want string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&got))
			require.Equal(t, want, got, query)
		}
		warningsAt := func(t *testing.T, total int, suffixes ...string) {
			t.Helper()
			require.EqualValues(t, total, wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, len(suffixes))
			for i, suffix := range suffixes {
				require.EqualValues(t, 1264, warnings[i].Code)
				require.True(t, strings.HasSuffix(warnings[i].Message, suffix), "%+v", warnings)
			}
		}
		exec(t, "CREATE TABLE relational(v TINYINT UNSIGNED)")
		for _, tc := range []struct {
			name, source, want string
			args               []any
			warnings           []string
		}{
			{"filtered_out", "SELECT x FROM (VALUES ROW(?), ROW(?)) AS d(x) WHERE x=255", "0:0", []any{300, 400}, nil},
			{"filtered_in", "SELECT x FROM (VALUES ROW(?), ROW(?)) AS d(x) WHERE x>350", "1:255", []any{300, 400}, []string{"at row 1"}},
			{"union_distinct", "(VALUES ROW(?) UNION DISTINCT VALUES ROW(?))", "2:510", []any{300, 400}, []string{"at row 1", "at row 2"}},
			{"limit", "(VALUES ROW(?), ROW(?) ORDER BY column_0 LIMIT 1)", "1:1", []any{300, 1}, nil},
			{"numeric_order", "(VALUES ROW(?), ROW(?) ORDER BY column_0 LIMIT 1)", "1:99", []any{100, 99}, nil},
			{"union_order", "(SELECT ? UNION DISTINCT SELECT ? ORDER BY 1 LIMIT 1)", "1:99", []any{100, 99}, nil},
			{"literal_filter", "SELECT x FROM (VALUES ROW(300), ROW(400)) AS d(x) WHERE x>350", "1:255", nil, []string{"at row 1"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "DELETE FROM relational")
				stmt, err := conn.PrepareContext(ctx, "INSERT IGNORE INTO relational "+tc.source)
				require.NoError(t, err)
				defer stmt.Close()
				for range 2 {
					_, err = stmt.ExecContext(ctx, tc.args...)
					require.NoError(t, err)
					warningsAt(t, len(tc.warnings), tc.warnings...)
					scalar(t, "SELECT CONCAT(COUNT(*),':',COALESCE(SUM(v),0)) FROM relational", tc.want)
					exec(t, "DELETE FROM relational")
				}
			})
		}
		t.Run("mixed_marker_union", func(t *testing.T) {
			exec(t, "CREATE TABLE marker_union(v BIGINT UNSIGNED)")
			stmt, err := conn.PrepareContext(ctx, "INSERT IGNORE INTO marker_union SELECT ? UNION DISTINCT SELECT ?")
			require.NoError(t, err)
			defer stmt.Close()
			for _, second := range []any{int64(1), "1"} {
				exec(t, "DELETE FROM marker_union")
				_, err = stmt.ExecContext(ctx, math.Nextafter(math.Exp2(64), 0), second)
				require.NoError(t, err)
				warningsAt(t, 0)
				scalar(t, "SELECT GROUP_CONCAT(CAST(v AS CHAR) ORDER BY v) FROM marker_union", "1,18446744073709549568")
			}
			exec(t, "DELETE FROM marker_union")
			_, err = stmt.ExecContext(ctx, 1.5, "1e2")
			require.Error(t, err)
			scalar(t, "SELECT COUNT(*) FROM marker_union", "0")
		})
		t.Run("sql_execute_numeric_domains", func(t *testing.T) {
			exec(t, "CREATE TABLE marker_sql(v BIGINT UNSIGNED)")
			exec(t, "PREPARE marker_p FROM 'INSERT IGNORE INTO marker_sql SELECT ? UNION DISTINCT SELECT ?'")
			defer exec(t, "DEALLOCATE PREPARE marker_p")
			for _, tc := range []struct{ assignment, want string }{
				{"CAST(100000008 AS FLOAT)", "1,100000008"},
				{"CAST(18446744073709549567 AS DECIMAL(20,0))", "1,18446744073709549567"},
				{"CAST(18446744073709551614 AS UNSIGNED)", "1,18446744073709551614"},
				{"NULL", "1"},
			} {
				exec(t, "DELETE FROM marker_sql")
				exec(t, "SET @marker_a="+tc.assignment+",@marker_b=1")
				exec(t, "EXECUTE marker_p USING @marker_a,@marker_b")
				warningsAt(t, 0)
				scalar(t, "SELECT GROUP_CONCAT(CAST(v AS CHAR) ORDER BY v) FROM marker_sql", tc.want)
				scalar(t, "SELECT COUNT(*) FROM marker_sql", "2")
			}
			exec(t, "DELETE FROM marker_sql")
			exec(t, "SET @marker_a=CAST(1.5 AS DOUBLE),@marker_b='1.5'")
			_, err := conn.ExecContext(ctx, "EXECUTE marker_p USING @marker_a,@marker_b")
			require.Error(t, err)
			scalar(t, "SELECT COUNT(*) FROM marker_sql", "0")
		})
		t.Run("mixed_marker_equal_display", func(t *testing.T) {
			exec(t, "CREATE TABLE marker_display(v BIGINT UNSIGNED)")
			exec(t, "SET @marker_f=CAST(100000008 AS FLOAT), @marker_s='100000010'")
			for i, tc := range []struct{ source, want string }{
				{"SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1", "100000008"},
				{"SELECT DISTINCT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1", "100000008"},
				{"SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1 GROUP BY x", "100000008"},
				{"SELECT ? UNION ALL SELECT ?", "100000008,100000010"},
				{"SELECT ? UNION DISTINCT SELECT ? WHERE FALSE", "100000008"},
				{"SELECT ? UNION DISTINCT SELECT ?", "100000010"},
			} {
				t.Run(fmt.Sprint(i), func(t *testing.T) {
					exec(t, "DELETE FROM marker_display")
					exec(t, "PREPARE display_p FROM 'INSERT IGNORE INTO marker_display "+tc.source+"'")
					defer exec(t, "DEALLOCATE PREPARE display_p")
					exec(t, "EXECUTE display_p USING @marker_f,@marker_s")
					warningsAt(t, 0)
					scalar(t, "SELECT GROUP_CONCAT(CAST(v AS CHAR) ORDER BY v) FROM marker_display", tc.want)
				})
			}
		})
		t.Run("outer_null_and_constant_arm", func(t *testing.T) {
			exec(t, "CREATE TABLE marker_outer(v BIGINT UNSIGNED)")
			exec(t, "INSERT IGNORE INTO marker_outer SELECT d.x FROM (VALUES ROW(1)) AS l(id) LEFT JOIN (VALUES ROW(?)) AS d(x) ON l.id=0", math.Exp2(64))
			warningsAt(t, 0)
			scalar(t, "SELECT COUNT(*) FROM marker_outer WHERE v IS NULL", "1")
			exec(t, "DELETE FROM marker_outer")
			exec(t, "INSERT IGNORE INTO marker_outer SELECT ? UNION DISTINCT SELECT 1", math.Nextafter(math.Exp2(64), 0))
			warningsAt(t, 0)
			scalar(t, "SELECT GROUP_CONCAT(CAST(v AS CHAR) ORDER BY v) FROM marker_outer", "1,18446744073709549568")
			exec(t, "DELETE FROM marker_outer")
			exec(t, "INSERT IGNORE INTO marker_outer SELECT ? UNION DISTINCT SELECT CAST(1 AS DECIMAL(3,0))", math.Nextafter(math.Exp2(64), 0))
			warningsAt(t, 0)
			scalar(t, "SELECT GROUP_CONCAT(CAST(v AS CHAR) ORDER BY v) FROM marker_outer", "1,18446744073709549568")
		})
		exec(t, "CREATE TABLE warning_order(id INT PRIMARY KEY,a TINYINT UNSIGNED,b SMALLINT UNSIGNED)")
		for _, mode := range []string{"select", "update", "values", "odku", "generated"} {
			for _, limit := range []int{1, 2, 3} {
				t.Run(fmt.Sprintf("%s_%d", mode, limit), func(t *testing.T) {
					exec(t, "DELETE FROM warning_order")
					exec(t, "SET SESSION sql_mode=''")
					defer exec(t, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
					exec(t, fmt.Sprintf("SET SESSION max_error_count=%d", limit))
					defer exec(t, "SET SESSION max_error_count=64")
					switch mode {
					case "select":
						exec(t, "INSERT IGNORE INTO warning_order SELECT x,y,z FROM (VALUES ROW(1,1,70000), ROW(2,300,70000)) AS d(x,y,z) ORDER BY x")
					case "update":
						exec(t, "INSERT INTO warning_order VALUES (1,1,1),(2,1,1)")
						exec(t, "UPDATE IGNORE warning_order SET a=CASE WHEN id=1 THEN 1 ELSE 300 END,b=70000 ORDER BY id")
					case "values":
						exec(t, "INSERT IGNORE INTO warning_order VALUES (1,1,70000),(2,300,70000)")
					case "odku":
						exec(t, "INSERT INTO warning_order VALUES (1,1,1),(2,1,1)")
						exec(t, "INSERT INTO warning_order VALUES (1,1,1),(2,1,1) ON DUPLICATE KEY UPDATE a=CASE WHEN id=1 THEN 1 ELSE 300 END,b=70000")
					case "generated":
						exec(t, "CREATE TABLE generated_order(id INT PRIMARY KEY,n INT,m INT,a TINYINT UNSIGNED GENERATED ALWAYS AS (n) STORED,b SMALLINT UNSIGNED GENERATED ALWAYS AS (m) STORED)")
						defer exec(t, "DROP TABLE generated_order")
						exec(t, "INSERT IGNORE INTO generated_order(id,n,m) VALUES (1,1,70000),(2,300,70000)")
					}
					warningsAt(t, 3, []string{"SMALLINT UNSIGNED assignment at row 1", "TINYINT UNSIGNED assignment at row 2", "SMALLINT UNSIGNED assignment at row 2"}[:limit]...)
					table := "warning_order"
					if mode == "generated" {
						table = "generated_order"
					}
					scalar(t, "SELECT GROUP_CONCAT(CONCAT(a,':',b) ORDER BY id) FROM "+table, "1:65535,255:65535")
				})
			}
		}
	})
}

func TestIntegerAssignment15345R4Wire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, query string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query, args...)
			require.NoError(t, err, query)
		}
		exec(t, "CREATE TABLE r4_target(v BIGINT UNSIGNED)")
		exec(t, "CREATE TABLE r4_pair(id INT,v BIGINT UNSIGNED)")
		exec(t, "CREATE TABLE r4_keys(id INT, s VARCHAR(20) COLLATE utf8mb4_unicode_ci, e ENUM('a','b'))")
		exec(t, "INSERT INTO r4_keys VALUES (1,'a','a'),(2,'A','a')")
		exec(t, "SET @r4_f=CAST(100000008 AS FLOAT),@r4_s='100000010',@r4_one='1',@r4_null=NULL")
		for _, tc := range []struct {
			name, source, params, want string
			pair                       bool
		}{
			{"distinct_values", "SELECT DISTINCT x FROM (VALUES ROW(?),ROW(?)) AS d(x)", "@r4_f,@r4_s", "100000010", false},
			{"distinct_filter", "SELECT DISTINCT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id>=1", "@r4_f,@r4_s", "100000010", false},
			{"distinct_union", "SELECT DISTINCT x FROM (SELECT ? AS x UNION ALL SELECT ?) d", "@r4_f,@r4_s", "100000010", false},
			{"distinct_join", "SELECT DISTINCT x FROM (SELECT ? AS x UNION ALL SELECT ?) d CROSS JOIN (SELECT 1 AS k) j", "@r4_f,@r4_s", "100000010", false},
			{"distinct_nested", "SELECT DISTINCT x FROM (SELECT DISTINCT x FROM (VALUES ROW(?),ROW(?)) AS d(x)) q", "@r4_f,@r4_s", "100000010", false},
			{"distinct_pruned", "SELECT x FROM (SELECT DISTINCT id,x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x)) q", "@r4_f,@r4_s", "100000008,100000010", false},
			{"distinct_two_payloads", "SELECT DISTINCT x,y FROM (VALUES ROW(?,?),ROW(?,?)) AS d(x,y)", "@r4_f,@r4_f,@r4_s,@r4_s", "100000010:100000010", true},
			{"distinct_pair", "SELECT DISTINCT id,x FROM (VALUES ROW(1,?),ROW(1,?)) AS d(id,x)", "@r4_f,@r4_s", "1:100000010", true},
			{"distinct_unicode_enum", "SELECT x FROM (SELECT DISTINCT k.s,k.e,d.x FROM r4_keys k JOIN (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) ON k.id=d.id) q", "@r4_f,@r4_s", "100000010", false},
			{"rollup", "SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1 GROUP BY x WITH ROLLUP", "@r4_f,@r4_s", "100000008,NULL", false},
			{"cube", "SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1 GROUP BY CUBE(x)", "@r4_f,@r4_s", "100000008,NULL", false},
			{"grouping_sets", "SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1 GROUP BY GROUPING SETS ((x),())", "@r4_f,@r4_s", "100000008,NULL", false},
			{"rollup_real_null", "SELECT x FROM (VALUES ROW(1,?),ROW(2,?),ROW(3,?)) AS d(id,x) WHERE id<>2 GROUP BY x WITH ROLLUP", "@r4_f,@r4_s,@r4_null", "100000008,NULL,NULL", false},
			{"except", "SELECT ? EXCEPT SELECT ?", "@r4_f,@r4_one", "100000008", false},
			{"intersect", "SELECT ? INTERSECT SELECT ?", "@r4_f,@r4_s", "100000008", false},
			{"intersect_all", "SELECT ? INTERSECT ALL SELECT ?", "@r4_f,@r4_s", "100000008", false},
			{"except_all", "SELECT ? EXCEPT ALL SELECT ?", "@r4_f,@r4_one", "100000008", false},
			{"except_removed", "SELECT ? EXCEPT SELECT ?", "@r4_f,@r4_s", "", false},
			{"intersect_missing", "SELECT ? INTERSECT SELECT ?", "@r4_f,@r4_one", "", false},
			{"except_duplicate", "(SELECT ? UNION ALL SELECT ?) EXCEPT SELECT ?", "@r4_f,@r4_s,@r4_one", "100000010", false},
			{"intersect_duplicate", "(SELECT ? UNION ALL SELECT ?) INTERSECT SELECT ?", "@r4_f,@r4_s,@r4_s", "100000010", false},
			{"intersect_all_duplicate", "(SELECT ? UNION ALL SELECT ?) INTERSECT ALL (SELECT ? UNION ALL SELECT ?)", "@r4_f,@r4_s,@r4_s,@r4_s", "100000008,100000010", false},
			{"except_all_duplicate", "(SELECT ? UNION ALL SELECT ?) EXCEPT ALL SELECT ?", "@r4_f,@r4_s,@r4_one", "100000008,100000010", false},
			{"intersect_pair", "SELECT 1,? INTERSECT SELECT 1,?", "@r4_f,@r4_s", "1:100000008", true},
			{"intersect_pair_missing", "SELECT 1,? INTERSECT SELECT 2,?", "@r4_f,@r4_s", "", true},
			{"intersect_two_payloads", "SELECT ?,? INTERSECT SELECT ?,?", "@r4_f,@r4_f,@r4_s,@r4_s", "100000008:100000008", true},
			{"except_all_matched", "(SELECT ? UNION ALL SELECT ?) EXCEPT ALL (SELECT ? UNION ALL SELECT ?)", "@r4_f,@r4_s,@r4_s,@r4_s", "", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table, value := "r4_target", "COALESCE(CAST(v AS CHAR),'NULL')"
				if tc.pair {
					table, value = "r4_pair", "CONCAT(id,':',COALESCE(CAST(v AS CHAR),'NULL'))"
				}
				for _, verb := range []string{"INSERT IGNORE", "INSERT"} {
					exec(t, "PREPARE r4_p FROM '"+verb+" INTO "+table+" "+tc.source+"'")
					for range 2 {
						exec(t, "DELETE FROM "+table)
						exec(t, "EXECUTE r4_p USING "+tc.params)
						require.EqualValues(t, 0, wire.LastWarningCount(t))
						var got string
						require.NoError(t, conn.QueryRowContext(ctx, "SELECT COALESCE(GROUP_CONCAT("+value+" ORDER BY v IS NULL,v),'') FROM "+table).Scan(&got))
						require.Equal(t, tc.want, got, verb)
					}
					exec(t, "DEALLOCATE PREPARE r4_p")
				}
			})
		}
		t.Run("rollup_empty_and_null_constraints", func(t *testing.T) {
			exec(t, "CREATE TABLE r4_required(v BIGINT UNSIGNED NOT NULL)")
			const source = "SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1 GROUP BY x WITH ROLLUP"
			exec(t, "DELETE FROM r4_target")
			exec(t, "PREPARE r4_empty FROM 'INSERT IGNORE INTO r4_target SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=0 GROUP BY x WITH ROLLUP'")
			defer exec(t, "DEALLOCATE PREPARE r4_empty")
			exec(t, "EXECUTE r4_empty USING @r4_f,@r4_s")
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			var count, nonNull int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*),COUNT(v) FROM r4_target").Scan(&count, &nonNull))
			require.Zero(t, nonNull)
			var expectedCount int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM (SELECT x FROM (VALUES ROW(1,100000008),ROW(2,100000010)) AS d(id,x) WHERE id=0 GROUP BY x WITH ROLLUP) q").Scan(&expectedCount))
			require.Equal(t, expectedCount, count)
			for _, verb := range []string{"INSERT", "INSERT IGNORE"} {
				exec(t, "DELETE FROM r4_required")
				_, controlErr := conn.ExecContext(ctx, verb+" INTO r4_required SELECT 100000008 UNION ALL SELECT NULL")
				exec(t, "DELETE FROM r4_required")
				exec(t, "PREPARE r4_required_p FROM '"+verb+" INTO r4_required "+source+"'")
				_, actualErr := conn.ExecContext(ctx, "EXECUTE r4_required_p USING @r4_f,@r4_s")
				exec(t, "DEALLOCATE PREPARE r4_required_p")
				if controlErr != nil {
					var control, actual *mysql.MySQLError
					require.ErrorAs(t, controlErr, &control)
					require.ErrorAs(t, actualErr, &actual)
					require.Equal(t, control.Number, actual.Number)
				} else {
					require.NoError(t, actualErr)
					var got string
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT GROUP_CONCAT(v ORDER BY v) FROM r4_required").Scan(&got))
					require.Equal(t, "0,100000008", got)
				}
			}
		})
		t.Run("rollup_range_warning", func(t *testing.T) {
			exec(t, "CREATE TABLE r4_small(v TINYINT UNSIGNED)")
			exec(t, "PREPARE r4_small_p FROM 'INSERT IGNORE INTO r4_small SELECT x FROM (VALUES ROW(1,?),ROW(2,?)) AS d(id,x) WHERE id=1 GROUP BY x WITH ROLLUP'")
			defer exec(t, "DEALLOCATE PREPARE r4_small_p")
			exec(t, "EXECUTE r4_small_p USING @r4_f,@r4_s")
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, 1)
			require.EqualValues(t, 1264, warnings[0].Code)
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CONCAT(COUNT(*),':',COUNT(v),':',SUM(v)) FROM r4_small").Scan(&got))
			require.Equal(t, "2:1:255", got)
		})
		t.Run("except_uint64", func(t *testing.T) {
			exec(t, "DELETE FROM r4_target")
			exec(t, "INSERT IGNORE INTO r4_target SELECT ? EXCEPT SELECT ?", math.Nextafter(math.Exp2(64), 0), "1")
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST(v AS CHAR) FROM r4_target").Scan(&got))
			require.Equal(t, "18446744073709549568", got)
		})
	})
}

func TestIntegerAssignment15345R5Wire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, query string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query, args...)
			require.NoError(t, err, query)
		}
		scalar := func(t *testing.T, query string) int64 {
			t.Helper()
			var n int64
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n), query)
			return n
		}
		exec(t, "CREATE TABLE r4_boundary(v BIGINT UNSIGNED)")
		exec(t, "SET @f=CAST(100000008 AS FLOAT), @s='100000010', @i=7, @text7='7'")
		const joined = "SELECT DISTINCT d.x FROM (SELECT ? AS x UNION ALL SELECT ?) d CROSS JOIN (SELECT 1 AS k) j"
		const values = "SELECT DISTINCT x FROM (VALUES ROW(?), ROW(?)) AS d(x)"
		const nested = "SELECT DISTINCT x FROM (" + values + ") n"
		const predicate = " WHERE CAST(nextval('r4_boundary_seq') AS SIGNED) = 2"
		// The FLOAT and string markers have identical visible text. No second
		// distinct row exists to consume sequence value 2 or change the target.
		for _, tc := range []struct {
			name, verb, source string
			binary, update     bool
		}{
			{"join", "INSERT IGNORE", joined, false, false},
			{"strict", "INSERT", joined, false, false},
			{"values", "INSERT IGNORE", values, false, false},
			{"nested", "INSERT", nested, false, false},
			{"binary", "INSERT IGNORE", joined, true, false},
			{"update", "UPDATE", joined, false, true},
			{"update_ignore", "UPDATE IGNORE", joined, false, true},
			{"update_binary", "UPDATE IGNORE", values, true, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "DELETE FROM r4_boundary")
				exec(t, "CREATE SEQUENCE r4_boundary_seq START WITH 1")
				defer exec(t, "DROP SEQUENCE r4_boundary_seq")
				source := "SELECT q.x FROM (" + tc.source + ") q" + predicate
				query := tc.verb + " INTO r4_boundary " + source
				params := "@f,@s"
				if tc.update {
					exec(t, "INSERT INTO r4_boundary VALUES (42)")
					params = "@i,@text7"
					query = tc.verb + " r4_boundary t CROSS JOIN (" + source + ") u SET t.v=u.x"
				}
				if tc.binary {
					exec(t, query, int64(7), "7")
				} else {
					exec(t, "PREPARE p FROM '"+strings.ReplaceAll(query, "'", "''")+"'")
					defer exec(t, "DEALLOCATE PREPARE p")
					exec(t, "EXECUTE p USING "+params)
				}
				require.Zero(t, wire.LastWarningCount(t))
				count := scalar(t, "SELECT COUNT(*) FROM r4_boundary")
				cursor := scalar(t, "SELECT currval('r4_boundary_seq')")
				if tc.update {
					require.EqualValues(t, 1, count)
					require.EqualValues(t, 42, scalar(t, "SELECT v FROM r4_boundary"), "currval=%d", cursor)
				} else {
					require.Zero(t, count, "currval=%d", cursor)
				}
				require.EqualValues(t, 1, cursor)
			})
		}
		t.Run("warning_per_distinct_row", func(t *testing.T) {
			exec(t, "DELETE FROM r4_boundary")
			exec(t, "INSERT IGNORE INTO r4_boundary SELECT q.x FROM ("+joined+") q WHERE CAST(CONCAT(q.x,'x') AS SIGNED)>0", int64(7), "7")
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, 1)
			require.EqualValues(t, 1292, warnings[0].Code)
			require.Contains(t, warnings[0].Message, "7x")
			require.EqualValues(t, 1, scalar(t, "SELECT COUNT(*) FROM r4_boundary WHERE v=7"))
		})
		t.Run("pure_visible_key", func(t *testing.T) {
			exec(t, "DELETE FROM r4_boundary")
			exec(t, "INSERT INTO r4_boundary SELECT q.x FROM ("+joined+") q WHERE q.x='7'", int64(7), "8")
			require.Zero(t, wire.LastWarningCount(t))
			require.EqualValues(t, 1, scalar(t, "SELECT COUNT(*) FROM r4_boundary"))
			require.EqualValues(t, 7, scalar(t, "SELECT v FROM r4_boundary"))
		})
	})
}

func TestIntegerAssignment15345TinyIntOneWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		_, err := conn.ExecContext(ctx, "SET SESSION sql_mode='STRICT_TRANS_TABLES'")
		require.NoError(t, err)
		for _, tc := range []struct {
			oid, column string
			want        int
		}{
			{"int8", "TINYINT(1)", 127},
			{"uint8", "TINYINT(1) UNSIGNED", 255},
		} {
			t.Run(tc.oid, func(t *testing.T) {
				table := "tiny_one_" + tc.oid
				exec := func(q string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, q)
					require.NoError(t, err, q)
				}
				reject := func(q string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, q)
					var diagnostic *mysql.MySQLError
					require.ErrorAs(t, err, &diagnostic, q)
					require.EqualValues(t, 1264, diagnostic.Number)
					require.Equal(t, "22003", string(diagnostic.SQLState[:]))
					require.Equal(t, "data out of range: data type "+tc.oid+", value '300'", diagnostic.Message)
				}
				check := func(want int) {
					t.Helper()
					var got int
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM "+table+" WHERE id=1").Scan(&got))
					require.Equal(t, want, got)
				}
				clamp := func(q string) {
					t.Helper()
					exec(q)
					require.EqualValues(t, 1, wire.LastWarningCount(t))
					warnings := readShowWarnings(t, ctx, conn)
					require.Len(t, warnings, 1)
					require.Equal(t, "Warning", warnings[0].Level)
					require.EqualValues(t, 1264, warnings[0].Code)
					check(tc.want)
				}

				exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v " + tc.column + ")")
				reject("INSERT INTO " + table + " VALUES (1,300)")
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count))
				require.Zero(t, count)
				clamp("INSERT IGNORE INTO " + table + " VALUES (1,300)")
				exec("UPDATE " + table + " SET v=0 WHERE id=1")
				exec("UPDATE " + table + " SET v=300 WHERE id=2")
				require.Zero(t, wire.LastWarningCount(t))
				reject("UPDATE " + table + " SET v=300 WHERE id=1")
				check(0)
				clamp("UPDATE IGNORE " + table + " SET v=300 WHERE id=1")
			})
		}
	})
}

func TestIntegerAssignment15345CR1MixedWarningsWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec(t, "CREATE TABLE mixed_cr1(id INT PRIMARY KEY, v TINYINT, n INT, CONSTRAINT ck_cr1 CHECK(n>0))")
		for _, tc := range []struct {
			name, values string
			codes        []uint16
		}{
			{"duplicate_middle", "(1,300,1),(2,1,1),(3,-300,1)", []uint16{1264, 1062, 1264}},
			{"check_middle", "(1,300,1),(4,1,-1),(3,-300,1)", []uint16{1264, 3819, 1264}},
			{"duplicate_first", "(2,1,1),(1,300,1),(3,-300,1)", []uint16{1062, 1264, 1264}},
			{"check_first", "(4,1,-1),(1,300,1),(3,-300,1)", []uint16{3819, 1264, 1264}},
		} {
			for _, limit := range []int{1, 2, 64} {
				t.Run(fmt.Sprintf("%s/%d", tc.name, limit), func(t *testing.T) {
					exec(t, "DELETE FROM mixed_cr1")
					exec(t, "INSERT INTO mixed_cr1 VALUES (2,1,1)")
					exec(t, fmt.Sprintf("SET max_error_count=%d", limit))
					exec(t, "INSERT IGNORE INTO mixed_cr1 VALUES "+tc.values)
					require.EqualValues(t, len(tc.codes), wire.LastWarningCount(t))
					warnings := readShowWarnings(t, ctx, conn)
					var codes []uint16
					for i, w := range warnings {
						require.Equal(t, "Warning", w.Level)
						codes = append(codes, w.Code)
						switch tc.codes[i] {
						case 1264:
							require.Contains(t, w.Message, fmt.Sprintf("at row %d", i+1))
						case 1062:
							require.Contains(t, w.Message, "Duplicate entry '2'")
						case 3819:
							require.Contains(t, w.Message, "Check constraint 'ck_cr1'")
						}
					}
					require.Equal(t, tc.codes[:min(limit, len(tc.codes))], codes)
					var count int
					require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&count))
					require.Equal(t, len(tc.codes), count)
					if tc.name == "duplicate_middle" && limit == 64 {
						var w castWarningRow
						require.NoError(t, conn.QueryRowContext(ctx, "SHOW WARNINGS LIMIT 1,1").Scan(&w.Level, &w.Code, &w.Message))
						require.EqualValues(t, 1062, w.Code)
						require.Contains(t, w.Message, "Duplicate entry '2'")
					}
				})
			}
		}
		t.Run("update source order", func(t *testing.T) {
			exec(t, "CREATE TABLE mixed_update_cr1(id INT PRIMARY KEY, u INT UNIQUE, v TINYINT)")
			exec(t, "INSERT INTO mixed_update_cr1 VALUES (1,1,1),(2,2,1),(3,3,1),(4,4,1)")
			exec(t, "SET max_error_count=64")
			exec(t, "UPDATE IGNORE mixed_update_cr1 SET u=CASE WHEN id=2 THEN 4 ELSE u END, v=CASE WHEN id=2 THEN 1 ELSE 300 END WHERE id<=3 ORDER BY id")
			require.EqualValues(t, 3, wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, 3)
			require.Equal(t, []uint16{1264, 1062, 1264}, []uint16{warnings[0].Code, warnings[1].Code, warnings[2].Code})
			require.Contains(t, warnings[0].Message, "at row 1")
			require.Contains(t, warnings[1].Message, "Duplicate entry '4'")
			require.Contains(t, warnings[2].Message, "at row 3")
		})
	})
}

func TestIntegerAssignment15345CR1ExplicitSourceWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, q string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q, args...)
			require.NoError(t, err, q)
		}
		exec(t, "CREATE TABLE explicit_cr1(v TINYINT(1))")
		for _, tc := range []struct {
			cast           string
			value          any
			want, warnings int
		}{
			{"CAST(? AS CHAR(1))", int64(300), 3, 0},
			{"CAST(? AS CHAR(2))", int64(300), 30, 0},
			{"CAST(? AS VARCHAR(2))", int64(300), 30, 0},
			{"CAST(? AS BINARY(2))", int64(300), 30, 0},
			{"?", int64(300), 127, 1},
			{"?", "300", 127, 1},
			{"?", float64(300.5), 127, 1},
		} {
			for _, form := range []string{"INSERT IGNORE INTO explicit_cr1 SELECT %s", "INSERT IGNORE INTO explicit_cr1 VALUES (%s)", "UPDATE IGNORE explicit_cr1 SET v=%s", "INSERT INTO explicit_cr1 SELECT %s", "INSERT INTO explicit_cr1 VALUES (%s)"} {
				t.Run(fmt.Sprintf("%s/%s/%T", form, tc.cast, tc.value), func(t *testing.T) {
					exec(t, "DELETE FROM explicit_cr1")
					if strings.HasPrefix(form, "UPDATE") {
						exec(t, "INSERT INTO explicit_cr1 VALUES (1)")
					}
					stmt, err := conn.PrepareContext(ctx, fmt.Sprintf(form, tc.cast))
					require.NoError(t, err)
					defer stmt.Close()
					_, err = stmt.ExecContext(ctx, tc.value)
					if tc.warnings != 0 && strings.HasPrefix(form, "INSERT INTO") {
						var me *mysql.MySQLError
						require.ErrorAs(t, err, &me)
						require.EqualValues(t, 1264, me.Number)
						return
					}
					require.NoError(t, err)
					require.EqualValues(t, tc.warnings, wire.LastWarningCount(t))
					var got int
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM explicit_cr1").Scan(&got))
					require.Equal(t, tc.want, got)
				})
			}
		}
		t.Run("decimal parameter and explicit conversion in one source", func(t *testing.T) {
			exec(t, "DELETE FROM explicit_cr1")
			exec(t, "PREPARE cr1_decimal FROM 'INSERT IGNORE INTO explicit_cr1 SELECT CAST(? AS CHAR(2)) UNION ALL SELECT ?'")
			defer exec(t, "DEALLOCATE PREPARE cr1_decimal")
			exec(t, "SET @cr1_d=CAST(300.50 AS DECIMAL(5,2))")
			exec(t, "EXECUTE cr1_decimal USING @cr1_d,@cr1_d")
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			warnings := readShowWarnings(t, ctx, conn)
			require.Len(t, warnings, 1)
			require.EqualValues(t, 1264, warnings[0].Code)
			var values string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT GROUP_CONCAT(v ORDER BY v) FROM explicit_cr1").Scan(&values))
			require.Equal(t, "30,127", values)
		})
	})
}

func TestIntegerAssignment15345CR1ColumnIdentityWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, q string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q, args...)
			require.NoError(t, err, q)
		}
		exec(t, "CREATE TABLE identity_cr1 (id INT PRIMARY KEY, col_a TINYINT, col_b TINYINT)")
		for _, tc := range []struct {
			q    string
			args []any
		}{
			{"INSERT IGNORE INTO identity_cr1 VALUES (1,300,-300)", nil},
			{"INSERT IGNORE INTO identity_cr1 SELECT 1,300,-300", nil},
			{"UPDATE IGNORE identity_cr1 SET col_a=300,col_b=-300", nil},
			{"INSERT IGNORE INTO identity_cr1 VALUES (1,?,?)", []any{int64(300), "-300"}},
			{"UPDATE IGNORE identity_cr1 SET col_a=?,col_b=?", []any{int64(300), "-300"}},
			{"INSERT INTO identity_cr1 VALUES (1,1,1) ON DUPLICATE KEY UPDATE col_a=300,col_b=-300", nil},
			{"INSERT INTO identity_cr1 VALUES (1,300,-300)", nil},
			{"UPDATE identity_cr1 SET col_a=300,col_b=-300", nil},
		} {
			t.Run(tc.q, func(t *testing.T) {
				exec(t, "SET sql_mode=''")
				exec(t, "DELETE FROM identity_cr1")
				if strings.HasPrefix(tc.q, "UPDATE") || strings.Contains(tc.q, "ON DUPLICATE") {
					exec(t, "INSERT INTO identity_cr1 VALUES (1,1,1)")
				}
				exec(t, tc.q, tc.args...)
				require.EqualValues(t, 2, wire.LastWarningCount(t))
				warnings := readShowWarnings(t, ctx, conn)
				require.Len(t, warnings, 2)
				for i, name := range []string{"col_a", "col_b"} {
					require.EqualValues(t, 1264, warnings[i].Code)
					require.Contains(t, warnings[i].Message, name)
				}
			})
		}
	})
}

func TestIntegerAssignment15345CR2FloatSourceWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec(t, "SET sql_mode='STRICT_ALL_TABLES'")
		exec(t, "CREATE TABLE explicit_cr2(v BIGINT)")
		for _, insert := range []string{"INSERT IGNORE INTO", "INSERT INTO"} {
			for _, form := range []string{"SELECT %s UNION ALL SELECT ''1''", "VALUES ROW(%s), ROW(''1'')"} {
				for _, tc := range []struct {
					expr, value, want string
				}{
					{"CAST(? AS FLOAT)", "16777217", "1,16777216"},
					{"?", "16777217", "1,16777217"},
					{"?", "'16777217'", "1,16777217"},
				} {
					t.Run(insert+"/"+form+"/"+tc.expr+"/"+tc.value, func(t *testing.T) {
						exec(t, "DELETE FROM explicit_cr2")
						exec(t, "PREPARE cr2_stmt FROM '"+insert+" explicit_cr2 "+fmt.Sprintf(form, tc.expr)+"'")
						defer exec(t, "DEALLOCATE PREPARE cr2_stmt")
						exec(t, "SET @cr2_a="+tc.value)
						exec(t, "EXECUTE cr2_stmt USING @cr2_a")
						require.Zero(t, wire.LastWarningCount(t))
						var got string
						require.NoError(t, conn.QueryRowContext(ctx, "SELECT GROUP_CONCAT(v ORDER BY v) FROM explicit_cr2").Scan(&got))
						require.Equal(t, tc.want, got)
					})
				}
			}
		}
	})
}

func TestIntegerAssignment15345GeneratedExplicitWire(t *testing.T) {
	withCastWarningConn(t, func(_ context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		for _, storage := range []string{"STORED", "VIRTUAL"} {
			for _, tc := range []struct {
				source, target, expression, input, want string
			}{
				{"INT", "BIGINT UNSIGNED", "CAST(x AS UNSIGNED)", "-1", "18446744073709551615"},
				{"BIGINT", "BIGINT UNSIGNED", "CONVERT(x, UNSIGNED)", "-1", "18446744073709551615"},
				{"BIGINT UNSIGNED", "BIGINT", "CAST(x AS SIGNED)", "18446744073709551615", "-1"},
				{"BIGINT UNSIGNED", "BIGINT", "CONVERT(x, SIGNED)", "18446744073709551615", "-1"},
				{"DOUBLE", "BIGINT UNSIGNED", "CAST(x AS UNSIGNED)", "-1", "18446744073709551615"},
				{"DECIMAL(20,2)", "BIGINT", "CAST(x AS SIGNED)", "-1.75", "-2"},
				{"VARCHAR(24)", "BIGINT UNSIGNED", "CAST(x AS UNSIGNED)", "'-1'", "18446744073709551615"},
				{"CHAR(24)", "BIGINT", "CAST(x AS SIGNED)", "'-1'", "-1"},
				{"VARCHAR(24)", "BIGINT UNSIGNED", "CONVERT(x, UNSIGNED)", "'-1'", "18446744073709551615"},
				{"CHAR(24)", "BIGINT", "CONVERT(x, SIGNED)", "'-1'", "-1"},
				{"BIGINT", "INT", "CAST(x AS INT)", "-1", "-1"},
				{"BIGINT", "INT", "x::int", "-1", "-1"},
				{"BIGINT", "TINYINT", "x::tinyint", "-1", "-1"},
				{"VARCHAR(24)", "SMALLINT", "CAST(x AS SMALLINT)", "'-1'", "-1"},
				{"DOUBLE", "BIGINT", "CAST(x AS BIGINT)", "-1", "-1"},
			} {
				t.Run(storage+"/"+tc.source+"/"+tc.expression, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), castWarningTimeout)
					defer cancel()
					mustExecAll(t, ctx, conn, "CREATE TABLE generated_cast (id INT PRIMARY KEY, x "+tc.source+", g "+tc.target+" AS ("+tc.expression+") "+storage+")")
					defer mustExecAll(t, ctx, conn, "DROP TABLE generated_cast")
					for _, query := range []string{
						"INSERT INTO generated_cast(id,x) VALUES (1," + tc.input + ")",
						"INSERT IGNORE INTO generated_cast(id,x) VALUES (1," + tc.input + ")",
						"UPDATE generated_cast SET x=" + tc.input,
						"UPDATE IGNORE generated_cast SET x=" + tc.input,
						"REPLACE INTO generated_cast(id,x) VALUES (1," + tc.input + ")",
					} {
						t.Run(query, func(t *testing.T) {
							mustExecAll(t, ctx, conn, "DELETE FROM generated_cast")
							if strings.HasPrefix(query, "UPDATE") || strings.HasPrefix(query, "REPLACE") {
								mustExecAll(t, ctx, conn, "INSERT INTO generated_cast(id,x) VALUES (1,0)")
							}
							mustExecAll(t, ctx, conn, query)
							require.Zero(t, wire.LastWarningCount(t))
							require.Empty(t, readShowWarnings(t, ctx, conn))
							var got string
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT g FROM generated_cast").Scan(&got))
							require.Equal(t, tc.want, got)
						})
					}
				})
			}
		}
	})
}

func TestIntegerAssignment15345GeneratedImplicitWire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		for _, storage := range []string{"STORED", "VIRTUAL"} {
			t.Run(storage, func(t *testing.T) {
				exec := func(query string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, query)
					require.NoError(t, err, query)
				}
				exec("CREATE TABLE generated_clamp (id INT PRIMARY KEY, x INT, g TINYINT UNSIGNED AS (x+1) " + storage + ")")
				defer exec("DROP TABLE generated_clamp")
				_, err := conn.ExecContext(ctx, "INSERT INTO generated_clamp(id,x) VALUES (1,299)")
				var me *mysql.MySQLError
				require.ErrorAs(t, err, &me)
				require.EqualValues(t, 1264, me.Number)
				var count int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM generated_clamp").Scan(&count))
				require.Zero(t, count)
				for _, query := range []string{"INSERT IGNORE INTO generated_clamp(id,x) VALUES (1,299)", "UPDATE IGNORE generated_clamp SET x=299"} {
					exec(query)
					require.EqualValues(t, 1, wire.LastWarningCount(t))
					warnings := readShowWarnings(t, ctx, conn)
					require.Len(t, warnings, 1)
					require.EqualValues(t, 1264, warnings[0].Code)
					require.Contains(t, warnings[0].Message, "'g'")
					var got int
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT g FROM generated_clamp").Scan(&got))
					require.Equal(t, 255, got)
				}
			})
		}
	})
}

func TestIntegerAssignment15345GeneratedWidthCastWire(t *testing.T) {
	withCastWarningConn(t, func(setup context.Context, _ ServiceOperator, _ string, conn *sql.Conn, _ *castWarningWireConn) {
		mustExecAll(t, setup, conn, "CREATE TABLE width_source(x BIGINT)", "INSERT INTO width_source VALUES (300)")
		for _, storage := range []string{"STORED", "VIRTUAL"} {
			for _, expression := range []string{"CAST(x AS TINYINT)", "x::tinyint"} {
				t.Run(storage+"/"+expression, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), castWarningTimeout)
					defer cancel()
					var got string
					err := conn.QueryRowContext(ctx, "SELECT "+expression+" FROM width_source").Scan(&got)
					var ordinary *mysql.MySQLError
					require.ErrorAs(t, err, &ordinary)
					mustExecAll(t, ctx, conn, "CREATE TABLE width_cast(id INT PRIMARY KEY, x BIGINT, g TINYINT AS ("+expression+") "+storage+")")
					defer mustExecAll(t, ctx, conn, "DROP TABLE width_cast")
					for _, query := range []string{
						"INSERT INTO width_cast(id,x) VALUES (1,300)",
						"INSERT IGNORE INTO width_cast(id,x) VALUES (1,300)",
						"UPDATE width_cast SET x=300",
						"UPDATE IGNORE width_cast SET x=300",
						"REPLACE INTO width_cast(id,x) VALUES (1,300)",
					} {
						t.Run(query, func(t *testing.T) {
							mustExecAll(t, ctx, conn, "DELETE FROM width_cast")
							want := 0
							if strings.HasPrefix(query, "UPDATE") || strings.HasPrefix(query, "REPLACE") {
								mustExecAll(t, ctx, conn, "INSERT INTO width_cast(id,x) VALUES (1,1)")
								want = 1
							}
							_, err := conn.ExecContext(ctx, query)
							var actual *mysql.MySQLError
							require.ErrorAs(t, err, &actual)
							require.Equal(t, ordinary.Number, actual.Number)
							var count int
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM width_cast WHERE x=1 AND g=1").Scan(&count))
							require.Equal(t, want, count)
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM width_cast").Scan(&count))
							require.Equal(t, want, count)
						})
					}
				})
			}
		}
	})
}

func TestIntegerAssignment15345GeneratedArchiveWire(t *testing.T) {
	withCastWarningConn(t, func(setup context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		_, err := conn.ExecContext(setup, "SET sql_mode='STRICT_ALL_TABLES'")
		require.NoError(t, err)
		for _, storage := range []string{"STORED", "VIRTUAL"} {
			for _, tc := range []struct {
				name, source, target, castType, input, clamp string
			}{
				{"c4a-unsigned", "BIGINT", "INT UNSIGNED", "UNSIGNED INTEGER", "4294967296", "4294967295"},
				{"c4a-signed", "BIGINT", "INT", "SIGNED INTEGER", "2147483648", "2147483647"},
				{"c4b-unsigned", "BIGINT", "BIGINT UNSIGNED", "UNSIGNED INT", "-1", ""},
				{"c4b-signed", "BIGINT UNSIGNED", "BIGINT", "SIGNED INT", "18446744073709551615", ""},
				{"c4b-int-narrow", "BIGINT", "INT UNSIGNED", "UNSIGNED INT", "4294967296", "4294967295"},
				{"c4b-int-narrow-signed", "BIGINT", "INT", "SIGNED INT", "2147483648", "2147483647"},
				{"c4b-narrow", "BIGINT", "TINYINT UNSIGNED", "UNSIGNED INT", "300", "255"},
				{"c4b-narrow-signed", "BIGINT", "TINYINT", "SIGNED INT", "128", "127"},
				{"unsigned-control", "BIGINT", "TINYINT UNSIGNED", "UNSIGNED", "300", "255"},
			} {
				for _, expression := range []string{"CAST(x AS " + tc.castType + ")", "CONVERT(x, " + tc.castType + ")"} {
					t.Run(storage+"/"+tc.name+"/"+expression, func(t *testing.T) {
						checkGeneratedArchiveWire(t, conn, wire, storage, tc.source, tc.target, expression, tc.input, tc.clamp)
					})
				}
			}
			for _, tc := range []struct {
				name, target, expression, input, clamp string
			}{
				{"c4c", "TINYINT UNSIGNED", "IF(s REGEXP '^x', x, 0)", "300", "255"},
				{"decimal-control", "TINYINT UNSIGNED", "CAST(x AS DECIMAL(20,0))", "300", "255"},
				{"c4b-inner-error", "TINYINT UNSIGNED", "CAST(x AS UNSIGNED INT)", "-1", ""},
				{"c4c-explicit", "BIGINT UNSIGNED", "CAST(IF(s REGEXP '^x', x, 0) AS UNSIGNED INT)", "-1", ""},
				{"nested-matching", "BIGINT UNSIGNED", "CAST(CAST(x AS SIGNED) AS UNSIGNED INT)", "-1", ""},
				{"nested-narrow", "INT UNSIGNED", "CAST(CAST(x AS SIGNED) AS UNSIGNED INT)", "4294967296", "4294967295"},
				{"nested-inner-error", "INT UNSIGNED", "CAST(CAST(x AS SIGNED) AS UNSIGNED INT)", "-1", ""},
				{"width-control", "INT UNSIGNED", "CAST(x AS INT UNSIGNED)", "4294967296", ""},
				{"nested-width-control", "INT UNSIGNED", "CAST(CAST(x AS UNSIGNED INT) AS INT UNSIGNED)", "4294967296", ""},
			} {
				t.Run(storage+"/"+tc.name, func(t *testing.T) {
					checkGeneratedArchiveWire(t, conn, wire, storage, "BIGINT", tc.target, tc.expression, tc.input, tc.clamp)
				})
			}
		}
	})
}

func checkGeneratedArchiveWire(t *testing.T, conn *sql.Conn, wire *castWarningWireConn, storage, source, target, expression, input, clamp string) {
	t.Helper()
	// Share the wire session, but bound each independent expression separately.
	ctx, cancel := context.WithTimeout(t.Context(), castWarningTimeout)
	defer cancel()
	exec := func(t *testing.T, query string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	exec(t, "CREATE TABLE archive_source (x "+source+", s VARCHAR(8))")
	defer exec(t, "DROP TABLE archive_source")
	exec(t, "INSERT INTO archive_source VALUES ("+input+",'xyz')")
	var ordinary *mysql.MySQLError
	var got string
	err := conn.QueryRowContext(ctx, "SELECT "+expression+" FROM archive_source").Scan(&got)
	if clamp == "" {
		require.ErrorAs(t, err, &ordinary)
	} else {
		require.NoError(t, err)
	}
	exec(t, "CREATE TABLE archive_cast (id INT PRIMARY KEY, x "+source+", s VARCHAR(8), g "+target+" AS ("+expression+") "+storage+")")
	defer exec(t, "DROP TABLE archive_cast")
	for _, operation := range []string{"INSERT", "INSERT IGNORE", "UPDATE", "UPDATE IGNORE"} {
		t.Run(operation, func(t *testing.T) {
			exec(t, "DELETE FROM archive_cast")
			update := strings.HasPrefix(operation, "UPDATE")
			query := operation + " INTO archive_cast(id,x,s) VALUES (1," + input + ",'xyz')"
			if update {
				exec(t, "INSERT INTO archive_cast(id,x,s) VALUES (1,1,'xyz')")
				require.Zero(t, wire.LastWarningCount(t))
				query = operation + " archive_cast SET x=" + input
			}
			_, err := conn.ExecContext(ctx, query)
			if clamp != "" && strings.HasSuffix(operation, "IGNORE") {
				require.NoError(t, err, query)
				require.EqualValues(t, 1, wire.LastWarningCount(t))
				warnings := readShowWarnings(t, ctx, conn)
				require.Len(t, warnings, 1)
				require.EqualValues(t, 1264, warnings[0].Code)
				require.Contains(t, warnings[0].Message, "'g'")
				var x, g string
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT x,g FROM archive_cast").Scan(&x, &g))
				require.Equal(t, input, x)
				require.Equal(t, clamp, g)
				return
			}
			var actual *mysql.MySQLError
			require.ErrorAs(t, err, &actual, query)
			if ordinary != nil {
				require.Equal(t, ordinary.Number, actual.Number)
				require.Equal(t, ordinary.Message, actual.Message)
			} else {
				require.EqualValues(t, 1264, actual.Number)
			}
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM archive_cast").Scan(&count))
			if update {
				require.Equal(t, 1, count)
				var x, g string
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT x,g FROM archive_cast").Scan(&x, &g))
				require.Equal(t, "1", x)
				require.Equal(t, "1", g)
			} else {
				require.Zero(t, count)
			}
		})
	}
}

func TestIntegerAssignment15345GeneratedComposedWire(t *testing.T) {
	data, err := os.ReadFile("../sql/plan/testdata/integer_assignment_15345_v429.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 106)
	withCastWarningConn(t, func(setup context.Context, cn ServiceOperator, dbName string, conn *sql.Conn, wire *castWarningWireConn) {
		_, err := conn.ExecContext(setup, "SET sql_mode='STRICT_ALL_TABLES'")
		require.NoError(t, err)
		for _, storage := range []string{"STORED", "VIRTUAL"} {
			for _, tc := range []struct {
				name, source, target, expression, archive, input, value, clamp, seed string
			}{
				{"c5a", "e ENUM('1','300')", "TINYINT UNSIGNED", "CAST(CAST(e AS JSON) AS INT)", "", "'300'", "300", "255", "1"},
				{"c5a-alias", "e ENUM('1','4294967296')", "INT UNSIGNED", "CAST(CAST(e AS JSON) AS UNSIGNED INTEGER)", "", "'4294967296'", "4294967296", "4294967295", "1"},
				{"c5a-explicit", "e ENUM('1','300')", "INT", "CAST(CAST(e AS JSON) AS INT)", "", "'300'", "300", "", "1"},
				{"c5a-explicit-error", "e ENUM('1','2147483648')", "INT", "CAST(CAST(e AS JSON) AS INT)", "", "'2147483648'", "2147483648", "", "1"},
				{"c5b", "`order` BIGINT", "TINYINT UNSIGNED", "`order`", "order", "300", "300", "255", "1"},
				{"c5b-plus", "`order` BIGINT", "TINYINT UNSIGNED", "`order` + 1", "(order + 1)", "300", "300", "255", "2"},
				{"c6a", "x BIGINT", "TINYINT(1)", "CAST(x AS TINYINT(1))", "cast(x as tinyint(1))", "300", "300", "", "1"},
				{"c6a-fresh", "x BIGINT", "TINYINT(1)", "CAST(x AS TINYINT(1))", "", "300", "300", "", "1"},
				{"c6a-nested", "x BIGINT", "TINYINT(4)", "CAST(x AS TINYINT(1))", "", "300", "300", "", "1"},
				{"c6a_assign", "x BIGINT", "TINYINT(1)", "x", "x", "300", "300", "127", "1"},
				{"c6b", "`order total` BIGINT", "TINYINT UNSIGNED", "`order total`", "order total", "300", "300", "255", "1"},
				{"c6b_plus", "`order total` BIGINT", "TINYINT UNSIGNED", "`order total` + 1", "(order total + 1)", "300", "300", "255", "2"},
				{"c6b_cast", "`order total` BIGINT", "BIGINT UNSIGNED", "CAST(`order total` AS UNSIGNED INT)", "cast(order total as int unsigned)", "-1", "-1", "", "1"},
				{"c6b_literal", "`order total` BIGINT", "TINYINT UNSIGNED", "IF('order total' = 'order total', `order total`, 0)", "IF('order total' = 'order total', order total, 0)", "300", "300", "255", "1"},
				{"c6b_punct", "`order-total` BIGINT", "TINYINT UNSIGNED", "`order-total` + 1", "(order-total + 1)", "300", "300", "255", "2"},
				{"c6b_tick", "`order``total` BIGINT", "TINYINT UNSIGNED", "`order``total` + 1", "(order`total + 1)", "300", "300", "255", "2"},
				{"c8_hash", "`# total` BIGINT", "TINYINT UNSIGNED", "`# total`", "# total", "300", "300", "255", "1"},
				{"c8_hash_plus", "`# total` BIGINT", "TINYINT UNSIGNED", "`# total` + 1", "(# total + 1)", "300", "300", "255", "2"},
				{"c8_hash_cast", "`# total` BIGINT", "TINYINT UNSIGNED", "CAST(`# total` AS TINYINT UNSIGNED)", "cast(# total as tinyint unsigned)", "300", "300", "", "1"},
				{"c8_hash_alias", "`# total` BIGINT", "BIGINT UNSIGNED", "CAST(`# total` AS UNSIGNED INTEGER)", "cast(# total as integer unsigned)", "-1", "-1", "", "1"},
				{"c8_dash", "`-- total` BIGINT", "TINYINT UNSIGNED", "`-- total`", "-- total", "300", "300", "255", "1"},
				{"c8_block", "`/* total */` BIGINT", "TINYINT UNSIGNED", "`/* total */`", "/* total */", "300", "300", "255", "1"},
				{"c8_openblock", "`/* total` BIGINT", "TINYINT UNSIGNED", "`/* total`", "/* total", "300", "300", "255", "1"},
				{"c8_slash", "`// total` BIGINT", "TINYINT UNSIGNED", "`// total`", "// total", "300", "300", "255", "1"},
				{"c8_quote", "`'total` BIGINT", "TINYINT UNSIGNED", "`'total`", "'total", "300", "300", "255", "1"},
				{"c8_double_open", "`\"total` BIGINT", "TINYINT UNSIGNED", "`\"total`", "\"total", "300", "300", "255", "1"},
				{"c8_tick_open", "```total` BIGINT", "TINYINT UNSIGNED", "```total`", "`total", "300", "300", "255", "1"},
				{"c8_pair", "`'a` BIGINT", "TINYINT UNSIGNED", "`'a` + `'a`", "('a + 'a)", "300", "300", "255", "2"},
				{"c8_double_pair", "`\"a` BIGINT", "TINYINT UNSIGNED", "`\"a` + `\"a`", "(\"a + \"a)", "300", "300", "255", "2"},
				{"c8_tick_pair", "```a` BIGINT", "TINYINT UNSIGNED", "```a` + ```a`", "(`a + `a)", "300", "300", "255", "2"},
				{"c8_prefix", "`'a' b` BIGINT", "TINYINT UNSIGNED", "`'a' b`", "'a' b", "300", "300", "255", "1"},
				{"c8_double_prefix", "`\"a\" b` BIGINT", "TINYINT UNSIGNED", "`\"a\" b`", "\"a\" b", "300", "300", "255", "1"},
				{"c8_tick_prefix", "```a`` b` BIGINT", "TINYINT UNSIGNED", "```a`` b`", "`a` b", "300", "300", "255", "1"},
				{"c8_hex_prefix", "`0x10 b` BIGINT", "TINYINT UNSIGNED", "`0x10 b`", "0x10 b", "300", "300", "255", "1"},
				{"c8_bit_prefix", "`b'1' b` BIGINT", "TINYINT UNSIGNED", "`b'1' b`", "b'1' b", "300", "300", "255", "1"},
				{"c8_leading", "` order` BIGINT", "TINYINT UNSIGNED", "` order`", " order", "300", "300", "255", "1"},
				{"c8_leading_plain", "` total` BIGINT", "TINYINT UNSIGNED", "` total`", " total", "300", "300", "255", "1"},
				{"c8_castname", "`cast(x as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "`cast(x as tinyint unsigned)`", "cast(x as tinyint unsigned)", "300", "300", "255", "1"},
				{"c8_castname_explicit", "`cast(x as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "CAST(`cast(x as tinyint unsigned)` AS TINYINT UNSIGNED)", "cast(cast(x as tinyint unsigned) as tinyint unsigned)", "300", "300", "", "1"},
				{"c8_executable", "`/*!50000 total */` BIGINT", "TINYINT UNSIGNED", "`/*!50000 total */`", "/*!50000 total */", "300", "300", "255", "1"},
				{"c8_paren", "`# total` BIGINT", "TINYINT UNSIGNED", "((`# total`))", "((# total))", "300", "300", "255", "1"},
				{"c8_unary", "`# total` BIGINT", "TINYINT UNSIGNED", "-`# total`", "(-# total)", "-300", "-300", "255", "1"},
				{"c8_coalesce", "`# total` BIGINT", "TINYINT UNSIGNED", "COALESCE(`# total`,1)", "COALESCE(# total, 1)", "300", "300", "255", "1"},
				{"c8_mixed", "`# total` BIGINT", "TINYINT UNSIGNED", "IF(`# total` > 0, '# total', `# total`)", "IF(# total > 0, '# total', # total)", "-300", "-300", "0", "0"},
				{"c8_literal", "`# total` BIGINT", "TINYINT UNSIGNED", "CAST('# total' AS TINYINT UNSIGNED)", "cast('# total' as tinyint unsigned)", "300", "300", "", ""},
				{"c8_castname_paren", "`cast(x as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "((`cast(x as tinyint unsigned)`))", "((cast(x as tinyint unsigned)))", "300", "300", "255", "1"},
				{"c8_pair_alias", "`'a` BIGINT", "BIGINT UNSIGNED", "CAST(`'a` + `'a` AS UNSIGNED INT)", "cast('a + 'a as int unsigned)", "-1", "-1", "", "2"},
			} {
				t.Run(storage+"/"+tc.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), castWarningTimeout)
					defer cancel()
					exec := func(t *testing.T, sql string) {
						t.Helper()
						_, err := conn.ExecContext(ctx, sql)
						require.NoError(t, err, sql)
					}
					column := tc.source[:strings.LastIndexByte(tc.source, ' ')]
					var ordinary *mysql.MySQLError
					var ordinaryValue string
					if tc.name == "c5a-explicit-error" || tc.name == "c6a" || tc.name == "c6a-fresh" || tc.name == "c6a-nested" || tc.name == "c6b_cast" || strings.HasPrefix(tc.name, "c8_") && tc.clamp == "" {
						exec(t, "CREATE TABLE ordinary_source ("+tc.source+")")
						defer exec(t, "DROP TABLE ordinary_source")
						exec(t, "INSERT INTO ordinary_source VALUES ("+tc.input+")")
						err := conn.QueryRowContext(ctx, "SELECT "+tc.expression+" FROM ordinary_source").Scan(&ordinaryValue)
						if tc.name == "c8_hash_alias" {
							require.NoError(t, err)
							require.Equal(t, "18446744073709551615", ordinaryValue)
						} else {
							require.ErrorAs(t, err, &ordinary)
						}
					}
					ddl := "CREATE TABLE composed (id INT PRIMARY KEY, " + tc.source + ", g " + tc.target + " AS (" + tc.expression + ") " + storage + ")"
					var fixture []byte
					if tc.archive == "" {
						exec(t, ddl)
					} else {
						exec(t, strings.Replace(ddl, "TABLE composed", "TABLE template", 1))
						defer exec(t, "DROP TABLE template")
						key := strings.ToLower(storage) + "_order"
						if tc.name == "c5b-plus" {
							key = strings.ToLower(storage) + "_plus"
						} else if strings.HasPrefix(tc.name, "c6") || strings.HasPrefix(tc.name, "c8_") {
							key = strings.ToLower(storage) + "_" + tc.name
						}
						fixture = fixtures[key]
						require.NotEmpty(t, fixture)
						createStoredLegacyGeneratedTable(t, ctx, cn, dbName, ddl, fixture)
					}
					defer exec(t, "DROP TABLE composed")
					if fixture != nil {
						var raw []byte
						require.NoError(t, conn.QueryRowContext(ctx, "SELECT attr_generated FROM mo_catalog.mo_columns WHERE account_id=0 AND att_database=? AND att_relname='composed' AND attname='g'", dbName).Scan(&raw))
						var gen plan.GeneratedCol
						require.NoError(t, gen.Unmarshal(raw))
						require.Equal(t, fixture, raw)
						require.Equal(t, tc.archive, gen.OriginString)
						require.Equal(t, storage == "STORED", gen.IsStored)
						overload := int32(0)
						if tc.name == "c8_hash_alias" {
							overload = 1
						}
						require.Equal(t, function.EncodeOverloadID(function.CAST, overload), gen.Expr.GetF().GetFunc().GetObj())
					}
					var tableID uint64
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE account_id=0 AND reldatabase=? AND relname='composed'", dbName).Scan(&tableID))
					operations := []string{"INSERT", "INSERT IGNORE", "UPDATE", "UPDATE IGNORE"}
					if tc.name == "c8_literal" {
						operations = operations[:2]
					}
					seedInput := "1"
					switch tc.name {
					case "c8_unary":
						seedInput = "-1"
					case "c8_mixed":
						seedInput = "0"
					}
					for _, operation := range operations {
						t.Run(operation, func(t *testing.T) {
							exec(t, "DELETE FROM composed WHERE id=1")
							update := strings.HasPrefix(operation, "UPDATE")
							query := operation + " INTO composed(id," + column + ") VALUES (1," + tc.input + ")"
							if update {
								exec(t, "INSERT INTO composed(id,"+column+") VALUES (1,'"+seedInput+"')")
								require.Zero(t, wire.LastWarningCount(t))
								query = operation + " composed SET " + column + "=" + tc.input
							}
							_, err := conn.ExecContext(ctx, query)
							wantCount, wantValue, wantG := 1, tc.value, tc.value
							if ordinary == nil && tc.clamp == "" {
								require.NoError(t, err, query)
								require.Zero(t, wire.LastWarningCount(t))
								if tc.name == "c8_hash_alias" {
									wantG = ordinaryValue
								}
							} else if ordinary == nil && strings.HasSuffix(operation, "IGNORE") {
								require.NoError(t, err, query)
								require.EqualValues(t, 1, wire.LastWarningCount(t))
								warnings := readShowWarnings(t, ctx, conn)
								require.Len(t, warnings, 1)
								require.EqualValues(t, 1264, warnings[0].Code)
								require.Contains(t, warnings[0].Message, "'g'")
								wantG = tc.clamp
							} else {
								var actual *mysql.MySQLError
								require.ErrorAs(t, err, &actual, query)
								if ordinary == nil {
									require.EqualValues(t, 1264, actual.Number)

								} else {
									require.Equal(t, ordinary.Number, actual.Number)
									require.Equal(t, ordinary.Message, actual.Message)
								}
								if update {
									wantValue, wantG = seedInput, tc.seed
								} else {
									wantCount = 0
								}
							}
							var currentID uint64
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE account_id=0 AND reldatabase=? AND relname='composed'", dbName).Scan(&currentID))
							require.Equal(t, tableID, currentID)
							if tc.archive != "" {
								var raw []byte
								require.NoError(t, conn.QueryRowContext(ctx, "SELECT attr_generated FROM mo_catalog.mo_columns WHERE account_id=0 AND att_database=? AND att_relname_id=? AND attname='g'", dbName, tableID).Scan(&raw))
								var gen plan.GeneratedCol
								require.NoError(t, gen.Unmarshal(raw))
								require.Equal(t, fixture, raw)
								require.Equal(t, tc.archive, gen.OriginString)
							}
							var count int
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM composed").Scan(&count))
							require.Equal(t, wantCount, count)
							if wantCount == 1 {
								var value, g string
								require.NoError(t, conn.QueryRowContext(ctx, "SELECT "+column+",g FROM composed WHERE id=1").Scan(&value, &g))
								require.Equal(t, wantValue, value)
								require.Equal(t, wantG, g)
							}
						})
					}
				})
			}
		}
	})
}

// Test exact release catalog expressions whose unquoted origin can look like
// executable comments, explicit CAST syntax, or an unrelated arithmetic expression.
func TestIntegerAssignment15345GeneratedCollisionWire(t *testing.T) {
	data, err := os.ReadFile("../sql/plan/testdata/integer_assignment_15345_v429.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	withCastWarningConn(t, func(ctx context.Context, cn ServiceOperator, dbName string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec(t, "SET sql_mode='STRICT_ALL_TABLES'")
		for _, storage := range []string{"STORED", "VIRTUAL"} {
			for _, tc := range []struct {
				name, source, target, expression, archive         string
				columns, input, seed, seedG, clamp, explicitValue string
				assignment                                        bool
			}{
				{"c9_gap", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "1 + `/*!50000 */`", "(1 + /*!50000 */)", "`/*!50000 */`", "300", "1", "2", "255", "", true},
				{"c9_gap_cast", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "CAST(1 + `/*!50000 */` AS TINYINT UNSIGNED)", "cast(1 + /*!50000 */ as tinyint unsigned)", "`/*!50000 */`", "300", "1", "2", "255", "", false},
				{"c9_gap_bare_cast", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "CAST(`/*!50000 */` AS TINYINT UNSIGNED)", "cast(/*!50000 */ as tinyint unsigned)", "`/*!50000 */`", "300", "1", "1", "255", "", false},
				{"c9_gap_bare", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "`/*!50000 */`", "/*!50000 */", "`/*!50000 */`", "300", "1", "1", "255", "", true},
				{"c9_gap_ws", "` /*!50000 */` BIGINT", "TINYINT UNSIGNED", "1 + ` /*!50000 */`", "(1 +  /*!50000 */)", "` /*!50000 */`", "300", "1", "2", "255", "", true},
				{"c9_gap_pair", "`/*!50000` BIGINT, `*/` BIGINT", "TINYINT UNSIGNED", "`/*!50000` + `*/`", "(/*!50000 + */)", "`/*!50000`,`*/`", "150,150", "1,1", "2", "255", "", true},
				{"c9_castgap", "`cast(x` BIGINT, `y as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "`cast(x` + `y as tinyint unsigned)`", "(cast(x + y as tinyint unsigned))", "`cast(x`,`y as tinyint unsigned)`", "150,150", "1,1", "2", "255", "", true},
				{"c9_castgap_real", "`cast(x` BIGINT, `y as tinyint unsigned)` BIGINT, x BIGINT, y BIGINT", "TINYINT UNSIGNED", "`cast(x` + `y as tinyint unsigned)`", "(cast(x + y as tinyint unsigned))", "`cast(x`,`y as tinyint unsigned)`,x,y", "150,150,3,4", "1,1,1,1", "2", "255", "", true},
				{"c9_inv", "`x as tinyint unsigned) + cast(y` BIGINT", "TINYINT UNSIGNED", "CAST(`x as tinyint unsigned) + cast(y` AS TINYINT UNSIGNED)", "cast(x as tinyint unsigned) + cast(y as tinyint unsigned)", "`x as tinyint unsigned) + cast(y`", "300", "1", "1", "255", "", false},
				{"c9_alias_gap", "`cast(x` BIGINT, `y as unsigned integer)` BIGINT", "BIGINT UNSIGNED", "`cast(x` + `y as unsigned integer)`", "(cast(x + y as unsigned integer))", "`cast(x`,`y as unsigned integer)`", "-1,-1", "1,1", "2", "0", "", true},
				{"c9_alias_inv", "`x as int unsigned) + cast(y` BIGINT", "BIGINT UNSIGNED", "CAST(`x as int unsigned) + cast(y` AS UNSIGNED INTEGER)", "cast(x as int unsigned) + cast(y as integer unsigned)", "`x as int unsigned) + cast(y`", "-1", "1", "1", "255", "18446744073709551615", false},
				{"c9_ab", "`a-b` BIGINT, a BIGINT, b BIGINT", "TINYINT UNSIGNED", "`a-b`", "a-b", "`a-b`,a,b", "300,5,4", "1,1,1", "1", "255", "", true},
			} {
				t.Run(storage+"/"+tc.name, func(t *testing.T) {
					var ordinary *mysql.MySQLError
					if !tc.assignment {
						exec(t, "CREATE TABLE ordinary_source ("+tc.source+")")
						defer exec(t, "DROP TABLE ordinary_source")
						exec(t, "INSERT INTO ordinary_source VALUES ("+tc.input+")")
						var value string
						err := conn.QueryRowContext(ctx, "SELECT "+tc.expression+" FROM ordinary_source").Scan(&value)
						if tc.explicitValue == "" {
							require.ErrorAs(t, err, &ordinary)
						} else {
							require.NoError(t, err)
							require.Equal(t, tc.explicitValue, value)
						}
					}
					ddl := "CREATE TABLE composed (id INT PRIMARY KEY, " + tc.source + ", g " + tc.target + " AS (" + tc.expression + ") " + storage + ")"
					exec(t, strings.Replace(ddl, "TABLE composed", "TABLE template", 1))
					defer exec(t, "DROP TABLE template")
					fixture := fixtures[strings.ToLower(storage)+"_"+tc.name]
					require.NotEmpty(t, fixture)
					createStoredLegacyGeneratedTable(t, ctx, cn, dbName, ddl, fixture)
					defer exec(t, "DROP TABLE composed")
					var tableID uint64
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE account_id=0 AND reldatabase=? AND relname='composed'", dbName).Scan(&tableID))
					checkCatalog := func(t *testing.T) {
						t.Helper()
						var currentID uint64
						require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE account_id=0 AND reldatabase=? AND relname='composed'", dbName).Scan(&currentID))
						require.Equal(t, tableID, currentID)
						var raw []byte
						require.NoError(t, conn.QueryRowContext(ctx, "SELECT attr_generated FROM mo_catalog.mo_columns WHERE account_id=0 AND att_database=? AND att_relname_id=? AND attname='g'", dbName, tableID).Scan(&raw))
						require.Equal(t, fixture, raw)
						var gen plan.GeneratedCol
						require.NoError(t, gen.Unmarshal(raw))
						require.Equal(t, tc.archive, gen.OriginString)
						require.Equal(t, storage == "STORED", gen.IsStored)
					}
					checkCatalog(t)
					// Each source column is quoted in the DML and the resulting row is
					// checked in full, including the unrelated x/y control columns.
					columns := strings.Split(tc.columns, ",")
					inputs := strings.Split(tc.input, ",")
					sets := make([]string, len(columns))
					for i, column := range columns {
						sets[i] = column + "=" + inputs[i]
					}
					for _, operation := range []string{"INSERT", "INSERT IGNORE", "UPDATE", "UPDATE IGNORE"} {
						t.Run(operation, func(t *testing.T) {
							exec(t, "DELETE FROM composed WHERE id=1")
							update := strings.HasPrefix(operation, "UPDATE")
							query := operation + " INTO composed(id," + tc.columns + ") VALUES (1," + tc.input + ")"
							if update {
								exec(t, "INSERT INTO composed(id,"+tc.columns+") VALUES (1,"+tc.seed+")")
								require.Zero(t, wire.LastWarningCount(t))
								query = operation + " composed SET " + strings.Join(sets, ",") + " WHERE id=1"
							}
							_, err := conn.ExecContext(ctx, query)
							wantCount, wantValues, wantG := 1, tc.input, tc.clamp
							if tc.assignment && strings.HasSuffix(operation, "IGNORE") {
								require.NoError(t, err, query)
								require.EqualValues(t, 1, wire.LastWarningCount(t))
								warnings := readShowWarnings(t, ctx, conn)
								require.Len(t, warnings, 1)
								require.EqualValues(t, 1264, warnings[0].Code)
								require.Contains(t, warnings[0].Message, "'g'")
							} else if tc.explicitValue != "" {
								require.NoError(t, err, query)
								require.Zero(t, wire.LastWarningCount(t))
								wantG = tc.explicitValue
							} else {
								var actual *mysql.MySQLError
								require.ErrorAs(t, err, &actual, query)
								if tc.assignment {
									require.EqualValues(t, 1264, actual.Number)
								} else {
									require.Equal(t, ordinary.Number, actual.Number)
									require.Equal(t, ordinary.Message, actual.Message)
								}
								if update {
									wantValues, wantG = tc.seed, tc.seedG
								} else {
									wantCount = 0
								}
							}
							checkCatalog(t)
							var count int
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM composed").Scan(&count))
							require.Equal(t, wantCount, count)
							if count == 1 {
								var values, g string
								require.NoError(t, conn.QueryRowContext(ctx, "SELECT CONCAT_WS(',',"+tc.columns+"),g FROM composed WHERE id=1").Scan(&values, &g))
								require.Equal(t, wantValues, values)
								require.Equal(t, wantG, g)
							}
						})
					}
				})
			}
		}
	})
}

// Bypass today's CREATE formatter to install the exact v4.2.9 GeneratedCol
// protobuf in a real catalog row.
func createStoredLegacyGeneratedTable(t *testing.T, ctx context.Context, cn ServiceOperator, database, ddl string, fixture []byte) {
	t.Helper()
	svc := cn.RawService().(cnservice.Service)
	txnCtx := defines.AttachAccountId(ctx, 0)
	txn, err := svc.GetTxnClient().New(txnCtx, svc.GetTxnClient().GetLatestCommitTS())
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback(txnCtx)
		}
	}()
	require.NoError(t, svc.GetEngine().New(txnCtx, txn))
	db, err := svc.GetEngine().Database(txnCtx, database, txn)
	require.NoError(t, err)
	rel, err := db.Relation(txnCtx, "template", nil)
	require.NoError(t, err)
	table := sqlplan.DeepCopyTableDef(rel.CopyTableDef(txnCtx), true)
	table.TblId, table.Name, table.Createsql = 0, "composed", ddl
	col := sqlplan.FindColumn(table.Cols, "g")
	gen := new(plan.GeneratedCol)
	require.NoError(t, gen.Unmarshal(fixture))
	require.Equal(t, col.GeneratedCol.IsStored, gen.IsStored)
	id, overload := function.DecodeOverloadID(gen.Expr.GetF().GetFunc().GetObj())
	require.EqualValues(t, function.CAST, id)
	require.Contains(t, []int32{0, 1}, overload)
	require.Equal(t, col.GeneratedCol.Expr.Typ.Id, gen.Expr.Typ.Id)
	// Preserve the release column display width along with the generated expression.
	col.Typ.Width = gen.Expr.Typ.Width
	col.GeneratedCol = gen
	cols := engine.PlanColsToExeCols(table.Cols)
	defs, _, err := engine.PlanDefsToExeDefs(table)
	require.NoError(t, err)
	require.NoError(t, db.Create(context.WithValue(txnCtx, defines.SqlKey{}, ddl), table.Name, append(cols, defs...)))
	require.NoError(t, txn.Commit(txnCtx))
	committed = true
	_, err = svc.GetTxnClient().WaitLogTailAppliedAt(txnCtx, txn.Txn().CommitTS)
	require.NoError(t, err)
}
