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
	"math"
	"net"
	"strings"
	"testing"
	"time"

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
