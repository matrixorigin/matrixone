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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineWire(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		// Keep both physical connections pinned. A pool checkout could reuse
		// the creator's default database, user variables and prepared statements.
		a, err := db.Conn(ctx)
		require.NoError(t, err)
		defer a.Close()
		b, err := db.Conn(ctx)
		require.NoError(t, err)
		defer b.Close()

		exec := func(t *testing.T, conn *sql.Conn, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		// All test columns are numeric. Check NULLs, exact row ordering and
		// result set boundaries, including the absence of SELECT INTO output.
		check := func(t *testing.T, conn *sql.Conn, query string, want ...[]string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			var got [][]string
			for {
				cols, err := rows.Columns()
				require.NoError(t, err)
				var set []string
				for rows.Next() {
					values := make([]sql.NullString, len(cols))
					dest := make([]any, len(cols))
					for i := range values {
						dest[i] = &values[i]
					}
					require.NoError(t, rows.Scan(dest...))
					fields := make([]string, len(cols))
					for i, value := range values {
						fields[i] = "NULL"
						if value.Valid {
							fields[i] = value.String
						}
					}
					set = append(set, strings.Join(fields, ","))
				}
				require.NoError(t, rows.Err())
				got = append(got, set)
				if !rows.NextResultSet() {
					break
				}
			}
			require.NoError(t, rows.Err())
			require.Equal(t, want, got, query)
		}
		reject := func(t *testing.T, query string, reason string) {
			t.Helper()
			_, err := a.ExecContext(ctx, query)
			var serverErr *mysql.MySQLError
			require.ErrorAs(t, err, &serverErr, query)
			require.Contains(t, strings.ToLower(serverErr.Message), reason, query)
		}

		exec(t, a, "CREATE DATABASE mysql_routines_wire")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			_, err := db.ExecContext(cleanup, "DROP DATABASE mysql_routines_wire")
			require.NoError(t, err)
		}()
		exec(t, a, "USE mysql_routines_wire")
		exec(t, b, "USE mysql_routines_wire")
		exec(t, a, "CREATE TABLE t_routine(id INT PRIMARY KEY, v INT, grp INT)")
		exec(t, a, "INSERT INTO t_routine VALUES (1,10,3),(2,20,NULL),(3,30,4),(4,40,-1)")

		t.Run("out_parameter", func(t *testing.T) {
			exec(t, a, `CREATE PROCEDURE p_basic(IN p_min INT, OUT p_cnt INT)
				BEGIN
					SELECT COUNT(*) INTO p_cnt FROM t_routine WHERE id >= p_min;
					SELECT id, v FROM t_routine WHERE id >= p_min ORDER BY id;
				END;`)
			// The first reference to @cnt is the OUT argument itself.
			check(t, a, "CALL p_basic(2, @cnt);", []string{"2,20", "3,30", "4,40"})
			check(t, a, "SELECT @cnt AS out_count;", []string{"3"})
			exec(t, a, "CREATE PROCEDURE IF NOT EXISTS p_basic() BEGIN SELECT 0; END")
			check(t, b, "CALL mysql_routines_wire.p_basic(4, @cnt)", []string{"4,40"})
			check(t, b, "SELECT @cnt", []string{"1"})
			check(t, a, "SELECT @cnt", []string{"3"})
			exec(t, a, "CREATE OR REPLACE PROCEDURE p_basic() AS BEGIN SELECT 42; END")
			check(t, b, "CALL p_basic()", []string{"42"})
			exec(t, a, "DROP PROCEDURE mysql_routines_wire.p_basic")
			exec(t, a, "DROP PROCEDURE IF EXISTS p_basic")
			reject(t, "CALL p_basic()", "p_basic")
		})

		t.Run("locals_and_result_sets", func(t *testing.T) {
			exec(t, a, `CREATE PROCEDURE p_shift(p_id INT, INOUT p_total INT)
				READS SQL DATA SQL SECURITY INVOKER LANGUAGE SQL COMMENT 'local counter'
				BEGIN
					DECLARE n INT DEFAULT 0;
					SELECT id INTO n FROM t_routine WHERE id = p_id;
					SELECT n;
					WHILE n > 0 DO
						IF n > 1 THEN SET p_total = p_total + n; END IF;
						SET n = n - 1;
					END WHILE;
					SELECT p_total, n;
				END`)
			exec(t, a, "CREATE PROCEDURE p_alias(OUT first_out INT, OUT last_out INT) BEGIN SET first_out = 1; SET last_out = 2; END")
			exec(t, a, "CALL p_alias(@same, @same)")
			check(t, a, "SELECT @same", []string{"2"})
			exec(t, a, "SET @running = 10")
			check(t, a, "CALL p_shift(3, @running)", []string{"3"}, []string{"15,0"})
			check(t, a, "SELECT @running", []string{"15"})
			check(t, a, "CALL p_shift(99, @running)", []string{"0"}, []string{"15,0"})
		})

		t.Run("scalar_function", func(t *testing.T) {
			exec(t, a, `CREATE FUNCTION f_add(x INT, y INT)
				RETURNS INT
				DETERMINISTIC
				NO SQL
				BEGIN
					RETURN x + y;
				END;`)
			check(t, a, "SELECT f_add(2, 3) AS f_add_result;", []string{"5"})
			exec(t, a, "CREATE FUNCTION IF NOT EXISTS f_add(x INT, y INT) RETURNS INT RETURN 0")
			check(t, b, "SELECT f_add(id, grp) FROM t_routine ORDER BY id", []string{"4", "NULL", "7", "3"})
			check(t, b, "SELECT id FROM t_routine WHERE f_add(id, 1) > 2 ORDER BY id", []string{"2", "3", "4"})
			check(t, a, "SELECT f_add(NULL, 3), f_add('7', 2)", []string{"NULL,9"})

			exec(t, b, "PREPARE sum_pair FROM 'SELECT f_add(?, ?)'")
			exec(t, b, "SET @x = 2, @y = 8")
			check(t, b, "EXECUTE sum_pair USING @x, @y", []string{"10"})
			exec(t, b, "SET @x = -3")
			check(t, b, "EXECUTE sum_pair USING @x, @y", []string{"5"})
			check(t, b, "SELECT f_add(4, 3)", []string{"7"})
			exec(t, a, "CREATE OR REPLACE FUNCTION f_add(x INT, y INT) RETURNS INT RETURN x - y")
			check(t, b, "EXECUTE sum_pair USING @x, @y", []string{"-11"})
			check(t, b, "SELECT f_add(4, 3)", []string{"1"})
			exec(t, b, "DEALLOCATE PREPARE sum_pair")
			exec(t, a, "DROP FUNCTION mysql_routines_wire.f_add")
			exec(t, a, "DROP FUNCTION IF EXISTS f_add")
			reject(t, "SELECT f_add(1, 2)", "f_add")
		})

		t.Run("branch_and_direct_return", func(t *testing.T) {
			exec(t, a, `CREATE FUNCTION f_branch(x INT) RETURNS INT LANGUAGE SQL
				BEGIN
					DECLARE y INT DEFAULT 1;
					SET y = y + x;
					IF y > 3 THEN RETURN y * 10; END IF;
					RETURN y;
				END`)
			exec(t, a, "CREATE FUNCTION f_inc(x INT) RETURNS INT RETURN x + 1")
			check(t, b, "SELECT f_branch(id), f_inc(grp) FROM t_routine ORDER BY id",
				[]string{"2,4", "3,NULL", "40,5", "50,0"})
		})

		t.Run("scalar_select_into", func(t *testing.T) {
			exec(t, a, `CREATE FUNCTION f_count(p_min INT) RETURNS INT READS SQL DATA
				BEGIN
					DECLARE n INT;
					SELECT COUNT(*) INTO n FROM t_routine WHERE id >= p_min;
					RETURN n;
				END`)
			check(t, b, "SELECT f_count(2), f_count(5)", []string{"3,0"})
			exec(t, a, "CREATE PROCEDURE p_scope() BEGIN DECLARE id INT DEFAULT 0; SELECT f_count(2); END")
			check(t, a, "CALL p_scope()", []string{"3"})
			exec(t, a, "CREATE FUNCTION f_missing() RETURNS INT BEGIN DECLARE n INT; SELECT id INTO n; RETURN n; END")
			reject(t, "SELECT f_missing() FROM t_routine", "id")
			exec(t, a, "DROP FUNCTION IF EXISTS f_count")
		})

		t.Run("recursion_guard", func(t *testing.T) {
			_, err := a.ExecContext(ctx, "CREATE FUNCTION f_self_ref(x INT) RETURNS INT RETURN f_self_ref(x)")
			if err == nil {
				_, err = a.ExecContext(ctx, "SELECT f_self_ref(1)")
			}
			var serverErr *mysql.MySQLError
			require.ErrorAs(t, err, &serverErr)
			require.Regexp(t, "(?i)recurs|cycle", serverErr.Message)
			check(t, a, "SELECT 1", []string{"1"})
		})

		t.Run("rollback", func(t *testing.T) {
			exec(t, a, `CREATE PROCEDURE p_write(IN p_id INT, OUT p_value INT) MODIFIES SQL DATA
				BEGIN
					INSERT INTO t_routine VALUES (p_id, 0, 0);
					SET p_value = -1;
					SELECT id INTO p_value FROM t_routine WHERE id >= 5;
				END`)
			exec(t, a, "CALL p_write(5, @out_id)")
			check(t, a, "SELECT @out_id", []string{"5"})
			check(t, b, "SELECT id FROM t_routine WHERE id >= 5", []string{"5"})
			// The second insert makes SELECT INTO fail on multiple rows. Neither
			// the inserted row nor the preceding OUT assignment may escape.
			reject(t, "CALL p_write(6, @out_id)", "more than one row")
			check(t, a, "SELECT @out_id", []string{"5"})
			check(t, b, "SELECT id FROM t_routine WHERE id >= 5", []string{"5"})
		})
	})
}
