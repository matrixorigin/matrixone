// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func queryAllRowsWithCols(t *testing.T, ctx context.Context, conn *sql.Conn, query string) ([]string, [][]string) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()

	cols, err := rows.Columns()
	require.NoError(t, err, query)
	var out [][]string
	for rows.Next() {
		raw := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range raw {
			dest[i] = &raw[i]
		}
		require.NoError(t, rows.Scan(dest...), query)
		rec := make([]string, len(cols))
		for i, v := range raw {
			if v.Valid {
				rec[i] = v.String
			} else {
				rec[i] = "NULL"
			}
		}
		out = append(out, rec)
	}
	require.NoError(t, rows.Err(), query)
	return cols, out
}

func queryAllRowsStrings(t *testing.T, ctx context.Context, conn *sql.Conn, query string) [][]string {
	t.Helper()
	_, rows := queryAllRowsWithCols(t, ctx, conn, query)
	return rows
}

type bvtExpectedBlock struct {
	isError bool
	cols    []string
	rows    [][]string
}

func parseBVTResultExpectations(content string) []bvtExpectedBlock {
	lines := strings.Split(content, "\n")
	var blocks []bvtExpectedBlock
	for i := 0; i < len(lines); {
		line := strings.TrimSpace(strings.TrimSuffix(lines[i], "\r"))
		if line == "" {
			i++
			continue
		}
		var stmt strings.Builder
		for i < len(lines) {
			part := strings.TrimSpace(strings.TrimSuffix(lines[i], "\r"))
			i++
			if part == "" {
				continue
			}
			if stmt.Len() > 0 {
				stmt.WriteByte(' ')
			}
			stmt.WriteString(part)
			if strings.HasSuffix(part, ";") {
				break
			}
		}
		block := bvtExpectedBlock{}
		if i < len(lines) {
			next := strings.TrimSpace(strings.TrimSuffix(lines[i], "\r"))
			if strings.HasPrefix(next, "SQL syntax error:") {
				block.isError = true
				i++
			} else if strings.HasPrefix(next, "➤ ") {
				headerLine := strings.TrimPrefix(next, "➤ ")
				headerLine = strings.TrimSpace(strings.TrimSuffix(headerLine, "𝄀"))
				for _, colSpec := range strings.Split(headerLine, "  ¦  ") {
					colSpec = strings.TrimSpace(colSpec)
					if idx := strings.LastIndex(colSpec, "["); idx >= 0 {
						colSpec = colSpec[:idx]
					}
					block.cols = append(block.cols, colSpec)
				}
				hasMoreRows := strings.HasSuffix(next, "𝄀")
				i++
				for hasMoreRows && i < len(lines) {
					rowLine := strings.TrimSpace(strings.TrimSuffix(lines[i], "\r"))
					hasMoreRows = strings.HasSuffix(rowLine, "𝄀")
					rowLine = strings.TrimSpace(strings.TrimSuffix(rowLine, "𝄀"))
					cells := strings.Split(rowLine, "  ¦  ")
					for j, cell := range cells {
						cell = strings.TrimSpace(cell)
						if cell == "null" {
							cell = "NULL"
						}
						cells[j] = cell
					}
					block.rows = append(block.rows, cells)
					i++
				}
			}
		}
		blocks = append(blocks, block)
	}
	return blocks
}

func parseBVTSQLStatements(content string) []string {
	var stmts []string
	var cur strings.Builder
	for _, rawLine := range strings.Split(content, "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(rawLine, "\r"))
		if line == "" || strings.HasPrefix(line, "--") || strings.HasPrefix(line, "#") {
			continue
		}
		if cur.Len() > 0 {
			cur.WriteByte(' ')
		}
		cur.WriteString(line)
		if strings.HasSuffix(line, ";") {
			stmt := strings.TrimSpace(strings.TrimSuffix(cur.String(), ";"))
			if stmt != "" {
				stmts = append(stmts, stmt)
			}
			cur.Reset()
		}
	}
	if rem := strings.TrimSpace(cur.String()); rem != "" {
		stmts = append(stmts, rem)
	}
	return stmts
}

func TestOnlyFullGroupByFunctionalDependenciesMySQLWire(t *testing.T) {
	requireMySQLErrCode := func(t *testing.T, err error, wantCode uint16, sqlText string) {
		t.Helper()
		require.Error(t, err, "expected MySQL error %d for: %s", wantCode, sqlText)
		var mysqlErr *mysql.MySQLError
		require.True(t, errors.As(err, &mysqlErr), "expected *mysql.MySQLError for %q, got %T: %v", sqlText, err, err)
		require.Equal(t, wantCode, mysqlErr.Number, "unexpected MySQL error number for %q: %v", sqlText, err)
	}

	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const dbName = "only_full_group_by_wire_test"
		execOK := func(t *testing.T, q string) {
			t.Helper()
			_, execErr := conn.ExecContext(ctx, q)
			require.NoError(t, execErr, q)
		}
		queryErr := func(q string) error {
			rows, err := conn.QueryContext(ctx, q)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
			}
			return rows.Err()
		}

		execOK(t, "DROP DATABASE IF EXISTS "+dbName)
		execOK(t, "CREATE DATABASE "+dbName)
		defer func() {
			_, _ = conn.ExecContext(ctx, "SET SESSION sql_mode = DEFAULT")
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName)
		}()
		execOK(t, "USE "+dbName)
		execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")

		t.Run("p11_group_01_repro_and_error_codes", func(t *testing.T) {
			execOK(t, "CREATE TABLE t_p11(tenant INT, v INT)")
			execOK(t, "INSERT INTO t_p11 VALUES (7, 10), (7, 20), (8, 99)")

			// Exact P11-GROUP-01 repro: WHERE single-value column with implicit aggregate.
			require.Equal(t, [][]string{{"7", "30"}}, queryAllRowsStrings(t, ctx, conn,
				"SELECT tenant, SUM(v) FROM t_p11 WHERE tenant = 7"))
			// Empty match returns (NULL, NULL) for implicit aggregate.
			require.Equal(t, [][]string{{"NULL", "NULL"}}, queryAllRowsStrings(t, ctx, conn,
				"SELECT tenant, SUM(v) FROM t_p11 WHERE tenant = 999"))
			// Unfiltered implicit aggregate -> MySQL 1140.
			requireMySQLErrCode(t, queryErr("SELECT tenant, SUM(v) FROM t_p11"), 1140, "unfiltered implicit agg")
			// Explicit GROUP BY with ungrouped column -> MySQL 1055.
			requireMySQLErrCode(t, queryErr("SELECT tenant, v, SUM(v) FROM t_p11 GROUP BY tenant"), 1055, "explicit ungrouped")
			// HAVING with ungrouped column -> 1055 with GROUP BY, 1140 without GROUP BY.
			requireMySQLErrCode(t, queryErr("SELECT tenant, SUM(v) FROM t_p11 GROUP BY tenant HAVING v > 0"), 1055, "having explicit")
			requireMySQLErrCode(t, queryErr("SELECT SUM(v) FROM t_p11 HAVING tenant = 7"), 1140, "having implicit")
			// ORDER BY with ungrouped column -> 1055.
			requireMySQLErrCode(t, queryErr("SELECT tenant, SUM(v) FROM t_p11 GROUP BY tenant ORDER BY v"), 1055, "order by explicit")
		})

		t.Run("pk_unique_nullable_window_rollup_cube_and_rejections", func(t *testing.T) {
			execOK(t, "CREATE TABLE t_pk(id INT PRIMARY KEY, name VARCHAR(20), amount INT)")
			execOK(t, "INSERT INTO t_pk VALUES (1,'a',10),(2,'b',20),(3,'c',30)")
			require.Equal(t, [][]string{{"1", "a", "10"}, {"2", "b", "20"}, {"3", "c", "30"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT id, name, SUM(amount) FROM t_pk GROUP BY id ORDER BY id"))
			require.Equal(t, [][]string{{"2", "b", "20"}, {"3", "c", "30"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT id, name, SUM(amount) FROM t_pk GROUP BY id HAVING name <> 'a' ORDER BY name"))
			require.Equal(t, [][]string{{"1", "a", "10"}, {"2", "b", "20"}, {"3", "c", "30"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT id, FIRST_VALUE(name) OVER (PARTITION BY name ORDER BY name), SUM(amount) FROM t_pk GROUP BY id ORDER BY id"))
			requireMySQLErrCode(t, queryErr("SELECT id, name, SUM(amount) FROM t_pk GROUP BY id WITH ROLLUP"), 1055, "pk rollup")
			requireMySQLErrCode(t, queryErr("SELECT id, name, SUM(amount) FROM t_pk GROUP BY CUBE(id)"), 1055, "pk cube")

			execOK(t, "CREATE TABLE t_cpk(a INT, b INT, payload VARCHAR(20), amount INT, PRIMARY KEY(a, b))")
			execOK(t, "INSERT INTO t_cpk VALUES (1,1,'x',5),(1,2,'y',6),(2,1,'z',7)")
			require.Equal(t, [][]string{{"1", "1", "x", "5"}, {"1", "2", "y", "6"}, {"2", "1", "z", "7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a, b, payload, SUM(amount) FROM t_cpk GROUP BY b, a ORDER BY a, b"))
			requireMySQLErrCode(t, queryErr("SELECT a, payload, SUM(amount) FROM t_cpk GROUP BY a"), 1055, "partial composite pk")

			execOK(t, "CREATE TABLE t_uk(k INT NOT NULL, payload VARCHAR(20), amount INT, UNIQUE KEY uk_k(k))")
			execOK(t, "INSERT INTO t_uk VALUES (1,'alpha',10),(2,'beta',20)")
			require.Equal(t, [][]string{{"1", "alpha", "10"}, {"2", "beta", "20"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT k, payload, SUM(amount) FROM t_uk GROUP BY k ORDER BY k"))

			execOK(t, "CREATE TABLE t_uk_null(a INT NOT NULL, b INT, c INT, payload VARCHAR(20), UNIQUE KEY uk_abc(a, b, c))")
			execOK(t, "INSERT INTO t_uk_null VALUES (1,NULL,1,'n1'),(1,NULL,1,'n2'),(1,1,1,'ok'),(1,2,2,'ok2')")
			requireMySQLErrCode(t, queryErr("SELECT a, b, c, payload, COUNT(*) FROM t_uk_null GROUP BY a, b, c"), 1055, "nullable unique unfiltered")
			requireMySQLErrCode(t, queryErr("SELECT a, b, c, payload, COUNT(*) FROM t_uk_null WHERE b IS NOT NULL GROUP BY a, b, c"), 1055, "nullable unique partial")
			requireMySQLErrCode(t, queryErr("SELECT a, b, c, payload, COUNT(*) FROM t_uk_null WHERE b IS NOT NULL OR a = 1 GROUP BY a, b, c"), 1055, "nullable unique OR")
			require.Equal(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a, b, c, payload, COUNT(*) FROM t_uk_null WHERE b IS NOT NULL AND c IS NOT NULL GROUP BY a, b, c, payload ORDER BY a, b, c"),
				queryAllRowsStrings(t, ctx, conn, "SELECT a, b, c, payload, COUNT(*) FROM t_uk_null WHERE b IS NOT NULL AND c IS NOT NULL GROUP BY a, b, c ORDER BY a, b, c"))

			// Prefix, generated, float, char, enum, and collated unicode_ci unique keys must be rejected.
			execOK(t, "CREATE TABLE t_prefix_uk(k VARCHAR(20) NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_p(k(2)))")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_prefix_uk GROUP BY k"), 1055, "prefix unique key")
			execOK(t, "CREATE TABLE t_gen_uk(a INT NOT NULL, k INT GENERATED ALWAYS AS (a + 1) STORED NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_g(k))")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_gen_uk GROUP BY k"), 1055, "generated unique key")
			execOK(t, "CREATE TABLE t_float_uk(k DOUBLE NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_f(k))")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_float_uk GROUP BY k"), 1055, "float unique key")
			execOK(t, "CREATE TABLE t_char_uk(k CHAR(8) NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_c(k))")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_char_uk GROUP BY k"), 1055, "char unique key")
			execOK(t, "CREATE TABLE t_enum_uk(k ENUM('a','b') NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_e(k))")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_enum_uk GROUP BY k"), 1055, "enum unique key")
			execOK(t, "CREATE TABLE t_ci_uk(k VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_ci(k))")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_ci_uk GROUP BY k"), 1055, "collated unicode_ci unique key")
			// PAD SPACE makes these duplicate keys. A bytewise key still
			// distinguishes them and permits functional dependency inference.
			execOK(t, "CREATE TABLE t_bin_uk(k VARCHAR(16) COLLATE utf8mb4_bin NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_bin(k))")
			execOK(t, "INSERT INTO t_bin_uk VALUES ('a','p1')")
			requireMySQLErrCode(t, queryErr("INSERT INTO t_bin_uk VALUES ('a ','p2')"), 1062, "PAD SPACE unique key")
			requireMySQLErrCode(t, queryErr("SELECT k, payload, COUNT(*) FROM t_bin_uk GROUP BY k"), 1055, "collated binary unique key")
			execOK(t, "CREATE TABLE t_bytes_uk(k VARBINARY(16) NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_bytes(k))")
			execOK(t, "INSERT INTO t_bytes_uk VALUES ('a','p1'),('a ','p2')")
			require.Equal(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT k, payload, COUNT(*) FROM t_bytes_uk GROUP BY k, payload ORDER BY LENGTH(k)"),
				queryAllRowsStrings(t, ctx, conn, "SELECT k, payload, COUNT(*) FROM t_bytes_uk GROUP BY k ORDER BY LENGTH(k)"))
		})

		t.Run("derived_cte_view_and_join_closure", func(t *testing.T) {
			execOK(t, "CREATE TABLE p(id INT PRIMARY KEY, name VARCHAR(20))")
			execOK(t, "CREATE TABLE c(id INT PRIMARY KEY, pid INT, flag INT, qty INT)")
			execOK(t, "INSERT INTO p VALUES (1,'one'),(2,'two')")
			execOK(t, "INSERT INTO c VALUES (10,1,1,5),(11,1,0,7),(12,2,1,11),(13,3,1,13),(14,NULL,1,17)")

			require.Equal(t, [][]string{{"1", "one", "1"}, {"2", "two", "1"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT id, name, COUNT(*) FROM (SELECT id, name FROM p) d GROUP BY id ORDER BY id"))
			require.Equal(t, [][]string{{"1", "one", "1"}, {"2", "two", "1"}},
				queryAllRowsStrings(t, ctx, conn, "WITH d AS (SELECT id, name FROM p) SELECT id, name, COUNT(*) FROM d GROUP BY id ORDER BY id"))
			execOK(t, "CREATE VIEW v_p AS SELECT id, name FROM p")
			require.Equal(t, [][]string{{"1", "one", "1"}, {"2", "two", "1"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT id, name, COUNT(*) FROM v_p GROUP BY id ORDER BY id"))

			// Repeated CTE isolation vs equality join.
			requireMySQLErrCode(t, queryErr("WITH d AS (SELECT id, name FROM p) SELECT a.id, b.name, COUNT(*) FROM d a CROSS JOIN d b GROUP BY a.id"), 1055, "repeated cte cross join")
			require.Equal(t, [][]string{{"1", "one", "1"}, {"2", "two", "1"}},
				queryAllRowsStrings(t, ctx, conn, "WITH d AS (SELECT id, name FROM p) SELECT a.id, b.name, COUNT(*) FROM d a JOIN d b ON a.id = b.id GROUP BY a.id ORDER BY a.id"))

			// INNER ON, comma WHERE, USING.
			wantInner := [][]string{{"1", "one", "12"}, {"2", "two", "11"}}
			require.Equal(t, wantInner, queryAllRowsStrings(t, ctx, conn,
				"SELECT c.pid, p.name, SUM(c.qty) FROM c JOIN p ON c.pid = p.id GROUP BY c.pid ORDER BY c.pid"))
			require.Equal(t, wantInner, queryAllRowsStrings(t, ctx, conn,
				"SELECT c.pid, p.name, SUM(c.qty) FROM c, p WHERE c.pid = p.id GROUP BY c.pid ORDER BY c.pid"))
			require.Equal(t, wantInner, queryAllRowsStrings(t, ctx, conn,
				"SELECT pid, p.name, SUM(c.qty) FROM c JOIN (SELECT id AS pid, name FROM p) p USING(pid) GROUP BY pid ORDER BY pid"))

			// LEFT JOIN with unmatched NULL rows must match explicitly grouped control exactly (both ON operand orders).
			leftControl := queryAllRowsStrings(t, ctx, conn,
				"SELECT c.pid, p.name, SUM(c.qty) FROM c LEFT JOIN p ON c.pid = p.id GROUP BY c.pid, p.name ORDER BY c.pid IS NULL, c.pid")
			require.Equal(t, leftControl, queryAllRowsStrings(t, ctx, conn,
				"SELECT c.pid, p.name, SUM(c.qty) FROM c LEFT JOIN p ON c.pid = p.id GROUP BY c.pid ORDER BY c.pid IS NULL, c.pid"))
			require.Equal(t, leftControl, queryAllRowsStrings(t, ctx, conn,
				"SELECT c.pid, p.name, SUM(c.qty) FROM c LEFT JOIN p ON p.id = c.pid GROUP BY c.pid ORDER BY c.pid IS NULL, c.pid"))

			// LEFT / RIGHT JOIN residual ON predicates: varying rejected, determined accepted, volatile rejected.
			requireMySQLErrCode(t, queryErr("SELECT c.pid, p.name, SUM(c.qty) FROM c LEFT JOIN p ON c.pid = p.id AND c.flag = 1 GROUP BY c.pid"), 1055, "left varying residual")
			requireMySQLErrCode(t, queryErr("SELECT c.id, p.name, SUM(c.qty) FROM c LEFT JOIN p ON c.pid = p.id AND RAND() > 0 GROUP BY c.id"), 1055, "left volatile residual")
			requireMySQLErrCode(t, queryErr("SELECT p.id, c.id, COUNT(*) FROM c LEFT JOIN p ON c.pid = p.id GROUP BY p.id"), 1055, "left reverse direction")
			requireMySQLErrCode(t, queryErr("SELECT c.id, p.name, COUNT(*) FROM c FULL OUTER JOIN p ON c.pid = p.id GROUP BY c.id"), 1055, "full outer join")

			residualControl := queryAllRowsStrings(t, ctx, conn,
				"SELECT c.id, p.name, SUM(c.qty) FROM c LEFT JOIN p ON c.pid = p.id AND c.flag = 1 GROUP BY c.id, p.name ORDER BY c.id")
			require.Equal(t, residualControl, queryAllRowsStrings(t, ctx, conn,
				"SELECT c.id, p.name, SUM(c.qty) FROM c LEFT JOIN p ON c.pid = p.id AND c.flag = 1 GROUP BY c.id ORDER BY c.id"))
			require.Equal(t, residualControl, queryAllRowsStrings(t, ctx, conn,
				"SELECT c.id, p.name, SUM(c.qty) FROM p RIGHT JOIN c ON c.pid = p.id AND c.flag = 1 GROUP BY c.id ORDER BY c.id"))
		})

		t.Run("sql_and_binary_prepared_invalidation_across_mode_and_ddl", func(t *testing.T) {
			execOK(t, "CREATE TABLE t_prep(k INT NOT NULL, payload VARCHAR(20), amount INT, UNIQUE KEY uk_p(k))")
			execOK(t, "INSERT INTO t_prep VALUES (1,'alpha',10),(2,'beta',20)")

			// 1. SQL PREPARE/EXECUTE across sql_mode toggles (ONLY_FULL_GROUP_BY / MATRIXONE_NATIVE / loose).
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "PREPARE s_mode FROM 'SELECT k, payload, SUM(amount) FROM t_prep GROUP BY k ORDER BY k'")
			require.Equal(t, [][]string{{"1", "alpha", "10"}, {"2", "beta", "20"}},
				queryAllRowsStrings(t, ctx, conn, "EXECUTE s_mode"))
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE'")
			requireMySQLErrCode(t, queryErr("EXECUTE s_mode"), 1055, "sql prepare native strict")
			execOK(t, "SET SESSION sql_mode = ''")
			require.Equal(t, [][]string{{"1", "alpha", "10"}, {"2", "beta", "20"}},
				queryAllRowsStrings(t, ctx, conn, "EXECUTE s_mode"))
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			require.Equal(t, [][]string{{"1", "alpha", "10"}, {"2", "beta", "20"}},
				queryAllRowsStrings(t, ctx, conn, "EXECUTE s_mode"))
			execOK(t, "DEALLOCATE PREPARE s_mode")

			// 2. Binary COM_STMT_PREPARE / COM_STMT_EXECUTE across sql_mode, DROP/ADD UNIQUE, MODIFY NULL, and REPLACE VIEW.
			stmt, err := conn.PrepareContext(ctx, "SELECT payload, SUM(amount) FROM t_prep WHERE k = ? GROUP BY k")
			require.NoError(t, err)
			defer stmt.Close()

			var payload string
			var total int
			require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&payload, &total))
			require.Equal(t, "alpha", payload)
			require.Equal(t, 10, total)

			// Toggle MATRIXONE_NATIVE -> must reject with 1055.
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE'")
			requireMySQLErrCode(t, stmt.QueryRowContext(ctx, 1).Scan(&payload, &total), 1055, "binary prepare native strict")
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			require.NoError(t, stmt.QueryRowContext(ctx, 2).Scan(&payload, &total))
			require.Equal(t, "beta", payload)
			require.Equal(t, 20, total)

			// DROP UNIQUE INDEX -> must invalidate and reject with 1055.
			execOK(t, "ALTER TABLE t_prep DROP INDEX uk_p")
			execOK(t, "INSERT INTO t_prep VALUES (1,'other',30)")
			requireMySQLErrCode(t, stmt.QueryRowContext(ctx, 1).Scan(&payload, &total), 1055, "binary prepare after drop unique")

			// ADD UNIQUE INDEX back -> succeeds again.
			execOK(t, "DELETE FROM t_prep WHERE payload = 'other'")
			execOK(t, "ALTER TABLE t_prep ADD UNIQUE KEY uk_p(k)")
			require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&payload, &total))
			require.Equal(t, "alpha", payload)
			require.Equal(t, 10, total)

			// ALTER TABLE MODIFY k INT NULL -> unique key becomes nullable, unfiltered query must reject with 1055.
			stmtNoFilter, err := conn.PrepareContext(ctx, "SELECT payload, SUM(amount) FROM t_prep GROUP BY k ORDER BY k")
			require.NoError(t, err)
			defer stmtNoFilter.Close()
			execStmtErr := func(s *sql.Stmt) error {
				rows, err := s.QueryContext(ctx)
				if err != nil {
					return err
				}
				defer rows.Close()
				for rows.Next() {
				}
				return rows.Err()
			}
			execOK(t, "ALTER TABLE t_prep MODIFY COLUMN k INT NULL")
			requireMySQLErrCode(t, execStmtErr(stmtNoFilter), 1055, "binary prepare after alter column nullable")
			execOK(t, "ALTER TABLE t_prep MODIFY COLUMN k INT NOT NULL")
			require.NoError(t, execStmtErr(stmtNoFilter))

			// CREATE OR REPLACE VIEW -> must invalidate prepared view FD proof.
			execOK(t, "CREATE VIEW v_prep AS SELECT k AS id, payload AS name FROM t_prep")
			viewStmt, err := conn.PrepareContext(ctx, "SELECT name, COUNT(*) FROM v_prep WHERE id = ? GROUP BY id")
			require.NoError(t, err)
			defer viewStmt.Close()
			require.NoError(t, viewStmt.QueryRowContext(ctx, 1).Scan(&payload, &total))
			require.Equal(t, "alpha", payload)
			require.Equal(t, 1, total)

			execOK(t, "CREATE OR REPLACE VIEW v_prep AS SELECT amount % 2 AS id, payload AS name FROM t_prep")
			requireMySQLErrCode(t, viewStmt.QueryRowContext(ctx, 0).Scan(&payload, &total), 1055, "binary prepare after replace view")
			execOK(t, "CREATE OR REPLACE VIEW v_prep AS SELECT k AS id, payload AS name FROM t_prep")
			require.NoError(t, viewStmt.QueryRowContext(ctx, 2).Scan(&payload, &total))
			require.Equal(t, "beta", payload)
			require.Equal(t, 1, total)
		})

		t.Run("h1_mixed_datetime_timestamp_dst_single_value_rejection", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "SET SESSION time_zone = 'America/New_York'")
			defer execOK(t, "SET SESSION time_zone = 'SYSTEM'")

			execOK(t, "CREATE TABLE fd_dst(d DATETIME(6), v INT)")
			execOK(t, "INSERT INTO fd_dst VALUES ('2026-03-08 01:30:00', 10), ('2026-03-08 02:30:00', 20), ('2026-03-08 03:30:00', 30)")

			// Control: mixed DATETIME vs TIMESTAMP in spring-forward DST gap matches TWO distinct DATETIME values.
			control := queryAllRowsStrings(t, ctx, conn,
				"SELECT d, v FROM fd_dst WHERE d = CAST(CAST('2026-03-08 02:30:00' AS DATETIME(6)) AS TIMESTAMP(6)) ORDER BY d")
			require.Len(t, control, 2, "expected two distinct DATETIME rows in DST gap")
			require.NotEqual(t, control[0][0], control[1][0])

			// Both operand orders must reject with 1140 (implicit aggregation) and 1055 (explicit GROUP BY).
			requireMySQLErrCode(t, queryErr("SELECT d, SUM(v) FROM fd_dst WHERE d = CAST(CAST('2026-03-08 02:30:00' AS DATETIME(6)) AS TIMESTAMP(6))"), 1140, "h1 mixed datetime=timestamp implicit agg")
			requireMySQLErrCode(t, queryErr("SELECT d, SUM(v) FROM fd_dst WHERE CAST(CAST('2026-03-08 02:30:00' AS DATETIME(6)) AS TIMESTAMP(6)) = d"), 1140, "h1 mixed timestamp=datetime implicit agg")
			requireMySQLErrCode(t, queryErr("SELECT d, v, SUM(v) FROM fd_dst WHERE d = CAST(CAST('2026-03-08 02:30:00' AS DATETIME(6)) AS TIMESTAMP(6)) GROUP BY v"), 1055, "h1 mixed datetime=timestamp explicit group by")

			// PK-payload propagation negative: DATETIME PK must NOT be seeded by mixed DATETIME/TIMESTAMP WHERE equality.
			execOK(t, "CREATE TABLE fd_dst_pk(d DATETIME(6) PRIMARY KEY, v INT, qty INT)")
			execOK(t, "INSERT INTO fd_dst_pk VALUES ('2026-03-08 01:30:00', 10, 1), ('2026-03-08 02:30:00', 20, 2), ('2026-03-08 03:30:00', 30, 3)")
			requireMySQLErrCode(t, queryErr("SELECT v, SUM(qty) FROM fd_dst_pk WHERE d = CAST(CAST('2026-03-08 02:30:00' AS DATETIME(6)) AS TIMESTAMP(6))"), 1140, "h1 pk payload propagation lhs")
			requireMySQLErrCode(t, queryErr("SELECT v, SUM(qty) FROM fd_dst_pk WHERE CAST(CAST('2026-03-08 02:30:00' AS DATETIME(6)) AS TIMESTAMP(6)) = d"), 1140, "h1 pk payload propagation rhs")

			// Positive same-domain DATETIME controls (both explicit DATETIME cast and string literal).
			require.Equal(t, [][]string{{"2026-03-08 02:30:00.000000", "20"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT d, SUM(v) FROM fd_dst WHERE d = CAST('2026-03-08 02:30:00' AS DATETIME(6))"))
			require.Equal(t, [][]string{{"2026-03-08 02:30:00.000000", "20"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT d, SUM(v) FROM fd_dst WHERE d = '2026-03-08 02:30:00'"))
			require.Equal(t, [][]string{{"20", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT v, SUM(qty) FROM fd_dst_pk WHERE d = CAST('2026-03-08 02:30:00' AS DATETIME(6))"))
		})

		t.Run("h2_collated_outer_join_residual_raw_value_proof", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "CREATE TABLE fd_l(pid INT, flag VARCHAR(8) COLLATE utf8mb4_general_ci)")
			execOK(t, "CREATE TABLE fd_l_pk(id INT PRIMARY KEY, pid INT, flag VARCHAR(8) COLLATE utf8mb4_general_ci)")
			execOK(t, "CREATE TABLE fd_r(id INT PRIMARY KEY, payload INT)")
			execOK(t, "INSERT INTO fd_l VALUES (1, 'a'), (1, 'a ')")
			execOK(t, "INSERT INTO fd_l_pk VALUES (10, 1, 'a'), (11, 1, 'a ')")
			execOK(t, "INSERT INTO fd_r VALUES (1, 9)")

			// Explicit grouping control separates matched (9) and null-extended (NULL) rows.
			control := queryAllRowsStrings(t, ctx, conn,
				"SELECT l.pid, r.payload, COUNT(*) FROM fd_l l LEFT JOIN fd_r r ON l.pid = r.id AND LENGTH(l.flag) = 1 GROUP BY l.pid, l.flag, r.payload ORDER BY r.payload IS NULL, r.payload")
			require.Equal(t, [][]string{{"1", "9", "1"}, {"1", "NULL", "1"}}, control)

			// Grouping only by (l.pid, l.flag) merges 'a' and 'a ', so LENGTH(l.flag)=1 is NOT constant per group -> 1055!
			requireMySQLErrCode(t, queryErr("SELECT l.pid, r.payload, COUNT(*) FROM fd_l l LEFT JOIN fd_r r ON l.pid = r.id AND LENGTH(l.flag) = 1 GROUP BY l.pid, l.flag"), 1055, "h2 left join collated residual")
			requireMySQLErrCode(t, queryErr("SELECT l.pid, r.payload, COUNT(*) FROM fd_r r RIGHT JOIN fd_l l ON l.pid = r.id AND LENGTH(l.flag) = 1 GROUP BY l.pid, l.flag"), 1055, "h2 right join collated residual")
			requireMySQLErrCode(t, queryErr("SELECT d.pid, r.payload, COUNT(*) FROM (SELECT pid, flag FROM fd_l) d LEFT JOIN fd_r r ON d.pid = r.id AND LENGTH(d.flag) = 1 GROUP BY d.pid, d.flag"), 1055, "h2 derived left join collated residual")

			// Positive control: preserved-side INT PK uniquely determines the raw collated l.flag value -> allowed and matches explicit control!
			pkControl := queryAllRowsStrings(t, ctx, conn,
				"SELECT l.id, l.flag, r.payload, COUNT(*) FROM fd_l_pk l LEFT JOIN fd_r r ON l.pid = r.id AND LENGTH(l.flag) = 1 GROUP BY l.id, l.flag, r.payload ORDER BY l.id")
			require.Equal(t, [][]string{{"10", "a", "9", "1"}, {"11", "a ", "NULL", "1"}}, pkControl)
			require.Equal(t, pkControl, queryAllRowsStrings(t, ctx, conn,
				"SELECT l.id, l.flag, r.payload, COUNT(*) FROM fd_l_pk l LEFT JOIN fd_r r ON l.pid = r.id AND LENGTH(l.flag) = 1 GROUP BY l.id ORDER BY l.id"))
			require.Equal(t, pkControl, queryAllRowsStrings(t, ctx, conn,
				"SELECT l.id, l.flag, r.payload, COUNT(*) FROM fd_r r RIGHT JOIN fd_l_pk l ON l.pid = r.id AND LENGTH(l.flag) = 1 GROUP BY l.id ORDER BY l.id"))
		})

		t.Run("m1_stored_generated_primary_key_rejected", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "CREATE TABLE fd_g(a INT, b INT GENERATED ALWAYS AS (a * 2) STORED, PRIMARY KEY(b))")
			execOK(t, "INSERT INTO fd_g(a) VALUES (1), (2)")
			execOK(t, "CREATE TABLE fd_g_comp(k INT, a INT, b INT GENERATED ALWAYS AS (a * 2) STORED, PRIMARY KEY(k, b))")
			execOK(t, "INSERT INTO fd_g_comp(k, a) VALUES (1, 10), (1, 20)")

			requireMySQLErrCode(t, queryErr("SELECT b, a, COUNT(*) FROM fd_g GROUP BY b"), 1055, "m1 single stored generated pk direct")
			requireMySQLErrCode(t, queryErr("SELECT b, a, COUNT(*) FROM (SELECT b, a FROM fd_g) d GROUP BY b"), 1055, "m1 single stored generated pk derived")
			requireMySQLErrCode(t, queryErr("SELECT k, b, a, COUNT(*) FROM fd_g_comp GROUP BY k, b"), 1055, "m1 composite stored generated pk direct")
			requireMySQLErrCode(t, queryErr("SELECT k, b, a, COUNT(*) FROM (SELECT k, b, a FROM fd_g_comp) d GROUP BY k, b"), 1055, "m1 composite stored generated pk derived")

			// Explicit grouping of the dependent column succeeds.
			require.Equal(t, [][]string{{"2", "1", "1"}, {"4", "2", "1"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT b, a, COUNT(*) FROM fd_g GROUP BY b, a ORDER BY b"))
		})

		t.Run("r3_reversible_set_numeric_bitmap_equality", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "CREATE TABLE fd_set(s SET('a','b'), v INT)")
			execOK(t, "INSERT INTO fd_set VALUES (1, 10), (1, 20), (2, 99)")

			// Control: uint64 bitmap comparison selects exactly two 'a' rows.
			require.Equal(t, [][]string{{"a", "10"}, {"a", "20"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT s, v FROM fd_set WHERE s = CAST(1 AS UNSIGNED) ORDER BY v"))

			// Exact reversible SET numeric bitmap equality in both operand orders -> ('a', 30).
			require.Equal(t, [][]string{{"a", "30"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT s, SUM(v) FROM fd_set WHERE s = CAST(1 AS UNSIGNED)"))
			require.Equal(t, [][]string{{"a", "30"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT s, SUM(v) FROM fd_set WHERE CAST(1 AS UNSIGNED) = s"))

			// Ordinary textual ENUM positive control (literal rewrites to exact ordinal equality)
			// while default utf8mb4_bin-collated SET display comparison stays conservatively wrapped.
			execOK(t, "CREATE TABLE fd_enum(e ENUM('a','b'), v INT)")
			execOK(t, "INSERT INTO fd_enum VALUES ('a', 10), ('a', 20), ('b', 99)")
			require.Equal(t, [][]string{{"a", "30"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT e, SUM(v) FROM fd_enum WHERE e = 'a'"))
			requireMySQLErrCode(t, queryErr("SELECT s, SUM(v) FROM fd_set WHERE s = 'a'"), 1140, "r3 pad-space collated set display remains rejected")

			// SELECT/HAVING/ORDER BY/WINDOW and JOIN closure consumers.
			execOK(t, "CREATE TABLE fd_set_dim(id INT PRIMARY KEY, label VARCHAR(10))")
			execOK(t, "INSERT INTO fd_set_dim VALUES (10, 'd10'), (20, 'd20'), (99, 'd99')")
			require.Equal(t, [][]string{{"a", "a", "30"}},
				queryAllRowsStrings(t, ctx, conn,
					"SELECT s, FIRST_VALUE(s) OVER (PARTITION BY s ORDER BY s), SUM(v) FROM fd_set WHERE s = CAST(1 AS UNSIGNED) HAVING s = 'a' ORDER BY s"))
			require.Equal(t, [][]string{{"10", "d10", "a", "10"}, {"20", "d20", "a", "20"}},
				queryAllRowsStrings(t, ctx, conn,
					"SELECT f.v, d.label, f.s, SUM(f.v) FROM fd_set f JOIN fd_set_dim d ON f.v = d.id WHERE f.s = CAST(1 AS UNSIGNED) GROUP BY f.v ORDER BY f.v"))

			// Typed SQL PREPARE/EXECUTE and binary COM_STMT_PREPARE parameter regressions.
			execOK(t, "SET @set_u = CAST(1 AS UNSIGNED)")
			execOK(t, "PREPARE ps_set_num FROM 'SELECT s, SUM(v) FROM fd_set WHERE s = CAST(? AS UNSIGNED)'")
			require.Equal(t, [][]string{{"a", "30"}},
				queryAllRowsStrings(t, ctx, conn, "EXECUTE ps_set_num USING @set_u"))
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE'")
			requireMySQLErrCode(t, queryErr("EXECUTE ps_set_num USING @set_u"), 1140, "r3 sql prepare native strict")
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			require.Equal(t, [][]string{{"a", "30"}},
				queryAllRowsStrings(t, ctx, conn, "EXECUTE ps_set_num USING @set_u"))
			execOK(t, "DEALLOCATE PREPARE ps_set_num")

			binStmt, err := conn.PrepareContext(ctx, "SELECT s, SUM(v) FROM fd_set WHERE s = CAST(? AS UNSIGNED)")
			require.NoError(t, err)
			defer binStmt.Close()
			var gotSet string
			var gotSum int
			require.NoError(t, binStmt.QueryRowContext(ctx, uint64(1)).Scan(&gotSet, &gotSum))
			require.Equal(t, "a", gotSet)
			require.Equal(t, 30, gotSum)

			// Non-reversible SET definition (empty member) must stay rejected for both display and numeric bitmap equality,
			// and wrapped arithmetic expressions on target must stay rejected.
			execOK(t, "CREATE TABLE fd_set_nr(s SET('', 'a'), v INT)")
			execOK(t, "INSERT INTO fd_set_nr VALUES (1, 10), (2, 20)")
			requireMySQLErrCode(t, queryErr("SELECT s, SUM(v) FROM fd_set_nr WHERE s = 'a'"), 1140, "r3 non-reversible set display")
			requireMySQLErrCode(t, queryErr("SELECT s, SUM(v) FROM fd_set_nr WHERE s = CAST(1 AS UNSIGNED)"), 1140, "r3 non-reversible set numeric bitmap")
			requireMySQLErrCode(t, queryErr("SELECT s, SUM(v) FROM fd_set WHERE s + 0 = CAST(1 AS UNSIGNED)"), 1140, "r3 wrapped arithmetic on set")
		})

		t.Run("r4_nonaggregate_having_preserves_duplicates_and_aggregate_controls", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "CREATE TABLE t_dup (a BIGINT)")
			execOK(t, "INSERT INTO t_dup VALUES (7), (7), (8)")
			execOK(t, "CREATE TABLE t_dup2 (a BIGINT, b BIGINT)")
			execOK(t, "INSERT INTO t_dup2 VALUES (7, 1), (7, 2), (8, 3)")

			// Exact CR repro: non-aggregated HAVING must preserve both duplicate rows (7), (7),
			// filter out all rows when the predicate is false, and never synthesize a NULL row on empty input.
			require.Equal(t, [][]string{{"7"}, {"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING a > 0"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING a > 10"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 999 HAVING a IS NULL"))

			// Multi-column projection, ORDER BY, SELECT alias, and pre-window HAVING preserve duplicate rows.
			require.Equal(t, [][]string{{"7", "1"}, {"7", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a, b FROM t_dup2 WHERE a = 7 HAVING a > 0 ORDER BY b"))
			require.Equal(t, [][]string{{"7"}, {"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING a > 0 ORDER BY a"))
			require.Equal(t, [][]string{{"7"}, {"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a AS x FROM t_dup WHERE a = 7 HAVING x > 0"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a AS x FROM t_dup WHERE a = 7 HAVING x > 10"))
			require.Equal(t, [][]string{{"7", "1"}, {"7", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a, ROW_NUMBER() OVER () AS rn FROM t_dup WHERE a = 7 HAVING a > 0 ORDER BY rn"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a, ROW_NUMBER() OVER () AS rn FROM t_dup WHERE a = 7 HAVING a > 10"))

			// Aggregate inside a subquery must not turn the outer block into a single-group aggregate.
			require.Equal(t, [][]string{{"7", "1"}, {"7", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a, b FROM t_dup2 WHERE a = 7 HAVING a > (SELECT COUNT(*) FROM t_dup) ORDER BY b"))

			// Non-selected unproved column and MATRIXONE_NATIVE strict mode remain rejected.
			requireMySQLErrCode(t, queryErr("SELECT a FROM t_dup2 WHERE a = 7 HAVING b > 0"), 1140, "r4 unproved having column")
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE'")
			requireMySQLErrCode(t, queryErr("SELECT a FROM t_dup WHERE a = 7 HAVING a > 0"), 1140, "r4 matrixone native strict")
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")

			// Genuine aggregate and grouped controls collapse to one group as expected,
			// regardless of operand order or which clause introduces COUNT(*).
			require.Equal(t, [][]string{{"7", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a, COUNT(*) FROM t_dup WHERE a = 7 HAVING a > 0"))
			require.Equal(t, [][]string{{"7", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a AS x, COUNT(*) FROM t_dup WHERE a = 7 HAVING x > 0"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING COUNT(*) > 1 AND a > 0"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING a > 0 AND COUNT(*) > 1"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING a > 0 AND COUNT(*) > 5"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 HAVING a > 0 ORDER BY COUNT(*)"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM t_dup WHERE a = 7 GROUP BY a HAVING a > 0"))
		})

		t.Run("r5_sql_udf_late_aggregate_having_and_subquery_controls", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "CREATE TABLE r4_udf_rows (a BIGINT)")
			execOK(t, "INSERT INTO r4_udf_rows VALUES (7), (7), (8)")
			execOK(t, "CREATE TABLE r4_udf_empty (a BIGINT)")
			execOK(t, "CREATE TABLE r4_udf_dim (b BIGINT)")
			execOK(t, "INSERT INTO r4_udf_dim VALUES (7)")
			execOK(t, "CREATE FUNCTION r4_hidden_count() RETURNS BIGINT LANGUAGE SQL AS 'count(*)'")
			execOK(t, "CREATE FUNCTION r4_subquery_count() RETURNS BIGINT LANGUAGE SQL AS 'SELECT count(*) FROM r4_udf_rows'")
			execOK(t, "CREATE TABLE r5_fd_set (s SET('a', 'b'), v INT)")
			execOK(t, "INSERT INTO r5_fd_set VALUES (1, 10), (1, 20), (2, 99)")

			// Expression-bodied SQL UDF aggregate in SELECT: HAVING must stay post-AGG
			// (no pushdown below AGG emitting COUNT(*)=0 on empty input).
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() AS c FROM r4_udf_rows WHERE a = 7 HAVING a > 10"))
			require.Equal(t, [][]string{{"2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() AS c FROM r4_udf_rows WHERE a = 7 HAVING a > 0"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() AS c FROM r4_udf_empty WHERE a = 7 HAVING a > 10"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() AS c FROM r4_udf_empty WHERE a = 7 HAVING a > 0"))

			// Expression-bodied SQL UDF aggregate inside HAVING OR in both operand orders.
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 HAVING a > 0 OR r4_hidden_count() > 100"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 HAVING r4_hidden_count() > 100 OR a > 0"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 HAVING a > 10 OR r4_hidden_count() > 100"))

			// Expression-bodied SQL UDF aggregate in ORDER BY / HAVING alone / SELECT alias.
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 HAVING a > 0 ORDER BY r4_hidden_count()"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 HAVING a > 10 ORDER BY r4_hidden_count()"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 HAVING r4_hidden_count() > 0"))
			require.Equal(t, [][]string{{"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a FROM r4_udf_rows WHERE a = 7 ORDER BY r4_hidden_count()"))
			require.Equal(t, [][]string{{"7", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a AS x, r4_hidden_count() FROM r4_udf_rows WHERE a = 7 HAVING x > 0"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a AS x, r4_hidden_count() FROM r4_udf_rows WHERE a = 7 HAVING x > 10"))

			// Correlated subquery inside HAVING with expression-bodied SQL UDF aggregate
			// and non-aggregated duplicate-row control.
			require.Equal(t, [][]string{{"2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() FROM r4_udf_rows t WHERE t.a = 7 HAVING EXISTS (SELECT 1 FROM r4_udf_dim d WHERE d.b = t.a)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() FROM r4_udf_rows t WHERE t.a = 7 HAVING EXISTS (SELECT 1 FROM r4_udf_dim d WHERE d.b = t.a + 1)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() FROM r4_udf_empty t WHERE t.a = 7 HAVING EXISTS (SELECT 1 FROM r4_udf_dim d WHERE d.b = t.a)"))
			require.Equal(t, [][]string{{"7"}, {"7"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT t.a FROM r4_udf_rows t WHERE t.a = 7 HAVING EXISTS (SELECT 1 FROM r4_udf_dim d WHERE d.b = t.a)"))

			// SELECT-bodied SQL UDF control stays a scalar subquery: outer block remains
			// non-aggregated and preserves duplicate rows.
			require.Equal(t, [][]string{{"7", "3"}, {"7", "3"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT a, r4_subquery_count() FROM r4_udf_rows WHERE a = 7 HAVING a > 0"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT a, r4_subquery_count() FROM r4_udf_rows WHERE a = 7 HAVING a > 10"))

			// Reversible numeric SET bitmap in HAVING with both late UDF aggregate and non-agg row filter.
			require.Equal(t, [][]string{{"a", "2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT s, r4_hidden_count() FROM r5_fd_set WHERE s = CAST(1 AS UNSIGNED) HAVING s = CAST(1 AS UNSIGNED)"))
			require.Equal(t, [][]string{{"2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT r4_hidden_count() FROM r5_fd_set WHERE s = CAST(1 AS UNSIGNED) HAVING s = CAST(1 AS UNSIGNED) AND s = 'a'"))
			require.Equal(t, [][]string{{"a"}, {"a"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT s FROM r5_fd_set WHERE s = CAST(1 AS UNSIGNED) HAVING s = CAST(1 AS UNSIGNED)"))
		})

		t.Run("r6_having_any_value_nullability_not_in_and_all", func(t *testing.T) {
			execOK(t, "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
			execOK(t, "CREATE TABLE r5_empty_nn (a BIGINT NOT NULL)")
			execOK(t, "CREATE TABLE r5_pop_nn (a BIGINT NOT NULL)")
			execOK(t, "INSERT INTO r5_pop_nn VALUES (7), (7), (8)")
			execOK(t, "CREATE TABLE r5_rhs_nn (b BIGINT NOT NULL)")
			execOK(t, "INSERT INTO r5_rhs_nn VALUES (7)")
			execOK(t, "CREATE TABLE r5_rhs_empty (b BIGINT NOT NULL)")
			execOK(t, "CREATE TABLE r5_rhs_other (b BIGINT NOT NULL)")
			execOK(t, "INSERT INTO r5_rhs_other VALUES (8)")
			execOK(t, "CREATE TABLE r5_rhs_null (b BIGINT)")
			execOK(t, "INSERT INTO r5_rhs_null VALUES (NULL)")
			execOK(t, "CREATE TABLE r5_rhs_pair (b BIGINT NOT NULL, c BIGINT NOT NULL)")
			execOK(t, "INSERT INTO r5_rhs_pair VALUES (7, 1)")
			execOK(t, "CREATE FUNCTION r6_hidden_count() RETURNS BIGINT LANGUAGE SQL AS 'count(*)'")

			// Empty implicit group: COUNT(*) = 0, ANY_VALUE(a) = NULL.
			// ABS(NULL) / arithmetic / CAST / CASE / IFNULL(a, a+1) / tuple / window
			// NOT IN and != ALL against non-empty RHS must evaluate to UNKNOWN (0 rows).
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING ABS(a) NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT r6_hidden_count() AS c FROM r5_empty_nn WHERE a = 7 HAVING ABS(a) NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING (a + 1) NOT IN (SELECT b FROM r5_rhs_other)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING CAST(a AS BIGINT) != ALL (SELECT b FROM r5_rhs_nn)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING (CASE WHEN a > 0 THEN 1 ELSE a END) NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING (CASE WHEN a > 0 THEN a ELSE 1 END) NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING IFNULL(a, a + 1) NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING (ABS(a), 1) NOT IN (SELECT b, c FROM r5_rhs_pair)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING ABS(a) NOT IN (SELECT b FROM r5_rhs_null)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING a NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c, LAG(a, 1, a) OVER () AS lw FROM r5_empty_nn WHERE a = 7 HAVING lw NOT IN (SELECT b FROM r5_rhs_nn)"))

			// Correlated HAVING subqueries referencing ABS(e.a): on empty input ANY_VALUE(e.a) is NULL,
			// so r.b = ABS(NULL) filters out RHS rows (making NOT IN vacuously TRUE -> [["0"]]).
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn e WHERE e.a = 7 HAVING e.a NOT IN (SELECT r.b FROM r5_rhs_nn r WHERE r.b = ABS(e.a))"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn e WHERE e.a = 7 HAVING e.a NOT IN (SELECT r.b FROM r5_rhs_nn r WHERE r.b = ABS(e.a))"))
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn e WHERE e.a = 7 HAVING ABS((SELECT e.a FROM r5_rhs_nn LIMIT 1)) IS NULL"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn e WHERE e.a = 7 HAVING ABS((SELECT e.a FROM r5_rhs_nn LIMIT 1)) IS NULL"))

			// Controls: empty RHS makes NOT IN / != ALL vacuously TRUE; non-null fallback stays non-null.
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING ABS(a) NOT IN (SELECT b FROM r5_rhs_empty)"))
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING CAST(a AS BIGINT) != ALL (SELECT b FROM r5_rhs_empty)"))
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING IFNULL(a, 0) NOT IN (SELECT b FROM r5_rhs_nn)"))

			// Populated input controls.
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn WHERE a = 7 HAVING ABS(a) NOT IN (SELECT b FROM r5_rhs_nn)"))
			require.Equal(t, [][]string{{"2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn WHERE a = 7 HAVING ABS(a) NOT IN (SELECT b FROM r5_rhs_other)"))
			require.Equal(t, [][]string{{"2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn WHERE a = 7 HAVING CAST(a AS BIGINT) != ALL (SELECT b FROM r5_rhs_other)"))

			// Negated EXISTS and IS [NOT] NULL controls preserve 2-valued semantics.
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING NOT EXISTS (SELECT 1 FROM r5_rhs_nn WHERE b = ABS(a))"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn WHERE a = 7 HAVING NOT EXISTS (SELECT 1 FROM r5_rhs_nn WHERE b = ABS(a))"))
			require.Equal(t, [][]string{{"2"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_pop_nn WHERE a = 7 HAVING NOT EXISTS (SELECT 1 FROM r5_rhs_other WHERE b = ABS(a))"))
			require.Empty(t,
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING ABS(a) IS NOT NULL"))
			require.Equal(t, [][]string{{"0"}},
				queryAllRowsStrings(t, ctx, conn, "SELECT COUNT(*) AS c FROM r5_empty_nn WHERE a = 7 HAVING ABS(a) IS NULL"))
		})

		t.Run("bvt_file_executes_twice_same_instance_zero_residue", func(t *testing.T) {
			bvtPath := filepath.Join("..", "..", "test", "distributed", "cases", "dml", "select", "mysql_compat_only_full_group_by.sql")
			resultPath := filepath.Join("..", "..", "test", "distributed", "cases", "dml", "select", "mysql_compat_only_full_group_by.result")
			data, err := os.ReadFile(bvtPath)
			require.NoError(t, err)
			resultData, err := os.ReadFile(resultPath)
			require.NoError(t, err)
			stmts := parseBVTSQLStatements(string(data))
			expectedBlocks := parseBVTResultExpectations(string(resultData))
			require.NotEmpty(t, stmts)
			require.Len(t, expectedBlocks, len(stmts), "BVT .result block count must match .sql statements")

			execOK(t, "SET SESSION sql_mode = DEFAULT")
			initialMode := queryAllRowsStrings(t, ctx, conn, "SELECT @@session.sql_mode")

			expectedErrCodes := map[string]uint16{
				"select tenant, sum(v) as total from t_tenant":                                                                                     1140,
				"select tenant, v, sum(v) as total from t_tenant group by tenant":                                                                  1055,
				"select a,payload,count(*) from t_unique_composite group by a":                                                                     1055,
				"select payload,count(*) from t_unique_composite group by a+1,b":                                                                   1055,
				"select u.k,f.v,count(*) from t_unique u join t_unique_fan f on u.k=f.k group by u.k":                                              1055,
				"select k,payload,count(*) from t_unique_nullable group by k":                                                                      1055,
				"select k,payload,count(*) from t_unique group by k with rollup":                                                                   1055,
				"select c.parent_id,p.name,sum(c.qty) from fd_child c left join fd_parent p on c.parent_id=p.id and c.flag=1 group by c.parent_id": 1055,
				"select p.id,c.id,count(*) from fd_child c left join fd_parent p on c.parent_id=p.id group by p.id":                                1055,
				"with d as (select id,name from fd_parent) select a.id,b.name,count(*) from d a cross join d b group by a.id":                      1055,
				"select a,b,c,payload,count(*) from fd_nullable group by a,b,c":                                                                    1055,
				"select a,b,c,payload,count(*) from fd_nullable where b is not null group by a,b,c":                                                1055,
				"select a,b,c,payload,count(*) from fd_nullable where b is not null or a=1 group by a,b,c":                                         1055,
				"select c.parent_id,p.name,sum(c.qty) from fd_child c join fd_parent p on c.parent_id=p.id group by c.parent_id":                   1055,
				"select a,b,payload,count(*) from t_unique_composite group by a,b":                                                                 1055,
				"select region, product, sum(qty) as s_qty from t_sales where product = 'phone' group by region order by region is null, region":   1055,
				"select id, name, sum(amount) from t_fd group by id order by id":                                                                   1055,
			}

			for runIdx := 1; runIdx <= 2; runIdx++ {
				inNativeMode := false
				uniqueDropped := false
				viewReplaced := false
				for stmtIdx, stmt := range stmts {
					lower := strings.ToLower(stmt)
					if strings.Contains(lower, "matrixone_native") {
						inNativeMode = true
					}
					if strings.Contains(lower, "drop index uk_k") {
						uniqueDropped = true
					}
					if strings.Contains(lower, "create or replace view fd_view") {
						viewReplaced = true
					}

					var wantCode uint16
					switch {
					case lower == "execute unique_fd" && uniqueDropped:
						wantCode = 1055
					case lower == "execute fd_view_stmt" && viewReplaced:
						wantCode = 1055
					case inNativeMode && lower == "select tenant, sum(v) as total from t_tenant where tenant = 7":
						wantCode = 1140
					case inNativeMode:
						wantCode = expectedErrCodes[lower]
					default:
						if lower != "select region, product, sum(qty) as s_qty from t_sales where product = 'phone' group by region order by region is null, region" &&
							lower != "select id, name, sum(amount) from t_fd group by id order by id" {
							wantCode = expectedErrCodes[lower]
						}
					}

					wantBlock := expectedBlocks[stmtIdx]
					if wantCode != 0 {
						require.True(t, wantBlock.isError, "run %d stmt %d expected error in .result: %s", runIdx, stmtIdx, stmt)
						requireMySQLErrCode(t, queryErr(stmt), wantCode, fmt.Sprintf("run %d: %s", runIdx, stmt))
					} else if strings.HasPrefix(lower, "select ") || strings.HasPrefix(lower, "with ") || strings.HasPrefix(lower, "execute ") {
						require.False(t, wantBlock.isError, "run %d stmt %d unexpected error in .result: %s", runIdx, stmtIdx, stmt)
						gotCols, gotRows := queryAllRowsWithCols(t, ctx, conn, stmt)
						require.Equal(t, wantBlock.cols, gotCols, "run %d stmt %d columns mismatch: %s", runIdx, stmtIdx, stmt)
						require.Equal(t, wantBlock.rows, gotRows, "run %d stmt %d rows mismatch: %s", runIdx, stmtIdx, stmt)
					} else {
						require.False(t, wantBlock.isError, "run %d stmt %d unexpected error in .result: %s", runIdx, stmtIdx, stmt)
						execOK(t, stmt)
					}
				}

				// Verify zero residue: database dropped and session sql_mode restored.
				dbs := queryAllRowsStrings(t, ctx, conn, "SHOW DATABASES")
				for _, row := range dbs {
					require.NotEqual(t, "mysql_compat_only_full_group_by", strings.ToLower(row[0]), "run %d left database behind", runIdx)
				}
				require.Equal(t, initialMode, queryAllRowsStrings(t, ctx, conn, "SELECT @@session.sql_mode"), "run %d leaked sql_mode", runIdx)
				execOK(t, "USE "+dbName)
			}
		})
	})
}
