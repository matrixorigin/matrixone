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
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestTableMaintenanceStatements(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port

		openConn := func(t *testing.T, user, pass, dbName string) (*sql.DB, *sql.Conn) {
			t.Helper()
			dsn := fmt.Sprintf("%s:%s@tcp(127.0.0.1:%d)/%s", user, pass, port, dbName)
			db, openErr := sql.Open("mysql", dsn)
			require.NoError(t, openErr)
			conn, connErr := db.Conn(ctx)
			require.NoError(t, connErr)
			return db, conn
		}

		type statusRow struct {
			table   string
			op      string
			msgType string
			msgText string
		}
		queryStatusRows := func(t *testing.T, conn *sql.Conn, query string) ([]string, []statusRow) {
			t.Helper()
			rows, qErr := conn.QueryContext(ctx, query)
			require.NoError(t, qErr, query)
			defer rows.Close()

			cols, colErr := rows.Columns()
			require.NoError(t, colErr, query)

			var got []statusRow
			for rows.Next() {
				var r statusRow
				require.NoError(t, rows.Scan(&r.table, &r.op, &r.msgType, &r.msgText), query)
				got = append(got, r)
			}
			require.NoError(t, rows.Err(), query)
			return cols, got
		}

		type checksumRow struct {
			table    string
			checksum sql.NullInt64
		}
		queryChecksumRows := func(t *testing.T, conn *sql.Conn, query string) ([]string, []checksumRow) {
			t.Helper()
			rows, qErr := conn.QueryContext(ctx, query)
			require.NoError(t, qErr, query)
			defer rows.Close()

			cols, colErr := rows.Columns()
			require.NoError(t, colErr, query)

			var got []checksumRow
			for rows.Next() {
				var r checksumRow
				require.NoError(t, rows.Scan(&r.table, &r.checksum), query)
				got = append(got, r)
			}
			require.NoError(t, rows.Err(), query)
			return cols, got
		}

		type warningRow struct {
			level   string
			code    uint16
			message string
		}
		queryWarnings := func(t *testing.T, conn *sql.Conn) []warningRow {
			t.Helper()
			rows, qErr := conn.QueryContext(ctx, "SHOW WARNINGS")
			require.NoError(t, qErr)
			defer rows.Close()

			var got []warningRow
			for rows.Next() {
				var r warningRow
				require.NoError(t, rows.Scan(&r.level, &r.code, &r.message))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			return got
		}

		queryShowErrors := func(t *testing.T, conn *sql.Conn) []warningRow {
			t.Helper()
			rows, qErr := conn.QueryContext(ctx, "SHOW ERRORS")
			require.NoError(t, qErr)
			defer rows.Close()

			var got []warningRow
			for rows.Next() {
				var r warningRow
				require.NoError(t, rows.Scan(&r.level, &r.code, &r.message))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			return got
		}

		requireMySQLErr := func(t *testing.T, query string, err error, code uint16) {
			t.Helper()
			require.Error(t, err, query)
			var myErr *gomysql.MySQLError
			require.True(t, errors.As(err, &myErr), "expected MySQLError for %q, got %T: %v", query, err, err)
			require.Equal(t, code, myErr.Number, "unexpected MySQL error code for %q: %v", query, myErr)
		}

		execSQL := func(t *testing.T, conn *sql.Conn, stmts ...string) {
			t.Helper()
			for _, s := range stmts {
				_, execErr := conn.ExecContext(ctx, s)
				require.NoError(t, execErr, s)
			}
		}

		queryExpectError := func(t *testing.T, conn *sql.Conn, query string) error {
			t.Helper()
			rows, qErr := conn.QueryContext(ctx, query)
			if rows != nil {
				defer rows.Close()
				if qErr == nil {
					qErr = rows.Err()
				}
			}
			return qErr
		}

		prepareExpectError := func(t *testing.T, conn *sql.Conn, query string) error {
			t.Helper()
			stmt, pErr := conn.PrepareContext(ctx, query)
			if stmt != nil {
				defer stmt.Close()
			}
			return pErr
		}

		const wantOptimizeNote = "Table does not support optimize, doing recreate + analyze instead"
		const wantRepairNote = "The storage engine for the table doesn't support repair"

		rootDB, rootConn := openConn(t, "dump", "111", "")
		defer rootDB.Close()
		defer rootConn.Close()

		t.Run("no database selected returns 1046", func(t *testing.T) {
			for _, q := range []string{
				"CHECK TABLE t_nodb",
				"OPTIMIZE TABLE t_nodb",
				"REPAIR TABLE t_nodb",
				"CHECKSUM TABLE t_nodb",
			} {
				requireMySQLErr(t, q, queryExpectError(t, rootConn, q), 1046)
			}
		})

		execSQL(t, rootConn,
			"CREATE DATABASE tm_db1",
			"CREATE DATABASE tm_db2",
			"USE tm_db1",
			"CREATE TABLE t1 (id INT PRIMARY KEY, v VARCHAR(32), d DECIMAL(10,2))",
			"CREATE TABLE t2 (id INT PRIMARY KEY, v VARCHAR(32), d DECIMAL(10,2))",
			"CREATE TABLE t_nopk (a INT, b VARCHAR(16))",
			"CREATE TABLE tm_db2.t_other (k INT PRIMARY KEY)",
			"INSERT INTO tm_db2.t_other VALUES (10)",
			"CREATE TABLE tm_db1.`t name` (id INT PRIMARY KEY)",
			"CREATE TABLE tm_db1.`select` (id INT PRIMARY KEY)",
			"CREATE TABLE tm_db1.`config` (id INT PRIMARY KEY)",
			"INSERT INTO tm_db1.`config` VALUES (1)",
			"CREATE TEMPORARY TABLE tmp_t (id INT PRIMARY KEY, v VARCHAR(16))",
			"INSERT INTO tmp_t VALUES (1, 'tmp')",
			"CREATE TABLE view_src (id INT PRIMARY KEY)",
			"CREATE VIEW v_ok AS SELECT id FROM t1",
			"CREATE VIEW v_broken AS SELECT id FROM view_src",
			"DROP TABLE view_src",
		)
		defer func() {
			_, _ = rootConn.ExecContext(context.Background(), "DROP DATABASE IF EXISTS tm_db1")
			_, _ = rootConn.ExecContext(context.Background(), "DROP DATABASE IF EXISTS tm_db2")
		}()

		t.Run("CHECK TABLE options, multi-table, missing, views, temp", func(t *testing.T) {
			for _, q := range []string{
				"CHECK TABLE t1",
				"CHECK TABLE t1 FOR UPGRADE",
				"CHECK TABLE t1 QUICK",
				"CHECK TABLE t1 FAST",
				"CHECK TABLE t1 MEDIUM",
				"CHECK TABLE t1 EXTENDED",
				"CHECK TABLE t1 CHANGED",
				"CHECK TABLE t1 QUICK FAST MEDIUM EXTENDED CHANGED FOR UPGRADE",
			} {
				cols, rows := queryStatusRows(t, rootConn, q)
				require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
				require.Equal(t, []statusRow{{table: "tm_db1.t1", op: "check", msgType: "status", msgText: "OK"}}, rows, q)
			}

			cols, rows := queryStatusRows(t, rootConn, "CHECK TABLE t1, missing_t, tm_db2.t_other, no_such_db.t9, tmp_t, v_ok, v_broken")
			require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
			require.Len(t, rows, 10)
			require.Equal(t, statusRow{"tm_db1.t1", "check", "status", "OK"}, rows[0])
			require.Equal(t, statusRow{"tm_db1.missing_t", "check", "Error", "Table 'tm_db1.missing_t' doesn't exist"}, rows[1])
			require.Equal(t, statusRow{"tm_db1.missing_t", "check", "status", "Operation failed"}, rows[2])
			require.Equal(t, statusRow{"tm_db2.t_other", "check", "status", "OK"}, rows[3])
			require.Equal(t, statusRow{"no_such_db.t9", "check", "Error", "Table 'no_such_db.t9' doesn't exist"}, rows[4])
			require.Equal(t, statusRow{"no_such_db.t9", "check", "status", "Operation failed"}, rows[5])
			require.Equal(t, statusRow{"tm_db1.tmp_t", "check", "status", "OK"}, rows[6])
			require.Equal(t, statusRow{"tm_db1.v_ok", "check", "status", "OK"}, rows[7])
			require.Equal(t, "tm_db1.v_broken", rows[8].table)
			require.Equal(t, "Error", rows[8].msgType)
			require.Equal(t, statusRow{"tm_db1.v_broken", "check", "error", "Corrupt"}, rows[9])
		})

		t.Run("OPTIMIZE TABLE P4-OPS-02 two-row InnoDB contract, modifiers, multi-table, missing, view, temp", func(t *testing.T) {
			for _, q := range []string{
				"OPTIMIZE TABLE t1",
				"OPTIMIZE NO_WRITE_TO_BINLOG TABLE t1",
				"OPTIMIZE LOCAL TABLE t1",
			} {
				cols, rows := queryStatusRows(t, rootConn, q)
				require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
				require.Equal(t, []statusRow{
					{"tm_db1.t1", "optimize", "note", wantOptimizeNote},
					{"tm_db1.t1", "optimize", "status", "OK"},
				}, rows, q)
			}

			_, rows := queryStatusRows(t, rootConn, "OPTIMIZE NO_WRITE_TO_BINLOG TABLE t1, missing_t, v_ok, tmp_t, tm_db2.t_other")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "optimize", "note", wantOptimizeNote},
				{"tm_db1.t1", "optimize", "status", "OK"},
				{"tm_db1.missing_t", "optimize", "Error", "Table 'tm_db1.missing_t' doesn't exist"},
				{"tm_db1.missing_t", "optimize", "status", "Operation failed"},
				{"tm_db1.v_ok", "optimize", "Error", "'tm_db1.v_ok' is not BASE TABLE"},
				{"tm_db1.v_ok", "optimize", "status", "Operation failed"},
				{"tm_db1.tmp_t", "optimize", "note", wantOptimizeNote},
				{"tm_db1.tmp_t", "optimize", "status", "OK"},
				{"tm_db2.t_other", "optimize", "note", wantOptimizeNote},
				{"tm_db2.t_other", "optimize", "status", "OK"},
			}, rows)
		})

		t.Run("REPAIR TABLE modifiers, options, multi-table, missing, view, temp", func(t *testing.T) {
			for _, q := range []string{
				"REPAIR TABLE t1",
				"REPAIR NO_WRITE_TO_BINLOG TABLE t1",
				"REPAIR LOCAL TABLE t1",
				"REPAIR TABLE t1 QUICK",
				"REPAIR TABLE t1 EXTENDED",
				"REPAIR TABLE t1 USE_FRM",
				"REPAIR LOCAL TABLE t1 QUICK EXTENDED USE_FRM",
			} {
				cols, rows := queryStatusRows(t, rootConn, q)
				require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
				require.Equal(t, []statusRow{{"tm_db1.t1", "repair", "note", wantRepairNote}}, rows, q)
			}

			_, rows := queryStatusRows(t, rootConn, "REPAIR LOCAL TABLE t1, missing_t, v_ok, tmp_t")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "repair", "note", wantRepairNote},
				{"tm_db1.missing_t", "repair", "Error", "Table 'tm_db1.missing_t' doesn't exist"},
				{"tm_db1.missing_t", "repair", "status", "Operation failed"},
				{"tm_db1.v_ok", "repair", "Error", "'tm_db1.v_ok' is not BASE TABLE"},
				{"tm_db1.v_ok", "repair", "status", "Operation failed"},
				{"tm_db1.tmp_t", "repair", "note", wantRepairNote},
			}, rows)
		})

		t.Run("CHECKSUM TABLE determinism, QUICK NULL, rich types, save_query_result, warnings", func(t *testing.T) {
			// Empty table checksum == 0.
			cols, rows := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1")
			require.Equal(t, []string{"Table", "Checksum"}, cols)
			require.Len(t, rows, 1)
			require.Equal(t, "tm_db1.t1", rows[0].table)
			require.True(t, rows[0].checksum.Valid)
			require.Equal(t, int64(0), rows[0].checksum.Int64)

			// Insert identical rows in opposite order into t1 and t2.
			execSQL(t, rootConn,
				"INSERT INTO t1 VALUES (1, 'alpha', 10.50), (2, '', 0.00), (3, NULL, -1.25)",
				"INSERT INTO t2 VALUES (3, NULL, -1.25), (1, 'alpha', 10.50), (2, '', 0.00)",
			)

			_, csPair := queryChecksumRows(t, rootConn, "CHECKSUM TABLES t1, t2 EXTENDED")
			require.Len(t, csPair, 2)
			require.True(t, csPair[0].checksum.Valid)
			require.True(t, csPair[1].checksum.Valid)
			require.NotZero(t, csPair[0].checksum.Int64)
			require.Equal(t, csPair[0].checksum.Int64, csPair[1].checksum.Int64)
			origCS := csPair[0].checksum.Int64

			// MySQL 8.0 QUICK returns NULL without scanning base/temp tables, while preserving missing/view warnings.
			_, csQuick := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1, tmp_t, missing_t, v_ok QUICK")
			require.Equal(t, []checksumRow{
				{table: "tm_db1.t1", checksum: sql.NullInt64{Valid: false}},
				{table: "tm_db1.tmp_t", checksum: sql.NullInt64{Valid: false}},
				{table: "tm_db1.missing_t", checksum: sql.NullInt64{Valid: false}},
				{table: "tm_db1.v_ok", checksum: sql.NullInt64{Valid: false}},
			}, csQuick)
			require.Equal(t, []warningRow{
				{level: "Warning", code: 1146, message: "Table 'tm_db1.missing_t' doesn't exist"},
				{level: "Warning", code: 1347, message: "'tm_db1.v_ok' is not BASE TABLE"},
			}, queryWarnings(t, rootConn))

			// UPDATE NULL -> '' changes checksum; reverting restores exact original checksum.
			execSQL(t, rootConn, "UPDATE t1 SET v = '' WHERE id = 3")
			_, csUpdated := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1")
			require.NotEqual(t, origCS, csUpdated[0].checksum.Int64)

			execSQL(t, rootConn, "UPDATE t1 SET v = NULL WHERE id = 3")
			_, csReverted := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1")
			require.Equal(t, origCS, csReverted[0].checksum.Int64)

			// DELETE & re-INSERT restores exact original checksum.
			execSQL(t, rootConn, "DELETE FROM t1 WHERE id = 1")
			_, csDeleted := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1")
			require.NotEqual(t, origCS, csDeleted[0].checksum.Int64)

			execSQL(t, rootConn, "INSERT INTO t1 VALUES (1, 'alpha', 10.50)")
			_, csRestored := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1")
			require.Equal(t, origCS, csRestored[0].checksum.Int64)

			// Duplicate rows in a no-PK table must not cancel to 0.
			execSQL(t, rootConn, "INSERT INTO t_nopk VALUES (7, 'dup'), (7, 'dup')")
			_, csDup := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_nopk")
			require.True(t, csDup[0].checksum.Valid)
			require.NotZero(t, csDup[0].checksum.Int64)

			// Temporary table checksum is non-zero and changes on mutation.
			_, csTmp1 := queryChecksumRows(t, rootConn, "CHECKSUM TABLE tmp_t")
			require.True(t, csTmp1[0].checksum.Valid)
			require.NotZero(t, csTmp1[0].checksum.Int64)
			execSQL(t, rootConn, "INSERT INTO tmp_t VALUES (2, 'more')")
			_, csTmp2 := queryChecksumRows(t, rootConn, "CHECKSUM TABLE tmp_t")
			require.NotEqual(t, csTmp1[0].checksum.Int64, csTmp2[0].checksum.Int64)

			// Rich types: BINARY, VARBINARY, BLOB, JSON, DATETIME, TIMESTAMP, and >1KB non-inline TEXT.
			longTextA := strings.Repeat("a", 1500) + "A"
			longTextB := strings.Repeat("a", 1500) + "B"
			execSQL(t, rootConn,
				"CREATE TABLE t_rich1 (id INT PRIMARY KEY, b BINARY(4), vb VARBINARY(16), bl BLOB, j JSON, dt DATETIME, ts TIMESTAMP, txt TEXT)",
				"CREATE TABLE t_rich2 (id INT PRIMARY KEY, b BINARY(4), vb VARBINARY(16), bl BLOB, j JSON, dt DATETIME, ts TIMESTAMP, txt TEXT)",
				fmt.Sprintf("INSERT INTO t_rich1 VALUES (1, X'01020304', X'deadbeef', X'cafebabe', '{\"k\":1}', '2026-04-05 12:34:56', '2026-04-05 12:34:56', '%s')", longTextA),
				fmt.Sprintf("INSERT INTO t_rich2 VALUES (1, X'01020304', X'deadbeef', X'cafebabe', '{\"k\":1}', '2026-04-05 12:34:56', '2026-04-05 12:34:56', '%s')", longTextA),
			)
			_, richPair := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_rich1, t_rich2")
			require.Equal(t, richPair[0].checksum, richPair[1].checksum)
			require.True(t, richPair[0].checksum.Valid)
			require.NotZero(t, richPair[0].checksum.Int64)

			execSQL(t, rootConn, fmt.Sprintf("UPDATE t_rich1 SET txt = '%s' WHERE id = 1", longTextB))
			_, richDiffText := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_rich1")
			require.NotEqual(t, richPair[0].checksum, richDiffText[0].checksum)

			execSQL(t, rootConn, "UPDATE t_rich1 SET j = '{\"k\":2}' WHERE id = 1")
			_, richDiffJSON := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_rich1")
			require.NotEqual(t, richDiffText[0].checksum, richDiffJSON[0].checksum)

			// Missing table + view + existing table in one statement: emits NULL + warnings 1146/1347 and continues.
			_, csMixed := queryChecksumRows(t, rootConn, "CHECKSUM TABLE missing_t, t1, v_ok")
			require.Len(t, csMixed, 3)
			require.Equal(t, "tm_db1.missing_t", csMixed[0].table)
			require.False(t, csMixed[0].checksum.Valid)
			require.Equal(t, "tm_db1.t1", csMixed[1].table)
			require.True(t, csMixed[1].checksum.Valid)
			require.Equal(t, origCS, csMixed[1].checksum.Int64)
			require.Equal(t, "tm_db1.v_ok", csMixed[2].table)
			require.False(t, csMixed[2].checksum.Valid)

			warnings := queryWarnings(t, rootConn)
			require.Equal(t, []warningRow{
				{level: "Warning", code: 1146, message: "Table 'tm_db1.missing_t' doesn't exist"},
				{level: "Warning", code: 1347, message: "'tm_db1.v_ok' is not BASE TABLE"},
			}, warnings)

			// Verify @@warning_count, FOUND_ROWS(), and ROW_COUNT() for CHECKSUM TABLE.
			_, _ = queryChecksumRows(t, rootConn, "CHECKSUM TABLE missing_t, t1")
			var warnCount int64
			require.NoError(t, rootConn.QueryRowContext(ctx, "SELECT @@warning_count").Scan(&warnCount))
			require.Equal(t, int64(1), warnCount)
			_, _ = queryChecksumRows(t, rootConn, "CHECKSUM TABLE missing_t, t1")
			var foundRows int64
			require.NoError(t, rootConn.QueryRowContext(ctx, "SELECT FOUND_ROWS()").Scan(&foundRows))
			require.Equal(t, int64(2), foundRows)
			_, _ = queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1")
			var rowCount int64
			require.NoError(t, rootConn.QueryRowContext(ctx, "SELECT ROW_COUNT()").Scan(&rowCount))
			require.Equal(t, int64(-1), rowCount)

			// H3: save_query_result + result_scan(last_query_id()) preserves outer statement identity and records only ONE outer query ID.
			execSQL(t, rootConn, "SET save_query_result = on")
			defer func() {
				_, _ = rootConn.ExecContext(context.Background(), "SET save_query_result = off")
			}()

			var sentinel int
			require.NoError(t, rootConn.QueryRowContext(ctx, "SELECT 123").Scan(&sentinel))
			var id123 string
			require.NoError(t, rootConn.QueryRowContext(ctx, "SELECT last_query_id()").Scan(&id123))
			require.NotEmpty(t, id123)

			// Multi-table CHECKSUM TABLE executes two internal scans but must record only ONE outer query ID.
			_, csMulti := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t1, t2")
			require.Len(t, csMulti, 2)
			var checksumID, idMinus3 string
			require.NoError(t, rootConn.QueryRowContext(ctx, "SELECT last_query_id(-1), last_query_id(-3)").Scan(&checksumID, &idMinus3))
			require.NotEmpty(t, checksumID)
			require.NotEqual(t, id123, checksumID)
			require.Equal(t, id123, idMinus3, "multi-table CHECKSUM TABLE must record only ONE outer query ID (no leaked internal SELECT IDs)")

			_, savedRows := queryChecksumRows(t, rootConn, fmt.Sprintf("SELECT * FROM result_scan('%s') AS saved", checksumID))
			require.Equal(t, csMulti, savedRows)

			// Verify result_scan(last_query_id()) directly after CHECKSUM TABLE including NULL checksum rows.
			_, csWithNull := queryChecksumRows(t, rootConn, "CHECKSUM TABLE missing_t, t1")
			_, savedWithNull := queryChecksumRows(t, rootConn, "SELECT * FROM result_scan(last_query_id()) AS saved")
			require.Equal(t, csWithNull, savedWithNull)
		})

		t.Run("H4 implicit commit semantics vs CHECKSUM non-commit and read-only mode", func(t *testing.T) {
			execSQL(t, rootConn, "CREATE TABLE t_tx (id INT PRIMARY KEY)")

			obsDB, obsConn := openConn(t, "dump", "111", "tm_db1")
			defer obsDB.Close()
			defer obsConn.Close()

			countVisible := func(conn *sql.Conn, id int) int {
				var cnt int
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM t_tx WHERE id = %d", id)).Scan(&cnt))
				return cnt
			}

			// BEGIN + INSERT + CHECK/OPTIMIZE/REPAIR TABLE implicitly commits prior writes (surviving ROLLBACK and visible on 2nd conn).
			for i, stmt := range []string{
				"CHECK TABLE t_tx",
				"OPTIMIZE TABLE t_tx",
				"REPAIR TABLE t_tx",
			} {
				rowID := 40 + i
				execSQL(t, rootConn, "BEGIN", fmt.Sprintf("INSERT INTO t_tx VALUES (%d)", rowID))
				_, _ = queryStatusRows(t, rootConn, stmt)
				execSQL(t, rootConn, "ROLLBACK")
				require.Equal(t, 1, countVisible(rootConn, rowID), stmt)
				require.Equal(t, 1, countVisible(obsConn, rowID), "2nd conn must observe committed row after %s", stmt)
			}

			// SET autocommit = 0 + INSERT + OPTIMIZE TABLE implicitly commits prior writes.
			execSQL(t, rootConn, "SET autocommit = 0", "INSERT INTO t_tx VALUES (50)")
			_, _ = queryStatusRows(t, rootConn, "OPTIMIZE TABLE t_tx")
			execSQL(t, rootConn, "ROLLBACK", "SET autocommit = 1")
			require.Equal(t, 1, countVisible(rootConn, 50))
			require.Equal(t, 1, countVisible(obsConn, 50))

			// CHECKSUM TABLE does NOT implicitly commit: sees uncommitted write inside BEGIN and ROLLBACK still discards it.
			_, csBefore := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_tx")
			execSQL(t, rootConn, "BEGIN", "INSERT INTO t_tx VALUES (60)")
			_, csInTxn := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_tx")
			require.NotEqual(t, csBefore[0].checksum, csInTxn[0].checksum)
			require.Equal(t, 0, countVisible(obsConn, 60))
			execSQL(t, rootConn, "ROLLBACK")
			require.Equal(t, 0, countVisible(rootConn, 60))
			require.Equal(t, 0, countVisible(obsConn, 60))
			_, csAfter := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_tx")
			require.Equal(t, csBefore[0].checksum, csAfter[0].checksum)

			// SET SESSION mo_rollback_txn_on_error = 1 preserves clean explicit-txn CHECKSUM TABLE and multi-table CHECK isolation.
			execSQL(t, rootConn, "SET SESSION mo_rollback_txn_on_error = 1")
			defer func() {
				_, _ = rootConn.ExecContext(context.Background(), "SET SESSION mo_rollback_txn_on_error = 0")
			}()
			execSQL(t, rootConn, "BEGIN", "INSERT INTO t_tx VALUES (70)")
			_, csStrict := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_tx")
			require.NotEqual(t, csBefore[0].checksum, csStrict[0].checksum)
			execSQL(t, rootConn, "ROLLBACK")
			require.Equal(t, 0, countVisible(rootConn, 70))
			_, chkBroken := queryStatusRows(t, rootConn, "CHECK TABLE t1, v_broken, t2")
			require.Len(t, chkBroken, 4)
			require.Equal(t, statusRow{"tm_db1.t1", "check", "status", "OK"}, chkBroken[0])
			require.Equal(t, statusRow{"tm_db1.v_broken", "check", "error", "Corrupt"}, chkBroken[2])
			require.Equal(t, statusRow{"tm_db1.t2", "check", "status", "OK"}, chkBroken[3])
			execSQL(t, rootConn, "SET SESSION mo_rollback_txn_on_error = 0")

			// START TRANSACTION READ ONLY + CHECKSUM TABLE preserves the active read-only transaction.
			execSQL(t, rootConn, "START TRANSACTION READ ONLY")
			_, roCS := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_tx")
			require.Equal(t, csBefore[0].checksum, roCS[0].checksum)
			_, roWriteErr := rootConn.ExecContext(ctx, "INSERT INTO t_tx VALUES (61)")
			requireMySQLErr(t, "write after CHECKSUM in START TRANSACTION READ ONLY", roWriteErr, 1792)
			execSQL(t, rootConn, "ROLLBACK")

			// SET SESSION TRANSACTION READ ONLY allows CHECK/CHECKSUM and blocks OPTIMIZE/REPAIR with 1792.
			execSQL(t, rootConn, "SET SESSION TRANSACTION READ ONLY")
			defer func() {
				_, _ = rootConn.ExecContext(context.Background(), "SET SESSION TRANSACTION READ WRITE")
			}()
			_, roCheck := queryStatusRows(t, rootConn, "CHECK TABLE t_tx")
			require.Equal(t, []statusRow{{"tm_db1.t_tx", "check", "status", "OK"}}, roCheck)
			_, roCS2 := queryChecksumRows(t, rootConn, "CHECKSUM TABLE t_tx")
			require.Equal(t, csBefore[0].checksum, roCS2[0].checksum)
			requireMySQLErr(t, "OPTIMIZE in READ ONLY session", queryExpectError(t, rootConn, "OPTIMIZE TABLE t_tx"), 1792)
			requireMySQLErr(t, "REPAIR in READ ONLY session", queryExpectError(t, rootConn, "REPAIR TABLE t_tx"), 1792)
			execSQL(t, rootConn, "SET SESSION TRANSACTION READ WRITE")
		})

		t.Run("M2 mixed qualified and unqualified targets without default database", func(t *testing.T) {
			noDB, noDBConn := openConn(t, "dump", "111", "")
			defer noDB.Close()
			defer noDBConn.Close()

			_, chkRows := queryStatusRows(t, noDBConn, "CHECK TABLE tm_db1.t1, unresolved, tm_db2.t_other")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "check", "status", "OK"},
				{"unresolved", "check", "Error", "No database selected"},
				{"unresolved", "check", "status", "Operation failed"},
				{"tm_db2.t_other", "check", "status", "OK"},
			}, chkRows)

			_, optRows := queryStatusRows(t, noDBConn, "OPTIMIZE TABLE tm_db1.t1, unresolved, tm_db2.t_other")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "optimize", "note", wantOptimizeNote},
				{"tm_db1.t1", "optimize", "status", "OK"},
				{"unresolved", "optimize", "Error", "No database selected"},
				{"unresolved", "optimize", "status", "Operation failed"},
				{"tm_db2.t_other", "optimize", "note", wantOptimizeNote},
				{"tm_db2.t_other", "optimize", "status", "OK"},
			}, optRows)

			_, repRows := queryStatusRows(t, noDBConn, "REPAIR TABLE tm_db1.t1, unresolved, tm_db2.t_other")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "repair", "note", wantRepairNote},
				{"unresolved", "repair", "Error", "No database selected"},
				{"unresolved", "repair", "status", "Operation failed"},
				{"tm_db2.t_other", "repair", "note", wantRepairNote},
			}, repRows)

			_, csRows := queryChecksumRows(t, noDBConn, "CHECKSUM TABLE tm_db1.t1, unresolved, tm_db2.t_other")
			require.Len(t, csRows, 3)
			require.Equal(t, "tm_db1.t1", csRows[0].table)
			require.True(t, csRows[0].checksum.Valid)
			require.NotZero(t, csRows[0].checksum.Int64)
			require.Equal(t, "unresolved", csRows[1].table)
			require.False(t, csRows[1].checksum.Valid)
			require.Equal(t, "tm_db2.t_other", csRows[2].table)
			require.True(t, csRows[2].checksum.Valid)
			require.NotZero(t, csRows[2].checksum.Int64)
			require.Equal(t, []warningRow{
				{level: "Warning", code: 1046, message: "No database selected"},
			}, queryWarnings(t, noDBConn))
		})

		t.Run("M4 unsupported time-travel and IcebergRef qualifiers rejected explicitly", func(t *testing.T) {
			for _, q := range []string{
				"CHECK TABLE t1 {snapshot = 'sp1'}",
				"OPTIMIZE TABLE t1 {snapshot = 'sp1'}",
				"REPAIR TABLE t1 {snapshot = 'sp1'}",
				"CHECKSUM TABLE t1 {snapshot = 'sp1'}",
				"CHECK TABLE t1 FOR ICEBERG SNAPSHOT 123",
				"OPTIMIZE TABLE t1 FOR ICEBERG SNAPSHOT 123",
				"REPAIR TABLE t1 FOR ICEBERG REF main",
				"CHECKSUM TABLE t1 FOR ICEBERG REF main",
			} {
				requireMySQLErr(t, q, queryExpectError(t, rootConn, q), 20105)
			}
		})

		t.Run("M1 stored procedure CALL dispatch, txn visibility, special names, and error paths", func(t *testing.T) {
			execSQL(t, rootConn,
				"CREATE PROCEDURE tm_p_check() 'BEGIN CHECK TABLE tm_db1.t1; END'",
				"CREATE PROCEDURE tm_p_opt() 'BEGIN OPTIMIZE TABLE tm_db1.t1; END'",
				"CREATE PROCEDURE tm_p_rep() 'BEGIN REPAIR TABLE tm_db1.t1; END'",
				"CREATE PROCEDURE tm_p_cs() 'BEGIN CHECKSUM TABLE tm_db1.t1; END'",
				"CREATE PROCEDURE tm_p_special() 'BEGIN OPTIMIZE TABLE tm_db1.`t name`, tm_db1.`select`, tm_db1.`config`; END'",
				"CREATE PROCEDURE tm_p_config_cs() 'BEGIN CHECKSUM TABLE tm_db1.`config`; END'",
				"CREATE PROCEDURE tm_p_txn_cs() 'BEGIN CREATE TABLE IF NOT EXISTS tm_db1.t_sp_cs (id INT PRIMARY KEY); DELETE FROM tm_db1.t_sp_cs; INSERT INTO tm_db1.t_sp_cs VALUES (7); CHECKSUM TABLE tm_db1.t_sp_cs; END'",
				"CREATE PROCEDURE tm_p_bad_ref() 'BEGIN CHECK TABLE tm_db1.t1 FOR ICEBERG REF main; END'",
			)

			_, pChk := queryStatusRows(t, rootConn, "CALL tm_p_check()")
			require.Equal(t, []statusRow{{"tm_db1.t1", "check", "status", "OK"}}, pChk)

			_, pOpt := queryStatusRows(t, rootConn, "CALL tm_p_opt()")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "optimize", "note", wantOptimizeNote},
				{"tm_db1.t1", "optimize", "status", "OK"},
			}, pOpt)

			_, pRep := queryStatusRows(t, rootConn, "CALL tm_p_rep()")
			require.Equal(t, []statusRow{{"tm_db1.t1", "repair", "note", wantRepairNote}}, pRep)

			_, directCS := queryChecksumRows(t, rootConn, "CHECKSUM TABLE tm_db1.t1")
			_, pCS := queryChecksumRows(t, rootConn, "CALL tm_p_cs()")
			require.Equal(t, directCS, pCS)

			_, pSpecial := queryStatusRows(t, rootConn, "CALL tm_p_special()")
			require.Equal(t, []statusRow{
				{"tm_db1.t name", "optimize", "note", wantOptimizeNote},
				{"tm_db1.t name", "optimize", "status", "OK"},
				{"tm_db1.select", "optimize", "note", wantOptimizeNote},
				{"tm_db1.select", "optimize", "status", "OK"},
				{"tm_db1.config", "optimize", "note", wantOptimizeNote},
				{"tm_db1.config", "optimize", "status", "OK"},
			}, pSpecial)

			_, directCfgCS := queryChecksumRows(t, rootConn, "CHECKSUM TABLE tm_db1.`config`")
			require.Len(t, directCfgCS, 1)
			require.True(t, directCfgCS[0].checksum.Valid)
			require.NotZero(t, directCfgCS[0].checksum.Int64)
			_, procCfgCS := queryChecksumRows(t, rootConn, "CALL tm_p_config_cs()")
			require.Equal(t, directCfgCS, procCfgCS)

			// Procedure's own active txn writes are visible to CHECKSUM TABLE inside CALL.
			_, pTxnCS := queryChecksumRows(t, rootConn, "CALL tm_p_txn_cs()")
			require.Len(t, pTxnCS, 1)
			require.Equal(t, "tm_db1.t_sp_cs", pTxnCS[0].table)
			require.True(t, pTxnCS[0].checksum.Valid)
			require.NotZero(t, pTxnCS[0].checksum.Int64)

			// Unsupported qualifier error propagates cleanly from CALL.
			requireMySQLErr(t, "CALL tm_p_bad_ref()", queryExpectError(t, rootConn, "CALL tm_p_bad_ref()"), 20105)

			// Read-only CALL allows CHECK/CHECKSUM and blocks OPTIMIZE/REPAIR with 1792.
			execSQL(t, rootConn, "START TRANSACTION READ ONLY")
			_, roProcChk := queryStatusRows(t, rootConn, "CALL tm_p_check()")
			require.Equal(t, []statusRow{{"tm_db1.t1", "check", "status", "OK"}}, roProcChk)
			_, roProcCS := queryChecksumRows(t, rootConn, "CALL tm_p_cs()")
			require.Equal(t, directCS, roProcCS)
			requireMySQLErr(t, "CALL tm_p_opt() in READ ONLY txn", queryExpectError(t, rootConn, "CALL tm_p_opt()"), 1792)
			requireMySQLErr(t, "CALL tm_p_rep() in READ ONLY txn", queryExpectError(t, rootConn, "CALL tm_p_rep()"), 1792)
			execSQL(t, rootConn, "ROLLBACK")
		})

		t.Run("invalid syntax returns 1064 and PREPARE returns 1295", func(t *testing.T) {
			for _, bad := range []string{
				"CHECK TABLE t1 BOGUS",
				"OPTIMIZE BOGUS TABLE t1",
				"REPAIR TABLE t1 FAST",
				"CHECKSUM TABLE t1 QUICK EXTENDED",
			} {
				_, qErr := rootConn.ExecContext(ctx, bad)
				requireMySQLErr(t, bad, qErr, 1064)
			}

			for _, ps := range []string{
				"CHECK TABLE t1",
				"OPTIMIZE TABLE t1",
				"REPAIR TABLE t1",
				"CHECKSUM TABLE t1",
			} {
				_, pErr := rootConn.ExecContext(ctx, fmt.Sprintf("PREPARE p_tm FROM '%s'", ps))
				requireMySQLErr(t, "PREPARE "+ps, pErr, 1295)

				requireMySQLErr(t, "COM_STMT_PREPARE "+ps, prepareExpectError(t, rootConn, ps), 1295)
			}

			const wantBadCheckMsg = `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. invalid CHECK TABLE option at line 1 column 20 near " BOGUS";`
			_, badPrepErr := rootConn.ExecContext(ctx, "PREPARE p_bad FROM 'CHECK TABLE t1 BOGUS'")
			requireMySQLErr(t, "PREPARE bad syntax", badPrepErr, 1064)
			var myErr *gomysql.MySQLError
			require.ErrorAs(t, badPrepErr, &myErr)
			require.Equal(t, [5]byte{'4', '2', '0', '0', '0'}, myErr.SQLState)
			require.False(t, strings.HasPrefix(myErr.Message, "SQL parser error: "), "unexpected prefix: %q", myErr.Message)
			require.Equal(t, wantBadCheckMsg, myErr.Message)
			require.Equal(t, []warningRow{{level: "Error", code: 1064, message: wantBadCheckMsg}}, queryShowErrors(t, rootConn))

			comPrepBadErr := prepareExpectError(t, rootConn, "CHECK TABLE t1 BOGUS")
			requireMySQLErr(t, "COM_STMT_PREPARE bad syntax", comPrepBadErr, 1064)
			require.ErrorAs(t, comPrepBadErr, &myErr)
			require.Equal(t, [5]byte{'4', '2', '0', '0', '0'}, myErr.SQLState)
			require.False(t, strings.HasPrefix(myErr.Message, "SQL parser error: "), "unexpected prefix: %q", myErr.Message)
			require.Equal(t, wantBadCheckMsg, myErr.Message)
			require.Equal(t, []warningRow{{level: "Error", code: 1064, message: wantBadCheckMsg}}, queryShowErrors(t, rootConn))

			// Regression for BVT numeric_literal_exponent.test and prepare_reprepare.test:
			// PREPARE FROM '...' / @var must preserve exact syntax error message without "SQL parser error: ".
			for _, tc := range []struct {
				setup   string
				query   string
				wantMsg string
			}{
				{
					query:   "PREPARE numeric_exponent_invalid FROM 'select 1.5e'",
					wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 11 near " 1.5e";`,
				},
				{
					query:   "PREPARE numeric_signed_exponent_invalid FROM 'select 1.5e+'",
					wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 12 near " 1.5e+";`,
				},
				{
					setup:   "SET @bad_prepare_sql = 'select from'",
					query:   "PREPARE stale_stmt FROM @bad_prepare_sql",
					wantMsg: `You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. syntax error at line 1 column 11 near " from";`,
				},
			} {
				if tc.setup != "" {
					execSQL(t, rootConn, tc.setup)
				}
				_, pErr := rootConn.ExecContext(ctx, tc.query)
				requireMySQLErr(t, tc.query, pErr, 1064)
				var prepErr *gomysql.MySQLError
				require.ErrorAs(t, pErr, &prepErr)
				require.Equal(t, [5]byte{'4', '2', '0', '0', '0'}, prepErr.SQLState, tc.query)
				require.False(t, strings.HasPrefix(prepErr.Message, "SQL parser error: "), "unexpected prefix for %q: %q", tc.query, prepErr.Message)
				require.Equal(t, tc.wantMsg, prepErr.Message, tc.query)
			}

			// Verify exact analyze_stmt.sql CHECK TABLE sequence matches analyze_stmt.result rows.
			execSQL(t, rootConn,
				"DROP DATABASE IF EXISTS db_analyze_stmt_check",
				"CREATE DATABASE db_analyze_stmt_check",
				"USE db_analyze_stmt_check",
				"CREATE TABLE t_analyze_01(a INT, b VARCHAR(10))",
				"CREATE TABLE t_analyze_02(x INT, y INT)",
			)
			for _, q := range []string{
				"check table t_analyze_01",
				"check table t_analyze_01 extended",
				"check table t_analyze_01 for upgrade",
			} {
				cols, rows := queryStatusRows(t, rootConn, q)
				require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
				require.Equal(t, []statusRow{{"db_analyze_stmt_check.t_analyze_01", "check", "status", "OK"}}, rows, q)
			}
			for _, q := range []string{
				"check table t_analyze_01, t_analyze_02",
				"check table t_analyze_01, t_analyze_02 extended",
			} {
				cols, rows := queryStatusRows(t, rootConn, q)
				require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
				require.Equal(t, []statusRow{
					{"db_analyze_stmt_check.t_analyze_01", "check", "status", "OK"},
					{"db_analyze_stmt_check.t_analyze_02", "check", "status", "OK"},
				}, rows, q)
			}
			execSQL(t, rootConn, "BEGIN")
			cols, rows := queryStatusRows(t, rootConn, "check table t_analyze_01")
			require.Equal(t, []string{"Table", "Op", "Msg_type", "Msg_text"}, cols)
			require.Equal(t, []statusRow{{"db_analyze_stmt_check.t_analyze_01", "check", "status", "OK"}}, rows)
			execSQL(t, rootConn, "ROLLBACK", "USE tm_db1", "DROP DATABASE db_analyze_stmt_check")
		})

		t.Run("RBAC privileges, CALL RBAC, and cross-account isolation", func(t *testing.T) {
			execSQL(t, rootConn,
				"CREATE DATABASE tm_proc_db",
				"CREATE PROCEDURE tm_proc_db.tm_p_check() 'BEGIN CHECK TABLE tm_db1.t1; END'",
				"CREATE PROCEDURE tm_proc_db.tm_p_opt() 'BEGIN OPTIMIZE TABLE tm_db1.t1; END'",
				"CREATE PROCEDURE tm_proc_db.tm_p_cs() 'BEGIN CHECKSUM TABLE tm_db1.t1; END'",
				"CREATE ROLE tm_none_role",
				"CREATE ROLE tm_sel_role",
				"CREATE ROLE tm_rw_role",
				"CREATE USER tm_none IDENTIFIED BY 'pass123' DEFAULT ROLE tm_none_role",
				"CREATE USER tm_sel IDENTIFIED BY 'pass123' DEFAULT ROLE tm_sel_role",
				"CREATE USER tm_rw IDENTIFIED BY 'pass123' DEFAULT ROLE tm_rw_role",
				"GRANT CREATE VIEW ON DATABASE tm_proc_db TO tm_none_role",
				"GRANT CREATE VIEW ON DATABASE tm_proc_db TO tm_sel_role",
				"GRANT SELECT ON TABLE tm_db1.t1 TO tm_sel_role",
				"GRANT SELECT ON VIEW tm_db1.v_ok TO tm_sel_role",
				"GRANT SELECT, INSERT ON TABLE tm_db1.t1 TO tm_rw_role",
				"CREATE ACCOUNT tm_acc ADMIN_NAME 'accadmin' IDENTIFIED BY 'pass123'",
			)
			defer func() {
				_, _ = rootConn.ExecContext(context.Background(), "DROP DATABASE IF EXISTS tm_proc_db")
				_, _ = rootConn.ExecContext(context.Background(), "DROP ACCOUNT IF EXISTS tm_acc")
				_, _ = rootConn.ExecContext(context.Background(), "DROP USER IF EXISTS tm_none, tm_sel, tm_rw")
				_, _ = rootConn.ExecContext(context.Background(), "DROP ROLE IF EXISTS tm_none_role, tm_sel_role, tm_rw_role")
			}()

			// Unprivileged user denied on BOTH existing and missing tables (no probing), including inside CALL.
			noneDB, noneConn := openConn(t, "sys#tm_none#tm_none_role", "pass123", "tm_proc_db")
			defer noneDB.Close()
			defer noneConn.Close()
			for _, q := range []string{
				"CHECK TABLE tm_db1.t1",
				"CHECK TABLE tm_db1.does_not_exist",
				"OPTIMIZE TABLE tm_db1.t1",
				"REPAIR TABLE tm_db1.t1",
				"CHECKSUM TABLE tm_db1.t1",
				"CHECKSUM TABLE tm_db1.does_not_exist",
				"CALL tm_p_check()",
				"CALL tm_p_cs()",
			} {
				qErr := queryExpectError(t, noneConn, q)
				require.Error(t, qErr, q)
				require.Contains(t, qErr.Error(), "do not have privilege", q)
			}

			// SELECT-only user can CHECK/CHECKSUM t1 (directly and via CALL), but cannot OPTIMIZE/REPAIR t1 or touch t2.
			selDB, selConn := openConn(t, "sys#tm_sel#tm_sel_role", "pass123", "tm_proc_db")
			defer selDB.Close()
			defer selConn.Close()

			_, rows := queryStatusRows(t, selConn, "CHECK TABLE tm_db1.t1")
			require.Equal(t, []statusRow{{"tm_db1.t1", "check", "status", "OK"}}, rows)
			_, vRows := queryStatusRows(t, selConn, "CHECK TABLE tm_db1.v_ok")
			require.Equal(t, []statusRow{{"tm_db1.v_ok", "check", "status", "OK"}}, vRows)
			_, csRows := queryChecksumRows(t, selConn, "CHECKSUM TABLE tm_db1.t1")
			require.Len(t, csRows, 1)
			require.True(t, csRows[0].checksum.Valid)
			require.NotZero(t, csRows[0].checksum.Int64)

			_, procChkRows := queryStatusRows(t, selConn, "CALL tm_p_check()")
			require.Equal(t, []statusRow{{"tm_db1.t1", "check", "status", "OK"}}, procChkRows)
			_, procCSRows := queryChecksumRows(t, selConn, "CALL tm_p_cs()")
			require.Equal(t, csRows, procCSRows)

			for _, denied := range []string{
				"OPTIMIZE TABLE tm_db1.t1",
				"REPAIR TABLE tm_db1.t1",
				"CHECK TABLE tm_db1.t2",
				"CHECKSUM TABLE tm_db1.t2",
				"CALL tm_p_opt()",
			} {
				qErr := queryExpectError(t, selConn, denied)
				require.Error(t, qErr, denied)
				require.Contains(t, qErr.Error(), "do not have privilege", denied)
			}

			// SELECT+INSERT user can run all 4 statements on tm_db1.t1.
			rwDB, rwConn := openConn(t, "sys#tm_rw#tm_rw_role", "pass123", "")
			defer rwDB.Close()
			defer rwConn.Close()
			_, optRows := queryStatusRows(t, rwConn, "OPTIMIZE TABLE tm_db1.t1")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "optimize", "note", wantOptimizeNote},
				{"tm_db1.t1", "optimize", "status", "OK"},
			}, optRows)
			_, repRows := queryStatusRows(t, rwConn, "REPAIR TABLE tm_db1.t1")
			require.Equal(t, []statusRow{{"tm_db1.t1", "repair", "note", wantRepairNote}}, repRows)

			// Separate account is isolated from sys's tm_db1.t1.
			accDB, accConn := openConn(t, "tm_acc#accadmin#accountadmin", "pass123", "")
			defer accDB.Close()
			defer accConn.Close()
			_, accCheck := queryStatusRows(t, accConn, "CHECK TABLE tm_db1.t1")
			require.Equal(t, []statusRow{
				{"tm_db1.t1", "check", "Error", "Table 'tm_db1.t1' doesn't exist"},
				{"tm_db1.t1", "check", "status", "Operation failed"},
			}, accCheck)
			_, accCS := queryChecksumRows(t, accConn, "CHECKSUM TABLE tm_db1.t1")
			require.Len(t, accCS, 1)
			require.False(t, accCS[0].checksum.Valid)
		})

		t.Run("unquoted identifier regression", func(t *testing.T) {
			execSQL(t, rootConn,
				"CREATE ROLE fast",
				"CREATE ROLE medium",
				"CREATE ROLE changed",
				"CREATE ROLE use_frm",
				"CREATE TABLE fast (medium INT, changed INT, use_frm INT, optimize INT, repair INT, checksum INT)",
				"INSERT INTO fast VALUES (1, 2, 3, 4, 5, 6)",
			)
			defer func() {
				_, _ = rootConn.ExecContext(context.Background(), "DROP TABLE IF EXISTS tm_db1.fast")
				_, _ = rootConn.ExecContext(context.Background(), "DROP ROLE IF EXISTS fast, medium, changed, use_frm")
			}()

			_, rows := queryStatusRows(t, rootConn, "CHECK TABLE fast FAST MEDIUM CHANGED")
			require.Equal(t, []statusRow{{"tm_db1.fast", "check", "status", "OK"}}, rows)
			_, csQuick := queryChecksumRows(t, rootConn, "CHECKSUM TABLE fast QUICK")
			require.False(t, csQuick[0].checksum.Valid)
			_, csExt := queryChecksumRows(t, rootConn, "CHECKSUM TABLE fast EXTENDED")
			require.True(t, csExt[0].checksum.Valid)
			require.NotZero(t, csExt[0].checksum.Int64)
		})
	})
}
