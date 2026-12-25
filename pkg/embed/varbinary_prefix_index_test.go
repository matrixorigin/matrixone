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
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func requireMySQLCode(t *testing.T, err error, wantCode uint16, desc string) {
	t.Helper()
	require.Error(t, err, "expected MySQL error %d for %s", wantCode, desc)
	var me *mysql.MySQLError
	require.True(t, errors.As(err, &me), "expected *mysql.MySQLError for %s, got %T: %v", desc, err, err)
	require.Equal(t, wantCode, me.Number, "unexpected MySQL error code for %s: %v", desc, err)
}

func assertSubPartMetadata(t *testing.T, ctx context.Context, conn *sql.Conn, tableName, indexName, colName string, wantSubPart int64) {
	t.Helper()
	var rawSubPart any
	err := conn.QueryRowContext(
		ctx,
		`SELECT SUB_PART FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ? AND COLUMN_NAME = ?`,
		tableName, indexName, colName,
	).Scan(&rawSubPart)
	require.NoError(t, err, "query STATISTICS for %s.%s(%s)", tableName, indexName, colName)
	require.Equal(t, wantSubPart, parseSubPartInt64(t, rawSubPart), "STATISTICS SUB_PART mismatch for %s.%s(%s)", tableName, indexName, colName)

	rows, err := conn.QueryContext(ctx, fmt.Sprintf("SHOW INDEX FROM `%s`", tableName))
	require.NoError(t, err, "SHOW INDEX FROM %s", tableName)
	defer rows.Close()

	cols, err := rows.Columns()
	require.NoError(t, err)
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	colPos := make(map[string]int, len(cols))
	for i, c := range cols {
		colPos[c] = i
	}
	found := false
	for rows.Next() {
		require.NoError(t, rows.Scan(ptrs...))
		keyName := fmt.Sprintf("%s", vals[colPos["Key_name"]])
		cName := fmt.Sprintf("%s", vals[colPos["Column_name"]])
		if keyName == indexName && cName == colName {
			require.Equal(t, wantSubPart, parseSubPartInt64(t, vals[colPos["Sub_part"]]), "SHOW INDEX Sub_part mismatch for %s.%s(%s)", tableName, indexName, colName)
			found = true
		}
	}
	require.NoError(t, rows.Err())
	require.True(t, found, "SHOW INDEX missing %s.%s(%s)", tableName, indexName, colName)
}

func parseSubPartInt64(t *testing.T, raw any) int64 {
	t.Helper()
	require.NotNil(t, raw, "expected non-NULL SUB_PART")
	switch v := raw.(type) {
	case int64:
		return v
	case uint64:
		return int64(v)
	case []byte:
		n, err := strconv.ParseInt(string(v), 10, 64)
		require.NoError(t, err)
		return n
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		require.NoError(t, err)
		return n
	default:
		t.Fatalf("unexpected SUB_PART type %T (%v)", raw, raw)
		return 0
	}
}

func querySingleBytes(t *testing.T, ctx context.Context, conn *sql.Conn, query string, args ...any) []byte {
	t.Helper()
	var val []byte
	require.NoError(t, conn.QueryRowContext(ctx, query, args...).Scan(&val), "%s", query)
	return val
}

func queryIntList(t *testing.T, ctx context.Context, conn *sql.Conn, query string, args ...any) []int {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query, args...)
	require.NoError(t, err, "%s", query)
	defer rows.Close()
	var out []int
	for rows.Next() {
		var id int
		require.NoError(t, rows.Scan(&id))
		out = append(out, id)
	}
	require.NoError(t, rows.Err())
	return out
}

func TestVarbinaryPrefixIndexEmbed(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, "%s", query)
		}

		exec(t, "DROP DATABASE IF EXISTS varbinary_prefix_idx_test")
		exec(t, "CREATE DATABASE varbinary_prefix_idx_test")
		defer func() {
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS varbinary_prefix_idx_test")
		}()
		exec(t, "USE varbinary_prefix_idx_test")

		t.Run("Control_VarcharAndTextPrefix", func(t *testing.T) {
			exec(t, "CREATE TABLE t_ctrl_vc (id INT PRIMARY KEY, s VARCHAR(40), UNIQUE KEY uq_s (s(4)))")
			exec(t, "INSERT INTO t_ctrl_vc VALUES (1, 'abcd_1')")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_ctrl_vc VALUES (2, 'abcd_2')")
			requireMySQLCode(t, err, 1062, "VARCHAR unique prefix collision")
			exec(t, "INSERT INTO t_ctrl_vc VALUES (3, '你好世界A')")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_ctrl_vc VALUES (4, '你好世界B')")
			requireMySQLCode(t, err, 1062, "VARCHAR UTF-8 4-char prefix collision")
			exec(t, "INSERT INTO t_ctrl_vc VALUES (5, '你好世X')")
			exec(t, "UPDATE t_ctrl_vc SET s = 'abcd_updated' WHERE id = 1")
			exec(t, "DELETE FROM t_ctrl_vc WHERE id = 1")
			exec(t, "INSERT INTO t_ctrl_vc VALUES (6, 'abcd_reinsert')")
			require.Equal(t, []int{6}, queryIntList(t, ctx, conn, "SELECT id FROM t_ctrl_vc WHERE s = 'abcd_reinsert'"))
			assertSubPartMetadata(t, ctx, conn, "t_ctrl_vc", "uq_s", "s", 4)

			exec(t, "CREATE TABLE t_ctrl_txt (id INT PRIMARY KEY, body TEXT, UNIQUE KEY uq_body (body(6)))")
			exec(t, "INSERT INTO t_ctrl_txt VALUES (1, 'prefix_alpha')")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_ctrl_txt VALUES (2, 'prefix_beta')")
			requireMySQLCode(t, err, 1062, "TEXT unique prefix collision")
			assertSubPartMetadata(t, ctx, conn, "t_ctrl_txt", "uq_body", "body", 6)

			// Verify user-visible SUBSTRING on BLOB keeps existing 4.2-dev behavior.
			exec(t, "CREATE TABLE t_ctrl_substr (b BLOB)")
			exec(t, "INSERT INTO t_ctrl_substr VALUES ('中文')")
			var subOut string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT SUBSTR(b, -3, 2) FROM t_ctrl_substr").Scan(&subOut))
			require.Equal(t, "", subOut)
		})

		t.Run("VarbinarySingleUniquePrefix", func(t *testing.T) {
			exec(t, "CREATE TABLE t_vb (id INT PRIMARY KEY, b VARBINARY(40), v INT, UNIQUE KEY uq_b (b(4)))")

			// Exact SQL-D08 repro + distinct/colliding inserts.
			exec(t, "INSERT INTO t_vb VALUES (1, 0x0102030405, 10)")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_vb VALUES (2, 0x0102030406, 20)")
			requireMySQLCode(t, err, 1062, "VARBINARY single unique prefix collision")
			exec(t, "INSERT INTO t_vb VALUES (3, 0x0102030505, 30)")

			// Multi-row batch INSERT with intra-batch collision must fail 1062 with 0 rows inserted.
			_, err = conn.ExecContext(ctx, "INSERT INTO t_vb VALUES (4, 0xAABBCCDD11, 40), (5, 0xAABBCCDD22, 50)")
			requireMySQLCode(t, err, 1062, "VARBINARY intra-batch prefix collision")
			require.Empty(t, queryIntList(t, ctx, conn, "SELECT id FROM t_vb WHERE id IN (4, 5)"))

			// Arbitrary invalid UTF-8 bytes: exact 4-byte slicing, zero U+FFFD corruption.
			exec(t, "INSERT INTO t_vb VALUES (10, 0xFFFE8001AA, 100)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_vb VALUES (11, 0xFFFE8001BB, 110)")
			requireMySQLCode(t, err, 1062, "VARBINARY invalid-UTF8 prefix collision")
			exec(t, "INSERT INTO t_vb VALUES (12, 0xFFFE8002AA, 120)")
			exec(t, "INSERT INTO t_vb VALUES (13, 0xFEFF8001AA, 130)")

			// Valid multibyte UTF-8 sequence in VARBINARY must slice by 4 BYTES, not 4 runes.
			exec(t, "INSERT INTO t_vb VALUES (14, 0xC3A90102AA, 140)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_vb VALUES (15, 0xC3A90102BB, 150)")
			requireMySQLCode(t, err, 1062, "VARBINARY multibyte-UTF8 4-byte prefix collision")
			exec(t, "INSERT INTO t_vb VALUES (16, 0xC3A90103AA, 160)")

			// Short binary values (< 4 bytes) must NOT be zero-padded; empty binary distinct from short.
			exec(t, "INSERT INTO t_vb VALUES (20, 0x0102, 200)")
			exec(t, "INSERT INTO t_vb VALUES (21, 0x01020000, 210)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_vb VALUES (22, 0x0102000099, 220)")
			requireMySQLCode(t, err, 1062, "VARBINARY 0x0102000099 collides with 0x01020000")
			exec(t, "INSERT INTO t_vb VALUES (23, X'', 230)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_vb VALUES (24, X'', 240)")
			requireMySQLCode(t, err, 1062, "VARBINARY empty bytes collision")

			// Multiple NULLs allowed.
			exec(t, "INSERT INTO t_vb VALUES (30, NULL, 300), (31, NULL, 310)")

			// UPDATE: same-row suffix-only succeeds; colliding fails 1062; prefix move frees old prefix; NULL <-> non-NULL.
			exec(t, "UPDATE t_vb SET b = 0x01020304FF WHERE id = 1")
			require.Equal(t, []byte{0x01, 0x02, 0x03, 0x04, 0xFF}, querySingleBytes(t, ctx, conn, "SELECT b FROM t_vb WHERE id = 1"))
			_, err = conn.ExecContext(ctx, "UPDATE t_vb SET b = 0x0102030599 WHERE id = 1")
			requireMySQLCode(t, err, 1062, "VARBINARY colliding prefix UPDATE")
			exec(t, "UPDATE t_vb SET b = 0x9988776655 WHERE id = 1")
			exec(t, "INSERT INTO t_vb VALUES (32, 0x01020304EE, 320)")
			exec(t, "UPDATE t_vb SET b = NULL WHERE id = 32")
			exec(t, "INSERT INTO t_vb VALUES (33, 0x01020304DD, 330)")
			exec(t, "UPDATE t_vb SET b = 0x5566778899 WHERE id = 30")
			_, err = conn.ExecContext(ctx, "UPDATE t_vb SET b = 0x55667788AA WHERE id = 31")
			requireMySQLCode(t, err, 1062, "VARBINARY NULL->colliding prefix UPDATE")

			// DELETE cleans up index entry (verified via re-insert).
			exec(t, "DELETE FROM t_vb WHERE id = 10")
			exec(t, "INSERT INTO t_vb VALUES (34, 0xFFFE8001CC, 340)")

			// INSERT ... ON DUPLICATE KEY UPDATE on colliding prefix.
			exec(t, "INSERT INTO t_vb VALUES (35, 0xFFFE8001DD, 350) ON DUPLICATE KEY UPDATE v = 999")
			var v34 int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM t_vb WHERE id = 34").Scan(&v34))
			require.Equal(t, 999, v34)

			// REPLACE INTO on colliding prefix replaces row and cleans old entry.
			exec(t, "REPLACE INTO t_vb VALUES (36, 0xFFFE8001EE, 360)")
			require.Equal(t, []int{36}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb WHERE id IN (34, 36) ORDER BY id"))
			require.Equal(t, []byte{0xFF, 0xFE, 0x80, 0x01, 0xEE}, querySingleBytes(t, ctx, conn, "SELECT b FROM t_vb WHERE id = 36"))

			// SELECT WHERE = / IN / ORDER BY exact match only (no false match on shared prefix).
			require.Equal(t, []int{36}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb WHERE b = 0xFFFE8001EE"))
			require.Empty(t, queryIntList(t, ctx, conn, "SELECT id FROM t_vb WHERE b = 0xFFFE8001AA"))
			require.Equal(t, []int{12, 36}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb WHERE b IN (0xFFFE8001EE, 0xFFFE8002AA, 0xFFFE8001AA) ORDER BY id"))
			require.Equal(t, []int{23, 20, 21}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb WHERE id IN (20, 21, 23) ORDER BY b ASC"))

			// SHOW CREATE TABLE / SHOW INDEX / STATISTICS metadata.
			var tbl, createSQL string
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE t_vb").Scan(&tbl, &createSQL))
			require.Contains(t, createSQL, "UNIQUE KEY `uq_b` (`b`(4))")
			assertSubPartMetadata(t, ctx, conn, "t_vb", "uq_b", "b", 4)
		})

		t.Run("VarbinaryCompositeUniqueAndSecondaryPrefix", func(t *testing.T) {
			exec(t, "CREATE TABLE t_vb_comp (id INT PRIMARY KEY, k INT, b VARBINARY(40), v INT, UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)), KEY idx_kb (k, b(4)))")

			exec(t, "INSERT INTO t_vb_comp VALUES (1, 10, 0xFFFE8001AA, 1), (2, 20, 0xFFFE8001BB, 2)")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_vb_comp VALUES (3, 10, 0xFFFE8001CC, 3)")
			requireMySQLCode(t, err, 1062, "VARBINARY composite unique prefix collision")

			// Intra-batch composite collision -> 1062 and 0 rows inserted.
			_, err = conn.ExecContext(ctx, "INSERT INTO t_vb_comp VALUES (4, 30, 0xC3A90102AA, 4), (5, 30, 0xC3A90102BB, 5)")
			requireMySQLCode(t, err, 1062, "VARBINARY composite intra-batch collision")
			require.Empty(t, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp WHERE id IN (4, 5)"))

			// Composite NULLs allowed multiple times.
			exec(t, "INSERT INTO t_vb_comp VALUES (6, 10, NULL, 6), (7, 10, NULL, 7)")

			// Suffix UPDATE succeeds; colliding UPDATE fails; ODKU & REPLACE work cleanly.
			exec(t, "UPDATE t_vb_comp SET b = 0xFFFE8001DD WHERE id = 1")
			_, err = conn.ExecContext(ctx, "UPDATE t_vb_comp SET k = 20 WHERE id = 1")
			requireMySQLCode(t, err, 1062, "VARBINARY composite colliding UPDATE")
			exec(t, "INSERT INTO t_vb_comp VALUES (8, 10, 0xFFFE8001EE, 8) ON DUPLICATE KEY UPDATE v = 88")
			var v1 int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM t_vb_comp WHERE id = 1").Scan(&v1))
			require.Equal(t, 88, v1)
			exec(t, "REPLACE INTO t_vb_comp VALUES (9, 10, 0xFFFE800199, 9)")
			require.Equal(t, []int{9}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp WHERE id IN (1, 9)"))

			// Secondary index lookup (including FORCE INDEX) & DELETE must distinguish rows sharing the same 4-byte prefix.
			require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp WHERE b = 0xFFFE8001BB"))
			require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp FORCE INDEX (idx_b) WHERE b = 0xFFFE8001BB"))
			require.Equal(t, []int{9}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp WHERE k = 10 AND b = 0xFFFE800199"))
			require.Equal(t, []int{9}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp FORCE INDEX (idx_kb) WHERE k = 10 AND b = 0xFFFE800199"))
			require.Equal(t, []int{2, 9}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp WHERE b IN (0xFFFE8001BB, 0xFFFE800199) ORDER BY id"))
			exec(t, "DELETE FROM t_vb_comp WHERE id = 9")
			require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "SELECT id FROM t_vb_comp WHERE b = 0xFFFE8001BB"))
			exec(t, "INSERT INTO t_vb_comp VALUES (10, 10, 0xFFFE8001AA, 10)")

			assertSubPartMetadata(t, ctx, conn, "t_vb_comp", "uq_kb", "b", 4)
			assertSubPartMetadata(t, ctx, conn, "t_vb_comp", "idx_b", "b", 4)
			assertSubPartMetadata(t, ctx, conn, "t_vb_comp", "idx_kb", "b", 4)
		})

		t.Run("BinaryFixedZeroPaddingPrefix", func(t *testing.T) {
			exec(t, "CREATE TABLE t_bin (id INT PRIMARY KEY, k INT, b BINARY(10), v INT, UNIQUE KEY uq_b (b(4)), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)), KEY idx_kb (k, b(4)))")

			// BINARY(10) zero-pads 0x0102 -> 0x01020000000000000000, so prefix b(4) is 0x01020000.
			exec(t, "INSERT INTO t_bin VALUES (1, 10, 0x0102, 10)")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_bin VALUES (2, 20, 0x0102000099, 20)")
			requireMySQLCode(t, err, 1062, "BINARY(10) zero-padded prefix collision")
			exec(t, "INSERT INTO t_bin VALUES (3, 10, 0x01020001, 30)")

			// Arbitrary invalid UTF-8 bytes on BINARY(10).
			exec(t, "INSERT INTO t_bin VALUES (4, 10, 0xFFFE8001AA, 40)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_bin VALUES (5, 20, 0xFFFE8001BB, 50)")
			requireMySQLCode(t, err, 1062, "BINARY(10) invalid-UTF8 prefix collision")
			exec(t, "INSERT INTO t_bin VALUES (6, 20, 0xFEFF8001AA, 60)")

			// NULLs, UPDATE, DELETE + re-insert, ODKU, REPLACE, SELECT.
			exec(t, "INSERT INTO t_bin VALUES (7, 10, NULL, 70), (8, 10, NULL, 80)")
			exec(t, "UPDATE t_bin SET b = 0xFFFE8001CC WHERE id = 4")
			exec(t, "INSERT INTO t_bin VALUES (9, 99, 0xFFFE8001DD, 90) ON DUPLICATE KEY UPDATE v = 444")
			var v4 int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM t_bin WHERE id = 4").Scan(&v4))
			require.Equal(t, 444, v4)
			exec(t, "REPLACE INTO t_bin VALUES (10, 10, 0xFFFE8001EE, 100)")
			require.Equal(t, []int{10}, queryIntList(t, ctx, conn, "SELECT id FROM t_bin WHERE id IN (4, 10)"))
			exec(t, "DELETE FROM t_bin WHERE id = 10")
			exec(t, "INSERT INTO t_bin VALUES (11, 10, 0xFFFE8001FF, 110)")
			require.Equal(t, []int{1}, queryIntList(t, ctx, conn, "SELECT id FROM t_bin WHERE b = 0x01020000000000000000"))

			var tbl, createSQL string
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE t_bin").Scan(&tbl, &createSQL))
			require.Contains(t, createSQL, "UNIQUE KEY `uq_b` (`b`(4))")
			assertSubPartMetadata(t, ctx, conn, "t_bin", "uq_b", "b", 4)
			assertSubPartMetadata(t, ctx, conn, "t_bin", "uq_kb", "b", 4)

			// PK-only secondary prefix index on BINARY(10), including multiple distinct
			// rows sharing the exact same 4-byte prefix.
			exec(t, "CREATE TABLE t_bin_pk (b BINARY(10) PRIMARY KEY, v INT, KEY idx_b (b(4)))")
			exec(t, "INSERT INTO t_bin_pk VALUES (0x01020304AA, 1), (0x01020304BB, 2), (0xFFFE8001AA, 3), (0xFFFE8001BB, 4), (0x01020305CC, 5)")
			exec(t, "UPDATE t_bin_pk SET v = 11 WHERE b = 0x01020304AA0000000000")
			require.Equal(t, []int{11}, queryIntList(t, ctx, conn, "SELECT v FROM t_bin_pk WHERE b = 0x01020304AA0000000000"))
			require.Equal(t, []int{2}, queryIntList(t, ctx, conn, "SELECT v FROM t_bin_pk WHERE b = 0x01020304BB0000000000"))
			exec(t, "DELETE FROM t_bin_pk WHERE b = 0x01020304AA0000000000")
			exec(t, "DELETE FROM t_bin_pk WHERE b = 0xFFFE8001AA0000000000")
			require.Equal(t, []int{2, 4, 5}, queryIntList(t, ctx, conn, "SELECT v FROM t_bin_pk ORDER BY v"))
			exec(t, "INSERT INTO t_bin_pk VALUES (0x01020304AA, 101)")
			require.Equal(t, []int{2, 4, 5, 101}, queryIntList(t, ctx, conn, "SELECT v FROM t_bin_pk ORDER BY v"))
		})

		t.Run("InternalBinaryPrefixFunctionBlockedInUserSQL", func(t *testing.T) {
			exec(t, "CREATE TABLE t_adm_e2e (id INT PRIMARY KEY, b VARBINARY(40))")
			exec(t, "INSERT INTO t_adm_e2e VALUES (1, 0xFFFE8001AA), (2, 0xFEFF8101BB)")

			for _, tc := range []struct {
				name string
				sql  string
			}{
				{"select_literal", "SELECT _index_binary_prefix(0x0102030405, 4)"},
				{"select_col", "SELECT _index_binary_prefix(b, 4) FROM t_adm_e2e"},
				{"where_clause", "SELECT id FROM t_adm_e2e WHERE _index_binary_prefix(b, 4) = 0xFFFE8001"},
				{"create_view", "CREATE VIEW v_bad_bin_prefix AS SELECT _index_binary_prefix(b, 4) AS p FROM t_adm_e2e"},
				{"generated_col", "CREATE TABLE t_bad_gen (id INT PRIMARY KEY, b VARBINARY(40), g VARBINARY(40) GENERATED ALWAYS AS (_index_binary_prefix(b, 4)) STORED)"},
				{"check_constraint", "CREATE TABLE t_bad_chk (id INT PRIMARY KEY, b VARBINARY(40), CHECK (_index_binary_prefix(b, 4) = 0x01))"},
				{"default_expr", "CREATE TABLE t_bad_def (id INT PRIMARY KEY, b VARBINARY(40) DEFAULT (_index_binary_prefix(0x010203, 2)))"},
				{"prepare_stmt", "PREPARE stmt_bad_bin_prefix FROM 'SELECT _index_binary_prefix(0x010203, 2)'"},
			} {
				_, err := conn.ExecContext(ctx, tc.sql)
				require.Error(t, err, "user SQL must reject internal _index_binary_prefix (%s): %s", tc.name, tc.sql)
			}

			// Authorized internal backfill via ALTER TABLE ADD UNIQUE INDEX / CREATE INDEX continues to work.
			exec(t, "ALTER TABLE t_adm_e2e ADD UNIQUE INDEX uq_b (b(4))")
			exec(t, "CREATE INDEX idx_b ON t_adm_e2e (b(4))")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_adm_e2e VALUES (3, 0xFFFE8001CC)")
			requireMySQLCode(t, err, 1062, "backfilled unique binary prefix collision")
		})

		t.Run("BlobPrefixMaxVarBinaryWidthBoundary", func(t *testing.T) {
			for _, badDDL := range []string{
				"CREATE TABLE t_blob_over_uq (id INT PRIMARY KEY, b BLOB, UNIQUE KEY uq_b (b(65536)))",
				"CREATE TABLE t_blob_over_sk (id INT PRIMARY KEY, b BLOB, KEY idx_b (b(65536)))",
				"CREATE TABLE t_vb_over_uq (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(65536)))",
				"CREATE TABLE t_bin_over_uq (id INT PRIMARY KEY, b BINARY(10), UNIQUE KEY uq_b (b(65536)))",
			} {
				_, err := conn.ExecContext(ctx, badDDL)
				require.Error(t, err, "DDL must reject prefix length > 65535: %s", badDDL)
			}

			exec(t, "CREATE TABLE t_blob_65535 (id INT PRIMARY KEY, b BLOB, UNIQUE KEY uq_b (b(65535)))")
			row1 := make([]byte, 70000)
			for i := range row1 {
				row1[i] = byte(0x80 + (i % 127))
			}
			row2 := append([]byte(nil), row1...)
			row2[65535] ^= 0xFF // differs only AFTER byte 65535 -> must collide on b(65535)
			row3 := append([]byte(nil), row1...)
			row3[65534] ^= 0xFF // differs AT byte 65534 -> distinct 65535-byte prefix

			_, err := conn.ExecContext(ctx, "INSERT INTO t_blob_65535 VALUES (?, ?)", 1, row1)
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO t_blob_65535 VALUES (?, ?)", 2, row2)
			requireMySQLCode(t, err, 1062, "BLOB 65535-byte prefix collision")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_blob_65535 VALUES (?, ?)", 3, row3)
			require.NoError(t, err)

			exec(t, "DELETE FROM t_blob_65535 WHERE id = 1")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_blob_65535 VALUES (?, ?)", 2, row2)
			require.NoError(t, err)

			exec(t, "ALTER TABLE t_blob_65535 ADD INDEX idx_b (b(65535))")
			_, err = conn.ExecContext(ctx, "ALTER TABLE t_blob_65535 ADD INDEX idx_bad (b(65536))")
			require.Error(t, err, "ALTER ADD INDEX must reject prefix length > 65535")
			assertSubPartMetadata(t, ctx, conn, "t_blob_65535", "uq_b", "b", 65535)
			assertSubPartMetadata(t, ctx, conn, "t_blob_65535", "idx_b", "b", 65535)
		})

		t.Run("BytesV1CatalogMetadataAlterCopyAndPartitionedTable", func(t *testing.T) {
			exec(t, "CREATE TABLE t_v1_meta (id INT PRIMARY KEY, k INT, b VARBINARY(40), UNIQUE KEY uq_b (b(4)), KEY idx_kb (k, b(4)))")
			exec(t, "INSERT INTO t_v1_meta VALUES (1, 10, 0xFFFE8001AA), (2, 20, 0xFEFF8101BB)")

			// Persisted catalog metadata carries binary_prefix_encoding=bytes_v1, while SHOW CREATE TABLE stays clean.
			var algoParams string
			require.NoError(t, conn.QueryRowContext(
				ctx,
				`SELECT i.algo_params FROM mo_catalog.mo_indexes i
				 JOIN mo_catalog.mo_tables t ON i.table_id = t.rel_id
				 WHERE t.reldatabase = DATABASE() AND t.relname = 't_v1_meta' AND i.name = 'uq_b'`,
			).Scan(&algoParams))
			require.Contains(t, algoParams, `"binary_prefix_encoding":"bytes_v1"`)

			var tbl, createSQL string
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE t_v1_meta").Scan(&tbl, &createSQL))
			require.NotContains(t, createSQL, "binary_prefix_encoding")

			// ALTER TABLE ... ALGORITHM=COPY preserves bytes_v1 encoding and enforces uniqueness.
			exec(t, "ALTER TABLE t_v1_meta ADD COLUMN extra INT DEFAULT 7, ALGORITHM=COPY")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_v1_meta VALUES (3, 30, 0xFFFE8001CC, 9)")
			requireMySQLCode(t, err, 1062, "post-ALTER COPY unique binary prefix collision")
			require.Equal(t, []int{1, 2}, queryIntList(t, ctx, conn, "SELECT id FROM t_v1_meta WHERE extra = 7 ORDER BY id"))

			// Partitioned table with binary prefix index passes partition metadata validation, DML, and repartitioning.
			exec(t, "CREATE TABLE t_part_bin (id INT, k INT, b VARBINARY(40), PRIMARY KEY (id, k), UNIQUE KEY uq_k_b (k, b(4)), KEY idx_b (b(4))) PARTITION BY HASH(k) PARTITIONS 2")
			exec(t, "INSERT INTO t_part_bin VALUES (1, 10, 0xFFFE8001AA), (2, 10, 0xFEFF8101BB)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_part_bin VALUES (3, 10, 0xFFFE8001CC)")
			requireMySQLCode(t, err, 1062, "partitioned binary prefix collision")
			exec(t, "DELETE FROM t_part_bin WHERE id = 1 AND k = 10")
			exec(t, "INSERT INTO t_part_bin VALUES (4, 10, 0xFFFE8001DD)")
			require.Equal(t, []int{2, 4}, queryIntList(t, ctx, conn, "SELECT id FROM t_part_bin ORDER BY id"))
		})

		t.Run("LegacyUnmarkedCompositeIndexAndAlterCopyUpgrade", func(t *testing.T) {
			exec(t, "CREATE TABLE t_leg_e2e (id INT PRIMARY KEY, k INT, b VARBINARY(40), UNIQUE KEY uq_kb (k, b(4)))")

			var tblID uint64
			require.NoError(t, conn.QueryRowContext(
				ctx,
				"SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase = DATABASE() AND relname = 't_leg_e2e'",
			).Scan(&tblID))

			// Simulate a pre-upgrade 4.2-dev index definition (unmarked algo_params without binary_prefix_encoding)
			// in both mo_indexes and the relation's persisted ConstraintDef, matching how catalog DDL updates index metadata.
			svc := cn.RawService().(cnservice.Service)
			txnCtx, cancel := context.WithTimeout(defines.AttachAccountId(ctx, 0), time.Minute)
			defer cancel()
			require.NoError(t, svc.GetSQLExecutor().ExecTxn(txnCtx, func(txn executor.TxnExecutor) error {
				res, err := txn.Exec(
					fmt.Sprintf(
						`UPDATE mo_catalog.mo_indexes SET algo_params = '{"prefix_lengths":"b:4"}' WHERE table_id = %d AND name = 'uq_kb'`,
						tblID,
					),
					executor.StatementOption{},
				)
				if err != nil {
					return err
				}
				res.Close()

				dbHandle, err := svc.GetEngine().Database(txnCtx, "varbinary_prefix_idx_test", txn.Txn())
				if err != nil {
					return err
				}
				rel, err := dbHandle.Relation(txnCtx, "t_leg_e2e", nil)
				if err != nil {
					return err
				}
				def := rel.CopyTableDef(txnCtx)
				for _, idx := range def.Indexes {
					if idx.IndexName == "uq_kb" {
						idx.IndexAlgoParams = `{"prefix_lengths":"b:4"}`
					}
				}
				newCt := engine.PlanDefToCstrDef(def)
				ctBytes, err := newCt.MarshalBinary()
				if err != nil {
					return err
				}
				return rel.AlterTable(txnCtx, newCt, []*api.AlterTableReq{
					api.NewUpdateConstraintReq(rel.GetDBID(txnCtx), rel.GetTableID(txnCtx), string(ctBytes)),
				})
			}, executor.Options{}.WithWaitCommittedLogApplied()))

			// Under legacy rune-based substring(b, 1, 4), 0xC3A9010241 ('é\x01\x02A') and 0xC3A9010242 ('é\x01\x02B')
			// are 4 distinct runes (5 bytes each) and coexist in the pre-upgrade composite unique index.
			exec(t, "INSERT INTO t_leg_e2e VALUES (1, 10, 0xC3A9010241)")
			exec(t, "INSERT INTO t_leg_e2e VALUES (2, 10, 0xC3A9010242)")
			exec(t, "UPDATE t_leg_e2e SET b = 0xC3A901024199 WHERE id = 1")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_leg_e2e VALUES (3, 10, 0xC3A901024188)")
			requireMySQLCode(t, err, 1062, "legacy 4-rune composite prefix collision")

			// ALTER TABLE ... ALGORITHM=COPY MUST NOT clone the legacy hidden index or skip unique dedup:
			// rebuilding onto bytes_v1 must detect the 4-byte collision (0xC3A90102) and reject with 1062.
			_, err = conn.ExecContext(ctx, "ALTER TABLE t_leg_e2e ADD COLUMN extra INT DEFAULT 1, ALGORITHM=COPY")
			requireMySQLCode(t, err, 1062, "ALTER COPY rebuild must catch 4-byte collision under bytes_v1")

			// Deleting row 2 uses legacy key bytes cleanly; subsequent ALTER COPY rebuilds and upgrades to bytes_v1.
			exec(t, "DELETE FROM t_leg_e2e WHERE id = 2")
			exec(t, "ALTER TABLE t_leg_e2e ADD COLUMN extra INT DEFAULT 1, ALGORITHM=COPY")

			var upgradedParams string
			require.NoError(t, conn.QueryRowContext(
				ctx,
				`SELECT i.algo_params FROM mo_catalog.mo_indexes i
				 JOIN mo_catalog.mo_tables t ON i.table_id = t.rel_id
				 WHERE t.reldatabase = DATABASE() AND t.relname = 't_leg_e2e' AND i.name = 'uq_kb'`,
			).Scan(&upgradedParams))
			require.Contains(t, upgradedParams, `"binary_prefix_encoding":"bytes_v1"`)

			// Post-upgrade table now enforces exact 4-byte bytes_v1 uniqueness and cleans rebuilt keys on DELETE.
			_, err = conn.ExecContext(ctx, "INSERT INTO t_leg_e2e VALUES (4, 10, 0xC3A9010243, 2)")
			requireMySQLCode(t, err, 1062, "post-upgrade bytes_v1 4-byte prefix collision")
			exec(t, "DELETE FROM t_leg_e2e WHERE id = 1")
			exec(t, "INSERT INTO t_leg_e2e VALUES (5, 10, 0xC3A9010243, 2)")
			require.Equal(t, []int{5}, queryIntList(t, ctx, conn, "SELECT id FROM t_leg_e2e ORDER BY id"))
		})

		t.Run("BlobUniqueAndSecondaryPrefix", func(t *testing.T) {
			exec(t, "CREATE TABLE t_blob (id INT PRIMARY KEY, k INT, b BLOB, v INT, UNIQUE KEY uq_b (b(4)), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)), KEY idx_kb (k, b(4)))")

			// Invalid UTF-8 raw bytes: distinct prefixes MUST NOT falsely collide into U+FFFD!
			exec(t, "INSERT INTO t_blob VALUES (1, 10, 0xFFFE8001AA, 10)")
			exec(t, "INSERT INTO t_blob VALUES (2, 10, 0xFEFF8101BB, 20)")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_blob VALUES (3, 20, 0xFFFE8001CC, 30)")
			requireMySQLCode(t, err, 1062, "BLOB invalid-UTF8 4-byte prefix collision")

			// Valid multibyte UTF-8 in BLOB: must slice by 4 BYTES, not 4 runes!
			exec(t, "INSERT INTO t_blob VALUES (4, 10, 0xC3A90102AA, 40)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_blob VALUES (5, 20, 0xC3A90102BB, 50)")
			requireMySQLCode(t, err, 1062, "BLOB multibyte-UTF8 4-byte prefix collision")
			exec(t, "INSERT INTO t_blob VALUES (6, 20, 0xC3A90103AA, 60)")

			// Short binary values distinct from zero-extended values; multiple NULLs allowed.
			exec(t, "INSERT INTO t_blob VALUES (7, 10, 0x0102, 70), (8, 10, 0x01020000, 80), (9, 10, NULL, 90), (10, 10, NULL, 100)")

			// UPDATE, ODKU, REPLACE, DELETE + re-insert, SELECT.
			exec(t, "UPDATE t_blob SET b = 0xFFFE8001DD WHERE id = 1")
			exec(t, "INSERT INTO t_blob VALUES (11, 99, 0xFFFE8001EE, 110) ON DUPLICATE KEY UPDATE v = 111")
			var v1 int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM t_blob WHERE id = 1").Scan(&v1))
			require.Equal(t, 111, v1)
			exec(t, "REPLACE INTO t_blob VALUES (12, 10, 0xFFFE8001FF, 120)")
			exec(t, "DELETE FROM t_blob WHERE id = 12")
			exec(t, "INSERT INTO t_blob VALUES (13, 10, 0xFFFE800100, 130)")
			require.Equal(t, []int{13}, queryIntList(t, ctx, conn, "SELECT id FROM t_blob WHERE b = 0xFFFE800100"))
			require.Empty(t, queryIntList(t, ctx, conn, "SELECT id FROM t_blob WHERE b = 0xFFFE8001FF"))
			assertSubPartMetadata(t, ctx, conn, "t_blob", "uq_b", "b", 4)
		})

		t.Run("AlterAddIndexAndCreateIndexBinaryPrefix", func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				tbl     string
				colType string
			}{
				{"varbinary", "t_alt_vb", "VARBINARY(40)"},
				{"binary", "t_alt_bin", "BINARY(10)"},
				{"blob", "t_alt_blob", "BLOB"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					exec(t, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, k INT, b %s)", tc.tbl, tc.colType))
					exec(t, fmt.Sprintf("INSERT INTO %s VALUES (1, 10, 0xFFFE8001AA), (2, 10, 0xFFFE8001BB), (3, 20, 0xFEFF8101CC), (4, 10, 0xC3A90102AA), (5, 20, 0xC3A90102BB), (6, 10, NULL), (7, 10, NULL)", tc.tbl))

					// Colliding invalid-UTF8 rows -> ALTER ADD UNIQUE INDEX must reject 1062.
					_, err := conn.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD UNIQUE INDEX uq_b (b(4))", tc.tbl))
					requireMySQLCode(t, err, 1062, tc.name+" ALTER ADD UNIQUE INDEX invalid-UTF8 collision")

					// Remove row 2; valid-UTF8 4-byte collision between rows 4 and 5 must still reject 1062.
					exec(t, fmt.Sprintf("DELETE FROM %s WHERE id = 2", tc.tbl))
					_, err = conn.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD UNIQUE INDEX uq_b (b(4))", tc.tbl))
					requireMySQLCode(t, err, 1062, tc.name+" ALTER ADD UNIQUE INDEX multibyte-UTF8 4-byte collision")

					// Remove row 5; remaining rows (including two distinct invalid-UTF8 prefixes 1 and 3) must succeed.
					exec(t, fmt.Sprintf("DELETE FROM %s WHERE id = 5", tc.tbl))
					exec(t, fmt.Sprintf("ALTER TABLE %s ADD UNIQUE INDEX uq_b (b(4))", tc.tbl))

					// Future INSERT colliding with backfilled row 1 must reject 1062.
					_, err = conn.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (8, 30, 0xFFFE8001DD)", tc.tbl))
					requireMySQLCode(t, err, 1062, tc.name+" INSERT colliding with backfilled unique prefix")

					// DELETE backfilled row 1 must remove its backfilled index key so re-insert succeeds!
					exec(t, fmt.Sprintf("DELETE FROM %s WHERE id = 1", tc.tbl))
					exec(t, fmt.Sprintf("INSERT INTO %s VALUES (9, 10, 0xFFFE8001EE)", tc.tbl))

					// Composite ALTER ADD UNIQUE INDEX + non-unique CREATE INDEX.
					exec(t, fmt.Sprintf("ALTER TABLE %s ADD UNIQUE INDEX uq_kb (k, b(4))", tc.tbl))
					_, err = conn.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (10, 10, 0xFFFE8001FF)", tc.tbl))
					requireMySQLCode(t, err, 1062, tc.name+" INSERT colliding with backfilled composite unique prefix")
					exec(t, fmt.Sprintf("CREATE INDEX idx_b ON %s (b(4))", tc.tbl))
					exec(t, fmt.Sprintf("DELETE FROM %s WHERE id = 9", tc.tbl))
					exec(t, fmt.Sprintf("INSERT INTO %s VALUES (11, 10, 0xFFFE800199)", tc.tbl))

					assertSubPartMetadata(t, ctx, conn, tc.tbl, "uq_b", "b", 4)
					assertSubPartMetadata(t, ctx, conn, tc.tbl, "uq_kb", "b", 4)
					assertSubPartMetadata(t, ctx, conn, tc.tbl, "idx_b", "b", 4)
				})
			}
		})

		queryAlgoParams := func(t *testing.T, tblName, idxName string) string {
			t.Helper()
			var params string
			require.NoError(t, conn.QueryRowContext(
				ctx,
				`SELECT i.algo_params FROM mo_catalog.mo_indexes i
				 JOIN mo_catalog.mo_tables t ON i.table_id = t.rel_id
				 WHERE t.reldatabase = DATABASE() AND t.relname = ? AND i.name = ?`,
				tblName, idxName,
			).Scan(&params))
			return params
		}

		queryPartitionTables := func(t *testing.T, rootTbl string) []string {
			t.Helper()
			rows, err := conn.QueryContext(
				ctx,
				`SELECT p.partition_table_name
				 FROM mo_catalog.mo_partition_tables p
				 JOIN mo_catalog.mo_tables t ON p.primary_table_id = t.rel_id
				 WHERE t.reldatabase = DATABASE() AND t.relname = ?
				 ORDER BY p.partition_ordinal_position`,
				rootTbl,
			)
			require.NoError(t, err)
			defer rows.Close()
			var names []string
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				names = append(names, name)
			}
			require.NoError(t, rows.Err())
			return names
		}

		assertShowCreateClean := func(t *testing.T, tblName string) {
			t.Helper()
			var name, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+tblName).Scan(&name, &ddl))
			require.NotContains(t, ddl, "binary_prefix_encoding")
		}

		downgradeIndexesToLegacy := func(t *testing.T, tblNames []string, idxNames []string) {
			t.Helper()
			idxSet := make(map[string]bool, len(idxNames))
			for _, name := range idxNames {
				idxSet[name] = true
			}
			tblIDs := make(map[string]uint64, len(tblNames))
			for _, tblName := range tblNames {
				var tblID uint64
				require.NoError(t, conn.QueryRowContext(
					ctx,
					`SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase = DATABASE() AND relname = ?`,
					tblName,
				).Scan(&tblID))
				tblIDs[tblName] = tblID
			}
			svc := cn.RawService().(cnservice.Service)
			txnCtx, cancel := context.WithTimeout(defines.AttachAccountId(ctx, 0), time.Minute)
			defer cancel()
			require.NoError(t, svc.GetSQLExecutor().ExecTxn(txnCtx, func(txn executor.TxnExecutor) error {
				dbHandle, err := svc.GetEngine().Database(txnCtx, "varbinary_prefix_idx_test", txn.Txn())
				if err != nil {
					return err
				}
				for _, tblName := range tblNames {
					for _, idxName := range idxNames {
						res, err := txn.Exec(
							fmt.Sprintf(
								`UPDATE mo_catalog.mo_indexes SET algo_params = '{"prefix_lengths":"b:4"}' WHERE table_id = %d AND name = '%s'`,
								tblIDs[tblName], idxName,
							),
							executor.StatementOption{},
						)
						if err != nil {
							return err
						}
						res.Close()
					}
					rel, err := dbHandle.Relation(txnCtx, tblName, nil)
					if err != nil {
						return err
					}
					def := rel.CopyTableDef(txnCtx)
					for _, idx := range def.Indexes {
						if idxSet[idx.IndexName] {
							idx.IndexAlgoParams = `{"prefix_lengths":"b:4"}`
						}
					}
					newCt := engine.PlanDefToCstrDef(def)
					ctBytes, err := newCt.MarshalBinary()
					if err != nil {
						return err
					}
					if err := rel.AlterTable(txnCtx, newCt, []*api.AlterTableReq{
						api.NewUpdateConstraintReq(rel.GetDBID(txnCtx), rel.GetTableID(txnCtx), string(ctBytes)),
					}); err != nil {
						return err
					}
				}
				return nil
			}, executor.Options{}.WithWaitCommittedLogApplied()))
		}

		t.Run("LegacyPhysicalCloneAndSnapshotRestore", func(t *testing.T) {
			// 1. Non-partitioned legacy source -> live CLONE, named SNAPSHOT CLONE, and empty LIKE control.
			exec(t, "CREATE TABLE t_clone_leg_src (id INT PRIMARY KEY, k INT, b VARBINARY(40), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)))")
			downgradeIndexesToLegacy(t, []string{"t_clone_leg_src"}, []string{"uq_kb", "idx_b"})

			// Populate rune-distinct / 4-byte-colliding rows under legacy substring semantics.
			exec(t, "INSERT INTO t_clone_leg_src VALUES (1, 10, 0xC3A9010241), (2, 10, 0xC3A9010242)")
			exec(t, "CREATE SNAPSHOT sp_sqld08_leg_clone FOR TABLE varbinary_prefix_idx_test t_clone_leg_src")
			defer func() {
				_, _ = conn.ExecContext(ctx, "DROP SNAPSHOT IF EXISTS sp_sqld08_leg_clone")
			}()

			exec(t, "CREATE TABLE t_clone_leg_dst CLONE t_clone_leg_src")
			exec(t, "CREATE TABLE t_clone_leg_snap CLONE t_clone_leg_src {SNAPSHOT = 'sp_sqld08_leg_clone'}")
			exec(t, "CREATE TABLE t_clone_leg_like LIKE t_clone_leg_src")

			for _, dst := range []string{"t_clone_leg_dst", "t_clone_leg_snap"} {
				assertShowCreateClean(t, dst)
				require.NotContains(t, queryAlgoParams(t, dst, "uq_kb"), "bytes_v1", dst)
				require.NotContains(t, queryAlgoParams(t, dst, "idx_b"), "bytes_v1", dst)
				require.Equal(t, []int{1, 2}, queryIntList(t, ctx, conn, "SELECT id FROM "+dst+" ORDER BY id"))

				// Cloned legacy table preserves legacy uniqueness, UPDATE, DELETE, and clean ALTER COPY upgrade.
				_, err := conn.ExecContext(ctx, "INSERT INTO "+dst+" VALUES (3, 10, 0xC3A901024188)")
				requireMySQLCode(t, err, 1062, dst+" legacy 4-rune collision")
				exec(t, "UPDATE "+dst+" SET b = 0xC3A901024199 WHERE id = 1")
				_, err = conn.ExecContext(ctx, "ALTER TABLE "+dst+" ADD COLUMN extra INT DEFAULT 1, ALGORITHM=COPY")
				requireMySQLCode(t, err, 1062, dst+" ALTER COPY rebuild must catch 4-byte collision")
				exec(t, "DELETE FROM "+dst+" WHERE id = 2")
				exec(t, "ALTER TABLE "+dst+" ADD COLUMN extra INT DEFAULT 1, ALGORITHM=COPY")
				require.Contains(t, queryAlgoParams(t, dst, "uq_kb"), `"binary_prefix_encoding":"bytes_v1"`)
				_, err = conn.ExecContext(ctx, "INSERT INTO "+dst+" VALUES (4, 10, 0xC3A9010243, 2)")
				requireMySQLCode(t, err, 1062, dst+" post-upgrade bytes_v1 4-byte collision")
				exec(t, "DELETE FROM "+dst+" WHERE id = 1")
				exec(t, "INSERT INTO "+dst+" VALUES (5, 10, 0xC3A9010243, 2)")
				require.Equal(t, []int{5}, queryIntList(t, ctx, conn, "SELECT id FROM "+dst+" ORDER BY id"))
			}

			// Empty CREATE TABLE ... LIKE MUST stamp fresh bytes_v1 and enforce exact 4-byte uniqueness.
			assertShowCreateClean(t, "t_clone_leg_like")
			require.Contains(t, queryAlgoParams(t, "t_clone_leg_like", "uq_kb"), `"binary_prefix_encoding":"bytes_v1"`)
			exec(t, "INSERT INTO t_clone_leg_like VALUES (1, 10, 0xC3A9010241)")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_clone_leg_like VALUES (2, 10, 0xC3A9010242)")
			requireMySQLCode(t, err, 1062, "empty LIKE must enforce bytes_v1 4-byte uniqueness")

			// 2. Partitioned legacy source -> physical CLONE preserves legacy representation on root and every child.
			exec(t, "CREATE TABLE t_clone_leg_part (id INT, k INT, b VARBINARY(40), PRIMARY KEY (id, k), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4))) PARTITION BY RANGE (k) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN (200))")
			srcParts := queryPartitionTables(t, "t_clone_leg_part")
			require.Len(t, srcParts, 2)
			downgradeIndexesToLegacy(t, append([]string{"t_clone_leg_part"}, srcParts...), []string{"uq_kb", "idx_b"})
			exec(t, "INSERT INTO t_clone_leg_part VALUES (1, 10, 0xC3A9010241), (2, 10, 0xC3A9010242), (3, 150, 0xC3A9010241)")

			exec(t, "CREATE TABLE t_clone_leg_part_dst CLONE t_clone_leg_part")
			assertShowCreateClean(t, "t_clone_leg_part_dst")
			dstParts := queryPartitionTables(t, "t_clone_leg_part_dst")
			require.Len(t, dstParts, 2)
			for _, tbl := range append([]string{"t_clone_leg_part_dst"}, dstParts...) {
				require.NotContains(t, queryAlgoParams(t, tbl, "uq_kb"), "bytes_v1", tbl)
				require.NotContains(t, queryAlgoParams(t, tbl, "idx_b"), "bytes_v1", tbl)
			}
			require.Equal(t, []int{1, 2, 3}, queryIntList(t, ctx, conn, "SELECT id FROM t_clone_leg_part_dst ORDER BY id"))
			_, err = conn.ExecContext(ctx, "INSERT INTO t_clone_leg_part_dst VALUES (4, 10, 0xC3A901024188)")
			requireMySQLCode(t, err, 1062, "cloned legacy partitioned table legacy collision")
			exec(t, "UPDATE t_clone_leg_part_dst SET b = 0xC3A901024199 WHERE id = 1 AND k = 10")
			exec(t, "DELETE FROM t_clone_leg_part_dst WHERE id = 2 AND k = 10")
			exec(t, "INSERT INTO t_clone_leg_part_dst VALUES (5, 10, 0xC3A9010242)")
			require.Equal(t, []int{1, 3, 5}, queryIntList(t, ctx, conn, "SELECT id FROM t_clone_leg_part_dst ORDER BY id"))

			// 3. Fresh bytes_v1 physical CLONE controls (non-partitioned and partitioned).
			exec(t, "CREATE TABLE t_clone_v1_src (id INT PRIMARY KEY, k INT, b VARBINARY(40), UNIQUE KEY uq_kb (k, b(4)))")
			exec(t, "INSERT INTO t_clone_v1_src VALUES (1, 10, 0xC3A9010241)")
			exec(t, "CREATE TABLE t_clone_v1_dst CLONE t_clone_v1_src")
			require.Contains(t, queryAlgoParams(t, "t_clone_v1_dst", "uq_kb"), `"binary_prefix_encoding":"bytes_v1"`)
			_, err = conn.ExecContext(ctx, "INSERT INTO t_clone_v1_dst VALUES (2, 10, 0xC3A9010242)")
			requireMySQLCode(t, err, 1062, "cloned bytes_v1 table 4-byte collision")
			exec(t, "DELETE FROM t_clone_v1_dst WHERE id = 1")
			exec(t, "INSERT INTO t_clone_v1_dst VALUES (2, 10, 0xC3A9010242)")
		})

		t.Run("LegacyPartitionAddTruncateAndRedefineUpgrade", func(t *testing.T) {
			exec(t, "CREATE TABLE t_leg_part (id INT, k INT, b VARBINARY(40), PRIMARY KEY (id, k), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)), KEY idx_v1 (b(4))) PARTITION BY RANGE (k) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN (200))")
			initParts := queryPartitionTables(t, "t_leg_part")
			require.Len(t, initParts, 2)
			// Downgrade uq_kb & idx_b to legacy unmarked across root + p0 + p1 while keeping idx_v1 as bytes_v1.
			downgradeIndexesToLegacy(t, append([]string{"t_leg_part"}, initParts...), []string{"uq_kb", "idx_b"})

			exec(t, "INSERT INTO t_leg_part VALUES (1, 10, 0xC3A9010241), (2, 10, 0xC3A9010242), (3, 150, 0xC3A9010241)")

			// In-place ADD PARTITION MUST inherit root's per-index legacy representation (uq_kb/idx_b legacy, idx_v1 bytes_v1).
			exec(t, "ALTER TABLE t_leg_part ADD PARTITION (PARTITION p2 VALUES LESS THAN (300))")
			afterAddParts := queryPartitionTables(t, "t_leg_part")
			require.Len(t, afterAddParts, 3)
			for _, tbl := range append([]string{"t_leg_part"}, afterAddParts...) {
				require.NotContains(t, queryAlgoParams(t, tbl, "uq_kb"), "bytes_v1", tbl)
				require.NotContains(t, queryAlgoParams(t, tbl, "idx_b"), "bytes_v1", tbl)
				require.Contains(t, queryAlgoParams(t, tbl, "idx_v1"), `"binary_prefix_encoding":"bytes_v1"`, tbl)
			}

			// New partition p2 and retained partition p0 both obey root's legacy representation cleanly.
			exec(t, "INSERT INTO t_leg_part VALUES (4, 250, 0xC3A9010241), (5, 250, 0xC3A9010242)")
			_, err := conn.ExecContext(ctx, "INSERT INTO t_leg_part VALUES (6, 250, 0xC3A901024188)")
			requireMySQLCode(t, err, 1062, "new partition p2 legacy 4-rune collision")
			exec(t, "UPDATE t_leg_part SET b = 0xC3A901024199 WHERE id = 1 AND k = 10")
			exec(t, "UPDATE t_leg_part SET b = 0xC3A901024199 WHERE id = 4 AND k = 250")

			// In-place TRUNCATE PARTITION p1 MUST preserve legacy representation on recreated p1.
			exec(t, "ALTER TABLE t_leg_part TRUNCATE PARTITION p1")
			afterTruncParts := queryPartitionTables(t, "t_leg_part")
			require.Len(t, afterTruncParts, 3)
			for _, tbl := range append([]string{"t_leg_part"}, afterTruncParts...) {
				require.NotContains(t, queryAlgoParams(t, tbl, "uq_kb"), "bytes_v1", tbl)
				require.NotContains(t, queryAlgoParams(t, tbl, "idx_b"), "bytes_v1", tbl)
				require.Contains(t, queryAlgoParams(t, tbl, "idx_v1"), `"binary_prefix_encoding":"bytes_v1"`, tbl)
			}
			exec(t, "INSERT INTO t_leg_part VALUES (7, 150, 0xC3A9010241), (8, 150, 0xC3A9010242)")

			// Whole-table repartition replacement (Redefine) rebuilds via row-copy onto bytes_v1:
			// colliding 4-byte rows must reject 1062; once removed, Redefine upgrades root + all children to bytes_v1!
			_, err = conn.ExecContext(ctx, "ALTER TABLE t_leg_part PARTITION BY HASH(k) PARTITIONS 2")
			requireMySQLCode(t, err, 1062, "Redefine upgrade to bytes_v1 must catch 4-byte collisions")
			exec(t, "DELETE FROM t_leg_part WHERE id IN (2, 5, 8)")
			exec(t, "ALTER TABLE t_leg_part PARTITION BY HASH(k) PARTITIONS 2")
			redefParts := queryPartitionTables(t, "t_leg_part")
			require.Len(t, redefParts, 2)
			for _, tbl := range append([]string{"t_leg_part"}, redefParts...) {
				require.Contains(t, queryAlgoParams(t, tbl, "uq_kb"), `"binary_prefix_encoding":"bytes_v1"`, tbl)
				require.Contains(t, queryAlgoParams(t, tbl, "idx_b"), `"binary_prefix_encoding":"bytes_v1"`, tbl)
				require.Contains(t, queryAlgoParams(t, tbl, "idx_v1"), `"binary_prefix_encoding":"bytes_v1"`, tbl)
			}
			_, err = conn.ExecContext(ctx, "INSERT INTO t_leg_part VALUES (9, 10, 0xC3A9010243)")
			requireMySQLCode(t, err, 1062, "post-Redefine bytes_v1 4-byte collision")
			assertShowCreateClean(t, "t_leg_part")

			// Fresh bytes_v1 partitioned control: ADD PARTITION & TRUNCATE PARTITION keep bytes_v1 everywhere.
			exec(t, "CREATE TABLE t_v1_part (id INT, k INT, b VARBINARY(40), PRIMARY KEY (id, k), UNIQUE KEY uq_kb (k, b(4))) PARTITION BY RANGE (k) (PARTITION p0 VALUES LESS THAN (100))")
			exec(t, "INSERT INTO t_v1_part VALUES (1, 10, 0xC3A9010241)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_v1_part VALUES (2, 10, 0xC3A9010242)")
			requireMySQLCode(t, err, 1062, "fresh bytes_v1 partitioned table collision")
			exec(t, "ALTER TABLE t_v1_part ADD PARTITION (PARTITION p1 VALUES LESS THAN (200))")
			exec(t, "INSERT INTO t_v1_part VALUES (3, 150, 0xC3A9010241)")
			_, err = conn.ExecContext(ctx, "INSERT INTO t_v1_part VALUES (4, 150, 0xC3A9010242)")
			requireMySQLCode(t, err, 1062, "fresh bytes_v1 added partition collision")
			exec(t, "ALTER TABLE t_v1_part TRUNCATE PARTITION p1")
			for _, tbl := range append([]string{"t_v1_part"}, queryPartitionTables(t, "t_v1_part")...) {
				require.Contains(t, queryAlgoParams(t, tbl, "uq_kb"), `"binary_prefix_encoding":"bytes_v1"`, tbl)
			}
		})
	})
}
