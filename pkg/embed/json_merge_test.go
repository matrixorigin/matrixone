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
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestJSONMergeCompatAndWarnings(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		wantWarning := mysqlWarningRow{
			Level:   "Warning",
			Code:    int(moerr.ER_WARN_DEPRECATED_SYNTAX),
			Message: plan.JSONMergeDeprecatedWarning,
		}

		execSQL := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}

		showWarnings := func(t *testing.T) []mysqlWarningRow {
			t.Helper()
			rows, err := conn.QueryContext(ctx, "SHOW WARNINGS")
			require.NoError(t, err)
			defer rows.Close()
			out := make([]mysqlWarningRow, 0)
			for rows.Next() {
				var row mysqlWarningRow
				require.NoError(t, rows.Scan(&row.Level, &row.Code, &row.Message))
				out = append(out, row)
			}
			require.NoError(t, rows.Err())
			return out
		}

		assertDeprecatedWarnings := func(t *testing.T, count int) {
			t.Helper()
			got := showWarnings(t)
			want := make([]mysqlWarningRow, count)
			for i := range want {
				want[i] = wantWarning
			}
			require.Equal(t, want, got)

			var warnCount uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&warnCount))
			require.Equal(t, uint64(count), warnCount)
		}

		queryNullString := func(t *testing.T, query string) sql.NullString {
			t.Helper()
			var got sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&got), query)
			return got
		}

		const testDB = "json_merge_embed_test"
		execSQL(t, "DROP DATABASE IF EXISTS "+testDB)
		execSQL(t, "CREATE DATABASE "+testDB)
		execSQL(t, "USE "+testDB)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cleanupCancel()
			_, _ = conn.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+testDB)
		}()

		t.Run("merge_equivalence_and_controls", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				args string
				want sql.NullString
			}{
				{name: "arrays", args: `'[1,2]', '[true,false]'`, want: sql.NullString{String: `[1, 2, true, false]`, Valid: true}},
				{name: "objects_three_args", args: `'{"a":1}', '{"a":2}', '{"b":3}'`, want: sql.NullString{String: `{"a": [1, 2], "b": 3}`, Valid: true}},
				{name: "object_and_array_value", args: `'{"a":{"foo":"bar"}}', '{"a":["foo","bar"]}'`, want: sql.NullString{String: `{"a": [{"foo": "bar"}, "foo", "bar"]}`, Valid: true}},
				{name: "array_and_object_value", args: `'{"a":["foo","bar"]}', '{"a":{"foo":"bar"}}'`, want: sql.NullString{String: `{"a": ["foo", "bar", {"foo": "bar"}]}`, Valid: true}},
				{name: "scalars", args: `'1', 'true'`, want: sql.NullString{String: `[1, true]`, Valid: true}},
				{name: "json_null_literal", args: `'null', '1'`, want: sql.NullString{String: `[null, 1]`, Valid: true}},
				{name: "sql_null_arg", args: `'{"a":1}', NULL`, want: sql.NullString{Valid: false}},
				{name: "mixed_json_and_varchar", args: `CAST('{"a":1}' AS JSON), '{"a":2}'`, want: sql.NullString{String: `{"a": [1, 2]}`, Valid: true}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					gotMerge := queryNullString(t, "SELECT JSON_MERGE("+tc.args+")")
					require.Equal(t, tc.want, gotMerge)
					assertDeprecatedWarnings(t, 1)

					gotPreserve := queryNullString(t, "SELECT JSON_MERGE_PRESERVE("+tc.args+")")
					require.Equal(t, gotMerge, gotPreserve)
					assertDeprecatedWarnings(t, 0)
				})
			}

			// Control: JSON_MERGE_PATCH must also emit zero 1287 warnings.
			require.Equal(t, sql.NullString{String: `{"a": 2}`, Valid: true},
				queryNullString(t, `SELECT JSON_MERGE_PATCH('{"a":1}', '{"a":2}')`))
			assertDeprecatedWarnings(t, 0)
		})

		t.Run("case_insensitivity", func(t *testing.T) {
			for _, fn := range []string{"JSON_MERGE", "json_merge", "Json_Merge"} {
				require.Equal(t, sql.NullString{String: `[1, 2]`, Valid: true},
					queryNullString(t, fmt.Sprintf("SELECT %s('[1]', '[2]')", fn)))
				assertDeprecatedWarnings(t, 1)
			}
		})

		t.Run("cardinality_multi_row_and_multi_call_site", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_rows")
			execSQL(t, "CREATE TABLE jm_rows (id INT PRIMARY KEY, a JSON, b VARCHAR(100))")
			execSQL(t, `INSERT INTO jm_rows VALUES
				(1, '{"k":1}', '{"k":2}'),
				(2, '[1]', '[2]'),
				(3, 'null', '1'),
				(4, '{"x":1}', NULL)`)

			// 1 syntactic call site over 4 rows -> exactly 1 warning.
			var got []sql.NullString
			func() {
				rows, err := conn.QueryContext(ctx, "SELECT id, json_merge(a, b) FROM jm_rows ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var id int
					var v sql.NullString
					require.NoError(t, rows.Scan(&id, &v))
					got = append(got, v)
				}
				require.NoError(t, rows.Err())
			}()
			require.Equal(t, []sql.NullString{
				{String: `{"k": [1, 2]}`, Valid: true},
				{String: `[1, 2]`, Valid: true},
				{String: `[null, 1]`, Valid: true},
				{Valid: false},
			}, got)
			assertDeprecatedWarnings(t, 1)

			// 2 syntactic call sites in 1 statement over 4 rows -> exactly 2 warnings.
			rowCount := 0
			func() {
				rows2, err := conn.QueryContext(ctx,
					"SELECT json_merge(a, b), JSON_MERGE(a, '[9]') FROM jm_rows ORDER BY id")
				require.NoError(t, err)
				defer rows2.Close()
				for rows2.Next() {
					var v1, v2 sql.NullString
					require.NoError(t, rows2.Scan(&v1, &v2))
					rowCount++
				}
				require.NoError(t, rows2.Err())
			}()
			require.Equal(t, 4, rowCount)
			assertDeprecatedWarnings(t, 2)
		})

		t.Run("repeated_com_query_plan_cache_bypass_and_scanner_boundaries", func(t *testing.T) {
			for range 3 {
				require.Equal(t, sql.NullString{String: `[1, 2]`, Valid: true},
					queryNullString(t, "SELECT json_merge('[1]', '[2]')"))
				assertDeprecatedWarnings(t, 1)
			}
			for _, q := range []string{
				"SELECT /*c*/json_merge('[1]', '[2]')",
				"SELECT json_merge ('[1]', '[2]')",
			} {
				for range 2 {
					require.Equal(t, sql.NullString{String: `[1, 2]`, Valid: true},
						queryNullString(t, q))
					assertDeprecatedWarnings(t, 1)
				}
			}
			// Quoted strings, backtick identifiers, and comments must not produce warning 1287.
			for _, q := range []string{
				"SELECT 'json_merge(\"[1]\",\"[2]\")'",
				"SELECT '[1]' AS `json_merge`",
				"SELECT /* json_merge('[1]', '[2]') */ 'ok'",
			} {
				_ = queryNullString(t, q)
				assertDeprecatedWarnings(t, 0)
			}
		})

		t.Run("text_prepare_execute_and_reprepare_suppression", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_prep")
			execSQL(t, "CREATE TABLE jm_prep (doc JSON)")
			execSQL(t, `INSERT INTO jm_prep VALUES ('{"a":1}')`)

			// PrepareString form warns once at PREPARE.
			execSQL(t, `PREPARE jm_ps FROM 'SELECT json_merge(doc, ''{"b":2}'') FROM jm_prep'`)
			assertDeprecatedWarnings(t, 1)

			require.Equal(t, sql.NullString{String: `{"a": 1, "b": 2}`, Valid: true},
				queryNullString(t, "EXECUTE jm_ps"))
			assertDeprecatedWarnings(t, 0)

			// Schema change triggers internal reprepare during EXECUTE: must stay silent.
			execSQL(t, "ALTER TABLE jm_prep ADD COLUMN extra INT")
			require.Equal(t, sql.NullString{String: `{"a": 1, "b": 2}`, Valid: true},
				queryNullString(t, "EXECUTE jm_ps"))
			assertDeprecatedWarnings(t, 0)

			execSQL(t, "DEALLOCATE PREPARE jm_ps")

			// PrepareVar form (PREPARE ... FROM @var) also warns at PREPARE and stays silent on EXECUTE.
			execSQL(t, `SET @jm_sql = 'SELECT json_merge(doc, ''{"c":3}'') FROM jm_prep'`)
			execSQL(t, "PREPARE jm_var_ps FROM @jm_sql")
			assertDeprecatedWarnings(t, 1)

			require.Equal(t, sql.NullString{String: `{"a": 1, "c": 3}`, Valid: true},
				queryNullString(t, "EXECUTE jm_var_ps"))
			assertDeprecatedWarnings(t, 0)

			execSQL(t, "DEALLOCATE PREPARE jm_var_ps")
		})

		t.Run("binary_prepared_statement_and_reprepare_suppression", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, "SELECT JSON_MERGE(?, ?)")
			require.NoError(t, err)
			defer stmt.Close()
			assertDeprecatedWarnings(t, 1)

			var got string
			require.NoError(t, stmt.QueryRowContext(ctx, `{"a":1}`, `{"a":2,"b":3}`).Scan(&got))
			require.Equal(t, `{"a": [1, 2], "b": 3}`, got)
			assertDeprecatedWarnings(t, 0)

			require.NoError(t, stmt.QueryRowContext(ctx, `[1]`, `[2]`).Scan(&got))
			require.Equal(t, `[1, 2]`, got)
			assertDeprecatedWarnings(t, 0)

			// Binary prepared statement referencing a table with schema-change rebuild.
			execSQL(t, "DROP TABLE IF EXISTS jm_bin_prep")
			execSQL(t, "CREATE TABLE jm_bin_prep (doc JSON)")
			execSQL(t, `INSERT INTO jm_bin_prep VALUES ('{"a":1}')`)

			tblStmt, err := conn.PrepareContext(ctx, "SELECT JSON_MERGE(doc, ?) FROM jm_bin_prep")
			require.NoError(t, err)
			defer tblStmt.Close()
			assertDeprecatedWarnings(t, 1)

			require.NoError(t, tblStmt.QueryRowContext(ctx, `{"b":2}`).Scan(&got))
			require.Equal(t, `{"a": 1, "b": 2}`, got)
			assertDeprecatedWarnings(t, 0)

			execSQL(t, "ALTER TABLE jm_bin_prep ADD COLUMN extra INT")
			require.NoError(t, tblStmt.QueryRowContext(ctx, `{"c":3}`).Scan(&got))
			require.Equal(t, `{"a": 1, "c": 3}`, got)
			assertDeprecatedWarnings(t, 0)
		})

		t.Run("stored_view_creation_and_expansion", func(t *testing.T) {
			execSQL(t, "DROP VIEW IF EXISTS jm_view")
			execSQL(t, "DROP TABLE IF EXISTS jm_view_base")
			execSQL(t, "CREATE TABLE jm_view_base (id INT PRIMARY KEY, doc JSON)")
			execSQL(t, `INSERT INTO jm_view_base VALUES (1, '{"a":1}'), (2, '[1]')`)

			execSQL(t, `CREATE VIEW jm_view AS SELECT id, json_merge(doc, '{"b":2}') AS merged FROM jm_view_base`)
			assertDeprecatedWarnings(t, 1)

			// Expanding a stored view must stay silent.
			var vals []string
			func() {
				rows, err := conn.QueryContext(ctx, "SELECT id, merged FROM jm_view ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var id int
					var v string
					require.NoError(t, rows.Scan(&id, &v))
					vals = append(vals, v)
				}
				require.NoError(t, rows.Err())
			}()
			require.Equal(t, []string{`{"a": 1, "b": 2}`, `[1, {"b": 2}]`}, vals)
			assertDeprecatedWarnings(t, 0)

			// Outer call site on top of stored view must warn once (inner view stays silent).
			vals = vals[:0]
			func() {
				rows2, err := conn.QueryContext(ctx, `SELECT id, json_merge(merged, '{"c":3}') FROM jm_view ORDER BY id`)
				require.NoError(t, err)
				defer rows2.Close()
				for rows2.Next() {
					var id int
					var v string
					require.NoError(t, rows2.Scan(&id, &v))
					vals = append(vals, v)
				}
				require.NoError(t, rows2.Err())
			}()
			require.Equal(t, []string{`{"a": 1, "b": 2, "c": 3}`, `[1, {"b": 2}, {"c": 3}]`}, vals)
			assertDeprecatedWarnings(t, 1)
		})

		t.Run("ctas_single_warning_no_duplicate", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_ctas_lit")
			execSQL(t, "CREATE TABLE jm_ctas_lit AS SELECT json_merge('[1]', '[2]') AS doc")
			assertDeprecatedWarnings(t, 1)
			require.Equal(t, sql.NullString{String: `[1, 2]`, Valid: true},
				queryNullString(t, "SELECT doc FROM jm_ctas_lit"))
			assertDeprecatedWarnings(t, 0)

			execSQL(t, "DROP TABLE IF EXISTS jm_ctas_tbl")
			execSQL(t, `CREATE TABLE jm_ctas_tbl AS SELECT id, json_merge(a, b) AS merged FROM jm_rows`)
			assertDeprecatedWarnings(t, 1)
			var cnt int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM jm_ctas_tbl").Scan(&cnt))
			require.Equal(t, 4, cnt)
			assertDeprecatedWarnings(t, 0)
		})

		t.Run("failed_statements_do_not_leak_warnings", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_bad")
			execSQL(t, "CREATE TABLE jm_bad (raw VARCHAR(32))")
			execSQL(t, "INSERT INTO jm_bad VALUES ('{')")

			for _, badSQL := range []string{
				"SELECT json_merge('{}')",
				"SELECT json_merge(1, '2')",
				"SELECT json_merge('{', '{}')",
				"SELECT json_merge(raw, '{}') FROM jm_bad",
				"SELECT json_merge(",
			} {
				var dummy sql.NullString
				err := conn.QueryRowContext(ctx, badSQL).Scan(&dummy)
				require.Error(t, err, badSQL)

				// Subsequent clean statement must start with zero stale warnings.
				require.Equal(t, sql.NullString{String: "1", Valid: true},
					queryNullString(t, "SELECT '1'"))
				assertDeprecatedWarnings(t, 0)
			}
		})

		t.Run("plan_cache_bypass_executable_comment_and_no_backslash_escapes", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_cache_boundary")
			execSQL(t, "CREATE TABLE jm_cache_boundary (id INT PRIMARY KEY, a JSON, b JSON)")
			execSQL(t, `INSERT INTO jm_cache_boundary VALUES (1, '[1]', '[2]'), (2, '[3]', '[4]')`)

			queryAllMerged := func(t *testing.T, query string, cols int) []string {
				t.Helper()
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				var out []string
				for rows.Next() {
					if cols == 1 {
						var v string
						require.NoError(t, rows.Scan(&v))
						out = append(out, v)
					} else {
						var p, v string
						require.NoError(t, rows.Scan(&p, &v))
						out = append(out, p+"="+v)
					}
				}
				require.NoError(t, rows.Err())
				return out
			}

			// Run each table-backed query TWICE consecutively with NO SHOW WARNINGS
			// in between so a missed bypass would hit plan cache on run 2 and lose warning 1287.
			for _, q := range []string{
				"SELECT /*!80000 JSON_MERGE(a, b) */ FROM jm_cache_boundary ORDER BY id",
				"SELECT /*! JSON_MERGE(a, b) */ FROM jm_cache_boundary ORDER BY id",
				"SELECT JSON_MERGE /*!80000 (a, b) */ FROM jm_cache_boundary ORDER BY id",
			} {
				require.Equal(t, []string{"[1, 2]", "[3, 4]"}, queryAllMerged(t, q, 1))
				require.Equal(t, []string{"[1, 2]", "[3, 4]"}, queryAllMerged(t, q, 1))
				assertDeprecatedWarnings(t, 1)
			}

			var savedMode string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&savedMode))
			defer func() {
				_, _ = conn.ExecContext(ctx, fmt.Sprintf("SET SESSION sql_mode = '%s'", strings.ReplaceAll(savedMode, "'", "''")))
			}()

			execSQL(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			noEscapeQuery := `SELECT 'x\' AS prefix, JSON_MERGE(a, b) FROM jm_cache_boundary ORDER BY id`
			require.Equal(t, []string{`x\=[1, 2]`, `x\=[3, 4]`}, queryAllMerged(t, noEscapeQuery, 2))
			require.Equal(t, []string{`x\=[1, 2]`, `x\=[3, 4]`}, queryAllMerged(t, noEscapeQuery, 2))
			assertDeprecatedWarnings(t, 1)

			// Negative controls on table scans must keep 0 warnings across repeated runs.
			for _, q := range []string{
				"SELECT 'json_merge(a, b)' FROM jm_cache_boundary ORDER BY id",
				"SELECT /* json_merge(a, b) */ a FROM jm_cache_boundary ORDER BY id",
			} {
				_ = queryAllMerged(t, q, 1)
				_ = queryAllMerged(t, q, 1)
				assertDeprecatedWarnings(t, 0)
			}
		})

		t.Run("group_by_having_order_by_semantic_reuse_warning_cardinality", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_group")
			execSQL(t, "CREATE TABLE jm_group (id INT PRIMARY KEY, a JSON, b JSON)")
			execSQL(t, `INSERT INTO jm_group VALUES (1, '[1]', '[2]'), (2, '[3]', '[4]')`)

			queryPair := func(t *testing.T, query string) (int, int) {
				t.Helper()
				var n, cnt int
				require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n, &cnt), query)
				return n, cnt
			}

			// Two distinct syntactic call sites (SELECT + GROUP BY) must emit 2 warnings.
			n, cnt := queryPair(t, "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM jm_group GROUP BY JSON_LENGTH(JSON_MERGE(a, b))")
			require.Equal(t, 2, n)
			require.Equal(t, 2, cnt)
			assertDeprecatedWarnings(t, 2)

			// Alias and ordinal references reuse the single SELECT call site -> 1 warning.
			n, cnt = queryPair(t, "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM jm_group GROUP BY n")
			require.Equal(t, 2, n)
			require.Equal(t, 2, cnt)
			assertDeprecatedWarnings(t, 1)

			n, cnt = queryPair(t, "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM jm_group GROUP BY 1")
			require.Equal(t, 2, n)
			require.Equal(t, 2, cnt)
			assertDeprecatedWarnings(t, 1)

			// Four explicit call sites (SELECT + GROUP BY + HAVING + ORDER BY) -> 4 warnings.
			n, cnt = queryPair(t, "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM jm_group GROUP BY JSON_LENGTH(JSON_MERGE(a, b)) HAVING JSON_LENGTH(JSON_MERGE(a, b)) > 0 ORDER BY JSON_LENGTH(JSON_MERGE(a, b))")
			require.Equal(t, 2, n)
			require.Equal(t, 2, cnt)
			assertDeprecatedWarnings(t, 4)

			// Alias across GROUP BY + HAVING + ORDER BY -> 1 warning.
			n, cnt = queryPair(t, "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM jm_group GROUP BY n HAVING n > 0 ORDER BY n")
			require.Equal(t, 2, n)
			require.Equal(t, 2, cnt)
			assertDeprecatedWarnings(t, 1)

			// Aggregate reuse across SELECT + HAVING -> 2 warnings.
			var aggCnt int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(JSON_MERGE(a, b)) FROM jm_group HAVING COUNT(JSON_MERGE(a, b)) > 0").Scan(&aggCnt))
			require.Equal(t, 2, aggCnt)
			assertDeprecatedWarnings(t, 2)

			// Window reuse across SELECT + ORDER BY -> 2 warnings.
			func() {
				rows, err := conn.QueryContext(ctx, "SELECT SUM(JSON_LENGTH(JSON_MERGE(a, b))) OVER () FROM jm_group ORDER BY SUM(JSON_LENGTH(JSON_MERGE(a, b))) OVER ()")
				require.NoError(t, err)
				defer rows.Close()
				var winVals []int
				for rows.Next() {
					var v int
					require.NoError(t, rows.Scan(&v))
					winVals = append(winVals, v)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []int{4, 4}, winVals)
			}()
			assertDeprecatedWarnings(t, 2)
		})

		t.Run("window_clones_named_windows_and_distinct_rollup_warning_cardinality", func(t *testing.T) {
			execSQL(t, "DROP TABLE IF EXISTS jm_win_rollup")
			execSQL(t, "CREATE TABLE jm_win_rollup (id INT PRIMARY KEY, a JSON, b JSON)")
			execSQL(t, `INSERT INTO jm_win_rollup VALUES (1, '[1]', '[2]'), (2, '[3]', '[4]')`)

			queryIntSlice := func(t *testing.T, query string) []int {
				t.Helper()
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				var out []int
				for rows.Next() {
					var v int
					require.NoError(t, rows.Scan(&v))
					out = append(out, v)
				}
				require.NoError(t, rows.Err())
				return out
			}

			// B2a: Inline WINDOW partition/order call referenced via wrapped alias
			// ORDER BY ABS(w), bare alias, and ordinal must emit strictly 1 warning.
			for _, q := range []string{
				"SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY ABS(w)",
				"SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY w",
				"SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY 1",
				"SELECT SUM(id) OVER (ORDER BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY ABS(w)",
			} {
				require.Equal(t, []int{3, 3}, queryIntSlice(t, q), q)
				assertDeprecatedWarnings(t, 1)
			}

			// Two truly independent inline window call sites must emit 2 warnings.
			require.Equal(t, []int{3, 3}, queryIntSlice(t,
				"SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY ABS(SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING))"))
			assertDeprecatedWarnings(t, 2)

			// B2b: Named WINDOW with 2 references must emit strictly 1 warning.
			func() {
				rows, err := conn.QueryContext(ctx,
					"SELECT SUM(id) OVER w AS s, ROW_NUMBER() OVER w AS r FROM jm_win_rollup WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b))) ORDER BY r")
				require.NoError(t, err)
				defer rows.Close()
				var got [][2]int
				for rows.Next() {
					var s, r int
					require.NoError(t, rows.Scan(&s, &r))
					got = append(got, [2]int{s, r})
				}
				require.NoError(t, rows.Err())
				require.Equal(t, [][2]int{{3, 1}, {3, 2}}, got)
			}()
			assertDeprecatedWarnings(t, 1)

			// Named WINDOW with single reference + wrapped alias ORDER BY -> 1 warning.
			require.Equal(t, []int{3, 3}, queryIntSlice(t,
				"SELECT SUM(id) OVER w AS s FROM jm_win_rollup WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b))) ORDER BY ABS(s)"))
			assertDeprecatedWarnings(t, 1)

			// Unused named WINDOW -> 1 warning.
			require.Equal(t, []int{1, 1}, queryIntSlice(t,
				"SELECT 1 FROM jm_win_rollup WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))"))
			assertDeprecatedWarnings(t, 1)

			// Named WINDOW inheritance with 2 distinct written calls -> 2 warnings.
			func() {
				rows, err := conn.QueryContext(ctx,
					"SELECT SUM(id) OVER w1 AS s, ROW_NUMBER() OVER w2 AS r FROM jm_win_rollup WINDOW w1 AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b))), w2 AS (w1 ORDER BY JSON_LENGTH(JSON_MERGE(a, b))) ORDER BY r")
				require.NoError(t, err)
				defer rows.Close()
				var got [][2]int
				for rows.Next() {
					var s, r int
					require.NoError(t, rows.Scan(&s, &r))
					got = append(got, [2]int{s, r})
				}
				require.NoError(t, rows.Err())
				require.Equal(t, [][2]int{{3, 1}, {3, 2}}, got)
			}()
			assertDeprecatedWarnings(t, 2)

			// CTAS with cloned named WINDOW expression -> 1 warning (no CTAS double-count).
			execSQL(t, "DROP TABLE IF EXISTS jm_ctas_named_win")
			execSQL(t, "CREATE TABLE jm_ctas_named_win AS SELECT SUM(id) OVER w AS s, ROW_NUMBER() OVER w AS r FROM jm_win_rollup WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))")
			assertDeprecatedWarnings(t, 1)
			require.Equal(t, []int{3, 3}, queryIntSlice(t, "SELECT s FROM jm_ctas_named_win ORDER BY r"))
			assertDeprecatedWarnings(t, 0)

			// B2c: DISTINCT ROLLUP / CUBE + explicitly repeated GROUP_CONCAT(JSON_MERGE(...))
			// in ORDER BY must emit 2 warnings; alias/ordinal/wrapped-alias emit 1 warning.
			queryRollupRows := func(t *testing.T, query string) [][2]sql.NullString {
				t.Helper()
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				var out [][2]sql.NullString
				for rows.Next() {
					var id, g sql.NullString
					require.NoError(t, rows.Scan(&id, &g))
					out = append(out, [2]sql.NullString{id, g})
				}
				require.NoError(t, rows.Err())
				return out
			}

			gotRollup := queryRollupRows(t,
				"SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY id WITH ROLLUP ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))")
			require.Len(t, gotRollup, 3)
			assertDeprecatedWarnings(t, 2)

			gotCube := queryRollupRows(t,
				"SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY CUBE(id) ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))")
			require.Len(t, gotCube, 3)
			assertDeprecatedWarnings(t, 2)

			gotGroupingSets := queryRollupRows(t,
				"SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY GROUPING SETS((id), ()) ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))")
			require.Len(t, gotGroupingSets, 3)
			assertDeprecatedWarnings(t, 2)

			gotNonDistinctRollup := queryRollupRows(t,
				"SELECT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY id WITH ROLLUP ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))")
			require.Len(t, gotNonDistinctRollup, 3)
			assertDeprecatedWarnings(t, 2)

			for _, q := range []string{
				"SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY id WITH ROLLUP ORDER BY g",
				"SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY id WITH ROLLUP ORDER BY 2",
				"SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM jm_win_rollup GROUP BY id WITH ROLLUP ORDER BY CONCAT(g, 'x')",
			} {
				require.Len(t, queryRollupRows(t, q), 3, q)
				assertDeprecatedWarnings(t, 1)
			}

			// CASE wrapper inside inline window + scalar subquery wrapper in SELECT/ORDER BY/WINDOW.
			require.Equal(t, []int{3, 3}, queryIntSlice(t,
				"SELECT SUM(id) OVER (PARTITION BY CASE WHEN JSON_LENGTH(JSON_MERGE(a, b)) > 0 THEN 1 ELSE 0 END ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY ABS(w)"))
			assertDeprecatedWarnings(t, 1)

			require.Equal(t, []int{3, 3}, queryIntSlice(t,
				"SELECT SUM(id) OVER (PARTITION BY (SELECT JSON_LENGTH(JSON_MERGE('[1]', '[2]'))) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM jm_win_rollup ORDER BY ABS(w)"))
			assertDeprecatedWarnings(t, 1)

			func() {
				rows, err := conn.QueryContext(ctx,
					"SELECT (SELECT JSON_MERGE('[1]', '[2]')) AS s, id FROM jm_win_rollup ORDER BY (SELECT JSON_MERGE('[1]', '[2]')), id")
				require.NoError(t, err)
				defer rows.Close()
				var vals []string
				for rows.Next() {
					var s string
					var id int
					require.NoError(t, rows.Scan(&s, &id))
					vals = append(vals, s)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"[1, 2]", "[1, 2]"}, vals)
			}()
			assertDeprecatedWarnings(t, 2)

			func() {
				rows, err := conn.QueryContext(ctx,
					"SELECT (SELECT JSON_MERGE('[1]', '[2]')) AS s, id FROM jm_win_rollup ORDER BY s, id")
				require.NoError(t, err)
				defer rows.Close()
				var vals []string
				for rows.Next() {
					var s string
					var id int
					require.NoError(t, rows.Scan(&s, &id))
					vals = append(vals, s)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"[1, 2]", "[1, 2]"}, vals)
			}()
			assertDeprecatedWarnings(t, 1)

			// ENUM ROLLUP storage-order probe must not duplicate warning 1287.
			execSQL(t, "DROP TABLE IF EXISTS jm_enum_rollup")
			execSQL(t, "CREATE TABLE jm_enum_rollup (e ENUM('x', 'y'))")
			execSQL(t, "INSERT INTO jm_enum_rollup VALUES ('x'), ('y')")
			func() {
				rows, err := conn.QueryContext(ctx,
					"SELECT e, COUNT(*) FROM jm_enum_rollup GROUP BY e WITH ROLLUP ORDER BY CONCAT(e, CAST(JSON_MERGE('[1]', '[2]') AS CHAR))")
				require.NoError(t, err)
				defer rows.Close()
				cnt := 0
				for rows.Next() {
					var e sql.NullString
					var c int
					require.NoError(t, rows.Scan(&e, &c))
					cnt++
				}
				require.NoError(t, rows.Err())
				require.Equal(t, 3, cnt)
			}()
			assertDeprecatedWarnings(t, 1)
		})

		t.Run("binary_com_stmt_prepare_ok_packet_warning_count", func(t *testing.T) {
			proxy := startJSONMergePrepareWireProxy(t, fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port))
			defer proxy.Close()

			wireDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(%s)/%s?interpolateParams=false", proxy.addr, testDB))
			require.NoError(t, err)
			defer wireDB.Close()
			wireDB.SetMaxOpenConns(1)
			wireDB.SetMaxIdleConns(1)

			wireConn, err := wireDB.Conn(ctx)
			require.NoError(t, err)
			defer wireConn.Close()

			assertWireWarnings := func(t *testing.T, wantCount int) {
				t.Helper()
				rows, err := wireConn.QueryContext(ctx, "SHOW WARNINGS")
				require.NoError(t, err)
				defer rows.Close()
				got := make([]mysqlWarningRow, 0)
				for rows.Next() {
					var row mysqlWarningRow
					require.NoError(t, rows.Scan(&row.Level, &row.Code, &row.Message))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
				want := make([]mysqlWarningRow, wantCount)
				for i := range want {
					want[i] = wantWarning
				}
				require.Equal(t, want, got)
			}

			for _, tc := range []struct {
				name      string
				query     string
				wantCount uint16
			}{
				{name: "single_json_merge", query: "SELECT JSON_MERGE(?, ?)", wantCount: 1},
				{name: "two_json_merge_calls", query: "SELECT JSON_MERGE(?, ?), JSON_MERGE('[1]', ?)", wantCount: 2},
				{name: "json_merge_preserve_control", query: "SELECT JSON_MERGE_PRESERVE(?, ?)", wantCount: 0},
			} {
				t.Run(tc.name, func(t *testing.T) {
					proxy.Reset()
					stmt, err := wireConn.PrepareContext(ctx, tc.query)
					require.NoError(t, err)
					defer stmt.Close()

					require.Equal(t, []uint16{tc.wantCount}, proxy.Warnings(), "COM_STMT_PREPARE_OK wire warning_count mismatch")
					assertWireWarnings(t, int(tc.wantCount))
				})
			}
		})

		t.Run("stored_procedure_call_and_multi_statement_isolation", func(t *testing.T) {
			multiDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/%s?interpolateParams=false&multiStatements=true",
				cn.GetServiceConfig().CN.Frontend.Port, testDB))
			require.NoError(t, err)
			defer multiDB.Close()
			multiDB.SetMaxOpenConns(1)
			multiDB.SetMaxIdleConns(1)

			mConn, err := multiDB.Conn(ctx)
			require.NoError(t, err)
			defer mConn.Close()

			mExec := func(t *testing.T, query string) {
				t.Helper()
				_, err := mConn.ExecContext(ctx, query)
				require.NoError(t, err, query)
			}
			mDrainQuery := func(t *testing.T, query string) {
				t.Helper()
				rows, err := mConn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				for {
					for rows.Next() {
					}
					if !rows.NextResultSet() {
						break
					}
				}
				require.NoError(t, rows.Err(), query)
			}
			mAssertWarnings := func(t *testing.T, count int) {
				t.Helper()
				rows, err := mConn.QueryContext(ctx, "SHOW WARNINGS")
				require.NoError(t, err)
				defer rows.Close()
				got := make([]mysqlWarningRow, 0)
				for rows.Next() {
					var row mysqlWarningRow
					require.NoError(t, rows.Scan(&row.Level, &row.Code, &row.Message))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
				want := make([]mysqlWarningRow, count)
				for i := range want {
					want[i] = wantWarning
				}
				require.Equal(t, want, got)
			}

			mExec(t, "DROP PROCEDURE IF EXISTS jm_do_proc")
			mExec(t, "DROP PROCEDURE IF EXISTS jm_sel_proc")
			mExec(t, "DROP PROCEDURE IF EXISTS jm_set_proc")
			mExec(t, "DROP PROCEDURE IF EXISTS jm_preserve_proc")
			mExec(t, "DROP PROCEDURE IF EXISTS jm_outer_proc")
			mExec(t, "DROP PROCEDURE IF EXISTS jm_prep_exec_proc")
			mExec(t, "DROP PROCEDURE IF EXISTS jm_bad_arity_proc")

			mExec(t, `CREATE PROCEDURE jm_do_proc() 'BEGIN DO JSON_MERGE(''[1]'', ''[2]''); END'`)
			mExec(t, `CREATE PROCEDURE jm_sel_proc() 'BEGIN SELECT JSON_MERGE(''[1]'', ''[2]''); END'`)
			mExec(t, `CREATE PROCEDURE jm_set_proc() 'BEGIN SET @jm_sp_out = JSON_MERGE(''[1]'', ''[2]''); END'`)
			mExec(t, `CREATE PROCEDURE jm_preserve_proc() 'BEGIN DO JSON_MERGE_PRESERVE(''[1]'', ''[2]''); END'`)
			mExec(t, `CREATE PROCEDURE jm_outer_proc() 'BEGIN CALL jm_do_proc(); END'`)
			mExec(t, `CREATE PROCEDURE jm_prep_exec_proc() 'BEGIN PREPARE jm_sp_ps FROM ''SELECT JSON_MERGE(''''[1]'''', ''''[2]'''')''; EXECUTE jm_sp_ps; END'`)
			mExec(t, `CREATE PROCEDURE jm_bad_arity_proc() 'BEGIN DO JSON_MERGE(''[1]''); END'`)

			// Standalone CALL with DO/SELECT/SET and nested CALL must emit 1 warning consistently.
			mExec(t, "CALL jm_do_proc()")
			mAssertWarnings(t, 1)

			mDrainQuery(t, "CALL jm_sel_proc()")
			mAssertWarnings(t, 1)

			mExec(t, "CALL jm_set_proc()")
			mAssertWarnings(t, 1)
			var spOut string
			require.NoError(t, mConn.QueryRowContext(ctx, "SELECT @jm_sp_out").Scan(&spOut))
			require.Equal(t, "[1, 2]", spOut)

			mExec(t, "CALL jm_outer_proc()")
			mAssertWarnings(t, 1)

			// Multi-statement batches must produce the same result regardless of preceding statement.
			mDrainQuery(t, "SELECT JSON_MERGE('[1]', '[2]'); CALL jm_do_proc();")
			mAssertWarnings(t, 1)

			mExec(t, "PREPARE jm_non_merge_ps FROM 'SELECT 1'")
			defer func() { _, _ = mConn.ExecContext(ctx, "DEALLOCATE PREPARE jm_non_merge_ps") }()
			mDrainQuery(t, "EXECUTE jm_non_merge_ps; CALL jm_do_proc();")
			mAssertWarnings(t, 1)

			mDrainQuery(t, "SELECT JSON_MERGE('[1]', '[2]'); CALL jm_preserve_proc();")
			mAssertWarnings(t, 0)

			mExec(t, `PREPARE jm_multi_ps FROM 'SELECT JSON_MERGE(''[1]'', ''[2]'')'`)
			defer func() { _, _ = mConn.ExecContext(ctx, "DEALLOCATE PREPARE jm_multi_ps") }()
			mAssertWarnings(t, 1)

			mDrainQuery(t, "EXECUTE jm_multi_ps; SELECT JSON_MERGE('[1]', '[2]');")
			mAssertWarnings(t, 1)

			mDrainQuery(t, "SELECT JSON_MERGE('[1]', '[2]'); EXECUTE jm_multi_ps;")
			mAssertWarnings(t, 0)

			// Procedure PREPARE + EXECUTE must stay silent on EXECUTE.
			mDrainQuery(t, "CALL jm_prep_exec_proc()")
			mAssertWarnings(t, 0)
			mExec(t, "DEALLOCATE PREPARE jm_sp_ps")

			// Top-level DO and SET emit 1 warning each.
			mExec(t, "DO JSON_MERGE('[1]', '[2]')")
			mAssertWarnings(t, 1)

			mExec(t, "SET @jm_top_out = JSON_MERGE('[1]', '[2]')")
			mAssertWarnings(t, 1)

			// Failed procedure body must not leak warning context into subsequent clean statement.
			_, err = mConn.ExecContext(ctx, "CALL jm_bad_arity_proc()")
			require.Error(t, err)
			mDrainQuery(t, "SELECT 1")
			mAssertWarnings(t, 0)
		})

		t.Run("bvt_func_json_merge_two_round_replay", func(t *testing.T) {
			testPath := filepath.Join("..", "..", "test", "distributed", "cases", "function", "func_json_merge.test")
			resultPath := filepath.Join("..", "..", "test", "distributed", "cases", "function", "func_json_merge.result")
			stmts := parseJSONMergeBVTStatements(t, testPath)
			expected := parseJSONMergeBVTResultBlocks(t, resultPath)
			require.Equal(t, len(expected), len(stmts), "statement count mismatch between .test and .result")

			const bvtDB = "json_merge_bvt_replay"
			execSQL(t, "DROP DATABASE IF EXISTS "+bvtDB)
			execSQL(t, "CREATE DATABASE "+bvtDB)
			execSQL(t, "USE "+bvtDB)
			defer func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
				defer cleanupCancel()
				_, _ = conn.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+bvtDB)
			}()

			for round := 1; round <= 2; round++ {
				t.Run(fmt.Sprintf("round_%d", round), func(t *testing.T) {
					for i, stmt := range stmts {
						exp := expected[i]
						if exp.hasResultSet {
							func() {
								rows, err := conn.QueryContext(ctx, stmt)
								require.NoError(t, err, "round %d stmt %d: %s", round, i, stmt)
								defer rows.Close()
								cols, err := rows.Columns()
								require.NoError(t, err, "round %d stmt %d: %s", round, i, stmt)
								require.Equal(t, exp.columns, cols, "round %d stmt %d columns: %s", round, i, stmt)

								var gotRows [][]string
								for rows.Next() {
									raw := make([]sql.NullString, len(cols))
									ptrs := make([]any, len(cols))
									for j := range raw {
										ptrs[j] = &raw[j]
									}
									require.NoError(t, rows.Scan(ptrs...), "round %d stmt %d: %s", round, i, stmt)
									row := make([]string, len(cols))
									for j, v := range raw {
										if !v.Valid {
											row[j] = "null"
										} else {
											row[j] = v.String
										}
									}
									gotRows = append(gotRows, row)
								}
								require.NoError(t, rows.Err(), "round %d stmt %d: %s", round, i, stmt)
								require.Equal(t, exp.rows, gotRows, "round %d stmt %d rows: %s", round, i, stmt)
							}()
						} else if exp.errRegex != nil {
							var dummy sql.NullString
							err := conn.QueryRowContext(ctx, stmt).Scan(&dummy)
							require.Error(t, err, "round %d stmt %d expected error: %s", round, i, stmt)
							require.Regexp(t, exp.errRegex, err.Error(), "round %d stmt %d: %s", round, i, stmt)
						} else if exp.errText != "" {
							var dummy sql.NullString
							err := conn.QueryRowContext(ctx, stmt).Scan(&dummy)
							require.Error(t, err, "round %d stmt %d expected error: %s", round, i, stmt)
							// JDBC's mo-tester prefixes SQLSTATE 22xxx errors with "Data truncation: ".
							wantErr := strings.TrimPrefix(exp.errText, "Data truncation: ")
							require.Contains(t, err.Error(), wantErr, "round %d stmt %d: %s", round, i, stmt)
						} else {
							_, err := conn.ExecContext(ctx, stmt)
							require.NoError(t, err, "round %d stmt %d: %s", round, i, stmt)
						}
					}
				})
			}
		})
	})
}

type jsonMergeBVTExpectedBlock struct {
	sql          string
	hasResultSet bool
	columns      []string
	rows         [][]string
	errText      string
	errRegex     *regexp.Regexp
}

func parseJSONMergeBVTStatements(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var stmts []string
	var buf strings.Builder
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		if buf.Len() > 0 {
			buf.WriteByte('\n')
		}
		buf.WriteString(line)
		if strings.HasSuffix(line, ";") {
			stmts = append(stmts, strings.TrimSuffix(buf.String(), ";"))
			buf.Reset()
		}
	}
	require.Zero(t, buf.Len(), "unterminated SQL statement in %s", path)
	return stmts
}

func parseJSONMergeBVTResultBlocks(t *testing.T, path string) []jsonMergeBVTExpectedBlock {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	regexDirective := regexp.MustCompile(`^-- @regex\("(.+)",\s*(true|false)\)$`)
	colMetaSuffix := regexp.MustCompile(`\[-?\d+,-?\d+,-?\d+\]$`)

	var blocks []jsonMergeBVTExpectedBlock
	for i := 0; i < len(lines); {
		var sqlBuf strings.Builder
		for i < len(lines) {
			line := lines[i]
			i++
			if sqlBuf.Len() > 0 {
				sqlBuf.WriteByte('\n')
			}
			sqlBuf.WriteString(line)
			if strings.HasSuffix(strings.TrimSpace(line), ";") {
				break
			}
		}
		block := jsonMergeBVTExpectedBlock{sql: strings.TrimSuffix(sqlBuf.String(), ";")}
		if i < len(lines) && strings.HasPrefix(lines[i], "➤ ") {
			block.hasResultSet = true
			header := strings.TrimPrefix(lines[i], "➤ ")
			hasRows := strings.HasSuffix(header, "  𝄀")
			header = strings.TrimSuffix(header, "  𝄀")
			for _, part := range strings.Split(header, "  ¦  ") {
				block.columns = append(block.columns, colMetaSuffix.ReplaceAllString(part, ""))
			}
			i++
			if hasRows {
				for i < len(lines) {
					rowLine := lines[i]
					i++
					more := strings.HasSuffix(rowLine, "  𝄀")
					rowLine = strings.TrimSuffix(rowLine, "  𝄀")
					block.rows = append(block.rows, strings.Split(rowLine, "  ¦  "))
					if !more {
						break
					}
				}
			}
		} else if i < len(lines) && strings.HasPrefix(lines[i], "-- @regex(") {
			m := regexDirective.FindStringSubmatch(lines[i])
			require.Len(t, m, 3, "unexpected regex directive: %s", lines[i])
			block.errRegex = regexp.MustCompile(m[1])
			i++
			if i < len(lines) {
				block.errText = lines[i]
				i++
			}
		} else if i < len(lines) && !strings.HasSuffix(strings.TrimSpace(lines[i]), ";") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "select ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "create ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "insert ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "drop ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "alter ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "prepare ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "execute ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "deallocate ") &&
			!strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "show ") {
			block.errText = lines[i]
			i++
		}
		blocks = append(blocks, block)
	}
	return blocks
}

type jsonMergePrepareWireProxy struct {
	addr     string
	listener net.Listener

	mu             sync.Mutex
	awaitPrepareOK bool
	warnings       []uint16
	conns          []net.Conn
	wg             sync.WaitGroup
}

func startJSONMergePrepareWireProxy(t *testing.T, targetAddr string) *jsonMergePrepareWireProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	p := &jsonMergePrepareWireProxy{
		addr:     ln.Addr().String(),
		listener: ln,
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			clientConn, err := ln.Accept()
			if err != nil {
				return
			}
			serverConn, err := net.Dial("tcp", targetAddr)
			if err != nil {
				_ = clientConn.Close()
				return
			}
			p.mu.Lock()
			p.conns = append(p.conns, clientConn, serverConn)
			p.mu.Unlock()

			p.wg.Add(2)
			go p.pipe(clientConn, serverConn, true)
			go p.pipe(serverConn, clientConn, false)
		}
	}()
	return p
}

func (p *jsonMergePrepareWireProxy) pipe(src, dst net.Conn, clientToServer bool) {
	defer p.wg.Done()
	defer func() {
		_ = src.Close()
		_ = dst.Close()
	}()
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(src, hdr[:]); err != nil {
			return
		}
		pktLen := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		payload := make([]byte, pktLen)
		if _, err := io.ReadFull(src, payload); err != nil {
			return
		}
		if clientToServer {
			// MySQL COM_STMT_PREPARE command byte is 0x16.
			if len(payload) > 0 && payload[0] == 0x16 {
				p.mu.Lock()
				p.awaitPrepareOK = true
				p.mu.Unlock()
			}
		} else {
			p.mu.Lock()
			if p.awaitPrepareOK {
				p.awaitPrepareOK = false
				if len(payload) >= 12 && payload[0] == 0x00 {
					p.warnings = append(p.warnings, binary.LittleEndian.Uint16(payload[10:12]))
				}
			}
			p.mu.Unlock()
		}
		if _, err := dst.Write(hdr[:]); err != nil {
			return
		}
		if len(payload) > 0 {
			if _, err := dst.Write(payload); err != nil {
				return
			}
		}
	}
}

func (p *jsonMergePrepareWireProxy) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.warnings = p.warnings[:0]
	p.awaitPrepareOK = false
}

func (p *jsonMergePrepareWireProxy) Warnings() []uint16 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]uint16, len(p.warnings))
	copy(out, p.warnings)
	return out
}

func (p *jsonMergePrepareWireProxy) Close() {
	_ = p.listener.Close()
	p.mu.Lock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}
