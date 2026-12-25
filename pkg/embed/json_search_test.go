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
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestJSONSearch(t *testing.T) {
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

		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		queryNullString := func(t *testing.T, query string) sql.NullString {
			t.Helper()
			var got sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&got), query)
			return got
		}
		expectMySQLError := func(t *testing.T, err error, code uint16, state string, contextMsg string) {
			t.Helper()
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr, "%s: %v", contextMsg, err)
			require.Equal(t, code, mysqlErr.Number, "%s: %v", contextMsg, mysqlErr.Message)
			require.Equal(t, state, string(mysqlErr.SQLState[:]), "%s: %v", contextMsg, mysqlErr.Message)
		}

		exec(t, "CREATE DATABASE json_search_test")
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cleanupCancel()
			_, _ = conn.ExecContext(cleanupCtx, "SET SESSION sql_mode = ''")
			_, err := conn.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS json_search_test")
			require.NoError(t, err)
		}()
		exec(t, "USE json_search_test")

		t.Run("core-semantics-unicode-and-quoting", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode = ''")
			for _, tc := range []struct {
				name string
				sql  string
				want string
				null bool
			}{
				{
					name: "one-single-match",
					sql:  `SELECT JSON_SEARCH('["abc", [{"k": "10"}, "def"], {"x": "abc"}, {"y": "bcd"}]', 'one', 'abc')`,
					want: `"$[0]"`,
				},
				{
					name: "all-case-insensitive-mode",
					sql:  `SELECT JSON_SEARCH('["abc", [{"k": "10"}, "def"], {"x": "abc"}, {"y": "bcd"}]', 'ALL', 'abc')`,
					want: `["$[0]", "$[2].x"]`,
				},
				{
					name: "one-uppercase-mode",
					sql:  `SELECT JSON_SEARCH('["abc", {"x": "abc"}]', 'ONE', 'abc')`,
					want: `"$[0]"`,
				},
				{
					name: "no-match-returns-null",
					sql:  `SELECT JSON_SEARCH('["abc", {"x": "def"}]', 'all', 'zzz')`,
					null: true,
				},
				{
					name: "case-sensitive-matching",
					sql:  `SELECT JSON_SEARCH('["abc", "ABC"]', 'all', 'abc')`,
					want: `"$[0]"`,
				},
				{
					name: "strings-only-ignore-keys-numbers-bools-null",
					sql:  `SELECT JSON_SEARCH('{"abc": 10, "num": 10, "str": "10", "b": true, "n": null}', 'all', '10')`,
					want: `"$.str"`,
				},
				{
					name: "strings-only-ignore-json-temporal-and-opaque",
					sql:  `SELECT JSON_SEARCH(JSON_ARRAY(CAST('2026-01-01' AS DATE), CAST('abc' AS BINARY), 'abc'), 'all', '%')`,
					want: `"$[2]"`,
				},
				{
					name: "object-key-not-matched",
					sql:  `SELECT JSON_SEARCH('{"target": 123, "true": true, "null": null}', 'all', 'target')`,
					null: true,
				},
				{
					name: "root-string-scalar",
					sql:  `SELECT JSON_SEARCH('"hello"', 'one', 'he_lo')`,
					want: `"$"`,
				},
				{
					name: "chinese-and-emoji-wildcards",
					sql:  `SELECT JSON_SEARCH('{"键": ["中文😀测试", "中文X测试", "中文测试"]}', 'all', '中文_测试')`,
					want: `["$.键[0]", "$.键[1]"]`,
				},
				{
					name: "regex-metacharacters-literal",
					sql:  `SELECT JSON_SEARCH('["a.b[0](x)^$+*?{|}", "aXb[0](x)^$+*?{|}"]', 'all', 'a.b[0](x)^$+*?{|}')`,
					want: `"$[0]"`,
				},
				{
					name: "quoted-special-keys",
					sql:  `SELECT JSON_SEARCH('{"one potato": "hit", "a.b": "hit", "": "hit", "0": "hit", "q\\"u": "hit", "b\\\\s": "hit"}', 'all', 'hit')`,
					want: `["$.\"\"", "$.\"0\"", "$.\"a.b\"", "$.\"b\\\\s\"", "$.\"one potato\"", "$.\"q\\\"u\""]`,
				},
				{
					name: "unicode-ecmascript-symbol-multiplication-quoted",
					sql:  `SELECT JSON_SEARCH('{"×": "hit"}', 'one', 'hit')`,
					want: `"$.\"×\""`,
				},
				{
					name: "unicode-ecmascript-emoji-quoted",
					sql:  `SELECT JSON_SEARCH('{"😀": "hit"}', 'one', 'hit')`,
					want: `"$.\"😀\""`,
				},
				{
					name: "unicode-ecmascript-accented-letter-unquoted",
					sql:  `SELECT JSON_SEARCH('{"à": "hit"}', 'one', 'hit')`,
					want: `"$.à"`,
				},
				{
					name: "unicode-path-quoted-symbol-and-unquoted-letter",
					sql:  `SELECT JSON_SEARCH('{"×": "hit", "à": "hit"}', 'all', 'hit', NULL, '$."×"', '$.à')`,
					want: `["$.\"×\"", "$.à"]`,
				},
				{
					name: "unicode-roundtrip-accented-letter",
					sql:  `SELECT JSON_SEARCH('{"à": "hit"}', 'one', 'hit', NULL, JSON_UNQUOTE(JSON_SEARCH('{"à": "hit"}', 'one', 'hit')))`,
					want: `"$.à"`,
				},
				{
					name: "roundtrip-with-json-extract",
					sql:  `SELECT JSON_EXTRACT('{"one potato": {"a.b": "val"}}', JSON_UNQUOTE(JSON_SEARCH('{"one potato": {"a.b": "val"}}', 'one', 'val')))`,
					want: `"val"`,
				},
				{
					name: "null-doc-returns-null",
					sql:  `SELECT JSON_SEARCH(NULL, 'one', 'abc')`,
					null: true,
				},
				{
					name: "null-mode-returns-null",
					sql:  `SELECT JSON_SEARCH('["abc"]', NULL, 'abc')`,
					null: true,
				},
				{
					name: "null-search-str-returns-null",
					sql:  `SELECT JSON_SEARCH('["abc"]', 'one', NULL)`,
					null: true,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := queryNullString(t, tc.sql)
					require.Equal(t, sql.NullString{String: tc.want, Valid: !tc.null}, got)
				})
			}
		})

		t.Run("escape-2x5-matrix", func(t *testing.T) {
			// Normal SQL mode x {omitted, NULL, '', custom 1-rune, multi-rune}.
			exec(t, "SET SESSION sql_mode = ''")
			for _, tc := range []struct {
				name string
				sql  string
				want string
			}{
				{
					name: "normal-omitted-uses-backslash",
					sql:  `SELECT JSON_SEARCH('["a%b", "a\\\\XYZb"]', 'one', 'a\\%b')`,
					want: `"$[0]"`,
				},
				{
					name: "normal-explicit-null-uses-backslash",
					sql:  `SELECT JSON_SEARCH('["a%b", "a\\\\XYZb"]', 'one', 'a\\%b', NULL)`,
					want: `"$[0]"`,
				},
				{
					name: "normal-explicit-empty-disables-escape",
					sql:  `SELECT JSON_SEARCH('["a%b", "a\\\\XYZb"]', 'one', 'a\\%b', '')`,
					want: `"$[1]"`,
				},
				{
					name: "normal-custom-ascii-escape",
					sql:  `SELECT JSON_SEARCH('["a%b", "aXYZb"]', 'one', 'a!%b', '!')`,
					want: `"$[0]"`,
				},
				{
					name: "normal-custom-unicode-escape",
					sql:  `SELECT JSON_SEARCH('["a_b", "aXb"]', 'one', 'aé_b', 'é')`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-foldable-escape",
					sql:  `SELECT JSON_SEARCH('["a%b", "aXYZb"]', 'one', 'a!%b', CONCAT('!', ''))`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-case-escape",
					sql:  `SELECT JSON_SEARCH('["a%b", "aXYZb"]', 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END)`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-case-untaken-error-skipped",
					sql:  `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', CASE WHEN 1=1 THEN '!' ELSE JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$[')) END)`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-if-untaken-error-skipped",
					sql:  `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', IF(1=1, '!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$['))))`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-coalesce-untaken-error-skipped",
					sql:  `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', COALESCE('!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$['))))`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-json-unquote-json-extract-escape",
					sql:  `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$.x')))`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-case-json-extract-is-not-null",
					sql:  `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', CASE WHEN JSON_EXTRACT('{"x":"!"}','$.x') IS NOT NULL THEN '!' ELSE '#' END)`,
					want: `"$[0]"`,
				},
				{
					name: "normal-const-case-taken-str-to-date-warning-null-backslash",
					sql:  `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a\\%b', CASE WHEN 1=0 THEN '!' ELSE CAST(STR_TO_DATE('bad','%Y') AS CHAR) END)`,
					want: `"$[0]"`,
				},
				{
					name: "normal-trailing-escape-enabled",
					sql:  `SELECT JSON_SEARCH('["a", "a\\\\", "a\\\\\\\\"]', 'all', 'a\\')`,
					want: `"$[1]"`,
				},
				{
					name: "normal-trailing-custom-escape",
					sql:  `SELECT JSON_SEARCH('["a", "a!", "a!!"]', 'all', 'a!', '!')`,
					want: `"$[1]"`,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := queryNullString(t, tc.sql)
					require.Equal(t, sql.NullString{String: tc.want, Valid: true}, got)
				})
			}
			_, err := conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b"]', 'one', 'a%b', 'ab')`)
			expectMySQLError(t, err, 1210, "HY000", "normal-multi-rune")

			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', CASE WHEN 1=0 THEN '!' ELSE JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$[')) END)`)
			expectMySQLError(t, err, 3143, "42000", "normal-const-case-taken-error")

			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', IF(1=0, '!', JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$['))))`)
			expectMySQLError(t, err, 3143, "42000", "normal-const-if-taken-error")

			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b","aXYZb"]','one','a!%b', COALESCE(NULL, JSON_UNQUOTE(JSON_EXTRACT('{"x":"!"}','$['))))`)
			expectMySQLError(t, err, 3143, "42000", "normal-const-coalesce-taken-error")

			// NO_BACKSLASH_ESCAPES mode x {omitted, NULL, '', custom 1-rune, multi-rune}.
			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			defer exec(t, "SET SESSION sql_mode = ''")
			for _, tc := range []struct {
				name string
				sql  string
				want string
			}{
				{
					name: "nbe-omitted-disables-escape",
					sql:  `SELECT JSON_SEARCH('["a%b", "a\\XYZb"]', 'one', 'a\%b')`,
					want: `"$[1]"`,
				},
				{
					name: "nbe-explicit-null-selects-backslash",
					sql:  `SELECT JSON_SEARCH('["a%b", "a\\XYZb"]', 'one', 'a\%b', NULL)`,
					want: `"$[0]"`,
				},
				{
					name: "nbe-custom-ascii-escape",
					sql:  `SELECT JSON_SEARCH('["a%b", "aXYZb"]', 'one', 'a!%b', '!')`,
					want: `"$[0]"`,
				},
				{
					name: "nbe-custom-unicode-escape",
					sql:  `SELECT JSON_SEARCH('["a_b", "aXb"]', 'one', 'aé_b', 'é')`,
					want: `"$[0]"`,
				},
				{
					name: "nbe-unquoted-unicode-escape-member-a",
					sql:  `SELECT JSON_SEARCH('{"a":"hit"}','one','hit',NULL,'$.\u0061')`,
					want: `"$.a"`,
				},
				{
					name: "nbe-unquoted-plain-member-a",
					sql:  `SELECT JSON_SEARCH('{"a":"hit"}','one','hit',NULL,'$.a')`,
					want: `"$.a"`,
				},
				{
					name: "nbe-quoted-unicode-escape-symbol",
					sql:  `SELECT JSON_SEARCH('{"×":"hit"}','one','hit',NULL,'$."\u00d7"')`,
					want: `"$.\"×\""`,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := queryNullString(t, tc.sql)
					require.Equal(t, sql.NullString{String: tc.want, Valid: true}, got)
				})
			}
			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('{"×":"hit"}','one','hit',NULL,'$.\u00d7')`)
			expectMySQLError(t, err, 3143, "42000", "nbe-unquoted-unicode-escape-symbol")
			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b"]', 'one', 'a%b', '')`)
			expectMySQLError(t, err, 1210, "HY000", "nbe-explicit-empty")

			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b"]', 'one', 'a%b', 'ab')`)
			expectMySQLError(t, err, 1210, "HY000", "nbe-multi-rune")
		})

		t.Run("constant-escape-enforcement", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode = ''")
			exec(t, "CREATE TABLE esc_t (id INT PRIMARY KEY, doc JSON, esc VARCHAR(8))")
			exec(t, `INSERT INTO esc_t VALUES (1, '["a%b"]', '!')`)

			_, err := conn.ExecContext(ctx, `SELECT JSON_SEARCH(doc, 'one', 'a!%b', esc) FROM esc_t`)
			expectMySQLError(t, err, 1210, "HY000", "column-escape")

			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b"]', 'one', 'a!%b', (SELECT '!'))`)
			expectMySQLError(t, err, 1210, "HY000", "subquery-escape")

			exec(t, "SET @e = '!'")
			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b"]', 'one', 'a!%b', @e)`)
			expectMySQLError(t, err, 1210, "HY000", "user-var-escape")

			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH('["a%b"]', 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE @e END)`)
			expectMySQLError(t, err, 1210, "HY000", "user-var-in-case-escape")

			exec(t, `SET @doc_ok = '["a%b", "aXYZb"]'`)
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true},
				queryNullString(t, `SELECT JSON_SEARCH(@doc_ok, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END)`))

			_, err = conn.ExecContext(ctx, `PREPARE p_bad_esc FROM 'SELECT JSON_SEARCH(?, ''one'', ?, ?)'`)
			expectMySQLError(t, err, 1210, "HY000", "text-prepare-param-escape")

			_, err = conn.ExecContext(ctx, `PREPARE p_bad_case_esc FROM 'SELECT JSON_SEARCH(?, ''one'', ?, CASE WHEN 1=1 THEN ? ELSE ''!'' END)'`)
			expectMySQLError(t, err, 1210, "HY000", "text-prepare-param-in-case-escape")

			_, err = conn.ExecContext(ctx, `PREPARE p_bad_case_untaken FROM 'SELECT JSON_SEARCH(?, ''one'', ?, CASE WHEN 1=1 THEN ''!'' ELSE ? END)'`)
			expectMySQLError(t, err, 1210, "HY000", "text-prepare-param-in-untaken-case-branch")

			stmtBadEsc, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH(?, 'one', ?, ?)`)
			if stmtBadEsc != nil {
				defer stmtBadEsc.Close()
			}
			expectMySQLError(t, err, 1210, "HY000", "binary-prepare-param-escape")

			stmtBadCaseEsc, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH(?, 'one', ?, CASE WHEN 1=1 THEN ? ELSE '!' END)`)
			if stmtBadCaseEsc != nil {
				defer stmtBadCaseEsc.Close()
			}
			expectMySQLError(t, err, 1210, "HY000", "binary-prepare-param-in-case-escape")

			// CTE, derived table, and view positive + negative controls.
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true},
				queryNullString(t, `WITH c AS (SELECT doc FROM esc_t) SELECT JSON_SEARCH(doc, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END) FROM c`))
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true},
				queryNullString(t, `SELECT JSON_SEARCH(d.doc, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END) FROM (SELECT doc FROM esc_t) d`))
			exec(t, `CREATE VIEW v_json_search_ok AS SELECT JSON_SEARCH(doc, 'one', 'a!%b', CASE WHEN 1=1 THEN '!' ELSE '#' END) AS found FROM esc_t`)
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, queryNullString(t, `SELECT found FROM v_json_search_ok`))

			_, err = conn.ExecContext(ctx, `WITH c AS (SELECT doc, esc FROM esc_t) SELECT JSON_SEARCH(doc, 'one', 'a!%b', esc) FROM c`)
			expectMySQLError(t, err, 1210, "HY000", "cte-column-escape")
			_, err = conn.ExecContext(ctx, `SELECT JSON_SEARCH(d.doc, 'one', 'a!%b', d.esc) FROM (SELECT doc, esc FROM esc_t) d`)
			expectMySQLError(t, err, 1210, "HY000", "derived-table-column-escape")
			_, err = conn.ExecContext(ctx, `CREATE VIEW v_json_search_bad AS SELECT JSON_SEARCH(doc, 'one', 'a!%b', esc) AS found FROM esc_t`)
			expectMySQLError(t, err, 1210, "HY000", "view-column-escape")
		})

		t.Run("prepared-sql-mode-transitions-text-and-binary", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode = ''")

			// Text protocol PREPARE/EXECUTE across sql_mode flips (omitted escape).
			exec(t, `SET @doc = '["a%b", "a\\\\XYZb"]', @pat = 'a\\%b'`)
			exec(t, `PREPARE p_txt_omit FROM 'SELECT JSON_SEARCH(?, ''one'', ?)'`)
			defer exec(t, `DEALLOCATE PREPARE p_txt_omit`)
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, queryNullString(t, `EXECUTE p_txt_omit USING @doc, @pat`))

			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, queryNullString(t, `EXECUTE p_txt_omit USING @doc, @pat`))

			exec(t, "SET SESSION sql_mode = ''")
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, queryNullString(t, `EXECUTE p_txt_omit USING @doc, @pat`))

			// Text protocol PREPARE/EXECUTE with explicit '' escape: valid in normal mode, rejected in NBE, valid again in normal mode.
			exec(t, `PREPARE p_txt_empty FROM 'SELECT JSON_SEARCH(?, ''one'', ?, '''')'`)
			defer exec(t, `DEALLOCATE PREPARE p_txt_empty`)
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, queryNullString(t, `EXECUTE p_txt_empty USING @doc, @pat`))

			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			_, err := conn.ExecContext(ctx, `EXECUTE p_txt_empty USING @doc, @pat`)
			expectMySQLError(t, err, 1210, "HY000", "text-prepare-empty-escape-under-nbe")

			exec(t, "SET SESSION sql_mode = ''")
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, queryNullString(t, `EXECUTE p_txt_empty USING @doc, @pat`))

			// Binary protocol COM_STMT_PREPARE/COM_STMT_EXECUTE across sql_mode flips.
			stmtOmit, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH(?, 'one', ?)`)
			require.NoError(t, err)
			defer stmtOmit.Close()

			const rawDoc = `["a%b", "a\\XYZb"]`
			const rawPat = `a\%b`
			var got sql.NullString
			require.NoError(t, stmtOmit.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, got)

			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			require.NoError(t, stmtOmit.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, got)

			exec(t, "SET SESSION sql_mode = ''")
			require.NoError(t, stmtOmit.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, got)

			// Binary protocol with explicit NULL escape keeps '\' across NBE toggle.
			stmtNullEsc, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH(?, 'one', ?, NULL)`)
			require.NoError(t, err)
			defer stmtNullEsc.Close()
			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			require.NoError(t, stmtNullEsc.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, got)
			exec(t, "SET SESSION sql_mode = ''")

			// Binary protocol with explicit '' escape fails under NBE and recovers after clearing NBE.
			stmtEmptyEsc, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH(?, 'one', ?, '')`)
			require.NoError(t, err)
			defer stmtEmptyEsc.Close()
			require.NoError(t, stmtEmptyEsc.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, got)

			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			err = stmtEmptyEsc.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got)
			expectMySQLError(t, err, 1210, "HY000", "binary-prepare-empty-escape-under-nbe")

			exec(t, "SET SESSION sql_mode = ''")
			require.NoError(t, stmtEmptyEsc.QueryRowContext(ctx, rawDoc, rawPat).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, got)

			// Binary protocol prepared doc rejects integer parameter with 3146 and recovers on text.
			err = stmtOmit.QueryRowContext(ctx, int64(42), "42").Scan(&got)
			expectMySQLError(t, err, 3146, "22032", "binary-prepare-int-doc")
			require.NoError(t, stmtOmit.QueryRowContext(ctx, `["42"]`, "42").Scan(&got))
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, got)

			// Text protocol prepared doc rejects non-NULL binary with 3144, while NULL binary yields NULL.
			exec(t, `SET @bin_doc = CAST('["a"]' AS BINARY), @bin_null = CAST(NULL AS BINARY), @a_pat = 'a'`)
			_, err = conn.ExecContext(ctx, `EXECUTE p_txt_omit USING @bin_doc, @a_pat`)
			expectMySQLError(t, err, 3144, "22032", "text-prepare-binary-doc")
			require.False(t, queryNullString(t, `EXECUTE p_txt_omit USING @bin_null, @a_pat`).Valid)

			// Binary protocol prepared NULL doc yields NULL; binary CAST(? AS BINARY) returns NULL on NULL and 3144 on non-NULL.
			require.NoError(t, stmtOmit.QueryRowContext(ctx, nil, "a").Scan(&got))
			require.False(t, got.Valid)
			stmtBinDoc, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH(CAST(? AS BINARY), 'one', ?)`)
			require.NoError(t, err)
			defer stmtBinDoc.Close()
			require.NoError(t, stmtBinDoc.QueryRowContext(ctx, nil, "a").Scan(&got))
			require.False(t, got.Valid)
			err = stmtBinDoc.QueryRowContext(ctx, `["a"]`, "a").Scan(&got)
			expectMySQLError(t, err, 3144, "22032", "binary-prepare-cast-binary-doc")
		})

		t.Run("plan-cache-sql-mode-isolation", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode = ''")
			exec(t, "CREATE TABLE pc_t (id INT PRIMARY KEY, doc JSON, pat VARCHAR(32))")
			exec(t, `INSERT INTO pc_t VALUES (1, '["a%b", "a\\\\XYZb"]', 'a\\%b')`)

			const query = `SELECT JSON_SEARCH(doc, 'one', pat) FROM pc_t WHERE id = 1`
			// Execute twice to populate and hit the session plan cache in normal mode.
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, queryNullString(t, query))
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, queryNullString(t, query))

			// Switch to NO_BACKSLASH_ESCAPES; identical query text must not reuse stale cached plan.
			exec(t, "SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, queryNullString(t, query))
			require.Equal(t, sql.NullString{String: `"$[1]"`, Valid: true}, queryNullString(t, query))

			// Switch back to normal mode; must not reuse stale NBE plan.
			exec(t, "SET SESSION sql_mode = ''")
			require.Equal(t, sql.NullString{String: `"$[0]"`, Valid: true}, queryNullString(t, query))
		})

		t.Run("paths-overlap-dynamic-and-errors", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode = ''")
			for _, tc := range []struct {
				name string
				sql  string
				want string
				null bool
			}{
				{
					name: "overlapping-filters-deduplicated",
					sql:  `SELECT JSON_SEARCH('{"a": ["x", "y"], "b": {"x": "x"}}', 'all', 'x', NULL, '$', '$.a', '$.*', '$**.x')`,
					want: `["$.a[0]", "$.b.x"]`,
				},
				{
					name: "range-and-last-minus-1",
					sql:  `SELECT JSON_SEARCH('["a", "b", "c", "b"]', 'all', 'b', NULL, '$[0 to 2]', '$[last-1]')`,
					want: `"$[1]"`,
				},
				{
					name: "range-equal-zero-to-zero",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[0 to 0]')`,
					want: `"$[0]"`,
				},
				{
					name: "range-equal-one-to-one",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'other', NULL, '$[1 to 1]')`,
					want: `"$[1]"`,
				},
				{
					name: "range-equal-last-to-last",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'other', NULL, '$[last to last]')`,
					want: `"$[1]"`,
				},
				{
					name: "range-equal-last-minus-1-to-last-minus-1",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[last-1 to last-1]')`,
					want: `"$[0]"`,
				},
				{
					name: "range-mixed-zero-to-last",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'all', '%', NULL, '$[0 to last]')`,
					want: `["$[0]", "$[1]"]`,
				},
				{
					name: "range-mixed-one-to-last-minus-1-match",
					sql:  `SELECT JSON_SEARCH('["hit","other","hit"]', 'one', 'other', NULL, '$[1 to last-1]')`,
					want: `"$[1]"`,
				},
				{
					name: "range-mixed-one-to-last-minus-1-empty-null",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'other', NULL, '$[1 to last-1]')`,
					null: true,
				},
				{
					name: "range-mixed-last-minus-1-to-one",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[last-1 to 1]')`,
					want: `"$[0]"`,
				},
				{
					name: "range-mixed-last-minus-2-to-5",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'all', '%', NULL, '$[last-2 to 5]')`,
					want: `["$[0]", "$[1]"]`,
				},
				{
					name: "range-ws-tab-before-to-cr-repro",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, CONCAT('$[0', CHAR(9), 'to 1]'))`,
					want: `"$[0]"`,
				},
				{
					name: "range-ws-newline-cr-around-to",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'other', NULL, CONCAT('$[0', CHAR(10), 'to', CHAR(13), '1]'))`,
					want: `"$[1]"`,
				},
				{
					name: "range-ws-vtab-ff-around-to",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, CONCAT('$[0', CHAR(11), 'to', CHAR(12), '1]'))`,
					want: `"$[0]"`,
				},
				{
					name: "range-ws-tabs-newlines-last-minus-and-outer",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'all', '%', NULL, CONCAT(' ', CHAR(9), CHAR(10), '$[', CHAR(9), 'last', CHAR(13), '-', CHAR(11), '1', CHAR(12), 'to', CHAR(9), 'last', CHAR(10), ']', CHAR(13), CHAR(10)))`,
					want: `["$[0]", "$[1]"]`,
				},
				{
					name: "range-ws-equal-and-mixed-origin",
					sql:  `SELECT JSON_SEARCH('["hit","other"]', 'all', '%', NULL, CONCAT('$[0', CHAR(9), 'to', CHAR(10), '0]'), CONCAT('$[last-1', CHAR(9), 'to', CHAR(10), '1]'))`,
					want: `["$[0]", "$[1]"]`,
				},
				{
					name: "double-star-dedup-single-string",
					sql:  `SELECT JSON_SEARCH('{"x": {"x": "hit"}}', 'all', 'hit', NULL, '$**.x')`,
					want: `"$.x.x"`,
				},
				{
					name: "no-autowrap-object-index-0",
					sql:  `SELECT JSON_SEARCH('{"a":"hit"}', 'one', 'hit', NULL, '$[0].a')`,
					null: true,
				},
				{
					name: "no-autowrap-scalar-last",
					sql:  `SELECT JSON_SEARCH('{"a":"hit"}', 'all', 'hit', NULL, '$.a[last]')`,
					null: true,
				},
				{
					name: "no-autowrap-object-range",
					sql:  `SELECT JSON_SEARCH('{"a":"hit"}', 'all', 'hit', NULL, '$[0 to 1].a')`,
					null: true,
				},
				{
					name: "no-autowrap-double-star-index-0",
					sql:  `SELECT JSON_SEARCH('{"a":"hit"}', 'all', 'hit', NULL, '$**[0]')`,
					null: true,
				},
				{
					name: "actual-array-index-0-matches",
					sql:  `SELECT JSON_SEARCH('["hit"]', 'one', 'hit', NULL, '$[0]')`,
					want: `"$[0]"`,
				},
				{
					name: "null-path-returns-null-even-after-match-in-one",
					sql:  `SELECT JSON_SEARCH('{"a": "hit"}', 'one', 'hit', NULL, '$.a', NULL)`,
					null: true,
				},
				{
					name: "null-path-before-malformed-returns-null",
					sql:  `SELECT JSON_SEARCH('{"a": "hit"}', 'one', 'hit', NULL, NULL, '$[')`,
					null: true,
				},
				{
					name: "null-search-with-null-path-before-malformed-returns-null",
					sql:  `SELECT JSON_SEARCH('["x"]', 'one', NULL, NULL, NULL, '$[')`,
					null: true,
				},
				{
					name: "null-search-with-valid-path-returns-null",
					sql:  `SELECT JSON_SEARCH('["x"]', 'one', NULL, NULL, '$')`,
					null: true,
				},
				{
					name: "null-doc-before-bad-mode-and-bad-path-returns-null",
					sql:  `SELECT JSON_SEARCH(NULL, 'bad', NULL, NULL, '$[')`,
					null: true,
				},
				{
					name: "null-mode-before-bad-path-returns-null",
					sql:  `SELECT JSON_SEARCH('["x"]', NULL, 'x', NULL, '$[')`,
					null: true,
				},
				{
					name: "cast-null-as-binary-returns-null",
					sql:  `SELECT JSON_SEARCH(CAST(NULL AS BINARY), 'one', 'x')`,
					null: true,
				},
				{
					name: "cast-null-as-blob-returns-null",
					sql:  `SELECT JSON_SEARCH(CAST(NULL AS BLOB), 'one', 'x')`,
					null: true,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := queryNullString(t, tc.sql)
					require.Equal(t, sql.NullString{String: tc.want, Valid: !tc.null}, got)
				})
			}

			for _, tc := range []struct {
				name  string
				sql   string
				code  uint16
				state string
			}{
				{"insufficient-args-0", `SELECT JSON_SEARCH()`, 1582, "42000"},
				{"insufficient-args-2", `SELECT JSON_SEARCH('["a"]', 'one')`, 1582, "42000"},
				{"invalid-json-text", `SELECT JSON_SEARCH('{bad}', 'one', 'a')`, 3141, "22032"},
				{"invalid-doc-int", `SELECT JSON_SEARCH(123, 'one', '123')`, 3146, "22032"},
				{"invalid-doc-bool", `SELECT JSON_SEARCH(true, 'one', 'true')`, 3146, "22032"},
				{"invalid-doc-date", `SELECT JSON_SEARCH(CAST('2026-01-01' AS DATE), 'one', '2026')`, 3146, "22032"},
				{"invalid-doc-binary", `SELECT JSON_SEARCH(CAST('["a"]' AS BINARY), 'one', 'a')`, 3144, "22032"},
				{"invalid-doc-blob", `SELECT JSON_SEARCH(CAST('["a"]' AS BLOB), 'one', 'a')`, 3144, "22032"},
				{"invalid-one-or-all", `SELECT JSON_SEARCH('["a"]', 'both', 'a')`, 3154, "42000"},
				{"invalid-path-syntax", `SELECT JSON_SEARCH('["a"]', 'one', 'a', NULL, 'no-dollar')`, 3143, "42000"},
				{"invalid-unquoted-symbol-path", `SELECT JSON_SEARCH('{"×":"hit"}', 'one', 'hit', NULL, '$.×')`, 3143, "42000"},
				{"invalid-unquoted-emoji-path", `SELECT JSON_SEARCH('{"😀":"hit"}', 'one', 'hit', NULL, '$.😀')`, 3143, "42000"},
				{"invalid-path-before-null-search", `SELECT JSON_SEARCH('["x"]', 'one', NULL, NULL, '$[')`, 3143, "42000"},
				{"valid-then-invalid-path-before-null-search", `SELECT JSON_SEARCH('["x"]', 'one', NULL, NULL, '$', '$[')`, 3143, "42000"},
				{"invalid-json-before-null-mode", `SELECT JSON_SEARCH('{bad}', NULL, 'x')`, 3141, "22032"},
				{"invalid-mode-before-null-search", `SELECT JSON_SEARCH('["x"]', 'bad', NULL)`, 3154, "42000"},
				{"invalid-path-after-match-in-one", `SELECT JSON_SEARCH('{"a": "hit"}', 'one', 'hit', NULL, '$.a', '$[')`, 3143, "42000"},
				{"invalid-path-before-null", `SELECT JSON_SEARCH('{"a": "hit"}', 'one', 'hit', NULL, '$[', NULL)`, 3143, "42000"},
				{"reversed-numeric-range-after-match", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[0]', '$[2 to 1]')`, 3143, "42000"},
				{"reversed-numeric-range-single", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[2 to 1]')`, 3143, "42000"},
				{"reversed-numeric-range-null-search", `SELECT JSON_SEARCH('["hit","other"]', 'one', NULL, NULL, '$[2 to 1]')`, 3143, "42000"},
				{"reversed-numeric-range-1-to-0", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[1 to 0]')`, 3143, "42000"},
				{"reversed-last-range-last-to-last-1", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[last to last-1]')`, 3143, "42000"},
				{"reversed-last-range-last-1-to-last-2", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[last-1 to last-2]')`, 3143, "42000"},
				{"reversed-numeric-range-nested-double-star", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$**.a[2 to 1]')`, 3143, "42000"},
				{"range-missing-ws-before-to", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[0to 1]')`, 3143, "42000"},
				{"range-missing-ws-after-to", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[0 to1]')`, 3143, "42000"},
				{"range-uppercase-TO", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, '$[0 TO 1]')`, 3143, "42000"},
				{"reversed-numeric-range-tab-newline", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, CONCAT('$[2', CHAR(9), 'to', CHAR(10), '1]'))`, 3143, "42000"},
				{"reversed-last-range-tab-newline", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, CONCAT('$[last', CHAR(9), 'to', CHAR(10), 'last-1]'))`, 3143, "42000"},
				{"range-non-ws-control-char-backspace", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, CONCAT('$[0', CHAR(8), 'to 1]'))`, 3143, "42000"},
				{"range-non-ws-control-char-nul", `SELECT JSON_SEARCH('["hit","other"]', 'one', 'hit', NULL, CONCAT('$[0', CHAR(0), 'to 1]'))`, 3143, "42000"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					_, err := conn.ExecContext(ctx, tc.sql)
					expectMySQLError(t, err, tc.code, tc.state, tc.name)
				})
			}

			// Binary column table: NULL row returns SQL NULL, non-NULL row raises 3144/22032.
			exec(t, "CREATE TABLE js_null_doc (id INT PRIMARY KEY, b VARBINARY(16))")
			exec(t, `INSERT INTO js_null_doc VALUES (1, NULL), (2, CAST('["x"]' AS BINARY))`)
			require.False(t, queryNullString(t, `SELECT JSON_SEARCH(b, 'one', 'x') FROM js_null_doc WHERE id = 1`).Valid)
			_, err := conn.ExecContext(ctx, `SELECT JSON_SEARCH(b, 'one', 'x') FROM js_null_doc WHERE id = 2`)
			expectMySQLError(t, err, 3144, "22032", "binary-column-non-null")
		})

		t.Run("table-scan-multi-row-and-prepared-paths", func(t *testing.T) {
			exec(t, "SET SESSION sql_mode = ''")
			exec(t, "CREATE TABLE docs (id INT PRIMARY KEY, doc JSON, raw VARCHAR(128), pat VARCHAR(32), path_filter VARCHAR(32))")
			exec(t, `INSERT INTO docs VALUES
				(1, '{"a": "alpha", "b": ["alpha", "beta"]}', '{"a": "alpha"}', 'al%', '$'),
				(2, '{"a": "alpha", "b": ["alpha", "beta"]}', '{"a": "alpha"}', 'al%', '$.b'),
				(3, '{"a": "gamma"}', '{"a": "gamma"}', 'al%', '$'),
				(4, NULL, NULL, 'al%', '$'),
				(5, '{"a": "alpha"}', '{"a": "alpha"}', 'al%', NULL)`)

			rows, err := conn.QueryContext(ctx, `SELECT id, JSON_SEARCH(doc, 'all', pat, NULL, path_filter), JSON_SEARCH(raw, 'one', pat) FROM docs ORDER BY id`)
			require.NoError(t, err)
			defer rows.Close()

			type rowExpect struct {
				id       int
				fromJSON sql.NullString
				fromText sql.NullString
			}
			want := []rowExpect{
				{1, sql.NullString{String: `["$.a", "$.b[0]"]`, Valid: true}, sql.NullString{String: `"$.a"`, Valid: true}},
				{2, sql.NullString{String: `"$.b[0]"`, Valid: true}, sql.NullString{String: `"$.a"`, Valid: true}},
				{3, sql.NullString{}, sql.NullString{}},
				{4, sql.NullString{}, sql.NullString{}},
				{5, sql.NullString{}, sql.NullString{String: `"$.a"`, Valid: true}},
			}
			idx := 0
			for rows.Next() {
				var id int
				var gotJSON, gotText sql.NullString
				require.NoError(t, rows.Scan(&id, &gotJSON, &gotText))
				require.Less(t, idx, len(want))
				require.Equal(t, want[idx].id, id)
				require.Equal(t, want[idx].fromJSON, gotJSON)
				require.Equal(t, want[idx].fromText, gotText)
				idx++
			}
			require.Equal(t, len(want), idx)
			require.NoError(t, rows.Err())

			// Prepared statement with dynamic path parameter.
			stmtPath, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH('{"a": "x", "b": ["x", "y"]}', 'all', ?, NULL, ?)`)
			require.NoError(t, err)
			defer stmtPath.Close()
			var got sql.NullString
			require.NoError(t, stmtPath.QueryRowContext(ctx, "x", "$.b").Scan(&got))
			require.Equal(t, sql.NullString{String: `"$.b[0]"`, Valid: true}, got)
			require.NoError(t, stmtPath.QueryRowContext(ctx, "x", "$").Scan(&got))
			require.Equal(t, sql.NullString{String: `["$.a", "$.b[0]"]`, Valid: true}, got)
			require.NoError(t, stmtPath.QueryRowContext(ctx, "x", nil).Scan(&got))
			require.False(t, got.Valid)

			// Dynamic/prepared path with JSON unicode escapes in normal SQL mode.
			stmtUniPath, err := conn.PrepareContext(ctx, `SELECT JSON_SEARCH('{"a":"hit","×":"hit"}', 'one', 'hit', NULL, ?)`)
			require.NoError(t, err)
			defer stmtUniPath.Close()
			require.NoError(t, stmtUniPath.QueryRowContext(ctx, `$.\u0061`).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$.a"`, Valid: true}, got)
			require.NoError(t, stmtUniPath.QueryRowContext(ctx, `$.a`).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$.a"`, Valid: true}, got)
			require.NoError(t, stmtUniPath.QueryRowContext(ctx, `$."\u00d7"`).Scan(&got))
			require.Equal(t, sql.NullString{String: `"$.\"×\""`, Valid: true}, got)
			err = stmtUniPath.QueryRowContext(ctx, `$.\u00d7`).Scan(&got)
			expectMySQLError(t, err, 3143, "42000", "prepared-unquoted-unicode-escape-symbol")
		})
	})
}
