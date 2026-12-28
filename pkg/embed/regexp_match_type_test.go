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

func TestRegexpMatchTypeAndCapturesOverMySQLProtocol(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const database = "regexp_match_type_test_db"
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("DROP DATABASE IF EXISTS " + database)
		exec("CREATE DATABASE " + database)
		defer func() {
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+database)
		}()
		exec("USE " + database)

		t.Run("return_option_bounds", func(t *testing.T) {
			for _, suffix := range []string{"", ", 'c'"} {
				for _, subject := range []string{"'abc'", "NULL"} {
					for _, option := range []string{
						"0", "1", "NULL", "'0'", "'1'", "0.0", "1.0",
						"127", "128", "256", "-129", "18446744073709551615",
						"'128'", "'-129'", "128.0", "-129.0", "2e0",
					} {
						q := fmt.Sprintf("SELECT REGEXP_INSTR(%s, 'b', 1, 1, %s%s)", subject, option, suffix)
						var pos sql.NullInt64
						err := conn.QueryRowContext(ctx, q).Scan(&pos)
						switch option {
						case "0", "1", "NULL", "'0'", "'1'", "0.0", "1.0":
							require.NoError(t, err, q)
							if subject == "NULL" || option == "NULL" {
								require.False(t, pos.Valid, q)
							} else {
								want := int64(2)
								if option == "1" || option == "'1'" || option == "1.0" {
									want = 3
								}
								require.Equal(t, sql.NullInt64{Int64: want, Valid: true}, pos, q)
							}
							continue
						}
						var serverErr *mysql.MySQLError
						require.ErrorAs(t, err, &serverErr, q)
						require.Equal(t, uint16(1210), serverErr.Number, q)
						require.Equal(t, "HY000", string(serverErr.SQLState[:]), q)
					}
				}
			}
		})

		t.Run("match_type_flags_and_precedence", func(t *testing.T) {
			var iPos, cPos, icPos, ciPos, emptyPos, muLF, muCR, dotN, dotC, endOpt int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'i'),
					REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'c'),
					REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'ic'),
					REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'ci'),
					REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, ''),
					REGEXP_INSTR('a\nb', '^b', 1, 1, 0, 'mu'),
					REGEXP_INSTR('a\rb', '^b', 1, 1, 0, 'mu'),
					REGEXP_INSTR('a\nb', 'a.b', 1, 1, 0, 'n'),
					REGEXP_INSTR('a\nb', 'a.b', 1, 1, 0, 'c'),
					REGEXP_INSTR('Abc abc', 'abc', 1, 1, 1, 'i')
			`).Scan(&iPos, &cPos, &icPos, &ciPos, &emptyPos, &muLF, &muCR, &dotN, &dotC, &endOpt))
			require.Equal(t, int64(1), iPos)
			require.Equal(t, int64(5), cPos)
			require.Equal(t, int64(5), icPos)
			require.Equal(t, int64(1), ciPos)
			require.Equal(t, int64(5), emptyPos)
			require.Equal(t, int64(3), muLF)
			require.Equal(t, int64(0), muCR)
			require.Equal(t, int64(1), dotN)
			require.Equal(t, int64(0), dotC)
			require.Equal(t, int64(4), endOpt)

			var subI, subC, subM, subN, subZero sql.NullString
			var subNoMatch sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_SUBSTR('Abc abc', 'abc', 1, 1, 'i'),
					REGEXP_SUBSTR('Abc abc', 'abc', 1, 1, 'c'),
					REGEXP_SUBSTR('a\nb', '^b', 3, 1, 'm'),
					REGEXP_SUBSTR('a\nb', 'a.b', 1, 1, 'n'),
					REGEXP_SUBSTR('a\nb', '^', 3, 1, 'm'),
					REGEXP_SUBSTR('a\nb', '^b', 3, 1, 'c')
			`).Scan(&subI, &subC, &subM, &subN, &subZero, &subNoMatch))
			require.True(t, subI.Valid && subI.String == "Abc")
			require.True(t, subC.Valid && subC.String == "abc")
			require.True(t, subM.Valid && subM.String == "b")
			require.True(t, subN.Valid && subN.String == "a\nb")
			require.True(t, subZero.Valid && subZero.String == "")
			require.False(t, subNoMatch.Valid)

			var repI, repC, repM, repSingle, repN, repU string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_REPLACE('Abc abc', 'abc', 'X', 1, 0, 'i'),
					REGEXP_REPLACE('Abc abc', 'abc', 'X', 1, 0, 'c'),
					REGEXP_REPLACE('a\nb', '^b', 'X', 3, 1, 'm'),
					REGEXP_REPLACE('a\nb', '^b', 'X', 3, 1, 'c'),
					REGEXP_REPLACE('a\nb', 'a.b', 'X', 1, 0, 'n'),
					REGEXP_REPLACE('a\nb', '^b', 'X', 1, 0, 'mu')
			`).Scan(&repI, &repC, &repM, &repSingle, &repN, &repU))
			require.Equal(t, "X X", repI)
			require.Equal(t, "Abc X", repC)
			require.Equal(t, "a\nX", repM)
			require.Equal(t, "a\nb", repSingle)
			require.Equal(t, "X", repN)
			require.Equal(t, "a\nX", repU)

			var likeLF, likeCR int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE('a\nb', '^b', 'mu'),
					REGEXP_LIKE('a\rb', '^b', 'mu')
			`).Scan(&likeLF, &likeCR))
			require.Equal(t, int64(1), likeLF)
			require.Equal(t, int64(0), likeCR)
		})

		t.Run("null_and_invalid_match_type", func(t *testing.T) {
			var instrNull, likeNull sql.NullInt64
			var substrNull, replaceNull sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR('Abc', 'abc', 1, 1, 0, NULL),
					REGEXP_SUBSTR('Abc', 'abc', 1, 1, NULL),
					REGEXP_REPLACE('Abc', 'abc', 'X', 1, 0, NULL),
					REGEXP_LIKE('Abc', 'abc', NULL)
			`).Scan(&instrNull, &substrNull, &replaceNull, &likeNull))
			require.False(t, instrNull.Valid)
			require.False(t, substrNull.Valid)
			require.False(t, replaceNull.Valid)
			require.False(t, likeNull.Valid)

			for _, q := range []string{
				"SELECT REGEXP_INSTR('Abc', 'abc', 1, 1, 0, 'z')",
				"SELECT REGEXP_SUBSTR('Abc', 'abc', 1, 1, 'z')",
				"SELECT REGEXP_REPLACE('Abc', 'abc', 'X', 1, 0, 'z')",
				"SELECT REGEXP_LIKE('Abc', 'abc', 'z')",
				"SELECT REGEXP_INSTR(NULL, 'abc', 1, 1, 0, 'z')",
				"SELECT REGEXP_SUBSTR(NULL, 'abc', 1, 1, 'z')",
				"SELECT REGEXP_REPLACE(NULL, 'abc', 'X', 1, 0, 'z')",
				"SELECT REGEXP_LIKE(NULL, 'abc', 'z')",
			} {
				var dummy any
				err := conn.QueryRowContext(ctx, q).Scan(&dummy)
				require.Error(t, err, q)
			}
		})

		t.Run("non_const_per_row_match_type_and_case_mask", func(t *testing.T) {
			exec("DROP TABLE IF EXISTS t_regexp_mt")
			exec(`CREATE TABLE t_regexp_mt (
				id INT PRIMARY KEY,
				s VARCHAR(40),
				p VARCHAR(20),
				r VARCHAR(16),
				mt VARCHAR(8),
				active BOOL
			)`)
			exec(`INSERT INTO t_regexp_mt VALUES
				(1, 'Abc', 'abc', '<$0>', 'i', true),
				(2, 'Abc', 'abc', '<$0>', 'c', true),
				(3, 'abc', 'abc', '<$0>', 'u', true),
				(4, 'Abc', 'abc', '<$0>', 'ci', true),
				(5, 'Abc', 'abc', '<$0>', 'ic', true),
				(6, 'Abc', 'abc', '<$0>', NULL, true),
				(7, 'Abc', '[', '<$0>', 'invalid', false)
			`)

			rows, err := conn.QueryContext(ctx, `
				SELECT id,
					CASE WHEN active THEN REGEXP_LIKE(s, p, mt) END,
					CASE WHEN active THEN REGEXP_INSTR(s, p, 1, 1, 0, mt) END,
					CASE WHEN active THEN REGEXP_SUBSTR(s, p, 1, 1, mt) END,
					CASE WHEN active THEN REGEXP_REPLACE(s, p, r, 1, 0, mt) END
				FROM t_regexp_mt
				ORDER BY id
			`)
			require.NoError(t, err)
			defer rows.Close()

			type rowWant struct {
				id       int
				like     sql.NullInt64
				instr    sql.NullInt64
				substr   sql.NullString
				replaced sql.NullString
			}
			wants := []rowWant{
				{1, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullString{String: "Abc", Valid: true}, sql.NullString{String: "<Abc>", Valid: true}},
				{2, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}, sql.NullString{Valid: false}, sql.NullString{String: "Abc", Valid: true}},
				{3, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullString{String: "abc", Valid: true}, sql.NullString{String: "<abc>", Valid: true}},
				{4, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullString{String: "Abc", Valid: true}, sql.NullString{String: "<Abc>", Valid: true}},
				{5, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}, sql.NullString{Valid: false}, sql.NullString{String: "Abc", Valid: true}},
				{6, sql.NullInt64{Valid: false}, sql.NullInt64{Valid: false}, sql.NullString{Valid: false}, sql.NullString{Valid: false}},
				{7, sql.NullInt64{Valid: false}, sql.NullInt64{Valid: false}, sql.NullString{Valid: false}, sql.NullString{Valid: false}},
			}
			var got []rowWant
			for rows.Next() {
				var r rowWant
				require.NoError(t, rows.Scan(&r.id, &r.like, &r.instr, &r.substr, &r.replaced))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, wants, got)
		})

		t.Run("replace_captures_escapes_utf8_and_empty_subject", func(t *testing.T) {
			var swapped, whole, named, optUnmatched, escDollar, escSlash, escDigit1, escDigit0 string
			var lazyNoMatch, utf8CI, utf8Pos, zeroWidth, emptySubj, quotedAll, quotedPos string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_REPLACE('ab', '(a)(b)', '$2$1'),
					REGEXP_REPLACE('ab', '(a)(b)', '<$0>'),
					REGEXP_REPLACE('matrix', '(?P<word>[a-z]+)', '<${word}>'),
					REGEXP_REPLACE('b', '(a)?b', '$1x'),
					REGEXP_REPLACE('a', '(a)', '\\$1'),
					REGEXP_REPLACE('a', '(a)', '\\\\'),
					REGEXP_REPLACE('ab', '(a)(b)', '\\1'),
					REGEXP_REPLACE('ab', '(a)(b)', '\\0'),
					REGEXP_REPLACE('a', 'z', '$9'),
					REGEXP_REPLACE('Äbc äbc', '(äbc)', '<$1>', 1, 0, 'i'),
					REGEXP_REPLACE('猫é猫é猫', '(é猫)', '<$1>', 2, 0, 'c'),
					REGEXP_REPLACE('abc', 'a*', 'X', 1, 0),
					REGEXP_REPLACE('', '^$', 'X'),
					REGEXP_REPLACE('a.a.', '(a)\\Q.', '$1', 1, 0),
					REGEXP_REPLACE('xa.a.', '(a)\\Q.', '$1', 2, 1)
			`).Scan(
				&swapped, &whole, &named, &optUnmatched, &escDollar, &escSlash, &escDigit1, &escDigit0,
				&lazyNoMatch, &utf8CI, &utf8Pos, &zeroWidth, &emptySubj, &quotedAll, &quotedPos,
			))
			require.Equal(t, "ba", swapped)
			require.Equal(t, "<ab>", whole)
			require.Equal(t, "<matrix>", named)
			require.Equal(t, "x", optUnmatched)
			require.Equal(t, "$1", escDollar)
			require.Equal(t, `\`, escSlash)
			require.Equal(t, "1", escDigit1)
			require.Equal(t, "0", escDigit0)
			require.Equal(t, "a", lazyNoMatch)
			require.Equal(t, "<Äbc> <äbc>", utf8CI)
			require.Equal(t, "猫<é猫><é猫>", utf8Pos)
			require.Equal(t, "XXbXcX", zeroWidth)
			require.Equal(t, "", emptySubj)
			require.Equal(t, "aa", quotedAll)
			require.Equal(t, "xaa.", quotedPos)

			var utf8Instr int64
			var utf8Substr string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR('猫😀a猫', 'A', 2, 1, 0, 'i'),
					REGEXP_SUBSTR('猫😀Ä猫', 'ä', 2, 1, 'i')
			`).Scan(&utf8Instr, &utf8Substr))
			require.Equal(t, int64(3), utf8Instr)
			require.Equal(t, "Ä", utf8Substr)

			for _, bad := range []string{"$", "$$", "$x", "${}", "${missing}", "$2"} {
				var out string
				err := conn.QueryRowContext(ctx, "SELECT REGEXP_REPLACE('a', '(a)', ?)", bad).Scan(&out)
				require.Error(t, err, "bad template %q must error when matched", bad)
			}
		})

		t.Run("sql_prepare_and_native_prepare_rebind", func(t *testing.T) {
			exec(`PREPARE stmt_mt FROM 'SELECT REGEXP_INSTR(?, ?, 1, 1, 0, ?), REGEXP_SUBSTR(?, ?, 1, 1, ?), REGEXP_REPLACE(?, ?, ''<$0>'', 1, 0, ?)'`)
			defer func() {
				_, _ = conn.ExecContext(ctx, "DEALLOCATE PREPARE stmt_mt")
			}()
			exec("SET @s = 'Abc abc'")
			exec("SET @p = 'abc'")

			exec("SET @m = 'i'")
			var pos int64
			var sub, rep sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE stmt_mt USING @s, @p, @m, @s, @p, @m, @s, @p, @m").Scan(&pos, &sub, &rep))
			require.Equal(t, int64(1), pos)
			require.True(t, sub.Valid && sub.String == "Abc")
			require.True(t, rep.Valid && rep.String == "<Abc> <abc>")

			exec("SET @m = 'c'")
			require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE stmt_mt USING @s, @p, @m, @s, @p, @m, @s, @p, @m").Scan(&pos, &sub, &rep))
			require.Equal(t, int64(5), pos)
			require.True(t, sub.Valid && sub.String == "abc")
			require.True(t, rep.Valid && rep.String == "Abc <abc>")

			// Native MySQL protocol prepared statement with changing replacement & match_type.
			nativeStmt, err := conn.PrepareContext(ctx, `
				SELECT
					REGEXP_INSTR(?, ?, 1, 1, 0, ?),
					REGEXP_SUBSTR(?, ?, 1, 1, ?),
					REGEXP_REPLACE(?, ?, ?, 1, 0, ?)
			`)
			require.NoError(t, err)
			defer nativeStmt.Close()

			require.NoError(t, nativeStmt.QueryRowContext(ctx,
				"Abc abc", "(a)(bc)", "i",
				"Abc abc", "(a)(bc)", "i",
				"Abc abc", "(a)(bc)", "$2$1", "i",
			).Scan(&pos, &sub, &rep))
			require.Equal(t, int64(1), pos)
			require.True(t, sub.Valid && sub.String == "Abc")
			require.True(t, rep.Valid && rep.String == "bcA bca")

			require.NoError(t, nativeStmt.QueryRowContext(ctx,
				"Abc abc", "(a)(bc)", "c",
				"Abc abc", "(a)(bc)", "c",
				"Abc abc", "(a)(bc)", "<$0>", "c",
			).Scan(&pos, &sub, &rep))
			require.Equal(t, int64(5), pos)
			require.True(t, sub.Valid && sub.String == "abc")
			require.True(t, rep.Valid && rep.String == "Abc <abc>")

			var nullPos sql.NullInt64
			require.NoError(t, nativeStmt.QueryRowContext(ctx,
				"Abc abc", "(a)(bc)", nil,
				"Abc abc", "(a)(bc)", nil,
				"Abc abc", "(a)(bc)", "$2$1", nil,
			).Scan(&nullPos, &sub, &rep))
			require.False(t, nullPos.Valid)
			require.False(t, sub.Valid)
			require.False(t, rep.Valid)
		})

		t.Run("wide_multiline_m_vs_mu_separator_matrix", func(t *testing.T) {
			exec("DROP TABLE IF EXISTS t_regexp_line_sep")
			exec("CREATE TABLE t_regexp_line_sep (id INT PRIMARY KEY, name VARCHAR(8), s VARCHAR(16))")
			exec(`INSERT INTO t_regexp_line_sep VALUES
				(1, 'cr',   CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b')),
				(2, 'lf',   CONCAT('a', CONVERT(CHAR(10) USING utf8mb4), 'b')),
				(3, 'crlf', CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b')),
				(4, 'vt',   CONCAT('a', CONVERT(CHAR(11) USING utf8mb4), 'b')),
				(5, 'ff',   CONCAT('a', CONVERT(CHAR(12) USING utf8mb4), 'b')),
				(6, 'nel',  CONCAT('a', CONVERT(UNHEX('C285') USING utf8mb4), 'b')),
				(7, 'ls',   CONCAT('a', CONVERT(UNHEX('E280A8') USING utf8mb4), 'b')),
				(8, 'ps',   CONCAT('a', CONVERT(UNHEX('E280A9') USING utf8mb4), 'b'))
			`)

			rows, err := conn.QueryContext(ctx, `
				SELECT id, name,
					REGEXP_LIKE(s, '^b', 'm'),
					REGEXP_LIKE(s, '^b', 'mu'),
					REGEXP_INSTR(s, '^b', 1, 1, 0, 'm'),
					REGEXP_INSTR(s, '^b', 1, 1, 0, 'mu'),
					HEX(REGEXP_SUBSTR(s, '^b', 1, 1, 'm')),
					HEX(REGEXP_SUBSTR(s, '^b', 1, 1, 'mu')),
					HEX(REGEXP_REPLACE(s, '^b', 'X', 1, 0, 'm')),
					HEX(REGEXP_REPLACE(s, '^b', 'X', 1, 0, 'mu'))
				FROM t_regexp_line_sep
				ORDER BY id
			`)
			require.NoError(t, err)
			defer rows.Close()

			type sepRow struct {
				id                int
				name              string
				likeM, likeMU     int64
				instrM, instrMU   int64
				substrM, substrMU sql.NullString
				replM, replMU     string
			}
			wants := []sepRow{
				{1, "cr", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "610D58", "610D62"},
				{2, "lf", 1, 1, 3, 3, sql.NullString{String: "62", Valid: true}, sql.NullString{String: "62", Valid: true}, "610A58", "610A58"},
				{3, "crlf", 1, 1, 4, 4, sql.NullString{String: "62", Valid: true}, sql.NullString{String: "62", Valid: true}, "610D0A58", "610D0A58"},
				{4, "vt", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "610B58", "610B62"},
				{5, "ff", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "610C58", "610C62"},
				{6, "nel", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "61C28558", "61C28562"},
				{7, "ls", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "61E280A858", "61E280A862"},
				{8, "ps", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "61E280A958", "61E280A962"},
			}
			var got []sepRow
			for rows.Next() {
				var r sepRow
				require.NoError(t, rows.Scan(&r.id, &r.name, &r.likeM, &r.likeMU, &r.instrM, &r.instrMU, &r.substrM, &r.substrMU, &r.replM, &r.replMU))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, wants, got)
			exec("DROP TABLE t_regexp_line_sep")

			// Atomic CRLF + extended regexp2 lookaround under m vs mu.
			var crlfAtomic, r2CrM, r2CrMU, r2LsM, r2VtM int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b'), '^\\n', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'mu'),
					REGEXP_LIKE(CONCAT('a', CONVERT(UNHEX('E280A8') USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(11) USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'm')
			`).Scan(&crlfAtomic, &r2CrM, &r2CrMU, &r2LsM, &r2VtM))
			require.Equal(t, int64(0), crlfAtomic)
			require.Equal(t, int64(1), r2CrM)
			require.Equal(t, int64(0), r2CrMU)
			require.Equal(t, int64(1), r2LsM)
			require.Equal(t, int64(1), r2VtM)

			// Rebind m -> mu -> m on one prepared plan (cache isolation).
			modeStmt, err := conn.PrepareContext(ctx, `
				SELECT
					REGEXP_LIKE(?, '^b', ?),
					REGEXP_INSTR(?, '^b', 1, 1, 0, ?),
					REGEXP_SUBSTR(?, '^b', 1, 1, ?),
					HEX(REGEXP_REPLACE(?, '^b', 'X', 1, 0, ?))
			`)
			require.NoError(t, err)
			defer modeStmt.Close()
			crSubj := "a\rb"
			for _, tc := range []struct {
				mode   string
				like   int64
				instr  int64
				sub    sql.NullString
				repHex string
			}{
				{"m", 1, 3, sql.NullString{String: "b", Valid: true}, "610D58"},
				{"mu", 0, 0, sql.NullString{}, "610D62"},
				{"m", 1, 3, sql.NullString{String: "b", Valid: true}, "610D58"},
			} {
				var l, in int64
				var s sql.NullString
				var rh string
				require.NoError(t, modeStmt.QueryRowContext(ctx, crSubj, tc.mode, crSubj, tc.mode, crSubj, tc.mode, crSubj, tc.mode).Scan(&l, &in, &s, &rh))
				require.Equal(t, tc.like, l, tc.mode)
				require.Equal(t, tc.instr, in, tc.mode)
				require.Equal(t, tc.sub, s, tc.mode)
				require.Equal(t, tc.repHex, rh, tc.mode)
			}
		})

		t.Run("raw_pattern_validation_and_error_precedence", func(t *testing.T) {
			for _, q := range []string{
				"SELECT REGEXP_INSTR('abc', '', 1, 1, 0, 'i')",
				"SELECT REGEXP_SUBSTR('abc', '', 1, 1, 'i')",
				"SELECT REGEXP_REPLACE('abc', '', 'X', 1, 0, 'i')",
				"SELECT REGEXP_INSTR(NULL, '[', 1, 1, 0, 'i')",
				"SELECT REGEXP_SUBSTR(NULL, '[', 1, 1, 'i')",
				"SELECT REGEXP_REPLACE(NULL, '[', 'X', 1, 0, 'i')",
				"SELECT REGEXP_INSTR(NULL, '', 1, 1, 0, 'i')",
				"SELECT REGEXP_SUBSTR(NULL, '', 1, 1, 'i')",
				"SELECT REGEXP_REPLACE(NULL, '', 'X', 1, 0, 'i')",
				"SELECT REGEXP_REPLACE('abc', '[', NULL, 1, 0, 'i')",
				"SELECT REGEXP_LIKE(NULL, '[', 'i')",
				"SELECT REGEXP_LIKE(NULL, '', 'i')",
			} {
				var dummy any
				err := conn.QueryRowContext(ctx, q).Scan(&dummy)
				require.Error(t, err, q)
			}

			// Controls: NULL match_type, NULL pattern, valid pattern + NULL subject,
			// and legacy 4.2-dev REGEXP_SUBSTR empty-pattern compatibility.
			var instrNullMT, instrNullPat, instrNullSubj, likeNullSubj sql.NullInt64
			var subNullMT, subNullPat, repNullMT, repNullPat, legacySub2, legacySub4 sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR(NULL, '[', 1, 1, 0, NULL),
					REGEXP_INSTR('abc', NULL, 1, 1, 0, 'i'),
					REGEXP_INSTR(NULL, 'abc', 1, 1, 0, 'i'),
					REGEXP_LIKE(NULL, 'a(?=b)', 'i'),
					REGEXP_SUBSTR(NULL, '[', 1, 1, NULL),
					REGEXP_SUBSTR('abc', NULL, 1, 1, 'i'),
					REGEXP_REPLACE(NULL, '[', 'X', 1, 0, NULL),
					REGEXP_REPLACE('abc', NULL, 'X', 1, 0, 'i'),
					REGEXP_SUBSTR('Cat Cut Cot', ''),
					REGEXP_SUBSTR('Cat Cut Cot', '', 2, 1)
			`).Scan(&instrNullMT, &instrNullPat, &instrNullSubj, &likeNullSubj,
				&subNullMT, &subNullPat, &repNullMT, &repNullPat, &legacySub2, &legacySub4))
			require.False(t, instrNullMT.Valid)
			require.False(t, instrNullPat.Valid)
			require.False(t, instrNullSubj.Valid)
			require.False(t, likeNullSubj.Valid)
			require.False(t, subNullMT.Valid)
			require.False(t, subNullPat.Valid)
			require.False(t, repNullMT.Valid)
			require.False(t, repNullPat.Valid)
			require.False(t, legacySub2.Valid)
			require.False(t, legacySub4.Valid)
		})

		t.Run("r3_crlf_candidate_extended_syntax_and_substr_precedence", func(t *testing.T) {
			// R2-F1a: exact #31125 CRLF reference tuple (0, 1, 3, '0A78', 0, 1) plus REPLACE and extended regexp2.
			var sealedSingle, exemptRun, exemptInstr, assertionSealed, adjacentRun int64
			var exemptSubstrHex, exemptReplaceHex string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b'), '^\\n', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 'm'),
					REGEXP_INSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 1, 1, 0, 'm'),
					HEX(REGEXP_SUBSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 1, 1, 'm')),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\n$\\nx', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\n\\nx', 'm'),
					HEX(REGEXP_REPLACE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 'Z', 1, 0, 'm'))
			`).Scan(&sealedSingle, &exemptRun, &exemptInstr, &exemptSubstrHex, &assertionSealed, &adjacentRun, &exemptReplaceHex))
			require.Equal(t, int64(0), sealedSingle)
			require.Equal(t, int64(1), exemptRun)
			require.Equal(t, int64(3), exemptInstr)
			require.Equal(t, "0A78", exemptSubstrHex)
			require.Equal(t, int64(0), assertionSealed)
			require.Equal(t, int64(1), adjacentRun)
			require.Equal(t, "610D5A62", exemptReplaceHex)

			// Extended regexp2: CRLF exempt run, (?x) comment hiding (?-m), and nested POSIX class.
			var r2ExemptM, r2ExemptMU, r2XCommentM, r2XCommentMU, r2PosixM, r2PosixMU int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '(?=[\\s\\S])^\\nx', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '(?=[\\s\\S])^\\nx', 'mu'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b'), CONCAT('(?x)(?=b)# (?-m)', CONVERT(CHAR(10) USING utf8mb4), '^b'), 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b'), CONCAT('(?x)(?=b)# (?-m)', CONVERT(CHAR(10) USING utf8mb4), '^b'), 'mu'),
					REGEXP_LIKE('$z', '[[:alpha:]$](?=z)', 'm'),
					REGEXP_LIKE('$z', '[[:alpha:]$](?=z)', 'mu')
			`).Scan(&r2ExemptM, &r2ExemptMU, &r2XCommentM, &r2XCommentMU, &r2PosixM, &r2PosixMU))
			require.Equal(t, int64(1), r2ExemptM)
			require.Equal(t, int64(0), r2ExemptMU)
			require.Equal(t, int64(1), r2XCommentM)
			require.Equal(t, int64(0), r2XCommentMU)
			require.Equal(t, int64(1), r2PosixM)
			require.Equal(t, int64(1), r2PosixMU)

			// R2-F2: 5-arg REGEXP_SUBSTR malformed pattern precedes invalid pos/occurrence.
			for _, q := range []string{
				"SELECT REGEXP_SUBSTR('abc', '[', 0, 1, 'i')",
				"SELECT REGEXP_SUBSTR('abc', '[', 1, 0, 'i')",
			} {
				var dummy any
				err := conn.QueryRowContext(ctx, q).Scan(&dummy)
				require.Error(t, err, q)
				require.Contains(t, err.Error(), "missing closing ]", q)
				require.NotContains(t, err.Error(), "Incorrect parameters in the call to native function 'regexp_substr'", q)
			}
			// Legacy 4-arg control retains range-first error precedence.
			var dummy any
			err := conn.QueryRowContext(ctx, "SELECT REGEXP_SUBSTR('abc', '[', 0, 1)").Scan(&dummy)
			require.Error(t, err)
			require.Contains(t, err.Error(), "Incorrect parameters in the call to native function 'regexp_substr'")
		})

		t.Run("r4_exact_31125_classifier_and_escape_parity", func(t *testing.T) {
			// C1 singleton class ^[\n]x across all four SQL functions (m vs mu).
			var c1LikeM, c1LikeMU, c1InstrM, c1InstrMU int64
			var c1SubM, c1SubMU sql.NullString
			var c1RepM, c1RepMU string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 'mu'),
					REGEXP_INSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 1, 1, 0, 'm'),
					REGEXP_INSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 1, 1, 0, 'mu'),
					HEX(REGEXP_SUBSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 1, 1, 'm')),
					HEX(REGEXP_SUBSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 1, 1, 'mu')),
					HEX(REGEXP_REPLACE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 'Z', 1, 0, 'm')),
					HEX(REGEXP_REPLACE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[\\n]x', 'Z', 1, 0, 'mu'))
			`).Scan(&c1LikeM, &c1LikeMU, &c1InstrM, &c1InstrMU, &c1SubM, &c1SubMU, &c1RepM, &c1RepMU))
			require.Equal(t, []int64{1, 0, 3, 0}, []int64{c1LikeM, c1LikeMU, c1InstrM, c1InstrMU})
			require.Equal(t, sql.NullString{String: "0A78", Valid: true}, c1SubM)
			require.False(t, c1SubMU.Valid)
			require.Equal(t, "610D5A62", c1RepM)
			require.Equal(t, "610D0A7862", c1RepMU)

			// E2 complemented singleton, B3 named backreference, V1 vs V2 interval, and R3-F1b \U / \k escapes.
			var e2M, e2MU, b3M, v1M, v2M, escUM, escUMU, escUClassM, escUClassMU, escKClassM, escKClassMU int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[^\\x00-\\t\\x0b-\\x{10ffff}]x', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^[^\\x00-\\t\\x0b-\\x{10ffff}]x', 'mu'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '(?=(?<e>))^\\n\\k<e>x', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b'), '(?:^\\n)+', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b'), '(?:^\\n){1,}', 'm'),
					REGEXP_LIKE(CONCAT('U', CONVERT(CHAR(13) USING utf8mb4), 'b1234'), '(?=U)\\U\\r^b1234', 'm'),
					REGEXP_LIKE(CONCAT('U', CONVERT(CHAR(13) USING utf8mb4), 'b1234'), '(?=U)\\U\\r^b1234', 'mu'),
					REGEXP_LIKE(CONCAT('U', CONVERT(CHAR(13) USING utf8mb4), 'b1234'), '[\\U]\\r^b(?=1)1234', 'm'),
					REGEXP_LIKE(CONCAT('U', CONVERT(CHAR(13) USING utf8mb4), 'b1234'), '[\\U]\\r^b(?=1)1234', 'mu'),
					REGEXP_LIKE(CONCAT('k', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[\\k<a]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('k', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[\\k<a]\\r^b(?=1)', 'mu')
			`).Scan(&e2M, &e2MU, &b3M, &v1M, &v2M, &escUM, &escUMU, &escUClassM, &escUClassMU, &escKClassM, &escKClassMU))
			require.Equal(t, []int64{1, 0, 0, 0, 1, 1, 0, 1, 0, 1, 0},
				[]int64{e2M, e2MU, b3M, v1M, v2M, escUM, escUMU, escUClassM, escUClassMU, escKClassM, escKClassMU})
		})

		t.Run("r5_regexp2_char_class_boundary_parity", func(t *testing.T) {
			var dotM, dotMU, eqM, eqMU, unclosedM, unclosedMU, posixM, subM, subMU int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('.', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[.]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('.', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[.]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT('=', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[=]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('=', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[=]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT(':', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[:alpha]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT(':', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[:alpha]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE('$z', '[[:alpha:]$](?=z)', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-z-[b]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-z-[b]]\\r^b(?=1)', 'mu')
			`).Scan(&dotM, &dotMU, &eqM, &eqMU, &unclosedM, &unclosedMU, &posixM, &subM, &subMU))
			require.Equal(t, []int64{1, 0, 1, 0, 1, 0, 1, 1, 0},
				[]int64{dotM, dotMU, eqM, eqMU, unclosedM, unclosedMU, posixM, subM, subMU})

			var dummy any
			err := conn.QueryRowContext(ctx, "SELECT REGEXP_LIKE(CONCAT(':', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[[:foo]\\\\r^b(?=1)', 'm')").Scan(&dummy)
			require.Error(t, err)
		})

		t.Run("r6_utf8_char_class_rune_stepping", func(t *testing.T) {
			var (
				rawM, rawMU, lfM, lfMU     int64
				bothM, bothMU, subM, subMU int64
				escM, escMU, exBrM, keepAM int64
				keepAMU                    int64
			)
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-é--[]^]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-é--[]^]]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(10) USING utf8mb4), 'b1'), '[a-é--[]^]]\\n^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(10) USING utf8mb4), 'b1'), '[a-é--[]^]]\\n^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT('é', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[é-ÿ--[]^]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('é', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[é-ÿ--[]^]]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-é-[b]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-é-[b]]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-\\u00e9--[]^]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[a-\\u00e9--[]^]]\\r^b(?=1)', 'mu'),
					REGEXP_LIKE(CONCAT(']', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[A-é--[]^]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('A', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[A-é--[]^]]\\r^b(?=1)', 'm'),
					REGEXP_LIKE(CONCAT('A', CONVERT(CHAR(13) USING utf8mb4), 'b1'), '[A-é--[]^]]\\r^b(?=1)', 'mu')
			`).Scan(&rawM, &rawMU, &lfM, &lfMU, &bothM, &bothMU, &subM, &subMU, &escM, &escMU, &exBrM, &keepAM, &keepAMU))
			require.Equal(t, []int64{1, 0, 1, 1, 1, 0, 1, 0, 1, 0, 0, 1, 0},
				[]int64{rawM, rawMU, lfM, lfMU, bothM, bothMU, subM, subMU, escM, escMU, exBrM, keepAM, keepAMU})
		})

		t.Run("r7_subject_collation_default_with_match_type", func(t *testing.T) {
			exec("DROP TABLE IF EXISTS t_regexp_collation")
			exec(`CREATE TABLE t_regexp_collation (
				id INT,
				s_ci VARCHAR(40) COLLATE utf8mb4_general_ci,
				s_bin VARCHAR(40) COLLATE utf8mb4_bin,
				p VARCHAR(20)
			)`)
			defer exec("DROP TABLE IF EXISTS t_regexp_collation")
			exec(`INSERT INTO t_regexp_collation VALUES (1, 'Abc abc', 'Abc abc', 'abc')`)

			// Column subjects: utf8mb4_general_ci keeps CI under u/m/n/'' and honors explicit c/ic/ci;
			// utf8mb4_bin stays CS under u/m/n/'' and honors explicit i/ci.
			var (
				ciInstrU, ciInstrM, ciInstrN, ciInstrEmpty, ciInstrC, ciInstrIC, ciInstrCI int64
				binInstrU, binInstrI, binInstrCI, binInstrIC, legacyInstrCI                int64
				ciSubU, ciSubM, ciSubC, ciSubIC, ciSubCI, binSubU, binSubI, legacySubCI    string
				ciRepU, ciRepM, ciRepC, ciRepIC, ciRepCI, binRepU, binRepI, legacyRepCI    string
			)
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR(s_ci, p, 1, 1, 0, 'u'),
					REGEXP_INSTR(s_ci, p, 1, 1, 0, 'm'),
					REGEXP_INSTR(s_ci, p, 1, 1, 0, 'n'),
					REGEXP_INSTR(s_ci, p, 1, 1, 0, ''),
					REGEXP_INSTR(s_ci, p, 1, 1, 0, 'c'),
					REGEXP_INSTR(s_ci, p, 1, 1, 0, 'ic'),
					REGEXP_INSTR(s_ci, p, 1, 1, 0, 'ci'),
					REGEXP_INSTR(s_bin, p, 1, 1, 0, 'u'),
					REGEXP_INSTR(s_bin, p, 1, 1, 0, 'i'),
					REGEXP_INSTR(s_bin, p, 1, 1, 0, 'ci'),
					REGEXP_INSTR(s_bin, p, 1, 1, 0, 'ic'),
					REGEXP_INSTR(s_ci, p, 1, 1, 0),
					REGEXP_SUBSTR(s_ci, p, 1, 1, 'u'),
					REGEXP_SUBSTR(s_ci, p, 1, 1, 'm'),
					REGEXP_SUBSTR(s_ci, p, 1, 1, 'c'),
					REGEXP_SUBSTR(s_ci, p, 1, 1, 'ic'),
					REGEXP_SUBSTR(s_ci, p, 1, 1, 'ci'),
					REGEXP_SUBSTR(s_bin, p, 1, 1, 'u'),
					REGEXP_SUBSTR(s_bin, p, 1, 1, 'i'),
					REGEXP_SUBSTR(s_ci, p, 1, 1),
					REGEXP_REPLACE(s_ci, p, 'X', 1, 0, 'u'),
					REGEXP_REPLACE(s_ci, p, 'X', 1, 0, 'm'),
					REGEXP_REPLACE(s_ci, p, 'X', 1, 0, 'c'),
					REGEXP_REPLACE(s_ci, p, 'X', 1, 0, 'ic'),
					REGEXP_REPLACE(s_ci, p, 'X', 1, 0, 'ci'),
					REGEXP_REPLACE(s_bin, p, 'X', 1, 0, 'u'),
					REGEXP_REPLACE(s_bin, p, 'X', 1, 0, 'i'),
					REGEXP_REPLACE(s_ci, p, 'X', 1, 0)
				FROM t_regexp_collation WHERE id = 1
			`).Scan(
				&ciInstrU, &ciInstrM, &ciInstrN, &ciInstrEmpty, &ciInstrC, &ciInstrIC, &ciInstrCI,
				&binInstrU, &binInstrI, &binInstrCI, &binInstrIC, &legacyInstrCI,
				&ciSubU, &ciSubM, &ciSubC, &ciSubIC, &ciSubCI, &binSubU, &binSubI, &legacySubCI,
				&ciRepU, &ciRepM, &ciRepC, &ciRepIC, &ciRepCI, &binRepU, &binRepI, &legacyRepCI,
			))
			require.Equal(t, []int64{1, 1, 1, 1, 5, 5, 1, 5, 1, 1, 5, 5},
				[]int64{ciInstrU, ciInstrM, ciInstrN, ciInstrEmpty, ciInstrC, ciInstrIC, ciInstrCI, binInstrU, binInstrI, binInstrCI, binInstrIC, legacyInstrCI})
			require.Equal(t, []string{"Abc", "Abc", "abc", "abc", "Abc", "abc", "Abc", "abc"},
				[]string{ciSubU, ciSubM, ciSubC, ciSubIC, ciSubCI, binSubU, binSubI, legacySubCI})
			require.Equal(t, []string{"X X", "X X", "Abc X", "Abc X", "X X", "Abc X", "X X", "Abc X"},
				[]string{ciRepU, ciRepM, ciRepC, ciRepIC, ciRepCI, binRepU, binRepI, legacyRepCI})

			// Explicit literal COLLATE subject control: utf8mb4_general_ci vs utf8mb4_bin.
			var litCIInstr, litBinInstr int64
			var litCISub, litBinSub, litCIRep, litBinRep string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR('Abc abc' COLLATE utf8mb4_general_ci, 'abc', 1, 1, 0, 'u'),
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, 'abc', 1, 1, 'u'),
					REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, 'abc', 'X', 1, 0, 'u'),
					REGEXP_INSTR('Abc abc' COLLATE utf8mb4_bin, 'abc', 1, 1, 0, 'u'),
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_bin, 'abc', 1, 1, 'u'),
					REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_bin, 'abc', 'X', 1, 0, 'u')
			`).Scan(&litCIInstr, &litCISub, &litCIRep, &litBinInstr, &litBinSub, &litBinRep))
			require.Equal(t, int64(1), litCIInstr)
			require.Equal(t, "Abc", litCISub)
			require.Equal(t, "X X", litCIRep)
			require.Equal(t, int64(5), litBinInstr)
			require.Equal(t, "abc", litBinSub)
			require.Equal(t, "Abc X", litBinRep)
		})

		t.Run("r8_planner_collation_and_cast_boundary", func(t *testing.T) {
			exec("DROP TABLE IF EXISTS t_regexp_collation_casts")
			exec(`CREATE TABLE t_regexp_collation_casts (
				id INT,
				s_char CHAR(7) COLLATE utf8mb4_general_ci,
				s_text TEXT COLLATE utf8mb4_general_ci,
				v_ci VARCHAR(40) COLLATE utf8mb4_general_ci,
				v_bin VARCHAR(40) COLLATE utf8mb4_bin,
				v_plain VARCHAR(40),
				p_ci VARCHAR(20) COLLATE utf8mb4_general_ci,
				p_bin VARCHAR(20) COLLATE utf8mb4_bin,
				p_binary BINARY(3),
				p_varbin VARBINARY(3),
				p_blob BLOB,
				s_binary BINARY(7),
				s_varbin VARBINARY(7),
				s_blob BLOB
			)`)
			defer exec("DROP TABLE IF EXISTS t_regexp_collation_casts")
			exec(`INSERT INTO t_regexp_collation_casts VALUES (
				1, 'Abc abc', 'Abc abc', 'Abc abc', 'Abc abc', 'Abc abc',
				'abc', 'abc', 'abc', 'abc', 'abc',
				'Abc abc', 'Abc abc', 'Abc abc'
			)`)

			// 1. Explicit pattern COLLATE in BOTH directions (vs REGEXP_LIKE parity).
			var (
				expBinInstr, expBinLike, revPlainInstr, revBinInstr, revLike int64
				expBinSub, expBinRep, revPlainSub, revPlainRep               string
				revBinSub, revBinRep                                         string
			)
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR(v_ci, 'abc' COLLATE utf8mb4_bin, 1, 1, 0, 'u'),
					REGEXP_SUBSTR(v_ci, 'abc' COLLATE utf8mb4_bin, 1, 1, 'u'),
					REGEXP_REPLACE(v_ci, 'abc' COLLATE utf8mb4_bin, 'X', 1, 0, 'u'),
					REGEXP_LIKE(v_ci, '^abc' COLLATE utf8mb4_bin, 'u'),
					REGEXP_INSTR(v_plain, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 0, 'u'),
					REGEXP_SUBSTR(v_plain, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 'u'),
					REGEXP_REPLACE(v_plain, 'abc' COLLATE utf8mb4_general_ci, 'X', 1, 0, 'u'),
					REGEXP_INSTR(v_bin, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 0, 'u'),
					REGEXP_SUBSTR(v_bin, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 'u'),
					REGEXP_REPLACE(v_bin, 'abc' COLLATE utf8mb4_general_ci, 'X', 1, 0, 'u'),
					REGEXP_LIKE(v_plain, '^abc' COLLATE utf8mb4_general_ci, 'u')
				FROM t_regexp_collation_casts WHERE id = 1
			`).Scan(
				&expBinInstr, &expBinSub, &expBinRep, &expBinLike,
				&revPlainInstr, &revPlainSub, &revPlainRep,
				&revBinInstr, &revBinSub, &revBinRep, &revLike,
			))
			require.Equal(t, []int64{5, 0, 1, 1, 1}, []int64{expBinInstr, expBinLike, revPlainInstr, revBinInstr, revLike})
			require.Equal(t, []string{"abc", "Abc X", "Abc", "X X", "Abc", "X X"},
				[]string{expBinSub, expBinRep, revPlainSub, revPlainRep, revBinSub, revBinRep})

			// Explicit literal COLLATE pattern against plain literal & unicode_ci literal parity.
			var litRevInstr, litUniInstr, litSubjBeatsBinCol int64
			var litRevSub, litRevRep, litUniSub, litUniRep string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR('Abc abc', 'abc' COLLATE utf8mb4_general_ci, 1, 1, 0, 'u'),
					REGEXP_SUBSTR('Abc abc', 'abc' COLLATE utf8mb4_general_ci, 1, 1, 'u'),
					REGEXP_REPLACE('Abc abc', 'abc' COLLATE utf8mb4_general_ci, 'X', 1, 0, 'u'),
					REGEXP_INSTR('Abc abc', 'abc' COLLATE utf8mb4_unicode_ci, 1, 1, 0, 'u'),
					REGEXP_SUBSTR('Abc abc', 'abc' COLLATE utf8mb4_unicode_ci, 1, 1, 'u'),
					REGEXP_REPLACE('Abc abc', 'abc' COLLATE utf8mb4_unicode_ci, 'X', 1, 0, 'u'),
					REGEXP_INSTR('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 1, 1, 0, 'u')
				FROM t_regexp_collation_casts WHERE id = 1
			`).Scan(&litRevInstr, &litRevSub, &litRevRep, &litUniInstr, &litUniSub, &litUniRep, &litSubjBeatsBinCol))
			require.Equal(t, []int64{1, 1, 1}, []int64{litRevInstr, litUniInstr, litSubjBeatsBinCol})
			require.Equal(t, []string{"Abc", "X X", "Abc", "X X"}, []string{litRevSub, litRevRep, litUniSub, litUniRep})

			// Conflicting explicit COLLATE on (subject, pattern) -> ER_CANT_AGGREGATE_2COLLATIONS.
			for _, q := range []string{
				"SELECT REGEXP_INSTR('a' COLLATE utf8mb4_general_ci, 'A' COLLATE utf8mb4_bin, 1, 1, 0, 'u')",
				"SELECT REGEXP_SUBSTR('a' COLLATE utf8mb4_general_ci, 'A' COLLATE utf8mb4_bin, 1, 1, 'u')",
				"SELECT REGEXP_REPLACE('a' COLLATE utf8mb4_general_ci, 'A' COLLATE utf8mb4_bin, 'X', 1, 0, 'u')",
			} {
				var dummy any
				err := conn.QueryRowContext(ctx, q).Scan(&dummy)
				require.Error(t, err, q)
				require.Contains(t, err.Error(), "Illegal mix of collations", q)
			}

			// 2. CHAR / TEXT COLLATE utf8mb4_general_ci subjects preserve CI across implicit VARCHAR cast,
			// while legacy arities and explicit 'c' override remain CS.
			var charInstrU, textInstrU, charInstrC, textInstrC, charLegacyInstr, textLegacyInstr int64
			var charSubU, textSubU, charRepU, textRepU, charSubC, textSubC, charLegacySub, textLegacyRep string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR(s_char, 'abc', 1, 1, 0, 'u'),
					REGEXP_INSTR(s_text, 'abc', 1, 1, 0, 'u'),
					REGEXP_INSTR(s_char, 'abc', 1, 1, 0, 'c'),
					REGEXP_INSTR(s_text, 'abc', 1, 1, 0, 'c'),
					REGEXP_INSTR(s_char, 'abc', 1, 1, 0),
					REGEXP_INSTR(s_text, 'abc', 1, 1, 0),
					REGEXP_SUBSTR(s_char, 'abc', 1, 1, 'u'),
					REGEXP_SUBSTR(s_text, 'abc', 1, 1, 'u'),
					REGEXP_REPLACE(s_char, 'abc', 'X', 1, 0, 'u'),
					REGEXP_REPLACE(s_text, 'abc', 'X', 1, 0, 'u'),
					REGEXP_SUBSTR(s_char, 'abc', 1, 1, 'c'),
					REGEXP_SUBSTR(s_text, 'abc', 1, 1, 'c'),
					REGEXP_SUBSTR(s_char, 'abc', 1, 1),
					REGEXP_REPLACE(s_text, 'abc', 'X', 1, 0)
				FROM t_regexp_collation_casts WHERE id = 1
			`).Scan(
				&charInstrU, &textInstrU, &charInstrC, &textInstrC, &charLegacyInstr, &textLegacyInstr,
				&charSubU, &textSubU, &charRepU, &textRepU, &charSubC, &textSubC, &charLegacySub, &textLegacyRep,
			))
			require.Equal(t, []int64{1, 1, 5, 5, 5, 5}, []int64{charInstrU, textInstrU, charInstrC, textInstrC, charLegacyInstr, textLegacyInstr})
			require.Equal(t, []string{"Abc", "Abc", "X X", "X X", "abc", "abc", "abc", "Abc X"},
				[]string{charSubU, textSubU, charRepU, textRepU, charSubC, textSubC, charLegacySub, textLegacyRep})

			// 3. Native BINARY / VARBINARY / BLOB patterns and utf8mb4_bin pattern column against
			// general-CI subject stay CS under 'u' and honor explicit 'i'; plain literal subject with
			// general-CI column pattern uses CI; non-operand binary replacement/match_type stay CI.
			var (
				pBinInstrU, pVarbinInstrU, pBlobInstrU, pBinColInstrU     int64
				pBinInstrI, pVarbinInstrI, pBlobInstrI, litSubjPatCIInstr int64
				nonOpBinInstr                                             int64
				pBinSubU, pVarbinSubU, pBlobSubU, pBinRepU, pVarbinRepU   string
				pBlobRepU, pBinRepI, nonOpBinSub, nonOpBinRep             string
			)
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR(v_ci, p_binary, 1, 1, 0, 'u'),
					REGEXP_INSTR(v_ci, p_varbin, 1, 1, 0, 'u'),
					REGEXP_INSTR(v_ci, p_blob, 1, 1, 0, 'u'),
					REGEXP_INSTR(v_ci, p_bin, 1, 1, 0, 'u'),
					REGEXP_INSTR(v_ci, p_binary, 1, 1, 0, 'i'),
					REGEXP_INSTR(v_ci, p_varbin, 1, 1, 0, 'i'),
					REGEXP_INSTR(v_ci, p_blob, 1, 1, 0, 'i'),
					REGEXP_INSTR('Abc abc', p_ci, 1, 1, 0, 'u'),
					REGEXP_INSTR(v_ci, 'abc', 1, 1, 0, BINARY 'u'),
					REGEXP_SUBSTR(v_ci, p_binary, 1, 1, 'u'),
					REGEXP_SUBSTR(v_ci, p_varbin, 1, 1, 'u'),
					REGEXP_SUBSTR(v_ci, p_blob, 1, 1, 'u'),
					REGEXP_REPLACE(v_ci, p_binary, 'X', 1, 0, 'u'),
					REGEXP_REPLACE(v_ci, p_varbin, 'X', 1, 0, 'u'),
					REGEXP_REPLACE(v_ci, p_blob, 'X', 1, 0, 'u'),
					REGEXP_REPLACE(v_ci, p_binary, 'X', 1, 0, 'i'),
					REGEXP_SUBSTR(v_ci, 'abc', 1, 1, BINARY 'u'),
					REGEXP_REPLACE(v_ci, 'abc', BINARY 'X', 1, 0, BINARY 'u')
				FROM t_regexp_collation_casts WHERE id = 1
			`).Scan(
				&pBinInstrU, &pVarbinInstrU, &pBlobInstrU, &pBinColInstrU,
				&pBinInstrI, &pVarbinInstrI, &pBlobInstrI, &litSubjPatCIInstr, &nonOpBinInstr,
				&pBinSubU, &pVarbinSubU, &pBlobSubU, &pBinRepU, &pVarbinRepU,
				&pBlobRepU, &pBinRepI, &nonOpBinSub, &nonOpBinRep,
			))
			require.Equal(t, []int64{5, 5, 5, 5, 1, 1, 1, 1, 1},
				[]int64{pBinInstrU, pVarbinInstrU, pBlobInstrU, pBinColInstrU, pBinInstrI, pVarbinInstrI, pBlobInstrI, litSubjPatCIInstr, nonOpBinInstr})
			require.Equal(t, []string{"abc", "abc", "abc", "Abc X", "Abc X", "Abc X", "X X", "Abc", "X X"},
				[]string{pBinSubU, pVarbinSubU, pBlobSubU, pBinRepU, pVarbinRepU, pBlobRepU, pBinRepI, nonOpBinSub, nonOpBinRep})

			// 4. Native BINARY / VARBINARY / BLOB subjects default CS under 'u' and honor explicit 'i'
			// and explicit pattern COLLATE utf8mb4_general_ci.
			var sbU, svbU, sblU, sbI, svbI, sblI, sbExpCI int64
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_INSTR(s_binary, 'abc', 1, 1, 0, 'u'),
					REGEXP_INSTR(s_varbin, 'abc', 1, 1, 0, 'u'),
					REGEXP_INSTR(s_blob, 'abc', 1, 1, 0, 'u'),
					REGEXP_INSTR(s_binary, 'abc', 1, 1, 0, 'i'),
					REGEXP_INSTR(s_varbin, 'abc', 1, 1, 0, 'i'),
					REGEXP_INSTR(s_blob, 'abc', 1, 1, 0, 'i'),
					REGEXP_INSTR(s_binary, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 0, 'u')
				FROM t_regexp_collation_casts WHERE id = 1
			`).Scan(&sbU, &svbU, &sblU, &sbI, &svbI, &sblI, &sbExpCI))
			require.Equal(t, []int64{5, 5, 5, 1, 1, 1, 1}, []int64{sbU, svbU, sblU, sbI, svbI, sblI, sbExpCI})

			// 5. PREPARE with runtime binary vs text pattern parameter on general-CI subject.
			exec("PREPARE regexp_r8_param_collation FROM 'SELECT REGEXP_INSTR(v_ci, ?, 1, 1, 0, ''u''), REGEXP_SUBSTR(v_ci, ?, 1, 1, ''u''), REGEXP_REPLACE(v_ci, ?, ''X'', 1, 0, ''u'') FROM t_regexp_collation_casts WHERE id = 1'")
			defer exec("DEALLOCATE PREPARE regexp_r8_param_collation")
			var prepInstr int64
			var prepSub, prepRep string
			exec("SET @r8_pat = BINARY 'abc'")
			require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE regexp_r8_param_collation USING @r8_pat, @r8_pat, @r8_pat").Scan(&prepInstr, &prepSub, &prepRep))
			require.Equal(t, int64(5), prepInstr)
			require.Equal(t, "abc", prepSub)
			require.Equal(t, "Abc X", prepRep)
			exec("SET @r8_pat = 'abc'")
			require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE regexp_r8_param_collation USING @r8_pat, @r8_pat, @r8_pat").Scan(&prepInstr, &prepSub, &prepRep))
			require.Equal(t, int64(1), prepInstr)
			require.Equal(t, "Abc", prepSub)
			require.Equal(t, "X X", prepRep)
		})

		t.Run("r9_value_result_collation_downstream_consumers", func(t *testing.T) {
			exec("DROP TABLE IF EXISTS r8_result_collation")
			exec(`CREATE TABLE r8_result_collation (
				p VARCHAR(20),
				p_bin VARCHAR(20) COLLATE utf8mb4_bin,
				v_ci VARCHAR(40) COLLATE utf8mb4_general_ci,
				v_plain VARCHAR(40),
				s_char CHAR(7) COLLATE utf8mb4_general_ci
			)`)
			defer exec("DROP TABLE IF EXISTS r8_result_collation")
			exec(`INSERT INTO r8_result_collation VALUES ('abc', 'abc', 'Abc abc', 'Abc abc', 'Abc abc')`)

			// 1. Explicit general-CI subject vs plain VARCHAR and declared utf8mb4_bin pattern columns:
			// output of 5-arg SUBSTR and 6-arg REPLACE must retain CI identity & explicit rank 0
			// for downstream REGEXP_LIKE and equality consumers.
			var (
				subPlain, repPlain, subBin, repBin                 string
				likeSubPlain, likeRepPlain, eqSubPlain, eqRepPlain int64
				likeSubBin, likeRepBin, eqSubBin, eqRepBin         int64
			)
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, p, 1, 1, 'u'),
					REGEXP_LIKE(REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, p, 1, 1, 'u'), '^abc$', 'u'),
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, p, 1, 1, 'u') = 'abc',
					REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, p, 'Abc', 1, 0, 'u'),
					REGEXP_LIKE(REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, p, 'Abc', 1, 0, 'u'), '^abc abc$', 'u'),
					REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, p, 'Abc', 1, 0, 'u') = 'abc abc',
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 1, 1, 'u'),
					REGEXP_LIKE(REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 1, 1, 'u'), '^abc$', 'u'),
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 1, 1, 'u') = 'abc',
					REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 'Abc', 1, 0, 'u'),
					REGEXP_LIKE(REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 'Abc', 1, 0, 'u'), '^abc abc$', 'u'),
					REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, p_bin, 'Abc', 1, 0, 'u') = 'abc abc'
				FROM r8_result_collation
			`).Scan(
				&subPlain, &likeSubPlain, &eqSubPlain,
				&repPlain, &likeRepPlain, &eqRepPlain,
				&subBin, &likeSubBin, &eqSubBin,
				&repBin, &likeRepBin, &eqRepBin,
			))
			require.Equal(t, []string{"Abc", "Abc Abc", "Abc", "Abc Abc"}, []string{subPlain, repPlain, subBin, repBin})
			require.Equal(t, []int64{1, 1, 1, 1, 1, 1, 1, 1},
				[]int64{likeSubPlain, eqSubPlain, likeRepPlain, eqRepPlain, likeSubBin, eqSubBin, likeRepBin, eqRepBin})

			// 2. Opposite direction (explicit pattern COLLATE), folded literal composition,
			// CHAR general-CI subject consumer, and legacy arity control.
			var (
				oppBinSubLike, oppBinRepLike, oppCISubLike, oppCIRepLike     int64
				foldSubLike, foldRepLike, foldSubEq, charSubLike, legacyLike int64
				legacySub                                                    string
			)
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT
					REGEXP_LIKE(REGEXP_SUBSTR(v_ci, 'abc' COLLATE utf8mb4_bin, 1, 1, 'u'), '^ABC$', 'u'),
					REGEXP_LIKE(REGEXP_REPLACE(v_ci, 'abc' COLLATE utf8mb4_bin, 'X', 1, 0, 'u'), '^abc x$', 'u'),
					REGEXP_LIKE(REGEXP_SUBSTR(v_plain, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 'u'), '^abc$', 'u'),
					REGEXP_LIKE(REGEXP_REPLACE(v_plain, 'abc' COLLATE utf8mb4_general_ci, 'Abc', 1, 0, 'u'), '^abc abc$', 'u'),
					REGEXP_LIKE(REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, 'abc', 1, 1, 'u'), '^abc$', 'u'),
					REGEXP_LIKE(REGEXP_REPLACE('Abc abc' COLLATE utf8mb4_general_ci, 'abc', 'Abc', 1, 0, 'u'), '^abc abc$', 'u'),
					REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_general_ci, 'abc', 1, 1, 'u') = 'abc',
					REGEXP_LIKE(REGEXP_SUBSTR(s_char, 'abc', 1, 1, 'u'), '^abc$', 'u'),
					REGEXP_SUBSTR(v_ci, p, 1, 1),
					REGEXP_LIKE(REGEXP_SUBSTR(v_ci, p, 1, 1), '^ABC$', 'u')
				FROM r8_result_collation
			`).Scan(
				&oppBinSubLike, &oppBinRepLike, &oppCISubLike, &oppCIRepLike,
				&foldSubLike, &foldRepLike, &foldSubEq, &charSubLike,
				&legacySub, &legacyLike,
			))
			require.Equal(t, []int64{0, 0, 1, 1, 1, 1, 1, 1, 0},
				[]int64{oppBinSubLike, oppBinRepLike, oppCISubLike, oppCIRepLike, foldSubLike, foldRepLike, foldSubEq, charSubLike, legacyLike})
			require.Equal(t, "abc", legacySub)
		})

		t.Run("bvt_new_cases_2x_same_instance_zero_residue", func(t *testing.T) {
			assertZeroResidue := func(round int) {
				t.Helper()
				rows, err := conn.QueryContext(ctx, "SHOW TABLES")
				require.NoError(t, err, "round %d", round)
				defer rows.Close()
				var leaked []string
				for rows.Next() {
					var name string
					require.NoError(t, rows.Scan(&name))
					if name != "t_regexp_mt" {
						leaked = append(leaked, name)
					}
				}
				require.NoError(t, rows.Err())
				require.Empty(t, leaked, "BVT tables must leave zero residue after round %d", round)
			}

			runBVTAdditions := func(round int) {
				t.Helper()
				// 1. func_regular_instr additions (complete tuple assertions)
				var a, b, c, d int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'i') AS insensitive, REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'c') AS sensitive, REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'ic') AS rightmost_c, REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, 'ci') AS rightmost_i").Scan(&a, &b, &c, &d))
				require.Equal(t, []int64{1, 5, 5, 1}, []int64{a, b, c, d}, "round %d", round)
				var lf, cr, crM int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_INSTR('a\\nb', '^b', 1, 1, 0, 'mu') AS unix_lf, REGEXP_INSTR('a\\rb', '^b', 1, 1, 0, 'mu') AS unix_cr, REGEXP_INSTR('a\\rb', '^b', 1, 1, 0, 'm') AS wide_cr").Scan(&lf, &cr, &crM))
				require.Equal(t, []int64{3, 0, 3}, []int64{lf, cr, crM}, "round %d", round)
				var nullI sql.NullInt64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_INSTR('Abc abc', 'abc', 1, 1, 0, NULL) AS null_mt").Scan(&nullI))
				require.False(t, nullI.Valid, "round %d", round)

				// 2. func_regular_substr additions (complete tuple assertions)
				var s1, s2, s3, s4, s5, s6, nullS sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_SUBSTR('Abc abc', 'abc', 1, 1, 'i') AS insensitive, REGEXP_SUBSTR('Abc abc', 'abc', 1, 1, 'c') AS sensitive").Scan(&s1, &s2))
				require.Equal(t, sql.NullString{String: "Abc", Valid: true}, s1, "round %d", round)
				require.Equal(t, sql.NullString{String: "abc", Valid: true}, s2, "round %d", round)
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_SUBSTR('a\\nb', '^b', 3, 1, 'm') AS multiline, REGEXP_SUBSTR('a\\nb', '^b', 3, 1, 'c') AS singleline, REGEXP_SUBSTR('a\\rb', '^b', 1, 1, 'm') AS wide_cr, REGEXP_SUBSTR('a\\rb', '^b', 1, 1, 'mu') AS unix_cr").Scan(&s3, &s4, &s5, &s6))
				require.Equal(t, sql.NullString{String: "b", Valid: true}, s3, "round %d", round)
				require.False(t, s4.Valid, "round %d", round)
				require.Equal(t, sql.NullString{String: "b", Valid: true}, s5, "round %d", round)
				require.False(t, s6.Valid, "round %d", round)
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_SUBSTR('Abc abc', 'abc', 1, 1, NULL) AS null_mt").Scan(&nullS))
				require.False(t, nullS.Valid, "round %d", round)

				// 3. func_regular_like additions (complete tuple assertions + cleanup)
				var likeLF, likeCR int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_LIKE('a\\nb', '^b', 'mu') AS unix_lf, REGEXP_LIKE('a\\rb', '^b', 'mu') AS unix_cr").Scan(&likeLF, &likeCR))
				require.Equal(t, []int64{1, 0}, []int64{likeLF, likeCR}, "round %d", round)

				exec("DROP TABLE IF EXISTS t_regexp_match_type")
				exec("CREATE TABLE t_regexp_match_type (id INT, s VARCHAR(40), p VARCHAR(20), r VARCHAR(8), mt VARCHAR(8))")
				exec("INSERT INTO t_regexp_match_type VALUES (1, 'Abc', 'abc', 'X', 'i'), (2, 'Abc', 'abc', 'X', 'c'), (3, 'abc', 'abc', 'X', 'u'), (4, 'Abc', 'abc', 'X', NULL)")
				type mtRow struct {
					id   int
					like sql.NullInt64
					pos  sql.NullInt64
					sub  sql.NullString
					rep  sql.NullString
				}
				func() {
					rows, err := conn.QueryContext(ctx, "SELECT id, REGEXP_LIKE(s, p, mt) AS is_match, REGEXP_INSTR(s, p, 1, 1, 0, mt) AS start_pos, REGEXP_SUBSTR(s, p, 1, 1, mt) AS substr_value, REGEXP_REPLACE(s, p, r, 1, 0, mt) AS replaced FROM t_regexp_match_type ORDER BY id")
					require.NoError(t, err, "round %d", round)
					defer rows.Close()
					var gotMT []mtRow
					for rows.Next() {
						var r mtRow
						require.NoError(t, rows.Scan(&r.id, &r.like, &r.pos, &r.sub, &r.rep))
						gotMT = append(gotMT, r)
					}
					require.NoError(t, rows.Err())
					require.Equal(t, []mtRow{
						{1, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullString{String: "Abc", Valid: true}, sql.NullString{String: "X", Valid: true}},
						{2, sql.NullInt64{Int64: 0, Valid: true}, sql.NullInt64{Int64: 0, Valid: true}, sql.NullString{}, sql.NullString{String: "Abc", Valid: true}},
						{3, sql.NullInt64{Int64: 1, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}, sql.NullString{String: "abc", Valid: true}, sql.NullString{String: "X", Valid: true}},
						{4, sql.NullInt64{}, sql.NullInt64{}, sql.NullString{}, sql.NullString{}},
					}, gotMT, "round %d", round)
				}()
				exec("DROP TABLE t_regexp_match_type")

				exec("DROP TABLE IF EXISTS t_regexp_line_terminators")
				exec("CREATE TABLE t_regexp_line_terminators (id INT, name VARCHAR(8), s VARCHAR(16))")
				exec(`INSERT INTO t_regexp_line_terminators VALUES
					(1, 'cr', CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b')),
					(2, 'lf', CONCAT('a', CONVERT(CHAR(10) USING utf8mb4), 'b')),
					(3, 'crlf', CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b')),
					(4, 'vt', CONCAT('a', CONVERT(CHAR(11) USING utf8mb4), 'b')),
					(5, 'ff', CONCAT('a', CONVERT(CHAR(12) USING utf8mb4), 'b')),
					(6, 'nel', CONCAT('a', CONVERT(UNHEX('C285') USING utf8mb4), 'b')),
					(7, 'ls', CONCAT('a', CONVERT(UNHEX('E280A8') USING utf8mb4), 'b')),
					(8, 'ps', CONCAT('a', CONVERT(UNHEX('E280A9') USING utf8mb4), 'b'))`)
				type termRow struct {
					id                        int
					name                      string
					likeM, likeMU             int64
					instrM, instrMU           int64
					substrMHex, substrMUHex   sql.NullString
					replaceMHex, replaceMUHex string
				}
				func() {
					rows, err := conn.QueryContext(ctx, `
						SELECT id, name,
							REGEXP_LIKE(s, '^b', 'm') AS like_m,
							REGEXP_LIKE(s, '^b', 'mu') AS like_mu,
							REGEXP_INSTR(s, '^b', 1, 1, 0, 'm') AS instr_m,
							REGEXP_INSTR(s, '^b', 1, 1, 0, 'mu') AS instr_mu,
							HEX(REGEXP_SUBSTR(s, '^b', 1, 1, 'm')) AS substr_m_hex,
							HEX(REGEXP_SUBSTR(s, '^b', 1, 1, 'mu')) AS substr_mu_hex,
							HEX(REGEXP_REPLACE(s, '^b', 'X', 1, 0, 'm')) AS replace_m_hex,
							HEX(REGEXP_REPLACE(s, '^b', 'X', 1, 0, 'mu')) AS replace_mu_hex
						FROM t_regexp_line_terminators ORDER BY id
					`)
					require.NoError(t, err, "round %d", round)
					defer rows.Close()
					var gotTerm []termRow
					for rows.Next() {
						var r termRow
						require.NoError(t, rows.Scan(&r.id, &r.name, &r.likeM, &r.likeMU, &r.instrM, &r.instrMU, &r.substrMHex, &r.substrMUHex, &r.replaceMHex, &r.replaceMUHex))
						gotTerm = append(gotTerm, r)
					}
					require.NoError(t, rows.Err())
					require.Equal(t, []termRow{
						{1, "cr", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "610D58", "610D62"},
						{2, "lf", 1, 1, 3, 3, sql.NullString{String: "62", Valid: true}, sql.NullString{String: "62", Valid: true}, "610A58", "610A58"},
						{3, "crlf", 1, 1, 4, 4, sql.NullString{String: "62", Valid: true}, sql.NullString{String: "62", Valid: true}, "610D0A58", "610D0A58"},
						{4, "vt", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "610B58", "610B62"},
						{5, "ff", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "610C58", "610C62"},
						{6, "nel", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "61C28558", "61C28562"},
						{7, "ls", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "61E280A858", "61E280A862"},
						{8, "ps", 1, 0, 3, 0, sql.NullString{String: "62", Valid: true}, sql.NullString{}, "61E280A958", "61E280A962"},
					}, gotTerm, "round %d", round)
				}()
				exec("DROP TABLE t_regexp_line_terminators")

				// #31125 CRLF candidate tuple + extended regexp2 lookaround tuple from func_regular_like.test.
				var c1, c2, c3, c5, c6 int64
				var c4 string
				require.NoError(t, conn.QueryRowContext(ctx, `
					SELECT
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'b'), '^\\n', 'm') AS crlf_sealed_single_m,
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 'm') AS crlf_exempt_run_m,
						REGEXP_INSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 1, 1, 0, 'm') AS crlf_exempt_run_instr_m,
						HEX(REGEXP_SUBSTR(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\nx', 1, 1, 'm')) AS crlf_exempt_run_substr_m,
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\n$\\nx', 'm') AS crlf_assertion_sealed_m,
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), CONVERT(CHAR(10) USING utf8mb4), 'xb'), '^\\n\\nx', 'm') AS crlf_adjacent_run_m
				`).Scan(&c1, &c2, &c3, &c4, &c5, &c6))
				require.Equal(t, []int64{0, 1, 3, 0, 1}, []int64{c1, c2, c3, c5, c6}, "round %d", round)
				require.Equal(t, "0A78", c4, "round %d", round)

				var r2CrM, r2CrMU, r2LsM, r2VtM int64
				require.NoError(t, conn.QueryRowContext(ctx, `
					SELECT
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'm') AS r2_cr_m,
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(13) USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'mu') AS r2_cr_mu,
						REGEXP_LIKE(CONCAT('a', CONVERT(UNHEX('E280A8') USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'm') AS r2_ls_m,
						REGEXP_LIKE(CONCAT('a', CONVERT(CHAR(11) USING utf8mb4), 'b'), '(?=[\\s\\S])^b', 'm') AS r2_vt_m
				`).Scan(&r2CrM, &r2CrMU, &r2LsM, &r2VtM))
				require.Equal(t, []int64{1, 0, 1, 1}, []int64{r2CrM, r2CrMU, r2LsM, r2VtM}, "round %d", round)

				// 4. func_regular_replace additions (all literal, capture, quote, and PREPARE queries)
				var r1, r2, r3, r4 string
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_REPLACE('Abc abc', 'abc', 'X', 1, 0, 'i') AS insensitive, REGEXP_REPLACE('Abc abc', 'abc', 'X', 1, 0, 'c') AS sensitive").Scan(&r1, &r2))
				require.Equal(t, []string{"X X", "Abc X"}, []string{r1, r2}, "round %d", round)
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT HEX(REGEXP_REPLACE('a\\nb', '^b', 'X', 3, 1, 'm')) AS multiline, HEX(REGEXP_REPLACE('a\\nb', '^b', 'X', 3, 1, 'c')) AS singleline, HEX(REGEXP_REPLACE('a\\rb', '^b', 'X', 1, 0, 'm')) AS wide_cr, HEX(REGEXP_REPLACE('a\\rb', '^b', 'X', 1, 0, 'mu')) AS unix_cr").Scan(&r1, &r2, &r3, &r4))
				require.Equal(t, []string{"610A58", "610A62", "610D58", "610D62"}, []string{r1, r2, r3, r4}, "round %d", round)
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_REPLACE('ab', '(a)(b)', '$2$1') AS swapped, REGEXP_REPLACE('matrix', '(matrix)', '<$1>') AS captured, REGEXP_REPLACE('aab', '(a)', '<$1>', 2, 0) AS from_pos").Scan(&r1, &r2, &r3))
				require.Equal(t, []string{"ba", "<matrix>", "a<a>b"}, []string{r1, r2, r3}, "round %d", round)
				var qInstr int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT REGEXP_REPLACE('a.a.', '(a)\\\\Q.', '$1', 1, 0) AS quoted_all, REGEXP_REPLACE('xa.a.', '(a)\\\\Q.', '$1', 2, 1) AS quoted_one, REGEXP_REPLACE('xa.a.', '(a)\\\\Q.', '$1', 2, 0) AS quoted_after_pos, REGEXP_INSTR('xa.a.', '(a)\\\\Q.', 2, 2) AS quoted_instr, REGEXP_SUBSTR('xa.a.', '(a)\\\\Q.', 2, 2) AS quoted_substr").Scan(&r1, &r2, &r3, &qInstr, &r4))
				require.Equal(t, []string{"aa", "xaa.", "xaa", "a."}, []string{r1, r2, r3, r4}, "round %d", round)
				require.Equal(t, int64(4), qInstr, "round %d", round)

				exec("PREPARE regexp_value_match_type_rebind FROM 'SELECT REGEXP_INSTR(?, ?, 1, 1, 0, ?) AS pos, REGEXP_SUBSTR(?, ?, 1, 1, ?) AS part, REGEXP_REPLACE(?, ?, ''X'', 1, 0, ?) AS replaced'")
				exec("SET @regexp_mode_subject = 'Abc abc'")
				exec("SET @regexp_mode_pattern = 'abc'")
				exec("SET @regexp_mode = 'i'")
				var pOut int64
				var partOut, repOut string
				require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE regexp_value_match_type_rebind USING @regexp_mode_subject, @regexp_mode_pattern, @regexp_mode, @regexp_mode_subject, @regexp_mode_pattern, @regexp_mode, @regexp_mode_subject, @regexp_mode_pattern, @regexp_mode").Scan(&pOut, &partOut, &repOut))
				require.Equal(t, int64(1), pOut, "round %d", round)
				require.Equal(t, "Abc", partOut, "round %d", round)
				require.Equal(t, "X X", repOut, "round %d", round)
				exec("SET @regexp_mode = 'c'")
				require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE regexp_value_match_type_rebind USING @regexp_mode_subject, @regexp_mode_pattern, @regexp_mode, @regexp_mode_subject, @regexp_mode_pattern, @regexp_mode, @regexp_mode_subject, @regexp_mode_pattern, @regexp_mode").Scan(&pOut, &partOut, &repOut))
				require.Equal(t, int64(5), pOut, "round %d", round)
				require.Equal(t, "abc", partOut, "round %d", round)
				require.Equal(t, "Abc X", repOut, "round %d", round)
				exec("DEALLOCATE PREPARE regexp_value_match_type_rebind")

				exec("PREPARE regexp_capture_replacement FROM 'SELECT REGEXP_REPLACE(?, ?, ?, 1, 0) AS replaced'")
				exec("SET @regexp_capture_subject = 'ab'")
				exec("SET @regexp_capture_pattern = '(a)(b)'")
				exec("SET @regexp_capture_value = '$2$1'")
				require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE regexp_capture_replacement USING @regexp_capture_subject, @regexp_capture_pattern, @regexp_capture_value").Scan(&repOut))
				require.Equal(t, "ba", repOut, "round %d", round)
				exec("SET @regexp_capture_value = '<$0>'")
				require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE regexp_capture_replacement USING @regexp_capture_subject, @regexp_capture_pattern, @regexp_capture_value").Scan(&repOut))
				require.Equal(t, "<ab>", repOut, "round %d", round)
				exec("DEALLOCATE PREPARE regexp_capture_replacement")
			}

			// Run twice back-to-back on the same embedded instance and verify zero residue after EACH round.
			runBVTAdditions(1)
			assertZeroResidue(1)
			runBVTAdditions(2)
			assertZeroResidue(2)
		})
	})
}
