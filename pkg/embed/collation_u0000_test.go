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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestCollationU0000IgnorableWeights(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(q string) {
			t.Helper()
			_, execErr := conn.ExecContext(ctx, q)
			require.NoError(t, execErr, q)
		}
		queryInt := func(q string) int {
			t.Helper()
			var got int
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got), q)
			return got
		}
		queryNullInt := func(q string) sql.NullInt64 {
			t.Helper()
			var got sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got), q)
			return got
		}
		queryString := func(q string) string {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got), q)
			return got
		}
		queryIntList := func(q string) []int {
			t.Helper()
			rows, qErr := conn.QueryContext(ctx, q)
			require.NoError(t, qErr, q)
			defer rows.Close()
			var out []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v), q)
				out = append(out, v)
			}
			require.NoError(t, rows.Err(), q)
			return out
		}

		exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")

		// 1. Controls: HEX/LENGTH/CHAR_LENGTH, general_ci, bin, NULL safety.
		t.Run("controls_bytes_general_ci_bin", func(t *testing.T) {
			var hexVal string
			var byteLen, charLen int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT HEX(CONVERT(0x00 USING utf8mb4)), LENGTH(CONVERT(0x00 USING utf8mb4)), CHAR_LENGTH(CONVERT(0x00 USING utf8mb4))",
			).Scan(&hexVal, &byteLen, &charLen))
			require.Equal(t, "00", hexVal)
			require.Equal(t, 1, byteLen)
			require.Equal(t, 1, charLen)

			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT HEX(CHAR(0 USING utf8mb4)), LENGTH(CHAR(0 USING utf8mb4)), CHAR_LENGTH(CHAR(0 USING utf8mb4))",
			).Scan(&hexVal, &byteLen, &charLen))
			require.Equal(t, "00", hexVal)
			require.Equal(t, 1, byteLen)
			require.Equal(t, 1, charLen)

			require.Equal(t, 0, queryInt("SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_general_ci) = ''"))
			require.Equal(t, 0, queryInt("SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_bin) = ''"))
			require.Equal(t, 0, queryInt("SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_general_ci) = ''"))
			require.Equal(t, 0, queryInt("SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_bin) = ''"))
			require.Equal(t, 1, queryInt("SELECT (CONVERT(0x00 USING utf8mb4)) IS NOT NULL"))
			require.False(t, queryNullInt("SELECT (CONVERT(0x00 USING utf8mb4)) = NULL").Valid)
			require.Equal(t, 0, queryInt("SELECT (CONVERT(0x00 USING utf8mb4)) <=> NULL"))
		})

		// 2. Exact #34980 repro & explicit COLLATE expressions across all operators.
		t.Run("explicit_collate_u0000_matrix", func(t *testing.T) {
			for _, tc := range []struct {
				sql  string
				want int
			}{
				// Exact #34980 repro statements
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ''", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_unicode_ci) = ''", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_general_ci) = ''", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_bin) = ''", 0},
				// CHAR(0 USING utf8mb4)
				{"SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ''", 1},
				{"SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_unicode_ci) = ''", 1},
				{"SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_general_ci) = ''", 0},
				{"SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_bin) = ''", 0},
				// Embedded U+0000
				{"SELECT (CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_0900_ai_ci) = 'ab'", 1},
				{"SELECT (CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_unicode_ci) = 'ab'", 1},
				{"SELECT (CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_general_ci) = 'ab'", 0},
				{"SELECT (CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_bin) = 'ab'", 0},
				{"SELECT ('a\\0b' COLLATE utf8mb4_0900_ai_ci) = 'AB'", 1},
				{"SELECT ('a\\0b' COLLATE utf8mb4_unicode_ci) = 'AB'", 1},
				// NO PAD (0900_ai_ci) vs PAD SPACE (unicode_ci, general_ci, bin)
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ' '", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) < ' '", 1},
				{"SELECT ('a' COLLATE utf8mb4_0900_ai_ci) = 'a '", 0},
				{"SELECT ('a' COLLATE utf8mb4_0900_ai_ci) < 'a '", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_unicode_ci) = ' '", 1},
				{"SELECT ('a' COLLATE utf8mb4_unicode_ci) = 'a '", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_general_ci) < ''", 1},
				{"SELECT ('a' COLLATE utf8mb4_general_ci) = 'a '", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_bin) < ''", 1},
				// All comparison operators under 0900_ai_ci & unicode_ci
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) != ''", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) <> ''", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) <=> ''", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) <= ''", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) >= ''", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) < ''", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) > ''", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) IN ('', 'z')", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) NOT IN ('', 'z')", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) BETWEEN '' AND ''", 1},
				{"SELECT '' BETWEEN (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) AND 'a'", 1},
				{"SELECT ' ' BETWEEN (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) AND ''", 0},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) NOT BETWEEN '' AND 'a'", 0},
				{"SELECT CASE (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) WHEN '' THEN 1 ELSE 0 END", 1},
				{"SELECT CASE (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_unicode_ci) WHEN ' ' THEN 1 ELSE 0 END", 1},
				{"SELECT CASE (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_general_ci) WHEN '' THEN 1 ELSE 0 END", 0},
				// NULL interactions & byte preservation with explicit COLLATE
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) IS NOT NULL", 1},
				{"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) <=> NULL", 0},
				{"SELECT NULL <=> (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)", 0},
				{"SELECT LENGTH(CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)", 1},
				{"SELECT CHAR_LENGTH(CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)", 1},
			} {
				require.Equal(t, tc.want, queryInt(tc.sql), tc.sql)
			}

			var hexPreserved string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT HEX(CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)").Scan(&hexPreserved))
			require.Equal(t, "00", hexPreserved)
			require.False(t, queryNullInt("SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = NULL").Valid)

			// Explicit conflict produces MySQL error 1267.
			var dummy int
			err := conn.QueryRowContext(ctx, "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ('' COLLATE utf8mb4_bin)").Scan(&dummy)
			require.Error(t, err)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(moerr.ER_CANT_AGGREGATE_2COLLATIONS), mysqlErr.Number)
		})

		// 3. Column-level COLLATE across WHERE, ORDER BY, GROUP BY, DISTINCT, JOIN, IN, BETWEEN, CASE, PREPARE.
		t.Run("column_level_and_operators", func(t *testing.T) {
			exec("DROP DATABASE IF EXISTS test_u0000_collation")
			exec("CREATE DATABASE test_u0000_collation")
			defer func() {
				cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cleanCancel()
				_, _ = conn.ExecContext(cleanCtx, "DROP DATABASE IF EXISTS test_u0000_collation")
			}()
			exec("USE test_u0000_collation")

			exec(`CREATE TABLE t_col (
				id INT PRIMARY KEY,
				c0900 VARCHAR(32) COLLATE utf8mb4_0900_ai_ci,
				cuni  VARCHAR(32) COLLATE utf8mb4_unicode_ci,
				cgen  VARCHAR(32) COLLATE utf8mb4_general_ci,
				cbin  VARCHAR(32) COLLATE utf8mb4_bin,
				cdef  VARCHAR(32)
			)`)
			exec(`INSERT INTO t_col VALUES
				(1, CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4)),
				(2, '', '', '', '', ''),
				(3, ' ', ' ', ' ', ' ', ' '),
				(4, 'a', 'a', 'a', 'a', 'a'),
				(5, 'a ', 'a ', 'a ', 'a ', 'a '),
				(6, 'A', 'A', 'A', 'A', 'A'),
				(7, CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b'), CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b'), CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b'), CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b'), CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b')),
				(8, 'ab', 'ab', 'ab', 'ab', 'ab'),
				(9, 'B', 'B', 'B', 'B', 'B'),
				(10, NULL, NULL, NULL, NULL, NULL)`)

			// Raw storage preserved for id=1 (U+0000).
			var h1, h2 string
			var l1, cl1 int
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT HEX(c0900), HEX(cuni), LENGTH(c0900), CHAR_LENGTH(c0900) FROM t_col WHERE id = 1",
			).Scan(&h1, &h2, &l1, &cl1))
			require.Equal(t, "00", h1)
			require.Equal(t, "00", h2)
			require.Equal(t, 1, l1)
			require.Equal(t, 1, cl1)

			// WHERE = ''
			require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM t_col WHERE c0900 = '' ORDER BY id"))
			require.Equal(t, []int{1, 2, 3}, queryIntList("SELECT id FROM t_col WHERE cuni = '' ORDER BY id"))
			require.Equal(t, []int{2, 3}, queryIntList("SELECT id FROM t_col WHERE cgen = '' ORDER BY id"))
			require.Equal(t, []int{2}, queryIntList("SELECT id FROM t_col WHERE cbin = '' ORDER BY id"))
			require.Equal(t, []int{2}, queryIntList("SELECT id FROM t_col WHERE cdef = '' ORDER BY id"))

			// WHERE = 'ab' (embedded U+0000)
			require.Equal(t, []int{7, 8}, queryIntList("SELECT id FROM t_col WHERE c0900 = 'ab' ORDER BY id"))
			require.Equal(t, []int{7, 8}, queryIntList("SELECT id FROM t_col WHERE cuni = 'ab' ORDER BY id"))
			require.Equal(t, []int{8}, queryIntList("SELECT id FROM t_col WHERE cgen = 'ab' ORDER BY id"))
			require.Equal(t, []int{8}, queryIntList("SELECT id FROM t_col WHERE cbin = 'ab' ORDER BY id"))

			// Explicit COLLATE override on columns (utf8mb4_bin is PAD SPACE: excludes U+0000 id=1, matches '' id=2 and ' ' id=3)
			require.Equal(t, []int{2, 3}, queryIntList("SELECT id FROM t_col WHERE (c0900 COLLATE utf8mb4_bin) = '' ORDER BY id"))
			require.Equal(t, []int{4, 5, 6}, queryIntList("SELECT id FROM t_col WHERE (cbin COLLATE utf8mb4_general_ci) = 'a' ORDER BY id"))
			require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM t_col WHERE (cdef COLLATE utf8mb4_0900_ai_ci) = '' ORDER BY id"))
			require.Equal(t, []int{1, 2, 3}, queryIntList("SELECT id FROM t_col WHERE (cdef COLLATE utf8mb4_unicode_ci) = '' ORDER BY id"))

			// IN, BETWEEN, CASE WHEN on column
			require.Equal(t, []int{1, 2, 7, 8}, queryIntList("SELECT id FROM t_col WHERE c0900 IN ('', 'AB') ORDER BY id"))
			require.Equal(t, []int{1, 2, 3, 4, 6}, queryIntList("SELECT id FROM t_col WHERE c0900 BETWEEN '' AND 'a' ORDER BY id"))
			require.Equal(t, []int{1, 2, 3, 4, 5, 6}, queryIntList("SELECT id FROM t_col WHERE cuni BETWEEN '' AND 'a' ORDER BY id"))
			require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM t_col WHERE (CASE c0900 WHEN '' THEN 1 ELSE 0 END) = 1 ORDER BY id"))
			require.Equal(t, []int{10}, queryIntList("SELECT id FROM t_col WHERE c0900 <=> NULL ORDER BY id"))
			require.Equal(t, 9, queryInt("SELECT COUNT(*) FROM t_col WHERE c0900 IS NOT NULL"))

			// GROUP BY & DISTINCT:
			// c0900 groups (non-null): {1,2}, {3}, {4,6}, {5}, {7,8}, {9} -> 6 non-null + 1 NULL = 7 groups
			require.Equal(t, 7, queryInt("SELECT COUNT(*) FROM (SELECT c0900 FROM t_col GROUP BY c0900) g"))
			require.Equal(t, 7, queryInt("SELECT COUNT(*) FROM (SELECT DISTINCT c0900 FROM t_col) d"))
			require.Equal(t, 6, queryInt("SELECT COUNT(DISTINCT c0900) FROM t_col"))
			// cuni groups (non-null): {1,2,3}, {4,5,6}, {7,8}, {9} -> 4 non-null + 1 NULL = 5 groups
			require.Equal(t, 5, queryInt("SELECT COUNT(*) FROM (SELECT cuni FROM t_col GROUP BY cuni) g"))
			require.Equal(t, 5, queryInt("SELECT COUNT(*) FROM (SELECT DISTINCT cuni FROM t_col) d"))
			require.Equal(t, 4, queryInt("SELECT COUNT(DISTINCT cuni) FROM t_col"))

			// ORDER BY under 0900_ai_ci (NO PAD) vs unicode_ci (PAD SPACE) with tiebreaker id:
			// c0900 non-null order: {1,2} < {3} < {4,6} < {5} < {7,8} < {9}
			require.Equal(t, []int{1, 2, 3, 4, 6, 5, 7, 8, 9},
				queryIntList("SELECT id FROM t_col WHERE c0900 IS NOT NULL ORDER BY c0900 ASC, id ASC"))
			// cuni non-null order: {1,2,3} < {4,5,6} < {7,8} < {9}
			require.Equal(t, []int{1, 2, 3, 4, 5, 6, 7, 8, 9},
				queryIntList("SELECT id FROM t_col WHERE cuni IS NOT NULL ORDER BY cuni ASC, id ASC"))
			// DISTINCT + ORDER BY on collated column
			require.Equal(t, 6, len(queryIntList("SELECT LENGTH(v) FROM (SELECT DISTINCT c0900 AS v FROM t_col WHERE c0900 IS NOT NULL ORDER BY c0900) s")))

			// JOIN (ON and USING)
			exec(`CREATE TABLE t_rhs (
				rid INT PRIMARY KEY,
				c0900 VARCHAR(32) COLLATE utf8mb4_0900_ai_ci,
				cuni  VARCHAR(32) COLLATE utf8mb4_unicode_ci,
				cdef  VARCHAR(32)
			)`)
			exec(`INSERT INTO t_rhs VALUES (100, '', '', ''), (200, 'AB', 'AB', 'ab')`)

			require.Equal(t, []int{1, 2, 7, 8},
				queryIntList("SELECT l.id FROM t_col l JOIN t_rhs r ON l.c0900 = r.c0900 ORDER BY l.id"))
			require.Equal(t, []int{1, 2, 3, 7, 8},
				queryIntList("SELECT l.id FROM t_col l JOIN t_rhs r ON l.cuni = r.cuni ORDER BY l.id"))
			require.Equal(t, []int{1, 2, 7, 8},
				queryIntList("SELECT t_col.id FROM t_col JOIN t_rhs USING (c0900) ORDER BY t_col.id"))
			require.Equal(t, []int{1, 2, 7, 8},
				queryIntList("SELECT l.id FROM t_col l JOIN t_rhs r ON (l.cdef COLLATE utf8mb4_0900_ai_ci) = r.cdef ORDER BY l.id"))

			// PREPARE / EXECUTE
			exec("PREPARE p_expr FROM 'SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ?'")
			defer exec("DEALLOCATE PREPARE p_expr")
			exec("SET @empty = '', @sp = ' ', @nul = NULL")
			require.Equal(t, 1, queryInt("EXECUTE p_expr USING @empty"))
			require.Equal(t, 0, queryInt("EXECUTE p_expr USING @sp"))
			require.False(t, queryNullInt("EXECUTE p_expr USING @nul").Valid)

			exec("PREPARE p_param FROM 'SELECT (? COLLATE utf8mb4_0900_ai_ci) = ?'")
			defer exec("DEALLOCATE PREPARE p_param")
			exec("SET @z = CONVERT(0x00 USING utf8mb4)")
			require.Equal(t, 1, queryInt("EXECUTE p_param USING @z, @empty"))
			require.Equal(t, 0, queryInt("EXECUTE p_param USING @z, @sp"))

			exec("PREPARE p_col FROM 'SELECT id FROM t_col WHERE c0900 = ? ORDER BY id'")
			defer exec("DEALLOCATE PREPARE p_col")
			require.Equal(t, []int{1, 2}, queryIntList("EXECUTE p_col USING @empty"))

			exec("PREPARE p_uni FROM 'SELECT id FROM t_col WHERE cuni = ? ORDER BY id'")
			defer exec("DEALLOCATE PREPARE p_uni")
			require.Equal(t, []int{1, 2, 3}, queryIntList("EXECUTE p_uni USING @empty"))

			// M4: Real SQL LIKE & REGEXP on stored 0900_ai_ci column, plus CHAR and TEXT columns.
			t.Run("M4_like_regexp_char_text", func(t *testing.T) {
				require.Equal(t, []int{1}, queryIntList("SELECT id FROM t_col WHERE c0900 LIKE CONVERT(0x00 USING utf8mb4) ORDER BY id"))
				require.Equal(t, []int{7}, queryIntList("SELECT id FROM t_col WHERE c0900 LIKE CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') ORDER BY id"))
				require.Equal(t, []int{4, 6}, queryIntList("SELECT id FROM t_col WHERE c0900 LIKE 'A' ORDER BY id"))
				require.Equal(t, []int{4, 6}, queryIntList("SELECT id FROM t_col WHERE c0900 REGEXP '^A$' ORDER BY id"))

				exec(`CREATE TABLE t_char_text (
					id INT PRIMARY KEY,
					ch CHAR(16) COLLATE utf8mb4_0900_ai_ci,
					tx TEXT COLLATE utf8mb4_0900_ai_ci,
					txu TEXT COLLATE utf8mb4_unicode_ci
				)`)
				exec(`INSERT INTO t_char_text VALUES
					(1, CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4)),
					(2, '', '', ''),
					(3, ' ', ' ', ' ')`)
				require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM t_char_text WHERE ch = '' ORDER BY id"))
				require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM t_char_text WHERE tx = '' ORDER BY id"))
				require.Equal(t, []int{1, 2, 3}, queryIntList("SELECT id FROM t_char_text WHERE txu = '' ORDER BY id"))
			})

			// H2: Mixed implicit UCA collations reject commutatively with MySQL 1267.
			t.Run("H2_mixed_implicit_collations", func(t *testing.T) {
				assertIllegalMix := func(q string) {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(t, qErr, q)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, qErr, &mysqlErr, q)
					require.Equal(t, uint16(moerr.ER_CANT_AGGREGATE_2COLLATIONS), mysqlErr.Number, q)
				}
				exec(`CREATE TABLE t_mix (
					id INT PRIMARY KEY,
					a VARCHAR(10) COLLATE utf8mb4_0900_ai_ci,
					b VARCHAR(10) COLLATE utf8mb4_unicode_ci
				)`)
				exec("INSERT INTO t_mix VALUES (1, '', ' ')")
				assertIllegalMix("SELECT a = b FROM t_mix")
				assertIllegalMix("SELECT b = a FROM t_mix")
				assertIllegalMix("SELECT CONCAT('a' COLLATE utf8mb4_0900_ai_ci, 'b' COLLATE utf8mb4_unicode_ci)")
				assertIllegalMix("SELECT CONCAT(a, b) = ' ' FROM t_mix")
				assertIllegalMix("SELECT a FROM t_mix UNION SELECT b FROM t_mix")
				require.Equal(t, 0, queryInt("SELECT a = (b COLLATE utf8mb4_0900_ai_ci) FROM t_mix"))
				require.Equal(t, 1, queryInt("SELECT a = (b COLLATE utf8mb4_unicode_ci) FROM t_mix"))
				require.Equal(t, 1, queryInt("SELECT (CONCAT(a, b) COLLATE utf8mb4_0900_ai_ci) = ' ' FROM t_mix"))
			})

			// H3: ROLLUP with CollateExpr-wrapped window (lone and mixed with unwrapped window).
			t.Run("H3_rollup_window_collate", func(t *testing.T) {
				exec("CREATE TABLE r_rollup (c VARCHAR(8))")
				exec("INSERT INTO r_rollup VALUES ('a'), ('b')")
				queryStrings := func(q string) []string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out []string
					for rows.Next() {
						var c sql.NullString
						var rn string
						require.NoError(t, rows.Scan(&c, &rn), q)
						out = append(out, rn)
					}
					require.NoError(t, rows.Err(), q)
					return out
				}
				loneRNs := queryStrings("SELECT c, CAST(ROW_NUMBER() OVER (ORDER BY c) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS rn FROM r_rollup GROUP BY c WITH ROLLUP ORDER BY rn")
				require.Equal(t, []string{"1", "2", "3"}, loneRNs)

				rowsMix, qErr := conn.QueryContext(ctx, "SELECT c, ROW_NUMBER() OVER (ORDER BY c) AS rn_raw, CAST(ROW_NUMBER() OVER (ORDER BY c) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS rn_col FROM r_rollup GROUP BY c WITH ROLLUP ORDER BY rn_raw")
				require.NoError(t, qErr)
				defer rowsMix.Close()
				var rawRNs []int
				var colRNs []string
				for rowsMix.Next() {
					var c sql.NullString
					var raw int
					var col string
					require.NoError(t, rowsMix.Scan(&c, &raw, &col))
					rawRNs = append(rawRNs, raw)
					colRNs = append(colRNs, col)
				}
				require.NoError(t, rowsMix.Err())
				require.Equal(t, []int{1, 2, 3}, rawRNs)
				require.Equal(t, []string{"1", "2", "3"}, colRNs)
			})

			// H4: Direct SQL & schema calls to internal collation builtins are rejected,
			// while legitimate COLLATE in generated/CHECK/DEFAULT/VIEW succeeds.
			t.Run("H4_reject_internal_builtins", func(t *testing.T) {
				for _, badSQL := range []string{
					"SELECT _uca0900_ai_ci_key('a')",
					"SELECT _unicode_ci_order_key('a')",
					"SELECT _uca0900_ai_ci_like('a', 'a', '!')",
					"CREATE VIEW v_bad_fn AS SELECT _uca0900_ai_ci_key('a')",
					"CREATE TABLE t_bad_gen (a VARCHAR(10), g VARBINARY(64) AS (_uca0900_ai_ci_key(a)) STORED)",
					"CREATE TABLE t_bad_chk (a VARCHAR(10), CHECK (_uca0900_ai_ci_key(a) = _uca0900_ai_ci_key('a')))",
					"CREATE TABLE t_bad_def (a VARBINARY(64) DEFAULT (_uca0900_ai_ci_key('a')))",
					"PREPARE p_bad_fn FROM 'SELECT _uca0900_ai_ci_key(?)'",
				} {
					_, badErr := conn.ExecContext(ctx, badSQL)
					require.Error(t, badErr, badSQL)
				}
				exec("CREATE TABLE t_good_schema (id INT PRIMARY KEY, a VARCHAR(10), g BOOL AS ((a COLLATE utf8mb4_0900_ai_ci) = '') STORED, CHECK ((a COLLATE utf8mb4_0900_ai_ci) != 'bad'))")
				exec("INSERT INTO t_good_schema (id, a) VALUES (1, CONVERT(0x00 USING utf8mb4))")
				require.Equal(t, 1, queryInt("SELECT g FROM t_good_schema WHERE id = 1"))
			})

			// H1: CTAS & VIEW persistence and subsequent writes/queries without charset escape.
			t.Run("H1_ctas_and_view_persistence", func(t *testing.T) {
				exec("CREATE TABLE t_ctas AS SELECT c0900, cuni FROM t_col WHERE id IN (1, 2, 3)")
				exec("INSERT INTO t_ctas VALUES ('', ' '), (CONVERT(0x00 USING utf8mb4), 'x')")
				require.Equal(t, 5, queryInt("SELECT COUNT(*) FROM t_ctas"))
				exec("CREATE VIEW v_col AS SELECT id, c0900, cuni FROM t_col")
				require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM v_col WHERE c0900 = '' ORDER BY id"))
				require.Equal(t, []int{1, 2, 3}, queryIntList("SELECT id FROM v_col WHERE cuni = '' ORDER BY id"))
			})

			// R3-H1a: Prepared VALUES ROW(? COLLATE ...), PREPARE SET, direct SET, and DISTINCT over VALUES ROW.
			t.Run("R3_H1a_prepared_values_set_and_distinct_values", func(t *testing.T) {
				exec("PREPARE pv_r3 FROM 'SELECT HEX(v), LENGTH(v) FROM (VALUES ROW(? COLLATE utf8mb4_0900_ai_ci)) AS d(v)'")
				exec("SET @pv_in = CONVERT(0x00 USING utf8mb4)")
				var hexVal string
				var lenVal int
				require.NoError(t, conn.QueryRowContext(ctx, "EXECUTE pv_r3 USING @pv_in").Scan(&hexVal, &lenVal))
				require.Equal(t, "00", hexVal)
				require.Equal(t, 1, lenVal)
				exec("DEALLOCATE PREPARE pv_r3")

				exec("PREPARE ps_r3 FROM 'SET @ps_out = (''a'' COLLATE utf8mb4_0900_ai_ci)'")
				exec("EXECUTE ps_r3")
				require.Equal(t, "a", queryString("SELECT @ps_out"))
				exec("DEALLOCATE PREPARE ps_r3")

				exec("SET @direct_set_r3 = ('a' COLLATE utf8mb4_0900_ai_ci)")
				require.Equal(t, "a", queryString("SELECT @direct_set_r3"))
				exec("SET @direct_eq_r3 = ((CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = '')")
				require.Equal(t, 1, queryInt("SELECT @direct_eq_r3"))

				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT DISTINCT v FROM (VALUES ROW(CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci), ROW('' COLLATE utf8mb4_0900_ai_ci)) AS d(v)) x"))

				exec("CREATE TABLE t_odku_r3 (id INT PRIMARY KEY, c VARCHAR(16) COLLATE utf8mb4_0900_ai_ci)")
				exec("INSERT INTO t_odku_r3 VALUES (1, 'a' COLLATE utf8mb4_0900_ai_ci)")
				exec("INSERT INTO t_odku_r3 VALUES (1, 'b' COLLATE utf8mb4_0900_ai_ci) ON DUPLICATE KEY UPDATE c = (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)")
				require.Equal(t, "00", queryString("SELECT HEX(c) FROM t_odku_r3 WHERE id = 1"))
				require.Equal(t, 1, queryInt("SELECT c = '' FROM t_odku_r3 WHERE id = 1"))
			})

			// R3-H1b: UNION, INTERSECT, EXCEPT, INTERSECT ALL, EXCEPT ALL, and UNION ALL
			// under both utf8mb4_0900_ai_ci (NO PAD) and utf8mb4_unicode_ci (PAD SPACE).
			t.Run("R3_H1b_set_operations_union_intersect_except", func(t *testing.T) {
				exec("CREATE TABLE s1_0900 (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_0900_ai_ci)")
				exec("CREATE TABLE s2_0900 (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_0900_ai_ci)")
				exec("CREATE TABLE s3_0900 (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_0900_ai_ci)")
				exec("INSERT INTO s1_0900 VALUES (1, CONVERT(0x00 USING utf8mb4))")
				exec("INSERT INTO s2_0900 VALUES (1, '')")
				exec("INSERT INTO s3_0900 VALUES (1, ' ')")

				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 UNION SELECT c FROM s2_0900) u"))
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 INTERSECT SELECT c FROM s2_0900) u"))
				require.Equal(t, 0, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 EXCEPT SELECT c FROM s2_0900) u"))
				require.Equal(t, 2, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 UNION ALL SELECT c FROM s2_0900) u"))
				require.Equal(t, "00", queryString("SELECT HEX(c) FROM (SELECT c FROM s1_0900 INTERSECT SELECT c FROM s2_0900) u"))

				// 0900_ai_ci NO PAD: NUL != ' '.
				require.Equal(t, 2, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 UNION SELECT c FROM s3_0900) u"))
				require.Equal(t, 0, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 INTERSECT SELECT c FROM s3_0900) u"))
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_0900 EXCEPT SELECT c FROM s3_0900) u"))

				// INTERSECT ALL / EXCEPT ALL preserve multiplicity under UCA equality.
				exec("CREATE TABLE s1_dup (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_0900_ai_ci)")
				exec("INSERT INTO s1_dup VALUES (1, CONVERT(0x00 USING utf8mb4)), (2, CONVERT(0x00 USING utf8mb4))")
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_dup INTERSECT ALL SELECT c FROM s2_0900) u"))
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_dup EXCEPT ALL SELECT c FROM s2_0900) u"))

				// utf8mb4_unicode_ci PAD SPACE: NUL = '' = ' '.
				exec("CREATE TABLE s1_uni (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_unicode_ci)")
				exec("CREATE TABLE s2_uni (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_unicode_ci)")
				exec("CREATE TABLE s3_uni (id INT PRIMARY KEY, c VARCHAR(8) COLLATE utf8mb4_unicode_ci)")
				exec("INSERT INTO s1_uni VALUES (1, CONVERT(0x00 USING utf8mb4))")
				exec("INSERT INTO s2_uni VALUES (1, '')")
				exec("INSERT INTO s3_uni VALUES (1, ' ')")

				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni UNION SELECT c FROM s2_uni) u"))
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni INTERSECT SELECT c FROM s2_uni) u"))
				require.Equal(t, 0, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni EXCEPT SELECT c FROM s2_uni) u"))
				require.Equal(t, 2, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni UNION ALL SELECT c FROM s2_uni) u"))
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni UNION SELECT c FROM s3_uni) u"))
				require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni INTERSECT SELECT c FROM s3_uni) u"))
				require.Equal(t, 0, queryInt("SELECT COUNT(*) FROM (SELECT c FROM s1_uni EXCEPT SELECT c FROM s3_uni) u"))
			})

			// R3-H2: Order-independent multi-operand permutations (IN, BETWEEN, CONCAT, CASE, 3-way UNION)
			// plus unicode_ci vs general_ci REGEXP / REGEXP_LIKE conflict enforcement.
			t.Run("R3_H2_three_operand_permutations_and_regexp", func(t *testing.T) {
				assertIllegalMix := func(q string) {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(t, qErr, q)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, qErr, &mysqlErr, q)
					require.Equal(t, uint16(moerr.ER_CANT_AGGREGATE_2COLLATIONS), mysqlErr.Number, q)
				}
				exec(`CREATE TABLE t_perm (
					id INT PRIMARY KEY,
					a VARCHAR(10) COLLATE utf8mb4_0900_ai_ci,
					b VARCHAR(10) COLLATE utf8mb4_unicode_ci,
					g VARCHAR(10) COLLATE utf8mb4_general_ci,
					k VARBINARY(10)
				)`)
				exec("INSERT INTO t_perm VALUES (1, '', ' ', '', '')")

				require.Equal(t, 1, queryInt("SELECT a IN (b, k) FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT a IN (k, b) FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT k IN (a, b) FROM t_perm"))
				require.Equal(t, 0, queryInt("SELECT a BETWEEN b AND k FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT a BETWEEN k AND b FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT CONCAT(a, b, k) = ' ' FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT CONCAT(a, k, b) = ' ' FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT CASE WHEN id = 1 THEN a WHEN id = 2 THEN b ELSE k END = '' FROM t_perm"))
				require.Equal(t, 1, queryInt("SELECT CASE WHEN id = 1 THEN a WHEN id = 2 THEN k ELSE b END = '' FROM t_perm"))
				require.Equal(t, 2, queryInt("SELECT COUNT(*) FROM (SELECT a FROM t_perm UNION SELECT b FROM t_perm UNION SELECT k FROM t_perm) u"))
				require.Equal(t, 2, queryInt("SELECT COUNT(*) FROM (SELECT a FROM t_perm UNION SELECT k FROM t_perm UNION SELECT b FROM t_perm) u"))

				assertIllegalMix("SELECT a REGEXP g FROM t_perm")
				assertIllegalMix("SELECT g REGEXP a FROM t_perm")
				assertIllegalMix("SELECT REGEXP_LIKE(a, g) FROM t_perm")
				assertIllegalMix("SELECT REGEXP_LIKE(g, a) FROM t_perm")
				assertIllegalMix("SELECT b REGEXP a FROM t_perm")
				assertIllegalMix("SELECT 'a' COLLATE utf8mb4_unicode_ci REGEXP 'a' COLLATE utf8mb4_general_ci")
				require.Equal(t, 1, queryInt("SELECT 'a' COLLATE utf8mb4_unicode_ci REGEXP '^A$'"))
			})

			// R4-H1a.2 & R4-H2: Constant-list IN/NOT IN folding with VARBINARY
			// plus PREPARE / @var IN & NOT IN mixed-UCA conflict preservation.
			t.Run("R4_H1a2_constant_list_fold_and_H2_param_in_conflicts", func(t *testing.T) {
				assertIllegalMix := func(q string) {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(t, qErr, q)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, qErr, &mysqlErr, q)
					require.Equal(t, uint16(moerr.ER_CANT_AGGREGATE_2COLLATIONS), mysqlErr.Number, q)
				}
				assertPrepareIllegalMix := func(q string) {
					t.Helper()
					_, pErr := conn.ExecContext(ctx, q)
					require.Error(t, pErr, q)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, pErr, &mysqlErr, q)
					require.Equal(t, uint16(moerr.ER_CANT_AGGREGATE_2COLLATIONS), mysqlErr.Number, q)
				}

				// R3-H1a.2: raw/binary IN & NOT IN constant list folding on both 0900_ai_ci & unicode_ci.
				exec(`CREATE TABLE uca_fold (
					id INT PRIMARY KEY,
					a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci,
					u VARCHAR(16) COLLATE utf8mb4_unicode_ci,
					k VARBINARY(16)
				)`)
				exec("INSERT INTO uca_fold VALUES (1, 'x', 'x', 'z'), (2, 'w', 'w', 'w'), (3, CONVERT(0x00 USING utf8mb4), CONVERT(0x00 USING utf8mb4), '')")
				require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM uca_fold WHERE a IN ('x', 'y', k) ORDER BY id"))
				require.Equal(t, []int{3}, queryIntList("SELECT id FROM uca_fold WHERE a NOT IN ('x', 'y', k) ORDER BY id"))
				require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM uca_fold WHERE a IN (k, 'x', 'y') ORDER BY id"))
				require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM uca_fold WHERE u IN ('x', 'y', k) ORDER BY id"))
				require.Equal(t, []int{3}, queryIntList("SELECT id FROM uca_fold WHERE u NOT IN ('x', 'y', k) ORDER BY id"))

				// R3-H2: PREPARE and @var IN / NOT IN preserve mixed-UCA conflict,
				// while legal binary-winner and explicit-override controls succeed.
				exec(`CREATE TABLE uca_param (
					id INT PRIMARY KEY,
					a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci,
					b VARCHAR(16) COLLATE utf8mb4_unicode_ci,
					k VARBINARY(16)
				)`)
				exec("INSERT INTO uca_param VALUES (1, '', ' ', '')")
				exec("SET @v_r4 = 'z'")
				exec("SET @v_nul_r4 = CONVERT(0x00 USING utf8mb4)")

				assertPrepareIllegalMix("PREPARE s_r4_1 FROM 'SELECT a IN (b, ?) FROM uca_param'")
				assertPrepareIllegalMix("PREPARE s_r4_2 FROM 'SELECT a IN (?, b) FROM uca_param'")
				assertPrepareIllegalMix("PREPARE s_r4_3 FROM 'SELECT b IN (a, ?) FROM uca_param'")
				assertPrepareIllegalMix("PREPARE s_r4_4 FROM 'SELECT a NOT IN (b, ?) FROM uca_param'")
				assertPrepareIllegalMix("PREPARE s_r4_5 FROM 'SELECT a NOT IN (?, b) FROM uca_param'")
				assertIllegalMix("SELECT a IN (b, @v_r4) FROM uca_param")
				assertIllegalMix("SELECT a IN (@v_r4, b) FROM uca_param")
				assertIllegalMix("SELECT a NOT IN (b, @v_r4) FROM uca_param")

				exec("PREPARE ok_bin_r4 FROM 'SELECT a IN (b, k, ?) FROM uca_param'")
				require.Equal(t, 1, queryInt("EXECUTE ok_bin_r4 USING @v_r4"))
				exec("DEALLOCATE PREPARE ok_bin_r4")

				exec("PREPARE ok_exp_r4 FROM 'SELECT a IN (b COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_param'")
				require.Equal(t, 1, queryInt("EXECUTE ok_exp_r4 USING @v_nul_r4"))
				exec("DEALLOCATE PREPARE ok_exp_r4")

				exec("PREPARE ok_exp2_r4 FROM 'SELECT a IN (b, ''z'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_param'")
				require.Equal(t, 1, queryInt("EXECUTE ok_exp2_r4 USING @v_nul_r4"))
				exec("DEALLOCATE PREPARE ok_exp2_r4")

				// Whole-list explicit collation overrides a's implicit 0900_ai_ci (NO PAD)
				// with unicode_ci (PAD SPACE) across both constant-list and row-fallback items.
				require.Equal(t, 1, queryInt("SELECT a IN (' ' COLLATE utf8mb4_unicode_ci, 'z') FROM uca_param"))
				require.Equal(t, 1, queryInt("SELECT a IN (' ', 'z', b COLLATE utf8mb4_unicode_ci) FROM uca_param"))
				require.Equal(t, 0, queryInt("SELECT a IN (' ', 'z', b COLLATE utf8mb4_0900_ai_ci) FROM uca_param"))
			})

			// R5-H2: Explicit textual UCA winner over weaker VARBINARY LHS or binary RHS
			// MUST validate UTF-8 identically across direct =, no-param IN, PREPARE ?, and @var,
			// while preserving valid NUL/PAD comparisons and binary-winner controls.
			t.Run("R5_H2_binary_left_explicit_uca_in_validation", func(t *testing.T) {
				exec(`CREATE TABLE uca_binary_left (
					id INT PRIMARY KEY,
					k VARBINARY(16),
					a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci
				)`)
				exec("INSERT INTO uca_binary_left VALUES (1, 0xff, 'x')")
				exec("SET @v_r5 = 'z'")
				exec("SET @v_bin_r5 = 0xff")

				assertInvalidUTF8 := func(q string) {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(t, qErr, q)
					require.ErrorContains(t, qErr, "Cannot convert string", q)
				}
				assertPreparedInvalidUTF8 := func(name, prepSQL string) {
					t.Helper()
					exec(prepSQL)
					defer exec("DEALLOCATE PREPARE " + name)
					assertInvalidUTF8("EXECUTE " + name + " USING @v_r5")
				}

				assertInvalidUTF8("SELECT k = 'x' COLLATE utf8mb4_0900_ai_ci FROM uca_binary_left")
				assertInvalidUTF8("SELECT k = 'x' COLLATE utf8mb4_unicode_ci FROM uca_binary_left")
				assertInvalidUTF8("SELECT k IN ('x' COLLATE utf8mb4_0900_ai_ci, 'z') FROM uca_binary_left")
				assertInvalidUTF8("SELECT k IN ('x' COLLATE utf8mb4_unicode_ci, 'z') FROM uca_binary_left")
				assertPreparedInvalidUTF8("p_r5_1", "PREPARE p_r5_1 FROM 'SELECT k IN (''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'")
				assertPreparedInvalidUTF8("p_r5_2", "PREPARE p_r5_2 FROM 'SELECT k IN (?, ''x'' COLLATE utf8mb4_0900_ai_ci) FROM uca_binary_left'")
				assertPreparedInvalidUTF8("p_r5_3", "PREPARE p_r5_3 FROM 'SELECT k NOT IN (''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'")
				assertPreparedInvalidUTF8("p_r5_4", "PREPARE p_r5_4 FROM 'SELECT k IN (''x'' COLLATE utf8mb4_unicode_ci, ?) FROM uca_binary_left'")
				assertPreparedInvalidUTF8("p_r5_5", "PREPARE p_r5_5 FROM 'SELECT k NOT IN (?, ''x'' COLLATE utf8mb4_unicode_ci) FROM uca_binary_left'")
				assertPreparedInvalidUTF8("p_r5_6", "PREPARE p_r5_6 FROM 'SELECT k IN (''x'' COLLATE utf8mb4_0900_ai_ci, ''z'', ?) FROM uca_binary_left'")
				assertInvalidUTF8("SELECT k IN ('x' COLLATE utf8mb4_0900_ai_ci, @v_r5) FROM uca_binary_left")
				assertInvalidUTF8("SELECT k NOT IN (@v_r5, 'x' COLLATE utf8mb4_unicode_ci) FROM uca_binary_left")
				assertPreparedInvalidUTF8("p_r5_7", "PREPARE p_r5_7 FROM 'SELECT a IN (0xff, ''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'")

				// Binary-winner controls on the same invalid-UTF8 row MUST succeed.
				exec("PREPARE p_r5_bin1 FROM 'SELECT k IN (''x'', ?) FROM uca_binary_left'")
				require.Equal(t, 0, queryInt("EXECUTE p_r5_bin1 USING @v_r5"))
				require.Equal(t, 1, queryInt("EXECUTE p_r5_bin1 USING @v_bin_r5"))
				exec("DEALLOCATE PREPARE p_r5_bin1")

				exec("PREPARE p_r5_bin2 FROM 'SELECT k IN (''x'' COLLATE binary, ?) FROM uca_binary_left'")
				require.Equal(t, 0, queryInt("EXECUTE p_r5_bin2 USING @v_r5"))
				require.Equal(t, 1, queryInt("EXECUTE p_r5_bin2 USING @v_bin_r5"))
				exec("DEALLOCATE PREPARE p_r5_bin2")

				exec("PREPARE p_r5_bin3 FROM 'SELECT k IN (a, ?) FROM uca_binary_left'")
				require.Equal(t, 0, queryInt("EXECUTE p_r5_bin3 USING @v_r5"))
				exec("DEALLOCATE PREPARE p_r5_bin3")

				// Valid UTF-8 / NUL / PAD rows under explicit UCA IN / NOT IN with ? and @var.
				exec(`CREATE TABLE uca_binary_valid (
					id INT PRIMARY KEY,
					k VARBINARY(16)
				)`)
				exec("INSERT INTO uca_binary_valid VALUES (1, 0x00), (2, ' '), (3, 'A')")
				exec("SET @v_emp_r5 = ''")

				exec("PREPARE p_r5_v0900 FROM 'SELECT id FROM uca_binary_valid WHERE k IN (''a'' COLLATE utf8mb4_0900_ai_ci, ?) ORDER BY id'")
				require.Equal(t, []int{1, 3}, queryIntList("EXECUTE p_r5_v0900 USING @v_emp_r5"))
				exec("DEALLOCATE PREPARE p_r5_v0900")

				exec("PREPARE p_r5_vuni FROM 'SELECT id FROM uca_binary_valid WHERE k IN (''a'' COLLATE utf8mb4_unicode_ci, ?) ORDER BY id'")
				require.Equal(t, []int{1, 2, 3}, queryIntList("EXECUTE p_r5_vuni USING @v_emp_r5"))
				exec("DEALLOCATE PREPARE p_r5_vuni")

				require.Equal(t, []int{2}, queryIntList("SELECT id FROM uca_binary_valid WHERE k NOT IN ('a' COLLATE utf8mb4_0900_ai_ci, @v_emp_r5) ORDER BY id"))
			})

			// R6-H2: Numeric, decimal, and temporal IN / NOT IN MUST preserve
			// non-text comparison semantics even when the RHS contains hex/binary
			// values alongside explicit UCA string collations, while heterogeneous
			// textual-LHS lists continue to validate losing binary operands.
			t.Run("R6_H2_numeric_temporal_in_preserves_domain", func(t *testing.T) {
				exec(`CREATE TABLE uca_num_in (
					id INT PRIMARY KEY,
					dec_col DECIMAL(10, 2),
					dt DATE,
					k VARBINARY(16),
					a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci,
					b VARCHAR(16) COLLATE utf8mb4_unicode_ci
				)`)
				exec("INSERT INTO uca_num_in VALUES (255, 255.00, '2026-01-01', 0xff, '255', '256'), (256, 256.00, '2026-01-02', '256', '999', '256')")
				exec("SET @v_num_r6 = 999")

				// Direct pairwise equality oracles.
				require.Equal(t, []int{1, 0}, queryIntList("SELECT id = 0xff FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{0, 1}, queryIntList("SELECT id = '256' COLLATE utf8mb4_0900_ai_ci FROM uca_num_in ORDER BY id"))

				// Numeric IN / NOT IN across both UCA collations, permutations, PREPARE ?, and @var.
				require.Equal(t, []int{1, 1}, queryIntList("SELECT id IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{0, 0}, queryIntList("SELECT id NOT IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{1, 1}, queryIntList("SELECT id IN ('256' COLLATE utf8mb4_0900_ai_ci, 0xff) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{1, 1}, queryIntList("SELECT id IN (0xff, '256' COLLATE utf8mb4_unicode_ci) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{0, 0}, queryIntList("SELECT id NOT IN (0xff, '256' COLLATE utf8mb4_unicode_ci) FROM uca_num_in ORDER BY id"))

				exec("PREPARE pn_r6_1 FROM 'SELECT id IN (0xff, ''256'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_num_in ORDER BY id'")
				require.Equal(t, []int{1, 1}, queryIntList("EXECUTE pn_r6_1 USING @v_num_r6"))
				exec("DEALLOCATE PREPARE pn_r6_1")

				exec("PREPARE pn_r6_2 FROM 'SELECT id NOT IN (?, ''256'' COLLATE utf8mb4_unicode_ci, 0xff) FROM uca_num_in ORDER BY id'")
				require.Equal(t, []int{0, 0}, queryIntList("EXECUTE pn_r6_2 USING @v_num_r6"))
				exec("DEALLOCATE PREPARE pn_r6_2")

				require.Equal(t, []int{1, 1}, queryIntList("SELECT id IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci, @v_num_r6) FROM uca_num_in ORDER BY id"))

				// Decimal, temporal, binary-column RHS, and mixed-UCA-RHS under numeric LHS.
				require.Equal(t, []int{1, 1}, queryIntList("SELECT dec_col IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{0, 0}, queryIntList("SELECT dec_col NOT IN (0xff, '256' COLLATE utf8mb4_unicode_ci) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{1, 1}, queryIntList("SELECT id IN (a, b) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{1, 1}, queryIntList("SELECT dt IN (0x323032362d30312d3031, '2026-01-02' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in ORDER BY id"))
				require.Equal(t, []int{1}, queryIntList("SELECT id IN (k, '999' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in WHERE id = 256"))
				// On the row where k = 0xff, id IN (k, '255' COLLATE ...) stays in the
				// numeric domain (matching direct id = k: integer cast error, NOT UTF-8 conversion).
				var binColErr error
				binRows, binColErr := conn.QueryContext(ctx, "SELECT id IN (k, '255' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in WHERE id = 255")
				if binColErr == nil {
					defer binRows.Close()
					for binRows.Next() {
					}
					binColErr = binRows.Err()
				}
				require.Error(t, binColErr)
				require.ErrorContains(t, binColErr, "invalid argument cast to int")
				require.NotContains(t, binColErr.Error(), "Cannot convert string")

				// Heterogeneous textual-LHS control MUST STILL validate losing binary RHS.
				rows, qErr := conn.QueryContext(ctx, "SELECT a IN (0xff, 1, 'x' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in")
				if qErr == nil {
					defer rows.Close()
					for rows.Next() {
					}
					qErr = rows.Err()
				}
				require.Error(t, qErr)
				require.ErrorContains(t, qErr, "Cannot convert string")
			})

			// R7-H1: Full-arity REGEXP_INSTR/6, REGEXP_SUBSTR/5, REGEXP_REPLACE/6
			// with implicit & explicit UCA collations (utf8mb4_unicode_ci / utf8mb4_0900_ai_ci),
			// conflict checks, binary/utf8mb4_bin precedence, CHAR/TEXT, PREPARE ?, and
			// downstream logical UCA value-result semantics.
			t.Run("R7_H1_regexp_match_type_uca_collations", func(t *testing.T) {
				exec(`CREATE TABLE r6_regexp_pattern (
					id INT PRIMARY KEY,
					p VARCHAR(16) COLLATE utf8mb4_unicode_ci,
					p0900 VARCHAR(16) COLLATE utf8mb4_0900_ai_ci,
					g VARCHAR(16) COLLATE utf8mb4_general_ci,
					ubin VARCHAR(16) COLLATE utf8mb4_bin,
					vplain VARCHAR(16),
					k VARBINARY(16),
					c0900 CHAR(16) COLLATE utf8mb4_0900_ai_ci,
					tuni TEXT COLLATE utf8mb4_unicode_ci
				)`)
				exec("INSERT INTO r6_regexp_pattern VALUES (1, 'abc', 'abc', 'abc', 'abc', 'abc', 'abc', 'Abc abc', 'Abc abc')")

				queryStr := func(q string) string {
					t.Helper()
					var s string
					require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&s), q)
					return s
				}
				assertIllegalMix := func(q string) {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(t, qErr, q)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, qErr, &mysqlErr, q)
					require.Equal(t, uint16(moerr.ER_CANT_AGGREGATE_2COLLATIONS), mysqlErr.Number, q)
				}

				// Exact Codex repro: declared utf8mb4_unicode_ci pattern column p & general_ci control g.
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc', p, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, "Abc", queryStr("SELECT REGEXP_SUBSTR('Abc abc', p, 1, 1, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, "X X", queryStr("SELECT REGEXP_REPLACE('Abc abc', p, 'X', 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc', g, 1, 1, 0, 'u') FROM r6_regexp_pattern"))

				// Empty match_type '' and explicit 'c' / 'i' override controls.
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc', p, 1, 1, 0, '') FROM r6_regexp_pattern"))
				require.Equal(t, 5, queryInt("SELECT REGEXP_INSTR('Abc abc', p, 1, 1, 0, 'c') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc', ubin, 1, 1, 0, 'i') FROM r6_regexp_pattern"))

				// Implicit & explicit utf8mb4_0900_ai_ci (255) as subject or pattern, plus CHAR/TEXT and uncollated vplain.
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc', p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, "Abc", queryStr("SELECT REGEXP_SUBSTR('Abc abc', p0900, 1, 1, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, "X X", queryStr("SELECT REGEXP_REPLACE('Abc abc', p0900, 'X', 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_0900_ai_ci, 'abc', 1, 1, 0, 'u')"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc', 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 0, 'u')"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR(c0900, 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR(tuni, 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR(c0900, vplain, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR(tuni, vplain, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_0900_ai_ci, ubin, 1, 1, 0, 'u') FROM r6_regexp_pattern"))

				// Binary / utf8mb4_bin precedence controls (case-sensitive => position 5).
				require.Equal(t, 5, queryInt("SELECT REGEXP_INSTR(c0900, ubin, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 5, queryInt("SELECT REGEXP_INSTR(tuni, ubin, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 5, queryInt("SELECT REGEXP_INSTR(c0900, k, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 5, queryInt("SELECT REGEXP_INSTR(tuni, k, 1, 1, 0, 'u') FROM r6_regexp_pattern"))

				// Invalid UTF-8 binary subject losing to explicit UCA pattern validates UTF-8.
				invRows, invErr := conn.QueryContext(ctx, "SELECT REGEXP_INSTR(CAST(0xff AS VARBINARY(4)), 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 0, 'u')")
				if invErr == nil {
					defer invRows.Close()
					for invRows.Next() {
					}
					invErr = invRows.Err()
				}
				require.Error(t, invErr)
				require.ErrorContains(t, invErr, "Cannot convert string")

				// Incompatible implicit/explicit ties & rank-1 NONE raise ER_CANT_AGGREGATE_2COLLATIONS.
				// Implicit unicode_ci vs general_ci preserves 4.2 general_ci compatibility per #36258.
				assertIllegalMix("SELECT REGEXP_INSTR(p0900, g, 1, 1, 0, 'u') FROM r6_regexp_pattern")
				assertIllegalMix("SELECT REGEXP_SUBSTR(p, p0900, 1, 1, 'u') FROM r6_regexp_pattern")
				assertIllegalMix("SELECT REGEXP_REPLACE(p0900, g, 'X', 1, 0, 'u') FROM r6_regexp_pattern")
				assertIllegalMix("SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_0900_ai_ci, 'abc' COLLATE utf8mb4_unicode_ci, 1, 1, 0, 'u')")
				assertIllegalMix("SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_unicode_ci, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 0, 'u')")
				assertIllegalMix("SELECT REGEXP_INSTR(CONCAT(p0900, g), 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern")

				// Downstream consumers of REGEXP_SUBSTR/5 & REGEXP_REPLACE/6 preserve logical UCA identity & PAD/NO PAD.
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_0900_ai_ci, '^a.*$', 1, 1, 'u') = 'ab'"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_0900_ai_ci, '^a.*$', 1, 1, 'u') = 'ab '"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_unicode_ci, '^a.*$', 1, 1, 'u') = 'ab '"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('a' COLLATE utf8mb4_0900_ai_ci, 'A' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') = 'a'"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc abc', p, 1, 1, 'u') = 'abc ' FROM r6_regexp_pattern"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR('Abc abc', p0900, 1, 1, 'u') = 'abc ' FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_REPLACE('Abc abc', p0900, 'X', 1, 0, 'u') = 'x x' FROM r6_regexp_pattern"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'abc', 1, 1, 'u') REGEXP '^ABC$'"))

				// User variable @var and PREPARE ? controls (string => CI 1; binary => CS 5).
				exec("SET @v_r7_s = 'Abc abc'")
				exec("SET @v_r7_b = BINARY 'Abc abc'")
				exec("SET @v_r7_p = 'abc'")
				exec("SET @v_r7_bp = BINARY 'abc'")

				require.Equal(t, 1, queryInt("SELECT REGEXP_INSTR(@v_r7_s, p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern"))
				require.Equal(t, 5, queryInt("SELECT REGEXP_INSTR(@v_r7_b, p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern"))

				exec("PREPARE pr_r7_1 FROM 'SELECT REGEXP_INSTR(?, p0900, 1, 1, 0, ''u'') FROM r6_regexp_pattern'")
				require.Equal(t, 1, queryInt("EXECUTE pr_r7_1 USING @v_r7_s"))
				require.Equal(t, 5, queryInt("EXECUTE pr_r7_1 USING @v_r7_b"))
				exec("DEALLOCATE PREPARE pr_r7_1")

				exec("PREPARE pr_r7_2 FROM 'SELECT REGEXP_INSTR(c0900, ?, 1, 1, 0, ''u'') FROM r6_regexp_pattern'")
				require.Equal(t, 1, queryInt("EXECUTE pr_r7_2 USING @v_r7_p"))
				require.Equal(t, 5, queryInt("EXECUTE pr_r7_2 USING @v_r7_bp"))
				exec("DEALLOCATE PREPARE pr_r7_2")
			})

			// R8-H1: Enclosing expressions with user variables in match_type,
			// replacement, numeric pos, pattern, or subject MUST preserve both
			// restored logical UCA result domain (NO PAD / PAD SPACE / U+0000 /
			// explicit rank 0) AND runtime CharsetUTF8 CI matching.
			t.Run("R8_H1_regexp_match_type_user_var_enclosing_domain", func(t *testing.T) {
				exec(`CREATE TABLE r8_regexp_uv (
					id INT PRIMARY KEY,
					p VARCHAR(16) COLLATE utf8mb4_unicode_ci,
					p0900 VARCHAR(16) COLLATE utf8mb4_0900_ai_ci
				)`)
				exec("INSERT INTO r8_regexp_uv VALUES (1, 'abc', 'abc')")
				exec("SET @r7_flag = 'u'")
				exec("SET @r7_repl = 'X'")
				exec("SET @r7_pat = 'Abc'")
				exec("SET @r7_subj = 'Abc abc'")
				exec("SET @r7_pos = 1")
				exec("SET @r7_bin = BINARY 'Abc'")
				exec("SET @r7_bin_subj = BINARY 'Abc abc'")

				// Fixed-flag control vs flag-only user variable (exact Codex R7 repro).
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, 'u') = 'Abc' COLLATE utf8mb4_0900_ai_ci"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) = 'Abc' COLLATE utf8mb4_0900_ai_ci"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) = 'Abc '"))

				// REGEXP_REPLACE/6 with replacement, pos, and flag user variables.
				require.Equal(t, 1, queryInt("SELECT REGEXP_REPLACE('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', @r7_repl, @r7_pos, 0, @r7_flag) = 'X' COLLATE utf8mb4_0900_ai_ci"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_REPLACE('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', @r7_repl, 1, 0, @r7_flag) = 'X '"))

				// Pattern user variable (string and binary losing to explicit rank 0).
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, @r7_pat, 1, 1, 'u') = 'Abc' COLLATE utf8mb4_0900_ai_ci"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, @r7_pat, 1, 1, 'u') = 'Abc '"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, @r7_bin, 1, 1, 'u') = 'Abc '"))

				// Subject user variable: preserves BOTH runtime CI ('Abc') AND logical UCA 0900 NO PAD.
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(@r7_subj, 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') = 'Abc' COLLATE utf8mb4_0900_ai_ci"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(@r7_subj, 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') = 'Abc '"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(@r7_subj, p0900, 1, 1, @r7_flag) = 'Abc' FROM r8_regexp_uv"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(@r7_subj, p0900, 1, 1, @r7_flag) = 'Abc ' FROM r8_regexp_uv"))

				// Binary-winner control: implicit UCA column vs binary user variable stays binary CS.
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(@r7_bin_subj, p0900, 1, 1, @r7_flag) = 'abc' FROM r8_regexp_uv"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(@r7_bin_subj, p0900, 1, 1, @r7_flag) = 'Abc' FROM r8_regexp_uv"))

				// U+0000 ignorable weights + utf8mb4_unicode_ci PAD SPACE vs utf8mb4_0900_ai_ci NO PAD with @var.
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_0900_ai_ci, '^a.*$', 1, 1, @r7_flag) = 'ab'"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_0900_ai_ci, '^a.*$', 1, 1, @r7_flag) = 'ab '"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR(CONCAT('a', CONVERT(0x00 USING utf8mb4), 'b') COLLATE utf8mb4_unicode_ci, '^a.*$', 1, 1, @r7_flag) = 'ab '"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc abc', p, 1, 1, @r7_flag) = 'abc ' FROM r8_regexp_uv"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR('Abc abc', p0900, 1, 1, @r7_flag) = 'abc ' FROM r8_regexp_uv"))

				// Enclosing CONCAT, CASE, IN, nested REGEXP_SUBSTR, and PREPARE / EXECUTE.
				require.Equal(t, 0, queryInt("SELECT CONCAT(REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag), '!') = 'Abc! '"))
				require.Equal(t, 0, queryInt("SELECT CASE WHEN id = 1 THEN REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) ELSE 'z' END = 'Abc ' FROM r8_regexp_uv"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(REGEXP_SUBSTR('Abc abc' COLLATE utf8mb4_0900_ai_ci, 'abc', 1, 1, @r7_flag), @r7_pat, 1, 1, @r7_flag) = 'Abc '"))
				require.Equal(t, 1, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) IN ('abc', 'xyz')"))
				require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) IN ('abc ', 'xyz')"))

				exec("PREPARE pr_r8_1 FROM 'SELECT REGEXP_SUBSTR(''Abc'' COLLATE utf8mb4_0900_ai_ci, ''Abc'', 1, 1, ?) = ''Abc '' COLLATE utf8mb4_0900_ai_ci'")
				require.Equal(t, 0, queryInt("EXECUTE pr_r8_1 USING @r7_flag"))
				exec("DEALLOCATE PREPARE pr_r8_1")
			})

			// R9-H1: ONLY_FULL_GROUP_BY MUST NOT prove storage-key uniqueness when an
			// explicit COLLATE changes the grouping or equality equivalence domain
			// (PAD SPACE / CI / UCA) relative to the raw VARCHAR storage key.
			t.Run("R9_H1_only_full_group_by_collated_group_keys", func(t *testing.T) {
				var prevSQLMode string
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&prevSQLMode))
				exec("SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'")
				defer func() {
					_, _ = conn.ExecContext(ctx, fmt.Sprintf("SET SESSION sql_mode = '%s'", prevSQLMode))
				}()

				assertErrCode := func(q string, code uint16) {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(t, qErr, q)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, qErr, &mysqlErr, q)
					require.Equal(t, code, mysqlErr.Number, q)
				}
				assertErr1055 := func(q string) {
					t.Helper()
					assertErrCode(q, uint16(moerr.ER_WRONG_FIELD_WITH_GROUP))
				}
				assertErr1140 := func(q string) {
					t.Helper()
					assertErrCode(q, uint16(moerr.ER_MIX_OF_GROUP_FUNC_AND_FIELDS))
				}

				// Exact Codex R8 repro 1: NOT NULL UNIQUE raw utf8mb4_bin key with PAD SPACE fold.
				exec(`CREATE TABLE r8_fd (
					k VARCHAR(16) COLLATE utf8mb4_bin NOT NULL,
					payload VARCHAR(20),
					UNIQUE KEY uk_bin(k)
				)`)
				exec("INSERT INTO r8_fd VALUES ('a', 'p1'), ('a ', 'p2')")

				require.Equal(t, []int{1, 1}, queryIntList("SELECT COUNT(*) FROM r8_fd GROUP BY k"))
				require.Equal(t, []int{2}, queryIntList("SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci"))
				require.Equal(t, []int{2}, queryIntList("SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_bin"))

				// Projecting the exact grouped collated expression itself remains valid.
				var gk string
				var gcnt int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT k COLLATE utf8mb4_unicode_ci, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci").Scan(&gk, &gcnt))
				require.Equal(t, 2, gcnt)

				// Valid raw-key FD controls (bare k, k COLLATE ..., k, and exact WHERE k = 'a').
				queryPayloadCounts := func(q string) ([]string, []int) {
					t.Helper()
					rows, rErr := conn.QueryContext(ctx, q)
					require.NoError(t, rErr, q)
					defer rows.Close()
					var payloads []string
					var counts []int
					for rows.Next() {
						var p string
						var c int
						require.NoError(t, rows.Scan(&p, &c), q)
						payloads = append(payloads, p)
						counts = append(counts, c)
					}
					require.NoError(t, rows.Err(), q)
					return payloads, counts
				}

				ps1, cs1 := queryPayloadCounts("SELECT payload, COUNT(*) FROM r8_fd GROUP BY k ORDER BY payload")
				require.Equal(t, []string{"p1", "p2"}, ps1)
				require.Equal(t, []int{1, 1}, cs1)

				ps2, cs2 := queryPayloadCounts("SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci, k ORDER BY payload")
				require.Equal(t, []string{"p1", "p2"}, ps2)
				require.Equal(t, []int{1, 1}, cs2)

				var wp string
				var wc int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT payload, COUNT(*) FROM r8_fd WHERE k = 'a'").Scan(&wp, &wc))
				require.Equal(t, "p1", wp)
				require.Equal(t, 1, wc)

				// Folded grouping / equality domains MUST reject ungrouped columns (1055 with GROUP BY, 1140 without GROUP BY).
				assertErr1055("SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci")
				assertErr1055("SELECT k, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci")
				assertErr1055("SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_bin")
				assertErr1055("SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_general_ci")
				assertErr1055("SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci, k WITH ROLLUP")
				assertErr1055("SELECT k COLLATE utf8mb4_unicode_ci AS gk, payload, COUNT(*) FROM r8_fd GROUP BY gk")
				assertErr1055("SELECT k COLLATE utf8mb4_unicode_ci AS gk, payload, COUNT(*) FROM r8_fd GROUP BY 1")
				assertErr1055("SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci HAVING payload = 'p1'")
				assertErr1055("SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci ORDER BY payload")
				assertErr1055("SELECT payload, COUNT(*) FROM r8_fd WHERE k COLLATE utf8mb4_unicode_ci = 'a' GROUP BY k COLLATE utf8mb4_unicode_ci")
				assertErr1140("SELECT payload, COUNT(*) FROM r8_fd WHERE k COLLATE utf8mb4_unicode_ci = 'a'")
				assertErr1055("SELECT a.payload, b.payload, COUNT(*) FROM r8_fd a JOIN r8_fd b ON a.k COLLATE utf8mb4_unicode_ci = b.k COLLATE utf8mb4_unicode_ci GROUP BY a.k")
				assertErr1055("WITH d AS (SELECT k COLLATE utf8mb4_unicode_ci AS gk, payload FROM r8_fd) SELECT payload, COUNT(*) FROM d GROUP BY gk")

				// Exact Codex R8 repro 2: raw utf8mb4_bin PRIMARY KEY with NO PAD CI fold.
				exec("CREATE TABLE r8_fd_pk (k VARCHAR(16) COLLATE utf8mb4_bin PRIMARY KEY, v INT)")
				exec("INSERT INTO r8_fd_pk VALUES ('a', 1), ('A', 2)")
				require.Equal(t, []int{2}, queryIntList("SELECT COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci"))
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT k COLLATE utf8mb4_0900_ai_ci, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci").Scan(&gk, &gcnt))
				require.Equal(t, 2, gcnt)
				require.Equal(t, []int{1, 2}, queryIntList("SELECT v FROM r8_fd_pk GROUP BY k ORDER BY v"))
				require.Equal(t, []int{1, 2}, queryIntList("SELECT v FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci, k ORDER BY v"))
				assertErr1055("SELECT v, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci")
				assertErr1055("SELECT COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci HAVING v > 0")

				// Composite PK variant: (id, k COLLATE utf8mb4_0900_ai_ci) folds ('a'/'A').
				exec("CREATE TABLE r8_fd_cpk (id INT, k VARCHAR(16) COLLATE utf8mb4_bin, v INT, PRIMARY KEY (id, k))")
				exec("INSERT INTO r8_fd_cpk VALUES (1, 'a', 10), (1, 'A', 20)")
				require.Equal(t, []int{2}, queryIntList("SELECT COUNT(*) FROM r8_fd_cpk GROUP BY id, k COLLATE utf8mb4_0900_ai_ci"))
				require.Equal(t, []int{10, 20}, queryIntList("SELECT v FROM r8_fd_cpk GROUP BY id, k ORDER BY v"))
				assertErr1055("SELECT v, COUNT(*) FROM r8_fd_cpk GROUP BY id, k COLLATE utf8mb4_0900_ai_ci")
			})

			// R10-CR6508539253: UCA ORDER BY / DISTINCT / GROUP BY MUST derive sort
			// and equality keys from the materialized projection/group column so
			// volatile expressions such as NEXTVAL() are evaluated only once per row.
			t.Run("R10_CR6508539253_volatile_uca_order_single_eval", func(t *testing.T) {
				queryStringList := func(q string) []string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out []string
					for rows.Next() {
						var v string
						require.NoError(t, rows.Scan(&v), q)
						out = append(out, v)
					}
					require.NoError(t, rows.Err(), q)
					return out
				}
				queryStringPairs := func(q string) [][2]string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out [][2]string
					for rows.Next() {
						var a, b string
						require.NoError(t, rows.Scan(&a, &b), q)
						out = append(out, [2]string{a, b})
					}
					require.NoError(t, rows.Err(), q)
					return out
				}

				exec("CREATE TABLE t_r10 (id INT)")
				exec("INSERT INTO t_r10 VALUES (1), (2)")

				// Exact CR 6508539253 repro: non-DISTINCT 0900_ai_ci ASC.
				exec("CREATE SEQUENCE s_r10_asc START WITH 9")
				require.Equal(t, []string{"10", "9"}, queryStringList(
					"SELECT NEXTVAL('s_r10_asc') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 ORDER BY k"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_asc')"))

				// DESC ordering: '9', '10' with only 2 sequence draws.
				exec("CREATE SEQUENCE s_r10_desc START WITH 9")
				require.Equal(t, []string{"9", "10"}, queryStringList(
					"SELECT NEXTVAL('s_r10_desc') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 ORDER BY k DESC"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_desc')"))

				// utf8mb4_unicode_ci ordering.
				exec("CREATE SEQUENCE s_r10_uni START WITH 9")
				require.Equal(t, []string{"10", "9"}, queryStringList(
					"SELECT NEXTVAL('s_r10_uni') COLLATE utf8mb4_unicode_ci AS k FROM t_r10 ORDER BY k"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_uni')"))

				// LIMIT 1 with UCA ORDER BY.
				exec("CREATE SEQUENCE s_r10_lim START WITH 9")
				require.Equal(t, []string{"10"}, queryStringList(
					"SELECT NEXTVAL('s_r10_lim') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 ORDER BY k LIMIT 1"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_lim')"))

				// Positional ORDER BY 1.
				exec("CREATE SEQUENCE s_r10_pos START WITH 9")
				require.Equal(t, []string{"10", "9"}, queryStringList(
					"SELECT NEXTVAL('s_r10_pos') COLLATE utf8mb4_0900_ai_ci FROM t_r10 ORDER BY 1"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_pos')"))

				// SELECT DISTINCT + UCA ORDER BY (0900_ai_ci and unicode_ci).
				exec("CREATE SEQUENCE s_r10_dist0900 START WITH 9")
				require.Equal(t, []string{"10", "9"}, queryStringList(
					"SELECT DISTINCT NEXTVAL('s_r10_dist0900') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 ORDER BY k"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_dist0900')"))

				exec("CREATE SEQUENCE s_r10_distuni START WITH 9")
				require.Equal(t, []string{"10", "9"}, queryStringList(
					"SELECT DISTINCT NEXTVAL('s_r10_distuni') COLLATE utf8mb4_unicode_ci AS k FROM t_r10 ORDER BY k"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_distuni')"))

				// GROUP BY volatile UCA expression + ORDER BY.
				exec("CREATE SEQUENCE s_r10_grp START WITH 9")
				require.Equal(t, []string{"10", "9"}, queryStringList(
					"SELECT NEXTVAL('s_r10_grp') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 GROUP BY k ORDER BY k"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_grp')"))

				// Non-selected ORDER BY volatile UCA expression.
				exec("CREATE SEQUENCE s_r10_ordonly START WITH 9")
				ordIDs := queryIntList(
					"SELECT id FROM t_r10 ORDER BY NEXTVAL('s_r10_ordonly') COLLATE utf8mb4_0900_ai_ci")
				require.ElementsMatch(t, []int{1, 2}, ordIDs)
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_ordonly')"))

				// Multi-column multiple volatile expressions with distinct UCA collations.
				exec("CREATE SEQUENCE s_r10_m1 START WITH 9")
				exec("CREATE SEQUENCE s_r10_m2 START WITH 99")
				require.Equal(t, [][2]string{{"10", "100"}, {"9", "99"}}, queryStringPairs(
					"SELECT NEXTVAL('s_r10_m1') COLLATE utf8mb4_0900_ai_ci AS k1, NEXTVAL('s_r10_m2') COLLATE utf8mb4_unicode_ci AS k2 FROM t_r10 ORDER BY k1, k2"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('s_r10_m1')"))
				require.Equal(t, 100, queryInt("SELECT CURRVAL('s_r10_m2')"))

				// UNION ALL + UCA ORDER BY (2 branches x 2 rows = 4 draws total, not 8).
				exec("CREATE SEQUENCE s_r10_u START WITH 9")
				require.Equal(t, []string{"10", "11", "12", "9"}, queryStringList(
					"SELECT NEXTVAL('s_r10_u') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 UNION ALL SELECT NEXTVAL('s_r10_u') COLLATE utf8mb4_0900_ai_ci AS k FROM t_r10 ORDER BY k"))
				require.Equal(t, 12, queryInt("SELECT CURRVAL('s_r10_u')"))

				// Non-volatile controls: column, UPPER, CONCAT, and U+0000 ordering/ties.
				exec("CREATE TABLE t_r10_nv (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(16) COLLATE utf8mb4_unicode_ci)")
				exec("INSERT INTO t_r10_nv VALUES (1, 'b', 'b'), (2, CONCAT('a', CONVERT(0x00 USING utf8mb4)), CONCAT('a', CONVERT(0x00 USING utf8mb4))), (3, 'A', 'A ')")
				require.Equal(t, []int{2, 3, 1}, queryIntList("SELECT id FROM t_r10_nv ORDER BY s, id"))
				require.Equal(t, []string{"A\x00", "A", "B"}, queryStringList("SELECT UPPER(s) AS k FROM t_r10_nv ORDER BY k, id"))
				require.Equal(t, []string{"A !", "a\x00!", "b!"}, queryStringList("SELECT CONCAT(u, '!') AS k FROM t_r10_nv ORDER BY k, id"))
				require.Equal(t, []int{2, 3, 1}, queryIntList("SELECT id FROM t_r10_nv ORDER BY u, id"))
			})

			// R11-H1: DISTINCT with volatile physical-key projections MUST retain the
			// complete logical tuple before column pruning (H1a) and preserve stored
			// ENUM ordinal equality when mixed with volatile UCA projections (H1b).
			t.Run("R11_H1_distinct_tuple_retention_and_enum_provenance", func(t *testing.T) {
				queryStringList := func(q string) []string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out []string
					for rows.Next() {
						var v string
						require.NoError(t, rows.Scan(&v), q)
						out = append(out, v)
					}
					require.NoError(t, rows.Err(), q)
					return out
				}
				queryStringPairs := func(q string) [][2]string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out [][2]string
					for rows.Next() {
						var a, b string
						require.NoError(t, rows.Scan(&a, &b), q)
						out = append(out, [2]string{a, b})
					}
					require.NoError(t, rows.Err(), q)
					return out
				}

				// H1a exact repro: outer projection omits volatile UCA key (both 0900_ai_ci & unicode_ci).
				exec("CREATE TABLE r10_prune (id INT)")
				exec("INSERT INTO r10_prune VALUES (7), (7)")

				exec("CREATE SEQUENCE r10_prune_seq_0900 START WITH 9")
				require.Equal(t, []int{7, 7}, queryIntList(
					"SELECT id FROM (SELECT DISTINCT id, NEXTVAL('r10_prune_seq_0900') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) AS d"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('r10_prune_seq_0900')"))

				exec("CREATE SEQUENCE r10_prune_seq_uni START WITH 9")
				require.Equal(t, []int{7, 7}, queryIntList(
					"SELECT id FROM (SELECT DISTINCT id, NEXTVAL('r10_prune_seq_uni') COLLATE utf8mb4_unicode_ci AS k FROM r10_prune) AS d"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('r10_prune_seq_uni')"))

				// CTE and COUNT(*) with completely omitted volatile UCA key.
				exec("CREATE SEQUENCE r10_prune_cte_seq START WITH 9")
				require.Equal(t, []int{7, 7}, queryIntList(
					"WITH d AS (SELECT DISTINCT id, NEXTVAL('r10_prune_cte_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) SELECT id FROM d"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('r10_prune_cte_seq')"))

				exec("CREATE SEQUENCE r10_prune_cnt_seq START WITH 9")
				require.Equal(t, 2, queryInt(
					"SELECT COUNT(*) FROM (SELECT DISTINCT id, NEXTVAL('r10_prune_cnt_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) AS d"))
				require.Equal(t, 10, queryInt("SELECT CURRVAL('r10_prune_cnt_seq')"))

				// Hidden deterministic distinguishing column with constant volatile visible output.
				exec("CREATE TABLE r11_det (id INT)")
				exec("INSERT INTO r11_det VALUES (1), (2)")
				require.Equal(t, []string{"0", "0"}, queryStringList(
					"SELECT k FROM (SELECT DISTINCT id, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k FROM r11_det) AS d"))

				// H1b exact repro: mixed ENUM (ordinal 0 vs empty member ordinal 2) + volatile UCA.
				exec("CREATE TABLE r10_enum (e ENUM('x',''))")
				exec("INSERT IGNORE INTO r10_enum VALUES (0), (2)")
				require.Equal(t, [][2]string{{"", "0"}, {"", "0"}}, queryStringPairs(
					"SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k FROM r10_enum"))
				require.Equal(t, [][2]string{{"", "0"}, {"", "0"}}, queryStringPairs(
					"SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_unicode_ci AS k FROM r10_enum"))
				require.Equal(t, []string{"", ""}, queryStringList(
					"SELECT e FROM (SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k FROM r10_enum) AS d"))

				// Duplicate-but-canonically-equal and NO PAD vs PAD SPACE controls with volatile UCA DISTINCT.
				exec("CREATE TABLE r11_dup (c VARCHAR(16))")
				exec("INSERT INTO r11_dup VALUES ('a'), ('A'), (CONCAT('a', CONVERT(0x00 USING utf8mb4)))")
				require.Equal(t, 1, queryInt(
					"SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(c, CAST(SLEEP(0) AS CHAR)) COLLATE utf8mb4_0900_ai_ci AS k FROM r11_dup) AS d"))
				require.Equal(t, 1, queryInt(
					"SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(c, CAST(SLEEP(0) AS CHAR)) COLLATE utf8mb4_unicode_ci AS k FROM r11_dup) AS d"))

				exec("CREATE TABLE r11_space (c VARCHAR(16))")
				exec("INSERT INTO r11_space VALUES ('a'), ('a ')")
				require.Equal(t, 2, queryInt(
					"SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(c, IF(SLEEP(0) = 0, '', '')) COLLATE utf8mb4_0900_ai_ci AS k FROM r11_space) AS d"))
				require.Equal(t, 1, queryInt(
					"SELECT COUNT(*) FROM (SELECT DISTINCT CONCAT(c, IF(SLEEP(0) = 0, '', '')) COLLATE utf8mb4_unicode_ci AS k FROM r11_space) AS d"))
			})

			// R12-H1: SELECT DISTINCT with bare SELECT alias in HAVING inserts a
			// Node_FILTER between Node_PROJECT and Node_DISTINCT; early DISTINCT
			// lowering must traverse that filter so derived-table pruning cannot
			// drop volatile UCA keys or raw ENUM ordinals while preserving exact
			// post-projection HAVING filtering and single volatile evaluation.
			t.Run("R12_H1_distinct_having_alias_tuple_and_enum", func(t *testing.T) {
				queryStringList := func(q string) []string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out []string
					for rows.Next() {
						var v string
						require.NoError(t, rows.Scan(&v), q)
						out = append(out, v)
					}
					require.NoError(t, rows.Err(), q)
					return out
				}
				queryEnumRows := func(q string) [][3]string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out [][3]string
					for rows.Next() {
						var a, b, c string
						require.NoError(t, rows.Scan(&a, &b, &c), q)
						out = append(out, [3]string{a, b, c})
					}
					require.NoError(t, rows.Err(), q)
					return out
				}
				queryStringIntPairs := func(q string) [][2]string {
					t.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(t, qErr, q)
					defer rows.Close()
					var out [][2]string
					for rows.Next() {
						var a, b string
						require.NoError(t, rows.Scan(&a, &b), q)
						out = append(out, [2]string{a, b})
					}
					require.NoError(t, rows.Err(), q)
					return out
				}

				// Exact R11-H1a fixture: derived DISTINCT + HAVING bare alias omitting volatile UCA key.
				t.Run("H1a_having_alias_volatile_tuple", func(t *testing.T) {
					exec("CREATE TABLE r12_having_prune (id INT)")
					exec("INSERT INTO r12_having_prune VALUES (7), (7)")

					exec("CREATE SEQUENCE r12_having_seq_0900 START WITH 9")
					require.Equal(t, []int{7, 7}, queryIntList(
						"SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq_0900') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id) AS d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_seq_0900')"))

					exec("CREATE SEQUENCE r12_having_seq_uni START WITH 9")
					require.Equal(t, []int{7, 7}, queryIntList(
						"SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq_uni') COLLATE utf8mb4_unicode_ci AS k FROM r12_having_prune HAVING visible_id) AS d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_seq_uni')"))

					// CTE, COUNT(*), ORDER BY k, and HAVING referencing volatile alias k itself.
					exec("CREATE SEQUENCE r12_having_cte_seq START WITH 9")
					require.Equal(t, []int{7, 7}, queryIntList(
						"WITH d AS (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_cte_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id) SELECT visible_id FROM d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_cte_seq')"))

					exec("CREATE SEQUENCE r12_having_cnt_seq START WITH 9")
					require.Equal(t, 2, queryInt(
						"SELECT COUNT(*) FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_cnt_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id) AS d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_cnt_seq')"))

					exec("CREATE SEQUENCE r12_having_ord_seq START WITH 9")
					require.Equal(t, []string{"10", "9"}, queryStringList(
						"SELECT k FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_ord_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id ORDER BY k) AS d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_ord_seq')"))

					exec("CREATE SEQUENCE r12_having_k_seq START WITH 9")
					require.Equal(t, []int{7, 7}, queryIntList(
						"SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_k_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING k) AS d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_k_seq')"))

					// HAVING filtering out falsy rows: post-projection filter drops id=0 while
					// preserving exact surviving distinct tuple and single per-row NEXTVAL draw.
					exec("CREATE TABLE r12_having_filter (id INT)")
					exec("INSERT INTO r12_having_filter VALUES (0), (7), (7)")
					exec("CREATE SEQUENCE r12_having_filter_seq START WITH 9")
					require.Equal(t, []int{7, 7}, queryIntList(
						"SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_filter_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_filter HAVING visible_id) AS d"))
					require.Equal(t, 11, queryInt("SELECT CURRVAL('r12_having_filter_seq')"))

					exec("CREATE TABLE r12_having_zero (id INT)")
					exec("INSERT INTO r12_having_zero VALUES (0), (0)")
					exec("CREATE SEQUENCE r12_having_zero_seq START WITH 9")
					require.Empty(t, queryIntList(
						"SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_zero_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_zero HAVING visible_id) AS d"))
					require.Equal(t, 10, queryInt("SELECT CURRVAL('r12_having_zero_seq')"))
				})

				// Exact R11-H1b fixture: mixed ENUM (ordinal 0 vs empty member ordinal 2) +
				// volatile UCA + HAVING bare alias, plus filtered falsy row (0, 0).
				t.Run("H1b_having_alias_enum_provenance", func(t *testing.T) {
					exec("CREATE TABLE r12_having_enum (e ENUM('x',''), id INT)")
					exec("INSERT IGNORE INTO r12_having_enum VALUES (0, 1), (2, 1), (0, 0)")

					require.Equal(t, [][3]string{{"", "0", "1"}, {"", "0", "1"}}, queryEnumRows(
						"SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k, id AS keep_row FROM r12_having_enum HAVING keep_row"))
					require.Equal(t, [][3]string{{"", "0", "1"}, {"", "0", "1"}}, queryEnumRows(
						"SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_unicode_ci AS k, id AS keep_row FROM r12_having_enum HAVING keep_row"))
					require.Equal(t, []string{"", ""}, queryStringList(
						"SELECT e FROM (SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k, id AS keep_row FROM r12_having_enum HAVING keep_row) AS d"))
					require.Equal(t, [][2]string{{"", "1"}, {"", "1"}}, queryStringIntPairs(
						"SELECT DISTINCT e, id AS keep_row FROM r12_having_enum HAVING keep_row"))
				})
			})

			// CR 6511061640: consumer-side COLLATE on a SELECT alias must reuse the
			// materialized visible projection slot without evaluating volatile aliases twice.
			t.Run("R16_CR6511061640_consumer_collate_alias", func(t *testing.T) {
				queryStringList := func(subT *testing.T, q string) []string {
					subT.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					require.NoError(subT, qErr, q)
					defer rows.Close()
					var out []string
					for rows.Next() {
						var v string
						require.NoError(subT, rows.Scan(&v), q)
						out = append(out, v)
					}
					require.NoError(subT, rows.Err(), q)
					return out
				}
				queryExpectErr := func(subT *testing.T, q string) error {
					subT.Helper()
					rows, qErr := conn.QueryContext(ctx, q)
					if qErr == nil {
						defer rows.Close()
						for rows.Next() {
						}
						qErr = rows.Err()
					}
					require.Error(subT, qErr, q)
					return qErr
				}

				exec("CREATE TABLE r16_t (id INT)")
				exec("INSERT INTO r16_t VALUES (1), (2)")

				// Exact CR 6511061640 reproduction: visible values sort lexicographically
				// ('10' < '9') while consuming only 2 sequence draws (CURRVAL = 10).
				t.Run("exact_cr6511061640_order_by", func(t *testing.T) {
					exec("CREATE SEQUENCE r16_s_exact START WITH 9")
					gotRows := queryIntList(
						"SELECT NEXTVAL('r16_s_exact') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci")
					gotCurr := queryInt("SELECT CURRVAL('r16_s_exact')")
					require.Equal(t, []int{10, 9}, gotRows,
						"exact CR 6511061640: got rows=%v CURRVAL=%d, want [10 9] CURRVAL=10", gotRows, gotCurr)
					require.Equal(t, 10, gotCurr,
						"exact CR 6511061640: got CURRVAL=%d, want 10 (rows=%v)", gotCurr, gotRows)

					// DESC, LIMIT 1, unicode_ci, general_ci, utf8mb4_bin, chained COLLATE.
					for _, tc := range []struct {
						seq      string
						sql      string
						wantRows []int
					}{
						{
							seq:      "r16_s_desc",
							sql:      "SELECT NEXTVAL('r16_s_desc') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci DESC",
							wantRows: []int{9, 10},
						},
						{
							seq:      "r16_s_lim",
							sql:      "SELECT NEXTVAL('r16_s_lim') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
							wantRows: []int{10},
						},
						{
							seq:      "r16_s_uni",
							sql:      "SELECT NEXTVAL('r16_s_uni') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_unicode_ci",
							wantRows: []int{10, 9},
						},
						{
							seq:      "r16_s_gen",
							sql:      "SELECT NEXTVAL('r16_s_gen') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_general_ci",
							wantRows: []int{10, 9},
						},
						{
							seq:      "r16_s_bin",
							sql:      "SELECT NEXTVAL('r16_s_bin') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_bin",
							wantRows: []int{10, 9},
						},
						{
							seq:      "r16_s_chain",
							sql:      "SELECT NEXTVAL('r16_s_chain') AS k FROM r16_t ORDER BY ((k) COLLATE utf8mb4_unicode_ci) COLLATE utf8mb4_0900_ai_ci",
							wantRows: []int{10, 9},
						},
						{
							seq:      "r16_s_dist",
							sql:      "SELECT DISTINCT NEXTVAL('r16_s_dist') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci",
							wantRows: []int{10, 9},
						},
						{
							seq:      "r16_s_union",
							sql:      "(SELECT NEXTVAL('r16_s_union') AS k FROM r16_t WHERE id = 1) UNION ALL (SELECT NEXTVAL('r16_s_union') AS k FROM r16_t WHERE id = 2) ORDER BY k COLLATE utf8mb4_0900_ai_ci",
							wantRows: []int{10, 9},
						},
					} {
						exec("CREATE SEQUENCE " + tc.seq + " START WITH 9")
						rows := queryIntList(tc.sql)
						curr := queryInt("SELECT CURRVAL('" + tc.seq + "')")
						require.Equal(t, tc.wantRows, rows, "%s: got rows=%v CURRVAL=%d, want %v CURRVAL=10", tc.seq, rows, curr, tc.wantRows)
						require.Equal(t, 10, curr, "%s: got CURRVAL=%d, want 10 (rows=%v)", tc.seq, curr, rows)
					}

					// Already-collated producer overridden by consumer COLLATE.
					exec("CREATE SEQUENCE r16_s_override START WITH 9")
					gotStrRows := queryStringList(t,
						"SELECT NEXTVAL('r16_s_override') COLLATE utf8mb4_unicode_ci AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci")
					gotOverrideCurr := queryInt("SELECT CURRVAL('r16_s_override')")
					require.Equal(t, []string{"10", "9"}, gotStrRows,
						"override: got rows=%v CURRVAL=%d, want [10 9] CURRVAL=10", gotStrRows, gotOverrideCurr)
					require.Equal(t, 10, gotOverrideCurr)
				})

				// ENUM display-string sort, VARBINARY UTF-8 validation, bare HAVING alias COLLATE,
				// ambiguity, and independent NEXTVAL controls.
				t.Run("types_having_and_controls", func(t *testing.T) {
					exec("CREATE TABLE r16_enum (e ENUM('z', 'a'))")
					exec("INSERT INTO r16_enum VALUES ('z'), ('a')")
					require.Equal(t, []string{"a", "z"}, queryStringList(t,
						"SELECT e AS k FROM r16_enum ORDER BY k COLLATE utf8mb4_0900_ai_ci"))
					require.Equal(t, []string{"a", "z"}, queryStringList(t,
						"SELECT e AS k FROM r16_enum ORDER BY k COLLATE utf8mb4_bin"))
					require.Equal(t, []string{"a", "z"}, queryStringList(t,
						"SELECT k FROM (SELECT e AS k FROM r16_enum ORDER BY k COLLATE utf8mb4_0900_ai_ci LIMIT 10) sub"))

					exec("CREATE TABLE r16_bin_bad (b VARBINARY(16))")
					exec("INSERT INTO r16_bin_bad VALUES (0xff)")
					queryExpectErr(t, "SELECT b AS k FROM r16_bin_bad ORDER BY k COLLATE utf8mb4_0900_ai_ci")

					exec("CREATE TABLE r16_bin_ok (b VARBINARY(16))")
					exec("INSERT INTO r16_bin_ok VALUES ('b'), ('a')")
					require.Equal(t, []string{"a", "b"}, queryStringList(t,
						"SELECT b AS k FROM r16_bin_ok ORDER BY k COLLATE utf8mb4_0900_ai_ci"))

					// Consumer COLLATE overrides producer collation (NO PAD vs PAD SPACE + U+0000).
					exec("CREATE TABLE r16_pad (id INT, c VARCHAR(16) COLLATE utf8mb4_unicode_ci)")
					exec("INSERT INTO r16_pad VALUES (1, 'a '), (2, 'a'), (3, 'b')")
					require.Equal(t, []string{"a", "a ", "b"}, queryStringList(t,
						"SELECT c AS k FROM r16_pad ORDER BY k COLLATE utf8mb4_0900_ai_ci"))

					// Bare HAVING k COLLATE ... reuses materialized projection slot.
					exec("CREATE SEQUENCE r16_s_hav START WITH 9")
					gotHav := queryStringList(t,
						"SELECT CASE WHEN NEXTVAL('r16_s_hav') > 9 THEN '1' ELSE '0' END AS k FROM r16_t HAVING k COLLATE utf8mb4_0900_ai_ci")
					gotHavCurr := queryInt("SELECT CURRVAL('r16_s_hav')")
					require.Equal(t, []string{"1"}, gotHav,
						"bare HAVING alias COLLATE: got rows=%v CURRVAL=%d, want [1] CURRVAL=10", gotHav, gotHavCurr)
					require.Equal(t, 10, gotHavCurr,
						"bare HAVING alias COLLATE: got CURRVAL=%d, want 10 (rows=%v)", gotHavCurr, gotHav)

					// Independently written volatile calls MUST NOT be merged.
					exec("CREATE SEQUENCE r16_s_ind START WITH 9")
					gotInd := queryIntList(
						"SELECT NEXTVAL('r16_s_ind') AS k FROM r16_t ORDER BY NEXTVAL('r16_s_ind') COLLATE utf8mb4_0900_ai_ci")
					gotIndCurr := queryInt("SELECT CURRVAL('r16_s_ind')")
					require.Equal(t, 12, gotIndCurr,
						"independent NEXTVAL control: got CURRVAL=%d, want 12 (rows=%v)", gotIndCurr, gotInd)

					exec("CREATE SEQUENCE r16_s_mix START WITH 9")
					gotMix := queryIntList(
						"SELECT NEXTVAL('r16_s_mix') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci, NEXTVAL('r16_s_mix') COLLATE utf8mb4_0900_ai_ci")
					gotMixCurr := queryInt("SELECT CURRVAL('r16_s_mix')")
					require.Equal(t, []int{10, 9}, gotMix)
					require.Equal(t, 12, gotMixCurr,
						"mixed alias + independent NEXTVAL: got CURRVAL=%d, want 12 (rows=%v)", gotMixCurr, gotMix)

					// Ambiguous alias/column errors preserved.
					ambErr1 := queryExpectErr(t, "SELECT 1 AS k, 2 AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci")
					require.Contains(t, ambErr1.Error(), "ambiguous")
					ambErr2 := queryExpectErr(t, "SELECT id, NEXTVAL('r16_s_mix') AS id FROM r16_t ORDER BY id COLLATE utf8mb4_0900_ai_ci")
					require.Contains(t, ambErr2.Error(), "ambiguous")
				})

				// R17 regressions: native consumer collation override on string producers
				// (R16-H1) and DISTINCT source-column shadowing precedence (R16-H2).
				t.Run("R17_native_order_override_and_distinct_shadowing", func(t *testing.T) {
					queryStringIntRows := func(subT *testing.T, q string) []string {
						subT.Helper()
						rows, qErr := conn.QueryContext(ctx, q)
						require.NoError(subT, qErr, q)
						defer rows.Close()
						var out []string
						for rows.Next() {
							var k string
							var n int
							require.NoError(subT, rows.Scan(&k, &n), q)
							out = append(out, k)
						}
						require.NoError(subT, rows.Err(), q)
						return out
					}
					queryStringPairRows := func(subT *testing.T, q string) [][2]string {
						subT.Helper()
						rows, qErr := conn.QueryContext(ctx, q)
						require.NoError(subT, qErr, q)
						defer rows.Close()
						var out [][2]string
						for rows.Next() {
							var a, b sql.NullString
							require.NoError(subT, rows.Scan(&a, &b), q)
							va, vb := "<NULL>", "<NULL>"
							if a.Valid {
								va = a.String
							}
							if b.Valid {
								vb = b.String
							}
							out = append(out, [2]string{va, vb})
						}
						require.NoError(subT, rows.Err(), q)
						return out
					}

					// R16-H1: native consumer COLLATE on already-collated string producer
					// must enforce the consumer comparison domain across ORDER/LIMIT/DESC/
					// DISTINCT/UNION/ENUM while keeping producer values & single NEXTVAL.
					t.Run("R16_H1_native_consumer_collation", func(t *testing.T) {
						exec("CREATE TABLE r16_native (c VARCHAR(16))")
						exec("INSERT INTO r16_native VALUES ('Z'), ('a')")

						// Exact R16-H1 discriminator: bin producer -> general_ci consumer.
						exec("CREATE SEQUENCE r17_s_bin2gen START WITH 9")
						got := queryStringIntRows(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k, NEXTVAL('r17_s_bin2gen') AS n FROM r16_native ORDER BY k COLLATE utf8mb4_general_ci")
						curr := queryInt("SELECT CURRVAL('r17_s_bin2gen')")
						require.Equal(t, []string{"a", "Z"}, got,
							"R16-H1 bin->general_ci: got rows=%v CURRVAL=%d, want [a Z] CURRVAL=10", got, curr)
						require.Equal(t, 10, curr,
							"R16-H1 bin->general_ci: got CURRVAL=%d, want 10 (rows=%v)", curr, got)

						// LIMIT 1 (TOP operator) and DESC under bin -> general_ci.
						exec("CREATE SEQUENCE r17_s_bin2gen_lim START WITH 9")
						gotLim := queryStringIntRows(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k, NEXTVAL('r17_s_bin2gen_lim') AS n FROM r16_native ORDER BY k COLLATE utf8mb4_general_ci LIMIT 1")
						currLim := queryInt("SELECT CURRVAL('r17_s_bin2gen_lim')")
						require.Equal(t, []string{"a"}, gotLim,
							"R16-H1 bin->general_ci LIMIT 1: got rows=%v CURRVAL=%d, want [a] CURRVAL=10", gotLim, currLim)
						require.Equal(t, 10, currLim)

						gotDesc := queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r16_native ORDER BY k COLLATE utf8mb4_general_ci DESC")
						require.Equal(t, []string{"Z", "a"}, gotDesc,
							"R16-H1 bin->general_ci DESC: got %v, want [Z a]", gotDesc)

						// Reverse discriminator: general_ci producer -> utf8mb4_bin consumer + LIMIT 1.
						exec("CREATE SEQUENCE r17_s_gen2bin START WITH 9")
						gotRev := queryStringIntRows(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_general_ci AS k, NEXTVAL('r17_s_gen2bin') AS n FROM r16_native ORDER BY k COLLATE utf8mb4_bin")
						currRev := queryInt("SELECT CURRVAL('r17_s_gen2bin')")
						require.Equal(t, []string{"Z", "a"}, gotRev,
							"R16-H1 general_ci->bin: got rows=%v CURRVAL=%d, want [Z a] CURRVAL=10", gotRev, currRev)
						require.Equal(t, 10, currRev)

						gotRevLim := queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_general_ci AS k FROM r16_native ORDER BY k COLLATE utf8mb4_bin LIMIT 1")
						require.Equal(t, []string{"Z"}, gotRevLim,
							"R16-H1 general_ci->bin LIMIT 1: got %v, want [Z]", gotRevLim)

						// PAD SPACE (utf8mb4_bin: 'a\t' < 'a') vs NO PAD (binary: 'a' < 'a\t').
						exec("CREATE TABLE r17_pad_bin (c VARCHAR(16))")
						exec("INSERT INTO r17_pad_bin VALUES ('a'), (CONCAT('a', CHAR(9)))")
						gotPadBin := queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE binary AS k FROM r17_pad_bin ORDER BY k COLLATE utf8mb4_bin")
						require.Equal(t, []string{"a\t", "a"}, gotPadBin,
							"R16-H1 binary->utf8mb4_bin PAD SPACE: got %q, want [\"a\\t\" \"a\"]", gotPadBin)
						gotNoPadBin := queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r17_pad_bin ORDER BY k COLLATE binary")
						require.Equal(t, []string{"a", "a\t"}, gotNoPadBin,
							"R16-H1 utf8mb4_bin->binary NO PAD: got %q, want [\"a\" \"a\\t\"]", gotNoPadBin)

						// UCA producers overridden by native consumers and chained outer COLLATE.
						require.Equal(t, []string{"a", "Z"}, queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_0900_ai_ci AS k FROM r16_native ORDER BY k COLLATE utf8mb4_general_ci"))
						require.Equal(t, []string{"Z", "a"}, queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_unicode_ci AS k FROM r16_native ORDER BY k COLLATE utf8mb4_bin"))
						require.Equal(t, []string{"a", "Z"}, queryStringList(t,
							"SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r16_native ORDER BY ((k) COLLATE utf8mb4_bin) COLLATE utf8mb4_general_ci"))

						// Volatile string producer must still evaluate NEXTVAL once per row.
						exec("CREATE SEQUENCE r17_s_vol_str START WITH 9")
						gotVol := queryStringList(t,
							"SELECT CONCAT(CASE WHEN NEXTVAL('r17_s_vol_str') > 9 THEN 'a' ELSE 'Z' END, '') COLLATE utf8mb4_bin AS k FROM r16_t ORDER BY k COLLATE utf8mb4_general_ci")
						currVol := queryInt("SELECT CURRVAL('r17_s_vol_str')")
						require.Equal(t, []string{"a", "Z"}, gotVol,
							"R16-H1 volatile string producer: got rows=%v CURRVAL=%d, want [a Z] CURRVAL=10", gotVol, currVol)
						require.Equal(t, 10, currVol,
							"R16-H1 volatile string producer: got CURRVAL=%d, want 10 (rows=%v)", currVol, gotVol)

						// DISTINCT, UNION ALL + LIMIT 1, base collated column, and ENUM display overrides.
						require.Equal(t, []string{"a", "Z"}, queryStringList(t,
							"SELECT DISTINCT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r16_native ORDER BY k COLLATE utf8mb4_general_ci"))
						require.Equal(t, []string{"a"}, queryStringList(t,
							"(SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r16_native) UNION ALL (SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r16_native) ORDER BY k COLLATE utf8mb4_general_ci LIMIT 1"))

						exec("CREATE TABLE r17_col_bin (c VARCHAR(16) COLLATE utf8mb4_bin)")
						exec("INSERT INTO r17_col_bin VALUES ('Z'), ('a')")
						require.Equal(t, []string{"a", "Z"}, queryStringList(t,
							"SELECT c AS k FROM r17_col_bin ORDER BY k COLLATE utf8mb4_general_ci"))
						require.Equal(t, []string{"a", "Z"}, queryStringList(t,
							"SELECT c FROM r17_col_bin ORDER BY c COLLATE utf8mb4_general_ci"))

						exec("CREATE TABLE r17_enum_case (e ENUM('Z', 'a'))")
						exec("INSERT INTO r17_enum_case VALUES ('Z'), ('a')")
						require.Equal(t, []string{"a", "Z"}, queryStringList(t,
							"SELECT e AS k FROM r17_enum_case ORDER BY k COLLATE utf8mb4_general_ci"))
						require.Equal(t, []string{"Z", "a"}, queryStringList(t,
							"SELECT e AS k FROM r17_enum_case ORDER BY k COLLATE utf8mb4_bin"))
					})

					// R16-H2: SELECT DISTINCT with a source column shadowing a SELECT alias
					// must bind wrapped COLLATE names source-first via distinctOrderBinder.
					t.Run("R16_H2_distinct_source_shadowing", func(t *testing.T) {
						exec("CREATE TABLE r16_shadow (k VARCHAR(16), v VARCHAR(16))")
						exec("INSERT INTO r16_shadow VALUES ('a', 'z'), ('z', 'a')")

						// Exact R16-H2 discriminator + LIMIT 1 + parenthesized form.
						gotShadow := queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci")
						require.Equal(t, [][2]string{{"z", "a"}, {"a", "z"}}, gotShadow,
							"R16-H2 DISTINCT shadow: got rows=%v, want [(z a) (a z)]", gotShadow)

						gotShadowLim := queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci LIMIT 1")
						require.Equal(t, [][2]string{{"z", "a"}}, gotShadowLim,
							"R16-H2 DISTINCT shadow LIMIT 1: got rows=%v, want [(z a)]", gotShadowLim)

						gotShadowParen := queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY (k COLLATE utf8mb4_0900_ai_ci)")
						require.Equal(t, [][2]string{{"z", "a"}, {"a", "z"}}, gotShadowParen,
							"R16-H2 DISTINCT shadow paren: got rows=%v, want [(z a) (a z)]", gotShadowParen)

						// Qualified control and bare uncollated root-alias control.
						require.Equal(t, [][2]string{{"z", "a"}, {"a", "z"}}, queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY r16_shadow.k COLLATE utf8mb4_0900_ai_ci"))
						require.Equal(t, [][2]string{{"a", "z"}, {"z", "a"}}, queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY k"))

						// Unaliased source column + alias of same name resolves source unambiguously.
						require.Equal(t, [][2]string{{"a", "z"}, {"z", "a"}}, queryStringPairRows(t,
							"SELECT DISTINCT k, v AS k FROM r16_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci"))

						// R21 first-parent regression: utf8mb4_0900_as_cs must also bind source-first under DISTINCT.
						require.Equal(t, [][2]string{{"z", "a"}}, queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY k COLLATE utf8mb4_0900_as_cs LIMIT 1"))
						require.Equal(t, [][2]string{{"z", "a"}, {"a", "z"}}, queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY (k COLLATE utf8mb4_0900_as_cs)"))
						require.Equal(t, [][2]string{{"z", "a"}, {"a", "z"}}, queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY r16_shadow.k COLLATE utf8mb4_0900_as_cs"))
						require.Equal(t, [][2]string{{"a", "z"}}, queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow ORDER BY k LIMIT 1"))
						require.Equal(t, [][2]string{{"a", "z"}, {"z", "a"}}, queryStringPairRows(t,
							"SELECT DISTINCT k, v AS k FROM r16_shadow ORDER BY k COLLATE utf8mb4_0900_as_cs"))

						// Combined R16-H1 + R16-H2: DISTINCT source shadowing with native general_ci vs bin.
						exec("CREATE TABLE r17_shadow_case (k VARCHAR(16) COLLATE utf8mb4_bin, v VARCHAR(16) COLLATE utf8mb4_bin)")
						exec("INSERT INTO r17_shadow_case VALUES ('Z', 'a'), ('a', 'Z')")
						gotShadowGen := queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r17_shadow_case.k AS source_k FROM r17_shadow_case ORDER BY k COLLATE utf8mb4_general_ci")
						require.Equal(t, [][2]string{{"Z", "a"}, {"a", "Z"}}, gotShadowGen,
							"R16-H1+H2 DISTINCT shadow general_ci: got %v, want [(Z a) (a Z)]", gotShadowGen)
						gotShadowBin := queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r17_shadow_case.k AS source_k FROM r17_shadow_case ORDER BY k COLLATE utf8mb4_bin")
						require.Equal(t, [][2]string{{"a", "Z"}, {"Z", "a"}}, gotShadowBin,
							"R16-H1+H2 DISTINCT shadow bin: got %v, want [(a Z) (Z a)]", gotShadowBin)

						// Grouping-set DISTINCT (WITH ROLLUP) preserves source-first shadowing.
						gotRollup := queryStringPairRows(t,
							"SELECT DISTINCT v AS k, r16_shadow.k AS source_k FROM r16_shadow GROUP BY v, r16_shadow.k WITH ROLLUP ORDER BY k COLLATE utf8mb4_0900_ai_ci")
						require.Len(t, gotRollup, 5)
						// Non-NULL source_k rows must order 'a' before 'z' (i.e. ('z','a') before ('a','z')).
						nonNull := make([][2]string, 0, 2)
						for _, row := range gotRollup {
							if row[1] != "<NULL>" {
								nonNull = append(nonNull, row)
							}
						}
						require.Equal(t, [][2]string{{"z", "a"}, {"a", "z"}}, nonNull,
							"R16-H2 DISTINCT ROLLUP shadow: got non-null rows=%v, want [(z a) (a z)] (all=%v)", nonNull, gotRollup)

						// Unprojected shadowed source column MUST be rejected.
						exec("CREATE SEQUENCE r17_s_shadow START WITH 9")
						unprojErr := queryExpectErr(t,
							"SELECT DISTINCT NEXTVAL('r17_s_shadow') AS k FROM r16_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci")
						require.Contains(t, unprojErr.Error(), "select list")

						// Non-shadowed DISTINCT volatile alias keeps single NEXTVAL evaluation.
						exec("CREATE SEQUENCE r17_s_dist_ok START WITH 9")
						gotDistOk := queryIntList(
							"SELECT DISTINCT NEXTVAL('r17_s_dist_ok') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci")
						currDistOk := queryInt("SELECT CURRVAL('r17_s_dist_ok')")
						require.Equal(t, []int{10, 9}, gotDistOk,
							"R16-H2 non-shadowed DISTINCT control: got rows=%v CURRVAL=%d, want [10 9] CURRVAL=10", gotDistOk, currDistOk)
						require.Equal(t, 10, currDistOk)
					})
				})

				// R18 regression (R17-M1): explicit collated sort keys over direct
				// character columns preserve safe deferred pagination of an unrelated
				// correlated-set scalar subquery while respecting consumer collation.
				t.Run("R18_deferred_correlated_set_pagination", func(t *testing.T) {
					type pageRow struct {
						pk int
						k  string
						s  int64
					}
					queryPageRows := func(subT *testing.T, q string) []pageRow {
						subT.Helper()
						rows, qErr := conn.QueryContext(ctx, q)
						require.NoError(subT, qErr, q)
						defer rows.Close()
						var out []pageRow
						for rows.Next() {
							var r pageRow
							require.NoError(subT, rows.Scan(&r.pk, &r.k, &r.s), q)
							out = append(out, r)
						}
						require.NoError(subT, rows.Err(), q)
						return out
					}

					exec("CREATE TABLE r17_page_outer (id INT PRIMARY KEY, c VARCHAR(16) COLLATE utf8mb4_bin)")
					exec("CREATE TABLE r17_page_inner (id INT PRIMARY KEY, v BIGINT)")
					exec("INSERT INTO r17_page_outer VALUES (1, 'a'), (2, 'Z')")
					exec("INSERT INTO r17_page_inner VALUES (1, 7), (2, 9223372036854775807)")

					const fallibleScalar = "(SELECT i.v+i.v FROM r17_page_inner i WHERE i.id=o.id UNION SELECT i.v+i.v FROM r17_page_inner i WHERE i.id=o.id)"

					// Exact R17-M1 discriminator plus general_ci, binary, 0900_ai_ci,
					// unicode_ci, and bare control: page 1 must return (1,'a',14) without
					// demanding row 2's overflowing BIGINT addition.
					for _, tc := range []struct {
						name string
						sql  string
					}{
						{
							name: "exact_r17_m1_bin",
							sql:  "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_bin LIMIT 1",
						},
						{
							name: "general_ci",
							sql:  "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
						},
						{
							name: "binary",
							sql:  "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r17_page_outer o ORDER BY pk, k COLLATE binary LIMIT 1",
						},
						{
							name: "uca0900",
							sql:  "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
						},
						{
							name: "unicode_ci",
							sql:  "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_unicode_ci LIMIT 1",
						},
						{
							name: "bare_control",
							sql:  "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r17_page_outer o ORDER BY pk, k LIMIT 1",
						},
					} {
						got := queryPageRows(t, tc.sql)
						require.Equal(t, []pageRow{{pk: 1, k: "a", s: 14}}, got,
							"R17-M1 %s: got %+v, want [{pk:1 k:a s:14}]", tc.name, got)
					}

					// Next page (OFFSET 1) and unpaginated query genuinely demand row 2 and overflow.
					offErr := queryExpectErr(t,
						"SELECT o.id AS pk, o.c AS k, "+fallibleScalar+" AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_bin LIMIT 1 OFFSET 1")
					require.Contains(t, offErr.Error(), "data out of range", "OFFSET 1 should execute and overflow, got %v", offErr)
					noLimErr := queryExpectErr(t,
						"SELECT o.id AS pk, o.c AS k, "+fallibleScalar+" AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_bin")
					require.Contains(t, noLimErr.Error(), "data out of range", "unpaginated query should execute and overflow, got %v", noLimErr)

					// Actual requested consumer collation is enforced during deferred pagination.
					exec("CREATE TABLE r18_tie_outer (id INT PRIMARY KEY, grp INT, c VARCHAR(16) COLLATE utf8mb4_bin)")
					exec("CREATE TABLE r18_tie_inner (id INT PRIMARY KEY, v BIGINT)")
					exec("INSERT INTO r18_tie_outer VALUES (1, 1, 'Z'), (2, 1, 'a')")
					exec("INSERT INTO r18_tie_inner VALUES (1, 100), (2, 200)")
					const totalScalar = "(SELECT i.v FROM r18_tie_inner i WHERE i.id=o.id UNION SELECT i.v FROM r18_tie_inner i WHERE i.id=o.id)"

					gotGen := queryPageRows(t,
						"SELECT o.id AS pk, o.c AS k, "+totalScalar+" AS s FROM r18_tie_outer o ORDER BY grp, k COLLATE utf8mb4_general_ci LIMIT 1")
					require.Equal(t, []pageRow{{pk: 2, k: "a", s: 200}}, gotGen,
						"R17-M1 tie general_ci: got %+v, want [{pk:2 k:a s:200}]", gotGen)
					gotBin := queryPageRows(t,
						"SELECT o.id AS pk, o.c AS k, "+totalScalar+" AS s FROM r18_tie_outer o ORDER BY grp, k COLLATE utf8mb4_bin LIMIT 1")
					require.Equal(t, []pageRow{{pk: 1, k: "Z", s: 100}}, gotBin,
						"R17-M1 tie bin: got %+v, want [{pk:1 k:Z s:100}]", gotBin)

					// Negative control: computed alias still keeps fail-closed guard.
					negErr := queryExpectErr(t,
						"SELECT o.id AS pk, CONCAT(o.c, '') AS k, "+fallibleScalar+" AS s FROM r17_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1")
					require.Contains(t, negErr.Error(), "correlated set")

					// R19 regressions (R18-M1 & R18-M2): CHAR(16) preserves deferred
					// pagination under both unary UCA order keys with native TEXT,
					// while derived 0xff avoids premature pre-join UTF-8 cast lift.
					t.Run("R19_char_uca_and_derived_binary_pagination", func(t *testing.T) {
						exec("CREATE TABLE r19_char_outer (id INT PRIMARY KEY, grp INT, c CHAR(16) COLLATE utf8mb4_bin, txt TEXT COLLATE utf8mb4_bin)")
						exec("CREATE TABLE r19_char_inner (id INT PRIMARY KEY, v BIGINT)")
						exec("INSERT INTO r19_char_outer VALUES (1, 1, 'a', 'a'), (2, 1, 'Z', 'Z')")
						exec("INSERT INTO r19_char_inner VALUES (1, 7), (2, 9223372036854775807)")

						const r19Fallible = "(SELECT i.v+i.v FROM r19_char_inner i WHERE i.id=o.id UNION SELECT i.v+i.v FROM r19_char_inner i WHERE i.id=o.id)"
						const r19Total = "(SELECT i.v FROM r19_char_inner i WHERE i.id=o.id UNION SELECT i.v FROM r19_char_inner i WHERE i.id=o.id)"

						querySinglePKAndS := func(subT *testing.T, q string) (int, int64) {
							subT.Helper()
							rows, qErr := conn.QueryContext(ctx, q)
							require.NoError(subT, qErr, q)
							defer rows.Close()
							var pk int
							var s int64
							require.True(subT, rows.Next(), q)
							require.NoError(subT, rows.Scan(&pk, &s), q)
							require.False(subT, rows.Next(), q)
							require.NoError(subT, rows.Err(), q)
							return pk, s
						}

						t.Run("R18_M1_char_uca_pagination", func(t *testing.T) {
							// Exact R18-M1 CHAR(16) cases (both UCA keys) + native TEXT controls.
							for _, tc := range []struct {
								name string
								sql  string
							}{
								{
									name: "exact_r18_m1_char_uca0900",
									sql:  "SELECT o.id AS pk, o.c AS k, " + r19Fallible + " AS s FROM r19_char_outer o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
								},
								{
									name: "char_unicode_ci",
									sql:  "SELECT o.id AS pk, o.c AS k, " + r19Fallible + " AS s FROM r19_char_outer o ORDER BY pk, k COLLATE utf8mb4_unicode_ci LIMIT 1",
								},
								{
									name: "text_native_general_ci",
									sql:  "SELECT o.id AS pk, o.txt AS k, " + r19Fallible + " AS s FROM r19_char_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
								},
								{
									name: "text_native_bin",
									sql:  "SELECT o.id AS pk, o.txt AS k, " + r19Fallible + " AS s FROM r19_char_outer o ORDER BY pk, k COLLATE utf8mb4_bin LIMIT 1",
								},
							} {
								got := queryPageRows(t, tc.sql)
								require.Equal(t, []pageRow{{pk: 1, k: "a", s: 14}}, got,
									"R18-M1 %s: got %+v, want [{pk:1 k:a s:14}]", tc.name, got)
							}

							// Unselected CHAR(16) UCA order keys also preserve page 1.
							for _, colName := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
								q := "SELECT o.id AS pk, " + r19Fallible + " AS s FROM r19_char_outer o ORDER BY pk, o.c COLLATE " + colName + " LIMIT 1"
								pk, s := querySinglePKAndS(t, q)
								require.Equal(t, 1, pk)
								require.Equal(t, int64(14), s)
							}

							// CHAR(16) next page (OFFSET 1) under both UCA keys genuinely overflows.
							for _, colName := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
								offCharErr := queryExpectErr(t,
									"SELECT o.id AS pk, o.c AS k, "+r19Fallible+" AS s FROM r19_char_outer o ORDER BY pk, k COLLATE "+colName+" LIMIT 1 OFFSET 1")
								require.Contains(t, offCharErr.Error(), "data out of range",
									"R18-M1 CHAR OFFSET 1 (%s) should execute and overflow, got %v", colName, offCharErr)
							}

							// Native TEXT keys now permit deferred paging on proven character columns.
							for _, colName := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
								q := "SELECT o.id AS pk, o.txt AS k, " + r19Fallible + " AS s FROM r19_char_outer o ORDER BY pk, k COLLATE " + colName + " LIMIT 1"
								require.Equal(t, []pageRow{{pk: 1, k: "a", s: 14}}, queryPageRows(t, q), q)
								txtErr := queryExpectErr(t, q+" OFFSET 1")
								require.Contains(t, txtErr.Error(), "data out of range", q)
							}

							// CHAR(16) UCA tie-breaking enforces consumer collation cleanly.
							exec("CREATE TABLE r19_char_tie (id INT PRIMARY KEY, grp INT, c CHAR(16) COLLATE utf8mb4_bin)")
							exec("CREATE TABLE r19_char_tie_i (id INT PRIMARY KEY, v BIGINT)")
							exec("INSERT INTO r19_char_tie VALUES (1, 1, 'Z'), (2, 1, 'a')")
							exec("INSERT INTO r19_char_tie_i VALUES (1, 100), (2, 200)")
							const tieScalar = "(SELECT i.v FROM r19_char_tie_i i WHERE i.id=o.id UNION SELECT i.v FROM r19_char_tie_i i WHERE i.id=o.id)"

							gotCharUCA := queryPageRows(t,
								"SELECT o.id AS pk, o.c AS k, "+tieScalar+" AS s FROM r19_char_tie o ORDER BY grp, k COLLATE utf8mb4_0900_ai_ci LIMIT 1")
							require.Equal(t, []pageRow{{pk: 2, k: "a", s: 200}}, gotCharUCA)
							gotCharUni := queryPageRows(t,
								"SELECT o.id AS pk, o.c AS k, "+tieScalar+" AS s FROM r19_char_tie o ORDER BY grp, k COLLATE utf8mb4_unicode_ci LIMIT 1")
							require.Equal(t, []pageRow{{pk: 2, k: "a", s: 200}}, gotCharUni)
							gotCharBin := queryPageRows(t,
								"SELECT o.id AS pk, o.c AS k, "+tieScalar+" AS s FROM r19_char_tie o ORDER BY grp, k COLLATE utf8mb4_bin LIMIT 1")
							require.Equal(t, []pageRow{{pk: 1, k: "Z", s: 100}}, gotCharBin)
						})

						t.Run("R18_M2_derived_binary_pagination", func(t *testing.T) {
							// Forwarded real CHAR(16) and non-validating COLLATE binary succeed.
							gotFwd := queryPageRows(t,
								"SELECT o.id AS pk, o.c AS k, "+r19Total+" AS s FROM (SELECT id, c FROM r19_char_outer) AS o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1")
							require.Equal(t, []pageRow{{pk: 1, k: "a", s: 7}}, gotFwd)

							gotHexBin := queryPageRows(t,
								"SELECT o.id AS pk, o.c AS k, "+r19Total+" AS s FROM (SELECT id, 0xff AS c FROM r19_char_outer) AS o ORDER BY k COLLATE binary, pk LIMIT 1")
							require.Equal(t, []pageRow{{pk: 1, k: "\xff", s: 7}}, gotHexBin)

							// Exact R18-M2 wire discriminator: declining the pre-join lift keeps
							// the derived 0xff cast out of pre-page TOP (on C5 the lifted TOP
							// directly reads the IsBin=true projection vector and fails with 3854).
							for _, colName := range []string{"utf8mb4_general_ci", "utf8mb4_bin"} {
								gotHex := queryPageRows(t,
									"SELECT o.id AS pk, o.c AS k, "+r19Total+" AS s FROM (SELECT id, 0xff AS c FROM r19_char_outer) AS o ORDER BY k COLLATE "+colName+", pk LIMIT 1")
								require.Equal(t, []pageRow{{pk: 1, k: "\xff", s: 7}}, gotHex,
									"R18-M2 derived 0xff (%s) must not lift validating cast below scalar join", colName)
							}

							// Direct executor UTF-8 validation on 0xff remains intact (Error 3854).
							directHexErr := queryExpectErr(t, "SELECT 0xff COLLATE utf8mb4_general_ci")
							require.Contains(t, directHexErr.Error(), "Cannot convert string")
						})

						// R21-H1 & R21-M1: explicit utf8mb4_0900_as_cs end-to-end semantics
						// across equality, LIKE/NOT LIKE/ESCAPE, computed/prepared operands,
						// U+0000/NULL, DISTINCT, GROUP BY, ORDER BY, derived tables, and
						// utf8/utf8mb3 LIKE alias equivalence.
						t.Run("R21_explicit_0900_as_cs_and_utf8_like_aliases", func(t *testing.T) {
							exec("CREATE TABLE r21_mix (" +
								"id INT PRIMARY KEY, " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"p VARCHAR(12) COLLATE utf8mb4_unicode_ci)")
							exec("INSERT INTO r21_mix VALUES " +
								"(1, 'A', 'a'), " +
								"(2, 'a', 'a'), " +
								"(3, NULL, 'a'), " +
								"(4, 'A', NULL), " +
								"(5, CONCAT('a', CONVERT(0x00 USING utf8mb4)), 'a')")

							// Exact R21-H1 2-row slice (id IN (1, 2)): equality, LIKE, LIKE ESCAPE, DISTINCT, GROUP BY, ORDER BY.
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM r21_mix WHERE id IN (1, 2) AND (v COLLATE utf8mb4_0900_as_cs) = 'a' ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) LIKE p ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM r21_mix WHERE v LIKE (p COLLATE utf8mb4_0900_as_cs) ESCAPE '!' ORDER BY id"))
							require.Equal(t, []int{1, 5}, queryIntList(
								"SELECT id FROM r21_mix WHERE v NOT LIKE (p COLLATE utf8mb4_0900_as_cs) ESCAPE '!' ORDER BY id"))

							// Whole-string UCA 9.0.0 AS_CS ignores embedded U+0000 while staying case-sensitive,
							// whereas LIKE preserves one-rune matching (so id=5 matches 'a_' but not 'a').
							require.Equal(t, []int{2, 5}, queryIntList(
								"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) = 'a' ORDER BY id"))
							require.Equal(t, []int{5}, queryIntList(
								"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) LIKE 'a_' ORDER BY id"))

							// Computed operands and PREPARE/EXECUTE with explicit utf8mb4_0900_as_cs.
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM r21_mix WHERE (CONCAT(v, '') COLLATE utf8mb4_0900_as_cs) LIKE p ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM r21_mix WHERE v LIKE (CONCAT(p, '') COLLATE utf8mb4_0900_as_cs) ORDER BY id"))
							exec("PREPARE r21_like_stmt FROM 'SELECT id FROM r21_mix WHERE v LIKE (? COLLATE utf8mb4_0900_as_cs) ORDER BY id'")
							exec("SET @r21_pat = 'a'")
							require.Equal(t, []int{2}, queryIntList("EXECUTE r21_like_stmt USING @r21_pat"))
							exec("SET @r21_pat = 'A'")
							require.Equal(t, []int{1, 4}, queryIntList("EXECUTE r21_like_stmt USING @r21_pat"))
							exec("SET @r21_pat = 'a_'")
							require.Equal(t, []int{5}, queryIntList("EXECUTE r21_like_stmt USING @r21_pat"))
							exec("SET @r21_pat = NULL")
							require.Empty(t, queryIntList("EXECUTE r21_like_stmt USING @r21_pat"))
							exec("DEALLOCATE PREPARE r21_like_stmt")

							// DISTINCT, GROUP BY, alias GROUP BY, ORDER BY ('a' < 'A' in UCA 9.0.0 AS_CS), and derived table.
							gotDistinct := queryStringList(t,
								"SELECT DISTINCT v COLLATE utf8mb4_0900_as_cs AS c FROM r21_mix WHERE id IN (1, 2) ORDER BY c COLLATE utf8mb4_0900_as_cs")
							require.Equal(t, []string{"a", "A"}, gotDistinct)
							require.Equal(t, []int{1, 1}, queryIntList(
								"SELECT COUNT(*) FROM r21_mix WHERE id IN (1, 2) GROUP BY v COLLATE utf8mb4_0900_as_cs ORDER BY COUNT(*)"))
							require.Equal(t, []int{1, 1}, queryIntList(
								"SELECT COUNT(*) FROM (SELECT v AS a FROM r21_mix WHERE id IN (1, 2)) t GROUP BY a COLLATE utf8mb4_0900_as_cs ORDER BY COUNT(*)"))
							require.Equal(t, []int{2, 1}, queryIntList(
								"SELECT id FROM r21_mix WHERE id IN (1, 2) ORDER BY v COLLATE utf8mb4_0900_as_cs"))
							require.Equal(t, []int{1, 2}, queryIntList(
								"SELECT COUNT(*) FROM r21_mix WHERE id IN (1, 2, 5) GROUP BY v COLLATE utf8mb4_0900_as_cs ORDER BY COUNT(*)"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM (SELECT id, v COLLATE utf8mb4_0900_as_cs AS s FROM r21_mix WHERE id IN (1, 2)) d WHERE s = 'a'"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM (SELECT id, v COLLATE utf8mb4_0900_as_cs AS s FROM r21_mix WHERE id IN (1, 2)) d WHERE s LIKE 'a'"))

							// Non-DISTINCT volatile alias ORDER BY k COLLATE utf8mb4_0900_as_cs stays single-eval.
							exec("CREATE SEQUENCE r21_seq START WITH 9")
							gotSeq := queryStringList(t,
								"SELECT NEXTVAL('r21_seq') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_as_cs")
							require.Equal(t, []string{"10", "9"}, gotSeq)
							require.Equal(t, 10, queryInt("SELECT CURRVAL('r21_seq')"))

							// Negative controls: un-overridden 255 vs 224 and genuine explicit conflict stay 1267.
							for _, badSQL := range []string{
								"SELECT id FROM r21_mix WHERE v LIKE p",
								"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_ai_ci) LIKE (p COLLATE utf8mb4_0900_as_cs)",
							} {
								err := queryExpectErr(t, badSQL)
								require.Contains(t, err.Error(), "Illegal mix of collations", badSQL)
							}

							// R21-M1: utf8_* and utf8mb3_* aliases are canonically equivalent in LIKE.
							for _, tc := range []struct {
								sql  string
								want int
							}{
								{"SELECT (CONVERT('a' USING utf8) COLLATE utf8_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_unicode_ci)", 1},
								{"SELECT (CONVERT('A' USING utf8) COLLATE utf8mb3_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8_unicode_ci)", 1},
								{"SELECT (CONVERT('A' USING utf8) COLLATE utf8_general_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_general_ci)", 1},
								{"SELECT (CONVERT('a' USING utf8) COLLATE utf8mb3_general_ci) LIKE (CONVERT('A' USING utf8) COLLATE utf8_general_ci)", 1},
								{"SELECT (CONVERT('a' USING utf8) COLLATE utf8_bin) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_bin)", 1},
								{"SELECT (CONVERT('A' USING utf8) COLLATE utf8mb3_bin) LIKE (CONVERT('a' USING utf8) COLLATE utf8_bin)", 0},
								{"SELECT ('a' COLLATE utf8_unicode_ci) LIKE (('A') COLLATE utf8mb3_unicode_ci) ESCAPE '!'", 1},
								{"SELECT ('A' COLLATE utf8_bin) NOT LIKE ('a' COLLATE utf8mb3_bin)", 1},
							} {
								require.Equal(t, tc.want, queryInt(tc.sql), tc.sql)
							}

							for _, badAliasSQL := range []string{
								"SELECT (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_unicode_ci)",
								"SELECT (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_unicode_ci) LIKE (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)",
							} {
								err := queryExpectErr(t, badAliasSQL)
								require.Contains(t, err.Error(), "Illegal mix of collations", badAliasSQL)
							}
						})

						// R22 dual-review wire closures: Astra R22-H1/H2/H3/M1 + Neon R22-H2 + AS_CS coverage.
						t.Run("R22_dual_review_wire_closures", func(t *testing.T) {
							queryStringIntRows := func(subT *testing.T, q string) []string {
								subT.Helper()
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(subT, qErr, q)
								defer rows.Close()
								var out []string
								for rows.Next() {
									var k string
									var n int
									require.NoError(subT, rows.Scan(&k, &n), q)
									out = append(out, k)
								}
								require.NoError(subT, rows.Err(), q)
								return out
							}
							queryStringPairRows := func(subT *testing.T, q string) [][2]string {
								subT.Helper()
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(subT, qErr, q)
								defer rows.Close()
								var out [][2]string
								for rows.Next() {
									var a, b sql.NullString
									require.NoError(subT, rows.Scan(&a, &b), q)
									va, vb := "<NULL>", "<NULL>"
									if a.Valid {
										va = a.String
									}
									if b.Valid {
										vb = b.String
									}
									out = append(out, [2]string{va, vb})
								}
								require.NoError(subT, rows.Err(), q)
								return out
							}

							// Astra R22-H1: unaliased computed AS_CS projections keep distinct case-sensitive classes.
							exec("CREATE TABLE r22_proj (id INT PRIMARY KEY, v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(12) COLLATE utf8mb4_unicode_ci)")
							exec("INSERT INTO r22_proj VALUES (1, 'A', 'A'), (2, 'a', 'a')")

							gotUnaliased := queryStringList(t, "SELECT DISTINCT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj ORDER BY 1")
							require.Len(t, gotUnaliased, 2)
							require.ElementsMatch(t, []string{"A", "a"}, gotUnaliased)

							gotAliased := queryStringList(t, "SELECT DISTINCT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs AS s FROM r22_proj ORDER BY s")
							require.Equal(t, []string{"a", "A"}, gotAliased)

							gotExtraParen := queryStringList(t, "SELECT DISTINCT ((CONCAT(v, '') COLLATE utf8mb4_0900_as_cs)) FROM r22_proj")
							require.ElementsMatch(t, []string{"A", "a"}, gotExtraParen)

							gotUni224 := queryStringList(t, "SELECT DISTINCT CONCAT(u, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj")
							require.ElementsMatch(t, []string{"A", "a"}, gotUni224)

							gotUnion := queryStringList(t, "(SELECT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj) UNION (SELECT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj)")
							require.ElementsMatch(t, []string{"A", "a"}, gotUnion)

							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM (SELECT id, CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj) d(id, s) WHERE s = 'a' ORDER BY id"))

							// Neon R22-H2: unaliased collated column projection does not hijack bare ORDER BY k or cause false ambiguity.
							exec("CREATE TABLE r22_order (id INT PRIMARY KEY, k VARCHAR(12) COLLATE utf8mb4_bin, v VARCHAR(12) COLLATE utf8mb4_bin)")
							exec("INSERT INTO r22_order VALUES (1, 'A', 'z'), (2, 'a', 'A')")
							require.Equal(t, []string{"A", "a"}, queryStringIntRows(t,
								"SELECT k COLLATE utf8mb4_0900_as_cs, id FROM r22_order ORDER BY k"))
							require.Equal(t, [][2]string{{"a", "A"}, {"A", "z"}}, queryStringPairRows(t,
								"SELECT k COLLATE utf8mb4_0900_as_cs, v AS k FROM r22_order ORDER BY k"))
							require.Equal(t, [][2]string{{"A", "A"}, {"a", "a"}}, queryStringPairRows(t,
								"SELECT k, k COLLATE utf8mb4_0900_as_cs FROM r22_order ORDER BY k"))

							// Astra R22-H2: table-default inherited 0900 pattern preserves AI match while explicit utf8mb4_bin stays binary.
							exec("CREATE TABLE r22_inherit (" +
								"id INT PRIMARY KEY, " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"p VARCHAR(12), " +
								"b VARCHAR(12) COLLATE utf8mb4_bin" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r22_inherit VALUES (1, 'A', 'a', 'a'), (2, 'a', 'a', 'a'), (3, 'A', 'A', 'a')")
							require.Equal(t, []int{1, 2, 3}, queryIntList("SELECT id FROM r22_inherit WHERE v LIKE p ORDER BY id"))
							require.Equal(t, []int{1, 2, 3}, queryIntList("SELECT id FROM r22_inherit WHERE p LIKE v ORDER BY id"))
							require.Empty(t, queryIntList("SELECT id FROM r22_inherit WHERE v NOT LIKE p ESCAPE '!' ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList("SELECT id FROM r22_inherit WHERE v LIKE b ORDER BY id"))
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r22_inherit WHERE p LIKE b ORDER BY id"))

							// Astra R22-H3: session variable provenance preserves explicit consumer rank-0 collation.
							exec("CREATE TABLE r22_uv (id INT PRIMARY KEY, p VARCHAR(12) COLLATE utf8mb4_0900_as_cs)")
							exec("INSERT INTO r22_uv VALUES (1, 'a'), (2, 'A')")
							exec("SET @r22_g = 'A' COLLATE utf8mb4_general_ci")
							require.Equal(t, []int{2}, queryIntList(
								"SELECT t.id FROM r22_uv t CROSS JOIN (SELECT @r22_g AS s) d WHERE (d.s COLLATE utf8mb4_0900_as_cs) LIKE t.p ORDER BY t.id"))
							require.Equal(t, 0, queryInt("SELECT ((SELECT @r22_g) COLLATE utf8mb4_0900_as_cs) = 'a'"))
							require.Equal(t, 0, queryInt("SELECT (UPPER(d.s) COLLATE utf8mb4_0900_as_cs) = 'a' FROM (SELECT @r22_g AS s) d"))
							conflictErr := queryExpectErr(t, "SELECT ((SELECT @r22_g) COLLATE utf8mb4_0900_as_cs) = ('a' COLLATE utf8mb4_0900_ai_ci)")
							require.Contains(t, conflictErr.Error(), "Illegal mix of collations")
							impErr := queryExpectErr(t, "SELECT t.id FROM r22_uv t CROSS JOIN (SELECT @r22_g AS s) d WHERE d.s LIKE t.p")
							require.Contains(t, impErr.Error(), "Illegal mix of collations")

							// Astra R22-M1 + declared AS_CS REGEXP & set operations.
							exec("SET @r22_n = (SELECT (NULL) AS n) COLLATE utf8mb4_0900_as_cs")
							require.Equal(t, 1, queryInt("SELECT @r22_n IS NULL"))
							require.Equal(t, []int{1}, queryIntList("SELECT id FROM r22_uv WHERE p REGEXP 'a' ORDER BY id"))
							require.Equal(t, []int{1}, queryIntList("SELECT id FROM r22_uv WHERE REGEXP_LIKE(p, 'a') ORDER BY id"))
							require.Equal(t, "a", queryString("SELECT REGEXP_SUBSTR(p, 'a', 1, 1, 'u') FROM r22_uv WHERE id = 1"))
							require.Equal(t, 0, queryInt("SELECT REGEXP_SUBSTR(p, 'a', 1, 1, 'u') IS NOT NULL FROM r22_uv WHERE id = 2"))
							exec("CREATE TABLE r22_set_a (c VARCHAR(12) COLLATE utf8mb4_0900_as_cs)")
							exec("CREATE TABLE r22_set_b (c VARCHAR(12) COLLATE utf8mb4_0900_as_cs)")
							exec("INSERT INTO r22_set_a VALUES ('A'), ('a'), (CONCAT('a', CONVERT(0x00 USING utf8mb4)))")
							exec("INSERT INTO r22_set_b VALUES ('a')")
							require.Equal(t, 2, queryInt("SELECT COUNT(*) FROM (SELECT c FROM r22_set_a UNION SELECT c FROM r22_set_b) t"))
							require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM r22_set_a INTERSECT SELECT c FROM r22_set_b) t"))
							require.Equal(t, 1, queryInt("SELECT COUNT(*) FROM (SELECT c FROM r22_set_a EXCEPT SELECT c FROM r22_set_b) t"))
						})

						// R23-H1: inherited 0900 LIKE provenance across derived tables, CTEs, and collation-preserving functions.
						t.Run("R23_inherited_like_provenance_wire", func(t *testing.T) {
							exec("CREATE TABLE r23_like (" +
								"id INT PRIMARY KEY, " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"p VARCHAR(12), " +
								"b VARCHAR(12) COLLATE utf8mb4_bin" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r23_like VALUES (1, 'A', 'a', 'a'), (2, 'a', 'a', 'a')")

							// Direct controls
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE p ORDER BY id"))
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r23_like WHERE p LIKE v ORDER BY id"))
							require.Empty(t, queryIntList("SELECT id FROM r23_like WHERE v NOT LIKE p ESCAPE '!' ORDER BY id"))

							// Derived table (both operand orders + NOT LIKE ESCAPE + nested)
							require.Equal(t, []int{1, 2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id"))
							require.Equal(t, []int{1, 2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE d.p LIKE t.v ORDER BY t.id"))
							require.Empty(t, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v NOT LIKE d.p ESCAPE '!' ORDER BY t.id"))
							require.Equal(t, []int{1, 2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM (SELECT id, p FROM r23_like) d1) d2 ON t.id = d2.id WHERE t.v LIKE d2.p ORDER BY t.id"))

							// CTE (both operand orders + NOT LIKE ESCAPE)
							require.Equal(t, []int{1, 2}, queryIntList(
								"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE t.v LIKE c.p ORDER BY t.id"))
							require.Equal(t, []int{1, 2}, queryIntList(
								"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE c.p LIKE t.v ORDER BY t.id"))
							require.Empty(t, queryIntList(
								"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE t.v NOT LIKE c.p ESCAPE '!' ORDER BY t.id"))

							// Computed string functions (both operand orders + NOT LIKE ESCAPE + over derived)
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE CONCAT(p, '') ORDER BY id"))
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r23_like WHERE CONCAT(p, '') LIKE v ORDER BY id"))
							require.Empty(t, queryIntList("SELECT id FROM r23_like WHERE v NOT LIKE CONCAT(p, '') ESCAPE '!' ORDER BY id"))
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE LOWER(p) ORDER BY id"))
							require.Equal(t, []int{1, 2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE COALESCE(NULL, p) ORDER BY id"))
							require.Equal(t, []int{1, 2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE CONCAT(d.p, '') ORDER BY t.id"))
							require.Equal(t, []int{1, 2}, queryIntList(
								"SELECT t.id FROM r23_like t CROSS JOIN (SELECT 'a' AS s) d WHERE t.v LIKE d.s ORDER BY t.id"))

							// True-bin controls (direct, derived, CTE, computed, reversed, explicit COLLATE override)
							require.Equal(t, []int{2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE b ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, b FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.b ORDER BY t.id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, b FROM r23_like) d ON t.id = d.id WHERE d.b LIKE t.v ORDER BY t.id"))
							require.Equal(t, []int{2}, queryIntList(
								"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE t.v LIKE c.b ORDER BY t.id"))
							require.Equal(t, []int{2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE CONCAT(b, '') ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList("SELECT id FROM r23_like WHERE CONCAT(b, '') LIKE v ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE LEFT(CONCAT(p, b), 1) ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList("SELECT id FROM r23_like WHERE v LIKE COALESCE(NULL, b) ORDER BY id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE (d.p COLLATE utf8mb4_bin) ORDER BY t.id"))

							// Inherited utf8mb4_0900_as_cs keeps accent/case-sensitive LIKE across derived/computed patterns.
							exec("CREATE TABLE r23_like_ascs (" +
								"id INT PRIMARY KEY, " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_as_cs, " +
								"p VARCHAR(12)" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs")
							exec("INSERT INTO r23_like_ascs VALUES (1, 'A', 'a'), (2, 'a', 'a'), (3, 'á', 'a')")
							require.Equal(t, []int{2}, queryIntList(
								"SELECT t.id FROM r23_like_ascs t JOIN (SELECT id, p FROM r23_like_ascs) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id"))
							require.Equal(t, []int{2}, queryIntList(
								"SELECT id FROM r23_like_ascs WHERE v LIKE CONCAT(p, '') ORDER BY id"))
						})

						// R24 dual-review wire closures: JSON_TABLE, aliased RECURSIVE_CTE, UNION branch UCA/1267,
						// explicit CAST AS CHAR vs implicit DATE/BOOL cast, multi-window, scalar subquery & GROUP_CONCAT, 25-level diamond DAG.
						t.Run("R24_dual_review_like_wire", func(t *testing.T) {
							queryIntTuple := func(q string, n int) []int {
								t.Helper()
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(t, qErr, q)
								defer rows.Close()
								require.True(t, rows.Next(), q)
								vals := make([]int, n)
								ptrs := make([]any, n)
								for i := range vals {
									ptrs[i] = &vals[i]
								}
								require.NoError(t, rows.Scan(ptrs...), q)
								require.False(t, rows.Next(), q)
								require.NoError(t, rows.Err(), q)
								return vals
							}

							exec("CREATE TABLE r24_ai (" +
								"id INT PRIMARY KEY, " +
								"p VARCHAR(12), " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"b VARCHAR(12) COLLATE utf8mb4_bin, " +
								"u VARCHAR(12) COLLATE utf8mb4_unicode_ci" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("CREATE TABLE r24_cs (id INT PRIMARY KEY, p VARCHAR(12)) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs")
							exec("INSERT INTO r24_ai VALUES (1, 'A', 'A', 'a', 'a')")
							exec("INSERT INTO r24_cs VALUES (1, 'A')")

							// 1. Neon R24-H1: JSON_TABLE does not steal outer SELECT column's collation.
							func() {
								rows, qErr := conn.QueryContext(ctx,
									`SELECT a.p, jt.val LIKE 'a' FROM r24_ai a, JSON_TABLE('["A"]', '$[*]' COLUMNS (val VARCHAR(12) PATH '$')) jt`)
								require.NoError(t, qErr)
								defer rows.Close()
								require.True(t, rows.Next())
								var pVal string
								var matched int
								require.NoError(t, rows.Scan(&pVal, &matched))
								require.False(t, rows.Next())
								require.NoError(t, rows.Err())
								require.Equal(t, "A", pVal)
								require.Equal(t, 0, matched)
							}()
							require.Equal(t, 0, queryInt(
								`SELECT jt.val LIKE a.v FROM r24_ai a, JSON_TABLE('["a"]', '$[*]' COLUMNS (val VARCHAR(12) PATH '$')) jt ORDER BY jt.val LIKE a.v`))
							func() {
								rows, qErr := conn.QueryContext(ctx,
									`SELECT a.u, jt.val LIKE a.v FROM r24_ai a, JSON_TABLE('["a"]', '$[*]' COLUMNS (val VARCHAR(12) PATH '$')) jt ORDER BY jt.val LIKE a.v`)
								require.NoError(t, qErr)
								defer rows.Close()
								require.True(t, rows.Next())
								var uVal string
								var matched int
								require.NoError(t, rows.Scan(&uVal, &matched))
								require.False(t, rows.Next())
								require.NoError(t, rows.Err())
								require.Equal(t, "a", uVal)
								require.Equal(t, 0, matched)
							}()

							// 1b. Neon R24-H1: Aliased recursive CTE resolves inherited 0900_ai_ci from anchor.
							exec("CREATE TABLE r24_rec (id INT PRIMARY KEY, v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, p VARCHAR(12), b VARCHAR(12) COLLATE utf8mb4_bin) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r24_rec VALUES (1, 'A', 'a', 'a'), (2, 'a', 'a', 'a')")
							require.Equal(t, []int{1, 2}, queryIntList(
								"WITH RECURSIVE c AS (SELECT id, p FROM r24_rec UNION ALL SELECT c.id + 10, c.p FROM c WHERE c.id < 2) SELECT t.id FROM r24_rec t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.p ORDER BY t.id"))
							require.Equal(t, []int{2}, queryIntList(
								"WITH RECURSIVE c AS (SELECT id, b FROM r24_rec UNION ALL SELECT c.id + 10, c.b FROM c WHERE c.id < 2) SELECT t.id FROM r24_rec t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.b ORDER BY t.id"))

							// 2. Astra R24-H4 + Neon R24-H2: Set-op branch UCA retention and 1267 conflict.
							require.ElementsMatch(t, []string{"A", "a"}, queryStringList(t,
								"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(v) FROM r24_ai) d WHERE a.v LIKE d.s"))
							require.ElementsMatch(t, []string{"A", "a"}, queryStringList(t,
								"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT CONCAT(LOWER(v), '') FROM r24_ai) d WHERE a.v LIKE d.s"))
							unionConflict := queryExpectErr(t,
								"SELECT a.id FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(u) FROM r24_ai) d WHERE a.v LIKE d.s")
							require.Contains(t, unionConflict.Error(), "Illegal mix of collations")
							require.Equal(t, []string{"A"}, queryStringList(t,
								"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(b) FROM r24_ai) d WHERE a.v LIKE d.s"))

							// 3. Astra R24-H1 + Neon R24-M1: Explicit CAST(... AS CHAR) honors connection collation; implicit DATE/BOOL cast stays weak.
							exec("CREATE TABLE r24_enum (e ENUM('a') COLLATE utf8mb4_general_ci)")
							exec("INSERT INTO r24_enum VALUES ('a')")
							exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
							require.Equal(t, []int{0, 0, 0}, queryIntTuple(
								"SELECT CAST(p AS CHAR) LIKE 'a', CAST(v AS CHAR) LIKE 'a', 'a' LIKE CAST(p AS CHAR) FROM r24_ai", 3))
							require.Equal(t, 0, queryInt("SELECT d.x LIKE 'a' FROM (SELECT CAST(p AS CHAR) AS x FROM r24_ai) d"))
							require.Equal(t, 1, queryInt("SELECT (CAST(p AS CHAR) COLLATE utf8mb4_0900_ai_ci) LIKE 'a' FROM r24_ai"))
							require.Equal(t, []int{0, 0}, queryIntTuple(
								"SELECT CAST(a.p AS CHAR) LIKE e.e, CAST(a.v AS CHAR) LIKE e.e FROM r24_ai a CROSS JOIN r24_enum e", 2))
							exec("SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
							require.Equal(t, []int{0, 0}, queryIntTuple(
								"SELECT CAST(p AS CHAR) LIKE 'a', CAST(v AS CHAR) LIKE 'a' FROM r24_ai", 2))
							require.Equal(t, []int{1, 1}, queryIntTuple(
								"SELECT CAST(a.p AS CHAR) LIKE e.e, CAST(a.v AS CHAR) LIKE e.e FROM r24_ai a CROSS JOIN r24_enum e", 2))
							exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
							require.Equal(t, []int{1, 1, 0}, queryIntTuple(
								"SELECT CONCAT(p, DATE '2026-01-01') LIKE 'a%', CONCAT(v, DATE '2026-01-01') LIKE 'a%', CONCAT(b, DATE '2026-01-01') LIKE 'A%' FROM r24_ai", 3))

							// 4. Astra R24-H2: Multi-window outputs read their exact WindowIdx slot.
							require.Equal(t, []int{0, 1}, queryIntTuple(
								"SELECT d.x LIKE 'a', d.y LIKE 'a' FROM (SELECT FIRST_VALUE(c.p) OVER (ORDER BY c.id) AS x, FIRST_VALUE(a.p) OVER (ORDER BY a.id) AS y FROM r24_cs c CROSS JOIN r24_ai a) d", 2))
							require.Equal(t, []int{1, 0}, queryIntTuple(
								"SELECT d.x LIKE 'a', d.y LIKE 'a' FROM (SELECT FIRST_VALUE(a.p) OVER (ORDER BY a.id) AS x, FIRST_VALUE(c.p) OVER (ORDER BY c.id) AS y FROM r24_cs c CROSS JOIN r24_ai a) d", 2))
							require.Equal(t, []int{0, 1}, queryIntTuple(
								"SELECT d.x LIKE 'a', d.y LIKE 'a' FROM (SELECT ROW_NUMBER() OVER (ORDER BY a.id) AS rn, FIRST_VALUE(c.p) OVER (PARTITION BY c.id ORDER BY c.id) AS x, FIRST_VALUE(a.p) OVER (PARTITION BY a.id ORDER BY a.id) AS y FROM r24_cs c CROSS JOIN r24_ai a) d", 2))

							// 5. Astra R24-H3 + Neon R24-M2: Scalar subqueries (incl. hidden ORDER BY) & GROUP_CONCAT.
							require.Equal(t, []int{0, 0, 0}, queryIntTuple(
								"SELECT CONCAT(a.p, '') LIKE a.b, CONCAT(a.p, '') LIKE (SELECT b FROM r24_ai WHERE id = 1), CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(b) AS g FROM r24_ai) d", 3))
							require.Equal(t, 1, queryInt("SELECT 'a' LIKE (SELECT p FROM r24_ai ORDER BY id LIMIT 1)"))
							require.Equal(t, 1, queryInt(
								"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(p ORDER BY b) AS g FROM r24_ai) d"))
							subConflict := queryExpectErr(t, "SELECT id FROM r24_ai WHERE v LIKE (SELECT u FROM r24_ai WHERE id = 1)")
							require.Contains(t, subConflict.Error(), "Illegal mix of collations")

							// 6. Astra R24-H5: 25-level diamond projection DAG executes cleanly and returns 1.
							diamond := "(SELECT LEFT(CONCAT(p, p), 1) AS x FROM r24_ai) d1"
							for lvl := 2; lvl <= 25; lvl++ {
								diamond = fmt.Sprintf("(SELECT LEFT(CONCAT(x, x), 1) AS x FROM %s) d%d", diamond, lvl)
							}
							require.Equal(t, 1, queryInt("SELECT x LIKE 'a' FROM "+diamond))

							// Restore session collation for any subsequent assertions.
							exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
						})

						// R25 dual-review wire closures: SQL UDF / correlated alias / volatile GROUP BY / correlated agg CAST,
						// SELECT DISTINCT ... ORDER BY projectTag, 3-way UNION permutations + equal-width constant,
						// inferred parent CONCAT/IF with scalar subquery, and weak binary scalar literal (0x61 / b'...' / 0xff).
						t.Run("R25_dual_review_like_wire", func(t *testing.T) {
							queryIntTuple := func(q string, n int) []int {
								t.Helper()
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(t, qErr, q)
								defer rows.Close()
								require.True(t, rows.Next(), q)
								vals := make([]int, n)
								ptrs := make([]any, n)
								for i := range vals {
									ptrs[i] = &vals[i]
								}
								require.NoError(t, rows.Scan(ptrs...), q)
								require.False(t, rows.Next(), q)
								require.NoError(t, rows.Err(), q)
								return vals
							}

							exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
							exec("CREATE TABLE r25_ai (" +
								"id INT PRIMARY KEY, " +
								"p VARCHAR(12), " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"b VARCHAR(12) COLLATE utf8mb4_bin, " +
								"u VARCHAR(12) COLLATE utf8mb4_unicode_ci" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r25_ai VALUES (1, 'A', 'A', 'a', 'a')")
							exec("CREATE TABLE r25_plain (id INT PRIMARY KEY, x VARCHAR(12), vb VARBINARY(12))")
							exec("INSERT INTO r25_plain VALUES (1, 'a', 0x61)")

							// 1. R25-H1: Explicit CAST(... AS CHAR) survives DeepCopyExpr in SQL UDF, correlated alias,
							// volatile GROUP BY, and correlated scalar aggregate.
							exec("CREATE FUNCTION r25_id(x VARCHAR) RETURNS VARCHAR LANGUAGE SQL AS '$1'")
							require.Equal(t, []int{0, 0, 0}, queryIntTuple(
								"SELECT CAST(p AS CHAR) LIKE 'a', r25_id(CAST(p AS CHAR)) LIKE 'a', 'a' LIKE r25_id(CAST(p AS CHAR)) FROM r25_ai", 3))
							require.Equal(t, 1, queryInt(
								"SELECT r25_id(CAST(p AS CHAR) COLLATE utf8mb4_0900_ai_ci) LIKE 'a' FROM r25_ai"))
							func() {
								rows, qErr := conn.QueryContext(ctx, "SELECT CAST(p AS CHAR) AS x, (SELECT x LIKE 'a') FROM r25_ai")
								require.NoError(t, qErr)
								defer rows.Close()
								require.True(t, rows.Next())
								var xVal string
								var matched int
								require.NoError(t, rows.Scan(&xVal, &matched))
								require.False(t, rows.Next())
								require.NoError(t, rows.Err())
								require.Equal(t, "A", xVal)
								require.Equal(t, 0, matched)
							}()
							require.Equal(t, 0, queryInt(
								"SELECT d.x LIKE 'a' FROM (SELECT CAST(p AS CHAR) AS x FROM r25_ai GROUP BY CAST(p AS CHAR), CONCAT(v, RAND())) d"))
							require.Equal(t, 0, queryInt(
								"SELECT (SELECT CAST(MAX(r2.p) AS CHAR) FROM r25_ai r2 WHERE r2.id = r1.id) LIKE 'a' FROM r25_ai r1"))
							require.Equal(t, 0, queryInt(
								"SELECT (SELECT MAX(CAST(r2.p AS CHAR)) FROM r25_ai r2 WHERE r2.id = r1.id) LIKE 'a' FROM r25_ai r1"))

							// 2. Neon R25-H2: SELECT DISTINCT ... ORDER BY resolves pre-node c.projectTag.
							exec("CREATE TABLE r25_dist (id INT PRIMARY KEY, p VARCHAR(12), v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(12) COLLATE utf8mb4_unicode_ci) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r25_dist VALUES (1, 'A', 'A', 'a'), (2, 'B', 'B', 'b')")
							require.Equal(t, []string{"B", "A"}, queryStringList(t,
								"SELECT DISTINCT p FROM r25_dist ORDER BY p LIKE 'a', p"))
							distConflict := queryExpectErr(t, "SELECT DISTINCT u, p FROM r25_dist ORDER BY u LIKE p")
							require.Contains(t, distConflict.Error(), "Illegal mix of collations")

							// 3. Astra R25-H2: Order-independent 3-way set-ops & equal-width constant preservation.
							require.Equal(t, []string{"A"}, queryStringList(t,
								"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai UNION ALL SELECT b FROM r25_ai) d WHERE a.v LIKE d.s"))
							require.Equal(t, []string{"A"}, queryStringList(t,
								"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT p AS s FROM r25_ai UNION ALL SELECT b FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) d WHERE a.v LIKE d.s"))
							require.ElementsMatch(t, []string{"A", "A", "a%%%%%%%%%%%"}, queryStringList(t,
								"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT p AS s FROM r25_ai UNION ALL SELECT v FROM r25_ai UNION ALL SELECT 'a%%%%%%%%%%%') d WHERE a.v LIKE d.s"))
							nestedConflict := queryExpectErr(t,
								"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT inner_d.s FROM (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) inner_d UNION ALL SELECT b FROM r25_ai) d WHERE a.v LIKE d.s")
							require.Contains(t, nestedConflict.Error(), "Illegal mix of collations")

							// 4. Astra R25-H3: Inferred parent CONCAT / IF resolves nested scalar subquery column collation.
							require.Equal(t, []int{0, 0, 0}, queryIntTuple(
								"SELECT CONCAT(v, b) LIKE 'aa', CONCAT(v, (SELECT b FROM r25_ai WHERE id = 1)) LIKE 'aa', 'aa' LIKE CONCAT(v, (SELECT b FROM r25_ai WHERE id = 1)) FROM r25_ai", 3))
							require.Equal(t, 0, queryInt(
								"SELECT CONCAT(v, (SELECT x FROM r25_plain WHERE id = 1)) LIKE 'aa' FROM r25_ai"))
							require.Equal(t, 0, queryInt(
								"SELECT IF(id = 1, (SELECT b FROM r25_ai WHERE id = 1), v) LIKE 'A' FROM r25_ai"))
							concatSubConflict := queryExpectErr(t,
								"SELECT CONCAT(v, (SELECT u FROM r25_ai WHERE id = 1)) LIKE 'aa' FROM r25_ai")
							require.Contains(t, concatSubConflict.Error(), "Illegal mix of collations")

							// 5. Astra R25-H4: Weak binary scalar literal vs strong binary column / CAST AS BINARY + UTF-8 validation.
							require.Equal(t, []int{1, 1, 1, 1, 1, 0, 0}, queryIntTuple(
								"SELECT v LIKE 0x61, v LIKE (SELECT 0x61), (SELECT 0x61) LIKE v, v LIKE (SELECT b'01100001'), v LIKE (SELECT 'a'), v LIKE (SELECT b FROM r25_ai WHERE id = 1), v LIKE (SELECT CAST(0x61 AS BINARY)) FROM r25_ai", 7))
							utf8Err := queryExpectErr(t, "SELECT v LIKE (SELECT 0xff) FROM r25_ai")
							require.Contains(t, utf8Err.Error(), "Cannot convert string")

							exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
						})

						// R26 dual-review wire closures: multi-layer weak binary projection (H1),
						// user variable & PREPARE scalar param coercibility (Neon H1 + Astra H2),
						// b-on-left nested set-op 1267 symmetry (H3), and scalar binary tiebreaker (H4).
						t.Run("R26_dual_review_like_wire", func(t *testing.T) {
							queryIntTuple := func(q string, n int) []int {
								t.Helper()
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(t, qErr, q)
								defer rows.Close()
								require.True(t, rows.Next(), q)
								vals := make([]int, n)
								ptrs := make([]any, n)
								for i := range vals {
									ptrs[i] = &vals[i]
								}
								require.NoError(t, rows.Scan(ptrs...), q)
								require.False(t, rows.Next(), q)
								require.NoError(t, rows.Err(), q)
								return vals
							}

							exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
							exec("CREATE TABLE r26_ai (" +
								"id INT PRIMARY KEY, " +
								"p VARCHAR(12), " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"b VARCHAR(12) COLLATE utf8mb4_bin, " +
								"u VARCHAR(12) COLLATE utf8mb4_unicode_ci" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r26_ai VALUES (1, 'A', 'A', 'a', 'a')")

							// 1. Astra R26-H1: Weak binary CONCAT(0x61,'') stays weak across multi-layer projections.
							require.Equal(t, []int{1, 1, 1, 1, 0, 0}, queryIntTuple(
								"SELECT v LIKE CONCAT(0x61, ''), "+
									"v LIKE (SELECT CONCAT(0x61, '')), "+
									"v LIKE (SELECT x FROM (SELECT CONCAT(0x61, '') AS x) d), "+
									"(SELECT x FROM (SELECT CONCAT(0x61, '') AS x) d) LIKE v, "+
									"v LIKE (SELECT x FROM (SELECT b AS x FROM r26_ai WHERE id = 1) d), "+
									"v LIKE (SELECT x FROM (SELECT CAST(0x61 AS BINARY) AS x) d) "+
									"FROM r26_ai", 6))
							for _, invalidQ := range []string{
								"SELECT v LIKE (SELECT x FROM (SELECT CONCAT(0xff, '') AS x) d) FROM r26_ai",
								"SELECT v LIKE (SELECT x FROM (SELECT 0xff AS x) d) FROM r26_ai",
							} {
								utf8NestedErr := queryExpectErr(t, invalidQ)
								require.Contains(t, utf8NestedErr.Error(), "Cannot convert string", invalidQ)
							}

							// 2. Neon R26-H1 + Astra R26-H2: Plain coercible user var, utf8mb4_bin user var, PREPARE general_ci var conflict, & scalar ? params.
							exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("SET @r26_s = 'a'")
							exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
							require.Equal(t, []int{1, 1, 1, 1}, queryIntTuple(
								"SELECT v LIKE (SELECT @r26_s), (SELECT @r26_s) LIKE v, CONCAT(v, (SELECT @r26_s)) LIKE 'aa', p LIKE (SELECT @r26_s) FROM r26_ai", 4))
							exec("SET @r26_bin_s = 'a'")
							require.Equal(t, []int{0, 0, 0}, queryIntTuple(
								"SELECT v LIKE (SELECT @r26_bin_s), (SELECT @r26_bin_s) LIKE v, CONCAT(v, (SELECT @r26_bin_s)) LIKE 'aa' FROM r26_ai", 3))

							exec("SET @r26_gen = 'A' COLLATE utf8mb4_general_ci")
							directUVErr := queryExpectErr(t, "SELECT v LIKE (SELECT @r26_gen) FROM r26_ai")
							require.Contains(t, directUVErr.Error(), "Illegal mix of collations")
							_, prepUVErr := conn.ExecContext(ctx, "PREPARE r26_uv FROM 'SELECT v LIKE (SELECT @r26_gen) FROM r26_ai'")
							require.Error(t, prepUVErr)
							require.Contains(t, prepUVErr.Error(), "Illegal mix of collations")

							exec("PREPARE r26_p FROM 'SELECT CONCAT(v, ?) LIKE ''aa'', CONCAT(v, (SELECT ?)) LIKE ''aa'' FROM r26_ai'")
							require.Equal(t, []int{1, 1}, queryIntTuple("EXECUTE r26_p USING @r26_s, @r26_s", 2))
							exec("DEALLOCATE PREPARE r26_p")

							// 3. Astra R26-H3: b on the left preserves inner nested set-op 1267 conflict.
							for _, q := range []string{
								"SELECT d.s FROM r26_ai a CROSS JOIN (SELECT b AS s FROM r26_ai UNION ALL SELECT i.s FROM (SELECT p AS s FROM r26_ai UNION ALL SELECT LOWER(u) FROM r26_ai) i) d WHERE a.v LIKE d.s",
								"SELECT d.s FROM r26_ai a CROSS JOIN (SELECT b AS s FROM r26_ai UNION ALL (SELECT p AS s FROM r26_ai UNION ALL SELECT LOWER(u) FROM r26_ai)) d WHERE a.v LIKE d.s",
							} {
								bLeftErr := queryExpectErr(t, q)
								require.Contains(t, bLeftErr.Error(), "Illegal mix of collations", q)
							}
							require.Equal(t, []string{"A"}, queryStringList(t,
								"SELECT d.s FROM r26_ai a CROSS JOIN (SELECT b AS s FROM r26_ai UNION ALL SELECT p FROM r26_ai UNION ALL SELECT LOWER(u) FROM r26_ai) d WHERE a.v LIKE d.s"))

							// 4. Astra R26-H4: Single-level CONCAT & flat UNION with scalar binary tiebreaker succeed; nested CONCAT keeps 1267.
							require.Equal(t, []int{0, 0, 0}, queryIntTuple(
								"SELECT CONCAT(v, u, b) LIKE 'aaa', CONCAT(v, u, (SELECT b FROM r26_ai WHERE id = 1)) LIKE 'aaa', 'aaa' LIKE CONCAT(v, u, (SELECT b FROM r26_ai WHERE id = 1)) FROM r26_ai", 3))
							require.Equal(t, 0, queryInt(
								"SELECT d.x LIKE 'aaa' FROM (SELECT CONCAT(v, u, (SELECT b FROM r26_ai WHERE id = 1)) AS x FROM r26_ai) d"))
							require.ElementsMatch(t, []int{0, 1, 1}, func() []int {
								rows, qErr := conn.QueryContext(ctx,
									"SELECT d.s LIKE 'a' FROM (SELECT v AS s FROM r26_ai UNION ALL SELECT LOWER(u) FROM r26_ai UNION ALL SELECT (SELECT b FROM r26_ai WHERE id = 1)) d")
								require.NoError(t, qErr)
								defer rows.Close()
								var out []int
								for rows.Next() {
									var m int
									require.NoError(t, rows.Scan(&m))
									out = append(out, m)
								}
								require.NoError(t, rows.Err())
								return out
							}())
							nestedConcErr := queryExpectErr(t,
								"SELECT CONCAT(CONCAT(v, u), (SELECT b FROM r26_ai WHERE id = 1)) LIKE 'aaa' FROM r26_ai")
							require.Contains(t, nestedConcErr.Error(), "Illegal mix of collations")

							exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
						})

						t.Run("R27_astra_compositional_wire", func(t *testing.T) {
							queryInt := func(q string) int {
								var v int
								require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&v), q)
								return v
							}
							queryIntTuple := func(q string, n int) []int {
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(t, qErr, q)
								defer rows.Close()
								require.True(t, rows.Next(), q)
								vals := make([]int, n)
								ptrs := make([]any, n)
								for i := range vals {
									ptrs[i] = &vals[i]
								}
								require.NoError(t, rows.Scan(ptrs...), q)
								require.False(t, rows.Next(), q)
								require.NoError(t, rows.Err(), q)
								return vals
							}
							queryPairRows := func(q string) [][2]any {
								rows, qErr := conn.QueryContext(ctx, q)
								require.NoError(t, qErr, q)
								defer rows.Close()
								var out [][2]any
								for rows.Next() {
									var s string
									var m int
									require.NoError(t, rows.Scan(&s, &m), q)
									out = append(out, [2]any{s, m})
								}
								require.NoError(t, rows.Err(), q)
								return out
							}

							exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
							exec("CREATE TABLE r27_ai (" +
								"id INT PRIMARY KEY, " +
								"p VARCHAR(12), " +
								"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
								"b VARCHAR(12) COLLATE utf8mb4_bin, " +
								"u VARCHAR(12) COLLATE utf8mb4_unicode_ci" +
								") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							exec("INSERT INTO r27_ai VALUES (1, 'A', 'A', 'a', 'a')")
							exec("CREATE TABLE r27_bytes (k VARBINARY(12))")
							exec("INSERT INTO r27_bytes VALUES (0x61)")
							exec("CREATE FUNCTION r27_id(x VARCHAR) RETURNS VARCHAR LANGUAGE SQL AS '$1'")
							t.Cleanup(func() {
								_, _ = conn.ExecContext(ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
							})

							// 1. Astra R27-H1: Unknown ? params through functions, scalar/derived projections, set-ops, and SQL UDFs.
							t.Run("R27_H1_unknown_param_wrappers", func(t *testing.T) {
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
								exec("SET @r27_a = 'a', @r27_e = ''")
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")

								exec("PREPARE r27_q1 FROM 'SELECT v LIKE CONCAT(?, ?), v LIKE (SELECT CONCAT(?, ?)), (SELECT CONCAT(?, ?)) LIKE v, v LIKE (SELECT LOWER(?)) FROM r27_ai'")
								require.Equal(t, []int{1, 1, 1, 1}, queryIntTuple("EXECUTE r27_q1 USING @r27_a, @r27_e, @r27_a, @r27_e, @r27_a, @r27_e, @r27_a", 4))
								exec("DEALLOCATE PREPARE r27_q1")

								exec("PREPARE r27_q2 FROM 'SELECT v LIKE d.x, d.x LIKE v, p LIKE d.x FROM r27_ai CROSS JOIN (SELECT ? AS x) d'")
								require.Equal(t, []int{1, 1, 1}, queryIntTuple("EXECUTE r27_q2 USING @r27_a", 3))
								exec("DEALLOCATE PREPARE r27_q2")

								exec("PREPARE r27_udf FROM 'SELECT v LIKE r27_id(?), r27_id(?) LIKE v FROM r27_ai'")
								require.Equal(t, []int{1, 1}, queryIntTuple("EXECUTE r27_udf USING @r27_a, @r27_a", 2))
								exec("DEALLOCATE PREPARE r27_udf")

								exec("PREPARE r27_set FROM 'SELECT v LIKE d.s FROM r27_ai CROSS JOIN (SELECT ? AS s UNION ALL SELECT CONCAT(?, ?)) d'")
								func() {
									rows, qErr := conn.QueryContext(ctx, "EXECUTE r27_set USING @r27_a, @r27_a, @r27_e")
									require.NoError(t, qErr)
									defer rows.Close()
									var setOut []int
									for rows.Next() {
										var m int
										require.NoError(t, rows.Scan(&m))
										setOut = append(setOut, m)
									}
									require.NoError(t, rows.Err())
									require.Equal(t, []int{1, 1}, setOut)
								}()
								exec("DEALLOCATE PREPARE r27_set")

								for _, badPrep := range []string{
									"PREPARE r27_q3 FROM 'SELECT CONCAT(v, u, (SELECT CONCAT(?, ?))) LIKE ''aaa'' FROM r27_ai'",
									"PREPARE r27_q3_der FROM 'SELECT CONCAT(v, u, d.x) LIKE ''aaa'' FROM r27_ai CROSS JOIN (SELECT ? AS x) d'",
									"PREPARE r27_q3_udf FROM 'SELECT CONCAT(v, u, r27_id(?)) LIKE ''aaa'' FROM r27_ai'",
								} {
									_, pErr := conn.ExecContext(ctx, badPrep)
									require.Error(t, pErr, badPrep)
									require.Contains(t, pErr.Error(), "Illegal mix of collations", badPrep)
								}
							})

							// 2. Astra R27-H2: Table-default UCA p & scalar-function user variable domain resolution.
							t.Run("R27_H2_table_default_and_scalar_func_user_vars", func(t *testing.T) {
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
								exec("SET @r27_s = 'a'")
								require.Equal(t, []int{0, 0, 0, 0}, queryIntTuple(
									"SELECT v LIKE (SELECT @r27_s), p LIKE (SELECT @r27_s), (SELECT @r27_s) LIKE p, p LIKE (SELECT CONCAT(@r27_s, '')) FROM r27_ai", 4))

								exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
								exec("SET @r27_plain = 'a'")
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
								require.Equal(t, []int{1, 1, 1}, queryIntTuple(
									"SELECT v LIKE (SELECT @r27_plain), p LIKE (SELECT @r27_plain), p LIKE (SELECT CONCAT(@r27_plain, '')) FROM r27_ai", 3))

								exec("SET @r27_g = 'A' COLLATE utf8mb4_general_ci")
								for _, q := range []string{
									"SELECT v LIKE (SELECT @r27_g) FROM r27_ai",
									"SELECT p LIKE (SELECT @r27_g) FROM r27_ai",
									"SELECT (SELECT @r27_g) LIKE p FROM r27_ai",
									"SELECT v LIKE CONCAT(@r27_g, '') FROM r27_ai",
									"SELECT v LIKE (SELECT CONCAT(@r27_g, '')) FROM r27_ai",
									"SELECT p LIKE (SELECT CONCAT(@r27_g, '')) FROM r27_ai",
									"SELECT v LIKE d.s FROM r27_ai CROSS JOIN (SELECT @r27_g AS s UNION ALL SELECT '') d",
								} {
									err := queryExpectErr(t, q)
									require.Contains(t, err.Error(), "Illegal mix of collations", q)
								}
								_, prepQ4Err := conn.ExecContext(ctx, "PREPARE r27_q4 FROM 'SELECT p LIKE (SELECT @r27_g) FROM r27_ai'")
								require.Error(t, prepQ4Err)
								require.Contains(t, prepQ4Err.Error(), "Illegal mix of collations")

								require.Equal(t, 1, queryInt("SELECT p LIKE ((SELECT @r27_g) COLLATE utf8mb4_0900_ai_ci) FROM r27_ai"))
							})

							// 3. Astra R27-H3: _binary literals through derived tables & real VARBINARY tiebreaker in BLOB CONCAT.
							t.Run("R27_H3_binary_oid_provenance_and_blob_concat", func(t *testing.T) {
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
								require.Equal(t, []int{1, 1, 1, 1}, queryIntTuple(
									"SELECT v LIKE (SELECT _binary 0x61), "+
										"v LIKE (SELECT x FROM (SELECT _binary 0x61 AS x) d), "+
										"p LIKE (SELECT x FROM (SELECT _binary 0x61 AS x) d), "+
										"(SELECT x FROM (SELECT _binary 0x61 AS x) d) LIKE v "+
										"FROM r27_ai", 4))
								badBinErr := queryExpectErr(t, "SELECT v LIKE (SELECT x FROM (SELECT _binary 0xff AS x) d) FROM r27_ai")
								require.Contains(t, badBinErr.Error(), "Cannot convert string")

								require.Equal(t, []int{0, 0, 0, 0}, queryIntTuple(
									"SELECT v LIKE (SELECT k FROM r27_bytes), "+
										"v LIKE (SELECT x FROM (SELECT k AS x FROM r27_bytes) d), "+
										"CONCAT(v, u, k) LIKE 'aaa', "+
										"CONCAT(v, u, (SELECT k FROM r27_bytes)) LIKE 'aaa' "+
										"FROM r27_ai CROSS JOIN r27_bytes", 4))

								for _, q := range []string{
									"SELECT CONCAT(CONCAT(v, u), (SELECT k FROM r27_bytes)) LIKE 'aaa' FROM r27_ai",
									"SELECT CONCAT(v, u, (SELECT _binary 0x61)) LIKE 'aaa' FROM r27_ai",
								} {
									err := queryExpectErr(t, q)
									require.Contains(t, err.Error(), "Illegal mix of collations", q)
								}
							})

							// 4. Astra R27-H4: Unified set-op physical dedup keys & weak binary coercion in set ops and mixed funcs.
							t.Run("R27_H4_set_op_dedup_and_mixed_func_weak_binary", func(t *testing.T) {
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
								for _, q := range []string{
									"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT 0x61) d",
									"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT x FROM (SELECT 0x61 AS x) z) d",
									"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT x FROM (SELECT _binary 0x61 AS x) z) d",
									"SELECT d.s, d.s LIKE 'a' FROM (SELECT p AS s FROM r27_ai UNION SELECT x FROM (SELECT 0x61 AS x) z) d",
								} {
									got := queryPairRows(q)
									require.Len(t, got, 1, q)
									require.True(t, strings.EqualFold(got[0][0].(string), "a"), "%s returned %v", q, got)
									require.Equal(t, 1, got[0][1], q)
								}
								inter := queryStringList(t,
									"SELECT d.s FROM (SELECT v AS s FROM r27_ai INTERSECT SELECT x FROM (SELECT 0x61 AS x) z) d")
								require.Len(t, inter, 1)
								require.True(t, strings.EqualFold(inter[0], "a"), "got %v", inter)
								require.Empty(t, queryStringList(t,
									"SELECT d.s FROM (SELECT v AS s FROM r27_ai EXCEPT SELECT x FROM (SELECT 0x61 AS x) z) d"))

								for _, badQ := range []string{
									"SELECT d.s LIKE '_' FROM (SELECT v AS s FROM r27_ai UNION ALL SELECT x FROM (SELECT 0xff AS x) z) d",
									"SELECT d.s LIKE '_' FROM (SELECT v AS s FROM r27_ai UNION ALL SELECT x FROM (SELECT _binary 0xff AS x) z) d",
									"SELECT v LIKE CONCAT(v, d.x) FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
									"SELECT v LIKE CONCAT(v, d.x) FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
									"SELECT d.s LIKE '_' FROM (SELECT CONCAT(p, z.x) AS s FROM r27_ai CROSS JOIN (SELECT 0xff AS x) z) d",
									"SELECT v LIKE IF(id = 2, v, d.x) FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
								} {
									err := queryExpectErr(t, badQ)
									require.Contains(t, err.Error(), "Cannot convert string", badQ)
								}

								// Valid derived weak binary & unselected conditional 0xff branch preserve exact results and laziness.
								require.Equal(t, []int{0, 1, 1, 1, 1}, queryIntTuple(
									"SELECT v LIKE CONCAT(v, d.x), "+
										"CONCAT(v, d.x) LIKE 'aa', "+
										"CONCAT(v, d2.x) LIKE 'aa', "+
										"v LIKE IF(id = 1, v, d_bad.x), "+
										"COALESCE(v, d_bad.x) LIKE 'a' "+
										"FROM r27_ai CROSS JOIN (SELECT 0x61 AS x) d "+
										"CROSS JOIN (SELECT _binary 0x61 AS x) d2 "+
										"CROSS JOIN (SELECT 0xff AS x) d_bad", 5))
							})

							// R29 / C17b: Unified collation provenance & weak-binary coercion invariants (Astra + Neon R28).
							t.Run("R28_unified_collation_invariants_wire", func(t *testing.T) {
								queryIntTupleT := func(st *testing.T, q string, n int) []int {
									st.Helper()
									rows, qErr := conn.QueryContext(ctx, q)
									require.NoError(st, qErr, q)
									defer rows.Close()
									require.True(st, rows.Next(), q)
									vals := make([]int, n)
									ptrs := make([]any, n)
									for i := range vals {
										ptrs[i] = &vals[i]
									}
									require.NoError(st, rows.Scan(ptrs...), q)
									require.False(st, rows.Next(), q)
									require.NoError(st, rows.Err(), q)
									return vals
								}
								exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
								exec(`CREATE TABLE r28_text (
									id INT PRIMARY KEY,
									t_text TEXT COLLATE utf8mb4_0900_ai_ci
								) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`)
								exec("INSERT INTO r28_text VALUES (1, 'A')")

								// 1. Invariant 1 (Astra R28-H1 + Neon R28-M1): All text comparisons agree on derived weak binary.
								t.Run("Inv1_all_text_comparisons_agree", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									require.Equal(t, []int{1, 1, 1, 1, 1}, queryIntTupleT(t,
										"SELECT v LIKE d.x, v = d.x, d.x <=> v, v IN (d.x, 'z'), v BETWEEN d.x AND d.x "+
											"FROM r27_ai CROSS JOIN (SELECT 0x61 AS x) d", 5))
									require.Equal(t, []int{1, 1, 1, 1}, queryIntTupleT(t,
										"SELECT v = d.x, d.x <=> v, v IN (d.x, 'z'), v BETWEEN d.x AND d.x "+
											"FROM r27_ai CROSS JOIN (SELECT 0x6100 AS x) d", 4))
									require.Equal(t, []int{1, 1, 1, 1, 1}, queryIntTupleT(t,
										"SELECT v LIKE d.x, v = d.x, d.x <=> v, v IN (d.x, 'z'), v BETWEEN d.x AND d.x "+
											"FROM r27_ai CROSS JOIN (SELECT _binary 0x61 AS x) d", 5))
									require.Equal(t, []int{1, 1, 1, 1}, queryIntTupleT(t,
										"SELECT v IN (d.x, 1, 'a' COLLATE utf8mb4_0900_ai_ci), "+
											"('A' COLLATE utf8mb4_0900_ai_ci) REGEXP d.x, "+
											"('A' COLLATE utf8mb4_0900_ai_ci) REGEXP d2.x, "+
											"(SELECT COUNT(*) FROM r27_ai a JOIN (SELECT 0x61 AS v) u USING (v)) "+
											"FROM r27_ai CROSS JOIN (SELECT 0x61 AS x) d CROSS JOIN (SELECT _binary 0x61 AS x) d2", 4))

									for _, badQ := range []string{
										"SELECT v = d.x FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
										"SELECT d.x <=> v FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
										"SELECT v = d.x FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
										"SELECT v IN (d.x, 'z') FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
										"SELECT v IN (d.x, 1, 'a' COLLATE utf8mb4_0900_ai_ci) FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
										"SELECT v BETWEEN d.x AND d.x FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
										"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) REGEXP d.x FROM (SELECT 0xff AS x) d",
									} {
										err := queryExpectErr(t, badQ)
										require.Contains(t, err.Error(), "Cannot convert string", badQ)
									}

									// Strong VARBINARY k and explicit CAST AS BINARY controls stay rank-2 binary.
									require.Equal(t, []int{0, 0, 0, 0}, queryIntTupleT(t,
										"SELECT v = k, v IN (k, 'z'), v BETWEEN k AND k, v = d.x "+
											"FROM r27_ai CROSS JOIN r27_bytes CROSS JOIN (SELECT CAST(0x61 AS BINARY) AS x) d", 4))
								})

								// 2. Invariant 2 (Astra R28-H4, H5 + Neon R28-H1, H3): Pre-cast weak binary coercion in IF/CASE/IFNULL/COALESCE/CONCAT.
								t.Run("Inv2_pre_cast_string_funcs_and_lazy_arms", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									for _, badQ := range []string{
										"SELECT d.s LIKE '__' FROM (SELECT CONCAT(t.p, z.x) AS s FROM (SELECT p FROM r27_ai) t CROSS JOIN (SELECT 0xff AS x) z) d",
										"WITH c AS (SELECT p FROM r27_ai) SELECT d.s LIKE '__' FROM (SELECT CONCAT(c.p, z.x) AS s FROM c CROSS JOIN (SELECT 0xff AS x) z) d",
										"SELECT d.s LIKE '__' FROM (SELECT CONCAT(LOWER(p), z.x) AS s FROM r27_ai CROSS JOIN (SELECT 0xff AS x) z) d",
										"SELECT d.s LIKE '__' FROM (SELECT CONCAT(v COLLATE utf8mb4_0900_ai_ci, z.x) AS s FROM r27_ai CROSS JOIN (SELECT 0xff AS x) z) d",
										"SELECT d.s LIKE '___' FROM (SELECT CONCAT_WS(',', t.p, z.x) AS s FROM (SELECT p FROM r27_ai) t CROSS JOIN (SELECT 0xff AS x) z) d",
										"SELECT v LIKE IF(id = 2, v, d.x) FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
										"SELECT v LIKE CASE WHEN id = 2 THEN v ELSE d.x END FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
										"SELECT v LIKE IFNULL(NULLIF(v, v), d.x) FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
										"SELECT t_text LIKE COALESCE(NULLIF(t_text, t_text), d.x) FROM r28_text CROSS JOIN (SELECT _binary 0xff AS x) d",
									} {
										err := queryExpectErr(t, badQ)
										require.Contains(t, err.Error(), "Cannot convert string", badQ)
									}

									// Valid _binary 0x61 / 0x61 & lazy untaken _binary 0xff arms succeed with VARCHAR output.
									require.Equal(t, []int{1, 1, 1, 1, 1, 1, 1, 1}, queryIntTupleT(t,
										"SELECT v LIKE IF(r27_ai.id = 2, v, d.x), "+
											"v LIKE CASE WHEN r27_ai.id = 2 THEN v ELSE d.x END, "+
											"v LIKE IFNULL(NULLIF(v, v), d.x), "+
											"t_text LIKE COALESCE(NULLIF(t_text, t_text), d.x), "+
											"v LIKE IF(r27_ai.id = 1, v, d_bad.x), "+
											"v LIKE CASE WHEN r27_ai.id = 1 THEN v ELSE d_bad.x END, "+
											"v LIKE IFNULL(v, d_bad.x), "+
											"t_text LIKE COALESCE(t_text, d_bad.x) "+
											"FROM r27_ai CROSS JOIN r28_text CROSS JOIN (SELECT _binary 0x61 AS x) d "+
											"CROSS JOIN (SELECT _binary 0xff AS x) d_bad", 8))

									// Strong binary controls in IF/CASE keep binary semantics.
									require.Equal(t, []int{0, 0}, queryIntTupleT(t,
										"SELECT v LIKE IF(id = 2, v, k), v LIKE CASE WHEN id = 2 THEN v ELSE CAST(0x61 AS BINARY) END "+
											"FROM r27_ai CROSS JOIN r27_bytes", 2))
								})

								// 3. Invariant 3 (Astra R28-H2): Flat set-op with user variable is order-independent.
								t.Run("Inv3_flat_set_op_user_var_order_independent", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
									exec("SET @r28_e = 'a'")
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")

									for _, q := range []string{
										"SELECT COUNT(*), SUM(a.v LIKE d.s) FROM r27_ai a CROSS JOIN (SELECT v AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai UNION ALL SELECT b FROM r27_ai UNION ALL SELECT @r28_e) d",
										"SELECT COUNT(*), SUM(a.v LIKE d.s) FROM r27_ai a CROSS JOIN (SELECT v AS s FROM r27_ai UNION ALL SELECT b FROM r27_ai UNION ALL SELECT u FROM r27_ai UNION ALL SELECT @r28_e) d",
									} {
										require.Equal(t, []int{4, 1}, queryIntTupleT(t, q, 2), q)
									}

									_, prepErr := conn.ExecContext(ctx, "PREPARE r28_flat_ps FROM 'SELECT COUNT(*), SUM(a.v LIKE d.s) FROM r27_ai a CROSS JOIN (SELECT v AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai UNION ALL SELECT b FROM r27_ai UNION ALL SELECT @r28_e) d'")
									require.NoError(t, prepErr)
									defer exec("DEALLOCATE PREPARE r28_flat_ps")
									require.Equal(t, []int{4, 1}, queryIntTupleT(t, "EXECUTE r28_flat_ps", 2))

									// Genuine parenthesized nesting still rejects inner v/u conflict.
									nestErr := queryExpectErr(t,
										"SELECT a.v LIKE d.s FROM r27_ai a CROSS JOIN ((SELECT v AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) UNION ALL SELECT b FROM r27_ai UNION ALL SELECT @r28_e) d")
									require.Contains(t, nestErr.Error(), "Illegal mix of collations")
								})

								// 4. Invariant 4 (Astra R28-H3 + Neon R28-H2): Unified set-op conflicts & UNION ALL rank-1 NONE.
								t.Run("Inv4_set_op_conflicts_and_union_all_rank1", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									exec("SET @r28_g = 'a' COLLATE utf8mb4_general_ci")

									for _, badQ := range []string{
										"SELECT p FROM r27_ai UNION SELECT u FROM r27_ai",
										"SELECT p FROM r27_ai INTERSECT SELECT u FROM r27_ai",
										"SELECT p FROM r27_ai EXCEPT SELECT u FROM r27_ai",
										"SELECT p FROM r27_ai UNION SELECT @r28_g",
										"SELECT v FROM r27_ai UNION SELECT @r28_g",
										"SELECT u FROM r27_ai UNION SELECT s FROM (SELECT p AS s FROM r27_ai) d",
										"SELECT d.s = 'a' FROM (SELECT v AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) d",
										"SELECT d.s LIKE 'a' FROM (SELECT p AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) d",
										"SELECT d.s FROM (SELECT v AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) d ORDER BY d.s",
										"SELECT d.s FROM (SELECT p AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) d GROUP BY d.s",
										"SELECT DISTINCT d.s FROM (SELECT p AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) d",
									} {
										err := queryExpectErr(t, badQ)
										require.Contains(t, err.Error(), "Illegal mix of collations", badQ)
									}

									// Pure UNION ALL projection and explicit outer COLLATE override still work.
									require.Equal(t, []int{2, 2}, queryIntTupleT(t,
										"SELECT COUNT(*), SUM(d.s COLLATE utf8mb4_0900_ai_ci = 'a') FROM (SELECT p AS s FROM r27_ai UNION ALL SELECT u FROM r27_ai) d", 2))
								})

								// 5. Invariant 5 (Astra R28-M1): Deeply nested LOWER chains preserve UCA & weak-binary validation.
								t.Run("Inv5_deep_nested_lower_chains", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									wrapLower := func(inner string, depth int) string {
										var sb strings.Builder
										for range depth {
											sb.WriteString("LOWER(")
										}
										sb.WriteString(inner)
										for range depth {
											sb.WriteByte(')')
										}
										return sb.String()
									}
									require.Equal(t, []int{1, 1}, queryIntTupleT(t,
										"SELECT "+wrapLower("v", 32)+" = 'A', "+
											wrapLower("CONCAT(t.p, z.x)", 32)+" = 'AA' "+
											"FROM r27_ai CROSS JOIN (SELECT p FROM r27_ai) t CROSS JOIN (SELECT 0x61 AS x) z", 2))
									badDeepErr := queryExpectErr(t,
										"SELECT "+wrapLower("CONCAT(t.p, z.x)", 32)+" LIKE '__' "+
											"FROM (SELECT p FROM r27_ai) t CROSS JOIN (SELECT 0xff AS x) z")
									require.Contains(t, badDeepErr.Error(), "Cannot convert string")
								})

								t.Run("R31_pending_binary_consumption_wire", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									exec("CREATE TABLE r31_t (id INT PRIMARY KEY, x VARCHAR(12), v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(12) COLLATE utf8mb4_unicode_ci, k VARBINARY(12))")
									exec("INSERT INTO r31_t VALUES (1,'a','a','a',0xff)")
									const source = " FROM r31_t CROSS JOIN (SELECT 0xff AS y) d"
									const projected = " FROM (SELECT id, CONCAT(x,d.y) AS s" + source + ") z"
									for _, tc := range []struct{ name, query string }{
										{"resolved_none", "SELECT CONCAT(v,u,d.y) LIKE ('___' COLLATE utf8mb4_0900_ai_ci)" + source},
										{"direct_control", "SELECT ('AA' COLLATE utf8mb4_0900_ai_ci) = CONCAT(x,d.y)" + source},
										{"derived_like", "SELECT z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci)" + projected},
										{"derived_equal", "SELECT ('AA' COLLATE utf8mb4_0900_ai_ci) = z.s" + projected},
										{"cte", "WITH z AS (SELECT CONCAT_WS('',x,d.y) AS s" + source + ") SELECT s LIKE ('__' COLLATE utf8mb4_0900_ai_ci) FROM z"},
										{"scalar", "SELECT ('AA' COLLATE utf8mb4_0900_ai_ci) = (SELECT CONCAT(x,d.y)" + source + " WHERE id=1)"},
										{"if_taken", "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT IF(id=2,x,d.y) AS s" + source + ") z"},
										{"case", "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CASE WHEN id=2 THEN x ELSE d.y END AS s" + source + ") z"},
										{"lower_consumer", "SELECT LOWER(z.s) LIKE ('__' COLLATE utf8mb4_0900_ai_ci)" + projected},
										{"lower_producer", "SELECT z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CONCAT(LOWER(x),d.y) AS s" + source + ") z"},
										{"physical_key", "SELECT DISTINCT z.s COLLATE utf8mb4_0900_ai_ci" + projected},
									} {
										t.Run(tc.name, func(t *testing.T) {
											err := queryExpectErr(t, tc.query)
											var mysqlErr *mysql.MySQLError
											require.ErrorAs(t, err, &mysqlErr)
											require.Equal(t, uint16(3854), mysqlErr.Number, tc.query)
										})
									}
									t.Run("controls", func(t *testing.T) {
										for _, q := range []string{
											"SELECT CONCAT(v,u,d.y) LIKE ('___' COLLATE utf8mb4_0900_ai_ci)" + strings.ReplaceAll(source, "0xff", "0x61"),
											"SELECT z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci)" + strings.ReplaceAll(projected, "0xff", "0x61"),
											"SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT IF(id=1,x,d.y) AS s" + source + ") z",
											"SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CASE WHEN id=1 THEN x ELSE d.y END AS s" + source + ") z",
										} {
											require.Equal(t, []int{1}, queryIntTupleT(t, q, 1), q)
										}
										var nullResult sql.NullInt64
										require.NoError(t, conn.QueryRowContext(ctx, "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CASE WHEN id=1 THEN NULL ELSE CONCAT(x,d.y) END AS s"+source+") z").Scan(&nullResult))
										require.False(t, nullResult.Valid)
										var raw string
										var result int
										require.NoError(t, conn.QueryRowContext(ctx, "SELECT HEX(z.s), IF(z.id=2,z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci),1)"+projected).Scan(&raw, &result))
										require.Equal(t, "61FF", raw)
										require.Equal(t, 1, result)
										require.Equal(t, []int{0}, queryIntTupleT(t, "SELECT v = k FROM r31_t", 1))
										bad := queryExpectErr(t, "SELECT CONCAT(v COLLATE utf8mb4_0900_ai_ci,u COLLATE utf8mb4_unicode_ci,d.y) LIKE ('___' COLLATE utf8mb4_0900_ai_ci)"+source)
										var mysqlErr *mysql.MySQLError
										require.ErrorAs(t, bad, &mysqlErr)
										require.Equal(t, uint16(1267), mysqlErr.Number)
									})
								})

								t.Run("R32_explicit_collation_consumption_wire", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									exec("CREATE TABLE r32_t (id INT PRIMARY KEY, x VARCHAR(12), v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci)")
									exec("INSERT INTO r32_t VALUES (1,'a','a'),(2,'é','a')")
									exec("SET @r32_text = 'a' COLLATE utf8mb4_general_ci")
									const source = " FROM r32_t CROSS JOIN (SELECT 0xff AS y) d WHERE id=1"
									const set = "SELECT CONCAT(x,d.y) AS s" + source + " UNION ALL SELECT x FROM r32_t"
									for _, tc := range []struct{ name, query string }{
										{"union_order", set + " ORDER BY s COLLATE utf8mb4_0900_ai_ci"},
										{"union_order_like", set + " ORDER BY (s COLLATE utf8mb4_0900_ai_ci) LIKE '__'"},
										{"derived_equal", "SELECT (d.y COLLATE utf8mb4_0900_ai_ci) = 'a'" + source},
										{"derived_like", "SELECT (d.y COLLATE utf8mb4_0900_ai_ci) LIKE '_'" + source},
										{"derived_concat", "SELECT CONCAT(v,d.y COLLATE utf8mb4_0900_ai_ci)" + source},
										{"scalar_equal", "SELECT ((SELECT 0xff) COLLATE utf8mb4_0900_ai_ci) = 'a'"},
										{"user_var_pass2", "SELECT LENGTH(z.s COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CONCAT(@r32_text,d.y) AS s" + source + ") z"},
										{"invalid_long", "SELECT LENGTH(z.s COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CONCAT(REPEAT(x,65535),d.y) AS s" + source + ") z"},
									} {
										t.Run(tc.name, func(t *testing.T) {
											err := queryExpectErr(t, tc.query)
											var mysqlErr *mysql.MySQLError
											require.ErrorAs(t, err, &mysqlErr)
											require.Equal(t, uint16(3854), mysqlErr.Number, tc.query)
										})
									}
									for _, tc := range []struct {
										name, expression string
										id               int
										want             string
									}{
										{"ascii_65534", "CONCAT(REPEAT(x,65533),d.y)", 1, strings.Repeat("a", 65533) + "b"},
										{"ascii_65535", "CONCAT(REPEAT(x,65534),d.y)", 1, strings.Repeat("a", 65534) + "b"},
										{"ascii_65536", "CONCAT(REPEAT(x,65535),d.y)", 1, strings.Repeat("a", 65535) + "b"},
										{"utf8_65534", "CONCAT(REPEAT(x,32766),d.y,'c')", 2, strings.Repeat("é", 32766) + "bc"},
										{"utf8_65535", "CONCAT(REPEAT(x,32767),d.y)", 2, strings.Repeat("é", 32767) + "b"},
										{"utf8_65536", "CONCAT(REPEAT(x,32767),d.y,'c')", 2, strings.Repeat("é", 32767) + "bc"},
										{"utf8_over_rune_limit", "CONCAT(REPEAT(x,32767),REPEAT(x,32767),x,x,d.y)", 2, strings.Repeat("é", 65536) + "b"},
									} {
										for _, collation := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
											t.Run(tc.name+"/"+collation, func(t *testing.T) {
												q := fmt.Sprintf("SELECT LENGTH(z.s), LENGTH(z.s COLLATE %s), z.s COLLATE %s FROM (SELECT %s AS s FROM r32_t CROSS JOIN (SELECT 0x62 AS y) d WHERE id=%d) z", collation, collation, tc.expression, tc.id)
												var rawLen, convertedLen int
												var converted string
												require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&rawLen, &convertedLen, &converted), q)
												require.Equal(t, len(tc.want), rawLen)
												require.Equal(t, rawLen, convertedLen)
												require.True(t, converted == tc.want, "validated text content changed")
											})
										}
									}
									t.Run("long_key", func(t *testing.T) {
										for _, collation := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
											q := "SELECT (z.s COLLATE " + collation + ") = z.other FROM (SELECT CONCAT(REPEAT(x,65535),d.y) AS s, CONCAT(REPEAT(x,65535),'c') AS other FROM r32_t CROSS JOIN (SELECT 0x62 AS y) d WHERE id=1) z"
											require.Equal(t, 0, queryInt(q), q)
											q = strings.Replace(q, "z.other FROM", "z.s FROM", 1)
											require.Equal(t, 1, queryInt(q), q)
										}
									})
									t.Run("null_and_lazy", func(t *testing.T) {
										for _, q := range []string{
											"SELECT LENGTH(z.s COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CASE WHEN id=1 THEN NULL ELSE CONCAT(x,d.y) END AS s" + source + ") z",
											"SELECT IF(z.id=2,LENGTH(z.s COLLATE utf8mb4_0900_ai_ci),NULL) FROM (SELECT id,CONCAT(x,d.y) AS s" + source + ") z",
										} {
											var result sql.NullInt64
											require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&result), q)
											require.False(t, result.Valid, q)
										}
									})
								})

								// R30 / C18: Dual-review surgical closures (slotMemo user-var, Pass-1/2 set-op cache, hasBinary, legacy drill-down).
								t.Run("R30_dual_review_closure_wire", func(t *testing.T) {
									exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
									exec(`CREATE TABLE r30_g (
										id INT PRIMARY KEY,
										g VARCHAR(12) COLLATE utf8mb4_general_ci
									) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci`)
									exec("INSERT INTO r30_g VALUES (1, 'a')")
									exec("CREATE TABLE r30_k (id INT PRIMARY KEY, k VARBINARY(12))")
									exec("INSERT INTO r30_k VALUES (1, 0xff), (2, 0x61)")
									exec("CREATE TABLE r30_plain (id INT PRIMARY KEY, x VARCHAR(12))")
									exec("INSERT INTO r30_plain VALUES (1, 'a')")

									// Fix 1: slotMemo preserves hasUserVar across shared derived columns.
									t.Run("Fix1_slotMemo_user_var_propagation", func(t *testing.T) {
										exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
										exec("SET @r30_g = 'A' COLLATE utf8mb4_general_ci")
										mixErr := queryExpectErr(t,
											"SELECT CONCAT(d2.c1, d2.c2), v LIKE d2.c2, v = d2.c2 "+
												"FROM r27_ai CROSS JOIN (SELECT d1.s AS c1, d1.s AS c2 FROM (SELECT @r30_g AS s UNION ALL SELECT '') d1) d2")
										require.Contains(t, mixErr.Error(), "Illegal mix of collations")

										exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
										exec("SET @r30_b = 'a'")
										rows, qErr := conn.QueryContext(ctx,
											"SELECT CONCAT(d2.c1, d2.c2), v LIKE d2.c2, v = d2.c2 "+
												"FROM r27_ai CROSS JOIN (SELECT d1.s AS c1, d1.s AS c2 FROM (SELECT CONCAT(@r30_b, '') AS s) d1) d2")
										require.NoError(t, qErr)
										defer rows.Close()
										require.True(t, rows.Next())
										var concatOut string
										var likeRes, eqRes int
										require.NoError(t, rows.Scan(&concatOut, &likeRes, &eqRes))
										require.Equal(t, "aa", concatOut)
										require.Equal(t, 0, likeRes)
										require.Equal(t, 0, eqRes)
										require.False(t, rows.Next())
										require.NoError(t, rows.Err())
									})

									// Fix 2: Separate Pass-1 vs Pass-2 set-op cache (column-order independent).
									t.Run("Fix2_separate_pass1_pass2_set_op_cache", func(t *testing.T) {
										exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
										exec("SET @r30_g = 'A' COLLATE utf8mb4_general_ci")

										require.Equal(t, []int{0, 1}, queryIntTupleT(t,
											"SELECT d.s LIKE 'a', g LIKE d.s "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))
										require.Equal(t, []int{1, 0}, queryIntTupleT(t,
											"SELECT g LIKE d.s, d.s LIKE 'a' "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))

										require.Equal(t, []int{0, 1}, queryIntTupleT(t,
											"SELECT d.s = 'a', g = d.s "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))
										require.Equal(t, []int{1, 0}, queryIntTupleT(t,
											"SELECT g = d.s, d.s = 'a' "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))

										require.Equal(t, []int{0, 1}, queryIntTupleT(t,
											"SELECT d.s IN ('a', 'z'), g IN (d.s, 'z') "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))
										require.Equal(t, []int{1, 0}, queryIntTupleT(t,
											"SELECT g IN (d.s, 'z'), d.s IN ('a', 'z') "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))

										require.Equal(t, []int{0, 1}, queryIntTupleT(t,
											"SELECT d.s BETWEEN 'a' AND 'a', g BETWEEN d.s AND d.s "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))
										require.Equal(t, []int{1, 0}, queryIntTupleT(t,
											"SELECT g BETWEEN d.s AND d.s, d.s BETWEEN 'a' AND 'a' "+
												"FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d "+
												"ORDER BY d.s DESC LIMIT 1", 2))

										// Direct UNION ALL ORDER BY hits Node_UNION_ALL via distinct ColRef clones:
										// Pass-2 general_ci in key 1 must never poison uncollated s = 'a' / s LIKE 'a' in key 2.
										for _, q := range []string{
											"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
												"ORDER BY (s = ('a' COLLATE utf8mb4_general_ci)) DESC, (s = 'a') DESC, id ASC",
											"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
												"ORDER BY (s = 'a') DESC, (s = ('a' COLLATE utf8mb4_general_ci)) DESC, id ASC",
											"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
												"ORDER BY (s LIKE ('a' COLLATE utf8mb4_general_ci)) DESC, (s LIKE 'a') DESC, id ASC",
											"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
												"ORDER BY (s LIKE 'a') DESC, (s LIKE ('a' COLLATE utf8mb4_general_ci)) DESC, id ASC",
										} {
											func() {
												rows, qErr := conn.QueryContext(ctx, q)
												require.NoError(t, qErr, q)
												defer rows.Close()
												var ids []int
												for rows.Next() {
													var id int
													var s string
													require.NoError(t, rows.Scan(&id, &s), q)
													ids = append(ids, id)
												}
												require.NoError(t, rows.Err(), q)
												require.Equal(t, []int{2, 1}, ids, q)
											}()
										}
									})

									// Fix 3: Complete hasBinary propagation on VARBINARY columns under explicit rank-0 COLLATE.
									t.Run("Fix3_complete_hasBinary_propagation", func(t *testing.T) {
										exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")

										err1 := queryExpectErr(t,
											"SELECT CONCAT('A' COLLATE utf8mb4_0900_ai_ci, k) = 'Aa' FROM r30_k WHERE id = 1")
										require.Contains(t, err1.Error(), "Cannot convert string")
										require.Equal(t, []int{1}, queryIntTupleT(t,
											"SELECT CONCAT('A' COLLATE utf8mb4_0900_ai_ci, k) = 'Aa' FROM r30_k WHERE id = 2", 1))

										err2 := queryExpectErr(t,
											"SELECT CASE WHEN id = 1 THEN k ELSE 'a' COLLATE utf8mb4_0900_ai_ci END FROM r30_k WHERE id = 1")
										require.Contains(t, err2.Error(), "Cannot convert string")

										// CASE with explicit rank-0 collation returns VARCHAR (not VARBINARY) and stays lazy on untaken 0xff arm.
										for _, q := range []string{
											"SELECT CASE WHEN id = 2 THEN 'a' COLLATE utf8mb4_0900_ai_ci ELSE k END FROM r30_k WHERE id = 2",
											"SELECT CASE WHEN id = 1 THEN 'a' COLLATE utf8mb4_0900_ai_ci ELSE k END FROM r30_k WHERE id = 1",
										} {
											func() {
												rows, qErr := conn.QueryContext(ctx, q)
												require.NoError(t, qErr, q)
												defer rows.Close()
												colTypes, ctErr := rows.ColumnTypes()
												require.NoError(t, ctErr, q)
												require.Len(t, colTypes, 1)
												require.Equal(t, "VARCHAR", strings.ToUpper(colTypes[0].DatabaseTypeName()), q)
												require.True(t, rows.Next(), q)
												var val string
												require.NoError(t, rows.Scan(&val), q)
												require.Equal(t, "a", val, q)
												require.False(t, rows.Next(), q)
												require.NoError(t, rows.Err(), q)
											}()
										}

										// Rank-0 explicit COLLATE wrapping CONCAT(x, 0xff) validates weak binary arm.
										err3 := queryExpectErr(t,
											"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = (CONCAT(x, d.y) COLLATE utf8mb4_0900_ai_ci) "+
												"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d")
										require.Contains(t, err3.Error(), "Cannot convert string")

										// Equal-rank implicit 0900_ai_ci column + VARBINARY k keeps binary winning.
										require.Equal(t, []int{0}, queryIntTupleT(t,
											"SELECT v = k FROM r27_ai CROSS JOIN r30_k WHERE r30_k.id = 2", 1))
									})

									// Fix 4: Drill into rank-2 EnumCollationLegacy functions under explicit rank-0 COLLATE.
									t.Run("Fix4_drill_legacy_func_under_explicit_rank0", func(t *testing.T) {
										exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")

										err1 := queryExpectErr(t,
											"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = CONCAT(x, d.y) "+
												"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d")
										require.Contains(t, err1.Error(), "Cannot convert string")

										err2 := queryExpectErr(t,
											"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = IF(id = 2, x, d.y) "+
												"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d")
										require.Contains(t, err2.Error(), "Cannot convert string")

										// Lazy untaken 0xff arm & valid 0x61 controls succeed cleanly.
										require.Equal(t, []int{1, 1, 1}, queryIntTupleT(t,
											"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = IF(id = 1, x, d_bad.y), "+
												"('A' COLLATE utf8mb4_0900_ai_ci) = IF(id = 2, x, d_ok.y), "+
												"('AA' COLLATE utf8mb4_0900_ai_ci) = CONCAT(x, d_ok.y) "+
												"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d_bad CROSS JOIN (SELECT 0x61 AS y) d_ok", 3))
									})
								})
							})
						})
					})
				})
			})
		})
	})
}

func TestCollationU0000R33LosslessWire(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		queryInt := func(t *testing.T, q string) int {
			t.Helper()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&n), q)
			return n
		}
		expectCode := func(t *testing.T, q string, code uint16) {
			t.Helper()
			var dummy any
			err := conn.QueryRowContext(ctx, q).Scan(&dummy)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr, q)
			require.Equal(t, code, mysqlErr.Number, q)
		}
		exec(t, "CREATE DATABASE r33_lossless")
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP DATABASE r33_lossless")
			require.NoError(t, err)
		}()
		exec(t, "USE r33_lossless")
		exec(t, "SET NAMES utf8mb4 COLLATE utf8mb4_bin")
		longB := strings.Repeat("a", 65535) + "b"
		for i, coll := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
			table := fmt.Sprintf("lob%d", i)
			from := " FROM " + table
			exec(t, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, a LONGTEXT COLLATE %s, b MEDIUMTEXT COLLATE %s, t LONGTEXT, x VARCHAR(12), k LONGBLOB)", table, coll, coll))
			exec(t, "INSERT INTO "+table+" VALUES (1, CONCAT(REPEAT('a',65535),'c'), CONCAT(REPEAT('a',65535),'b'), CONCAT(REPEAT('a',65535),'c'), 'a', CONCAT(REPEAT('a',65535),'b')), (2, CONCAT(REPEAT('a',65535),'b'), CONCAT(REPEAT('a',65535),'c'), CONCAT(REPEAT('a',65535),'b'), 'a', CONCAT(REPEAT('a',65535),0xff))")
			t.Run(coll+"/predicates", func(t *testing.T) {
				var la, lb, eq, lt int
				q := "SELECT LENGTH(a), LENGTH(b), (a COLLATE " + coll + ") = b, (a COLLATE " + coll + ") < b" + from + " WHERE id=2"
				require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&la, &lb, &eq, &lt))
				require.Equal(t, []int{65536, 65536, 0, 1}, []int{la, lb, eq, lt})
			})
			for _, tc := range []struct {
				name, query string
				want        int
			}{
				{"group", "SELECT COUNT(*) FROM (SELECT COUNT(*)" + from + " GROUP BY a) z", 2},
				{"distinct", "SELECT COUNT(*) FROM (SELECT DISTINCT a" + from + ") z", 2},
				{"like", "SELECT a LIKE b" + from + " WHERE id=2", 0},
				{"like_positive", "SELECT a LIKE a" + from + " WHERE id=2", 1},
				{"in", "SELECT a IN (b, x COLLATE " + coll + ")" + from + " WHERE id=2", 0},
				{"between", "SELECT a BETWEEN b AND b" + from + " WHERE id=2", 0},
				{"blob_length", "SELECT LENGTH(k COLLATE " + coll + ")" + from + " WHERE id=1", 65536},
			} {
				t.Run(coll+"/"+tc.name, func(t *testing.T) {
					require.Equal(t, tc.want, queryInt(t, tc.query), tc.query)
				})
			}
			t.Run(coll+"/order", func(t *testing.T) {
				require.Equal(t, 2, queryInt(t, "SELECT id"+from+" ORDER BY a ASC, id ASC LIMIT 1"))
			})
			t.Run(coll+"/blob_content", func(t *testing.T) {
				var got string
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT k COLLATE "+coll+from+" WHERE id=1").Scan(&got))
				require.True(t, longB == got, "collated blob content changed")
			})
			t.Run(coll+"/blob_invalid", func(t *testing.T) {
				expectCode(t, "SELECT LENGTH(k COLLATE "+coll+")"+from+" WHERE id=2", 3854)
			})
			derived := " FROM (SELECT COALESCE(t,CONCAT(x,d.y)) AS s" + from + " CROSS JOIN (SELECT 0x62 AS y) d WHERE id=2) z"
			q := "SELECT z.s AS raw, z.s COLLATE utf8mb4_unicode_ci AS validated" + derived
			t.Run(coll+"/metadata", func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, q)
				require.NoError(t, err)
				defer rows.Close()
				ct, err := rows.ColumnTypes()
				require.NoError(t, err)
				require.Len(t, ct, 2)
				require.Equal(t, ct[0].DatabaseTypeName(), ct[1].DatabaseTypeName())
				require.True(t, rows.Next())
				var raw, validated string
				require.NoError(t, rows.Scan(&raw, &validated))
				require.True(t, raw == longB && validated == raw, "TEXT values changed")
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
				require.NoError(t, rows.Close())
			})
			t.Run(coll+"/ctas", func(t *testing.T) {
				ctas := table + "_ctas"
				exec(t, "CREATE TABLE "+ctas+" AS "+q)
				require.Equal(t, 1, queryInt(t, "SELECT COUNT(*) FROM information_schema.columns a JOIN information_schema.columns b ON a.table_schema=b.table_schema AND a.table_name=b.table_name AND a.data_type=b.data_type WHERE a.table_schema='r33_lossless' AND a.table_name='"+ctas+"' AND a.column_name='raw' AND b.column_name='validated' AND a.data_type LIKE '%text'"))
			})
		}
		for _, coll := range []string{"utf8mb4_general_ci", "utf8mb4_bin"} {
			t.Run(coll+"/validated_text_distinct", func(t *testing.T) {
				q := "SELECT COUNT(*) FROM (SELECT DISTINCT z.s COLLATE " + coll + " FROM (SELECT COALESCE(t,CONCAT(x,d.y)) AS s FROM lob0 CROSS JOIN (SELECT 0x62 AS y) d) z) n"
				require.Equal(t, 2, queryInt(t, q), q)
			})
		}
		exec(t, "CREATE TABLE regexp_unicode (id INT PRIMARY KEY, s VARCHAR(24) COLLATE utf8mb4_unicode_ci, p VARCHAR(12) COLLATE utf8mb4_unicode_ci)")
		exec(t, "INSERT INTO regexp_unicode VALUES (1,'Abc abc','abc')")
		for _, tc := range []struct{ name, subject, pattern string }{
			{"column_pattern", "'Abc abc'", "p COLLATE utf8mb4_unicode_ci"},
			{"both_explicit", "s COLLATE utf8mb4_unicode_ci", "p COLLATE utf8mb4_unicode_ci"},
			{"literal_pattern", "s", "'abc' COLLATE utf8mb4_unicode_ci"},
		} {
			t.Run("regexp/"+tc.name, func(t *testing.T) {
				var sub, rep string
				q := fmt.Sprintf("SELECT REGEXP_SUBSTR(%s,%s,1,1,'u'), REGEXP_REPLACE(%s,%s,'X',1,0,'u') FROM regexp_unicode", tc.subject, tc.pattern, tc.subject, tc.pattern)
				require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&sub, &rep), q)
				require.Equal(t, "Abc", sub)
				require.Equal(t, "X X", rep)
			})
		}
		t.Run("regexp/explicit_conflict", func(t *testing.T) {
			expectCode(t, "SELECT REGEXP_SUBSTR(s COLLATE utf8mb4_general_ci,p COLLATE utf8mb4_unicode_ci,1,1,'u') FROM regexp_unicode", 1267)
			expectCode(t, "SELECT REGEXP_REPLACE(s COLLATE utf8mb4_general_ci,p COLLATE utf8mb4_unicode_ci,'X',1,0,'u') FROM regexp_unicode", 1267)
		})
	})
}

func TestCollationU0000R35BinaryWidenWire(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("CREATE DATABASE r35_widen")
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP DATABASE r35_widen")
			require.NoError(t, err)
		}()
		exec("USE r35_widen")
		exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
		exec("CREATE TABLE t (id INT PRIMARY KEY, a VARBINARY(12), CONSTRAINT ck CHECK (a BETWEEN 'a' AND 'z' COLLATE utf8mb4_general_ci))")
		exec("INSERT INTO t VALUES (1, 'b')")
		exec("ALTER TABLE t ALGORITHM=COPY, MODIFY COLUMN a VARBINARY(20)")
		exec("INSERT INTO t VALUES (2, 'bbbbbbbbbbbbbbbbbbbb')")
		var count, width int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*), MAX(LENGTH(a)) FROM t").Scan(&count, &width))
		require.Equal(t, 2, count)
		require.Equal(t, 20, width)
		_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (3, 'zz')")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t").Scan(&count))
		require.Equal(t, 2, count)
	})
}

func TestCollationU0000R36CharacterWidenWire(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("CREATE DATABASE r36_widen")
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP DATABASE r36_widen")
			require.NoError(t, err)
		}()
		exec("USE r36_widen")
		exec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
		exec("CREATE TABLE t (id INT PRIMARY KEY, a VARBINARY(12), CONSTRAINT ck CHECK (IF(id>0,a,1) BETWEEN 'a' AND 'z' COLLATE utf8mb4_general_ci))")
		exec("INSERT INTO t VALUES (1, 'b')")
		exec("ALTER TABLE t ALGORITHM=COPY, MODIFY COLUMN a VARBINARY(20)")
		exec("INSERT INTO t VALUES (2, 'bbbbbbbbbbbbbbbbbbbb')")
		var count, width int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*), MAX(LENGTH(a)) FROM t").Scan(&count, &width))
		require.Equal(t, 2, count)
		require.Equal(t, 20, width)
		_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (3, 'zz')")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t").Scan(&count))
		require.Equal(t, 2, count)
	})
}
