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

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func testDigestTokens(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	storage, isNull, err := prepareDigestStorage(ctx, sql, sqlMode, maxDigestLength)
	if err != nil || isNull {
		return "", isNull, err
	}
	return string(storage.data), false, nil
}

func TestComputeStatementDigestText(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name      string
		sql       string
		sqlMode   string
		maxLen    int
		wantText  string
		wantNull  bool
		wantError bool
	}{
		{
			name:     "basic select with literals and mixed case ident",
			sql:      "select a, MyCol from myTbl where id = 123 and name = 'alice'",
			maxLen:   1024,
			wantText: "SELECT `a` , `MyCol` FROM `myTbl` WHERE `id` = ? AND NAME = ?",
		},
		{
			name:     "trailing single semicolon stripped",
			sql:      "SELECT 1;",
			maxLen:   1024,
			wantText: "SELECT ?",
		},
		{
			name:     "null value normalized while true false preserved as keywords",
			sql:      "SELECT null, true, false, 1",
			maxLen:   1024,
			wantText: "SELECT ? , TRUE , FALSE , ?",
		},
		{
			name:     "null preserved in IS NULL, IS NOT NULL, and DDL attributes",
			sql:      "SELECT NULL IS NULL, NULL IS NOT NULL, 1 IS /* drop */ NULL, a = NULL, b IN (NULL, 1), NOT NULL",
			maxLen:   1024,
			wantText: "SELECT ? IS NULL , ? IS NOT NULL , ? IS NULL , `a` = ? , `b` IN (...) , NOT ?",
		},
		{
			name:     "ddl null and on delete set null preserved",
			sql:      "CREATE TABLE t (a INT NOT NULL, b INT NULL, c INT DEFAULT NULL, FOREIGN KEY (b) REFERENCES p(id) ON DELETE SET NULL)",
			maxLen:   1024,
			wantText: "CREATE TABLE `t` ( `a` INT NOT NULL , `b` INT NULL , `c` INT DEFAULT ? , FOREIGN KEY ( `b` ) REFERENCES `p` ( `id` ) ON DELETE SET NULL )",
		},
		{
			name:     "ddl default paren null normalized",
			sql:      "CREATE TABLE t (a INT DEFAULT (NULL))",
			maxLen:   1024,
			wantText: "CREATE TABLE `t` ( `a` INT DEFAULT (?) )",
		},
		{
			name:     "alter table top-level null preserved",
			sql:      "ALTER TABLE t ADD COLUMN a INT NULL, MODIFY COLUMN b INT NOT NULL, CHANGE COLUMN c d INT NOT NULL",
			maxLen:   1024,
			wantText: "ALTER TABLE `t` ADD COLUMN `a` INT NULL , MODIFY COLUMN `b` INT NOT NULL , CHANGE COLUMN `c` `d` INT NOT NULL",
		},
		{
			name:     "alter table expression sub-paren null normalized",
			sql:      "ALTER TABLE t MODIFY COLUMN a INT DEFAULT (1 + NULL), ADD CHECK (a + NULL > 0), MODIFY COLUMN b INT DEFAULT (CASE WHEN x THEN NULL ELSE 1 END)",
			maxLen:   1024,
			wantText: "ALTER TABLE `t` MODIFY COLUMN `a` INT DEFAULT ( ? + ? ) , ADD CHECK ( `a` + ? > ? ) , MODIFY COLUMN `b` INT DEFAULT ( CASE WHEN `x` THEN ? ELSE ? END )",
		},
		{
			name:     "non-reserved keyword column keeps binary minus",
			sql:      "SELECT status - 1 FROM t",
			maxLen:   1024,
			wantText: "SELECT STATUS - ? FROM `t`",
		},
		{
			name:     "unary sign folded with numeric literal while binary minus preserved",
			sql:      "SELECT -1, +2.5, a - 1",
			maxLen:   1024,
			wantText: "SELECT ?, ... , `a` - ?",
		},
		{
			name:     "hex bit charset introducer and quoted question mark",
			sql:      "SELECT 0x1a2b, X'ff', 0b101, B'10', _utf8mb4 'hi', '?'",
			maxLen:   1024,
			wantText: "SELECT ?, ... , (_charset) ?, ...",
		},
		{
			name:     "in list collapsed when multiple literals",
			sql:      "SELECT * FROM t WHERE a IN (1, 2, 3, 4)",
			maxLen:   1024,
			wantText: "SELECT * FROM `t` WHERE `a` IN (...)",
		},
		{
			name:     "in list with single item collapsed",
			sql:      "SELECT * FROM t WHERE a IN (1)",
			maxLen:   1024,
			wantText: "SELECT * FROM `t` WHERE `a` IN (...)",
		},
		{
			name:     "select literal list reduced",
			sql:      "SELECT 1, 2",
			maxLen:   1024,
			wantText: "SELECT ?, ...",
		},
		{
			name:     "values multi-row collapsed",
			sql:      "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y'), (3, 'z')",
			maxLen:   1024,
			wantText: "INSERT INTO `t` ( `a` , `b` ) VALUES (...) /* , ... */",
		},
		{
			name:     "values heterogeneous tuples not collapsed",
			sql:      "INSERT INTO t (a, b) VALUES (1, 2), (3, a + 4)",
			maxLen:   1024,
			wantText: "INSERT INTO `t` ( `a` , `b` ) VALUES (...) , ( ? , `a` + ? )",
		},
		{
			name:     "scalar VALUES() inside function args not collapsed",
			sql:      "INSERT INTO t VALUES (1, 2) ON DUPLICATE KEY UPDATE a = COALESCE(VALUES(a), (b + 1)), b = IF(VALUES(b), (1), (2))",
			maxLen:   1024,
			wantText: "INSERT INTO `t` VALUES (...) ON DUPLICATE KEY UPDATE `a` = COALESCE ( VALUES ( `a` ) , ( `b` + ? ) ) , `b` = IF ( VALUES ( `b` ) , (?) /* , ... */ )",
		},
		{
			name:     "in list with column not collapsed",
			sql:      "SELECT * FROM t WHERE a IN (1, b)",
			maxLen:   1024,
			wantText: "SELECT * FROM `t` WHERE `a` IN ( ? , `b` )",
		},
		{
			name:     "pipes_as_concat sql_mode",
			sql:      "SELECT 'a' || 'b' FROM t",
			sqlMode:  "PIPES_AS_CONCAT",
			maxLen:   1024,
			wantText: "SELECT ? || ? FROM `t`",
		},
		{
			name:     "keyword value expressions keep binary minus",
			sql:      "SELECT CURRENT_DATE - 1, CURRENT_TIMESTAMP - 1, CURRENT_USER = 'root'",
			maxLen:   1024,
			wantText: "SELECT CURRENT_DATE - ? , CURRENT_TIMESTAMP - ? , CURRENT_USER = ?",
		},
		{
			name:     "utf8 multibyte ident not split when exceeding maxLen",
			sql:      "SELECT 'x' AS 中文测试",
			maxLen:   16,
			wantText: "SELECT ? AS",
		},
		{
			name:     "token boundary truncation maxLen 2",
			sql:      "SELECT 1",
			maxLen:   2,
			wantText: "SELECT",
		},
		{
			name:     "comments stripped and optimizer hint retained",
			sql:      "SELECT /*+ NO_RANGE_OPTIMIZATION(t) */ /* plain comment */ a -- line comment\nFROM t # hash comment",
			maxLen:   1024,
			wantText: "SELECT /*+ NO_RANGE_OPTIMIZATION ( `t` ) */ `a` FROM `t`",
		},
		{
			name:     "executable comment expanded",
			sql:      "SELECT /*!50001 DISTINCT */ a FROM t",
			maxLen:   1024,
			wantText: "SELECT DISTINCT `a` FROM `t`",
		},
		{
			name:     "ansi_quotes double quoted identifier",
			sql:      `SELECT "ColA" FROM "TblB"`,
			sqlMode:  "ANSI_QUOTES",
			maxLen:   1024,
			wantText: "SELECT `ColA` FROM `TblB`",
		},
		{
			name:     "default mode double quoted string literal",
			sql:      `SELECT "hello" FROM t`,
			maxLen:   1024,
			wantText: "SELECT ? FROM `t`",
		},
		{
			name:     "qualified keyword after dot treated as identifier",
			sql:      "SELECT t.select FROM t",
			maxLen:   1024,
			wantText: "SELECT `t` . `select` FROM `t`",
		},
		{
			name:     "variables and operators",
			sql:      "SELECT @u, @@max_digest_length, a <=> b, a != b, a <> b, a << 1, a >> 1",
			maxLen:   1024,
			wantText: "SELECT @? , @@`max_digest_length` , `a` <=> `b` , `a` != `b` , `a` != `b` , `a` << ? , `a` >> ?",
		},
		{
			name:     "quoted user variable keeps ident",
			sql:      "SELECT @`u`, @u",
			maxLen:   1024,
			wantText: "SELECT @`u` , @?",
		},
		{
			name:     "charset introducers retained as (_charset)",
			sql:      "SELECT _utf8mb4 'hi', _utf8mb4 x'61', _binary 'hi', _binary x'61'",
			maxLen:   1024,
			wantText: "SELECT (_charset) ? , (_charset) ? , (_charset) ? , (_charset) ?",
		},
		{
			name:     "qualified _utf8mb4 after dot stays identifier",
			sql:      "SELECT t._utf8mb4 'rank' FROM src t",
			maxLen:   1024,
			wantText: "SELECT `t` . `_utf8mb4` ? FROM `src` `t`",
		},
		{
			name:     "hint query block qualifier preserved",
			sql:      "SELECT /*+ QB_NAME(qb) NO_RANGE_OPTIMIZATION(t@qb) */ a FROM t",
			maxLen:   1024,
			wantText: "SELECT /*+ QB_NAME ( `qb` ) NO_RANGE_OPTIMIZATION ( `t`@`qb` ) */ `a` FROM `t`",
		},
		{
			name:     "hint standalone query block reference preserved",
			sql:      "SELECT /*+ BKA(@qb) */ a FROM t",
			maxLen:   1024,
			wantText: "SELECT /*+ BKA ( @`qb` ) */ `a` FROM `t`",
		},
		{
			name:     "unary sign reduced after DEFAULT keyword",
			sql:      "CREATE TABLE t (a INT DEFAULT -1, b INT DEFAULT +2)",
			maxLen:   1024,
			wantText: "CREATE TABLE `t` ( `a` INT DEFAULT ? , `b` INT DEFAULT ? )",
		},
		{
			name:     "alter table set default unary sign reduced",
			sql:      "ALTER TABLE t ALTER COLUMN a SET DEFAULT -1",
			maxLen:   1024,
			wantText: "ALTER TABLE `t` ALTER COLUMN `a` SET DEFAULT ?",
		},
		{
			name:     "quoted default column keeps binary minus",
			sql:      "SELECT `default` - 1 FROM t",
			maxLen:   1024,
			wantText: "SELECT `default` - ? FROM `t`",
		},
		{
			name:     "hint keyword-named table and multiple query block qualifiers",
			sql:      "SELECT /*+ QB_NAME(data) NO_RANGE_OPTIMIZATION(status@qb) BKA(t1@qb1, t2@qb2) */ a FROM t",
			maxLen:   1024,
			wantText: "SELECT /*+ QB_NAME ( `data` ) NO_RANGE_OPTIMIZATION ( `status`@`qb` ) BKA ( `t1`@`qb1` , `t2`@`qb2` ) */ `a` FROM `t`",
		},
		{
			name:     "hint backticked ident@qb and spaced ident @qb",
			sql:      "SELECT /*+ NO_RANGE_OPTIMIZATION(`t`@qb) NO_RANGE_OPTIMIZATION(t @qb) */ a FROM t",
			maxLen:   1024,
			wantText: "SELECT /*+ NO_RANGE_OPTIMIZATION ( `t`@`qb` ) NO_RANGE_OPTIMIZATION ( `t` @`qb` ) */ `a` FROM `t`",
		},
		{
			name:     "max_digest_length zero returns null",
			sql:      "SELECT 1",
			maxLen:   0,
			wantNull: true,
		},
		{
			name:     "truncation stops at token boundary within max_digest_length",
			sql:      "SELECT col1, col2, col3 FROM very_long_table_name",
			maxLen:   20,
			wantText: "SELECT `col1` , `col2`",
		},
		{
			name:      "empty input errors",
			sql:       "",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "comment only errors",
			sql:       "-- just a comment",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "semicolon only errors",
			sql:       ";",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "multiple statements error",
			sql:       "SELECT 1; SELECT 2",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "double trailing semicolon errors",
			sql:       "SELECT 1;;",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "syntax error",
			sql:       "SELECT FROM",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "parameter marker question mark rejected",
			sql:       "SELECT ?",
			maxLen:    1024,
			wantError: true,
		},
		{
			name:      "parameter marker in where clause rejected",
			sql:       "SELECT * FROM t WHERE a = ?",
			maxLen:    1024,
			wantError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotText, gotNull, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, tc.maxLen)
			if tc.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantNull, gotNull)
			if !tc.wantNull {
				require.Equal(t, tc.wantText, gotText)
			}
		})
	}
}

func TestComputeStatementDigestEquivalence(t *testing.T) {
	ctx := context.Background()
	h1, _, err := testDigestTokens(ctx, "select a from t where b = 1 and c in (1, 2, 3)", "", 1024)
	require.NoError(t, err)
	h2, _, err := testDigestTokens(ctx, "SELECT a FROM t WHERE b = 999 AND c IN (4, 5, 6, 7, 8);", "", 1024)
	require.NoError(t, err)
	require.Equal(t, h1, h2)
}

func TestComputeStatementDigestMySQLCompatibility(t *testing.T) {
	ctx := context.Background()

	// SELECT NULL IS NULL and SELECT 1 IS NULL must produce identical digests.
	hNullIsNull, _, err := testDigestTokens(ctx, "SELECT NULL IS NULL", "", 1024)
	require.NoError(t, err)
	hOneIsNull, _, err := testDigestTokens(ctx, "SELECT 1 IS NULL", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hNullIsNull, hOneIsNull)

	// SELECT NULL and SELECT 1 must produce identical digests.
	hNull, _, err := testDigestTokens(ctx, "SELECT NULL", "", 1024)
	require.NoError(t, err)
	hOne, _, err := testDigestTokens(ctx, "SELECT 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hNull, hOne)

	// Parameter markers must return a parse error (mapped to 3676 by func_digest).
	_, _, err = testDigestTokens(ctx, "SELECT ?", "", 1024)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseError))

	// Default mode || (OR2_SYM=642) differs from PIPES_AS_CONCAT || (OR_OR_SYM=644).
	hOrDefault, _, err := testDigestTokens(ctx, "SELECT 1 || 0", "", 1024)
	require.NoError(t, err)
	hOrConcat, _, err := testDigestTokens(ctx, "SELECT 1 || 0", "PIPES_AS_CONCAT", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hOrDefault, hOrConcat)

	// Single-column vs multi-column VALUES list collapsing use distinct row-list tokens (1103 vs 1105).
	hSingleCol1, _, err := testDigestTokens(ctx, "INSERT INTO t VALUES (1), (2)", "", 1024)
	require.NoError(t, err)
	hSingleCol2, _, err := testDigestTokens(ctx, "INSERT INTO t VALUES (3), (4), (5)", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hSingleCol1, hSingleCol2)
	hSingleRow, _, err := testDigestTokens(ctx, "INSERT INTO t VALUES (1)", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hSingleRow, hSingleCol1)

	// max_digest_length truncates binary token array deterministically.
	hFull, _, err := testDigestTokens(ctx, "SELECT * FROM mytable WHERE cola = 10 AND colb = 20", "", 1024)
	require.NoError(t, err)
	hShort, _, err := testDigestTokens(ctx, "SELECT * FROM mytable WHERE cola = 10 AND colb = 20", "", 6)
	require.NoError(t, err)
	require.NotEqual(t, hFull, hShort)

	// Cover additional operator/keyword token ID mappings.
	hOps, _, err := testDigestTokens(ctx, "SELECT !0, 1 && 0, 1 || 0, j->'$.a', j->>'$.b' FROM t", "", 1024)
	require.NoError(t, err)
	require.NotEmpty(t, hOps)
	hAssign, _, err := testDigestTokens(ctx, "SET @a := 1", "", 1024)
	require.NoError(t, err)
	require.NotEmpty(t, hAssign)

	// SELECT 1 IN (2) and SELECT 1 IN (2, 3) both reduce to SELECT ? IN (...) with identical hashes.
	tIn1, _, err := ComputeStatementDigestText(ctx, "SELECT 1 IN (2)", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ? IN (...)", tIn1)
	tIn2, _, err := ComputeStatementDigestText(ctx, "SELECT 1 IN (2, 3)", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ? IN (...)", tIn2)
	hIn1, _, err := testDigestTokens(ctx, "SELECT 1 IN (2)", "", 1024)
	require.NoError(t, err)
	hIn2, _, err := testDigestTokens(ctx, "SELECT 1 IN (2, 3)", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hIn1, hIn2)

	// SELECT 1, 2 reduces to SELECT ?, ...
	tList, _, err := ComputeStatementDigestText(ctx, "SELECT 1, 2", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?, ...", tList)

	// CREATE TABLE t (a INT DEFAULT (NULL)) normalizes (NULL) like (1) and produces identical digest.
	tDdlNull, _, err := ComputeStatementDigestText(ctx, "CREATE TABLE t (a INT DEFAULT (NULL))", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE `t` ( `a` INT DEFAULT (?) )", tDdlNull)
	hDdlNull, _, err := testDigestTokens(ctx, "CREATE TABLE t (a INT DEFAULT (NULL))", "", 1024)
	require.NoError(t, err)
	hDdlOne, _, err := testDigestTokens(ctx, "CREATE TABLE t (a INT DEFAULT (1))", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hDdlNull, hDdlOne)

	// Bounded token array stops at token boundary without splitting identifiers:
	// SELECT (2B) + 14 * (ident64(68B) + ','(2B)) = 982 bytes; 15th ident64 (68B) would exceed 1024.
	longIdent := strings.Repeat("a", 64)
	longSQL := "SELECT " + strings.Repeat(longIdent+",", 14) + longIdent
	storage, isNull, err := prepareDigestStorage(ctx, longSQL, "", 1024)
	require.NoError(t, err)
	require.False(t, isNull)
	require.True(t, storage.full)
	require.Equal(t, 982, len(storage.data))
	expectedLongText := strings.TrimSuffix("SELECT "+strings.Repeat("`"+longIdent+"` , ", 14), " ")
	require.Equal(t, expectedLongText, storage.renderText())

	// Optimizer hint parameters and keywords are tokenized, uppercased, and normalized.
	tHint1, _, err := ComputeStatementDigestText(ctx, "SELECT /*+ max_execution_time(1000) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT /*+ MAX_EXECUTION_TIME (?) */ ?", tHint1)
	hHint1, _, err := testDigestTokens(ctx, "SELECT /*+ max_execution_time(1000) */ 1", "", 1024)
	require.NoError(t, err)
	hHint2, _, err := testDigestTokens(ctx, "SELECT /*+ MAX_EXECUTION_TIME(2000) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hHint1, hHint2)

	// SET_VAR with K/M/G suffixed numeric literals and hint keywords like INDEX/MERGE.
	tSetVar, _, err := ComputeStatementDigestText(ctx, "SELECT /*+ set_var(sort_buffer_size = 16M) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT /*+ SET_VAR ( `sort_buffer_size` = ? ) */ ?", tSetVar)
	hSetVar1, _, err := testDigestTokens(ctx, "SELECT /*+ SET_VAR(sort_buffer_size = 16M) */ 1", "", 1024)
	require.NoError(t, err)
	hSetVar2, _, err := testDigestTokens(ctx, "SELECT /*+ set_var(sort_buffer_size = 32k) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hSetVar1, hSetVar2)
	tIdxHint, _, err := ComputeStatementDigestText(ctx, "SELECT /*+ index(t idx1) merge(dt) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT /*+ INDEX ( `t` `idx1` ) MERGE ( `dt` ) */ ?", tIdxHint)

	// Consecutive unary +/- signs before numeric, hex, and bit literals are folded.
	tUnary1, _, err := ComputeStatementDigestText(ctx, "SELECT - - 1, + - + 2.5, a - - 1, a - - - 2 FROM t", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?, ... , `a` - ? , `a` - ? FROM `t`", tUnary1)
	hUnary1, _, err := testDigestTokens(ctx, "SELECT - - 1", "", 1024)
	require.NoError(t, err)
	hUnary2, _, err := testDigestTokens(ctx, "SELECT 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hUnary1, hUnary2)
	tUnaryHexBit, _, err := ComputeStatementDigestText(ctx, "SELECT -0x10, +0b10, a - 0x10, a - 0b10 FROM t", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?, ... , `a` - ? , `a` - ? FROM `t`", tUnaryHexBit)
	hHexUnary, _, err := testDigestTokens(ctx, "SELECT -0x10", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hUnary2, hHexUnary)
	hBitUnary, _, err := testDigestTokens(ctx, "SELECT -0b10", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hUnary2, hBitUnary)
	tUnaryHint, _, err := ComputeStatementDigestText(ctx, "SELECT /*+ MAX_EXECUTION_TIME(1000) */ - - 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT /*+ MAX_EXECUTION_TIME (?) */ ?", tUnaryHint)

	// Ident exceeding uint16 max (65535) must set full=true without overflowing length.
	oversized := newDigestStorage(1024 * 1024)
	oversized.addIdent(mysqlDigestTokIdent, strings.Repeat("x", 70000))
	require.True(t, oversized.full)
	require.Empty(t, oversized.data)

	// Custom fallback token text recording and rendering.
	customStorage := newDigestStorage(1024)
	customTok := uint16(0x8000 | 1)
	customStorage.recordCustomText(customTok, "::")
	customStorage.addToken(customTok)
	require.Equal(t, "::", customStorage.renderText())

	// Charset introducer produces distinct hash from plain string literal.
	hCharset, _, err := testDigestTokens(ctx, "SELECT _utf8mb4 'hi'", "", 1024)
	require.NoError(t, err)
	hPlainStr, _, err := testDigestTokens(ctx, "SELECT 'hi'", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hCharset, hPlainStr)
	hBinaryIntro, _, err := testDigestTokens(ctx, "SELECT _binary 'hi'", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hCharset, hBinaryIntro)

	// Unquoted user variables normalize to @? and share hash; backtick-quoted retains ident.
	hUserU, _, err := testDigestTokens(ctx, "SELECT @u", "", 1024)
	require.NoError(t, err)
	hUserV, _, err := testDigestTokens(ctx, "SELECT @v", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hUserU, hUserV)
	hUserQuoted, _, err := testDigestTokens(ctx, "SELECT @`u`", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hUserU, hUserQuoted)

	// Optimizer hint t@qb emits mysqlDigestTokIdentAt (1107) for t and preserves qb ident.
	hintStorage, _, err := prepareDigestStorage(ctx, "SELECT /*+ QB_NAME(qb) NO_RANGE_OPTIMIZATION(t@qb) */ a FROM t", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT /*+ QB_NAME ( `qb` ) NO_RANGE_OPTIMIZATION ( `t`@`qb` ) */ `a` FROM `t`", hintStorage.renderText())
	foundIdentAt := false
	for _, off := range hintStorage.offsets {
		if off+2 <= len(hintStorage.data) && uint16(hintStorage.data[off])|uint16(hintStorage.data[off+1])<<8 == mysqlDigestTokIdentAt {
			foundIdentAt = true
			break
		}
	}
	require.True(t, foundIdentAt)

	// Unary sign after DEFAULT keyword reduces like positive literal and shares hash.
	hDefNeg, _, err := testDigestTokens(ctx, "CREATE TABLE t (a INT DEFAULT -1)", "", 1024)
	require.NoError(t, err)
	hDefPos, _, err := testDigestTokens(ctx, "CREATE TABLE t (a INT DEFAULT +1)", "", 1024)
	require.NoError(t, err)
	hDefLit, _, err := testDigestTokens(ctx, "CREATE TABLE t (a INT DEFAULT 1)", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hDefLit, hDefNeg)
	require.Equal(t, hDefLit, hDefPos)

	// HIGH_NOT_PRECEDENCE maps NOT to NOT2_SYM (distinct from character '!').
	tHighNot, _, err := ComputeStatementDigestText(ctx, "SELECT NOT 1", "HIGH_NOT_PRECEDENCE", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ! ?", tHighNot)
	hHighNot, _, err := testDigestTokens(ctx, "SELECT NOT 1", "HIGH_NOT_PRECEDENCE", 1024)
	require.NoError(t, err)
	hBang, _, err := testDigestTokens(ctx, "SELECT !1", "HIGH_NOT_PRECEDENCE", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hBang, hHighNot)
	tDefaultNot, _, err := ComputeStatementDigestText(ctx, "SELECT NOT 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT NOT ?", tDefaultNot)
	tHighNotUnary, _, err := ComputeStatementDigestText(ctx, "SELECT NOT -1, a IS NOT NULL, t.not FROM t", "HIGH_NOT_PRECEDENCE", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ! - ? , `a` IS ! NULL , `t` . `not` FROM `t`", tHighNotUnary)
	tBangUnary, _, err := ComputeStatementDigestText(ctx, "SELECT !-1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ! - ?", tBangUnary)
	tDefaultNotUnary, _, err := ComputeStatementDigestText(ctx, "SELECT NOT -1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT NOT ?", tDefaultNotUnary)

	// Scoped system variables preserve scope keyword token and dot before backticked var ident.
	// In SELECT expressions, PERSIST and PERSIST_ONLY are ordinary identifier components, not scope keywords.
	tSysVar, _, err := ComputeStatementDigestText(ctx, "SELECT @@GLOBAL.max_digest_length, @@SESSION.autocommit, @@LOCAL.autocommit, @@PERSIST.max_connections, @@PERSIST_ONLY.max_connections, @@max_digest_length", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@GLOBAL . `max_digest_length` , @@SESSION . `autocommit` , @@LOCAL . `autocommit` , @@`PERSIST` . `max_connections` , @@`PERSIST_ONLY` . `max_connections` , @@`max_digest_length`", tSysVar)
	hSysUpper, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.max_digest_length", "", 1024)
	require.NoError(t, err)
	hSysLower, _, err := testDigestTokens(ctx, "SELECT @@global.max_digest_length", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hSysUpper, hSysLower)
	tSysBacktickVar, _, err := ComputeStatementDigestText(ctx, "SELECT @@global.`max_digest_length`, @@GLOBAL.`a.b`", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@GLOBAL . `max_digest_length` , @@GLOBAL . `a.b`", tSysBacktickVar)
	hSysBacktickVar, _, err := testDigestTokens(ctx, "SELECT @@global.`max_digest_length`", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hSysUpper, hSysBacktickVar)
	tSysQuoted, _, err := ComputeStatementDigestText(ctx, "SELECT @@`GLOBAL.max_digest_length`", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@`GLOBAL.max_digest_length`", tSysQuoted)
	hSysQuoted, _, err := testDigestTokens(ctx, "SELECT @@`GLOBAL.max_digest_length`", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hSysUpper, hSysQuoted)

	// Hint-shaped comments outside valid optimizer hint positions are skipped like ordinary comments.
	tBadHint1, _, err := ComputeStatementDigestText(ctx, "SELECT 1 /*+ MAX_EXECUTION_TIME(1000) */", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?", tBadHint1)
	hBadHint1, _, err := testDigestTokens(ctx, "SELECT 1 /*+ MAX_EXECUTION_TIME(1000) */", "", 1024)
	require.NoError(t, err)
	hPlainOne, _, err := testDigestTokens(ctx, "SELECT 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hPlainOne, hBadHint1)
	tBadHint2, _, err := ComputeStatementDigestText(ctx, "/*+ MAX_EXECUTION_TIME(1000) */ SELECT 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?", tBadHint2)
	tMultiHint, _, err := ComputeStatementDigestText(ctx, "SELECT /*+ MAX_EXECUTION_TIME(1000) */ /*+ NO_RANGE_OPTIMIZATION(t) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT /*+ MAX_EXECUTION_TIME (?) */ ?", tMultiHint)
	tCommentBeforeHint, _, err := ComputeStatementDigestText(ctx, "SELECT /* plain */ /*+ MAX_EXECUTION_TIME(1000) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?", tCommentBeforeHint)
	tLineCommentBeforeHint, _, err := ComputeStatementDigestText(ctx, "SELECT -- c\n/*+ MAX_EXECUTION_TIME(1000) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?", tLineCommentBeforeHint)
	tHashCommentBeforeHint, _, err := ComputeStatementDigestText(ctx, "SELECT # c\n/*+ MAX_EXECUTION_TIME(1000) */ 1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?", tHashCommentBeforeHint)
	tDotSelectHint, _, err := ComputeStatementDigestText(ctx, "SELECT t.select /*+ MAX_EXECUTION_TIME(1000) */ FROM t", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT `t` . `select` FROM `t`", tDotSelectHint)
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{
			sql:  "UPDATE /*+ NO_RANGE_OPTIMIZATION(t) */ t SET a = 1",
			want: "UPDATE /*+ NO_RANGE_OPTIMIZATION ( `t` ) */ `t` SET `a` = ?",
		},
		{
			sql:  "INSERT /*+ SET_VAR(foreign_key_checks=0) */ INTO t VALUES (1)",
			want: "INSERT /*+ SET_VAR ( `foreign_key_checks` = ? ) */ INTO `t` VALUES (?)",
		},
		{
			sql:  "REPLACE /*+ SET_VAR(foreign_key_checks=0) */ INTO t VALUES (1)",
			want: "REPLACE /*+ SET_VAR ( `foreign_key_checks` = ? ) */ INTO `t` VALUES (?)",
		},
		{
			sql:  "DELETE /*+ NO_RANGE_OPTIMIZATION(t) */ FROM t WHERE a = 1",
			want: "DELETE /*+ NO_RANGE_OPTIMIZATION ( `t` ) */ FROM `t` WHERE `a` = ?",
		},
		{
			sql:  "WITH cte AS (SELECT /*+ MAX_EXECUTION_TIME(1000) */ 1) SELECT /*+ QB_NAME(main) */ * FROM cte",
			want: "WITH `cte` AS ( SELECT /*+ MAX_EXECUTION_TIME (?) */ ? ) SELECT /*+ QB_NAME ( `main` ) */ * FROM `cte`",
		},
	} {
		got, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}

	// Built-in function-name keywords not followed by '(' are preserved as identifiers.
	for _, tc := range []struct {
		sql  string
		mode string
		want string
	}{
		{sql: "SELECT count FROM t", want: "SELECT `count` FROM `t`"},
		{sql: "SELECT sum + 1 FROM t", want: "SELECT `sum` + ? FROM `t`"},
		{sql: "SELECT substr FROM t", want: "SELECT `substr` FROM `t`"},
		{sql: "SELECT now FROM t", want: "SELECT `now` FROM `t`"},
		{sql: "SELECT count /* comment */ FROM t", want: "SELECT `count` FROM `t`"},
		{sql: "SELECT count", want: "SELECT `count`"},
		{sql: "SELECT count AS c FROM t", want: "SELECT `count` AS `c` FROM `t`"},
		{sql: "CREATE TABLE t (count INT)", want: "CREATE TABLE `t` ( `count` INT )"},
		{sql: "SELECT count(*) FROM t", want: "SELECT COUNT ( * ) FROM `t`"},
		{sql: "SELECT count (*) FROM t", mode: "IGNORE_SPACE", want: "SELECT COUNT ( * ) FROM `t`"},
		{sql: "SELECT `count` FROM t", mode: "IGNORE_SPACE", want: "SELECT `count` FROM `t`"},
		{sql: "SELECT json_arrayagg FROM t", want: "SELECT `json_arrayagg` FROM `t`"},
		{sql: "SELECT json_objectagg FROM t", want: "SELECT `json_objectagg` FROM `t`"},
		{sql: "SELECT json_arrayagg (a) FROM t", want: "SELECT `json_arrayagg` ( `a` ) FROM `t`"},
		{sql: "SELECT json_objectagg (a, b) FROM t", want: "SELECT `json_objectagg` ( `a` , `b` ) FROM `t`"},
		{sql: "SELECT json_arrayagg(a) FROM t", want: "SELECT JSON_ARRAYAGG ( `a` ) FROM `t`"},
		{sql: "SELECT json_objectagg(a, b) FROM t", want: "SELECT JSON_OBJECTAGG ( `a` , `b` ) FROM `t`"},
		{sql: "SELECT json_arrayagg (a) FROM t", mode: "IGNORE_SPACE", want: "SELECT JSON_ARRAYAGG ( `a` ) FROM `t`"},
		{sql: "SELECT json_objectagg (a, b) FROM t", mode: "IGNORE_SPACE", want: "SELECT JSON_OBJECTAGG ( `a` , `b` ) FROM `t`"},
		{sql: "SELECT array_agg FROM t", want: "SELECT ARRAY_AGG FROM `t`"},
		{sql: "SELECT current_timestamp FROM t", want: "SELECT CURRENT_TIMESTAMP FROM `t`"},
	} {
		got, _, err := ComputeStatementDigestText(ctx, tc.sql, tc.mode, 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.want, got, tc.sql)
	}
	hCountIdent, _, err := testDigestTokens(ctx, "SELECT count FROM t", "", 1024)
	require.NoError(t, err)
	hCountQuoted, _, err := testDigestTokens(ctx, "SELECT `count` FROM t", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hCountQuoted, hCountIdent)

	// Whitespace and comments around a scoped system variable's dot.
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{sql: "SELECT @@GLOBAL. max_digest_length", want: "SELECT @@GLOBAL . `max_digest_length`"},
		{sql: "SELECT @@GLOBAL . max_digest_length", want: "SELECT @@GLOBAL . `max_digest_length`"},
		{sql: "SELECT @@GLOBAL /* c */ . /* c */ max_digest_length", want: "SELECT @@GLOBAL . `max_digest_length`"},
		{sql: "SELECT @@GLOBAL\n.\nmax_digest_length", want: "SELECT @@GLOBAL . `max_digest_length`"},
		{sql: "SELECT @@GLOBAL . `max_digest_length`", want: "SELECT @@GLOBAL . `max_digest_length`"},
		{sql: "SELECT @@GLOBAL . ```a```", want: "SELECT @@GLOBAL . ```a```"},
		{sql: "SELECT @@GLOBAL.```a```", want: "SELECT @@GLOBAL . ```a```"},
		{sql: "SELECT @@SESSION . autocommit", want: "SELECT @@SESSION . `autocommit`"},
		{sql: "SELECT @@LOCAL. autocommit", want: "SELECT @@LOCAL . `autocommit`"},
		{sql: "SELECT @@PERSIST . max_connections", want: "SELECT @@`PERSIST` . `max_connections`"},
		{sql: "SELECT @@PERSIST_ONLY . max_connections", want: "SELECT @@`PERSIST_ONLY` . `max_connections`"},
		{sql: "SET @@PERSIST . max_connections = 1", want: "SET @@PERSIST . `max_connections` = ?"},
		{sql: "SET @@PERSIST_ONLY . max_connections = 1", want: "SET @@PERSIST_ONLY . `max_connections` = ?"},
		{sql: "SET @@GLOBAL. max_digest_length = 1024", want: "SET @@GLOBAL . `max_digest_length` = ?"},
		{sql: "SET @@GLOBAL . max_digest_length = 1024", want: "SET @@GLOBAL . `max_digest_length` = ?"},
		{sql: "SELECT @@global.validate_password.policy", want: "SELECT @@GLOBAL . `validate_password` . `policy`"},
		{sql: "SELECT @@global . validate_password.policy", want: "SELECT @@GLOBAL . `validate_password` . `policy`"},
		{sql: "SELECT @@GLOBAL.`validate_password.policy`", want: "SELECT @@GLOBAL . `validate_password.policy`"},
		{sql: "SELECT @@validate_password.policy", want: "SELECT @@`validate_password` . `policy`"},
		{sql: "SELECT @@`validate_password.policy`", want: "SELECT @@`validate_password.policy`"},
		{sql: "SET @@global.validate_password.policy = 1", want: "SET @@GLOBAL . `validate_password` . `policy` = ?"},
	} {
		got, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.want, got, tc.sql)
	}
	hDottedScopedUnquoted, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.validate_password.policy", "", 1024)
	require.NoError(t, err)
	hDottedScopedSpaced, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL . validate_password.policy", "", 1024)
	require.NoError(t, err)
	hDottedScopedQuoted, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.`validate_password.policy`", "", 1024)
	require.NoError(t, err)
	hDottedScopedANSIQuoted, _, err := testDigestTokens(ctx, `SELECT @@GLOBAL."validate_password.policy"`, "ANSI_QUOTES", 1024)
	require.NoError(t, err)
	require.Equal(t, hDottedScopedUnquoted, hDottedScopedSpaced)
	require.NotEqual(t, hDottedScopedUnquoted, hDottedScopedQuoted)
	require.Equal(t, hDottedScopedQuoted, hDottedScopedANSIQuoted)

	hDottedBareUnquoted, _, err := testDigestTokens(ctx, "SELECT @@validate_password.policy", "", 1024)
	require.NoError(t, err)
	hDottedBareQuoted, _, err := testDigestTokens(ctx, "SELECT @@`validate_password.policy`", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hDottedBareUnquoted, hDottedBareQuoted)
	hSysDotSpace1, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL. max_digest_length", "", 1024)
	require.NoError(t, err)
	hSysDotSpace2, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL . max_digest_length", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hSysUpper, hSysDotSpace1)
	require.Equal(t, hSysUpper, hSysDotSpace2)
	dottedBareText, _, err := ComputeStatementDigestText(ctx, "SELECT @@foo . bar", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@`foo` . `bar`", dottedBareText)
	_, _, err = ComputeStatementDigestText(ctx, "SELECT @@foo .", "", 1024)
	require.Error(t, err)
	_, _, err = ComputeStatementDigestText(ctx, "SELECT @@GLOBAL .", "", 1024)
	require.Error(t, err)
	hSysEscaped1, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.```a```", "", 1024)
	require.NoError(t, err)
	hSysEscaped2, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL . ```a```", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hSysEscaped1, hSysEscaped2)
	_, _, err = ComputeStatementDigestText(ctx, "SELECT @@GLOBAL\n.\nmax_digest_length FROM", "", 1024)
	require.Error(t, err)
	require.Contains(t, err.Error(), "line 3")
	_, _, err = ComputeStatementDigestText(ctx, "SELECT @@GLOBAL . `unterminated", "", 1024)
	require.Error(t, err)
	require.Contains(t, err.Error(), "line 1")

	// Executable comments inside scoped-variable references honor version guards:
	// non-dot expressions inside the guard still fail, while valid component names succeed.
	_, _, err = ComputeStatementDigestText(ctx, "SELECT @@GLOBAL /*!80000 + 1 */ . max_digest_length", "", 1024)
	require.Error(t, err)
	tExecSysVar, _, err := ComputeStatementDigestText(ctx, "SELECT @@GLOBAL . /*!80000 max_digest_length */", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@GLOBAL . `max_digest_length`", tExecSysVar)

	// ANSI_QUOTES allows double-quoted scoped system variable names.
	for _, tc := range []struct {
		sql      string
		wantText string
		equivSQL string
	}{
		{
			sql:      `SELECT @@GLOBAL. "max_digest_length"`,
			wantText: "SELECT @@GLOBAL . `max_digest_length`",
			equivSQL: "SELECT @@GLOBAL.`max_digest_length`",
		},
		{
			sql:      `SELECT @@GLOBAL."max_digest_length"`,
			wantText: "SELECT @@GLOBAL . `max_digest_length`",
			equivSQL: "SELECT @@GLOBAL.`max_digest_length`",
		},
		{
			sql:      `SELECT @@GLOBAL."a""b"`,
			wantText: "SELECT @@GLOBAL . `a\"b`",
			equivSQL: "SELECT @@GLOBAL.`a\"b`",
		},
		{
			sql:      "SELECT @@GLOBAL.\"a`b\"",
			wantText: "SELECT @@GLOBAL . `a``b`",
			equivSQL: "SELECT @@GLOBAL.`a``b`",
		},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.sql, "ANSI_QUOTES", 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, gotText, tc.sql)
		gotHash, _, err := testDigestTokens(ctx, tc.sql, "ANSI_QUOTES", 1024)
		require.NoError(t, err, tc.sql)
		equivHash, _, err := testDigestTokens(ctx, tc.equivSQL, "", 1024)
		require.NoError(t, err, tc.equivSQL)
		require.Equal(t, equivHash, gotHash, tc.sql)
	}
	_, _, err = ComputeStatementDigestText(ctx, `SELECT @@GLOBAL."max_digest_length"`, "", 1024)
	require.Error(t, err)
	_, _, err = ComputeStatementDigestText(ctx, `SELECT @@GLOBAL. "max_digest_length"`, "", 1024)
	require.Error(t, err)
	_, _, err = ComputeStatementDigestText(ctx, `SELECT @@GLOBAL.""`, "ANSI_QUOTES", 1024)
	require.Error(t, err)
	_, _, err = ComputeStatementDigestText(ctx, `SELECT @@GLOBAL."unterminated`, "ANSI_QUOTES", 1024)
	require.Error(t, err)
	_, _, err = ComputeStatementDigestText(ctx, "SELECT @@GLOBAL.\"a\nb\" FROM", "ANSI_QUOTES", 1024)
	require.Error(t, err)
	require.Contains(t, err.Error(), "line 2")

	// Bounded digest storage applies max_digest_length while reducing unary signs.
	prefix982 := "SELECT " + strings.Repeat(longIdent+", ", 14)
	tUnary22, _, err := ComputeStatementDigestText(ctx, prefix982+strings.Repeat("+ ", 22)+"1", "", 1024)
	require.NoError(t, err)
	want21Plus := "SELECT " + strings.Repeat("`"+longIdent+"` , ", 14) + strings.TrimSpace(strings.Repeat("+ ", 21))
	require.Equal(t, want21Plus, tUnary22)
	tUnary21, _, err := ComputeStatementDigestText(ctx, prefix982+strings.Repeat("+ ", 21)+"1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT "+strings.Repeat("`"+longIdent+"` , ", 14)+"?", tUnary21)
	tUnaryTiny, _, err := ComputeStatementDigestText(ctx, "SELECT + 1", "", 4)
	require.NoError(t, err)
	require.Equal(t, "SELECT ?", tUnaryTiny)
	tUnaryTooTiny, _, err := ComputeStatementDigestText(ctx, "SELECT + 1", "", 2)
	require.NoError(t, err)
	require.Equal(t, "SELECT", tUnaryTooTiny)

	// Bitwise negation does not absorb following unary +/- signs.
	tBitNotNeg, _, err := ComputeStatementDigestText(ctx, "SELECT ~-1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ~ - ?", tBitNotNeg)
	tBitNotPos, _, err := ComputeStatementDigestText(ctx, "SELECT ~+1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ~ + ?", tBitNotPos)
	tBitNotPlain, _, err := ComputeStatementDigestText(ctx, "SELECT ~1", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT ~ ?", tBitNotPlain)
	hBitNotNeg, _, err := testDigestTokens(ctx, "SELECT ~-1", "", 1024)
	require.NoError(t, err)
	hBitNotPlain, _, err := testDigestTokens(ctx, "SELECT ~1", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hBitNotPlain, hBitNotNeg)

	// Align unary sign folding strictly with MySQL 8.4 start_expr tokens.
	unaryAlignCases := []struct {
		sql      string
		sqlMode  string
		wantText string
	}{
		{sql: "SELECT 1 FROM t WHERE -1", wantText: "SELECT ? FROM `t` WHERE - ?"},
		{sql: "SELECT 1 FROM t WHERE +1", wantText: "SELECT ? FROM `t` WHERE + ?"},
		{sql: "SELECT 1 FROM t WHERE - -1", wantText: "SELECT ? FROM `t` WHERE - ?"},
		{sql: "SELECT DISTINCT -1", wantText: "SELECT DISTINCT - ?"},
		{sql: "SELECT ALL -1", wantText: "SELECT ALL - ?"},
		{sql: "SELECT 1 FROM t HAVING -1", wantText: "SELECT ? FROM `t` HAVING - ?"},
		{sql: "SELECT 1 FROM t JOIN t2 ON -1", wantText: "SELECT ? FROM `t` JOIN `t2` ON - ?"},
		{sql: "SELECT a = -1, a != -1, a <> -1, a <= -1, a >= -1, a <=> -1, a < -1, a > -1", wantText: "SELECT `a` = - ? , `a` != - ? , `a` != - ? , `a` <= - ? , `a` >= - ? , `a` <=> - ? , `a` < - ? , `a` > - ?"},
		{sql: "UPDATE t SET a = -1", wantText: "UPDATE `t` SET `a` = - ?"},
		{sql: "SELECT 1 FROM t ORDER BY -1, -2", wantText: "SELECT ? FROM `t` ORDER BY - ?, ..."},
		{sql: "SELECT 1 FROM t GROUP BY -1", wantText: "SELECT ? FROM `t` GROUP BY - ?"},
		{sql: "SELECT CASE -1 WHEN -1 THEN -1 ELSE -1 END", wantText: "SELECT CASE ? WHEN ? THEN - ? ELSE - ? END"},
		{sql: "SELECT 1 || -1", wantText: "SELECT ? || ?"},
		{sql: "SELECT 1 || -1", sqlMode: "PIPES_AS_CONCAT", wantText: "SELECT ? || - ?"},
		{sql: "SELECT (-1), 1 IN (-1), 1 BETWEEN -1 AND -2, a + -1, a DIV -1, a MOD -1, a << -1, a & -1, a AND -1, a LIKE -1, a REGEXP -1", wantText: "SELECT (?) , ? IN (...) , ? BETWEEN ? AND ? , `a` + ? , `a` DIV ? , `a` MOD ? , `a` << ? , `a` & ? , `a` AND ? , `a` LIKE ? , `a` REGEXP ?"},
		{sql: "INSERT INTO t VALUES (-1)", wantText: "INSERT INTO `t` VALUES (?)"},
	}
	for _, tc := range unaryAlignCases {
		got, _, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, got, tc.sql)
	}
	hWhereNeg, _, err := testDigestTokens(ctx, "SELECT 1 FROM t WHERE -1", "", 1024)
	require.NoError(t, err)
	hWherePos, _, err := testDigestTokens(ctx, "SELECT 1 FROM t WHERE 1", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hWherePos, hWhereNeg)
	hDistinctNeg, _, err := testDigestTokens(ctx, "SELECT DISTINCT -1", "", 1024)
	require.NoError(t, err)
	hDistinctPos, _, err := testDigestTokens(ctx, "SELECT DISTINCT 1", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hDistinctPos, hDistinctNeg)
}

func TestComputeStatementDigestDottedSystemVariables(t *testing.T) {
	ctx := context.Background()

	// Scoped dotted system variables: all 4 quoting combinations (and whitespace/comments around dots)
	// must produce identical digest text and SHA-256 hash.
	// Expression contexts allow only GLOBAL, SESSION, LOCAL before two-component names.
	for _, scope := range []string{"GLOBAL", "SESSION", "LOCAL"} {
		wantText := "SELECT @@" + scope + " . `validate_password` . `policy`"
		forms := []string{
			"SELECT @@" + scope + ".validate_password.policy",
			"SELECT @@" + strings.ToLower(scope) + ".`validate_password`.policy",
			"SELECT @@" + scope + ".validate_password.`policy`",
			"SELECT @@" + scope + ".`validate_password`.`policy`",
			"SELECT @@" + scope + " . `validate_password` /* c */ . /* c */ `policy`",
		}
		var baseHash string
		for i, sql := range forms {
			gotText, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
			require.NoError(t, err, sql)
			require.Equal(t, wantText, gotText, sql)
			gotHash, _, err := testDigestTokens(ctx, sql, "", 1024)
			require.NoError(t, err, sql)
			if i == 0 {
				baseHash = gotHash
			} else {
				require.Equal(t, baseHash, gotHash, sql)
			}
		}

		// Single quoted identifier containing a literal dot must remain one ID token and differ in text & hash.
		singleQuotedSQL := "SELECT @@" + scope + ".`validate_password.policy`"
		singleText, _, err := ComputeStatementDigestText(ctx, singleQuotedSQL, "", 1024)
		require.NoError(t, err, singleQuotedSQL)
		require.Equal(t, "SELECT @@"+scope+" . `validate_password.policy`", singleText)
		singleHash, _, err := testDigestTokens(ctx, singleQuotedSQL, "", 1024)
		require.NoError(t, err, singleQuotedSQL)
		require.NotEqual(t, baseHash, singleHash, singleQuotedSQL)
	}

	// Unscoped dotted system variables: all 4 quoting combinations must produce identical text & hash.
	unscopedWantText := "SELECT @@`validate_password` . `policy`"
	unscopedForms := []string{
		"SELECT @@validate_password.policy",
		"SELECT @@`validate_password`.policy",
		"SELECT @@validate_password.`policy`",
		"SELECT @@`validate_password`.`policy`",
		"SELECT @@`validate_password` /* c */ . /* c */ `policy`",
	}
	var unscopedBaseHash string
	for i, sql := range unscopedForms {
		gotText, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, unscopedWantText, gotText, sql)
		gotHash, _, err := testDigestTokens(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		if i == 0 {
			unscopedBaseHash = gotHash
		} else {
			require.Equal(t, unscopedBaseHash, gotHash, sql)
		}
	}
	singleUnscopedText, _, err := ComputeStatementDigestText(ctx, "SELECT @@`validate_password.policy`", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@`validate_password.policy`", singleUnscopedText)
	singleUnscopedHash, _, err := testDigestTokens(ctx, "SELECT @@`validate_password.policy`", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, unscopedBaseHash, singleUnscopedHash)

	// Components containing literal dots or escaped backticks must preserve component boundaries.
	for _, tc := range []struct {
		sql      string
		wantText string
	}{
		{
			sql:      "SELECT @@GLOBAL.`a.b`.policy",
			wantText: "SELECT @@GLOBAL . `a.b` . `policy`",
		},
		{
			sql:      "SELECT @@GLOBAL.validate_password.`a.b`",
			wantText: "SELECT @@GLOBAL . `validate_password` . `a.b`",
		},
		{
			sql:      "SELECT @@GLOBAL.`a``b`.policy",
			wantText: "SELECT @@GLOBAL . `a``b` . `policy`",
		},
		{
			sql:      "SELECT @@`a.b`.policy",
			wantText: "SELECT @@`a.b` . `policy`",
		},
		{
			sql:      "SELECT @@`a``b`.policy",
			wantText: "SELECT @@`a``b` . `policy`",
		},
		{
			sql:      "SET @@GLOBAL.`validate_password`.policy = 1",
			wantText: "SET @@GLOBAL . `validate_password` . `policy` = ?",
		},
		{
			sql:      "SET @@GLOBAL.validate_password.`policy` = 1",
			wantText: "SET @@GLOBAL . `validate_password` . `policy` = ?",
		},
		{
			sql:      "SET @@`validate_password`.`policy` = 1",
			wantText: "SET @@`validate_password` . `policy` = ?",
		},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, gotText, tc.sql)
	}

	// Quoted scope-like identifier without a dot (e.g., @@`GLOBAL`) is valid as a single unscoped ID,
	// whereas @@`GLOBAL`.max_digest_length is rejected by MySQL 8.4 syntax.
	quotedScopeOnlyText, _, err := ComputeStatementDigestText(ctx, "SELECT @@`GLOBAL`", "", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@`GLOBAL`", quotedScopeOnlyText)
	for _, sql := range []string{
		"SELECT @@`GLOBAL`.max_digest_length",
		"SELECT @@`SESSION`.max_digest_length",
		"SET @@`GLOBAL`.max_digest_length = 1",
	} {
		_, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
		require.Error(t, err, sql)
	}

	// ANSI_QUOTES allows double-quoted components after a dot (e.g., @@GLOBAL."a".b, @@a."b")
	// and matches backtick/unquoted equivalents, while @@"..." directly after @@ is rejected by MySQL 8.4.
	ansiScopedBaseHash, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.validate_password.policy", "", 1024)
	require.NoError(t, err)
	for _, sql := range []string{
		`SELECT @@GLOBAL."validate_password".policy`,
		`SELECT @@GLOBAL.validate_password."policy"`,
		`SELECT @@GLOBAL."validate_password"."policy"`,
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, sql, "ANSI_QUOTES", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, "SELECT @@GLOBAL . `validate_password` . `policy`", gotText, sql)
		gotHash, _, err := testDigestTokens(ctx, sql, "ANSI_QUOTES", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, ansiScopedBaseHash, gotHash, sql)
	}
	gotUnscopedSecondANSI, _, err := ComputeStatementDigestText(ctx, `SELECT @@validate_password."policy"`, "ANSI_QUOTES", 1024)
	require.NoError(t, err)
	require.Equal(t, unscopedWantText, gotUnscopedSecondANSI)
	gotUnscopedSecondANSIHash, _, err := testDigestTokens(ctx, `SELECT @@validate_password."policy"`, "ANSI_QUOTES", 1024)
	require.NoError(t, err)
	require.Equal(t, unscopedBaseHash, gotUnscopedSecondANSIHash)

	ansiDotInsideText, _, err := ComputeStatementDigestText(ctx, `SELECT @@GLOBAL."a.b".policy`, "ANSI_QUOTES", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@GLOBAL . `a.b` . `policy`", ansiDotInsideText)
	ansiEscapedQuoteText, _, err := ComputeStatementDigestText(ctx, `SELECT @@GLOBAL."a""b".policy`, "ANSI_QUOTES", 1024)
	require.NoError(t, err)
	require.Equal(t, "SELECT @@GLOBAL . `a\"b` . `policy`", ansiEscapedQuoteText)

	// Invalid dotted system-variable spellings must still fail parsing.
	for _, tc := range []struct {
		sql     string
		sqlMode string
	}{
		{sql: "SELECT @@GLOBAL.`validate_password`."},
		{sql: "SELECT @@GLOBAL.`validate_password`.``"},
		{sql: "SELECT @@GLOBAL.validate_password.`unterminated"},
		{sql: "SELECT @@GLOBAL.a.b.c"},
		{sql: "SELECT @@a.b.c"},
		{sql: `SELECT @@"validate_password".policy`},
		{sql: `SELECT @@GLOBAL."validate_password".policy`},
		{sql: `SELECT @@"validate_password".policy`, sqlMode: "ANSI_QUOTES"},
		{sql: `SELECT @@"validate_password"."policy"`, sqlMode: "ANSI_QUOTES"},
		{sql: `SELECT @@"validate_password.policy"`, sqlMode: "ANSI_QUOTES"},
		{sql: `SELECT @@"version"`, sqlMode: "ANSI_QUOTES"},
		{sql: `SET @@"validate_password".policy = 1`, sqlMode: "ANSI_QUOTES"},
	} {
		_, _, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, 1024)
		require.Error(t, err, tc.sql)
	}
}

func TestDigestRound13ReviewFixes(t *testing.T) {
	ctx := context.Background()

	// 1. Executable comments and inactive version guards inside scoped system-variable references.
	baseTwoPartText, _, err := ComputeStatementDigestText(ctx, "SELECT @@GLOBAL.sql_mode", "", 1024)
	require.NoError(t, err)
	baseTwoPartHash, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.sql_mode", "", 1024)
	require.NoError(t, err)
	for _, sql := range []string{
		"SELECT @@GLOBAL./*!80000 sql_mode */",
		"SELECT @@GLOBAL/*!99999 ignored */.sql_mode",
		"SELECT @@GLOBAL./*! sql_mode */",
		"SELECT @@GLOBAL/*!80000 .sql_mode */",
		"SELECT @@GLOBAL/*!80000*/.sql_mode",
		"SELECT @@GLOBAL./*!99999 ignored */ sql_mode",
		"SELECT /*!80000 @@GLOBAL.sql_mode */",
		"SELECT /*!80000 @@GLOBAL */.sql_mode",
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, baseTwoPartText, gotText, sql)
		gotHash, _, err := testDigestTokens(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, baseTwoPartHash, gotHash, sql)
	}

	baseThreePartText, _, err := ComputeStatementDigestText(ctx, "SELECT @@GLOBAL.validate_password.policy", "", 1024)
	require.NoError(t, err)
	baseThreePartHash, _, err := testDigestTokens(ctx, "SELECT @@GLOBAL.validate_password.policy", "", 1024)
	require.NoError(t, err)
	for _, sql := range []string{
		"SELECT @@GLOBAL./*!80000 validate_password */.policy",
		"SELECT @@GLOBAL.validate_password./*!80000 policy */",
		"SELECT @@GLOBAL./*!80000 validate_password.policy */",
		"SELECT @@GLOBAL.validate_password/*!99999 ignored */.policy",
		"SELECT @@GLOBAL.validate_password./*!99999 ignored */policy",
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, baseThreePartText, gotText, sql)
		gotHash, _, err := testDigestTokens(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, baseThreePartHash, gotHash, sql)
	}

	for _, badSQL := range []string{
		"SELECT @@GLOBAL./*!99999 sql_mode */",
		"SELECT @@GLOBAL./*!80000 */",
		"SELECT @@GLOBAL./*!1234 sql_mode */",
	} {
		_, _, err := ComputeStatementDigestText(ctx, badSQL, "", 1024)
		require.Error(t, err, badSQL)
	}

	// 2. Digit-leading unquoted dotted identifier components.
	for _, pair := range []struct {
		unquoted string
		quoted   string
		wantText string
	}{
		{
			unquoted: "SELECT @@GLOBAL.validate_password.1policy",
			quoted:   "SELECT @@GLOBAL.validate_password.`1policy`",
			wantText: "SELECT @@GLOBAL . `validate_password` . `1policy`",
		},
		{
			unquoted: "SELECT @@GLOBAL.validate_password. 1policy",
			quoted:   "SELECT @@GLOBAL.validate_password.`1policy`",
			wantText: "SELECT @@GLOBAL . `validate_password` . `1policy`",
		},
		{
			unquoted: "SELECT @@GLOBAL.validate_password.123",
			quoted:   "SELECT @@GLOBAL.validate_password.`123`",
			wantText: "SELECT @@GLOBAL . `validate_password` . `123`",
		},
		{
			unquoted: "SELECT @@GLOBAL.validate_password.1e5",
			quoted:   "SELECT @@GLOBAL.validate_password.`1e5`",
			wantText: "SELECT @@GLOBAL . `validate_password` . `1e5`",
		},
		{
			unquoted: "SELECT @@GLOBAL.1policy",
			quoted:   "SELECT @@GLOBAL.`1policy`",
			wantText: "SELECT @@GLOBAL . `1policy`",
		},
		{
			unquoted: "SELECT @@1policy",
			quoted:   "SELECT @@`1policy`",
			wantText: "SELECT @@`1policy`",
		},
		{
			unquoted: "SET @@PERSIST.validate_password.1policy = 1",
			quoted:   "SET @@PERSIST.validate_password.`1policy` = 1",
			wantText: "SET @@PERSIST . `validate_password` . `1policy` = ?",
		},
	} {
		gotUnquotedText, _, err := ComputeStatementDigestText(ctx, pair.unquoted, "", 1024)
		require.NoError(t, err, pair.unquoted)
		require.Equal(t, pair.wantText, gotUnquotedText, pair.unquoted)
		gotQuotedText, _, err := ComputeStatementDigestText(ctx, pair.quoted, "", 1024)
		require.NoError(t, err, pair.quoted)
		require.Equal(t, pair.wantText, gotQuotedText, pair.quoted)

		hUnquoted, _, err := testDigestTokens(ctx, pair.unquoted, "", 1024)
		require.NoError(t, err, pair.unquoted)
		hQuoted, _, err := testDigestTokens(ctx, pair.quoted, "", 1024)
		require.NoError(t, err, pair.quoted)
		require.Equal(t, hQuoted, hUnquoted, pair.unquoted)
	}

	// 3. PERSIST / PERSIST_ONLY scopes allowed only in SET assignment targets.
	for _, badSQL := range []string{
		"SELECT @@PERSIST.validate_password.policy",
		"SELECT @@PERSIST_ONLY.validate_password.policy",
		"SELECT (@@PERSIST.validate_password.policy)",
		"SELECT 1 FROM t WHERE @@PERSIST.validate_password.policy = 1",
		"SET @x = @@PERSIST.validate_password.policy",
		"SET @@GLOBAL.a = @@PERSIST.validate_password.policy",
		"SET @@PERSIST.a = @@PERSIST_ONLY.b.c",
		"UPDATE t SET a = @@PERSIST.b.c",
	} {
		_, _, err := ComputeStatementDigestText(ctx, badSQL, "", 1024)
		require.Error(t, err, badSQL)
	}

	for _, tc := range []struct {
		sql      string
		wantText string
	}{
		{
			sql:      "SELECT @@PERSIST.policy",
			wantText: "SELECT @@`PERSIST` . `policy`",
		},
		{
			sql:      "SELECT @@PERSIST_ONLY.policy",
			wantText: "SELECT @@`PERSIST_ONLY` . `policy`",
		},
		{
			sql:      "SET @@PERSIST.validate_password.policy = 1",
			wantText: "SET @@PERSIST . `validate_password` . `policy` = ?",
		},
		{
			sql:      "SET @@PERSIST_ONLY.validate_password.policy = 1",
			wantText: "SET @@PERSIST_ONLY . `validate_password` . `policy` = ?",
		},
		{
			sql:      "SET @@PERSIST.max_digest_length = 1",
			wantText: "SET @@PERSIST . `max_digest_length` = ?",
		},
		{
			sql:      "SET @@PERSIST_ONLY.max_digest_length := 1",
			wantText: "SET @@PERSIST_ONLY . `max_digest_length` := ?",
		},
		{
			sql:      "SET a = 1, @@PERSIST.validate_password.policy = 2",
			wantText: "SET `a` = ? , @@PERSIST . `validate_password` . `policy` = ?",
		},
		{
			sql:      "SET @@PERSIST.a = @@PERSIST.b",
			wantText: "SET @@PERSIST . `a` = @@`PERSIST` . `b`",
		},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, gotText, tc.sql)
	}

	// 4. All MySQL 8.4 charset introducers emit (_charset) ? before literals while staying identifiers elsewhere.
	baseCharsetHash, _, err := testDigestTokens(ctx, "SELECT _utf8mb4 'x'", "", 1024)
	require.NoError(t, err)
	allCharsets := []string{
		"_armscii8", "_ascii", "_big5", "_binary", "_cp1250", "_cp1251", "_cp1256", "_cp1257",
		"_cp850", "_cp852", "_cp866", "_cp932", "_dec8", "_eucjpms", "_euckr", "_gb18030",
		"_gb2312", "_gbk", "_geostd8", "_greek", "_hebrew", "_hp8", "_keybcs2", "_koi8r",
		"_koi8u", "_latin1", "_latin2", "_latin5", "_latin7", "_macce", "_macroman", "_sjis",
		"_swe7", "_tis620", "_ucs2", "_ujis", "_utf16", "_utf16le", "_utf32", "_utf8",
		"_utf8mb3", "_utf8mb4",
	}
	for _, cs := range allCharsets {
		for _, lit := range []string{" 'x'", "'x'", " \"x\"", "\"x\"", " /* c */ 'x'", " X'61'", " 0x61", " b'1'", " 0b1"} {
			sql := "SELECT " + cs + lit
			gotText, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
			require.NoError(t, err, sql)
			require.Equal(t, "SELECT (_charset) ?", gotText, sql)
			gotHash, _, err := testDigestTokens(ctx, sql, "", 1024)
			require.NoError(t, err, sql)
			require.Equal(t, baseCharsetHash, gotHash, sql)
		}
	}
	for _, tc := range []struct {
		sql      string
		sqlMode  string
		wantText string
	}{
		{sql: "SELECT _latin1 FROM t", wantText: "SELECT `_latin1` FROM `t`"},
		{sql: "SELECT t._latin1 'x' FROM t", wantText: "SELECT `t` . `_latin1` ? FROM `t`"},
		{sql: "SELECT _latin1_extra 'x'", wantText: "SELECT `_latin1_extra` ?"},
		{sql: "SELECT _latin1table 'x'", wantText: "SELECT `_latin1table` ?"},
		{sql: "SELECT _unknown_cs 'x'", wantText: "SELECT `_unknown_cs` ?"},
		{sql: `SELECT _latin1 "a" "b"`, wantText: "SELECT (_charset) ? ?"},
		{sql: `SELECT _latin1 "x"`, sqlMode: "ANSI_QUOTES", wantText: "SELECT `_latin1` `x`"},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, gotText, tc.sql)
	}

	// Non-adjacent numeric literals after dot and invalid 0b literals after introducers must fail,
	// while backtick-quoted two-part PERSIST/PERSIST_ONLY system variables must succeed.
	for _, badSQL := range []string{
		"SELECT @@GLOBAL.validate_password. 123",
		"SELECT @@GLOBAL.validate_password. 1e5",
		"SELECT @@GLOBAL.validate_password. 0x1",
		"SELECT @@GLOBAL.validate_password. 0b1",
		"SELECT @@GLOBAL. 123",
		"SELECT @@GLOBAL. 1e2",
		"SELECT @@validate_password. 123",
		"SELECT @@GLOBAL.123. 456",
		"SELECT @@GLOBAL.validate_password./* c */123",
		"SELECT @@GLOBAL.validate_password./*!80000 123 */",
		"SELECT @@GLOBAL./*!80000 123 */",
		"SELECT _latin1 0b2",
		"SELECT _latin1 0b1a",
		"SELECT _latin1 0b",
		"SELECT _utf8mb4 0b2",
		"SELECT @@`PERSIST`.a.b",
		"SELECT @@`GLOBAL`.policy",
	} {
		_, _, err := ComputeStatementDigestText(ctx, badSQL, "", 1024)
		require.Error(t, err, badSQL)
	}
	for _, tc := range []struct {
		sql      string
		wantText string
	}{
		{sql: "SELECT @@GLOBAL.validate_password. 1Policy", wantText: "SELECT @@GLOBAL . `validate_password` . `1Policy`"},
		{sql: "SELECT @@`PERSIST`.policy", wantText: "SELECT @@`PERSIST` . `policy`"},
		{sql: "SELECT @@`PERSIST_ONLY`.policy", wantText: "SELECT @@`PERSIST_ONLY` . `policy`"},
		{sql: "SET @@`PERSIST`.policy = 1", wantText: "SET @@`PERSIST` . `policy` = ?"},
		{sql: "SET @@`PERSIST_ONLY`.policy = 1", wantText: "SET @@`PERSIST_ONLY` . `policy` = ?"},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, gotText, tc.sql)
	}
}

func TestDigestRound14ReviewFixes(t *testing.T) {
	ctx := context.Background()

	// 1. Ordinary SQL must preserve column + alias for non-_utf8mb4 introducers,
	// while digest mode recognizes all MySQL 8.4 charset introducers.
	for _, sql := range []string{
		"SELECT _latin1 'x' FROM t",
		"SELECT _utf8 'x' FROM t",
		"SELECT _gbk 'x' FROM t",
	} {
		stmt, err := ParseOne(ctx, sql, 1)
		require.NoError(t, err, sql)
		sel, ok := stmt.(*tree.Select)
		require.True(t, ok, sql)
		sc, ok := sel.Select.(*tree.SelectClause)
		require.True(t, ok, sql)
		require.Len(t, sc.Exprs, 1, sql)
		_, isCol := sc.Exprs[0].Expr.(*tree.UnresolvedName)
		require.True(t, isCol, "expected column projection for %s, got %T", sql, sc.Exprs[0].Expr)
		require.Equal(t, "x", sc.Exprs[0].As.Origin(), sql)
		stmt.Free()

		gotText, _, err := ComputeStatementDigestText(ctx, sql, "", 1024)
		require.NoError(t, err, sql)
		require.Equal(t, "SELECT (_charset) ? FROM `t`", gotText, sql)
	}

	// Ordinary SQL continues to treat _utf8mb4 'x' as a string literal.
	stmt, err := ParseOne(ctx, "SELECT _utf8mb4 'x' FROM t", 1)
	require.NoError(t, err)
	sel := stmt.(*tree.Select)
	sc := sel.Select.(*tree.SelectClause)
	require.Len(t, sc.Exprs, 1)
	_, isNumVal := sc.Exprs[0].Expr.(*tree.NumVal)
	require.True(t, isNumVal)
	require.Empty(t, sc.Exprs[0].As.Origin())
	stmt.Free()

	// 2. Quoted literals inside executable comments keep delimiters intact in digests.
	for _, tc := range []struct {
		commentSQL string
		plainSQL   string
		wantText   string
	}{
		{
			commentSQL: "SELECT _latin1 /*!80000 '!' */",
			plainSQL:   "SELECT _latin1 '!'",
			wantText:   "SELECT (_charset) ?",
		},
		{
			commentSQL: `SELECT _latin1 /*!80000 "!" */`,
			plainSQL:   "SELECT _latin1 '!'",
			wantText:   "SELECT (_charset) ?",
		},
		{
			commentSQL: "SELECT _latin1 /*!80000 'x' */",
			plainSQL:   "SELECT _latin1 'x'",
			wantText:   "SELECT (_charset) ?",
		},
		{
			commentSQL: "SELECT /*!80000 '!' */",
			plainSQL:   "SELECT '!'",
			wantText:   "SELECT ?",
		},
		{
			commentSQL: "SELECT /*!80000 'hello' */",
			plainSQL:   "SELECT 'hello'",
			wantText:   "SELECT ?",
		},
		{
			commentSQL: "SELECT /*!80000 '+' */",
			plainSQL:   "SELECT '+'",
			wantText:   "SELECT ?",
		},
		{
			commentSQL: "SELECT /*!80000 '' */",
			plainSQL:   "SELECT ''",
			wantText:   "SELECT ?",
		},
		{
			commentSQL: "SELECT /*!80000 '+00:00' */",
			plainSQL:   "SELECT '+00:00'",
			wantText:   "SELECT ?",
		},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.commentSQL, "", 1024)
		require.NoError(t, err, tc.commentSQL)
		require.Equal(t, tc.wantText, gotText, tc.commentSQL)

		gotHash, _, err := testDigestTokens(ctx, tc.commentSQL, "", 1024)
		require.NoError(t, err, tc.commentSQL)
		plainHash, _, err := testDigestTokens(ctx, tc.plainSQL, "", 1024)
		require.NoError(t, err, tc.plainSQL)
		require.Equal(t, plainHash, gotHash, tc.commentSQL)
	}

	// Ordinary SQL also accepts quoted '!' inside executable comments.
	ordinaryExecStmt, err := ParseOne(ctx, "SELECT /*!80000 '!' */", 1)
	require.NoError(t, err)
	ordinaryExecStmt.Free()

	// 3. Unterminated executable comments must be rejected.
	for _, badSQL := range []string{
		"SELECT @@GLOBAL./*!80000 validate_password.policy",
		"SELECT /*!80000 1",
		"SELECT @@GLOBAL./*!80000 sql_mode",
		"SELECT _latin1 /*!80000 'x'",
		"SELECT 1 /*!80000",
	} {
		_, _, err := ComputeStatementDigestText(ctx, badSQL, "", 1024)
		require.Error(t, err, badSQL)
		_, _, err = testDigestTokens(ctx, badSQL, "", 1024)
		require.Error(t, err, badSQL)
	}

	// 4. Repeated scope names (GLOBAL/SESSION/LOCAL) in two-part dotted system variables must be rejected.
	for _, tc := range []struct {
		sql     string
		sqlMode string
	}{
		{sql: "SELECT @@GLOBAL.GLOBAL.sql_mode"},
		{sql: "SELECT @@GLOBAL.`GLOBAL`.sql_mode"},
		{sql: `SELECT @@GLOBAL."GLOBAL".sql_mode`, sqlMode: "ANSI_QUOTES"},
		{sql: "SELECT @@GLOBAL.SESSION.sql_mode"},
		{sql: "SELECT @@GLOBAL.`SESSION`.sql_mode"},
		{sql: "SELECT @@GLOBAL.LOCAL.sql_mode"},
		{sql: "SELECT @@SESSION.`LOCAL`.sql_mode"},
		{sql: "SET @@GLOBAL.GLOBAL.sql_mode = 1"},
		{sql: "SET @@PERSIST.GLOBAL.sql_mode = 1"},
		{sql: "SET @@PERSIST_ONLY.SESSION.sql_mode = 1"},
		{sql: "SELECT @@GLOBAL.GLOBAL.123"},
	} {
		_, _, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, 1024)
		require.Error(t, err, tc.sql)
		_, _, err = testDigestTokens(ctx, tc.sql, tc.sqlMode, 1024)
		require.Error(t, err, tc.sql)
	}

	// Single-component scoped names, PERSIST/PERSIST_ONLY as first component, and scope names as second component remain valid.
	for _, tc := range []struct {
		sql      string
		wantText string
	}{
		{sql: "SELECT @@GLOBAL.GLOBAL", wantText: "SELECT @@GLOBAL . `GLOBAL`"},
		{sql: "SELECT @@GLOBAL.`GLOBAL`", wantText: "SELECT @@GLOBAL . `GLOBAL`"},
		{sql: "SELECT @@GLOBAL.SESSION", wantText: "SELECT @@GLOBAL . `SESSION`"},
		{sql: "SELECT @@GLOBAL.LOCAL", wantText: "SELECT @@GLOBAL . `LOCAL`"},
		{sql: "SELECT @@GLOBAL.PERSIST.sql_mode", wantText: "SELECT @@GLOBAL . `PERSIST` . `sql_mode`"},
		{sql: "SELECT @@GLOBAL.PERSIST_ONLY.sql_mode", wantText: "SELECT @@GLOBAL . `PERSIST_ONLY` . `sql_mode`"},
		{sql: "SELECT @@GLOBAL.validate_password.GLOBAL", wantText: "SELECT @@GLOBAL . `validate_password` . `GLOBAL`"},
		{sql: "SELECT @@GLOBAL.validate_password.SESSION", wantText: "SELECT @@GLOBAL . `validate_password` . `SESSION`"},
	} {
		gotText, _, err := ComputeStatementDigestText(ctx, tc.sql, "", 1024)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.wantText, gotText, tc.sql)
	}
}

func TestDigestUnquotedKeywordsAndNationalStrings(t *testing.T) {
	ctx := context.Background()

	// Unquoted MySQL keywords that MatrixOne lexes as ID must emit as uppercase
	// MySQL keyword tokens, while explicitly quoted and dot-qualified forms stay
	// quoted identifiers.
	for _, tc := range []struct {
		name     string
		sql      string
		sqlMode  string
		wantText string
	}{
		{
			name:     "unquoted DUAL uppercase",
			sql:      "SELECT 1 FROM DUAL",
			wantText: "SELECT ? FROM DUAL",
		},
		{
			name:     "unquoted dual lowercase",
			sql:      "SELECT 1 FROM dual",
			wantText: "SELECT ? FROM DUAL",
		},
		{
			name:     "backtick-quoted DUAL stays identifier",
			sql:      "SELECT 1 FROM `DUAL`",
			wantText: "SELECT ? FROM `DUAL`",
		},
		{
			name:     "ANSI_QUOTES double-quoted DUAL stays identifier",
			sql:      `SELECT 1 FROM "DUAL"`,
			sqlMode:  "ANSI_QUOTES",
			wantText: "SELECT ? FROM `DUAL`",
		},
		{
			name:     "dot-qualified dual stays identifier",
			sql:      "SELECT t.dual FROM t",
			wantText: "SELECT `t` . `dual` FROM `t`",
		},
		{
			name:     "schema-qualified table dual stays identifier",
			sql:      "SELECT 1 FROM db.dual",
			wantText: "SELECT ? FROM `db` . `dual`",
		},
		{
			name:     "SQL-mode sensitive function without paren stays identifier",
			sql:      "SELECT count FROM t",
			wantText: "SELECT `count` FROM `t`",
		},
		{
			name:     "adjacent uppercase national string literal",
			sql:      "SELECT N'hello'",
			wantText: "SELECT ?",
		},
		{
			name:     "adjacent lowercase national string literal",
			sql:      "SELECT n'hello'",
			wantText: "SELECT ?",
		},
		{
			name:     "adjacent national string with escaped quote",
			sql:      "SELECT N'it\\'s ok'",
			wantText: "SELECT ?",
		},
		{
			name:     "national string inside IN list collapses",
			sql:      "SELECT a FROM t WHERE b IN (N'x', n'y', 'z')",
			wantText: "SELECT `a` FROM `t` WHERE `b` IN (...)",
		},
		{
			name:     "whitespace-separated N alias stays identifier plus string",
			sql:      "SELECT N 'hello' FROM t",
			wantText: "SELECT `N` ? FROM `t`",
		},
		{
			name:     "whitespace-separated n alias stays identifier plus string",
			sql:      "SELECT n 'hello' FROM t",
			wantText: "SELECT `n` ? FROM `t`",
		},
		{
			name:     "dot-qualified N followed by string alias stays identifier",
			sql:      "SELECT t.N'hello' FROM t",
			wantText: "SELECT `t` . `N` ? FROM `t`",
		},
		{
			name:     "double-quoted string after N is not national string",
			sql:      `SELECT N"hello" FROM t`,
			wantText: "SELECT `N` ? FROM `t`",
		},
		{
			name:     "double-quoted alias after N under ANSI_QUOTES",
			sql:      `SELECT N"hello" FROM t`,
			sqlMode:  "ANSI_QUOTES",
			wantText: "SELECT `N` `hello` FROM `t`",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, isNull, err := ComputeStatementDigestText(ctx, tc.sql, tc.sqlMode, 1024)
			require.NoError(t, err)
			require.False(t, isNull)
			require.Equal(t, tc.wantText, got)
		})
	}

	// Token-stream equivalence: N'hello', n'hello', and 'hello' produce the same digest tokens.
	hNatUpper, _, err := testDigestTokens(ctx, "SELECT N'hello'", "", 1024)
	require.NoError(t, err)
	hNatLower, _, err := testDigestTokens(ctx, "SELECT n'hello'", "", 1024)
	require.NoError(t, err)
	hPlain, _, err := testDigestTokens(ctx, "SELECT 'hello'", "", 1024)
	require.NoError(t, err)
	require.Equal(t, hPlain, hNatUpper)
	require.Equal(t, hPlain, hNatLower)

	// Unquoted DUAL and quoted `DUAL` must produce distinct token streams.
	hDualKw, _, err := testDigestTokens(ctx, "SELECT 1 FROM DUAL", "", 1024)
	require.NoError(t, err)
	hDualQuoted, _, err := testDigestTokens(ctx, "SELECT 1 FROM `DUAL`", "", 1024)
	require.NoError(t, err)
	require.NotEqual(t, hDualKw, hDualQuoted)

	// Unterminated national string literal fails with parse error.
	_, _, err = ComputeStatementDigestText(ctx, "SELECT N'unterminated", "", 1024)
	require.Error(t, err)
}
