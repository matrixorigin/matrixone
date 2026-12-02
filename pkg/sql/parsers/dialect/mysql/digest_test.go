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
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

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
			wantText: "SELECT `a` , `MyCol` FROM `myTbl` WHERE `id` = ? AND `name` = ?",
		},
		{
			name:     "trailing single semicolon stripped",
			sql:      "SELECT 1;",
			maxLen:   1024,
			wantText: "SELECT ?",
		},
		{
			name:     "null true false preserved as uppercase keywords",
			sql:      "SELECT null, true, false, 1",
			maxLen:   1024,
			wantText: "SELECT NULL , TRUE , FALSE , ?",
		},
		{
			name:     "unary sign folded with numeric literal while binary minus preserved",
			sql:      "SELECT -1, +2.5, a - 1",
			maxLen:   1024,
			wantText: "SELECT ? , ? , `a` - ?",
		},
		{
			name:     "hex bit charset introducer and placeholder",
			sql:      "SELECT 0x1a2b, X'ff', 0b101, B'10', _utf8mb4 'hi', ?",
			maxLen:   1024,
			wantText: "SELECT ? , ? , ? , ? , ? , ?",
		},
		{
			name:     "in list collapsed when multiple literals",
			sql:      "SELECT * FROM t WHERE a IN (1, 2, 3, 4)",
			maxLen:   1024,
			wantText: "SELECT * FROM `t` WHERE `a` IN ( ? /* , ... */ )",
		},
		{
			name:     "in list with single item not collapsed",
			sql:      "SELECT * FROM t WHERE a IN (1)",
			maxLen:   1024,
			wantText: "SELECT * FROM `t` WHERE `a` IN ( ? )",
		},
		{
			name:     "values multi-row collapsed",
			sql:      "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y'), (3, 'z')",
			maxLen:   1024,
			wantText: "INSERT INTO `t` ( `a` , `b` ) VALUES ( ? , ? ) /* , ... */",
		},
		{
			name:     "values heterogeneous tuples not collapsed",
			sql:      "INSERT INTO t (a, b) VALUES (1, 2), (3, a + 4)",
			maxLen:   1024,
			wantText: "INSERT INTO `t` ( `a` , `b` ) VALUES ( ? , ? ) , ( ? , `a` + ? )",
		},
		{
			name:     "scalar VALUES() inside function args not collapsed",
			sql:      "INSERT INTO t VALUES (1, 2) ON DUPLICATE KEY UPDATE a = COALESCE(VALUES(a), (b + 1)), b = IF(VALUES(b), (1), (2))",
			maxLen:   1024,
			wantText: "INSERT INTO `t` VALUES ( ? , ? ) ON DUPLICATE KEY UPDATE `a` = COALESCE ( VALUES ( `a` ) , ( `b` + ? ) ) , `b` = IF ( VALUES ( `b` ) , ( ? ) , ( ? ) )",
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
			name:     "utf8 multibyte truncation above and below 3 bytes",
			sql:      "SELECT 'x' AS 中文测试",
			maxLen:   16,
			wantText: "SELECT ? AS `...",
		},
		{
			name:     "utf8 short truncation maxLen <= 3",
			sql:      "SELECT 1",
			maxLen:   2,
			wantText: "SE",
		},
		{
			name:     "comments stripped and optimizer hint retained",
			sql:      "SELECT /*+ NO_RANGE_OPTIMIZATION(t) */ /* plain comment */ a -- line comment\nFROM t # hash comment",
			maxLen:   1024,
			wantText: "SELECT /*+ NO_RANGE_OPTIMIZATION(t) */ `a` FROM `t`",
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
			wantText: "SELECT @ `u` , @@ `max_digest_length` , `a` <=> `b` , `a` != `b` , `a` != `b` , `a` << ? , `a` >> ?",
		},
		{
			name:     "max_digest_length zero returns null",
			sql:      "SELECT 1",
			maxLen:   0,
			wantNull: true,
		},
		{
			name:     "truncation appends ellipsis within max_digest_length",
			sql:      "SELECT col1, col2, col3 FROM very_long_table_name",
			maxLen:   20,
			wantText: "SELECT `col1` , `...",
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
				require.LessOrEqual(t, len(gotText), tc.maxLen)
			}

			gotHash, hashNull, hashErr := ComputeStatementDigest(ctx, tc.sql, tc.sqlMode, tc.maxLen)
			require.NoError(t, hashErr)
			require.Equal(t, tc.wantNull, hashNull)
			if !tc.wantNull {
				sum := sha256.Sum256([]byte(gotText))
				require.Equal(t, hex.EncodeToString(sum[:]), gotHash)
				require.Equal(t, 64, len(gotHash))
				require.Equal(t, strings.ToLower(gotHash), gotHash)
			}
		})
	}
}

func TestComputeStatementDigestEquivalence(t *testing.T) {
	ctx := context.Background()
	h1, _, err := ComputeStatementDigest(ctx, "select a from t where b = 1 and c in (1, 2, 3)", "", 1024)
	require.NoError(t, err)
	h2, _, err := ComputeStatementDigest(ctx, "SELECT a FROM t WHERE b = 999 AND c IN (4, 5, 6, 7, 8);", "", 1024)
	require.NoError(t, err)
	require.Equal(t, h1, h2)
}
