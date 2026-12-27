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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestShowMetaRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		input, formatted, statementType string
	}{
		{"SHOW STORAGE ENGINES", "show engines", "Show Target"},
		{"SHOW CREATE PROCEDURE myproc", "show create procedure `myproc`", "Show Create Procedure"},
		{"SHOW CREATE PROCEDURE `select`.`p``q`", "show create procedure `select`.`p``q`", "Show Create Procedure"},
		{"SHOW CREATE USER", "show create user current_user()", "Show Create User"},
		{"SHOW CREATE USER CURRENT_USER", "show create user current_user()", "Show Create User"},
		{"SHOW CREATE USER CURRENT_USER()", "show create user current_user()", "Show Create User"},
		{"SHOW CREATE USER u", "show create user 'u'@'%'", "Show Create User"},
		{"SHOW CREATE USER 'current_user'", "show create user 'current_user'@'%'", "Show Create User"},
		{"SHOW CREATE USER u@host", "show create user 'u'@'host'", "Show Create User"},
		{`SHOW CREATE USER 'O''Brien'@'a\\b'`, `show create user 'O''Brien'@'a\\b'`, "Show Create User"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), tc.input, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, tc.statementType, stmt.GetStatementType())
			require.Equal(t, tree.QueryTypeOth, stmt.GetQueryType())
			if tc.statementType == "Show Target" {
				require.Equal(t, (&tree.ShowTarget{}).StmtKind(), stmt.StmtKind())
			} else {
				require.Equal(t, (&tree.ShowVariables{}).StmtKind(), stmt.StmtKind())
			}
			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, tc.formatted, formatted)
			replayed, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err)
			defer replayed.Free()
			require.Equal(t, stmt, replayed)
		})
	}
}

func TestShowMetaNoBackslashEscapes(t *testing.T) {
	const sql = `show create user 'a\b'@'x''y'`
	stmt, err := ParseOneWithSQLMode(context.Background(), sql, 1, "NO_BACKSLASH_ESCAPES")
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, sql, tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithNoBackslashEscape()))
}

func TestShowMetaInvalidSyntax(t *testing.T) {
	for _, sql := range []string{
		"show storage",
		"show create procedure",
		"show create procedure db.p()",
		"show create procedure a.b.c",
		"show create user current_user(1)",
		"show create user 'u' identified by 'secret'",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}

func TestShowMetaAccountState(t *testing.T) {
	// A bare CREATE USER lock is temporary, while ACCOUNT LOCK persists.
	// Formatting must preserve the distinction without revealing the password.
	for _, sql := range []string{
		"create user u identified by '******' lock",
		"create user u identified by '******' account lock",
		"create user u identified by '******' account unlock",
		"alter user u identified by '******' account unlock",
		"alter user u identified by '******' unlock",
		"alter user u account lock",
		"alter user u account unlock",
		"alter user u lock",
		"alter user u unlock",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), strings.ReplaceAll(sql, "******", "fixture"), 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, sql, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestShowMetaStaticFilters(t *testing.T) {
	for _, target := range []string{"engines", "storage engines", "privileges"} {
		for _, filter := range []string{" like 'missing'", " ilike 'missing'", " where false"} {
			for _, prefix := range []string{"", "prepare ps from "} {
				sql := prefix + "show " + target + filter
				stmt, err := ParseOne(context.Background(), sql, 1)
				if stmt != nil {
					stmt.Free()
				}
				require.Error(t, err, sql)
			}
		}
	}

	stmt, err := ParseOne(context.Background(), "show triggers like 'trg%'", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.NotNil(t, stmt.(*tree.ShowTarget).Like)
}
