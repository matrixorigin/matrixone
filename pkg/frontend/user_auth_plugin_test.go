// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestApplyUserDDLPlugins(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	for _, tc := range []struct {
		name                 string
		options              string
		rejected, translated bool
	}{
		{"legacy", "identified by 'value'", false, false},
		{"native", "identified with mysql_native_password by 'value'", false, false},
		{"alias", "identified with 'CaChInG_Sha2_Password' by 'value'", false, true},
		{"mixed", "identified with mysql_native_password by 'a', v identified with sha256_password by 'b'", false, true},
		{"unknown", "identified with unknown_plugin by 'value'", true, false},
		{"empty", "identified with '' by 'value'", true, false},
		{"mixed invalid", "identified with caching_sha2_password by 'a', v identified with ' ' by 'b'", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses.resetDiagnostics()
			stmt, err := mysql.ParseOne(t.Context(), "create user u "+tc.options, 1)
			require.NoError(t, err)
			defer stmt.Free()
			users := stmt.(*tree.CreateUser).Users
			calls := 0
			err = applyUserDDL(t.Context(), ses, users, func() error {
				calls++
				return nil
			})
			if tc.rejected {
				require.Zero(t, calls)
				require.Error(t, err)
				require.Equal(t, moerr.ER_PLUGIN_IS_NOT_LOADED, err.(*moerr.Error).MySQLCode())
				require.Equal(t, "HY000", err.(*moerr.Error).SqlState())
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, calls)
			}
			info := ses.diagnosticsSnapshot()
			if tc.translated {
				require.Len(t, info.records, 1)
				require.Equal(t, moerr.ER_WARN_LEGACY_SYNTAX_CONVERTED, info.records[0].Code)
				require.Contains(t, info.records[0].Message, AuthNativePassword)
				ses.resetDiagnostics()
				failed := errors.New("user DDL failed")
				require.ErrorIs(t, applyUserDDL(t.Context(), ses, users, func() error { return failed }), failed)
				require.Zero(t, ses.statementWarningCount())
			} else {
				require.Zero(t, info.total)
			}
		})
	}
}

func TestUserPluginLogPaths(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	const sql = "alter user u identified with caching_sha2_password by 'test-value'"
	const safe = "alter user u identified with caching_sha2_password by '******'"
	require.Equal(t, safe, redactUserSQLForLogging(ses, sql))
	ses.SetPrepareStmt(t.Context(), "p", &PrepareStmt{Name: "p", Sql: sql})
	require.Equal(t, safe+" ; ", makeExecuteSql(t.Context(), ses, &tree.Execute{}, true, "p"))
	records, _ := (&UserInput{sql: sql + " invalid"}).parseErrorRecords(ses)
	require.Equal(t, []string{safe + " invalid"}, records)
}

func TestUserDDLPrepareDiagnostic(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	execCtx := &ExecCtx{reqCtx: t.Context(), ses: ses}
	defer execCtx.Close()
	for _, sql := range []string{
		"create user u identified with caching_sha2_password by 'test-value'",
		"alter user u identified with mysql_native_password by 'test-value'",
		"create user u identified by 'test-value'",
	} {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		_, err = createPrepareStmtInSession(execCtx, ses, ses, sql, stmt, stmt, "")
		var diag *moerr.Error
		require.ErrorAs(t, err, &diag)
		require.Equal(t, moerr.ER_UNSUPPORTED_PS, diag.MySQLCode())
		require.NotContains(t, err.Error(), "test-value")
	}
}
