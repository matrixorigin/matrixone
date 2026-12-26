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

package frontend

import (
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestShowMetaAlterConcreteHost(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ses := newSes(gomock.NewController(t))
	t.Cleanup(ses.Close)
	const (
		name  = `u\name`
		match = `select user_id from mo_catalog.mo_user where user_name = 'u\\name' and lower(user_host) = lower('LAB\\node''s');`
		miss  = `select user_id from mo_catalog.mo_user where user_name = 'u\\name' and lower(user_host) = lower('other');`
	)
	legacy, err := getSqlForPasswordOfUser(ctx, name)
	require.NoError(t, err)
	admin, err := getSqlForCheckUserHasRole(ctx, rootName, moAdminRoleID)
	require.NoError(t, err)
	target, err := getSqlForCheckUserHasRole(ctx, name, moAdminRoleID)
	require.NoError(t, err)
	unlock := getSqlForUpdateUnlcokStatusOfUser(userStatusUnlock, name)
	for _, tc := range []struct {
		host     string
		ifExists bool
		want     []string
	}{
		{"other", false, []string{"begin", miss, "rollback;"}},
		{"other", true, []string{"begin", miss, "commit;"}},
		{`LAB\node's`, false, []string{"begin", match, admin, target, unlock, "commit;"}},
		{"%", false, []string{"begin", legacy, admin, target, unlock, "commit;"}},
	} {
		t.Run(tc.host, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[legacy] = newMrsForPasswordOfUser([][]any{{42, "", 1}})
			bh.sql2result[miss] = &MysqlResultSet{}
			bh.sql2result[match] = &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{42}}}
			bh.sql2result[admin] = newMrsForSqlForCheckUserHasRole([][]any{{0, 0}})
			bh.sql2result[target] = &MysqlResultSet{}
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()

			err := doAlterUser(ctx, ses, &alterUser{
				IfExists: tc.ifExists,
				Users:    []*user{{Username: name, Hostname: tc.host}},
				MiscOpt:  &tree.UserMiscOptionAccountUnlock{},
			})
			if tc.host == "other" && !tc.ifExists {
				require.ErrorContains(t, err, "Operation ALTER USER failed")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, bh.executedSQLs)
		})
	}
}

func TestShowMetaUserCatalogName(t *testing.T) {
	// Login, password history, and DROP USER's role guard must resolve the
	// literal username, including a backslash before an escape character.
	const name = `u\name`
	lookup, err := getSqlForPasswordOfUser(t.Context(), name)
	require.NoError(t, err)
	role, err := getSqlForCheckUserHasRole(t.Context(), name, moAdminRoleID)
	require.NoError(t, err)
	for _, sql := range []string{
		lookup, role, getLockInfoOfUserSql(name), getExpiredTimeOfUserSql(name),
		getPasswordHistotyOfUserSql(name), getSqlForUpdatePasswordHistoryOfUser("[]", name),
		getSqlForUpdateUnlcokStatusOfUser(userStatusUnlock, name),
		getSqlForUpdateLoginAttemptsOfUser(name), getSqlForUpdateLockTimeOfUser(name),
		getSqlForUpdateStatusLockOfUser(userStatusLock, name),
		getSqlForUpdateStatusLockOfUserForever(userStatusLockForever, name),
	} {
		require.Contains(t, sql, `user_name = "u\\name"`)
	}
}

func TestShowMetaAlterAuthOptions(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ses := newSes(gomock.NewController(t))
	t.Cleanup(ses.Close)
	lookup, err := getSqlForPasswordOfUser(ctx, "u1")
	require.NoError(t, err)
	admin, err := getSqlForCheckUserHasRole(ctx, rootName, moAdminRoleID)
	require.NoError(t, err)
	target, err := getSqlForCheckUserHasRole(ctx, "u1", moAdminRoleID)
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		sql     string
		wantErr string
		preTxn  bool
	}{
		{"random_password", "alter user u1 identified by random password", "password is empty string", false},
		{"random_password_unlock", "alter user u1 identified by random password account unlock", "password is empty string", false},
		{"empty_password", "alter user u1 identified by ''", "password is empty string", false},
		{"empty_password_unlock", "alter user u1 identified by '' account unlock", "password is empty string", false},
		{"with_plugin", "alter user u1 identified with 'ssl_plugin'", "only support password verification now", false},
		{"with_empty_plugin", "alter user u1 identified with ''", "only support password verification now", false},
		{"with_plugin_unlock", "alter user u1 identified with 'ssl_plugin' account unlock", "only support password verification now", false},
		{"with_empty_plugin_unlock", "alter user u1 identified with '' account unlock", "only support password verification now", false},
		{"random_password_lock", "alter user u1 identified by random password account lock", "not support identified with lock operation", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			au, ok := stmt.(*tree.AlterUser)
			require.True(t, ok)

			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[lookup] = newMrsForPasswordOfUser([][]any{{42, "", 1}})
			bh.sql2result[admin] = newMrsForSqlForCheckUserHasRole([][]any{{0, 0}})
			bh.sql2result[target] = &MysqlResultSet{}
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()

			err = handleAlterUser(ses, &ExecCtx{reqCtx: ctx, ses: ses, stmt: au}, au)
			require.ErrorContains(t, err, tc.wantErr)
			if tc.preTxn {
				require.Empty(t, bh.executedSQLs)
				return
			}
			require.Equal(t, []string{"begin", lookup, admin, target, "rollback;"}, bh.executedSQLs)
			for _, q := range bh.executedSQLs {
				require.False(t, strings.HasPrefix(strings.ToLower(q), "update "), "unexpected write: %s", q)
			}
		})
	}
}
