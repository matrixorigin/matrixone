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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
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
