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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// MySQL 8.0 account DDL names the authentication plugin before the password
// (#34278). The plugin is kept on the AST; the password stays masked.
func TestIdentifiedWithPluginByPassword(t *testing.T) {
	cases := []struct {
		input, output, plugin string
	}{
		{
			input:  "CREATE USER 'u1'@'%' IDENTIFIED WITH caching_sha2_password BY 'secret'",
			output: "create user u1 identified with caching_sha2_password by '******'",
			plugin: "caching_sha2_password",
		},
		{
			input:  "create user u2 identified with mysql_native_password by 'secret'",
			output: "create user u2 identified with mysql_native_password by '******'",
			plugin: "mysql_native_password",
		},
		{
			input:  "create user u3 identified with 'sha256_password' by 'secret'",
			output: "create user u3 identified with sha256_password by '******'",
			plugin: "sha256_password",
		},
		{
			input:  "alter user u1 identified with caching_sha2_password by 'secret2'",
			output: "alter user u1 identified with caching_sha2_password by '******'",
			plugin: "caching_sha2_password",
		},
	}
	for _, c := range cases {
		stmt, err := ParseOne(context.Background(), c.input, 1)
		require.NoError(t, err, c.input)
		require.Equal(t, c.output, tree.String(stmt, dialect.MYSQL), c.input)
		var users []*tree.User
		switch st := stmt.(type) {
		case *tree.CreateUser:
			users = st.Users
		case *tree.AlterUser:
			users = st.Users
		default:
			t.Fatalf("unexpected statement %T", stmt)
		}
		require.Len(t, users, 1)
		require.NotNil(t, users[0].AuthOption)
		require.Equal(t, tree.AccountIdentifiedByPassword, users[0].AuthOption.Typ)
		require.Equal(t, c.plugin, users[0].AuthOption.AuthPlugin)
	}

	// An explicitly empty plugin name is kept, not read as "no WITH clause".
	stmt, err := ParseOne(context.Background(), "create user u6 identified with '' by 'secret'", 1)
	require.NoError(t, err)
	opt := stmt.(*tree.CreateUser).Users[0].AuthOption
	require.True(t, opt.AuthPluginSet)
	require.Empty(t, opt.AuthPlugin)
	require.Equal(t, "create user u6 identified with '' by '******'", tree.String(stmt, dialect.MYSQL))

	// The existing forms keep their meaning.
	stmt, err = ParseOne(context.Background(), "create user u4 identified by 'secret'", 1)
	require.NoError(t, err)
	require.Equal(t, "create user u4 identified by '******'", tree.String(stmt, dialect.MYSQL))
	require.Empty(t, stmt.(*tree.CreateUser).Users[0].AuthOption.AuthPlugin)
	require.False(t, stmt.(*tree.CreateUser).Users[0].AuthOption.AuthPluginSet)
	stmt, err = ParseOne(context.Background(), "create user u5 identified with 'abc'", 1)
	require.NoError(t, err)
	require.Equal(t, tree.AccountIdentifiedWithSSL, stmt.(*tree.CreateUser).Users[0].AuthOption.Typ)
}
