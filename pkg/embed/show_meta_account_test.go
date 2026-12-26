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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	parser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func testShowMetaAccount(t *testing.T, ctx context.Context, connect func(*testing.T, string) *sql.Conn, port int64) {
	login := func(t *testing.T, name, password, denial string) {
		t.Helper()
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd = name, password
		cfg.Net, cfg.Addr = "tcp", fmt.Sprintf("127.0.0.1:%d", port)
		driver, err := mysql.NewConnector(cfg)
		require.NoError(t, err)
		db := sql.OpenDB(driver)
		defer db.Close()
		err = db.PingContext(ctx)
		if denial == "" {
			assert.NoError(t, err)
			return
		}
		var e *mysql.MySQLError
		if assert.ErrorAs(t, err, &e) {
			assert.Contains(t, e.Message, denial)
		}
	}
	check := func(t *testing.T, conn *sql.Conn, name, host, status string) {
		t.Helper()
		var storedHost, storedStatus string
		require.NoError(t, conn.QueryRowContext(ctx,
			"select user_host, status from mo_catalog.mo_user where user_name = ?", name).Scan(&storedHost, &storedStatus))
		assert.Equal(t, host, storedHost)
		assert.Equal(t, status, storedStatus)
	}
	// Verify the client-visible spelling, parsed identity and persisted bytes
	// independently. Keep the fresh credential out of assertion messages.
	replay := func(t *testing.T, conn *sql.Conn, name, host, status, target, mode string) string {
		t.Helper()
		check(t, conn, name, host, status)
		rows, err := conn.QueryContext(ctx, "show create user "+target)
		require.NoError(t, err)
		defer rows.Close()
		columns, err := rows.Columns()
		require.NoError(t, err)
		assert.Equal(t, []string{"CREATE USER for " + name + "@" + host}, columns)
		var ddl string
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&ddl))
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())

		stmt, err := parser.ParseOneWithSQLMode(ctx, ddl, 1, mode)
		require.True(t, err == nil, "invalid SHOW CREATE USER DDL")
		defer stmt.Free()
		user := stmt.(*tree.CreateUser).Users[0]
		assert.Equal(t, name, user.Username)
		assert.Equal(t, host, user.Hostname)
		if status == "lock" {
			assert.True(t, strings.HasSuffix(ddl, " LOCK") && !strings.HasSuffix(ddl, " ACCOUNT LOCK"))
		} else if status == "forbid" {
			assert.True(t, strings.HasSuffix(ddl, " ACCOUNT LOCK"))
		}
		mustExecAll(t, ctx, conn, "drop user "+sqlquote.StringWithMode(name, mode == "NO_BACKSLASH_ESCAPES"))
		_, err = conn.ExecContext(ctx, ddl)
		if err != nil {
			t.Fatalf("SHOW CREATE USER replay failed (letter percentage rejected: %t)", strings.Contains(err.Error(), "changed characters"))
		}
		check(t, conn, name, host, status)
		return user.AuthOption.Str.(*tree.NumVal).String()
	}

	t.Run("temporary_lock_replay", func(t *testing.T) {
		admin := connect(t, "dump:111")
		// The default zero delay expires a temporary lock immediately.
		// Permanent locks require an explicit administrative unlock.
		mustExecAll(t, ctx, admin, "create user meta_tmp identified by 'before' lock")
		tmp := replay(t, admin, "meta_tmp", "localhost", "lock", "meta_tmp", "")
		login(t, "sys#meta_tmp#public", tmp, "")
	})
	t.Run("permanent_lock_replay", func(t *testing.T) {
		admin := connect(t, "dump:111")
		mustExecAll(t, ctx, admin, "create user meta_perm identified by 'before'", "alter user meta_perm lock")
		perm := replay(t, admin, "meta_perm", "localhost", "forbid", "meta_perm", "")
		login(t, "sys#meta_perm#public", perm, "user is locked")
		mustExecAll(t, ctx, admin, "alter user meta_perm unlock")
		login(t, "sys#meta_perm#public", perm, "")
	})

	t.Run("rotate_and_unlock", func(t *testing.T) {
		admin := connect(t, "dump:111")
		mustExecAll(t, ctx, admin, "create user meta_rotate identified by 'first'", "alter user meta_rotate lock")
		const name = "sys#meta_rotate#public"
		login(t, name, "first", "user is locked")
		t.Run("wrong_host", func(t *testing.T) {
			mustExecAll(t, ctx, admin, "create user meta_wrong identified by 'before'", "alter user meta_wrong lock")
			_, err := admin.ExecContext(ctx, "alter user meta_wrong@other identified by 'after' account unlock")
			assert.Error(t, err)
			check(t, admin, "meta_wrong", "localhost", "forbid")
		})
		mustExecAll(t, ctx, admin, "alter user meta_rotate@LOCALHOST identified by 'second' account unlock")
		check(t, admin, "meta_rotate", "localhost", "unlock")
		login(t, name, "first", "check password failed")
		login(t, name, "second", "")
		mustExecAll(t, ctx, admin, "alter user meta_rotate lock", "alter user meta_rotate identified by 'third' unlock")
		login(t, name, "second", "check password failed")
		login(t, name, "third", "")
	})

	for _, tc := range []struct {
		name, literal, lookup, stored string
	}{
		{"case", "'Client.Test'", "'client.test'", "Client.Test"},
		{"local", "'%'", "LOCALHOST", "localhost"},
		{"local_quoted", "''", "'LOCALHOST'", "localhost"},
		{"default", "'%'", "''", "localhost"},
		{"quoted", "'a''b`c'", "'a''b`c'", "a'b`c"},
	} {
		t.Run("host_"+tc.name, func(t *testing.T) {
			admin := connect(t, "dump:111")
			name := "meta_host_" + tc.name
			mustExecAll(t, ctx, admin, "create user "+name+"@"+tc.literal+" identified by 'original'")
			replay(t, admin, name, tc.stored, "unlock", name+"@"+tc.lookup, "")
		})
	}

	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
		t.Run("host_backslash"+strings.ToLower(mode), func(t *testing.T) {
			admin := connect(t, "dump:111")
			name := "meta_slash"
			if mode != "" {
				name += "_raw"
			}
			// Inspect the source bytes separately so a broken CREATE writer
			// cannot mask an independent escape error in the replayed DDL.
			mustExecAll(t, ctx, admin, "set sql_mode = ''",
				"create user "+name+`@'lab\\\\node' identified by 'original'`)
			var host string
			require.NoError(t, admin.QueryRowContext(ctx, "select user_host from mo_catalog.mo_user where user_name = ?", name).Scan(&host))
			assert.Equal(t, `lab\\node`, host)
			mustExecAll(t, ctx, admin, "set sql_mode = '"+mode+"'")
			replay(t, admin, name, host, "unlock", name+"@"+sqlquote.StringWithMode(host, mode != ""), mode)
		})
	}
	t.Run("username_backslash", func(t *testing.T) {
		admin := connect(t, "dump:111")
		const name = `meta\name`
		mustExecAll(t, ctx, admin, "set sql_mode = ''", `create user 'meta\\name' identified by 'before'`)
		pwd := replay(t, admin, name, "localhost", "unlock", `'meta\\name'`, "")
		login(t, "sys#"+name+"#public", pwd, "")
	})

	t.Run("tenant_admin_identity", func(t *testing.T) {
		sys := connect(t, "dump:111")
		mustExecAll(t, ctx, sys, `create account meta_spelling admin_name 'ad\\name' identified by '111'`)
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			mustExecAll(t, cleanup, sys, "drop account meta_spelling")
		})
		var admin string
		require.NoError(t, sys.QueryRowContext(ctx,
			"select admin_name from mo_catalog.mo_account where account_name='meta_spelling'").Scan(&admin))
		assert.Equal(t, `ad\name`, admin)
		conn := connect(t, `meta_spelling#ad\name#accountadmin:111`)
		var ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "show create user current_user()").Scan(&ddl))
		assert.True(t, strings.Contains(ddl, `'ad\\name'`))
	})

	t.Run("literal_grantee", func(t *testing.T) {
		admin := connect(t, "dump:111")
		mustExecAll(t, ctx, admin, "create role meta_alex", "create role meta_granted",
			`create user 'meta_a\\lex' identified by 'pwd'`, `grant meta_granted to 'meta_a\\lex'`)
		checkGrants := func(want int) {
			t.Helper()
			var users, roles int
			require.NoError(t, admin.QueryRowContext(ctx,
				`select count(*) from mo_catalog.mo_user_grant g join mo_catalog.mo_user u on u.user_id=g.user_id
				join mo_catalog.mo_role r on r.role_id=g.role_id where r.role_name='meta_granted' and u.user_name='meta_a\\lex'`).Scan(&users))
			require.NoError(t, admin.QueryRowContext(ctx,
				`select count(*) from mo_catalog.mo_role_grant g join mo_catalog.mo_role r on r.role_id=g.granted_id
				where r.role_name='meta_granted'`).Scan(&roles))
			assert.Equal(t, want, users)
			assert.Zero(t, roles)
		}
		checkGrants(1)
		mustExecAll(t, ctx, admin, `revoke meta_granted from 'meta_a\\lex'`)
		checkGrants(0)
	})

	t.Run("password_policy", func(t *testing.T) {
		// validate_password variables are global within the account.
		sys := connect(t, "dump:111")
		mustExecAll(t, ctx, sys, "create account meta_policy admin_name 'admin' identified by '111'")
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			mustExecAll(t, cleanup, sys, "drop account meta_policy")
		})
		admin := connect(t, "meta_policy#admin#accountadmin:111")
		mustExecAll(t, ctx, admin, "set global validate_password='ON'",
			"set global validate_password.policy=0",
			"set global validate_password.changed_characters_percentage=100",
			"create user meta_alpha identified by 'alphabeta'",
			"create user meta_guard identified by 'wordonly'", "alter user meta_guard lock")
		pwd := replay(t, admin, "meta_alpha", "localhost", "unlock", "meta_alpha", "")
		login(t, "meta_policy#meta_alpha#public", pwd, "")
		_, err := admin.ExecContext(ctx, "alter user meta_guard identified by 'badvalue1' account unlock")
		require.ErrorContains(t, err, "changed characters")
		check(t, admin, "meta_guard", "localhost", "forbid")
		mustExecAll(t, ctx, admin, "alter user meta_guard unlock")
		login(t, "meta_policy#meta_guard#public", "wordonly", "")

		mustExecAll(t, ctx, admin, "set global validate_password.policy=1")
		_, err = admin.ExecContext(ctx, "show create user meta_guard")
		require.ErrorContains(t, err, "password policy")
		mustExecAll(t, ctx, admin, "set global validate_password.changed_characters_percentage=90",
			"set global validate_password.length=48", "set global validate_password.mixed_case_count=4",
			"set global validate_password.number_count=4", "set global validate_password.special_char_count=2")
		pwd = replay(t, admin, "meta_guard", "localhost", "unlock", "meta_guard", "")
		login(t, "meta_policy#meta_guard#public", pwd, "")
	})
}
