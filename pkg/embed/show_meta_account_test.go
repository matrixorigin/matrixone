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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	parser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

func testShowMetaAccount(t *testing.T, connect func(*testing.T, context.Context, string) *sql.Conn, port int64, internal executor.SQLExecutor) {
	login := func(t *testing.T, ctx context.Context, name, password, denial string) {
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
	check := func(t *testing.T, ctx context.Context, conn *sql.Conn, name, host, status string) {
		t.Helper()
		var storedHost, storedStatus string
		require.NoError(t, conn.QueryRowContext(ctx,
			"select user_host, status from mo_catalog.mo_user where user_name = ?", name).Scan(&storedHost, &storedStatus))
		assert.Equal(t, host, storedHost)
		assert.Equal(t, status, storedStatus)
	}
	// Verify the client-visible spelling, parsed identity and persisted bytes
	// independently. Keep the fresh credential out of assertion messages.
	replay := func(t *testing.T, ctx context.Context, conn *sql.Conn, name, host, status, target, mode string) string {
		t.Helper()
		check(t, ctx, conn, name, host, status)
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
		check(t, ctx, conn, name, host, status)
		return user.AuthOption.Str.(*tree.NumVal).String()
	}

	runShowMetaCase(t, "temporary_lock_replay", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		// The default zero delay expires a temporary lock immediately.
		// Permanent locks require an explicit administrative unlock.
		mustExecAll(t, ctx, admin, "create user meta_tmp identified by 'before' lock")
		tmp := replay(t, ctx, admin, "meta_tmp", "localhost", "lock", "meta_tmp", "")
		login(t, ctx, "sys#meta_tmp#public", tmp, "")
	})
	runShowMetaCase(t, "permanent_lock_replay", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create user meta_perm identified by 'before'", "alter user meta_perm lock")
		perm := replay(t, ctx, admin, "meta_perm", "localhost", "forbid", "meta_perm", "")
		login(t, ctx, "sys#meta_perm#public", perm, "user is locked")
		mustExecAll(t, ctx, admin, "alter user meta_perm unlock")
		login(t, ctx, "sys#meta_perm#public", perm, "")
	})

	runShowMetaCase(t, "rotate_and_unlock", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin, "create user meta_rotate identified by 'first'", "alter user meta_rotate lock")
		const name = "sys#meta_rotate#public"
		login(t, ctx, name, "first", "user is locked")
		t.Run("wrong_host", func(t *testing.T) {
			mustExecAll(t, ctx, admin, "create user meta_wrong identified by 'before'", "alter user meta_wrong lock")
			_, err := admin.ExecContext(ctx, "alter user meta_wrong@other identified by 'after' account unlock")
			assert.Error(t, err)
			check(t, ctx, admin, "meta_wrong", "localhost", "forbid")
		})
		mustExecAll(t, ctx, admin, "alter user meta_rotate@LOCALHOST identified by 'second' account unlock")
		check(t, ctx, admin, "meta_rotate", "localhost", "unlock")
		login(t, ctx, name, "first", "check password failed")
		login(t, ctx, name, "second", "")
		mustExecAll(t, ctx, admin, "alter user meta_rotate lock", "alter user meta_rotate identified by 'third' unlock")
		login(t, ctx, name, "second", "check password failed")
		login(t, ctx, name, "third", "")
	})

	runShowMetaCase(t, "alter_auth_options", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, admin,
			"create user meta_auth_opt identified by 'before'",
			"alter user meta_auth_opt lock",
		)
		check(t, ctx, admin, "meta_auth_opt", "localhost", "forbid")
		login(t, ctx, "sys#meta_auth_opt#public", "before", "user is locked")
		for _, tc := range []struct {
			name, sql, wantErr string
		}{
			{"random_password", "alter user meta_auth_opt identified by random password", "password is empty string"},
			{"random_password_unlock", "alter user meta_auth_opt identified by random password account unlock", "password is empty string"},
			{"empty_password", "alter user meta_auth_opt identified by ''", "password is empty string"},
			{"empty_password_unlock", "alter user meta_auth_opt identified by '' account unlock", "password is empty string"},
			{"with_plugin", "alter user meta_auth_opt identified with 'ssl_plugin'", "only support password verification now"},
			{"with_empty_plugin_unlock", "alter user meta_auth_opt identified with '' account unlock", "only support password verification now"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := admin.ExecContext(ctx, tc.sql)
				require.ErrorContains(t, err, tc.wantErr)
				check(t, ctx, admin, "meta_auth_opt", "localhost", "forbid")
			})
		}
		mustExecAll(t, ctx, admin, "alter user meta_auth_opt unlock")
		check(t, ctx, admin, "meta_auth_opt", "localhost", "unlock")
		login(t, ctx, "sys#meta_auth_opt#public", "before", "")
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
		runShowMetaCase(t, "host_"+tc.name, func(t *testing.T, ctx context.Context) {
			admin := connect(t, ctx, "dump:111")
			name := "meta_host_" + tc.name
			mustExecAll(t, ctx, admin, "create user "+name+"@"+tc.literal+" identified by 'original'")
			replay(t, ctx, admin, name, tc.stored, "unlock", name+"@"+tc.lookup, "")
		})
	}

	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
		runShowMetaCase(t, "host_backslash"+strings.ToLower(mode), func(t *testing.T, ctx context.Context) {
			admin := connect(t, ctx, "dump:111")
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
			replay(t, ctx, admin, name, host, "unlock", name+"@"+sqlquote.StringWithMode(host, mode != ""), mode)
		})
	}
	runShowMetaCase(t, "username_backslash", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
		const name = `meta\name`
		mustExecAll(t, ctx, admin, "set sql_mode = ''", `create user 'meta\\name' identified by 'before'`)
		pwd := replay(t, ctx, admin, name, "localhost", "unlock", `'meta\\name'`, "")
		login(t, ctx, "sys#"+name+"#public", pwd, "")
	})

	runShowMetaCase(t, "tenant_admin_identity", func(t *testing.T, ctx context.Context) {
		sys := connect(t, ctx, "dump:111")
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
		conn := connect(t, ctx, `meta_spelling#ad\name#accountadmin:111`)
		var ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "show create user current_user()").Scan(&ddl))
		assert.True(t, strings.Contains(ddl, `'ad\\name'`))

		mustExecAll(t, ctx, sys, `alter account meta_spelling admin_name 'ad\\name' identified by '222'`)
		login(t, ctx, `meta_spelling#ad\name#accountadmin`, "111", "check password failed")
		conn2 := connect(t, ctx, `meta_spelling#ad\name#accountadmin:222`)
		var ddl2 string
		require.NoError(t, conn2.QueryRowContext(ctx, "show create user current_user()").Scan(&ddl2))
		assert.True(t, strings.Contains(ddl2, `'ad\\name'`))
		_, err := sys.ExecContext(ctx, `alter account meta_spelling admin_name 'a"b' identified by '333'`)
		require.Error(t, err)
	})

	runShowMetaCase(t, "literal_grantee", func(t *testing.T, ctx context.Context) {
		admin := connect(t, ctx, "dump:111")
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

	runShowMetaCase(t, "password_policy", func(t *testing.T, ctx context.Context) {
		// validate_password variables are global within the account.
		sys := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, sys, "create account meta_policy admin_name 'admin' identified by '111'")
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			mustExecAll(t, cleanup, sys, "drop account meta_policy")
		})
		admin := connect(t, ctx, "meta_policy#admin#accountadmin:111")
		mustExecAll(t, ctx, admin, "set global validate_password='ON'",
			"set global validate_password.policy=0",
			"set global validate_password.changed_characters_percentage=100",
			"create user meta_alpha identified by 'alphabeta'",
			"create user meta_guard identified by 'wordonly'", "alter user meta_guard lock")
		pwd := replay(t, ctx, admin, "meta_alpha", "localhost", "unlock", "meta_alpha", "")
		login(t, ctx, "meta_policy#meta_alpha#public", pwd, "")
		_, err := admin.ExecContext(ctx, "alter user meta_guard identified by 'badvalue1' account unlock")
		require.ErrorContains(t, err, "changed characters")
		check(t, ctx, admin, "meta_guard", "localhost", "forbid")
		mustExecAll(t, ctx, admin, "alter user meta_guard unlock")
		login(t, ctx, "meta_policy#meta_guard#public", "wordonly", "")

		mustExecAll(t, ctx, admin, "set global validate_password.policy=1")
		_, err = admin.ExecContext(ctx, "show create user meta_guard")
		require.ErrorContains(t, err, "password policy")
		mustExecAll(t, ctx, admin, "set global validate_password.changed_characters_percentage=90",
			"set global validate_password.length=48", "set global validate_password.mixed_case_count=4",
			"set global validate_password.number_count=4", "set global validate_password.special_char_count=2")
		pwd = replay(t, ctx, admin, "meta_guard", "localhost", "unlock", "meta_guard", "")
		login(t, ctx, "meta_policy#meta_guard#public", pwd, "")
	})

	runShowMetaCase(t, "literal_role_catalog", func(t *testing.T, ctx context.Context) {
		sys := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, sys, "create account meta_role_iso admin_name 'admin' identified by '111'")
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			mustExecAll(t, cleanup, sys, "drop account meta_role_iso")
		})
		admin := connect(t, ctx, "meta_role_iso#admin#accountadmin:111")
		mustExecAll(t, ctx, admin,
			"set sql_mode = ''",
			"create user qa_alex identified by 'fixture'",
			"create role qa_marker",
			`create role 'qa_a\\lex'`,
		)

		var alexID int64
		var alexHex string
		require.NoError(t, admin.QueryRowContext(ctx,
			"select user_id, hex(user_name) from mo_catalog.mo_user where user_name = 'qa_alex'").Scan(&alexID, &alexHex))
		assert.Equal(t, "71615F616C6578", strings.ToUpper(alexHex))

		var markerID int64
		require.NoError(t, admin.QueryRowContext(ctx,
			"select role_id from mo_catalog.mo_role where role_name = 'qa_marker'").Scan(&markerID))

		var roleIDs []int64
		var roleHexes []string
		func() {
			rows, err := admin.QueryContext(ctx,
				`select role_id, hex(role_name) from mo_catalog.mo_role where role_name in ('qa_alex', 'qa_a\\lex') order by role_id`)
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var id int64
				var hexName string
				require.NoError(t, rows.Scan(&id, &hexName))
				roleIDs = append(roleIDs, id)
				roleHexes = append(roleHexes, strings.ToUpper(hexName))
			}
			require.NoError(t, rows.Err())
		}()
		require.Len(t, roleIDs, 1)
		roleID := roleIDs[0]
		require.Equal(t, []string{"71615F615C6C6578"}, roleHexes)

		checkMarkerGrants := func(wantUsers, wantRoles int) {
			t.Helper()
			var users, roles int
			require.NoError(t, admin.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_user_grant where role_id = ? and user_id = ?", markerID, alexID).Scan(&users))
			require.NoError(t, admin.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_role_grant where granted_id = ? and grantee_id = ?", markerID, roleID).Scan(&roles))
			assert.Equal(t, wantUsers, users)
			assert.Equal(t, wantRoles, roles)
		}

		mustExecAll(t, ctx, admin, "grant qa_marker to qa_alex")
		checkMarkerGrants(1, 0)
		mustExecAll(t, ctx, admin, `grant qa_marker to 'qa_a\\lex'`)
		checkMarkerGrants(1, 1)
		mustExecAll(t, ctx, admin, "revoke qa_marker from qa_alex")
		checkMarkerGrants(0, 1)
		mustExecAll(t, ctx, admin, `revoke qa_marker from 'qa_a\\lex'`)
		checkMarkerGrants(0, 0)

		mustExecAll(t, ctx, admin, "create database r3db", "create table r3db.t (id int)", `grant select on table r3db.t to 'qa_a\\lex'`)
		var privRoleHex string
		require.NoError(t, admin.QueryRowContext(ctx,
			"select hex(role_name) from mo_catalog.mo_role_privs where role_id = ? and privilege_name = 'select'", roleID).Scan(&privRoleHex))
		assert.Equal(t, "71615F615C6C6578", strings.ToUpper(privRoleHex))
		mustExecAll(t, ctx, admin, `revoke select on table r3db.t from 'qa_a\\lex'`)
		var privCount int
		require.NoError(t, admin.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_role_privs where role_id = ?", roleID).Scan(&privCount))
		assert.Zero(t, privCount)

		mustExecAll(t, ctx, admin, `grant 'qa_a\\lex' to qa_alex`)
		alexConn := connect(t, ctx, "meta_role_iso#qa_alex#public:fixture")
		mustExecAll(t, ctx, alexConn, `set role 'qa_a\\lex'`)
		login(t, ctx, `meta_role_iso#qa_alex#qa_a\lex`, "fixture", "")

		mustExecAll(t, ctx, admin, "create user qa_def identified by 'fixture' default role `qa_a\\lex`")
		var defDDL string
		require.NoError(t, admin.QueryRowContext(ctx, "show create user qa_def").Scan(&defDDL))
		assert.Contains(t, defDDL, "DEFAULT ROLE `qa_a\\lex`")
		defPwd := replay(t, ctx, admin, "qa_def", "localhost", "unlock", "qa_def", "")
		var storedDefaultRole int64
		require.NoError(t, admin.QueryRowContext(ctx,
			"select default_role from mo_catalog.mo_user where user_name = 'qa_def'").Scan(&storedDefaultRole))
		assert.Equal(t, roleID, storedDefaultRole)
		login(t, ctx, `meta_role_iso#qa_def#qa_a\lex`, defPwd, "")

		mustExecAll(t, ctx, admin, `alter role 'qa_a\\lex' rename to qa_role_tmp`)
		var renamedName string
		require.NoError(t, admin.QueryRowContext(ctx,
			"select role_name from mo_catalog.mo_role where role_id = ?", roleID).Scan(&renamedName))
		assert.Equal(t, "qa_role_tmp", renamedName)

		mustExecAll(t, ctx, admin, `alter role qa_role_tmp rename to 'qa_a\\lex'`)
		var restoredHex string
		require.NoError(t, admin.QueryRowContext(ctx,
			"select hex(role_name) from mo_catalog.mo_role where role_id = ?", roleID).Scan(&restoredHex))
		assert.Equal(t, "71615F615C6C6578", strings.ToUpper(restoredHex))

		_, err := admin.ExecContext(ctx, `alter role 'qa_a\\lex' rename to qa_alex`)
		assert.Error(t, err)

		mustExecAll(t, ctx, admin, `drop role 'qa_a\\lex'`)
		for _, q := range []struct {
			sql  string
			args []any
		}{
			{`select count(*) from mo_catalog.mo_role where role_id = ? or role_name in ('qa_alex', 'qa_a\\lex')`, []any{roleID}},
			{"select count(*) from mo_catalog.mo_user_grant where role_id = ?", []any{roleID}},
			{"select count(*) from mo_catalog.mo_role_grant where granted_id = ? or grantee_id = ?", []any{roleID, roleID}},
			{"select count(*) from mo_catalog.mo_role_privs where role_id = ?", []any{roleID}},
		} {
			var n int
			require.NoError(t, admin.QueryRowContext(ctx, q.sql, q.args...).Scan(&n), q.sql)
			assert.Zero(t, n, q.sql)
		}
	})

	runShowMetaCase(t, "tenant_admin_quotes", func(t *testing.T, ctx context.Context) {
		sys := connect(t, ctx, "dump:111")
		t.Run("single_quote", func(t *testing.T) {
			mustExecAll(t, ctx, sys, "create account meta_quote admin_name 'o''brien' identified by '111'")
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				mustExecAll(t, cleanup, sys, "drop account meta_quote")
			})
			var accountID uint32
			var storedAdmin string
			require.NoError(t, sys.QueryRowContext(ctx,
				"select account_id, admin_name from mo_catalog.mo_account where account_name = 'meta_quote'").Scan(&accountID, &storedAdmin))
			assert.Equal(t, "o'brien", storedAdmin)

			res, err := internal.Exec(defines.AttachAccountId(ctx, accountID),
				"select user_name from mo_catalog.mo_user order by user_id",
				executor.Options{}.WithAccountID(accountID).WithWaitCommittedLogApplied())
			require.NoError(t, err)
			defer res.Close()
			var storedUsers []string
			res.ReadRows(func(_ int, cols []*vector.Vector) bool {
				for _, raw := range executor.GetBytesRows(cols[0]) {
					storedUsers = append(storedUsers, string(raw))
				}
				return true
			})
			assert.Equal(t, []string{"o'brien"}, storedUsers)
		})
		t.Run("double_quote", func(t *testing.T) {
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				mustExecAll(t, cleanup, sys, "drop account if exists meta_dquote")
			})
			_, err := sys.ExecContext(ctx, `create account meta_dquote admin_name 'a"b' identified by '111'`)
			require.Error(t, err)
			var count int
			require.NoError(t, sys.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_account where account_name = 'meta_dquote'").Scan(&count))
			assert.Zero(t, count)
		})
	})

	runShowMetaCase(t, "suspended_reopened_account_admin", func(t *testing.T, ctx context.Context) {
		sys := connect(t, ctx, "dump:111")
		mustExecAll(t, ctx, sys,
			"create account meta_susp admin_name 'admin' identified by '111' suspend",
			"alter account meta_susp open",
		)
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			mustExecAll(t, cleanup, sys, "drop account meta_susp")
		})
		conn := connect(t, ctx, "meta_susp#admin#accountadmin:111")
		check(t, ctx, conn, "admin", "localhost", "suspend")
		rows, err := conn.QueryContext(ctx, "show create user current_user()")
		require.NoError(t, err)
		defer rows.Close()
		columns, err := rows.Columns()
		require.NoError(t, err)
		assert.Equal(t, []string{"CREATE USER for admin@localhost"}, columns)
		var ddl string
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&ddl))
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		assert.True(t, strings.HasSuffix(ddl, " ACCOUNT UNLOCK"), ddl)
		stmt, err := parser.ParseOne(ctx, ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		user := stmt.(*tree.CreateUser).Users[0]
		assert.Equal(t, "admin", user.Username)
		assert.Equal(t, "localhost", user.Hostname)
	})
}
