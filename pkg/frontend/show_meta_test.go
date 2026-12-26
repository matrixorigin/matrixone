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
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Exercise the frontend boundary so the same tests run on the pre-SHOW parser.
func TestShowMetaCatalog(t *testing.T) {
	const proc = "show create procedure db.p"
	const user = "show create user current_user"
	row := func(args string) []any {
		return []any{"db", "p", args, "sql", "begin select 'hello'; end", "", "utf8mb4", "utf8mb4_bin", "utf8mb4_bin"}
	}
	sentinel := errors.New("catalog unavailable")
	for _, tc := range []struct {
		name, sql string
		rows      [][]any
		failure   error
		want      string
	}{
		{"procedure", proc, [][]any{row("[]")}, nil, "''hello''"},
		{"current user", user, [][]any{{rootName, rootHost, userStatusLockForever, "app_role"}}, nil, "DEFAULT ROLE `app_role` ACCOUNT LOCK"},
		{"ambiguous", "show create procedure other.p", [][]any{row("[]"), row("[]")}, nil, ""},
		{"invalid status", user, [][]any{{rootName, rootHost, "unknown", ""}}, nil, ""},
		{"invalid json", proc, [][]any{row("{")}, nil, ""},
		{"invalid parameter", proc, [][]any{row("[{}]")}, nil, ""},
		{"invalid result", user, [][]any{{rootName}}, nil, ""},
		{"read error", user, nil, sentinel, ""},
		{"no database", "show create procedure p", nil, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			stmt, err := mysql.ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.True(t, nativeStatementNeedsAuthorization(stmt))
			require.NotNil(t, determinePrivilegeSetOfStatement(stmt))
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			t.Cleanup(ses.Close)
			ses.isInternal = true // Exercise catalog decoding independently of grant lookups.
			initTestSessionSysVars(ses)
			ses.SetMysqlResultSet(&MysqlResultSet{})
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			if tc.name != "no database" {
				bh.EXPECT().Close()
				bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
					require.NotContains(t, strings.ToLower(sql), "authentication_string")
					require.NotContains(t, strings.ToLower(sql), "password_history")
					if tc.sql == user {
						require.Contains(t, sql, "user_id")
					} else {
						require.Contains(t, sql, "mo_catalog.mo_stored_procedure")
						require.NotContains(t, sql, "definer")
					}
					return tc.failure
				})
				if tc.failure == nil {
					result := &MysqlResultSet{Data: tc.rows, Columns: make([]Column, len(tc.rows[0]))}
					bh.EXPECT().GetExecResultSet().Return([]any{result})
				}
			}
			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, ses: ses, stmt: stmt})
			if tc.want == "" {
				require.Error(t, err)
				if tc.failure != nil {
					require.ErrorIs(t, err, tc.failure)
				}
				if tc.name == "no database" {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB))
				}
				require.Zero(t, ses.GetMysqlResultSet().GetRowCount())
				return
			}
			require.NoError(t, err)
			results := ses.GetMysqlResultSet()
			require.Equal(t, uint64(1), results.GetRowCount())
			column := 0
			if tc.sql == proc {
				column = 2
			}
			ddl := results.Data[0][column].(string)
			require.Contains(t, ddl, tc.want)
			parsed, err := mysql.ParseOne(ctx, ddl, 1)
			require.NoError(t, err)
			defer parsed.Free()
			if tc.sql == proc {
				require.IsType(t, &tree.CreateProcedure{}, parsed)
			} else {
				require.IsType(t, &tree.CreateUser{}, parsed)
			}
		})
	}
}

func TestShowMetaRewriteError(t *testing.T) {
	for _, tc := range []struct {
		code          uint16
		object, state string
	}{
		{1305, "db.suspended", "42000"},
		{1396, "'check password failed'@'localhost'", "HY000"},
	} {
		err := moerr.NewShowCreateNotFound(t.Context(), tc.code, tc.object)
		code, state, message := RewriteError(err, "reader")
		require.Equal(t, tc.code, code)
		require.Equal(t, tc.state, state)
		require.Contains(t, message, tc.object)
	}
	require.True(t, moerr.IsMoErrCode(moerr.NewShowCreateNotFound(t.Context(), 0, ""), moerr.ErrInvalidArg))
}

func TestShowMetaRemap(t *testing.T) {
	for _, name := range []string{"original.p", "p"} {
		stmt, err := mysql.ParseOne(t.Context(), "show create procedure "+name, 1)
		require.NoError(t, err)
		defer stmt.Free()
		remapDbInStmt(stmt, map[string]string{"original": "replacement"})
		proc := stmt.(*tree.ShowCreateProcedure)
		if name == "p" {
			require.Empty(t, proc.Name.GetDBName())
		} else {
			require.Equal(t, "replacement", proc.Name.GetDBName())
		}
		require.Equal(t, "p", proc.Name.GetTableName())
	}
}

func TestShowMetaAuthorizedReads(t *testing.T) {
	for _, tc := range []struct {
		name, stmt     string
		internal, skip bool
	}{
		{"internal user", "show create user other", true, false},
		{"skip user", "show create user other", false, true},
		{"internal procedure", "show create procedure d.p", true, false},
		{"skip procedure", "show create procedure d.p", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			t.Cleanup(ses.Close)
			initTestSessionSysVars(ses)
			ses.sesSysVars.Set("sql_mode", "NO_BACKSLASH_ESCAPES")
			ses.isInternal = tc.internal
			sv := getPu(ses.GetService()).SV
			prev := sv.SkipCheckPrivilege
			sv.SkipCheckPrivilege = tc.skip
			defer func() { sv.SkipCheckPrivilege = prev }()
			stmt, err := mysql.ParseOne(ctx, tc.stmt, 1)
			require.NoError(t, err)
			defer stmt.Free()
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			values := []any{"other", rootHost, userStatusUnlock, publicRoleName}
			column, expect := 0, "ACCOUNT UNLOCK"
			if _, ok := stmt.(*tree.ShowCreateProcedure); ok {
				values = []any{"d", "p", "[]", "sql", "begin select 'a\\b'; end", "", "utf8mb4", "utf8mb4_bin", "utf8mb4_bin"}
				column, expect = 2, "''a\\b''"
			}
			bh.EXPECT().Close()
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, query string) error {
				require.True(t, strings.HasPrefix(query, "select "), "unexpected privilege check %q", query)
				return nil
			})
			bh.EXPECT().GetExecResultSet().Return([]any{&MysqlResultSet{Data: [][]any{values}, Columns: make([]Column, len(values))}})
			_, err = execInFrontend(ses, &ExecCtx{reqCtx: ctx, ses: ses, stmt: stmt})
			require.NoError(t, err)
			require.Contains(t, ses.GetMysqlResultSet().Data[0][column], expect)
			_, err = execInFrontend(ses, &ExecCtx{reqCtx: defines.AttachAccountId(ctx, 42), ses: ses, stmt: stmt})
			require.ErrorContains(t, err, "account mismatch")
		})
	}
}

func TestShowMetaUserLiteralModes(t *testing.T) {
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
		t.Run("mode="+mode, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			t.Cleanup(ses.Close)
			initTestSessionSysVars(ses)
			ses.sesSysVars.Set("sql_mode", mode)
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			const host = "lab\\node'x"
			bh.EXPECT().Close()
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
			bh.EXPECT().GetExecResultSet().Return([]any{&MysqlResultSet{
				Data: [][]any{{rootName, host, userStatusUnlock, publicRoleName}}, Columns: make([]Column, 4),
			}})
			require.NoError(t, showCreateUser(ctx, ses, &tree.ShowCreateUserStmt{}))
			ddl := ses.GetMysqlResultSet().Data[0][0].(string)
			parsed, err := mysql.ParseOneWithSQLMode(ctx, ddl, 1, mode)
			require.NoError(t, err)
			defer parsed.Free()
			require.Equal(t, host, parsed.(*tree.CreateUser).Users[0].Hostname)
		})
	}
}
