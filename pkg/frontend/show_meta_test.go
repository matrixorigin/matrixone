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
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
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
		{"suspended admin", user, [][]any{{rootName, rootHost, tree.AccountStatusSuspend.String(), accountAdminRoleName}}, nil, "ACCOUNT UNLOCK"},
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

func parseStringExprForShowMetaTest(t *testing.T, expr tree.Expr) string {
	t.Helper()
	num, ok := expr.(*tree.NumVal)
	require.True(t, ok, "expected literal expression, got %T", expr)
	require.Equal(t, tree.P_char, num.ValType)
	return num.String()
}

func parseInsertValueForShowMetaTest(t *testing.T, ctx context.Context, sql string, colIdx int) string {
	t.Helper()
	stmt, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	ins, ok := stmt.(*tree.Insert)
	require.True(t, ok, "expected insert, got %T", stmt)
	vc, ok := ins.Rows.Select.(*tree.ValuesClause)
	require.True(t, ok, "expected values clause, got %T", ins.Rows.Select)
	require.Len(t, vc.Rows, 1)
	require.Greater(t, len(vc.Rows[0]), colIdx)
	return parseStringExprForShowMetaTest(t, vc.Rows[0][colIdx])
}

func parseWhereColLiteralForShowMetaTest(t *testing.T, expr tree.Expr, col string) (string, bool) {
	t.Helper()
	switch e := expr.(type) {
	case *tree.AndExpr:
		if v, ok := parseWhereColLiteralForShowMetaTest(t, e.Left, col); ok {
			return v, true
		}
		return parseWhereColLiteralForShowMetaTest(t, e.Right, col)
	case *tree.ComparisonExpr:
		u, ok := e.Left.(*tree.UnresolvedName)
		if ok && u.ColName() == col {
			return parseStringExprForShowMetaTest(t, e.Right), true
		}
	}
	return "", false
}

func TestShowMetaRoleCatalogLiteral(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	const (
		roleName = `qa_a\lex`
		oldName  = `qa_old\role`
	)

	// Verify InitRole persists exact role bytes matching lookup queries.
	t.Run("init_role", func(t *testing.T) {
		ses := newSes(gomock.NewController(t))
		t.Cleanup(ses.Close)
		bh := &backgroundExecTest{}
		bh.init()
		roleSQL, err := getSqlForRoleIdOfRole(ctx, roleName)
		require.NoError(t, err)
		userSQL, err := getSqlForPasswordOfUser(ctx, roleName)
		require.NoError(t, err)
		bh.sql2result[roleSQL] = &MysqlResultSet{}
		bh.sql2result[userSQL] = &MysqlResultSet{}
		stub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer stub.Reset()

		require.NoError(t, InitRole(ctx, ses, ses.GetTenantInfo(), &tree.CreateRole{
			Roles: []*tree.Role{{UserName: roleName}},
		}))
		inserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_role")
		require.Len(t, inserts, 1)
		require.Equal(t, roleName, parseInsertValueForShowMetaTest(t, ctx, inserts[0], 0))
	})

	// Verify all role lookup, rename, membership, and privilege SQL builders preserve backslashes.
	t.Run("sql_builders", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			fn   func() (string, error)
		}{
			{"role_id", func() (string, error) { return getSqlForRoleIdOfRole(ctx, roleName) }},
			{"role_exists", func() (string, error) { return getSqlForCheckRoleExists(ctx, 7, roleName) }},
			{"role_of_user", func() (string, error) { return getSqlForRoleOfUser(ctx, 9, roleName) }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sql, err := tc.fn()
				require.NoError(t, err)
				stmt, err := mysql.ParseOne(ctx, sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				sel := stmt.(*tree.Select).Select.(*tree.SelectClause)
				got, ok := parseWhereColLiteralForShowMetaTest(t, sel.Where.Expr, "role_name")
				require.True(t, ok, sql)
				require.Equal(t, roleName, got)
			})
		}

		renameSQL, err := getSqlForUpdateRoleName(ctx, oldName, roleName)
		require.NoError(t, err)
		stmt, err := mysql.ParseOne(ctx, renameSQL, 1)
		require.NoError(t, err, renameSQL)
		defer stmt.Free()
		upd := stmt.(*tree.Update)
		require.Len(t, upd.Exprs, 1)
		require.Equal(t, roleName, parseStringExprForShowMetaTest(t, upd.Exprs[0].Expr))
		gotOld, ok := parseWhereColLiteralForShowMetaTest(t, upd.Where.Expr, "role_name")
		require.True(t, ok, renameSQL)
		require.Equal(t, oldName, gotOld)

		privSQL := getSqlForInsertRolePrivs(7, roleName, objectTypeTable.String(), 11, int64(PrivilegeTypeSelect), "select", "d.t", 1, "2026-01-01 00:00:00", false)
		require.Equal(t, roleName, parseInsertValueForShowMetaTest(t, ctx, privSQL, 1))
	})

	t.Run("copy_table_privileges", func(t *testing.T) {
		ses := newSes(gomock.NewController(t))
		t.Cleanup(ses.Close)
		bh := &backgroundExecTest{}
		bh.init()
		srcSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "src_db", "src_tbl", sysAccountID, timestamp.Timestamp{})
		require.NoError(t, err)
		dstSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", sysAccountID, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2result[srcSQL] = newMrsForCheckDatabaseTable([][]any{{int64(101)}})
		bh.sql2result[dstSQL] = newMrsForCheckDatabaseTable([][]any{{int64(102)}})
		bh.sql2result[copyTablePrivilegesSelectSQLForTest(101, timestamp.Timestamp{})] = newMrsForCopyTablePrivileges([][]any{
			{int64(7), roleName, int64(PrivilegeTypeSelect), "select", "d.t", "false"},
		})
		require.NoError(t, copyTablePrivileges(ctx, ses, bh, "src_db", "src_tbl", "dst_db", "dst_tbl", sysAccountID, sysAccountID, timestamp.Timestamp{}))
		inserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_role_privs")
		require.Len(t, inserts, 1)
		require.Equal(t, roleName, parseInsertValueForShowMetaTest(t, ctx, inserts[0], 1))
	})
}

func TestShowMetaAccountAdminLiteral(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	for _, adminName := range []string{"o'brien", `ad\name`, `a"b`} {
		t.Run(adminName, func(t *testing.T) {
			ses := newSes(gomock.NewController(t))
			t.Cleanup(ses.Close)
			bh := &backgroundExecTest{}
			bh.init()
			checkSQL, err := getSqlForCheckTenant(ctx, "acc_lit")
			require.NoError(t, err)
			bh.sql2result[checkSQL] = &MysqlResultSet{
				Columns: make([]Column, 1),
				Data:    [][]any{{int64(55)}},
			}
			ca := &createAccount{
				Name:      "acc_lit",
				AdminName: adminName,
				IdentTyp:  tree.AccountIdentifiedByPassword,
				IdentStr:  "111",
			}
			tenant, tenantCtx, err := createTablesInMoCatalogOfGeneralTenant(ctx, bh, "4.2.10", ca)
			require.NoError(t, err)
			require.NoError(t, createTablesInMoCatalogOfGeneralTenant2(bh, ca, tenantCtx, tenant, getPu(ses.GetService())))

			accInserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_account(")
			require.Len(t, accInserts, 1)
			require.Equal(t, adminName, parseInsertValueForShowMetaTest(t, ctx, accInserts[0], 1))

			userInserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_user(")
			require.Len(t, userInserts, 1)
			require.Equal(t, adminName, parseInsertValueForShowMetaTest(t, ctx, userInserts[0], 2))
		})
	}
}

func TestShowMetaAccountAdminRejectsDoubleQuote(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	ses := newSes(gomock.NewController(t))
	t.Cleanup(ses.Close)
	bh := &backgroundExecTest{}
	bh.init()
	err := InitGeneralTenant(ctx, bh, ses, &createAccount{
		Name:      "acc_dq",
		AdminName: `a"b`,
		IdentTyp:  tree.AccountIdentifiedByPassword,
		IdentStr:  "111",
	})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
	require.Empty(t, bh.executedSQLs)
}

func TestShowMetaProcedureFloatScale(t *testing.T) {
	ctx := t.Context()
	marshalArgs := func(ddl string) string {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, ddl, 1)
		require.NoError(t, err, ddl)
		defer stmt.Free()
		cp := stmt.(*tree.CreateProcedure)
		fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
		args := make([]tree.ProcedureArgForMarshal, len(cp.Args))
		for i, a := range cp.Args {
			decl := a.(*tree.ProcedureArgDecl)
			name := a.GetName(fmtCtx)
			fmtCtx.Reset()
			args[i] = tree.ProcedureArgForMarshal{
				ArgName:   name,
				Name:      decl.Name,
				Type:      decl.Type.(*tree.T),
				InOutType: decl.InOutType,
			}
		}
		raw, err := json.Marshal(args)
		require.NoError(t, err)
		return string(raw)
	}

	const sourceDDL = "create procedure db.p(" +
		"in f_plain float, " +
		"in f_omit float(8), " +
		"in f_zero float(8, 0), " +
		"inout f_pos float(8, 2), " +
		"in d_omit double(10), " +
		"out d_zero double(10, 0), " +
		"in d_pos double(10, 2), " +
		"in r_zero real(0, 0), " +
		"in fu_zero float(8, 0) unsigned, " +
		"in du_zero double(10, 0) unsigned zerofill, " +
		"in arr_zero array(float(8, 0)), " +
		"in dec_omit decimal(10), " +
		"in dec_zero decimal(10, 0), " +
		"in dec_pos decimal(10, 2)" +
		") 'begin select 1; end'"

	origJSON := marshalArgs(sourceDDL)
	row := func(argsJSON string) []string {
		return []string{"db", "p", argsJSON, "sql", "begin select 1; end", "", "utf8mb4", "utf8mb4_bin", "utf8mb4_bin"}
	}
	rendered, err := renderProcedure(ctx, row(origJSON), false)
	require.NoError(t, err)

	for _, want := range []string{
		"in `f_plain` float,",
		"in `f_omit` float(8),",
		"in `f_zero` float(8, 0),",
		"inout `f_pos` float(8, 2),",
		"in `d_omit` double(10),",
		"out `d_zero` double(10, 0),",
		"in `d_pos` double(10, 2),",
		"in `r_zero` real(0, 0),",
		"in `fu_zero` float(8, 0) unsigned,",
		"in `du_zero` double(10, 0) unsigned zerofill,",
		"in `arr_zero` array(float(8, 0)),",
		"in `dec_omit` decimal(10),",
		"in `dec_zero` decimal(10),",
		"in `dec_pos` decimal(10, 2))",
	} {
		require.Contains(t, rendered, want, rendered)
	}

	replayedJSON := marshalArgs(rendered)
	require.Equal(t, origJSON, replayedJSON)
	reRendered, err := renderProcedure(ctx, row(replayedJSON), false)
	require.NoError(t, err)
	require.Equal(t, rendered, reRendered)
}
