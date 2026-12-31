// Copyright 2021 Matrix Origin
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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestTemporaryTableSkipsPersistentOwnershipChanges(t *testing.T) {
	require.NoError(t, doGrantPrivilegeImplicitly(
		context.Background(), nil, &tree.CreateTable{Temporary: true},
	))
	require.NoError(t, doRevokePrivilegeImplicitly(
		context.Background(), nil, &tree.DropTable{}, nil,
	))
}

func TestGetTenantInfo(t *testing.T) {
	convey.Convey("tenant", t, func() {
		type input struct {
			input   string
			output  string
			wantErr bool
		}
		args := []input{
			{"u1", "{account sys:u1: -- 0:0:0}", false},
			{"tenant1:u1", "{account tenant1:u1: -- 0:0:0}", false},
			{"tenant1:u1:r1", "{account tenant1:u1:r1 -- 0:0:0}", false},
			{":u1:r1", "{account tenant1:u1:r1 -- 0:0:0}", true},
			{"tenant1:u1:", "{account tenant1:u1:moadmin -- 0:0:0}", true},
			{"tenant1::r1", "{account tenant1::r1 -- 0:0:0}", true},
			{"tenant1:    :r1", "{account tenant1:    :r1 -- 0:0:0}", false},
			{"     : :r1", "{account      : :r1 -- 0:0:0}", false},
			{"   tenant1   :   u1   :   r1    ", "{account    tenant1   :   u1   :   r1     -- 0:0:0}", false},
			{"u1", "{account sys:u1: -- 0:0:0}", false},
			{"tenant1#u1", "{account tenant1#u1# -- 0#0#0}", false},
			{"tenant1#u1#r1", "{account tenant1#u1#r1 -- 0#0#0}", false},
			{"#u1#r1", "{account tenant1#u1#r1 -- 0#0#0}", true},
			{"tenant1#u1#", "{account tenant1#u1#moadmin -- 0#0#0}", true},
			{"tenant1##r1", "{account tenant1##r1 -- 0#0#0}", true},
			{"tenant1#    #r1", "{account tenant1#    #r1 -- 0#0#0}", false},
			{"     # #r1", "{account      # #r1 -- 0#0#0}", false},
			{"   tenant1   #   u1   #   r1    ", "{account    tenant1   #   u1   #   r1     -- 0#0#0}", false},
		}

		for _, arg := range args {
			ti, err := GetTenantInfo(context.TODO(), arg.input)
			if arg.wantErr {
				convey.So(err, convey.ShouldNotBeNil)
			} else {
				convey.So(err, convey.ShouldBeNil)
				tis := ti.String()
				convey.So(tis, convey.ShouldEqual, arg.output)
			}
		}
	})

	convey.Convey("tenant op", t, func() {
		ti := &TenantInfo{}
		convey.So(ti.GetTenant(), convey.ShouldBeEmpty)
		convey.So(ti.GetTenantID(), convey.ShouldBeZeroValue)
		convey.So(ti.GetUser(), convey.ShouldBeEmpty)
		convey.So(ti.GetUserID(), convey.ShouldBeZeroValue)
		convey.So(ti.GetDefaultRole(), convey.ShouldBeEmpty)
		convey.So(ti.GetDefaultRoleID(), convey.ShouldBeZeroValue)

		ti.SetTenantID(10)
		convey.So(ti.GetTenantID(), convey.ShouldEqual, 10)
		ti.SetUserID(10)
		convey.So(ti.GetUserID(), convey.ShouldEqual, 10)
		ti.SetDefaultRoleID(10)
		convey.So(ti.GetDefaultRoleID(), convey.ShouldEqual, 10)

		convey.So(ti.IsSysTenant(), convey.ShouldBeFalse)
		convey.So(ti.IsDefaultRole(), convey.ShouldBeFalse)
		convey.So(ti.IsMoAdminRole(), convey.ShouldBeFalse)

		convey.So(GetDefaultTenant(), convey.ShouldEqual, sysAccountName)
		convey.So(GetDefaultRole(), convey.ShouldEqual, moAdminRoleName)
	})
}

func TestEscapeSQLStringForDoubleQuotes(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{"empty", "", ""},
		{"plain", "abc", "abc"},
		{"double_quote", `a"b`, `a\"b`},
		{"backslash", `a\\b`, `a\\\\b`},
		{"single_quote", "a'b", "a'b"},
		{"newline", "a\nb", "a\\nb"},
		{"carriage_return", "a\rb", "a\\rb"},
		{"tab", "a\tb", "a\\tb"},
		{"nul", "a\x00b", "a\\0b"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := escapeSQLStringForDoubleQuotes(tc.input)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestEscapeSQLStringForDoubleQuotes_PythonUdfBodyRoundTrip(t *testing.T) {
	payload := map[string]any{
		"handler": "pdf_to_markdown",
		"import":  false,
		"body":    "def f():\n    return \"ok\"\n",
	}
	rawBytes, err := json.Marshal(payload)
	require.NoError(t, err)
	raw := string(rawBytes)

	scanStringLiteral := func(s string) string {
		scanner := mysqlparser.NewScanner(dialect.MYSQL, `"`+escapeSQLStringForDoubleQuotes(s)+`"`)
		typ, val := scanner.Scan()
		require.Equal(t, mysqlparser.STRING, typ)
		return val
	}

	// Regression check: quoting JSON before SQL escaping leaves `\"` in storage,
	// then python_udf json.Unmarshal fails with "invalid character '\\' ...".
	bad := strconv.Quote(raw)
	bad = bad[1 : len(bad)-1]
	badStored := scanStringLiteral(bad)
	var decoded map[string]any
	require.Error(t, json.Unmarshal([]byte(badStored), &decoded))

	goodStored := scanStringLiteral(raw)
	require.Equal(t, raw, goodStored)
	require.NoError(t, json.Unmarshal([]byte(goodStored), &decoded))
}

func TestViewMetadataSQLAcceptsQuotedIdentifiers(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 42)
	dbName := "db`\\'name"
	viewName := "view`\\'name"

	for _, name := range []string{dbName, viewName} {
		scanner := mysqlparser.NewScanner(dialect.MYSQL, escapeSQLString(name))
		typ, value := scanner.Scan()
		require.Equal(t, mysqlparser.STRING, typ)
		require.Equal(t, name, value)
		typ, _ = scanner.Scan()
		require.Equal(t, 0, typ)
	}

	checkSQL, err := getSqlForCheckDatabaseView(ctx, dbName, viewName)
	require.NoError(t, err)
	require.Contains(t, checkSQL, "relname = "+escapeSQLString(viewName))
	require.Contains(t, checkSQL, "reldatabase = "+escapeSQLString(dbName))

	metaSQL, err := getSqlForCheckViewMeta(ctx, dbName, viewName)
	require.NoError(t, err)
	require.Contains(t, metaSQL, "relname = "+escapeSQLString(viewName))
	require.Contains(t, metaSQL, "reldatabase = "+escapeSQLString(dbName))

	snapshotSQL, err := getSqlForCheckViewMetaWithSnapshot(ctx, dbName, viewName, timestamp.Timestamp{PhysicalTime: 123})
	require.NoError(t, err)
	require.Contains(t, snapshotSQL, "relname = "+escapeSQLString(viewName))
	require.Contains(t, snapshotSQL, "reldatabase = "+escapeSQLString(dbName))

	queries := []string{checkSQL, metaSQL, snapshotSQL}
	for _, build := range []func() (string, error){
		func() (string, error) { return getSqlForCheckDatabase(ctx, dbName) },
		func() (string, error) { return getSqlForCheckDatabaseByAccount(ctx, dbName) },
		func() (string, error) { return getSqlForCheckDatabaseWithOwner(ctx, dbName, 42) },
		func() (string, error) { return getSqlForCheckDatabaseTable(ctx, dbName, viewName) },
		func() (string, error) {
			return getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(
				ctx, objectTypeView, 7, PrivilegeTypeSelect, dbName, viewName)
		},
		func() (string, error) {
			return getSqlForCheckWithGrantOptionForTableDatabaseTableWithObjType(
				ctx, objectTypeView, 7, PrivilegeTypeSelect, dbName, viewName)
		},
	} {
		sql, err := build()
		require.NoError(t, err)
		require.Contains(t, sql, escapeSQLString(dbName))
		queries = append(queries, sql)
	}

	for _, sql := range queries {
		stmts, err := parsers.Parse(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		freeStatements(stmts)
	}
}

func TestPrivilegeType_Scope(t *testing.T) {
	convey.Convey("scope", t, func() {
		pss := []struct {
			ps PrivilegeScope
			s  string
		}{
			{PrivilegeScopeSys, "sys"},
			{PrivilegeScopeAccount, "account"},
			{PrivilegeScopeUser, "user"},
			{PrivilegeScopeRole, "role"},
			{PrivilegeScopeDatabase, "database"},
			{PrivilegeScopeTable, "table"},
			{PrivilegeScopeRoutine, "routine"},
			{PrivilegeScopeSys | PrivilegeScopeRole | PrivilegeScopeRoutine, "sys,role,routine"},
			{PrivilegeScopeSys | PrivilegeScopeDatabase | PrivilegeScopeTable, "sys,database,table"},
		}
		for _, scope := range pss {
			convey.So(scope.ps.String(), convey.ShouldEqual, scope.s)
		}
	})
}

func TestPrivilegeType(t *testing.T) {
	convey.Convey("privilege type", t, func() {
		type arg struct {
			pt PrivilegeType
			s  string
			sc PrivilegeScope
		}
		args := []arg{}
		for i := PrivilegeTypeCreateAccount; i <= PrivilegeTypeExecute; i++ {
			args = append(args, arg{pt: i, s: i.String(), sc: i.Scope()})
		}
		for _, a := range args {
			convey.So(a.pt.String(), convey.ShouldEqual, a.s)
			convey.So(a.pt.Scope(), convey.ShouldEqual, a.sc)
		}
	})
}

func TestFormSql(t *testing.T) {
	convey.Convey("form sql", t, func() {
		sql, _ := getSqlForCheckTenant(context.TODO(), "a")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(checkTenantFormat, "a"))
		sql, _ = getSqlForPasswordOfUser(context.TODO(), "u")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(getPasswordOfUserFormat, "u"))
		sql, _ = getSqlForCheckRoleExists(context.TODO(), 0, "r")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(checkRoleExistsFormat, 0, sqlquote.String("r")))
		sql, _ = getSqlForRoleIdOfRole(context.TODO(), "r")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(roleIdOfRoleFormat, sqlquote.String("r")))
		sql, _ = getSqlForRoleOfUser(context.TODO(), 0, "r")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(getRoleOfUserFormat, 0, sqlquote.String("r")))
	})
}

func Test_checkTenantExistsOrNot(t *testing.T) {
	convey.Convey("check tenant exists or not", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		mrs1 := mock_frontend.NewMockExecResult(ctrl)
		mrs1.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()

		bh.EXPECT().GetExecResultSet().Return([]interface{}{mrs1}).AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		exists, err := checkTenantExistsOrNot(ctx, bh, "test")
		convey.So(exists, convey.ShouldBeTrue)
		convey.So(err, convey.ShouldBeNil)

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}

		ses := newSes(ctrl)
		ses.tenant = tenant

		err = InitGeneralTenant(ctx, bh, ses, &createAccount{
			Name:        "test",
			IfNotExists: true,
			AdminName:   "root",
			IdentTyp:    tree.AccountIdentifiedByPassword,
			IdentStr:    "123456",
		})
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_checkDatabaseExistsOrNot(t *testing.T) {
	convey.Convey("check databse exists or not", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccountId(ctx, 0)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		mrs1 := mock_frontend.NewMockExecResult(ctrl)
		mrs1.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()

		bh.EXPECT().GetExecResultSet().Return([]interface{}{mrs1}).AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		exists, err := checkDatabaseExistsOrNot(ctx, bh, "test")
		convey.So(exists, convey.ShouldBeTrue)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestGetSqlForCheckDatabaseByAccountUsesAccountID(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 42)

	sql, err := getSqlForCheckDatabaseByAccount(ctx, "db1")
	require.NoError(t, err)
	require.Equal(t,
		`select dat_id from mo_catalog.mo_database where datname = 'db1' and account_id = 42;`,
		sql,
	)

	_, err = getSqlForCheckDatabaseByAccount(context.Background(), "db1")
	require.Error(t, err)
}

func Test_createTablesInMoCatalogOfGeneralTenant(t *testing.T) {
	convey.Convey("createTablesInMoCatalog", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		msr := newMrsForCheckTenant([][]interface{}{
			{1, "test"},
		})
		bh.EXPECT().GetExecResultSet().Return([]interface{}{msr}).AnyTimes()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		//tenant := &TenantInfo{
		//	Tenant:        sysAccountName,
		//	User:          rootName,
		//	DefaultRole:   moAdminRoleName,
		//	TenantID:      sysAccountID,
		//	UserID:        rootID,
		//	DefaultRoleID: moAdminRoleID,
		//}

		ca := &createAccount{
			Name:        "test",
			IfNotExists: true,
			AdminName:   "test_root",
			IdentTyp:    tree.AccountIdentifiedByPassword,
			IdentStr:    "123",
			Comment:     tree.AccountComment{Exist: true, Comment: "test acccount"},
		}
		finalVersion := "1.2.0"
		_, _, err := createTablesInMoCatalogOfGeneralTenant(ctx, bh, finalVersion, ca)
		convey.So(err, convey.ShouldBeNil)

		err = createTablesInInformationSchemaOfGeneralTenant(ctx, bh)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_initFunction(t *testing.T) {
	convey.Convey("init function", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().AnyTimes()
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		rs := mock_frontend.NewMockExecResult(ctrl)
		rs.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return([]interface{}{rs}).AnyTimes()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		locale := ""

		cu := &tree.CreateFunction{
			Name: tree.NewFuncName("testFunc",
				tree.ObjectNamePrefix{
					SchemaName:      tree.Identifier("db"),
					CatalogName:     tree.Identifier(""),
					ExplicitSchema:  true,
					ExplicitCatalog: false,
				},
			),
			Args: nil,
			ReturnType: tree.NewReturnType(&tree.T{
				InternalType: tree.InternalType{
					Family:       tree.IntFamily,
					FamilyString: "INT",
					Width:        24,
					Locale:       &locale,
					Oid:          uint32(defines.MYSQL_TYPE_INT24),
				},
			}),
			Body:     "",
			Language: "sql",
		}

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}

		ses := &Session{
			feSessionImpl: feSessionImpl{
				tenant: tenant,
			},
		}
		err := InitFunction(ses, newTestExecCtx(ctx, ctrl), tenant, cu)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_initUser(t *testing.T) {
	convey.Convey("init user", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		bh.mockTransaction()

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		sql2result := make(map[string]ExecResult)

		cu := &createUser{
			IfNotExists: true,
			Users: []*user{
				{
					Username:  "u1",
					AuthExist: true,
					IdentTyp:  tree.AccountIdentifiedByPassword,
					IdentStr:  "123",
				},
				{
					Username:  "u2",
					AuthExist: true,
					IdentTyp:  tree.AccountIdentifiedByPassword,
					IdentStr:  "123",
				},
			},
			Role:    &tree.Role{UserName: "test_role"},
			MiscOpt: &tree.UserMiscOptionAccountUnlock{},
		}

		mrs := newMrsForRoleIdOfRole([][]interface{}{
			{10},
		})

		sql, _ := getSqlForRoleIdOfRole(context.TODO(), cu.Role.UserName)
		sql2result[sql] = mrs

		for _, user := range cu.Users {
			sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs = newMrsForPasswordOfUser([][]interface{}{})
			sql2result[sql] = mrs

			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs = newMrsForRoleIdOfRole([][]interface{}{})
			sql2result[sql] = mrs
		}

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}

		err := InitUser(ctx, ses, tenant, cu)
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_initRole(t *testing.T) {
	convey.Convey("init role", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().AnyTimes()
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		rs := mock_frontend.NewMockExecResult(ctrl)
		rs.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return([]interface{}{rs}).AnyTimes()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}

		cr := &tree.CreateRole{
			IfNotExists: true,
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
			},
		}
		ses := &Session{}

		err := InitRole(ctx, ses, tenant, cr)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_determinePrivilege(t *testing.T) {
	type arg struct {
		stmt tree.Statement
		priv *privilege
	}

	args := []arg{
		{stmt: &tree.CreateAccount{}},
		{stmt: &tree.DropAccount{}},
		{stmt: &tree.AlterAccount{}},
		{stmt: &tree.CreateUser{}},
		{stmt: &tree.DropUser{}},
		{stmt: &tree.AlterUser{}},
		{stmt: &tree.CreateRole{}},
		{stmt: &tree.DropRole{}},
		{stmt: &tree.AlterRole{}},
		{stmt: &tree.GrantRole{}},
		{stmt: &tree.RevokeRole{}},
		{stmt: &tree.GrantPrivilege{}},
		{stmt: &tree.RevokePrivilege{}},
		{stmt: &tree.CreateDatabase{}},
		{stmt: &tree.DropDatabase{}},
		{stmt: &tree.ShowDatabases{}},
		{stmt: &tree.ShowCreateDatabase{}},
		{stmt: &tree.Use{}},
		{stmt: &tree.ShowTables{}},
		{stmt: &tree.ShowCreateTable{}},
		{stmt: &tree.ShowColumns{}},
		{stmt: &tree.ShowCreateView{}},
		{stmt: &tree.CreateTable{}},
		{stmt: &tree.CreateView{}},
		{stmt: &tree.DropTable{}},
		{stmt: &tree.DropView{}},
		{stmt: &tree.Select{}},
		{stmt: &tree.Insert{}},
		{stmt: &tree.Load{}},
		{stmt: &tree.Update{}},
		{stmt: &tree.Delete{}},
		{stmt: &tree.CreateIndex{}},
		{stmt: &tree.DropIndex{}},
		{stmt: &tree.ShowIndex{}},
		{stmt: &tree.ShowProcessList{}},
		{stmt: &tree.ShowErrors{}},
		{stmt: &tree.ShowWarnings{}},
		{stmt: &tree.ShowVariables{}},
		{stmt: &tree.ShowStatus{}},
		{stmt: &tree.ExplainFor{}},
		{stmt: tree.NewExplainAnalyze(&tree.Select{}, "text")},
		{stmt: tree.NewExplainStmt(&tree.Select{}, "text")},
		{stmt: &tree.BeginTransaction{}},
		{stmt: &tree.CommitTransaction{}},
		{stmt: &tree.RollbackTransaction{}},
		{stmt: &tree.SetVar{}},
		{stmt: &tree.SetDefaultRole{}},
		{stmt: &tree.SetRole{}},
		{stmt: &tree.SetPassword{}},
		{stmt: &tree.PrepareStmt{}},
		{stmt: &tree.PrepareString{}},
		{stmt: &tree.Deallocate{}},
		{stmt: &tree.ShowBackendServers{}},
		{stmt: &tree.SavePoint{}},
		{stmt: &tree.ReleaseSavePoint{}},
		{stmt: &tree.RollbackToSavePoint{}},
	}

	for i := 0; i < len(args); i++ {
		args[i].priv = determinePrivilegeSetOfStatement(args[i].stmt)
	}

	convey.Convey("privilege of statement", t, func() {
		for i := 0; i < len(args); i++ {
			priv := determinePrivilegeSetOfStatement(args[i].stmt)
			convey.So(priv, convey.ShouldResemble, args[i].priv)
		}
	})
}

func Test_determineCreateAccount(t *testing.T) {
	convey.Convey("create/drop/alter account succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := [][]interface{}{
			{0, true},
		}

		sql2result := makeSql2ExecResult(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	for _, tc := range []struct {
		name      string
		stmt      tree.Statement
		privilege PrivilegeType
		system    bool
	}{
		{"sys account all can create account", &tree.CreateAccount{}, PrivilegeTypeCreateAccount, true},
		{"sys account all can alter account", &tree.AlterAccount{}, PrivilegeTypeAlterAccount, true},
		{"non sys account all cannot create account", &tree.CreateAccount{}, PrivilegeTypeCreateAccount, false},
		{"non sys account all cannot alter account", &tree.AlterAccount{}, PrivilegeTypeAlterAccount, false},
		{"non sys account all cannot drop account", &tree.DropAccount{}, PrivilegeTypeDropAccount, false},
		{"sys account all can drop account", &tree.DropAccount{}, PrivilegeTypeDropAccount, true},
		{"sys account all can upgrade account", &tree.UpgradeStatement{
			Target: &tree.Target{AccountName: "acc1"},
		}, PrivilegeTypeUpgradeAccount, true},
		{"non sys account all cannot upgrade account", &tree.UpgradeStatement{
			Target: &tree.Target{AccountName: "acc1"},
		}, PrivilegeTypeUpgradeAccount, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			defer ses.Close()
			var results map[string]ExecResult
			if tc.system {
				ses.SetTenantInfo(&TenantInfo{
					Tenant:        sysAccountName,
					User:          "mocadmin",
					DefaultRole:   "mocadmin_role",
					TenantID:      sysAccountID,
					UserID:        2,
					DefaultRoleID: 2,
				})

				results = map[string]ExecResult{
					getSqlForActiveRolesForAuthorization(&TenantInfo{User: "mocadmin", UserID: 2, DefaultRoleID: 2}, false): newMrsForRoleIdOfUserId([][]interface{}{{2, false}}),
					getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
						{2, false},
					}),
					getSqlForCheckRoleHasAccountLevelForStarWithSysScope(2, tc.privilege, true): newMrsForCheckRoleHasPrivilege([][]interface{}{
						{PrivilegeTypeAccountAll, false},
					}),
				}
			} else {
				ses.SetTenantInfo(&TenantInfo{
					Tenant:        "acc1",
					User:          "admin",
					DefaultRole:   accountAdminRoleName,
					TenantID:      1001,
					UserID:        2,
					DefaultRoleID: accountAdminRoleID,
				})

				results = map[string]ExecResult{
					getSqlForActiveRolesForAuthorization(&TenantInfo{User: "admin", UserID: 2, DefaultRoleID: 2}, true): newMrsForRoleIdOfUserId([][]interface{}{{2, false}}),
					getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
						{accountAdminRoleID, false},
					}),
					getSqlForCheckRoleHasAccountLevelForStar(int64(accountAdminRoleID), tc.privilege): newMrsForCheckRoleHasPrivilege([][]interface{}{}),
					getSqlForInheritedRoleIdOfRoleId(int64(accountAdminRoleID)):                       newMrsForInheritedRoleIdOfRoleId([][]interface{}{}),
				}

			}
			defer gostub.StubFunc(&NewBackgroundExec, newBh(ctrl, results)).Reset()
			priv := determinePrivilegeSetOfStatement(tc.stmt)
			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, tc.stmt, priv)
			require.NoError(t, err)
			require.Equal(t, tc.system, ok)
		})
	}

	convey.Convey("sys account all cannot upgrade all accounts", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.UpgradeStatement{
			Target: &tree.Target{IsALLAccount: true},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          "mocadmin",
			DefaultRole:   "mocadmin_role",
			TenantID:      sysAccountID,
			UserID:        2,
			DefaultRoleID: 2,
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("create/drop/alter account fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := [][]interface{}{}

		//actually no role dependency loop
		roleIdsInMoRoleGrant := []int{0, 1}
		rowsOfMoRoleGrant := [][]interface{}{
			{1, true},
		}

		sql2result := makeSql2ExecResult(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

// Exercise a direct grant, a grant inherited through another role, and
// a two-hop chain in which none of the roles has the requested privilege.
func checkStatementGrants(t *testing.T, stmt tree.Statement, direct, specific PrivilegeType) {
	t.Helper()
	for _, tc := range []struct {
		name        string
		roles       []int
		grantedRole int
		want        bool
	}{
		{"direct", []int{0}, 0, true},
		{"inherited", []int{0, 1}, 1, true},
		{"denied", []int{0, 1, 2}, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			defer ses.Close()
			priv := determinePrivilegeSetOfStatement(stmt)
			require.NotEmpty(t, priv.entries)
			require.Equal(t, specific, priv.entries[0].privilegeId)
			granted := specific
			if tc.grantedRole == 0 {
				granted = direct
			}

			rows := make([][][][]interface{}, len(tc.roles))
			grants := make([][][]interface{}, len(tc.roles))
			for i, role := range tc.roles {
				rows[i] = make([][][]interface{}, len(priv.entries))
				for j, entry := range priv.entries {
					if role == tc.grantedRole && entry.privilegeId == granted {
						rows[i][j] = [][]interface{}{{role, true}}
					}
				}
				if i+1 < len(tc.roles) {
					grants[i] = [][]interface{}{{tc.roles[i+1], true}}
				}
			}
			results := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, tc.roles, priv.entries, rows, tc.roles, grants, nil, nil)
			if priv.objType == objectTypeDatabase {
				mockDatabaseGrants(t, results, priv.entries, tc.roles, tc.grantedRole, specific)
			}
			defer gostub.StubFunc(&NewBackgroundExec, newBh(ctrl, results)).Reset()
			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil, priv)
			require.NoError(t, err)
			require.Equal(t, tc.want, ok)
		})
	}
}

// Table DDL also looks up the specific privilege at each database level.
func mockDatabaseGrants(t *testing.T, results map[string]ExecResult, entries []privilegeEntry,
	roles []int, grantedRole int, specific PrivilegeType,
) {
	t.Helper()
	for _, entry := range entries {
		levels, err := getPrivilegeLevelsOfObjectType(t.Context(), entry.objType)
		require.NoError(t, err)
		for _, level := range levels {
			for _, role := range roles {
				sql, err := getSqlForPrivilege(t.Context(), int64(role), entry, level)
				require.NoError(t, err)
				var grantedRows [][]interface{}
				if role == grantedRole && entry.privilegeId == specific {
					grantedRows = [][]interface{}{{role, true}}
				}
				results[sql] = newMrsForWithGrantOptionPrivilege(grantedRows)
			}
		}
	}
}

func Test_determineCreateUser(t *testing.T) {
	checkStatementGrants(t, &tree.CreateUser{}, PrivilegeTypeAccountAll, PrivilegeTypeCreateUser)
}

func Test_determineDropUser(t *testing.T) {
	checkStatementGrants(t, &tree.DropUser{}, PrivilegeTypeDropUser, PrivilegeTypeDropUser)
}

func Test_determineCreateRole(t *testing.T) {
	checkStatementGrants(t, &tree.CreateRole{}, PrivilegeTypeCreateRole, PrivilegeTypeCreateRole)
}

func Test_determineDropRole(t *testing.T) {
	checkStatementGrants(t, &tree.DropRole{}, PrivilegeTypeDropRole, PrivilegeTypeDropRole)
}

func Test_determineGrantRole(t *testing.T) {
	convey.Convey("grant role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.GrantRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege manage grants
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant role succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.GrantRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege manage grants, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege manage grants
		rowsOfMoRolePrivs[1][0] = [][]interface{}{
			{1, true},
		}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//grant role 1 to role 0
		roleIdsInMoRoleGrant := []int{0}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)
		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	// Roles 5, 6 and 7 correspond to r1, r2 and r3. A grant option
	// can come from the user or from role 0.
	for _, tc := range []struct {
		name                   string
		userGrants, roleGrants [][]interface{}
		withGrantOption        []int
		want                   bool
	}{
		{"all inherited", [][]interface{}{{0, false}}, [][]interface{}{{1, true}, {5, true}, {6, true}, {7, true}}, []int{5, 6, 7}, true},
		{"all direct", [][]interface{}{{0, false}, {5, true}, {6, true}, {7, true}}, [][]interface{}{{1, true}}, []int{5, 6, 7}, true},
		{"missing direct option", [][]interface{}{{0, false}, {5, true}, {6, false}, {7, true}}, [][]interface{}{{1, true}}, []int{5, 7}, false},
		{"missing inherited option", [][]interface{}{{0, false}}, [][]interface{}{{1, true}, {5, true}, {6, false}, {7, true}}, []int{5, 6}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			defer ses.Close()
			stmt := &tree.Grant{Typ: tree.GrantTypeRole}
			names := []string{"r1", "r2", "r3"}
			for _, name := range names {
				stmt.GrantRole.Roles = append(stmt.GrantRole.Roles, &tree.Role{UserName: name})
			}
			priv := determinePrivilegeSetOfStatement(stmt)
			roles := []int{0, 1, 5, 6, 7}
			empty := make([][][][]interface{}, len(roles))
			grants := make([][][]interface{}, len(roles))
			grantees := make([][][]interface{}, len(roles))
			grants[0] = tc.roleGrants
			for i, id := range roles {
				empty[i] = make([][][]interface{}, len(priv.entries))
				for _, granted := range tc.withGrantOption {
					if id == granted {
						grantees[i] = [][]interface{}{{0}}
					}
				}
			}
			results := makeSql2ExecResult2(0, tc.userGrants, roles, priv.entries, empty, roles, grants, roles, grantees)
			makeRowsOfMoRole(results, names, [][][]interface{}{{{5}}, {{6}}, {{7}}})
			defer gostub.StubFunc(&NewBackgroundExec, newBh(ctrl, results)).Reset()
			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
			require.NoError(t, err)
			require.Equal(t, tc.want, ok)
		})
	}
}

func Test_determineRevokeRole(t *testing.T) {
	checkStatementGrants(t, &tree.RevokeRole{}, PrivilegeTypeManageGrants, PrivilegeTypeManageGrants)
}

func grantStatement(obj tree.ObjectType, privilege tree.PrivilegeType, level tree.PrivilegeLevel) *tree.GrantPrivilege {
	return &tree.GrantPrivilege{
		Privileges: []*tree.Privilege{{Type: privilege}},
		ObjType:    obj,
		Level:      &level,
	}
}

func newGrantSession(ctrl *gomock.Controller) *Session {
	ses := newSes(ctrl)
	ses.SetTenantInfo(&TenantInfo{
		Tenant: "xxx", User: "xxx", DefaultRole: "xxx",
		TenantID: 1001, UserID: 1001, DefaultRoleID: 1001,
	})
	return ses
}

func Test_determineGrantPrivilege(t *testing.T) {
	convey.Convey("convert ast privilege", t, func() {
		type arg struct {
			pt   tree.PrivilegeType
			want PrivilegeType
		}

		args := []arg{
			{tree.PRIVILEGE_TYPE_STATIC_SELECT, PrivilegeTypeSelect},
		}

		for _, a := range args {
			w, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), a.pt, tree.OBJECT_TYPE_TABLE)
			convey.So(err, convey.ShouldBeNil)
			convey.So(w, convey.ShouldEqual, a.want)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] AdminRole succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
		}

		for _, stmt := range stmts {
			ses := newSes(ctrl)
			ses.SetDatabaseName("db")
			mockAuthorizationUser(t, ses)

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: "db",
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  "db",
					TabName: "t1",
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: "t1",
				},
			},
		}

		for _, stmt := range stmts {
			ses := newGrantSession(ctrl)
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

			// Mock getDatabaseOrTableId for scoped levels.
			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
				dbName := stmt.Level.DbName
				if dbName == "" {
					dbName = ses.GetDatabaseName()
				}
				checkSql, _ := getSqlForCheckDatabase(ses.GetTxnHandler().GetTxnCtx(), dbName)
				bh.sql2result[checkSql] = newMrsForCheckDatabase([][]interface{}{{10001}})
				scopedLevel := privilegeLevelStar
				if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
					scopedLevel = privilegeLevelDatabaseStar
				}

				for _, p := range stmt.Privileges {
					privType, _ := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
					scopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
						int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
						objectTypeTable, 10001, scopedLevel)
					bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{
						{ses.GetTenantInfo().GetDefaultRoleID()},
					})
				}
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
				dbName := stmt.Level.DbName
				tabName := stmt.Level.TabName
				if dbName == "" {
					dbName = ses.GetDatabaseName()
				}
				checkSql, _ := getSqlForCheckDatabaseTable(ses.GetTxnHandler().GetTxnCtx(), dbName, tabName)
				bh.sql2result[checkSql] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
				checkDbSql, _ := getSqlForCheckDatabase(ses.GetTxnHandler().GetTxnCtx(), dbName)
				bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})
				objScopedLevel := privilegeLevelDatabaseTable
				if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
					objScopedLevel = privilegeLevelTable
				}

				for _, p := range stmt.Privileges {
					privType, _ := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
					scopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
						int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
						objectTypeTable, 10001, objScopedLevel)
					bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{
						{ses.GetTenantInfo().GetDefaultRoleID()},
					})
					dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
						int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
						objectTypeTable, 10002, privilegeLevelDatabaseStar)
					bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
				}
			}

			for _, p := range stmt.Privileges {
				sql, err := formSqlFromGrantPrivilege(context.TODO(), ses, stmt, p)
				convey.So(err, convey.ShouldBeNil)
				makeRowsOfWithGrantOptionPrivilege(bh.sql2result, sql, [][]interface{}{
					{1, true},
				})

				var privType PrivilegeType
				privType, err = convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)

				unscopedSql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
				bh.sql2result[unscopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

				objType := objectTypeTable
				if stmt.ObjType == tree.OBJECT_TYPE_VIEW {
					objType = objectTypeView
				}
				objTypeScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
					int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objType)
				bh.sql2result[objTypeScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
					{ses.GetTenantInfo().GetDefaultRoleID()},
				})
				globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
					int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
					objType, objectIDAll, privilegeLevelStarStar)
				if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR {
					bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
						{ses.GetTenantInfo().GetDefaultRoleID()},
					})
				} else {
					bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
				}
			}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: "db",
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  "db",
					TabName: "t1",
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: "t1",
				},
			},
		}

		for _, stmt := range stmts {
			ses := newGrantSession(ctrl)
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

			// Mock getDatabaseOrTableId for scoped levels.
			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
				dbName := stmt.Level.DbName
				if dbName == "" {
					dbName = ses.GetDatabaseName()
				}
				checkSql, _ := getSqlForCheckDatabase(ses.GetTxnHandler().GetTxnCtx(), dbName)
				bh.sql2result[checkSql] = newMrsForCheckDatabase([][]interface{}{{10001}})
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
				dbName := stmt.Level.DbName
				tabName := stmt.Level.TabName
				if dbName == "" {
					dbName = ses.GetDatabaseName()
				}
				checkSql, _ := getSqlForCheckDatabaseTable(ses.GetTxnHandler().GetTxnCtx(), dbName, tabName)
				bh.sql2result[checkSql] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
				checkDbSql, _ := getSqlForCheckDatabase(ses.GetTxnHandler().GetTxnCtx(), dbName)
				bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})

				for _, p := range stmt.Privileges {
					privType, _ := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
					scopedLevel := privilegeLevelDatabaseTable
					if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
						scopedLevel = privilegeLevelTable
					}
					scopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
						int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
						objectTypeTable, 10001, scopedLevel)
					bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
				}
			}
			var privType PrivilegeType
			for i, p := range stmt.Privileges {
				sql, err := formSqlFromGrantPrivilege(context.TODO(), ses, stmt, p)
				convey.So(err, convey.ShouldBeNil)
				var rows [][]interface{}
				if i == 0 {
					rows = [][]interface{}{}
				} else {
					rows = [][]interface{}{
						{1, true},
					}
				}
				makeRowsOfWithGrantOptionPrivilege(bh.sql2result, sql, rows)

				privType, err = convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
				bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{})

				objType := objectTypeTable
				if stmt.ObjType == tree.OBJECT_TYPE_VIEW {
					objType = objectTypeView
				}
				objTypeScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
					int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objType)
				if i == 0 {
					bh.sql2result[objTypeScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
				} else {
					bh.sql2result[objTypeScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
						{ses.GetTenantInfo().GetDefaultRoleID()},
					})
				}
				globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
					int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
					objType, objectIDAll, privilegeLevelStarStar)
				bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

				// Mock obj-scoped WGO query for DATABASE_TABLE/TABLE levels
				if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
					stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR ||
					stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE ||
					stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
					scopedLevel := privilegeLevelStar
					if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
						scopedLevel = privilegeLevelDatabaseStar
					} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE {
						scopedLevel = privilegeLevelDatabaseTable
					} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
						scopedLevel = privilegeLevelTable
					}
					scopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
						int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
						objectTypeTable, 10001, scopedLevel)
					if i == 0 {
						bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
					} else {
						bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{
							{ses.GetTenantInfo().GetDefaultRoleID()},
						})
					}
					if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE ||
						stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
						dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
							int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
							objectTypeTable, 10002, privilegeLevelDatabaseStar)
						if i == 0 {
							bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
						} else {
							bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
								{ses.GetTenantInfo().GetDefaultRoleID()},
							})
						}
					}
				}
			}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeFalse)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] global star star covers database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR, DbName: "db"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkSql, err := getSqlForCheckDatabase(ses.GetTxnHandler().GetTxnCtx(), "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		objScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[objScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Table] database star covers same database table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "t1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkTableSql, err := getSqlForCheckDatabaseTable(ctx, "db", "t1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkTableSql] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		objScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseTable)
		bh.sql2result[objScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Table] database star does not cover global star star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		objTypeScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objectTypeTable)
		bh.sql2result[objTypeScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		unscopedSql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
		bh.sql2result[unscopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] table grant option does not cover global star star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		objTypeScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objectTypeTable)
		bh.sql2result[objTypeScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		unscopedSql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
		bh.sql2result[unscopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] other database star does not cover database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR, DbName: "db1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkSql, err := getSqlForCheckDatabase(ses.GetTxnHandler().GetTxnCtx(), "db1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		objScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[objScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		otherDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[otherDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] other database star does not cover database table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db1", TabName: "t1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkTableSql, err := getSqlForCheckDatabaseTable(ctx, "db1", "t1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkTableSql] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		objScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseTable)
		bh.sql2result[objScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		otherDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10003, privilegeLevelDatabaseStar)
		bh.sql2result[otherDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: View] database star covers same database view", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkViewSql, err := getSqlForCheckDatabaseView(ctx, "db", "v1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkViewSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		viewObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		legacyObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: View] database scoped view grant succeeds on legacy table record only", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v2"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkViewSql, err := getSqlForCheckDatabaseView(ctx, "db", "v2")
		require.NoError(t, err)
		bh.sql2result[checkViewSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		require.NoError(t, err)
		viewObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		require.NoError(t, err)
		require.True(t, ok)
	})

	convey.Convey("grant privilege [ObjectType: View] legacy table database star does not cover view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v3"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkViewSql, err := getSqlForCheckDatabaseView(ctx, "db", "v3")
		require.NoError(t, err)
		bh.sql2result[checkViewSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		require.NoError(t, err)
		viewObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		require.NoError(t, err)
		require.False(t, ok)
	})

	convey.Convey("grant privilege [ObjectType: View] legacy table global star star does not cover view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		require.NoError(t, err)
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		require.NoError(t, err)
		require.False(t, ok)
	})

	convey.Convey("grant privilege [ObjectType: View] same database view ownership covers view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkViewSql, err := getSqlForCheckDatabaseView(ctx, "db", "v1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkViewSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		ownershipObjSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[ownershipObjSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		ownershipGlobalSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[ownershipGlobalSql] = newMrsForPrivilegeWGO([][]interface{}{})
		ownershipDbSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[ownershipDbSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyObjSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: View] other view grant option does not cover view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkViewSql, err := getSqlForCheckDatabaseView(ctx, "db", "v1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkViewSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		viewObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		otherViewScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10003, privilegeLevelDatabaseTable)
		bh.sql2result[otherViewScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		legacyObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyOtherViewScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10003, privilegeLevelDatabaseTable)
		bh.sql2result[legacyOtherViewScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] missing table is allowed by global grant option", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "missing_t"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkTableSql, err := getSqlForCheckDatabaseTable(ctx, "db", "missing_t")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkTableSql] = newMrsForCheckDatabaseTable([][]interface{}{})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)

		// Holding the global *.* grant option still authorizes the grant on a
		// missing object; the obj_id-independent scope does not depend on the table.
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})
		dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Table] missing table is not authorized by an unrelated same-type grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "missing_t"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkTableSql, err := getSqlForCheckDatabaseTable(ctx, "db", "missing_t")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkTableSql] = newMrsForCheckDatabaseTable([][]interface{}{})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)

		// Neither the global nor the db-wide scope grants this role grant option.
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})
		dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

		// The role only holds grant option on an unrelated same-type object. The
		// obj_type-only query would return it, but it must not be consulted nor
		// satisfy authorization for a missing object.
		objTypeScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objectTypeTable)
		bh.sql2result[objTypeScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, objTypeScopedSql)
	})

	convey.Convey("grant privilege [ObjectType: View] global view star star covers database view", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkSql, err := getSqlForCheckDatabaseView(ctx, "db", "v1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), stmt.Privileges[0].Type, stmt.ObjType)
		convey.So(err, convey.ShouldBeNil)
		viewObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		viewDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Database] same database grant option covers create table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_DATABASE, tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_TABLE, TabName: "db1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkDbSql, err := getSqlForCheckDatabase(ctx, "db1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		scopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10001, privilegeLevelDatabase)
		bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		globalSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Database] other database grant option does not cover create table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_DATABASE, tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_TABLE, TabName: "db1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkDbSql, err := getSqlForCheckDatabase(ctx, "db1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		scopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10001, privilegeLevelDatabase)
		bh.sql2result[scopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSql] = newMrsForPrivilegeWGO([][]interface{}{})
		otherDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10002, privilegeLevelDatabase)
		bh.sql2result[otherDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		unscopedSql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeCreateTable)
		bh.sql2result[unscopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, otherDbScopedSql)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, unscopedSql)
	})

	convey.Convey("grant privilege [ObjectType: Database] global star star grant option covers database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_DATABASE, tree.PRIVILEGE_TYPE_STATIC_DROP_TABLE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newGrantSession(ctrl)
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		globalSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeDropTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSql] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeDropTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSql] = newMrsForPrivilegeWGO([][]interface{}{
			{ses.GetTenantInfo().GetDefaultRoleID()},
		})
		unscopedSql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeDropTable)
		bh.sql2result[unscopedSql] = newMrsForPrivilegeWGO([][]interface{}{})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldContainSubstring, globalSql)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldContainSubstring, globalStarStarSql)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, unscopedSql)
	})

	convey.Convey("grant privilege [ObjectType: Database] inherited role grant option covers database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_DATABASE, tree.PRIVILEGE_TYPE_STATIC_DROP_TABLE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		internRoleID := int64(1001)
		devRoleID := int64(1002)
		testRoleID := int64(1003)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "intern",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: uint32(internRoleID),
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		globalSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeDropTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSql] = newMrsForPrivilegeWGO([][]interface{}{
			{testRoleID},
		})
		globalStarStarSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeDropTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSql] = newMrsForPrivilegeWGO([][]interface{}{})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(internRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{devRoleID, false},
		})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(devRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{testRoleID, false},
		})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(testRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		roleGrantWGOSql := getSqlForCheckRoleGrantWGO(testRoleID)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, roleGrantWGOSql)
	})

	convey.Convey("grant privilege [ObjectType: Table] inherited role grant option covers database table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "t1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		internRoleID := int64(1001)
		devRoleID := int64(1002)
		testRoleID := int64(1003)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "intern",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: uint32(internRoleID),
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkTableSql, err := getSqlForCheckDatabaseTable(ctx, "db", "t1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkTableSql] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10002}})

		objScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseTable)
		bh.sql2result[objScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{testRoleID},
		})
		globalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		dbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(internRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{devRoleID, false},
		})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(devRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{testRoleID, false},
		})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(testRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		roleGrantWGOSql := getSqlForCheckRoleGrantWGO(testRoleID)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, roleGrantWGOSql)
	})

	convey.Convey("grant privilege [ObjectType: View] inherited role grant option covers database view", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "db", TabName: "v1"})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		internRoleID := int64(1001)
		devRoleID := int64(1002)
		testRoleID := int64(1003)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "intern",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: uint32(internRoleID),
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		checkViewSql, err := getSqlForCheckDatabaseView(ctx, "db", "v1")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkViewSql] = newMrsForCheckDatabaseTable([][]interface{}{{10002}})
		checkDbSql, err := getSqlForCheckDatabase(ctx, "db")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[checkDbSql] = newMrsForCheckDatabase([][]interface{}{{10001}})

		viewObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{
			{testRoleID},
		})
		viewGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		viewDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyObjScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseTable)
		bh.sql2result[legacyObjScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyGlobalScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[legacyGlobalScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		legacyDbScopedSql := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[legacyDbScopedSql] = newMrsForPrivilegeWGO([][]interface{}{})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(internRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{devRoleID, false},
		})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(devRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{testRoleID, false},
		})
		bh.sql2result[getSqlForInheritedRoleIdOfRoleId(testRoleID)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		roleGrantWGOSql := getSqlForCheckRoleGrantWGO(testRoleID)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, roleGrantWGOSql)
	})

	convey.Convey("grant privilege [ObjectType: Account] inherited role grant option does not cover account star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := grantStatement(tree.OBJECT_TYPE_ACCOUNT, tree.PRIVILEGE_TYPE_STATIC_DROP_DATABASE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR})

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		internRoleID := int64(1001)
		devRoleID := int64(1002)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "intern",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: uint32(internRoleID),
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")

		wgoSql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeDropDatabase)
		bh.sql2result[wgoSql] = newMrsForPrivilegeWGO([][]interface{}{
			{devRoleID},
		})
		roleGrantWGOSql := getSqlForCheckRoleGrantWGO(devRoleID)
		bh.sql2result[roleGrantWGOSql] = newMrsForRoleWGO([][]interface{}{})
		inheritedSql := getSqlForInheritedRoleIdOfRoleId(internRoleID)
		bh.sql2result[inheritedSql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{devRoleID, false},
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, inheritedSql)
	})

	convey.Convey("grant privilege [ObjectType: Database] succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE,
				},
			},
		}

		var privType PrivilegeType
		for _, stmt := range stmts {
			ses := newGrantSession(ctrl)
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")
			for _, p := range stmt.Privileges {
				sql, err := formSqlFromGrantPrivilege(context.TODO(), ses, stmt, p)
				convey.So(err, convey.ShouldBeNil)
				makeRowsOfWithGrantOptionPrivilege(bh.sql2result, sql, [][]interface{}{
					{1, true},
				})

				privType, err = convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)

				rows := [][]interface{}{
					{ses.GetTenantInfo().GetDefaultRoleID()},
				}

				bh.sql2result[sql] = newMrsForPrivilegeWGO(rows)
			}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Database] fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE,
				},
			},
		}

		for _, stmt := range stmts {
			ses := newGrantSession(ctrl)
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")
			for i, p := range stmt.Privileges {
				sql, err := formSqlFromGrantPrivilege(context.TODO(), ses, stmt, p)
				convey.So(err, convey.ShouldBeNil)
				var rows [][]interface{}
				if i == 0 {
					rows = [][]interface{}{}
				} else {
					rows = [][]interface{}{
						{1, true},
					}
				}
				makeRowsOfWithGrantOptionPrivilege(bh.sql2result, sql, rows)

				var privType PrivilegeType
				privType, err = convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)

				if i == 0 {
					rows = [][]interface{}{}
				} else {
					rows = [][]interface{}{
						{ses.GetTenantInfo().GetDefaultRoleID()},
					}
				}

				bh.sql2result[sql] = newMrsForPrivilegeWGO(rows)
			}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeFalse)
		}
	})

	convey.Convey("grant privilege [ObjectType: Account] succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_ACCOUNT,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
		}

		for _, stmt := range stmts {
			ses := newGrantSession(ctrl)
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")
			for _, p := range stmt.Privileges {
				sql, err := formSqlFromGrantPrivilege(context.TODO(), ses, stmt, p)
				convey.So(err, convey.ShouldBeNil)
				makeRowsOfWithGrantOptionPrivilege(bh.sql2result, sql, [][]interface{}{
					{1, true},
				})

				var privType PrivilegeType
				privType, err = convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
				rows := [][]interface{}{
					{ses.GetTenantInfo().GetDefaultRoleID()},
				}

				bh.sql2result[sql] = newMrsForPrivilegeWGO(rows)
			}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Account] fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
					{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
				},
				ObjType: tree.OBJECT_TYPE_ACCOUNT,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
			},
		}

		for _, stmt := range stmts {
			ses := newGrantSession(ctrl)
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			makeRowsOfMoUserGrant(bh.sql2result, 1001, [][]interface{}{{1001, false}}, "xxx")
			for i, p := range stmt.Privileges {
				sql, err := formSqlFromGrantPrivilege(context.TODO(), ses, stmt, p)
				convey.So(err, convey.ShouldBeNil)
				var rows [][]interface{}
				if i == 0 {
					rows = [][]interface{}{}
				} else {
					rows = [][]interface{}{
						{1, true},
					}
				}
				makeRowsOfWithGrantOptionPrivilege(bh.sql2result, sql, rows)

				var privType PrivilegeType
				privType, err = convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)

				if i == 0 {
					rows = [][]interface{}{}
				} else {
					rows = [][]interface{}{
						{ses.GetTenantInfo().GetDefaultRoleID()},
					}
				}

				bh.sql2result[sql] = newMrsForPrivilegeWGO(rows)
			}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, determinePrivilegeSetOfStatement(stmt))
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeFalse)
		}
	})
}

func Test_determineRevokePrivilege(t *testing.T) {
	convey.Convey("revoke privilege [ObjectType: Table] AdminRole succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		// var stmts []*tree.RevokePrivilege

		// XXX FIXME: Go compiler is correct -- this test is busted.
		// we are looping over nil.
		// for _, stmt := range stmts {
		// 	priv := determinePrivilegeSetOfStatement(stmt)
		//	ses := newSes(ctrl)

		//	ok, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		//	convey.So(err, convey.ShouldBeNil)
		//	convey.So(ok, convey.ShouldBeTrue)
		// }
	})
	convey.Convey("revoke privilege [ObjectType: Table] not AdminRole fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		// var stmts []*tree.RevokePrivilege

		// XXX FIXME: Go compiler is correct -- this test is busted.
		// we are looping over nil.
		// for _, stmt := range stmts {
		// 	priv := determinePrivilegeSetOfStatement(stmt)
		// 	ses := newSes(ctrl)
		// 	ses.tenant = &TenantInfo{
		// 		Tenant:        "xxx",
		// 		User:          "xxx",
		// 		DefaultRole:   "xxx",
		// 		TenantID:      1001,
		// 		UserID:        1001,
		// 		DefaultRoleID: 1001,
		// 	}

		// 	ok, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		// 	convey.So(err, convey.ShouldBeNil)
		// 	convey.So(ok, convey.ShouldBeFalse)
		// }
	})
}

func TestBackUpStatementPrivilege(t *testing.T) {
	convey.Convey("backup success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		stmt := &tree.BackupStart{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		mockAuthorizationUser(t, ses)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		tenant.DefaultRole = publicRoleName
		tenant.DefaultRoleID = publicRoleID
		ok, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)

	})

	convey.Convey("backup fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		stmt := &tree.BackupStart{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          "test_user",
			DefaultRole:   "role1",
			TenantID:      3001,
			UserID:        3,
			DefaultRoleID: 5,
		}
		ses.SetTenantInfo(tenant)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineCreateDatabase(t *testing.T) {
	checkStatementGrants(t, &tree.CreateDatabase{}, PrivilegeTypeAccountAll, PrivilegeTypeCreateDatabase)
}

func TestCreateDatabaseOwnerRoleFollowsActiveInheritedRoleRoot(t *testing.T) {
	convey.Convey("create database owner role follows active inherited role root", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.GetTenantInfo().SetDefaultRoleID(5)

		rowsOfMoUserGrant := [][]interface{}{
			{5, false},
		}
		roleIdsInMoRolePrivs := []int{5, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}
		rowsOfMoRolePrivs[1][0] = [][]interface{}{{7, false}}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{5, 7}
		rowsOfMoRoleGrant := [][][]interface{}{
			{{7, false}},
			{},
		}
		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roleIdsInMoRolePrivs {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					rows := [][]interface{}{}
					if roleId == 7 && entry.privilegeId == PrivilegeTypeCreateDatabase {
						rows = [][]interface{}{{roleId, false}}
					}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
				}
			}
		}

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(5))
	})
}

func Test_determineDropDatabase(t *testing.T) {
	checkStatementGrants(t, &tree.DropDatabase{}, PrivilegeTypeDropDatabase, PrivilegeTypeDropDatabase)
}

func Test_determineShowDatabase(t *testing.T) {
	checkStatementGrants(t, &tree.ShowDatabases{}, PrivilegeTypeShowDatabases, PrivilegeTypeShowDatabases)
}

func Test_determineUseDatabase(t *testing.T) {
	checkStatementGrants(t, &tree.Use{
		Name: tree.NewCStr("db", 1),
	}, PrivilegeTypeConnect, PrivilegeTypeConnect)
}

func Test_determineCreateTable(t *testing.T) {
	checkStatementGrants(t, &tree.CreateTable{}, PrivilegeTypeDatabaseAll, PrivilegeTypeCreateTable)
}

func TestCreateTableOwnerRoleFollowsPrivilegeRole(t *testing.T) {
	convey.Convey("create table owner role follows secondary role privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.GetTenantInfo().SetDefaultRoleID(5)
		ses.GetTenantInfo().SetUseSecondaryRole(true)

		rowsOfMoUserGrant := [][]interface{}{
			{5, false},
			{7, false},
		}
		roleIdsInMoRolePrivs := []int{5, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}
		rowsOfMoRolePrivs[0][2] = [][]interface{}{}
		rowsOfMoRolePrivs[1][0] = [][]interface{}{{7, false}}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}
		rowsOfMoRolePrivs[1][2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roleIdsInMoRolePrivs {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					rows := [][]interface{}{}
					if roleId == 7 && entry.privilegeId == PrivilegeTypeCreateTable {
						rows = [][]interface{}{{7, false}}
					}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
				}
			}
		}
		sql2result[getSqlForInheritedRoleIdOfRoleId(5)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
		sql2result[getSqlForInheritedRoleIdOfRoleId(7)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(7))
	})

	convey.Convey("create table owner role prefers primary role privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.GetTenantInfo().SetDefaultRoleID(5)
		ses.GetTenantInfo().SetUseSecondaryRole(true)

		rowsOfMoUserGrant := [][]interface{}{
			{5, false},
			{7, false},
		}
		roleIdsInMoRolePrivs := []int{5, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}
		rowsOfMoRolePrivs[0][0] = [][]interface{}{{5, false}}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}
		rowsOfMoRolePrivs[0][2] = [][]interface{}{}
		rowsOfMoRolePrivs[1][0] = [][]interface{}{{7, false}}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}
		rowsOfMoRolePrivs[1][2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roleIdsInMoRolePrivs {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					rows := [][]interface{}{}
					if entry.privilegeId == PrivilegeTypeCreateTable {
						rows = [][]interface{}{{roleId, false}}
					}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
				}
			}
		}
		sql2result[getSqlForInheritedRoleIdOfRoleId(5)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
		sql2result[getSqlForInheritedRoleIdOfRoleId(7)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(5))
	})

	convey.Convey("create table owner role follows active inherited role root", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.GetTenantInfo().SetDefaultRoleID(5)

		rowsOfMoUserGrant := [][]interface{}{
			{5, false},
		}
		roleIdsInMoRolePrivs := []int{5, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}
		rowsOfMoRolePrivs[0][2] = [][]interface{}{}
		rowsOfMoRolePrivs[1][0] = [][]interface{}{{7, false}}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}
		rowsOfMoRolePrivs[1][2] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{5, 7}
		rowsOfMoRoleGrant := [][][]interface{}{
			{{7, false}},
			{},
		}
		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roleIdsInMoRolePrivs {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					rows := [][]interface{}{}
					if roleId == 7 && entry.privilegeId == PrivilegeTypeCreateTable {
						rows = [][]interface{}{{roleId, false}}
					}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
				}
			}
		}

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(5))
	})
}

func Test_determineDropTable(t *testing.T) {
	checkStatementGrants(t, &tree.DropTable{}, PrivilegeTypeDropTable, PrivilegeTypeDropTable)
}

func Test_getDbNameForPrivilege(t *testing.T) {
	tests := []struct {
		name   string
		objRef *plan2.ObjectRef
		want   string
	}{
		{
			name:   "normal table",
			objRef: &plan2.ObjectRef{SchemaName: "db1", ObjName: "t1"},
			want:   "db1",
		},
		{
			name:   "subscription table uses sub name",
			objRef: &plan2.ObjectRef{SchemaName: "pub_db", ObjName: "t1", SubscriptionName: "sub2"},
			want:   "sub2",
		},
		{
			name:   "empty subscription name",
			objRef: &plan2.ObjectRef{SchemaName: "db1", ObjName: "t1", SubscriptionName: ""},
			want:   "db1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getDbNameForPrivilege(tt.objRef)
			assert.Equal(t, tt.want, got)
		})
	}
}

func Test_extractPrivilegeTipsFromPlan_Subscription(t *testing.T) {
	// When a TABLE_SCAN node has SubscriptionName set, the extracted
	// privilegeTips should use the subscription database name instead
	// of the publisher's original database name.
	p := &plan2.Plan{
		Plan: &plan2.Plan_Query{
			Query: &plan2.Query{
				Nodes: []*plan2.Node{
					{
						NodeType: plan.Node_TABLE_SCAN,
						ObjRef: &plan2.ObjectRef{
							SchemaName:       "pub_original_db",
							ObjName:          "t1",
							SubscriptionName: "sub2",
						},
					},
				},
			},
		},
	}
	arr := extractPrivilegeTipsFromPlan(p)
	assert.Equal(t, 1, len(arr))
	assert.Equal(t, "sub2", arr[0].databaseName)
	assert.Equal(t, "t1", arr[0].tableName)
}

func makeCSVExternalTablePrivilegePlan(dbName, tableName string) *plan2.Plan {
	return &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
		StmtType: plan.Query_SELECT,
		Nodes: []*plan2.Node{{
			NodeType:   plan.Node_EXTERNAL_SCAN,
			ObjRef:     &plan2.ObjectRef{SchemaName: dbName, ObjName: tableName},
			TableDef:   &plan2.TableDef{TableType: catalog.SystemExternalRel},
			ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_EXTERNAL_TB)},
		}},
	}}}
}

func TestExtractPrivilegeTipsFromPlanCSVExternalTable(t *testing.T) {
	for _, tableName := range []string{"events", "__mo_index_events"} {
		t.Run(tableName, func(t *testing.T) {
			arr := extractPrivilegeTipsFromPlan(makeCSVExternalTablePrivilegePlan("csv_db", tableName))

			require.Len(t, arr, 1)
			assert.Equal(t, PrivilegeTypeSelect, arr[0].typ)
			assert.Equal(t, objectTypeTable, arr[0].objType)
			assert.Equal(t, "csv_db", arr[0].databaseName)
			assert.Equal(t, tableName, arr[0].tableName)
		})
	}
}

func TestExtractPrivilegeTipsFromPlanSkipsNonCSVExternalScans(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stmtType   plan.Query_StatementType
		externType plan.ExternType
		tableType  string
	}{
		{name: "load", stmtType: plan.Query_INSERT, externType: plan.ExternType_LOAD, tableType: catalog.SystemExternalRel},
		{name: "result scan", stmtType: plan.Query_SELECT, externType: plan.ExternType_RESULT_SCAN, tableType: "query_result"},
		{name: "iceberg write scan", stmtType: plan.Query_MERGE, externType: plan.ExternType_ICEBERG_TB, tableType: catalog.SystemExternalRel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
				StmtType: tc.stmtType,
				Nodes: []*plan2.Node{{
					NodeType:   plan.Node_EXTERNAL_SCAN,
					ObjRef:     &plan2.ObjectRef{SchemaName: "csv_db", ObjName: "events"},
					TableDef:   &plan2.TableDef{TableType: tc.tableType},
					ExternScan: &plan.ExternScan{Type: int32(tc.externType)},
				}},
			}}}
			assert.Empty(t, extractPrivilegeTipsFromPlan(p))
		})
	}
}

type tablePrivilegeFixture struct {
	dbName    string
	tableName string
	allowed   map[PrivilegeType]bool
}

func addExactTablePrivilegeResultsForRole(
	t *testing.T,
	sql2result map[string]ExecResult,
	roleID int64,
	fixture tablePrivilegeFixture,
) {
	t.Helper()
	for _, privType := range []PrivilegeType{
		PrivilegeTypeSelect,
		PrivilegeTypeInsert,
		PrivilegeTypeDelete,
		PrivilegeTypeTableAll,
		PrivilegeTypeTableOwnership,
	} {
		entry := privilegeEntriesMap[privType]
		entry.objType = objectTypeTable
		entry.databaseName = fixture.dbName
		entry.tableName = fixture.tableName
		for _, level := range objectType2privilegeLevels[objectTypeTable] {
			sql, err := getSqlForPrivilege(context.TODO(), roleID, entry, level)
			require.NoError(t, err)
			rows := [][]interface{}{}
			if level == privilegeLevelDatabaseTable && fixture.allowed[privType] {
				rows = [][]interface{}{{entry.privilegeId, true}}
			}
			sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
		}
	}
}

func authenticatePlanWithTablePrivileges(
	t *testing.T,
	stmt tree.Statement,
	p *plan2.Plan,
	tables ...tablePrivilegeFixture,
) bool {
	t.Helper()
	return authenticatePlanWithTablePrivilegesInDatabase(t, "", stmt, p, tables...)
}

func authenticatePlanWithTablePrivilegesInDatabase(
	t *testing.T,
	databaseName string,
	stmt tree.Statement,
	p *plan2.Plan,
	tables ...tablePrivilegeFixture,
) bool {
	t.Helper()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newSes(ctrl)
	t.Cleanup(ses.Close)
	ses.SetDatabaseName(databaseName)
	sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
	for _, table := range tables {
		addExactTablePrivilegeResultsForRole(t, sql2result, 0, table)
		table.allowed = nil
		addExactTablePrivilegeResultsForRole(t, sql2result, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID())), table)
	}
	sql2result[getSqlForInheritedRoleIdOfRoleId(0)] = newMrsForInheritedRoleIdOfRoleId(nil)

	bh := newBh(ctrl, sql2result)
	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
		ses.GetTxnHandler().GetTxnCtx(), ses, stmt, p)
	require.NoError(t, err)
	return ok
}

func TestAuthenticateCSVExternalTableSelectPrivilege(t *testing.T) {
	for _, tc := range []struct {
		name    string
		granted bool
	}{
		{name: "revoked"},
		{name: "granted", granted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := authenticatePlanWithTablePrivileges(
				t, &tree.Select{}, makeCSVExternalTablePrivilegePlan("csv_db", "events"),
				tablePrivilegeFixture{dbName: "csv_db", tableName: "events", allowed: map[PrivilegeType]bool{
					PrivilegeTypeSelect: tc.granted,
				}})
			assert.Equal(t, tc.granted, ok)
		})
	}
}

func makeExternalLoadPrivilegePlan(dbName, tableName string) *plan2.Plan {
	objRef := &plan.ObjectRef{SchemaName: dbName, ObjName: tableName}
	tableDef := &plan.TableDef{DbName: dbName, Name: tableName, TableType: catalog.SystemExternalRel}
	return &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
		StmtType: plan.Query_INSERT,
		Nodes: []*plan.Node{
			{
				NodeType:   plan.Node_EXTERNAL_SCAN,
				ObjRef:     objRef,
				TableDef:   tableDef,
				ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_LOAD)},
			},
			{
				NodeType:  plan.Node_INSERT,
				ObjRef:    objRef,
				TableDef:  tableDef,
				InsertCtx: &plan.InsertCtx{Ref: objRef, TableDef: tableDef, AddAffectedRows: true},
			},
		},
	}}}
}

func TestAuthenticateExternalLoadRequiresOnlyInsert(t *testing.T) {
	for _, tc := range []struct {
		name          string
		tableName     string
		selectGranted bool
		insertGranted bool
		want          bool
	}{
		{name: "insert only", tableName: "events", insertGranted: true, want: true},
		{name: "select only", tableName: "events", selectGranted: true},
		{name: "insert only with index prefixed target", tableName: "__mo_index_events", insertGranted: true, want: true},
		{name: "no privileges with index prefixed target", tableName: "__mo_index_events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := authenticatePlanWithTablePrivileges(
				t, &tree.Load{}, makeExternalLoadPrivilegePlan("csv_db", tc.tableName),
				tablePrivilegeFixture{dbName: "csv_db", tableName: tc.tableName, allowed: map[PrivilegeType]bool{
					PrivilegeTypeSelect: tc.selectGranted,
					PrivilegeTypeInsert: tc.insertGranted,
				}})
			assert.Equal(t, tc.want, ok)
		})
	}
}

func makeCSVInsertSelectPrivilegePlan(sourceTable, targetTable, targetType string) *plan2.Plan {
	sourceRef := &plan.ObjectRef{SchemaName: "csv_db", ObjName: sourceTable}
	targetRef := &plan.ObjectRef{SchemaName: "csv_db", ObjName: targetTable}
	sourceDef := &plan.TableDef{DbName: "csv_db", Name: sourceTable, TableType: catalog.SystemExternalRel}
	targetDef := &plan.TableDef{DbName: "csv_db", Name: targetTable, TableType: targetType}
	nodes := []*plan.Node{{
		NodeType:   plan.Node_EXTERNAL_SCAN,
		ObjRef:     sourceRef,
		TableDef:   sourceDef,
		ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_EXTERNAL_TB)},
	}}
	if targetType != catalog.SystemExternalRel {
		nodes = append(nodes, &plan.Node{
			NodeType:     plan.Node_PRE_INSERT,
			PreInsertCtx: &plan.PreInsertCtx{Ref: targetRef, TableDef: targetDef},
		})
	}
	nodes = append(nodes, &plan.Node{
		NodeType:  plan.Node_INSERT,
		ObjRef:    targetRef,
		TableDef:  targetDef,
		InsertCtx: &plan.InsertCtx{Ref: targetRef, TableDef: targetDef, AddAffectedRows: true},
	})
	return &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
		StmtType: plan.Query_INSERT,
		Nodes:    nodes,
	}}}
}

func insertInto(dbName, tableName string) *tree.Insert {
	return tree.NewInsert(tree.NewTableName(
		tree.Identifier(tableName),
		tree.ObjectNamePrefix{SchemaName: tree.Identifier(dbName), ExplicitSchema: true},
		nil,
	), nil, nil, nil)
}

func TestAuthenticateCSVInsertSelectRequiresSourceSelectAndTargetInsert(t *testing.T) {
	const targetTable = "__mo_index_target"
	for _, tc := range []struct {
		name         string
		sourceSelect bool
		targetInsert bool
		want         bool
	}{
		{name: "source select only", sourceSelect: true},
		{name: "target insert only", targetInsert: true},
		{name: "source select and target insert", sourceSelect: true, targetInsert: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := authenticatePlanWithTablePrivileges(
				t, insertInto("csv_db", targetTable), makeCSVInsertSelectPrivilegePlan("events", targetTable, catalog.SystemExternalRel),
				tablePrivilegeFixture{dbName: "csv_db", tableName: "events", allowed: map[PrivilegeType]bool{
					PrivilegeTypeSelect: tc.sourceSelect,
				}},
				tablePrivilegeFixture{dbName: "csv_db", tableName: targetTable, allowed: map[PrivilegeType]bool{
					PrivilegeTypeInsert: tc.targetInsert,
				}})
			assert.Equal(t, tc.want, ok)
		})
	}
}

func TestAuthenticateCSVInsertSelectRejectsOtherTableInsert(t *testing.T) {
	const targetTable = "__mo_index_target"
	ok := authenticatePlanWithTablePrivileges(
		t, insertInto("csv_db", targetTable), makeCSVInsertSelectPrivilegePlan("events", targetTable, catalog.SystemExternalRel),
		tablePrivilegeFixture{dbName: "csv_db", tableName: "events", allowed: map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
		}},
		tablePrivilegeFixture{dbName: "csv_db", tableName: targetTable, allowed: map[PrivilegeType]bool{}},
		tablePrivilegeFixture{dbName: "csv_db", tableName: "other_table", allowed: map[PrivilegeType]bool{
			PrivilegeTypeInsert: true,
		}})
	assert.False(t, ok)
}

func TestAuthenticateCSVInsertSelectRequiresInsertOnOrdinaryPrefixNamedTarget(t *testing.T) {
	const targetTable = "__mo_index_target"
	for _, tc := range []struct {
		name         string
		sourceSelect bool
		targetInsert bool
		want         bool
	}{
		{name: "source select only", sourceSelect: true},
		{name: "target insert only", targetInsert: true},
		{name: "source select and target insert", sourceSelect: true, targetInsert: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := authenticatePlanWithTablePrivileges(
				t, insertInto("csv_db", targetTable), makeCSVInsertSelectPrivilegePlan("events", targetTable, ""),
				tablePrivilegeFixture{dbName: "csv_db", tableName: "events", allowed: map[PrivilegeType]bool{
					PrivilegeTypeSelect: tc.sourceSelect,
				}},
				tablePrivilegeFixture{dbName: "csv_db", tableName: targetTable, allowed: map[PrivilegeType]bool{
					PrivilegeTypeInsert: tc.targetInsert,
				}})
			assert.Equal(t, tc.want, ok)
		})
	}
}

func makeInsertTargetPrivilegePlan(dbName, tableName string, modern bool) *plan2.Plan {
	objRef := &plan.ObjectRef{SchemaName: dbName, ObjName: tableName}
	tableDef := &plan.TableDef{DbName: dbName, Name: tableName}
	node := &plan.Node{
		NodeType:  plan.Node_INSERT,
		ObjRef:    objRef,
		TableDef:  tableDef,
		InsertCtx: &plan.InsertCtx{Ref: objRef, TableDef: tableDef, AddAffectedRows: true},
	}
	if modern {
		node = &plan.Node{
			NodeType:      plan.Node_MULTI_UPDATE,
			UpdateCtxList: []*plan.UpdateCtx{{ObjRef: objRef, TableDef: tableDef}},
		}
	}
	return &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
		StmtType: plan.Query_INSERT,
		Nodes:    []*plan.Node{node},
	}}}
}

func TestAuthenticateInsertUsesPlanBoundTarget(t *testing.T) {
	for _, tc := range []struct {
		name               string
		planDB, sessionDB  string
		modern             bool
		grantPlanTarget    bool
		grantSessionTarget bool
		want               bool
	}{
		{name: "prepared statement after database switch", planDB: "db_a", sessionDB: "db_b", grantPlanTarget: true, want: true},
		{name: "remapped default database", planDB: "physical", sessionDB: "logical", grantPlanTarget: true, want: true},
		{name: "session database grant does not cover plan target", planDB: "db_a", sessionDB: "db_b", grantSessionTarget: true},
		{name: "modern prepared statement after database switch", planDB: "db_a", sessionDB: "db_b", modern: true, grantPlanTarget: true, want: true},
		{name: "modern remapped default database", planDB: "physical", sessionDB: "logical", modern: true, grantPlanTarget: true, want: true},
		{name: "modern session database grant does not cover plan target", planDB: "db_a", sessionDB: "db_b", modern: true, grantSessionTarget: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := authenticatePlanWithTablePrivilegesInDatabase(
				t, tc.sessionDB, insertInto("", "target"), makeInsertTargetPrivilegePlan(tc.planDB, "target", tc.modern),
				tablePrivilegeFixture{dbName: tc.planDB, tableName: "target", allowed: map[PrivilegeType]bool{
					PrivilegeTypeInsert: tc.grantPlanTarget,
				}},
				tablePrivilegeFixture{dbName: tc.sessionDB, tableName: "target", allowed: map[PrivilegeType]bool{
					PrivilegeTypeInsert: tc.grantSessionTarget,
				}})
			assert.Equal(t, tc.want, ok)
		})
	}
}

func TestExtractPrivilegeTipsFromPlanExternalInsertTarget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stmtType  plan.Query_StatementType
		tableType string
		want      bool
	}{
		{name: "external insert", stmtType: plan.Query_INSERT, tableType: catalog.SystemExternalRel, want: true},
		{name: "iceberg update", stmtType: plan.Query_UPDATE, tableType: catalog.SystemExternalRel},
		{name: "iceberg delete", stmtType: plan.Query_DELETE, tableType: catalog.SystemExternalRel},
		{name: "ordinary prefix named insert target", stmtType: plan.Query_INSERT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objRef := &plan.ObjectRef{SchemaName: "csv_db", ObjName: "__mo_index_target"}
			tableDef := &plan.TableDef{DbName: "csv_db", Name: "__mo_index_target", TableType: tc.tableType}
			p := &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
				StmtType: tc.stmtType,
				Nodes: []*plan.Node{{
					NodeType:  plan.Node_INSERT,
					ObjRef:    objRef,
					TableDef:  tableDef,
					InsertCtx: &plan.InsertCtx{Ref: objRef, TableDef: tableDef},
				}},
			}}}
			arr := extractPrivilegeTipsFromPlan(p)
			if !tc.want {
				assert.Empty(t, arr)
				return
			}
			require.Len(t, arr, 1)
			assert.Equal(t, PrivilegeTypeInsert, arr[0].typ)
			assert.Equal(t, "__mo_index_target", arr[0].tableName)
		})
	}
}

func TestExtractPrivilegeTipsFromTableChanges(t *testing.T) {
	tests := []struct {
		name           string
		databaseName   string
		tableName      string
		isClusterTable bool
	}{
		{name: "ordinary table", databaseName: "db1", tableName: "secret"},
		{name: "cluster table", databaseName: moCatalog, tableName: "tenant_secret", isClusterTable: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan2.Query{
				StmtType: plan.Query_SELECT,
				Nodes: []*plan2.Node{{
					NodeType: plan.Node_FUNCTION_SCAN,
					ObjRef:   &plan2.ObjectRef{SchemaName: tt.databaseName, ObjName: tt.tableName},
					TableDef: &plan2.TableDef{TableType: "func_table", TblFunc: &plan.TableFunction{Name: "table_changes"}},
				}},
			}}}
			arr := extractPrivilegeTipsFromPlan(p)
			require.Len(t, arr, 1)
			assert.Equal(t, PrivilegeTypeSelect, arr[0].typ)
			assert.Equal(t, tt.databaseName, arr[0].databaseName)
			assert.Equal(t, tt.tableName, arr[0].tableName)
			assert.Equal(t, tt.isClusterTable, arr[0].isClusterTable)
			assert.Equal(t, clusterTableSelect, arr[0].clusterTableOperation)
		})
	}
}

func Test_determineDML(t *testing.T) {
	type arg struct {
		stmt tree.Statement
		p    *plan2.Plan
	}

	args := []arg{
		{
			stmt: &tree.Select{},
			p: &plan2.Plan{
				Plan: &plan2.Plan_Query{
					Query: &plan2.Query{
						Nodes: []*plan2.Node{
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "t", ObjName: "a"}},
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "s", ObjName: "b"}},
						},
					},
				},
			},
		},
		{
			stmt: &tree.Update{},
			p: &plan2.Plan{
				Plan: &plan2.Plan_Query{
					Query: &plan2.Query{
						Nodes: []*plan2.Node{
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "t", ObjName: "a"}},
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "s", ObjName: "b"}},
							{NodeType: plan.Node_INSERT},
						},
					},
				},
			},
		},
		{
			stmt: &tree.Delete{},
			p: &plan2.Plan{
				Plan: &plan2.Plan_Query{
					Query: &plan2.Query{
						Nodes: []*plan2.Node{
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "t", ObjName: "a"}},
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "s", ObjName: "b"}},
							{NodeType: plan.Node_DELETE},
						},
					},
				},
			},
		},
		{ //insert into select
			stmt: &tree.Insert{},
			p: &plan2.Plan{
				Plan: &plan2.Plan_Query{
					Query: &plan2.Query{
						Nodes: []*plan2.Node{
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "t", ObjName: "a"}},
							{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan2.ObjectRef{SchemaName: "s", ObjName: "b"}},
							{NodeType: plan.Node_INSERT, ObjRef: &plan2.ObjectRef{SchemaName: "s", ObjName: "b"}},
						},
					},
				},
			},
		},
	}

	convey.Convey("select/update/delete/insert succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		for _, a := range args {
			priv := determinePrivilegeSetOfStatement(a.stmt)
			ses := newSes(ctrl)

			rowsOfMoUserGrant := [][]interface{}{
				{0, false},
			}

			sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, nil, nil, nil, nil, nil, nil, nil)

			arr := extractPrivilegeTipsFromPlan(a.p)
			convertPrivilegeTipsToPrivilege(priv, arr)

			roleIds := []int{
				int(ses.GetTenantInfo().GetDefaultRoleID()),
			}

			for _, roleId := range roleIds {
				for _, entry := range priv.entries {
					sql, _ := getSqlForCheckRoleHasTableLevelPrivilege(context.TODO(), int64(roleId), entry.privilegeId, entry.databaseName, entry.tableName)
					sql2result[sql] = newMrsForWithGrantOptionPrivilege([][]interface{}{
						{entry.privilegeId, true},
					})
				}
			}

			var rows [][]interface{}
			makeSql := func(entry privilegeEntry) {
				pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
				convey.So(err, convey.ShouldBeNil)
				for i, pl := range pls {
					for _, roleId := range roleIds {
						sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
						convey.So(err, convey.ShouldBeNil)
						if i == 0 {
							rows = [][]interface{}{
								{0, true},
							}
						} else {
							rows = [][]interface{}{}
						}
						sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
					}
				}
			}
			for _, entry := range priv.entries {
				if entry.privilegeEntryTyp == privilegeEntryTypeGeneral {
					makeSql(entry)
				} else if entry.privilegeEntryTyp == privilegeEntryTypeCompound {
					for _, mi := range entry.compound.items {
						tempEntry := privilegeEntriesMap[mi.privilegeTyp]
						tempEntry.databaseName = mi.dbName
						tempEntry.tableName = mi.tableName
						tempEntry.privilegeEntryTyp = privilegeEntryTypeGeneral
						tempEntry.compound = nil
						makeSql(tempEntry)
					}
				}
			}

			sql := getSqlForInheritedRoleIdOfRoleId(0)
			sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

			bh := newBh(ctrl, sql2result)
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ses.GetTxnHandler().GetTxnCtx(), ses, a.stmt, a.p)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}

	})

	convey.Convey("select/update/delete/insert succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		for _, a := range args {
			priv := determinePrivilegeSetOfStatement(a.stmt)
			ses := newSes(ctrl)

			rowsOfMoUserGrant := [][]interface{}{
				{0, false},
			}

			//grant role 1 to role 0
			roleIdsInMoRoleGrant := []int{0}
			rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
			rowsOfMoRoleGrant[0] = [][]interface{}{
				{1, true},
			}

			sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, nil, nil, nil, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

			arr := extractPrivilegeTipsFromPlan(a.p)
			convertPrivilegeTipsToPrivilege(priv, arr)

			//role 0 does not have the select
			//role 1 has the select
			roleIds := []int{
				int(ses.GetTenantInfo().GetDefaultRoleID()), 1,
			}

			for _, roleId := range roleIds {
				for _, entry := range priv.entries {
					sql, _ := getSqlFromPrivilegeEntry(context.TODO(), int64(roleId), entry)
					var rows [][]interface{}
					if roleId == 1 {
						rows = [][]interface{}{
							{entry.privilegeId, true},
						}
					}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
				}
			}

			var rows [][]interface{}
			roles := []int64{0, 1, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID()))}
			makeSql := func(entry privilegeEntry, grantRole1 bool) {
				pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
				convey.So(err, convey.ShouldBeNil)
				for _, pl := range pls {
					for _, roleId := range roles {
						sql, err := getSqlForPrivilege(context.TODO(), roleId, entry, pl)
						convey.So(err, convey.ShouldBeNil)
						if roleId == 1 && grantRole1 {
							rows = [][]interface{}{
								{1, true},
							}
						} else {
							rows = [][]interface{}{}
						}
						sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
					}
				}
			}

			for _, entry := range priv.entries {
				if entry.privilegeEntryTyp == privilegeEntryTypeGeneral {
					makeSql(entry, true)
				} else if entry.privilegeEntryTyp == privilegeEntryTypeCompound {
					for _, mi := range entry.compound.items {
						tempEntry := privilegeEntriesMap[mi.privilegeTyp]
						tempEntry.databaseName = mi.dbName
						tempEntry.tableName = mi.tableName
						tempEntry.privilegeEntryTyp = privilegeEntryTypeGeneral
						tempEntry.compound = nil
						makeSql(tempEntry, true)
						for _, cover := range []PrivilegeType{PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
							tempEntry.privilegeId = cover
							makeSql(tempEntry, false)
						}
					}
				}
			}

			sql := getSqlForInheritedRoleIdOfRoleId(0)
			sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
				{1, true},
			})
			sql = getSqlForInheritedRoleIdOfRoleId(1)
			sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

			bh := newBh(ctrl, sql2result)

			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ses.GetTxnHandler().GetTxnCtx(), ses, a.stmt, a.p)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("select/update/delete/insert fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		for _, a := range args {
			priv := determinePrivilegeSetOfStatement(a.stmt)
			ses := newSes(ctrl)

			rowsOfMoUserGrant := [][]interface{}{
				{0, false},
			}

			//grant role 1 to role 0
			roleIdsInMoRoleGrant := []int{0, 1}
			rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
			rowsOfMoRoleGrant[0] = [][]interface{}{
				{1, true},
			}
			rowsOfMoRoleGrant[0] = [][]interface{}{}

			sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, nil, nil, nil, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

			arr := extractPrivilegeTipsFromPlan(a.p)
			convertPrivilegeTipsToPrivilege(priv, arr)

			//role 0,1 does not have the select
			roleIds := []int{
				int(ses.GetTenantInfo().GetDefaultRoleID()), 1,
			}

			for _, roleId := range roleIds {
				for _, entry := range priv.entries {
					sql, _ := getSqlFromPrivilegeEntry(context.TODO(), int64(roleId), entry)
					rows := make([][]interface{}, 0)
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
				}
			}

			var rows [][]interface{}
			roles := []int64{0, 1, 2, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID()))}
			makeSql := func(entry privilegeEntry) {
				pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
				convey.So(err, convey.ShouldBeNil)
				for _, pl := range pls {
					for _, roleId := range roles {
						sql, err := getSqlForPrivilege(context.TODO(), roleId, entry, pl)
						convey.So(err, convey.ShouldBeNil)
						rows = [][]interface{}{}
						sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
					}
				}
			}

			for _, entry := range priv.entries {
				if entry.privilegeEntryTyp == privilegeEntryTypeGeneral {
					makeSql(entry)
				} else if entry.privilegeEntryTyp == privilegeEntryTypeCompound {
					for _, mi := range entry.compound.items {
						tempEntry := privilegeEntriesMap[mi.privilegeTyp]
						tempEntry.databaseName = mi.dbName
						tempEntry.tableName = mi.tableName
						tempEntry.privilegeEntryTyp = privilegeEntryTypeGeneral
						tempEntry.compound = nil
						makeSql(tempEntry)
						for _, cover := range []PrivilegeType{PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
							tempEntry.privilegeId = cover
							makeSql(tempEntry)
						}
					}
				}
			}

			sql := getSqlForInheritedRoleIdOfRoleId(0)
			sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
				{1, true},
			})
			sql = getSqlForInheritedRoleIdOfRoleId(1)
			sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
				{2, true},
			})
			sql = getSqlForInheritedRoleIdOfRoleId(2)
			sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

			bh := newBh(ctrl, sql2result)

			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ses.GetTxnHandler().GetTxnCtx(), ses, a.stmt, a.p)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeFalse)
		}
	})
}

func TestReplacePrivilegeRequiresDeleteForConflictingTargets(t *testing.T) {
	const (
		dbName    = "replace_priv_edge"
		tableName = "t_priv"
	)

	convey.Convey("replace with real primary key requires delete privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Replace{}

		ses := newSes(ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
		addTablePrivilegeResultsForRole(t, sql2result, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID())), dbName, tableName, nil)
		sql2result[getSqlForInheritedRoleIdOfRoleId(0)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
			ses.GetTxnHandler().GetTxnCtx(),
			ses,
			stmt,
			makeReplacePrivilegePlan(dbName, tableName, false, false),
		)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		// Call the plan owner directly: wrapper admission must not be the only
		// protection, and REPLACE still needs DELETE after unwrapping.
		for _, wrapped := range []tree.Statement{tree.NewExplainStmt(stmt, "text"), tree.NewExplainAnalyze(stmt, "text"), tree.NewExplainPhyPlan(stmt, "text")} {
			allowed, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ses.GetTxnHandler().GetTxnCtx(), ses, wrapped, makeReplacePrivilegePlan(dbName, tableName, false, false))
			require.NoError(t, err)
			require.False(t, allowed)
			wrapped.Free()
		}

	})

	convey.Convey("replace on fake pk table without unique indexes remains insert only", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Replace{}

		ses := newSes(ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
		addTablePrivilegeResultsForRole(t, sql2result, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID())), dbName, tableName, nil)
		sql2result[getSqlForInheritedRoleIdOfRoleId(0)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
			ses.GetTxnHandler().GetTxnCtx(),
			ses,
			stmt,
			makeReplacePrivilegePlan(dbName, tableName, true, false),
		)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("replace on fake pk table with unique index requires delete privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Replace{}

		ses := newSes(ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
		addTablePrivilegeResultsForRole(t, sql2result, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID())), dbName, tableName, nil)
		sql2result[getSqlForInheritedRoleIdOfRoleId(0)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
			ses.GetTxnHandler().GetTxnCtx(),
			ses,
			stmt,
			makeReplacePrivilegePlan(dbName, tableName, true, true),
		)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("replace on fake pk nullable unique null remains insert only", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Replace{}

		ses := newSes(ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
		addTablePrivilegeResultsForRole(t, sql2result, userPrivilegeID(int64(ses.GetTenantInfo().GetUserID())), dbName, tableName, nil)
		sql2result[getSqlForInheritedRoleIdOfRoleId(0)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
			ses.GetTxnHandler().GetTxnCtx(),
			ses,
			stmt,
			makeReplacePrivilegeNullableUniqueNullPlan(dbName, tableName),
		)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
}

func TestExtractPrivilegeTipsFromPlanSkipsInvalidMultiUpdateCtx(t *testing.T) {
	const (
		dbName    = "multi_update_priv"
		tableName = "t"
	)

	tableDef := &plan.TableDef{
		Name:   tableName,
		DbName: dbName,
	}
	objRef := &plan.ObjectRef{SchemaName: dbName, ObjName: tableName}
	p := &plan2.Plan{
		Plan: &plan2.Plan_Query{
			Query: &plan.Query{
				StmtType: plan.Query_UPDATE,
				Nodes: []*plan.Node{
					{
						NodeType: plan.Node_MULTI_UPDATE,
						UpdateCtxList: []*plan.UpdateCtx{
							nil,
							{},
							{ObjRef: objRef},
							{TableDef: tableDef},
							{ObjRef: objRef, TableDef: tableDef},
						},
					},
				},
			},
		},
	}

	require.NotPanics(t, func() {
		arr := extractPrivilegeTipsFromPlan(p)
		require.Len(t, arr, 1)
		require.Equal(t, PrivilegeTypeUpdate, arr[0].typ)
		require.Equal(t, dbName, arr[0].databaseName)
		require.Equal(t, tableName, arr[0].tableName)
	})
}

func TestNamedWindowValidationDependencyRequiresSelectPrivilege(t *testing.T) {
	const (
		dbName = "tpch"
		nation = "nation"
		region = "region"
	)

	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select 1 from nation window unused_w as (order by (select r_name from region limit 1))", 1)
	require.NoError(t, err)
	queryPlan, err := plan2.BuildPlan(plan2.NewMockCompilerContext(true), stmt, false)
	require.NoError(t, err)
	require.Len(t, queryPlan.GetQuery().GetCatalogDependencies(), 1)
	require.Equal(t, region, queryPlan.GetQuery().GetCatalogDependencies()[0].GetObjName())

	ok := authenticatePlanWithTablePrivileges(
		t, stmt, queryPlan,
		tablePrivilegeFixture{dbName: dbName, tableName: nation, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
		tablePrivilegeFixture{dbName: dbName, tableName: region, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: false}},
	)
	require.False(t, ok)

	okGranted := authenticatePlanWithTablePrivileges(
		t, stmt, queryPlan,
		tablePrivilegeFixture{dbName: dbName, tableName: nation, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
		tablePrivilegeFixture{dbName: dbName, tableName: region, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
	)
	require.True(t, okGranted)
}

func TestNamedWindowValidationSpecialScansRequireSelectPrivilege(t *testing.T) {
	const (
		nation = "nation"
		region = "region"
	)

	tests := []struct {
		name      string
		sql       string
		database  string
		table     string
		grantScan bool
	}{
		{
			name:     "unused table_changes definition is rejected without select",
			database: "tpch", table: region,
			sql: "select 1 from nation window w as (order by (select count(*) from table_changes('tpch', 'region', '', '1-0')))",
		},
		{
			name:     "unused table_changes definition succeeds with select",
			database: "tpch", table: region, grantScan: true,
			sql: "select 1 from nation window w as (order by (select count(*) from table_changes('tpch', 'region', '', '1-0')))",
		},
		{
			name:     "used table_changes window control succeeds with select",
			database: "tpch", table: region, grantScan: true,
			sql: "select sum(n_nationkey) over w from nation window w as (order by (select count(*) from table_changes('tpch', 'region', '', '1-0')))",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			queryPlan, err := plan2.BuildPlan(plan2.NewMockCompilerContext(true), stmt, false)
			require.NoError(t, err)

			ok := authenticatePlanWithTablePrivileges(
				t, stmt, queryPlan,
				tablePrivilegeFixture{dbName: "tpch", tableName: nation, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
				tablePrivilegeFixture{dbName: tc.database, tableName: tc.table, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: tc.grantScan}},
			)
			require.Equal(t, tc.grantScan, ok)
		})
	}
}

func TestNamedWindowR2NestedValidationDependencyRequiresSelectPrivilege(t *testing.T) {
	const (
		dbName = "tpch"
		nation = "nation"
		region = "region"
	)

	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "nested unused table scan",
			sql:  "select 1 from nation window outer_w as (order by (select 1 from nation window inner_w as (order by (select r_name from region limit 1))))",
		},
		{
			name: "nested unused table_changes scan",
			sql:  "select 1 from nation window outer_w as (order by (select 1 from nation window inner_w as (order by (select count(*) from table_changes('tpch', 'region', '', '1-0')))))",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			queryPlan, err := plan2.BuildPlan(plan2.NewMockCompilerContext(true), stmt, false)
			require.NoError(t, err)

			denied := authenticatePlanWithTablePrivileges(
				t, stmt, queryPlan,
				tablePrivilegeFixture{dbName: dbName, tableName: nation, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
				tablePrivilegeFixture{dbName: dbName, tableName: region, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: false}},
			)
			require.False(t, denied)

			granted := authenticatePlanWithTablePrivileges(
				t, stmt, queryPlan,
				tablePrivilegeFixture{dbName: dbName, tableName: nation, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
				tablePrivilegeFixture{dbName: dbName, tableName: region, allowed: map[PrivilegeType]bool{PrivilegeTypeSelect: true}},
			)
			require.True(t, granted)
		})
	}
}

func makeReplacePrivilegePlan(dbName, tableName string, fakePK bool, uniqueIndex bool) *plan2.Plan {
	pkName := "id"
	if fakePK {
		pkName = catalog.FakePrimaryKeyColName
	}
	tableDef := &plan.TableDef{
		Name:   tableName,
		DbName: dbName,
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: pkName,
			Names:       []string{pkName},
		},
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID},
			{Name: pkName},
			{Name: "v"},
		},
	}
	if uniqueIndex {
		tableDef.Indexes = []*plan.IndexDef{
			{
				IndexName:      "u_v",
				Parts:          []string{"v"},
				Unique:         true,
				IndexTableName: "__mo_index_u_v",
			},
		}
	}
	objRef := &plan.ObjectRef{SchemaName: dbName, ObjName: tableName}
	return &plan2.Plan{
		Plan: &plan2.Plan_Query{
			Query: &plan.Query{
				StmtType: plan.Query_INSERT,
				Nodes: []*plan.Node{
					{
						NodeType: plan.Node_TABLE_SCAN,
						ObjRef:   objRef,
						TableDef: tableDef,
					},
					{
						NodeType: plan.Node_PRE_INSERT,
						PreInsertCtx: &plan.PreInsertCtx{
							Ref:      objRef,
							TableDef: tableDef,
						},
					},
					{
						NodeType: plan.Node_MULTI_UPDATE,
						UpdateCtxList: []*plan.UpdateCtx{
							{
								ObjRef:   objRef,
								TableDef: tableDef,
							},
						},
					},
				},
			},
		},
	}
}

func makeReplacePrivilegeNullableUniqueNullPlan(dbName, tableName string) *plan2.Plan {
	const (
		valueTag   int32 = 10
		projectTag int32 = 20
	)
	tableDef := &plan.TableDef{
		Name:   tableName,
		DbName: dbName,
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.FakePrimaryKeyColName,
			Names:       []string{catalog.FakePrimaryKeyColName},
		},
		Cols: []*plan.ColDef{
			{Name: catalog.Row_ID},
			{Name: catalog.FakePrimaryKeyColName},
			{Name: "v"},
		},
		Indexes: []*plan.IndexDef{
			{
				IndexName:      "u_v",
				Parts:          []string{"v"},
				Unique:         true,
				IndexTableName: "__mo_index_u_v",
			},
		},
	}
	objRef := &plan.ObjectRef{SchemaName: dbName, ObjName: tableName}
	fakePKRef := plan.ColRef{RelPos: 0, ColPos: 0, Name: catalog.FakePrimaryKeyColName}
	uniqueRef := plan.ColRef{RelPos: 0, ColPos: 1, Name: "v"}
	oldRowIDRef := plan.ColRef{RelPos: 0, ColPos: 2, Name: catalog.Row_ID}
	oldPKRef := plan.ColRef{RelPos: 0, ColPos: 3, Name: catalog.FakePrimaryKeyColName}

	return &plan2.Plan{
		Plan: &plan2.Plan_Query{
			Query: &plan.Query{
				StmtType: plan.Query_INSERT,
				Nodes: []*plan.Node{
					{
						NodeType:    plan.Node_VALUE_SCAN,
						BindingTags: []int32{valueTag},
						RowsetData: &plan.RowsetData{
							RowCount: 1,
							Cols: []*plan.ColData{
								{
									Data: []*plan.RowsetExpr{{
										RowPos: 0,
										Expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
											Value: &plan.Literal_I32Val{I32Val: 1},
										}}},
									}},
								},
								{
									Data: []*plan.RowsetExpr{{
										RowPos: 0,
										Expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
											Isnull: true,
										}}},
									}},
								},
							},
						},
					},
					{
						NodeType:    plan.Node_PROJECT,
						BindingTags: []int32{projectTag},
						ProjectList: []*plan.Expr{
							{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: valueTag, ColPos: 0}}},
							{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: valueTag, ColPos: 1}}},
							{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
							{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
						},
					},
					{
						NodeType: plan.Node_MULTI_UPDATE,
						Children: []int32{1},
						UpdateCtxList: []*plan.UpdateCtx{
							{
								ObjRef:     objRef,
								TableDef:   tableDef,
								InsertCols: []plan.ColRef{fakePKRef, uniqueRef},
								DeleteCols: []plan.ColRef{oldRowIDRef, oldPKRef},
							},
						},
					},
				},
			},
		},
	}
}

func TestReplaceStaticNullHelpers(t *testing.T) {
	const (
		valueTag       int32 = 10
		projectTag     int32 = 20
		lockTag        int32 = 30
		badValueTag    int32 = 40
		emptyValueTag  int32 = 50
		noDataValueTag int32 = 60
	)

	nullLit := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	nonNullLit := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_I32Val{I32Val: 1},
	}}}
	colExpr := func(tag, pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: pos}}}
	}
	colData := func(exprs ...*plan.Expr) *plan.ColData {
		data := make([]*plan.RowsetExpr, 0, len(exprs))
		for i, expr := range exprs {
			if expr == nil {
				data = append(data, nil)
				continue
			}
			data = append(data, &plan.RowsetExpr{RowPos: int32(i), Expr: expr})
		}
		return &plan.ColData{Data: data}
	}

	query := &plan.Query{
		Nodes: []*plan.Node{
			{
				NodeType:    plan.Node_VALUE_SCAN,
				BindingTags: []int32{valueTag},
				RowsetData: &plan.RowsetData{
					Cols: []*plan.ColData{
						colData(nullLit, nullLit),
						colData(nullLit, nonNullLit),
						nil,
					},
				},
			},
			{
				NodeType:    plan.Node_PROJECT,
				BindingTags: []int32{projectTag},
				Children:    []int32{0},
				ProjectList: []*plan.Expr{
					colExpr(valueTag, 0),
					colExpr(valueTag, 1),
					nullLit,
					nonNullLit,
				},
			},
			{
				NodeType:    plan.Node_LOCK_OP,
				BindingTags: []int32{lockTag},
				Children:    []int32{1},
			},
			{
				NodeType:    plan.Node_VALUE_SCAN,
				BindingTags: []int32{badValueTag},
			},
			{
				NodeType:    plan.Node_VALUE_SCAN,
				BindingTags: []int32{emptyValueTag},
				RowsetData: &plan.RowsetData{
					Cols: []*plan.ColData{colData()},
				},
			},
			{
				NodeType:    plan.Node_VALUE_SCAN,
				BindingTags: []int32{noDataValueTag},
				RowsetData: &plan.RowsetData{
					Cols: []*plan.ColData{colData(nil)},
				},
			},
		},
	}
	nodesByTag := replaceNodesByTag(query)

	require.True(t, replaceExprAlwaysStaticNull(nullLit, nil, query, nodesByTag, 0))
	require.False(t, replaceExprAlwaysStaticNull(nonNullLit, nil, query, nodesByTag, 0))
	require.False(t, replaceExprAlwaysStaticNull(nil, nil, query, nodesByTag, 0))
	require.False(t, replaceExprAlwaysStaticNull(nullLit, nil, query, nodesByTag, 33))

	require.True(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: projectTag, ColPos: 0}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: projectTag, ColPos: 1}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: projectTag, ColPos: 99}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: 999, ColPos: 0}, nil, query, nodesByTag))

	require.True(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: valueTag, ColPos: 0}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: valueTag, ColPos: 1}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: valueTag, ColPos: 2}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: valueTag, ColPos: 3}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: badValueTag, ColPos: 0}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: emptyValueTag, ColPos: 0}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: noDataValueTag, ColPos: 0}, nil, query, nodesByTag))

	require.True(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: lockTag, ColPos: 0}, nil, query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: lockTag, ColPos: 1}, nil, query, nodesByTag))
	require.True(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: 0, ColPos: 0}, query.Nodes[2], query, nodesByTag))
	require.False(t, replaceColRefAlwaysStaticNull(plan.ColRef{RelPos: 0, ColPos: 1}, query.Nodes[2], query, nodesByTag))

	require.True(t, replaceNodeOutputAlwaysStaticNull(query.Nodes[1], 0, query, nodesByTag, 0))
	require.False(t, replaceNodeOutputAlwaysStaticNull(query.Nodes[1], 99, query, nodesByTag, 0))
	require.True(t, replaceNodeOutputAlwaysStaticNull(query.Nodes[2], 0, query, nodesByTag, 0))
	require.False(t, replaceNodeOutputAlwaysStaticNull(nil, 0, query, nodesByTag, 0))
	require.False(t, replaceNodeOutputAlwaysStaticNull(query.Nodes[1], 0, query, nodesByTag, 33))
	require.False(t, replaceNodeOutputAlwaysStaticNull(&plan.Node{NodeType: plan.Node_TABLE_SCAN}, 0, query, nodesByTag, 0))
	require.False(t, replaceNodeOutputAlwaysStaticNull(&plan.Node{NodeType: plan.Node_LOCK_OP}, 0, query, nodesByTag, 0))

	require.Same(t, query.Nodes[1], replaceInputNodeByOrdinal(query.Nodes[2], query, 0))
	require.Nil(t, replaceInputNodeByOrdinal(nil, query, 0))
	require.Nil(t, replaceInputNodeByOrdinal(query.Nodes[2], nil, 0))
	require.Nil(t, replaceInputNodeByOrdinal(query.Nodes[2], query, -1))
	require.Nil(t, replaceInputNodeByOrdinal(query.Nodes[2], query, 1))
	require.Nil(t, replaceInputNodeByOrdinal(&plan.Node{Children: []int32{-1}}, query, 0))
	require.Nil(t, replaceInputNodeByOrdinal(&plan.Node{Children: []int32{99}}, query, 0))

	castNull := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast"},
		Args: []*plan.Expr{nullLit},
	}}}
	nonCastNull := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "coalesce"},
		Args: []*plan.Expr{nullLit},
	}}}
	emptyFunc := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast"},
	}}}
	require.True(t, replaceExprAlwaysStaticNull(castNull, nil, query, nodesByTag, 0))
	require.False(t, replaceExprAlwaysStaticNull(nonCastNull, nil, query, nodesByTag, 0))
	require.False(t, replaceExprAlwaysStaticNull(emptyFunc, nil, query, nodesByTag, 0))
	require.True(t, replaceFunctionPreservesNull(castNull.GetF()))
	require.False(t, replaceFunctionPreservesNull(nil))
	require.False(t, replaceFunctionPreservesNull(&plan.Function{}))
	require.False(t, replaceFunctionPreservesNull(nonCastNull.GetF()))
}

func TestReplaceTargetIsInsertOnlyGuards(t *testing.T) {
	fakePKTable := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
	}
	realPKTable := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	uniqueFakePKTable := &plan.TableDef{
		Pkey:    &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		Indexes: []*plan.IndexDef{{Unique: true}},
	}

	require.False(t, replaceTargetIsInsertOnly(nil, nil, nil))
	require.False(t, replaceTargetIsInsertOnly(&plan.UpdateCtx{}, nil, nil))
	require.False(t, replaceTargetIsInsertOnly(&plan.UpdateCtx{TableDef: &plan.TableDef{}}, nil, nil))
	require.False(t, replaceTargetIsInsertOnly(&plan.UpdateCtx{TableDef: realPKTable}, nil, nil))
	require.True(t, replaceTargetIsInsertOnly(&plan.UpdateCtx{TableDef: fakePKTable}, nil, nil))
	require.False(t, replaceTargetIsInsertOnly(&plan.UpdateCtx{TableDef: uniqueFakePKTable}, nil, nil))
	require.False(t, replaceDeleteColsAlwaysStaticNull(nil, nil, nil))
	require.False(t, replaceDeleteColsAlwaysStaticNull(&plan.UpdateCtx{}, nil, nil))
}

func addTablePrivilegeResultsForRole(
	t *testing.T,
	sql2result map[string]ExecResult,
	roleID int64,
	dbName string,
	tableName string,
	allowed map[PrivilegeType]bool,
) {
	t.Helper()
	privTypes := []PrivilegeType{
		PrivilegeTypeSelect,
		PrivilegeTypeInsert,
		PrivilegeTypeDelete,
		PrivilegeTypeTableAll,
		PrivilegeTypeTableOwnership,
	}
	for _, privType := range privTypes {
		entry := privilegeEntriesMap[privType]
		entry.objType = objectTypeTable
		entry.databaseName = dbName
		entry.tableName = tableName
		levels, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
		require.NoError(t, err)
		for _, level := range levels {
			sql, err := getSqlForPrivilege(context.TODO(), roleID, entry, level)
			require.NoError(t, err)
			rows := [][]interface{}{}
			if allowed[privType] {
				rows = [][]interface{}{{entry.privilegeId, true}}
			}
			sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
		}
	}
}

func (bh *backgroundExecTest) mockRoleLookup(t *testing.T, name string, rows [][]interface{}) {
	t.Helper()
	sql, err := getSqlForRoleIdOfRole(context.TODO(), name)
	require.NoError(t, err)
	bh.sql2result[sql] = newMrsForRoleIdOfRole(rows)
}

func (bh *backgroundExecTest) mockUserLookup(t *testing.T, name string, rows [][]interface{}) {
	t.Helper()
	sql, err := getSqlForPasswordOfUser(context.TODO(), name)
	require.NoError(t, err)
	bh.sql2result[sql] = newMrsForPasswordOfUser(rows)
}

func Test_doGrantRole(t *testing.T) {
	roles := []string{"r1", "r2", "r3"}
	roleTargets := []string{"r4", "r5", "r6"}
	userTargets := []string{"u4", "u5", "u6"}
	chain := [][]interface{}{{0, 1, true}, {1, 2, true}, {3, 4, true}}
	for _, tc := range []struct {
		name                     string
		from, toRoles, toUsers   []string
		grants                   [][]interface{}
		grantOption              bool
		missingRole, missingUser bool
		wantErr                  bool
	}{
		{name: "roles", from: roles, toRoles: roleTargets},
		{name: "users", from: roles, toUsers: userTargets},
		{name: "mixed", from: roles, toRoles: []string{"u4", "u5"}, toUsers: []string{"u6"}},
		{name: "insert", from: roles, toRoles: []string{"u4", "u5"}, toUsers: []string{"u6"}, grants: chain},
		{name: "update", from: roles, toRoles: []string{"u4", "u5"}, toUsers: []string{"u6"}, grants: chain, grantOption: true},
		{name: "direct cycle", from: []string{"r1"}, toRoles: []string{"r1"}, wantErr: true},
		{name: "indirect cycle", from: roles, toRoles: []string{"r4", "r5"}, toUsers: []string{"u6"},
			grants: [][]interface{}{{1, 0, true}, {2, 1, true}, {3, 2, true}, {4, 2, true}}, grantOption: true, wantErr: true},
		{name: "missing role", from: roles, toRoles: roleTargets, missingRole: true, wantErr: true},
		{name: "missing user", from: roles, toUsers: userTargets, missingUser: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh, reset := stubBackgroundExec()
			defer reset()
			ses := newSes(gomock.NewController(t))
			defer ses.Close()
			bh.mockTransaction()
			stmt := &tree.GrantRole{GrantOption: tc.grantOption}
			for i, name := range tc.from {
				stmt.Roles = append(stmt.Roles, &tree.Role{UserName: name})
				var rows [][]interface{}
				if !tc.missingRole {
					rows = [][]interface{}{{i}}
				}
				bh.mockRoleLookup(t, name, rows)
			}
			for i, name := range tc.toRoles {
				stmt.Users = append(stmt.Users, &tree.User{Username: name})
				bh.mockRoleLookup(t, name, [][]interface{}{{i + len(tc.from)}})
				if len(tc.toUsers) > 0 {
					bh.mockUserLookup(t, name, nil)
				}
			}
			for _, name := range tc.toUsers {
				id := len(stmt.Users)
				stmt.Users = append(stmt.Users, &tree.User{Username: name})
				bh.mockRoleLookup(t, name, nil)
				var rows [][]interface{}
				if !tc.missingUser {
					rows = [][]interface{}{{id, "111", id}}
					sql, err := getSqlForRoleOfUser(context.TODO(), int64(id), moAdminRoleName)
					require.NoError(t, err)
					bh.sql2result[sql] = newMrsForRoleOfUser(nil)
				}
				bh.mockUserLookup(t, name, rows)
			}
			bh.sql2result[getSqlForGetAllStuffRoleGrantFormat()] = newMrsForGetAllStuffRoleGrant(tc.grants)
			for from := range stmt.Roles {
				for i := range stmt.Users {
					to := i
					isRole := i < len(tc.toRoles)
					if isRole {
						to += len(stmt.Roles)
					}
					var rows [][]interface{}
					if tc.grantOption {
						rows = [][]interface{}{{from, to, false}}
					}
					if isRole {
						sql := getSqlForCheckRoleGrant(int64(from), int64(to))
						bh.sql2result[sql] = newMrsForCheckRoleGrant(rows)
					} else {
						sql := getSqlForCheckUserGrant(int64(from), int64(to))
						bh.sql2result[sql] = newMrsForCheckUserGrant(rows)
					}
				}
			}
			err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func Test_doRevokeRole(t *testing.T) {
	roles := []string{"r4", "r5", "r6"}
	for _, tc := range []struct {
		name            string
		targets         []string
		users, ifExists bool
		missing         string
		invalidLookup   bool
		wantErr         string
	}{
		{name: "roles", targets: roles},
		{name: "roles with if exists", targets: roles, ifExists: true},
		{name: "missing role", targets: roles, missing: "r1", wantErr: "there is no role r1"},
		{name: "invalid role lookup", targets: []string{"u1", "u2", "u3"}, users: true, missing: "u2",
			invalidLookup: true, wantErr: "it is not the type of result set"},
		{name: "missing user", targets: []string{"u1", "u2", "u3"}, users: true, missing: "u2", wantErr: "there is no role or user u2"},
		{name: "users", targets: []string{"u4", "u5", "u6"}, users: true},
		// IF EXISTS applies to the grantee after FROM. The granted role must exist.
		{name: "missing role with if exists", targets: roles, missing: "r1", ifExists: true, wantErr: "there is no role r1"},
		{name: "missing user with if exists", targets: []string{"u1", "u2", "u3"}, users: true, missing: "u2", ifExists: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh, reset := stubBackgroundExec()
			defer reset()
			ses := newSes(gomock.NewController(t))
			defer ses.Close()
			bh.mockTransaction()
			stmt := &tree.RevokeRole{IfExists: tc.ifExists}
			for id, name := range []string{"r1", "r2", "r3"} {
				stmt.Roles = append(stmt.Roles, &tree.Role{UserName: name})
				var rows [][]interface{}
				if tc.missing != name {
					rows = [][]interface{}{{id}}
				}
				bh.mockRoleLookup(t, name, rows)
			}
			for i, name := range tc.targets {
				stmt.Users = append(stmt.Users, &tree.User{Username: name})
				id := i + len(stmt.Roles)
				if !tc.users {
					bh.mockRoleLookup(t, name, [][]interface{}{{id}})
					continue
				}
				if !tc.invalidLookup {
					bh.mockRoleLookup(t, name, nil)
					id = i
				}
				var rows [][]interface{}
				if tc.missing != name {
					rows = [][]interface{}{{id}}
				}
				bh.mockUserLookup(t, name, rows)
			}
			err := doRevokeRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDirectTableGrantTargets(t *testing.T) {
	ctx := t.Context()
	bh := newBackgroundExecTest()
	name := &tree.Role{UserName: "reporting"}
	roleSQL, err := getSqlForRoleIdOfRole(ctx, name.UserName)
	require.NoError(t, err)
	const userSQL = "select user_id from mo_catalog.mo_user where user_name = 'reporting'"
	const localSQL = userSQL + " and user_host = 'localhost'"
	bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(4)}})
	bh.sql2result[userSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(7)}})
	bh.sql2result[localSQL] = bh.sql2result[userSQL]

	// An existing role wins for an unqualified principal. An explicit
	// account with the same name must never use that role's privileges.
	got, err := resolvePrivilegeTarget(ctx, bh, name, tree.OBJECT_TYPE_TABLE)
	require.NoError(t, err)
	require.Equal(t, &verifiedRole{typ: roleType, id: 4, name: "reporting"}, got)
	host := "%"
	explicit := &tree.Role{UserName: name.UserName, UserHost: &host}
	user := &verifiedRole{typ: userType, id: -8, name: "@user:7"}
	got, err = resolvePrivilegeTarget(ctx, bh, explicit, tree.OBJECT_TYPE_TABLE)
	require.NoError(t, err)
	require.Equal(t, user, got)

	bh.sql2result[roleSQL] = newMrsForRoleIdOfRole(nil)
	got, err = resolvePrivilegeTarget(ctx, bh, name, tree.OBJECT_TYPE_TABLE)
	require.NoError(t, err)
	require.Equal(t, user, got)
	got, err = resolvePrivilegeTarget(ctx, bh, name, tree.OBJECT_TYPE_ACCOUNT)
	require.NoError(t, err)
	require.Nil(t, got)
	host = "elsewhere"
	bh.sql2result[userSQL+" and user_host = 'elsewhere'"] = newMrsForRoleIdOfRole(nil)
	got, err = resolvePrivilegeTarget(ctx, bh, explicit, tree.OBJECT_TYPE_TABLE)
	require.NoError(t, err)
	require.Nil(t, got)
	for _, id := range []int64{-1, 1 << 31} {
		bh.sql2result[userSQL] = newMrsForRoleIdOfRole([][]interface{}{{id}})
		_, err = resolvePrivilegeTarget(ctx, bh, name, tree.OBJECT_TYPE_TABLE)
		require.ErrorContains(t, err, "invalid user ID")
	}
}

func TestDirectTableGrantUnsupportedOptions(t *testing.T) {
	ses := newSes(gomock.NewController(t))
	ctx := ses.GetTxnHandler().GetTxnCtx()
	bh := newBackgroundExecTest()
	bh.sql2result["select user_id from mo_catalog.mo_user where user_name = 'reader' and user_host = 'localhost'"] = newMrsForRoleIdOfRole([][]interface{}{{7}})
	host := "localhost"
	grant := &tree.GrantPrivilege{
		ObjType:     tree.OBJECT_TYPE_TABLE,
		Roles:       []*tree.Role{{UserName: "reader", UserHost: &host}},
		Privileges:  []*tree.Privilege{{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT}},
		GrantOption: true,
	}
	require.ErrorContains(t, doGrantPrivilege(ctx, ses, grant, bh), "WITH GRANT OPTION")
	grant.GrantOption = false
	grant.Privileges[0].ColumnList = []*tree.UnresolvedName{tree.NewUnresolvedColName("id")}
	require.ErrorContains(t, doGrantPrivilege(ctx, ses, grant, bh), "column-level direct user grants")
	revoke := &tree.RevokePrivilege{ObjType: grant.ObjType, Roles: grant.Roles, Privileges: grant.Privileges}
	require.ErrorContains(t, doRevokePrivilege(ctx, ses, revoke, bh), "column-level direct user revokes")
}

func testPrivilegeChanges(t *testing.T,
	run func(context.Context, FeSession, *tree.GrantPrivilege, BackgroundExec) error,
) {
	t.Helper()
	relationLevels := func(name string) []tree.PrivilegeLevel {
		return []tree.PrivilegeLevel{
			{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR, DbName: "d"},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: name},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_TABLE, TabName: name},
		}
	}
	for _, tc := range []struct {
		name      string
		object    tree.ObjectType
		privilege tree.PrivilegeType
		levels    []tree.PrivilegeLevel
	}{
		{"account", tree.OBJECT_TYPE_ACCOUNT, tree.PRIVILEGE_TYPE_STATIC_CREATE_DATABASE, []tree.PrivilegeLevel{{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR}}},
		{"database", tree.OBJECT_TYPE_DATABASE, tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES, []tree.PrivilegeLevel{
			{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE, DbName: "d"},
			{Level: tree.PRIVILEGE_LEVEL_TYPE_TABLE, TabName: "d"},
		}},
		{"table", tree.OBJECT_TYPE_TABLE, tree.PRIVILEGE_TYPE_STATIC_SELECT, relationLevels("t")},
		{"view", tree.OBJECT_TYPE_VIEW, tree.PRIVILEGE_TYPE_STATIC_SELECT, relationLevels("v")},
	} {
		for _, level := range tc.levels {
			t.Run(fmt.Sprintf("%s/%v", tc.name, level.Level), func(t *testing.T) {
				bh, reset := stubBackgroundExec()
				defer reset()
				ses := newSes(gomock.NewController(t))
				defer ses.Close()
				bh.mockTransaction()

				bh.mockRoleLookup(t, "r1", [][]interface{}{{0}})
				ctx := t.Context()

				isRelation := tc.object == tree.OBJECT_TYPE_TABLE || tc.object == tree.OBJECT_TYPE_VIEW
				if isRelation {
					ctx = defines.AttachAccountId(ctx, sysAccountID)
					ses.SetDatabaseName("d")
				}
				switch {
				case isRelation && level.TabName != "":
					lookup := getSqlForCheckDatabaseTable
					if tc.object == tree.OBJECT_TYPE_VIEW {
						lookup = getSqlForCheckDatabaseView
					}
					sql, err := lookup(ctx, "d", level.TabName)
					require.NoError(t, err)
					bh.sql2result[sql] = newMrsForCheckDatabaseTable([][]interface{}{{0}})
				case isRelation && level.Level != tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
					tc.object == tree.OBJECT_TYPE_DATABASE && (level.DbName != "" || level.TabName != ""):
					sql, err := getSqlForCheckDatabase(ctx, "d")
					require.NoError(t, err)
					bh.sql2result[sql] = newMrsForCheckDatabase([][]interface{}{{0}})
				}
				obj, err := convertAstObjectTypeToObjectType(ctx, tc.object)
				require.NoError(t, err)
				id := int64(objectIDAll)
				if tc.object != tree.OBJECT_TYPE_ACCOUNT {
					_, id, err = checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, tc.object, level)
					require.NoError(t, err)
				}
				priv, err := convertAstPrivilegeTypeToPrivilegeType(ctx, tc.privilege, tc.object)
				require.NoError(t, err)
				sql := getSqlForCheckRoleHasPrivilege(0, obj, id, int64(priv))
				bh.sql2result[sql] = newMrsForCheckRoleHasPrivilege(nil)
				stmt := &tree.GrantPrivilege{
					Privileges: []*tree.Privilege{{Type: tc.privilege}},
					ObjType:    tc.object, Level: &level, Roles: []*tree.Role{{UserName: "r1"}},
				}
				require.NoError(t, run(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh))
			})
		}
	}
}

func Test_doGrantPrivilege(t *testing.T) {
	testPrivilegeChanges(t, doGrantPrivilege)
}

func Test_doRevokePrivilege(t *testing.T) {
	testPrivilegeChanges(t, func(ctx context.Context, ses FeSession, grant *tree.GrantPrivilege, bh BackgroundExec) error {
		return doRevokePrivilege(ctx, ses, &tree.RevokePrivilege{
			Privileges: grant.Privileges, ObjType: grant.ObjType, Level: grant.Level, Roles: grant.Roles,
		}, bh)
	})
}

func Test_doDropFunctionWithDB(t *testing.T) {
	convey.Convey("drop function with db", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropDatabase{
			Name: tree.Identifier("abc"),
		}

		ses := &Session{}
		sql := getSqlForCheckUdfWithDb(string(stmt.Name))

		bh.sql2result[sql] = nil
		err := doDropFunctionWithDB(ctx, ses, stmt, nil)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_doDropFunction(t *testing.T) {
	convey.Convey("drop function", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0

		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().AnyTimes()
		bh.EXPECT().Close().Return().AnyTimes()
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		rs := mock_frontend.NewMockExecResult(ctrl)
		rs.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return([]interface{}{rs}).AnyTimes()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		cu := &tree.DropFunction{
			Name: tree.NewFuncName("testFunc",
				tree.ObjectNamePrefix{
					SchemaName:      tree.Identifier("db"),
					CatalogName:     tree.Identifier(""),
					ExplicitSchema:  true,
					ExplicitCatalog: false,
				},
			),
			Args: nil,
		}

		ses := &Session{}
		err := doDropFunction(ctx, ses, cu, nil)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_doDropFunctionIfExists(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh, reset := stubBackgroundExec()
	defer reset()

	ses := newSes(ctrl)
	ctx := ses.GetTxnHandler().GetTxnCtx()
	checkDBSQL, err := getSqlForCheckDatabaseByAccount(ctx, "db")
	require.NoError(t, err)
	bh.sql2result[checkDBSQL] = newMrsForCheckDatabase([][]interface{}{{int64(1)}})
	bh.sql2result[fmt.Sprintf(checkUdfArgs, "testFunc", "db")] = newMrsForCheckDatabase(nil)

	drop := &tree.DropFunction{
		Name: tree.NewFuncName("testFunc",
			tree.ObjectNamePrefix{
				SchemaName:      tree.Identifier("db"),
				ExplicitSchema:  true,
				ExplicitCatalog: false,
			},
		),
		IfExists: true,
	}

	require.NoError(t, doDropFunction(ctx, ses, drop, nil))
	drop.IfExists = false
	require.Error(t, doDropFunction(ctx, ses, drop, nil))
}

func Test_doDropFunctionIfExistsWithDifferentOverload(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		ifExists   bool
		wantErr    bool
		wantCommit bool
	}{
		{
			name:       "if exists ignores a missing signature",
			sql:        "drop function if exists db.testfunc (int)",
			ifExists:   true,
			wantCommit: true,
		},
		{
			name:    "missing signature returns an error",
			sql:     "drop function db.testfunc (int)",
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)

			bh, reset := stubBackgroundExec()
			defer reset()

			ses := newSes(ctrl)
			ctx := ses.GetTxnHandler().GetTxnCtx()
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			drop, ok := stmt.(*tree.DropFunction)
			require.True(t, ok)
			require.Equal(t, test.ifExists, drop.IfExists)

			checkDBSQL, err := getSqlForCheckDatabaseByAccount(ctx, "db")
			require.NoError(t, err)
			bh.sql2result[checkDBSQL] = newMrsForCheckDatabase([][]interface{}{{int64(1)}})
			bh.sql2result[fmt.Sprintf(checkUdfArgs, "testfunc", "db")] = newMrsForCheckUdfArgs([][]interface{}{
				{`[{"name":"arg","type":"varchar"}]`, int64(1), `{}`},
			})

			err = doDropFunction(ctx, ses, drop, nil)
			if test.wantErr {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrDropNonExistsFunction))
			} else {
				require.NoError(t, err)
			}

			require.NotContains(t, bh.executedSQLs, fmt.Sprintf(deleteUserDefinedFunctionFormat, int64(1)))
			if test.wantCommit {
				require.Contains(t, bh.executedSQLs, "commit;")
				require.NotContains(t, bh.executedSQLs, "rollback;")
			} else {
				require.Contains(t, bh.executedSQLs, "rollback;")
				require.NotContains(t, bh.executedSQLs, "commit;")
			}
		})
	}
}

func Test_doDropRole(t *testing.T) {
	convey.Convey("drop role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		for i := range stmt.Roles {
			sqls := getSqlForDeleteRole(int64(i))
			for _, sql := range sqls {
				bh.sql2result[sql] = nil
			}
		}

		err := doDropRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("drop role succ (if exists)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropRole{
			IfExists: true,
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		var mrs *MysqlResultSet
		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			if i == 0 {
				mrs = newMrsForRoleIdOfRole([][]interface{}{})
			} else {
				mrs = newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
			}

			bh.sql2result[sql] = mrs
		}

		for i := range stmt.Roles {
			sqls := getSqlForDeleteRole(int64(i))
			for _, sql := range sqls {
				bh.sql2result[sql] = nil
			}
		}

		err := doDropRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("drop role fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropRole{
			IfExists: false,
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		var mrs *MysqlResultSet
		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			if i == 0 {
				mrs = newMrsForRoleIdOfRole([][]interface{}{})
			} else {
				mrs = newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
			}

			bh.sql2result[sql] = mrs
		}

		for i := range stmt.Roles {
			sqls := getSqlForDeleteRole(int64(i))
			for _, sql := range sqls {
				bh.sql2result[sql] = nil
			}
		}

		err := doDropRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_doDropUser(t *testing.T) {
	convey.Convey("drop user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropUser{
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i, "111", "public"},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), user.Username, moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		for i := range stmt.Users {
			sqls := getSqlForDeleteUser(int64(i))
			for _, sql := range sqls {
				bh.sql2result[sql] = nil
			}
		}

		err := doDropUser(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("drop user succ (if exists)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropUser{
			IfExists: true,
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		var mrs *MysqlResultSet
		//init from roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			if i == 0 {
				mrs = newMrsForPasswordOfUser([][]interface{}{})
			} else {
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i, "111", "public"},
				})
			}

			bh.sql2result[sql] = mrs
			sql, _ = getSqlForCheckUserHasRole(context.TODO(), user.Username, moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		for i := range stmt.Users {
			sqls := getSqlForDeleteUser(int64(i))
			for _, sql := range sqls {
				bh.sql2result[sql] = nil
			}
		}

		err := doDropUser(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("drop user fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropUser{
			IfExists: false,
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		var mrs *MysqlResultSet
		//init from roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			if i == 0 {
				mrs = newMrsForPasswordOfUser([][]interface{}{})
			} else {
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i, "111", "public"},
				})
			}

			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), user.Username, moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		for i := range stmt.Users {
			sqls := getSqlForDeleteUser(int64(i))
			for _, sql := range sqls {
				bh.sql2result[sql] = nil
			}
		}

		err := doDropUser(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_doInterpretCall(t *testing.T) {
	convey.Convey("call procedure without database fails", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_without_database", tree.ObjectNamePrefix{}),
		}
		ses := newSes(ctrl)

		_, err := doInterpretCall(context.Background(), ses, call, false, 0, new(int64), nil)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("call precedure (not exist)fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()
		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
		}

		ses := newSes(ctrl)
		proc := testutil.NewProcess(t)
		proc.Base.FileService = getPu(ses.GetService()).FileService
		proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
		ses.GetTxnCompileCtx().execCtx = &ExecCtx{
			proc: proc,
		}
		ses.SetDatabaseName("procedure_test")
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		sql, err := getSqlForSpBody(ses.GetTxnHandler().GetConnCtx(), string(call.Name.Name.ObjectName), ses.GetDatabaseName())
		convey.So(err, convey.ShouldBeNil)
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		_, err = doInterpretCall(ctx, ses, call, false, 0, new(int64), nil)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("call precedure (not support)fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()
		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
		}

		ses := newSes(ctrl)
		proc := testutil.NewProcess(t)
		proc.Base.FileService = getPu(ses.GetService()).FileService
		proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
		ses.SetDatabaseName("procedure_test")
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		sql, err := getSqlForSpBody(ses.GetTxnHandler().GetConnCtx(), string(call.Name.Name.ObjectName), ses.GetDatabaseName())
		convey.So(err, convey.ShouldBeNil)
		mrs := newMrsForStoredProcedure([][]interface{}{
			{"unsupported", "begin set sid = 1000; end", "[]", ""},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForGetSystemVariablesWithAccount(uint64(ses.GetTenantInfo().GetTenantID()))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql = getSqlForGetSystemVariableValueWithDatabase("procedure_test", "version_compatibility")
		mrs = newMrsForPasswordOfUser([][]interface{}{
			{"0.7"},
		})
		bh.sql2result[sql] = mrs

		_, err = doInterpretCall(ctx, ses, call, false, 0, new(int64), nil)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("call precedure (not support)fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()
		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
		}

		ses := newSes(ctrl)
		proc := testutil.NewProcess(t)
		proc.Base.FileService = getPu(ses.GetService()).FileService
		proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
		ses.SetDatabaseName("procedure_test")
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: proc,
			ses: ses}
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		sql, err := getSqlForSpBody(ses.GetTxnHandler().GetConnCtx(), string(call.Name.Name.ObjectName), ses.GetDatabaseName())
		convey.So(err, convey.ShouldBeNil)
		mrs := newMrsForStoredProcedure([][]interface{}{
			{"sql", "begin DECLARE v1 INT; SET v1 = 10; end", "[]", ""},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForGetSystemVariablesWithAccount(uint64(ses.GetTenantInfo().GetTenantID()))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql = getSqlForGetSystemVariableValueWithDatabase("procedure_test", "version_compatibility")
		mrs = newMrsForPasswordOfUser([][]interface{}{
			{"0.7"},
		})
		bh.sql2result[sql] = mrs

		var affectedRows int64
		_, err = doInterpretCall(ctx, ses, call, false, 7, &affectedRows, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(affectedRows, convey.ShouldEqual, int64(7))
	})
}

func TestProceduralOnlyStatementsPreserveAffectedRows(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
		proc:   testutil.NewProcess(t),
		ses:    ses,
	}
	stmt, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"begin declare x int default 1; set x = 2; end",
		1,
	)
	require.NoError(t, err)
	varScope := []map[string]interface{}{}
	back := &evalCondBackgroundExec{}
	interpreter := &Interpreter{
		ctx:                 context.Background(),
		ses:                 ses,
		bh:                  back,
		varScope:            &varScope,
		fmtctx:              tree.NewFmtCtx(dialect.MYSQL),
		argsMap:             map[string]tree.Expr{},
		argsAttr:            map[string]tree.InOutArgType{},
		outParamMap:         map[string]interface{}{},
		initialAffectedRows: 7,
	}

	require.NoError(t, interpreter.ExecuteSp(stmt, "db", false))
	require.Equal(t, int64(7), interpreter.lastAffectedRows)
}

func TestParseStoredProcedureBodyUsesCreationSQLMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()
	require.NoError(t, ses.SetSessionSysVar(context.Background(), "sql_mode", "PIPES_AS_CONCAT"))
	creationSQLMode := sessionSQLModeForParser(ses)
	require.NoError(t, ses.SetSessionSysVar(context.Background(), "sql_mode", ""))

	stmts, err := parseStoredProcedureBody(context.Background(), ses, "begin select 'a'||'b' as c; end", creationSQLMode)
	require.NoError(t, err)
	defer freeStatements(stmts)
	require.NotEmpty(t, stmts)

	compound, ok := stmts[0].(*tree.CompoundStmt)
	require.True(t, ok)
	var selectStmt *tree.Select
	for _, stmt := range compound.Stmts {
		if selectStmt, ok = stmt.(*tree.Select); ok {
			break
		}
	}
	require.NotNil(t, selectStmt)
	selectClause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok)
	fn, ok := selectClause.Exprs[0].Expr.(*tree.FuncExpr)
	require.True(t, ok)
	name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
	require.True(t, ok)
	require.Equal(t, "concat", name.ColName())
}

func TestInitProcedurePersistsCreationSQLMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh, reset := stubBackgroundExec()
	defer reset()

	cp := &tree.CreateProcedure{
		Name: tree.NewProcedureName("procedure_sql_mode", tree.ObjectNamePrefix{}),
		Lang: "sql",
		Body: "begin select 'a'||'b' as c; end",
	}
	ses := newSes(ctrl)
	ses.SetDatabaseName("test_procedure")
	require.NoError(t, ses.SetSessionSysVar(context.Background(), "sql_mode", "PIPES_AS_CONCAT"))

	bh.sql2result[getSqlForCheckProcedureExistence(string(cp.Name.Name.ObjectName), ses.GetDatabaseName())] =
		newMrsForPasswordOfUser([][]interface{}{})
	require.NoError(t, InitProcedure(ses.GetTxnHandler().GetConnCtx(), ses, ses.GetTenantInfo(), cp))

	var createSQL string
	for _, sql := range bh.executedSQLs {
		if strings.HasPrefix(sql, "insert into mo_catalog.mo_stored_procedure") {
			createSQL = sql
			break
		}
	}
	require.NotEmpty(t, createSQL)
	require.Contains(t, createSQL, "'PIPES_AS_CONCAT'")
}

func TestInitProcedurePersistsDeclaredArgumentType(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh, reset := stubBackgroundExec()
	defer reset()

	stmt, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"create procedure procedure_decimal(in amount decimal(10,2)) 'begin select amount; end'",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()
	cp, ok := stmt.(*tree.CreateProcedure)
	require.True(t, ok)

	ses := newSes(ctrl)
	ses.SetDatabaseName("test_procedure")
	bh.sql2result[getSqlForCheckProcedureExistence(string(cp.Name.Name.ObjectName), ses.GetDatabaseName())] =
		newMrsForPasswordOfUser([][]interface{}{})

	require.NoError(t, InitProcedure(ses.GetTxnHandler().GetConnCtx(), ses, ses.GetTenantInfo(), cp))

	var createSQL string
	for _, sql := range bh.executedSQLs {
		if strings.HasPrefix(sql, "insert into mo_catalog.mo_stored_procedure") {
			createSQL = sql
			break
		}
	}
	require.NotEmpty(t, createSQL)
	require.Contains(t, createSQL, `"ArgName":"amount"`)
	require.Contains(t, createSQL, `"FamilyString":"decimal"`)
	require.Contains(t, createSQL, `"DisplayWith":10`)
	require.Contains(t, createSQL, `"Scale":2`)
}

func Test_initProcedure(t *testing.T) {
	convey.Convey("init precedure fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()
		cp := &tree.CreateProcedure{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
			Args: nil,
			Body: "'begin DECLARE v1 INT; SET v1 = 5; IF v1 > 5 THEN select * from tbh1; ELSEIF v1 = 5 THEN select * from tbh2; ELSEIF v1 = 4 THEN select * from tbh2 limit 1; ELSE select * from tbh3; END IF; end'",
		}

		ses := newSes(ctrl)

		bh.mockTransaction()

		err := InitProcedure(ses.GetTxnHandler().GetConnCtx(), ses, ses.GetTenantInfo(), cp)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("init precedure succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()
		cp := &tree.CreateProcedure{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
			Args: nil,
			Body: "'begin DECLARE v1 INT; SET v1 = 5; IF v1 > 5 THEN select * from tbh1; ELSEIF v1 = 5 THEN select * from tbh2; ELSEIF v1 = 4 THEN select * from tbh2 limit 1; ELSE select * from tbh3; END IF; end'",
		}

		ses := newSes(ctrl)
		ses.SetDatabaseName("test_procedure")

		bh.mockTransaction()

		sql := getSqlForCheckProcedureExistence(string(cp.Name.Name.ObjectName), ses.GetDatabaseName())
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := InitProcedure(ses.GetTxnHandler().GetConnCtx(), ses, ses.GetTenantInfo(), cp)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestDoSwitchRoleSecondaryRoleAllInvalidatesRuleCache(t *testing.T) {
	convey.Convey("set secondary role all invalidates rule cache", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		ses := newSes(ctrl)
		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          "test_user",
			DefaultRole:   "role1",
			TenantID:      3001,
			UserID:        3,
			DefaultRoleID: 5,
		}
		ses.SetTenantInfo(tenant)
		ses.ruleCache = &roleRuleCache{first: map[string]string{"db1.t1": "select a from db1.t1"}}

		bh.mockTransaction()
		bh.sql2result[getSqlForAuthorizationUser(tenant)] = newMrsForRoleIdOfUserId([][]interface{}{{int64(tenant.UserID)}})

		err := doSwitchRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.SetRole{
			SecondaryRole:     true,
			SecondaryRoleType: tree.SecondaryRoleTypeAll,
		})
		convey.So(err, convey.ShouldBeNil)
		convey.So(tenant.GetUseSecondaryRole(), convey.ShouldBeTrue)
		convey.So(tenant.GetDefaultRoleID(), convey.ShouldEqual, uint32(5))
		convey.So(tenant.GetDefaultRole(), convey.ShouldEqual, "role1")

		ses.ruleCacheMu.RLock()
		cacheIsNil := ses.ruleCache == nil
		ses.ruleCacheMu.RUnlock()
		convey.So(cacheIsNil, convey.ShouldBeTrue)
	})

	convey.Convey("set secondary role all returns setup error", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		ses := newSes(ctrl)
		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          "test_user",
			DefaultRole:   "role1",
			TenantID:      3001,
			UserID:        3,
			DefaultRoleID: 5,
		}
		ses.SetTenantInfo(tenant)

		bh.mockTransaction()
		bh.sql2err[getSqlForAuthorizationUser(tenant)] = fmt.Errorf("identity read failed")

		err := doSwitchRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.SetRole{
			SecondaryRole:     true,
			SecondaryRoleType: tree.SecondaryRoleTypeAll,
		})
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(tenant.GetUseSecondaryRole(), convey.ShouldBeFalse)
	})
}

func TestDoSwitchRoleSecondaryRoleNoneInvalidatesRuleCache(t *testing.T) {
	convey.Convey("set secondary role none invalidates rule cache", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          "test_user",
			DefaultRole:   "role1",
			TenantID:      3001,
			UserID:        3,
			DefaultRoleID: 5,
		}
		tenant.SetUseSecondaryRole(true)
		ses.SetTenantInfo(tenant)
		bh := newBackgroundExecTest()
		bh.sql2result[getSqlForAuthorizationUser(tenant)] = newMrsForRoleIdOfUserId([][]interface{}{{int64(tenant.UserID)}})
		stub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer stub.Reset()
		ses.ruleCache = &roleRuleCache{first: map[string]string{"db1.t1": "select a from db1.t1"}}

		err := doSwitchRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.SetRole{
			SecondaryRole:     true,
			SecondaryRoleType: tree.SecondaryRoleTypeNone,
		})
		convey.So(err, convey.ShouldBeNil)
		convey.So(tenant.GetUseSecondaryRole(), convey.ShouldBeFalse)

		ses.ruleCacheMu.RLock()
		cacheIsNil := ses.ruleCache == nil
		ses.ruleCacheMu.RUnlock()
		convey.So(cacheIsNil, convey.ShouldBeTrue)
	})
}

func TestDoSwitchRolePrimaryRoleInvalidatesRuleCache(t *testing.T) {
	convey.Convey("set role switches current role and invalidates rule cache", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		ses := newSes(ctrl)
		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          "test_user",
			DefaultRole:   "role1",
			TenantID:      3001,
			UserID:        3,
			DefaultRoleID: 5,
		}
		tenant.SetUseSecondaryRole(true)
		ses.SetTenantInfo(tenant)
		ses.ruleCache = &roleRuleCache{first: map[string]string{"db1.t1": "select a from db1.t1"}}

		bh.sql2result[getSqlForAuthorizationUser(tenant)] = newMrsForRoleIdOfUserId([][]interface{}{{int64(tenant.UserID)}})
		bh.mockTransaction()

		roleSQL, err := getSqlForRoleIdOfRole(context.Background(), "role2")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(6)}})
		bh.sql2result[getSqlForCheckUserGrant(6, int64(tenant.UserID))] = newMrsForCheckUserGrant([][]interface{}{
			{int64(6), int64(tenant.UserID), false},
		})

		err = doSwitchRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.SetRole{
			Role: &tree.Role{UserName: "role2"},
		})
		convey.So(err, convey.ShouldBeNil)
		convey.So(tenant.GetDefaultRoleID(), convey.ShouldEqual, uint32(6))
		convey.So(tenant.GetDefaultRole(), convey.ShouldEqual, "role2")
		convey.So(tenant.GetUseSecondaryRole(), convey.ShouldBeFalse)

		ses.ruleCacheMu.RLock()
		cacheIsNil := ses.ruleCache == nil
		ses.ruleCacheMu.RUnlock()
		convey.So(cacheIsNil, convey.ShouldBeTrue)
	})
}

func TestGetSessionSysVar(t *testing.T) {
	convey.Convey("get session system variable succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		bh.mockTransaction()

		ses := newSes(ctrl)

		value, err := ses.GetSessionSysVar("port")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 6001)
		value, err = ses.GetSessionSysVar("host")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, "0.0.0.0")
		_, err = ses.GetSessionSysVar("not exists sys var")
		convey.So(err, convey.ShouldNotBeNil)
	})
}

// TestGetSessionSysVar_MapMissFallsBackToDefault: a sysvar that's
// registered in gSysVarsDefs but absent from ses.sesSysVars (the
// per-account snapshot doesn't contain it — typical of sysvars added
// to gSysVarsDefs without a backing mo_mysql_compatibility_mode row,
// or in a brand-new account whose snapshot pre-dates the sysvar
// registration) must resolve to the registered Default rather than
// surfacing interface{}(nil). Reproduces the CREATE TABLE CLONE
// regression that ate "ivf_threads_build" as nil.
func TestGetSessionSysVar_MapMissFallsBackToDefault(t *testing.T) {
	convey.Convey("session sysvar map miss falls back to gSysVarsDefs default", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()
		bh.mockTransaction()

		ses := newSes(ctrl)

		// Force the map-miss scenario: empty per-session map. The
		// var IS registered in gSysVarsDefs (default int64(0)) but
		// absent from this empty map.
		ses.sesSysVars = &SystemVariables{mp: make(map[string]interface{})}

		v, err := ses.GetSessionSysVar("ivf_threads_build")
		convey.So(err, convey.ShouldBeNil)
		convey.So(v, convey.ShouldEqual, int64(0))

		v, err = ses.GetSessionSysVar("kmeans_train_percent")
		convey.So(err, convey.ShouldBeNil)
		convey.So(v, convey.ShouldEqual, float64(10))
	})
}

func TestSetSessionSysVar(t *testing.T) {
	convey.Convey("set session system variable succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		bh.mockTransaction()

		ses0 := newSes(ctrl)
		ses1 := newSes(ctrl)

		// set ScopeGlobal var, err
		err := ses0.SetSessionSysVar(context.TODO(), "port", 6002)
		convey.So(err, convey.ShouldNotBeNil)

		// before set
		value, err := ses0.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		value, err = ses1.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		// set
		err = ses0.SetSessionSysVar(context.TODO(), "autocommit", "off")
		convey.So(err, convey.ShouldBeNil)
		// after set
		value, err = ses0.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)
		// do not affect other existing session
		value, err = ses1.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		// do not affect new session
		ses2 := newSes(ctrl)
		value, err = ses2.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)

		err = ses0.SetSessionSysVar(context.TODO(), "not exists sys var", "xxxx")
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestGetGlobalSysVar(t *testing.T) {
	convey.Convey("get global system variable succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		bh.mockTransaction()

		ses := newSes(ctrl)

		value, err := ses.GetGlobalSysVar("port")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 6001)
		// err when get from a ScopeSession var
		_, err = ses.GetGlobalSysVar("debug_sync")
		convey.So(err, convey.ShouldNotBeNil)
		_, err = ses.GetGlobalSysVar("not exists sys var")
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestSetGlobalSysVar(t *testing.T) {
	convey.Convey("set global system variable succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		bh.mockTransaction()
		sql := getSqlForGetSysVarWithAccount(sysAccountID, "autocommit")
		mrs := newMrsForSystemVariableNameOfAccount([][]interface{}{})
		bh.sql2result[sql] = mrs
		sql = getSqlForInsertSysVarWithAccount(sysAccountID, "sys", "autocommit", "0")
		bh.sql2result[sql] = nil

		ses0 := newSes(ctrl)
		ses1 := newSes(ctrl)

		// set ScopeSession var, err
		err := ses0.SetGlobalSysVar(context.TODO(), "rand_seed1", 1)
		convey.So(err, convey.ShouldNotBeNil)

		// before set
		value, err := ses0.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		value, err = ses0.GetGlobalSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		value, err = ses1.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		value, err = ses1.GetGlobalSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)

		// set
		err = ses0.SetGlobalSysVar(context.TODO(), "autocommit", 0)
		convey.So(err, convey.ShouldBeNil)

		// after set, only affect global level var
		value, err = ses0.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		value, err = ses0.GetGlobalSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)

		// affect other existing session's global level var
		value, err = ses1.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 1)
		value, err = ses1.GetGlobalSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)

		// new session, both GetSession/GlobalSysVar equal 0
		ses2 := newSes(ctrl)
		ses2.sesSysVars.mp["autocommit"] = 0
		ses2.gSysVars.mp["autocommit"] = 0
		value, err = ses2.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)
		value, err = ses2.GetGlobalSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)

		err = ses0.SetGlobalSysVar(context.TODO(), "not exists sys var", "xxxx")
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func boxExprStr(s string) tree.Expr {
	return tree.NewNumVal(s, s, false, tree.P_char)
}

func mustUnboxExprStr(e tree.Expr) string {
	if e == nil {
		return ""
	}
	return e.(*tree.NumVal).String()
}

func Test_doAlterUser(t *testing.T) {

	alterUserFrom := func(stmt *tree.AlterUser) *alterUser {
		au := &alterUser{}
		for _, su := range stmt.Users {
			u := &user{
				Username: su.Username,
				Hostname: su.Hostname,
			}
			if su.AuthOption != nil {
				u.AuthExist = true
				u.IdentTyp = su.AuthOption.Typ
				u.IdentStr = mustUnboxExprStr(su.AuthOption.Str)
			}
			au.Users = append(au.Users, u)
		}
		au.MiscOpt = stmt.MiscOpt
		return au
	}
	convey.Convey("alter user lock success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: nil},
			},
			MiscOpt: tree.NewUserMiscOptionAccountLock(),
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i, "111", 0},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), "root", moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{
				{0, 0},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), "u1", moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{
				{0, 0},
			})
			bh.sql2result[sql] = mrs

			sql = getSqlForUpdateStatusLockOfUserForever(userStatusLockForever, user.Username)
			bh.sql2result[sql] = &MysqlResultSet{}
		}

		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter user success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i, "111", 0},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), "root", moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{
				{0, 0},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), "u1", moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{
				{0, 0},
			})
			bh.sql2result[sql] = mrs
		}

		for _, user := range stmt.Users {
			sql, _ := getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(user.AuthOption.Str), user.Username)
			bh.sql2result[sql] = nil
		}

		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter user fail for alter multi user", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
				{Username: "u2", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
				{Username: "u3", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i, "111", "public"},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), user.Username, moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		for _, user := range stmt.Users {
			sql, _ := getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(user.AuthOption.Str), user.Username)
			bh.sql2result[sql] = nil
		}

		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("alter user fail for privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		bh.mockTransaction()

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i, "111", "public"},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForCheckUserHasRole(context.TODO(), user.Username, moAdminRoleID)
			mrs = newMrsForSqlForCheckUserHasRole([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		for _, user := range stmt.Users {
			sql, _ := getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(user.AuthOption.Str), user.Username)
			bh.sql2result[sql] = nil
		}

		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_doAlterAccount(t *testing.T) {
	alterAcountFromStmt := func(stmt *tree.AlterAccount) *alterAccount {
		aa := &alterAccount{
			IfExists:     stmt.IfExists,
			AuthExist:    stmt.AuthOption.Exist,
			StatusOption: stmt.StatusOption,
			Comment:      stmt.Comment,
		}
		aa.Name = mustUnboxExprStr(stmt.Name)
		if stmt.AuthOption.Exist {
			aa.AdminName = mustUnboxExprStr(stmt.AuthOption.AdminName)
			aa.IdentTyp = stmt.AuthOption.IdentifiedType.Typ
			aa.IdentStr = mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str)
		}
		return aa
	}

	convey.Convey("alter account (auth_option) succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			AuthOption: tree.AlterAccountAuthOption{
				Exist:     true,
				AdminName: boxExprStr("rootx"),
				IdentifiedType: tree.AccountIdentified{
					Typ: tree.AccountIdentifiedByPassword,
					Str: boxExprStr("111"),
				},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		mrs := newMrsForCheckTenant([][]interface{}{
			{0, 0, 0, 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{
			{10, "111", 0},
		})

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter account (auth_option) failed (wrong identifiedBy)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			AuthOption: tree.AlterAccountAuthOption{
				Exist:     true,
				AdminName: boxExprStr("rootx"),
				IdentifiedType: tree.AccountIdentified{
					Typ: tree.AccountIdentifiedByRandomPassword,
					Str: boxExprStr("111"),
				},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		mrs := newMrsForCheckTenant([][]interface{}{
			{0, 0, 0, 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{
			{10, "111", 0},
		})

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("alter account (auth_option) failed (no account)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			AuthOption: tree.AlterAccountAuthOption{
				Exist:     true,
				AdminName: boxExprStr("rootx"),
				IdentifiedType: tree.AccountIdentified{
					Typ: tree.AccountIdentifiedByRandomPassword,
					Str: boxExprStr("111"),
				},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("alter account (auth_option) succ (no account, if exists)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
			AuthOption: tree.AlterAccountAuthOption{
				Exist:     true,
				AdminName: boxExprStr("rootx"),
				IdentifiedType: tree.AccountIdentified{
					Typ: tree.AccountIdentifiedByPassword,
					Str: boxExprStr("111"),
				},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		mrs := newMrsForCheckTenant([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter account (auth_option) failed (has account,if exists, no user)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
			AuthOption: tree.AlterAccountAuthOption{
				Exist:     true,
				AdminName: boxExprStr("rootx"),
				IdentifiedType: tree.AccountIdentified{
					Typ: tree.AccountIdentifiedByPassword,
					Str: boxExprStr("111"),
				},
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		mrs := newMrsForCheckTenant([][]interface{}{
			{0, "0", "open", 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{})

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = newMrsForCheckTenant([][]interface{}{
			{0, 0, 0, 0},
		})

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("alter account (auth_option) failed (no option)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("alter account (auth_option) failed (two options)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
			AuthOption: tree.AlterAccountAuthOption{
				Exist:     true,
				AdminName: boxExprStr("rootx"),
				IdentifiedType: tree.AccountIdentified{
					Typ: tree.AccountIdentifiedByPassword,
					Str: boxExprStr("111"),
				},
			},
			StatusOption: tree.AccountStatus{
				Exist:  true,
				Option: tree.AccountStatusOpen,
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil
		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdatePasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.IdentifiedType.Str), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("alter account (auth_option) succ Comments", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			Comment: tree.AccountComment{
				Exist:   true,
				Comment: "new account",
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		mrs := newMrsForCheckTenant([][]interface{}{
			{0, 0, 0, 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdateCommentsOfAccount(context.TODO(), stmt.Comment.Comment, mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter account (auth_option) succ Status", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			StatusOption: tree.AccountStatus{
				Exist:  true,
				Option: tree.AccountStatusSuspend,
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		mrs := newMrsForCheckTenant([][]interface{}{
			{0, 0, 0, 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdateStatusOfAccount(context.TODO(), stmt.StatusOption.Option.String(), types.CurrentTimestamp().String2(time.UTC, 0), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter account (status_option) fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("sys"),
			StatusOption: tree.AccountStatus{
				Exist:  true,
				Option: tree.AccountStatusSuspend,
			},
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForPasswordOfUser(context.TODO(), mustUnboxExprStr(stmt.AuthOption.AdminName))
		bh.sql2result[sql] = nil

		sql, _ = getSqlForUpdateStatusOfAccount(context.TODO(), stmt.StatusOption.Option.String(), types.CurrentTimestamp().String2(time.UTC, 0), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		err := doAlterAccount(ses.GetTxnHandler().GetTxnCtx(), ses, alterAcountFromStmt(stmt))
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func newMrsForShowTables(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("table", defines.MYSQL_TYPE_VARCHAR))
}

func newMrsForShowDatabases(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("Database", defines.MYSQL_TYPE_VARCHAR))
}

func Test_doDropAccount(t *testing.T) {
	convey.Convey("drop account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropAccount{
			Name: boxExprStr("acc"),
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccountId(ctx, 0)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(ctx, "acc")
		mrs := newMrsForGetAllAccounts([][]interface{}{
			{uint64(1), "acc", "open", uint64(1), nil},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		for _, sql = range getSqlForDropAccount() {
			bh.sql2result[sql] = nil
		}

		sql = fmt.Sprintf(getPubInfoSql, 1) + " order by update_time desc, created_time desc"
		bh.sql2result[sql] = newMrsForSqlForGetPubs([][]interface{}{})

		sql = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
		bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{{1}})

		sql = getSubsSql + " and sub_account_id = 1"
		bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

		sql = "show databases;"
		bh.sql2result[sql] = newMrsForSqlForShowDatabases([][]interface{}{{"db1"}})
		bh.sql2result["drop database if exists `db1`;"] = nil

		bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})

		err := doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
			IfExists: stmt.IfExists,
			Name:     mustUnboxExprStr(stmt.Name),
		})
		convey.So(err, convey.ShouldBeNil)
		convey.So(bh.dropDatabaseIgnoresForeignKeys, convey.ShouldBeTrue)
	})
	convey.Convey("drop account (if exists)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(ctx, "acc")
		bh.sql2result[sql] = newMrsForGetAllAccounts([][]interface{}{})

		sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		for _, sql = range getSqlForDropAccount() {
			bh.sql2result[sql] = nil
		}

		bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})

		err := doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
			IfExists: stmt.IfExists,
			Name:     mustUnboxExprStr(stmt.Name),
		})
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("drop account fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh, reset := stubBackgroundExec()
		defer reset()

		stmt := &tree.DropAccount{
			Name: boxExprStr("acc"),
		}

		ses := newSes(ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		bh.mockTransaction()

		sql := getAccountIdNamesSql + " for update"
		bh.sql2result[sql] = newMrsForGetAllAccounts([][]interface{}{})

		sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		for _, sql = range getSqlForDropAccount() {
			bh.sql2result[sql] = nil
		}

		err := doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
			IfExists: stmt.IfExists,
			Name:     mustUnboxExprStr(stmt.Name),
		})
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_doDropAccount_InTransaction(t *testing.T) {
	convey.Convey("doDropAccount with inTransaction parameter", t, func() {
		// Test case 1: inTransaction=false (default behavior - creates new transaction)
		convey.Convey("inTransaction=false should create new transaction", func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			bh := &backgroundExecTestWithHistory{}
			bh.init()

			stmt := &tree.DropAccount{
				Name: boxExprStr("test_acc"),
			}
			ses := newSes(ctrl)

			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			pu.SV.KillRountinesInterval = 0
			ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
			ctx = defines.AttachAccountId(ctx, 0)

			rm := newTestRoutineManager(t, ctx)
			ses.rm = rm

			// Setup SQL results
			bh.mockTransaction()

			sql, _ := getSqlForLockMoAccountNameFormat(ctx, "test_acc")
			bh.sql2result[sql] = nil

			sql, _ = getSqlForCheckTenant(ctx, "test_acc")
			mrs := newMrsForGetAllAccounts([][]interface{}{
				{uint64(1), "test_acc", "open", uint64(1), nil},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), "test_acc")
			bh.sql2result[sql] = nil

			for _, sql = range getSqlForDropAccount() {
				bh.sql2result[sql] = nil
			}

			bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})

			sql = fmt.Sprintf(getPubInfoSql, 1) + " order by update_time desc, created_time desc"
			bh.sql2result[sql] = newMrsForSqlForGetPubs([][]interface{}{})

			sql = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
			bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{{1}})

			sql = getSubsSql
			bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

			sql = getSubsSql + " and sub_account_id = 1"
			bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

			bh.sql2result["show databases;"] = newMrsForShowDatabases([][]interface{}{})

			err := doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
				IfExists: stmt.IfExists,
				Name:     mustUnboxExprStr(stmt.Name),
			}, false) // inTransaction=false

			convey.So(err, convey.ShouldBeNil)
			// Verify that "begin;" was executed
			convey.So(bh.hasExecuted("begin;"), convey.ShouldBeTrue)
		})

		// Test case 2: inTransaction=true (restore scenario - uses existing transaction)
		convey.Convey("inTransaction=true should not create new transaction", func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			bh := &backgroundExecTestWithHistory{}
			bh.init()

			stmt := &tree.DropAccount{
				Name: boxExprStr("test_acc"),
			}
			ses := newSes(ctrl)

			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			pu.SV.KillRountinesInterval = 0
			ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
			ctx = defines.AttachAccountId(ctx, 0)

			rm := newTestRoutineManager(t, ctx)
			ses.rm = rm

			// Setup SQL results (no begin; needed)
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			sql, _ := getSqlForLockMoAccountNameFormat(ctx, "test_acc")
			bh.sql2result[sql] = nil

			sql, _ = getSqlForCheckTenant(ctx, "test_acc")
			mrs := newMrsForGetAllAccounts([][]interface{}{
				{uint64(1), "test_acc", "open", uint64(1), nil},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), "test_acc")
			bh.sql2result[sql] = nil

			for _, sql = range getSqlForDropAccount() {
				bh.sql2result[sql] = nil
			}

			bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})

			sql = fmt.Sprintf(getPubInfoSql, 1) + " order by update_time desc, created_time desc"
			bh.sql2result[sql] = newMrsForSqlForGetPubs([][]interface{}{})

			sql = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
			bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{{1}})

			sql = getSubsSql
			bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

			sql = getSubsSql + " and sub_account_id = 1"
			bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

			bh.sql2result["show databases;"] = newMrsForShowDatabases([][]interface{}{})

			err := doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
				IfExists: stmt.IfExists,
				Name:     mustUnboxExprStr(stmt.Name),
			}, true) // inTransaction=true

			convey.So(err, convey.ShouldBeNil)
			// Verify that "begin;" was NOT executed
			convey.So(bh.hasExecuted("begin;"), convey.ShouldBeFalse)
		})
	})
}

// backgroundExecTestWithHistory extends backgroundExecTest to track SQL execution history
type backgroundExecTestWithHistory struct {
	backgroundExecTest
	executedSqls []string
}

func (bt *backgroundExecTestWithHistory) init() {
	bt.backgroundExecTest.init()
	bt.executedSqls = make([]string, 0)
}

func (bt *backgroundExecTestWithHistory) Exec(ctx context.Context, s string) error {
	bt.executedSqls = append(bt.executedSqls, s)
	return bt.backgroundExecTest.Exec(ctx, s)
}

func (bt *backgroundExecTestWithHistory) hasExecuted(sql string) bool {
	for _, executed := range bt.executedSqls {
		if executed == sql {
			return true
		}
	}
	return false
}

func generateGrantPrivilege(grant, to string, exists bool, roleNames []string, withGrantOption bool) {
	names := ""
	for i, name := range roleNames {
		if i > 0 {
			names += ","
		}
		names += name
	}
	levels := make(map[objectType][]privilegeLevelType)
	levels[objectTypeTable] = []privilegeLevelType{
		privilegeLevelStar,
		privilegeLevelStarStar,
		privilegeLevelDatabaseStar,
		privilegeLevelDatabaseTable,
		privilegeLevelTable,
	}
	levels[objectTypeDatabase] = []privilegeLevelType{
		privilegeLevelStar,
		privilegeLevelStarStar,
		privilegeLevelDatabase,
	}
	levels[objectTypeAccount] = []privilegeLevelType{
		privilegeLevelStar,
	}
	for i := PrivilegeTypeCreateAccount; i <= PrivilegeTypeExecute; i++ {
		switch i {
		case PrivilegeTypeCreateObject, PrivilegeTypeDropObject, PrivilegeTypeAlterObject:
			continue
		}
		for j := objectTypeDatabase; j <= objectTypeAccount; j++ {
			switch i.Scope() {
			case PrivilegeScopeSys, PrivilegeScopeAccount, PrivilegeScopeUser, PrivilegeScopeRole:
				if j != objectTypeAccount {
					continue
				}
			case PrivilegeScopeDatabase:
				if j != objectTypeDatabase {
					continue
				}
			case PrivilegeScopeTable:
				if j != objectTypeTable {
					continue
				}
			case PrivilegeScopeRoutine:
				if j != objectTypeFunction {
					continue
				}
			}
			if j == objectTypeFunction {
				continue
			}

			for _, k := range levels[j] {
				bb := bytes.Buffer{}
				bb.WriteString(grant)
				if exists {
					bb.WriteString(" ")
					bb.WriteString("if exists")
				}

				bb.WriteString(" ")
				s := fmt.Sprintf("%v on %v %v", i, j, k)
				bb.WriteString(s)
				bb.WriteString(" ")
				bb.WriteString(to)
				bb.WriteString(" ")
				bb.WriteString(names)
				if withGrantOption {
					bb.WriteString(" with grant option")
				}
				bb.WriteString(";")
				convey.So(len(s) != 0, convey.ShouldBeTrue)
				//fmt.Println(bb.String())
			}
		}
	}
}

func Test_generateGrantPrivilege(t *testing.T) {
	convey.Convey("grant privilege combination", t, func() {
		generateGrantPrivilege("grant", "to", false, []string{"role_r1"}, false)
	})
}

func Test_generateRevokePrivilege(t *testing.T) {
	convey.Convey("grant privilege combination", t, func() {
		generateGrantPrivilege("revoke", "from", true, []string{"role_r1", "rx"}, false)
		generateGrantPrivilege("revoke", "from", false, []string{"role_r1", "rx"}, false)
	})
}

func Test_Name(t *testing.T) {
	convey.Convey("test", t, func() {
		type arg struct {
			input string
			want  string
		}

		args := []arg{
			{" abc ", "abc"},
		}

		for _, a := range args {
			ret, _ := normalizeName(context.TODO(), a.input)
			convey.So(ret == a.want, convey.ShouldBeTrue)
		}
	})

	convey.Convey("test2", t, func() {
		type arg struct {
			input string
			want  bool
		}

		args := []arg{
			{"abc", false},
			{"a:bc", true},
			{"  a:bc  ", true},
		}

		for _, a := range args {
			ret := nameIsInvalid(a.input)
			convey.So(ret == a.want, convey.ShouldBeTrue)
		}
	})
}

func genRevokeCases1(A [][]string, path []string, cur int, exists bool, out *[]string) {
	if cur == len(A) {
		bb := bytes.Buffer{}
		bb.WriteString("revoke ")
		if exists {
			bb.WriteString("if exists ")
		}
		bb.WriteString(path[0])
		bb.WriteString(",")
		bb.WriteString(path[1])
		bb.WriteString(" ")
		bb.WriteString("from ")
		bb.WriteString(path[2])
		bb.WriteString(",")
		bb.WriteString(path[3])
		bb.WriteString(";")
		*out = append(*out, bb.String())
	} else {
		for i := 0; i < len(A[cur]); i++ {
			path[cur] = A[cur][i]
			genRevokeCases1(A, path, cur+1, exists, out)
		}
	}
}

func Test_genRevokeCases(t *testing.T) {
	A := [][]string{
		{"r1", "role_r1"},
		{"r2", "role_r2"},
		{"u1", "role_u1"},
		{"u2", "role_u2"},
	}
	Path := []string{"", "", "", ""}
	Out := []string{}
	genRevokeCases1(A, Path, 0, true, &Out)
	genRevokeCases1(A, Path, 0, false, &Out)
	for _, s := range Out {
		fmt.Println(s)
	}
}

func Test_shouldSkipImplicitOwnershipRevoke(t *testing.T) {
	convey.Convey("skip implicit ownership revoke for admin owner roles", t, func() {
		sysSes := &Session{}
		sysSes.SetTenantInfo(&TenantInfo{
			Tenant:      sysAccountName,
			DefaultRole: "r1",
			TenantID:    sysAccountID,
		})
		convey.So(shouldSkipImplicitOwnershipRevoke(sysSes, moAdminRoleName), convey.ShouldBeTrue)
		convey.So(shouldSkipImplicitOwnershipRevoke(sysSes, "r1"), convey.ShouldBeFalse)

		accountSes := &Session{}
		accountSes.SetTenantInfo(&TenantInfo{
			Tenant:      "acc1",
			DefaultRole: "r1",
			TenantID:    1,
		})
		convey.So(shouldSkipImplicitOwnershipRevoke(accountSes, accountAdminRoleName), convey.ShouldBeTrue)
		convey.So(shouldSkipImplicitOwnershipRevoke(accountSes, "r1"), convey.ShouldBeFalse)

		convey.So(shouldSkipImplicitOwnershipRevoke(nil, "r1"), convey.ShouldBeTrue)
		convey.So(shouldSkipImplicitOwnershipRevoke(sysSes, ""), convey.ShouldBeTrue)
	})
}

func TestGetObjectOwnerRoleNameSkipsDeletedOwnerRole(t *testing.T) {
	ctx := context.TODO()

	for _, tc := range []struct {
		name     string
		ownerSQL string
	}{
		{
			name:     "database",
			ownerSQL: getSqlForGetOwnerOfDatabase("db1"),
		},
		{
			name:     "table",
			ownerSQL: getSqlForGetOwnerOfTable("db1", "t1"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := newBackgroundExecTest()

			bh.sql2result[tc.ownerSQL] = newMrsForOwner([][]interface{}{{int64(100)}})
			bh.sql2result[getSqlForRoleNameOfRoleId(100)] = newMrsForRoleName([][]interface{}{})

			roleName, err := getObjectOwnerRoleName(ctx, bh, tc.ownerSQL)
			require.NoError(t, err)
			require.Empty(t, roleName)
		})
	}
}

func TestGetObjectOwnerRoleNameReturnsExistingOwnerRole(t *testing.T) {
	ctx := context.TODO()
	bh := newBackgroundExecTest()

	ownerSQL := getSqlForGetOwnerOfTable("db1", "t1")
	bh.sql2result[ownerSQL] = newMrsForOwner([][]interface{}{{int64(100)}})
	bh.sql2result[getSqlForRoleNameOfRoleId(100)] = newMrsForRoleName([][]interface{}{{"r1"}})

	roleName, err := getObjectOwnerRoleName(ctx, bh, ownerSQL)
	require.NoError(t, err)
	require.Equal(t, "r1", roleName)
}

func newSes(ctrl *gomock.Controller) *Session {
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	ctx = defines.AttachAccountId(ctx, 0)

	ioses, err := NewIOSession(&testConn{}, pu, "")
	if err != nil {
		panic(err)
	}
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

	ses := NewSession(ctx, "", proto, nil)
	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}
	ses.SetTenantInfo(tenant)

	stubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
	defer stubs.Reset()

	_ = ses.InitSystemVariables(ctx, nil)

	rm, _ := NewRoutineManager(ctx, "")
	rm.baseService = new(MockBaseService)
	ses.rm = rm

	return ses
}

var _ BaseService = &MockBaseService{}

type MockBaseService struct {
}

func (m *MockBaseService) ID() string {
	return "mock base service"
}

func (m *MockBaseService) SQLAddress() string {
	//TODO implement me
	panic("implement me")
}

func (m *MockBaseService) SessionMgr() *queryservice.SessionManager {
	//TODO implement me
	panic("implement me")
}

func (m *MockBaseService) CheckTenantUpgrade(ctx context.Context, tenantID int64) error {
	//TODO implement me
	panic("implement me")
}

func (m *MockBaseService) GetFinalVersion() string {
	return "1.2.0"
}

func (s *MockBaseService) UpgradeTenant(ctx context.Context, tenantName string, retryCount uint32, isALLAccount bool) error {
	//TODO implement me
	panic("implement me")
}

func newBh(ctrl *gomock.Controller, sql2result map[string]ExecResult) BackgroundExec {
	var currentSql string
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().ClearExecResultSet().AnyTimes()
	bh.EXPECT().Close().Return().AnyTimes()
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
		currentSql = sql
		return nil
	}).AnyTimes()
	bh.EXPECT().GetExecResultSet().DoAndReturn(func() []interface{} {
		return []interface{}{sql2result[currentSql]}
	}).AnyTimes()
	bh.EXPECT().GetExecStatsArray().DoAndReturn(func() statistic.StatsArray {
		var stats statistic.StatsArray
		stats.Reset()
		return stats
	}).AnyTimes()
	return bh
}

type backgroundExecTest struct {
	currentSql                     string
	parserSQLMode                  string
	sql2result                     map[string]ExecResult
	sql2err                        map[string]error
	executedSQLs                   []string
	dropDatabaseIgnoresForeignKeys bool
	executionAccountIDs            []uint32
	executionDatabaseTypes         []string
}

func newBackgroundExecTest() *backgroundExecTest {
	bh := &backgroundExecTest{}
	bh.init()
	return bh
}

func stubBackgroundExec() (*backgroundExecTest, func()) {
	bh := newBackgroundExecTest()
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	return bh, stub.Reset
}

func (bt *backgroundExecTest) mockTransaction() {
	bt.sql2result["begin;"] = nil
	bt.sql2result["commit;"] = nil
	bt.sql2result["rollback;"] = nil
}

// The background executor stub is global. Restore it when the current
// Convey block exits, before another block in the same test runs.
type catalogTest struct {
	ctx   context.Context
	ses   *Session
	bh    *backgroundExecTest
	ctrl  *gomock.Controller
	reset func()
}

func newCatalogTest(t *testing.T) *catalogTest {
	t.Helper()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	rm, err := NewRoutineManager(ctx, "")
	require.NoError(t, err)
	ses.rm = rm
	bh, reset := stubBackgroundExec()
	return &catalogTest{ctx: ctx, ses: ses, bh: bh, ctrl: ctrl, reset: reset}
}

func (env *catalogTest) close() {
	defer env.ctrl.Finish()
	defer env.ses.Close()
	defer env.ses.rm.cancelCtx()
	env.reset()
}

func (bt *backgroundExecTest) ExecStmt(ctx context.Context, statement tree.Statement) error {
	//TODO implement me
	panic("implement me")
}

func (bt *backgroundExecTest) GetExecResultBatches() []*batch.Batch {
	//TODO implement me
	panic("implement me")
}

func (bt *backgroundExecTest) ClearExecResultBatches() {
	//TODO implement me
	panic("implement me")
}

func (bt *backgroundExecTest) init() {
	bt.sql2result = make(map[string]ExecResult)
	bt.sql2err = make(map[string]error)
}

func (bt *backgroundExecTest) Close() {
}

func (bt *backgroundExecTest) Clear() {}

func (bt *backgroundExecTest) GetExecStatsArray() statistic.StatsArray {
	var stats statistic.StatsArray
	stats.Reset()
	return stats
}

func (bt *backgroundExecTest) Exec(ctx context.Context, s string) error {
	bt.currentSql = s
	bt.executedSQLs = append(bt.executedSQLs, s)
	accountID, _ := defines.GetAccountId(ctx)
	bt.executionAccountIDs = append(bt.executionAccountIDs, accountID)
	databaseType, _ := ctx.Value(defines.DatTypKey{}).(string)
	bt.executionDatabaseTypes = append(bt.executionDatabaseTypes, databaseType)
	if strings.HasPrefix(s, "drop database if exists ") {
		bt.dropDatabaseIgnoresForeignKeys, _ = ctx.Value(defines.IgnoreForeignKey{}).(bool)
	}
	return bt.sql2err[s]
}

func (bt *backgroundExecTest) ExecWithSQLMode(ctx context.Context, s string, sqlMode string) error {
	bt.parserSQLMode = sqlMode
	return bt.Exec(ctx, s)
}

func (bt *backgroundExecTest) ExecRestore(ctx context.Context, s string, from uint32, to uint32) error {
	bt.currentSql = s
	bt.executedSQLs = append(bt.executedSQLs, s)
	databaseType, _ := ctx.Value(defines.DatTypKey{}).(string)
	bt.executionDatabaseTypes = append(bt.executionDatabaseTypes, databaseType)
	return bt.sql2err[s]
}

func (bt *backgroundExecTest) GetLastAffectedRows() int64 {
	if strings.HasPrefix(bt.currentSql, "update mo_catalog.mo_account set comments=comments where account_id=") {
		return 1
	}
	return 0
}

func (bt *backgroundExecTest) GetExecResultSet() []interface{} {
	if _, ok := bt.sql2result[bt.currentSql]; !ok &&
		strings.HasPrefix(bt.currentSql, "select granted_id,with_grant_option from mo_catalog.mo_role_grant where grantee_id = ") {
		return []interface{}{newMrsForInheritedRoleIdOfRoleId([][]interface{}{})}
	}
	return []interface{}{bt.sql2result[bt.currentSql]}
}

func (bt *backgroundExecTest) ClearExecResultSet() {
	//bt.init()
}

func (bt *backgroundExecTest) Service() string {
	return ""
}

func (bt *backgroundExecTest) SetRestore(b bool) {
}

var _ BackgroundExec = &backgroundExecTest{}

func testColumn(name string, typ defines.MysqlType) *MysqlColumn {
	col := &MysqlColumn{}
	col.SetName(name)
	col.SetColumnType(typ)
	return col
}

func testResultSet(rows [][]interface{}, columns ...Column) *MysqlResultSet {
	mrs := &MysqlResultSet{Columns: columns}
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func newMrsForSqlForShowDatabases(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("Database", defines.MYSQL_TYPE_VARCHAR))
}

func newMrsForSqlForCheckUserHasRole(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("user_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("role_id", defines.MYSQL_TYPE_LONGLONG),
	)
}

func newMrsForRoleIdOfRole(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("role_id", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForRoleName(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("role_name", defines.MYSQL_TYPE_VARCHAR))
}

func newMrsForOwner(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("owner", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForRoleIdOfUserId(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("role_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForCheckRoleHasPrivilege(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("role_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForInheritedRoleIdOfRoleId(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("granted_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForGetAllStuffRoleGrant(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("granted_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("grantee_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForCheckRoleGrant(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("granted_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("grantee_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForPasswordOfUser(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("user_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("authentication_string", defines.MYSQL_TYPE_LONGLONG),
		testColumn("default_role", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForStoredProcedure(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"language", "body", "args", "sql_mode"} {
		col := &MysqlColumn{}
		col.SetName(name)
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		mrs.AddColumn(col)
	}
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func newMrsForFeatureRegistry(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("enabled", defines.MYSQL_TYPE_TINY),
		testColumn("scope_spec", defines.MYSQL_TYPE_TEXT),
	)
}

func newMrsForFeatureLimit(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("quota", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForSnapshotCount(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("count", defines.MYSQL_TYPE_LONGLONG))
}

func mockSnapshotQuotaResult(
	bh *backgroundExecTest,
	accountName string,
	accountId uint32,
	scope string,
) error {
	scopeSpec, err := bytejson.ParseJsonByteFromString(fmt.Sprintf(`{"allowed_scope":["%s"]}`, scope))
	if err != nil {
		return err
	}

	registrySQL := fmt.Sprintf(
		"select enabled, scope_spec from %s.%s where feature_code = '%s'",
		catalog.MO_CATALOG, catalog.MO_FEATURE_REGISTRY, featureCodeSnapshot,
	)
	bh.sql2result[registrySQL] = newMrsForFeatureRegistry([][]interface{}{
		{int8(1), string(scopeSpec)},
	})

	quota := int64(defaultSnapshotLimit)
	if accountId == sysAccountID {
		quota = defaultFeatureLimitForSys
	}
	limitSQL := fmt.Sprintf(
		"select quota from %s.%s where account_id = %d and feature_code = '%s' and scope = '%s'",
		catalog.MO_CATALOG, catalog.MO_FEATURE_LIMIT, accountId, featureCodeSnapshot, scope,
	)
	bh.sql2result[limitSQL] = newMrsForFeatureLimit([][]interface{}{
		{quota},
	})

	countSQL := fmt.Sprintf(
		"select count(*) from %s.%s where account_name = '%s' and level = '%s'",
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS, accountName, scope,
	)
	bh.sql2result[countSQL] = newMrsForSnapshotCount([][]interface{}{
		{int64(0)},
	})

	return nil
}

func newMrsForPitrRecord(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("pitr_id", defines.MYSQL_TYPE_UUID),
		testColumn("pitr_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("create_account", defines.MYSQL_TYPE_LONGLONG),
		testColumn("create_time", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("modified_time", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("level", defines.MYSQL_TYPE_VARCHAR),
		testColumn("account_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("account_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("db_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("table_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("object_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("pitr_length", defines.MYSQL_TYPE_TINY),
		testColumn("pitr_uint", defines.MYSQL_TYPE_VARCHAR),
	)
}

func newMrsForCheckUserGrant(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("role_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("user_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForRoleOfUser(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("role_id", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForCheckDatabase(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("dat_id", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForCheckUdfArgs(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	for _, name := range []string{"args", "function_id", "body"} {
		col := &MysqlColumn{}
		col.SetName(name)
		mrs.AddColumn(col)
	}

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckDatabaseTable(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("rel_id", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForGetAllAccounts(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("account_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("account_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("status", defines.MYSQL_TYPE_VARCHAR),
		testColumn("version", defines.MYSQL_TYPE_LONG),
		testColumn("suspended_time", defines.MYSQL_TYPE_VARCHAR),
	)
}

func newMrsForSqlForGetPubs(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("pub_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("database_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("database_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("table_list", defines.MYSQL_TYPE_TEXT),
		testColumn("account_list", defines.MYSQL_TYPE_TEXT),
		testColumn("created_time", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("update_time", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("owner", defines.MYSQL_TYPE_LONG),
		testColumn("creator", defines.MYSQL_TYPE_LONG),
		testColumn("account_list", defines.MYSQL_TYPE_TEXT),
	)
}

func newMrsForSqlForGetSubs(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("sub_account_id", defines.MYSQL_TYPE_LONG),
		testColumn("sub_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("sub_time", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("pub_account_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("pub_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("pub_database", defines.MYSQL_TYPE_VARCHAR),
		testColumn("pub_tables", defines.MYSQL_TYPE_TEXT),
		testColumn("pub_time", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("pub_comment", defines.MYSQL_TYPE_TIMESTAMP),
		testColumn("status", defines.MYSQL_TYPE_TINY),
	)
}

func newMrsForCheckTenant(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("account_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("account_name", defines.MYSQL_TYPE_VARCHAR),
		testColumn("status", defines.MYSQL_TYPE_VARCHAR),
		testColumn("version", defines.MYSQL_TYPE_LONG),
	)
}

func makeRowsOfMoRole(sql2result map[string]ExecResult, roleNames []string, rows [][][]interface{}) {
	for i, name := range roleNames {
		sql, _ := getSqlForRoleIdOfRole(context.TODO(), name)
		sql2result[sql] = newMrsForRoleIdOfRole(rows[i])
	}
}

func makeRowsOfMoUserGrant(sql2result map[string]ExecResult, userId int, rows [][]interface{}, userNames ...string) {
	sql2result[getSqlForRoleIdOfUserId(userId)] = newMrsForRoleIdOfUserId(rows)
	name := rootName
	if len(userNames) != 0 {
		name = userNames[0]
	}
	account := &TenantInfo{Tenant: sysAccountName, User: name, UserID: uint32(userId)}
	account.SetUseSecondaryRole(true)
	sql2result[getSqlForActiveRolesForAuthorization(account, false)] = newMrsForRoleIdOfUserId(rows)
	account.SetUseSecondaryRole(false)
	for _, row := range rows {
		role := uint32(row[0].(int))
		account.SetDefaultRoleID(role)
		trusted := role == moAdminRoleID || role == publicRoleID
		result := [][]interface{}{row}
		if trusted {
			result = [][]interface{}{{userId}}
		}
		sql2result[getSqlForActiveRolesForAuthorization(account, trusted)] = newMrsForRoleIdOfUserId(result)
	}
	// The base fixture's authenticated root exists even if its current
	// membership list is empty; builtin roles still require this identity.
	account.SetDefaultRoleID(moAdminRoleID)
	sql2result[getSqlForActiveRolesForAuthorization(account, true)] = newMrsForRoleIdOfUserId([][]interface{}{{userId}})
}

func makeRowsOfMoRolePrivs(sql2result map[string]ExecResult, roleIds []int, entries []privilegeEntry, rowsOfMoRolePrivs [][]interface{}) {
	for _, roleId := range roleIds {
		for _, entry := range entries {
			sql, _ := getSqlFromPrivilegeEntry(context.TODO(), int64(roleId), entry)
			sql2result[sql] = newMrsForCheckRoleHasPrivilege(rowsOfMoRolePrivs)
			if entry.objType == objectTypeAccount && entry.privilegeLevel == privilegeLevelStar {
				sql = getSqlForCheckRoleHasAccountLevelForStarWithSysScope(int64(roleId), entry.privilegeId, true)
				sql2result[sql] = newMrsForCheckRoleHasPrivilege(rowsOfMoRolePrivs)
			}
		}
	}
}

func makeRowsOfMoRoleGrant(sql2result map[string]ExecResult, roleIds []int, rowsOfMoRoleGrant [][]interface{}) {
	for _, roleId := range roleIds {
		sql := getSqlForInheritedRoleIdOfRoleId(int64(roleId))
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId(rowsOfMoRoleGrant)
	}
}

func newMrsForWithGrantOptionPrivilege(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows,
		testColumn("privilege_id", defines.MYSQL_TYPE_LONGLONG),
		testColumn("with_grant_option", defines.MYSQL_TYPE_BOOL),
	)
}

func newMrsForRoleWGO(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("grantee_id", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForPrivilegeWGO(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("role_id", defines.MYSQL_TYPE_LONGLONG))
}

func newMrsForSystemVariableNameOfAccount(rows [][]interface{}) *MysqlResultSet {
	return testResultSet(rows, testColumn("variable_name", defines.MYSQL_TYPE_VARCHAR))
}

func makeRowsOfWithGrantOptionPrivilege(sql2result map[string]ExecResult, sql string, rows [][]interface{}) {
	sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
}

func makeSql2ExecResult(userId int,
	rowsOfMoUserGrant [][]interface{},
	roleIdsInMoRolePrivs []int, entries []privilegeEntry, rowsOfMoRolePrivs [][]interface{},
	roleIdsInMoRoleGrant []int, rowsOfMoRoleGrant [][]interface{}) map[string]ExecResult {
	sql2result := make(map[string]ExecResult)
	makeRowsOfMoUserGrant(sql2result, userId, rowsOfMoUserGrant)
	makeRowsOfMoRolePrivs(sql2result, roleIdsInMoRolePrivs, entries, rowsOfMoRolePrivs)
	makeRowsOfMoRoleGrant(sql2result, roleIdsInMoRoleGrant, rowsOfMoRoleGrant)
	return sql2result
}

func makeSql2ExecResult2(userId int, rowsOfMoUserGrant [][]interface{}, roleIdsInMoRolePrivs []int, entries []privilegeEntry, rowsOfMoRolePrivs [][][][]interface{}, roleIdsInMoRoleGrant []int, rowsOfMoRoleGrant [][][]interface{}, grantedIds []int, granteeRows [][][]interface{}) map[string]ExecResult {
	sql2result := make(map[string]ExecResult)
	makeRowsOfMoUserGrant(sql2result, userId, rowsOfMoUserGrant)
	for i, roleId := range roleIdsInMoRolePrivs {
		for j, entry := range entries {
			sql, _ := getSqlFromPrivilegeEntry(context.TODO(), int64(roleId), entry)
			sql2result[sql] = newMrsForCheckRoleHasPrivilege(rowsOfMoRolePrivs[i][j])
			if entry.objType == objectTypeAccount && entry.privilegeLevel == privilegeLevelStar {
				sql = getSqlForCheckRoleHasAccountLevelForStarWithSysScope(int64(roleId), entry.privilegeId, true)
				sql2result[sql] = newMrsForCheckRoleHasPrivilege(rowsOfMoRolePrivs[i][j])
			}
		}
	}

	for i, roleId := range roleIdsInMoRoleGrant {
		sql := getSqlForInheritedRoleIdOfRoleId(int64(roleId))
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId(rowsOfMoRoleGrant[i])
	}

	for i, id := range grantedIds {
		sql := getSqlForCheckRoleGrantWGO(int64(id))
		sql2result[sql] = newMrsForRoleWGO(granteeRows[i])
	}

	return sql2result
}

func Test_graph(t *testing.T) {
	convey.Convey("create graph", t, func() {
		g := NewGraph()

		g.addEdge(1, 2)
		g.addEdge(2, 3)
		g.addEdge(3, 4)

		convey.So(g.hasLoop(1), convey.ShouldBeFalse)

		g2 := NewGraph()
		g2.addEdge(1, 2)
		g2.addEdge(2, 3)
		g2.addEdge(3, 4)
		e1 := g2.addEdge(4, 1)

		convey.So(g2.hasLoop(1), convey.ShouldBeTrue)

		g2.removeEdge(e1)
		convey.So(g2.hasLoop(1), convey.ShouldBeFalse)

		g2.addEdge(4, 1)
		convey.So(g2.hasLoop(1), convey.ShouldBeTrue)
	})
}

func Test_cache(t *testing.T) {
	type arg struct {
		db    string
		table string
	}
	cnt := 10
	args := make([]arg, 10)
	for i := 0; i < cnt; i++ {
		args[i].db = fmt.Sprintf("db%d", i)
		args[i].table = fmt.Sprintf("table%d", i)
	}

	cache1 := &privilegeCache{}
	convey.Convey("has", t, func() {
		for _, a := range args {
			ret := cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateAccount)
			convey.So(ret, convey.ShouldBeFalse)
		}
	})

	//add some privilege
	for _, a := range args {
		for i := PrivilegeTypeCreateAccount; i < PrivilegeTypeCreateObject; i++ {
			cache1.add(objectTypeTable, privilegeLevelStar, a.db, a.table, i)
		}
	}

	convey.Convey("has2", t, func() {
		for _, a := range args {
			ret := cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateAccount)
			convey.So(ret, convey.ShouldBeTrue)
			ret = cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateObject)
			convey.So(ret, convey.ShouldBeFalse)
		}
	})

	for _, a := range args {
		for i := PrivilegeTypeCreateObject; i < PrivilegeTypeExecute; i++ {
			cache1.add(objectTypeTable, privilegeLevelStar, a.db, a.table, i)
		}
	}

	convey.Convey("has3", t, func() {
		for _, a := range args {
			ret := cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateAccount)
			convey.So(ret, convey.ShouldBeTrue)
			ret = cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateObject)
			convey.So(ret, convey.ShouldBeTrue)
		}
	})

	//set
	for _, a := range args {
		for i := PrivilegeTypeCreateObject; i < PrivilegeTypeExecute; i++ {
			cache1.set(objectTypeTable, privilegeLevelStar, a.db, a.table)
		}
	}

	convey.Convey("has4", t, func() {
		for _, a := range args {
			ret := cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateAccount)
			convey.So(ret, convey.ShouldBeFalse)
			ret = cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateObject)
			convey.So(ret, convey.ShouldBeFalse)
		}
	})

	for _, a := range args {
		for i := PrivilegeTypeCreateAccount; i < PrivilegeTypeExecute; i++ {
			cache1.add(objectTypeTable, privilegeLevelStarStar, a.db, a.table, i)
		}
	}

	convey.Convey("has4", t, func() {
		for _, a := range args {
			ret := cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateAccount)
			convey.So(ret, convey.ShouldBeFalse)
			ret = cache1.has(objectTypeTable, privilegeLevelStarStar, a.db, a.table, PrivilegeTypeCreateObject)
			convey.So(ret, convey.ShouldBeTrue)
		}
	})

	cache1.invalidate()
	convey.Convey("has4", t, func() {
		for _, a := range args {
			ret := cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateAccount)
			convey.So(ret, convey.ShouldBeFalse)
			ret = cache1.has(objectTypeTable, privilegeLevelStar, a.db, a.table, PrivilegeTypeCreateObject)
			convey.So(ret, convey.ShouldBeFalse)
		}
	})
}

func Test_DropDatabaseOfAccount(t *testing.T) {
	convey.Convey("drop account", t, func() {
		var db string
		databases := map[string]int8{
			"abc":        0,
			"mo_catalog": 0,
			"system":     0,
			"ABC":        0,
		}
		var sqlsForDropDatabases []string
		prefix := "drop database if exists "
		for db = range databases {
			if db == "mo_catalog" {
				continue
			}
			bb := &bytes.Buffer{}
			bb.WriteString(prefix)
			//handle the database annotated by '`'
			if db != strings.ToLower(db) {
				bb.WriteString("`")
				bb.WriteString(db)
				bb.WriteString("`")
			} else {
				bb.WriteString(db)
			}
			bb.WriteString(";")
			sqlsForDropDatabases = append(sqlsForDropDatabases, bb.String())
		}

		has := func(s string) bool {
			for _, sql := range sqlsForDropDatabases {
				if strings.Contains(sql, s) {
					return true
				}
			}
			return false
		}

		convey.So(has("ABC"), convey.ShouldBeTrue)
		convey.So(has("system"), convey.ShouldBeTrue)
		convey.So(has("mo_catalog"), convey.ShouldBeFalse)
	})
}

func TestDoCheckRole(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}

	ses.SetTenantInfo(tenant)
	err := doCheckRole(ctx, ses)
	require.NoError(t, err)

	tenant = &TenantInfo{
		Tenant:        "default_1",
		User:          "admin",
		DefaultRole:   accountAdminRoleName,
		TenantID:      3001,
		UserID:        2,
		DefaultRoleID: accountAdminRoleID,
	}
	ses.SetTenantInfo(tenant)
	err = doCheckRole(ctx, ses)
	require.NoError(t, err)

	tenant = &TenantInfo{
		Tenant:        "default_1",
		User:          "admin",
		DefaultRole:   "role1",
		TenantID:      3001,
		UserID:        2,
		DefaultRoleID: 10,
	}
	ses.SetTenantInfo(tenant)
	err = doCheckRole(ctx, ses)
	require.Error(t, err)
}

func TestDoRemoveStageFiles(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.proc.Base.SessionInfo.Account = "sys"
	ses.proc.Base.SessionInfo.Role = "moadmin"

	dir := t.TempDir()
	stageURL := &url.URL{Scheme: stage.FILE_PROTOCOL, Path: dir}
	ses.proc.GetStageCache().Set("mystage", stage.StageDef{Id: 1, Name: "mystage", Url: stageURL})

	filePath := filepath.Join(dir, "a.txt")
	require.NoError(t, os.WriteFile(filePath, []byte("a"), 0600))

	rs := tree.NewRemoveStageFiles(false, "stage://mystage/a.txt")
	err := doRemoveStageFiles(ctx, ses, rs)
	require.NoError(t, err)
	_, err = os.Stat(filePath)
	require.True(t, os.IsNotExist(err))

	rs = tree.NewRemoveStageFiles(false, "file:///tmp/a.txt")
	err = doRemoveStageFiles(ctx, ses, rs)
	require.Error(t, err)

	tenant := &TenantInfo{
		Tenant:        "default_1",
		User:          "admin",
		DefaultRole:   "role1",
		TenantID:      3001,
		UserID:        2,
		DefaultRoleID: 10,
	}
	ses.SetTenantInfo(tenant)
	rs = tree.NewRemoveStageFiles(false, "stage://mystage/a.txt")
	err = doRemoveStageFiles(ctx, ses, rs)
	require.Error(t, err)
}

func TestGetUserPart(t *testing.T) {
	user1 := "user1"
	require.Equal(t, "user1", getUserPart(user1))
	user1 = "user1?"
	require.Equal(t, "user1", getUserPart(user1))
	user1 = "user1?a:b"
	require.Equal(t, "user1", getUserPart(user1))
}

func TestCheckRoleWhetherTableOwner(t *testing.T) {
	convey.Convey("checkRoleWhetherTableOwner success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ses, bh := env.ses, env.bh

		sql := getSqlForGetOwnerOfTable("db1", "t1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		_, _, err := checkRoleWhetherTableOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", "t1", true)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("checkRoleWhetherTableOwner success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ses, bh := env.ses, env.bh
		tenant := ses.GetTenantInfo()
		tenant.useAllSecondaryRole = true

		sql := getSqlForGetOwnerOfTable("db1", "t1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForGetRolesOfCurrentUser(int64(ses.GetTenantInfo().GetUserID()))
		mrs = newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		ok, _, err := checkRoleWhetherTableOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", "t1", true)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("checkRoleWhetherTableOwner fail", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ses, bh := env.ses, env.bh

		sql := getSqlForGetOwnerOfTable("db1", "t1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{1},
		})
		bh.sql2result[sql] = mrs

		ok, _, err := checkRoleWhetherTableOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", "t1", false)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func TestCheckRoleWhetherDatabaseOwner(t *testing.T) {
	convey.Convey("checkRoleWhetherDatabaseOwner success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ses, bh := env.ses, env.bh

		sql := getSqlForGetOwnerOfDatabase("db1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		ok, _, err := checkRoleWhetherDatabaseOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", true)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("checkRoleWhetherDatabaseOwner success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ses, bh := env.ses, env.bh
		tenant := ses.GetTenantInfo()
		tenant.useAllSecondaryRole = true

		sql := getSqlForGetOwnerOfDatabase("db1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForGetRolesOfCurrentUser(int64(ses.GetTenantInfo().GetUserID()))
		mrs = newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		ok, _, err := checkRoleWhetherDatabaseOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", true)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("checkRoleWhetherDatabaseOwner fail", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ses, bh := env.ses, env.bh

		sql := getSqlForGetOwnerOfDatabase("db1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{1},
		})
		bh.sql2result[sql] = mrs

		ok, _, err := checkRoleWhetherDatabaseOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", false)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

}

func TestGetSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(t *testing.T) {
	t.Run("account scoped privileges include account all or ownership", func(t *testing.T) {
		privTypes := []PrivilegeType{
			PrivilegeTypeCreateAccount,
			PrivilegeTypeDropAccount,
			PrivilegeTypeAlterAccount,
			PrivilegeTypeUpgradeAccount,
			PrivilegeTypeCreateUser,
			PrivilegeTypeDropUser,
			PrivilegeTypeAlterUser,
			PrivilegeTypeCreateRole,
			PrivilegeTypeDropRole,
			PrivilegeTypeAlterRole,
			PrivilegeTypeCreateDatabase,
			PrivilegeTypeDropDatabase,
			PrivilegeTypeShowDatabases,
			PrivilegeTypeConnect,
			PrivilegeTypeManageGrants,
			PrivilegeTypeAccountAll,
		}
		for _, privType := range privTypes {
			require.Equal(
				t,
				getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(
					int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership)),
				getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType),
			)
		}
	})

	t.Run("database scoped privileges include database all or ownership", func(t *testing.T) {
		privTypes := []PrivilegeType{
			PrivilegeTypeShowTables,
			PrivilegeTypeCreateTable,
			PrivilegeTypeDropTable,
			PrivilegeTypeCreateView,
			PrivilegeTypeDropView,
			PrivilegeTypeAlterView,
			PrivilegeTypeAlterTable,
			PrivilegeTypeDatabaseAll,
		}
		for _, privType := range privTypes {
			require.Equal(
				t,
				getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(
					int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership)),
				getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType),
			)
		}
	})

	t.Run("table scoped privileges include table all or ownership", func(t *testing.T) {
		privTypes := []PrivilegeType{
			PrivilegeTypeSelect,
			PrivilegeTypeInsert,
			PrivilegeTypeUpdate,
			PrivilegeTypeTruncate,
			PrivilegeTypeDelete,
			PrivilegeTypeReference,
			PrivilegeTypeIndex,
			PrivilegeTypeTableAll,
		}
		for _, privType := range privTypes {
			require.Equal(
				t,
				getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(
					int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership)),
				getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType),
			)
		}
	})

	t.Run("ownership and other privileges use direct grant option sql", func(t *testing.T) {
		privTypes := []PrivilegeType{
			PrivilegeTypeAccountOwnership,
			PrivilegeTypeDatabaseOwnership,
			PrivilegeTypeTableOwnership,
			PrivilegeTypeExecute,
			PrivilegeTypeValues,
			PrivilegeTypeUserOwnership,
		}
		for _, privType := range privTypes {
			require.Equal(
				t,
				getSqlForCheckRoleHasPrivilegeWGO(int64(privType)),
				getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType),
			)
		}
	})
}

func TestAccountAllCoversOnlyAccountScopePrivileges(t *testing.T) {
	sql := getSqlForCheckRoleHasAccountLevelForStar(42, PrivilegeTypeCreateAccount)
	require.Contains(t, sql, fmt.Sprintf("rp.privilege_id in (%d)", PrivilegeTypeCreateAccount))
	require.NotContains(t, sql, fmt.Sprintf("%d,%d", PrivilegeTypeCreateAccount, PrivilegeTypeAccountAll))

	sql = getSqlForCheckRoleHasAccountLevelForStarWithSysScope(42, PrivilegeTypeCreateAccount, true)
	require.Contains(t, sql, fmt.Sprintf("rp.privilege_id in (%d,%d)",
		PrivilegeTypeCreateAccount,
		PrivilegeTypeAccountAll))

	sql = getSqlForCheckRoleHasAccountLevelForStar(42, PrivilegeTypeCreateUser)
	require.Contains(t, sql, fmt.Sprintf("rp.privilege_id in (%d,%d)",
		PrivilegeTypeCreateUser,
		PrivilegeTypeAccountAll))

	cache := &privilegeCache{}
	cache.add(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeAccountAll)
	require.True(t, cache.has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeCreateUser))
	require.True(t, cache.has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeDropUser))
	require.True(t, cache.has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeAccountAll))
	require.False(t, cache.has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeCreateAccount))
	require.False(t, cache.has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeDropAccount))
	require.False(t, cache.has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeAccountOwnership))
}

func TestGetSqlForScopedGrantOptionHelpers(t *testing.T) {
	require.Equal(
		t,
		`select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = 38 and obj_type = "table" and obj_id = 10001;`,
		getSqlForCheckRoleHasPrivilegeWGOWithObj(int64(PrivilegeTypeTableOwnership), objectTypeTable, 10001),
	)
	require.Equal(
		t,
		`select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = 38 and obj_type = "view";`,
		getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeView),
	)
	require.Equal(
		t,
		`select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = 38 and obj_type = "table" and obj_id = 10001 and privilege_level in ("d.t","t");`,
		getSqlForCheckRoleHasPrivilegeWGOWithObjAndLevel(int64(PrivilegeTypeTableOwnership), objectTypeTable, 10001, privilegeLevelDatabaseTable),
	)
	require.Equal(
		t,
		`select distinct role_id from mo_catalog.mo_role_privs where ((with_grant_option = true and (privilege_id = 30 or privilege_id = 37)) or privilege_id = 38) and obj_type = "view" and obj_id = 10002 and privilege_level in ("d.*","*");`,
		getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objectTypeView, 10002, privilegeLevelDatabaseStar),
	)
}

func TestGetRoleSetThatPrivilegeGrantedToWGOScopedCoverageEdges(t *testing.T) {
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(1001))
	roleID := int64(1001)

	t.Run("non table privilege falls back to unscoped query", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeCreateDatabase)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateDatabase,
			tree.OBJECT_TYPE_ACCOUNT,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("database privilege uses database scoped grant option", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db1")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10001}})

		scopedSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10001, privilegeLevelDatabase)
		bh.sql2result[scopedSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "db1",
			},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("database privilege ignores other database grant option and unscoped fallback", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db1")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10001}})

		scopedSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10001, privilegeLevelDatabase)
		bh.sql2result[scopedSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		otherDbSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10002, privilegeLevelDatabase)
		bh.sql2result[otherDbSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})
		unscopedSQL := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeCreateTable)
		bh.sql2result[unscopedSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "db1",
			},
		)
		require.NoError(t, err)
		require.False(t, roleSet.Contains(roleID))
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), otherDbSQL)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), unscopedSQL)
	})

	t.Run("database privilege is covered by global database grant option", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db1")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10001}})

		scopedSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10001, privilegeLevelDatabase)
		bh.sql2result[scopedSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID + 1}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "db1",
			},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
		require.True(t, roleSet.Contains(roleID+1))
	})

	t.Run("missing database checks only global database grant option", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "missing_db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{})

		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		otherDbSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, 10002, privilegeLevelDatabase)
		bh.sql2result[otherDbSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "missing_db",
			},
		)
		require.NoError(t, err)
		require.False(t, roleSet.Contains(roleID))
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), otherDbSQL)
	})

	t.Run("database star privilege uses database global star and star star grant option", func(t *testing.T) {
		bh := newBackgroundExecTest()
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), globalSQL)
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), globalStarStarSQL)
	})

	t.Run("database star star privilege uses database global star and star star grant option", func(t *testing.T) {
		bh := newBackgroundExecTest()
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(PrivilegeTypeCreateTable), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), globalSQL)
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), globalStarStarSQL)
	})

	t.Run("database ownership uses exact scoped ownership grant option", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db1")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10001}})

		scopedSQL := getSqlForCheckRoleHasPrivilegeWGOWithObjAndExactLevel(
			int64(PrivilegeTypeDatabaseOwnership), objectTypeDatabase, 10001, privilegeLevelDatabase)
		bh.sql2result[scopedSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOWithObjAndExactLevel(
			int64(PrivilegeTypeDatabaseOwnership), objectTypeDatabase, objectIDAll, privilegeLevelStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalStarStarSQL := getSqlForCheckRoleHasPrivilegeWGOWithObjAndExactLevel(
			int64(PrivilegeTypeDatabaseOwnership), objectTypeDatabase, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalStarStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeDatabaseOwnership,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "db1",
			},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("database scoped privilege rejects unsupported database star level", func(t *testing.T) {
		bh := newBackgroundExecTest()

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			nil,
			bh,
			PrivilegeTypeCreateTable,
			tree.OBJECT_TYPE_DATABASE,
			tree.PrivilegeLevel{
				Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
				DbName: "db1",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("view legacy exact ignores missing view", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkViewSQL, err := getSqlForCheckDatabaseView(ctx, "db1", "missing_v")
		require.NoError(t, err)
		bh.sql2result[checkViewSQL] = newMrsForCheckDatabaseTable([][]interface{}{})

		roleSet, err := getRoleSetThatViewPrivilegeGrantedToWGOLegacyExact(
			ctx,
			nil,
			bh,
			PrivilegeTypeSelect,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db1",
				TabName: "missing_v",
			},
		)
		require.NoError(t, err)
		require.Equal(t, 0, roleSet.Len())
	})

	t.Run("table ownership uses object scoped ownership query", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObj(int64(PrivilegeTypeTableOwnership), objectTypeTable, 10001)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObj(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable, 10001)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("table ownership uses object type scoped ownership query", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeView)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeView)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("unsupported scoped privilege falls back to unscoped WGO sql", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeCreateDatabase)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObj(
			ctx, bh, PrivilegeTypeCreateDatabase, objectTypeTable, objectIDAll)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("unsupported object type scoped privilege falls back to unscoped WGO sql", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeCreateDatabase)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeCreateDatabase, objectTypeView)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("object scoped exec error is returned", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObj(int64(PrivilegeTypeTableOwnership), objectTypeTable, 10001)
		bh.sql2err[sql] = moerr.NewInternalError(ctx, "object scoped WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObj(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable, 10001)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("object scoped row decode error is returned", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObj(int64(PrivilegeTypeTableOwnership), objectTypeTable, 10001)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{"bad-role-id"}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObj(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable, 10001)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("object type scoped exec error is returned", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeTable)
		bh.sql2err[sql] = moerr.NewInternalError(ctx, "object type scoped WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("object type scoped get result error is returned", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeTable)

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.Equal(t, sql, bh.currentSql)
	})

	t.Run("object type scoped row decode error is returned", func(t *testing.T) {
		bh := newBackgroundExecTest()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeTable)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{"bad-role-id"}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("unresolved object falls back to broader scope and honors global grant option", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()
		checkTableSQL, err := getSqlForCheckDatabaseTable(ctx, "db", "missing_table")
		require.NoError(t, err)
		bh.sql2result[checkTableSQL] = newMrsForCheckDatabaseTable([][]interface{}{})

		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10002}})
		dbStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		// The legacy obj_type-only fallback must never be consulted for a missing object.
		objTypeSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable)
		bh.sql2result[objTypeSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "missing_table",
			},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), objTypeSQL)
	})

	t.Run("unresolved object is not satisfied by unrelated same-type grant", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()
		checkTableSQL, err := getSqlForCheckDatabaseTable(ctx, "db", "missing_table")
		require.NoError(t, err)
		bh.sql2result[checkTableSQL] = newMrsForCheckDatabaseTable([][]interface{}{})

		// Neither the global nor the db-wide scope grants this role grant option.
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10002}})
		dbStarSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[dbStarSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		// The role only holds grant option on an unrelated same-type object, which the
		// obj_type-only query would return; it must not satisfy the missing-object check.
		objTypeSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable)
		bh.sql2result[objTypeSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "missing_table",
			},
		)
		require.NoError(t, err)
		require.False(t, roleSet.Contains(roleID))
		require.Equal(t, 0, roleSet.Len())
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), objTypeSQL)
	})

	t.Run("unresolved object with missing database checks only the global scope", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()
		checkTableSQL, err := getSqlForCheckDatabaseTable(ctx, "missing_db", "missing_table")
		require.NoError(t, err)
		bh.sql2result[checkTableSQL] = newMrsForCheckDatabaseTable([][]interface{}{})

		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		// The database itself is missing, so the db.* scope must be skipped, not errored.
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "missing_db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{})
		dbStarLevelFragment := scopedPrivilegeLevelsSQL(privilegeLevelDatabaseStar)

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "missing_db",
				TabName: "missing_table",
			},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
		// We attempted to resolve the database, found it missing, and skipped db.*.
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), checkDbSQL)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), dbStarLevelFragment)
	})

	t.Run("object resolution exec error is returned without fallback", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()
		checkTableSQL, err := getSqlForCheckDatabaseTable(ctx, "db", "t1")
		require.NoError(t, err)
		bh.sql2err[checkTableSQL] = moerr.NewInternalError(ctx, "resolve table failed")
		objTypeSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable)
		bh.sql2result[objTypeSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "t1",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), objTypeSQL)
	})

	t.Run("view primary path error is returned before legacy lookup", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()

		checkViewSQL, err := getSqlForCheckDatabaseView(ctx, "db", "v")
		require.NoError(t, err)
		bh.sql2result[checkViewSQL] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})

		viewObjSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseTable)
		bh.sql2err[viewObjSQL] = moerr.NewInternalError(ctx, "view WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_VIEW,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.Equal(t, viewObjSQL, bh.currentSql)
	})

	t.Run("view legacy path propagates legacy query error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()

		checkViewSQL, err := getSqlForCheckDatabaseView(ctx, "db", "v")
		require.NoError(t, err)
		bh.sql2result[checkViewSQL] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})

		viewObjSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10001, privilegeLevelDatabaseTable)
		bh.sql2result[viewObjSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		viewGlobalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[viewGlobalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10002}})
		viewDbSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeView, 10002, privilegeLevelDatabaseStar)
		bh.sql2result[viewDbSQL] = newMrsForPrivilegeWGO([][]interface{}{})

		legacyObjSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseTable)
		bh.sql2err[legacyObjSQL] = moerr.NewInternalError(ctx, "legacy view WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_VIEW,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.Equal(t, legacyObjSQL, bh.currentSql)
	})

	t.Run("database star object scoped WGO error is returned", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()

		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10001}})

		objSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2err[objSQL] = moerr.NewInternalError(ctx, "object scoped WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
				DbName: "db",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.Equal(t, objSQL, bh.currentSql)
	})

	t.Run("global scoped WGO error is returned", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()

		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10001}})

		objSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseStar)
		bh.sql2result[objSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2err[globalSQL] = moerr.NewInternalError(ctx, "global WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
				DbName: "db",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.Equal(t, globalSQL, bh.currentSql)
	})

	t.Run("missing database id returns exact and global role set", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()

		checkTableSQL, err := getSqlForCheckDatabaseTable(ctx, "db", "t1")
		require.NoError(t, err)
		bh.sql2result[checkTableSQL] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{})

		objSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseTable)
		bh.sql2result[objSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{{roleID + 1}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "t1",
			},
		)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
		require.True(t, roleSet.Contains(roleID+1))
	})

	t.Run("database scoped WGO query error is returned", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(ctrl)
		ses.SetDatabaseName("db")

		bh := newBackgroundExecTest()

		checkTableSQL, err := getSqlForCheckDatabaseTable(ctx, "db", "t1")
		require.NoError(t, err)
		bh.sql2result[checkTableSQL] = newMrsForCheckDatabaseTable([][]interface{}{{10001}})
		checkDbSQL, err := getSqlForCheckDatabase(ctx, "db")
		require.NoError(t, err)
		bh.sql2result[checkDbSQL] = newMrsForCheckDatabase([][]interface{}{{10002}})

		objSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10001, privilegeLevelDatabaseTable)
		bh.sql2result[objSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		globalSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, objectIDAll, privilegeLevelStarStar)
		bh.sql2result[globalSQL] = newMrsForPrivilegeWGO([][]interface{}{})
		dbSQL := getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(PrivilegeTypeSelect), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership),
			objectTypeTable, 10002, privilegeLevelDatabaseStar)
		bh.sql2err[dbSQL] = moerr.NewInternalError(ctx, "database scoped WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx,
			ses,
			bh,
			PrivilegeTypeSelect,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "t1",
			},
		)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("merge tolerates nil and empty role sets", func(t *testing.T) {
		dst := &btree.Set[int64]{}
		dst.Insert(1)
		mergeRoleSets(nil, dst)
		mergeRoleSets(dst, nil)
		mergeRoleSets(dst, &btree.Set[int64]{})
		require.Equal(t, 1, dst.Len())

		src := &btree.Set[int64]{}
		src.Insert(2)
		mergeRoleSets(dst, src)
		require.True(t, dst.Contains(1))
		require.True(t, dst.Contains(2))
	})
}

func TestDoAlterDatabaseConfig(t *testing.T) {
	convey.Convey("doAlterDatabaseConfig success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		ad := &tree.AlterDataBaseConfig{
			AccountName:    sysAccountName,
			DbName:         "db1",
			IsAccountLevel: false,
			UpdateConfig:   "0.7",
		}

		bh.mockTransaction()

		sql, _ := getSqlForCheckDatabaseWithOwner(ctx, ad.DbName, int64(ses.GetTenantInfo().GetTenantID()))
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForupdateConfigurationByDbNameAndAccountName(ctx, ad.UpdateConfig, ses.GetTenantInfo().GetTenant(), ad.DbName, "version_compatibility")
		mrs = newMrsForPasswordOfUser([][]interface{}{{}})
		bh.sql2result[sql] = mrs

		err := doAlterDatabaseConfig(ses.GetTxnHandler().GetTxnCtx(), ses, ad)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doAlterDatabaseConfig fail", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		ad := &tree.AlterDataBaseConfig{
			AccountName:    sysAccountName,
			DbName:         "db1",
			IsAccountLevel: false,
			UpdateConfig:   "0.7",
		}

		bh.mockTransaction()

		sql, _ := getSqlForCheckDatabaseWithOwner(ctx, ad.DbName, int64(ses.GetTenantInfo().GetTenantID()))
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 1},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForupdateConfigurationByDbNameAndAccountName(ctx, ad.UpdateConfig, ses.GetTenantInfo().GetTenant(), ad.DbName, "version_compatibility")
		mrs = newMrsForPasswordOfUser([][]interface{}{{}})
		bh.sql2result[sql] = mrs

		err := doAlterDatabaseConfig(ses.GetTxnHandler().GetTxnCtx(), ses, ad)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestDoAlterAccountConfig(t *testing.T) {
	convey.Convey("doAlterAccountConfig success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		ad := &tree.AlterDataBaseConfig{
			AccountName:    sysAccountName,
			IsAccountLevel: true,
			UpdateConfig:   "0.7",
		}

		bh.mockTransaction()

		sql, _ := getSqlForCheckTenant(ctx, ad.AccountName)
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForupdateConfigurationByAccount(ctx, ad.UpdateConfig, ses.GetTenantInfo().GetTenant(), "version_compatibility")
		mrs = newMrsForPasswordOfUser([][]interface{}{{}})
		bh.sql2result[sql] = mrs

		err := doAlterAccountConfig(ctx, ses, ad)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestInsertRecordToMoMysqlCompatibilityMode(t *testing.T) {
	convey.Convey("insertRecordToMoMysqlCompatibilityMode success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh
		tenant := ses.GetTenantInfo()

		stmt := &tree.CreateDatabase{
			Name: tree.Identifier("abc"),
		}

		bh.mockTransaction()

		sql := fmt.Sprintf(initMoMysqlCompatibilityModeFormat, tenant.TenantID, tenant.GetTenant(), "abc", "", "", false)
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		err := insertRecordToMoMysqlCompatibilityMode(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestDeleteRecordToMoMysqlCompatbilityMode(t *testing.T) {
	convey.Convey("insertRecordToMoMysqlCompatibilityMode success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		stmt := &tree.DropDatabase{
			Name: tree.Identifier("abc"),
		}

		bh.mockTransaction()

		sql := getSqlForDeleteMysqlCompatbilityMode("abc")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		err := deleteRecordToMoMysqlCompatbilityMode(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestGetVersionCompatibility(t *testing.T) {
	convey.Convey("getVersionCompatibility success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		bh.mockTransaction()

		sql := getSqlForGetSystemVariableValueWithDatabase("db1", "version_compatibility")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		_, err := GetVersionCompatibility(ctx, ses, "db1")
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestCheckStageExistOrNot(t *testing.T) {
	convey.Convey("checkStageExistOrNot success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, bh := env.ctx, env.bh

		bh.mockTransaction()

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		rst, err := checkStageExistOrNot(ctx, bh, "my_stage_test")
		convey.So(err, convey.ShouldBeNil)
		convey.So(rst, convey.ShouldBeTrue)
	})

	convey.Convey("checkStageExistOrNot success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, bh := env.ctx, env.bh

		bh.mockTransaction()

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		rst, err := checkStageExistOrNot(ctx, bh, "my_stage_test")
		convey.So(err, convey.ShouldBeNil)
		convey.So(rst, convey.ShouldBeFalse)
	})
}

func TestFormatCredentials(t *testing.T) {
	convey.Convey("formatCredentials success", t, func() {
		ta := tree.StageCredentials{
			Exist: false,
		}
		rstr := formatCredentials(ta)
		testRstr := ""
		convey.So(rstr, convey.ShouldEqual, testRstr)
	})

	convey.Convey("formatCredentials success", t, func() {
		ta := tree.StageCredentials{
			Exist:       true,
			Credentials: []string{"AWS_KEY_ID", "1a2b3c"},
		}
		rstr := formatCredentials(ta)
		testRstr := "AWS_KEY_ID=1a2b3c"
		convey.So(rstr, convey.ShouldEqual, testRstr)
	})

	convey.Convey("formatCredentials success", t, func() {
		ta := tree.StageCredentials{
			Exist:       true,
			Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"},
		}
		rstr := formatCredentials(ta)
		testRstr := "AWS_KEY_ID=1a2b3c,AWS_SECRET_KEY=4x5y6z"
		convey.So(rstr, convey.ShouldEqual, testRstr)
	})
}

func (env *catalogTest) mockStage(t *testing.T, exists, nonAdmin bool) {
	t.Helper()
	if nonAdmin {
		tenant := env.ses.GetTenantInfo()
		tenant.Tenant = "test_account"
		tenant.DefaultRole = "test_role"
	}
	env.bh.mockTransaction()
	sql, err := getSqlForCheckStage(env.ctx, "my_stage_test")
	require.NoError(t, err)
	var rows [][]interface{}
	if exists {
		rows = [][]interface{}{{0, 0}}
	}
	env.bh.sql2result[sql] = newMrsForPasswordOfUser(rows)
}

func TestDoDropStage(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		stmt                      tree.DropStage
		exists, nonAdmin, wantErr bool
	}{
		{name: "existing", exists: true},
		{name: "if exists", stmt: tree.DropStage{IfNotExists: true}, exists: true},
		{name: "missing", wantErr: true},
		{name: "not admin", stmt: tree.DropStage{IfNotExists: true}, exists: true, nonAdmin: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCatalogTest(t)
			defer env.close()
			env.mockStage(t, tc.exists, tc.nonAdmin)
			tc.stmt.Name = "my_stage_test"
			env.bh.sql2result[getSqlForDropStage(string(tc.stmt.Name))] = newMrsForPasswordOfUser(nil)
			err := doDropStage(env.ctx, env.ses, &tc.stmt)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDoCreateStage(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		stmt                      tree.CreateStage
		exists, nonAdmin, wantErr bool
	}{
		{name: "new", stmt: tree.CreateStage{Url: "s3://load/files/"}},
		{name: "already exists", stmt: tree.CreateStage{Url: "s3://load/files/"}, exists: true, wantErr: true},
		{name: "file URL", stmt: tree.CreateStage{
			IfNotExists: true,
			Url:         "file:///load/files/",
		}},
		{name: "credentials and status", stmt: tree.CreateStage{
			Url:         "s3://load/files/",
			Credentials: tree.StageCredentials{Exist: true, Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"}},
			Status:      tree.StageStatus{Exist: true, Option: tree.StageStatusEnabled},
		}},
		{name: "not admin", stmt: tree.CreateStage{Url: "s3://load/files/"}, nonAdmin: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCatalogTest(t)
			defer env.close()
			env.mockStage(t, tc.exists, tc.nonAdmin)
			tc.stmt.Name = "my_stage_test"
			err := doCreateStage(env.ctx, env.ses, &tc.stmt)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDoAlterStage(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		stmt                      tree.AlterStage
		exists, nonAdmin, wantErr bool
	}{
		{name: "combined options", stmt: tree.AlterStage{
			UrlOption:         tree.StageUrl{Exist: true, Url: "s3://load/files/"},
			CredentialsOption: tree.StageCredentials{Exist: true, Credentials: []string{"AWS_SECRET_KEY", "quoted'value"}},
			StatusOption:      tree.StageStatus{Exist: true, Option: tree.StageStatusEnabled},
			Comment:           tree.StageComment{Exist: true, Comment: "quoted'comment"},
		}, exists: true},
		{name: "credentials", stmt: tree.AlterStage{CredentialsOption: tree.StageCredentials{Exist: true, Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"}}}, exists: true},
		{name: "missing with if exists", stmt: tree.AlterStage{
			IfNotExists: true,
			UrlOption:   tree.StageUrl{Exist: true, Url: "s3://load/files/"},
		}},
		{name: "missing", stmt: tree.AlterStage{UrlOption: tree.StageUrl{Exist: true, Url: "s3://load/files/"}}, wantErr: true},
		{name: "missing with multiple options", stmt: tree.AlterStage{
			IfNotExists:       true,
			UrlOption:         tree.StageUrl{Exist: true, Url: "s3://load/files/"},
			CredentialsOption: tree.StageCredentials{Exist: true, Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"}},
		}},
		{name: "not admin", stmt: tree.AlterStage{CredentialsOption: tree.StageCredentials{Exist: true, Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"}}}, exists: true, nonAdmin: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCatalogTest(t)
			defer env.close()
			env.mockStage(t, tc.exists, tc.nonAdmin)
			tc.stmt.Name = "my_stage_test"
			err := doAlterStage(env.ctx, env.ses, &tc.stmt)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestGetLabelPart(t *testing.T) {
	user1 := "user1"
	require.Equal(t, "", getLabelPart(user1))
	user1 = "user1?"
	require.Equal(t, "", getLabelPart(user1))
	user1 = "user1?a:b"
	require.Equal(t, "a:b", getLabelPart(user1))
}

func TestParseLabel(t *testing.T) {
	cases := []struct {
		str string
		ret map[string]string
		err bool
	}{
		{
			str: "",
			ret: map[string]string{},
			err: false,
		},
		{
			str: "a=1",
			ret: map[string]string{"a": "1"},
			err: false,
		},
		{
			str: "a=1,",
			err: true,
		},
		{
			str: "a=1,b=2",
			ret: map[string]string{"b": "2", "a": "1"},
			err: false,
		},
		{
			str: "a=1,b",
			err: true,
		},
		{
			str: "a=1,b=",
			err: true,
		},
		{
			str: "a=1,=2",
			err: true,
		},
		{
			str: "a=1,=",
			err: true,
		},
		{
			str: "a",
			err: true,
		},
		{
			str: "a=1,b:2",
			err: true,
		},
	}

	for _, item := range cases {
		lb, err := ParseLabel(item.str)
		if item.err {
			require.Error(t, err)
		} else {
			require.True(t, reflect.DeepEqual(item.ret, lb))
			require.NoError(t, err)
		}
	}
}

func TestUpload(t *testing.T) {
	convey.Convey("call upload func", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		proc := testutil.NewProc(t)
		tConn := &testConn{}
		defer tConn.Close()
		writeExceptResult(tConn, []*Packet{
			{Length: 5, Payload: []byte("def add(a, b):\n"), SequenceID: 1},
			{Length: 5, Payload: []byte("  return a + b"), SequenceID: 2},
			{Length: 0, Payload: []byte(""), SequenceID: 3},
		})

		fs, err := fileservice.NewLocalFS(context.TODO(), defines.SharedFileServiceName, t.TempDir(), fileservice.DisabledCacheConfig, nil)
		convey.So(err, convey.ShouldBeNil)
		proc.Base.FileService = fs

		//parameter
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		_, err = toml.DecodeFile("test/system_vars_config.toml", pu.SV)
		assert.Nil(t, err)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		pu.SV.SaveQueryResult = "on"
		//file service
		pu.FileService = fs
		setPu("", pu)

		ioses, err := NewIOSession(tConn, pu, "")
		assert.Nil(t, err)
		proto := &testMysqlWriter{
			ioses: ioses,
		}

		ses := &Session{
			feSessionImpl: feSessionImpl{
				respr: NewMysqlResp(proto),
			},
			proc: proc,
		}
		ec := newTestExecCtx(context.TODO(), ctrl)
		fp, err := Upload(ses, ec, "test.py", "test")
		convey.So(err, convey.ShouldBeNil)
		iovec := &fileservice.IOVector{
			FilePath: fp,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   -1,
				},
			},
		}
		err = fs.Read(context.TODO(), iovec)
		convey.So(err, convey.ShouldBeNil)
		convey.So(iovec.Entries[0].Data, convey.ShouldResemble, []byte("def add(a, b):\n  return a + b"))
	})
}

func TestCheckSnapshotExistOrNot(t *testing.T) {
	convey.Convey("checkSnapshotExistOrNot success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, bh := env.ctx, env.bh

		bh.mockTransaction()

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		rst, err := checkSnapShotExistOrNot(ctx, bh, "snapshot_test")
		convey.So(err, convey.ShouldBeNil)
		convey.So(rst, convey.ShouldBeTrue)
	})

	convey.Convey("checkSnapshotExistOrNot success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, bh := env.ctx, env.bh

		bh.mockTransaction()

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		rst, err := checkSnapShotExistOrNot(ctx, bh, "snapshot_test")
		convey.So(err, convey.ShouldBeNil)
		convey.So(rst, convey.ShouldBeFalse)
	})
}

func TestDoDropSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		ifExists, missing, nonAdmin, wantErr bool
	}{
		{name: "existing"},
		{name: "existing with if exists", ifExists: true},
		{name: "missing", missing: true, wantErr: true},
		{name: "not admin", ifExists: true, nonAdmin: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCatalogTest(t)
			defer env.close()
			ctx, ses, bh := env.ctx, env.ses, env.bh
			if tc.nonAdmin {
				tenant := ses.GetTenantInfo()
				tenant.Tenant = "test_account"
				tenant.DefaultRole = "test_role"
			}
			const name = "snapshot_test"
			bh.mockTransaction()
			sql, err := getSqlForCheckSnapshot(ctx, name)
			require.NoError(t, err)
			var rows [][]interface{}
			if !tc.missing {
				rows = [][]interface{}{{0, 0}}
			}
			bh.sql2result[sql] = newMrsForPasswordOfUser(rows)
			if !tc.missing && !tc.nonAdmin {
				registerEmptyHistoricalLineageResults(bh)
				sql = fmt.Sprintf("select kind from mo_catalog.mo_snapshots where sname = '%s' order by snapshot_id limit 1", name)
				bh.sql2result[sql] = newMrsForPasswordOfUser(nil)
			}
			bh.sql2result[getSqlForDropSnapshot(name)] = newMrsForPasswordOfUser(nil)
			err = doDropSnapshot(ctx, ses, &tree.DropSnapShot{Name: name, IfExists: tc.ifExists})
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Contains(t, bh.executedSQLs, historicalAlterLineageMetadataSQL())
		})
	}
}

func TestDoCreateSnapshot(t *testing.T) {
	// Quota queries must use the background executor supplied by this fixture.
	previous := moruntime.ServiceRuntime("")
	moruntime.SetupServiceBasedRuntime("", moruntime.DefaultRuntime())
	t.Cleanup(func() { moruntime.SetupServiceBasedRuntime("", previous) })

	for _, tc := range []struct {
		name         string
		level        tree.SnapshotLevel
		target       tree.Identifier
		tenant, role string
		rows         [][]interface{}
		wantErr      bool
	}{
		{name: "cluster", level: tree.SNAPSHOTLEVELCLUSTER},
		{name: "cluster from tenant", level: tree.SNAPSHOTLEVELCLUSTER, tenant: "test_account", wantErr: true},
		{name: "account", level: tree.SNAPSHOTLEVELACCOUNT, target: "acc1"},
		{name: "another tenant", level: tree.SNAPSHOTLEVELACCOUNT, target: "acc1", tenant: "test_account", wantErr: true},
		{name: "not admin", level: tree.SNAPSHOTLEVELACCOUNT, target: "test_account", tenant: "test_account", role: "test_role", wantErr: true},
		{name: "existing snapshot", level: tree.SNAPSHOTLEVELACCOUNT, target: "acc1", rows: [][]interface{}{{1}}, wantErr: true},
		{name: "empty snapshot row", level: tree.SNAPSHOTLEVELACCOUNT, target: "acc1", rows: [][]interface{}{{}}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCatalogTest(t)
			defer env.close()
			ctx, ses, bh := env.ctx, env.ses, env.bh
			tenant := ses.GetTenantInfo()
			if tc.tenant != "" {
				tenant.Tenant = tc.tenant
			}
			if tc.role != "" {
				tenant.DefaultRole = tc.role
			}
			op := mock_frontend.NewMockTxnOperator(env.ctrl)
			op.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
			ses.proc = testutil.NewProc(t)
			ses.proc.Base.TxnOperator = op
			stmt := &tree.CreateSnapShot{
				Name:   "snapshot_test",
				Object: tree.ObjectInfo{SLevel: tree.SnapshotLevelType{Level: tc.level}, ObjName: tc.target},
			}
			bh.mockTransaction()
			sql, err := getSqlForCheckSnapshot(ctx, string(stmt.Name))
			require.NoError(t, err)
			bh.sql2result[sql] = newMrsForPasswordOfUser(tc.rows)
			if tc.level == tree.SNAPSHOTLEVELACCOUNT {
				sql, err = getSqlForCheckTenant(ctx, "acc1")
				require.NoError(t, err)
				bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{{1}})
				require.NoError(t, mockSnapshotQuotaResult(bh, tenant.Tenant, tenant.TenantID, tc.level.String()))
			}
			err = doCreateSnapshot(ctx, ses, stmt)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tc.level == tree.SNAPSHOTLEVELCLUSTER {
				commitErr := errors.New("snapshot commit conflict")
				bh.sql2err["commit;"] = commitErr
				require.Equal(t, commitErr, doCreateSnapshot(ctx, ses, stmt))
			}
		})
	}
}

func TestCheckTimeStampValid(t *testing.T) {
	convey.Convey("checkTimeStampValid success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		bh.mockTransaction()

		sql := getSqlForCheckSnapshotTs(1713235646865937000)
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		valid, err := checkTimeStampValid(ctx, ses, 1713235646865937000)
		convey.So(err, convey.ShouldBeNil)
		convey.So(valid, convey.ShouldBeFalse)
	})

	convey.Convey("checkTimeStampValid success", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh

		bh.mockTransaction()

		sql := getSqlForCheckSnapshotTs(1713235646865937000)
		mrs := newMrsForPasswordOfUser([][]interface{}{{"018ee4cd-5991-7caa-b75d-f9290144bd9f"}})
		bh.sql2result[sql] = mrs

		valid, err := checkTimeStampValid(ctx, ses, 1713235646865937000)
		convey.So(err, convey.ShouldBeNil)
		convey.So(valid, convey.ShouldBeTrue)
	})
}

func Test_getSqlForCheckDupPitrFormat(t *testing.T) {
	sql := getSqlForCheckDupPitrFormat(123, 456)
	assert.Equal(t, "select pitr_id from mo_catalog.mo_pitr where create_account = 123 and obj_id = 456;", sql)
}

func Test_checkPitrDup(t *testing.T) {
	convey.Convey("checkPitrDup false", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh
		tenant := ses.GetTenantInfo()

		stmt := &tree.CreatePitr{
			Level: tree.PITRLEVELACCOUNT,
		}

		sql := getSqlForCheckPitrDup(tenant.Tenant, 0, stmt)
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		isDup, err := checkPitrDup(ctx, bh, tenant.Tenant, 0, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(isDup, convey.ShouldBeFalse)
	})

	convey.Convey("checkPitrDup true", t, func() {
		env := newCatalogTest(t)
		defer env.close()
		ctx, ses, bh := env.ctx, env.ses, env.bh
		tenant := ses.GetTenantInfo()
		stmt := &tree.CreatePitr{
			Level: tree.PITRLEVELACCOUNT,
		}

		sql := getSqlForCheckPitrDup(tenant.Tenant, 0, stmt)
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{1},
		})
		bh.sql2result[sql] = mrs

		isDup, err := checkPitrDup(ctx, bh, tenant.Tenant, 0, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(isDup, convey.ShouldBeTrue)
	})
}

func Test_determineUserHasPrivilegeSet(t *testing.T) {
	convey.Convey("determineUserHasPrivilegeSet error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		priv := &privilege{}
		ret, _, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		convey.So(ret, convey.ShouldBeFalse)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("determineUserHasPrivilegeSet error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		privStub := gostub.Stub(&privilegeCacheIsEnabled, func(ctx context.Context, ses *Session) (bool, error) {
			return false, moerr.NewInternalErrorNoCtx("")
		})
		defer privStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		priv := determinePrivilegeSetOfStatement(&tree.ShowDatabases{})
		_, _, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		convey.So(err, convey.ShouldNotBeNil)
	})

	t.Run("unsealed cache cannot grant", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		ses := newTestSession(t, ctrl)
		defer ses.Close()
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := defines.AttachAccountId(context.WithValue(context.Background(), config.ParameterUnitKey, pu), sysAccountID)
		ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, User: rootName, DefaultRole: moAdminRoleName, TenantID: sysAccountID, UserID: rootID, DefaultRoleID: moAdminRoleID})
		bh := newBackgroundExecTest()
		stub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer stub.Reset()
		// No identity row exists, even though the old cache claims success.
		cacheStub := gostub.Stub(&checkPrivilegeInCache, func(context.Context, *Session, *privilege, bool) (bool, error) {
			t.Fatal("an unsealed cache must not be consulted")
			return true, nil
		})
		defer cacheStub.Reset()
		ret, _, _, err := determineUserHasPrivilegeSet(ctx, ses, determinePrivilegeSetOfStatement(&tree.ShowDatabases{}))
		require.False(t, ret)
		require.Error(t, err)
		require.Contains(t, bh.executedSQLs, getSqlForActiveRolesForAuthorization(ses.GetTenantInfo(), true))
	})
}

func Test_determineUserCanGrantRolesToOthers(t *testing.T) {
	//gotRet, gotStats, err := determineUserCanGrantRolesToOthers(tt.args.ctx, tt.args.ses, tt.args.fromRoles)

	convey.Convey("determineUserCanGrantRolesToOthers error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		_, reset := stubBackgroundExec()
		defer reset()

		lasStub := gostub.Stub(&loadActiveRolesForAuthorization, func(ctx context.Context, bh BackgroundExec, ses *Session, roleSetOfCurrentUser *btree.Set[int64]) error {
			return moerr.NewInternalErrorNoCtx("")
		})
		defer lasStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		_, _, err := determineUserCanGrantPrivilegesToOthers(ctx, ses, nil)
		convey.So(err, convey.ShouldNotBeNil)

		_, _, err = determineUserCanGrantPrivilegesToOthers(ctx, ses, &tree.GrantPrivilege{})
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_authenticateUserCanExecuteStatementWithObjectTypeNone(t *testing.T) {
	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.RevokePrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				{Type: tree.PRIVILEGE_TYPE_STATIC_INSERT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetDatabaseName("db")
		mockAuthorizationUser(t, ses)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowAccounts{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetDatabaseName("db")
		mockAuthorizationUser(t, ses)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)

	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowAccountUpgrade{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetDatabaseName("db")
		mockAuthorizationUser(t, ses)
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowLogserviceReplicas{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetDatabaseName("db")
		mockAuthorizationUser(t, ses)
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.UpgradeStatement{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetDatabaseName("db")
		mockAuthorizationUser(t, ses)
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropCDC{
			Option: &tree.AllOrNotCDC{
				TaskName: "task1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(ctrl)
		ses.SetDatabaseName("db")
		mockAuthorizationUser(t, ses)
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, priv)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
}

func Test_determinePrivilegeSetOfStatement_CreateTableAsSelect(t *testing.T) {
	stmt := &tree.CreateTable{
		IsAsSelect: true,
	}
	priv := determinePrivilegeSetOfStatement(stmt)

	require.Equal(t, objectTypeDatabase, priv.objectType())
	require.NotEmpty(t, priv.entries)

	seen := make(map[PrivilegeType]bool)
	for _, entry := range priv.entries {
		seen[entry.privilegeId] = true
	}

	require.True(t, seen[PrivilegeTypeCreateTable])
	require.True(t, seen[PrivilegeTypeDatabaseAll])
	require.True(t, seen[PrivilegeTypeDatabaseOwnership])
	require.False(t, seen[PrivilegeTypeSelect])
	require.False(t, seen[PrivilegeTypeInsert])
}

func TestCopyTablePrivileges(t *testing.T) {
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(1001))
	srcID := int64(10001)
	dstID := int64(10002)

	newSession := func() *Session {
		ses := &Session{}
		ses.SetTenantInfo(&TenantInfo{UserID: 2001})
		return ses
	}
	newBackgroundExec := func(t *testing.T, srcRows, dstRows [][]interface{}, privRows [][]interface{}) *backgroundExecTest {
		t.Helper()

		srcSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "src_db", "src_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		dstSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)

		bh := newBackgroundExecTest()
		bh.sql2result[srcSQL] = newMrsForCheckDatabaseTable(srcRows)
		bh.sql2result[dstSQL] = newMrsForCheckDatabaseTable(dstRows)
		bh.sql2result[copyTablePrivilegesSelectSQLForTest(srcID, timestamp.Timestamp{})] = newMrsForCopyTablePrivileges(privRows)
		return bh
	}

	t.Run("copies explicit table grants to destination object", func(t *testing.T) {
		bh := newBackgroundExec(t,
			[][]interface{}{{srcID}},
			[][]interface{}{{dstID}},
			[][]interface{}{
				{int64(3001), "reader", int64(PrivilegeTypeSelect), "select", "d.t", "true"},
				{int64(3002), "writer", int64(PrivilegeTypeInsert), "insert", "t", "false"},
			},
		)

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.NoError(t, err)

		inserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_role_privs")
		require.Len(t, inserts, 2)
		require.Contains(t, inserts[0], `values (3001,'reader',"table",10002,30,"select","d.t",2001,`)
		require.Contains(t, inserts[0], ",true);")
		require.Contains(t, inserts[1], `values (3002,'writer',"table",10002,31,"insert","t",2001,`)
		require.Contains(t, inserts[1], ",false);")
	})

	t.Run("does nothing when source table has no explicit table grants", func(t *testing.T) {
		bh := newBackgroundExec(t, [][]interface{}{{srcID}}, [][]interface{}{{dstID}}, nil)

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.NoError(t, err)

		require.Empty(t, filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_role_privs"))
	})

	t.Run("uses context user id when session tenant is absent", func(t *testing.T) {
		ctxWithUser := context.WithValue(ctx, defines.UserIDKey{}, uint32(2003))
		bh := newBackgroundExec(t,
			[][]interface{}{{srcID}},
			[][]interface{}{{dstID}},
			[][]interface{}{{int64(3001), "reader", int64(PrivilegeTypeSelect), "select", "d.t", "true"}},
		)

		err := copyTablePrivileges(ctxWithUser, &Session{}, bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.NoError(t, err)

		inserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_role_privs")
		require.Len(t, inserts, 1)
		require.Contains(t, inserts[0], `values (3001,'reader',"table",10002,30,"select","d.t",2003,`)
	})

	t.Run("returns error when source table cannot be resolved", func(t *testing.T) {
		bh := newBackgroundExec(t, nil, [][]interface{}{{dstID}}, nil)

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.Error(t, err)
		require.Contains(t, err.Error(), `there is no table "src_tbl" in database "src_db"`)
	})

	t.Run("returns error when destination table cannot be resolved", func(t *testing.T) {
		bh := newBackgroundExec(t, [][]interface{}{{srcID}}, nil, nil)

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.Error(t, err)
		require.Contains(t, err.Error(), `there is no table "dst_tbl" in database "dst_db"`)
	})

	t.Run("returns source lookup exec error", func(t *testing.T) {
		bh := newBackgroundExec(t, [][]interface{}{{srcID}}, [][]interface{}{{dstID}}, nil)
		srcSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "src_db", "src_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2err[srcSQL] = fmt.Errorf("source lookup failed")

		err = copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "source lookup failed")
	})

	t.Run("returns privilege query exec error", func(t *testing.T) {
		bh := newBackgroundExec(t, [][]interface{}{{srcID}}, [][]interface{}{{dstID}}, nil)
		bh.sql2err[copyTablePrivilegesSelectSQLForTest(srcID, timestamp.Timestamp{})] = fmt.Errorf("privilege lookup failed")

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "privilege lookup failed")
	})

	t.Run("returns privilege result set type error", func(t *testing.T) {
		bh := newBackgroundExec(t, [][]interface{}{{srcID}}, [][]interface{}{{dstID}}, nil)
		bh.sql2result[copyTablePrivilegesSelectSQLForTest(srcID, timestamp.Timestamp{})] = nil

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "it is not the type of result set")
	})

	t.Run("rejects invalid with grant option values", func(t *testing.T) {
		bh := newBackgroundExec(t,
			[][]interface{}{{srcID}},
			[][]interface{}{{dstID}},
			[][]interface{}{{int64(3001), "reader", int64(PrivilegeTypeSelect), "select", "d.t", "not-bool"}},
		)

		err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
		require.Error(t, err)
		require.Contains(t, err.Error(), `invalid with_grant_option value "not-bool"`)
	})

	t.Run("returns field read errors from privilege rows", func(t *testing.T) {
		cases := []struct {
			name string
			row  []interface{}
		}{
			{
				name: "role id",
				row:  []interface{}{struct{}{}, "reader", int64(PrivilegeTypeSelect), "select", "d.t", "true"},
			},
			{
				name: "role name",
				row:  []interface{}{int64(3001), struct{}{}, int64(PrivilegeTypeSelect), "select", "d.t", "true"},
			},
			{
				name: "privilege id",
				row:  []interface{}{int64(3001), "reader", struct{}{}, "select", "d.t", "true"},
			},
			{
				name: "privilege name",
				row:  []interface{}{int64(3001), "reader", int64(PrivilegeTypeSelect), struct{}{}, "d.t", "true"},
			},
			{
				name: "privilege level",
				row:  []interface{}{int64(3001), "reader", int64(PrivilegeTypeSelect), "select", struct{}{}, "true"},
			},
			{
				name: "with grant option",
				row:  []interface{}{int64(3001), "reader", int64(PrivilegeTypeSelect), "select", "d.t", struct{}{}},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				bh := newBackgroundExec(t, [][]interface{}{{srcID}}, [][]interface{}{{dstID}}, [][]interface{}{tc.row})

				err := copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", 1001, 1001, timestamp.Timestamp{})
				require.Error(t, err)
			})
		}
	})

	for _, snapshotTS := range []timestamp.Timestamp{{PhysicalTime: 123456}, {PhysicalTime: 123456, LogicalTime: 7}} {
		t.Run("reads source table and grants from snapshot source account/"+snapshotTS.DebugString(), func(t *testing.T) {
			const (
				sourceAccount = uint32(1002)
				targetAccount = uint32(1001)
			)
			bh := &cloneSnapshotReadExecForTest{backgroundExecTest: &backgroundExecTest{}}
			bh.init()
			bh.beforeExec = func(sql string) {
				if strings.Contains(sql, "'src_db'") || strings.Contains(sql, "from mo_catalog.mo_role_privs") {
					requireCatalogSnapshotSQL(t, sql, snapshotTS)
				} else {
					requireCatalogSnapshotSQL(t, sql, timestamp.Timestamp{})
				}
			}

			srcSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "src_db", "src_tbl", sourceAccount, snapshotTS)
			require.NoError(t, err)
			liveSrcSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "src_db", "src_tbl", sourceAccount, timestamp.Timestamp{})
			require.NoError(t, err)
			dstSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", targetAccount, timestamp.Timestamp{})
			require.NoError(t, err)

			bh.sql2result[srcSQL] = newMrsForCheckDatabaseTable([][]interface{}{{srcID}})
			bh.sql2result[liveSrcSQL] = newMrsForCheckDatabaseTable([][]interface{}{{int64(99999)}})
			bh.sql2result[dstSQL] = newMrsForCheckDatabaseTable([][]interface{}{{dstID}})
			bh.sql2result[copyTablePrivilegesSelectSQLForTest(srcID, snapshotTS)] = newMrsForCopyTablePrivileges(
				[][]interface{}{{int64(3001), "reader", int64(PrivilegeTypeSelect), "select", "d.t", "true"}},
			)

			err = copyTablePrivileges(ctx, newSession(), bh, "src_db", "src_tbl", "dst_db", "dst_tbl", sourceAccount, targetAccount, snapshotTS)
			require.NoError(t, err)

			require.Contains(t, bh.executedSQLs, srcSQL)
			require.NotContains(t, bh.executedSQLs, liveSrcSQL)
			require.Contains(t, bh.executedSQLs, copyTablePrivilegesSelectSQLForTest(srcID, snapshotTS))
			inserts := filterExecutedSQLsForTest(bh.executedSQLs, "insert into mo_catalog.mo_role_privs")
			require.Len(t, inserts, 1)
			require.Contains(t, inserts[0], `values (3001,'reader',"table",10002,30,"select","d.t",2001,`)
		})
	}
}

func TestCloneTargetTableExists(t *testing.T) {
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(1001))

	t.Run("returns true when target table exists", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2result[checkSQL] = newMrsForCheckDatabaseTable([][]interface{}{{int64(10002)}})

		exists, err := cloneTargetTableExists(ctx, bh, "dst_db", "dst_tbl", 1001)
		require.NoError(t, err)
		require.True(t, exists)
	})

	t.Run("returns false when target table does not exist", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2result[checkSQL] = newMrsForCheckDatabaseTable(nil)

		exists, err := cloneTargetTableExists(ctx, bh, "dst_db", "dst_tbl", 1001)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("returns catalog lookup error", func(t *testing.T) {
		bh := newBackgroundExecTest()
		checkSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2err[checkSQL] = fmt.Errorf("catalog lookup failed")

		exists, err := cloneTargetTableExists(ctx, bh, "dst_db", "dst_tbl", 1001)
		require.Error(t, err)
		require.Contains(t, err.Error(), "catalog lookup failed")
		require.False(t, exists)
	})
}

func copyTablePrivilegesSelectSQLForTest(srcObjID int64, snapshotTS timestamp.Timestamp) string {
	snapshotSpec := ""
	if !snapshotTS.IsEmpty() {
		if snapshotTS.LogicalTime == 0 {
			snapshotSpec = fmt.Sprintf(" {MO_TS = %d}", snapshotTS.PhysicalTime)
		} else {
			snapshotSpec = fmt.Sprintf(" {MO_TS = '%s'}", snapshotTS.DebugString())
		}
	}
	return fmt.Sprintf(
		`select role_id, role_name, privilege_id, privilege_name, privilege_level, with_grant_option
		 from mo_catalog.mo_role_privs%s
		 where obj_type = "%s" and obj_id = %d
		 order by role_id, privilege_id, privilege_level;`,
		snapshotSpec, objectTypeTable.String(), srcObjID,
	)
}

func newMrsForCopyTablePrivileges(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	for _, name := range []string{"role_id", "role_name", "privilege_id", "privilege_name", "privilege_level", "with_grant_option"} {
		col := &MysqlColumn{}
		col.SetName(name)
		if name == "role_id" || name == "privilege_id" {
			col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		} else {
			col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		}
		mrs.AddColumn(col)
	}

	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func filterExecutedSQLsForTest(sqls []string, prefix string) []string {
	var result []string
	for _, sql := range sqls {
		if strings.HasPrefix(sql, prefix) {
			result = append(result, sql)
		}
	}
	return result
}

func TestRecreatedAccountUsesCallerTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newSes(ctrl)
	defer ses.Close()
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	laterFailure := errors.New("stop after account row insertion")
	duplicate := moerr.NewDuplicateEntry(ctx, "recreated", "account_name")
	for _, tc := range []struct {
		name       string
		recreating bool
		exists     bool
		lockErr    error
		insertErr  error
		wantErr    error
		expected   []string
	}{
		{"standalone if not exists", false, true, nil, nil, nil, []string{"begin;", "lock", "use mo_catalog;", "check", "commit;"}},
		{"restore and no competing account", true, false, nil, nil, laterFailure, []string{"lock", "use mo_catalog;", "check", "insert", "check", "setup"}},
		{"restore and name taken", true, true, nil, nil, moerr.NewTxnNeedRetry(ctx), []string{"lock", "use mo_catalog;", "check"}},
		{"restore and name taken after optimistic read", true, false, nil, duplicate, moerr.NewTxnNeedRetry(ctx), []string{"lock", "use mo_catalog;", "check", "insert"}},
		{"restore and lock failure", true, false, laterFailure, nil, laterFailure, []string{"lock"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := mock_frontend.NewMockBackgroundExec(ctrl)
			lock, err := getSqlForLockMoAccountNameFormat(ctx, "recreated")
			require.NoError(t, err)
			check, err := getSqlForCheckTenant(ctx, "recreated")
			require.NoError(t, err)
			var executed []string
			var inserted bool
			backend.EXPECT().ClearExecResultSet().AnyTimes()
			backend.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, statement string) error {
				switch {
				case statement == lock:
					executed = append(executed, "lock")
					return tc.lockErr
				case statement == check:
					executed = append(executed, "check")
				case strings.HasPrefix(statement, "insert into mo_catalog.mo_account("):
					executed = append(executed, "insert")
					inserted = true
					return tc.insertErr
				case statement == createMoIndexesSql:
					executed = append(executed, "setup")
					return laterFailure
				default:
					executed = append(executed, statement)
				}
				return nil
			}).AnyTimes()
			backend.EXPECT().GetExecResultSet().DoAndReturn(func() []any {
				result := &MysqlResultSet{Columns: make([]Column, 1)}
				if tc.exists || inserted {
					result.Data = [][]any{{int64(15)}}
				}
				return []any{result}
			}).AnyTimes()
			err = initGeneralTenant(ctx, backend, ses, &createAccount{
				Name: "recreated", IfNotExists: true, AdminName: "root",
				IdentTyp: tree.AccountIdentifiedByPassword, IdentStr: "password",
			}, tc.recreating)
			if moerr.IsMoErrCode(tc.wantErr, moerr.ErrTxnNeedRetry) {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "got %v", err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
			require.Equal(t, tc.expected, executed)
		})
	}
}
