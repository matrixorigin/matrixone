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
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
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
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestOwnerQueriesScopePhysicalNamesToTenant(t *testing.T) {
	require.Equal(t, `select owner from mo_catalog.mo_database where account_id = 37 and datname = 'MixedDb';`,
		getSqlForGetOwnerOfDatabase(37, "MixedDb"))
	require.Equal(t, `select owner from mo_catalog.mo_tables where account_id = 37 and reldatabase = 'MixedDb' and relname = 'MixedTable';`,
		getSqlForGetOwnerOfTable(37, "MixedDb", "MixedTable"))
}

func TestUserDefinedFunctionArgumentTypes(t *testing.T) {
	for _, test := range []struct {
		name  string
		types []string
		want  string
	}{
		{name: "no arguments", want: ""},
		{name: "one argument", types: []string{"int"}, want: `["int"]`},
		{name: "overload signature", types: []string{"varchar", "decimal(10,2)"}, want: `["varchar", "decimal(10,2)"]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := userDefinedFunctionArgumentTypes(test.types)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}

	got, err := userDefinedFunctionArgumentTypesFromJSON(`[{"name":"arg","type":"int"}]`)
	require.NoError(t, err)
	require.Equal(t, `["int"]`, got)
	got, err = userDefinedFunctionArgumentTypesFromJSON(`[]`)
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = userDefinedFunctionArgumentTypesFromJSON(`[{"name":"left","type":"int"},{"name":"right","type":"int"}]`)
	require.NoError(t, err)
	require.Equal(t, `["int", "int"]`, got)
	_, err = userDefinedFunctionArgumentTypesFromJSON(`not json`)
	require.Error(t, err)

	wideTypes := make([]string, 105)
	for i := range wideTypes {
		wideTypes[i] = "decimal(10,0)"
	}
	wideSignature, err := userDefinedFunctionArgumentTypes(wideTypes)
	require.NoError(t, err)
	require.Greater(t, len(wideSignature), 1024)
	require.LessOrEqual(t, len(wideSignature), types.MaxStringSize)

	maxSignature, err := userDefinedFunctionArgumentTypes([]string{strings.Repeat("x", types.MaxStringSize-4)})
	require.NoError(t, err)
	require.Len(t, maxSignature, types.MaxStringSize)

	_, err = userDefinedFunctionArgumentTypes([]string{strings.Repeat("x", types.MaxStringSize)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "catalog limit")
}

func TestUserDefinedFunctionCatalogSignatureWidth(t *testing.T) {
	require.Contains(t, MoCatalogMoUserDefinedFunctionDDL,
		fmt.Sprintf("arg_types varchar(%d)", types.MaxStringSize))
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
			{"sys:internal:moadmin", "{account sys:internal:moadmin -- 0:0:0}", false},
			// a ?k:v connection-attribute suffix is stripped from the user string
			{"sys:internal:moadmin?k:v", "{account sys:internal:moadmin -- 0:0:0}", false},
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

	snapshotSQL, err := getSqlForCheckViewMetaWithSnapshot(ctx, dbName, viewName, timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 7})
	require.NoError(t, err)
	require.Contains(t, snapshotSQL, "MO_TS = '123-7'")
	require.Contains(t, snapshotSQL, "relname = "+escapeSQLString(viewName))
	require.Contains(t, snapshotSQL, "reldatabase = "+escapeSQLString(dbName))

	queries := append(make([]string, 0, 9), checkSQL, metaSQL, snapshotSQL)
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
		sql, _ = getSqlForRoleIdOfRole(context.TODO(), "r")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(roleIdOfRoleFormat, "r"))
		sql, _ = getSqlForRoleOfUser(context.TODO(), 0, "r")
		convey.So(sql, convey.ShouldEqual, fmt.Sprintf(getRoleOfUserFormat, 0, "r"))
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

		ses := newSes(nil, ctrl)
		ses.tenant = tenant
		originalAcquire := acquireAccountLifecycleSharedGates
		acquireAccountLifecycleSharedGates = func(
			context.Context,
			*Session,
			BackgroundExec,
			...accountLifecycleGate,
		) error {
			return nil
		}
		defer func() { acquireAccountLifecycleSharedGates = originalAcquire }()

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
		protocolQuery := false
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
			protocolQuery = sql == "SELECT mo_ctl('cn', 'GetProtocolVersion', '')"
			return nil
		}).AnyTimes()
		bh.EXPECT().ClearExecResultSet().Return().AnyTimes()
		msr := newMrsForCheckTenant([][]interface{}{{1, "test"}})
		// This success-path fixture represents a cluster at the current protocol.
		protocolResult := newMrsForCheckTenant([][]interface{}{{fmt.Sprintf(`{"result":"cn-a:%d"}`, defines.MORPCLatestVersion)}})
		bh.EXPECT().GetExecResultSet().DoAndReturn(func() []interface{} {
			if protocolQuery {
				return []interface{}{protocolResult}
			}
			return []interface{}{msr}
		}).AnyTimes()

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

func TestMoRoleGrantHasGranteeLookupIndex(t *testing.T) {
	require.Contains(t, MoCatalogMoRoleGrantDDL,
		"key idx_mo_role_grant_grantee_id(grantee_id)")
}

func TestCreateTenantInformationSchemaRequiresCurrentProtocol(t *testing.T) {
	probeErr := errors.New("capability RPC unavailable")
	for _, tc := range []struct {
		name, response string
		execErr        error
		cancel         bool
		wantError      bool
	}{
		{name: "all ready", response: `{"result":"cn-a:126,cn-b:126"}`},
		{name: "old COLUMNS peer", response: `{"result":"cn-a:126,cn-b:108"}`, wantError: true},
		{name: "old TABLES peer", response: `{"result":"cn-a:126,cn-b:109"}`, wantError: true},
		{name: "old VIEWS peer", response: `{"result":"cn-a:126,cn-b:125"}`, wantError: true},
		{name: "missing response", wantError: true},
		{name: "invalid response", response: "not JSON", wantError: true},
		{name: "RPC failure", execErr: probeErr, wantError: true},
		{name: "caller cancellation", cancel: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx = defines.AttachAccount(ctx, 42, 1, 2)
			if tc.cancel {
				cancel()
			}
			bh := mock_frontend.NewMockBackgroundExec(gomock.NewController(t))
			bh.EXPECT().ClearExecResultSet().AnyTimes()
			var rows [][]interface{}
			if tc.response != "" {
				rows = [][]interface{}{{tc.response}}
			}
			bh.EXPECT().GetExecResultSet().Return([]interface{}{newMrsForCheckTenant(rows)}).AnyTimes()
			var executed []string
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(execCtx context.Context, sql string) error {
				executed = append(executed, sql)
				require.Equal(t, ctx.Done(), execCtx.Done())
				accountID, err := defines.GetAccountId(execCtx)
				require.NoError(t, err)
				if sql == "SELECT mo_ctl('cn', 'GetProtocolVersion', '')" {
					require.Equal(t, uint32(catalog.System_Account), accountID)
					require.Equal(t, uint32(catalog.System_User), defines.GetUserId(execCtx))
					require.Equal(t, uint32(catalog.System_Role), defines.GetRoleId(execCtx))
					if ctx.Err() != nil {
						return ctx.Err()
					}
					return tc.execErr
				}
				require.Equal(t, uint32(42), accountID)
				require.Equal(t, uint32(1), defines.GetUserId(execCtx))
				require.Equal(t, uint32(2), defines.GetRoleId(execCtx))
				return nil
			}).AnyTimes()
			err := createTablesInInformationSchemaOfGeneralTenant(ctx, bh)
			if tc.wantError {
				require.Error(t, err)
				require.Equal(t, []string{"SELECT mo_ctl('cn', 'GetProtocolVersion', '')"}, executed,
					"failed capability discovery must not install predecessor views")
				if tc.execErr != nil {
					require.ErrorIs(t, err, tc.execErr)
				}
				if tc.cancel {
					require.ErrorIs(t, err, context.Canceled)
				}
				return
			}
			require.NoError(t, err)
			for _, ddl := range []string{sysview.InformationSchemaColumnsDDL, sysview.InformationSchemaTablesCurrentDDL,
				sysview.InformationSchemaSchemataDDL, sysview.InformationSchemaViewsDDL} {
				require.Contains(t, executed, ddl)
			}
			require.NotContains(t, executed, sysview.InformationSchemaViewsLegacyDDL)
		})
	}
}

// TestCreateTablesInformationSchemaPublishesDeclaredMetadataUnconditionally
// pins the account-creation publication contract of the declared catalog
// metadata: the corrected COLUMNS identity (declared ENUM/SET label
// character metadata with SQL NULL numeric classification and the unbounded
// generated expression) and the prefix-aware STATISTICS identity publish
// whenever account creation succeeds. Account creation installs the complete
// current definition set or aborts, so no peer answer or deferral can leave a
// fresh account with pre-correction metadata, and a predecessor identity is
// never authored.
func TestCreateTablesInformationSchemaPublishesDeclaredMetadataUnconditionally(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx = defines.AttachAccount(ctx, 42, 1, 2)
	bh := mock_frontend.NewMockBackgroundExec(gomock.NewController(t))
	bh.EXPECT().ClearExecResultSet().AnyTimes()
	bh.EXPECT().GetExecResultSet().Return([]interface{}{
		newMrsForCheckTenant([][]interface{}{{`{"result":"cn-a:126,cn-b:126"}`}}),
	}).AnyTimes()
	var executed []string
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, sql string) error {
			executed = append(executed, sql)
			return nil
		}).AnyTimes()

	require.NoError(t, createTablesInInformationSchemaOfGeneralTenant(ctx, bh))
	require.Contains(t, executed, sysview.InformationSchemaColumnsDDL)
	require.Contains(t, executed, sysview.InformationSchemaStatisticsIndexOrderDDL)
	// A fresh publication never installs the predecessor templates; they are
	// recognized only for reading state older binaries persisted (historical
	// snapshots), never authored here.
	require.NotContains(t, executed, sysview.InformationSchemaColumnsV100DDL())
	require.NotContains(t, executed, sysview.InformationSchemaColumnsV110DDL())
	require.NotContains(t, executed, sysview.InformationSchemaStatisticsDDL)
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
		ctx = defines.AttachAccountId(ctx, sysAccountID)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().ClearExecResultSet().AnyTimes()
		bh.EXPECT().Close().Return().AnyTimes()
		var executed []string
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, sql string) error {
				executed = append(executed, sql)
				return nil
			},
		).AnyTimes()
		rs := mock_frontend.NewMockExecResult(ctrl)
		rs.EXPECT().GetRowCount().Return(uint64(0)).AnyTimes()
		bh.EXPECT().GetExecResultSet().Return([]interface{}{rs}).AnyTimes()

		oldNewBackgroundExec := NewBackgroundExec
		defer func() { NewBackgroundExec = oldNewBackgroundExec }()
		var forcedPessimisticRC bool
		NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
			forcedPessimisticRC = len(opts) == 1 && opts[0] != nil && opts[0].forcePessimisticRC
			return bh
		}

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
					Oid:          uint32(defines.MYSQL_TYPE_LONG),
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
		convey.So(forcedPessimisticRC, convey.ShouldBeTrue)
		convey.So(executed, convey.ShouldContain, "begin;")
		convey.So(executed, convey.ShouldContain,
			"select dat_id from mo_catalog.mo_database where datname = 'db' and account_id = 0 for update;")
		convey.So(executed, convey.ShouldContain, "rollback;")
	})
}

func TestSQLUdfCatalogPowerBody(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newSes(nil, ctrl)
	t.Cleanup(ses.Close)
	bh := &backgroundExecTest{}
	bh.init()
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer stub.Reset()

	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	const db = "testdb"
	const name = "tested"
	const modified = "2026-11-26 12:00:00"
	compiler := &TxnCompilerContext{dbName: db, execCtx: &ExecCtx{ses: ses, reqCtx: ctx}}
	_, lookup := udfCatalogLookup(ctx, nil, name, db)
	bh.sql2result["select active_revision, namespace_version, security_type from mo_catalog.mo_user_defined_function where function_id = 42;"] = resolveUdfCatalogResult(
		[]string{"active_revision", "namespace_version", "security_type"}, []interface{}{int64(0), int64(0), "DEFINER"},
	)
	for _, tc := range []struct {
		name, body, sqlMode string
		power               bool
	}{
		{"addab", "$1 + $2", "", false},
		{"nested function", "other_fn($1)", "", false},
		{"nested function receives POW", "other_fn(pow($1,0.5))", "", true},
		{"scalar", "pow($1,0.5)", "", true},
		{"query with uppercase call", "SELECT POWER($1,0.5)", "", true},
		{"query contains power in subquery", "select (select PoW($1,0.5))", "", true},
		{"first query owns call", "select PoW($1,0.5); select 0", "", true},
		{"trailing statement is unused", "select $1; select PoW($1,0.5)", "", false},
		{"first nonempty query owns call", "; /* comment */ ; select PoW($1,0.5); select 0", "", true},
		{"first nonempty set query owns call", "; (select 1 where 1=0) union all select PoW($1,0.5);", "", true},
		{"trailing query after first nonempty query is unused", "; select $1; select PoW($1,0.5)", "", false},
		{"CAST and CASE", "cast(case when $2 then power($1,0.5) else 0 end as double)", "", true},
		{"CTE name with parenthesized columns", "with power(x) as (select $1) select x from power", "", false},
		{"ordinary comment", "/* POWER($1,0.5) */ $1", "", false},
		{"executable comment", "/*! POWER($1,0.5) */", "", true},
		{"string literal", "'escaped ''POWER($1,0.5)'''", "", false},
		{"identifier named POW", "select `POW` from t", "", false},
		{"ANSI quoted table and real call", `SELECT POWER($1,0.5) FROM "app"."table"`, "ANSI_QUOTES", true},
		{"ANSI qualified column", `SELECT "a"."POWER" FROM "app"."table" AS "a"`, "ANSI_QUOTES", false},
		{"double quoted string", `SELECT "POWER($1,0.5)"`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := encodeSQLUdfDefinitionBody(tc.body, tc.sqlMode)
			if tc.power {
				require.Equal(t, function.EncodeSQLUdfBody(tc.body), raw)
			} else {
				require.Equal(t, tc.body, raw, "unrelated SQL body must be unchanged in the catalog")
			}
			for _, record := range []struct {
				raw    string
				legacy bool
			}{
				{tc.body, true}, // Unmarked catalog records include the released writer.
				{raw, !tc.power},
			} {
				bh.sql2result[lookup] = resolveUdfCatalogResult(
					[]string{"function_id", "args", "body", "language", "rettype", "db", "modified_time", "sql_mode"},
					[]interface{}{int64(42), "[]", record.raw, "sql", "double", db, modified, tc.sqlMode},
				)
				bh.sql2result[catalogSQLOf(t, compiler, name, db)] = routineCatalogReadResult(catalogTestRoutine{
					id: 42, args: "[]", body: record.raw, language: "sql", rettype: "double", db: db, modified: modified, sqlMode: tc.sqlMode,
				})
				udf, err := compiler.ResolveUdf(name, nil)
				require.NoError(t, err)
				require.NotNil(t, udf)
				require.Equal(t, tc.body, udf.Body)
				require.Equal(t, record.legacy, udf.LegacyPower)
			}
		})
	}
}

func TestSQLUdfPowerMarkerMatchesANSIParser(t *testing.T) {
	const mode = "ANSI_QUOTES"
	for _, sql := range []string{
		`SELECT "POWER"($1,0.5)`,
		`SELECT "app"."POWER"($1,0.5)`,
		`SELECT app.POWER($1,0.5)`,
	} {
		stmt, err := mysqlparser.ParseOneWithSQLMode(t.Context(), sql, 1, mode)
		if stmt != nil {
			stmt.Free()
		}
		require.Error(t, err, "%s", sql)
		require.Equal(t, sql, encodeSQLUdfDefinitionBody(sql, mode))
	}

	const sql = `SELECT POWER($1,0.5) FROM "app"."table"`
	stmt, err := mysqlparser.ParseOneWithSQLMode(t.Context(), sql, 1, mode)
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, function.EncodeSQLUdfBody(sql), encodeSQLUdfDefinitionBody(sql, mode))
}

func TestHandleGrantPrivilegeForcesPessimisticRC(t *testing.T) {
	ctrl := gomock.NewController(t)
	bh := &backgroundExecTest{}
	bh.init()
	oldNewBackgroundExec := NewBackgroundExec
	defer func() { NewBackgroundExec = oldNewBackgroundExec }()
	forcedPessimisticRC := false
	NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
		forcedPessimisticRC = len(opts) == 1 && opts[0] != nil && opts[0].forcePessimisticRC
		return bh
	}
	ses := newSes(nil, ctrl)
	stmt := &tree.GrantPrivilege{
		ObjType: tree.OBJECT_TYPE_ACCOUNT,
		Level:   &tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
	}

	require.NoError(t, handleGrantPrivilege(ses, &ExecCtx{reqCtx: context.Background()}, stmt))
	require.True(t, forcedPessimisticRC)
	require.Equal(t, []string{"begin;", "commit;"}, bh.executedSQLs)
}

func Test_initUser(t *testing.T) {
	convey.Convey("init user", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		ses := newSes(nil, ctrl)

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
		account := mock_frontend.NewMockExecResult(ctrl)
		account.EXPECT().GetRowCount().Return(uint64(1))
		gomock.InOrder(
			bh.EXPECT().GetExecResultSet().Return([]interface{}{account}),
			bh.EXPECT().GetExecResultSet().Return([]interface{}{rs}).AnyTimes(),
		)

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
		ses := newSes(nil, ctrl)
		defer ses.Close()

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
		{stmt: &tree.RefreshMaterializedView{}},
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
		{stmt: &tree.ExplainAnalyze{}},
		{stmt: &tree.ExplainStmt{}},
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
		ses := newSes(priv, ctrl)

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("sys account all can create account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          "mocadmin",
			DefaultRole:   "mocadmin_role",
			TenantID:      sysAccountID,
			UserID:        2,
			DefaultRoleID: 2,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{2, false},
			}),
			getSqlForCheckUserGrantForAuthorization(2, 2): newMrsForCheckUserGrant([][]interface{}{
				{2, 2, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStarWithSysScope(2, PrivilegeTypeCreateAccount, true): newMrsForCheckRoleHasPrivilege([][]interface{}{
				{PrivilegeTypeAccountAll, false},
			}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("sys account all can alter account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.AlterAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          "mocadmin",
			DefaultRole:   "mocadmin_role",
			TenantID:      sysAccountID,
			UserID:        2,
			DefaultRoleID: 2,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{2, false},
			}),
			getSqlForCheckUserGrantForAuthorization(2, 2): newMrsForCheckUserGrant([][]interface{}{
				{2, 2, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStarWithSysScope(2, PrivilegeTypeAlterAccount, true): newMrsForCheckRoleHasPrivilege([][]interface{}{
				{PrivilegeTypeAccountAll, false},
			}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("non sys account all cannot create account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        "acc1",
			User:          "admin",
			DefaultRole:   accountAdminRoleName,
			TenantID:      1001,
			UserID:        2,
			DefaultRoleID: accountAdminRoleID,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{accountAdminRoleID, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStar(int64(accountAdminRoleID), PrivilegeTypeCreateAccount): newMrsForCheckRoleHasPrivilege([][]interface{}{}),
			getSqlForInheritedRoleIdOfRoleId(int64(accountAdminRoleID)):                                     newMrsForInheritedRoleIdOfRoleId([][]interface{}{}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("non sys account all cannot alter account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.AlterAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        "acc1",
			User:          "admin",
			DefaultRole:   accountAdminRoleName,
			TenantID:      1001,
			UserID:        2,
			DefaultRoleID: accountAdminRoleID,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{accountAdminRoleID, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStar(int64(accountAdminRoleID), PrivilegeTypeAlterAccount): newMrsForCheckRoleHasPrivilege([][]interface{}{}),
			getSqlForInheritedRoleIdOfRoleId(int64(accountAdminRoleID)):                                    newMrsForInheritedRoleIdOfRoleId([][]interface{}{}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("non sys account all cannot drop account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        "acc1",
			User:          "admin",
			DefaultRole:   accountAdminRoleName,
			TenantID:      1001,
			UserID:        2,
			DefaultRoleID: accountAdminRoleID,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{accountAdminRoleID, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStar(int64(accountAdminRoleID), PrivilegeTypeDropAccount): newMrsForCheckRoleHasPrivilege([][]interface{}{}),
			getSqlForInheritedRoleIdOfRoleId(int64(accountAdminRoleID)):                                   newMrsForInheritedRoleIdOfRoleId([][]interface{}{}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("sys account all can drop account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          "mocadmin",
			DefaultRole:   "mocadmin_role",
			TenantID:      sysAccountID,
			UserID:        2,
			DefaultRoleID: 2,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{2, false},
			}),
			getSqlForCheckUserGrantForAuthorization(2, 2): newMrsForCheckUserGrant([][]interface{}{
				{2, 2, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStarWithSysScope(2, PrivilegeTypeDropAccount, true): newMrsForCheckRoleHasPrivilege([][]interface{}{
				{PrivilegeTypeAccountAll, false},
			}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("sys account all can upgrade account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.UpgradeStatement{
			Target: &tree.Target{AccountName: "acc1"},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          "mocadmin",
			DefaultRole:   "mocadmin_role",
			TenantID:      sysAccountID,
			UserID:        2,
			DefaultRoleID: 2,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{2, false},
			}),
			getSqlForCheckUserGrantForAuthorization(2, 2): newMrsForCheckUserGrant([][]interface{}{
				{2, 2, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStarWithSysScope(2, PrivilegeTypeUpgradeAccount, true): newMrsForCheckRoleHasPrivilege([][]interface{}{
				{PrivilegeTypeAccountAll, false},
			}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("sys account all cannot upgrade all accounts", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.UpgradeStatement{
			Target: &tree.Target{IsALLAccount: true},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        sysAccountName,
			User:          "mocadmin",
			DefaultRole:   "mocadmin_role",
			TenantID:      sysAccountID,
			UserID:        2,
			DefaultRoleID: 2,
		})

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("non sys account all cannot upgrade account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.UpgradeStatement{
			Target: &tree.Target{AccountName: "acc1"},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        "acc1",
			User:          "admin",
			DefaultRole:   accountAdminRoleName,
			TenantID:      1001,
			UserID:        2,
			DefaultRoleID: accountAdminRoleID,
		})

		sql2result := map[string]ExecResult{
			getSqlForRoleIdOfUserId(2): newMrsForRoleIdOfUserId([][]interface{}{
				{accountAdminRoleID, false},
			}),
			getSqlForCheckRoleHasAccountLevelForStar(int64(accountAdminRoleID), PrivilegeTypeUpgradeAccount): newMrsForCheckRoleHasPrivilege([][]interface{}{}),
			getSqlForInheritedRoleIdOfRoleId(int64(accountAdminRoleID)):                                      newMrsForInheritedRoleIdOfRoleId([][]interface{}{}),
		}

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("create/drop/alter account fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateAccount{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineCreateUser(t *testing.T) {
	convey.Convey("create user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateUser{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//without privilege create user, all
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{
			{0, true},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("create user succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateUser{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create user, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege create user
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("create user fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateUser{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create user, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege create user, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege create user, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineDropUser(t *testing.T) {
	convey.Convey("drop/alter user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropUser{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege drop user
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		//without privilege all
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("drop/alter user succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropUser{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop user, all, account/user ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege drop user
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("drop/alter user fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropUser{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop user, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege drop user, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege drop user, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineCreateRole(t *testing.T) {
	convey.Convey("create role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege create role
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("create role succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create role, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege create role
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("create role fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create role, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege create role, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege create role, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineDropRole(t *testing.T) {
	convey.Convey("drop/alter role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege drop role
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("drop/alter role succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege drop role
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("drop/alter role fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineGrantRole(t *testing.T) {
	convey.Convey("grant role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.GrantRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant role succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.GrantRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant role succ 3 (mo_role_grant + with_grant_option)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		roleNames := []string{
			"r1",
			"r2",
			"r3",
		}

		g := &tree.Grant{
			Typ: tree.GrantTypeRole,
		}
		gr := &g.GrantRole
		for _, name := range roleNames {
			gr.Roles = append(gr.Roles, &tree.Role{UserName: name})
		}
		priv := determinePrivilegeSetOfStatement(g)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 5, 6, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege manage grants, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege manage grants
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		rowsOfMoRolePrivs[3][0] = [][]interface{}{}
		rowsOfMoRolePrivs[3][1] = [][]interface{}{}

		rowsOfMoRolePrivs[4][0] = [][]interface{}{}
		rowsOfMoRolePrivs[4][1] = [][]interface{}{}

		//grant role 1,5,6,7 to role 0
		roleIdsInMoRoleGrant := []int{0, 1, 5, 6, 7}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
			{5, true},
			{6, true},
			{7, true},
		}
		rowsOfMoRoleGrant[1] = [][]interface{}{}
		rowsOfMoRoleGrant[2] = [][]interface{}{}
		rowsOfMoRoleGrant[3] = [][]interface{}{}
		rowsOfMoRoleGrant[4] = [][]interface{}{}

		grantedIds := []int{0, 1, 5, 6, 7}
		granteeRows := make([][][]interface{}, len(grantedIds))
		granteeRows[0] = [][]interface{}{}
		granteeRows[1] = [][]interface{}{}
		granteeRows[2] = [][]interface{}{
			{0},
		}
		granteeRows[3] = [][]interface{}{
			{0},
		}
		granteeRows[4] = [][]interface{}{
			{0},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant,
			grantedIds, granteeRows)

		//fill mo_role
		rowsOfMoRole := make([][][]interface{}, len(roleNames))
		rowsOfMoRole[0] = [][]interface{}{
			{5},
		}
		rowsOfMoRole[1] = [][]interface{}{
			{6},
		}
		rowsOfMoRole[2] = [][]interface{}{
			{7},
		}
		makeRowsOfMoRole(sql2result, roleNames, rowsOfMoRole)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, g)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant role succ 4 (mo_user_grant + with_grant_option)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		roleNames := []string{
			"r1",
			"r2",
			"r3",
		}

		g := &tree.Grant{
			Typ: tree.GrantTypeRole,
		}
		gr := &g.GrantRole
		for _, name := range roleNames {
			gr.Roles = append(gr.Roles, &tree.Role{UserName: name})
		}
		priv := determinePrivilegeSetOfStatement(g)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
			{5, true},
			{6, true},
			{7, true},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 5, 6, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege manage grants, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege manage grants
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		rowsOfMoRolePrivs[3][0] = [][]interface{}{}
		rowsOfMoRolePrivs[3][1] = [][]interface{}{}

		rowsOfMoRolePrivs[4][0] = [][]interface{}{}
		rowsOfMoRolePrivs[4][1] = [][]interface{}{}

		//grant role 1,5,6,7 to role 0
		roleIdsInMoRoleGrant := []int{0, 1, 5, 6, 7}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		rowsOfMoRoleGrant[1] = [][]interface{}{}
		rowsOfMoRoleGrant[2] = [][]interface{}{}
		rowsOfMoRoleGrant[3] = [][]interface{}{}
		rowsOfMoRoleGrant[4] = [][]interface{}{}

		grantedIds := []int{0, 1, 5, 6, 7}
		granteeRows := make([][][]interface{}, len(grantedIds))
		granteeRows[0] = [][]interface{}{}
		granteeRows[1] = [][]interface{}{}
		granteeRows[2] = [][]interface{}{
			{0},
		}
		granteeRows[3] = [][]interface{}{
			{0},
		}
		granteeRows[4] = [][]interface{}{
			{0},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant,
			grantedIds, granteeRows)

		//fill mo_role
		rowsOfMoRole := make([][][]interface{}, len(roleNames))
		rowsOfMoRole[0] = [][]interface{}{
			{5},
		}
		rowsOfMoRole[1] = [][]interface{}{
			{6},
		}
		rowsOfMoRole[2] = [][]interface{}{
			{7},
		}
		makeRowsOfMoRole(sql2result, roleNames, rowsOfMoRole)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, g)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant role fail 1 (mo_user_grant + with_grant_option)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		roleNames := []string{
			"r1",
			"r2",
			"r3",
		}

		g := &tree.Grant{
			Typ: tree.GrantTypeRole,
		}
		gr := &g.GrantRole
		for _, name := range roleNames {
			gr.Roles = append(gr.Roles, &tree.Role{UserName: name})
		}
		priv := determinePrivilegeSetOfStatement(g)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
			{5, true},
			{6, false},
			{7, true},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 5, 6, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege manage grants, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege manage grants
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		rowsOfMoRolePrivs[3][0] = [][]interface{}{}
		rowsOfMoRolePrivs[3][1] = [][]interface{}{}

		rowsOfMoRolePrivs[4][0] = [][]interface{}{}
		rowsOfMoRolePrivs[4][1] = [][]interface{}{}

		//grant role 1,5,6,7 to role 0
		roleIdsInMoRoleGrant := []int{0, 1, 5, 6, 7}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		rowsOfMoRoleGrant[1] = [][]interface{}{}
		rowsOfMoRoleGrant[2] = [][]interface{}{}
		rowsOfMoRoleGrant[3] = [][]interface{}{}
		rowsOfMoRoleGrant[4] = [][]interface{}{}

		grantedIds := []int{0, 1, 5, 6, 7}
		granteeRows := make([][][]interface{}, len(grantedIds))
		granteeRows[0] = [][]interface{}{}
		granteeRows[1] = [][]interface{}{}
		granteeRows[2] = [][]interface{}{
			{0},
		}
		granteeRows[3] = [][]interface{}{}
		granteeRows[4] = [][]interface{}{
			{0},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant, grantedIds, granteeRows)

		//fill mo_role
		rowsOfMoRole := make([][][]interface{}, len(roleNames))
		rowsOfMoRole[0] = [][]interface{}{
			{5},
		}
		rowsOfMoRole[1] = [][]interface{}{
			{6},
		}
		rowsOfMoRole[2] = [][]interface{}{
			{7},
		}
		makeRowsOfMoRole(sql2result, roleNames, rowsOfMoRole)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, g)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant role fail 2 (mo_role_grant + with_grant_option)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		roleNames := []string{
			"r1",
			"r2",
			"r3",
		}

		g := &tree.Grant{
			Typ: tree.GrantTypeRole,
		}
		gr := &g.GrantRole
		for _, name := range roleNames {
			gr.Roles = append(gr.Roles, &tree.Role{UserName: name})
		}
		priv := determinePrivilegeSetOfStatement(g)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 5, 6, 7}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege manage grants, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege manage grants
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		rowsOfMoRolePrivs[3][0] = [][]interface{}{}
		rowsOfMoRolePrivs[3][1] = [][]interface{}{}

		rowsOfMoRolePrivs[4][0] = [][]interface{}{}
		rowsOfMoRolePrivs[4][1] = [][]interface{}{}

		//grant role 1,5,6,7 to role 0
		roleIdsInMoRoleGrant := []int{0, 1, 5, 6, 7}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
			{5, true},
			{6, false},
			{7, true},
		}
		rowsOfMoRoleGrant[1] = [][]interface{}{}
		rowsOfMoRoleGrant[2] = [][]interface{}{}
		rowsOfMoRoleGrant[3] = [][]interface{}{}
		rowsOfMoRoleGrant[4] = [][]interface{}{}

		grantedIds := []int{0, 1, 5, 6, 7}
		granteeRows := make([][][]interface{}, len(grantedIds))
		granteeRows[0] = [][]interface{}{}
		granteeRows[1] = [][]interface{}{}
		granteeRows[2] = [][]interface{}{
			{0},
		}
		granteeRows[3] = [][]interface{}{
			{0},
		}
		granteeRows[4] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant,
			grantedIds, granteeRows)

		//fill mo_role
		rowsOfMoRole := make([][][]interface{}, len(roleNames))
		rowsOfMoRole[0] = [][]interface{}{
			{5},
		}
		rowsOfMoRole[1] = [][]interface{}{
			{6},
		}
		rowsOfMoRole[2] = [][]interface{}{
			{7},
		}
		makeRowsOfMoRole(sql2result, roleNames, rowsOfMoRole)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, g)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineRevokeRole(t *testing.T) {
	convey.Convey("revoke role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.RevokeRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("revoke role succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.RevokeRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("revoke role fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.RevokeRole{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege drop role, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.SetDatabaseName("db")

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.tenant = &TenantInfo{
				Tenant:        "xxx",
				User:          "xxx",
				DefaultRole:   "xxx",
				TenantID:      1001,
				UserID:        1001,
				DefaultRoleID: 1001,
			}
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.tenant = &TenantInfo{
				Tenant:        "xxx",
				User:          "xxx",
				DefaultRole:   "xxx",
				TenantID:      1001,
				UserID:        1001,
				DefaultRoleID: 1001,
			}
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeFalse)
		}
	})

	convey.Convey("grant privilege [ObjectType: Table] global star star covers database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
				DbName: "db",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Table] database star covers same database table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "t1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Table] database star does not cover global star star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] table grant option does not cover global star star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] other database star does not cover database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
				DbName: "db1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] other database star does not cover database table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db1",
				TabName: "t1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: View] database star covers same database view", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: View] database scoped view grant succeeds on legacy table record only", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v2",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		require.NoError(t, err)
		require.True(t, ok)
	})

	convey.Convey("grant privilege [ObjectType: View] legacy table database star does not cover view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v3",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		require.NoError(t, err)
		require.False(t, ok)
	})

	convey.Convey("grant privilege [ObjectType: View] legacy table global star star does not cover view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		require.NoError(t, err)
		require.False(t, ok)
	})

	convey.Convey("grant privilege [ObjectType: View] same database view ownership covers view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: View] other view grant option does not cover view grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("grant privilege [ObjectType: Table] missing table is allowed by global grant option", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "missing_t",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Table] missing table is not authorized by an unrelated same-type grant", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "missing_t",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, objTypeScopedSql)
	})

	convey.Convey("grant privilege [ObjectType: View] global view star star covers database view", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Database] same database grant option covers create table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLE},
			},
			ObjType: tree.OBJECT_TYPE_DATABASE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "db1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("grant privilege [ObjectType: Database] other database grant option does not cover create table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLE},
			},
			ObjType: tree.OBJECT_TYPE_DATABASE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
				TabName: "db1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, otherDbScopedSql)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, unscopedSql)
	})

	convey.Convey("grant privilege [ObjectType: Database] global star star grant option covers database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_DROP_TABLE},
			},
			ObjType: tree.OBJECT_TYPE_DATABASE,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.tenant = &TenantInfo{
			Tenant:        "xxx",
			User:          "xxx",
			DefaultRole:   "xxx",
			TenantID:      1001,
			UserID:        1001,
			DefaultRoleID: 1001,
		}
		ctx := ses.GetTxnHandler().GetTxnCtx()
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldContainSubstring, globalSql)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldContainSubstring, globalStarStarSql)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, unscopedSql)
	})

	convey.Convey("grant privilege [ObjectType: Database] inherited role grant option covers database star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_DROP_TABLE},
			},
			ObjType: tree.OBJECT_TYPE_DATABASE,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, roleGrantWGOSql)
	})

	convey.Convey("grant privilege [ObjectType: Table] inherited role grant option covers database table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "t1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, roleGrantWGOSql)
	})

	convey.Convey("grant privilege [ObjectType: View] inherited role grant option covers database view", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
			},
			ObjType: tree.OBJECT_TYPE_VIEW,
			Level: &tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "db",
				TabName: "v1",
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, roleGrantWGOSql)
	})

	convey.Convey("grant privilege [ObjectType: Account] inherited role grant option does not cover account star", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_DROP_DATABASE},
			},
			ObjType: tree.OBJECT_TYPE_ACCOUNT,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
			},
		}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})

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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ctx, ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldNotContainSubstring, inheritedSql)
	})

	convey.Convey("grant privilege [ObjectType: Database] succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.tenant = &TenantInfo{
				Tenant:        "xxx",
				User:          "xxx",
				DefaultRole:   "xxx",
				TenantID:      1001,
				UserID:        1001,
				DefaultRoleID: 1001,
			}
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})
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

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Database] fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.tenant = &TenantInfo{
				Tenant:        "xxx",
				User:          "xxx",
				DefaultRole:   "xxx",
				TenantID:      1001,
				UserID:        1001,
				DefaultRoleID: 1001,
			}
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})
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

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeFalse)
		}
	})

	convey.Convey("grant privilege [ObjectType: Account] succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.tenant = &TenantInfo{
				Tenant:        "xxx",
				User:          "xxx",
				DefaultRole:   "xxx",
				TenantID:      1001,
				UserID:        1001,
				DefaultRoleID: 1001,
			}
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})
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

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
			convey.So(err, convey.ShouldBeNil)
			convey.So(ok, convey.ShouldBeTrue)
		}
	})

	convey.Convey("grant privilege [ObjectType: Account] fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.tenant = &TenantInfo{
				Tenant:        "xxx",
				User:          "xxx",
				DefaultRole:   "xxx",
				TenantID:      1001,
				UserID:        1001,
				DefaultRoleID: 1001,
			}
			ses.SetDatabaseName("db")
			//TODO: make sql2result
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(1001, 1001)] = newMrsForCheckUserGrant([][]interface{}{{int64(1001), int64(1001), false}})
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

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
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
		//	ses := newSes(priv, ctrl)

		//	ok, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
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
		// 	ses := newSes(priv, ctrl)
		// 	ses.tenant = &TenantInfo{
		// 		Tenant:        "xxx",
		// 		User:          "xxx",
		// 		DefaultRole:   "xxx",
		// 		TenantID:      1001,
		// 		UserID:        1001,
		// 		DefaultRoleID: 1001,
		// 	}

		// 	ok, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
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
		ses := newSes(priv, ctrl)
		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		tenant.DefaultRole = publicRoleName
		tenant.DefaultRoleID = publicRoleID
		ok, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)

	})

	convey.Convey("backup fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		stmt := &tree.BackupStart{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          "test_user",
			DefaultRole:   "role1",
			TenantID:      3001,
			UserID:        3,
			DefaultRoleID: 5,
		}
		ses.SetTenantInfo(tenant)

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineCreateDatabase(t *testing.T) {
	convey.Convey("create database succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//without privilege create database, all
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{
			{0, true},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("create database succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create database, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege create database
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("create database fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create database, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege create database, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege create database, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func TestCreateDatabaseOwnerRoleFollowsActiveInheritedRoleRoot(t *testing.T) {
	convey.Convey("create database owner role follows active inherited role root", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(5))
	})
}

func Test_determineDropDatabase(t *testing.T) {
	convey.Convey("drop/alter database succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege drop database
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		//without privilege all
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("drop/alter database succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop database, all, account/user ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege drop database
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("drop/alter database fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropDatabase{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop database, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege drop database, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege drop database, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)
		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineShowDatabase(t *testing.T) {
	convey.Convey("show database succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowDatabases{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege show databases
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		//without privilege all
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("show database succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowDatabases{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege show databases, all, account/user ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege show databases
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("show database fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowDatabases{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege show databases, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege show databases, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege show databases, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineUseDatabase(t *testing.T) {
	convey.Convey("use database succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Use{
			Name: tree.NewCStr("db", 1),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege show databases
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		//without privilege all
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("use database succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Use{
			Name: tree.NewCStr("db", 1),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege show databases, all, account/user ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege show databases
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
	convey.Convey("use database fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Use{
			Name: tree.NewCStr("db", 1),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege show databases, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege show databases, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege show databases, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func Test_determineCreateTable(t *testing.T) {
	convey.Convey("create table succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//without privilege create table, all
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{
			{0, true},
		}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		var rows [][]interface{}
		roles := []int{0}
		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roles {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					if entry.privilegeId == PrivilegeTypeCreateTable {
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

		sql := getSqlForInheritedRoleIdOfRoleId(0)
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("create table succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create table, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege create table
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		var rows [][]interface{}
		roles := []int{0, 1}
		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roles {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					if roleId == 1 && entry.privilegeId == PrivilegeTypeCreateTable {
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

		sql := getSqlForInheritedRoleIdOfRoleId(0)
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{1, true},
		})
		sql = getSqlForInheritedRoleIdOfRoleId(1)
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("create table fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege create table, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege create table, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege create table, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		var rows [][]interface{}
		roles := []int{0, 1, 2}
		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roles {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					rows = [][]interface{}{}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
}

func TestCreateTableOwnerRoleFollowsPrivilegeRole(t *testing.T) {
	convey.Convey("create table owner role follows secondary role privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(7))
	})

	convey.Convey("create table owner role prefers primary role privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(5))
	})

	convey.Convey("create table owner role follows active inherited role root", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.CreateTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(ses.GetDDLOwnerRoleID(), convey.ShouldEqual, uint32(5))
	})
}

func Test_determineDropTable(t *testing.T) {
	convey.Convey("drop/alter table succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//with privilege drop table
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{0, true},
		}
		//without privilege all
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, nil, nil, nil, nil)

		var rows [][]interface{}
		roles := []int{0}
		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roles {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					if entry.privilegeId == PrivilegeTypeDropTable {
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

		sql := getSqlForInheritedRoleIdOfRoleId(0)
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("drop/alter table succ 2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop table, all, account/user ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 with privilege drop table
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

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		var rows [][]interface{}
		roles := []int{0, 1}
		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roles {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					if roleId == 1 && entry.privilegeId == PrivilegeTypeDropTable {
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

		sql := getSqlForInheritedRoleIdOfRoleId(0)
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
			{1, true},
		})
		sql = getSqlForInheritedRoleIdOfRoleId(1)
		sql2result[sql] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})

		bh := newBh(ctrl, sql2result)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("drop/alter table fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.DropTable{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0, 1, 2}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}

		//role 0 without privilege drop table, all, ownership
		rowsOfMoRolePrivs[0][0] = [][]interface{}{}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		//role 1 without privilege drop table, all, ownership
		rowsOfMoRolePrivs[1][0] = [][]interface{}{}
		rowsOfMoRolePrivs[1][1] = [][]interface{}{}

		//role 2 without privilege drop table, all, ownership
		rowsOfMoRolePrivs[2][0] = [][]interface{}{}
		rowsOfMoRolePrivs[2][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0, 1, 2}
		rowsOfMoRoleGrant := make([][][]interface{}, len(roleIdsInMoRoleGrant))
		//grant role 1 to role 0
		rowsOfMoRoleGrant[0] = [][]interface{}{
			{1, true},
		}
		//grant role 2 to role 1
		rowsOfMoRoleGrant[1] = [][]interface{}{
			{2, true},
		}
		rowsOfMoRoleGrant[2] = [][]interface{}{}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		var rows [][]interface{}
		roles := []int{0, 1, 2}
		for _, entry := range priv.entries {
			pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
			convey.So(err, convey.ShouldBeNil)
			for _, pl := range pls {
				for _, roleId := range roles {
					sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
					convey.So(err, convey.ShouldBeNil)
					rows = [][]interface{}{}
					sql2result[sql] = newMrsForWithGrantOptionPrivilege(rows)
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

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ses.GetTxnHandler().GetTxnCtx(), ses, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})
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

func TestExtractPrivilegeTipsFromPlanInsertDedupTargetScan(t *testing.T) {
	const (
		dbName     = "insert_privilege"
		targetName = "target"
		sourceName = "source"
	)

	newTable := func(name string) (*plan.ObjectRef, *plan.TableDef) {
		return &plan.ObjectRef{SchemaName: dbName, ObjName: name}, &plan.TableDef{
			DbName: dbName,
			Name:   name,
		}
	}
	type tipKey struct {
		typ      PrivilegeType
		database string
		table    string
	}

	tests := []struct {
		name            string
		isRightJoin     bool
		childrenSwapped bool
		sourceScan      bool
		sameTable       bool
		want            []tipKey
	}{
		{
			name: "plain insert values skips internal target scan",
			want: []tipKey{{
				typ:      PrivilegeTypeInsert,
				database: dbName,
				table:    targetName,
			}},
		},
		{
			name:        "right dedup keeps the physical target scan internal",
			isRightJoin: true,
			want: []tipKey{{
				typ:      PrivilegeTypeInsert,
				database: dbName,
				table:    targetName,
			}},
		},
		{
			name:       "insert select keeps source select privilege",
			sourceScan: true,
			want: []tipKey{
				{
					typ:      PrivilegeTypeSelect,
					database: dbName,
					table:    sourceName,
				},
				{
					typ:      PrivilegeTypeInsert,
					database: dbName,
					table:    targetName,
				},
			},
		},
		{
			name:       "insert select from target still requires select",
			sourceScan: true,
			sameTable:  true,
			want: []tipKey{
				{
					typ:      PrivilegeTypeSelect,
					database: dbName,
					table:    targetName,
				},
				{
					typ:      PrivilegeTypeInsert,
					database: dbName,
					table:    targetName,
				},
			},
		},
		{
			name:            "recursive source child swap keeps source select privilege",
			childrenSwapped: true,
			sourceScan:      true,
			want: []tipKey{
				{
					typ:      PrivilegeTypeSelect,
					database: dbName,
					table:    sourceName,
				},
				{
					typ:      PrivilegeTypeInsert,
					database: dbName,
					table:    targetName,
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			targetRef, targetDef := newTable(targetName)
			sourceRef, sourceDef := newTable(sourceName)
			if tc.sameTable {
				sourceRef, sourceDef = targetRef, targetDef
			}

			targetID, sourceID := int32(0), int32(1)
			targetTag, sourceTag := int32(10), int32(20)
			children := []int32{targetID, sourceID}
			targetChild, sourceChild := int32(0), int32(1)
			if tc.isRightJoin || tc.childrenSwapped {
				children = []int32{sourceID, targetID}
				targetChild, sourceChild = 1, 0
			}
			sourceNode := &plan.Node{NodeType: plan.Node_VALUE_SCAN, BindingTags: []int32{sourceTag}}
			if tc.sourceScan {
				sourceNode = &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: sourceRef, TableDef: sourceDef, BindingTags: []int32{sourceTag}}
			}
			dedupCondition := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: targetChild}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: sourceChild}}},
			}}}}
			p := &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan.Query{
				StmtType: plan.Query_INSERT,
				Nodes: []*plan.Node{
					{NodeType: plan.Node_TABLE_SCAN, ObjRef: targetRef, TableDef: targetDef, BindingTags: []int32{targetTag}},
					sourceNode,
					{NodeType: plan.Node_JOIN, JoinType: plan.Node_DEDUP, Children: children, IsRightJoin: tc.isRightJoin, OnList: []*plan.Expr{dedupCondition}, OnDuplicateAction: plan.Node_FAIL, DedupColName: "PRIMARY"},
					{NodeType: plan.Node_PRE_INSERT, PreInsertCtx: &plan.PreInsertCtx{Ref: targetRef, TableDef: targetDef}},
				},
			}}}

			got := make([]tipKey, 0, len(p.GetQuery().GetNodes()))
			tips, err := extractPrivilegeTipsFromPlan(p)
			require.NoError(t, err)
			for _, tip := range tips {
				got = append(got, tipKey{tip.typ, tip.databaseName, tip.tableName})
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestExtractPrivilegeTipsFromPlanKeepsUserDedupJoinSources(t *testing.T) {
	const dbName = "insert_privilege"
	newTable := func(name string) (*plan.ObjectRef, *plan.TableDef) {
		return &plan.ObjectRef{SchemaName: dbName, ObjName: name}, &plan.TableDef{DbName: dbName, Name: name}
	}
	targetRef, targetDef := newTable("target")
	secretRef, secretDef := newTable("secret")
	allowedRef, allowedDef := newTable("allowed")
	column := func(tag int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag}}}
	}
	equality := func(leftTag, rightTag int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{column(leftTag), column(rightTag)}}}}
	}

	// The first DEDUP is the INSERT's internal conflict probe. The second
	// represents INSERT ... SELECT ... FROM secret DEDUP JOIN allowed. It has
	// the default FAIL action too, but no DML-only DedupColName marker.
	p := &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_INSERT,
		Nodes: []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN, ObjRef: targetRef, TableDef: targetDef, BindingTags: []int32{10}},
			{NodeType: plan.Node_VALUE_SCAN, BindingTags: []int32{20}},
			{NodeType: plan.Node_JOIN, JoinType: plan.Node_DEDUP, Children: []int32{0, 1}, OnList: []*plan.Expr{equality(0, 1)}, OnDuplicateAction: plan.Node_FAIL, DedupColName: "PRIMARY"},
			{NodeType: plan.Node_TABLE_SCAN, ObjRef: secretRef, TableDef: secretDef, BindingTags: []int32{30}},
			{NodeType: plan.Node_TABLE_SCAN, ObjRef: allowedRef, TableDef: allowedDef, BindingTags: []int32{40}},
			{NodeType: plan.Node_JOIN, JoinType: plan.Node_DEDUP, Children: []int32{3, 4}, OnList: []*plan.Expr{equality(0, 1)}},
			{NodeType: plan.Node_PRE_INSERT, PreInsertCtx: &plan.PreInsertCtx{Ref: targetRef, TableDef: targetDef}},
		},
	}}}

	type tipKey struct {
		typ   PrivilegeType
		table string
	}
	tips, err := extractPrivilegeTipsFromPlan(p)
	require.NoError(t, err)
	got := make([]tipKey, 0, len(tips))
	for _, tip := range tips {
		got = append(got, tipKey{typ: tip.typ, table: tip.tableName})
	}
	require.ElementsMatch(t, []tipKey{
		{typ: PrivilegeTypeSelect, table: "secret"},
		{typ: PrivilegeTypeSelect, table: "allowed"},
		{typ: PrivilegeTypeInsert, table: "target"},
	}, got)
}

func TestInsertDedupTargetScansMalformedPlans(t *testing.T) {
	column := func(child int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: child}}}
	}
	join := func(children []int32, condition *plan.Expr) *plan.Node {
		return &plan.Node{
			NodeType:          plan.Node_JOIN,
			JoinType:          plan.Node_DEDUP,
			Children:          children,
			OnList:            []*plan.Expr{condition},
			OnDuplicateAction: plan.Node_FAIL,
			DedupColName:      "PRIMARY",
		}
	}

	require.Nil(t, insertDedupTargetScans(nil))
	require.Nil(t, insertDedupTargetScans(&plan.Query{StmtType: plan.Query_SELECT}))

	// A malformed DEDUP probe must fail closed: no target scan becomes exempt
	// from SELECT privilege checking.
	for _, node := range []*plan.Node{
		join([]int32{0, 1}, nil),
		join([]int32{0, 1}, &plan.Expr{}),
		join([]int32{0, 1}, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}}),
		join([]int32{0, 1}, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{{}}}}}),
		join([]int32{0, 1}, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{column(-1)}}}}),
		join([]int32{0, 1}, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{column(2)}}}}),
	} {
		q := &plan.Query{StmtType: plan.Query_INSERT, Nodes: []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN},
			{NodeType: plan.Node_VALUE_SCAN},
			node,
		}}
		require.Empty(t, insertDedupTargetScans(q))
	}

	// Traversal accepts only the target child, tolerates invalid and nil child
	// references, and remains cycle-safe when the same child is listed twice.
	q := &plan.Query{StmtType: plan.Query_INSERT, Nodes: []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN},
		{NodeType: plan.Node_VALUE_SCAN},
		{NodeType: plan.Node_PROJECT, Children: []int32{0, 0, 3, -1}},
		nil,
		join([]int32{2, 1}, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{column(0)}}}}),
	}}
	require.Equal(t, map[int32]struct{}{0: {}}, insertDedupTargetScans(q))
}

func TestFirstColumnChildIndex(t *testing.T) {
	column := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}}
	nestedColumn := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
		{},
		{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{column}}}},
	}}}}

	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want int32
		ok   bool
	}{
		{name: "nil", expr: nil},
		{name: "no column", expr: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}}},
		{name: "column", expr: column, want: 1, ok: true},
		{name: "nested column", expr: nestedColumn, want: 1, ok: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := firstColumnChildIndex(tc.expr)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.want, got)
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
	arr, err := extractPrivilegeTipsFromPlan(p)
	require.NoError(t, err)
	assert.Equal(t, 1, len(arr))
	assert.Equal(t, "sub2", arr[0].databaseName)
	assert.Equal(t, "t1", arr[0].tableName)
}

func TestExtractPrivilegeTipsFromPlanIncludesMongoDBExternalScan(t *testing.T) {
	const (
		dbName    = "mongodb_permission"
		tableName = "events_ext"
		viewName  = "events_view"
	)

	for _, tc := range []struct {
		name           string
		viewPath       []*plan.ViewStep
		reservedPrefix bool
	}{
		{name: "direct table"},
		{name: "reserved prefix direct table", reservedPrefix: true},
		{
			name:     "view",
			viewPath: []*plan.ViewStep{{DatabaseName: dbName, ViewName: viewName, Snapshot: &plan.Snapshot{Tenant: &plan.SnapshotTenant{}}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objectName := tableName
			if tc.reservedPrefix {
				objectName = catalog.IndexTableNamePrefix + objectName
			}
			p := &plan2.Plan{
				Plan: &plan2.Plan_Query{
					Query: &plan2.Query{
						StmtType: plan.Query_SELECT,
						Nodes: []*plan2.Node{
							{
								NodeType: plan.Node_EXTERNAL_SCAN,
								ObjRef: &plan2.ObjectRef{
									SchemaName: dbName,
									ObjName:    objectName,
								},
								ExternScan: &plan.ExternScan{
									Type: int32(plan.ExternType_MONGODB_TB),
									MongodbScan: &plan.MongoScan{
										Database:   "mongodb_source",
										Collection: "events",
									},
								},
								ViewPath: tc.viewPath,
							},
						},
					},
				},
			}

			arr, err := extractPrivilegeTipsFromPlan(p)

			require.NoError(t, err)
			require.Len(t, arr, 1)
			require.Equal(t, PrivilegeTypeSelect, arr[0].typ)
			require.Equal(t, objectTypeTable, arr[0].objType)
			require.Equal(t, dbName, arr[0].databaseName)
			require.Equal(t, objectName, arr[0].tableName)
			require.Equal(t, tc.viewPath, arr[0].viewPath)
		})
	}
}

func TestAuthenticateMongoDBExternalScanSelectPrivilege(t *testing.T) {
	const (
		dbName    = "mongodb_permission"
		tableName = "events_ext"
		viewName  = "events_view"
		userID    = 3
		roleID    = 5
	)

	for _, tc := range []struct {
		name           string
		viewPath       []*plan.ViewStep
		tableSelect    bool
		addRevokedView bool
		reservedPrefix bool
		want           bool
	}{
		{name: "table select revoked"},
		{name: "table select granted", tableSelect: true, want: true},
		{name: "reserved prefix table select revoked", reservedPrefix: true},
		{name: "reserved prefix table select granted", reservedPrefix: true, tableSelect: true, want: true},
		{
			name:           "view select revoked",
			viewPath:       []*plan.ViewStep{{DatabaseName: dbName, ViewName: viewName, Snapshot: &plan.Snapshot{Tenant: &plan.SnapshotTenant{}}}},
			tableSelect:    true,
			addRevokedView: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objectName := tableName
			if tc.reservedPrefix {
				objectName = catalog.IndexTableNamePrefix + objectName
			}
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			stmt := &tree.Select{}
			ses := newSes(determinePrivilegeSetOfStatement(stmt), ctrl)
			ses.SetTenantInfo(&TenantInfo{
				Tenant:        "test_account",
				User:          "mongodb_reader",
				DefaultRole:   "mongodb_reader_role",
				TenantID:      1,
				UserID:        userID,
				DefaultRoleID: roleID,
			})

			sql2result := makeSql2ExecResult2(userID, [][]interface{}{
				{roleID, false},
			}, nil, nil, nil, nil, nil, nil, nil)
			addTablePrivilegeResultsForRole(t, sql2result, roleID, dbName, objectName, map[PrivilegeType]bool{
				PrivilegeTypeSelect: tc.tableSelect,
			})
			if tc.addRevokedView {
				addViewPrivilegeResultsForRole(t, sql2result, roleID, dbName, viewName, nil)
			}
			sql2result[getSqlForInheritedRoleIdOfRoleId(roleID)] = newMrsForInheritedRoleIdOfRoleId(nil)

			bh := newBh(ctrl, sql2result)
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			p := &plan2.Plan{Plan: &plan2.Plan_Query{Query: &plan.Query{
				StmtType: plan.Query_SELECT,
				Nodes: []*plan.Node{
					{
						NodeType: plan.Node_EXTERNAL_SCAN,
						ObjRef: &plan.ObjectRef{
							SchemaName: dbName,
							ObjName:    objectName,
						},
						ExternScan: &plan.ExternScan{
							Type:        int32(plan.ExternType_MONGODB_TB),
							MongodbScan: &plan.MongoScan{},
						},
						ViewPath: tc.viewPath,
					},
				},
			}}}

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
				ses.GetTxnHandler().GetTxnCtx(), ses, stmt, p)
			require.NoError(t, err)
			require.Equal(t, tc.want, ok)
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
			arr, err := extractPrivilegeTipsFromPlan(p)
			require.NoError(t, err)
			require.Len(t, arr, 1)
			assert.Equal(t, PrivilegeTypeSelect, arr[0].typ)
			assert.Equal(t, tt.databaseName, arr[0].databaseName)
			assert.Equal(t, tt.tableName, arr[0].tableName)
			assert.Equal(t, tt.isClusterTable, arr[0].isClusterTable)
			assert.Equal(t, clusterTableSelect, arr[0].clusterTableOperation)
		})
	}
}

func TestCDCSystemTablesAreNotClassifiedAsClusterTables(t *testing.T) {
	for _, tableName := range []string{
		catalog.MO_CDC_TASK,
		catalog.MO_CDC_WATERMARK,
		catalog.MO_CDC_SNAPSHOT,
	} {
		require.Contains(t, predefinedTables, tableName)
		require.False(t, isClusterTable(moCatalog, tableName))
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
			ses := newSes(priv, ctrl)

			rowsOfMoUserGrant := [][]interface{}{
				{0, false},
			}

			sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, nil, nil, nil, nil, nil, nil, nil)

			arr, err := extractPrivilegeTipsFromPlan(a.p)

			require.NoError(t, err)
			convertPrivilegeTipsToPrivilege(priv, arr)

			roleIds := []int{
				int(ses.GetTenantInfo().GetDefaultRoleID()),
			}

			for _, roleId := range roleIds {
				for _, entry := range priv.entries {
					sql, _ := getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(context.TODO(), objectTypeTable, int64(roleId), entry.privilegeId, entry.databaseName, entry.tableName)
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
						for _, typ := range []PrivilegeType{PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
							tempEntry.privilegeId = typ
							makeSql(tempEntry)
						}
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
			ses := newSes(priv, ctrl)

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

			arr, err := extractPrivilegeTipsFromPlan(a.p)

			require.NoError(t, err)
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
			roles := []int{0, 1}
			makeSql := func(entry privilegeEntry) {
				pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
				convey.So(err, convey.ShouldBeNil)
				for _, pl := range pls {
					for _, roleId := range roles {
						sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
						convey.So(err, convey.ShouldBeNil)
						if roleId == 1 {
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
					makeSql(entry)
				} else if entry.privilegeEntryTyp == privilegeEntryTypeCompound {
					for _, mi := range entry.compound.items {
						tempEntry := privilegeEntriesMap[mi.privilegeTyp]
						tempEntry.databaseName = mi.dbName
						tempEntry.tableName = mi.tableName
						tempEntry.privilegeEntryTyp = privilegeEntryTypeGeneral
						tempEntry.compound = nil
						makeSql(tempEntry)
						for _, typ := range []PrivilegeType{PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
							tempEntry.privilegeId = typ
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
			ses := newSes(priv, ctrl)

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

			arr, err := extractPrivilegeTipsFromPlan(a.p)

			require.NoError(t, err)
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
			roles := []int{0, 1, 2}
			makeSql := func(entry privilegeEntry) {
				pls, err := getPrivilegeLevelsOfObjectType(context.TODO(), entry.objType)
				convey.So(err, convey.ShouldBeNil)
				for _, pl := range pls {
					for _, roleId := range roles {
						sql, err := getSqlForPrivilege(context.TODO(), int64(roleId), entry, pl)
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
						for _, typ := range []PrivilegeType{PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
							tempEntry.privilegeId = typ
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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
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
	})

	convey.Convey("replace on fake pk table without unique indexes remains insert only", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.Replace{}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		sql2result := makeSql2ExecResult2(0, [][]interface{}{{0, false}}, nil, nil, nil, nil, nil, nil, nil)
		addTablePrivilegeResultsForRole(t, sql2result, 0, dbName, tableName, map[PrivilegeType]bool{
			PrivilegeTypeSelect: true,
			PrivilegeTypeInsert: true,
			PrivilegeTypeDelete: false,
		})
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
		arr, err := extractPrivilegeTipsFromPlan(p)
		require.NoError(t, err)
		require.Len(t, arr, 1)
		require.Equal(t, PrivilegeTypeUpdate, arr[0].typ)
		require.Equal(t, dbName, arr[0].databaseName)
		require.Equal(t, tableName, arr[0].tableName)
	})
}

func TestNamedWindowValidationDependencyRequiresSelectPrivilege(t *testing.T) {
	const (
		dbName = "tpch"
		userID = 1
		roleID = 2
		nation = "nation"
		region = "region"
	)

	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select 1 from nation window unused_w as (order by (select r_name from region limit 1))", 1)
	require.NoError(t, err)
	queryPlan, err := plan2.BuildPlan(plan2.NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	dependencies := queryPlan.GetQuery().GetCatalogDependencies()
	require.Len(t, dependencies, 2)
	require.ElementsMatch(t, []string{nation, region}, []string{dependencies[0].ObjName, dependencies[1].ObjName})

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newSes(determinePrivilegeSetOfStatement(stmt), ctrl)
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "test_account",
		User:          "named_window_reader",
		DefaultRole:   "named_window_reader_role",
		TenantID:      1,
		UserID:        userID,
		DefaultRoleID: roleID,
	})

	sql2result := makeSql2ExecResult2(userID, nil, nil, nil, nil, nil, nil, nil, nil)
	addTablePrivilegeResultsForRole(t, sql2result, roleID, dbName, nation, map[PrivilegeType]bool{
		PrivilegeTypeSelect: true,
	})
	addTablePrivilegeResultsForRole(t, sql2result, roleID, dbName, region, map[PrivilegeType]bool{
		PrivilegeTypeSelect: false,
	})
	sql2result[getSqlForInheritedRoleIdOfRoleId(roleID)] = newMrsForInheritedRoleIdOfRoleId(nil)
	bhStub := gostub.StubFunc(&NewBackgroundExec, newBh(ctrl, sql2result))
	defer bhStub.Reset()

	ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(
		ses.GetTxnHandler().GetTxnCtx(), ses, stmt, queryPlan)
	require.NoError(t, err)
	require.False(t, ok)
}

// namedWindowAuthorizationCompilerContext adds the MongoDB catalog entry used
// by TestNamedWindowValidationSpecialScansRequireSelectPrivilege while keeping
// the normal mock catalog (including tpch.nation) intact.  The test must bind
// the source through BuildPlan instead of manufacturing a scan node: that is
// what proves validation-only named-window definitions retain the same node
// shape the frontend authorization walk consumes.
type namedWindowAuthorizationCompilerContext struct {
	*plan2.MockCompilerContext
	mongoObject *plan.ObjectRef
	mongoTable  *plan.TableDef
	csvObject   *plan.ObjectRef
	csvTable    *plan.TableDef
}

func (c *namedWindowAuthorizationCompilerContext) DatabaseExists(name string, snapshot *plan2.Snapshot) bool {
	return name == "mongo_window_auth" || name == "csv_window_auth" || c.MockCompilerContext.DatabaseExists(name, snapshot)
}

func (c *namedWindowAuthorizationCompilerContext) Resolve(dbName, tableName string, snapshot *plan2.Snapshot, borrowOutput *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	if tableName == "events" {
		switch dbName {
		case "mongo_window_auth":
			return plan2.DeepCopyObjectRef(c.mongoObject), plan2.DeepCopyTableDef(c.mongoTable, true), nil
		case "csv_window_auth":
			return plan2.DeepCopyObjectRef(c.csvObject), plan2.DeepCopyTableDef(c.csvTable, true), nil
		}
	}
	return c.MockCompilerContext.Resolve(dbName, tableName, snapshot, nil)
}

func TestNamedWindowValidationSpecialScansRequireSelectPrivilege(t *testing.T) {
	const (
		userID = 1
		roleID = 2
		nation = "nation"
		region = "region"
	)

	mongoMapping := sqlmongodb.TableMapping{
		Connection: "mongo_window_auth",
		Database:   "telemetry",
		Collection: "events",
		SchemaMode: sqlmongodb.SchemaExplicit,
		Conversion: sqlmongodb.ConversionStrict,
		Columns: []sqlmongodb.ColumnMapping{{
			Name: "event_id", Path: "event_id", TypeID: int32(types.T_int64), Conversion: sqlmongodb.ConversionStrict,
		}},
	}

	newCompilerContext := func() *namedWindowAuthorizationCompilerContext {
		return &namedWindowAuthorizationCompilerContext{
			MockCompilerContext: plan2.NewMockCompilerContext(true, newPlanTestProcess(t)),
			mongoObject: &plan.ObjectRef{
				Db: 1, Obj: 2, SchemaName: "mongo_window_auth", ObjName: "events",
			},
			mongoTable: &plan.TableDef{
				Name: "events", DbName: "mongo_window_auth", DbId: 1, TblId: 2,
				TableType: catalog.SystemExternalRel, FeatureFlag: features.MongoDBExternal,
				Createsql: sqlmongodb.BuildCreateSQLEnvelope(mongoMapping),
				Cols:      []*plan.ColDef{{Name: "event_id", Typ: plan.Type{Id: int32(types.T_int64)}}},
			},
			csvObject: &plan.ObjectRef{
				Db: 3, Obj: 4, SchemaName: "csv_window_auth", ObjName: "events",
			},
			csvTable: &plan.TableDef{
				Name: "events", DbName: "csv_window_auth", DbId: 3, TblId: 4,
				TableType: catalog.SystemExternalRel,
				Cols:      []*plan.ColDef{{Name: "event_id", Typ: plan.Type{Id: int32(types.T_int64)}}},
			},
		}
	}

	tests := []struct {
		name         string
		sql          string
		database     string
		table        string
		grantScan    bool
		resultTables string
	}{
		{
			name:     "unused MongoDB definition is rejected without select",
			database: "mongo_window_auth", table: "events",
			sql: "select 1 from nation window w as (order by (select event_id from mongo_window_auth.events limit 1))",
		},
		{
			name:     "unused MongoDB definition succeeds with select",
			database: "mongo_window_auth", table: "events", grantScan: true,
			sql: "select 1 from nation window w as (order by (select event_id from mongo_window_auth.events limit 1))",
		},
		{
			name:     "used MongoDB window control succeeds with select",
			database: "mongo_window_auth", table: "events", grantScan: true, resultTables: "nation, events",
			sql: "select sum(n_nationkey) over w from nation window w as (order by (select event_id from mongo_window_auth.events limit 1))",
		},
		{
			name:     "unused CSV definition is rejected without select",
			database: "csv_window_auth", table: "events",
			sql: "select 1 from nation window w as (order by (select event_id from csv_window_auth.events limit 1))",
		},
		{
			name:     "unused CSV definition succeeds with select",
			database: "csv_window_auth", table: "events", grantScan: true,
			sql: "select 1 from nation window w as (order by (select event_id from csv_window_auth.events limit 1))",
		},
		{
			name:     "used CSV window control succeeds with select",
			database: "csv_window_auth", table: "events", grantScan: true, resultTables: "nation, events",
			sql: "select sum(n_nationkey) over w from nation window w as (order by (select event_id from csv_window_auth.events limit 1))",
		},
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
			queryPlan, err := plan2.BuildPlan(newCompilerContext(), stmt, false, nil)
			require.NoError(t, err)
			expectedResultTables := tc.resultTables
			if expectedResultTables == "" {
				expectedResultTables = "nation"
			}
			require.Equal(t, expectedResultTables, getTablesFromPlan(queryPlan), "validation-only carriers must not add result-table names")

			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			ses := newSes(determinePrivilegeSetOfStatement(stmt), ctrl)
			ses.SetTenantInfo(&TenantInfo{Tenant: "test_account", User: "named_window_reader", DefaultRole: "named_window_reader_role", TenantID: 1, UserID: userID, DefaultRoleID: roleID})
			sql2result := makeSql2ExecResult2(userID, nil, nil, nil, nil, nil, nil, nil, nil)
			addTablePrivilegeResultsForRole(t, sql2result, roleID, "tpch", nation, map[PrivilegeType]bool{PrivilegeTypeSelect: true})
			addTablePrivilegeResultsForRole(t, sql2result, roleID, tc.database, tc.table, map[PrivilegeType]bool{PrivilegeTypeSelect: tc.grantScan})
			sql2result[getSqlForInheritedRoleIdOfRoleId(roleID)] = newMrsForInheritedRoleIdOfRoleId(nil)
			bhStub := gostub.StubFunc(&NewBackgroundExec, newBh(ctrl, sql2result))
			defer bhStub.Reset()

			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, queryPlan)
			require.NoError(t, err)
			require.Equal(t, tc.grantScan, ok)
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
		PrivilegeTypeUpdate,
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

func addViewPrivilegeResultsForRole(
	t *testing.T,
	sql2result map[string]ExecResult,
	roleID int64,
	dbName string,
	viewName string,
	allowed map[PrivilegeType]bool,
) {
	t.Helper()
	privTypes := []PrivilegeType{
		PrivilegeTypeSelect,
		PrivilegeTypeTableAll,
		PrivilegeTypeTableOwnership,
	}
	for _, privType := range privTypes {
		entry := privilegeEntriesMap[privType]
		entry.objType = objectTypeView
		entry.databaseName = dbName
		entry.tableName = viewName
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
		// View enforcement also probes the exact-relation table-class grants
		// written with the table spelling, so key that space too.
		entry.objType = objectTypeTable
		for _, level := range exactRelationPrivilegeLevels {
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

func Test_doGrantRole(t *testing.T) {
	convey.Convey("grant role to role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "r4"},
				{Username: "r5"},
				{Username: "r6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i + len(stmt.Roles)},
			})

			bh.sql2result[sql] = mrs
		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckRoleGrant([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("grant role to user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u4"},
				{Username: "u5"},
				{Username: "u6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to empty roles,
		//init to users
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{})

			bh.sql2result[sql] = mrs

			sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs = newMrsForPasswordOfUser([][]interface{}{
				{i, "111", i},
			})
			bh.sql2result[sql] = mrs

			sql, _ = getSqlForRoleOfUser(context.TODO(), int64(i), moAdminRoleName)
			bh.sql2result[sql] = newMrsForRoleOfUser([][]interface{}{})
		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckRoleGrant([][]interface{}{})
				bh.sql2result[sql] = mrs

				sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckUserGrant([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("grant role to role+user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u4"},
				{Username: "u5"},
				{Username: "u6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to 2 roles,
		//init to 1 users
		for i, user := range stmt.Users {
			if i < 2 { //roles
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i + len(stmt.Roles)},
				})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{})
				bh.sql2result[sql] = mrs
			} else { //users
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i, "111", i},
				})
				bh.sql2result[sql] = mrs

				sql, _ = getSqlForRoleOfUser(context.TODO(), int64(i), moAdminRoleName)
				bh.sql2result[sql] = newMrsForRoleOfUser([][]interface{}{})
			}

		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				if toId < 2 { //roles
					toId = toId + len(stmt.Roles)
					sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckRoleGrant([][]interface{}{})
					bh.sql2result[sql] = mrs

					sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckUserGrant([][]interface{}{})
					bh.sql2result[sql] = mrs
				} else { //users
					sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckRoleGrant([][]interface{}{})
					bh.sql2result[sql] = mrs

					sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckUserGrant([][]interface{}{})
					bh.sql2result[sql] = mrs
				}

			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("grant role to role+user 2 (insert) succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u4"},
				{Username: "u5"},
				{Username: "u6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to 2 roles,
		//init to 1 users
		for i, user := range stmt.Users {
			if i < 2 { //roles
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i + len(stmt.Roles)},
				})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{})
				bh.sql2result[sql] = mrs
			} else { //users
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i, "111", i},
				})
				bh.sql2result[sql] = mrs

				sql, _ = getSqlForRoleOfUser(context.TODO(), int64(i), moAdminRoleName)
				bh.sql2result[sql] = newMrsForRoleOfUser([][]interface{}{})
			}

		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{
			{0, 1, true},
			{1, 2, true},
			{3, 4, true},
		})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				if toId < 2 { //roles
					toId = toId + len(stmt.Roles)
					sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckRoleGrant([][]interface{}{})
					bh.sql2result[sql] = mrs

					sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckUserGrant([][]interface{}{})
					bh.sql2result[sql] = mrs
				} else { //users
					sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckRoleGrant([][]interface{}{})
					bh.sql2result[sql] = mrs

					sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckUserGrant([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("grant role to role+user 3 (update) succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u4"},
				{Username: "u5"},
				{Username: "u6"},
			},
			GrantOption: true,
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to 2 roles,
		//init to 1 users
		for i, user := range stmt.Users {
			if i < 2 { //roles
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i + len(stmt.Roles)},
				})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{})
				bh.sql2result[sql] = mrs
			} else { //users
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i, "111", i},
				})
				bh.sql2result[sql] = mrs

				sql, _ = getSqlForRoleOfUser(context.TODO(), int64(i), moAdminRoleName)
				bh.sql2result[sql] = newMrsForRoleOfUser([][]interface{}{})
			}

		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{
			{0, 1, true},
			{1, 2, true},
			{3, 4, true},
		})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				if toId < 2 { //roles
					toId = toId + len(stmt.Roles)
					sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckRoleGrant([][]interface{}{
						{fromId, toId, false},
					})
					bh.sql2result[sql] = mrs

					//sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					//mrs = newMrsForCheckUserGrant([][]interface{}{})
					//bh.sql2result[sql] = mrs
				} else { //users
					//sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					//mrs = newMrsForCheckRoleGrant([][]interface{}{})
					//bh.sql2result[sql] = mrs

					sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckUserGrant([][]interface{}{
						{fromId, toId, false},
					})
					bh.sql2result[sql] = mrs
				}

			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("grant role to role fail direct loop", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
			},
			Users: []*tree.User{
				{Username: "r1"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i + len(stmt.Roles)},
			})

			bh.sql2result[sql] = mrs
		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckRoleGrant([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("grant role to role+user fail indirect loop", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "r4"},
				{Username: "r5"},
				{Username: "u6"},
			},
			GrantOption: true,
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to 2 roles,
		//init to 1 users
		for i, user := range stmt.Users {
			if i < 2 { //roles
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i + len(stmt.Roles)},
				})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{})
				bh.sql2result[sql] = mrs
			} else { //users
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
				mrs := newMrsForRoleIdOfRole([][]interface{}{})

				bh.sql2result[sql] = mrs

				sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i, "111", i},
				})
				bh.sql2result[sql] = mrs

				sql, _ = getSqlForRoleOfUser(context.TODO(), int64(i), moAdminRoleName)
				bh.sql2result[sql] = newMrsForRoleOfUser([][]interface{}{})
			}

		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{
			{1, 0, true},
			{2, 1, true},
			{3, 2, true},
			{4, 2, true},
		})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				if toId < 2 { //roles
					toId = toId + len(stmt.Roles)
					sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckRoleGrant([][]interface{}{
						{fromId, toId, false},
					})
					bh.sql2result[sql] = mrs

					//sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					//mrs = newMrsForCheckUserGrant([][]interface{}{})
					//bh.sql2result[sql] = mrs
				} else { //users
					//sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
					//mrs = newMrsForCheckRoleGrant([][]interface{}{})
					//bh.sql2result[sql] = mrs

					sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
					mrs = newMrsForCheckUserGrant([][]interface{}{
						{fromId, toId, false},
					})
					bh.sql2result[sql] = mrs
				}

			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("grant role to role fail no role", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "r4"},
				{Username: "r5"},
				{Username: "r6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for _, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i + len(stmt.Roles)},
			})

			bh.sql2result[sql] = mrs
		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckRoleGrant([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("grant role to user fail no user", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u4"},
				{Username: "u5"},
				{Username: "u6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to empty roles,
		//init to users
		for _, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{})

			bh.sql2result[sql] = mrs

			sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs = newMrsForPasswordOfUser([][]interface{}{})
			bh.sql2result[sql] = mrs
		}

		//has "ro roles", need init mo_role_grant (assume empty)
		sql := getSqlForGetAllStuffRoleGrantFormat()
		mrs := newMrsForGetAllStuffRoleGrant([][]interface{}{})

		bh.sql2result[sql] = mrs

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				sql = getSqlForCheckRoleGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckRoleGrant([][]interface{}{})
				bh.sql2result[sql] = mrs

				sql = getSqlForCheckUserGrant(int64(fromId), int64(toId))
				mrs = newMrsForCheckUserGrant([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doGrantRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})
}

func Test_doRevokeRole(t *testing.T) {
	convey.Convey("revoke role from role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		var forcedPessimisticRC bool
		bhStub := gostub.Stub(&NewBackgroundExec, func(
			_ context.Context,
			_ FeSession,
			opts ...*BackgroundExecOption,
		) BackgroundExec {
			forcedPessimisticRC = len(opts) == 1 && opts[0] != nil && opts[0].forcePessimisticRC
			return bh
		})
		defer bhStub.Reset()

		stmt := &tree.RevokeRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "r4"},
				{Username: "r5"},
				{Username: "r6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i + len(stmt.Roles)},
			})

			bh.sql2result[sql] = mrs
		}

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql := getSqlForDeleteRoleGrant(int64(fromId), int64(toId))
				bh.sql2result[sql] = nil
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doRevokeRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(forcedPessimisticRC, convey.ShouldBeTrue)
	})

	convey.Convey("revoke role from role succ (if exists = true, miss role before FROM)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.RevokeRole{
			IfExists: true,
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "r4"},
				{Username: "r5"},
				{Username: "r6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		var mrs *MysqlResultSet
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs = newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i + len(stmt.Roles)},
			})

			bh.sql2result[sql] = mrs
		}

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql := getSqlForDeleteRoleGrant(int64(fromId), int64(toId))
				bh.sql2result[sql] = nil
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doRevokeRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("revoke role from role fail (if exists = false,miss role before FROM)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.RevokeRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "r4"},
				{Username: "r5"},
				{Username: "r6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		var mrs *MysqlResultSet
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

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i + len(stmt.Roles)},
			})

			bh.sql2result[sql] = mrs
		}

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql := getSqlForDeleteRoleGrant(int64(fromId), int64(toId))
				bh.sql2result[sql] = nil
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doRevokeRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("revoke role from user fail (if exists = false,miss role after FROM)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.RevokeRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		var mrs *MysqlResultSet
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs = newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})

			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			//sql := sql, _ := getSqlForRoleIdOfRole(context.TODO(),user.Username)
			//mrs = newMrsForRoleIdOfRole([][]interface{}{})

			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			//miss u2
			if i == 1 {
				mrs = newMrsForPasswordOfUser([][]interface{}{})
			} else {
				mrs = newMrsForPasswordOfUser([][]interface{}{
					{i + len(stmt.Roles)},
				})
			}

			bh.sql2result[sql] = mrs
		}

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql := getSqlForDeleteUserGrant(int64(fromId), int64(toId))
				bh.sql2result[sql] = nil
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doRevokeRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("revoke role from user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.RevokeRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
			Users: []*tree.User{
				{Username: "u4"},
				{Username: "u5"},
				{Username: "u6"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		//init to roles
		for i, user := range stmt.Users {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), user.Username)
			mrs := newMrsForRoleIdOfRole([][]interface{}{})

			bh.sql2result[sql] = mrs

			sql, _ = getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs = newMrsForPasswordOfUser([][]interface{}{
				{i},
			})

			bh.sql2result[sql] = mrs
		}

		//loop on from ... to
		for fromId := range stmt.Roles {
			for toId := range stmt.Users {
				toId = toId + len(stmt.Roles)
				sql := getSqlForDeleteRoleGrant(int64(fromId), int64(toId))
				bh.sql2result[sql] = nil
			}
		}

		seedLegacyUserBindingFixtures(t, bh)
		err := doRevokeRole(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_doGrantPrivilege(t *testing.T) {
	registerLockedSQL := func(bh *backgroundExecTest, sql string, result ExecResult) {
		bh.sql2result[strings.TrimSuffix(sql, ";")+" for share;"] = result
	}
	registerLockedDatabase := func(ctx context.Context, bh *backgroundExecTest, dbName string, result ExecResult) {
		sql, err := getSqlForCheckDatabaseByAccount(ctx, dbName)
		require.NoError(t, err)
		registerLockedSQL(bh, sql, result)
	}

	convey.Convey("grant account, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_CREATE_DATABASE},
			},
			ObjType: tree.OBJECT_TYPE_ACCOUNT,
			Level:   &tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
			Roles: []*tree.Role{
				{UserName: "r1"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		for _, p := range stmt.Privileges {
			privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, tree.OBJECT_TYPE_ACCOUNT)
			convey.So(err, convey.ShouldBeNil)
			for j := range stmt.Roles {
				sql := getSqlForCheckRoleHasPrivilege(int64(j), objectTypeAccount, objectIDAll, int64(privType))
				mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		err := doGrantPrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("grant database, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE,
					DbName: "d",
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: "d",
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
		}

		for _, stmt := range stmts {
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)

			//no result set
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			//init from roles
			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			objType, err := convertAstObjectTypeToObjectType(context.TODO(), stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE {
				sql, _ := getSqlForCheckDatabase(context.TODO(), stmt.Level.DbName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
				registerLockedDatabase(ses.GetTxnHandler().GetTxnCtx(), bh, stmt.Level.DbName, mrs)
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
				sql, _ := getSqlForCheckDatabase(context.TODO(), stmt.Level.TabName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
				registerLockedDatabase(ses.GetTxnHandler().GetTxnCtx(), bh, stmt.Level.TabName, mrs)
			}

			_, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(context.TODO(), ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			for _, p := range stmt.Privileges {
				privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				for j := range stmt.Roles {
					sql := getSqlForCheckRoleHasPrivilege(int64(j), objType, objId, int64(privType))
					mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}

			err = doGrantPrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)
		}
	})
	convey.Convey("grant table, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		dbName := "d"
		tableName := "t"
		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: dbName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
		}

		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))

		for _, stmt := range stmts {
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.SetDatabaseName("d")

			//no result set
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			//init from roles
			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			objType, err := convertAstObjectTypeToObjectType(context.TODO(), stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
				sql, _ := getSqlForCheckDatabase(context.TODO(), dbName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
				registerLockedDatabase(ses.GetTxnHandler().GetTxnCtx(), bh, dbName, mrs)
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE {
				registerLockedDatabase(ses.GetTxnHandler().GetTxnCtx(), bh, dbName,
					newMrsForCheckDatabase([][]interface{}{{1}}))
				if stmt.ObjType == tree.OBJECT_TYPE_VIEW {
					sql, _ := getSqlForCheckDatabaseView(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
					registerLockedSQL(bh, sql, mrs)
				} else {
					sql, _ := getSqlForCheckDatabaseTable(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
					registerLockedSQL(bh, sql, mrs)
					grantSQL, err := lockedGrantRelationSQL(ses.GetTxnHandler().GetTxnCtx(), dbName, tableName, 0)
					require.NoError(t, err)
					bh.sql2result[grantSQL] = newMrsForLockedGrantRelation(0, catalog.SystemOrdinaryRel, "")
				}
			}

			_, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			for _, p := range stmt.Privileges {
				privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				for j := range stmt.Roles {
					sql := getSqlForCheckRoleHasPrivilege(int64(j), objType, objId, int64(privType))
					mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}

			err = doGrantPrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)
		}
	})
	convey.Convey("grant view, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		dbName := "d"
		tableName := "v"
		stmts := []*tree.GrantPrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: dbName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
		}

		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))

		for _, stmt := range stmts {
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.SetDatabaseName("d")

			//no result set
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			//init from roles
			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			objType, err := convertAstObjectTypeToObjectType(context.TODO(), stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
				sql, _ := getSqlForCheckDatabase(context.TODO(), dbName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
				registerLockedDatabase(ses.GetTxnHandler().GetTxnCtx(), bh, dbName, mrs)
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE {
				registerLockedDatabase(ses.GetTxnHandler().GetTxnCtx(), bh, dbName,
					newMrsForCheckDatabase([][]interface{}{{1}}))
				if stmt.ObjType == tree.OBJECT_TYPE_VIEW {
					sql, _ := getSqlForCheckDatabaseView(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
					registerLockedSQL(bh, sql, mrs)
				} else {
					sql, _ := getSqlForCheckDatabaseTable(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
					registerLockedSQL(bh, sql, mrs)
				}
			}

			_, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			for _, p := range stmt.Privileges {
				privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				for j := range stmt.Roles {
					sql := getSqlForCheckRoleHasPrivilege(int64(j), objType, objId, int64(privType))
					mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}

			err = doGrantPrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)
		}
	})
}

func newMrsForLockedGrantRelation(id int64, kind, extra string) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"rel_logical_id", "relkind", "extra_info"} {
		col := &MysqlColumn{}
		col.SetName(name)
		mrs.AddColumn(col)
	}
	mrs.AddRow([]interface{}{id, kind, extra})
	return mrs
}

func TestGrantPrivilegeLocksObjectLifecycle(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newSes(nil, ctrl)
	ses.SetDatabaseName("d")
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(sysAccountID))

	lockedDatabaseSQL := func(dbName string) string {
		sql, err := getSqlForCheckDatabaseByAccount(ctx, dbName)
		require.NoError(t, err)
		return strings.TrimSuffix(sql, ";") + " for share;"
	}
	lockedTableSQL := func(tableName string) string {
		sql, err := getSqlForCheckDatabaseTable(ctx, "d", tableName)
		require.NoError(t, err)
		return strings.TrimSuffix(sql, ";") + " for share;"
	}
	grantRelationSQL, err := lockedGrantRelationSQL(ctx, "d", "t", 42)
	require.NoError(t, err)
	lockedViewSQL := func(viewName string) string {
		sql, err := getSqlForCheckDatabaseView(ctx, "d", viewName)
		require.NoError(t, err)
		return strings.TrimSuffix(sql, ";") + " for share;"
	}

	testCases := []struct {
		name         string
		objectType   tree.ObjectType
		level        tree.PrivilegeLevel
		objectID     int64
		expectedSQLs []string
	}{
		{
			name:       "global scope needs no object lock",
			objectType: tree.OBJECT_TYPE_TABLE,
			level:      tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR},
			objectID:   objectIDAll,
		},
		{
			name:         "database scope locks database",
			objectType:   tree.OBJECT_TYPE_DATABASE,
			level:        tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE, DbName: "d"},
			objectID:     11,
			expectedSQLs: []string{lockedDatabaseSQL("d")},
		},
		{
			name:         "database wildcard locks database",
			objectType:   tree.OBJECT_TYPE_TABLE,
			level:        tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR, DbName: "d"},
			objectID:     11,
			expectedSQLs: []string{lockedDatabaseSQL("d")},
		},
		{
			name:       "exact table locks database before relation",
			objectType: tree.OBJECT_TYPE_TABLE,
			level: tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "t",
			},
			objectID:     42,
			expectedSQLs: []string{lockedDatabaseSQL("d"), lockedTableSQL("t"), grantRelationSQL},
		},
		{
			name:       "exact view locks database before relation",
			objectType: tree.OBJECT_TYPE_VIEW,
			level: tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "v",
			},
			objectID:     43,
			expectedSQLs: []string{lockedDatabaseSQL("d"), lockedViewSQL("v")},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			for _, sql := range testCase.expectedSQLs {
				if sql == grantRelationSQL {
					bh.sql2result[sql] = newMrsForLockedGrantRelation(testCase.objectID, catalog.SystemOrdinaryRel, "")
					continue
				}
				objectID := testCase.objectID
				if sql == lockedDatabaseSQL("d") && len(testCase.expectedSQLs) > 1 {
					objectID = 11
				}
				bh.sql2result[sql] = newMrsForCheckDatabase([][]interface{}{{objectID}})
			}

			_, objectID, err := checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(
				ctx, ses, bh, testCase.objectType, testCase.level)
			require.NoError(t, err)
			require.Equal(t, testCase.objectID, objectID)
			require.Equal(t, testCase.expectedSQLs, bh.executedSQLs)
		})
	}

	t.Run("index prefixed external table uses locked catalog metadata", func(t *testing.T) {
		const tableName = "__mo_index_events"
		grantSQL, err := lockedGrantRelationSQL(ctx, "d", tableName, 42)
		require.NoError(t, err)
		for _, tc := range []struct {
			name, kind, extra string
			wantErr           bool
		}{
			{name: "external table", kind: catalog.SystemExternalRel},
			{name: "physical index", kind: catalog.SystemOrdinaryRel, wantErr: true},
			{name: "external relation with physical index marker", kind: catalog.SystemExternalRel,
				extra: string(api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.IndexTable})), wantErr: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bh := &backgroundExecTest{}
				bh.init()
				bh.sql2result[lockedDatabaseSQL("d")] = newMrsForCheckDatabase([][]interface{}{{int64(11)}})
				bh.sql2result[lockedTableSQL(tableName)] = newMrsForCheckDatabaseTable([][]interface{}{{int64(42)}})
				bh.sql2result[grantSQL] = newMrsForLockedGrantRelation(42, tc.kind, tc.extra)

				_, objectID, err := checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(
					ctx, ses, bh, tree.OBJECT_TYPE_TABLE,
					tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: tableName})
				if tc.wantErr {
					require.ErrorContains(t, err, "internal relation")
				} else {
					require.NoError(t, err)
					require.Equal(t, int64(42), objectID)
				}
				require.Equal(t, []string{lockedDatabaseSQL("d"), lockedTableSQL(tableName), grantSQL}, bh.executedSQLs)
			})
		}
	})

	t.Run("renamed physical relation cannot receive an exact grant", func(t *testing.T) {
		for _, tc := range []struct {
			name, kind string
			extra      string
		}{
			{"feature bit", catalog.SystemOrdinaryRel, string(api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.IndexTable}))},
			{"legacy plugin kind", "unregistered_plugin_index", ""},
			{"invalid metadata", catalog.SystemOrdinaryRel, "\xff"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bh := &backgroundExecTest{}
				bh.init()
				bh.sql2result[lockedDatabaseSQL("d")] = newMrsForCheckDatabase([][]interface{}{{int64(11)}})
				bh.sql2result[lockedTableSQL("t")] = newMrsForCheckDatabaseTable([][]interface{}{{int64(42)}})
				bh.sql2result[grantRelationSQL] = newMrsForLockedGrantRelation(42, tc.kind, tc.extra)
				roleSQL, roleErr := getSqlForRoleIdOfRole(ctx, "r1")
				require.NoError(t, roleErr)
				bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(7)}})
				stmt := &tree.GrantPrivilege{
					Privileges: []*tree.Privilege{{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT}},
					ObjType:    tree.OBJECT_TYPE_TABLE,
					Level:      &tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "t"},
					Roles:      []*tree.Role{{UserName: "r1"}},
				}
				require.Error(t, doGrantPrivilege(ctx, ses, stmt, bh))
				for _, sql := range bh.executedSQLs {
					require.NotContains(t, strings.ToLower(sql), "insert into mo_catalog.mo_role_privs")
					require.NotContains(t, strings.ToLower(sql), "update mo_catalog.mo_role_privs")
				}
			})
		}
	})

	t.Run("locked grant relation preserves catalog decoding errors", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		result := mock_frontend.NewMockExecResult(ctrl)
		result.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
		decodeErr := errors.New("catalog logical ID decode failed")
		result.EXPECT().GetInt64(ctx, uint64(0), uint64(0)).Return(int64(0), decodeErr)
		bh.sql2result[grantRelationSQL] = result
		require.ErrorIs(t, checkLockedGrantRelation(ctx, bh, "d", "t", 42), decodeErr)
	})

	t.Run("hidden index relation cannot become an authorization object", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		tableName := catalog.IndexTableNamePrefix + "legacy"
		grantSQL, grantErr := lockedGrantRelationSQL(ctx, "d", tableName, 42)
		require.NoError(t, grantErr)
		bh.sql2result[lockedDatabaseSQL("d")] = newMrsForCheckDatabase([][]interface{}{{int64(11)}})
		bh.sql2result[lockedTableSQL(tableName)] = newMrsForCheckDatabaseTable([][]interface{}{{int64(42)}})
		bh.sql2result[grantSQL] = newMrsForLockedGrantRelation(42, catalog.SystemIndexRel, "")
		_, _, err := checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(
			ctx,
			ses,
			bh,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
				DbName:  "d",
				TabName: tableName,
			},
		)
		require.ErrorContains(t, err, "cannot grant privileges on internal relation")
		require.Equal(t, []string{lockedDatabaseSQL("d"), lockedTableSQL(tableName), grantSQL}, bh.executedSQLs)
	})

	// GRANT ... ON PROPERTY GRAPH is bound outside the privilege transaction.
	// If the name has become an ordinary table by the time the relation is
	// locked, the statement must not grant SELECT on that table's rows.
	t.Run("property graph grant checks the kind of the locked relation", func(t *testing.T) {
		level := tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "t", PropertyGraph: true}
		for kind, wantErr := range map[string]string{
			catalog.SystemGraphRel:    "",
			catalog.SystemOrdinaryRel: "unknown property graph d.t",
			catalog.SystemViewRel:     "unknown property graph d.t",
		} {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[lockedDatabaseSQL("d")] = newMrsForCheckDatabase([][]interface{}{{int64(11)}})
			bh.sql2result[lockedTableSQL("t")] = newMrsForCheckDatabaseTable([][]interface{}{{int64(42)}})
			bh.sql2result[grantRelationSQL] = newMrsForLockedGrantRelation(42, kind, "")
			_, objID, err := checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(ctx, ses, bh, tree.OBJECT_TYPE_TABLE, level)
			if wantErr == "" {
				require.NoError(t, err, kind)
				require.Equal(t, int64(42), objID)
			} else {
				require.ErrorContains(t, err, wantErr, kind)
			}
			// The kind is read in the transaction that holds the lock.
			require.Equal(t, []string{lockedDatabaseSQL("d"), lockedTableSQL("t"), grantRelationSQL, grantRelationSQL}, bh.executedSQLs, kind)

			// REVOKE makes the same check on the relation it locked.
			bh.executedSQLs = nil
			err = requireLockedPropertyGraph(ctx, bh, "d", "t", 42)
			if wantErr == "" {
				require.NoError(t, err, kind)
			} else {
				require.ErrorContains(t, err, wantErr, kind)
			}
		}
		// A plain table grant on the same relation is not a graph grant.
		level.PropertyGraph = false
		_, graph := propertyGraphLevelDatabase(ses, level)
		require.False(t, graph)
		level.PropertyGraph = true
		database, graph := propertyGraphLevelDatabase(ses, level)
		require.True(t, graph)
		require.Equal(t, "d", database)
	})

	for _, testCase := range []struct {
		name  string
		level tree.PrivilegeLevel
	}{
		{
			name: "qualified exact subscription table grant is rejected explicitly",
			level: tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "published_t",
			},
		},
		{
			name: "current database exact subscription table grant is rejected explicitly",
			level: tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_TABLE, TabName: "published_t",
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[lockedDatabaseSQL("d")] = newMrsForCheckDatabase([][]interface{}{{int64(11)}})
			bh.sql2result[lockedTableSQL("published_t")] = newMrsForCheckDatabaseTable(nil)

			dbTypeSQL, err := getSqlForGetDbIdAndType(ctx, "d", true, uint64(sysAccountID))
			require.NoError(t, err)
			dbTypeResult := &MysqlResultSet{}
			for _, name := range []string{"dat_id", "dat_type"} {
				col := &MysqlColumn{}
				col.SetName(name)
				dbTypeResult.AddColumn(col)
			}
			dbTypeResult.AddRow([]interface{}{uint64(11), catalog.SystemDBTypeSubscription})
			bh.sql2result[dbTypeSQL] = dbTypeResult

			_, _, err = checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(
				ctx, ses, bh, tree.OBJECT_TYPE_TABLE, testCase.level)
			require.ErrorContains(t, err, `exact table grants on subscription database "d" are unsupported`)
			require.ErrorContains(t, err, `grant on "d.*" or narrow the publication table list instead`)
			require.Equal(t, []string{
				lockedDatabaseSQL("d"),
				lockedTableSQL("published_t"),
				dbTypeSQL,
			}, bh.executedSQLs)
		})
	}

	t.Run("missing table in ordinary database keeps missing-table diagnosis", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[lockedDatabaseSQL("d")] = newMrsForCheckDatabase([][]interface{}{{int64(11)}})
		bh.sql2result[lockedTableSQL("missing_t")] = newMrsForCheckDatabaseTable(nil)

		dbTypeSQL, err := getSqlForGetDbIdAndType(ctx, "d", true, uint64(sysAccountID))
		require.NoError(t, err)
		dbTypeResult := &MysqlResultSet{}
		for _, name := range []string{"dat_id", "dat_type"} {
			col := &MysqlColumn{}
			col.SetName(name)
			dbTypeResult.AddColumn(col)
		}
		dbTypeResult.AddRow([]interface{}{uint64(11), ""})
		bh.sql2result[dbTypeSQL] = dbTypeResult

		_, _, err = checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(
			ctx,
			ses,
			bh,
			tree.OBJECT_TYPE_TABLE,
			tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "missing_t",
			},
		)
		require.ErrorContains(t, err, `there is no table "missing_t" in database "d"`)
		require.NotContains(t, err.Error(), "subscription database")
	})

	t.Run("lock failure prevents privilege mutation", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		roleSQL, err := getSqlForRoleIdOfRole(ctx, "r1")
		require.NoError(t, err)
		bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(7)}})
		lockErr := errors.New("database lifecycle lock failed")
		bh.sql2err[lockedDatabaseSQL("d")] = lockErr
		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT}},
			ObjType:    tree.OBJECT_TYPE_TABLE,
			Level: &tree.PrivilegeLevel{
				Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: "d", TabName: "t",
			},
			Roles: []*tree.Role{{UserName: "r1"}},
		}

		err = doGrantPrivilege(ctx, ses, stmt, bh)
		require.ErrorIs(t, err, lockErr)
		require.NotContains(t, bh.executedSQLs, lockedTableSQL("t"))
		for _, sql := range bh.executedSQLs {
			require.NotContains(t, sql, "insert into mo_catalog.mo_role_privs")
			require.NotContains(t, sql, "update mo_catalog.mo_role_privs")
		}
	})
}

func Test_doRevokePrivilege(t *testing.T) {
	registerLockedObjects := func(ctx context.Context, bh *backgroundExecTest, database, relation string, isView bool) {
		if database == "" {
			return
		}
		dbSQL, err := getSqlForCheckDatabaseByAccount(ctx, database)
		require.NoError(t, err)
		bh.sql2result[strings.TrimSuffix(dbSQL, ";")+" for share;"] = newMrsForCheckDatabase([][]interface{}{{0}})
		if relation != "" {
			var sql string
			if isView {
				sql, err = getSqlForCheckDatabaseView(ctx, database, relation)
			} else {
				sql, err = getSqlForCheckDatabaseTable(ctx, database, relation)
			}
			require.NoError(t, err)
			bh.sql2result[strings.TrimSuffix(sql, ";")+" for share;"] = bh.sql2result[sql]
		}
	}
	convey.Convey("revoke account, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.RevokePrivilege{
			Privileges: []*tree.Privilege{
				{Type: tree.PRIVILEGE_TYPE_STATIC_CREATE_DATABASE},
			},
			ObjType: tree.OBJECT_TYPE_ACCOUNT,
			Level:   &tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR},
			Roles: []*tree.Role{
				{UserName: "r1"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		//init from roles
		for i, role := range stmt.Roles {
			sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
			mrs := newMrsForRoleIdOfRole([][]interface{}{
				{i},
			})
			bh.sql2result[sql] = mrs
		}

		for _, p := range stmt.Privileges {
			privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, tree.OBJECT_TYPE_ACCOUNT)
			convey.So(err, convey.ShouldBeNil)
			for j := range stmt.Roles {
				sql := getSqlForCheckRoleHasPrivilege(int64(j), objectTypeAccount, objectIDAll, int64(privType))
				mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
				bh.sql2result[sql] = mrs
			}
		}

		err := doRevokePrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("revoke database, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmts := []*tree.RevokePrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE,
					DbName: "d",
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES},
				},
				ObjType: tree.OBJECT_TYPE_DATABASE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: "d",
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
		}

		for _, stmt := range stmts {
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)

			//no result set
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			//init from roles
			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			objType, err := convertAstObjectTypeToObjectType(context.TODO(), stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE {
				sql, _ := getSqlForCheckDatabase(context.TODO(), stmt.Level.DbName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
				sql, _ := getSqlForCheckDatabase(context.TODO(), stmt.Level.TabName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
			}

			_, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(context.TODO(), ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			for _, p := range stmt.Privileges {
				privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				for j := range stmt.Roles {
					sql := getSqlForCheckRoleHasPrivilege(int64(j), objType, objId, int64(privType))
					mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}

			registerLockedObjects(ses.GetTxnHandler().GetTxnCtx(), bh, "d", "", false)
			err = doRevokePrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)
		}
	})
	convey.Convey("revoke table, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		dbName := "d"
		tableName := "t"
		stmts := []*tree.RevokePrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: dbName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_TABLE,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
		}

		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))

		for _, stmt := range stmts {
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.SetDatabaseName("d")

			//no result set
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			//init from roles
			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			objType, err := convertAstObjectTypeToObjectType(context.TODO(), stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
				sql, _ := getSqlForCheckDatabase(context.TODO(), dbName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE {
				if stmt.ObjType == tree.OBJECT_TYPE_VIEW {
					sql, _ := getSqlForCheckDatabaseView(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
				} else {
					sql, _ := getSqlForCheckDatabaseTable(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
				}
			}

			_, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			for _, p := range stmt.Privileges {
				privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				for j := range stmt.Roles {
					sql := getSqlForCheckRoleHasPrivilege(int64(j), objType, objId, int64(privType))
					mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}

			registerLockedObjects(ctx, bh, dbName, tableName, false)
			err = doRevokePrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)
		}
	})
	convey.Convey("revoke view, role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		dbName := "d"
		tableName := "v"
		stmts := []*tree.RevokePrivilege{
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: dbName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
			{
				Privileges: []*tree.Privilege{
					{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT},
				},
				ObjType: tree.OBJECT_TYPE_VIEW,
				Level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: tableName,
				},
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			},
		}

		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))

		for _, stmt := range stmts {
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.SetDatabaseName("d")

			//no result set
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			//init from roles
			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			objType, err := convertAstObjectTypeToObjectType(context.TODO(), stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_STAR ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR {
				sql, _ := getSqlForCheckDatabase(context.TODO(), dbName)
				mrs := newMrsForCheckDatabase([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
			} else if stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE ||
				stmt.Level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE {
				if stmt.ObjType == tree.OBJECT_TYPE_VIEW {
					sql, _ := getSqlForCheckDatabaseView(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
				} else {
					sql, _ := getSqlForCheckDatabaseTable(ctx, dbName, tableName)
					mrs := newMrsForCheckDatabaseTable([][]interface{}{
						{0},
					})
					bh.sql2result[sql] = mrs
				}
			}

			_, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			for _, p := range stmt.Privileges {
				privType, err := convertAstPrivilegeTypeToPrivilegeType(context.TODO(), p.Type, stmt.ObjType)
				convey.So(err, convey.ShouldBeNil)
				for j := range stmt.Roles {
					sql := getSqlForCheckRoleHasPrivilege(int64(j), objType, objId, int64(privType))
					mrs := newMrsForCheckRoleHasPrivilege([][]interface{}{})
					bh.sql2result[sql] = mrs
				}
			}

			registerLockedObjects(ctx, bh, dbName, tableName, true)
			err = doRevokePrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)
		}
	})
	convey.Convey("revoke on relation deletes both spellings and ALL clears every privilege row (issue #32444 challenge)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		dbName := "d"
		tableName := "t"
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))

		cases := []struct {
			name    string
			objTyp  tree.ObjectType
			priv    tree.PrivilegeType
			level   *tree.PrivilegeLevel
			isView  bool
			legacy  bool
			wantAll bool
		}{
			{
				name:   "all on table clears every relation privilege row",
				objTyp: tree.OBJECT_TYPE_TABLE,
				priv:   tree.PRIVILEGE_TYPE_STATIC_ALL,
				level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				isView:  false,
				wantAll: true,
			},
			{
				name:   "all on view clears every relation privilege row",
				objTyp: tree.OBJECT_TYPE_VIEW,
				priv:   tree.PRIVILEGE_TYPE_STATIC_ALL,
				level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				isView:  true,
				wantAll: true,
			},
			{
				name:   "select on table deletes both stored spellings",
				objTyp: tree.OBJECT_TYPE_TABLE,
				priv:   tree.PRIVILEGE_TYPE_STATIC_SELECT,
				level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				isView: false,
			},
			{
				name:   "select on view deletes both stored spellings",
				objTyp: tree.OBJECT_TYPE_VIEW,
				priv:   tree.PRIVILEGE_TYPE_STATIC_SELECT,
				level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
					DbName:  dbName,
					TabName: tableName,
				},
				isView: true,
			},
			{
				name:   "unqualified select on table uses the relation delete too",
				objTyp: tree.OBJECT_TYPE_TABLE,
				priv:   tree.PRIVILEGE_TYPE_STATIC_SELECT,
				level: &tree.PrivilegeLevel{
					Level:   tree.PRIVILEGE_LEVEL_TYPE_TABLE,
					TabName: tableName,
				},
				isView: false,
			},
			{
				name:   "table wildcard all keeps the class-specific legacy delete",
				objTyp: tree.OBJECT_TYPE_TABLE,
				priv:   tree.PRIVILEGE_TYPE_STATIC_ALL,
				level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: dbName,
				},
				legacy: true,
			},
			{
				name:   "view wildcard select keeps the class-specific legacy delete",
				objTyp: tree.OBJECT_TYPE_VIEW,
				priv:   tree.PRIVILEGE_TYPE_STATIC_SELECT,
				level: &tree.PrivilegeLevel{
					Level:  tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
					DbName: dbName,
				},
				legacy: true,
			},
			{
				name:   "star star all keeps the class-specific legacy delete",
				objTyp: tree.OBJECT_TYPE_TABLE,
				priv:   tree.PRIVILEGE_TYPE_STATIC_ALL,
				level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR,
				},
				legacy: true,
			},
			{
				name:   "all on account keeps the legacy exact-row delete",
				objTyp: tree.OBJECT_TYPE_ACCOUNT,
				priv:   tree.PRIVILEGE_TYPE_STATIC_ALL,
				level: &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_STAR,
				},
				legacy: true,
			},
		}

		for _, c := range cases {
			stmt := &tree.RevokePrivilege{
				Privileges: []*tree.Privilege{
					{Type: c.priv},
				},
				ObjType: c.objTyp,
				Level:   c.level,
				Roles: []*tree.Role{
					{UserName: "r1"},
				},
			}
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)
			ses.SetDatabaseName("d")

			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			for i, role := range stmt.Roles {
				sql, _ := getSqlForRoleIdOfRole(context.TODO(), role.UserName)
				mrs := newMrsForRoleIdOfRole([][]interface{}{
					{i},
				})
				bh.sql2result[sql] = mrs
			}

			switch c.level.Level {
			case tree.PRIVILEGE_LEVEL_TYPE_TABLE, tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
				var sql string
				if c.isView {
					sql, _ = getSqlForCheckDatabaseView(ctx, dbName, tableName)
				} else {
					sql, _ = getSqlForCheckDatabaseTable(ctx, dbName, tableName)
				}
				mrs := newMrsForCheckDatabaseTable([][]interface{}{
					{0},
				})
				bh.sql2result[sql] = mrs
			case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR:
				// the wildcard resolve executes the unlocked database id lookup
				dbSQL, lookErr := getSqlForCheckDatabase(ctx, c.level.DbName)
				convey.So(lookErr, convey.ShouldBeNil)
				bh.sql2result[dbSQL] = newMrsForCheckDatabase([][]interface{}{
					{0},
				})
			case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			}

			objType, err := convertAstObjectTypeToObjectType(ctx, stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)

			privLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, stmt.ObjType, *stmt.Level)
			convey.So(err, convey.ShouldBeNil)

			privType, err := convertAstPrivilegeTypeToPrivilegeType(ctx, stmt.Privileges[0].Type, stmt.ObjType)
			convey.So(err, convey.ShouldBeNil)
			sql := getSqlForCheckRoleHasPrivilege(0, objType, objId, int64(privType))
			bh.sql2result[sql] = newMrsForCheckRoleHasPrivilege([][]interface{}{})

			switch c.level.Level {
			case tree.PRIVILEGE_LEVEL_TYPE_TABLE, tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
				registerLockedObjects(ctx, bh, dbName, tableName, c.isView)
			case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR:
				// only the database row lock runs for a wildcard revoke
				registerLockedObjects(ctx, bh, dbName, "", false)
			}

			before := len(bh.executedSQLs)
			err = doRevokePrivilege(ses.GetTxnHandler().GetTxnCtx(), ses, stmt, bh)
			convey.So(err, convey.ShouldBeNil)

			convey.So(len(bh.executedSQLs), convey.ShouldBeGreaterThan, before)
			deleteSQL := bh.executedSQLs[len(bh.executedSQLs)-1]
			switch {
			case c.legacy:
				expected := getSqlForDeleteRolePrivs(0, objType.String(), objId, int64(privType), privLevel.String())
				convey.So(deleteSQL, convey.ShouldEqual, expected)
				convey.So(strings.Contains(deleteSQL, `obj_type in ("table","view")`), convey.ShouldBeFalse)
				convey.So(strings.Contains(deleteSQL, `privilege_level in ("d.t","t")`), convey.ShouldBeFalse)
			case c.wantAll:
				expected := getSqlForDeleteRelationAllRolePrivs(0, objId)
				convey.So(deleteSQL, convey.ShouldEqual, expected)
				convey.So(strings.Contains(deleteSQL, `obj_type in ("table","view")`), convey.ShouldBeTrue)
				convey.So(strings.Contains(deleteSQL, `privilege_level in ("d.t","t")`), convey.ShouldBeTrue)
				convey.So(strings.Contains(deleteSQL, "privilege_id"), convey.ShouldBeFalse)
			default:
				expected := getSqlForDeleteRelationRolePrivs(0, objId, int64(privType))
				convey.So(deleteSQL, convey.ShouldEqual, expected)
				convey.So(strings.Contains(deleteSQL, `obj_type in ("table","view")`), convey.ShouldBeTrue)
				convey.So(strings.Contains(deleteSQL, `privilege_level in ("d.t","t")`), convey.ShouldBeTrue)
				convey.So(strings.Contains(deleteSQL, fmt.Sprintf("privilege_id = %d", int64(privType))), convey.ShouldBeTrue)
			}
		}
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

		bh := &backgroundExecTest{}
		bh.init()
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

	bh := &backgroundExecTest{}
	bh.init()
	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ses := newSes(nil, ctrl)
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

			bh := &backgroundExecTest{}
			bh.init()
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			ses := newSes(nil, ctrl)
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

func TestDeleteUserDefinedFunctionRevisionsIfPresent(t *testing.T) {
	ctx := context.Background()
	functionID := int64(91)
	deleteSQL := fmt.Sprintf(deleteUserDefinedFunctionRevisionsFormat, functionID)

	t.Run("missing revision table is compatible with legacy SQL UDF drop", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2err[deleteSQL] = moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_function_revisions")

		require.NoError(t, deleteUserDefinedFunctionRevisionsIfPresent(ctx, bh, functionID))
		require.Equal(t, []string{deleteSQL}, bh.executedSQLs)
	})

	t.Run("unexpected cleanup failure is not hidden", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		wantErr := errors.New("revision cleanup failed")
		bh.sql2err[deleteSQL] = wantErr

		require.ErrorIs(t, deleteUserDefinedFunctionRevisionsIfPresent(ctx, bh, functionID), wantErr)
	})
}

func Test_doDropRole(t *testing.T) {
	convey.Convey("drop role succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropRole{
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.ruleCache = map[string]string{"db1.t1": "select a from db1.t1"}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		roleLookup, lookupErr := getSqlForRoleIdOfRole(context.TODO(), stmt.Roles[0].UserName)
		require.NoError(t, lookupErr)
		require.Equal(t, []string{"begin;", "select 1", "select 1", roleLookup}, bh.executedSQLs[:4])
		require.Equal(t, fmt.Sprintf(deleteRoleFromMoRoleRuleFormat, int64(0)), bh.executedSQLs[4])
		require.Nil(t, ses.ruleCache)
	})
	convey.Convey("drop role succ (if exists)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropRole{
			IfExists: true,
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropRole{
			IfExists: false,
			Roles: []*tree.Role{
				{UserName: "r1"},
				{UserName: "r2"},
				{UserName: "r3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

func TestDropRoleInvalidatesOnlyCommittedChanges(t *testing.T) {
	for _, tc := range []struct {
		name       string
		present    bool
		failureSQL string
	}{
		{name: "all absent"},
		{name: "one absent one present", present: true},
		{name: "delete failure", present: true, failureSQL: fmt.Sprintf(deleteRoleFromMoRoleRuleFormat, int64(10))},
		{name: "commit failure", present: true, failureSQL: "commit;"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			bh := &backgroundExecTest{}
			bh.init()
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			ses := newSes(&privilege{}, ctrl)
			ses.ruleCache = map[string]string{"db.t": "select * from db.t"}
			stmt := &PrepareStmt{Name: "old", rewritePolicyCaptured: true, rewritePolicyEnabled: true}
			ses.prepareStmts = map[string]*PrepareStmt{"old": stmt}
			for _, name := range []string{"missing", "role10"} {
				lookup, err := getSqlForRoleIdOfRole(context.Background(), name)
				require.NoError(t, err)
				var rows [][]interface{}
				if name == "role10" && tc.present {
					rows = [][]interface{}{{int64(10)}}
				}
				bh.sql2result[lookup] = newMrsForRoleIdOfRole(rows)
			}
			if tc.failureSQL != "" {
				bh.sql2err[tc.failureSQL] = fmt.Errorf("injected SQL failure")
			}
			err := doDropRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.DropRole{
				IfExists: true, Roles: []*tree.Role{{UserName: "missing"}, {UserName: "role10"}},
			})
			if tc.failureSQL == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "injected SQL failure")
			}
			changed := tc.present && tc.failureSQL == ""
			require.Equal(t, changed, stmt.rewritePolicyInvalidated.Load())
			require.Equal(t, changed, ses.ruleCache == nil)
		})
	}
}

func Test_doDropUser(t *testing.T) {
	convey.Convey("drop user succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropUser{
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		seedLegacyUserBindingFixtures(t, bh)
		err := doDropUser(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("drop user succ (if exists)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropUser{
			IfExists: true,
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		seedLegacyUserBindingFixtures(t, bh)
		err := doDropUser(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("drop user fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropUser{
			IfExists: false,
			Users: []*tree.User{
				{Username: "u1"},
				{Username: "u2"},
				{Username: "u3"},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		seedLegacyUserBindingFixtures(t, bh)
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
		ses := newSes(determinePrivilegeSetOfStatement(call), ctrl)

		_, err := doInterpretCall(context.Background(), ses, call, false, 0, new(int64))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("call precedure (not exist)fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
		}

		priv := determinePrivilegeSetOfStatement(call)
		ses := newSes(priv, ctrl)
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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, err := getSqlForSpBody(ses.GetTxnHandler().GetConnCtx(), string(call.Name.Name.ObjectName), ses.GetDatabaseName())
		convey.So(err, convey.ShouldBeNil)
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		_, err = doInterpretCall(ctx, ses, call, false, 0, new(int64))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("call precedure (not support)fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
		}

		priv := determinePrivilegeSetOfStatement(call)
		ses := newSes(priv, ctrl)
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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		_, err = doInterpretCall(ctx, ses, call, false, 0, new(int64))
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("call precedure (not support)fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		call := &tree.CallStmt{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
		}

		priv := determinePrivilegeSetOfStatement(call)
		ses := newSes(priv, ctrl)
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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		_, err = doInterpretCall(ctx, ses, call, false, 7, &affectedRows)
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

	bh := &backgroundExecTest{}
	bh.init()
	seedAccountUser(bh, 0, "root")
	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	cp := &tree.CreateProcedure{
		Name: tree.NewProcedureName("procedure_sql_mode", tree.ObjectNamePrefix{}),
		Lang: "sql",
		Body: "begin select 'a'||'b' as c; end",
	}
	ses := newSes(determinePrivilegeSetOfStatement(cp), ctrl)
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

func TestInitProcedurePersistsDefaultBoolSumAvgSQLMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()
	seedAccountUser(bh, 0, "root")
	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	cp := &tree.CreateProcedure{
		Name: tree.NewProcedureName("procedure_default_sql_mode", tree.ObjectNamePrefix{}),
		Lang: "sql",
		Body: "begin select 1; end",
	}
	ses := newSes(determinePrivilegeSetOfStatement(cp), ctrl)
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
	require.Contains(t, createSQL, mysqlparser.SQLModeEnableBoolSumAvg)
}

func TestInitProcedurePersistsDeclaredArgumentType(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()
	seedAccountUser(bh, 0, "root")
	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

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

	ses := newSes(determinePrivilegeSetOfStatement(cp), ctrl)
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

func TestUpsertStoredProcedureReplaceAndDuplicateHandling(t *testing.T) {
	ctx := context.Background()
	tenant := &TenantInfo{User: "root"}
	definition := storedProcedureDefinition{
		name:    "p_replace",
		args:    "[]",
		lang:    "sql",
		body:    "begin select 1; end",
		sqlMode: "",
		dbName:  "procedure_db",
	}
	checkSQL := getSqlForCheckProcedureExistence(definition.name, definition.dbName)

	t.Run("replace updates the existing catalog row", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")
		bh.sql2result[checkSQL] = newMrsForPasswordOfUser([][]interface{}{{int64(99)}})

		require.NoError(t, upsertStoredProcedure(ctx, bh, tenant, definition, true))
		require.Len(t, bh.executedSQLs, 3)
		require.Equal(t, checkSQL, bh.executedSQLs[0])
		require.Contains(t, bh.executedSQLs[2], "update mo_catalog.mo_stored_procedure")
		require.Contains(t, bh.executedSQLs[2], "where proc_id = 99")
	})

	t.Run("non replace rejects an existing catalog row before persistence", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")
		bh.sql2result[checkSQL] = newMrsForPasswordOfUser([][]interface{}{{int64(99)}})

		require.ErrorContains(t, upsertStoredProcedure(ctx, bh, tenant, definition, false), "procedure p_replace already exists")
		require.Equal(t, []string{checkSQL}, bh.executedSQLs)
	})

	t.Run("replace rejects an invalid existing catalog id", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")
		bh.sql2result[checkSQL] = newMrsForPasswordOfUser([][]interface{}{{"not-an-id"}})

		require.Error(t, upsertStoredProcedure(ctx, bh, tenant, definition, true))
		require.Equal(t, []string{checkSQL, "select user_id, user_name, user_host from mo_catalog.mo_user where user_id = 0 order by user_id for update;"}, bh.executedSQLs)
	})
}

func Test_initProcedure(t *testing.T) {
	convey.Convey("init precedure fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		cp := &tree.CreateProcedure{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
			Args: nil,
			Body: "'begin DECLARE v1 INT; SET v1 = 5; IF v1 > 5 THEN select * from tbh1; ELSEIF v1 = 5 THEN select * from tbh2; ELSEIF v1 = 4 THEN select * from tbh2 limit 1; ELSE select * from tbh3; END IF; end'",
		}

		priv := determinePrivilegeSetOfStatement(cp)
		ses := newSes(priv, ctrl)

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		err := InitProcedure(ses.GetTxnHandler().GetConnCtx(), ses, ses.GetTenantInfo(), cp)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("init precedure succ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		cp := &tree.CreateProcedure{
			Name: tree.NewProcedureName("test_if_hit_elseif_first_elseif", tree.ObjectNamePrefix{}),
			Args: nil,
			Body: "'begin DECLARE v1 INT; SET v1 = 5; IF v1 > 5 THEN select * from tbh1; ELSEIF v1 = 5 THEN select * from tbh2; ELSEIF v1 = 4 THEN select * from tbh2 limit 1; ELSE select * from tbh3; END IF; end'",
		}

		priv := determinePrivilegeSetOfStatement(cp)
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("test_procedure")

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql := getSqlForCheckProcedureExistence(string(cp.Name.Name.ObjectName), ses.GetDatabaseName())
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := InitProcedure(ses.GetTxnHandler().GetConnCtx(), ses, ses.GetTenantInfo(), cp)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestDoSwitchRoleIgnoresSecondaryRole(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newSes(&privilege{}, ctrl)
	tenant := &TenantInfo{
		Tenant:        "test_account",
		User:          "test_user",
		DefaultRole:   "role1",
		TenantID:      3001,
		UserID:        3,
		DefaultRoleID: 5,
	}
	ses.SetTenantInfo(tenant)

	for _, secondaryRoleType := range []tree.SecondaryRoleType{
		tree.SecondaryRoleTypeAll,
		tree.SecondaryRoleTypeNone,
	} {
		err := doSwitchRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.SetRole{
			SecondaryRole:     true,
			SecondaryRoleType: secondaryRoleType,
		})
		require.NoError(t, err)
		require.Equal(t, uint32(5), tenant.GetDefaultRoleID())
		require.Equal(t, "role1", tenant.GetDefaultRole())
		require.False(t, tenant.GetUseSecondaryRole())
	}
}

func TestDoSwitchRolePrimaryRoleInvalidatesRuleCache(t *testing.T) {
	convey.Convey("set role switches current role and invalidates rule cache", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ses := newSes(&privilege{}, ctrl)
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
		ses.ruleCache = map[string]string{"db1.t1": "select a from db1.t1"}

		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		valid, cached := ses.GetPrivilegeCache().getActiveRoleGrant(tenant.GetUserID(), 6)
		convey.So(cached, convey.ShouldBeTrue)
		convey.So(valid, convey.ShouldBeTrue)

		// A role switch while privilege caching is disabled must not publish a
		// membership decision that a later cache enable could reuse.
		convey.So(ses.SetSessionSysVar(context.Background(), "enable_privilege_cache", int8(0)), convey.ShouldBeNil)
		roleSQL, err = getSqlForRoleIdOfRole(context.Background(), "role3")
		convey.So(err, convey.ShouldBeNil)
		bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(7)}})
		bh.sql2result[getSqlForCheckUserGrant(7, int64(tenant.UserID))] = newMrsForCheckUserGrant([][]interface{}{
			{int64(7), int64(tenant.UserID), false},
		})
		err = doSwitchRole(ses.GetTxnHandler().GetTxnCtx(), ses, &tree.SetRole{
			Role: &tree.Role{UserName: "role3"},
		})
		convey.So(err, convey.ShouldBeNil)
		convey.So(tenant.GetDefaultRoleID(), convey.ShouldEqual, uint32(7))
		_, cached = ses.GetPrivilegeCache().getActiveRoleGrant(tenant.GetUserID(), 7)
		convey.So(cached, convey.ShouldBeFalse)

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

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		ses := newSes(nil, ctrl)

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

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		ses := newSes(nil, ctrl)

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

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		ses0 := newSes(nil, ctrl)
		ses1 := newSes(nil, ctrl)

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
		ses2 := newSes(nil, ctrl)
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

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		ses := newSes(nil, ctrl)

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

		bh := &backgroundExecTest{}
		bh.init()
		seedAccountUser(bh, 0, "root")

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil
		sql := getSqlForGetSysVarWithAccount(sysAccountID, "autocommit")
		mrs := newMrsForSystemVariableNameOfAccount([][]interface{}{})
		bh.sql2result[sql] = mrs
		sql = getSqlForInsertSysVarWithAccount(sysAccountID, "sys", "autocommit", "0")
		bh.sql2result[sql] = nil

		ses0 := newSes(nil, ctrl)
		ses1 := newSes(nil, ctrl)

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
		ses2 := newSes(nil, ctrl)
		ses2.sesSysVars.mp["autocommit"] = 0
		ses2.gSysVars.mp["autocommit"] = 0
		value, err = ses2.GetSessionSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)
		value, err = ses2.GetGlobalSysVar("autocommit")
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, 0)

		groupConcatGetSQL := getSqlForGetSysVarWithAccount(sysAccountID, groupConcatMaxLenVariable)
		bh.sql2result[groupConcatGetSQL] = newMrsForSystemVariableNameOfAccount([][]interface{}{})
		groupConcatInsertSQL := getSqlForInsertSysVarWithAccount(
			sysAccountID, sysAccountName, groupConcatMaxLenVariable, "4")
		bh.sql2result[groupConcatInsertSQL] = nil
		err = ses0.SetGlobalSysVar(context.TODO(), groupConcatMaxLenVariable, int64(0))
		convey.So(err, convey.ShouldBeNil)
		value, err = ses0.GetGlobalSysVar(groupConcatMaxLenVariable)
		convey.So(err, convey.ShouldBeNil)
		convey.So(value, convey.ShouldEqual, uint64(4))
		info := ses0.diagnosticsSnapshot()
		convey.So(info.codes, convey.ShouldResemble, []uint16{moerr.ER_TRUNCATED_WRONG_VALUE})
		convey.So(info.msgs, convey.ShouldResemble,
			[]string{groupConcatMaxLenTruncationWarning(int64(0))})

		globalControls := []struct {
			value   string
			persist string
			want    uint64
		}{
			{value: "+4", persist: "4", want: 4},
			{value: "+9223372036854775807", persist: "9223372036854775807", want: uint64(9223372036854775807)},
			{value: "+18446744073709551615", persist: "18446744073709551615", want: ^uint64(0)},
		}
		for _, tc := range globalControls {
			ses0.resetDiagnostics()
			bh.sql2result[getSqlForInsertSysVarWithAccount(
				sysAccountID, sysAccountName, groupConcatMaxLenVariable, tc.persist)] = nil
			err = ses0.SetGlobalSysVar(context.TODO(), groupConcatMaxLenVariable, tc.value)
			convey.So(err, convey.ShouldBeNil)
			value, err = ses0.GetGlobalSysVar(groupConcatMaxLenVariable)
			convey.So(err, convey.ShouldBeNil)
			convey.So(value, convey.ShouldEqual, tc.want)
			info = ses0.diagnosticsSnapshot()
			convey.So(info.codes, convey.ShouldBeEmpty)
			convey.So(info.msgs, convey.ShouldBeEmpty)
		}

		for _, invalid := range []string{
			"invalid",
			"18446744073709551616",
			"+18446744073709551616",
		} {
			ses0.resetDiagnostics()
			err = ses0.SetGlobalSysVar(context.TODO(), groupConcatMaxLenVariable, invalid)
			convey.So(err, convey.ShouldNotBeNil)
			value, err = ses0.GetGlobalSysVar(groupConcatMaxLenVariable)
			convey.So(err, convey.ShouldBeNil)
			convey.So(value, convey.ShouldEqual, ^uint64(0))
			info = ses0.diagnosticsSnapshot()
			convey.So(info.codes, convey.ShouldBeEmpty)
			convey.So(info.msgs, convey.ShouldBeEmpty)
		}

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: nil},
			},
			MiscOpt: tree.NewUserMiscOptionAccountLock(),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i + 10, "111", 0},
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

		seedLegacyUserBindingFixtures(t, bh)
		seedAccountUser(bh, 0, "root")
		adminSQL, _ := getSqlForCheckUserHasRole(context.Background(), "root", moAdminRoleID)
		bh.sql2result[fmt.Sprintf("select role_id from mo_catalog.mo_user_grant where user_id = %d and role_id = %d;", 0, moAdminRoleID)] = bh.sql2result[adminSQL]
		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter user success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i + 10, "111", 0},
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

		seedLegacyUserBindingFixtures(t, bh)
		seedAccountUser(bh, 0, "root")
		adminSQL, _ := getSqlForCheckUserHasRole(context.Background(), "root", moAdminRoleID)
		bh.sql2result[fmt.Sprintf("select role_id from mo_catalog.mo_user_grant where user_id = %d and role_id = %d;", 0, moAdminRoleID)] = bh.sql2result[adminSQL]
		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("alter user fail for alter multi user", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
				{Username: "u2", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
				{Username: "u3", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i + 10, "111", "public"},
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

		seedLegacyUserBindingFixtures(t, bh)
		seedAccountUser(bh, 0, "root")
		adminSQL, _ := getSqlForCheckUserHasRole(context.Background(), "root", moAdminRoleID)
		bh.sql2result[fmt.Sprintf("select role_id from mo_catalog.mo_user_grant where user_id = %d and role_id = %d;", 0, moAdminRoleID)] = bh.sql2result[adminSQL]
		err := doAlterUser(ctx, ses, alterUserFrom(stmt))
		convey.So(err, convey.ShouldBeError)
	})

	convey.Convey("alter user fail for privilege", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterUser{
			Users: []*tree.User{
				{Username: "u1", Hostname: "%", AuthOption: &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, Str: boxExprStr("123456")}},
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		for i, user := range stmt.Users {
			sql, _ := getSqlForPasswordOfUser(context.TODO(), user.Username)
			mrs := newMrsForPasswordOfUser([][]interface{}{
				{i + 10, "111", "public"},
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

		seedLegacyUserBindingFixtures(t, bh)
		seedAccountUser(bh, 0, "root")
		adminSQL, _ := getSqlForCheckUserHasRole(context.Background(), "root", moAdminRoleID)
		bh.sql2result[fmt.Sprintf("select role_id from mo_catalog.mo_user_grant where user_id = %d and role_id = %d;", 0, moAdminRoleID)] = bh.sql2result[adminSQL]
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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			Comment: tree.AccountComment{
				Exist:   true,
				Comment: "new account",
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("acc"),
			StatusOption: tree.AccountStatus{
				Exist:  true,
				Option: tree.AccountStatusSuspend,
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.AlterAccount{
			Name: boxExprStr("sys"),
			StatusOption: tree.AccountStatus{
				Exist:  true,
				Option: tree.AccountStatusSuspend,
			},
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
	mrs := &MysqlResultSet{}

	col2 := &MysqlColumn{}
	col2.SetName("table")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func registerEmptyBranchMetadataResult(results map[string]ExecResult) {
	results[branchMetadataReclaimSQL()] = newMrsForShowTables([][]interface{}{})
	results[historicalAlterLineageEdgeSQL()] = newMrsForShowTables([][]interface{}{})
	results[historicalSnapshotSourceSQL()] = newMrsForShowTables([][]interface{}{})
	results[historicalPitrSourceSQL()] = newMrsForShowTables([][]interface{}{})
}

func newMrsForShowDatabases(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col := &MysqlColumn{}
	col.SetName("Database")
	col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func Test_doDropAccount(t *testing.T) {
	convey.Convey("drop account", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropAccount{
			Name: boxExprStr("acc"),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = defines.AttachAccountId(ctx, 0)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckTenant(ctx, "acc")
		mrs := newMrsForGetAllAccounts([][]interface{}{
			{uint64(1), "acc", "open", uint64(1), nil},
		})
		bh.sql2result[sql] = mrs
		bh.sql2result[getSqlForAccountRecoveryObjects(1)] = newMrsForRestoreStringRows([]string{"1"}, nil)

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
		registerEmptyBranchMetadataResult(bh.sql2result)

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

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropAccount{
			IfExists: true,
			Name:     boxExprStr("acc"),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckTenant(ctx, "acc")
		bh.sql2result[sql] = newMrsForGetAllAccounts([][]interface{}{})

		sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), mustUnboxExprStr(stmt.Name))
		bh.sql2result[sql] = nil

		for _, sql = range getSqlForDropAccount() {
			bh.sql2result[sql] = nil
		}

		bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})
		registerEmptyBranchMetadataResult(bh.sql2result)

		err := doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
			IfExists: stmt.IfExists,
			Name:     mustUnboxExprStr(stmt.Name),
		})
		convey.So(err, convey.ShouldBeNil)
	})
	convey.Convey("drop account fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		stmt := &tree.DropAccount{
			Name: boxExprStr("acc"),
		}
		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

func TestGetSqlForDropAccountSQLTasks(t *testing.T) {
	require.Equal(t, []string{
		"select account_id from mo_catalog.mo_account where account_id = 42 for update;",
		"update mo_task.sql_task set enabled = 0, updated_at = current_timestamp where account_id = 42;",
		"delete from mo_task.sys_async_task where task_parent_id in (" +
			"select concat('sql-task:', task_id) from mo_task.sql_task where account_id = 42 " +
			"union select concat('sql-task:', task_id) from mo_task.sql_task_run where account_id = 42);",
		"delete from mo_task.sql_task_run where account_id = 42;",
		"delete from mo_task.sql_task where account_id = 42;",
	}, getSqlForDropAccountSQLTasks(42))
}

func TestSQLTaskCleanupIndexesExistInBootstrapDDL(t *testing.T) {
	require.Contains(t, MoTaskSQLTaskDDL, "index idx_account_id (account_id)")
	require.Contains(t, MoTaskSQLTaskRunDDL, "index idx_account_id (account_id)")
	require.Contains(t, MoTaskSysAsyncTaskDDL, "index idx_task_parent_id (task_parent_id)")
}

func TestDoDropAccountSQLTaskCleanupFailureRollsBack(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result["begin;"] = nil
	bh.sql2result["rollback;"] = nil

	stmt := &tree.DropAccount{Name: boxExprStr("task_cleanup_failure")}
	ses := newSes(determinePrivilegeSetOfStatement(stmt), ctrl)
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	ctx = defines.AttachAccountId(ctx, 0)
	ses.rm = newTestRoutineManager(t, ctx)

	lockSQL, err := getSqlForLockMoAccountNameFormat(ctx, "task_cleanup_failure")
	require.NoError(t, err)
	bh.sql2result[lockSQL] = nil
	checkSQL, err := getSqlForCheckTenant(ctx, "task_cleanup_failure")
	require.NoError(t, err)
	bh.sql2result[checkSQL] = newMrsForGetAllAccounts([][]interface{}{
		{uint64(42), "task_cleanup_failure", "open", uint64(1), nil},
	})
	bh.sql2result[getSqlForAccountRecoveryObjects(42)] = newMrsForRestoreStringRows([]string{"1"}, nil)

	cleanupSQL := getSqlForDropAccountSQLTasks(42)
	cleanupErr := errors.New("injected SQL task cleanup failure")
	bh.sql2err[cleanupSQL[2]] = cleanupErr

	err = doDropAccount(ses.GetTxnHandler().GetTxnCtx(), bh, ses, &dropAccount{
		Name: "task_cleanup_failure",
	})
	require.ErrorIs(t, err, cleanupErr)
	require.Equal(t, []string{
		"begin;",
		databranchutils.LineageOwnerLifecycleLockSQL(),
		lockSQL,
		checkSQL,
		getSqlForAccountRecoveryObjects(42),
		cleanupSQL[0],
		cleanupSQL[1],
		cleanupSQL[2],
		"rollback;",
	}, bh.executedSQLs)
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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)

			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			pu.SV.KillRountinesInterval = 0
			ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
			ctx = defines.AttachAccountId(ctx, 0)

			rm := newTestRoutineManager(t, ctx)
			ses.rm = rm

			// Setup SQL results
			bh.sql2result["begin;"] = nil
			bh.sql2result["commit;"] = nil
			bh.sql2result["rollback;"] = nil

			sql, _ := getSqlForLockMoAccountNameFormat(ctx, "test_acc")
			accountLockSQL := sql
			bh.sql2result[sql] = nil

			sql, _ = getSqlForCheckTenant(ctx, "test_acc")
			mrs := newMrsForGetAllAccounts([][]interface{}{
				{uint64(1), "test_acc", "open", uint64(1), nil},
			})
			bh.sql2result[sql] = mrs
			bh.sql2result[getSqlForAccountRecoveryObjects(1)] = newMrsForRestoreStringRows([]string{"1"}, nil)

			sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), "test_acc")
			bh.sql2result[sql] = nil

			for _, sql = range getSqlForDropAccount() {
				bh.sql2result[sql] = nil
			}

			bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})
			registerEmptyBranchMetadataResult(bh.sql2result)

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
			convey.So(bh.hasExecuted("begin;"), convey.ShouldBeTrue)
			convey.So(bh.hasExecuted(getSqlForAccountRecoveryObjects(1)), convey.ShouldBeTrue)
			require.GreaterOrEqual(t, len(bh.executedSqls), 3)
			require.Equal(t, "begin;", bh.executedSqls[0])
			require.Equal(t, databranchutils.LineageOwnerLifecycleLockSQL(), bh.executedSqls[1])
			require.Equal(t, accountLockSQL, bh.executedSqls[2])
			requireAccountOwnedMetadataCleanup(t, bh, 1)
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
			priv := determinePrivilegeSetOfStatement(stmt)
			ses := newSes(priv, ctrl)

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
			registerEmptyBranchMetadataResult(bh.sql2result)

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
			convey.So(bh.hasExecuted("begin;"), convey.ShouldBeFalse)
			convey.So(bh.hasExecuted(getSqlForAccountRecoveryObjects(1)), convey.ShouldBeFalse)
			convey.So(
				bh.hasExecuted(databranchutils.LineageOwnerLifecycleLockSQL()),
				convey.ShouldBeFalse,
			)
			requireAccountOwnedMetadataCleanup(t, bh, 1)
		})

		convey.Convey("standalone lifecycle admission failure rolls back before account lock", func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			bh := &backgroundExecTestWithHistory{}
			bh.init()
			gateSQL := databranchutils.LineageOwnerLifecycleLockSQL()
			wantErr := errors.New("lifecycle gate failed")
			bh.sql2result["begin;"] = nil
			bh.sql2result["rollback;"] = nil
			bh.sql2err[gateSQL] = wantErr

			stmt := &tree.DropAccount{Name: boxExprStr("test_acc")}
			ses := newSes(determinePrivilegeSetOfStatement(stmt), ctrl)
			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			pu.SV.KillRountinesInterval = 0
			ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
			ctx = defines.AttachAccountId(ctx, 0)
			ses.rm = newTestRoutineManager(t, ctx)

			err := doDropAccount(ctx, bh, ses, &dropAccount{Name: "test_acc"}, false)
			require.ErrorIs(t, err, wantErr)
			require.Equal(t, []string{"begin;", gateSQL, "rollback;"}, bh.executedSqls)
		})
	})
}

func Test_doDropAccount_AccountOwnedMetadataCleanupError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTestWithHistory{}
	bh.init()

	stmt := &tree.DropAccount{Name: boxExprStr("acc")}
	priv := determinePrivilegeSetOfStatement(stmt)
	ses := newSes(priv, ctrl)

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	ctx = defines.AttachAccountId(ctx, 0)

	rm := newTestRoutineManager(t, ctx)
	ses.rm = rm

	bh.sql2result["begin;"] = nil
	bh.sql2result["commit;"] = nil
	bh.sql2result["rollback;"] = nil

	sql, _ := getSqlForCheckTenant(ctx, "acc")
	bh.sql2result[sql] = newMrsForGetAllAccounts([][]interface{}{
		{uint64(1), "acc", "open", uint64(1), nil},
	})
	bh.sql2result[getSqlForAccountRecoveryObjects(1)] = newMrsForRestoreStringRows([]string{"1"}, nil)

	sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), "acc")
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
	bh.sql2result["show databases;"] = newMrsForShowDatabases([][]interface{}{})
	bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})

	branchMetadataSQL := branchMetadataReclaimSQL()
	wantErr := moerr.NewInternalErrorNoCtx("account-owned metadata cleanup failed")
	bh.sql2err[branchMetadataSQL] = wantErr

	err := doDropAccount(ctx, bh, ses, &dropAccount{Name: "acc"})
	require.ErrorIs(t, err, wantErr)
	require.True(t, bh.hasExecuted("rollback;"))
	require.False(t, bh.hasExecuted(getSqlForDeleteFeatureLimitByAccountID(1)))
}

func requireAccountOwnedMetadataCleanup(t *testing.T, bh *backgroundExecTestWithHistory, accountID int64) {
	t.Helper()
	assertSystemAccountSQL := func(sql string) {
		for i, executedSQL := range bh.executedSqls {
			if executedSQL != sql {
				continue
			}
			require.Equal(t, uint32(sysAccountID), bh.executionAccountIDs[i], executedSQL)
			return
		}
		require.Fail(t, "expected SQL was not executed", sql)
	}

	for _, sql := range []string{
		getSqlForDeleteFeatureLimitByAccountID(accountID),
		branchMetadataReclaimSQL(),
		historicalAlterLineageEdgeSQL(),
		historicalSnapshotSourceSQL(),
		historicalPitrSourceSQL(),
	} {
		assertSystemAccountSQL(sql)
	}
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

func newSes(priv *privilege, ctrl *gomock.Controller) *Session {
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
	seedRewriteRuleCacheProofForTest(ses)
	ses.priv = priv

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
		result := sql2result[currentSql]
		return []interface{}{result}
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
	resultSets                     []interface{}
	sql2err                        map[string]error
	sqlPrefixErr                   map[string]error
	executedSQLs                   []string
	beforeExec                     func(string)
	dropDatabaseIgnoresForeignKeys bool
	systemCTELimits                []bool
	lockWriterFair                 []bool
	publicationViewBinding         []bool
	executionAccountIDs            []uint32
	executionDatabaseTypes         []string
}

func (bt *backgroundExecTest) ExecStmt(ctx context.Context, statement tree.Statement) error {
	//TODO implement me
	panic("implement me")
}

func TestInheritViewMetadataRevalidation(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	originalAcquire := acquireAccountLifecycleSharedGates
	acquireAccountLifecycleSharedGates = func(
		context.Context, *Session, BackgroundExec, ...accountLifecycleGate,
	) error {
		return nil
	}
	t.Cleanup(func() { acquireAccountLifecycleSharedGates = originalAcquire })
	runtime := moruntime.ServiceRuntime(ses.GetService())
	readyCluster := &mockMOCluster{cnServices: []metadata.CNService{{
		ServiceID: "ready-cn", WorkState: metadata.WorkState_Working,
	}}}
	oldCluster, hadOldCluster := runtime.GetGlobalVariables(moruntime.ClusterService)
	runtime.SetGlobalVariables(moruntime.ClusterService, readyCluster)
	t.Cleanup(func() {
		if hadOldCluster {
			runtime.SetGlobalVariables(moruntime.ClusterService, oldCluster)
		} else {
			runtime.CompareAndDeleteGlobalVariables(moruntime.ClusterService, readyCluster)
		}
	})

	t.Run("inherits active generation", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		require.NoError(t, inheritViewMetadataRevalidation(context.Background(), bh, ses, 42))
		require.Len(t, bh.executedSQLs, 3)
		require.Equal(t, []string{catalog.SnapshotLifecycleSharedGateSQL, catalog.ViewMetadataLifecycleSharedGateSQL}, bh.executedSQLs[:2])
		require.Contains(t, bh.executedSQLs[2], "select 42,0,0,0")
		require.Contains(t, bh.executedSQLs[2], "d.dependency_generation")
		require.Contains(t, bh.executedSQLs[2], "d.source_relation_kind")
		require.NotContains(t, bh.executedSQLs[2], "'','','','','REVALIDATE_SCAN'")
		require.Contains(t, bh.executedSQLs[2],
			"in ('REVALIDATE_REQUIRED','REVALIDATE_SCAN','ACTIVATED','LEGACY_SCAN')")
	})

	t.Run("capability disabled", func(t *testing.T) {
		disabled := &mockMOCluster{cnServices: []metadata.CNService{{
			ServiceID: "old-cn", WorkState: metadata.WorkState_Working,
		}}}
		runtime.SetGlobalVariables(moruntime.ClusterService, disabled)
		defer runtime.SetGlobalVariables(moruntime.ClusterService, readyCluster)
		bh := &backgroundExecTest{}
		bh.init()
		require.NoError(t, inheritViewMetadataRevalidation(context.Background(), bh, ses, 42))
		require.Len(t, bh.executedSQLs, 3)
		require.Equal(t, []string{catalog.SnapshotLifecycleSharedGateSQL, catalog.ViewMetadataLifecycleSharedGateSQL}, bh.executedSQLs[:2])
		require.Contains(t, bh.executedSQLs[2], "select 42,0,0,0")

		missing := &backgroundExecTest{}
		missing.init()
		missing.sql2err[catalog.ViewMetadataLifecycleSharedGateSQL] =
			moerr.NewNoSuchTableNoCtx("mo_catalog", catalog.MO_VIEW_REFRESH)
		require.NoError(t, inheritViewMetadataRevalidation(
			context.Background(), missing, ses, 43))
		require.Equal(t, []string{catalog.SnapshotLifecycleSharedGateSQL, catalog.ViewMetadataLifecycleSharedGateSQL}, missing.executedSQLs)
	})
}

func TestInitGeneralTenantLocksSharedSnapshotBeforeAccountName(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newSes(nil, ctrl)
	originalAcquire := acquireAccountLifecycleSharedGates
	acquireAccountLifecycleSharedGates = func(
		context.Context, *Session, BackgroundExec, ...accountLifecycleGate,
	) error {
		return nil
	}
	t.Cleanup(func() { acquireAccountLifecycleSharedGates = originalAcquire })

	bh := &backgroundExecTest{}
	bh.init()
	wantErr := errors.New("snapshot lifecycle gate failed")
	bh.sql2err[catalog.SnapshotLifecycleSharedGateSQL] = wantErr

	err := InitGeneralTenant(context.Background(), bh, ses, &createAccount{
		Name:      "issue_28433_account",
		AdminName: "admin",
		IdentTyp:  tree.AccountIdentifiedByPassword,
		IdentStr:  "111",
	})
	require.ErrorIs(t, err, wantErr)

	accountLock, err := getSqlForLockMoAccountNameFormat(context.Background(), "issue_28433_account")
	require.NoError(t, err)
	require.Equal(t,
		[]string{"begin;", catalog.SnapshotLifecycleSharedGateSQL, "rollback;"},
		bh.executedSQLs,
	)
	require.NotContains(t, bh.executedSQLs, accountLock)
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
	bt.sqlPrefixErr = make(map[string]error)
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
	if bt.beforeExec != nil {
		bt.beforeExec(s)
	}
	bt.currentSql = s
	bt.executedSQLs = append(bt.executedSQLs, s)
	bt.systemCTELimits = append(bt.systemCTELimits, process.HasSystemCTELimits(ctx))
	bt.lockWriterFair = append(bt.lockWriterFair, defines.IsLockWriterFair(ctx))
	bt.publicationViewBinding = append(bt.publicationViewBinding,
		defines.IsPublicationViewBinding(ctx))
	accountID, _ := defines.GetAccountId(ctx)
	bt.executionAccountIDs = append(bt.executionAccountIDs, accountID)
	databaseType, _ := ctx.Value(defines.DatTypKey{}).(string)
	bt.executionDatabaseTypes = append(bt.executionDatabaseTypes, databaseType)
	if strings.HasPrefix(s, "drop database if exists ") {
		bt.dropDatabaseIgnoresForeignKeys, _ = ctx.Value(defines.IgnoreForeignKey{}).(bool)
	}
	if err, ok := bt.sql2err[s]; ok {
		return err
	}
	// Prefix errors are checked after the exact key so nondeterministic SQL
	// (an embedded runtime uuid, e.g. mo_snapshots inserts) can be faulted.
	for prefix, err := range bt.sqlPrefixErr {
		if strings.HasPrefix(s, prefix) {
			return err
		}
	}
	return nil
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

func (bt *backgroundExecTest) GetExecResultSet() []interface{} {
	if bt.resultSets != nil {
		return bt.resultSets
	}
	result, ok := bt.sql2result[bt.currentSql]
	if !ok && bt.currentSql == catalog.SchemaEvolutionAdmissionSQL {
		return []interface{}{newMrsForRestoreStringRows([]string{"rel_id"}, [][]interface{}{{uint64(1)}})}
	}
	if !ok && (strings.Contains(bt.currentSql, "extra_info from mo_catalog.mo_tables where ") ||
		strings.HasPrefix(bt.currentSql, "select pub_name, database_name, coalesce(table_list, '')") ||
		strings.HasPrefix(bt.currentSql, "select task_name, tables, coalesce(filters, '') from mo_catalog.mo_cdc_task where ")) {
		return []interface{}{newMrsForRestoreStringRows(nil, nil)}
	}
	// Legacy fixture databases have no persisted charset/collation row.
	// Tests of the new metadata contract provide explicit results/errors.
	if !ok && strings.HasPrefix(bt.currentSql, "select cast(dd.collation_id as varchar(10)), cast(dd.collation_revision as varchar(10)), cast(dd.version as varchar(20)) from mo_catalog.mo_database") {
		return []interface{}{defaultsRestoreRows(nil)}
	}
	if !ok && strings.HasPrefix(bt.currentSql, "select relname from mo_catalog.mo_tables") && strings.HasSuffix(bt.currentSql, "relname = 'mo_database_defaults'") {
		return []interface{}{newMrsForSqlForShowDatabases(nil)}
	}
	if !ok &&
		strings.HasPrefix(bt.currentSql, "select granted_id,with_grant_option from mo_catalog.mo_role_grant where grantee_id = ") {
		return []interface{}{newMrsForInheritedRoleIdOfRoleId([][]interface{}{})}
	}
	return []interface{}{result}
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

func newMrsForSqlForShowDatabases(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("Database")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForSqlForCheckUserHasRole(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("user_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("role_id")
	col2.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForRoleIdOfRole(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("role_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForRoleName(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("role_name")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForOwner(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("owner")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForRoleIdOfUserId(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("role_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("with_grant_option")
	col2.SetColumnType(defines.MYSQL_TYPE_BOOL)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckRoleHasPrivilege(rows [][]interface{}) *MysqlResultSet {
	return newMrsForRoleIdOfUserId(rows)
}

func newMrsForInheritedRoleIdOfRoleId(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("granted_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("with_grant_option")
	col2.SetColumnType(defines.MYSQL_TYPE_BOOL)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForGetAllStuffRoleGrant(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("granted_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("grantee_id")
	col2.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col3 := &MysqlColumn{}
	col3.SetName("with_grant_option")
	col3.SetColumnType(defines.MYSQL_TYPE_BOOL)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckRoleGrant(rows [][]interface{}) *MysqlResultSet {
	return newMrsForGetAllStuffRoleGrant(rows)
}

func newMrsForPasswordOfUser(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("user_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("authentication_string")
	col2.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col3 := &MysqlColumn{}
	col3.SetName("default_role")
	col3.SetColumnType(defines.MYSQL_TYPE_BOOL)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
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
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("enabled")
	col1.SetColumnType(defines.MYSQL_TYPE_TINY)

	col2 := &MysqlColumn{}
	col2.SetName("scope_spec")
	col2.SetColumnType(defines.MYSQL_TYPE_TEXT)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForFeatureLimit(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("quota")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForSnapshotCount(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("count")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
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
		"select count(*) from %s.%s where account_name = '%s' and level = '%s' and kind != '%s'",
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS, accountName, scope, databranchutils.BranchSnapshotKind,
	)
	bh.sql2result[countSQL] = newMrsForSnapshotCount([][]interface{}{
		{int64(0)},
	})
	if accountId != sysAccountID && scope == tree.SNAPSHOTLEVELACCOUNT.String() {
		bh.sql2result[fmt.Sprintf("%s and obj_id = %d", countSQL, accountId)] = newMrsForSnapshotCount([][]interface{}{{int64(0)}})
	}

	return nil
}

func newMrsForPitrRecord(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("pitr_id")
	col1.SetColumnType(defines.MYSQL_TYPE_UUID)

	col2 := &MysqlColumn{}
	col2.SetName("pitr_name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	// bigint unsigned
	col3 := &MysqlColumn{}
	col3.SetName("create_account")
	col3.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col4 := &MysqlColumn{}
	col4.SetName("create_time")
	col4.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)

	// modified_time
	col5 := &MysqlColumn{}
	col5.SetName("modified_time")
	col5.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)

	// level varchar(10)
	col6 := &MysqlColumn{}
	col6.SetName("level")
	col6.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	// account_id bigint unsigned
	col7 := &MysqlColumn{}
	col7.SetName("account_id")
	col7.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	// account name
	col8 := &MysqlColumn{}
	col8.SetName("account_name")
	col8.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	// db_name
	col9 := &MysqlColumn{}
	col9.SetName("db_name")
	col9.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	// table_name
	col10 := &MysqlColumn{}
	col10.SetName("table_name")
	col10.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	// object_id
	col11 := &MysqlColumn{}
	col11.SetName("object_id")
	col11.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	// pitr length
	// tiny int unsigned
	col12 := &MysqlColumn{}
	col12.SetName("pitr_length")
	col12.SetColumnType(defines.MYSQL_TYPE_TINY)

	// pitr uint
	// varchar
	col13 := &MysqlColumn{}
	col13.SetName("pitr_uint")
	col13.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)
	mrs.AddColumn(col5)
	mrs.AddColumn(col6)
	mrs.AddColumn(col7)
	mrs.AddColumn(col8)
	mrs.AddColumn(col9)
	mrs.AddColumn(col10)
	mrs.AddColumn(col11)
	mrs.AddColumn(col12)
	mrs.AddColumn(col13)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckUserGrant(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("role_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("user_id")
	col2.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col3 := &MysqlColumn{}
	col3.SetName("with_grant_option")
	col3.SetColumnType(defines.MYSQL_TYPE_BOOL)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForRoleOfUser(rows [][]interface{}) *MysqlResultSet {
	return newMrsForRoleIdOfRole(rows)
}

func newMrsForCheckDatabase(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("dat_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckUdfArgs(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	for _, name := range []string{"args", "function_id", "body", "type"} {
		col := &MysqlColumn{}
		col.SetName(name)
		mrs.AddColumn(col)
	}

	for _, row := range rows {
		if len(row) == 3 {
			row = append(row, "FUNCTION")
		}
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckDatabaseTable(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("rel_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForGetAllAccounts(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("account_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("account_name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col3 := &MysqlColumn{}
	col3.SetName("status")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col4 := &MysqlColumn{}
	col4.SetName("version")
	col4.SetColumnType(defines.MYSQL_TYPE_LONG)

	col5 := &MysqlColumn{}
	col5.SetName("suspended_time")
	col5.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)
	mrs.AddColumn(col5)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForSqlForGetPubs(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	colNames := []struct {
		name string
		typ  defines.MysqlType
	}{
		{"account_id", defines.MYSQL_TYPE_LONGLONG},
		{"account_name", defines.MYSQL_TYPE_VARCHAR},
		{"pub_name", defines.MYSQL_TYPE_VARCHAR},
		{"database_name", defines.MYSQL_TYPE_VARCHAR},
		{"database_id", defines.MYSQL_TYPE_LONGLONG},
		{"table_list", defines.MYSQL_TYPE_TEXT},
		{"account_list", defines.MYSQL_TYPE_TEXT},
		{"created_time", defines.MYSQL_TYPE_TIMESTAMP},
		{"update_time", defines.MYSQL_TYPE_TIMESTAMP},
		{"owner", defines.MYSQL_TYPE_LONG},
		{"creator", defines.MYSQL_TYPE_LONG},
		{"comment", defines.MYSQL_TYPE_TEXT},
	}
	for _, meta := range colNames {
		col := &MysqlColumn{}
		col.SetName(meta.name)
		col.SetColumnType(meta.typ)
		mrs.AddColumn(col)
	}

	for _, row := range rows {
		r := make([]interface{}, 0, len(colNames))
		r = append(r, row...)
		mrs.AddRow(r)
	}

	return mrs
}

func newMrsForSqlForGetSubs(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("sub_account_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONG)
	col2 := &MysqlColumn{}
	col2.SetName("sub_name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col3 := &MysqlColumn{}
	col3.SetName("sub_time")
	col3.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
	col4 := &MysqlColumn{}
	col4.SetName("pub_account_name")
	col4.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col5 := &MysqlColumn{}
	col5.SetName("pub_name")
	col5.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col6 := &MysqlColumn{}
	col6.SetName("pub_database")
	col6.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col7 := &MysqlColumn{}
	col7.SetName("pub_tables")
	col7.SetColumnType(defines.MYSQL_TYPE_TEXT)
	col8 := &MysqlColumn{}
	col8.SetName("pub_time")
	col8.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
	col9 := &MysqlColumn{}
	col9.SetName("pub_comment")
	col9.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
	col10 := &MysqlColumn{}
	col10.SetName("status")
	col10.SetColumnType(defines.MYSQL_TYPE_TINY)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)
	mrs.AddColumn(col5)
	mrs.AddColumn(col6)
	mrs.AddColumn(col7)
	mrs.AddColumn(col8)
	mrs.AddColumn(col9)
	mrs.AddColumn(col10)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForCheckTenant(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("account_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("account_name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col3 := &MysqlColumn{}
	col3.SetName("status")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col4 := &MysqlColumn{}
	col4.SetName("version")
	col4.SetColumnType(defines.MYSQL_TYPE_LONG)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func makeRowsOfMoRole(sql2result map[string]ExecResult, roleNames []string, rows [][][]interface{}) {
	for i, name := range roleNames {
		sql, _ := getSqlForRoleIdOfRole(context.TODO(), name)
		sql2result[sql] = newMrsForRoleIdOfRole(rows[i])
	}
}

func makeRowsOfMoUserGrant(sql2result map[string]ExecResult, userId int, rows [][]interface{}) {
	sql2result[getSqlForRoleIdOfUserId(userId)] = newMrsForRoleIdOfUserId(rows)
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		roleID, err := strconv.ParseInt(fmt.Sprint(row[0]), 10, 64)
		if err != nil {
			panic(fmt.Sprintf("invalid role id %v in mo_user_grant fixture: %v", row[0], err))
		}
		sql2result[getSqlForCheckUserGrant(roleID, int64(userId))] = newMrsForCheckUserGrant(
			[][]interface{}{{roleID, int64(userId), row[1]}})
	}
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
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("privilege_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("with_grant_option")
	col2.SetColumnType(defines.MYSQL_TYPE_BOOL)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForRoleWGO(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("grantee_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func newMrsForPrivilegeWGO(rows [][]interface{}) *MysqlResultSet {
	return newMrsForRoleIdOfRole(rows)
}

func newMrsForSystemVariableNameOfAccount(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("variable_name")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col1)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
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

func TestPrivilegeCacheScopes(t *testing.T) {
	cache := &privilegeCache{}
	for _, scope := range []struct {
		object objectType
		level  privilegeLevelType
	}{
		{objectTypeTable, privilegeLevelStarStar},
		{objectTypeTable, privilegeLevelDatabaseStar},
		{objectTypeTable, privilegeLevelDatabaseTable},
		{objectTypeView, privilegeLevelDatabaseTable},
		{objectTypeDatabase, privilegeLevelDatabase},
		{objectTypeAccount, privilegeLevelStar},
	} {
		require.False(t, cache.has(scope.object, scope.level, "db", "t", PrivilegeTypeSelect))
		cache.add(scope.object, scope.level, "db", "t", PrivilegeTypeSelect)
		require.True(t, cache.has(scope.object, scope.level, "db", "t", PrivilegeTypeSelect))
		require.False(t, cache.has(scope.object, scope.level, "db", "t", PrivilegeTypeUpdate))
		cache.invalidate()
		require.False(t, cache.has(scope.object, scope.level, "db", "t", PrivilegeTypeSelect))
	}
	for i := range maxPrivilegeCacheScopes + 1 {
		name := fmt.Sprint(i)
		require.False(t, cache.has(objectTypeTable, privilegeLevelTable, name, "t", PrivilegeTypeSelect))
	}
	require.Zero(t, cache.cachedScopes)
	require.Zero(t, cache.storeForTable3.Len(), "cache misses must not retain empty scopes")
	for i := range maxPrivilegeCacheScopes + 1 {
		cache.add(objectTypeTable, privilegeLevelTable, "db", fmt.Sprint(i), PrivilegeTypeSelect)
	}
	require.LessOrEqual(t, cache.cachedScopes, maxPrivilegeCacheScopes)
	require.True(t, cache.has(objectTypeTable, privilegeLevelTable, "db", fmt.Sprint(maxPrivilegeCacheScopes), PrivilegeTypeSelect))
	require.False(t, cache.has(objectTypeTable, privilegeLevelTable, "db", "0", PrivilegeTypeSelect))
}

func TestActiveRoleGrantCacheLifecycle(t *testing.T) {
	var nilCache *privilegeCache
	_, cached := nilCache.getActiveRoleGrant(2, 3)
	require.False(t, cached)
	nilCache.setActiveRoleGrant(2, 3, true)

	cache := &privilegeCache{}

	_, cached = cache.getActiveRoleGrant(2, 3)
	require.False(t, cached)

	cache.setActiveRoleGrant(2, 3, true)
	valid, cached := cache.getActiveRoleGrant(2, 3)
	require.True(t, cached)
	require.True(t, valid)

	// Switching the session's active role cannot reuse the previous role's
	// membership decision.
	_, cached = cache.getActiveRoleGrant(2, 4)
	require.False(t, cached)

	cache.invalidate()
	_, cached = cache.getActiveRoleGrant(2, 3)
	require.False(t, cached)

	cache.setActiveRoleGrant(2, 3, false)
	valid, cached = cache.getActiveRoleGrant(2, 3)
	require.True(t, cached)
	require.False(t, valid)
}

func TestActiveRoleGrantCacheRejectsStaleGeneration(t *testing.T) {
	var nilCache *privilegeCache
	require.Zero(t, nilCache.getActiveRoleGrantGeneration())

	cache := &privilegeCache{}
	generation := cache.getActiveRoleGrantGeneration()
	cache.invalidate()

	require.False(t, cache.setActiveRoleGrantForGeneration(2, 3, true, generation))
	_, cached := cache.getActiveRoleGrant(2, 3)
	require.False(t, cached)

	// Model the narrow race where an old validation stores after invalidate's
	// clear. The generation embedded in the entry still makes it unusable.
	cache.activeRoleGrant.Store(&activeRoleGrantCacheEntry{
		key:        activeRoleGrantKey(2, 3),
		valid:      true,
		generation: generation,
	})
	_, cached = cache.getActiveRoleGrant(2, 3)
	require.False(t, cached)
}

func TestActiveRoleGrantCachePublishesKeyAndValueAtomically(t *testing.T) {
	cache := &privilegeCache{}
	const iterations = 10_000

	var writers sync.WaitGroup
	writers.Add(2)
	go func() {
		defer writers.Done()
		for range iterations {
			cache.setActiveRoleGrant(2, 3, true)
		}
	}()
	go func() {
		defer writers.Done()
		for range iterations {
			cache.setActiveRoleGrant(4, 5, false)
		}
	}()

	for range iterations {
		if valid, cached := cache.getActiveRoleGrant(2, 3); cached {
			require.True(t, valid)
		}
		if valid, cached := cache.getActiveRoleGrant(4, 5); cached {
			require.False(t, valid)
		}
	}
	writers.Wait()
}

func TestActiveRoleGrantValidationCompatibility(t *testing.T) {
	for _, tenant := range []*TenantInfo{
		{Tenant: sysAccountName, TenantID: sysAccountID, DefaultRoleID: moAdminRoleID},
		{Tenant: sysAccountName, TenantID: sysAccountID, DefaultRoleID: publicRoleID},
		{Tenant: "acc1", TenantID: 1, DefaultRoleID: accountAdminRoleID},
		{Tenant: "acc1", TenantID: 1, DefaultRoleID: publicRoleID},
	} {
		require.False(t, activeRoleGrantNeedsCheck(tenant))
		valid, err := activeRoleGrantIsValid(context.Background(), nil, tenant)
		require.NoError(t, err)
		require.True(t, valid)
	}

	require.False(t, activeRoleGrantNeedsCheck(nil))
	require.True(t, activeRoleGrantNeedsCheck(&TenantInfo{
		Tenant: sysAccountName, TenantID: sysAccountID, DefaultRoleID: accountAdminRoleID,
	}))
	require.True(t, activeRoleGrantNeedsCheck(&TenantInfo{
		Tenant: "acc1", TenantID: 1, DefaultRoleID: moAdminRoleID,
	}))
	require.True(t, activeRoleGrantNeedsCheck(&TenantInfo{
		Tenant: "acc1", TenantID: 1, DefaultRoleID: 3,
	}))
}

func TestActiveRoleGrantAuthorizationUsesNonLockingRead(t *testing.T) {
	sql := getSqlForCheckUserGrantForAuthorization(3, 2)
	require.Equal(t, getSqlForCheckUserGrant(3, 2), sql)
	require.NotContains(t, strings.ToLower(sql), "for update")
}

func TestSysTenantCustomRoleIDTwoIsRevalidated(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	cache := &privilegeCache{}
	ses := &Session{cache: cache}
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        sysAccountName,
		TenantID:      sysAccountID,
		User:          "alice",
		UserID:        2,
		DefaultRole:   "custom_role",
		DefaultRoleID: accountAdminRoleID,
	})
	bh := &backgroundExecTest{}
	bh.init()
	roleGrantSQL := getSqlForCheckUserGrantForAuthorization(accountAdminRoleID, 2)
	bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(nil)
	backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer backgroundExecStub.Reset()

	valid, _, err := validateActiveRoleGrantForAuthorization(context.Background(), ses)
	require.NoError(t, err)
	require.False(t, valid)
	require.Contains(t, bh.executedSQLs, roleGrantSQL)
	cachedValid, cached := cache.getActiveRoleGrant(2, accountAdminRoleID)
	require.True(t, cached)
	require.False(t, cachedValid)
}

func TestActiveRoleGrantAuthorizationDoesNotSerializeSameUser(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return false, nil
	})
	defer cacheEnabledStub.Reset()

	roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	executors := make([]BackgroundExec, 2)
	for i := range executors {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(
			[][]interface{}{{int64(3), int64(2), false}})
		bh.beforeExec = func(sql string) {
			if sql == roleGrantSQL {
				arrived <- struct{}{}
				<-release
			}
		}
		executors[i] = bh
	}

	var executorMu sync.Mutex
	nextExecutor := 0
	backgroundExecStub := gostub.Stub(&NewBackgroundExec, func(
		_ context.Context,
		_ FeSession,
		_ ...*BackgroundExecOption,
	) BackgroundExec {
		executorMu.Lock()
		defer executorMu.Unlock()
		executor := executors[nextExecutor]
		nextExecutor++
		return executor
	})
	defer backgroundExecStub.Reset()

	results := make(chan error, 2)
	start := time.Now()
	for range 2 {
		ses := &Session{cache: &privilegeCache{}}
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        "acc1",
			User:          "alice",
			TenantID:      1,
			UserID:        2,
			DefaultRole:   "reader",
			DefaultRoleID: 3,
		})
		go func() {
			_, _, err := validateActiveRoleGrantForAuthorization(context.Background(), ses)
			results <- err
		}()
	}

	deadline := time.After(time.Second)
	for range 2 {
		select {
		case <-arrived:
		case <-deadline:
			close(release)
			for range 2 {
				<-results
			}
			t.Fatal("same-user authorization reads did not reach the catalog concurrently")
		}
	}
	close(release)
	for range 2 {
		require.NoError(t, <-results)
	}
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestValidateActiveRoleGrantForAuthorizationDoesNotCacheCatalogErrors(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	ses := &Session{cache: &privilegeCache{}}
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "acc1",
		User:          "alice",
		TenantID:      1,
		UserID:        2,
		DefaultRole:   "reader",
		DefaultRoleID: 3,
	})
	bh := &backgroundExecTest{}
	bh.init()
	roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
	catalogErr := errors.New("role grant catalog unavailable")
	bh.sql2err[roleGrantSQL] = catalogErr
	var forcedPessimisticRC bool
	backgroundExecStub := gostub.Stub(&NewBackgroundExec, func(
		_ context.Context,
		_ FeSession,
		opts ...*BackgroundExecOption,
	) BackgroundExec {
		forcedPessimisticRC = len(opts) == 1 && opts[0] != nil && opts[0].forcePessimisticRC
		return bh
	})
	defer backgroundExecStub.Reset()

	valid, _, err := validateActiveRoleGrantForAuthorization(context.Background(), ses)
	require.False(t, valid)
	require.ErrorIs(t, err, catalogErr)
	require.True(t, forcedPessimisticRC)
	_, cached := ses.GetPrivilegeCache().getActiveRoleGrant(2, 3)
	require.False(t, cached)

	delete(bh.sql2err, roleGrantSQL)
	bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(
		[][]interface{}{{int64(3), int64(2), false}})
	valid, _, err = validateActiveRoleGrantForAuthorization(context.Background(), ses)
	require.NoError(t, err)
	require.True(t, valid)
}

func TestValidateActiveRoleGrantForAuthorizationPublishesOnlyAfterCommit(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	for _, tc := range []struct {
		name  string
		rows  [][]interface{}
		valid bool
	}{
		{name: "granted", rows: [][]interface{}{{int64(3), int64(2), false}}, valid: true},
		{name: "revoked", valid: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &privilegeCache{}
			ses := &Session{cache: cache}
			ses.SetTenantInfo(&TenantInfo{
				Tenant:        "acc1",
				User:          "alice",
				TenantID:      1,
				UserID:        2,
				DefaultRole:   "reader",
				DefaultRoleID: 3,
			})
			bh := &backgroundExecTest{}
			bh.init()
			roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
			bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(tc.rows)
			commitErr := errors.New("commit failed")
			bh.sql2err["commit;"] = commitErr
			backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer backgroundExecStub.Reset()

			valid, _, err := validateActiveRoleGrantForAuthorization(context.Background(), ses)
			require.False(t, valid)
			require.ErrorIs(t, err, commitErr)
			require.Contains(t, bh.executedSQLs, "rollback;")
			_, cached := cache.getActiveRoleGrant(2, 3)
			require.False(t, cached)
		})
	}
}

func TestDetermineUserHasPrivilegeSetPublishesRoleGrantOnlyAfterCommit(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()
	cacheHitStub := gostub.Stub(&checkPrivilegeInCache, func(context.Context, *Session, *privilege, bool) (bool, error) {
		return true, nil
	})
	defer cacheHitStub.Reset()

	for _, tc := range []struct {
		name string
		rows [][]interface{}
	}{
		{name: "granted", rows: [][]interface{}{{int64(3), int64(2), false}}},
		{name: "revoked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &privilegeCache{}
			ses := &Session{cache: cache}
			ses.SetTenantInfo(&TenantInfo{
				Tenant:        "acc1",
				User:          "alice",
				TenantID:      1,
				UserID:        2,
				DefaultRole:   "reader",
				DefaultRoleID: 3,
			})
			bh := &backgroundExecTest{}
			bh.init()
			roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
			bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(tc.rows)
			commitErr := errors.New("commit failed")
			bh.sql2err["commit;"] = commitErr
			backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer backgroundExecStub.Reset()

			priv := determinePrivilegeSetOfStatement(&tree.ShowDatabases{})
			valid, _, err := determineUserHasPrivilegeSet(context.Background(), ses, priv)
			require.ErrorIs(t, err, commitErr)
			require.Equal(t, []string{"begin;", roleGrantSQL, "commit;", "rollback;"}, bh.executedSQLs)
			if tc.rows == nil {
				require.False(t, valid)
			}
			_, cached := cache.getActiveRoleGrant(2, 3)
			require.False(t, cached)
		})
	}
}

func TestDetermineUserHasPrivilegeSetPublishesRoleGrantAfterSuccessfulCommit(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()
	cacheHitStub := gostub.Stub(&checkPrivilegeInCache, func(context.Context, *Session, *privilege, bool) (bool, error) {
		return true, nil
	})
	defer cacheHitStub.Reset()

	for _, tc := range []struct {
		name       string
		rows       [][]interface{}
		wantValid  bool
		wantError  bool
		invalidate bool
	}{
		{name: "granted", rows: [][]interface{}{{int64(3), int64(2), false}}, wantValid: true},
		{name: "revoked", wantError: true},
		{name: "granted invalidated during commit", rows: [][]interface{}{{int64(3), int64(2), false}}, wantValid: true, invalidate: true},
		{name: "revoked invalidated during commit", wantError: true, invalidate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &privilegeCache{}
			ses := &Session{cache: cache}
			ses.SetTenantInfo(&TenantInfo{
				Tenant:        "acc1",
				User:          "alice",
				TenantID:      1,
				UserID:        2,
				DefaultRole:   "reader",
				DefaultRoleID: 3,
			})
			bh := &backgroundExecTest{}
			bh.init()
			roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
			bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(tc.rows)
			bh.beforeExec = func(sql string) {
				if sql == "commit;" {
					_, cached := cache.getActiveRoleGrant(2, 3)
					require.False(t, cached)
					if tc.invalidate {
						cache.invalidate()
					}
				}
			}
			backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer backgroundExecStub.Reset()

			priv := determinePrivilegeSetOfStatement(&tree.ShowDatabases{})
			valid, _, err := determineUserHasPrivilegeSet(context.Background(), ses, priv)
			if tc.wantError {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
				require.EqualError(t, err, "internal error: do not have privilege to execute the statement")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantValid, valid)
			cachedValid, cached := cache.getActiveRoleGrant(2, 3)
			require.Equal(t, []string{"begin;", roleGrantSQL, "commit;"}, bh.executedSQLs)
			require.Equal(t, !tc.invalidate, cached)
			if cached {
				require.Equal(t, tc.wantValid, cachedValid)
			}
		})
	}
}

func TestValidateActiveRoleGrantForAuthorizationDoesNotPublishAcrossInvalidation(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	cache := &privilegeCache{}
	ses := &Session{cache: cache}
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "acc1",
		User:          "alice",
		TenantID:      1,
		UserID:        2,
		DefaultRole:   "reader",
		DefaultRoleID: 3,
	})
	bh := &backgroundExecTest{}
	bh.init()
	roleGrantSQL := getSqlForCheckUserGrantForAuthorization(3, 2)
	bh.sql2result[roleGrantSQL] = newMrsForCheckUserGrant(
		[][]interface{}{{int64(3), int64(2), false}})
	bh.beforeExec = func(sql string) {
		if sql == "commit;" {
			_, cached := cache.getActiveRoleGrant(2, 3)
			require.False(t, cached)
			cache.invalidate()
		}
	}
	backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer backgroundExecStub.Reset()

	valid, _, err := validateActiveRoleGrantForAuthorization(context.Background(), ses)
	require.NoError(t, err)
	require.True(t, valid)
	_, cached := cache.getActiveRoleGrant(2, 3)
	require.False(t, cached)
}

func TestRevokedActiveRoleCannotUseAuthorizationFallbacks(t *testing.T) {
	cacheEnabledStub := gostub.Stub(&privilegeCacheIsEnabled, func(context.Context, *Session) (bool, error) {
		return true, nil
	})
	defer cacheEnabledStub.Reset()

	newRevokedSession := func(priv *privilege) *Session {
		ses := &Session{cache: &privilegeCache{}, priv: priv}
		ses.SetFromRealUser(true)
		ses.SetTenantInfo(&TenantInfo{
			Tenant:        "acc1",
			User:          "alice",
			TenantID:      1,
			UserID:        2,
			DefaultRole:   "reader",
			DefaultRoleID: 3,
		})
		ses.GetPrivilegeCache().setActiveRoleGrant(2, 3, true)
		return ses
	}

	t.Run("database ownership", func(t *testing.T) {
		stmt := &tree.DropDatabase{Name: tree.Identifier("owned_db")}
		ses := newRevokedSession(determinePrivilegeSetOfStatement(stmt))
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(3, 2)] = newMrsForCheckUserGrant(nil)
		bh.sql2result[getSqlForGetOwnerOfDatabase(1, "owned_db")] = newMrsForOwner(
			[][]interface{}{{int64(3)}})
		backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer backgroundExecStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(
			context.Background(), ses, stmt)
		require.False(t, ok)
		require.Error(t, err)
		require.Equal(t, []string{"begin;", getSqlForCheckUserGrantForAuthorization(3, 2), "commit;"}, bh.executedSQLs, "revoked role must not reach ownership fallback")
	})

	for _, stmt := range []tree.Statement{&tree.ShowTables{DBName: "db"}, &tree.ShowColumns{Table: tree.NewUnresolvedObjectName("db", "t")}, &tree.ShowCreateTable{Name: tree.NewUnresolvedObjectName("db", "t")}} {
		t.Run(fmt.Sprintf("revoked metadata %T", stmt), func(t *testing.T) {
			ses := newRevokedSession(determinePrivilegeSetOfStatement(stmt))
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[getSqlForCheckUserGrantForAuthorization(3, 2)] = newMrsForCheckUserGrant(nil)
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(t.Context(), ses, stmt)
			require.False(t, ok)
			require.Error(t, err)
			require.Equal(t, []string{"begin;", getSqlForCheckUserGrantForAuthorization(3, 2), "commit;"}, bh.executedSQLs, "revoked active role cannot enter metadata fallback")
		})
	}

	t.Run("privilege grant option", func(t *testing.T) {
		stmt := &tree.GrantPrivilege{
			Privileges: []*tree.Privilege{{Type: tree.PRIVILEGE_TYPE_STATIC_SELECT}},
			ObjType:    tree.OBJECT_TYPE_TABLE,
			Level:      &tree.PrivilegeLevel{Level: tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR},
		}
		ses := newRevokedSession(determinePrivilegeSetOfStatement(stmt))
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[getSqlForCheckUserGrantForAuthorization(3, 2)] = newMrsForCheckUserGrant(nil)
		backgroundExecStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer backgroundExecStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(
			context.Background(), ses, stmt)
		require.False(t, ok)
		require.NoError(t, err)
		require.Equal(t, []string{"begin;", getSqlForCheckUserGrantForAuthorization(3, 2), "commit;"}, bh.executedSQLs, "revoked role must not reach WITH GRANT OPTION traversal")
	})

	t.Run("role switch remains available", func(t *testing.T) {
		stmt := &tree.SetRole{}
		ses := newRevokedSession(determinePrivilegeSetOfStatement(stmt))
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(
			context.Background(), ses, stmt)
		require.True(t, ok)
		require.NoError(t, err)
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
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	defer ses.Close()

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		sql := getSqlForGetOwnerOfTable(sysAccountID, "db1", "t1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		_, _, err := checkRoleWhetherTableOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", "t1", true)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("checkRoleWhetherTableOwner success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:              sysAccountName,
			User:                rootName,
			DefaultRole:         moAdminRoleName,
			TenantID:            sysAccountID,
			UserID:              rootID,
			DefaultRoleID:       moAdminRoleID,
			useAllSecondaryRole: true,
		}
		ses.SetTenantInfo(tenant)

		sql := getSqlForGetOwnerOfTable(sysAccountID, "db1", "t1")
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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		sql := getSqlForGetOwnerOfTable(sysAccountID, "db1", "t1")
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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		sql := getSqlForGetOwnerOfDatabase(sysAccountID, "db1")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0},
		})
		bh.sql2result[sql] = mrs

		ok, _, err := checkRoleWhetherDatabaseOwner(ses.GetTxnHandler().GetTxnCtx(), ses, "db1", true)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("checkRoleWhetherDatabaseOwner success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:              sysAccountName,
			User:                rootName,
			DefaultRole:         moAdminRoleName,
			TenantID:            sysAccountID,
			UserID:              rootID,
			DefaultRoleID:       moAdminRoleID,
			useAllSecondaryRole: true,
		}
		ses.SetTenantInfo(tenant)

		sql := getSqlForGetOwnerOfDatabase(sysAccountID, "db1")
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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		sql := getSqlForGetOwnerOfDatabase(sysAccountID, "db1")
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

// TestVerifyViewPrivilegeForRoleHonorsTableSpellingGrant pins the enforcement
// of a SELECT grant stored on a view through the table spelling ("grant ...
// on table v" and the bare "grant ... on v"): the row is honored at the exact
// relation identity only, while table-class wildcard scopes stay distinct
// from view access.
func TestVerifyViewPrivilegeForRoleHonorsTableSpellingGrant(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 10001)
	const (
		roleID   = int64(77)
		dbName   = "db32444"
		viewName = "vw_legacy"
	)

	viewSweepSQL := func(p PrivilegeType) (string, string, string) {
		starStar := getSqlForCheckRoleHasTableLevelForStarStarWithObjType(objectTypeView, roleID, p)
		dbStar, err := getSqlForCheckRoleHasTableLevelForDatabaseStarWithObjType(ctx, objectTypeView, roleID, p, dbName)
		require.NoError(t, err)
		viewExact, err := getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, objectTypeView, roleID, p, dbName, viewName)
		require.NoError(t, err)
		return starStar, dbStar, viewExact
	}
	tableExactSQL := func(p PrivilegeType) string {
		sql, err := getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, objectTypeTable, roleID, p, dbName, viewName)
		require.NoError(t, err)
		return sql
	}
	keyMiss := func(bh *backgroundExecTest, sql string) {
		bh.sql2result[sql] = newMrsForRoleIdOfRole([][]interface{}{})
	}

	t.Run("table spelling grant on a view is enforced at the exact relation", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		starStar, dbStar, viewExact := viewSweepSQL(PrivilegeTypeSelect)
		tableExact := tableExactSQL(PrivilegeTypeSelect)
		for _, sql := range []string{starStar, dbStar, viewExact} {
			keyMiss(bh, sql)
		}
		bh.sql2result[tableExact] = newMrsForRoleIdOfRole([][]interface{}{{roleID}})

		yes, err := verifyViewPrivilegeForRole(ctx, bh, nil, nil, roleID, PrivilegeTypeSelect, dbName, viewName, false, false)
		require.NoError(t, err)
		require.True(t, yes)
		require.Equal(t, []string{starStar, dbStar, viewExact, tableExact}, bh.executedSQLs)
	})

	t.Run("view spelling grant keeps its own sweep", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		starStar, dbStar, viewExact := viewSweepSQL(PrivilegeTypeSelect)
		tableExact := tableExactSQL(PrivilegeTypeSelect)
		for _, sql := range []string{starStar, dbStar} {
			keyMiss(bh, sql)
		}
		bh.sql2result[viewExact] = newMrsForRoleIdOfRole([][]interface{}{{roleID}})
		keyMiss(bh, tableExact)

		yes, err := verifyViewPrivilegeForRole(ctx, bh, nil, nil, roleID, PrivilegeTypeSelect, dbName, viewName, false, false)
		require.NoError(t, err)
		require.True(t, yes)
		require.Equal(t, []string{starStar, dbStar, viewExact}, bh.executedSQLs)
	})

	t.Run("denial sweeps alternatives without table-class wildcard scopes", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		tableExactSQLs := make(map[string]struct{})
		for _, p := range privilegeAlternatives(PrivilegeTypeSelect, false) {
			starStar, dbStar, viewExact := viewSweepSQL(p)
			tableExact := tableExactSQL(p)
			for _, sql := range []string{starStar, dbStar, viewExact, tableExact} {
				keyMiss(bh, sql)
			}
			tableExactSQLs[tableExact] = struct{}{}
		}

		yes, err := verifyViewPrivilegeForRole(ctx, bh, nil, nil, roleID, PrivilegeTypeSelect, dbName, viewName, false, false)
		require.NoError(t, err)
		require.False(t, yes)
		require.Equal(t, 4*len(privilegeAlternatives(PrivilegeTypeSelect, false)), len(bh.executedSQLs))
		for _, sql := range bh.executedSQLs {
			if strings.Contains(sql, `obj_type = "table"`) {
				require.Contains(t, tableExactSQLs, sql)
			}
		}
	})
}

// TestVerifyViewPrivilegeForRoleTableSpellingGrantCachePromotion checks that a
// legacy table-class grant is cached under the view class, so repeated checks
// take the same cache path as a view-class grant.
func TestVerifyViewPrivilegeForRoleTableSpellingGrantCachePromotion(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 10001)
	const (
		roleID   = int64(77)
		dbName   = "db32444"
		viewName = "vw_legacy"
	)
	starStar := getSqlForCheckRoleHasTableLevelForStarStarWithObjType(objectTypeView, roleID, PrivilegeTypeSelect)
	dbStar, err := getSqlForCheckRoleHasTableLevelForDatabaseStarWithObjType(ctx, objectTypeView, roleID, PrivilegeTypeSelect, dbName)
	require.NoError(t, err)
	viewExact, err := getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, objectTypeView, roleID, PrivilegeTypeSelect, dbName, viewName)
	require.NoError(t, err)
	tableExact, err := getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, objectTypeTable, roleID, PrivilegeTypeSelect, dbName, viewName)
	require.NoError(t, err)

	cache := &privilegeCache{}
	bh := &backgroundExecTest{}
	bh.init()
	for _, sql := range []string{starStar, dbStar, viewExact} {
		bh.sql2result[sql] = newMrsForRoleIdOfRole([][]interface{}{})
	}
	bh.sql2result[tableExact] = newMrsForRoleIdOfRole([][]interface{}{{roleID}})

	yes, err := verifyViewPrivilegeForRole(ctx, bh, nil, cache, roleID, PrivilegeTypeSelect, dbName, viewName, true, false)
	require.NoError(t, err)
	require.True(t, yes)
	require.True(t, cache.has(objectTypeView, privilegeLevelDatabaseTable, dbName, viewName, PrivilegeTypeSelect))

	// The promoted entry answers the next check inside the view-class sweep;
	// the exact-relation catalog lookup does not run again.
	bh2 := &backgroundExecTest{}
	bh2.init()
	for _, sql := range []string{starStar, dbStar} {
		bh2.sql2result[sql] = newMrsForRoleIdOfRole([][]interface{}{})
	}
	yes2, err := verifyViewPrivilegeForRole(ctx, bh2, nil, cache, roleID, PrivilegeTypeSelect, dbName, viewName, true, false)
	require.NoError(t, err)
	require.True(t, yes2)
	require.Equal(t, []string{starStar, dbStar}, bh2.executedSQLs)
}

func TestGetRoleSetThatPrivilegeGrantedToWGOScopedCoverageEdges(t *testing.T) {
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(1001))
	roleID := int64(1001)

	t.Run("non table privilege falls back to unscoped query", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()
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
		bh := &backgroundExecTest{}
		bh.init()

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
		bh := &backgroundExecTest{}
		bh.init()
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

	t.Run("table ownership uses object type scoped ownership query", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeView)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeView)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("unsupported object type scoped privilege falls back to unscoped WGO sql", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		sql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(PrivilegeTypeCreateDatabase)
		bh.sql2result[sql] = newMrsForPrivilegeWGO([][]interface{}{{roleID}})

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeCreateDatabase, objectTypeView)
		require.NoError(t, err)
		require.True(t, roleSet.Contains(roleID))
	})

	t.Run("object type scoped exec error is returned", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeTable)
		bh.sql2err[sql] = moerr.NewInternalError(ctx, "object type scoped WGO failed")

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable)
		require.Error(t, err)
		require.Nil(t, roleSet)
	})

	t.Run("object type scoped get result error is returned", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		sql := getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(PrivilegeTypeTableOwnership), objectTypeTable)

		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjType(
			ctx, bh, PrivilegeTypeTableOwnership, objectTypeTable)
		require.Error(t, err)
		require.Nil(t, roleSet)
		require.Equal(t, sql, bh.currentSql)
	})

	t.Run("object type scoped row decode error is returned", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()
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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()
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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()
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
		dbStarLevelFragment := scopedGrantOptionPrivilegeLevelsSQL(privilegeLevelDatabaseStar)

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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()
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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()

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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()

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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()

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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()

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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()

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

		ses := newSes(nil, ctrl)
		ses.SetDatabaseName("db")

		bh := &backgroundExecTest{}
		bh.init()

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		ad := &tree.AlterDataBaseConfig{
			AccountName:    sysAccountName,
			DbName:         "db1",
			IsAccountLevel: false,
			UpdateConfig:   "0.7",
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		ad := &tree.AlterDataBaseConfig{
			AccountName:    sysAccountName,
			DbName:         "db1",
			IsAccountLevel: false,
			UpdateConfig:   "0.7",
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		ad := &tree.AlterDataBaseConfig{
			AccountName:    sysAccountName,
			IsAccountLevel: true,
			UpdateConfig:   "0.7",
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		stmt := &tree.CreateDatabase{
			Name: tree.Identifier("abc"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		stmt := &tree.DropDatabase{
			Name: tree.Identifier("abc"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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

func TestDoDropStage(t *testing.T) {
	convey.Convey("doDropStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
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

		ds := &tree.DropStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForDropStage(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropStage(ctx, ses, ds)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doDropStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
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

		ds := &tree.DropStage{
			IfNotExists: true,
			Name:        tree.Identifier("my_stage_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForDropStage(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropStage(ctx, ses, ds)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doDropStage fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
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

		ds := &tree.DropStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql = getSqlForDropStage(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropStage(ctx, ses, ds)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("doDropStage fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm := newTestRoutineManager(t, ctx)
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   "test_role",
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ds := &tree.DropStage{
			IfNotExists: true,
			Name:        tree.Identifier("my_stage_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForDropStage(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropStage(ctx, ses, ds)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestDoCreateStage(t *testing.T) {
	convey.Convey("doCreateStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		cs := &tree.CreateStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			Url:         "s3://load/files/",
			Credentials: tree.StageCredentials{
				Exist: false,
			},
			Status: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doCreateStage(ctx, ses, cs)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doCreateStage fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		cs := &tree.CreateStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			Url:         "s3://load/files/",
			Credentials: tree.StageCredentials{
				Exist: false,
			},
			Status: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		err := doCreateStage(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("doCreateStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		cs := &tree.CreateStage{
			IfNotExists: true,
			Name:        tree.Identifier("my_stage_test"),
			Url:         "file:///load/files/",
			Credentials: tree.StageCredentials{
				Exist: false,
			},
			Status: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doCreateStage(ctx, ses, cs)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doCreateStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		cs := &tree.CreateStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			Url:         "s3://load/files/",
			Credentials: tree.StageCredentials{
				Exist:       true,
				Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"},
			},
			Status: tree.StageStatus{
				Exist:  true,
				Option: tree.StageStatusDisabled,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doCreateStage(ctx, ses, cs)
		convey.So(err, convey.ShouldBeNil)
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldContainSubstring, "stage_status")
		convey.So(strings.Join(bh.executedSQLs, "\n"), convey.ShouldContainSubstring, "'disabled'")
	})

	convey.Convey("doCreateStage fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   "test_role",
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		cs := &tree.CreateStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			Url:         "s3://load/files/",
			Credentials: tree.StageCredentials{
				Exist: false,
			},
			Status: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doCreateStage(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestDoAlterStage(t *testing.T) {
	convey.Convey("doAlterStage combined options success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		as := &tree.AlterStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			UrlOption: tree.StageUrl{
				Exist: true,
				Url:   "s3://load/files/",
			},
			CredentialsOption: tree.StageCredentials{
				Exist:       true,
				Credentials: []string{"AWS_SECRET_KEY", "quoted'value"},
			},
			StatusOption: tree.StageStatus{
				Exist:  true,
				Option: tree.StageStatusEnabled,
			},
			Comment: tree.StageComment{
				Exist:   true,
				Comment: "quoted'comment",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		err := doAlterStage(ctx, ses, as)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doAlterStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		as := &tree.AlterStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			UrlOption: tree.StageUrl{
				Exist: false,
			},
			CredentialsOption: tree.StageCredentials{
				Exist:       true,
				Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"},
			},
			StatusOption: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		err := doAlterStage(ctx, ses, as)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doAlterStage success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		as := &tree.AlterStage{
			IfNotExists: true,
			Name:        tree.Identifier("my_stage_test"),
			UrlOption: tree.StageUrl{
				Exist: true,
				Url:   "s3://load/files/",
			},
			CredentialsOption: tree.StageCredentials{
				Exist: false,
			},
			StatusOption: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doAlterStage(ctx, ses, as)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doAlterStage fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		as := &tree.AlterStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			UrlOption: tree.StageUrl{
				Exist: true,
				Url:   "s3://load/files/",
			},
			CredentialsOption: tree.StageCredentials{
				Exist: false,
			},
			StatusOption: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doAlterStage(ctx, ses, as)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("doAlterStage IF EXISTS missing combined options is a no-op", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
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

		as := &tree.AlterStage{
			IfNotExists: true,
			Name:        tree.Identifier("my_stage_test"),
			UrlOption: tree.StageUrl{
				Exist: true,
				Url:   "s3://load/files/",
			},
			CredentialsOption: tree.StageCredentials{
				Exist:       true,
				Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"},
			},
			StatusOption: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doAlterStage(ctx, ses, as)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doAlterStage fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   "test_role",
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		as := &tree.AlterStage{
			IfNotExists: false,
			Name:        tree.Identifier("my_stage_test"),
			UrlOption: tree.StageUrl{
				Exist: false,
			},
			CredentialsOption: tree.StageCredentials{
				Exist:       true,
				Credentials: []string{"AWS_KEY_ID", "1a2b3c", "AWS_SECRET_KEY", "4x5y6z"},
			},
			StatusOption: tree.StageStatus{
				Exist: false,
			},
			Comment: tree.StageComment{
				Exist: false,
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckStage(ctx, "my_stage_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		err := doAlterStage(ctx, ses, as)
		convey.So(err, convey.ShouldNotBeNil)
	})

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

		ioses, err := NewIOSessionWithOptions(tConn, pu, "", WithIOSessionAllocator(NewLeakCheckAllocator()))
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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		setPu("", pu)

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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		rst, err := checkSnapShotExistOrNot(ctx, bh, "snapshot_test")
		convey.So(err, convey.ShouldBeNil)
		convey.So(rst, convey.ShouldBeFalse)
	})
}

func TestShouldInvalidateTimestampSnapshotBindings(t *testing.T) {
	const query = "select snapshot_id from mo_catalog.mo_snapshots where ts = 123 " +
		"order by snapshot_id for update;"
	newSnapshotIDs := func(ids ...string) *MysqlResultSet {
		result := &MysqlResultSet{}
		column := &MysqlColumn{}
		column.SetName("snapshot_id")
		column.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		result.AddColumn(column)
		for _, id := range ids {
			result.AddRow([]interface{}{id})
		}
		return result
	}

	for _, tc := range []struct {
		name       string
		ids        []string
		queryErr   error
		invalidate bool
	}{
		{name: "last snapshot", ids: []string{"dropped"}, invalidate: true},
		{name: "another snapshot retains timestamp", ids: []string{"dropped", "retained"}},
		{name: "catalog row already absent", invalidate: true},
		{name: "catalog error", queryErr: errors.New("snapshot catalog unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[query] = newSnapshotIDs(tc.ids...)
			bh.sql2err[query] = tc.queryErr

			invalidate, err := shouldInvalidateTimestampSnapshotBindings(
				context.Background(), bh, "dropped", 123)
			if tc.queryErr != nil {
				require.ErrorIs(t, err, tc.queryErr)
				require.False(t, invalidate)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.invalidate, invalidate)
			require.Equal(t, []string{query}, bh.executedSQLs)
		})
	}
}

func TestDoDropSnapshot(t *testing.T) {
	convey.Convey("doDropSnapshot success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()
		registerEmptyHistoricalLineageResults(bh)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

		ds := &tree.DropSnapShot{
			IfExists: false,
			Name:     tree.Identifier("snapshot_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql = fmt.Sprintf(
			"select kind from mo_catalog.mo_snapshots where sname = '%s' order by snapshot_id limit 1",
			string(ds.Name),
		)
		bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{})

		sql = getSqlForDropSnapshot(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropSnapshot(ctx, ses, ds)
		convey.So(err, convey.ShouldBeNil)
		convey.So(bh.executedSQLs, convey.ShouldContain, historicalAlterLineageMetadataSQL())
	})

	convey.Convey("doDropSnapshot success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()
		registerEmptyHistoricalLineageResults(bh)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

		ds := &tree.DropSnapShot{
			IfExists: true,
			Name:     tree.Identifier("snapshot_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql = fmt.Sprintf(
			"select kind from mo_catalog.mo_snapshots where sname = '%s' order by snapshot_id limit 1",
			string(ds.Name),
		)
		bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{})

		sql = getSqlForDropSnapshot(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropSnapshot(ctx, ses, ds)
		convey.So(err, convey.ShouldBeNil)
	})

	convey.Convey("doDropSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

		ds := &tree.DropSnapShot{
			IfExists: false,
			Name:     tree.Identifier("snapshot_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql = getSqlForDropSnapshot(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropSnapshot(ctx, ses, ds)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("doDropSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   "test_role",
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ds := &tree.DropSnapShot{
			IfExists: true,
			Name:     tree.Identifier("snapshot_test"),
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{
			{0, 0},
		})
		bh.sql2result[sql] = mrs

		sql = getSqlForDropSnapshot(string(ds.Name))
		mrs = newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doDropSnapshot(ctx, ses, ds)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestDoCreateSnapshot(t *testing.T) {
	// The fixtures below replace NewBackgroundExec with backgroundExecTest. Keep
	// the test independent of any service-global InternalSQLExecutor installed
	// by another fixture, and restore the runtime state after the test.
	rt := moruntime.ServiceRuntime("")
	oldExecutor, hadOldExecutor := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	if hadOldExecutor {
		require.True(t, rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, oldExecutor))
	}
	t.Cleanup(func() {
		if hadOldExecutor {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, oldExecutor)
			return
		}
		if currentExecutor, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor); ok {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, currentExecutor)
		}
	})

	convey.Convey("doCreateSnapshot success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		oldNewBackgroundExec := NewBackgroundExec
		defer func() { NewBackgroundExec = oldNewBackgroundExec }()
		var forcedPessimisticRC bool
		NewBackgroundExec = func(_ context.Context, _ FeSession, opts ...*BackgroundExecOption) BackgroundExec {
			forcedPessimisticRC = len(opts) == 1 && opts[0] != nil && opts[0].forcePessimisticRC
			return bh
		}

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
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELCLUSTER,
				},
				ObjName: "",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldBeNil)
		convey.So(forcedPessimisticRC, convey.ShouldBeTrue)

		commitErr := errors.New("snapshot commit conflict")
		bh.sql2err["commit;"] = commitErr
		err = doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldEqual, commitErr)
	})

	// non-system tenant can't create cluster level snapshot
	convey.Convey("doCreateSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELCLUSTER,
				},
				ObjName: "",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})

	// system tenant create account level snapshot for other tenant
	convey.Convey("doCreateSnapshot success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELACCOUNT,
				},
				ObjName: "acc1",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql2, _ := getSqlForCheckTenant(ctx, "acc1")
		mrs2 := newMrsForPasswordOfUser([][]interface{}{{1}})
		bh.sql2result[sql2] = mrs2

		quotaErr := mockSnapshotQuotaResult(bh, "acc1", 1, tree.SNAPSHOTLEVELACCOUNT.String())
		convey.So(quotaErr, convey.ShouldBeNil)

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldBeNil)
	})

	// non-system tenant can't create acccount level snapshot for other tenant
	convey.Convey("doCreateSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELACCOUNT,
				},
				ObjName: "acc1",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql2, _ := getSqlForCheckTenant(ctx, "acc1")
		mrs2 := newMrsForPasswordOfUser([][]interface{}{{1}})
		bh.sql2result[sql2] = mrs2

		quotaErr := mockSnapshotQuotaResult(bh, tenant.Tenant, tenant.TenantID, tree.SNAPSHOTLEVELACCOUNT.String())
		convey.So(quotaErr, convey.ShouldBeNil)

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})

	// no-admin user can't create acccount level snapshot for himself tenant
	convey.Convey("doCreateSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		pu.SV.KillRountinesInterval = 0
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_account",
			User:          rootName,
			DefaultRole:   "test_role",
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELACCOUNT,
				},
				ObjName: "test_account",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		sql2, _ := getSqlForCheckTenant(ctx, "acc1")
		mrs2 := newMrsForPasswordOfUser([][]interface{}{{1}})
		bh.sql2result[sql2] = mrs2

		quotaErr := mockSnapshotQuotaResult(bh, tenant.Tenant, tenant.TenantID, tree.SNAPSHOTLEVELACCOUNT.String())
		convey.So(quotaErr, convey.ShouldBeNil)

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})

	// system tenant  create account level snapshot for other tenant
	// but the snapshot name already exists
	convey.Convey("doCreateSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELACCOUNT,
				},
				ObjName: "acc1",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{{1}})
		bh.sql2result[sql] = mrs

		sql2, _ := getSqlForCheckTenant(ctx, "acc1")
		mrs2 := newMrsForPasswordOfUser([][]interface{}{{1}})
		bh.sql2result[sql2] = mrs2

		quotaErr := mockSnapshotQuotaResult(bh, tenant.Tenant, tenant.TenantID, tree.SNAPSHOTLEVELACCOUNT.String())
		convey.So(quotaErr, convey.ShouldBeNil)

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})

	// system tenant  create account level snapshot for other tenant
	// but the account not exists
	convey.Convey("doCreateSnapshot fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()
		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator
		cs := &tree.CreateSnapShot{
			IfNotExists: false,
			Name:        tree.Identifier("snapshot_test"),
			Object: tree.ObjectInfo{
				SLevel: tree.SnapshotLevelType{
					Level: tree.SNAPSHOTLEVELACCOUNT,
				},
				ObjName: "acc1",
			},
		}

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql, _ := getSqlForCheckSnapshot(ctx, "snapshot_test")
		mrs := newMrsForPasswordOfUser([][]interface{}{{}})
		bh.sql2result[sql] = mrs

		sql2, _ := getSqlForCheckTenant(ctx, "acc1")
		mrs2 := newMrsForPasswordOfUser([][]interface{}{{1}})
		bh.sql2result[sql2] = mrs2

		quotaErr := mockSnapshotQuotaResult(bh, tenant.Tenant, tenant.TenantID, tree.SNAPSHOTLEVELACCOUNT.String())
		convey.So(quotaErr, convey.ShouldBeNil)

		err := doCreateSnapshot(ctx, ses, cs)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestCheckTimeStampValid(t *testing.T) {
	convey.Convey("checkTimeStampValid success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		sql := getSqlForCheckSnapshotTs(1713235646865937000)
		mrs := newMrsForPasswordOfUser([][]interface{}{})
		bh.sql2result[sql] = mrs

		valid, err := checkTimeStampValid(ctx, ses, 1713235646865937000)
		convey.So(err, convey.ShouldBeNil)
		convey.So(valid, convey.ShouldBeFalse)
	})

	convey.Convey("checkTimeStampValid success", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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

		//no result set
		bh.sql2result["begin;"] = nil
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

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
		ret, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		convey.ShouldBeFalse(ret, false)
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
		_, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("determineUserHasPrivilegeSet error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		privStub := gostub.Stub(&checkPrivilegeInCache, func(ctx context.Context, ses *Session, priv *privilege, enableCache bool) (bool, error) {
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

		priv := determinePrivilegeSetOfStatement(&tree.CreateTable{})
		_, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		convey.So(err, convey.ShouldNotBeNil)
	})

	convey.Convey("determineUserHasPrivilegeSet error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		privStub := gostub.Stub(&checkPrivilegeInCache, func(ctx context.Context, ses *Session, priv *privilege, enableCache bool) (bool, error) {
			return true, nil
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
		ret, _, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		convey.ShouldBeFalse(ret, false)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_determineUserCanGrantRolesToOthers(t *testing.T) {
	//gotRet, gotStats, err := determineUserCanGrantRolesToOthers(tt.args.ctx, tt.args.ses, tt.args.fromRoles)

	convey.Convey("determineUserCanGrantRolesToOthers error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		lasStub := gostub.Stub(&loadAllSecondaryRoles, func(ctx context.Context, bh BackgroundExec, account *TenantInfo, roleSetOfCurrentUser *btree.Set[int64]) error {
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
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("db")

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowAccounts{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("db")

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)

	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowAccountUpgrade{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("db")
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.ShowLogserviceReplicas{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("db")
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})

	convey.Convey("Test authenticateUserCanExecuteStatementWithObjectTypeNone", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		stmt := &tree.UpgradeStatement{}

		priv := determinePrivilegeSetOfStatement(stmt)
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("db")
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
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
		ses := newSes(priv, ctrl)
		ses.SetDatabaseName("db")
		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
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

func Test_determinePrivilegeSetOfStatement_ShowRules(t *testing.T) {
	stmt := &tree.ShowRules{RoleName: "r1"}
	priv := determinePrivilegeSetOfStatement(stmt)

	require.Equal(t, privilegeKindGeneral, priv.kind)
	require.Equal(t, objectTypeAccount, priv.objectType())
	require.True(t, priv.canExecInRestricted)

	seen := make(map[PrivilegeType]bool)
	for _, entry := range priv.entries {
		seen[entry.privilegeId] = true
	}
	require.True(t, seen[PrivilegeTypeAlterRole])
	require.True(t, seen[PrivilegeTypeAccountAll])
}

func Test_authenticateShowRulesRequiresAlterRole(t *testing.T) {
	stmt := &tree.ShowRules{RoleName: "r1"}
	priv := determinePrivilegeSetOfStatement(stmt)

	convey.Convey("ordinary role without alter role cannot show rules", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := [][]interface{}{}
		roleIdsInMoRoleGrant := []int{0}
		rowsOfMoRoleGrant := [][]interface{}{}

		sql2result := makeSql2ExecResult(0, rowsOfMoUserGrant,
			roleIdsInMoRolePrivs, priv.entries, rowsOfMoRolePrivs,
			roleIdsInMoRoleGrant, rowsOfMoRoleGrant)

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(
			ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeFalse)
	})

	convey.Convey("role with alter role can show rules", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newSes(priv, ctrl)

		rowsOfMoUserGrant := [][]interface{}{
			{0, false},
		}
		roleIdsInMoRolePrivs := []int{0}
		rowsOfMoRolePrivs := make([][][][]interface{}, len(roleIdsInMoRolePrivs))
		for i := 0; i < len(roleIdsInMoRolePrivs); i++ {
			rowsOfMoRolePrivs[i] = make([][][]interface{}, len(priv.entries))
		}
		// AlterRole granted; AccountAll not granted.
		rowsOfMoRolePrivs[0][0] = [][]interface{}{
			{int64(PrivilegeTypeAlterRole), false},
		}
		rowsOfMoRolePrivs[0][1] = [][]interface{}{}

		roleIdsInMoRoleGrant := []int{0}
		rowsOfMoRoleGrant := [][][]interface{}{{}}

		sql2result := makeSql2ExecResult2(0, rowsOfMoUserGrant, roleIdsInMoRolePrivs,
			priv.entries, rowsOfMoRolePrivs, roleIdsInMoRoleGrant, rowsOfMoRoleGrant, nil, nil)

		bh := newBh(ctrl, sql2result)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(
			ses.GetTxnHandler().GetTxnCtx(), ses, stmt)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ok, convey.ShouldBeTrue)
	})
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

		bh := &backgroundExecTest{}
		bh.init()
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
		require.Contains(t, inserts[0], `values (3001,"reader","table",10002,30,"select","d.t",2001,`)
		require.Contains(t, inserts[0], ",true);")
		require.Contains(t, inserts[1], `values (3002,"writer","table",10002,31,"insert","t",2001,`)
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
		require.Contains(t, inserts[0], `values (3001,"reader","table",10002,30,"select","d.t",2003,`)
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
			require.Contains(t, inserts[0], `values (3001,"reader","table",10002,30,"select","d.t",2001,`)
		})
	}
}

func TestCloneTargetTableExists(t *testing.T) {
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(1001))

	t.Run("returns true when target table exists", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		checkSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2result[checkSQL] = newMrsForCheckDatabaseTable([][]interface{}{{int64(10002)}})

		exists, err := cloneTargetTableExists(ctx, bh, "dst_db", "dst_tbl", 1001)
		require.NoError(t, err)
		require.True(t, exists)
	})

	t.Run("returns false when target table does not exist", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		checkSQL, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, "dst_db", "dst_tbl", 1001, timestamp.Timestamp{})
		require.NoError(t, err)
		bh.sql2result[checkSQL] = newMrsForCheckDatabaseTable(nil)

		exists, err := cloneTargetTableExists(ctx, bh, "dst_db", "dst_tbl", 1001)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("returns catalog lookup error", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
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

func TestLogicalViewPrivilegeCoverage(t *testing.T) {
	step := func(name string, ts int64, tenant uint32) *plan.ViewStep {
		snapshot := &plan.Snapshot{Tenant: &plan.SnapshotTenant{TenantID: tenant}}
		if ts != 0 {
			snapshot.TS = &timestamp.Timestamp{PhysicalTime: ts}
		}
		return &plan.ViewStep{DatabaseName: "db", ViewName: name, Snapshot: snapshot}
	}
	outer, inner := step("outer", 0, 0), step("inner", 42, 0)
	otherTime, otherTenant := step("inner", 43, 0), step("inner", 42, 1)
	otherLogical := step("inner", 42, 0)
	otherLogical.Snapshot.TS.LogicalTime = 1
	otherGrant := step("inner", 42, 0)
	otherGrant.SubscriptionName = "subscription"
	provenance := step("inner", 42, 0)
	provenance.Snapshot.ExtraInfo = &plan.SnapshotExtraInfo{Name: "alias"}
	ref := func(path ...*plan.ViewStep) *plan.ViewReference { return &plan.ViewReference{ViewPath: path} }
	physical := privilegeTipsArray{{typ: PrivilegeTypeSelect, viewPath: []*plan.ViewStep{outer, inner}}}
	for _, tc := range []struct {
		name       string
		physical   privilegeTipsArray
		references []*plan.ViewReference
		want       [][]*plan.ViewStep
	}{
		{name: "plain select"},
		{name: "constant nested", references: []*plan.ViewReference{ref(outer), ref(outer, inner)}, want: [][]*plan.ViewStep{{outer, inner}}},
		{name: "scan covers complete path", physical: physical, references: []*plan.ViewReference{ref(outer), ref(outer, inner)}},
		{name: "unscanned sibling", physical: physical, references: []*plan.ViewReference{ref(outer, step("sibling", 0, 0))}, want: [][]*plan.ViewStep{{outer, step("sibling", 0, 0)}}},
		{name: "distinct outer role path", references: []*plan.ViewReference{ref(outer, inner), ref(step("other", 0, 0), inner)}, want: [][]*plan.ViewStep{{outer, inner}, {step("other", 0, 0), inner}}},
		{name: "duplicate", references: []*plan.ViewReference{ref(outer), ref(outer)}, want: [][]*plan.ViewStep{{outer}}},
		{name: "inner timestamp differs", physical: physical, references: []*plan.ViewReference{ref(outer, otherTime)}, want: [][]*plan.ViewStep{{outer, otherTime}}},
		{name: "inner tenant differs", physical: physical, references: []*plan.ViewReference{ref(outer, otherTenant)}, want: [][]*plan.ViewStep{{outer, otherTenant}}},
		{name: "inner logical timestamp differs", physical: physical, references: []*plan.ViewReference{ref(outer, otherLogical)}, want: [][]*plan.ViewStep{{outer, otherLogical}}},
		{name: "grant namespace differs", physical: physical, references: []*plan.ViewReference{ref(outer, otherGrant)}, want: [][]*plan.ViewStep{{outer, otherGrant}}},
		{name: "snapshot alias is equivalent", physical: physical, references: []*plan.ViewReference{ref(outer, provenance)}},
		{name: "literal timestamp identifier", references: []*plan.ViewReference{ref(step("v@ts=42", 0, 0))}, want: [][]*plan.ViewStep{{step("v@ts=42", 0, 0)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &plan.Query{ViewReferences: tc.references}
			original := plan2.DeepCopyQuery(q)
			tips, err := appendLogicalViewPrivilegeTips(tc.physical, q)
			require.NoError(t, err)
			require.Len(t, tips, len(tc.physical)+len(tc.want))
			for i, path := range tc.want {
				tip := tips[len(tc.physical)+i]
				require.Equal(t, objectTypeView, tip.objType)
				require.Equal(t, PrivilegeTypeSelect, tip.typ)
				require.Equal(t, path, tip.viewPath)
			}
			require.Equal(t, original.ViewReferences, q.ViewReferences, "authorization must not mutate cached binding contexts")
		})
	}
	for _, reference := range []*plan.ViewReference{nil, {}, ref(nil), ref(&plan.ViewStep{DatabaseName: "db", ViewName: "v"}), ref(&plan.ViewStep{DatabaseName: "db", ViewName: "v", Snapshot: &plan.Snapshot{}})} {
		_, err := appendLogicalViewPrivilegeTips(physical, &plan.Query{ViewReferences: []*plan.ViewReference{reference}})
		require.Error(t, err, "malformed logical metadata must not disappear behind physical coverage")
	}
}

func TestCompoundObjectPrivilegesDoNotAuthorizeSibling(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	t.Cleanup(ses.Close)
	ses.SetTenantInfo(getDefaultAccount())
	cache := ses.GetPrivilegeCache()
	tips := privilegeTipsArray{
		{typ: PrivilegeTypeSelect, objType: objectTypeTable, databaseName: "app", tableName: "owned"},
		{typ: PrivilegeTypeSelect, objType: objectTypeTable, databaseName: "app", tableName: "protected"},
	}
	priv := &privilege{objType: objectTypeTable}
	convertPrivilegeTipsToPrivilege(priv, tips)
	require.Len(t, priv.entries, 1)
	cache.add(objectTypeTable, privilegeLevelDatabaseTable, "app", "owned", PrivilegeTypeTableOwnership)
	allowed, err := checkPrivilegeInCache(t.Context(), ses, priv, true)
	require.NoError(t, err)
	require.False(t, allowed)
	cache.add(objectTypeTable, privilegeLevelDatabaseTable, "app", "protected", PrivilegeTypeTableAll)
	allowed, err = checkPrivilegeInCache(t.Context(), ses, priv, true)
	require.NoError(t, err)
	require.True(t, allowed, "object-level alternatives still authorize each object")
}

// TestIsSysOnlyCatalogRelationSQL keeps the classification the sys-only
// catalog DDLs depend on, byte for byte. The general-tenant account
// initialization skips exactly these statements, and
// isPublicationSharedSystemRelation builds its shared-relation set from the
// complement, so one case-swapped prefix turns a system-owned relation into
// per-tenant state (the round-15 review caught MoCatalogMoIndexUpdateDDL
// exactly this way: its statement opens with uppercase CREATE TABLE while
// the extraction wrote the lowercase literal). The assertions run against the
// real predefined constants, not restated strings, so a future rewriting of
// either side has to keep the pair consistent.
func TestIsSysOnlyCatalogRelationSQL(t *testing.T) {
	// sys-only: only the system account is initialized with these relations
	require.True(t, isSysOnlyCatalogRelationSQL(MoCatalogMoAccountDDL),
		"mo_account stays with the system account")
	require.True(t, isSysOnlyCatalogRelationSQL(MoCatalogMoPubsDDL),
		"mo_pubs stays with the system account")
	require.True(t, isSysOnlyCatalogRelationSQL(MoCatalogMoTableStatsDDL),
		"mo_table_stats stays with the system account")
	require.True(t, isSysOnlyCatalogRelationSQL(MoCatalogMoIndexUpdateDDL),
		"the uppercase MoCatalogMoIndexUpdateDDL classifies sys-only: a lowercase prefix literal misses its case-sensitive CREATE TABLE and the DDL would run for every general tenant")
	// per-tenant: initialized for every new account, so it must not classify
	// sys-only or general-tenant initialization would stop creating it
	require.False(t, isSysOnlyCatalogRelationSQL(MoCatalogMoUserDDL),
		"mo_user is created for every account")
	// the checks are case-sensitive by design: the DDL constants define the
	// exact statements that run, and this documents that only the uppercase
	// form of the index-update statement matches
	require.False(t, isSysOnlyCatalogRelationSQL("create table mo_catalog.mo_index_update (x int)"),
		"the lowercase spelling is not the statement upstream skips tenants for")
}

func TestExtensionPrivilegeClassification(t *testing.T) {
	for _, stmt := range []tree.Statement{&tree.CreateExtension{}, &tree.LoadExtension{}} {
		t.Run(stmt.GetStatementType(), func(t *testing.T) {
			priv := determinePrivilegeSetOfStatement(stmt)
			require.Equal(t, objectTypeNone, priv.objectType())
			require.Equal(t, privilegeKindNone, priv.kind)
			require.Empty(t, priv.entries)
			require.True(t, priv.canExecInRestricted)
			require.False(t, priv.canExecInPasswordExpired)
		})
	}
}

func TestFlushPrivilegesAuthorization(t *testing.T) {
	stmt := &tree.FlushPrivileges{}
	priv := determinePrivilegeSetOfStatement(stmt)
	require.Equal(t, objectTypeNone, priv.objectType())
	require.Equal(t, privilegeKindSpecial, priv.privilegeKind())
	for _, tc := range []struct {
		tenant, role string
		allowed      bool
	}{
		{"sys", "moadmin", true}, {"tenant_a", "accountadmin", true},
		{"sys", "accountadmin", false}, {"tenant_a", "moadmin", false},
		{"tenant_a", "public", false}, {"sys", "public", false},
	} {
		t.Run(tc.tenant+"/"+tc.role, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newSes(priv, ctrl)
			ses.SetTenantInfo(&TenantInfo{Tenant: tc.tenant, DefaultRole: tc.role})
			ok, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, stmt)
			require.NoError(t, err)
			require.Equal(t, tc.allowed, ok)
		})
	}
}

func TestFlushPrivilegesTransactionAndPrepare(t *testing.T) {
	stmt := &tree.FlushPrivileges{}
	ok, err := statementCanBeExecutedInUncommittedTransaction(context.Background(), nil, stmt)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, NeedToBeCommittedInActiveTransaction(stmt))
	_, err = createPrepareStmtInSession(&ExecCtx{reqCtx: context.Background()}, nil, nil, "flush privileges", nil, stmt)
	require.Error(t, err)
}

func TestUnusedTableChangesWindowDiagnosticsAndCatalogValidation(t *testing.T) {
	ctx := t.Context()
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
		"select 1 from nation window w as (order by (select count(*) from table_changes('tpch', 'region', '', '1-0')))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	for _, prepare := range []bool{false, true} {
		compiler := plan2.NewMockCompilerContext(true, newPlanTestProcess(t))
		query, err := plan2.NewBaseOptimizer(compiler).Optimize(stmt, prepare, nil)
		require.NoError(t, err)
		handler := &marshalPlanHandler{query: query}
		_, stats := handler.Stats(ctx, nil)
		require.Zero(t, stats.RowsRead)
		require.Zero(t, stats.BytesScan)

		built := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
		for _, bump := range []uint32{0, 1} {
			validatedSource := false
			changed, err := checkModify(built, func(db, name string, snapshot *plan.Snapshot, _ *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
				require.NotEmpty(t, name)
				ref, def, err := compiler.Resolve(db, name, snapshot, nil)
				if name == "region" {
					validatedSource = true
					def.Version += bump
				}
				return ref, def, err
			})
			require.NoError(t, err)
			require.True(t, validatedSource)
			require.Equal(t, bump != 0, changed)
		}
	}
}

func TestStoredSQLRadixDefinitionPolicy(t *testing.T) {
	for _, tc := range []struct {
		body, mode   string
		radix, power bool
	}{
		{"cast(X'41' as decimal(6,4))", "", true, false},
		{"select power(cast(b'1000001' as decimal(6,4)), 1)", "", true, true},
		{"select cast(0x0041 as decimal(6,4))", "", true, false},
		{"select CAST(0b1000001 AS DECIMAL(6,4))", "", true, false},
		{"select \"cast(X'41' as decimal(6,4))\"", "", false, false},
		{"select `a`.`x` from t as a", "", false, false},
		{"/* X'41' */ select $1", "", false, false},
		{"select 1; select cast(X'41' as decimal(6,4))", "", true, false},
	} {
		t.Run(tc.body, func(t *testing.T) {
			raw := encodeSQLUdfDefinitionBody(tc.body, tc.mode)
			sql, power, radix := function.DecodeSQLUdfBodyWithRadix(raw)
			require.Equal(t, tc.body, sql)
			require.Equal(t, tc.power, power)
			require.Equal(t, tc.radix, radix)
			if !tc.power && !tc.radix {
				require.Equal(t, tc.body, raw)
			}
			sql, legacyPower, magnitude := function.DecodeUdfCatalogBodyWithRadix("sql", raw)
			require.Equal(t, tc.body, sql)
			require.Equal(t, !tc.power, legacyPower)
			require.Equal(t, tc.radix, magnitude)
			sql, legacyPower, magnitude = function.DecodeUdfCatalogBodyWithRadix("sql", tc.body)
			require.Equal(t, tc.body, sql)
			require.True(t, legacyPower)
			require.False(t, magnitude)
		})
	}
}

func TestStoredProcedureRadixDefinitionPolicy(t *testing.T) {
	for _, tc := range []struct {
		body, mode string
		magnitude  bool
	}{
		{"begin prepare s from 'select cast(0x41 as decimal(6,4))'; execute s; end", "", true},
		{"begin prepare s from @runtime_sql; execute s; end", "", true},
		{"begin select cast(x'41' as decimal(6,4)); end", "", true},
		{"begin select 'prepare s from @sql'; end", "", false},
		{"/* prepare */ begin select 1; end", "", false},
		// BEGIN followed by a comment yields a scanner error; keep the
		// existing conservative marker instead of risking a false negative.
		{"begin /* prepare */ select 1; end", "", true},
		{"begin execute retained; end", "", false},
	} {
		t.Run(tc.body, func(t *testing.T) {
			encoded := function.EncodeSQLRadixBody(tc.body, plan2.SQLProcedureBodyReferencesRadix(tc.body, tc.mode))
			body, magnitude := function.DecodeSQLRadixBody(encoded)
			require.Equal(t, tc.body, body)
			require.Equal(t, tc.magnitude, magnitude)
			// Released catalog text remains marker-free.
			_, historicalMagnitude := function.DecodeSQLRadixBody(tc.body)
			require.False(t, historicalMagnitude)
		})
	}
}

type sqlUDFArgumentCompiler struct{ *plan2.MockCompilerContext }

func (c *sqlUDFArgumentCompiler) ResolveUdf(name string, args []*plan.Expr) (*function.Udf, error) {
	if name == "f_discard" {
		return &function.Udf{Body: "1", Language: string(tree.SQL)}, nil
	}
	return c.MockCompilerContext.ResolveUdf(name, args)
}

func TestSQLUDFArgumentSelectPrivilege(t *testing.T) {
	for _, sql := range []string{
		"select f_discard((select r_regionkey from region))",
		"select exists(select f_discard((select r_regionkey from region)) from nation)",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			compiler := &sqlUDFArgumentCompiler{plan2.NewMockCompilerContext(true, newPlanTestProcess(t))}
			query, err := plan2.NewBaseOptimizer(compiler).Optimize(stmt, false, nil)
			require.NoError(t, err)
			tips, err := extractPrivilegeTipsFromPlan(&plan.Plan{Plan: &plan.Plan_Query{Query: query}})
			require.NoError(t, err)
			found := false
			for _, tip := range tips {
				if tip.tableName == "region" {
					require.Equal(t, PrivilegeTypeSelect, tip.typ)
					require.Equal(t, objectTypeTable, tip.objType)
					require.Equal(t, "tpch", tip.databaseName)
					found = true
				}
			}
			require.True(t, found)
		})
	}
}
