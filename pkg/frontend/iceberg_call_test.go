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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/maintenance"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

var _ IcebergMaintenanceCallExecutor = IcebergMaintenanceProcedureExecutor{}

func TestParseIcebergBuiltinCallForFrontendSelfHandle(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "call iceberg_rewrite_data_files('ksa_gold.sales.orders', 'ref=main,target_file_size=268435456')", 1)
	if err != nil {
		t.Fatalf("parse Iceberg CALL: %v", err)
	}
	call, ok := stmt.(*tree.CallStmt)
	if !ok {
		t.Fatalf("expected CallStmt, got %T", stmt)
	}
	parsed, ok, err := parseIcebergBuiltinCall(context.Background(), call)
	if err != nil {
		t.Fatalf("parse frontend Iceberg CALL: %v", err)
	}
	if !ok {
		t.Fatalf("expected Iceberg builtin call")
	}
	if parsed.Parsed.Operation != maintenance.OperationRewriteDataFiles ||
		parsed.Parsed.TargetID.Catalog != "ksa_gold" ||
		parsed.Parsed.TargetID.Namespace != "sales" ||
		parsed.Parsed.TargetID.Table != "orders" ||
		parsed.Parsed.Options["ref"] != "main" {
		t.Fatalf("unexpected parsed Iceberg CALL: %+v", parsed)
	}
}

func TestParseIcebergRegisterAccessCallForFrontendSelfHandle(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "call iceberg_register_access('tiera', 'account_id=1,external_principal=local,endpoint=localhost,region=us-east-1,bucket=mo-iceberg,policy_state=disabled')", 1)
	if err != nil {
		t.Fatalf("parse Iceberg access CALL: %v", err)
	}
	call := stmt.(*tree.CallStmt)
	parsed, ok, err := parseIcebergBuiltinCall(context.Background(), call)
	if err != nil {
		t.Fatalf("parse frontend Iceberg access CALL: %v", err)
	}
	if !ok {
		t.Fatalf("expected Iceberg builtin call")
	}
	if parsed.Name != icebergRegisterAccessProcedure || parsed.Target != "tiera" ||
		parsed.Parsed.Options["account_id"] != "1" ||
		parsed.Parsed.Options["external_principal"] != "local" ||
		parsed.Parsed.Options["policy_state"] != "disabled" {
		t.Fatalf("unexpected parsed Iceberg access CALL: %+v", parsed)
	}
}

func TestParseIcebergUnregisterAccessCallForFrontendSelfHandle(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "call iceberg_unregister_access('tiera')", 1)
	if err != nil {
		t.Fatalf("parse Iceberg access unregister CALL: %v", err)
	}
	call := stmt.(*tree.CallStmt)
	parsed, ok, err := parseIcebergBuiltinCall(context.Background(), call)
	if err != nil {
		t.Fatalf("parse frontend Iceberg access unregister CALL: %v", err)
	}
	if !ok {
		t.Fatalf("expected Iceberg builtin call")
	}
	if parsed.Name != icebergUnregisterAccessProcedure || parsed.Target != "tiera" || parsed.Options != "" {
		t.Fatalf("unexpected parsed Iceberg access unregister CALL: %+v", parsed)
	}
}

type icebergAccessBackgroundExec struct {
	backgroundExecTest
	checkContext func(context.Context, string)
	onClose      func()
}

func (bh *icebergAccessBackgroundExec) Exec(ctx context.Context, sql string) error {
	bh.checkContext(ctx, sql)
	return bh.backgroundExecTest.Exec(ctx, sql)
}

func (bh *icebergAccessBackgroundExec) Close() {
	if bh.onClose != nil {
		bh.onClose()
	}
}

func setupIcebergAccessCrossAccountTest(t *testing.T) (context.Context, *Session, *icebergAccessBackgroundExec) {
	t.Helper()
	const callerUserID = 11
	const targetAccountID = 9
	ctx, cancel := context.WithCancel(defines.AttachAccount(context.Background(), sysAccountID, callerUserID, moAdminRoleID))
	t.Cleanup(cancel)
	ses := &Session{}
	ses.SetAccountId(sysAccountID)
	tenant := &TenantInfo{Tenant: sysAccountName, User: "sysadmin", UserID: callerUserID, DefaultRole: moAdminRoleName}
	ses.SetTenantInfo(tenant)
	t.Cleanup(func() {
		if accountID, err := defines.GetAccountId(ctx); err != nil || accountID != sysAccountID {
			t.Errorf("caller context account = %d, err = %v", accountID, err)
		}
		if ses.GetAccountId() != sysAccountID || ses.GetTenantInfo() != tenant || !tenant.IsMoAdminRole() || tenant.GetUserID() != callerUserID {
			t.Error("caller session identity changed")
		}
	})
	bh := &icebergAccessBackgroundExec{checkContext: func(txnCtx context.Context, step string) {
		t.Helper()
		if accountID, err := defines.GetAccountId(txnCtx); err != nil || accountID != targetAccountID {
			t.Errorf("%s: transaction account = %d, err = %v, want %d", step, accountID, err, targetAccountID)
		}
		if defines.GetUserId(txnCtx) != callerUserID || txnCtx.Value(defines.RoleIDKey{}) != ctx.Value(defines.RoleIDKey{}) || txnCtx.Done() != ctx.Done() {
			t.Errorf("%s: transaction context lost caller user, role, or cancellation", step)
		}
	}}
	bh.init()
	stub := gostub.Stub(&NewBackgroundExec, func(txnCtx context.Context, _ FeSession, _ ...*BackgroundExecOption) BackgroundExec {
		bh.checkContext(txnCtx, "GetBackgroundExec")
		return bh
	})
	t.Cleanup(stub.Reset)
	return ctx, ses, bh
}

func TestExecuteIcebergRegisterAccessCallCommitsMetadataAtomically(t *testing.T) {
	ctx, ses, bh := setupIcebergAccessCrossAccountTest(t)
	catalogSQL := icebergsql.GetCatalogByNameSQL(9, "tiera") + " for update"
	bh.sql2result[catalogSQL] = icebergCallResult([]interface{}{uint32(9), uint64(7), "tiera", "rest", "https://catalog.example/rest"})
	results, err := executeIcebergRegisterAccessCall(ctx, ses, IcebergBuiltinProcedureCall{
		Name:   icebergRegisterAccessProcedure,
		Target: "tiera",
		Options: "scope=cluster,account_id=9,role_id=2,user_id=27,external_principal=ci-local,catalog_uri=https://catalog.example/rest," +
			"endpoint=localhost,region=us-east-1,bucket=mo-iceberg",
	})
	if err != nil {
		t.Fatalf("register Iceberg access: %v", err)
	}
	if len(results) != 1 || results[0].GetRowCount() != 1 {
		t.Fatalf("unexpected register result: %+v", results)
	}
	if len(bh.executedSQLs) != 5 || bh.executedSQLs[0] != "begin;" || bh.executedSQLs[1] != catalogSQL || bh.executedSQLs[4] != "commit;" {
		t.Fatalf("unexpected register transaction SQL:\n%s", strings.Join(bh.executedSQLs, "\n"))
	}
	if !strings.Contains(bh.executedSQLs[2], "insert into mo_catalog.mo_iceberg_principal_map") ||
		!strings.Contains(bh.executedSQLs[3], "insert into mo_catalog.mo_iceberg_residency_policy") {
		t.Fatalf("registration did not write both metadata rows:\n%s", strings.Join(bh.executedSQLs, "\n"))
	}
	if !strings.Contains(bh.executedSQLs[2], "values (9,7,2,27,'ci-local','{}',11,1)") ||
		!strings.Contains(bh.executedSQLs[3], "values ('cluster',0,7,") ||
		!strings.Contains(bh.executedSQLs[3], "'enabled',11,1)") {
		t.Fatalf("unexpected metadata keys or audit user:\n%s", strings.Join(bh.executedSQLs[2:4], "\n"))
	}
}

func TestExecuteIcebergRegisterAccessCallRollsBackWhenCatalogIsMissing(t *testing.T) {
	ctx, ses, bh := setupIcebergAccessCrossAccountTest(t)
	catalogSQL := icebergsql.GetCatalogByNameSQL(9, "missing") + " for update"
	bh.sql2result[catalogSQL] = &MysqlResultSet{}
	results, err := executeIcebergRegisterAccessCall(ctx, ses, IcebergBuiltinProcedureCall{
		Name:   icebergRegisterAccessProcedure,
		Target: "missing",
		Options: "scope=cluster,account_id=9,role_id=2,external_principal=ci-local," +
			"endpoint=localhost,region=us-east-1,bucket=mo-iceberg",
	})
	if !moerr.IsMoErrCode(err, moerr.ErrInvalidInput) || !strings.Contains(err.Error(), "iceberg catalog missing does not exist for account 9") {
		t.Fatalf("expected missing catalog error for the target account, got %v", err)
	}
	if results != nil {
		t.Fatalf("missing catalog returned a committed result: %+v", results)
	}
	wantSQL := []string{"begin;", catalogSQL, "rollback;"}
	if strings.Join(bh.executedSQLs, "\n") != strings.Join(wantSQL, "\n") {
		t.Fatalf("unexpected rollback SQL:\n%s", strings.Join(bh.executedSQLs, "\n"))
	}
}

func TestExecuteIcebergAccessCallCatalogLookupFailure(t *testing.T) {
	const accountSQL = "select account_name from mo_catalog.mo_account where account_id = 9"
	const targetAccountID = 9
	catalogSQL := icebergsql.GetCatalogByNameForUpdateSQL(targetAccountID, "tiera")
	cleanupSQL := "delete from mo_catalog.mo_iceberg_residency_policy where catalog_id = 7 and scope_type = 'cluster' and account_id = 0"
	missingTable := moerr.NewNoSuchTablef(t.Context(), `SQL parser error: table "mo_iceberg_catalogs" does not exist`)
	otherMissingTable := moerr.NewNoSuchTable(t.Context(), "mo_catalog", "other_relation")
	missingSequence := moerr.NewNoSuchSequence(t.Context(), "mo_catalog", "other_sequence")
	queryFailure := moerr.NewTxnNeedRetry(t.Context())
	rollbackFailure := errors.New("rollback failed")
	tests := []struct {
		name         string
		register     bool
		failSQL      string
		targetErr    error
		rollbackErr  error
		accountRow   []interface{}
		accountErr   error
		checkAccount bool
		cancelAfter  string
		wantErr      error
		wantMissing  bool
	}{
		{name: "register absent account", register: true, failSQL: catalogSQL, targetErr: missingTable, checkAccount: true, wantMissing: true},
		{name: "unregister absent account", failSQL: catalogSQL, targetErr: missingTable, checkAccount: true, wantMissing: true},
		{name: "existing account without catalog table", failSQL: catalogSQL, targetErr: missingTable, accountRow: []interface{}{"existing"}, checkAccount: true, wantErr: missingTable},
		{name: "existing account with other missing relation", failSQL: catalogSQL, targetErr: otherMissingTable, accountRow: []interface{}{"existing"}, checkAccount: true, wantErr: otherMissingTable},
		{name: "account lookup failure", failSQL: catalogSQL, targetErr: missingTable, accountErr: queryFailure, checkAccount: true, wantErr: missingTable},
		{name: "request canceled after rollback", failSQL: catalogSQL, targetErr: missingTable, cancelAfter: "rollback;", wantErr: context.Canceled},
		{name: "request canceled in account lookup", failSQL: catalogSQL, targetErr: missingTable, cancelAfter: accountSQL, checkAccount: true, wantErr: context.Canceled},
		{name: "catalog lookup canceled", failSQL: catalogSQL, targetErr: context.Canceled, wantErr: context.Canceled},
		{name: "catalog transaction failure", failSQL: catalogSQL, targetErr: queryFailure, wantErr: queryFailure},
		{name: "different internal error with MySQL 1146", failSQL: catalogSQL, targetErr: missingSequence, wantErr: missingSequence},
		{name: "begin failure", failSQL: "begin;", targetErr: missingTable, wantErr: missingTable},
		{name: "rollback failure", failSQL: catalogSQL, targetErr: missingTable, rollbackErr: rollbackFailure, wantErr: missingTable},
		{name: "cleanup relation missing", failSQL: cleanupSQL, targetErr: otherMissingTable, wantErr: otherMissingTable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const callerUserID = 11
			ctx, cancel := context.WithCancel(defines.AttachAccount(t.Context(), sysAccountID, callerUserID, moAdminRoleID))
			t.Cleanup(cancel)
			ses := &Session{}
			ses.SetAccountId(sysAccountID)
			ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, User: "sysadmin", UserID: callerUserID, DefaultRole: moAdminRoleName})

			makeExec := func(accountID uint32) *icebergAccessBackgroundExec {
				exec := &icebergAccessBackgroundExec{checkContext: func(execCtx context.Context, sql string) {
					gotAccountID, err := defines.GetAccountId(execCtx)
					require.NoError(t, err)
					require.Equal(t, accountID, gotAccountID)
					require.Equal(t, uint32(callerUserID), defines.GetUserId(execCtx))
					require.Equal(t, ctx.Value(defines.RoleIDKey{}), execCtx.Value(defines.RoleIDKey{}))
					require.Equal(t, ctx.Done(), execCtx.Done())
					if sql == tt.cancelAfter {
						cancel()
					}
				}}
				exec.init()
				return exec
			}
			target, account := makeExec(targetAccountID), makeExec(sysAccountID)
			var targetClosed, accountClosed bool
			target.onClose = func() { targetClosed = true }
			account.onClose = func() { accountClosed = true }
			target.sql2result[catalogSQL] = icebergCallResult([]interface{}{uint32(targetAccountID), uint64(7), "tiera", "rest", "https://catalog.example/rest"})
			target.sql2err[tt.failSQL] = tt.targetErr
			if tt.rollbackErr != nil {
				target.sql2err["rollback;"] = tt.rollbackErr
			}
			account.sql2result[accountSQL] = &MysqlResultSet{}
			if tt.accountRow != nil {
				account.sql2result[accountSQL] = icebergCallResult(tt.accountRow)
			}
			if tt.accountErr != nil {
				account.sql2err[accountSQL] = tt.accountErr
			}
			stub := gostub.Stub(&NewBackgroundExec, func(execCtx context.Context, _ FeSession, _ ...*BackgroundExecOption) BackgroundExec {
				accountID, err := defines.GetAccountId(execCtx)
				require.NoError(t, err)
				if accountID == sysAccountID {
					require.True(t, targetClosed)
					return account
				}
				require.Equal(t, uint32(targetAccountID), accountID)
				return target
			})
			t.Cleanup(stub.Reset)

			execute := executeIcebergUnregisterAccessCall
			call := IcebergBuiltinProcedureCall{Target: "tiera", Options: "scope=cluster,account_id=9"}
			if tt.register {
				execute = executeIcebergRegisterAccessCall
				call.Options += ",role_id=2,external_principal=ci-local,endpoint=localhost,region=us-east-1,bucket=mo-iceberg"
			}
			results, err := execute(ctx, ses, call)
			require.Nil(t, results)
			if tt.wantMissing {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected missing catalog, got %v", err)
				require.ErrorContains(t, err, "iceberg catalog tiera does not exist for account 9")
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}
			if tt.rollbackErr != nil {
				require.ErrorIs(t, err, tt.rollbackErr)
			}

			wantSQL := []string{"begin;"}
			if tt.failSQL != "begin;" {
				wantSQL = append(wantSQL, catalogSQL)
				if tt.failSQL == cleanupSQL {
					wantSQL = append(wantSQL, cleanupSQL)
				}
				wantSQL = append(wantSQL, "rollback;")
			}
			require.Equal(t, wantSQL, target.executedSQLs)
			require.True(t, targetClosed)
			require.Equal(t, tt.checkAccount, accountClosed)
			if tt.checkAccount {
				require.Equal(t, []string{accountSQL}, account.executedSQLs)
			} else {
				require.Empty(t, account.executedSQLs)
			}
		})
	}
}

func TestExecuteIcebergUnregisterAccessCallCommitsAtomicCleanup(t *testing.T) {
	ctx, ses, bh := setupIcebergAccessCrossAccountTest(t)
	catalogSQL := icebergsql.GetCatalogByNameSQL(9, "tiera") + " for update"
	clusterCountSQL := "select count(*) from mo_catalog.mo_iceberg_residency_policy where scope_type = 'cluster' and account_id = 0 and catalog_id = 7"
	accountCountSQL := "select count(*) from mo_catalog.mo_iceberg_residency_policy where scope_type = 'account' and account_id = 9 and catalog_id = 7"
	bh.sql2result[catalogSQL] = icebergCallResult([]interface{}{uint32(9), uint64(7), "tiera", "rest", "https://catalog.example/rest"})
	bh.sql2result[clusterCountSQL] = icebergCallResult([]interface{}{uint64(0)})
	bh.sql2result[accountCountSQL] = icebergCallResult([]interface{}{uint64(0)})

	results, err := executeIcebergUnregisterAccessCall(ctx, ses, IcebergBuiltinProcedureCall{
		Name:    icebergUnregisterAccessProcedure,
		Target:  "tiera",
		Options: "account_id=9",
	})
	if err != nil {
		t.Fatalf("unregister Iceberg access: %v", err)
	}
	if len(results) != 1 || results[0].GetRowCount() != 1 {
		t.Fatalf("unexpected unregister result: %+v", results)
	}
	wantSQL := []string{
		"begin;",
		catalogSQL,
		"delete from mo_catalog.mo_iceberg_residency_policy where catalog_id = 7 and scope_type = 'cluster' and account_id = 0",
		"delete from mo_catalog.mo_iceberg_residency_policy where catalog_id = 7 and scope_type = 'account' and account_id = 9",
		clusterCountSQL,
		accountCountSQL,
		"delete from mo_catalog.mo_iceberg_principal_map where account_id = 9 and catalog_id = 7",
		"commit;",
	}
	if strings.Join(bh.executedSQLs, "\n") != strings.Join(wantSQL, "\n") {
		t.Fatalf("unexpected unregister SQL:\n%s", strings.Join(bh.executedSQLs, "\n"))
	}
}

func TestExecuteIcebergUnregisterAccessCallRollsBackOnCleanupFailure(t *testing.T) {
	ctx, ses, bh := setupIcebergAccessCrossAccountTest(t)
	catalogSQL := icebergsql.GetCatalogByNameSQL(9, "tiera") + " for update"
	deleteSQL := "delete from mo_catalog.mo_iceberg_residency_policy where catalog_id = 7 and scope_type = 'cluster' and account_id = 0"
	bh.sql2result[catalogSQL] = icebergCallResult([]interface{}{uint32(9), uint64(7), "tiera", "rest", "https://catalog.example/rest"})
	bh.sql2err[deleteSQL] = errors.New("delete failed")

	results, err := executeIcebergUnregisterAccessCall(ctx, ses, IcebergBuiltinProcedureCall{
		Name:    icebergUnregisterAccessProcedure,
		Target:  "tiera",
		Options: "account_id=9",
	})
	if err == nil || !strings.Contains(err.Error(), "delete failed") {
		t.Fatalf("expected cleanup failure, got %v", err)
	}
	if results != nil {
		t.Fatalf("cleanup failure returned a committed result: %+v", results)
	}
	wantSQL := []string{"begin;", catalogSQL, deleteSQL, "rollback;"}
	if strings.Join(bh.executedSQLs, "\n") != strings.Join(wantSQL, "\n") {
		t.Fatalf("unexpected rollback SQL:\n%s", strings.Join(bh.executedSQLs, "\n"))
	}
}

func TestExecuteIcebergUnregisterAccessCallDoesNotReturnCommittedResultWhenCommitFails(t *testing.T) {
	ctx, ses, bh := setupIcebergAccessCrossAccountTest(t)
	catalogSQL := icebergsql.GetCatalogByNameSQL(9, "tiera") + " for update"
	clusterCountSQL := "select count(*) from mo_catalog.mo_iceberg_residency_policy where scope_type = 'cluster' and account_id = 0 and catalog_id = 7"
	accountCountSQL := "select count(*) from mo_catalog.mo_iceberg_residency_policy where scope_type = 'account' and account_id = 9 and catalog_id = 7"
	bh.sql2result[catalogSQL] = icebergCallResult([]interface{}{uint32(9), uint64(7), "tiera", "rest", "https://catalog.example/rest"})
	bh.sql2result[clusterCountSQL] = icebergCallResult([]interface{}{uint64(0)})
	bh.sql2result[accountCountSQL] = icebergCallResult([]interface{}{uint64(0)})
	bh.sql2err["commit;"] = errors.New("commit failed")

	results, err := executeIcebergUnregisterAccessCall(ctx, ses, IcebergBuiltinProcedureCall{
		Name:    icebergUnregisterAccessProcedure,
		Target:  "tiera",
		Options: "account_id=9",
	})
	if err == nil || !strings.Contains(err.Error(), "commit failed") {
		t.Fatalf("expected commit failure, got %v", err)
	}
	if results != nil {
		t.Fatalf("commit failure returned a committed result: %+v", results)
	}
	if got := strings.Join(bh.executedSQLs, "\n"); !strings.HasSuffix(got, "commit;\nrollback;") {
		t.Fatalf("commit failure did not roll back:\n%s", got)
	}
}

func TestExecuteIcebergUnregisterAccessCallKeepsPrincipalForRemainingScope(t *testing.T) {
	ctx := context.Background()
	bh := &backgroundExecTest{}
	bh.init()
	catalogSQL := icebergsql.GetCatalogByNameSQL(9, "tiera") + " for update"
	clusterCountSQL := "select count(*) from mo_catalog.mo_iceberg_residency_policy where scope_type = 'cluster' and account_id = 0 and catalog_id = 7"
	accountCountSQL := "select count(*) from mo_catalog.mo_iceberg_residency_policy where scope_type = 'account' and account_id = 9 and catalog_id = 7"
	bh.sql2result[catalogSQL] = icebergCallResult([]interface{}{uint32(9), uint64(7), "tiera", "rest", "https://catalog.example/rest"})
	bh.sql2result[clusterCountSQL] = icebergCallResult([]interface{}{uint64(0)})
	bh.sql2result[accountCountSQL] = icebergCallResult([]interface{}{uint64(1)})
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer stub.Reset()

	ses := &Session{}
	ses.SetAccountId(9)
	ses.SetTenantInfo(&TenantInfo{Tenant: "tenant1", User: "admin", DefaultRole: accountAdminRoleName})
	_, err := executeIcebergUnregisterAccessCall(ctx, ses, IcebergBuiltinProcedureCall{
		Name:   icebergUnregisterAccessProcedure,
		Target: "tiera",
	})
	if err != nil {
		t.Fatalf("unregister account-scoped Iceberg access: %v", err)
	}
	wantSQL := []string{
		"begin;",
		catalogSQL,
		"delete from mo_catalog.mo_iceberg_residency_policy where catalog_id = 7 and scope_type = 'account' and account_id = 9",
		clusterCountSQL,
		accountCountSQL,
		"commit;",
	}
	if strings.Join(bh.executedSQLs, "\n") != strings.Join(wantSQL, "\n") {
		t.Fatalf("principal should remain while another access scope exists:\n%s", strings.Join(bh.executedSQLs, "\n"))
	}
}

func TestIcebergUnregisterAccessScopeAuthorization(t *testing.T) {
	ctx := context.Background()
	sys := &TenantInfo{Tenant: sysAccountName, DefaultRole: moAdminRoleName}
	account := &TenantInfo{Tenant: "tenant1", DefaultRole: accountAdminRoleName}

	if scope, err := icebergUnregisterAccessScope(ctx, sys, nil); err != nil || scope != icebergAccessScopeAll {
		t.Fatalf("moadmin default scope: scope=%q err=%v", scope, err)
	}
	if scope, err := icebergUnregisterAccessScope(ctx, account, nil); err != nil || scope != "account" {
		t.Fatalf("accountadmin default scope: scope=%q err=%v", scope, err)
	}
	if scope, err := icebergUnregisterAccessScope(ctx, sys, map[string]string{"scope": "cluster"}); err != nil || scope != "cluster" {
		t.Fatalf("moadmin cluster scope: scope=%q err=%v", scope, err)
	}
	if _, err := icebergUnregisterAccessScope(ctx, account, map[string]string{"scope": "cluster"}); err == nil || !strings.Contains(err.Error(), "moadmin") {
		t.Fatalf("expected accountadmin cluster-scope rejection, got %v", err)
	}
	if _, err := icebergUnregisterAccessScope(ctx, sys, map[string]string{"scope": "cluster", "scope_type": "all"}); err == nil || !strings.Contains(err.Error(), "must match") {
		t.Fatalf("expected conflicting scope alias rejection, got %v", err)
	}
	if _, err := icebergUnregisterAccessScope(ctx, sys, map[string]string{"scope": "tenant"}); err == nil || !strings.Contains(err.Error(), "account, cluster, or all") {
		t.Fatalf("expected unsupported scope rejection, got %v", err)
	}
}

func TestIcebergUnregisterResidencyWhere(t *testing.T) {
	tests := []struct {
		scope string
		want  []string
	}{
		{scope: model.ResidencyScopeCluster, want: []string{"scope_type = 'cluster' and account_id = 0"}},
		{scope: icebergAccessScopeAll, want: []string{"scope_type = 'cluster' and account_id = 0", "scope_type = 'account' and account_id = 9"}},
		{scope: model.ResidencyScopeAccount, want: []string{"scope_type = 'account' and account_id = 9"}},
	}
	for _, tt := range tests {
		t.Run(tt.scope, func(t *testing.T) {
			if got := icebergUnregisterResidencyWhere(tt.scope, 9); strings.Join(got, "\n") != strings.Join(tt.want, "\n") {
				t.Fatalf("scope predicates = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestExecuteIcebergUnregisterAccessCallRejectsUnauthorizedTargetsAndOptions(t *testing.T) {
	ctx := context.Background()
	accountAdmin := &Session{}
	accountAdmin.SetAccountId(9)
	accountAdmin.SetTenantInfo(&TenantInfo{Tenant: "tenant1", DefaultRole: accountAdminRoleName})

	tests := []struct {
		name    string
		options string
		want    string
	}{
		{name: "unsupported option", options: "external_principal=ci-local", want: "not supported"},
		{name: "system account without scope", options: "account_id=0", want: "requires account_id"},
		{name: "different account", options: "account_id=10", want: "only target the current account"},
		{name: "cluster scope", options: "scope=cluster", want: "requires moadmin"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := executeIcebergUnregisterAccessCall(ctx, accountAdmin, IcebergBuiltinProcedureCall{
				Name: icebergUnregisterAccessProcedure, Target: "tiera", Options: tt.options,
			})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("unregister options %q: got %v, want error containing %q", tt.options, err, tt.want)
			}
		})
	}

	if _, err := executeIcebergUnregisterAccessCall(ctx, nil, IcebergBuiltinProcedureCall{Name: icebergUnregisterAccessProcedure, Target: "tiera"}); err == nil || !strings.Contains(err.Error(), "requires a session") {
		t.Fatalf("nil session: got %v, want session error", err)
	}
}

func icebergCallResult(row []interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for range row {
		mrs.AddColumn(&MysqlColumn{})
	}
	mrs.AddRow(row)
	return mrs
}

func TestIcebergAccessPolicyStateValidation(t *testing.T) {
	ctx := context.Background()
	state, err := icebergAccessPolicyState(ctx, map[string]string{})
	if err != nil || state != "enabled" {
		t.Fatalf("expected default enabled state, got %q err %v", state, err)
	}
	state, err = icebergAccessPolicyState(ctx, map[string]string{"state": "Audit"})
	if err != nil || state != "audit" {
		t.Fatalf("expected audit state alias, got %q err %v", state, err)
	}
	if _, err := icebergAccessPolicyState(ctx, map[string]string{"policy_state": "delete"}); err == nil ||
		!strings.Contains(err.Error(), "enabled, disabled, or audit") {
		t.Fatalf("expected invalid policy_state error, got %v", err)
	}
}

func TestParseIcebergBuiltinCallRejectsInvalidArgsBeforeStoredProcedureLookup(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "call iceberg_rewrite_manifests(42)", 1)
	if err != nil {
		t.Fatalf("parse Iceberg CALL: %v", err)
	}
	call := stmt.(*tree.CallStmt)
	_, ok, err := parseIcebergBuiltinCall(context.Background(), call)
	if !ok {
		t.Fatalf("expected Iceberg builtin call")
	}
	if err == nil || !strings.Contains(err.Error(), "requires target as a string literal") {
		t.Fatalf("expected string literal validation error, got %v", err)
	}
}

func TestQualifiedIcebergCallFallsBackToStoredProcedurePath(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "call app.iceberg_rewrite_manifests('ksa_gold.sales.orders')", 1)
	if err != nil {
		t.Fatalf("parse qualified CALL: %v", err)
	}
	call := stmt.(*tree.CallStmt)
	_, ok, err := parseIcebergBuiltinCall(context.Background(), call)
	if err != nil {
		t.Fatalf("qualified call should not be parsed as Iceberg builtin: %v", err)
	}
	if ok {
		t.Fatalf("qualified procedure names should remain stored procedure calls")
	}
}

func TestExecuteIcebergBuiltinCallDefaultsToNotSupported(t *testing.T) {
	call := IcebergBuiltinProcedureCall{
		Name: "iceberg_rewrite_manifests",
		Parsed: maintenance.ParsedCall{
			Target: "ksa_gold.sales.orders",
		},
	}
	_, err := executeIcebergBuiltinCall(context.Background(), nil, call)
	if err == nil || !strings.Contains(err.Error(), "recognized but not implemented") {
		t.Fatalf("expected default not-supported error, got %v", err)
	}
}

func TestExecuteIcebergBuiltinCallUsesRuntimeExecutor(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	old, hadOld := rt.GetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey)
	defer func() {
		if hadOld {
			rt.SetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey, old)
		} else {
			rt.SetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey, nil)
		}
	}()
	var got IcebergBuiltinProcedureCall
	rt.SetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey, IcebergMaintenanceCallExecutorFunc(func(ctx context.Context, ses FeSession, call IcebergBuiltinProcedureCall) ([]ExecResult, error) {
		got = call
		return nil, nil
	}))

	call := IcebergBuiltinProcedureCall{
		Name: "iceberg_expire_snapshots",
		Parsed: maintenance.ParsedCall{
			Operation: maintenance.OperationExpireSnapshots,
			Target:    "ksa_gold.sales.orders",
			TargetID:  maintenance.TargetIdentifier{Catalog: "ksa_gold", Namespace: "sales", Table: "orders"},
		},
	}
	_, err := executeIcebergBuiltinCall(context.Background(), nil, call)
	if err != nil {
		t.Fatalf("execute with runtime executor: %v", err)
	}
	if got.Parsed.Operation != maintenance.OperationExpireSnapshots || got.Parsed.TargetID.Catalog != "ksa_gold" {
		t.Fatalf("runtime executor received unexpected call: %+v", got)
	}
}

func TestIcebergMaintenanceCallExecutorFallsBackToGlobalRuntime(t *testing.T) {
	globalRT := moruntime.ServiceRuntime("")
	oldGlobal, hadGlobal := globalRT.GetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey)
	defer func() {
		if hadGlobal {
			globalRT.SetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey, oldGlobal)
		} else {
			globalRT.SetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey, nil)
		}
	}()

	globalRT.SetGlobalVariables(IcebergMaintenanceCallExecutorRuntimeKey, IcebergMaintenanceCallExecutorFunc(func(ctx context.Context, ses FeSession, call IcebergBuiltinProcedureCall) ([]ExecResult, error) {
		return nil, nil
	}))

	executor, ok := icebergMaintenanceCallExecutorFromRuntime("iceberg-missing-maintenance-executor-test")
	if !ok || executor == nil {
		t.Fatalf("expected global Iceberg maintenance executor fallback")
	}
}

func TestIcebergMaintenanceProcedureExecutorRunsDispatcher(t *testing.T) {
	parsed, err := maintenance.ParseProcedureCall("iceberg_rewrite_manifests", "ksa_gold.sales.orders", "ref=main")
	if err != nil {
		t.Fatalf("parse procedure call: %v", err)
	}
	var runnerReq maintenance.Request
	executor := IcebergMaintenanceProcedureExecutor{
		Executor: maintenance.ProcedureExecutor{
			Resolver: frontendFakeMaintenanceResolver{
				resolution: maintenance.ProcedureCatalogResolution{CatalogID: 42},
			},
			Dispatcher: maintenance.Dispatcher{
				Runners: map[maintenance.Operation]maintenance.Runner{
					maintenance.OperationRewriteManifests: maintenance.RunnerFunc(func(ctx context.Context, req maintenance.Request) (maintenance.Result, error) {
						runnerReq = req
						return maintenance.Result{
							SnapshotAfter:      "101",
							RewrittenFileCount: 2,
							RemovedFileCount:   1,
							CommitID:           "commit-1",
							Verified:           true,
						}, nil
					}),
				},
			},
		},
	}
	results, err := executor.ExecuteParsedIcebergMaintenanceCall(context.Background(), 7, 11, 22, "stmt-1", IcebergBuiltinProcedureCall{
		Name:   "iceberg_rewrite_manifests",
		Target: "ksa_gold.sales.orders",
		Parsed: parsed,
	})
	if err != nil {
		t.Fatalf("execute maintenance procedure: %v", err)
	}
	if runnerReq.AccountID != 7 || runnerReq.CatalogID != 42 || runnerReq.IdempotencyKey != "stmt-1" {
		t.Fatalf("unexpected runner request: %+v", runnerReq)
	}
	if runnerReq.RoleID != 11 || runnerReq.UserID != 22 {
		t.Fatalf("expected role/user to be propagated, got %+v", runnerReq)
	}
	if len(results) != 1 {
		t.Fatalf("expected one result set, got %d", len(results))
	}
	mrs, ok := results[0].(*MysqlResultSet)
	if !ok {
		t.Fatalf("expected MysqlResultSet, got %T", results[0])
	}
	if mrs.GetRowCount() != 1 || mrs.GetColumnCount() != 7 {
		t.Fatalf("unexpected result shape: rows=%d cols=%d", mrs.GetRowCount(), mrs.GetColumnCount())
	}
	snapshot, err := mrs.GetString(context.Background(), 0, 2)
	if err != nil || snapshot != "101" {
		t.Fatalf("unexpected snapshot result %q err=%v", snapshot, err)
	}
	rewritten, err := mrs.GetUint64(context.Background(), 0, 3)
	if err != nil || rewritten != 2 {
		t.Fatalf("unexpected rewritten count %d err=%v", rewritten, err)
	}
}

func TestIcebergMaintenanceCallDispatchesExplicitRef(t *testing.T) {
	for _, tc := range []struct {
		name            string
		operation       maintenance.Operation
		options         string
		wantRef         string
		wantRefType     string
		wantReadOnlyTag bool
	}{
		{"lowercase_ref", maintenance.OperationRewriteDataFiles, ", 'ref=audit'", "audit", "branch", false},
		{"omitted_ref", maintenance.OperationRewriteDataFiles, "", "main", "branch", false},
		{"mixed_case_data_files", maintenance.OperationRewriteDataFiles, ", 'Ref=audit'", "audit", "branch", false},
		{"mixed_case_manifests", maintenance.OperationRewriteManifests, ", 'REF=Audit'", "Audit", "branch", false},
		{"read_only_tag", maintenance.OperationRewriteManifests, ", 'Ref=Release,Ref_Type=tag'", "", "", true},
		{"allowed_tag_move", maintenance.OperationRewriteManifests, ", 'Ref=Release,Ref_Type=tag,Allow_Tag_Move=YES'", "Release", "tag", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sql := "CALL iceberg_" + string(tc.operation) + "('ksa_gold.sales.orders'" + tc.options + ")"
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			call, handled, err := parseIcebergBuiltinCall(ctx, stmt.(*tree.CallStmt))
			require.NoError(t, err)
			require.True(t, handled)

			var got maintenance.Request
			executor := IcebergMaintenanceProcedureExecutor{Executor: maintenance.ProcedureExecutor{
				Resolver: frontendFakeMaintenanceResolver{resolution: maintenance.ProcedureCatalogResolution{
					CatalogID:    42,
					Capabilities: api.CatalogCapabilities{BranchTag: true},
				}},
				Dispatcher: maintenance.Dispatcher{Runners: map[maintenance.Operation]maintenance.Runner{
					tc.operation: maintenance.RunnerFunc(func(_ context.Context, req maintenance.Request) (maintenance.Result, error) {
						got = req
						return maintenance.Result{SnapshotAfter: "101", CommitID: "commit-1"}, nil
					}),
				}},
			}}
			results, err := executor.ExecuteParsedIcebergMaintenanceCall(ctx, 7, 11, 22, "stmt-1", call)
			if tc.wantReadOnlyTag {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got %v", err)
				require.ErrorContains(t, err, "tag refs are read-only")
				require.Empty(t, got.Operation)
				require.Empty(t, results)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantRef, got.TargetRef)
			require.Equal(t, tc.wantRefType, got.TargetRefType)
			require.Len(t, results, 1)
			status, err := results[0].(*MysqlResultSet).GetString(ctx, 0, 1)
			require.NoError(t, err)
			require.Equal(t, "committed", status)
		})
	}
}

type frontendFakeMaintenanceResolver struct {
	resolution maintenance.ProcedureCatalogResolution
	err        error
}

func (r frontendFakeMaintenanceResolver) ResolveMaintenanceCatalog(ctx context.Context, accountID uint32, catalogName string) (maintenance.ProcedureCatalogResolution, error) {
	if r.err != nil {
		return maintenance.ProcedureCatalogResolution{}, r.err
	}
	return r.resolution, nil
}
