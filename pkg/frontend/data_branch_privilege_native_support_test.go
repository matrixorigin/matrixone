//go:build integration

// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Exercise DATA BRANCH's actual source collection and admission against the
// fixture-owned storage/session, separately from intentional clone data I/O.
func AuthorizeNativeDataBranchSourceForTest(ctx context.Context, compiler *TxnCompilerContext, database string) (err error) {
	ses := compiler.GetSession().(*Session)
	tenant := ses.GetTenantInfo()
	ctx = defines.AttachAccount(ctx, tenant.TenantID, tenant.UserID, tenant.DefaultRoleID)
	previous := ses.GetFromRealUser()
	ses.SetFromRealUser(true)
	defer ses.SetFromRealUser(previous)
	bh, finish, err := getBackExecutor(ctx, ses)
	if err != nil {
		return err
	}
	defer func() { err = finish(err) }()
	stmt := &tree.DataBranchCreateDatabase{CloneDatabase: tree.CloneDatabase{
		SrcDatabase: tree.Identifier(database), DstDatabase: tree.Identifier("branch_admission_unused"),
	}}
	source, err := collectCloneDatabaseSource(ctx, ses, bh, &stmt.CloneDatabase, false)
	if err != nil {
		return err
	}
	_, err = authenticateDataBranchCreateDatabaseSourceTables(ctx, ses, stmt, source)
	return err
}

func WithNativeBranchCompilerForTest(
	ctx context.Context, service string, storage *disttae.Engine,
	op client.TxnOperator, proc *process.Process, database string,
	tenant *TenantInfo, run func(*TxnCompilerContext) error,
) error {
	unit := getPuIfPresent(service)
	if unit == nil || unit.StorageEngine != storage || proc.GetTxnOperator() != op || proc.GetService() != service {
		return fmt.Errorf("native data branch fixture does not own the CN transaction")
	}
	if tenant == nil {
		tenant = &TenantInfo{Tenant: sysAccountName, User: rootName, DefaultRole: moAdminRoleName,
			TenantID: sysAccountID, UserID: rootID, DefaultRoleID: moAdminRoleID}
	}
	tenant = tenant.Copy()
	ctx = defines.AttachAccount(ctx, tenant.TenantID, tenant.UserID, tenant.DefaultRoleID)
	handler := InitTxnHandler(service, storage, ctx, op)
	defer handler.Close()
	compiler := InitTxnCompilerContext(database)
	defer compiler.Close()
	vars := &SystemVariables{mp: make(map[string]interface{}, len(gSysVarsDefs))}
	for name, definition := range gSysVarsDefs {
		vars.mp[name] = definition.Default
	}
	ses := &Session{
		feSessionImpl: feSessionImpl{
			pool: proc.Mp(), service: service, accountId: tenant.TenantID,
			timeZone: proc.GetSessionInfo().TimeZone, tenant: tenant,
			respr:      &NullResp{username: tenant.User, database: database},
			txnHandler: handler, txnCompileCtx: compiler, sesSysVars: vars, gSysVars: vars.Clone(),
		},
		proc: proc, errInfo: &errInfo{}, cache: &privilegeCache{},
		userDefinedVars: make(map[string]*UserDefinedVar), tempTables: make(map[tempTableEntry]string),
	}
	previousFS := proc.GetFileService()
	proc.SetFileService(unit.FileService)
	defer proc.SetFileService(previousFS)
	compiler.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses, proc: proc})
	return run(compiler)
}
