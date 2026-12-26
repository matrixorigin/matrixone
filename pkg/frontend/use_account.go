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
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type executionAccount struct {
	id   uint32
	name string
}

func (ses *Session) executionAccountID(login uint32) uint32 {
	if a := ses.executionAccount.Load(); a != nil {
		return a.id
	}
	return login
}

func handleUseAccount(ses *Session, execCtx *ExecCtx, name string) error {
	ctx := execCtx.reqCtx
	login := ses.GetTenantInfo()
	if !execCtx.clientSQLRequest || !isTopLevelClientStatement(ses, execCtx, execCtx.input) ||
		ses.GetCmd() != COM_QUERY || ses.GetIsInternal() || login == nil || !login.IsSysTenant() ||
		login.GetTenantID() != sysAccountID || login.GetUserID() != dumpID || login.GetUser() != dumpName ||
		getPu(ses.GetService()).SV.SkipCheckUser {
		return moerr.NewInternalError(ctx, "USE ACCOUNT requires an authenticated sys:dump connection")
	}
	if accountNameIsInvalid(name) {
		return moerr.NewInvalidInput(ctx, "invalid account name")
	}
	targetID := uint32(sysAccountID)
	var target *executionAccount
	if name != sysAccountName {
		// Resolve from the system catalog even when switching directly between tenants.
		lookup := defines.AttachAccountId(ctx, sysAccountID)
		bh := ses.GetShareTxnBackgroundExec(lookup, false)
		defer bh.Close()
		sql := fmt.Sprintf("select account_id, account_name, status from mo_catalog.mo_account where account_name = '%s'", name)
		rs, err := executeSQLInBackgroundSession(lookup, bh, sql)
		if err != nil {
			return err
		}
		if !execResultArrayHasData(rs) {
			return moerr.NewInternalErrorf(ctx, "account %s does not exist", name)
		}
		id, err := rs[0].GetUint64(lookup, 0, 0)
		if err != nil {
			return err
		}
		canonical, err := rs[0].GetString(lookup, 0, 1)
		if err != nil {
			return err
		}
		status, err := rs[0].GetString(lookup, 0, 2)
		if err != nil {
			return err
		}
		if status != tree.AccountStatusOpen.String() {
			return moerr.NewInternalErrorf(ctx, "account %s is not open", name)
		}
		targetID = uint32(id)
		if targetID != sysAccountID {
			target = &executionAccount{id: targetID, name: canonical}
		}
	}
	if ses.executionAccountID(sysAccountID) == targetID {
		return nil
	}
	ses.mu.Lock()
	hasTemp := len(ses.tempTables) > 0
	ses.mu.Unlock()
	if hasTemp {
		return moerr.NewInternalError(ctx, "drop temporary tables before USE ACCOUNT")
	}
	ses.RemoveAllPrepareStmts()
	ses.InvalidatePrivilegeCache()
	ses.cleanCache()
	ses.SetDatabaseName("")
	ses.executionAccount.Store(target)
	// The planner also caches the last statement account on feSessionImpl.
	ses.SetAccountId(targetID)
	// COM_QUERY may contain more statements sharing this process.
	execCtx.reqCtx = defines.AttachAccountId(ctx, targetID)
	execCtx.proc.ReplaceTopCtx(execCtx.reqCtx)
	execCtx.proc.ResetQueryContext()
	return nil
}

// Privileges belong to the login principal. Never interpret sys role IDs in
// the selected tenant's privilege tables.
func (ses *Session) authorizationContext(ctx context.Context) context.Context {
	if ses.executionAccount.Load() != nil {
		return defines.AttachAccountId(ctx, sysAccountID)
	}
	return ctx
}
