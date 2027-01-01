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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type executionAccount struct {
	id      uint32
	name    string
	version uint64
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
		// A caller may have an older repeatable-read snapshot. Resolve the
		// current generation in an independent system catalog read.
		lookup := defines.AttachAccountId(ctx, sysAccountID)
		sqlExec, err := executionAccountExecutor(lookup, ses)
		if err != nil {
			return err
		}
		frontier, err := ses.acquireLogtailReadBarrier(ctx)
		if err != nil {
			return err
		}
		sql := fmt.Sprintf("select account_id, account_name, status, version from mo_catalog.mo_account where account_name = '%s'", name)
		rows, err := sqlExec.Exec(lookup, sql, executor.Options{}.WithAccountID(sysAccountID).WithMinCommittedTS(frontier))
		if err != nil {
			return err
		}
		defer rows.Close()
		for _, b := range rows.Batches {
			if b.RowCount() == 0 {
				continue
			}
			if b.Vecs[2].GetStringAt(0) != tree.AccountStatusOpen.String() {
				execCtx.txnOpt.accountUnavailable = true
				return moerr.NewInternalErrorf(ctx, "account %s is not open", name)
			}
			targetID = uint32(vector.GetFixedAtWithTypeCheck[int32](b.Vecs[0], 0))
			target = &executionAccount{
				id:      targetID,
				name:    strings.Clone(b.Vecs[1].GetStringAt(0)),
				version: vector.GetFixedAtWithTypeCheck[uint64](b.Vecs[3], 0),
			}
			break
		}
		if target == nil {
			execCtx.txnOpt.accountUnavailable = true
			return moerr.NewInternalErrorf(ctx, "account %s does not exist", name)
		}
		if targetID == sysAccountID {
			target = nil
		} else if err = ses.rm.baseService.CheckTenantUpgrade(ctx, int64(targetID)); err != nil {
			// No login to the account may have upgraded its catalog yet.
			return err
		}
	}
	current := ses.executionAccount.Load()
	if current == nil && target == nil {
		return nil
	}
	if current != nil && target != nil && *current == *target {
		return ses.enterExecutionAccount(execCtx, target, true)
	}
	ses.mu.Lock()
	hasTemp := len(ses.tempTables) > 0 || len(ses.retiredTempTables) > 0 || len(ses.tempTableTxnJournals) > 0
	ses.mu.Unlock()
	if hasTemp {
		return moerr.NewInternalError(ctx, "drop temporary tables before USE ACCOUNT")
	}
	if err := ses.enterExecutionAccount(execCtx, target, true); err != nil {
		return err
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
	execCtx.proc.Base.SessionInfo.Database = ""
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

// Management statements may combine the login identity with the selected
// catalog. Admit only operations with defined execution-account semantics.
func (ses *Session) checkExecutionAccountStatement(ctx context.Context, stmt tree.Statement) error {
	if ses.executionAccount.Load() == nil {
		return nil
	}
	switch st := stmt.(type) {
	case *tree.Select, *tree.Insert, *tree.Update, *tree.Delete, *tree.Replace,
		*tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction,
		*tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint,
		*tree.ShowWarnings, *tree.ShowErrors,
		*tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar, *tree.Deallocate, *tree.Reset:
		return nil
	case *tree.Use:
		if st.Role == nil && !st.SecondaryRole {
			return nil
		}
	case *tree.SetVar:
		for _, assignment := range st.Assignments {
			if assignment.Global {
				return moerr.NewInternalError(ctx, "SET GLOBAL is not allowed after USE ACCOUNT")
			}
		}
		return nil
	case *tree.CreateTable:
		if st.Temporary {
			return nil
		}
	case *tree.DropTable:
		if st.Temporary {
			return nil
		}
	}
	return moerr.NewInternalError(ctx, "statement is not allowed after USE ACCOUNT")
}
