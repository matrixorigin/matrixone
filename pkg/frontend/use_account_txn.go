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
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// A transaction keeps every participant across account switches. Only the
// request owner mutates this set, under both th.mu and accountRoutineMu.
// Notifications only read it under accountRoutineMu. No catalog or network
// work runs under the account manager lock.
type executionAccountTxn struct {
	owner    *AccountRoutineManager
	routine  *Routine
	accounts map[uint32]uint64
	retired  atomic.Bool
	ended    atomic.Bool
}

func (tx *executionAccountTxn) close() {
	ar := tx.owner
	ar.accountRoutineMu.Lock()
	tx.ended.Store(true)
	for id := range tx.accounts {
		delete(ar.executionTxns[id], tx)
		if len(ar.executionTxns[id]) == 0 {
			delete(ar.executionTxns, id)
		}
	}
	ar.accountRoutineMu.Unlock()
}

func (ar *AccountRoutineManager) retireExecutionAccount(id uint32, version uint64) {
	var victims []*executionAccountTxn
	ar.accountRoutineMu.RLock()
	for tx := range ar.executionTxns[id] {
		if tx.accounts[id] <= version {
			tx.retired.Store(true)
			victims = append(victims, tx)
		}
	}
	ar.accountRoutineMu.RUnlock()
	for _, tx := range victims {
		tx.interrupt()
	}
}

// A pending transaction may hold locks while its client is idle. Use the
// routine's existing lifecycle admission to exclude requests and replacement.
// Never cancel the next transaction on a pooled connection.
func (tx *executionAccountTxn) interrupt() {
	rt := tx.routine
	if rt == nil || tx.ended.Load() {
		return
	}
	rt.mu.Lock()
	if rt.inProcessRequest {
		cancel := rt.cancelRequestFunc
		ended := tx.ended.Load()
		rt.mu.Unlock()
		if !ended && cancel != nil {
			cancel()
		}
		return
	}
	rt.mu.Unlock()
	if !rt.mc.tryBeginOperation() {
		return
	}
	defer rt.mc.endOperation()
	rt.mu.Lock()
	ses, busy := rt.ses, rt.inProcessRequest
	rt.mu.Unlock()
	if busy || ses == nil || tx.ended.Load() {
		return
	}
	th := ses.GetTxnHandler()
	if th == nil {
		return
	}
	th.mu.Lock()
	active := th.accountTxn == tx
	th.mu.Unlock()
	if !active {
		return
	}
	// Latch the failure before releasing admission. A later COMMIT must
	// never report success for a transaction we already rolled back.
	ses.accountRollbackPending.Store(true)
	exec := &ExecCtx{ses: ses, reqCtx: th.GetTxnCtx(), txnOpt: FeTxnOption{byRollback: true}}
	defer exec.Close()
	ses.cleanCache()
	if err := th.Rollback(exec); err != nil {
		ses.Error(exec.reqCtx, "rollback on account suspension failed", zap.Error(err))
		rt.killConnection(false)
	}
}

func executionAccountRollback(ctx context.Context) error {
	return moerr.NewInternalError(ctx, "execution account is no longer open or has changed, transaction rolled back")
}

// An account can outlive the transaction in which it was selected. Admit
// each participant once per transaction, including the account inherited
// from an earlier request. Never enter the old account just to leave it.
func (ses *Session) enterExecutionAccount(exec *ExecCtx, target *executionAccount, selected bool) error {
	if target == nil {
		return nil
	}
	th := ses.GetTxnHandler()
	rm, rt := ses.getRoutineManager(), ses.getRoutine()
	if rm == nil || rm.accountRoutine == nil || rt == nil {
		return moerr.NewInternalError(exec.reqCtx, "missing execution account manager")
	}
	th.mu.Lock()
	if th.shareTxn || !th.inActiveTxnUnsafe() || selected && !bitsIsSet(th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT) {
		th.mu.Unlock()
		return nil
	}
	tx := th.accountTxn
	if tx == nil {
		tx = &executionAccountTxn{owner: rm.accountRoutine, routine: rt, accounts: make(map[uint32]uint64)}
		th.accountTxn = tx
	}
	version, exists := tx.accounts[target.id]
	if exists && version != target.version {
		tx.retired.Store(true)
	}
	if !exists {
		ar := tx.owner
		ar.accountRoutineMu.Lock()
		if ar.executionTxns == nil {
			ar.executionTxns = make(map[uint32]map[*executionAccountTxn]struct{})
		}
		if ar.executionTxns[target.id] == nil {
			ar.executionTxns[target.id] = make(map[*executionAccountTxn]struct{})
		}
		ar.executionTxns[target.id][tx] = struct{}{}
		tx.accounts[target.id] = target.version
		ar.accountRoutineMu.Unlock()

		// EnKillQueue publishes the event before scanning registered transactions.
		// Check after registration to cover a suspension during name lookup.
		ar.killQueueMu.RLock()
		record, queued := ar.killIdQueue[int64(target.id)]
		ar.killQueueMu.RUnlock()
		if queued && target.version <= record.version {
			tx.retired.Store(true)
		}
	}
	th.mu.Unlock()
	if tx.retired.Load() {
		return executionAccountRollback(exec.reqCtx)
	}
	if !exists && !selected {
		// Validate a retained selection on first use outside its original
		// transaction. A snapshot held by the client can predate suspension.
		if err := validateExecutionAccounts(exec.reqCtx, ses, nil, map[uint32]uint64{target.id: target.version}); err != nil {
			tx.retired.Store(true)
			return err
		}
	}
	return nil
}

// Lock only at the terminal boundary. Holding a lock on mo_account from
// USE ACCOUNT until COMMIT would block the administrator trying to suspend it.
// The shared locks belong to the data transaction. Read the committed status
// separately so even a repeatable-read snapshot cannot hide a suspension.
func validateExecutionAccounts(ctx context.Context, ses *Session, op TxnOperator, accounts map[uint32]uint64) error {
	sqlExec, err := executionAccountExecutor(ctx, ses)
	if err != nil {
		return err
	}
	ids := slices.Sorted(maps.Keys(accounts))
	var list strings.Builder
	for i, id := range ids {
		if i > 0 {
			list.WriteByte(',')
		}
		list.WriteString(strconv.FormatUint(uint64(id), 10))
	}
	filter := " from mo_catalog.mo_account where account_id in (" + list.String() + ")"
	ctx = defines.AttachAccountId(ctx, sysAccountID)
	opts := executor.Options{}.WithAccountID(sysAccountID)
	if op != nil && !op.GetWorkspace().Readonly() {
		locked, err := sqlExec.Exec(defines.WithExactCatalogRows(ctx), "select account_id"+filter+" for share",
			opts.WithTxn(op).WithKeepTxnAlive().WithDisableIncrStatement())
		if err != nil {
			return err
		}
		n := 0
		for _, b := range locked.Batches {
			n += b.RowCount()
		}
		locked.Close()
		if n != len(accounts) {
			return executionAccountRollback(ctx)
		}
	}
	frontier, err := protectedPolicyFrontier(ctx, ses)
	if err != nil {
		return err
	}
	rows, err := sqlExec.Exec(ctx, "select account_id, version"+filter+" and status = 'open'", opts.WithMinCommittedTS(frontier))
	if err != nil {
		return err
	}
	defer rows.Close()
	count := 0
	for _, b := range rows.Batches {
		for i := 0; i < b.RowCount(); i++ {
			id := uint32(vector.GetFixedAtWithTypeCheck[int32](b.Vecs[0], i))
			v, ok := accounts[id]
			if !ok || v != vector.GetFixedAtWithTypeCheck[uint64](b.Vecs[1], i) {
				return executionAccountRollback(ctx)
			}
			count++
		}
	}
	if count != len(accounts) {
		return executionAccountRollback(ctx)
	}
	return nil
}

func executionAccountExecutor(ctx context.Context, ses *Session) (executor.SQLExecutor, error) {
	if rt := moruntime.ServiceRuntime(ses.GetService()); rt != nil {
		if value, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor); ok {
			if exec, ok := value.(executor.SQLExecutor); ok {
				return exec, nil
			}
		}
	}
	return nil, moerr.NewInternalError(ctx, "execution account catalog is unavailable")
}
