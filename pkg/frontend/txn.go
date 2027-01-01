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
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

var (
	dumpUUID = uuid.UUID{}
)

// get errors during the transaction. rollback the transaction
func rollbackTxnFunc(ses FeSession, execErr error, execCtx *ExecCtx) error {
	execCtx.ses.EnterFPrint(FPRollbackTxn)
	defer execCtx.ses.ExitFPrint(FPRollbackTxn)
	tenantInfo := execCtx.ses.GetTenantInfo()
	tenantId := uint32(0)
	if tenantInfo != nil {
		tenantId = tenantInfo.GetTenantID()
	}
	suppressFallbackAccounting := execCtx.suppressFallbackRollbackAccounting &&
		plan2.IsInstantAddCopyFallback(execErr)
	if !suppressFallbackAccounting && plan2.IsInstantAddCopyFallback(execErr) {
		execErr = normalizeInstantAddCopyFallbackError(execCtx.reqCtx, execErr)
	}
	if !suppressFallbackAccounting {
		incStatementErrorsCounter(execCtx.tenant, tenantId, execCtx.stmt)
	}
	/*
		Cases    | set Autocommit = 1/0 | BEGIN statement |
		---------------------------------------------------
		Case1      1                       Yes
		Case2      1                       No
		Case3      0                       Yes
		Case4      0                       No
		---------------------------------------------------
		update error message in Case1,Case3,Case4.
	*/
	if ses.GetTxnHandler().InMultiStmtTransactionMode() && ses.GetTxnHandler().InActiveTxn() {
		ses.cleanCache()
	}
	// Commit drops the transaction of the session if its result is unknown. If the
	// session still has one, the error is of an inner transaction, such as the one
	// of DROP SNAPSHOT, and the transaction of the session must end here.
	unknownCommit := isTxnCommitResultUnknown(execErr)
	if unknownCommit && ses.GetTxnHandler().GetTxn() == nil {
		ses.Error(execCtx.reqCtx, execErr.Error())
		logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, execErr)
		return execErr
	}
	// A rejected first rename under autocommit=0 owns the newly opened
	// transaction. An existing transaction keeps its earlier statements.
	rejectedFirstRename := execCtx.txnOpt.activeTxnAtStartKnown && !execCtx.txnOpt.activeTxnAtStart &&
		errors.Is(execErr, compile.ErrSequenceRenameInTxn)
	execCtx.txnOpt.byRollback = execCtx.txnOpt.byRollback || rejectedFirstRename ||
		execCtx.txnOpt.accountUnavailable || isErrorRollbackWholeTxn(execErr) ||
		sessionRollsBackTxnOnError(ses, execErr)
	// Rollback discards the workspace. Only a live, unwritten T1 can be
	// replayed, regardless of how the ADD reached us (SQL or EXECUTE).
	var t1 TxnOperator
	canRestart := false
	if suppressFallbackAccounting {
		t1 = ses.GetTxnHandler().GetTxn()
		if t1 != nil {
			ws := t1.GetWorkspace()
			canRestart = ws != nil && ws.WriteOffset() == 0
		}
	}
	txnErr := ses.GetTxnHandler().Rollback(execCtx)
	if suppressFallbackAccounting {
		if execCtx.proc != nil {
			execCtx.proc.Base.TxnOperator = nil
		}
		if txnErr != nil {
			// A failed or queued unlock alone is retryable. Never mask an
			// independent rollback failure, even if unlock also failed.
			status := ses.GetTxnHandler().LastBoundedUnlockStatus()
			outcome, ok := t1.(interface{ RollbackFailedOnlyOnUnlock() bool })
			if ok && outcome.RollbackFailedOnlyOnUnlock() &&
				(status == lockservice.BoundedUnlockDeferredQueued || status == lockservice.BoundedUnlockFailed) {
				ses.Error(execCtx.reqCtx, txnErr.Error())
				txnErr = normalizeInstantAddCopyFallbackError(execCtx.reqCtx, execErr)
			}
		} else if !canRestart {
			txnErr = normalizeInstantAddCopyFallbackError(execCtx.reqCtx, execErr)
		}
		if txnErr != nil {
			incStatementErrorsCounter(execCtx.tenant, tenantId, execCtx.stmt)
		}
	}
	if txnErr != nil {
		ses.Error(execCtx.reqCtx, execErr.Error())
		// A nested fatal error may already have sealed the cleanup owner. Keep
		// the original typed failure for the client instead of masking it with
		// that owner's terminal rejection (or a secondary cleanup failure).
		if unknownCommit || moerr.MustRollbackTxn(execErr) {
			ses.Error(execCtx.reqCtx, txnErr.Error())
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, execErr)
			return execErr
		}
		logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, txnErr)
		return txnErr
	}
	if !suppressFallbackAccounting {
		logRolledBackStatement(execCtx.reqCtx, ses, execErr)
	}
	return execErr
}

// A successful rollback can produce the same two statement logs on every
// scheduled firing. Limit those logs only; transaction and panic failures have
// their own diagnostics and must not share this budget.
func logRolledBackStatement(ctx context.Context, ses FeSession, err error) {
	writeLog := true
	var fields []zap.Field
	if ctx != nil && ctx.Value(defines.SQLTaskBackgroundKey{}) == true {
		decision, allowed := logutil.AllowEvent("frontend.sql.task.statement.failed", logutil.DefaultRateLimitConfig)
		writeLog = allowed
		if allowed {
			fields = logutil.EventFieldsWithDecision(fields, decision)
		}
	}
	if writeLog {
		ses.Error(ctx, err.Error(), fields...)
	}
	logStatementStringStatusWithLog(ctx, ses, "", fail, err, writeLog)
}

func isTxnCommitResultUnknown(err error) bool {
	return moerr.FindTxnUnknown(err) != nil
}

// requestContextErr reports cancellation of the request that owns the
// statement.  A request can be cancelled when the client disconnects while
// execution is still finishing.  In that case the statement may have
// returned successfully, but committing it would make a cancelled DML
// visible after the client has already received an error.
func requestContextErr(execCtx *ExecCtx) error {
	if execCtx == nil || execCtx.reqCtx == nil {
		return nil
	}
	err := execCtx.reqCtx.Err()
	if err == nil {
		return nil
	}
	// KILL QUERY (and KILL CONNECTION) deliberately cancel the request
	// context while keeping the connection available for the former.  Their
	// existing protocol contract is to finish a read-only query without
	// turning it into a transaction error.  A client disconnect first marks
	// the routine as closing in beginClose, so a cancelled DML remains fenced.
	if errors.Is(err, context.Canceled) && isReadOnlyTransaction(execCtx) {
		if ses, ok := execCtx.ses.(*Session); ok {
			if rt := ses.getRoutine(); rt != nil && !rt.closing.Load() {
				return nil
			}
		}
	}
	return err
}

// isReadOnlyTransaction reports the write state that has actually reached the
// transaction workspace.  The statement kind alone is insufficient: DQL
// functions such as nextval and setval execute derived updates in the same
// transaction.  Treat a missing transaction as read-only because there is no
// transaction state that can be committed; fail closed for an active operator
// with a missing workspace.
func isReadOnlyTransaction(execCtx *ExecCtx) bool {
	if execCtx == nil || execCtx.ses == nil {
		return false
	}
	txnHandler := execCtx.ses.GetTxnHandler()
	if txnHandler == nil {
		return false
	}
	txnOp := txnHandler.GetTxn()
	return isReadOnlyTxnOp(txnOp)
}

func isReadOnlyTxnOp(txnOp TxnOperator) bool {
	if txnOp == nil {
		return true
	}
	workspace := txnOp.GetWorkspace()
	return workspace != nil && workspace.Readonly()
}

// execution succeeds during the transaction. commit the transaction
func commitTxnFunc(ses FeSession,
	execCtx *ExecCtx) (retErr error) {
	execCtx.ses.EnterFPrint(FPCommitTxn)
	defer execCtx.ses.ExitFPrint(FPCommitTxn)
	// Call a defer function -- if TxnCommitSingleStatement paniced, we
	// want to catch it and convert it to an error.
	defer func() {
		if r := recover(); r != nil {
			retErr = moerr.ConvertPanicError(execCtx.reqCtx, r)
		}
	}()

	//load data handle txn failure internally
	retErr = ses.GetTxnHandler().Commit(execCtx)
	if retErr != nil {
		logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, retErr)
	}
	return
}

// finish the transaction
func finishTxnFunc(ses FeSession, execErr error, execCtx *ExecCtx) (err error) {
	ses.EnterFPrint(FPFinishTxn)
	defer ses.ExitFPrint(FPFinishTxn)
	// First recover all panics.   If paniced, we will abort.
	if r := recover(); r != nil {
		recoverErr := moerr.ConvertPanicError(execCtx.reqCtx, r)
		ses.Error(execCtx.reqCtx, "recover from panic", zap.Error(recoverErr), zap.Error(execErr))
	}

	if execCtx.txnOpt.byCommit {
		if execErr == nil {
			execErr = requestContextErr(execCtx)
		}
		if execErr != nil {
			return rollbackTxnFunc(ses, execErr, execCtx)
		}
		//commit the txn by the COMMIT statement
		err = ses.GetTxnHandler().Commit(execCtx)
		if err != nil {
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
		}
	} else if execCtx.txnOpt.byRollback {
		//roll back the txn by the ROLLBACK statement
		err = ses.GetTxnHandler().Rollback(execCtx)
		if err != nil {
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return err
		}
		// Increment user rollback counter when rollback is successful
		v2.TxnUserRollbackCounter.Inc()
	} else {
		// A nested SQL CALL borrows the enclosing procedure's transaction.
		// Keep its completed writes on a CASE miss and propagate the error
		// so the owning procedure can stop and finish the transaction.
		if execErr == nil || keepNestedProcedureWritesOnCaseMiss(ses, execCtx, execErr) {
			if requestErr := requestContextErr(execCtx); requestErr != nil {
				execErr = requestErr
			} else {
				err = commitTxnFunc(ses, execCtx)
				if err == nil {
					return execErr
				}
				// if commitTxnFunc failed, we will roll back the transaction.
				// if commit panic, rollback below executed at the second time.
				execErr = err
			}
		}
		return rollbackTxnFunc(ses, execErr, execCtx)
	}
	return
}

// Internal migration statements must commit their own work. After migration
// the idle handler may have neither autocommit bit set, so both BEGIN and
// AND CHAIN must read the restored session setting.
func statementAutocommit(ses FeSession, inMigration bool) (bool, error) {
	if inMigration {
		return true, nil
	}
	return autocommitValue(ses)
}

type txnChain struct {
	hasPrevious bool
	isolation   pbtxn.TxnIsolation
	readOnly    bool
}

// Capture the effective characteristics before completion invalidates the
// operator. A one-shot isolation level or START TRANSACTION access mode can
// differ from the session defaults. An idle connection has nothing to inherit.
func (th *TxnHandler) chainOptions() (FeTxnOption, bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	if th.shareTxn {
		return FeTxnOption{}, false
	}
	opts := FeTxnOption{byBegin: true, chain: &txnChain{}}
	if th.inActiveTxnUnsafe() {
		opts.chain.hasPrevious = true
		opts.chain.isolation = th.txnOp.Txn().Isolation
		opts.chain.readOnly = th.txnReadOnly
	}
	return opts, true
}

// finishExplicitTxn owns COMMIT and ROLLBACK. Internal SQL must neither
// inherit a client's completion policy nor retire the client's connection.
func finishExplicitTxn(ses FeSession, execCtx *ExecCtx, opts tree.CompletionType) error {
	client, _ := ses.(*Session)
	userTxn := execCtx.clientSQLRequest && isTopLevelClientStatement(client, execCtx, execCtx.input) &&
		!client.GetIsInternal() && !client.GetTxnHandler().IsShareTxn()
	if userTxn {
		mode, err := client.GetSessionSysVar("completion_type")
		if err != nil {
			return err
		}
		// Each NO clause suppresses only its own default. The other action
		// may still apply, including when enabled explicitly.
		if mode == "CHAIN" && opts&tree.COMPLETION_TYPE_NO_CHAIN == 0 {
			opts |= tree.COMPLETION_TYPE_CHAIN
		}
		if mode == "RELEASE" && opts&tree.COMPLETION_TYPE_NO_RELEASE == 0 {
			opts |= tree.COMPLETION_TYPE_RELEASE
		}
	}
	var err error
	if opts&tree.COMPLETION_TYPE_CHAIN != 0 {
		err = finishAndChainTxn(ses, execCtx)
	} else {
		err = finishTxnFunc(ses, nil, execCtx)
	}
	if err == nil && userTxn && opts&tree.COMPLETION_TYPE_RELEASE != 0 {
		execCtx.releaseConnection = true
		execCtx.isLastStmt = true
	}
	return err
}

func finishAndChainTxn(ses FeSession, execCtx *ExecCtx) (err error) {
	th := ses.GetTxnHandler()
	opts, owned := th.chainOptions()
	if err = finishTxnFunc(ses, nil, execCtx); err != nil || !owned {
		return err
	}
	cleanupRetiredTempTablesAfterTxn(ses, execCtx)
	if execCtx.reqCtx != nil && execCtx.reqCtx.Err() != nil {
		return execCtx.reqCtx.Err()
	}

	// Use fresh BEGIN flags so the completion cannot also end the successor.
	opts.autoCommit, err = statementAutocommit(ses, execCtx.inMigration)
	if err != nil {
		return err
	}
	opts.txnUnlockWait = execCtx.txnOpt.txnUnlockWait
	next := &ExecCtx{
		reqCtx: execCtx.reqCtx, ses: ses, tenant: execCtx.tenant, resper: execCtx.resper,
		stmt: execCtx.stmt, txnOpt: opts,
	}
	client, _ := ses.(*Session)
	if client != nil && authorizationEpochFor(next.reqCtx, client) != nil {
		// The old statement's admitted snapshot can predate the commit.
		// Give the successor its own admission at the new session minimum.
		var epoch *authorizationEpoch
		next.reqCtx, epoch = beginAuthorizationEpoch(next.reqCtx, client, next)
		epoch.entered = true
		defer epoch.end()
	}
	if err = th.Create(next); err != nil {
		return err
	}
	admitted := false
	defer func() {
		if !admitted {
			next.txnOpt.byRollback = true
			err = errors.Join(err, th.Rollback(next))
		}
	}()
	if client != nil {
		if err = client.enterExecutionAccount(next, client.executionAccount.Load(), false); err != nil {
			return err
		}
	}
	err = next.reqCtx.Err()
	admitted = err == nil
	return err
}

type FeTxnOption struct {
	chain *txnChain
	//byBegin denotes the txn started by the BEGIN stmt
	byBegin bool
	//autoCommit the variable AUTOCOMMIT is enabled
	autoCommit bool
	//byCommit denotes the txn committed by the COMMIT
	byCommit bool
	//byRollback denotes the txn rolled back by the ROLLBACK.
	//or error types that need to roll back the whole txn.
	byRollback bool
	// An unavailable USE ACCOUNT target aborts earlier cross-account writes.
	accountUnavailable bool
	// activeTxnAtStart records whether the session already owned a transaction
	// before the current statement entered TxnHandler.Create.  SET TRANSACTION
	// uses it to distinguish an existing user transaction from the temporary
	// transaction created to execute the SET statement itself.
	activeTxnAtStart      bool
	activeTxnAtStartKnown bool
	// Capture the effective SELECT before planning can rewrite its expressions.
	sessionReadOnlyProbe bool
	// forcePessimisticObjectLifecycle marks lifecycle statements whose owning
	// transaction must be both pessimistic and RC.
	forcePessimisticObjectLifecycle bool
	// forcePessimisticLifecycleMode marks fixed-snapshot-compatible lifecycle
	// statements. They need real pessimistic locks but retain the transaction's
	// selected isolation level (including an existing SI snapshot).
	forcePessimisticLifecycleMode bool
	// implicitCommitBefore marks a top-level implicit-commit DDL statement. Its old
	// transaction has already been committed before authorization/planning;
	// the transaction created for the statement must be finalized separately.
	implicitCommitBefore bool
	// txnUnlockWait bounds the inline wait for remote lock release after the
	// statement's transaction commits or rolls back. Zero preserves ordinary
	// unbounded unlock behavior.
	txnUnlockWait time.Duration
}

func (opt *FeTxnOption) withTxnUnlockWait(wait time.Duration) *FeTxnOption {
	if opt != nil {
		opt.txnUnlockWait = wait
	}
	return opt
}

func (opt *FeTxnOption) Close() {
	opt.chain = nil
	opt.byBegin = false
	opt.autoCommit = true
	opt.byCommit = false
	opt.byRollback = false
	opt.accountUnavailable = false
	opt.activeTxnAtStart = false
	opt.activeTxnAtStartKnown = false
	opt.sessionReadOnlyProbe = false
	opt.forcePessimisticObjectLifecycle = false
	opt.forcePessimisticLifecycleMode = false
	opt.implicitCommitBefore = false
	opt.txnUnlockWait = 0
}

const (
	defaultServerStatus uint32 = uint32(SERVER_STATUS_AUTOCOMMIT)
	defaultOptionBits   uint32 = OPTION_AUTOCOMMIT
)

type TxnHandler struct {
	accountTxn *executionAccountTxn
	mu         sync.Mutex

	service string
	storage engine.Engine

	txnOp TxnOperator

	//connCtx is the ancestor of the txnCtx.
	//it is initialized at the TxnHandler object created and
	//exists always.
	//it starts from the routineCtx.
	connCtx context.Context

	// it is for the transaction and different from the requestCtx.
	// it is created before the transaction is started and
	// is not released after the transaction is commit or rollback.
	// the lifetime of txnCtx is longer than the requestCtx and
	// the same as the connCtx.
	// it inherits the connCtx.
	// it can not be canceled at the KillQuery
	txnCtx       context.Context
	txnCtxCancel context.CancelFunc

	shareTxn bool

	//the server status
	serverStatus uint32

	//the option bits
	optionBits uint32

	// footPrints for debugging, shared across all transactions in this session
	footPrints txnclient.FootPrints

	// Session isolation applies to every subsequently created transaction in
	// this session. Next isolation, when present, overrides it for exactly one
	// successfully created transaction generation.
	sessionTxnIsolation    pbtxn.TxnIsolation
	hasSessionTxnIsolation bool
	nextTxnIsolation       pbtxn.TxnIsolation
	hasNextTxnIsolation    bool

	// txnReadOnly is the access mode of the transaction owned by this
	// handler. It is resolved when a new transaction is created: an explicit
	// START TRANSACTION READ ONLY/READ WRITE mode wins; otherwise the
	// transaction inherits the session transaction_read_only default,
	// matching MySQL. The statement gate in executeStmtWithWorkspace rejects
	// writes with ERROR 1792 while it is set. Do not confuse this with
	// workspace.Readonly(), which is derived from actual write activity.
	txnReadOnly bool

	// lineageOwnerLifecycleValidation is set when an explicit user transaction
	// mutates data-branch owner catalogs. Such a transaction cannot take the
	// cluster-wide lifecycle row before doing its work: the client controls how
	// long it remains open. Commit instead fast-fails on the row, performs the SI
	// validation write, and immediately commits while holding the row.
	lineageOwnerLifecycleValidation bool

	// lastBoundedUnlockStatus records the terminal bounded-unlock outcome of the
	// most recently finished transaction owned by this handler. It is reset when
	// a new transaction starts, cleared on Close/SetShareTxn, and captured before
	// Commit/Rollback invalidates txnOp.
	lastBoundedUnlockStatus lockservice.BoundedUnlockStatus
}

func InitTxnHandler(service string, storage engine.Engine, connCtx context.Context, txnOp TxnOperator) *TxnHandler {
	if connCtx == nil {
		connCtx = context.Background()
	}
	ret := &TxnHandler{
		service:      service,
		storage:      &engine.EntireEngine{Engine: storage},
		connCtx:      connCtx,
		txnOp:        txnOp,
		shareTxn:     txnOp != nil,
		serverStatus: defaultServerStatus,
		optionBits:   defaultOptionBits,
	}
	ret.txnCtx, ret.txnCtxCancel = context.WithCancel(connCtx)
	return ret
}

func (th *TxnHandler) Close() {
	th.mu.Lock()
	defer th.mu.Unlock()
	th.storage = nil

	th.invalidateTxnUnsafe()
	th.connCtx = nil
	if th.txnCtxCancel != nil {
		th.txnCtxCancel()
	}
	th.txnCtx = nil
	th.shareTxn = false
	th.serverStatus = defaultServerStatus
	th.optionBits = defaultOptionBits
	th.hasSessionTxnIsolation = false
	th.hasNextTxnIsolation = false
	th.lastBoundedUnlockStatus = lockservice.BoundedUnlockNone
}

func txnIsolationFromSystemValue(ctx context.Context, value interface{}) (pbtxn.TxnIsolation, error) {
	text, ok := value.(string)
	if !ok {
		return 0, moerr.NewInvalidInputf(ctx, "invalid transaction isolation level %v", value)
	}

	switch strings.ToUpper(text) {
	case "READ-COMMITTED":
		return pbtxn.TxnIsolation_RC, nil
	case "REPEATABLE-READ":
		return pbtxn.TxnIsolation_SI, nil
	default:
		return 0, moerr.NewNotSupportedf(ctx, "transaction isolation level %s is not supported", text)
	}
}

func txnIsolationToSystemValue(isolation pbtxn.TxnIsolation) (string, bool) {
	switch isolation {
	case pbtxn.TxnIsolation_RC:
		return "READ-COMMITTED", true
	case pbtxn.TxnIsolation_SI:
		return "REPEATABLE-READ", true
	default:
		return "", false
	}
}

func serviceTxnIsolationSystemValue(service string) (string, bool) {
	value, ok := moruntime.ServiceRuntime(service).GetGlobalVariables(moruntime.TxnIsolation)
	if !ok {
		return "", false
	}
	isolation, ok := value.(pbtxn.TxnIsolation)
	if !ok {
		return "", false
	}
	return txnIsolationToSystemValue(isolation)
}

// normalizeTxnIsolationSystemValue is the upgrade read boundary. Older
// releases accepted READ-UNCOMMITTED and SERIALIZABLE in the compatibility
// catalog even though the txn client can execute only RC and SI. Keep new
// writes strict, but normalize those two legacy values to the service default
// so account sessions remain available and report the isolation they execute.
func normalizeTxnIsolationSystemValue(
	ctx context.Context,
	service string,
	value interface{},
) (string, pbtxn.TxnIsolation, error) {
	if isolation, err := txnIsolationFromSystemValue(ctx, value); err == nil {
		normalized, _ := txnIsolationToSystemValue(isolation)
		return normalized, isolation, nil
	}

	text, ok := value.(string)
	if !ok {
		return "", 0, moerr.NewInvalidInputf(ctx, "invalid transaction isolation level %v", value)
	}
	switch strings.ToUpper(text) {
	case "READ-UNCOMMITTED", "SERIALIZABLE":
		if normalized, ok := serviceTxnIsolationSystemValue(service); ok {
			isolation, _ := txnIsolationFromSystemValue(ctx, normalized)
			return normalized, isolation, nil
		}
		return "REPEATABLE-READ", pbtxn.TxnIsolation_SI, nil
	default:
		return "", 0, moerr.NewNotSupportedf(ctx,
			"transaction isolation level %s is not supported", text)
	}
}

func transactionIsolationDefaultValue(
	ctx context.Context,
	ses *Session,
	scope tree.TransactionScope,
) (string, error) {
	var value interface{}
	var err error
	switch scope {
	case tree.TransactionScopeNext:
		value, err = ses.GetSessionSysVar(transactionIsolationSystemVariable)
	case tree.TransactionScopeSession:
		value, err = ses.GetGlobalSysVar(transactionIsolationSystemVariable)
	case tree.TransactionScopeGlobal:
		if serviceValue, ok := serviceTxnIsolationSystemValue(ses.service); ok {
			value = serviceValue
		} else {
			value = "REPEATABLE-READ"
		}
	default:
		return "", moerr.NewInvalidInputf(ctx, "unsupported transaction scope %d", scope)
	}
	if err != nil {
		return "", err
	}
	normalized, _, err := normalizeTxnIsolationSystemValue(ctx, ses.service, value)
	return normalized, err
}

func transactionReadOnlyDefaultValue(
	ctx context.Context,
	ses *Session,
	scope tree.TransactionScope,
) (interface{}, error) {
	switch scope {
	case tree.TransactionScopeSession:
		// SESSION/LOCAL DEFAULT inherits the account-global value, just like
		// MySQL's transaction characteristics. It must not use the static
		// declaration default when SET GLOBAL has changed the account value.
		return ses.GetGlobalSysVar(transactionReadOnlySystemVariable)
	case tree.TransactionScopeGlobal:
		return gSysVarsDefs[transactionReadOnlySystemVariable].Default, nil
	case tree.TransactionScopeNext:
		return nil, moerr.NewNotSupported(ctx,
			"transaction access mode is only supported for SESSION scope")
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported transaction scope %d", scope)
	}
}

// TxnReadOnly reports the declared access mode of the transaction owned by
// this handler. It differs from isReadOnlyTxnOp: the latter is derived from
// actual write activity in the workspace, while this one comes from START
// TRANSACTION READ ONLY/READ WRITE or the session transaction_read_only
// default.
func (th *TxnHandler) TxnReadOnly() bool {
	if th == nil {
		return false
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.txnReadOnly
}

// resolveTxnReadOnlyAccessMode computes the access mode for the transaction
// being created. An explicit START TRANSACTION READ ONLY/READ WRITE mode
// overrides the session default; a plain BEGIN and implicit or autocommit
// transactions inherit the session transaction_read_only value, exactly like
// MySQL. It must run before the new transaction is created so every
// statement of the transaction observes the same mode.
func resolveTxnReadOnlyAccessMode(execCtx *ExecCtx) (bool, error) {
	if execCtx != nil && execCtx.txnOpt.byBegin {
		if chain := execCtx.txnOpt.chain; chain != nil && chain.hasPrevious {
			return chain.readOnly, nil
		}
		if beginStmt, ok := execCtx.stmt.(*tree.BeginTransaction); ok {
			switch beginStmt.Modes.RwMode {
			case tree.READ_WRITE_MODE_READ_ONLY:
				return true, nil
			case tree.READ_WRITE_MODE_READ_WRITE:
				return false, nil
			}
		}
	}
	return sessionTransactionReadOnly(execCtx)
}

// sessionTransactionReadOnly returns the session transaction_read_only
// default. Sessions without an initialized variable map (internal executor
// sessions) resolve to the registered default 0.
func sessionTransactionReadOnly(execCtx *ExecCtx) (bool, error) {
	if execCtx == nil || execCtx.ses == nil {
		return false, nil
	}
	value, err := execCtx.ses.GetSessionSysVar(transactionReadOnlySystemVariable)
	if err != nil {
		return false, err
	}
	return transactionReadOnlyValueEnabled(value), nil
}

func transactionReadOnlyValueEnabled(value interface{}) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int64:
		return v != 0
	case int32:
		return v != 0
	case int:
		return v != 0
	}
	return false
}

func (th *TxnHandler) setSessionTxnIsolation(isolation pbtxn.TxnIsolation) {
	th.mu.Lock()
	defer th.mu.Unlock()
	th.sessionTxnIsolation = isolation
	th.hasSessionTxnIsolation = true
	th.nextTxnIsolation = 0
	th.hasNextTxnIsolation = false
}

func (th *TxnHandler) setNextTxnIsolation(
	ctx context.Context,
	isolation pbtxn.TxnIsolation,
	allowCurrentStatementTxn bool,
) error {
	th.mu.Lock()
	defer th.mu.Unlock()
	if th.inActiveTxnUnsafe() && !allowCurrentStatementTxn {
		return moerr.NewCantChangeTxCharacteristics(ctx)
	}
	th.nextTxnIsolation = isolation
	th.hasNextTxnIsolation = true
	return nil
}

func (th *TxnHandler) nextTxnIsolationSnapshot() (pbtxn.TxnIsolation, bool) {
	if th == nil {
		return 0, false
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.nextTxnIsolation, th.hasNextTxnIsolation
}

func (th *TxnHandler) restoreNextTxnIsolation(isolation pbtxn.TxnIsolation, has bool) {
	if th == nil {
		return
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	if has {
		th.nextTxnIsolation = isolation
		th.hasNextTxnIsolation = true
		return
	}
	th.nextTxnIsolation = 0
	th.hasNextTxnIsolation = false
}

// txnIsolationUnsafe returns the isolation override for the transaction being
// created and whether a next-transaction override must be consumed after New
// successfully publishes an owned operator. The caller must hold th.mu.
func (th *TxnHandler) txnIsolationUnsafe(allowNext bool) (pbtxn.TxnIsolation, bool, bool) {
	if allowNext && th.hasNextTxnIsolation {
		return th.nextTxnIsolation, true, true
	}
	if th.hasSessionTxnIsolation {
		return th.sessionTxnIsolation, true, false
	}
	return 0, false, false
}

func (th *TxnHandler) GetConnCtx() context.Context {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.connCtx
}

func (th *TxnHandler) GetTxnCtx() context.Context {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.txnCtx
}

// invalidateTxnUnsafe releases the txnOp and clears the server status bit SERVER_STATUS_IN_TRANS
// It preserves autocommit-related flags (SERVER_STATUS_AUTOCOMMIT, OPTION_AUTOCOMMIT, OPTION_NOT_AUTOCOMMIT)
// since they are session-level settings that should persist across transactions.
func (th *TxnHandler) invalidateTxnUnsafe() {
	if th.accountTxn != nil {
		th.accountTxn.close()
		th.accountTxn = nil
	}
	th.txnOp = nil
	th.lineageOwnerLifecycleValidation = false
	// Preserve SERVER_STATUS_AUTOCOMMIT flag, only clear SERVER_STATUS_IN_TRANS
	clearBits(&th.serverStatus, uint32(SERVER_STATUS_IN_TRANS))
	// Preserve autocommit option bits (OPTION_AUTOCOMMIT or OPTION_NOT_AUTOCOMMIT), only clear OPTION_BEGIN
	clearBits(&th.optionBits, OPTION_BEGIN)
}

func (th *TxnHandler) requireLineageOwnerLifecycleValidation() {
	th.mu.Lock()
	defer th.mu.Unlock()
	th.lineageOwnerLifecycleValidation = true
}

func (th *TxnHandler) InActiveTxn() bool {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.inActiveTxnUnsafe()
}

// inActiveTxnUnsafe can not be used outside the TxnHandler.
// refresh server status also
func (th *TxnHandler) inActiveTxnUnsafe() bool {
	if th.txnOp != nil && th.txnCtx == nil {
		panic("txnOp != nil and txnCtx == nil")
	}
	return th.txnOp != nil && th.txnCtx != nil
}

// Create starts a new txn.
// option bits decide the actual behaviour
func (th *TxnHandler) Create(execCtx *ExecCtx) error {
	var err error
	execCtx.txnOpt.sessionReadOnlyProbe = execCtx.txnOpt.activeTxnAtStartKnown &&
		!execCtx.txnOpt.activeTxnAtStart && isSessionReadOnlyProbe(execCtx.effectiveTxnStatement)
	th.mu.Lock()
	defer th.mu.Unlock()

	if execCtx.txnOpt.forcePessimisticObjectLifecycle && th.inActiveTxnUnsafe() {
		meta := th.txnOp.Txn()
		if !meta.IsPessimistic() || meta.Isolation != pbtxn.TxnIsolation_RC {
			return moerr.NewNotSupported(
				execCtx.reqCtx,
				"object lifecycle statements require an existing pessimistic RC transaction",
			)
		}
	}
	if execCtx.txnOpt.forcePessimisticLifecycleMode && th.inActiveTxnUnsafe() {
		if !th.txnOp.Txn().IsPessimistic() {
			return moerr.NewNotSupported(
				execCtx.reqCtx,
				"lifecycle statements require an existing pessimistic transaction",
			)
		}
	}

	// BEGIN and implicit-commit statements own a fresh transaction.  The latter
	// has already committed any previous transaction at the statement boundary;
	// keeping this condition here also makes the post-boundary transaction
	// explicit and prevents TRUNCATE/RENAME from reusing a stale workspace.
	if execCtx.txnOpt.byBegin || execCtx.txnOpt.implicitCommitBefore || !th.inActiveTxnUnsafe() {
		// Resolve the access mode of the new transaction before it starts so
		// the statement gate observes it from the first statement onward.
		th.txnReadOnly, err = resolveTxnReadOnlyAccessMode(execCtx)
		if err != nil {
			return err
		}
		//commit existed txn anyway
		err = th.createUnsafe(execCtx)
		if err != nil {
			return err
		}
		resetBits(&th.serverStatus, defaultServerStatus)
		resetBits(&th.optionBits, defaultOptionBits)
		setBits(&th.serverStatus, uint32(SERVER_STATUS_IN_TRANS))

		if execCtx.txnOpt.byBegin {
			setBits(&th.optionBits, OPTION_BEGIN)
		} else {
			clearBits(&th.optionBits, OPTION_BEGIN)
		}

		if execCtx.txnOpt.autoCommit {
			clearBits(&th.optionBits, OPTION_NOT_AUTOCOMMIT)
			setBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
		} else {
			clearBits(&th.optionBits, OPTION_AUTOCOMMIT)
			setBits(&th.optionBits, OPTION_NOT_AUTOCOMMIT)
			clearBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
		}
	}
	return nil
}

// starts a new txn.
// if there is a txn existed, commit it before creating a new one.
func (th *TxnHandler) createUnsafe(execCtx *ExecCtx) (err error) {
	defer th.inActiveTxnUnsafe()
	if th.shareTxn {
		return moerr.NewInternalError(execCtx.reqCtx, "NewTxn: the share txn is not allowed to create new txn")
	}

	//in active txn
	//commit existed txn first
	err = th.commitUnsafe(execCtx)
	if err != nil {
		/*
			fix issue 6024.
			When we get a w-w conflict during commit the txn,
			we convert the error into a readable error.
		*/
		if moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			return moerr.NewInternalError(execCtx.reqCtx, writeWriteConflictsErrorInfo())
		}
		return err
	}

	defer func() {
		if err != nil {
			tenant := execCtx.tenant
			tenantInfo := execCtx.ses.GetTenantInfo()
			tenantId := uint32(0)
			if tenantInfo != nil {
				tenantId = tenantInfo.GetTenantID()
			}
			incTransactionErrorsCounter(tenant, tenantId, metric.SQLTypeBegin)
		}
	}()
	createdGeneration := false
	defer func() {
		panicValue := recover()
		if !createdGeneration {
			if panicValue != nil {
				panic(panicValue)
			}
			return
		}
		// Create owns cleanup only for the generation it published during this
		// call. Admission failures return before createUnsafe and therefore keep
		// any pre-existing transaction untouched.
		if panicValue != nil {
			// Preserve the original panic even if rollback itself fails or panics.
			// rollbackUnsafe invalidates the published generation on every terminal
			// path; ExecuteFuncWithRecover prevents cleanup from replacing the cause.
			_, _ = ExecuteFuncWithRecover(func() error {
				return th.rollbackUnsafe(execCtx, nil)
			})
			if th.txnOp != nil {
				th.invalidateTxnUnsafe()
				execCtx.ses.SetTxnId(dumpUUID[:])
			}
			panic(panicValue)
		}
		if err != nil {
			err = errors.Join(err, th.rollbackUnsafe(execCtx, nil))
		}
	}()

	err = th.createTxnOpUnsafe(execCtx)
	createdGeneration = th.txnOp != nil
	if err != nil {
		return err
	}
	if th.txnCtx == nil {
		panic("context should not be nil")
	}
	var accId uint32
	accId, err = defines.GetAccountId(execCtx.reqCtx)
	if err != nil {
		return err
	}
	tempCtx := defines.AttachAccountId(th.txnCtx, accId)
	//carefully, this context must be valid for a long term.
	err = th.storage.New(tempCtx, th.txnOp)
	if err != nil {
		execCtx.ses.SetTxnId(dumpUUID[:])
	} else {
		execCtx.ses.SetTxnId(th.txnOp.Txn().ID)
		err = disttae.CheckTxnIsValid(th.txnOp)
		if err != nil {
			return err
		}
	}
	return err
}

func requiresPessimisticObjectLifecycleTxn(
	ses FeSession,
	stmt tree.Statement,
	defaultDatabase string,
) bool {
	switch st := stmt.(type) {
	case *tree.CreateTable:
		// An explicit optimistic transaction must not publish a persistent
		// catalog mapping outside the CDC lifecycle guard.  Autocommit CREATE
		// TABLE statements already get their own transaction and must retain
		// the normal DDL path; forcing every such statement through the CDC
		// target protocol would also serialize unrelated DDL.  The admission
		// check in TxnHandler.Create rejects an active non-pessimistic txn.
		return !st.Temporary && ses != nil && ses.GetTxnHandler().InActiveTxn()
	case *tree.TruncateTable, *tree.CreatePitr, *tree.DropPitr, *tree.AlterPitr,
		*tree.AlterDatabase, *tree.DropDatabase, *tree.DropView, *tree.DropPropertyGraph, *tree.DropSequence, *tree.AlterView,
		*tree.AlterSequence, *tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase,
		*tree.DataBranchDiff, *tree.DataBranchMerge, *tree.DataBranchPick:
		return true
	case *tree.DropTable:
		// Ordinary DROP TABLE can resolve to a session temporary alias only after
		// parsing. Classify every target before admission so temp-only statements
		// do not inherit the persistent catalog protocol.
		return dropsPersistentTable(ses, st, defaultDatabase)
	case *tree.CreateView:
		return true
	default:
		return false
	}
}

// requiresPessimisticLifecycleModeTxn identifies lifecycle statements whose
// fixed caller snapshot is part of their semantics. They must use pessimistic
// mode so lifecycle barriers are physical locks, but forcing RC would change
// existing SI behavior.
func requiresPessimisticLifecycleModeTxn(
	ses FeSession,
	stmt tree.Statement,
	defaultDatabase string,
) bool {
	switch st := stmt.(type) {
	case *tree.CreateTable:
		// Publishing a named default needs a real shared catalog lock, even
		// in autocommit. Temporary schema creation owns a separate transaction.
		return !st.Temporary && plan2.CreateTableMayReferenceSequence(st)
	case *tree.AlterTable:
		return st.Table == nil || !isSessionTemporaryTable(ses, st.Table, defaultDatabase)
	case *tree.RenameTable,
		*tree.CloneTable, *tree.CloneDatabase,
		*tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase:
		return true
	default:
		return false
	}
}

// createTxnOpUnsafe creates a new txn operator using TxnClient. Should not be called outside txn.
func (th *TxnHandler) createTxnOpUnsafe(execCtx *ExecCtx) error {
	var err, err2 error
	var hasRecovered bool
	pu := getPu(execCtx.ses.GetService())
	if pu.TxnClient == nil {
		panic("must set txn client")
	}

	if th.shareTxn {
		return moerr.NewInternalError(execCtx.reqCtx, "NewTxnOperator: the share txn is not allowed to create new txn")
	}
	th.lastBoundedUnlockStatus = lockservice.BoundedUnlockNone

	var opts []txnclient.TxnOption
	rt := moruntime.ServiceRuntime(execCtx.ses.GetService())
	if rt != nil {
		if v, ok := rt.GetGlobalVariables(moruntime.TxnOptions); ok {
			opts = v.([]txnclient.TxnOption)
		}
	}
	if th.txnCtx == nil {
		panic("context should not be nil")
	}

	accountID := uint32(0)
	userName := ""
	connectionID := uint32(0)
	if execCtx.resper != nil {
		connectionID = execCtx.resper.GetU32(CONNID)
	}
	if execCtx.ses.GetTenantInfo() != nil {
		accountID = execCtx.ses.GetTenantInfo().TenantID
		userName = execCtx.ses.GetTenantInfo().User
	}
	// Tests must not change CN defaults while background task connections are live.
	// Lifecycle requirements below still take precedence over this scoped mode.
	if mode, ok := moruntime.GetTxnModeTestConfig(execCtx.ses.GetService(), accountID); ok {
		opts = append(opts, txnclient.WithTxnMode(mode))
	}
	sessionInfo := execCtx.ses.GetDebugString()
	opts = append(opts,
		txnclient.WithTxnCreateBy(
			accountID,
			userName,
			execCtx.ses.GetUUIDString(),
			connectionID),
		txnclient.WithSessionInfo(sessionInfo),
		txnclient.WithBeginAutoCommit(execCtx.txnOpt.byBegin, execCtx.txnOpt.autoCommit),
		txnclient.WithFootPrints(&th.footPrints))

	if execCtx.ses.GetFromRealUser() {
		opts = append(opts,
			txnclient.WithUserTxn())
	}

	// Attach session-level lock_wait_timeout to the txn so the lock service
	// uses it instead of the global config.
	if varVal, err := execCtx.ses.GetSessionSysVar("lock_wait_timeout"); err == nil {
		if seconds, ok := varVal.(int64); ok && seconds > 0 {
			opts = append(opts,
				txnclient.WithTxnLockWaitTimeout(time.Duration(seconds)*time.Second))
		}
	}

	// A DATA BRANCH create can use an independent background transaction for its
	// quota check and clone. Apply the required mode to that owning transaction;
	// shared explicit transactions keep their configured semantics and are
	// validated by the quota checker instead.
	selectedIsolation, hasSelectedIsolation, consumeNextTxnIsolation := th.txnIsolationUnsafe(
		!execCtx.txnOpt.sessionReadOnlyProbe &&
			statementConsumesNextTxnIsolation(execCtx.stmt, execCtx.txnOpt.autoCommit),
	)
	if chain := execCtx.txnOpt.chain; chain != nil && chain.hasPrevious {
		selectedIsolation, hasSelectedIsolation, consumeNextTxnIsolation = chain.isolation, true, false
	}
	backSes, forceBackgroundPessimistic := execCtx.ses.(*backSession)
	if execCtx.txnOpt.forcePessimisticObjectLifecycle ||
		// The statement export writer requests RC for its explicit transaction.
		// Only the internal logger's one-shot override changes the txn mode;
		// ordinary RC sessions retain their configured mode.
		(execCtx.txnOpt.byBegin && accountID == 0 && userName == "mo_logger" &&
			consumeNextTxnIsolation && selectedIsolation == pbtxn.TxnIsolation_RC) ||
		(forceBackgroundPessimistic && backSes.forcePessimisticRC) {
		// DROP, CREATE OR REPLACE VIEW, and object-scoped GRANT must
		// participate in one catalog-row lock protocol even when the deployment
		// default is optimistic/SI. The selector above still consumes a pending
		// one-shot isolation setting for this transaction generation.
		opts = append(opts,
			txnclient.WithTxnMode(pbtxn.TxnMode_Pessimistic),
			txnclient.WithTxnIsolation(pbtxn.TxnIsolation_RC))
	} else if execCtx.txnOpt.forcePessimisticLifecycleMode {
		opts = append(opts, txnclient.WithTxnMode(pbtxn.TxnMode_Pessimistic))
		if hasSelectedIsolation {
			opts = append(opts, txnclient.WithTxnIsolation(selectedIsolation))
		}
	} else if hasSelectedIsolation {
		opts = append(opts, txnclient.WithTxnIsolation(selectedIsolation))
	}
	txnUnlockWait := execCtx.txnOpt.txnUnlockWait
	if txnUnlockWait <= 0 && backSes != nil {
		txnUnlockWait = backSes.txnUnlockWait
	}
	boundedUnlock := txnUnlockWait > 0
	requestOwnsTimeout := backSes != nil && backSes.cancelTxnCreateWithRequest && !boundedUnlock
	useRequestContext := boundedUnlock || execCtx.txnOpt.chain != nil
	if (requestOwnsTimeout || useRequestContext) && execCtx.reqCtx == nil {
		return moerr.NewInternalErrorNoCtx("request context is required for cancellable transaction creation")
	}
	if boundedUnlock {
		opts = append(opts, txnclient.WithBoundedTxnUnlock(txnUnlockWait))
	}
	if backSes != nil && backSes.authorizationSnapshot != nil {
		opts = append(opts, txnclient.WithAuthorizationSnapshot(backSes.authorizationSnapshot))
	} else if ses, ok := execCtx.ses.(*Session); ok {
		admission, err := statementSnapshotOption(execCtx.reqCtx, ses, pu.TxnClient)
		if err != nil {
			return err
		}
		if admission != nil {
			opts = append(opts, admission)
		}
	}

	var (
		tempCtx    context.Context
		tempCancel context.CancelFunc
	)
	if requestOwnsTimeout {
		// The request deadline owns the freshness wait for this control-plane
		// transaction. Do not shorten it with the ordinary creation timeout.
		tempCtx, tempCancel = context.WithCancel(execCtx.reqCtx)
	} else {
		parentCtx := th.txnCtx
		if useRequestContext {
			// KILL QUERY must interrupt waits for lock cleanup capacity or
			// successor admission. Only creation uses the request lifetime.
			parentCtx = execCtx.reqCtx
		}
		tempCtx, tempCancel = context.WithTimeoutCause(
			parentCtx,
			pu.SV.CreateTxnOpTimeout.Duration,
			moerr.CauseCreateTxnOpUnsafe,
		)
	}
	defer tempCancel()

	txnClient := pu.TxnClient
	err, hasRecovered = ExecuteFuncWithRecover(func() error {
		th.txnOp, err2 = txnClient.New(
			tempCtx,
			execCtx.ses.getLastCommitTS(),
			opts...)
		return err2
	})
	if err != nil || hasRecovered {
		return moerr.AttachCause(tempCtx, err)
	}
	if th.txnOp == nil {
		return moerr.NewInternalError(execCtx.reqCtx, "NewTxnOperator: txnClient new a null txn")
	}
	if consumeNextTxnIsolation {
		th.hasNextTxnIsolation = false
		if ses, ok := execCtx.ses.(*Session); ok {
			ses.markMigrationSystemVarReplayable(migrationNextTxnIsolationKey, true)
		}
	}
	return err
}

func (th *TxnHandler) GetTxn() TxnOperator {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.txnOp
}

// LastBoundedUnlockStatus returns the terminal bounded-unlock status captured
// when this handler's most recent transaction finished committing or rolling
// back, or lockservice.BoundedUnlockNone if no bounded unlock has finished for
// the current/previous transaction.
func (th *TxnHandler) LastBoundedUnlockStatus() lockservice.BoundedUnlockStatus {
	if th == nil {
		return lockservice.BoundedUnlockNone
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.lastBoundedUnlockStatus
}

// Commit commits the txn.
// option bits decide the actual commit behaviour
func (th *TxnHandler) Commit(execCtx *ExecCtx) error {
	execCtx.ses.EnterFPrint(FPCommit)
	defer execCtx.ses.ExitFPrint(FPCommit)
	var err error
	th.mu.Lock()
	defer th.mu.Unlock()
	if tx := th.accountTxn; tx != nil && tx.retired.Load() {
		return errors.Join(executionAccountRollback(execCtx.reqCtx), th.rollbackUnsafe(execCtx, nil))
	}
	/*
		Commit Rules:
		1, if it is in single-statement mode:
			it commits.
		2, if it is in multi-statement mode:
			if the statement is the one can be executed in the active transaction,
				the transaction need to be committed at the end of the statement.
	*/
	if !bitsIsSet(th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT) ||
		th.inActiveTxnUnsafe() && needToFinishTransactionAtStatementEnd(execCtx) ||
		execCtx.txnOpt.byCommit {
		execCtx.ses.EnterFPrint(FPCommitBeforeCommitUnsafe)
		defer execCtx.ses.ExitFPrint(FPCommitBeforeCommitUnsafe)
		err = th.commitUnsafe(execCtx)
		if err != nil {
			return err
		}
	} else if owner := upstreamUserSession(execCtx.ses); owner != nil {
		owner.commitTempTableStatement(
			tempTableTxnKey(th.txnOp),
			tempTableStatementKey(execCtx.ses, th.shareTxn),
		)
	}
	//do nothing
	return nil
}

// commitBeforeStatement ends the transaction that precedes a statement with
// MySQL's implicit-commit-before rule or starts a replacement BEGIN. It
// intentionally bypasses Commit's option-bit policy: an explicit BEGIN or AUTOCOMMIT=0 must not keep the old
// workspace alive across TRUNCATE or RENAME TABLE. The unsafe path remains the sole
// owner of commit-result-unknown, temporary-table, and DDL-generation cleanup.
func (th *TxnHandler) commitBeforeStatement(execCtx *ExecCtx) error {
	if th == nil || execCtx == nil {
		return nil
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.commitUnsafe(execCtx)
}

// validateLineageOwnerLifecycleBeforeCommitUnsafe is the single terminal
// admission point for explicit transactions that mutated data-branch owner
// catalogs. Callers hold th.mu and proceed directly to the physical commit, so
// a successful validation write remains in the same transaction and cannot be
// separated from commit by another frontend operation.
func (th *TxnHandler) validateLineageOwnerLifecycleBeforeCommitUnsafe(execCtx *ExecCtx) error {
	if !th.lineageOwnerLifecycleValidation {
		return nil
	}
	err := validateDataBranchLineageOwnerLifecycleAtCommit(
		execCtx.reqCtx, execCtx.ses, th.txnOp,
	)
	if err == nil {
		return nil
	}
	// Validation failure is terminal. Use the transaction cleanup context so
	// request cancellation cannot leave the transaction or its catalog locks
	// alive after any implicit or explicit commit path returns the error.
	return errors.Join(err, th.rollbackUnsafe(execCtx, nil))
}

func (th *TxnHandler) commitUnsafe(execCtx *ExecCtx) error {
	execCtx.ses.EnterFPrint(FPCommitUnsafe)
	defer execCtx.ses.ExitFPrint(FPCommitUnsafe)
	traceCtx := th.txnCtx
	if execCtx.reqCtx != nil && execCtx.reqCtx != th.txnCtx {
		traceCtx = execCtx.reqCtx
	}
	_, span := trace.Start(traceCtx, "TxnHandler.CommitTxn",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End(trace.WithStatementExtra(execCtx.ses.GetTxnId(), execCtx.ses.GetStmtId(), execCtx.ses.GetSqlOfStmt()))
	var err, err2 error
	var hasRecovered, hasRecovered2 bool
	defer th.inActiveTxnUnsafe()
	if !th.inActiveTxnUnsafe() || th.shareTxn {
		return nil
	}
	if th.txnOp == nil {
		th.invalidateTxnUnsafe()
	}
	if th.txnCtx == nil {
		panic("context should not be nil")
	}

	storage := th.storage
	commitCtx := th.txnCtx
	// A terminal commit for a DML statement belongs to the statement request,
	// so a client disconnect can still abort it before it becomes visible.  A
	// read-only statement must retain the transaction context for its whole
	// finalization: KILL QUERY cancels reqCtx by design, and that cancellation
	// may race with Commit after the initial requestContextErr check.
	if execCtx != nil && execCtx.reqCtx != nil && !isReadOnlyTxnOp(th.txnOp) {
		commitCtx = execCtx.reqCtx
	}
	ctx2, cancel := context.WithTimeoutCause(
		commitCtx,
		storage.Hints().CommitOrRollbackTimeout,
		moerr.CauseCommitUnsafe,
	)
	defer cancel()
	if sess, ok := execCtx.ses.(*Session); ok {
		if token := sess.currentRunSQLToken(); token != 0 {
			ctx2 = txnclient.WithRunSQLSkipToken(ctx2, token)
		}
	}
	if tx := th.accountTxn; tx != nil {
		validationErr, _ := ExecuteFuncWithRecover(func() error {
			if tx.retired.Load() {
				return executionAccountRollback(ctx2)
			}
			return validateExecutionAccounts(ctx2, execCtx.ses.(*Session), th.txnOp, tx.accounts)
		})
		if validationErr == nil && tx.retired.Load() {
			validationErr = executionAccountRollback(ctx2)
		}
		if validationErr != nil {
			return errors.Join(validationErr, th.rollbackUnsafe(execCtx, nil))
		}
	}
	val, e := execCtx.ses.GetSessionSysVar("mo_pk_check_by_dn")
	if e != nil {
		return e
	}
	if val != nil {
		ctx2 = context.WithValue(ctx2, defines.PkCheckByTN{}, val.(int8))
	}
	defer func() {
		// metric count
		tenant := execCtx.ses.GetTenantName()
		tenantInfo := execCtx.ses.GetTenantInfo()
		tenantId := uint32(0)
		if tenantInfo != nil {
			tenantId = tenantInfo.GetTenantID()
		}
		incTransactionCounter(tenant, tenantId)
		if err != nil {
			incTransactionErrorsCounter(tenant, tenantId, metric.SQLTypeCommit)
		}
	}()

	if execCtx.ses.GetLogLevel().Enabled(zap.DebugLevel) {
		txnId := th.txnOp.Txn().DebugString()
		execCtx.ses.Debugf(execCtx.reqCtx, "CommitTxn txnId:%s", txnId)
		defer func() {
			execCtx.ses.Debugf(execCtx.reqCtx, "CommitTxn exit txnId:%s", txnId)
		}()
	}
	execCtx.ses.EnterFPrint(FPCommitUnsafeBeforeCommit)
	defer execCtx.ses.ExitFPrint(FPCommitUnsafeBeforeCommit)
	if err := th.validateLineageOwnerLifecycleBeforeCommitUnsafe(execCtx); err != nil {
		return err
	}
	if err := th.applySequenceObligationsBeforeCommitUnsafe(execCtx); err != nil {
		return err
	}
	if th.txnOp != nil {
		execCtx.ses.EnterFPrint(FPCommitUnsafeBeforeCommitWithTxn)
		defer execCtx.ses.ExitFPrint(FPCommitUnsafeBeforeCommitWithTxn)
		commitTs := th.txnOp.Txn().CommitTS
		tempTxnKey := tempTableTxnKey(th.txnOp)
		haveDDL := th.txnOp.GetWorkspace().GetHaveDDL()
		execCtx.ses.SetTxnId(th.txnOp.Txn().ID)
		commitResultUnknown := false
		err, hasRecovered = ExecuteFuncWithRecover(func() error {
			return th.txnOp.Commit(ctx2)
		})
		// CommitTS is assigned by the transaction operator while Commit runs.
		// Capture the final value before any failure path invalidates txnOp so
		// the next session transaction cannot start before this commit. After a
		// panic, retain the pre-commit value because the operator may have been
		// left in a state that is unsafe to inspect.
		if !hasRecovered {
			commitTs = th.txnOp.Txn().CommitTS
			th.lastBoundedUnlockStatus = txnclient.LastBoundedUnlockStatus(th.txnOp)
		}
		if err != nil {
			err = moerr.AttachCause(ctx2, err)
			commitResultUnknown = isTxnCommitResultUnknown(err)
			if hasRecovered {
				execCtx.ses.EnterFPrint(FPCommitUnsafeBeforeRollbackWhenCommitPanic)
				defer execCtx.ses.ExitFPrint(FPCommitUnsafeBeforeRollbackWhenCommitPanic)
				err2, hasRecovered2 = ExecuteFuncWithRecover(func() error {
					return th.txnOp.Rollback(ctx2)
				})
				if !hasRecovered2 {
					th.lastBoundedUnlockStatus = txnclient.LastBoundedUnlockStatus(th.txnOp)
				} else {
					th.lastBoundedUnlockStatus = lockservice.BoundedUnlockNone
				}
				if err2 != nil || hasRecovered2 {
					//rollback error or panic again
					err = errors.Join(err, moerr.AttachCause(ctx2, err2))
				}
			}
			advanceDDLVersionAfterDiscardedTxnDDL(execCtx.ses, haveDDL)
			if !commitResultUnknown {
				th.invalidateTxnUnsafe()
			}
		}
		execCtx.ses.updateLastCommitTS(commitTs)
		if owner := upstreamUserSession(execCtx.ses); owner != nil {
			if err == nil || commitResultUnknown {
				// An unknown commit result may have persisted the physical
				// relation. Preserve its alias so connection cleanup can still
				// remove it; only known discarded transactions are restored.
				owner.commitTempTableTransaction(tempTxnKey)
			} else {
				owner.rollbackTempTableTransaction(tempTxnKey)
			}
		}
		if commitResultUnknown {
			// ErrTxnUnknown is terminal for this frontend handle. The operator
			// has already finalized its workspace non-destructively; retaining it
			// lets later rollback/connection cleanup reach destructive cleanup.
			th.invalidateTxnUnsafe()
			execCtx.ses.SetTxnId(dumpUUID[:])
			return err
		}
	}
	th.invalidateTxnUnsafe()
	execCtx.ses.SetTxnId(dumpUUID[:])
	return err
}

// Rollback rolls back the txn
// the option bits decide the actual behavior
func (th *TxnHandler) Rollback(execCtx *ExecCtx) error {
	return th.rollback(execCtx, nil)
}

// rollbackWithContext rolls back the txn using operationCtx as the parent of
// the storage rollback context. Normal statement rollback intentionally uses
// the transaction context so that request cancellation cannot skip cleanup.
func (th *TxnHandler) rollbackWithContext(
	operationCtx context.Context,
	execCtx *ExecCtx,
) error {
	return th.rollback(execCtx, operationCtx)
}

func (th *TxnHandler) rollback(
	execCtx *ExecCtx,
	operationCtx context.Context,
) error {
	execCtx.ses.EnterFPrint(FPRollback)
	defer execCtx.ses.ExitFPrint(FPRollback)
	var err error
	var hasRecovered bool
	th.mu.Lock()
	defer th.mu.Unlock()
	if tx := th.accountTxn; tx != nil && tx.retired.Load() {
		execCtx.txnOpt.byRollback = true
	}
	/*
			Rollback Rules:
			1, if it is in single-statement mode (Case2):
				it rollbacks.
			2, if it is in multi-statement mode (Case1,Case3,Case4):
		        the transaction need to be rollback at the end of the statement.
				(every error will abort the transaction.)
	*/
	if !bitsIsSet(th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT) ||
		th.inActiveTxnUnsafe() && needToFinishTransactionAtStatementEnd(execCtx) ||
		execCtx.txnOpt.byRollback {
		execCtx.ses.EnterFPrint(FPRollbackUnsafe1)
		defer execCtx.ses.ExitFPrint(FPRollbackUnsafe1)
		//Case1.1: autocommit && not_begin
		//Case1.2: (not_autocommit || begin) && activeTxn && needToBeCommitted
		//Case1.3: the error that should rollback the whole txn
		err = th.rollbackUnsafe(execCtx, operationCtx)
	} else {
		//Case2: not ( autocommit && !begin ) && not ( activeTxn && needToBeCommitted )
		//<==>  ( not_autocommit || begin ) && not ( activeTxn && needToBeCommitted )
		//just rollback statement
		execCtx.ses.EnterFPrint(FPRollbackUnsafe2)
		defer execCtx.ses.ExitFPrint(FPRollbackUnsafe2)
		//non derived statement
		if th.txnOp != nil && !execCtx.ses.IsDerivedStmt() {
			rollbackCtx := th.txnCtx
			if operationCtx != nil {
				rollbackCtx = operationCtx
			}
			err, hasRecovered = ExecuteFuncWithRecover(func() error {
				return th.txnOp.GetWorkspace().RollbackLastStatement(rollbackCtx)
			})
			if err != nil || hasRecovered {
				err4 := th.rollbackUnsafe(execCtx, operationCtx)
				return errors.Join(err, err4)
			}
			if sess, ok := execCtx.ses.(*Session); ok {
				// The statement rollback rewound the failed statement's
				// workspace writes, including a SETVAL/restart reposition
				// the statement may have staged: that boundary never
				// persisted, so restore the issued-value protection the
				// staged removal hid (J2). Transaction rollback instead
				// discards both maps via clearSequenceObligations.
				sess.restoreStagedSequenceObligations()
			}
			if owner := upstreamUserSession(execCtx.ses); owner != nil {
				owner.rollbackTempTableStatement(
					tempTableTxnKey(th.txnOp),
					tempTableStatementKey(execCtx.ses, th.shareTxn),
				)
			}
		}
	}
	return err
}

// needToFinishTransactionAtStatementEnd reports whether the statement owns
// the active transaction and must finish it. SET TRANSACTION changes future
// transaction characteristics, so it must never commit or roll back a
// transaction that was already active when the statement started. The
// frontend still creates a transaction for every statement, including SET;
// clean up that statement-owned transaction when autocommit is disabled.
func needToFinishTransactionAtStatementEnd(execCtx *ExecCtx) bool {
	if execCtx == nil {
		return false
	}
	if execCtx.txnOpt.implicitCommitBefore || execCtx.txnOpt.sessionReadOnlyProbe {
		return true
	}
	if statementContainsTransactionCharacteristic(execCtx.stmt) {
		return execCtx.txnOpt.activeTxnAtStartKnown && !execCtx.txnOpt.activeTxnAtStart
	}
	// SET changes session state and must preserve an explicit transaction that
	// was already active. The frontend still creates a temporary transaction
	// for a standalone SET, so finish that transaction when there was no active
	// user transaction at statement start. SET autocommit=1 is handled by
	// TxnHandler.SetAutocommit, which commits the OFF -> ON transition directly.
	if IsParameterModificationStatement(execCtx.stmt) {
		return execCtx.txnOpt.activeTxnAtStartKnown && !execCtx.txnOpt.activeTxnAtStart
	}
	// Sequence DDL normally finishes an active user transaction. In a background
	// executor it is nested inside an enclosing clone or restore transaction and
	// must not finish that transaction early.
	if execCtx.ses != nil && execCtx.ses.IsBackgroundSession() && IsCreateDropSequence(execCtx.stmt) {
		return false
	}
	if NeedToBeCommittedInActiveTransaction(execCtx.stmt) {
		return true
	}
	return false
}

// Connector/J reads the session access mode before sending a write. Like SET,
// this metadata probe must neither start a user transaction nor consume its
// pending isolation level. A query that also reads data is a regular SELECT.
func isSessionReadOnlyProbe(stmt tree.Statement) bool {
	sel, ok := stmt.(*tree.Select)
	if !ok || sel.IsPerform || sel.With != nil || sel.TimeWindow != nil || sel.RankOption != nil ||
		len(sel.OrderBy) != 0 || sel.Limit != nil || sel.SelectLockInfo != nil ||
		sel.Ep != nil || len(sel.IntoVars) != 0 {
		return false
	}
	clause, ok := sel.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 || clause.Option != tree.QuerySpecOptionNone ||
		clause.Where != nil || clause.GroupBy != nil || clause.Having != nil || len(clause.Windows) != 0 {
		return false
	}
	v, ok := clause.Exprs[0].Expr.(*tree.VarExpr)
	if !ok || !v.System || v.Global || !isTransactionReadOnlySystemVariable(v.Name) {
		return false
	}
	// The MySQL parser represents an omitted FROM by a single unnamed table.
	if clause.From == nil || len(clause.From.Tables) != 1 {
		return false
	}
	aliased, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
	if !ok {
		return false
	}
	table, ok := aliased.Expr.(*tree.TableName)
	return ok && table.ObjectName == ""
}

// transactionIsolationAssignmentScope returns the transaction-characteristic
// scope carried by a system-variable assignment. The legacy Global flag wins
// for programmatically constructed ASTs that predate VarAssignmentExpr.TxnScope.
func transactionIsolationAssignmentScope(
	assign *tree.VarAssignmentExpr,
) (tree.TransactionScope, bool) {
	if assign == nil || !assign.System || !isTransactionIsolationSystemVariable(assign.Name) {
		return 0, false
	}
	if assign.Global {
		return tree.TransactionScopeGlobal, true
	}
	return assign.TxnScope, true
}

// transactionReadOnlyAssignmentScope returns the transaction-characteristic
// scope carried by a transaction_read_only/tx_read_only assignment. The
// legacy Global flag wins for programmatically constructed ASTs, matching the
// isolation-variable helper above.
func transactionReadOnlyAssignmentScope(
	assign *tree.VarAssignmentExpr,
) (tree.TransactionScope, bool) {
	if assign == nil || !assign.System || !isTransactionReadOnlySystemVariable(assign.Name) {
		return 0, false
	}
	if assign.Global {
		return tree.TransactionScopeGlobal, true
	}
	return assign.TxnScope, true
}

// statementContainsTransactionCharacteristic identifies statements with any
// transaction-characteristic assignment. Treat the whole SET statement as
// preserving an already active user transaction even when it also contains
// unrelated assignments; otherwise the generic SET lifecycle can commit or
// roll back prior work when the transaction-characteristic assignment
// succeeds or fails.
func statementContainsTransactionCharacteristic(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.SetTransaction:
		return true
	case *tree.SetVar:
		for _, assign := range st.Assignments {
			if _, ok := transactionIsolationAssignmentScope(assign); ok {
				return true
			}
			if _, ok := transactionReadOnlyAssignmentScope(assign); ok {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// statementConsumesNextTxnIsolation marks semantic transaction admission.
// SET statements and autocommit PREPARE statements can create an
// implementation-only frontend transaction; those temporary owners must never
// consume a NEXT override intended for the next application transaction. With
// autocommit disabled, PREPARE owns the user transaction that remains active
// after the statement, so it must consume the NEXT override consistently with
// the transaction it creates.
func statementConsumesNextTxnIsolation(stmt tree.Statement, autoCommit bool) bool {
	switch stmt.(type) {
	case *tree.SetVar, *tree.SetTransaction:
		return false
	case *tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar:
		return !autoCommit
	default:
		return true
	}
}

func (th *TxnHandler) rollbackUnsafe(
	execCtx *ExecCtx,
	operationCtx context.Context,
) error {
	execCtx.ses.EnterFPrint(FPRollbackUnsafe)
	defer execCtx.ses.ExitFPrint(FPRollbackUnsafe)
	traceCtx := th.txnCtx
	if execCtx.reqCtx != nil && execCtx.reqCtx != th.txnCtx {
		traceCtx = execCtx.reqCtx
	}
	_, span := trace.Start(traceCtx, "TxnHandler.RollbackTxn",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End(trace.WithStatementExtra(execCtx.ses.GetTxnId(), execCtx.ses.GetStmtId(), execCtx.ses.GetSqlOfStmt()))
	var err error
	var hasRecovered bool
	defer th.inActiveTxnUnsafe()
	if !th.inActiveTxnUnsafe() || th.shareTxn {
		return nil
	}

	if th.txnOp == nil {
		th.invalidateTxnUnsafe()
	}
	if th.txnCtx == nil {
		panic("context should not be nil")
	}

	rollbackCtx := th.txnCtx
	if operationCtx != nil {
		rollbackCtx = operationCtx
	}
	ctx2, cancel := context.WithTimeoutCause(
		rollbackCtx,
		th.storage.Hints().CommitOrRollbackTimeout,
		moerr.CauseRollbackUnsafe,
	)
	defer cancel()
	if sess, ok := execCtx.ses.(*Session); ok {
		if token := sess.currentRunSQLToken(); token != 0 {
			ctx2 = txnclient.WithRunSQLSkipToken(ctx2, token)
		}
	}
	defer func() {
		// metric count
		tenant := execCtx.ses.GetTenantName()
		tenantInfo := execCtx.ses.GetTenantInfo()
		tenantId := uint32(0)
		if tenantInfo != nil {
			tenantId = tenantInfo.GetTenantID()
		}
		incTransactionCounter(tenant, tenantId)
		incTransactionErrorsCounter(tenant, tenantId, metric.SQLTypeOther) // exec rollback cnt
		if err != nil {
			incTransactionErrorsCounter(tenant, tenantId, metric.SQLTypeRollback)
		}
	}()
	if execCtx.ses.GetLogLevel().Enabled(zap.DebugLevel) {
		txnId := th.txnOp.Txn().DebugString()
		execCtx.ses.Debugf(execCtx.reqCtx, "RollbackTxn txnId:%s", txnId)
		defer func() {
			execCtx.ses.Debugf(execCtx.reqCtx, "RollbackTxn exit txnId:%s", txnId)
		}()
	}
	execCtx.ses.EnterFPrint(FPRollbackUnsafeBeforeRollback)
	defer execCtx.ses.ExitFPrint(FPRollbackUnsafeBeforeRollback)
	if th.txnOp != nil {
		execCtx.ses.EnterFPrint(FPRollbackUnsafeBeforeRollbackWithTxn)
		defer execCtx.ses.ExitFPrint(FPRollbackUnsafeBeforeRollbackWithTxn)
		execCtx.ses.SetTxnId(th.txnOp.Txn().ID)
		tempTxnKey := tempTableTxnKey(th.txnOp)
		ws := th.txnOp.GetWorkspace()
		haveDDL := ws != nil && ws.GetHaveDDL()
		err, hasRecovered = ExecuteFuncWithRecover(func() error {
			return th.txnOp.Rollback(ctx2)
		})
		if !hasRecovered {
			th.lastBoundedUnlockStatus = txnclient.LastBoundedUnlockStatus(th.txnOp)
		} else {
			th.lastBoundedUnlockStatus = lockservice.BoundedUnlockNone
		}
		advanceDDLVersionAfterDiscardedTxnDDL(execCtx.ses, haveDDL)
		if err != nil || hasRecovered {
			err = moerr.AttachCause(ctx2, err)
			th.invalidateTxnUnsafe()
		}
		if owner := upstreamUserSession(execCtx.ses); owner != nil {
			owner.rollbackTempTableTransaction(tempTxnKey)
		}
	}
	if sess, ok := execCtx.ses.(*Session); ok {
		// Issued-value obligations of transaction-local sequence generations
		// belong to the dying transaction; never let them stamp a later one.
		sess.clearSequenceObligations()
	}
	th.invalidateTxnUnsafe()
	execCtx.ses.SetTxnId(dumpUUID[:])
	return err
}

func advanceDDLVersionAfterDiscardedTxnDDL(ses FeSession, haveDDL bool) {
	if !haveDDL {
		return
	}
	if session := upstreamUserSession(ses); session != nil {
		// Plans rebuilt against transaction-local DDL must not survive the
		// rollback or failed terminal outcome of the workspace that supplied
		// their schema.
		session.advanceDDLVersion()
	}
}

/*
SetAutocommit sets the value of the system variable 'autocommit'.

It commits the active transaction if the old value is false and the new value is true.
*/
func (th *TxnHandler) SetAutocommit(execCtx *ExecCtx, old, on bool) error {
	execCtx.ses.EnterFPrint(FPSetAutoCommit)
	defer execCtx.ses.ExitFPrint(FPSetAutoCommit)
	th.mu.Lock()
	defer th.mu.Unlock()
	//on -> on : do nothing
	//off -> on : commit active txn
	//	if commit failed, clean OPTION_AUTOCOMMIT
	//	if commit succeeds, clean OPTION_BEGIN | OPTION_NOT_AUTOCOMMIT
	//		and set SERVER_STATUS_AUTOCOMMIT
	//on -> off :
	//	clean OPTION_AUTOCOMMIT
	//	clean SERVER_STATUS_AUTOCOMMIT
	//	set OPTION_NOT_AUTOCOMMIT
	//off -> off : do nothing
	if !old && on { //off -> on
		//activating autocommit
		err := th.commitUnsafe(execCtx)
		if err != nil {
			clearBits(&th.optionBits, OPTION_AUTOCOMMIT)
			return err
		}
		clearBits(&th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT)
		setBits(&th.optionBits, OPTION_AUTOCOMMIT)
		setBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
	} else if old && !on { //on -> off
		th.setAutocommitOffUnsafe()
	}
	return nil
}

// initAutocommit applies the inherited mode to a fresh session, before it can
// start a client transaction.
func (th *TxnHandler) initAutocommit(on bool) {
	if on {
		th.setAutocommitOn()
		return
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	th.setAutocommitOffUnsafe()
}

// restoreIdleAutocommit publishes the session setting after internal migration
// transactions finish. Create installs the transaction options for the next
// client statement from that same setting.
func (th *TxnHandler) restoreIdleAutocommit(on bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	if on {
		th.setAutocommitOnLocked()
		return
	}
	clearBits(&th.optionBits, OPTION_BEGIN|OPTION_AUTOCOMMIT|OPTION_NOT_AUTOCOMMIT)
	clearBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
}

func (th *TxnHandler) setAutocommitOffUnsafe() {
	clearBits(&th.optionBits, OPTION_AUTOCOMMIT)
	clearBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
	setBits(&th.optionBits, OPTION_NOT_AUTOCOMMIT)
}

// withDerivedAutocommit restores both masks exactly, even on query failure.
func (th *TxnHandler) withDerivedAutocommit() func() {
	th.mu.Lock()
	optionBits, serverStatus := th.optionBits, th.serverStatus
	th.setAutocommitOnLocked()
	th.mu.Unlock()
	return func() {
		th.mu.Lock()
		th.optionBits, th.serverStatus = optionBits, serverStatus
		th.mu.Unlock()
	}
}

func (th *TxnHandler) setAutocommitOn() {
	th.mu.Lock()
	defer th.mu.Unlock()
	th.setAutocommitOnLocked()
}

func (th *TxnHandler) setAutocommitOnLocked() {
	clearBits(&th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT)
	setBits(&th.optionBits, OPTION_AUTOCOMMIT)
	setBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
}

func (th *TxnHandler) IsShareTxn() bool {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.shareTxn
}

// SetShareTxn updates the shared transaction operator.
// This is used to reuse a TxnHandler with a new transaction without recreating the entire object.
func (th *TxnHandler) SetShareTxn(txnOp TxnOperator) {
	th.mu.Lock()
	defer th.mu.Unlock()
	th.txnOp = txnOp
	th.shareTxn = txnOp != nil
	th.lastBoundedUnlockStatus = lockservice.BoundedUnlockNone
}

func (th *TxnHandler) SetOptionBits(bits uint32) {
	th.mu.Lock()
	defer th.mu.Unlock()
	setBits(&th.optionBits, bits)
}

func (th *TxnHandler) GetOptionBits() uint32 {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.optionBits
}

func (th *TxnHandler) SetServerStatus(status uint16) {
	th.mu.Lock()
	defer th.mu.Unlock()
	setBits(&th.serverStatus, uint32(status))
}

func (th *TxnHandler) GetServerStatus() uint16 {
	th.mu.Lock()
	defer th.mu.Unlock()
	return uint16(th.serverStatus)
}

func (th *TxnHandler) InMultiStmtTransactionMode() bool {
	th.mu.Lock()
	defer th.mu.Unlock()
	return bitsIsSet(th.optionBits, OPTION_NOT_AUTOCOMMIT|OPTION_BEGIN)
}

func (th *TxnHandler) GetStorage() engine.Engine {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.storage
}

func (th *TxnHandler) OptionBitsIsSet(bit uint32) bool {
	th.mu.Lock()
	defer th.mu.Unlock()
	return bitsIsSet(th.optionBits, bit)
}
