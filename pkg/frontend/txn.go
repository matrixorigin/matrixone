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
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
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
	incStatementErrorsCounter(execCtx.tenant, tenantId, execCtx.stmt)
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
	ses.Error(execCtx.reqCtx, execErr.Error())
	if isTxnCommitResultUnknown(execErr) {
		logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, execErr)
		return execErr
	}
	execCtx.txnOpt.byRollback = execCtx.txnOpt.byRollback ||
		execCtx.txnOpt.accountUnavailable || isErrorRollbackWholeTxn(execErr) ||
		sessionRollsBackTxnOnError(ses, execErr)
	txnErr := ses.GetTxnHandler().Rollback(execCtx)
	if txnErr != nil {
		logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, txnErr)
		return txnErr
	}
	logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, execErr)
	return execErr
}

func isTxnCommitResultUnknown(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrTxnUnknown)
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

	th := ses.GetTxnHandler()
	var chain bool
	var inherited txnCharacteristics
	if execErr == nil {
		switch stmt := execCtx.stmt.(type) {
		case *tree.CommitTransaction:
			chain = execCtx.txnOpt.byCommit && stmt.Type == tree.COMPLETION_TYPE_CHAIN
		case *tree.RollbackTransaction:
			chain = execCtx.txnOpt.byRollback && stmt.Type == tree.COMPLETION_TYPE_CHAIN
		}
		if chain {
			inherited, chain = th.activeCharacteristics()
		}
	}
	if execCtx.txnOpt.byCommit {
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
		if execErr == nil {
			err = commitTxnFunc(ses, execCtx)
			if err == nil {
				return err
			}
			// if commitTxnFunc failed, we will roll back the transaction.
			// if commit panic, rollback below executed at the second time.
			execErr = err
		}
		return rollbackTxnFunc(ses, execErr, execCtx)
	}
	if err == nil && chain {
		auto, err := autocommitValue(ses)
		if err != nil {
			return err
		}
		execCtx.txnOpt = FeTxnOption{byBegin: true, autoCommit: auto}
		err, _ = ExecuteFuncWithRecover(func() error {
			return th.create(execCtx, execCtx.stmt, &inherited)
		})
		if err != nil {
			// Engine.New can fail after the successor acquires a txn operator.
			execCtx.txnOpt.byRollback = true
			return rollbackTxnFunc(ses, err, execCtx)
		}
		return nil
	}
	return
}

type FeTxnOption struct {
	//byBegin denotes the txn started by the BEGIN stmt
	byBegin bool
	// startsTxn means Create started initializing a transaction for this
	// statement, including partial initialization that needs rollback.
	startsTxn bool
	// statementRollbackReady means the workspace established this statement's
	// checkpoint, allowing a failure to roll back only this statement.
	statementRollbackReady bool
	//autoCommit the variable AUTOCOMMIT is enabled
	autoCommit bool
	//byCommit denotes the txn committed by the COMMIT
	byCommit bool
	//byRollback denotes the txn rolled back by the ROLLBACK.
	//or error types that need to roll back the whole txn.
	byRollback bool
	// An unavailable USE ACCOUNT target aborts earlier cross-account writes.
	accountUnavailable bool
	// Published after the temporary evaluation workspace succeeds.
	pendingLocks     *explicitTableLocks
	nextAccessMode   tree.AccessModeType
	nextTxnIsolation tree.IsolationLevelType
}

func (opt *FeTxnOption) Close() {
	opt.pendingLocks = nil
	opt.byBegin = false
	opt.startsTxn = false
	opt.statementRollbackReady = false
	opt.autoCommit = true
	opt.byCommit = false
	opt.byRollback = false
	opt.accountUnavailable = false
	opt.nextAccessMode = tree.ACCESS_MODE_NONE
	opt.nextTxnIsolation = tree.ISOLATION_LEVEL_NONE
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

	txnOp       TxnOperator
	sequenceDDL []process.SequenceDDL

	txnReadOnly         bool
	txnSessionWorkspace bool
	nextAccessMode      tree.AccessModeType
	nextTxnIsolation    tree.IsolationLevelType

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
	th.clearPendingCharacteristicsUnsafe()
	th.connCtx = nil
	if th.txnCtxCancel != nil {
		th.txnCtxCancel()
	}
	th.txnCtx = nil
	th.shareTxn = false
	th.serverStatus = defaultServerStatus
	th.optionBits = defaultOptionBits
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
	th.sequenceDDL = nil
	th.txnReadOnly = false
	th.txnSessionWorkspace = false
	// Preserve the session autocommit flag when clearing transaction status.
	clearBits(&th.serverStatus, uint32(SERVER_STATUS_IN_TRANS|SERVER_STATUS_IN_TRANS_READONLY))
	// Preserve autocommit option bits (OPTION_AUTOCOMMIT or OPTION_NOT_AUTOCOMMIT), only clear OPTION_BEGIN
	clearBits(&th.optionBits, OPTION_BEGIN)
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

type txnSnapshotMode struct {
	isolation         pbtxn.TxnIsolation
	explicitIsolation bool
	repeatableReads   bool
}

type txnCharacteristics struct {
	readOnly bool
	snapshot txnSnapshotMode
}

func (th *TxnHandler) activeCharacteristics() (txnCharacteristics, bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	if !th.inActiveTxnUnsafe() {
		return txnCharacteristics{}, false
	}
	rr, ok := th.txnOp.(interface{ RepeatableReads() bool })
	return txnCharacteristics{
		readOnly: th.txnReadOnly,
		snapshot: txnSnapshotMode{
			isolation:         th.txnOp.Txn().Isolation,
			explicitIsolation: true,
			repeatableReads:   ok && rr.RepeatableReads(),
		},
	}, true
}

// Create starts a new txn.
// option bits decide the actual behaviour
func (th *TxnHandler) Create(execCtx *ExecCtx) error {
	return th.create(execCtx, execCtx.stmt, nil)
}

func (th *TxnHandler) create(execCtx *ExecCtx, stmt tree.Statement, inherited *txnCharacteristics) error {
	th.mu.Lock()
	defer th.mu.Unlock()

	execCtx.txnOpt.startsTxn = execCtx.txnOpt.byBegin || isLockTableStatement(stmt) || !th.inActiveTxnUnsafe()
	if execCtx.txnOpt.startsTxn {
		//commit existed txn anyway
		readOnly, sessionWorkspace, isolation := th.startingCharacteristics(execCtx, stmt)
		var snapshot *txnSnapshotMode
		switch {
		case inherited != nil:
			readOnly, snapshot = inherited.readOnly, &inherited.snapshot
		case isolation == tree.ISOLATION_LEVEL_READ_COMMITTED:
			snapshot = &txnSnapshotMode{isolation: pbtxn.TxnIsolation_RC, explicitIsolation: true}
		case isolation == tree.ISOLATION_LEVEL_REPEATABLE_READ:
			// Match the session default: retain RC current-read retries on an
			// RC cluster and preserve SI on an SI cluster.
			snapshot = &txnSnapshotMode{repeatableReads: true}
		}
		if err := th.createUnsafe(execCtx, snapshot); err != nil {
			return err
		}
		th.txnReadOnly = readOnly
		th.txnSessionWorkspace = sessionWorkspace
		if !sessionWorkspace && !execCtx.inMigration {
			th.clearPendingCharacteristicsUnsafe()
		}
		resetBits(&th.serverStatus, defaultServerStatus)
		resetBits(&th.optionBits, defaultOptionBits)
		setBits(&th.serverStatus, uint32(SERVER_STATUS_IN_TRANS))
		if readOnly {
			setBits(&th.serverStatus, uint32(SERVER_STATUS_IN_TRANS_READONLY))
		}

		if execCtx.txnOpt.byBegin {
			setBits(&th.optionBits, OPTION_BEGIN)
		} else {
			clearBits(&th.optionBits, OPTION_BEGIN)
		}

		if execCtx.txnOpt.autoCommit {
			clearBits(&th.optionBits, OPTION_NOT_AUTOCOMMIT)
			setBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
		} else {
			th.setAutocommitOffUnsafe()
		}
	}
	return nil
}

// starts a new txn.
// if there is a txn existed, commit it before creating a new one.
func (th *TxnHandler) createUnsafe(execCtx *ExecCtx, snapshot *txnSnapshotMode) error {
	var err error
	defer th.inActiveTxnUnsafe()
	if th.shareTxn {
		return moerr.NewInternalError(execCtx.reqCtx, "NewTxn: the share txn is not allowed to create new txn")
	}

	//in active txn
	//commit existed txn first
	err = th.commitUnsafe(execCtx, nil)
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
	// A new LOCK TABLES or START TRANSACTION ends the previous lock
	// set only after the preceding data transaction has finished.
	switch execCtx.stmt.(type) {
	case *tree.LockTableStmt, *tree.BeginTransaction:
		if ses, ok := execCtx.ses.(*Session); ok {
			if err = ses.releaseTableLocks(execCtx.reqCtx); err != nil {
				return err
			}
		}
	}
	err = th.createTxnOpUnsafe(execCtx, snapshot)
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

// createTxnOpUnsafe creates a new txn operator using TxnClient. Should not be called outside txn
func (th *TxnHandler) createTxnOpUnsafe(execCtx *ExecCtx, snapshot *txnSnapshotMode) error {
	var err, err2 error
	var hasRecovered bool
	pu := getPu(execCtx.ses.GetService())
	if pu.TxnClient == nil {
		panic("must set txn client")
	}

	if th.shareTxn {
		return moerr.NewInternalError(execCtx.reqCtx, "NewTxnOperator: the share txn is not allowed to create new txn")
	}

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
	tenant := execCtx.ses.GetTenantInfo()
	if tenant != nil {
		accountID = tenant.TenantID
		userName = tenant.User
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

	// Account removal and restore revisit catalog metadata across statements.
	// The task service can share those locks during its own CDC cleanup.
	back, _ := execCtx.ses.(*backSession)
	if (back != nil && (back.catalogMaintenance || back.GetRestore())) || (tenant != nil && tenant.taskServiceUser) {
		opts = append(opts, txnclient.WithCatalogMaintenance())
	}

	if execCtx.ses.GetFromRealUser() {
		opts = append(opts,
			txnclient.WithUserTxn())
	}

	// The task service uses a dedicated connection pool for transactions that
	// publish metadata under a lease guard. RC may advance its snapshot again
	// at commit and hide a concurrent optimistic lease change from TN's conflict
	// check; the versioned session capability keeps that validation snapshot
	// fixed. Ordinary frontend and background sessions retain their defaults.
	if ses, ok := execCtx.ses.(*Session); ok {
		value, getErr := ses.GetSessionSysVar(defines.TaskLeaseSnapshotSysVar)
		if getErr != nil {
			return getErr
		}
		fixed, convertErr := valueIsBoolTrue(value)
		if convertErr != nil {
			return convertErr
		}
		if fixed {
			opts = append(opts, txnclient.WithTxnIsolation(pbtxn.TxnIsolation_SI))
		} else if snapshot != nil {
			if snapshot.explicitIsolation {
				opts = append(opts, txnclient.WithTxnIsolation(snapshot.isolation))
			}
			if snapshot.repeatableReads {
				opts = append(opts, txnclient.WithRepeatableReads())
			}
		} else if ses.isolationExplicit.Load() && !ses.GetIsInternal() {
			level, err := ses.GetSessionSysVar("transaction_isolation")
			if err != nil {
				return err
			}
			switch level {
			case "REPEATABLE-READ":
				opts = append(opts, txnclient.WithRepeatableReads())
			case "READ-COMMITTED":
				opts = append(opts, txnclient.WithTxnIsolation(pbtxn.TxnIsolation_RC))
			}
		}
	}

	if execCtx.ses.IsBackgroundSession() ||
		execCtx.ses.DisableTrace() {
		opts = append(opts, txnclient.WithDisableTrace(true))
	} else {
		varVal, err := execCtx.ses.GetSessionSysVar("disable_txn_trace")
		if err != nil {
			return err
		}
		if def, ok := gSysVarsDefs["disable_txn_trace"]; ok {
			if boolType, ok := def.GetType().(SystemVariableBoolType); ok {
				if boolType.IsTrue(varVal) {
					opts = append(opts, txnclient.WithDisableTrace(true))
				}
			}
		}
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
	// Account and cluster restores also need pessimistic publisher locks to
	// exclude source DDL. Preserve their configured isolation.
	if back != nil && (back.forcePessimisticRC || back.GetRestore()) {
		opts = append(opts, txnclient.WithTxnMode(pbtxn.TxnMode_Pessimistic))
		if back.forcePessimisticRC {
			opts = append(opts, txnclient.WithTxnIsolation(pbtxn.TxnIsolation_RC))
		}
	}
	// The internal logger's explicit statement export transaction must hold
	// its fence in pessimistic RC, even on an optimistic CN.
	if execCtx.txnOpt.byBegin && accountID == 0 && userName == "mo_logger" {
		opts = append(opts,
			txnclient.WithTxnMode(pbtxn.TxnMode_Pessimistic),
			txnclient.WithTxnIsolation(pbtxn.TxnIsolation_RC))
	}

	if backSes, ok := execCtx.ses.(*backSession); ok && !backSes.readSnapshot.IsEmpty() {
		opts = append(opts, txnclient.WithReadOnlySnapshot(backSes.readSnapshot))
	}

	// Only a session with explicit table locks can borrow its owner's
	// bindings. An UNLOCK must remain possible even if the owner was lost.
	var held *explicitTableLocks
	if ses, ok := execCtx.ses.(*Session); ok {
		if _, unlock := execCtx.stmt.(*tree.UnLockTableStmt); !unlock {
			held = ses.tableLocks.Load()
		}
	}
	if held != nil {
		if err := held.owner.CheckLockTableBinds(execCtx.reqCtx); err != nil {
			return err
		}
		opts = append(opts, txnclient.WithTxnMode(pbtxn.TxnMode_Pessimistic), txnclient.WithTxnSkipLock(held.ids, held.modes))
	}

	// TxnClient.New uses this context for admission and snapshot acquisition.
	// The workspace and terminal operations still use the long-lived txnCtx.
	admissionCtx := th.txnCtx
	limit := execCtx.selectExecutionLimit
	if limit != nil {
		admissionCtx = execCtx.reqCtx
		if limit.timesBeforeBinding() {
			var cancel context.CancelFunc
			admissionCtx, cancel = context.WithDeadlineCause(admissionCtx, limit.deadline, limit.timeoutErr)
			defer cancel()
		}
	}
	tempCtx, tempCancel := context.WithTimeoutCause(admissionCtx, pu.SV.CreateTxnOpTimeout.Duration, moerr.CauseCreateTxnOpUnsafe)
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
		err = moerr.AttachCause(tempCtx, err)
		if limit.timesBeforeBinding() {
			return limit.deadlineError(admissionCtx, err)
		}
		return err
	}
	if th.txnOp == nil {
		return moerr.NewInternalError(execCtx.reqCtx, "NewTxnOperator: txnClient new a null txn")
	}
	if held != nil {
		// The TN must validate the original lock bindings at every data
		// commit even though its lock operators do not re-lock these tables.
		for _, binding := range held.bindings {
			if err := th.txnOp.AddLockTable(binding); err != nil {
				return err
			}
		}
	}
	return err
}

func (th *TxnHandler) GetTxn() TxnOperator {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.txnOp
}

func (th *TxnHandler) shouldFinishTxnUnsafe(execCtx *ExecCtx) bool {
	if execCtx.implicitCommit || th.txnSessionWorkspace || !bitsIsSet(th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT) {
		return true
	}
	if !th.inActiveTxnUnsafe() {
		return false
	}
	// Sequence DDL during restore belongs to the outer transaction, which
	// must still be able to roll back a later copy or validation error.
	if IsCreateDropSequence(execCtx.stmt) && execCtx.reqCtx != nil && execCtx.reqCtx.Value(restoreSequenceDDLKey{}) == true {
		return false
	}
	// A standalone SET owns its temporary transaction. A SET that reuses
	// a transaction leaves it open unless SetAutocommit commits it on an
	// OFF-to-ON transition.
	return NeedToBeCommittedInActiveTransaction(execCtx.stmt) ||
		execCtx.txnOpt.startsTxn && IsParameterModificationStatement(execCtx.stmt)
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
		sessionFinalizeKafkaProgress(execCtx, false)
		return errors.Join(executionAccountRollback(execCtx.reqCtx), th.rollbackUnsafe(execCtx, nil))
	}
	// Only successful statements reach Commit. An ALTER may stay uncommitted
	// across requests, while DROP can commit the transaction immediately.
	switch execCtx.stmt.(type) {
	case *tree.AlterSequence, *tree.DropSequence:
		if !th.shareTxn && execCtx.proc != nil {
			changes := execCtx.proc.Sequence().TakeDDL()
			if len(th.sequenceDDL) == 0 {
				th.sequenceDDL = changes
			} else {
				th.sequenceDDL = append(th.sequenceDDL, changes...)
			}
		}
	}
	if th.shouldFinishTxnUnsafe(execCtx) || execCtx.txnOpt.byCommit {
		execCtx.ses.EnterFPrint(FPCommitBeforeCommitUnsafe)
		defer execCtx.ses.ExitFPrint(FPCommitBeforeCommitUnsafe)
		err = th.commitUnsafe(execCtx, nil)
		if err != nil {
			// the transaction did not become durable: discard any deferred
			// Kafka progress instead of skipping messages
			sessionFinalizeKafkaProgress(execCtx, false)
			return err
		}
		// the TRANSACTION terminal: rows are durable now, publish deferred
		// Kafka progress (commit + LAST_KAFKA_MESSAGE_ID). Inside BEGIN /
		// autocommit=0 the deferring branch below keeps it queued instead.
		sessionFinalizeKafkaProgress(execCtx, true)
	}
	//do nothing
	return nil
}

func (th *TxnHandler) commitUnsafe(execCtx *ExecCtx, pkCheckByDN *int8) error {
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
	ctx2, cancel := context.WithTimeoutCause(
		th.txnCtx,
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
			sessionFinalizeKafkaProgress(execCtx, false)
			return errors.Join(validationErr, th.rollbackUnsafe(execCtx, nil))
		}
	}
	if pkCheckByDN != nil {
		ctx2 = context.WithValue(ctx2, defines.PkCheckByTN{}, *pkCheckByDN)
	} else {
		val, err := execCtx.ses.GetSessionSysVar("mo_pk_check_by_dn")
		if err != nil {
			return err
		}
		if val != nil {
			ctx2 = context.WithValue(ctx2, defines.PkCheckByTN{}, val.(int8))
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
	if th.txnOp != nil {
		execCtx.ses.EnterFPrint(FPCommitUnsafeBeforeCommitWithTxn)
		defer execCtx.ses.ExitFPrint(FPCommitUnsafeBeforeCommitWithTxn)
		commitTs := th.txnOp.Txn().CommitTS
		haveDDL := th.txnOp.GetWorkspace().GetHaveDDL()
		execCtx.ses.SetTxnId(th.txnOp.Txn().ID)
		commitResultUnknown := false
		err, hasRecovered = ExecuteFuncWithRecover(func() error {
			return th.txnOp.Commit(ctx2)
		})
		if err != nil {
			err = moerr.AttachCause(ctx2, err)
			commitResultUnknown = isTxnCommitResultUnknown(err)
			if hasRecovered {
				execCtx.ses.EnterFPrint(FPCommitUnsafeBeforeRollbackWhenCommitPanic)
				defer execCtx.ses.ExitFPrint(FPCommitUnsafeBeforeRollbackWhenCommitPanic)
				err2, hasRecovered2 = ExecuteFuncWithRecover(func() error {
					return th.txnOp.Rollback(ctx2)
				})
				if err2 != nil || hasRecovered2 {
					//rollback error or panic again
					err = errors.Join(err, moerr.AttachCause(ctx2, err2))
				}
			}
			advanceDDLVersionAfterDiscardedTxnDDL(execCtx.ses, haveDDL)
			if !commitResultUnknown {
				th.finishSequenceDDL(execCtx, false)
				th.invalidateTxnUnsafe()
			}
		} else {
			// Commit chooses the final timestamp; capture it before the operator
			// is invalidated so later statements retain read-your-writes.
			commitTs = th.txnOp.Txn().CommitTS
			th.finishSequenceDDL(execCtx, true)
		}
		execCtx.ses.updateLastCommitTS(commitTs)
		if commitResultUnknown {
			// Neither sequence ID is known to be retired. Preserve both
			// observations and let catalog visibility select the live one.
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
	// any rollback (full transaction or statement-level within one) makes
	// this statement's rows non-durable: deferred Kafka progress must be
	// discarded, never published — the chain replays, it never skips
	sessionFinalizeKafkaProgress(execCtx, false)
	// Resolve a prepared SET without holding th.mu, because prepared
	// statement lookup locks the session.
	setWithoutCheckpoint := setFailedBeforeCheckpoint(execCtx)
	var err error
	var hasRecovered bool
	th.mu.Lock()
	defer th.mu.Unlock()
	if tx := th.accountTxn; tx != nil && tx.retired.Load() {
		execCtx.txnOpt.byRollback = true
	}
	// Without a checkpoint for SET, rolling back the last statement could
	// undo an earlier successful statement and leave the transaction open.
	if th.shouldFinishTxnUnsafe(execCtx) || execCtx.txnOpt.byRollback || setWithoutCheckpoint {
		execCtx.ses.EnterFPrint(FPRollbackUnsafe1)
		defer execCtx.ses.ExitFPrint(FPRollbackUnsafe1)
		err = th.rollbackUnsafe(execCtx, operationCtx)
	} else {
		// Roll back only the failed statement in the existing transaction.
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
		}
	}
	return err
}

func setFailedBeforeCheckpoint(execCtx *ExecCtx) bool {
	if execCtx.txnOpt.statementRollbackReady {
		return false
	}
	stmt := execCtx.stmt
	if execute, ok := stmt.(*tree.Execute); ok {
		// Workspace admission precedes replacing EXECUTE with its prepared AST.
		prepared, err := execCtx.ses.GetPrepareStmt(execCtx.reqCtx, string(execute.Name))
		if err != nil || prepared == nil {
			return false
		}
		stmt = prepared.PrepareStmt
	}
	return IsParameterModificationStatement(stmt)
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
		haveDDL := th.txnOp.GetWorkspace().GetHaveDDL()
		err, hasRecovered = ExecuteFuncWithRecover(func() error {
			return th.txnOp.Rollback(ctx2)
		})
		th.finishSequenceDDL(execCtx, false)
		advanceDDLVersionAfterDiscardedTxnDDL(execCtx.ses, haveDDL)
		if err != nil || hasRecovered {
			err = moerr.AttachCause(ctx2, err)
			th.invalidateTxnUnsafe()
		}
	}
	th.invalidateTxnUnsafe()
	execCtx.ses.SetTxnId(dumpUUID[:])
	return err
}

// Only a terminal transaction outcome determines which table IDs are gone.
// NEXTVAL and LASTVAL observations themselves are session scoped.
func (th *TxnHandler) finishSequenceDDL(execCtx *ExecCtx, committed bool) {
	if len(th.sequenceDDL) == 0 {
		return
	}
	ses := upstreamUserSession(execCtx.ses)
	if ses == nil {
		return
	}
	ses.mu.Lock()
	defer ses.mu.Unlock()
	for _, change := range th.sequenceDDL {
		id := change.NewID
		if committed {
			id = change.OldID
		}
		if id != 0 {
			delete(ses.seqCurValues, id)
			if execCtx.proc != nil {
				execCtx.proc.Sequence().Forget(id)
			}
		}
	}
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
		err := th.commitUnsafe(execCtx, nil)
		if err != nil {
			clearBits(&th.optionBits, OPTION_AUTOCOMMIT)
			return err
		}
		th.setAutocommitOnUnsafe()
	} else if old && !on { //on -> off
		th.setAutocommitOffUnsafe()
	}
	return nil
}

// commitForSetAutocommit completes the implicit commit while the SET's
// connection-local assignments and autocommit mode are still staged.
func (th *TxnHandler) commitForSetAutocommit(execCtx *ExecCtx, pkCheckByDN *int8) error {
	execCtx.ses.EnterFPrint(FPSetAutoCommit)
	defer execCtx.ses.ExitFPrint(FPSetAutoCommit)
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.commitUnsafe(execCtx, pkCheckByDN)
}

// initAutocommit applies the inherited mode to a fresh session, before it can
// start a client transaction.
func (th *TxnHandler) initAutocommit(on bool) {
	th.mu.Lock()
	defer th.mu.Unlock()
	if on {
		th.setAutocommitOnUnsafe()
	} else {
		th.setAutocommitOffUnsafe()
	}
}

func (th *TxnHandler) setAutocommitOnUnsafe() {
	clearBits(&th.optionBits, OPTION_BEGIN|OPTION_NOT_AUTOCOMMIT)
	setBits(&th.optionBits, OPTION_AUTOCOMMIT)
	setBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
}

func (th *TxnHandler) setAutocommitOffUnsafe() {
	clearBits(&th.optionBits, OPTION_AUTOCOMMIT)
	clearBits(&th.serverStatus, uint32(SERVER_STATUS_AUTOCOMMIT))
	setBits(&th.optionBits, OPTION_NOT_AUTOCOMMIT)
}

// withDerivedAutocommit saves both masks before the derived query changes
// them and restores the exact outer transaction flags when it exits.
func (th *TxnHandler) withDerivedAutocommit() func() {
	th.mu.Lock()
	optionBits, serverStatus := th.optionBits, th.serverStatus
	th.setAutocommitOnUnsafe()
	th.mu.Unlock()
	return func() {
		th.mu.Lock()
		th.optionBits, th.serverStatus = optionBits, serverStatus
		th.mu.Unlock()
	}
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

type savepointWorkspace interface {
	CreateSavepoint(string)
	ReleaseSavepoint(string) bool
	RollbackToSavepoint(context.Context, string) (bool, bool, error)
}

func (th *TxnHandler) handleSavepoint(execCtx *ExecCtx) error {
	th.mu.Lock()
	defer th.mu.Unlock()
	var ws savepointWorkspace
	if th.inActiveTxnUnsafe() {
		if th.shareTxn {
			return moerr.NewNotSupported(execCtx.reqCtx, "savepoints in a shared transaction")
		}
		ws, _ = th.txnOp.GetWorkspace().(savepointWorkspace)
		if ws == nil {
			return moerr.NewNotSupported(execCtx.reqCtx, "savepoints for this workspace")
		}
	}
	var name string
	switch s := execCtx.stmt.(type) {
	case *tree.SavePoint:
		if ws != nil {
			ws.CreateSavepoint(string(s.Name))
		}
		return nil
	case *tree.ReleaseSavePoint:
		name = string(s.Name)
		if ws != nil && ws.ReleaseSavepoint(name) {
			return nil
		}
	case *tree.RollbackToSavePoint:
		name = string(s.Name)
		if ws != nil {
			var found, abort bool
			err, recovered := ExecuteFuncWithRecover(func() error {
				var err error
				found, abort, err = ws.RollbackToSavepoint(th.txnCtx, name)
				return err
			})
			if recovered || abort {
				return errors.Join(err, th.rollbackUnsafe(execCtx, nil))
			}
			if found || err != nil {
				return err
			}
		}
	}
	return moerr.NewInvalidInputf(execCtx.reqCtx, "SAVEPOINT %s does not exist", name)
}
