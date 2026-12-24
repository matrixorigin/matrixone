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
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestTxnUnknownIsRecognizedThroughCleanupErrors(t *testing.T) {
	unknown := moerr.NewTxnUnknown(context.Background(), "txn")
	require.True(t, isTxnCommitResultUnknown(errors.Join(moerr.NewInternalErrorNoCtx("cleanup"), fmt.Errorf("wrapped: %w", unknown))))
	require.False(t, isTxnCommitResultUnknown(moerr.NewInternalErrorNoCtx("ordinary")))
}

// TestSessionRollsBackTxnOnError: the opt-in is per session, applies to ANY
// real error, and is off unless the session asks for it. Default off is
// MySQL's behaviour -- a failed statement rolls back the statement, not the
// transaction.
func TestSessionRollsBackTxnOnError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ctx := context.Background()

	errs := map[string]error{
		"duplicate key":  moerr.NewDuplicateEntryNoCtx("1", "a"),
		"bad type":       moerr.NewInvalidInputNoCtx("not an int"),
		"internal":       moerr.NewInternalErrorNoCtx("something else"),
		"no such table":  moerr.NewNoSuchTableNoCtx("db", "t"),
		"divide by zero": moerr.NewDivByZeroNoCtx(),
		"out of range":   moerr.NewOutOfRangeNoCtx("int8", "300"),
	}

	// default: MySQL behaviour, whatever the error
	for name, err := range errs {
		require.False(t, sessionRollsBackTxnOnError(ses, err),
			"%s: the default must be MySQL's -- statement rollback only", name)
	}
	require.False(t, sessionRollsBackTxnOnError(ses, nil))
	require.False(t, sessionRollsBackTxnOnError(nil, errs["duplicate key"]))

	// opted in: every real error is now fatal to the transaction, not just the
	// handful the static set already covers
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(1)))
	for name, err := range errs {
		require.True(t, sessionRollsBackTxnOnError(ses, err), "%s must roll back the txn when opted in", name)
	}

	// and back off again
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(0)))
	require.False(t, sessionRollsBackTxnOnError(ses, errs["duplicate key"]))
}

// TestWarningsNeverRollBackTxn: moerr carries Ok signals, Info codes and
// Warning codes alongside real errors. A truncated value is reported through
// the same type, and it must not discard a transaction even with the strictest
// setting -- only errors do.
func TestWarningsNeverRollBackTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	require.NoError(t, ses.SetSessionSysVar(context.Background(), "mo_rollback_txn_on_error", int64(1)))

	// moerr's full taxonomy is covered by TestIsRealError in that package;
	// here we use the exported constructors to prove the frontend honours it.
	for name, notAnError := range map[string]*moerr.Error{
		"warning": moerr.NewWarn(context.Background(), "data truncated"),
		"info":    moerr.NewInfoNoCtx("something worth saying"),
	} {
		require.False(t, notAnError.IsRealError(), "%s is not a real error", name)
		require.False(t, sessionRollsBackTxnOnError(ses, notAnError),
			"%s must never roll back a transaction", name)
	}

	// while a real error, with the same setting, does
	require.True(t, moerr.NewInternalErrorNoCtx("x").IsRealError())
	require.True(t, sessionRollsBackTxnOnError(ses, moerr.NewInternalErrorNoCtx("x")))
}

// TestBackgroundSessionNeverRollsBackWholeTxn: the variable has global scope,
// so a user can set it for the whole instance. Internal work must not inherit
// it -- catalog maintenance and restores treat some errors as benign, and
// letting one of those destroy an enclosing transaction would be a foot-gun no
// user asked for. backSession answers nil for anything outside its allowlist,
// which is what keeps this true.
func TestBackgroundSessionNeverRollsBackWholeTxn(t *testing.T) {
	backSes := &backSession{}
	val, err := backSes.GetSessionSysVar("mo_rollback_txn_on_error")
	require.NoError(t, err)
	require.Nil(t, val, "a background session must not see the setting")
	require.False(t, sessionRollsBackTxnOnError(backSes, moerr.NewDuplicateEntryNoCtx("1", "a")))
}

// TestStaticRollbackSetIsInfrastructureOnly: the static set is failures after
// which a transaction cannot continue. Data errors must stay out of it, or the
// session variable would have nothing to control and MySQL compatibility would
// be lost by default. The lock-wait-timeout family is also kept out of the set
// on purpose (MySQL's innodb_rollback_on_timeout=OFF default): an expired lock
// wait rolls back only the failing statement, so the transaction keeps its
// earlier work and can still COMMIT.
func TestStaticRollbackSetIsInfrastructureOnly(t *testing.T) {
	for _, code := range []uint16{moerr.ErrDuplicateEntry, moerr.ErrInvalidInput, moerr.ErrNoSuchTable} {
		require.NotContains(t, errCodeRollbackWholeTxn, code)
	}
	require.False(t, isErrorRollbackWholeTxn(moerr.NewDuplicateEntryNoCtx("1", "a")))
	require.NotContains(t, errCodeRollbackWholeTxn, moerr.ErrLockWaitTimeout)
	require.False(t, isErrorRollbackWholeTxn(moerr.NewLockWaitTimeoutNoCtx()))
	require.NotContains(t, errCodeRollbackWholeTxn, moerr.ErrRemoteLockWaitTimeout)
	require.False(t, isErrorRollbackWholeTxn(moerr.NewRemoteLockWaitTimeoutNoCtx()))
	// a genuine infrastructure failure still ends the transaction, with or
	// without the session variable
	require.True(t, isErrorRollbackWholeTxn(moerr.NewDeadLockDetectedNoCtx()))
	require.True(t, isErrorRollbackWholeTxn(
		moerr.NewTxnWriteConflict(context.Background(), "concurrent source change"),
	))
}

// unknownVarSession is a FeSession whose system-variable lookup fails, which
// is what a session in a partially-initialized or shutting-down state does.
type unknownVarSession struct {
	FeSession
}

func (s *unknownVarSession) GetSessionSysVar(name string) (interface{}, error) {
	return nil, moerr.NewInternalErrorNoCtx("no such system variable")
}

// TestUnreadableSettingKeepsMySQLBehaviour: if the switch cannot be read, the
// answer must be the DEFAULT, not the strict setting. Failing the other way
// would discard a transaction because of an unrelated lookup failure -- data
// loss caused by a bookkeeping error.
func TestUnreadableSettingKeepsMySQLBehaviour(t *testing.T) {
	ses := &unknownVarSession{}
	require.False(t, sessionRollsBackTxnOnError(ses, moerr.NewDuplicateEntryNoCtx("1", "a")))
	require.False(t, sessionRollsBackTxnOnError(ses, moerr.NewInternalErrorNoCtx("boom")))
}

// TestNonMoerrIsStillAnError: the setting says "any error", and an error that
// MO did not wrap in moerr is still an error. Only moerr can be a warning, so
// only moerr gets the exemption -- otherwise the switch would silently mean
// "any error MO happens to have wrapped", which is not a distinction a user
// can see or predict.
func TestNonMoerrIsStillAnError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ctx := context.Background()

	plain := errors.New("driver went away")
	wrapped := fmt.Errorf("while committing: %w", plain)

	// default is still MySQL behaviour for these too
	require.False(t, sessionRollsBackTxnOnError(ses, plain))
	require.False(t, sessionRollsBackTxnOnError(ses, wrapped))

	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(1)))
	require.True(t, sessionRollsBackTxnOnError(ses, plain))
	require.True(t, sessionRollsBackTxnOnError(ses, wrapped))

	// a WRAPPED warning keeps its exemption: the exemption is about what the
	// error IS, not about how many layers it arrived under -- which is why the
	// check is errors.As and not a type assertion
	warning := moerr.NewWarn(ctx, "data truncated")
	require.False(t, warning.IsRealError())
	require.False(t, sessionRollsBackTxnOnError(ses, fmt.Errorf("while inserting: %w", warning)))

	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(0)))
}

// TestPreExecutionRollbackIsGuarded covers the decision applied to failures
// that never reach the executor. The guards matter more than the rollback:
// this runs on EVERY COM_QUERY error, including the ones finishTxnFunc already
// handled, so anything it does when it should not do it would roll back a
// second time or roll back a transaction nobody opted to discard.
func TestPreExecutionRollbackIsGuarded(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ctx := context.Background()
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses}
	boom := moerr.NewInternalErrorNoCtx("boom")

	// not opted in: the default must not touch the transaction at all
	require.NotPanics(t, func() { rollbackWholeTxnOnPreExecutionError(ses, execCtx, boom) })

	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(1)))

	// opted in, but autocommit: there is no multi-statement transaction to
	// discard, so a failed statement stands alone as it always did
	require.False(t, ses.GetTxnHandler().InMultiStmtTransactionMode())
	require.NotPanics(t, func() { rollbackWholeTxnOnPreExecutionError(ses, execCtx, boom) })

	// opted in and in multi-statement mode, but no transaction is active --
	// which is the state a statement that ALREADY rolled back leaves behind,
	// so this is the case that keeps the two call sites from doubling up
	ses.GetTxnHandler().SetOptionBits(OPTION_BEGIN)
	require.True(t, ses.GetTxnHandler().InMultiStmtTransactionMode())
	require.False(t, ses.GetTxnHandler().InActiveTxn())
	require.NotPanics(t, func() { rollbackWholeTxnOnPreExecutionError(ses, execCtx, boom) })

	// a warning still never discards a transaction, on this path either
	require.NotPanics(t, func() {
		rollbackWholeTxnOnPreExecutionError(ses, execCtx, moerr.NewWarn(ctx, "truncated"))
	})

	// and a nil error is not a failure
	require.NotPanics(t, func() { rollbackWholeTxnOnPreExecutionError(ses, execCtx, nil) })

	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(0)))
}

func setupActiveExplicitTxnForRollbackTest(t *testing.T, ctx context.Context, ctrl *gomock.Controller) (*Session, *testTxnOp) {
	t.Helper()
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	ses.txnHandler.storage = eng
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{1, 2, 3, 4}, Status: txn.TxnStatus_Active}
	op.wp.stack = []uint64{0, 1}
	op.wp.stmtId = 2
	ses.txnHandler.txnOp = op
	ses.txnHandler.txnCtx = ctx
	ses.txnHandler.SetOptionBits(OPTION_BEGIN)
	ses.txnHandler.SetServerStatus(SERVER_STATUS_IN_TRANS)
	ses.cachePlan("cached-sql", nil, nil)
	require.True(t, ses.isCached("cached-sql"))
	return ses, op
}

func TestPreExecutionRollbackCleansPlanCacheAndRollsBackWholeTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)

	t.Run("rolls_back_whole_txn_and_cleans_plan_cache", func(t *testing.T) {
		ses, op := setupActiveExplicitTxnForRollbackTest(t, ctx, ctrl)
		require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(1)))
		ec := newTestExecCtx(ctx, ctrl)
		ec.ses = ses

		rollbackWholeTxnOnPreExecutionError(ses, ec, moerr.NewParseErrorNoCtx("bad sql"))
		require.Equal(t, 1, op.rollbackCalls)
		require.Equal(t, []uint64{0, 1}, op.wp.stack, "must roll back whole txn rather than last statement")
		require.False(t, ses.GetTxnHandler().InActiveTxn())
		require.Zero(t, ses.GetTxnHandler().GetServerStatus()&SERVER_STATUS_IN_TRANS)
		require.False(t, ses.isCached("cached-sql"))
	})

	t.Run("preserves_txn_on_unknown_commit_outcome", func(t *testing.T) {
		ses, op := setupActiveExplicitTxnForRollbackTest(t, ctx, ctrl)
		require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(1)))
		ec := newTestExecCtx(ctx, ctrl)
		ec.ses = ses

		rollbackWholeTxnOnPreExecutionError(ses, ec, moerr.NewTxnUnknown(ctx, "txn"))
		require.Equal(t, 0, op.rollbackCalls)
		require.True(t, ses.GetTxnHandler().InActiveTxn())
		require.True(t, ses.isCached("cached-sql"))
	})
}

func TestExecRequestPreExecutionBinaryErrorsRespectRollbackPolicy(t *testing.T) {
	unknownReset := make([]byte, 4)
	binary.LittleEndian.PutUint32(unknownReset, 999)

	unknownFetch := make([]byte, 8)
	binary.LittleEndian.PutUint32(unknownFetch[:4], 999)
	binary.LittleEndian.PutUint32(unknownFetch[4:8], 1)

	noCursorFetch := make([]byte, 8)
	binary.LittleEndian.PutUint32(noCursorFetch[:4], 42)
	binary.LittleEndian.PutUint32(noCursorFetch[4:8], 1)

	cases := []struct {
		name     string
		cmd      CommandType
		data     []byte
		register bool
	}{
		{name: "reset_malformed", cmd: COM_STMT_RESET, data: []byte{1, 2}},
		{name: "reset_unknown_stmt", cmd: COM_STMT_RESET, data: unknownReset},
		{name: "fetch_malformed", cmd: COM_STMT_FETCH, data: []byte{1, 2, 3, 4}},
		{name: "fetch_unknown_stmt", cmd: COM_STMT_FETCH, data: unknownFetch},
		{name: "fetch_no_active_cursor", cmd: COM_STMT_FETCH, data: noCursorFetch, register: true},
	}

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	for _, tc := range cases {
		for _, mode := range []int64{0, 1} {
			t.Run(fmt.Sprintf("%s_mode%d", tc.name, mode), func(t *testing.T) {
				ctrl := gomock.NewController(t)
				defer ctrl.Finish()
				ses, op := setupActiveExplicitTxnForRollbackTest(t, ctx, ctrl)
				require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", mode))
				if tc.register {
					stmtName := getPrepareStmtName(42)
					ses.prepareStmts[stmtName] = &PrepareStmt{
						Name:        stmtName,
						PrepareStmt: &tree.Select{},
					}
				}
				ec := newTestExecCtx(ctx, ctrl)
				ec.ses = ses

				resp, err := ExecRequest(ses, ec, &Request{cmd: tc.cmd, data: tc.data})
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Equal(t, ErrorResponse, resp.category)
				require.Equal(t, int(tc.cmd), resp.cmd)
				require.Error(t, resp.GetData().(error))
				require.Equal(t, int64(-1), ses.GetLastAffectedRows())

				if mode == 0 {
					require.Equal(t, 0, op.rollbackCalls)
					require.True(t, ses.GetTxnHandler().InActiveTxn())
					require.NotZero(t, resp.GetStatus()&SERVER_STATUS_IN_TRANS)
					require.True(t, ses.isCached("cached-sql"))
				} else {
					require.Equal(t, 1, op.rollbackCalls)
					require.Equal(t, []uint64{0, 1}, op.wp.stack)
					require.False(t, ses.GetTxnHandler().InActiveTxn())
					require.Zero(t, resp.GetStatus()&SERVER_STATUS_IN_TRANS)
					require.False(t, ses.isCached("cached-sql"))
				}
			})
		}
	}
}

// Test-only factories derive their cases from the shared failure owner.
var errCodeRollbackWholeTxn = func() map[uint16]bool {
	ret := make(map[uint16]bool)
	for _, code := range moerr.WholeTxnRollbackCodes() {
		ret[code] = false
	}
	return ret
}()

func getRandomErrorRollbackWholeTxn() error {
	x := rand.Intn(len(errCodeRollbackWholeTxn))
	arr := make([]uint16, 0, len(errCodeRollbackWholeTxn))
	for k := range errCodeRollbackWholeTxn {
		arr = append(arr, k)
	}
	return newErrorRollbackWholeTxn(arr[x])
}

// newErrorRollbackWholeTxn keeps the test error factory in sync with
// errCodeRollbackWholeTxn. Its deterministic input lets tests cover every map
// entry instead of relying on getRandomErrorRollbackWholeTxn to select it.
func newErrorRollbackWholeTxn(code uint16) error {
	switch code {
	case moerr.ErrRetryForCNRollingRestart:
		return moerr.NewRetryForCNRollingRestart()
	case moerr.ErrDeadLockDetected:
		return moerr.NewDeadLockDetectedNoCtx()
	case moerr.ErrLockTableBindChanged:
		return moerr.NewLockTableBindChangedNoCtx()
	case moerr.ErrLockTableNotFound:
		return moerr.NewLockTableNotFoundNoCtx()
	case moerr.ErrDeadlockCheckBusy:
		return moerr.NewDeadlockCheckBusyNoCtx()
	case moerr.ErrLockConflict:
		return moerr.NewLockConflictNoCtx()
	case moerr.ErrTxnUnknown:
		return moerr.NewTxnUnknown(context.Background(), "test")
	case moerr.ErrBackendClosed:
		return moerr.NewBackendClosedNoCtx()
	case moerr.ErrNoAvailableBackend:
		return moerr.NewNoAvailableBackendNoCtx()
	case moerr.ErrBackendCannotConnect:
		return moerr.NewBackendCannotConnectNoCtx("test")
	case moerr.ErrTxnWriteConflict:
		return moerr.NewTxnWriteConflictNoCtx("test")
	case moerr.ErrCannotCommitOrphan:
		return moerr.NewCannotCommitOrphanNoCtx()
	case moerr.ErrCannotCommitOnInvalidCN:
		return moerr.NewCannotCommitOnInvalidCNNoCtx()
	default:
		panic(fmt.Sprintf("unsupported error code %d", code))
	}
}
