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
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func setupExecutionAccountTxn(t *testing.T) (*Session, *testTxnOp, *AccountRoutineManager, *ExecCtx) {
	t.Helper()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)
	ses.setRoutine(rt)
	ar := &AccountRoutineManager{killIdQueue: make(map[int64]KillRecord)}
	ses.setRoutineManager(&RoutineManager{accountRoutine: ar})
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	th := ses.GetTxnHandler()
	th.storage = eng
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{1}, Status: txn.TxnStatus_Active}
	th.txnOp = op
	th.txnCtx = ctx
	th.optionBits = OPTION_BEGIN | OPTION_NOT_AUTOCOMMIT
	exec := &ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.CommitTransaction{}, txnOpt: FeTxnOption{byCommit: true}}
	t.Cleanup(exec.Close)
	return ses, op, ar, exec
}

func TestUseAccountSuspensionReleasesIdleTxn(t *testing.T) {
	ses, op, ar, exec := setupExecutionAccountTxn(t)
	a := &executionAccount{id: 42, name: "a", version: 3}
	b := &executionAccount{id: 43, name: "b", version: 1}
	for _, target := range []*executionAccount{a, b, a, b} {
		require.NoError(t, ses.enterExecutionAccount(exec, target, true))
	}
	ses.executionAccount.Store(b)
	th := ses.GetTxnHandler()
	require.Len(t, ar.executionTxns, 2)
	require.Len(t, ar.executionTxns[42], 1)
	require.Len(t, ar.executionTxns[43], 1)
	require.Len(t, th.accountTxn.accounts, 2)
	ar.EnKillQueue(42, 2)
	ar.EnKillQueue(44, 4)
	require.Zero(t, op.rollbackCalls)
	require.True(t, th.InActiveTxn())
	ar.EnKillQueue(42, 3)
	ar.EnKillQueue(42, 3)
	require.Equal(t, 1, op.rollbackCalls)
	require.Zero(t, op.commitCalls)
	require.False(t, th.InActiveTxn())
	require.Empty(t, ar.executionTxns)
	require.Same(t, b, ses.executionAccount.Load())
	// A COMMIT after asynchronous rollback must return an error exactly once.
	require.ErrorContains(t, executeStmtWithWorkspace(ses, nil, exec), "transaction rolled back")
	require.False(t, ses.accountRollbackPending.Load())
}

func TestUseAccountSuspensionCancelsOnlyCurrentTxn(t *testing.T) {
	ses, op, ar, exec := setupExecutionAccountTxn(t)
	rt := ses.getRoutine()
	rt.inProcessRequest = true
	active, cancel := context.WithCancel(t.Context())
	defer cancel()
	rt.cancelRequestFunc = cancel
	require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 1}, true))
	th := ses.GetTxnHandler()
	old := th.accountTxn
	ar.EnKillQueue(42, 1)
	require.ErrorIs(t, active.Err(), context.Canceled)
	require.Zero(t, op.rollbackCalls, "only the request owner can unwind a running statement")
	require.ErrorContains(t, th.Commit(exec), "transaction rolled back")
	require.Equal(t, 1, op.rollbackCalls)
	require.Zero(t, op.commitCalls)
	require.Empty(t, ar.executionTxns)
	next, cancelNext := context.WithCancel(t.Context())
	defer cancelNext()
	rt.cancelRequestFunc = cancelNext
	old.interrupt()
	require.NoError(t, next.Err())
}

func TestUseAccountCloseUnregistersTxn(t *testing.T) {
	ses, op, ar, exec := setupExecutionAccountTxn(t)
	require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 3}, true))
	require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 43, version: 2}, true))
	th := ses.GetTxnHandler()
	th.Close()
	require.Empty(t, ar.executionTxns)
	require.Nil(t, th.accountTxn)
	ar.EnKillQueue(42, 3)
	require.Zero(t, op.rollbackCalls)
}

func TestUseAccountSuspensionDuringRegistration(t *testing.T) {
	ses, op, ar, exec := setupExecutionAccountTxn(t)
	rt := ses.getRoutine()
	rt.inProcessRequest = true
	// The lookup saw generation 3. Suspend wins before it can be recorded.
	ar.EnKillQueue(42, 3)
	ar.EnKillQueue(42, 2)
	err := ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 3}, true)
	require.ErrorContains(t, err, "transaction rolled back")
	require.ErrorContains(t, ses.GetTxnHandler().Commit(exec), "transaction rolled back")
	require.Zero(t, op.commitCalls)
	require.Equal(t, 1, op.rollbackCalls)
	require.Empty(t, ar.executionTxns)
}

func TestUseAccountConcurrentSuspension(t *testing.T) {
	ses, op, ar, exec := setupExecutionAccountTxn(t)
	rt := ses.getRoutine()
	rt.inProcessRequest = true
	done := make(chan struct{})
	go func() {
		defer close(done)
		ar.EnKillQueue(42, 3)
	}()
	err := ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 3}, true)
	<-done
	if err != nil {
		require.ErrorContains(t, err, "transaction rolled back")
	}
	require.ErrorContains(t, ses.GetTxnHandler().Commit(exec), "transaction rolled back")
	require.Zero(t, op.commitCalls)
	require.Equal(t, 1, op.rollbackCalls)
	require.Empty(t, ar.executionTxns)
}

func TestUseAccountSuspensionWhileBusy(t *testing.T) {
	ses, op, ar, exec := setupExecutionAccountTxn(t)
	rt := ses.getRoutine()
	ar.EnKillQueue(42, 2)
	require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 3}, true))
	require.True(t, rt.mc.tryBeginOperation())
	ar.EnKillQueue(42, 3)
	require.Zero(t, op.rollbackCalls)
	rt.mc.endOperation()
	ses.getRoutineManager().KillRoutineConnections()
	require.Equal(t, 1, op.rollbackCalls)
	require.Empty(t, ar.executionTxns)
	require.ErrorContains(t, executeStmtWithWorkspace(ses, nil, exec), "transaction rolled back")
}

// A missing lifecycle notification still cannot let the transaction commit
// when its catalog validation fails. Exercise the implicit paths that bypass
// TxnHandler.Commit as well as a plain COMMIT.
func TestUseAccountValidationFailureRollsBack(t *testing.T) {
	for _, path := range []struct {
		name   string
		finish func(*TxnHandler, *ExecCtx) error
	}{
		{"commit", func(th *TxnHandler, exec *ExecCtx) error {
			return th.Commit(exec)
		}},
		{"replacement begin", func(th *TxnHandler, exec *ExecCtx) error {
			exec.stmt = &tree.BeginTransaction{}
			exec.txnOpt = FeTxnOption{byBegin: true, autoCommit: true}
			return th.Create(exec)
		}},
		{"enable autocommit", func(th *TxnHandler, exec *ExecCtx) error {
			return th.SetAutocommit(exec, false, true)
		}},
	} {
		t.Run(path.name, func(t *testing.T) {
			ses, op, ar, exec := setupExecutionAccountTxn(t)
			require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 3}, true))
			require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 43, version: 1}, true))
			// Use a failing service executor, keeping the test independent of a
			// live TN. Do not change the caller's transaction or signal retirement.
			rt := moruntime.ServiceRuntime(ses.GetService())
			prev, exists := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			fake := &accountCommitProbe{err: errors.New("catalog unavailable")}
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, fake)
			t.Cleanup(func() {
				if exists {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, prev)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, fake)
				}
			})
			th := ses.GetTxnHandler()
			active := &accountWriter{op}
			th.txnOp = active
			err := path.finish(th, exec)
			require.ErrorIs(t, err, fake.err)
			require.Same(t, active, fake.txn)
			require.Contains(t, fake.sql, "account_id in (42,43) for share")
			require.Zero(t, op.commitCalls)
			require.Equal(t, 1, op.rollbackCalls)
			require.Empty(t, ar.executionTxns)
			require.False(t, th.InActiveTxn())
		})
	}
}

type accountCommitProbe struct {
	executor.SQLExecutor
	err error
	txn TxnOperator
	sql string
}

func (p *accountCommitProbe) Exec(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
	p.sql = sql
	p.txn = opts.Txn()
	return executor.Result{}, p.err
}

type accountWriter struct{ *testTxnOp }
type accountWriteWorkspace struct{ *testWorkspace }

func (w *accountWriter) GetWorkspace() client.Workspace { return accountWriteWorkspace{w.wp} }
func (accountWriteWorkspace) Readonly() bool            { return false }

func TestExecutionAccountStatementScope(t *testing.T) {
	ctx := context.Background()
	ses := &Session{}
	global := &tree.SetVar{Assignments: []*tree.VarAssignmentExpr{{}, {Global: true}}}
	require.NoError(t, ses.checkExecutionAccountStatement(ctx, global))
	ses.executionAccount.Store(&executionAccount{id: 42, name: "a"})
	for _, stmt := range []tree.Statement{
		global, &tree.Use{SecondaryRole: true}, &tree.CreateTable{}, &tree.DropTable{},
		&tree.CreateSnapShot{}, &tree.CreatePitr{},
	} {
		require.Errorf(t, ses.checkExecutionAccountStatement(ctx, stmt), "%T", stmt)
	}
	for _, stmt := range []tree.Statement{
		&tree.Use{Account: "sys"}, &tree.SetVar{Assignments: []*tree.VarAssignmentExpr{{}}},
		&tree.CreateTable{Temporary: true}, &tree.DropTable{Temporary: true},
		&tree.RollbackTransaction{}, &tree.Insert{},
	} {
		require.NoErrorf(t, ses.checkExecutionAccountStatement(ctx, stmt), "%T", stmt)
	}
}
