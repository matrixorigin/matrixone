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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func setupExecutionAccountTxn(t *testing.T) (*Session, *testTxnOp, *AccountRoutineManager, *ExecCtx) {
	t.Helper()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t)
	t.Cleanup(ses.Close)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)
	ses.setRoutine(rt)
	ar := &AccountRoutineManager{killIdQueue: make(map[int64]KillRecord)}
	ses.setRoutineManager(&RoutineManager{accountRoutine: ar, baseService: &loginTenantUpgradeService{
		check: func(context.Context, int64) error { return nil },
	}})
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
			fake := &accountCommitProbe{err: errors.New("catalog unavailable")}
			installAccountCatalog(t, ses, fake)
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

func installAccountCatalog(t *testing.T, ses *Session, fake executor.SQLExecutor) {
	t.Helper()
	rt := moruntime.ServiceRuntime(ses.GetService())
	prev, exists := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, fake)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, prev)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, fake)
		}
	})
}

type executionAccountCatalogStub struct {
	executor.SQLExecutor
	lookup func(string, executor.Options) (executor.Result, error)
}

func (c *executionAccountCatalogStub) Exec(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
	return c.lookup(sql, opts)
}

func setupExecutionAccountCatalog(t *testing.T, ses *Session) *executionAccountCatalogStub {
	t.Helper()
	pu := getPu(ses.GetService())
	original := pu.StorageEngine
	pu.StorageEngine = &authenticationBarrierEngine{acquire: func(context.Context) (timestamp.Timestamp, error) {
		return timestamp.Timestamp{PhysicalTime: 100}, nil
	}}
	t.Cleanup(func() { pu.StorageEngine = original })
	stub := &executionAccountCatalogStub{}
	installAccountCatalog(t, ses, stub)
	return stub
}

// Model the two catalog projections used by name resolution and commit.
func executionAccountRow(t *testing.T, ses *Session, version uint64, status string) executor.Result {
	t.Helper()
	mp := ses.GetMemPool()
	id, err := vector.NewConstFixed(types.T_int32.ToType(), int32(42), 1, mp)
	require.NoError(t, err)
	v, err := vector.NewConstFixed(types.T_uint64.ToType(), version, 1, mp)
	require.NoError(t, err)
	columns := []*vector.Vector{id, v}
	if status != "" {
		name, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("ua"), 1, mp)
		require.NoError(t, err)
		state, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(status), 1, mp)
		require.NoError(t, err)
		columns = []*vector.Vector{id, name, state, v}
	}
	b := batch.NewWithSize(len(columns))
	b.Vecs = columns
	b.SetRowCount(1)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}
}

func TestUseAccountSelectionLifecycle(t *testing.T) {
	ses, _, _, exec := setupExecutionAccountTxn(t)
	catalog := setupExecutionAccountCatalog(t, ses)
	login := &TenantInfo{Tenant: sysAccountName, User: dumpName, UserID: dumpID}
	ses.SetTenantInfo(login)
	ses.SetCmd(COM_QUERY)
	exec.input = &UserInput{}
	exec.clientSQLRequest = true
	exec.proc = &process.Process{Base: &process.BaseProcess{}}
	ses.SetDatabaseName("sysdb")
	catalog.lookup = func(sql string, opts executor.Options) (executor.Result, error) {
		require.Nil(t, opts.Txn())
		require.Contains(t, sql, "account_name = 'ua'")
		return executionAccountRow(t, ses, 3, tree.AccountStatusOpen.String()), nil
	}
	require.ErrorContains(t, handleUseAccount(ses, exec, " "), "invalid account name")
	base := ses.rm.baseService.(*loginTenantUpgradeService)
	var upgradeErr error = moerr.NewInternalErrorNoCtx("upgrade failed")
	base.check = func(_ context.Context, id int64) error {
		require.Equal(t, int64(42), id)
		return upgradeErr
	}
	require.ErrorIs(t, handleUseAccount(ses, exec, "ua"), upgradeErr, "the account is not upgraded")
	require.Nil(t, ses.executionAccount.Load())
	upgradeErr = nil
	require.NoError(t, handleUseAccount(ses, exec, "ua"))
	require.Empty(t, ses.GetDatabaseName())
	require.Equal(t, uint32(42), ses.GetAccountId())
	require.Equal(t, "ua", ses.GetTenantName())
	id, err := defines.GetAccountId(exec.proc.Ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(42), id)
	id, err = defines.GetAccountId(ses.authorizationContext(exec.reqCtx))
	require.NoError(t, err)
	require.Zero(t, id)

	ses.SetDatabaseName("app")
	require.NoError(t, handleUseAccount(ses, exec, "ua"))
	require.Equal(t, "app", ses.GetDatabaseName())
	ses.tempTables = map[string]string{"app.tmp": "tmp"}
	require.ErrorContains(t, handleUseAccount(ses, exec, sysAccountName), "drop temporary tables")
	ses.tempTables = nil
	require.Same(t, login, ses.GetTenantInfo())
	require.Equal(t, "app", ses.GetDatabaseName())
	require.Equal(t, "ua", ses.GetTenantName())
	require.NoError(t, handleUseAccount(ses, exec, sysAccountName))
	require.Empty(t, ses.GetDatabaseName())
	require.Nil(t, ses.executionAccount.Load())
	require.Zero(t, ses.GetAccountId())
	id, err = defines.GetAccountId(exec.proc.Ctx)
	require.NoError(t, err)
	require.Zero(t, id)
	require.Contains(t, ses.GetTxnHandler().accountTxn.accounts, uint32(42))
}

func TestUseAccountUnavailableDoesNotReplaceSelection(t *testing.T) {
	for _, status := range []string{"missing", "suspended", "lookup error"} {
		t.Run(status, func(t *testing.T) {
			ses, _, _, exec := setupExecutionAccountTxn(t)
			catalog := setupExecutionAccountCatalog(t, ses)
			catalog.lookup = func(string, executor.Options) (executor.Result, error) {
				switch status {
				case "missing":
					return executor.Result{}, nil
				case "lookup error":
					return executor.Result{}, errors.New("lookup failed")
				default:
					return executionAccountRow(t, ses, 4, tree.AccountStatusSuspend.String()), nil
				}
			}
			ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, User: dumpName, UserID: dumpID})
			ses.SetCmd(COM_QUERY)
			exec.input = &UserInput{}
			exec.clientSQLRequest = true
			old := &executionAccount{id: 43, name: "other", version: 1}
			ses.executionAccount.Store(old)
			ses.SetDatabaseName("app")
			require.Error(t, handleUseAccount(ses, exec, "ua"))
			require.Same(t, old, ses.executionAccount.Load())
			require.Equal(t, "app", ses.GetDatabaseName())
			require.Equal(t, status != "lookup error", exec.txnOpt.accountUnavailable)
		})
	}
}

func TestUseAccountCommitRechecksCatalog(t *testing.T) {
	for _, change := range []string{"dropped before lock", "suspended", "reopened", "read failed", "unchanged"} {
		t.Run(change, func(t *testing.T) {
			ses, op, ar, exec := setupExecutionAccountTxn(t)
			catalog := setupExecutionAccountCatalog(t, ses)
			require.NoError(t, ses.enterExecutionAccount(exec, &executionAccount{id: 42, version: 3}, true))
			th := ses.GetTxnHandler()
			writer := &accountWriter{op}
			th.txnOp = writer
			calls := 0
			catalog.lookup = func(sql string, opts executor.Options) (executor.Result, error) {
				calls++
				if calls == 1 {
					require.Same(t, writer, opts.Txn())
					require.Contains(t, sql, "account_id in (42) for share")
					if change == "dropped before lock" {
						return executor.Result{}, nil
					}
					return executionAccountRow(t, ses, 3, ""), nil
				}
				require.Nil(t, opts.Txn())
				require.Contains(t, sql, "status = 'open'")
				switch change {
				case "suspended":
					return executor.Result{}, nil
				case "reopened":
					return executionAccountRow(t, ses, 4, ""), nil
				case "read failed":
					return executor.Result{}, errors.New("catalog read failed")
				default:
					return executionAccountRow(t, ses, 3, ""), nil
				}
			}
			err := th.Commit(exec)
			if change == "unchanged" {
				require.NoError(t, err)
				require.Equal(t, 1, op.commitCalls)
				require.Zero(t, op.rollbackCalls)
			} else {
				require.Error(t, err)
				require.Zero(t, op.commitCalls)
				require.Equal(t, 1, op.rollbackCalls)
			}
			if change == "dropped before lock" {
				require.Equal(t, 1, calls)
			} else {
				require.Equal(t, 2, calls)
			}
			require.Empty(t, ar.executionTxns)
			require.False(t, th.InActiveTxn())
		})
	}
}
