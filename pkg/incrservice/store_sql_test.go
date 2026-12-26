// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package incrservice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
)

const firstRetirementPage = "select table_id, account_id from mo_catalog.mo_increment_gc order by table_id desc limit 256"

func TestRetirementUsesDDLTransaction(t *testing.T) {
	exec := mock_executor.NewMockSQLExecutor(gomock.NewController(t))
	op := &statementTestTxn{TxnOperator: &testTxnOperator{}, workspace: &statementTestWorkspace{}}
	want := errors.New("record retirement failed")
	exec.EXPECT().Exec(gomock.Any(), "insert into mo_catalog.mo_increment_gc (table_id, account_id) values (42, 12)", gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, opts executor.Options) (executor.Result, error) {
			require.Same(t, op, opts.Txn())
			require.True(t, opts.DisableIncrStatement())
			require.True(t, opts.HasAccountID())
			require.Equal(t, catalog.System_Account, opts.AccountID())
			return executor.Result{}, want
		})
	s := &service{store: &sqlStore{exec: exec}}
	ctx := defines.AttachAccountId(t.Context(), 12)
	require.Error(t, s.Delete(ctx, 42, nil))
	require.ErrorIs(t, s.Delete(ctx, 42, op), want)
	require.Empty(t, s.mu.deletes)
	require.Empty(t, s.mu.destroyed)
}

func TestConsumeRetiredCounter(t *testing.T) {
	commit := timestamp.Timestamp{PhysicalTime: 17}
	for _, tc := range []struct {
		name      string
		claimed   bool
		commitTS  timestamp.Timestamp
		commitErr error
	}{
		{name: "deleted", claimed: true, commitTS: commit},
		{name: "already consumed by peer"},
		{name: "commit failed", claimed: true, commitErr: moerr.NewClientClosedNoCtx()},
		{name: "unknown outcome", claimed: true, commitErr: moerr.NewTxnUnknown(t.Context(), "delete")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := expectDeleteSQL(t, tc.claimed, tc.commitTS, tc.commitErr)
			var waited timestamp.Timestamp
			store := &sqlStore{exec: exec, waitLogtail: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
				waited = ts
				return ts, nil
			}}
			ts, err := store.Delete(defines.AttachAccountId(t.Context(), 12), 42, timestamp.Timestamp{})
			require.ErrorIs(t, err, tc.commitErr)
			require.Equal(t, tc.commitTS, ts)
			require.Equal(t, tc.commitTS, waited)
		})
	}
}

func retirementPage(t *testing.T, mp *mpool.MPool, ids []uint64) executor.Result {
	t.Helper()
	accounts := make([]uint32, len(ids))
	for i := range accounts {
		accounts[i] = 12
	}
	page := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint32.ToType()}, mp)
	page.NewBatchWithRowCount(len(ids))
	require.NoError(t, executor.AppendFixedRows(page, 0, ids))
	require.NoError(t, executor.AppendFixedRows(page, 1, accounts))
	return page.GetResult()
}

func TestRecoveryPassesPendingWorkAndWraps(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	exec := mock_executor.NewMockSQLExecutor(gomock.NewController(t))
	ids := make([]uint64, deletePageSize)
	for i := range ids {
		ids[i] = uint64(len(ids) - i + 1)
	}
	// An outstanding page must not starve ID 1. A newer DROP committed
	// above the cursor is picked up on the next sweep.
	gomock.InOrder(
		exec.EXPECT().Exec(gomock.Any(), firstRetirementPage, gomock.Any()).Return(retirementPage(t, mp, ids), nil),
		exec.EXPECT().Exec(gomock.Any(), "select table_id, account_id from mo_catalog.mo_increment_gc where table_id < 2 order by table_id desc limit 256", gomock.Any()).Return(retirementPage(t, mp, []uint64{1}), nil),
		exec.EXPECT().Exec(gomock.Any(), firstRetirementPage, gomock.Any()).Return(retirementPage(t, mp, []uint64{500, 2}), nil),
	)
	store := &sqlStore{exec: exec}
	s := &service{store: store}
	s.mu.destroyed = make(map[uint64]deleteCtx)
	next := s.recoverDeletes(t.Context(), store, 0)
	committed := deleteCtx{tableID: 2, accountID: 12, commitTS: timestamp.Timestamp{PhysicalTime: 17}}
	s.mu.destroyed[2] = committed
	next = s.recoverDeletes(t.Context(), store, next)
	s.recoverDeletes(t.Context(), store, next)
	require.Len(t, s.mu.destroyed, len(ids)+2)
	require.Contains(t, s.mu.destroyed, uint64(1))
	require.Contains(t, s.mu.destroyed, uint64(500))
	require.Equal(t, committed, s.mu.destroyed[2])
	require.Zero(t, mp.CurrNB())
}

// Exercise the actual cleanup loop and the cache lookup guard with an applied
// timestamp that stays behind the committed DELETE for the first attempt.
func TestLazyDeleteKeepsCacheGuardUntilApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		commitTS := timestamp.Timestamp{PhysicalTime: 17}
		exec := expectDeleteSQL(t, true, commitTS, nil)
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		exec.EXPECT().Exec(gomock.Any(), firstRetirementPage, gomock.Any()).Return(retirementPage(t, mp, []uint64{42}), nil)
		// Keep the visibility dependency inside this bubble. The production
		// timestamp waiter pools channels globally across tests and iterations.
		applied := make(chan struct{})
		waitStarted := make(chan timestamp.Timestamp, 2)
		store := &sqlStore{exec: exec, waitLogtail: func(ctx context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
			waitStarted <- ts
			select {
			case <-applied:
				return ts, nil
			case <-ctx.Done():
				return timestamp.Timestamp{}, ctx.Err()
			}
		}}
		s := &service{store: store}
		s.mu.destroyed = make(map[uint64]deleteCtx) // restart with no local DROP callback
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.destroyTables(ctx, store)
		}()
		defer func() { cancel(); <-done }()

		synctest.Wait()
		time.Sleep(lazyDeleteInterval)
		synctest.Wait()
		s.mu.Lock()
		_, guarded := s.mu.destroyed[42]
		s.mu.Unlock()
		require.True(t, guarded, "cleanup retired an unapplied delete")
		require.Len(t, waitStarted, 1)
		require.Equal(t, commitTS, <-waitStarted)
		_, err := s.acquireTableCacheForEpoch(t.Context(), 42, 0, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)

		// The first wait times out at the cleanup budget. The second attempt
		// must reuse its commit timestamp; the SQL expectations are once-only.
		time.Sleep(30*time.Second + lazyDeleteInterval)
		synctest.Wait()
		require.Len(t, waitStarted, 1)
		require.Equal(t, commitTS, <-waitStarted)
		s.mu.Lock()
		pending := s.mu.destroyed[42].commitTS
		s.mu.Unlock()
		require.Equal(t, commitTS, pending)
		_, err = s.acquireTableCacheForEpoch(t.Context(), 42, 0, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)

		close(applied)
		synctest.Wait()
		s.mu.Lock()
		_, guarded = s.mu.destroyed[42]
		s.mu.Unlock()
		require.False(t, guarded)
	})
}

func expectDeleteSQL(t *testing.T, claimed bool, commitTS timestamp.Timestamp, commitErr error) *mock_executor.MockSQLExecutor {
	t.Helper()
	ctrl := gomock.NewController(t)
	exec := mock_executor.NewMockSQLExecutor(ctrl)
	te := mock_executor.NewMockTxnExecutor(ctrl)
	op := &testTxnOperator{}
	te.EXPECT().Txn().Return(op)
	locked := te.EXPECT().Exec("select account_id from mo_catalog.mo_account where account_id = 12 for share", gomock.Any())
	var claim executor.Result
	if claimed {
		claim.AffectedRows = 1
		te.EXPECT().Exec("delete from mo_increment_columns where table_id = 42", executor.StatementOption{}.WithAccountID(12)).
			Return(executor.Result{AffectedRows: 1}, nil)
	}
	te.EXPECT().Exec("delete from mo_catalog.mo_increment_gc where table_id = 42 and account_id = 12", gomock.Any()).After(locked).Return(claim, nil)
	exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
			require.True(t, defines.ExactCatalogRows(ctx))
			require.True(t, opts.HasAccountID())
			require.Equal(t, catalog.System_Account, opts.AccountID())
			require.False(t, opts.WaitCommittedLogApplied())
			if err := fn(te); err != nil {
				return err
			}
			op.commitTS = commitTS
			return commitErr
		})
	return exec
}

var _ lockservice.LockService = new(testLockService)

type testLockService struct {
}

func (tls *testLockService) GetServiceID() string {
	return ""
}

func (tls *testLockService) GetConfig() lockservice.Config {
	return lockservice.Config{
		ServiceID: "test-lock-service",
	}
}

func (tls *testLockService) Lock(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, options lock.LockOptions) (lock.Result, error) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) Unlock(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp, mutations ...lock.ExtraMutation) error {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) IsOrphanTxn(ctx context.Context, bytes []byte) (bool, error) {
	return false, moerr.NewInternalErrorNoCtx("return error")
}

func (tls *testLockService) Close() error {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) GetWaitingList(ctx context.Context, txnID []byte) (bool, []lock.WaitTxn, error) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) GetLockHolder(ctx context.Context, tableID uint64, row []byte, options lock.LockOptions) (lock.WaitTxn, bool, error) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) ForceRefreshLockTableBinds(targets []uint64, matcher func(bind lock.LockTable) bool) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) GetLockTableBind(group uint32, tableID uint64) (lock.LockTable, error) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) GetLatestLockTableBind(bind lock.LockTable) (lock.LockTable, error) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) IterLocks(f func(tableID uint64, keys [][]byte, lock lockservice.Lock) bool) {
	//TODO implement me
	panic("implement me")
}

func (tls *testLockService) CloseRemoteLockTable(group uint32, tableID, version uint64) (bool, error) {
	//TODO implement me
	panic("implement me")
}

var _ client.TxnOperator = new(testTxnOperator)

type testTxnOperator struct {
	// commitTS is used to simulate transaction commit timestamp
	// If empty, Allocate should fallback to use SnapshotTS
	commitTS timestamp.Timestamp
	// snapshotTS is used to simulate transaction snapshot timestamp
	snapshotTS                      timestamp.Timestamp
	requireAutoIncrEpochFenceCommit bool
	mode                            txn.TxnMode
}

func (tTxnOp *testTxnOperator) RequireAutoIncrEpochFenceCommit() {
	tTxnOp.requireAutoIncrEpochFenceCommit = true
}

func (tTxnOp *testTxnOperator) GetOverview() client.TxnOverview {
	return client.TxnOverview{
		Meta: txn.TxnMeta{
			CommitTS: tTxnOp.commitTS,
		},
	}
}

func (tTxnOp *testTxnOperator) CloneSnapshotOp(snapshot timestamp.Timestamp) client.TxnOperator {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) IsSnapOp() bool {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Txn() txn.TxnMeta {
	return txn.TxnMeta{Mode: tTxnOp.mode}
}

func (tTxnOp *testTxnOperator) TxnOptions() txn.TxnOptions {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) TxnRef() *txn.TxnMeta {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Snapshot() (txn.CNTxnSnapshot, error) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) UpdateSnapshot(ctx context.Context, ts timestamp.Timestamp) error {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) SnapshotTS() timestamp.Timestamp {
	return tTxnOp.snapshotTS
}

func (tTxnOp *testTxnOperator) SetSnapshotTS(ts timestamp.Timestamp) {
	tTxnOp.snapshotTS = ts
}

func (tTxnOp *testTxnOperator) CreateTS() timestamp.Timestamp {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Status() txn.TxnStatus {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) ApplySnapshot(data []byte) error {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Read(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Write(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) WriteAndCommit(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Commit(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Rollback(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) AddLockTable(locktable lock.LockTable) error {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) HasLockTable(table uint64) bool {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) CheckLockTableBinds(ctx context.Context) error {
	return nil
}

func (tTxnOp *testTxnOperator) AddWaitLock(tableID uint64, rows [][]byte, opt lock.LockOptions) uint64 {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) RemoveWaitLock(key uint64) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) LockSkipped(tableID uint64, mode lock.LockMode) bool {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) GetWaitActiveCost() time.Duration {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) AddWorkspace(workspace client.Workspace) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) GetWorkspace() client.Workspace {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) AppendEventCallback(event client.EventType, callbacks ...client.TxnEventCallback) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Debug(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) NextSequence() uint64 {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) EnterRunSqlWithTokenAndSQL(_ context.CancelFunc, _ string) uint64 {
	//TODO implement me
	return 1
}

func (tTxnOp *testTxnOperator) ExitRunSqlWithToken(_ uint64) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) EnterIncrStmt() {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) ExitIncrStmt() {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) EnterRollbackStmt() {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) ExitRollbackStmt() {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) SetFootPrints(id int, enter bool) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Set(string, any) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Get(string) (any, bool) {
	//TODO implement me
	panic("implement me")
}

func (tTxnOp *testTxnOperator) Delete(string) {
	//TODO implement me
	panic("implement me")
}

func Test_Allocate(t *testing.T) {
	sid := "test-lock-service" // Must match testLockService.GetConfig().ServiceID
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			ctx := context.TODO()
			ctx = defines.AttachAccountId(ctx, 12)

			txnOp := &testTxnOperator{}

			var updateCnt atomic.Int32

			sqlExecutor := executor.NewMemExecutor2(
				func(sql string) (executor.Result, error) {
					if strings.HasPrefix(sql, "select offset, step from mo_increment_columns where table_id") {
						typs := []types.Type{
							types.New(types.T_uint64, 64, 0),
							types.New(types.T_uint64, 64, 0),
						}

						memRes := executor.NewMemResult(
							typs,
							mpool.MustNewZero())
						memRes.NewBatchWithRowCount(1)
						executor.AppendFixedRows(memRes, 0, []uint64{1})
						executor.AppendFixedRows(memRes, 1, []uint64{1})
						return memRes.GetResult(), nil
					} else if strings.HasPrefix(sql, "update mo_increment_columns set offset =") {
						if updateCnt.Load() > 0 {
							return executor.Result{AffectedRows: 1}, nil
						}
						updateCnt.Add(1)
					}

					return executor.Result{}, nil
				},
				txnOp,
			)

			s := &sqlStore{
				exec: sqlExecutor,
				ls:   &testLockService{},
			}

			_, _, _, err := s.Allocate(ctx, 10, "a", 1, nil)
			require.NoError(t, err)
		},
	)
}

// TestAllocateWithEmptyCommitTS verifies that when CommitTS is empty (e.g., during CREATE TABLE),
// the Allocate function falls back to using SnapshotTS for lastAllocateAt.
// This fix prevents PrimaryKeysMayBeUpserted from scanning an excessively large time range.
func TestAllocateWithEmptyCommitTS(t *testing.T) {
	sid := "test-lock-service" // Must match testLockService.GetConfig().ServiceID
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			ctx := context.TODO()
			ctx = defines.AttachAccountId(ctx, 12)

			// Create txnOp with empty CommitTS but valid SnapshotTS
			snapshotTS := timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 1}
			txnOp := &testTxnOperator{
				commitTS:   timestamp.Timestamp{}, // Empty CommitTS
				snapshotTS: snapshotTS,
			}

			var updateCnt atomic.Int32

			sqlExecutor := executor.NewMemExecutor2(
				func(sql string) (executor.Result, error) {
					if strings.HasPrefix(sql, "select offset, step from mo_increment_columns where table_id") {
						typs := []types.Type{
							types.New(types.T_uint64, 64, 0),
							types.New(types.T_uint64, 64, 0),
						}

						memRes := executor.NewMemResult(
							typs,
							mpool.MustNewZero())
						memRes.NewBatchWithRowCount(1)
						executor.AppendFixedRows(memRes, 0, []uint64{1})
						executor.AppendFixedRows(memRes, 1, []uint64{1})
						return memRes.GetResult(), nil
					} else if strings.HasPrefix(sql, "update mo_increment_columns set offset =") {
						if updateCnt.Load() > 0 {
							return executor.Result{AffectedRows: 1}, nil
						}
						updateCnt.Add(1)
					}

					return executor.Result{}, nil
				},
				txnOp,
			)

			s := &sqlStore{
				exec: sqlExecutor,
				ls:   &testLockService{},
			}

			_, _, allocateTS, err := s.Allocate(ctx, 10, "a", 1, txnOp)
			require.NoError(t, err)

			// Verify that when CommitTS is empty, SnapshotTS is used as fallback
			require.Equal(t, snapshotTS, allocateTS, "When CommitTS is empty, should fallback to SnapshotTS")
		},
	)
}

// TestAllocateWithValidCommitTS verifies that when CommitTS is valid,
// the Allocate function uses CommitTS directly (not SnapshotTS).
func TestAllocateWithValidCommitTS(t *testing.T) {
	sid := "test-lock-service" // Must match testLockService.GetConfig().ServiceID
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			ctx := context.TODO()
			ctx = defines.AttachAccountId(ctx, 12)

			// Create txnOp with valid CommitTS
			commitTS := timestamp.Timestamp{PhysicalTime: 2000, LogicalTime: 2}
			snapshotTS := timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 1}
			txnOp := &testTxnOperator{
				commitTS:   commitTS,
				snapshotTS: snapshotTS,
			}

			var updateCnt atomic.Int32

			sqlExecutor := executor.NewMemExecutor2(
				func(sql string) (executor.Result, error) {
					if strings.HasPrefix(sql, "select offset, step from mo_increment_columns where table_id") {
						typs := []types.Type{
							types.New(types.T_uint64, 64, 0),
							types.New(types.T_uint64, 64, 0),
						}

						memRes := executor.NewMemResult(
							typs,
							mpool.MustNewZero())
						memRes.NewBatchWithRowCount(1)
						executor.AppendFixedRows(memRes, 0, []uint64{1})
						executor.AppendFixedRows(memRes, 1, []uint64{1})
						return memRes.GetResult(), nil
					} else if strings.HasPrefix(sql, "update mo_increment_columns set offset =") {
						if updateCnt.Load() > 0 {
							return executor.Result{AffectedRows: 1}, nil
						}
						updateCnt.Add(1)
					}

					return executor.Result{}, nil
				},
				txnOp,
			)

			s := &sqlStore{
				exec: sqlExecutor,
				ls:   &testLockService{},
			}

			_, _, allocateTS, err := s.Allocate(ctx, 10, "a", 1, txnOp)
			require.NoError(t, err)

			// Verify that when CommitTS is valid, it is used directly
			require.Equal(t, commitTS, allocateTS, "When CommitTS is valid, should use CommitTS directly")
		},
	)
}

func Test_Allocate_Retry_When_Rows_Count_Invalid(t *testing.T) {
	runtime.RunTest((&testLockService{}).GetConfig().ServiceID, func(runtime.Runtime) {})
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	ctx = defines.AttachAccountId(ctx, 12)

	txnOp := &testTxnOperator{}

	var selectCnt atomic.Int32

	sqlExecutor := executor.NewMemExecutor2(
		func(sql string) (executor.Result, error) {
			if strings.HasPrefix(sql, "select offset, step from mo_increment_columns where table_id") {
				cnt := selectCnt.Add(1)
				if cnt == 1 {
					// Return 0 rows
					typs := []types.Type{
						types.New(types.T_uint64, 64, 0),
						types.New(types.T_uint64, 64, 0),
					}
					memRes := executor.NewMemResult(typs, mpool.MustNewZero())
					// No rows added
					return memRes.GetResult(), nil
				}

				// Return 1 row
				typs := []types.Type{
					types.New(types.T_uint64, 64, 0),
					types.New(types.T_uint64, 64, 0),
				}

				memRes := executor.NewMemResult(
					typs,
					mpool.MustNewZero())
				memRes.NewBatchWithRowCount(1)
				executor.AppendFixedRows(memRes, 0, []uint64{1})
				executor.AppendFixedRows(memRes, 1, []uint64{1})
				return memRes.GetResult(), nil

			} else if strings.HasPrefix(sql, "update mo_increment_columns set offset =") {
				return executor.Result{AffectedRows: 1}, nil
			}

			return executor.Result{}, nil
		},
		txnOp,
	)

	s := &sqlStore{
		exec: sqlExecutor,
		ls:   &testLockService{},
	}

	_, _, _, err := s.Allocate(ctx, 10, "a", 1, nil)
	require.NoError(t, err)
	require.Equal(t, int32(2), selectCnt.Load())
}

func Test_Allocate_Retry_When_AffectedRows_Invalid(t *testing.T) {
	runtime.RunTest((&testLockService{}).GetConfig().ServiceID, func(runtime.Runtime) {})
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.TODO()
	ctx = defines.AttachAccountId(ctx, 12)

	txnOp := &testTxnOperator{}

	var updateCnt atomic.Int32

	sqlExecutor := executor.NewMemExecutor2(
		func(sql string) (executor.Result, error) {
			if strings.HasPrefix(sql, "select offset, step from mo_increment_columns where table_id") {
				typs := []types.Type{
					types.New(types.T_uint64, 64, 0),
					types.New(types.T_uint64, 64, 0),
				}

				memRes := executor.NewMemResult(
					typs,
					mpool.MustNewZero())
				memRes.NewBatchWithRowCount(1)
				executor.AppendFixedRows(memRes, 0, []uint64{1})
				executor.AppendFixedRows(memRes, 1, []uint64{1})
				return memRes.GetResult(), nil
			} else if strings.HasPrefix(sql, "update mo_increment_columns set offset =") {
				cnt := updateCnt.Add(1)
				if cnt == 1 {
					return executor.Result{AffectedRows: 0}, nil
				}
				return executor.Result{AffectedRows: 1}, nil
			}

			return executor.Result{}, nil
		},
		txnOp,
	)

	s := &sqlStore{
		exec: sqlExecutor,
		ls:   &testLockService{},
	}

	_, _, _, err := s.Allocate(ctx, 10, "a", 1, nil)
	require.NoError(t, err)
	require.Equal(t, int32(2), updateCnt.Load())
}

func TestSQLStoreSetOffset(t *testing.T) {
	ctx := context.TODO()
	ctx = defines.AttachAccountId(ctx, 12)

	txnOp := &testTxnOperator{}
	var executedSQLs []string
	sqlExecutor := executor.NewMemExecutor2(
		func(sql string) (executor.Result, error) {
			executedSQLs = append(executedSQLs, sql)
			return executor.Result{AffectedRows: 1}, nil
		},
		txnOp,
	)

	s := &sqlStore{
		exec: sqlExecutor,
	}

	require.NoError(t, s.SetOffset(ctx, 10, "auto_col", 99, nil))
	require.NoError(t, s.SetOffset(ctx, 10, "auto_col", 100, txnOp))
	require.NoError(t, s.ForceSetOffset(ctx, 10, "auto_col", math.MaxUint64, txnOp))
	require.Len(t, executedSQLs, 3)
	require.Contains(t, executedSQLs[0], "update mo_increment_columns set offset = 99")
	require.Contains(t, executedSQLs[0], "table_id = 10")
	require.Contains(t, executedSQLs[0], "col_name = 'auto_col'")
	require.Contains(t, executedSQLs[1], "update mo_increment_columns set offset = 100")
	require.Contains(t, executedSQLs[2], "update mo_increment_columns set offset = 18446744073709551615")
}

func TestSQLStoreSetOffsetEscapesColumnNameLiteral(t *testing.T) {
	ctx := context.TODO()
	ctx = defines.AttachAccountId(ctx, 12)

	var executedSQLs []string
	sqlExecutor := executor.NewMemExecutor2(
		func(sql string) (executor.Result, error) {
			executedSQLs = append(executedSQLs, sql)
			return executor.Result{AffectedRows: 1}, nil
		},
		nil,
	)

	s := &sqlStore{
		exec: sqlExecutor,
	}

	require.NoError(t, s.SetOffset(ctx, 10, "1id", 99, nil))
	require.NoError(t, s.SetOffset(ctx, 10, "auto'col\\x", 100, nil))
	require.NoError(t, s.ForceSetOffset(ctx, 10, "auto'col\\x", 101, nil))
	require.Len(t, executedSQLs, 3)
	require.Contains(t, executedSQLs[0], "col_name = '1id'")
	require.Contains(t, executedSQLs[1], `col_name = 'auto''col\\x'`)
	require.Contains(t, executedSQLs[2], `col_name = 'auto''col\\x'`)
}

func TestSQLStoreSetOffsetReturnsExecError(t *testing.T) {
	ctx := context.TODO()
	ctx = defines.AttachAccountId(ctx, 12)

	expected := moerr.NewInternalError(ctx, "set offset failed")
	sqlExecutor := executor.NewMemExecutor2(
		func(sql string) (executor.Result, error) {
			return executor.Result{}, expected
		},
		nil,
	)

	s := &sqlStore{
		exec: sqlExecutor,
	}

	require.ErrorIs(t, s.SetOffset(ctx, 10, "auto_col", 99, nil), expected)
}

func renameKeyRows(t *testing.T, mp *mpool.MPool, cols []AutoColumn) executor.Result {
	t.Helper()
	result := executor.NewMemResult([]types.Type{types.T_varchar.ToType(), types.T_int32.ToType(), types.T_varchar.ToType()}, mp)
	result.NewBatchWithRowCount(len(cols))
	names := make([]string, len(cols))
	catalogNames := make([]string, len(cols))
	indexes := make([]int32, len(cols))
	for i, col := range cols {
		names[i] = col.ColName
		indexes[i] = int32(col.ColIndex)
		catalogNames[i] = col.sqlName()
	}
	require.NoError(t, executor.AppendStringRows(result, 0, names))
	require.NoError(t, executor.AppendFixedRows(result, 1, indexes))
	require.NoError(t, executor.AppendStringRows(result, 2, catalogNames))
	return result.GetResult()
}

func TestSQLStoreForceSetOffsetAndRenameColumnAffectedRowsCheck(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 12)
	for _, affected := range []uint64{0, 2} {
		t.Run("affected_rows", func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			store := &sqlStore{exec: executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				if strings.HasPrefix(sql, "select") {
					return renameKeyRows(t, mp, []AutoColumn{{ColName: "auto_col"}}), nil
				}
				return executor.Result{AffectedRows: affected}, nil
			})}
			err := store.ForceSetOffset(ctx, 10, "auto_col", 99, nil)
			require.Error(t, err)
			require.Contains(t, err.Error(), "not found")
			err = store.RenameColumn(ctx, 10, "auto_col", "new_col", 0, nil)
			require.Error(t, err)
			require.Contains(t, err.Error(), "allocator rename missed")
		})
	}

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var renamedSQL string
	sqlExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		if strings.HasPrefix(sql, "select") {
			return renameKeyRows(t, mp, []AutoColumn{{ColName: "id", ColIndex: 2}}), nil
		}
		renamedSQL = sql
		return executor.Result{AffectedRows: 1}, nil
	})
	s := &sqlStore{exec: sqlExecutor}
	require.NoError(t, s.RenameColumn(ctx, 10, "İD", "NewİD", 2, nil))
	require.Contains(t, renamedSQL, "set col_name = 'newid'")
	require.Contains(t, renamedSQL, "where table_id = 10 and col_index = 2")
	renamedSQL = ""
	require.NoError(t, s.RenameColumn(ctx, 10, "id", "ID", 2, nil))
	require.Empty(t, renamedSQL)
}

func TestR3SQLStoreLegacyPhysicalKeyReuse(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 12)
	for _, cycle := range []bool{false, true} {
		t.Run(fmt.Sprint(cycle), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			cols := []AutoColumn{
				{ColName: "id", catalogName: "a", ColIndex: 0, Offset: 100},
				{ColName: "b", catalogName: "b", ColIndex: 1, Offset: 500},
			}
			if cycle {
				cols[0].catalogName, cols[1].catalogName = "b", "a"
			}
			original := append([]AutoColumn(nil), cols...)
			var updates int
			sqlExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				if strings.HasPrefix(sql, "select") {
					return renameKeyRows(t, mp, cols), nil
				}
				var slot int
				parts := strings.Split(sql, "'")
				require.Len(t, parts, 3)
				name := parts[1]
				_, err := fmt.Sscanf(parts[2], " where table_id = 10 and col_index = %d", &slot)
				require.NoError(t, err)
				for i, col := range cols {
					if i != slot && col.ColName == name {
						return executor.Result{}, errors.New("duplicate (table_id, col_name)")
					}
				}
				cols[slot].ColName = name
				updates++
				return executor.Result{AffectedRows: 1}, nil
			})
			store := &sqlStore{exec: sqlExecutor}
			first, old := "a", "b"
			if cycle {
				first, old = "b", "a"
			}
			for _, commit := range []bool{false, true} {
				updates = 0
				require.NoError(t, store.RenameColumn(ctx, 10, old, "id", 1, nil))
				require.Equal(t, []string{first, "id"}, []string{cols[0].ColName, cols[1].ColName})
				require.Equal(t, []uint64{100, 500}, []uint64{cols[0].Offset, cols[1].Offset})
				wantUpdates := 2
				if cycle {
					wantUpdates++
				}
				require.Equal(t, wantUpdates, updates)
				if !commit {
					// Model the SQL transaction rolling back every key update.
					copy(cols, original)
					require.Equal(t, original, cols)
				}
			}
			cols[1].catalogName = "id" // the catalog ALTER has now committed
			require.NoError(t, store.RenameColumn(ctx, 10, "id", "next", 1, nil))
			require.Equal(t, []string{first, "next"}, []string{cols[0].ColName, cols[1].ColName})
		})
	}
}

func TestSQLStoreGetColumnsMarksInternalFakePK(t *testing.T) {
	// fake_pk_hidden is a per-table constant the GetColumns subquery projects
	// onto every row: 1 only when __mo_fake_pk_col exists as a single hidden
	// catalog column. A column is internal iff it is named __mo_fake_pk_col AND
	// that flag is set, so a user-visible column with the same name (legacy
	// CREATE allows it) stays a surfacing auto-increment column (#29903 P2-1).
	run := func(t *testing.T, fakePKHidden bool) []AutoColumn {
		ctx := defines.AttachAccountId(context.TODO(), 12)
		mp := mpool.MustNewZero()
		var executedSQLs []string
		sqlExecutor := executor.NewMemExecutor2(
			func(sql string) (executor.Result, error) {
				executedSQLs = append(executedSQLs, sql)
				memRes := executor.NewMemResult(
					[]types.Type{
						types.T_varchar.ToType(),
						types.T_int32.ToType(),
						types.T_uint64.ToType(),
						types.T_uint64.ToType(),
						types.T_bool.ToType(),
						catalog.MoColumnsTypes[catalog.MO_COLUMNS_ATTTYP_IDX],
						types.T_varchar.ToType(),
					}, mp)
				memRes.NewBatchWithRowCount(3)
				require.NoError(t, executor.AppendStringRows(memRes, 0, []string{"id", catalog.FakePrimaryKeyColName, "legacy"}))
				require.NoError(t, executor.AppendFixedRows(memRes, 1, []int32{0, 1, 2}))
				require.NoError(t, executor.AppendFixedRows(memRes, 2, []uint64{0, 0, 10}))
				require.NoError(t, executor.AppendFixedRows(memRes, 3, []uint64{1, 1, 1}))
				require.NoError(t, executor.AppendFixedRows(memRes, 4, []bool{fakePKHidden, fakePKHidden, fakePKHidden}))
				tiny := types.T_int8.ToType()
				tinyType, err := tiny.Marshal()
				require.NoError(t, err)
				wide := types.T_uint64.ToType()
				wideType, err := wide.Marshal()
				require.NoError(t, err)
				require.NoError(t, executor.AppendBytesRows(memRes, 5, [][]byte{tinyType, wideType, nil}))
				require.NoError(t, executor.AppendStringRows(memRes, 6, []string{"renamed_id", catalog.FakePrimaryKeyColName, ""}))
				result := memRes.GetResult()
				result.Batches[0].Vecs[5].GetNulls().Add(2)
				return result, nil
			},
			nil,
		)
		s := &sqlStore{exec: sqlExecutor}
		cols, err := s.GetColumns(ctx, 10, nil)
		require.NoError(t, err)
		require.Len(t, executedSQLs, 1)
		require.Contains(t, executedSQLs[0], "att_is_hidden")
		require.Contains(t, executedSQLs[0], catalog.FakePrimaryKeyColName)
		mpool.DeleteMPool(mp)
		return cols
	}

	// hidden fake primary key present: the __mo_fake_pk_col row is internal,
	// the user column is not.
	cols := run(t, true)
	require.Len(t, cols, 3)
	require.False(t, cols[2].onDemand)
	require.Equal(t, "legacy", cols[2].sqlName())
	require.Equal(t, "id", cols[0].ColName)
	require.Equal(t, "renamed_id", cols[0].sqlName())
	require.False(t, cols[0].isInternal)
	require.True(t, cols[0].onDemand)
	require.False(t, cols[1].onDemand)
	require.Equal(t, catalog.FakePrimaryKeyColName, cols[1].ColName)
	require.True(t, cols[1].isInternal)

	// no hidden fake primary key: a user-visible column named __mo_fake_pk_col
	// is NOT internal and must still surface (#29903 P2-1).
	cols = run(t, false)
	require.Len(t, cols, 3)
	require.False(t, cols[0].isInternal)
	require.False(t, cols[1].isInternal)
}

// Reset reads allocator rows from the old table and ownership from its
// replacement: the ownership subquery names the replacement table ID.
func TestSQLStoreGetColumnsOwnershipFromReplacementTable(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), 12)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var executedSQLs []string
	sqlExecutor := executor.NewMemExecutor2(
		func(sql string) (executor.Result, error) {
			executedSQLs = append(executedSQLs, sql)
			memRes := executor.NewMemResult(
				[]types.Type{
					types.T_varchar.ToType(),
					types.T_int32.ToType(),
					types.T_uint64.ToType(),
					types.T_uint64.ToType(),
					types.T_bool.ToType(),
					catalog.MoColumnsTypes[catalog.MO_COLUMNS_ATTTYP_IDX],
					types.T_varchar.ToType(),
				}, mp)
			memRes.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(memRes, 0, []string{catalog.FakePrimaryKeyColName}))
			require.NoError(t, executor.AppendFixedRows(memRes, 1, []int32{1}))
			require.NoError(t, executor.AppendFixedRows(memRes, 2, []uint64{1}))
			require.NoError(t, executor.AppendFixedRows(memRes, 3, []uint64{1}))
			require.NoError(t, executor.AppendFixedRows(memRes, 4, []bool{true}))
			typ := types.T_uint64.ToType()
			raw, err := typ.Marshal()
			require.NoError(t, err)
			require.NoError(t, executor.AppendBytesRows(memRes, 5, [][]byte{raw}))
			require.NoError(t, executor.AppendStringRows(memRes, 6, []string{catalog.FakePrimaryKeyColName}))
			return memRes.GetResult(), nil
		},
		nil,
	)
	s := &sqlStore{exec: sqlExecutor}

	_, err := s.GetColumns(ctx, 10, nil)
	require.NoError(t, err)
	_, err = s.GetColumns(context.WithValue(ctx, autoColumnPolicyTableKey{}, uint64(20)), 10, nil)
	require.NoError(t, err)
	require.Len(t, executedSQLs, 2)
	require.Contains(t, executedSQLs[0], "att_relname_id = 10 ")
	require.Contains(t, executedSQLs[0], "where table_id = 10 ")
	require.Contains(t, executedSQLs[1], "att_relname_id = 20 ")
	require.Contains(t, executedSQLs[1], "where table_id = 10 ")
}

func TestSQLStoreAllocationStopsOnRollbackFailure(t *testing.T) {
	runtime.RunTest((&testLockService{}).GetConfig().ServiceID, func(runtime.Runtime) {
		ctrl := gomock.NewController(t)
		exec := mock_executor.NewMockSQLExecutor(ctrl)
		te := mock_executor.NewMockTxnExecutor(ctrl)
		te.EXPECT().Txn().Return(&testTxnOperator{})
		te.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(executor.Result{}, nil)
		rollbackErr := errors.New("rollback failed")
		exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, body func(executor.TxnExecutor) error, _ executor.Options) error {
				err := body(te)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
				return errors.Join(err, rollbackErr)
			})
		s := &sqlStore{exec: exec, ls: &testLockService{}}
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		_, _, _, err := s.Allocate(ctx, 1, "id", 1, nil)
		require.ErrorIs(t, err, rollbackErr)
		require.False(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
	})
}

// A stale optimistic snapshot still contains the row deleted by a peer.
// Model the TN rejecting its write at commit, then require a fresh retry
// which sees the deletion. This exercises satisfied and raising minima
// and generated reservations through the same independent transaction path.
func TestSQLStoreOptimisticRetiredCounter(t *testing.T) {
	runtime.RunTest((&testLockService{}).GetConfig().ServiceID, func(rt runtime.Runtime) {
		for _, mode := range []string{"satisfied", "raising", "allocate"} {
			t.Run(mode, func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
				ctrl := gomock.NewController(t)
				exec := mock_executor.NewMockSQLExecutor(ctrl)
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				attempt := 0
				exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).Times(5).DoAndReturn(
					func(_ context.Context, body func(executor.TxnExecutor) error, opts executor.Options) error {
						attempt++
						require.False(t, opts.HasExistsTxn())
						op := &testTxnOperator{}
						wrote := false
						te := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
							if strings.HasPrefix(sql, "select offset, step") {
								if attempt > 1 {
									return executor.Result{}, nil
								}
								memRes := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
								memRes.NewBatchWithRowCount(1)
								require.NoError(t, executor.AppendFixedRows(memRes, 0, []uint64{9}))
								require.NoError(t, executor.AppendFixedRows(memRes, 1, []uint64{1}))
								return memRes.GetResult(), nil
							}
							wrote = true
							require.Equal(t, 1, attempt)
							require.Contains(t, sql, "and offset = 9")
							switch mode {
							case "satisfied":
								require.Contains(t, sql, "set offset = 9")
							case "raising":
								require.Contains(t, sql, "set offset = 12")
							case "allocate":
								require.Contains(t, sql, "set offset = 10")
							}
							return executor.Result{AffectedRows: 1}, nil
						}, op)
						if attempt > 1 {
							require.False(t, opts.MinCommittedTS().IsEmpty())
						}
						if err := body(te); err != nil {
							return err
						}
						// A read-only transaction succeeds on the stale
						// snapshot; the conditional write forces TN validation.
						if wrote {
							return moerr.NewTxnWWConflictNoCtx(10, "id")
						}
						return nil
					})
				store := &sqlStore{exec: exec, ls: &testLockService{}}
				var err error
				switch mode {
				case "satisfied":
					err = store.UpdateMinValue(ctx, 10, "id", 5, nil)
				case "raising":
					err = store.UpdateMinValue(ctx, 10, "id", 12, nil)
				case "allocate":
					_, _, _, err = store.Allocate(ctx, 10, "id", 1, nil)
				}
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			})
		}
	})
}

func TestSQLStoreOptimisticMixedBatchOverflow(t *testing.T) {
	sid := (&testLockService{}).GetConfig().ServiceID
	runtime.RunTest(sid, func(runtime.Runtime) {
		rollbackErr := errors.New("rollback failed")
		for _, tc := range []struct {
			name        string
			retired     bool
			owner       bool
			pessimistic bool
			rollbackErr error
			attempts    int
			code        uint16
		}{
			{name: "retired", retired: true, attempts: 5, code: moerr.ErrTxnNeedRetryWithDefChanged},
			{name: "live", attempts: 2, code: moerr.ErrOutOfRange},
			{name: "owner", owner: true, attempts: 1, code: moerr.ErrOutOfRange},
			{name: "pessimistic", pessimistic: true, attempts: 1, code: moerr.ErrOutOfRange},
			{name: "rollback failure", rollbackErr: rollbackErr, attempts: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 5*time.Second)
				defer cancel()
				ctrl := gomock.NewController(t)
				exec := mock_executor.NewMockSQLExecutor(ctrl)
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				op := &testTxnOperator{}
				if tc.pessimistic {
					op.mode = txn.TxnMode_Pessimistic
				}
				var owner client.TxnOperator
				if tc.owner {
					owner = op
				}
				attempt := 0
				exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).Times(tc.attempts).DoAndReturn(
					func(_ context.Context, body func(executor.TxnExecutor) error, opts executor.Options) error {
						attempt++
						assert.Equal(t, tc.owner, opts.HasExistsTxn())
						assert.Equal(t, attempt == 1, opts.MinCommittedTS().IsEmpty())
						te := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
							assert.True(t, strings.HasPrefix(sql, "select offset, step"), sql)
							if tc.retired && attempt > 1 {
								return executor.Result{}, nil
							}
							res := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
							res.NewBatchWithRowCount(1)
							if err := executor.AppendFixedRows(res, 0, []uint64{math.MaxInt8}); err != nil {
								return executor.Result{}, err
							}
							if err := executor.AppendFixedRows(res, 1, []uint64{1}); err != nil {
								return executor.Result{}, err
							}
							return res.GetResult(), nil
						}, op)
						err := body(te)
						assert.Error(t, err)
						if tc.rollbackErr != nil {
							return errors.Join(err, tc.rollbackErr)
						}
						return err
					})
				store := &sqlStore{exec: exec, ls: &testLockService{}}
				a := newValueAllocator(ctx, sid, store)
				defer a.close()
				col := newColumnCache(sid, AutoColumn{ColName: "id", Step: 1, onDemand: true}, Config{}, true, a)
				require.NoError(t, col.reserve(ctx, 1, owner))
				vec := vector.NewVec(types.T_int8.ToType())
				defer vec.Free(mp)
				require.NoError(t, vector.AppendFixed(vec, int8(0), true, mp))
				require.NoError(t, vector.AppendFixed(vec, int8(1), false, mp))

				ids, err := col.insertAutoValues(ctx, 1, vec, 2, owner)
				require.Equal(t, GeneratedIDs{}, ids)
				if tc.rollbackErr != nil {
					require.ErrorIs(t, err, tc.rollbackErr)
				} else {
					require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
				}
				require.Equal(t, tc.attempts, attempt)
				_, authoritative := col.reclaimUnusedOffset(math.MaxInt8, false)
				require.False(t, authoritative)
			})
		}
	})
}

func TestSQLStoreTraceEnabledRetirementProgress(t *testing.T) {
	sid := (&testLockService{}).GetConfig().ServiceID
	runtime.RunTest(sid, func(rt runtime.Runtime) {
		tracer, err := trace.NewService(t.TempDir(), sid, nil, rt.Clock(), nil,
			trace.WithEnable(true, nil), trace.WithBufferSize(8))
		require.NoError(t, err)
		defer tracer.Close()
		rt.SetGlobalVariables(runtime.TxnTraceService, tracer)
		defer rt.CompareAndDeleteGlobalVariables(runtime.TxnTraceService, tracer)
		require.True(t, tracer.Enabled(trace.FeatureTraceTxn))
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 5*time.Second)
		defer cancel()
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		started, release := make(chan struct{}), make(chan struct{})
		var pause atomic.Bool
		store := &sqlStore{ls: &testLockService{}, exec: executor.NewMemExecutor2(
			func(sql string) (executor.Result, error) {
				if strings.Contains(sql, "table_id = 1 ") {
					if pause.CompareAndSwap(true, false) {
						close(started)
						<-release
					}
					return executor.Result{}, nil
				}
				if strings.HasPrefix(sql, "select offset, step") {
					memRes := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
					memRes.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendFixedRows(memRes, 0, []uint64{9}))
					require.NoError(t, executor.AppendFixedRows(memRes, 1, []uint64{1}))
					return memRes.GetResult(), nil
				}
				return executor.Result{AffectedRows: 1}, nil
			}, &testTxnOperator{})}
		a := newValueAllocator(ctx, sid, store).(*allocator)
		defer a.close()
		err = a.updateMinValue(ctx, 1, "id", 5, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)

		pause.Store(true)
		waitCtx, cancelWait := context.WithCancel(ctx)
		defer cancelWait()
		done := make(chan error, 1)
		go func() { done <- a.updateMinValue(waitCtx, 1, "id", 5, nil) }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancelWait()
		close(release)
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		from, _, _, err := a.allocate(ctx, 2, "id", 1, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(10), from)
	})
}

func TestAllocateAfterReplacementDropsRow(t *testing.T) {
	ctrl := gomock.NewController(t)
	exec := mock_executor.NewMockSQLExecutor(ctrl)
	te := mock_executor.NewMockTxnExecutor(ctrl)
	exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error { return fn(te) })
	te.EXPECT().Txn().Return(&testTxnOperator{})
	te.EXPECT().Exec("select offset, step from mo_increment_columns where table_id = 42 and col_name = 'id' for update", gomock.Any()).Return(executor.Result{}, nil)
	_, _, _, err := (&sqlStore{exec: exec}).Allocate(WithAutoIncrementEpoch(t.Context(), 2, nil), 42, "id", 1, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
}

func TestAllocateChecksLockedCatalogEpoch(t *testing.T) {
	for _, tt := range []struct {
		name    string
		epoch   uint32
		missing bool
	}{
		{"stale", 0, false},
		{"missing table", 1, true},
		{"matching", 1, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			exec := mock_executor.NewMockSQLExecutor(ctrl)
			te := mock_executor.NewMockTxnExecutor(ctrl)
			op := &testTxnOperator{commitTS: timestamp.Timestamp{PhysicalTime: 7}}
			exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error { return fn(te) })
			te.EXPECT().Txn().Return(op)
			mp := mpool.MustNewZero()
			locked := te.EXPECT().Exec("select offset, step from mo_increment_columns where table_id = 42 and col_name = 'id' for update", gomock.Any()).DoAndReturn(
				func(string, executor.StatementOption) (executor.Result, error) {
					res := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
					res.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{49}))
					require.NoError(t, executor.AppendFixedRows(res, 1, []uint64{1}))
					return res.GetResult(), nil
				})
			checked := te.EXPECT().Exec("select extra_info from mo_tables where rel_id = 42", gomock.Any()).After(locked).DoAndReturn(
				func(string, executor.StatementOption) (executor.Result, error) {
					if tt.missing {
						return executor.Result{}, nil
					}
					res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
					res.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendBytesRows(res, 0, [][]byte{api.MustMarshalTblExtra(&api.SchemaExtra{AutoIncrEpoch: 1})}))
					return res.GetResult(), nil
				})
			match := tt.epoch == 1 && !tt.missing
			if match {
				te.EXPECT().Exec(gomock.Any(), gomock.Any()).After(checked).DoAndReturn(
					func(sql string, _ executor.StatementOption) (executor.Result, error) {
						require.Equal(t, "update mo_increment_columns set offset = 10049 where table_id = 42 and col_name = 'id' and offset = 49", strings.Join(strings.Fields(sql), " "))
						return executor.Result{AffectedRows: 1}, nil
					})
			}
			ctx := WithAutoIncrementEpoch(t.Context(), tt.epoch, nil)
			from, to, _, err := (&sqlStore{exec: exec}).Allocate(ctx, 42, "id", 10000, nil)
			if match {
				require.NoError(t, err)
				require.Equal(t, uint64(50), from)
				require.Equal(t, uint64(10050), to)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			}
			require.Zero(t, mp.CurrNB())
		})
	}
}

func expectIndependentGetColumns(exec *mock_executor.MockSQLExecutor, accountID uint32, result executor.Result) {
	exec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
			var err error
			if !strings.HasPrefix(sql, "select col_name, col_index, offset, step,") || opts.HasExistsTxn() {
				err = errors.New("expected an independent GetColumns transaction")
			} else if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				err = moerr.NewInvalidInput(ctx, "txn operation context deadline not set")
			} else if id, accountErr := defines.GetAccountId(ctx); accountErr != nil || id != accountID {
				err = errors.New("GetColumns lost the caller's account ID")
			}
			if err != nil {
				result.Close()
				return executor.Result{}, err
			}
			return result, nil
		})
}

func TestSQLStoreColdBuildGetColumnsDeadline(t *testing.T) {
	const accountID = 12
	ctx := defines.AttachAccountId(t.Context(), accountID)
	exec := mock_executor.NewMockSQLExecutor(gomock.NewController(t))
	// An empty result lets the cold build finish after the independent read.
	expectIndependentGetColumns(exec, accountID, executor.Result{})
	s := NewIncrService("", &sqlStore{exec: exec}, Config{})
	defer s.Close()

	_, err := s.GetLastAllocateTS(ctx, 42, 1, nil, "id")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
}

func TestColdReservationSurvivesCommitVisibilityError(t *testing.T) {
	t.Run("detached wait succeeds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { testReservationVisibility(t, false) })
	})
	t.Run("retry after detached wait fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { testReservationVisibility(t, true) })
	})
}

func testReservationVisibility(t *testing.T, failWait bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), 12), defaultAllocateTimeout+10*time.Second)
	defer cancel()
	commitTS := timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 1}
	ctrl := gomock.NewController(t)
	exec := mock_executor.NewMockSQLExecutor(ctrl)
	te := mock_executor.NewMockTxnExecutor(ctrl)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	cols := executor.NewMemResult([]types.Type{
		types.T_varchar.ToType(), types.T_int32.ToType(), types.T_uint64.ToType(), types.T_uint64.ToType(),
		types.T_bool.ToType(), types.T_varbinary.ToType(), types.T_varchar.ToType(),
	}, mp)
	cols.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(cols, 0, []string{"id"}))
	require.NoError(t, executor.AppendFixedRows(cols, 1, []int32{0}))
	require.NoError(t, executor.AppendFixedRows(cols, 2, []uint64{49}))
	require.NoError(t, executor.AppendFixedRows(cols, 3, []uint64{1}))
	require.NoError(t, executor.AppendFixedRows(cols, 4, []bool{false}))
	typ := types.T_int64.ToType()
	raw, err := typ.Marshal()
	require.NoError(t, err)
	require.NoError(t, executor.AppendBytesRows(cols, 5, [][]byte{raw}))
	require.NoError(t, executor.AppendStringRows(cols, 6, []string{"id"}))
	// The simulated three-minute allocation timeout spans several cleanup
	// ticks. There are no committed retirements in this workload.
	exec.EXPECT().Exec(gomock.Any(), firstRetirementPage, gomock.Any()).Return(executor.Result{}, nil).AnyTimes()
	expectIndependentGetColumns(exec, 12, cols.GetResult())
	locked, lockMP := newOffsetStepResult(t, [][]uint64{{49}}, [][]uint64{{1}})
	defer mpool.DeleteMPool(lockMP)
	epoch := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
	epoch.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendBytesRows(epoch, 0, [][]byte{api.MustMarshalTblExtra(&api.SchemaExtra{AutoIncrEpoch: 1})}))
	gomock.InOrder(
		te.EXPECT().Txn().Return(&testTxnOperator{}),
		te.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(locked, nil),
		te.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(epoch.GetResult(), nil),
		te.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(sql string, _ executor.StatementOption) (executor.Result, error) {
			if !strings.Contains(sql, "set offset = 10049") {
				return executor.Result{}, errors.New("unexpected allocation")
			}
			return executor.Result{AffectedRows: 1}, nil
		}),
	)
	committed := make(chan struct{})
	returnWaitError := make(chan struct{})
	exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
			if !opts.WaitCommittedLogApplied() || opts.HasExistsTxn() {
				return errors.New("expected an independent allocation with a visibility wait")
			}
			if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				return moerr.NewInvalidInput(ctx, "txn operation context deadline not set")
			}
			if err := fn(te); err != nil {
				return err
			}
			close(committed)
			// Advance to the allocator's deadline while publication remains blocked.
			<-ctx.Done()
			<-returnWaitError
			err := ctx.Err()
			if err != context.DeadlineExceeded {
				return errors.New("expected the allocation visibility wait to time out")
			}
			return &executor.CommitVisibilityError{CommitTS: commitTS, Err: err}
		})
	var waits atomic.Int32
	waitErr := errors.New("logtail temporarily unavailable")
	store := &sqlStore{exec: exec, waitLogtail: func(ctx context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
		if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil || !ts.Equal(commitTS) {
			return timestamp.Timestamp{}, errors.New("visibility retry needs a fresh deadline and the original commit timestamp")
		}
		if waits.Add(1) == 1 && failWait {
			return timestamp.Timestamp{}, waitErr
		}
		return ts, nil
	}}
	s := NewIncrService("", store, Config{CountPerAllocate: 10000}).(*service)
	defer s.Close()
	release := sync.OnceFunc(func() { close(returnWaitError) })
	defer release()
	leader, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := s.GetLastAllocateTS(leader, 0, 1, nil, "id")
		done <- err
	}()
	select {
	case <-committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waiter := waitForEpochPublication(t, ctx, s, "id")
	stop()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	release()
	if failWait {
		err := <-waiter
		require.ErrorIs(t, err, waitErr)
		var visibility *executor.CommitVisibilityError
		require.ErrorAs(t, err, &visibility)
		require.Equal(t, commitTS, visibility.CommitTS)
	} else {
		require.NoError(t, <-waiter)
	}
	require.Equal(t, int32(1), waits.Load())
	ts, err := s.GetLastAllocateTS(ctx, 0, 1, nil, "id")
	require.NoError(t, err)
	require.Equal(t, commitTS, ts)
	require.Equal(t, uint64(50), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
	require.Equal(t, uint64(51), reviewInsertID[int8](t, ctx, s, nil, 1, types.T_int8))
	if failWait {
		require.Equal(t, int32(2), waits.Load())
	} else {
		require.Equal(t, int32(1), waits.Load())
	}
	require.Zero(t, mp.CurrNB())
	require.Zero(t, lockMP.CurrNB())
}
