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
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
)

func TestDeleteWhenAccountNotExists(t *testing.T) {
	ctrl := gomock.NewController(t)
	exec := mock_executor.NewMockSQLExecutor(ctrl)
	ctx := defines.AttachAccountId(t.Context(), 12)
	exec.EXPECT().Exec(gomock.Any(), "select account_name from mo_catalog.mo_account where account_id = 12", gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ string, opts executor.Options) (executor.Result, error) {
			account, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, catalog.System_Account, account)
			require.False(t, opts.WaitCommittedLogApplied())
			return executor.Result{}, nil
		})
	store := &sqlStore{exec: exec}
	ts, err := store.Delete(ctx, 42, timestamp.Timestamp{})
	require.NoError(t, err)
	require.True(t, ts.IsEmpty())
}

func TestDeleteWhenAccountExists(t *testing.T) {
	for _, tc := range []struct {
		name      string
		affected  uint64
		commitTS  timestamp.Timestamp
		commitErr error
	}{
		{name: "deleted", affected: 1, commitTS: timestamp.Timestamp{PhysicalTime: 17}},
		{name: "no rows"},
		{name: "commit failed", affected: 1, commitErr: moerr.NewClientClosedNoCtx()},
		{name: "unknown outcome", affected: 1, commitErr: moerr.NewTxnUnknown(t.Context(), "delete")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			exec := mock_executor.NewMockSQLExecutor(ctrl)
			te := mock_executor.NewMockTxnExecutor(ctrl)
			expectDeleteSQL(t, exec, te, tc.affected, tc.commitTS, tc.commitErr)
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

// Exercise the actual cleanup loop and the cache lookup guard with an applied
// timestamp that stays behind the committed DELETE for the first attempt.
func TestLazyDeleteKeepsCacheGuardUntilApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		exec := mock_executor.NewMockSQLExecutor(ctrl)
		te := mock_executor.NewMockTxnExecutor(ctrl)
		commitTS := timestamp.Timestamp{PhysicalTime: 17}
		expectDeleteSQL(t, exec, te, 1, commitTS, nil)
		// Keep the visibility dependency inside this bubble. The production
		// timestamp waiter pools channels globally across tests and iterations.
		applied := make(chan struct{})
		waitStarted := make(chan timestamp.Timestamp, 2)
		store := &sqlStore{exec: exec, waitLogtail: func(ctx context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
			waitStarted <- ts
			select {
			case <-ctx.Done():
				return timestamp.Timestamp{}, ctx.Err()
			case <-applied:
				return commitTS, nil
			}
		}}
		s := &service{store: store}
		s.mu.destroyed = map[uint64]deleteCtx{42: {tableID: 42, accountID: 12}}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.destroyTables(ctx)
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

func expectDeleteSQL(t *testing.T, exec *mock_executor.MockSQLExecutor, te *mock_executor.MockTxnExecutor,
	affected uint64, commitTS timestamp.Timestamp, commitErr error) {
	t.Helper()
	op := &testTxnOperator{}
	te.EXPECT().Txn().Return(op)
	te.EXPECT().Exec("delete from mo_increment_columns where table_id = 42", gomock.Any()).
		Return(executor.Result{AffectedRows: affected}, nil)
	bat := &batch.Batch{}
	bat.SetRowCount(1)
	gomock.InOrder(
		exec.EXPECT().Exec(gomock.Any(), "select account_name from mo_catalog.mo_account where account_id = 12", gomock.Any()).
			Return(executor.Result{Batches: []*batch.Batch{bat}}, nil),
		exec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(12), account)
				require.False(t, opts.WaitCommittedLogApplied())
				if err := fn(te); err != nil {
					return err
				}
				op.commitTS = commitTS
				return commitErr
			}),
	)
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
	return txn.TxnMeta{}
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
			return executor.Result{}, nil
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
			return executor.Result{}, nil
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
					}, mp)
				memRes.NewBatchWithRowCount(2)
				require.NoError(t, executor.AppendStringRows(memRes, 0, []string{"id", catalog.FakePrimaryKeyColName}))
				require.NoError(t, executor.AppendFixedRows(memRes, 1, []int32{0, 1}))
				require.NoError(t, executor.AppendFixedRows(memRes, 2, []uint64{0, 0}))
				require.NoError(t, executor.AppendFixedRows(memRes, 3, []uint64{1, 1}))
				require.NoError(t, executor.AppendFixedRows(memRes, 4, []bool{fakePKHidden, fakePKHidden}))
				return memRes.GetResult(), nil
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
	require.Len(t, cols, 2)
	require.Equal(t, "id", cols[0].ColName)
	require.False(t, cols[0].isInternal)
	require.Equal(t, catalog.FakePrimaryKeyColName, cols[1].ColName)
	require.True(t, cols[1].isInternal)

	// no hidden fake primary key: a user-visible column named __mo_fake_pk_col
	// is NOT internal and must still surface (#29903 P2-1).
	cols = run(t, false)
	require.Len(t, cols, 2)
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
				}, mp)
			memRes.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(memRes, 0, []string{catalog.FakePrimaryKeyColName}))
			require.NoError(t, executor.AppendFixedRows(memRes, 1, []int32{1}))
			require.NoError(t, executor.AppendFixedRows(memRes, 2, []uint64{1}))
			require.NoError(t, executor.AppendFixedRows(memRes, 3, []uint64{1}))
			require.NoError(t, executor.AppendFixedRows(memRes, 4, []bool{true}))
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
	}, mp)
	cols.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(cols, 0, []string{"id"}))
	require.NoError(t, executor.AppendFixedRows(cols, 1, []int32{0}))
	require.NoError(t, executor.AppendFixedRows(cols, 2, []uint64{49}))
	require.NoError(t, executor.AppendFixedRows(cols, 3, []uint64{1}))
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
