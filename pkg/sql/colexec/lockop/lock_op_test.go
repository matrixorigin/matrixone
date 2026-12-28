// Copyright 2023 Matrix Origin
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

package lockop

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

var testFunc = func(
	proc *process.Process,
	rel engine.Relation,
	analyzer process.Analyzer,
	tableID uint64,
	eng engine.Engine,
	bat *batch.Batch,
	idx int32,
	partitionIdx int32,
	from, to timestamp.Timestamp) (bool, error) {
	return false, nil
}

var (
	sid = ""
)

func forceLockRetryMemoryPressure(t *testing.T, level lockRetryMemoryPressureLevel) {
	oldPressure := getLockRetryMemoryPressureLevel
	getLockRetryMemoryPressureLevel = func() lockRetryMemoryPressureLevel {
		return level
	}
	t.Cleanup(func() {
		getLockRetryMemoryPressureLevel = oldPressure
	})
}

func TestLockWaitTimeoutUsesCurrentSessionValue(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().TxnOptions().Return(txnpb.TxnOptions{
		LockWaitTimeout: int64(60 * time.Second),
	}).AnyTimes()

	proc := process.NewTopProcess(
		context.Background(),
		mpool.MustNewZero(),
		nil,
		txnOp,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil)
	proc.Base.IsFrontend = true
	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		require.Equal(t, "lock_wait_timeout", varName)
		require.True(t, isSystemVar)
		require.False(t, isGlobalVar)
		return int64(2), nil
	})
	require.Equal(t, 2*time.Second, lockWaitTimeout(proc, txnOp))

	proc.SetResolveVariableFunc(nil)
	proc.GetSessionInfo().LockWaitTimeout = 3
	require.Equal(t, 3*time.Second, lockWaitTimeout(proc, txnOp))

	proc.GetSessionInfo().LockWaitTimeout = 0
	require.Equal(t, 60*time.Second, lockWaitTimeout(proc, txnOp))

	proc.Base.IsFrontend = false
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return int64(2), nil
	})
	require.Equal(t, 60*time.Second, lockWaitTimeout(proc, txnOp),
		"background per-execution txn option must override the default resolver")
	proc.GetSessionInfo().LockWaitTimeout = 4
	require.Equal(t, 4*time.Second, lockWaitTimeout(proc, txnOp),
		"background process-level per-execution option must have highest priority")

	proc.GetSessionInfo().LockWaitTimeout = 0
	proc.GetSessionInfo().LockWaitTimeoutSet = true
	require.Equal(t, 2*time.Second, lockWaitTimeout(proc, txnOp),
		"clearing an existing transaction override must fall back to the resolver")
	proc.SetResolveVariableFunc(nil)
	require.Equal(t,
		time.Duration(defines.DefaultLockWaitTimeoutSeconds)*time.Second,
		lockWaitTimeout(proc, txnOp),
		"clearing without a resolver must use the rolling-upgrade-safe fallback, not the existing transaction timeout")
}

func TestLockOpHelpers(t *testing.T) {
	op := NewArgument()
	defer op.Release()

	require.Equal(t, opName, op.TypeName())

	var buf bytes.Buffer
	op.String(&buf)
	require.Equal(t, opName+": lock-op()", buf.String())

	parker := types.NewPacker()
	defer parker.Close()
	opts := DefaultLockOptions(parker).
		WithLockSharding(lock.Sharding_ByRow).
		WithLockGroup(7).
		WithLockMode(lock.LockMode_Shared).
		WithLockTable(true, true)
	require.Equal(t, lock.Sharding_ByRow, opts.sharding)
	require.Equal(t, uint32(7), opts.group)
	require.Equal(t, lock.LockMode_Shared, opts.mode)
	require.True(t, opts.lockTable)
	require.True(t, opts.changeDef)
}

func TestRefreshLockWaitOptionsUsesRemainingDeadline(t *testing.T) {
	options := lock.LockOptions{
		LockWaitDeadline: time.Now().Add(1500 * time.Millisecond).UnixNano(),
		LockWaitTimeout:  60,
	}

	refreshed, err := refreshLockWaitOptions(options)
	require.NoError(t, err)
	require.Greater(t, refreshed.LockWaitTimeout, int64(0))
	require.LessOrEqual(t, refreshed.LockWaitTimeout, int64(2))
	require.Equal(t, options.LockWaitDeadline, refreshed.LockWaitDeadline)
}

func TestRefreshLockWaitOptionsReturnsTimeoutAfterDeadline(t *testing.T) {
	options := lock.LockOptions{LockWaitDeadline: time.Now().Add(-time.Second).UnixNano()}

	_, err := refreshLockWaitOptions(options)
	require.ErrorIs(t, err, lockservice.ErrLockTimeout)
}

func TestLockWaitTimeoutIsNotRetryable(t *testing.T) {
	require.False(t, isRetryLockError(lockservice.ErrLockTimeout))
}

func TestLockOpTargetHelpers(t *testing.T) {
	op := NewArgument()
	defer op.Release()

	expr := plan2.MakePlan2Int32ConstExprWithType(1)
	op.AddLockTarget(11, &plan.ObjectRef{SchemaName: "db", ObjName: "t1"}, 0, types.T_int32.ToType(), -1, -1, expr, false)
	op.AddLockTargetWithMode(22, &plan.ObjectRef{SchemaName: "db", ObjName: "t2"}, lock.LockMode_Shared, 1, types.T_int64.ToType(), -1, -1, nil, true)

	require.Equal(t, []*plan.Expr{expr}, op.GetLockRowsExpressions())

	folded, err := op.RewriteLockRowsExpressions(func(e *plan.Expr) (*plan.Expr, bool, error) {
		return plan2.MakePlan2Int32ConstExprWithType(2), true, nil
	})
	require.NoError(t, err)
	require.True(t, folded)
	require.NotNil(t, op.targets[0].lockRows)
	require.NotNil(t, op.targets[1].objRef)

	folded, err = op.RewriteLockRowsExpressions(func(e *plan.Expr) (*plan.Expr, bool, error) {
		return e, false, nil
	})
	require.NoError(t, err)
	require.False(t, folded)

	dst := NewArgument()
	defer dst.Release()
	dst.CopyTargetsFrom(op)
	require.Equal(t, len(op.targets), len(dst.targets))
	require.Equal(t, op.targets[0].tableID, dst.targets[0].tableID)
	require.Equal(t, op.targets[1].objRef.ObjName, dst.targets[1].objRef.ObjName)

	pipelineTargets := op.CopyToPipelineTarget()
	require.Len(t, pipelineTargets, 2)
	require.Equal(t, uint64(11), pipelineTargets[0].TableId)
	require.Equal(t, uint64(22), pipelineTargets[1].TableId)

	op.MarkTableLock(0, true)
	require.True(t, op.targets[0].lockTable)
	require.True(t, op.targets[0].changeDef)
	require.Equal(t, lock.LockMode_Exclusive, op.targets[0].mode)

	op.MarkTableLock(1, false)
	require.True(t, op.targets[1].lockTable)
	require.False(t, op.targets[1].changeDef)
	require.Equal(t, lock.LockMode_Shared, op.targets[1].mode)
}

func TestAddLockTargetWithPartitionAndMode(t *testing.T) {
	op := NewArgument()
	defer op.Release()

	one := op.AddLockTargetWithPartitionAndMode(
		[]uint64{33},
		lock.LockMode_Shared,
		0,
		types.T_int32.ToType(),
		1,
		nil,
		true,
		2,
	)
	require.Len(t, one.targets, 1)
	require.Equal(t, uint64(33), one.targets[0].tableID)
	require.Equal(t, int32(-1), one.targets[0].partitionColumnIndexInBatch)

	many := op.AddLockTargetWithPartition(
		[]uint64{44, 55},
		0,
		types.T_int64.ToType(),
		1,
		nil,
		false,
		3,
	)
	require.Len(t, many.targets, 3)
	require.Equal(t, uint64(44), many.targets[1].tableID)
	require.Equal(t, uint64(55), many.targets[2].tableID)
	require.Equal(t, int32(3), many.targets[1].filterColIndexInBatch)
	require.NotNil(t, many.targets[1].filter)
}

func TestHasNewVersionInRange(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()
	proc := process.NewTopProcess(
		context.Background(),
		mpool.MustNewZero(),
		nil,
		txnOp,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	)
	analyzer := process.NewTempAnalyzer()
	bat := batch.New(nil)

	changed, err := hasNewVersionInRange(proc, rel, analyzer, 1, eng, nil, 0, -1, timestamp.Timestamp{}, timestamp.Timestamp{}, nil)
	require.NoError(t, err)
	require.False(t, changed)

	eng.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(2)).Return("", "", nil, assert.AnError)
	changed, err = hasNewVersionInRange(proc, nil, analyzer, 2, eng, bat, 0, -1, timestamp.Timestamp{}, timestamp.Timestamp{}, nil)
	require.Error(t, err)
	require.False(t, changed)

	eng.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(3)).Return("", "", rel, nil)
	rel.EXPECT().PrimaryKeysMayBeModified(gomock.Any(), gomock.Any(), gomock.Any(), bat, int32(0), int32(-1)).Return(true, nil)
	changed, err = hasNewVersionInRange(proc, nil, analyzer, 3, eng, bat, 0, -1, timestamp.Timestamp{}, timestamp.Timestamp{}, nil)
	require.NoError(t, err)
	require.True(t, changed)
}

func TestQueryPublicationPublisherSnapshotAfterPointLock(t *testing.T) {
	const account uint32 = 42
	const tableID = uint64(73)
	const serviceID = "query-publication-publisher-lock"
	snapshot := timestamp.Timestamp{PhysicalTime: 10, LogicalTime: 2}
	locked := snapshot.Next()
	applied := timestamp.Timestamp{PhysicalTime: 20}
	pkType := types.T_int32.ToType()
	runtime.RunTest(serviceID, func(runtime.Runtime) {
		for _, tc := range []struct {
			name         string
			result       lock.Result
			unmarked     bool
			badKey       bool
			twoKeys      bool
			missingBatch bool
			wait         bool
			applied      timestamp.Timestamp
			inspect      bool
			changed      bool
			missingTable bool
			wantError    uint16
		}{
			{name: "new lock detects post-snapshot registration", result: lock.Result{Timestamp: locked, NewLockAdd: true}, wait: true, applied: applied, inspect: true, changed: true, wantError: moerr.ErrTxnWWConflict},
			{name: "reentrant lock checks the key", result: lock.Result{Timestamp: locked}, wait: true, applied: applied, inspect: true, changed: true, wantError: moerr.ErrTxnWWConflict},
			{name: "waited registration changed the key", result: lock.Result{Timestamp: locked, HasConflict: true, HasPrevCommit: true}, wait: true, applied: applied, inspect: true, changed: true, wantError: moerr.ErrTxnWWConflict},
			{name: "unrelated account changed", result: lock.Result{Timestamp: locked, NewLockAdd: true}, wait: true, applied: applied, inspect: true},
			{name: "waited shared lock holder committed without changing key", result: lock.Result{Timestamp: locked, HasConflict: true, HasPrevCommit: true}, wait: true, applied: applied, inspect: true},
			{name: "waiter with no reported commit still checks", result: lock.Result{Timestamp: locked, HasConflict: true}, wait: true, applied: applied, inspect: true, changed: true, wantError: moerr.ErrTxnWWConflict},
			{name: "snapshot already includes watermark", result: lock.Result{Timestamp: snapshot, NewLockAdd: true}},
			{name: "missing lock watermark", result: lock.Result{NewLockAdd: true}, wantError: moerr.ErrTxnWWConflict},
			{name: "missing applied frontier", result: lock.Result{Timestamp: locked, NewLockAdd: true}, wait: true, wantError: moerr.ErrTxnWWConflict},
			{name: "applied frontier below lock watermark", result: lock.Result{Timestamp: locked, NewLockAdd: true}, wait: true, applied: locked, wantError: moerr.ErrTxnWWConflict},
			{name: "missing account relation", result: lock.Result{Timestamp: locked, NewLockAdd: true}, wait: true, applied: applied, inspect: true, missingTable: true, wantError: moerr.ErrInternal},
			{name: "invalid key", badKey: true, wantError: moerr.ErrInternal},
			{name: "duplicate rows cannot enter exact lock batching", twoKeys: true, wantError: moerr.ErrInternal},
			{name: "missing batch", missingBatch: true, wantError: moerr.ErrInternal},
			{name: "ordinary SI locking read still returns conflict", result: lock.Result{Timestamp: locked, HasConflict: true, HasPrevCommit: true}, unmarked: true, wantError: moerr.ErrTxnWWConflict},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				lockSvc := mock_lock.NewMockLockService(ctrl)
				txnOp := mock_frontend.NewMockTxnOperator(ctrl)
				txnClient := mock_frontend.NewMockTxnClient(ctrl)
				eng := mock_frontend.NewMockEngine(ctrl)
				rel := mock_frontend.NewMockRelation(ctrl)
				mp := mpool.MustNewZero()
				ctx := defines.WithExactCatalogRows(t.Context())
				if !tc.unmarked {
					ctx = defines.WithQueryPublicationSourcePublisher(ctx, account)
				}
				lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: serviceID, MaxLockRowCount: 1024}).AnyTimes()
				proc := process.NewTopProcess(ctx, mp, txnClient, txnOp, nil, lockSvc, nil, nil, nil, nil, nil)
				key := int32(account)
				if tc.badKey {
					key++
				}
				var bat *batch.Batch
				if !tc.missingBatch {
					bat = batch.NewWithSize(1)
					keys := []int32{key}
					if tc.twoKeys {
						keys = append(keys, key)
					}
					bat.Vecs[0] = testutil.MakeInt32Vector(keys, nil, mp)
					bat.SetRowCount(len(keys))
					defer bat.Clean(mp)
				}

				txnID := []byte("ddl")
				txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{
					ID: txnID, Mode: txnpb.TxnMode_Pessimistic, Isolation: txnpb.TxnIsolation_SI,
					SnapshotTS: snapshot, LockService: serviceID,
				}).AnyTimes()
				packer := types.NewPacker()
				defer packer.Close()
				packer.EncodeInt32(key)
				rows := [][]byte{bytes.Clone(packer.Bytes())}
				options := lock.LockOptions{
					Mode: lock.LockMode_Shared, Granularity: lock.Granularity_Row, SnapShotTs: snapshot,
				}.WithExactRows()
				var addLock *gomock.Call
				if !tc.badKey && !tc.missingBatch && !tc.twoKeys {
					txnOp.EXPECT().NextSequence().Return(uint64(1))
					txnOp.EXPECT().CreateTS().Return(snapshot)
					txnOp.EXPECT().TxnOptions().Return(txnpb.TxnOptions{}).AnyTimes()
					lockSvc.EXPECT().GetServiceID().Return(serviceID)
					txnOp.EXPECT().AddWaitLock(tableID, rows, options).Return(uint64(1))
					txnOp.EXPECT().RemoveWaitLock(uint64(1))
					acquire := lockSvc.EXPECT().Lock(gomock.Any(), tableID, rows, txnID, options).Return(tc.result, nil)
					addLock = txnOp.EXPECT().AddLockTable(tc.result.LockedOn).Return(nil).After(acquire)
				}
				if tc.wait {
					wait := txnClient.EXPECT().WaitLogTailAppliedAt(gomock.Any(), locked).Return(tc.applied, nil).After(addLock)
					if tc.inspect {
						lookup := eng.EXPECT().GetRelationById(gomock.Any(), txnOp, tableID).After(wait)
						if tc.missingTable {
							lookup.Return("", "", nil, nil)
						} else {
							lookup.Return(catalog.MO_CATALOG, catalog.MOAccountTable, rel, nil)
							start := types.TimestampToTS(snapshot.Next())
							end := types.TimestampToTS(locked)
							rel.EXPECT().PrimaryKeysMayBeModified(gomock.Any(), start, end, bat, int32(0), int32(-1)).
								Return(tc.changed, nil).After(lookup)
						}
					}
				}

				opts := DefaultLockOptions(packer).WithLockMode(lock.LockMode_Shared)
				opts.requireExactRows = true
				opts.maxCountPerLock = 1
				acquired, defChanged, refresh, err := doLock(ctx, eng, process.NewTempAnalyzer(), nil, tableID, proc, bat, 0, pkType, -1, opts)
				if tc.wantError == 0 {
					require.NoError(t, err)
					require.True(t, acquired)
				} else {
					require.True(t, moerr.IsMoErrCode(err, tc.wantError), "%v", err)
					require.False(t, acquired)
				}
				require.False(t, defChanged)
				require.True(t, refresh.IsEmpty())
			})
		}
	})
}

func TestExactCatalogRowsRejectLockUpgrade(t *testing.T) {
	service := mock_lock.NewMockLockService(gomock.NewController(t))
	// Both calls belong to the same marked statement. Only the account data
	// target inherits the exact-row requirement when the operator is built.
	ctx := defines.WithExactCatalogRows(t.Context())
	rows, txnID := [][]byte{{1}, {3}}, []byte("txn")
	rowOpts := lock.LockOptions{Granularity: lock.Granularity_Row, Mode: lock.LockMode_Shared}
	pk := types.T_int32.ToType()
	service.EXPECT().Lock(ctx, uint64(17), rows, txnID, rowOpts).Return(lock.Result{}, moerr.NewLockNeedUpgradeNoCtx())
	_, err := LockWithMayUpgrade(ctx, service, 17, rows, txnID, rowOpts, nil, nil, LockOptions{requireExactRows: true}, pk)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade))

	packer := types.NewPacker()
	defer packer.Close()
	rangeOpts := rowOpts
	rangeOpts.Granularity = lock.Granularity_Range
	gomock.InOrder(
		service.EXPECT().Lock(ctx, uint64(2), rows, txnID, rowOpts).Return(lock.Result{}, moerr.NewLockNeedUpgradeNoCtx()),
		service.EXPECT().Lock(ctx, uint64(2), gomock.Any(), txnID, rangeOpts).Return(lock.Result{}, nil),
	)
	_, err = LockWithMayUpgrade(ctx, service, 2, rows, txnID, rowOpts, GetFetchRowsFunc(pk), nil, DefaultLockOptions(packer), pk)
	require.NoError(t, err)
}

func TestLockWithRetryReturnsBackendErrorWhenDeadlineExceededStopsBoundedRetry(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	lockSvc.EXPECT().
		Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		Return(lock.Result{}, moerr.NewBackendCannotConnectNoCtx("retryable")).
		Times(1)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect))
	require.Less(t, time.Since(start), 200*time.Millisecond)
}

func TestLockWithRetryReturnsBackendErrorWhenCanceledContextStopsBoundedRetry(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	lockSvc.EXPECT().
		Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		Return(lock.Result{}, moerr.NewBackendCannotConnectNoCtx("retryable")).
		Times(1)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect))
	require.Less(t, time.Since(start), 200*time.Millisecond)
}

func TestLockWithRetryReturnsBackendErrorWhenContextCanceledDuringRetryWait(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lockSvc.EXPECT().
		Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		DoAndReturn(func(context.Context, uint64, [][]byte, []byte, lock.LockOptions) (lock.Result, error) {
			time.AfterFunc(20*time.Millisecond, cancel)
			return lock.Result{}, moerr.NewBackendCannotConnectNoCtx("retryable")
		}).
		Times(1)
	txnOp.EXPECT().HasLockTable(uint64(1)).Return(false).Times(1)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect))
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

type retryContextMatcher struct{ parent context.Context }

func (m retryContextMatcher) Matches(x any) bool {
	ctx, ok := x.(context.Context)
	if !ok || ctx.Done() != m.parent.Done() || ctx.Err() != m.parent.Err() {
		return false
	}
	want, wantOK := m.parent.Deadline()
	got, gotOK := ctx.Deadline()
	_, hasBudget := morpc.BackendWaitDeadline(ctx)
	return wantOK == gotOK && (!wantOK || want.Equal(got)) && hasBudget
}

func (retryContextMatcher) String() string { return "caller context with backend retry budget" }

func TestLockWithRetryBoundsInFlightBackendRetry(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()
	oldWait, oldBudget := defaultWaitTimeOnRetryLock, defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock, defaultMaxWaitTimeOnRetryBackendLock = time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { defaultWaitTimeOnRetryLock, defaultMaxWaitTimeOnRetryBackendLock = oldWait, oldBudget })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	backendErr := moerr.NewBackendCannotConnectNoCtx("retryable")
	gomock.InOrder(
		lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, backendErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			DoAndReturn(func(attempt context.Context, _ uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
				deadline, ok := morpc.BackendWaitDeadline(attempt)
				if !ok {
					<-attempt.Done()
					return lock.Result{}, attempt.Err()
				}
				timer := time.NewTimer(time.Until(deadline))
				defer timer.Stop()
				select {
				case <-timer.C:
					return lock.Result{}, backendErr
				case <-attempt.Done():
					return lock.Result{}, attempt.Err()
				}
			}),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
	)
	start := time.Now()
	_, err := lockWithRetry(ctx, lockSvc, 1, nil, []byte("txn1"), lock.LockOptions{}, txnOp,
		nil, nil, LockOptions{}, types.Type{})
	require.ErrorIs(t, err, backendErr)
	require.Less(t, time.Since(start), 500*time.Millisecond)
}

func TestLockWithRetryDoesNotShortenHealthyLockWait(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()
	oldWait, oldBudget := defaultWaitTimeOnRetryLock, defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock, defaultMaxWaitTimeOnRetryBackendLock = time.Millisecond, 40*time.Millisecond
	t.Cleanup(func() { defaultWaitTimeOnRetryLock, defaultMaxWaitTimeOnRetryBackendLock = oldWait, oldBudget })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	want := lock.Result{HasConflict: true}
	gomock.InOrder(
		lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewBackendCannotConnectNoCtx("retryable")),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			DoAndReturn(func(attempt context.Context, _ uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
				time.Sleep(80 * time.Millisecond)
				return want, attempt.Err()
			}),
	)
	got, err := lockWithRetry(ctx, lockSvc, 1, nil, []byte("txn1"), lock.LockOptions{}, txnOp,
		nil, nil, LockOptions{}, types.Type{})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestLockWithRetryStopsWhenBackendRetryBudgetExceeded(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	budget := 10 * time.Millisecond
	oldWait := defaultWaitTimeOnRetryLock
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = budget
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	ctx := context.Background()
	expectedErr := moerr.NewBackendCannotConnectNoCtx("retryable")

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	elapsed := time.Since(start)
	require.ErrorIs(t, err, expectedErr)
	require.GreaterOrEqual(t, elapsed, budget)
	require.Less(t, elapsed, 100*time.Millisecond)
}

func TestLockWithRetryDoesNotResetBackendRetryBudgetAfterBindChange(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	oldWait := defaultWaitTimeOnRetryLock
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = 10 * time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	ctx := context.Background()
	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewBackendCannotConnectNoCtx("retryable")),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewLockTableBindChangedNoCtx()),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
	require.Less(t, time.Since(start), oldWait)
}

func TestLockWithRetryStopsWhenRollingRestartRetryBudgetExceeded(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	oldWait := defaultWaitTimeOnRetryLock
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = 10 * time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	ctx := context.Background()
	expectedErr := moerr.NewRetryForCNRollingRestart()

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.ErrorIs(t, err, expectedErr)
	require.Less(t, time.Since(start), oldWait)
}

func TestLockWithRetryDoesNotRetryBackendErrorWhenLockTableAlreadyHeld(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	oldWait := defaultWaitTimeOnRetryLock
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = 10 * time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	ctx := context.Background()
	expectedErr := moerr.NewBackendCannotConnectNoCtx("retryable")

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(true),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.ErrorIs(t, err, expectedErr)
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

func TestLockWithRetryStopsForFencedTxnWithoutConfirmedLock(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ctx := context.Background()
	expectedErr := moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	lockSvc.EXPECT().
		Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		Return(lock.Result{}, expectedErr).Times(1)

	_, err := lockWithRetry(ctx, lockSvc, 1, nil, []byte("txn1"), lock.LockOptions{},
		txnOp, nil, nil, LockOptions{}, types.Type{})
	require.Same(t, expectedErr, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
}

func TestLockWithRetryRetriesBindChangedInExplicitUserTxnBeforeLockHeld(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	oldWait := defaultWaitTimeOnRetryLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
	}()

	ctx := context.Background()
	expected := lock.Result{HasConflict: true}

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewLockTableBindChangedNoCtx()),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(expected, nil),
	)

	result, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestLockWithRetryRetriesBindChangedInBeginTxnBeforeLockHeld(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	oldWait := defaultWaitTimeOnRetryLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
	}()

	ctx := context.Background()
	expected := lock.Result{HasConflict: true}

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewLockTableBindChangedNoCtx()),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(expected, nil),
	)

	result, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestLockWithRetryRetriesBindChangedInAutocommitTxn(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	oldWait := defaultWaitTimeOnRetryLock
	defaultWaitTimeOnRetryLock = time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
	}()

	ctx := context.Background()
	expected := lock.Result{HasConflict: true}

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewLockTableBindChangedNoCtx()),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(expected, nil),
	)

	result, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestLockWithRetryPreservesUnresolvedBindChange(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	previousWait := defaultWaitTimeOnRetryLock
	defaultWaitTimeOnRetryLock = time.Millisecond
	defer func() { defaultWaitTimeOnRetryLock = previousWait }()

	var reply lock.Response
	reply.WrapError(moerr.CauseGetLockTableBind)
	lookupTimeout := reply.UnwrapError()
	require.Same(t, lookupTimeout, getLockRetryExitError(t.Context(), lookupTimeout, nil, lock.LockOptions{}))
	reply.WrapError(context.DeadlineExceeded)
	unrelatedRPCTimeout := reply.UnwrapError()

	for _, test := range []struct {
		name            string
		retryError      error
		cancelStatement bool
		wantBindChange  bool
	}{
		{"statement canceled", context.Canceled, true, true},
		{"forwarded binding lookup deadline", lookupTimeout, false, true},
		{"unrelated deadline", context.DeadlineExceeded, false, false},
		{"unrelated forwarded deadline", unrelatedRPCTimeout, false, false},
		{"row lock timeout", lockservice.ErrLockTimeout, false, false},
		{"coordinator saturated", moerr.NewForwardBindBusy(t.Context()), false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			lockSvc := mock_lock.NewMockLockService(ctrl)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			txnID := []byte("txn1")
			busy := moerr.IsMoErrCode(test.retryError, moerr.ErrForwardBindBusy)
			if busy {
				txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: txnID})
			}
			bindChanged := moerr.NewLockTableBindChangedNoCtx()
			gomock.InOrder(
				lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), txnID, lock.LockOptions{}).
					Return(lock.Result{}, bindChanged),
				txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
				lockSvc.EXPECT().Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), txnID, lock.LockOptions{}).
					DoAndReturn(func(context.Context, uint64, [][]byte, []byte, lock.LockOptions) (lock.Result, error) {
						if test.cancelStatement {
							cancel()
						}
						if busy {
							// Stop retrying under critical pressure while the statement is live.
							forceLockRetryMemoryPressure(t, lockRetryMemoryPressureCritical)
						}
						return lock.Result{}, test.retryError
					}),
			)

			_, err := lockWithRetry(ctx, lockSvc, 1, nil, txnID, lock.LockOptions{},
				txnOp, nil, nil, LockOptions{}, types.Type{})
			if test.wantBindChange {
				require.Same(t, bindChanged, err)
			} else {
				require.Equal(t, test.retryError, err)
			}
		})
	}
}

func TestLockWithRetryDoesNotRetryBindChangedWhenLockTableAlreadyHeld(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	oldWait := defaultWaitTimeOnRetryLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
	}()

	ctx := context.Background()
	expectedErr := moerr.NewLockTableBindChangedNoCtx()

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(true),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

func TestLockWithRetryStopsWhenBindChangedRetryBudgetExceeded(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	budget := 10 * time.Millisecond
	oldWait := defaultWaitTimeOnRetryLock
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = budget
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	ctx := context.Background()
	expectedErr := moerr.NewLockTableBindChangedNoCtx()

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	elapsed := time.Since(start)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
	require.GreaterOrEqual(t, elapsed, budget)
	require.Less(t, elapsed, 100*time.Millisecond)
}

func TestLockRetryBacksOffUnderHighMemoryPressure(t *testing.T) {
	oldPressure := getLockRetryMemoryPressureLevel
	oldBackoff := lockRetryMemoryBackoff
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defer func() {
		getLockRetryMemoryPressureLevel = oldPressure
		lockRetryMemoryBackoff = oldBackoff
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	getLockRetryMemoryPressureLevel = func() lockRetryMemoryPressureLevel {
		return lockRetryMemoryPressureHigh
	}
	lockRetryMemoryBackoff = 25 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = time.Second

	state := lockRetryState{}
	wait, ok := getRetryWaitDuration(moerr.NewLockTableBindChangedNoCtx(), &state)
	require.True(t, ok)
	require.Equal(t, lockRetryMemoryBackoff, wait)
	require.Equal(t, lockRetryMemoryPressureHigh, state.pressure)
}

func TestLockRetryHighMemoryUsesBoundedQueue(t *testing.T) {
	oldSlots := lockRetryHighMemorySlots
	defer func() {
		lockRetryHighMemorySlots = oldSlots
	}()

	lockRetryHighMemorySlots = make(chan struct{}, 1)
	lockRetryHighMemorySlots <- struct{}{}
	go func() {
		time.Sleep(20 * time.Millisecond)
		<-lockRetryHighMemorySlots
	}()

	state := lockRetryState{
		backendRetryDeadline: time.Now().Add(time.Second),
		pressure:             lockRetryMemoryPressureHigh,
	}
	start := time.Now()
	require.True(t, waitToRetryLock(context.Background(), time.Millisecond, &state))
	require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)
}

func TestLockRetryHighMemoryQueueHonorsBackendRetryDeadline(t *testing.T) {
	oldSlots := lockRetryHighMemorySlots
	defer func() {
		lockRetryHighMemorySlots = oldSlots
	}()

	lockRetryHighMemorySlots = make(chan struct{}, 1)
	lockRetryHighMemorySlots <- struct{}{}

	state := lockRetryState{
		backendRetryDeadline: time.Now().Add(20 * time.Millisecond),
		pressure:             lockRetryMemoryPressureHigh,
	}
	start := time.Now()
	require.False(t, waitToRetryLock(context.Background(), time.Second, &state))
	require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)
	require.Less(t, time.Since(start), 100*time.Millisecond)
}

func TestLockRetryStopsUnderCriticalMemoryPressure(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureCritical)
	state := lockRetryState{}
	_, ok := getRetryWaitDuration(moerr.NewLockTableBindChangedNoCtx(), &state)
	require.False(t, ok)
	require.Equal(t, lockRetryMemoryPressureCritical, state.pressure)
	state.backendRetryDeadline = time.Now().Add(-time.Second)
	_, ok = getRetryWaitDuration(lockservice.ErrLockTableOwnerChanged, &state)
	require.False(t, ok)
	require.Equal(t, lockRetryMemoryPressureNormal, state.pressure)
}

func TestForwardedOwnerChangeUnderCriticalPressure(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureCritical)
	runtime.RunTest("", func(runtime.Runtime) {
		lockservice.RunLockServicesForTest(zap.WarnLevel, []string{"owner", "peer", "mirror"}, 10*time.Second, func(_ lockservice.LockTableAllocator, services []lockservice.LockService) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			owner, peer, mirror := services[0], services[1], services[2]
			const fresh, stale = uint64(43), uint64(44)
			tables := []uint64{fresh, stale}
			rows := [][]byte{{1}}
			opts := lock.LockOptions{Mode: lock.LockMode_Exclusive, Granularity: lock.Granularity_Row}
			for _, table := range tables {
				for _, svc := range services {
					id := []byte(svc.GetServiceID())
					result, err := svc.Lock(ctx, table, rows, id, opts)
					require.NoError(t, err)
					require.Equal(t, owner.GetServiceID(), result.LockedOn.ServiceID)
					require.NoError(t, svc.Unlock(ctx, id, timestamp.Timestamp{}))
				}
			}
			control, err := lockservice.NewClient("", morpc.Config{})
			require.NoError(t, err)
			defer control.Close()
			resp, err := control.Send(ctx, &lock.Request{Method: lock.Method_SetRestartService, SetRestartService: lock.SetRestartServiceRequest{ServiceID: "owner"}})
			require.NoError(t, err)
			reuse.Free(resp, nil)
			require.Eventually(t, func() bool {
				resp, err := control.Send(ctx, &lock.Request{Method: lock.Method_CanRestartService, CanRestartService: lock.CanRestartServiceRequest{ServiceID: "owner"}})
				if err != nil {
					return false
				}
				defer reuse.Free(resp, nil)
				return resp.CanRestartService.OK
			}, 5*time.Second, 20*time.Millisecond)
			// Exercise both discovery orders through the SQL retry gate.
			for _, table := range tables {
				t.Run(fmt.Sprintf("coordinatorFresh=%t", table == fresh), func(t *testing.T) {
					opts := opts
					id := []byte(t.Name())
					if table == fresh {
						_, err := peer.Lock(ctx, table, rows, []byte("refresh"), opts)
						require.ErrorIs(t, err, lockservice.ErrLockTableOwnerChanged)
						require.NoError(t, peer.Unlock(ctx, []byte("refresh"), timestamp.Timestamp{}))
					}
					opts.ForwardTo = peer.GetServiceID()
					txn := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
					txn.EXPECT().HasLockTable(table).Return(false)
					txn.EXPECT().Txn().Return(txnpb.TxnMeta{ID: id}).AnyTimes()
					result, err := lockWithRetry(ctx, mirror, table, rows, id, opts, txn, nil, nil, LockOptions{}, types.Type{})
					require.NoError(t, err)
					require.Equal(t, peer.GetServiceID(), result.LockedOn.ServiceID)
					holder, held, err := peer.GetLockHolder(ctx, table, rows[0], opts)
					require.NoError(t, err)
					require.True(t, held)
					require.Equal(t, id, holder.TxnID)
					require.NoError(t, peer.Unlock(ctx, id, timestamp.Timestamp{}))
					_, held, err = peer.GetLockHolder(ctx, table, rows[0], opts)
					require.NoError(t, err)
					require.False(t, held)
				})
			}
		}, func(cfg *lockservice.Config) { cfg.KeepRemoteLockDuration.Duration = time.Minute })
	})
}

func TestOwnerChangeRetriesOnlyOnceUnderCriticalPressure(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureCritical)
	ctrl := gomock.NewController(t)
	svc := mock_lock.NewMockLockService(ctrl)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	ctx, id := t.Context(), []byte("rebound")
	rebound := lockservice.ErrLockTableOwnerChanged
	gomock.InOrder(
		svc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), id, lock.LockOptions{}).Return(lock.Result{}, rebound),
		txn.EXPECT().HasLockTable(uint64(1)).Return(false),
		svc.EXPECT().Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), id, lock.LockOptions{}).Return(lock.Result{}, rebound),
		txn.EXPECT().HasLockTable(uint64(1)).Return(false),
		txn.EXPECT().Txn().Return(txnpb.TxnMeta{ID: id}),
	)
	_, err := lockWithRetry(ctx, svc, 1, nil, id, lock.LockOptions{}, txn, nil, nil, LockOptions{}, types.Type{})
	require.ErrorIs(t, err, rebound)
}

func TestLockWithRetryFailsFastWhenBackendRetryBudgetDisabled(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn1")}).AnyTimes()

	oldWait := defaultWaitTimeOnRetryLock
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defaultWaitTimeOnRetryLock = 50 * time.Millisecond
	defaultMaxWaitTimeOnRetryBackendLock = 0
	defer func() {
		defaultWaitTimeOnRetryLock = oldWait
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	ctx := context.Background()
	expectedErr := moerr.NewBackendCannotConnectNoCtx("retryable")

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expectedErr),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
	)

	start := time.Now()
	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.ErrorIs(t, err, expectedErr)
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

func TestLockWithRetryRetriesInsideLoopAndReturnsSecondResult(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	ctx := context.Background()
	expected := lock.Result{HasConflict: true}

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewBackendCannotConnectNoCtx("retryable")),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(expected, nil),
	)

	start := time.Now()
	result, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
	require.GreaterOrEqual(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

func TestLockWithRetryRetriesBusyForwardBindingWithTableAlreadyHeld(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	// The transaction snapshot on the mirror already includes this table.
	// A busy resolver has not consulted or invalidated that binding.
	txnOp.EXPECT().HasLockTable(uint64(1)).Return(true).AnyTimes()
	ctx := context.Background()
	expected := lock.Result{HasConflict: true}
	options := lock.LockOptions{ForwardTo: "coordinator"}

	gomock.InOrder(
		lockSvc.EXPECT().
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), options).
			Return(lock.Result{}, moerr.NewForwardBindBusy(ctx)),
		lockSvc.EXPECT().
			Lock(retryContextMatcher{ctx}, uint64(1), gomock.Nil(), []byte("txn1"), options).
			Return(expected, nil),
	)

	result, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		options,
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestLockWithRetryKeepsSuccessfulResultAfterContextCanceled(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lockSvc.EXPECT().
		Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		DoAndReturn(func(context.Context, uint64, [][]byte, []byte, lock.LockOptions) (lock.Result, error) {
			cancel()
			return lock.Result{}, nil
		}).
		Times(1)

	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.NoError(t, err)
}

func TestLockWithRetryKeepsNonRetryableErrorAfterContextCanceled(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	expectedErr := moerr.NewInternalErrorNoCtx("boom")

	lockSvc.EXPECT().
		Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		DoAndReturn(func(context.Context, uint64, [][]byte, []byte, lock.LockOptions) (lock.Result, error) {
			cancel()
			return lock.Result{}, expectedErr
		}).
		Times(1)

	_, err := lockWithRetry(
		ctx,
		lockSvc,
		1,
		nil,
		[]byte("txn1"),
		lock.LockOptions{},
		txnOp,
		nil,
		nil,
		LockOptions{},
		types.Type{},
	)
	require.ErrorIs(t, err, expectedErr)
}

func TestCallLockOpWithNoConflict(t *testing.T) {
	runLockNonBlockingOpTest(
		t,
		[]uint64{1},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc
			result, err := vm.Exec(arg, proc)
			require.NoError(t, err)

			vec := result.Batch.GetVector(1)
			values := vector.MustFixedColWithTypeCheck[types.TS](vec)
			assert.Equal(t, 3, len(values))
			for _, v := range values {
				assert.Equal(t, types.TS{}, v)
			}
		},
		client.WithEnableRefreshExpression(),
	)
}

func TestCallLockOpLocksTableAtEOFWhenNoRowsProduced(t *testing.T) {
	tableID := uint64(10)
	runLockOpTest(
		t,
		func(proc *process.Process) {
			pkType := types.New(types.T_int32, 0, 0)
			arg := NewArgumentByEngine(nil)
			arg.OperatorBase.OperatorInfo = vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			}
			arg.AddLockTargetWithMode(
				tableID, nil, lock.LockMode_Shared, 0, pkType, -1, -1, nil, true)
			arg.MarkTableLock(0, false)
			resetChildren(arg, nil)
			defer arg.Free(proc, false, nil)

			require.NoError(t, arg.Prepare(proc))
			_, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.True(t, proc.GetTxnOperator().HasLockTable(tableID))

			sharedTxn, err := proc.Base.TxnClient.New(proc.Ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer func() { require.NoError(t, sharedTxn.Rollback(proc.Ctx)) }()
			sharedProc := process.NewTopProcess(proc.Ctx, mpool.MustNewZero(), proc.Base.TxnClient,
				sharedTxn, nil, proc.GetLockService(), nil, nil, nil, nil, nil)
			require.NoError(t, LockTableWithMode(
				nil, sharedProc, tableID, pkType, lock.LockMode_Shared, false))
			require.NoError(t, LockTable(nil, proc, tableID+1, pkType, false))
			require.True(t, proc.GetTxnOperator().HasLockTable(tableID+1))
		},
	)
}

func TestCallLockOpWithConflict(t *testing.T) {
	tableID := uint64(10)
	runLockNonBlockingOpTest(
		t,
		[]uint64{tableID},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			arg.ctr.parker.Reset()
			arg.ctr.parker.EncodeInt32(0)
			conflictRow := arg.ctr.parker.Bytes()
			_, err := proc.GetLockService().Lock(
				proc.Ctx,
				tableID,
				[][]byte{conflictRow},
				[]byte("txn01"),
				lock.LockOptions{})
			require.NoError(t, err)

			c := make(chan struct{})
			go func() {
				defer close(c)
				result, err := vm.Exec(arg, proc)
				require.NoError(t, err)

				vec := result.Batch.GetVector(1)
				values := vector.MustFixedColWithTypeCheck[types.TS](vec)
				assert.Equal(t, 3, len(values))
				for _, v := range values {
					assert.Equal(t, types.BuildTS(math.MaxInt64, 1), v)
				}
			}()
			require.NoError(t, lockservice.WaitWaiters(proc.GetLockService(), 0, tableID, conflictRow, 1))
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, []byte("txn01"), timestamp.Timestamp{PhysicalTime: math.MaxInt64}))
			<-c
		},
		client.WithEnableRefreshExpression(),
	)
}

func TestCallLockOpWithConflictWithRefreshNotEnabled(t *testing.T) {
	tableID := uint64(10)
	runLockNonBlockingOpTest(
		t,
		[]uint64{tableID},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			arg.ctr.parker.Reset()
			arg.ctr.parker.EncodeInt32(0)
			conflictRow := arg.ctr.parker.Bytes()
			_, err := proc.GetLockService().Lock(
				proc.Ctx,
				tableID,
				[][]byte{conflictRow},
				[]byte("txn01"),
				lock.LockOptions{})
			require.NoError(t, err)

			c := make(chan struct{})
			go func() {
				defer close(c)
				arg2 := &LockOp{
					OperatorBase: vm.OperatorBase{
						OperatorInfo: vm.OperatorInfo{
							Idx:     1,
							IsFirst: false,
							IsLast:  false,
						},
					},
				}
				arg2.ctr.retryError = nil
				arg2.targets = arg.targets
				arg2.Prepare(proc)
				arg2.ctr.hasNewVersionInRange = testFunc
				child := arg.GetChildren(0).(*colexec.MockOperator)
				resetChildren(arg2, child.GetBatchs()[0])
				defer arg2.ctr.parker.Close()

				_, err = vm.Exec(arg2, proc)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), err)

				resetChildren(arg2, nil)
				_, err = vm.Exec(arg2, proc)
				require.Error(t, err)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
			}()
			require.NoError(t, lockservice.WaitWaiters(proc.GetLockService(), 0, tableID, conflictRow, 1))
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, []byte("txn01"), timestamp.Timestamp{PhysicalTime: math.MaxInt64}))
			<-c
		},
	)
}

func TestCallLockOpWithHasPrevCommit(t *testing.T) {
	tableID := uint64(10)
	runLockNonBlockingOpTest(
		t,
		[]uint64{tableID},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			arg.ctr.parker.Reset()
			arg.ctr.parker.EncodeInt32(0)
			conflictRow := arg.ctr.parker.Bytes()

			// txn01 commit
			_, err := proc.GetLockService().Lock(
				proc.Ctx,
				tableID,
				[][]byte{conflictRow},
				[]byte("txn01"),
				lock.LockOptions{})
			require.NoError(t, err)
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, []byte("txn01"), timestamp.Timestamp{PhysicalTime: math.MaxInt64}))

			// txn02 abort
			_, err = proc.GetLockService().Lock(
				proc.Ctx,
				tableID,
				[][]byte{conflictRow},
				[]byte("txn02"),
				lock.LockOptions{})
			require.NoError(t, err)

			c := make(chan struct{})
			go func() {
				defer close(c)
				arg2 := &LockOp{
					OperatorBase: vm.OperatorBase{
						OperatorInfo: vm.OperatorInfo{
							Idx:     1,
							IsFirst: false,
							IsLast:  false,
						},
					},
				}
				arg2.ctr.retryError = nil
				arg2.targets = arg.targets
				arg2.Prepare(proc)
				arg2.ctr.hasNewVersionInRange = testFunc
				child := arg.GetChildren(0).(*colexec.MockOperator)
				resetChildren(arg2, child.GetBatchs()[0])
				defer arg2.ctr.parker.Close()

				_, err = vm.Exec(arg2, proc)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), err)

				resetChildren(arg2, nil)
				_, err = vm.Exec(arg2, proc)
				require.Error(t, err)
				assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
			}()
			require.NoError(t, lockservice.WaitWaiters(proc.GetLockService(), 0, tableID, conflictRow, 1))
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, []byte("txn02"), timestamp.Timestamp{}))
			<-c
		},
	)
}

func TestCallLockOpWithHasPrevCommitLessMe(t *testing.T) {
	tableID := uint64(10)
	runLockNonBlockingOpTest(
		t,
		[]uint64{tableID},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			arg.ctr.parker.Reset()
			arg.ctr.parker.EncodeInt32(0)
			conflictRow := arg.ctr.parker.Bytes()

			// txn01 commit
			_, err := proc.GetLockService().Lock(
				proc.Ctx,
				tableID,
				[][]byte{conflictRow},
				[]byte("txn01"),
				lock.LockOptions{})
			require.NoError(t, err)
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, []byte("txn01"), timestamp.Timestamp{PhysicalTime: math.MaxInt64 - 1}))

			// txn02 abort
			_, err = proc.GetLockService().Lock(
				proc.Ctx,
				tableID,
				[][]byte{conflictRow},
				[]byte("txn02"),
				lock.LockOptions{})
			require.NoError(t, err)

			c := make(chan struct{})
			go func() {
				defer close(c)
				arg2 := &LockOp{
					OperatorBase: vm.OperatorBase{
						OperatorInfo: vm.OperatorInfo{
							Idx:     1,
							IsFirst: false,
							IsLast:  false,
						},
					},
				}
				arg2.ctr.retryError = nil
				arg2.targets = arg.targets
				arg2.Prepare(proc)
				arg2.ctr.hasNewVersionInRange = testFunc
				child := arg.GetChildren(0).(*colexec.MockOperator)
				resetChildren(arg2, child.GetBatchs()[0])
				defer arg2.ctr.parker.Close()

				proc.GetTxnOperator().SetSnapshotTS(timestamp.Timestamp{PhysicalTime: math.MaxInt64})

				_, err = vm.Exec(arg2, proc)
				assert.NoError(t, err)

				resetChildren(arg2, nil)
				_, err = vm.Exec(arg2, proc)
				require.NoError(t, err)
			}()
			require.NoError(t, lockservice.WaitWaiters(proc.GetLockService(), 0, tableID, conflictRow, 1))
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, []byte("txn02"), timestamp.Timestamp{}))
			<-c
		},
	)
}

func TestLockWithHasNewVersionInLockedTS(t *testing.T) {
	tw := client.NewTimestampWaiter(runtime.GetLogger(""))
	stopper := stopper.NewStopper("")
	stopper.RunTask(func(ctx context.Context) {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond * 100):
				tw.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: time.Now().UTC().UnixNano()})
			}
		}
	})
	runLockNonBlockingOpTest(
		t,
		[]uint64{1},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = func(
				proc *process.Process,
				rel engine.Relation,
				analyzer process.Analyzer,
				tableID uint64,
				eng engine.Engine,
				bat *batch.Batch,
				idx int32,
				partitionIdx int32,
				from, to timestamp.Timestamp) (bool, error) {
				return true, nil
			}

			_, err := vm.Exec(arg, proc)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), err)
			require.Error(t, arg.ctr.retryError)
			require.True(t, moerr.IsMoErrCode(arg.ctr.retryError, moerr.ErrTxnNeedRetry))
		},
		client.WithTimestampWaiter(tw),
	)
	stopper.Stop()
}

func TestLockOpResetClearsLockCount(t *testing.T) {
	arg := NewArgumentByEngine(nil)
	arg.ctr.lockCount = 7
	arg.ctr.defChanged = true
	arg.ctr.retryError = moerr.NewTxnNeedRetryNoCtx()
	arg.ctr.relations = []engine.Relation{nil}

	arg.Reset(nil, false, nil)

	require.Equal(t, int64(0), arg.ctr.lockCount)
	require.False(t, arg.ctr.defChanged)
	require.Nil(t, arg.ctr.retryError)
	require.Len(t, arg.ctr.relations, 1)
}

func TestLockOpPrepareRecoversFromPartialRelationInitialization(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	relation1 := mock_frontend.NewMockRelation(ctrl)
	relation2 := mock_frontend.NewMockRelation(ctrl)
	lookupErr := errors.New("lookup t2")

	eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(database, nil).AnyTimes()
	database.EXPECT().Relation(gomock.Any(), "t1", gomock.Any()).Return(relation1, nil).Times(1)
	database.EXPECT().Relation(gomock.Any(), "t2", gomock.Any()).Return(nil, lookupErr).Times(1)
	database.EXPECT().Relation(gomock.Any(), "t2", gomock.Any()).Return(relation2, nil).Times(1)
	relation1.EXPECT().Reset(gomock.Any()).Return(nil).Times(1)

	arg := NewArgumentByEngine(eng)
	arg.AddLockTarget(1, &plan.ObjectRef{SchemaName: "db", ObjName: "t1"}, 0, types.T_int64.ToType(), -1, -1, nil, false)
	arg.AddLockTarget(2, &plan.ObjectRef{SchemaName: "db", ObjName: "t2"}, 0, types.T_int64.ToType(), -1, -1, nil, false)
	proc := testutil.NewProc(t)

	require.ErrorIs(t, arg.Prepare(proc), lookupErr)
	require.Same(t, relation1, arg.ctr.relations[0])
	require.Nil(t, arg.ctr.relations[1])

	require.NoError(t, arg.Prepare(proc))
	require.Same(t, relation1, arg.ctr.relations[0])
	require.Same(t, relation2, arg.ctr.relations[1])

	arg.Free(proc, true, lookupErr)
	arg.Release()
	proc.Free()
}

func runLockNonBlockingOpTest(
	t *testing.T,
	tables []uint64,
	values [][]int32,
	fn func(*process.Process, *LockOp),
	opts ...client.TxnClientCreateOption) {
	runLockOpTest(
		t,
		func(proc *process.Process) {
			bat := batch.NewWithSize(len(tables) * 2)
			bat.SetRowCount(len(tables) * 2)

			defer func() {
				bat.Clean(proc.Mp())
			}()

			offset := int32(0)
			pkType := types.New(types.T_int32, 0, 0)
			tsType := types.New(types.T_TS, 0, 0)
			arg := NewArgumentByEngine(nil)
			arg.OperatorBase.OperatorInfo = vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			}
			for idx, table := range tables {
				arg.AddLockTarget(table, nil, offset, pkType, -1, offset+1, nil, true)

				vec := vector.NewVec(pkType)
				vector.AppendFixedList(vec, values[idx], nil, proc.Mp())
				bat.Vecs[offset] = vec

				vec = vector.NewVec(tsType)
				bat.Vecs[offset+1] = vec
				offset += 2
			}
			resetChildren(arg, bat)

			fn(proc, arg)
			arg.Free(proc, false, nil)
		},
		opts...)
}

func runLockOpTest(
	t *testing.T,
	fn func(*process.Process),
	opts ...client.TxnClientCreateOption) {
	defer leaktest.AfterTest(t)()
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			runtime.SetupServiceBasedRuntime("s1", rt)

			lockservice.RunLockServicesForTest(
				zap.DebugLevel,
				[]string{"s1"},
				time.Second,
				func(_ lockservice.LockTableAllocator, services []lockservice.LockService) {
					rt.SetGlobalVariables(runtime.LockService, services[0])

					// TODO: remove
					ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
					defer cancel()

					s, err := rpc.NewSender(rpc.Config{}, rt)
					require.NoError(t, err)

					opts = append(opts, client.WithLockService(services[0]))
					c := client.NewTxnClient(sid, s, opts...)
					c.Resume()
					defer func() {
						assert.NoError(t, c.Close())
					}()
					txnOp, err := c.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)

					proc := process.NewTopProcess(
						ctx,
						mpool.MustNewZero(),
						c,
						txnOp,
						nil,
						services[0],
						nil,
						nil,
						nil,
						nil,
						nil)
					require.Equal(t, int64(0), proc.Mp().CurrNB())
					defer func() {
						require.Equal(t, int64(0), proc.Mp().CurrNB())
					}()
					fn(proc)
				},
				nil,
			)
		},
	)
}

func resetChildren(arg *LockOp, bat *batch.Batch) {
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	arg.Children = nil
	arg.AppendChild(op)
}

// TestCopyTargetsFrom verifies that CopyTargetsFrom creates independent deep copies
// of targets, preventing race conditions in parallel execution.
func TestCopyTargetsFrom(t *testing.T) {
	src := NewArgument()
	defer src.Release()

	// Add targets to source
	src.AddLockTarget(
		100, // tableID
		&plan.ObjectRef{SchemaName: "test", ObjName: "t1"},
		0,                      // primaryColumnIndexInBatch
		types.T_int64.ToType(), // primaryColumnType
		-1,                     // partitionColIndexInBatch
		1,                      // refreshTimestampIndexInBatch
		nil,                    // lockRows
		false,                  // lockTableAtTheEnd
	)
	src.AddLockTarget(
		200,
		&plan.ObjectRef{SchemaName: "test", ObjName: "t2"},
		2,
		types.T_varchar.ToType(),
		-1,
		3,
		nil, // simplified - no lockRows expr
		true,
	)

	// Copy targets to destination
	dst := NewArgument()
	defer dst.Release()
	dst.CopyTargetsFrom(src)

	// Verify copy is independent
	require.Equal(t, len(src.targets), len(dst.targets), "targets length should match")

	// Modify source and verify destination is unchanged
	src.targets[0].tableID = 999
	src.targets[0].objRef.ObjName = "modified"
	require.Equal(t, uint64(100), dst.targets[0].tableID, "dst tableID should be unchanged")
	require.Equal(t, "t1", dst.targets[0].objRef.ObjName, "dst objRef should be unchanged")

	// Verify all fields were copied correctly
	require.Equal(t, uint64(200), dst.targets[1].tableID)
	require.Equal(t, "t2", dst.targets[1].objRef.ObjName)
	require.True(t, dst.targets[1].lockTableAtTheEnd)
}

// TestCopyTargetsFromEmpty verifies CopyTargetsFrom handles empty targets correctly.
func TestCopyTargetsFromEmpty(t *testing.T) {
	src := NewArgument()
	defer src.Release()

	dst := NewArgument()
	defer dst.Release()

	// Copy empty targets
	dst.CopyTargetsFrom(src)
	require.Nil(t, dst.targets)
}

func TestCopyToPipelineTargetIncludesPartitionColIdx(t *testing.T) {
	pkType := types.New(types.T_int32, 0, 0)
	arg := NewArgumentByEngine(nil)
	defer arg.Release()

	arg.AddLockTarget(1, nil, 0, pkType, 2, -1, nil, false)

	targets := arg.CopyToPipelineTarget()
	require.Len(t, targets, 1)
	require.Equal(t, int32(2), targets[0].PartitionColIdxInBat)
}

func TestLockTableIfLockCountIsZeroWithLockRows(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		pkType := types.New(types.T_int32, 0, 0)
		arg := NewArgumentByEngine(nil)
		arg.OperatorBase.OperatorInfo = vm.OperatorInfo{Idx: 0}
		arg.AddLockTarget(1, nil, 0, pkType, -1, -1, plan2.MakePlan2Int32ConstExprWithType(42), false)

		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		arg.OpAnalyzer.Start()
		require.NoError(t, lockTalbeIfLockCountIsZero(proc, arg))
		arg.OpAnalyzer.Stop()
		require.Equal(t, 1, arg.OpAnalyzer.GetOpStats().CallNum)
		require.Zero(t, arg.OpAnalyzer.GetOpStats().ResourceDelta().Quality)

		arg.Free(proc, false, nil)
	})
}

func TestDedupLockRows(t *testing.T) {
	cases := []struct {
		name string
		in   [][]byte
		want [][]byte
	}{
		{
			name: "nil",
			in:   nil,
			want: nil,
		},
		{
			name: "empty",
			in:   [][]byte{},
			want: [][]byte{},
		},
		{
			name: "single",
			in:   [][]byte{{0x01}},
			want: [][]byte{{0x01}},
		},
		{
			name: "no-dup-already-sorted",
			in:   [][]byte{{0x01}, {0x02}, {0x03}},
			want: [][]byte{{0x01}, {0x02}, {0x03}},
		},
		{
			name: "no-dup-unsorted-output-sorted",
			in:   [][]byte{{0x03}, {0x01}, {0x02}},
			want: [][]byte{{0x01}, {0x02}, {0x03}},
		},
		{
			name: "with-dup-mixed",
			in:   [][]byte{{0x02}, {0x01}, {0x02}, {0x03}, {0x01}},
			want: [][]byte{{0x01}, {0x02}, {0x03}},
		},
		{
			name: "all-dup",
			in:   [][]byte{{0x05}, {0x05}, {0x05}},
			want: [][]byte{{0x05}},
		},
		{
			name: "multibyte-keys",
			in:   [][]byte{{0x01, 0x02}, {0x01, 0x01}, {0x01, 0x02}},
			want: [][]byte{{0x01, 0x01}, {0x01, 0x02}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := dedupLockRows(c.in)
			require.Equal(t, c.want, got)
		})
	}
}

func TestDedupLockRows_PreservesSetSemantics(t *testing.T) {
	a := [][]byte{{0x03}, {0x01}, {0x02}, {0x01}, {0x03}}
	b := [][]byte{{0x01}, {0x02}, {0x03}, {0x02}, {0x01}}

	require.Equal(t, dedupLockRows(a), dedupLockRows(b),
		"different orderings of the same multiset must dedupe to the same slice")
}

func TestDedupLockRows_Idempotent(t *testing.T) {
	in := [][]byte{{0x01}, {0x02}, {0x03}, {0x04}}
	once := dedupLockRows(in)
	twice := dedupLockRows(append([][]byte(nil), once...))
	require.Equal(t, once, twice)
}

func TestLockOpMergeableTargetsRemainStreaming(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		pkType := types.T_int32.ToType()
		makeBatch := func(left, right int32) *batch.Batch {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = testutil.MakeInt32Vector([]int32{left}, nil, proc.Mp())
			bat.Vecs[1] = testutil.MakeInt32Vector([]int32{right}, nil, proc.Mp())
			bat.SetRowCount(1)
			return bat
		}
		first := makeBatch(2, 1)
		second := makeBatch(1, 2)
		defer first.Clean(proc.Mp())
		defer second.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 0, pkType, -1, -1, nil, false)
		arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 1, pkType, -1, -1, nil, false)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Same(t, first, result.Batch)
		require.True(t, proc.GetTxnOperator().HasLockTable(uint64(1)))
		result, err = vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Same(t, second, result.Batch)
		result, err = vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch)
		arg.Free(proc, false, nil)
	})
}

func TestLockOpMergeableTargetsSkipLeadingAllNull(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		pkType := types.T_int32.ToType()
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{0}, []uint64{0}, proc.Mp())
		bat.Vecs[1] = testutil.MakeInt32Vector([]int32{42}, nil, proc.Mp())
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 0, pkType, -1, -1, nil, false)
		arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 1, pkType, -1, -1, nil, false)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Same(t, bat, result.Batch)
		require.True(t, proc.GetTxnOperator().HasLockTable(uint64(1)))
		arg.Free(proc, false, nil)
	})
}

func TestLockOpMergedTargetChecksEveryVersionRange(t *testing.T) {
	arg := NewArgumentByEngine(nil)
	pkType := types.T_int32.ToType()
	arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 3, pkType, -1, -1, nil, false)
	arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 7, pkType, -1, -1, nil, false)
	arg.ctr.relations = make([]engine.Relation, len(arg.targets))
	var checked []int32
	arg.ctr.hasNewVersionInRange = func(
		_ *process.Process,
		_ engine.Relation,
		_ process.Analyzer,
		_ uint64,
		_ engine.Engine,
		_ *batch.Batch,
		idx int32,
		_ int32,
		_, _ timestamp.Timestamp,
	) (bool, error) {
		checked = append(checked, idx)
		return idx == 7, nil
	}

	changed, err := arg.hasNewVersionInRangeForTargets([]int{0, 1}, nil)(
		nil, nil, nil, 1, nil, nil, -1, -1, timestamp.Timestamp{}, timestamp.Timestamp{})
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, []int32{3, 7}, checked)
}

func TestLockOpMergedTargetsUseDefaultVersionRangeChecker(t *testing.T) {
	arg := NewArgumentByEngine(nil)
	defer arg.Release()
	pkType := types.T_int32.ToType()
	arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 0, pkType, -1, -1, nil, false)
	arg.AddLockTargetWithMode(1, nil, lock.LockMode_Shared, 1, pkType, -1, -1, nil, false)
	arg.ctr.relations = make([]engine.Relation, len(arg.targets))

	changed, err := arg.hasNewVersionInRangeForTargets([]int{0, 1}, nil)(
		nil, nil, nil, 1, nil, nil, -1, -1, timestamp.Timestamp{}, timestamp.Timestamp{})
	require.NoError(t, err)
	require.False(t, changed)
}

type sharedRequestRecorder struct {
	lockservice.LockService
	options []lock.LockOptions
	sizes   []int
}

func (r *sharedRequestRecorder) Lock(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, options lock.LockOptions) (lock.Result, error) {
	r.options = append(r.options, options)
	r.sizes = append(r.sizes, len(rows))
	return r.LockService.Lock(ctx, tableID, rows, txnID, options)
}

func TestForShareBypassLocalProxy(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		recorder := &sharedRequestRecorder{LockService: proc.GetLockService()}
		proc.Base.LockService = recorder
		defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()
		bat := batch.NewWithSize(1)
		defer bat.Clean(proc.Mp())
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
		bat.SetRowCount(2)
		src := NewArgument()
		defer src.Release()
		for _, id := range []uint64{21, 22} {
			src.AddLockTargetWithMode(id, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(), -1, -1, nil, false)
		}
		// The first target is a locking read, the second an FK parent check.
		src.MarkForShare(0)
		arg := NewArgumentByEngine(nil)
		defer arg.Release()
		defer arg.Free(proc, false, nil)
		arg.CopyTargetsFrom(src)
		resetChildren(arg, bat)
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc
		_, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, []int{2, 2}, recorder.sizes)
		require.True(t, recorder.options[0].BypassLocalProxy)
		require.False(t, recorder.options[1].BypassLocalProxy)
	})
}

func TestLockOpSharedTargetsUseIndependentRows(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		pkType := types.T_int32.ToType()
		tableID := uint64(1)
		sharedOpts := lock.LockOptions{
			Granularity: lock.Granularity_Range,
			Mode:        lock.LockMode_Shared,
			Policy:      lock.WaitPolicy_Wait,
		}

		// Leave a narrower shared range held by this transaction and another
		// holder. Shared targets are intentionally processed independently, so
		// they can join the existing shared range without asking lockservice to
		// merge a multi-holder range.
		parker := types.NewPacker()
		defer parker.Close()
		parker.EncodeInt32(0)
		start := append([]byte(nil), parker.Bytes()...)
		parker.Reset()
		parker.EncodeInt32(100)
		end := append([]byte(nil), parker.Bytes()...)
		currentTxnID := proc.GetTxnOperator().Txn().ID
		_, err := proc.GetLockService().Lock(
			proc.Ctx, tableID, [][]byte{start, end}, currentTxnID, sharedOpts)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, proc.GetLockService().Unlock(
				proc.Ctx, currentTxnID, timestamp.Timestamp{}))
		}()
		_, err = proc.GetLockService().Lock(
			proc.Ctx, tableID, [][]byte{start, end}, []byte("other-shared-holder"), sharedOpts)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, proc.GetLockService().Unlock(
				proc.Ctx, []byte("other-shared-holder"), timestamp.Timestamp{}))
		}()

		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Shared, 0, pkType, -1, -1, nil, false)
		arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Shared, 1, pkType, -1, -1, nil, false)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Same(t, bat, result.Batch)
	})
}

func TestLockOpExclusiveTargetsStayRowLocked(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		pkType := types.T_int32.ToType()
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		arg.AddLockTargetWithMode(1, nil, lock.LockMode_Exclusive, 0, pkType, -1, -1, nil, false)
		arg.AddLockTargetWithMode(1, nil, lock.LockMode_Exclusive, 1, pkType, -1, -1, nil, false)
		require.False(t, mergeableLockTargets(arg.targets[0], arg.targets[1]))
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		_, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		arg.Free(proc, false, nil)
	})
}

func TestForwardBindBusyBackoffKeepsRetryBudget(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)
	busy := moerr.NewForwardBindBusy(context.Background())
	state := lockRetryState{}
	wait, ok := getRetryWaitDuration(busy, &state)
	require.True(t, ok)
	require.GreaterOrEqual(t, wait, 20*time.Millisecond)
	require.Less(t, wait, 30*time.Millisecond)
	deadline := state.backendRetryDeadline

	wait, ok = getRetryWaitDuration(busy, &state)
	require.True(t, ok)
	require.GreaterOrEqual(t, wait, 40*time.Millisecond)
	require.Less(t, wait, 60*time.Millisecond)
	require.Equal(t, deadline, state.backendRetryDeadline)

	state.forwardBindBackoff = defaultWaitTimeOnRetryLock
	wait, ok = getRetryWaitDuration(busy, &state)
	require.True(t, ok)
	require.Equal(t, defaultWaitTimeOnRetryLock, wait)
	state.backendRetryDeadline = time.Now().Add(-time.Second)
	_, ok = getRetryWaitDuration(busy, &state)
	require.False(t, ok)
}

func TestForwardBindBusyWaitStopsAtStatementDeadline(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)
	ctrl := gomock.NewController(t)
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)

	ctx := context.Background()
	txnID := []byte("mirror-txn")
	opts := lock.LockOptions{ForwardTo: "coordinator", LockWaitDeadline: time.Now().Add(150 * time.Millisecond).UnixNano()}
	lockSvc.EXPECT().Lock(gomock.Any(), uint64(1), gomock.Nil(), txnID, gomock.Any()).
		Return(lock.Result{}, moerr.NewForwardBindBusy(ctx)).MinTimes(1)
	_, err := lockWithRetry(ctx, lockSvc, 1, nil, txnID, opts, txnOp, nil, nil, LockOptions{}, types.Type{})
	require.ErrorIs(t, err, lockservice.ErrLockTimeout)
}

func TestForwardBindBusyPreservesCallerCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	txnID := []byte("mirror-txn")
	opts := lock.LockOptions{ForwardTo: "coordinator"}
	lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), txnID, opts).
		DoAndReturn(func(context.Context, uint64, [][]byte, []byte, lock.LockOptions) (lock.Result, error) {
			cancel()
			return lock.Result{}, moerr.NewForwardBindBusy(ctx)
		})
	_, err := lockWithRetry(ctx, lockSvc, 1, nil, txnID, opts, txnOp, nil, nil, LockOptions{}, types.Type{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestSkipLockedRetainsAvailableRows(t *testing.T) {
	const tableID = uint64(10)
	runLockNonBlockingOpTest(t, []uint64{tableID}, [][]int32{{1, 2}}, func(proc *process.Process, arg *LockOp) {
		arg.SkipLocked = true
		arg.targets[0].requireExactRows = true
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc
		arg.ctr.parker.Reset()
		arg.ctr.parker.EncodeInt32(1)
		key := arg.ctr.parker.Bytes()
		owner := []byte("other-owner")
		_, err := proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{key}, owner, lock.LockOptions{})
		require.NoError(t, err)
		defer func() { require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, owner, timestamp.Timestamp{})) }()
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.NotNil(t, result.Batch)
		require.Equal(t, 1, result.Batch.RowCount())
		require.Equal(t, 1, result.Batch.GetVector(1).Length())
		require.Equal(t, []int32{2}, vector.MustFixedColWithTypeCheck[int32](result.Batch.GetVector(0)))
	}, client.WithEnableRefreshExpression())
}

func TestSkipLockedLimitReturnsPendingRetry(t *testing.T) {
	runLockNonBlockingOpTest(t, []uint64{10}, [][]int32{{1, 2}}, func(proc *process.Process, arg *LockOp) {
		limit := uint64(1)
		arg.SkipLocked = true
		arg.SkipLimit = &limit
		arg.targets[0].requireExactRows = true
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc
		arg.ctr.retryError = moerr.NewTxnNeedRetryNoCtx()
		arg.GetChildren(0).(*colexec.MockOperator).WithEndOfDataCallback(func() {
			t.Error("fetched beyond the accepted row budget during retry")
		})
		result, err := vm.Exec(arg, proc)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
		require.Nil(t, result.Batch)
		require.Equal(t, limit, arg.ctr.accepted)
		require.Equal(t, int64(2), arg.ctr.lockCount)
	}, client.WithEnableRefreshExpression())
}
