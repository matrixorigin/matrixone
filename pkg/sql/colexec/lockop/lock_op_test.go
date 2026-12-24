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
	"math"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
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
	limitop "github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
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

func TestWriterFairLockRequestContext(t *testing.T) {
	require.False(t, isWriterFairLockRequest(context.Background()))
	require.True(t, isWriterFairLockRequest(
		defines.AttachLockWriterFair(context.Background())))
}

type immediateLockTimestampWaiter struct{}

type failAfterInitialTimestampWaiter struct {
	calls int
}

type lockServiceConfigOverride struct {
	lockservice.LockService
	cfg lockservice.Config
}

func (s lockServiceConfigOverride) GetConfig() lockservice.Config {
	return s.cfg
}

func (immediateLockTimestampWaiter) GetTimestamp(
	_ context.Context,
	ts timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	return ts.Next(), nil
}

func (immediateLockTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (immediateLockTimestampWaiter) Close()                                   {}
func (immediateLockTimestampWaiter) LatestTS() timestamp.Timestamp {
	return timestamp.Timestamp{}
}

func (w *failAfterInitialTimestampWaiter) GetTimestamp(
	_ context.Context,
	ts timestamp.Timestamp,
) (timestamp.Timestamp, error) {
	w.calls++
	if w.calls > 1 {
		return timestamp.Timestamp{}, assert.AnError
	}
	return ts.Next(), nil
}

func (*failAfterInitialTimestampWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (*failAfterInitialTimestampWaiter) Close()                                   {}
func (*failAfterInitialTimestampWaiter) LatestTS() timestamp.Timestamp {
	return timestamp.Timestamp{}
}

func forceLockRetryMemoryPressure(t *testing.T, level lockRetryMemoryPressureLevel) {
	oldPressure := getLockRetryMemoryPressureLevel
	getLockRetryMemoryPressureLevel = func() lockRetryMemoryPressureLevel {
		return level
	}
	t.Cleanup(func() {
		getLockRetryMemoryPressureLevel = oldPressure
	})
}

func TestSetPlanSnapshotForLock(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := runtime.ServiceRuntime(proc.GetService())
	originalVersion, hadOriginalVersion := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadOriginalVersion {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, originalVersion)
		} else {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion32)

	createTS := timestamp.Timestamp{PhysicalTime: 30}
	options := lock.LockOptions{SnapShotTs: createTS}
	require.NoError(t, setPlanSnapshotForLock(context.Background(), 42, true, proc, &options))
	require.Nil(t, options.PlanSnapshotTs)
	require.Equal(t, createTS, options.SnapShotTs)

	planTS := timestamp.Timestamp{PhysicalTime: 10}
	proc.SetPlanSnapshotTS(planTS)
	proc.SetPlanGenerationReused(true)
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion31)
	err := setPlanSnapshotForLock(context.Background(), 42, true, proc, &options)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	require.Nil(t, options.PlanSnapshotTs)
	err = setPlanSnapshotForLock(context.Background(), 42, false, proc, &options)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
	require.Nil(t, options.PlanSnapshotTs)

	// Production commonly sacrifices snapshot freshness. A plan freshly built
	// for that transaction can therefore predate CreateTS; v31 must retain its
	// legacy fence rather than retrying the same generation forever.
	proc.SetPlanSnapshotTS(planTS)
	require.NoError(t, setPlanSnapshotForLock(context.Background(), 42, true, proc, &options))
	require.Nil(t, options.PlanSnapshotTs)

	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion32)
	proc.SetPlanGenerationReused(true)
	require.NoError(t, setPlanSnapshotForLock(context.Background(), 42, true, proc, &options))
	require.Equal(t, planTS, *options.PlanSnapshotTs)
	// Transaction creation time keeps its independent rolling-restart meaning.
	require.Equal(t, createTS, options.SnapShotTs)

	encoded, err := options.Marshal()
	require.NoError(t, err)
	var decoded lock.LockOptions
	require.NoError(t, decoded.Unmarshal(encoded))
	require.Equal(t, createTS, decoded.SnapShotTs)
	require.Equal(t, planTS, *decoded.PlanSnapshotTs)

	// Mirror txn operators do not have a local CreateTS. Zero must not bypass
	// either the v32 payload or the mixed-version compatibility gate.
	options.SnapShotTs = timestamp.Timestamp{}
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion32)
	require.NoError(t, setPlanSnapshotForLock(context.Background(), 42, true, proc, &options))
	require.Equal(t, planTS, *options.PlanSnapshotTs)
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion31)
	err = setPlanSnapshotForLock(context.Background(), 42, true, proc, &options)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	err = setPlanSnapshotForLock(context.Background(), 42, false, proc, &options)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
	options.SnapShotTs = createTS

	// Plans built by the executing transaction need no extra request payload:
	// CreateTS is already an exact or conservative server-side filter and CN
	// performs the final comparison with its local plan snapshot.
	proc.SetPlanSnapshotTS(createTS)
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion31)
	require.NoError(t, setPlanSnapshotForLock(context.Background(), 42, true, proc, &options))
	require.Nil(t, options.PlanSnapshotTs)
	proc.SetPlanSnapshotTS(createTS.Next())
	require.NoError(t, setPlanSnapshotForLock(context.Background(), 42, true, proc, &options))
	require.Nil(t, options.PlanSnapshotTs)
}

func TestLockOpProtocolDowngradeRebuildsBeforeLockRPC(t *testing.T) {
	runLockNonBlockingOpTest(
		t,
		[]uint64{1},
		[][]int32{{1}},
		func(proc *process.Process, arg *LockOp) {
			rt := runtime.ServiceRuntime(proc.GetService())
			originalVersion, hadOriginalVersion := rt.GetGlobalVariables(runtime.MOProtocolVersion)
			defer func() {
				if hadOriginalVersion {
					rt.SetGlobalVariables(runtime.MOProtocolVersion, originalVersion)
				} else {
					rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
				}
			}()

			// Model a statement that admitted a cached plan while v32 was active,
			// then observed the rollout gate dropping before its first lock. The
			// lock boundary must force a local definition rebuild instead of
			// sending the optional v32 timestamp to a potentially old lock owner.
			createTS := proc.GetTxnOperator().CreateTS()
			proc.SetPlanSnapshotTS(createTS.Prev())
			proc.SetPlanGenerationReused(true)
			rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion31)

			require.NoError(t, arg.Prepare(proc))
			_, err := vm.Exec(arg, proc)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
		},
	)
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
		WithLockTable(true, true).
		WithTableSnapshotRefresh(true)
	require.Equal(t, lock.Sharding_ByRow, opts.sharding)
	require.Equal(t, uint32(7), opts.group)
	require.Equal(t, lock.LockMode_Shared, opts.mode)
	require.True(t, opts.lockTable)
	require.True(t, opts.changeDef)
	require.True(t, opts.refreshTableSnapshot)
}

func TestLockRefreshPolicy(t *testing.T) {
	refreshTS := timestamp.Timestamp{PhysicalTime: 1}
	require.NoError(t, lockRefreshError(false, timestamp.Timestamp{}, true))
	require.ErrorIs(t, lockRefreshError(false, refreshTS, true), retryError)
	require.NoError(t, lockRefreshError(false, refreshTS, false),
		"a stronger caller-owned barrier will install the refreshed snapshot")
	require.ErrorIs(t,
		lockRefreshError(true, refreshTS, false),
		retryWithDefChangedError,
		"a freshness barrier cannot validate a stale logical definition")
}

func TestLockRowsForSnapshotRefresh(t *testing.T) {
	tests := []struct {
		name       string
		preRead    bool
		defChanged bool
		useSI      bool
		scanErr    error
		waiter     func() client.TimestampWaiter
		wantErr    error
		advance    bool
	}{
		{name: "ordinary row lock retries", wantErr: retryError, advance: true},
		{name: "pre-read row lock accepts refresh", preRead: true, advance: true},
		{name: "definition change still retries", preRead: true, defChanged: true,
			wantErr: retryWithDefChangedError, advance: true},
		{name: "lower-layer retry propagates", preRead: true, scanErr: retryError,
			wantErr: retryError},
		{name: "SI conflict propagates", preRead: true, useSI: true},
		{name: "logtail wait failure propagates", preRead: true,
			waiter:  func() client.TimestampWaiter { return &failAfterInitialTimestampWaiter{} },
			wantErr: assert.AnError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			waiter := client.TimestampWaiter(immediateLockTimestampWaiter{})
			if tt.waiter != nil {
				waiter = tt.waiter()
			}
			runLockOpTest(t, func(proc *process.Process) {
				if tt.useSI {
					proc.GetTxnOperator().TxnRef().Isolation = txnpb.TxnIsolation_SI
				}
				ctrl := gomock.NewController(t)
				rel := mock_frontend.NewMockRelation(ctrl)
				rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{DbName: "db"})
				rel.EXPECT().GetTableName().Return("gate")
				if !tt.defChanged && !tt.useSI && tt.waiter == nil {
					rel.EXPECT().PrimaryKeysMayBeModified(gomock.Any(), gomock.Any(), gomock.Any(),
						gomock.Any(), int32(0), int32(-1)).Return(true, tt.scanErr)
				}

				runtime.SetupServiceRuntimeTestingContext(proc.GetService())
				testingContext := runtime.MustGetTestingContext(proc.GetService())
				testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
				defer testingContext.SetBeforeLockFunc(nil)
				snapshot := proc.GetTxnOperator().Txn().SnapshotTS
				commitTS := snapshot.Next()
				testingContext.SetAdjustLockResultFunc(func(_ []byte, _ uint64, result *lock.Result) {
					result.NewLockAdd = true
					result.HasConflict = tt.useSI
					result.HasPrevCommit = tt.useSI
					result.Timestamp = commitTS
					if tt.defChanged {
						result.TableDefChangedAt = &commitTS
					}
				})
				defer testingContext.SetAdjustLockResultFunc(nil)

				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(1), false, proc.Mp()))
				bat.SetRowCount(1)
				defer bat.Clean(proc.Mp())

				lockFn := LockRows
				if tt.preRead {
					lockFn = LockRowsForSnapshotRefresh
				}
				err := lockFn(nil, proc, rel, 1, bat, 0, types.T_int32.ToType(),
					lock.LockMode_Shared, lock.Sharding_None, 0)
				if tt.useSI {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "%v", err)
				} else if tt.wantErr == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, tt.wantErr)
				}
				require.True(t, proc.GetTxnOperator().HasLockTable(1))
				if tt.advance {
					require.False(t, proc.GetTxnOperator().Txn().SnapshotTS.Less(commitTS))
				} else {
					require.Equal(t, snapshot, proc.GetTxnOperator().Txn().SnapshotTS)
				}
			}, client.WithTimestampWaiter(waiter))
		})
	}
}

func TestLockTableRefreshesForNewerWholeTableCommit(t *testing.T) {
	tests := []struct {
		name            string
		commitTS        func(timestamp.Timestamp) timestamp.Timestamp
		waiter          func() client.TimestampWaiter
		snapshotRefresh bool
		useSI           bool
		wantAdvance     bool
		wantWWConflict  bool
		wantErr         error
	}{
		{
			name: "newer commit",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot.Next()
			},
			waiter: func() client.TimestampWaiter {
				return immediateLockTimestampWaiter{}
			},
			snapshotRefresh: true,
			wantAdvance:     true,
		},
		{
			name: "commit visible at snapshot",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot
			},
			waiter: func() client.TimestampWaiter {
				return immediateLockTimestampWaiter{}
			},
			snapshotRefresh: true,
		},
		{
			name: "SI rejects a newer whole-table commit",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot.Next()
			},
			waiter:          func() client.TimestampWaiter { return immediateLockTimestampWaiter{} },
			snapshotRefresh: true,
			useSI:           true,
			wantWWConflict:  true,
		},
		{
			name: "SI accepts a commit already visible at snapshot",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot
			},
			waiter:          func() client.TimestampWaiter { return immediateLockTimestampWaiter{} },
			snapshotRefresh: true,
			useSI:           true,
		},
		{
			name: "SI accepts an older whole-table commit",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot.Prev()
			},
			waiter:          func() client.TimestampWaiter { return immediateLockTimestampWaiter{} },
			snapshotRefresh: true,
			useSI:           true,
		},
		{
			name: "logtail wait failure",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot.Next()
			},
			waiter: func() client.TimestampWaiter {
				return &failAfterInitialTimestampWaiter{}
			},
			snapshotRefresh: true,
			wantErr:         assert.AnError,
		},
		{
			name: "ordinary table lock preserves snapshot",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot.Next()
			},
			waiter: func() client.TimestampWaiter {
				return immediateLockTimestampWaiter{}
			},
		},
		{
			name: "ordinary SI table lock preserves policy",
			commitTS: func(snapshot timestamp.Timestamp) timestamp.Timestamp {
				return snapshot.Next()
			},
			waiter: func() client.TimestampWaiter { return immediateLockTimestampWaiter{} },
			useSI:  true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runLockOpTest(
				t,
				func(proc *process.Process) {
					if test.useSI {
						proc.GetTxnOperator().TxnRef().Isolation = txnpb.TxnIsolation_SI
					}
					runtime.SetupServiceRuntimeTestingContext(proc.GetService())
					testingContext := runtime.MustGetTestingContext(proc.GetService())
					testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
					defer testingContext.SetBeforeLockFunc(nil)

					snapshot := proc.GetTxnOperator().Txn().SnapshotTS
					commitTS := test.commitTS(snapshot)
					testingContext.SetAdjustLockResultFunc(func(
						_ []byte,
						_ uint64,
						result *lock.Result,
					) {
						result.NewLockAdd = true
						result.HasConflict = false
						result.Timestamp = commitTS
					})
					defer testingContext.SetAdjustLockResultFunc(nil)

					var err error
					if test.snapshotRefresh {
						err = LockTableForSnapshotRefreshWithContext(
							proc.Ctx, nil, proc, 1, types.T_int32.ToType(), lock.LockMode_Exclusive, false)
					} else {
						err = LockTable(nil, proc, 1, types.T_int32.ToType(), false)
					}
					if test.wantErr != nil {
						require.ErrorIs(t, err, test.wantErr)
						return
					}
					if test.wantWWConflict {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "%v", err)
						require.Equal(t, snapshot, proc.GetTxnOperator().Txn().SnapshotTS)
						return
					}
					require.NoError(t, err)
					if test.wantAdvance {
						require.False(t, proc.GetTxnOperator().Txn().SnapshotTS.Less(commitTS))
					} else {
						require.True(t, proc.GetTxnOperator().Txn().SnapshotTS.LessEq(snapshot))
					}
				},
				client.WithTimestampWaiter(test.waiter()),
			)
		})
	}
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

func TestApplyLockWaitDeadlineUsesOneAbsoluteBudget(t *testing.T) {
	now := time.Now()
	aggregateDeadline := now.Add(5 * time.Minute).UnixNano()

	options, err := applyLockWaitDeadline(
		context.Background(),
		lock.LockOptions{}, aggregateDeadline, 10*time.Minute, now)
	require.NoError(t, err)
	require.Equal(t, aggregateDeadline, options.LockWaitDeadline,
		"a later per-table timeout must not restart the aggregate budget")

	sessionDeadline := now.Add(time.Minute).UnixNano()
	options, err = applyLockWaitDeadline(
		context.Background(),
		lock.LockOptions{}, aggregateDeadline, time.Minute, now)
	require.NoError(t, err)
	require.Equal(t, sessionDeadline, options.LockWaitDeadline,
		"the session timeout must still clamp a longer aggregate budget")

	options, err = applyLockWaitDeadline(
		context.Background(),
		lock.LockOptions{}, aggregateDeadline, 0, now)
	require.NoError(t, err)
	require.Equal(t, aggregateDeadline, options.LockWaitDeadline)

	_, err = applyLockWaitDeadline(
		context.Background(),
		lock.LockOptions{}, now.Add(-time.Second).UnixNano(), time.Minute, now)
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
	op.AddLockTarget(22, &plan.ObjectRef{SchemaName: "db", ObjName: "t2"}, 1, types.T_int64.ToType(), -1, -1, nil, true)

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

	op.LockTable(11, true)
	require.True(t, op.targets[0].lockTable)
	require.True(t, op.targets[0].changeDef)
	require.Equal(t, lock.LockMode_Exclusive, op.targets[0].mode)

	op.LockTableWithMode(22, lock.LockMode_Shared, false)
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
	bat := batch.NewWithSize(0)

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
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect))
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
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
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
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
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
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
	)
	require.ErrorIs(t, err, expectedErr)
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

// A stale admission can be retried, but the next request may discover that
// this CN is already draining. That terminal rejection must not loop.
func TestLockWithRetryStopsAfterBindChangedThenDrainRejection(t *testing.T) {
	forceLockRetryMemoryPressure(t, lockRetryMemoryPressureNormal)
	ctrl := gomock.NewController(t)
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	expected := moerr.NewNewTxnInCNRollingRestart()
	gomock.InOrder(
		lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, moerr.NewLockTableBindChangedNoCtx()),
		txnOp.EXPECT().HasLockTable(uint64(1)).Return(false),
		lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
			Return(lock.Result{}, expected),
	)
	_, err := lockWithRetry(ctx, lockSvc, 1, nil, []byte("txn1"), lock.LockOptions{},
		txnOp)
	require.ErrorIs(t, err, expected)
}

func TestLockWithRetryBindChangeHonorsCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	lockSvc := mock_lock.NewMockLockService(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	expected := moerr.NewLockTableBindChangedNoCtx()
	lockSvc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		DoAndReturn(func(context.Context, uint64, [][]byte, []byte, lock.LockOptions) (lock.Result, error) {
			cancel()
			return lock.Result{}, expected
		}).Times(1)
	_, err := lockWithRetry(ctx, lockSvc, 1, nil, []byte("txn1"), lock.LockOptions{},
		txnOp)
	// Bounded retry preserves the bind failure for the existing txn rollback path.
	require.ErrorIs(t, err, expected)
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
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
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
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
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
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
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
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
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
	require.True(t, state.useMemoryRetrySlot)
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
		useMemoryRetrySlot:   true,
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
		useMemoryRetrySlot:   true,
	}
	start := time.Now()
	require.False(t, waitToRetryLock(context.Background(), time.Second, &state))
	require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)
	require.Less(t, time.Since(start), 100*time.Millisecond)
}

func TestLockRetryStopsUnderCriticalMemoryPressure(t *testing.T) {
	oldPressure := getLockRetryMemoryPressureLevel
	oldBudget := defaultMaxWaitTimeOnRetryBackendLock
	defer func() {
		getLockRetryMemoryPressureLevel = oldPressure
		defaultMaxWaitTimeOnRetryBackendLock = oldBudget
	}()

	getLockRetryMemoryPressureLevel = func() lockRetryMemoryPressureLevel {
		return lockRetryMemoryPressureCritical
	}
	defaultMaxWaitTimeOnRetryBackendLock = time.Second

	state := lockRetryState{}
	_, ok := getRetryWaitDuration(moerr.NewLockTableBindChangedNoCtx(), &state)
	require.False(t, ok)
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
	)
	require.ErrorIs(t, err, expectedErr)
	require.Less(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

func TestLockWithRetryStopsOnTxnFence(t *testing.T) {
	ctrl := gomock.NewController(t)
	svc := mock_lock.NewMockLockService(ctrl)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	ctx := context.Background()
	fence := moerr.NewLockTableBindChangedForFencedTxnNoCtx()
	svc.EXPECT().Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
		Return(lock.Result{}, fence)
	_, err := lockWithRetry(ctx, svc, 1, nil, []byte("txn1"), lock.LockOptions{}, txn)
	require.Same(t, fence, err)
	require.True(t, moerr.MustRollbackTxn(err))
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
			Lock(ctx, uint64(1), gomock.Nil(), []byte("txn1"), lock.LockOptions{}).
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
	)
	require.NoError(t, err)
	require.Equal(t, expected, result)
	require.GreaterOrEqual(t, time.Since(start), defaultWaitTimeOnRetryLock)
}

func TestLockWithRetryReturnsCapacityError(t *testing.T) {
	lockSvc := mock_lock.NewMockLockService(gomock.NewController(t))
	ctx := t.Context()
	txnID := []byte("txn")
	rows := [][]byte{{3}}
	options := lock.LockOptions{Mode: lock.LockMode_Shared}
	capacityErr := moerr.NewLockCapacityExceededNoCtx()
	lockSvc.EXPECT().Lock(ctx, uint64(1), rows, txnID, options).Return(lock.Result{}, capacityErr)

	_, err := lockWithRetry(ctx, lockSvc, 1, rows, txnID, options, nil)
	require.ErrorIs(t, err, capacityErr)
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

func TestDoLockSharedOversizedBatchKeepsExactRows(t *testing.T) {
	tests := []struct {
		name      string
		table     uint64
		typeValue types.Type
		makeVec   func(*mpool.MPool) *vector.Vector
		encodeGap func(*types.Packer) []byte
	}{
		{
			name:      "fixed",
			table:     26769,
			typeValue: types.T_int64.ToType(),
			makeVec: func(mp *mpool.MPool) *vector.Vector {
				vec := vector.NewVec(types.T_int64.ToType(), mp)
				vector.AppendFixedList(vec, []int64{1, 2, 3, 4, 5}, nil, mp)
				return vec
			},
			encodeGap: func(packer *types.Packer) []byte {
				packer.EncodeInt64(3)
				return bytes.Clone(packer.Bytes())
			},
		},
		{
			name:      "varlena",
			table:     26770,
			typeValue: types.T_varchar.ToType(),
			makeVec: func(mp *mpool.MPool) *vector.Vector {
				vec := vector.NewVec(types.T_varchar.ToType(), mp)
				for _, value := range []string{"1", "2", "3", "4", "5"} {
					require.NoError(t, vector.AppendBytes(vec, []byte(value), false, mp))
				}
				return vec
			},
			encodeGap: func(packer *types.Packer) []byte {
				packer.EncodeStringType([]byte("3"))
				return bytes.Clone(packer.Bytes())
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runLockOpTest(t, func(proc *process.Process) {
				baseService := proc.GetLockService()
				cfg := baseService.GetConfig()
				cfg.MaxLockRowCount = 3
				proc.Base.LockService = lockServiceConfigOverride{
					LockService: baseService,
					cfg:         cfg,
				}
				proc.Base.WaitPolicy = lock.WaitPolicy_FastFail

				packer := types.NewPacker()
				defer packer.Close()
				gapRow := test.encodeGap(packer)
				foreignTxn := []byte("shared-gap-" + test.name)
				_, err := baseService.Lock(
					proc.Ctx,
					test.table,
					[][]byte{gapRow},
					foreignTxn,
					lock.LockOptions{
						Granularity: lock.Granularity_Row,
						Mode:        lock.LockMode_Shared,
						Policy:      lock.WaitPolicy_FastFail,
					},
				)
				require.NoError(t, err)
				defer func() {
					require.NoError(t, baseService.Unlock(
						proc.Ctx, foreignTxn, timestamp.Timestamp{}))
				}()

				bat := batch.NewWithSize(1)
				bat.Vecs[0] = test.makeVec(proc.Mp())
				bat.SetRowCount(bat.Vecs[0].Length())
				defer bat.Clean(proc.Mp())

				locked, _, _, err := doLock(
					proc.Ctx,
					nil,
					process.NewTempAnalyzer(),
					nil,
					test.table,
					proc,
					bat,
					0,
					test.typeValue,
					-1,
					DefaultLockOptions(packer).
						WithLockMode(lock.LockMode_Shared).
						WithHasNewVersionInRangeFunc(testFunc),
					0,
				)
				require.NoError(t, err)
				require.True(t, locked)
			})
		})
	}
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
			arg.LockTableWithMode(tableID, lock.LockMode_Shared, false)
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

func TestDoLockNowaitConflictMaps3572AndLeavesTransactionUsable(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const tableID = uint64(756)
		service := proc.GetLockService()
		foreignTxn := []byte("nowait-3572-holder")
		keyFor := func(value int32) []byte {
			packer := types.NewPacker()
			defer packer.Close()
			packer.EncodeInt32(value)
			return bytes.Clone(packer.Bytes())
		}
		_, err := service.Lock(
			proc.Ctx,
			tableID,
			[][]byte{keyFor(42)},
			foreignTxn,
			lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				Policy:      lock.WaitPolicy_Wait,
			},
		)
		require.NoError(t, err)
		defer func() { require.NoError(t, service.Unlock(proc.Ctx, foreignTxn, timestamp.Timestamp{})) }()

		lockOne := func(value int32, noWait bool) error {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = testutil.MakeInt32Vector([]int32{value}, nil, proc.Mp())
			bat.SetRowCount(1)
			defer bat.Clean(proc.Mp())
			parker := types.NewPacker()
			defer parker.Close()
			options := DefaultLockOptions(parker).
				WithLockMode(lock.LockMode_Shared).
				WithNoWait(noWait).
				WithHasNewVersionInRangeFunc(testFunc)
			_, _, _, err := doLock(
				proc.Ctx,
				nil,
				process.NewTempAnalyzer(),
				nil,
				tableID,
				proc,
				bat,
				0,
				types.T_int32.ToType(),
				-1,
				options,
				0,
			)
			return err
		}

		txnID := bytes.Clone(proc.GetTxnOperator().Txn().ID)
		require.NoError(t, lockOne(41, false), "the explicit txn acquires an earlier Shared row")
		err = lockOne(42, true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNowait))
		var mysqlErr *moerr.Error
		require.ErrorAs(t, err, &mysqlErr)
		require.Equal(t, uint16(moerr.ER_LOCK_NOWAIT), mysqlErr.MySQLCode(),
			"the settled conflict must surface to SQL as MySQL 3572 / HY000")
		require.Equal(t, txnID, proc.GetTxnOperator().Txn().ID,
			"the failed NOWAIT statement must leave the explicit transaction active")

		// A later ordinary operation in the same transaction still succeeds,
		// and both earlier and later Shared grants remain owned until txn end.
		require.NoError(t, lockOne(43, false))
		for _, value := range []int32{41, 43} {
			_, probeErr := service.Lock(
				proc.Ctx,
				tableID,
				[][]byte{keyFor(value)},
				[]byte("nowait-3572-probe"),
				lock.LockOptions{
					Granularity: lock.Granularity_Row,
					Mode:        lock.LockMode_Exclusive,
					Policy:      lock.WaitPolicy_FastFail,
				},
			)
			require.ErrorIs(t, probeErr, lockservice.ErrLockConflict,
				"the same transaction must keep its valid Shared grants")
		}
		require.NoError(t, service.Unlock(proc.Ctx, []byte("nowait-3572-probe"), timestamp.Timestamp{}))
	})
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

func TestLockOpDefinitionChangeRebuildsBeforeRefreshExpression(t *testing.T) {
	timestampWaiter := immediateLockTimestampWaiter{}

	runLockNonBlockingOpTest(
		t,
		[]uint64{1},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			runtime.SetupServiceRuntimeTestingContext(proc.GetService())
			testingContext := runtime.MustGetTestingContext(proc.GetService())
			testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
			defer testingContext.SetBeforeLockFunc(nil)
			testingContext.SetAdjustLockResultFunc(func(_ []byte, _ uint64, result *lock.Result) {
				marker := proc.GetTxnOperator().Txn().SnapshotTS.Next()
				result.Timestamp = marker
				result.TableDefChangedAt = &marker
			})
			defer testingContext.SetAdjustLockResultFunc(nil)

			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = func(
				_ *process.Process,
				_ engine.Relation,
				_ process.Analyzer,
				_ uint64,
				_ engine.Engine,
				_ *batch.Batch,
				_ int32,
				_ int32,
				_, _ timestamp.Timestamp,
			) (bool, error) {
				t.Fatal("definition-change fence must bypass row-version scanning")
				return false, nil
			}

			_, err := vm.Exec(arg, proc)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
			require.True(t, arg.ctr.defChanged)
		},
		client.WithTimestampWaiter(timestampWaiter),
		client.WithEnableRefreshExpression(),
	)
}

func TestLockOpDefinitionFenceUsesPlanSnapshotAcrossTargets(t *testing.T) {
	runLockNonBlockingOpTest(
		t,
		[]uint64{1, 2},
		[][]int32{{1}, {2}},
		func(proc *process.Process, arg *LockOp) {
			runtime.SetupServiceRuntimeTestingContext(proc.GetService())
			testingContext := runtime.MustGetTestingContext(proc.GetService())
			statementSnapshot := proc.GetTxnOperator().Txn().SnapshotTS
			definitionFence := statementSnapshot.Next()
			proc.SetPlanSnapshotTS(statementSnapshot)

			testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
			defer testingContext.SetBeforeLockFunc(nil)
			testingContext.SetAdjustLockResultFunc(func(_ []byte, tableID uint64, result *lock.Result) {
				result.NewLockAdd = true
				result.HasConflict = false
				result.Timestamp = definitionFence
				if tableID == 2 {
					result.TableDefChangedAt = &definitionFence
				}
			})
			defer testingContext.SetAdjustLockResultFunc(nil)

			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = func(
				_ *process.Process,
				_ engine.Relation,
				_ process.Analyzer,
				tableID uint64,
				_ engine.Engine,
				_ *batch.Batch,
				_ int32,
				_ int32,
				_, _ timestamp.Timestamp,
			) (bool, error) {
				// The first target advances the mutable RC snapshot to the DDL
				// fence. The second target must still compare that fence with
				// the snapshot used to bind the plan.
				return tableID == 1, nil
			}

			_, err := vm.Exec(arg, proc)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
			require.True(t, arg.ctr.defChanged)
			require.False(t, proc.GetTxnOperator().Txn().SnapshotTS.Less(definitionFence))
		},
		client.WithTimestampWaiter(immediateLockTimestampWaiter{}),
		client.WithEnableRefreshExpression(),
	)
}

func TestLockOpDefinitionFenceAcceptsPlanAtFence(t *testing.T) {
	runLockNonBlockingOpTest(
		t,
		[]uint64{1},
		[][]int32{{1}},
		func(proc *process.Process, arg *LockOp) {
			runtime.SetupServiceRuntimeTestingContext(proc.GetService())
			testingContext := runtime.MustGetTestingContext(proc.GetService())
			planSnapshot := proc.GetTxnOperator().Txn().SnapshotTS.Next()
			proc.GetTxnOperator().SetSnapshotTS(planSnapshot)
			proc.SetPlanSnapshotTS(planSnapshot)

			testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
			defer testingContext.SetBeforeLockFunc(nil)
			testingContext.SetAdjustLockResultFunc(func(_ []byte, _ uint64, result *lock.Result) {
				result.NewLockAdd = true
				result.HasConflict = false
				result.Timestamp = planSnapshot.Prev()
				result.TableDefChangedAt = &planSnapshot
			})
			defer testingContext.SetAdjustLockResultFunc(nil)

			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = func(
				_ *process.Process,
				_ engine.Relation,
				_ process.Analyzer,
				_ uint64,
				_ engine.Engine,
				_ *batch.Batch,
				_ int32,
				_ int32,
				_, _ timestamp.Timestamp,
			) (bool, error) {
				t.Fatal("a lock result older than the current snapshot must not scan")
				return false, nil
			}

			_, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.False(t, arg.ctr.defChanged)

			resetChildren(arg, nil)
			_, err = vm.Exec(arg, proc)
			require.NoError(t, err)
		},
	)
}

func TestLockOpRowVersionScanUsesCurrentSnapshotAcrossTargets(t *testing.T) {
	runLockNonBlockingOpTest(
		t,
		[]uint64{1, 2},
		[][]int32{{1}, {2}},
		func(proc *process.Process, arg *LockOp) {
			runtime.SetupServiceRuntimeTestingContext(proc.GetService())
			testingContext := runtime.MustGetTestingContext(proc.GetService())
			planSnapshot := proc.GetTxnOperator().Txn().SnapshotTS
			firstCommit := planSnapshot.Next()
			secondCommit := firstCommit.Next().Next()
			proc.SetPlanSnapshotTS(planSnapshot)

			testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
			defer testingContext.SetBeforeLockFunc(nil)
			testingContext.SetAdjustLockResultFunc(func(_ []byte, tableID uint64, result *lock.Result) {
				result.NewLockAdd = true
				result.HasConflict = false
				if tableID == 1 {
					result.Timestamp = firstCommit
				} else {
					result.Timestamp = secondCommit
				}
			})
			defer testingContext.SetAdjustLockResultFunc(nil)

			require.NoError(t, arg.Prepare(proc))
			secondTargetScanned := false
			arg.ctr.hasNewVersionInRange = func(
				_ *process.Process,
				_ engine.Relation,
				_ process.Analyzer,
				tableID uint64,
				_ engine.Engine,
				_ *batch.Batch,
				_ int32,
				_ int32,
				from, to timestamp.Timestamp,
			) (bool, error) {
				if tableID == 1 {
					return true, nil
				}
				// Definition fences use the immutable plan snapshot, but an
				// ordinary version scan must start at the refreshed transaction
				// snapshot to avoid rescanning an ever-growing historical range.
				require.Equal(t, proc.GetTxnOperator().Txn().SnapshotTS, from)
				require.True(t, from.Less(to))
				secondTargetScanned = true
				return false, nil
			}

			_, err := vm.Exec(arg, proc)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), err)
			require.True(t, secondTargetScanned)
			require.False(t, arg.ctr.defChanged)
		},
		client.WithTimestampWaiter(immediateLockTimestampWaiter{}),
	)
}

func TestLockOpAbortedDefinitionChangeDoesNotRebuild(t *testing.T) {
	runLockNonBlockingOpTest(
		t,
		[]uint64{1},
		[][]int32{{0, 1, 2}},
		func(proc *process.Process, arg *LockOp) {
			runtime.SetupServiceRuntimeTestingContext(proc.GetService())
			testingContext := runtime.MustGetTestingContext(proc.GetService())
			testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
			defer testingContext.SetBeforeLockFunc(nil)
			testingContext.SetAdjustLockResultFunc(func(_ []byte, _ uint64, result *lock.Result) {
				result.TableDefChanged = true
				result.HasConflict = true
				result.HasPrevCommit = false
				result.Timestamp = proc.GetTxnOperator().Txn().SnapshotTS.Next()
			})
			defer testingContext.SetAdjustLockResultFunc(nil)

			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = func(
				_ *process.Process,
				_ engine.Relation,
				_ process.Analyzer,
				_ uint64,
				_ engine.Engine,
				_ *batch.Batch,
				_ int32,
				_ int32,
				_, _ timestamp.Timestamp,
			) (bool, error) {
				return false, nil
			}

			_, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.False(t, arg.ctr.defChanged)

			resetChildren(arg, nil)
			_, err = vm.Exec(arg, proc)
			require.NoError(t, err)
		},
		client.WithTimestampWaiter(immediateLockTimestampWaiter{}),
	)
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

				vec := vector.NewVec(pkType, proc.Mp())
				vector.AppendFixedList(vec, values[idx], nil, proc.Mp())
				bat.Vecs[offset] = vec

				vec = vector.NewVec(tsType, proc.Mp())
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
	t testing.TB,
	fn func(*process.Process),
	opts ...client.TxnClientCreateOption) {
	runLockOpTestWithTxnOptions(t, fn, nil, opts...)
}

func runLockOpTestWithTxnOptions(
	t testing.TB,
	fn func(*process.Process),
	txnOptions []client.TxnOption,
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
					txnOp, err := c.New(ctx, timestamp.Timestamp{}, txnOptions...)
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

func int32LockTestKey(value int32) []byte {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt32(value)
	return bytes.Clone(packer.Bytes())
}

func lockTestRows(proc *process.Process, tableID uint64, rows [][]byte, txnID []byte,
	mode lock.LockMode, policy lock.WaitPolicy) (lock.Result, error) {
	return proc.GetLockService().Lock(proc.Ctx, tableID, rows, txnID,
		lock.LockOptions{Granularity: lock.Granularity_Row, Mode: mode, Policy: policy})
}

func makeLockTestInt32Batch(proc *process.Process, columns ...[]int32) *batch.Batch {
	bat := batch.NewWithSize(len(columns))
	for i, values := range columns {
		bat.Vecs[i] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	}
	bat.SetRowCount(len(columns[0]))
	return bat
}

func TestLockOpSkipLockedFiltersRowsAndContinuesAfterAllSkippedBatch(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const tableID = uint64(753)
		foreignTxn := []byte("skip-locked-holder")
		service := proc.GetLockService()
		for _, value := range []int32{2, 4} {
			_, err := lockTestRows(proc, tableID, [][]byte{int32LockTestKey(value)}, foreignTxn,
				lock.LockMode_Exclusive, lock.WaitPolicy_Wait)
			require.NoError(t, err)
		}
		defer func() {
			require.NoError(t, service.Unlock(proc.Ctx, foreignTxn, timestamp.Timestamp{}))
		}()

		makeBatch := func(values []int32) *batch.Batch {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
			payload := make([]int32, len(values))
			for i, value := range values {
				payload[i] = value * 10
			}
			bat.Vecs[1] = testutil.MakeInt32Vector(payload, nil, proc.Mp())
			bat.SetRowCount(len(values))
			return bat
		}
		first := makeBatch([]int32{1, 2, 3})
		allSkipped := makeBatch([]int32{4})
		last := makeBatch([]int32{5})
		defer first.Clean(proc.Mp())
		defer allSkipped.Clean(proc.Mp())
		defer last.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, allSkipped, last}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, []int32{1, 3}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
		require.Equal(t, []int32{10, 30}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[1]))
		require.Equal(t, []int32{1, 2, 3}, vector.MustFixedColWithTypeCheck[int32](first.Vecs[0]),
			"the candidate source batch must remain unchanged")

		// The second source batch has no admissible row. The operator must keep
		// pulling instead of returning a false EOF, then expose the next free row.
		result, err = vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, []int32{5}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))

		result, err = vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch)

		for _, value := range []int32{1, 3, 5} {
			_, err = lockTestRows(proc, tableID, [][]byte{int32LockTestKey(value)}, []byte("skip-locked-probe"),
				lock.LockMode_Exclusive, lock.WaitPolicy_FastFail)
			require.ErrorIs(t, err, lockservice.ErrLockConflict,
				"each returned tuple must retain its actual Shared lock")
		}
		require.NoError(t, service.Unlock(proc.Ctx, []byte("skip-locked-probe"), timestamp.Timestamp{}))
	})
}

func TestLockOpSkipLockedAllSkippedNonTerminalDoesNotAllocateOutput(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const tableID = uint64(884)
		service := proc.GetLockService()
		holder := []byte("skip-locked-copy-holder")
		keys := [][]byte{int32LockTestKey(7), int32LockTestKey(8)}
		_, err := lockTestRows(proc, tableID, keys, holder,
			lock.LockMode_Exclusive, lock.WaitPolicy_Wait)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, service.Unlock(proc.Ctx, holder, timestamp.Timestamp{}))
		}()

		input := makeLockTestInt32Batch(proc, []int32{7, 8}, []int32{70, 80})
		defer input.Clean(proc.Mp())
		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		// Warm the reusable selection so its one-time allocation cannot hide the
		// output copy made by the unfixed operator.
		require.NoError(t, arg.ctr.accepted.InitWithSize(int64(input.RowCount()), proc.Mp()))
		stats := proc.Mp().Stats()
		beforeAllocs := stats.NumAlloc.Load()
		beforeBytes := stats.NumAllocBytes.Load()
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch)
		require.Equal(t, beforeAllocs, stats.NumAlloc.Load(),
			"an all-skipped nonterminal batch must not allocate an output copy")
		require.Equal(t, beforeBytes, stats.NumAllocBytes.Load(),
			"an all-skipped nonterminal batch must not copy vector storage")
	})
}

type skipLockedBenchmarkInput struct {
	*colexec.MockOperator
	batches []*batch.Batch
	status  vm.ExecStatus
	current int
}

func (input *skipLockedBenchmarkInput) Call(_ *process.Process) (vm.CallResult, error) {
	if input.current >= len(input.batches) {
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	result := vm.NewCallResult()
	result.Batch = input.batches[input.current]
	result.Status = input.status
	input.current++
	return result, nil
}

func BenchmarkLockOpSkipLocked(b *testing.B) {
	for _, scenario := range []struct {
		name    string
		mixed   bool
		last    bool
		status  vm.ExecStatus
		wantRow int
	}{
		{name: "all_skipped_nonterminal", status: vm.ExecNext, wantRow: 0},
		{name: "mixed", mixed: true, status: vm.ExecNext, wantRow: 1},
		{name: "terminal_last", last: true, status: vm.ExecNext, wantRow: 0},
		{name: "terminal_exec_stop", status: vm.ExecStop, wantRow: 0},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			runLockOpTest(b, func(proc *process.Process) {
				const (
					tableID = uint64(885)
					rows    = 1024
				)
				service := proc.GetLockService()
				holder := []byte("skip-locked-benchmark-holder")
				lockedKeys := make([][]byte, 0, rows-1)
				for value := int32(0); value < rows-1; value++ {
					lockedKeys = append(lockedKeys, int32LockTestKey(value))
				}
				_, err := lockTestRows(proc, tableID, lockedKeys, holder,
					lock.LockMode_Exclusive, lock.WaitPolicy_Wait)
				require.NoError(b, err)
				defer func() {
					require.NoError(b, service.Unlock(proc.Ctx, holder, timestamp.Timestamp{}))
				}()

				rowCount := rows - 1
				if scenario.mixed {
					rowCount = rows
				}
				values := make([]int32, rowCount)
				payload := make([]string, rowCount)
				padding := string(bytes.Repeat([]byte{'x'}, 2048))
				for i := range values {
					values[i] = int32(i)
					payload[i] = padding
				}
				input := batch.NewWithSize(2)
				input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
				input.Vecs[1] = testutil.MakeVarcharVector(payload, nil, proc.Mp())
				input.SetRowCount(rowCount)
				if scenario.last {
					input.SetLast()
				}
				defer input.Clean(proc.Mp())

				child := &skipLockedBenchmarkInput{
					MockOperator: colexec.NewMockOperator(),
					batches:      []*batch.Batch{input},
					status:       scenario.status,
				}
				arg := NewArgumentByEngine(nil)
				defer arg.Free(proc, false, nil)
				arg.AddLockTargetWithPolicy(
					tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
					-1, -1, nil, false, false, true,
				)
				arg.AppendChild(child)
				require.NoError(b, arg.Prepare(proc))
				arg.ctr.hasNewVersionInRange = testFunc

				checkResult := func(result vm.CallResult, err error) {
					if err != nil {
						b.Fatal(err)
					}
					if !scenario.mixed && !scenario.last && scenario.status != vm.ExecStop {
						if result.Batch != nil {
							b.Fatalf("expected the all-skipped stream to reach EOF, got %d rows", result.Batch.RowCount())
						}
						if result.Status != vm.ExecStop {
							b.Fatalf("expected all-skipped EOF status %v, got %v", vm.ExecStop, result.Status)
						}
						return
					}
					if result.Batch == nil {
						b.Fatal("unexpected nil result batch")
					}
					if result.Batch.RowCount() != scenario.wantRow {
						b.Fatalf("unexpected result batch: rows=%d want=%d", result.Batch.RowCount(), scenario.wantRow)
					}
					if result.Status != scenario.status {
						b.Fatalf("unexpected result status: got=%v want=%v", result.Status, scenario.status)
					}
					if result.Batch.Last() != scenario.last {
						b.Fatalf("unexpected Last marker: got=%v want=%v", result.Batch.Last(), scenario.last)
					}
				}

				// Warm the reusable selection and establish the expected output owner.
				checkResult(vm.Exec(arg, proc))
				stats := proc.Mp().Stats()
				beforeAllocs := stats.NumAlloc.Load()
				beforeBytes := stats.NumAllocBytes.Load()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					child.current = 0
					checkResult(vm.Exec(arg, proc))
				}
				b.StopTimer()
				b.ReportMetric(float64(stats.NumAllocBytes.Load()-beforeBytes)/float64(b.N), "mpool-B/op")
				b.ReportMetric(float64(stats.NumAlloc.Load()-beforeAllocs)/float64(b.N), "mpool-allocs/op")
			})
		})
	}
}

func TestLockOpSkipLockedAllSkippedEOFDoesNotSynthesizeLockRows(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const tableID = uint64(754)
		service := proc.GetLockService()
		holder := []byte("skip-locked-eof-holder")
		_, err := lockTestRows(proc, tableID, [][]byte{int32LockTestKey(7)}, holder,
			lock.LockMode_Exclusive, lock.WaitPolicy_Wait)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, service.Unlock(proc.Ctx, holder, timestamp.Timestamp{}))
		}()

		input := makeLockTestInt32Batch(proc, []int32{7})
		defer input.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, plan2.MakePlan2Int32ConstExprWithType(99), true, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch, "the all-skipped stream should reach child EOF")

		// The lockRows/lockTableAtTheEnd metadata is intentionally ignored by
		// ShareSkip: no absent-key or table grant may be synthesized at EOF.
		_, err = lockTestRows(proc, tableID, [][]byte{int32LockTestKey(99)}, []byte("skip-locked-eof-probe"),
			lock.LockMode_Exclusive, lock.WaitPolicy_FastFail)
		require.NoError(t, err)
		require.NoError(t, service.Unlock(proc.Ctx, []byte("skip-locked-eof-probe"), timestamp.Timestamp{}))
	})
}

func TestLockOpSkipLockedAllowsCompatibleSharedHolder(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const tableID = uint64(755)
		service := proc.GetLockService()
		row := int32LockTestKey(9)
		sharedHolder := []byte("skip-locked-shared-holder")
		_, err := lockTestRows(proc, tableID, [][]byte{row}, sharedHolder,
			lock.LockMode_Shared, lock.WaitPolicy_Wait)
		require.NoError(t, err)
		defer func() { require.NoError(t, service.Unlock(proc.Ctx, sharedHolder, timestamp.Timestamp{})) }()

		input := makeLockTestInt32Batch(proc, []int32{9})
		defer input.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, []int32{9}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))

		// The result's Shared grant is compatible with another Shared owner but
		// blocks an Exclusive request, matching FOR SHARE rather than a queue claim.
		_, err = lockTestRows(proc, tableID, [][]byte{row}, []byte("skip-locked-shared-probe"),
			lock.LockMode_Shared, lock.WaitPolicy_FastFail)
		require.NoError(t, err)
		require.NoError(t, service.Unlock(proc.Ctx, []byte("skip-locked-shared-probe"), timestamp.Timestamp{}))

		_, err = lockTestRows(proc, tableID, [][]byte{row}, []byte("skip-locked-exclusive-probe"),
			lock.LockMode_Exclusive, lock.WaitPolicy_FastFail)
		require.ErrorIs(t, err, lockservice.ErrLockConflict)
		require.NoError(t, service.Unlock(proc.Ctx, []byte("skip-locked-exclusive-probe"), timestamp.Timestamp{}))
	})
}

func TestLockOpSkipLockedRetryIsReturnedBeforePublishingPrefix(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const tableID = uint64(756)
		runtime.SetupServiceRuntimeTestingContext(proc.GetService())
		testingContext := runtime.MustGetTestingContext(proc.GetService())
		testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
		defer testingContext.SetBeforeLockFunc(nil)
		statementSnapshot := proc.GetTxnOperator().Txn().SnapshotTS
		testingContext.SetAdjustLockResultFunc(func(_ []byte, _ uint64, result *lock.Result) {
			result.NewLockAdd = true
			result.HasConflict = false
			result.Timestamp = statementSnapshot.Next()
		})
		defer testingContext.SetAdjustLockResultFunc(nil)

		input := makeLockTestInt32Batch(proc, []int32{1, 2})
		defer input.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = func(
			_ *process.Process,
			_ engine.Relation,
			_ process.Analyzer,
			_ uint64,
			_ engine.Engine,
			bat *batch.Batch,
			_ int32,
			_ int32,
			_, _ timestamp.Timestamp,
		) (bool, error) {
			// The first row is a valid prefix; the second simulates a newer RC
			// version discovered during the same pull. A downstream LIMIT 1 must
			// not make that prefix observable before the retry bubbles up.
			return vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0])[0] == 2, nil
		}

		limit := limitop.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
		defer limit.Free(proc, false, nil)
		limit.AppendChild(arg)
		require.NoError(t, limit.Prepare(proc))

		// Exercise production LIMIT over a two-row batch: the second row requests
		// an RC refresh, so LockOp must return retry before LIMIT can publish row 1.
		result, err := vm.Exec(limit, proc)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
		require.Nil(t, result.Batch, "retrying rows must not be returned to a consumer")
		require.True(t, moerr.IsMoErrCode(arg.ctr.retryError, moerr.ErrTxnNeedRetry))
	}, client.WithTimestampWaiter(immediateLockTimestampWaiter{}))
}

func TestLockOpSkipLockedPreservesRefreshBeforeLaterTargetConflict(t *testing.T) {
	testSkipLockedRetryBeforeTargetConflict(t, false)
}

func TestLockOpSkipLockedPreservesDefinitionChangeBeforeLaterTargetConflict(t *testing.T) {
	testSkipLockedRetryBeforeTargetConflict(t, true)
}

func testSkipLockedRetryBeforeTargetConflict(t *testing.T, definitionChange bool) {
	t.Helper()
	runLockOpTest(t, func(proc *process.Process) {
		const firstTableID = uint64(878)
		const secondTableID = uint64(879)
		service := proc.GetLockService()

		rowOneKey := int32LockTestKey(1)
		holderTxnID := []byte("f6-second-target-holder")
		_, err := lockTestRows(proc, secondTableID, [][]byte{rowOneKey}, holderTxnID,
			lock.LockMode_Exclusive, lock.WaitPolicy_Wait)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, service.Unlock(proc.Ctx, holderTxnID, timestamp.Timestamp{}))
		}()

		runtime.SetupServiceRuntimeTestingContext(proc.GetService())
		testingContext := runtime.MustGetTestingContext(proc.GetService())
		testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
		defer testingContext.SetBeforeLockFunc(nil)
		statementSnapshot := proc.GetTxnOperator().Txn().SnapshotTS
		if definitionChange {
			proc.SetPlanSnapshotTS(statementSnapshot)
		}
		fence := statementSnapshot.Next()
		adjusted := false
		testingContext.SetAdjustLockResultFunc(func(_ []byte, tableID uint64, result *lock.Result) {
			if tableID == firstTableID {
				adjusted = true
				// Preserve the real Shared grant while reporting a newer row or definition.
				result.NewLockAdd = true
				result.HasConflict = false
				result.Timestamp = fence
				if definitionChange {
					result.TableDefChangedAt = &fence
				}
			}
		})
		defer testingContext.SetAdjustLockResultFunc(nil)

		var input *batch.Batch
		if definitionChange {
			input = makeLockTestInt32Batch(proc, []int32{1}, []int32{1})
		} else {
			input = makeLockTestInt32Batch(proc, []int32{1, 2}, []int32{1, 2}, []int32{101, 202})
		}
		defer input.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			firstTableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AddLockTargetWithPolicy(
			secondTableID, nil, lock.LockMode_Shared, 1, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = func(
			_ *process.Process,
			_ engine.Relation,
			_ process.Analyzer,
			tableID uint64,
			_ engine.Engine,
			bat *batch.Batch,
			_ int32,
			_ int32,
			_, _ timestamp.Timestamp,
		) (bool, error) {
			if definitionChange {
				t.Fatal("definition-change fence must bypass row-version scanning")
			}
			return tableID == firstTableID &&
				vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0])[0] == 1, nil
		}

		var operator vm.Operator = arg
		if !definitionChange {
			limit := limitop.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
			defer limit.Free(proc, false, nil)
			limit.AppendChild(arg)
			require.NoError(t, limit.Prepare(proc))
			operator = limit
		}
		result, err := vm.Exec(operator, proc)
		require.True(t, adjusted, "the first-target retry injection must actually run")
		require.Error(t, err)
		if definitionChange {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
		}
		require.Nil(t, result.Batch, "a later conflict must not hide the earlier target's retry")

		if !definitionChange {
			// The first target's Shared grant is retained until transaction cleanup;
			// retrying must not silently release a partial target prefix.
			_, err = lockTestRows(proc, firstTableID, [][]byte{rowOneKey}, []byte("f6-first-target-prefix-probe"),
				lock.LockMode_Exclusive, lock.WaitPolicy_FastFail)
			require.ErrorIs(t, err, lockservice.ErrLockConflict,
				"the first target's actual grant remains owned while the retry propagates")
			require.NoError(t, service.Unlock(
				proc.Ctx, []byte("f6-first-target-prefix-probe"), timestamp.Timestamp{}))
		}
	}, client.WithTimestampWaiter(immediateLockTimestampWaiter{}))
}

func TestLockOpSkipLockedFatalLaterTargetErrorWinsOverPendingRetry(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		const firstTableID = uint64(882)
		const secondTableID = uint64(883)
		runtime.SetupServiceRuntimeTestingContext(proc.GetService())
		testingContext := runtime.MustGetTestingContext(proc.GetService())
		testingContext.SetBeforeLockFunc(func(_ []byte, _ uint64) {})
		defer testingContext.SetBeforeLockFunc(nil)

		statementSnapshot := proc.GetTxnOperator().Txn().SnapshotTS
		firstCommit := statementSnapshot.Next()
		secondCommit := firstCommit.Next().Next()
		testingContext.SetAdjustLockResultFunc(func(_ []byte, tableID uint64, result *lock.Result) {
			result.NewLockAdd = true
			result.HasConflict = false
			if tableID == firstTableID {
				result.Timestamp = firstCommit
			} else if tableID == secondTableID {
				result.Timestamp = secondCommit
			}
		})
		defer testingContext.SetAdjustLockResultFunc(nil)

		input := makeLockTestInt32Batch(proc, []int32{1}, []int32{1})
		defer input.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			firstTableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AddLockTargetWithPolicy(
			secondTableID, nil, lock.LockMode_Shared, 1, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		fatalErr := errors.New("later target's row-version probe failed")
		arg.ctr.hasNewVersionInRange = func(
			_ *process.Process,
			_ engine.Relation,
			_ process.Analyzer,
			tableID uint64,
			_ engine.Engine,
			_ *batch.Batch,
			_ int32,
			_ int32,
			_, _ timestamp.Timestamp,
		) (bool, error) {
			if tableID == firstTableID {
				return true, nil
			}
			return false, fatalErr
		}

		limit := limitop.NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
		defer limit.Free(proc, false, nil)
		limit.AppendChild(arg)
		require.NoError(t, limit.Prepare(proc))

		_, err := vm.Exec(limit, proc)
		require.ErrorIs(t, err, fatalErr,
			"a fatal later-target failure must retain priority over an earlier pending retry")
		require.ErrorIs(t, arg.ctr.retryError, retryError,
			"the first target's retry stays recorded but must not mask the fatal result")
	}, client.WithTimestampWaiter(immediateLockTimestampWaiter{}))
}

func TestLockOpSkipLockedResetReleasesBorrowedOutput(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		input := makeLockTestInt32Batch(proc, []int32{1})
		defer input.Clean(proc.Mp())
		inputOwnedBytes := proc.Mp().CurrNB() + proc.Mp().OnHeapCurrNB()

		arg := NewArgumentByEngine(nil)
		defer arg.Free(proc, false, nil)
		arg.AddLockTargetWithPolicy(
			uint64(758), nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, []int32{1}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
		outputOwnedBytes := proc.Mp().CurrNB() + proc.Mp().OnHeapCurrNB()
		require.Greater(t, outputOwnedBytes, inputOwnedBytes,
			"the returned copy stays owned while a consumer borrows it")

		arg.Reset(proc, false, nil)
		require.Equal(t, inputOwnedBytes,
			proc.Mp().CurrNB()+proc.Mp().OnHeapCurrNB(),
			"Reset must reclaim the output without requiring consumer Clean")
	})
}

func TestLockOpSkipLockedFreeReleasesBorrowedOutput(t *testing.T) {
	runLockOpTest(t, func(proc *process.Process) {
		input := makeLockTestInt32Batch(proc, []int32{1})
		defer input.Clean(proc.Mp())
		inputOwnedBytes := proc.Mp().CurrNB() + proc.Mp().OnHeapCurrNB()

		arg := NewArgumentByEngine(nil)
		freed := false
		defer func() {
			if !freed {
				arg.Free(proc, false, nil)
			}
		}()
		arg.AddLockTargetWithPolicy(
			uint64(759), nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
			-1, -1, nil, false, false, true,
		)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, arg.Prepare(proc))
		arg.ctr.hasNewVersionInRange = testFunc

		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, []int32{1}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
		require.Greater(t, proc.Mp().CurrNB()+proc.Mp().OnHeapCurrNB(), inputOwnedBytes)

		arg.Free(proc, false, nil)
		freed = true
		require.Equal(t, inputOwnedBytes, proc.Mp().CurrNB()+proc.Mp().OnHeapCurrNB(),
			"Free must reclaim the output without requiring consumer Clean")
	})
}

func TestLockOpSkipLockedCannotSilentlyHonorTransactionLockSkip(t *testing.T) {
	const tableID = uint64(757)
	runLockOpTestWithTxnOptions(
		t,
		func(proc *process.Process) {
			input := makeLockTestInt32Batch(proc, []int32{9})
			defer input.Clean(proc.Mp())

			arg := NewArgumentByEngine(nil)
			defer arg.Free(proc, false, nil)
			arg.AddLockTargetWithPolicy(
				tableID, nil, lock.LockMode_Shared, 0, types.T_int32.ToType(),
				-1, -1, nil, false, false, true,
			)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			_, err := vm.Exec(arg, proc)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported),
				"a transaction-level skipped-lock optimization must not return an unlocked tuple")
		},
		[]client.TxnOption{client.WithTxnSkipLock(
			[]uint64{tableID}, []lock.LockMode{lock.LockMode_Shared},
		)},
	)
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

func TestClassifyLockRetryMemoryPressure(t *testing.T) {
	cases := []struct {
		name                    string
		host, cgroup, available uint64
		measured                bool
		want                    lockRetryMemoryPressureLevel
	}{
		{"unmeasured", 1000, 0, 0, false, lockRetryMemoryPressureNormal},
		{"unknown", 0, ^uint64(0), 0, true, lockRetryMemoryPressureNormal},
		{"normal", 1000, 0, 201, true, lockRetryMemoryPressureNormal},
		{"high boundary", 1000, 0, 200, true, lockRetryMemoryPressureHigh},
		{"below critical", 1000, 0, 101, true, lockRetryMemoryPressureHigh},
		{"critical boundary", 1000, 0, 100, true, lockRetryMemoryPressureCritical},
		{"exhausted", 1000, 0, 0, true, lockRetryMemoryPressureCritical},
		{"cgroup headroom", 32000, 1000, 800, true, lockRetryMemoryPressureNormal},
		{"cgroup critical", 32000, 1000, 100, true, lockRetryMemoryPressureCritical},
		{"cgroup only", 0, 1000, 100, true, lockRetryMemoryPressureCritical},
		{"clamped", 1000, 0, 2000, true, lockRetryMemoryPressureNormal},
		{"unlimited", 1000, ^uint64(0), 100, true, lockRetryMemoryPressureCritical},
		{"rounded high", 1001, 0, 201, true, lockRetryMemoryPressureHigh},
		{"rounded normal", 1001, 0, 202, true, lockRetryMemoryPressureNormal},
		{"large", uint64(1) << 60, 0, uint64(1) << 60, true, lockRetryMemoryPressureNormal},
		{"large exhausted", uint64(1) << 60, 0, 0, true, lockRetryMemoryPressureCritical},
		{"cache heavy host", 33368911872, 0, 26068365312, true, lockRetryMemoryPressureNormal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, classifyLockRetryMemoryPressure(tc.host, tc.cgroup, tc.available, tc.measured))
		})
	}
}

func TestSequenceLockDeadlineAcrossRefresh(t *testing.T) {
	ctx := process.WithSequenceLockBudget(context.Background(), 0)
	start := time.Now()
	first, err := applyLockWaitDeadline(ctx, lock.LockOptions{}, 0, time.Minute, start)
	require.NoError(t, err)
	retry, err := applyLockWaitDeadline(ctx, lock.LockOptions{}, 0, time.Minute, start.Add(45*time.Second))
	require.NoError(t, err)
	require.Equal(t, first.LockWaitDeadline, retry.LockWaitDeadline)
	require.Equal(t, start.Add(time.Minute).UnixNano(), retry.LockWaitDeadline)
	earlier := start.Add(50 * time.Second).UnixNano()
	shorter, err := applyLockWaitDeadline(ctx, lock.LockOptions{}, earlier, time.Minute, start.Add(45*time.Second))
	require.NoError(t, err)
	require.Equal(t, earlier, shorter.LockWaitDeadline)

	expired := process.WithSequenceLockBudget(context.Background(), 0)
	_, err = applyLockWaitDeadline(expired, lock.LockOptions{}, 0, time.Minute, start.Add(-2*time.Minute))
	require.ErrorIs(t, err, lockservice.ErrLockTimeout)
	_, err = applyLockWaitDeadline(expired, lock.LockOptions{}, 0, time.Minute, start)
	require.ErrorIs(t, err, lockservice.ErrLockTimeout)
}

func TestRefreshedLockRouteBackoff(t *testing.T) {
	old := getLockRetryMemoryPressureLevel
	defer func() { getLockRetryMemoryPressureLevel = old }()
	level := lockRetryMemoryPressureNormal
	getLockRetryMemoryPressureLevel = func() lockRetryMemoryPressureLevel { return level }
	var state lockRetryState
	wait, ok := getRetryWaitDuration(lockservice.ErrLockRouteRefreshed, &state)
	require.True(t, ok)
	require.Zero(t, wait)
	deadline := state.backendRetryDeadline
	require.False(t, deadline.IsZero())
	wait, ok = getRetryWaitDuration(lockservice.ErrLockRouteRefreshed, &state)
	require.True(t, ok)
	require.Positive(t, wait)
	require.Equal(t, deadline, state.backendRetryDeadline)
	wait, ok = getRetryWaitDuration(moerr.NewLockTableBindChangedNoCtx(), &lockRetryState{})
	require.True(t, ok)
	require.Positive(t, wait)
	level = lockRetryMemoryPressureHigh
	wait, ok = getRetryWaitDuration(lockservice.ErrLockRouteRefreshed, &lockRetryState{})
	require.True(t, ok)
	require.Positive(t, wait)
	level = lockRetryMemoryPressureCritical
	_, ok = getRetryWaitDuration(lockservice.ErrLockRouteRefreshed, &lockRetryState{})
	require.False(t, ok)
}
