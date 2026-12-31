// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type fallbackTestRunner struct {
	runFn func(uint64) (*util.RunResult, error)
}

func (r *fallbackTestRunner) Run(ts uint64) (*util.RunResult, error) {
	return r.runFn(ts)
}

// fallbackTestWrapper wraps a real *TxnComputationWrapper so tests exercise real
// AST ownership, freeStmt(), installPreparedExecutionStatement(), GetAst(),
// SchedulingSQL(), and Free() while injecting deterministic Compile/Run outcomes.
type fallbackTestWrapper struct {
	*TxnComputationWrapper
	compileFn func(execCtx *ExecCtx, fill func(*batch.Batch, *perfcounter.CounterSet) error) (any, error)
	freed     atomic.Int32
}

func (w *fallbackTestWrapper) Compile(any any, fill func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
	return w.compileFn(any.(*ExecCtx), fill)
}

func (w *fallbackTestWrapper) Free() {
	w.freed.Add(1)
	w.TxnComputationWrapper.Free()
}

func (w *fallbackTestWrapper) RecordExecPlan(context.Context, *models.PhyPlan) error { return nil }

func (w *fallbackTestWrapper) RecordCompoundStmt(context.Context, statistic.StatsArray) error {
	return nil
}

func (w *fallbackTestWrapper) StatsCompositeSubStmtResource(context.Context) statistic.StatsArray {
	return statistic.StatsArray{}
}

func (w *fallbackTestWrapper) SetExplainBuffer(*bytes.Buffer) {}
func (w *fallbackTestWrapper) GetLoadTag() bool               { return false }

// fallbackStatusTxnOp extends testTxnOp with client.BoundedUnlockStatusProvider
// to exercise the live write offset and independent rollback/unlock outcomes.
type fallbackStatusTxnOp struct {
	*testTxnOp
	unlockStatus atomic.Uint32
	workspace    *fallbackWorkspace
	rollbackErr  error
	unlockErr    error
}

var _ client.BoundedUnlockStatusProvider = (*fallbackStatusTxnOp)(nil)

func newFallbackStatusTxnOp(id byte, status lockservice.BoundedUnlockStatus) *fallbackStatusTxnOp {
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{
		ID:        []byte{id, 1, 2, 3},
		Status:    txn.TxnStatus_Active,
		Mode:      txn.TxnMode_Pessimistic,
		Isolation: txn.TxnIsolation_RC,
	}
	res := &fallbackStatusTxnOp{testTxnOp: op, workspace: &fallbackWorkspace{testWorkspace: op.wp}}
	res.unlockStatus.Store(uint32(status))
	return res
}

func (op *fallbackStatusTxnOp) LastBoundedUnlockStatus() lockservice.BoundedUnlockStatus {
	return lockservice.BoundedUnlockStatus(op.unlockStatus.Load())
}

type fallbackWorkspace struct {
	*testWorkspace
	offset uint64
}

func (w *fallbackWorkspace) WriteOffset() uint64 { return w.offset }

func (op *fallbackStatusTxnOp) GetWorkspace() client.Workspace {
	if op.workspace == nil {
		return nil
	}
	return op.workspace
}

func (op *fallbackStatusTxnOp) Rollback(ctx context.Context) error {
	if op.workspace != nil {
		op.workspace.offset = 0
	}
	if err := op.testTxnOp.Rollback(ctx); err != nil {
		return err
	}
	if op.rollbackErr != nil {
		return errors.Join(op.rollbackErr, op.unlockErr)
	}
	return op.unlockErr
}

func (op *fallbackStatusTxnOp) RollbackFailedOnlyOnUnlock() bool {
	return op.unlockErr != nil && op.rollbackErr == nil
}

func setupTwoCNFallbackSession(
	t *testing.T,
	ctrl *gomock.Controller,
	origin lockservice.LockService,
) (*Session, func()) {
	t.Helper()
	ses := newTestSession(t)
	ses.SetFromRealUser(true)
	ses.SetDatabaseName("testdb")

	pu := getPu(ses.GetService())
	prevClient := pu.TxnClient
	prevTimeout := pu.SV.CreateTxnOpTimeout.Duration
	prevStorage := pu.StorageEngine
	prevSkipAuth := pu.SV.SkipCheckPrivilege
	pu.SV.CreateTxnOpTimeout.Duration = 5 * time.Second
	pu.SV.SkipCheckPrivilege = true

	realTxnClient := client.NewTxnClient(
		ses.GetService(),
		boundedUnlockNoopSender{},
		client.WithTimestampWaiter(boundedUnlockImmediateWaiter{}),
		client.WithLockService(origin),
		client.WithMaxActiveTxn(256),
	)
	realTxnClient.Resume()
	pu.TxnClient = realTxnClient

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, op client.TxnOperator) error {
			op.AddWorkspace(newBoundedUnlockTestWorkspace())
			return nil
		},
	).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: 5 * time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng
	pu.StorageEngine = eng

	cleanup := func() {
		ses.Close()
		require.NoError(t, realTxnClient.Close())
		pu.TxnClient = prevClient
		pu.SV.CreateTxnOpTimeout.Duration = prevTimeout
		pu.StorageEngine = prevStorage
		pu.SV.SkipCheckPrivilege = prevSkipAuth
	}
	return ses, cleanup
}

func lockRemoteTableKeyForTest(
	t *testing.T,
	ctx context.Context,
	origin lockservice.LockService,
	tableID uint64,
	op TxnOperator,
) {
	t.Helper()
	res, err := origin.Lock(ctx, tableID, [][]byte{{1}}, op.Txn().ID, lock.LockOptions{
		Granularity: lock.Granularity_Row,
		Mode:        lock.LockMode_Exclusive,
		Policy:      lock.WaitPolicy_Wait,
	})
	require.NoError(t, err)
	require.NoError(t, op.AddLockTable(res.LockedOn))
}

func stubGetComputationWrapper(
	t *testing.T,
	fn func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, ses *Session) ([]ComputationWrapper, error),
) {
	t.Helper()
	prev := GetComputationWrapper
	GetComputationWrapper = fn
	t.Cleanup(func() { GetComputationWrapper = prev })
}

func stubInstantAddFallbackAuth(
	t *testing.T,
	fn func(reqCtx context.Context, ses *Session, stmt tree.Statement) (statistic.StatsArray, error),
) {
	t.Helper()
	prev := instantAddCopyFallbackAuthFunc
	instantAddCopyFallbackAuthFunc = fn
	t.Cleanup(func() { instantAddCopyFallbackAuthFunc = prev })
}

func stubInstantAddFallbackUnlockWait(t *testing.T, wait time.Duration) {
	t.Helper()
	prev := instantAddCopyFallbackTxnUnlockWait
	instantAddCopyFallbackTxnUnlockWait = wait
	t.Cleanup(func() { instantAddCopyFallbackTxnUnlockWait = prev })
}

func TestInstantAddCopyFallbackPlainSQL(t *testing.T) {
	t.Run("inline released restarts clean T2 with ForceCopyAddColumn and re-authorization", func(t *testing.T) {
		lockservice.RunLockServicesForTest(
			zap.ErrorLevel,
			[]string{"fe-fb-plain-origin", "fe-fb-plain-owner"},
			time.Hour,
			func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
				origin, owner := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()

				const tableID = uint64(2511001)
				bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
				require.True(t, bind.Valid)

				ctrl := gomock.NewController(t)
				ses, cleanup := setupTwoCNFallbackSession(t, ctrl, origin)
				defer cleanup()

				origGCW := GetComputationWrapper
				var (
					mu             sync.Mutex
					attemptCount   int
					builtWrappers  []*fallbackTestWrapper
					txnIDs         [][]byte
					unlockWaits    []time.Duration
					forceCopyFlags []bool
					compilerForced []bool
					t1Released     bool
				)

				stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
					baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
					if err != nil {
						return nil, err
					}
					wrapped := make([]ComputationWrapper, len(baseCWs))
					for i, cw := range baseCWs {
						tcw := cw.(*TxnComputationWrapper)
						fw := &fallbackTestWrapper{TxnComputationWrapper: tcw}
						fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
							mu.Lock()
							attemptCount++
							attempt := attemptCount
							txnOp := s.GetTxnHandler().GetTxn()
							txnIDs = append(txnIDs, append([]byte(nil), txnOp.Txn().ID...))
							unlockWaits = append(unlockWaits, ec.txnOpt.txnUnlockWait)
							forceCopyFlags = append(forceCopyFlags, plan2.ForceCopyAddColumnRequested(ec.reqCtx))
							restore := propagateForceCopyAddColumn(ec.reqCtx, s.GetTxnCompileCtx())
							compilerForced = append(compilerForced, plan2.ForceCopyAddColumnRequested(s.GetTxnCompileCtx().GetContext()))
							restore()
							mu.Unlock()

							if attempt == 1 {
								lockRemoteTableKeyForTest(t, ctx, origin, tableID, txnOp)
								return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
									return nil, plan2.NewInstantAddCopyFallback("concurrent publication")
								}}, nil
							}
							// On T2, T1's remote exclusive lock must already be released inline:
							// prove an exclusive lock on the same key succeeds with FastFail.
							res, lockErr := origin.Lock(ctx, tableID, [][]byte{{1}}, txnOp.Txn().ID, lock.LockOptions{
								Granularity: lock.Granularity_Row,
								Mode:        lock.LockMode_Exclusive,
								Policy:      lock.WaitPolicy_FastFail,
							})
							require.NoError(t, lockErr)
							require.NoError(t, txnOp.AddLockTable(res.LockedOn))
							mu.Lock()
							t1Released = true
							mu.Unlock()
							return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
								return &util.RunResult{AffectRows: 0}, nil
							}}, nil
						}
						mu.Lock()
						builtWrappers = append(builtWrappers, fw)
						mu.Unlock()
						wrapped[i] = fw
					}
					return wrapped, nil
				})

				var authCalls atomic.Int32
				var authStmts []tree.Statement
				var privCacheInvalidated bool
				// Seed a cached privilege entry before T1 to verify T2 invalidates
				// the session privilege cache before re-authorizing.
				ses.GetPrivilegeCache().add(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeAlterTable)
				require.True(t, ses.GetPrivilegeCache().has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeAlterTable))

				stubInstantAddFallbackAuth(t, func(reqCtx context.Context, s *Session, stmt tree.Statement) (statistic.StatsArray, error) {
					authCalls.Add(1)
					authStmts = append(authStmts, stmt)
					privCacheInvalidated = !s.GetPrivilegeCache().has(objectTypeAccount, privilegeLevelStar, "", "", PrivilegeTypeAlterTable)
					require.True(t, plan2.ForceCopyAddColumnRequested(reqCtx))
					return statistic.StatsArray{}, nil
				})

				reqCtx := defines.AttachAccountId(ctx, sysAccountID)
				execCtx := &ExecCtx{reqCtx: reqCtx}
				defer execCtx.Close()
				execCtx.ses = ses
				execCtx.resper = ses.GetResponser()
				ses.SetCmd(COM_QUERY)

				err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
				require.NoError(t, err)

				require.Equal(t, 2, attemptCount)
				require.Len(t, builtWrappers, 2)
				require.NotSame(t, builtWrappers[0], builtWrappers[1], "T2 must use a brand-new ComputationWrapper")
				require.Equal(t, int32(1), builtWrappers[0].freed.Load(), "T1 wrapper must be freed cleanly once")
				require.Equal(t, int32(1), builtWrappers[1].freed.Load(), "T2 wrapper must be freed cleanly once on doComQuery exit")
				require.NotEqual(t, txnIDs[0], txnIDs[1], "T2 must run in a brand-new transaction")
				require.Equal(t, []time.Duration{publicationTxnUnlockWait, 0}, unlockWaits)
				require.Equal(t, []bool{false, true}, forceCopyFlags)
				require.Equal(t, []bool{false, true}, compilerForced)
				require.True(t, t1Released, "T1 remote lock must have been released inline before T2 ran")
				require.True(t, privCacheInvalidated, "T2 must invalidate session privilege cache before re-authorizing")
				require.Equal(t, int32(1), authCalls.Load(), "T2 must re-run pre-transaction authorization")
				require.Len(t, authStmts, 1)
				_, isAlter := authStmts[0].(*tree.AlterTable)
				require.True(t, isAlter)
				require.Nil(t, ses.GetTxnHandler().GetTxn())
				require.False(t, plan2.ForceCopyAddColumnRequested(execCtx.reqCtx), "original reqCtx must be restored on exit")
				require.Zero(t, execCtx.txnUnlockWait)
			},
			nil,
		)
	})

	t.Run("concurrent privilege revocation between T1 and T2 rejects T2 before opening txn", func(t *testing.T) {
		lockservice.RunLockServicesForTest(
			zap.ErrorLevel,
			[]string{"fe-fb-revoke-origin", "fe-fb-revoke-owner"},
			time.Hour,
			func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
				origin, owner := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()

				const tableID = uint64(2511002)
				bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
				require.True(t, bind.Valid)

				ctrl := gomock.NewController(t)
				ses, cleanup := setupTwoCNFallbackSession(t, ctrl, origin)
				defer cleanup()

				origGCW := GetComputationWrapper
				var compileAttempts atomic.Int32
				stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
					baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
					if err != nil {
						return nil, err
					}
					wrapped := make([]ComputationWrapper, len(baseCWs))
					for i, cw := range baseCWs {
						fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
						fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
							attempt := compileAttempts.Add(1)
							if attempt == 1 {
								lockRemoteTableKeyForTest(t, ctx, origin, tableID, s.GetTxnHandler().GetTxn())
								return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
									return nil, plan2.NewInstantAddCopyFallback("concurrent publication")
								}}, nil
							}
							t.Fatal("T2 must not reach Compile after authorization rejection")
							return nil, nil
						}
						wrapped[i] = fw
					}
					return wrapped, nil
				})

				revokeErr := moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
				var authCalls atomic.Int32
				stubInstantAddFallbackAuth(t, func(reqCtx context.Context, s *Session, stmt tree.Statement) (statistic.StatsArray, error) {
					authCalls.Add(1)
					return statistic.StatsArray{}, revokeErr
				})

				reqCtx := defines.AttachAccountId(ctx, sysAccountID)
				execCtx := &ExecCtx{reqCtx: reqCtx}
				defer execCtx.Close()
				execCtx.ses = ses
				execCtx.resper = ses.GetResponser()
				ses.SetCmd(COM_QUERY)

				err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
				require.ErrorIs(t, err, revokeErr)
				require.False(t, plan2.IsInstantAddCopyFallback(err))
				require.Equal(t, int32(1), compileAttempts.Load(), "T2 must never start after auth rejection")
				require.Equal(t, int32(1), authCalls.Load())
				require.Nil(t, ses.GetTxnHandler().GetTxn())
				require.Equal(t, lockservice.BoundedUnlockInlineReleased, ses.GetTxnHandler().LastBoundedUnlockStatus())
			},
			nil,
		)
	})
}

func TestInstantAddCopyFallbackTextExecuteASTPoolUAF(t *testing.T) {
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"fe-fb-exec-origin", "fe-fb-exec-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			const tableID = uint64(2511003)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			ctrl := gomock.NewController(t)
			ses, cleanup := setupTwoCNFallbackSession(t, ctrl, origin)
			defer cleanup()

			reqCtx := defines.AttachAccountId(ctx, sysAccountID)
			parsedAlter, err := mysql.ParseOne(reqCtx, "ALTER TABLE t1 ADD COLUMN c2 INT", 1)
			require.NoError(t, err)
			prepStmt := &PrepareStmt{
				Name:            "s1",
				Sql:             "ALTER TABLE t1 ADD COLUMN c2 INT",
				PrepareStmt:     parsedAlter,
				PreparePlan:     &plan.Plan{Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{Control: &plan.DataControl_Prepare{Prepare: &plan.Prepare{Name: "s1"}}}}},
				defaultDatabase: "prep_db",
			}
			require.NoError(t, ses.SetPrepareStmt(reqCtx, "s1", prepStmt))
			ses.SetDatabaseName("caller_db")

			origGCW := GetComputationWrapper
			var (
				attemptCount int
				t1ExecAST    *tree.Execute
				t2ExecAST    *tree.Execute
				t2VarCount   int
				t1Wrapper    *fallbackTestWrapper
				t2Wrapper    *fallbackTestWrapper
				t2Forced     bool
			)
			stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
				baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
				if err != nil {
					return nil, err
				}
				wrapped := make([]ComputationWrapper, len(baseCWs))
				for i, cw := range baseCWs {
					tcw := cw.(*TxnComputationWrapper)
					fw := &fallbackTestWrapper{TxnComputationWrapper: tcw}
					fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
						attemptCount++
						execNode, ok := fw.GetAst().(*tree.Execute)
						require.True(t, ok, "attempt %d must start from a valid *tree.Execute AST", attemptCount)
						require.Equal(t, "s1", string(execNode.Name))
						require.Len(t, execNode.Variables, 1, "USING @v1 must survive fresh re-parse on T2")

						// Exercise the exact AST-pool free path from computation_wrapper.go:3570
						// that returns *tree.Execute back to the reuse pool!
						fw.installPreparedExecutionStatement(prepStmt.PrepareStmt, false)
						require.Same(t, prepStmt.PrepareStmt, fw.GetAst())

						if attemptCount == 1 {
							t1Wrapper = fw
							t1ExecAST = execNode
							// Allocate and mutate a pooled *tree.Execute to aggressively detect any UAF
							// if T2 ever dereferenced T1's freed *tree.Execute pointer.
							recycled := tree.NewExecute("poisoned_other_stmt")
							defer recycled.Free()

							lockRemoteTableKeyForTest(t, ctx, origin, tableID, s.GetTxnHandler().GetTxn())
							return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
								return nil, plan2.NewInstantAddCopyFallback("concurrent cdc")
							}}, nil
						}
						t2Wrapper = fw
						t2ExecAST = execNode
						t2VarCount = len(execNode.Variables)
						t2Forced = plan2.ForceCopyAddColumnRequested(ec.reqCtx)
						return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
							return &util.RunResult{}, nil
						}}, nil
					}
					wrapped[i] = fw
				}
				return wrapped, nil
			})

			var authSeenAlter bool
			var authDBForAlter string
			stubInstantAddFallbackAuth(t, func(reqCtx context.Context, s *Session, stmt tree.Statement) (statistic.StatsArray, error) {
				if _, ok := stmt.(*tree.AlterTable); ok {
					authSeenAlter = true
					authDBForAlter = s.GetDatabaseName()
				}
				return statistic.StatsArray{}, nil
			})

			execCtx := &ExecCtx{reqCtx: reqCtx}
			defer execCtx.Close()
			execCtx.ses = ses
			execCtx.resper = ses.GetResponser()
			ses.SetCmd(COM_QUERY)

			err = doComQuery(ses, execCtx, &UserInput{sql: "EXECUTE s1 USING @v1"})
			require.NoError(t, err)
			require.Equal(t, 2, attemptCount)
			require.NotNil(t, t1ExecAST)
			require.NotNil(t, t2ExecAST)
			require.Equal(t, 1, t2VarCount)
			require.NotSame(t, t1Wrapper, t2Wrapper)
			require.True(t, t2Forced)
			require.True(t, authSeenAlter, "T2 must re-authorize the resolved inner ALTER TABLE")
			require.Equal(t, "prep_db", authDBForAlter, "T2 authorization must bind to PREPARE default database")
			require.Equal(t, "caller_db", ses.GetDatabaseName(), "caller session default database must be preserved")
			// Borrowed PrepareStmt.PrepareStmt must remain intact and unfreed.
			alterStillValid, ok := prepStmt.PrepareStmt.(*tree.AlterTable)
			require.True(t, ok)
			require.NotNil(t, alterStillValid.Table)
			require.Len(t, alterStillValid.Options, 1)
		},
		nil,
	)
}

func TestInstantAddCopyFallbackBinaryComStmtExecute(t *testing.T) {
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"fe-fb-bin-origin", "fe-fb-bin-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			const tableID = uint64(2511004)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			ctrl := gomock.NewController(t)
			ses, cleanup := setupTwoCNFallbackSession(t, ctrl, origin)
			defer cleanup()

			reqCtx := defines.AttachAccountId(ctx, sysAccountID)
			parsedAlter, err := mysql.ParseOne(reqCtx, "ALTER TABLE t1 ADD COLUMN c2 VARCHAR(32) DEFAULT NULL", 1)
			require.NoError(t, err)

			// Seed binary protocol parameter state (non-null + NULL + longData marker)
			// to verify pre-T1 cloning and T2 restoration even if T1 mutates/clears it.
			paramVec := vector.NewVec(types.T_text.ToType(), ses.GetMemPool())
			require.NoError(t, vector.AppendBytes(paramVec, []byte("param_val_1"), false, ses.GetMemPool()))
			require.NoError(t, vector.AppendBytes(paramVec, nil, true, ses.GetMemPool()))

			prepStmt := &PrepareStmt{
				Name:                "__mo_stmt_id_1",
				Sql:                 "ALTER TABLE t1 ADD COLUMN c2 VARCHAR(32) DEFAULT NULL",
				PrepareStmt:         parsedAlter,
				PreparePlan:         &plan.Plan{Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{Control: &plan.DataControl_Prepare{Prepare: &plan.Prepare{Name: "__mo_stmt_id_1", Plan: &plan.Plan{}}}}}},
				defaultDatabase:     "bin_db",
				ParamTypes:          []byte{byte(defines.MYSQL_TYPE_VARCHAR), 0, byte(defines.MYSQL_TYPE_LONG), 0},
				params:              paramVec,
				paramsMP:            ses.GetMemPool(),
				proc:                ses.GetProc(),
				getFromSendLongData: map[int]struct{}{0: {}},
			}
			require.NoError(t, ses.SetPrepareStmt(reqCtx, prepStmt.Name, prepStmt))

			origGCW := GetComputationWrapper
			var (
				attemptCount int
				wrappers     []*fallbackTestWrapper
				t2Param0     string
				t2Param1Null bool
				t2ParamTypes []byte
				t2LongData0  bool
				t2NeedsReb   bool
				t2Forced     bool
				t2BinaryFlag bool
			)
			stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
				baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
				if err != nil {
					return nil, err
				}
				wrapped := make([]ComputationWrapper, len(baseCWs))
				for i, cw := range baseCWs {
					fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
					fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
						attemptCount++
						if attemptCount == 1 {
							// Mutate/clear PrepareStmt binary state during T1 to prove T2
							// restores cleanly from the immutable pre-T1 cloned snapshot.
							prepStmt.params.CleanOnlyData()
							prepStmt.ParamTypes = []byte{0xff}
							delete(prepStmt.getFromSendLongData, 0)
							prepStmt.needsRebuild = false

							lockRemoteTableKeyForTest(t, ctx, origin, tableID, s.GetTxnHandler().GetTxn())
							return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
								return nil, plan2.NewInstantAddCopyFallback("concurrent snapshot")
							}}, nil
						}
						t2Forced = plan2.ForceCopyAddColumnRequested(ec.reqCtx)
						t2BinaryFlag, _ = fw.BinaryExecute()
						t2NeedsReb = prepStmt.needsRebuild
						require.NotNil(t, prepStmt.params)
						require.Equal(t, 2, prepStmt.params.Length())
						t2Param0 = string(prepStmt.params.GetRawBytesAt(0))
						t2Param1Null = prepStmt.params.GetNulls().Contains(1)
						t2ParamTypes = append([]byte(nil), prepStmt.ParamTypes...)
						_, t2LongData0 = prepStmt.getFromSendLongData[0]
						return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
							return &util.RunResult{}, nil
						}}, nil
					}
					wrappers = append(wrappers, fw)
					wrapped[i] = fw
				}
				return wrapped, nil
			})

			var authCalls atomic.Int32
			stubInstantAddFallbackAuth(t, func(reqCtx context.Context, s *Session, stmt tree.Statement) (statistic.StatsArray, error) {
				authCalls.Add(1)
				require.Equal(t, "bin_db", s.GetDatabaseName())
				return statistic.StatsArray{}, nil
			})

			execCtx := &ExecCtx{reqCtx: reqCtx}
			defer execCtx.Close()
			execCtx.ses = ses
			execCtx.resper = ses.GetResponser()
			execCtx.prepareStmt = prepStmt
			ses.SetCmd(COM_STMT_EXECUTE)

			err = doComQuery(ses, execCtx, newBinaryExecuteUserInput("execute __mo_stmt_id_1", prepStmt, false))
			require.NoError(t, err)
			prepStmt.clearBinaryParamState(ses.GetProc())

			require.Equal(t, 2, attemptCount)
			require.Len(t, wrappers, 2)
			require.NotSame(t, wrappers[0], wrappers[1])
			require.True(t, t2Forced)
			require.True(t, t2BinaryFlag)
			require.True(t, t2NeedsReb, "T2 must mark PrepareStmt.needsRebuild so T1's Instant plan is never reused")
			require.Equal(t, "param_val_1", t2Param0)
			require.True(t, t2Param1Null)
			require.Equal(t, []byte{byte(defines.MYSQL_TYPE_VARCHAR), 0, byte(defines.MYSQL_TYPE_LONG), 0}, t2ParamTypes)
			require.True(t, t2LongData0)
			require.Equal(t, int32(1), authCalls.Load())
			// Borrowed PrepareStmt AST remains valid.
			require.NotNil(t, prepStmt.PrepareStmt.(*tree.AlterTable).Table)
		},
		nil,
	)
}

func TestInstantAddCopyFallbackPreservesOneShotSetTransactionIsolation(t *testing.T) {
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"fe-fb-iso-origin", "fe-fb-iso-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			const tableID = uint64(2511005)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			ctrl := gomock.NewController(t)
			ses, cleanup := setupTwoCNFallbackSession(t, ctrl, origin)
			defer cleanup()

			reqCtx := defines.AttachAccountId(ctx, sysAccountID)
			handler := ses.GetTxnHandler()
			// Session default is SI; one-shot SET TRANSACTION overrides next txn to RC.
			handler.setSessionTxnIsolation(txn.TxnIsolation_SI)
			require.NoError(t, handler.setNextTxnIsolation(reqCtx, txn.TxnIsolation_RC, false))

			origGCW := GetComputationWrapper
			var (
				attemptCount int
				isolations   []txn.TxnIsolation
				hasNextAfter []bool
			)
			stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
				baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
				if err != nil {
					return nil, err
				}
				wrapped := make([]ComputationWrapper, len(baseCWs))
				for i, cw := range baseCWs {
					fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
					fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
						attemptCount++
						op := s.GetTxnHandler().GetTxn()
						isolations = append(isolations, op.Txn().Isolation)
						_, hasNext := s.GetTxnHandler().nextTxnIsolationSnapshot()
						hasNextAfter = append(hasNextAfter, hasNext)
						if attemptCount == 1 {
							lockRemoteTableKeyForTest(t, ctx, origin, tableID, op)
							return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
								return nil, plan2.NewInstantAddCopyFallback("concurrent publication")
							}}, nil
						}
						return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
							return &util.RunResult{}, nil
						}}, nil
					}
					wrapped[i] = fw
				}
				return wrapped, nil
			})
			stubInstantAddFallbackAuth(t, func(context.Context, *Session, tree.Statement) (statistic.StatsArray, error) {
				return statistic.StatsArray{}, nil
			})

			execCtx := &ExecCtx{reqCtx: reqCtx}
			defer execCtx.Close()
			execCtx.ses = ses
			execCtx.resper = ses.GetResponser()
			ses.SetCmd(COM_QUERY)

			err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
			require.NoError(t, err)
			require.Equal(t, 2, attemptCount)
			require.Equal(t, []txn.TxnIsolation{txn.TxnIsolation_RC, txn.TxnIsolation_RC}, isolations,
				"T2 must inherit the exact one-shot SET TRANSACTION isolation consumed by T1")
			require.Equal(t, []bool{false, false}, hasNextAfter)
			_, pending := handler.nextTxnIsolationSnapshot()
			require.False(t, pending, "one-shot isolation must remain consumed after T2")
		},
		nil,
	)
}

func TestInstantAddCopyFallbackDeferredAndFailedUnlockNeverStartT2(t *testing.T) {
	t.Run("DeferredQueued aborts promptly without starting T2", func(t *testing.T) {
		var blocked atomic.Bool
		lockservice.RunLockServicesForTest(
			zap.ErrorLevel,
			[]string{"fe-fb-def-origin", "fe-fb-def-owner"},
			time.Hour,
			func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
				origin, owner := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()

				const tableID = uint64(2511006)
				bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
				require.True(t, bind.Valid)

				ctrl := gomock.NewController(t)
				ses, cleanup := setupTwoCNFallbackSession(t, ctrl, origin)
				defer cleanup()

				stubInstantAddFallbackUnlockWait(t, 40*time.Millisecond)
				blocked.Store(true)
				defer blocked.Store(false)

				origGCW := GetComputationWrapper
				var attempts atomic.Int32
				stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
					baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
					if err != nil {
						return nil, err
					}
					wrapped := make([]ComputationWrapper, len(baseCWs))
					for i, cw := range baseCWs {
						fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
						fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
							attempt := attempts.Add(1)
							require.Equal(t, int32(1), attempt, "T2 must NEVER start when T1 unlock is DeferredQueued")
							lockRemoteTableKeyForTest(t, ctx, origin, tableID, s.GetTxnHandler().GetTxn())
							return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
								return nil, plan2.NewInstantAddCopyFallback("concurrent publication")
							}}, nil
						}
						wrapped[i] = fw
					}
					return wrapped, nil
				})

				reqCtx := defines.AttachAccountId(ctx, sysAccountID)
				execCtx := &ExecCtx{reqCtx: reqCtx}
				defer execCtx.Close()
				execCtx.ses = ses
				execCtx.resper = ses.GetResponser()
				ses.SetCmd(COM_QUERY)

				start := time.Now()
				err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
				require.Less(t, time.Since(start), 3*time.Second, "DeferredQueued must return promptly without hanging")
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "expected retryable ErrTxnNeedRetry, got %v", err)
				require.False(t, plan2.IsInstantAddCopyFallback(err), "raw internal sentinel must never leak to client")
				require.Equal(t, int32(1), attempts.Load())
				require.Nil(t, ses.GetTxnHandler().GetTxn())
				require.Equal(t, lockservice.BoundedUnlockDeferredQueued, ses.GetTxnHandler().LastBoundedUnlockStatus())

				// Probe the exact row on its owner. Spare admission capacity says
				// nothing about whether this transaction's lock has drained.
				probe := func(id string) (error, error) {
					txnID := []byte(id)
					_, err := owner.Lock(ctx, tableID, [][]byte{{1}}, txnID, lock.LockOptions{
						Granularity: lock.Granularity_Row,
						Mode:        lock.LockMode_Exclusive,
						Policy:      lock.WaitPolicy_FastFail,
					})
					return err, owner.Unlock(ctx, txnID, timestamp.Timestamp{})
				}
				lockErr, releaseErr := probe("before-release")
				require.NoError(t, releaseErr)
				require.ErrorIs(t, lockErr, lockservice.ErrLockConflict)
				blocked.Store(false)
				var seq int
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					seq++
					lockErr, releaseErr := probe(fmt.Sprintf("after-release-%d", seq))
					require.NoError(c, releaseErr)
					require.NoError(c, lockErr)
				}, 10*time.Second, 50*time.Millisecond)
			},
			func(cfg *lockservice.Config) {
				if cfg.ServiceID == "fe-fb-def-owner" {
					cfg.ServerOptions = append(cfg.ServerOptions, lockservice.WithServerMessageFilter(func(req *lock.Request) bool {
						if blocked.Load() && (req.Method == lock.Method_Unlock || req.Method == lock.Method_BatchUnlock) {
							return false
						}
						return true
					}))
				}
			},
		)
	})

	for _, tc := range []struct {
		name                   string
		status                 lockservice.BoundedUnlockStatus
		offset                 uint64
		rollbackErr, unlockErr error
	}{
		{name: "written workspace", status: lockservice.BoundedUnlockInlineReleased, offset: 1},
		{name: "deferred with error", status: lockservice.BoundedUnlockDeferredQueued, unlockErr: errors.New("deferred unlock")},
		{name: "failed with error", status: lockservice.BoundedUnlockFailed, unlockErr: errors.New("failed unlock")},
		{name: "independent failure", status: lockservice.BoundedUnlockInlineReleased, rollbackErr: errors.New("rollback")},
		{name: "rollback error and queued timeout", status: lockservice.BoundedUnlockDeferredQueued, rollbackErr: errors.New("workspace")},
		{name: "rollback and unlock errors", status: lockservice.BoundedUnlockFailed, rollbackErr: errors.New("storage"), unlockErr: errors.New("unlock")},
		{name: "BoundedUnlockFailed", status: lockservice.BoundedUnlockFailed},
		{name: "BoundedUnlockNone", status: lockservice.BoundedUnlockNone},
	} {
		t.Run(tc.name+" never starts T2", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t)
			ses.SetFromRealUser(true)
			defer ses.Close()

			pu := getPu(ses.GetService())
			prevClient, prevStorage, prevSkipAuth := pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege
			pu.SV.SkipCheckPrivilege = true
			t.Cleanup(func() {
				pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege = prevClient, prevStorage, prevSkipAuth
			})

			op := newFallbackStatusTxnOp(1, tc.status)
			op.workspace.offset = tc.offset
			op.rollbackErr, op.unlockErr = tc.rollbackErr, tc.unlockErr
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil).Times(1)
			pu.TxnClient = txnClient

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().New(gomock.Any(), op).Return(nil).Times(1)
			eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
			ses.txnHandler.storage = eng
			pu.StorageEngine = eng

			origGCW := GetComputationWrapper
			var attempts atomic.Int32
			stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
				baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
				if err != nil {
					return nil, err
				}
				wrapped := make([]ComputationWrapper, len(baseCWs))
				for i, cw := range baseCWs {
					fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
					fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
						attempts.Add(1)
						return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
							return nil, plan2.NewInstantAddCopyFallback("disqualified")
						}}, nil
					}
					wrapped[i] = fw
				}
				return wrapped, nil
			})

			reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
			execCtx := &ExecCtx{reqCtx: reqCtx}
			defer execCtx.Close()
			execCtx.ses = ses
			execCtx.resper = ses.GetResponser()
			ses.SetCmd(COM_QUERY)

			counter := metric.StatementErrorsCounter(ses.GetTenantName(), sysAccountID, tree.QueryTypeDDL).(metric.Collector).CollectorToProm()
			before := testutil.ToFloat64(counter)
			err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
			require.Equal(t, before+1, testutil.ToFloat64(counter))
			require.Nil(t, ses.GetTxnHandler().GetTxn())
			if tc.rollbackErr != nil {
				require.ErrorIs(t, err, tc.rollbackErr)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "got %v", err)
			}
			require.False(t, plan2.IsInstantAddCopyFallback(err))
			require.Equal(t, int32(1), attempts.Load())
			require.Equal(t, 1, op.rollbackCalls)
			require.Equal(t, tc.status, ses.GetTxnHandler().LastBoundedUnlockStatus())
		})
	}
}

func TestInstantAddCopyFallbackGuardsAndSingleAttemptCap(t *testing.T) {
	t.Run("unavailable workspace blocks replay but still rolls back", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ctx := defines.AttachAccountId(t.Context(), sysAccountID)
		ses := newTestSession(t)
		defer ses.Close()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
		ses.txnHandler.storage = eng
		op := newFallbackStatusTxnOp(1, lockservice.BoundedUnlockInlineReleased)
		op.workspace = nil
		ses.txnHandler.txnOp, ses.txnHandler.txnCtx = op, ctx
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses, ec.stmt, ec.suppressFallbackRollbackAccounting = ses, &tree.AlterTable{}, true
		err := finishTxnFunc(ses, plan2.ErrInstantAddCopyFallback, ec)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
		require.Equal(t, 1, op.rollbackCalls)
		require.Nil(t, ses.txnHandler.GetTxn())
	})

	t.Run("single attempt cap stops when T2 also returns sentinel", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		ses.SetFromRealUser(true)
		defer ses.Close()

		pu := getPu(ses.GetService())
		prevClient, prevStorage, prevSkipAuth := pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege
		pu.SV.SkipCheckPrivilege = true
		t.Cleanup(func() {
			pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege = prevClient, prevStorage, prevSkipAuth
		})

		op1 := newFallbackStatusTxnOp(1, lockservice.BoundedUnlockInlineReleased)
		op2 := newFallbackStatusTxnOp(2, lockservice.BoundedUnlockNone)
		var newCalls int
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, timestamp.Timestamp, ...client.TxnOption) (client.TxnOperator, error) {
				newCalls++
				if newCalls == 1 {
					return op1, nil
				}
				return op2, nil
			},
		).Times(2)
		pu.TxnClient = txnClient

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).Times(2)
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
		ses.txnHandler.storage = eng
		pu.StorageEngine = eng

		origGCW := GetComputationWrapper
		var attempts atomic.Int32
		stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
			baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
			if err != nil {
				return nil, err
			}
			wrapped := make([]ComputationWrapper, len(baseCWs))
			for i, cw := range baseCWs {
				fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
				fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
					attempts.Add(1)
					return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
						return nil, plan2.NewInstantAddCopyFallback("still disqualified")
					}}, nil
				}
				wrapped[i] = fw
			}
			return wrapped, nil
		})
		stubInstantAddFallbackAuth(t, func(context.Context, *Session, tree.Statement) (statistic.StatsArray, error) {
			return statistic.StatsArray{}, nil
		})

		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		execCtx := &ExecCtx{reqCtx: reqCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		execCtx.resper = ses.GetResponser()
		ses.SetCmd(COM_QUERY)

		err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
		require.False(t, plan2.IsInstantAddCopyFallback(err), "T2 sentinel must be normalized, never leaked")
		require.Equal(t, int32(2), attempts.Load(), "must cap at T1 + single T2 attempt")
		require.Equal(t, 1, op1.rollbackCalls)
		require.Equal(t, 1, op2.rollbackCalls)
	})

	t.Run("explicit BEGIN transaction never restarts T2 and preserves active txn", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		ses.SetFromRealUser(true)
		defer ses.Close()

		pu := getPu(ses.GetService())
		prevClient, prevStorage, prevSkipAuth := pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege
		pu.SV.SkipCheckPrivilege = true
		t.Cleanup(func() {
			pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege = prevClient, prevStorage, prevSkipAuth
		})

		explicitOp := newFallbackStatusTxnOp(9, lockservice.BoundedUnlockInlineReleased)
		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		handler := ses.GetTxnHandler()
		handler.txnOp = explicitOp
		handler.txnCtx = reqCtx
		handler.SetOptionBits(OPTION_BEGIN | OPTION_AUTOCOMMIT)
		handler.SetServerStatus(uint16(SERVER_STATUS_IN_TRANS | SERVER_STATUS_AUTOCOMMIT))

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
		ses.txnHandler.storage = eng
		pu.StorageEngine = eng
		pu.TxnClient = mock_frontend.NewMockTxnClient(ctrl)

		origGCW := GetComputationWrapper
		var attempts atomic.Int32
		var observedUnlockWait time.Duration
		stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
			baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
			if err != nil {
				return nil, err
			}
			wrapped := make([]ComputationWrapper, len(baseCWs))
			for i, cw := range baseCWs {
				fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
				fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
					attempts.Add(1)
					observedUnlockWait = ec.txnOpt.txnUnlockWait
					return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
						return nil, plan2.NewInstantAddCopyFallback("unexpected in explicit txn")
					}}, nil
				}
				wrapped[i] = fw
			}
			return wrapped, nil
		})

		execCtx := &ExecCtx{reqCtx: reqCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		execCtx.resper = ses.GetResponser()
		ses.SetCmd(COM_QUERY)

		err := doComQuery(ses, execCtx, &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"})
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
		require.False(t, plan2.IsInstantAddCopyFallback(err))
		require.Equal(t, int32(1), attempts.Load())
		require.Zero(t, observedUnlockWait)
		require.Same(t, explicitOp, handler.GetTxn(), "user explicit BEGIN transaction must stay active")
		require.Zero(t, explicitOp.rollbackCalls, "explicit transaction must NOT be whole-txn rolled back")
	})

	t.Run("ordinary statements and non-eligible shapes pay zero overhead and keep txnUnlockWait=0", func(t *testing.T) {

		ses := newTestSession(t)
		ses.SetFromRealUser(true)
		defer ses.Close()
		ses.SetDatabaseName("testdb")
		ses.AddTempTable("testdb", "tmp_tbl", "__mo_tmp_1")

		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)

		nonCandidates := []string{
			"SELECT 1",
			"INSERT INTO t1 VALUES (1)",
			"UPDATE t1 SET a = 2",
			"CREATE TABLE t2 (a INT)",
			"ALTER TABLE t1 DROP COLUMN c1",
			"ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=COPY",
			"ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT",
			"ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INPLACE",
			"ALTER TABLE tmp_tbl ADD COLUMN c2 INT",
			"ALTER TABLE t1 ADD COLUMN c2 INT FIRST",
			"ALTER TABLE t1 ADD COLUMN c2 INT AFTER c1",
			"ALTER TABLE t1 ADD COLUMN c2 INT NOT NULL",
			"ALTER TABLE t1 ADD COLUMN c2 INT DEFAULT 7",
			"ALTER TABLE t1 ADD COLUMN c2 INT PRIMARY KEY",
			"ALTER TABLE t1 ADD COLUMN c2 INT, DROP COLUMN c1",
			"ALTER TABLE t1 ADD COLUMN c2 INT, ADD COLUMN c3 INT DEFAULT 1",
			"ALTER TABLE t1 ADD COLUMN c2 INT NULL DEFAULT NULL, ADD COLUMN c3 INT",
		}
		for _, sql := range nonCandidates {
			stmt, err := mysql.ParseOne(reqCtx, sql, 1)
			require.NoError(t, err, sql)
			cw := InitTxnComputationWrapper(ses, stmt, ses.GetProc())
			cw.SetSchedulingSQL(sql)
			execCtx := &ExecCtx{reqCtx: reqCtx}
			execCtx.ses = ses
			execCtx.stmt = stmt
			execCtx.cw = cw
			// Prepared statements use the resolved inner AST for both protocols.
			for _, input := range []*UserInput{
				{sql: sql},
				{sql: "EXECUTE s1"},
				newBinaryExecuteUserInput("execute s1", &PrepareStmt{Name: "s1", PrepareStmt: stmt}, false),
			} {
				execCtx.input = input
				execCtx.effectiveTxnStatement = stmt
				state, eligible := captureInstantAddCopyFallbackState(ses, execCtx)
				require.False(t, eligible, "statement should not be fallback-eligible: %s", sql)
				require.Nil(t, state)
				require.Zero(t, execCtx.txnUnlockWait)
			}
			cw.Free()
			execCtx.Close()
		}

		// Candidate statements (implicit or explicit ALGORITHM=DEFAULT) ARE eligible.
		for _, sql := range []string{
			"ALTER TABLE t1 ADD COLUMN c2 INT",
			"ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=DEFAULT",
			"ALTER TABLE t1 ADD COLUMN c2 INT NULL DEFAULT NULL COMMENT 'ok'",
		} {
			stmt, err := mysql.ParseOne(reqCtx, sql, 1)
			require.NoError(t, err, sql)
			cw := InitTxnComputationWrapper(ses, stmt, ses.GetProc())
			cw.SetSchedulingSQL(sql)
			execCtx := &ExecCtx{reqCtx: reqCtx}
			execCtx.ses = ses
			execCtx.stmt = stmt
			execCtx.cw = cw
			execCtx.input = &UserInput{sql: sql}

			state, eligible := captureInstantAddCopyFallbackState(ses, execCtx)
			require.True(t, eligible, "statement should be fallback-eligible: %s", sql)
			require.NotNil(t, state)
			require.Equal(t, sql, state.text.rawSQL)

			assertExcluded := func() {
				t.Helper()
				state, ok := captureInstantAddCopyFallbackState(ses, execCtx)
				require.False(t, ok)
				require.Nil(t, state)
				require.Zero(t, execCtx.txnUnlockWait)
			}
			execCtx.input.isInternalInput = true
			assertExcluded()
			execCtx.input.isInternalInput = false
			ses.isInternal = true
			assertExcluded()
			ses.isInternal = false
			ses.SetFromRealUser(false)
			assertExcluded()
			ses.SetFromRealUser(true)

			// Under autocommit=0, even a candidate ALTER ADD COLUMN is NOT eligible.
			ses.GetTxnHandler().setAutocommitOffUnsafe()
			stateOff, eligibleOff := captureInstantAddCopyFallbackState(ses, execCtx)
			require.False(t, eligibleOff)
			require.Nil(t, stateOff)
			ses.GetTxnHandler().setAutocommitOn()

			// Already ForceCopyAddColumn ctx is NOT eligible again.
			execCtx.reqCtx = plan2.ForceCopyAddColumn(reqCtx)
			stateForced, eligibleForced := captureInstantAddCopyFallbackState(ses, execCtx)
			require.False(t, eligibleForced)
			require.Nil(t, stateForced)

			cw.Free()
			execCtx.Close()
		}
	})

	t.Run("StatementInfo stays open across T1 fallback and ends once on T2 success", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		ses.SetFromRealUser(true)
		defer ses.Close()

		pu := getPu(ses.GetService())
		prevClient, prevStorage, prevSkipAuth := pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege
		pu.SV.SkipCheckPrivilege = true
		t.Cleanup(func() {
			pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege = prevClient, prevStorage, prevSkipAuth
		})

		op1 := newFallbackStatusTxnOp(11, lockservice.BoundedUnlockInlineReleased)
		op2 := newFallbackStatusTxnOp(12, lockservice.BoundedUnlockNone)
		var newCalls int
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, timestamp.Timestamp, ...client.TxnOption) (client.TxnOperator, error) {
				newCalls++
				if newCalls == 1 {
					return op1, nil
				}
				return op2, nil
			},
		).Times(2)
		pu.TxnClient = txnClient

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).Times(2)
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
		ses.txnHandler.storage = eng
		pu.StorageEngine = eng

		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		stmt, err := mysql.ParseOne(reqCtx, "ALTER TABLE t1 ADD COLUMN c2 INT", 1)
		require.NoError(t, err)

		origGCW := GetComputationWrapper
		var (
			attempts       int
			t1StmtInfoLive bool
			t2StmtInfoLive bool
		)
		stmtInfo := &motrace.StatementInfo{}
		ses.SetTStmt(stmtInfo)

		makeWrapper := func(cw ComputationWrapper) *fallbackTestWrapper {
			fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
			fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
				attempts++
				if attempts == 1 {
					t1StmtInfoLive = ses.GetStmtInfo() == stmtInfo
					return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
						return nil, plan2.NewInstantAddCopyFallback("concurrent publication")
					}}, nil
				}
				t2StmtInfoLive = ses.GetStmtInfo() == stmtInfo
				return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
					return &util.RunResult{}, nil
				}}, nil
			}
			return fw
		}

		stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
			baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
			if err != nil {
				return nil, err
			}
			return []ComputationWrapper{makeWrapper(baseCWs[0])}, nil
		})
		stubInstantAddFallbackAuth(t, func(context.Context, *Session, tree.Statement) (statistic.StatsArray, error) {
			return statistic.StatsArray{}, nil
		})

		cw := InitTxnComputationWrapper(ses, stmt, ses.GetProc())
		cw.SetSchedulingSQL("ALTER TABLE t1 ADD COLUMN c2 INT")
		execCtx := &ExecCtx{reqCtx: reqCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		execCtx.proc = ses.GetProc()
		execCtx.resper = ses.GetResponser()
		execCtx.stmt = stmt
		execCtx.cw = makeWrapper(cw)
		execCtx.input = &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT"}
		defer func() {
			if execCtx.cw != nil {
				execCtx.cw.Free()
			}
		}()

		err = executeStmtWithTxn(ses, nil, execCtx)
		require.NoError(t, err)
		require.Equal(t, 2, attempts)
		require.True(t, t1StmtInfoLive)
		require.True(t, t2StmtInfoLive, "T1 fallback rollback must NOT end/clear ses.tStmt before T2 runs")
		require.Same(t, stmtInfo, ses.GetStmtInfo(), "StatementInfo remains owned by respClientWhenSuccess after T2 succeeds")
		require.Equal(t, 1, op1.rollbackCalls)
		require.Equal(t, 1, op2.commitCalls)
	})
}

func TestForceCopyAddColumnPropagationInPlanningHelpers(t *testing.T) {

	ses := newTestSession(t)
	ses.SetFromRealUser(true)
	defer ses.Close()

	baseCtx := defines.AttachAccountId(context.Background(), sysAccountID)
	forcedCtx := plan2.ForceCopyAddColumn(baseCtx)

	t.Run("propagateForceCopyAddColumn wraps and restores compiler context", func(t *testing.T) {
		execCtx := &ExecCtx{reqCtx: baseCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		compiler := ses.GetTxnCompileCtx()
		compiler.SetExecCtx(execCtx)

		require.False(t, plan2.ForceCopyAddColumnRequested(compiler.GetContext()))
		restore := propagateForceCopyAddColumn(forcedCtx, compiler)
		require.True(t, plan2.ForceCopyAddColumnRequested(compiler.GetContext()))
		restore()
		require.False(t, plan2.ForceCopyAddColumnRequested(compiler.GetContext()))
	})

	t.Run("buildPlanWithStats propagates ForceCopyAddColumn from reqCtx", func(t *testing.T) {
		execCtx := &ExecCtx{reqCtx: baseCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		compiler := ses.GetTxnCompileCtx()
		compiler.SetExecCtx(execCtx)

		var seenInBuild bool
		_, err := buildPlanWithStats(forcedCtx, ses, compiler, func() (*plan2.Plan, error) {
			seenInBuild = plan2.ForceCopyAddColumnRequested(compiler.GetContext())
			return &plan2.Plan{}, nil
		})
		require.NoError(t, err)
		require.True(t, seenInBuild)
		require.False(t, plan2.ForceCopyAddColumnRequested(compiler.GetContext()))
	})

	t.Run("rebuildPreparePlan propagates ForceCopyAddColumn into compiler and binding ctx", func(t *testing.T) {
		stmt, err := mysql.ParseOne(baseCtx, "ALTER TABLE t1 ADD COLUMN c2 INT", 1)
		require.NoError(t, err)
		defer stmt.Free()

		prepStmt := &PrepareStmt{
			Name:            "s_prep",
			Sql:             "ALTER TABLE t1 ADD COLUMN c2 INT",
			PrepareStmt:     stmt,
			defaultDatabase: "db1",
		}
		execCtx := &ExecCtx{reqCtx: forcedCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		compiler := ses.GetTxnCompileCtx()
		compiler.SetExecCtx(execCtx)

		var seenBindingCtx bool
		var seenCompilerCtx bool
		_, err = rebuildPreparePlan(execCtx, ses, prepStmt, func(ctx context.Context, _ FeSession, cctx plan2.CompilerContext, _ tree.Statement) (*plan2.Plan, error) {
			seenBindingCtx = plan2.ForceCopyAddColumnRequested(ctx)
			seenCompilerCtx = plan2.ForceCopyAddColumnRequested(cctx.GetContext())
			return &plan2.Plan{}, nil
		})
		require.NoError(t, err)
		require.True(t, seenBindingCtx)
		require.True(t, seenCompilerCtx)
	})

	t.Run("multi-statement COM_QUERY rebuilds only the fallback ALTER statement", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		ses.SetFromRealUser(true)
		defer ses.Close()
		ses.ruleCache = map[string]string{}
		ses.GetResponser().SetU32(CAPABILITY, ses.GetResponser().GetU32(CAPABILITY)|CLIENT_MULTI_STATEMENTS)

		pu := getPu(ses.GetService())
		prevClient, prevStorage, prevSkipAuth := pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege
		pu.SV.SkipCheckPrivilege = true
		t.Cleanup(func() {
			pu.TxnClient, pu.StorageEngine, pu.SV.SkipCheckPrivilege = prevClient, prevStorage, prevSkipAuth
		})

		var newCalls int
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, timestamp.Timestamp, ...client.TxnOption) (client.TxnOperator, error) {
				newCalls++
				return newFallbackStatusTxnOp(byte(newCalls), lockservice.BoundedUnlockInlineReleased), nil
			},
		).Times(3) // stmt1 (CREATE TABLE), stmt2 T1 (ALTER), stmt2 T2 (ALTER)
		pu.TxnClient = txnClient

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).Times(3)
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
		ses.txnHandler.storage = eng
		pu.StorageEngine = eng

		origGCW := GetComputationWrapper
		var (
			alterAttempts int
			createRuns    int
			allWrappers   []*fallbackTestWrapper
		)
		stubGetComputationWrapper(t, func(execCtx *ExecCtx, db, user string, eng engine.Engine, proc *process.Process, s *Session) ([]ComputationWrapper, error) {
			baseCWs, err := origGCW(execCtx, db, user, eng, proc, s)
			if err != nil {
				return nil, err
			}
			wrapped := make([]ComputationWrapper, len(baseCWs))
			for i, cw := range baseCWs {
				fw := &fallbackTestWrapper{TxnComputationWrapper: cw.(*TxnComputationWrapper)}
				fw.compileFn = func(ec *ExecCtx, _ func(*batch.Batch, *perfcounter.CounterSet) error) (any, error) {
					switch fw.GetAst().(type) {
					case *tree.CreateTable:
						createRuns++
						return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
							return &util.RunResult{}, nil
						}}, nil
					case *tree.AlterTable:
						alterAttempts++
						if alterAttempts == 1 {
							return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
								return nil, plan2.NewInstantAddCopyFallback("concurrent publication")
							}}, nil
						}
						require.True(t, plan2.ForceCopyAddColumnRequested(ec.reqCtx))
						return &fallbackTestRunner{runFn: func(uint64) (*util.RunResult, error) {
							return &util.RunResult{}, nil
						}}, nil
					default:
						t.Fatalf("unexpected stmt type %T", fw.GetAst())
						return nil, nil
					}
				}
				allWrappers = append(allWrappers, fw)
				wrapped[i] = fw
			}
			return wrapped, nil
		})
		stubInstantAddFallbackAuth(t, func(context.Context, *Session, tree.Statement) (statistic.StatsArray, error) {
			return statistic.StatsArray{}, nil
		})

		reqCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		execCtx := &ExecCtx{reqCtx: reqCtx}
		defer execCtx.Close()
		execCtx.ses = ses
		execCtx.resper = ses.GetResponser()
		ses.SetCmd(COM_QUERY)

		err := doComQuery(ses, execCtx, &UserInput{sql: "CREATE TABLE t1 (a INT); ALTER TABLE t1 ADD COLUMN c2 INT"})
		require.NoError(t, err)
		require.Equal(t, 1, createRuns, "earlier statement in multi-statement batch must NOT replay")
		require.Equal(t, 2, alterAttempts, "only the ALTER TABLE ADD COLUMN statement runs T1 + T2")
		require.Len(t, allWrappers, 3)
		for i, w := range allWrappers {
			require.Equal(t, int32(1), w.freed.Load(), "wrapper %d must be freed exactly once", i)
		}
	})
}

func TestExplicitInstantAddArmsBoundedUnlockWithoutCopyFallback(t *testing.T) {
	ses := newTestSession(t)
	ses.SetFromRealUser(true)
	defer ses.Close()

	reqCtx := defines.AttachAccountId(t.Context(), sysAccountID)
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{sql: "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT", want: true},
		{sql: "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=DEFAULT, ALGORITHM=INSTANT", want: true},
		{sql: "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT, ALGORITHM=DEFAULT", want: true},
		{sql: "ALTER TABLE t1 ADD COLUMN c2 INT", want: false},
		{sql: "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=COPY", want: false},
		{sql: "ALTER TABLE t1 ADD COLUMN c2 INT, ADD COLUMN c3 INT, ALGORITHM=INSTANT", want: false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(reqCtx, tc.sql, 1)
			require.NoError(t, err)
			cw := InitTxnComputationWrapper(ses, stmt, ses.GetProc())
			defer cw.Free()
			execCtx := &ExecCtx{reqCtx: reqCtx, ses: ses, stmt: stmt, cw: cw, input: &UserInput{sql: tc.sql}}
			defer execCtx.Close()

			require.Equal(t, tc.want, isStandaloneExplicitInstantAddCandidate(ses, execCtx))
			if tc.want {
				// Explicit ALGORITHM=INSTANT must NOT capture COPY fallback state.
				state, eligible := captureInstantAddCopyFallbackState(ses, execCtx)
				require.False(t, eligible)
				require.Nil(t, state)
			}
		})
	}

	// Non-autocommit or internal sessions must NOT arm explicit bounded unlock.
	stmt, err := mysql.ParseOne(reqCtx, "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT", 1)
	require.NoError(t, err)
	cw := InitTxnComputationWrapper(ses, stmt, ses.GetProc())
	defer cw.Free()
	execCtx := &ExecCtx{reqCtx: reqCtx, ses: ses, stmt: stmt, cw: cw, input: &UserInput{sql: "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT"}}
	defer execCtx.Close()

	ses.GetTxnHandler().setAutocommitOffUnsafe()
	require.False(t, isStandaloneExplicitInstantAddCandidate(ses, execCtx))
	ses.GetTxnHandler().setAutocommitOn()

	ses.isInternal = true
	require.False(t, isStandaloneExplicitInstantAddCandidate(ses, execCtx))
	ses.isInternal = false

	execCtx.input.isInternalInput = true
	require.False(t, isStandaloneExplicitInstantAddCandidate(ses, execCtx))
}
