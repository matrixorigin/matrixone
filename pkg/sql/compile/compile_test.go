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

package compile

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	pipelinepb "github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestHasOrderedGroupConcat(t *testing.T) {
	ordered := &plan.Node{
		AggList: []*plan.Expr{{
			Expr: &plan.Expr_F{F: &plan.Function{
				Func:          &plan.ObjectRef{ObjName: "group_concat"},
				AggConfigType: plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER,
			}},
		}},
	}
	require.True(t, hasOrderedGroupConcat(ordered))

	ordered.GroupBy = []*plan.Expr{{}}
	require.True(t, hasOrderedGroupConcat(ordered))
	ordered.GroupBy = nil
	ordered.AggList[0].GetF().AggConfigType = plan.AggregateConfigType_AGG_CONFIG_NONE
	require.False(t, hasOrderedGroupConcat(ordered))
}

func TestCompileRunPreservesBinaryPrepareParamAcrossRetries(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().Buf = buffer.New()
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return "STRICT_TRANS_TABLES", nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext()
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, "select ?", 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], true)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}, IsPrepare: true}
	_, _, err = plan2.ResetPreparePlan(compilerCtx, pn)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	txnCli, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	want := []byte{'A', 'B', 0, 0}
	params := vector.NewVec(types.T_text.ToType())
	require.NoError(t, vector.AppendBytes(params, want, false, proc.Mp()))
	proc.SetOwnedPrepareParamsWithIsBin(params, []bool{true})

	evaluations := 0
	fill := func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		require.Len(t, bat.Vecs, 1)
		require.True(t, bat.Vecs[0].GetIsBin(), "binary semantics were lost on evaluation %d", evaluations+1)
		require.Equal(t, want, bat.Vecs[0].GetBytesAt(0))
		evaluations++
		if evaluations <= 2 {
			return moerr.NewTxnNeedRetryNoCtx()
		}
		return nil
	}

	c := NewCompile("test", "test", "select ?", "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	require.NoError(t, c.Compile(ctx, pn, fill))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, 3, evaluations)
	require.Equal(t, 2, c.retryTimes)
	require.Zero(t, params.Length())
	require.Nil(t, params.GetData())
	require.Nil(t, params.GetArea())
	c.Release()
	proc.Free()
	proc.GetSessionInfo().Buf.Free()
}

func TestCompileRunPublishesOnlyFinalAttemptWarnings(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().Buf = buffer.New()
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "", nil })
	compilerCtx := plan2.NewEmptyCompilerContext()
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, "select 1", 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}

	ctrl := gomock.NewController(t)
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	evaluations := 0
	fill := func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		evaluations++
		warnings := proc.GetWarningDiagnosticBatch()
		require.NotNil(t, warnings)
		warnings.AddWarning(1265, func() string { return fmt.Sprintf("attempt %d", evaluations) })
		if evaluations < 3 {
			return moerr.NewTxnNeedRetryNoCtx()
		}
		return nil
	}
	// Use a simple row-producing plan with write-statement diagnostics so the
	// callback can force two deterministic retry boundaries after warnings.
	c := NewCompile("test", "test", "select 1", "", "", newStubEngine(), proc, &tree.Insert{}, false, nil, time.Now())
	require.NoError(t, c.Compile(ctx, pn, fill))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, 3, evaluations)
	require.Equal(t, 2, c.retryTimes)
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 1, total)
	require.Len(t, records, 1)
	require.Equal(t, "attempt 3", records[0].Message)
	owner.Release(charge)
	require.Zero(t, budget.Used())
	c.Release()
	proc.Free()
	proc.GetSessionInfo().Buf.Free()
}

// cancelTrackingTxn represents another statement sharing the transaction. A
// transaction-wide cancellation cancels that statement as well.
type cancelTrackingTxn struct {
	client.TxnOperator
	cancelOther context.CancelFunc
}

func (t *cancelTrackingTxn) TryEnterRunSqlWithTokenAndSQL(cancel context.CancelFunc, sql string) (uint64, error) {
	return client.TryEnterRunSqlWithTokenAndSQL(t.TxnOperator, cancel, sql)
}

func (t *cancelTrackingTxn) CancelAndWaitRunningSQLWithSQL(context.Context, uint64, string) error {
	t.cancelOther()
	return nil
}

func TestCompileWarningErrorDoesNotCancelOtherSQL(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().Buf = buffer.New()
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "", nil })
	compilerCtx := plan2.NewEmptyCompilerContext()
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, "select 1", 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	txnClient, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	otherCtx, cancelOther := context.WithCancel(context.Background())
	defer cancelOther()
	proc.Base.TxnClient = txnClient
	proc.Base.TxnOperator = &cancelTrackingTxn{TxnOperator: txnOp, cancelOther: cancelOther}
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	finishErr := moerr.NewInternalErrorNoCtx("test statement failure")
	fill := func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		proc.GetWarningDiagnosticBatch().AddWarning(1265, func() string { return "invalid" })
		return finishErr
	}
	c := NewCompile("test", "test", "select 1", "", "", newStubEngine(), proc, &tree.Insert{}, false, nil, time.Now())
	defer func() {
		c.Release()
		proc.Free()
		proc.GetSessionInfo().Buf.Free()
	}()
	require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, fill))
	_, err = c.Run(0)
	require.ErrorIs(t, err, finishErr)
	require.NoError(t, otherCtx.Err(), "a non-retry failure must not cancel another SQL")
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 1, total)
	require.Equal(t, []process.WarningDiagnostic{{Level: "Warning", Code: 1265, Message: "invalid"}}, records)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

type retryRecordingResultSink struct {
	events []string
	rows   map[uint64]int
}

type generationCheckingResultSink struct {
	activeGeneration uint64
	events           []string
}

func (s *generationCheckingResultSink) BeginAttempt(_ context.Context, generation uint64, _ *process.Process) error {
	s.activeGeneration = generation
	s.events = append(s.events, fmt.Sprintf("begin:%d", generation))
	return nil
}

func (s *generationCheckingResultSink) Write(generation uint64, bat *batch.Batch, _ *perfcounter.CounterSet) error {
	if bat == nil {
		return nil
	}
	s.events = append(s.events, fmt.Sprintf("write:%d", generation))
	if generation != s.activeGeneration {
		return moerr.NewInternalErrorNoCtx(fmt.Sprintf("result sink generation mismatch: active=%d write=%d", s.activeGeneration, generation))
	}
	return nil
}

func (s *generationCheckingResultSink) SealAttempt(generation uint64) error {
	s.events = append(s.events, fmt.Sprintf("seal:%d", generation))
	return nil
}

func (s *generationCheckingResultSink) AbortAttempt(generation uint64, _ error) error {
	s.events = append(s.events, fmt.Sprintf("abort:%d", generation))
	return nil
}

func (s *retryRecordingResultSink) BeginAttempt(_ context.Context, generation uint64, _ *process.Process) error {
	s.events = append(s.events, fmt.Sprintf("begin:%d", generation))
	if s.rows == nil {
		s.rows = make(map[uint64]int)
	}
	return nil
}

func (s *retryRecordingResultSink) Write(generation uint64, bat *batch.Batch, _ *perfcounter.CounterSet) error {
	if bat == nil {
		return nil
	}
	s.events = append(s.events, fmt.Sprintf("write:%d", generation))
	s.rows[generation] += bat.RowCount()
	if generation < 2 {
		return moerr.NewTxnNeedRetryNoCtx()
	}
	return nil
}

func (s *retryRecordingResultSink) SealAttempt(generation uint64) error {
	s.events = append(s.events, fmt.Sprintf("seal:%d", generation))
	return nil
}

func (s *retryRecordingResultSink) AbortAttempt(generation uint64, _ error) error {
	s.events = append(s.events, fmt.Sprintf("abort:%d", generation))
	delete(s.rows, generation)
	return nil
}

func TestResultWriterCapturesExecutionGeneration(t *testing.T) {
	sink := &retryRecordingResultSink{rows: make(map[uint64]int)}
	c := &Compile{resultSink: sink, executionGeneration: 3}
	writer := c.resultWriter()
	c.executionGeneration = 4
	require.NoError(t, writer(batch.EmptyBatch, nil))
	require.Equal(t, []string{"write:3"}, sink.events)
}

func TestCompileResultSinkDiscardsRetriedGenerations(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().Buf = buffer.New()
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return "STRICT_TRANS_TABLES", nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext()
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, "select 1", 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}

	ctrl := gomock.NewController(t)
	txnCli, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	c := NewCompile("test", "test", "select 1", "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	require.NoError(t, c.Compile(ctx, pn, func(*batch.Batch, *perfcounter.CounterSet) error {
		return errors.New("streaming callback must not be used when ResultSink is installed")
	}))
	sink := &retryRecordingResultSink{}
	c.SetResultSink(sink)
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, []string{
		"begin:0", "write:0", "abort:0",
		"begin:1", "write:1", "abort:1",
		"begin:2", "write:2", "seal:2",
	}, sink.events)
	require.Equal(t, map[uint64]int{2: 1}, sink.rows)
	require.Equal(t, uint64(2), c.executionGeneration)

	// Compile.Reset is the prepared-statement reuse boundary. The next execution
	// must rebuild its output callback for generation zero even when the previous
	// execution succeeded after retries on a later generation.
	nextSink := &generationCheckingResultSink{}
	c.SetResultSink(nextSink)
	require.NoError(t, c.Reset(proc, time.Now(), func(*batch.Batch, *perfcounter.CounterSet) error {
		return errors.New("streaming callback must not be used when ResultSink is installed")
	}, "select 1"))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, []string{"begin:0", "write:0", "seal:0"}, nextSink.events)

	c.Release()
	proc.Free()
	proc.GetSessionInfo().Buf.Free()
}

func TestApplyExecutorLockWaitTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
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

	applyExecutorLockWaitTimeout(proc, executor.Options{}.WithLockWaitTimeout(1500*time.Millisecond))
	require.Equal(t, int64(2), proc.Base.SessionInfo.LockWaitTimeout)
	require.True(t, proc.Base.SessionInfo.LockWaitTimeoutSet)

	clearOpts := executor.Options{}.WithTxn(txnOp).WithLockWaitTimeout(0)
	require.True(t, clearOpts.HasExistsTxn())
	applyExecutorLockWaitTimeout(proc, clearOpts)
	require.Zero(t, proc.Base.SessionInfo.LockWaitTimeout)
	require.True(t, proc.Base.SessionInfo.LockWaitTimeoutSet,
		"an explicit zero must be distinguishable from an absent override")
}

type Ws struct {
	advanceSnapshot func(context.Context, timestamp.Timestamp) error
}

func (w *Ws) SetCloneTxn(snapshot int64) {}

func (w *Ws) SetCCPRTxn() {}

func (w *Ws) IsCCPRTxn() bool { return false }

func (w *Ws) SetCCPRTaskID(taskID string) {}

func (w *Ws) GetCCPRTaskID() string { return "" }

func (w *Ws) SetSyncProtectionJobID(jobID string) {}

func (w *Ws) GetSyncProtectionJobID() string { return "" }

func (w *Ws) Readonly() bool {
	return false
}

func (w *Ws) Snapshot() bool {
	return false
}

func (w *Ws) IncrStatementID(ctx context.Context, commit bool) error {
	return nil
}

func (w *Ws) AdvanceSnapshot(ctx context.Context, ts timestamp.Timestamp) error {
	if w.advanceSnapshot != nil {
		return w.advanceSnapshot(ctx, ts)
	}
	return nil
}

func (w *Ws) RollbackLastStatement(ctx context.Context) error {
	return nil
}

func (w *Ws) Commit(ctx context.Context) ([]txn.TxnRequest, error) {
	return nil, nil
}

func (w *Ws) FinalizeCommit(ctx context.Context) {
}

func (w *Ws) FinalizeCommitWithUnknownResult(ctx context.Context) {
}

func (w *Ws) Rollback(ctx context.Context) error {
	return nil
}

func (w *Ws) UpdateSnapshotWriteOffset() {
}

func (w *Ws) GetSnapshotWriteOffset() int {
	return 0
}

func (w *Ws) WriteOffset() uint64 {
	return 0
}

func (w *Ws) Adjust(_ uint64) error {
	return nil
}

func (w *Ws) StartStatement()     {}
func (w *Ws) EndStatement()       {}
func (w *Ws) IncrSQLCount()       {}
func (w *Ws) GetSQLCount() uint64 { return 0 }

func (w *Ws) CloneSnapshotWS() client.Workspace {
	return nil
}

func (w *Ws) BindTxnOp(op client.TxnOperator) {
}

func (w *Ws) SetHaveDDL(flag bool) {
}

func (w *Ws) GetHaveDDL() bool {
	return false
}

func (w *Ws) PPString() string {
	return ""
}

func NewMockCompile(t *testing.T) *Compile {
	return &Compile{
		proc: testutil.NewProcess(t),
		ncpu: system.GoMaxProcs(),
	}
}

func TestShouldPrePipelineLockTable(t *testing.T) {
	c := NewMockCompile(t)
	target := &plan.LockTarget{LockTable: true}

	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_INSERT},
		},
	}
	require.False(t, c.shouldPrePipelineLockTable(target))
	require.True(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: true}
	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_INSERT, LoadTag: true},
		},
	}
	require.True(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: true}
	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_UPDATE},
		},
	}
	require.True(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: true}
	c.pn = &plan.Plan{}
	require.True(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: false, LockTableAtTheEnd: true}
	require.False(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)
}

func TestConstructLockOpPreservesSharedTableMode(t *testing.T) {
	for _, lockTable := range []bool{false, true} {
		t.Run(fmt.Sprintf("table=%t", lockTable), func(t *testing.T) {
			node := &plan.Node{LockTargets: []*plan.LockTarget{{
				TableId: 42, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
				Mode: lockpb.LockMode_Shared, LockTable: lockTable, ForShare: true,
			}}}

			op, err := constructLockOp(node, nil)
			require.NoError(t, err)
			defer op.Release()
			targets := op.CopyToPipelineTarget()
			require.Len(t, targets, 1)
			assert.True(t, targets[0].ForShare)
			assert.Equal(t, lockTable, targets[0].LockTable)
			assert.Equal(t, lockpb.LockMode_Shared, targets[0].Mode)
		})
	}
}

func TestCompileLockNoWaitInvariants(t *testing.T) {
	newCompile := func(mode txn.TxnMode) *Compile {
		proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
		txnOp := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: mode, Isolation: txn.TxnIsolation_RC}).AnyTimes()
		txnOp.EXPECT().LockSkipped(gomock.Any(), gomock.Any()).Return(false).AnyTimes()
		proc.Base.TxnOperator = txnOp
		return &Compile{
			addr:       "coord:6001",
			proc:       proc,
			pn:         &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Steps: []int32{0}}}},
			anal:       newAnalyzeModule(),
			lockTables: make(map[uint64]*plan.LockTarget),
			execType:   plan2.ExecTypeTP,
		}
	}
	newSource := func(c *Compile, addr string, isRemote bool) *Scope {
		magic := Normal
		if isRemote {
			magic = Remote
		}
		return &Scope{
			Magic:    magic,
			IsRemote: isRemote,
			NodeInfo: engine.Node{Addr: addr, Mcpu: 1},
			Proc:     c.proc.NewNoContextChildProc(0),
		}
	}
	exactTarget := func() *plan.LockTarget {
		return &plan.LockTarget{
			TableId:          99,
			PrimaryColTyp:    plan.Type{Id: int32(types.T_int32)},
			Mode:             lockpb.LockMode_Exclusive,
			RequireExactRows: true,
		}
	}

	t.Run("RejectOptimisticTxn", func(t *testing.T) {
		c := newCompile(txn.TxnMode_Optimistic)
		node := &plan.Node{ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}}
		_, err := c.compileLock(node, []*Scope{newSource(c, c.addr, false)})
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	})

	t.Run("RejectNonExactOrTableLockTargets", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func(*plan.LockTarget)
		}{
			{"missing-exact-rows", func(lt *plan.LockTarget) { lt.RequireExactRows = false }},
			{"lock-table", func(lt *plan.LockTarget) { lt.LockTable = true }},
			{"lock-table-at-end", func(lt *plan.LockTarget) { lt.LockTableAtTheEnd = true }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := newCompile(txn.TxnMode_Pessimistic)
				target := exactTarget()
				tc.mutate(target)
				node := &plan.Node{ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{target}}
				_, err := c.compileLock(node, []*Scope{newSource(c, c.addr, false)})
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
			})
		}
	})

	t.Run("ForcesCoordinatorExecutionOnRemoteSource", func(t *testing.T) {
		c := newCompile(txn.TxnMode_Pessimistic)
		source := newSource(c, "worker:6001", true)
		node := &plan.Node{ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}}
		got, err := c.compileLock(node, []*Scope{source})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, c.addr, got[0].NodeInfo.Addr)
		require.Equal(t, []*Scope{source}, got[0].PreScopes)
		lockOp, ok := got[0].RootOp.(*lockop.LockOp)
		require.True(t, ok)
		require.True(t, lockOp.NoWait)
		_, remoteHasLock := source.RootOp.(*lockop.LockOp)
		require.False(t, remoteHasLock)
		lockOp.Release()

		// A parallel local source (Mcpu > 1) must also merge onto one coordinator-local LockOp.
		cPar := newCompile(txn.TxnMode_Pessimistic)
		parSource := newSource(cPar, cPar.addr, false)
		parSource.NodeInfo.Mcpu = 4
		gotPar, err := cPar.compileLock(&plan.Node{ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}}, []*Scope{parSource})
		require.NoError(t, err)
		require.Len(t, gotPar, 1)
		require.Equal(t, 1, gotPar[0].NodeInfo.Mcpu)
		require.Equal(t, []*Scope{parSource}, gotPar[0].PreScopes)
		parLockOp, ok := gotPar[0].RootOp.(*lockop.LockOp)
		require.True(t, ok)
		require.True(t, parLockOp.NoWait)
		parLockOp.Release()
	})

	t.Run("RejectPreLockedTableCollision", func(t *testing.T) {
		c := newCompile(txn.TxnMode_Pessimistic)
		target := exactTarget()
		c.lockTables[target.TableId] = &plan.LockTarget{TableId: target.TableId, LockTable: true}
		node := &plan.Node{ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{target}}
		_, err := c.compileLock(node, []*Scope{newSource(c, c.addr, false)})
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	})

	t.Run("RejectMultipleTargetsOrMultipleLockOps", func(t *testing.T) {
		c := newCompile(txn.TxnMode_Pessimistic)
		t1 := exactTarget()
		t2 := exactTarget()
		t2.TableId = 100
		node := &plan.Node{ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{t1, t2}}
		_, err := c.compileLock(node, []*Scope{newSource(c, c.addr, false)})
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		c2 := newCompile(txn.TxnMode_Pessimistic)
		single := &plan.Node{NodeType: plan.Node_LOCK_OP, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}}
		other := &plan.Node{NodeType: plan.Node_LOCK_OP, LockTargets: []*plan.LockTarget{t2}}
		c2.pn.GetQuery().Nodes = []*plan.Node{single, other}
		_, err = c2.compileLock(single, []*Scope{newSource(c2, c2.addr, false)})
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	})

	t.Run("CompileEntryRejectsUnsupportedBeforeLockMeta", func(t *testing.T) {
		newEntryCompile := func(
			t *testing.T,
			mode txn.TxnMode,
			disableLock bool,
			skipTableID uint64,
			skipMode lockpb.LockMode,
		) (*Compile, *int, *int) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: mode, Isolation: txn.TxnIsolation_RC}).AnyTimes()
			txnOp.EXPECT().NextSequence().Return(uint64(1)).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
			txnOp.EXPECT().LockSkipped(gomock.Any(), gomock.Any()).DoAndReturn(
				func(tableID uint64, m lockpb.LockMode) bool {
					return skipTableID != 0 && tableID == skipTableID && m == skipMode
				},
			).AnyTimes()
			proc.Base.TxnOperator = txnOp
			nodesCalls := 0
			dbCalls := 0
			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().Relation(gomock.Any(), "t", gomock.Any()).Return(newStubRelation("t"), nil).AnyTimes()
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Nodes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ bool, _ string, _ string, _ map[string]string) (engine.Nodes, error) {
					nodesCalls++
					return engine.Nodes{{Addr: "coord:6001", Mcpu: 1}}, nil
				},
			).AnyTimes()
			eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).DoAndReturn(
				func(_ context.Context, _ string, _ client.TxnOperator) (engine.Database, error) {
					dbCalls++
					return db, nil
				},
			).AnyTimes()
			return &Compile{
				addr:        "coord:6001",
				e:           eng,
				proc:        proc,
				anal:        newAnalyzeModule(),
				lockMeta:    NewLockMeta(),
				lockTables:  make(map[uint64]*plan.LockTarget),
				counterSet:  &perfcounter.CounterSet{},
				execType:    plan2.ExecTypeTP,
				disableLock: disableLock,
			}, &nodesCalls, &dbCalls
		}
		makeSelectPlan := func(nodes []*plan.Node, rootIdx int32) *plan.Plan {
			for _, n := range nodes {
				if n != nil && n.Stats == nil {
					n.Stats = plan2.DefaultStats()
				}
			}
			return &plan.Plan{
				Plan: &plan.Plan_Query{
					Query: &plan.Query{
						StmtType: plan.Query_SELECT,
						Nodes:    nodes,
						Steps:    []int32{rootIdx},
					},
				},
			}
		}
		tableScanNode := func() *plan.Node {
			return &plan.Node{
				NodeType: plan.Node_TABLE_SCAN,
				ObjRef:   &plan.ObjectRef{SchemaName: "db", ObjName: "t"},
				TableDef: &plan.TableDef{
					TblId: 99,
					Name:  "t",
					Cols: []*plan.ColDef{
						{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
					},
				},
			}
		}

		cases := []struct {
			name        string
			mode        txn.TxnMode
			disableLock bool
			skipTableID uint64
			skipMode    lockpb.LockMode
			preLockID   uint64
			nodes       func() ([]*plan.Node, int32)
		}{
			{
				name: "optimistic-nowait",
				mode: txn.TxnMode_Optimistic,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name: "optimistic-skip-locked",
				mode: txn.TxnMode_Optimistic,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name:        "pessimistic-disable-lock-nowait",
				mode:        txn.TxnMode_Pessimistic,
				disableLock: true,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name:        "pessimistic-disable-lock-skip-locked",
				mode:        txn.TxnMode_Pessimistic,
				disableLock: true,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name:        "pessimistic-lock-skipped-nowait-exclusive",
				mode:        txn.TxnMode_Pessimistic,
				skipTableID: 99,
				skipMode:    lockpb.LockMode_Exclusive,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name:        "pessimistic-lock-skipped-nowait-shared",
				mode:        txn.TxnMode_Pessimistic,
				skipTableID: 99,
				skipMode:    lockpb.LockMode_Shared,
				nodes: func() ([]*plan.Node, int32) {
					shared := exactTarget()
					shared.Mode = lockpb.LockMode_Shared
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{shared}},
					}, 1
				},
			},
			{
				name:        "pessimistic-lock-skipped-skip-locked",
				mode:        txn.TxnMode_Pessimistic,
				skipTableID: 99,
				skipMode:    lockpb.LockMode_Exclusive,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name: "pessimistic-multi-target-nowait",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					t2 := exactTarget()
					t2.TableId = 100
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget(), t2}},
					}, 1
				},
			},
			{
				name: "pessimistic-multi-lock-op-nowait",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					t2 := exactTarget()
					t2.TableId = 100
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}},
						{NodeType: plan.Node_LOCK_OP, Children: []int32{1}, LockTargets: []*plan.LockTarget{t2}},
					}, 2
				},
			},
			{
				name: "pessimistic-non-exact-table-lock-nowait",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					bad := exactTarget()
					bad.LockTable = true
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{bad}},
					}, 1
				},
			},
			{
				name:      "pessimistic-prelocked-table-collision",
				mode:      txn.TxnMode_Pessimistic,
				preLockID: 99,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
			{
				name: "pessimistic-skip-locked-table-lock",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					bad := exactTarget()
					bad.LockTable = true
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{bad}},
					}, 1
				},
			},
			{
				name: "pessimistic-skip-locked-non-exact",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					bad := exactTarget()
					bad.RequireExactRows = false
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{bad}},
					}, 1
				},
			},
			{
				name: "pessimistic-skip-locked-lock-table-at-end",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					bad := exactTarget()
					bad.LockTableAtTheEnd = true
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{bad}},
					}, 1
				},
			},
			{
				name: "pessimistic-skip-locked-multi-target",
				mode: txn.TxnMode_Pessimistic,
				nodes: func() ([]*plan.Node, int32) {
					t2 := exactTarget()
					t2.TableId = 100
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{exactTarget(), t2}},
					}, 1
				},
			},
			{
				name:      "pessimistic-skip-locked-prelocked-collision",
				mode:      txn.TxnMode_Pessimistic,
				preLockID: 99,
				nodes: func() ([]*plan.Node, int32) {
					return []*plan.Node{
						tableScanNode(),
						{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockSkipLocked, LockTargets: []*plan.LockTarget{exactTarget()}},
					}, 1
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				c, nodesCalls, dbCalls := newEntryCompile(t, tc.mode, tc.disableLock, tc.skipTableID, tc.skipMode)
				if tc.preLockID != 0 {
					c.lockTables[tc.preLockID] = &plan.LockTarget{TableId: tc.preLockID, LockTable: true}
				}
				nodes, rootIdx := tc.nodes()
				err := c.Compile(context.Background(), makeSelectPlan(nodes, rootIdx), nil)
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
				require.False(t, c.needLockMeta, "unsupported NOWAIT/SKIP LOCKED plan must fail before enabling catalog lockMeta")
				require.Empty(t, c.lockMeta.metaTables, "unsupported plan must not collect mo_tables pre-locks")
				require.Equal(t, 0, *nodesCalls, "unsupported plan must fail before querying engine nodes")
				require.Equal(t, 0, *dbCalls, "unsupported plan must fail before touching catalog databases")
				require.Nil(t, c.pn, "unsupported plan must fail at Compile entry before binding plan state")
				require.Nil(t, c.scopes, "unsupported plan must not build or schedule execution scopes")
			})
		}

		// Controls: real TABLE_SCAN plans for ordinary SELECT, valid NOWAIT
		// (Exclusive and Shared), and valid SKIP LOCKED compile past Compile entry
		// and populate lockMeta on locking queries.
		t.Run("ordinary-select-passes-entry-gate", func(t *testing.T) {
			c, _, dbCalls := newEntryCompile(t, txn.TxnMode_Pessimistic, false, 0, 0)
			err := c.Compile(context.Background(), makeSelectPlan([]*plan.Node{tableScanNode()}, 0), nil)
			require.NoError(t, err)
			require.False(t, c.needLockMeta)
			require.Empty(t, c.lockMeta.metaTables)
			require.Greater(t, *dbCalls, 0)
			require.NotNil(t, c.pn)
			require.NotEmpty(t, c.scopes)
		})
		for _, ctrl := range []struct {
			name   string
			policy string
			mode   lockpb.LockMode
		}{
			{"valid-single-target-nowait-exclusive-passes-entry-gate", plan2.LockNoWait, lockpb.LockMode_Exclusive},
			{"valid-single-target-nowait-shared-passes-entry-gate", plan2.LockNoWait, lockpb.LockMode_Shared},
			{"valid-single-target-skip-locked-passes-entry-gate", plan2.LockSkipLocked, lockpb.LockMode_Exclusive},
		} {
			t.Run(ctrl.name, func(t *testing.T) {
				c, _, dbCalls := newEntryCompile(t, txn.TxnMode_Pessimistic, false, 0, 0)
				target := exactTarget()
				target.Mode = ctrl.mode
				nodes := []*plan.Node{
					tableScanNode(),
					{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: ctrl.policy, LockTargets: []*plan.LockTarget{target}},
				}
				err := c.Compile(context.Background(), makeSelectPlan(nodes, 1), nil)
				require.NoError(t, err)
				require.True(t, c.needLockMeta)
				require.NotEmpty(t, c.lockMeta.metaTables, "admitted TABLE_SCAN locking query must collect lockMeta")
				require.Greater(t, *dbCalls, 0)
				require.NotNil(t, c.pn)
				require.NotEmpty(t, c.scopes)
			})
		}

		// Retry compilation must preserve disableLock so a retried NOWAIT or
		// SKIP LOCKED plan cannot bypass Compile-entry physical lock validation.
		for _, policy := range []string{plan2.LockNoWait, plan2.LockSkipLocked} {
			t.Run("retry-compile-preserves-disable-lock-"+policy, func(t *testing.T) {
				c, nodesCalls, dbCalls := newEntryCompile(t, txn.TxnMode_Pessimistic, true, 0, 0)
				c.proc.ReplaceTopCtx(context.Background())
				c.pn = makeSelectPlan([]*plan.Node{
					tableScanNode(),
					{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: policy, LockTargets: []*plan.LockTarget{exactTarget()}},
				}, 1)
				runC, err := c.buildRetryCompile(false)
				if runC != nil {
					defer runC.Release()
				}
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
				require.Nil(t, runC)
				require.Equal(t, 0, *nodesCalls)
				require.Equal(t, 0, *dbCalls)
			})
		}
		t.Run("retry-compile-allows-valid-nowait-when-lock-enabled", func(t *testing.T) {
			c, _, dbCalls := newEntryCompile(t, txn.TxnMode_Pessimistic, false, 0, 0)
			c.proc.ReplaceTopCtx(context.Background())
			c.pn = makeSelectPlan([]*plan.Node{
				tableScanNode(),
				{NodeType: plan.Node_LOCK_OP, Children: []int32{0}, ExtraOptions: plan2.LockNoWait, LockTargets: []*plan.LockTarget{exactTarget()}},
			}, 1)
			runC, err := c.buildRetryCompile(false)
			require.NoError(t, err)
			require.NotNil(t, runC)
			defer runC.Release()
			require.False(t, runC.disableLock)
			require.True(t, runC.needLockMeta)
			require.NotEmpty(t, runC.lockMeta.metaTables)
			require.Greater(t, *dbCalls, 0)
		})
	})
}

func TestValidateForeignKeyParentTxnMode(t *testing.T) {
	ctx := context.Background()
	query := &plan.Query{DetectSqls: []string{"REPLACE_PARENT_LOCK:select 1 for update"}}

	require.NoError(t, validateForeignKeyParentTxnMode(ctx, query, true))
	require.ErrorContains(t, validateForeignKeyParentTxnMode(ctx, query, false),
		"optimistic transaction mode")
	query.DetectSqls = []string{"REPLACE_PARENT_PLAN:"}
	require.NoError(t, validateForeignKeyParentTxnMode(ctx, query, true))
	require.ErrorContains(t, validateForeignKeyParentTxnMode(ctx, query, false),
		"optimistic transaction mode")
	query.DetectSqls = []string{"UPDATE_PARENT_PLAN:"}
	require.NoError(t, validateForeignKeyParentTxnMode(ctx, query, true))
	require.ErrorContains(t, validateForeignKeyParentTxnMode(ctx, query, false),
		"UPDATE on a referenced parent table")
	require.NoError(t, validateForeignKeyParentTxnMode(ctx,
		&plan.Query{DetectSqls: []string{"select true"}}, false))
	require.NoError(t, validateForeignKeyParentTxnMode(ctx, nil, false))
}

func TestLockTableLocksAllPrePipelineTargets(t *testing.T) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			runtime.SetupServiceBasedRuntime("s1", rt)
			lockservice.RunLockServicesForTest(
				zap.DebugLevel,
				[]string{"s1"},
				time.Second,
				func(_ lockservice.LockTableAllocator, services []lockservice.LockService) {
					rt.SetGlobalVariables(runtime.LockService, services[0])

					ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
					defer cancel()

					sender, err := rpc.NewSender(rpc.Config{}, rt)
					require.NoError(t, err)

					txnClient := client.NewTxnClient("", sender, client.WithLockService(services[0]))
					txnClient.Resume()
					defer func() {
						require.NoError(t, txnClient.Close())
					}()

					txnOp, err := txnClient.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer func() {
						require.NoError(t, txnOp.Rollback(ctx))
					}()

					proc := process.NewTopProcess(
						ctx,
						mpool.MustNewZero(),
						txnClient,
						txnOp,
						nil,
						services[0],
						nil,
						nil,
						nil,
						nil,
						nil)
					c := &Compile{
						proc: proc,
						lockTables: map[uint64]*plan.LockTarget{
							10: {TableId: 10, PrimaryColTyp: plan.Type{Id: int32(types.T_int32)},
								Mode: lockpb.LockMode_Shared},
							11: {TableId: 11, PrimaryColTyp: plan.Type{Id: int32(types.T_int32)}},
						},
					}

					require.NoError(t, c.lockTable())
					require.True(t, txnOp.HasLockTable(10))
					require.True(t, txnOp.HasLockTable(11))

					sharedTxn, err := txnClient.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer func() { require.NoError(t, sharedTxn.Rollback(ctx)) }()
					sharedProc := process.NewTopProcess(ctx, mpool.MustNewZero(), txnClient, sharedTxn,
						nil, services[0], nil, nil, nil, nil, nil)
					require.NoError(t, lockop.LockTableWithMode(nil, sharedProc, 10,
						types.T_int32.ToType(), lockpb.LockMode_Shared, false))
				},
				nil,
			)
		},
	)
}
func newTestTxnClientAndOp(
	ctrl *gomock.Controller,
	workspaces ...client.Workspace,
) (client.TxnClient, client.TxnOperator) {
	return newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_SI, workspaces...)
}

func newTestTxnClientAndOpWithIsolation(
	ctrl *gomock.Controller,
	isolation txn.TxnIsolation,
	workspaces ...client.Workspace,
) (client.TxnClient, client.TxnOperator) {
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	workspace := client.Workspace(&Ws{})
	if len(workspaces) > 0 {
		workspace = workspaces[0]
	}
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{Isolation: isolation}).AnyTimes()
	txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
	txnOperator.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
	txnOperator.EXPECT().CheckLockTableBinds(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()
	return txnClient, txnOperator
}

var (
	_ func(*Compile, client.TxnOperator)       = MarkQueryRunning
	_ func(*Compile, client.TxnOperator) error = TryMarkQueryRunning
)

func TestMarkQueryRunningPreservesLegacyContract(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().EnterRunSqlWithTokenAndSQL(gomock.Any(), "select 1").Return(uint64(0))
	txnOperator.EXPECT().ExitRunSqlWithToken(uint64(0))

	c := &Compile{
		proc:      testutil.NewProcess(t),
		originSQL: "select 1",
	}
	MarkQueryRunning(c, txnOperator)
	require.True(t, c.proc.GetBaseProcessRunningStatus())
	require.Zero(t, c.runSqlToken)

	MarkQueryDone(c, txnOperator)
	require.False(t, c.proc.GetBaseProcessRunningStatus())
}

func TestTryMarkQueryRunningRejectsSealedTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	expectedErr := moerr.NewTxnClosedNoCtx([]byte("sealed"))
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), "select 1").
		Return(uint64(0), expectedErr)

	c := &Compile{
		proc:      testutil.NewProcess(t),
		originSQL: "select 1",
	}
	err := TryMarkQueryRunning(c, txnOperator)
	require.ErrorIs(t, err, expectedErr)
	require.Zero(t, c.runSqlToken)
	require.False(t, c.proc.GetBaseProcessRunningStatus())
}

func newTestTxnClientAndOpWithPessimistic(ctrl *gomock.Controller) (client.TxnClient, client.TxnOperator) {
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{
		Mode: txn.TxnMode_Pessimistic,
	}).AnyTimes()
	txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
	txnOperator.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
	txnOperator.EXPECT().CheckLockTableBinds(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()
	return txnClient, txnOperator
}

func TestDebugLogFor19288(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		bsql      string
		originSQL string
	}{
		{
			name:      "Retry Error",
			err:       moerr.NewTxnNeedRetryNoCtx(),
			bsql:      "SELECT * FROM test_table",
			originSQL: "INSERT INTO test_table VALUES (1, 'test')",
		},
		{
			name:      "Non-Retry Error",
			err:       moerr.NewInternalErrorNoCtx("internal error"),
			bsql:      "SELECT * FROM test_table",
			originSQL: "INSERT INTO test_table VALUES (1, 'test')",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			c := NewMockCompile(t)
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Txn().Return(txn.TxnMeta{
				Isolation: txn.TxnIsolation_RC,
			}).AnyTimes()
			c.proc.Base.TxnOperator = txnOperator
			c.originSQL = tt.originSQL
			c.debugLogFor19288(tt.err, tt.bsql)
		})
	}
}

func TestPreferPrimaryScopeResult(t *testing.T) {
	cleanupErr := process.ErrPipelineEndSignalDeliveryFailed
	executionErr := moerr.NewDuplicateEntryNoCtx("1000000", "")
	joinedExecutionErr := errors.Join(executionErr, context.Canceled)
	joinedDeadlineErr := errors.Join(context.DeadlineExceeded, context.Canceled)
	queryInterrupted := moerr.NewQueryInterrupted(context.Background())
	joinedCancellationErr := errors.Join(context.Canceled, queryInterrupted)
	internalCancelCtx, cancelInternal := context.WithCancelCause(context.Background())
	cancelInternal(executionErr)
	internalNormalCancelCtx, cancelInternalNormal := context.WithCancelCause(context.Background())
	cancelInternalNormal(nil)
	activeQueryCtx := context.Background()
	externalCancelCtx, cancelExternal := context.WithCancel(context.Background())
	cancelExternal()
	externalDeadlineCtx, cancelExternalDeadline := context.WithTimeout(context.Background(), 0)
	defer cancelExternalDeadline()
	queryDeadlineCauseCtx, cancelQueryDeadlineCause := context.WithTimeoutCause(
		context.Background(), 0, moerr.CauseInternalExecutorExec)
	defer cancelQueryDeadlineCause()
	pipelineDeadlineCauseCtx, cancelPipelineDeadlineCause := context.WithCancelCause(queryDeadlineCauseCtx)
	defer cancelPipelineDeadlineCause(nil)
	externalCause := moerr.NewInternalErrorNoCtx("client canceled query")
	externalCauseCtx, cancelExternalCause := context.WithCancelCause(context.Background())
	cancelExternalCause(externalCause)

	tests := []struct {
		name      string
		current   scopeRunResult
		candidate scopeRunResult
		want      error
	}{
		{name: "first error", candidate: scopeRunResult{err: cleanupErr}, want: cleanupErr},
		{name: "execution error replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "joined execution error replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: joinedExecutionErr}, want: joinedExecutionErr},
		{name: "joined independent deadline replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: joinedDeadlineErr}, want: context.DeadlineExceeded},
		{name: "causal cancellation replaces cleanup fallback with execution error", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: context.Canceled, ctx: internalCancelCtx}, want: executionErr},
		{name: "external cancellation replaces cleanup fallback with external cause", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: context.Canceled, ctx: externalCauseCtx}, want: externalCause},
		{name: "cleanup fallback does not replace execution error", current: scopeRunResult{err: executionErr}, candidate: scopeRunResult{err: cleanupErr}, want: executionErr},
		{name: "unresolved canceled sibling is secondary", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: context.Canceled}, want: cleanupErr},
		{name: "unresolved interrupted sibling is secondary", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: queryInterrupted}, want: cleanupErr},
		{name: "unresolved joined cancellation is secondary", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: joinedCancellationErr}, want: cleanupErr},
		{name: "internally canceled sibling resolves to execution error", current: scopeRunResult{err: context.Canceled, ctx: internalCancelCtx}, candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "normal internal cancellation is secondary", current: scopeRunResult{err: context.Canceled, ctx: internalNormalCancelCtx, queryCtx: activeQueryCtx}, candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "internally interrupted sibling resolves to execution error", current: scopeRunResult{err: queryInterrupted, ctx: internalCancelCtx}, candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "plain external cancellation remains primary", current: scopeRunResult{err: context.Canceled, ctx: externalCancelCtx, queryCtx: externalCancelCtx}, candidate: scopeRunResult{err: executionErr}, want: context.Canceled},
		{name: "external deadline remains primary", current: scopeRunResult{err: context.DeadlineExceeded, ctx: externalDeadlineCtx, queryCtx: externalDeadlineCtx}, candidate: scopeRunResult{err: executionErr}, want: context.DeadlineExceeded},
		{name: "query deadline classification survives custom timeout cause", current: scopeRunResult{err: context.DeadlineExceeded, ctx: pipelineDeadlineCauseCtx, queryCtx: queryDeadlineCauseCtx}, candidate: scopeRunResult{err: executionErr}, want: context.DeadlineExceeded},
		{name: "external cancellation cause remains primary", current: scopeRunResult{err: context.Canceled, ctx: externalCauseCtx, queryCtx: externalCauseCtx}, candidate: scopeRunResult{err: executionErr}, want: externalCause},
		{name: "first substantive error remains", current: scopeRunResult{err: executionErr}, candidate: scopeRunResult{err: moerr.NewInternalErrorNoCtx("later")}, want: executionErr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := preferPrimaryScopeResult(tt.current, tt.candidate)
			got, _ = got.resolveCancelCause()
			if errors.Is(tt.want, context.Canceled) || errors.Is(tt.want, context.DeadlineExceeded) {
				require.ErrorIs(t, got.err, tt.want)
			} else {
				require.Same(t, tt.want, got.err)
			}
		})
	}
}

// TestJoinMapCancellationScopeCause exercises the error across the message and
// scope owners, including both result arrival orders and query cancellation.
func TestJoinMapCancellationScopeCause(t *testing.T) {
	fk := moerr.NewErrFKNoReferencedRow2(context.Background())
	query := context.Background()
	pipeCtx, cancel := context.WithCancelCause(query)
	cancel(fk)
	board := message.NewMessageBoard()
	require.True(t, message.FinalizeJoinMapBuildError(board, 32560, false, 0, context.Canceled))
	_, buildErr := message.ReceiveJoinMap(32560, false, 0, board, context.Background())
	require.Error(t, buildErr)

	wire := &pipelinepb.Message{}
	wire.SetMoError(query, buildErr)
	wireErr, ok := wire.TryToGetMoErr()
	require.True(t, ok)
	for _, candidate := range []error{buildErr, wireErr} {
		for _, cancellationFirst := range []bool{true, false} {
			first := scopeRunResult{err: candidate, ctx: pipeCtx, queryCtx: query}
			second := scopeRunResult{err: fk, ctx: pipeCtx, queryCtx: query}
			if !cancellationFirst {
				first, second = second, first
			}
			got := preferPrimaryScopeResult(first, second)
			require.True(t, moerr.IsMoErrCode(got.err, fk.ErrorCode()), got.err)
		}
	}

	queryCanceled, stopQuery := context.WithCancel(context.Background())
	stopQuery()
	got := preferPrimaryScopeResult(scopeRunResult{err: buildErr, ctx: queryCanceled, queryCtx: queryCanceled}, scopeRunResult{err: fk})
	require.ErrorIs(t, got.err, context.Canceled)

	deadlineWire := &pipelinepb.Message{}
	deadlineWire.SetMoError(query, message.NewJoinMapBuildError(context.DeadlineExceeded).AsError())
	deadlineErr, ok := deadlineWire.TryToGetMoErr()
	require.True(t, ok)
	independentPipeline, stopPipeline := context.WithCancel(query)
	stopPipeline()
	gotErr, _ := process.ResolvePipelineError(deadlineErr, independentPipeline, query)
	require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrRPCTimeout), gotErr)
}

type scopeRunCancelErrorOperator struct {
	*colexec.MockOperator
	cancelCause error
	runErr      error
}

func (op *scopeRunCancelErrorOperator) Call(proc *process.Process) (vm.CallResult, error) {
	proc.Cancel(op.cancelCause)
	return vm.NewCallResult(), op.runErr
}

func TestScopeRunPreservesPrimaryErrorAcrossCancellation(t *testing.T) {
	primaryErr := moerr.NewInternalErrorNoCtx("hash build memory budget exceeded")
	tests := []struct {
		name        string
		cancelCause error
		runErr      error
		want        error
	}{
		{
			name:        "substantive execution error survives normal sibling cancellation",
			cancelCause: nil,
			runErr:      primaryErr,
			want:        primaryErr,
		},
		{
			name:        "joined execution error survives normal sibling cancellation",
			cancelCause: nil,
			runErr:      errors.Join(primaryErr, context.Canceled),
			want:        primaryErr,
		},
		{
			name:        "cancellation resolves to substantive pipeline cause",
			cancelCause: primaryErr,
			runErr:      context.Canceled,
			want:        primaryErr,
		},
		{
			name:        "normal internal cancellation remains secondary",
			cancelCause: nil,
			runErr:      context.Canceled,
			want:        nil,
		},
		{
			name:        "independent operator deadline survives normal cancellation",
			cancelCause: nil,
			runErr:      context.DeadlineExceeded,
			want:        context.DeadlineExceeded,
		},
		{
			name:        "joined independent deadline survives normal cancellation",
			cancelCause: nil,
			runErr:      errors.Join(context.DeadlineExceeded, context.Canceled),
			want:        context.DeadlineExceeded,
		},
		{
			name:        "joined cancellation fallout remains secondary",
			cancelCause: nil,
			runErr: errors.Join(
				context.Canceled,
				moerr.NewQueryInterrupted(context.Background())),
			want: nil,
		},
		{
			name:        "joined cancellation fallout resolves to substantive cause",
			cancelCause: primaryErr,
			runErr: errors.Join(
				context.Canceled,
				moerr.NewQueryInterrupted(context.Background())),
			want: primaryErr,
		},
		{
			name:        "joined independent deadline survives substantive cancellation cause",
			cancelCause: primaryErr,
			runErr:      errors.Join(context.DeadlineExceeded, context.Canceled),
			want:        context.DeadlineExceeded,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.BuildPipelineContext(context.Background())
			op := &scopeRunCancelErrorOperator{
				MockOperator: colexec.NewMockOperator(),
				cancelCause:  test.cancelCause,
				runErr:       test.runErr,
			}
			scope := &Scope{RootOp: op, Proc: proc}
			compile := &Compile{proc: proc}

			got := scope.Run(compile)
			if test.want == nil {
				require.NoError(t, got)
			} else {
				require.ErrorIs(t, got, test.want)
			}
		})
	}
}

func TestScopeRunPreservesQueryDeadlineClassification(t *testing.T) {
	tests := []struct {
		name   string
		runErr error
	}{
		{name: "deadline", runErr: context.DeadlineExceeded},
		{name: "canceled child", runErr: context.Canceled},
		{name: "query interrupted", runErr: moerr.NewQueryInterrupted(context.Background())},
		{name: "joined deadline and cancellation", runErr: errors.Join(context.DeadlineExceeded, context.Canceled)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			deadlineCtx, cancelDeadline := context.WithTimeoutCause(
				context.Background(), 0, moerr.CauseInternalExecutorExec)
			defer cancelDeadline()
			queryCtx := proc.Base.GetContextBase().BuildQueryCtx(deadlineCtx)
			proc.BuildPipelineContext(queryCtx)

			op := &scopeRunCancelErrorOperator{
				MockOperator: colexec.NewMockOperator(),
				runErr:       test.runErr,
			}
			got := (&Scope{RootOp: op, Proc: proc}).Run(&Compile{proc: proc})
			require.ErrorIs(t, got, context.DeadlineExceeded)
			require.NotErrorIs(t, got, moerr.CauseInternalExecutorExec)

			attached := moerr.AttachCause(deadlineCtx, got)
			require.ErrorIs(t, attached, context.DeadlineExceeded)
			require.ErrorIs(t, attached, moerr.CauseInternalExecutorExec)
		})
	}
}

func TestLockMeta_doLock(t *testing.T) {
	lm := &LockMeta{
		database_table_id: 11230,
		table_table_id:    123123,
		metaTables: map[metaTableKey]struct{}{
			{table: "test1"}: {},
		},
		lockDbExe:    nil,
		lockTableExe: nil,
		lockMetaVecs: nil,
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	proc.Ctx = context.Background()
	eng := mock_frontend.NewMockEngine(ctrl)

	assert.Error(t, lm.doLock(eng, proc))
}

func TestLockMetaInitRetriesAfterPartialFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), catalog.System_Account)
	eng := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	databaseRel := mock_frontend.NewMockRelation(ctrl)
	tableRel := mock_frontend.NewMockRelation(ctrl)
	lookupErr := moerr.NewInternalErrorNoCtx("lookup mo_tables")

	eng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, gomock.Any()).Return(database, nil).Times(2)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_DATABASE, gomock.Any()).Return(databaseRel, nil).Times(2)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_TABLES, gomock.Any()).Return(nil, lookupErr).Times(1)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_TABLES, gomock.Any()).Return(tableRel, nil).Times(1)
	databaseRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).Times(1)
	tableRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(2)).Times(1)
	tableRel.EXPECT().Reset(gomock.Any()).Return(nil).Times(1)
	databaseRel.EXPECT().Reset(gomock.Any()).Return(nil).Times(1)

	lm := NewLockMeta()
	require.ErrorIs(t, lm.initLockExe(eng, proc), lookupErr)
	require.Nil(t, lm.lockDbExe)
	require.Nil(t, lm.lockTableExe)
	require.Nil(t, lm.database_rel)
	require.Nil(t, lm.table_rel)

	require.NoError(t, lm.initLockExe(eng, proc))
	require.NotNil(t, lm.lockDbExe)
	require.NotNil(t, lm.lockTableExe)
	require.Same(t, databaseRel, lm.database_rel)
	require.Same(t, tableRel, lm.table_rel)
	require.NoError(t, lm.initLockExe(eng, proc))

	lm.clear(proc)
	proc.Free()
}

func TestCompileClearReleasesLockMetaBeforeProcess(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := allocateNewCompile(proc)
	c.lockMeta = NewLockMeta()
	c.lockMeta.lockMetaVecs = []*vector.Vector{vector.NewVec(types.T_uint32.ToType())}

	require.NotPanics(t, c.clear)
	require.Nil(t, c.proc)
	require.Nil(t, c.lockMeta)
}

func TestCompileShuffleGroupUsesDistributedPathWhenScopeMcpuDiffersFromDop(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 1)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 16)
	for _, resultScope := range result {
		require.IsType(t, &group.Group{}, resultScope.RootOp)
	}
	require.Len(t, result[0].PreScopes, 1)
	require.IsType(t, &shuffle.Shuffle{}, result[0].PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
}

func TestCompileShuffleGroupSupportsOrderedGroupConcat(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return int64(1024), nil
	})
	aggNode, nodes := newShuffleGroupTestNodes(16)
	aggNode.AggList = []*plan.Expr{{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				ObjName: plan2.NameGroupConcat,
			},
			AggConfigType: plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER,
		}},
	}}
	scope := newShuffleGroupInputScope(t, 1)

	require.True(t, hasOrderedGroupConcat(aggNode))
	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 16)
	for _, resultScope := range result {
		groupOp, ok := resultScope.RootOp.(*group.Group)
		require.True(t, ok)
		require.True(t, groupOp.NeedEval)
	}
	require.IsType(t, &shuffle.Shuffle{}, result[0].PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
}

func TestCompileShuffleGroupGatesOrderedAggregateByProtocolVersion(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, _ := newShuffleGroupTestNodes(16)
	aggNode.AggList = []*plan.Expr{{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				ObjName: plan2.NameGroupConcat,
			},
			AggConfigType: plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER,
		}},
	}}
	rt := runtime.ServiceRuntime(c.proc.GetService())
	defer rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)

	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion5)
	require.False(t, c.supportsRemoteOrderedAggregates())
	require.False(t, c.canCompileShuffleGroup(aggNode),
		"mixed-version clusters must keep the final ordered aggregate local")

	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion6)
	require.True(t, c.supportsRemoteOrderedAggregates())
	require.True(t, c.canCompileShuffleGroup(aggNode))

	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion5)
	require.False(t, c.canCompileShuffleGroup(aggNode),
		"rollback must disable the v6 pipeline field before contacting old CNs")

	aggNode.AggList = nil
	require.True(t, c.canCompileShuffleGroup(aggNode),
		"legacy shuffle aggregates remain safe on protocol v5")
}

func TestCompileShuffleGroupUsesDistributedPathWhenInputScopesNotSingle(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope1 := newShuffleGroupInputScope(t, 1)
	scope2 := newShuffleGroupInputScope(t, 1)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope1, scope2}, nodes)

	require.Len(t, result, 16)
	for _, resultScope := range result {
		require.IsType(t, &group.Group{}, resultScope.RootOp)
	}
	require.Len(t, result[0].PreScopes, 1)
	for _, input := range result[0].PreScopes {
		require.IsType(t, &shuffle.Shuffle{}, input.RootOp.GetOperatorBase().GetChildren(0))
	}
}

func TestCompileShuffleGroupUsesLocalPathWhenScopeMcpuMatchesDop(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 16)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	require.Same(t, scope, result[0])
	require.IsType(t, &group.Group{}, result[0].RootOp)
	shuffleOp, ok := result[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.Equal(t, int32(16), shuffleOp.BucketNum)
	require.Equal(t, int32(0), shuffleOp.CurrentShuffleIdx)
}

func TestCompileShuffleGroupKeepsNestedShuffleLocal(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 16)
	inner := shuffle.NewArgument()
	inner.BucketNum = 16
	scope.setRootOperator(inner)
	scope.setRootOperator(colexec.NewMockOperator())

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	require.Same(t, scope, result[0])
	require.IsType(t, &group.Group{}, result[0].RootOp)
	outer, ok := result[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.False(t, outer.DrainAllBuckets)
	middle := outer.GetOperatorBase().GetChildren(0)
	nestedInner, ok := middle.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.False(t, nestedInner.DrainAllBuckets)
}

func TestCompileShuffleJoinKeepsNestedShuffleLocal(t *testing.T) {
	const dop = int32(16)
	for _, nestedSide := range []string{"probe", "build"} {
		t.Run(nestedSide, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: int(dop)}})
			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			probe := newShuffleJoinTestScope(t, c.cnList[0], int(dop))
			build := newShuffleJoinTestScope(t, c.cnList[0], int(dop))

			inner := shuffle.NewArgument()
			inner.BucketNum = dop
			if nestedSide == "probe" {
				probe.setRootOperator(inner)
				probe.setRootOperator(colexec.NewMockOperator())
			} else {
				build.setRootOperator(inner)
				build.setRootOperator(colexec.NewMockOperator())
			}

			result := c.compileShuffleJoin(node, left, right, []*Scope{probe}, []*Scope{build})

			require.Len(t, result, 1,
				"the asynchronous local exchange permits nested fixed-bucket shuffles")
			require.Same(t, probe, result[0])
			_, probeIsDispatch := probe.RootOp.(*dispatch.Dispatch)
			_, buildIsDispatch := build.RootOp.(*dispatch.Dispatch)
			require.False(t, probeIsDispatch)
			require.False(t, buildIsDispatch)
		})
	}
}

func TestCompileShuffleJoinKeepsReusableLocalShuffle(t *testing.T) {
	const dop = int32(4)
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: int(dop)}})
	node := newShuffleJoinTestNode(dop)
	left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
	right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
	probe := newShuffleJoinTestScope(t, c.cnList[0], int(dop))
	build := newShuffleJoinTestScope(t, c.cnList[0], int(dop))
	inner := shuffle.NewArgument()
	inner.BucketNum = dop
	probe.setRootOperator(inner)

	result := c.compileShuffleJoin(node, left, right, []*Scope{probe}, []*Scope{build})

	require.Len(t, result, 1,
		"reusing an existing probe partition must keep the single local fast path")
}

func TestCompileLocalShuffleJoinOnlySkipsProvenProbeShuffle(t *testing.T) {
	const dop = int32(4)
	tests := []struct {
		name             string
		method           plan.ShuffleMethod
		shuffleType      plan.ShuffleType
		wantProbeShuffle bool
	}{
		{
			name:             "normal strategy repartitions probe",
			method:           plan.ShuffleMethod_Normal,
			wantProbeShuffle: true,
		},
		{
			name:             "normal range strategy repartitions probe",
			method:           plan.ShuffleMethod_Normal,
			shuffleType:      plan.ShuffleType_Range,
			wantProbeShuffle: true,
		},
		{
			name:   "proved reuse keeps probe partition",
			method: plan.ShuffleMethod_Reuse,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cn := engine.Node{Addr: "cn1:6001", Mcpu: int(dop)}
			c := newCompileForShuffleJoinTest(t, engine.Nodes{cn})
			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = tt.method
			node.Stats.HashmapStats.ShuffleType = tt.shuffleType
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			probe := newShuffleJoinTestScope(t, cn, int(dop))
			build := newShuffleJoinTestScope(t, cn, int(dop))
			originalProbeRoot := probe.RootOp

			result := c.compileLocalShuffleJoin(
				node, left, right, []*Scope{probe}, []*Scope{build},
			)

			require.Len(t, result, 1)
			probeInput := result[0].RootOp.GetOperatorBase().GetChildren(0)
			if tt.wantProbeShuffle {
				require.IsType(t, &shuffle.Shuffle{}, probeInput)
				probeShuffle := probeInput.(*shuffle.Shuffle)
				require.Equal(t, int32(tt.shuffleType), probeShuffle.ShuffleType)
				require.Same(t, originalProbeRoot, probeInput.GetOperatorBase().GetChildren(0))
			} else {
				require.Same(t, originalProbeRoot, probeInput)
			}
		})
	}
}

func TestCompileShuffleJoinDistributesSinkScanHashbuild(t *testing.T) {
	const dop = int32(2)
	tests := []struct {
		name        string
		joinType    plan.Node_JoinType
		isRightJoin bool
		sinkOnBuild bool
	}{
		{
			name:     "probe-side sink inner join",
			joinType: plan.Node_INNER,
		},
		{
			name:        "build-side sink right dedup join",
			joinType:    plan.Node_DEDUP,
			isRightJoin: true,
			sinkOnBuild: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nodes := engine.Nodes{
				{Id: "cn-local", Addr: "cn-local:6001", Mcpu: int(dop)},
				{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: int(dop)},
			}
			c := newCompileForShuffleJoinTest(t, nodes)
			c.execType = plan2.ExecTypeAP_MULTICN
			node := newShuffleJoinTestNode(dop)
			node.JoinType = test.joinType
			node.IsRightJoin = test.isRightJoin
			if test.joinType == plan.Node_DEDUP {
				node.DedupJoinCtx = &plan.DedupJoinCtx{}
			}
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}

			sinkMerge := merge.NewArgument().WithSinkScan(true)
			sinkRoot := projection.NewArgument()
			sinkRoot.AppendChild(sinkMerge)
			probe := newShuffleJoinTestScope(t, nodes[1], 1)
			build := newShuffleJoinTestScope(t, nodes[1], 1)
			var sinkScope *Scope
			if test.sinkOnBuild {
				build = newShuffleJoinTestScope(t, nodes[0], 1)
				sinkScope = build
			} else {
				probe = newShuffleJoinTestScope(t, nodes[0], 1)
				sinkScope = probe
			}
			sinkScope.RootOp = sinkRoot

			result := c.compileShuffleJoin(node, left, right, []*Scope{probe}, []*Scope{build})

			require.Len(t, result, len(nodes)*int(dop))
			hashbuildByCN := make(map[string]int)
			for _, scope := range result {
				require.NotNil(t, scope)
				require.NotEmpty(t, scope.PreScopes)
				require.IsType(t, &hashbuild.HashBuild{}, scope.PreScopes[0].RootOp)
				hashbuildByCN[scope.NodeInfo.Addr]++
				if scope.NodeInfo.Addr == nodes[1].Addr {
					_, hasSinkScan := sinkScanDependencyNode([]*Scope{scope})
					require.False(t, hasSinkScan,
						"the in-process SINK_SCAN dependency must never enter a remote scope tree")
				}
			}
			require.Equal(t, int(dop), hashbuildByCN[nodes[0].Addr])
			require.Equal(t, int(dop), hashbuildByCN[nodes[1].Addr])

			sinkDispatch, ok := sinkScope.RootOp.(*dispatch.Dispatch)
			require.True(t, ok)
			require.Len(t, sinkDispatch.LocalRegs, int(dop))
			require.Len(t, sinkDispatch.RemoteRegs, int(dop))

			localSinkOwners := 0
			for _, scope := range result {
				_, hasSinkScan := sinkScanDependencyNode([]*Scope{scope})
				if hasSinkScan {
					localSinkOwners++
					require.Equal(t, nodes[0].Addr, scope.NodeInfo.Addr)
				}
			}
			require.Equal(t, 1, localSinkOwners,
				"the local SINK_SCAN producer must be started by exactly one receiver tree")

			grouped := c.groupShuffleBucketsByCNIfNeeded(result)
			require.Len(t, grouped, len(nodes))
			for _, scope := range grouped {
				if scope.NodeInfo.Addr == nodes[1].Addr {
					require.True(t, checkPipelineStandaloneExecutableAtRemote(scope),
						"the remote CN bucket group must own every local receiver targeted by its dispatch")
				}
			}
		})
	}
}

func TestCompileJoinGroupsExternalSinkScanOwner(t *testing.T) {
	const dop = int32(2)
	for _, workerCount := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d scheduled workers", workerCount), func(t *testing.T) {
			workers := make(engine.Nodes, workerCount)
			for i := range workers {
				workers[i] = engine.Node{
					Id:   fmt.Sprintf("cn-remote-%d", i),
					Addr: fmt.Sprintf("cn-remote-%d:6001", i),
					Mcpu: int(dop),
				}
			}
			owner := engine.Node{
				Id:   "cn-sink-owner",
				Addr: "cn-sink-owner:6001",
				Mcpu: int(dop),
			}
			c := newCompileForShuffleJoinTest(t, workers)
			c.addr = owner.Addr
			c.execType = plan2.ExecTypeAP_MULTICN

			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			sinkMerge := merge.NewArgument().WithSinkScan(true)
			sinkRoot := projection.NewArgument()
			sinkRoot.AppendChild(sinkMerge)
			probe := newShuffleJoinTestScope(t, owner, 1)
			probe.RootOp = sinkRoot
			build := newShuffleJoinTestScope(t, workers[0], 1)

			buckets := c.compileJoin(node, left, right, []*Scope{probe}, []*Scope{build})
			require.Len(t, buckets, (workerCount+1)*int(dop))

			grouped := c.groupShuffleBucketsByCNIfNeeded(buckets)
			require.Len(t, grouped, workerCount+1)

			groupedByCN := make(map[string]*Scope, len(grouped))
			sinkOwnerGroups := 0
			for _, scope := range grouped {
				groupedByCN[scope.NodeInfo.Addr] = scope
				_, hasSinkScan := sinkScanDependencyNode([]*Scope{scope})
				if hasSinkScan {
					sinkOwnerGroups++
					require.Equal(t, owner.Addr, scope.NodeInfo.Addr)
				}
			}
			require.Equal(t, 1, sinkOwnerGroups)
			require.Contains(t, groupedByCN, owner.Addr)
			for _, worker := range workers {
				remoteGroup, ok := groupedByCN[worker.Addr]
				require.True(t, ok)
				require.True(t, checkPipelineStandaloneExecutableAtRemote(remoteGroup),
					"each remote CN group must own every receiver targeted by its local dispatches")
			}
		})
	}
}

func newCompileForShuffleGroupTest(t *testing.T) *Compile {
	c := NewMockCompile(t)
	c.execType = plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{}
	return c
}

func newShuffleGroupInputScope(t *testing.T, mcpu int) *Scope {
	scope := newScope(Merge)
	scope.NodeInfo = engine.Node{Addr: "127.0.0.1:18000", Mcpu: mcpu}
	scope.Proc = testutil.NewProcess(t)
	scope.setRootOperator(colexec.NewMockOperator())
	return scope
}

func newShuffleGroupTestNodes(dop int32) (*plan.Node, []*plan.Node) {
	col := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{ColPos: 0},
		},
	}
	child := &plan.Node{
		NodeId:   3,
		NodeType: plan.Node_SORT,
		Stats:    &plan.Stats{Dop: dop},
		ProjectList: []*plan.Expr{
			col,
		},
	}
	agg := &plan.Node{
		NodeId:   4,
		NodeType: plan.Node_AGG,
		Stats: &plan.Stats{
			Dop: dop,
			HashmapStats: &plan.HashMapStats{
				Shuffle:       true,
				ShuffleColIdx: 0,
				ShuffleType:   plan.ShuffleType_Range,
				ShuffleMethod: plan.ShuffleMethod_Normal,
			},
		},
		Children: []int32{0},
		GroupBy:  []*plan.Expr{col},
	}
	return agg, []*plan.Node{child}
}

func TestDistributedShuffleJoinFallsBackFromPackedReuse(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}})
	node := newShuffleJoinTestNode(4)
	probe := newShuffleJoinTestScope(t, c.cnList[0], 4)
	build := newShuffleJoinTestScope(t, c.cnList[0], 4)

	result := c.newShuffleJoinScopeList([]*Scope{probe}, []*Scope{build}, node)

	require.Len(t, result, 4)
	require.Equal(t, plan.ShuffleMethod_Reuse, node.Stats.HashmapStats.ShuffleMethod,
		"the physical fallback must not mutate reusable plan metadata")
	probeDispatch, ok := probe.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, probeDispatch.LocalRegs, 4)
	require.Equal(t, []int{0, 1, 2, 3}, probeDispatch.ShuffleRegIdxLocal)
	require.IsType(t, &shuffle.Shuffle{}, probeDispatch.GetOperatorBase().GetChildren(0))
	buildDispatch, ok := build.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, buildDispatch.LocalRegs, 4)
	require.Equal(t, []int{0, 1, 2, 3}, buildDispatch.ShuffleRegIdxLocal)
}

func TestDistributedShuffleJoinKeepsMaterializedReuse(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}})
	node := newShuffleJoinTestNode(4)
	probes := make([]*Scope, 4)
	probeRoots := make([]vm.Operator, 4)
	for i := range probes {
		probes[i] = newShuffleJoinTestScope(t, c.cnList[0], 1)
		probeRoots[i] = probes[i].RootOp
	}
	build := newShuffleJoinTestScope(t, c.cnList[0], 4)

	result := c.newShuffleJoinScopeList(probes, []*Scope{build}, node)

	require.Len(t, result, 4)
	for i := range probes {
		require.Same(t, probes[i], result[i])
		require.Same(t, probeRoots[i], probes[i].RootOp,
			"valid reuse must not add a probe shuffle")
	}
	buildDispatch, ok := build.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, buildDispatch.LocalRegs, 4)
}

func TestDistributedShuffleJoinRejectsMisorderedReuse(t *testing.T) {
	nodes := engine.Nodes{
		{Addr: "cn1:6001", Mcpu: 2},
		{Addr: "cn2:6001", Mcpu: 2},
	}
	c := newCompileForShuffleJoinTest(t, nodes)
	c.execType = plan2.ExecTypeAP_MULTICN
	node := newShuffleJoinTestNode(2)
	probes := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}
	builds := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}

	result := c.newShuffleJoinScopeList(probes, builds, node)

	require.Len(t, result, 4)
	require.NotSame(t, probes[0], result[0],
		"noncanonical bucket order must materialize a new distributed shuffle layout")
}

func TestDistributedShuffleJoinRejectsMultiCNDedupReuse(t *testing.T) {
	nodes := engine.Nodes{
		{Addr: "cn1:6001", Mcpu: 2},
		{Addr: "cn2:6001", Mcpu: 2},
	}
	c := newCompileForShuffleJoinTest(t, nodes)
	c.execType = plan2.ExecTypeAP_MULTICN
	node := newShuffleJoinTestNode(2)
	node.JoinType = plan.Node_DEDUP
	probes := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}
	builds := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}

	result := c.newShuffleJoinScopeList(probes, builds, node)

	require.Len(t, result, 4,
		"multi-CN DEDUP normalization must force a physical reshuffle")
}

func newCompileForShuffleJoinTest(t *testing.T, nodes engine.Nodes) *Compile {
	c := NewMockCompile(t)
	c.addr = nodes[0].Addr
	c.cnList = nodes
	c.execType = plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{}
	return c
}

func newShuffleJoinTestScope(t *testing.T, node engine.Node, mcpu int) *Scope {
	scope := newScope(Remote)
	scope.NodeInfo = scopeNodeWithMcpu(node, mcpu)
	scope.Proc = testutil.NewProcess(t)
	scope.setRootOperator(colexec.NewMockOperator())
	return scope
}

func newShuffleJoinTestNode(dop int32) *plan.Node {
	leftCol := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: 0,
			ColPos: 0,
		}},
	}
	rightCol := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: 1,
			ColPos: 0,
		}},
	}
	eq, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{leftCol, rightCol})
	if err != nil {
		panic(err)
	}
	return &plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Stats: &plan.Stats{
			Dop:      dop,
			TableCnt: 1000,
			HashmapStats: &plan.HashMapStats{
				Shuffle:       true,
				ShuffleColIdx: 0,
				ShuffleType:   plan.ShuffleType_Hash,
				ShuffleMethod: plan.ShuffleMethod_Reuse,
			},
		},
		OnList: []*plan.Expr{eq},
		SendMsgList: []plan.MsgHeader{{
			MsgType: int32(message.MsgJoinMap),
			MsgTag:  1,
		}},
	}
}

func TestNewCompileCapturesCNLabelsForNestedExecution(t *testing.T) {
	proc := testutil.NewProcess(t)
	labels := map[string]string{"account": "tp", "role": "tp"}
	c := NewCompile("local:6001", "db", "select 1", "tenant", "user", nil, proc, nil, false, labels, time.Now())
	defer c.Release()

	require.Equal(t, labels, c.cnLabel)
	require.Equal(t, labels, proc.Base.SessionInfo.CNLabels)

	labels["role"] = "ap"
	require.Equal(t, "tp", c.cnLabel["role"])
	require.Equal(t, "tp", proc.Base.SessionInfo.CNLabels["role"])

	c.cnLabel["account"] = "other"
	require.Equal(t, "tp", proc.Base.SessionInfo.CNLabels["account"])
}

func TestNestedCompilePreservesStrictPoolFailure(t *testing.T) {
	parentProc := testutil.NewProcess(t)
	labels := map[string]string{"account": "tp", "role": "tp"}
	parent := NewCompile("local:6001", "db", "outer", "tenant", "user", nil, parentProc, nil, false, labels, time.Now())
	defer parent.Release()
	intent := schedule.SchedulingIntent{
		Explicit:          true,
		PoolFallback:      schedule.PoolFallbackStrict,
		EmptyWorkerPolicy: schedule.EmptyWorkerFail,
	}
	parent.SetQuerySchedulingIntent(intent)

	opts := executor.Options{}.
		WithCNLabels(parentProc.Base.SessionInfo.CNLabels).
		WithQuerySchedulingIntent(parentProc.Base.SessionInfo.QuerySchedulingIntent)
	nestedProc := testutil.NewProcess(t)
	nested := NewCompile(
		"local:6001", "db", "nested", "tenant", "user", nil, nestedProc, nil, true, opts.CNLabels(), time.Now())
	defer nested.Release()
	nested.SetQuerySchedulingIntent(opts.QuerySchedulingIntent())
	nested.execType = plan2.ExecTypeAP_MULTICN
	nested.e = &schedulerProviderTestEngine{schedulerTestEngine: &schedulerTestEngine{}}

	_, err := nested.scheduleQueryWorkers()
	require.ErrorContains(t, err, schedule.ReasonNoCandidateCN)
	require.Equal(t, labels, nested.cnLabel)
	require.Equal(t, intent, nested.querySchedulingIntent)
}

// TestNewCompileTxnOffsetForInternalSql verifies the statement-boundary
// contract of NewCompile and Compile.Reset (issue #25557): a compile of a
// user statement advances the workspace snapshot write offset, while an
// internal sub-sql compile (DisableIncrStatement, marked on the process)
// must not touch the shared boundary — it captures the current end of the
// workspace as its own TxnOffset instead.
func TestNewCompileTxnOffsetForInternalSql(t *testing.T) {
	t.Run("user statement advances the boundary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ws := mock_frontend.NewMockWorkspace(ctrl)
		ws.EXPECT().UpdateSnapshotWriteOffset().Times(1)
		ws.EXPECT().GetSnapshotWriteOffset().Return(3).Times(1)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()

		proc := testutil.NewProcess(t)
		proc.Base.TxnOperator = txnOp

		c := NewCompile("test", "test", "select 1", "", "", nil, proc, nil, false, nil, time.Now())
		require.Equal(t, 3, c.TxnOffset)
	})

	t.Run("internal sub-sql must not advance the boundary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ws := mock_frontend.NewMockWorkspace(ctrl)
		// no UpdateSnapshotWriteOffset expectation: the mock controller
		// fails the test if the internal compile advances the boundary
		ws.EXPECT().WriteOffset().Return(uint64(7)).Times(1)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()

		proc := testutil.NewProcess(t)
		proc.Base.TxnOperator = txnOp
		proc.SetIncrStatementDisabled(true)

		c := NewCompile("test", "test", "select 1", "", "", nil, proc, nil, false, nil, time.Now())
		require.Equal(t, 7, c.TxnOffset)
	})
}

func TestCompileShuffleGroupSkipsNormalShuffleWithSingleOwner(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(1)
	scope := newShuffleGroupInputScope(t, 1)
	input := scope.RootOp

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	require.Same(t, scope, result[0])
	groupOp, ok := result[0].RootOp.(*group.Group)
	require.True(t, ok)
	require.Same(t, input, groupOp.GetOperatorBase().GetChildren(0),
		"one physical owner must not pay for a one-bucket shuffle and dispatch")
}

func TestCompileShuffleGroupSkipsSingleOwnerWithoutDroppingInputs(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(1)
	inputs := []*Scope{
		newShuffleGroupInputScope(t, 1),
		newShuffleGroupInputScope(t, 1),
	}

	result := c.compileShuffleGroup(aggNode, inputs, nodes)

	require.Len(t, result, 1)
	require.IsType(t, &group.MergeGroup{}, result[0].RootOp)
	require.Len(t, result[0].PreScopes, len(inputs))
	for _, input := range result[0].PreScopes {
		require.IsType(t, &group.Group{},
			input.RootOp.GetOperatorBase().GetChildren(0))
	}
}

func TestCompileShuffleGroupKeepsOrderedSingleOwnerSingleStage(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return int64(1024), nil
	})
	aggNode, nodes := newShuffleGroupTestNodes(1)
	aggNode.AggList = []*plan.Expr{{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				ObjName: plan2.NameGroupConcat,
			},
			AggConfigType: plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER,
		}},
	}}
	scope := newShuffleGroupInputScope(t, 1)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	groupOp, ok := result[0].RootOp.(*group.Group)
	require.True(t, ok)
	require.True(t, groupOp.NeedEval)
	require.Len(t, result[0].PreScopes, 1)
	require.Same(t, scope, result[0].PreScopes[0])
}

func TestCompileShuffleGroupKeepsNormalShuffleAcrossCNsAtDopOne(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.addr = "cn-1:6001"
	c.cnList = engine.Nodes{
		{Id: "cn-1", Addr: "cn-1:6001", Mcpu: 1},
		{Id: "cn-2", Addr: "cn-2:6001", Mcpu: 1},
	}
	aggNode, nodes := newShuffleGroupTestNodes(1)
	scope := newShuffleGroupInputScope(t, 1)
	scope.NodeInfo = c.cnList[0]

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 2,
		"DOP one on each CN still exposes two physical aggregate owners")
	for _, resultScope := range result {
		require.IsType(t, &group.Group{}, resultScope.RootOp)
	}
	require.Len(t, result[0].PreScopes, 1)
	require.IsType(t, &shuffle.Shuffle{},
		result[0].PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
}

func TestScalarReaderLimitRequiresStorageQualification(t *testing.T) {
	key := plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0)
	param := &plan.IndexReaderParam{OrderBy: []*plan.OrderBySpec{{Expr: key}}, Limit: plan2.MakePlan2Uint64ConstExprWithType(3)}
	rowFilter := plan2.MakePlan2BoolConstExprWithType(true)
	source := &Source{IndexReaderParam: param, node: &plan.Node{FilterList: []*plan.Expr{rowFilter}}}
	require.Nil(t, source.readerIndexParam())
	source.FilterExpr = rowFilter
	require.Same(t, param, source.readerIndexParam())
	source.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{}}
	require.Nil(t, source.readerIndexParam())
}

type groupConcatWorkspace struct {
	Ws
	adjustErr error
}

func (w *groupConcatWorkspace) Adjust(uint64) error { return w.adjustErr }

type groupConcatResultSink struct {
	generationCheckingResultSink
	fail    string
	cancel  context.CancelFunc
	proc    *process.Process
	batches []*process.WarningDiagnosticBatch
}

func (s *groupConcatResultSink) Write(generation uint64, bat *batch.Batch, counters *perfcounter.CounterSet) error {
	if bat == nil {
		return nil
	}
	if err := s.generationCheckingResultSink.Write(generation, bat, counters); err != nil {
		return err
	}
	s.batches = append(s.batches, s.proc.GetWarningDiagnosticBatch())
	switch s.fail {
	case "destination":
		s.proc.GroupConcatAttempt().Report(7, true)
		return moerr.NewAssignmentValueTruncated(s.proc.Ctx, "destination failed")
	case "write":
		return moerr.NewInternalErrorNoCtx("write failed")
	case "cancel":
		s.cancel()
	case "retry":
		if generation == 0 {
			return moerr.NewTxnNeedRetryNoCtx()
		}
	}
	return nil
}

func (s *groupConcatResultSink) SealAttempt(generation uint64) error {
	if s.fail == "seal" {
		return moerr.NewInternalErrorNoCtx("seal failed")
	}
	return s.generationCheckingResultSink.SealAttempt(generation)
}

func TestGroupConcatRunWarningLifecycle(t *testing.T) {
	const sql = "select group_concat(v) from (select 'abcde' as v) src"
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().Buf = buffer.New()
	defer proc.GetSessionInfo().Buf.Free()
	defer proc.Free()
	mode := ""
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		switch name {
		case "group_concat_max_len":
			return int64(4), nil
		case "sql_mode":
			return mode, nil
		}
		return nil, nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext()
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false)
	require.NoError(t, err)
	require.True(t, hasGroupConcat(query.Nodes))
	workspace := &groupConcatWorkspace{}
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(gomock.NewController(t), txn.TxnIsolation_RC, workspace)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, &tree.Insert{}, false, nil, time.Now())
	defer c.Release()
	fill := func(*batch.Batch, *perfcounter.CounterSet) error {
		return errors.New("expected result sink")
	}
	require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, fill))
	for i, outcome := range []string{"write", "adjust", "seal", "cancel", "destination", "retry", "success"} {
		t.Run(outcome, func(t *testing.T) {
			top, cancel := context.WithCancel(ctx)
			defer cancel()
			proc.ReplaceTopCtx(top)
			proc.Ctx = top
			mode = ""
			if outcome == "destination" {
				mode = "STRICT_ALL_TABLES"
			}
			workspace.adjustErr = nil
			if outcome == "adjust" {
				workspace.adjustErr = moerr.NewInternalErrorNoCtx("adjust failed")
			}
			budget := process.NewWarningDiagnosticBudget(4096)
			parent := process.NewWarningDiagnosticBatch(8, true, budget)
			defer parent.Discard()
			proc.SetWarningDiagnosticBatch(parent)
			sink := &groupConcatResultSink{fail: outcome, proc: proc, cancel: cancel}
			c.SetResultSink(sink)
			if i > 0 {
				require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
			}
			_, err := c.Run(0)
			require.Same(t, parent, proc.GetWarningDiagnosticBatch())
			require.NotEmpty(t, sink.batches, "failure must occur after flush")
			for _, b := range sink.batches {
				require.NotSame(t, parent, b)
				require.NotNil(t, b)
				b.AddWarning(1260, func() string { t.Fatal("late callback"); return "" })
			}
			total, records, owner, charge, _ := parent.Take()
			owner.Release(charge)
			require.Zero(t, budget.Used())
			if outcome == "retry" || outcome == "success" {
				require.NoError(t, err)
				if outcome == "retry" {
					require.Len(t, sink.batches, 2)
					require.NotSame(t, sink.batches[0], sink.batches[1])
				}
				require.EqualValues(t, 1, total)
				require.Equal(t, []process.WarningDiagnostic{{Level: "Warning", Code: 1260, Message: "Row 1 was cut by GROUP_CONCAT()"}}, records)
			} else {
				require.Error(t, err)
				if outcome != "cancel" {
					require.ErrorContains(t, err, outcome+" failed")
				}
				require.Zero(t, total)
				require.Empty(t, records)
			}
		})
	}
}

func TestGroupConcatRemoteShuffleFinalizer(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.addr = "cn-1:6001"
	c.cnList = engine.Nodes{
		{Id: "cn-1", Addr: c.addr, Mcpu: 1},
		{Id: "cn-2", Addr: "cn-2:6001", Mcpu: 1},
	}
	c.proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int64(4), nil })
	agg, nodes := newShuffleGroupTestNodes(1)
	agg.AggList = []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: plan2.NameGroupConcat, Obj: aggexec.AggIdOfGroupConcat},
		Args: []*plan.Expr{plan2.GetColExpr(plan.Type{Id: int32(types.T_varchar)}, 0, 0)},
	}}}}
	input := newShuffleGroupInputScope(t, 1)
	input.NodeInfo = c.cnList[0]
	require.True(t, hasGroupConcat([]*plan.Node{agg}))
	output := c.compileShuffleGroup(agg, []*Scope{input}, nodes)
	require.Len(t, output, 2)
	for i, s := range output {
		require.Equal(t, c.cnList[i].Addr, s.NodeInfo.Addr)
		op := s.RootOp.(*group.Group)
		require.True(t, op.NeedEval, "remote scope must finalize, not just merge partials")
		require.Equal(t, aggexec.AggIdOfGroupConcat, op.Aggs[0].GetAggID())
	}
}
