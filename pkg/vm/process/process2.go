// Copyright 2024 Matrix Origin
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

package process

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/taskservice"

	"github.com/hayageek/threadsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/util"
	"github.com/matrixorigin/matrixone/pkg/udf"
)

// NewTopProcess creates a new top process for the query.
// It is used to store all the query information, including pool, txn, file service, lock service, etc.
//
// Each developer should watch that, do not call this function twice during the query execution.
// Use Process.NewContextChildProc() and Process.NewNoContextChildProc() to create a new child process instead.
//
// The returning Process will hold a top context, which is session-client level context.
// It can be modified by calling Process.ReplaceTopCtx() method, but should be careful to avoid modifying it after the query starts.
//
// There should be announced that the returning Process owns a hack query context field and pipeline context to avoid nil pointer panic.
// These two filed will be really created and refreshed when the pipeline was going to start, by calling process.BuildQueryCtx() and process.BuildPipelineContext() method.
func NewTopProcess(
	topContext context.Context, // this should be a query-lifecycle or session-lifecycle context.
	mp *mpool.MPool,
	txnClient client.TxnClient, txnOperator client.TxnOperator,
	fileService fileservice.FileService,
	lockService lockservice.LockService,
	queryClient qclient.QueryClient, HAKeeper logservice.CNHAKeeperClient,
	udfService udf.Runtime,
	autoIncrease *defines.AutoIncrCacheManager,
	taskService taskservice.TaskService) *Process {

	// get needed attributes from input parameters.
	sid := ""
	if lockService != nil {
		sid = lockService.GetConfig().ServiceID
	}

	Base := &BaseProcess{
		sqlContext: QueryBaseContext{
			outerContext: topContext,
		},

		// 1. fields from outer
		mp:          mp,
		TxnClient:   txnClient,
		TxnOperator: txnOperator,
		SessionInfo: SessionInfo{
			MaxErrorCount:    WarningDiagnosticDefaultRetentionLimit,
			MaxErrorCountSet: true,
		},
		FileService:      fileService,
		IncrService:      incrservice.GetAutoIncrementService(sid),
		LockService:      lockService,
		PartitionService: partitionservice.GetService(sid),
		Aicm:             autoIncrease,
		QueryClient:      queryClient,
		Hakeeper:         HAKeeper,
		UdfService:       udfService,
		TaskService:      taskService,

		// 2. fields from make.
		LastInsertID:          new(uint64),
		StatementLastInsertID: new(uint64),
		ODKUResult:            &ODKUResultState{},
		ODKUInputOrdinal:      new(uint64),
		AffectedRows:          new(int64),

		// 3. other fields.
		logger:             util.GetLogger(sid),
		UnixTime:           time.Now().UnixNano(),
		PostDmlSqlList:     threadsafe.NewSlice[string](),
		StageCache:         threadsafe.NewMap[string, stage.StageDef](),
		DivByZeroErrorMode: -1, // -1 = not initialized, must compute on first use
	}

	proc := &Process{
		Base: Base,
	}
	if limit, ok := WarningRetentionLimitFromContext(topContext); ok {
		proc.Base.SessionInfo.MaxErrorCount = limit
		proc.Base.SessionInfo.MaxErrorCountSet = true
	}
	proc.doPrepareForRunningWithoutPipeline()
	return proc
}

// NewViewBindingProcess borrows the transaction and services but owns the mutable
// process context used while binding a nested View. Unlike pipeline children it
// must not share BaseProcess: SetContext on the child must not change the caller.
// The caller owns Free on the returned process.
func (proc *Process) NewViewBindingProcess(ctx context.Context) *Process {
	child := NewTopProcess(ctx, proc.Base.mp, proc.Base.TxnClient, proc.Base.TxnOperator,
		proc.Base.FileService, proc.Base.LockService, proc.Base.QueryClient,
		proc.Base.Hakeeper, proc.Base.UdfService, proc.Base.Aicm, proc.Base.TaskService)
	// Only borrow identity and binding configuration, which remain immutable
	// during a statement. The parent SessionInfo also contains result counters,
	// sequence maps and output buffers that the executing pipeline mutates.
	info := &proc.Base.SessionInfo
	child.Base.SessionInfo = SessionInfo{
		Account: info.Account, User: info.User, Host: info.Host, Role: info.Role,
		ConnectionID: info.ConnectionID, Database: info.Database, Version: info.Version,
		TimeZone: info.TimeZone, LockWaitTimeout: info.LockWaitTimeout,
		LockWaitTimeoutSet: info.LockWaitTimeoutSet, MatrixOneNativeMode: info.MatrixOneNativeMode,
		IsRestore: info.IsRestore, ExplicitZeroTemporalCastReturnsNull: info.ExplicitZeroTemporalCastReturnsNull,
		SqlMode: info.SqlMode, AutoIncrementIncrement: info.AutoIncrementIncrement,
		AutoIncrementOffset: info.AutoIncrementOffset, ApplySQLSelectLimit: info.ApplySQLSelectLimit,
		CountUpdateChangedRows: info.CountUpdateChangedRows, StorageEngine: info.StorageEngine,
		SqlHelper: info.SqlHelper, CompilerContext: info.CompilerContext,
		LogLevel: info.LogLevel, SessionId: info.SessionId,
	}
	child.Base.IsFrontend = proc.Base.IsFrontend
	child.Base.DivByZeroErrorMode = atomic.LoadInt32(&proc.Base.DivByZeroErrorMode)
	child.Base.resolveVariableFunc = proc.Base.resolveVariableFunc
	child.Base.resolveVariableTypeFunc = proc.Base.resolveVariableTypeFunc
	child.Base.resolveVariableIsBinFunc = proc.Base.resolveVariableIsBinFunc
	child.Base.resolveVariableStringDomainFunc = proc.Base.resolveVariableStringDomainFunc
	child.Session = proc.Session
	child.WarningSink = proc.WarningSink
	child.CopyPlanSnapshotFrom(proc)
	return child
}

// NewNoContextChildProc make a new child process without a context field.
// This is used for the compile-process, which doesn't need to pass the context.
func (proc *Process) NewNoContextChildProc(dataEntryCount int) *Process {
	child := &Process{
		Base:        proc.Base,
		dependent:   proc.dependent,
		Session:     proc.Session,
		WarningSink: proc.WarningSink,
	}
	child.CopyPlanSnapshotFrom(proc)
	child.CopyStringShuffleHashAlgorithmFrom(proc)

	if dataEntryCount > 0 {
		child.Reg.MergeReceivers = make([]*WaitRegister, dataEntryCount)
		for i := range child.Reg.MergeReceivers {
			child.Reg.MergeReceivers[i] = NewPipelineEdge(1, 0)
		}
	}
	return child
}

// NewNoContextChildProcWithChannel make a new child process without a context field.
// channelBufferSize and nilbatchCnt is the extra information for Reg.
func (proc *Process) NewNoContextChildProcWithChannel(dataEntryCount int, channelBufferSize []int32, nilbatchCnt []int32) *Process {
	child := &Process{
		Base:        proc.Base,
		dependent:   proc.dependent,
		Session:     proc.Session,
		WarningSink: proc.WarningSink,
	}
	child.CopyPlanSnapshotFrom(proc)
	child.CopyStringShuffleHashAlgorithmFrom(proc)

	if dataEntryCount > 0 {
		child.Reg.MergeReceivers = make([]*WaitRegister, dataEntryCount)
		for i := range child.Reg.MergeReceivers {
			child.Reg.MergeReceivers[i] = NewPipelineEdge(
				int(channelBufferSize[i]),
				int(nilbatchCnt[i]))
		}
	}
	return child
}

// NewContextChildProc make a new child and init its context field.
// This is used for parallel execution, which will make a new child process to run a pipeline directly.
// todo: I will remove this method next day, it's a waste to create a new context.
func (proc *Process) NewContextChildProc(dataEntryCount int) *Process {
	child := proc.NewNoContextChildProc(dataEntryCount)
	child.BuildPipelineContext(proc.Ctx)
	return child
}

// BuildPipelineContext cleans the old pipeline context and creates a new one from the input parent context.
func (proc *Process) BuildPipelineContext(parentContext context.Context) context.Context {
	if proc.Cancel != nil {
		proc.Cancel(nil)
	}
	proc.Ctx, proc.Cancel = context.WithCancelCause(parentContext)
	return proc.Ctx
}

func (proc *Process) GetTopContext() context.Context {
	return proc.Base.sqlContext.outerContext
}

// ReplaceTopCtx sets the new top context.
func (proc *Process) ReplaceTopCtx(topCtx context.Context) {
	proc.Base.sqlContext.outerContext = topCtx
}

// SetReadOnlyTxnAccessMode stamps the effective client-facing READ ONLY
// transaction access mode for the executing statement on the shared
// BaseProcess.
func (proc *Process) SetReadOnlyTxnAccessMode(readOnly bool) {
	if proc == nil || proc.Base == nil {
		return
	}
	proc.Base.readOnlyTxnAccessMode.Store(readOnly)
}

// ReadOnlyTxnAccessMode reports the stamped client-facing READ ONLY
// transaction access mode of the executing statement.
func (proc *Process) ReadOnlyTxnAccessMode() bool {
	if proc == nil || proc.Base == nil {
		return false
	}
	return proc.Base.readOnlyTxnAccessMode.Load()
}

// SaveToTopContext for easy access to change the top context.
// it's same to a combined operator list like `GetTopContext() + ReplaceTopCtx() + GetTopContext()`.
func (proc *Process) SaveToTopContext(key, value any) context.Context {
	proc.Base.sqlContext.outerContext = context.WithValue(proc.Base.sqlContext.outerContext, key, value)
	return proc.Base.sqlContext.outerContext
}

// doPrepareForRunningWithoutPipeline will hack the query context and pipeline context for the process.
// It's used for:
// 1.some DDL has no need to build a pipeline.
// 2.call expression evaluation outside the pipeline.
//
// All these situations require the process to hold a Ctx field,
// to avoid large-scale code modifications or many introductions of new `isPipelineStage` flags;
// we support this method to make the process ready for doing any operations without a pipeline.
//
// Everyone should be careful to call this method.
func (proc *Process) doPrepareForRunningWithoutPipeline() {
	proc.Base.sqlContext.queryContext = proc.Base.sqlContext.outerContext
	proc.Ctx = proc.Base.sqlContext.outerContext
}

// GetQueryCtxFromProc returns the query context and its cancel function.
// just for easy access.
func GetQueryCtxFromProc(proc *Process) (context.Context, context.CancelFunc) {
	base := proc.ExecutionContextBase()
	return base.queryContext, base.queryCancel
}

// ReplacePipelineCtx replaces the pipeline context and cancel function for the process.
// It's a very dangerous operation, should be used with caution.
// And we only use it for the newly built pipeline by the pipeline's ParallelRun method.
func ReplacePipelineCtx(proc *Process, ctx context.Context, cancel context.CancelCauseFunc) {
	proc.Ctx = ctx
	proc.Cancel = cancel
}

// GetQueryContextError return error once top context or query context with error.
func (proc *Process) GetQueryContextError() error {
	base := proc.ExecutionContextBase()
	if base.outerContext != nil && base.outerContext.Err() != nil {
		return base.outerContext.Err()
	}
	if base.queryContext != nil && base.queryContext.Err() != nil {
		return base.queryContext.Err()
	}
	return nil
}

// ResetQueryContext cleans the context and cancel function for process reuse.
func (proc *Process) ResetQueryContext() {
	if proc.dependent != nil {
		if proc.Cancel != nil {
			proc.Cancel(context.Canceled)
		}
		return
	}
	if proc.Base.sqlContext.queryCancel != nil {
		proc.Base.sqlContext.queryCancel()
		proc.Base.sqlContext.queryCancel = nil
	}
	proc.ResetGroupConcatInputRowCounters()
	proc.doPrepareForRunningWithoutPipeline()
}

// Free do memory clean for the process.
func (proc *Process) Free() {
	if proc == nil {
		return
	}

	if proc.dependent != nil {
		proc.CloseDependentProcess()
		return
	}

	// reset message board to avoid memory leak
	if proc.Base.messageBoard != nil {
		proc.Base.messageBoard.Reset()
		proc.Base.messageBoard = nil
	}
	proc.Base.cteMemoryBudgetMu.Lock()
	if proc.Base.cteMemoryBudget != nil {
		proc.Base.cteMemoryBudget.Close()
		proc.Base.cteMemoryBudget = nil
	}
	proc.Base.cteMemoryBudgetMu.Unlock()
	proc.setPrepareParams(nil, nil, false)
}

type QueryBaseContext struct {
	// outerContext represents the top context for a query that originates from the session client directly.
	// It encompasses a wealth of information, including accountID, userID and more.
	// Additionally, we use this context to reconstruct the query context once query needs to run or rerun.
	outerContext context.Context

	// queryContext is the parent context for all pipeline contexts, with the queryCancel serving as its cancellation method.
	// we can terminate the whole query by calling this cancel function.
	//
	// Once query was began to run, the query context and query cancel will be refreshed by calling BuildQueryCtx() method.
	queryContext context.Context
	queryCancel  context.CancelFunc

	// TODO: this is a hack here for resolving pipeline loop of recursive cte.
	// 	we do a special clean-up for the first return pipeline in this pipeline-loop to get rid of deadlock.
	//
	// if pipelineLoopBreak is true, this means no need to do special cleanup yet.
	sync.RWMutex
	pipelineLoopBreak bool
	isOnMergeCTE      bool

	// failed records that a pipeline of this run failed. Readers that would
	// wait on for another step after a normal stop then wait as long as any
	// other reader.
	failed atomic.Bool
}

func (bp *BaseProcess) GetContextBase() *QueryBaseContext {
	return &bp.sqlContext
}

func (qbCtx *QueryBaseContext) DoSpecialCleanUp(isMergeCTE bool) bool {
	qbCtx.Lock()
	defer qbCtx.Unlock()

	if qbCtx.pipelineLoopBreak {
		return qbCtx.isOnMergeCTE == isMergeCTE
	}
	qbCtx.pipelineLoopBreak = true
	qbCtx.isOnMergeCTE = isMergeCTE
	return true
}

// BuildQueryCtx refreshes the query context and cancellation method after the outer context was ready to run the query.
func (qbCtx *QueryBaseContext) BuildQueryCtx(parent context.Context) context.Context {
	qbCtx.queryContext, qbCtx.queryCancel = context.WithCancel(parent)

	qbCtx.Lock()
	qbCtx.pipelineLoopBreak = false
	qbCtx.Unlock()
	qbCtx.failed.Store(false)
	return qbCtx.queryContext
}

// MarkFailed records that a pipeline of the running query failed.
func (qbCtx *QueryBaseContext) MarkFailed() {
	qbCtx.failed.Store(true)
}

// Failed reports whether a pipeline of the running query failed.
func (qbCtx *QueryBaseContext) Failed() bool {
	return qbCtx.failed.Load()
}

// MarkFailed records err for the running query if it is a failure and not
// cancellation fallout.
func (proc *Process) MarkFailed(err error) {
	if proc != nil && proc.Base != nil && err != nil && !IsPipelineCancellationError(err) {
		proc.Base.GetContextBase().MarkFailed()
	}
}

// SaveToQueryContext saves the key-value pair to the query context.
// Every pipeline context can access the key-value pair by calling its own context.Value() method.
// But should be careful to avoid adding key-value pairs after the pipeline context has been created.
func (qbCtx *QueryBaseContext) SaveToQueryContext(key, value any) context.Context {
	qbCtx.queryContext = context.WithValue(qbCtx.queryContext, key, value)
	return qbCtx.queryContext
}

// WithCounterSetToQueryContext sets the counter set to the query context.
func (qbCtx *QueryBaseContext) WithCounterSetToQueryContext(sets ...*perfcounter.CounterSet) context.Context {
	qbCtx.queryContext = perfcounter.WithCounterSet(qbCtx.queryContext, sets...)
	return qbCtx.queryContext
}
