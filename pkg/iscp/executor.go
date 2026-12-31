// Copyright 2022 Matrix Origin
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

package iscp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/taskservice"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/task"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"

	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/tidwall/btree"
)

const (
	MOISCPLogTableName = catalog.MO_ISCP_LOG
)

var running atomic.Bool

const (
	DefaultGCInterval             = time.Hour
	DefaultGCTTL                  = time.Hour
	DefaultSyncTaskInterval       = time.Second
	DefaultFlushWatermarkInterval = time.Hour
	DefaultFlushWatermarkTTL      = time.Hour
	// Index jobs persist their watermark far more eagerly than the general job
	// population. The hour above is right for a consumer that only needs the
	// watermark to bound work after a restart; an index job's watermark is also
	// READ — the optimizer consults it to decide whether the index is current
	// enough to back a mandatory filter (pkg/indexplugin/coverage) — and an
	// hour-old value makes a perfectly current index look stale.
	DefaultIndexFlushWatermarkInterval = time.Second * 5

	DefaultRetryTimes    = 5
	DefaultRetryInterval = time.Second
	DefaultRetryDuration = time.Minute * 10
)

type ISCPExecutorOption struct {
	GCInterval             time.Duration
	GCTTL                  time.Duration
	SyncTaskInterval       time.Duration
	FlushWatermarkInterval time.Duration
	FlushWatermarkTTL      time.Duration
	// IndexFlushWatermarkInterval is the flush threshold for ConsumerType_IndexSync
	// jobs only; see DefaultIndexFlushWatermarkInterval.
	IndexFlushWatermarkInterval time.Duration
	RetryTimes                  int
}

func newISCPTableTree() *btree.BTreeG[*TableEntry] {
	return btree.NewBTreeGOptions(tableInfoLess, btree.Options{NoLocks: true})
}

func ISCPTaskExecutorFactory(
	txnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	attachToTask func(context.Context, uint64, taskservice.ActiveRoutine) error,
	cdUUID string,
	mp *mpool.MPool,
	rootFS fileservice.FileService,
	option ISCPExecutorOption,
) func(ctx context.Context, task task.Task) (err error) {
	return func(ctx context.Context, task task.Task) (err error) {
		var exec *ISCPTaskExecutor

		if !running.CompareAndSwap(false, true) {
			// already running
			logutil.Error("ISCPTaskExecutor is already running")
			return moerr.NewErrExecutorRunning(ctx, "ISCPTaskExecutor")
		}
		defer running.Store(false)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
		// Default filling belongs to this invocation, including attach retries.
		effectiveOption := option
		exec, err = NewISCPTaskExecutor(
			ctx,
			txnEngine,
			cnTxnClient,
			cdUUID,
			&effectiveOption,
			mp,
		)
		if err != nil {
			return
		}
		// Publish the CN root FileService onto the executor BEFORE Start() (hence
		// before RegisterExecutorRuntime and any worker iteration), so index CDC
		// consumers can resolve the LOCAL SSD spill dir via GetExecutorRuntime.
		exec.rootFS = rootFS
		defer exec.terminateLifetime()
		if err = attachToTask(ctx, task.GetID(), exec); err != nil {
			return
		}

		if err = exec.Start(); err != nil {
			return
		}
		exec.waitForTermination(ctx)
		exec.Stop()
		return
	}
}

func fillDefaultOption(option *ISCPExecutorOption) *ISCPExecutorOption {
	if option == nil {
		option = &ISCPExecutorOption{}
	}
	if option.GCInterval == 0 {
		option.GCInterval = DefaultGCInterval
	}
	if option.GCTTL == 0 {
		option.GCTTL = DefaultGCTTL
	}
	if option.SyncTaskInterval == 0 {
		option.SyncTaskInterval = DefaultSyncTaskInterval
	}
	if option.FlushWatermarkInterval == 0 {
		option.FlushWatermarkInterval = DefaultFlushWatermarkInterval
	}
	if option.FlushWatermarkTTL == 0 {
		option.FlushWatermarkTTL = DefaultFlushWatermarkTTL
	}
	if option.IndexFlushWatermarkInterval == 0 {
		option.IndexFlushWatermarkInterval = DefaultIndexFlushWatermarkInterval
	}
	if option.RetryTimes == 0 {
		option.RetryTimes = DefaultRetryTimes
	}
	return option
}

func NewISCPTaskExecutor(
	ctx context.Context,
	txnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	cdUUID string,
	option *ISCPExecutorOption,
	mp *mpool.MPool,
) (exec *ISCPTaskExecutor, err error) {
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task Executor init",
			zap.Any("gcInterval", option.GCInterval),
			zap.Any("gcttl", option.GCTTL),
			zap.Any("syncTaskInterval", option.SyncTaskInterval),
			zap.Any("flushWatermarkInterval", option.FlushWatermarkInterval),
			zap.Any("indexFlushWatermarkInterval", option.IndexFlushWatermarkInterval),
			zap.Any("retryTimes", option.RetryTimes),
			zap.Error(err),
		)
	}()
	option = fillDefaultOption(option)
	ownerCtx, terminate := context.WithCancel(ctx)
	exec = &ISCPTaskExecutor{
		ownerCtx:    ownerCtx,
		terminate:   terminate,
		ctx:         ownerCtx,
		tables:      newISCPTableTree(),
		cnUUID:      cdUUID,
		txnEngine:   txnEngine,
		cnTxnClient: cnTxnClient,
		wg:          sync.WaitGroup{},
		tableMu:     sync.RWMutex{},
		option:      option,
		mp:          mp,
		fencedJobs:  make(map[JobRuntimeKey]JobFence),
		runningConsumers: make(
			map[JobRuntimeKey]map[uint64]*RunningJobConsumer,
		),
	}
	return exec, nil
}

type RpcHandleFn func(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.GetChangedTableListReq,
	resp *cmd_util.GetChangedTableListResp,
) (func(), error)

func (exec *ISCPTaskExecutor) SetRpcHandleFn(fn RpcHandleFn) {
	exec.rpcHandleFn = fn
}

// scan candidates
func (exec *ISCPTaskExecutor) getAllTables() []*TableEntry {
	exec.tableMu.RLock()
	defer exec.tableMu.RUnlock()
	items := exec.tables.Items()
	return items
}

// get watermark, register new table, delete
func (exec *ISCPTaskExecutor) getTable(accountID uint32, tableID uint64) (*TableEntry, bool) {
	exec.tableMu.RLock()
	defer exec.tableMu.RUnlock()
	return exec.tables.Get(&TableEntry{accountID: accountID, tableID: tableID})
}

func (exec *ISCPTaskExecutor) setTable(table *TableEntry) {
	exec.tableMu.Lock()
	defer exec.tableMu.Unlock()
	exec.tables.Set(table)
}
func (exec *ISCPTaskExecutor) deleteTableEntry(table *TableEntry) {
	exec.tableMu.Lock()
	defer exec.tableMu.Unlock()
	exec.tables.Delete(table)
}

func (exec *ISCPTaskExecutor) Resume() error {
	err := exec.Start()
	if err != nil {
		return err
	}
	return nil
}
func (exec *ISCPTaskExecutor) Pause() error {
	exec.Stop()
	return nil
}
func (exec *ISCPTaskExecutor) Cancel() error {
	// Broadcast lifetime termination before waiting for the state lock. Start
	// may hold the lock while doing recovery I/O; its generation context is
	// derived from ownerCtx and must remain cancelable during that wait.
	exec.terminateLifetime()
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	exec.stopLocked()
	return nil
}
func (exec *ISCPTaskExecutor) Restart() error {
	exec.Stop()
	err := exec.Start()
	if err != nil {
		return err
	}
	return nil
}
func (exec *ISCPTaskExecutor) Start() error {
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	if exec.isTerminated() {
		return moerr.NewInternalErrorNoCtx("ISCP-Task Executor is canceled")
	}
	if exec.running {
		return nil
	}
	parent := exec.ownerCtx
	if parent == nil {
		parent = context.Background()
	}
	err := exec.initStateLocked(parent)
	if err != nil {
		return err
	}
	go exec.run(exec.ctx, exec.worker)
	return nil
}

func (exec *ISCPTaskExecutor) waitForTermination(ctx context.Context) {
	var ownerDone <-chan struct{}
	if exec.ownerCtx != nil {
		ownerDone = exec.ownerCtx.Done()
	}
	select {
	case <-ctx.Done():
	case <-ownerDone:
	}
}

func (exec *ISCPTaskExecutor) terminateLifetime() {
	if exec.terminate != nil {
		exec.terminate()
	}
}

func (exec *ISCPTaskExecutor) isTerminated() bool {
	return exec.ownerCtx != nil && exec.ownerCtx.Err() != nil
}

func (exec *ISCPTaskExecutor) initStateLocked(parent context.Context) (err error) {
	ctx, cancel := context.WithCancel(parent)
	exec.ctx = ctx
	exec.cancel = cancel
	defer func() {
		if err != nil {
			cancel()
			exec.ctx, exec.cancel = nil, nil
		}
	}()

	// Repair abandoned durable states before loading the next generation.
	// A stopped generation may have persisted Running, or may only have
	// advanced its in-memory LSN before cancellation. The database is the
	// generation boundary's source of truth.
	err = retry(
		ctx,
		func() error {
			return exec.repairAbandonedJobs(ctx)
		},
		exec.option.RetryTimes,
		DefaultRetryInterval,
		DefaultRetryDuration,
	)
	if err != nil {
		return err
	}
	err = retry(
		ctx,
		func() error {
			return exec.rebuildState(ctx)
		},
		exec.option.RetryTimes,
		DefaultRetryInterval,
		DefaultRetryDuration,
	)
	if err != nil {
		return err
	}

	// Publish a fully initialized generation only after replay and state repair
	// have both succeeded. NewWorker seals all worker goroutines before return.
	exec.worker = NewWorker(exec, exec.cnUUID, exec.txnEngine, exec.cnTxnClient, exec.mp)
	exec.wg.Add(1)
	exec.running = true
	RegisterExecutorRuntime(exec.cnUUID, exec)
	logutil.Info(
		"ISCP-Task Start",
	)
	return nil
}

func (exec *ISCPTaskExecutor) Stop() {
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	exec.stopLocked()
}

func (exec *ISCPTaskExecutor) stopLocked() {
	if !exec.running {
		return
	}
	exec.running = false
	logutil.Info(
		"ISCP-Task Stop",
	)
	exec.cancel()
	exec.worker.Stop()
	exec.wg.Wait()
	UnregisterExecutorRuntime(exec.cnUUID, exec)
	exec.ctx, exec.cancel = nil, nil
	exec.worker = nil
}

const ambiguousUnprovenInitError = "ambiguous ISCP initialization state without atomic lifecycle evidence; recreate the ISCP job"

func unprovenInitQuarantineSQL() string {
	return fmt.Sprintf(
		`UPDATE mo_catalog.mo_iscp_log
        SET job_state = %d,
            job_status = JSON_SET(
                job_status,
                '$.ErrorCode', %d,
                '$.ErrorMsg', '%s')
		WHERE job_state = %d
		  AND CAST(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(job_status, '$.Stage')), '0') AS SIGNED) = %d
		  AND CAST(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(job_status, '$.LifecycleVersion')), '0') AS SIGNED) < %d
		  AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(job_spec, '$.InitSQL')), '') != '';`,
		ISCPJobState_Error,
		PermanentErrorThreshold,
		ambiguousUnprovenInitError,
		ISCPJobState_Completed,
		JobStage_Init,
		atomicInitLifecycleVersion,
	)
}

func isUnprovenInit(state int8, jobSpec *JobSpec, jobStatus *JobStatus) bool {
	return state == ISCPJobState_Completed &&
		jobSpec != nil && jobSpec.ConsumerInfo.InitSQL != "" &&
		jobStatus != nil && jobStatus.Stage == JobStage_Init &&
		jobStatus.LifecycleVersion < atomicInitLifecycleVersion
}

func (exec *ISCPTaskExecutor) repairAbandonedJobs(ctx context.Context) (err error) {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	var quarantinedJobs uint64
	sql := fmt.Sprintf(
		`UPDATE mo_catalog.mo_iscp_log
        SET job_state = %d
        WHERE job_state IN (%d, %d);
        `,
		ISCPJobState_Completed,
		ISCPJobState_Pending,
		ISCPJobState_Running,
	)
	nowTs := exec.txnEngine.LatestLogtailAppliedTime()
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		"iscp init state",
		0)
	txnOp, err := exec.cnTxnClient.New(ctxWithTimeout, nowTs, createByOpt)
	if txnOp != nil {
		defer func() {
			err = finishISCPTransaction(ctxWithTimeout, txnOp, err)
			// Report only a durable repair. Logging before Commit can claim that
			// jobs were fenced even when the transaction subsequently aborts.
			if err == nil && quarantinedJobs > 0 {
				logutil.Warn(
					"ISCP-Task quarantined initialization without atomic lifecycle evidence",
					zap.Uint64("jobCount", quarantinedJobs),
					zap.String("action", "query mo_catalog.mo_iscp_log by the durable ErrorMsg and recreate each affected job"),
				)
			}
		}()
	}
	if err != nil {
		return
	}
	err = exec.txnEngine.New(ctxWithTimeout, txnOp)
	if err != nil {
		return
	}
	result, err := ExecWithResult(ctxWithTimeout, sql, exec.cnUUID, txnOp)
	if err != nil {
		return
	}
	result.Close()

	// Every unversioned legacy Init row is ambiguous. Old code committed InitSQL
	// and its status in separate transactions, so a crash can leave LSN=0, and a
	// later status-write failure can leave retry/error fields, after InitSQL has
	// already committed. None of those fields proves that re-execution is safe.
	// Only generations created with the atomic lifecycle marker may retry InitSQL.
	result, err = ExecWithResult(
		ctxWithTimeout,
		unprovenInitQuarantineSQL(),
		exec.cnUUID,
		txnOp,
	)
	if err != nil {
		return
	}
	defer result.Close()
	quarantinedJobs = result.AffectedRows
	return nil
}

func (exec *ISCPTaskExecutor) IsRunning() bool {
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	return exec.running
}

func (exec *ISCPTaskExecutor) run(ctx context.Context, worker Worker) {
	logutil.Info(
		"ISCP-Task Run",
	)
	defer func() {
		logutil.Info(
			"ISCP-Task Run Done",
		)
	}()
	defer exec.wg.Done()
	syncTaskTrigger := time.NewTicker(exec.option.SyncTaskInterval)
	defer syncTaskTrigger.Stop()
	// The ticker serves every job class, so it must run at the SHORTEST threshold
	// any class uses; a slower tick silently caps that class's freshness.
	flushWatermarkTrigger := time.NewTicker(min(
		exec.option.FlushWatermarkInterval, exec.option.IndexFlushWatermarkInterval))
	defer flushWatermarkTrigger.Stop()
	gcTrigger := time.NewTicker(exec.option.GCInterval)
	defer gcTrigger.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-syncTaskTrigger.C:
			// Discover jobs and schedule one pass over dirty tables per sync interval.
			from := exec.iscpLogWm.Next()
			to := types.TimestampToTS(exec.txnEngine.LatestLogtailAppliedTime())
			err := exec.applyISCPLog(ctx, from, to)
			if err == nil {
				exec.iscpLogWm = to
			}
			if shouldReplayISCPLog(err) {
				err = exec.replay(ctx)
			}
			if err != nil {
				logutil.Error(
					"ISCP-Task apply iscp log failed",
					zap.String("from", from.ToString()),
					zap.String("to", to.ToString()),
					zap.Error(err),
				)
				continue
			}
			exec.scheduleIterations(ctx, worker)
		case <-flushWatermarkTrigger.C:
			err := exec.FlushWatermarkForAllTables(exec.option.FlushWatermarkTTL)
			if err != nil {
				logutil.Error(
					"ISCP-Task flush watermark failed",
					zap.Error(err),
				)
			}
		case <-gcTrigger.C:
			err := exec.GC(exec.option.GCTTL)
			if err != nil {
				logutil.Error(
					"ISCP-Task gc failed",
					zap.Error(err),
				)
			}
			exec.GCInMemoryJob(exec.option.GCTTL)
		}
	}
}

func (exec *ISCPTaskExecutor) scheduleIterations(ctx context.Context, worker Worker) {
	iterations, candidateTables, fromTSs := exec.getCandidateTables()
	if len(iterations) == 0 {
		return
	}
	tables, toTS, minTS, err := exec.getDirtyTables(ctx, candidateTables, fromTSs, exec.cnUUID, exec.txnEngine)
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "getDirtyTables" {
		err = moerr.NewInternalErrorNoCtx(msg)
		objectio.WaitForISCPExecutorFault(ctx, msg)
	}
	getDirtyTablesFailed := err != nil
	if err != nil {
		logutil.Error("ISCP-Task get dirty tables failed", zap.Error(err))
	}
	for _, iter := range iterations {
		if !prepareIterationRange(iter, toTS) {
			// GetChangedTableList obtains its upper bound from a fresh transaction.
			// That snapshot can temporarily lag the watermark persisted by the
			// preceding iteration. Do not admit an inverted range: CollectChanges
			// rejects it, and admission would leave the job pending until replay.
			continue
		}
		var dirty bool
		if iterationNeedsInit(iter) || iter.fromTS.IsEmpty() || getDirtyTablesFailed || iter.fromTS.LT(&minTS) {
			dirty = true
		} else if len(iter.sourceTables) == 0 {
			_, dirty = tables[iter.tableID]
		} else {
			for _, source := range iter.sourceTables {
				if _, changed := tables[source.TableID]; changed {
					dirty = true
					break
				}
			}
		}
		table, tableExists := exec.getTable(iter.accountID, iter.tableID)
		if !tableExists {
			logutil.Error("ISCP-Task get table failed", zap.Uint32("accountID", iter.accountID), zap.Uint64("tableID", iter.tableID))
			continue
		}
		if !dirty {
			if updateErr := table.UpdateWatermark(iter); updateErr != nil {
				logutil.Error("ISCP-Task update watermark failed", zap.Uint32("accountID", iter.accountID), zap.Uint64("tableID", iter.tableID), zap.Strings("jobNames", iter.jobNames), zap.Error(updateErr))
			}
			continue
		}
		leaseOK, leaseErr := CheckLeaseWithRetry(ctx, exec.cnUUID, exec.txnEngine, exec.cnTxnClient)
		if leaseErr != nil {
			logutil.Error("ISCP-Task check lease failed", zap.Error(leaseErr))
			continue
		}
		if !leaseOK {
			go exec.Cancel()
			return
		}
		if err = table.submitIteration(worker, iter); err != nil {
			logutil.Error("ISCP-Task submit iteration failed", zap.Error(err))
			continue
		}
		if objectio.WaitInjected(objectio.FJ_ISCPCancelAfterSubmit) {
			logutil.Infof("ISCP-Task cancel fault wait %s", objectio.FJ_ISCPCancelAfterSubmit)
		}
		if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "iscp:after-submit" {
			logutil.Infof("ISCP-Task injected hook %s", msg)
		}
	}
}

// prepareIterationRange replaces an open-ended candidate with the latest safe
// upper bound and enforces the maximum chunk size. A false return means that
// the upper bound has not caught up with the job watermark yet.
func prepareIterationRange(iter *IterationContext, toTS types.TS) bool {
	maxTS := types.MaxTs()
	if iter.toTS.EQ(&maxTS) {
		iter.toTS = toTS
	}
	if iter.toTS.LT(&iter.fromTS) {
		return false
	}
	if iter.toTS.Physical()-iter.fromTS.Physical() > DefaultMaxChangeInterval.Nanoseconds() {
		iter.toTS = types.BuildTS(iter.fromTS.Physical()+DefaultMaxChangeInterval.Nanoseconds(), 0)
	}
	return true
}

// limitIterationTimeSpan bounds a catch-up range before either a
// worker or the clean-table watermark path can advance it. Init snapshots
// have no source range yet; their bound is chosen by the worker.
func limitIterationTimeSpan(iter *IterationContext) {
	if iter == nil || iter.fromTS.IsEmpty() {
		return
	}
	if iter.toTS.Physical()-iter.fromTS.Physical() > DefaultMaxChangeInterval.Nanoseconds() {
		iter.toTS = types.BuildTS(iter.fromTS.Physical()+DefaultMaxChangeInterval.Nanoseconds(), 0)
	}
}

func shouldReplayISCPLog(err error) bool {
	return err != nil &&
		(moerr.IsMoErrCode(err, moerr.ErrStaleRead) || isSupersededIteration(err))
}

// An Init iteration owns a lifecycle transition, not only a source-table
// range. It must reach the worker even when the source table is clean so only
// successful InitSQL can advance its Stage to Running.
func shouldProcessIteration(
	iter *IterationContext,
	getDirtyTablesFailed bool,
	minTS types.TS,
	dirtyTables map[uint64]struct{},
) bool {
	if iter == nil {
		return false
	}
	if iterationNeedsInit(iter) || iter.fromTS.IsEmpty() ||
		getDirtyTablesFailed || iter.fromTS.LT(&minTS) {
		return true
	}
	_, ok := dirtyTables[iter.tableID]
	return ok
}

func iterationNeedsInit(iter *IterationContext) bool {
	if iter == nil || len(iter.stages) != len(iter.jobNames) {
		return false
	}
	for _, stage := range iter.stages {
		if stage == JobStage_Init {
			return true
		}
	}
	return false
}

// For UT
func (exec *ISCPTaskExecutor) GetWatermark(accountID uint32, srcTableID uint64, jobName string) (watermark types.TS, ok bool) {
	table, ok := exec.getTable(accountID, srcTableID)
	if !ok {
		return
	}
	watermark, ok = table.GetWatermark(jobName)
	return
}

// GetJobState returns the scheduler's in-memory LSN and state. It is used by
// diagnostics and lifecycle tests to distinguish admitted work from durable
// progress.
func (exec *ISCPTaskExecutor) GetJobState(
	accountID uint32,
	srcTableID uint64,
	jobName string,
) (lsn uint64, state int8, ok bool) {
	table, ok := exec.getTable(accountID, srcTableID)
	if !ok {
		return 0, ISCPJobState_Invalid, false
	}
	return table.getJobState(jobName)
}

// For UT
func (exec *ISCPTaskExecutor) GetJobType(accountID uint32, srcTableID uint64, jobName string) (jobType uint16, ok bool) {
	table, ok := exec.getTable(accountID, srcTableID)
	if !ok {
		return
	}
	table.mu.RLock()
	defer table.mu.RUnlock()
	for _, job := range table.jobs {
		if job.jobName == jobName && job.dropAt == 0 {
			jobType = job.jobSpec.GetType()
			ok = true
			break
		}
	}
	return
}

func (exec *ISCPTaskExecutor) applyISCPLog(ctx context.Context, from, to types.TS) (err error) {
	// injection is for ut
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "stale read" {
		err = moerr.NewErrStaleReadNoCtx("0-0", "0-0")
		return
	}
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "invalid timestamp" {
		to = types.TS{}
		objectio.WaitForISCPExecutorFault(ctx, msg)
	}
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	nowTs := exec.txnEngine.LatestLogtailAppliedTime()
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		"iscp apply iscp log",
		0)
	txnOp, err := exec.cnTxnClient.New(ctx, nowTs, createByOpt)
	if txnOp != nil {
		defer func() {
			err = finishISCPTransaction(ctx, txnOp, err)
		}()
	}
	if err != nil {
		return
	}
	err = exec.txnEngine.New(ctx, txnOp)
	if err != nil {
		return
	}
	db, err := exec.txnEngine.Database(ctx, catalog.MO_CATALOG, txnOp)
	if err != nil {
		return
	}
	rel, err := db.Relation(ctx, MOISCPLogTableName, nil)
	if err != nil {
		return
	}

	tid := rel.GetTableID(ctx)
	// injection is for ut - simulate table id change
	var injectChangeTableID bool
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "tableIDChange" {
		injectChangeTableID = true
	}
	if tid != exec.prevISCPTableID || injectChangeTableID {
		err = moerr.NewErrStaleReadNoCtx("0-0", "0-0")
		return
	}
	// injection is for ut
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "applyISCPLog" {
		err = moerr.NewInternalErrorNoCtx(msg)
		objectio.WaitForISCPExecutorFault(ctx, msg)
	}
	if err != nil {
		return
	}
	return exec.applyISCPLogWithRel(ctx, rel, from, to, false)
}

func (exec *ISCPTaskExecutor) applyISCPLogWithRel(ctx context.Context, rel engine.Relation, from, to types.TS, notPrint bool) (err error) {
	changes, err := CollectChanges(ctx, rel, from, to, exec.mp)
	if err != nil {
		return
	}
	defer changes.Close()

	for {
		var insertData, deleteData *batch.Batch
		insertData, deleteData, _, err = changes.Next(ctx, exec.mp)
		if err != nil {
			return
		}
		if insertData == nil && deleteData == nil {
			break
		}
		if insertData != nil {
			defer insertData.Clean(exec.mp)
		}
		if deleteData != nil {
			defer deleteData.Clean(exec.mp)
		}
		if insertData == nil {
			continue
		}
		accountIDVector := insertData.Vecs[0]
		accountIDs := vector.MustFixedColWithTypeCheck[uint32](accountIDVector)
		tableIDVector := insertData.Vecs[1]
		tableIDs := vector.MustFixedColWithTypeCheck[uint64](tableIDVector)
		jobNameVector := insertData.Vecs[2]
		jobIDVector := insertData.Vecs[3]
		jobIDs := vector.MustFixedColWithTypeCheck[uint64](jobIDVector)
		jobSpecVector := insertData.Vecs[4]
		jobStateVector := insertData.Vecs[5]
		states := vector.MustFixedColWithTypeCheck[int8](jobStateVector)
		watermarkVector := insertData.Vecs[6]
		jobStatusVector := insertData.Vecs[7]
		dropAtVector := insertData.Vecs[9]
		dropAts := vector.MustFixedColWithTypeCheck[types.Timestamp](dropAtVector)
		commitTSVector := insertData.Vecs[11]
		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](commitTSVector)
		type job struct {
			ts     types.TS
			offset int
		}
		type jobName struct {
			accountID uint32
			tableID   uint64
			jobName   string
			jobID     uint64
		}
		jobMap := make(map[jobName]job)
		for i := 0; i < insertData.RowCount(); i++ {
			commitTS := commitTSs[0]
			if len(commitTSs) > 1 {
				commitTS = commitTSs[i]
			}
			jobName := jobName{
				accountID: accountIDs[i],
				tableID:   tableIDs[i],
				jobName:   jobNameVector.GetStringAt(i),
				jobID:     jobIDs[i],
			}
			if job, ok := jobMap[jobName]; ok {
				if job.ts.GT(&commitTS) {
					continue
				}
			}
			jobMap[jobName] = job{
				ts:     commitTS,
				offset: i,
			}
		}
		for _, job := range jobMap {
			var dropAt types.Timestamp
			if !dropAtVector.IsNull(uint64(job.offset)) {
				dropAt = dropAts[job.offset]
			}
			err = exec.addOrUpdateJob(
				accountIDs[job.offset],
				tableIDs[job.offset],
				jobNameVector.GetStringAt(job.offset),
				jobIDs[job.offset],
				states[job.offset],
				watermarkVector.GetStringAt(job.offset),
				[]byte(jobSpecVector.GetStringAt(job.offset)),
				[]byte(jobStatusVector.GetStringAt(job.offset)),
				dropAt,
				notPrint,
			)
			if err != nil {
				return
			}
		}
	}

	return
}

type replayApplyFunc func(
	accountID uint32,
	tableID uint64,
	jobName string,
	jobID uint64,
	state int8,
	watermarkStr string,
	jobSpecStr []byte,
	jobStatusStr []byte,
	dropAt types.Timestamp,
	notPrint bool,
) error

// loadReplay reads one authoritative storage snapshot. The caller decides
// whether to merge it into the current generation or publish it as a fresh
// generation state.
func (exec *ISCPTaskExecutor) loadReplay(
	ctx context.Context,
	apply replayApplyFunc,
) (tableID uint64, watermark types.TS, err error) {
	// injection is for ut
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "replay" {
		err = moerr.NewInternalErrorNoCtx(msg)
		return
	}
	jobCount := 0
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task replay",
			zap.Int("jobCount", jobCount),
			zap.Error(err),
		)
	}()
	txn, err := getTxn(ctx, exec.txnEngine, exec.cnTxnClient, "iscp replay")
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	defer func() {
		err = finishISCPTransaction(ctx, txn, err)
	}()

	tableID, _, err = getTableID(ctx, exec.cnUUID, txn, catalog.System_Account, catalog.MO_CATALOG, catalog.MO_ISCP_LOG)
	if err != nil {
		return
	}

	sql := cdc.CDCSQLBuilder.ISCPLogSelectSQL()
	result, err := ExecWithResult(ctx, sql, exec.cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		accountIDVector := cols[0]
		accountIDs := vector.MustFixedColWithTypeCheck[uint32](accountIDVector)
		tableIDVector := cols[1]
		tableIDs := vector.MustFixedColWithTypeCheck[uint64](tableIDVector)
		jobNameVector := cols[2]
		jobIDVector := cols[3]
		jobIDs := vector.MustFixedColWithTypeCheck[uint64](jobIDVector)
		jobSpecVector := cols[4]
		jobStateVector := cols[5]
		states := vector.MustFixedColWithTypeCheck[int8](jobStateVector)
		watermarkVector := cols[6]
		jobStatusVector := cols[7]
		dropAtVector := cols[9]
		dropAts := vector.MustFixedColWithTypeCheck[types.Timestamp](dropAtVector)
		for i := 0; i < rows; i++ {
			jobCount++
			var dropAt types.Timestamp
			if !dropAtVector.IsNull(uint64(i)) {
				dropAt = dropAts[i]
			}
			err = apply(
				accountIDs[i],
				tableIDs[i],
				jobNameVector.GetStringAt(i),
				jobIDs[i],
				states[i],
				watermarkVector.GetStringAt(i),
				[]byte(jobSpecVector.GetStringAt(i)),
				[]byte(jobStatusVector.GetStringAt(i)),
				dropAt,
				true,
			)
			if err != nil {
				return false
			}
		}
		return true
	})
	if err != nil {
		return
	}
	watermark = types.TimestampToTS(txn.SnapshotTS())

	return
}

// replay incrementally merges a storage snapshot into the running generation.
// Monotonic merge is required here so an older snapshot cannot overwrite an
// iteration that is concurrently becoming durable.
func (exec *ISCPTaskExecutor) replay(ctx context.Context) error {
	tableID, watermark, err := exec.loadReplay(ctx, exec.addOrUpdateJob)
	if err != nil {
		return err
	}
	exec.prevISCPTableID = tableID
	exec.iscpLogWm = watermark
	return nil
}

func (exec *ISCPTaskExecutor) addOrUpdateRecoveredJob(
	accountID uint32,
	tableID uint64,
	jobName string,
	jobID uint64,
	state int8,
	watermarkStr string,
	jobSpecStr []byte,
	jobStatusStr []byte,
	dropAt types.Timestamp,
	notPrint bool,
) error {
	// The repair transaction may commit before its logtail is visible to the
	// next read snapshot. Normalize the same states in memory so correctness
	// does not depend on asynchronous logtail catch-up.
	if state == ISCPJobState_Pending || state == ISCPJobState_Running {
		state = ISCPJobState_Completed
	}
	return exec.addOrUpdateJobInternal(
		accountID,
		tableID,
		jobName,
		jobID,
		state,
		watermarkStr,
		jobSpecStr,
		jobStatusStr,
		dropAt,
		notPrint,
		true,
	)
}

// rebuildState closes the generation boundary by constructing state off to the
// side and publishing it only after the complete storage snapshot succeeds.
// Unlike replay, startup must not retain optimistic LSN/state from a stopped
// generation: no worker from that generation remains that can make it durable.
func (exec *ISCPTaskExecutor) rebuildState(ctx context.Context) error {
	snapshot := &ISCPTaskExecutor{
		ctx:         ctx,
		tables:      newISCPTableTree(),
		cnUUID:      exec.cnUUID,
		txnEngine:   exec.txnEngine,
		cnTxnClient: exec.cnTxnClient,
		option:      exec.option,
	}
	tableID, watermark, err := exec.loadReplay(ctx, snapshot.addOrUpdateRecoveredJob)
	if err != nil {
		return err
	}
	exec.publishRebuiltState(snapshot, tableID, watermark)
	return nil
}

func (exec *ISCPTaskExecutor) publishRebuiltState(
	snapshot *ISCPTaskExecutor,
	tableID uint64,
	watermark types.TS,
) {
	for _, table := range snapshot.tables.Items() {
		table.exec = exec
	}

	exec.tableMu.Lock()
	exec.tables = snapshot.tables
	exec.prevISCPTableID = tableID
	exec.iscpLogWm = watermark
	exec.tableMu.Unlock()
}

func (exec *ISCPTaskExecutor) addOrUpdateJob(
	accountID uint32,
	tableID uint64,
	jobName string,
	jobID uint64,
	state int8,
	watermarkStr string,
	jobSpecStr []byte,
	jobStatusStr []byte,
	dropAt types.Timestamp,
	notPrint bool,
) error {
	return exec.addOrUpdateJobInternal(
		accountID,
		tableID,
		jobName,
		jobID,
		state,
		watermarkStr,
		jobSpecStr,
		jobStatusStr,
		dropAt,
		notPrint,
		false,
	)
}

func (exec *ISCPTaskExecutor) addOrUpdateJobInternal(
	accountID uint32,
	tableID uint64,
	jobName string,
	jobID uint64,
	state int8,
	watermarkStr string,
	jobSpecStr []byte,
	jobStatusStr []byte,
	dropAt types.Timestamp,
	notPrint bool,
	recovering bool,
) error {
	// SQL NULL is represented by Timestamp(0) for active jobs. A non-NULL zero
	// timestamp still means dropped, so normalize it to a GC-safe timestamp.
	if dropAt == types.ZeroTimestamp {
		dropAt = types.TimestampMinValue
	}

	var newCreate bool
	fenceKey := NewJobRuntimeKey(accountID, tableID, jobName, jobID)

	var watermark types.TS
	defer func() {
		if !newCreate && dropAt == 0 || notPrint {
			return
		}
		logutil.Info(
			"ISCP-Task add or update job",
			zap.Uint32("accountID", accountID),
			zap.Uint64("tableID", tableID),
			zap.String("jobName", jobName),
			zap.Uint64("jobID", jobID),
			zap.String("watermark", watermark.ToString()),
			zap.Bool("newcreate", newCreate),
			zap.String("dropAt", dropAt.String()),
		)
	}()
	watermark = types.StringToTS(watermarkStr)
	jobSpec, specErr := UnmarshalJobSpec(jobSpecStr)
	jobStatus, err := UnmarshalJobStatus(jobStatusStr)
	if err != nil {
		jobStatus = &JobStatus{}
		specErr = errors.Join(specErr, err)
	}
	if specErr != nil {
		// A malformed payload must not poison replay or invoke any consumer.
		// Recompute this terminal state on every replay until the row is fixed
		// or dropped. The original durable payload is retained for diagnosis.
		if jobSpec == nil {
			jobSpec = &JobSpec{}
		}
		jobSpec.SrcTable.TableID = tableID
		state = ISCPJobState_Error
		jobStatus.ErrorCode = PermanentErrorThreshold
		jobStatus.ErrorMsg = "invalid ISCP job specification: " + specErr.Error()
		logutil.Error("ISCP job quarantined", zap.Uint32("account-id", accountID), zap.Uint64("table-id", tableID), zap.String("job", jobName), zap.Uint64("generation", jobID), zap.Error(specErr))
	}

	// The durable quarantine transaction can commit before its logtail is
	// visible to the recovery snapshot. Mirror only that deterministic terminal
	// decision in memory; never guess that initialization succeeded.
	if specErr == nil && recovering && isUnprovenInit(state, jobSpec, jobStatus) {
		state = ISCPJobState_Error
		jobStatus.ErrorCode = PermanentErrorThreshold
		jobStatus.ErrorMsg = ambiguousUnprovenInitError
	}
	var table *TableEntry
	table, ok := exec.getTable(accountID, tableID)
	if specErr != nil && !ok {
		// No trustworthy source metadata exists yet. Keep the durable malformed
		// row quarantined; a later valid job must create its own table metadata.
		return nil
	}
	if !ok {
		if dropAt != 0 && specErr == nil {
			exec.RemoveJobFence(fenceKey)
			return nil
		}
		table = NewTableEntry(
			exec,
			accountID,
			jobSpec.SrcTable.DBID,
			jobSpec.SrcTable.TableID,
			jobSpec.SrcTable.DBName,
			jobSpec.SrcTable.TableName,
		)
		exec.setTable(table)
	}
	newCreate, err = table.AddOrUpdateSinker(exec.ctx, jobName, jobSpec, jobStatus, jobID, watermark, state, dropAt)
	if err != nil {
		return err
	}
	if dropAt != 0 && specErr == nil {
		exec.RemoveJobFence(fenceKey)
	}
	return nil
}

func (exec *ISCPTaskExecutor) GCInMemoryJob(threshold time.Duration) {
	tables := exec.getAllTables()
	tablesToDelete := make([]*TableEntry, 0)
	for _, table := range tables {
		isEmpty := table.gcInMemoryJob(threshold)
		if isEmpty {
			tablesToDelete = append(tablesToDelete, table)
		}
	}
	tids := make([]uint64, 0, len(tablesToDelete))
	for _, table := range tablesToDelete {
		exec.deleteTableEntry(table)
		exec.RemoveTableJobFences(table.accountID, table.tableID)
		tids = append(tids, table.tableID)
	}
	logutil.Infof("ISCP-Task delete table %v", tids)
}

// getCandidateTables returns all candidate IterationContexts, their corresponding TableEntries, and the minimal fromTS for each table.
// Only IterationContexts with non-empty fromTS are included (i.e., initialized iterations are excluded and do not require table change checks).
//   - iterations: all candidate IterationContexts (including initialized iterations)
//   - tables: the TableEntry for each iteration
//   - fromTSs: the minimal fromTS in each table's iterations (not including initialized iterations)
func (exec *ISCPTaskExecutor) getCandidateTables() ([]*IterationContext, []*TableEntry, []types.TS) {
	tables := make([]*TableEntry, 0)
	fromTSs := make([]types.TS, 0)
	iterations := make([]*IterationContext, 0)
	items := exec.getAllTables()
	for _, t := range items {
		if t.IsEmpty() {
			continue
		}
		iters, fromTS := t.getCandidate()
		if len(iters) > 0 {
			iterations = append(iterations, iters...)
			tables = append(tables, t)
			fromTSs = append(fromTSs, fromTS)
		}
	}
	return iterations, tables, fromTSs
}

func (exec *ISCPTaskExecutor) getDirtyTables(
	ctx context.Context,
	candidateTables []*TableEntry,
	fromTSs []types.TS,
	service string,
	eng engine.Engine,
) (tables map[uint64]struct{}, toTS types.TS, minTS types.TS, err error) {

	accs := make([]uint64, 0, len(candidateTables))
	dbs := make([]uint64, 0, len(candidateTables))
	tbls := make([]uint64, 0, len(candidateTables))
	fromTimestamps := make([]timestamp.Timestamp, 0, len(candidateTables))
	seen := make(map[[3]uint64]int)
	for i, t := range candidateTables {
		sources := t.sourceTableInfos()
		if len(sources) == 0 {
			sources = []TableInfo{{DBID: t.dbID, TableID: t.tableID}}
		}
		for _, source := range sources {
			key := [3]uint64{uint64(t.accountID), source.DBID, source.TableID}
			if at, ok := seen[key]; ok {
				if fromTSs[i].ToTimestamp().Less(fromTimestamps[at]) {
					fromTimestamps[at] = fromTSs[i].ToTimestamp()
				}
				continue
			}
			seen[key] = len(accs)
			accs = append(accs, uint64(t.accountID))
			dbs = append(dbs, source.DBID)
			tbls = append(tbls, source.TableID)
			fromTimestamps = append(fromTimestamps, fromTSs[i].ToTimestamp())
		}
	}
	// tmpTS := types.TimestampToTS(exec.txnEngine.LatestLogtailAppliedTime())
	tables = make(map[uint64]struct{})
	err = disttae.GetChangedTableList(
		ctx,
		service,
		eng,
		accs,
		dbs,
		tbls,
		fromTimestamps,
		&toTS,
		&minTS,
		cmd_util.CheckChanged,
		func(
			accountID int64,
			databaseID int64,
			tableID int64,
			tableName string,
			dbName string,
			relKind string,
			pkSequence int,
			snapshot types.TS,
		) {
			tables[uint64(tableID)] = struct{}{}
		},
		exec.rpcHandleFn,
	)
	return
}

func (exec *ISCPTaskExecutor) FlushWatermarkForAllTables(ttl time.Duration) error {
	tables := exec.getAllTables()
	if len(tables) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(exec.ctx, time.Minute*5)
	defer cancel()
	var failures []error
	jobCount := 0
	for _, table := range tables {
		for _, update := range table.idleWatermarkFlushes(ttl) {
			if err := ctx.Err(); err != nil {
				return errors.Join(append(failures, err)...)
			}
			flushed, err := exec.flushIdleWatermark(ctx, update)
			if err != nil {
				logutil.Error("ISCP-Task flush idle watermark failed",
					zap.Uint32("accountID", table.accountID), zap.Uint64("tableID", table.tableID),
					zap.String("jobName", update.job.jobName), zap.Uint64("jobID", update.job.jobID), zap.Error(err))
				failures = append(failures, err)
			} else if flushed {
				jobCount++
			}
		}
	}
	logutil.Info("ISCP-Task flush watermark", zap.Int("table count", len(tables)), zap.Int("jobCount", jobCount))
	return errors.Join(failures...)
}

func (exec *ISCPTaskExecutor) flushIdleWatermark(ctx context.Context, update idleWatermarkFlush) (bool, error) {
	job := update.job
	table := job.tableInfo
	table.mu.RLock()
	current := update.currentLocked()
	table.mu.RUnlock()
	if !current {
		return false, nil
	}

	// Each job owns its transaction. A statement or commit conflict cannot
	// undo another job's progress or hold its row lock across the next write.
	txn, err := getTxn(ctx, exec.txnEngine, exec.cnTxnClient, "flush watermark for all tables")
	if err != nil {
		return false, err
	}
	sql := cdc.CDCSQLBuilder.ISCPLogAdvanceWatermarkSQL(
		table.accountID, table.tableID, job.jobName, job.jobID, update.watermark, update.lsn)
	result, err := ExecWithResult(ctx, sql, exec.cnUUID, txn,
		executor.StatementOption{}.WithWaitPolicy(lock.WaitPolicy_FastFail))
	if err != nil {
		return false, finishISCPTransaction(ctx, txn, err)
	}
	rows := result.AffectedRows
	result.Close()
	if rows > 1 {
		err = newISCPStatusCASLostError("iscp flush watermark", job.jobName, job.jobID, rows)
	}
	if err := finishISCPTransaction(ctx, txn, err); err != nil {
		return false, err
	}

	table.mu.Lock()
	defer table.mu.Unlock()
	if update.currentLocked() {
		if rows == 0 {
			// Wait for catalog replay before retrying this stale version.
			job.idleWatermarkStale = true
		} else {
			job.state = ISCPJobState_Pending
			job.currentLSN = update.lsn + 1
			job.persistedWatermark = update.watermark
		}
	}
	return rows == 1, nil
}

func (exec *ISCPTaskExecutor) GC(cleanupThreshold time.Duration) (err error) {
	txn, err := getTxn(exec.ctx, exec.txnEngine, exec.cnTxnClient, "iscp gc")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(exec.ctx, time.Minute*5)
	defer cancel()
	gcTime := time.Now().Add(-cleanupThreshold)
	defer func() {
		err = finishISCPTransaction(ctx, txn, err)
		if err == nil {
			logutil.Info(
				"ISCP-Task GC",
				zap.Any("gcTime", gcTime),
			)
		}
	}()
	iscpLogGCSql := cdc.CDCSQLBuilder.ISCPLogGCSQL(gcTime)
	result, err := ExecWithResult(ctx, iscpLogGCSql, exec.cnUUID, txn)
	if err != nil {
		return err
	}
	result.Close()
	return nil
}

func (exec *ISCPTaskExecutor) String() string {
	tables := exec.getAllTables()
	str := "ISCP Task\n"
	for _, t := range tables {
		str += t.String()
	}
	return str
}

func retry(
	ctx context.Context,
	fn func() error,
	retryTimes int,
	firstInterval time.Duration,
	totalDuration time.Duration,
) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	interval := firstInterval
	startTime := time.Now()
	for i := 0; i < retryTimes; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if time.Since(startTime) >= totalDuration {
			break
		}
		err = fn()
		if err == nil {
			return
		}
		// Every status writer shares this boundary, including nested final/error
		// status retries. No retry can repair an immutable expected LSN. Preserve
		// the entire error tree so callers cannot lose a rollback failure.
		if errors.Is(err, errISCPStatusCASLost) {
			return err
		}
		if i == retryTimes-1 {
			break
		}
		remaining := totalDuration - time.Since(startTime)
		if remaining <= 0 {
			break
		}
		timer := time.NewTimer(min(interval, remaining))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		// Saturate before doubling to avoid overflow and budget overshoot.
		if interval >= remaining/2 {
			interval = remaining
		} else {
			interval *= 2
		}
	}
	logutil.Errorf("ISCP-Task retry failed, err: %v", err)
	return
}
