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
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"

	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/tidwall/btree"
)

const (
	MOISCPLogTableName = catalog.MO_ISCP_LOG
)

// An executor owns its CN's admission for its whole lifetime, including pause
// and recovery. The runtime registry is separate: it publishes a generation
// only after initialization, and remains available while recovery drains it.
var admittedExecutors sync.Map // map[cnUUID]*ISCPTaskExecutor

const (
	DefaultGCInterval             = time.Hour
	DefaultGCTTL                  = time.Hour
	DefaultSyncTaskInterval       = time.Second * 10
	DefaultFlushWatermarkInterval = time.Hour
	DefaultFlushWatermarkTTL      = time.Hour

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
	RetryTimes             int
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
) func(ctx context.Context, task task.Task) (err error) {
	return func(ctx context.Context, task task.Task) (err error) {
		var exec *ISCPTaskExecutor

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
		exec, err = NewISCPTaskExecutor(
			ctx,
			txnEngine,
			cnTxnClient,
			cdUUID,
			task.GetID(),
			nil,
			mp,
		)
		if err != nil {
			return
		}
		// Publish the CN root FileService onto the executor BEFORE Start() (hence
		// before RegisterExecutorRuntime and any worker iteration), so index CDC
		// consumers can resolve the LOCAL SSD spill dir via GetExecutorRuntime.
		exec.rootFS = rootFS
		defer exec.Cancel()
		if err = attachToTask(ctx, task.GetID(), exec); err != nil {
			return
		}

		if err = exec.start(false); err != nil {
			if !errors.Is(err, errExecutorPaused) {
				return
			}
			logutil.Info("ISCP-Task initial admission stopped while paused", zap.Error(err))
		}
		err = nil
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
	if option.RetryTimes == 0 {
		option.RetryTimes = DefaultRetryTimes
	}
	return option
}

// NewISCPTaskExecutor reserves this CN's executor admission until Cancel.
// Callers must cancel it even if Start fails; Stop and Pause retain admission
// so the same executor can resume without overlapping another local instance.
func NewISCPTaskExecutor(
	ctx context.Context,
	txnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	cdUUID string,
	taskID uint64,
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
			zap.Any("retryTimes", option.RetryTimes),
			zap.Error(err),
		)
	}()
	option = fillDefaultOption(option)
	if taskID == 0 {
		return nil, moerr.NewInvalidTask(ctx, cdUUID, taskID)
	}
	ownerCtx, terminate := context.WithCancel(ctx)
	exec = &ISCPTaskExecutor{
		ownerCtx:    ownerCtx,
		terminate:   terminate,
		ctx:         ownerCtx,
		tables:      newISCPTableTree(),
		cnUUID:      cdUUID,
		taskID:      taskID,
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
	if _, loaded := admittedExecutors.LoadOrStore(cdUUID, exec); loaded {
		terminate()
		return nil, moerr.NewErrExecutorRunning(ctx, "ISCPTaskExecutor")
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
	err := exec.start(true)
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
	exec.Stop()
	admittedExecutors.CompareAndDelete(exec.cnUUID, exec)
	return nil
}

// A failed worker cannot safely release its admitted generations. Stop the
// generation and rebuild from durable state before admitting more work.
func (exec *ISCPTaskExecutor) abandonWorker(failed Worker) {
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	if !exec.running || exec.worker != failed || exec.isTerminated() {
		return
	}
	exec.stopGenerationLocked(false)
	parent := exec.ownerCtx
	if parent == nil {
		parent = context.Background()
	}
	exec.recoveryMu.Lock()
	if exec.pauseRequested || exec.isTerminated() {
		exec.recoveryMu.Unlock()
		UnregisterExecutorRuntime(exec.cnUUID, exec)
		return
	}
	recoveryCtx, recoveryCancel := context.WithCancel(parent)
	exec.recoveryCancel = recoveryCancel
	exec.recoveryMu.Unlock()
	err := exec.initStateLocked(recoveryCtx)
	exec.recoveryMu.Lock()
	exec.recoveryCancel = nil
	paused := exec.pauseRequested
	exec.recoveryMu.Unlock()
	if err != nil {
		interrupted := recoveryCtx.Err() != nil && errors.Is(err, recoveryCtx.Err())
		recoveryCancel()
		UnregisterExecutorRuntime(exec.cnUUID, exec)
		logutil.Error("ISCP-Task recovery failed", zap.Error(err))
		if !interrupted && !paused {
			exec.terminateLifetime()
		}
		return
	}
	generationCancel := exec.cancel
	exec.cancel = func() { generationCancel(); recoveryCancel() }
	go exec.run(exec.ctx, exec.worker)
}

func (exec *ISCPTaskExecutor) Restart() error {
	exec.Stop()
	err := exec.start(true)
	if err != nil {
		return err
	}
	return nil
}
func (exec *ISCPTaskExecutor) Start() error {
	return exec.start(true)
}

var errExecutorPaused = moerr.NewInternalErrorNoCtx("ISCP executor is paused")

func (exec *ISCPTaskExecutor) start(resume bool) error {
	exec.recoveryMu.Lock()
	epoch := exec.stopEpoch
	exec.recoveryMu.Unlock()
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	exec.recoveryMu.Lock()
	if epoch != exec.stopEpoch {
		exec.recoveryMu.Unlock()
		return errors.Join(errExecutorPaused, context.Canceled)
	}
	if exec.pauseRequested && !resume {
		exec.recoveryMu.Unlock()
		return errExecutorPaused
	}
	if resume {
		exec.pauseRequested = false
	}
	exec.recoveryMu.Unlock()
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
	initCtx, initCancel := context.WithCancel(parent)
	exec.recoveryMu.Lock()
	if epoch != exec.stopEpoch {
		exec.recoveryMu.Unlock()
		initCancel()
		return errors.Join(errExecutorPaused, context.Canceled)
	}
	exec.recoveryCancel = initCancel
	exec.recoveryMu.Unlock()
	err := exec.initStateLocked(initCtx)
	exec.recoveryMu.Lock()
	exec.recoveryCancel = nil
	paused := exec.pauseRequested
	exec.recoveryMu.Unlock()
	if err != nil {
		initCancel()
		if paused {
			return errors.Join(errExecutorPaused, err)
		}
		return err
	}
	generationCancel := exec.cancel
	exec.cancel = func() { generationCancel(); initCancel() }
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
	exec.recoveryMu.Lock()
	exec.stopEpoch++
	exec.pauseRequested = true
	if exec.recoveryCancel != nil {
		exec.recoveryCancel()
	}
	exec.recoveryMu.Unlock()
	exec.runningMu.Lock()
	defer exec.runningMu.Unlock()
	exec.stopLocked()
}

func (exec *ISCPTaskExecutor) stopLocked() {
	exec.stopGenerationLocked(true)
}

func (exec *ISCPTaskExecutor) stopGenerationLocked(unregister bool) {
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
	if unregister {
		UnregisterExecutorRuntime(exec.cnUUID, exec)
	}
	exec.ctx, exec.cancel = nil, nil
	exec.worker = nil
}

// Select outside the lease-fenced write transaction: scanning a large catalog
// must not make that transaction conflict with every healthy heartbeat.
func (exec *ISCPTaskExecutor) repairAbandonedJobs(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	// The task service may commit the lease on another CN. Catch up once
	// before the first scan so a stale snapshot cannot look like lost ownership.
	frontier, err := engine.CommittedReadFrontier(ctx, exec.cnUUID, exec.txnEngine)
	if err != nil {
		return err
	}
	if _, err := exec.cnTxnClient.WaitLogTailAppliedAt(ctx, frontier); err != nil {
		return err
	}
	for {
		selected, err := exec.repairAbandonedJobsPass(ctx)
		if err != nil || !selected {
			return err
		}
	}
}

// A stopped predecessor can still publish a job after a scan. Recheck after
// each pass before publishing the replacement executor's in-memory state.
func (exec *ISCPTaskExecutor) repairAbandonedJobsPass(ctx context.Context) (bool, error) {
	result, err := exec.selectAbandonedJobs(ctx)
	if err != nil {
		return false, err
	}
	defer result.Close()

	const batchSize = 128
	jobs := make([]JobRuntimeKey, 0, batchSize)
	selected := false
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		accounts := vector.MustFixedColWithTypeCheck[uint32](cols[0])
		tables := vector.MustFixedColWithTypeCheck[uint64](cols[1])
		ids := vector.MustFixedColWithTypeCheck[uint64](cols[3])
		for i := 0; i < rows; i++ {
			selected = true
			jobs = append(jobs, NewJobRuntimeKey(accounts[i], tables[i], cols[2].GetStringAt(i), ids[i]))
			if len(jobs) == batchSize {
				err = exec.repairAbandonedJobBatch(ctx, jobs)
				if err != nil {
					return false
				}
				jobs = jobs[:0]
			}
		}
		return true
	})
	if err != nil {
		return selected, err
	}
	// Even an empty scan must verify that this executor still owns the lease.
	if len(jobs) != 0 || !selected {
		if err := exec.repairAbandonedJobBatch(ctx, jobs); err != nil {
			return selected, err
		}
	}
	return selected, nil
}

// Finish the read before writing any batch. getTxn supplies the CN's last
// committed timestamp, including when freshness-sacrificing reads are enabled.
func (exec *ISCPTaskExecutor) selectAbandonedJobs(ctx context.Context) (result executor.Result, err error) {
	txnOp, err := getTxn(ctx, exec.txnEngine, exec.cnTxnClient, "iscp select abandoned jobs")
	if err != nil {
		return result, err
	}
	completed := false
	defer func() {
		if !completed {
			result.Close()
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			if rollbackErr := txnOp.Rollback(cleanupCtx); rollbackErr != nil {
				logutil.Error("ISCP-Task selection rollback after abnormal exit failed", zap.Error(rollbackErr))
			}
			return
		}
		err = finishISCPTransaction(ctx, txnOp, err)
		if err != nil {
			result.Close()
			result = executor.Result{}
		}
	}()
	if err = txnOp.GetWorkspace().AdvanceSnapshot(ctx, timestamp.Timestamp{}); err != nil {
		completed = true
		return result, err
	}
	query := fmt.Sprintf("SELECT account_id, table_id, job_name, job_id FROM mo_catalog.mo_iscp_log WHERE drop_at IS NULL AND job_state IN (%d, %d)", ISCPJobState_Pending, ISCPJobState_Running)
	result, err = ExecWithResult(ctx, query, exec.cnUUID, txnOp)
	completed = true
	return result, err
}

// Every batch validates the owner and the selected job rows in the same SI
// transaction. Previously committed batches remain safe across a handoff.
func (exec *ISCPTaskExecutor) repairAbandonedJobBatch(ctx context.Context, jobs []JobRuntimeKey) (err error) {
	nowTs := exec.txnEngine.LatestLogtailAppliedTime()
	if latestCommitTS := exec.cnTxnClient.GetLatestCommitTS(); latestCommitTS.Greater(nowTs) {
		nowTs = latestCommitTS
	}
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		"iscp init state",
		0)
	txnOp, err := exec.cnTxnClient.New(ctx, nowTs, createByOpt,
		client.WithTxnMode(txn.TxnMode_Pessimistic),
		// Keep the snapshot used to validate job and lease writes fixed through
		// commit. RC may advance it at commit after an optimistic lease takeover,
		// allowing a stale owner to overwrite its successor.
		client.WithTxnIsolation(txn.TxnIsolation_SI),
	)
	if txnOp == nil {
		if err == nil {
			err = moerr.NewInternalErrorNoCtx("iscp repair transaction is nil")
		}
		return err
	}
	completed := false
	defer func() {
		if !completed {
			// An abnormal exit must roll back without swallowing the panic.
			cleanupCtx, cleanupCancel := context.WithTimeoutCause(context.WithoutCancel(ctx), time.Minute, moerr.NewInternalErrorNoCtx("iscp repair rollback timed out"))
			defer cleanupCancel()
			if rollbackErr := txnOp.Rollback(cleanupCtx); rollbackErr != nil {
				logutil.Error("ISCP-Task repair rollback after abnormal exit failed", zap.Error(rollbackErr))
			}
			return
		}
		err = finishISCPTransaction(ctx, txnOp, err)
	}()
	if err == nil {
		err = exec.repairAbandonedJobsInTxn(ctx, txnOp, jobs)
	}
	completed = true
	return err
}

func (exec *ISCPTaskExecutor) repairAbandonedJobsInTxn(ctx context.Context, txnOp client.TxnOperator, jobs []JobRuntimeKey) error {
	if err := exec.txnEngine.New(ctx, txnOp); err != nil {
		return err
	}
	owners, err := ExecWithResult(ctx, "SELECT count(*) FROM mo_task.sys_daemon_task WHERE task_type = 'ISCP'", exec.cnUUID, txnOp)
	if err != nil {
		return err
	}
	defer owners.Close()
	var ownerCount int64
	var countRows int
	owners.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			ownerCount = vector.GetFixedAtNoTypeCheck[int64](cols[0], i)
			countRows++
		}
		return true
	})
	if countRows != 1 || ownerCount != 1 {
		logutil.Error("ISCP-Task unexpected daemon task count", zap.Int64("count", ownerCount))
		return moerr.NewInvalidTask(ctx, exec.cnUUID, exec.taskID)
	}
	// Pin the SI snapshot immediately before the first write. DDL passes its
	// caller-owned transaction to UnregisterJob, so not every writer of
	// mo_iscp_log follows ISCP's transaction mode. Refreshing after the repair
	// UPDATE could hide an optimistic DDL commit and restore a retired job.
	if err = txnOp.GetWorkspace().AdvanceSnapshot(ctx, timestamp.Timestamp{}); err != nil {
		return err
	}
	if len(jobs) != 0 {
		var sql strings.Builder
		fmt.Fprintf(&sql, "UPDATE mo_catalog.mo_iscp_log SET job_state = %d WHERE drop_at IS NULL AND job_state IN (%d, %d) AND (", ISCPJobState_Completed, ISCPJobState_Pending, ISCPJobState_Running)
		for i, job := range jobs {
			if i != 0 {
				sql.WriteString(" OR ")
			}
			fmt.Fprintf(&sql, "(account_id = %d AND table_id = %d AND job_name = %s AND job_id = %d)", job.AccountID, job.TableID, sqlquote.String(job.JobName), job.JobID)
		}
		sql.WriteString(")")
		result, err := ExecWithResult(ctx, sql.String(), exec.cnUUID, txnOp)
		if err != nil {
			return err
		}
		result.Close()
	}

	// The repair and ownership check must commit together. A pre-check alone
	// permits a new runner to claim the daemon task before this update commits.
	// Take the lease row last so a job lock does not hold up task heartbeats.
	guard := fmt.Sprintf(
		"UPDATE mo_task.sys_daemon_task SET task_runner = task_runner WHERE task_id = %d AND task_metadata_executor = %d AND task_type = 'ISCP' AND task_runner = %s AND task_status IN (%d, %d, %d, %d, %d)",
		exec.taskID, task.TaskCode_ISCPExecutor, sqlquote.String(exec.cnUUID), task.TaskStatus_Running,
		task.TaskStatus_PauseRequested, task.TaskStatus_ResumeRequested, task.TaskStatus_CancelRequested, task.TaskStatus_RestartRequested,
	)
	lease, err := ExecWithResult(ctx, guard, exec.cnUUID, txnOp)
	if err != nil {
		return err
	}
	defer lease.Close()
	if lease.AffectedRows != 1 {
		return moerr.NewInvalidTask(ctx, exec.cnUUID, exec.taskID)
	}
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
	flushWatermarkTrigger := time.NewTicker(exec.option.FlushWatermarkInterval)
	defer flushWatermarkTrigger.Stop()
	gcTrigger := time.NewTicker(exec.option.GCInterval)
	defer gcTrigger.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-syncTaskTrigger.C:
			// apply iscp log
			from := exec.iscpLogWm.Next()
			to := types.TimestampToTS(exec.txnEngine.LatestLogtailAppliedTime())
			err := exec.applyISCPLog(ctx, from, to)
			if err == nil {
				exec.iscpLogWm = to
			}
			if err != nil && moerr.IsMoErrCode(err, moerr.ErrStaleRead) {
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
			// get candidate iterations and tables
			iterations, candidateTables, fromTSs := exec.getCandidateTables()
			if len(iterations) == 0 {
				continue
			}
			// check if there are any dirty tables
			tables, toTS, minTS, err := exec.getDirtyTables(ctx, candidateTables, fromTSs, exec.cnUUID, exec.txnEngine)
			// injection is for ut
			if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "getDirtyTables" {
				err = moerr.NewInternalErrorNoCtx(msg)
				objectio.WaitForISCPExecutorFault(ctx, msg)
			}
			var getDirtyTablesFailed bool
			if err != nil {
				logutil.Error(
					"ISCP-Task get dirty tables failed",
					zap.Error(err),
				)
				getDirtyTablesFailed = true
			}
			// run iterations with dirty table
			// update watermark for clean tables
			for _, iter := range iterations {
				maxTS := types.MaxTs()
				if iter.toTS.EQ(&maxTS) {
					iter.toTS = toTS
				}
				// if the interval is too long, truncate it to the max change interval
				if iter.toTS.Physical()-iter.fromTS.Physical() > DefaultMaxChangeInterval.Nanoseconds() {
					iter.toTS = types.BuildTS(iter.fromTS.Physical()+DefaultMaxChangeInterval.Nanoseconds(), 0)
				}
				// For initialized iterctx (fromTS is empty), do not check whether the table has changed
				var ok bool
				if iter.fromTS.IsEmpty() || getDirtyTablesFailed || iter.fromTS.LT(&minTS) {
					ok = true
				} else {
					_, ok = tables[iter.tableID]
				}
				table, tableExists := exec.getTable(iter.accountID, iter.tableID)
				if !tableExists {
					logutil.Error(
						"ISCP-Task get table failed",
						zap.Uint32("accountID", iter.accountID),
						zap.Uint64("tableID", iter.tableID),
					)
					continue
				}
				if ok {
					ok, err := CheckLeaseWithRetry(ctx, exec.cnUUID, exec.txnEngine, exec.cnTxnClient)
					if err != nil {
						logutil.Error("ISCP-Task check lease failed", zap.Error(err))
						continue
					}
					if !ok {
						go exec.Cancel()
						break
					}
					err = worker.Submit(iter)
					if err != nil {
						logutil.Error("ISCP-Task submit iteration failed", zap.Error(err))
						continue
					}
					// Admission is the linearization point. The worker now owns the
					// iteration, so hide it from the next candidate scan.
					if err = table.markIterationPending(iter); err != nil {
						logutil.Error("ISCP-Task mark admitted iteration failed", zap.Error(err))
						// The accepted iteration cannot be retracted safely. Cancel this
						// generation; the next Start repairs and rebuilds its state.
						go exec.Cancel()
						return
					}
					if objectio.WaitInjected(objectio.FJ_ISCPCancelAfterSubmit) {
						logutil.Infof("ISCP-Task cancel fault wait %s", objectio.FJ_ISCPCancelAfterSubmit)
					}
					if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "iscp:after-submit" {
						logutil.Infof("ISCP-Task injected hook %s", msg)
					}
				} else {
					if err := table.UpdateWatermark(iter); err != nil {
						logutil.Error("ISCP-Task clean iteration requires recovery", zap.Error(err))
						go exec.Cancel()
						return
					}
				}
			}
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
		defer txnOp.Commit(ctx)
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
			exec.addOrUpdateJob(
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
	ctx, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()
	txn, err := getTxn(ctx, exec.txnEngine, exec.cnTxnClient, "iscp replay")
	if err != nil {
		return
	}

	defer func() {
		if err != nil {
			err = errors.Join(err, txn.Rollback(ctx))
			return
		}
		err = txn.Commit(ctx)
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
	return exec.addOrUpdateJob(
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
	jobSpec, err := UnmarshalJobSpec(jobSpecStr)
	if err != nil {
		return err
	}
	jobStatus, err := UnmarshalJobStatus(jobStatusStr)
	if err != nil {
		return err
	}
	var table *TableEntry
	table, ok := exec.getTable(accountID, tableID)
	if !ok {
		if dropAt != 0 {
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
	newCreate = table.AddOrUpdateSinker(exec.ctx, jobName, jobSpec, jobStatus, jobID, watermark, state, dropAt)
	if dropAt != 0 {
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
	for i, t := range candidateTables {
		accs = append(accs, uint64(t.accountID))
		dbs = append(dbs, t.dbID)
		tbls = append(tbls, t.tableID)
		fromTimestamps = append(fromTimestamps, fromTSs[i].ToTimestamp())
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
	var flushErrors []error
	jobCount := 0
	for _, table := range tables {
		for _, update := range table.idleWatermarkFlushes(ttl) {
			if err := ctx.Err(); err != nil {
				return errors.Join(append(flushErrors, err)...)
			}
			flushed, err := exec.flushIdleWatermark(ctx, update)
			if err != nil {
				logutil.Error("ISCP-Task flush idle watermark failed",
					zap.Uint32("accountID", table.accountID),
					zap.Uint64("tableID", table.tableID),
					zap.String("jobName", update.job.jobName),
					zap.Uint64("jobID", update.job.jobID),
					zap.Error(err),
				)
				flushErrors = append(flushErrors, err)
			} else if flushed {
				jobCount++
			}
		}
	}
	logutil.Info(
		"ISCP-Task flush watermark",
		zap.Any("table count", len(tables)),
		zap.Int("jobCount", jobCount),
	)
	return errors.Join(flushErrors...)
}

func (exec *ISCPTaskExecutor) flushIdleWatermark(ctx context.Context, update watermarkFlush) (bool, error) {
	table, job := update.table, update.job
	// A fence may have been installed while another job on this table committed.
	if exec.IsJobFenced(NewJobRuntimeKey(table.accountID, table.tableID, job.jobName, job.jobID)) {
		return false, nil
	}
	// A competing update can fail at commit under SI. One transaction per job
	// keeps the failure local even when the UPDATE initially matched a row.
	writer, err := getTxn(ctx, exec.txnEngine, exec.cnTxnClient, "flush idle watermark",
		client.WithTxnIsolation(txn.TxnIsolation_SI),
	)
	if err != nil {
		return false, err
	}
	sql := cdc.CDCSQLBuilder.ISCPLogAdvanceWatermarkSQL(table.accountID, table.tableID, job.jobName, job.jobID, update.watermark, update.lsn)
	result, err := ExecWithResult(ctx, sql, exec.cnUUID, writer)
	if err != nil {
		return false, finishISCPTransaction(ctx, writer, err)
	}
	rows := result.AffectedRows
	result.Close()
	if rows > 1 {
		err = moerr.NewInternalErrorNoCtxf("idle watermark update affected %d rows, expected at most 1", rows)
		return false, finishISCPTransaction(ctx, writer, err)
	}
	if err := writer.Commit(ctx); err != nil {
		return false, err
	}

	table.mu.Lock()
	defer table.mu.Unlock()
	current := table.jobs[JobKey{JobName: job.jobName, JobID: job.jobID}]
	if current == job && current.isActiveAndCompleted() && current.currentLSN == update.lsn {
		if rows == 0 {
			// Let logtail refresh this job before trying the same catalog row again.
			current.idleWatermarkStale = true
		} else {
			current.state = ISCPJobState_Pending
			current.currentLSN = update.lsn + 1
			current.persistedWatermark = update.watermark
			current.idleWatermarkStale = false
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
	defer txn.Commit(ctx)
	gcTime := time.Now().Add(-cleanupThreshold)
	iscpLogGCSql := cdc.CDCSQLBuilder.ISCPLogGCSQL(gcTime)
	result, err := ExecWithResult(ctx, iscpLogGCSql, exec.cnUUID, txn)
	if err != nil {
		return err
	}
	result.Close()
	logutil.Info(
		"ISCP-Task GC",
		zap.Any("gcTime", gcTime),
	)
	return err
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
			if err != nil && !errors.Is(err, ctx.Err()) {
				return errors.Join(err, ctx.Err())
			}
			return ctx.Err()
		default:
		}
		if time.Since(startTime) > totalDuration {
			break
		}
		err = fn()
		if err == nil {
			return
		}
		var taskErr *moerr.Error
		if errors.As(err, &taskErr) && moerr.IsMoErrCode(taskErr, moerr.ErrInvalidTask) {
			return err
		}
		if i == retryTimes-1 {
			break
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(err, ctx.Err()) {
				return err
			}
			return errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		interval *= 2
	}
	logutil.Errorf("ISCP-Task retry failed, err: %v", err)
	return
}
