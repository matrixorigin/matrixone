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

// Package cdc implements watermark management for Change Data Capture with eventual consistency.
//
// # Watermark Consistency Design
//
// Buffer progress only after the sink confirms the corresponding work.
// A crash can lose buffered progress. Incremental replay requires retained
// history and replay-safe writes. A newer initial snapshot cannot reproduce
// deletes between the original snapshot and the new one.
//
// # Three-Tier Cache Architecture
//
// Watermarks flow through three cache levels before reaching the database:
//
//	cacheUncommitted -> cacheCommitting -> cacheCommitted <-> Database
//
//	- cacheUncommitted: Immediate write buffer, updated synchronously on UpdateWatermarkOnly()
//	- cacheCommitting: Transition state during async batch persistence to database
//	- cacheCommitted: Synchronized with database, represents durable watermark state
//
// Reads prioritize newer caches (uncommitted > committing > committed) to get latest watermark.
//
// Failed flushes return to cacheUncommitted unless a newer value exists.
// Repeated failures open a per-key circuit to back off retries.
package cdc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/sm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"go.uber.org/zap"
)

var ErrSetAlreadyPersisted = moerr.NewInternalErrorNoCtx("set already persisted")
var ErrNoWatermarkFound = moerr.NewInternalErrorNoCtx("no watermark found")

const (
	WatermarkUpdateInterval          = time.Second * 3
	ReadWatermarkProjectionList      = "account_id, task_id, db_name, table_name, watermark"
	UpdateWatermarkCronJobNamePrefix = "CDCWatermarkUpdater-CronJob"
)

const (
	watermarkCommitMaxRetries   = 3
	watermarkCircuitBreakPeriod = 30 * time.Second
	fallbackLogThrottleWindow   = time.Second
)

var cdcWatermarkUpdater atomic.Pointer[CDCWatermarkUpdater]

const (
	JT_CDC_GetOrAddCommittedWM tasks.JobType = 400 + iota
	JT_CDC_CommittingWM
	JT_CDC_UpdateWMErrMsg
	JT_CDC_RemoveCachedWM
)

func init() {
	tasks.RegisterJobType(JT_CDC_GetOrAddCommittedWM, "CDC_GetOrAddCommittedWM")
	tasks.RegisterJobType(JT_CDC_CommittingWM, "CDC_CommittingWM")
	tasks.RegisterJobType(JT_CDC_UpdateWMErrMsg, "CDC_UpdateWMErrMsg")
	tasks.RegisterJobType(JT_CDC_RemoveCachedWM, "CDC_RemoveCachedWM")
}

func GetCDCWatermarkUpdater(
	cnUUID string,
	executor ie.InternalExecutor,
	opts ...UpdateOption,
) *CDCWatermarkUpdater {
	updater := cdcWatermarkUpdater.Load()
	for updater == nil {
		newUpdater := NewCDCWatermarkUpdater(
			fmt.Sprintf("cdc_watermark_updater_%s", cnUUID),
			executor, opts...,
		)
		newUpdater.Start()
		if cdcWatermarkUpdater.CompareAndSwap(nil, newUpdater) {
			updater = newUpdater
		} else {
			newUpdater.Stop()
			updater = cdcWatermarkUpdater.Load()
		}
	}
	return updater
}

type WatermarkKey struct {
	AccountId uint64
	TaskId    string
	DBName    string
	TableName string
}

func (k *WatermarkKey) String() string {
	return fmt.Sprintf("%d.%s.%s.%s", k.AccountId, k.TaskId, k.DBName, k.TableName)
}

type WatermarkResult struct {
	Watermark     types.TS
	Ok            bool
	uninitialized bool  // row exists, but it contains only an error and no watermark
	pageComplete  bool  // a complete page is usable even if a subsequent page fails
	err           error // a known key failed to decode or initialize; never treat it as absent
}

type watermarkPauseState struct {
	markedAt     time.Time
	blockUpdates bool
}

type UpdaterJob struct {
	tasks.Job
	Key       *WatermarkKey
	Watermark types.TS
	ErrMsg    string
	barrier   *taskFlushBarrier
}

// Only a task barrier has a cancellable waiter. Once admitted, the queue
// owns the job and publishes its result even if the waiter has left.
type taskFlushBarrier struct {
	taskID string
	ctx    context.Context
	done   chan struct{}
}

func (job *UpdaterJob) DoneWithErr(err error) {
	job.Job.DoneWithErr(err)
	job.notifyBarrier()
}

func (job *UpdaterJob) DoneWithResult(result any) {
	job.Job.DoneWithResult(result)
	job.notifyBarrier()
}

func (job *UpdaterJob) notifyBarrier() {
	if job.barrier != nil {
		close(job.barrier.done)
	}
}

type UpdateOption func(*CDCWatermarkUpdater)

// WithBarrierExecutor supplies a separate connection for one outstanding
// task barrier. Internal executors serialize calls on their session mutex.
func WithBarrierExecutor(executor ie.InternalExecutor) UpdateOption {
	return func(u *CDCWatermarkUpdater) { u.barrierExecutor = executor }
}

func WithExportStatsInterval(interval time.Duration) UpdateOption {
	return func(u *CDCWatermarkUpdater) {
		u.opts.exportStatsInterval = interval
	}
}

func WithCronJobErrorSupressTimes(times uint64) UpdateOption {
	return func(u *CDCWatermarkUpdater) {
		u.opts.cronJobErrorSupressTimes = times
	}
}

func WithCronJobInterval(interval time.Duration) UpdateOption {
	return func(u *CDCWatermarkUpdater) {
		u.opts.cronJobInterval = interval
	}
}

func WithCustomizedCronJob(fn func(ctx context.Context)) UpdateOption {
	return func(u *CDCWatermarkUpdater) {
		u.customized.cronJob = fn
	}
}

func WithCustomizedScheduleJob(fn func(job *UpdaterJob) (err error)) UpdateOption {
	return func(u *CDCWatermarkUpdater) {
		u.customized.scheduleJob = fn
	}
}

func NewGetOrAddCommittedWMJob(
	ctx context.Context,
	key *WatermarkKey,
	watermark *types.TS,
) *UpdaterJob {
	job := new(UpdaterJob)
	job.Init(
		ctx,
		uuid.Must(uuid.NewV7()).String(),
		JT_CDC_GetOrAddCommittedWM,
		nil,
	)
	job.Key = key
	job.Watermark = *watermark
	return job
}

func NewCommittingWMJob(
	ctx context.Context,
) *UpdaterJob {
	job := new(UpdaterJob)
	job.Init(
		ctx,
		uuid.Must(uuid.NewV7()).String(),
		JT_CDC_CommittingWM,
		nil,
	)
	return job
}

func NewUpdateWMErrMsgJob(
	ctx context.Context,
	key *WatermarkKey,
	errMsg string,
) *UpdaterJob {
	job := new(UpdaterJob)
	job.Init(
		ctx,
		uuid.Must(uuid.NewV7()).String(),
		JT_CDC_UpdateWMErrMsg,
		nil,
	)
	job.Key = key
	job.ErrMsg = errMsg
	return job
}

func NewRemoveCachedWMJob(
	ctx context.Context,
	key *WatermarkKey,
) *UpdaterJob {
	job := new(UpdaterJob)
	job.Init(
		ctx,
		uuid.Must(uuid.NewV7()).String(),
		JT_CDC_RemoveCachedWM,
		nil,
	)
	job.Key = key
	return job
}

// CDCWatermarkUpdater manages watermarks for CDC tasks with eventual consistency.
//
// Consistency Model:
// - Watermarks are allowed to LAG behind actual data progress (acceptable: causes duplicate processing)
// - Watermarks MUST NEVER ADVANCE ahead of persisted data (forbidden: would cause data loss)
// - Updates are buffered in memory and persisted asynchronously via batch operations
//
// Three-Tier Cache Architecture:
// 1. cacheUncommitted: In-memory write buffer, updated immediately on UpdateWatermarkOnly()
// 2. cacheCommitting: Transition state during database persistence
// 3. cacheCommitted: Synchronized with database, represents durable watermarks
//
// Update Flow:
//
//	UpdateWatermarkOnly() -> cacheUncommitted (instant, always succeeds)
//	                      -> cacheCommitting (moved by the flush worker)
//	                      -> cacheCommitted + DB (after batch UPDATE succeeds)
//
// Crash Recovery:
// - If system crashes before CronJob persists, watermarks in cacheUncommitted are lost
// - Next run will read old watermark from DB and re-process data (duplicate processing is acceptable)
// - This ensures watermarks never advance beyond persisted data
type CDCWatermarkUpdater struct {
	sync.RWMutex

	opts struct {
		exportStatsInterval      time.Duration
		cronJobInterval          time.Duration
		cronJobErrorSupressTimes uint64
	}

	// Only the queue worker assigns the extra executor. A later job for
	// the same task or a global barrier must wait for its completion.
	ie              ie.InternalExecutor
	barrierExecutor ie.InternalExecutor
	activeBarrier   string
	barrierDone     chan struct{}

	// Three-tier cache for watermark consistency
	// Read priority: cacheUncommitted -> cacheCommitting -> cacheCommitted
	cacheUncommitted map[WatermarkKey]types.TS // Write buffer, not yet persisted
	cacheCommitting  map[WatermarkKey]types.TS // Being persisted to database
	cacheCommitted   map[WatermarkKey]types.TS // Synchronized with database

	// Error metadata cache (similar to watermark cache)
	// Cached in memory to avoid synchronous SQL queries in RecordError()
	errorMetadataCache map[WatermarkKey]*ErrorMetadata

	commitFailureCount map[WatermarkKey]uint32    // consecutive persistence failures per key
	commitCircuitOpen  map[WatermarkKey]time.Time // keys in circuit-breaker cool-down

	// Tracks table labels that had non-retryable error metrics set in the previous scan
	// Used for diff-based cleanup: (previous - current) labels get their metrics deleted
	previousErrorLabels map[string]bool

	// Pausing tasks retain shortfalls while readers drain; only fully drained
	// tasks block further updates. Key: task ID, value: watermarkPauseState.
	pausedTasks sync.Map

	// A reset cannot be retried from cacheUncommitted. Preserve its error
	// across reader cleanup until the owning task's pause barrier reports it.
	pauseShortfalls map[string]error

	queue        sm.ContextQueue
	cronExecutor *tasks.CancelableJob

	customized struct {
		cronJob     func(ctx context.Context)
		scheduleJob func(job *UpdaterJob) (err error)
	}

	getOrAddCommittedBuffer []*UpdaterJob
	addCommittedBuffer      []*UpdaterJob
	committingBuffer        []*UpdaterJob
	committingErrMsgBuffer  []*UpdaterJob
	readKeysBuffer          map[WatermarkKey]WatermarkResult

	stats struct {
		runTimes       atomic.Uint64
		skipTimes      atomic.Uint64
		errorTimes     atomic.Uint64
		lastExportTime time.Time
	}

	fallbackLog sync.Map
}

func NewCDCWatermarkUpdater(
	name string,
	ie ie.InternalExecutor,
	opts ...UpdateOption,
) *CDCWatermarkUpdater {
	u := &CDCWatermarkUpdater{
		ie:                  ie,
		cacheUncommitted:    make(map[WatermarkKey]types.TS),
		cacheCommitting:     make(map[WatermarkKey]types.TS),
		cacheCommitted:      make(map[WatermarkKey]types.TS),
		errorMetadataCache:  make(map[WatermarkKey]*ErrorMetadata), // Initialize error cache
		commitFailureCount:  make(map[WatermarkKey]uint32),
		commitCircuitOpen:   make(map[WatermarkKey]time.Time),
		previousErrorLabels: make(map[string]bool),
		pauseShortfalls:     make(map[string]error),

		getOrAddCommittedBuffer: make([]*UpdaterJob, 0, 100),
		addCommittedBuffer:      make([]*UpdaterJob, 0, 100),
		committingBuffer:        make([]*UpdaterJob, 0, 100),
		committingErrMsgBuffer:  make([]*UpdaterJob, 0, 100),
		readKeysBuffer:          make(map[WatermarkKey]WatermarkResult, 100),
	}
	for _, opt := range opts {
		opt(u)
	}
	u.fillDefaults()
	u.queue = sm.NewSafeQueue(5000, 200, u.onJobs)
	u.cronExecutor = tasks.NewCancelableCronJob(
		fmt.Sprintf("%s-%s", UpdateWatermarkCronJobNamePrefix, name),
		u.opts.cronJobInterval,
		u.wrapCronJob(u.customized.cronJob),
		true,
		1,
	)
	return u
}

func (u *CDCWatermarkUpdater) fillDefaults() {
	if u.opts.exportStatsInterval == 0 {
		u.opts.exportStatsInterval = time.Minute // Reduced from 10 minutes to 1 minute for better observability
	}
	if u.opts.cronJobInterval == 0 {
		u.opts.cronJobInterval = WatermarkUpdateInterval
	}
	if u.customized.cronJob == nil {
		u.customized.cronJob = u.cronRun
	}
	if u.customized.scheduleJob == nil {
		u.customized.scheduleJob = u.scheduleJob
	}
	if u.opts.cronJobErrorSupressTimes == 0 {
		u.opts.cronJobErrorSupressTimes = 50 // Reduced from 500 to 50 for more frequent error reporting
	}
}

func (u *CDCWatermarkUpdater) onJobs(jobs ...any) {
	if u.barrierDone != nil {
		select {
		case <-u.barrierDone:
			u.barrierDone = nil
		default:
			// A cron flush or a retry for the active task may have arrived
			// alongside another task. Process disjoint jobs before joining.
			var ready, dependent []any
			for _, item := range jobs {
				job := item.(*UpdaterJob)
				if job.barrier != nil && job.barrier.taskID != u.activeBarrier ||
					job.Key != nil && job.Key.TaskId != u.activeBarrier {
					ready = append(ready, item)
				} else {
					dependent = append(dependent, item)
				}
			}
			if len(ready) != 0 {
				u.processJobs(ready)
			}
			if len(dependent) == 0 {
				return
			}
			<-u.barrierDone
			u.barrierDone = nil
			jobs = dependent
		}
	}
	u.processJobs(jobs)
}

func (u *CDCWatermarkUpdater) processJobs(jobs []any) {
	for _, j := range jobs {
		job := j.(*UpdaterJob)
		switch job.Type() {
		case JT_CDC_GetOrAddCommittedWM:
			u.getOrAddCommittedBuffer = append(u.getOrAddCommittedBuffer, job)
			u.readKeysBuffer[*job.Key] = WatermarkResult{
				Watermark: types.TS{},
				Ok:        false,
			}
		case JT_CDC_CommittingWM:
			u.committingBuffer = append(u.committingBuffer, job)
		case JT_CDC_UpdateWMErrMsg:
			// The guarded UPSERT changes only err_msg, even on a cache miss.
			u.committingErrMsgBuffer = append(u.committingErrMsgBuffer, job)
		case JT_CDC_RemoveCachedWM:
			var inCommitted bool
			u.Lock()
			if _, ok := u.cacheCommitted[*job.Key]; ok {
				delete(u.cacheCommitted, *job.Key)
				inCommitted = true
			}
			delete(u.cacheUncommitted, *job.Key)
			delete(u.cacheCommitting, *job.Key)
			delete(u.errorMetadataCache, *job.Key)
			if openedAt, opened := u.commitCircuitOpen[*job.Key]; opened {
				if time.Since(openedAt) < watermarkCircuitBreakPeriod {
					v2.CdcWatermarkCircuitEventCounter.WithLabelValues("reset").Inc()
					v2.CdcWatermarkCircuitOpenGauge.Dec()
				}
				delete(u.commitCircuitOpen, *job.Key)
			}
			delete(u.commitFailureCount, *job.Key)
			u.Unlock()

			// Clean up all metrics for this table to prevent stale metrics
			// This handles the gap where wrapCronJob only cleans metrics for keys still in cache
			tableLabel := job.Key.String()
			v2.CdcWatermarkLagSeconds.DeleteLabelValues(tableLabel)
			v2.CdcWatermarkLagRatio.DeleteLabelValues(tableLabel)
			v2.CdcTableLastActivityTimestamp.DeleteLabelValues(tableLabel)
			v2.CdcTableStuckGauge.DeleteLabelValues(tableLabel)
			v2.CdcWatermarkUpdateCounter.DeleteLabelValues(tableLabel, "commit")
			v2.CdcWatermarkUpdateCounter.DeleteLabelValues(tableLabel, "heartbeat")
			v2.CdcHeartbeatCounter.DeleteLabelValues(tableLabel)
			v2.CdcTableNoProgressCounter.DeleteLabelValues(tableLabel)

			deleteTableErrorMetrics(tableLabel)

			job.DoneWithErr(nil)

			fields := []zap.Field{
				zap.String("key", job.Key.String()),
			}
			if inCommitted {
				logutil.Info("cdc.watermark.remove_cached_success", fields...)
			} else {
				logutil.Info("cdc.watermark.remove_cached_skip", fields...)
			}
		default:
			logutil.Fatal("unknown job type", zap.Int("job-type", int(job.Type())))
		}
	}

	// Finish checkpoint jobs before the independent metadata UPSERT. Neither
	// a failed preflight nor an ambiguous readback may swallow a table error.
	errMsg, err := u.execReadWM()
	if err == nil {
		errMsg, err = u.execAddWM()
	}
	if err != nil {
		u.failPreflight(err)
	} else {
		errMsg, err = u.execBatchUpdateWM()
	}
	clear(u.readKeysBuffer)
	if err != nil {
		logutil.Error("cdc.watermark.checkpoint_failed", zap.Error(err), zap.String("err-msg", errMsg))
	}
	if err := u.execBatchUpdateWMErrMsg(); err != nil {
		logutil.Error("cdc.watermark.update_errmsg_failed", zap.Error(err))
	}
}

// Bound result sets: the internal executor can drop rows after 100.
func (u *CDCWatermarkUpdater) readWatermarks(ctx context.Context, executor ie.InternalExecutor, keys map[WatermarkKey]WatermarkResult) (string, error) {
	const limit = 100
	if len(keys) <= limit {
		return u.readWatermarkBatch(ctx, executor, keys)
	}
	batch := make(map[WatermarkKey]WatermarkResult, limit)
	remaining := len(keys)
	for key := range keys {
		batch[key] = WatermarkResult{}
		remaining--
		if len(batch) < limit && remaining > 0 {
			continue
		}
		if msg, err := u.readWatermarkBatch(ctx, executor, batch); err != nil {
			return msg, err
		}
		for k, result := range batch {
			result.pageComplete = true
			keys[k] = result
		}
		clear(batch)
	}
	return "", nil
}

func (u *CDCWatermarkUpdater) readWatermarkBatch(ctx context.Context, executor ie.InternalExecutor, keys map[WatermarkKey]WatermarkResult) (errMsg string, err error) {
	readSql := u.constructReadWMSQL(keys)
	res := executor.Query(ctx, readSql, ie.SessionOverrideOptions{})
	if res.Error() != nil {
		err = res.Error()
		errMsg = fmt.Sprintf("read sql \"%s\" failed", readSql)
		return
	}

	var key WatermarkKey
	for i, rows := uint64(0), res.RowCount(); i < rows; i++ {
		if key.AccountId, err = res.GetUint64(ctx, i, 0); err != nil {
			errMsg = fmt.Sprintf("read sql \"%s\" bad account_id", readSql)
			return
		}
		if key.TaskId, err = res.GetString(ctx, i, 1); err != nil {
			errMsg = fmt.Sprintf("read sql \"%s\" bad task_id", readSql)
			return
		}
		if key.DBName, err = res.GetString(ctx, i, 2); err != nil {
			errMsg = fmt.Sprintf("read sql \"%s\" bad db_name", readSql)
			return
		}
		if key.TableName, err = res.GetString(ctx, i, 3); err != nil {
			errMsg = fmt.Sprintf("read sql \"%s\" bad tbl_name", readSql)
			return
		}
		// After the key has been decoded, even a malformed checkpoint is
		// local to that row. Only an empty value permits initialization.
		value, readErr := res.GetString(ctx, i, 4)
		switch {
		case readErr != nil:
			keys[key] = WatermarkResult{err: readErr}
		case value == "":
			keys[key] = WatermarkResult{uninitialized: true}
		default:
			wm, parseErr := parseWatermark(ctx, value)
			keys[key] = WatermarkResult{Watermark: wm, Ok: parseErr == nil, err: parseErr}
		}
	}

	return
}

func (u *CDCWatermarkUpdater) execReadWM() (errMsg string, err error) {
	if len(u.readKeysBuffer) == 0 {
		return "", nil
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), 20*time.Second, moerr.CauseWatermarkRead)
	defer cancel()

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	if errMsg, err = u.readWatermarks(ctx, u.ie, u.readKeysBuffer); err != nil {
		return
	}
	// Initialization is a separate conditional UPDATE per key. Share its
	// result with duplicate readers, never with other keys or a flush job.
	for _, job := range u.getOrAddCommittedBuffer {
		key := *job.Key
		if !u.readKeysBuffer[key].uninitialized {
			continue
		}
		wm, initErr := u.initializeErrorOnlyWatermark(ctx, job)
		u.readKeysBuffer[key] = WatermarkResult{Watermark: wm, Ok: initErr == nil, err: initErr}
	}
	u.Lock()
	defer u.Unlock()
	for i, job := range u.getOrAddCommittedBuffer {
		key := *job.Key
		result := u.readKeysBuffer[key]
		switch {
		case result.Ok:
			u.cacheCommitted[key] = result.Watermark
			job.DoneWithResult(result.Watermark)
		case result.err != nil:
			job.DoneWithErr(result.err)
		default:
			u.addCommittedBuffer = append(u.addCommittedBuffer, job)
		}
		u.getOrAddCommittedBuffer[i] = nil
	}
	u.getOrAddCommittedBuffer = u.getOrAddCommittedBuffer[:0]
	return
}

func (u *CDCWatermarkUpdater) initializeErrorOnlyWatermark(ctx context.Context, job *UpdaterJob) (types.TS, error) {
	key := job.Key
	updateSQL := CDCSQLBuilder.UpdateWatermarkSQL(
		key.AccountId, escapeSQLString(key.TaskId), escapeSQLString(key.DBName),
		escapeSQLString(key.TableName), job.Watermark.ToString(),
	) + " AND (watermark IS NULL OR watermark = '')"
	if err := u.ie.Exec(ctx, updateSQL, ie.SessionOverrideOptions{}); err != nil {
		return types.TS{}, err
	}

	// Another executor may have initialized the row first. Read its actual
	// value instead of caching our candidate; never advance beyond persistence.
	readSQL := u.constructReadWMSQL(map[WatermarkKey]WatermarkResult{*key: {}})
	res := u.ie.Query(ctx, readSQL, ie.SessionOverrideOptions{})
	if err := res.Error(); err != nil {
		return types.TS{}, err
	}
	if res.RowCount() != 1 {
		return types.TS{}, ErrNoWatermarkFound
	}
	value, err := res.GetString(ctx, 0, 4)
	if err != nil {
		return types.TS{}, err
	}
	return parseWatermark(ctx, value)
}

func parseWatermark(ctx context.Context, value string) (types.TS, error) {
	parts := strings.Split(value, "-")
	if len(parts) != 2 {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid CDC watermark %q", value)
	}
	physical, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid CDC watermark %q", value)
	}
	logical, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid CDC watermark %q", value)
	}
	return types.BuildTS(physical, uint32(logical)), nil
}

// Only the unfinished read or insert jobs participated in the failed SQL.
// Fail barriers that cover those keys; independent keyed removals and task
// barriers still need a real write and readback before they can succeed.
func (u *CDCWatermarkUpdater) failPreflight(err error) {
	blocked := make(map[WatermarkKey]bool)
	blockedTasks := make(map[string]bool)
	for _, jobs := range [][]*UpdaterJob{u.getOrAddCommittedBuffer, u.addCommittedBuffer} {
		for _, job := range jobs {
			blocked[*job.Key] = true
			blockedTasks[job.Key.TaskId] = true
			job.DoneWithErr(err)
		}
		clear(jobs)
	}
	u.getOrAddCommittedBuffer = u.getOrAddCommittedBuffer[:0]
	u.addCommittedBuffer = u.addCommittedBuffer[:0]

	ready := u.committingBuffer[:0]
	for _, job := range u.committingBuffer {
		if (job.Key != nil && !blocked[*job.Key]) ||
			(job.barrier != nil && !blockedTasks[job.barrier.taskID]) {
			ready = append(ready, job)
		} else {
			job.DoneWithErr(err)
		}
	}
	clear(u.committingBuffer[len(ready):])
	u.committingBuffer = ready
	_, _ = u.execBatchUpdateWM()
}

// A task barrier must never acquire a different task's catalog lock. Keep
// unrelated periodic work batched, but settle explicit requests first, in
// their own SQL and readback. Never retry a failed key in the same batch.
type checkpointGroup struct {
	taskID  string
	jobs    []*UpdaterJob
	pending map[WatermarkKey]WatermarkResult
	dirty   map[WatermarkKey]WatermarkResult
	all     bool
}

func (u *CDCWatermarkUpdater) execBatchUpdateWM() (string, error) {
	if len(u.committingBuffer) == 0 {
		return "", nil
	}
	byTask := make(map[string]*checkpointGroup)
	var scoped []*checkpointGroup
	var global checkpointGroup
	keys := make(map[WatermarkKey]bool)
	for _, job := range u.committingBuffer {
		var id string
		switch {
		case job.barrier != nil:
			id = job.barrier.taskID
		case job.Key != nil:
			id = job.Key.TaskId
			keys[*job.Key] = true
		default:
			global.jobs = append(global.jobs, job)
			global.all = true
			continue
		}
		group := byTask[id]
		if group == nil {
			group = &checkpointGroup{taskID: id}
			byTask[id] = group
			scoped = append(scoped, group)
		}
		group.all = group.all || job.barrier != nil
		group.jobs = append(group.jobs, job)
	}
	clear(u.committingBuffer)
	u.committingBuffer = u.committingBuffer[:0]

	// Walk both caches just once, regardless of the number of waiters.
	selectGroup := func(k WatermarkKey) *checkpointGroup {
		if g := byTask[k.TaskId]; g != nil && (g.all || keys[k]) {
			return g
		}
		if global.all {
			return &global
		}
		return nil
	}
	u.RLock()
	for k := range u.cacheCommitting {
		if g := selectGroup(k); g != nil {
			if g.pending == nil {
				g.pending = make(map[WatermarkKey]WatermarkResult)
			}
			g.pending[k] = WatermarkResult{}
		}
	}
	for k := range u.cacheUncommitted {
		if g := selectGroup(k); g != nil {
			if g.dirty == nil {
				g.dirty = make(map[WatermarkKey]WatermarkResult)
			}
			g.dirty[k] = WatermarkResult{}
		}
	}
	u.RUnlock()

	var firstMsg string
	var firstErr, globalErr error
	if global.all {
		scoped = append(scoped, &global)
	}
	// Share one deadline across the batch. A backlog of N blocked tasks
	// must not consume N independent statement timeouts.
	deadline := time.Now().Add(20 * time.Second)
	var asyncErr error
	for _, g := range scoped {
		if g == &global && u.barrierDone != nil {
			// A global waiter also covers the independently executing group.
			<-u.barrierDone
			u.barrierDone = nil
			if globalErr == nil {
				globalErr = asyncErr
			}
		}
		if g != &global && u.barrierExecutor != nil && u.barrierDone == nil &&
			g.all && (len(g.pending) != 0 || len(g.dirty) != 0) {
			done := make(chan struct{})
			u.activeBarrier, u.barrierDone = g.taskID, done
			go func() {
				defer close(done)
				_, _, asyncErr = u.settleGroup(g, u.barrierExecutor, deadline, nil)
			}()
			continue
		}
		msg, err, groupErr := u.settleGroup(g, u.ie, deadline, globalErr)
		if firstErr == nil && err != nil {
			firstMsg, firstErr = msg, err
		}
		if globalErr == nil {
			globalErr = groupErr
		}
	}
	return firstMsg, firstErr
}

// Groups have disjoint keys. A global waiter also observes any earlier
// explicit request from the same batch.
func (u *CDCWatermarkUpdater) settleGroup(g *checkpointGroup, executor ie.InternalExecutor, deadline time.Time, prior error) (string, error, error) {
	ctx, cancel := context.WithDeadlineCause(context.Background(), deadline, moerr.CauseWatermarkUpdate)
	defer cancel()
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	failed := make(map[WatermarkKey]error)
	msg, err := u.flushCheckpoints(ctx, executor, g, failed)
	groupErr := err
	for _, keyErr := range failed {
		if groupErr == nil && keyErr != ErrNoWatermarkFound {
			groupErr = keyErr
		}
	}
	for _, job := range g.jobs {
		switch {
		case job.Key != nil:
			job.DoneWithErr(failed[*job.Key])
		case job.barrier == nil && prior != nil:
			job.DoneWithErr(prior)
		default:
			job.DoneWithErr(groupErr)
		}
	}
	return msg, err, groupErr
}

func (u *CDCWatermarkUpdater) flushCheckpoints(ctx context.Context, executor ie.InternalExecutor, group *checkpointGroup, failed map[WatermarkKey]error) (errMsg string, err error) {
	if len(group.pending) != 0 {
		errMsg, err = u.confirmWatermarks(ctx, executor, group.pending, failed)
	}
	if ctx.Err() != nil {
		for key := range group.dirty {
			failed[key] = context.Cause(ctx)
		}
		return "watermark flush deadline", context.Cause(ctx)
	}
	// A reset stays buffered until the earlier write has been reconciled.
	batch := group.dirty
	var circuitErr error
	u.Lock()
	for key := range batch {
		watermark, ok := u.cacheUncommitted[key]
		if !ok || failed[key] != nil {
			delete(batch, key)
			continue
		}
		if openedAt, ok := u.commitCircuitOpen[key]; ok {
			if time.Since(openedAt) < watermarkCircuitBreakPeriod {
				logutil.Debug(
					"cdc.watermark.commit.circuit_skip",
					zap.String("key", key.String()),
					zap.Time("opened-at", openedAt),
				)
				v2.CdcWatermarkCircuitEventCounter.WithLabelValues("skip").Inc()
				if circuitErr == nil {
					circuitErr = moerr.NewInternalErrorNoCtx("watermark commit skipped due to circuit breaker")
					v2.CdcWatermarkCommitErrorCounter.WithLabelValues("circuit_skip").Inc()
				}
				failed[key] = circuitErr
				delete(batch, key)
				continue
			}
			if _, existed := u.commitCircuitOpen[key]; existed {
				v2.CdcWatermarkCircuitEventCounter.WithLabelValues("reset").Inc()
				v2.CdcWatermarkCircuitOpenGauge.Dec()
			}
			delete(u.commitCircuitOpen, key)
			delete(u.commitFailureCount, key)
			logutil.Info(
				"cdc.watermark.commit.circuit_reset",
				zap.String("key", key.String()),
			)
		}
		u.cacheCommitting[key] = watermark
		batch[key] = WatermarkResult{Watermark: watermark}
		delete(u.cacheUncommitted, key)
	}
	u.Unlock()

	if commitSQL := u.constructBatchUpdateWMSQL(batch); commitSQL != "" {
		start := time.Now()
		if writeErr := executor.Exec(ctx, commitSQL, ie.SessionOverrideOptions{}); writeErr != nil {
			errMsg, err = "watermark commit sql failed", writeErr
			u.restoreFailedWrites(batch, failed, writeErr)
		} else if msg, readErr := u.confirmWatermarks(ctx, executor, batch, failed); readErr != nil {
			errMsg, err = msg, readErr
		}
		v2.CdcWatermarkCommitDuration.Observe(time.Since(start).Seconds())
	} else if err == nil && circuitErr != nil {
		errMsg, err = circuitErr.Error(), circuitErr
	}

	return
}

func (u *CDCWatermarkUpdater) restoreFailedWrites(batch map[WatermarkKey]WatermarkResult, failed map[WatermarkKey]error, err error) {
	u.Lock()
	defer u.Unlock()
	v2.CdcWatermarkCommitErrorCounter.WithLabelValues("sql").Inc()
	now := time.Now()
	for key := range batch {
		failed[key] = err
		watermark, ok := u.cacheCommitting[key]
		if !ok {
			continue
		}
		delete(u.cacheCommitting, key)
		// Any entry added after the batch moved out of cacheUncommitted is
		// newer, even when it deliberately resets the checkpoint backwards.
		if _, ok := u.cacheUncommitted[key]; !ok {
			u.cacheUncommitted[key] = watermark
		}
		retry := u.commitFailureCount[key] + 1
		u.commitFailureCount[key] = retry
		if retry >= watermarkCommitMaxRetries {
			if _, opened := u.commitCircuitOpen[key]; !opened {
				u.commitCircuitOpen[key] = now
				v2.CdcWatermarkCircuitEventCounter.WithLabelValues("opened").Inc()
				v2.CdcWatermarkCircuitOpenGauge.Inc()
				logutil.Error(
					"cdc.watermark.commit.circuit_open",
					zap.String("key", key.String()),
					zap.Uint32("retry-count", retry),
				)
			}
		}
	}
}

// A read failure is not a write failure. Settle complete pages (including
// filtered keys) and leave the rest in cacheCommitting for read-only retry.
func (u *CDCWatermarkUpdater) confirmWatermarks(ctx context.Context, executor ie.InternalExecutor, batch map[WatermarkKey]WatermarkResult, failed map[WatermarkKey]error) (string, error) {
	msg, err := u.readWatermarks(ctx, executor, batch)
	if err != nil {
		v2.CdcWatermarkCommitErrorCounter.WithLabelValues("readback").Inc()
	}
	u.Lock()
	defer u.Unlock()
	committed := false
	for key, result := range batch {
		requested, ok := u.cacheCommitting[key]
		if !ok {
			continue
		}
		delete(u.commitFailureCount, key)
		if err != nil && !result.pageComplete {
			result.err = err
		}
		if result.err != nil {
			// The write may already be durable. Retry SELECT, never the write.
			delete(u.cacheCommitted, key)
			failed[key] = result.err
			continue
		}
		delete(u.cacheCommitting, key)
		if !result.Ok {
			delete(u.cacheCommitted, key)
			failed[key] = ErrNoWatermarkFound
			continue
		}
		u.cacheCommitted[key] = result.Watermark
		if result.Watermark.LT(&requested) {
			shortfall := moerr.NewInternalErrorNoCtxf("watermark for %s read back %s below requested %s", key.String(), result.Watermark.ToString(), requested.ToString())
			failed[key] = shortfall
			if _, paused := u.pausedTasks.Load(key.TaskId); paused {
				u.pauseShortfalls[key.TaskId] = shortfall
			}
		} else {
			committed = true
		}
	}
	if committed {
		v2.CdcWatermarkCommitBatchCounter.Inc()
	}
	return msg, err
}

func (u *CDCWatermarkUpdater) execBatchUpdateWMErrMsg() error {
	if len(u.committingErrMsgBuffer) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), 20*time.Second, moerr.CauseWatermarkUpdateErrMsg)
	defer cancel()
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := u.constructBatchUpdateWMErrMsgSQL(u.committingErrMsgBuffer)
	err := u.ie.Exec(ctx, sql, ie.SessionOverrideOptions{})
	for i, job := range u.committingErrMsgBuffer {
		job.DoneWithErr(err)
		u.committingErrMsgBuffer[i] = nil
	}
	u.committingErrMsgBuffer = u.committingErrMsgBuffer[:0]
	return err
}

func (u *CDCWatermarkUpdater) constructBatchUpdateWMSQL(keys map[WatermarkKey]WatermarkResult) string {
	if len(keys) == 0 {
		return ""
	}
	var rows strings.Builder
	for key, wm := range keys {
		if rows.Len() > 0 {
			rows.WriteByte(',')
		}
		fmt.Fprintf(&rows, "ROW(%d, '%s', '%s', '%s', '%s')",
			key.AccountId, escapeSQLString(key.TaskId), escapeSQLString(key.DBName),
			escapeSQLString(key.TableName), escapeSQLString(wm.Watermark.ToString()))
	}
	return CDCSQLBuilder.upsertLiveWatermarksSQL(rows.String())
}

func (u *CDCWatermarkUpdater) constructBatchUpdateWMErrMsgSQL(
	jobs []*UpdaterJob,
) (commitSql string) {
	var rows strings.Builder
	for i, job := range jobs {
		if i > 0 {
			rows.WriteByte(',')
		}
		fmt.Fprintf(&rows,
			"ROW(%d, '%s', '%s', '%s', '%s')",
			job.Key.AccountId,
			escapeSQLString(job.Key.TaskId),
			escapeSQLString(job.Key.DBName),
			escapeSQLString(job.Key.TableName),
			escapeSQLString(job.ErrMsg), // only update the err_msg
		)
	}
	commitSql = CDCSQLBuilder.UpsertLiveWatermarkErrorsSQL(rows.String())
	return
}

func (u *CDCWatermarkUpdater) execAddWM() (errMsg string, err error) {
	if len(u.addCommittedBuffer) == 0 {
		return "", nil
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), 20*time.Second, moerr.CauseWatermarkAdd)
	defer cancel()
	addSql := u.constructAddWMSQL(u.addCommittedBuffer)
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	err = u.ie.Exec(ctx, addSql, ie.SessionOverrideOptions{})
	if err != nil {
		errMsg = fmt.Sprintf("add sql \"%s\" failed", addSql)
		return
	}
	persisted := make(map[WatermarkKey]WatermarkResult, len(u.addCommittedBuffer))
	for _, job := range u.addCommittedBuffer {
		persisted[*job.Key] = WatermarkResult{}
	}
	if errMsg, err = u.readWatermarks(ctx, u.ie, persisted); err != nil {
		return
	}
	u.Lock()
	defer u.Unlock()
	for i, job := range u.addCommittedBuffer {
		if result := persisted[*job.Key]; result.Ok {
			u.cacheCommitted[*job.Key] = result.Watermark
			job.DoneWithResult(result.Watermark)
		} else {
			delete(u.cacheCommitted, *job.Key)
			if result.err == nil {
				result.err = ErrNoWatermarkFound
			}
			job.DoneWithErr(result.err)
		}
		// clear the addCommittedBuffer
		u.addCommittedBuffer[i] = nil
	}
	// clear the addCommittedBuffer
	u.addCommittedBuffer = u.addCommittedBuffer[:0]
	return
}

func (u *CDCWatermarkUpdater) constructAddWMSQL(
	jobs []*UpdaterJob,
) (addSql string) {
	var values string
	for i, job := range jobs {
		if i > 0 {
			values += ","
		}
		values += fmt.Sprintf(
			"ROW(%d, '%s', '%s', '%s', '%s', '%s')",
			job.Key.AccountId,
			escapeSQLString(job.Key.TaskId),
			escapeSQLString(job.Key.DBName),
			escapeSQLString(job.Key.TableName),
			escapeSQLString(job.Watermark.ToString()),
			"",
		)
	}
	addSql = CDCSQLBuilder.insertLiveWatermarksSQL("watermark, err_msg", values)
	return
}

func (u *CDCWatermarkUpdater) constructReadWMSQL(keys map[WatermarkKey]WatermarkResult) string {
	var filter strings.Builder
	for key := range keys {
		if filter.Len() > 0 {
			filter.WriteString(" OR ")
		}
		fmt.Fprintf(&filter, "(account_id = %d AND task_id = '%s' AND db_name = '%s' AND table_name = '%s')",
			key.AccountId, escapeSQLString(key.TaskId), escapeSQLString(key.DBName), escapeSQLString(key.TableName))
	}
	return CDCSQLBuilder.GetWatermarkWhereSQL(ReadWatermarkProjectionList, filter.String())
}

func (u *CDCWatermarkUpdater) Start() {
	u.queue.Start()
	u.cronExecutor.Start()
}

func (u *CDCWatermarkUpdater) Stop() {
	u.cronExecutor.Stop()
	u.queue.Stop()
	if u.barrierDone != nil {
		<-u.barrierDone
	}
}

func (u *CDCWatermarkUpdater) getFromCache(
	key *WatermarkKey,
) (watermark types.TS, ok bool) {
	u.RLock()
	defer u.RUnlock()
	if watermark, ok = u.cacheUncommitted[*key]; ok {
		return
	}
	if watermark, ok = u.cacheCommitting[*key]; ok {
		return
	}
	watermark, ok = u.cacheCommitted[*key]
	return
}

// GetFromCache retrieves the latest watermark from the three-tier cache.
//
// Lookup Priority (from newest to oldest):
// 1. cacheUncommitted - most recent updates, not yet persisted
// 2. cacheCommitting  - updates being persisted to database
// 3. cacheCommitted   - synchronized with database
//
// Returns ErrNoWatermarkFound if the key doesn't exist in any cache tier.
// This can happen when:
// - A new CDC task is starting for the first time
// - CronJob failed and caches were cleared (watermarks lost, acceptable by design)
func (u *CDCWatermarkUpdater) GetFromCache(
	ctx context.Context,
	key *WatermarkKey,
) (watermark types.TS, err error) {
	var ok bool
	if watermark, ok = u.getFromCache(key); ok {
		return
	}
	err = ErrNoWatermarkFound
	return
}

// HasUnresolvedSnapshot also covers a failed catalog write. Cleanup publishes
// metadata before the reader releases its slot to the next detector callback.
func (u *CDCWatermarkUpdater) HasUnresolvedSnapshot(key WatermarkKey) bool {
	u.RLock()
	defer u.RUnlock()
	meta := u.errorMetadataCache[key]
	return meta != nil && !meta.IsRetryable && strings.Contains(meta.Message, snapshotCommitUnknown)
}

// ForgetTaskErrors is called only after joining the old readers and successfully
// clearing this task's persisted errors on an explicit restart.
func (u *CDCWatermarkUpdater) ForgetTaskErrors(accountID uint64, taskID string) {
	u.Lock()
	defer u.Unlock()
	for key := range u.errorMetadataCache {
		if key.AccountId == accountID && key.TaskId == taskID {
			delete(u.errorMetadataCache, key)
		}
	}
}

// UpdateWatermarkErrMsg updates error message with automatic intelligent handling:
// - Control signal filtering (pause/cancel)
// - Retry count tracking and auto-increment
// - Auto-conversion to non-retryable after MaxRetryCount
// - Timestamp recording
// - Error expiration support
//
// Parameters:
//   - ctx: Context
//   - key: Watermark key
//   - errMsg: Error message (empty string to clear error)
//   - errorCtx: Error context (can be nil for backward compatibility)
//
// Call examples:
//   - Retryable: UpdateWatermarkErrMsg(ctx, key, "table not found", &ErrorContext{IsRetryable: true})
//   - Non-retryable: UpdateWatermarkErrMsg(ctx, key, "type mismatch", &ErrorContext{IsRetryable: false})
//   - Clear: UpdateWatermarkErrMsg(ctx, key, "", nil)
//   - Legacy: UpdateWatermarkErrMsg(ctx, key, "retryable error:xxx", nil) // Auto-parsed
//
// Design: Uses in-memory cache to avoid synchronous SQL queries, preserving
// the lazy batch processing design of WatermarkUpdater
func (u *CDCWatermarkUpdater) UpdateWatermarkErrMsg(
	ctx context.Context,
	key *WatermarkKey,
	errMsg string,
	errorCtx *ErrorContext,
) (err error) {
	// 1. Clear error: remove cache and persist empty string
	if errMsg == "" {
		u.Lock()
		delete(u.errorMetadataCache, *key)
		u.Unlock()

		// Clear metric when error is cleared
		tableLabel := key.String()
		for _, et := range watermarkErrorTypes {
			v2.CdcTableNonRetryableErrorGauge.WithLabelValues(tableLabel, et).Set(0)
		}

		job := NewUpdateWMErrMsgJob(ctx, key, "")
		if _, err = u.queue.Enqueue(job); err != nil {
			if errors.Is(err, sm.ErrClose) {
				if u.shouldLogFallback(key) {
					logutil.Info(
						"cdc.watermark.update_errmsg_fallback",
						zap.String("key", key.String()),
						zap.Bool("clear", true),
						zap.Bool("retryable", false),
					)
				}
				return nil
			}
			return
		}
		job.WaitDone()
		err = job.GetResult().Err
		return
	}

	// 2. Parse error context (with backward compatibility)
	isRetryable := false
	isPauseOrCancel := false
	message := errMsg

	if errorCtx != nil {
		// New API: use structured context
		isRetryable = errorCtx.IsRetryable
		isPauseOrCancel = errorCtx.IsPauseOrCancel || IsPauseOrCancelError(errMsg)
	} else {
		// Old API: parse from string prefix (backward compatible)
		if strings.HasPrefix(errMsg, RetryableErrorPrefix) {
			isRetryable = true
			message = strings.TrimPrefix(errMsg, RetryableErrorPrefix)
		} else if strings.HasPrefix(errMsg, "retryable:") {
			isRetryable = true
			message = strings.TrimPrefix(errMsg, "retryable:")
		}

		// Auto-detect control signals
		isPauseOrCancel = IsPauseOrCancelError(errMsg)
	}

	// 3. Filter control signals (pause/cancel) - don't persist
	if isPauseOrCancel {
		logutil.Info(
			"cdc.watermark.update_errmsg_skip_control_signal",
			zap.String("key", key.String()),
			zap.String("signal", errMsg),
		)
		return nil
	}

	// 4. Read from memory cache (NO SQL query - preserves batch processing design)
	u.RLock()
	oldMetadata, exists := u.errorMetadataCache[*key]
	u.RUnlock()

	// Make a copy to avoid race conditions
	var oldMetadataCopy *ErrorMetadata
	if exists {
		copy := *oldMetadata
		oldMetadataCopy = &copy
	}

	// 5. Build new metadata (auto-increment retry count)
	record := &ErrorRecord{
		Error:       moerr.NewInternalErrorNoCtx(message),
		IsRetryable: isRetryable,
		Timestamp:   time.Now(),
	}
	newMetadata := BuildErrorMetadata(oldMetadataCopy, record)

	// 6. Check if exceeded max retry count
	if newMetadata.IsRetryable && newMetadata.RetryCount > MaxRetryCount {
		logutil.Warn(
			"cdc.watermark.update_errmsg_exceeded_retry",
			zap.String("key", key.String()),
			zap.Int("retry-count", newMetadata.RetryCount),
			zap.String("error", newMetadata.Message),
		)
		// Convert to non-retryable
		newMetadata.IsRetryable = false
		newMetadata.Message = fmt.Sprintf("max retry exceeded (%d): %s",
			newMetadata.RetryCount, newMetadata.Message)
	}

	// 6.5. Update metric if non-retryable error
	if !newMetadata.IsRetryable {
		tableLabel := key.String()
		errorType := extractErrorType(newMetadata.Message)
		v2.CdcTableNonRetryableErrorGauge.WithLabelValues(tableLabel, errorType).Set(1)
	} else {
		// Clear metric for retryable errors (they may become non-retryable later)
		// Reset all possible error_type labels for this table
		tableLabel := key.String()
		for _, et := range watermarkErrorTypes {
			v2.CdcTableNonRetryableErrorGauge.WithLabelValues(tableLabel, et).Set(0)
		}
	}

	// 7. Update memory cache (like UpdateWatermarkOnly - no SQL)
	u.Lock()
	u.errorMetadataCache[*key] = newMetadata
	u.Unlock()

	// 8. Format and persist (async via job queue)
	formattedMsg := FormatErrorMetadata(newMetadata)
	logutil.Info(
		"cdc.watermark.update_errmsg_persist",
		zap.String("key", key.String()),
		zap.Bool("retryable", newMetadata.IsRetryable),
		zap.Int("retry-count", newMetadata.RetryCount),
		zap.String("formatted-msg", formattedMsg),
	)

	job := NewUpdateWMErrMsgJob(ctx, key, formattedMsg)
	if _, err = u.queue.Enqueue(job); err != nil {
		if errors.Is(err, sm.ErrClose) {
			if u.shouldLogFallback(key) {
				logutil.Info(
					"cdc.watermark.update_errmsg_fallback",
					zap.String("key", key.String()),
					zap.Bool("clear", false),
					zap.Bool("retryable", newMetadata.IsRetryable),
					zap.Int("retry-count", newMetadata.RetryCount),
				)
			}
			return nil
		}
		return
	}
	job.WaitDone()
	err = job.GetResult().Err
	if err == nil {
		u.Lock()
		if _, existed := u.commitCircuitOpen[*key]; existed {
			v2.CdcWatermarkCircuitEventCounter.WithLabelValues("reset").Inc()
			v2.CdcWatermarkCircuitOpenGauge.Dec()
			delete(u.commitCircuitOpen, *key)
		}
		delete(u.commitFailureCount, *key)
		u.Unlock()
	}
	return
}

// UpdateWatermarkOnly buffers progress for a later batch flush. Paused tasks
// discard late updates. A nil return does not prove persistence or admission.
func (u *CDCWatermarkUpdater) UpdateWatermarkOnly(
	ctx context.Context,
	key *WatermarkKey,
	watermark *types.TS,
) (err error) {
	u.Lock()
	defer u.Unlock()

	// Check under the cache lock shared with MarkTaskPaused, so an update
	// already waiting for the lock cannot be admitted after the pause marker.
	if pauseValue, found := u.pausedTasks.Load(key.TaskId); found && pauseValue.(watermarkPauseState).blockUpdates {
		pause := pauseValue.(watermarkPauseState)
		logutil.Debug(
			"cdc.watermark.update_blocked_by_pause",
			zap.String("task-id", key.TaskId),
			zap.String("key", key.String()),
			zap.String("watermark", watermark.ToString()),
			zap.Time("pause-time", pause.markedAt),
		)
		// Return nil to maintain eventual consistency contract
		// But don't actually update the watermark
		return nil
	}

	oldWatermark, hasOld := u.cacheUncommitted[*key]
	u.cacheUncommitted[*key] = *watermark

	// Record metrics: watermark update counter
	tableLabel := key.String()
	v2.CdcWatermarkUpdateCounter.WithLabelValues(tableLabel, "commit").Inc()

	// Log watermark updates for better observability
	logutil.Debug(
		"cdc.watermark.buffer_update",
		zap.String("task-id", key.TaskId),
		zap.String("key", key.String()),
		zap.String("old-watermark", oldWatermark.ToString()),
		zap.String("new-watermark", watermark.ToString()),
		zap.Bool("has-old", hasOld),
		zap.Int("uncommitted-count", len(u.cacheUncommitted)),
		zap.Int("committing-count", len(u.cacheCommitting)),
		zap.Int("committed-count", len(u.cacheCommitted)),
	)

	return nil
}

func (u *CDCWatermarkUpdater) RemoveCachedWM(
	ctx context.Context,
	key *WatermarkKey,
) (err error) {
	if err = u.forceFlush(ctx, key); err != nil && !errors.Is(err, ErrNoWatermarkFound) {
		if errors.Is(err, sm.ErrClose) {
			u.removeCachedWMSynchronously(key, true)
			return nil
		}
		logutil.Warn(
			"cdc.watermark.remove.force_flush_failed",
			zap.String("key", key.String()),
			zap.Error(err),
		)
		// Leave pending work for the pause barrier or a later retry.
		return err
	}
	job := NewRemoveCachedWMJob(ctx, key)
	if _, err = u.queue.Enqueue(job); err != nil {
		if errors.Is(err, sm.ErrClose) {
			u.removeCachedWMSynchronously(key, true)
			return nil
		}
		job.DoneWithErr(err)
		return err
	}
	job.WaitDone()
	err = job.GetResult().Err
	return
}

func (u *CDCWatermarkUpdater) removeCachedWMSynchronously(key *WatermarkKey, logSkip bool) {
	var inCommitted bool
	u.Lock()
	if _, ok := u.cacheCommitted[*key]; ok {
		delete(u.cacheCommitted, *key)
		inCommitted = true
	}
	delete(u.cacheUncommitted, *key)
	delete(u.cacheCommitting, *key)
	delete(u.errorMetadataCache, *key)
	if openedAt, opened := u.commitCircuitOpen[*key]; opened {
		if time.Since(openedAt) < watermarkCircuitBreakPeriod {
			v2.CdcWatermarkCircuitEventCounter.WithLabelValues("reset").Inc()
			v2.CdcWatermarkCircuitOpenGauge.Dec()
		}
		delete(u.commitCircuitOpen, *key)
	}
	delete(u.commitFailureCount, *key)
	u.Unlock()

	// Clean up all metrics for this table to prevent stale metrics
	// Same as JT_CDC_RemoveCachedWM in onJobs
	tableLabel := key.String()
	v2.CdcWatermarkLagSeconds.DeleteLabelValues(tableLabel)
	v2.CdcWatermarkLagRatio.DeleteLabelValues(tableLabel)
	v2.CdcTableLastActivityTimestamp.DeleteLabelValues(tableLabel)
	v2.CdcTableStuckGauge.DeleteLabelValues(tableLabel)
	v2.CdcWatermarkUpdateCounter.DeleteLabelValues(tableLabel, "commit")
	v2.CdcWatermarkUpdateCounter.DeleteLabelValues(tableLabel, "heartbeat")
	v2.CdcHeartbeatCounter.DeleteLabelValues(tableLabel)
	v2.CdcTableNoProgressCounter.DeleteLabelValues(tableLabel)

	deleteTableErrorMetrics(tableLabel)

	if !u.shouldLogFallback(key) {
		return
	}

	fields := []zap.Field{
		zap.String("key", key.String()),
		zap.Bool("fallback", true),
	}
	if inCommitted {
		logutil.Info("cdc.watermark.remove_cached_success", fields...)
	} else if logSkip {
		logutil.Info("cdc.watermark.remove_cached_skip", fields...)
	}
}

func (u *CDCWatermarkUpdater) shouldLogFallback(key *WatermarkKey) bool {
	if key == nil {
		return true
	}
	now := time.Now()
	ks := key.String()
	if prev, ok := u.fallbackLog.Load(ks); ok {
		if elapsed := now.Sub(prev.(time.Time)); elapsed < fallbackLogThrottleWindow {
			return false
		}
	}
	u.fallbackLog.Store(ks, now)
	return true
}

// ForceFlush is a global barrier. It reports pending pause shortfalls without
// consuming them: only the corresponding task's barrier may acknowledge one.
func (u *CDCWatermarkUpdater) ForceFlush(ctx context.Context) error {
	if err := u.forceFlush(ctx, nil); err != nil {
		return err
	}
	u.RLock()
	defer u.RUnlock()
	var shortfall error
	for _, err := range u.pauseShortfalls {
		shortfall = errors.Join(shortfall, err)
	}
	return shortfall
}

// ForceFlushTask reports and consumes only this paused task's shortfall. A
// concurrent pause or a global flush must not acknowledge another task's work.
func (u *CDCWatermarkUpdater) ForceFlushTask(ctx context.Context, taskID string) error {
	job := NewCommittingWMJob(ctx)
	job.barrier = &taskFlushBarrier{taskID: taskID, ctx: ctx, done: make(chan struct{})}
	if err := u.customized.scheduleJob(job); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-job.barrier.done:
	}
	u.Lock()
	defer u.Unlock()
	if err := context.Cause(ctx); err != nil {
		return err // Cancellation raced completion. Leave the shortfall for retry.
	}
	shortfall := u.pauseShortfalls[taskID]
	delete(u.pauseShortfalls, taskID)
	return errors.Join(job.GetResult().Err, shortfall)
}

// Cleanup knows the key and can distinguish a filtered write from a live one.
func (u *CDCWatermarkUpdater) forceFlush(ctx context.Context, key *WatermarkKey) error {
	job := NewCommittingWMJob(ctx)
	job.Key = key
	if err := u.customized.scheduleJob(job); err != nil {
		return err
	}
	return job.WaitDone().Err
}

// MarkTaskPausing retains cleanup shortfalls while allowing readers already
// committing to publish their checkpoints before the drain completes.
func (u *CDCWatermarkUpdater) MarkTaskPausing(taskId string) {
	u.Lock()
	u.pausedTasks.Store(taskId, watermarkPauseState{markedAt: time.Now()})
	u.Unlock()
}

// MarkTaskPaused blocks updates only after the task's readers have drained.
func (u *CDCWatermarkUpdater) MarkTaskPaused(taskId string) {
	u.Lock()
	u.pausedTasks.Store(taskId, watermarkPauseState{markedAt: time.Now(), blockUpdates: true})
	u.Unlock()
	logutil.Info(
		"cdc.watermark.task_marked_paused",
		zap.String("task-id", taskId),
	)
}

// UnmarkTaskPaused removes the pause mark from a task
// This is called when a task resumes or is cancelled
func (u *CDCWatermarkUpdater) UnmarkTaskPaused(taskId string) {
	u.Lock()
	u.pausedTasks.Delete(taskId)
	delete(u.pauseShortfalls, taskId)
	u.Unlock()
	logutil.Info(
		"cdc.watermark.task_unmarked_paused",
		zap.String("task-id", taskId),
	)
}

// IsCircuitBreakerOpen returns true if the circuit breaker is currently open for the given key.
func (u *CDCWatermarkUpdater) IsCircuitBreakerOpen(key *WatermarkKey) bool {
	if key == nil {
		return false
	}
	u.RLock()
	defer u.RUnlock()
	if openedAt, ok := u.commitCircuitOpen[*key]; ok {
		return time.Since(openedAt) < watermarkCircuitBreakPeriod
	}
	return false
}

// GetCommitFailureCount returns the number of consecutive commit failures for the given key.
func (u *CDCWatermarkUpdater) GetCommitFailureCount(key *WatermarkKey) uint32 {
	if key == nil {
		return 0
	}
	u.RLock()
	defer u.RUnlock()
	if count, ok := u.commitFailureCount[*key]; ok {
		return count
	}
	return 0
}

// GetOrAddCommitted retrieves the persisted watermark from database, or adds it if not exists.
//
// Used for CDC task initialization to determine the starting watermark:
// - If watermark exists in database: Return the persisted value (resume from last position)
// - If watermark doesn't exist: Add the provided watermark to database (new task starting)
//
// Fast Path:
// - Checks cacheCommitted first to avoid database query if watermark is already in memory
// - Returns immediately if cached watermark >= requested watermark
//
// Slow Path (Cache Miss):
// - Enqueues a job to read watermark from database
// - If found: Updates cacheCommitted and returns persisted value
// - If not found: Inserts new watermark record and returns it
//
// Concurrency: Assumes no concurrent writes to the same key (single reader per table)
func (u *CDCWatermarkUpdater) GetOrAddCommitted(
	ctx context.Context,
	key *WatermarkKey,
	watermark *types.TS,
) (ret types.TS, err error) {
	u.RLock()
	persisted, ok := u.cacheCommitted[*key]
	u.RUnlock()
	if ok {
		if persisted.GE(watermark) {
			ret = persisted
			return
		}
	}

	job := NewGetOrAddCommittedWMJob(ctx, key, watermark)
	if _, err = u.queue.Enqueue(job); err != nil {
		if errors.Is(err, sm.ErrClose) {
			if watermark != nil {
				u.Lock()
				u.cacheCommitted[*key] = *watermark
				u.Unlock()
				ret = *watermark
			}
			if u.shouldLogFallback(key) {
				fields := []zap.Field{
					zap.String("key", key.String()),
					zap.Bool("fallback", true),
				}
				if watermark != nil {
					fields = append(fields, zap.String("watermark", watermark.ToString()))
				}
				logutil.Info("cdc.watermark.get_or_add_fallback", fields...)
			}
			return ret, nil
		}
		return
	}
	job.WaitDone()
	res := job.GetResult()
	if res.Err != nil {
		err = res.Err
	} else {
		ret = res.Res.(types.TS)
	}
	return
}

// The internal executor can discard subsequent result batches after 100
// rows. Seek by the watermark primary key instead of using OFFSET: a DROP
// between pages must not make us skip the next live key.
func (u *CDCWatermarkUpdater) scanMetricWatermarks(ctx context.Context, errorsOnly bool, visit func(WatermarkKey, string)) error {
	const pageSize = 100
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	base := "SELECT w.account_id, w.task_id, w.db_name, w.table_name "
	if errorsOnly {
		base += ", w.err_msg FROM `mo_catalog`.`mo_cdc_watermark` AS w WHERE w.err_msg != ''"
	} else {
		base += "FROM `mo_catalog`.`mo_cdc_watermark` AS w " +
			"INNER JOIN `mo_catalog`.`mo_cdc_task` AS t " +
			"ON t.account_id = w.account_id AND t.task_id = w.task_id WHERE 1=1"
	}
	var after string
	for {
		sql := base + after + fmt.Sprintf(" ORDER BY w.account_id, w.task_id, w.db_name, w.table_name LIMIT %d", pageSize)
		res := u.ie.Query(ctx, sql, ie.SessionOverrideOptions{})
		if err := res.Error(); err != nil {
			return err
		}
		var key WatermarkKey
		for i := uint64(0); i < res.RowCount(); i++ {
			var err error
			if key.AccountId, err = res.GetUint64(ctx, i, 0); err != nil {
				return err
			}
			if key.TaskId, err = res.GetString(ctx, i, 1); err != nil {
				return err
			}
			if key.DBName, err = res.GetString(ctx, i, 2); err != nil {
				return err
			}
			if key.TableName, err = res.GetString(ctx, i, 3); err != nil {
				return err
			}
			var msg string
			if errorsOnly {
				if msg, err = res.GetString(ctx, i, 4); err != nil {
					return err
				}
			}
			visit(key, msg)
		}
		if res.RowCount() < pageSize {
			return nil
		}
		next := fmt.Sprintf(" AND (w.account_id > %[1]d OR (w.account_id = %[1]d AND (w.task_id > '%[2]s' OR (w.task_id = '%[2]s' AND (w.db_name > '%[3]s' OR (w.db_name = '%[3]s' AND w.table_name > '%[4]s'))))))",
			key.AccountId, escapeSQLString(key.TaskId), escapeSQLString(key.DBName), escapeSQLString(key.TableName))
		if next == after {
			return moerr.NewInternalErrorNoCtx("watermark metric scan did not advance")
		}
		after = next
	}
}

func (u *CDCWatermarkUpdater) wrapCronJob(job func(ctx context.Context)) func(ctx context.Context) {
	return func(ctx context.Context) {
		if time.Since(u.stats.lastExportTime) > u.opts.exportStatsInterval {
			u.stats.lastExportTime = time.Now()

			// Export detailed statistics
			u.RLock()
			uncommittedCount := len(u.cacheUncommitted)
			committingCount := len(u.cacheCommitting)
			committedCount := len(u.cacheCommitted)

			// Metrics: watermark cache sizes
			v2.CdcWatermarkCacheGauge.WithLabelValues("uncommitted").Set(float64(uncommittedCount))
			v2.CdcWatermarkCacheGauge.WithLabelValues("committing").Set(float64(committingCount))
			v2.CdcWatermarkCacheGauge.WithLabelValues("committed").Set(float64(committedCount))

			// Metrics: watermark lag for each table
			// Default expected frequency: 200ms (typical CDC polling interval)
			// This is a simplified calculation - actual frequency-aware ratio would require task config
			// Baseline for lag ratio: 3 seconds (allows for batch processing delays and network latency)
			// This is more realistic than 0.4s (200ms * 2) which was too small for practical scenarios
			defaultExpectedLagSeconds := 3.0

			// Collect keys to check BEFORE releasing lock (to avoid iterating during query)
			cachedWatermarks := make(map[WatermarkKey]types.TS, len(u.cacheCommitted))
			for key, watermark := range u.cacheCommitted {
				if !watermark.IsEmpty() {
					cachedWatermarks[key] = watermark
				}
			}
			// A reader may record an error after evicting its checkpoint.
			// Snapshot immutable metadata pointers to preserve concurrent updates.
			cachedErrors := maps.Clone(u.errorMetadataCache)
			u.RUnlock()

			// Query database OUTSIDE of lock to avoid holding lock during slow query
			// This fixes the potential deadlock issue where RLock is held during DB query
			validWatermarks := make(map[string]bool)
			err := u.scanMetricWatermarks(ctx, false, func(key WatermarkKey, _ string) {
				validWatermarks[key.String()] = true
			})
			queryFailed := err != nil
			if queryFailed {
				logutil.Warn("cdc.watermark.query_valid_watermarks_failed", zap.Error(err))
			}

			// Process cached keys - update metrics for valid ones, cleanup orphans
			keysToRemove := make([]WatermarkKey, 0)
			for key, watermark := range cachedWatermarks {
				tableLabel := key.String()

				if !queryFailed && !validWatermarks[tableLabel] {
					// Watermark not in database (orphan)
					keysToRemove = append(keysToRemove, key)
					// Clean up metrics by deleting label values (avoids cardinality explosion)
					v2.CdcWatermarkLagSeconds.DeleteLabelValues(tableLabel)
					v2.CdcWatermarkLagRatio.DeleteLabelValues(tableLabel)
					v2.CdcTableLastActivityTimestamp.DeleteLabelValues(tableLabel)
					v2.CdcTableStuckGauge.DeleteLabelValues(tableLabel)

					deleteTableErrorMetrics(tableLabel)
					continue
				}

				// Update metrics for valid watermarks
				wmTime := watermark.ToTimestamp().ToStdTime()
				lagSeconds := time.Since(wmTime).Seconds()
				v2.CdcWatermarkLagSeconds.WithLabelValues(tableLabel).Set(lagSeconds)

				// Calculate lag ratio: actual lag / expected lag
				// Expected lag = 3 seconds (realistic baseline for batch processing)
				// Ratio < 2: normal, 2-5: warning, > 5: critical
				if defaultExpectedLagSeconds > 0 {
					lagRatio := lagSeconds / defaultExpectedLagSeconds
					v2.CdcWatermarkLagRatio.WithLabelValues(tableLabel).Set(lagRatio)
				}
			}

			if !queryFailed && len(cachedErrors) > 0 {
				for key := range cachedErrors {
					if validWatermarks[key.String()] {
						delete(cachedErrors, key)
					}
				}
			}
			if !queryFailed && (len(keysToRemove) > 0 || len(cachedErrors) > 0) {
				u.Lock()
				for key, metadata := range cachedErrors {
					if u.errorMetadataCache[key] != metadata {
						delete(cachedErrors, key)
						continue
					}
					delete(u.errorMetadataCache, key)
				}
				for _, key := range keysToRemove {
					if current, ok := u.cacheCommitted[key]; !ok || current != cachedWatermarks[key] {
						continue
					}
					delete(u.cacheCommitted, key)
					delete(u.cacheUncommitted, key)
					delete(u.cacheCommitting, key)

					// Clean up circuit breaker related caches
					// Always decrement gauge when circuit exists (fixes gauge leak for old circuits)
					if _, opened := u.commitCircuitOpen[key]; opened {
						v2.CdcWatermarkCircuitEventCounter.WithLabelValues("reset").Inc()
						v2.CdcWatermarkCircuitOpenGauge.Dec()
						delete(u.commitCircuitOpen, key)
					}
					delete(u.commitFailureCount, key)
				}
				u.Unlock()
				for key := range cachedErrors {
					deleteTableErrorMetrics(key.String())
				}
				logutil.Debug(
					"cdc.watermark.cleanup_orphan_cache",
					zap.Int("removed-errors", len(cachedErrors)),
					zap.Int("removed-count", len(keysToRemove)),
				)
			}

			logutil.Info(
				"cdc.watermark.stats",
				zap.Uint64("run-times", u.stats.runTimes.Load()),
				zap.Uint64("skip-times", u.stats.skipTimes.Load()),
				zap.Uint64("error-times", u.stats.errorTimes.Load()),
				zap.Int("uncommitted-watermarks", uncommittedCount),
				zap.Int("committing-watermarks", committingCount),
				zap.Int("committed-watermarks", committedCount),
				zap.Float64("skip-ratio", float64(u.stats.skipTimes.Load())/float64(u.stats.runTimes.Load())),
			)

			// Scan all tables with errors and update non-retryable error metrics
			// Pass validWatermarks to enable diff-based cleanup of stale metrics
			u.scanAndUpdateNonRetryableErrorMetrics(ctx, validWatermarks, queryFailed)
		}
		u.stats.runTimes.Add(1)
		job(ctx)
	}
}

func (u *CDCWatermarkUpdater) scheduleJob(job *UpdaterJob) (err error) {
	if job.barrier != nil {
		_, err = u.queue.EnqueueWithContext(job.barrier.ctx, job)
	} else {
		_, err = u.queue.Enqueue(job)
	}
	if err != nil {
		job.DoneWithErr(err)
	}
	return err
}

var watermarkErrorTypes = [...]string{"network", "commit", "table_relation", "sinker", "max_retry_exceeded", "unknown"}

func deleteTableErrorMetrics(label string) {
	for _, kind := range watermarkErrorTypes {
		v2.CdcTableNonRetryableErrorGauge.DeleteLabelValues(label, kind)
	}
}

// extractErrorType extracts error type from error message for metric labels
// This is a simplified version that extracts common error patterns
func extractErrorType(errMsg string) string {
	if errMsg == "" {
		return "none"
	}

	// Network/system errors
	if strings.Contains(errMsg, "connection") ||
		strings.Contains(errMsg, "timeout") ||
		strings.Contains(errMsg, "network") ||
		strings.Contains(errMsg, "unavailable") ||
		strings.Contains(errMsg, "rpc") ||
		strings.Contains(errMsg, "backend") {
		return "network"
	}

	// Commit errors
	if strings.Contains(errMsg, "commit") {
		return "commit"
	}

	// Table relation errors
	if strings.Contains(errMsg, "relation") ||
		strings.Contains(errMsg, "truncated") ||
		strings.Contains(errMsg, "table not found") ||
		strings.Contains(errMsg, "table") {
		return "table_relation"
	}

	// Sinker errors
	if strings.Contains(errMsg, "sinker") {
		return "sinker"
	}

	// Max retry exceeded
	if strings.Contains(errMsg, "max retry exceeded") {
		return "max_retry_exceeded"
	}

	// Default category
	return "unknown"
}

// scanAndUpdateNonRetryableErrorMetrics scans all tables with errors from database
// and updates non-retryable error metrics.
// Uses diff-based cleanup: compares current labels with previous run to delete stale metrics.
// Parameters:
//   - validWatermarks: map of valid table labels (from JOIN query), used to filter orphans
//   - queryFailed: if true, skip cleanup to avoid false removal
func (u *CDCWatermarkUpdater) scanAndUpdateNonRetryableErrorMetrics(
	ctx context.Context,
	validWatermarks map[string]bool,
	queryFailed bool,
) {
	// Track tables with non-retryable errors in THIS scan
	// Used for diff-based cleanup: (previous - current) labels get deleted
	currentErrorLabels := make(map[string]bool)
	nonRetryableCount := 0

	total := 0
	err := u.scanMetricWatermarks(ctx, true, func(key WatermarkKey, errMsg string) {
		total++
		if errMsg == "" {
			return
		}
		tableLabel := key.String()

		// Skip orphan tables (not in validWatermarks)
		// These will be cleaned up by the orphan cleanup in wrapCronJob
		if !queryFailed && !validWatermarks[tableLabel] {
			return
		}

		// Parse error metadata
		metadata := ParseErrorMetadata(errMsg)
		if metadata == nil {
			return
		}

		// Check if non-retryable (ShouldRetry returns false)
		if !ShouldRetry(metadata) {
			// Track this label as having non-retryable error
			currentErrorLabels[tableLabel] = true
			// Extract error type from message
			errorType := extractErrorType(metadata.Message)
			// Set metric to 1 (has non-retryable error)
			v2.CdcTableNonRetryableErrorGauge.WithLabelValues(tableLabel, errorType).Set(1)
			nonRetryableCount++
		}
		// Note: For retryable errors, we don't set metrics here.
		// The cleanup below handles labels that were previously non-retryable but now aren't.
	})
	if err != nil || queryFailed {
		// Earlier pages already published these gauges. A partial scan can
		// add cleanup candidates, but cannot prove a previous label is gone.
		maps.Copy(u.previousErrorLabels, currentErrorLabels)
	}
	if err != nil {
		logutil.Warn("cdc.watermark.scan_errors_failed", zap.Error(err))
		return
	}

	// Diff-based cleanup: Delete metrics for labels that were in previous but not in current
	// This handles:
	// 1. Error cleared (err_msg became empty) - label not in query results
	// 2. Error became retryable - label not in currentErrorLabels
	// 3. Task deleted (orphan) - label not in validWatermarks
	if !queryFailed {
		cleanedCount := 0
		for label := range u.previousErrorLabels {
			if !currentErrorLabels[label] {
				// This label no longer has non-retryable error
				// Delete all error type metrics for this label
				deleteTableErrorMetrics(label)
				cleanedCount++
			}
		}
		if cleanedCount > 0 {
			logutil.Debug(
				"cdc.watermark.cleanup_stale_error_metrics",
				zap.Int("cleaned-count", cleanedCount),
			)
		}
		// Update previous for next run
		u.previousErrorLabels = currentErrorLabels
	}

	// Update total count
	v2.CdcTableNonRetryableErrorTotalGauge.Set(float64(nonRetryableCount))

	logutil.Debug(
		"cdc.watermark.scan_errors_complete",
		zap.Int("total-tables-with-errors", total),
		zap.Int("non-retryable-count", nonRetryableCount),
		zap.Int("current-error-labels", len(currentErrorLabels)),
		zap.Int("previous-error-labels", len(u.previousErrorLabels)),
	)
}

// cronRun only schedules a barrier. The queue worker owns the transition
// into cacheCommitting, after preflight reads and inserts have succeeded,
// so enqueue and preflight failures cannot strand a batch or bypass a circuit.
func (u *CDCWatermarkUpdater) cronRun(ctx context.Context) {
	u.RLock()
	skip := len(u.cacheCommitting) == 0 && len(u.cacheUncommitted) == 0
	u.RUnlock()
	if skip {
		u.stats.skipTimes.Add(1)
		return
	}

	var err error
	defer func() {
		if err != nil {
			u.stats.errorTimes.Add(1)
			times := u.stats.errorTimes.Load()
			if times%u.opts.cronJobErrorSupressTimes == 0 {
				logutil.Error(
					"CDCWatermarkUpdater-Error",
					zap.Error(err),
					zap.Uint64("error-times", times),
				)
			}
		}
	}()

	// A periodic flush must not acknowledge a pause-time reset.
	err = u.forceFlush(ctx, nil)
}
