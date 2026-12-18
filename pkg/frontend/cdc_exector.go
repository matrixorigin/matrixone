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

package frontend

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp"
	"github.com/matrixorigin/matrixone/pkg/objectio"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"
)

var CDCExeutorAllocator *mpool.MPool

var (
	eventCDCExecutorRestartStarting = logutil.Event{Name: "frontend.cdc.executor.restart.starting", Message: "CDC executor restart is starting a replacement generation"}
	eventCDCExecutorRestartReady    = logutil.Event{Name: "frontend.cdc.executor.restart.ready", Message: "CDC executor replacement generation is running"}
	eventCDCExecutorRestartFailed   = logutil.Event{Name: "frontend.cdc.executor.restart.start-failed", Message: "CDC executor replacement generation failed to start"}
	eventCDCExecutorRestartClearErr = logutil.Event{Name: "frontend.cdc.executor.restart.clear-errors-failed", Message: "CDC executor could not clear table errors before restart"}
)

func init() {
	var err error
	mpool.DeleteMPool(CDCExeutorAllocator)
	if CDCExeutorAllocator, err = mpool.NewMPool("cdc_executor", 0, mpool.NoFixed); err != nil {
		panic(err)
	}
}

func CDCTaskExecutorFactory(
	logger *zap.Logger,
	sqlExecutorFactory func() ie.InternalExecutor,
	attachToTask func(context.Context, uint64, taskservice.ActiveRoutine) error,
	cnUUID string,
	ts taskservice.TaskService,
	fs fileservice.FileService,
	txnClient client.TxnClient,
	txnEngine engine.Engine,
) taskservice.TaskExecutor {
	return func(ctx context.Context, spec task.Task) error {
		claimed, ok := spec.(*task.DaemonTask)
		if !ok || claimed.Details == nil || claimed.ID == 0 || claimed.TaskRunner == "" || claimed.TaskStatus != task.TaskStatus_Running {
			return moerr.NewInternalError(ctx, "CDC executor requires a claimed daemon task")
		}
		details, ok := claimed.Details.Details.(*task.Details_CreateCdc)
		if !ok || details.CreateCdc == nil || len(details.CreateCdc.Accounts) == 0 || details.CreateCdc.Accounts[0] == nil || details.CreateCdc.TaskId != claimed.Metadata.ID || details.CreateCdc.Accounts[0].Id != uint64(claimed.AccountID) {
			return moerr.NewInternalError(ctx, "invalid claimed CDC task details")
		}

		exec := NewCDCTaskExecutor(
			logger,
			sqlExecutorFactory(),
			details.CreateCdc,
			cnUUID,
			fs,
			txnClient,
			txnEngine,
			CDCExeutorAllocator,
		)
		exec.taskService = ts
		exec.taskOwner = taskservice.CDCTaskOwner{
			DaemonID: claimed.ID,
			Runner:   claimed.TaskRunner,
			Key: taskservice.CDCTaskKey{
				AccountId: uint64(claimed.AccountID),
				TaskId:    claimed.Metadata.ID,
			},
		}
		exec.setActiveRoutine(cdc.NewCdcActiveRoutine())
		// Bind replacement generations to the task-runner lifecycle before
		// publishing the ActiveRoutine. Resume/Restart can then never detach a
		// replacement Start from runner/CN shutdown.
		exec.bindLifecycleContext(ctx)
		// Attach publishes the executor to taskservice cancellation. Enter a
		// cancelable state first so Cancel can always fence a Start that has not
		// entered the factory call below yet.
		if err := exec.stateMachine.Transition(TransitionStart); err != nil {
			exec.cancelLifecycleContext()
			return err
		}
		if err := attachToTask(ctx, spec.GetID(), exec); err != nil {
			exec.cancelLifecycleContext()
			return err
		}
		if err := exec.Start(ctx); err != nil {
			exec.cancelLifecycleContext()
			return err
		}
		return nil
	}
}

type CDCTaskExecutor struct {
	sync.Mutex

	logger      *zap.Logger
	ie          ie.InternalExecutor
	taskService taskservice.TaskService
	taskOwner   taskservice.CDCTaskOwner

	cnUUID      string
	cnTxnClient client.TxnClient
	cnEngine    engine.Engine
	fileService fileservice.FileService

	spec *task.CreateCdcDetails

	mp         *mpool.MPool
	packerPool *fileservice.Pool[*types.Packer]

	sinkUri          cdc.UriInfo
	tables           cdc.PatternTuples
	exclude          *regexp.Regexp
	startTs, endTs   types.TS
	noFull           bool
	additionalConfig map[string]interface{}
	// initialSnapshotLimiter prevents many tables from retaining large checkpoint
	// batches at the same time during the first full-sync round.
	initialSnapshotLimiter *semaphore.Weighted

	activeRoutineMu sync.RWMutex
	activeRoutine   *cdc.ActiveRoutine
	// watermarkUpdater update the watermark of the items that has been sunk to downstream
	watermarkUpdater *cdc.CDCWatermarkUpdater
	// runningReaders store the running execute pipelines, map key pattern: db.table
	runningReaders *sync.Map
	// Completion channels let a timed-out restart rejoin the same work without
	// leaving a goroutine waiting on a WaitGroup. Run can precede publication
	// in runningReaders; Close can outlive Run and removal from that map.
	readerRuns      sync.Map // cdc.ChangeReader -> chan struct{}
	readerShutdowns sync.Map // cdc.ChangeReader -> chan struct{}

	// stateMachine manages executor state transitions
	stateMachine *ExecutorStateMachine
	holdCh       chan int // initial factory Start and legacy callers without an attempt

	callbackMu                sync.RWMutex
	callbackGeneration        atomic.Uint64
	restartWaitMu             sync.Mutex
	restartWaiters            map[uint64]chan error
	restartCatalogState       map[uint64]string
	restartMu                 sync.Mutex
	restartCatalogMu          sync.Mutex
	restartCatalogPersistence *cdcRestartCatalogPersistence
	startAttemptMu            sync.Mutex
	activeStartAttempt        *cdcStartAttempt
	lifecycleMu               sync.RWMutex
	lifecycleCtx              context.Context
	lifecycleCancel           context.CancelFunc
	lifecycleRootStop         func() bool
	lifecycleTaskScheduler    taskservice.TaskExecutorTaskScheduler
	// pauseMu serializes admission and publication, never the drain itself.
	pauseMu         sync.Mutex
	pauseCleanup    *cdcTaskCleanup
	cancelCleanupMu sync.Mutex
	cancelCleanup   *cdcCancelCleanup
	// restartStartupTimeout is test-only when non-zero. Production keeps the
	// historical four-second admission bound.
	restartStartupTimeout time.Duration
	// restartStartupTimeoutSignal lets tests deterministically choose when the
	// replacement-startup wait times out. Production leaves it nil and uses
	// restartStartupTimeout through a real timer.
	restartStartupTimeoutSignal <-chan time.Time

	// start wrapper, for ut
	startFunc func(ctx context.Context) error
}

// cdcStartAttempt owns one invocation of Start. A replacement never begins
// until the prior attempt has exited, so the executor's legacy shared
// lifecycle fields (activeRoutine, runningReaders, and detector registration)
// cannot be cleaned up by an older generation after being reused.
type cdcStartAttempt struct {
	resume       bool
	generation   uint64
	holdCh       chan int
	cancel       context.CancelFunc
	done         chan struct{}
	doneOnce     sync.Once
	timeoutFence atomic.Uint64
	restartOwner atomic.Uint32
	ready        atomic.Bool
}

type cdcCancelCleanup struct {
	// Direct Cancel joins the stop request, not the old Start attempt:
	// its caller may itself be responsible for releasing that attempt.
	request cdcTaskCleanup
	cdcTaskCleanup
}

type cdcTaskCleanup struct {
	done chan struct{}
	err  error
}

const (
	cdcRestartOwnerPending uint32 = iota
	cdcRestartOwnerCompleted
	cdcRestartOwnerTimedOut
)

func (attempt *cdcStartAttempt) completeRestart() bool {
	return attempt.restartOwner.CompareAndSwap(
		cdcRestartOwnerPending,
		cdcRestartOwnerCompleted,
	)
}

func (attempt *cdcStartAttempt) timeoutRestart() bool {
	return attempt.restartOwner.CompareAndSwap(
		cdcRestartOwnerPending,
		cdcRestartOwnerTimedOut,
	)
}

// cdcRestartCatalogPersistence owns the bounded best-effort catalog write for
// one timed-out restart generation. Restart never waits for this write on its
// timeout return path. A later retry does wait for completion before admitting
// a new generation, preventing the old restarting -> failed CAS from racing the
// new generation's restarting -> running publication.
type cdcRestartCatalogPersistence struct {
	done chan struct{}
	err  error
}

type cdcStartAttemptContextKey struct{}

func newCDCStartAttempt(ctx context.Context, generation uint64) (context.Context, *cdcStartAttempt) {
	ctx, cancel := context.WithCancel(ctx)
	attempt := &cdcStartAttempt{
		generation: generation,
		holdCh:     make(chan int, 1),
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	return context.WithValue(ctx, cdcStartAttemptContextKey{}, attempt), attempt
}

// bindLifecycleContext captures only the cancellation lifetime of the
// task-runner context. Replacement attempts must inherit runner/CN shutdown,
// but must not inherit attempt-specific values such as a fresh-takeover
// restart admission marker.
func (exec *CDCTaskExecutor) bindLifecycleContext(rootCtx context.Context) {
	exec.lifecycleMu.Lock()
	defer exec.lifecycleMu.Unlock()
	if exec.lifecycleCtx != nil {
		return
	}
	if rootCtx == nil {
		rootCtx = context.Background()
	}
	exec.lifecycleCtx, exec.lifecycleCancel = context.WithCancel(context.Background())
	exec.lifecycleRootStop = context.AfterFunc(rootCtx, exec.lifecycleCancel)
	exec.lifecycleTaskScheduler = taskservice.TaskExecutorTaskSchedulerFromContext(rootCtx)
}

func (exec *CDCTaskExecutor) replacementStartContext() context.Context {
	exec.lifecycleMu.RLock()
	defer exec.lifecycleMu.RUnlock()
	if exec.lifecycleCtx == nil {
		// Direct unit construction predates lifecycle binding. Production binds
		// before ActiveRoutine publication, and Start binds as a safety net.
		return context.Background()
	}
	return exec.lifecycleCtx
}

func (exec *CDCTaskExecutor) cancelLifecycleContext() {
	exec.lifecycleMu.Lock()
	cancel := exec.lifecycleCancel
	stop := exec.lifecycleRootStop
	exec.lifecycleRootStop = nil
	exec.lifecycleMu.Unlock()
	if stop != nil {
		stop()
	}
	if cancel != nil {
		cancel()
	}
}

func (exec *CDCTaskExecutor) runLifecycleTask(
	name string,
	task func(),
) error {
	return exec.runLifecycleContextTask(name, func(context.Context) {
		task()
	})
}

func (exec *CDCTaskExecutor) runLifecycleContextTask(
	name string,
	task func(context.Context),
) error {
	exec.lifecycleMu.RLock()
	scheduler := exec.lifecycleTaskScheduler
	exec.lifecycleMu.RUnlock()
	if scheduler == nil {
		// Direct construction is retained for unit tests and legacy embedding.
		// Production TaskExecutors always capture the task-runner scheduler in
		// bindLifecycleContext.
		go task(exec.replacementStartContext())
		return nil
	}
	return scheduler(name, task)
}

func cdcStartAttemptFromContext(ctx context.Context) *cdcStartAttempt {
	attempt, _ := ctx.Value(cdcStartAttemptContextKey{}).(*cdcStartAttempt)
	return attempt
}

func (exec *CDCTaskExecutor) installStartAttempt(attempt *cdcStartAttempt) bool {
	exec.startAttemptMu.Lock()
	defer exec.startAttemptMu.Unlock()
	if exec.activeStartAttempt != nil {
		return false
	}
	exec.activeStartAttempt = attempt
	return true
}

// A previous Start may have exited on cancellation or failure without
// consuming its stop signal. Only the replacement owns holdCh after install.
// Both callers recheck the generation before starting the new routine.
func (exec *CDCTaskExecutor) installReplacementStartAttempt(attempt *cdcStartAttempt) bool {
	if !exec.installStartAttempt(attempt) {
		return false
	}
	select {
	case <-exec.holdCh:
	default:
	}
	return true
}

func (exec *CDCTaskExecutor) beginImplicitStartAttempt(ctx context.Context) (context.Context, *cdcStartAttempt, error) {
	ctx, attempt := newCDCStartAttempt(ctx, exec.callbackGeneration.Load())
	// Only the initial factory Start can be signalled before installation.
	// A replacement never inherits an unconsumed signal from a fenced startup.
	if attempt.generation == 0 && exec.holdCh != nil {
		attempt.holdCh = exec.holdCh
	}
	if !exec.installStartAttempt(attempt) {
		attempt.cancel()
		return nil, nil, moerr.NewInternalErrorNoCtx("CDC start already has an active generation")
	}
	return ctx, attempt, nil
}

func (exec *CDCTaskExecutor) releaseStart(attempt *cdcStartAttempt) {
	ch := exec.holdCh
	if attempt != nil {
		ch = attempt.holdCh
	}
	select {
	case ch <- 1:
	default:
	}
}

func (exec *CDCTaskExecutor) activeStart() *cdcStartAttempt {
	exec.startAttemptMu.Lock()
	defer exec.startAttemptMu.Unlock()
	return exec.activeStartAttempt
}

func (exec *CDCTaskExecutor) isActiveStartAttempt(attempt *cdcStartAttempt) bool {
	if attempt == nil {
		return false
	}
	exec.startAttemptMu.Lock()
	defer exec.startAttemptMu.Unlock()
	return exec.activeStartAttempt == attempt
}

func (exec *CDCTaskExecutor) finishStartAttempt(attempt *cdcStartAttempt) {
	if attempt == nil {
		return
	}
	exec.startAttemptMu.Lock()
	if exec.activeStartAttempt == attempt {
		exec.activeStartAttempt = nil
	}
	exec.startAttemptMu.Unlock()
	// Clear the active owner before waking a replacement waiter. Otherwise a
	// waiter can observe done, race installStartAttempt, and falsely conclude
	// that the completed attempt is still active.
	// Cancel also detaches this child from the long-lived lifecycle context.
	// Without it, every completed Resume/Restart generation remains retained
	// by that parent until the whole executor shuts down.
	attempt.cancel()
	attempt.doneOnce.Do(func() { close(attempt.done) })
}

func (exec *CDCTaskExecutor) isCurrentStartAttempt(attempt *cdcStartAttempt) bool {
	if attempt == nil || !exec.isCurrentCallbackGeneration(attempt.generation) {
		return false
	}
	exec.startAttemptMu.Lock()
	defer exec.startAttemptMu.Unlock()
	return exec.activeStartAttempt == attempt
}

func (exec *CDCTaskExecutor) restartTimeout() time.Duration {
	if exec.restartStartupTimeout > 0 {
		return exec.restartStartupTimeout
	}
	return 4 * time.Second
}

func waitForCDCCompletion[T any](
	ctx context.Context,
	completion <-chan T,
	timeout <-chan time.Time,
) (T, error) {
	var waitErr error
	select {
	case result := <-completion:
		return result, nil
	case <-ctx.Done():
		waitErr = moerr.AttachCause(ctx, ctx.Err())
	case <-timeout:
		waitErr = context.DeadlineExceeded
	}
	// A completion that is already available remains authoritative when it
	// races the deadline or cancellation.
	select {
	case result := <-completion:
		return result, nil
	default:
		var zero T
		return zero, waitErr
	}
}

// lockCDCCallbacks waits for in-flight callbacks without letting restart
// outlive its admission deadline or runner shutdown.
func lockCDCCallbacks(ctx context.Context, mu *sync.RWMutex) error {
	if mu.TryLock() {
		return nil
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return moerr.AttachCause(ctx, ctx.Err())
		case <-ticker.C:
			if mu.TryLock() {
				return nil
			}
		}
	}
}

func (exec *CDCTaskExecutor) setActiveRoutine(routine *cdc.ActiveRoutine) {
	exec.activeRoutineMu.Lock()
	exec.activeRoutine = routine
	exec.activeRoutineMu.Unlock()
}

func (exec *CDCTaskExecutor) currentActiveRoutine() *cdc.ActiveRoutine {
	exec.activeRoutineMu.RLock()
	defer exec.activeRoutineMu.RUnlock()
	return exec.activeRoutine
}

func (exec *CDCTaskExecutor) closeActiveRoutinePause() {
	if routine := exec.currentActiveRoutine(); routine != nil {
		routine.ClosePause()
	}
}

func (exec *CDCTaskExecutor) closeActiveRoutineCancel() {
	if routine := exec.currentActiveRoutine(); routine != nil {
		routine.CloseCancel()
	}
}

func (exec *CDCTaskExecutor) beginRestartWaiter(generation uint64, catalogState string) chan error {
	exec.restartWaitMu.Lock()
	defer exec.restartWaitMu.Unlock()
	if exec.restartWaiters == nil {
		exec.restartWaiters = make(map[uint64]chan error)
	}
	if exec.restartCatalogState == nil {
		exec.restartCatalogState = make(map[uint64]string)
	}
	ready := make(chan error, 1)
	exec.restartWaiters[generation] = ready
	exec.restartCatalogState[generation] = catalogState
	return ready
}

func (exec *CDCTaskExecutor) finishRestartWaiter(generation uint64, err error) bool {
	exec.restartWaitMu.Lock()
	defer exec.restartWaitMu.Unlock()
	ready := exec.restartWaiters[generation]
	if ready == nil {
		return false
	}
	select {
	case ready <- err:
	default:
	}
	return true
}

func (exec *CDCTaskExecutor) removeRestartWaiter(generation uint64) {
	exec.restartWaitMu.Lock()
	defer exec.restartWaitMu.Unlock()
	delete(exec.restartWaiters, generation)
	delete(exec.restartCatalogState, generation)
}

func (exec *CDCTaskExecutor) restartCatalogStateForGeneration(generation uint64) (string, bool) {
	exec.restartWaitMu.Lock()
	defer exec.restartWaitMu.Unlock()
	if state := exec.restartCatalogState[generation]; state != "" {
		return state, true
	}
	return "", false
}

// publishStartupCatalogTransition moves the durable catalog admission to
// running. The caller must still claim the attempt's in-memory completion
// token before publishing readiness: timeout and completion race on that token,
// rather than on channel scheduling.
func (exec *CDCTaskExecutor) publishStartupCatalogTransition(
	ctx context.Context,
	generation uint64,
	restartAdmission bool,
) (required bool, updateErr error) {
	_, localRestart := exec.restartCatalogStateForGeneration(generation)
	required = localRestart || restartAdmission
	expectedDaemon, from := task.TaskStatus_Running, cdc.CDCState_Running
	if localRestart {
		expectedDaemon = task.TaskStatus_RestartRequested
	}
	if required {
		from = cdc.CDCState_Restarting
	}
	updateErr = exec.publishStartupState(ctx, expectedDaemon, expectedDaemon, from, cdc.CDCState_Running, "")
	return required, updateErr
}

func (exec *CDCTaskExecutor) restartFields(fields ...zap.Field) []zap.Field {
	out := logutil.StringFingerprintFields("task-id", exec.spec.TaskId)
	out = append(out, logutil.StringFingerprintFields("task-name", exec.spec.TaskName)...)
	return append(out, fields...)
}

func NewCDCTaskExecutor(
	logger *zap.Logger,
	ie ie.InternalExecutor,
	spec *task.CreateCdcDetails,
	cnUUID string,
	fileService fileservice.FileService,
	cnTxnClient client.TxnClient,
	cnEngine engine.Engine,
	cdcMp *mpool.MPool,
) *CDCTaskExecutor {
	task := &CDCTaskExecutor{
		logger:      logger,
		ie:          ie,
		spec:        spec,
		cnUUID:      cnUUID,
		fileService: fileService,
		cnTxnClient: cnTxnClient,
		cnEngine:    cnEngine,
		mp:          cdcMp,
		packerPool: fileservice.NewPool(
			128,
			func() *types.Packer {
				return types.NewPacker()
			},
			func(packer *types.Packer) {
				packer.Reset()
			},
			func(packer *types.Packer) {
				packer.Close()
			},
		),
		runningReaders: &sync.Map{},
		stateMachine:   NewExecutorStateMachine(), // Initialize state machine
		holdCh:         make(chan int, 1),         // Initialize holdCh to prevent race condition
		initialSnapshotLimiter: semaphore.NewWeighted(
			cdc.CDCDefaultInitialSnapshotConcurrency,
		),
	}
	task.startFunc = task.Start
	return task
}

func (exec *CDCTaskExecutor) Start(rootCtx context.Context) (err error) {
	// Factory binding closes the attach-before-start publication window.
	// Retain this fallback for direct callers and tests.
	exec.bindLifecycleContext(rootCtx)
	attempt := cdcStartAttemptFromContext(rootCtx)
	if attempt == nil {
		rootCtx, attempt, err = exec.beginImplicitStartAttempt(rootCtx)
		if err != nil {
			return err
		}
	} else if !exec.isActiveStartAttempt(attempt) {
		if !exec.installStartAttempt(attempt) {
			attempt.cancel()
			return moerr.NewInternalErrorNoCtx("CDC start already has an active generation")
		}
	}
	// Keep the attempt installed until all cleanup below has completed. A
	// replacement is admitted only after done is closed, which makes the
	// resource cleanup below generation-owned rather than best-effort.
	defer exec.finishStartAttempt(attempt)
	if !exec.isCurrentStartAttempt(attempt) {
		return moerr.NewInternalErrorNoCtx("CDC start was superseded by a newer lifecycle generation")
	}
	state := exec.stateMachine.State()
	if state == StateCancelling || state == StateCancelled {
		return moerr.NewInternalErrorNoCtx("CDC start was canceled before execution")
	}

	taskId := exec.spec.TaskId
	taskName := exec.spec.TaskName
	cnUUID := exec.cnUUID
	accountId := uint32(exec.spec.Accounts[0].GetId())
	restartGeneration := attempt.generation
	restartAdmission := taskservice.IsRestartAdmission(rootCtx)
	terminalAdmission := false
	detector := cdc.GetTableDetector(cnUUID)
	var (
		registered      bool
		enteredStarting = exec.stateMachine.State() == StateStarting
	)

	defer func() {
		if err != nil {
			if registered {
				detector.UnRegister(taskId)
			}

			// A timed-out generation may finish later. It still owns the
			// detector/routine until this defer returns, but it no longer owns
			// lifecycle state, metrics, catalog state, or a restart waiter.
			// Never let that late completion overwrite its replacement.
			ownsLifecycle := enteredStarting && exec.isCurrentStartAttempt(attempt)
			if ownsLifecycle {
				if setFailErr := exec.stateMachine.SetFailed(err.Error()); setFailErr != nil {
					logutil.Warn(
						"cdc.frontend.task.set_state_failed",
						zap.String("target-state", StateFailed.String()),
						zap.Error(setFailErr),
					)
				}

				// Metrics: task failed
				v2.CdcTaskErrorCounter.WithLabelValues("start_failed", "false").Inc()
			}

			// Start retains exclusive ownership of these resources until its
			// attempt finishes. Close them even when the generation has been
			// fenced so a timed-out startup cannot leak workers.
			exec.closeActiveRoutinePause()
			exec.closeActiveRoutineCancel()

			if ownsLifecycle {
				catalogState, hasRestartCatalogState := exec.restartCatalogStateForGeneration(restartGeneration)
				restartFailed := false
				if attempt.completeRestart() {
					restartFailed = exec.finishRestartWaiter(restartGeneration, err)
				}
				var updateErrMsgErr error
				if !terminalAdmission {
					updateErrMsgErr = exec.reportStartupFailure(rootCtx, err, catalogState, hasRestartCatalogState, restartAdmission)
				}
				if restartFailed || restartAdmission {
					eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
						fields := append([]zap.Field{
							zap.String("state", exec.stateMachine.State().String()),
						}, logutil.ErrorFingerprintFields("error", err)...)
						if updateErrMsgErr != nil {
							fields = append(
								fields,
								logutil.ErrorFingerprintFields(
									"catalog-update-error",
									updateErrMsgErr,
								)...,
							)
						}
						return exec.restartFields(fields...)
					})
				} else {
					logutil.Error(
						"cdc.frontend.task.start_failed",
						zap.String("task-id", taskId),
						zap.String("task-name", taskName),
						zap.String("state", exec.stateMachine.State().String()),
						zap.Error(err),
						zap.NamedError("update-err-msg-err", updateErrMsgErr),
					)
				}
			}
		}
	}()

	var admittedRestart bool
	admittedRestart, terminalAdmission, err = exec.admitStart(rootCtx, restartGeneration, restartAdmission)
	if err != nil {
		return err
	}
	restartAdmission = admittedRestart
	if detector.IsTaskRegistered(taskId) {
		return moerr.NewInternalErrorf(rootCtx, "task %s is already running", taskId)
	}

	ctx := defines.AttachAccountId(rootCtx, accountId)

	// get cdc task definition
	if err = exec.retrieveCdcTask(ctx); err != nil {
		return err
	}

	dbs := make([]string, 0, len(exec.tables.Pts))
	tables := make([]string, 0, len(exec.tables.Pts))
	for _, pt := range exec.tables.Pts {
		dbs = append(dbs, pt.Source.Database)
		tables = append(tables, pt.Source.Table)
	}

	// Direct Start callers may still have readers from a previous run. Join
	// the same shutdowns as Restart instead of independently closing them.
	if exec.runningReaders == nil {
		exec.runningReaders = &sync.Map{}
	}
	if err = exec.drainReaders(rootCtx); err != nil {
		return err
	}

	// start watermarkUpdater
	exec.pauseMu.Lock()
	if !exec.isCurrentCallbackGeneration(restartGeneration) {
		exec.pauseMu.Unlock()
		return moerr.NewInternalErrorNoCtx("CDC startup superseded before detector registration")
	}
	exec.watermarkUpdater = cdc.GetCDCWatermarkUpdater(exec.cnUUID, exec.ie)
	exec.pauseMu.Unlock()

	// register to table scanner
	callbackGeneration := restartGeneration
	if !detector.RegisterIfAbsent(taskId, accountId, dbs, tables, func(tbls map[uint32]cdc.TblMap) error {
		if !exec.isCurrentCallbackGeneration(callbackGeneration) {
			return nil
		}
		if !attempt.ready.Load() {
			return moerr.NewInternalErrorNoCtx("CDC startup admission is pending")
		}
		return exec.handleNewTablesForGeneration(callbackGeneration, tbls)
	}) {
		logutil.Warn(
			"cdc.frontend.task.duplicate_registration_detected",
			zap.String("task-id", taskId),
			zap.String("task-name", taskName),
			zap.String("cn-uuid", cnUUID),
			zap.Uint32("account-id", accountId),
			zap.String("reason", "RegisterIfAbsent rejected duplicate task"),
		)
		return moerr.NewInternalErrorf(ctx, "task %s is already running", taskId)
	}
	registered = true

	// Transition to Starting state (skip if already Starting, e.g., from Resume)
	if exec.stateMachine.State() != StateStarting {
		if err = exec.stateMachine.Transition(TransitionStart); err != nil {
			detector.UnRegister(taskId)
			registered = false
			return moerr.NewInternalErrorf(ctx, "cannot start: %v", err)
		}
	}
	enteredStarting = true

	logutil.Info(
		"cdc.frontend.task.start",
		zap.String("task-id", taskId),
		zap.String("task-name", taskName),
		zap.String("cn-uuid", cnUUID),
		zap.Uint32("account-id", accountId),
		zap.String("state", exec.stateMachine.State().String()),
	)

	// A restart waiter may have timed out while this Start was still doing its
	// admission work. Its generation is then invalidated, so it must not publish
	// a late Running state into a newer restart attempt.
	if !exec.isCurrentStartAttempt(attempt) {
		return moerr.NewInternalErrorNoCtx("CDC start was superseded by a newer lifecycle generation")
	}

	// Transition to Running state
	if err = exec.stateMachine.Transition(TransitionStartSuccess); err != nil {
		return moerr.NewInternalErrorf(ctx, "cannot transition to running: %v", err)
	}

	requiredRestartTransition, publishErr :=
		exec.publishStartupCatalogTransition(
			ctx,
			restartGeneration,
			restartAdmission,
		)
	if publishErr != nil {
		return publishErr
	}

	// A timeout and catalog publication can cross while ExecWithStatus is in
	// flight. The attempt token is the in-memory linearization point: only one
	// side may claim the result. If timeout won, repair a catalog write that
	// committed late and enter normal error cleanup without publishing metrics
	// or leaving the detector registered.
	if !exec.isCurrentStartAttempt(attempt) ||
		(requiredRestartTransition && !attempt.completeRestart()) {
		if requiredRestartTransition {
			exec.reconcileTimedOutStartupPublication(attempt)
		}
		return moerr.NewInternalErrorNoCtx("CDC start was superseded by a newer lifecycle generation")
	}

	_, localRestart := exec.restartCatalogStateForGeneration(restartGeneration)
	if !localRestart {
		attempt.ready.Store(true)
	}
	restartReady := false
	if requiredRestartTransition {
		restartReady = exec.finishRestartWaiter(restartGeneration, nil)
	}

	// Metrics and readiness follow the guarded catalog transition. An in-process
	// restart enables callbacks only after taskservice completes its daemon CAS.
	exec.stateMachine.publishRunningMetrics()

	if restartReady {
		eventCDCExecutorRestartReady.InfoLazy(func() []zap.Field {
			return exec.restartFields(zap.String("state", exec.stateMachine.State().String()))
		})
	} else {
		logutil.Info(
			"cdc.frontend.task.start_success",
			zap.String("task-id", taskId),
			zap.String("task-name", taskName),
			zap.String("state", exec.stateMachine.State().String()),
		)
	}

	attempt.waitForRelease(ctx)
	return
}

func (attempt *cdcStartAttempt) waitForRelease(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-attempt.holdCh:
	}
}

// Resume cdc task from last recorded watermark
func (exec *CDCTaskExecutor) Resume() error {
	exec.callbackMu.Lock()
	defer exec.callbackMu.Unlock()

	// Publish Starting and its generation together. Otherwise a Pause between
	// the transition and Add could fence the wrong generation.
	exec.pauseMu.Lock()
	if err := exec.stateMachine.Transition(TransitionResume); err != nil {
		exec.pauseMu.Unlock()
		return moerr.NewInternalErrorf(context.Background(), "cannot resume: %v", err)
	}
	generation := exec.callbackGeneration.Add(1)
	if exec.watermarkUpdater != nil {
		exec.watermarkUpdater.UnmarkTaskPaused(exec.spec.TaskId)
	}
	exec.pauseMu.Unlock()

	// Log watermark states before resume
	exec.logCurrentWatermarks("before_resume")

	logutil.Info(
		"cdc.frontend.task.resume_start",
		zap.String("task-id", exec.spec.TaskId),
		zap.String("task-name", exec.spec.TaskName),
		zap.String("state", exec.stateMachine.State().String()),
	)
	resumeScheduled := false
	defer func() {
		if !resumeScheduled {
			return
		}
		// Metrics: task resumed
		v2.CdcTaskStateChangeCounter.WithLabelValues("paused", "starting").Inc()

		logutil.Info(
			"cdc.frontend.task.resume_success",
			zap.String("task-id", exec.spec.TaskId),
			zap.String("task-name", exec.spec.TaskName),
			zap.String("state", exec.stateMachine.State().String()),
		)
	}()

	// An ordinary resume is not confirmation of a disputed snapshot commit.
	ctx := defines.AttachAccountId(context.Background(), uint32(exec.spec.Accounts[0].GetId()))
	if err := exec.clearTableErrors(ctx, false); err != nil {
		logutil.Warn(
			"cdc.frontend.task.resume_clear_errors_failed",
			zap.String("task-id", exec.spec.TaskId),
			zap.Error(err),
		)
		// Don't fail Resume if clearing errors fails - continue anyway
	}

	if err := exec.runLifecycleTask("cdc-resume-replacement", func() {
		// Pause releases Start through holdCh, but its goroutine can still be
		// unwinding while Resume returns. Preserve the same resource-ownership
		// rule as Restart: do not replace activeRoutine until that Start exits.
		lifecycleCtx := exec.replacementStartContext()
		if previous := exec.activeStart(); previous != nil {
			select {
			case <-previous.done:
			case <-lifecycleCtx.Done():
				return
			}
		}
		if !exec.isCurrentCallbackGeneration(generation) {
			return
		}

		startCtx, attempt := newCDCStartAttempt(lifecycleCtx, generation)
		attempt.resume = true
		if !exec.installReplacementStartAttempt(attempt) {
			// A concurrent lifecycle operation owns the newer generation. Its
			// own result is authoritative; this stale resume must stay silent.
			attempt.cancel()
			return
		}
		defer exec.finishStartAttempt(attempt)

		if !exec.isCurrentCallbackGeneration(generation) {
			return
		}
		exec.setActiveRoutine(cdc.NewCdcActiveRoutine())
		if !exec.isCurrentCallbackGeneration(generation) {
			exec.closeActiveRoutineCancel()
			return
		}
		if err := exec.startFunc(startCtx); err != nil {
			logutil.Error(
				"cdc.frontend.task.resume_start_failed",
				zap.String("task-id", exec.spec.TaskId),
				zap.String("task-name", exec.spec.TaskName),
				zap.String("state", exec.stateMachine.State().String()),
				zap.Error(err),
			)
		} else {
			// Log watermark states after resume completed
			exec.logCurrentWatermarks("after_resume")
		}
	}); err != nil {
		return moerr.NewInternalErrorf(context.Background(), "cannot schedule CDC resume replacement: %v", err)
	}
	resumeScheduled = true
	return nil
}

// Restart cdc task from init watermark
func (exec *CDCTaskExecutor) Restart() error {
	// A restart generation spans the in-memory transition, Start ownership,
	// and timeout catalog publication. Serializing the full operation closes
	// the entry-time TOCTOU window where a concurrent retry could pass the
	// persistence check before the older generation installs its pending
	// restarting -> failed write. Fail fast instead of waiting on the mutex:
	// every Restart caller must retain a bounded response time.
	if !exec.restartMu.TryLock() {
		return moerr.NewInternalErrorNoCtx("CDC restart is already in progress")
	}
	defer exec.restartMu.Unlock()

	restartCtx, cancelRestart := context.WithTimeoutCause(exec.replacementStartContext(), exec.restartTimeout(), moerr.CauseRestartTaskHandle)
	defer cancelRestart()
	if _, waitErr := exec.waitForRestartCatalogPersistence(restartCtx); waitErr != nil {
		if errors.Is(waitErr, context.Canceled) {
			return waitErr
		}
		return errors.Join(moerr.NewInternalErrorNoCtx("CDC restart timed out waiting for the previous timeout record"), waitErr)
	}

	// A timed-out Pause can still own the readers or need another flush.
	// Join or retry it before taking callbackMu, which the drain also needs.
	if err := exec.waitPause(restartCtx, true); err != nil {
		return err
	}
	if err := lockCDCCallbacks(restartCtx, &exec.callbackMu); err != nil {
		return err
	}
	if err := restartCtx.Err(); err != nil {
		exec.callbackMu.Unlock()
		return moerr.AttachCause(restartCtx, err)
	}

	exec.pauseMu.Lock()
	stateBeforeRestart := exec.stateMachine.State()
	shouldStopOldExecution := stateBeforeRestart == StateRunning || stateBeforeRestart == StateStarting
	shouldClearTableErrors := stateBeforeRestart == StateFailed || stateBeforeRestart == StatePaused

	// Transition to Restarting state
	if err := exec.stateMachine.Transition(TransitionRestart); err != nil {
		exec.pauseMu.Unlock()
		exec.callbackMu.Unlock()
		return moerr.NewInternalErrorf(context.Background(), "cannot restart: %v", err)
	}
	recordLeavingFailedTransition(stateBeforeRestart, StateRestarting)
	generation := exec.callbackGeneration.Add(1)
	exec.pauseMu.Unlock()
	// Complete the lifecycle/generation critical section before performing
	// potentially slow cleanup or waiting for the replacement. Existing table
	// detector callbacks captured the previous generation and will reject
	// themselves after this fence.
	if err := exec.stateMachine.Transition(TransitionRestartBegin); err != nil {
		exec.callbackMu.Unlock()
		return moerr.NewInternalErrorf(context.Background(), "cannot begin restart: %v", err)
	}
	// The catalog restart request has already installed this durable admission
	// marker. Requiring it at ready/failure publication prevents a concurrent
	// PAUSE that reaches paused from being changed back to running.
	ready := exec.beginRestartWaiter(generation, cdc.CDCState_Restarting)
	// Signal only this generation's readers. Never join under callbackMu;
	// Pause and Cancel may supersede us while the drain is outstanding.
	exec.closeReaders()
	exec.callbackMu.Unlock()
	defer exec.removeRestartWaiter(generation)

	// A Start owns mutable executor resources until it exits. Do not publish a
	// replacement while a previous Start can still run its deferred cleanup.
	// This is intentionally stronger than a generation check: generation fences
	// publication, while this drain fence protects ownership of the legacy
	// shared fields themselves.
	if oldAttempt := exec.activeStart(); oldAttempt != nil {
		oldAttempt.cancel()
		cdc.GetTableDetector(exec.cnUUID).UnRegister(exec.spec.TaskId)
		exec.closeActiveRoutineCancel()
		exec.releaseStart(oldAttempt)

		if _, waitErr := waitForCDCCompletion(restartCtx, oldAttempt.done, nil); waitErr != nil {
			return exec.failRestartDrain(generation, "previous start to exit", waitErr)
		}
	} else if shouldStopOldExecution {
		// Some callers created the old run before start-attempt ownership was
		// introduced. Preserve its cleanup contract while the rollout has both
		// forms in flight.
		cdc.GetTableDetector(exec.cnUUID).UnRegister(exec.spec.TaskId)
		exec.closeActiveRoutineCancel()
		exec.releaseStart(nil)
	}

	// The first restart request normally changed the catalog to restarting
	// before reaching this executor. A retry after a timeout starts from the
	// failed state we recorded above, so reopen that exact state explicitly.
	if stateBeforeRestart == StateFailed {
		if err := exec.admitRestartCatalogState(restartCtx); err != nil {
			_ = exec.stateMachine.SetFailed(err.Error())
			return moerr.AttachCause(restartCtx, err)
		}
	}

	// A failed detector callback releases Start before its readers finish.
	// Their cleanup can still persist table errors. Join outside callbackMu
	// and before unpausing the updater or clearing those errors.
	if err := exec.waitReaders(restartCtx); err != nil {
		return exec.failRestartDrain(generation, "previous readers to exit", err)
	}
	if !exec.isCurrentCallbackGeneration(generation) {
		return moerr.NewInternalErrorNoCtx("CDC restart was superseded during reader drain")
	}

	// FIX: Unmark task as paused to allow watermark updates after restart
	// Without this, if task was paused before restart, it would remain in pausedTasks
	// and all watermark updates would be blocked, causing CDC to stop working
	if exec.watermarkUpdater != nil {
		exec.watermarkUpdater.UnmarkTaskPaused(exec.spec.TaskId)
	}

	if shouldClearTableErrors {
		ctx := defines.AttachAccountId(restartCtx, uint32(exec.spec.Accounts[0].GetId()))
		if err := exec.clearTableErrors(ctx, true); err != nil {
			eventCDCExecutorRestartClearErr.WarnLazy(func() []zap.Field {
				return exec.restartFields(logutil.ErrorFingerprintFields("error", err)...)
			})
			// Don't fail Restart if clearing errors fails - continue anyway
		}
	}
	if err := restartCtx.Err(); err != nil {
		_ = exec.stateMachine.SetFailed(err.Error())
		return moerr.AttachCause(restartCtx, err)
	}

	eventCDCExecutorRestartStarting.InfoLazy(func() []zap.Field {
		return exec.restartFields(zap.String("state", exec.stateMachine.State().String()))
	})

	startCtx, attempt := newCDCStartAttempt(exec.replacementStartContext(), generation)
	if !exec.installReplacementStartAttempt(attempt) {
		attempt.cancel()
		return moerr.NewInternalErrorNoCtx("CDC restart found an active startup after drain")
	}
	if !exec.isCurrentCallbackGeneration(generation) {
		exec.finishStartAttempt(attempt)
		return moerr.NewInternalErrorNoCtx("CDC restart was superseded by a newer lifecycle generation")
	}

	exec.setActiveRoutine(cdc.NewCdcActiveRoutine())
	if err := exec.runLifecycleTask("cdc-restart-replacement", func() {
		defer exec.finishStartAttempt(attempt)
		if err := exec.startFunc(startCtx); err != nil {
			exec.refineRestartTimeoutCause(attempt, err)
			if attempt.completeRestart() && exec.finishRestartWaiter(generation, err) {
				eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
					return exec.restartFields(append([]zap.Field{
						zap.String("state", exec.stateMachine.State().String()),
					}, logutil.ErrorFingerprintFields("error", err)...)...)
				})
			}
			return
		}
		if attempt.completeRestart() {
			exec.finishRestartWaiter(generation, nil)
		}
	}); err != nil {
		exec.finishStartAttempt(attempt)
		return moerr.NewInternalErrorf(context.Background(), "cannot schedule CDC restart replacement: %v", err)
	}

	err, waitErr := waitForCDCCompletion(restartCtx, ready, exec.restartStartupTimeoutSignal)
	if waitErr == nil {
		return err
	}
	startupErr := waitErr
	if !errors.Is(waitErr, context.Canceled) {
		startupErr = errors.Join(moerr.NewInternalErrorNoCtx("CDC restart startup timed out"), waitErr)
	}
	// Completion and timeout race on the attempt token, not on which select arm
	// happened to run first. If startup already claimed completion, its buffered
	// result is authoritative even when the timer became ready concurrently.
	if !attempt.timeoutRestart() {
		return <-ready
	}
	attempt.cancel()
	exec.closeActiveRoutineCancel()
	exec.releaseStart(attempt)
	// Fence the late Start before it can publish Running. The active attempt
	// remains installed until its goroutine exits, so the next restart will
	// drain it instead of reusing its resources.
	// Publish the expected timeout fence before incrementing, so a start
	// goroutine that races this path can emit late-error evidence only after
	// the fence is visible and still current.
	attempt.timeoutFence.Store(generation + 1)
	if exec.callbackGeneration.Add(1) != generation+1 {
		attempt.timeoutFence.Store(0)
	}
	_ = exec.stateMachine.SetFailed(startupErr.Error())
	if !errors.Is(startupErr, context.Canceled) {
		exec.recordRestartTimeoutAsync(attempt, startupErr)
	}
	return startupErr
}

// No replacement has been launched. Keep the previous cleanup owned and
// make this restart retryable, unless Pause or Cancel already superseded it.
func (exec *CDCTaskExecutor) failRestartDrain(generation uint64, waitingFor string, err error) error {
	if !errors.Is(err, context.Canceled) {
		err = errors.Join(moerr.NewInternalErrorNoCtx("CDC restart startup timed out while waiting for "+waitingFor), err)
	}
	if exec.callbackGeneration.CompareAndSwap(generation, generation+1) &&
		exec.stateMachine.SetFailed(err.Error()) == nil && !errors.Is(err, context.Canceled) {
		exec.recordRestartTimeoutAsync(nil, err)
	}
	return err
}

// Pause bounds the caller, not the lifetime of a reader. The task runner
// retries PauseRequested; retries join the same drain even after a timeout.
func (exec *CDCTaskExecutor) Pause() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return exec.pause(ctx)
}

func (exec *CDCTaskExecutor) pause(ctx context.Context) error {
	return exec.waitPause(ctx, false)
}

func (exec *CDCTaskExecutor) waitPause(ctx context.Context, pendingOnly bool) error {
	exec.pauseMu.Lock()
	state := exec.stateMachine.State()
	if state == StatePaused || (pendingOnly && state != StatePausing) {
		exec.pauseMu.Unlock()
		return nil
	}
	if state != StatePausing {
		if err := exec.stateMachine.Transition(TransitionPause); err != nil {
			exec.pauseMu.Unlock()
			return moerr.NewInternalErrorf(ctx, "cannot pause: %v", err)
		}
		v2.CdcTaskStateChangeCounter.WithLabelValues(cdcTaskMetricStateLabel(state), "pausing").Inc()
		// A Resume goroutine may still be waiting for the previous Start to
		// unwind. Fence it before pause completion so it cannot revive the task
		// after this pause wins the lifecycle transition.
		exec.callbackGeneration.Add(1)
		if exec.watermarkUpdater != nil {
			exec.watermarkUpdater.MarkTaskPausing(exec.spec.TaskId)
		}
	}
	cleanup := exec.pauseCleanup
	if cleanup == nil {
		cleanup = &cdcTaskCleanup{done: make(chan struct{})}
		if err := exec.runLifecycleTask("cdc-pause-cleanup", func() {
			exec.runPauseCleanup(cleanup)
		}); err != nil {
			exec.pauseMu.Unlock()
			return err
		}
		exec.pauseCleanup = cleanup
	}
	exec.pauseMu.Unlock()

	if _, err := waitForCDCCompletion(ctx, cleanup.done, nil); err != nil {
		logutil.Warn("cdc.frontend.task.pause_cleanup_pending",
			zap.String("task-id", exec.spec.TaskId), zap.Error(err))
		return errors.Join(moerr.NewInternalErrorNoCtx("waiting for CDC pause cleanup"), err)
	}
	return cleanup.err
}

// The worker publishes one result for all waiters, even if none remain.
func (exec *CDCTaskExecutor) runPauseCleanup(cleanup *cdcTaskCleanup) {
	cleanup.err = exec.drainForPause()
	exec.pauseMu.Lock()
	defer exec.pauseMu.Unlock()
	defer close(cleanup.done)
	if exec.pauseCleanup != cleanup || !exec.stateMachine.IsState(StatePausing) {
		cleanup.err = moerr.NewInternalErrorNoCtx("CDC pause superseded")
		return
	}
	exec.pauseCleanup = nil
	if cleanup.err != nil {
		return // Leave Pausing retryable without releasing Start.
	}
	// Release Start exactly once, before a replacement can be admitted.
	exec.releaseStart(exec.activeStart())
	if err := exec.stateMachine.Transition(TransitionPauseComplete); err != nil {
		cleanup.err = moerr.NewInternalErrorf(context.Background(), "cannot complete pause: %v", err)
		return
	}
	v2.CdcTaskTotalGauge.WithLabelValues("running").Dec()
	v2.CdcTaskTotalGauge.WithLabelValues("paused").Inc()
	v2.CdcTaskStateChangeCounter.WithLabelValues("pausing", "paused").Inc()
	logutil.Info("cdc.frontend.task.pause_success", zap.String("task-id", exec.spec.TaskId),
		zap.String("task-name", exec.spec.TaskName), zap.String("state", StatePaused.String()))
}

func (exec *CDCTaskExecutor) drainForPause() error {
	cdc.GetTableDetector(exec.cnUUID).UnRegister(exec.spec.TaskId)
	// A callback holding RLock can be waiting for a reader whose sinker
	// stopped consuming on Pause. Close unblocks its command send. Keep
	// ownership across the callback fence and also close late publications.
	exec.closeActiveRoutinePause()
	exec.closeReaders()
	// Fence callbacks that passed the generation check. After this barrier
	// no more readers can be scheduled for this generation.
	exec.callbackMu.Lock()
	exec.closeActiveRoutinePause()
	if !exec.stateMachine.IsState(StatePausing) {
		exec.closeActiveRoutineCancel()
	}
	exec.callbackMu.Unlock()
	_ = exec.drainReaders(context.Background())
	exec.pauseMu.Lock()
	shouldFlush := exec.watermarkUpdater != nil && exec.stateMachine.IsState(StatePausing)
	if shouldFlush {
		// All readers are joined: no committed in-flight transaction can still
		// need to publish a checkpoint. Serialize with Cancel's unmark.
		exec.watermarkUpdater.MarkTaskPaused(exec.spec.TaskId)
	}
	exec.pauseMu.Unlock()
	if shouldFlush {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(),
			uint32(exec.spec.Accounts[0].GetId())), 30*time.Second)
		defer cancel()
		if err := exec.watermarkUpdater.ForceFlushTask(ctx, exec.spec.TaskId); err != nil {
			logutil.Error("cdc.frontend.task.pause_force_flush_failed",
				zap.String("task-id", exec.spec.TaskId), zap.Error(err))
			return moerr.NewInternalErrorf(ctx, "pause failed: unable to flush watermarks: %v", err)
		}
	}
	return nil
}

// Cancel cdc task
func (exec *CDCTaskExecutor) Cancel() error {
	if exec.stateMachine.IsState(StateCancelled) {
		return moerr.NewInternalErrorNoCtx("cannot cancel: invalid transition from cancelled")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return exec.waitCancel(ctx, false)
}

func (exec *CDCTaskExecutor) cancel() error {
	exec.pauseMu.Lock()
	stateBeforeCancel := exec.stateMachine.State()
	wasRunning := stateBeforeCancel == StateRunning
	wasActive := wasRunning || stateBeforeCancel == StateStarting || stateBeforeCancel == StatePausing

	// Transition to Cancelling state
	if err := exec.stateMachine.Transition(TransitionCancel); err != nil {
		exec.pauseMu.Unlock()
		return moerr.NewInternalErrorf(context.Background(), "cannot cancel: %v", err)
	}
	pause := exec.pauseCleanup
	exec.pauseCleanup = nil
	// A Resume goroutine may be waiting for a paused Start to unwind. Fence it
	// before cancellation completes so it cannot install a new routine after we
	// have reached Cancelled.
	exec.callbackGeneration.Add(1)
	exec.pauseMu.Unlock()
	exec.cancelLifecycleContext()
	recordLeavingFailedTransition(stateBeforeCancel, StateCancelling)
	if stateBeforeCancel == StatePausing {
		v2.CdcTaskStateChangeCounter.WithLabelValues("pausing", "cancelling").Inc()
	}

	// FIX: Unmark task as paused to prevent pausedTasks leakage
	// If task was paused before cancel, we need to clean up the pause mark
	if exec.watermarkUpdater != nil {
		exec.watermarkUpdater.UnmarkTaskPaused(exec.spec.TaskId)
	}

	logutil.Info(
		"cdc.frontend.task.cancel_start",
		zap.String("task-id", exec.spec.TaskId),
		zap.String("task-name", exec.spec.TaskName),
		zap.String("state", exec.stateMachine.State().String()),
		zap.Bool("was-running", wasRunning),
	)
	defer func() {
		// Transition to Cancelled state
		if err := exec.stateMachine.Transition(TransitionCancelComplete); err != nil {
			logutil.Warn(
				"cdc.frontend.task.transition_cancelled_failed",
				zap.Error(err),
			)
		}

		// Metrics: task cancelled
		if wasRunning {
			v2.CdcTaskStateChangeCounter.WithLabelValues("running", "cancelled").Inc()
		}

		logutil.Info(
			"cdc.frontend.task.cancel_success",
			zap.String("task-id", exec.spec.TaskId),
			zap.String("task-name", exec.spec.TaskName),
			zap.String("state", exec.stateMachine.State().String()),
		)
	}()

	if attempt := exec.activeStart(); attempt != nil {
		attempt.cancel()
	}
	if wasActive {
		cdc.GetTableDetector(exec.cnUUID).UnRegister(exec.spec.TaskId)
		exec.closeActiveRoutineCancel()

		if pause != nil {
			// The pausing worker still owns Close/Wait, including on timeout.
			<-pause.done
		} else {
			exec.stopAllReaders()
		}

		// let Start() go
		exec.releaseStart(exec.activeStart())
	}
	return nil
}

// CancelAndWait retains cleanup ownership across timeouts. Taskservice must not
// reuse the local task ID until the returned cleanup has completed.
func (exec *CDCTaskExecutor) CancelAndWait(ctx context.Context) error {
	return exec.waitCancel(ctx, true)
}

func (exec *CDCTaskExecutor) waitCancel(ctx context.Context, join bool) error {
	exec.cancelCleanupMu.Lock()
	cleanup := exec.cancelCleanup
	if cleanup == nil {
		cleanup = &cdcCancelCleanup{
			request:        cdcTaskCleanup{done: make(chan struct{})},
			cdcTaskCleanup: cdcTaskCleanup{done: make(chan struct{})},
		}
		exec.cancelCleanup = cleanup
		finish := func() {
			cleanup.err = exec.cancelAndDrain(&cleanup.request)
			close(cleanup.done)
		}
		if err := exec.runLifecycleTask("cdc-cancel-cleanup", finish); err != nil {
			// A stopping runner cannot own the drain. Keep the same published
			// cleanup for all retries, but never run a blocking Close/Wait on
			// the caller: its deadline may expire or it may own Start itself.
			go finish()
		}
	}
	exec.cancelCleanupMu.Unlock()

	wait := &cleanup.cdcTaskCleanup
	if !join {
		wait = &cleanup.request
	}
	if _, err := waitForCDCCompletion(ctx, wait.done, nil); err != nil {
		return err
	}
	if !join {
		return wait.err
	}
	if cleanup.err != nil {
		exec.cancelCleanupMu.Lock()
		if exec.cancelCleanup == cleanup {
			exec.cancelCleanup = nil
		}
		exec.cancelCleanupMu.Unlock()
	}
	return cleanup.err
}

func (exec *CDCTaskExecutor) cancelAndDrain(request *cdcTaskCleanup) error {
	var cancelErr error
	if exec.stateMachine.State() != StateCancelled {
		cancelErr = exec.cancel()
		if cancelErr != nil {
			// A concurrent state transition can reject Cancel before it has
			// fenced callbacks or signaled the active start. Keep owning the
			// cleanup even when that transition itself cannot be completed.
			exec.callbackGeneration.Add(1)
			exec.cancelLifecycleContext()
			if attempt := exec.activeStart(); attempt != nil {
				attempt.cancel()
			}
		}
	}
	request.err = cancelErr
	close(request.done)
	// The generation fence in Cancel prevents new callbacks from doing work.
	// Wait for callbacks already in progress before waiting for their readers;
	// each reader is counted before its goroutine is started.
	exec.callbackMu.Lock()
	// A callback already in flight may have observed a replacement routine
	// installed concurrently with Cancel. Stop it before joining its readers.
	exec.closeActiveRoutineCancel()
	exec.callbackMu.Unlock()
	_ = exec.drainReaders(context.Background())
	if attempt := exec.activeStart(); attempt != nil {
		<-attempt.done
	}
	return cancelErr
}

func recordLeavingFailedTransition(fromState ExecutorState, toState ExecutorState) {
	if fromState != StateFailed {
		return
	}
	v2.CdcTaskStateChangeCounter.WithLabelValues("failed", cdcTaskMetricStateLabel(toState)).Inc()
}

func cdcTaskMetricStateLabel(state ExecutorState) string {
	switch state {
	case StateStarting:
		return "starting"
	case StateRunning:
		return "running"
	case StatePausing:
		return "pausing"
	case StatePaused:
		return "paused"
	case StateRestarting:
		return "restarting"
	case StateCancelling:
		return "cancelling"
	case StateCancelled:
		return "cancelled"
	case StateFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// logCurrentWatermarks logs current watermarks for all tables in this task
func (exec *CDCTaskExecutor) logCurrentWatermarks(phase string) {
	if exec.watermarkUpdater == nil {
		return
	}

	accountId := uint64(exec.spec.Accounts[0].GetId())
	taskId := exec.spec.TaskId
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)

	// Query current watermarks from database
	sql := cdc.CDCSQLBuilder.GetTaskWatermarksSQL(accountId, taskId)
	res := exec.ie.Query(ctx, sql, ie.SessionOverrideOptions{})
	if res.Error() != nil {
		logutil.Warn(
			"cdc.frontend.task.log_watermarks_failed",
			zap.String("task-id", taskId),
			zap.String("phase", phase),
			zap.Error(res.Error()),
		)
		return
	}

	// Log each table's watermark
	for i := uint64(0); i < res.RowCount(); i++ {
		dbName, _ := res.GetString(ctx, i, 0)
		tableName, _ := res.GetString(ctx, i, 1)
		watermarkStr, _ := res.GetString(ctx, i, 2)

		logutil.Info(
			"cdc.frontend.task.watermark_snapshot",
			zap.String("task-id", taskId),
			zap.String("phase", phase),
			zap.String("db", dbName),
			zap.String("table", tableName),
			zap.String("watermark", watermarkStr),
		)
	}
}

// stopAllReaders joins published readers only. Cancel calls it before the
// callback fence; cancelAndDrain joins late and unpublished runs afterwards.
func (exec *CDCTaskExecutor) stopAllReaders() {
	exec.closeReaders()
	_ = waitReaderJobs(context.Background(), &exec.readerShutdowns)
}

// drainReaders runs after callback admission has been fenced. Signal all
// readers before waiting on any of them, including already-owned shutdowns.
func (exec *CDCTaskExecutor) drainReaders(ctx context.Context) error {
	exec.closeReaders()
	return exec.waitReaders(ctx)
}

func (exec *CDCTaskExecutor) waitReaders(ctx context.Context) error {
	if err := waitReaderJobs(ctx, &exec.readerShutdowns); err != nil {
		return err
	}
	return waitReaderJobs(ctx, &exec.readerRuns)
}

func waitReaderJobs(ctx context.Context, jobs *sync.Map) (err error) {
	jobs.Range(func(_, done any) bool {
		_, err = waitForCDCCompletion(ctx, done.(chan struct{}), nil)
		return err == nil
	})
	return err
}

func (exec *CDCTaskExecutor) closeReaders() {
	if exec.runningReaders == nil {
		return
	}
	exec.runningReaders.Range(func(key, value any) bool {
		exec.stopReader(key, value.(cdc.ChangeReader))
		return true
	})
}

func (exec *CDCTaskExecutor) stopReadersMissingFromScan(accountTbls cdc.TblMap) {
	if exec.runningReaders == nil {
		return
	}

	exec.runningReaders.Range(func(key, value interface{}) bool {
		tableKey, ok := key.(string)
		if !ok {
			return true
		}
		if _, ok = accountTbls[tableKey]; ok {
			return true
		}

		reader, ok := value.(cdc.ChangeReader)
		if !ok {
			exec.runningReaders.Delete(key)
			return true
		}

		if !exec.matchesAnySourcePattern(tableKey) {
			return true
		}

		if exec.stopReader(key, reader) {
			logutil.Info("cdc.frontend.task.stop_reader_removed_from_scan",
				zap.String("task-id", exec.spec.TaskId),
				zap.String("task-name", exec.spec.TaskName),
				zap.String("table", tableKey))
		}
		return true
	})
}

// A scan removal, permanent failure and lifecycle drains can all observe the
// same reader. Only its first observer owns Close/Wait, even across retries.
func (exec *CDCTaskExecutor) stopReader(key any, reader cdc.ChangeReader) bool {
	done := make(chan struct{})
	if _, loaded := exec.readerShutdowns.LoadOrStore(reader, done); loaded {
		return false
	}
	// A previous worker may have retired this entry since Range observed it.
	if current, _ := exec.runningReaders.Load(key); current != reader {
		close(done)
		exec.readerShutdowns.Delete(reader)
		return false
	}
	go func() {
		reader.Close()
		reader.Wait()
		exec.runningReaders.CompareAndDelete(key, reader)
		close(done)
		exec.readerShutdowns.Delete(reader)
	}()
	return true
}

func (exec *CDCTaskExecutor) initAesKeyByInternalExecutor(ctx context.Context, accountId uint32) (err error) {
	if len(cdc.AesKey) > 0 {
		return nil
	}

	querySql := cdc.CDCSQLBuilder.GetDataKeySQL(uint64(accountId), cdc.InitKeyId)
	res := exec.ie.Query(ctx, querySql, ie.SessionOverrideOptions{})
	if res.Error() != nil {
		return res.Error()
	} else if res.RowCount() < 1 {
		return moerr.NewInternalErrorf(ctx, "no data key record for account %d", accountId)
	}

	encryptedKey, err := res.GetString(ctx, 0, 0)
	if err != nil {
		return err
	}

	cdc.AesKey, err = cdc.AesCFBDecodeWithKey(
		ctx, encryptedKey,
		[]byte(getGlobalPuWrapper(exec.cnUUID).SV.KeyEncryptionKey),
	)
	return
}

func (exec *CDCTaskExecutor) updateErrMsg(ctx context.Context, errMsg string) (err error) {
	state := cdc.CDCState_Running
	target := task.TaskStatus_Running
	if errMsg != "" {
		state = cdc.CDCState_Failed
		target = task.TaskStatus_Error
	}
	return exec.updateOwnedCatalog(ctx, task.TaskStatus_Running,
		taskservice.CDCTaskTransition{Status: target}, cdc.CDCState_Running, state, &errMsg, false)
}

// admitRestartCatalogState reopens a prior attempt's failed or already
// published state. A publication can commit before its acknowledgement is lost;
// the RestartRequested lease still authorizes a new attempt in that case.
func (exec *CDCTaskExecutor) admitRestartCatalogState(ctx context.Context) error {
	if exec.spec == nil || len(exec.spec.Accounts) == 0 {
		return nil
	}
	ctx = defines.AttachAccountId(ctx, uint32(exec.spec.Accounts[0].GetId()))
	target := taskservice.CDCTaskTransition{Status: task.TaskStatus_RestartRequested}
	err := exec.updateOwnedCatalog(ctx, task.TaskStatus_RestartRequested,
		target,
		cdc.CDCState_Failed, cdc.CDCState_Restarting, nil, true)
	var conflict *cdcCatalogStateConflict
	var storeErr *taskservice.CDCTaskStorageError
	if !errors.As(err, &conflict) || errors.As(err, &storeErr) {
		return err
	}
	return exec.updateOwnedCatalog(ctx, task.TaskStatus_RestartRequested,
		target, cdc.CDCState_Running, cdc.CDCState_Restarting, nil, true)
}

func (exec *CDCTaskExecutor) recordRestartTimeoutAsync(
	attempt *cdcStartAttempt,
	timeoutErr error,
) {
	if exec.spec == nil || len(exec.spec.Accounts) == 0 {
		return
	}
	persistence := &cdcRestartCatalogPersistence{done: make(chan struct{})}
	exec.restartCatalogMu.Lock()
	if previous := exec.restartCatalogPersistence; previous != nil {
		select {
		case <-previous.done:
		default:
			exec.restartCatalogMu.Unlock()
			eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
				return exec.restartFields(append([]zap.Field{
					zap.String("reason", "startup-timeout-record-already-pending"),
				}, logutil.ErrorFingerprintFields("error", timeoutErr)...)...)
			})
			return
		}
	}
	exec.restartCatalogPersistence = persistence
	exec.restartCatalogMu.Unlock()

	runPersistence := func(lifecycleCtx context.Context) {
		defer close(persistence.done)
		// The independent transaction remains owned by the runner's stopper.
		ctx, cancel := context.WithTimeout(lifecycleCtx, exec.restartTimeout())
		defer cancel()
		message := timeoutErr.Error()
		target := taskservice.CDCTaskTransition{Status: task.TaskStatus_RestartRequested}
		persistence.err = exec.updateOwnedCatalog(ctx, task.TaskStatus_RestartRequested,
			target, cdc.CDCState_Restarting, cdc.CDCState_Failed, &message, true)
		var conflict *cdcCatalogStateConflict
		if errors.As(persistence.err, &conflict) && attempt != nil && attempt.restartOwner.Load() == cdcRestartOwnerTimedOut {
			// A late startup publication may have committed before the timeout.
			persistence.err = exec.updateOwnedCatalog(ctx, task.TaskStatus_RestartRequested,
				target, cdc.CDCState_Running, cdc.CDCState_Failed, &message, true)
		}
		if persistence.err != nil {
			eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
				return exec.restartFields(append([]zap.Field{
					zap.String("reason", "startup-timeout-catalog-update"),
				}, logutil.ErrorFingerprintFields("error", persistence.err)...)...)
			})
		}
	}
	if err := exec.runLifecycleContextTask(
		"cdc-restart-timeout-persistence",
		runPersistence,
	); err != nil {
		// RunNamedTask either admits exactly one task or returns an error. Close
		// the generation fence on rejection so a later control request cannot
		// wait forever for work that was never started.
		persistence.err = moerr.NewInternalErrorf(
			context.Background(),
			"cannot schedule CDC restart timeout persistence: %v",
			err,
		)
		close(persistence.done)
		eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
			return exec.restartFields(append([]zap.Field{
				zap.String("reason", "startup-timeout-persistence-schedule"),
			}, logutil.ErrorFingerprintFields("error", persistence.err)...)...)
		})
	}
}

func (exec *CDCTaskExecutor) waitForRestartCatalogPersistence(ctx context.Context) (error, error) {
	exec.restartCatalogMu.Lock()
	persistence := exec.restartCatalogPersistence
	exec.restartCatalogMu.Unlock()
	if persistence == nil {
		return nil, nil
	}

	_, err := waitForCDCCompletion(ctx, persistence.done, nil)
	if err != nil {
		return nil, err
	}
	exec.restartCatalogMu.Lock()
	if exec.restartCatalogPersistence == persistence {
		exec.restartCatalogPersistence = nil
	}
	exec.restartCatalogMu.Unlock()
	return persistence.err, nil
}

// refineRestartTimeoutCause preserves late failure evidence without mutating
// catalog state. Once Restart has returned a timeout, a later generation may
// already be retrying; a delayed failed -> failed update has no durable
// generation token and could overwrite that newer generation's error.
func (exec *CDCTaskExecutor) refineRestartTimeoutCause(attempt *cdcStartAttempt, startErr error) {
	if attempt == nil || errors.Is(startErr, context.Canceled) || errors.Is(startErr, context.DeadlineExceeded) {
		return
	}
	fence := attempt.timeoutFence.Load()
	if fence == 0 || exec.callbackGeneration.Load() != fence {
		return
	}
	eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
		return exec.restartFields(append([]zap.Field{
			zap.String("reason", "late-startup-error-after-timeout"),
		}, logutil.ErrorFingerprintFields("error", startErr)...)...)
	})
}

// reconcileTimedOutStartupPublication repairs the only ambiguous catalog
// outcome: restarting -> running committed after the timeout side had already
// claimed the attempt. A newer restart cannot be admitted while this attempt
// remains installed, and the exact running -> failed CAS preserves a
// concurrent PAUSE/CANCEL/DROP that has already moved the row elsewhere.
func (exec *CDCTaskExecutor) reconcileTimedOutStartupPublication(
	attempt *cdcStartAttempt,
) {
	if attempt == nil ||
		attempt.restartOwner.Load() != cdcRestartOwnerTimedOut ||
		!exec.isActiveStartAttempt(attempt) ||
		exec.spec == nil ||
		len(exec.spec.Accounts) == 0 {
		return
	}

	timeoutErr := moerr.NewInternalErrorNoCtx("CDC restart startup timed out")
	ctx, cancel := context.WithTimeout(context.Background(), exec.restartTimeout())
	defer cancel()
	message := timeoutErr.Error()
	if err := exec.updateOwnedCatalog(ctx, task.TaskStatus_RestartRequested,
		taskservice.CDCTaskTransition{Status: task.TaskStatus_RestartRequested},
		cdc.CDCState_Running, cdc.CDCState_Failed, &message, true); err != nil {
		eventCDCExecutorRestartFailed.ErrorLazy(func() []zap.Field {
			return exec.restartFields(append([]zap.Field{
				zap.String("reason", "late-running-catalog-reconcile"),
			}, logutil.ErrorFingerprintFields("error", err)...)...)
		})
	}
}

func (exec *CDCTaskExecutor) reportStartupFailure(
	ctx context.Context,
	cause error,
	catalogState string,
	hasRestartCatalogState bool,
	restartAdmission bool,
) error {
	var lostOwner *taskservice.CDCTaskOwnerMismatch
	var conflict *cdcCatalogStateConflict
	if errors.As(cause, &lostOwner) || errors.As(cause, &conflict) {
		return nil
	}
	expectedDaemon := task.TaskStatus_Running
	from := cdc.CDCState_Running
	if hasRestartCatalogState {
		expectedDaemon = task.TaskStatus_RestartRequested
		from = catalogState
	} else if restartAdmission {
		from = cdc.CDCState_Restarting
	}
	attempt := cdcStartAttemptFromContext(ctx)
	resume := attempt != nil && attempt.resume
	to, targetDaemon := cdc.CDCState_Failed, task.TaskStatus_Error
	if cdcStartupRetryable(cause) {
		to, targetDaemon = cdc.CDCState_Restarting, expectedDaemon
		// Resume already returned to the runner. Unlike a factory Start, it
		// has no caller to release the failed lease. Request a local restart
		// atomically with the catalog change while the runner still owns it.
		if resume {
			targetDaemon = task.TaskStatus_RestartRequested
		}
	}
	return exec.publishStartupState(ctx, expectedDaemon, targetDaemon, from, to, cause.Error())
}

// Only a known, rolled-back write conflict is safe to retry here. A rollback
// failure returns a joined error and a lost commit acknowledgement is ambiguous.
func isCDCStartupWriteConflict(err error) bool {
	store, ok := err.(*taskservice.CDCTaskStorageError)
	if !ok || store.CommitUnknown {
		return false
	}
	conflict, ok := store.Err.(*mysql.MySQLError)
	return ok && conflict.Number == moerr.ErrTxnWWConflict
}

// Retry only the guarded transaction, never reader or sink initialization.
// Give a resumed task two quick retries before handing it back to the runner.
// The handoff itself must survive a store outage while this lease is live.
func (exec *CDCTaskExecutor) publishStartupState(
	ctx context.Context, expected, target task.TaskStatus, from, to, message string,
) error {
	attempt := cdcStartAttemptFromContext(ctx)
	ready := to == cdc.CDCState_Running
	var lostOwner *taskservice.CDCTaskOwnerMismatch
	var conflict *cdcCatalogStateConflict
	delay := 100 * time.Millisecond
	for retries := 0; ; retries++ {
		err := exec.updateOwnedCatalog(ctx, expected,
			taskservice.CDCTaskTransition{Status: target}, from, to, &message, ready)
		if err == nil || attempt == nil || (ready && retries >= 2) {
			return err
		}
		if !attempt.resume {
			// A heartbeat can invalidate the daemon guard after the catalog
			// write. Refresh the snapshot once, rechecking both predicates.
			if retries == 0 && ready && expected == task.TaskStatus_Running &&
				isCDCStartupWriteConflict(err) && ctx.Err() == nil && exec.isCurrentStartAttempt(attempt) {
				continue
			}
			return err
		}
		if errors.As(err, &lostOwner) || errors.As(err, &conflict) || !cdcStartupRetryable(err) {
			return err
		}
		if retries == 0 {
			logutil.Warn("cdc.frontend.task.retry_resume_publication",
				zap.String("task-id", exec.spec.TaskId), zap.String("target", to), zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			delay = min(2*delay, 5*time.Second)
		}
		if !exec.isCurrentStartAttempt(attempt) {
			return err
		}
	}
}

func execCDCSQLWithAffectedRows(
	ctx context.Context,
	sqlExecutor ie.InternalExecutor,
	sql string,
	accountID uint64,
	taskID string,
	targetState string,
	currentState string,
) error {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	fault.TriggerFault(cdcStateTransitionFaultPoint(currentState, targetState))
	if sqlExecutorWithStatus, ok := sqlExecutor.(ie.InternalExecutorWithStatus); ok {
		status, err := sqlExecutorWithStatus.ExecWithStatus(ctx, sql, ie.SessionOverrideOptions{})
		if err != nil {
			return err
		}
		switch status.AffectedRows {
		case 1:
			return nil
		case 0:
			return validateCDCStateTransitionResult(ctx, sqlExecutor, accountID, taskID, currentState, targetState)
		default:
			return moerr.NewInternalErrorf(
				ctx,
				"cdc task state transition affected %d rows, task_id=%s, current_state=%s, target_state=%s",
				status.AffectedRows,
				taskID,
				currentState,
				targetState,
			)
		}
	}
	return sqlExecutor.Exec(ctx, sql, ie.SessionOverrideOptions{})
}

func validateCDCStateTransitionResult(
	ctx context.Context,
	sqlExecutor ie.InternalExecutor,
	accountID uint64,
	taskID string,
	currentState string,
	targetState string,
) error {
	querySQL := cdc.CDCSQLBuilder.GetTaskStateSQL(accountID, taskID)
	result := sqlExecutor.Query(ctx, querySQL, ie.SessionOverrideOptions{})
	if result == nil {
		return moerr.NewInternalErrorf(
			ctx,
			"cdc task state transition query returned no result, task_id=%s, current_state=%s, target_state=%s",
			taskID,
			currentState,
			targetState,
		)
	}
	if err := result.Error(); err != nil {
		return err
	}
	if result.RowCount() == 0 {
		return moerr.NewInternalErrorf(
			ctx,
			"cdc task state transition found no catalog row, task_id=%s, current_state=%s, target_state=%s",
			taskID,
			currentState,
			targetState,
		)
	}
	state, err := result.GetString(ctx, 0, 0)
	if err != nil {
		return err
	}
	if state == targetState {
		return nil
	}
	return moerr.NewInternalErrorf(
		ctx,
		"cdc task state transition found conflicting catalog state %s, task_id=%s, current_state=%s, target_state=%s",
		state,
		taskID,
		currentState,
		targetState,
	)
}

func cdcStateTransitionFaultPoint(currentState string, targetState string) string {
	return "cdc/state_transition/" + currentState + "_to_" + targetState + "/before_exec"
}

func CDCPauseTaskCompleteHook(sqlExecutorFactory func() ie.InternalExecutor) taskservice.PauseTaskCompletedHook {
	return func(_ context.Context, daemonTask task.DaemonTask) error {
		if daemonTask.Details == nil {
			return nil
		}
		details, ok := daemonTask.Details.Details.(*task.Details_CreateCdc)
		if !ok || details.CreateCdc == nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
		defer cancel()
		return updateCDCTaskState(
			ctx,
			sqlExecutorFactory,
			details.CreateCdc,
			cdc.CDCState_Paused,
		)
	}
}

func updateCDCTaskState(
	ctx context.Context,
	sqlExecutorFactory func() ie.InternalExecutor,
	spec *task.CreateCdcDetails,
	state string,
) error {
	if sqlExecutorFactory == nil || spec == nil || len(spec.Accounts) == 0 {
		logutil.Warn(
			"cdc.frontend.task.update_state.skipped",
			zap.String("state", state),
		)
		return nil
	}
	sqlExecutor := sqlExecutorFactory()
	if sqlExecutor == nil {
		logutil.Warn(
			"cdc.frontend.task.update_state.skipped",
			zap.String("state", state),
		)
		return nil
	}
	accountID := uint64(spec.Accounts[0].GetId())
	sql := cdc.CDCSQLBuilder.UpdateTaskStateByTaskIdAndStateSQL(
		accountID,
		spec.TaskId,
		state,
		cdc.CDCState_Pausing,
	)
	if err := execCDCSQLWithAffectedRows(ctx, sqlExecutor, sql, accountID, spec.TaskId, state, cdc.CDCState_Pausing); err != nil {
		logutil.Error(
			"cdc.frontend.task.update_state.failed",
			zap.String("task-id", spec.TaskId),
			zap.String("task-name", spec.TaskName),
			zap.Uint64("account-id", accountID),
			zap.String("state", state),
			zap.Error(err),
		)
		return err
	}
	return nil
}

func (exec *CDCTaskExecutor) clearTableErrors(ctx context.Context, restart bool) error {
	if exec.ie == nil {
		return moerr.NewInternalErrorNoCtx("cannot clear CDC table errors: internal executor is not initialized")
	}

	accountId := uint64(exec.spec.Accounts[0].GetId())
	taskId := exec.spec.TaskId

	clearSQL := cdc.CDCSQLBuilder.ClearResumableTableErrorsSQL
	if restart {
		clearSQL = cdc.CDCSQLBuilder.ClearTaskTableErrorsSQL
	}

	logutil.Info(
		"cdc.frontend.task.clear_table_errors",
		zap.String("task-id", taskId),
		zap.Uint64("account-id", accountId),
	)

	err := exec.ie.Exec(defines.AttachAccountId(ctx, catalog.System_Account),
		clearSQL(accountId, taskId), ie.SessionOverrideOptions{})
	if err == nil && restart && exec.watermarkUpdater != nil {
		exec.watermarkUpdater.ForgetTaskErrors(accountId, taskId)
	}
	return err
}

func (exec *CDCTaskExecutor) handleNewTables(allAccountTbls map[uint32]cdc.TblMap) error {
	return exec.handleNewTablesForGeneration(exec.callbackGeneration.Load(), allAccountTbls)
}

func (exec *CDCTaskExecutor) handleNewTablesForGeneration(
	callbackGeneration uint64,
	allAccountTbls map[uint32]cdc.TblMap,
) error {
	exec.callbackMu.RLock()
	defer exec.callbackMu.RUnlock()

	if !exec.isCurrentCallbackGeneration(callbackGeneration) {
		return nil
	}

	// lock to avoid create pipelines for the same table
	// 2025.7, this lock might be needless now
	exec.Lock()
	defer exec.Unlock()

	if !exec.isCurrentCallbackGeneration(callbackGeneration) {
		return nil
	}

	// if injected, we expect nothing
	if sleepSeconds, injected := objectio.CDCHandleSlowInjected(); injected {
		time.Sleep(time.Duration(sleepSeconds) * time.Second)
	}

	accountId := uint32(exec.spec.Accounts[0].GetId())
	ctx := defines.AttachAccountId(exec.replacementStartContext(), accountId)

	txnOp, err := cdc.GetTxnOp(ctx, exec.cnEngine, exec.cnTxnClient, "cdc-handleNewTables")
	if err != nil {
		logutil.Error(
			"cdc.frontend.task.handle_new_tables_get_txnop_failed",
			zap.String("task-id", exec.spec.TaskId),
			zap.String("task-name", exec.spec.TaskName),
			zap.Error(err),
		)
		return err
	}
	defer func() {
		cdc.FinishTxnOp(ctx, err, txnOp, exec.cnEngine)
	}()
	err = exec.cnEngine.New(ctx, txnOp)

	// if injected, we expect the handleNewTables to keep retrying
	if objectio.CDCHandleErrInjected() {
		err = moerr.NewInternalError(context.Background(), "CDC_HANDLENEWTABLES_ERR")
	}

	if err != nil {
		logutil.Error(
			"cdc.frontend.task.handle_new_tables_new_engine_failed",
			zap.String("task-id", exec.spec.TaskId),
			zap.String("task-name", exec.spec.TaskName),
			zap.Error(err),
		)
		return err
	}

	// Track failed tables for better error reporting
	failedTables := make(map[string]error)
	successCount := 0
	accountTbls := allAccountTbls[accountId]
	exec.stopReadersMissingFromScan(accountTbls)

	for key, info := range accountTbls {
		// already running
		if val, ok := exec.runningReaders.Load(key); ok {
			if reader, ok := val.(cdc.ChangeReader); ok {
				readerInfo := reader.GetTableInfo()
				// wait the old reader to stop
				if info.OnlyDiffinTblId(readerInfo) {
					if _, stopping := exec.readerShutdowns.Load(reader); stopping {
						logutil.Info(
							"cdc.frontend.task.skip_wait_removed_reader_shutdown",
							zap.String("table", key),
							zap.Uint64("old-table-id", readerInfo.SourceTblId),
							zap.Uint64("new-table-id", info.SourceTblId),
						)
						continue
					}
					logutil.Info(
						"cdc.frontend.task.wait_old_reader",
						zap.String("table", key),
						zap.Uint64("old-table-id", readerInfo.SourceTblId),
						zap.Uint64("new-table-id", info.SourceTblId),
					)
					// A reader published after Pause's first Close pass must not
					// make this callback block the second pass.
					if !exec.isCurrentCallbackGeneration(callbackGeneration) {
						return nil
					}
					reader.Wait()
					if !exec.isCurrentCallbackGeneration(callbackGeneration) {
						return nil
					}
				} else {
					continue
				}
			}
		}

		if exec.exclude != nil && exec.exclude.MatchString(key) {
			continue
		}

		newTableInfo := info.Clone()
		if !exec.matchAnyPattern(key, newTableInfo) {
			continue
		}
		watermarkKey := cdc.WatermarkKey{
			AccountId: uint64(exec.spec.Accounts[0].GetId()),
			TaskId:    exec.spec.TaskId,
			DBName:    newTableInfo.SourceDbName,
			TableName: newTableInfo.SourceTblName,
		}
		hasError, err := GetTableErrMsg(ctx, accountId, exec.ie, exec.spec.TaskId, newTableInfo)
		if err != nil {
			logutil.Error(
				"cdc.frontend.task.get_table_errmsg_failed",
				zap.String("task-name", exec.spec.TaskName),
				zap.String("table", key),
				zap.Error(err),
			)
			// Don't return immediately - try other tables
			failedTables[key] = err
			continue
		}
		if hasError || (exec.watermarkUpdater != nil && exec.watermarkUpdater.HasUnresolvedSnapshot(watermarkKey)) {
			if !exec.isCurrentCallbackGeneration(callbackGeneration) {
				return nil
			}
			err = exec.failTaskForPermanentTableError(ctx, newTableInfo)
			return err
		}

		logutil.Info(
			"cdc.frontend.task.new_table_detected",
			zap.String("task-name", exec.spec.TaskName),
			zap.String("table", key),
			zap.String("source-db", newTableInfo.SourceDbName),
			zap.String("source-table", newTableInfo.SourceTblName),
		)
		if err = exec.addExecPipelineForTable(ctx, newTableInfo, txnOp); err != nil {
			logutil.Error(
				"cdc.frontend.task.add_exec_pipeline_failed",
				zap.String("task-name", exec.spec.TaskName),
				zap.String("table", key),
				zap.Error(err),
			)
			// Persist error to database for this table
			if exec.watermarkUpdater != nil {
				retryable, _ := cdc.ClassifyRetryableError(err)
				errorCtx := &cdc.ErrorContext{
					IsRetryable: retryable,
				}
				if updateErr := exec.watermarkUpdater.UpdateWatermarkErrMsg(ctx, &watermarkKey, err.Error(), errorCtx); updateErr != nil {
					logutil.Warn(
						"cdc.frontend.task.persist_table_error_failed",
						zap.String("table", key),
						zap.Error(updateErr),
					)
				}
			}
			// Don't return immediately - try other tables
			failedTables[key] = err
			continue
		}

		info.IdChanged = newTableInfo.IdChanged
		successCount++
		logutil.Info(
			"cdc.frontend.task.add_exec_pipeline_success",
			zap.String("task-name", exec.spec.TaskName),
			zap.String("table", key),
		)
	}

	// Log summary
	if len(failedTables) > 0 {
		failedKeys := make([]string, 0, len(failedTables))
		for k := range failedTables {
			failedKeys = append(failedKeys, k)
		}
		logutil.Warn(
			"cdc.frontend.task.add_exec_pipeline_summary",
			zap.String("task-name", exec.spec.TaskName),
			zap.Int("success-count", successCount),
			zap.Int("failed-count", len(failedTables)),
			zap.Strings("failed-tables", failedKeys),
		)
		// Return error to trigger retry by TableDetector
		return moerr.NewInternalErrorf(ctx, "failed to add pipeline for %d tables", len(failedTables))
	}

	return nil
}

func (exec *CDCTaskExecutor) isCurrentCallbackGeneration(callbackGeneration uint64) bool {
	return exec.callbackGeneration.Load() == callbackGeneration
}

func (exec *CDCTaskExecutor) failTaskForPermanentTableError(ctx context.Context, tbl *cdc.DbTableInfo) error {
	taskErr := moerr.NewInternalErrorf(
		ctx,
		"CDC task %s has permanent table error on %s.%s; check mo_catalog.mo_cdc_watermark.err_msg for details",
		exec.spec.TaskName,
		tbl.SourceDbName,
		tbl.SourceTblName,
	)

	stateBeforeFail := StateIdle
	if exec.stateMachine != nil {
		stateBeforeFail = exec.stateMachine.State()
		if err := exec.stateMachine.SetFailed(taskErr.Error()); err != nil {
			logutil.Warn(
				"cdc.frontend.task.set_state_failed",
				zap.String("task-id", exec.spec.TaskId),
				zap.String("task-name", exec.spec.TaskName),
				zap.String("db", tbl.SourceDbName),
				zap.String("table", tbl.SourceTblName),
				zap.Error(err),
			)
			return err
		}
	}

	wasRunning := stateBeforeFail == StateRunning || stateBeforeFail == StateStarting

	if err := exec.updateErrMsg(ctx, taskErr.Error()); err != nil {
		logutil.Warn(
			"cdc.frontend.task.update_task_error_failed",
			zap.String("task-id", exec.spec.TaskId),
			zap.String("task-name", exec.spec.TaskName),
			zap.String("db", tbl.SourceDbName),
			zap.String("table", tbl.SourceTblName),
			zap.Error(err),
		)
	}

	// Fence callbacks queued behind this one. Signal the readers but never
	// join under callbackMu.RLock; Restart and Cancel join the same work.
	exec.callbackGeneration.Add(1)
	cdc.GetTableDetector(exec.cnUUID).UnRegister(exec.spec.TaskId)
	exec.closeActiveRoutineCancel()
	exec.closeReaders()
	exec.releaseStart(exec.activeStart())

	if wasRunning {
		v2.CdcTaskStateChangeCounter.WithLabelValues("running", "failed").Inc()
	}
	v2.CdcTaskErrorCounter.WithLabelValues("permanent_table_error", "false").Inc()

	logutil.Error(
		"cdc.frontend.task.failed_by_permanent_table_error",
		zap.String("task-id", exec.spec.TaskId),
		zap.String("task-name", exec.spec.TaskName),
		zap.String("db", tbl.SourceDbName),
		zap.String("table", tbl.SourceTblName),
		zap.Error(taskErr),
	)

	return taskErr
}

var GetTableErrMsg = func(
	ctx context.Context,
	accountId uint32,
	ieExecutor ie.InternalExecutor,
	taskId string,
	tbl *cdc.DbTableInfo) (
	hasError bool, err error,
) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := cdc.CDCSQLBuilder.GetTableErrMsgSQL(uint64(accountId), taskId, tbl.SourceDbName, tbl.SourceTblName)
	res := ieExecutor.Query(ctx, sql, ie.SessionOverrideOptions{})
	if res.Error() != nil {
		return false, res.Error()
	} else if res.RowCount() < 1 {
		return false, nil
	}

	errMsg, err := res.GetString(ctx, 0, 0)
	if err != nil {
		return false, err
	}
	if errMsg == "" {
		return false, nil
	}

	// Parse error metadata using unified parser
	metadata := cdc.ParseErrorMetadata(errMsg)
	if metadata == nil {
		return false, nil
	}

	// Use unified retry logic
	if cdc.ShouldRetry(metadata) {
		// Log detailed retry information
		if metadata.IsRetryable {
			logutil.Info(
				"cdc.frontend.task.retryable_table_error",
				zap.String("db", tbl.SourceDbName),
				zap.String("table", tbl.SourceTblName),
				zap.Int("retry-count", metadata.RetryCount),
				zap.Int("max-retry", cdc.MaxRetryCount),
				zap.String("message", metadata.Message),
			)
		} else {
			// Expired non-retryable error
			age := time.Since(metadata.FirstSeen)
			logutil.Info(
				"cdc.frontend.task.expired_non_retryable_error",
				zap.String("db", tbl.SourceDbName),
				zap.String("table", tbl.SourceTblName),
				zap.Duration("age", age),
				zap.String("message", metadata.Message),
			)
		}
		return false, nil
	}

	// Cannot retry
	if metadata.IsRetryable {
		// Exceeded max retry count
		logutil.Warn(
			"cdc.frontend.task.max_retry_exceeded",
			zap.String("db", tbl.SourceDbName),
			zap.String("table", tbl.SourceTblName),
			zap.Int("retry-count", metadata.RetryCount),
			zap.String("message", metadata.Message),
		)
	} else {
		// Fresh non-retryable error
		age := time.Since(metadata.FirstSeen)
		logutil.Info(
			"cdc.frontend.task.permanent_table_error",
			zap.String("db", tbl.SourceDbName),
			zap.String("table", tbl.SourceTblName),
			zap.Duration("age", age),
			zap.String("message", metadata.Message),
		)
	}

	hasError = true
	return
}

func (exec *CDCTaskExecutor) matchAnyPattern(key string, info *cdc.DbTableInfo) bool {
	match := func(s, p string) bool {
		if p == cdc.CDCPitrGranularity_All {
			return true
		}
		return s == p
	}

	db, table := cdc.SplitDbTblKey(key)
	for _, pt := range exec.tables.Pts {
		if match(db, pt.Source.Database) && match(table, pt.Source.Table) {
			// complete sink info
			info.SinkDbName = pt.Sink.Database
			if info.SinkDbName == cdc.CDCPitrGranularity_All {
				info.SinkDbName = db
			}
			info.SinkTblName = pt.Sink.Table
			if info.SinkTblName == cdc.CDCPitrGranularity_All {
				info.SinkTblName = table
			}
			return true
		}
	}
	return false
}

func (exec *CDCTaskExecutor) matchesAnySourcePattern(key string) bool {
	match := func(s, p string) bool {
		if p == cdc.CDCPitrGranularity_All {
			return true
		}
		return s == p
	}

	db, table := cdc.SplitDbTblKey(key)
	for _, pt := range exec.tables.Pts {
		if match(db, pt.Source.Database) && match(table, pt.Source.Table) {
			return true
		}
	}
	return false
}

// reader ----> sinker ----> remote db
func (exec *CDCTaskExecutor) addExecPipelineForTable(
	ctx context.Context,
	info *cdc.DbTableInfo,
	txnOp client.TxnOperator,
) (err error) {
	// for ut
	if objectio.CDCAddExecConsumeTruncateInjected() {
		info.IdChanged = false
		return nil
	}

	if objectio.CDCAddExecErrInjected() {
		return moerr.NewInternalErrorNoCtx("CDC_AddExecPipelineForTable_ERR")
	}

	// step 1. init watermarkUpdater
	// get watermark from db
	watermark := exec.startTs
	if exec.noFull {
		watermark = types.TimestampToTS(txnOp.SnapshotTS())
	}
	watermarkKey := cdc.WatermarkKey{
		AccountId: uint64(exec.spec.Accounts[0].GetId()),
		TaskId:    exec.spec.TaskId,
		DBName:    info.SourceDbName,
		TableName: info.SourceTblName,
	}
	if watermark, err = exec.watermarkUpdater.GetOrAddCommitted(
		ctx,
		&watermarkKey,
		&watermark,
	); err != nil {
		return err
	}

	// Note: Do NOT clear err_msg here
	// Error should only be cleared when reader successfully syncs data (lazy, eventual consistency)
	// This allows retry count to accumulate properly (1→2→3→4)
	// If cleared here, retry count would reset on every rebuild, making max retry limit ineffective

	tableDef, err := cdc.GetTableDef(ctx, txnOp, exec.cnEngine, info.SourceTblId)
	if err != nil {
		return
	}

	// The attempt owns this routine until it exits. Take one snapshot so a
	// lifecycle transition cannot make the sinker and reader observe different
	// routine pointers.
	routine := exec.currentActiveRoutine()
	if routine == nil {
		return moerr.NewInternalErrorNoCtx("CDC active routine is not initialized")
	}

	// step 2. new sinker
	sinker, err := cdc.NewSinker(
		ctx,
		exec.sinkUri,
		uint64(exec.spec.Accounts[0].GetId()),
		exec.spec.TaskId,
		info,
		exec.watermarkUpdater,
		tableDef,
		cdc.CDCDefaultRetryTimes,
		cdc.CDCDefaultRetryDuration,
		routine,
		uint64(exec.additionalConfig[cdc.CDCTaskExtraOptions_MaxSqlLength].(float64)),
		exec.additionalConfig[cdc.CDCTaskExtraOptions_SendSqlTimeout].(string),
	)
	if err != nil {
		return err
	}

	// step 3. new reader (using V2 tableChangeStream)
	frequencyStr := exec.additionalConfig[cdc.CDCTaskExtraOptions_Frequency].(string)
	frequency := cdc.ParseFrequencyToDuration(frequencyStr)
	reader := cdc.NewTableChangeStream(
		exec.cnTxnClient,
		exec.cnEngine,
		exec.mp,
		exec.packerPool,
		uint64(exec.spec.Accounts[0].GetId()),
		exec.spec.TaskId,
		info,
		sinker,
		exec.watermarkUpdater,
		tableDef,
		exec.additionalConfig[cdc.CDCTaskExtraOptions_InitSnapshotSplitTxn].(bool),
		exec.runningReaders,
		exec.startTs,
		exec.endTs,
		exec.noFull,
		frequency,
		cdc.WithInitialSnapshotLimiter(exec.initialSnapshotLimiter),
	)

	// step 4. start goroutines (sinker first, then reader)
	// Note: Reader will register itself in runningReaders during Run()
	// to prevent duplicate readers (see TableChangeStream.Run line 287)
	go sinker.Run(ctx, routine)
	exec.startReader(ctx, routine, reader)

	return
}

// Register under callbackMu before scheduling: Run may not have published
// itself in runningReaders when a lifecycle operation fences the callback.
func (exec *CDCTaskExecutor) startReader(ctx context.Context, routine *cdc.ActiveRoutine, reader cdc.ChangeReader) {
	done := make(chan struct{})
	exec.readerRuns.Store(reader, done)
	go func() {
		defer exec.readerRuns.Delete(reader)
		defer close(done)
		reader.Run(ctx, routine)
	}()
}

func (exec *CDCTaskExecutor) retrieveCdcTask(ctx context.Context) error {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	accId := exec.spec.Accounts[0].GetId()
	sql := cdc.CDCSQLBuilder.GetTaskSQL(accId, exec.spec.TaskId)
	res := exec.ie.Query(ctx, sql, ie.SessionOverrideOptions{})
	if res.Error() != nil {
		return res.Error()
	}

	if res.RowCount() < 1 {
		return moerr.NewInternalErrorf(ctx, "none cdc task for %d %s", accId, exec.spec.TaskId)
	} else if res.RowCount() > 1 {
		return moerr.NewInternalErrorf(ctx, "duplicate cdc task for %d %s", accId, exec.spec.TaskId)
	}

	//sink_type
	sinkTyp, err := res.GetString(ctx, 0, 1)
	if err != nil {
		return err
	}

	if sinkTyp != cdc.CDCSinkType_Console {
		//sink uri
		jsonSinkUri, err := res.GetString(ctx, 0, 0)
		if err != nil {
			return err
		}

		if err = cdc.JsonDecode(jsonSinkUri, &exec.sinkUri); err != nil {
			return err
		}

		//sink_password
		sinkPwd, err := res.GetString(ctx, 0, 2)
		if err != nil {
			return err
		}

		// TODO replace with creatorAccountId
		if err = exec.initAesKeyByInternalExecutor(ctx, catalog.System_Account); err != nil {
			return err
		}

		if exec.sinkUri.Password, err = cdc.AesCFBDecode(ctx, sinkPwd); err != nil {
			return err
		}
	}

	//update sink type after deserialize
	exec.sinkUri.SinkTyp = sinkTyp

	// tables
	jsonTables, err := res.GetString(ctx, 0, 3)
	if err != nil {
		return err
	}

	if err = cdc.JsonDecode(jsonTables, &exec.tables); err != nil {
		return err
	}

	// exclude
	exclude, err := res.GetString(ctx, 0, 4)
	if err != nil {
		return err
	}
	if exclude != "" {
		if exec.exclude, err = regexp.Compile(exclude); err != nil {
			return err
		}
	}

	// startTs
	startTs, err := res.GetString(ctx, 0, 5)
	if err != nil {
		return err
	}
	if exec.startTs, err = CDCStrToTS(startTs); err != nil {
		return err
	}
	// endTs
	endTs, err := res.GetString(ctx, 0, 6)
	if err != nil {
		return err
	}
	if exec.endTs, err = CDCStrToTS(endTs); err != nil {
		return err
	}

	// noFull
	noFull, err := res.GetString(ctx, 0, 7)
	if err != nil {
		return err
	}
	exec.noFull, _ = strconv.ParseBool(noFull)

	// additionalConfig
	additionalConfigStr, err := res.GetString(ctx, 0, 8)
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(additionalConfigStr), &exec.additionalConfig)
}
