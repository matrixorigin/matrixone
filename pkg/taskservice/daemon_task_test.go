// Copyright 2021 - 2023 Matrix Origin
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

package taskservice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/util"
)

type mockHAKeeperClientForDaemon struct {
	state logservicepb.CheckerState
	err   error
}

func (m *mockHAKeeperClientForDaemon) GetClusterDetails(context.Context) (logservicepb.ClusterDetails, error) {
	return logservicepb.ClusterDetails{}, nil
}

func (m *mockHAKeeperClientForDaemon) GetClusterState(context.Context) (logservicepb.CheckerState, error) {
	return m.state, m.err
}

type mockActiveRoutine struct {
	pauseC  chan struct{}
	resumeC chan struct{}
	cancelC chan struct{}
}

func newMockActiveRoutine() *mockActiveRoutine {
	return &mockActiveRoutine{
		pauseC:  make(chan struct{}, 1),
		resumeC: make(chan struct{}, 1),
		cancelC: make(chan struct{}, 1),
	}
}

func (r *mockActiveRoutine) Pause() error {
	r.pauseC <- struct{}{}
	return nil
}

func (r *mockActiveRoutine) Resume() error {
	r.resumeC <- struct{}{}
	return nil
}

func (r *mockActiveRoutine) Cancel() error {
	r.cancelC <- struct{}{}
	return nil
}

func (r *mockActiveRoutine) Restart() error {
	return nil
}

type mockErrActiveRoutine struct {
	pauseErr   error
	resumeErr  error
	cancelErr  error
	restartErr error
}

func (r *mockErrActiveRoutine) Pause() error   { return r.pauseErr }
func (r *mockErrActiveRoutine) Resume() error  { return r.resumeErr }
func (r *mockErrActiveRoutine) Cancel() error  { return r.cancelErr }
func (r *mockErrActiveRoutine) Restart() error { return r.restartErr }

type mockFuncActiveRoutine struct {
	restart func() error
}

func (r *mockFuncActiveRoutine) Pause() error  { return nil }
func (r *mockFuncActiveRoutine) Resume() error { return nil }
func (r *mockFuncActiveRoutine) Cancel() error { return nil }
func (r *mockFuncActiveRoutine) Restart() error {
	return r.restart()
}

type blockingPauseRoutine struct {
	entered chan struct{}
	release chan struct{}
}

func (r *blockingPauseRoutine) Pause() error {
	close(r.entered)
	<-r.release
	return nil
}
func (*blockingPauseRoutine) Resume() error  { return nil }
func (*blockingPauseRoutine) Cancel() error  { return nil }
func (*blockingPauseRoutine) Restart() error { return nil }

type retryCancelRoutine struct{ calls atomic.Int32 }

func (*retryCancelRoutine) Pause() error   { return nil }
func (*retryCancelRoutine) Resume() error  { return nil }
func (*retryCancelRoutine) Restart() error { return nil }
func (r *retryCancelRoutine) Cancel() error {
	if r.calls.Add(1) == 1 {
		return errors.New("first cancellation failed")
	}
	return nil
}

type drainableRoutine struct {
	entered       chan struct{}
	release       chan struct{}
	calls         atomic.Int32
	releaseFailed func(context.Context, error) error
}

func (r *drainableRoutine) ReleaseFailedStart(ctx context.Context, cause error) error {
	if r.releaseFailed == nil {
		return errors.New("test release is unavailable")
	}
	return r.releaseFailed(ctx, cause)
}

type retryDrainRoutine struct {
	drainableRoutine
	attempts atomic.Int32
}

// A canceled waiter cannot abandon cleanup, but may observe its completion.
type shutdownDrainRoutine struct{ drainableRoutine }

func (r *shutdownDrainRoutine) CancelAndWait(ctx context.Context) error {
	select {
	case <-r.release:
		return nil
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.drainableRoutine.CancelAndWait(ctx)
}

type failedCompletionRoutine struct {
	drainableRoutine
	complete func(context.Context) error
}

func (r *failedCompletionRoutine) CompleteRestart(ctx context.Context) error {
	return r.complete(ctx)
}

func (r *retryDrainRoutine) CancelAndWait(ctx context.Context) error {
	if r.attempts.Add(1) == 1 {
		return errors.New("temporary cleanup failure")
	}
	return r.drainableRoutine.CancelAndWait(ctx)
}

func (*drainableRoutine) Pause() error   { return nil }
func (*drainableRoutine) Resume() error  { return nil }
func (*drainableRoutine) Restart() error { return nil }
func (r *drainableRoutine) Cancel() error {
	r.calls.Add(1)
	return nil
}
func (r *drainableRoutine) CancelAndWait(ctx context.Context) error {
	if err := r.Cancel(); err != nil {
		return err
	}
	select {
	case r.entered <- struct{}{}:
	default:
	}
	select {
	case <-r.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type serviceWithDaemonHook struct {
	TaskService
	mu             sync.RWMutex
	queryErr       error
	updateErr      error
	updateFn       func(context.Context, []task.DaemonTask, ...Condition) (int, error)
	updateStatusFn func(context.Context, uint64, task.TaskStatus, time.Time, time.Time, ...Condition) (int, error)
	queryCalls     atomic.Int64
}

func (s *serviceWithDaemonHook) QueryDaemonTask(ctx context.Context, conds ...Condition) ([]task.DaemonTask, error) {
	s.queryCalls.Add(1)
	s.mu.RLock()
	queryErr := s.queryErr
	s.mu.RUnlock()
	if queryErr != nil {
		return nil, queryErr
	}
	return s.TaskService.QueryDaemonTask(ctx, conds...)
}

func (s *serviceWithDaemonHook) UpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, conds ...Condition) (int, error) {
	s.mu.RLock()
	updateErr := s.updateErr
	updateFn := s.updateFn
	s.mu.RUnlock()
	if updateFn != nil {
		return updateFn(ctx, tasks, conds...)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if updateErr != nil {
		return 0, updateErr
	}
	return s.TaskService.UpdateDaemonTask(ctx, tasks, conds...)
}

func (s *serviceWithDaemonHook) UpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	conds ...Condition,
) (int, error) {
	s.mu.RLock()
	updateErr := s.updateErr
	updateStatusFn := s.updateStatusFn
	s.mu.RUnlock()
	if updateStatusFn != nil {
		return updateStatusFn(ctx, taskID, status, updateAt, endAt, conds...)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if updateErr != nil {
		return 0, updateErr
	}
	return s.TaskService.UpdateDaemonTaskStatus(
		ctx, taskID, status, updateAt, endAt, conds...)
}

func (s *serviceWithDaemonHook) setQueryErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queryErr = err
}

func (s *serviceWithDaemonHook) setUpdateErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updateErr = err
}

func (s *serviceWithDaemonHook) setUpdateFn(
	fn func(context.Context, []task.DaemonTask, ...Condition) (int, error),
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updateFn = fn
}

func (s *serviceWithDaemonHook) setUpdateStatusFn(
	fn func(context.Context, uint64, task.TaskStatus, time.Time, time.Time, ...Condition) (int, error),
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updateStatusFn = fn
}

func TestDaemonTaskPollResumesAfterTaskFrameworkReenabled(t *testing.T) {
	wasDisabled := taskFrameworkDisabled()
	DebugCtlTaskFramework(true)
	t.Cleanup(func() {
		DebugCtlTaskFramework(wasDisabled)
	})

	r, _ := newDaemonHandleTestRunner(t)
	hook := &serviceWithDaemonHook{TaskService: r.service}
	r.service = hook

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	timerC := make(chan time.Time)
	resetC := make(chan struct{}, 2)
	go func() {
		defer close(done)
		r.pollWithTimer(ctx, timerC, func() {
			resetC <- struct{}{}
		})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("daemon poll did not stop after cancellation")
		}
	}()

	timerC <- time.Now()
	select {
	case <-resetC:
	case <-time.After(time.Second):
		t.Fatal("disabled daemon poll did not reset its timer")
	}
	require.Zero(t, hook.queryCalls.Load())

	DebugCtlTaskFramework(false)
	timerC <- time.Now()
	select {
	case <-resetC:
	case <-time.After(time.Second):
		t.Fatal("enabled daemon poll did not reset its timer")
	}
	require.Positive(t, hook.queryCalls.Load())
}

func daemonTaskMetadata() task.TaskMetadata {
	return task.TaskMetadata{
		ID:       "-",
		Executor: task.TaskCode_TestOnly,
		Options: task.TaskOptions{
			MaxRetryTimes: 0,
			RetryInterval: 0,
			DelayDuration: 0,
			Concurrency:   0,
		},
	}
}

func newDaemonTaskForTest(id uint64, status task.TaskStatus, runner string) task.DaemonTask {
	nowTime := time.Now()
	t := task.DaemonTask{
		ID:         id,
		Metadata:   daemonTaskMetadata(),
		TaskStatus: status,
		TaskRunner: runner,
		CreateAt:   nowTime,
		UpdateAt:   nowTime,
		Details: &task.Details{
			AccountID: 0,
			Account:   "sys",
			Username:  "dump",
			Details: &task.Details_ISCP{
				ISCP: &task.ISCPDetails{TaskName: "test-task"},
			},
		},
	}
	return t
}

// The runner lifecycle tests use memory storage and exercise its scheduling
// contract; catalog atomicity is covered by the real storage tests.
type daemonTestStorage struct{ TaskStorage }

func (s *daemonTestStorage) ClaimCDCRestart(ctx context.Context, claimed task.DaemonTask, previousRunner string, staleBefore time.Time) (bool, error) {
	n, err := s.UpdateDaemonTask(ctx, []task.DaemonTask{claimed},
		WithTaskStatusCond(task.TaskStatus_RestartRequested),
		WithTaskRunnerCond(EQ, previousRunner), WithLastHeartbeat(LE, staleBefore.UnixNano()))
	return n == 1, err
}

func newDaemonHandleTestRunner(t *testing.T) (*taskRunner, TaskStorage) {
	t.Helper()
	store := NewMemTaskStorage()
	s := NewTaskService(runtime.DefaultRuntime(), &daemonTestStorage{TaskStorage: store})
	t.Cleanup(func() {
		require.NoError(t, s.Close())
	})
	r := NewTaskRunner("r1", s, func(string) bool { return true },
		WithRunnerLogger(logutil.GetPanicLoggerWithLevel(zap.DebugLevel)),
		WithRunnerFetchInterval(time.Millisecond)).(*taskRunner)
	return r, store
}

func (r *taskRunner) addDaemonTask(dt *daemonTask) {
	r.registerDaemonTask(dt, dt.task, dt.task.LastHeartbeat)
}

func TestStartTaskHandleBranches(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	hook := &serviceWithDaemonHook{TaskService: r.service}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	dt.Metadata.ID = "start-1"
	dt.LastHeartbeat = time.Now()
	mustAddTestDaemonTask(t, store, 1, dt)

	// last heartbeat is not timeout, local runner should skip starting
	started, err := r.startDaemonTask(context.Background(), &daemonTask{task: dt}, false)
	require.NoError(t, err)
	require.False(t, started)

	// Force the admission update error deterministically. startTask.Handle
	// schedules work asynchronously, so wait for the injected call before
	// restoring the service hook.
	updateAttempted := make(chan struct{})
	hook.setUpdateFn(func(context.Context, []task.DaemonTask, ...Condition) (int, error) {
		close(updateAttempted)
		return 0, errors.New("update failed")
	})
	dt2 := newDaemonTaskForTest(2, task.TaskStatus_Created, "")
	dt2.Metadata.ID = "start-2"
	dt2.LastHeartbeat = time.Time{}
	mustAddTestDaemonTask(t, store, 1, dt2)
	start2 := newStartTask(r, &daemonTask{
		task: dt2,
		executor: func(context.Context, task.Task) error {
			return nil
		},
	})
	require.NoError(t, start2.Handle(context.Background()))
	<-updateAttempted
	hook.setUpdateFn(nil)
	stored := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt2.ID))
	require.Equal(t, task.TaskStatus_Created, stored[0].TaskStatus)
	require.Empty(t, stored[0].Details.Error)

	// run executor and hit setDaemonTaskError branch
	errorPersisted := make(chan struct{})
	hook.setUpdateFn(func(ctx context.Context, tasks []task.DaemonTask, conds ...Condition) (int, error) {
		updated, err := hook.TaskService.UpdateDaemonTask(ctx, tasks, conds...)
		if err == nil && len(tasks) == 1 && tasks[0].Details.Error == "executor failed" {
			close(errorPersisted)
		}
		return updated, err
	})
	dt3 := newDaemonTaskForTest(3, task.TaskStatus_Created, "")
	dt3.Metadata.ID = "start-3"
	mustAddTestDaemonTask(t, store, 1, dt3)
	start3 := newStartTask(r, &daemonTask{
		task: dt3,
		executor: func(context.Context, task.Task) error {
			return errors.New("executor failed")
		},
	})
	require.NoError(t, start3.Handle(context.Background()))
	<-errorPersisted
	hook.setUpdateFn(nil)
	stored = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt3.ID))
	require.Equal(t, task.TaskStatus_Running, stored[0].TaskStatus)
	require.Equal(t, "executor failed", stored[0].Details.Error)
}

func TestStartDaemonTaskPublishesClaimedSnapshot(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	mustAddTestDaemonTask(t, store, 1, dt)

	taskRef := &daemonTask{task: dt}
	started, err := r.startDaemonTask(context.Background(), taskRef, false)
	require.NoError(t, err)
	require.True(t, started)
	require.Equal(t, task.TaskStatus_Running, taskRef.task.TaskStatus)
	require.Equal(t, r.runnerID, taskRef.task.TaskRunner)
	require.False(t, taskRef.task.LastHeartbeat.IsZero())

	published, ok := r.getDaemonTask(dt.ID)
	require.True(t, ok)
	require.Same(t, taskRef, published)
}

func TestDaemonClaimWaitsForSupersededLocalInvocation(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	foreign := newDaemonTaskForTest(1, task.TaskStatus_Running, "other-cn")
	foreign.Metadata.ID = "superseded-local-invocation"
	foreign.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Minute)
	mustAddTestDaemonTask(t, store, 1, foreign)

	old := foreign
	old.TaskRunner = r.runnerID
	previous := &daemonTask{task: old, done: make(chan struct{})}
	routine := newMockActiveRoutine()
	var active ActiveRoutine = routine
	previous.activeRoutine.Store(&active)
	canceled := make(chan struct{})
	var cancelPrevious sync.Once
	previous.cancel = func() { cancelPrevious.Do(func() { close(canceled) }) }
	r.addDaemonTask(previous)

	finished := make(chan struct{})
	var finishPrevious sync.Once
	t.Cleanup(func() { finishPrevious.Do(func() { close(previous.done) }) })
	go func() {
		defer close(finished)
		claimed, err := r.startDaemonTask(context.Background(), &daemonTask{task: foreign}, false)
		assert.NoError(t, err)
		assert.False(t, claimed)
	}()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("superseded invocation was not canceled")
	}
	current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, foreign.ID))
	require.Equal(t, "other-cn", current[0].TaskRunner)
	claimed, err := r.startDaemonTask(context.Background(), &daemonTask{task: foreign}, false)
	require.NoError(t, err)
	require.False(t, claimed)

	finishPrevious.Do(func() { close(previous.done) })
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("superseded invocation was not joined")
	}
	select {
	case <-routine.cancelC:
	default:
		t.Fatal("superseded active routine was not stopped")
	}
	claimed, err = r.startDaemonTask(context.Background(), &daemonTask{task: foreign}, false)
	require.NoError(t, err)
	require.True(t, claimed)
	current = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, foreign.ID))
	require.Equal(t, r.runnerID, current[0].TaskRunner)
}

func TestDaemonClaimRechecksSupersededOwner(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	local := newDaemonTaskForTest(1, task.TaskStatus_Running, r.runnerID)
	local.Metadata.ID = "stale-foreign-snapshot"
	mustAddTestDaemonTask(t, store, 1, local)
	previous := &daemonTask{task: local, done: make(chan struct{})}
	routine := newMockActiveRoutine()
	var active ActiveRoutine = routine
	previous.activeRoutine.Store(&active)
	r.addDaemonTask(previous)

	stale := local
	stale.TaskRunner = "other-cn"
	claimed, err := r.startDaemonTask(context.Background(), &daemonTask{task: stale}, false)
	require.NoError(t, err)
	require.False(t, claimed)
	select {
	case <-routine.cancelC:
		t.Fatal("a stale foreign snapshot canceled the current local owner")
	default:
	}
}

func TestUnregisteredRunnerDoesNotClaimDaemonTask(t *testing.T) {
	unsupported, store := newDaemonHandleTestRunner(t)
	compatible := NewTaskRunner("compatible-cn", unsupported.service, func(string) bool { return true }).(*taskRunner)
	t.Cleanup(compatible.stopper.Stop)
	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	dt.Metadata.ID = "unregistered-iscp"
	dt.Metadata.Executor = task.TaskCode_ISCPExecutor
	mustAddTestDaemonTask(t, store, 1, dt)

	unsupported.dispatchTaskHandle(t.Context())
	select {
	case <-unsupported.pendingTaskHandle:
		t.Fatal("runner without the executor queued a claim")
	default:
	}
	current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Created, current[0].TaskStatus)
	require.Empty(t, current[0].TaskRunner)

	started := make(chan struct{})
	compatible.RegisterExecutor(task.TaskCode_ISCPExecutor, func(ctx context.Context, _ task.Task) error {
		close(started)
		<-ctx.Done()
		return nil
	})
	compatible.dispatchTaskHandle(t.Context())
	select {
	case handler := <-compatible.pendingTaskHandle:
		require.NoError(t, handler.Handle(t.Context()))
	case <-time.After(5 * time.Second):
		t.Fatal("compatible runner did not queue the task")
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("compatible runner did not claim the task")
	}
	current = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, "compatible-cn", current[0].TaskRunner)
}

func TestHeartbeatStopsSupersededInvocation(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	foreign := newDaemonTaskForTest(1, task.TaskStatus_Running, "other-cn")
	foreign.Metadata.ID = "heartbeat-superseded"
	foreign.LastHeartbeat = time.Unix(1, 0)
	mustAddTestDaemonTask(t, store, 1, foreign)

	old := foreign
	old.TaskRunner = r.runnerID
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	previous := &daemonTask{task: old, done: make(chan struct{}), cancel: cancel}
	r.addDaemonTask(previous)
	var finish sync.Once
	t.Cleanup(func() { finish.Do(func() { close(previous.done) }); r.stopper.Stop() })

	r.doSendHeartbeat(t.Context())
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("superseded invocation was not canceled")
	}
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, foreign.ID))
	require.Equal(t, foreign.LastHeartbeat, got[0].LastHeartbeat)
	finish.Do(func() { close(previous.done) })
	require.Eventually(t, func() bool {
		_, ok := r.getDaemonTask(foreign.ID)
		return !ok
	}, 5*time.Second, time.Millisecond)
}

func TestSupersededInvocationStopsLateAttachedRoutine(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	dt.Metadata.ID = "late-attached-routine"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.TaskType = task.TaskType_CreateCdc
	mustAddTestDaemonTask(t, store, 1, dt)

	started := make(chan struct{})
	routine := newMockActiveRoutine()
	reference := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
		close(started)
		<-ctx.Done()
		return r.Attach(context.Background(), dt.ID, routine)
	}}
	t.Cleanup(r.stopper.Stop)
	require.NoError(t, newStartTask(r, reference).Handle(t.Context()))
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not start")
	}
	current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	current[0].TaskRunner = "other-cn"
	mustUpdateTestDaemonTask(t, store, 1, current)
	stopped := make(chan struct{})
	go func() { r.stopSupersededDaemonTask(t.Context(), reference); close(stopped) }()
	select {
	case <-routine.cancelC:
	case <-time.After(5 * time.Second):
		t.Fatal("late-attached routine was not stopped")
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("superseded invocation did not finish")
	}
	_, ok := r.getDaemonTask(dt.ID)
	require.False(t, ok)
}

func TestSupersededInvocationRetriesFailedRoutineCleanup(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	t.Cleanup(r.stopper.Stop)
	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	dt.Metadata.ID = "failed-routine-cleanup"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.TaskType = task.TaskType_CreateCdc
	mustAddTestDaemonTask(t, store, 1, dt)
	started := make(chan struct{})
	routine := &retryCancelRoutine{}
	reference := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
		if err := r.Attach(ctx, dt.ID, routine); err != nil {
			return err
		}
		close(started)
		<-ctx.Done()
		return nil
	}}
	require.NoError(t, newStartTask(r, reference).Handle(t.Context()))
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not attach")
	}
	current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	current[0].TaskRunner = "other-cn"
	mustUpdateTestDaemonTask(t, store, 1, current)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r.stopSupersededDaemonTask(ctx, reference)
	require.NoError(t, ctx.Err())
	require.Equal(t, int32(2), routine.calls.Load())
	_, ok := r.getDaemonTask(dt.ID)
	require.False(t, ok)
}

func TestSupersededInvocationRetainsAdmissionUntilReplacementStops(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	t.Cleanup(r.stopper.Stop)
	foreign := newDaemonTaskForTest(1, task.TaskStatus_Running, "other-cn")
	foreign.Metadata.ID = "replacement-still-draining"
	foreign.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Minute)
	mustAddTestDaemonTask(t, store, 1, foreign)

	old := foreign
	old.TaskRunner = r.runnerID
	previous := &daemonTask{task: old, done: make(chan struct{}), cancel: func() {}}
	close(previous.done) // The original paused invocation has returned.
	routine := &drainableRoutine{entered: make(chan struct{}, 1), release: make(chan struct{})}
	var active ActiveRoutine = routine
	previous.activeRoutine.Store(&active)
	release := sync.OnceFunc(func() { close(routine.release) })
	defer release()
	r.addDaemonTask(previous)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan struct{})
	require.NoError(t, r.stopper.RunTask(func(context.Context) {
		defer close(finished)
		r.stopSupersededDaemonTask(ctx, previous)
	}))
	select {
	case <-routine.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("routine was not asked to drain")
	}
	claimed, err := r.startDaemonTask(t.Context(), &daemonTask{task: foreign}, false)
	require.NoError(t, err)
	require.False(t, claimed, "a replacement cannot reuse the local ID while the old child is active")
	cancel()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("canceled drain did not return")
	}
	_, exists := r.getDaemonTask(foreign.ID)
	require.True(t, exists, "a canceled drain must retain local admission for retry")

	release()
	// Once ownership has been revoked, a later heartbeat must retry a failed
	// join without waiting for a stale foreign task to be dispatched again.
	r.doSendHeartbeat(t.Context())
	require.Eventually(t, func() bool {
		_, exists := r.getDaemonTask(foreign.ID)
		return !exists
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, int32(2), routine.calls.Load())
	claimed, err = r.startDaemonTask(t.Context(), &daemonTask{task: foreign}, false)
	require.NoError(t, err)
	require.True(t, claimed)
}

type readerJoinRoutine struct {
	drainableRoutine
	joins chan context.Context
}

func (r *readerJoinRoutine) CancelAndWait(ctx context.Context) error {
	r.joins <- ctx
	return r.drainableRoutine.CancelAndWait(ctx)
}

func TestTaskRunnerStopWithFullDaemonQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, store := newDaemonHandleTestRunner(t)
		r.pendingTaskHandle = make(chan TaskHandler, 1)
		first := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, r.runnerID)
		second := newDaemonTaskForTest(2, task.TaskStatus_CancelRequested, r.runnerID)
		first.Metadata.ID, second.Metadata.ID = "cancel-1", "cancel-2"
		mustAddTestDaemonTask(t, store, 2, first, second)

		// Model a consumer that has already exited. The second send must block
		// until Stop cancels the dispatcher, not drop work or require a receiver.
		r.started.Store(true)
		dispatched := make(chan struct{})
		require.NoError(t, r.stopper.RunNamedTask("poll", func(ctx context.Context) {
			defer close(dispatched)
			r.dispatchTaskHandle(ctx)
		}))
		synctest.Wait()
		require.Len(t, r.pendingTaskHandle, 1)
		select {
		case <-dispatched:
			t.Fatal("dispatch dropped a request before cancellation")
		default:
		}

		watchdog := time.AfterFunc(time.Second, func() {
			t.Error("Stop blocked on the full daemon queue")
			<-r.pendingTaskHandle // Unblock the sender on regression.
		})
		defer watchdog.Stop()
		require.NoError(t, r.Stop())
	})
}

func TestTaskRunnerStopJoinsCDCReaders(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replacement bool
		timedOut    bool
	}{
		{name: "initial Start"},
		{name: "replacement after initial Start exited", replacement: true},
		{name: "control waiter timed out", replacement: true, timedOut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newDaemonHandleTestRunner(t)
			t.Cleanup(r.stopper.Stop)
			dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
			dt.Metadata.ID = "shutdown-reader-join"
			dt.Metadata.Executor = task.TaskCode_InitCdc
			dt.TaskType = task.TaskType_CreateCdc
			mustAddTestDaemonTask(t, store, 1, dt)

			routine := &readerJoinRoutine{
				drainableRoutine: drainableRoutine{release: make(chan struct{})},
				joins:            make(chan context.Context, 4),
			}
			release := sync.OnceFunc(func() { close(routine.release) })
			t.Cleanup(release)
			attached := make(chan TaskExecutorTaskScheduler, 1)
			ref := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
				if err := r.Attach(ctx, dt.ID, routine); err != nil {
					return err
				}
				attached <- TaskExecutorTaskSchedulerFromContext(ctx)
				if !tc.replacement {
					<-ctx.Done()
				}
				return nil
			}}
			require.NoError(t, newStartTask(r, ref).Handle(t.Context()))
			var schedule TaskExecutorTaskScheduler
			select {
			case schedule = <-attached:
			case <-time.After(5 * time.Second):
				t.Fatal("executor did not attach")
			}
			startExited := ref.done
			if tc.replacement {
				select {
				case <-ref.done:
				case <-time.After(5 * time.Second):
					t.Fatal("initial Start did not exit")
				}
				startExited = make(chan struct{})
				require.NoError(t, schedule("replacement", func(ctx context.Context) {
					<-ctx.Done()
					close(startExited)
				}))
			}
			if tc.timedOut {
				r.options.fetchTimeout = -time.Second
				require.ErrorIs(t, r.stopLocalRoutine(t.Context(), ref), context.DeadlineExceeded)
				<-routine.joins
			}

			r.started.Store(true)
			stopped := make(chan error, 1)
			go func() { stopped <- r.Stop() }()
			select {
			case ctx := <-routine.joins:
				require.Nil(t, ctx.Done(), "final join must outlive stopper cancellation and control deadlines")
			case err := <-stopped:
				t.Fatalf("Stop returned without joining readers: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("final reader join did not start")
			}
			select {
			case <-startExited:
			default:
				t.Fatal("final join ran before Start exited")
			}
			require.True(t, r.daemonTasks.TryLock(), "join must not hold the task registry lock")
			current := r.daemonTasks.m[dt.ID]
			r.daemonTasks.Unlock()
			require.Same(t, ref, current)
			select {
			case err := <-stopped:
				t.Fatalf("Stop returned before readers were released: %v", err)
			default:
			}
			release()
			select {
			case err := <-stopped:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("Stop did not finish after readers were released")
			}
			require.NoError(t, r.Stop())
			require.Empty(t, routine.joins, "shutdown must not repeat a completed join")
			_, exists := r.getDaemonTask(dt.ID)
			require.False(t, exists)
		})
	}
}

func TestTaskRunnerStopJoinsExecutorReplacementTask(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	dt.Metadata.ID = "executor-replacement-owner"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	mustAddTestDaemonTask(t, store, 1, dt)

	executorCtx := make(chan context.Context, 1)
	start := newStartTask(r, &daemonTask{
		task: dt,
		executor: func(ctx context.Context, _ task.Task) error {
			executorCtx <- ctx
			return nil
		},
	})
	require.NoError(t, start.Handle(context.Background()))

	var ctx context.Context
	select {
	case ctx = <-executorCtx:
	case <-time.After(time.Second):
		t.Fatal("task executor did not receive its runner-owned context")
	}
	scheduler := TaskExecutorTaskSchedulerFromContext(ctx)
	require.NotNil(t, scheduler)

	started := make(chan struct{})
	cancelObserved := make(chan struct{})
	releaseCleanup := make(chan struct{})
	require.NoError(t, scheduler("replacement-cleanup", func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		close(cancelObserved)
		<-releaseCleanup
	}))
	<-started

	// Stop normally runs only after Start. Marking the runner started here keeps
	// this focused test independent of its polling workers while exercising the
	// exact production Stop path and stopper ownership.
	r.started.Store(true)
	stopDone := make(chan error, 1)
	go func() { stopDone <- r.Stop() }()
	select {
	case <-cancelObserved:
	case <-time.After(time.Second):
		t.Fatal("task runner stop did not cancel the replacement")
	}
	select {
	case err := <-stopDone:
		t.Fatalf("task runner stop returned before replacement cleanup: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	close(releaseCleanup)
	select {
	case err := <-stopDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("task runner stop did not join replacement cleanup")
	}
}

func TestResumeTaskHandleBranchesDirect(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	hook := &serviceWithDaemonHook{TaskService: r.service}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_ResumeRequested, r.runnerID)
	dt.Metadata.ID = "resume-1"
	mustAddTestDaemonTask(t, store, 1, dt)
	h := newResumeTask(r, &daemonTask{task: dt})

	hook.setQueryErr(errors.New("query failed"))
	require.Error(t, h.Handle(context.Background()))
	hook.setQueryErr(nil)

	mustDeleteTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Error(t, h.Handle(context.Background()))
	mustAddTestDaemonTask(t, store, 1, dt)

	dt.TaskRunner = "r2"
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.Error(t, h.Handle(context.Background()))

	dt.TaskRunner = r.runnerID
	dt.TaskStatus = task.TaskStatus_Created
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, h.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_Running
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, h.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_ResumeRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	hook.setUpdateErr(errors.New("update failed"))
	require.Error(t, h.Handle(context.Background()))
	hook.setUpdateErr(nil)

	require.Error(t, h.Handle(context.Background()))
}

func TestRestartTaskHandleBranchesDirect(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	hook := &serviceWithDaemonHook{TaskService: r.service}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, r.runnerID)
	dt.Metadata.ID = "restart-1"
	mustAddTestDaemonTask(t, store, 1, dt)
	taskRef := &daemonTask{task: dt}
	h := newRestartTask(r, taskRef)

	hook.setQueryErr(errors.New("query failed"))
	require.Error(t, h.Handle(context.Background()))
	hook.setQueryErr(nil)

	mustDeleteTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Error(t, h.Handle(context.Background()))
	mustAddTestDaemonTask(t, store, 1, dt)

	dt.TaskStatus = task.TaskStatus_Running
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, h.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_Created
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, h.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_RestartRequested
	dt.TaskRunner = "r2"
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.Error(t, h.Handle(context.Background()))

	dt.TaskRunner = r.runnerID
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	hook.setUpdateErr(errors.New("update failed"))
	require.Error(t, h.Handle(context.Background()))
	hook.setUpdateErr(nil)

	require.Error(t, h.Handle(context.Background()))

	restartErr := errors.New("restart failed")
	ar := ActiveRoutine(&mockErrActiveRoutine{restartErr: restartErr})
	taskRef.activeRoutine.Store(&ar)
	dt.TaskStatus = task.TaskStatus_RestartRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.ErrorContains(t, h.Handle(context.Background()), "CDC restart failed")
	got, err := r.service.QueryDaemonTask(context.Background(), WithTaskIDCond(EQ, dt.ID))
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, task.TaskStatus_RestartRequested, got[0].TaskStatus,
		"a failed replacement must remain retryable instead of being advertised as running")
}

func TestRestartTaskDoesNotOverwriteSupersedingControlRequest(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, r.runnerID)
	dt.Metadata.ID = "restart-cas"
	mustAddTestDaemonTask(t, store, 1, dt)

	taskRef := &daemonTask{task: dt}
	ar := ActiveRoutine(&mockFuncActiveRoutine{restart: func() error {
		current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
		require.Len(t, current, 1)
		current[0].TaskStatus = task.TaskStatus_CancelRequested
		mustUpdateTestDaemonTask(t, store, 1, current)
		return nil
	}})
	taskRef.activeRoutine.Store(&ar)

	require.NoError(t, newRestartTask(r, taskRef).Handle(context.Background()))
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, got, 1)
	assert.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
}

func TestRestartTaskUsesFreshContextForStatusUpdate(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	hook := &serviceWithDaemonHook{TaskService: r.service}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, r.runnerID)
	dt.Metadata.ID = "restart-fresh-update-context"
	mustAddTestDaemonTask(t, store, 1, dt)

	ctx, cancel := context.WithCancel(context.Background())
	taskRef := &daemonTask{task: dt}
	ar := ActiveRoutine(&mockFuncActiveRoutine{restart: func() error {
		// Deterministically model the initial five-second handler budget
		// expiring while a valid two-phase restart is still completing.
		cancel()
		return nil
	}})
	taskRef.activeRoutine.Store(&ar)

	require.NoError(t, newRestartTask(r, taskRef).Handle(ctx))
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, got, 1)
	assert.Equal(t, task.TaskStatus_Running, got[0].TaskStatus)
}

func TestRestartStartFailureReleasesClaimForRetry(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
	dt.Metadata.ID = "restart-release-failed-claim"
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)

	startErr := errors.New("catalog transition unavailable")
	var restartAdmission atomic.Bool
	require.NoError(t, newRestartStartTask(r, &daemonTask{
		task: dt,
		executor: func(ctx context.Context, _ task.Task) error {
			restartAdmission.Store(IsRestartAdmission(ctx))
			return startErr
		},
	}).Handle(context.Background()))

	require.Eventually(t, func() bool {
		got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
		return len(got) == 1 &&
			got[0].TaskStatus == task.TaskStatus_RestartRequested &&
			got[0].TaskRunner == "" &&
			got[0].LastHeartbeat.IsZero() &&
			got[0].Details.Error == "CDC restart startup failed"
	}, time.Second, time.Millisecond)
	require.True(t, restartAdmission.Load())
}

func TestRestartStartFailureKeepsClaimUntilRoutineDrains(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	r.options.retryInterval = time.Millisecond
	t.Cleanup(r.stopper.Stop)
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
	dt.Metadata.ID = "restart-failure-drain"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.TaskType = task.TaskType_CreateCdc
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)
	routine := &retryDrainRoutine{drainableRoutine: drainableRoutine{
		entered: make(chan struct{}, 1), release: make(chan struct{}),
	}}
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(routine.release) }) })
	ref := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
		if err := r.Attach(ctx, dt.ID, routine); err != nil {
			return err
		}
		return errors.New("catalog transition unavailable")
	}}
	routine.releaseFailed = func(context.Context, error) error {
		r.releaseRestartClaim(ref, errors.New("catalog transition unavailable"))
		return nil
	}
	require.NoError(t, newRestartStartTask(r, ref).Handle(t.Context()))
	select {
	case <-routine.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("failed executor was not retried and drained")
	}
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Running, got[0].TaskStatus)
	require.Equal(t, r.runnerID, got[0].TaskRunner)
	current, exists := r.getDaemonTask(dt.ID)
	require.True(t, exists)
	require.Same(t, ref, current)
	claimed, err := r.startDaemonTask(t.Context(), &daemonTask{task: got[0]}, true)
	require.NoError(t, err)
	require.False(t, claimed, "the same CN must not reuse the task while cleanup is active")

	release.Do(func() { close(routine.release) })
	require.Eventually(t, func() bool {
		rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
		_, exists := r.getDaemonTask(dt.ID)
		return !exists && rows[0].TaskStatus == task.TaskStatus_RestartRequested && rows[0].TaskRunner == ""
	}, 5*time.Second, time.Millisecond)
	<-ref.done
	require.Equal(t, int32(2), routine.attempts.Load(), "one retry, no additional join in the executor defer")
}

func TestCDCRestartFactoryFailureDoesNotReleaseUnattachedClaim(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	t.Cleanup(r.stopper.Stop)
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "old-cn")
	dt.Metadata.ID = "restart-before-attachment"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.TaskType = task.TaskType_CreateCdc
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)
	failed := make(chan struct{})
	ref := &daemonTask{task: dt, executor: func(context.Context, task.Task) error {
		close(failed)
		return errors.New("factory failed before attachment")
	}}
	require.NoError(t, newRestartStartTask(r, ref).Handle(t.Context()))
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("factory did not run")
	}
	require.Eventually(t, func() bool {
		_, exists := r.getDaemonTask(dt.ID)
		return !exists
	}, time.Second, time.Millisecond)
	rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Running, rows[0].TaskStatus)
	require.Equal(t, r.runnerID, rows[0].TaskRunner)
}

func TestRunnerStopUnblocksFullCompletionQueue(t *testing.T) {
	r, _ := newDaemonHandleTestRunner(t)
	r.started.Store(true)
	r.doneC = make(chan runningTask, 1)
	consumerStopped := make(chan struct{})
	require.NoError(t, r.stopper.RunTask(func(ctx context.Context) {
		defer close(consumerStopped)
		r.done(ctx)
	}))
	r.RegisterExecutor(task.TaskCode_TestOnly, func(context.Context, task.Task) error {
		<-consumerStopped
		r.doneC <- runningTask{}
		return nil
	})
	r.runTask(t.Context(), runningTask{
		ctx: t.Context(), task: task.AsyncTask{Metadata: task.TaskMetadata{Executor: task.TaskCode_TestOnly}},
	})
	stopped := make(chan error, 1)
	go func() { stopped <- r.Stop() }()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		// Release the producer if it regressed to an unconditional send.
		select {
		case <-r.doneC:
		default:
		}
		t.Fatal("runner stop blocked on full completion queue")
	}
}

func TestRunnerStopUnblocksFullDaemonQueue(t *testing.T) {
	r, _ := newDaemonHandleTestRunner(t)
	r.started.Store(true)
	handler := newCancelTask(r, 1)
	for i := 0; i < cap(r.pendingTaskHandle); i++ {
		r.pendingTaskHandle <- handler
	}
	// Also release a blocked sender if cancellation regresses.
	defer func() { <-r.pendingTaskHandle }()
	sending := make(chan struct{})
	enqueued := make(chan bool, 1)
	require.NoError(t, r.stopper.RunTask(func(ctx context.Context) {
		close(sending)
		enqueued <- r.enqueue(ctx, handler)
	}))
	<-sending
	stopped := make(chan error, 1)
	go func() { stopped <- r.Stop() }()
	select {
	case err := <-stopped:
		require.NoError(t, err)
		require.False(t, <-enqueued)
	case <-time.After(5 * time.Second):
		t.Fatal("runner stop blocked on full daemon queue")
	}
}

// A successful CDC executor invocation can return while retaining its
// routine. Model the state after a resumed reader has begun its rollback.
func TestRunnerStopDrainsRetainedCDCRoutine(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_Running, r.runnerID)
	dt.TaskType = task.TaskType_CreateCdc
	mustAddTestDaemonTask(t, store, 1, dt)
	r.addDaemonTask(&daemonTask{task: dt})
	routine := &drainableRoutine{entered: make(chan struct{}, 1), release: make(chan struct{})}
	require.NoError(t, r.Attach(t.Context(), dt.ID, routine))
	r.started.Store(true)
	release := sync.OnceFunc(func() { close(routine.release) })
	defer release()
	stopped := make(chan error, 1)
	go func() { stopped <- r.Stop() }()
	select {
	case <-routine.entered:
	case err := <-stopped:
		t.Fatalf("runner stopped before joining retained CDC reader: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not start reader cleanup")
	}
	require.True(t, r.daemonTasks.TryLock(), "cleanup held the daemon task map lock")
	retained := r.daemonTasks.m[dt.ID]
	r.daemonTasks.Unlock()
	require.NotNil(t, retained)
	select {
	case err := <-stopped:
		t.Fatalf("runner stopped while reader cleanup was blocked: %v", err)
	default:
	}
	release()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not finish after reader cleanup")
	}
	_, held := r.getDaemonTask(dt.ID)
	require.False(t, held)
	rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Running, rows[0].TaskStatus)
	require.Equal(t, r.runnerID, rows[0].TaskRunner)
}

func TestRestartStartFailureDrainsDuringShutdown(t *testing.T) {
	for _, tc := range []struct {
		name       string
		supersede  task.TaskStatus
		owner      string
		wantStatus task.TaskStatus
		wantOwner  string
	}{
		{name: "retry", wantStatus: task.TaskStatus_RestartRequested},
		{name: "successor", supersede: task.TaskStatus_Running, owner: "r2", wantStatus: task.TaskStatus_Running, wantOwner: "r2"},
		{name: "pause", supersede: task.TaskStatus_PauseRequested, owner: "r1", wantStatus: task.TaskStatus_PauseRequested, wantOwner: "r1"},
		{name: "cancel", supersede: task.TaskStatus_CancelRequested, owner: "r1", wantStatus: task.TaskStatus_CancelRequested, wantOwner: "r1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newDaemonHandleTestRunner(t)
			dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
			dt.Metadata.ID = "restart-shutdown-" + tc.name
			dt.Metadata.Executor = task.TaskCode_InitCdc
			dt.TaskType = task.TaskType_CreateCdc
			dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
			mustAddTestDaemonTask(t, store, 1, dt)

			routine := &shutdownDrainRoutine{drainableRoutine: drainableRoutine{
				entered: make(chan struct{}, 1), release: make(chan struct{}),
			}}
			var release sync.Once
			t.Cleanup(r.stopper.Stop)
			t.Cleanup(func() { release.Do(func() { close(routine.release) }) })
			factoryEntered, returnFailure, stopping := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var fail sync.Once
			proceed := func() { fail.Do(func() { close(returnFailure) }) }
			t.Cleanup(proceed)
			ref := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
				if err := r.Attach(ctx, dt.ID, routine); err != nil {
					return err
				}
				schedule := TaskExecutorTaskSchedulerFromContext(ctx)
				if err := schedule("test-owned-cleanup", func(ctx context.Context) {
					<-ctx.Done()
					close(stopping)
					<-routine.release
				}); err != nil {
					return err
				}
				close(factoryEntered)
				<-returnFailure
				return errors.New("catalog transition unavailable")
			}}
			routine.releaseFailed = func(context.Context, error) error {
				r.releaseRestartClaim(ref, errors.New("catalog transition unavailable"))
				return nil
			}
			require.NoError(t, newRestartStartTask(r, ref).Handle(t.Context()))
			select {
			case <-factoryEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("executor did not attach")
			}
			stopped := make(chan struct{})
			go func() { r.stopper.Stop(); close(stopped) }()
			select {
			case <-stopping:
			case <-time.After(5 * time.Second):
				t.Fatal("stopper did not cancel its tasks")
			}
			proceed()
			select {
			case <-routine.entered:
			case <-ref.done:
				t.Fatal("restart owner returned before cleanup was drained")
			case <-time.After(5 * time.Second):
				t.Fatal("cleanup did not start")
			}
			rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
			require.Equal(t, task.TaskStatus_Running, rows[0].TaskStatus)
			require.Equal(t, r.runnerID, rows[0].TaskRunner)
			if tc.owner != "" {
				rows[0].TaskStatus, rows[0].TaskRunner = tc.supersede, tc.owner
				mustUpdateTestDaemonTask(t, store, 1, rows)
			}
			release.Do(func() { close(routine.release) })
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("stopper did not join cleanup")
			}
			rows = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
			require.Equal(t, tc.wantStatus, rows[0].TaskStatus)
			require.Equal(t, tc.wantOwner, rows[0].TaskRunner)
		})
	}
}

func TestFailedDrainPreservesCleanupErrorDuringShutdown(t *testing.T) {
	r, _ := newDaemonHandleTestRunner(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	routine := &retryDrainRoutine{}
	err := r.waitFailedRoutine(ctx, 1, routine)
	require.EqualError(t, err, "temporary cleanup failure")
	require.Equal(t, int32(1), routine.attempts.Load())
}

func TestFailedDrainDoesNotReleaseClaimDuringShutdown(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	t.Cleanup(r.stopper.Stop)
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
	dt.Metadata.ID = "restart-shutdown-failed-drain"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.TaskType = task.TaskType_CreateCdc
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)
	routine := &retryDrainRoutine{}
	entered, stopping, returnFailure := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var fail sync.Once
	proceed := func() { fail.Do(func() { close(returnFailure) }) }
	t.Cleanup(proceed)
	ref := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
		if err := r.Attach(ctx, dt.ID, routine); err != nil {
			return err
		}
		if err := TaskExecutorTaskSchedulerFromContext(ctx)("test-observe-stop", func(ctx context.Context) {
			<-ctx.Done()
			close(stopping)
		}); err != nil {
			return err
		}
		close(entered)
		<-returnFailure
		return errors.New("startup failed")
	}}
	require.NoError(t, newRestartStartTask(r, ref).Handle(t.Context()))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not attach")
	}
	r.started.Store(true)
	stopped := make(chan error, 1)
	go func() { stopped <- r.Stop() }()
	select {
	case <-stopping:
	case <-time.After(5 * time.Second):
		t.Fatal("stopper did not cancel its tasks")
	}
	proceed()
	select {
	case err := <-stopped:
		require.ErrorContains(t, err, "temporary cleanup failure")
	case <-time.After(5 * time.Second):
		t.Fatal("runner retried failed cleanup during shutdown")
	}
	rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Running, rows[0].TaskStatus)
	require.Equal(t, r.runnerID, rows[0].TaskRunner)
	current, exists := r.getDaemonTask(dt.ID)
	require.True(t, exists)
	require.Same(t, ref, current)
	require.Equal(t, int32(1), routine.attempts.Load(), "failed cleanup must not be immediately restarted")
}

func TestRestartStartFailureDoesNotReleaseSupersedingControlRequest(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	claimed := newDaemonTaskForTest(1, task.TaskStatus_Running, r.runnerID)
	claimed.Metadata.ID = "restart-failed-claim-cas"
	mustAddTestDaemonTask(t, store, 1, claimed)

	superseding := claimed
	superseding.TaskStatus = task.TaskStatus_CancelRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{superseding})

	r.releaseRestartClaim(
		&daemonTask{task: claimed},
		errors.New("catalog transition unavailable"),
	)
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, claimed.ID))
	require.Len(t, got, 1)
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
	require.Equal(t, r.runnerID, got[0].TaskRunner)
}

func TestFailedRestartCompletionDrainsBeforeRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status task.TaskStatus
	}{
		{name: "committed but acknowledgement lost", status: task.TaskStatus_Running},
		{name: "new restart", status: task.TaskStatus_RestartRequested},
		{name: "pause", status: task.TaskStatus_PauseRequested},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store := newDaemonHandleTestRunner(t)
			t.Cleanup(r.stopper.Stop)
			dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, r.runnerID)
			dt.Metadata.ID = "restart-completion-" + tc.name
			dt.Metadata.Executor = task.TaskCode_InitCdc
			dt.TaskType = task.TaskType_CreateCdc
			mustAddTestDaemonTask(t, store, 1, dt)
			routine := &failedCompletionRoutine{drainableRoutine: drainableRoutine{
				entered: make(chan struct{}, 1), release: make(chan struct{}),
			}}
			var release sync.Once
			t.Cleanup(func() { release.Do(func() { close(routine.release) }) })
			routine.complete = func(ctx context.Context) error {
				_, err := r.service.UpdateDaemonTaskStatus(ctx, dt.ID, tc.status, time.Now(), time.Time{}, WithTaskStatusCond(task.TaskStatus_RestartRequested))
				if err != nil {
					return err
				}
				return errors.New("completion result unavailable")
			}
			_, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			ref := &daemonTask{task: dt, cancel: cancel}
			active := ActiveRoutine(routine)
			ref.activeRoutine.Store(&active)
			r.addDaemonTask(ref)
			require.Error(t, newRestartTask(r, ref).Handle(t.Context()))
			select {
			case <-routine.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("failed completion did not start cleanup")
			}
			current, exists := r.getDaemonTask(dt.ID)
			require.True(t, exists)
			require.Same(t, ref, current)
			release.Do(func() { close(routine.release) })
			require.Eventually(t, func() bool {
				_, exists := r.getDaemonTask(dt.ID)
				return !exists
			}, 5*time.Second, time.Millisecond)
			rows := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
			require.Equal(t, tc.status, rows[0].TaskStatus)
			require.Equal(t, r.runnerID, rows[0].TaskRunner)
		})
	}
}

func TestFailedRestartCompletionJoinsWhenStopperRejectsChild(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	r.stopper.Stop()
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, r.runnerID)
	dt.Metadata.ID = "restart-completion-shutdown"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.TaskType = task.TaskType_CreateCdc
	mustAddTestDaemonTask(t, store, 1, dt)
	routine := &failedCompletionRoutine{drainableRoutine: drainableRoutine{
		entered: make(chan struct{}, 1), release: make(chan struct{}),
	}, complete: func(context.Context) error { return errors.New("completion unavailable") }}
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(routine.release) }) })
	_, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ref := &daemonTask{task: dt, cancel: cancel}
	active := ActiveRoutine(routine)
	ref.activeRoutine.Store(&active)
	r.addDaemonTask(ref)
	done := make(chan error, 1)
	go func() { done <- newRestartTask(r, ref).Handle(t.Context()) }()
	select {
	case <-routine.entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not take ownership of rejected cleanup")
	}
	_, exists := r.getDaemonTask(dt.ID)
	require.True(t, exists)
	release.Do(func() { close(routine.release) })
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("handler did not finish after cleanup completed")
	}
	_, exists = r.getDaemonTask(dt.ID)
	require.False(t, exists)
}

func TestPauseAndCancelTaskHandleBranchesDirect(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	hook := &serviceWithDaemonHook{TaskService: r.service}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_PauseRequested, r.runnerID)
	dt.Metadata.ID = "pause-cancel-1"
	mustAddTestDaemonTask(t, store, 1, dt)
	taskRef := &daemonTask{task: dt}
	r.addDaemonTask(taskRef)

	pauseH := newPauseTask(r, taskRef)
	cancelH := newCancelTask(r, taskRef.task.ID)

	hook.setQueryErr(errors.New("query failed"))
	require.Error(t, pauseH.Handle(context.Background()))
	require.Error(t, cancelH.Handle(context.Background()))
	hook.setQueryErr(nil)

	mustDeleteTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Error(t, pauseH.Handle(context.Background()))
	require.Error(t, cancelH.Handle(context.Background()))
	mustAddTestDaemonTask(t, store, 1, dt)

	dt.TaskStatus = task.TaskStatus_Running
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, pauseH.Handle(context.Background()))
	require.NoError(t, cancelH.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_Paused
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, pauseH.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_Canceled
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.NoError(t, cancelH.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_PauseRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	hook.setUpdateErr(errors.New("update failed"))
	require.Error(t, pauseH.Handle(context.Background()))
	hook.setUpdateErr(nil)
	require.Error(t, pauseH.Handle(context.Background()))

	dt.TaskStatus = task.TaskStatus_CancelRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	cancelRoutine := newMockActiveRoutine()
	activeCancelRoutine := ActiveRoutine(cancelRoutine)
	taskRef.activeRoutine.Store(&activeCancelRoutine)
	hook.setUpdateErr(errors.New("update failed"))
	require.Error(t, cancelH.Handle(context.Background()))
	select {
	case <-cancelRoutine.cancelC:
		t.Fatal("failed status update invoked the active routine")
	default:
	}
	hook.setUpdateErr(nil)
	require.NoError(t, cancelH.Handle(context.Background()))
	select {
	case <-cancelRoutine.cancelC:
	default:
		t.Fatal("successful status update did not invoke the active routine")
	}

	ar1 := ActiveRoutine(&mockErrActiveRoutine{pauseErr: errors.New("pause failed")})
	taskRef.activeRoutine.Store(&ar1)
	dt.TaskStatus = task.TaskStatus_PauseRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.ErrorContains(t, pauseH.Handle(context.Background()), "pause failed")

	ar2 := ActiveRoutine(&mockErrActiveRoutine{cancelErr: errors.New("cancel failed")})
	taskRef.activeRoutine.Store(&ar2)
	dt.TaskStatus = task.TaskStatus_CancelRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	require.ErrorContains(t, cancelH.Handle(context.Background()), "cancel failed")
}

func TestPauseTaskHandleCallsCompleteHookForNonLocalTask(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	completed := make(chan task.DaemonTask, 1)
	r.options.pauseTaskCompleted = func(ctx context.Context, tk task.DaemonTask) error {
		completed <- tk
		return nil
	}

	dt := newDaemonTaskForTest(1, task.TaskStatus_PauseRequested, "r2")
	dt.Metadata.ID = "pause-non-local-1"
	mustAddTestDaemonTask(t, store, 1, dt)

	pauseH := newPauseTask(r, &daemonTask{task: dt})
	require.NoError(t, pauseH.Handle(context.Background()))

	select {
	case tk := <-completed:
		require.Equal(t, dt.ID, tk.ID)
		require.Equal(t, task.TaskStatus_Paused, tk.TaskStatus)
	case <-time.After(time.Second):
		t.Fatal("pause complete hook was not called")
	}

	tasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, tasks, 1)
	require.Equal(t, task.TaskStatus_Paused, tasks[0].TaskStatus)
}

func TestPauseTaskHandleKeepsPauseRequestedWhenActivePauseFails(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	dt := newDaemonTaskForTest(1, task.TaskStatus_PauseRequested, r.runnerID)
	dt.Metadata.ID = "pause-active-fail-1"
	mustAddTestDaemonTask(t, store, 1, dt)
	taskRef := &daemonTask{task: dt}
	r.addDaemonTask(taskRef)

	ar := ActiveRoutine(&mockErrActiveRoutine{pauseErr: errors.New("pause failed")})
	taskRef.activeRoutine.Store(&ar)

	pauseH := newPauseTask(r, taskRef)
	require.ErrorContains(t, pauseH.Handle(context.Background()), "pause failed")

	tasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_PauseRequested, tasks[0].TaskStatus)
}

func TestPauseCompletionPreservesConcurrentCancel(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	observed := newDaemonTaskForTest(1, task.TaskStatus_PauseRequested, r.runnerID)
	observed.Metadata.ID = "pause-cancel"
	mustAddTestDaemonTask(t, store, 1, observed)

	dt := &daemonTask{task: observed}
	pause := &blockingPauseRoutine{entered: make(chan struct{}), release: make(chan struct{})}
	var active ActiveRoutine = pause
	dt.activeRoutine.Store(&active)
	r.addDaemonTask(dt)

	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(pause.release) }) })
	done := make(chan error, 1)
	go func() { done <- newPauseTask(r, dt).Handle(context.Background()) }()
	select {
	case <-pause.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("pause did not reach the active routine")
	}

	newer := observed
	newer.TaskStatus = task.TaskStatus_CancelRequested
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{newer})
	release.Do(func() { close(pause.release) })
	require.NoError(t, <-done)
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, observed.ID))
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
}

func TestPauseTasksRetriesPausedCDCFinalize(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	calls := atomic.Int32{}
	r.options.pauseTaskCompleted = func(ctx context.Context, tk task.DaemonTask) error {
		if calls.Add(1) == 1 {
			return errors.New("finalize failed")
		}
		return nil
	}

	dt := newDaemonTaskForTest(1, task.TaskStatus_PauseRequested, "r2")
	dt.Metadata.ID = "pause-finalize-retry-1"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.LastHeartbeat = time.Time{}
	mustAddTestDaemonTask(t, store, 1, dt)

	pauseH := newPauseTask(r, &daemonTask{task: dt})
	require.ErrorContains(t, pauseH.Handle(context.Background()), "finalize failed")
	require.Equal(t, int32(1), calls.Load())

	tasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Paused, tasks[0].TaskStatus)

	retryTasks := r.pauseTasks(context.Background())
	require.Len(t, retryTasks, 1)
	require.Equal(t, dt.ID, retryTasks[0].ID)
	require.Equal(t, task.TaskStatus_Paused, retryTasks[0].TaskStatus)

	retryH := newPauseTask(r, &daemonTask{task: retryTasks[0]})
	require.NoError(t, retryH.Handle(context.Background()))
	require.Equal(t, int32(2), calls.Load())
	require.Empty(t, r.pauseTasks(context.Background()))
}

func TestPauseCompletedTasksClearedByLifecycle(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	resumeDT := newDaemonTaskForTest(1, task.TaskStatus_ResumeRequested, r.runnerID)
	resumeDT.Metadata.ID = "pause-completed-resume-1"
	mustAddTestDaemonTask(t, store, 1, resumeDT)
	resumeRef := &daemonTask{task: resumeDT}
	resumeAR := ActiveRoutine(newMockActiveRoutine())
	resumeRef.activeRoutine.Store(&resumeAR)
	r.markPauseTaskCompleted(resumeDT.ID)
	require.NoError(t, newResumeTask(r, resumeRef).Handle(context.Background()))
	require.False(t, r.isPauseTaskCompleted(resumeDT.ID))

	cancelDT := newDaemonTaskForTest(2, task.TaskStatus_CancelRequested, r.runnerID)
	cancelDT.Metadata.ID = "pause-completed-cancel-1"
	mustAddTestDaemonTask(t, store, 1, cancelDT)
	r.markPauseTaskCompleted(cancelDT.ID)
	require.NoError(t, newCancelTask(r, cancelDT.ID).Handle(context.Background()))
	require.False(t, r.isPauseTaskCompleted(cancelDT.ID))

	removeDT := newDaemonTaskForTest(3, task.TaskStatus_Paused, r.runnerID)
	removeDT.Metadata.ID = "pause-completed-remove-1"
	removeRef := &daemonTask{task: removeDT}
	r.addDaemonTask(removeRef)
	r.markPauseTaskCompleted(removeDT.ID)
	r.removeDaemonTask(removeRef)
	require.False(t, r.isPauseTaskCompleted(removeDT.ID))
}

func TestRunDaemonTask(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		c := make(chan struct{})
		r.RegisterExecutor(task.TaskCode_TestOnly, func(ctx context.Context, task task.Task) error {
			defer close(c)
			return nil
		})
		mustAddTestDaemonTask(t, store, 1, newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID))
		<-c
		tasks := mustGetTestDaemonTask(t, store, 1)
		assert.Equal(t, 1, len(tasks))
		tk := tasks[0]
		assert.Equal(t, task.TaskStatus_Running, tk.TaskStatus)
		assert.False(t, tk.CreateAt.IsZero())
		assert.False(t, tk.UpdateAt.IsZero())
		assert.Equal(t, r.runnerID, tk.TaskRunner)
		assert.False(t, tk.LastRun.IsZero())
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func (r *taskRunner) testRegisterExecutor(t *testing.T, code task.TaskCode, started *atomic.Bool) {
	r.RegisterExecutor(code, func(ctx context.Context, task task.Task) error {
		ar := newMockActiveRoutine()
		assert.NoError(t, r.Attach(context.Background(), 1, ar))
		started.Store(true)
		for {
			select {
			case <-ar.cancelC:
				return nil

			case <-ar.pauseC:
				select {
				case <-ctx.Done():
					return nil
				case <-ar.cancelC:
					return nil
				case <-ar.resumeC:
				}

			case <-ctx.Done():
				return nil
			}
		}
	})
}

func expectTaskStatus(
	t *testing.T, store TaskStorage, dt task.DaemonTask, before task.TaskStatus, after task.TaskStatus,
) {
	dt.TaskStatus = before
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})
	timer := time.NewTimer(time.Second * 5)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond * 10)
	defer ticker.Stop()
FOR:
	for {
		select {
		case <-timer.C:
			panic("daemon task update timeout")
		case <-ticker.C:
			tasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, 1))
			assert.Equal(t, 1, len(tasks))
			tk := tasks[0]
			if tk.TaskStatus == after {
				break FOR
			}
		}
	}
}

func waitStarted(started *atomic.Bool, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond * 10)
	defer ticker.Stop()
	for {
		select {
		case <-timer.C:
			panic("start executor timeout")
		case <-ticker.C:
			if started.Load() {
				return
			}
		}
	}
}

func TestPauseResumeDaemonTask(t *testing.T) {
	for _, code := range []task.TaskCode{
		task.TaskCode_TestOnly,
		task.TaskCode_ISCPExecutor,
		task.TaskCode_PublicationExecutor,
	} {
		t.Run(code.String(), func(t *testing.T) {
			runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
				dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
				dt.Metadata.Executor = code
				mustAddTestDaemonTask(t, store, 1, dt)
				var started atomic.Bool
				r.testRegisterExecutor(t, code, &started)
				waitStarted(&started, time.Second*5)

				expectTaskStatus(t, store, dt, task.TaskStatus_PauseRequested, task.TaskStatus_Paused)
				expectTaskStatus(t, store, dt, task.TaskStatus_ResumeRequested, task.TaskStatus_Running)
			}, WithRunnerParallelism(1),
				WithRunnerFetchInterval(time.Millisecond))
		})
	}
}

func TestPauseTaskHandleIdempotent(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)
		var started atomic.Bool
		r.testRegisterExecutor(t, task.TaskCode_TestOnly, &started)
		waitStarted(&started, time.Second*5)

		localDT, ok := r.getDaemonTask(1)
		require.True(t, ok)

		h := newPauseTask(r, localDT)
		require.NoError(t, h.Handle(context.Background()))
		require.NoError(t, h.Handle(context.Background()))

		done := make(chan error, 1)
		go func() {
			done <- h.Handle(context.Background())
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("duplicate pause should not block")
		}
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestTaskNameFromDetails(t *testing.T) {
	require.Equal(t, "", taskNameFromDetails(task.DaemonTask{}))

	tk := task.DaemonTask{Details: &task.Details{}}
	require.Equal(t, "", taskNameFromDetails(tk))

	tk.Details = &task.Details{
		Details: &task.Details_ISCP{
			ISCP: &task.ISCPDetails{TaskName: "iscp-task"},
		},
	}
	require.Equal(t, "", taskNameFromDetails(tk))

	tk.Details = &task.Details{
		Details: &task.Details_CreateCdc{
			CreateCdc: &task.CreateCdcDetails{TaskName: "cdc-task-1"},
		},
	}
	require.Equal(t, "cdc-task-1", taskNameFromDetails(tk))
}

func TestNewStartTaskWithCanceledContext(t *testing.T) {
	r, _ := newDaemonHandleTestRunner(t)
	r.RegisterExecutor(task.TaskCode_TestOnly, func(context.Context, task.Task) error { return nil })
	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r.newStartTask(ctx, dt)
	require.Empty(t, r.pendingTaskHandle)
	r.newStartTask(t.Context(), dt)
	require.Len(t, r.pendingTaskHandle, 1)
}

func TestNewStartTaskHandleWithUnknownExecutor(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		// No executor registered for this task code; newStartTask should return safely.
		r.newStartTask(t.Context(), newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID))
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestSetDaemonTaskError(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Running, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)

		r.setDaemonTaskError(context.Background(), &daemonTask{task: dt}, errors.New("mock daemon error"))
		tasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, 1))
		require.Len(t, tasks, 1)
		require.Equal(t, "mock daemon error", tasks[0].Details.Error)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestSetDaemonTaskErrorDoesNotOverwriteSupersedingStateOrOwner(t *testing.T) {
	tests := []struct {
		name   string
		status task.TaskStatus
		runner string
	}{
		{"state", task.TaskStatus_CancelRequested, "r1"},
		{"owner", task.TaskStatus_Running, "r2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r, store := newDaemonHandleTestRunner(t)
			claimed := newDaemonTaskForTest(1, task.TaskStatus_Running, r.runnerID)
			mustAddTestDaemonTask(t, store, 1, claimed)

			superseding := claimed
			superseding.TaskStatus = test.status
			superseding.TaskRunner = test.runner
			mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{superseding})
			r.setDaemonTaskError(context.Background(), &daemonTask{task: claimed}, errors.New("late start error"))

			got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, claimed.ID))
			require.Equal(t, test.status, got[0].TaskStatus)
			require.Equal(t, test.runner, got[0].TaskRunner)
			require.Empty(t, got[0].Details.Error)
		})
	}
}

func TestStartTasksWithNilHAKeeperClient(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)

		r.hakeeper.Lock()
		r.hakeeper.getClient = func() util.HAKeeperClient { return nil }
		r.hakeeper.Unlock()
		tasks := r.startTasks(context.Background())
		require.Len(t, tasks, 1)
		require.Equal(t, uint64(1), tasks[0].ID)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestStartTasksWithHAKeeperClientState(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)

		r.hakeeper.Lock()
		r.hakeeper.cnUUID = "cn-1"
		r.hakeeper.getClient = func() util.HAKeeperClient {
			return &mockHAKeeperClientForDaemon{
				state: logservicepb.CheckerState{
					CNState: logservicepb.CNState{
						Stores: map[string]logservicepb.CNStoreInfo{
							"cn-1": {
								Labels: map[string]metadata.LabelList{
									"account": {Labels: []string{"sys"}},
								},
							},
						},
					},
				},
			}
		}
		r.hakeeper.Unlock()
		tasks := r.startTasks(context.Background())
		require.NotEmpty(t, tasks)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestStartTasksWithHAKeeperClientError(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)

		r.hakeeper.Lock()
		r.hakeeper.getClient = func() util.HAKeeperClient {
			return &mockHAKeeperClientForDaemon{err: errors.New("hakeeper unavailable")}
		}
		r.hakeeper.Unlock()
		tasks := r.startTasks(context.Background())
		require.NotEmpty(t, tasks)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestDispatchTaskHandleCoverBranches(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		r.RegisterExecutor(task.TaskCode_TestOnly, func(context.Context, task.Task) error { return nil })

		t1 := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		t2 := newDaemonTaskForTest(2, task.TaskStatus_ResumeRequested, r.runnerID)
		t3 := newDaemonTaskForTest(3, task.TaskStatus_RestartRequested, r.runnerID)
		t4 := newDaemonTaskForTest(4, task.TaskStatus_PauseRequested, r.runnerID)
		t5 := newDaemonTaskForTest(5, task.TaskStatus_CancelRequested, r.runnerID)
		t1.Metadata.ID = "daemon-1"
		t2.Metadata.ID = "daemon-2"
		t3.Metadata.ID = "daemon-3"
		t4.Metadata.ID = "daemon-4"
		t5.Metadata.ID = "daemon-5"
		mustAddTestDaemonTask(t, store, 5, t1, t2, t3, t4, t5)

		r.addDaemonTask(&daemonTask{task: t2})
		r.addDaemonTask(&daemonTask{task: t4})

		r.dispatchTaskHandle(context.Background())
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestCancelDaemonTask(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)
		var started atomic.Bool
		r.testRegisterExecutor(t, task.TaskCode_TestOnly, &started)
		waitStarted(&started, time.Second*5)

		expectTaskStatus(t, store, dt, task.TaskStatus_CancelRequested, task.TaskStatus_Canceled)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestCancelDaemonTaskWithRemovedExecutor(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, _ TaskService, store TaskStorage) {
		require.Nil(t, r.GetExecutor(task.TaskCode(4)))
		legacyDetails := &task.Details{}
		require.NoError(t, legacyDetails.Unmarshal(
			[]byte{0x52, 0x06, 0x0a, 0x04, 'd', 'b', '.', 't'},
		))
		require.Nil(t, legacyDetails.Details)
		require.NotEmpty(t, legacyDetails.XXX_unrecognized)
		legacyWire := append([]byte(nil), legacyDetails.XXX_unrecognized...)

		// Model a rolling restart that kept the same CN UUID: the removed
		// executor cannot be in local admission even when the persisted owner and
		// heartbeat still look fresh.
		dt := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, r.runnerID)
		dt.LastHeartbeat = time.Now()
		dt.Metadata.Executor = task.TaskCode(4) // former ConnectorKafkaSink
		dt.Details = legacyDetails
		mustAddTestDaemonTask(t, store, 1, dt)

		expectTaskStatus(t, store, dt, task.TaskStatus_CancelRequested, task.TaskStatus_Canceled)
		got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
		require.False(t, got[0].UpdateAt.IsZero())
		require.Equal(t, got[0].UpdateAt, got[0].EndAt)
		require.Equal(t, legacyWire, got[0].Details.XXX_unrecognized)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestReconcileRetiredDaemonTasksClosesRollingUpgradeWrites(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	// Model both writers that can race the one-time upgrade migration: an old
	// owner overwrites CancelRequested with its pre-upgrade Running snapshot,
	// and another old CN inserts a new unassigned task afterwards.
	migrated := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, "old-cn")
	migrated.Metadata.ID = "retired-stale-snapshot"
	migrated.Metadata.Executor = retiredKafkaSinkTaskCode
	mustAddTestDaemonTask(t, store, 1, migrated)
	staleSnapshot := migrated
	staleSnapshot.TaskStatus = task.TaskStatus_Running
	staleSnapshot.LastHeartbeat = time.Now()
	mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{staleSnapshot})

	lateInsert := newDaemonTaskForTest(2, task.TaskStatus_Created, "")
	lateInsert.Metadata.ID = "retired-late-insert"
	lateInsert.Metadata.Executor = retiredKafkaSinkTaskCode
	mustAddTestDaemonTask(t, store, 1, lateInsert)

	r.reconcileRetiredDaemonTasks(context.Background())
	got := mustGetTestDaemonTask(t, store, 2)
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
	require.Equal(t, "old-cn", got[0].TaskRunner)
	require.Equal(t, task.TaskStatus_CancelRequested, got[1].TaskStatus)
	require.Empty(t, got[1].TaskRunner)

	// Reconciliation only requests cancellation. It must not steal a live old
	// owner; the ordinary cancellation fence finishes the task after that owner
	// disappears, while an unassigned task can finish immediately.
	require.NoError(t, newCancelTask(r, staleSnapshot.ID).Handle(context.Background()))
	got = mustGetTestDaemonTask(t, store, 2)
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)

	got[0].LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustUpdateTestDaemonTask(t, store, 1, got[:1])
	require.NoError(t, newCancelTask(r, staleSnapshot.ID).Handle(context.Background()))
	require.NoError(t, newCancelTask(r, lateInsert.ID).Handle(context.Background()))
	got = mustGetTestDaemonTask(t, store, 2)
	require.Equal(t, task.TaskStatus_Canceled, got[0].TaskStatus)
	require.Equal(t, task.TaskStatus_Canceled, got[1].TaskStatus)
}

func TestReconcileRetiredDaemonTaskPreservesConcurrentHeartbeat(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	baseService := r.service
	hook := &serviceWithDaemonHook{TaskService: baseService}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_Running, "old-cn")
	dt.Metadata.Executor = retiredKafkaSinkTaskCode
	dt.LastHeartbeat = time.Now().Add(-time.Minute)
	mustAddTestDaemonTask(t, store, 1, dt)

	renewedHeartbeat := time.Now()
	hook.setUpdateStatusFn(func(
		ctx context.Context,
		taskID uint64,
		status task.TaskStatus,
		updateAt time.Time,
		endAt time.Time,
		conds ...Condition,
	) (int, error) {
		renewed := dt
		renewed.LastHeartbeat = renewedHeartbeat
		n, err := store.HeartbeatDaemonTask(ctx, []task.DaemonTask{renewed})
		require.NoError(t, err)
		require.Equal(t, 1, n)
		return baseService.UpdateDaemonTaskStatus(
			ctx, taskID, status, updateAt, endAt, conds...)
	})

	r.reconcileRetiredDaemonTasks(context.Background())
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))[0]
	require.Equal(t, task.TaskStatus_CancelRequested, got.TaskStatus)
	require.Equal(t, renewedHeartbeat, got.LastHeartbeat)
	require.Equal(t, dt.TaskRunner, got.TaskRunner)
}

func TestCancelTaskWaitsForLocalRoutinePublication(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	r.RegisterExecutor(task.TaskCode_TestOnly, func(context.Context, task.Task) error { return nil })

	dt := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, r.runnerID)
	dt.LastHeartbeat = time.Now()
	mustAddTestDaemonTask(t, store, 1, dt)
	handler := newCancelTask(r, dt.ID)

	// Storage ownership is published before the local task map.
	require.NoError(t, handler.Handle(context.Background()))
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)

	// The task map is published before the executor attaches its routine.
	taskRef := &daemonTask{task: dt}
	r.addDaemonTask(taskRef)
	require.NoError(t, handler.Handle(context.Background()))
	got = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)

	// Once the routine is cancelable, the next poll completes the transition.
	routine := newMockActiveRoutine()
	require.NoError(t, r.Attach(context.Background(), dt.ID, routine))
	require.NoError(t, handler.Handle(context.Background()))
	got = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Canceled, got[0].TaskStatus)
	select {
	case <-routine.cancelC:
	default:
		t.Fatal("published active routine was not canceled")
	}
}

func TestCancelTaskDefersFreshForeignOwnerUntilStale(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	dt := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, "r2")
	dt.LastHeartbeat = time.Now()
	mustAddTestDaemonTask(t, store, 1, dt)

	require.NoError(t, newCancelTask(r, dt.ID).Handle(context.Background()))
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
	require.Equal(t, "r2", got[0].TaskRunner)

	got[0].LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustUpdateTestDaemonTask(t, store, 1, got)
	require.NoError(t, newCancelTask(r, dt.ID).Handle(context.Background()))
	got = mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Equal(t, task.TaskStatus_Canceled, got[0].TaskStatus)
}

func TestCancelTaskDoesNotTerminateRenewedForeignLease(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	baseService := r.service
	hook := &serviceWithDaemonHook{TaskService: baseService}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, "old-cn")
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)

	renewedHeartbeat := time.Now()
	hook.setUpdateStatusFn(func(
		ctx context.Context,
		taskID uint64,
		status task.TaskStatus,
		updateAt time.Time,
		endAt time.Time,
		conds ...Condition,
	) (int, error) {
		renewed := dt
		renewed.LastHeartbeat = renewedHeartbeat
		n, err := store.HeartbeatDaemonTask(ctx, []task.DaemonTask{renewed})
		require.NoError(t, err)
		require.Equal(t, 1, n)
		return baseService.UpdateDaemonTaskStatus(
			ctx, taskID, status, updateAt, endAt, conds...)
	})

	require.NoError(t, newCancelTask(r, dt.ID).Handle(context.Background()))
	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))[0]
	require.Equal(t, task.TaskStatus_CancelRequested, got.TaskStatus)
	require.Equal(t, renewedHeartbeat, got.LastHeartbeat)
	require.Equal(t, dt.TaskRunner, got.TaskRunner)
}

func TestCancelTaskDoesNotOverwriteSupersedingStateOrOwner(t *testing.T) {
	tests := []struct {
		name   string
		status task.TaskStatus
		runner string
	}{
		{"state", task.TaskStatus_RestartRequested, "r1"},
		{"owner", task.TaskStatus_CancelRequested, "r2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r, store := newDaemonHandleTestRunner(t)
			hook := &serviceWithDaemonHook{TaskService: r.service}
			r.service = hook

			dt := newDaemonTaskForTest(1, task.TaskStatus_CancelRequested, r.runnerID)
			mustAddTestDaemonTask(t, store, 1, dt)
			routine := newMockActiveRoutine()
			activeRoutine := ActiveRoutine(routine)
			taskRef := &daemonTask{task: dt}
			taskRef.activeRoutine.Store(&activeRoutine)
			r.addDaemonTask(taskRef)

			hook.setUpdateStatusFn(func(
				ctx context.Context,
				taskID uint64,
				status task.TaskStatus,
				updateAt time.Time,
				endAt time.Time,
				conds ...Condition,
			) (int, error) {
				current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
				current[0].TaskStatus = test.status
				current[0].TaskRunner = test.runner
				mustUpdateTestDaemonTask(t, store, 1, current)
				return hook.TaskService.UpdateDaemonTaskStatus(
					ctx, taskID, status, updateAt, endAt, conds...)
			})

			require.NoError(t, newCancelTask(r, taskRef.task.ID).Handle(context.Background()))
			got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
			require.Equal(t, test.status, got[0].TaskStatus)
			require.Equal(t, test.runner, got[0].TaskRunner)
			select {
			case <-routine.cancelC:
				t.Fatal("stale cancellation invoked the active routine")
			default:
			}
		})
	}
}

func TestRestartDaemonTask(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, r.runnerID)
		mustAddTestDaemonTask(t, store, 1, dt)
		var started atomic.Bool
		r.testRegisterExecutor(t, task.TaskCode_TestOnly, &started)
		waitStarted(&started, time.Second*5)

		expectTaskStatus(t, store, dt, task.TaskStatus_RestartRequested, task.TaskStatus_Running)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

// TestRestartDaemonTaskWithEmptyRunner tests restart when TaskRunner is empty.
// This covers the bug fix where tasks with empty TaskRunner couldn't be restarted.
func TestRestartDaemonTaskWithEmptyRunner(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		// Create a task with empty TaskRunner (simulating newly created task)
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
		mustAddTestDaemonTask(t, store, 1, dt)
		var started atomic.Bool
		r.testRegisterExecutor(t, task.TaskCode_TestOnly, &started)
		waitStarted(&started, time.Second*5)

		// Update task status to RestartRequested (TaskRunner still empty)
		dt.TaskStatus = task.TaskStatus_RestartRequested
		mustUpdateTestDaemonTask(t, store, 1, []task.DaemonTask{dt})

		// Wait for restart to complete
		expectTaskStatus(t, store, dt, task.TaskStatus_RestartRequested, task.TaskStatus_Running)

		// Verify TaskRunner was assigned
		updatedTasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, 1))
		assert.Len(t, updatedTasks, 1, "Should have exactly one task")
		assert.Equal(t, r.runnerID, updatedTasks[0].TaskRunner, "TaskRunner should be assigned to current runner")
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestRestartDaemonTaskTakesOverStaleForeignRunner(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
		dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
		mustAddTestDaemonTask(t, store, 1, dt)

		var started atomic.Bool
		r.testRegisterExecutor(t, task.TaskCode_TestOnly, &started)
		expectTaskStatus(t, store, dt, task.TaskStatus_RestartRequested, task.TaskStatus_Running)

		updatedTasks := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
		require.Len(t, updatedTasks, 1)
		assert.Equal(t, r.runnerID, updatedTasks[0].TaskRunner)
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestRestartDaemonTaskPassesRestartAdmissionToExecutor(t *testing.T) {
	runTaskRunnerTest(t, func(r *taskRunner, s TaskService, store TaskStorage) {
		dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
		dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
		mustAddTestDaemonTask(t, store, 1, dt)

		admission := make(chan bool, 1)
		r.RegisterExecutor(task.TaskCode_TestOnly, func(ctx context.Context, _ task.Task) error {
			admission <- IsRestartAdmission(ctx)
			return nil
		})

		expectTaskStatus(t, store, dt, task.TaskStatus_RestartRequested, task.TaskStatus_Running)
		select {
		case got := <-admission:
			require.True(t, got)
		case <-time.After(time.Second * 5):
			require.Fail(t, "restart executor was not invoked")
		}
	}, WithRunnerParallelism(1),
		WithRunnerFetchInterval(time.Millisecond))
}

func TestRestartAdmissionKeepsInvocationCancellation(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	t.Cleanup(r.stopper.Stop)
	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "other-cn")
	dt.Metadata.ID = "restart-invocation-context"
	dt.Metadata.Executor = task.TaskCode_InitCdc
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Minute)
	mustAddTestDaemonTask(t, store, 1, dt)

	started := make(chan context.Context, 1)
	reference := &daemonTask{task: dt, executor: func(ctx context.Context, _ task.Task) error {
		started <- ctx
		<-ctx.Done()
		return nil
	}}
	require.NoError(t, newRestartStartTask(r, reference).Handle(t.Context()))
	var executorCtx context.Context
	select {
	case executorCtx = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("restart executor did not start")
	}
	require.True(t, IsRestartAdmission(executorCtx))
	reference.cancel()
	select {
	case <-executorCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("restart executor did not inherit invocation cancellation")
	}
}

func TestRestartStartClaimDoesNotOverwriteSupersedingControlRequest(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)

	current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, current, 1)
	current[0].TaskStatus = task.TaskStatus_CancelRequested
	mustUpdateTestDaemonTask(t, store, 1, current)

	claimed, err := r.startDaemonTask(context.Background(), &daemonTask{task: dt}, true)
	require.NoError(t, err)
	assert.False(t, claimed)

	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, got, 1)
	assert.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
}

func TestStartClaimDoesNotOverwriteSupersedingControlRequest(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)

	dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
	dt.Metadata.ID = "start-claim-status-cas"
	mustAddTestDaemonTask(t, store, 1, dt)

	current := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, current, 1)
	current[0].TaskStatus = task.TaskStatus_CancelRequested
	mustUpdateTestDaemonTask(t, store, 1, current)

	claimed, err := r.startDaemonTask(context.Background(), &daemonTask{task: dt}, false)
	require.NoError(t, err)
	assert.False(t, claimed)

	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, got, 1)
	assert.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
}

func TestRestartStartClaimErrorPreservesSupersedingControlRequest(t *testing.T) {
	r, store := newDaemonHandleTestRunner(t)
	baseService := r.service
	hook := &serviceWithDaemonHook{TaskService: baseService}
	r.service = hook

	dt := newDaemonTaskForTest(1, task.TaskStatus_RestartRequested, "foreign-runner")
	dt.Metadata.ID = "restart-claim-error-cas"
	dt.LastHeartbeat = time.Now().Add(-r.options.heartbeatTimeout - time.Second)
	mustAddTestDaemonTask(t, store, 1, dt)

	claimStarted := make(chan struct{})
	releaseClaim := make(chan struct{})
	claimErr := errors.New("restart claim update failed")
	var updateCalls atomic.Int64
	hook.setUpdateFn(func(
		_ context.Context,
		tasks []task.DaemonTask,
		conds ...Condition,
	) (int, error) {
		if updateCalls.Add(1) != 1 {
			return baseService.UpdateDaemonTask(context.Background(), tasks, conds...)
		}
		close(claimStarted)
		<-releaseClaim

		superseding := dt
		superseding.TaskStatus = task.TaskStatus_CancelRequested
		updated, err := baseService.UpdateDaemonTask(
			context.Background(),
			[]task.DaemonTask{superseding},
		)
		if err != nil {
			return 0, err
		}
		if updated != 1 {
			return 0, errors.New("failed to install superseding control request")
		}
		return 0, claimErr
	})

	var executed atomic.Bool
	start := newRestartStartTask(r, &daemonTask{
		task: dt,
		executor: func(context.Context, task.Task) error {
			executed.Store(true)
			return nil
		},
	})
	require.NoError(t, start.Handle(context.Background()))
	select {
	case <-claimStarted:
	case <-time.After(time.Second):
		t.Fatal("restart claim update did not start")
	}
	close(releaseClaim)
	r.stopper.Stop()

	got := mustGetTestDaemonTask(t, store, 1, WithTaskIDCond(EQ, dt.ID))
	require.Len(t, got, 1)
	assert.Equal(t, task.TaskStatus_CancelRequested, got[0].TaskStatus)
	assert.Equal(t, "foreign-runner", got[0].TaskRunner)
	assert.Empty(t, got[0].Details.Error)
	assert.Equal(t, int64(1), updateCalls.Load())
	assert.False(t, executed.Load())
}

func TestTaskRunnerRenewsLeaseThroughCDCDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, store := newDaemonHandleTestRunner(t)
		r.options.fetchInterval = time.Hour
		dt := newDaemonTaskForTest(1, task.TaskStatus_Created, "")
		dt.Metadata.ID = "draining-cdc"
		dt.Metadata.Executor = task.TaskCode_InitCdc
		dt.TaskType = task.TaskType_CreateCdc
		mustAddTestDaemonTask(t, store, 1, dt)
		waiter := &readerJoinRoutine{
			drainableRoutine: drainableRoutine{release: make(chan struct{})},
			joins:            make(chan context.Context, 1),
		}
		release := sync.OnceFunc(func() { close(waiter.release) })
		defer release()
		local := &daemonTask{task: dt}
		var routine ActiveRoutine = waiter
		local.activeRoutine.Store(&routine)
		claimed, err := r.startDaemonTask(t.Context(), local, false)
		require.NoError(t, err)
		require.True(t, claimed)
		dt = local.task
		require.NoError(t, r.startDaemonTaskWorker())
		r.started.Store(true)
		stopped := make(chan error, 1)
		go func() { stopped <- r.Stop() }()
		select {
		case <-waiter.joins:
		case <-time.After(time.Minute):
			t.Fatal("runner did not begin draining readers")
		}
		// Advance the virtual clock past the original lease while a reader
		// still owns its in-flight transaction.
		<-time.After(r.options.heartbeatTimeout + r.options.heartbeatInterval)
		synctest.Wait()
		contender := NewTaskRunner("r2", r.service, func(string) bool { return true }).(*taskRunner)
		defer contender.stopper.Stop()
		claimed, err = contender.startDaemonTask(t.Context(), &daemonTask{task: dt}, false)
		require.NoError(t, err)
		require.False(t, claimed, "shutdown must not surrender the lease before the reader returns")
		release()
		select {
		case err := <-stopped:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Fatal("runner did not stop after readers drained")
		}
		<-time.After(r.options.heartbeatTimeout + r.options.heartbeatInterval)
		claimed, err = contender.startDaemonTask(t.Context(), &daemonTask{task: dt}, false)
		require.NoError(t, err)
		require.True(t, claimed, "renewal must end once the drain has completed")
	})
}
