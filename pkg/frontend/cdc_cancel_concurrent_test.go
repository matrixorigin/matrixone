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

package frontend

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createMockTableDetector creates a mock TableDetector without a background
// scanner. Scanner behavior belongs to the cdc package tests.
func createMockTableDetector() *cdc.TableDetector {
	return createMockTableDetectorForTest()("test-cn")
}

// setupMockTableDetector creates and stubs a mock TableDetector for testing
// Returns gostub.Stubs that should be reset with .Reset()
// Uses a shared mock detector instance.
func setupMockTableDetector() *gostub.Stubs {
	sharedDetector := createMockTableDetector()

	// Return the same shared detector instance for all calls
	return gostub.Stub(&cdc.GetTableDetector, func(cnUUID string) *cdc.TableDetector {
		return sharedDetector
	})
}

// mockConcurrentChangeReader implements cdc.ChangeReader for concurrent testing
type mockConcurrentChangeReader struct {
	running   atomic.Bool
	stopped   atomic.Bool
	wg        sync.WaitGroup
	closeOnce sync.Once
	ctx       context.Context
	cancel    context.CancelFunc
	tableInfo *cdc.DbTableInfo
	stopDelay time.Duration // Simulate work time before stopping
	started   chan struct{} // Signal when Run() has started
}

type heldCleanupReader struct {
	started      chan struct{}
	closeStarted chan struct{}
	releaseClose chan struct{}
	releaseRun   chan struct{}
	done         chan struct{}
	closeCalls   atomic.Int32
}

func newHeldCleanupReader() *heldCleanupReader {
	return &heldCleanupReader{
		started:      make(chan struct{}),
		closeStarted: make(chan struct{}),
		releaseClose: make(chan struct{}),
		releaseRun:   make(chan struct{}),
		done:         make(chan struct{}),
	}
}

func (r *heldCleanupReader) Run(_ context.Context, ar *cdc.ActiveRoutine) {
	close(r.started)
	select {
	case <-ar.Cancel:
	case <-ar.Pause:
	}
	<-r.releaseRun
	close(r.done)
}

func (r *heldCleanupReader) Close() {
	if r.closeCalls.Add(1) == 1 {
		close(r.closeStarted)
	}
	<-r.releaseClose
}
func (r *heldCleanupReader) Wait()                          { <-r.done }
func (r *heldCleanupReader) GetTableInfo() *cdc.DbTableInfo { return nil }

func newCancelDrainExecutor(t *testing.T) *CDCTaskExecutor {
	t.Helper()
	exec := &CDCTaskExecutor{
		spec:           &task.CreateCdcDetails{TaskId: "cancel-drain", TaskName: "cancel-drain"},
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		runningReaders: &sync.Map{},
		holdCh:         make(chan int, 1),
	}
	require.NoError(t, exec.stateMachine.Transition(TransitionStart))
	require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))
	return exec
}

func TestCDCPauseRetainsReaderDrain(t *testing.T) {
	for _, cancelTask := range []bool{false, true} {
		name := "retry"
		if cancelTask {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			exec := newCancelDrainExecutor(t)
			reader := newHeldCleanupReader()
			var releaseClose, releaseDone sync.Once
			defer releaseDone.Do(func() { close(reader.done) })
			defer releaseClose.Do(func() { close(reader.releaseClose) })
			exec.runningReaders.Store("db.table", reader)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- exec.pause(ctx) }()
			select {
			case <-reader.closeStarted:
			case <-time.After(time.Second):
				t.Fatal("pause did not signal reader")
			}
			cancel()
			select {
			case err := <-result:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("blocked Close prevented the waiter from returning")
			}
			releaseClose.Do(func() { close(reader.releaseClose) })
			require.ErrorIs(t, exec.pause(ctx), context.Canceled)
			require.Equal(t, StatePausing, exec.stateMachine.State())
			_, owned := exec.runningReaders.Load("db.table")
			require.True(t, owned)
			require.Empty(t, exec.holdCh)
			if cancelTask {
				go func() { result <- exec.CancelAndWait(t.Context()) }()
				select {
				case <-exec.activeRoutine.Cancel:
				case <-time.After(time.Second):
					t.Fatal("cancel did not interrupt pause")
				}
				require.ErrorIs(t, exec.CancelAndWait(ctx), context.Canceled)
			} else {
				go func() { result <- exec.Pause() }()
			}
			releaseDone.Do(func() { close(reader.done) })
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("drain failed to complete")
			}
			require.Equal(t, int32(1), reader.closeCalls.Load())
			_, owned = exec.runningReaders.Load("db.table")
			require.False(t, owned)
			if cancelTask {
				require.Equal(t, StateCancelled, exec.stateMachine.State())
				require.Error(t, exec.Pause())
			} else {
				require.Equal(t, StatePaused, exec.stateMachine.State())
				require.NoError(t, exec.Pause())
			}
		})
	}
}

type failingCheckpointExecutor struct {
	ie.InternalExecutor
	fail      atomic.Bool
	reset     atomic.Bool
	resetFrom string
	resetTo   string
}

func (e *failingCheckpointExecutor) Exec(ctx context.Context, sql string, opts ie.SessionOverrideOptions) error {
	if strings.Contains(sql, "ON DUPLICATE KEY UPDATE watermark") {
		if e.fail.Load() {
			return moerr.NewInternalErrorNoCtx("injected checkpoint write failure")
		}
		if e.reset.Load() {
			sql = strings.ReplaceAll(sql, "'"+e.resetFrom+"'", "'"+e.resetTo+"'")
		}
	}
	return e.InternalExecutor.Exec(ctx, sql, opts)
}

type watermarkCleanupReader struct {
	updater       *cdc.CDCWatermarkUpdater
	key           cdc.WatermarkKey
	started       chan struct{}
	done          chan struct{}
	cleanupReady  chan struct{}
	release       <-chan struct{}
	commitOnPause *types.TS
	updateErr     error
}

func (r *watermarkCleanupReader) Run(_ context.Context, ar *cdc.ActiveRoutine) {
	close(r.started)
	<-ar.Pause
	if r.commitOnPause != nil {
		r.updateErr = r.updater.UpdateWatermarkOnly(context.Background(), &r.key, r.commitOnPause)
	}
	// The real reader logs cleanup failure and exits; Pause must still notice
	// the uncommitted checkpoint when it performs its final ForceFlush.
	_ = r.updater.RemoveCachedWM(context.Background(), &r.key)
	if r.cleanupReady != nil {
		close(r.cleanupReady)
		<-r.release
	}
	close(r.done)
}

func (*watermarkCleanupReader) Close()                         {}
func (r *watermarkCleanupReader) Wait()                        { <-r.done }
func (*watermarkCleanupReader) GetTableInfo() *cdc.DbTableInfo { return nil }

func TestCDCPauseKeepsCheckpointAfterReaderCleanupFlushFailure(t *testing.T) {
	_, mockSQL := cdc.InitCDCWatermarkUpdaterForTest(t)
	storage := &failingCheckpointExecutor{InternalExecutor: mockSQL}
	updater := cdc.NewCDCWatermarkUpdater(t.Name(), storage, cdc.WithCronJobInterval(time.Hour))
	updater.Start()
	defer updater.Stop()
	key := cdc.WatermarkKey{AccountId: 0, TaskId: "cancel-drain", DBName: "db", TableName: "table"}
	initial, progress := types.BuildTS(123, 1), types.BuildTS(456, 2)
	got, err := updater.GetOrAddCommitted(t.Context(), &key, &initial)
	require.NoError(t, err)
	require.Equal(t, initial, got)
	require.NoError(t, updater.UpdateWatermarkOnly(t.Context(), &key, &progress))

	exec := newCancelDrainExecutor(t)
	exec.spec.Accounts = []*task.Account{{Id: 0}}
	exec.watermarkUpdater = updater
	reader := &watermarkCleanupReader{updater: updater, key: key, started: make(chan struct{}), done: make(chan struct{})}
	exec.runningReaders.Store("db.table", reader)
	exec.startReader(t.Context(), exec.activeRoutine, reader)
	<-reader.started
	storage.fail.Store(true)
	err = exec.Pause()
	require.ErrorContains(t, err, "injected checkpoint write failure")
	require.Equal(t, StatePausing, exec.stateMachine.State())
	require.Empty(t, exec.holdCh)

	storage.fail.Store(false)
	require.NoError(t, exec.Pause())
	require.Equal(t, StatePaused, exec.stateMachine.State())
	row, err := mockSQL.GetTableDataByPK("mo_catalog", "mo_cdc_watermark", []string{"0", key.TaskId, key.DBName, key.TableName})
	require.NoError(t, err)
	require.Len(t, row, 6)
	require.Equal(t, progress.ToString(), row[4])
}

func TestCDCPauseFlushesCommitFinishingDuringDrain(t *testing.T) {
	_, mockSQL := cdc.InitCDCWatermarkUpdaterForTest(t)
	updater := cdc.NewCDCWatermarkUpdater(t.Name(), mockSQL, cdc.WithCronJobInterval(time.Hour))
	updater.Start()
	defer updater.Stop()
	key := cdc.WatermarkKey{AccountId: 0, TaskId: "cancel-drain", DBName: "db", TableName: "table"}
	initial, committed := types.BuildTS(123, 1), types.BuildTS(456, 2)
	_, err := updater.GetOrAddCommitted(t.Context(), &key, &initial)
	require.NoError(t, err)

	exec := newCancelDrainExecutor(t)
	exec.spec.Accounts = []*task.Account{{Id: 0}}
	exec.watermarkUpdater = updater
	reader := &watermarkCleanupReader{
		updater: updater, key: key, started: make(chan struct{}), done: make(chan struct{}),
		commitOnPause: &committed,
	}
	exec.runningReaders.Store("db.table", reader)
	exec.startReader(t.Context(), exec.activeRoutine, reader)
	<-reader.started
	require.NoError(t, exec.Pause())
	require.NoError(t, reader.updateErr)
	row, err := mockSQL.GetTableDataByPK("mo_catalog", "mo_cdc_watermark", []string{"0", key.TaskId, key.DBName, key.TableName})
	require.NoError(t, err)
	require.Len(t, row, 6)
	require.Equal(t, committed.ToString(), row[4], "a commit finishing during drain must be persisted")
}

func TestCDCConcurrentPauseShortfallsStayWithTheirTask(t *testing.T) {
	_, mockSQL := cdc.InitCDCWatermarkUpdaterForTest(t)
	initial, progress := types.BuildTS(123, 1), types.BuildTS(456, 2)
	storage := &failingCheckpointExecutor{InternalExecutor: mockSQL, resetFrom: progress.ToString(), resetTo: initial.ToString()}
	updater := cdc.NewCDCWatermarkUpdater(t.Name(), storage, cdc.WithCronJobInterval(time.Hour))
	updater.Start()
	defer updater.Stop()
	key := cdc.WatermarkKey{AccountId: 0, TaskId: "cancel-drain", DBName: "db", TableName: "table"}
	_, err := updater.GetOrAddCommitted(t.Context(), &key, &initial)
	require.NoError(t, err)
	require.NoError(t, updater.UpdateWatermarkOnly(t.Context(), &key, &progress))

	first := newCancelDrainExecutor(t)
	first.spec.Accounts = []*task.Account{{Id: 0}}
	first.watermarkUpdater = updater
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	reader := &watermarkCleanupReader{
		updater: updater, key: key, started: make(chan struct{}), done: make(chan struct{}),
		cleanupReady: make(chan struct{}), release: release,
	}
	first.runningReaders.Store("db.table", reader)
	first.startReader(t.Context(), first.activeRoutine, reader)
	<-reader.started
	storage.reset.Store(true)
	firstResult := make(chan error, 1)
	go func() { firstResult <- first.Pause() }()
	<-reader.cleanupReady // first task's shortfall is now recorded
	require.ErrorContains(t, updater.ForceFlush(t.Context()), "below requested")

	second := newCancelDrainExecutor(t)
	second.spec.TaskId = "independent-task"
	second.spec.Accounts = []*task.Account{{Id: 0}}
	second.watermarkUpdater = updater
	secondErr := second.Pause()
	releaseOnce.Do(func() { close(release) })
	firstErr := <-firstResult
	require.NoError(t, secondErr, "a different task must not consume this task's shortfall")
	require.ErrorContains(t, firstErr, "below requested")
	require.Equal(t, StatePausing, first.stateMachine.State())
	require.Equal(t, StatePaused, second.stateMachine.State())
}

func TestCDCCloseReadersSignalsAllBeforeJoining(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := newCancelDrainExecutor(t)
		first, second := newHeldCleanupReader(), newHeldCleanupReader()
		var release sync.Once
		unblock := func() {
			release.Do(func() {
				close(first.releaseClose)
				close(second.releaseClose)
				close(first.done)
				close(second.done)
			})
		}
		defer unblock()
		exec.runningReaders.Store("db.first", first)
		exec.runningReaders.Store("db.second", second)
		done := make(chan struct{})
		go func() {
			exec.stopAllReaders()
			close(done)
		}()
		synctest.Wait()
		require.Equal(t, int32(1), first.closeCalls.Load())
		require.Equal(t, int32(1), second.closeCalls.Load(), "one blocked reader must not prevent closing the others")
		select {
		case <-done:
			t.Fatal("cleanup completed before the readers were released")
		default:
		}
		unblock()
		<-done
	})
}

func TestCDCPauseClosesReaderBeforeJoiningCallback(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	reader, late := newHeldCleanupReader(), newHeldCleanupReader()
	close(reader.releaseClose)
	close(late.releaseClose)
	exec.runningReaders.Store("db.table", reader)
	// Model a table-ID change: the callback holds RLock until the reader's
	// blocked sinker send is interrupted by Close, not merely by Pause.
	exec.callbackMu.RLock()
	locked := true
	defer func() {
		if locked {
			exec.callbackMu.RUnlock()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- exec.pause(ctx) }()
	select {
	case <-reader.closeStarted:
	case <-ctx.Done():
		t.Fatal("Pause waited for the callback before closing its reader")
	}
	close(reader.done)
	reader.Wait()
	// Even after the original reader exits, publication must still wait for
	// this callback and a replacement published under the same key.
	require.Equal(t, StatePausing, exec.stateMachine.State())
	exec.runningReaders.Store("db.table", late)
	exec.callbackMu.RUnlock()
	locked = false
	select {
	case <-late.closeStarted:
	case <-ctx.Done():
		t.Fatal("Pause missed the callback's new reader")
	}
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Equal(t, StatePausing, exec.stateMachine.State())
	require.Empty(t, exec.holdCh)
	close(late.done)
	require.NoError(t, exec.Pause())
	require.Equal(t, StatePaused, exec.stateMachine.State())
	require.Equal(t, int32(1), reader.closeCalls.Load())
	require.Equal(t, int32(1), late.closeCalls.Load())
}

func TestCDCPauseDuringResumeIsolatesStartRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := newCancelDrainExecutor(t)
		exec.spec.Accounts = []*task.Account{{Id: 1}}
		require.NoError(t, exec.Pause())
		<-exec.holdCh // the original running generation consumed its signal
		initializing := make(chan *cdcStartAttempt, 1)
		finishInit := make(chan struct{})
		running := make(chan *cdcStartAttempt, 1)
		first := true
		exec.startFunc = func(ctx context.Context) error {
			attempt := cdcStartAttemptFromContext(ctx)
			if first {
				first = false
				initializing <- attempt
				<-finishInit
				// Fenced startup exits before reaching the normal hold select.
				return context.Canceled
			}
			if err := exec.stateMachine.Transition(TransitionStartSuccess); err != nil {
				return err
			}
			running <- attempt
			attempt.waitForRelease(ctx)
			return nil
		}
		require.NoError(t, exec.Resume())
		old := <-initializing
		require.Equal(t, StateStarting, exec.stateMachine.State())
		require.NoError(t, exec.Pause())
		require.NoError(t, exec.Resume())
		synctest.Wait()
		require.Same(t, old, exec.activeStart())
		close(finishInit)
		current := <-running
		synctest.Wait()
		require.Same(t, current, exec.activeStart(), "new Start consumed the old Pause")
		require.Equal(t, StateRunning, exec.stateMachine.State())
		require.NoError(t, exec.Pause())
		<-current.done
		require.Nil(t, exec.activeStart())
	})
}

func newPauseRestartExecutor(t *testing.T) *CDCTaskExecutor {
	t.Helper()
	exec := newCancelDrainExecutor(t)
	exec.spec.Accounts = []*task.Account{{Id: 1}}
	exec.ie = &captureCDCExecutor{}
	bindOwnedCatalogTest(exec, exec.ie)
	exec.startFunc = func(context.Context) error {
		return exec.stateMachine.Transition(TransitionStartSuccess)
	}
	return exec
}

func TestCDCPauseTimeoutThenRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := newPauseRestartExecutor(t)
		ctx, attempt, err := exec.beginImplicitStartAttempt(t.Context())
		require.NoError(t, err)
		go func() {
			attempt.waitForRelease(ctx)
			exec.finishStartAttempt(attempt)
		}()
		reader := newHeldCleanupReader()
		exec.runningReaders.Store("db.table", reader)
		exec.startReader(t.Context(), exec.activeRoutine, reader)
		<-reader.started

		results := make(chan error, 2)
		for range 2 {
			go func() { results <- exec.Pause() }()
		}
		for range 2 {
			require.ErrorIs(t, <-results, context.DeadlineExceeded)
		}
		require.ErrorIs(t, exec.Restart(), context.DeadlineExceeded)
		require.Equal(t, StatePausing, exec.stateMachine.State())
		require.Same(t, attempt, exec.activeStart())

		// No Pause waiter remains to publish completion or release Start.
		close(reader.releaseClose)
		close(reader.releaseRun)
		synctest.Wait()
		require.Equal(t, int32(1), reader.closeCalls.Load())
		require.Equal(t, StatePaused, exec.stateMachine.State())
		require.Nil(t, exec.activeStart())
		require.NoError(t, exec.Restart())
		require.Equal(t, StateRunning, exec.stateMachine.State())
	})
}

func TestCDCPauseFailureAfterTimeout(t *testing.T) {
	for _, tc := range []struct {
		action  string
		joiners int
	}{{"restart", 0}, {"cancel", 2}} {
		t.Run(tc.action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				exec := newPauseRestartExecutor(t)
				release := make(chan struct{})
				flushes := 0
				exec.watermarkUpdater = cdc.NewCDCWatermarkUpdater(t.Name(), exec.ie,
					cdc.WithCustomizedScheduleJob(func(job *cdc.UpdaterJob) error {
						flushes++
						if flushes == 1 {
							<-release
							return moerr.NewInternalErrorNoCtx("injected flush failure")
						}
						job.DoneWithResult(nil)
						return nil
					}))
				require.ErrorIs(t, exec.Pause(), context.DeadlineExceeded)
				results := make(chan error, tc.joiners)
				for range tc.joiners {
					go func() { results <- exec.Pause() }()
				}
				synctest.Wait()
				close(release)
				synctest.Wait()
				for range tc.joiners {
					require.ErrorContains(t, <-results, "injected flush failure")
				}
				require.Equal(t, StatePausing, exec.stateMachine.State())
				require.Empty(t, exec.holdCh)
				if tc.action == "cancel" {
					require.NoError(t, exec.Cancel())
					require.Equal(t, StateCancelled, exec.stateMachine.State())
					require.Equal(t, 1, flushes)
				} else {
					require.NoError(t, exec.Restart())
					require.Equal(t, StateRunning, exec.stateMachine.State())
					require.Equal(t, 2, flushes)
				}
			})
		})
	}
}

func TestCDCPauseJoinsUnpublishedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := newCancelDrainExecutor(t)
		reader := newHeldCleanupReader()
		var release sync.Once
		defer release.Do(func() { close(reader.releaseRun) })
		// A detector callback passed the generation check but has not called Add.
		exec.callbackMu.RLock()
		result := make(chan error, 1)
		go func() { result <- exec.Pause() }()
		<-exec.activeRoutine.Pause
		exec.startReader(t.Context(), exec.activeRoutine, reader)
		<-reader.started
		exec.callbackMu.RUnlock()

		// Run is durably blocked, but the map is empty. Exercise the actual
		// Pause deadline on the virtual clock, then retry the same drain.
		require.ErrorIs(t, <-result, context.DeadlineExceeded)
		require.Equal(t, StatePausing, exec.stateMachine.State())
		require.Empty(t, exec.holdCh)
		release.Do(func() { close(reader.releaseRun) })
		require.NoError(t, exec.Pause())
		require.Equal(t, StatePaused, exec.stateMachine.State())
		require.Len(t, exec.holdCh, 1)
	})
}

func TestCDCPauseRetriesAfterRunnerRejectsCleanup(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	var attempts atomic.Int32
	exec.lifecycleTaskScheduler = func(_ string, run func(context.Context)) error {
		if attempts.Add(1) == 1 {
			return context.Canceled
		}
		go run(t.Context())
		return nil
	}
	require.ErrorIs(t, exec.Pause(), context.Canceled)
	require.Equal(t, StatePausing, exec.stateMachine.State())
	require.Empty(t, exec.holdCh)
	require.NoError(t, exec.Pause())
	require.Equal(t, StatePaused, exec.stateMachine.State())
	require.Equal(t, int32(2), attempts.Load())
}

func TestCancelAndWaitRetainsBlockedReaderCleanup(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	reader := newHeldCleanupReader()
	var closeOnce, runOnce sync.Once
	t.Cleanup(func() {
		closeOnce.Do(func() { close(reader.releaseClose) })
		runOnce.Do(func() { close(reader.releaseRun) })
	})
	exec.runningReaders.Store("db.table", reader)
	exec.startReader(t.Context(), exec.activeRoutine, reader)
	<-reader.started

	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- exec.CancelAndWait(ctx) }()
	select {
	case <-reader.closeStarted:
	case <-time.After(time.Second):
		t.Fatal("reader close did not start")
	}
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cleanup wait ignored cancellation while reader close was blocked")
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	require.ErrorIs(t, exec.CancelAndWait(canceled), context.Canceled)
	require.Equal(t, int32(1), reader.closeCalls.Load(), "retry must join the same cleanup")
	closeOnce.Do(func() { close(reader.releaseClose) })
	require.ErrorIs(t, exec.CancelAndWait(canceled), context.Canceled, "reader Run is still cleaning up")
	runOnce.Do(func() { close(reader.releaseRun) })
	ctx, stop = context.WithTimeout(t.Context(), time.Second)
	defer stop()
	require.NoError(t, exec.CancelAndWait(ctx))
	require.Error(t, exec.Cancel(), "direct repeated Cancel keeps its existing contract")
}

func TestCancelAndWaitDrainsWhenTransitionFails(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	// Idle rejects Cancel, but a previously scheduled reader still has to stop.
	exec.stateMachine = NewExecutorStateMachine()
	reader := newHeldCleanupReader()
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(reader.releaseRun) }) })
	exec.startReader(t.Context(), exec.activeRoutine, reader)
	<-reader.started
	result := make(chan error, 1)
	go func() { result <- exec.CancelAndWait(t.Context()) }()
	select {
	case <-exec.activeRoutine.Cancel:
	case err := <-result:
		t.Fatalf("cleanup returned before signaling the reader: %v", err)
	case <-time.After(time.Second):
		t.Fatal("cleanup did not signal the reader")
	}
	select {
	case err := <-result:
		t.Fatalf("cleanup returned before the reader exited: %v", err)
	default:
	}
	release.Do(func() { close(reader.releaseRun) })
	select {
	case err := <-result:
		require.ErrorContains(t, err, "cannot cancel")
	case <-time.After(time.Second):
		t.Fatal("cleanup did not join the reader")
	}
}

func TestCancelAndWaitJoinsReadersScheduledByInFlightCallback(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	reader := newHeldCleanupReader()
	var runOnce sync.Once
	t.Cleanup(func() { runOnce.Do(func() { close(reader.releaseRun) }) })
	// Model a detector callback that passed its generation check before Cancel.
	exec.callbackMu.RLock()
	locked := true
	t.Cleanup(func() {
		if locked {
			exec.callbackMu.RUnlock()
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- exec.CancelAndWait(ctx) }()
	require.Eventually(t, func() bool { return exec.stateMachine.State() == StateCancelled }, time.Second, time.Millisecond)
	// A concurrent restart may install its routine after Cancel closed the old
	// one, while this callback is still creating a reader.
	lateRoutine := cdc.NewCdcActiveRoutine()
	exec.setActiveRoutine(lateRoutine)
	exec.startReader(t.Context(), lateRoutine, reader)
	<-reader.started
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	exec.callbackMu.RUnlock()
	locked = false
	joined := make(chan error, 1)
	go func() { joined <- exec.CancelAndWait(t.Context()) }()
	select {
	case err := <-joined:
		t.Fatalf("cleanup returned before the callback's reader exited: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	runOnce.Do(func() { close(reader.releaseRun) })
	select {
	case err := <-joined:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("cleanup did not finish after the reader exited")
	}
}

func TestCancelAndWaitCancelsDetectorCallbackContext(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	exec.spec.Accounts = []*task.Account{{Id: 1}}
	exec.bindLifecycleContext(t.Context())
	entered := make(chan struct{})
	stub := gostub.Stub(&cdc.GetTxnOp, func(ctx context.Context, _ engine.Engine, _ client.TxnClient, _ string) (client.TxnOperator, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	defer stub.Reset()
	callbackDone := make(chan error, 1)
	go func() {
		callbackDone <- exec.handleNewTablesForGeneration(&cdcStartAttempt{generation: exec.callbackGeneration.Load()}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("detector callback did not start")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, exec.CancelAndWait(ctx))
	require.ErrorIs(t, <-callbackDone, context.Canceled)
}

func TestCancelAndWaitCleanupIsOwnedByRunner(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	runner := stopper.NewStopper("cdc-cleanup-test")
	exec.lifecycleTaskScheduler = runner.RunNamedTask
	reader := newHeldCleanupReader()
	var closeOnce, runOnce sync.Once
	t.Cleanup(func() {
		closeOnce.Do(func() { close(reader.releaseClose) })
		runOnce.Do(func() { close(reader.releaseRun) })
		runner.Stop()
	})
	exec.runningReaders.Store("db.table", reader)
	exec.startReader(t.Context(), exec.activeRoutine, reader)
	<-reader.started
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- exec.CancelAndWait(ctx) }()
	select {
	case <-reader.closeStarted:
	case <-time.After(time.Second):
		t.Fatal("reader close did not start")
	}
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	stopped := make(chan struct{})
	go func() { runner.Stop(); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("runner stopped before its cleanup task completed")
	case <-time.After(25 * time.Millisecond):
	}
	closeOnce.Do(func() { close(reader.releaseClose) })
	runOnce.Do(func() { close(reader.releaseRun) })
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("runner did not join completed cleanup")
	}
}

func TestCancelRejectedCleanupKeepsSingleOwner(t *testing.T) {
	for _, first := range []string{"Cancel", "CancelAndWait"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				exec := newCancelDrainExecutor(t)
				var attempts atomic.Int32
				exec.lifecycleTaskScheduler = func(string, func(context.Context)) error {
					attempts.Add(1)
					return context.Canceled
				}
				reader := newHeldCleanupReader()
				var releaseClose, releaseRun sync.Once
				defer releaseClose.Do(func() { close(reader.releaseClose) })
				defer releaseRun.Do(func() { close(reader.releaseRun) })
				exec.runningReaders.Store("db.table", reader)
				exec.startReader(t.Context(), exec.activeRoutine, reader)
				<-reader.started

				start := time.Now()
				var err error
				if first == "Cancel" {
					err = exec.Cancel()
				} else {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					err = exec.CancelAndWait(ctx)
				}
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 10*time.Second, time.Since(start))
				require.Equal(t, int32(1), reader.closeCalls.Load())
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, exec.CancelAndWait(ctx), context.Canceled)
				releaseClose.Do(func() { close(reader.releaseClose) })
				synctest.Wait()
				require.ErrorIs(t, exec.CancelAndWait(ctx), context.Canceled)
				releaseRun.Do(func() { close(reader.releaseRun) })
				synctest.Wait()
				require.NoError(t, exec.CancelAndWait(ctx), "background cleanup finished without another waiter")
				require.Equal(t, int32(1), attempts.Load())
				require.Equal(t, int32(1), reader.closeCalls.Load())
			})
		})
	}
}

func TestCancelAndWaitAfterRunnerStops(t *testing.T) {
	exec := newCancelDrainExecutor(t)
	runner := stopper.NewStopper("cdc-stopped-cleanup-test")
	exec.lifecycleTaskScheduler = runner.RunNamedTask
	runner.Stop()
	require.NoError(t, exec.CancelAndWait(t.Context()))
	require.Equal(t, StateCancelled, exec.stateMachine.State())
}

func newMockConcurrentChangeReader(tableInfo *cdc.DbTableInfo, stopDelay time.Duration) *mockConcurrentChangeReader {
	ctx, cancel := context.WithCancel(context.Background())
	return &mockConcurrentChangeReader{
		ctx:       ctx,
		cancel:    cancel,
		tableInfo: tableInfo,
		stopDelay: stopDelay,
		started:   make(chan struct{}),
	}
}

func (m *mockConcurrentChangeReader) Run(ctx context.Context, ar *cdc.ActiveRoutine) {
	m.running.Store(true)
	m.wg.Add(1)
	defer m.wg.Done()
	defer m.stopped.Store(true)

	// Signal that Run() has started (for deterministic testing)
	close(m.started)

	// Simulate ongoing work
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			// Simulate time to cleanup resources
			if m.stopDelay > 0 {
				time.Sleep(m.stopDelay)
			}
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Simulate periodic work
		}
	}
}

func (m *mockConcurrentChangeReader) Close() {
	m.closeOnce.Do(func() {
		m.cancel()
	})
}

func (m *mockConcurrentChangeReader) Wait() {
	m.wg.Wait()
}

func (m *mockConcurrentChangeReader) GetTableInfo() *cdc.DbTableInfo {
	return m.tableInfo
}

// TestCancelSynchronouslyStopsReaders verifies that Cancel() waits for all readers to stop
func TestCancelSynchronouslyStopsReaders(t *testing.T) {
	// Note: GetTableDetector is already stubbed globally in cdc_test.go init()

	// Get baseline goroutine count
	baselineGoroutines := runtime.NumGoroutine()

	exec := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "test-task-cancel",
			TaskName: "test-task",
			Accounts: []*task.Account{{Id: 1}},
		},
		cnUUID:         "test-cn-uuid",
		runningReaders: &sync.Map{},
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		stateMachine:   NewExecutorStateMachine(),
		holdCh:         make(chan int, 1),
	}

	// Transition to Running state
	require.NoError(t, exec.stateMachine.Transition(TransitionStart))
	require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))

	// Create multiple readers with different stop delays to simulate real workload
	numReaders := 5
	readers := make([]*mockConcurrentChangeReader, numReaders)

	for i := 0; i < numReaders; i++ {
		tableInfo := &cdc.DbTableInfo{
			SourceDbName:  "test_db",
			SourceTblName: "test_table_" + string(rune('A'+i)),
			SourceTblId:   uint64(i + 1),
		}
		// Vary stop delays to simulate different workloads
		stopDelay := time.Duration(i*10) * time.Millisecond
		reader := newMockConcurrentChangeReader(tableInfo, stopDelay)
		readers[i] = reader

		// Start reader in goroutine
		go reader.Run(context.Background(), exec.activeRoutine)

		// Store in runningReaders
		key := tableInfo.SourceDbName + "." + tableInfo.SourceTblName
		exec.runningReaders.Store(key, reader)
	}

	// Wait for all readers to start (deterministic)
	for i, reader := range readers {
		<-reader.started // Block until Run() has started
		assert.True(t, reader.running.Load(), "Reader %d should be running", i)
		assert.False(t, reader.stopped.Load(), "Reader %d should not be stopped yet", i)
	}

	// Record goroutine count before Cancel
	goroutinesBeforeCancel := runtime.NumGoroutine()
	t.Logf("Goroutines before Cancel: %d (baseline: %d, diff: %d)",
		goroutinesBeforeCancel, baselineGoroutines, goroutinesBeforeCancel-baselineGoroutines)

	// Call Cancel - this should synchronously wait for all readers to stop
	startTime := time.Now()
	err := exec.Cancel()
	cancelDuration := time.Since(startTime)

	require.NoError(t, err)
	assert.Equal(t, StateCancelled, exec.stateMachine.State())

	// Cancel should have waited for all readers to stop
	// The slowest reader has 40ms delay, so Cancel should take at least that long
	assert.GreaterOrEqual(t, cancelDuration.Milliseconds(), int64(40),
		"Cancel should wait for slowest reader (40ms)")

	t.Logf("Cancel duration: %v", cancelDuration)

	// Verify all readers have stopped
	for i, reader := range readers {
		assert.True(t, reader.stopped.Load(), "Reader %d should be stopped after Cancel", i)
	}

	// Verify runningReaders is empty
	readerCount := 0
	exec.runningReaders.Range(func(key, value interface{}) bool {
		readerCount++
		return true
	})
	assert.Equal(t, 0, readerCount, "runningReaders should be empty after Cancel")

	// Goroutine leak check removed - we already verified via Wait() that all readers stopped
	// Checking goroutine count is non-deterministic and not reliable in CI environments
}

// TestCancelWithoutReadersDoesNotBlock verifies Cancel works when no readers exist
func TestCancelWithoutReadersDoesNotBlock(t *testing.T) {
	// Setup mock table detector
	// Note: GetTableDetector is already stubbed globally in cdc_test.go init()

	exec := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "test-task-no-readers",
			TaskName: "test-task",
			Accounts: []*task.Account{{Id: 1}},
		},
		cnUUID:         "test-cn-uuid",
		runningReaders: &sync.Map{},
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		stateMachine:   NewExecutorStateMachine(),
		holdCh:         make(chan int, 1),
	}

	// Transition to Running state
	require.NoError(t, exec.stateMachine.Transition(TransitionStart))
	require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))

	// Cancel should complete quickly even with no readers
	startTime := time.Now()
	err := exec.Cancel()
	cancelDuration := time.Since(startTime)

	require.NoError(t, err)
	assert.Equal(t, StateCancelled, exec.stateMachine.State())
	assert.Less(t, cancelDuration.Milliseconds(), int64(100),
		"Cancel should complete quickly with no readers")
}

// TestCancelIdempotent verifies calling Cancel multiple times is safe
func TestCancelIdempotent(t *testing.T) {
	// Setup mock table detector
	// Note: GetTableDetector is already stubbed globally in cdc_test.go init()

	exec := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "test-task-idempotent",
			TaskName: "test-task",
			Accounts: []*task.Account{{Id: 1}},
		},
		cnUUID:         "test-cn-uuid",
		runningReaders: &sync.Map{},
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		stateMachine:   NewExecutorStateMachine(),
		holdCh:         make(chan int, 1),
	}

	// Transition to Running state
	require.NoError(t, exec.stateMachine.Transition(TransitionStart))
	require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))

	// First Cancel should succeed
	err := exec.Cancel()
	require.NoError(t, err)
	assert.Equal(t, StateCancelled, exec.stateMachine.State())

	// Second Cancel should fail (invalid state transition)
	err = exec.Cancel()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid transition")
}

// TestStopAllReadersWithNilMap verifies stopAllReaders handles nil runningReaders
func TestStopAllReadersWithNilMap(t *testing.T) {
	exec := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "test-task-nil-map",
			TaskName: "test-task",
			Accounts: []*task.Account{{Id: 1}},
		},
		cnUUID:         "test-cn-uuid",
		runningReaders: nil, // Explicitly nil
	}

	// Should not panic
	require.NotPanics(t, func() {
		exec.stopAllReaders()
	})
}

// TestCancelMultipleReaders verifies Cancel works correctly with multiple readers
func TestCancelMultipleReaders(t *testing.T) {
	// Setup mock table detector
	// Note: GetTableDetector is already stubbed globally in cdc_test.go init()

	exec := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "test-task-multiple",
			TaskName: "test-task",
			Accounts: []*task.Account{{Id: 1}},
		},
		cnUUID:         "test-cn-uuid",
		runningReaders: &sync.Map{},
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		stateMachine:   NewExecutorStateMachine(),
		holdCh:         make(chan int, 1),
	}

	// Transition to Running state
	require.NoError(t, exec.stateMachine.Transition(TransitionStart))
	require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))

	// Add 10 readers with varying stop delays
	numReaders := 10
	readers := make([]*mockConcurrentChangeReader, numReaders)

	for i := 0; i < numReaders; i++ {
		tableInfo := &cdc.DbTableInfo{
			SourceDbName:  "test_db",
			SourceTblName: "test_table_" + string(rune('A'+i)),
			SourceTblId:   uint64(i + 1),
		}
		// Vary stop delays: 0, 5, 10, 15, ... 45 ms
		stopDelay := time.Duration(i*5) * time.Millisecond
		reader := newMockConcurrentChangeReader(tableInfo, stopDelay)
		readers[i] = reader

		// Start reader
		go reader.Run(context.Background(), exec.activeRoutine)

		// Store in runningReaders
		key := tableInfo.SourceDbName + "." + tableInfo.SourceTblName
		exec.runningReaders.Store(key, reader)
	}

	// Wait for all readers to start (deterministic)
	for _, reader := range readers {
		<-reader.started // Block until Run() has started
	}

	// Cancel should wait for all readers (slowest is 45ms)
	startTime := time.Now()
	err := exec.Cancel()
	cancelDuration := time.Since(startTime)

	require.NoError(t, err)
	assert.Equal(t, StateCancelled, exec.stateMachine.State())

	// Should have waited for slowest reader (45ms)
	assert.GreaterOrEqual(t, cancelDuration.Milliseconds(), int64(45),
		"Cancel should wait for slowest reader (45ms)")

	// Verify all readers are cleaned up
	readerCount := 0
	exec.runningReaders.Range(func(key, value interface{}) bool {
		readerCount++
		return true
	})
	assert.Equal(t, 0, readerCount, "All readers should be removed from map")

	t.Logf("Cancel duration: %v (waited for %d readers)", cancelDuration, numReaders)
}
