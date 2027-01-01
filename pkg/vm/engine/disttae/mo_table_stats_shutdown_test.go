// Copyright 2026 Matrix Origin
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

package disttae

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/require"
)

type shutdownStatsExecutor struct {
	ie.InternalExecutor
	started, canceled, release chan struct{}
	once                       sync.Once
}

func (e *shutdownStatsExecutor) Query(ctx context.Context, _ string, _ ie.SessionOverrideOptions) ie.InternalExecResult {
	e.once.Do(func() {
		close(e.started)
		<-ctx.Done()
		close(e.canceled)
		<-e.release
	})
	return statsDispatchResult{err: ctx.Err()}
}

func newShutdownStatsEngine(t *testing.T, ready bool) (*Engine, *shutdownStatsExecutor) {
	t.Helper()
	oldRows, oldSize := function.GetMoTableRowsFunc.Load(), function.GetMoTableSizeFunc.Load()
	t.Cleanup(func() {
		function.GetMoTableRowsFunc.Store(oldRows)
		function.GetMoTableSizeFunc.Store(oldSize)
	})
	executor := &shutdownStatsExecutor{started: make(chan struct{}), canceled: make(chan struct{}), release: make(chan struct{})}
	e := &Engine{}
	e.config.ieFactory = func() ie.InternalExecutor { return executor }
	e.config.moServerStateChecker = func() bool { return ready }
	require.NoError(t, initMoTableStatsConfig(t.Context(), e))
	return e, executor
}

func TestMoTableStatsCloseDrainsSQL(t *testing.T) {
	for _, path := range []string{"initialization", "gama worker"} {
		t.Run(path, func(t *testing.T) {
			e, executor := newShutdownStatsEngine(t, path == "initialization")
			release := sync.OnceFunc(func() { close(executor.release) })
			t.Cleanup(func() { release(); e.CloseStats() })
			if path == "gama worker" {
				require.NoError(t, e.dynamicCtx.gama.taskPool.Submit(func() {
					e.dynamicCtx.gamaInsertNewTables(e.dynamicCtx.ctx, e.service, e)
				}))
			}
			select {
			case <-executor.started:
			case <-time.After(3 * time.Second):
				t.Fatal("statistics SQL did not start")
			}
			closed := make(chan struct{}, 2)
			go func() { e.CloseStats(); closed <- struct{}{} }()
			go func() { e.CloseStats(); closed <- struct{}{} }()
			select {
			case <-executor.canceled:
			case <-time.After(time.Second):
				t.Fatal("statistics SQL did not receive cancellation")
			}
			select {
			case <-closed:
				t.Fatal("close returned before statistics SQL finished")
			default:
			}
			release()
			for range 2 {
				select {
				case <-closed:
				case <-time.After(3 * time.Second):
					t.Fatal("close did not join statistics SQL")
				}
			}
			require.NoError(t, e.Close())
		})
	}
}

func TestMoTableStatsCloseUnblocksAlphaQueue(t *testing.T) {
	e, _ := newShutdownStatsEngine(t, false)
	t.Cleanup(e.CloseStats)
	d := &e.dynamicCtx
	d.tblQueue = make(chan tablePair)
	d.beta.forbidden = true
	result := make(chan error, 1)
	go func() {
		_, err := d.alphaTask(context.Background(), e.service, []tablePair{{valid: true, onlyUpdateTS: true}}, "test")
		result <- err
	}()
	require.Eventually(t, func() bool { return d.alphaTaskPool.Running() > 0 }, time.Second, time.Millisecond)
	closed := make(chan struct{})
	go func() { e.CloseStats(); close(closed) }()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("alpha did not leave the full queue")
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("statistics close did not finish")
	}
	_, err := d.alphaTask(context.Background(), e.service, []tablePair{{valid: true}}, "closed")
	require.ErrorIs(t, err, context.Canceled)
}

func TestMoTableStatsAlphaRetainsFailedWork(t *testing.T) {
	want := errors.New("statistics update failed")
	e := &Engine{}
	e.config.ieFactory = func() ie.InternalExecutor { return statsDispatchExecutor{err: want} }
	e.config.moServerStateChecker = func() bool { return false }
	require.NoError(t, initMoTableStatsConfig(t.Context(), e))
	t.Cleanup(e.CloseStats)
	rows := []tablePair{{valid: false}, {valid: true, onlyUpdateTS: true}}
	_, err := e.dynamicCtx.alphaTask(t.Context(), e.service, rows, "test")
	require.ErrorIs(t, err, want)
	require.False(t, rows[0].valid)
	require.True(t, rows[1].valid, "failed work must remain eligible for retry")
}

func TestMoTableStatsControlObservesCancellation(t *testing.T) {
	d := &dynamicCtx{isMainRunner: true}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := d.HandleMoTableStatsCtl(ctx, "recomputing:gama.clean")
		result <- err
	}()
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("statistics control did not observe cancellation")
	}
}

func TestMoTableStatsAlphaReportsPoolSubmitFailure(t *testing.T) {
	e, _ := newShutdownStatsEngine(t, false)
	t.Cleanup(e.CloseStats)
	e.dynamicCtx.alphaTaskPool.Release()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := e.dynamicCtx.alphaTask(ctx, e.service, []tablePair{{valid: true, onlyUpdateTS: true}}, "test")
	require.ErrorIs(t, err, ants.ErrPoolClosed)
}

func TestMoTableStatsOnlyTimestampAcknowledgedOnce(t *testing.T) {
	d := &dynamicCtx{tblQueue: make(chan tablePair)}
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() { d.betaTask(ctx, "", &Engine{}); close(finished) }()
	replies := make(chan alphaError, 2)
	d.tblQueue <- tablePair{valid: true, onlyUpdateTS: true, errChan: replies}
	d.tblQueue <- tablePair{}
	select {
	case reply := <-replies:
		require.NoError(t, reply.err)
	case <-time.After(time.Second):
		t.Fatal("timestamp update was not acknowledged")
	}
	cancel()
	<-finished
	select {
	case <-replies:
		t.Fatal("timestamp update was acknowledged twice")
	default:
	}
}

func TestMoTableStatsDisabledSchedule(t *testing.T) {
	oldRows, oldSize := function.GetMoTableRowsFunc.Load(), function.GetMoTableSizeFunc.Load()
	defer function.GetMoTableRowsFunc.Store(oldRows)
	defer function.GetMoTableSizeFunc.Store(oldSize)
	synctest.Test(t, func(t *testing.T) {
		e := &Engine{}
		e.config.statsConf.DisableStatsTask = true
		checks := 0
		e.config.moServerStateChecker = func() bool { checks++; return false }
		require.NoError(t, initMoTableStatsConfig(t.Context(), e))
		defer e.CloseStats()
		d := &e.dynamicCtx
		require.Nil(t, d.alphaTaskPool)
		require.Nil(t, d.beta.taskPool)
		require.Nil(t, d.gama.taskPool)
		require.Nil(t, d.tblQueue)

		// Cron initialization and collection must both observe each transition.
		ticks := make(chan error, 1)
		wait := func() { ticks <- d.waitStatsTick(t.Context(), time.Hour) }
		go wait()
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Zero(t, checks)
		require.Empty(t, ticks)
		for i := 1; i <= 2; i++ {
			d.setMoveOnTask(true)
			synctest.Wait()
			time.Sleep(500 * time.Millisecond)
			d.setMoveOnTask(true)
			time.Sleep(600 * time.Millisecond)
			synctest.Wait()
			require.Equal(t, i, checks)
			require.Len(t, ticks, 1)
			require.NoError(t, <-ticks)
			go wait()
			synctest.Wait()
			d.restoreDefaultSetting(true)
			time.Sleep(2 * time.Hour)
			synctest.Wait()
			require.Equal(t, i, checks)
			require.Empty(t, ticks)
		}
		// The task runner supplies its own context. Engine shutdown must
		// also wake a paused collector when that context is still live.
		done := make(chan error, 1)
		go func() { done <- d.tableStatsExecutor(t.Context(), e.service, e) }()
		synctest.Wait()
		e.CloseStats()
		require.ErrorIs(t, <-ticks, context.Canceled)
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestMoTableStatsDisabledExplicitWork(t *testing.T) {
	oldRows, oldSize := function.GetMoTableRowsFunc.Load(), function.GetMoTableSizeFunc.Load()
	defer function.GetMoTableRowsFunc.Store(oldRows)
	defer function.GetMoTableSizeFunc.Store(oldSize)
	e := &Engine{}
	e.config.statsConf.DisableStatsTask = true
	e.config.ieFactory = func() ie.InternalExecutor {
		return statsDispatchExecutor{err: errors.New("explicit update reached storage")}
	}
	require.NoError(t, initMoTableStatsConfig(t.Context(), e))
	defer e.CloseStats()
	d := &e.dynamicCtx
	_, err := d.alphaTask(t.Context(), e.service, []tablePair{{valid: true, onlyUpdateTS: true}}, "explicit")
	require.ErrorContains(t, err, "explicit update reached storage")
	require.False(t, d.periodicStatsEnabled())
	require.True(t, d.isBetaRun())
	pool := d.beta.taskPool
	require.NoError(t, d.LaunchMTSTasksForUT())
	require.Same(t, pool, d.beta.taskPool)
	e.CloseStats()
	require.ErrorIs(t, d.LaunchMTSTasksForUT(), context.Canceled)
}

func TestMoTableStatsResumeCollectionAndMaintenance(t *testing.T) {
	oldRows, oldSize := function.GetMoTableRowsFunc.Load(), function.GetMoTableSizeFunc.Load()
	defer function.GetMoTableRowsFunc.Store(oldRows)
	defer function.GetMoTableSizeFunc.Store(oldSize)
	synctest.Test(t, func(t *testing.T) {
		e := &Engine{}
		d := &e.dynamicCtx
		e.config.statsConf.DisableStatsTask = true
		e.config.statsConf.CorrectionDuration = time.Minute
		e.config.moServerStateChecker = func() bool { return true }
		var queries atomic.Int64
		failed := errors.New("collection reached storage")
		e.config.ieFactory = func() ie.InternalExecutor {
			return accountSizeExecutor{query: func(_ context.Context, sql string) ie.InternalExecResult {
				queries.Add(1)
				if strings.Contains(sql, "sys_cron_task") {
					return accountSizeResult{rows: [][]any{{int64(1)}}}
				}
				return accountSizeResult{err: failed}
			}}
		}
		require.NoError(t, initMoTableStatsConfig(t.Context(), e))
		defer e.CloseStats()
		done := make(chan error, 1)
		go func() { done <- d.tableStatsExecutor(t.Context(), e.service, e) }()
		time.Sleep(time.Minute)
		require.Zero(t, queries.Load())
		d.setMoveOnTask(true)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.Len(t, done, 1)
		require.ErrorIs(t, <-done, failed)
		require.Equal(t, int64(2), queries.Load())

		// Gama is already running. Let all three jittered maintenance
		// intervals elapse while paused, then resume without relaunching it.
		d.setMoveOnTask(false)
		time.Sleep(61 * time.Minute)
		synctest.Wait()
		require.Equal(t, int64(2), queries.Load())
		d.setMoveOnTask(true)
		time.Sleep(61 * time.Minute)
		synctest.Wait()
		require.Greater(t, queries.Load(), int64(2))
	})
}
