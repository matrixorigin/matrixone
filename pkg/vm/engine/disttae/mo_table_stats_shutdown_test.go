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
	"sync"
	"testing"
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
			t.Cleanup(func() { release(); e.CloseMoTableStats() })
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
			go func() { e.CloseMoTableStats(); closed <- struct{}{} }()
			go func() { e.CloseMoTableStats(); closed <- struct{}{} }()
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
	t.Cleanup(e.CloseMoTableStats)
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
	go func() { e.CloseMoTableStats(); close(closed) }()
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
	t.Cleanup(e.CloseMoTableStats)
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
	t.Cleanup(e.CloseMoTableStats)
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
