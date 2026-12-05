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

package tasks

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	iops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
	"github.com/stretchr/testify/require"
)

type rejectingDispatcher struct {
	handler    *BaseTaskHandler
	onDispatch func()
}

func (d rejectingDispatcher) Dispatch(task Task) bool {
	if d.onDispatch != nil {
		d.onDispatch()
	}
	return d.handler.Enqueue(task)
}
func (rejectingDispatcher) Close() error { return nil }

func TestScopedFnTaskCancelAndExecuteRunOnce(t *testing.T) {
	sentinel := errors.New("sentinel")
	for _, tc := range []struct {
		name         string
		executeFirst bool
	}{
		{name: "cancel-first"},
		{name: "execute-first", executeFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var runs atomic.Int32
			fn := func() error {
				runs.Add(1)
				return sentinel
			}
			task := NewScopedFnTask(&Context{CancelCB: fn}, IOTask, nil, fn)
			if tc.executeFirst {
				require.ErrorIs(t, task.Execute(context.Background()), sentinel)
				require.ErrorIs(t, task.Cancel(), sentinel)
			} else {
				require.ErrorIs(t, task.Cancel(), sentinel)
				require.ErrorIs(t, task.Execute(context.Background()), sentinel)
			}
			require.ErrorIs(t, task.Cancel(), sentinel)
			require.Equal(t, int32(1), runs.Load())
		})
	}

	t.Run("without callback", func(t *testing.T) {
		var runs atomic.Int32
		task := NewScopedFnTask(&Context{}, IOTask, nil, func() error {
			runs.Add(1)
			return nil
		})
		require.NoError(t, task.Cancel())
		require.NoError(t, task.Execute(context.Background()))
		require.Equal(t, int32(1), runs.Load())
	})
}

func TestScopedFnTaskCancelAfterWorkerRejection(t *testing.T) {
	ctx := context.Background()
	handler := NewBaseEventHandler(ctx, "io-full")
	handler.OpC = make(chan iops.IOp, 1)
	handler.State.Store(ops.RUNNING)
	require.True(t, handler.SendOp(NewFnTask(&Context{}, MockTask, func() error { return nil })))

	scheduler := NewBaseScheduler(ctx, "scheduler")
	scheduler.RegisterDispatcher(IOTask, rejectingDispatcher{handler: handler})
	scheduler.Start()
	defer scheduler.Stop()

	var runs atomic.Int32
	cleaned := make(chan struct{})
	cleanup := func() error {
		if runs.Add(1) == 1 {
			close(cleaned)
		}
		return nil
	}
	task := NewScopedFnTask(&Context{Waitable: true, CancelCB: cleanup}, IOTask, nil, cleanup)
	// The scheduler accepts the task before the full I/O worker rejects it.
	require.NoError(t, scheduler.Schedule(task))
	select {
	case <-cleaned:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not run after I/O worker rejection")
	}
	require.ErrorIs(t, task.WaitDone(ctx), ErrTaskHandleEnqueue)
	require.NoError(t, task.Cancel())
	require.Equal(t, int32(1), runs.Load())
	require.ErrorIs(t, task.GetError(), ErrTaskHandleEnqueue)
}

func TestScopedFnTaskRejectionDoesNotBlockDispatch(t *testing.T) {
	ctx := context.Background()
	fullHandler := NewBaseEventHandler(ctx, "io-full")
	fullHandler.OpC = make(chan iops.IOp, 1)
	fullHandler.State.Store(ops.RUNNING)
	require.True(t, fullHandler.SendOp(NewFnTask(&Context{}, MockTask, func() error { return nil })))

	otherHandler := NewBaseEventHandler(ctx, "other")
	otherHandler.Start()
	otherDispatcher := NewBaseDispatcher()
	otherDispatcher.RegisterHandler(MockTask, otherHandler)

	scheduler := NewBaseScheduler(ctx, "scheduler")
	scheduler.RegisterDispatcher(IOTask, rejectingDispatcher{handler: fullHandler})
	scheduler.RegisterDispatcher(MockTask, otherDispatcher)
	scheduler.Start()
	defer scheduler.Stop()

	releaseCleanup := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseCleanup) })
	}
	defer release()
	var runs atomic.Int32
	cleanupStarted := make(chan struct{})
	cleanup := func() error {
		if runs.Add(1) == 1 {
			close(cleanupStarted)
		}
		<-releaseCleanup
		return nil
	}
	task := NewScopedFnTask(&Context{Waitable: true, CancelCB: cleanup}, IOTask, nil, cleanup)
	require.NoError(t, scheduler.Schedule(task))
	select {
	case <-cleanupStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not start after I/O worker rejection")
	}
	select {
	case err := <-task.ErrorC:
		t.Fatalf("rejection published completion before cleanup finished: %v", err)
	default:
	}

	dispatched := make(chan struct{})
	unrelated := NewFnTask(&Context{}, MockTask, func() error {
		close(dispatched)
		return nil
	})
	require.NoError(t, scheduler.Schedule(unrelated))
	select {
	case <-dispatched:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked cleanup prevented unrelated dispatch")
	}
	require.Equal(t, int32(1), runs.Load())
	release()
	require.ErrorIs(t, task.WaitDone(ctx), ErrTaskHandleEnqueue)
}

func TestScopedFnTaskRejectionDrainOnSchedulerStop(t *testing.T) {
	ctx := context.Background()
	handler := NewBaseEventHandler(ctx, "io-full")
	handler.OpC = make(chan iops.IOp, 1)
	handler.State.Store(ops.RUNNING)
	require.True(t, handler.SendOp(NewFnTask(&Context{}, MockTask, func() error { return nil })))

	scheduler := NewBaseScheduler(ctx, "scheduler")
	scheduler.RegisterDispatcher(IOTask, rejectingDispatcher{handler: handler})
	scheduler.Start()

	const taskCount = 32
	var runs atomic.Int32
	func() {
		defer scheduler.Stop()
		cleanup := func() error {
			runs.Add(1)
			return nil
		}
		for i := 0; i < taskCount; i++ {
			task := NewScopedFnTask(&Context{CancelCB: cleanup}, IOTask, nil, cleanup)
			require.NoError(t, scheduler.Schedule(task))
		}
	}()
	require.Equal(t, int32(taskCount), runs.Load())
}

func TestScopedFnTaskRejectionBackpressureAndRecovery(t *testing.T) {
	ctx := context.Background()
	handler := NewBaseEventHandler(ctx, "io-full")
	handler.OpC = make(chan iops.IOp, 1)
	handler.State.Store(ops.RUNNING)
	require.True(t, handler.SendOp(NewFnTask(&Context{}, MockTask, func() error { return nil })))

	var dispatches atomic.Int32
	secondDispatch := make(chan struct{})
	thirdDispatch := make(chan struct{})
	dispatcher := rejectingDispatcher{
		handler: handler,
		onDispatch: func() {
			switch dispatches.Add(1) {
			case 2:
				close(secondDispatch)
			case 3:
				close(thirdDispatch)
			}
		},
	}
	scheduler := NewBaseScheduler(ctx, "scheduler")
	// An unbuffered rejection queue makes the backpressure boundary deterministic.
	scheduler.cancelC = make(chan Task)
	scheduler.RegisterDispatcher(IOTask, dispatcher)
	scheduler.Start()
	defer scheduler.Stop()

	releaseCleanup := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseCleanup) })
	}
	defer release()
	var runs atomic.Int32
	firstCleanupStarted := make(chan struct{})
	allCleaned := make(chan struct{})
	cleanup := func() error {
		switch runs.Add(1) {
		case 1:
			close(firstCleanupStarted)
			<-releaseCleanup
		case 3:
			close(allCleaned)
		}
		return nil
	}
	for i := 0; i < 3; i++ {
		task := NewScopedFnTask(&Context{CancelCB: cleanup}, IOTask, nil, cleanup)
		require.NoError(t, scheduler.Schedule(task))
		switch i {
		case 0:
			select {
			case <-firstCleanupStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("first cleanup did not start")
			}
		case 1:
			select {
			case <-secondDispatch:
			case <-time.After(2 * time.Second):
				t.Fatal("second rejection was not dispatched")
			}
		}
	}
	require.Equal(t, int32(2), dispatches.Load())
	require.Equal(t, int32(1), runs.Load())
	release()
	select {
	case <-thirdDispatch:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatch did not recover after cleanup released capacity")
	}
	select {
	case <-allCleaned:
	case <-time.After(2 * time.Second):
		t.Fatal("queued cancellations did not drain after capacity recovered")
	}
}

func TestBaseSchedulerStopConcurrentAndRepeated(t *testing.T) {
	scheduler := NewBaseScheduler(context.Background(), "scheduler")
	scheduler.Start()
	const stopCallers = 8
	var wg sync.WaitGroup
	wg.Add(stopCallers)
	for i := 0; i < stopCallers; i++ {
		go func() {
			defer wg.Done()
			scheduler.Stop()
		}()
	}
	wg.Wait()
	scheduler.Stop()
}
