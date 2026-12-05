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
	"sync/atomic"
	"testing"
	"time"

	iops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
	"github.com/stretchr/testify/require"
)

type rejectingDispatcher struct {
	handler *BaseTaskHandler
}

func (d rejectingDispatcher) Dispatch(task Task) { d.handler.Enqueue(task) }
func (rejectingDispatcher) Close() error         { return nil }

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
	task := NewScopedFnTask(&Context{CancelCB: cleanup}, IOTask, nil, cleanup)
	// The scheduler accepts the task before the full I/O worker rejects it.
	require.NoError(t, scheduler.Schedule(task))
	select {
	case <-cleaned:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not run after I/O worker rejection")
	}
	require.NoError(t, task.Cancel())
	require.Equal(t, int32(1), runs.Load())
	require.ErrorIs(t, task.GetError(), ErrTaskHandleEnqueue)
}
