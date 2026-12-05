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

package db

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	iops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
	"github.com/stretchr/testify/require"
)

type cancelTrackingScopedTask struct {
	*tasks.MultiScopedFnTask
	runs *atomic.Int32
}

func (task *cancelTrackingScopedTask) Cancel() error {
	task.runs.Add(1)
	return task.MultiScopedFnTask.Cancel()
}

func TestAsyncJobDispatcherRejection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scopes []common.ID
	}{
		{name: "without-scope"},
		{name: "with-scope", scopes: []common.ID{{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			handler := tasks.NewBaseEventHandler(ctx, "full")
			handler.OpC = make(chan iops.IOp, 1)
			handler.State.Store(ops.RUNNING)
			require.True(t, handler.SendOp(tasks.NewFnTask(&tasks.Context{}, tasks.MockTask, func() error { return nil })))

			dispatcher := newAsyncJobDispatcher()
			dispatcher.RegisterHandler(tasks.IOTask, handler)
			var runs atomic.Int32
			task := &cancelTrackingScopedTask{
				MultiScopedFnTask: tasks.NewMultiScopedFnTask(&tasks.Context{}, tasks.IOTask, tc.scopes, func() error { return nil }),
				runs:              &runs,
			}
			require.NoError(t, dispatcher.TryDispatch(task))
			require.Equal(t, int32(1), runs.Load())
			require.ErrorIs(t, task.GetError(), tasks.ErrTaskHandleEnqueue)
		})
	}
}
