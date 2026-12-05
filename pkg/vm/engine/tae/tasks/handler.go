// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
)

var (
	ErrTaskHandleEnqueue = moerr.NewInternalErrorNoCtx("tae: task handle enqueue")
)

type BaseTaskHandler struct {
	ops.OpWorker
}

func NewBaseEventHandler(ctx context.Context, name string) *BaseTaskHandler {
	h := &BaseTaskHandler{
		OpWorker: *ops.NewOpWorker(ctx, name),
	}
	return h
}

func (h *BaseTaskHandler) Enqueue(task Task) bool {
	return h.SendOp(task)
}

// RejectTask completes cleanup before publishing rejection to waiters and observers.
func RejectTask(task Task) {
	if err := task.Cancel(); err != nil {
		logutil.Warnf("%v", err)
	}
	task.SetError(ErrTaskHandleEnqueue)
}

func (h *BaseTaskHandler) Execute(task Task) {
	h.ExecFunc(task)
}

func (h *BaseTaskHandler) Close() error {
	h.Stop()
	return nil
}

type singleWorkerHandler struct {
	BaseTaskHandler
}

func NewSingleWorkerHandler(ctx context.Context, name string) *singleWorkerHandler {
	h := &singleWorkerHandler{
		BaseTaskHandler: *NewBaseEventHandler(ctx, name),
	}
	return h
}
