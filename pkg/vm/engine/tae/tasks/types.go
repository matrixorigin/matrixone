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
	"hash/fnv"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
)

var (
	ErrBadTaskRequestPara    = moerr.NewInternalErrorNoCtx("tae scheduler: bad task request parameters")
	ErrScheduleScopeConflict = moerr.NewInternalErrorNoCtx("tae scheduler: scope conflict")
)

type FuncT = func() error

type TaskType uint16

var taskIdAllocator *common.IdAllocator

const (
	NoopTask TaskType = iota
	MockTask
	CustomizedTask

	DataCompactionTask
	CheckpointTask
	GCTask
	IOTask
	FlushTableTailTask
)

var taskNames = map[TaskType]string{
	NoopTask:           "Noop",
	MockTask:           "Mock",
	DataCompactionTask: "Compaction",
	CheckpointTask:     "Checkpoint",
	GCTask:             "GC",
	IOTask:             "IO",
	FlushTableTailTask: "FlushTableTail",
}

func RegisterType(t TaskType, name string) {
	_, ok := taskNames[t]
	if ok {
		panic(moerr.NewInternalErrorNoCtxf("duplicate task type: %d, %s", t, name))
	}
	taskNames[t] = name
}

func TaskName(t TaskType) string {
	return taskNames[t]
}

func init() {
	taskIdAllocator = common.NewIdAllocator(1)
}

type TxnTaskFactory = func(ctx *Context, txn txnif.AsyncTxn) (Task, error)

func NextTaskId() uint64 {
	return taskIdAllocator.Alloc()
}

type Task interface {
	base.IOp
	ID() uint64
	Type() TaskType
	Cancel() error
	Name() string
}

type ScopedTask interface {
	Task
	Scope() *common.ID
}

type MScopedTask interface {
	Task
	Scopes() []common.ID
}

var DefaultScopeSharder = func(scope *common.ID) int {
	if scope == nil {
		return 0
	}
	hasher := fnv.New64a()
	hasher.Write(types.EncodeUint64(&scope.TableID))
	hasher.Write(types.EncodeUuid(scope.SegmentID()))
	return int(hasher.Sum64())
}

func IsSameScope(left, right *common.ID) bool {
	return left.TableID == right.TableID && left.SegmentID().Eq(*right.SegmentID())
}

type FnTask struct {
	*BaseTask
	Fn FuncT
}

func NewFnTask(ctx *Context, taskType TaskType, fn FuncT) *FnTask {
	task := &FnTask{
		Fn: fn,
	}
	task.BaseTask = NewBaseTask(task, taskType, ctx)
	return task
}

func (task *FnTask) Execute(ctx context.Context) error {
	return task.Fn()
}

// CancellationReservation transfers one bounded cleanup slot between owners.
// Release is idempotent and safe for concurrent terminal paths.
type CancellationReservation struct {
	slots chan struct{}
	once  sync.Once
}

func (r *CancellationReservation) Release() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		if r.slots != nil {
			<-r.slots
			r.slots = nil
		}
	})
}

type ScopedFnTask struct {
	*FnTask
	scope             *common.ID
	cancelFn          FuncT
	cancelReservation *CancellationReservation
	once              sync.Once
	err               error
}

func NewScopedFnTask(ctx *Context, taskType TaskType, scope *common.ID, fn FuncT) *ScopedFnTask {
	task := &ScopedFnTask{
		FnTask: new(FnTask),
		scope:  scope,
	}
	if ctx != nil {
		task.cancelFn = ctx.CancelCB
		task.cancelReservation = ctx.CancelReservation
	}
	task.Fn = fn
	task.BaseTask = NewBaseTask(task, taskType, ctx)
	return task
}

func (task *ScopedFnTask) Scope() *common.ID { return task.scope }

func (task *ScopedFnTask) releaseCancellation() {
	if task.cancelReservation != nil {
		task.cancelReservation.Release()
		task.cancelReservation = nil
	}
}

// Execute and Cancel share one terminal execution when a cancellation callback
// is configured. A final worker rejection therefore runs the same cleanup once.
func (task *ScopedFnTask) Execute(ctx context.Context) error {
	if task.cancelFn == nil {
		return task.Fn()
	}
	task.once.Do(func() {
		defer task.releaseCancellation()
		task.err = task.Fn()
	})
	return task.err
}

func (task *ScopedFnTask) Cancel() error {
	if task.cancelFn == nil {
		return nil
	}
	task.once.Do(func() {
		defer task.releaseCancellation()
		task.err = task.cancelFn()
	})
	return task.err
}

type MultiScopedFnTask struct {
	*FnTask
	scopes []common.ID
}

func NewMultiScopedFnTask(ctx *Context, taskType TaskType, scopes []common.ID, fn FuncT) *MultiScopedFnTask {
	task := &MultiScopedFnTask{
		FnTask: new(FnTask),
		scopes: scopes,
	}
	task.Fn = fn
	task.BaseTask = NewBaseTask(task, taskType, ctx)
	return task
}

func (task *MultiScopedFnTask) Scopes() []common.ID {
	return task.scopes
}
