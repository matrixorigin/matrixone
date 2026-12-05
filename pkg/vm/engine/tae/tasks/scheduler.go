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
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	iops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
)

var (
	ErrDispatcherNotFound = moerr.NewInternalErrorNoCtx("tae sched: dispatcher not found")
	ErrSchedule           = moerr.NewInternalErrorNoCtx("tae sched: cannot schedule")
)

type Scheduler interface {
	Start()
	Stop()
	Schedule(Task) error
}

type TaskScheduler interface {
	Scheduler
	ScheduleTxnTask(ctx *Context, taskType TaskType, factory TxnTaskFactory) (Task, error)
	ScheduleMultiScopedTxnTask(ctx *Context, taskType TaskType, scopes []common.ID, factory TxnTaskFactory) (Task, error)
	ScheduleMultiScopedTxnTaskWithObserver(ctx *Context, taskType TaskType, scopes []common.ID, factory TxnTaskFactory, observers ...iops.Observer) (Task, error)
	ScheduleMultiScopedFn(ctx *Context, taskType TaskType, scopes []common.ID, fn FuncT) (Task, error)
	ScheduleFn(ctx *Context, taskType TaskType, fn func() error) (Task, error)
	ScheduleScopedFn(ctx *Context, taskType TaskType, scope *common.ID, fn func() error) (Task, error)

	CheckAsyncScopes(scopes []common.ID) error

	GetCheckpointedLSN() uint64
	GetPenddingLSNCnt() uint64
}

// cancellationConcurrency bounds admitted asynchronous cleanups and allows the
// accepted cleanup batch to drain concurrently during shutdown.
const cancellationConcurrency = 4

type BaseScheduler struct {
	ops.OpWorker
	idAlloc     *common.IdAllocator
	Dispatchers map[TaskType]Dispatcher
	cancelC     chan Task
	cancelSlots chan struct{}
	cancelWG    sync.WaitGroup
	stopOnce    sync.Once
}

func NewBaseScheduler(ctx context.Context, name string) *BaseScheduler {
	scheduler := &BaseScheduler{
		OpWorker:    *ops.NewOpWorker(ctx, name),
		idAlloc:     common.NewIdAllocator(1),
		Dispatchers: make(map[TaskType]Dispatcher),
		cancelC:     make(chan Task, cancellationConcurrency),
		cancelSlots: make(chan struct{}, cancellationConcurrency),
	}
	scheduler.ExecFunc = scheduler.doDispatch
	return scheduler
}

func (s *BaseScheduler) Start() {
	for i := 0; i < cancellationConcurrency; i++ {
		s.cancelWG.Add(1)
		go func() {
			defer s.cancelWG.Done()
			for task := range s.cancelC {
				RejectTask(task)
			}
		}()
	}
	s.OpWorker.Start()
}

func (s *BaseScheduler) RegisterDispatcher(t TaskType, dispatcher Dispatcher) {
	s.Dispatchers[t] = dispatcher
}

type CancellationReserver interface {
	ReserveCancellation() *CancellationReservation
}

func (s *BaseScheduler) ReserveCancellation() *CancellationReservation {
	select {
	case s.cancelSlots <- struct{}{}:
		return &CancellationReservation{slots: s.cancelSlots}
	default:
		return nil
	}
}

func (s *BaseScheduler) Schedule(task Task) error {
	// task.AttachID(s.idAlloc())
	scoped, ok := task.(*ScopedFnTask)
	if ok && scoped.cancelFn != nil && scoped.cancelReservation == nil {
		scoped.cancelReservation = s.ReserveCancellation()
		if scoped.cancelReservation == nil {
			// Without a reservation the caller retains cleanup ownership and handles
			// this immediate scheduling rejection synchronously.
			return ErrSchedule
		}
	}
	if !s.SendOp(task) {
		if ok {
			scoped.releaseCancellation()
		}
		return ErrSchedule
	}
	return nil
}

func (s *BaseScheduler) doDispatch(op iops.IOp) {
	task := op.(Task)
	dispatcher := s.Dispatchers[task.Type()]
	if dispatcher == nil {
		logutil.Errorf("No dispatcher found for %d[T] Task", task.Type())
		panic(ErrDispatcherNotFound)
	}
	if dispatcher.Dispatch(task) {
		return
	}
	scoped, ok := task.(*ScopedFnTask)
	if !ok || scoped.cancelFn == nil {
		RejectTask(task)
		return
	}
	select {
	case s.cancelC <- task:
	default:
		// Every accepted slow cleanup owns a reservation until Execute or Cancel
		// finishes, which guarantees queue capacity at this point.
		panic("tae: cancellation reservation invariant violated")
	}
}

func (s *BaseScheduler) Stop() {
	s.stopOnce.Do(func() {
		s.OpWorker.Stop()
		close(s.cancelC)
		s.cancelWG.Wait()
		for _, d := range s.Dispatchers {
			d.Close()
		}
	})
}
