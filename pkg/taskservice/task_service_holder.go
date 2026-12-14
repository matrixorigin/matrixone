// Copyright 2022 Matrix Origin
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
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
)

var (
	ErrNotReady = moerr.NewInvalidStateNoCtx("task store not ready")
)

type taskServiceHolder struct {
	rt                         runtime.Runtime
	addressFactory             func(context.Context, bool) (string, error)
	taskStorageFactorySelector func(string, string, string) TaskStorageFactory
	mu                         struct {
		sync.RWMutex
		closed  bool
		service TaskService
	}
}

// NewTaskServiceHolder create a task service hold, it will create task storage and task service from the hakeeper's schedule command.
func NewTaskServiceHolder(
	rt runtime.Runtime,
	addressFactory func(context.Context, bool) (string, error)) TaskServiceHolder {
	return NewTaskServiceHolderWithTaskStorageFactorySelector(rt, addressFactory, func(username, password, database string) TaskStorageFactory {
		return newMySQLBasedTaskStorageFactory(username, password, database)
	})
}

// NewTaskServiceHolderWithTaskStorageFactorySelector is similar to NewTaskServiceHolder, but with a special
// task storage facroty selector
func NewTaskServiceHolderWithTaskStorageFactorySelector(
	rt runtime.Runtime,
	addressFactory func(context.Context, bool) (string, error),
	selector func(string, string, string) TaskStorageFactory) TaskServiceHolder {
	return &taskServiceHolder{
		rt:                         rt,
		addressFactory:             addressFactory,
		taskStorageFactorySelector: selector,
	}
}

func (h *taskServiceHolder) Close() error {
	defer h.rt.Logger().LogAction("close service-holder",
		log.DefaultLogOptions().WithLevel(zap.DebugLevel))()

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.mu.closed {
		return nil
	}
	h.mu.closed = true
	if h.mu.service == nil {
		return nil
	}
	return h.mu.service.Close()
}

func (h *taskServiceHolder) Create(command logservicepb.CreateTaskService) error {
	// TODO: In any case, the username and password are not printed in the log, morpc needs to fix
	if command.User.Username == "" || command.User.Password == "" {
		h.rt.Logger().Debug("start task runner skipped",
			zap.String("reason", "empty task user and passwd"))
		return moerr.NewInvalidStateNoCtx("empty task user and passwd")
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.mu.closed {
		return ErrNotReady
	}
	if h.mu.service != nil {
		return nil
	}

	store := newRefreshableTaskStorage(
		h.rt,
		h.addressFactory,
		h.taskStorageFactorySelector(command.User.Username,
			command.User.Password,
			command.TaskDatabase))
	h.mu.service = NewTaskService(h.rt, store)
	return nil
}

func (h *taskServiceHolder) Get() (TaskService, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.mu.closed || h.mu.service == nil {
		return nil, false
	}
	return h.mu.service, true
}

type refreshableTaskStorage struct {
	rt             runtime.Runtime
	refreshC       chan *string
	stopper        *stopper.Stopper
	addressFactory func(context.Context, bool) (string, error)
	storeFactory   TaskStorageFactory
	mu             struct {
		sync.RWMutex
		closed bool
		// Each installation gets a distinct pointer, even at the same address.
		lastAddress *string
		store       TaskStorage
	}
}

func newRefreshableTaskStorage(
	rt runtime.Runtime,
	addressFactory func(context.Context, bool) (string, error),
	storeFactory TaskStorageFactory) TaskStorage {
	s := &refreshableTaskStorage{
		rt:             rt,
		refreshC:       make(chan *string, 1),
		addressFactory: addressFactory,
		storeFactory:   storeFactory,
		stopper: stopper.NewStopper("refresh-taskstorage",
			stopper.WithLogger(rt.Logger().RawLogger())),
	}
	s.refresh(context.Background(), nil)
	if err := s.stopper.RunTask(s.refreshTask); err != nil {
		panic(err)
	}
	return s
}

func (s *refreshableTaskStorage) Close() error {
	defer s.rt.Logger().LogAction("close refreshable-storage",
		log.DefaultLogOptions().WithLevel(zap.DebugLevel))()

	var err error
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return nil
	}
	s.mu.closed = true
	if s.mu.store != nil {
		err = s.mu.store.Close()
	}
	s.mu.Unlock()
	s.stopper.Stop()
	close(s.refreshC)
	return err
}

func (s *refreshableTaskStorage) PingContext(ctx context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.mu.store == nil {
		return nil
	}
	return s.mu.store.PingContext(ctx)
}

func (s *refreshableTaskStorage) AddAsyncTask(ctx context.Context, tasks ...task.AsyncTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AddAsyncTask(ctx, tasks...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateAsyncTask(ctx context.Context, tasks []task.AsyncTask, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateAsyncTask(ctx, tasks, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) DeleteAsyncTask(ctx context.Context, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.DeleteAsyncTask(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) QueryAsyncTask(ctx context.Context, conditions ...Condition) ([]task.AsyncTask, error) {
	var v []task.AsyncTask
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.QueryAsyncTask(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddCronTask(ctx context.Context, tasks ...task.CronTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AddCronTask(ctx, tasks...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) QueryCronTask(ctx context.Context, c ...Condition) ([]task.CronTask, error) {
	var v []task.CronTask
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.QueryCronTask(ctx, c...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateCronTask(ctx context.Context, cronTask task.CronTask, task task.AsyncTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateCronTask(ctx, cronTask, task)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddDaemonTask(ctx context.Context, tasks ...task.DaemonTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AddDaemonTask(ctx, tasks...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateDaemonTask(ctx, tasks, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	conditions ...Condition,
) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateDaemonTaskStatus(
			ctx, taskID, status, updateAt, endAt, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) DeleteDaemonTask(ctx context.Context, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.DeleteDaemonTask(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) QueryDaemonTask(ctx context.Context, conditions ...Condition) ([]task.DaemonTask, error) {
	var v []task.DaemonTask
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.QueryDaemonTask(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddSQLTask(ctx context.Context, tasks ...SQLTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AddSQLTask(ctx, tasks...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateSQLTask(ctx context.Context, tasks []SQLTask, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateSQLTask(ctx, tasks, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) DeleteSQLTask(ctx context.Context, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.DeleteSQLTask(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) QuerySQLTask(ctx context.Context, conditions ...Condition) ([]SQLTask, error) {
	var v []SQLTask
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.QuerySQLTask(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddSQLTaskRun(ctx context.Context, runs ...SQLTaskRun) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AddSQLTaskRun(ctx, runs...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateSQLTaskRun(ctx context.Context, runs []SQLTaskRun, conditions ...Condition) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateSQLTaskRun(ctx, runs, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) QuerySQLTaskRun(ctx context.Context, conditions ...Condition) ([]SQLTaskRun, error) {
	var v []SQLTaskRun
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.QuerySQLTaskRun(ctx, conditions...)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) QueryLatestSQLTaskRun(ctx context.Context, accountID uint32, taskIDs []uint64) ([]SQLTaskRun, error) {
	var v []SQLTaskRun
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.QueryLatestSQLTaskRun(ctx, accountID, taskIDs)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AcquireSQLTaskRun(ctx context.Context, sqlTask SQLTask, run SQLTaskRun) (uint64, error) {
	var v uint64
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AcquireSQLTaskRun(ctx, sqlTask, run)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) CompleteSQLTaskRun(ctx context.Context, run SQLTaskRun) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.CompleteSQLTaskRun(ctx, run)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) TriggerSQLTask(ctx context.Context, sqlTask SQLTask, asyncTask task.AsyncTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.TriggerSQLTask(ctx, sqlTask, asyncTask)
	}
	s.mu.RUnlock()
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) HeartbeatDaemonTask(ctx context.Context, tasks []task.DaemonTask) (int, error) {
	var v int
	var err error
	s.mu.RLock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.HeartbeatDaemonTask(ctx, tasks)
	}
	s.mu.RUnlock()
	if err != nil && !isOrdinaryTaskStorageConflict(err) {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddCDCTask(ctx context.Context, dt task.DaemonTask, callback func(context.Context, SqlExecutor) (int, error)) (int, error) {
	v, lastAddress, err := s.AddCdcTaskSub(ctx, dt, callback)
	if err != nil {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddCdcTaskSub(ctx context.Context, dt task.DaemonTask, callback func(context.Context, SqlExecutor) (int, error)) (int, *string, error) {
	var v int
	var err error
	s.mu.RLock()
	defer s.mu.RUnlock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.AddCDCTask(ctx, dt, callback)
	}
	return v, lastAddress, err
}

func (s *refreshableTaskStorage) UpdateOwnedCDCTask(ctx context.Context, owner CDCTaskOwner, target CDCTaskTransition, mutate func(context.Context, SqlExecutor) error) error {
	var err error
	var lastAddress *string
	func() {
		s.mu.RLock()
		defer s.mu.RUnlock()
		lastAddress = s.mu.lastAddress
		if s.mu.store == nil {
			err = cdcTaskStorageError(ErrNotReady, false)
		} else if err = s.mu.store.PingContext(ctx); err != nil {
			err = cdcTaskStorageError(err, false)
		} else {
			err = s.mu.store.UpdateOwnedCDCTask(ctx, owner, target, mutate)
		}
	}()
	var storeErr *CDCTaskStorageError
	if errors.As(err, &storeErr) && ctx.Err() == nil {
		s.maybeRefresh(lastAddress)
	}
	return err
}

func (s *refreshableTaskStorage) ClaimCDCRestart(ctx context.Context, task task.DaemonTask, previousRunner string, staleBefore time.Time) (bool, error) {
	var claimed bool
	var err error
	var lastAddress *string
	func() {
		s.mu.RLock()
		defer s.mu.RUnlock()
		lastAddress = s.mu.lastAddress
		if s.mu.store == nil {
			err = cdcTaskStorageError(ErrNotReady, false)
		} else if err = s.mu.store.PingContext(ctx); err != nil {
			err = cdcTaskStorageError(err, false)
		} else {
			claimed, err = s.mu.store.ClaimCDCRestart(ctx, task, previousRunner, staleBefore)
		}
	}()
	var storeErr *CDCTaskStorageError
	if errors.As(err, &storeErr) && ctx.Err() == nil {
		s.maybeRefresh(lastAddress)
	}
	return claimed, err
}

// isOrdinaryTaskStorageConflict reports a bare transactional conflict. The
// current store already executed the statement, so refreshing it cannot resolve
// the conflict. Joined errors may also contain commit or rollback failures and
// retain the existing refresh behavior.
func isOrdinaryTaskStorageConflict(err error) bool {
	if driverErr, ok := err.(*mysql.MySQLError); ok {
		return driverErr.Number == moerr.ErrTxnWWConflict
	}
	return moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict)
}

func (s *refreshableTaskStorage) UpdateCDCTask(ctx context.Context, targetStatus task.TaskStatus, callback func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error), conditions ...Condition) (int, error) {
	v, lastAddress, err := s.UpdateCdcTaskSub(ctx, targetStatus, callback, conditions...)
	if err != nil && !isOrdinaryTaskStorageConflict(err) {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateCdcTaskSub(ctx context.Context, targetStatus task.TaskStatus, callback func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error), conditions ...Condition) (int, *string, error) {
	var v int
	var err error
	s.mu.RLock()
	defer s.mu.RUnlock()
	lastAddress := s.mu.lastAddress
	if s.mu.store == nil {
		err = ErrNotReady
	} else if err = s.mu.store.PingContext(ctx); err == nil {
		v, err = s.mu.store.UpdateCDCTask(ctx, targetStatus, callback, conditions...)
	}
	return v, lastAddress, err
}

func (s *refreshableTaskStorage) maybeRefresh(lastAddress *string) bool {
	// The only writers publish a replacement or close the holder. In either
	// case a failure on the previous store needs no further refresh.
	if !s.mu.TryRLock() {
		return false
	}
	defer s.mu.RUnlock()
	if s.mu.closed || lastAddress != s.mu.lastAddress {
		return false
	}

	select {
	case s.refreshC <- lastAddress:
		return true
	default:
		return false
	}
}

func (s *refreshableTaskStorage) refreshTask(ctx context.Context) {
	defer s.rt.Logger().LogAction("close refresh-task",
		log.DefaultLogOptions().WithLevel(zap.DebugLevel))()

	for {
		select {
		case <-ctx.Done():
			return
		case lastAddress := <-s.refreshC:
			s.refresh(ctx, lastAddress)
			// see pkg/logservice/service_commands.go#132
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}
}

func nilTaskStorage(store TaskStorage) bool {
	v := reflect.ValueOf(store)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func (s *refreshableTaskStorage) refresh(ctx context.Context, lastAddress *string) {
	s.mu.RLock()
	stale := s.mu.closed || s.mu.lastAddress != lastAddress
	s.mu.RUnlock()
	if stale || ctx.Err() != nil {
		return
	}

	// Keep the current store available while resolving and creating its replacement.
	connectAddress, err := s.addressFactory(ctx, true)
	if err != nil {
		s.rt.Logger().Error(
			"taskservice.holder.refresh.failed",
			zap.Stringp("address", lastAddress),
			zap.Error(err))
		return
	}

	s.rt.Logger().Debug(
		"taskservice.holder.refresh.trying",
		zap.String("address", connectAddress),
	)
	store, err := s.storeFactory.Create(connectAddress)
	if err == nil && nilTaskStorage(store) {
		err = ErrNotReady
	}
	if err != nil {
		s.rt.Logger().Error(
			"taskservice.holder.refresh.failed",
			zap.String("address", connectAddress),
			zap.Error(err))
		return
	}

	// The refresh worker serializes replacements. Recheck the installation and
	// shutdown after lookup, and retire only the store we actually displace.
	s.mu.Lock()
	previous := s.mu.store
	same := reflect.ValueOf(store).Comparable() && store == previous
	if s.mu.closed || ctx.Err() != nil || s.mu.lastAddress != lastAddress {
		s.mu.Unlock()
		if !same {
			_ = store.Close()
		}
		return
	}
	// Any queued failure came from the previous installation. Leave room
	// for a failure on the new store before releasing the lock.
	select {
	case <-s.refreshC:
	default:
	}
	s.mu.store = store
	s.mu.lastAddress = &connectAddress
	s.mu.Unlock()

	if previous != nil && !same {
		if err := previous.Close(); err != nil {
			s.rt.Logger().Error("taskservice.holder.refresh.close-previous.failed",
				zap.Stringp("address", lastAddress), zap.Error(err))
		}
	}
	s.rt.Logger().Debug(
		"taskservice.holder.refresh.completed",
		zap.String("sql-address", connectAddress),
	)
}

type mysqlBasedStorageFactory struct {
	dsnTemplate string
}

// newMySQLBasedTaskStorageFactory creates a mysql based task storage factory using the special username, password and database
func newMySQLBasedTaskStorageFactory(username, password, database string) TaskStorageFactory {
	return &mysqlBasedStorageFactory{
		dsnTemplate: fmt.Sprintf("%s:%s@tcp(%s)/%s?readTimeout=15s&writeTimeout=15s&timeout=15s&parseTime=true&loc=Local&disable_txn_trace=1",
			username,
			password,
			"%s", database),
	}
}

func (f *mysqlBasedStorageFactory) Create(address string) (TaskStorage, error) {
	return newMysqlTaskStorage(fmt.Sprintf(f.dsnTemplate, address))
}

type fixedTaskStorageFactory struct {
	store TaskStorage
}

// NewFixedTaskStorageFactory returns the same storage handle on every Create.
func NewFixedTaskStorageFactory(store TaskStorage) TaskStorageFactory {
	// Give non-comparable values stable identity even through factory decorators.
	if !nilTaskStorage(store) && !reflect.ValueOf(store).Comparable() {
		store = &struct{ TaskStorage }{store}
	}
	return &fixedTaskStorageFactory{store: store}
}

func (f *fixedTaskStorageFactory) Create(address string) (TaskStorage, error) {
	return f.store, nil
}
