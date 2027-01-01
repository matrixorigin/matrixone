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
	"sync/atomic"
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
	closeOnce                  sync.Once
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

func (h *taskServiceHolder) Close() (err error) {
	h.closeOnce.Do(func() {
		defer h.rt.Logger().LogAction("close service-holder",
			log.DefaultLogOptions().WithLevel(zap.DebugLevel))()
		h.mu.Lock()
		h.mu.closed = true
		service := h.mu.service
		h.mu.Unlock()
		// A draining operation may still need to look up the service.
		if service != nil {
			err = service.Close()
		}
	})
	return err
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

// A handle lives until every call admitted on this physical store returns.
// Reinstalling the same store changes the refresh token, not its lifetime.
type taskStorageHandle struct {
	store   TaskStorage
	refs    atomic.Int64
	drained chan struct{}
}

type refreshableTaskStorage struct {
	closeOnce      sync.Once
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
		current     *taskStorageHandle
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
	s.refresh(context.Background(), nil, nil)
	if err := s.stopper.RunTask(s.refreshTask); err != nil {
		panic(err)
	}
	return s
}

func (s *refreshableTaskStorage) Close() (err error) {
	s.closeOnce.Do(func() {
		defer s.rt.Logger().LogAction("close refreshable-storage",
			log.DefaultLogOptions().WithLevel(zap.DebugLevel))()

		s.mu.Lock()
		s.mu.closed = true
		current := s.mu.current
		s.mu.Unlock()

		s.stopper.Stop()
		close(s.refreshC)
		if current != nil {
			current.release()
			<-current.drained
			err = current.store.Close()
		}
	})
	return err
}

// The installation owns one reference. Once detached, only in-flight calls
// can still hold the handle. The final release only signals the worker.
func (h *taskStorageHandle) release() {
	if h.refs.Add(-1) == 0 {
		close(h.drained)
	}
}

func (s *refreshableTaskStorage) closeRetired(h *taskStorageHandle) {
	if err := h.store.Close(); err != nil {
		s.rt.Logger().Error("taskservice.holder.refresh.close-previous.failed", zap.Error(err))
	}
}

// Pin under the publication lock, never across a ping, SQL or callback.
func (s *refreshableTaskStorage) acquire() (*taskStorageHandle, *string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.mu.closed {
		return nil, s.mu.lastAddress
	}
	current := s.mu.current
	if current != nil {
		current.refs.Add(1)
	}
	return current, s.mu.lastAddress
}

func (s *refreshableTaskStorage) PingContext(ctx context.Context) error {
	h, address := s.acquire()
	if h == nil {
		// Before the first successful installation there is no pool to ping.
		if address == nil {
			return nil
		}
		return ErrNotReady
	}
	defer h.release()
	return h.store.PingContext(ctx)
}

func callTaskStorage[T any](s *refreshableTaskStorage, ctx context.Context, call func(TaskStorage) (T, error)) (T, *string, error) {
	h, address := s.acquire()
	var zero T
	if h == nil {
		return zero, address, ErrNotReady
	}
	defer h.release()
	// The operation itself checks connectivity. A preflight may use another
	// pooled connection and cannot establish that the operation will succeed.
	if err := ctx.Err(); err != nil {
		return zero, address, err
	}
	value, err := call(h.store)
	return value, address, err
}

func withTaskStorage[T any](s *refreshableTaskStorage, ctx context.Context, call func(TaskStorage) (T, error)) (T, error) {
	value, address, err := callTaskStorage(s, ctx, call)
	if err != nil && ctx.Err() == nil {
		s.maybeRefresh(address)
	}
	return value, err
}

func (s *refreshableTaskStorage) AddAsyncTask(ctx context.Context, tasks ...task.AsyncTask) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.AddAsyncTask(ctx, tasks...)
	})
}

func (s *refreshableTaskStorage) UpdateAsyncTask(ctx context.Context, tasks []task.AsyncTask, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateAsyncTask(ctx, tasks, conditions...)
	})
}

func (s *refreshableTaskStorage) DeleteAsyncTask(ctx context.Context, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.DeleteAsyncTask(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) QueryAsyncTask(ctx context.Context, conditions ...Condition) ([]task.AsyncTask, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) ([]task.AsyncTask, error) {
		return store.QueryAsyncTask(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) AddCronTask(ctx context.Context, tasks ...task.CronTask) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.AddCronTask(ctx, tasks...)
	})
}

func (s *refreshableTaskStorage) QueryCronTask(ctx context.Context, c ...Condition) ([]task.CronTask, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) ([]task.CronTask, error) {
		return store.QueryCronTask(ctx, c...)
	})
}

func (s *refreshableTaskStorage) UpdateCronTask(ctx context.Context, cronTask task.CronTask, task task.AsyncTask) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateCronTask(ctx, cronTask, task)
	})
}

func (s *refreshableTaskStorage) AddDaemonTask(ctx context.Context, tasks ...task.DaemonTask) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.AddDaemonTask(ctx, tasks...)
	})
}

func (s *refreshableTaskStorage) UpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateDaemonTask(ctx, tasks, conditions...)
	})
}

func (s *refreshableTaskStorage) UpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	conditions ...Condition,
) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateDaemonTaskStatus(
			ctx, taskID, status, updateAt, endAt, conditions...)
	})
}

func (s *refreshableTaskStorage) DeleteDaemonTask(ctx context.Context, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.DeleteDaemonTask(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) QueryDaemonTask(ctx context.Context, conditions ...Condition) ([]task.DaemonTask, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) ([]task.DaemonTask, error) {
		return store.QueryDaemonTask(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) AddSQLTask(ctx context.Context, tasks ...SQLTask) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.AddSQLTask(ctx, tasks...)
	})
}

func (s *refreshableTaskStorage) UpdateSQLTask(ctx context.Context, tasks []SQLTask, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateSQLTask(ctx, tasks, conditions...)
	})
}

func (s *refreshableTaskStorage) DeleteSQLTask(ctx context.Context, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.DeleteSQLTask(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) QuerySQLTask(ctx context.Context, conditions ...Condition) ([]SQLTask, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) ([]SQLTask, error) {
		return store.QuerySQLTask(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) AddSQLTaskRun(ctx context.Context, runs ...SQLTaskRun) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.AddSQLTaskRun(ctx, runs...)
	})
}

func (s *refreshableTaskStorage) UpdateSQLTaskRun(ctx context.Context, runs []SQLTaskRun, conditions ...Condition) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateSQLTaskRun(ctx, runs, conditions...)
	})
}

func (s *refreshableTaskStorage) QuerySQLTaskRun(ctx context.Context, conditions ...Condition) ([]SQLTaskRun, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) ([]SQLTaskRun, error) {
		return store.QuerySQLTaskRun(ctx, conditions...)
	})
}

func (s *refreshableTaskStorage) QueryLatestSQLTaskRun(ctx context.Context, accountID uint32, taskIDs []uint64) ([]SQLTaskRun, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) ([]SQLTaskRun, error) {
		return store.QueryLatestSQLTaskRun(ctx, accountID, taskIDs)
	})
}

func (s *refreshableTaskStorage) AcquireSQLTaskRun(ctx context.Context, sqlTask SQLTask, run SQLTaskRun) (uint64, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (uint64, error) {
		return store.AcquireSQLTaskRun(ctx, sqlTask, run)
	})
}

func (s *refreshableTaskStorage) CompleteSQLTaskRun(ctx context.Context, run SQLTaskRun) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.CompleteSQLTaskRun(ctx, run)
	})
}

func (s *refreshableTaskStorage) TriggerSQLTask(ctx context.Context, sqlTask SQLTask, asyncTask task.AsyncTask) (int, error) {
	return withTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.TriggerSQLTask(ctx, sqlTask, asyncTask)
	})
}

func (s *refreshableTaskStorage) HeartbeatDaemonTask(ctx context.Context, tasks []task.DaemonTask) (int, error) {
	v, address, err := callTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.HeartbeatDaemonTask(ctx, tasks)
	})
	if err != nil && ctx.Err() == nil && !IsTaskStorageWriteConflict(err) {
		s.maybeRefresh(address)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddCDCTask(ctx context.Context, dt task.DaemonTask, callback func(context.Context, SqlExecutor) (int, error)) (int, error) {
	v, address, err := s.AddCdcTaskSub(ctx, dt, callback)
	if err != nil && ctx.Err() == nil {
		s.maybeRefresh(address)
	}
	return v, err
}

func (s *refreshableTaskStorage) AddCdcTaskSub(ctx context.Context, dt task.DaemonTask, callback func(context.Context, SqlExecutor) (int, error)) (int, *string, error) {
	return callTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.AddCDCTask(ctx, dt, callback)
	})
}

func (s *refreshableTaskStorage) UpdateOwnedCDCTask(ctx context.Context, owner CDCTaskOwner, target CDCTaskTransition, mutate func(context.Context, SqlExecutor) error) error {
	_, err := s.withCDCLease(ctx, func(store TaskStorage) (bool, error) {
		return false, store.UpdateOwnedCDCTask(ctx, owner, target, mutate)
	})
	return err
}

func (s *refreshableTaskStorage) ClaimCDCRestart(ctx context.Context, task task.DaemonTask, previousRunner string, staleBefore time.Time) (bool, error) {
	return s.withCDCLease(ctx, func(store TaskStorage) (bool, error) {
		return store.ClaimCDCRestart(ctx, task, previousRunner, staleBefore)
	})
}

func (s *refreshableTaskStorage) withCDCLease(ctx context.Context, call func(TaskStorage) (bool, error)) (bool, error) {
	h, address := s.acquire()
	var ok bool
	var err error
	if h == nil {
		err = cdcTaskStorageError(ErrNotReady, false)
	} else {
		defer h.release()
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = cdcTaskStorageError(ctxErr, false)
		} else {
			ok, err = call(h.store)
		}
	}
	if err != nil && ctx.Err() == nil && shouldRefreshCDCLease(err) {
		s.maybeRefresh(address)
	}
	return ok, err
}

func shouldRefreshCDCLease(err error) bool {
	// Only unwrap the lease boundary itself. A joined failure may contain a
	// second commit or rollback error even if the first error is a conflict.
	if storageErr, ok := err.(*CDCTaskStorageError); ok {
		return !IsTaskStorageWriteConflict(storageErr.Err)
	}
	var storageErr *CDCTaskStorageError
	return errors.As(err, &storageErr)
}

// IsTaskStorageWriteConflict reports a bare transactional conflict. The
// current store already executed the statement, so refreshing it cannot resolve
// the conflict. Joined errors may also contain commit or rollback failures and
// retain the existing refresh behavior.
func IsTaskStorageWriteConflict(err error) bool {
	if driverErr, ok := err.(*mysql.MySQLError); ok {
		return driverErr.Number == moerr.ErrTxnWWConflict
	}
	return moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict)
}

func (s *refreshableTaskStorage) UpdateCDCTask(ctx context.Context, targetStatus task.TaskStatus, callback func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error), conditions ...Condition) (int, error) {
	v, lastAddress, err := s.UpdateCdcTaskSub(ctx, targetStatus, callback, conditions...)
	if err != nil && ctx.Err() == nil && !IsTaskStorageWriteConflict(err) {
		s.maybeRefresh(lastAddress)
	}
	return v, err
}

func (s *refreshableTaskStorage) UpdateCdcTaskSub(ctx context.Context, targetStatus task.TaskStatus, callback func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error), conditions ...Condition) (int, *string, error) {
	return callTaskStorage(s, ctx, func(store TaskStorage) (int, error) {
		return store.UpdateCDCTask(ctx, targetStatus, callback, conditions...)
	})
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

	// Keep one busy retired pool off the refresh path. If another is
	// displaced, service whichever drains first before admitting more work.
	// This bounds the holder to the active pool and two retired pools.
	var pending *taskStorageHandle
	var drained <-chan struct{}
	for {
		select {
		case <-ctx.Done():
			if pending != nil {
				<-drained
				s.closeRetired(pending)
			}
			return
		case <-drained:
			s.closeRetired(pending)
			pending, drained = nil, nil
		case address := <-s.refreshC:
			old := s.refresh(ctx, address, pending)
			if old == nil {
				continue
			}
			if pending != nil {
				select {
				case <-old.drained:
					s.closeRetired(old)
					continue
				case <-drained:
					s.closeRetired(pending)
				}
			}
			pending, drained = old, old.drained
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

func (s *refreshableTaskStorage) refresh(ctx context.Context, lastAddress *string, pending *taskStorageHandle) *taskStorageHandle {
	s.mu.RLock()
	stale := s.mu.closed || s.mu.lastAddress != lastAddress
	s.mu.RUnlock()
	if stale || ctx.Err() != nil {
		return nil
	}

	// Keep the current store available while resolving and creating its replacement.
	connectAddress, err := s.addressFactory(ctx, true)
	if err != nil {
		s.rt.Logger().Error(
			"taskservice.holder.refresh.failed",
			zap.Stringp("address", lastAddress),
			zap.Error(err))
		return nil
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
		return nil
	}

	// A factory must not reinstall a pool already draining on this worker.
	if pending != nil && reflect.ValueOf(store).Comparable() && store == pending.store {
		return nil
	}

	// The refresh worker serializes replacements. Recheck the installation and
	// shutdown after lookup, and retire only the store we actually displace.
	s.mu.Lock()
	previous := s.mu.current
	same := previous != nil && reflect.ValueOf(store).Comparable() && store == previous.store
	if s.mu.closed || ctx.Err() != nil || s.mu.lastAddress != lastAddress {
		s.mu.Unlock()
		if !same {
			_ = store.Close()
		}
		return nil
	}
	// Any queued failure came from the previous installation. Leave room
	// for a failure on the new store before releasing the lock.
	select {
	case <-s.refreshC:
	default:
	}
	if !same {
		s.mu.current = &taskStorageHandle{store: store, drained: make(chan struct{})}
		s.mu.current.refs.Store(1)
	}
	s.mu.lastAddress = &connectAddress
	s.mu.Unlock()

	s.rt.Logger().Debug("taskservice.holder.refresh.completed", zap.String("sql-address", connectAddress))
	if previous != nil && !same {
		previous.release()
		select {
		case <-previous.drained:
			s.closeRetired(previous)
		default:
			return previous
		}
	}
	return nil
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
