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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
)

type updateCDCTaskStorage struct {
	TaskStorage
	errs   []error
	calls  int
	closes atomic.Int32
}

func (s *updateCDCTaskStorage) UpdateCDCTask(
	ctx context.Context,
	status task.TaskStatus,
	callback func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error),
	conditions ...Condition,
) (int, error) {
	s.calls++
	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]
		return 0, err
	}
	return s.TaskStorage.UpdateCDCTask(ctx, status, callback, conditions...)
}

func (s *updateCDCTaskStorage) Close() error {
	s.closes.Add(1)
	return s.TaskStorage.Close()
}

type panicLeaseTaskStorage struct{ TaskStorage }

func (s *panicLeaseTaskStorage) UpdateOwnedCDCTask(context.Context, CDCTaskOwner, CDCTaskTransition, func(context.Context, SqlExecutor) error) error {
	panic("owned update panic")
}

func (s *panicLeaseTaskStorage) ClaimCDCRestart(context.Context, task.DaemonTask, string, time.Time) (bool, error) {
	panic("restart claim panic")
}

func TestRefreshTaskStorageUnlocksLeaseMethodsAfterPanic(t *testing.T) {
	for _, tc := range []struct {
		name  string
		call  func(*refreshableTaskStorage)
		panic string
	}{
		{
			name:  "owned update",
			panic: "owned update panic",
			call: func(s *refreshableTaskStorage) {
				_ = s.UpdateOwnedCDCTask(context.Background(), CDCTaskOwner{}, CDCTaskTransition{}, func(context.Context, SqlExecutor) error { return nil })
			},
		},
		{
			name:  "restart claim",
			panic: "restart claim panic",
			call: func(s *refreshableTaskStorage) {
				_, _ = s.ClaimCDCRestart(context.Background(), task.DaemonTask{}, "", time.Time{})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &panicLeaseTaskStorage{TaskStorage: NewMemTaskStorage()}
			s := newRefreshableTaskStorage(
				runtime.DefaultRuntime(),
				func(context.Context, bool) (string, error) { return "s1", nil },
				NewFixedTaskStorageFactory(store),
			).(*refreshableTaskStorage)
			require.PanicsWithValue(t, tc.panic, func() { tc.call(s) })
			done := make(chan error, 1)
			go func() { done <- s.Close() }()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("panic did not release the storage handle")
			}
		})
	}
}

func TestTaskHolderCanCreateTaskService(t *testing.T) {
	defer leaktest.AfterTest(t)()
	store := NewMemTaskStorage()
	h := NewTaskServiceHolderWithTaskStorageFactorySelector(
		runtime.DefaultRuntime(),
		func(ctx context.Context, random bool) (string, error) { return "", nil },
		func(s1, s2, s3 string) TaskStorageFactory {
			return NewFixedTaskStorageFactory(store)
		})
	require.NoError(t, h.Create(logservicepb.CreateTaskService{
		User:         logservicepb.TaskTableUser{Username: "u", Password: "p"},
		TaskDatabase: "d",
	}))
	defer func() {
		require.NoError(t, h.Close())
	}()
	s, ok := h.Get()
	assert.True(t, ok)
	assert.NotNil(t, s)
	assert.Equal(t, store, s.GetStorage().(*refreshableTaskStorage).mu.current.store)
}

func TestTaskHolderCreateWithEmptyCommandReturnError(t *testing.T) {
	store := NewMemTaskStorage()
	h := NewTaskServiceHolderWithTaskStorageFactorySelector(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "", nil },
		func(s1, s2, s3 string) TaskStorageFactory {
			return NewFixedTaskStorageFactory(store)
		})
	assert.Error(t, h.Create(logservicepb.CreateTaskService{}))
}

func TestTaskHolderNotCreatedCanClose(t *testing.T) {
	store := NewMemTaskStorage()
	h := NewTaskServiceHolderWithTaskStorageFactorySelector(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "", nil },
		func(s1, s2, s3 string) TaskStorageFactory {
			return NewFixedTaskStorageFactory(store)
		})
	assert.NoError(t, h.Close())
}

func TestTaskHolderRejectsCreateAfterClose(t *testing.T) {
	defer leaktest.AfterTest(t)()
	store := NewMemTaskStorage()
	h := NewTaskServiceHolderWithTaskStorageFactorySelector(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "", nil },
		func(string, string, string) TaskStorageFactory {
			return NewFixedTaskStorageFactory(store)
		})

	require.NoError(t, h.Close())
	err := h.Create(logservicepb.CreateTaskService{
		User:         logservicepb.TaskTableUser{Username: "u", Password: "p"},
		TaskDatabase: "d",
	})
	service, ok := h.Get()
	if ok {
		defer func() {
			require.NoError(t, service.Close())
		}()
	}
	require.ErrorIs(t, err, ErrNotReady)
	require.False(t, ok)
	require.Nil(t, service)
}

func TestTaskHolderConcurrentCreateAndClose(t *testing.T) {
	defer leaktest.AfterTest(t)()
	command := logservicepb.CreateTaskService{
		User:         logservicepb.TaskTableUser{Username: "u", Password: "p"},
		TaskDatabase: "d",
	}

	for range 50 {
		store := NewMemTaskStorage()
		h := NewTaskServiceHolderWithTaskStorageFactorySelector(
			runtime.DefaultRuntime(),
			func(context.Context, bool) (string, error) { return "", nil },
			func(string, string, string) TaskStorageFactory {
				return NewFixedTaskStorageFactory(store)
			})

		start := make(chan struct{})
		var wg sync.WaitGroup
		var createErr, closeErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			createErr = h.Create(command)
		}()
		go func() {
			defer wg.Done()
			<-start
			closeErr = h.Close()
		}()
		close(start)
		wg.Wait()

		require.NoError(t, closeErr)
		if createErr != nil {
			require.ErrorIs(t, createErr, ErrNotReady)
		}
		service, ok := h.Get()
		if ok {
			require.NoError(t, service.Close())
		}
		require.False(t, ok)
		require.Nil(t, service)
	}
}

func TestTaskHolderCanClose(t *testing.T) {
	store := NewMemTaskStorage()
	h := NewTaskServiceHolderWithTaskStorageFactorySelector(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "", nil },
		func(s1, s2, s3 string) TaskStorageFactory {
			return NewFixedTaskStorageFactory(store)
		})
	require.NoError(t, h.Create(logservicepb.CreateTaskService{
		User:         logservicepb.TaskTableUser{Username: "u", Password: "p"},
		TaskDatabase: "d",
	}))
	assert.NoError(t, h.Close())
}

func TestRefreshTaskStorageCanRefresh(t *testing.T) {
	defer leaktest.AfterTest(t)()
	ctx := t.Context()
	current, mock := newMockStorage(t)
	replacement := NewMemTaskStorage()
	address := "s1"
	var lookupErr error
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return address, lookupErr },
		&testStorageFactory{
			stores: map[string]TaskStorage{"s1": current, "s2": replacement, "typed-nil": (*mysqlTaskStorage)(nil)},
			errs:   map[string]error{"failed": errors.New("creation failed")},
		},
	).(*refreshableTaskStorage)
	defer func() { require.NoError(t, s.Close()) }()

	address = "s2"
	s.refresh(ctx, new("old"), nil)
	require.Same(t, current, s.mu.current.store)
	address = "s1"
	s.refresh(ctx, s.mu.lastAddress, nil) // The factory can return the active store.
	address, lookupErr = "s2", errors.New("address unavailable")
	s.refresh(ctx, s.mu.lastAddress, nil)
	address, lookupErr = "failed", nil
	s.refresh(ctx, s.mu.lastAddress, nil)
	for _, invalid := range []string{"unknown", "typed-nil"} {
		address = invalid
		s.refresh(ctx, s.mu.lastAddress, nil)
		require.Same(t, current, s.mu.current.store)
	}
	require.Equal(t, "s1", *s.mu.lastAddress)
	// Checking pointer identity alone misses a closed SQL pool.
	require.NoError(t, s.PingContext(ctx))

	mock.ExpectClose()
	address = "s2"
	s.refresh(ctx, s.mu.lastAddress, nil)
	require.Equal(t, "s2", *s.mu.lastAddress)
	require.Same(t, replacement, s.mu.current.store)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRefreshTaskStorageSameAddress(t *testing.T) {
	current := &updateCDCTaskStorage{TaskStorage: NewMemTaskStorage()}
	next := &updateCDCTaskStorage{TaskStorage: NewMemTaskStorage()}
	stores := map[string]TaskStorage{"s1": current}
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "s1", nil },
		&testStorageFactory{stores: stores}).(*refreshableTaskStorage)
	s.stopper.Stop() // Drive the worker synchronously.
	defer func() { require.NoError(t, s.Close()) }()

	old := s.mu.lastAddress
	stores["s1"] = next
	require.True(t, s.maybeRefresh(old))
	s.refresh(t.Context(), old, nil)
	require.Equal(t, int32(1), current.closes.Load())
	require.True(t, s.maybeRefresh(s.mu.lastAddress))
	require.Same(t, s.mu.lastAddress, <-s.refreshC)
	require.False(t, s.maybeRefresh(old))

	stores["s1"] = current
	s.refresh(t.Context(), old, nil)
	require.Same(t, next, s.mu.current.store)
	require.Zero(t, next.closes.Load())
}

func TestRefreshTaskStorageValueStore(t *testing.T) {
	// A TaskStorage value can contain a slice and cannot be compared with ==.
	type valueStore struct {
		TaskStorage
		tags []string
	}
	for _, fixed := range []bool{true, false} {
		current, mock := newMockStorage(t)
		store := valueStore{TaskStorage: current, tags: []string{"test"}}
		address := "s1"
		var factory TaskStorageFactory
		if fixed {
			factory = struct{ TaskStorageFactory }{NewFixedTaskStorageFactory(store)}
		} else {
			factory = &testStorageFactory{stores: map[string]TaskStorage{"s1": store, "s2": NewMemTaskStorage()}}
		}
		s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
			func(context.Context, bool) (string, error) { return address, nil }, factory,
		).(*refreshableTaskStorage)
		address = "s2"
		mock.ExpectClose()
		s.refresh(t.Context(), s.mu.lastAddress, nil)
		require.NoError(t, s.PingContext(t.Context()))
		if !fixed {
			require.NoError(t, mock.ExpectationsWereMet())
		}
		require.NoError(t, s.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	}
}

func TestRefreshTaskStorageCloseDuringLookup(t *testing.T) {
	current := &updateCDCTaskStorage{TaskStorage: NewMemTaskStorage()}
	next := &updateCDCTaskStorage{TaskStorage: NewMemTaskStorage()}
	started, release := make(chan struct{}), make(chan struct{})
	var calls int
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) {
			calls++
			if calls == 1 {
				return "s1", nil
			}
			close(started)
			<-release
			return "s2", nil
		}, &testStorageFactory{stores: map[string]TaskStorage{"s1": current, "s2": next}},
	).(*refreshableTaskStorage)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.refresh(context.Background(), s.mu.lastAddress, nil)
	}()
	select {
	case <-started:
	case <-done:
		require.NoError(t, s.Close())
		t.Fatal("refresh skipped the lookup")
	}
	if !s.mu.TryLock() {
		close(release)
		<-done
		require.NoError(t, s.Close())
		t.Fatal("lookup held the storage lock")
	}
	s.mu.Unlock()
	err := s.Close()
	close(release)
	<-done
	require.NoError(t, err)
	require.Equal(t, int32(1), current.closes.Load())
	require.Equal(t, int32(1), next.closes.Load())
	require.Equal(t, "s1", *s.mu.lastAddress)
}

func waitForStorageReplacement(t *testing.T, s *refreshableTaskStorage, old *string) {
	t.Helper()
	require.Eventually(t, func() bool {
		if !s.mu.TryRLock() {
			return false
		}
		defer s.mu.RUnlock()
		return s.mu.lastAddress != old
	}, 5*time.Second, time.Millisecond, "a callback must not block publication")
}

func TestRefreshTaskStorageHeartbeatDuringCDCTransaction(t *testing.T) {
	store, mock := newMockStorage(t)
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "s1", nil },
		NewFixedTaskStorageFactory(store),
	).(*refreshableTaskStorage)
	old := s.mu.lastAddress
	defer func() {
		require.NoError(t, s.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	}()

	mock.ExpectBegin()
	newInsertDaemonTaskExpect(t, mock)
	mock.ExpectCommit()
	mock.ExpectClose()
	dt := newCdcInfo(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan error, 1)
	_, err := s.AddCDCTask(t.Context(), dt, func(context.Context, SqlExecutor) (int, error) {
		// The transaction pins the original handle until this callback returns.
		go func() {
			_, err := s.HeartbeatDaemonTask(ctx, []task.DaemonTask{dt})
			done <- err
		}()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Error("heartbeat waited for the concurrent CDC transaction")
			return 1, nil
		}

		// A fixed factory publishes a new installation of the same handle.
		// The active transaction must neither block the refresh nor get closed.
		require.True(t, s.maybeRefresh(old))
		waitForStorageReplacement(t, s, old)
		assert.False(t, s.maybeRefresh(old))
		return 1, nil
	})
	require.NoError(t, err)
}

func TestHeartbeatConflictDoesNotRefresh(t *testing.T) {
	store, mock := newMockStorage(t)
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "s1", nil },
		NewFixedTaskStorageFactory(store),
	).(*refreshableTaskStorage)
	s.stopper.Stop() // Observe refresh requests without racing the worker.
	t.Cleanup(func() {
		mock.ExpectClose()
		require.NoError(t, s.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	conflict := &mysql.MySQLError{Number: moerr.ErrTxnWWConflict}
	tasks := []task.DaemonTask{newCdcInfo(t)}
	mock.ExpectBegin()
	mock.ExpectExec(heartbeatDaemonTask).WillReturnError(conflict)
	mock.ExpectRollback()
	_, err := s.HeartbeatDaemonTask(t.Context(), tasks)
	require.ErrorIs(t, err, conflict)
	require.Empty(t, s.refreshC)

	mock.ExpectBegin()
	mock.ExpectExec(heartbeatDaemonTask).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	n, err := s.HeartbeatDaemonTask(t.Context(), tasks)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	mock.ExpectBegin()
	mock.ExpectExec(heartbeatDaemonTask).WillReturnError(conflict)
	mock.ExpectRollback().WillReturnError(errors.New("rollback failed"))
	_, err = s.HeartbeatDaemonTask(t.Context(), tasks)
	require.ErrorContains(t, err, "rollback failed")
	require.Len(t, s.refreshC, 1)
}

func TestRefreshTaskStorageUpdateCDCConflictDoesNotRefresh(t *testing.T) {
	ctx := context.Background()
	conflict := &mysql.MySQLError{Number: moerr.ErrTxnWWConflict, Message: "w-w conflict"}
	storeErr := errors.New("storage failure")
	store := &updateCDCTaskStorage{
		TaskStorage: NewMemTaskStorage(),
		errs:        []error{conflict, conflict, storeErr},
	}
	replacement := NewMemTaskStorage()
	var address atomic.Value
	address.Store("s1")
	s := newRefreshableTaskStorage(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return address.Load().(string), nil },
		&testStorageFactory{stores: map[string]TaskStorage{
			"s1": store,
			"s2": replacement,
		}},
	).(*refreshableTaskStorage)
	// Stop the worker so refresh events remain queued until the test releases
	// them explicitly. This distinguishes conflict events from real store errors.
	s.stopper.Stop()
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	address.Store("s2")
	callback := func(context.Context, task.TaskStatus, map[CDCTaskKey]struct{}, SqlExecutor) (int, error) {
		return 0, nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		_, err := s.UpdateCDCTask(ctx, task.TaskStatus_RestartRequested, callback)
		require.ErrorIs(t, err, conflict)
	}
	require.Equal(t, 2, store.calls)
	require.Len(t, s.refreshC, 0, "ordinary conflicts must not enqueue a refresh")
	require.Equal(t, int32(0), store.closes.Load())
	snapshotState := func() (string, TaskStorage) {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return *s.mu.lastAddress, s.mu.current.store
	}
	actualAddress, actualStore := snapshotState()
	require.Equal(t, "s1", actualAddress)
	require.Equal(t, store, actualStore)

	_, err := s.UpdateCDCTask(ctx, task.TaskStatus_RestartRequested, callback)
	require.ErrorIs(t, err, storeErr)
	require.Len(t, s.refreshC, 1, "the permanent error must enqueue exactly one refresh")
	lastAddress := <-s.refreshC
	require.Equal(t, "s1", *lastAddress)
	s.refresh(ctx, lastAddress, nil)
	require.Equal(t, int32(1), store.closes.Load())
	actualAddress, actualStore = snapshotState()
	require.Equal(t, "s2", actualAddress)
	require.Equal(t, replacement, actualStore)
}

func TestRefreshTaskStorageCanClose(t *testing.T) {
	stores := map[string]TaskStorage{
		"s1": NewMemTaskStorage(),
		"s2": NewMemTaskStorage(),
	}
	address := "s1"
	s := newRefreshableTaskStorage(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return address, nil },
		&testStorageFactory{stores: stores}).(*refreshableTaskStorage)
	address = "s2"
	require.True(t, s.maybeRefresh(s.mu.lastAddress))
	require.NoError(t, s.Close())
	<-s.refreshC
}

func Test_refreshAddCdcTask(t *testing.T) {
	storage, mock := newMockStorage(t)

	stores := map[string]TaskStorage{
		"s1": storage,
		"s2": NewMemTaskStorage(),
	}
	address := "s1"
	s := newRefreshableTaskStorage(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return address, nil },
		&testStorageFactory{stores: stores}).(*refreshableTaskStorage)
	dt := newCdcInfo(t)

	mock.ExpectBegin()
	newInsertDaemonTaskExpect(t, mock)

	callback := func(context.Context, SqlExecutor) (int, error) {
		return 1, nil
	}

	mock.ExpectCommit()
	cnt, err := s.AddCDCTask(context.Background(), dt, callback)
	assert.NoError(t, err)
	assert.Greater(t, cnt, 0)

	mock.ExpectClose()

	address = "s2"
	require.True(t, s.maybeRefresh(s.mu.lastAddress))
	require.NoError(t, s.Close())
	<-s.refreshC

	_ = storage.Close()
}

func TestNewTaskServiceHolderDefault(t *testing.T) {
	h := NewTaskServiceHolder(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "127.0.0.1:3306", nil },
	)
	require.NotNil(t, h)
}

func TestRefreshTaskStoragePingHeartbeatAndUpdateCdc(t *testing.T) {
	defer leaktest.AfterTest(t)()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store := &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
	stores := map[string]TaskStorage{
		"s1": store,
	}
	s := newRefreshableTaskStorage(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "s1", nil },
		&testStorageFactory{stores: stores},
	).(*refreshableTaskStorage)
	defer func() {
		require.NoError(t, s.Close())
	}()

	require.NoError(t, s.PingContext(ctx))

	dt := newTestDaemonTask(1, "dt-1")
	dt.TaskStatus = task.TaskStatus_Running
	_, err := s.AddDaemonTask(ctx, dt)
	require.NoError(t, err)

	dt.LastHeartbeat = time.Now()
	affected, err := s.HeartbeatDaemonTask(ctx, []task.DaemonTask{dt})
	require.NoError(t, err)
	require.Equal(t, 1, affected)

	affected, err = s.UpdateCDCTask(ctx, task.TaskStatus_Canceled, nil)
	require.NoError(t, err)
	require.Equal(t, 0, affected)

	affected, lastAddress, err := s.UpdateCdcTaskSub(ctx, task.TaskStatus_Canceled, nil)
	require.NoError(t, err)
	require.Equal(t, 0, affected)
	require.Equal(t, "s1", *lastAddress)
	_, err = s.QueryAsyncTask(ctx)
	require.NoError(t, err)
	_, err = s.ClaimCDCRestart(ctx, dt, "", time.Time{})
	require.NoError(t, err)
	require.Equal(t, int32(1), store.pings.Load(), "only explicit PingContext should ping")
}

func TestRefreshTaskStorageErrNotReadyBranches(t *testing.T) {
	defer leaktest.AfterTest(t)()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	s := newRefreshableTaskStorage(
		runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "", assert.AnError },
		&testStorageFactory{stores: map[string]TaskStorage{}},
	).(*refreshableTaskStorage)
	defer func() {
		require.NoError(t, s.Close())
	}()

	require.NoError(t, s.PingContext(ctx))
	_, err := s.AddAsyncTask(ctx, newTestAsyncTask("a1"))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.UpdateAsyncTask(ctx, []task.AsyncTask{newTestAsyncTask("a2")})
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.DeleteAsyncTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.QueryAsyncTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.AddCronTask(ctx, newTestCronTask("c1", "* * * * * *"))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.QueryCronTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.UpdateCronTask(ctx, task.CronTask{}, task.AsyncTask{})
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.AddDaemonTask(ctx, newTestDaemonTask(1, "d1"))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.UpdateDaemonTask(ctx, []task.DaemonTask{newTestDaemonTask(1, "d2")})
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.DeleteDaemonTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.QueryDaemonTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.HeartbeatDaemonTask(ctx, []task.DaemonTask{newTestDaemonTask(1, "d3")})
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.AddSQLTask(ctx, newTestSQLTask("task-1", 1))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.UpdateSQLTask(ctx, []SQLTask{newTestSQLTask("task-2", 1)})
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.DeleteSQLTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.QuerySQLTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.AddSQLTaskRun(ctx, newTestSQLTaskRun(1, "task-1", SQLTaskStatusRunning))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.UpdateSQLTaskRun(ctx, []SQLTaskRun{newTestSQLTaskRun(1, "task-1", SQLTaskStatusSuccess)})
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.QuerySQLTaskRun(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.AcquireSQLTaskRun(ctx, newTestSQLTask("task-1", 1), newTestSQLTaskRun(1, "task-1", SQLTaskStatusRunning))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.CompleteSQLTaskRun(ctx, newTestSQLTaskRun(1, "task-1", SQLTaskStatusSuccess))
	require.ErrorIs(t, err, ErrNotReady)
	_, err = s.TriggerSQLTask(ctx, newTestSQLTask("task-1", 1), newTestAsyncTask("task-1:1"))
	require.ErrorIs(t, err, ErrNotReady)
}

func TestMySQLBasedTaskStorageFactoryCreate(t *testing.T) {
	factory := newMySQLBasedTaskStorageFactory("root", "111", "mo_task")
	store, err := factory.Create("127.0.0.1:3306")
	require.NoError(t, err)
	require.NotNil(t, store)
	require.NoError(t, store.Close())
}

type testStorageFactory struct {
	stores map[string]TaskStorage
	errs   map[string]error
}

func (f *testStorageFactory) Create(address string) (TaskStorage, error) {
	return f.stores[address], f.errs[address]
}

type leaseRefreshStorage struct {
	TaskStorage
	pings  atomic.Int32
	err    error
	closes atomic.Int32
}

func (s *leaseRefreshStorage) PingContext(ctx context.Context) error {
	s.pings.Add(1)
	return ctx.Err()
}

func (s *leaseRefreshStorage) UpdateOwnedCDCTask(ctx context.Context, _ CDCTaskOwner, _ CDCTaskTransition, mutate func(context.Context, SqlExecutor) error) error {
	if mutate != nil {
		if err := mutate(ctx, nil); err != nil {
			return err
		}
	}
	return s.err
}

func (s *leaseRefreshStorage) ClaimCDCRestart(context.Context, task.DaemonTask, string, time.Time) (bool, error) {
	return false, s.err
}

func (s *leaseRefreshStorage) Close() error {
	s.closes.Add(1)
	return s.TaskStorage.Close()
}

func TestRefreshDuringCDCLease(t *testing.T) {
	ctx := t.Context()
	old := &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
	next := &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
	row := newTestDaemonTask(7, "cdc")
	row.TaskStatus = task.TaskStatus_Running
	n, err := next.AddDaemonTask(ctx, row)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	stores := map[string]TaskStorage{"cn": old}
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "cn", nil },
		&testStorageFactory{stores: stores}).(*refreshableTaskStorage)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	token := s.mu.lastAddress
	stores["cn"] = next
	// Reproduce the wait cycle: an in-flight publication needs a second call
	// on this very holder after the refresh worker has reached publication.
	err = s.UpdateOwnedCDCTask(ctx, CDCTaskOwner{}, CDCTaskTransition{}, func(ctx context.Context, _ SqlExecutor) error {
		require.True(t, s.maybeRefresh(token))
		waitForStorageReplacement(t, s, token)
		require.Zero(t, old.closes.Load(), "the original transaction still needs its pool")
		require.False(t, s.maybeRefresh(token), "a late failure must not displace the replacement")
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := s.UpdateDaemonTaskStatus(canceled, row.ID, task.TaskStatus_PauseRequested, time.Now(), time.Time{})
		require.ErrorIs(t, err, context.Canceled)
		n, err := s.UpdateDaemonTaskStatus(ctx, row.ID, task.TaskStatus_PauseRequested, time.Now(), time.Time{}, WithTaskStatusCond(task.TaskStatus_Running))
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Zero(t, old.closes.Load())
		return nil
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return old.closes.Load() == 1 }, 5*time.Second, time.Millisecond)
	require.Zero(t, next.closes.Load())
	require.NoError(t, s.Close())
	require.Equal(t, int32(1), old.closes.Load())
	require.Equal(t, int32(1), next.closes.Load())
}

func TestTaskHolderCloseDuringCDCLease(t *testing.T) {
	store := &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
	h := NewTaskServiceHolderWithTaskStorageFactorySelector(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "cn", nil },
		func(string, string, string) TaskStorageFactory { return NewFixedTaskStorageFactory(store) }).(*taskServiceHolder)
	require.NoError(t, h.Create(logservicepb.CreateTaskService{User: logservicepb.TaskTableUser{Username: "u", Password: "p"}, TaskDatabase: "d"}))
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	svc, ok := h.Get()
	require.True(t, ok)
	s := svc.GetStorage().(*refreshableTaskStorage)
	token := s.mu.lastAddress
	done := make(chan error, 2)
	err := svc.UpdateOwnedCDCTask(t.Context(), CDCTaskOwner{}, CDCTaskTransition{}, func(ctx context.Context, _ SqlExecutor) error {
		// A fixed factory may install the same pool while the original pin is live.
		require.True(t, s.maybeRefresh(token))
		waitForStorageReplacement(t, s, token)
		for range 2 {
			go func() { done <- h.Close() }()
		}
		require.Eventually(t, func() bool {
			if !s.mu.TryRLock() {
				return false
			}
			defer s.mu.RUnlock()
			return s.mu.closed
		}, 5*time.Second, time.Millisecond)
		require.True(t, h.mu.TryRLock(), "close must release the service lock before draining")
		h.mu.RUnlock()
		_, ok := h.Get()
		require.False(t, ok)
		_, err := svc.QueryDaemonTask(ctx)
		require.ErrorIs(t, err, ErrNotReady)
		require.ErrorIs(t, s.PingContext(ctx), ErrNotReady)
		require.Zero(t, store.closes.Load())
		select {
		case <-done:
			t.Fatal("close returned while the original transaction was live")
		default:
		}
		return nil
	})
	require.NoError(t, err)
	for range 2 {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("close did not drain the transaction")
		}
	}
	require.Equal(t, int32(1), store.closes.Load())
}

func TestCDCLeaseRefreshClassification(t *testing.T) {
	conflict := &mysql.MySQLError{Number: moerr.ErrTxnWWConflict}
	failed := errors.New("storage failure")
	store := &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "cn", nil },
		NewFixedTaskStorageFactory(store)).(*refreshableTaskStorage)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.stopper.Stop()
	for _, tc := range []struct {
		name    string
		err     error
		refresh bool
	}{
		{"statement conflict", cdcTaskStorageError(conflict, false), false},
		{"commit conflict", cdcTaskStorageError(conflict, true), false},
		{"native conflict", cdcTaskStorageError(moerr.NewTxnWWConflictNoCtx(1, "conflict"), false), false},
		{"owner mismatch", &CDCTaskOwnerMismatch{err: failed}, false},
		{"rollback failure", errors.Join(cdcTaskStorageError(conflict, false), cdcTaskStorageError(failed, false)), true},
		{"joined storage failure", cdcTaskStorageError(errors.Join(conflict, failed), true), true},
		{"unknown commit", cdcTaskStorageError(failed, true), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store.err = tc.err
			check := func(err error) {
				t.Helper()
				assert.Same(t, tc.err, err)
				select {
				case token := <-s.refreshC:
					assert.True(t, tc.refresh, "unexpected refresh")
					assert.Same(t, s.mu.lastAddress, token)
				default:
					assert.False(t, tc.refresh, "missing refresh")
				}
			}
			check(s.UpdateOwnedCDCTask(t.Context(), CDCTaskOwner{}, CDCTaskTransition{}, nil))
			ok, err := s.ClaimCDCRestart(t.Context(), task.DaemonTask{}, "", time.Time{})
			require.False(t, ok)
			check(err)
		})
	}
}

func TestRefreshWithTwoBusyPools(t *testing.T) {
	for _, first := range []int{0, 1} {
		t.Run([]string{"oldest first", "newest first"}[first], func(t *testing.T) {
			stores := make([]*leaseRefreshStorage, 4)
			for i := range stores {
				stores[i] = &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
			}
			lookup := map[string]TaskStorage{"cn": stores[0]}
			s := newRefreshableTaskStorage(runtime.DefaultRuntime(), func(context.Context, bool) (string, error) { return "cn", nil }, &testStorageFactory{stores: lookup}).(*refreshableTaskStorage)
			defer func() { require.NoError(t, s.Close()) }()
			var release [2]func()
			for i := range release {
				h, token := s.acquire()
				require.NotNil(t, h)
				release[i] = sync.OnceFunc(h.release)
				defer release[i]()
				lookup["cn"] = stores[i+1]
				require.True(t, s.maybeRefresh(token))
				waitForStorageReplacement(t, s, token)
			}
			require.Zero(t, stores[0].closes.Load())
			require.Zero(t, stores[1].closes.Load())
			// A third failure must remain queued until either old pool drains.
			h, token := s.acquire()
			require.NotNil(t, h)
			h.release()
			lookup["cn"] = stores[3]
			require.True(t, s.maybeRefresh(token))
			require.Len(t, s.refreshC, 1)
			release[first]()
			waitForStorageReplacement(t, s, token)
			require.EqualValues(t, 1, stores[first].closes.Load())
			require.Zero(t, stores[1-first].closes.Load())
			require.Eventually(t, func() bool { return stores[2].closes.Load() == 1 }, 5*time.Second, time.Millisecond)
			release[1-first]()
			require.NoError(t, s.Close())
			for _, store := range stores {
				require.EqualValues(t, 1, store.closes.Load())
			}
		})
	}
}

func TestCanceledTaskCallsDoNotRefresh(t *testing.T) {
	store := &leaseRefreshStorage{TaskStorage: NewMemTaskStorage()}
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(), func(context.Context, bool) (string, error) { return "cn", nil }, NewFixedTaskStorageFactory(store)).(*refreshableTaskStorage)
	defer func() { require.NoError(t, s.Close()) }()
	s.stopper.Stop()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer stop()
	for _, ctx := range []context.Context{canceled, expired} {
		_, err := s.UpdateDaemonTaskStatus(ctx, 1, task.TaskStatus_PauseRequested, time.Now(), time.Time{})
		require.ErrorIs(t, err, ctx.Err())
		_, err = s.HeartbeatDaemonTask(ctx, nil)
		require.ErrorIs(t, err, ctx.Err())
		_, err = s.AddCDCTask(ctx, task.DaemonTask{}, nil)
		require.ErrorIs(t, err, ctx.Err())
		_, err = s.UpdateCDCTask(ctx, task.TaskStatus_Running, nil)
		require.ErrorIs(t, err, ctx.Err())
		err = s.UpdateOwnedCDCTask(ctx, CDCTaskOwner{}, CDCTaskTransition{}, func(context.Context, SqlExecutor) error {
			t.Fatal("a canceled lease must not execute the mutation")
			return nil
		})
		var storageErr *CDCTaskStorageError
		require.ErrorAs(t, err, &storageErr)
		require.ErrorIs(t, err, ctx.Err())
		require.False(t, storageErr.CommitUnknown)
		require.Zero(t, store.pings.Load())
		require.Empty(t, s.refreshC)
	}
}

func TestCanceledTaskBeforeFirstInstallation(t *testing.T) {
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return "", ErrNotReady },
		NewFixedTaskStorageFactory(NewMemTaskStorage())).(*refreshableTaskStorage)
	defer func() { require.NoError(t, s.Close()) }()
	s.stopper.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := s.QueryDaemonTask(ctx)
	require.ErrorIs(t, err, ErrNotReady)
	require.Empty(t, s.refreshC)
	_, err = s.QueryDaemonTask(t.Context())
	require.ErrorIs(t, err, ErrNotReady)
	require.Len(t, s.refreshC, 1)
}

func TestRefreshTaskStorageAfterWriteFailure(t *testing.T) {
	failed := errors.New("connection lost")
	first := &updateCDCTaskStorage{TaskStorage: NewMemTaskStorage(), errs: []error{failed}}
	next := &updateCDCTaskStorage{TaskStorage: NewMemTaskStorage()}
	address := "first"
	s := newRefreshableTaskStorage(runtime.DefaultRuntime(),
		func(context.Context, bool) (string, error) { return address, nil },
		&testStorageFactory{stores: map[string]TaskStorage{"first": first, "next": next}},
	).(*refreshableTaskStorage)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	token := s.mu.lastAddress
	address = "next"
	_, err := s.UpdateCDCTask(t.Context(), task.TaskStatus_Canceled, nil)
	require.ErrorIs(t, err, failed)
	waitForStorageReplacement(t, s, token)
	require.Equal(t, 1, first.calls)
	require.Zero(t, next.calls, "a failed write must not be replayed")
	_, err = s.UpdateCDCTask(t.Context(), task.TaskStatus_Canceled, nil)
	require.NoError(t, err)
	require.Equal(t, 1, next.calls)
}
