// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package taskservice

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
)

// staleRefreshStorage runs afterRead once, between the read of the next query
// and the return of its rows, so that the caller continues with old rows.
type staleRefreshStorage struct {
	TaskStorage
	afterRead atomic.Pointer[func()]
}

func (s *staleRefreshStorage) runAfterRead() {
	if f := s.afterRead.Swap(nil); f != nil {
		(*f)()
	}
}

func (s *staleRefreshStorage) QueryCronTask(ctx context.Context, conds ...Condition) ([]task.CronTask, error) {
	values, err := s.TaskStorage.QueryCronTask(ctx, conds...)
	s.runAfterRead()
	return values, err
}

func (s *staleRefreshStorage) QuerySQLTask(ctx context.Context, conds ...Condition) ([]SQLTask, error) {
	values, err := s.TaskStorage.QuerySQLTask(ctx, conds...)
	s.runAfterRead()
	return values, err
}

const staleRefreshCron = "0 0 * * * *"

// Both tests use a fake clock: the refresh query reads its rows one second
// before the task is due and returns them one second after the task has fired.
func fireBeforeQueryReturns(next int64, storage *staleRefreshStorage) {
	due := time.UnixMilli(next)
	time.Sleep(time.Until(due.Add(-time.Second)))
	hold := func() { time.Sleep(time.Until(due.Add(time.Second))) }
	storage.afterRead.Store(&hold)
}

func TestSQLTaskRunsOnceWhenRefreshReadsOldRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := NewMemTaskStorage().(*memTaskStorage)
		storage := &staleRefreshStorage{TaskStorage: mem}
		s := NewTaskService(runtime.DefaultRuntime(), storage).(*taskService)
		defer func() { require.NoError(t, s.Close()) }()
		// The test calls the refresh itself, so the ticker is not started.
		s.sqlCrons.stopper = stopper.NewStopper("sql-task-crons")
		s.sqlCrons.jobs = make(map[uint64]*sqlTaskCronJob)
		defer func() {
			s.sqlCrons.stopper.Stop()
			for id := range s.sqlCrons.jobs {
				s.removeSQLTask(id)
			}
		}()

		v := newTestSQLTask("stale-refresh", 1)
		v.CronExpr = staleRefreshCron
		v.Timezone = "UTC"
		next, err := NextSQLTaskFireTime(s.cronParser, v.CronExpr, v.Timezone, time.Now())
		require.NoError(t, err)
		v.NextFireTime = next
		mustAddTestSQLTask(t, mem, 1, v)
		v = mustGetTestSQLTask(t, mem, 1)[0]
		s.loadSQLTasks(t.Context())
		job := s.sqlCrons.jobs[v.TaskID]

		fireBeforeQueryReturns(next, storage)
		s.loadSQLTasks(t.Context())
		synctest.Wait()
		require.Equal(t, uint64(1), job.taskSnapshot().TriggerCount, "the task must fire during the query")
		requireTestSQLTaskRuns(t, mem, 1)

		// Later refreshes add no run, and the next scheduled time still runs.
		s.loadSQLTasks(t.Context())
		synctest.Wait()
		requireTestSQLTaskRuns(t, mem, 1)
		time.Sleep(time.Hour)
		synctest.Wait()
		requireTestSQLTaskRuns(t, mem, 2)
	})
}

func requireTestSQLTaskRuns(t *testing.T, s TaskStorage, runs int) {
	t.Helper()
	mustGetTestAsyncTask(t, s, runs)
	require.Equal(t, uint64(runs), mustGetTestSQLTask(t, s, 1)[0].TriggerCount)
}

func TestCronTaskRunsOnceWhenRefreshReadsOldRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := NewMemTaskStorage().(*memTaskStorage)
		storage := &staleRefreshStorage{TaskStorage: mem}
		s := NewTaskService(runtime.DefaultRuntime(), storage).(*taskService)
		defer func() { require.NoError(t, s.Close()) }()
		// The test calls the refresh itself, so the ticker is not started.
		s.crons.stopper = stopper.NewStopper("cron-tasks")
		s.crons.jobs = make(map[uint64]*cronJob)
		s.crons.entries = make(map[uint64]cron.EntryID)
		s.crons.cron = cron.New(cron.WithParser(s.cronParser))
		s.crons.cron.Start()
		defer func() {
			s.crons.stopper.Stop()
			<-s.crons.cron.Stop().Done()
		}()

		v := newTestCronTask("stale-refresh", staleRefreshCron)
		schedule, err := s.cronParser.Parse(v.CronExpr)
		require.NoError(t, err)
		v.NextTime = schedule.Next(time.Now()).UnixMilli()
		mustAddTestCronTask(t, mem, 1, v)
		s.fetchCronTasksOnce(t.Context())

		fireBeforeQueryReturns(v.NextTime, storage)
		for range 2 {
			s.fetchCronTasksOnce(t.Context())
			synctest.Wait()
			mustGetTestAsyncTask(t, mem, 1)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		mustGetTestAsyncTask(t, mem, 2)
	})
}
