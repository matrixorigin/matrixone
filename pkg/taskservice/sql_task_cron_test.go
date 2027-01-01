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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
)

func TestScheduleSQLTaskCatchUpPersistsTriggerState(t *testing.T) {
	oldFetchInterval := fetchInterval
	fetchInterval = 100 * time.Millisecond
	t.Cleanup(func() {
		fetchInterval = oldFetchInterval
	})

	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := newTestSQLTask("task-scheduled", 1)
	sqlTask.CronExpr = "0 0 0 1 1 *"
	sqlTask.Timezone = "UTC"
	sqlTask.NextFireTime = time.Now().Add(-time.Minute).UnixMilli()
	mustAddTestSQLTask(t, store, 1, sqlTask)
	sqlTask = mustGetTestSQLTask(t, store, 1, WithTaskName(EQ, "task-scheduled"))[0]

	ts.StartScheduleSQLTask()
	defer ts.StopScheduleSQLTask()

	waitHasTasks(t, store, 5*time.Second, WithTaskParentTaskIDCond(EQ, fmt.Sprintf("sql-task:%d", sqlTask.TaskID)))

	updated := mustGetTestSQLTask(t, store, 1, WithTaskIDCond(EQ, sqlTask.TaskID))[0]
	require.Equal(t, uint64(1), updated.TriggerCount)
	require.Greater(t, updated.NextFireTime, sqlTask.NextFireTime)

	runs, err := store.QueryAsyncTask(context.Background(), WithTaskParentTaskIDCond(EQ, fmt.Sprintf("sql-task:%d", sqlTask.TaskID)))
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, "sql-task:1:1", runs[0].Metadata.ID)
}

func TestSQLTaskCatchUpAfterStaleRefresh(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
	startSQLTaskTestScheduler(t, ts)

	row := newTestSQLTask("stale-refresh", 1)
	row.CronExpr = "0 0 0 1 1 *"
	row.NextFireTime = time.Now().Add(-time.Minute).UnixMilli()
	mustAddTestSQLTask(t, store, 1, row)
	stale := mustGetTestSQLTask(t, store, 1)[0]

	// The first catch-up commits after the refresh query but before replacement.
	ts.syncSQLTasks(t.Context(), []SQLTask{stale})
	waitHasTasks(t, store, 5*time.Second)
	stale.Timezone = "Asia/Shanghai" // Force replacement even before progress is published.
	ts.syncSQLTasks(t.Context(), []SQLTask{stale})
	ts.StopScheduleSQLTask() // Join the catch-up before checking both writes.

	updated := mustGetTestSQLTask(t, store, 1)[0]
	require.Equal(t, uint64(1), updated.TriggerCount)
	runs, err := store.QueryAsyncTask(t.Context())
	require.NoError(t, err)
	require.Len(t, runs, 1)
}

func TestScheduleSQLTaskSkipsManualOnlyTask(t *testing.T) {
	oldFetchInterval := fetchInterval
	fetchInterval = 100 * time.Millisecond
	t.Cleanup(func() {
		fetchInterval = oldFetchInterval
	})

	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	sqlTask := newTestSQLTask("task-manual", 1)
	sqlTask.CronExpr = ""
	sqlTask.NextFireTime = 0
	mustAddTestSQLTask(t, store, 1, sqlTask)

	ts.StartScheduleSQLTask()
	defer ts.StopScheduleSQLTask()

	time.Sleep(500 * time.Millisecond)
	tasks, err := store.QueryAsyncTask(context.Background())
	require.NoError(t, err)
	require.Empty(t, tasks)
}

func TestScheduleSQLTaskStartStopNoop(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
	defer func() {
		require.NoError(t, ts.Close())
	}()

	ts.StopScheduleSQLTask()
	ts.StartScheduleSQLTask()
	require.NotNil(t, ts.sqlCrons.stopper)
	require.NotNil(t, ts.sqlCrons.jobs)

	ts.StartScheduleSQLTask()
	ts.StopScheduleSQLTask()
	require.Nil(t, ts.sqlCrons.stopper)
	require.Nil(t, ts.sqlCrons.jobs)

	ts.StopScheduleSQLTask()
}

func TestLoadSQLTasksAddsReplacesAndRemoves(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
	startSQLTaskTestScheduler(t, ts)

	sqlTask := newTestSQLTask("task-refresh", 1)
	sqlTask.CronExpr = "0 0 0 1 1 *"
	sqlTask.Timezone = "UTC"
	sqlTask.NextFireTime = time.Now().Add(time.Hour).UnixMilli()
	mustAddTestSQLTask(t, store, 1, sqlTask)
	sqlTask = mustGetTestSQLTask(t, store, 1, WithTaskName(EQ, "task-refresh"))[0]

	ts.loadSQLTasks(context.Background())
	require.Len(t, ts.sqlCrons.jobs, 1)
	require.Equal(t, sqlTask.CronExpr, ts.sqlCrons.jobs[sqlTask.TaskID].task.CronExpr)

	job := ts.sqlCrons.jobs[sqlTask.TaskID]
	sqlTask.CronExpr = "0 0 0 1 7 *"
	sqlTask.NextFireTime = time.Now().UnixMilli()
	mustUpdateTestSQLTask(t, store, 1, []SQLTask{sqlTask}, WithTaskIDCond(EQ, sqlTask.TaskID))
	// A scheduled run can see the edited row before the refresh loop does.
	// Seeing its commit does not imply the job has published its progress.
	var runs sync.WaitGroup
	runs.Go(job.Run)
	defer runs.Wait()
	waitHasTasks(t, store, 5*time.Second, WithTaskParentTaskIDCond(EQ, fmt.Sprintf("sql-task:%d", sqlTask.TaskID)))
	ts.loadSQLTasks(context.Background())
	require.Len(t, ts.sqlCrons.jobs, 1)
	refreshed := ts.sqlCrons.jobs[sqlTask.TaskID]
	schedule := ts.sqlCrons.cron.Entry(refreshed.entry).Schedule
	require.Equal(t, time.July, schedule.Next(time.Now().UTC()).Month())

	// Even when the new schedule is due, a retired callback cannot consume it.
	sqlTask = mustGetTestSQLTask(t, store, 1)[0]
	sqlTask.NextFireTime = time.Now().UnixMilli()
	mustUpdateTestSQLTask(t, store, 1, []SQLTask{sqlTask}, WithTaskIDCond(EQ, sqlTask.TaskID))
	job.Run()
	require.Equal(t, uint64(1), mustGetTestSQLTask(t, store, 1)[0].TriggerCount)
	sqlTask.Enabled = false
	mustUpdateTestSQLTask(t, store, 1, []SQLTask{sqlTask}, WithTaskIDCond(EQ, sqlTask.TaskID))
	ts.loadSQLTasks(context.Background())
	require.Empty(t, ts.sqlCrons.jobs)
}

func TestSQLTaskCronJobEdges(t *testing.T) {
	store := NewMemTaskStorage().(*memTaskStorage)
	ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
	startSQLTaskTestScheduler(t, ts)

	ts.syncSQLTasks(t.Context(), []SQLTask{{CronExpr: "bad cron"}})
	require.Empty(t, ts.sqlCrons.jobs)

	oldTask := newTestSQLTask("task-old", 1)
	newTask := oldTask
	require.False(t, sqlTaskNeedsRefresh(oldTask, newTask))
	newTask.Timezone = "Asia/Shanghai"
	require.True(t, sqlTaskNeedsRefresh(oldTask, newTask))

	job := &sqlTaskCronJob{ctx: t.Context(), s: ts, task: SQLTask{TaskID: 999}}
	job.Run()

	sqlTask := newTestSQLTask("task-disabled", 1)
	sqlTask.Enabled = false
	sqlTask.CronExpr = "0 * * * * *"
	mustAddTestSQLTask(t, store, 1, sqlTask)
	sqlTask = mustGetTestSQLTask(t, store, 1, WithTaskName(EQ, "task-disabled"))[0]
	job.task = sqlTask
	job.Run()
	tasks, err := store.QueryAsyncTask(context.Background())
	require.NoError(t, err)
	require.Empty(t, tasks)

	sqlTask.Enabled = true
	sqlTask.CronExpr = "bad cron"
	mustUpdateTestSQLTask(t, store, 1, []SQLTask{sqlTask}, WithTaskIDCond(EQ, sqlTask.TaskID))
	job.Run()
	tasks, err = store.QueryAsyncTask(context.Background())
	require.NoError(t, err)
	require.Empty(t, tasks)
}

func startSQLTaskTestScheduler(t *testing.T, ts *taskService) {
	t.Helper()
	old := fetchInterval
	fetchInterval = time.Hour // drive refresh explicitly
	ts.StartScheduleSQLTask()
	t.Cleanup(func() {
		ts.StopScheduleSQLTask()
		fetchInterval = old
		require.NoError(t, ts.Close())
	})
}

func TestSQLTaskSharedCronLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemTaskStorage().(*memTaskStorage)
		ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
		for _, zone := range []string{"UTC", "Asia/Shanghai"} {
			row := newTestSQLTask(zone, 1)
			row.CronExpr = "0 1 0 * * *"
			row.Timezone = zone
			row.NextFireTime = time.Now().Add(time.Minute).UnixMilli()
			if zone == "Asia/Shanghai" {
				row.NextFireTime += int64(16 * time.Hour / time.Millisecond)
			}
			mustAddTestSQLTask(t, store, 1, row)
		}
		// The fake clock starts at midnight UTC. Let discovery register both entries.
		ts.StartScheduleSQLTask()
		defer ts.Close()
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Len(t, ts.sqlCrons.cron.Entries(), 2)
		get := func(zone string) SQLTask { return mustGetTestSQLTask(t, store, 1, WithTaskName(EQ, zone))[0] }
		utc := get("UTC")
		require.Equal(t, uint64(1), utc.TriggerCount)
		require.Zero(t, get("Asia/Shanghai").TriggerCount)
		n, err := store.DeleteSQLTask(t.Context(), WithTaskIDCond(EQ, utc.TaskID))
		require.NoError(t, err)
		require.Equal(t, 1, n)
		time.Sleep(fetchInterval)
		synctest.Wait()
		require.Len(t, ts.sqlCrons.cron.Entries(), 1)
		ts.StopScheduleSQLTask()
		time.Sleep(16 * time.Hour)
		synctest.Wait()
		require.Zero(t, get("Asia/Shanghai").TriggerCount)
		ts.StartScheduleSQLTask()
		time.Sleep(2 * fetchInterval)
		synctest.Wait()
		require.Equal(t, uint64(1), get("Asia/Shanghai").TriggerCount)
	})
}

type blockingSQLTriggerStore struct {
	TaskStorage
	calls int
	err   error
}

func (s *blockingSQLTriggerStore) TriggerSQLTask(ctx context.Context, _ SQLTask, _ task.AsyncTask) (int, error) {
	s.calls++
	<-ctx.Done()
	s.err = ctx.Err()
	return 0, s.err
}

func TestSQLTaskStopCancelsActiveTrigger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := NewMemTaskStorage().(*memTaskStorage)
		store := &blockingSQLTriggerStore{TaskStorage: mem}
		ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
		defer ts.Close()
		row := newTestSQLTask("busy", 1)
		row.CronExpr = "* * * * * *"
		row.NextFireTime = 0
		mustAddTestSQLTask(t, mem, 1, row)
		ts.StartScheduleSQLTask()
		time.Sleep(fetchInterval + 2*time.Second)
		synctest.Wait()
		// A second tick must not overlap the blocked storage call.
		require.Equal(t, 1, store.calls)
		ts.StopScheduleSQLTask()
		require.ErrorIs(t, store.err, context.Canceled)
		require.Zero(t, mustGetTestSQLTask(t, mem, 1)[0].TriggerCount)
	})
}

func TestSQLTaskRegistrationDeadline(t *testing.T) {
	for _, first := range []string{"catch-up", "scheduled"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := NewMemTaskStorage().(*memTaskStorage)
				ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
				startSQLTaskTestScheduler(t, ts)
				// Hold the timer delivery so both orders at the same deadline are deterministic.
				delivered := make(chan cron.Job, 1)
				ts.sqlCrons.cron = cron.New(cron.WithParser(ts.cronParser), cron.WithChain(func(j cron.Job) cron.Job {
					return cron.FuncJob(func() { delivered <- j })
				}))
				ts.sqlCrons.cron.Start()
				row := newTestSQLTask("boundary", 1)
				row.CronExpr = "* * * * * *"
				row.NextFireTime = time.Now().Add(time.Second).UnixMilli()
				mustAddTestSQLTask(t, store, 1, row)
				ts.loadSQLTasks(t.Context())
				time.Sleep(time.Second)
				synctest.Wait()
				require.Len(t, delivered, 1)
				job := (<-delivered).(*sqlTaskCronJob)
				// Reconciliation observes the original deadline after it has passed.
				if first == "catch-up" {
					job.run(true)
					job.Run()
				} else {
					job.Run()
					job.run(true)
				}
				runs, err := store.QueryAsyncTask(t.Context())
				require.NoError(t, err)
				require.Len(t, runs, 1)
				require.Equal(t, uint64(1), mustGetTestSQLTask(t, store, 1)[0].TriggerCount)
			})
		})
	}
}

// Delay the first registration acknowledgement across a second boundary,
// after cron has already calculated its first tick.
type slowSQLTaskRegistration struct {
	cron.Logger
	once sync.Once
}

func (l *slowSQLTaskRegistration) Info(msg string, args ...interface{}) {
	if msg == "schedule" {
		l.once.Do(func() { time.Sleep(3 * time.Millisecond) })
	}
}

func TestSQLTaskCatchUpPreservesTimerPhase(t *testing.T) {
	for _, expr := range []string{"@every 10s", "*/10 * * * * *"} {
		t.Run(expr, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := NewMemTaskStorage().(*memTaskStorage)
				ts := NewTaskService(runtime.DefaultRuntime(), store).(*taskService)
				startSQLTaskTestScheduler(t, ts)
				ts.sqlCrons.cron = cron.New(cron.WithParser(ts.cronParser), cron.WithLogger(&slowSQLTaskRegistration{Logger: cron.DiscardLogger}))
				start := time.Now()
				time.Sleep(998 * time.Millisecond)
				row := newTestSQLTask("overdue", 1)
				row.CronExpr = expr
				row.NextFireTime = start.UnixMilli()
				mustAddTestSQLTask(t, store, 1, row)
				ts.loadSQLTasks(t.Context())
				require.GreaterOrEqual(t, time.Since(start), time.Second)
				for i := 1; i <= 4; i++ {
					synctest.Wait()
					current := mustGetTestSQLTask(t, store, 1)[0]
					require.Equal(t, uint64(i), current.TriggerCount)
					require.Equal(t, start.Add(time.Duration(i)*10*time.Second).UnixMilli(), current.NextFireTime)
					runs, err := store.QueryAsyncTask(t.Context())
					require.NoError(t, err)
					require.Len(t, runs, i)
					if i == 3 {
						// A new scheduler must resume at the persisted deadline,
						// even if it starts partway through an interval.
						ts.StopScheduleSQLTask()
						time.Sleep(2 * time.Second)
						ts.StartScheduleSQLTask()
						ts.loadSQLTasks(t.Context())
					}
					if i < 4 {
						time.Sleep(time.Until(start.Add(time.Duration(i)*10*time.Second + 100*time.Millisecond)))
					}
				}
			})
		})
	}
}
