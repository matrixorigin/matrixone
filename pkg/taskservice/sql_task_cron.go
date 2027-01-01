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
	"math"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var (
	sqlTaskDiscoveryFailed = logutil.Event{
		Name: "task.sql.discovery.failed", Message: "query sql tasks failed",
	}
	sqlTaskCronAddFailed = logutil.Event{
		Name: "task.sql.cron.add.failed", Message: "failed to add sql task cron",
	}
	sqlTaskCronQueryFailed = logutil.Event{
		Name: "task.sql.cron.query.failed", Message: "query sql task failed",
	}
	sqlTaskCronParseFailed = logutil.Event{
		Name: "task.sql.cron.parse.failed", Message: "parse sql task cron failed",
	}
	sqlTaskCronTriggerFailed = logutil.Event{
		Name: "task.sql.cron.trigger.failed", Message: "trigger sql task failed",
	}
)

type sqlTaskCrons struct {
	state   cronServiceState
	stopper *stopper.Stopper
	jobs    map[uint64]*sqlTaskCronJob
}

type sqlTaskCronJob struct {
	ctx    context.Context // Borrowed lifecycle context from discovery.
	state  cronJobState
	taskMu sync.RWMutex
	s      *taskService
	task   SQLTask
	cron   *cron.Cron
	entry  cron.EntryID
}

func (s *taskService) StartScheduleSQLTask() {
	if !s.sqlCrons.state.canStart() {
		s.rt.Logger().Debug("sql task scheduler started or is stopping")
		return
	}

	s.sqlCrons.stopper = stopper.NewStopper("sql-task-crons")
	s.sqlCrons.jobs = make(map[uint64]*sqlTaskCronJob)
	if err := s.sqlCrons.stopper.RunTask(s.refreshSQLTasks); err != nil {
		panic(err)
	}
}

func (s *taskService) StopScheduleSQLTask() {
	if !s.sqlCrons.state.canStop() {
		s.rt.Logger().Debug("sql task scheduler stopped or is stopping")
		return
	}

	if s.sqlCrons.stopper != nil {
		s.sqlCrons.stopper.Stop()
	}
	for id := range s.sqlCrons.jobs {
		s.removeSQLTask(id)
	}
	s.sqlCrons.jobs = nil
	s.sqlCrons.stopper = nil
	s.sqlCrons.state.endStop()
}

func (s *taskService) refreshSQLTasks(ctx context.Context) {
	s.rt.Logger().Info("start to fetch sql tasks")
	defer s.rt.Logger().Info("stop to fetch sql tasks")

	ticker := time.NewTicker(fetchInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.loadSQLTasks(ctx)
	}
}

func (s *taskService) loadSQLTasks(ctx context.Context) {
	queryCtx, cancel := context.WithTimeoutCause(ctx, 10*time.Second, moerr.CauseFetchCronTasks)
	defer cancel()

	tasks, err := s.store.QuerySQLTask(queryCtx, WithSQLTaskEnabled(true))
	if err != nil {
		v2.SQLTaskDiscoveryFailureCounter.Inc()
		s.rt.Logger().ErrorEventLazy(sqlTaskDiscoveryFailed, func() []zap.Field {
			return []zap.Field{zap.Error(moerr.AttachCause(queryCtx, err))}
		})
		return
	}

	current := make(map[uint64]SQLTask, len(tasks))
	for _, t := range tasks {
		if t.CronExpr == "" {
			continue
		}
		current[t.TaskID] = t
		if job, ok := s.sqlCrons.jobs[t.TaskID]; !ok {
			s.addSQLTask(ctx, t)
		} else if sqlTaskNeedsRefresh(job.taskSnapshot(), t) {
			s.replaceSQLTask(ctx, t)
		}
	}

	for id := range s.sqlCrons.jobs {
		if _, ok := current[id]; !ok {
			s.removeSQLTask(id)
		}
	}
	notifySQLTaskRefreshForTest(s)
}

func (s *taskService) addSQLTask(ctx context.Context, sqlTask SQLTask) {
	job, err := newSQLTaskCronJob(ctx, sqlTask, s)
	if err != nil {
		v2.SQLTaskCronAddFailureCounter.Inc()
		s.rt.Logger().ErrorEvent(sqlTaskCronAddFailed, zap.Uint64("task-id", sqlTask.TaskID), zap.Error(err))
		return
	}
	if sqlTaskDue(sqlTask, time.Now()) {
		finished := observeSQLTaskCatchUpForTest(s, sqlTask.TaskID)
		if err := s.sqlCrons.stopper.RunTask(func(context.Context) {
			if finished != nil {
				defer finished()
			}
			job.run(true)
		}); err != nil {
			if finished != nil {
				finished()
			}
			if errors.Is(err, stopper.ErrUnavailable) {
				// The scheduler is stopping. The task stays overdue in storage, so
				// the next scheduler that starts catches it up.
				return
			}
			panic(err)
		}
	}
	job.cron.Start()
	s.sqlCrons.jobs[sqlTask.TaskID] = job
}

func (s *taskService) replaceSQLTask(ctx context.Context, sqlTask SQLTask) {
	s.removeSQLTask(sqlTask.TaskID)
	s.addSQLTask(ctx, sqlTask)
}

func (s *taskService) removeSQLTask(taskID uint64) {
	job, ok := s.sqlCrons.jobs[taskID]
	if !ok {
		return
	}
	job.cron.Remove(job.entry)
	<-job.cron.Stop().Done()
	delete(s.sqlCrons.jobs, taskID)
}

func newSQLTaskCronJob(ctx context.Context, sqlTask SQLTask, s *taskService) (*sqlTaskCronJob, error) {
	spec := BuildSQLTaskCronSpec(sqlTask.CronExpr, sqlTask.Timezone)
	cronRunner := cron.New(cron.WithParser(s.cronParser), cron.WithLogger(logutil.GetCronLogger(false)))
	job := &sqlTaskCronJob{
		ctx:  ctx,
		s:    s,
		task: sqlTask,
		cron: cronRunner,
	}
	entry, err := cronRunner.AddFunc(spec, job.Run)
	if err != nil {
		return nil, err
	}
	job.entry = entry
	return job, nil
}

func (j *sqlTaskCronJob) taskSnapshot() SQLTask {
	j.taskMu.RLock()
	defer j.taskMu.RUnlock()
	return j.task
}

func (j *sqlTaskCronJob) setTask(sqlTask SQLTask) {
	j.taskMu.Lock()
	defer j.taskMu.Unlock()
	j.task = sqlTask
}

func sqlTaskDue(sqlTask SQLTask, now time.Time) bool {
	return sqlTask.NextFireTime > 0 && sqlTask.NextFireTime <= now.UnixMilli()
}

func (j *sqlTaskCronJob) Run() {
	j.run(false)
}

func (j *sqlTaskCronJob) run(catchUp bool) {
	if j.ctx.Err() != nil || !j.state.canRun() {
		return
	}
	defer j.state.endRun()

	now := time.Now()
	queryCtx, cancel := context.WithTimeoutCause(j.ctx, 10*time.Second, moerr.CauseDoRun)
	defer cancel()

	scheduled := j.taskSnapshot()
	tasks, err := j.s.store.QuerySQLTask(queryCtx, WithTaskIDCond(EQ, scheduled.TaskID))
	if j.ctx.Err() != nil {
		return
	}
	if err != nil || len(tasks) != 1 {
		if err != nil {
			v2.SQLTaskCronQueryFailureCounter.Inc()
			j.s.rt.Logger().ErrorEventLazy(sqlTaskCronQueryFailed, func() []zap.Field {
				return []zap.Field{zap.Uint64("task-id", scheduled.TaskID), zap.Error(moerr.AttachCause(queryCtx, err))}
			})
		}
		return
	}
	current := tasks[0]
	if !current.Enabled || current.CronExpr == "" {
		return
	}
	// The refresh may have read its row before another run triggered the task.
	// Catch up only if the stored fire time is still due.
	if catchUp && !sqlTaskDue(current, now) {
		return
	}

	nextFireTime, err := NextSQLTaskFireTime(j.s.cronParser, current.CronExpr, current.Timezone, now)
	if err != nil {
		v2.SQLTaskCronParseFailureCounter.Inc()
		j.s.rt.Logger().ErrorEvent(sqlTaskCronParseFailed, zap.Uint64("task-id", current.TaskID), zap.Error(err))
		return
	}

	if current.TriggerCount >= math.MaxInt64 {
		v2.SQLTaskCronTriggerFailureCounter.Inc()
		j.s.rt.Logger().ErrorEvent(sqlTaskCronTriggerFailed, zap.Uint64("task-id", current.TaskID),
			zap.Error(moerr.NewInvalidStateNoCtx("sql task trigger sequence exhausted")))
		return
	}
	current.TriggerCount++
	current.NextFireTime = nextFireTime
	current.UpdatedAt = now

	spec := &task.SQLTaskContext{
		TaskId:         current.TaskID,
		TaskName:       current.TaskName,
		AccountId:      current.AccountID,
		DatabaseName:   current.DatabaseName,
		SQLBody:        current.SQLBody,
		GateCondition:  current.GateCondition,
		RetryLimit:     uint32(current.RetryLimit),
		TimeoutSeconds: uint32(current.TimeoutSeconds),
		Creator:        current.Creator,
		CreatorUserId:  current.CreatorUserID,
		CreatorRoleId:  current.CreatorRoleID,
		TriggerType:    SQLTaskTriggerScheduled,
		ScheduledAt:    now.UnixMilli(),
		TriggerCount:   current.TriggerCount,
	}
	asyncTask := newTaskFromMetadata(BuildSQLTaskMetadata(spec))
	asyncTask.ParentTaskID = fmt.Sprintf("sql-task:%d", current.TaskID)
	asyncTask.CreateAt = now.UnixMilli()

	if j.ctx.Err() != nil {
		return
	}
	updated, err := j.s.store.TriggerSQLTask(queryCtx, current, asyncTask)
	if err != nil {
		if j.ctx.Err() != nil {
			return
		}
		v2.SQLTaskCronTriggerFailureCounter.Inc()
		j.s.rt.Logger().ErrorEventLazy(sqlTaskCronTriggerFailed, func() []zap.Field {
			return []zap.Field{zap.Uint64("task-id", current.TaskID), zap.Error(moerr.AttachCause(queryCtx, err))}
		})
		return
	}
	if updated == 0 {
		return
	}
	// Keep the registered spec until refresh replaces the cron entry.
	scheduled.TriggerCount = current.TriggerCount
	scheduled.NextFireTime = current.NextFireTime
	j.setTask(scheduled)
}

func sqlTaskNeedsRefresh(oldTask, newTask SQLTask) bool {
	return oldTask.CronExpr != newTask.CronExpr ||
		oldTask.Timezone != newTask.Timezone ||
		oldTask.Enabled != newTask.Enabled ||
		oldTask.TriggerCount != newTask.TriggerCount ||
		oldTask.NextFireTime != newTask.NextFireTime
}
