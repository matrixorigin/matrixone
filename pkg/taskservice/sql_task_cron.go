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
	"time"

	"github.com/robfig/cron/v3"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
)

type sqlTaskCrons struct {
	mu      sync.Mutex // serializes start and stop; only the refresh loop edits jobs
	cron    *cron.Cron
	stopper *stopper.Stopper
	jobs    map[uint64]*sqlTaskCronJob
}

type sqlTaskCronJob struct {
	runMu    sync.Mutex // excludes overlapping triggers and drains an entry on removal
	retired  bool
	progress sync.Mutex // protects committed progress without holding a lock across storage I/O
	ctx      context.Context
	s        *taskService
	task     SQLTask
	entry    cron.EntryID
}

func (s *taskService) StartScheduleSQLTask() {
	s.sqlCrons.mu.Lock()
	defer s.sqlCrons.mu.Unlock()
	if s.sqlCrons.stopper != nil {
		return
	}
	s.sqlCrons.cron = cron.New(cron.WithParser(s.cronParser), cron.WithLogger(logutil.GetCronLogger(false)))
	s.sqlCrons.stopper = stopper.NewStopper("sql-task-crons")
	s.sqlCrons.jobs = make(map[uint64]*sqlTaskCronJob)
	if err := s.sqlCrons.stopper.RunTask(s.refreshSQLTasks); err != nil {
		panic(err)
	}
}

func (s *taskService) StopScheduleSQLTask() {
	s.sqlCrons.mu.Lock()
	defer s.sqlCrons.mu.Unlock()
	if s.sqlCrons.stopper == nil {
		return
	}
	// Stop discovery and catch-up before joining all scheduled callbacks.
	s.sqlCrons.stopper.Stop()
	<-s.sqlCrons.cron.Stop().Done()
	s.sqlCrons.cron = nil
	s.sqlCrons.jobs = nil
	s.sqlCrons.stopper = nil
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
		s.rt.Logger().Error("query sql tasks failed", zap.Error(moerr.AttachCause(queryCtx, err)))
		return
	}

	s.syncSQLTasks(ctx, tasks)
}

func (s *taskService) syncSQLTasks(ctx context.Context, tasks []SQLTask) {
	current := make(map[uint64]struct{}, len(tasks))
	var added []*SQLTask
	for i := range tasks {
		t := &tasks[i]
		if t.CronExpr == "" {
			continue
		}
		current[t.TaskID] = struct{}{}
		if job := s.sqlCrons.jobs[t.TaskID]; job != nil {
			if !job.needsRefresh(*t) {
				continue
			}
			s.removeSQLTask(t.TaskID)
		}
		job := &sqlTaskCronJob{s: s, ctx: ctx, task: *t}
		spec := BuildSQLTaskCronSpec(t.CronExpr, t.Timezone)
		entry, err := s.sqlCrons.cron.AddJob(spec, job)
		if err != nil {
			s.rt.Logger().Error("failed to add sql task cron", zap.Uint64("task-id", t.TaskID), zap.Error(err))
			continue
		}
		job.entry = entry
		s.sqlCrons.jobs[t.TaskID] = job
		added = append(added, t)
	}
	for id := range s.sqlCrons.jobs {
		if _, ok := current[id]; !ok {
			s.removeSQLTask(id)
		}
	}
	if len(added) == 0 {
		return
	}
	// Batch initial registration before starting the timer loop. Start is idempotent.
	s.sqlCrons.cron.Start()
	// Start and AddJob can return before cron computes the first tick.
	// One snapshot per changed batch waits for the loop to arm every entry
	// before we sample the catch-up cutoff.
	s.sqlCrons.cron.Entries()
	now := time.Now()
	for _, t := range added {
		if sqlTaskDue(*t, now) {
			job := s.sqlCrons.jobs[t.TaskID]
			if err := s.sqlCrons.stopper.RunTask(func(context.Context) { job.run(true) }); err != nil {
				return // scheduler is stopping
			}
		}
	}
}

func (s *taskService) removeSQLTask(taskID uint64) {
	job, ok := s.sqlCrons.jobs[taskID]
	if !ok {
		return
	}
	s.sqlCrons.cron.Remove(job.entry)
	// Remove prevents new dispatches, but a callback may already be queued.
	job.runMu.Lock()
	job.retired = true
	job.runMu.Unlock()
	delete(s.sqlCrons.jobs, taskID)
}

func sqlTaskDue(t SQLTask, now time.Time) bool {
	return t.NextFireTime > 0 && t.NextFireTime <= now.UnixMilli()
}

func (j *sqlTaskCronJob) Run() {
	j.run(false)
}

func (j *sqlTaskCronJob) run(catchUp bool) {
	if !j.runMu.TryLock() {
		return
	}
	defer j.runMu.Unlock()
	if j.retired || j.ctx.Err() != nil {
		return
	}

	now := time.Now()
	queryCtx, cancel := context.WithTimeoutCause(j.ctx, 10*time.Second, moerr.CauseDoRun)
	defer cancel()

	tasks, err := j.s.store.QuerySQLTask(queryCtx, WithTaskIDCond(EQ, j.task.TaskID))
	if err != nil || len(tasks) != 1 {
		if err != nil {
			j.s.rt.Logger().Error("query sql task failed", zap.Uint64("task-id", j.task.TaskID), zap.Error(moerr.AttachCause(queryCtx, err)))
		}
		return
	}
	current := tasks[0]
	if !current.Enabled || current.CronExpr == "" {
		return
	}

	// Either delivery can arrive after the other committed this deadline.
	// A zero deadline allows the first timer tick, but never a catch-up.
	if current.NextFireTime > now.UnixMilli() || (catchUp && current.NextFireTime <= 0) {
		return
	}

	nextFireTime, err := NextSQLTaskFireTime(j.s.cronParser, current.CronExpr, current.Timezone, now)
	if err != nil {
		j.s.rt.Logger().Error("parse sql task cron failed", zap.Uint64("task-id", current.TaskID), zap.Error(err))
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

	n, err := j.s.store.TriggerSQLTask(queryCtx, current, asyncTask)
	if err != nil {
		j.s.rt.Logger().Error("trigger sql task failed", zap.Uint64("task-id", current.TaskID), zap.Error(moerr.AttachCause(queryCtx, err)))
		return
	}
	if n > 0 {
		// Only publish committed progress. The registered cron spec stays
		// unchanged until the refresh loop replaces this job.
		j.progress.Lock()
		j.task.TriggerCount = current.TriggerCount
		j.task.NextFireTime = current.NextFireTime
		j.progress.Unlock()
	}
}

func (j *sqlTaskCronJob) needsRefresh(t SQLTask) bool {
	j.progress.Lock()
	defer j.progress.Unlock()
	return sqlTaskNeedsRefresh(j.task, t)
}

func sqlTaskNeedsRefresh(oldTask, newTask SQLTask) bool {
	return oldTask.CronExpr != newTask.CronExpr ||
		oldTask.Timezone != newTask.Timezone ||
		oldTask.Enabled != newTask.Enabled ||
		oldTask.TriggerCount != newTask.TriggerCount ||
		oldTask.NextFireTime != newTask.NextFireTime
}
