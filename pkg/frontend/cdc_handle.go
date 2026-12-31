// Copyright 2023 Matrix Origin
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

package frontend

import (
	"context"
	"fmt"
	"strconv"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type CDCCreateTaskRequest = tree.CreateCDC
type CDCShowTaskRequest = tree.ShowCDC

var (
	eventCDCRestartStarted                = logutil.Event{Name: "frontend.cdc.restart.started", Message: "CDC task restart requested"}
	eventCDCRestartInvalidTask            = logutil.Event{Name: "frontend.cdc.restart.invalid-task", Message: "CDC restart request has no task name"}
	eventCDCRestartRequest                = logutil.Event{Name: "frontend.cdc.restart.request-accepted", Message: "CDC restart request was accepted"}
	eventCDCRestartUpdateStarting         = logutil.Event{Name: "frontend.cdc.restart.update-starting", Message: "CDC restart is starting task update"}
	eventCDCRestartTaskServiceUnavailable = logutil.Event{Name: "frontend.cdc.restart.task-service-unavailable", Message: "CDC restart cannot reach task service"}
	eventCDCRestartUpdateFailed           = logutil.Event{Name: "frontend.cdc.restart.request-update-failed", Message: "CDC restart request update failed"}
	eventCDCRestartUpdateCompleted        = logutil.Event{Name: "frontend.cdc.restart.request-updated", Message: "CDC restart request was persisted"}
)

func isCDCRestart(status task.TaskStatus) bool {
	return status == task.TaskStatus_RestartRequested
}

func cdcRestartFields(taskName string, fields ...zap.Field) []zap.Field {
	out := logutil.StringFingerprintFields("task-name", taskName)
	return append(out, fields...)
}

func cdcRestartAccountFields(accountID uint64) []zap.Field {
	return logutil.StringFingerprintFields("account-id", strconv.FormatUint(accountID, 10))
}

// All handle functions
// 1. handleCreateCdc: create a cdc task
// 2. handleDropCdc: drop a cdc task
// 3. handlePauseCdc: pause a cdc task
// 4. handleResumeCdc: resume a cdc task
// 5. handleRestartCdc: restart a cdc task
// 6. handleShowCDCTaskRequest: show a cdc task
// 7. handleShowCdc: show a cdc task

func handleCreateCdc(ses *Session, execCtx *ExecCtx, create *tree.CreateCDC) error {
	return handleCreateCDCTaskRequest(execCtx.reqCtx, ses, create)
}

func handleDropCdc(ses *Session, execCtx *ExecCtx, st *tree.DropCDC) error {
	return handleUpdateCDCTaskRequest(execCtx.reqCtx, ses, st)
}

func handlePauseCdc(ses *Session, execCtx *ExecCtx, st *tree.PauseCDC) error {
	return handleUpdateCDCTaskRequest(execCtx.reqCtx, ses, st)
}

func handleResumeCdc(ses *Session, execCtx *ExecCtx, st *tree.ResumeCDC) error {
	return handleUpdateCDCTaskRequest(execCtx.reqCtx, ses, st)
}

func handleRestartCdc(ses *Session, execCtx *ExecCtx, st *tree.RestartCDC) error {
	eventCDCRestartStarted.InfoLazy(func() []zap.Field {
		return cdcRestartFields(st.TaskName.String(), logutil.StringFingerprintFields("service", ses.GetService())...)
	})
	return handleUpdateCDCTaskRequest(execCtx.reqCtx, ses, st)
}

func handleShowCdc(
	ses *Session,
	execCtx *ExecCtx,
	st *tree.ShowCDC,
) (err error) {
	dao := NewCDCDao(ses)
	return dao.ShowTasks(execCtx.reqCtx, st)
}

func handleCreateCDCTaskRequest(
	ctx context.Context,
	ses *Session,
	req *CDCCreateTaskRequest,
) (err error) {
	dao := NewCDCDao(ses)

	err = dao.CreateTask(ctx, req)
	return
}

// The task service can commit on another CN. Order the next snapshot
// after that commit without retrying an already committed operation.
func recordCDCCommit(ctx context.Context, ses *Session) error {
	service := ses.GetService()
	frontier, err := engine.CommittedReadFrontier(ctx, service, getPu(service).StorageEngine)
	if err != nil {
		return moerr.NewInternalErrorf(ctx, "CDC operation committed but could not confirm local visibility: %v", err)
	}
	ses.updateLastCommitTS(frontier)
	return nil
}

func handleUpdateCDCTaskRequest(
	ctx context.Context,
	ses *Session,
	req tree.Statement,
) (err error) {
	var (
		targetTaskStatus task.TaskStatus
		// task name may be empty
		taskName  string
		accountId = ses.GetTenantInfo().GetTenantID()
		ifExists  bool
	)

	var (
		operation string
	)

	switch updateReq := req.(type) {
	case *tree.DropCDC:
		if updateReq.Option == nil || (!updateReq.Option.All && updateReq.Option.TaskName == "") {
			return moerr.NewInternalError(ctx, "invalid drop cdc option")
		}
		targetTaskStatus = task.TaskStatus_CancelRequested
		operation = "drop"
		ifExists = updateReq.IfExists
		if !updateReq.Option.All {
			taskName = updateReq.Option.TaskName.String()
		}
	case *tree.PauseCDC:
		if updateReq.Option == nil || (!updateReq.Option.All && updateReq.Option.TaskName == "") {
			return moerr.NewInternalError(ctx, "invalid pause cdc option")
		}
		targetTaskStatus = task.TaskStatus_PauseRequested
		operation = "pause"
		if !updateReq.Option.All {
			taskName = updateReq.Option.TaskName.String()
		}
	case *tree.ResumeCDC:
		targetTaskStatus = task.TaskStatus_ResumeRequested
		operation = "resume"
		taskName = updateReq.TaskName.String()
		if len(taskName) == 0 {
			return moerr.NewInternalError(ctx, "invalid resume cdc task name")
		}
	case *tree.RestartCDC:
		targetTaskStatus = task.TaskStatus_RestartRequested
		operation = "restart"
		taskName = updateReq.TaskName.String()
		if len(taskName) == 0 {
			eventCDCRestartInvalidTask.ErrorLazy(func() []zap.Field {
				return cdcRestartAccountFields(uint64(accountId))
			})
			return moerr.NewInternalError(ctx, "invalid restart cdc task name")
		}
	default:
		return moerr.NewInternalErrorf(
			ctx,
			"invalid cdc task request: %s",
			req.String(),
		)
	}

	if isCDCRestart(targetTaskStatus) {
		eventCDCRestartUpdateStarting.InfoLazy(func() []zap.Field {
			return cdcRestartFields(taskName, append([]zap.Field{
				zap.String("target-status", targetTaskStatus.String()),
			}, cdcRestartAccountFields(uint64(accountId))...)...)
		})
	} else {
		logutil.Info(
			"cdc.task.request",
			zap.String("statement-type", fmt.Sprintf("%T", req)),
			zap.String("operation", operation),
			zap.String("target-status", targetTaskStatus.String()),
			zap.String("task-name", taskName),
			zap.Uint32("account-id", accountId),
		)
	}

	return doUpdateCDCTask(
		ctx,
		targetTaskStatus,
		uint64(accountId),
		taskName,
		ifExists,
		ses,
	)
}

func doUpdateCDCTask(
	ctx context.Context,
	targetTaskStatus task.TaskStatus,
	accountId uint64,
	taskName string,
	ifExists bool,
	ses *Session,
) (err error) {
	service := ses.GetService()
	if !isCDCRestart(targetTaskStatus) {
		logutil.Info("cdc.do_update_task.start",
			zap.String("target-status", targetTaskStatus.String()),
			zap.Uint64("account-id", accountId),
			zap.String("task-name", taskName),
			zap.String("service", service),
		)
	}

	pu := getPu(service)
	ts := pu.TaskService
	if ts == nil {
		if isCDCRestart(targetTaskStatus) {
			eventCDCRestartTaskServiceUnavailable.WarnLazy(func() []zap.Field {
				return cdcRestartFields(taskName, append([]zap.Field{
					zap.String("target-status", targetTaskStatus.String()),
				}, logutil.StringFingerprintFields("service", service)...)...)
			})
		} else {
			logutil.Warn("cdc.do_update_task.task_service_nil",
				zap.String("task-name", taskName),
				zap.String("target-status", targetTaskStatus.String()),
			)
		}
		return moerr.NewInternalError(ctx, "CDC task service unavailable")
	}
	affectedCount, err := cdc.ControlTasks(ctx, ts, targetTaskStatus, accountId, taskName, ifExists)
	if err == nil && affectedCount > 0 {
		if isCDCRestart(targetTaskStatus) {
			eventCDCRestartRequest.InfoLazy(func() []zap.Field {
				return cdcRestartFields(taskName, append([]zap.Field{
					zap.String("target-status", targetTaskStatus.String()),
				}, append(cdcRestartAccountFields(accountId), logutil.StringFingerprintFields("service", service)...)...)...)
			})
		}
		err = recordCDCCommit(ctx, ses)
	}
	if err != nil {
		if isCDCRestart(targetTaskStatus) {
			eventCDCRestartUpdateFailed.ErrorLazy(func() []zap.Field {
				return cdcRestartFields(taskName, append([]zap.Field{
					zap.String("target-status", targetTaskStatus.String()),
					zap.Int("affected-count", affectedCount),
				}, logutil.ErrorFingerprintFields("error", err)...)...)
			})
		} else {
			logutil.Error("cdc.do_update_task.failed",
				zap.String("task-name", taskName),
				zap.String("target-status", targetTaskStatus.String()),
				zap.Int("affected-count", affectedCount),
				zap.Error(err),
			)
		}
	} else {
		if isCDCRestart(targetTaskStatus) {
			eventCDCRestartUpdateCompleted.InfoLazy(func() []zap.Field {
				return cdcRestartFields(taskName,
					zap.String("target-status", targetTaskStatus.String()),
					zap.Int("affected-count", affectedCount),
				)
			})
		} else {
			logutil.Info("cdc.do_update_task.success",
				zap.String("task-name", taskName),
				zap.String("target-status", targetTaskStatus.String()),
				zap.Int("affected-count", affectedCount),
			)
		}
	}

	return
}
