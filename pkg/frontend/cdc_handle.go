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

	"github.com/go-sql-driver/mysql"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
)

type CDCCreateTaskRequest = tree.CreateCDC
type CDCShowTaskRequest = tree.ShowCDC

var (
	eventCDCRestartStarted                = logutil.Event{Name: "frontend.cdc.restart.started", Message: "CDC task restart requested"}
	eventCDCRestartInvalidTask            = logutil.Event{Name: "frontend.cdc.restart.invalid-task", Message: "CDC restart request has no task name"}
	eventCDCRestartRequest                = logutil.Event{Name: "frontend.cdc.restart.request-accepted", Message: "CDC restart request was accepted"}
	eventCDCRestartUpdateStarting         = logutil.Event{Name: "frontend.cdc.restart.update-starting", Message: "CDC restart is starting task update"}
	eventCDCRestartTaskServiceUnavailable = logutil.Event{Name: "frontend.cdc.restart.task-service-unavailable", Message: "CDC restart cannot reach task service"}
	eventCDCRestartPreparing              = logutil.Event{Name: "frontend.cdc.restart.preparing-update", Message: "CDC restart is preparing task update"}
	eventCDCRestartUpdateFailed           = logutil.Event{Name: "frontend.cdc.restart.request-update-failed", Message: "CDC restart request update failed"}
	eventCDCRestartUpdateCompleted        = logutil.Event{Name: "frontend.cdc.restart.request-updated", Message: "CDC restart request was persisted"}
	eventCDCRestartLookupFailed           = logutil.Event{Name: "frontend.cdc.restart.task-lookup-failed", Message: "CDC restart task lookup failed"}
	eventCDCRestartLookupCompleted        = logutil.Event{Name: "frontend.cdc.restart.task-lookup-completed", Message: "CDC restart task lookup completed"}
	eventCDCRestartCatalogStateMarked     = logutil.Event{Name: "frontend.cdc.restart.catalog-state-marked", Message: "CDC restart marked catalog admission as restarting"}
	eventCDCRestartCatalogMarkFailed      = logutil.Event{Name: "frontend.cdc.restart.catalog-mark-failed", Message: "CDC restart could not mark catalog admission"}
)

func isCDCRestart(status task.TaskStatus) bool {
	return status == task.TaskStatus_RestartRequested
}

const cdcRestartConflictMaxAttempts = 3

// isCDCRestartRetryableConflict accepts only bare statement conflicts. Joined
// commit or rollback errors are excluded because the transaction outcome may
// not be known, so replaying the whole request would not be safe.
func isCDCRestartRetryableConflict(err error) bool {
	if driverErr, ok := err.(*mysql.MySQLError); ok {
		return driverErr.Number == moerr.ErrTxnWWConflict
	}
	return moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict)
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
		conds     = make([]taskservice.Condition, 0)
		ifExists  bool
	)

	var (
		operation string
	)

	switch updateReq := req.(type) {
	case *tree.DropCDC:
		if updateReq.Option == nil {
			return moerr.NewInternalError(ctx, "invalid drop cdc option")
		}
		targetTaskStatus = task.TaskStatus_CancelRequested
		operation = "drop"
		ifExists = updateReq.IfExists
		conds = append(
			conds,
			taskservice.WithAccountID(taskservice.EQ, accountId),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
		)
		if !updateReq.Option.All {
			taskName = updateReq.Option.TaskName.String()
			conds = append(
				conds,
				taskservice.WithTaskName(taskservice.EQ, taskName),
			)
		}
	case *tree.PauseCDC:
		if updateReq.Option == nil {
			return moerr.NewInternalError(ctx, "invalid pause cdc option")
		}
		targetTaskStatus = task.TaskStatus_PauseRequested
		operation = "pause"
		conds = append(
			conds,
			taskservice.WithAccountID(taskservice.EQ, accountId),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
		)
		if !updateReq.Option.All {
			taskName = updateReq.Option.TaskName.String()
			conds = append(
				conds,
				taskservice.WithTaskName(taskservice.EQ, taskName),
			)
		}
	case *tree.ResumeCDC:
		targetTaskStatus = task.TaskStatus_ResumeRequested
		operation = "resume"
		taskName = updateReq.TaskName.String()
		if len(taskName) == 0 {
			return moerr.NewInternalError(ctx, "invalid resume cdc task name")
		}
		conds = append(
			conds,
			taskservice.WithAccountID(taskservice.EQ, accountId),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
			taskservice.WithTaskName(taskservice.EQ, taskName),
		)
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
		conds = append(
			conds,
			taskservice.WithAccountID(taskservice.EQ, accountId),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
			taskservice.WithTaskName(taskservice.EQ, taskName),
		)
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
				zap.Int("condition-count", len(conds)),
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
		ses.GetService(),
		conds...,
	)
}

func doUpdateCDCTask(
	ctx context.Context,
	targetTaskStatus task.TaskStatus,
	accountId uint64,
	taskName string,
	ifExists bool,
	service string,
	conds ...taskservice.Condition,
) (err error) {
	if isCDCRestart(targetTaskStatus) {
		eventCDCRestartRequest.InfoLazy(func() []zap.Field {
			return cdcRestartFields(taskName, append([]zap.Field{
				zap.String("target-status", targetTaskStatus.String()),
				zap.Int("condition-count", len(conds)),
			}, append(cdcRestartAccountFields(accountId), logutil.StringFingerprintFields("service", service)...)...)...)
		})
	} else {
		logutil.Info("cdc.do_update_task.start",
			zap.String("target-status", targetTaskStatus.String()),
			zap.Uint64("account-id", accountId),
			zap.String("task-name", taskName),
			zap.String("service", service),
			zap.Int("condition-count", len(conds)),
		)
	}

	ts := getPu(service).TaskService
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
		return nil
	}
	if !isCDCRestart(targetTaskStatus) {
		logutil.Info("cdc.do_update_task.calling_update",
			zap.String("task-name", taskName),
			zap.String("target-status", targetTaskStatus.String()),
		)
	}

	var affectedCount int
	for attempt := 1; ; attempt++ {
		affectedCount, err = ts.UpdateCDCTask(ctx,
			targetTaskStatus,
			func(
				ctx context.Context,
				targetStatus task.TaskStatus,
				keys map[taskservice.CDCTaskKey]struct{},
				tx taskservice.SqlExecutor,
			) (int, error) {
				if !isCDCRestart(targetStatus) {
					logutil.Info("cdc.do_update_task.pre_update_callback",
						zap.String("task-name", taskName),
						zap.String("target-status", targetStatus.String()),
						zap.Int("key-count", len(keys)),
					)
				}
				return onPreUpdateCDCTasks(
					ctx,
					targetStatus,
					keys,
					tx,
					accountId,
					taskName,
					ifExists,
				)
			},
			conds...,
		)
		if !isCDCRestart(targetTaskStatus) || err == nil ||
			attempt == cdcRestartConflictMaxAttempts || ctx.Err() != nil ||
			!isCDCRestartRetryableConflict(err) {
			break
		}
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

func onPreUpdateCDCTasks(
	ctx context.Context,
	targetTaskStatus task.TaskStatus,
	keys map[taskservice.CDCTaskKey]struct{},
	tx taskservice.SqlExecutor,
	accountId uint64,
	taskName string,
	ifExists bool,
) (affectedCdcRow int, err error) {
	if isCDCRestart(targetTaskStatus) {
		eventCDCRestartPreparing.DebugLazy(func() []zap.Field {
			return cdcRestartFields(taskName, append([]zap.Field{
				zap.String("target-status", targetTaskStatus.String()),
				zap.Int("input-key-count", len(keys)),
			}, cdcRestartAccountFields(accountId)...)...)
		})
	} else {
		logutil.Info("cdc.on_pre_update.start",
			zap.String("target-status", targetTaskStatus.String()),
			zap.Uint64("account-id", accountId),
			zap.String("task-name", taskName),
			zap.Int("input-key-count", len(keys)),
		)
	}

	var (
		cnt int64
		dao = NewCDCDao(nil, WithSQLExecutor(tx))
	)
	if !isCDCRestart(targetTaskStatus) {
		logutil.Info("cdc.on_pre_update.get_task_keys.start",
			zap.String("task-name", taskName),
			zap.Uint64("account-id", accountId),
		)
	}

	if cnt, err = dao.GetTaskKeys(
		ctx,
		accountId,
		taskName,
		keys,
		ifExists,
	); err != nil {
		if isCDCRestart(targetTaskStatus) {
			eventCDCRestartLookupFailed.ErrorLazy(func() []zap.Field {
				return cdcRestartFields(taskName, append(cdcRestartAccountFields(accountId), logutil.ErrorFingerprintFields("error", err)...)...)
			})
		} else {
			logutil.Error("cdc.on_pre_update.get_task_keys.failed",
				zap.String("task-name", taskName),
				zap.Uint64("account-id", accountId),
				zap.Error(err),
			)
		}
		return
	}

	if isCDCRestart(targetTaskStatus) {
		eventCDCRestartLookupCompleted.DebugLazy(func() []zap.Field {
			return cdcRestartFields(taskName,
				zap.Int64("task-count", cnt),
				zap.Int("key-count", len(keys)),
			)
		})
	} else {
		logutil.Info("cdc.on_pre_update.get_task_keys.success",
			zap.String("task-name", taskName),
			zap.Int64("task-count", cnt),
			zap.Int("key-count", len(keys)),
		)
	}

	affectedCdcRow = int(cnt)
	// RestartRequested is an admission request, not proof that a replacement
	// executor is running. Persist a distinct marker rather than running: it
	// both reports the admitted state honestly and fences a later pause from a
	// delayed replacement startup.
	if isCDCRestart(targetTaskStatus) {
		if cnt, err = dao.PrepareUpdateTask(
			ctx,
			accountId,
			taskName,
			cdc.CDCState_Restarting,
		); err != nil {
			eventCDCRestartCatalogMarkFailed.ErrorLazy(func() []zap.Field {
				return cdcRestartFields(taskName, append(cdcRestartAccountFields(accountId), logutil.ErrorFingerprintFields("error", err)...)...)
			})
			return
		}
		affectedCdcRow += int(cnt)
		eventCDCRestartCatalogStateMarked.InfoLazy(func() []zap.Field {
			return cdcRestartFields(taskName, append([]zap.Field{
				zap.Int64("task-count", cnt),
				zap.String("catalog-state", cdc.CDCState_Restarting),
			}, cdcRestartAccountFields(accountId)...)...)
		})
		return affectedCdcRow, nil
	}

	//Cancel cdc task
	if targetTaskStatus == task.TaskStatus_CancelRequested {
		logutil.Info("cdc.on_pre_update.cancel_task.start",
			zap.String("task-name", taskName),
		)
		//deleting mo_cdc_task
		if cnt, err = dao.DeleteTaskByName(
			ctx, accountId, taskName,
		); err != nil {
			logutil.Error("cdc.on_pre_update.delete_task.failed",
				zap.String("task-name", taskName),
				zap.Error(err),
			)
			return
		}
		logutil.Info("cdc.on_pre_update.delete_task.success",
			zap.String("task-name", taskName),
			zap.Int64("deleted-rows", cnt),
		)
		affectedCdcRow += int(cnt)

		//delete mo_cdc_watermark
		if cnt, err = dao.DeleteManyWatermark(
			ctx, keys,
		); err != nil {
			logutil.Error("cdc.on_pre_update.delete_watermark.failed",
				zap.String("task-name", taskName),
				zap.Int("key-count", len(keys)),
				zap.Error(err),
			)
			return
		}
		logutil.Info("cdc.on_pre_update.delete_watermark.success",
			zap.String("task-name", taskName),
			zap.Int64("deleted-watermarks", cnt),
		)
		affectedCdcRow += int(cnt)
		logutil.Info("cdc.on_pre_update.cancel_task.complete",
			zap.String("task-name", taskName),
			zap.Int("total-affected-rows", affectedCdcRow),
		)
		return
	}

	//step2: update or cancel cdc task
	if !isCDCRestart(targetTaskStatus) {
		logutil.Debug(
			"cdc.handle.update_task",
			zap.Uint64("account-id", accountId),
			zap.String("task-name", taskName),
			zap.Int("key-count", len(keys)),
			zap.String("target-status", targetTaskStatus.String()),
		)
	}
	var targetCDCStatus string
	if targetTaskStatus == task.TaskStatus_PauseRequested {
		targetCDCStatus = cdc.CDCState_Pausing
	} else {
		targetCDCStatus = cdc.CDCState_Running
	}
	if !isCDCRestart(targetTaskStatus) {
		logutil.Info("cdc.on_pre_update.update_task_status.start",
			zap.String("task-name", taskName),
			zap.String("target-task-status", targetTaskStatus.String()),
			zap.String("target-cdc-status", targetCDCStatus),
		)
	}

	if cnt, err = dao.PrepareUpdateTask(
		ctx,
		accountId,
		taskName,
		targetCDCStatus,
	); err != nil {
		logutil.Error("cdc.on_pre_update.update_task_status.failed",
			zap.String("task-name", taskName),
			zap.String("target-cdc-status", targetCDCStatus),
			zap.Error(err),
		)
		return
	}

	logutil.Info("cdc.on_pre_update.update_task_status.success",
		zap.String("task-name", taskName),
		zap.String("target-cdc-status", targetCDCStatus),
		zap.Int64("updated-rows", cnt),
	)

	affectedCdcRow += int(cnt)

	if !isCDCRestart(targetTaskStatus) {
		logutil.Info("cdc.on_pre_update.complete",
			zap.String("task-name", taskName),
			zap.String("target-status", targetTaskStatus.String()),
			zap.Int("total-affected-rows", affectedCdcRow),
		)
	}

	return
}
