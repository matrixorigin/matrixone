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

package cdc

import (
	"context"
	"maps"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
)

// ControlTasks runs a SQL control as one fenced transaction. Only this caller
// knows that all callback effects roll back together. Do not replay arbitrary
// task-service callbacks or retry an ambiguous commit.
func ControlTasks(ctx context.Context, ts taskservice.TaskService, status task.TaskStatus, account uint64, name string, ifExists bool) (int, error) {
	conds := []taskservice.Condition{
		taskservice.WithAccountID(taskservice.EQ, uint32(account)),
		taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
	}
	if name != "" {
		conds = append(conds, taskservice.WithTaskName(taskservice.EQ, name))
	}
	var original map[taskservice.CDCTaskKey]struct{}
	collect := func(ctx context.Context, target task.TaskStatus, keys map[taskservice.CDCTaskKey]struct{}, tx taskservice.SqlExecutor) (int, error) {
		if err := collectTaskKeys(ctx, tx, account, name, keys); err != nil {
			return 0, err
		}
		// A fresh snapshot may contain a replacement task or a different ALL set.
		if original == nil {
			original = keys
		} else if !maps.Equal(original, keys) {
			return 0, moerr.NewInternalError(ctx, "CDC task selection changed during retry")
		}
		if len(keys) == 0 {
			if name != "" && !ifExists {
				return 0, moerr.NewInternalErrorf(ctx, "no cdc task found, accountId: %d, taskName: %s", account, name)
			}
			return 0, nil
		}
		return applyTaskControl(ctx, tx, target, account, name, keys)
	}
	const maxAttempts = 3
	for attempt := 1; ; attempt++ {
		n, err := ts.UpdateCDCTask(ctx, status, collect, conds...)
		if err == nil || attempt == maxAttempts || ctx.Err() != nil || !taskservice.IsTaskStorageWriteConflict(err) {
			return n, err
		}
	}
}

func collectTaskKeys(ctx context.Context, tx taskservice.SqlExecutor, account uint64, name string, keys map[taskservice.CDCTaskKey]struct{}) error {
	rows, err := tx.QueryContext(ctx, CDCSQLBuilder.GetTaskIdSQL(account, name))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		key := taskservice.CDCTaskKey{AccountId: account}
		if err := rows.Scan(&key.TaskId); err != nil {
			return err
		}
		keys[key] = struct{}{}
	}
	return rows.Err()
}

func applyTaskControl(ctx context.Context, tx taskservice.SqlExecutor, status task.TaskStatus, account uint64, name string, keys map[taskservice.CDCTaskKey]struct{}) (int, error) {
	affected := 0
	exec := func(query string, args ...any) error {
		result, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		affected += int(n)
		return err
	}
	var state string
	switch status {
	case task.TaskStatus_CancelRequested:
		if err := exec(CDCSQLBuilder.DeleteTaskSQL(account, name)); err != nil {
			return 0, err
		}
		for key := range keys {
			if err := exec(CDCSQLBuilder.DeleteWatermarkSQL(account, key.TaskId)); err != nil {
				return 0, err
			}
		}
		return affected, nil
	case task.TaskStatus_PauseRequested:
		state = CDCState_Pausing
	case task.TaskStatus_ResumeRequested:
		state = CDCState_Running
	case task.TaskStatus_RestartRequested:
		// Admission is not proof of a running executor. Only the lease owner
		// may reset watermarks and complete the restart.
		state = CDCState_Restarting
	default:
		return 0, moerr.NewInternalErrorf(ctx, "invalid CDC control status %s", status)
	}
	if err := exec(CDCSQLBuilder.UpdateTaskStateSQL(account, name), state); err != nil {
		return 0, err
	}
	return affected, nil
}
