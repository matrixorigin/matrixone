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

package frontend

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	querypb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"go.uber.org/zap"
)

type CDCDaoOption func(*CDCDao)

func WithBGExecutor(bgExecutor BackgroundExec) CDCDaoOption {
	return func(t *CDCDao) {
		t.bgExecutor = bgExecutor
	}
}

type CDCDao struct {
	ses        *Session
	ts         taskservice.TaskService
	bgExecutor BackgroundExec
}

func NewCDCDao(
	ses *Session,
	opts ...CDCDaoOption,
) (t CDCDao) {
	t.ses = ses
	for _, opt := range opts {
		opt(&t)
	}
	return
}

func (t *CDCDao) MustGetTaskService() taskservice.TaskService {
	if t.ts == nil && t.ses != nil {
		t.ts = getPu(t.ses.GetService()).TaskService
	}
	if t.ts == nil {
		panic("taskService is nil")
	}
	return t.ts
}

func (t *CDCDao) MustGetBGExecutor(ctx context.Context) BackgroundExec {
	if t.bgExecutor == nil && t.ses != nil {
		t.bgExecutor = t.ses.GetBackgroundExec(ctx)
	}
	if t.bgExecutor == nil {
		panic("bgExecutor is nil")
	}
	return t.bgExecutor
}

func (t *CDCDao) BuildCreateOpts(
	ctx context.Context, req *CDCCreateTaskRequest,
) (opts CDCCreateTaskOptions, err error) {
	err = opts.ValidateAndFill(ctx, t.ses, req)
	return
}

func (t *CDCDao) CreateTask(
	ctx context.Context,
	req *CDCCreateTaskRequest,
) (err error) {
	var opts CDCCreateTaskOptions
	if opts, err = t.BuildCreateOpts(ctx, req); err != nil {
		return
	}

	var (
		details *task.Details
		ts      taskservice.TaskService
	)
	if details, err = opts.BuildTaskDetails(); err != nil {
		return
	}

	// Get TaskService - handle nil case gracefully instead of panicking
	if t.ts == nil && t.ses != nil {
		t.ts = getPu(t.ses.GetService()).TaskService
	}
	if t.ts == nil {
		return moerr.NewInternalError(ctx, "TaskService is not available. CDC task creation requires TaskService to be initialized.")
	}
	ts = t.ts

	creatTaskJob := func(
		ctx context.Context,
		tx taskservice.SqlExecutor,
	) (ret int, err error) {
		var (
			insertSql    string
			rowsAffected int64
		)
		if insertSql, err = opts.ToInsertTaskSQL(ctx, tx, t.ses.GetService()); err != nil {
			return
		}
		if rowsAffected, err = ExecuteAndGetRowsAffected(ctx, tx, insertSql); err != nil {
			return
		}
		return int(rowsAffected), nil
	}

	n, err := ts.AddCDCTask(
		ctx, opts.BuildTaskMetadata(), details, creatTaskJob,
	)
	if err != nil || n == 0 {
		return err
	}
	return recordCDCCommit(ctx, t.ses)
}

func (t *CDCDao) ShowTasks(
	ctx context.Context,
	req *CDCShowTaskRequest,
) (err error) {

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	var (
		taskId       string
		taskName     string
		sourceUri    string
		sinkUri      string
		state        string
		errMsg       string
		watermarkStr string
		executor     = t.MustGetBGExecutor(ctx)
		pu           = getPu(t.ses.GetService())
	)
	defer executor.Close()

	resultSet := GetCDCShowOutputResultSet()
	t.ses.SetMysqlResultSet(resultSet)

	var (
		snapTS        string
		txnOp         client.TxnOperator
		execResultSet []ExecResult
		queryAttrs    = cdc.CDCSQLTemplates[cdc.CDCShowTaskSqlTemplate_Idx].OutputAttrs
	)
	if txnOp, err = cdc.GetTxnOp(
		ctx,
		pu.StorageEngine,
		pu.TxnClient,
		"cdc-handleShowCdc",
	); err != nil {
		return
	}
	defer func() {
		cdc.FinishTxnOp(ctx, err, txnOp, pu.StorageEngine)
	}()

	snapTS = txnOp.SnapshotTS().ToStdTime().In(time.Local).String()
	startTS := types.TimestampToTS(txnOp.SnapshotTS())
	logutil.Debug(
		"cdc.frontend.dao.show_tasks_snapshot",
		zap.String("snapshot-ts", startTS.ToString()),
	)
	sql := cdc.CDCSQLBuilder.ShowTaskSQL(
		uint64(t.ses.GetTenantInfo().GetTenantID()),
		req.Option.All,
		string(req.Option.TaskName),
	)

	executor.ClearExecResultSet()
	if err = executor.Exec(ctx, sql); err != nil {
		return
	}

	if execResultSet, err = getResultSet(ctx, executor); err != nil {
		return
	}

	logutil.Debug(
		"cdc.frontend.dao.show_tasks_result_length",
		zap.Int("result-set-length", len(execResultSet)),
	)
	for _, result := range execResultSet {
		logutil.Debug(
			"cdc.frontend.dao.show_tasks_row_count",
			zap.Int("row-count", int(result.GetRowCount())),
		)
		for rowIdx, rowCnt := uint64(0), result.GetRowCount(); rowIdx < rowCnt; rowIdx++ {
			for colIdx, colName := range queryAttrs {
				switch colName {
				case "task_id":
					if taskId, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "task_name":
					if taskName, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "source_uri":
					if sourceUri, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "sink_uri":
					if sinkUri, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "state":
					if state, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "err_msg":
					if errMsg, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				}
			}
			var uriInfo cdc.UriInfo
			if err = cdc.JsonDecode(sourceUri, &uriInfo); err != nil {
				return
			}
			if err = cdc.JsonDecode(sinkUri, &uriInfo); err != nil {
				return
			}

			if watermarkStr, err = t.GetTaskWatermark(
				ctx,
				uint64(t.ses.GetTenantInfo().GetTenantID()),
				taskId,
			); err != nil {
				return
			}

			resultSet.AddRow([]interface{}{
				taskId,
				taskName,
				sourceUri,
				sinkUri,
				state,
				errMsg,
				watermarkStr,
				snapTS,
			})
		}
	}

	return
}

func (t *CDCDao) GetTaskWatermark(
	ctx context.Context,
	accountId uint64,
	taskId string,
) (res string, err error) {
	var (
		executor     = t.MustGetBGExecutor(ctx)
		queryAttrs   = cdc.CDCSQLTemplates[cdc.CDCGetWatermarkSqlTemplate_Idx].OutputAttrs
		watermarkStr string
		errMsg       string
		dbName       string
		tableName    string
	)

	sql := cdc.CDCSQLBuilder.GetWatermarkSQL(accountId, taskId)
	executor.ClearExecResultSet()
	if err = executor.Exec(ctx, sql); err != nil {
		return
	}

	resultSet, err := getResultSet(ctx, executor)
	if err != nil {
		return
	}

	res = "{\n"

	for _, result := range resultSet {
		// columns: CDCSQLTemplates[CDCGetWatermarkSqlTemplate_Idx].OutputAttrs
		// 0: db_name
		// 1: table_name
		// 2: watermark
		// 3: err_msg
		for rowIdx, rowCnt := uint64(0), result.GetRowCount(); rowIdx < rowCnt; rowIdx++ {
			for colIdx, colName := range queryAttrs {
				switch colName {
				case "watermark":
					if watermarkStr, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
					checkpoint, parseErr := cdc.CommittedWatermark(ctx, watermarkStr)
					if parseErr != nil {
						return "", parseErr
					}
					watermarkStr = checkpoint.ToTimestamp().ToStdTime().In(time.Local).String()
				case "err_msg":
					if errMsg, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "db_name":
					if dbName, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				case "table_name":
					if tableName, err = result.GetString(ctx, rowIdx, uint64(colIdx)); err != nil {
						return
					}
				default:
					err = moerr.NewInternalErrorf(ctx, "unknown column: %s", colName)
					return
				}
			}
			if len(errMsg) == 0 {
				res += fmt.Sprintf("  \"%s.%s\": %s,\n", dbName, tableName, watermarkStr)
			} else {
				res += fmt.Sprintf("  \"%s.%s\": %s(Failed, error: %s),\n", dbName, tableName, watermarkStr, errMsg)
			}
		}
	}

	res += "}"

	return
}

func (t *CDCDao) syncCommitTimestamp(ctx context.Context) error {
	if t.ses == nil || t.ses.proc == nil || t.ses.proc.Base == nil {
		return moerr.NewInternalError(ctx, "session or process is nil")
	}
	base := t.ses.proc.Base
	qc := base.QueryClient
	if qc == nil {
		return moerr.NewInternalError(ctx, "query client is nil")
	}
	txnClient := base.TxnClient
	if txnClient == nil {
		return moerr.NewInternalError(ctx, "txn client is nil")
	}

	cluster := clusterservice.GetMOCluster(qc.ServiceID())
	if cluster == nil {
		return moerr.NewInternalError(ctx, "cluster service is nil")
	}

	addresses := make([]string, 0, 4)
	cluster.GetCNService(
		clusterservice.NewSelectAll(),
		func(cn metadata.CNService) bool {
			if addr := cn.QueryAddress; addr != "" {
				addresses = append(addresses, addr)
			}
			return true
		},
	)
	if len(addresses) == 0 {
		return nil
	}

	var (
		maxCommitTS timestamp.Timestamp
		hasTS       bool
	)

	for _, addr := range addresses {
		req := qc.NewRequest(querypb.CmdMethod_GetCommit)
		ctxReq, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseSyncLatestCommitT)
		resp, err := qc.SendMessage(ctxReq, addr, req)
		cancel()
		if err != nil {
			logutil.Warn(
				"cdc.syncCommitTimestamp: send get commit failed",
				zap.String("address", addr),
				zap.Error(err),
			)
			continue
		}
		if resp != nil {
			if commitResp := resp.GetCommit; commitResp != nil {
				if !hasTS || maxCommitTS.Less(commitResp.CurrentCommitTS) {
					maxCommitTS = commitResp.CurrentCommitTS
					hasTS = true
				}
			}
			qc.Release(resp)
		}
	}

	if !hasTS {
		return nil
	}

	return txnClient.SyncLatestCommitTS(ctx, maxCommitTS)
}

var ForeachQueriedRow = func(
	ctx context.Context,
	tx taskservice.SqlExecutor,
	query string,
	onEachRow func(context.Context, *sql.Rows) (bool, error),
) (cnt int64, err error) {
	var (
		ok   bool
		rows *sql.Rows
	)
	if rows, err = tx.QueryContext(ctx, query); err != nil {
		return
	}
	if rows.Err() != nil {
		err = rows.Err()
		return
	}
	defer func() {
		_ = rows.Close()
	}()

	for rows.Next() {
		if ok, err = onEachRow(ctx, rows); err != nil {
			return
		}
		if ok {
			cnt++
		}
	}
	return
}
