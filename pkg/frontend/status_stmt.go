// Copyright 2021 - 2024 Matrix Origin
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
	"io"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

func databaseWasCreated(runResult *util.RunResult) bool {
	return runResult != nil && runResult.AffectRows != 0
}

func grantDatabaseOwnershipAfterCreate(
	ctx context.Context,
	ses *Session,
	stmt tree.Statement,
	runResult *util.RunResult,
) error {
	if !databaseWasCreated(runResult) {
		return nil
	}
	return doGrantPrivilegeImplicitly(ctx, ses, stmt)
}

func isPerformStatement(stmt tree.Statement) bool {
	selectStmt, ok := stmt.(*tree.Select)
	return ok && selectStmt.IsPerform
}

// executeStatusStmt run the statement that responses status t
func executeStatusStmt(ses *Session, execCtx *ExecCtx) (err error) {
	var loadLocalErrGroup *errgroup.Group
	var columns []interface{}
	execCtx.persistentDropTableTargets = nil

	mrs := ses.GetMysqlResultSet()
	ep := ses.GetExportConfig()
	switch st := execCtx.stmt.(type) {
	case *tree.Select:
		if vars := st.IntoVariables(); len(vars) > 0 {
			if len(plan2.GetResultColumnsFromPlan(execCtx.cw.Plan())) != len(vars) {
				return moerr.NewSelectIntoColumns(execCtx.reqCtx)
			}
			result := execCtx.intoResult
			if result == nil {
				return moerr.NewInternalError(execCtx.reqCtx, "missing SELECT INTO collector")
			}
			if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
				return err
			}
			if execCtx.runResult == nil {
				execCtx.runResult = &util.RunResult{}
			}
			result.mu.Lock()
			defer result.mu.Unlock()
			if result.row == nil {
				execCtx.runResult.AffectRows = 0
				warnings := ses.NewWarningDiagnosticBatch()
				warnings.AddWarning(moerr.ER_SP_FETCH_NO_DATA, func() string { return "No data - zero rows fetched, selected, or processed" })
				ses.PublishWarningDiagnosticBatch(warnings)
				return nil
			}
			for i, v := range vars {
				if err = ses.setUserDefinedVarWithType(v.Name, result.row[i], execCtx.sqlOfStmt, result.types[i]); err != nil {
					return err
				}
			}
			execCtx.runResult.AffectRows = 1
			return nil
		}
		if st.IsPerform {
			queryResultFinalized := false
			defer func() {
				if !queryResultFinalized {
					resetQueryResultState(ses)
				}
			}()
			ses.rs = &plan.ResultColDef{
				ResultCols: plan2.GetResultColumnsFromPlan(execCtx.cw.Plan()),
			}
			runBegin := time.Now()
			if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
				return
			}
			if err = finalizePerformQueryResult(execCtx); err != nil {
				return
			}
			queryResultFinalized = true
			if execCtx.runResult != nil {
				execCtx.runResult.AffectRows = 0
			}
			if time.Since(runBegin) > time.Second {
				ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
			}
			return
		}
		if ep.needExportToFile() {
			defer func() { err = ep.finish(err) }()
			columns, err = execCtx.cw.GetColumns(execCtx.reqCtx)
			if err != nil {
				ses.Error(execCtx.reqCtx,
					"Failed to get columns from computation handler",
					zap.Error(err))
				return
			}
			for _, c := range columns {
				mysqlc := c.(Column)
				mrs.AddColumn(mysqlc)
			}

			// open new file
			ep.DefaultBufSize = getPu(ses.GetService()).SV.ExportDataDefaultFlushSize
			initExportFileParam(ep, mrs)
			ep.mrs = mrs
			ep.ctx = execCtx.reqCtx
			ep.init()
			ep.service = ses.GetService()
			if err = openNewFile(ep.ctx, ep, mrs); err != nil {
				return
			}

			runBegin := time.Now()
			/*
				Start pipeline
				Producing the data row and sending the data row
			*/
			// todo: add trace
			// Keep runResult so ROW_COUNT()/the OK packet report this statement's
			// affected rows instead of leaking the previous statement's value.
			if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
				return
			}

			// only log if run time is longer than 1s
			if time.Since(runBegin) > time.Second {
				ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
			}

			if err = exportAllDataFromBatches(ep); err != nil {
				return
			}
			// SELECT has no DML count. Report rows across all export batches
			// and file splits, excluding headers, only after the drain succeeds.
			if execCtx.runResult == nil {
				execCtx.runResult = &util.RunResult{}
			}
			execCtx.runResult.AffectRows = ep.exportedRows.Load()

		} else {
			return moerr.NewInternalError(execCtx.reqCtx, "select without it generates the result rows")
		}
	case *tree.CreateTable:
		runBegin := time.Now()
		if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
			return
		}
		// only log if run time is longer than 1s
		if time.Since(runBegin) > time.Second {
			ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
		}

		// grant privilege implicitly
		// must execute after run to get table id
		err = doGrantPrivilegeImplicitly(execCtx.reqCtx, ses, st)
		if err != nil {
			return
		}

	default:
		//change privilege
		switch st := execCtx.stmt.(type) {
		case *tree.DropTable:
			execCtx.persistentDropTableTargets = capturePersistentDropTableTargets(ses, st)
			ses.InvalidatePrivilegeCache()
			// must execute before run to get database id or table id
			if err = doRevokePrivilegeImplicitly(execCtx.reqCtx, ses, st, execCtx.persistentDropTableTargets); err != nil {
				return
			}

		case *tree.DropDatabase:
			ses.InvalidatePrivilegeCache()
			// must execute before run to get database id or table id
			if err = doRevokePrivilegeImplicitly(execCtx.reqCtx, ses, st, nil); err != nil {
				return
			}

		case *tree.DropIndex, *tree.DropView, *tree.DropSequence,
			*tree.CreateUser, *tree.DropUser, *tree.AlterUser,
			*tree.CreateRole, *tree.DropRole,
			*tree.Revoke, *tree.Grant,
			*tree.SetDefaultRole, *tree.SetRole:
			ses.InvalidatePrivilegeCache()
		}
		runBegin := time.Now()
		if st, ok := execCtx.stmt.(*tree.Load); ok {
			if st.Local {
				if err = checkLocalInfilePolicy(execCtx.reqCtx, ses); err != nil {
					return err
				}
				execCtx.proc.Base.LoadLocalReader, execCtx.loadLocalWriter = io.Pipe()
				loadLocalErrGroup = new(errgroup.Group)
				loadLocalErrGroup.Go(func() error {
					return processLoadLocal(ses, execCtx, st.Param, execCtx.loadLocalWriter, execCtx.proc.GetLoadLocalReader())
				})
			}
		}

		if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
			if loadLocalErrGroup != nil { // release resources
				err2 := execCtx.proc.Base.LoadLocalReader.Close()
				if err2 != nil {
					ses.Error(execCtx.reqCtx,
						"processLoadLocal goroutine failed",
						zap.Error(err2))
				}
				err2 = loadLocalErrGroup.Wait() // executor failed, but processLoadLocal is still running, wait for it
				if err2 != nil {
					ses.Error(execCtx.reqCtx,
						"processLoadLocal goroutine failed",
						zap.Error(err2))
				}
			}
			return
		}

		if loadLocalErrGroup != nil {
			if err = loadLocalErrGroup.Wait(); err != nil { //executor success, but processLoadLocal goroutine failed
				return
			}
		}

		// only log if run time is longer than 1s
		if time.Since(runBegin) > time.Second {
			ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
		}
		switch execCtx.stmt.(type) {
		case *tree.CreateDatabase:
			// must execute after run to get database id
			err = grantDatabaseOwnershipAfterCreate(execCtx.reqCtx, ses, st, execCtx.runResult)
			if err != nil {
				return
			}
		}
	}

	return
}

// capturePersistentDropTableTargets classifies every DROP TABLE target while
// the session's temporary aliases still exist. Both the pre-execution
// ownership revoke and the post-execution dynamic-table cleanup must consume
// this same snapshot: dropTableSingle removes temporary aliases as it runs.
func capturePersistentDropTableTargets(ses *Session, st *tree.DropTable) tree.TableNames {
	if st == nil || st.Temporary {
		return nil
	}

	targets := make(tree.TableNames, 0, len(st.Names))
	for _, name := range st.Names {
		if name == nil {
			continue
		}
		dbName := string(name.SchemaName)
		if dbName == "" {
			dbName = ses.GetDatabaseName()
		}
		if _, isTemporary := ses.GetTempTable(dbName, string(name.ObjectName)); isTemporary {
			continue
		}
		targets = append(targets, name)
	}
	return targets
}

func (resper *MysqlResp) respStatus(ses *Session,
	execCtx *ExecCtx) (err error) {
	ses.EnterFPrint(FPRespStatus)
	defer ses.ExitFPrint(FPRespStatus)
	if execCtx.inMigration {
		return nil
	}
	var rspLen uint64
	if execCtx.runResult != nil {
		rspLen = execCtx.runResult.AffectRows
	}

	switch execCtx.stmt.(type) {
	case *tree.Select:
		//select ... into ...
		ses.AddSeqValues(execCtx.proc)
		ses.SetSeqLastValue(execCtx.proc)

		res := setResponse(ses, execCtx.isLastStmt, rspLen)
		if err2 := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err2 != nil {
			err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return err
		}
	case *tree.PrepareStmt, *tree.PrepareString:
		if ses.GetCmd() == COM_STMT_PREPARE {
			if err2 := resper.mysqlRrWr.WritePrepareResponse(execCtx.reqCtx, execCtx.prepareStmt); err2 != nil {
				err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
				logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
				return err
			}
		} else {
			res := setResponse(ses, execCtx.isLastStmt, rspLen)
			if err2 := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err2 != nil {
				err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
				logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
				return err
			}
		}

	case *tree.Deallocate:
		//we will not send response in COM_STMT_CLOSE command
		if ses.GetCmd() != COM_STMT_CLOSE {
			res := setResponse(ses, execCtx.isLastStmt, rspLen)
			if err2 := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err2 != nil {
				err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
				logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
				return err
			}
		}
	case *tree.CreateTable:
		res := setResponse(ses, execCtx.isLastStmt, rspLen)
		if err2 := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err2 != nil {
			err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return err
		}
	case *InternalCmdFieldList:
		if err2 := resper.mysqlRrWr.WriteEOFOrOK(0, ses.GetTxnHandler().GetServerStatus()); err2 != nil {
			err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return err
		}
	default:
		res := setResponse(ses, execCtx.isLastStmt, rspLen)
		res.SetData(dmlOKInfo(execCtx.stmt, execCtx.runResult, ses.warningTotal()))

		ses.AddSeqValues(execCtx.proc)
		ses.SetSeqLastValue(execCtx.proc)

		isIssue3482 := false
		localFileName := ""
		switch st := execCtx.stmt.(type) {
		case *tree.Insert, *tree.Replace:
			// Only a generated value that survived arbitration advances the
			// session register. Explicit replacements and changed duplicates
			// can still report a nonzero ID in their OK packet.
			var generated uint64
			insert, isInsert := st.(*tree.Insert)
			switch {
			case isInsert && insert.IsIgnore():
				res.lastInsertId, generated = execCtx.proc.IgnoreInsertIDs(rspLen)
			case !isInsert || len(insert.OnDuplicateUpdate) != 0:
				res.lastInsertId, generated = execCtx.proc.ConflictInsertIDs(!isInsert)
			case insert.ReportsFirstGeneratedID():
				res.lastInsertId, generated = execCtx.proc.PlainInsertIDs()
			default:
				generated = execCtx.proc.GetStatementLastInsertID()
				res.lastInsertId = generated
			}
			if generated != 0 {
				ses.SetLastInsertID(generated)
			}
			execCtx.proc.SetLastInsertID(ses.GetLastInsertID())
		case *tree.CreateDatabase:
			if databaseWasCreated(execCtx.runResult) {
				_ = insertRecordToMoMysqlCompatibilityMode(execCtx.reqCtx, ses, execCtx.stmt)
			}
		case *tree.DropDatabase:
			_ = deleteRecordToMoMysqlCompatbilityMode(execCtx.reqCtx, ses, execCtx.stmt)
			err = doDropFunctionWithDB(execCtx.reqCtx, ses, execCtx.stmt, func(path string) error {
				return execCtx.proc.Base.FileService.Delete(execCtx.reqCtx, path)
			})
			if err != nil {
				return err
			}
			err = doDropProcedureWithDB(execCtx.reqCtx, ses, execCtx.stmt)

		case *tree.Load:
			res.data = loadDataInfo(st, res.affectedRows, ses.warningTotal())
			if st.Local && execCtx.isIssue3482 {
				isIssue3482 = true
				localFileName = st.Param.Filepath
			}
		}

		if err2 := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err2 != nil {
			if isIssue3482 {
				err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. local local '%s' response error:%v ", localFileName, err2)
			} else {
				err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
			}

			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return err
		}

		if isIssue3482 {
			ses.Infof(execCtx.reqCtx, "local local '%s' response ok", localFileName)
		}
	}
	return
}

// Only ordinary server-side LOAD has one affected row per input record.
// IGNORE and REPLACE need separate skipped and deleted counts.
func loadDataInfo(stmt *tree.Load, records, warnings uint64) string {
	if _, plain := stmt.DuplicateHandling.(*tree.DuplicateKeyError); stmt.Local || !plain {
		return ""
	}
	return fmt.Sprintf("Records: %d  Deleted: 0  Skipped: 0  Warnings: %d", records, warnings)
}
