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
	"io"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/fault"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

func isPerformStatement(stmt tree.Statement) bool {
	selectStmt, ok := stmt.(*tree.Select)
	return ok && selectStmt.IsPerform
}

func databaseWasCreated(runResult *util.RunResult) bool {
	return runResult != nil && runResult.AffectRows != 0
}

func grantDatabaseOwnershipAfterCreate(
	ctx context.Context,
	ses *Session,
	stmt *tree.CreateDatabase,
	runResult *util.RunResult,
) error {
	if !databaseWasCreated(runResult) {
		return nil
	}
	return grantImplicitOwnership(ctx, ses, tree.OBJECT_TYPE_DATABASE, &tree.PrivilegeLevel{
		Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE, DbName: string(stmt.Name),
	})
}

// openStatementExport initializes the export owner with the wrapped query's
// schema. The caller supplies mrs because EXPLAIN has a distinct client schema.
func openStatementExport(ses *Session, execCtx *ExecCtx, mrs *MysqlResultSet) (err error) {
	ep := ses.GetExportConfig()
	columns, err := execCtx.cw.GetColumns(execCtx.reqCtx)
	if err != nil {
		ses.Error(execCtx.reqCtx,
			"Failed to get columns from computation handler",
			zap.Error(err))
		return err
	}
	for _, c := range columns {
		mysqlc := c.(Column)
		mrs.AddColumn(mysqlc)
	}
	freezeResultMetadata(execCtx.runner)

	ep.DefaultBufSize = getPu(ses.GetService()).SV.ExportDataDefaultFlushSize
	initExportFileParam(ep, mrs)
	ep.mrs = mrs
	ep.ctx = execCtx.reqCtx
	ep.init()
	ep.service = ses.GetService()
	return openNewFile(ep.ctx, ep, mrs)
}

// finishStatementExport is the sole terminal owner for a statement export.
func finishStatementExport(ses *Session, ep *ExportConfig, completed bool, err error) error {
	// A producer panic skips the ordered drain. Abort before joining abandoned
	// publishers; the panic continues to the outer recovery boundary.
	cause := err
	if !completed && cause == nil {
		cause = context.Canceled
	}
	err = ep.finish(cause)
	if ep.auditEnabled && ses.tStmt != nil {
		ses.tStmt.UpdateOutfileReceipt(
			outfileFormat(ep.userConfig),
			ep.auditBytesWritten,
			ep.auditRowsWritten,
			completed && err == nil,
		)
	}
	return err
}

// executeStatusStmt run the statement that responses status t
func executeStatusStmt(ses *Session, execCtx *ExecCtx) (err error) {
	var loadLocalErrGroup *errgroup.Group
	var loadLocalWaited bool

	mrs := ses.GetMysqlResultSet()
	ep := ses.GetExportConfig()
	switch st := execCtx.stmt.(type) {
	case *tree.Select:
		if st.IsPerform && len(st.IntoVars) > 0 {
			return moerr.NewSyntaxError(execCtx.reqCtx, tree.PerformIntoClauseMessage)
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
			freezeResultMetadata(execCtx.runner)
			// PERFORM persists every result batch through the saved-result
			// writer without marking the statement published (resp_client
			// writeClientBatch returns before the publication mark), so a
			// tier-2 statement retry stays eligible after rows were
			// retained. Arm the transition-time discard so the failed
			// generation's blocks and accounting are dropped after
			// quiescence and before the replay — the same attempt-output
			// lifecycle the prepared-cursor arms (design §4 D; #30359
			// review). The per-statement SessionInfo rebuild clears the
			// hook at the next statement boundary.
			if ses.proc != nil && ses.proc.Base != nil {
				ses.proc.Base.SessionInfo.RetryDiscardOutput = func() error {
					return abortPerformAttemptSavedResult(execCtx)
				}
			}
			runBegin := time.Now()
			if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
				return
			}
			if err = finalizeQueryResult(execCtx); err != nil {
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
		if len(st.IntoVars) > 0 {
			if err = validateSelectIntoArity(execCtx.reqCtx, execCtx.cw.Plan(), len(st.IntoVars)); err != nil {
				return
			}
			runBegin := time.Now()
			if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
				if execCtx.runResult != nil {
					execCtx.runResult.AffectRows = 0
				}
				return
			}
			if execCtx.runResult == nil {
				execCtx.runResult = &util.RunResult{}
			}
			// The engine result is not authoritative for SELECT ... INTO. Clear
			// it until the collector has validated and applied the captured row.
			execCtx.runResult.AffectRows = 0
			if execCtx.selectInto == nil {
				return moerr.NewInternalError(execCtx.reqCtx, "SELECT INTO user-variable collector is not initialized")
			}
			var resultIsBin []bool
			if resultIsBin, err = selectIntoResultIsBin(execCtx.proc, execCtx.cw.Plan()); err != nil {
				return
			}
			if err = execCtx.selectInto.apply(execCtx.reqCtx, ses, execCtx.sqlOfStmt, resultIsBin); err != nil {
				return
			}
			execCtx.runResult.AffectRows = execCtx.selectInto.rowCount
			appendSelectIntoDeprecatedWarning(ses, st.DeprecatedInto)
			if time.Since(runBegin) > time.Second {
				ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
			}
			return
		}
		if ep.needExportToFile() {
			exportCompleted := false
			defer func() {
				err = finishStatementExport(ses, ep, exportCompleted, err)
			}()
			if err = openStatementExport(ses, execCtx, mrs); err != nil {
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
			exportCompleted = true

		} else {
			return moerr.NewInternalError(execCtx.reqCtx, "select without it generates the result rows")
		}
	default:
		// DROP removes privileges by the logical object ID in its transaction.
		// The frontend only invalidates the cached authorization decision.
		switch execCtx.stmt.(type) {
		case *tree.DropTable, *tree.DropDatabase, *tree.DropIndex, *tree.DropView, *tree.DropPropertyGraph, *tree.DropSequence,
			*tree.CreateUser, *tree.DropUser, *tree.AlterUser, *tree.RenameUser,
			*tree.CreateRole, *tree.DropRole,
			*tree.Revoke, *tree.Grant,
			*tree.SetDefaultRole, *tree.SetRole:
			ses.InvalidatePrivilegeCache()
		}
		runBegin := time.Now()
		if st, ok := execCtx.stmt.(*tree.Load); ok {
			if st.Local {
				// The LOCAL stream belongs to this accepted ingress execution.
				// Create it only after compile/placement succeeds so a fail-closed
				// scheduling decision cannot leave an unattached pipe behind.
				reader, writer := io.Pipe()
				uploadCtx, stopUpload := context.WithCancel(execCtx.reqCtx)
				execCtx.proc.Base.LoadLocalReader = reader
				execCtx.loadLocalWriter = writer
				defer func() {
					// Abort network I/O as well as pipe I/O before joining on
					// runner error/panic. A client need not ever send upload EOF.
					stopUpload()
					if closeErr := reader.Close(); closeErr != nil {
						ses.Error(execCtx.reqCtx,
							"processLoadLocal goroutine failed",
							zap.Error(closeErr))
					}
					// The statement executor is recovered above this function. Join
					// the upload owner here as well so a runner panic cannot leave it
					// using session or ExecCtx state after statement cleanup begins.
					if !loadLocalWaited {
						if waitErr := loadLocalErrGroup.Wait(); waitErr != nil {
							ses.Error(execCtx.reqCtx,
								"processLoadLocal goroutine failed",
								zap.Error(waitErr))
						}
					}
					if execCtx.proc.Base.LoadLocalReader == reader {
						execCtx.proc.Base.LoadLocalReader = nil
					}
					if execCtx.loadLocalWriter == writer {
						execCtx.loadLocalWriter = nil
					}
				}()
				loadLocalErrGroup = new(errgroup.Group)
				loadLocalErrGroup.Go(func() error {
					return processLoadLocal(uploadCtx, ses, execCtx, st.Param, writer)
				})
			}
		}

		if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
			return
		}

		if loadLocalErrGroup != nil {
			err = loadLocalErrGroup.Wait()
			loadLocalWaited = true
			if err != nil { // executor success, but processLoadLocal goroutine failed
				return
			}
			// Test barrier after all LOAD work, before transaction finalization.
			_, _, _ = fault.TriggerFault("load-local-before-finalize")
		}

		// only log if run time is longer than 1s
		if time.Since(runBegin) > time.Second {
			ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
		}
		switch st := execCtx.stmt.(type) {
		case *tree.CreateDatabase:
			return grantDatabaseOwnershipAfterCreate(execCtx.reqCtx, ses, st, execCtx.runResult)
		case *tree.CreateTable:
			// Temporary tables and IF NOT EXISTS no-ops have no persistent target.
			if execCtx.runResult != nil && execCtx.runResult.CreatedTable != nil {
				target := execCtx.runResult.CreatedTable
				return grantImplicitOwnership(execCtx.reqCtx, ses, tree.OBJECT_TYPE_TABLE, &tree.PrivilegeLevel{
					Level: tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE, DbName: target.Database, TabName: target.Name,
				})
			}
		}
	}

	return
}

// A mixed DROP needs persistent DDL admission even when a temporary alias
// shadows one of its targets. Resolve aliases before execution removes them.
func dropsPersistentTable(ses FeSession, st *tree.DropTable, defaultDatabase string) bool {
	if st == nil || st.Temporary {
		return false
	}
	for _, name := range st.Names {
		if name != nil && !isSessionTemporaryTable(ses, name, defaultDatabase) {
			return true
		}
	}
	return false
}

func isSessionTemporaryTable(ses FeSession, name *tree.TableName, defaultDatabase string) bool {
	if ses == nil || name == nil {
		return false
	}
	dbName := string(name.SchemaName)
	if dbName == "" {
		dbName = defaultDatabase
		if dbName == "" {
			dbName = ses.GetDatabaseName()
		}
	}
	_, isTemporary := ses.GetTempTable(dbName, string(name.ObjectName))
	return isTemporary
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
		if len(execCtx.proc.GetSessionInfo().SeqAddValues) != 0 {
			ses.AddSeqValues(execCtx.proc)
		}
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
		res := setResponse(ses, execCtx.isLastStmt, rspLen)
		if err2 := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err2 != nil {
			err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return err
		}
	case *tree.CreateTable:
		res := setResponse(ses, execCtx.isLastStmt, rspLen)
		if len(execCtx.proc.GetSessionInfo().SeqDeleteKeys) != 0 {
			ses.DeleteSeqValues(execCtx.proc)
		}
		if len(execCtx.proc.GetSessionInfo().SeqAddValues) != 0 {
			ses.AddSeqValues(execCtx.proc)
		}
		ses.SetSeqLastValue(execCtx.proc)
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
		res.releaseConnection = execCtx.releaseConnection

		if len(execCtx.proc.GetSessionInfo().SeqDeleteKeys) != 0 {
			ses.DeleteSeqValues(execCtx.proc)
		}
		if len(execCtx.proc.GetSessionInfo().SeqAddValues) != 0 {
			ses.AddSeqValues(execCtx.proc)
		}
		ses.SetSeqLastValue(execCtx.proc)

		isIssue3482 := false
		localFileName := ""
		switch st := execCtx.stmt.(type) {
		case *tree.Insert:
			var generated bool
			res.lastInsertId, generated = insertStatementLastInsertID(execCtx, st)
			if generated {
				ses.SetLastInsertID(res.lastInsertId)
			}
		case *tree.Replace:
			// REPLACE uses the same PRE_INSERT auto-increment pipeline as INSERT,
			// but it has its own AST node and therefore must publish the generated
			// value explicitly.  In particular, a delete-then-insert replacement
			// must make the inserted row's id visible to LAST_INSERT_ID().
			res.lastInsertId = execCtx.proc.GetStatementLastInsertID()
			if res.lastInsertId != 0 {
				ses.SetLastInsertID(res.lastInsertId)
			}
		case *tree.MultiInsert:
			// A multi-table INSERT has one PRE_INSERT per target, each publishing
			// its generated key through the same statement-wide coordinator, which
			// keeps the numerically smallest non-zero value. That rule is correct
			// for the parallel scopes of ONE table, where the smallest really is
			// the first generated; across targets the counters are unrelated, so
			// the smallest identifies neither the first target nor the first
			// generated row and would change meaning with the targets' counters
			// rather than with the statement. Report an insert id only when a
			// single target can generate one; otherwise the statement is
			// ambiguous and reports none.
			if multiInsertHasUniqueAutoIncrTarget(execCtx) {
				res.lastInsertId = execCtx.proc.GetStatementLastInsertID()
				if res.lastInsertId != 0 {
					ses.SetLastInsertID(res.lastInsertId)
				}
			} else {
				// Declining to report the ambiguous value is not enough. The
				// targets' PRE_INSERTs published through
				// SetStatementLastInsertIDIfEarlier, which writes the
				// session-visible LastInsertID as well as the statement one,
				// and doComQuery reuses this process for the next statement of
				// the same COM_QUERY while resetting only the statement value.
				// Left alone, the suppressed cross-table minimum would answer
				// that statement's LAST_INSERT_ID(). Put the session's value
				// back, which is what this statement left visible.
				execCtx.proc.SetLastInsertID(ses.GetLastInsertID())
			}
		case *tree.CreateDatabase:
			// CREATE DATABASE publishes one affected row only after the engine
			// creates the database; IF NOT EXISTS no-ops stay at zero.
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
			if len(st.MCAPMappings) <= 1 || multiInsertHasUniqueAutoIncrTarget(execCtx) {
				res.lastInsertId = execCtx.proc.GetStatementLastInsertID()
				if res.lastInsertId != 0 {
					ses.SetLastInsertID(res.lastInsertId)
				}
			} else {
				execCtx.proc.SetLastInsertID(ses.GetLastInsertID())
			}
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

// multiInsertHasUniqueAutoIncrTarget reports whether exactly one target of a
// multi-table INSERT can generate AUTO_INCREMENT values. Only then does
// LAST_INSERT_ID() have the single-insert meaning: the first value generated by
// that target.
func multiInsertHasUniqueAutoIncrTarget(execCtx *ExecCtx) bool {
	if execCtx == nil || execCtx.cw == nil {
		return false
	}
	p := execCtx.cw.Plan()
	if p == nil || p.GetQuery() == nil {
		return false
	}
	targets := 0
	for _, node := range p.GetQuery().Nodes {
		if node.GetNodeType() != plan.Node_PRE_INSERT || node.PreInsertCtx == nil {
			continue
		}
		def := node.PreInsertCtx.TableDef
		if def == nil {
			continue
		}
		for _, col := range def.Cols {
			// The fake primary key a PK-less table carries is itself
			// auto-increment, but it is hidden and never surfaces through
			// LAST_INSERT_ID(); counting it would make every PK-less target look
			// like an auto-increment one.
			if col == nil || !col.Typ.AutoIncr || col.Hidden ||
				col.Name == catalog.FakePrimaryKeyColName {
				continue
			}
			targets++
			break
		}
	}
	return targets == 1
}

// insertStatementLastInsertID distinguishes the value sent in an INSERT OK
// packet from a newly generated key that updates the client's session state.
func insertStatementLastInsertID(execCtx *ExecCtx, stmt *tree.Insert) (uint64, bool) {
	isODKU := len(stmt.OnDuplicateUpdate) > 0 &&
		!(len(stmt.OnDuplicateUpdate) == 1 && stmt.OnDuplicateUpdate[0] == nil)
	if isODKU && execCtx.cw != nil && execCtx.cw.Plan().GetQuery().HasODKUResultTracking() {
		return execCtx.proc.GetODKUProtocolIDForSource(stmt.IsValuesSource())
	}
	id := execCtx.proc.GetStatementLastInsertID()
	return id, id != 0
}
