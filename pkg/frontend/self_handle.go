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

	"github.com/matrixorigin/matrixone/pkg/defines"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

func execInFrontend(ses *Session, execCtx *ExecCtx) (stats statistic.StatsArray, err error) {
	finishRunSQL, err := enterFrontendRunSQL(ses, execCtx)
	if err != nil {
		return stats, err
	}
	defer finishRunSQL()
	ses.EnterFPrint(FPExecInFrontEnd)
	defer ses.ExitFPrint(FPExecInFrontEnd)
	//check transaction states
	switch st := execCtx.stmt.(type) {
	case *tree.FlushPrivileges:
		// Compatibility no-op: authorization has already been checked.

	case *tree.BeginTransaction:
		ses.EnterFPrint(FPBeginTxn)
		defer ses.ExitFPrint(FPBeginTxn)
		RecordStatementTxnID(execCtx.reqCtx, ses)
	case *tree.CommitTransaction:
	case *tree.RollbackTransaction:
	case *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
	case *tree.SetRole:
		ses.EnterFPrint(FPSetRole)
		defer ses.ExitFPrint(FPSetRole)
		if !st.SecondaryRole {
			ses.InvalidatePrivilegeCache()
		}
		//switch role
		err = handleSwitchRole(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.SetDefaultRole:
		err = handleSetDefaultRole(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.SetPassword:
		// SET PASSWORD is dispatched to the frontend (tree/stmt.go), but no
		// password-rotation handler exists. Falling through the switch returns
		// a nil error that respClientWhenSuccess turns into a false OK while
		// the old credential keeps working. Reject every parsed form with a
		// fixed not-supported error instead; the constant message never
		// echoes the password, its subject, or the statement text.
		return stats, moerr.NewNotSupported(execCtx.reqCtx,
			"set password is not supported, use ALTER USER ... IDENTIFIED BY ... to change a password")
	case *tree.Use:
		ses.EnterFPrint(FPUse)
		defer ses.ExitFPrint(FPUse)
		// USE is deliberately NOT affected by remapdb: it switches to the named
		// database as written. remapdb instead redirects unqualified name
		// resolution for whatever the current database is (see DefaultDatabase).
		dbName := st.Name.Compare()
		//use database
		err = handleChangeDB(ses, execCtx, dbName)
		if err != nil {
			return
		}
	case *tree.MoDump:

		//dump
		err = handleDump(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.DumpTable:
		err = handleDumpTable(execCtx.reqCtx, ses, st)
		if err != nil {
			return
		}
	case *tree.LoadTable:
		err = handleLoadTable(execCtx.reqCtx, ses, st)
		if err != nil {
			return
		}
	case *tree.PrepareStmt:
		ses.EnterFPrint(FPPrepareStmt)
		defer ses.ExitFPrint(FPPrepareStmt)
		execCtx.prepareStmt, err = handlePrepareStmt(ses, execCtx, st, execCtx.sqlOfStmt)
		if err != nil {
			return
		}
		_, err = authenticateUserCanExecutePrepareOrExecute(
			execCtx.reqCtx, ses, execCtx.prepareStmt.PrepareStmt,
			execCtx.prepareStmt.PreparePlan.GetDcl().GetPrepare().GetPlan(),
			execCtx.prepareStmt.defaultDatabase,
		)
		if err != nil {
			ses.RemovePrepareStmt(execCtx.prepareStmt.Name)
			return
		}
	case *tree.PrepareString, *tree.PrepareVar:
		ses.EnterFPrint(FPPrepareString)
		defer ses.ExitFPrint(FPPrepareString)
		switch st := st.(type) {
		case *tree.PrepareString:
			execCtx.prepareStmt, err = handlePrepareString(ses, execCtx, st)
		case *tree.PrepareVar:
			execCtx.prepareStmt, err = handlePrepareVar(ses, execCtx, st)
		}
		if err != nil {
			return
		}
		_, err = authenticateUserCanExecutePrepareOrExecute(
			execCtx.reqCtx, ses, execCtx.prepareStmt.PrepareStmt,
			execCtx.prepareStmt.PreparePlan.GetDcl().GetPrepare().GetPlan(),
			execCtx.prepareStmt.defaultDatabase,
		)
		if err != nil {
			ses.RemovePrepareStmt(execCtx.prepareStmt.Name)
			return
		}
	case *tree.PauseDaemonTask:
		ses.EnterFPrint(FPPauseDaemonTask)
		defer ses.ExitFPrint(FPPauseDaemonTask)
		err = handlePauseDaemonTask(execCtx.reqCtx, ses, st)
		if err != nil {
			return
		}
	case *tree.CancelDaemonTask:
		ses.EnterFPrint(FPCancelDaemonTask)
		defer ses.ExitFPrint(FPCancelDaemonTask)
		err = handleCancelDaemonTask(execCtx.reqCtx, ses, st.TaskID)
		if err != nil {
			return
		}
	case *tree.ResumeDaemonTask:
		ses.EnterFPrint(FPResumeDaemonTask)
		defer ses.ExitFPrint(FPResumeDaemonTask)
		err = handleResumeDaemonTask(execCtx.reqCtx, ses, st)
		if err != nil {
			return
		}
	case *tree.CreateSQLTask:
		ses.EnterFPrint(FPCreateSQLTask)
		defer ses.ExitFPrint(FPCreateSQLTask)
		if err = handleCreateSQLTask(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.AlterSQLTask:
		ses.EnterFPrint(FPAlterSQLTask)
		defer ses.ExitFPrint(FPAlterSQLTask)
		if err = handleAlterSQLTask(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.DropSQLTask:
		ses.EnterFPrint(FPDropSQLTask)
		defer ses.ExitFPrint(FPDropSQLTask)
		if err = handleDropSQLTask(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.ExecuteSQLTask:
		ses.EnterFPrint(FPExecuteSQLTask)
		defer ses.ExitFPrint(FPExecuteSQLTask)
		if err = handleExecuteSQLTask(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.ShowSQLTasks:
		ses.EnterFPrint(FPShowSQLTasks)
		defer ses.ExitFPrint(FPShowSQLTasks)
		if err = handleShowSQLTasks(execCtx.reqCtx, ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowSQLTaskRuns:
		ses.EnterFPrint(FPShowSQLTaskRuns)
		defer ses.ExitFPrint(FPShowSQLTaskRuns)
		if err = handleShowSQLTaskRuns(execCtx.reqCtx, ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateIcebergCatalog:
		if err = handleCreateIcebergCatalog(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.AlterIcebergCatalog:
		if err = handleAlterIcebergCatalog(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.DropIcebergCatalog:
		if err = handleDropIcebergCatalog(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.ShowIcebergCatalogs:
		if err = handleShowIcebergCatalogs(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.ShowIcebergNamespaces:
		if err = handleShowIcebergNamespaces(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.ShowIcebergTables:
		if err = handleShowIcebergTables(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.CreateMongoDBConnection:
		if err = handleCreateMongoDBConnection(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.AlterMongoDBConnection:
		if err = handleAlterMongoDBConnection(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.DropMongoDBConnection:
		if err = handleDropMongoDBConnection(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.ShowMongoDBConnections:
		if err = handleShowMongoDBConnections(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.Deallocate:
		ses.EnterFPrint(FPDeallocate)
		defer ses.ExitFPrint(FPDeallocate)
		err = handleDeallocate(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.Reset:
		ses.EnterFPrint(FPReset)
		defer ses.ExitFPrint(FPReset)
		err = handleReset(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.SetVar:
		ses.EnterFPrint(FPSetVar)
		defer ses.ExitFPrint(FPSetVar)
		err = handleSetVar(ses, execCtx, st, execCtx.sqlOfStmt)
		if err != nil {
			return
		}
	case *tree.ShowVariables:
		ses.EnterFPrint(FPShowVariables)
		defer ses.ExitFPrint(FPShowVariables)
		err = handleShowVariables(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.ShowErrors, *tree.ShowWarnings:
		ses.EnterFPrint(FPShowErrors)
		defer ses.ExitFPrint(FPShowErrors)
		err = handleShowErrors(ses, execCtx)
		if err != nil {
			return
		}
	case *tree.AnalyzeStmt:
		ses.EnterFPrint(FPAnalyzeStmt)
		defer ses.ExitFPrint(FPAnalyzeStmt)
		restoreDatabase := bindSessionDatabaseForStatement(ses, execCtx.effectiveTxnDefaultDatabase)
		defer restoreDatabase()
		if err = handleAnalyzeStmt(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateExtension, *tree.LoadExtension:
		return stats, moerr.NewNotSupported(execCtx.reqCtx, "extension statements are not supported in MatrixOne")
	case *tree.CheckTableStmt:
		ses.EnterFPrint(FPCheckTableStmt)
		defer ses.ExitFPrint(FPCheckTableStmt)
		if err = handleCheckTableStmt(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowProfileStmt:
		ses.EnterFPrint(FPShowProfileStmt)
		defer ses.ExitFPrint(FPShowProfileStmt)
		if err = handleShowProfileStmt(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ExplainStmt:
		ses.EnterFPrint(FPExplainStmt)
		defer ses.ExitFPrint(FPExplainStmt)
		if err = handleExplainStmt(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdFieldList:
		ses.EnterFPrint(FPInternalCmdFieldList)
		defer ses.ExitFPrint(FPInternalCmdFieldList)
		if err = handleCmdFieldList(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdGetSnapshotTs:
		ses.EnterFPrint(FPInternalCmdGetSnapshotTs)
		defer ses.ExitFPrint(FPInternalCmdGetSnapshotTs)
		if err = handleGetSnapshotTs(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdGetDatabases:
		ses.EnterFPrint(FPInternalCmdGetDatabases)
		defer ses.ExitFPrint(FPInternalCmdGetDatabases)
		if err = handleGetDatabases(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdGetMoIndexes:
		ses.EnterFPrint(FPInternalCmdGetMoIndexes)
		defer ses.ExitFPrint(FPInternalCmdGetMoIndexes)
		if err = handleGetMoIndexes(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdGetDdl:
		ses.EnterFPrint(FPInternalCmdGetDdl)
		defer ses.ExitFPrint(FPInternalCmdGetDdl)
		if err = handleInternalGetDdl(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdGetObject:
		ses.EnterFPrint(FPInternalCmdGetObject)
		defer ses.ExitFPrint(FPInternalCmdGetObject)
		if err = handleInternalGetObject(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdObjectList:
		ses.EnterFPrint(FPInternalCmdObjectList)
		defer ses.ExitFPrint(FPInternalCmdObjectList)
		if err = handleInternalObjectList(ses, execCtx, st); err != nil {
			return
		}
	case *InternalCmdCheckSnapshotFlushed:
		ses.EnterFPrint(FPInternalCmdCheckSnapshotFlushed)
		defer ses.ExitFPrint(FPInternalCmdCheckSnapshotFlushed)
		if err = handleInternalCheckSnapshotFlushed(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreatePublication:
		ses.EnterFPrint(FPCreatePublication)
		defer ses.ExitFPrint(FPCreatePublication)
		if err = handleCreatePublication(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateSubscription:
		ses.EnterFPrint(FPCreateSubscription)
		defer ses.ExitFPrint(FPCreateSubscription)
		if err = handleCreateSubscription(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterPublication:
		ses.EnterFPrint(FPAlterPublication)
		defer ses.ExitFPrint(FPAlterPublication)
		if err = handleAlterPublication(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropPublication:
		ses.EnterFPrint(FPDropPublication)
		defer ses.ExitFPrint(FPDropPublication)
		if err = handleDropPublication(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropCcprSubscription:
		if err = handleDropCcprSubscription(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ResumeCcprSubscription:
		if err = handleResumeCcprSubscription(ses, execCtx, st); err != nil {
			return
		}
	case *tree.PauseCcprSubscription:
		if err = handlePauseCcprSubscription(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowPublications:
		ses.EnterFPrint(FPShowPublications)
		defer ses.ExitFPrint(FPShowPublications)
		if err = handleShowPublications(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowSubscriptions:
		ses.EnterFPrint(FPShowSubscriptions)
		defer ses.ExitFPrint(FPShowSubscriptions)
		if err = handleShowSubscriptions(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowPublicationCoverage:
		if err = handleShowPublicationCoverage(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowCcprSubscriptions:
		if err = handleShowCcprSubscriptions(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreatePropertyGraph:
		lockProc := newCloneLockProcess(execCtx.reqCtx, ses, execCtx.proc.GetTxnOperator())
		defer lockProc.Free()
		if err := compile.LockPropertyGraphDDL(lockProc, ses.GetDatabaseName(), st); err != nil {
			return stats, err
		}
		return stats, plan.CreateGraphInCatalog(ses.GetTxnCompileCtx(), ses.GetDatabaseName(), st, ses.GetTenantInfo().GetUserID())
	case *tree.DropPropertyGraph:
		lockProc := newCloneLockProcess(execCtx.reqCtx, ses, execCtx.proc.GetTxnOperator())
		defer lockProc.Free()
		if err := compile.LockPropertyGraphDDL(lockProc, ses.GetDatabaseName(), nil); err != nil {
			return stats, err
		}
		return stats, plan.DropGraphFromCatalog(ses.GetTxnCompileCtx(), ses.GetDatabaseName(), st, func(ownerID uint32) bool {
			return ses.skipGraphPrivilegeCheck() || ses.GetTenantInfo().ownsOrAdministersGraph(ownerID)
		})
	case *tree.ShowCreatePropertyGraph:
		ddl, err := plan.ShowCreateGraph(ses.GetTxnCompileCtx(), ses.GetDatabaseName(), string(st.Name))
		if err != nil {
			return stats, err
		}
		allowed, stats, err := authenticateShowCreateGraph(execCtx.reqCtx, ses, ddl)
		if err != nil {
			return stats, err
		}
		if !allowed {
			return stats, moerr.NewInternalError(execCtx.reqCtx, "do not have privilege to execute the statement")
		}
		mrs := ses.GetMysqlResultSet()
		for _, name := range []string{"Property Graph", "Create Property Graph"} {
			col := new(MysqlColumn)
			col.SetName(name)
			col.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
			mrs.AddColumn(col)
		}
		mrs.AddRow([]interface{}{string(st.Name), ddl.SQL})
		// Saved SHOW results do not carry the graph UUID needed to check a later reader.
		return stats, nil
	case *tree.CreateStage:
		ses.EnterFPrint(FPCreateStage)
		defer ses.ExitFPrint(FPCreateStage)
		if err = handleCreateStage(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropStage:
		ses.EnterFPrint(FPDropStage)
		defer ses.ExitFPrint(FPDropStage)
		if err = handleDropStage(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterStage:
		ses.EnterFPrint(FPAlterStage)
		defer ses.ExitFPrint(FPAlterStage)
		if err = handleAlterStage(ses, execCtx, st); err != nil {
			return
		}
	case *tree.RemoveStageFiles:
		ses.EnterFPrint(FPRemoveStageFiles)
		defer ses.ExitFPrint(FPRemoveStageFiles)
		if err = handleRemoveStageFiles(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateAccount:
		ses.EnterFPrint(FPCreateAccount)
		defer ses.ExitFPrint(FPCreateAccount)
		ses.InvalidatePrivilegeCache()
		if err = handleCreateAccount(ses, execCtx, st, execCtx.proc); err != nil {
			return
		}
	case *tree.DropAccount:
		ses.EnterFPrint(FPDropAccount)
		defer ses.ExitFPrint(FPDropAccount)
		ses.InvalidatePrivilegeCache()
		if err = handleDropAccount(ses, execCtx, st, execCtx.proc); err != nil {
			return
		}
	case *tree.AlterAccount:
		ses.InvalidatePrivilegeCache()
		ses.EnterFPrint(FPAlterAccount)
		defer ses.ExitFPrint(FPAlterAccount)
		if err = handleAlterAccount(ses, execCtx, st, execCtx.proc); err != nil {
			return
		}
	case *tree.AlterDataBaseConfig:
		ses.InvalidatePrivilegeCache()
		ses.EnterFPrint(FPAlterDataBaseConfig)
		defer ses.ExitFPrint(FPAlterDataBaseConfig)
		if st.IsAccountLevel {
			if err = handleAlterAccountConfig(ses, execCtx, st); err != nil {
				return
			}
		} else {
			if err = handleAlterDataBaseConfig(ses, execCtx, st); err != nil {
				return
			}
		}
	case *tree.CreateUser:
		ses.EnterFPrint(FPCreateUser)
		defer ses.ExitFPrint(FPCreateUser)
		ses.InvalidatePrivilegeCache()
		if err = handleCreateUser(ses, execCtx, st); err != nil {
			return
		}
	case *tree.RenameUser:
		if err = doRenameUser(execCtx.reqCtx, ses, st); err != nil {
			return
		}
	case *tree.DropUser:
		ses.EnterFPrint(FPDropUser)
		defer ses.ExitFPrint(FPDropUser)
		ses.InvalidatePrivilegeCache()
		if err = handleDropUser(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterUser: //TODO
		ses.EnterFPrint(FPAlterUser)
		defer ses.ExitFPrint(FPAlterUser)
		ses.InvalidatePrivilegeCache()
		if err = handleAlterUser(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateRole:
		ses.EnterFPrint(FPCreateRole)
		defer ses.ExitFPrint(FPCreateRole)
		ses.InvalidatePrivilegeCache()
		if err = handleCreateRole(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropRole:
		ses.EnterFPrint(FPDropRole)
		defer ses.ExitFPrint(FPDropRole)
		ses.InvalidatePrivilegeCache()
		if err = handleDropRole(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterRole:
		ses.EnterFPrint(FPAlterRole)
		defer ses.ExitFPrint(FPAlterRole)
		ses.InvalidatePrivilegeCache()
		if err = handleAlterRole(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterRoleAddRule:
		ses.EnterFPrint(FPAlterRoleAddRule)
		defer ses.ExitFPrint(FPAlterRoleAddRule)
		ses.InvalidatePrivilegeCache()
		if err = handleAlterRoleAddRule(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterRoleDropRule:
		ses.EnterFPrint(FPAlterRoleDropRule)
		defer ses.ExitFPrint(FPAlterRoleDropRule)
		ses.InvalidatePrivilegeCache()
		if err = handleAlterRoleDropRule(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowRules:
		ses.EnterFPrint(FPShowRules)
		defer ses.ExitFPrint(FPShowRules)
		if err = handleShowRules(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateFunction:
		ses.EnterFPrint(FPCreateFunction)
		defer ses.ExitFPrint(FPCreateFunction)
		if err = st.Valid(); err != nil {
			return
		}
		if err = handleCreateFunction(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropFunction:
		ses.EnterFPrint(FPDropFunction)
		defer ses.ExitFPrint(FPDropFunction)
		if err = handleDropFunction(ses, execCtx, st, execCtx.proc); err != nil {
			return
		}
	case *tree.CreateProcedure:
		ses.EnterFPrint(FPCreateProcedure)
		defer ses.ExitFPrint(FPCreateProcedure)
		if err = handleCreateProcedure(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropProcedure:
		ses.EnterFPrint(FPDropProcedure)
		defer ses.ExitFPrint(FPDropProcedure)
		if err = handleDropProcedure(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CallStmt:
		ses.EnterFPrint(FPCallStmt)
		defer ses.ExitFPrint(FPCallStmt)
		if err = handleCallProcedure(ses, execCtx, st, false); err != nil {
			return
		}
	case *tree.Grant:
		ses.EnterFPrint(FPGrant)
		defer ses.ExitFPrint(FPGrant)
		ses.InvalidatePrivilegeCache()
		switch st.Typ {
		case tree.GrantTypeRole:
			if err = handleGrantRole(ses, execCtx, &st.GrantRole); err != nil {
				return
			}
			ses.refreshRewritePolicyAndValidatePrepared(execCtx.reqCtx)
		case tree.GrantTypePrivilege:
			if err = handleGrantPrivilege(ses, execCtx, &st.GrantPrivilege); err != nil {
				return
			}
		}
	case *tree.Revoke:
		ses.EnterFPrint(FPRevoke)
		defer ses.ExitFPrint(FPRevoke)
		ses.InvalidatePrivilegeCache()
		switch st.Typ {
		case tree.RevokeTypeRole:
			if err = handleRevokeRole(ses, execCtx, &st.RevokeRole); err != nil {
				return
			}
			ses.refreshRewritePolicyAndValidatePrepared(execCtx.reqCtx)
		case tree.RevokeTypePrivilege:
			if err = handleRevokePrivilege(ses, execCtx, &st.RevokePrivilege); err != nil {
				return
			}
		}
	case *tree.Kill:
		ses.EnterFPrint(FPKill)
		defer ses.ExitFPrint(FPKill)
		ses.InvalidatePrivilegeCache()
		if err = handleKill(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowAccounts:
		ses.EnterFPrint(FPShowAccounts)
		defer ses.ExitFPrint(FPShowAccounts)
		if err = handleShowAccounts(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowCollation:
		ses.EnterFPrint(FPShowCollation)
		defer ses.ExitFPrint(FPShowCollation)
		if err = handleShowCollation(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowBackendServers:
		ses.EnterFPrint(FPShowBackendServers)
		defer ses.ExitFPrint(FPShowBackendServers)
		if err = handleShowBackendServers(ses, execCtx); err != nil {
			return
		}
	case *tree.SetTransaction:
		ses.EnterFPrint(FPSetTransaction)
		defer ses.ExitFPrint(FPSetTransaction)
		if err = handleSetTransaction(ses, execCtx, st); err != nil {
			return
		}
	case *tree.LockTableStmt:
		ses.hasLockedTables.Store(true)
	case *tree.UnLockTableStmt:
		if ses.hasLockedTables.Swap(false) {
			execCtx.txnOpt.byCommit = true
		}
	case *tree.BackupStart:
		ses.EnterFPrint(FPBackupStart)
		defer ses.ExitFPrint(FPBackupStart)
		if err = handleStartBackup(ses, execCtx, st); err != nil {
			return
		}
	case *tree.EmptyStmt:

		if err = handleEmptyStmt(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreateSnapShot:
		ses.EnterFPrint(FPCreateSnapShot)
		defer ses.ExitFPrint(FPCreateSnapShot)
		//TODO: invalidate privilege cache
		if err = handleCreateSnapshot(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropSnapShot:
		ses.EnterFPrint(FPDropSnapShot)
		defer ses.ExitFPrint(FPDropSnapShot)
		//TODO: invalidate privilege cache
		if err = handleDropSnapshot(ses, execCtx, st); err != nil {
			return
		}
	case *tree.RestoreSnapShot:
		ses.EnterFPrint(FPRestoreSnapShot)
		defer ses.ExitFPrint(FPRestoreSnapShot)
		//TODO: invalidate privilege cache
		stats, err = handleRestoreSnapshot(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.UpgradeStatement:
		ses.EnterFPrint(FPUpgradeStatement)
		defer ses.ExitFPrint(FPUpgradeStatement)
		//TODO: invalidate privilege cache
		if err = handleExecUpgrade(ses, execCtx, st); err != nil {
			return
		}
	case *tree.CreatePitr:
		ses.EnterFPrint(FPCreatePitr)
		defer ses.ExitFPrint(FPCreatePitr)
		//TODO: invalidate privilege cache
		if err = handleCreatePitr(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropPitr:
		ses.EnterFPrint(FPDropPitr)
		defer ses.ExitFPrint(FPDropPitr)
		//TODO: invalidate privilege cache
		if err = handleDropPitr(ses, execCtx, st); err != nil {
			return
		}
	case *tree.AlterPitr:
		ses.EnterFPrint(FPAlterPitr)
		defer ses.ExitFPrint(FPAlterPitr)
		//TODO: invalidate privilege cache
		if err = handleAlterPitr(ses, execCtx, st); err != nil {
			return
		}
	case *tree.RestorePitr:
		ses.EnterFPrint(FPRestorePitr)
		defer ses.ExitFPrint(FPRestorePitr)
		//TODO: invalidate privilege cache
		stats, err = handleRestorePitr(ses, execCtx, st)
		if err != nil {
			return
		}
	case *tree.ShowRecoveryWindow:
		ses.EnterFPrint(FPShowRecoveryWindow)
		defer ses.ExitFPrint(FPShowRecoveryWindow)
		if err = handleShowRecoveryWindow(ses, execCtx, st); err != nil {
			return
		}
	case *tree.SetConnectionID:
		ses.EnterFPrint(FPSetConnectionID)
		defer ses.ExitFPrint(FPSetConnectionID)
		ses.SetConnectionID(st.ConnectionID)
	case *tree.CreateCDC:
		ses.EnterFPrint(FPCreateCDC)
		defer ses.ExitFPrint(FPCreateCDC)
		if err = handleCreateCdc(ses, execCtx, st); err != nil {
			return
		}
	case *tree.PauseCDC:
		ses.EnterFPrint(FPPauseCDC)
		defer ses.ExitFPrint(FPPauseCDC)
		if err = handlePauseCdc(ses, execCtx, st); err != nil {
			return
		}
	case *tree.DropCDC:
		ses.EnterFPrint(FPDropCDC)
		defer ses.ExitFPrint(FPDropCDC)
		if err = handleDropCdc(ses, execCtx, st); err != nil {
			return
		}
	case *tree.RestartCDC:
		ses.EnterFPrint(FPRestartCDC)
		defer ses.ExitFPrint(FPRestartCDC)
		if err = handleRestartCdc(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ResumeCDC:
		ses.EnterFPrint(FPResumeCDC)
		defer ses.ExitFPrint(FPResumeCDC)
		if err = handleResumeCdc(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowCDC:
		ses.EnterFPrint(FPShowCDC)
		defer ses.ExitFPrint(FPShowCDC)
		if err = handleShowCdc(ses, execCtx, st); err != nil {
			return
		}
	case *tree.ShowLogserviceReplicas:
		if err = handleShowLogserviceReplicas(execCtx, ses); err != nil {
			return
		}
	case *tree.ShowLogserviceStores:
		if err = handleShowLogserviceStores(execCtx, ses); err != nil {
			return
		}
	case *tree.ShowLogserviceSettings:
		if err = handleShowLogserviceSettings(execCtx, ses); err != nil {
			return
		}
	case *tree.SetLogserviceSettings:
		if err = handleSetLogserviceSettings(execCtx, ses, st); err != nil {
			return
		}
	case *tree.CloneDatabase:
		ses.EnterFPrint(FPCloneDatabase)
		defer ses.ExitFPrint(FPCloneDatabase)
		if _, err = handleCloneDatabase(execCtx, ses, nil, st); err != nil {
			return
		}

	case *tree.CloneTable:
		ses.EnterFPrint(FPCloneTable)
		defer ses.ExitFPrint(FPCloneTable)
		if _, err = handleCloneTable(execCtx, ses, st, nil, nil); err != nil {
			return
		}

	case *tree.DataBranchDiff,
		*tree.DataBranchMerge,
		*tree.DataBranchPick,
		*tree.DataBranchCreateTable,
		*tree.DataBranchDeleteTable,
		*tree.DataBranchDeleteDatabase,
		*tree.DataBranchCreateDatabase:

		restoreDatabase := bindSessionDatabaseForStatement(ses, execCtx.effectiveTxnDefaultDatabase)
		defer restoreDatabase()
		ses.EnterFPrint(FPDataBranch)
		defer ses.ExitFPrint(FPDataBranch)
		authStats, authErr := authenticateDataBranchStatement(execCtx.reqCtx, ses, st)
		stats.Add(&authStats)
		if authErr != nil {
			err = authErr
			return
		}
		handleStats, handleErr := handleDataBranch(execCtx, ses, st)
		stats.Add(&handleStats)
		if handleErr != nil {
			err = handleErr
			return
		}
	}
	return
}

func enterFrontendRunSQL(ses *Session, execCtx *ExecCtx) (func(), error) {
	if ses == nil || execCtx == nil {
		return func() {}, nil
	}
	txnHandler := ses.GetTxnHandler()
	if txnHandler == nil {
		return func() {}, nil
	}
	txnOp := txnHandler.GetTxn()
	if txnOp == nil {
		return func() {}, nil
	}
	sqlText := execCtx.sqlOfStmt
	if sqlText == "" {
		sqlText = ses.GetSql()
	}
	ctx := execCtx.reqCtx
	if ctx == nil {
		ctx = context.Background()
	}
	_, cancel := context.WithCancel(ctx)
	token, err := client.TryEnterRunSqlWithTokenAndSQL(txnOp, cancel, sqlText)
	if err != nil {
		cancel()
		return func() {}, err
	}
	// Legacy TxnOperator implementations may use zero as an opaque/no-op token.
	// Preserve the pre-admission-API session bookkeeping contract for them.
	if token != 0 {
		ses.pushRunSQLToken(token)
	}
	return func() {
		txnOp.ExitRunSqlWithToken(token)
		if token != 0 {
			ses.popRunSQLToken()
		}
		cancel()
	}, nil
}
