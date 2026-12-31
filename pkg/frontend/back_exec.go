// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type backExec struct {
	backSes    *backSession
	statsArray *statistic.StatsArray
	// internalExecution tags every statement this executor runs as trusted
	// implementation SQL (BackgroundExecOption.internalExecution), e.g. the
	// catalog writes generated for SET GLOBAL, instead of caller-authored
	// work. It flows into UserInput.isInternalInput so the READ ONLY
	// transaction gate never observes generated catalog maintenance as user
	// writes, while user-authored procedure statements stay gated.
	internalExecution bool
}

// backExecProcessHook runs after a background statement has created its
// process, but before the statement is compiled or executed. It is used for
// control-plane protocols that must operate on the same transaction and
// process as the following background SQL statements.
type backExecProcessHook func(context.Context, *process.Process) error

type backgroundExecRowCount interface {
	GetLastAffectedRows() int64
	SetLastAffectedRows(int64)
}

func (back *backExec) init(ses FeSession, txnOp TxnOperator, db string, callBack outputCallBackFunc) {
	back.backSes = newBackSession(ses, txnOp, db, callBack)
	if back.statsArray != nil {
		back.statsArray.Reset()
	} else {
		back.statsArray = statistic.NewStatsArray()
	}
}

func (back *backExec) Service() string {
	return back.backSes.GetService()
}

func (back *backExec) getTxn() TxnOperator {
	if back == nil || back.backSes == nil || back.backSes.GetTxnHandler() == nil {
		return nil
	}
	return back.backSes.GetTxnHandler().GetTxn()
}

func (back *backExec) GetLastAffectedRows() int64 {
	return back.backSes.lastAffectedRows
}

func (back *backExec) SetLastAffectedRows(rows int64) {
	back.backSes.lastAffectedRows = rows
}

func (back *backExec) Close() {
	if back == nil {
		return
	}
	back.Clear()
	back.backSes.Close()
	back.backSes = nil
}

// UpdateTxn updates the transaction operator without recreating the entire backExec.
// This allows reusing the backExec across transaction boundaries in autocommit mode.
func (back *backExec) UpdateTxn(txnOp TxnOperator) {
	back.backSes.GetTxnHandler().SetShareTxn(txnOp)
}

func (back *backExec) GetExecStatsArray() statistic.StatsArray {
	if back.statsArray != nil {
		return *back.statsArray
	} else {
		var stats statistic.StatsArray
		stats.Reset()
		return stats
	}
}

// Only restore-capable statements need the SQL annotation check.
func isBackgroundRestoreSQL(stmt tree.Statement, sql string) bool {
	switch stmt.(type) {
	case *tree.Insert, *tree.CloneTable:
	default:
		return false
	}
	// Preserve the unanchored, case-sensitive MO_TS.*= language. Only LF
	// interrupts the match; SQL comments, quoting and other line separators do not.
	for {
		marker := strings.Index(sql, "MO_TS")
		if marker < 0 {
			return false
		}
		sql = sql[marker+len("MO_TS"):]
		lineEnd := strings.IndexByte(sql, '\n')
		if lineEnd < 0 {
			return strings.Contains(sql, "=")
		}
		if strings.Contains(sql[:lineEnd], "=") {
			return true
		}
		// No later marker on this line can have an equals after it either.
		sql = sql[lineEnd+1:]
	}
}

func installBackExecStatsInfo(
	ctx context.Context,
	parseStart time.Time,
	parseDuration time.Duration,
) (context.Context, *statistic.StatsInfo) {
	statsInfo := statistic.NewStatsInfo()
	statsInfo.ParseStage.ParseStartTime = parseStart
	statsInfo.ParseStage.ParseDuration = parseDuration
	return statistic.ContextWithStatsInfo(ctx, statsInfo), statsInfo
}

func (back *backExec) Exec(ctx context.Context, sql string) (retErr error) {
	return back.exec(ctx, &UserInput{sql: sql})
}

func (back *backExec) execWithProcessHook(
	ctx context.Context,
	sql string,
	hook backExecProcessHook,
) error {
	if back == nil || back.backSes == nil {
		return moerr.NewInternalError(ctx, "background executor is closed")
	}
	previous := back.backSes.processHook
	back.backSes.processHook = hook
	defer func() {
		back.backSes.processHook = previous
	}()
	return back.exec(ctx, &UserInput{sql: sql})
}

// ExecWithSQLMode executes sql using sqlMode to parse it. The original SQL text
// is retained so DDL which persists its source text, such as CREATE VIEW, is
// not rewritten during execution.
func (back *backExec) ExecWithSQLMode(ctx context.Context, sql string, sqlMode string) (retErr error) {
	return back.exec(ctx, &UserInput{sql: sql, parserSQLMode: sqlMode, useParserSQLMode: true})
}

func (back *backExec) exec(ctx context.Context, input *UserInput) (retErr error) {
	back.backSes.EnterFPrint(FPBackExecExec)
	defer back.backSes.ExitFPrint(FPBackExecExec)
	defer func() {
		if retErr != nil {
			back.SetLastAffectedRows(-1)
		}
	}()
	if ctx == nil {
		return moerr.NewInternalError(context.Background(), "context is nil")
	}
	ctx = perfcounter.AttachBackgroundExecutorKey(ctx)

	_, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// For determine this is a background sql.
	ctx = context.WithValue(ctx, defines.BgKey{}, true)

	//logutil.Debugf("-->bh:%s", sql)
	v, err := back.backSes.GetSessionSysVar("lower_case_table_names")
	if err != nil {
		v = int64(1)
	}

	sql := input.getSql()
	var statements []tree.Statement
	if input.stmt != nil {
		// The caller owns the parsed AST for the duration of execution.
		statements = []tree.Statement{input.stmt}
	} else if input.useParserSQLMode {
		lowerCase, modeErr := plan2.RestoredViewLowerCaseTableNames(ctx, sql, v.(int64))
		if modeErr != nil {
			return modeErr
		}
		statements, err = parsers.ParseWithSQLMode(ctx, dialect.MYSQL, sql, lowerCase, input.parserSQLMode)
	} else {
		statements, err = mysql.Parse(ctx, sql, v.(int64))
	}
	if err != nil {
		return err
	}
	defer func() {
		if input.stmt == nil {
			freeStatements(statements)
		}
	}()

	if len(statements) > 1 {
		return moerr.NewInternalErrorf(ctx, "Exec() can run one statement at one time. but get '%d' statements now, sql = %s", len(statements), sql)
	}

	//share txn can not run transaction statement
	if back.backSes.GetTxnHandler().IsShareTxn() {
		for _, stmt := range statements {
			switch stmt.(type) {
			case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction, *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
				return moerr.NewInternalErrorf(ctx, "Exec() can not run transaction statement in share transaction, sql = %s", sql)
			}
		}
	}

	input.isRestore = len(statements) == 1 && isBackgroundRestoreSQL(statements[0], sql)
	input.isInternalInput = back.internalExecution
	execCtx := ExecCtx{
		reqCtx: ctx,
		ses:    back.backSes,
	}
	defer execCtx.Close()

	tmpStatsArray := statistic.NewStatsArray()
	defer func() {
		back.statsArray.Add(tmpStatsArray)
	}()

	err = doComQueryInBack(back.backSes, tmpStatsArray, &execCtx, input) // statsInfo ,
	if err != nil {
		// if is restore and stmt is create view
		if back.backSes.GetRestore() {
			if _, ok := statements[0].(*tree.CreateView); ok {
				// reset restore flag
				// redo doComQueryInBack
				back.backSes.SetRestoreFail(true)
				defer func() {
					back.backSes.SetRestoreFail(false)
				}()
				err = doComQueryInBack(back.backSes, tmpStatsArray, &execCtx, input)
				if err != nil {
					return err
				}
			}
		}
	}
	return err
}

func (back *backExec) ExecRestore(ctx context.Context, sql string, opAccount uint32, toAccount uint32) error {
	back.backSes.EnterFPrint(FPBackExecRestore)
	defer back.backSes.ExitFPrint(FPBackExecRestore)
	if ctx == nil {
		return moerr.NewInternalError(context.Background(), "context is nil")
	}

	ctx = perfcounter.AttachBackgroundExecutorKey(ctx)

	_, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// For determine this is a background sql.
	ctx = context.WithValue(ctx, defines.BgKey{}, true)
	//logutil.Debugf("-->bh:%s", sql)
	v, err := back.backSes.GetSessionSysVar("lower_case_table_names")
	if err != nil {
		v = int64(1)
	}
	statements, err := mysql.Parse(ctx, sql, v.(int64))
	if err != nil {
		return err
	}
	defer func() {
		for _, stmt := range statements {
			stmt.Free()
		}
	}()
	if len(statements) > 1 {
		return moerr.NewInternalErrorf(ctx, "Exec() can run one statement at one time. but get '%d' statements now, sql = %s", len(statements), sql)
	}
	//share txn can not run transaction statement
	if back.backSes.GetTxnHandler().IsShareTxn() {
		for _, stmt := range statements {
			switch stmt.(type) {
			case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction, *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
				return moerr.NewInternalErrorf(ctx, "Exec() can not run transaction statement in share transaction, sql = %s", sql)
			}
		}
	}

	userInput := &UserInput{
		sql:           sql,
		isRestore:     true,
		opAccount:     opAccount,
		toAccount:     toAccount,
		isRestoreByTs: true,
	}

	execCtx := ExecCtx{
		reqCtx: ctx,
		ses:    back.backSes,
	}
	defer execCtx.Close()

	tmpStatsArray := statistic.NewStatsArray()
	defer func() {
		back.statsArray.Add(tmpStatsArray)
	}()
	return doComQueryInBack(back.backSes, tmpStatsArray, &execCtx, userInput)
}

func (back *backExec) ExecStmt(ctx context.Context, statement tree.Statement) error {
	return back.exec(ctx, &UserInput{stmt: statement, sql: tree.String(statement, dialect.MYSQL)})
}

func (back *backExec) GetExecResultSet() []interface{} {
	mrs := back.backSes.allResultSet
	ret := make([]interface{}, len(mrs))
	for i, mr := range mrs {
		ret[i] = mr
	}
	return ret
}

func (back *backExec) SetRestore(b bool) {
	back.backSes.SetRestore(b)
}

func (back *backExec) ClearExecResultSet() {
	back.backSes.allResultSet = nil
}

func (back *backExec) GetExecResultBatches() []*batch.Batch {
	return back.backSes.resultBatches
}

func (back *backExec) ClearExecResultBatches() {
	for _, bat := range back.backSes.resultBatches {
		if bat != nil {
			bat.Clean(back.backSes.pool)
		}
	}
	back.backSes.resultBatches = nil
}

func (back *backExec) Clear() {
	if back == nil {
		return
	}
	back.statsArray = nil
	back.backSes.Clear()
}

// execute query
func doComQueryInBack(
	backSes *backSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
	input *UserInput,
) (retErr error) {
	backSes.EnterFPrint(FPDoComQueryInBack)
	defer backSes.ExitFPrint(FPDoComQueryInBack)
	trustedIndexSQL := input != nil && input.isInternal() && !input.sameStatementAuthorization
	if trustedIndexSQL {
		execCtx.reqCtx = process.WithTrustedIndexRelationAccess(execCtx.reqCtx)
	}
	backSes.GetTxnCompileCtx().SetExecCtx(execCtx)
	backSes.SetSql(input.getSql())

	// record start time of parsing
	beginInstant := time.Now()

	//the ses.GetUserName returns the user_name with the account_name.
	//here,we only need the user_name.
	userNameOnly := rootName
	service := backSes.GetService()
	pu := getPu(service)
	proc := process.NewTopProcess(
		execCtx.reqCtx,
		backSes.pool,
		pu.TxnClient,
		nil,
		pu.FileService,
		pu.LockService,
		pu.QueryClient,
		pu.HAKeeperClient,
		pu.UdfService,
		getAicm(service),
		getPu(backSes.GetService()).GetTaskService())
	proc.Base.Id = backSes.getNextProcessId()
	proc.Base.Lim.Size = pu.SV.ProcessLimitationSize
	proc.Base.Lim.SpillSize = pu.SV.ProcessLimitationSpillSize
	proc.Base.Lim.BatchRows = pu.SV.ProcessLimitationBatchRows
	proc.Base.Lim.MaxMsgSize = pu.SV.MaxMessageSize
	proc.Base.Lim.PartitionRows = pu.SV.ProcessLimitationPartitionRows
	proc.Base.SessionInfo = process.SessionInfo{
		User:          backSes.GetResponser().GetStr(USERNAME),
		Host:          pu.SV.Host,
		Database:      backSes.GetResponser().GetStr(DBNAME),
		Version:       makeServerVersion(pu, serverVersion.Load().(string)),
		TimeZone:      backSes.GetTimeZone(),
		StorageEngine: pu.StorageEngine,
		IsRestore:     backSes.GetRestore(),
	}
	// Keep expression evaluation and retry restoration on the same caller snapshot.
	lastInsertID := backSes.GetLastInsertID()
	proc.SetLastInsertID(lastInsertID)
	proc.Base.SessionInfo.LastInsertID = lastInsertID
	proc.Base.SessionInfo.LastInsertIDSet = true
	proc.SetAffectedRows(backSes.lastAffectedRows)
	bindBackExecSession(proc, backSes, execCtx.reqCtx)
	proc.SetStmtProfile(&backSes.stmtProfile)
	if catalogRead, _ := execCtx.reqCtx.Value(viewSchemaCatalogReadKey{}).(bool); catalogRead {
		proc.SetIncrStatementDisabled(true)
	}
	proc.SetResolveVariableFunc(backSes.txnCompileCtx.ResolveVariable)
	if process.HasSystemCTELimits(execCtx.reqCtx) {
		proc.SetResolveVariableFunc(process.SystemCTEResolver(backSes.txnCompileCtx.ResolveVariable))
	}
	proc.SetResolveVariableTypeFunc(backSes.txnCompileCtx.ResolveVariableType)
	proc.SetResolveVariableIsBinFunc(backSes.txnCompileCtx.ResolveVariableIsBin)
	proc.SetResolveVariableStringDomainFunc(backSes.txnCompileCtx.ResolveVariableStringDomain)
	// backExec.Exec and ExecRestore reject multi-statement SQL before reaching
	// this path, so one snapshot here covers the complete background statement.
	refreshBackgroundStatementScopedSessionInfo(backSes, input, proc)
	// Frontend back-exec — session-bound resolver. backSession is a
	// frontend session without a client connection (NOT a system
	// background task); all callers go through ses.GetBackgroundExec(...)
	// from a frontend *Session. See mysql_cmd_executor.go for the
	// matching note on the mysql client SQL path.
	proc.Base.IsFrontend = true
	initProcedureSequenceState(execCtx.reqCtx, backSes, proc)
	if backSes.tenant != nil {
		proc.Base.SessionInfo.Account = backSes.tenant.GetTenant()
		proc.Base.SessionInfo.Role = backSes.tenant.GetDefaultRole()

		if len(backSes.tenant.GetVersion()) != 0 {
			proc.Base.SessionInfo.Version = backSes.tenant.GetVersion()
		}
		userNameOnly = backSes.tenant.GetUser()
	}

	var span trace.Span
	execCtx.reqCtx, span = trace.Start(execCtx.reqCtx, "backExec.doComQueryInBack",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End()
	statsParentCtx := execCtx.reqCtx

	// Instantiate StatsInfo to track SQL resource statistics. Keep this
	// parsing instance for the parse-error path; successful substatements get
	// their own instances below so their phase accounting is not reused.
	var parseStatsInfo *statistic.StatsInfo
	execCtx.reqCtx, parseStatsInfo = installBackExecStatsInfo(statsParentCtx, beginInstant, 0)
	execCtx.input = input

	proc.Base.SessionInfo.User = userNameOnly
	if !trustedIndexSQL {
		stampHiddenIndexCaller(proc, hiddenIndexCaller(execCtx.reqCtx))
	}
	cws, err := GetComputationWrapperInBack(
		execCtx, backSes.respr.GetStr(DBNAME),
		input,
		backSes.respr.GetStr(USERNAME),
		pu.StorageEngine,
		proc,
		backSes,
	)
	// SQL parsing completed, record end time
	ParseDuration := time.Since(beginInstant)

	if err != nil {
		parseStatsInfo.ParseStage.ParseDuration = ParseDuration

		retErr = err
		if _, ok := err.(*moerr.Error); !ok {
			retErr = moerr.NewParseError(execCtx.reqCtx, err.Error())
		}
		return retErr
	}

	defer func() {
		backSes.SetMysqlResultSet(nil)
	}()

	defer func() {
		execCtx.stmt = nil
		execCtx.cw = nil
		execCtx.cws = nil
		execCtx.runner = nil
		for i := 0; i < len(cws); i++ {
			cws[i].Free()
		}
	}()

	sqlRecord := []string{input.getSql()}
	if input.stmt == nil {
		sqlRecord = parsers.HandleSqlForRecord(input.getSql())
	}

	for i, cw := range cws {
		backSes.mrs = &MysqlResultSet{}
		stmt := cw.GetAst()

		if input.isRestore {
			switch s := stmt.(type) {
			case *tree.Insert:
				s.IsRestore = true
				s.FromDataTenantID = input.opAccount
				s.IsRestoreByTs = s.IsRestoreByTs || input.isRestoreByTs

			case *tree.CloneTable:
				s.Sql = input.sql
				s.IsRestore = true
				s.FromAccount = input.opAccount
				s.ToAccountId = input.toAccount
				s.IsRestoreByTS = s.IsRestoreByTS || input.isRestoreByTs

				s.FlipStmtKind()
			}
		}

		// Each successfully parsed substatement gets an independent StatsInfo.
		// ContextWithStatsInfo preserves the parent context, including its
		// resource.Root, while allowing compile and execution to claim this
		// statement's phase resource exactly once.
		execCtx.reqCtx, _ = installBackExecStatsInfo(
			statsParentCtx,
			beginInstant,
			time.Duration(ParseDuration.Nanoseconds()/int64(len(cws))),
		)

		tenant := backSes.GetTenantNameWithStmt(stmt)
		if backSes.upstream != nil {
			removePrepareStmtForReplacement(backSes.upstream, stmt)
		}

		/*
				if it is in an active or multi-statement transaction, we check the type of the statement.
				Then we decide that if we can execute the statement.

			If we check the active transaction, it will generate the case below.
			case:
			set autocommit = 0;  <- no active transaction
			                     <- no active transaction
			drop table test1;    <- no active transaction, no error
			                     <- has active transaction
			drop table test1;    <- has active transaction, error
			                     <- has active transaction
		*/
		if backSes.GetTxnHandler().InActiveTxn() {
			admissionCtx := execCtx.reqCtx
			if input.procedureStatement && input.useParserSQLMode && IsPrepareStatement(stmt) {
				admissionCtx = context.WithValue(admissionCtx, preparedSQLModeKey{}, input.parserSQLMode)
			}
			err = canExecuteStatementInUncommittedTransaction(admissionCtx, backSes, stmt)
			if err != nil {
				return err
			}
		}
		execCtx.txnOpt.Close()
		execCtx.stmt = stmt
		execCtx.isLastStmt = i >= len(cws)-1
		execCtx.tenant = tenant
		execCtx.userName = userNameOnly
		execCtx.sqlOfStmt = sqlRecord[i]
		execCtx.cw = cw
		execCtx.proc = proc
		execCtx.ses = backSes
		execCtx.cws = cws
		effectiveStmt, prepared, resolveErr := resolveTxnStatement(execCtx.reqCtx, backSes, stmt)
		if resolveErr != nil {
			return resolveErr
		}
		// Background EXECUTE bypasses the protocol's statement remap.
		// Reset it for each statement, including those following EXECUTE.
		execCtx.remapDb = nil
		execCtx.effectiveTxnDefaultDatabase = ""
		if prepared != nil {
			execCtx.remapDb = prepared.remapDb
			execCtx.effectiveTxnDefaultDatabase = prepared.defaultDatabase
		}
		if err = checkFrontendIndexTargetWithCatalog(execCtx, effectiveStmt); err != nil {
			return err
		}
		err = executeStmtWithTxn(backSes, statsArr, execCtx)
		if err != nil {
			return err
		}
		if input.procedureStatement {
			publishProcedureInsertID(backSes, execCtx)
		}
		publishProcedureSequenceState(execCtx.reqCtx, backSes, stmt, proc)
		if _, ok := stmt.(*tree.CallStmt); ok {
			if err = appendNestedCallResults(execCtx.reqCtx, backSes, execCtx.results); err != nil {
				return err
			}
		}
		backSes.lastAffectedRows = affectedRowsForStatement(execCtx)
	} // end of for

	return nil
}

func procedureBodyContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	inProcedure, _ := ctx.Value(defines.InSp{}).(bool)
	return inProcedure
}

func initProcedureSequenceState(ctx context.Context, backSes *backSession, proc *process.Process) {
	if !procedureBodyContext(ctx) {
		return
	}
	proc.InitSeq()
	if owner := upstreamUserSession(backSes); owner != nil {
		owner.CopySeqToProc(proc)
	}
}

func publishProcedureSequenceState(ctx context.Context, backSes *backSession, stmt tree.Statement, proc *process.Process) {
	if !procedureBodyContext(ctx) {
		return
	}
	// A nested CALL publishes its body statements through their own processes.
	// The outer process still holds the pre-CALL value and must not overwrite it.
	if _, ok := stmt.(*tree.CallStmt); ok {
		return
	}
	publishSequenceStateToSession(upstreamUserSession(backSes), proc)
}

func publishSequenceStateToSession(owner *Session, proc *process.Process) {
	if owner == nil || proc == nil {
		return
	}
	info := proc.GetSessionInfo()
	if len(info.SeqDeleteKeys) != 0 {
		owner.DeleteSeqValues(proc)
	}
	if len(info.SeqAddValues) != 0 {
		owner.AddSeqValues(proc)
	}
	owner.SetSeqLastValue(proc)
}

func refreshBackgroundStatementScopedSessionInfo(backSes *backSession, input *UserInput, proc *process.Process) {
	nativeMode := backSes.currentMatrixOneNativeMode()
	if input != nil && input.useParserSQLMode {
		nativeMode = mysql.HasMatrixOneNativeSQLMode(input.parserSQLMode)
	}
	if proc != nil && proc.Base != nil {
		if mode, ok := preparedSQLMode(proc.GetTopContext()); ok {
			// Background work started by a prepared statement inherits its
			// request mode, including an explicitly empty mode.
			proc.GetSessionInfo().SqlMode = mode
			nativeMode = mysql.HasMatrixOneNativeSQLMode(mode)
		}
	}
	backSes.effectiveMatrixOneNativeMode = nativeMode
	backSes.hasEffectiveMatrixOneNativeMode = true
	refreshStatementScopedSessionInfoWithNativeMode(nativeMode, proc)
	var limit int
	var ok bool
	if proc != nil && proc.Base != nil {
		limit, ok = process.WarningRetentionLimitFromContext(proc.GetTopContext())
	}
	if !ok {
		limit, ok = resolveSessionWarningRetentionLimit(backSes)
	}
	if ok && proc != nil && proc.Base != nil {
		proc.Base.SessionInfo.MaxErrorCount = limit
		proc.Base.SessionInfo.MaxErrorCountSet = true
	}
}

func appendNestedCallResults(ctx context.Context, backSes *backSession, results []ExecResult) error {
	for _, result := range results {
		mrs, ok := result.(*MysqlResultSet)
		if !ok {
			return moerr.NewInternalError(ctx, "nested CALL returned an unsupported result type")
		}
		backSes.allResultSet = append(backSes.allResultSet, mrs)
	}
	return nil
}

func affectedRowsForStatement(execCtx *ExecCtx) int64 {
	switch execCtx.stmt.StmtKind().OutputType() {
	case tree.OUTPUT_RESULT_ROW:
		return -1
	case tree.OUTPUT_STATUS:
		if execCtx.runResult != nil {
			return int64(execCtx.runResult.AffectRows)
		}
	case tree.OUTPUT_UNDEFINED:
		if _, ok := execCtx.stmt.(*tree.CallStmt); ok && execCtx.runResult != nil {
			return int64(execCtx.runResult.AffectRows)
		}
	}
	return 0
}

// bindBackExecSession preserves the caller's session scope for SQL executed by
// a frontend background executor. The back session forwards temporary-table
// aliases to its upstream session, while the upstream ID keeps physical table
// names visible to the temporary-table GC as belonging to the active client.
func bindBackExecSession(proc *process.Process, backSes *backSession, ctx context.Context) {
	proc.WarningSink = process.WarningSinkFromContext(ctx)
	if backSes.upstream == nil {
		return
	}
	proc.Session = backSes
	proc.Base.SessionInfo.SessionId = backSes.upstream.GetSessId()
}

// bindPublicationScopeSelect is the metadata binding of one published view:
// the statement reaches here only with the defines.PublicationViewBinding
// marker, which keeps its identifiers at source case through the parser that
// supplies the executed statement. Binding is all it does - plan2.BuildPlan
// runs the persisted-view binder (relations, columns and functions bind
// recursively against the caller's transaction and source account), the
// marker stops the build at the metadata boundary before the optimizer's
// rewrite pipeline, and the binder's eager-evaluation sites (the fold switch,
// LIMIT/OFFSET folding and window frame-bound evaluation) honor the same
// marker, so no expression of the validated definition is ever evaluated and
// no function of it is ever executed; no pipeline is built at all. A binding
// failure is the complete answer the caller needs: it is exactly the error a
// subscriber's first query hits.
//
// The build runs through the shared planning initializer buildPlanWithStats,
// exactly like every compiled statement on this session: the initializer
// stamps the request account on the session before the build starts, so a
// probe executed after a system-account catalog read on the same background
// executor (publicationSystemRelationAvailable attaches the system account to
// its own compile, which stamps the shared session with that account) still
// binds inside the publication's source account - the mo_columns identity
// read of the LIMIT 0 shortcut is keyed on the stamped account. The
// initializer also owns the planContext flavors (tracing, warnings), so the
// marker survives into the compiler context it installs.
//
// The binding runs with the publication database as the compiling session's
// current database - the creation-time context of the stored definition, and
// what the publisher's own qualified read of the view uses - restored before
// the statement finishes: function resolution by name and argument types
// happens against that database, exactly like at view creation, so the veto
// fires for the calls the real binder sends to this publication database's
// user-defined functions.
func bindPublicationScopeSelect(execCtx *ExecCtx) error {
	sel := execCtx.stmt.(*tree.Select)
	tcc := execCtx.ses.GetTxnCompileCtx()
	bind := func() (*plan2.Plan, error) {
		return plan2.BuildPlan(tcc, sel, false, nil)
	}
	database := publicationProbeDatabase(sel)
	if database == "" {
		_, err := buildPlanWithStats(execCtx.reqCtx, execCtx.ses, tcc, bind)
		return err
	}
	previous := tcc.GetDatabase()
	tcc.SetDatabase(database)
	defer func() { tcc.SetDatabase(previous) }()
	_, err := buildPlanWithStats(execCtx.reqCtx, execCtx.ses, tcc, bind)
	return err
}

// publicationProbeDatabase extracts the schema of the probe's first
// qualified table, the publication database of the validated view. The empty
// string keeps whatever database the compiling session already has.
func publicationProbeDatabase(sel *tree.Select) string {
	clause, ok := sel.Select.(*tree.SelectClause)
	if !ok || len(clause.From.Tables) == 0 {
		return ""
	}
	// The parser wraps every FROM element in an implicit join expression and
	// every table in an aliasable one.
	for table := clause.From.Tables[0]; ; {
		switch typed := table.(type) {
		case *tree.TableName:
			return string(typed.SchemaName)
		case *tree.AliasedTableExpr:
			table = typed.Expr
		case *tree.JoinTableExpr:
			if typed.Right != nil {
				return ""
			}
			table = typed.Left
		default:
			return ""
		}
	}
}

// isPublicationViewBindingProbe reports whether the marked statement is the
// binding probe itself: a top-level SELECT with literal LIMIT 0. Only the
// probe takes the bind-only route. The marker also rides the compiler
// context into catalog readers the planner nests during binding - the
// mo_columns identity read of the LIMIT 0 shortcut first - and those
// readers must still compile and run: intercepting them would return no
// rows and the probe would report the bound relation as missing. The
// literal LIMIT 0 shape is produced only by publicationViewBindingSQL across
// the frontend.
func isPublicationViewBindingProbe(stmt tree.Statement) bool {
	sel, ok := stmt.(*tree.Select)
	if !ok || sel.Limit == nil || sel.Limit.Count == nil {
		return false
	}
	count, ok := sel.Limit.Count.(*tree.NumVal)
	return ok && count.String() == "0"
}

func executeStmtInBack(backSes *backSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
) (err error) {
	execCtx.ses.EnterFPrint(FPExecStmtInBack)
	defer execCtx.ses.ExitFPrint(FPExecStmtInBack)
	if _, ok := execCtx.stmt.(*tree.Execute); ok {
		// Compile replaces EXECUTE with its body. Release the outer bindings
		// only after all of that body's derived expressions have returned.
		defer clearExecuteParams(execCtx.proc, execCtx.cw)
	}
	var cmpBegin time.Time
	var ret interface{}

	switch execCtx.stmt.StmtKind().ExecLocation() {
	case tree.EXEC_IN_FRONTEND:
		return execInFrontendInBack(backSes, execCtx)
	case tree.EXEC_IN_ENGINE:
	}

	switch st := execCtx.stmt.(type) {
	case *tree.CreateDatabase:
		err = inputNameIsInvalid(execCtx.reqCtx, string(st.Name))
		if err != nil {
			return
		}
		if st.SubscriptionOption != nil && backSes.tenant != nil && !backSes.tenant.IsAdminRole() {
			err = moerr.NewInternalError(execCtx.reqCtx, "only admin can create subscription")
			return
		}
		st.Sql = execCtx.sqlOfStmt
	case *tree.DropDatabase:
		err = inputNameIsInvalid(execCtx.reqCtx, string(st.Name))
		if err != nil {
			return
		}
	}

	cmpBegin = time.Now()

	execCtx.ses.EnterFPrint(FPExecStmtInBackBeforeCompile)
	defer execCtx.ses.ExitFPrint(FPExecStmtInBackBeforeCompile)

	err = disttae.CheckTxnIsValid(execCtx.ses.GetTxnHandler().GetTxn())
	if err != nil {
		return err
	}

	if defines.IsPublicationViewBinding(execCtx.reqCtx) {
		if isPublicationViewBindingProbe(execCtx.stmt) {
			return bindPublicationScopeSelect(execCtx)
		}
	}

	if ret, err = execCtx.cw.Compile(execCtx, backSes.GetOutputCallback(execCtx)); err != nil {
		return
	}

	defer func() {
		if c, ok := ret.(*compile.Compile); ok {
			if txnCw, ok := execCtx.cw.(*TxnComputationWrapper); ok {
				txnCw.completeCompileExecution(c, err)
			}
			// Preserve the historical BackgroundExec projection for engine-backed
			// execution. This is return-only data; the authoritative statement
			// resource root is sealed independently and must not ingest it again.
			if statsArr != nil {
				statsByte := execCtx.cw.StatsCompositeSubStmtResource(execCtx.reqCtx)
				statsArr.Reset()
				statsArr.Add(&statsByte)
			}
			c.Release()
		}
	}()

	// cw.Compile may rewrite the stmt in the EXECUTE statement, we fetch the latest version
	//need to check again.
	execCtx.stmt = execCtx.cw.GetAst()
	switch execCtx.stmt.StmtKind().ExecLocation() {
	case tree.EXEC_IN_FRONTEND:
		return execInFrontendInBack(backSes, execCtx)
	case tree.EXEC_IN_ENGINE:

	}

	execCtx.runner = ret.(ComputationRunner)

	// only log if build time is longer than 1s
	if time.Since(cmpBegin) > time.Second {
		backSes.Infof(execCtx.reqCtx, "time of Exec.Build : %s", time.Since(cmpBegin).String())
	}

	StmtKind := execCtx.stmt.StmtKind().OutputType()
	switch StmtKind {
	case tree.OUTPUT_RESULT_ROW:
		err = executeResultRowStmtInBack(backSes, execCtx)
		if err != nil {
			return err
		}
	case tree.OUTPUT_STATUS:
		err = executeStatusStmtInBack(backSes, execCtx)
		if err != nil {
			return err
		}
	case tree.OUTPUT_UNDEFINED:
		if _, ok := execCtx.stmt.(*tree.Execute); !ok {
			return moerr.NewInternalErrorf(execCtx.reqCtx, "need set result type for %s", execCtx.sqlOfStmt)
		}
	}

	return
}

var GetComputationWrapperInBack = func(execCtx *ExecCtx, db string, input *UserInput, user string, eng engine.Engine, proc *process.Process, ses FeSession) ([]ComputationWrapper, error) {
	var cw []ComputationWrapper = nil

	var stmts []tree.Statement = nil
	var cmdFieldStmt *InternalCmdFieldList
	var cmdGetSnapshotTsStmt *InternalCmdGetSnapshotTs
	var cmdGetDatabasesStmt *InternalCmdGetDatabases
	var cmdGetMoIndexesStmt *InternalCmdGetMoIndexes
	var cmdGetDdlStmt *InternalCmdGetDdl
	var cmdGetObjectStmt *InternalCmdGetObject
	var cmdObjectListStmt *InternalCmdObjectList
	var err error
	// if the input is an option ast, we should use it directly
	if input.getStmt() != nil {
		stmts = append(stmts, input.getStmt())
	} else if isCmdFieldListSql(input.getSql()) {
		cmdFieldStmt, err = parseCmdFieldList(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdFieldStmt)
	} else if isCmdGetSnapshotTsSql(input.getSql()) {
		cmdGetSnapshotTsStmt, err = parseCmdGetSnapshotTs(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetSnapshotTsStmt)
	} else if isCmdGetDatabasesSql(input.getSql()) {
		cmdGetDatabasesStmt, err = parseCmdGetDatabases(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetDatabasesStmt)
	} else if isCmdGetMoIndexesSql(input.getSql()) {
		cmdGetMoIndexesStmt, err = parseCmdGetMoIndexes(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetMoIndexesStmt)
	} else if isCmdGetDdlSql(input.getSql()) {
		cmdGetDdlStmt, err = parseCmdGetDdl(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetDdlStmt)
	} else if isCmdGetObjectSql(input.getSql()) {
		cmdGetObjectStmt, err = parseCmdGetObject(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetObjectStmt)
	} else if isCmdObjectListSql(input.getSql()) {
		cmdObjectListStmt, err = parseCmdObjectList(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdObjectListStmt)
	} else if isCmdCheckSnapshotFlushedSql(input.getSql()) {
		cmdCheckSnapshotFlushedStmt, err := parseCmdCheckSnapshotFlushed(execCtx.reqCtx, input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdCheckSnapshotFlushedStmt)
	} else {
		// See parseSql: a marked probe's wrapper statement keeps identifier
		// source case; every other statement uses the session's case mode.
		lowerCaseTableNames := parserLowerCaseTableNames(ses)
		if defines.IsPublicationViewBinding(execCtx.reqCtx) {
			lowerCaseTableNames = 0
		}
		if input.useParserSQLMode {
			// This parse produces the executed AST; preliminary classification
			// in back.exec is not sufficient to preserve restored identifiers.
			lowerCaseTableNames, err = plan2.RestoredViewLowerCaseTableNames(execCtx.reqCtx, input.getSql(), lowerCaseTableNames)
			if err != nil {
				return nil, err
			}
			stmts, err = parsers.ParseWithSQLMode(
				execCtx.reqCtx,
				dialect.MYSQL,
				input.getSql(),
				lowerCaseTableNames,
				input.parserSQLMode,
			)
		} else {
			stmts, err = parseSql(execCtx, ses.GetMySQLParser())
		}
		if err != nil {
			return nil, err
		}
	}

	for _, stmt := range stmts {
		wrapper := InitTxnComputationWrapper(ses, stmt, proc)
		wrapper.stmtBorrowed = input.getStmt() != nil
		cw = append(cw, wrapper)
	}
	return cw, nil
}

var NewBackgroundExec = func(
	reqCtx context.Context,
	upstream FeSession,
	opts ...*BackgroundExecOption,
) BackgroundExec {
	// XXXSP
	var txnOp TxnOperator
	//
	// We do not compute and pass in txnOp, but when InitBackExec sees nil, it will pass to its upsteam.
	// txnOp = upstream.GetTxnHandler().GetTxn()
	//
	return upstream.InitBackExec(txnOp, "", backSesOutputCallback, opts...)
}

func backSesOutputCallback(handle FeSession, execCtx *ExecCtx, dataSet *batch.Batch, _ *perfcounter.CounterSet) error {
	if handle == nil || dataSet == nil {
		return nil
	}
	if execCtx != nil && isPerformStatement(execCtx.stmt) {
		return nil
	}

	return fakeDataSetFetcher2(handle, execCtx, dataSet, nil)
}

var NewShareTxnBackgroundExec = func(ctx context.Context, ses FeSession, rawBatch bool) BackgroundExec {
	return ses.GetShareTxnBackgroundExec(ctx, rawBatch)
}

// ExeSqlInBgSes for mock stub
var ExeSqlInBgSes = func(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
	return executeSQLInBackgroundSession(reqCtx, bh, sql)
}

// executeSQLInBackgroundSession executes the sql in an independent session and transaction.
// It sends nothing to the client.
func executeSQLInBackgroundSession(reqCtx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
	bh.ClearExecResultSet()
	err := bh.Exec(reqCtx, sql)
	if err != nil {
		return nil, err
	}

	return getResultSet(reqCtx, bh)
}

// executeStmtInSameSession evaluates a scalar SELECT derived from SET or DO.
func executeStmtInSameSession(
	state *feSessionImpl,
	execCtx *ExecCtx,
	input *UserInput,
	resper Responser,
	output outputCallBackFunc,
) error {
	ses := execCtx.ses
	ses.EnterFPrint(FPExecStmtInSameSession)
	defer ses.ExitFPrint(FPExecStmtInSameSession)
	switch input.stmt.(type) {
	case *tree.Select, *tree.ParenSelect:
	default:
		return moerr.NewInternalError(execCtx.reqCtx, "executeStmtInSameSession can not run non select statement in the same session")
	}
	defer ses.GetTxnHandler().withDerivedAutocommit()()
	defer state.SetOutputCallback(state.outputCallback)
	state.SetOutputCallback(output)
	previousResponder := state.ReplaceResponser(resper)
	defer state.ReplaceResponser(previousResponder)
	previousDerived := state.ReplaceDerivedStmt(true)
	defer state.ReplaceDerivedStmt(previousDerived)
	// Compilation and cleanup may both clear the derived query's bindings.
	// The outer execution retains ownership until every expression finishes.
	proc := execCtx.proc
	prepareParams := proc.DetachPrepareParams()
	proc.BorrowPrepareParams(prepareParams)
	defer proc.RestorePrepareParams(prepareParams)
	defer proc.Free()
	if client, ok := ses.(*Session); ok {
		return doComQuery(client, execCtx, input)
	}
	// Use CALL's existing workspace statement. A fresh background query would
	// create a new process without the EXECUTE bindings or procedure scope.
	back := ses.(*backSession)
	defer back.SetMysqlResultSet(back.GetMysqlResultSet())
	back.SetMysqlResultSet(&MysqlResultSet{})
	previousResult, previousID := back.rs, proc.Base.SessionInfo.ConnectionID
	defer func() {
		back.rs = previousResult
		proc.Base.SessionInfo.ConnectionID = previousID
	}()
	proc.Base.SessionInfo.ConnectionID = uint64(resper.GetU32(CONNID))
	cw := InitTxnComputationWrapper(back, input.stmt, proc)
	defer cw.Free()
	execCtx.input, execCtx.stmt, execCtx.cw = input, input.stmt, cw
	back.GetTxnCompileCtx().SetExecCtx(execCtx)
	if err := executeStmtWithTxn(back, nil, execCtx); err != nil {
		return err
	}
	// Background result handling has no protocol metadata callback. Preserve
	// the binary domain of assigned expressions just as the client path does.
	return resper.RespPreMeta(execCtx, nil)
}

// scalarExpressionResponder suppresses wire output while retaining the
// connection properties used by SQL functions and the planner.
type scalarExpressionResponder struct {
	NullResp
	live     Responser
	database string
}

func (r *scalarExpressionResponder) GetStr(id PropertyID) string {
	if id == DBNAME {
		return r.database
	}
	return r.live.GetStr(id)
}
func (r *scalarExpressionResponder) GetU32(id PropertyID) uint32 { return r.live.GetU32(id) }
func (r *scalarExpressionResponder) GetU8(id PropertyID) uint8   { return r.live.GetU8(id) }
func (r *scalarExpressionResponder) GetBool(id PropertyID) bool  { return r.live.GetBool(id) }

func discardExpressionResult(FeSession, *ExecCtx, *batch.Batch, *perfcounter.CounterSet) error {
	return nil
}

// fakeDataSetFetcher2 gets the result set from the pipeline and save it in the session.
// It will not send the result to the client.
func fakeDataSetFetcher2(handle FeSession, execCtx *ExecCtx, dataSet *batch.Batch, _ *perfcounter.CounterSet) error {
	if handle == nil || dataSet == nil {
		return nil
	}
	if execCtx != nil && isPerformStatement(execCtx.stmt) {
		return nil
	}

	back := handle.(*backSession)
	err := fillResultSet(execCtx.reqCtx, dataSet, back, back.mrs)
	if err != nil {
		return err
	}
	if err = back.AppendResultBatch(dataSet); err != nil {
		return err
	}
	back.SetMysqlResultSetOfBackgroundTask(back.mrs)
	return nil
}

func fillResultSet(ctx context.Context, dataSet *batch.Batch, ses FeSession, mrs *MysqlResultSet) error {
	n := dataSet.RowCount()
	for j := 0; j < n; j++ { //row index
		row := make([]any, mrs.GetColumnCount())
		err := extractRowFromEveryVector(ctx, ses, dataSet, j, row, false)
		if err != nil {
			return err
		}
		mrs.AddRow(row)
	}
	return nil
}

// batchFetcher2 gets the result batches from the pipeline and save the origin batches in the session.
// It will not send the result to the client.
func batchFetcher2(handle FeSession, execCtx *ExecCtx, dataSet *batch.Batch, _ *perfcounter.CounterSet) error {
	if handle == nil {
		return nil
	}
	if execCtx != nil && isPerformStatement(execCtx.stmt) {
		return nil
	}
	back := handle.(*backSession)
	back.SaveResultSet()
	if dataSet == nil {
		return nil
	}
	return back.AppendResultBatch(dataSet)
}

// batchFetcher gets the result batches from the pipeline and save the origin batches in the session.
// It will not send the result to the client.
func batchFetcher(handle FeSession, execCtx *ExecCtx, dataSet *batch.Batch, _ *perfcounter.CounterSet) error {
	if handle == nil {
		return nil
	}
	if execCtx != nil && isPerformStatement(execCtx.stmt) {
		return nil
	}
	if dataSet == nil {
		return nil
	}
	if back, ok := handle.(*backSession); ok {
		return back.AppendResultBatch(dataSet)
	}
	return handle.(*Session).AppendResultBatch(dataSet)
}

// getResultSet extracts the result set
func getResultSet(ctx context.Context, bh BackgroundExec) ([]ExecResult, error) {
	results := bh.GetExecResultSet()
	rsset := make([]ExecResult, len(results))
	for i, value := range results {
		if er, ok := value.(ExecResult); ok {
			rsset[i] = er
		} else {
			return nil, moerr.NewInternalError(ctx, "it is not the type of result set")
		}
	}
	return rsset, nil
}

type backSession struct {
	feSessionImpl
	parentBackSession                 *backSession
	effectiveMatrixOneNativeMode      bool
	hasEffectiveMatrixOneNativeMode   bool
	forcePessimisticRC                bool
	txnUnlockWait                     time.Duration
	cloneSnapshotUsesBackgroundTxn    bool
	cancelTxnCreateWithRequest        bool
	authorizationSnapshot             *txnclient.SnapshotAdmission
	processHook                       backExecProcessHook
	lineageOwnerLifecycleWritePending bool
	// lastAffectedRows carries the previous statement's ROW_COUNT() value into
	// the next process created by this background executor.
	lastAffectedRows int64
}

func newBackSession(ses FeSession, txnOp TxnOperator, db string, callBack outputCallBackFunc) *backSession {
	service := ses.GetService()
	var connCtx context.Context
	if ses.GetTxnHandler() != nil {
		connCtx = ses.GetTxnHandler().GetConnCtx()
	}
	txnHandler := InitTxnHandler(ses.GetService(), getPu(service).StorageEngine, connCtx, txnOp)
	backSes := &backSession{}
	backSes.initFeSes(ses, txnHandler, db, callBack)
	u, _ := util.FastUuid()
	backSes.uuid = uuid.UUID(u)
	return backSes
}

func (backSes *backSession) initFeSes(
	ses FeSession,
	txnHandler *TxnHandler,
	db string,
	callBack outputCallBackFunc) *backSession {
	backSes.pool = ses.GetMemPool()
	backSes.stmtProfile = process.StmtProfile{}
	backSes.tenant = nil
	backSes.txnHandler = txnHandler
	backSes.txnCompileCtx = InitTxnCompilerContext(db)
	backSes.mrs = nil
	backSes.outputCallback = callBack
	backSes.allResultSet = nil
	backSes.resultBatches = nil
	backSes.derivedStmt = false
	backSes.label = make(map[string]string)
	backSes.timeZone = ses.GetTimeZone()
	backSes.setResponser(defResper)
	backSes.service = ses.GetService()
	if parent, ok := ses.(*backSession); ok {
		backSes.parentBackSession = parent
	}
	return backSes
}

func (backSes *backSession) currentMatrixOneNativeMode() bool {
	if backSes.parentBackSession != nil {
		parent := backSes.parentBackSession
		if parent.hasEffectiveMatrixOneNativeMode {
			return parent.effectiveMatrixOneNativeMode
		}
		return parent.currentMatrixOneNativeMode()
	}
	if backSes.upstream != nil {
		return backSes.upstream.sqlModeHasMatrixOneNative()
	}
	if backSes.hasEffectiveMatrixOneNativeMode {
		return backSes.effectiveMatrixOneNativeMode
	}
	return false
}

func (backSes *backSession) GetWarningRetentionLimit() int {
	if backSes == nil {
		return process.WarningDiagnosticDefaultRetentionLimit
	}
	if backSes.upstream != nil {
		return backSes.upstream.GetWarningRetentionLimit()
	}
	if backSes.parentBackSession != nil {
		return backSes.parentBackSession.GetWarningRetentionLimit()
	}
	return process.WarningDiagnosticDefaultRetentionLimit
}

func (backSes *backSession) InitBackExec(txnOp TxnOperator, db string, callBack outputCallBackFunc, opts ...*BackgroundExecOption) BackgroundExec {
	if txnOp != nil {
		be := &backExec{}
		be.init(backSes, txnOp, db, callBack)
		be.backSes.upstream = backSes.upstream
		if len(opts) > 0 && opts[0] != nil {
			be.internalExecution = opts[0].internalExecution
		}
		return be
	} else if backSes.upstream != nil {
		// XXXSP
		// If we have an upstream, use it.
		return backSes.upstream.InitBackExec(nil, db, callBack, opts...)
	} else {
		panic("backSession does not support non-txn-shared backExec recursively")
	}
}

func (backSes *backSession) getCachedPlan(sql string) *cachedPlan {
	return nil
}

func (backSes *backSession) getCleanupContext() context.Context {
	if txnHandler := backSes.GetTxnHandler(); txnHandler != nil {
		if ctx := txnHandler.GetTxnCtx(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

func (backSes *backSession) Close() {
	if backSes == nil {
		return
	}
	backSes.lineageOwnerLifecycleWritePending = false
	txnHandler := backSes.GetTxnHandler()
	if txnHandler != nil {
		tempExecCtx := ExecCtx{
			reqCtx: backSes.getCleanupContext(),
			ses:    backSes,
			txnOpt: FeTxnOption{byRollback: true},
		}
		defer tempExecCtx.Close()
		err := txnHandler.Rollback(&tempExecCtx)
		if err != nil {
			backSes.Error(tempExecCtx.reqCtx,
				"Failed to rollback txn in back session",
				zap.Error(err))
		}
	}

	//if the txn is not shared outside, we clean feSessionImpl.
	//reset else
	if txnHandler == nil || !txnHandler.IsShareTxn() {
		backSes.feSessionImpl.Close()
	} else {
		backSes.feSessionImpl.Reset()
	}
	backSes.upstream = nil
	backSes.authorizationSnapshot = nil
}

// A read-only authorization transaction contributes no causal user writes.
// Its internal completion must not advance the statement's authorization epoch.
func (backSes *backSession) updateLastCommitTS(ts timestamp.Timestamp) {
	if backSes.authorizationSnapshot == nil {
		backSes.feSessionImpl.updateLastCommitTS(ts)
	}
}

func (backSes *backSession) Clear() {
	if backSes == nil {
		return
	}
	backSes.feSessionImpl.Clear()
}

func (backSes *backSession) GetOutputCallback(execCtx *ExecCtx) func(*batch.Batch, *perfcounter.CounterSet) error {
	return func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
		return backSes.outputCallback(backSes, execCtx, bat, crs)
	}
}

func (backSes *backSession) SetTStmt(stmt *motrace.StatementInfo) {

}
func (backSes *backSession) SendRows() int64 {
	return 0
}

func (backSes *backSession) GetConfig(ctx context.Context, varName, dbName, tblName string) (any, error) {
	return nil, moerr.NewInternalError(ctx, "do not support get config in background exec")
}

func (backSes *backSession) GetTxnInfo() string {
	txnH := backSes.GetTxnHandler()
	if txnH == nil {
		return ""
	}
	txnOp := txnH.GetTxn()
	if txnOp == nil {
		return ""
	}
	meta := txnOp.Txn()
	return meta.DebugString()
}

func (backSes *backSession) GetStmtInfo() *motrace.StatementInfo {
	return nil
}

func (backSes *backSession) getNextProcessId() string {
	/*
		temporary method:
		routineId + sqlCount
	*/
	routineId := backSes.GetResponser().GetU32(CONNID)
	// Optimize: use strconv instead of fmt.Sprintf
	var buf [24]byte
	b := strconv.AppendUint(buf[:0], uint64(routineId), 10)
	b = strconv.AppendUint(b, backSes.GetSqlCount(), 10)
	return string(b)
}

func (backSes *backSession) cleanCache() {
}

func (backSes *backSession) GetUpstream() FeSession {
	return backSes.upstream
}

func (backSes *backSession) getCNLabels() map[string]string {
	return backSes.label
}

func (backSes *backSession) SetData(i [][]interface{}) {

}

func (backSes *backSession) GetIsInternal() bool {
	return false
}

func (backSes *backSession) SetPlan(plan *plan.Plan) {
}

func (backSes *backSession) GetRawBatchBackgroundExec(ctx context.Context) BackgroundExec {
	//TODO implement me
	panic("implement me")
}

func (backSes *backSession) GetConnectionID() uint32 {
	return 0
}

func (backSes *backSession) getQueryId(internal bool) []string {
	return nil
}

func (backSes *backSession) CopySeqToProc(proc *process.Process) {

}

func (backSes *backSession) GetSqlHelper() *SqlHelper {
	return nil
}

func (backSes *backSession) GetProc() *process.Process {
	return nil
}

func (backSes *backSession) GetLastInsertID() uint64 {
	if owner := upstreamUserSession(backSes); owner != nil {
		return owner.GetLastInsertID()
	}
	return 0
}

func (backSes *backSession) SetShowStmtType(statement ShowStatementType) {
}

func (backSes *backSession) RemovePrepareStmt(name string) bool {
	return backSes.upstream != nil && backSes.upstream.RemovePrepareStmt(name)
}

func (backSes *backSession) CountPayload(i int) {

}

func (backSes *backSession) GetPrepareStmt(ctx context.Context, name string) (*PrepareStmt, error) {
	if backSes.upstream == nil {
		return nil, moerr.NewInternalError(ctx, "do not support prepare in background exec without upstream session")
	}
	return backSes.upstream.GetPrepareStmt(ctx, name)
}

func (backSes *backSession) IsBackgroundSession() bool {
	return true
}

func (backSes *backSession) GetCmd() CommandType {
	return COM_QUERY
}

func (backSes *backSession) SetNewResponse(category int, affectedRows uint64, cmd int, d interface{}, isLastStmt bool) *Response {
	return nil
}

func (backSes *backSession) GetSqlOfStmt() string {
	return ""
}

func (backSes *backSession) GetStmtId() uuid.UUID {
	return [16]byte{}
}

// GetTenantName return tenant name according to GetTenantInfo and stmt.
//
// With stmt = nil, should be only called in TxnHandler.NewTxn, TxnHandler.CommitTxn, TxnHandler.RollbackTxn
func (backSes *backSession) GetTenantNameWithStmt(stmt tree.Statement) string {
	tenant := sysAccountName
	if backSes.GetTenantInfo() != nil && (stmt == nil || !IsPrepareStatement(stmt)) {
		tenant = backSes.GetTenantInfo().GetTenant()
	}
	return tenant
}

func (backSes *backSession) GetTenantName() string {
	return backSes.GetTenantNameWithStmt(nil)
}

func (backSes *backSession) GetFromRealUser() bool {
	return backSes.fromRealUser
}

func (backSes *backSession) GetDebugString() string {
	if backSes.upstream != nil {
		return backSes.upstream.GetDebugString()
	}
	return "backSes without upstream"
}

func (backSes *backSession) GetShareTxnBackgroundExec(ctx context.Context, newRawBatch bool) BackgroundExec {
	backSes.EnterFPrint(FPGetShareTxnBackgroundExecInBackSession)
	defer backSes.ExitFPrint(FPGetShareTxnBackgroundExecInBackSession)
	var txnOp TxnOperator
	if backSes.GetTxnHandler() != nil {
		txnOp = backSes.GetTxnHandler().GetTxn()
	}

	be := backSes.InitBackExec(txnOp, "", backSesOutputCallback)
	//the derived statement execute in a shared transaction in background session
	be.(*backExec).backSes.ReplaceDerivedStmt(true)
	return be
}

func (backSes *backSession) GetUserDefinedVar(name string) (*UserDefinedVar, error) {
	if backSes.upstream == nil {
		return nil, moerr.NewInternalError(context.Background(), "do not support user defined var in background exec")
	}
	return backSes.upstream.GetUserDefinedVar(name)
}

func (backSes *backSession) SetUserDefinedVar(name string, value interface{}, sql string) error {
	if backSes.upstream == nil {
		return moerr.NewInternalError(context.Background(), "do not support set user defined var in background exec")
	}
	return backSes.upstream.SetUserDefinedVar(name, value, sql)
}

// SQL expressions in CALL read system variables through the owning connection.
func (backSes *backSession) resolveSystemVariable(ctx context.Context, name string, global bool) (interface{}, error) {
	if ctx.Value(defines.InSp{}) == true {
		if !global {
			// The procedure can be executing in a different database from the caller.
			if value, handled, err := databaseDefaultSystemVariable(backSes, strings.ToLower(name)); handled {
				return value, err
			}
		}
		if owner := upstreamUserSession(backSes); owner != nil {
			if global {
				return owner.GetGlobalSysVar(name)
			}
			return owner.GetSessionSysVar(name)
		}
	}
	if global {
		return backSes.GetGlobalSysVar(name)
	}
	return backSes.GetSessionSysVar(name)
}

func (backSes *backSession) GetSessionSysVar(name string) (interface{}, error) {
	if value, handled, err := databaseDefaultSystemVariable(backSes, strings.ToLower(name)); handled {
		return value, err
	}
	switch strings.ToLower(name) {
	case "autocommit":
		return true, nil
	case "lower_case_table_names":
		if backSes.GetRestore() && !backSes.GetRestoreFail() {
			return int64(0), nil
		}
		// The variable is instance-global (ScopeGlobal, dynamic), so the
		// upstream session's read is the mode every ordinary session - the
		// validating DDL session now and any subscriber session later - uses
		// to resolve identifier case. Background executors that re-bind
		// stored definitions (publication binding probes among them) parse
		// and compile inside this session, and must resolve identifier case
		// the way the owning session resolves it; guessing mode 1 here would
		// certify a different relation than the session - and every
		// subscriber - resolves on an instance running with mode 0. A
		// background session without an upstream keeps the registered
		// default.
		if backSes.upstream != nil {
			return backSes.upstream.GetSessionSysVar(name)
		}
		if backSes.parentBackSession != nil {
			return backSes.parentBackSession.GetSessionSysVar(name)
		}
		return int64(1), nil
	case "sql_mode":
		return "", nil
	case "max_error_count":
		if backSes.upstream != nil {
			return backSes.upstream.GetSessionSysVar(name)
		}
		if backSes.parentBackSession != nil {
			return backSes.parentBackSession.GetSessionSysVar(name)
		}
		return int64(process.WarningDiagnosticDefaultRetentionLimit), nil
	case "experimental_hnsw_index", "mo_pk_check_by_cn", "max_dop":
		// Procedure statements run through frontend back sessions and must
		// see the owning connection's current planning settings. The CPU limit
		// of a statement also applies to the statements that it runs.
		if backSes.upstream != nil {
			return backSes.upstream.GetSessionSysVar(name)
		}
		if backSes.parentBackSession != nil {
			return backSes.parentBackSession.GetSessionSysVar(name)
		}
		return nil, nil
	case "max_sp_recursion_depth":
		if backSes.upstream != nil {
			return backSes.upstream.GetSessionSysVar(name)
		}
		if backSes.parentBackSession != nil {
			return backSes.parentBackSession.GetSessionSysVar(name)
		}
		return gSysVarsDefs["max_sp_recursion_depth"].Default, nil
	case "foreign_key_checks", "mo_table_stats.force_update", "mo_table_stats.use_old_impl", "mo_table_stats.reset_update_time":
		return backSes.upstream.GetSessionSysVar(name)
	}
	return nil, nil
}

func (backSes *backSession) GetBackgroundExec(ctx context.Context, opts ...*BackgroundExecOption) BackgroundExec {
	backSes.EnterFPrint(FPGetBackgroundExecInBackSession)
	defer backSes.ExitFPrint(FPGetBackgroundExecInBackSession)
	return NewBackgroundExec(ctx, backSes, opts...)
}

func (backSes *backSession) GetStorage() engine.Engine {
	return getPu(backSes.GetService()).StorageEngine
}

func (backSes *backSession) GetStatsCache() *plan2.StatsCache {
	return nil
}

func (backSes *backSession) GetSessId() uuid.UUID {
	return uuid.UUID(backSes.GetUUID())
}

func (backSes *backSession) GetLogLevel() zapcore.Level {
	if backSes.upstream == nil {
		config := logutil.GetDefaultConfig()
		return config.GetLevel().Level()
	}
	return backSes.upstream.GetLogLevel()
}

func (backSes *backSession) GetLogger() SessionLogger {
	return backSes
}

func (backSes *backSession) getMOLogger() *log.MOLogger {
	if backSes.upstream == nil || backSes.upstream.logger == nil {
		return getLogger(backSes.GetService())
	} else {
		return backSes.upstream.logger
	}
}

func (backSes *backSession) log(ctx context.Context, level zapcore.Level, msg string, fields ...zap.Field) {
	logger := backSes.getMOLogger()
	if logger.Enabled(level) {
		fields = append(fields, zap.String("session_info", backSes.GetDebugString()), zap.Bool("background", true))
		fields = appendSessionField(fields, backSes)
		fields = appendTraceField(fields, ctx)
		logger.Log(msg, log.DefaultLogOptions().WithLevel(level).AddCallerSkip(2), fields...)
	}
}

func (backSes *backSession) logf(ctx context.Context, level zapcore.Level, msg string, args ...any) {
	logger := backSes.getMOLogger()
	if logger.Enabled(level) {
		fields := make([]zap.Field, 0, 5)
		fields = append(fields, zap.String("session_info", backSes.GetDebugString()), zap.Bool("background", true))
		fields = appendSessionField(fields, backSes)
		fields = appendTraceField(fields, ctx)
		logger.Log(fmt.Sprintf(msg, args...), log.DefaultLogOptions().WithLevel(level).AddCallerSkip(2), fields...)
	}
}

func (backSes *backSession) Info(ctx context.Context, msg string, fields ...zap.Field) {
	backSes.log(ctx, zap.InfoLevel, msg, fields...)
}

func (backSes *backSession) Error(ctx context.Context, msg string, fields ...zap.Field) {
	backSes.log(ctx, zap.ErrorLevel, msg, fields...)
}

func (backSes *backSession) Warn(ctx context.Context, msg string, fields ...zap.Field) {
	backSes.log(ctx, zap.WarnLevel, msg, fields...)
}

func (backSes *backSession) Fatal(ctx context.Context, msg string, fields ...zap.Field) {
	backSes.log(ctx, zap.FatalLevel, msg, fields...)
}

func (backSes *backSession) Debug(ctx context.Context, msg string, fields ...zap.Field) {
	backSes.log(ctx, zap.DebugLevel, msg, fields...)
}

func (backSes *backSession) LogDebug() bool {
	return backSes.getMOLogger().Enabled(zap.DebugLevel)
}

func (backSes *backSession) Infof(ctx context.Context, msg string, args ...any) {
	backSes.logf(ctx, zap.InfoLevel, msg, args...)
}

func (backSes *backSession) Errorf(ctx context.Context, msg string, args ...any) {
	backSes.logf(ctx, zap.ErrorLevel, msg, args...)
}

func (backSes *backSession) Warnf(ctx context.Context, msg string, args ...any) {
	backSes.logf(ctx, zap.WarnLevel, msg, args...)
}

func (backSes *backSession) Fatalf(ctx context.Context, msg string, args ...any) {
	backSes.logf(ctx, zap.FatalLevel, msg, args...)
}

func (backSes *backSession) Debugf(ctx context.Context, msg string, args ...any) {
	backSes.logf(ctx, zap.DebugLevel, msg, args...)
}

func (backSes *backSession) SetRestore(b bool) {
	backSes.isRestore = b
}

func (backSes *backSession) GetRestore() bool {
	return backSes.isRestore
}

func (backSes *backSession) SetRestoreFail(b bool) {
	backSes.isRestoreFail = b
}

func (backSes *backSession) GetRestoreFail() bool {
	return backSes.isRestoreFail
}

type SqlHelper struct {
	ses *Session
}

func (sh *SqlHelper) GetCompilerContext() any {
	return sh.ses.txnCompileCtx
}

func (sh *SqlHelper) GetSubscriptionMeta(dbName string) (*plan.SubscriptionMeta, error) {
	return sh.ses.txnCompileCtx.GetSubscriptionMeta(dbName, nil)
}

func (sh *SqlHelper) execSql(
	ctx context.Context,
	sql string,
) (ret [][]interface{}, err error) {
	var erArray []ExecResult

	/*
		if we run the transaction statement (BEGIN, ect) here , it creates an independent transaction.
		if we do not run the transaction statement (BEGIN, ect) here, it runs the sql in the share transaction
		and committed outside this function.
		!!!NOTE: wen can not execute the transaction statement(BEGIN,COMMIT,ROLLBACK,START TRANSACTION ect) here.
	*/
	bh := sh.ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if len(erArray) == 0 {
		return nil, nil
	}

	return erArray[0].(*MysqlResultSet).Data, nil
}

// Made for sequence func. nextval, setval.
func (sh *SqlHelper) ExecSql(sql string) (ret [][]interface{}, err error) {
	ctx := sh.ses.txnCompileCtx.execCtx.reqCtx
	return sh.execSql(ctx, sql)
}

func (sh *SqlHelper) ExecSqlWithCtx(ctx context.Context, sql string) ([][]interface{}, error) {
	return sh.execSql(ctx, sql)
}

func (backSes *backSession) GetTempTable(dbName, alias string) (string, bool) {
	if backSes == nil || backSes.upstream == nil {
		return "", false
	}
	return backSes.upstream.GetTempTable(dbName, alias)
}

// Forgetting confirmed-dead ownership is irreversible, including in a failed
// stored-procedure statement. Do not journal it as a normal temporary DROP.
func (backSes *backSession) ForgetMissingTemporaryTable(dbName, alias, physical string) {
	if backSes == nil {
		return
	}
	if owner := upstreamUserSession(backSes); owner != nil {
		owner.ForgetMissingTemporaryTable(dbName, alias, physical)
	}
}

var _ process.MissingTemporaryTableForgetter = (*backSession)(nil)

// OwnsTemporaryTable forwards physical ownership checks to the interactive
// session. Background executors resolve the same temporary index relations as
// their caller, so the shared temporary-table access gate must see the caller's
// ownership map rather than treating the executor wrapper as a foreign session.
func (backSes *backSession) OwnsTemporaryTable(dbName, physical string) bool {
	if backSes == nil {
		return false
	}
	owner := upstreamUserSession(backSes)
	return owner != nil && owner.OwnsTemporaryTable(dbName, physical)
}

func (backSes *backSession) AddTempTable(dbName, alias, realName string) {
	if backSes == nil {
		return
	}
	if owner := upstreamUserSession(backSes); owner != nil {
		txnKey, stmtKey := tempTableMutationKeys(backSes)
		owner.addTempTable(dbName, alias, realName, txnKey, stmtKey)
	}
}

func (backSes *backSession) AddTempIndexTable(dbName, alias, realName string) {
	if backSes == nil {
		return
	}
	if owner := upstreamUserSession(backSes); owner != nil {
		txnKey, stmtKey := tempTableMutationKeys(backSes)
		owner.addTempIndexTable(dbName, alias, realName, txnKey, stmtKey)
	}
}

func (backSes *backSession) RemoveTempTableByRealName(realName string) {
	if backSes == nil {
		return
	}
	if owner := upstreamUserSession(backSes); owner != nil {
		txnKey, stmtKey := tempTableMutationKeys(backSes)
		owner.removeTempTableByRealName(realName, txnKey, stmtKey)
	}
}

func (backSes *backSession) RemoveTempTable(dbName, alias string) {
	if backSes == nil {
		return
	}
	if owner := upstreamUserSession(backSes); owner != nil {
		txnKey, stmtKey := tempTableMutationKeys(backSes)
		owner.removeTempTable(dbName, alias, txnKey, stmtKey)
	}
}

func (backSes *backSession) RemoveTempTablesByDatabase(dbName string) {
	if backSes == nil {
		return
	}
	if owner := upstreamUserSession(backSes); owner != nil {
		txnKey, stmtKey := tempTableMutationKeys(backSes)
		owner.removeTempTablesByDatabase(dbName, txnKey, stmtKey)
	}
}

func (backSes *backSession) GetSqlModeNoAutoValueOnZero() (bool, bool) {
	if backSes == nil || backSes.upstream == nil {
		return false, false
	}
	if tcc := backSes.txnCompileCtx; tcc != nil && tcc.execCtx != nil {
		if mode, ok := preparedSQLMode(tcc.execCtx.reqCtx); ok {
			return parseNoAutoValueOnZero(mode)
		}
	}
	return backSes.upstream.sessionSQLModeNoAutoValueOnZero()
}

// AppendWarningDiagnostic forwards expression warnings produced by a
// background/stored-procedure process to the client session that owns it.
func (backSes *backSession) AppendWarningDiagnostic(code uint16, msg string) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.AppendWarningDiagnostic(code, msg)
}

func (backSes *backSession) AppendNoteDiagnostic(code uint16, msg string) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.AppendNoteDiagnostic(code, msg)
}

func (backSes *backSession) AppendWarningCount(total uint64) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.AppendWarningCount(total)
}

func (backSes *backSession) AppendWarningBatch(total uint64, codes []uint16, messages []string) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.AppendWarningBatch(total, codes, messages)
}
