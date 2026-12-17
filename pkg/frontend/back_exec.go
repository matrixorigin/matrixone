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
	"maps"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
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
}

// A decorator can implement UnwrapBackgroundExec to expose the session state
// of the executor that actually runs its statements. Callers still execute
// statements on the outer BackgroundExec.
func unwrapBackgroundExec(bh BackgroundExec) BackgroundExec {
	for {
		wrapper, ok := bh.(interface{ UnwrapBackgroundExec() BackgroundExec })
		if !ok {
			return bh
		}
		bh = wrapper.UnwrapBackgroundExec()
	}
}

type backExecProcessHook func(context.Context, *process.Process) error

type backgroundExecAffectedRows interface {
	GetLastAffectedRows() int64
}

type backgroundExecRowCount interface {
	backgroundExecAffectedRows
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

func (back *backExec) GetTxnOperator() TxnOperator {
	return back.backSes.GetTxnHandler().GetTxn()
}

func (back *backExec) Service() string {
	return back.backSes.GetService()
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

var restoreSqlRegx = regexp.MustCompile("MO_TS.*=")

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
	if back.backSes.procedure != nil {
		return back.exec(ctx, sql, back.backSes.procedure.sqlMode, true, nil)
	}
	return back.exec(ctx, sql, "", false, nil)
}

func (back *backExec) execWithProcessHook(ctx context.Context, sql string, hook backExecProcessHook) error {
	if back == nil || back.backSes == nil {
		return moerr.NewInternalError(ctx, "background executor is closed")
	}
	previous := back.backSes.processHook
	back.backSes.processHook = hook
	defer func() { back.backSes.processHook = previous }()
	return back.exec(ctx, sql, "", false, nil)
}

// ExecWithSQLMode executes sql using sqlMode to parse it. The original SQL text
// is retained so DDL which persists its source text, such as CREATE VIEW, is
// not rewritten during execution.
func (back *backExec) ExecWithSQLMode(ctx context.Context, sql string, sqlMode string) (retErr error) {
	return back.exec(ctx, sql, sqlMode, true, nil)
}

func (back *backExec) exec(ctx context.Context, sql string, sqlMode string, useSQLMode bool, statement tree.Statement) (retErr error) {
	if ctx == nil {
		return moerr.NewInternalError(context.Background(), "context is nil")
	}
	back.backSes.EnterFPrint(FPBackExecExec)
	defer back.backSes.ExitFPrint(FPBackExecExec)
	defer func() {
		if retErr != nil {
			back.SetLastAffectedRows(-1)
		}
	}()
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

	var statements []tree.Statement
	if statement != nil {
		statements = []tree.Statement{statement}
	} else if useSQLMode {
		statements, err = parsers.ParseWithSQLMode(ctx, dialect.MYSQL, sql, v.(int64), sqlMode)
	} else {
		statements, err = mysql.Parse(ctx, sql, v.(int64))
	}
	if err != nil {
		return err
	}
	if statement == nil {
		defer func() {
			for _, stmt := range statements {
				stmt.Free()
			}
		}()
	}

	if len(statements) > 1 {
		return moerr.NewInternalErrorf(ctx, "Exec() can run one statement at one time. but get '%d' statements now, sql = %s", len(statements), sql)
	}
	restoreView, _ := ctx.Value(restoreViewCreationKey{}).(*restoreViewCreationSettings)
	if restoreView != nil {
		if len(statements) == 0 {
			return moerr.NewInternalError(ctx, "expected a stored CREATE VIEW statement")
		}
		if _, ok := statements[0].(*tree.CreateView); !ok {
			return moerr.NewInternalError(ctx, "expected a stored CREATE VIEW statement")
		}
		// Move the settings to this statement's input so nested background
		// statements cannot inherit them from the request context.
		ctx = context.WithValue(ctx, restoreViewCreationKey{}, (*restoreViewCreationSettings)(nil))
	}
	// uncomment this to enable backExec export data to CSV file.
	//
	//if st, ok := statements[0].(*tree.Select); ok && st != nil && st.Ep != nil {
	//	back.backSes.ep = &ExportConfig{
	//		userConfig: st.Ep,
	//		service:    back.Service(),
	//	}
	//
	//	back.backSes.ep.init()
	//	back.backSes.ep.DefaultBufSize = getPu(back.backSes.GetService()).SV.ExportDataDefaultFlushSize
	//	initExportFileParam(back.backSes.ep, back.backSes.mrs)
	//	if err = openNewFile(ctx, back.backSes.ep, back.backSes.mrs); err != nil {
	//		return err
	//	}
	//
	//	defer func() {
	//		retErr = errors.Join(retErr, Close(back.backSes.ep))
	//	}()
	//}

	//share txn can not run transaction statement
	if back.backSes.GetTxnHandler().IsShareTxn() {
		for _, stmt := range statements {
			switch stmt.(type) {
			case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction, *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
				return moerr.NewInternalErrorf(ctx, "Exec() can not run transaction statement in share transaction, sql = %s", sql)
			}
		}
	}

	var isRestore bool
	if restoreSqlRegx.MatchString(sql) {
		switch statements[0].(type) {
		case *tree.Insert:
			isRestore = true
		case *tree.CloneTable:
			isRestore = true
		}
	}

	userInput := &UserInput{
		sql:              sql,
		stmt:             statement,
		parserSQLMode:    sqlMode,
		useParserSQLMode: useSQLMode,
		restoreView:      restoreView,
		isRestore:        isRestore,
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

	err = doComQueryInBack(back.backSes, tmpStatsArray, &execCtx, userInput) // statsInfo ,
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
				err = doComQueryInBack(back.backSes, tmpStatsArray, &execCtx, userInput)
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

// ExecStmt borrows statement until it returns; the caller remains its Free owner.
// Formatting is only for diagnostics. Compilation consumes the original AST.
func (back *backExec) ExecStmt(ctx context.Context, statement tree.Statement) error {
	if ctx == nil {
		return moerr.NewInternalError(context.Background(), "context is nil")
	}
	if statement == nil {
		return moerr.NewInvalidInput(ctx, "statement is nil")
	}
	if _, ok := statement.(*tree.CreateTable); ok {
		sql := tree.StringWithOpts(statement, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString())
		return back.exec(ctx, sql, "", false, statement)
	}
	return back.exec(ctx, tree.String(statement, dialect.MYSQL), "", false, statement)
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
	defer proc.Free()
	if input.isPreparedExpression {
		parent := execCtx.proc
		if params := parent.GetPrepareParams(); params != nil {
			binary := make([]bool, params.Length())
			kinds := make([]vector.PrepareParamKind, params.Length())
			for i := range binary {
				binary[i] = parent.GetPrepareParamIsBin(i)
				kinds[i] = parent.GetPrepareParamKind(i)
			}
			proc.SetPrepareParamsWithMeta(params, binary, kinds)
		}
	}
	proc.Base.Id = backSes.getNextProcessId()
	proc.Base.Lim.Size = pu.SV.ProcessLimitationSize
	proc.Base.Lim.SpillSize = pu.SV.ProcessLimitationSpillSize
	proc.Base.Lim.BatchRows = pu.SV.ProcessLimitationBatchRows
	proc.Base.Lim.MaxMsgSize = pu.SV.MaxMessageSize
	proc.Base.Lim.PartitionRows = pu.SV.ProcessLimitationPartitionRows
	proc.Base.SessionInfo = process.SessionInfo{
		User:          backSes.respr.GetStr(USERNAME),
		Host:          pu.SV.Host,
		Database:      backSes.respr.GetStr(DBNAME),
		Version:       makeServerVersion(pu, serverVersion.Load().(string)),
		TimeZone:      expressionTimeZone(backSes, execCtx.setAssignments),
		StorageEngine: pu.StorageEngine,
		Buf:           backSes.buf,
	}
	// Seed the child process before planning. Internal SQL can be generated
	// while the first back-session compile is being built, before
	// Compile.SetQuerySchedulingIntent runs. Keep both parts of the parent
	// snapshot independent of the mutable backSession maps.
	proc.Base.SessionInfo.CNLabels = maps.Clone(backSes.label)
	proc.Base.SessionInfo.QuerySchedulingIntent = querySchedulingIntent(backSes)
	proc.SetAffectedRows(backSes.lastAffectedRows)
	bindBackExecSession(proc, backSes)
	if backSes.procedure != nil || backSes.procedureReadOnly {
		if owner := upstreamUserSession(backSes); owner != nil {
			proc.Base.SessionInfo.SqlHelper = owner.GetSqlHelper()
		}
	}
	proc.SetStmtProfile(&backSes.stmtProfile)
	proc.SetResolveVariableFunc(backSes.txnCompileCtx.ResolveVariable)
	proc.SetResolveVariableIsBinFunc(backSes.txnCompileCtx.ResolveVariableIsBin)
	proc.SetResolveVariablePrepareParamKindFunc(backSes.txnCompileCtx.ResolveVariablePrepareParamKind)
	// backExec.Exec and ExecRestore reject multi-statement SQL before reaching
	// this path, so one snapshot here covers the complete background statement.
	refreshBackgroundStatementScopedSessionInfo(backSes, input, proc)
	// Frontend back-exec — session-bound resolver. backSession is a
	// frontend session without a client connection (NOT a system
	// background task); all callers go through ses.GetBackgroundExec(...)
	// from a frontend *Session. See mysql_cmd_executor.go for the
	// matching note on the mysql client SQL path.
	proc.Base.IsFrontend = true
	//!!!does not init sequence in the background exec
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

	sqlRecord := parsers.HandleSqlForRecord(input.getSql())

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
			err = canExecuteStatementInUncommittedTransaction(execCtx.reqCtx, backSes, stmt)
			if err != nil {
				return err
			}
		}
		installStatementRemap(execCtx, cw)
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
		err = executeStmtWithTxn(backSes, statsArr, execCtx)
		if err != nil {
			return err
		}
		if _, ok := stmt.(*tree.CallStmt); ok {
			if err = appendNestedCallResults(execCtx.reqCtx, backSes, execCtx.results); err != nil {
				return err
			}
		}
		backSes.lastAffectedRows = affectedRowsForStatement(execCtx)
	} // end of for

	return nil
}

func refreshBackgroundStatementScopedSessionInfo(backSes *backSession, input *UserInput, proc *process.Process) {
	nativeMode := backSes.currentMatrixOneNativeMode()
	if input != nil && input.useParserSQLMode && backSes.procedure == nil {
		nativeMode = mysql.HasMatrixOneNativeSQLMode(input.parserSQLMode)
	}
	backSes.effectiveMatrixOneNativeMode = nativeMode
	backSes.hasEffectiveMatrixOneNativeMode = true
	refreshStatementScopedSessionInfoWithNativeMode(nativeMode, proc)
	if proc != nil && proc.Base != nil {
		proc.Base.SessionInfo.CurrentRoleContext = backSes.currentRoleContext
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

// Only the procedure executor inherits user constraints. Background catalog
// work has its own transaction and does not execute the caller's statements.
func (backSes *backSession) inheritProcedureAccess(caller FeSession) {
	if parent, ok := caller.(*backSession); ok {
		backSes.procedureReadOnly = parent.procedureReadOnly
	} else if th := caller.GetTxnHandler(); th != nil {
		_, backSes.procedureReadOnly = th.readOnlyMode()
	}
}

// bindBackExecSession preserves the caller's session scope for SQL executed by
// a frontend background executor. The back session forwards temporary-table
// aliases to its upstream session, while the upstream ID keeps physical table
// names visible to the temporary-table GC as belonging to the active client.
func bindBackExecSession(proc *process.Process, backSes *backSession) {
	if backSes.upstream == nil {
		return
	}
	proc.Session = backSes
	proc.Base.SessionInfo.SessionId = backSes.upstream.GetSessId()
}

func executeStmtInBack(backSes *backSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
) (err error) {
	execCtx.ses.EnterFPrint(FPExecStmtInBack)
	defer execCtx.ses.ExitFPrint(FPExecStmtInBack)
	var cmpBegin time.Time
	var ret interface{}

	if backSes.procedureReadOnly {
		if err = checkReadOnlyStatement(backSes, execCtx, nil, execCtx.stmt); err != nil {
			return err
		}
	}
	if err = checkProcedureProtectedWrites(execCtx.reqCtx, backSes, execCtx.stmt, nil); err != nil {
		return err
	}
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
		// if the droped database is the same as the one in use, database must be reseted to empty.
		if string(st.Name) == backSes.GetDatabaseName() {
			backSes.SetDatabaseName("")
		}
	}

	cmpBegin = time.Now()

	execCtx.ses.EnterFPrint(FPExecStmtInBackBeforeCompile)
	defer execCtx.ses.ExitFPrint(FPExecStmtInBackBeforeCompile)

	err = disttae.CheckTxnIsValid(execCtx.ses.GetTxnHandler().GetTxn())
	if err != nil {
		return err
	}

	if ret, err = execCtx.cw.Compile(execCtx, backSes.GetOutputCallback(execCtx)); err != nil {
		return
	}

	defer func() {
		if c, ok := ret.(*compile.Compile); ok {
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
	if cw, ok := execCtx.cw.(*TxnComputationWrapper); ok {
		if err = checkProcedureProtectedWrites(execCtx.reqCtx, backSes, execCtx.stmt, cw.Plan()); err != nil {
			return err
		}
	}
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
		if input.useParserSQLMode {
			stmts, err = parsers.ParseWithSQLMode(
				execCtx.reqCtx,
				dialect.MYSQL,
				input.getSql(),
				parserLowerCaseTableNames(ses),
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
		wrapper.SetRemapDb(input.remapDb)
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

	// uncomment this to enable backExec export data to CSV file.
	//back := handle.(*backSession)
	//if back.ep != nil {
	//	back.ep.Index.Add(1)
	//	copied, err := dataSet.Dup(execCtx.ses.GetMemPool())
	//	if err != nil {
	//		return err
	//	}
	//
	//	constructByte(execCtx.reqCtx, execCtx.ses, copied, back.ep.Index.Load(), back.ep.ByteChan, back.ep)
	//
	//	if err = exportDataFromBatchToCSVFile(back.ep); err != nil {
	//		execCtx.ses.Error(execCtx.reqCtx,
	//			"Error occurred while exporting to CSV file",
	//			zap.Error(err))
	//		return err
	//	}
	//
	//	return nil
	//}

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

// executeStmtInSameSession evaluates a scalar SELECT derived from SET or DO
// in the outer session and transaction.
func executeStmtInSameSession(
	ctx context.Context,
	ses *Session,
	execCtx *ExecCtx,
	stmt tree.Statement,
	preparedExpression bool,
	output outputCallBackFunc,
) error {
	ses.EnterFPrint(FPExecStmtInSameSession)
	defer ses.ExitFPrint(FPExecStmtInSameSession)
	switch stmt.(type) {
	case *tree.Select, *tree.ParenSelect:
	default:
		return moerr.NewInternalError(ctx, "executeStmtInSameSession can not run non select statement in the same session")
	}

	txn := ses.GetTxnHandler()
	if txn == nil {
		panic("need txn handler 3")
	}
	defer txn.withDerivedAutocommit()()

	// The derived query uses the session process. Both compile release and
	// the cleanup below may clear its bindings.
	proc := ses.GetProc()
	if execCtx.setAssignments != nil {
		info := proc.GetSessionInfo()
		zone, nativeMode := info.TimeZone, info.MatrixOneNativeMode
		defer func() {
			info.TimeZone, info.MatrixOneNativeMode = zone, nativeMode
		}()
	}
	defer proc.BorrowPrepareParams()()
	defer proc.Free()

	prevOutput := ses.outputCallback
	ses.SetOutputCallback(output)
	defer ses.SetOutputCallback(prevOutput)

	prevProto := ses.GetResponser()
	ses.ReplaceResponser(&scalarExpressionResponder{live: prevProto})
	defer ses.ReplaceResponser(prevProto)

	prevDerivedStmt := ses.ReplaceDerivedStmt(true)
	defer ses.ReplaceDerivedStmt(prevDerivedStmt)
	ses.Debug(ctx, "query trace(ExecStmtInSameSession)",
		logutil.ConnectionIdField(ses.GetConnectionID()))
	// The generated SELECT has no SQL text of its own. Restore the outer
	// request even when evaluation fails.
	defer ses.SetSql(ses.GetSql())
	return doComQuery(ses, execCtx, &UserInput{
		stmt:                 stmt,
		remapDb:              execCtx.remapDb,
		isInternalInput:      true,
		isSetExpression:      true,
		isPreparedExpression: preparedExpression,
	})
}

// Evaluate inside the procedure transaction and database, using a separate
// process for the derived query and borrowing the outer EXECUTE parameters.
func executeProcedureScalarExpression(
	back *backSession, execCtx *ExecCtx, stmt *tree.Select, prepared bool, output outputCallBackFunc,
) error {
	prevOutput, prevResult, prevRows := back.outputCallback, back.mrs, back.lastAffectedRows
	prevSQL := back.GetSql()
	prevDerived := back.ReplaceDerivedStmt(true)
	back.outputCallback = output
	defer func() {
		back.outputCallback, back.mrs, back.lastAffectedRows = prevOutput, prevResult, prevRows
		back.SetSql(prevSQL)
		back.ReplaceDerivedStmt(prevDerived)
	}()
	return doComQueryInBack(back, nil, execCtx, &UserInput{
		sql:                  tree.String(stmt, dialect.MYSQL),
		stmt:                 stmt,
		remapDb:              execCtx.remapDb,
		isSetExpression:      true,
		isPreparedExpression: prepared,
		isInternalInput:      true,
	})
}

// scalarExpressionResponder suppresses wire output while retaining the
// connection properties used by SQL functions and the planner.
type scalarExpressionResponder struct {
	NullResp
	live Responser
}

func (r *scalarExpressionResponder) GetStr(id PropertyID) string { return r.live.GetStr(id) }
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
	switch ses := handle.(type) {
	case *Session:
		return ses.AppendResultBatch(dataSet)
	case *backSession:
		return ses.AppendResultBatch(dataSet)
	}
	return nil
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
	currentRoleContext process.CurrentRoleContext
	feSessionImpl
	parentBackSession *backSession
	protectedPolicy   *derivedProtectedPolicy
	procedureReadOnly bool
	// Internal background work does not share a client's procedure scope.
	procedure *procedureExecutionScope
	// routingIntent is the immutable statement-owned scheduling snapshot. A
	// back session has no process of its own, so it must keep the snapshot here
	// until doComQueryInBack seeds the child process. In particular, this keeps
	// strict-pool and worker-cap policy out of generated child SQL text.
	routingIntent                   schedule.SchedulingIntent
	hasRoutingIntent                bool
	effectiveMatrixOneNativeMode    bool
	hasEffectiveMatrixOneNativeMode bool
	forcePessimisticRC              bool
	catalogMaintenance              bool
	processHook                     backExecProcessHook
	readSnapshot                    timestamp.Timestamp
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
	backSes.buf = buffer.New()
	backSes.stmtProfile = process.StmtProfile{}
	backSes.tenant = nil
	backSes.currentRoleContext = process.CurrentRoleContext{}
	backSes.txnHandler = txnHandler
	backSes.txnCompileCtx = InitTxnCompilerContext(db)
	backSes.mrs = nil
	backSes.outputCallback = callBack
	backSes.allResultSet = nil
	backSes.resultBatches = nil
	backSes.derivedStmt = false
	backSes.label = maps.Clone(ses.getCNLabels())
	backSes.routingIntent = schedule.SchedulingIntent{}
	backSes.hasRoutingIntent = false
	backSes.timeZone = ses.GetTimeZone()
	backSes.respr = defResper
	backSes.service = ses.GetService()
	if parent, ok := ses.(*backSession); ok {
		backSes.parentBackSession = parent
		backSes.currentRoleContext = parent.currentRoleContext
		if parent.hasRoutingIntent {
			backSes.routingIntent = parent.routingIntent
			backSes.hasRoutingIntent = true
		}
	} else if parent, ok := ses.(*Session); ok && parent.GetQueryInProgress() {
		// The client process is rebuilt at every statement boundary and carries
		// the current effective snapshot. Only copy it while that statement is
		// active; otherwise a later background task could borrow a stale hint
		// from the previous client statement.
		if proc := parent.GetProc(); proc != nil && proc.Base != nil {
			backSes.currentRoleContext = proc.GetSessionInfo().CurrentRoleContext
			backSes.routingIntent = proc.GetSessionInfo().QuerySchedulingIntent
			backSes.hasRoutingIntent = true
		}
	}
	return backSes
}

func (backSes *backSession) currentMatrixOneNativeMode() bool {
	if backSes.procedure != nil {
		return mysql.HasMatrixOneNativeSQLMode(backSes.procedure.sqlMode)
	}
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

func (backSes *backSession) InitBackExec(txnOp TxnOperator, db string, callBack outputCallBackFunc, opts ...*BackgroundExecOption) BackgroundExec {
	if txnOp != nil {
		be := &backExec{}
		be.init(backSes, txnOp, db, callBack)
		be.backSes.upstream = backSes.upstream
		return be
	} else if backSes.upstream != nil {
		// XXXSP
		// If we have an upstream, use it.
		be := backSes.upstream.InitBackExec(nil, db, callBack, opts...)
		// The nil-txn path deliberately delegates construction to the root
		// session. Preserve the statement-owned routing snapshot on the
		// delegated back session as well; otherwise nested internal SQL would
		// silently fall back to the root session's labels and scheduling vars.
		if nested, ok := be.(*backExec); ok && nested.backSes != nil {
			nested.backSes.label = maps.Clone(backSes.label)
			nested.backSes.routingIntent = backSes.routingIntent
			nested.backSes.hasRoutingIntent = backSes.hasRoutingIntent
		}
		return be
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
	routineId := backSes.respr.GetU32(CONNID)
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

func (backSes *backSession) GetSqlHelper() *SqlHelper {
	return nil
}

func (backSes *backSession) GetTimeZone() *time.Location {
	if backSes.procedure != nil {
		if owner := upstreamUserSession(backSes); owner != nil {
			return owner.GetTimeZone()
		}
	}
	return backSes.feSessionImpl.GetTimeZone()
}

func (backSes *backSession) GetProc() *process.Process {
	return nil
}

func (backSes *backSession) GetLastInsertID() uint64 {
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

func (backSes *backSession) lookupUserDefinedVar(name string) (*UserDefinedVar, error) {
	if backSes.upstream == nil {
		return nil, moerr.NewInternalErrorNoCtx("do not support user defined var in background exec")
	}
	return backSes.upstream.lookupUserDefinedVar(name)
}

func (backSes *backSession) SetUserDefinedVar(name string, value interface{}, sql string) error {
	if backSes.upstream == nil {
		return moerr.NewInternalError(context.Background(), "do not support set user defined var in background exec")
	}
	return backSes.upstream.SetUserDefinedVar(name, value, sql)
}

func (backSes *backSession) GetSessionSysVar(name string) (interface{}, error) {
	// A nested back session can be created from another back session whose
	// upstream is intentionally empty (for example, a shared-transaction
	// derived executor). Walk the back-session chain before falling back to the
	// legacy nil behavior so session scheduling variables are not lost at this
	// boundary.
	getUpstreamSysVar := func() (interface{}, error) {
		for current := backSes; current != nil; current = current.parentBackSession {
			if current.upstream != nil {
				return current.upstream.GetSessionSysVar(name)
			}
		}
		return nil, nil
	}

	switch strings.ToLower(name) {
	case "autocommit":
		return true, nil
	case "lower_case_table_names":
		if backSes.GetRestore() && !backSes.GetRestoreFail() {
			return int64(0), nil
		}
		return int64(1), nil
	case "sql_mode":
		if backSes.procedure != nil {
			return backSes.procedure.sqlMode, nil
		}
		return "", nil
	case queryMaxWorkers, queryPoolStrict, "optimizer_hints":
		return getUpstreamSysVar()
	case "foreign_key_checks", "mo_table_stats.force_update", "mo_table_stats.use_old_impl", "mo_table_stats.reset_update_time":
		return getUpstreamSysVar()
	}
	return nil, nil
}

func (backSes *backSession) NewWarningDiagnosticBatch() *process.WarningDiagnosticBatch {
	if backSes.procedure == nil {
		return nil
	}
	return backSes.procedure.diagnostics.NewWarningDiagnosticBatch()
}

func (backSes *backSession) PublishWarningDiagnosticBatch(batch *process.WarningDiagnosticBatch) {
	if backSes.procedure == nil {
		batch.Discard()
		return
	}
	backSes.procedure.diagnostics.PublishWarningDiagnosticBatch(batch)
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

func (sh *SqlHelper) CheckDatabaseWrite(ctx context.Context, db string) error {
	// Both nextval and setval pass this gate before touching sequence data.
	if th := sh.ses.GetTxnHandler(); th != nil {
		if active, ro := th.readOnlyMode(); active && ro {
			return moerr.NewCantExecuteInReadOnlyTransaction(ctx)
		}
	}
	allowed, err := checkProtectedDatabaseWrite(ctx, sh.ses, db)
	if err != nil {
		return err
	}
	if !allowed {
		return moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
	}
	// A sequence function can be evaluated after the enclosing SELECT was
	// authorized. Loading a fresh policy at that point must not combine it
	// with privileges from an older snapshot. Recheck the enclosing statement
	// once against the policy snapshot before any sequence mutation.
	if sh.ses.GetFromRealUser() && !canWriteProtectedDatabase(sh.ses) {
		compiler := sh.ses.GetTxnCompileCtx()
		if compiler == nil {
			return moerr.NewInternalError(ctx, "sequence authorization has no execution context")
		}
		compiler.mu.Lock()
		execution := compiler.execCtx
		compiler.mu.Unlock()
		if execution == nil || execution.ses != sh.ses || execution.stmt == nil {
			return moerr.NewInternalError(ctx, "sequence authorization has no current statement")
		}
		execution.sequenceAuthorization.Do(func() {
			wrapper, ok := execution.cw.(*TxnComputationWrapper)
			if !ok {
				execution.sequenceAuthErr = moerr.NewInternalError(ctx, "sequence authorization has no statement plan")
				return
			}
			if execution.prepareStmt != nil {
				_, execution.sequenceAuthErr = authenticatePreparedStatement(ctx, sh.ses, execution.stmt, wrapper.plan, execution.prepareStmt)
				return
			}
			_, execution.sequenceAuthErr = authenticateUserCanExecuteStatement(ctx, sh.ses, execution.stmt)
			if execution.sequenceAuthErr == nil && wrapper.plan != nil {
				_, execution.sequenceAuthErr = authenticateCanExecuteStatementAndPlan(ctx, sh.ses, execution.stmt, wrapper.plan)
			}
		})
		if execution.sequenceAuthErr != nil {
			return execution.sequenceAuthErr
		}
	}
	return nil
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

func (backSes *backSession) AddTempTable(dbName, alias, realName string) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.AddTempTable(dbName, alias, realName)
}

func (backSes *backSession) RemoveTempTableByRealName(dbName, realName string) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.RemoveTempTableByRealName(dbName, realName)
}

func (backSes *backSession) RemoveTempTable(dbName, alias string) {
	if backSes == nil || backSes.upstream == nil {
		return
	}
	backSes.upstream.RemoveTempTable(dbName, alias)
}

func (backSes *backSession) GetSqlModeNoAutoValueOnZero() (bool, bool) {
	if backSes != nil && backSes.procedure != nil {
		return parseNoAutoValueOnZero(backSes.procedure.sqlMode)
	}
	if backSes == nil || backSes.upstream == nil {
		return false, false
	}
	return backSes.upstream.GetSqlModeNoAutoValueOnZero()
}
