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
	"bufio"
	"context"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/explain"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
)

func GetExplainColumn(ctx context.Context, explainColName string) ([]*plan2.ColDef, []interface{}, error) {
	name := strings.ToLower(explainColName)
	if explainColName == "EXPLAIN" {
		name = explainColName
	}
	cols := []*plan2.ColDef{
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar)},
			Name:       name,
			OriginName: explainColName,
		},
	}
	columns := make([]interface{}, len(cols))
	var err error = nil
	for i, col := range cols {
		c, err := colDef2MysqlColumn(ctx, col)
		if err != nil {
			return nil, nil, err
		}
		columns[i] = c
	}
	return cols, columns, err
}

func getPreparedResultColumns(stmt *PrepareStmt, txnHaveDDL bool) []*plan2.ColDef {
	return getPreparedResultColumnsFromPlan(stmt.PrepareStmt, stmt.PreparePlan, txnHaveDDL)
}

func getPreparedResultColumnsFromPlan(stmt tree.Statement, preparedPlan *plan2.Plan, txnHaveDDL bool) []*plan2.ColDef {
	plan := preparedPlan.GetDcl().GetPrepare().GetPlan()
	return getPreparedResultColumnsFor(stmt, plan, txnHaveDDL)
}

func getPreparedResultColumnsFor(stmt tree.Statement, plan *plan.Plan, txnHaveDDL bool) []*plan2.ColDef {
	if sel, ok := stmt.(*tree.Select); ok && (sel.IsPerform || len(sel.IntoVariables()) != 0) {
		return nil
	}
	if query := plan.GetQuery(); query != nil {
		var title string
		switch explainStmt := stmt.(type) {
		case *tree.ExplainStmt:
			switch explainOptionFormatKind(explainStmt.Options) {
			case explain.EXPLAIN_FORMAT_TRADITIONAL:
				return explainTraditionalColDefs()
			case explain.EXPLAIN_FORMAT_JSON, explain.EXPLAIN_FORMAT_TREE:
				title = "EXPLAIN"
			default:
				title = plan2.GetPlanTitle(query, txnHaveDDL)
			}
		case *tree.ExplainAnalyze:
			title = "EXPLAIN"
		case *tree.ExplainPhyPlan:
			switch explainOptionFormatKind(explainStmt.Options) {
			case explain.EXPLAIN_FORMAT_TRADITIONAL:
				return explainTraditionalColDefs()
			case explain.EXPLAIN_FORMAT_JSON, explain.EXPLAIN_FORMAT_TREE:
				title = "EXPLAIN"
			default:
				title = plan2.GetPhyPlanTitle(query, txnHaveDDL)
			}
		}
		if title != "" {
			return []*plan2.ColDef{{
				Typ:        plan2.Type{Id: int32(types.T_varchar)},
				Name:       title,
				OriginName: title,
			}}
		}
	}
	return statementResultColumns(stmt, plan)
}

func explainOptionFormatKind(options []tree.OptionElem) explain.ExplainFormat {
	switch tree.ExplainOptionFormat(options) {
	case "json":
		return explain.EXPLAIN_FORMAT_JSON
	case "tree":
		return explain.EXPLAIN_FORMAT_TREE
	case "traditional":
		return explain.EXPLAIN_FORMAT_TRADITIONAL
	default:
		return explain.EXPLAIN_FORMAT_TEXT
	}
}

func explainTraditionalColDefs() []*plan2.ColDef {
	return []*plan2.ColDef{
		{
			Typ:        plan2.Type{Id: int32(types.T_int64)},
			Name:       "id",
			OriginName: "id",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 64},
			Name:       "select_type",
			OriginName: "select_type",
			NotNull:    true,
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 256},
			Name:       "table",
			OriginName: "table",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 1024},
			Name:       "partitions",
			OriginName: "partitions",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 32},
			Name:       "type",
			OriginName: "type",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 4096},
			Name:       "possible_keys",
			OriginName: "possible_keys",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 256},
			Name:       "key",
			OriginName: "key",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 4096},
			Name:       "key_len",
			OriginName: "key_len",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 4096},
			Name:       "ref",
			OriginName: "ref",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_int64)},
			Name:       "rows",
			OriginName: "rows",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_float64), Width: 5, Scale: 2},
			Name:       "filtered",
			OriginName: "filtered",
		},
		{
			Typ:        plan2.Type{Id: int32(types.T_varchar), Width: 4096},
			Name:       "Extra",
			OriginName: "Extra",
		},
	}
}

// preparedResultOriginsQuery returns nil for EXPLAIN statements because their
// synthetic result columns (EXPLAIN / TP QUERY PLAN / 12-column TRADITIONAL)
// do not originate from the inner explained SELECT's columns.
func preparedResultOriginsQuery(stmt tree.Statement, preparedPlan *plan2.Plan) *plan2.Query {
	switch stmt.(type) {
	case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
		return nil
	}
	if preparedPlan == nil || preparedPlan.GetDcl() == nil || preparedPlan.GetDcl().GetPrepare() == nil {
		return nil
	}
	return preparedPlan.GetDcl().GetPrepare().GetPlan().GetQuery()
}

func sessionTxnHaveDDL(ses FeSession) bool {
	if ses == nil || ses.GetProc() == nil {
		return false
	}
	txnOperator := ses.GetProc().GetTxnOperator()
	if txnOperator == nil {
		return false
	}
	workspace := txnOperator.GetWorkspace()
	return workspace != nil && workspace.GetHaveDDL()
}

func getSelectColumnsAndResultColumns(ctx context.Context, cw ComputationWrapper) ([]interface{}, []*plan2.ColDef, error) {
	if txnCW, ok := cw.(*TxnComputationWrapper); ok {
		if _, ok = txnCW.GetAst().(*tree.Select); ok {
			return txnCW.getColumnsWithResultColumns(ctx)
		}
	}

	columns, err := cw.GetColumns(ctx)
	if err != nil {
		return nil, nil, err
	}
	return columns, plan2.GetResultColumnsFromPlan(cw.Plan()), nil
}

// executeResultRowStmt run the statemet that responses result rows
func executeResultRowStmt(ses *Session, execCtx *ExecCtx) (err error) {
	if _, ok := execCtx.stmt.(*tree.ShowColumns); ok {
		ses.showFields.Add(1)
	}
	var columns []interface{}
	var colDefs []*plan2.ColDef
	ses.EnterFPrint(FPResultRowStmt)
	defer ses.ExitFPrint(FPResultRowStmt)
	if execCtx.stmt.StmtKind().RespType() == tree.RESP_DEFERRED_RESULT_ROW {
		if execCtx.returning == nil || execCtx.returning.spool == nil {
			return moerr.NewInternalError(execCtx.reqCtx, "DML RETURNING spool is not initialized")
		}
		columns, err = execCtx.cw.GetColumns(execCtx.reqCtx)
		if err != nil {
			return err
		}
		colDefs = plan2.GetResultColumnsFromPlan(execCtx.cw.Plan())
		if len(columns) != len(colDefs) {
			return moerr.NewInternalError(execCtx.reqCtx, "DML RETURNING metadata does not match projection")
		}
		ses.rs = &plan.ResultColDef{ResultCols: colDefs}
		execCtx.returning.columns = columns
		if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
			return err
		}
		execCtx.returning.affectedRows = execCtx.runResult.AffectRows
		if got := execCtx.returning.spool.RowCount(); got != execCtx.runResult.AffectRows {
			return moerr.NewInternalErrorf(execCtx.reqCtx,
				"DML RETURNING row count %d does not match affected rows %d", got, execCtx.runResult.AffectRows)
		}
		if canSaveQueryResult(execCtx.reqCtx, ses) {
			saver := &QueryResult{}
			execCtx.returning.stagedSaver = saver
			if err = execCtx.returning.spool.Replay(execCtx.reqCtx, func(bat *batch.Batch, crs *perfcounter.CounterSet) error {
				return saver.Stage(execCtx, crs, bat)
			}); err != nil {
				return err
			}
			if err = saver.FinishStage(execCtx); err != nil {
				return err
			}
		}
		return nil
	}
	switch statement := execCtx.stmt.(type) {
	case *tree.Select:
		// Binary/text EXECUTE resolves its underlying statement during compile.
		if isStandaloneSleep(statement) && execCtx.proc.GetSessionInfo().BeginSleep == nil {
			if rt := ses.getRoutine(); rt != nil {
				defer rt.armSleep(execCtx.proc.GetSessionInfo())()
			}
		}
		columns, colDefs, err = getSelectColumnsAndResultColumns(execCtx.reqCtx, execCtx.cw)
		if err != nil {
			ses.Error(execCtx.reqCtx,
				"Failed to get columns from computation handler",
				zap.Error(err))
			return
		}

		ses.rs = &plan.ResultColDef{ResultCols: colDefs}

		ses.EnterFPrint(FPResultRowStmtSelect1)
		defer ses.ExitFPrint(FPResultRowStmtSelect1)
		err = execCtx.resper.RespPreMeta(execCtx, columns)
		if err != nil {
			return
		}

		ses.EnterFPrint(FPResultRowStmtSelect2)
		defer ses.ExitFPrint(FPResultRowStmtSelect2)
		runBegin := time.Now()
		/*
			Step 2: Start pipeline
			Producing the data row and sending the data row
		*/
		// todo: add trace
		if _, err = execCtx.runner.Run(0); err != nil {
			return
		}

		// only log if run time is longer than 1s
		if time.Since(runBegin) > time.Second {
			ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
		}

	case *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
		var reqCtx = execCtx.reqCtx
		if exAnalyze, ok := statement.(*tree.ExplainAnalyze); ok {
			if _, err = getExplainOptionWithMode(reqCtx, exAnalyze.Options, "ANALYZE"); err != nil {
				return
			}
		} else if exPhy, ok := statement.(*tree.ExplainPhyPlan); ok {
			if _, err = getExplainOptionWithMode(reqCtx, exPhy.Options, "PHYPLAN"); err != nil {
				return
			}
		}
		query := execCtx.cw.Plan().GetQuery()
		var txnHaveDDL bool
		ws := ses.proc.GetTxnOperator().GetWorkspace()
		if ws != nil {
			txnHaveDDL = ws.GetHaveDDL()
		}

		var explainColName string
		if _, ok := statement.(*tree.ExplainAnalyze); ok {
			explainColName = "EXPLAIN"
		} else {
			explainColName = plan2.GetPhyPlanTitle(query, txnHaveDDL)
		}

		colDefs, columns, err = GetExplainColumn(reqCtx, explainColName)
		if err != nil {
			ses.Error(execCtx.reqCtx,
				"Failed to get columns from ExplainColumns handler",
				zap.Error(err))
			return
		}

		ses.rs = &plan.ResultColDef{
			ResultCols: colDefs,
		}

		ses.EnterFPrint(FPResultRowStmtExplainAnalyze1)
		defer ses.ExitFPrint(FPResultRowStmtExplainAnalyze1)
		err = execCtx.resper.RespPreMeta(execCtx, columns)
		if err != nil {
			return
		}

		ses.EnterFPrint(FPResultRowStmtExplainAnalyze2)
		defer ses.ExitFPrint(FPResultRowStmtExplainAnalyze2)
		runBegin := time.Now()
		/*
			Step 1: Start
		*/
		if _, err = execCtx.runner.Run(0); err != nil {
			return
		}

		// only log if run time is longer than 1s
		if time.Since(runBegin) > time.Second {
			ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
		}
		//----------------------------------------------------------------------------------------------------------------------
	default:
		columns, err = execCtx.cw.GetColumns(execCtx.reqCtx)
		if err != nil {
			ses.Error(execCtx.reqCtx,
				"Failed to get columns from computation handler",
				zap.Error(err))
			return
		}

		ses.rs = &plan.ResultColDef{ResultCols: plan2.GetResultColumnsFromPlan(execCtx.cw.Plan())}

		ses.EnterFPrint(FPResultRowStmtDefault1)
		defer ses.ExitFPrint(FPResultRowStmtDefault1)
		err = execCtx.resper.RespPreMeta(execCtx, columns)
		if err != nil {
			return
		}

		ses.EnterFPrint(FPResultRowStmtDefault2)
		defer ses.ExitFPrint(FPResultRowStmtDefault2)
		runBegin := time.Now()
		/*
			Step 2: Start pipeline
			Producing the data row and sending the data row
		*/
		// todo: add trace
		if _, err = execCtx.runner.Run(0); err != nil {
			return
		}

		switch ses.GetShowStmtType() {
		case ShowTableStatus:
			if err = handleShowTableStatus(ses, execCtx, statement.(*tree.ShowTableStatus)); err != nil {
				return
			}
		}

		// only log if run time is longer than 1s
		if time.Since(runBegin) > time.Second {
			ses.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
		}
	}
	return
}

func (resper *MysqlResp) respColumnDefsWithoutFlush(ses *Session, execCtx *ExecCtx, columns []any) (err error) {
	if execCtx.inMigration {
		return nil
	}
	//!!!carefully to use
	//execCtx.proto.DisableAutoFlush()
	//defer execCtx.proto.EnableAutoFlush()

	mrs := ses.GetMysqlResultSet()
	/*
		Step 1 : send column count and column definition.
	*/
	//send column count
	colCnt := uint64(len(columns))
	err = resper.mysqlRrWr.WriteLengthEncodedNumber(colCnt)
	if err != nil {
		return
	}

	if execCtx.prepareColDef != nil && len(columns) != len(execCtx.prepareColDef) {
		execCtx.prepareColDef = nil
	}

	//send columns
	//column_count * Protocol::ColumnDefinition packets
	cmd := ses.GetCmd()
	for i, c := range columns {
		mysqlc := c.(Column)
		mrs.AddColumn(mysqlc)
		/*
			mysql COM_QUERY response: send the column definition per column
		*/
		if execCtx.prepareColDef == nil {
			err = resper.mysqlRrWr.WriteColumnDef(execCtx.reqCtx, mysqlc, int(cmd))
			if err != nil {
				return
			}
		} else {
			err = resper.mysqlRrWr.WriteColumnDefBytes(execCtx.prepareColDef[i])
			if err != nil {
				return
			}
		}
	}
	/*
		mysql COM_QUERY response: End after the column has been sent.
		send EOF packet
	*/
	if execCtx.cursor != nil {
		execCtx.cursor.columns = append([]Column(nil), mrs.Columns...)
		return nil
	}
	err = resper.mysqlRrWr.WriteEOFIFAndNoFlush(0, ses.GetTxnHandler().GetServerStatus())
	if err != nil {
		return
	}
	return
}

func (resper *MysqlResp) respStreamResultRow(ses *Session,
	execCtx *ExecCtx) (err error) {
	ses.EnterFPrint(FPRespStreamResultRow)
	defer ses.ExitFPrint(FPRespStreamResultRow)
	if execCtx.inMigration {
		return nil
	}

	switch statement := execCtx.stmt.(type) {
	case *tree.Select, *tree.ValuesStatement, *tree.ShowProcessList:
		if _, ok := statement.(*tree.Select); ok {
			ses.AddSeqValues(execCtx.proc)
			ses.SetSeqLastValue(execCtx.proc)
		}
		status := checkMoreResultSet(ses.getStatusAfterTxnIsEnded(), execCtx.isLastStmt)
		if execCtx.cursor != nil {
			status |= SERVER_STATUS_CURSOR_EXISTS
		}
		err2 := resper.mysqlRrWr.WriteEOFOrOK(ses.statementWarningCount(), status)
		if err2 != nil {
			err = moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err2)
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
			return
		}
		if execCtx.cursor != nil {
			execCtx.cursor.open = true
		}

	case *tree.ExplainAnalyze:
		queryPlan := execCtx.cw.Plan()
		txnHaveDDL := false
		ws := ses.proc.GetTxnOperator().GetWorkspace()
		if ws != nil {
			txnHaveDDL = ws.GetHaveDDL()
		}
		planTitle := plan2.GetPlanTitle(queryPlan.GetQuery(), txnHaveDDL)
		//if it is the plan from the EXECUTE,
		// replace the plan by the plan generated by the PREPARE
		if len(execCtx.cw.ParamVals()) != 0 {
			queryPlan, err = plan2.FillValuesOfParamsInPlan(withSessionNoUnsignedSubtraction(execCtx.reqCtx, ses), queryPlan, execCtx.cw.ParamVals())
			if err != nil {
				return
			}
		}
		// generator query explain
		explainQuery := explain.NewExplainQueryImpl(queryPlan.GetQuery())

		// build explain data buffer
		buffer := explain.NewExplainDataBuffer()
		var option *explain.ExplainOptions
		option, err = getExplainOptionWithMode(execCtx.reqCtx, statement.Options, "ANALYZE")
		if err != nil {
			return
		}

		err = explainQuery.ExplainPlan(execCtx.reqCtx, buffer, option)
		if err != nil {
			return
		}
		appendSchedulingExplain(buffer, schedulingTraceForExplain(ses, execCtx.cw))

		// MySQL exposes the whole measured plan in one field. Keep the MO
		// execution mode and per-operator counters inside that field.
		if option.Format == explain.EXPLAIN_FORMAT_TEXT {
			buffer.Lines = []string{planTitle + "\n" + strings.Join(buffer.Lines, "\n")}
		} else if option.Format == explain.EXPLAIN_FORMAT_TREE && len(buffer.Lines) > 1 {
			buffer.Lines = []string{strings.Join(buffer.Lines, "\n")}
		}
		err = buildMoExplainQuery(execCtx, "EXPLAIN", buffer, ses, getDataFromPipeline)
		if err != nil {
			return
		}

		err = resper.mysqlRrWr.WriteEOFOrOK(0, checkMoreResultSet(ses.getStatusAfterTxnIsEnded(), execCtx.isLastStmt))
		if err != nil {
			return
		}
		//--------------------------------------------------------------------------------------------------------------
	case *tree.ExplainPhyPlan:
		queryPlan := execCtx.cw.Plan()
		txnHaveDDL := false
		ws := ses.proc.GetTxnOperator().GetWorkspace()
		if ws != nil {
			txnHaveDDL = ws.GetHaveDDL()
		}
		explainColName := plan2.GetPlanTitle(queryPlan.GetQuery(), txnHaveDDL)

		txnCompileWrapper := execCtx.cw.(*TxnComputationWrapper)
		reader := bufio.NewReader(txnCompileWrapper.explainBuffer)
		err = buildMoExplainPhyPlan(
			execCtx,
			explainColName,
			reader,
			ses,
			getDataFromPipeline,
			schedulingTraceForExplain(ses, execCtx.cw),
		)
		if err != nil {
			return
		}

		err = resper.mysqlRrWr.WriteEOFOrOK(0, checkMoreResultSet(ses.getStatusAfterTxnIsEnded(), execCtx.isLastStmt))
		if err != nil {
			return
		}

		//--------------------------------------------------------------------------------------------------------------
	default:
		err = resper.mysqlRrWr.WriteEOFOrOK(0, checkMoreResultSet(ses.getStatusAfterTxnIsEnded(), execCtx.isLastStmt))
		if err != nil {
			return
		}
	}

	return
}

func schedulingTraceFromComputationWrapper(cw ComputationWrapper) schedule.Trace {
	if provider, ok := cw.(interface{ SchedulingTrace() schedule.Trace }); ok {
		return provider.SchedulingTrace()
	}
	return schedule.Trace{}
}

func schedulingTraceForExplain(ses *Session, cw ComputationWrapper) schedule.Trace {
	if !explainSchedulingEnabled(ses) {
		return schedule.Trace{}
	}
	return schedulingTraceFromComputationWrapper(cw)
}

func (resper *MysqlResp) respPrebuildResultRow(ses *Session,
	execCtx *ExecCtx) (err error) {
	ses.EnterFPrint(FPrespPrebuildResultRow)
	defer ses.ExitFPrint(FPrespPrebuildResultRow)
	if execCtx.inMigration {
		return nil
	}
	warnings := uint16(0)
	if !isDiagnosticsStatement(execCtx.stmt) {
		warnings = ses.statementWarningCount()
	}
	mer := NewMysqlExecutionResult(0, 0, 0, warnings, ses.GetMysqlResultSet())
	cmd := int(COM_QUERY)
	if execCtx.input != nil && execCtx.input.isBinaryProtExecute {
		cmd = int(COM_STMT_EXECUTE)
	}
	res := ses.SetNewResponse(ResultResponse, 0, cmd, mer, execCtx.isLastStmt)
	if err := resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, res); err != nil {
		return moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed, error: %v ", err)
	}
	return err
}

func (resper *MysqlResp) respMixedResultRow(ses *Session,
	execCtx *ExecCtx) (err error) {
	ses.EnterFPrint(FPrespMixedResultRow)
	defer ses.ExitFPrint(FPrespMixedResultRow)
	if execCtx.inMigration {
		return nil
	}
	//!!!the columnDef has been sent after the compiling ends. It should not be sent here again.
	//only the result rows need to be sent.
	mrs := ses.GetMysqlResultSet()
	if err := ses.GetResponser().MysqlRrWr().WriteResultSetRow(mrs, mrs.GetRowCount()); err != nil {
		ses.Error(execCtx.reqCtx,
			"Failed to handle 'SHOW TABLE STATUS'",
			zap.Error(err))
		return err
	}

	err = resper.mysqlRrWr.WriteEOFOrOK(0, checkMoreResultSet(ses.getStatusAfterTxnIsEnded(), execCtx.isLastStmt))
	if err != nil {
		return
	}

	return err
}

func (resper *MysqlResp) respBySituation(ses *Session,
	execCtx *ExecCtx) (err error) {
	defer func() {
		execCtx.results = nil
	}()
	if len(execCtx.results) == 0 {
		var affectedRows uint64
		if execCtx.runResult != nil {
			affectedRows = execCtx.runResult.AffectRows
		}
		resp := setResponse(ses, execCtx.isLastStmt, affectedRows)
		if err = resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, resp); err != nil {
			return moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err)
		}
	} else {
		_, isCall := execCtx.stmt.(*tree.CallStmt)
		for i, result := range execCtx.results {
			mer := NewMysqlExecutionResult(0, 0, 0, 0, result.(*MysqlResultSet))
			isLastResult := i == len(execCtx.results)-1 && execCtx.isLastStmt && !isCall
			resp := ses.SetNewResponse(ResultResponse, 0, int(COM_QUERY), mer, isLastResult)
			if err = resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, resp); err != nil {
				return moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err)
			}
		}
		if isCall {
			var affectedRows uint64
			if execCtx.runResult != nil {
				affectedRows = execCtx.runResult.AffectRows
			}
			resp := setResponse(ses, execCtx.isLastStmt, affectedRows)
			if err = resper.mysqlRrWr.WriteResponse(execCtx.reqCtx, resp); err != nil {
				return moerr.NewInternalErrorf(execCtx.reqCtx, "routine send response failed. error:%v ", err)
			}
		}
	}
	return
}
