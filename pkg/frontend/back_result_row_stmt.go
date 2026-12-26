// Copyright 2024 Matrix Origin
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
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

func executeResultRowStmtInBack(backSes *backSession,
	execCtx *ExecCtx) (err error) {
	execCtx.ses.EnterFPrint(FPResultRowStmtInBack)
	defer execCtx.ses.ExitFPrint(FPResultRowStmtInBack)
	var columns []interface{}
	mrs := backSes.GetMysqlResultSet()
	// cw.Compile might rewrite sql, here we fetch the latest version
	columns, err = execCtx.cw.GetColumns(execCtx.reqCtx)
	if err != nil {
		backSes.Error(execCtx.reqCtx,
			"Failed to get columns from computation handler",
			zap.Error(err))
		return
	}
	// Check the resolved projection before the runner can return zero rows
	// (or expand a wildcard to an unexpected number of columns).
	if dst := backSes.procedureInto; dst != nil && len(columns) != dst.columns {
		return moerr.NewSelectIntoColumns(execCtx.reqCtx)
	}
	for _, c := range columns {
		mysqlc := c.(Column)
		mrs.AddColumn(mysqlc)
	}

	backSes.rs = &plan.ResultColDef{ResultCols: plan2.GetResultColumnsFromPlan(execCtx.cw.Plan())}
	if dst := backSes.procedureInto; dst != nil {
		dst.projection = backSes.rs.ResultCols
	}

	fPrintTxnOp := execCtx.ses.GetTxnHandler().GetTxn()

	err = disttae.CheckTxnIsValid(fPrintTxnOp)
	if err != nil {
		return err
	}

	runBegin := time.Now()
	if _, err = execCtx.runner.Run(0); err != nil {
		return
	}

	if dst := backSes.procedureInto; dst != nil {
		if dst.row != nil {
			execCtx.proc.StageFoundRows(execCtx.proc.FoundRowsForResult(1))
		}
	} else if backSes.procedure != nil {
		// An empty result may never reach the batch callback.
		backSes.SaveResultSet()
	}

	// only log if run time is longer than 1s
	if time.Since(runBegin) > time.Second {
		backSes.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
	}
	return
}
