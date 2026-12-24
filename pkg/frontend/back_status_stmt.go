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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

func executeStatusStmtInBack(backSes *backSession,
	execCtx *ExecCtx) (err error) {
	execCtx.ses.EnterFPrint(FPStatusStmtInBack)
	defer execCtx.ses.ExitFPrint(FPStatusStmtInBack)
	fPrintTxnOp := execCtx.ses.GetTxnHandler().GetTxn()

	err = disttae.CheckTxnIsValid(fPrintTxnOp)
	if err != nil {
		return err
	}
	intoVars := 0
	if st, ok := execCtx.stmt.(*tree.Select); ok {
		intoVars = len(st.IntoVars)
	}
	if intoVars > 0 {
		if err = validateSelectIntoArity(execCtx.reqCtx, execCtx.cw.Plan(), intoVars); err != nil {
			return
		}
	}

	runBegin := time.Now()
	if execCtx.runResult, err = execCtx.runner.Run(0); err != nil {
		if intoVars > 0 && execCtx.runResult != nil {
			execCtx.runResult.AffectRows = 0
		}
		return
	}
	if intoVars > 0 {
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
		if err = execCtx.selectInto.apply(execCtx.reqCtx, backSes, execCtx.sqlOfStmt, resultIsBin); err != nil {
			return
		}
		execCtx.runResult.AffectRows = execCtx.selectInto.rowCount
		if st, ok := execCtx.stmt.(*tree.Select); ok {
			appendSelectIntoDeprecatedWarning(backSes, st.DeprecatedInto)
		}
	}
	if isPerformStatement(execCtx.stmt) && execCtx.runResult != nil {
		execCtx.runResult.AffectRows = 0
	}

	// only log if run time is longer than 1s
	if time.Since(runBegin) > time.Second {
		backSes.Infof(execCtx.reqCtx, "time of Exec.Run : %s", time.Since(runBegin).String())
	}

	return
}

// Publish only after the procedure statement has completed successfully.
// Internal background work can generate its own keys using a separate process.
func publishProcedureInsertID(backSes *backSession, execCtx *ExecCtx) {
	owner := upstreamUserSession(backSes)
	if owner == nil {
		return
	}
	switch stmt := execCtx.stmt.(type) {
	case *tree.Insert:
		if id, generated := insertStatementLastInsertID(execCtx, stmt); generated {
			owner.SetLastInsertID(id)
		}
	case *tree.Replace:
		if id := execCtx.proc.GetStatementLastInsertID(); id != 0 {
			owner.SetLastInsertID(id)
		}
	case *tree.Load:
		if id := execCtx.proc.GetStatementLastInsertID(); id != 0 && (len(stmt.MCAPMappings) <= 1 || multiInsertHasUniqueAutoIncrTarget(execCtx)) {
			owner.SetLastInsertID(id)
		}
	case *tree.MultiInsert:
		if id := execCtx.proc.GetStatementLastInsertID(); id != 0 && multiInsertHasUniqueAutoIncrTarget(execCtx) {
			owner.SetLastInsertID(id)
		}
	}
}
