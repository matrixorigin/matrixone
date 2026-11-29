// Copyright 2026 Matrix Origin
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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const maxExecutionTime = "max_execution_time"

type selectExecutionLimit struct {
	deadline   time.Time
	timeoutErr error
	finish     func(error) error
}

type timedSelectContextKey struct{}

func (limit *selectExecutionLimit) deadlineError(ctx context.Context, err error) error {
	if err != nil && context.Cause(ctx) == limit.timeoutErr && !isErrorRollbackWholeTxn(err) {
		return limit.timeoutErr
	}
	return err
}

// Capture one deadline for admission and execution. Binding needs a transaction
// before it can classify a SELECT with respect to expanded locks and effects.
func startMaxExecutionTimer(ses *Session, execCtx *ExecCtx) (func(error) error, error) {
	stmt := execCtx.stmt
	switch stmt.(type) {
	case *tree.Select, *tree.Execute:
	default:
		return nil, nil
	}
	if execCtx.proc == nil || !isTopLevelClientStatement(ses, execCtx, execCtx.input) ||
		!ses.GetFromRealUser() || ses.GetIsInternal() {
		return nil, nil
	}

	value, err := ses.GetSessionSysVar(maxExecutionTime)
	if err != nil {
		return nil, err
	}
	milliseconds, ok := value.(int64)
	if !ok {
		return nil, moerr.NewInternalErrorf(execCtx.reqCtx,
			"system variable %s has unexpected type %T", maxExecutionTime, value)
	}
	if milliseconds == 0 {
		return nil, nil
	}

	// COM_STMT_EXECUTE already carries the inner AST. SQL EXECUTE resolves
	// the saved AST here and leaves missing statements to the normal path.
	if execute, ok := stmt.(*tree.Execute); ok {
		prepared, err := ses.GetPrepareStmt(execCtx.reqCtx, string(execute.Name))
		if err != nil {
			return nil, nil
		}
		stmt = prepared.PrepareStmt
	}
	if !isReadOnlySelectForTimeout(stmt) {
		return nil, nil
	}

	limit := &selectExecutionLimit{
		deadline:   time.Now().Add(time.Duration(milliseconds) * time.Millisecond),
		timeoutErr: moerr.NewQueryTimeout(execCtx.reqCtx),
	}
	execCtx.selectExecutionLimit = limit
	return func(stmtErr error) error {
		execCtx.selectExecutionLimit = nil
		if limit.finish != nil {
			return limit.finish(stmtErr)
		}
		return stmtErr
	}, nil
}

// Apply the remaining budget after binding, before compiling or running the
// resolved plan. The workspace owner restores the contexts before finalization.
func startMaxExecutionForPlan(execCtx *ExecCtx, bound *plan.Plan) error {
	limit := execCtx.selectExecutionLimit
	if limit == nil || !compile.IsReadOnlySelectPlan(bound) {
		return nil
	}

	parentCtx := execCtx.reqCtx
	proc := execCtx.proc
	previousTopCtx := proc.GetTopContext()
	timedCtx, cancel := context.WithDeadlineCause(
		context.WithValue(parentCtx, timedSelectContextKey{}, true), limit.deadline, limit.timeoutErr)
	execCtx.reqCtx = timedCtx
	proc.ReplaceTopCtx(timedCtx)
	proc.ResetQueryContext()
	limit.finish = func(stmtErr error) error {
		err := limit.deadlineError(timedCtx, stmtErr)
		cancel()
		execCtx.reqCtx = parentCtx
		proc.ReplaceTopCtx(previousTopCtx)
		proc.ResetQueryContext()
		return err
	}
	return timedCtx.Err()
}

func isReadOnlySelectForTimeout(stmt tree.Statement) bool {
	sel, ok := stmt.(*tree.Select)
	return ok && !selectHasWriteIntent(sel)
}

// Like the planner, look through parentheses and set-operation branches for
// SELECTs with explicit row locks.
func selectHasWriteIntent(stmt tree.SelectStatement) bool {
	switch sel := stmt.(type) {
	case *tree.Select:
		return sel.HasLockingRead || sel.IsPerform || sel.Ep != nil ||
			(sel.SelectLockInfo != nil && sel.SelectLockInfo.LockType != tree.SelectLockNone) ||
			selectHasWriteIntent(sel.Select)
	case *tree.ParenSelect:
		return selectHasWriteIntent(sel.Select)
	case *tree.UnionClause:
		return selectHasWriteIntent(sel.Left) || selectHasWriteIntent(sel.Right)
	default:
		return false
	}
}
