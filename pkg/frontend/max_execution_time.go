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
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const maxExecutionTime = "max_execution_time"

type selectExecutionLimit struct {
	deadline        time.Time
	timeoutErr      error
	finish          func(error) error
	deferUntilBound bool
}

func (limit *selectExecutionLimit) timesBeforeBinding() bool {
	return limit != nil && !limit.deadline.IsZero() && !limit.deferUntilBound
}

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
	sel, ok := stmt.(*tree.Select)
	if !ok {
		return nil, nil
	}

	limit := &selectExecutionLimit{}
	if writes, deferBinding := parsedSelectEffects(sel); !writes {
		limit.deadline = time.Now().Add(time.Duration(milliseconds) * time.Millisecond)
		limit.timeoutErr = moerr.NewQueryTimeout(execCtx.reqCtx)
		limit.deferUntilBound = deferBinding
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

// Apply the deadline while binding an unresolved SELECT. A successful bind
// still needs plan classification before any execution timer is installed.
func startMaxExecutionBinding(execCtx *ExecCtx) func(error) error {
	limit := execCtx.selectExecutionLimit
	if !limit.timesBeforeBinding() {
		return nil
	}
	return limit.enter(execCtx, process.StatementTimeoutBinding)
}

func withMaxExecutionBinding[T any](execCtx *ExecCtx, bind func() (T, error)) (_ T, err error) {
	if finish := startMaxExecutionBinding(execCtx); finish != nil {
		defer func() { err = finish(err) }()
	}
	return bind()
}

// Apply the remaining budget after binding a read-only plan, including its
// authorization and compilation. The workspace owner restores the contexts.
func startMaxExecutionForPlan(execCtx *ExecCtx, bound *plan.Plan) error {
	limit := execCtx.selectExecutionLimit
	if limit == nil || limit.deadline.IsZero() || !compile.IsReadOnlySelectPlan(bound) {
		return nil
	}
	limit.finish = limit.enter(execCtx, process.StatementTimeoutExecution)
	return execCtx.reqCtx.Err()
}

func (limit *selectExecutionLimit) enter(execCtx *ExecCtx, phase process.StatementTimeoutPhase) func(error) error {
	previousReqCtx := execCtx.reqCtx
	proc := execCtx.proc
	previousTopCtx := proc.GetTopContext()
	parent := process.WithStatementTimeout(previousReqCtx, phase)
	timedCtx, cancel := context.WithDeadlineCause(parent, limit.deadline, limit.timeoutErr)
	execCtx.reqCtx = timedCtx
	proc.ReplaceTopCtx(timedCtx)
	proc.ResetQueryContext()
	return func(stmtErr error) error {
		err := limit.deadlineError(timedCtx, stmtErr)
		cancel()
		execCtx.reqCtx = previousReqCtx
		proc.ReplaceTopCtx(previousTopCtx)
		proc.ResetQueryContext()
		return err
	}
}

// Exports and PERFORM are visible writes. A parsed lock or effectful call
// defers the deadline until the bound plan establishes what will execute.
func parsedSelectEffects(stmt tree.SelectStatement) (writes, deferBinding bool) {
	switch sel := stmt.(type) {
	case *tree.Select:
		if sel.IsPerform || sel.Ep != nil {
			return true, true
		}
		writes, deferBinding = parsedSelectEffects(sel.Select)
		lock := sel.SelectLockInfo != nil && sel.SelectLockInfo.LockType != tree.SelectLockNone
		return writes, deferBinding || lock || sel.HasLockingRead || sel.HasExecutionEffectCall
	case *tree.ParenSelect:
		return parsedSelectEffects(sel.Select)
	case *tree.UnionClause:
		lw, ld := parsedSelectEffects(sel.Left)
		rw, rd := parsedSelectEffects(sel.Right)
		return lw || rw, ld || rd
	default:
		return false, false
	}
}
