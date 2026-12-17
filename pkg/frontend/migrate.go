// Copyright 2021 - 2024 Matrix Origin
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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A timed-out export may still be unwinding on the source CN when the Proxy
// resumes the original connection. Bound the request's wait for that unwind;
// an unresponsive lifecycle operation must not retain a connection forever.
const migrationRequestWaitTimeout = 10 * time.Second

// migrateController is created in Routine and used to serialize lifecycle
// operations with routine cleanup.
type migrateController struct {
	sync.Mutex
	// cancelled is the KILL admission boundary shared with the routine.
	cancelled   atomic.Bool
	migrateOnce sync.Once
	// migrateErr is the stable result returned to duplicate migration calls.
	migrateErr error
	// closed indicates if the session has been closed.
	closed bool
	// inProgress indicates if a lifecycle operation is in progress.
	inProgress bool
	// exportInProgress distinguishes source export from reset, import and other
	// lifecycle operations. Only export permits an ordinary request to wait.
	exportInProgress bool
	// requestInProgress indicates if a SQL request owns the routine session.
	requestInProgress bool
	// exportRequestPending reserves one request waiting for source export
	// cleanup. It does not grant session ownership. The timestamp is published
	// separately so the disconnect monitor can see the waiter without taking
	// the lifecycle lock.
	exportRequestPending   bool
	exportRequestStartedAt atomic.Int64
	// resetWaiterPending reserves the single reset caller allowed to wait for
	// the current request to finish.
	resetWaiterPending bool
	// operationCancel cancels the active lifecycle operation. It is published
	// together with inProgress while holding the controller lock.
	operationCancel context.CancelFunc
	// cond coordinates lifecycle operations and routine cleanup.
	cond *sync.Cond
	// requestWaitHook is test-only. Production leaves it nil; tests use it to
	// prove a reset reached the request-only admission wait before changing the
	// request or its context.
	requestWaitHook func()
	// operationWaitHook is test-only. It marks the admission wait while an
	// in-flight request still owns the session being exported.
	operationWaitHook func()
	// exportRequestWaitHook is test-only; it observes a request waiting for the
	// source export without allowing it to access the session concurrently.
	exportRequestWaitHook func(context.Context)
	// tryBeginOperationHook is test-only. Production leaves it nil; tests use
	// it to pause a failed optimistic admission attempt.
	tryBeginOperationHook func()
	// the id of goroutine that executes the migration
	goroutineID uint64
}

func newMigrateController() *migrateController {
	mc := &migrateController{}
	mc.cond = sync.NewCond(&mc.Mutex)
	return mc
}

// waitAndClose is called before the routine is cleaned up. If a lifecycle
// operation is in progress, it waits for that operation to finish and marks
// the routine closed.
func (mc *migrateController) waitAndClose() {
	mc.startClose()
	mc.Lock()
	defer mc.Unlock()
	for mc.inProgress {
		mc.cond.Wait()
	}
}

// startClose seals lifecycle admission and cancels the active operation. It
// does not wait, so connection-liveness control paths can remain independent
// of the operation they are stopping.
func (mc *migrateController) startClose() {
	mc.Lock()
	mc.closed = true
	cancel := mc.operationCancel
	mc.cond.Broadcast()
	mc.Unlock()
	if cancel != nil {
		cancel()
	}
}

// beginOperation starts a lifecycle operation unless the routine is closed or
// another operation is already running.
func (mc *migrateController) beginOperation() bool {
	_, ok := mc.beginOperationWithContext(context.Background())
	return ok
}

// beginOperationWithContext starts a cancelable lifecycle operation. A waiting
// caller is released by operation completion, routine close, or its own
// context cancellation.
func (mc *migrateController) beginOperationWithContext(ctx context.Context) (context.Context, bool) {
	return mc.beginOperationWithKind(ctx, false)
}

func (mc *migrateController) beginExportWithContext(ctx context.Context) (context.Context, bool) {
	return mc.beginOperationWithKind(ctx, true)
}

func (mc *migrateController) beginOperationWithKind(ctx context.Context, export bool) (context.Context, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	stopWakeup := context.AfterFunc(ctx, func() {
		mc.Lock()
		mc.cond.Broadcast()
		mc.Unlock()
	})
	defer stopWakeup()

	mc.Lock()
	defer mc.Unlock()
	waitNotified := false
	for (mc.inProgress || mc.requestInProgress) && !mc.closed && ctx.Err() == nil {
		if !waitNotified && mc.operationWaitHook != nil {
			waitNotified = true
			mc.operationWaitHook()
		}
		mc.cond.Wait()
	}
	operationCtx, ok := mc.startOperationLocked(ctx)
	if ok {
		mc.exportInProgress = export
	}
	return operationCtx, ok
}

// beginOperationAfterRequestWithContext starts a lifecycle operation after an
// already-running request finishes. Unlike beginOperationWithContext, it does
// not queue behind another lifecycle operation: reset-session must preserve
// the existing lifecycle-conflict fail-fast behavior.
func (mc *migrateController) beginOperationAfterRequestWithContext(ctx context.Context) (context.Context, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	stopWakeup := context.AfterFunc(ctx, func() {
		mc.Lock()
		mc.cond.Broadcast()
		mc.Unlock()
	})
	defer stopWakeup()

	mc.Lock()
	defer mc.Unlock()
	if mc.requestInProgress && !mc.inProgress {
		if mc.resetWaiterPending {
			return nil, false
		}
		mc.resetWaiterPending = true
		defer func() {
			if mc.resetWaiterPending {
				mc.resetWaiterPending = false
				mc.cond.Broadcast()
			}
		}()
	}
	waitNotified := false
	for mc.requestInProgress && !mc.inProgress && !mc.closed && ctx.Err() == nil {
		if !waitNotified && mc.requestWaitHook != nil {
			waitNotified = true
			mc.requestWaitHook()
		}
		mc.cond.Wait()
	}
	operationCtx, ok := mc.startOperationLocked(ctx)
	if ok {
		mc.resetWaiterPending = false
	}
	return operationCtx, ok
}

// tryBeginOperation starts a lifecycle operation only if it can proceed
// immediately.
func (mc *migrateController) tryBeginOperation() bool {
	_, ok := mc.tryBeginOperationWithContext(context.Background())
	return ok
}

func (mc *migrateController) tryBeginOperationWithContext(ctx context.Context) (context.Context, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	mc.Lock()
	operationCtx, ok := mc.startOperationLocked(ctx)
	hook := mc.tryBeginOperationHook
	mc.Unlock()
	if !ok && hook != nil {
		hook()
	}
	return operationCtx, ok
}

func (mc *migrateController) startOperationLocked(ctx context.Context) (context.Context, bool) {
	if mc.closed || ctx.Err() != nil {
		return nil, false
	}
	if mc.inProgress || mc.requestInProgress {
		return nil, false
	}
	// This load linearizes admission against the KILL atomic swap. An
	// overlapping operation that observed false was already admitted.
	if mc.cancelled.Load() {
		return nil, false
	}
	operationCtx, cancel := context.WithCancel(ctx)
	mc.goroutineID = GetRoutineId()
	mc.inProgress = true
	mc.operationCancel = cancel
	return operationCtx, true
}

// tryBeginRequest acquires the routine session for a request only when no
// lifecycle operation is active. Requests never wait here: if reset or
// migration already owns the routine, the caller must fail before reading the
// session.
func (mc *migrateController) tryBeginRequest() bool {
	mc.Lock()
	defer mc.Unlock()
	return mc.tryBeginRequestLocked()
}

// beginRequestWithContext preserves fail-fast admission for reset/import and
// concurrent requests. A source export is different: after the Proxy abandons
// migration it can resume the old backend before the export has finished
// handling cancellation. Wait for endOperation, not merely operationCtx.Done,
// so that the request never overlaps the export's session access.
func (mc *migrateController) beginRequestWithContext(ctx context.Context) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	mc.Lock()
	defer mc.Unlock()
	if ctx.Err() != nil {
		return false
	}
	if mc.exportRequestPending {
		return false
	}
	if !mc.inProgress || !mc.exportInProgress || mc.closed || mc.requestInProgress {
		return mc.tryBeginRequestLocked()
	}
	mc.exportRequestPending = true
	mc.exportRequestStartedAt.Store(clientRequestClockValue(time.Now()))
	defer func() {
		mc.exportRequestPending = false
		mc.exportRequestStartedAt.Store(0)
	}()
	// Keep the ordinary request fast path free of timers and wakeup callbacks.
	waitCtx, cancel := context.WithTimeoutCause(ctx, migrationRequestWaitTimeout, context.DeadlineExceeded)
	defer cancel()
	stopWakeup := context.AfterFunc(waitCtx, func() {
		mc.Lock()
		mc.cond.Broadcast()
		mc.Unlock()
	})
	defer stopWakeup()
	if mc.exportRequestWaitHook != nil {
		mc.exportRequestWaitHook(waitCtx)
	}
	for mc.inProgress && mc.exportInProgress && !mc.closed && waitCtx.Err() == nil {
		mc.cond.Wait()
	}
	if waitCtx.Err() != nil {
		return false
	}
	// Release the reservation under the same lock before acquiring the
	// request, so no other caller can take the session between the two.
	mc.exportRequestPending = false
	return mc.tryBeginRequestLocked()
}

func (mc *migrateController) tryBeginRequestLocked() bool {
	if mc.closed || mc.inProgress || mc.requestInProgress || mc.exportRequestPending {
		return false
	}
	mc.requestInProgress = true
	return true
}

func (mc *migrateController) endRequest() {
	mc.Lock()
	defer mc.Unlock()
	mc.requestInProgress = false
	mc.cond.Broadcast()
}

// endOperation completes a lifecycle operation and wakes a routine waiting
// to close.
func (mc *migrateController) endOperation() {
	mc.Lock()
	defer mc.Unlock()
	if mc.operationCancel != nil {
		mc.operationCancel()
		mc.operationCancel = nil
	}
	mc.inProgress = false
	mc.exportInProgress = false
	mc.goroutineID = 0
	mc.cond.Broadcast()
}

func (mc *migrateController) getGoroutineId() uint64 {
	mc.Lock()
	defer mc.Unlock()
	return mc.goroutineID
}

// The normal migration path restores both typed snapshots. Older sources
// may send evaluated user variables and a journal of system assignments.
// Never re-run user expressions, subqueries or side effects from that journal.
func migrationSystemSet(ctx context.Context, ses *Session, sql string) (*tree.SetVar, error) {
	stmt, err := mysql.ParseOneWithSQLMode(ctx, sql, parserLowerCaseTableNames(ses), sessionSQLModeForParser(ses))
	if err != nil {
		return nil, err
	}
	set, ok := stmt.(*tree.SetVar)
	if !ok {
		stmt.Free()
		return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	filtered := set.Assignments[:0]
	for _, assignment := range set.Assignments {
		if !assignment.System && !assignment.SetNames && !IsGlobalSetAssignment(assignment) {
			continue
		}
		// The user snapshot only records final values. Even a bare @var
		// may have changed since this system assignment was evaluated.
		if RequiresSetMigrationSnapshot(assignment) {
			stmt.Free()
			return nil, moerr.GetOkExpectedNotSafeToStartTransfer()
		}
		filtered = append(filtered, assignment)
	}
	set.Assignments = filtered
	return set, nil
}

// IsGlobalSetAssignment identifies the account-wide scope in a SET list.
func IsGlobalSetAssignment(assignment *tree.VarAssignmentExpr) bool {
	return assignment.Global || assignment.TxnScope == tree.TransactionScopeGlobal
}

// RequiresSetMigrationSnapshot reports whether an assignment would write
// account state, evaluate differently on replay, or reinstall an override.
func RequiresSetMigrationSnapshot(assignment *tree.VarAssignmentExpr) bool {
	if IsGlobalSetAssignment(assignment) {
		return true
	}
	if scope, ok := transactionIsolationAssignmentScope(assignment); ok && scope == tree.TransactionScopeNext {
		return true
	}
	if assignment.SetNames {
		charset, literal := assignment.Value.(*tree.NumVal)
		if !literal {
			return true
		}
		// Only utf8mb4 reads a configurable session default without COLLATE.
		return assignment.Reserved == nil &&
			collation.CanonicalCharsetName(strings.TrimSpace(charset.String())) == "utf8mb4"
	}
	if _, isDefault := assignment.Value.(*tree.DefaultVal); isDefault {
		// Other system variables with a definition use its constant default.
		name := canonicalSystemVariableName(assignment.Name)
		_, defined := gSysVarsDefs[name]
		return !assignment.System || !defined ||
			isTransactionReadOnlySystemVariable(name) || isTransactionIsolationSystemVariable(name)
	}
	if scope, ok := transactionReadOnlyAssignmentScope(assignment); ok && scope == tree.TransactionScopeSession {
		switch value := assignment.Value.(type) {
		case *tree.NumVal, *tree.StrVal:
			return false
		case *tree.UnresolvedName:
			// The parser represents the literal OFF as an unqualified name.
			return value.Star || value.NumParts != 1 || !strings.EqualFold(value.ColName(), "off")
		default:
			return true
		}
	}
	return !migrationReplayableSetValue(assignment.Value, !assignment.System)
}

func migrationReplayableSetValue(expr tree.Expr, allowUserReads bool) bool {
	switch e := expr.(type) {
	case *tree.NumVal, *tree.StrVal, *tree.UnresolvedName:
		return true
	case *tree.VarExpr:
		// Fresh login can change inherited system variables. User reads in
		// user assignments are replayable in the full, ordered raw journal.
		return allowUserReads && !e.System
	case *tree.ParenExpr:
		return migrationReplayableSetValue(e.Expr, allowUserReads)
	case *tree.UnaryExpr:
		return migrationReplayableSetValue(e.Expr, allowUserReads)
	case *tree.BinaryExpr:
		return migrationReplayableSetValue(e.Left, allowUserReads) && migrationReplayableSetValue(e.Right, allowUserReads)
	case *tree.CastExpr:
		return migrationReplayableSetValue(e.Expr, allowUserReads)
	case *tree.FuncExpr:
		ref, ok := e.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok || ref.NumParts != 1 || ref.Star || e.Type != tree.FUNC_TYPE_DEFAULT ||
			e.AggType != 0 || e.WindowSpec != nil || len(e.OrderBy) != 0 {
			return false
		}
		name := strings.ToLower(ref.ColName())
		if !slices.Contains([]string{
			"abs", "ceil", "floor", "round", "length", "lower", "upper",
			"concat", "concat_ws", "coalesce", "if", "ifnull", "replace",
			"substr", "substring", "trim", "ltrim", "rtrim", "repeat",
		}, name) {
			return false
		}
		for _, arg := range e.Exprs {
			if !migrationReplayableSetValue(arg, allowUserReads) {
				return false
			}
		}
		return true
	default:
		return false
	}
}
