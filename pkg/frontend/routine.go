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
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

type holder[T any] struct {
	value T
}

var clientRequestClockOrigin = time.Now()

func clientRequestClockValue(now time.Time) int64 {
	// Reserve zero as the inactive sentinel.
	return now.Sub(clientRequestClockOrigin).Nanoseconds() + 1
}

// Routine handles requests.
// Read requests from the IOSession layer,
// use the executor to handle requests, and response them.
type Routine struct {
	//protocol layer
	protocol atomic.Pointer[holder[MysqlRrWr]]

	cancelRoutineCtx  context.Context
	cancelRoutineFunc context.CancelFunc
	cancelRequestFunc context.CancelFunc
	// Only KILL QUERY can wake a standalone SLEEP without canceling the request.
	sleepInterrupt chan struct{}

	parameters *config.FrontendParameters

	ses *Session

	closeOnce sync.Once

	inProcessRequest bool
	// Set under mu only when a proxy reset overtakes request completion.
	resetWaiter chan struct{}
	// terminalRetired fences requests on a connection retired by the TCP probe.
	terminalRetired  atomic.Bool
	requestStartedAt atomic.Int64
	closing          atomic.Bool

	cancelled atomic.Bool

	proxyCheckoutAllowed atomic.Bool

	connectionBeCounted atomic.Bool

	mu sync.Mutex

	// the id of goroutine that executes the request
	goroutineID uint64

	restricted atomic.Uint64

	expired atomic.Bool

	printInfoOnce bool

	mc *migrateController
}

func (rt *Routine) needPrintSessionInfo() bool {
	if rt.printInfoOnce {
		rt.printInfoOnce = false
		return true
	}
	return false
}

func restrictedBit(val bool) uint64 {
	if val {
		return 1
	}
	return 0
}

func (rt *Routine) setResricted(val bool) {
	for {
		old := rt.restricted.Load()
		next := ((old>>1)+1)<<1 | restrictedBit(val)
		if rt.restricted.CompareAndSwap(old, next) {
			return
		}
	}
}

func (rt *Routine) isRestricted() bool {
	return rt.restricted.Load()&1 == 1
}

func (rt *Routine) restrictedEpoch() uint64 {
	return rt.restricted.Load() >> 1
}

// applyRestricted updates the status observed by an authentication snapshot
// only if no newer account status update happened in the meantime.
func (rt *Routine) applyRestricted(val bool, epoch uint64) {
	for {
		old := rt.restricted.Load()
		if old>>1 != epoch {
			return
		}
		next := old&^1 | restrictedBit(val)
		if rt.restricted.CompareAndSwap(old, next) {
			return
		}
	}
}

// beginRestrictedRefresh atomically snapshots the current restriction state
// and records a fresh epoch for the authentication attempt.
func (rt *Routine) beginRestrictedRefresh() (bool, uint64) {
	for {
		old := rt.restricted.Load()
		next := ((old >> 1) + 1) << 1
		if rt.restricted.CompareAndSwap(old, next) {
			return old&1 == 1, next >> 1
		}
	}
}

func (rt *Routine) setExpired(val bool) {
	rt.expired.Store(val)
}

func (rt *Routine) isExpired() bool {
	return rt.expired.Load()
}

func (rt *Routine) increaseCount(counter func()) {
	if rt.connectionBeCounted.CompareAndSwap(false, true) {
		if counter != nil {
			counter()
		}
	}
}

func (rt *Routine) decreaseCount(counter func()) {
	if rt.connectionBeCounted.CompareAndSwap(true, false) {
		if counter != nil {
			counter()
		}
	}
}

func (rt *Routine) setCancelled(b bool) bool {
	return rt.cancelled.Swap(b)
}

func (rt *Routine) isCancelled() bool {
	return rt.cancelled.Load()
}

// shouldCloseConnection reports whether the connection lifecycle itself has
// been cancelled. Request-scoped deadlines must not close an otherwise healthy
// connection after a long-running request completes successfully.
func (rt *Routine) shouldCloseConnection() bool {
	if rt.isCancelled() {
		return true
	}
	routineCtx := rt.getCancelRoutineCtx()
	return routineCtx != nil && context.Cause(routineCtx) != nil
}

func (rt *Routine) setInProcessRequest(b bool) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	// A silent COM_STMT_CLOSE may arrive while the proxy is exporting the
	// session. Wait without holding rt.mu so cancellation and cleanup can run.
	for b && rt.mc != nil && rt.mc.inProgress.Load() {
		rt.mu.Unlock()
		rt.mc.waitUntilIdle()
		rt.mu.Lock()
	}
	if b && rt.terminalRetired.Load() {
		return false
	}
	rt.inProcessRequest = b
	if b {
		rt.requestStartedAt.Store(clientRequestClockValue(time.Now()))
	} else {
		rt.requestStartedAt.Store(0)
		if rt.resetWaiter != nil {
			close(rt.resetWaiter)
			rt.resetWaiter = nil
		}
	}
	return true
}

func (rt *Routine) isTerminalRetired() bool {
	return rt.terminalRetired.Load()
}

func (rt *Routine) activeRequestStartedAt() int64 {
	if rt.closing.Load() {
		return 0
	}
	return rt.requestStartedAt.Load()
}

func (rt *Routine) requestRunningLongerThan(nowValue int64, minimum time.Duration) bool {
	startedAt := rt.activeRequestStartedAt()
	if startedAt == 0 {
		return false
	}
	return nowValue-startedAt >= minimum.Nanoseconds()
}

// execCallbackInProcessRequestOnly denotes if inProcessRequest is true,
// then the callback will be called.
// It has used the mutex.
func (rt *Routine) execCallbackBasedOnRequest(want bool, callback func()) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.inProcessRequest == want {
		if callback != nil {
			callback()
		}
	}
}

func (rt *Routine) releaseRoutineCtx() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.cancelRoutineFunc != nil {
		rt.cancelRoutineFunc()
	}
}

func (rt *Routine) getCancelRoutineCtx() context.Context {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.cancelRoutineCtx
}

func (rt *Routine) getProtocol() MysqlRrWr {
	return rt.protocol.Load().value
}

func (rt *Routine) getConnectionID() uint32 {
	return rt.getProtocol().GetU32(CONNID)
}

func (rt *Routine) getGoroutineId() uint64 {
	if rt.goroutineID == 0 {
		rt.goroutineID = GetRoutineId()
	}
	return rt.goroutineID
}

func (rt *Routine) getParameters() *config.FrontendParameters {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.parameters
}

func (rt *Routine) setSession(ses *Session) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.ses = ses
}

func (rt *Routine) getSession() *Session {
	if rt == nil {
		return nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.ses
}

func (rt *Routine) setCancelRequestFunc(cf context.CancelFunc) {
	rt.mu.Lock()
	rt.cancelRequestFunc = cf
	closing := rt.closing.Load()
	rt.mu.Unlock()
	if closing && cf != nil {
		cf()
	}
}

func (rt *Routine) cancelRequestCtx() {
	rt.mu.Lock()
	cancel := rt.cancelRequestFunc
	rt.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// beginClose seals new lifecycle work and cancels current request/lifecycle
// contexts. It does not wait for operations to finish, but it may wait for
// their mutexes. Resource cleanup remains owned by cleanup's closeOnce path.
func (rt *Routine) beginClose() {
	rt.mu.Lock()
	rt.closing.Store(true)
	cancelRequest := rt.cancelRequestFunc
	rt.mu.Unlock()

	if cancelRequest != nil {
		cancelRequest()
	}
	rt.mc.startClose()
}

// tryBeginCloseForRequest preserves the legacy close semantics without waiting
// for a routine or lifecycle lock in the liveness monitor. A stale snapshot
// must not apply a previous request's age to a later request.
func (rt *Routine) tryBeginCloseForRequest(nowValue int64, minimum time.Duration) bool {
	if !rt.mu.TryLock() {
		return false
	}
	startedAt := rt.requestStartedAt.Load()
	if rt.closing.Load() || !rt.inProcessRequest || startedAt == 0 || nowValue-startedAt < minimum.Nanoseconds() {
		rt.mu.Unlock()
		return false
	}
	cancelOperation, ok := rt.mc.tryStartClose()
	if !ok {
		rt.mu.Unlock()
		return false
	}
	rt.closing.Store(true)
	cancelRequest := rt.cancelRequestFunc
	rt.mu.Unlock()
	if cancelRequest != nil {
		cancelRequest()
	}
	if cancelOperation != nil {
		cancelOperation()
	}
	return true
}

// retireTerminalConnection seals request admission only when no migration or
// reset operation is in progress. A busy routine or operation retains
// ownership; the monitor can retry on its next pass. Cleanup remains with
// Closed.
func (rt *Routine) retireTerminalConnection() bool {
	if !rt.mu.TryLock() {
		return false
	}
	if rt.closing.Load() || !rt.inProcessRequest || !rt.mc.tryStartCloseWhenIdle() {
		rt.mu.Unlock()
		return false
	}
	rt.terminalRetired.Store(true)
	rt.closing.Store(true)
	cancelRequest := rt.cancelRequestFunc
	rt.mu.Unlock()
	if cancelRequest != nil {
		cancelRequest()
	}
	return true
}

func (rt *Routine) getCleanupContext() context.Context {
	if ses := rt.getSession(); ses != nil {
		if txnHandler := ses.GetTxnHandler(); txnHandler != nil {
			if ctx := txnHandler.GetTxnCtx(); ctx != nil {
				return ctx
			}
		}
	}
	return context.Background()
}

func (rt *Routine) handleRequest(req *Request) error {
	if req.cmd == COM_RESET_CONNECTION || req.cmd == COM_CHANGE_USER {
		return rt.handleSessionCommand(req)
	}
	var err error
	var resp *Response

	ses := rt.getSession()

	execCtx := ExecCtx{
		ses:              ses,
		clientSQLRequest: req.cmd == COM_QUERY || req.cmd == COM_STMT_PREPARE || req.cmd == COM_STMT_EXECUTE,
	}
	defer execCtx.Close()
	v2.StartHandleRequestCounter.Inc()
	defer func() {
		v2.EndHandleRequestCounter.Inc()
	}()

	reqBegin := time.Now()
	routineCtx := rt.getCancelRoutineCtx()

	parameters := rt.getParameters()
	//all offspring related to the request inherit the txnCtx
	cancelRequestCtx, cancelRequestFunc := context.WithTimeoutCause(ses.GetTxnHandler().GetTxnCtx(), parameters.SessionTimeout.Duration, moerr.CauseHandleRequest)
	rt.setCancelRequestFunc(cancelRequestFunc)
	ses.EnterFPrint(FPHandleRequest)
	defer ses.ExitFPrint(FPHandleRequest)

	if rt.needPrintSessionInfo() {
		ses.Debug(routineCtx, "mo received first request")
	}

	tenant := ses.GetTenantInfo()
	nodeCtx := cancelRequestCtx
	if ses.getRoutineManager().baseService != nil {
		nodeCtx = context.WithValue(cancelRequestCtx, defines.NodeIDKey{}, ses.getRoutineManager().baseService.ID())
	}
	tenantCtx := defines.AttachAccount(nodeCtx, ses.executionAccountID(tenant.GetTenantID()), tenant.GetUserID(), tenant.GetDefaultRoleID())

	rt.increaseCount(func() {
		metric.ConnectionCounter(ses.GetTenantInfo().GetTenant(), ses.GetTenantInfo().GetTenantID()).Inc()
	})

	execCtx.reqCtx = tenantCtx
	ses.beginResponseAccounting()
	responseAccountingOpen := true
	defer func() {
		if recovered := recover(); recovered != nil {
			if responseAccountingOpen {
				accountingCtx := requestFinalizationContext(&execCtx, tenantCtx)
				ses.finishResponseAccounting(
					accountingCtx,
					moerr.ConvertPanicError(accountingCtx, recovered),
					true,
				)
			}
			panic(recovered)
		}
	}()
	if resp, err = ExecRequest(ses, &execCtx, req); err != nil {
		err = moerr.AttachCause(tenantCtx, err)
		if !skipClientQuit(err.Error()) {
			ses.Error(tenantCtx,
				"Failed to execute request",
				zap.Error(err))
		}
	}

	if resp != nil {
		if err = rt.getProtocol().WriteResponse(tenantCtx, resp); err != nil {
			err = moerr.AttachCause(tenantCtx, err)
			if resp.isIssue3482 {
				ses.Error(tenantCtx,
					"Failed to send response",
					zap.String("response", fmt.Sprintf("%v", resp)),
					zap.String("load local ", resp.loadLocalFile),
					zap.Error(err))
			} else {
				ses.Error(tenantCtx,
					"Failed to send response",
					zap.String("response", fmt.Sprintf("%v", resp)),
					zap.Error(err))
			}
		}
		if resp.isIssue3482 {
			ses.Infof(tenantCtx, "load local '%s' exec failed. response error success", resp.loadLocalFile)
		}
	}
	responseFailed := err != nil
	responseErr := err
	if resp != nil && resp.category == ErrorResponse {
		responseFailed = true
		if execErr, ok := resp.data.(error); ok && execErr != nil {
			responseErr = execErr
		}
	}
	ses.finishResponseAccounting(
		requestFinalizationContext(&execCtx, tenantCtx),
		responseErr,
		responseFailed,
	)
	responseAccountingOpen = false

	ses.Debugf(tenantCtx, "the time of handling the request %s", time.Since(reqBegin).String())

	cancelRequestFunc()

	// A completed request may have run longer than an observability threshold,
	// but only connection-lifecycle cancellation should retire the connection.
	if rt.shouldCloseConnection() {
		rt.decreaseCount(func() {
			metric.ConnectionCounter(ses.GetTenantInfo().GetTenant(), ses.GetTenantInfo().GetTenantID()).Dec()
		})

		//ensure cleaning the transaction
		ses.Error(tenantCtx, "rollback the txn.",
			zap.Error(context.Cause(rt.getCancelRoutineCtx())),
			zap.Bool("routine cancelled", rt.isCancelled()))
		tempExecCtx := ExecCtx{
			reqCtx: rt.getCleanupContext(),
			ses:    ses,
			txnOpt: FeTxnOption{byRollback: true},
		}
		defer tempExecCtx.Close()
		err = ses.GetTxnHandler().Rollback(&tempExecCtx)
		if err != nil {
			ses.Error(tenantCtx,
				"Failed to rollback txn",
				zap.Error(err))
		}

		//close the network connection
		proto := rt.getProtocol()
		if proto != nil {
			proto.Close()
		}
	}

	return err
}

func requestFinalizationContext(execCtx *ExecCtx, fallback context.Context) context.Context {
	if execCtx != nil && execCtx.reqCtx != nil {
		return execCtx.reqCtx
	}
	return fallback
}

// killQuery if there is a running query, just cancel it.
func (rt *Routine) killQuery(killMyself bool, statementId string) {
	if !killMyself {
		rt.mu.Lock()
		interrupt, cancel := rt.sleepInterrupt, rt.cancelRequestFunc
		if interrupt != nil {
			select {
			case interrupt <- struct{}{}:
			default: // repeated kill of this statement
			}
		}
		rt.mu.Unlock()
		if interrupt == nil && cancel != nil {
			cancel()
		}
		//2.update execute state
		ses := rt.getSession()
		if ses != nil {
			ses.SetQueryInExecute(false)
		}
	}
}

// killConnection close the network connection
// myself: true -- the client kill itself.
// myself: false -- the client kill another connection.
func (rt *Routine) killConnection(killMyself bool) {
	//Case 1: kill the connection itself. Do not close the network connection here.
	//label the connection with the cancelled tag
	//if it was cancelled, do nothing
	if rt.setCancelled(true) {
		return
	}
	rt.closeConnection(killMyself)
}

func (rt *Routine) consumeProxyCheckout() bool {
	return rt.proxyCheckoutAllowed.Swap(false)
}

func (rt *Routine) allowProxyCheckout() {
	rt.proxyCheckoutAllowed.Store(true)
}

// closeConnection closes a connection already claimed as cancelled.
func (rt *Routine) closeConnection(killMyself bool) {
	//Case 2: kill another connection. Close the network here.
	//    if the connection is processing the request, the response may be dropped.
	//    if the connection is not processing the request, it has no effect.
	if !killMyself {
		//If it is in processing the request, cancel the root context of the connection.
		//At the same time, it cancels all the contexts
		//(includes the request context) derived from the root context.
		//After the context is cancelled. In handleRequest, the network
		//will be closed finally.
		rt.releaseRoutineCtx()

		//If it is in processing the request, it responds to the client normally
		//before closing the network to avoid the mysql client to be hung.
		closeConn := func() {
			//If it is not in processing the request, just close the network
			proto := rt.getProtocol()
			if proto != nil {
				proto.Close()
			}
		}

		rt.execCallbackBasedOnRequest(false, closeConn)
	}
}

// cleanup When the io is closed, the cleanup will be called in callback Closed().
// cleanup releases the resources only once.
// both the client and the server can close the connection.
func (rt *Routine) cleanup() {
	//step 1: cancel the query if there is a running query.
	//step 2: close the connection.
	rt.closeOnce.Do(func() {
		// Seal and cancel before waiting for lifecycle operations to finish.
		rt.beginClose()
		rt.mc.waitAndClose()
		rt.killQuery(false, "")

		var txnMeta string
		ses := rt.getSession()
		//step A: rollback the txn
		if ses != nil {
			ses.EnterFPrint(FPCleanup)
			defer ses.ExitFPrint(FPCleanup)
			tempExecCtx := ExecCtx{
				reqCtx: rt.getCleanupContext(),
				ses:    ses,
				txnOpt: FeTxnOption{byRollback: true},
			}
			defer tempExecCtx.Close()
			txnHandler := ses.GetTxnHandler()
			err := txnHandler.Rollback(&tempExecCtx)
			if err != nil {
				ses.Error(tempExecCtx.reqCtx,
					"Failed to rollback txn",
					zap.Error(err))
			}
			if txnHandler != nil && txnHandler.GetTxn() != nil {
				txnOp := txnHandler.GetTxn()
				txnMeta = txnOp.Txn().DebugString()
			}
			ses.Info(tempExecCtx.reqCtx, "routine cleanup", zap.Uint64("routine go id", rt.goroutineID), zap.String("last txnMeta", txnMeta))
		} else {
			logutil.Info("routine cleanup without session", zap.Uint64("routine go id", rt.goroutineID))
		}

		//step B: cancel the root context of the connection.
		//At the same time, it cancels all the contexts
		//(includes the request context) derived from the root context.
		rt.releaseRoutineCtx()

		//step C: clean protocol
		rt.getProtocol().Close()
		rt.protocol.Store(&holder[MysqlRrWr]{})

		//step D: release the resources related to the session
		if ses != nil {
			ses.Close()
			rt.ses = nil
		}
	})
}

// After lifecycle admission, pair with setInProcessRequest under rt.mu.
// Earlier requests must drain before we read any session state. Later ones
// wait for endOperation, including during policy checks and snapshot encoding.
func (rt *Routine) idleSessionForLifecycle() (*Session, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.inProcessRequest {
		return nil, moerr.GetOkExpectedMigrationPreparedState()
	}
	return rt.ses, nil
}

func (rt *Routine) migrateConnectionTo(ctx context.Context, req *query.MigrateConnToRequest) error {
	operationCtx, ok := rt.mc.beginOperationWithContext(ctx)
	if !ok {
		if ctx != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
		}
		return moerr.NewInternalErrorNoCtx("cannot start migrate as routine has been closed")
	}
	defer rt.mc.endOperation()

	if rt.mc.migrateDone {
		return rt.mc.migrateErr
	}
	ses, err := rt.idleSessionForLifecycle()
	if err != nil {
		return err
	}
	ses.UpdateDebugString()
	rt.mc.migrateErr = Migrate(operationCtx, ses, req)
	rt.mc.migrateDone = true
	return rt.mc.migrateErr
}

func (rt *Routine) migrateConnectionFrom(resp *query.MigrateConnFromResponse) error {
	return rt.migrateConnectionFromWithContext(rt.getCancelRoutineCtx(), &query.MigrateConnFromRequest{}, resp)
}

func (rt *Routine) migrateConnectionFromWithContext(
	ctx context.Context,
	req *query.MigrateConnFromRequest,
	resp *query.MigrateConnFromResponse,
) error {
	operationCtx, ok := rt.mc.beginOperationWithContext(ctx)
	if !ok {
		if ctx != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
		}
		return moerr.NewInternalErrorNoCtx("cannot migrate from a routine that has been closed")
	}
	defer rt.mc.endOperation()

	ses, err := rt.idleSessionForLifecycle()
	if err != nil {
		return err
	}
	if cause := context.Cause(operationCtx); cause != nil {
		return cause
	}
	if req.Action == query.MigrateConnFromAction_MigrateConnFromEnableUserLevelLockRelease {
		ses.userLevelLocksMigrated = false
		return nil
	}
	// A switched session or an unreported rollback cannot be replayed on another CN.
	if ses.executionAccount.Load() != nil || ses.accountRollbackPending.Load() {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	// Migration replays login capabilities. Keep an altered connection on
	// this CN until its client restores the original negotiation.
	if h := rt.protocol.Load(); h != nil {
		if mp, ok := h.value.(*MysqlProtocolImpl); ok && mp.IsEstablished() &&
			mp.GetCapability()&CLIENT_MULTI_STATEMENTS != mp.loginMultiStatements {
			return moerr.GetOkExpectedNotSafeToStartTransfer()
		}
	}
	// An explicit table lock is owned by this CN until UNLOCK or disconnect.
	if ses.tableLocks.Load() != nil {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	if states := function.UserLevelLocksForMigration(ses.proc); len(states) > 0 {
		return moerr.NewInternalErrorNoCtx("cannot migrate connection while user-level locks are held")
	}
	if req.Action == query.MigrateConnFromAction_MigrateConnFromSkipUserLevelLockRelease {
		if _, err := exportMigrationSnapshot(ses, false); err != nil {
			return err
		}
		ses.userLevelLocksMigrated = true
		return nil
	}
	// Foreign connections (esql_tvf/sql_tvf and ENGINE=ESQL|SQL scans) are
	// session-CN-local: neither the pools/transports nor the handle->conn map
	// migrate, so a transferred client would keep handle strings that resolve
	// to nothing on the target. Fail closed like pending long-data below;
	// the client can disconnect its handles and retry.
	if ses.hasForeignConns() {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	roleState := migrationRoleState(ses)
	if roleState == nil {
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	prepared, err := exportMigrationPrepares(ses)
	if err != nil {
		return err
	}
	if len(prepared) != 0 {
		// Check for policy publication since prepare using the source identity.
		roleCtx := defines.AttachAccount(operationCtx, roleState.AccountID, roleState.UserID, roleState.PrimaryRoleID)
		rules, err := captureRoleRuleCache(roleCtx, ses)
		if err != nil {
			return err
		}
		if len(rules.first) != 0 {
			return moerr.GetOkExpectedMigrationPolicyChanged()
		}
	}
	snapshot, err := exportMigrationSnapshot(ses, req.UserDefinedVarsSupported)
	if err != nil {
		return err
	}
	resp.UserDefinedVars = snapshot
	resp.PrepareStmts = prepared
	resp.RoleState = roleState
	resp.UserLevelLockReleaseSupported = true
	resp.DB = ses.GetDatabaseName()
	resp.LastAffectedRows = ses.GetLastAffectedRows()
	if cause := context.Cause(operationCtx); cause != nil {
		return cause
	}
	return nil
}

func (rt *Routine) resetSession(baseServiceID string, resp *query.ResetSessionResponse) error {
	return rt.resetSessionWithContext(rt.getCancelRoutineCtx(), baseServiceID, resp)
}

// The proxy can receive the last response before Handler finishes using the
// session. Lifecycle admission blocks the next request and admits just one
// reset, so only the current request can signal this waiter.
func (rt *Routine) sessionForReset(ctx context.Context) (*Session, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !rt.inProcessRequest {
		return rt.ses, nil
	}
	// Only wait within the caller's reset budget. Local callers without a
	// deadline retain the immediate busy response.
	if _, bounded := ctx.Deadline(); !bounded {
		return nil, moerr.GetOkExpectedMigrationPreparedState()
	}
	done := make(chan struct{})
	rt.resetWaiter = done
	rt.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
	}
	rt.mu.Lock()
	rt.resetWaiter = nil
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	return rt.ses, nil
}

func (rt *Routine) resetSessionWithContext(
	ctx context.Context,
	baseServiceID string,
	resp *query.ResetSessionResponse,
) error {
	operationCtx, ok := rt.mc.tryBeginOperationWithContext(ctx)
	if !ok {
		if ctx != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
		}
		return moerr.NewInternalErrorNoCtx("cannot reset session as routine is closed or busy")
	}
	defer rt.mc.endOperation()
	if cause := context.Cause(operationCtx); cause != nil {
		return cause
	}
	rt.proxyCheckoutAllowed.Store(false)

	// Reset rolls back and closes the old session. A silent command may
	// still be using its transaction even after the proxy has seen QUIT.
	oldSession, err := rt.sessionForReset(operationCtx)
	if err != nil {
		return err
	}

	// create a new session with a new context.
	cancelCtx := rt.getCancelRoutineCtx()
	cancelCtx = context.WithValue(cancelCtx, defines.NodeIDKey{}, baseServiceID)

	// before create new session, we should reset the database on the protocol.
	protocol := rt.getProtocol()
	previousDB := protocol.GetStr(DBNAME)
	protocol.SetStr(DBNAME, "")

	newSession := NewSession(cancelCtx, baseServiceID, protocol, nil)
	resetCommitted := false
	defer func() {
		if !resetCommitted {
			protocol.SetStr(DBNAME, previousDB)
			// The protocol still belongs to the old routine/session on this
			// path. Release the speculative session without closing the
			// connection.
			newSession.ReserveConn()
			newSession.Close()
		}
	}()

	// reset the old and new session.
	if err := newSession.reset(operationCtx, oldSession); err != nil {
		return err
	}

	// some cleanups in the routine.
	rt.killQuery(false, "")

	// A cached backend returns to its original login settings before reuse.
	if mp, ok := protocol.(*MysqlProtocolImpl); ok {
		mp.m.Lock()
		mp.capability = mp.capability&^CLIENT_MULTI_STATEMENTS | mp.loginMultiStatements
		mp.m.Unlock()
	}

	// reset the new session in other instances.
	protocol.Reset(newSession)
	rt.setSession(newSession)
	newSession.getRoutineManager().sessionManager.AddSession(newSession)
	resetCommitted = true

	// update the password filed in response.
	resp.AuthString = []byte(protocol.GetStr(AuthString))

	return nil
}

// refreshSessionAuthWithContext reauthenticates a cached backend against the
// current catalog before proxy reuse. The candidate session is published only
// after authentication, database validation and old-session cleanup succeed;
// any failure leaves the old protocol/session state untouched.
func (rt *Routine) refreshSessionAuthWithContext(
	ctx context.Context,
	req *query.RefreshSessionAuthRequest,
	resp *query.RefreshSessionAuthResponse,
) error {
	if resp == nil {
		return moerr.NewInvalidInputNoCtx("refresh session authentication response is nil")
	}
	resp.Success = false
	resp.AuthenticationFailed = false
	resp.RequestRejected = false
	rt.proxyCheckoutAllowed.Store(false)

	operationCtx, ok := rt.mc.tryBeginOperationWithContext(ctx)
	if !ok {
		if ctx != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
		}
		return moerr.NewInternalErrorNoCtx("cannot refresh session authentication as routine is closed or busy")
	}
	defer rt.mc.endOperation()
	if cause := context.Cause(operationCtx); cause != nil {
		return cause
	}

	return rt.replaceAuthenticatedSession(operationCtx, req, resp, true)
}

// The wire command already owns the in-flight request. Proxy refreshes
// acquire the lifecycle operation in refreshSessionAuthWithContext.
func (rt *Routine) replaceAuthenticatedSession(operationCtx context.Context, req *query.RefreshSessionAuthRequest, resp *query.RefreshSessionAuthResponse, proxy bool) error {
	oldSession := rt.getSession()
	if oldSession == nil {
		return moerr.NewInternalError(operationCtx, "cannot refresh authentication for a missing session")
	}
	protocolValue := rt.getProtocol()
	if protocolValue == nil {
		return moerr.NewInternalError(operationCtx, "cannot refresh authentication without a protocol")
	}
	protocol, ok := protocolValue.(*MysqlProtocolImpl)
	if !ok {
		return moerr.NewInternalError(operationCtx, "refresh session authentication requires the MySQL wire protocol")
	}
	if req == nil || req.UserInput == "" {
		return moerr.NewInvalidInput(operationCtx, "refresh session authentication requires a user")
	}
	if len(req.Salt) == 0 {
		return moerr.NewInvalidInput(operationCtx, "refresh session authentication requires a salt")
	}

	oldTenant := oldSession.GetTenantInfo()
	routineManager := oldSession.getRoutineManager()
	var oldAccountVersion uint64
	var oldAccountRecorded bool
	if oldTenant != nil && routineManager != nil && routineManager.accountRoutine != nil {
		oldAccountVersion, oldAccountRecorded = routineManager.accountRoutine.routineVersion(
			int64(oldTenant.GetTenantID()), rt)
	}
	previousState := protocol.snapshotSessionState()
	oldRestricted, restrictedEpoch := rt.beginRestrictedRefresh()
	oldExpired := rt.expired.Swap(false)

	candidate := NewSession(rt.getCancelRoutineCtx(), oldSession.GetService(), protocol, nil)
	candidate.inheritConnectionState(oldSession)
	candidate.clientAddr = req.ClientAddress
	candidate.skipAuthFailureRecord = proxy
	candidate.deferAuthRestrictedApply = true
	committed := false
	defer func() {
		if committed {
			return
		}
		// Remove the candidate's registration and restore the previous one under
		// one lock so account status events cannot observe a missing routine.
		if newTenant := candidate.GetTenantInfo(); newTenant != nil &&
			routineManager != nil && routineManager.accountRoutine != nil {
			var oldTenantID int64
			if oldTenant != nil {
				oldTenantID = int64(oldTenant.GetTenantID())
			}
			routineManager.accountRoutine.rollbackRoutineRegistration(
				rt, int64(newTenant.GetTenantID()), oldTenantID, oldAccountVersion, oldAccountRecorded)
		}
		protocol.restoreSessionState(previousState)
		rt.applyRestricted(oldRestricted, restrictedEpoch)
		rt.setExpired(oldExpired)
		candidate.ReserveConn()
		candidate.Close()
	}()

	protocol.beginRefreshSessionAuth(
		candidate,
		req.UserInput,
		req.Database,
		append([]byte(nil), req.AuthResponse...),
		append([]byte(nil), req.Salt...),
	)

	if err := protocol.authenticateUser(operationCtx, candidate); err != nil {
		resp.AuthenticationFailed = isAuthenticationRejected(err)
		resp.RequestRejected = isAuthenticationRequestRejected(err)
		return err
	}
	// Session.AuthenticateUser validates the requested database but does not
	// retain it on the session. Publish it only after authentication succeeds.
	candidate.SetDatabaseName(req.Database)
	if tenant := candidate.GetTenantInfo(); tenant != nil {
		candidate.SetAccountId(tenant.GetTenantID())
	} else {
		return moerr.NewInternalError(operationCtx, "refresh session authentication did not resolve a tenant")
	}
	if req.Interactive {
		if err := candidate.applyInteractiveWaitTimeout(operationCtx); err != nil {
			return err
		}
	}
	packetSize, err := resolveSessionPacketSize(operationCtx, candidate)
	if err != nil {
		return err
	}
	if cause := context.Cause(operationCtx); cause != nil {
		return cause
	}
	if err := oldSession.closeForReset(operationCtx); err != nil {
		return err
	}

	if newTenant := candidate.GetTenantInfo(); oldTenant != nil && newTenant != nil &&
		oldTenant.GetTenantID() != newTenant.GetTenantID() {
		if routineManager != nil && routineManager.accountRoutine != nil {
			routineManager.accountRoutine.deleteRoutine(int64(oldTenant.GetTenantID()), rt)
		}
		if rt.connectionBeCounted.Load() {
			metric.ConnectionCounter(oldTenant.GetTenant(), oldTenant.GetTenantID()).Dec()
			metric.ConnectionCounter(newTenant.GetTenant(), newTenant.GetTenantID()).Inc()
		}
	}
	candidate.applyAuthenticatedRestrictedStatus()
	protocol.resetWithPacketLimit(candidate, packetSize)
	rt.setSession(candidate)
	candidate.getRoutineManager().sessionManager.AddSession(candidate)
	if proxy {
		rt.allowProxyCheckout()
	}
	resp.Success = true
	committed = true
	return nil
}

func NewRoutine(ctx context.Context, protocol MysqlRrWr, parameters *config.FrontendParameters) *Routine {
	ctx = trace.Generate(ctx) // fill span{trace_id} in ctx
	cancelRoutineCtx, cancelRoutineFunc := context.WithCancel(ctx)
	ri := &Routine{
		cancelRoutineCtx:  cancelRoutineCtx,
		cancelRoutineFunc: cancelRoutineFunc,
		parameters:        parameters,
		printInfoOnce:     true,
		mc:                newMigrateController(),
		goroutineID:       GetRoutineId(),
	}
	ri.protocol.Store(&holder[MysqlRrWr]{value: protocol})
	protocol.UpdateCtx(cancelRoutineCtx)

	return ri
}
