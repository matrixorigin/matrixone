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
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	pcg "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	util "github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type routineTraceIDGenerator struct{}

func (routineTraceIDGenerator) NewIDs() (trace.TraceID, trace.SpanID) {
	var traceID trace.TraceID
	traceID[len(traceID)-1] = 1
	var spanID trace.SpanID
	spanID[len(spanID)-1] = 1
	return traceID, spanID
}

func (routineTraceIDGenerator) NewSpanID() trace.SpanID {
	var spanID trace.SpanID
	spanID[len(spanID)-1] = 2
	return spanID
}

func TestNewRoutineGeneratesTraceContext(t *testing.T) {
	previous := trace.DefaultTracer()
	trace.SetDefaultTracer(trace.NewNonRecordingTracer(routineTraceIDGenerator{}))
	t.Cleanup(func() { trace.SetDefaultTracer(previous) })

	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	spanContext := trace.SpanFromContext(routine.getCancelRoutineCtx()).SpanContext()
	require.False(t, spanContext.IsEmpty())
}

func TestRequestFinalizationContextPrefersExecutionContext(t *testing.T) {
	type contextKey struct{}
	fallback := context.WithValue(context.Background(), contextKey{}, "fallback")
	enriched := context.WithValue(context.Background(), contextKey{}, "enriched")

	require.Same(t, enriched, requestFinalizationContext(&ExecCtx{reqCtx: enriched}, fallback))
	require.Same(t, fallback, requestFinalizationContext(&ExecCtx{}, fallback))
	require.Same(t, fallback, requestFinalizationContext(nil, fallback))
}

func Test_inc_dec(t *testing.T) {
	rt := &Routine{}
	counter := int32(0)
	eg := errgroup.Group{}

	eg.Go(func() error {
		rt.increaseCount(func() {
			atomic.AddInt32(&counter, 1)
		})
		return nil
	})
	time.Sleep(100 * time.Millisecond)

	eg.Go(func() error {
		rt.decreaseCount(func() {
			atomic.AddInt32(&counter, -1)
		})
		return nil
	})
	time.Sleep(100 * time.Millisecond)

	err := eg.Wait()
	assert.NoError(t, err)
	assert.Equal(t, counter, int32(0))
	assert.False(t, rt.connectionBeCounted.Load())
}

func newUnitTestRoutine(t *testing.T, connID uint32) (*Routine, *MysqlProtocolImpl) {
	t.Helper()
	pu, err := getParameterUnit("test/system_vars_config.toml", nil, nil)
	require.NoError(t, err)
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	conn := &Conn{
		conn:       &testConn{},
		localAddr:  "local",
		remoteAddr: "remote",
	}
	proto := NewMysqlClientProtocol("", connID, conn, int(pu.SV.MaxBytesInOutbufToFlush), pu.SV)
	rt := NewRoutine(context.Background(), proto, pu.SV)
	return rt, proto
}

func TestRoutineRestrictedEpochPreservesNewerAccountStatus(t *testing.T) {
	rt, _ := newUnitTestRoutine(t, 1004)
	epoch := rt.restrictedEpoch()
	rt.applyRestricted(true, epoch)
	require.True(t, rt.isRestricted())
	require.Equal(t, epoch, rt.restrictedEpoch())

	rt.setResricted(false)
	newEpoch := rt.restrictedEpoch()
	require.False(t, rt.isRestricted())
	require.Greater(t, newEpoch, epoch)

	rt.applyRestricted(true, epoch)
	require.False(t, rt.isRestricted(), "stale authentication snapshot must not override newer status")
	require.Equal(t, newEpoch, rt.restrictedEpoch())

	rt.applyRestricted(true, newEpoch)
	require.True(t, rt.isRestricted())
}

func TestRoutineStateHelpers(t *testing.T) {
	rt, proto := newUnitTestRoutine(t, 42)

	require.True(t, rt.needPrintSessionInfo())
	require.False(t, rt.needPrintSessionInfo())

	rt.setResricted(true)
	require.True(t, rt.isRestricted())
	rt.setResricted(false)
	require.False(t, rt.isRestricted())

	rt.setExpired(true)
	require.True(t, rt.isExpired())
	rt.setExpired(false)
	require.False(t, rt.isExpired())

	require.False(t, rt.setCancelled(true))
	require.True(t, rt.isCancelled())
	require.True(t, rt.setCancelled(false))
	require.False(t, rt.isCancelled())

	require.Same(t, proto, rt.getProtocol())
	require.Equal(t, uint32(42), rt.getConnectionID())
	require.NotZero(t, rt.getGoroutineId())
	require.Same(t, rt.parameters, rt.getParameters())
	require.Nil(t, (*Routine)(nil).getSession())
}

func TestRoutineShouldCloseConnectionIgnoresRequestDeadline(t *testing.T) {
	rt, _ := newUnitTestRoutine(t, 46)
	routineCtx := rt.getCancelRoutineCtx()

	requestCtx, cancelRequest := context.WithCancelCause(routineCtx)
	cancelRequest(moerr.CauseNewMOHungSpan)
	require.Error(t, context.Cause(requestCtx))
	require.False(t, rt.shouldCloseConnection())

	rt.setCancelled(true)
	require.True(t, rt.shouldCloseConnection())
	rt.setCancelled(false)

	rt.releaseRoutineCtx()
	require.True(t, rt.shouldCloseConnection())
}

func TestRoutineRequestCallbacksAndCancelContexts(t *testing.T) {
	rt, _ := newUnitTestRoutine(t, 43)

	var called int32
	rt.execCallbackBasedOnRequest(false, func() {
		atomic.AddInt32(&called, 1)
	})
	require.Equal(t, int32(1), called)

	rt.setInProcessRequest(true)
	rt.execCallbackBasedOnRequest(false, func() {
		atomic.AddInt32(&called, 1)
	})
	require.Equal(t, int32(1), called)
	rt.execCallbackBasedOnRequest(true, func() {
		atomic.AddInt32(&called, 1)
	})
	require.Equal(t, int32(2), called)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	rt.setCancelRequestFunc(cancelReq)
	rt.cancelRequestCtx()
	require.ErrorIs(t, reqCtx.Err(), context.Canceled)

	routineCtx := rt.getCancelRoutineCtx()
	rt.releaseRoutineCtx()
	require.Eventually(t, func() bool {
		return routineCtx.Err() == context.Canceled
	}, time.Second, 10*time.Millisecond)
}

func TestRoutineKillQueryAndConnection(t *testing.T) {
	rt, _ := newUnitTestRoutine(t, 44)
	ses := &Session{}
	ses.SetQueryInExecute(true)
	rt.setSession(ses)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	rt.setCancelRequestFunc(cancelReq)
	rt.killQuery(false, "")
	require.ErrorIs(t, reqCtx.Err(), context.Canceled)
	require.False(t, ses.GetQueryInExecute())

	rt.setCancelled(false)
	routineCtx := rt.getCancelRoutineCtx()
	rt.killConnection(false)
	require.True(t, rt.isCancelled())
	require.ErrorIs(t, routineCtx.Err(), context.Canceled)

	rt.killConnection(false)
	require.True(t, rt.isCancelled())
}

func TestRoutineCleanupContextFallback(t *testing.T) {
	rt, _ := newUnitTestRoutine(t, 45)
	require.NotNil(t, rt.getCleanupContext())

	rm := &RoutineManager{}
	ses := &Session{}
	ses.setRoutineManager(rm)
	rt.setSession(ses)
	require.NotNil(t, rt.getCleanupContext())
}

func TestRoutineCleanupWithoutSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rt := &Routine{
		cancelRoutineCtx:  ctx,
		cancelRoutineFunc: cancel,
		goroutineID:       12345,
		mc:                newMigrateController(),
	}
	rt.protocol.Store(&holder[MysqlRrWr]{value: &testMysqlWriter{}})

	rt.cleanup()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("cleanup did not cancel routine context")
	}
	assert.Nil(t, rt.getProtocol())
}

func TestRoutineCleanupCancelsRequestBeforeWaitingForLifecycleOperation(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	routine.setCancelRequestFunc(cancelRequest)
	require.True(t, routine.mc.beginOperation())
	released := false
	defer func() {
		if !released {
			routine.mc.endOperation()
		}
	}()

	cleaned := make(chan struct{})
	go func() {
		routine.cleanup()
		close(cleaned)
	}()

	select {
	case <-requestCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("connection cleanup waited for a lifecycle operation before canceling the query")
	}

	routine.mc.endOperation()
	released = true
	select {
	case <-cleaned:
	case <-time.After(time.Second):
		t.Fatal("connection cleanup did not finish after the lifecycle operation ended")
	}
}

func TestRoutineManagerClosedCancelsActiveLifecycleOperation(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	operationCtx, ok := routine.mc.beginOperationWithContext(context.Background())
	require.True(t, ok)

	operationDone := make(chan struct{})
	go func() {
		<-operationCtx.Done()
		routine.mc.endOperation()
		close(operationDone)
	}()

	conn := &Conn{}
	rm := &RoutineManager{
		ctx:              context.Background(),
		clients:          map[*Conn]*Routine{conn: routine},
		routinesByConnID: map[uint32]*Routine{0: routine},
	}
	closed := make(chan struct{})
	go func() {
		rm.Closed(conn)
		close(closed)
	}()

	select {
	case <-operationDone:
	case <-time.After(time.Second):
		t.Fatal("RoutineManager.Closed did not cancel the active lifecycle operation")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("RoutineManager.Closed did not finish after lifecycle cancellation")
	}
}

func TestRequestWaitsForMigrationToReleaseSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &Routine{mc: newMigrateController()}
		ctx, cancel := context.WithCancel(t.Context())
		_, ok := rt.mc.beginOperationWithContext(ctx)
		require.True(t, ok)
		admitted := make(chan bool, 1)
		go func() { admitted <- rt.setInProcessRequest(true) }()
		synctest.Wait()
		require.Empty(t, admitted)
		// Cancellation signals the exporter, but it still owns the session
		// until it has finished unwinding.
		cancel()
		synctest.Wait()
		require.Empty(t, admitted)
		rt.mc.endOperation()
		require.True(t, <-admitted)
		require.True(t, rt.setInProcessRequest(false))
	})
}

func TestMigrationAdmissionAndDuplicateReplay(t *testing.T) {
	ses, _ := newScalarSQLTestSession(t, 48)
	ses.SetTenantInfo(getDefaultAccount())
	rt := &Routine{mc: newMigrateController(), ses: ses}
	req := &query.MigrateConnToRequest{ConnID: 48, RoleState: migrationRoleState(ses)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, rt.migrateConnectionTo(ctx, req), context.Canceled)
	require.True(t, rt.setInProcessRequest(true))
	require.ErrorIs(t, rt.migrateConnectionTo(t.Context(), req), moerr.GetOkExpectedMigrationPreparedState())
	require.True(t, rt.setInProcessRequest(false))
	require.NoError(t, rt.migrateConnectionTo(t.Context(), req))
	// A duplicate RPC acknowledges the first replay even during a later SQL request.
	require.True(t, rt.setInProcessRequest(true))
	require.NoError(t, rt.migrateConnectionTo(t.Context(), req))
	require.True(t, rt.setInProcessRequest(false))
}

func TestCanceledResetAdmissionDoesNotTouchSession(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(
		t,
		routine.resetSessionWithContext(ctx, "", &query.ResetSessionResponse{}),
		context.Canceled,
	)
	require.True(t, routine.mc.tryBeginOperation(), "canceled reset must not retain lifecycle admission")
	routine.mc.endOperation()
}

func TestRoutineCloseCancelsResetRollback(t *testing.T) {
	ctrl := gomock.NewController(t)
	oldSession := newTestSession(t, ctrl)
	oldSession.GetTxnHandler().Close()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: 5 * time.Minute,
	}).AnyTimes()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	workspace := mock_frontend.NewMockWorkspace(ctrl)
	workspace.EXPECT().GetHaveDDL().Return(false)
	txnOp.EXPECT().GetWorkspace().Return(workspace)
	rollbackStarted := make(chan struct{})
	txnOp.EXPECT().Rollback(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
		close(rollbackStarted)
		<-ctx.Done()
		return context.Cause(ctx)
	})
	oldSession.txnHandler = InitTxnHandler("", eng, context.Background(), txnOp)
	oldSession.txnHandler.shareTxn = false

	routine := NewRoutine(
		context.Background(),
		oldSession.GetResponser().MysqlRrWr(),
		&config.FrontendParameters{},
	)
	t.Cleanup(routine.cancelRoutineFunc)
	routine.setSession(oldSession)

	resetDone := make(chan error, 1)
	go func() {
		resetDone <- routine.resetSession("", &query.ResetSessionResponse{})
	}()

	select {
	case <-rollbackStarted:
	case <-time.After(time.Second):
		t.Fatal("reset did not enter transaction rollback")
	}

	closeDone := make(chan struct{})
	go func() {
		routine.beginClose()
		routine.mc.waitAndClose()
		close(closeDone)
	}()

	select {
	case err := <-resetDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("connection close did not cancel reset rollback")
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("connection close remained blocked after reset rollback cancellation")
	}
}

func TestMigrateConnectionFromRejectsClosedRoutineBeforeReadingSession(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	routine.mc.waitAndClose()

	err := routine.migrateConnectionFromWithContext(context.Background(), &query.MigrateConnFromRequest{}, &query.MigrateConnFromResponse{})
	require.Error(t, err)
}

func TestRoutineCleanupCancelsRequestBeforeRollback(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.GetTxnHandler().Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	workspace := mock_frontend.NewMockWorkspace(ctrl)
	workspace.EXPECT().GetHaveDDL().Return(false)
	txnOp.EXPECT().GetWorkspace().Return(workspace)

	routine := NewRoutine(context.Background(), ses.GetResponser().MysqlRrWr(), &config.FrontendParameters{})
	routine.setSession(ses)
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	routine.setCancelRequestFunc(cancelRequest)
	canceledBeforeRollback := false
	txnOp.EXPECT().Rollback(gomock.Any()).DoAndReturn(func(context.Context) error {
		select {
		case <-requestCtx.Done():
			canceledBeforeRollback = true
		default:
		}
		return nil
	})
	ses.txnHandler = InitTxnHandler("", eng, context.Background(), txnOp)
	ses.txnHandler.shareTxn = false

	routine.cleanup()

	require.True(t, canceledBeforeRollback,
		"rollback must not run ahead of cancellation of the active query")
}

func TestMigrateConnectionFromPreservesLastAffectedRows(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	ses.SetLastAffectedRows(7)
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)

	resp := &query.MigrateConnFromResponse{}
	require.NoError(t, rt.migrateConnectionFrom(resp))
	require.Equal(t, int64(7), resp.LastAffectedRows)
}

func TestClientResetRefreshesTransportPacketLimit(t *testing.T) {
	ctrl := gomock.NewController(t)
	old := newTestSession(t, ctrl)
	protocol := old.GetResponser().MysqlRrWr().(*MysqlProtocolImpl)
	rm, err := NewRoutineManager(t.Context(), "")
	require.NoError(t, err)
	rm.sessionManager = queryservice.NewSessionManager()
	rt := NewRoutine(t.Context(), protocol, &config.FrontendParameters{})
	old.setRoutineManager(rm)
	old.setRoutine(rt)
	rt.setSession(old)
	protocol.SetSession(old)
	rm.sessionManager.AddSession(old)
	t.Cleanup(func() {
		ses := rt.getSession()
		rm.sessionManager.RemoveSession(ses)
		ses.Close()
		rm.cancelCtx()
	})

	const oldLimit = 4096
	protocol.tcpConn.allowedPacketSize.Store(oldLimit)
	require.NoError(t, old.SetSessionSysVar(t.Context(), "max_allowed_packet", int64(oldLimit)))
	eng := &protectedPolicyTargetEngine{}
	eng.frontier.PhysicalTime = 120
	pu := getPu(old.GetService())
	previous := pu.StorageEngine
	pu.StorageEngine = eng
	t.Cleanup(func() { pu.StorageEngine = previous })
	// The empty catalog result supplies the current server defaults on reset.
	stubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
	t.Cleanup(stubs.Reset)

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, rt.resetClientSession(cancelled, old), context.Canceled)
	require.Same(t, old, protocol.GetSession())
	require.Equal(t, int64(oldLimit), protocol.tcpConn.allowedPacketSize.Load())

	require.NoError(t, rt.resetClientSession(t.Context(), old))
	require.Equal(t, eng.frontier, eng.waited)
	current := rt.getSession()
	require.NotSame(t, old, current)
	require.Same(t, current, protocol.GetSession())
	packetSize, err := current.GetSessionSysVar("max_allowed_packet")
	require.NoError(t, err)
	require.Greater(t, packetSize.(int64), int64(oldLimit))
	require.Equal(t, packetSize.(int64), protocol.tcpConn.allowedPacketSize.Load())
}

func TestRoutineResetSessionKeepsReplacementRegistered(t *testing.T) {
	ctrl := gomock.NewController(t)
	oldSession := newTestSession(t, ctrl)
	oldSession.SetLastFoundRows(7)
	require.NoError(t, oldSession.SetSessionSysVar(t.Context(), "time_zone", "+05:30"))
	timeZone := oldSession.GetTimeZone()
	require.NotSame(t, time.Local, timeZone)
	rm, err := NewRoutineManager(context.Background(), "")
	require.NoError(t, err)
	rm.sessionManager = queryservice.NewSessionManager()

	routine := NewRoutine(context.Background(), oldSession.GetResponser().MysqlRrWr(), &config.FrontendParameters{})
	oldSession.setRoutineManager(rm)
	oldSession.setRoutine(routine)
	routine.setSession(oldSession)
	rm.sessionManager.AddSession(oldSession)
	require.Len(t, rm.sessionManager.GetAllSessions(), 1)

	resp := &query.ResetSessionResponse{}
	require.True(t, routine.setInProcessRequest(true))
	require.ErrorIs(t, routine.resetSession("", resp), moerr.GetOkExpectedMigrationPreparedState())
	require.Same(t, oldSession, routine.getSession())
	require.Same(t, timeZone, oldSession.GetTimeZone())
	require.True(t, routine.setInProcessRequest(false))
	require.NoError(t, routine.resetSession("", resp))

	newSession := routine.getSession()
	t.Cleanup(func() {
		rm.sessionManager.RemoveSession(newSession)
		newSession.Close()
		rm.cancelCtx()
	})

	require.NotSame(t, oldSession, newSession)
	require.Zero(t, newSession.GetLastFoundRows())
	require.Zero(t, newSession.GetProc().GetFoundRows())
	require.Equal(t, oldSession.GetUUIDString(), newSession.GetUUIDString())
	zone, err := newSession.GetSessionSysVar("time_zone")
	require.NoError(t, err)
	require.Equal(t, "SYSTEM", zone)
	require.Same(t, time.Local, newSession.GetTimeZone())

	registered := rm.sessionManager.GetAllSessions()
	require.Len(t, registered, 1, "successful reset must keep the replacement session registered")
	require.Same(t, newSession, registered[0])
}

func TestRoutineResetSessionFailureRestoresProtocolState(t *testing.T) {
	ctrl := gomock.NewController(t)
	oldSession := newTestSession(t, ctrl)
	rm, err := NewRoutineManager(context.Background(), "")
	require.NoError(t, err)
	rm.sessionManager = queryservice.NewSessionManager()
	t.Cleanup(func() {
		oldSession.Close()
		rm.cancelCtx()
	})

	protocol := oldSession.GetResponser().MysqlRrWr()
	protocol.SetStr(DBNAME, "db1")
	routine := NewRoutine(context.Background(), protocol, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	oldSession.setRoutineManager(rm)
	oldSession.setRoutine(routine)
	routine.setSession(oldSession)
	rm.sessionManager.AddSession(oldSession)

	oldSession.GetTxnHandler().Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
	workspace := mock_frontend.NewMockWorkspace(ctrl)
	workspace.EXPECT().GetHaveDDL().Return(false)
	txnOp.EXPECT().GetWorkspace().Return(workspace)
	txnOp.EXPECT().Rollback(gomock.Any()).Return(assert.AnError)
	oldSession.txnHandler = InitTxnHandler("", eng, context.Background(), txnOp)
	oldSession.txnHandler.shareTxn = false

	err = routine.resetSession("", &query.ResetSessionResponse{})
	require.ErrorIs(t, err, assert.AnError)
	require.Same(t, oldSession, routine.getSession())
	require.Equal(t, "db1", protocol.GetStr(DBNAME))
	registered := rm.sessionManager.GetAllSessions()
	require.Len(t, registered, 1)
	require.Same(t, oldSession, registered[0])
}

func TestRoutineResetSessionRejectsLifecycleConflict(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	resp := &query.ResetSessionResponse{}

	require.True(t, routine.mc.beginOperation())
	require.Error(t, routine.resetSession("", resp))
	routine.mc.endOperation()

	routine.mc.waitAndClose()
	require.Error(t, routine.resetSession("", resp))
}

func TestRoutineManagerClosedRemovesResetReplacement(t *testing.T) {
	ctrl := gomock.NewController(t)
	oldSession := newTestSession(t, ctrl)
	rm, err := NewRoutineManager(context.Background(), "")
	require.NoError(t, err)
	rm.sessionManager = queryservice.NewSessionManager()
	t.Cleanup(func() {
		oldSession.Close()
		rm.cancel()
	})

	routine := NewRoutine(context.Background(), oldSession.GetResponser().MysqlRrWr(), &config.FrontendParameters{})
	oldSession.setRoutineManager(rm)
	oldSession.setRoutine(routine)
	routine.setSession(oldSession)
	rm.sessionManager.AddSession(oldSession)
	conn := &Conn{}
	rm.setRoutine(conn, 0, routine)

	// Model a reset that already owns lifecycle admission when the connection
	// close starts. Closed must wait, then unregister the replacement session.
	require.True(t, routine.mc.beginOperation())
	closed := make(chan struct{})
	go func() {
		rm.Closed(conn)
		close(closed)
	}()
	require.Eventually(t, func() bool {
		routine.mc.Lock()
		defer routine.mc.Unlock()
		return routine.mc.closed
	}, time.Second, time.Millisecond)

	newSession := newTestSession(t, ctrl)
	newSession.uuid = oldSession.uuid
	newSession.setRoutineManager(rm)
	newSession.setRoutine(routine)
	routine.setSession(newSession)
	rm.sessionManager.AddSession(newSession)
	routine.mc.endOperation()

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("routine close did not finish after reset completed")
	}

	require.Empty(t, rm.sessionManager.GetAllSessions())
	require.Empty(t, rm.sessionManager.GetSessionsByTenant(oldSession.GetTenantName()))
}

const (
	contextCancel int32 = -2
	timeout       int32 = -1
)

type genMrs func(ses *Session) *MysqlResultSet

type result struct {
	gen        genMrs
	isSleepSql bool
	seconds    int
	resultX    atomic.Int32
	startedCh  chan struct{}
}

var newMockWrapper = func(ctrl *gomock.Controller, ses *Session,
	sql2result map[string]*result,
	sql2NoResultSet map[string]bool, sql string, stmt tree.Statement, proc *process.Process) ComputationWrapper {
	var mrs *MysqlResultSet
	var columns []interface{}
	var ok, ok2 bool
	var err error
	var res *result
	if res, ok = sql2result[sql]; ok {
		mrs = res.gen(ses)
		for _, col := range mrs.Columns {
			columns = append(columns, col)
		}
	} else if _, ok2 = sql2NoResultSet[sql]; ok2 {
		//no result set
	} else {
		panic(fmt.Sprintf("there is no mysqlResultset for the sql %s", sql))
	}
	uuid, _ := uuid.NewV7()
	runner := mock_frontend.NewMockComputationRunner(ctrl)
	runner.EXPECT().Run(gomock.Any()).DoAndReturn(func(uint64) (*util.RunResult, error) {
		proto := ses.GetResponser().MysqlRrWr()
		if mrs != nil {
			if res.isSleepSql {
				if res.startedCh != nil {
					select {
					case res.startedCh <- struct{}{}:
					default:
					}
				}
				res.resultX.Store(0)
				topCtx := proc.GetTopContext()
				select {
				case <-time.After(time.Duration(res.seconds) * time.Second):
					res.resultX.Store(timeout)
				case <-topCtx.Done():
					res.resultX.Store(contextCancel)
				}
			}
			err = proto.WriteResultSetRow(mrs, mrs.GetRowCount())
			if err != nil {
				logutil.Errorf("flush error %v", err)
				return nil, err
			}
		}
		return &util.RunResult{AffectRows: 0}, nil
	}).AnyTimes()
	mcw := mock_frontend.NewMockComputationWrapper(ctrl)
	mcw.EXPECT().GetAst().Return(stmt).AnyTimes()
	mcw.EXPECT().GetProcess().Return(proc).AnyTimes()
	mcw.EXPECT().GetColumns(gomock.Any()).Return(columns, nil).AnyTimes()
	mcw.EXPECT().Compile(gomock.Any(), gomock.Any()).Return(runner, nil).AnyTimes()
	mcw.EXPECT().GetUUID().Return(uuid[:]).AnyTimes()
	mcw.EXPECT().RecordExecPlan(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mcw.EXPECT().RecordCompoundStmt(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mcw.EXPECT().GetLoadTag().Return(false).AnyTimes()
	mcw.EXPECT().Clear().AnyTimes()
	mcw.EXPECT().Free().AnyTimes()
	mcw.EXPECT().Plan().Return(&plan2.Plan{}).AnyTimes()
	mcw.EXPECT().BinaryExecute().Return(false, "").AnyTimes()
	return mcw
}

func Test_ConnectionCount(t *testing.T) {
	//client connection method: mysql -h 127.0.0.1 -P 6001 --default-auth=mysql_native_password -uroot -p
	//client connect
	//ion method: mysql -h 127.0.0.1 -P 6001 -udump -p

	clientConn, serverConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	registerConn(clientConn)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	var conn1, conn2 *sql.DB
	var err error

	//before anything using the configuration
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	pu, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
	require.NoError(t, err)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	noResultSet := make(map[string]bool)
	resultSet := make(map[string]*result)

	var wrapperStubFunc = func(execCtx *ExecCtx, db string, user string, eng engine.Engine, proc *process.Process, ses *Session) ([]ComputationWrapper, error) {
		var cw []ComputationWrapper = nil
		var stmts []tree.Statement = nil
		var cmdFieldStmt *InternalCmdFieldList
		var err error
		if isCmdFieldListSql(execCtx.input.getSql()) {
			cmdFieldStmt, err = parseCmdFieldList(execCtx.reqCtx, execCtx.input.getSql())
			if err != nil {
				return nil, err
			}
			stmts = append(stmts, cmdFieldStmt)
		} else {
			stmts, err = parsers.Parse(execCtx.reqCtx, dialect.MYSQL, execCtx.input.getSql(), 1)
			if err != nil {
				return nil, err
			}
		}

		for _, stmt := range stmts {
			cw = append(cw, newMockWrapper(ctrl, ses, resultSet, noResultSet, execCtx.input.getSql(), stmt, proc))
		}
		return cw, nil
	}

	bhStub := gostub.Stub(&GetComputationWrapper, wrapperStubFunc)
	defer bhStub.Reset()

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)

	// A mock autoincrcache manager.
	acim := &defines.AutoIncrCacheManager{}
	setAicm("", acim)
	rm, _ := NewRoutineManager(ctx, "")
	setRtMgr("", rm)

	wg := sync.WaitGroup{}
	wg.Add(1)

	mo := createInnerServer()
	//running server
	go func() {
		defer wg.Done()
		mo.handleConn(ctx, serverConn)
	}()

	cCounter := metric.ConnectionCounter(sysAccountName, 0)
	cCounter.Set(0)

	conn1, err = openDbConn(t, 6001)
	require.NoError(t, err)

	clientConn2, serverConn2 := net.Pipe()
	defer serverConn2.Close()
	defer clientConn2.Close()
	wg.Add(1)
	go func() {
		defer wg.Done()
		mo.handleConn(ctx, serverConn2)
	}()

	registerConn(clientConn2)

	conn2, err = openDbConn(t, 6001)
	require.NoError(t, err)

	waitForClientCount := func(expected int) {
		require.Eventually(t, func() bool {
			return rm.clientCount() == expected
		}, time.Second, 10*time.Millisecond)
	}

	waitForGauge := func(expected float64) {
		require.Eventually(t, func() bool {
			var metric pcg.Metric
			if err := cCounter.Write(&metric); err != nil {
				return false
			}
			return metric.Gauge.GetValue() == expected
		}, time.Second, 10*time.Millisecond)
	}

	waitForClientCount(2)
	waitForGauge(2)

	time.Sleep(time.Millisecond * 10)

	//close the connection
	closeDbConn(t, conn1)
	closeDbConn(t, conn2)

	//close server
	clientConn.Close()
	serverConn.Close()
	clientConn2.Close()
	serverConn2.Close()

	waitForClientCount(0)
	waitForGauge(0)

	wg.Wait()
}

func TestMigrateConnectionFromRejectsForeignConns(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)

	// Foreign connections are session-CN-local; a migration snapshot while any
	// exist would strand the client's handle strings on the target CN.
	conn := &fakeForeignConn{}
	_, err := ses.PutForeignConn(context.Background(), "sql:mig", conn)
	require.NoError(t, err)

	err = rt.migrateConnectionFrom(&query.MigrateConnFromResponse{})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))

	// disconnecting clears the block
	removed, ok := ses.RemoveForeignConn("sql:mig")
	require.True(t, ok)
	require.NoError(t, removed.Close())
	resp := &query.MigrateConnFromResponse{}
	require.NoError(t, rt.migrateConnectionFrom(resp))
}

func TestTerminalRetirementPreservesLifecycleOwnership(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	defer cancelRequest()
	routine.setCancelRequestFunc(cancelRequest)
	require.True(t, routine.setInProcessRequest(true))
	require.True(t, routine.mc.beginOperation())

	require.False(t, routine.retireTerminalConnection(), "an active lifecycle operation retains ownership")
	require.NoError(t, requestCtx.Err())
	require.False(t, routine.isTerminalRetired())
	routine.mc.endOperation()

	require.True(t, routine.retireTerminalConnection())
	require.ErrorIs(t, requestCtx.Err(), context.Canceled)
	require.True(t, routine.isTerminalRetired())
	require.False(t, routine.mc.tryBeginOperation(), "retirement seals new lifecycle operations")
	require.False(t, routine.setInProcessRequest(true), "a buffered request cannot be admitted")
	require.True(t, routine.setInProcessRequest(false))

	lateCtx, cancelLate := context.WithCancel(context.Background())
	defer cancelLate()
	routine.setCancelRequestFunc(cancelLate)
	require.ErrorIs(t, lateCtx.Err(), context.Canceled, "a late request context must also be canceled")
	require.False(t, routine.retireTerminalConnection())

	// An explicit KILL CONNECTION must retain its existing semantics even
	// after terminal retirement; the fast path does not claim its flag.
	routineCtx := routine.getCancelRoutineCtx()
	routine.killConnection(false)
	require.ErrorIs(t, routineCtx.Err(), context.Canceled)
}

func TestTerminalRetirementLeavesFINAdmissionUnchanged(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	routine.beginClose()
	require.False(t, routine.isTerminalRetired())
	require.True(t, routine.setInProcessRequest(true), "existing FIN behavior is unchanged")
	require.True(t, routine.setInProcessRequest(false))
	require.False(t, routine.retireTerminalConnection())
}

func TestTerminalRetirementRejectsHandlerBeforeExecution(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	conn := &Conn{}
	manager := &RoutineManager{ctx: context.Background(), clients: map[*Conn]*Routine{conn: routine}}
	require.True(t, routine.setInProcessRequest(true))
	require.True(t, routine.retireTerminalConnection())
	require.True(t, routine.setInProcessRequest(false))
	require.ErrorIs(t, manager.Handler(conn, []byte{0}), io.EOF)
}

func TestTerminalRetirementIgnoresIdleSnapshot(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	requestCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	routine.setCancelRequestFunc(cancel)
	require.True(t, routine.setInProcessRequest(true))
	require.True(t, routine.setInProcessRequest(false))
	require.False(t, routine.retireTerminalConnection(), "a finished request cannot retire an idle session")
	require.NoError(t, requestCtx.Err())
	require.True(t, routine.setInProcessRequest(true))
	require.True(t, routine.retireTerminalConnection())
	require.ErrorIs(t, requestCtx.Err(), context.Canceled)
}

func TestLegacyCloseRechecksAgeAndCancelsLifecycle(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	requestCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	routine.setCancelRequestFunc(cancel)
	require.True(t, routine.setInProcessRequest(true))
	operationCtx, admitted := routine.mc.beginOperationWithContext(context.Background())
	require.True(t, admitted)
	t.Cleanup(routine.mc.endOperation)

	now := time.Now()
	minimum := 30 * time.Second
	// An old snapshot must not close a newer request on the same routine.
	routine.requestStartedAt.Store(clientRequestClockValue(now.Add(-minimum + time.Nanosecond)))
	require.False(t, routine.tryBeginCloseForRequest(clientRequestClockValue(now), minimum))
	require.NoError(t, requestCtx.Err())
	require.NoError(t, operationCtx.Err())

	routine.requestStartedAt.Store(clientRequestClockValue(now.Add(-minimum)))
	require.True(t, routine.tryBeginCloseForRequest(clientRequestClockValue(now), minimum))
	require.ErrorIs(t, requestCtx.Err(), context.Canceled)
	require.ErrorIs(t, operationCtx.Err(), context.Canceled, "legacy close must cancel an admitted lifecycle operation")
	require.False(t, routine.mc.tryBeginOperation())
	require.False(t, routine.isTerminalRetired(), "legacy close retains its admission policy")
}

func TestLegacyCloseSkipsBusyRoutineLock(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	require.True(t, routine.setInProcessRequest(true))
	now := time.Now()
	routine.requestStartedAt.Store(clientRequestClockValue(now.Add(-time.Minute)))
	routine.mu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(routine.mu.Unlock) }
	t.Cleanup(unlock)
	done := make(chan bool, 1)
	go func() { done <- routine.tryBeginCloseForRequest(clientRequestClockValue(now), 30*time.Second) }()
	select {
	case closed := <-done:
		unlock()
		require.False(t, closed)
	case <-time.After(time.Second):
		unlock()
		<-done
		t.Fatal("a busy routine lock blocked the monitor")
	}
	require.True(t, routine.tryBeginCloseForRequest(clientRequestClockValue(now), 30*time.Second))
}

func TestTerminalRetirementRacesLifecycleAdmission(t *testing.T) {
	routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(routine.cancelRoutineFunc)
	require.True(t, routine.setInProcessRequest(true))
	start := make(chan struct{})
	lifecycle := make(chan bool, 1)
	retired := make(chan bool, 1)
	go func() { <-start; lifecycle <- routine.mc.beginOperation() }()
	go func() { <-start; retired <- routine.retireTerminalConnection() }()
	close(start)
	var admitted, wasRetired bool
	select {
	case admitted = <-lifecycle:
	case <-time.After(time.Second):
		t.Fatal("lifecycle admission blocked")
	}
	if admitted {
		defer routine.mc.endOperation()
	}
	select {
	case wasRetired = <-retired:
	case <-time.After(time.Second):
		t.Fatal("terminal retirement blocked")
	}
	require.NotEqual(t, admitted, wasRetired, "lifecycle admission and retirement must be exclusive")
}

func TestTerminalRetirementSkipsBusyLocks(t *testing.T) {
	for _, target := range []string{"routine", "lifecycle"} {
		t.Run(target, func(t *testing.T) {
			routine := NewRoutine(context.Background(), &testMysqlWriter{}, &config.FrontendParameters{})
			t.Cleanup(routine.cancelRoutineFunc)
			require.True(t, routine.setInProcessRequest(true))
			var unlock func()
			if target == "routine" {
				routine.mu.Lock()
				unlock = routine.mu.Unlock
			} else {
				routine.mc.Lock()
				unlock = routine.mc.Unlock
			}
			started := make(chan struct{})
			done := make(chan bool, 1)
			go func() { close(started); done <- routine.retireTerminalConnection() }()
			<-started
			completed := false
			var retired bool
			select {
			case retired = <-done:
				completed = true
			case <-time.After(time.Second):
			}
			unlock()
			if !completed {
				<-done
				t.Fatal("a busy lock blocked the terminal monitor")
			}
			require.False(t, retired)
			require.True(t, routine.retireTerminalConnection(), "the monitor must be able to retry after contention")
		})
	}
}

func mysqlNativePasswordResponse(password, salt []byte) []byte {
	hash1 := HashSha1(password)
	hash2 := HashSha1(hash1)
	digestInput := append(append([]byte(nil), salt...), hash2...)
	digest := HashSha1(digestInput)
	for i := range digest {
		digest[i] ^= hash1[i]
	}
	return digest
}

func writeWirePacket(t *testing.T, conn net.Conn, sequence byte, payload []byte) {
	t.Helper()
	header := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), sequence}
	for _, data := range [][]byte{header, payload} {
		for len(data) > 0 {
			n, err := conn.Write(data)
			require.NoError(t, err)
			data = data[n:]
		}
	}
}

func readWirePacket(t *testing.T, conn net.Conn) (byte, []byte) {
	t.Helper()
	header := make([]byte, HeaderLengthOfTheProtocol)
	_, err := io.ReadFull(conn, header)
	require.NoError(t, err)
	length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	payload := make([]byte, length)
	_, err = io.ReadFull(conn, payload)
	require.NoError(t, err)
	return header[3], payload
}

func wireOKPacketStatus(t *testing.T, payload []byte) uint16 {
	t.Helper()
	require.GreaterOrEqual(t, len(payload), 5)
	require.Equal(t, byte(defines.OKHeader), payload[0], "response payload %q", payload)
	// The focused exchange carries zero affected rows and zero last-insert ID,
	// both encoded as one byte. The following two bytes are the server status.
	return binary.LittleEndian.Uint16(payload[3:5])
}

func wireHandshakeResponseWithAuth(username, plugin string, auth []byte) []byte {
	payload := make([]byte, 4+4+1+23)
	binary.LittleEndian.PutUint32(payload, CLIENT_PROTOCOL_41|CLIENT_SECURE_CONNECTION|CLIENT_PLUGIN_AUTH)
	binary.LittleEndian.PutUint32(payload[4:], 1<<24)
	payload[8] = Utf8mb4CollationID
	payload = append(payload, username...)
	payload = append(payload, 0, byte(len(auth)))
	payload = append(payload, auth...)
	payload = append(payload, plugin...)
	return append(payload, 0)
}

func TestMySQLWireSessionInitializationStatus(t *testing.T) {
	const username = "wire_session_status_test"
	password := []byte("wire-test-password")
	SetSpecialUser(username, password)
	t.Cleanup(func() {
		specialUsers.Lock()
		delete(specialUsers.users, username)
		specialUsers.Unlock()
	})

	previousServerVars, hadServerVars := serverVarsMap.Load("")
	serverVarsMap.Store("", &ServerLevelVariables{})
	t.Cleanup(func() {
		if hadServerVars {
			serverVarsMap.Store("", previousServerVars)
		} else {
			serverVarsMap.Delete("")
		}
	})

	GSysVarsMgr.Lock()
	previousGlobalVars, hadGlobalVars := GSysVarsMgr.accountsGlobalSysVarsMap[sysAccountID]
	delete(GSysVarsMgr.accountsGlobalSysVarsMap, sysAccountID)
	GSysVarsMgr.Unlock()
	t.Cleanup(func() {
		GSysVarsMgr.Lock()
		defer GSysVarsMgr.Unlock()
		if hadGlobalVars {
			GSysVarsMgr.accountsGlobalSysVarsMap[sysAccountID] = previousGlobalVars
		} else {
			delete(GSysVarsMgr.accountsGlobalSysVarsMap, sysAccountID)
		}
	})

	parameters := &config.FrontendParameters{}
	parameters.SetDefaultValues()
	parameters.KillRountinesInterval = 0
	setPu("", config.NewParameterUnit(parameters, nil, nil, nil))
	setSessionAlloc("", NewLeakCheckAllocator())
	rm, err := NewRoutineManager(t.Context(), "")
	require.NoError(t, err)
	t.Cleanup(rm.cancelCtx)
	setRtMgr("", rm)

	// This wire fixture supplies system variables without a catalog or an
	// engine. Expose an empty role-rule snapshot for the control statement.
	rules := gostub.Stub(&captureRoleRuleCache, func(context.Context, *Session) (*roleRuleCache, error) {
		return &roleRuleCache{}, nil
	})
	t.Cleanup(rules.Reset)

	for _, tc := range []struct {
		name       string
		globals    [][]interface{}
		wantStatus uint16
	}{
		{"defaults", nil, SERVER_STATUS_AUTOCOMMIT},
		{"autocommit off", [][]interface{}{{"autocommit", "0"}}, 0},
		{"no backslash escapes", [][]interface{}{{"sql_mode", "NO_BACKSLASH_ESCAPES"}},
			SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_NO_BACKSLASH_ESCAPES},
		{"autocommit off with no backslash escapes",
			[][]interface{}{{"autocommit", "0"}, {"sql_mode", "NO_BACKSLASH_ESCAPES"}},
			SERVER_STATUS_NO_BACKSLASH_ESCAPES},
	} {
		for _, plugin := range []string{AuthNativePassword, "caching_sha2_password"} {
			t.Run(tc.name+"/"+plugin, func(t *testing.T) {
				stubs := gostub.Stub(&ExeSqlInBgSes, func(_ context.Context, _ BackgroundExec, sql string) ([]ExecResult, error) {
					if sql != getSqlForGetSystemVariablesWithAccount(sysAccountID) {
						return nil, fmt.Errorf("unexpected catalog query: %s", sql)
					}
					return []ExecResult{newMrsForGlobalSystemVariables(tc.globals)}, nil
				})
				t.Cleanup(stubs.Reset)

				clientConn, serverConn := net.Pipe()
				serverDone := make(chan struct{})
				t.Cleanup(func() {
					_ = clientConn.Close()
					<-serverDone
				})
				go func() {
					defer close(serverDone)
					defer serverConn.Close()
					startInnerServer(serverConn)
				}()
				require.NoError(t, clientConn.SetDeadline(time.Now().Add(5*time.Second)))

				seq, greeting := readWirePacket(t, clientConn)
				require.Zero(t, seq)
				require.NotEmpty(t, greeting)
				versionEnd := bytes.IndexByte(greeting[1:], 0) + 1
				require.Greater(t, versionEnd, 0)
				pos := versionEnd + 1
				require.GreaterOrEqual(t, len(greeting), pos+43)
				connID := binary.LittleEndian.Uint32(greeting[pos:])
				salt := append(append([]byte(nil), greeting[pos+4:pos+12]...), greeting[pos+31:pos+43]...)
				auth := mysqlNativePasswordResponse(password, salt)
				if plugin != AuthNativePassword {
					auth = nil
				}

				writeWirePacket(t, clientConn, 1, wireHandshakeResponseWithAuth(username, plugin, auth))
				wantSeq := byte(2)
				if plugin != AuthNativePassword {
					switchSeq, response := readWirePacket(t, clientConn)
					require.Equal(t, byte(2), switchSeq)
					prefix := append([]byte{byte(defines.EOFHeader)}, AuthNativePassword+"\x00"...)
					require.Len(t, response, len(prefix)+len(salt)+1)
					require.Equal(t, prefix, response[:len(prefix)])
					require.Zero(t, response[len(response)-1])
					auth = mysqlNativePasswordResponse(password, response[len(prefix):len(response)-1])
					writeWirePacket(t, clientConn, 3, auth)
					wantSeq = 4
				}

				seq, response := readWirePacket(t, clientConn)
				require.Equal(t, wantSeq, seq)
				require.Equal(t, tc.wantStatus|extendStatus(0), wireOKPacketStatus(t, response))
				routine := rm.getRoutineByConnID(connID)
				require.NotNil(t, routine)
				txnHandler := routine.getSession().GetTxnHandler()
				autocommit := tc.wantStatus&SERVER_STATUS_AUTOCOMMIT != 0
				require.Equal(t, autocommit, txnHandler.OptionBitsIsSet(OPTION_AUTOCOMMIT))
				require.Equal(t, !autocommit, txnHandler.OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT))
				require.False(t, txnHandler.InActiveTxn())

				writeWirePacket(t, clientConn, 0, []byte{byte(COM_PING)})
				seq, response = readWirePacket(t, clientConn)
				require.Equal(t, byte(1), seq)
				require.Equal(t, tc.wantStatus|extendStatus(0), wireOKPacketStatus(t, response))

				// The Proxy's checkout statement must stay outside a transaction
				// even when this session inherited autocommit=0.
				newID := connID + 10000
				routine.allowProxyCheckout()
				sql := fmt.Sprintf("/* cloud_nonuser */ SET CONNECTION ID TO %d", newID)
				writeWirePacket(t, clientConn, 0, append([]byte{byte(COM_QUERY)}, sql...))
				seq, response = readWirePacket(t, clientConn)
				require.Equal(t, byte(1), seq)
				require.Equal(t, tc.wantStatus|extendStatus(0), wireOKPacketStatus(t, response))
				require.False(t, txnHandler.InActiveTxn())

				writeWirePacket(t, clientConn, 0, []byte{byte(COM_PING)})
				seq, response = readWirePacket(t, clientConn)
				require.Equal(t, byte(1), seq)
				require.Equal(t, tc.wantStatus|extendStatus(0), wireOKPacketStatus(t, response))
				require.Equal(t, newID, routine.getSession().GetConnectionID())
			})
		}
	}
}

func TestSessionResetExcludesActiveRequest(t *testing.T) {
	rt := NewRoutine(t.Context(), &testMysqlWriter{}, &config.FrontendParameters{})
	t.Cleanup(rt.cancelRoutineFunc)
	require.True(t, rt.setInProcessRequest(true))
	err := rt.resetSessionWithContext(t.Context(), "", &query.ResetSessionResponse{})
	require.ErrorIs(t, err, moerr.GetOkExpectedMigrationPreparedState())
	require.True(t, rt.mc.tryBeginOperation(), "rejected reset must release lifecycle admission")
	rt.mc.endOperation()
	require.True(t, rt.setInProcessRequest(false))
}

func TestSessionResetWaitsForRequestCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := &Session{}
		rt := &Routine{mc: newMigrateController(), ses: old}
		require.True(t, rt.setInProcessRequest(true))
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		op, ok := rt.mc.tryBeginOperationWithContext(ctx)
		require.True(t, ok)

		ready := make(chan *Session, 1)
		go func() {
			ses, err := rt.sessionForReset(op)
			assert.NoError(t, err)
			ready <- ses
		}()
		synctest.Wait()
		require.Empty(t, ready, "the previous request still owns the session")
		require.True(t, rt.setInProcessRequest(false))
		require.Same(t, old, <-ready)

		// Reset still owns the lifecycle until the replacement is published.
		next := make(chan *Session, 1)
		go func() {
			rt.setInProcessRequest(true)
			next <- rt.getSession()
		}()
		synctest.Wait()
		require.Empty(t, next)
		replacement := &Session{}
		rt.setSession(replacement)
		rt.mc.endOperation()
		require.Same(t, replacement, <-next)
		require.True(t, rt.setInProcessRequest(false))
	})
}

func TestSessionResetWaitCancellation(t *testing.T) {
	for _, closeRoutine := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%t", closeRoutine), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt := NewRoutine(t.Context(), &testMysqlWriter{}, &config.FrontendParameters{})
				defer rt.cancelRoutineFunc()
				old := &Session{}
				rt.setSession(old)
				require.True(t, rt.setInProcessRequest(true))
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					done <- rt.resetSessionWithContext(ctx, "", &query.ResetSessionResponse{})
				}()
				synctest.Wait()
				require.Empty(t, done)
				if closeRoutine {
					rt.beginClose()
					require.ErrorIs(t, <-done, context.Canceled)
				} else {
					// The synctest clock advances directly to the deadline.
					require.ErrorIs(t, <-done, context.DeadlineExceeded)
				}
				require.False(t, rt.mc.inProgress.Load())
				require.Nil(t, rt.resetWaiter)
				require.Same(t, old, rt.getSession())
				require.True(t, rt.setInProcessRequest(false))
			})
		})
	}
}

func TestUseAccountPreventsMigration(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)
	ses.executionAccount.Store(&executionAccount{id: 42, name: "ua"})
	resp := &query.MigrateConnFromResponse{}
	require.ErrorIs(t, rt.migrateConnectionFrom(resp), moerr.GetOkExpectedNotSafeToStartTransfer())
	ses.executionAccount.Store(nil)
	ses.accountRollbackPending.Store(true)
	require.ErrorIs(t, rt.migrateConnectionFrom(resp), moerr.GetOkExpectedNotSafeToStartTransfer())
	ses.accountRollbackPending.Store(false)
	require.NoError(t, rt.migrateConnectionFrom(resp))
}
