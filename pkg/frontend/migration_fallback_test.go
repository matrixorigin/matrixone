// Copyright 2026 Matrix Origin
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
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
)

func TestMigrationFallbackRequestWaitsForExportCleanup(t *testing.T) {
	mc := newMigrateController()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, ok := mc.beginExportWithContext(ctx)
	require.True(t, ok)
	var finish sync.Once
	t.Cleanup(func() { finish.Do(mc.endOperation) })
	waiting := make(chan context.Context, 1)
	mc.exportRequestWaitHook = func(ctx context.Context) { waiting <- ctx }
	result := make(chan bool, 1)
	go func() { result <- mc.beginRequestWithContext(context.Background()) }()
	var waitCtx context.Context
	select {
	case waitCtx = <-waiting:
	case <-time.After(time.Second):
		t.Fatal("request did not wait for source export")
	}
	require.NotZero(t, mc.exportRequestStartedAt.Load())
	deadline, bounded := waitCtx.Deadline()
	require.True(t, bounded)
	require.LessOrEqual(t, time.Until(deadline), migrationRequestWaitTimeout)
	require.Positive(t, time.Until(deadline))

	// A canceled RPC is not proof that its source handler has released session
	// ownership. Requests must remain excluded until endOperation, even then.
	cancel()
	require.False(t, mc.tryBeginRequest())
	select {
	case <-result:
		t.Fatal("request admitted before source export cleanup")
	default:
	}
	finish.Do(mc.endOperation)
	select {
	case admitted := <-result:
		require.True(t, admitted)
	case <-time.After(time.Second):
		t.Fatal("request did not resume after export cleanup")
	}
	require.Zero(t, mc.exportRequestStartedAt.Load())
	require.False(t, mc.tryBeginOperation())
	mc.endRequest()
	require.True(t, mc.tryBeginRequest())
	mc.endRequest()
	// The source-export exception must not leak into the next lifecycle kind.
	require.True(t, mc.tryBeginOperation())
	require.False(t, mc.beginRequestWithContext(context.Background()))
	mc.endOperation()
}

func TestMigrationFallbackRequestWaitCanBeInterrupted(t *testing.T) {
	for _, closeRoutine := range []bool{false, true} {
		name := "caller canceled"
		if closeRoutine {
			name = "routine closed"
		}
		t.Run(name, func(t *testing.T) {
			mc := newMigrateController()
			_, ok := mc.beginExportWithContext(context.Background())
			require.True(t, ok)
			defer mc.endOperation()
			waiting := make(chan struct{})
			mc.exportRequestWaitHook = func(context.Context) { close(waiting) }
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan bool, 1)
			go func() { result <- mc.beginRequestWithContext(ctx) }()
			select {
			case <-waiting:
			case <-time.After(time.Second):
				t.Fatal("request did not reach export admission wait")
			}
			if closeRoutine {
				mc.startClose()
			} else {
				cancel()
			}
			select {
			case admitted := <-result:
				require.False(t, admitted)
			case <-time.After(time.Second):
				t.Fatal("request admission ignored cancellation/close")
			}
			require.Zero(t, mc.exportRequestStartedAt.Load())
			mc.Lock()
			inProgress, requestInProgress := mc.inProgress, mc.requestInProgress
			mc.Unlock()
			require.True(t, inProgress, "waiter must not release export ownership")
			require.False(t, requestInProgress)
		})
	}
}

func TestMigrationFallbackRejectsSecondPendingRequest(t *testing.T) {
	mc := newMigrateController()
	_, ok := mc.beginExportWithContext(context.Background())
	require.True(t, ok)
	var finish sync.Once
	t.Cleanup(func() { finish.Do(mc.endOperation) })
	waiting := make(chan struct{})
	var observed sync.Once
	mc.exportRequestWaitHook = func(context.Context) { observed.Do(func() { close(waiting) }) }
	first := make(chan bool, 1)
	go func() { first <- mc.beginRequestWithContext(context.Background()) }()
	select {
	case <-waiting:
	case <-time.After(3 * time.Second):
		t.Fatal("first request did not wait for export")
	}
	startedAt := mc.exportRequestStartedAt.Load()
	require.NotZero(t, startedAt)
	second := make(chan bool, 1)
	go func() { second <- mc.beginRequestWithContext(context.Background()) }()
	select {
	case admitted := <-second:
		require.False(t, admitted)
		require.Equal(t, startedAt, mc.exportRequestStartedAt.Load(), "rejected request must not clear the waiter's marker")
	case <-time.After(time.Second):
		finish.Do(mc.endOperation)
		a, b := <-first, <-second
		if a || b {
			mc.endRequest()
		}
		t.Fatal("second request waited instead of failing fast")
	}
	finish.Do(mc.endOperation)
	select {
	case admitted := <-first:
		require.True(t, admitted)
		require.Zero(t, mc.exportRequestStartedAt.Load())
		mc.endRequest()
	case <-time.After(3 * time.Second):
		t.Fatal("first request did not resume")
	}
}

func TestMigrationFallbackRequestWaitHonorsDeadline(t *testing.T) {
	mc := newMigrateController()
	_, ok := mc.beginExportWithContext(context.Background())
	require.True(t, ok)
	defer mc.endOperation()
	waiting := make(chan struct{})
	mc.exportRequestWaitHook = func(context.Context) { close(waiting) }
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	result := make(chan bool, 1)
	go func() { result <- mc.beginRequestWithContext(ctx) }()
	select {
	case <-waiting:
	case admitted := <-result:
		// A heavily scheduled test may not start the waiter until its short
		// caller deadline has already expired. It must still refuse admission.
		require.False(t, admitted)
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		return
	case <-time.After(time.Second):
		t.Fatal("request did not wait for export")
	}
	select {
	case admitted := <-result:
		require.False(t, admitted)
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("request admission ignored its deadline")
	}
}

func TestMigrationFallbackPreservesOtherAdmissionRules(t *testing.T) {
	mc := newMigrateController()
	mc.exportRequestWaitHook = func(context.Context) {
		t.Error("non-export admission must not install an export waiter")
	}
	require.True(t, mc.beginRequestWithContext(nil))
	require.False(t, mc.beginRequestWithContext(context.Background()))
	require.False(t, mc.tryBeginOperation())
	mc.endRequest()
	require.True(t, mc.tryBeginOperation())
	require.False(t, mc.beginRequestWithContext(context.Background()))
	mc.endOperation()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, mc.beginRequestWithContext(ctx))
	mc.startClose()
	require.False(t, mc.beginRequestWithContext(context.Background()))
}

func TestRoutineManagerHandlerWaitsForSourceExportCleanup(t *testing.T) {
	const connID = uint32(34317)
	ses := newTestSession(t, gomock.NewController(t))
	protocol := ses.GetResponser().MysqlRrWr()
	routine := NewRoutine(context.Background(), protocol, getPu("").SV)
	routine.setSession(ses)
	conn := &Conn{id: uint64(connID), conn: &testConn{}, remoteAddr: "remote"}
	rm := &RoutineManager{
		ctx:              context.Background(),
		clients:          map[*Conn]*Routine{conn: routine},
		routinesByConnID: map[uint32]*Routine{connID: routine},
	}
	ses.setRoutineManager(rm)
	ses.setRoutine(routine)
	exportCtx, cancelExport := context.WithCancel(context.Background())
	_, ok := routine.mc.beginExportWithContext(exportCtx)
	require.True(t, ok)
	cancelExport()
	var finish sync.Once
	result := make(chan error, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		finish.Do(routine.mc.endOperation)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("handler did not finish during cleanup")
		}
		ses.Close()
		routine.cancelRoutineFunc()
	})
	waiting := make(chan struct{})
	routine.mc.exportRequestWaitHook = func(context.Context) { close(waiting) }
	go func() {
		defer close(done)
		result <- rm.Handler(conn, []byte{byte(COM_PING)})
	}()
	select {
	case err := <-result:
		t.Fatalf("request rejected instead of waiting for canceled source export: %v", err)
	case <-waiting:
	case <-time.After(time.Second):
		t.Fatal("handler did not reach source export wait")
	}
	finish.Do(routine.mc.endOperation)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("handler did not resume after source export cleanup")
	}
	// The original routine/session remains usable, including its next request.
	require.Same(t, ses, routine.getSession())
	require.NoError(t, rm.Handler(conn, []byte{byte(COM_PING)}))
}
