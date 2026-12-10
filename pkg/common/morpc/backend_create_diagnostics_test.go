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

package morpc

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func diagnosticFields(d *backendCreateDiagnostics, now time.Time) map[string]any {
	core, logs := observer.New(zap.InfoLevel)
	zap.New(core).Info("snapshot", d.fields(now)...)
	return logs.All()[0].ContextMap()
}

func TestBackendCreateDiagnosticsStages(t *testing.T) {
	start := time.Now()
	d := newBackendCreateDiagnostics(start)
	d.enterAt(createInitialize, start.Add(2*time.Millisecond))
	d.enterAt(createCloseConnection, start.Add(5*time.Millisecond))
	d.enterAt(createConnect, start.Add(6*time.Millisecond))
	f := diagnosticFields(d, start.Add(10*time.Millisecond))
	require.Equal(t, "connect", f["create_stage"])
	require.EqualValues(t, 1, f["connect_attempts"])
	require.Equal(t, 2*time.Millisecond, f["create_queue_elapsed"])
	require.Equal(t, 3*time.Millisecond, f["create_initialize_elapsed"])
	require.Equal(t, 4*time.Millisecond, f["create_connect_elapsed"])
	require.Equal(t, 10*time.Millisecond, f["create_total_elapsed"])
	d.enterAt(createReadLoop, start.Add(11*time.Millisecond))
	d.enterAt(createWriteLoop, start.Add(12*time.Millisecond))
	d.enterAt(createFinalize, start.Add(13*time.Millisecond))
	d.enterAt(createComplete, start.Add(14*time.Millisecond))
	completed := diagnosticFields(d, start.Add(time.Hour))
	require.Equal(t, "complete", completed["create_stage"])
	require.Equal(t, 14*time.Millisecond, completed["create_total_elapsed"])
	// A subsequent reconnect cannot alter the original factory evidence.
	d.enterAt(createConnect, start.Add(2*time.Hour))
	require.Equal(t, completed, diagnosticFields(d, start.Add(3*time.Hour)))
}

func TestBackendCreateDiagnosticsRetryAndNil(t *testing.T) {
	var absent *backendCreateDiagnostics
	absent.enter(createConnect)
	require.Nil(t, absent.fields(time.Now()))
	start := time.Now()
	d := newBackendCreateDiagnostics(start)
	d.enterAt(createConnect, start.Add(time.Millisecond))
	d.enterAt(createRetryBackoff, start.Add(3*time.Millisecond))
	d.enterAt(createConnect, start.Add(7*time.Millisecond))
	d.enterAt(createComplete, start.Add(12*time.Millisecond))
	f := diagnosticFields(d, start)
	require.EqualValues(t, 2, f["connect_attempts"])
	require.Equal(t, 7*time.Millisecond, f["create_connect_elapsed"])
	require.Equal(t, 4*time.Millisecond, f["create_retry_backoff_elapsed"])
	require.NotEqual(t, d.id, newBackendCreateDiagnostics(start).id)
}

func TestBackendCreateDiagnosticsConcurrentSnapshot(t *testing.T) {
	d := newBackendCreateDiagnostics(time.Now())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 500 {
			d.enter(createConnect)
			d.enter(createRetryBackoff)
		}
		d.enter(createComplete)
	}()
	for range 500 {
		f := diagnosticFields(d, time.Now())
		require.GreaterOrEqual(t, f["stage_elapsed"].(time.Duration), time.Duration(0))
	}
	wg.Wait()
	require.EqualValues(t, 500, diagnosticFields(d, time.Now())["connect_attempts"])
}

func TestBackendCreateDiagnosticsTimeoutLog(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	rpc, err := NewClient(t.Name(), &testBackendFactory{}, WithClientLogger(zap.New(core)))
	require.NoError(t, err)
	defer rpc.Close()
	c := rpc.(*client)
	state := newBackendCreateState(nil)
	state.markStarted()
	state.diagnostics.enter(createConnect)
	require.ErrorIs(t, c.autoCreateTimeoutError("test-peer", 5*time.Second, 5*time.Second, state), ErrBackendCreateTimeout)
	require.ErrorIs(t, c.autoCreateTimeoutError("test-peer", 5*time.Second, 5*time.Second, state), ErrBackendCreateTimeout)
	require.Len(t, logs.All(), 1) // coalesced callers do not duplicate lifecycle logs
	f := logs.All()[0].ContextMap()
	require.Equal(t, "connect", f["create_stage"])
	require.EqualValues(t, state.diagnostics.id, f["create_id"])
	require.EqualValues(t, 1, f["connect_attempts"])
	require.NotContains(t, f, "sql")
	require.NotContains(t, f, "payload")
}

func TestBackendCreateDiagnosticsRealConnection(t *testing.T) {
	// t.TempDir includes the test name, exceeding macOS's Unix socket limit.
	dir, err := os.MkdirTemp("", "mo-diag-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	path := filepath.Join(dir, "rpc.sock")
	addr := "unix://" + path
	app := newTestAppWithAddr(t, addr, path, func(goetty.IOSession, interface{}, uint64) error { return nil })
	require.NoError(t, app.Start())
	defer app.Stop()
	d := newBackendCreateDiagnostics(time.Now())
	d.enter(createInitialize)
	b, err := NewRemoteBackend(addr, newTestCodec(), WithBackendMetrics(newMetrics(t.Name())), withBackendCreateDiagnostics(d))
	require.NoError(t, err)
	defer b.Close()
	f := diagnosticFields(d, time.Now())
	require.EqualValues(t, 1, f["connect_attempts"])
	require.Equal(t, "finalize", f["create_stage"])
	for _, stage := range []string{"initialize", "close_connection", "connect", "read_loop", "write_loop"} {
		require.Greater(t, f["create_"+stage+"_elapsed"].(time.Duration), time.Duration(0), stage)
	}
}

func BenchmarkBackendCreateDiagnostics(b *testing.B) {
	b.ReportAllocs()
	for range b.N {
		d := newBackendCreateDiagnostics(time.Now())
		for stage := createInitialize; stage <= createComplete; stage++ {
			d.enter(stage)
		}
	}
}
