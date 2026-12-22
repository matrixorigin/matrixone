// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package python

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
	"github.com/stretchr/testify/require"
)

var realWorkerBenchmarkRun atomic.Uint64

func TestRuntimeExecutesAgainstRealPythonWorker(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err, "python3 is required for the real worker contract test")
	workerPath := realWorkerPath(t)
	port := realWorkerPort(t)

	cmd := startRealWorker(t, python, workerPath, port)
	artifactFS, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	artifactStore, err := NewFileArtifactStore(artifactFS, DefaultMaxArtifactBytes)
	require.NoError(t, err)

	cfg := ClientConfig{
		Enabled:         true,
		AllowUnisolated: true,
		ServerAddress:   "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:   1 << 20,
		// Keep the integration path deliberately smaller than the input so a
		// single Gateway.Execute exercises more than one W=1 batch and the
		// bounded handler burst reuse contract.
		MaxBatchRows:         2,
		MaxActiveInvocations: 2,
		RequestTimeout:       5 * time.Second,
		MaxTerminalEntries:   32,
		MaxTerminalBytes:     1 << 20,
		TerminalRecordTTL:    time.Minute,
	}
	gateway, err := NewRuntime(cfg, artifactStore)
	require.NoError(t, err)
	defer func() {
		_ = gateway.Close()
		stopRealWorker(cmd)
	}()

	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, gateway.CheckLanguageReady(readyContext, udf.LanguagePython))
	cancel()

	t.Run("definition validation", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "executed")
		source := fmt.Sprintf(
			"from pathlib import Path\nPath(%q).write_text('executed')\ndef add(ctx, value): return value\n",
			marker,
		)
		valid := integrationInvocationForArgs(
			ModeScalar, "add", source,
			[]types.Type{types.T_int64.ToType()}, nil, 0,
			protocol.FencingTuple{AccountID: 1, StatementID: "definition-validation", GroupID: testGroupID("definition-validation-group"), GroupEpoch: 1, InvocationID: "valid", LeaseEpoch: 1},
		)
		publishIntegrationArtifact(t, artifactStore, valid)
		definition := routineDefinitionForIntegration(valid)
		validationContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		require.NoError(t, gateway.ValidateDefinition(validationContext, definition))
		cancel()
		require.NoFileExists(t, marker, "definition validation executed top-level Python code")

		invalidLanguage := routineDefinitionForIntegration(valid)
		invalidLanguage.Language = ""
		validationContext, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		err = gateway.ValidateDefinition(validationContext, invalidLanguage)
		cancel()
		require.ErrorContains(t, err, "unsupported UDF language")

		invalid := integrationInvocationForArgs(
			ModeScalar, "add", "def add(ctx, value) return value",
			[]types.Type{types.T_int64.ToType()}, nil, 0,
			protocol.FencingTuple{AccountID: 1, StatementID: "definition-validation-invalid", GroupID: testGroupID("definition-validation-invalid-group"), GroupEpoch: 1, InvocationID: "invalid", LeaseEpoch: 1},
		)
		publishIntegrationArtifact(t, artifactStore, invalid)
		validationContext, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		err := gateway.ValidateDefinition(validationContext, routineDefinitionForIntegration(invalid))
		cancel()
		require.ErrorContains(t, err, "USER_CODE: Python syntax error")
	})

	t.Run("scalar", func(t *testing.T) {
		input, mp := integrationInput(t, []int64{1, 2, 3})
		defer func() {
			input.Free(mp)
			mpool.DeleteMPool(mp)
		}()
		result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
		defer result.Free()
		invocation := integrationInvocation(ModeScalar, "def add(ctx, value): return value + 10", input, protocol.FencingTuple{
			AccountID: 1, StatementID: "real-flight-scalar", GroupID: testGroupID("real-flight-scalar-group"),
			GroupEpoch: 1, InvocationID: "real-flight-scalar-invocation", LeaseEpoch: 1,
		})
		publishIntegrationArtifact(t, artifactStore, invocation)
		require.NoError(t, gateway.Execute(context.Background(), invocation, result, mp))
		require.Equal(t, uint64(1), invocation.Tuple.LeaseEpoch, "Gateway must not mutate the caller's tuple when attaching the worker lease")
		require.Equal(t, []int64{11, 12, 13}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
	})

	t.Run("multi-value", func(t *testing.T) {
		testRealWorkerMultiValue(t, gateway, artifactStore)
	})

	for _, mode := range []string{ModeScalar, ModeVector} {
		t.Run("JSON canonical text/"+mode, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			typ := types.T_json.ToType()
			input := vector.NewVec(typ, mp)
			defer input.Free(mp)
			// ByteJson renders this finite number as 0.000001. Python's
			// loads/dumps would rewrite it to 1e-06, violating the shared
			// compact-text contract before the handler even runs.
			value, err := types.ParseStringToByteJson("0.000001")
			require.NoError(t, err)
			raw, err := value.Marshal()
			require.NoError(t, err)
			for _, null := range []bool{false, true, false} {
				require.NoError(t, vector.AppendBytes(input, raw, null, mp))
			}
			result := vector.NewFunctionResultWrapper(typ, mp)
			defer result.Free()
			invocation := integrationInvocationForArgs(
				mode, "identity", "def identity(ctx, value): return value",
				[]types.Type{typ}, []*vector.Vector{input}, 3,
				protocol.FencingTuple{AccountID: 1, StatementID: "json-" + mode,
					GroupID: testGroupID("json-group-" + mode), GroupEpoch: 1, InvocationID: "json-" + mode, LeaseEpoch: 1},
			)
			invocation.ReturnType = typ
			descriptor, err := NewTypeDescriptor(typ)
			require.NoError(t, err)
			invocation.DefinitionFingerprint, err = DefinitionFingerprint(
				invocation.DefinitionSchemaVersion, invocation.Handler, invocation.Mode,
				invocation.NullPolicy, invocation.ABIContract, invocation.AdapterVersion,
				invocation.ArtifactDigest, invocation.EnvironmentDigest, invocation.SDKVersion,
				[]TypeDescriptor{descriptor}, []TypeDescriptor{descriptor},
			)
			require.NoError(t, err)
			publishIntegrationArtifact(t, artifactStore, invocation)
			require.NoError(t, gateway.Execute(context.Background(), invocation, result, mp))
			output := result.GetResultVector()
			require.Equal(t, 3, output.Length())
			require.True(t, output.IsNull(1))
			for _, row := range []int{0, 2} {
				require.False(t, output.IsNull(uint64(row)))
				require.Equal(t, "0.000001", types.DecodeJson(output.GetBytesAt(row)).String())
			}
		})
	}

	t.Run("zero-argument scalar", func(t *testing.T) {
		mp := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(mp)
		result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
		defer result.Free()
		invocation := integrationInvocationForArgs(
			ModeScalar,
			"add",
			"def add(ctx): return 42",
			nil,
			nil,
			1,
			protocol.FencingTuple{
				AccountID: 1, StatementID: "real-flight-zero-arg-scalar", GroupID: testGroupID("real-flight-zero-arg-scalar-group"),
				GroupEpoch: 1, InvocationID: "real-flight-zero-arg-scalar-invocation", LeaseEpoch: 1,
			},
		)
		publishIntegrationArtifact(t, artifactStore, invocation)
		require.NoError(t, gateway.Execute(context.Background(), invocation, result, mp))
		require.Equal(t, []int64{42}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
	})

	t.Run("vector", func(t *testing.T) {
		input, mp := integrationInput(t, []int64{4, 5, 6})
		defer func() {
			input.Free(mp)
			mpool.DeleteMPool(mp)
		}()
		result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
		defer result.Free()
		invocation := integrationInvocation(
			ModeVector,
			"import pyarrow as pa\ndef add(ctx, values): return pa.array([value.as_py() + 20 for value in values], type=pa.int64())",
			input,
			protocol.FencingTuple{
				AccountID: 1, StatementID: "real-flight-vector", GroupID: testGroupID("real-flight-vector-group"),
				GroupEpoch: 1, InvocationID: "real-flight-vector-invocation", LeaseEpoch: 1,
			},
		)
		publishIntegrationArtifact(t, artifactStore, invocation)
		require.NoError(t, gateway.Execute(context.Background(), invocation, result, mp))
		require.Equal(t, []int64{24, 25, 26}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
	})

	t.Run("zero-argument vector", func(t *testing.T) {
		const rows = 4
		resultMP := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(resultMP)
		result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), resultMP)
		defer result.Free()
		source := "import pyarrow as pa\ndef add(ctx): return pa.array([ctx.num_rows] * ctx.num_rows, type=pa.int64())"
		invocation := integrationZeroArgVectorInvocation(source, rows, protocol.FencingTuple{
			AccountID: 1, StatementID: "real-flight-zero-arg", GroupID: testGroupID("real-flight-zero-arg-group"),
			GroupEpoch: 1, InvocationID: "real-flight-zero-arg-invocation", LeaseEpoch: 1,
		})
		publishIntegrationArtifact(t, artifactStore, invocation)
		require.NoError(t, gateway.Execute(context.Background(), invocation, result, resultMP))
		// MaxBatchRows is two, so each vector invocation receives the exact
		// physical batch shape rather than the total statement length.
		require.Equal(t, []int64{2, 2, 2, 2}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
	})
}

func TestSupervisorExecutesAgainstRealPythonWorker(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err, "python3 is required for the Supervisor integration test")
	workerPath := realWorkerPath(t)
	port := realWorkerPort(t)
	supervisor, err := NewSupervisor(Config{
		Address: "127.0.0.1:" + strconv.Itoa(port),
		Path:    filepath.Dir(workerPath),
		Python:  python,
		// Every pool setting reaches the worker as a flag it accepts.
		HandlerSlots:         12,
		PoolChildren:         30,
		PoolIdleTime:         30 * time.Second,
		PoolMaxAge:           5 * time.Minute,
		PoolWorkBatches:      1000,
		PoolMemory:           1 << 30,
		ChildMemory:          1 << 29,
		PoolPinnedPerAccount: 3,
	})
	require.NoError(t, err)
	require.NoError(t, supervisor.Start())
	workerDone := supervisor.Done()
	require.NotNil(t, workerDone)
	t.Cleanup(func() {
		_ = supervisor.Close()
	})
	err = waitForWorkerPort(port, workerDone, workerStartupLimit)
	require.NoError(t, err, "worker exit: %v", supervisor.Err())

	artifactFS, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	artifactStore, err := NewFileArtifactStore(artifactFS, DefaultMaxArtifactBytes)
	require.NoError(t, err)
	gateway, err := NewRuntime(ClientConfig{
		Enabled:                  true,
		AllowUnisolated:          true,
		ServerAddress:            "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:            1 << 20,
		MaxBatchRows:             2,
		MaxInvocationRows:        32,
		MaxInvocationResultBytes: 1 << 20,
		RequestTimeout:           5 * time.Second,
		MaxTerminalEntries:       16,
		MaxTerminalBytes:         1 << 20,
		TerminalRecordTTL:        time.Minute,
	}, artifactStore)
	require.NoError(t, err)
	defer gateway.Close()
	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, gateway.CheckLanguageReady(readyContext, udf.LanguagePython))
	cancel()
	// K follows the worker's H.
	require.Equal(t, 12, gateway.Client().Stats().ActiveLimit)

	input, mp := integrationInput(t, []int64{5, 6, 7})
	defer func() {
		input.Free(mp)
		mpool.DeleteMPool(mp)
	}()
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
	defer result.Free()
	invocation := integrationInvocation(ModeScalar, "def add(ctx, value): return value + 30", input, protocol.FencingTuple{
		AccountID: 1, StatementID: "supervisor-flight", GroupID: testGroupID("supervisor-flight-group"),
		GroupEpoch: 1, InvocationID: "supervisor-flight-invocation", LeaseEpoch: 1,
	})
	publishIntegrationArtifact(t, artifactStore, invocation)
	require.NoError(t, gateway.Execute(context.Background(), invocation, result, mp))
	require.Equal(t, []int64{35, 36, 37}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
	// The next call of the statement's group runs on the same child.
	invocation.Tuple.GroupEpoch, invocation.Tuple.InvocationID = 2, "supervisor-flight-invocation-2"
	require.NoError(t, gateway.Execute(context.Background(), invocation, result, mp))
	require.Equal(t, []int64{35, 36, 37}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
	status := gateway.StatusSnapshot(context.Background(), udf.LanguagePython)
	require.True(t, status.Ready, status.Reason)
	require.Equal(t, int32(12), status.MaxHandlerProcesses)
	require.Equal(t, int32(12), status.MaxActiveInvocations)
	require.Equal(t, int64(1), status.Pool.ChildrenSpawned)
	require.Equal(t, int64(1), status.Pool.ReusedCalls)
	require.Equal(t, int64(1), status.Pool.IdleChildren)
	require.Positive(t, status.Pool.ResidentBytes)
	// CloseGroup reaches the worker: the group is fenced, so a later call of
	// it fails. The close is asynchronous, and the worker never fences a group
	// with a call in progress, so it is sent again between attempts, as the CN
	// sends it after a group's last call; each attempt is a new epoch.
	gateway.CloseGroup(udf.LanguagePython, 1, invocation.Tuple.GroupID)
	require.Eventually(t, func() bool {
		invocation.Tuple.GroupEpoch++
		invocation.Tuple.InvocationID = fmt.Sprintf("supervisor-flight-invocation-%d", invocation.Tuple.GroupEpoch)
		err := gateway.Execute(context.Background(), invocation, result, mp)
		if err != nil && strings.Contains(err.Error(), "execution group epoch is already closed") {
			return true
		}
		require.NoError(t, err)
		gateway.CloseGroup(udf.LanguagePython, 1, invocation.Tuple.GroupID)
		return false
	}, 10*time.Second, 50*time.Millisecond)
	select {
	case <-workerDone:
		t.Fatal("Python worker exited during a successful Supervisor integration")
	default:
	}
}

func publishIntegrationArtifact(t testing.TB, store *FileArtifactStore, invocation *udf.Invocation) {
	t.Helper()
	source := invocation.Source
	require.NotEmpty(t, source)
	_, err := store.Publish(context.Background(), invocation.FunctionRef.AccountID, invocation.Handler, source)
	require.NoError(t, err)
	invocation.Source = ""
}

func TestRuntimeRejectsThePreviousWorkerLeaseAfterRestart(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err, "python3 is required for the real worker contract test")
	workerPath := realWorkerPath(t)
	port := realWorkerPort(t)
	first := startRealWorker(t, python, workerPath, port)

	cfg := ClientConfig{
		Enabled:              true,
		AllowUnisolated:      true,
		ServerAddress:        "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:        1 << 20,
		MaxBatchRows:         1024,
		MaxActiveInvocations: 1,
		RequestTimeout:       2 * time.Second,
		MaxTerminalEntries:   32,
		MaxTerminalBytes:     1 << 20,
		TerminalRecordTTL:    time.Minute,
	}
	gateway, err := NewInlineRuntime(cfg)
	require.NoError(t, err)
	defer gateway.Close()
	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, gateway.CheckLanguageReady(readyContext, udf.LanguagePython))
	cancel()

	stopRealWorker(first)
	second := startRealWorker(t, python, workerPath, port)
	defer stopRealWorker(second)

	input, mp := integrationInput(t, []int64{9})
	defer func() {
		input.Free(mp)
		mpool.DeleteMPool(mp)
	}()
	firstResult := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
	defer firstResult.Free()
	firstInvocation := integrationInvocation(ModeScalar, "def add(ctx, value): return value + 1", input, protocol.FencingTuple{
		AccountID: 1, StatementID: "restart-statement", GroupID: testGroupID("restart-group"), GroupEpoch: 1,
		InvocationID: "restart-invocation", LeaseEpoch: 1,
	})
	// The Gateway has a cached lease from the first worker. The second worker
	// must reject it before handler admission; the failed invocation is never
	// transparently replayed.
	require.Error(t, gateway.Execute(context.Background(), firstInvocation, firstResult, mp))
	require.Equal(t, uint64(1), firstInvocation.Tuple.LeaseEpoch)

	secondResult := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
	defer secondResult.Free()
	secondInvocation := integrationInvocation(ModeScalar, "def add(ctx, value): return value + 1", input, protocol.FencingTuple{
		AccountID: 1, StatementID: "restart-statement", GroupID: testGroupID("restart-group-2"), GroupEpoch: 1,
		InvocationID: "restart-invocation-2", LeaseEpoch: 1,
	})
	require.NoError(t, gateway.Execute(context.Background(), secondInvocation, secondResult, mp))
	require.Equal(t, []int64{10}, vector.MustFixedColNoTypeCheck[int64](secondResult.GetResultVector()))
}

func TestRuntimeReadinessRefreshesLeaseAfterWorkerRestart(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err, "python3 is required for the real worker contract test")
	workerPath := realWorkerPath(t)
	port := realWorkerPort(t)
	first := startRealWorker(t, python, workerPath, port)

	gateway, err := NewInlineRuntime(ClientConfig{
		Enabled:              true,
		AllowUnisolated:      true,
		ServerAddress:        "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:        1 << 20,
		MaxBatchRows:         1024,
		MaxActiveInvocations: 1,
		RequestTimeout:       2 * time.Second,
		MaxTerminalEntries:   32,
		MaxTerminalBytes:     1 << 20,
		TerminalRecordTTL:    time.Minute,
	})
	require.NoError(t, err)
	defer gateway.Close()

	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, gateway.CheckLanguageReady(readyContext, udf.LanguagePython))
	cancel()
	firstEpoch := gateway.Client().Stats().LeaseEpoch
	require.NotZero(t, firstEpoch)

	stopRealWorker(first)
	second := startRealWorker(t, python, workerPath, port)
	defer stopRealWorker(second)

	// CheckLanguageReady is a live admission check. It must probe the
	// replacement worker rather than returning the cached success from the
	// previous process, even though the endpoint and software contract are the
	// same.
	readyContext, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, gateway.CheckLanguageReady(readyContext, udf.LanguagePython))
	cancel()
	secondEpoch := gateway.Client().Stats().LeaseEpoch
	require.NotZero(t, secondEpoch)
	require.NotEqual(t, firstEpoch, secondEpoch, "readiness must bind to the replacement worker instance")
}

func TestRuntimeCloseCancelsAnInFlightExchange(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err, "python3 is required for the real worker contract test")
	workerPath := realWorkerPath(t)
	port := realWorkerPort(t)
	worker := startRealWorker(t, python, workerPath, port)

	marker := filepath.Join(t.TempDir(), "handler-started")
	// The handler has a deterministic start barrier and then never returns on
	// its own. Gateway.Close must cancel the Flight exchange and cause the
	// worker's independent cleanup path to terminate this process group.
	source := fmt.Sprintf(`import pathlib
import time

def add(ctx, value):
    marker = pathlib.Path(%q)
    pending = marker.with_suffix(".tmp")
    pending.write_text(str(__import__("os").getpid()))
    pending.replace(marker)
    while True:
        time.sleep(1)
`, marker)

	const requestTimeout = 30 * time.Second
	const closeTimeout = 5 * time.Second
	gateway, err := NewInlineRuntime(ClientConfig{
		Enabled:              true,
		AllowUnisolated:      true,
		ServerAddress:        "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:        1 << 20,
		MaxBatchRows:         1,
		MaxActiveInvocations: 1,
		RequestTimeout:       requestTimeout,
		MaxTerminalEntries:   32,
		MaxTerminalBytes:     1 << 20,
		TerminalRecordTTL:    time.Minute,
	})
	require.NoError(t, err)
	closeStarted := false
	defer func() {
		// A timed-out Close may still own the gateway lock.
		if !closeStarted {
			_ = gateway.Close()
		}
		stopRealWorker(worker)
	}()

	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, gateway.CheckLanguageReady(readyContext, udf.LanguagePython))
	cancel()

	input, mp := integrationInput(t, []int64{1})
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
	invocation := integrationInvocation(ModeScalar, source, input, protocol.FencingTuple{
		AccountID: 1, StatementID: "gateway-close", GroupID: testGroupID("gateway-close-group"),
		GroupEpoch: 1, InvocationID: "gateway-close-invocation", LeaseEpoch: 1,
	})
	// Reserve the full Close assertion window before Execute can time out.
	requestBy := time.Now().Add(requestTimeout)
	deadline := time.NewTimer(requestTimeout - closeTimeout)
	defer deadline.Stop()
	exchangeCtx, cancelExchange := context.WithCancel(t.Context())
	defer cancelExchange()
	done := make(chan error, 1)
	go func() {
		done <- gateway.Execute(exchangeCtx, invocation, result, mp)
	}()

	// Allow cold Python imports within the invocation's budget. An early
	// transport failure must surface here, before testing Close latency.
	started := time.NewTicker(10 * time.Millisecond)
	defer started.Stop()
waitForHandler:
	for {
		select {
		case err := <-done:
			t.Fatalf("exchange ended before handler startup: %v", err)
		case <-deadline.C:
			t.Fatal("handler did not reach the cancellation barrier within the request timeout")
		case <-started.C:
			if _, err := os.Stat(marker); err == nil {
				break waitForHandler
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			}
		}
	}
	// A ready marker and an already-ended exchange can be observed in the
	// same poll. Do not count an earlier failure as a cancellation by Close.
	select {
	case err := <-done:
		t.Fatalf("exchange ended before Gateway.Close: %v", err)
	default:
	}

	// Close itself can block. Both it and Execute must finish inside one
	// window that ends before the request could expire on its own.
	closeBy := time.Now().Add(closeTimeout)
	require.True(t, closeBy.Before(requestBy), "handler startup left no time to verify cancellation")
	shutdown := time.NewTimer(time.Until(closeBy))
	defer shutdown.Stop()
	closed := make(chan error, 1)
	closeStarted = true
	go func() { closed <- gateway.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-shutdown.C:
		t.Fatal("Gateway.Close did not return within the shutdown budget")
	}
	select {
	case err := <-done:
		require.True(t, time.Now().Before(closeBy), "exchange exceeded the shutdown budget")
		require.Error(t, err, "closing the Gateway must not report a successful in-flight invocation")
		class, _ := classifyStatusError(err)
		require.NotEqual(t, udf.RuntimeStatusTimeout, class, "exchange timed out instead of being canceled: %v", err)
	case <-shutdown.C:
		t.Fatal("Gateway.Close did not cancel the in-flight exchange")
	}
	pidBytes, err := os.ReadFile(marker)
	require.NoError(t, err)
	handlerPID, err := strconv.Atoi(string(pidBytes))
	require.NoError(t, err)
	if runtime.GOOS != "windows" {
		require.Eventually(t, func() bool {
			return syscall.Kill(handlerPID, 0) != nil
		}, 5*time.Second, 10*time.Millisecond, "handler process survived Gateway.Close")
	}
	// The transport error is only half of the shutdown contract.  The owner
	// cleanup must also have removed the active admission, released K, and
	// retained exactly one terminal fence for the accepted Open.  Inspect these
	// after Execute has returned so the assertion is about the real Flight path,
	// rather than a helper's cleanup callback.
	stats := gateway.Client().Stats()
	require.Zero(t, stats.AdmittedGroups)
	require.Zero(t, stats.ActiveInvocations)
	require.Equal(t, 1, stats.ClosedGroups, "the accepted Open closes its group epoch")
	require.Equal(t, 1, stats.LedgerEntries, "accepted Open retains one terminal tombstone")

	input.Free(mp)
	result.Free()
	mpool.DeleteMPool(mp)
}

// BenchmarkRuntimeRealPythonWorkerBurst measures the real Flight path with a
// fixed two-row batch. The first sub-benchmark performs eight independent
// one-batch invocations; the second performs one invocation containing eight
// batches. The handler records module loads in a test-owned file, which makes
// the child/import count observable instead of inferring reuse from elapsed
// time. This is a W=1 comparison: it measures bounded burst reuse and does not
// claim a W>1 pipeline benefit.
func BenchmarkRuntimeRealPythonWorkerBurst(b *testing.B) {
	python, err := exec.LookPath("python3")
	if err != nil {
		b.Skip("python3 is required for the real worker benchmark")
	}
	workerPath := realWorkerPath(b)
	port := realWorkerPort(b)
	worker := startRealWorker(b, python, workerPath, port)
	defer stopRealWorker(worker)

	gateway, err := NewInlineRuntime(ClientConfig{
		Enabled:                  true,
		AllowUnisolated:          true,
		ServerAddress:            "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:            1 << 20,
		MaxBatchRows:             2,
		MaxActiveInvocations:     2,
		MaxInvocationRows:        1024,
		MaxInvocationResultBytes: 1 << 20,
		RequestTimeout:           30 * time.Second,
		MaxTerminalEntries:       1024,
		MaxTerminalBytes:         1 << 20,
		TerminalRecordTTL:        time.Minute,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer gateway.Close()
	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := gateway.CheckLanguageReady(readyContext, udf.LanguagePython); err != nil {
		cancel()
		b.Fatal(err)
	}
	cancel()

	benchmark := func(b *testing.B, rows, calls int, label string) {
		marker := filepath.Join(b.TempDir(), label+"-module-loads")
		runID := realWorkerBenchmarkRun.Add(1)
		source := fmt.Sprintf(`from pathlib import Path
with Path(%q).open("a", encoding="utf-8") as marker:
    marker.write("loaded\n")

def add(ctx, value):
    return value + 1
`, marker)
		input, mp := integrationInput(b, make([]int64, rows))
		for index := range make([]int64, rows) {
			vector.MustFixedColNoTypeCheck[int64](input)[index] = int64(index)
		}
		result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
		defer func() {
			input.Free(mp)
			result.Free()
			mpool.DeleteMPool(mp)
		}()

		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			for call := 0; call < calls; call++ {
				invocation := integrationInvocation(
					ModeScalar, source, input,
					protocol.FencingTuple{
						AccountID:    1,
						StatementID:  fmt.Sprintf("benchmark-%s-%d-%d-%d", label, runID, iteration, call),
						GroupID:      testGroupID(fmt.Sprintf("benchmark-%s-group-%d-%d-%d", label, runID, iteration, call)),
						GroupEpoch:   1,
						InvocationID: fmt.Sprintf("benchmark-%s-invocation-%d-%d-%d", label, runID, iteration, call),
						LeaseEpoch:   1,
					},
				)
				if err := gateway.Execute(context.Background(), invocation, result, mp); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.StopTimer()
		loads, err := os.ReadFile(marker)
		if err != nil {
			b.Fatal(err)
		}
		actualLoads := strings.Count(string(loads), "loaded\n")
		if actualLoads == 0 {
			b.Fatal("the handler did not record a module load")
		}
		b.ReportMetric(float64(rows*calls*b.N)/float64(b.Elapsed().Nanoseconds())*1e9, "rows/s")
		b.Logf("batches/invocation=%d module_loads=%d", rows/2, actualLoads)
	}

	b.Run("eight_independent_one_batch_invocations", func(b *testing.B) {
		benchmark(b, 2, 8, "independent")
	})
	b.Run("one_eight_batch_invocation", func(b *testing.B) {
		benchmark(b, 16, 1, "burst")
	})
}

// BenchmarkRuntimeRealPythonWorkerLargeBatch compares the two handler modes
// on one 8,192-row batch. The small-batch burst benchmark above is dominated
// by process startup and Flight control traffic; this benchmark makes the
// scalar conversion cost visible while keeping the complete Gateway/Flight/
// worker/materialization path intact.
func BenchmarkRuntimeRealPythonWorkerLargeBatch(b *testing.B) {
	python, err := exec.LookPath("python3")
	if err != nil {
		b.Skip("python3 is required for the real worker benchmark")
	}
	workerPath := realWorkerPath(b)
	port := realWorkerPort(b)
	worker := startRealWorker(b, python, workerPath, port)
	defer stopRealWorker(worker)

	gateway, err := NewInlineRuntime(ClientConfig{
		Enabled:                  true,
		AllowUnisolated:          true,
		ServerAddress:            "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchBytes:            1 << 20,
		MaxBatchRows:             8192,
		MaxActiveInvocations:     2,
		MaxInvocationRows:        1 << 20,
		MaxInvocationResultBytes: 1 << 20,
		RequestTimeout:           30 * time.Second,
		MaxTerminalEntries:       1024,
		MaxTerminalBytes:         1 << 20,
		TerminalRecordTTL:        time.Minute,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer gateway.Close()
	readyContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := gateway.CheckLanguageReady(readyContext, udf.LanguagePython); err != nil {
		cancel()
		b.Fatal(err)
	}
	cancel()

	const rows = 8192
	run := func(b *testing.B, mode, source, label string) {
		input, mp := integrationInput(b, make([]int64, rows))
		defer func() {
			input.Free(mp)
			mpool.DeleteMPool(mp)
		}()
		result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
		defer result.Free()
		b.ReportAllocs()
		b.SetBytes(int64(rows * 8))
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			runID := realWorkerBenchmarkRun.Add(1)
			invocation := integrationInvocationForArgs(
				mode, "add", source, []types.Type{types.T_int64.ToType()},
				[]*vector.Vector{input}, rows,
				protocol.FencingTuple{
					AccountID: 1, StatementID: fmt.Sprintf("large-%s-%d-%d", label, runID, iteration),
					GroupID: testGroupID(fmt.Sprintf("large-%s-group-%d-%d", label, runID, iteration)), GroupEpoch: 1,
					InvocationID: fmt.Sprintf("large-%s-invocation-%d-%d", label, runID, iteration), LeaseEpoch: 1,
				},
			)
			if err := gateway.Execute(context.Background(), invocation, result, mp); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(rows*b.N)/float64(b.Elapsed().Nanoseconds())*1e9, "rows/s")
	}

	b.Run("scalar", func(b *testing.B) {
		run(b, ModeScalar, "def add(ctx, value): return value + 1", "scalar")
	})
	b.Run("vector", func(b *testing.B) {
		run(b, ModeVector, "import pyarrow.compute as pc\ndef add(ctx, values): return pc.add(values, 1)", "vector")
	})
}

func realWorkerPath(t testing.TB) string {
	t.Helper()
	_, sourceFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	path := filepath.Join(filepath.Dir(sourceFile), "worker", "worker.py")
	_, err := os.Stat(path)
	require.NoError(t, err)
	return path
}

// realWorkerPort admits the complete worker fixture before selecting its port.
// Arrow/Flight startup and handler subprocesses share the runner with embedded
// clusters; account for them before starting the existing readiness deadline.
func realWorkerPort(t testing.TB) int {
	t.Helper()
	lease, err := clusteradmission.Acquire(t.Context(), clusteradmission.Exclusive)
	require.NoError(t, err)
	// Registered before each worker's cleanup, so capacity is released only
	// after workers (including both generations of restart tests) are stopped.
	t.Cleanup(func() { require.NoError(t, lease.Release()) })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

// workerStartupLimit bounds the start of a worker that is still running. The
// first worker of the package reads Python and Arrow from a cold disk, and
// other test packages share the runner: 5 seconds were not enough in CI. A
// worker that died ends the wait at once and does not use up this limit.
const workerStartupLimit = time.Minute

var errWorkerExited = errors.New("Python worker exited before it listened")

// waitForWorkerPort returns when a worker listens on port, or with
// errWorkerExited as soon as exited is closed.
func waitForWorkerPort(port int, exited <-chan struct{}, limit time.Duration) error {
	timeout := time.NewTimer(limit)
	defer timeout.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		connection, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(port), 100*time.Millisecond)
		if err == nil {
			return connection.Close()
		}
		select {
		case <-exited:
			return errWorkerExited
		case <-timeout.C:
			return fmt.Errorf("Python worker is running but did not listen within %s: %w", limit, err)
		case <-ticker.C:
		}
	}
}

// workerOutput copies the output of a worker to the test's output and keeps the
// first maxWorkerOutput bytes for the failure message. The pipe ends when the worker does, so closed tells
// that it exited without reaping it: until Wait, its process group ID cannot be
// reused, and stopRealWorker can signal the group safely.
const maxWorkerOutput = 64 << 10

type workerOutput struct {
	mu     sync.Mutex
	text   bytes.Buffer
	closed chan struct{}
}

// Write never fails: an error would end the copy and make a running worker look
// like one that exited.
func (o *workerOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.text.Write(p[:min(len(p), maxWorkerOutput-o.text.Len())])
	_, _ = os.Stdout.Write(p)
	return len(p), nil
}

func (o *workerOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}

func startWithOutput(cmd *exec.Cmd) (*workerOutput, error) {
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout, cmd.Stderr = writer, writer
	err = cmd.Start()
	_ = writer.Close()
	if err != nil {
		_ = reader.Close()
		return nil, err
	}
	output := &workerOutput{closed: make(chan struct{})}
	go func() {
		defer close(output.closed)
		defer reader.Close()
		_, _ = io.Copy(output, reader)
	}()
	return output, nil
}

func startRealWorker(t testing.TB, python, workerPath string, port int) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(python, workerPath, "--address=grpc+tcp://127.0.0.1:"+strconv.Itoa(port))
	cmd.Env = append(os.Environ(), "PYTHONUNBUFFERED=1")
	if runtime.GOOS != "windows" {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	output, err := startWithOutput(cmd)
	require.NoError(t, err)
	// Own cleanup before readiness can fail; Fatal also runs test cleanups.
	t.Cleanup(func() { stopRealWorker(cmd) })
	if err := waitForWorkerPort(port, output.closed, workerStartupLimit); err != nil {
		if errors.Is(err, errWorkerExited) {
			// Not a bare Wait: a worker that only closed its output still runs.
			// The status of one that exited stays its own.
			stopRealWorker(cmd)
			err = fmt.Errorf("%w: %s", err, cmd.ProcessState)
		}
		t.Fatalf("%v\nworker output:\n%s", err, output)
	}
	return cmd
}

func stopRealWorker(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil || cmd.ProcessState != nil {
		return
	}
	if runtime.GOOS != "windows" {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	} else {
		_ = cmd.Process.Kill()
	}
	_ = cmd.Wait()
}

func integrationInput(t testing.TB, values []int64) (*vector.Vector, *mpool.MPool) {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	input := vector.NewVec(types.T_int64.ToType(), mp)
	for _, value := range values {
		require.NoError(t, vector.AppendFixed(input, value, false, mp))
	}
	return input, mp
}

func integrationInvocation(mode, source string, input *vector.Vector, tuple protocol.FencingTuple) *udf.Invocation {
	return integrationInvocationForArgs(
		mode, "add", source,
		[]types.Type{types.T_int64.ToType()}, []*vector.Vector{input}, input.Length(), tuple,
	)
}

func integrationZeroArgVectorInvocation(source string, length int, tuple protocol.FencingTuple) *udf.Invocation {
	return integrationInvocationForArgs(ModeVector, "add", source, nil, nil, length, tuple)
}

func integrationInvocationForArgs(
	mode, handler, source string,
	args []types.Type,
	inputs []*vector.Vector,
	length int,
	tuple protocol.FencingTuple,
) *udf.Invocation {
	environmentDigest := func() string {
		digest, _ := udf.PythonEnvironmentDigest()
		return digest
	}()
	argumentDescriptors := make([]TypeDescriptor, len(args))
	for index, typ := range args {
		argumentDescriptors[index], _ = NewTypeDescriptor(typ)
	}
	returnDescriptor, _ := NewTypeDescriptor(types.T_int64.ToType())
	statementValues := map[string]string{
		"statement_id":                    tuple.StatementID,
		"statement_timestamp_utc":         "1704067200123456",
		"session_timezone_kind":           "FIXED_OFFSET",
		"session_timezone_offset_minutes": "+480",
		"sql_mode":                        "[\"ANSI\",\"STRICT_TRANS_TABLES\"]",
		"current_database":                "udf_integration",
		"current_user":                    "root",
		"current_role":                    "writer",
		"connection_collation":            "utf8mb4_bin",
	}
	statementContext, _ := udf.StatementContextFromMap(statementValues)
	return &udf.Invocation{
		FunctionRef: udf.FunctionRef{
			AccountID: tuple.AccountID, DatabaseID: 2, FunctionID: 3, Revision: 1, NamespaceVersion: 1,
		},
		Language:                udf.LanguagePython,
		Handler:                 handler,
		Source:                  source,
		Args:                    args,
		ReturnType:              types.T_int64.ToType(),
		Inputs:                  inputs,
		Length:                  length,
		Mode:                    mode,
		NullPolicy:              NullCallHandler,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		SDKVersion:              udf.PythonSDKVersion,
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest(handler, source),
		EnvironmentDigest:       environmentDigest,
		DefinitionFingerprint: func() string {
			fingerprint, _ := DefinitionFingerprint(
				udf.PythonDefinitionSchemaVersion,
				handler, mode, NullCallHandler,
				udf.PythonABIContract, udf.PythonAdapterVersion,
				udf.PythonInlineArtifactDigest(handler, source), environmentDigest,
				udf.PythonSDKVersion, argumentDescriptors, []TypeDescriptor{returnDescriptor},
			)
			return fingerprint
		}(),
		CallsiteID:       "python/integration",
		MayError:         true,
		SecurityMode:     "INVOKER",
		StatementContext: statementContext,
		SecurityFrame: &udf.SecurityFrame{
			ContractVersion: udf.SecurityFrameContractVersion,
			Mode:            "INVOKER",
		},
		Context: statementValues,
		Tuple:   tuple,
	}
}

func routineDefinitionForIntegration(invocation *udf.Invocation) *udf.RoutineDefinition {
	return &udf.RoutineDefinition{
		Language:                udf.LanguagePython,
		AccountID:               invocation.FunctionRef.AccountID,
		Handler:                 invocation.Handler,
		Args:                    append([]types.Type(nil), invocation.Args...),
		ReturnType:              invocation.ReturnType,
		ReturnTypes:             invocation.ReturnTypes,
		Mode:                    invocation.Mode,
		NullPolicy:              invocation.NullPolicy,
		ABIContract:             invocation.ABIContract,
		AdapterVersion:          invocation.AdapterVersion,
		SDKVersion:              invocation.SDKVersion,
		DefinitionSchemaVersion: invocation.DefinitionSchemaVersion,
		ArtifactDigest:          invocation.ArtifactDigest,
		EnvironmentDigest:       invocation.EnvironmentDigest,
		DefinitionFingerprint:   invocation.DefinitionFingerprint,
	}
}

func TestRealWorkerStopRecordsCompletion(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err)
	cmd := startRealWorker(t, python, realWorkerPath(t), realWorkerPort(t))
	stopRealWorker(cmd)
	// Process.Wait alone does not publish this state on Cmd, so delayed cleanup
	// could send a second signal to a process group whose ID has been reused.
	require.NotNil(t, cmd.ProcessState)
	completed := cmd.ProcessState
	stopRealWorker(cmd)
	require.Same(t, completed, cmd.ProcessState)
}

func TestWaitForWorkerPort(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, waitForWorkerPort(port, nil, time.Minute))
	require.NoError(t, listener.Close())

	// Nothing listens on the port from here on.
	start := func(source string) (*exec.Cmd, *workerOutput) {
		cmd := exec.Command(python, "-c", source)
		if runtime.GOOS != "windows" {
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		}
		output, err := startWithOutput(cmd)
		require.NoError(t, err)
		t.Cleanup(func() { stopRealWorker(cmd) })
		return cmd, output
	}

	// The end of the worker, not the limit, ends the wait.
	dead, output := start("import sys; print('no such module', file=sys.stderr); sys.exit(3)")
	require.ErrorIs(t, waitForWorkerPort(port, output.closed, time.Hour), errWorkerExited)
	stopRealWorker(dead)
	require.Equal(t, 3, dead.ProcessState.ExitCode())
	require.Contains(t, output.String(), "no such module")

	// A worker that closes its output and hangs cannot hang the test.
	silent, output := start("import os, time; os.close(1); os.close(2); time.sleep(3600)")
	require.ErrorIs(t, waitForWorkerPort(port, output.closed, time.Hour), errWorkerExited)
	stopRealWorker(silent)
	require.NotNil(t, silent.ProcessState)

	_, output = start("import time; time.sleep(3600)")
	err = waitForWorkerPort(port, output.closed, 50*time.Millisecond)
	require.ErrorContains(t, err, "is running but did not listen within 50ms")
}

func TestWorkerOutputOutlivesStdout(t *testing.T) {
	stdout := os.Stdout
	closed, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	os.Stdout = closed
	defer func() { os.Stdout = stdout }()

	var output workerOutput
	text := bytes.Repeat([]byte("x"), maxWorkerOutput-1)
	for range 3 {
		n, err := output.Write(text)
		require.NoError(t, err)
		require.Equal(t, len(text), n)
	}
	require.Len(t, output.String(), maxWorkerOutput)
}

// multiValueInvocation makes invocation a call of value valueIndex (1-based)
// of a routine that returns returnTypes.
func multiValueInvocation(t *testing.T, invocation *udf.Invocation, returnTypes []types.Type, valueIndex int) {
	invocation.ReturnTypes = returnTypes
	invocation.ValueIndex = valueIndex
	invocation.ReturnType = returnTypes[valueIndex-1]
	args := make([]TypeDescriptor, len(invocation.Args))
	for i, typ := range invocation.Args {
		descriptor, err := NewTypeDescriptor(typ)
		require.NoError(t, err)
		args[i] = descriptor
	}
	returns := make([]TypeDescriptor, len(returnTypes))
	for i, typ := range returnTypes {
		descriptor, err := NewTypeDescriptor(typ)
		require.NoError(t, err)
		returns[i] = descriptor
	}
	var err error
	invocation.DefinitionFingerprint, err = DefinitionFingerprint(
		invocation.DefinitionSchemaVersion, invocation.Handler, invocation.Mode,
		invocation.NullPolicy, invocation.ABIContract, invocation.AdapterVersion,
		invocation.ArtifactDigest, invocation.EnvironmentDigest, invocation.SDKVersion,
		args, returns,
	)
	require.NoError(t, err)
}

func testRealWorkerMultiValue(t *testing.T, gateway *Runtime, artifactStore *FileArtifactStore) {
	returnTypes := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	sources := map[string]string{
		ModeScalar: "def add(ctx, value):\n    return None if value == 2 else (value + 10, 'v' + str(value))\n",
		ModeVector: "import pyarrow as pa\nimport pyarrow.compute as pc\n" +
			"def add(ctx, value):\n    return (pc.add(value, 10), pa.array(['v' + str(v) for v in value.to_pylist()]))\n",
	}
	run := func(t *testing.T, mode, source string, valueIndex int, id string) (*vector.Vector, func(), error) {
		input, mp := integrationInput(t, []int64{1, 2, 3})
		result := vector.NewFunctionResultWrapper(returnTypes[valueIndex-1], mp)
		invocation := integrationInvocation(mode, source, input, protocol.FencingTuple{
			AccountID: 1, StatementID: "multi-" + id, GroupID: testGroupID("multi-group-" + id),
			GroupEpoch: 1, InvocationID: "multi-invocation-" + id, LeaseEpoch: 1,
		})
		multiValueInvocation(t, invocation, returnTypes, valueIndex)
		publishIntegrationArtifact(t, artifactStore, invocation)
		err := gateway.Execute(context.Background(), invocation, result, mp)
		return result.GetResultVector(), func() {
			result.Free()
			input.Free(mp)
			mpool.DeleteMPool(mp)
		}, err
	}
	for _, mode := range []string{ModeScalar, ModeVector} {
		t.Run(mode, func(t *testing.T) {
			first, free, err := run(t, mode, sources[mode], 1, mode+"-1")
			require.NoError(t, err)
			defer free()
			second, free2, err := run(t, mode, sources[mode], 2, mode+"-2")
			require.NoError(t, err)
			defer free2()
			ints := vector.MustFixedColNoTypeCheck[int64](first)
			if mode == ModeScalar {
				// None is a row whose values are all NULL
				require.Equal(t, []bool{false, true, false}, []bool{first.IsNull(0), first.IsNull(1), first.IsNull(2)})
				require.Equal(t, []int64{11, 13}, []int64{ints[0], ints[2]})
				require.Equal(t, "v1", second.GetStringAt(0))
				require.True(t, second.IsNull(1))
				require.Equal(t, "v3", second.GetStringAt(2))
			} else {
				require.Equal(t, []int64{11, 12, 13}, ints)
				require.Equal(t, []string{"v1", "v2", "v3"}, vector.InefficientMustStrCol(second))
			}
		})
	}
	for name, tc := range map[string]struct{ mode, source, want string }{
		"short tuple": {ModeScalar, "def add(ctx, value): return (value,)", "tuple of 2 values"},
		// value 2 is checked even when the call yields value 1
		"wrong type": {ModeScalar, "def add(ctx, value): return (value, value)", "TYPE_CONTRACT"},
		"one array":  {ModeVector, "def add(ctx, value): return value", "2 Arrow arrays"},
	} {
		t.Run(name, func(t *testing.T) {
			_, free, err := run(t, tc.mode, tc.source, 1, strings.ReplaceAll(name, " ", "-"))
			defer free()
			require.ErrorContains(t, err, tc.want)
		})
	}
	t.Run("definition validation", func(t *testing.T) {
		input, mp := integrationInput(t, []int64{1})
		defer func() {
			input.Free(mp)
			mpool.DeleteMPool(mp)
		}()
		invocation := integrationInvocation(ModeScalar, sources[ModeScalar], input, protocol.FencingTuple{
			AccountID: 1, StatementID: "multi-definition", GroupID: testGroupID("multi-definition-group"),
			GroupEpoch: 1, InvocationID: "multi-definition", LeaseEpoch: 1,
		})
		multiValueInvocation(t, invocation, returnTypes, 1)
		publishIntegrationArtifact(t, artifactStore, invocation)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, gateway.ValidateDefinition(ctx, routineDefinitionForIntegration(invocation)))
		// a fingerprint of the single-value contract does not validate
		definition := routineDefinitionForIntegration(invocation)
		definition.ReturnTypes = nil
		require.ErrorContains(t, gateway.ValidateDefinition(ctx, definition), "fingerprint")
	})
}
