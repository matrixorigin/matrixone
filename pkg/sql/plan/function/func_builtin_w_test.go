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

package function

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	extism "github.com/extism/go-sdk"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tetratelabs/wazero"
	"golang.org/x/sync/semaphore"
)

func TestScalarWasmDeadline(t *testing.T) {
	// slow returns 0 after decrementing a counter from 2^32-1 to zero.
	// fast returns 0 immediately, without publishing guest output.
	guest, err := hex.DecodeString("0061736d010000000105016000017f0303020000070f0204736c6f770000046661737400010a1d021601017f417f21000340200041016b22000d000b41000b040041000b")
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(guest)
	}))
	t.Cleanup(server.Close)

	for _, tc := range []struct {
		name string
		fn   executeLogicOfOverload
	}{
		{"moplugin", wasm},
		{"try_moplugin", tryWasm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			result := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
			defer result.Free()

			run := func(ctx context.Context, export string) error {
				proc.Ctx = ctx
				args := make([]*vector.Vector, 0, 3)
				for _, value := range []string{server.URL, export, ""} {
					arg, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(value), 1, proc.Mp())
					require.NoError(t, err)
					defer arg.Free(proc.Mp())
					args = append(args, arg)
				}
				require.NoError(t, result.PreExtendAndReset(1))
				return tc.fn(args, result, proc, 1, &FunctionSelectList{})
			}

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			require.ErrorIs(t, run(ctx, "slow"), context.DeadlineExceeded)
			require.NoError(t, run(t.Context(), "fast"))
			require.False(t, result.GetResultVector().IsNull(0))
		})
	}
}

func TestWasmInitClosesLateResultBeforeReleasingSlot(t *testing.T) {
	gate := semaphore.NewWeighted(1)
	require.True(t, gate.TryAcquire(1))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	deadline, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	started, finish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finishInit := func() { once.Do(func() { close(finish) }) }
	defer finishInit()
	runtimeClosed := make(chan struct{})
	plugin := &extism.Plugin{Runtime: &extism.Runtime{Wazero: wasmInitTestRuntime{closed: runtimeClosed}}}
	result := make(chan error, 1)
	go func() {
		_, err := awaitWasmInit(ctx, gate, func() (*extism.Plugin, error) {
			close(started)
			<-finish
			return plugin, nil
		})
		result <- err
	}()
	select {
	case <-started:
	case <-deadline.Done():
		t.Fatal("initializer did not start")
	}
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-deadline.Done():
		t.Fatal("caller waited for canceled initialization")
	}
	if gate.TryAcquire(1) {
		gate.Release(1)
		t.Fatal("slot was released before initialization completed")
	}
	finishInit()
	require.NoError(t, gate.Acquire(deadline, 1))
	defer gate.Release(1)
	select {
	case <-runtimeClosed:
	default:
		t.Fatal("slot was released before the late plugin was closed")
	}
}

func TestWasmInitPreservesPanicErrorAndReleasesSlot(t *testing.T) {
	gate := semaphore.NewWeighted(1)
	require.True(t, gate.TryAcquire(1))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	expected := moerr.NewInvalidInput(ctx, "constructor panic")
	plugin, err := awaitWasmInit(ctx, gate, func() (*extism.Plugin, error) {
		panic(expected)
	})
	require.Nil(t, plugin)
	var actual *moerr.Error
	require.ErrorAs(t, err, &actual)
	require.Equal(t, expected.ErrorCode(), actual.ErrorCode())
	require.Equal(t, expected.MySQLCode(), actual.MySQLCode())
	require.Equal(t, expected.SqlState(), actual.SqlState())
	require.NoError(t, gate.Acquire(ctx, 1))
	gate.Release(1)
}

type wasmInitTestRuntime struct {
	wazero.Runtime
	closed chan struct{}
}

func (r wasmInitTestRuntime) Close(context.Context) error {
	close(r.closed)
	return nil
}
