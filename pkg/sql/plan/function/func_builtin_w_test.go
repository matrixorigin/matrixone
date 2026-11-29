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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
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
