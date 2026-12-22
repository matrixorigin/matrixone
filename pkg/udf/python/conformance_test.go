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
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/remotetest"
)

// conformanceSources are the Python routines of the conformance ops.
var conformanceSources = map[remotetest.Op]string{
	remotetest.OpEcho:    "def f(ctx, x):\n    return x\n",
	remotetest.OpPair:    "def f(ctx, x):\n    return None if x is None else (x + 1, x * 2)\n",
	remotetest.OpFail:    "def f(ctx, x):\n    raise ValueError('the routine failed')\n",
	remotetest.OpInvalid: "def f(ctx, x) return x\n",
}

// conformanceRoutine is the remote call of a conformance op in Python.
func conformanceRoutine(t *testing.T, op remotetest.Op) *remote.Routine {
	source := conformanceSources[op]
	returns := []types.Type{types.T_int64.ToType()}
	if op == remotetest.OpPair {
		returns = append(returns, types.T_int64.ToType())
	}
	invocation := validInvocation(t)
	invocation.Handler, invocation.Source = "f", source
	invocation.ArtifactDigest = udf.PythonInlineArtifactDigest("f", source)
	if len(returns) > 1 {
		invocation.ReturnTypes, invocation.ValueIndex = returns, 1
	}
	argument, err := NewTypeDescriptor(types.T_int64.ToType())
	require.NoError(t, err)
	descriptors := make([]TypeDescriptor, len(returns))
	for i, typ := range returns {
		descriptors[i], err = NewTypeDescriptor(typ)
		require.NoError(t, err)
	}
	invocation.DefinitionFingerprint, err = DefinitionFingerprint(
		invocation.DefinitionSchemaVersion, "f", invocation.Mode, invocation.NullPolicy,
		invocation.ABIContract, invocation.AdapterVersion, invocation.ArtifactDigest,
		invocation.EnvironmentDigest, invocation.SDKVersion, []TypeDescriptor{argument}, descriptors,
	)
	require.NoError(t, err)
	routine, err := invocationRoutine(invocation)
	require.NoError(t, err)
	return routine
}

// TestPythonWorkerConformance runs the protocol conformance suite, which the
// Go test server also passes, against the real Python worker.
func TestPythonWorkerConformance(t *testing.T) {
	python, err := exec.LookPath("python3")
	require.NoError(t, err, "python3 is required for the real worker conformance test")
	port := realWorkerPort(t)
	startRealWorker(t, python, realWorkerPath(t), port)
	runtime, err := NewInlineRuntime(ClientConfig{
		Enabled:         true,
		AllowUnisolated: true,
		ServerAddress:   "127.0.0.1:" + strconv.Itoa(port),
		MaxBatchRows:    2,
		RequestTimeout:  10 * time.Second,
	})
	require.NoError(t, err)
	defer runtime.Close()
	remotetest.RunConformance(t, remotetest.Target{
		Client:   runtime.Client(),
		Language: udf.LanguagePython,
		Routine:  conformanceRoutine,
	})
}
