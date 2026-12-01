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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestStarlarkDeadlineDoesNotPoisonCachedProgram(t *testing.T) {
	proc := testutil.NewProcess(t)
	result := vector.NewFunctionResultWrapper(types.T_varchar.ToType(), proc.Mp())
	defer result.Free()
	code := []byte(`def main(a):
  if a == "slow":
    x = 0
    while x < 10000000:
      x += 1
  if a == "error":
    fail("guest error")
  return a
`)
	op := newOpBuiltInStarlark()
	run := func(ctx context.Context, values ...string) error {
		proc.Ctx = ctx
		program, err := vector.NewConstBytes(types.T_varchar.ToType(), code, len(values), proc.Mp())
		require.NoError(t, err)
		defer program.Free(proc.Mp())
		args := vector.NewVec(types.T_varchar.ToType())
		defer args.Free(proc.Mp())
		for _, value := range values {
			require.NoError(t, vector.AppendBytes(args, []byte(value), false, proc.Mp()))
		}
		require.NoError(t, result.PreExtendAndReset(len(values)))
		return op.tryStarlark([]*vector.Vector{program, args}, result, proc, len(values), &FunctionSelectList{})
	}
	require.NoError(t, run(t.Context(), "first"))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, run(ctx, "slow"), context.DeadlineExceeded)
	require.NoError(t, run(t.Context(), "error", "second"))
	vec := result.GetResultVector()
	require.Equal(t, 2, vec.Length())
	require.True(t, vec.IsNull(0))
	require.Equal(t, `"second"`, string(vec.GetBytesAt(1)))
}
