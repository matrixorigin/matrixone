// Copyright 2021 - 2025 Matrix Origin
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestStarlarkRowResults(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.T_varchar.ToType()
	code, err := vector.NewConstBytes(typ, []byte("def main(x): return int(x)"), 4, proc.Mp())
	require.NoError(t, err)
	defer code.Free(proc.Mp())
	args := vector.NewVec(typ, proc.Mp())
	defer args.Free(proc.Mp())
	for i, v := range []string{"bad", "12", "", "34"} {
		require.NoError(t, vector.AppendBytes(args, []byte(v), i == 2, proc.Mp()))
	}
	input := []*vector.Vector{code, args}
	result := vector.NewFunctionResultWrapper(typ, proc.Mp())
	defer result.Free()
	op := newOpBuiltInStarlark()
	require.NoError(t, result.PreExtendAndReset(4))
	require.Error(t, op.starlark(input, result, proc, 4))
	require.Zero(t, result.GetResultVector().Length())
	require.NoError(t, result.PreExtendAndReset(4))
	require.NoError(t, op.tryStarlark(input, result, proc, 4))
	got := result.GetResultVector()
	require.Equal(t, 4, got.Length())
	for i, want := range []string{"", "12", "", "34"} {
		require.Equal(t, want == "", got.IsNull(uint64(i)))
		if want != "" {
			require.Equal(t, want, got.GetStringAt(i))
		}
	}
}

func TestStarlarkPropagatesResultAllocationFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.T_varchar.ToType()
	code, err := vector.NewConstBytes(typ, []byte("def main(x): return x"), 1, proc.Mp())
	require.NoError(t, err)
	defer code.Free(proc.Mp())
	arg, err := vector.NewConstBytes(typ, []byte("a result that requires an out-of-line allocation"), 1, proc.Mp())
	require.NoError(t, err)
	defer arg.Free(proc.Mp())
	memory, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(memory)
	held, err := memory.Alloc(1<<20, true)
	require.NoError(t, err)
	defer memory.Free(held)
	result := vector.NewFunctionResultWrapper(typ, memory)
	defer result.Free()
	op := newOpBuiltInStarlark()
	for _, eval := range []executeLogicOfOverload{op.starlark, op.tryStarlark} {
		require.NoError(t, result.PreExtendAndReset(0))
		require.Error(t, eval([]*vector.Vector{code, arg}, result, proc, 1))
	}
}
