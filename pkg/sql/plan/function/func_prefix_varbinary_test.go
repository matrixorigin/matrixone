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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPrefixInVarbinaryCandidate(t *testing.T) {
	_, err := GetFunctionByName(context.Background(), "prefix_in", []types.Type{
		types.T_varchar.ToType(), types.T_varbinary.ToType(),
	})
	require.NoError(t, err)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer lhs.Free(proc.Mp())
	for _, value := range []string{"\x00xy", "abc"} {
		require.NoError(t, vector.AppendBytes(lhs, []byte(value), false, proc.Mp()))
	}
	rhs, err := vector.NewConstBytes(types.T_varbinary.ToType(), []byte{0}, lhs.Length(), proc.Mp())
	require.NoError(t, err)
	defer rhs.Free(proc.Mp())
	require.True(t, rhs.IsConst())

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(lhs.Length()))
	require.NoError(t, newImplPrefixIn().doPrefixInConstVarbinary(
		[]*vector.Vector{lhs, rhs}, result, proc, lhs.Length(),
	))
	require.Equal(t, []bool{true, false},
		vector.MustFixedColWithTypeCheck[bool](result.GetResultVector()))
}

func TestPrefixInRejectsNonConstantVarbinaryCandidate(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer lhs.Free(proc.Mp())
	for _, value := range []string{"aa", "bb"} {
		require.NoError(t, vector.AppendBytes(lhs, []byte(value), false, proc.Mp()))
	}
	rhs := vector.NewVec(types.T_varbinary.ToType(), proc.Mp())
	defer rhs.Free(proc.Mp())
	for _, value := range []string{"zz", "a"} {
		require.NoError(t, vector.AppendBytes(rhs, []byte(value), false, proc.Mp()))
	}

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(lhs.Length()))
	err := newImplPrefixIn().doPrefixInConstVarbinary(
		[]*vector.Vector{lhs, rhs}, result, proc, lhs.Length(),
	)
	require.ErrorContains(t, err, "constant")
}
