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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPrefixInConstantEmptyCandidate(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer lhs.Free(proc.Mp())
	for _, value := range []string{"aa12", "bb22", "aa33"} {
		require.NoError(t, vector.AppendBytes(lhs, []byte(value), false, proc.Mp()))
	}
	rhs, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte{}, 3, proc.Mp())
	require.NoError(t, err)
	defer rhs.Free(proc.Mp())

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(lhs.Length()))
	require.NoError(t, newImplPrefixIn().doPrefixIn(
		[]*vector.Vector{lhs, rhs}, result, proc, lhs.Length(),
	))
	require.Equal(t, []bool{true, true, true},
		vector.MustFixedColWithTypeCheck[bool](result.GetResultVector()))
	for i := range lhs.Length() {
		require.False(t, result.GetResultVector().GetNulls().Contains(uint64(i)))
	}
}

func TestPrefixInAllNullCandidate(t *testing.T) {
	for _, constant := range []bool{true, false} {
		t.Run(fmt.Sprintf("constant=%v", constant), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			defer lhs.Free(proc.Mp())
			for _, value := range []string{"aa12", "bb22", "aa33"} {
				require.NoError(t, vector.AppendBytes(lhs, []byte(value), false, proc.Mp()))
			}

			var rhs *vector.Vector
			if constant {
				rhs = vector.NewConstNull(types.T_varchar.ToType(), 3, proc.Mp())
			} else {
				rhs = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
				for range 3 {
					require.NoError(t, vector.AppendBytes(rhs, nil, true, proc.Mp()))
				}
			}
			defer rhs.Free(proc.Mp())
			require.True(t, rhs.AllNull())

			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(lhs.Length()))
			require.NoError(t, newImplPrefixIn().doPrefixIn(
				[]*vector.Vector{lhs, rhs}, result, proc, lhs.Length(),
			))
			for i := range lhs.Length() {
				require.True(t, result.GetResultVector().GetNulls().Contains(uint64(i)))
			}
		})
	}
}
