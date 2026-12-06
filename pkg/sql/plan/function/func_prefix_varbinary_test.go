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

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(lhs.Length()))
	require.NoError(t, prefixInVarbinary([]*vector.Vector{lhs, rhs}, result, proc, lhs.Length()))
	require.Equal(t, []bool{true, false},
		vector.MustFixedColWithTypeCheck[bool](result.GetResultVector()))
}

func TestPrefixInVarbinaryRowCandidates(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer lhs.Free(proc.Mp())
	for i, value := range []string{"aa", "bb", "aa", ""} {
		require.NoError(t, vector.AppendBytes(lhs, []byte(value), i == 3, proc.Mp()))
	}
	rhs := vector.NewVec(types.T_varbinary.ToType(), proc.Mp())
	defer rhs.Free(proc.Mp())
	for i, value := range []string{"zz", "b", "", "a"} {
		require.NoError(t, vector.AppendBytes(rhs, []byte(value), i == 2, proc.Mp()))
	}

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(lhs.Length()))
	require.NoError(t, prefixInVarbinary([]*vector.Vector{lhs, rhs}, result, proc, lhs.Length()))
	require.Equal(t, []bool{false, true, false, false},
		vector.MustFixedColWithTypeCheck[bool](result.GetResultVector()))
	nulls := result.GetResultVector().GetNulls()
	for i, expected := range []bool{false, false, false, true} {
		require.Equal(t, expected, nulls.Contains(uint64(i)))
	}
}

func TestPrefixInVarbinaryCandidateRebinding(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer lhs.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(lhs, []byte("aa"), false, proc.Mp()))

	for _, tc := range []struct {
		name      string
		candidate string
		expected  bool
	}{
		{name: "first", candidate: "zz", expected: false},
		{name: "rebound", candidate: "a", expected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rhs, err := vector.NewConstBytes(types.T_varbinary.ToType(), []byte(tc.candidate), 1, proc.Mp())
			require.NoError(t, err)
			defer rhs.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))
			require.NoError(t, prefixInVarbinary([]*vector.Vector{lhs, rhs}, result, proc, 1))
			require.Equal(t, tc.expected,
				vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())[0])
		})
	}
}
