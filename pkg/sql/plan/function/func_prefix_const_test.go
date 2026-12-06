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

func TestPrefixInConstantCandidate(t *testing.T) {
	for _, sorted := range []bool{false, true} {
		t.Run(fmt.Sprintf("sorted=%v", sorted), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			defer lhs.Free(proc.Mp())
			for _, value := range []string{"aa12", "bb22", "aa33"} {
				require.NoError(t, vector.AppendBytes(lhs, []byte(value), false, proc.Mp()))
			}

			rhs, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("aa"), 3, proc.Mp())
			require.NoError(t, err)
			defer rhs.Free(proc.Mp())
			rhs.SetSorted(sorted)
			require.Equal(t, 3, rhs.Length())
			require.Len(t, rhs.GetBytesAt(2), 2)

			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(lhs.Length()))
			require.NoError(t, newImplPrefixIn().doPrefixIn(
				[]*vector.Vector{lhs, rhs}, result, proc, lhs.Length(),
			))

			actual := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
			require.Equal(t, []bool{true, false, true}, actual)
		})
	}
}
