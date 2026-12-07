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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPrefixInRowListSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	lhs := newPrefixInScalarTestVector(t, proc,
		[]string{"abc", "abc", "az", "zz"}, []bool{false, false, false, false}, false)
	defer lhs.Free(proc.Mp())
	candidate := newPrefixInScalarTestVector(t, proc,
		[]string{"a", "", "z", "z"}, []bool{false, true, false, false}, false)
	defer candidate.Free(proc.Mp())
	fixed := newPrefixInScalarTestVector(t, proc, []string{"never"}, []bool{false}, true)
	defer fixed.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(4))

	require.NoError(t, prefixInRowList([]*vector.Vector{lhs, candidate, fixed}, result, proc, 4, nil))
	require.Equal(t, []bool{true, false, false, true},
		vector.MustFixedColWithTypeCheck[bool](result.GetResultVector()))
	nulls := result.GetResultVector().GetNulls()
	for i, expected := range []bool{false, true, false, false} {
		require.Equal(t, expected, nulls.Contains(uint64(i)))
	}
}
