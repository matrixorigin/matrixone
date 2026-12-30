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

func TestEnumPairAdditionUsesDoubleOrdinals(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	enum := types.T_enum.ToType()
	double := types.T_float64.ToType()
	add, err := GetFunctionByName(proc.Ctx, "+", []types.Type{enum, enum})
	require.NoError(t, err)
	targetTypes, cast := add.ShouldDoImplicitTypeCast()
	require.True(t, cast)
	require.Equal(t, []types.Type{double, double}, targetTypes)
	require.Equal(t, double, add.GetReturnType())

	// The maximum pair exceeds the uint16 input domain. Ordinal zero is
	// distinct from NULL, and NULL from either column propagates.
	left := newVectorByType(mp, enum, []types.Enum{65535, 0, 0, 5}, nil)
	left.GetNulls().Add(2)
	defer left.Free(mp)
	right := newVectorByType(mp, enum, []types.Enum{65535, 2, 7, 0}, nil)
	right.GetNulls().Add(3)
	defer right.Free(mp)
	to := vector.NewConstNull(double, 1, mp)
	defer to.Free(mp)
	leftDouble, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, 0), []*vector.Vector{left, to}, 4)
	require.NoError(t, err)
	defer leftDouble.Free(mp)
	rightDouble, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, 0), []*vector.Vector{right, to}, 4)
	require.NoError(t, err)
	defer rightDouble.Free(mp)
	out, err := RunFunctionDirectly(proc, add.GetEncodedOverloadID(), []*vector.Vector{leftDouble, rightDouble}, 4)
	require.NoError(t, err)
	defer out.Free(mp)
	require.Equal(t, double, *out.GetType())
	require.Equal(t, []float64{131070, 2}, vector.MustFixedColNoTypeCheck[float64](out)[:2])
	for i := range 4 {
		require.Equal(t, i >= 2, out.GetNulls().Contains(uint64(i)))
	}
}
