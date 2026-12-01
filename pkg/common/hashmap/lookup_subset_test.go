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

package hashmap

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestLookupSubsetNoExtraOwnership(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	m, e := NewIntHashMap(false, mp)
	require.NoError(t, e)
	defer m.Free()
	typ := types.T_int32.ToType()
	v := vector.NewVec(typ)
	defer v.Free(mp)
	data := make([]int32, 2*UnitLimit+3)
	for i := range data {
		data[i] = int32(i%37) - 19
	}
	data[17] = math.MinInt32
	data[24] = math.MaxInt32
	require.NoError(t, vector.AppendFixedList(v, data, nil, mp))
	v.GetNulls().Add(2, 20, 29, 49)
	build := vector.NewVec(typ)
	defer build.Free(mp)
	require.NoError(t, vector.AppendFixedList(build, []int32{-19, -5, 0, 3, 8, 11, math.MinInt32, math.MaxInt32}, nil, mp))
	b := m.NewIterator()
	_, _, e = b.Insert(0, build.Length(), []*vector.Vector{build})
	require.NoError(t, e)
	c := m.NewIterator()
	ready := func(v *vector.Vector, start, n int) bool { _, _, ok := FindInt32Subset(c, v, start, n, nil); return ok }
	require.False(t, ready(v, 1, UnitLimit))
	_, _, e = c.Find(0, 3, []*vector.Vector{v})
	require.NoError(t, e)
	require.False(t, ready(v, 1, UnitLimit), "must not grow the upstream scratch")
	r, z, e := c.Find(1, UnitLimit, []*vector.Vector{v})
	require.NoError(t, e)
	want := append([]uint64(nil), r...)
	for i := range want {
		if z[i] == 0 {
			want[i] = 0
		}
	}
	require.True(t, ready(v, 1, UnitLimit))
	mask := make([]uint64, UnitLimit)
	for i := range mask {
		if i%4 != 1 {
			mask[i] = 1
		} else {
			want[i] = 0
		}
	}
	got, _, ok := FindInt32Subset(c, v, 1, UnitLimit, mask)
	require.True(t, ok)
	require.Equal(t, want, got)
	before := mp.CurrNB()
	allocations := testing.AllocsPerRun(100, func() { FindInt32Subset(c, v, 1, UnitLimit, mask) })
	require.Zero(t, allocations)
	require.Equal(t, before, mp.CurrNB())
	v.GetGrouping().Add(2)
	require.False(t, ready(v, 1, 3))
	v.GetGrouping().Clear()
	constV, e := vector.NewConstFixed(typ, int32(1), UnitLimit, mp)
	require.NoError(t, e)
	require.False(t, ready(constV, 1, 3))
	constV.Free(mp)
	require.False(t, ready(v, v.Length()-1, 2))
}
