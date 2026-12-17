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

package vector

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// ReferenceInto points a reused read-only vector at outside memory, nulls
// included, without allocating, and the vector stays read-only.
func TestReferenceInto(t *testing.T) {
	vals := []float64{1.5, 2.5, 3.5, 4.5, 5.5}
	data := unsafe.Slice((*byte)(unsafe.Pointer(&vals[0])), len(vals)*8)
	nullWords := []uint64{1<<1 | 1<<3 | 1<<20} // bit 20 is past the rows

	var w Vector
	require.NoError(t, ReferenceInto(&w, types.T_float64.ToType(), 5, data, nil, nullWords, 5))
	require.True(t, w.IsReadOnly())
	require.Equal(t, 5, w.Length())
	require.Equal(t, 2, w.GetNulls().Count())
	require.True(t, w.IsNull(1))
	require.True(t, w.IsNull(3))
	require.False(t, w.IsNull(0))
	got := MustFixedColNoTypeCheck[float64](&w)
	require.Equal(t, vals, got)
	require.Equal(t, unsafe.SliceData(vals), unsafe.SliceData(got), "no copy")
	mp := mpool.MustNewZero()
	require.Error(t, AppendFixed(&w, 6.5, false, mp), "the reference is read-only")

	// The same descriptor is reused for the next batch: fewer rows, no NULL.
	allocs := testing.AllocsPerRun(10, func() {
		require.NoError(t, ReferenceInto(&w, types.T_float64.ToType(), 3, data, nil, nil, 0))
	})
	require.Zero(t, allocs)
	require.Equal(t, 3, w.Length())
	require.False(t, w.GetNulls().Any())

	// A varlena reference keeps its area.
	hdr := make([]byte, types.VarlenaSize)
	hdr[0] = 3
	copy(hdr[1:], "abc")
	require.NoError(t, ReferenceInto(&w, types.T_varchar.ToType(), 1, hdr, []byte("unused"), nil, 0))
	require.Equal(t, "abc", w.GetStringAt(0))
	w.Free(nil)

	// Refused: a target that owns memory, and sizes that do not fit.
	owned := NewVec(types.T_float64.ToType(), mp)
	require.Error(t, ReferenceInto(owned, types.T_float64.ToType(), 5, data, nil, nil, 0))
	owned.Free(mp)
	var fresh Vector
	require.Error(t, ReferenceInto(&fresh, types.T_float64.ToType(), 6, data, nil, nil, 0), "data too short")
	require.Error(t, ReferenceInto(&fresh, types.T_float64.ToType(), 5, data, nil, nullWords, 6), "nulls past the rows")
	require.Error(t, ReferenceInto(&fresh, types.T_float64.ToType(), 5, data, nil, nil, 5), "nulls without words")
	require.Error(t, ReferenceInto(&fresh, types.T_float64.ToType(), 5, data, []byte{1}, nil, 0), "area of a fixed type")
	require.Zero(t, mp.CurrNB())
}
