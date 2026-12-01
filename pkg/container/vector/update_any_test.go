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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// TestNarrowArrayValue covers GetAny + UpdateAny for the narrow
// vector array types (vecbf16/vecf16/vecint8/vecuint8). All array types are varlen byte
// storage, so the round-trip is read/update as raw bytes.
func TestNarrowArrayValue(t *testing.T) {
	mp := mpool.MustNewZero()

	cases := []struct {
		oid     types.T
		initial []byte
		updated []byte
	}{
		{types.T_array_float16,
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{1, 2, 3})),
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{4, 5, 6}))},
		{types.T_array_bf16,
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{1, 2, 3})),
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{4, 5, 6}))},
		{types.T_array_int8,
			types.ArrayToBytes([]int8{1, 2, 3}), types.ArrayToBytes([]int8{4, 5, 6})},
		{types.T_array_uint8,
			types.ArrayToBytes([]uint8{1, 2, 3}), types.ArrayToBytes([]uint8{4, 5, 6})},
	}

	for _, c := range cases {
		vec := NewVec(types.New(c.oid, 3, 0), mp)
		require.NoError(t, AppendBytes(vec, c.initial, false, mp))

		require.Equal(t, c.initial, GetAny(vec, 0, false).([]byte), c.oid.String())

		require.NoError(t, UpdateAny(vec, 0, c.updated, false, mp))
		require.Equal(t, c.updated, GetAny(vec, 0, false).([]byte), c.oid.String())

		vec.Free(mp)
	}
}

// TestLowPrecisionFloatVectorGetUpdate reads and updates non-null bf16, float16, float8 and
// float4 values in place.
func TestLowPrecisionFloatVectorGetUpdate(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		oid      types.T
		one, two any
	}{
		{types.T_bf16, types.BF16FromFloat32(1.5), types.BF16FromFloat32(2)},
		{types.T_float16, types.Float16FromFloat32(1.5), types.Float16FromFloat32(2)},
		{types.T_float8, types.Float8FromFloat32(1.5), types.Float8FromFloat32(2)},
		{types.T_float4, types.Float4FromFloat32(1.5), types.Float4FromFloat32(2)},
	} {
		vec := NewVec(tc.oid.ToType(), mp)
		vec.MustAppendValue(tc.one, false)
		vec.MustAppendValue(nil, true)
		require.Equal(t, tc.one, vec.GetValue(0), tc.oid.String())
		v, isNull := GetAny(vec, 0, false), vec.IsNull(0)
		require.Equal(t, tc.one, v, tc.oid.String())
		require.False(t, isNull, tc.oid.String())
		require.NoError(t, UpdateAny(vec, 0, tc.two, false, vec.MPool()))
		require.Equal(t, tc.two, vec.GetValue(0), tc.oid.String())
		require.NoError(t, UpdateAny(vec, 1, tc.one, false, vec.MPool()))
		require.False(t, vec.IsNull(1), tc.oid.String())
		require.Equal(t, tc.one, vec.GetValue(1), tc.oid.String())
		require.NoError(t, UpdateAny(vec, 0, nil, true, vec.MPool()))
		require.True(t, vec.IsNull(0), tc.oid.String())
		ReleaseVector(vec)
	}
	require.Zero(t, mp.CurrNB())
}

// Mutating a read-only vector fails instead of copying it.
func TestMutatingReadOnlyFails(t *testing.T) {
	mp := mpool.MustNewZero()
	owner := NewVec(types.T_int32.ToType(), mp)
	defer owner.Free(mp)
	require.NoError(t, AppendFixed(owner, int32(1), false, mp))
	view, err := owner.Window(0, 1)
	require.NoError(t, err)
	require.Panics(t, func() { view.MustAppendValue(int32(2), false) })
	require.Error(t, UpdateAny(view, 0, int32(2), false, view.MPool()))
	require.Error(t, UpdateFixedAt(view, 0, int32(2)))
	require.Error(t, view.TrySetNull(0))
	require.Error(t, view.ShrinkByRows([]int64{0}, view.MPool()))
	require.Equal(t, int32(1), owner.GetValue(0), "the owner is untouched")
}

// Every type SupportsAny accepts can be set, made NULL and set again; others,
// and const vectors, are refused.
func TestUpdateAnyTypes(t *testing.T) {
	mp := mpool.MustNewZero()
	for i := 0; i < 256; i++ {
		oid := types.T(i)
		typ, ok := oid.TryToType()
		if !ok {
			typ = types.Type{Oid: oid}
		}
		vec := NewVec(typ, mp)
		if !SupportsAny(oid) {
			require.Error(t, UpdateAny(vec, 0, 1, false, mp), oid.String())
			require.Error(t, UpdateAny(vec, 0, nil, true, mp), oid.String())
			vec.Free(mp)
			continue
		}
		if typ.IsVarlen() {
			require.NoError(t, AppendBytes(vec, []byte("one"), false, mp))
			require.NoError(t, AppendBytes(vec, make([]byte, 100), false, mp))
		} else {
			require.NoError(t, vec.PreExtend(2, mp))
			vec.SetLength(2)
			copy(vec.GetRawBytesAt(0), []byte{0})
			copy(vec.GetRawBytesAt(1), []byte{1})
		}
		want := GetAny(vec, 1, true)
		require.NoError(t, UpdateAny(vec, 0, want, false, mp), typ.String())
		require.Equal(t, want, GetAny(vec, 0, true), typ.String())
		require.NoError(t, UpdateAny(vec, 0, nil, true, mp))
		require.True(t, vec.IsNull(0))
		require.False(t, vec.IsNull(1))
		require.NoError(t, UpdateAny(vec, 0, want, false, mp))
		require.False(t, vec.IsNull(0))
		require.Equal(t, want, GetAny(vec, 0, true), typ.String())
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())

	constVec, err := NewConstFixed(types.T_int32.ToType(), int32(1), 3, mp)
	require.NoError(t, err)
	defer constVec.Free(mp)
	require.Error(t, UpdateAny(constVec, 0, int32(2), false, mp))
	require.Error(t, UpdateFixedAt(constVec, 0, int32(2)))
}

func TestUpdateFixedAt(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := NewVec(types.T_int32.ToType(), mp)
	defer vec.Free(mp)
	require.NoError(t, AppendFixed(vec, int32(0), true, mp))
	require.NoError(t, AppendFixed(vec, int32(1), true, mp))
	require.NoError(t, UpdateFixedAt(vec, 1, int32(5)))
	require.True(t, vec.IsNull(0))
	require.False(t, vec.IsNull(1))
	require.Equal(t, int32(5), vec.GetValue(1))

	// a row out of range, negative ones included, changes nothing
	for _, row := range []int{-1, -2, 2, 100} {
		require.Error(t, UpdateFixedAt(vec, row, int32(9)))
		require.Error(t, UpdateAny(vec, row, int32(9), false, mp))
		require.Error(t, UpdateAny(vec, row, nil, true, mp))
	}
	require.True(t, vec.IsNull(0))
	require.False(t, vec.IsNull(1))
	require.Equal(t, int32(5), vec.GetValue(1))
}

// TrySetNull reports that the null bitmap cannot grow, and leaves the row be.
func TestTrySetNullCapacity(t *testing.T) {
	const capacity = 1 << 20
	mp, err := mpool.NewMPool(t.Name(), capacity, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	vec := NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, AppendFixed(vec, int32(1), false, mp))
	filler, err := mp.Alloc(capacity-int(mp.CurrNB()), true)
	require.NoError(t, err)
	err = vec.TrySetNull(0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), "%v", err)
	require.False(t, vec.IsNull(0))
	mp.Free(filler)
	require.NoError(t, vec.TrySetNull(0))
	require.True(t, vec.IsNull(0))
	vec.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestVectorPoolClone(t *testing.T) {
	mp := mpool.MustNewZero()
	src := NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, AppendBytes(src, make([]byte, 50), false, mp))
	require.NoError(t, AppendBytes(src, nil, true, mp))
	pool := NewVectorPool(t.Name(), 2, WithMPool(mp))
	vec, err := pool.Clone(src)
	require.NoError(t, err)
	require.True(t, isLent(vec))
	src.Free(mp)
	require.Equal(t, 2, vec.Length())
	require.Equal(t, make([]byte, 50), vec.GetBytesAt(0))
	require.True(t, vec.IsNull(1))
	ReleaseVector(vec)
	require.False(t, isLent(vec))
	pool.Destory()
	require.Zero(t, mp.CurrNB())
}
