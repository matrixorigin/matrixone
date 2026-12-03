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

package index

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func TestZMGeometry(t *testing.T) {
	for _, oid := range []types.T{types.T_geometry, types.T_geometry32} {
		a, b := BuildZM(oid, []byte("a")), BuildZM(oid, []byte("b"))
		res, ok := a.AnyLT(b)
		require.True(t, ok)
		require.True(t, res)
		require.Negative(t, a.CompareMax(b))
		require.True(t, a.ContainsKey([]byte("a")))
		require.False(t, a.ContainsKey([]byte("b")))
	}
}

func TestZMFastContainsAny(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()

	int64s := func(vals ...int64) *vector.Vector {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(v, vals, nil, mp))
		return v
	}
	contains := func(zm ZM, v *vector.Vector) bool {
		defer v.Free(mp)
		return zm.FastContainsAny(v)
	}

	zm := NewZM(types.T_int64, 0)
	require.False(t, contains(zm, int64s(5)))
	for _, val := range []int64{10, 20} {
		UpdateZM(zm, types.EncodeFixed(val))
	}
	require.False(t, contains(zm, int64s()))
	require.False(t, contains(zm, int64s(9, 21)))
	require.True(t, contains(zm, int64s(9, 10, 21)))
	require.True(t, contains(zm, int64s(21, 20)))

	// the bounds rule out no key of another type; this one is also wider
	rowIDs := vector.NewVec(types.T_Rowid.ToType(), mp)
	require.NoError(t, vector.AppendFixed(rowIDs, types.Rowid{}, false, mp))
	require.True(t, contains(zm, rowIDs))

	// a NULL key may be anywhere
	v := int64s(9)
	require.NoError(t, vector.AppendFixed(v, int64(0), true, mp))
	require.True(t, contains(zm, v))
	require.True(t, contains(zm, vector.NewConstNull(types.T_int64.ToType(), 3, mp)))

	constant, err := vector.NewConstFixed(types.T_int64.ToType(), int64(15), 3, mp)
	require.NoError(t, err)
	require.True(t, contains(zm, constant))

	// NaN sorts before every number
	fzm := NewZM(types.T_float64, 0)
	for _, val := range []float64{1, 2} {
		UpdateZM(fzm, types.EncodeFixed(val))
	}
	nan := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(nan, math.NaN(), false, mp))
	require.False(t, contains(fzm, nan))

	bytesOf := func(vals ...string) *vector.Vector {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		for _, val := range vals {
			require.NoError(t, vector.AppendBytes(v, []byte(val), false, mp))
		}
		return v
	}
	szm := NewZM(types.T_varchar, 0)
	for _, val := range []string{"b", "d"} {
		UpdateZM(szm, []byte(val))
	}
	require.False(t, contains(szm, bytesOf("a", "e", "dd")))
	require.True(t, contains(szm, bytesOf("a", "c")))
	char := vector.NewVec(types.T_char.ToType(), mp)
	require.NoError(t, vector.AppendBytes(char, []byte("c"), false, mp))
	require.True(t, contains(szm, char))

	// a maximum that may be truncated bounds nothing
	UpdateZM(szm, append(bytes.Repeat([]byte{0xff}, 30), 2))
	require.True(t, szm.MayHaveUnboundedByteMax())
	require.True(t, contains(szm, bytesOf("a")))
}

func TestZMUpdater(t *testing.T) {
	for _, c := range []struct {
		oid  types.T
		vals [][]byte
	}{
		{types.T_int32, [][]byte{types.EncodeFixed(int32(5)), types.EncodeFixed(int32(-5)), types.EncodeFixed(int32(9))}},
		{types.T_float4, [][]byte{types.EncodeFixed(types.Float4FromFloat32(1)), types.EncodeFixed(types.Float4FromFloat32(-2))}},
		{types.T_varchar, [][]byte{[]byte("m"), []byte("a"), []byte("z"), []byte("b")}},
		{types.T_geometry, [][]byte{[]byte("m"), []byte("a"), []byte("z")}},
		{types.T_decimal256, [][]byte{types.EncodeFixed(types.Decimal256{B0_63: 1})}},
		{types.T_array_float32, [][]byte{types.ArrayToBytes([]float32{1})}},
	} {
		one, loop := NewZM(c.oid, 0), NewZM(c.oid, 0)
		update := ZMUpdater(loop)
		for _, val := range c.vals {
			UpdateZM(one, val)
			update(val)
			require.Equal(t, one, loop, c.oid.String())
		}
		unbounded := c.oid == types.T_decimal256 || c.oid == types.T_array_float32
		require.Equal(t, !unbounded, loop.IsInited(), c.oid.String())
	}
}

func BenchmarkZMFastContainsAny(b *testing.B) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	for i := int64(0); i < 8192; i++ {
		if err := vector.AppendFixed(v, i, false, mp); err != nil {
			b.Fatal(err)
		}
	}
	zm := NewZM(types.T_int64, 0)
	for _, val := range []int64{100000, 200000} {
		UpdateZM(zm, types.EncodeFixed(val))
	}
	b.ReportAllocs()
	for b.Loop() {
		if zm.FastContainsAny(v) {
			b.Fatal("no key is in range")
		}
	}
}

func BenchmarkZMCompare(b *testing.B) {
	x, y := BuildZM(types.T_int64, types.EncodeFixed(int64(1))), BuildZM(types.T_int64, types.EncodeFixed(int64(2)))
	b.ReportAllocs()
	for b.Loop() {
		if x.CompareMax(y) >= 0 {
			b.Fatal("1 < 2")
		}
	}
}

func BenchmarkUpdateZM(b *testing.B) {
	zm := BuildZM(types.T_int64, types.EncodeFixed(int64(1)))
	b.ReportAllocs()
	for i := int64(0); b.Loop(); i++ {
		v := i & 1023
		UpdateZM(zm, types.EncodeInt64(&v))
	}
}
