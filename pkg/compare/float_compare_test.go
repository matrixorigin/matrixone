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

package compare

import (
	"bytes"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestFloatOrderCompareOrdersNaNAndNull(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.Type
		append func(*vector.Vector, *mpool.MPool) error
	}{
		{
			name: "float32",
			typ:  types.T_float32.ToType(),
			append: func(vec *vector.Vector, mp *mpool.MPool) error {
				for _, value := range []float32{1, math.Float32frombits(0x7fc00001), math.Float32frombits(0x7fc00002)} {
					if err := vector.AppendFixed(vec, value, false, mp); err != nil {
						return err
					}
				}
				return vector.AppendFixed(vec, float32(0), true, mp)
			},
		},
		{
			name: "float64",
			typ:  types.T_float64.ToType(),
			append: func(vec *vector.Vector, mp *mpool.MPool) error {
				for _, value := range []float64{1, math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0x7ff8000000000002)} {
					if err := vector.AppendFixed(vec, value, false, mp); err != nil {
						return err
					}
				}
				return vector.AppendFixed(vec, float64(0), true, mp)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			vec := vector.NewVec(tc.typ)
			defer vec.Free(mp)
			require.NoError(t, tc.append(vec, mp))

			for _, desc := range []bool{false, true} {
				cmp := NewOrder(tc.typ, desc, true)
				cmp.Set(0, vec)
				cmp.Set(1, vec)
				require.Negative(t, cmp.Compare(0, 0, 0, 1))
				require.Zero(t, cmp.Compare(0, 0, 1, 2))
				require.Positive(t, cmp.Compare(0, 0, 3, 1))
			}
		})
	}
}

func TestPhysicalFloatOrderMatchesPackedIdentity(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	packer := types.NewPacker()
	t.Cleanup(packer.Close)
	t.Run("float32", func(t *testing.T) {
		bits := []uint32{0xffc00002, 0xffc00001, 0xff800000, 0xbf800000, 0x80000000, 0, 0x3f800000, 0x7f800000, 0x7fc00001, 0x7fc00002}
		v := vector.NewVec(types.T_float32.ToType())
		defer v.Free(mp)
		var packed [][]byte
		for _, bit := range bits {
			f := math.Float32frombits(bit)
			require.NoError(t, vector.AppendFixed(v, f, false, mp))
			packer.Reset()
			packer.EncodeFloat32(f)
			packed = append(packed, packer.Bytes())
		}
		assertPhysicalOrder(t, v, packed)
	})
	t.Run("float64", func(t *testing.T) {
		bits := []uint64{0xfff8000000000002, 0xfff8000000000001, 0xfff0000000000000, 0xbff0000000000000, 1 << 63, 0, 0x3ff0000000000000, 0x7ff0000000000000, 0x7ff8000000000001, 0x7ff8000000000002}
		v := vector.NewVec(types.T_float64.ToType())
		defer v.Free(mp)
		var packed [][]byte
		for _, bit := range bits {
			f := math.Float64frombits(bit)
			require.NoError(t, vector.AppendFixed(v, f, false, mp))
			packer.Reset()
			packer.EncodeFloat64(f)
			packed = append(packed, packer.Bytes())
		}
		assertPhysicalOrder(t, v, packed)
	})
}

func assertPhysicalOrder(t *testing.T, v *vector.Vector, packed [][]byte) {
	t.Helper()
	cmp := NewOrderWithCollation(*v.GetType(), false, false, types.OrderCollationPhysicalFloat)
	cmp.Set(0, v)
	for i, a := range packed {
		for j, b := range packed {
			require.Equal(t, bytes.Compare(a, b), cmp.Compare(0, 0, int64(i), int64(j)))
		}
	}
}
