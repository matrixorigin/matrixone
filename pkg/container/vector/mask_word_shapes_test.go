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
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// shapedMaskWord returns a 64-row selection word of the given shape: each
// takes a different branch of the word gather and scatter.
func shapedMaskWord(r *rand.Rand, shape int) uint64 {
	switch shape {
	case 0: // empty
		return 0
	case 1: // full
		return ^uint64(0)
	case 2: // sparse: fewer than 16 rows
		var w uint64
		for i := 0; i < 1+r.Intn(15); i++ {
			w |= 1 << uint(r.Intn(64))
		}
		return w
	case 3: // dense runs
		start, n := r.Intn(8), 40+r.Intn(16)
		w := (^uint64(0) >> uint(64-n)) << uint(start)
		return w &^ (1 << uint(start+n/2))
	default: // dense scattered, lopsided between the halves at times
		w := r.Uint64() | r.Uint64()
		if r.Intn(3) == 0 {
			w &= 0x0000ffff_ffffffff
		}
		return w
	}
}

// Gather and scatter by mask agree with a row-at-a-time oracle for every
// element width, word shape, and a last word that is partial or full.
func TestMaskGatherScatterWordShapes(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(17))
	typs := []types.Type{
		types.T_int8.ToType(), types.T_int16.ToType(), types.T_int32.ToType(),
		types.T_int64.ToType(), types.T_decimal128.ToType(), types.T_varchar.ToType(),
	}
	for iter := 0; iter < 400; iter++ {
		typ := typs[iter%len(typs)]
		rows := 64*(1+r.Intn(12)) - r.Intn(2)*r.Intn(64)
		var mask bitmap.Bitmap
		require.NoError(t, mask.InitWithSize(int64(rows), mp))
		var sels []int64
		for base := 0; base < rows; base += 64 {
			w := shapedMaskWord(r, r.Intn(5))
			for b := 0; b < 64 && base+b < rows; b++ {
				if w&(1<<uint(b)) != 0 {
					mask.Add(uint64(base + b))
					sels = append(sels, int64(base+b))
				}
			}
		}
		src := NewVec(typ, mp)
		for i := 0; i < rows; i++ {
			null := i%17 == 0
			var err error
			switch typ.Oid {
			case types.T_int8:
				err = AppendFixed(src, int8(i), null, mp)
			case types.T_int16:
				err = AppendFixed(src, int16(i), null, mp)
			case types.T_int32:
				err = AppendFixed(src, int32(i), null, mp)
			case types.T_int64:
				err = AppendFixed(src, int64(i), null, mp)
			case types.T_decimal128:
				err = AppendFixed(src, types.Decimal128{B0_63: uint64(i), B64_127: uint64(i * 7)}, null, mp)
			default:
				err = AppendBytes(src, fmt.Appendf(nil, "v%d", i), null, mp)
			}
			require.NoError(t, err)
		}
		msg := fmt.Sprintf("iter %d %s rows %d selected %d", iter, typ.String(), rows, len(sels))

		want := NewVec(typ, mp)
		require.NoError(t, want.Union(src, sels, mp))
		got := NewVec(typ, mp)
		require.NoError(t, got.UnionByMask(src, &mask, mp))
		require.Equal(t, want.Length(), got.Length(), msg)
		for i := 0; i < want.Length(); i++ {
			require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "%s gather row %d", msg, i)
			if !want.IsNull(uint64(i)) {
				require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "%s gather row %d", msg, i)
			}
		}

		// Scatter the compact rows back: selected rows return to their place,
		// the others are NULL.
		back := NewVec(typ, mp)
		require.NoError(t, back.ScatterByMask(got, &mask, rows, mp))
		require.Equal(t, rows, back.Length(), msg)
		for i := 0; i < rows; i++ {
			if !mask.Contains(uint64(i)) || src.IsNull(uint64(i)) {
				require.True(t, back.IsNull(uint64(i)), "%s scatter row %d", msg, i)
				continue
			}
			require.False(t, back.IsNull(uint64(i)), "%s scatter row %d", msg, i)
			require.Equal(t, src.GetRawBytesAt(i), back.GetRawBytesAt(i), "%s scatter row %d", msg, i)
		}
		for _, v := range []*Vector{src, want, got, back} {
			v.Free(mp)
		}
		mask.Free()
	}
	require.Zero(t, mp.CurrNB())
}
