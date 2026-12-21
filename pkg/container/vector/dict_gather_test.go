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

// fewHolesMaskWord is the word of a filter that keeps most rows: one to four
// rows rejected (TPC-H Q1's l_shipdate filter keeps about 98%).
func fewHolesMaskWord(r *rand.Rand) uint64 {
	w := ^uint64(0)
	for i := 0; i < 1+r.Intn(4); i++ {
		w &^= 1 << uint(r.Intn(64))
	}
	return w
}

// UnionByMask from a DICT vector agrees with Union by row list from the
// FLAT source for every word shape: empty, full, sparse, dense runs, dense
// scattered, a few holes, and a partial last word, and for words that end
// close to the end of the destination.
func TestDictUnionByMaskWordShapes(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(23))
	typs := []types.Type{
		types.T_int32.ToType(), types.T_int64.ToType(),
		types.New(types.T_decimal128, 38, 2), types.T_text.ToType(),
	}
	for iter := 0; iter < 300; iter++ {
		typ := typs[iter%len(typs)]
		rows := 64*(20+r.Intn(40)) - r.Intn(2)*r.Intn(64)
		dense := r.Intn(3) == 0
		var mask bitmap.Bitmap
		require.NoError(t, mask.InitWithSize(int64(rows), mp))
		var sels []int64
		for base := 0; base < rows; base += 64 {
			var w uint64
			if dense {
				w = fewHolesMaskWord(r)
				if r.Intn(8) == 0 {
					w = ^uint64(0)
				}
			} else if shape := r.Intn(6); shape == 5 {
				w = fewHolesMaskWord(r)
			} else {
				w = shapedMaskWord(r, shape)
			}
			for b := 0; b < 64 && base+b < rows; b++ {
				if w&(1<<uint(b)) != 0 {
					mask.Add(uint64(base + b))
					sels = append(sels, int64(base+b))
				}
			}
		}
		c := dictCase{typ: typ, rows: rows, ndv: 1 + r.Intn(11), nullEvery: []int{0, 0, 13}[iter%3]}
		src := buildDictSource(t, c, mp, r)
		dict := NewVec(typ, mp)
		ok, err := EncodeDict(dict, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		msg := fmt.Sprintf("iter %d %s rows %d selected %d", iter, typ.String(), rows, len(sels))

		want := NewVec(typ, mp)
		got := NewVec(typ, mp)
		// A non-empty destination, so the gather starts past row 0.
		require.NoError(t, want.UnionOne(src, 1, mp), msg)
		require.NoError(t, got.UnionOne(src, 1, mp), msg)
		require.NoError(t, want.Union(src, sels, mp), msg)
		require.NoError(t, got.UnionByMask(dict, &mask, mp), msg)
		require.False(t, got.IsDict(), msg)
		requireSameDictRows(t, want, got)

		want.Free(mp)
		got.Free(mp)
		mask.Free()
		src.Free(mp)
		dict.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// BenchmarkDictUnionByMask expands 8192 rows of an 8-byte DICT column through
// a selection of the given density, as the filtered scan of TPC-H Q1 does.
func BenchmarkDictUnionByMask(b *testing.B) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(5))
	const rows = 8192
	src := NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < rows; i++ {
		if err := AppendFixed(src, int64(r.Intn(11))*100, false, mp); err != nil {
			b.Fatal(err)
		}
	}
	dict := NewVec(types.T_int64.ToType(), mp)
	if ok, err := EncodeDict(dict, src, mp); err != nil || !ok {
		b.Fatal(ok, err)
	}
	for _, keep := range []int{20, 90, 98, 100} {
		var mask bitmap.Bitmap
		if err := mask.InitWithSize(rows, mp); err != nil {
			b.Fatal(err)
		}
		for i := 0; i < rows; i++ {
			if r.Intn(100) < keep {
				mask.Add(uint64(i))
			}
		}
		dst := NewVec(types.T_int64.ToType(), mp)
		b.Run(fmt.Sprintf("keep%d", keep), func(b *testing.B) {
			b.SetBytes(rows)
			for i := 0; i < b.N; i++ {
				dst.CleanOnlyData()
				if err := dst.UnionByMask(dict, &mask, mp); err != nil {
					b.Fatal(err)
				}
			}
		})
		dst.Free(mp)
		mask.Free()
	}
	dict.Free(mp)
	src.Free(mp)
}
