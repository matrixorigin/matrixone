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

// TestReadOnlyMaskMatchesOwned: a read-only mask selects the rows its owned
// copy selects, for gathers, scatters and shrinks, whether its words can be
// read in place or start inside a word or carry bits beyond its length.
func TestReadOnlyMaskMatchesOwned(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()
	rng := rand.New(rand.NewSource(7))
	const maxRows = 700
	fixed, strs, plain := NewVec(types.T_int64.ToType(), mp), NewVec(types.T_varchar.ToType(), mp), NewVec(types.T_int64.ToType(), mp)
	for i := range maxRows {
		require.NoError(t, AppendFixed(fixed, int64(3*i+1), i%17 == 0, mp))
		s := fmt.Sprint(i)
		if i%5 == 0 {
			s += "-a-string-too-long-to-be-inline"
		}
		require.NoError(t, AppendBytes(strs, []byte(s), i%13 == 0, mp))
		require.NoError(t, AppendFixed(plain, int64(i%9), false, mp))
	}
	encoded := NewVec(types.T_int64.ToType(), mp)
	ok, err := EncodeDict(encoded, plain, mp)
	require.NoError(t, err)
	require.True(t, ok)
	// A scan's column: a read-only DICT vector, whose windows stay coded.
	data, err := encoded.MarshalBinary()
	require.NoError(t, err)
	dict := new(Vector)
	require.NoError(t, dict.UnmarshalBinary(data))
	defer func() {
		for _, v := range []*Vector{fixed, strs, plain, encoded} {
			v.Free(mp)
		}
	}()

	same := func(want, got *Vector) {
		t.Helper()
		require.Equal(t, want.Length(), got.Length())
		for i := range want.Length() {
			require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)))
			if !want.IsNull(uint64(i)) {
				require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i))
			}
		}
	}
	direct, indirect := 0, 0
	for range 2000 {
		rows := 1 + rng.Intn(maxRows)
		// The mask may be shorter or longer than the source.
		length := rows
		switch rng.Intn(4) {
		case 0:
			length = 1 + rng.Intn(rows)
		case 1:
			length = rows + rng.Intn(130)
		}
		shift := 0
		if rng.Intn(3) == 0 {
			shift = 1 + rng.Intn(63)
		}
		density := []float64{0.002, 0.03, 0.5, 0.97, 1}[rng.Intn(5)]
		stray := rng.Intn(2) == 0
		words := make([]uint64, (shift+length+63)/64+rng.Intn(2))
		for b := range 64 * len(words) {
			inside := b >= shift && b < shift+length
			if inside && rng.Float64() < density || !inside && stray && rng.Intn(2) == 0 {
				words[b/64] |= 1 << uint(b%64)
			}
		}
		var whole, mask, owned bitmap.Bitmap
		whole.InitReadOnlyWords(words, int64(64*len(words)))
		mask.InitView(&whole, int64(shift), int64(shift+length))
		require.NoError(t, owned.InitWith(&mask, mp))
		if ws := mask.DirectWords(); ws != nil {
			direct++
			for i := range mask.NumWords() {
				require.Equal(t, mask.Word(i), ws[i])
			}
		} else {
			indirect++
		}

		for _, source := range []*Vector{fixed, strs, dict} {
			w, err := source.Window(0, rows)
			require.NoError(t, err)
			require.Equal(t, source == dict, w.IsDict())
			want, got := NewVec(*source.GetType(), mp), NewVec(*source.GetType(), mp)
			require.NoError(t, want.UnionByMask(w, &owned, mp))
			require.NoError(t, got.UnionByMask(w, &mask, mp))
			same(want, got)
			want.Free(mp)
			got.Free(mp)
		}
		want, got := NewVec(types.T_int64.ToType(), mp), NewVec(types.T_int64.ToType(), mp)
		ok, err = CopyDictByMask(want, dict, &owned, mp)
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = CopyDictByMask(got, dict, &mask, mp)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, got.IsDict())
		same(want, got)
		want.Free(mp)
		got.Free(mp)
		if length >= rows {
			want, got = NewVec(types.T_int64.ToType(), mp), NewVec(types.T_int64.ToType(), mp)
			require.NoError(t, want.ScatterByMask(fixed, &owned, rows, mp))
			require.NoError(t, got.ScatterByMask(fixed, &mask, rows, mp))
			same(want, got)
			want.Free(mp)
			got.Free(mp)
		}
		if length == rows {
			for _, negate := range []bool{false, true} {
				want, err = fixed.CloneWindow(0, rows, mp)
				require.NoError(t, err)
				got, err = fixed.CloneWindow(0, rows, mp)
				require.NoError(t, err)
				require.NoError(t, want.ShrinkByMask(&owned, negate, 0, mp))
				require.NoError(t, got.ShrinkByMask(&mask, negate, 0, mp))
				same(want, got)
				want.Free(mp)
				got.Free(mp)
			}
		}
		owned.Free()
	}
	require.Greater(t, direct, 300)
	require.Greater(t, indirect, 300)
}

// BenchmarkUnionByReadOnlyMask copies the kept rows of a block as a scan
// does: its mask is a read-only view of words the scan owns.
func BenchmarkUnionByReadOnlyMask(b *testing.B) {
	const rows = 8192
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	rng := rand.New(rand.NewSource(3))
	src := NewVec(types.T_int64.ToType(), mp)
	for i := range rows {
		require.NoError(b, AppendFixed(src, int64(i), false, mp))
	}
	defer src.Free(mp)
	for _, kept := range []int{1, 42, 155, 307, 1200, 4096, 8000} {
		for _, shift := range []int{0, 5} {
			b.Run(fmt.Sprintf("kept=%d/shift=%d", kept, shift), func(b *testing.B) {
				words := make([]uint64, rows/64+1)
				for _, r := range rng.Perm(rows)[:kept] {
					words[(r+shift)/64] |= 1 << uint((r+shift)%64)
				}
				var whole, mask bitmap.Bitmap
				whole.InitReadOnlyWords(words, int64(64*len(words)))
				mask.InitView(&whole, int64(shift), int64(shift+rows))
				dst := NewVec(types.T_int64.ToType(), mp)
				defer dst.Free(mp)
				b.ResetTimer()
				for range b.N {
					dst.CleanOnlyData()
					if err := dst.UnionByMask(src, &mask, mp); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
