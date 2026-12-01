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
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// areaTestVector builds a varchar vector of n rows mixing inline and
// out-of-line values and, when nullEvery > 0, NULLs.
func areaTestVector(t *testing.T, r *rand.Rand, n, nullEvery int, mp *mpool.MPool) *Vector {
	vec := NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < n; i++ {
		l := r.Intn(4) * 20 // 0, 20 (inline), 40, 60 (out of line)
		value := bytes.Repeat([]byte{byte('a' + i%26)}, l)
		value = append(value, fmt.Sprintf("#%d", i)...)
		null := nullEvery > 0 && r.Intn(nullEvery) == 0
		require.NoError(t, AppendBytes(vec, value, null, mp))
	}
	return vec
}

func areaTestMask(t *testing.T, r *rand.Rand, length, every int, mp *mpool.MPool) *bitmap.Bitmap {
	var mask bitmap.Bitmap
	require.NoError(t, mask.InitWithSize(int64(length), mp))
	for i := 0; i < length; i++ {
		if every <= 1 || r.Intn(every) == 0 {
			mask.Add(uint64(i))
		}
	}
	return &mask
}

func requireSameVarlenRows(t *testing.T, want, got *Vector, msg string) {
	require.Equal(t, want.Length(), got.Length(), msg)
	for i := 0; i < want.Length(); i++ {
		require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "%s row %d", msg, i)
		if !want.IsNull(uint64(i)) {
			require.Equal(t, want.GetBytesAt(i), got.GetBytesAt(i), "%s row %d", msg, i)
		}
	}
}

// The area-borrowing gather yields the rows UnionByMask copies, without
// copying any payload: its view reads the source's area, and the source is
// left unchanged. Sources include windows, whose area is their parent's, and
// masks shorter and longer than the source.
func TestAreaBorrowingGatherMatchesUnionByMask(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(7))
	var g AreaBorrowingGather
	for iter := 0; iter < 500; iter++ {
		parent := areaTestVector(t, r, 1+r.Intn(700), []int{0, 3, 11}[iter%3], mp)
		src := parent
		if iter%4 == 0 && parent.Length() > 2 {
			start := r.Intn(parent.Length() / 2)
			var err error
			src, err = parent.Window(start, start+1+r.Intn(parent.Length()-start-1))
			require.NoError(t, err)
		}
		before, err := src.Dup(mp)
		require.NoError(t, err)
		length := 1 + r.Intn(src.Length()+70)
		mask := areaTestMask(t, r, length, []int{1, 2, 10, 64}[iter%4], mp)
		want := NewVec(*src.GetType(), mp)
		require.NoError(t, want.UnionByMask(src, mask, mp))
		allocated := mp.CurrNB()
		got, err := g.Gather(src, mask, mp)
		require.NoError(t, err)
		msg := fmt.Sprintf("iter %d rows %d mask %d", iter, src.Length(), length)
		require.True(t, got.IsReadOnly(), msg)
		requireSameVarlenRows(t, want, got, msg)
		require.LessOrEqual(t, mp.CurrNB()-allocated, int64(2*want.Length()*types.VarlenaSize+(want.Length()+63)/8+256),
			"%s: only descriptors and NULLs are allocated", msg)
		requireSameVarlenRows(t, before, src, msg+" source")
		mask.Free()
		want.Free(mp)
		before.Free(mp)
		parent.Free(mp)
	}
	g.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestAreaBorrowingGatherRejectsConstAndFixed(t *testing.T) {
	mp := mpool.MustNewZero()
	var g AreaBorrowingGather
	var mask bitmap.Bitmap
	require.NoError(t, mask.InitWithSize(4, mp))
	mask.Add(1)
	c, err := NewConstBytes(types.T_varchar.ToType(), []byte("a constant longer than inline size"), 4, mp)
	require.NoError(t, err)
	_, err = g.Gather(c, &mask, mp)
	require.Error(t, err)
	f := NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, AppendFixedList(f, []int64{1, 2, 3, 4}, nil, mp))
	_, err = g.Gather(f, &mask, mp)
	require.Error(t, err)
	c.Free(mp)
	f.Free(mp)
	mask.Free()
	g.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// ScatterByMaskTakingArea gives the rows ScatterByMask does. When it can take
// the source's area it leaves the source empty and every descriptor of an
// unselected or NULL row zero; otherwise it falls back and leaves the source
// unchanged.
func TestScatterByMaskTakingAreaMatchesScatterByMask(t *testing.T) {
	mp := mpool.MustNewZero()
	other := mpool.MustNewZero()
	r := rand.New(rand.NewSource(11))
	// result is reused across iterations, as the executor reuses its result.
	result := NewVec(types.T_varchar.ToType(), mp)
	for iter := 0; iter < 500; iter++ {
		rows := 1 + r.Intn(700)
		mask := areaTestMask(t, r, rows, []int{1, 2, 10, 64}[iter%4], mp)
		cnt := mask.Count()
		compact := areaTestVector(t, r, cnt, []int{0, 3}[iter%2], mp)
		want := NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, want.ScatterByMask(compact, mask, rows, mp))
		msg := fmt.Sprintf("iter %d rows %d selected %d", iter, rows, cnt)

		result.ResetWithSameType()
		require.NoError(t, result.ScatterByMaskTakingArea(compact, mask, rows, mp))
		requireSameVarlenRows(t, want, result, msg)
		require.Zero(t, compact.Length(), msg+": the source is consumed")
		descs := MustFixedColNoTypeCheck[types.Varlena](result)
		for i := 0; i < rows; i++ {
			if result.IsNull(uint64(i)) {
				require.Equal(t, types.Varlena{}, descs[i], "%s row %d", msg, i)
			}
		}
		mask.Free()
		want.Free(mp)
		compact.Free(mp)
	}
	result.Free(mp)

	// Fallbacks: a non-empty destination, a constant source, a source of
	// another pool.
	mask := areaTestMask(t, r, 100, 3, mp)
	cnt := mask.Count()
	compact := areaTestVector(t, r, cnt, 5, mp)
	foreign := areaTestVector(t, r, cnt, 5, other)
	c, err := NewConstBytes(types.T_varchar.ToType(), []byte("a constant longer than inline size"), cnt, mp)
	require.NoError(t, err)
	for _, src := range []*Vector{compact, foreign, c} {
		for _, prefix := range []int{1, 0} {
			if src != compact && prefix == 1 {
				continue
			}
			want := NewVec(types.T_varchar.ToType(), mp)
			got := NewVec(types.T_varchar.ToType(), mp)
			for i := 0; i < prefix; i++ {
				require.NoError(t, AppendBytes(want, []byte("prefix value longer than inline size"), false, mp))
				require.NoError(t, AppendBytes(got, []byte("prefix value longer than inline size"), false, mp))
			}
			require.NoError(t, want.ScatterByMask(src, mask, 100, mp))
			before := src.Length()
			require.NoError(t, got.ScatterByMaskTakingArea(src, mask, 100, mp))
			requireSameVarlenRows(t, want, got, "fallback")
			if src != compact || prefix == 1 {
				require.Equal(t, before, src.Length(), "fallback leaves the source")
			}
			want.Free(mp)
			got.Free(mp)
		}
	}
	mask.Free()
	compact.Free(mp)
	foreign.Free(other)
	c.Free(mp)
	require.Zero(t, mp.CurrNB())
	require.Zero(t, other.CurrNB())
}
