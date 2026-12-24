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
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// UnionFromSourcesOrNull: a NullSource element appends a NULL (with zero bytes
// for a fixed width), as UnionNull appends one: for every width, with
// none, some and all elements NullSource, into a fresh and a reused
// destination, and on the row-by-row path of another destination type.
func TestUnionFromSourcesOrNull(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(27))
	appendWant := func(want *Vector, sources []*Vector, idx, rows []int64) {
		for i := range idx {
			if idx[i] == NullSource {
				require.NoError(t, want.UnionNull(mp))
			} else {
				require.NoError(t, want.UnionOne(sources[idx[i]], rows[i], mp))
			}
		}
	}
	for _, typ := range gatherTestTypes {
		sources := []*Vector{
			unionMaskSource(t, rng, typ, 70, 0, mp),
			unionMaskSource(t, rng, typ, 90, 0.3, mp),
		}
		s, ok := NewRowSources(sources)
		require.True(t, ok)
		for _, nullRate := range []float64{0, 0.1, 0.5, 1} {
			for _, n := range []int{1, 63, 64, 65, 256} {
				idx, rows := randomSourceIndexRows(rng, n, sources)
				for i := range idx {
					if rng.Float64() < nullRate {
						idx[i], rows[i] = NullSource, int64(rng.Intn(1000))
					}
				}
				dst := unionMaskSource(t, rng, typ, 5, 0.3, mp)
				want, err := dst.Dup(mp)
				require.NoError(t, err)
				appendWant(want, sources, idx, rows)
				require.NoError(t, dst.UnionFromSourcesOrNull(s, idx, rows, mp))
				requireSameRows(t, want, dst)
				requireZeroNullSources(t, dst, 5, idx)
				// A reused destination still holds the old values: a NullSource
				// row gets zero bytes, not those.
				dst.CleanOnlyData()
				want.CleanOnlyData()
				appendWant(want, sources, idx, rows)
				require.NoError(t, dst.UnionFromSourcesOrNull(s, idx, rows, mp))
				requireSameRows(t, want, dst)
				requireZeroNullSources(t, dst, 0, idx)
				dst.Free(mp)
				want.Free(mp)
			}
		}
		for _, w := range sources {
			w.Free(mp)
		}
	}

	narrow := types.New(types.T_varchar, 20, 0)
	wide := types.New(types.T_varchar, 65535, 0)
	srcs := []*Vector{unionMaskSource(t, rng, narrow, 30, 0.3, mp)}
	s, ok := NewRowSources(srcs)
	require.True(t, ok)
	idx, rows := []int64{0, NullSource, 0, NullSource}, []int64{3, 99, 29, 0}
	dst, want := NewVec(wide, mp), NewVec(wide, mp)
	require.NoError(t, dst.UnionFromSourcesOrNull(s, idx, rows, mp))
	appendWant(want, srcs, idx, rows)
	requireSameRows(t, want, dst)
	dst.Free(mp)
	want.Free(mp)
	srcs[0].Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestUnionFromSourcesOrNullErrors(t *testing.T) {
	mp := mpool.MustNewZero()
	other := mpool.MustNewZero()
	src := NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, AppendFixedList(src, []int64{1, 2}, nil, mp))
	s, ok := NewRowSources([]*Vector{src})
	require.True(t, ok)
	dst := NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, dst.UnionFromSourcesOrNull(s, nil, nil, mp))
	require.Error(t, dst.UnionFromSourcesOrNull(s, []int64{0}, nil, mp))
	require.Error(t, dst.UnionFromSourcesOrNull(s, []int64{0}, []int64{0}, other))
	require.Error(t, dst.UnionFromSourcesOrNull(s, []int64{1}, []int64{0}, mp))
	require.Error(t, dst.UnionFromSourcesOrNull(s, []int64{-2}, []int64{0}, mp))
	require.Error(t, dst.UnionFromSourcesOrNull(s, []int64{0}, []int64{-1}, mp))
	// A NullSource row is not range checked, but its neighbours still are.
	require.Error(t, dst.UnionFromSourcesOrNull(s, []int64{NullSource, 0}, []int64{7, 2}, mp))
	var empty RowSources
	require.Error(t, dst.UnionFromSourcesOrNull(&empty, []int64{NullSource}, []int64{0}, mp))
	require.Equal(t, 0, dst.Length())
	// A destination that is a source it reads takes the row path.
	require.NoError(t, src.UnionFromSourcesOrNull(s, []int64{0, NullSource, 0}, []int64{1, 0, 0}, mp))
	require.Equal(t, 5, src.Length())
	require.Equal(t, int64(2), GetFixedAtNoTypeCheck[int64](src, 2))
	require.True(t, src.IsNull(3))
	require.Equal(t, int64(1), GetFixedAtNoTypeCheck[int64](src, 4))
	dst.Free(mp)
	src.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// requireZeroNullSources checks that the fixed-width value of every
// NullSource row, from row first of v on, is zero bytes.
func requireZeroNullSources(t *testing.T, v *Vector, first int, sources []int64) {
	t.Helper()
	if v.typ.IsVarlen() {
		return
	}
	width := v.typ.TypeSize()
	for i, src := range sources {
		if src == NullSource {
			at := (first + i) * width
			require.True(t, v.IsNull(uint64(first+i)))
			require.Equal(t, make([]byte, width), v.data[at:at+width])
		}
	}
}
