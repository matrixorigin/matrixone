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

// randomSourceIndexRows picks n (source index, row) pairs over sources.
func randomSourceIndexRows(rng *rand.Rand, n int, sources []*Vector) ([]int64, []int64) {
	idx := make([]int64, n)
	rows := make([]int64, n)
	for i := range idx {
		s := rng.Intn(len(sources))
		idx[i], rows[i] = int64(s), int64(rng.Intn(sources[s].Length()))
	}
	return idx, rows
}

// UnionFromSources matches UnionOne row by row: for every width, NULL rate
// (including sources without NULLs next to sources with them), destination
// prefix and list length.
func TestUnionFromSourcesMatchesUnionOne(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(21))
	for _, typ := range gatherTestTypes {
		for _, rates := range [][]float64{{0, 0, 0, 0}, {0.3, 0.3, 0.3, 0.3}, {0, 0.5, 0, 1}, {1, 1, 1, 1}} {
			sources := make([]*Vector, len(rates))
			for i, rate := range rates {
				sources[i] = unionMaskSource(t, rng, typ, 50+i*40, rate, mp)
			}
			s, ok := NewRowSources(sources)
			require.True(t, ok)
			require.Equal(t, typ, s.Type())
			for _, pre := range []int{0, 1, 63, 64, 100} {
				for _, n := range []int{1, 63, 64, 65, 300} {
					idx, rows := randomSourceIndexRows(rng, n, sources)
					dst := unionMaskSource(t, rng, typ, pre, 0.3, mp)
					want, err := dst.Dup(mp)
					require.NoError(t, err)
					for i := range idx {
						require.NoError(t, want.UnionOne(sources[idx[i]], rows[i], mp))
					}
					require.NoError(t, dst.UnionFromSources(s, idx, rows, mp))
					requireSameRows(t, want, dst)
					// A reused destination: clean and gather again.
					dst.CleanOnlyData()
					want.CleanOnlyData()
					for i := range idx {
						require.NoError(t, want.UnionOne(sources[idx[i]], rows[i], mp))
					}
					require.NoError(t, dst.UnionFromSources(s, idx, rows, mp))
					requireSameRows(t, want, dst)
					dst.Free(mp)
					want.Free(mp)
				}
			}
			for _, w := range sources {
				w.Free(mp)
			}
		}
	}
	require.Zero(t, mp.CurrNB())
}

// A NullSource element appends a NULL, as UnionNull does: for every width, with
// none, some and all elements NullSource, into a fresh and a reused
// destination, and on the row-by-row path of another destination type.
func TestUnionFromSourcesNullSource(t *testing.T) {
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
				require.NoError(t, dst.UnionFromSources(s, idx, rows, mp))
				requireSameRows(t, want, dst)
				if !typ.IsVarlen() {
					// The zero value, as UnionNull writes, not stale bytes.
					width := typ.TypeSize()
					for i := range idx {
						if idx[i] == NullSource {
							at := (5 + i) * width
							require.Equal(t, want.data[at:at+width], dst.data[at:at+width])
						}
					}
				}
				dst.CleanOnlyData()
				want.CleanOnlyData()
				appendWant(want, sources, idx, rows)
				require.NoError(t, dst.UnionFromSources(s, idx, rows, mp))
				requireSameRows(t, want, dst)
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
	require.NoError(t, dst.UnionFromSources(s, idx, rows, mp))
	appendWant(want, srcs, idx, rows)
	requireSameRows(t, want, dst)
	dst.Free(mp)
	want.Free(mp)
	srcs[0].Free(mp)
	require.Zero(t, mp.CurrNB())
}

// Sources that need the general path are refused: nil, constant, DICT, or
// of another type than the first.
func TestNewRowSourcesRefuses(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(22))
	i64, str := types.T_int64.ToType(), types.T_varchar.ToType()
	a := unionMaskSource(t, rng, i64, 10, 0.3, mp)
	b := unionMaskSource(t, rng, str, 10, 0.3, mp)
	c := NewConstNull(i64, 10, mp)
	for _, srcs := range [][]*Vector{nil, {nil}, {a, nil}, {a, b}, {a, c}} {
		s, ok := NewRowSources(srcs)
		require.False(t, ok)
		require.Nil(t, s)
	}
	// A DICT source is refused and left as it is: no column is decoded to
	// prepare a gather.
	plain := unionMaskSource(t, rng, i64, 300, 0, mp)
	for i := range 300 {
		require.NoError(t, SetFixedAtNoTypeCheck(plain, i, int64(i%5)))
	}
	dict := NewVec(i64, mp)
	encoded, err := EncodeDict(dict, plain, mp)
	require.NoError(t, err)
	require.True(t, encoded)
	var ds RowSources
	require.True(t, ds.Add(a))
	require.False(t, ds.Add(dict))
	require.True(t, dict.IsDict())
	require.False(t, ds.Add(b))
	require.Len(t, ds.srcs, 1)
	dict.Free(mp)
	plain.Free(mp)

	// A window is flat with a read-only NULL view; it is a valid source.
	w, err := a.Window(2, 8)
	require.NoError(t, err)
	s, ok := NewRowSources([]*Vector{a, w})
	require.True(t, ok)
	dst := NewVec(i64, mp)
	require.NoError(t, dst.UnionFromSources(s, []int64{1, 0, 1}, []int64{5, 9, 0}, mp))
	want := NewVec(i64, mp)
	for _, p := range [][2]int64{{1, 5}, {0, 9}, {1, 0}} {
		src := a
		if p[0] == 1 {
			src = w
		}
		require.NoError(t, want.UnionOne(src, p[1], mp))
	}
	requireSameRows(t, want, dst)
	want.Free(mp)
	dst.Free(mp)
	w.Free(nil)
	c.Free(mp)
	b.Free(mp)
	a.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// A destination of another type than the sources (here another width), or one that is also a source, takes UnionOne row by row,
// as UnionRowsFrom does, and gives its result.
func TestUnionFromSourcesFallbacks(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(25))
	narrow := types.New(types.T_varchar, 20, 0)
	wide := types.New(types.T_varchar, 65535, 0)
	srcs := []*Vector{unionMaskSource(t, rng, narrow, 30, 0.3, mp), unionMaskSource(t, rng, narrow, 30, 0, mp)}
	s, ok := NewRowSources(srcs)
	require.True(t, ok)
	idx, rows := randomSourceIndexRows(rng, 50, srcs)

	dst := NewVec(wide, mp)
	want := NewVec(wide, mp)
	require.NoError(t, dst.UnionFromSources(s, idx, rows, mp))
	for i := range idx {
		require.NoError(t, want.UnionOne(srcs[idx[i]], rows[i], mp))
	}
	requireSameRows(t, want, dst)
	// Out of range is still an error, before anything is appended.
	require.Error(t, dst.UnionFromSources(s, []int64{0}, []int64{30}, mp))
	require.Equal(t, 50, dst.Length())

	// The destination is source 0.
	self := srcs[0]
	before, err := self.Dup(mp)
	require.NoError(t, err)
	require.NoError(t, self.UnionFromSources(s, []int64{0, 1, 0}, []int64{0, 3, 29}, mp))
	require.Equal(t, 33, self.Length())
	for i, p := range [][2]int64{{0, 0}, {1, 3}, {0, 29}} {
		from := before
		if p[0] == 1 {
			from = srcs[1]
		}
		require.Equal(t, from.IsNull(uint64(p[1])), self.IsNull(uint64(30+i)))
		if !from.IsNull(uint64(p[1])) {
			require.Equal(t, from.GetStringAt(int(p[1])), self.GetStringAt(30+i))
		}
	}
	before.Free(mp)
	want.Free(mp)
	dst.Free(mp)
	for _, w := range srcs {
		w.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

func TestUnionFromSourcesErrors(t *testing.T) {
	mp := mpool.MustNewZero()
	other := mpool.MustNewZero()
	src := NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, AppendFixedList(src, []int64{1, 2}, nil, mp))
	s, ok := NewRowSources([]*Vector{src})
	require.True(t, ok)
	dst := NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, dst.UnionFromSources(s, nil, nil, mp))
	require.Error(t, dst.UnionFromSources(s, []int64{0}, nil, mp))
	require.Error(t, dst.UnionFromSources(s, []int64{0}, []int64{0}, other))
	require.Error(t, dst.UnionFromSources(s, []int64{1}, []int64{0}, mp))
	require.Error(t, dst.UnionFromSources(s, []int64{-2}, []int64{0}, mp))
	// A NullSource row is not range checked, but its neighbours still are.
	require.Error(t, dst.UnionFromSources(s, []int64{NullSource, 0}, []int64{7, 2}, mp))
	require.Error(t, dst.UnionFromSources(s, []int64{0, 0}, []int64{0, 2}, mp))
	require.Error(t, dst.UnionFromSources(s, []int64{0}, []int64{-1}, mp))
	var empty RowSources
	require.Error(t, dst.UnionFromSources(&empty, []int64{0}, []int64{0}, mp))
	require.Equal(t, 0, dst.Length())
	dst.Free(mp)
	src.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// BenchmarkGatherManySources compares the per-row-source gather with the
// source-set gather over 1024 sources of 8192 rows, random rows.
func BenchmarkGatherManySources(b *testing.B) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(23))
	for _, typ := range []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()} {
		sources := make([]*Vector, 1024)
		for i := range sources {
			sources[i] = unionMaskSource(b, rng, typ, 8192, 0, mp)
		}
		idx, rows := randomSourceIndexRows(rng, 8192, sources)
		srcs := make([]*Vector, len(idx))
		for i := range idx {
			srcs[i] = sources[idx[i]]
		}
		s, _ := NewRowSources(sources)
		dst := NewVec(typ, mp)
		b.Run(typ.String()+"/UnionRowsFrom", func(b *testing.B) {
			for b.Loop() {
				dst.CleanOnlyData()
				_ = dst.UnionRowsFrom(srcs, rows, mp)
			}
		})
		b.Run(typ.String()+"/UnionFromSources", func(b *testing.B) {
			for b.Loop() {
				dst.CleanOnlyData()
				_ = dst.UnionFromSources(s, idx, rows, mp)
			}
		})
		dst.Free(mp)
		for _, w := range sources {
			w.Free(mp)
		}
	}
}
