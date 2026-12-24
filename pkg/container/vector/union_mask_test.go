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
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// unionMaskSource builds a flat vector of n rows of typ with some NULLs.
func unionMaskSource(t testing.TB, rng *rand.Rand, typ types.Type, n int, nullRate float64, mp *mpool.MPool) *Vector {
	t.Helper()
	v := NewVec(typ, mp)
	var raw []byte
	if !typ.IsVarlen() {
		raw = make([]byte, typ.TypeSize())
	}
	var value []byte
	for i := 0; i < n; i++ {
		isNull := rng.Float64() < nullRate
		var err error
		if typ.IsVarlen() {
			// Mix inline (short) and out-of-line (long) values.
			// T_text sources hold only inline values (no area).
			value = strconv.AppendInt(append(value[:0], 'v'), int64(i), 10)
			if i%3 == 0 && typ.Oid != types.T_text {
				size := len(value)
				for repeat := 1; repeat < 10; repeat++ {
					value = append(value, value[:size]...)
				}
			}
			err = AppendBytes(v, value, isNull, mp)
		} else {
			rng.Read(raw)
			if typ.Oid == types.T_bool {
				raw[0] &= 1
			}
			err = appendRawFixed(v, raw, isNull, mp)
		}
		if err != nil {
			t.Fatalf("append row %d to %s: %v", i, typ, err)
		}
	}
	return v
}

// appendRawFixed appends one fixed-width value given by its bytes.
func appendRawFixed(v *Vector, raw []byte, isNull bool, mp *mpool.MPool) error {
	if err := v.PreExtend(1, mp); err != nil {
		return err
	}
	n := v.length
	tlen := v.typ.TypeSize()
	v.setLengthAfterExtend(n + 1)
	copy(v.data[n*tlen:(n+1)*tlen], raw)
	if isNull {
		v.nsp.Add(uint64(n))
	}
	return nil
}

func TestUnionByMaskMatchesUnion(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	mp := mpool.MustNewZero()
	typs := []types.Type{
		types.T_bool.ToType(), types.T_int16.ToType(), types.T_int32.ToType(),
		types.T_int64.ToType(), types.T_decimal128.ToType(), types.T_decimal256.ToType(),
		types.T_Rowid.ToType(), types.T_varchar.ToType(), types.T_text.ToType(),
	}
	for _, typ := range typs {
		for _, n := range []int{1, 63, 64, 65, 200, 8192} {
			for _, p := range []float64{0, 0.02, 0.5, 0.9, 1} {
				for _, nullRate := range []float64{0, 0.3} {
					name := fmt.Sprintf("%s/n=%d/p=%v/null=%v", typ.String(), n, p, nullRate)
					src := unionMaskSource(t, rng, typ, n, nullRate, mp)
					// The mask sometimes covers more rows than the source.
					maskLen := n + rng.Intn(3)*40
					mask := new(bitmap.Bitmap)
					require.NoError(t, mask.InitWithSize(int64(maskLen), mp))
					var sels []int64
					for r := 0; r < maskLen; r++ {
						if rng.Float64() < p {
							mask.Add(uint64(r))
							if r < n {
								sels = append(sels, int64(r))
							}
						}
					}
					// Both start from a non-empty prefix.
					want := unionMaskSource(t, rng, typ, 3, 0, mp)
					got, err := want.Dup(mp)
					require.NoError(t, err)
					require.NoError(t, want.Union(src, sels, mp), name)
					require.NoError(t, got.UnionByMask(src, mask, mp), name)
					requireSameRows(t, want, got)

					for kind, view := range readOnlyMasks(mask, maskLen) {
						require.True(t, view.IsReadOnly())
						byView := unionMaskSource(t, rng, typ, 0, 0, mp)
						byOwned := unionMaskSource(t, rng, typ, 0, 0, mp)
						require.NoError(t, byView.UnionByMask(src, view, mp), "%s %s", name, kind)
						require.NoError(t, byOwned.UnionByMask(src, mask, mp), name)
						requireSameRows(t, byOwned, byView)
						byView.Free(mp)
						byOwned.Free(mp)
					}

					want.Free(mp)
					got.Free(mp)
					src.Free(mp)
					mask.Free()
				}
			}
		}
	}
	require.Zero(t, mp.CurrNB())
}

// readOnlyMasks returns read-only bitmaps with the rows of mask: one whose
// words can be read directly, one with bits past its length, one shifted.
func readOnlyMasks(mask *bitmap.Bitmap, rows int) map[string]*bitmap.Bitmap {
	const shift = 13
	nw := (rows + 63) / 64
	clean := make([]uint64, nw)
	shifted := make([]uint64, nw+1)
	for r := 0; r < rows; r++ {
		if mask.Contains(uint64(r)) {
			clean[r/64] |= 1 << (r % 64)
			shifted[(r+shift)/64] |= 1 << ((r + shift) % 64)
		}
	}
	dirty := append([]uint64(nil), clean...)
	if tail := rows % 64; tail != 0 {
		dirty[nw-1] |= ^uint64(0) << tail
	}
	var parent bitmap.Bitmap
	parent.InitReadOnlyWords(shifted, int64(rows+shift))
	masks := map[string]*bitmap.Bitmap{"clean": {}, "dirty": {}, "shifted": {}}
	masks["clean"].InitReadOnlyWords(clean, int64(rows))
	masks["dirty"].InitReadOnlyWords(dirty, int64(rows))
	masks["shifted"].InitView(&parent, shift, int64(rows+shift))
	return masks
}

// A NULL row of an inline-only source may hold a stale descriptor; the
// gathered row must not keep it.
func TestUnionByMaskInlineNullDescriptor(t *testing.T) {
	mp := mpool.MustNewZero()
	src := NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < 70; i++ {
		require.NoError(t, AppendBytes(src, fmt.Appendf(nil, "s%d", i), i%5 == 0, mp))
	}
	var col []types.Varlena
	ToSliceNoTypeCheck(src, &col)
	stale := col[1]
	col[5] = stale // row 5 is NULL
	mask := new(bitmap.Bitmap)
	require.NoError(t, mask.InitWithSize(70, mp))
	mask.AddRange(0, 70)
	mask.Remove(3)
	dst := NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, dst.UnionByMask(src, mask, mp))
	require.Equal(t, 69, dst.Length())
	var out []types.Varlena
	ToSliceNoTypeCheck(dst, &out)
	// Row 5 of src is row 4 of dst (row 3 is not selected).
	require.True(t, dst.IsNull(4))
	require.Equal(t, types.Varlena{}, out[4])
	require.Equal(t, "s6", dst.GetStringAt(5))
	dst.Free(mp)
	src.Free(mp)
	mask.Free()
	require.Zero(t, mp.CurrNB())
}

func TestUnionByMaskConstAndSelf(t *testing.T) {
	mp := mpool.MustNewZero()
	mask := new(bitmap.Bitmap)
	require.NoError(t, mask.InitWithSize(10, mp))
	for _, r := range []uint64{1, 4, 9} {
		mask.Add(r)
	}

	// A const source appends one copy per selected row.
	c, err := NewConstFixed(types.T_int64.ToType(), int64(42), 10, mp)
	require.NoError(t, err)
	dst := NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, dst.UnionByMask(c, mask, mp))
	require.Equal(t, 3, dst.Length())
	for i := 0; i < 3; i++ {
		require.Equal(t, int64(42), GetFixedAtNoTypeCheck[int64](dst, i))
	}
	nc := NewConstNull(types.T_int64.ToType(), 10, mp)
	require.NoError(t, dst.UnionByMask(nc, mask, mp))
	require.Equal(t, 6, dst.Length())
	require.True(t, dst.IsNull(4))

	// The source may be the destination itself.
	self := NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < 10; i++ {
		require.NoError(t, AppendBytes(self, []byte(strings.Repeat(fmt.Sprint(i), 40)), i == 4, mp))
	}
	require.NoError(t, self.UnionByMask(self, mask, mp))
	require.Equal(t, 13, self.Length())
	require.Equal(t, strings.Repeat("1", 40), self.GetStringAt(10))
	require.True(t, self.IsNull(11))
	require.Equal(t, strings.Repeat("9", 40), self.GetStringAt(12))

	// An empty selection appends nothing.
	empty := new(bitmap.Bitmap)
	require.NoError(t, empty.InitWithSize(10, mp))
	require.NoError(t, self.UnionByMask(self, empty, mp))
	require.Equal(t, 13, self.Length())

	for _, v := range []*Vector{c, dst, nc, self} {
		v.Free(mp)
	}
	mask.Free()
	empty.Free()
	require.Zero(t, mp.CurrNB())
}

// The area a varlena gather reserves is bounded by the selected rows'
// out-of-line payload, not by the source's whole area: neither large
// unselected values nor a window's parent payload count against the pool.
func TestUnionByMaskVarlenaReservesSelectedPayload(t *testing.T) {
	src := mpool.MustNewZero()
	big := strings.Repeat("x", 60<<10)
	const n = 100

	// 20 unselected 60 KiB values, 80 selected inline values: a dense mask
	// whose selected rows need no area at all.
	vec := NewVec(types.T_varchar.ToType(), src)
	var mask bitmap.Bitmap
	mask.Init(src)
	require.NoError(t, mask.InitWithSize(n, src))
	for i := 0; i < n; i++ {
		v := fmt.Sprintf("s%d", i)
		if i%5 == 0 {
			v = big
		} else {
			mask.Add(uint64(i))
		}
		require.NoError(t, AppendBytes(vec, []byte(v), false, src))
	}

	// A window of 10 inline rows over a parent whose area holds 40 large values.
	parent := NewVec(types.T_varchar.ToType(), src)
	for i := 0; i < 50; i++ {
		v := big
		if i >= 40 {
			v = fmt.Sprintf("w%d", i)
		}
		require.NoError(t, AppendBytes(parent, []byte(v), false, src))
	}
	win, err := parent.Window(40, 50)
	require.NoError(t, err)
	var all bitmap.Bitmap
	all.Init(src)
	require.NoError(t, all.InitWithSize(10, src))
	all.AddRange(0, 9) // dense, but not every row: every row takes UnionBatch

	for _, c := range []struct {
		name string
		w    *Vector
		mask *bitmap.Bitmap
	}{{"unselected large values", vec, &mask}, {"window of a large parent", win, &all}} {
		t.Run(c.name, func(t *testing.T) {
			mp, err := mpool.NewMPool("union-mask-cap", 1<<20, 0)
			require.NoError(t, err)
			dst := NewVec(types.T_varchar.ToType(), mp)
			require.NoError(t, dst.UnionByMask(c.w, c.mask, mp))
			require.Equal(t, c.mask.Count(), dst.Length())
			out := 0
			for r := 0; r < c.w.Length(); r++ {
				if c.mask.Contains(uint64(r)) {
					require.Equal(t, c.w.GetStringAt(r), dst.GetStringAt(out), "row %d", r)
					out++
				}
			}
			dst.Free(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
	all.Free()
	mask.Free()
	win.Free(src)
	parent.Free(src)
	vec.Free(src)
	require.Zero(t, src.CurrNB())
}

func BenchmarkUnionByMask(b *testing.B) {
	benchUnionSelection(b, true)
}

// BenchmarkUnionBySels is the path UnionByMask replaces: the selection is
// converted to a row list, then Union gathers it.
func BenchmarkUnionBySels(b *testing.B) {
	benchUnionSelection(b, false)
}

func BenchmarkUnionByMaskDense(b *testing.B) {
	benchUnionSelectionAt(b, true, 0.95)
}

func BenchmarkUnionBySelsDense(b *testing.B) {
	benchUnionSelectionAt(b, false, 0.95)
}

func benchUnionSelection(b *testing.B, byMask bool) {
	benchUnionSelectionAt(b, byMask, 0.5)
}

func benchUnionSelectionAt(b *testing.B, byMask bool, p float64) {
	rng := rand.New(rand.NewSource(8))
	mp := mpool.MustNewZero()
	src := NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < 8192; i++ {
		_ = AppendFixed(src, int64(i), false, mp)
	}
	mask := new(bitmap.Bitmap)
	_ = mask.InitWithSize(8192, mp)
	for r := 0; r < 8192; r++ {
		if rng.Float64() < p {
			mask.Add(uint64(r))
		}
	}
	dst := NewVec(types.T_int64.ToType(), mp)
	sels := make([]int64, 0, 8192)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst.CleanOnlyData()
		if byMask {
			_ = dst.UnionByMask(src, mask, mp)
		} else {
			sels = mask.ToI64Array(&sels)
			_ = dst.Union(src, sels, mp)
		}
	}
}
