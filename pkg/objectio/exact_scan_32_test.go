// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// Check each of the 64 output bits independently, including the sign change
// and a range whose lower and upper bounds straddle uint32 wraparound.
func TestExactScan32BitPositions(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.T_int32.ToType()
	x, y := vector.NewVec(typ, mp), vector.NewVec(typ, mp)
	defer x.Free(mp)
	defer y.Free(mp)
	for _, v := range []*vector.Vector{x, y} {
		if err := vector.AppendFixedList(v, make([]int32, 64), nil, mp); err != nil {
			t.Fatal(err)
		}
	}
	rows := vector.MustFixedColNoTypeCheck[int32](x)
	for i := range rows {
		rows[i] = math.MinInt32
		want := uint64(1) << i
		word := []uint64{math.MaxUint64}
		andExactColumns[int32, int32](x, y, ExactScanLT, word, 64)
		if word[0] != want {
			t.Fatalf("LT lane %d: got %x, want %x", i, word[0], want)
		}
		word[0] = math.MaxUint64
		andExactCompare(rows, int32(math.MinInt32), ExactScanLE, word)
		if word[0] != want {
			t.Fatalf("LE lane %d: got %x, want %x", i, word[0], want)
		}
		word[0] = math.MaxUint64
		andExactRange(rows, uint32(math.MaxUint32), 1, word) // [-1,0]
		if word[0] != ^want {
			t.Fatalf("range lane %d: got %x, want %x", i, word[0], ^want)
		}
		rows[i] = 0
	}
}

// Reuse one state across word boundaries. A selection may have missing
// words, a bit offset, or bits after the end of its logical rows.
func TestExactScan32Selection(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.T_int32.ToType()
	v := vector.NewVec(typ, mp)
	defer v.Free(mp)
	for i := range 129 {
		if err := vector.AppendFixed(v, int32(i%5)-2, i%19 == 3, mp); err != nil {
			t.Fatal(err)
		}
	}
	state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Type: typ, Op: ExactScanLE, Value: 0}}))
	defer state.Close()
	column := func(int) *vector.Vector { return v }
	var owned, shifted, short bitmap.Bitmap
	defer owned.Free()
	defer shifted.Free()
	defer short.Free()
	for _, n := range []int{129, 64, 63, 1, 0, 65} {
		shifted.Free()
		owned.Free()
		if err := owned.InitWithSize(int64(n), mp); err != nil {
			t.Fatal(err)
		}
		for i := range n {
			if i%7 != 0 {
				owned.Add(uint64(i))
			}
		}
		shifted.InitView(&owned, 5, int64(n+5))
		short.InitReadOnlyWords([]uint64{math.MaxUint64}, int64(min(n, 39)))
		for _, sel := range []*bitmap.Bitmap{nil, &owned, &shifted, &short} {
			var want [3]uint64
			count := 0
			for i := range n {
				if (sel == nil || sel.Contains(uint64(i))) && i%5 <= 2 && i%19 != 3 {
					want[i/64] |= 1 << (i % 64)
					count++
				}
			}
			got, kept := state.selectRowsOf(column, sel, n)
			if got.Len() != int64(n) || kept != count || got.Count() != count {
				t.Fatalf("n=%d got length %d counts %d/%d, want %d", n, got.Len(), kept, got.Count(), count)
			}
			for w := range want {
				if got.Word(w) != want[w] {
					t.Fatalf("n=%d word %d: got %x, want %x", n, w, got.Word(w), want[w])
				}
			}
		}
	}
}

// Include the cost of restoring the input selection and counting the result.
// Rotate blocks so that the comparisons don't always read the same cache lines.
func BenchmarkExactScan32(b *testing.B) {
	typ := types.T_date.ToType()
	for _, op := range []struct {
		name string
		ps   []ExactScanPredicate
		pass func(x, y types.Date) bool
	}{
		{"LT", []ExactScanPredicate{{Type: typ, Compare: true, Against: 1, Op: ExactScanLT}},
			func(x, y types.Date) bool { return x < y }},
		{"LE", []ExactScanPredicate{{Type: typ, Op: ExactScanLE, Value: 1000}},
			func(x, y types.Date) bool { return x <= 1000 }},
		{"Range", []ExactScanPredicate{{Type: typ, Op: ExactScanGE, Value: 900}, {Type: typ, Op: ExactScanLT, Value: 1100}},
			func(x, y types.Date) bool { return x >= 900 && x < 1100 }},
	} {
		for _, tc := range []struct {
			name    string
			n, kept int
		}{
			{"full", 8192, 64}, {"half", 8192, 32}, {"sparse", 8192, 8}, {"empty", 8192, 0},
			{"1", 1, 64}, {"4", 4, 64}, {"8", 8, 64}, {"16", 16, 64}, {"32", 32, 64},
			{"63", 63, 64}, {"64", 64, 64}, {"tail", 101, 64},
		} {
			b.Run(op.name+"/"+tc.name, func(b *testing.B) {
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				var input bitmap.Bitmap
				if err := input.InitWithSize(int64(tc.n), mp); err != nil {
					b.Fatal(err)
				}
				defer input.Free()
				for i := range tc.n {
					if (i*37)%64 < tc.kept {
						input.Add(uint64(i))
					}
				}
				state := NewExactScanState(NewExactScanFilter(op.ps))
				defer state.Close()
				rng := rand.New(rand.NewPCG(1, 2))
				var blocks [8][2]*vector.Vector
				var block *[2]*vector.Vector
				column := func(i int) *vector.Vector { return block[i] }
				for j := range blocks {
					block = &blocks[j]
					for k := range block {
						v := vector.NewVec(typ, mp)
						defer v.Free(mp)
						block[k] = v
						for range tc.n {
							if err := vector.AppendFixed(v, types.Date(rng.IntN(2001)), false, mp); err != nil {
								b.Fatal(err)
							}
						}
					}
					x := vector.MustFixedColNoTypeCheck[types.Date](block[0])
					y := vector.MustFixedColNoTypeCheck[types.Date](block[1])
					got, _ := state.selectRowsOf(column, &input, tc.n)
					for w := 0; w*64 < tc.n; w++ {
						var want uint64
						for i := w * 64; i < min(w*64+64, tc.n); i++ {
							if input.Contains(uint64(i)) && op.pass(x[i], y[i]) {
								want |= 1 << (i % 64)
							}
						}
						if got.Word(w) != want {
							b.Fatalf("block %d word %d: got %x, want %x", j, w, got.Word(w), want)
						}
					}
				}
				b.ReportAllocs()
				j := 0
				for b.Loop() {
					block = &blocks[j%len(blocks)]
					state.selectRowsOf(column, &input, tc.n)
					j++
				}
			})
		}
	}
}
