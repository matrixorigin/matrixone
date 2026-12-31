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
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

// TestExactScanDictMatchesFlat: predicates on a dictionary-coded column keep
// the rows they keep on the same column stored flat, whatever share of the
// rows an earlier predicate leaves, with several predicates on one column,
// next to each other or not, and with NULL.
func TestExactScanDictMatchesFlat(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	typs := []types.Type{typ, typ, typ}
	for _, n := range []int{1, 63, 64, 65, 1000, 8192} {
		for _, nulls := range []bool{false, true} {
			build := func(value func(i int) int64, null bool) *vector.Vector {
				v := vector.NewVec(typ, mp)
				t.Cleanup(func() { v.Free(mp) })
				for i := range n {
					require.NoError(t, vector.AppendFixed(v, value(i), null && i%7 == 3, mp))
				}
				return v
			}
			first := build(func(i int) int64 { return int64(i*7919) % 100 }, false)
			valueA := func(i int) int64 { return int64(i*104729) % 11 }
			valueB := func(i int) int64 { return int64(i*1299709) % 50 }
			flatA, flatB := build(valueA, nulls), build(valueB, nulls)
			// A few rows alone get no dictionary; they keep it when they are
			// copied out of a long column.
			code := func(value func(i int) int64) *vector.Vector {
				rows := n
				n = 8192
				flat := build(value, nulls)
				n = rows
				long, coded := vector.NewVec(typ, mp), vector.NewVec(typ, mp)
				t.Cleanup(func() { long.Free(mp); coded.Free(mp) })
				ok, err := vector.EncodeDict(long, flat, mp)
				require.NoError(t, err)
				require.True(t, ok)
				var head bitmap.Bitmap
				require.NoError(t, head.InitWithSize(8192, mp))
				defer head.Free()
				head.AddRange(0, uint64(n))
				ok, err = vector.CopyDictByMask(coded, long, &head, mp)
				require.NoError(t, err)
				require.True(t, ok && coded.IsDict() && coded.Length() == n)
				return coded
			}
			codedA, codedB := code(valueA), code(valueB)
			run := func(a, b *vector.Vector, predicates []ExactScanPredicate) []int64 {
				state := NewExactScanState(NewExactScanFilter(predicates))
				defer state.Close()
				row := build(func(i int) int64 { return int64(i) }, false)
				entries := []fileservice.IOEntry{exactEntry(t, first), exactEntry(t, a), exactEntry(t, b), exactEntry(t, row)}
				dsts := make([]*vector.Vector, 4)
				for i := range dsts {
					dsts[i] = vector.NewVec(typ, mp)
					defer dsts[i].Free(mp)
				}
				stats, err := MaterializeExactScan(t.Context(), entries, append(typs, typ), dsts, nil, state, nil, mp)
				require.NoError(t, err)
				require.True(t, stats.Applied)
				return append([]int64{}, vector.MustFixedColNoTypeCheck[int64](dsts[3])...)
			}
			at := func(column int, op ExactScanOp, value uint64) ExactScanPredicate {
				return ExactScanPredicate{Column: column, Type: typ, Op: op, Value: value}
			}
			for _, share := range []uint64{0, 1, 12, 27, 60, 100} {
				for name, predicates := range map[string][]ExactScanPredicate{
					"q6":       {at(0, ExactScanLT, share), at(1, ExactScanGE, 5), at(1, ExactScanLE, 7), at(2, ExactScanLT, 24)},
					"split":    {at(0, ExactScanLT, share), at(1, ExactScanGT, 2), at(2, ExactScanNE, 24), at(1, ExactScanLT, 9)},
					"equal":    {at(0, ExactScanLT, share), at(1, ExactScanEQ, 3)},
					"disjoint": {at(0, ExactScanLT, share), at(1, ExactScanLT, 3), at(1, ExactScanGT, 5)},
				} {
					require.Equal(t, run(flatA, flatB, predicates), run(codedA, codedB, predicates),
						fmt.Sprintf("%s, %d rows, nulls %t, share %d", name, n, nulls, share))
				}
			}
		}
	}
}

// TestExactScanDictRandomPredicates: random comparisons with constants, one to
// four on a dictionary-coded column and in any order next to a condition on
// another column, keep the same rows as on the column stored flat, for
// several integer types, row counts and NULL shares.
func TestExactScanDictRandomPredicates(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	rng := rand.New(rand.NewPCG(35811, 6))
	for _, oid := range []types.T{types.T_int32, types.T_uint32, types.T_int64} {
		typ := oid.ToType()
		appendValue := func(v *vector.Vector, x int64, null bool) {
			var err error
			switch oid {
			case types.T_int32:
				err = vector.AppendFixed(v, int32(x), null, mp)
			case types.T_uint32:
				err = vector.AppendFixed(v, uint32(x), null, mp)
			default:
				err = vector.AppendFixed(v, x, null, mp)
			}
			require.NoError(t, err)
		}
		for round := 0; round < 40; round++ {
			t.Run(fmt.Sprintf("%s/%d", oid, round), func(t *testing.T) {
				n := []int{1, 7, 64, 100, 4097, 8192}[round%6]
				// At most 163 distinct values make a dictionary of 8,192 rows.
				distinct := int64(1 + rng.IntN(160))
				nullEvery := []int{0, 3, 50}[round%3]
				values := make([]int64, 8192)
				for i := range values {
					values[i] = rng.Int64N(distinct)
				}
				null := func(i int) bool { return nullEvery > 0 && i%nullEvery == 1 }
				build := func(rows int, other bool) *vector.Vector {
					v := vector.NewVec(typ, mp)
					t.Cleanup(func() { v.Free(mp) })
					for i := range rows {
						if other {
							appendValue(v, int64(i%97), false)
						} else {
							appendValue(v, values[i], null(i))
						}
					}
					return v
				}
				flat := build(n, false)
				long, coded := vector.NewVec(typ, mp), vector.NewVec(typ, mp)
				t.Cleanup(func() { long.Free(mp); coded.Free(mp) })
				ok, err := vector.EncodeDict(long, build(8192, false), mp)
				require.NoError(t, err)
				require.True(t, ok)
				var head bitmap.Bitmap
				require.NoError(t, head.InitWithSize(8192, mp))
				head.AddRange(0, uint64(n))
				ok, err = vector.CopyDictByMask(coded, long, &head, mp)
				head.Free()
				require.NoError(t, err)
				require.True(t, ok && coded.IsDict() && coded.Length() == n)
				other := build(n, true)
				rowTyp := types.T_int64.ToType()
				rows := vector.NewVec(rowTyp, mp)
				t.Cleanup(func() { rows.Free(mp) })
				for i := range n {
					require.NoError(t, vector.AppendFixed(rows, int64(i), false, mp))
				}
				run := func(col *vector.Vector, predicates []ExactScanPredicate) []int64 {
					state := NewExactScanState(NewExactScanFilter(predicates))
					defer state.Close()
					entries := []fileservice.IOEntry{exactEntry(t, other), exactEntry(t, col), exactEntry(t, rows)}
					dsts := []*vector.Vector{vector.NewVec(typ, mp), vector.NewVec(typ, mp), vector.NewVec(rowTyp, mp)}
					defer func() {
						for _, d := range dsts {
							d.Free(mp)
						}
					}()
					stats, err := MaterializeExactScan(t.Context(), entries, []types.Type{typ, typ, rowTyp}, dsts, nil, state, nil, mp)
					require.NoError(t, err)
					require.True(t, stats.Applied)
					return append([]int64{}, vector.MustFixedColNoTypeCheck[int64](dsts[2])...)
				}
				for c := 0; c < 10; c++ {
					var predicates []ExactScanPredicate
					for range 1 + rng.IntN(4) {
						predicates = append(predicates, ExactScanPredicate{
							Column: 1, Type: typ, Op: ExactScanOp(rng.IntN(int(ExactScanGE) + 1)),
							Value: uint64(rng.Int64N(distinct + 2)),
						})
					}
					// The condition on the other column goes first, last or between.
					at := rng.IntN(len(predicates) + 1)
					cut := ExactScanPredicate{Column: 0, Type: typ, Op: ExactScanLT, Value: uint64(rng.IntN(98))}
					predicates = append(predicates[:at], append([]ExactScanPredicate{cut}, predicates[at:]...)...)
					require.Equal(t, run(flat, predicates), run(coded, predicates),
						fmt.Sprintf("%s, %d rows, %d values, null every %d, %v", oid, n, distinct, nullEvery, predicates))
				}
			})
		}
	}
}

// Exercise the last small dictionary code, the first larger dictionary,
// the NULL sentinel and a partial last word through the reader's bitmap.
func TestExactScanDictionaryMask(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	for _, entries := range []int{16, 17} {
		flat := vector.NewVec(typ, mp)
		t.Cleanup(func() { flat.Free(mp) })
		for i := range 8191 {
			require.NoError(t, vector.AppendFixed(flat, int64(i%entries), i%67 == 27, mp))
		}
		coded := vector.NewVec(typ, mp)
		t.Cleanup(func() { coded.Free(mp) })
		ok, err := vector.EncodeDict(coded, flat, mp)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, entries, coded.DictLen())
		// Vary the active prefix independently of the dictionary size.
		// Include the last bit, sparse threshold, NULLs and a short tail.
		pred := []ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanLT, Value: 9}}
		for _, n := range []int{63, 64, 65, 127, 128, 129} {
			for _, selected := range []int{16, 17, 64} {
				var words, want [3]uint64
				for i := range n {
					if i%64 >= selected-1 && i%64 != 63 {
						continue
					}
					bit := uint64(1) << uint(i%64)
					words[i/64] |= bit
					if i%67 != 27 && i%entries < 9 {
						want[i/64] |= bit
					}
				}
				andExactDict[int64, int64](coded, pred, words[:(n+63)/64], n)
				require.Equal(t, want, words, "dictionary %d prefix %d selected %d", entries, n, selected)
			}
		}
		for value := range entries {
			state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{
				{Column: 0, Type: typ, Op: ExactScanEQ, Value: uint64(value)},
			}))
			t.Cleanup(state.Close)
			mask, count, ok := state.SelectRows([]*vector.Vector{coded}, flat.Length())
			require.True(t, ok)
			want := 0
			for i := value; i < flat.Length(); i += entries {
				if i%67 != 27 {
					require.True(t, mask.Contains(uint64(i)), "entry %d at row %d", value, i)
					want++
				}
			}
			require.Equal(t, want, count)
		}
	}
}

func TestExactScanDictionaryPrefix(t *testing.T) {
	var pass [256]uint8
	pass[15] = 1
	for _, entries := range []int{16, 17} {
		for _, n := range []int{0, 1, 63, 64, 65, 128, 129} {
			codes := make([]uint8, n)
			words := make([]uint64, (n+63)/64)
			for i := range codes {
				codes[i] = 15
				if i%64 == 1 {
					codes[i] = 255
				}
				words[i/64] |= 1 << uint(i%64)
			}
			original := append([]uint64(nil), words...)
			rest, tail := andExactDictPrefix(words, codes, &pass, entries)
			full := 0
			if exactSIMD32[int32]() && entries <= 16 {
				full = n / 64
			}
			require.Len(t, rest, len(words)-full)
			require.Len(t, tail, n-64*full)
			if len(rest) > 0 {
				require.Same(t, &words[full], &rest[0])
				require.Same(t, &codes[64*full], &tail[0])
			}
			for i, word := range words {
				want := original[i]
				if i < full {
					want &^= 2
				}
				require.Equal(t, want, word, "entries=%d n=%d word=%d", entries, n, i)
			}
		}
	}
}
