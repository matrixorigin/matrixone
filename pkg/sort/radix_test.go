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

package sort

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// radixTestVector fills a vector of typ with n values from gen(i), a raw int64 or float64
// chosen by shape, and NULLs at every nullEvery-th row (0: none).
func radixTestVector(t *testing.T, mp *mpool.MPool, typ types.Type, n, nullEvery int, gen func(i int) (int64, float64)) *vector.Vector {
	vec := vector.NewVec(typ, mp)
	for i := 0; i < n; i++ {
		isNull := nullEvery > 0 && i%nullEvery == 0
		iv, fv := gen(i)
		var err error
		switch typ.Oid {
		case types.T_int8:
			err = vector.AppendFixed(vec, int8(iv), isNull, mp)
		case types.T_int16:
			err = vector.AppendFixed(vec, int16(iv), isNull, mp)
		case types.T_int32:
			err = vector.AppendFixed(vec, int32(iv), isNull, mp)
		case types.T_int64:
			err = vector.AppendFixed(vec, iv, isNull, mp)
		case types.T_uint8:
			err = vector.AppendFixed(vec, uint8(iv), isNull, mp)
		case types.T_uint16:
			err = vector.AppendFixed(vec, uint16(iv), isNull, mp)
		case types.T_uint32:
			err = vector.AppendFixed(vec, uint32(iv), isNull, mp)
		case types.T_uint64:
			err = vector.AppendFixed(vec, uint64(iv), isNull, mp)
		case types.T_date:
			err = vector.AppendFixed(vec, types.Date(iv), isNull, mp)
		case types.T_datetime:
			err = vector.AppendFixed(vec, types.Datetime(iv), isNull, mp)
		case types.T_time:
			err = vector.AppendFixed(vec, types.Time(iv), isNull, mp)
		case types.T_timestamp:
			err = vector.AppendFixed(vec, types.Timestamp(iv), isNull, mp)
		case types.T_year:
			err = vector.AppendFixed(vec, types.MoYear(iv), isNull, mp)
		case types.T_enum:
			err = vector.AppendFixed(vec, types.Enum(iv), isNull, mp)
		case types.T_decimal64:
			err = vector.AppendFixed(vec, types.Decimal64(iv), isNull, mp)
		case types.T_float32:
			err = vector.AppendFixed(vec, float32(fv), isNull, mp)
		case types.T_float64:
			err = vector.AppendFixed(vec, fv, isNull, mp)
		}
		require.NoError(t, err)
	}
	return vec
}

// TestRadixSortMatchesSQLOrder sorts through the operator's entry point and checks the
// result against the SQL comparator: every adjacent pair in order, and a permutation.
func TestRadixSortMatchesSQLOrder(t *testing.T) {
	mp := mpool.MustNewZero()
	specials := []float64{math.NaN(), math.Copysign(0, -1), 0, math.Inf(1), math.Inf(-1),
		-math.MaxFloat32, math.MaxFloat32, math.SmallestNonzeroFloat32, -math.SmallestNonzeroFloat64}
	oids := []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_date, types.T_datetime, types.T_time, types.T_timestamp, types.T_year, types.T_enum, types.T_decimal64,
		types.T_float32, types.T_float64}
	shapes := map[string]func(r *rand.Rand, n int) func(i int) (int64, float64){
		"random": func(r *rand.Rand, n int) func(i int) (int64, float64) {
			return func(i int) (int64, float64) {
				if r.Intn(20) == 0 {
					return r.Int63() - r.Int63(), specials[r.Intn(len(specials))]
				}
				return r.Int63() - r.Int63(), r.NormFloat64() * 1e6
			}
		},
		"few-distinct": func(r *rand.Rand, n int) func(i int) (int64, float64) {
			return func(i int) (int64, float64) { v := r.Intn(5) - 2; return int64(v), float64(v) }
		},
		"ascending": func(r *rand.Rand, n int) func(i int) (int64, float64) {
			return func(i int) (int64, float64) { return int64(i), float64(i) }
		},
		"descending": func(r *rand.Rand, n int) func(i int) (int64, float64) {
			return func(i int) (int64, float64) { return int64(n - i), float64(n - i) }
		},
		"nearly-sorted": func(r *rand.Rand, n int) func(i int) (int64, float64) {
			return func(i int) (int64, float64) {
				if i%50 == 0 {
					v := r.Intn(n)
					return int64(v), float64(v)
				}
				return int64(i), float64(i)
			}
		},
	}
	for _, oid := range oids {
		for name, shape := range shapes {
			for _, n := range []int{keyedMinRows - 1, 300, radixMinRows - 1, 5000} {
				for _, nullEvery := range []int{0, 7} {
					r := rand.New(rand.NewSource(int64(n + nullEvery)))
					typ := oid.ToType()
					vec := radixTestVector(t, mp, typ, n, nullEvery, shape(r, n))
					for _, desc := range []bool{false, true} {
						for _, nullsLast := range []bool{false, true} {
							label := fmt.Sprintf("%s/%s/n=%d/nulls=%d/desc=%v/nullsLast=%v", oid, name, n, nullEvery, desc, nullsLast)
							os := make([]int64, n)
							for i := range os {
								os[i] = int64(i)
							}
							SortByVectorsWithTypes(os, []*vector.Vector{vec}, []bool{desc}, []bool{nullsLast}, []types.Type{typ})
							seen := make([]bool, n)
							for _, o := range os {
								require.False(t, seen[o], label)
								seen[o] = true
							}
							compare, err := vector.NewSQLCompare(typ, desc, nullsLast)
							require.NoError(t, err)
							rows := vector.NewSQLColumn(vec)
							for i := 1; i < n; i++ {
								require.LessOrEqual(t, compare(rows, os[i-1], rows, os[i]), 0, "%s at %d", label, i)
							}
						}
					}
					vec.Free(mp)
				}
			}
		}
	}
}

// TestRadixSortDeclines covers the decisions: small ranges and ordered or reversed input
// go to pdqsort; random and mostly sorted input are radix sorted.
func TestRadixSortDeclines(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.T_float32.ToType()
	r := rand.New(rand.NewSource(1))
	cases := []struct {
		name string
		n    int
		gen  func(i int) (int64, float64)
		want bool
	}{
		{"tiny", keyedMinRows - 1, func(i int) (int64, float64) { return 0, r.Float64() }, false},
		{"packed", radixMinRows - 1, func(i int) (int64, float64) { return 0, float64(i) }, true},
		{"random", 4096, func(i int) (int64, float64) { return 0, r.Float64() }, true},
		{"ascending", 4096, func(i int) (int64, float64) { return 0, float64(i) }, false},
		{"descending", 4096, func(i int) (int64, float64) { return 0, float64(-i) }, false},
		{"interleaved runs", 4096, func(i int) (int64, float64) { return 0, float64((i%4)*4096 + i/4) }, true},
	}
	for _, c := range cases {
		vec := radixTestVector(t, mp, typ, c.n, 0, c.gen)
		os := make([]int64, c.n)
		for i := range os {
			os[i] = int64(i)
		}
		require.Equal(t, c.want, trySortByKeys(false, os, vec, true, nil), c.name)
		vec.Free(mp)
	}
}

// TestSortByKeysMultiKeyWithScratch sorts by an int64 key with few values, then a float32,
// through a caller scratch sized by RadixScratchRows, and checks the result against the
// SQL comparators of both keys. A scratch that is too small declines the radix sort.
func TestSortByKeysMultiKeyWithScratch(t *testing.T) {
	mp := mpool.MustNewZero()
	const n = 6000
	r := rand.New(rand.NewSource(3))
	first := radixTestVector(t, mp, types.T_int64.ToType(), n, 11, func(i int) (int64, float64) { return int64(r.Intn(3)) << 40, 0 })
	second := radixTestVector(t, mp, types.T_float32.ToType(), n, 0, func(i int) (int64, float64) { return 0, r.NormFloat64() })
	defer first.Free(mp)
	defer second.Free(mp)
	for _, sized := range []bool{true, false} {
		os := make([]int64, n)
		for i := range os {
			os[i] = int64(i)
		}
		nk, nr := RadixScratchRows(types.T_int64.ToType(), true, n)
		require.Equal(t, 2*n, nk)
		require.Equal(t, 2*n, nr)
		if !sized {
			nr = 0
		}
		scratch := &ByVectorsScratch{Partitions: make([]int64, 0, n), Diffs: make([]bool, n),
			RadixKeys: make([]uint64, nk), RadixRows: make([]uint32, nr)}
		vecs := []*vector.Vector{first, second}
		SortByVectorsWithScratch(os, vecs, []bool{true, false}, []bool{false, true}, scratch)
		c0, err := vector.NewSQLCompare(*first.GetType(), true, false)
		require.NoError(t, err)
		c1, err := vector.NewSQLCompare(*second.GetType(), false, true)
		require.NoError(t, err)
		r0, r1 := vector.NewSQLColumn(first), vector.NewSQLColumn(second)
		for i := 1; i < n; i++ {
			c := c0(r0, os[i-1], r0, os[i])
			require.LessOrEqual(t, c, 0, "sized=%v at %d", sized, i)
			if c == 0 {
				require.LessOrEqual(t, c1(r1, os[i-1], r1, os[i]), 0, "sized=%v at %d", sized, i)
			}
		}
	}
}

// TestSortByKeysAllocations: the packed path and a radix sort with a sized scratch
// allocate nothing; without a scratch the radix sort allocates only its buffers.
func TestSortByKeysAllocations(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(5))
	for _, oid := range []types.T{types.T_float32, types.T_int64} {
		for _, n := range []int{1000, 10000} {
			vec := radixTestVector(t, mp, oid.ToType(), n, 0, func(i int) (int64, float64) { return r.Int63(), r.NormFloat64() })
			os := make([]int64, n)
			nk, nr := RadixScratchRows(oid.ToType(), true, n)
			scratch := &ByVectorsScratch{RadixKeys: make([]uint64, nk), RadixRows: make([]uint32, nr)}
			run := func(s *ByVectorsScratch) float64 {
				return testing.AllocsPerRun(20, func() {
					for i := range os {
						os[i] = int64(n - 1 - i)
					}
					os[0], os[n/2] = os[n/2], os[0]
					require.True(t, trySortByKeys(true, os, vec, true, s))
				})
			}
			require.Zero(t, run(scratch), "%s n=%d with scratch", oid, n)
			want := 0.0
			if n >= radixMinRows {
				want = 1
				if nr > 0 {
					want = 2
				}
			}
			require.Equal(t, want, run(nil), "%s n=%d without scratch", oid, n)
			vec.Free(mp)
		}
	}
}

// radixTestString builds a value from pieces that stress utf8mb4_general_ci: case, accents,
// expansions it does not make (ß), CJK, a supplementary character, characters lighter
// than space, inner and trailing spaces, and lengths past stringPrefixBytes.
func radixTestString(r *rand.Rand) string {
	pieces := []string{"a", "A", "b", "B", "z", "é", "É", "e", "ß", "ss", "中", "文", "😀", " ", "  ", "\t", "\x01", "0", "9", "-", "_", "doc-", "\xff", "\xc3"}
	var b []byte
	for k := r.Intn(14); k > 0; k-- {
		b = append(b, pieces[r.Intn(len(pieces))]...)
	}
	return string(b)
}

func radixStringVector(t *testing.T, mp *mpool.MPool, charset uint8, n, nullEvery int, gen func(i int) string) *vector.Vector {
	typ := types.New(types.T_varchar, 255, 0)
	typ.Charset = charset
	vec := vector.NewVec(typ, mp)
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendBytes(vec, []byte(gen(i)), nullEvery > 0 && i%nullEvery == 0, mp))
	}
	return vec
}

// TestStringPrefixKeysAgreeWithCompare: the string keys of levels 0..2, taken in order,
// never order two values against their comparator, in both directions.
func TestStringPrefixKeysAgreeWithCompare(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(7))
	for _, charset := range []uint8{types.CharsetUTF8, types.CharsetUTF8MB4Bin, types.CharsetBinary} {
		const n, levels = 3000, 3
		vec := radixStringVector(t, mp, charset, n, 0, func(int) string { return radixTestString(r) })
		kind, _ := keyKindOf(*vec.GetType(), true)
		require.NotEqual(t, noKeys, kind)
		os := make([]int64, n)
		for i := range os {
			os[i] = int64(i)
		}
		for _, desc := range []bool{false, true} {
			var keys [levels][]uint64
			for l := range keys {
				keys[l] = make([]uint64, n)
				fillStringKeys(keys[l], os, vec, kind, desc, l)
			}
			compare, err := vector.NewSQLCompare(*vec.GetType(), desc, false)
			require.NoError(t, err)
			rows := vector.NewSQLColumn(vec)
			for k := 0; k < 200000; k++ {
				i, j := r.Intn(n), r.Intn(n)
				for l := 0; l < levels; l++ {
					if keys[l][i] != keys[l][j] {
						if keys[l][i] < keys[l][j] {
							require.Negative(t, compare(rows, int64(i), rows, int64(j)),
								"charset %d desc %v level %d: %q before %q", charset, desc, l, vec.GetStringAt(i), vec.GetStringAt(j))
						}
						break
					}
				}
			}
		}
		vec.Free(mp)
	}
}

// TestGeneralCIKeyPrefix: KeyPrefix is the leading bytes of Key for valid UTF-8.
func TestGeneralCIKeyPrefix(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	for k := 0; k < 20000; k++ {
		v := []byte(radixTestString(r))
		if !utf8.Valid(v) {
			continue
		}
		full, err := collation.UTF8MB4GeneralCI.Key(nil, v)
		require.NoError(t, err)
		for _, limit := range []int{0, 1, 8, 16, 64} {
			var buf [67]byte
			got, err := collation.UTF8MB4GeneralCI.KeyPrefix(buf[:0], v, limit)
			require.NoError(t, err)
			want := full
			if len(want) > limit {
				want = want[:limit]
			}
			require.Equal(t, want, got, "%q limit %d", v, limit)
		}
	}
}

// TestSortByKeysStringsAndDecimal128 sorts strings of each collation and decimal128
// values through the operator's entry point and checks every neighbour pair against the
// SQL comparator: utf8mb4_unicode_ci and invalid UTF-8 under general_ci fall back to the
// comparator sort.
func TestSortByKeysStringsAndDecimal128(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(9))
	check := func(label string, vec *vector.Vector) {
		n := vec.Length()
		for _, desc := range []bool{false, true} {
			for _, nullsLast := range []bool{false, true} {
				os := make([]int64, n)
				for i := range os {
					os[i] = int64(i)
				}
				SortByVectorsWithTypes(os, []*vector.Vector{vec}, []bool{desc}, []bool{nullsLast}, []types.Type{*vec.GetType()})
				seen := make([]bool, n)
				for _, o := range os {
					require.False(t, seen[o], label)
					seen[o] = true
				}
				compare, err := vector.NewSQLCompare(*vec.GetType(), desc, nullsLast)
				require.NoError(t, err)
				rows := vector.NewSQLColumn(vec)
				for i := 1; i < n; i++ {
					require.LessOrEqual(t, compare(rows, os[i-1], rows, os[i]), 0, "%s desc=%v nullsLast=%v at %d", label, desc, nullsLast, i)
				}
			}
		}
	}
	for _, n := range []int{100, 1500, 6000} {
		for _, charset := range []uint8{types.CharsetUTF8, types.CharsetUTF8MB4Bin, types.CharsetBinary, types.CharsetLegacy, types.CharsetUTF8MB4UnicodeCI} {
			vec := radixStringVector(t, mp, charset, n, 9, func(int) string { return radixTestString(r) })
			check(fmt.Sprintf("varchar charset=%d n=%d", charset, n), vec)
			vec.Free(mp)
		}
		bad := radixStringVector(t, mp, types.CharsetUTF8, n, 0, func(i int) string {
			if i == n/2 {
				return "ab\xff"
			}
			return radixTestString(r)
		})
		check(fmt.Sprintf("general_ci invalid utf8 n=%d", n), bad)
		bad.Free(mp)

		dec := vector.NewVec(types.New(types.T_decimal128, 38, 4), mp)
		for i := 0; i < n; i++ {
			var x types.Decimal128
			switch r.Intn(4) {
			case 0: // small, either sign: the high word is 0 or all ones
				v := r.Int63n(1<<40) - 1<<39
				x = types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
			case 1: // large positive
				x = types.Decimal128{B0_63: r.Uint64(), B64_127: uint64(r.Int63n(1 << 60))}
			case 2: // large negative
				x = types.Decimal128{B0_63: r.Uint64(), B64_127: uint64(r.Int63n(1<<60)) | 1<<63}
			default: // shares a high word with others
				x = types.Decimal128{B0_63: r.Uint64(), B64_127: 7}
			}
			require.NoError(t, vector.AppendFixed(dec, x, i%13 == 0, mp))
		}
		check(fmt.Sprintf("decimal128 n=%d", n), dec)
		dec.Free(mp)
	}
}

// TestSortByKeysAllocationsStringsDecimal128: string and decimal128 key sorts allocate
// nothing with a sized scratch.
func TestSortByKeysAllocationsStringsDecimal128(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(13))
	for _, n := range []int{1000, 10000} {
		vecs := make([]*vector.Vector, 0, 3)
		vecs = append(vecs,
			radixStringVector(t, mp, types.CharsetUTF8, n, 0, func(int) string { return fmt.Sprintf("customer-%016x", r.Uint64()) }),
			radixStringVector(t, mp, types.CharsetBinary, n, 0, func(int) string { return fmt.Sprintf("%016x-customer", r.Uint64()) }))
		dec := vector.NewVec(types.New(types.T_decimal128, 38, 2), mp)
		for i := 0; i < n; i++ {
			require.NoError(t, vector.AppendFixed(dec, types.Decimal128{B0_63: r.Uint64(), B64_127: uint64(r.Int63n(1 << 30))}, false, mp))
		}
		vecs = append(vecs, dec)
		for _, vec := range vecs {
			os := make([]int64, n)
			nk, nr := RadixScratchRows(*vec.GetType(), true, n)
			scratch := &ByVectorsScratch{RadixKeys: make([]uint64, nk), RadixRows: make([]uint32, nr)}
			allocs := testing.AllocsPerRun(10, func() {
				for i := range os {
					os[i] = int64(i)
				}
				require.True(t, trySortByKeys(true, os, vec, true, scratch))
			})
			require.Zero(t, allocs, "%s charset %d n=%d", vec.GetType().Oid, vec.GetType().Charset, n)
			vec.Free(mp)
		}
	}
}
