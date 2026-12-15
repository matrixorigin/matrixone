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
