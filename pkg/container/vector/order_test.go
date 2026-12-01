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
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// orderVector is randomVector with repeated values and, for a numeric vector
// type, cells of whole elements.
func orderVector(t *testing.T, rng *rand.Rand, typ types.Type, n int, withNull bool, mp *mpool.MPool) *Vector {
	t.Helper()
	v := NewVec(typ, mp)
	if typ.IsVarlen() {
		for i := 0; i < n; i++ {
			b := make([]byte, 8*rng.Intn(6)) // some inline, some in the area
			for j := range b {
				b[j] = byte(rng.Intn(3)) * 85
			}
			require.NoError(t, AppendBytes(v, b, false, mp))
		}
	} else {
		require.NoError(t, v.PreExtend(n, mp))
		v.SetLength(n)
		data := v.data[:n*typ.TypeSize()]
		for i := range data {
			data[i] = byte(rng.Intn(3)) * 85
			if typ.Oid == types.T_bool {
				data[i] &= 1
			}
		}
	}
	for i := 0; withNull && i < n; i++ {
		if rng.Intn(4) == 0 {
			v.SetNull(uint64(i))
		}
	}
	return v
}

// TestInplaceSortMatchesReference checks every type against a sort of its raw
// values by types.RawComparator.
func TestInplaceSortMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(33546))
	for _, r := range typeOpsRows {
		mp := mpool.MustNewZero()
		for _, withNull := range []bool{false, true} {
			for _, compact := range []bool{false, true} {
				for _, n := range []int{0, 1, 2, 7, 64, 200} {
					msg := fmt.Sprintf("%s null=%v compact=%v n=%d", r.oid.OidString(), withNull, compact, n)
					v := orderVector(t, rng, r.oid.ToType(), n, withNull, mp)
					before, err := v.Dup(mp)
					require.NoError(t, err)

					sort := v.InplaceSort
					if compact {
						sort = v.InplaceSortAndCompact
					}
					require.NoError(t, sort(mp))
					if r.ops.sort == nil {
						requireSameVector(t, before, v, msg)
						require.False(t, v.GetSorted(), msg)
					} else {
						require.True(t, v.GetSorted(), msg)
						compare := types.RawComparator(r.oid)
						var want [][]byte
						nullCnt := 0
						for i := 0; i < n; i++ {
							if before.IsNull(uint64(i)) {
								nullCnt++
							} else {
								want = append(want, before.GetRawBytesAt(i))
							}
						}
						slices.SortFunc(want, func(a, b []byte) int { return compare(a, b, 0, 0) })
						if compact {
							isNaN := func(raw []byte) bool {
								return r.oid.IsFloat() && math.IsNaN(mustFloat(t, r.oid, raw))
							}
							want = slices.CompactFunc(want, func(a, b []byte) bool {
								return compare(a, b, 0, 0) == 0 && !isNaN(a)
							})
							nullCnt = min(nullCnt, 1)
						}
						require.Equal(t, nullCnt+len(want), v.Length(), msg)
						require.Equal(t, nullCnt, v.GetNulls().Count(), msg)
						for i := 0; i < v.Length(); i++ {
							require.Equal(t, i < nullCnt, v.IsNull(uint64(i)), msg)
							if i >= nullCnt {
								require.Zero(t, compare(want[i-nullCnt], v.GetRawBytesAt(i), 0, 0), "%s row %d", msg, i)
							}
						}
					}
					before.Free(mp)
					v.Free(mp)
				}
			}
		}
		require.Zero(t, mp.CurrNB(), r.oid.OidString())
	}
}

func mustFloat(t *testing.T, oid types.T, raw []byte) float64 {
	f, ok := types.RawToFloat64(oid.ToType(), raw)
	require.True(t, ok)
	return f
}

// TestAnyInRangeMatchesReference checks every type, with every pair of bounds
// taken from a vector, against types.RawComparator.
func TestAnyInRangeMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(33546))
	for _, r := range typeOpsRows {
		if oid := r.oid; oid == types.T_array_float8 || oid == types.T_array_float4 {
			continue // ordered by bytes here, as their zone maps are
		}
		mp := mpool.MustNewZero()
		compare := types.RawComparator(r.oid)
		keys := orderVector(t, rng, r.oid.ToType(), 12, false, mp)
		bounds := orderVector(t, rng, r.oid.ToType(), 12, false, mp)
		for n := 0; n <= keys.Length(); n += 3 {
			keys.SetLength(n)
			for i := 0; i < bounds.Length(); i++ {
				for j := 0; j < bounds.Length(); j++ {
					lo, hi := bounds.GetRawBytesAt(i), bounds.GetRawBytesAt(j)
					want := false
					for k := 0; k < n; k++ {
						raw := keys.GetRawBytesAt(k)
						want = want || compare(raw, lo, 0, 0) >= 0 && compare(raw, hi, 0, 0) <= 0
					}
					require.Equal(t, want, AnyInRange(keys, lo, hi), "%s n=%d", r.oid.OidString(), n)
				}
			}
		}
		keys.Free(mp)
		bounds.Free(mp)
	}

	mp := mpool.MustNewZero()
	nan := math.NaN()
	v := NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, AppendFixedList(v, []float64{nan, 5}, nil, mp))
	require.True(t, AnyInRange(v, types.EncodeFixed(nan), types.EncodeFixed(nan)))
	require.False(t, AnyInRange(v, types.EncodeFixed(6.0), types.EncodeFixed(7.0)))
	v.Free(mp)

	c, err := NewConstFixed(types.T_int64.ToType(), int64(5), 100, mp)
	require.NoError(t, err)
	require.True(t, AnyInRange(c, types.EncodeFixed(int64(5)), types.EncodeFixed(int64(6))))
	require.False(t, AnyInRange(c, types.EncodeFixed(int64(6)), types.EncodeFixed(int64(7))))
	c.Free(mp)

	require.Panics(t, func() { AnyInRange(NewVec(types.T_any.ToType(), mp), nil, nil) })
}

func TestSearchSortedFunc(t *testing.T) {
	compare := func(val, key int) int { return val - key }
	for n := 0; n < 20; n++ {
		vals := make([]int, n)
		for i := range vals {
			vals[i] = 2 * i
		}
		for key := -1; key <= 2*n; key++ {
			pos, ok := SearchSortedFunc(vals, key, compare)
			require.Equal(t, key >= 0 && key < 2*n && key%2 == 0, ok)
			if ok {
				require.Equal(t, key, vals[pos])
			}
		}
	}
}

func BenchmarkInplaceSortWithNulls(b *testing.B) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(1))
	src := NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < 8192; i++ {
		if err := AppendFixed(src, rng.Int63(), i%10 == 0, mp); err != nil {
			b.Fatal(err)
		}
	}
	for b.Loop() {
		b.StopTimer()
		v, err := src.Dup(mp)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := v.InplaceSort(mp); err != nil {
			b.Fatal(err)
		}
		v.Free(mp)
	}
}
