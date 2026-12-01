// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// The less/greater searches with quick set the rows before (less) or after
// (greater) the first row that fails, the semantics the old row-at-a-time
// walk had; without quick they set every matching row. Both are checked
// against a per-row oracle on sorted and unsorted inputs, including NaN.
func TestSearchLessGreaterMatchesOracle(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(1))
	firstFailPrefix := func(n int, match func(int) bool) []int64 {
		var rows []int64
		for i := 0; i < n && match(i); i++ {
			rows = append(rows, int64(i))
		}
		return rows
	}
	firstFailSuffix := func(n int, match func(int) bool) []int64 {
		i := n
		for i > 0 && match(i-1) {
			i--
		}
		var rows []int64
		for ; i < n; i++ {
			rows = append(rows, int64(i))
		}
		return rows
	}
	every := func(n int, match func(int) bool) []int64 {
		var rows []int64
		for i := 0; i < n; i++ {
			if match(i) {
				rows = append(rows, int64(i))
			}
		}
		return rows
	}
	for iter := 0; iter < 200; iter++ {
		n := r.Intn(300)
		values := make([]float64, n)
		for i := range values {
			values[i] = float64(r.Intn(50))
			if r.Intn(40) == 0 {
				values[i] = math.NaN()
			}
		}
		sorted := iter%2 == 0
		if sorted {
			slices.Sort(values) // NaN sorts first
		}
		vec := NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, AppendFixedList(vec, values, nil, mp))
		bound := float64(r.Intn(50))
		for _, closed := range []bool{false, true} {
			less := func(i int) bool { return values[i] < bound || closed && values[i] == bound }
			great := func(i int) bool { return values[i] > bound || closed && values[i] == bound }
			name := fmt.Sprintf("iter %d sorted %v closed %v", iter, sorted, closed)
			require.Equal(t, firstFailPrefix(n, less), searchRows(OrderedSearchOffsetsByLess(bound, closed, true), vec), name)
			require.Equal(t, firstFailSuffix(n, great), searchRows(OrderedSearchOffsetsByGreat(bound, closed, true), vec), name)
			require.Equal(t, every(n, less), searchRows(OrderedSearchOffsetsByLess(bound, closed, false), vec), name)
			require.Equal(t, every(n, great), searchRows(OrderedSearchOffsetsByGreat(bound, closed, false), vec), name)
		}
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

func TestSearchFixedSizeAndVarlenLessGreaterMatchesOracle(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(2))
	for iter := 0; iter < 100; iter++ {
		n := r.Intn(200)
		decs := make([]types.Decimal64, n)
		strs := make([][]byte, n)
		for i := 0; i < n; i++ {
			decs[i] = types.Decimal64(r.Intn(40))
			strs[i] = []byte(fmt.Sprintf("k%02d", r.Intn(40)))
		}
		if iter%2 == 0 {
			slices.SortFunc(decs, types.CompareDecimal64)
			slices.SortFunc(strs, bytes.Compare)
		}
		decVec := NewVec(types.T_decimal64.ToType(), mp)
		require.NoError(t, AppendFixedList(decVec, decs, nil, mp))
		strVec := NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, AppendBytesList(strVec, strs, nil, mp))
		db := types.Decimal64(r.Intn(40))
		sb := []byte(fmt.Sprintf("k%02d", r.Intn(40)))
		for _, quick := range []bool{false, true} {
			for _, closed := range []bool{false, true} {
				lessD := func(i int) bool { c := types.CompareDecimal64(decs[i], db); return c < 0 || closed && c == 0 }
				greatD := func(i int) bool { c := types.CompareDecimal64(decs[i], db); return c > 0 || closed && c == 0 }
				lessS := func(i int) bool { c := bytes.Compare(strs[i], sb); return c < 0 || closed && c == 0 }
				greatS := func(i int) bool { c := bytes.Compare(strs[i], sb); return c > 0 || closed && c == 0 }
				oracle := func(match func(int) bool, fromEnd bool) []int64 {
					var rows []int64
					if !quick {
						for i := 0; i < n; i++ {
							if match(i) {
								rows = append(rows, int64(i))
							}
						}
						return rows
					}
					if !fromEnd {
						for i := 0; i < n && match(i); i++ {
							rows = append(rows, int64(i))
						}
						return rows
					}
					i := n
					for i > 0 && match(i-1) {
						i--
					}
					for ; i < n; i++ {
						rows = append(rows, int64(i))
					}
					return rows
				}
				name := fmt.Sprintf("iter %d quick %v closed %v", iter, quick, closed)
				require.Equal(t, oracle(lessD, false), searchRows(FixedSizeSearchOffsetsByLessTypeChecked(db, closed, quick, types.CompareDecimal64), decVec), name)
				require.Equal(t, oracle(greatD, true), searchRows(FixedSizeSearchOffsetsByGTTypeChecked(db, closed, quick, types.CompareDecimal64), decVec), name)
				require.Equal(t, oracle(lessS, false), searchRows(VarlenSearchOffsetByLess(sb, closed, quick), strVec), name)
				require.Equal(t, oracle(greatS, true), searchRows(VarlenSearchOffsetByGreat(sb, closed, quick), strVec), name)
			}
		}
		decVec.Free(mp)
		strVec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// A search only sets bits, so several searches into one bitmap compute their
// union: the form an OR of PK disjuncts takes.
func TestSearchFuncsUnionIntoOneBitmap(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < 1000; i++ {
		require.NoError(t, AppendFixed(vec, int64(i), false, mp))
	}
	var out bitmap.Bitmap
	require.NoError(t, out.InitWithSize(int64(vec.Length()), mp))
	CollectOffsetsByBetweenFactory(int64(10), int64(19), 0)(vec, &out)
	OrderedBinarySearchOffsetByValFactory([]int64{15, 500, 999})(vec, &out)
	OrderedSearchOffsetsByGreat(int64(995), false, true)(vec, &out)
	var want []int64
	for i := int64(10); i <= 19; i++ {
		want = append(want, i)
	}
	want = append(want, 500, 996, 997, 998, 999)
	require.Equal(t, want, bitmap.AppendRows[int64](&out, nil))
	require.Equal(t, len(want), out.Count())
	out.Free()
	vec.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// UnionByMask with a mask shorter than the source gathers every selected row:
// only the source's last word is cut at the source's length, never the
// mask's last word (a 98-row mask over a 196-row source used to lose rows
// 68..97). It covers fixed and varlen sources, with NULLs.
func TestUnionByMaskShortMask(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(5))
	for iter := 0; iter < 1000; iter++ {
		rows := 1 + r.Intn(1000)
		ints := NewVec(types.T_int64.ToType(), mp)
		strs := NewVec(types.T_varchar.ToType(), mp)
		for i := 0; i < rows; i++ {
			require.NoError(t, AppendFixed(ints, int64(i*3), i%97 == 0, mp))
			require.NoError(t, AppendBytes(strs, []byte(fmt.Sprintf("out-of-line-value-%06d", i)), i%89 == 0, mp))
		}
		length := 1 + r.Intn(rows+100)
		var sels []int64
		for i := 0; i < min(length, rows); i++ {
			if r.Intn(4) == 0 {
				sels = append(sels, int64(i))
			}
		}
		var mask bitmap.Bitmap
		require.NoError(t, mask.InitWithRows(int64(length), sels, mp))
		for _, w := range []*Vector{ints, strs} {
			want := NewVec(*w.GetType(), mp)
			got := NewVec(*w.GetType(), mp)
			require.NoError(t, want.Union(w, sels, mp))
			require.NoError(t, got.UnionByMask(w, &mask, mp))
			require.Equal(t, want.Length(), got.Length(), "iter %d rows %d mask %d", iter, rows, length)
			for i := 0; i < want.Length(); i++ {
				require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "iter %d row %d", iter, i)
				if !want.IsNull(uint64(i)) {
					require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "iter %d row %d", iter, i)
				}
			}
			want.Free(mp)
			got.Free(mp)
		}
		mask.Free()
		ints.Free(mp)
		strs.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
