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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

// TestExactScanColumnComparison: a comparison of two columns, such as TPC-H's
// l_commitdate < l_receiptdate, keeps exactly the rows a per-row reference
// keeps, with NULLs in either column, a partial last word, an input
// selection, and a literal predicate beside it.
func TestExactScanColumnComparison(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	const n = 1000
	typ := types.T_date.ToType()
	left, right := make([]types.Date, n), make([]types.Date, n)
	leftNull, rightNull := make([]bool, n), make([]bool, n)
	for i := range left {
		left[i] = types.Date(8000 + (i*7919)%90)
		right[i] = types.Date(8000 + (i*104729)%90)
		leftNull[i] = i%89 == 5
		rightNull[i] = i%97 == 13
	}
	vec := func(values []types.Date, nulls []bool) *vector.Vector {
		v := vector.NewVec(typ, mp)
		require.NoError(t, vector.AppendFixedList(v, values, nulls, mp))
		t.Cleanup(func() { v.Free(mp) })
		return v
	}
	entries := []fileservice.IOEntry{exactEntry(t, vec(left, leftNull)), exactEntry(t, vec(right, rightNull))}
	typs := []types.Type{typ, typ}
	holds := func(op ExactScanOp, a, b types.Date) bool {
		switch op {
		case ExactScanEQ:
			return a == b
		case ExactScanNE:
			return a != b
		case ExactScanLT:
			return a < b
		case ExactScanLE:
			return a <= b
		case ExactScanGT:
			return a > b
		}
		return a >= b
	}
	var everyThird []int64
	for i := int64(0); i < n; i += 3 {
		everyThird = append(everyThird, i)
	}
	const bound = types.Date(8045)
	for op := ExactScanEQ; op <= ExactScanGE; op++ {
		for _, input := range [][]int64{nil, everyThird} {
			for _, withLiteral := range []bool{false, true} {
				t.Run(fmt.Sprintf("op=%d/input=%t/literal=%t", op, input != nil, withLiteral), func(t *testing.T) {
					predicates := []ExactScanPredicate{{Column: 0, Against: 1, Compare: true, Type: typ, Op: op}}
					if withLiteral {
						predicates = append(predicates, ExactScanPredicate{Column: 1, Type: typ, Op: ExactScanGE, Value: uint64(int64(bound))})
					}
					var want []int64
					for i := 0; i < n; i++ {
						if leftNull[i] || rightNull[i] || input != nil && i%3 != 0 {
							continue
						}
						if holds(op, left[i], right[i]) && (!withLiteral || right[i] >= bound) {
							want = append(want, int64(i))
						}
					}
					state := NewExactScanState(NewExactScanFilter(predicates))
					defer state.Close()
					dsts := []*vector.Vector{vector.NewVec(typ, mp), vector.NewVec(typ, mp)}
					defer func() {
						for _, dst := range dsts {
							dst.Free(mp)
						}
					}()
					var sel *bitmap.Bitmap
					if input != nil {
						sel = rowsMask(t, input)
					}
					stats, err := MaterializeExactScan(t.Context(), entries, typs, dsts, sel, state, nil, mp)
					require.NoError(t, err)
					require.True(t, stats.Applied)
					require.Equal(t, len(want), dsts[0].Length())
					for k, row := range want {
						require.Equal(t, left[row], vector.MustFixedColNoTypeCheck[types.Date](dsts[0])[k])
						require.Equal(t, right[row], vector.MustFixedColNoTypeCheck[types.Date](dsts[1])[k])
					}
				})
			}
		}
	}
}

// TestExactScanColumnComparisonAdmission: malformed comparisons are refused,
// and a block whose compared column is dictionary-coded takes the generic
// path (Applied is false) with every row copied.
func TestExactScanColumnComparisonAdmission(t *testing.T) {
	typ := types.T_int64.ToType()
	require.Nil(t, NewExactScanFilter([]ExactScanPredicate{{Column: 0, Against: 0, Compare: true, Type: typ}}), "one column")
	require.Nil(t, NewExactScanFilter([]ExactScanPredicate{{Column: 0, Against: -1, Compare: true, Type: typ}}))

	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	const n = 1000
	flat := vector.NewVec(typ, mp)
	t.Cleanup(func() { flat.Free(mp) })
	for i := range n {
		require.NoError(t, vector.AppendFixed(flat, int64(i%5), false, mp))
	}
	coded := vector.NewVec(typ, mp)
	t.Cleanup(func() { coded.Free(mp) })
	ok, err := vector.EncodeDict(coded, flat, mp)
	require.NoError(t, err)
	require.True(t, ok)
	entries := []fileservice.IOEntry{exactEntry(t, flat), exactEntry(t, coded)}
	state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Against: 1, Compare: true, Type: typ, Op: ExactScanEQ}}))
	defer state.Close()
	dsts := []*vector.Vector{vector.NewVec(typ, mp), vector.NewVec(typ, mp)}
	defer func() {
		for _, dst := range dsts {
			dst.Free(mp)
		}
	}()
	stats, err := MaterializeExactScan(t.Context(), entries, []types.Type{typ, typ}, dsts, nil, state, nil, mp)
	require.NoError(t, err)
	require.False(t, stats.Applied, "a coded column takes the generic path")
	require.Equal(t, n, dsts[0].Length())
}
