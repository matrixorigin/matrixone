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
