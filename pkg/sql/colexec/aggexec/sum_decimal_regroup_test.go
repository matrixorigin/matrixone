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

package aggexec

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// sumInBatches is the SUM of the values, one fill for each size.
func sumInBatches[T types.Decimal64 | types.Decimal128](t *testing.T, mp *mpool.MPool, typ types.Type, vals []T, sizes []int) string {
	t.Helper()
	exec, err := MakeAgg(mp, AggIdOfSum, false, typ)
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(1))
	for _, size := range sizes {
		vec := vector.NewVec(typ, mp)
		require.NoError(t, vector.AppendFixedList(vec, vals[:size], nil, mp))
		require.NoError(t, exec.BatchFill(0, slices.Repeat([]uint64{1}, size), []*vector.Vector{vec}))
		vec.Free(mp)
		vals = vals[size:]
	}
	require.Empty(t, vals)
	result, err := exec.Flush()
	require.NoError(t, err)
	require.Len(t, result, 1)
	defer result[0].Free(mp)
	return result[0].RowToString(0)
}

func checkSumRegrouped[T types.Decimal64 | types.Decimal128](t *testing.T, typ types.Type, largest, negative, one T) {
	mp := mpool.MustNewZero()
	rnd := rand.New(rand.NewPCG(3, 4))
	const n = 8192
	// All of one sign first: the sum is far outside the type of the argument.
	vals := slices.Concat(slices.Repeat([]T{largest}, n/2), slices.Repeat([]T{negative}, n/2-1), []T{one})
	for _, shuffled := range []bool{false, true} {
		if shuffled {
			rnd.Shuffle(n, func(i, j int) { vals[i], vals[j] = vals[j], vals[i] })
		}
		want := sumInBatches(t, mp, typ, vals, []int{n})
		require.Equal(t, want, sumInBatches(t, mp, typ, vals, slices.Repeat([]int{1}, n)))
		for range 20 {
			var sizes []int
			for left := n; left > 0; {
				sizes = append(sizes, min(left, 1+rnd.IntN(200)))
				left -= sizes[len(sizes)-1]
			}
			require.Equal(t, want, sumInBatches(t, mp, typ, vals, sizes))
		}
	}
	require.Zero(t, mp.CurrNB())
}

// A SUM of DECIMALs is the same whatever batches the rows come in, also when it
// passes the largest value of the argument's type on the way. A scan relies on it
// when it collects its rows (Group.ReadsWholeInput).
func TestDecimalSumDoesNotDependOnTheBatches(t *testing.T) {
	for _, width := range []int32{9, 16, 18} {
		text := "999999999999999999"[:width]
		typ := types.New(types.T_decimal64, width, 0)
		largest, err := types.ParseDecimal64(text, width, 0)
		require.NoError(t, err)
		checkSumRegrouped(t, typ, largest, largest.Minus(), types.Decimal64(1))
	}
	for _, width := range []int32{19, 28, 31, 38} {
		text := "99999999999999999999999999999999999999"[:width]
		typ := types.New(types.T_decimal128, width, 0)
		largest, err := types.ParseDecimal128(text, width, 0)
		require.NoError(t, err)
		checkSumRegrouped(t, typ, largest, largest.Minus(), types.Decimal128{B0_63: 1})
	}
}
