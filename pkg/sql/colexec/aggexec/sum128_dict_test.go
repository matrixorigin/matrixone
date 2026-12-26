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
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestSum128DictMatchesFlat: SUM over a DICT argument, read through its
// dictionary, gives the sums and NULL groups of the same rows FLAT. It
// crosses the argument type, a few groups (the dictionary path) and more
// than it takes (the flatten fallback), runs of one group and mixed groups,
// unmatched rows, the batch offset, an entry outside the int64 kernel's
// bound, and NULL rows (which also fall back).
func TestSum128DictMatchesFlat(t *testing.T) {
	r := rand.New(rand.NewSource(53))
	for _, typ := range []types.Type{types.New(types.T_decimal64, 15, 2), types.T_int32.ToType(), types.T_int64.ToType(), types.T_uint64.ToType()} {
		for _, groupCount := range []int{1, 4, 16, 17, 300} {
			for _, mode := range []string{"plain", "runs", "big entry", "nulls"} {
				name := fmt.Sprintf("%s/groups=%d/%s", typ.Oid, groupCount, mode)
				t.Run(name, func(t *testing.T) { checkSum128Dict(t, r, typ, groupCount, mode) })
			}
		}
	}
}

func checkSum128Dict(t *testing.T, r *rand.Rand, typ types.Type, groupCount int, mode string) {
	mp := mpool.MustNewZero()
	const rows, offset = 6000, 37
	n := offset + rows
	flat := vector.NewVec(typ, mp)
	entries := make([]int64, 9)
	for i := range entries {
		entries[i] = int64(r.Intn(1_000_000)) - 200_000
		if typ.Oid == types.T_uint64 && entries[i] < 0 {
			entries[i] = -entries[i]
		}
	}
	if mode == "big entry" {
		entries[3] = 1<<sumRuns64Bits + 5
	}
	for i := 0; i < n; i++ {
		v := entries[r.Intn(len(entries))]
		null := mode == "nulls" && i%11 == 0
		var err error
		switch typ.Oid {
		case types.T_decimal64:
			err = vector.AppendFixed(flat, types.Decimal64(v), null, mp)
		case types.T_int32:
			err = vector.AppendFixed(flat, int32(v), null, mp)
		case types.T_int64:
			err = vector.AppendFixed(flat, v, null, mp)
		case types.T_uint64:
			err = vector.AppendFixed(flat, uint64(v), null, mp)
		}
		require.NoError(t, err)
	}
	dict := vector.NewVec(typ, mp)
	ok, err := vector.EncodeDict(dict, flat, mp)
	require.NoError(t, err)
	require.True(t, ok)

	groups := make([]uint64, rows)
	for i := range groups {
		g := uint64(r.Intn(groupCount + 1)) // 0 is GroupNotMatched
		if mode == "runs" && i > 0 && r.Intn(8) != 0 {
			g = groups[i-1]
		}
		groups[i] = g
	}
	run := func(arg *vector.Vector) []*vector.Vector {
		exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, typ)
		require.NoError(t, err)
		require.Equal(t, "sum128", defName(exec))
		require.NoError(t, exec.GroupGrow(groupCount))
		for start := 0; start < rows; start += 256 {
			end := min(start+256, rows)
			require.NoError(t, exec.BatchFill(offset+start, groups[start:end], []*vector.Vector{arg}))
		}
		results, err := exec.Flush()
		require.NoError(t, err)
		exec.Free()
		return results
	}
	want, got := run(flat), run(dict)
	require.Equal(t, len(want), len(got))
	for chunk := range want {
		require.Equal(t, want[chunk].Length(), got[chunk].Length())
		ws := vector.MustFixedColNoTypeCheck[types.Decimal128](want[chunk])
		gs := vector.MustFixedColNoTypeCheck[types.Decimal128](got[chunk])
		for i := range ws {
			null := want[chunk].IsNull(uint64(i))
			require.Equal(t, null, got[chunk].IsNull(uint64(i)), "group %d", i)
			if !null {
				require.Equal(t, ws[i], gs[i], "group %d", i)
			}
		}
		want[chunk].Free(mp)
		got[chunk].Free(mp)
	}
	flat.Free(mp)
	dict.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// Check both sides of the small table limit against a scalar sum. The
// first eight rows can suggest the opposite order from the remaining rows.
func TestSumLocalDictGroupOrder(t *testing.T) {
	entries := []int64{-13, 7, 0, 1<<sumRuns64Bits - 1}
	codes := []uint8{2, 1, 0, 3, 1, 0, 3, 1, 3, 1, 1, 0, 3, 2, 0}
	for _, n := range []int{7, 8} {
		last := uint64(n)
		for _, groups := range [][]uint64{
			{last, 1, 0, 2, 1, last, 3, 1, last, last, last, last, last, last, last},
			{1, 1, 1, 1, last, last, last, last, 1, 0, last, 1, last, 0, last},
		} {
			got := make([]types.Decimal128, n)
			got[n-1] = widen128(int64(-1))
			want := append([]types.Decimal128(nil), got...)
			for i, g := range groups {
				if g != GroupNotMatched {
					want[g-1] = want[g-1].Add128Unchecked(widen128(entries[codes[i]]))
				}
			}
			sumLocalDict(got, groups, codes, entries)
			require.Equal(t, want, got, "groups %v", groups)
		}
	}
}
