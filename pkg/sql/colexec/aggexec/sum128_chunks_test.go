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

// A SUM over a state of several chunks adds runs of one group to the state.
// Runs whose groups move between chunks, back and forth within a fill, must
// land in their own group's sum, and a group must have a value exactly when
// one of its rows had one. Checked against a plain per-group sum over three
// chunks, with groups in runs (sorted keys), at random, and with NULL rows.
func TestGroupSum128ChunksAgainstReference(t *testing.T) {
	const groups = 3 * AggBatchSize
	typ := types.New(types.T_decimal64, 15, 2)
	for _, order := range []string{"runs", "random", "chunk-edges"} {
		for _, withNulls := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/nulls=%v", order, withNulls), func(t *testing.T) {
				mp := mpool.MustNewZero()
				r := rand.New(rand.NewSource(11))
				exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, typ)
				require.NoError(t, err)
				defer exec.Free()
				require.NoError(t, exec.GroupGrow(groups))

				want := make([]int64, groups)
				has := make([]bool, groups)
				for batch := 0; batch < 20; batch++ {
					const rows = 8192
					ids := make([]uint64, rows)
					vec := vector.NewVec(typ, mp)
					for i := range ids {
						var g int
						switch order {
						case "runs":
							g = (batch*rows + i) / 4 % (groups - AggBatchSize) // never reaches the last chunk
						case "random":
							g = r.Intn(groups)
						default:
							// Alternate between the two sides of a chunk edge.
							g = AggBatchSize*(1+i%2) - 1 + i%2
						}
						if r.Intn(17) == 0 {
							ids[i] = GroupNotMatched
						} else {
							ids[i] = uint64(g) + 1
						}
						v := int64(r.Intn(2000) - 1000)
						null := withNulls && r.Intn(5) == 0
						require.NoError(t, vector.AppendFixed(vec, types.Decimal64(v), null, mp))
						if ids[i] != GroupNotMatched && !null {
							want[g] += v
							has[g] = true
						}
					}
					require.NoError(t, exec.BatchFill(0, ids, []*vector.Vector{vec}))
					vec.Free(mp)
				}

				results, err := exec.Flush()
				require.NoError(t, err)
				g := 0
				for _, result := range results {
					sums := vector.MustFixedColNoTypeCheck[types.Decimal128](result)
					for i := range result.Length() {
						require.Equal(t, !has[g], result.IsNull(uint64(i)), "group %d has a value", g)
						if has[g] {
							require.Equal(t, int64(sums[i].B0_63), want[g], "group %d sum", g)
						}
						g++
					}
					result.Free(mp)
				}
				require.Equal(t, groups, g)
			})
		}
	}
}
