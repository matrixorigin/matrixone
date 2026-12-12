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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestGroupSumConstantVectorWithStaleNulls checks that the group SUM reads a
// constant vector's nullness from the vector, not from its bitmap. A vector
// shortened to one row, made constant and lengthened again keeps the NULLs of
// the rows it dropped in the bitmap, while each of its rows has the one value,
// which is not NULL. It must sum as the same constant built clean; a constant
// NULL leaves every group NULL. The groups are one, two in turn with rows of
// no group, or spread over a state of two chunks; the row counts cross the
// four-row loop and the 64 rows of a bitmap word.
func TestGroupSumConstantVectorWithStaleNulls(t *testing.T) {
	shapes := []string{"one", "two", "chunks"}
	rowCounts := []int{1, 3, 16, 65, 200}
	if testing.Short() {
		shapes = []string{"one", "chunks"}
		rowCounts = []int{1, 65, 200}
	}
	for _, arg := range sumArgTypes {
		for _, groups := range shapes {
			for _, rows := range rowCounts {
				if groups == "two" && rows == 1 {
					// One row produces the same two-group input as shape "one".
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/%d", arg.typ.String(), groups, rows), func(t *testing.T) {
					t.Parallel()
					checkSumConstant(t, arg.typ, arg.value(1), groups, rows)
				})
			}
		}
	}
}

func checkSumConstant(t *testing.T, typ types.Type, value any, shape string, rows int) {
	mp := mpool.MustNewZero()
	ids, groups := make([]uint64, rows), 2
	for i := range ids {
		switch shape {
		case "one":
			ids[i] = 1
		case "two":
			if i%5 != 4 {
				ids[i] = uint64(i%2) + 1
			}
		default:
			groups = 2 * AggBatchSize
			ids[i] = uint64(i*4099%groups) + 1
		}
	}
	got := make(map[string][]string)
	for _, kind := range []string{"stale", "clean", "null"} {
		var vec *vector.Vector
		switch kind {
		case "stale":
			vec = vector.NewVec(typ, mp)
			for range 200 {
				require.NoError(t, vector.AppendAny(vec, value, false, mp))
			}
			vec.GetNulls().AddRange(1, 200)
			vec.SetLength(1)
			vec.ToConst()
			vec.SetLength(rows)
			require.False(t, vec.IsConstNull())
		case "clean":
			vec = vector.NewVec(typ, mp)
			require.NoError(t, vector.AppendAny(vec, value, false, mp))
			vec.ToConst()
			vec.SetLength(rows)
		default:
			vec = vector.NewConstNull(typ, rows, mp)
		}
		for _, fill := range []string{"batch", "bulk", "row"} {
			exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, typ)
			require.NoError(t, err)
			require.NoError(t, exec.GroupGrow(groups))
			vectors := []*vector.Vector{vec}
			for i, group := range ids {
				switch {
				case fill == "batch" && i == 0:
					require.NoError(t, exec.BatchFill(0, ids, vectors))
				case fill == "bulk" && i == 0:
					require.NoError(t, exec.BulkFill(0, vectors))
				case fill == "row" && group != GroupNotMatched:
					require.NoError(t, exec.Fill(int(group-1), i, vectors))
				}
			}
			results, err := exec.Flush()
			require.NoError(t, err)
			for _, result := range results {
				for i := range result.Length() {
					got[kind+"/"+fill] = append(got[kind+"/"+fill], result.RowToString(i))
				}
				result.Free(mp)
			}
			exec.Free()
		}
		vec.Free(mp)
	}
	for _, fill := range []string{"batch", "bulk", "row"} {
		require.Equal(t, got["clean/"+fill], got["stale/"+fill], "%s fill of a constant with stale NULLs", fill)
		for _, v := range got["null/"+fill] {
			require.Equal(t, "null", v, "%s fill of a constant NULL", fill)
		}
	}
	require.Zero(t, mp.CurrNB())
}
