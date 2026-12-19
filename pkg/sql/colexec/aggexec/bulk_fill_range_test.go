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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// Filling a group range by range gives the result of BulkFill, and needs scratch
// for one range only.
func TestBulkFillRangeMatchesBulkFill(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	const rows, chunk = 1000, 64
	typ := types.T_int64.ToType()
	vec := vector.NewVec(typ, mp)
	defer vec.Free(mp)
	for i := range rows {
		require.NoError(t, vector.AppendFixed(vec, int64(i*7919%rows-300), i%11 == 0, mp))
	}
	args := []*vector.Vector{vec}
	for _, id := range []int64{AggIdOfSum, AggIdOfMin, AggIdOfMax, AggIdOfCountColumn, AggIdOfCountStar} {
		for _, distinct := range []bool{false, true} {
			if distinct && id != AggIdOfCountColumn {
				continue
			}
			t.Run(fmt.Sprintf("%d/distinct=%v", id, distinct), func(t *testing.T) {
				var results [2][]int64
				for i := range results {
					exec, err := MakeAgg(mp, id, distinct, typ)
					require.NoError(t, err)
					require.NoError(t, exec.GroupGrow(1))
					if i == 0 {
						require.NoError(t, exec.BulkFill(0, args))
					} else {
						for start := 0; start < rows; start += chunk {
							require.NoError(t, BulkFillRange(exec, 0, start, min(chunk, rows-start), args))
						}
						require.LessOrEqual(t, cap(exec.(*groupAggExec).bulk), 2*chunk)
					}
					vecs, err := exec.Flush()
					require.NoError(t, err)
					require.Len(t, vecs, 1)
					results[i] = append(results[i], int64(vecs[0].Length()))
					for _, b := range vecs[0].GetRawBytesAt(0) {
						results[i] = append(results[i], int64(b))
					}
					vecs[0].Free(mp)
					exec.Free()
				}
				require.Equal(t, results[0], results[1])
			})
		}
	}
}
