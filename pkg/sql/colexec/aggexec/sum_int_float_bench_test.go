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

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BenchmarkGroupSumIntFloatFill measures SUM per input row over integer and
// float columns, on the group operator's executor ("sum") and on the one it
// ran before, which makeAgg still builds ("before"). As in the group
// operator, a scalar SUM fills its one group with BatchFill in chunks of
// hashmap.UnitLimit rows; only the ordered ROLLUP path fills a group in bulk
// ("bulk"). The groups come in a random order or in runs of 32 rows; the
// small batches are the ones a filter leaves behind; the column has no NULLs
// or one every 17th row.
func BenchmarkGroupSumIntFloatFill(b *testing.B) {
	const rows = 8192
	type shape struct {
		name          string
		groups, chunk int
		order         string
	}
	shapes := make([]shape, 0, 12)
	shapes = append(shapes,
		shape{"scalar", 1, hashmap.UnitLimit, "random"},
		shape{"scalar/batch=8", 1, 8, "random"},
		shape{"scalar/batch=1", 1, 1, "random"},
		shape{"bulk", 1, rows, "bulk"},
	)
	for _, groups := range []int{4, 256, 8192, 1 << 20} {
		shapes = append(shapes, shape{fmt.Sprintf("groups=%d", groups), groups, hashmap.UnitLimit, "random"})
	}
	shapes = append(shapes,
		shape{"groups=256/runs", 256, hashmap.UnitLimit, "runs"},
		shape{"groups=1048576/runs", 1 << 20, hashmap.UnitLimit, "runs"},
		shape{"groups=4/batch=8", 4, 8, "random"},
	)
	args := []struct {
		typ   types.Type
		value func(row int) any
	}{
		{types.T_int16.ToType(), func(row int) any { return int16(row % 1000) }},
		{types.T_uint32.ToType(), func(row int) any { return uint32(row % 1000) }},
		{types.T_float64.ToType(), func(row int) any { return float64(row%1000) / 4 }},
		{types.T_int32.ToType(), func(row int) any { return int32(row % 1000) }},
		{types.T_int64.ToType(), func(row int) any { return int64(row % 1000) }},
		{types.T_uint64.ToType(), func(row int) any { return uint64(row % 1000) }},
	}
	for _, arg := range args {
		execs := []struct {
			name string
			make func(mp *mpool.MPool) (AggFuncExec, error)
		}{
			{"sum", func(mp *mpool.MPool) (AggFuncExec, error) {
				return MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
			}},
			{"before", func(mp *mpool.MPool) (AggFuncExec, error) {
				return MakeAgg(mp, AggIdOfSum, false, arg.typ)
			}},
		}
		for _, mode := range []string{"plain", "nullable"} {
			for _, tc := range shapes {
				for _, kind := range execs {
					b.Run(arg.typ.String()+"/"+mode+"/"+tc.name+"/"+kind.name, func(b *testing.B) {
						mp := mpool.MustNewZero()
						defer mpool.DeleteMPool(mp)
						vec := vector.NewVec(arg.typ, mp)
						for row := range rows {
							if err := vector.AppendAny(vec, arg.value(row), mode == "nullable" && row%17 == 0, mp); err != nil {
								b.Fatal(err)
							}
						}
						defer vec.Free(mp)
						exec, err := kind.make(mp)
						if err != nil {
							b.Fatal(err)
						}
						defer exec.Free()
						if err := exec.GroupGrow(tc.groups); err != nil {
							b.Fatal(err)
						}
						// Batches of group ids that together reach every group,
						// as the groups of an operator all have rows.
						batches := make([][]uint64, max(1, tc.groups/rows))
						if tc.groups == rows {
							batches = make([][]uint64, 32)
						}
						seed := uint64(1)
						for bi := range batches {
							batches[bi] = make([]uint64, rows)
							for i := range batches[bi] {
								seed = seed*6364136223846793005 + 1442695040888963407
								group := int((seed >> 33) % uint64(tc.groups))
								if tc.order == "runs" {
									group = (bi*rows/32 + i/32) % tc.groups
								}
								batches[bi][i] = uint64(group) + 1
							}
						}
						vectors := []*vector.Vector{vec}
						b.ReportAllocs()
						b.ResetTimer()
						for i := range b.N {
							if tc.order == "bulk" {
								if err := exec.BulkFill(0, vectors); err != nil {
									b.Fatal(err)
								}
								continue
							}
							groups := batches[i%len(batches)]
							for offset := 0; offset < rows; offset += tc.chunk {
								if err := exec.BatchFill(offset, groups[offset:min(offset+tc.chunk, rows)], vectors); err != nil {
									b.Fatal(err)
								}
							}
						}
						b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/rows, "ns/row")
					})
				}
			}
		}
	}
}
