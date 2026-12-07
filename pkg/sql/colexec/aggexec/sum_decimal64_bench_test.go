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

// BenchmarkSumDecimal64Fill measures SUM over a DECIMAL(15,2) column per
// input row, on the group operator's executor ("sum") and on the one that
// also keeps a count for sliding windows ("sum-with-count"). The group
// operator fills in chunks of hashmap.UnitLimit rows, a scalar SUM too
// ("groups=1"); only the ordered ROLLUP path fills one group in bulk
// ("bulk"). The groups come in a random order, in runs of 32 rows,
// or sorted; the small batches are the ones a filter leaves behind; the
// column has no NULLs, one every 17th row, one every 1000th row, or is a
// constant.
func BenchmarkSumDecimal64Fill(b *testing.B) {
	const rows = 8192
	type shape struct {
		name          string
		groups, chunk int
		order         string
	}
	shapes := make([]shape, 0, 16)
	shapes = append(shapes, shape{"bulk", 0, rows, "bulk"})
	for _, groups := range []int{1, 4, 32, 256, 8192, 1 << 20} {
		shapes = append(shapes, shape{fmt.Sprintf("groups=%d", groups), groups, hashmap.UnitLimit, "random"})
	}
	shapes = append(shapes,
		shape{"groups=4/runs", 4, hashmap.UnitLimit, "runs"},
		shape{"groups=256/runs", 256, hashmap.UnitLimit, "runs"},
		shape{"groups=256/sorted", 256, hashmap.UnitLimit, "sorted"},
		shape{"groups=8192/runs", 8192, hashmap.UnitLimit, "runs"},
		shape{"groups=1048576/runs", 1 << 20, hashmap.UnitLimit, "runs"},
		shape{"groups=4/batch=1", 4, 1, "random"},
		shape{"groups=4/batch=8", 4, 8, "random"},
		shape{"groups=4/batch=64", 4, 64, "random"},
		shape{"groups=1/batch=1", 1, 1, "random"},
		shape{"groups=1/batch=8", 1, 8, "random"},
	)
	typ := types.New(types.T_decimal64, 15, 2)
	execs := []struct {
		name string
		make func(mp *mpool.MPool) (AggFuncExec, error)
	}{
		{"sum", func(mp *mpool.MPool) (AggFuncExec, error) {
			return MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, typ)
		}},
		{"sum-with-count", func(mp *mpool.MPool) (AggFuncExec, error) {
			return MakeAgg(mp, AggIdOfSum, false, typ)
		}},
	}
	for _, mode := range []string{"plain", "nullable", "sparse", "constant"} {
		for _, tc := range shapes {
			for _, kind := range execs {
				b.Run(mode+"/"+tc.name+"/"+kind.name, func(b *testing.B) {
					mp := mpool.MustNewZero()
					defer mpool.DeleteMPool(mp)
					var vec *vector.Vector
					if mode == "constant" {
						var err error
						if vec, err = vector.NewConstFixed(typ, types.Decimal64(1), rows, mp); err != nil {
							b.Fatal(err)
						}
					} else {
						vec = vector.NewVec(typ, mp)
						for row := range rows {
							isNull := mode == "nullable" && row%17 == 0 || mode == "sparse" && row%1000 == 0
							if err := vector.AppendFixed(vec, types.Decimal64(row%1000), isNull, mp); err != nil {
								b.Fatal(err)
							}
						}
					}
					defer vec.Free(mp)
					exec, err := kind.make(mp)
					if err != nil {
						b.Fatal(err)
					}
					defer exec.Free()
					n := max(tc.groups, 1)
					if err := exec.GroupGrow(n); err != nil {
						b.Fatal(err)
					}
					// Batches of group ids that together reach every group, as
					// the groups of an operator all have rows.
					batches := make([][]uint64, max(1, n/rows))
					if n == rows {
						batches = make([][]uint64, 32)
					}
					seed := uint64(1)
					for bi := range batches {
						batches[bi] = make([]uint64, rows)
						for i := range batches[bi] {
							// A fixed pseudo-random sequence: a regular order
							// would line up with loops that take rows in turn.
							seed = seed*6364136223846793005 + 1442695040888963407
							group := int((seed >> 33) % uint64(n))
							switch tc.order {
							case "runs":
								group = (bi*rows/32 + i/32) % n
							case "sorted":
								group = i * n / rows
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
