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

// BenchmarkCountFill measures COUNT(*) and COUNT(col) per input row. A grouped
// aggregate fills in chunks of hashmap.UnitLimit rows; a scalar aggregate
// fills one group in bulk. The groups come permuted, or in runs of 32 rows
// of one group. The small batches are the ones a filter leaves behind.
func BenchmarkCountFill(b *testing.B) {
	const rows = 8192
	type shape struct {
		name          string
		groups, chunk int
		order         string
	}
	shapes := []shape{{"scalar", 0, rows, "bulk"}}
	for _, groups := range []int{1, 4, 31, 32, 256, 8192, 1 << 20} {
		shapes = append(shapes, shape{fmt.Sprintf("groups=%d", groups), groups, hashmap.UnitLimit, "permuted"})
	}
	shapes = append(shapes,
		shape{"groups=256/runs", 256, hashmap.UnitLimit, "runs"},
		shape{"groups=8192/runs", 8192, hashmap.UnitLimit, "runs"},
		shape{"groups=4/batch=1", 4, 1, "permuted"},
		shape{"groups=4/batch=8", 4, 8, "permuted"},
		shape{"groups=4/batch=64", 4, 64, "permuted"},
		shape{"groups=8192/batch=8", 8192, 8, "permuted"},
		shape{"groups=4/batch=8192", 4, rows, "permuted"},
	)
	for _, mode := range []string{"star", "column", "nullable", "constant", "null"} {
		for _, tc := range shapes {
			b.Run(mode+"/"+tc.name, func(b *testing.B) {
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				typ := types.New(types.T_decimal64, 15, 2)
				var vec *vector.Vector
				switch mode {
				case "null":
					vec = vector.NewConstNull(typ, rows, mp)
				case "constant":
					var err error
					if vec, err = vector.NewConstFixed(typ, types.Decimal64(1), rows, mp); err != nil {
						b.Fatal(err)
					}
				default:
					vec = vector.NewVec(typ, mp)
					for row := range rows {
						if err := vector.AppendFixed(vec, types.Decimal64(row), mode == "nullable" && row%17 == 0, mp); err != nil {
							b.Fatal(err)
						}
					}
				}
				defer vec.Free(mp)
				id := AggIdOfCountColumn
				if mode == "star" {
					id = AggIdOfCountStar
				}
				exec, err := MakeAgg(mp, id, false, typ)
				if err != nil {
					b.Fatal(err)
				}
				defer exec.Free()
				n := max(tc.groups, 1)
				if err := exec.GroupGrow(n); err != nil {
					b.Fatal(err)
				}
				// Batches of group ids that together reach every group.
				batches := make([][]uint64, max(1, n/rows))
				for bi := range batches {
					batches[bi] = make([]uint64, rows)
					for i := range batches[bi] {
						group := (bi*rows + (1999*i)%rows) % n
						if tc.order == "runs" {
							group = (i / 32) % n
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
