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

// BenchmarkCountFill measures COUNT(*) and COUNT(col) per input row. The
// grouped shapes call BatchFill with hashmap.UnitLimit rows per call by
// default, as the group operator does, unless the shape specifies a batch
// size. A batch of 1, 8 or 64 rows is one a filter leaves behind; the batch of
// 8192 rows is a stress case, larger than any BatchFill call the group
// operator makes. The "scalar" shape calls BulkFill with the whole batch.
// Without GROUP BY, the group operator does that for a COUNT(*) that is its
// only aggregate; it fills a COUNT(col) with BatchFill, every row in group 1,
// which is the "groups=1" shape. COUNT(col) reaches BulkFill only on the
// sorted ROLLUP path, when an aggregate of the list cannot reuse a single
// group. The groups come in a random order, in runs of 32 rows of one group,
// or sorted. The column has no NULLs, one every 17th row, one every 1000th
// row, or is a constant or a constant NULL.
func BenchmarkCountFill(b *testing.B) {
	const rows = 8192
	type shape struct {
		name          string
		groups, chunk int
		order         string
	}
	shapes := make([]shape, 0, 18)
	shapes = append(shapes, shape{"scalar", 0, rows, "bulk"})
	for _, groups := range []int{1, 4, 8, 9, 32, 256, 8192, 1 << 20} {
		shapes = append(shapes, shape{fmt.Sprintf("groups=%d", groups), groups, hashmap.UnitLimit, "random"})
	}
	shapes = append(shapes,
		shape{"groups=4/runs", 4, hashmap.UnitLimit, "runs"},
		shape{"groups=256/runs", 256, hashmap.UnitLimit, "runs"},
		shape{"groups=256/sorted", 256, hashmap.UnitLimit, "sorted"},
		shape{"groups=8192/runs", 8192, hashmap.UnitLimit, "runs"},
		shape{"groups=4/batch=1", 4, 1, "random"},
		shape{"groups=4/batch=8", 4, 8, "random"},
		shape{"groups=4/batch=64", 4, 64, "random"},
		shape{"groups=8192/batch=8", 8192, 8, "random"},
		shape{"groups=4/batch=8192", 4, rows, "random"},
	)
	for _, mode := range []string{"star", "column", "nullable", "sparse", "constant", "null"} {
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
						isNull := mode == "nullable" && row%17 == 0 || mode == "sparse" && row%1000 == 0
						if err := vector.AppendFixed(vec, types.Decimal64(row), isNull, mp); err != nil {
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
							group = (i / 32) % n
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

// BenchmarkCountBulkFillWindow measures BulkFill of COUNT(col) on a read-only
// window of 8192 rows, as the sorted ROLLUP path fills it when an aggregate of
// its list cannot reuse a single group, per input row. The column has no NULLs
// or one every 17th row.
func BenchmarkCountBulkFillWindow(b *testing.B) {
	const rows = 8192
	for _, mode := range []string{"column", "nullable"} {
		b.Run(mode, func(b *testing.B) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			typ := types.T_int64.ToType()
			vec := vector.NewVec(typ, mp)
			defer vec.Free(mp)
			for row := range rows + 2 {
				if err := vector.AppendFixed(vec, int64(row), mode == "nullable" && row%17 == 0, mp); err != nil {
					b.Fatal(err)
				}
			}
			window, err := vec.WindowByLogicalRows(1, rows+1)
			if err != nil {
				b.Fatal(err)
			}
			defer window.Free(nil)
			exec := newCountColumnExec(mp, AggIdOfCountColumn, false, []types.Type{typ})
			defer exec.Free()
			if err := exec.GroupGrow(1); err != nil {
				b.Fatal(err)
			}
			args := []*vector.Vector{window}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := exec.BulkFill(0, args); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/rows, "ns/row")
		})
	}
}
