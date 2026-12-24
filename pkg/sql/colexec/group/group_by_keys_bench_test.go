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

package group

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// groupBenchInput returns rows of (VARCHAR, INT) keys, the INT from 0 to distinct.
// Random keys repeat at any point, others repeat as a whole sequence.
func groupBenchInput(tb testing.TB, mp *mpool.MPool, rows, distinct int, random bool) []*batch.Batch {
	r := rand.New(rand.NewSource(1))
	var batches []*batch.Batch
	for start := 0; start < rows; start += 8192 {
		n := min(rows-start, 8192)
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 32, 0), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
		for i := range n {
			key := (start + i) % distinct
			if random {
				key = r.Intn(distinct)
			}
			require.NoError(tb, vector.AppendBytes(bat.Vecs[0], fmt.Appendf(nil, "STANDARD ANODIZED T%03d", key%150), false, mp))
			require.NoError(tb, vector.AppendFixed(bat.Vecs[1], int32(key), false, mp))
		}
		bat.SetRowCount(n)
		batches = append(batches, bat)
	}
	return batches
}

func newLargeGroup(proc *process.Process, input []*batch.Batch, intKey bool) *Group {
	keys := []*plan.Expr{colExpr(0, types.T_varchar), colExpr(1, types.T_int32)}
	if intKey {
		keys = keys[1:] // nullable, so it uses the hash table and no direct index
	}
	g := newGroupOp(proc, keys, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 1 << 30
	g.AppendChild(colexec.NewMockOperator().WithBatchs(input))
	return g
}

func runLargeGroup(proc *process.Process, g *Group) (groups int, rows int64, err error) {
	if err = g.Prepare(proc); err != nil {
		return 0, 0, err
	}
	for {
		result, err := vm.Exec(g, proc)
		if err != nil {
			return 0, 0, err
		}
		if result.Status == vm.ExecStop || result.Batch == nil {
			return groups, rows, nil
		}
		groups += result.Batch.RowCount()
		for _, n := range vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[len(result.Batch.Vecs)-1]) {
			rows += n
		}
	}
}

// BenchmarkGroupByKeys groups rows by (VARCHAR, INT), as TPC-H Q16 does, or by a
// nullable INT, which uses the integer hash table. Each worker has its own
// operator over the same input.
func BenchmarkGroupByKeys(b *testing.B) {
	for _, c := range []struct{ rows, distinct int }{
		{1 << 10, 1 << 10}, {1 << 16, 1 << 16}, {1 << 20, 100}, {1 << 20, 50_000}, {1 << 20, 200_000}, {1_190_000, 1_190_000},
	} {
		proc := testutil.NewProcess(b)
		input := groupBenchInput(b, proc.Mp(), c.rows, c.distinct, c.rows != c.distinct)
		for _, intKey := range []bool{false, true} {
			for _, workers := range []int{1, 10} {
				b.Run(fmt.Sprintf("rows=%d/groups=%d/int=%v/workers=%d", c.rows, c.distinct, intKey, workers), func(b *testing.B) {
					procs := make([]*process.Process, workers)
					for i := range procs {
						procs[i] = testutil.NewProcess(b)
						defer procs[i].Free()
					}
					b.ReportAllocs()
					for b.Loop() {
						var wg sync.WaitGroup
						for _, proc := range procs {
							wg.Go(func() {
								g := newLargeGroup(proc, input, intKey)
								if _, rows, err := runLargeGroup(proc, g); err != nil || rows != int64(c.rows) {
									b.Error(rows, err)
								}
								g.Free(proc, false, nil)
							})
						}
						wg.Wait()
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(c.rows), "ns/row")
				})
			}
		}
		for _, bat := range input {
			bat.Clean(proc.Mp())
		}
		proc.Free()
	}
}
