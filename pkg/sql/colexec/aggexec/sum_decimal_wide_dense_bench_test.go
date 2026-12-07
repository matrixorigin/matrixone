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
)

// BenchmarkWideDecimalDenseBatch feeds 256-row calls, as the group operator
// does, into a Decimal256 sum state over few groups (TPC-H Q1's shape).
func BenchmarkWideDecimalDenseBatch(b *testing.B) {
	const rows = 8192
	for _, arg := range []string{"decimal128", "decimal256", "decimal256-wide", "decimal256-allwide"} {
		for _, isSum := range []bool{true, false} {
			for _, groups := range []int{1, 4, 64, 256} {
				name := fmt.Sprintf("%s/sum%v/groups%d", arg, isSum, groups)
				b.Run(name, func(b *testing.B) {
					mp := mpool.MustNewZero()
					defer mpool.DeleteMPool(mp)
					rng := rand.New(rand.NewSource(1))
					id := AggIdOfSum
					if !isSum {
						id = AggIdOfAvg
					}
					var typ types.Type
					var exec AggFuncExec
					var input *vector.Vector
					switch arg {
					case "decimal128":
						typ = types.New(types.T_decimal128, 38, 4)
						exec = newSumAvgDecExec[types.Decimal128, types.Decimal256](mp, isSum, id, false, typ)
						input = vector.NewVec(typ, mp)
						for i := 0; i < rows; i++ {
							v := types.Decimal128FromInt64(rng.Int63n(1e10) - 1e9)
							if err := vector.AppendFixed(input, v, false, mp); err != nil {
								b.Fatal(err)
							}
						}
					default:
						typ = types.New(types.T_decimal256, 65, 6)
						exec = newSumAvgDecExec[types.Decimal256, types.Decimal256](mp, isSum, id, false, typ)
						input = vector.NewVec(typ, mp)
						for i := 0; i < rows; i++ {
							v := types.Decimal256FromInt64(rng.Int63n(1e12) - 1e11)
							if arg == "decimal256-allwide" || (arg == "decimal256-wide" && i == rows-1) {
								v.B128_191 = 1
							}
							if err := vector.AppendFixed(input, v, false, mp); err != nil {
								b.Fatal(err)
							}
						}
					}
					defer input.Free(mp)
					defer exec.Free()
					if err := exec.GroupGrow(groups); err != nil {
						b.Fatal(err)
					}
					ids := make([]uint64, rows)
					for i := range ids {
						ids[i] = uint64(rng.Intn(groups) + 1)
					}
					vectors := []*vector.Vector{input}
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						for offset := 0; offset < rows; offset += 256 {
							if err := exec.BatchFill(offset, ids[offset:offset+256], vectors); err != nil {
								b.Fatal(err)
							}
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				})
			}
		}
	}
}
